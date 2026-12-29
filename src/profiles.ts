import { execFile } from "node:child_process";
import {
  type CipherGCM,
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
} from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import fs from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { promisify } from "node:util";
import { createZstdCompress, createZstdDecompress } from "node:zlib";
import { browserBinaries, resolveBrowserEngine } from "./launch-mode.js";
import {
  clearWindowState,
  MAX_TREE_DEPTH,
  noFollowFlags,
  pinnedPath,
  removeTree,
  visitProfileFiles,
} from "./local-profiles.js";
import { isTransientProfilePath, validProfileTreeDepth } from "./profile-tree.js";

// Resolve the pinned archive dependency only when persistence is used.
const require = createRequire(import.meta.url);
// Resolve only when archiving: the existing minimal Linux isolation fixture has no archive dependency.
const tar = () => require("tar-stream");
export const MAX_ARCHIVE_BYTES = 256 * 1024 * 1024;
const MAX_PROFILE_BYTES = 512 * 1024 * 1024;
const MAX_FILES = 100000;
const parseVersion = (value: string) =>
  /^(Google Chrome(?: for Testing)?|Chromium) (\d+)\.(\d+)\.(\d+)\.(\d+)$/.exec(value);
const version = async (signal?: AbortSignal) => {
  const binary = browserBinaries[resolveBrowserEngine(process.env.BROWSER_ENGINE)];
  try {
    const value = (
      await fs.readFile(binary.version, {
        encoding: "utf8",
        signal,
      })
    ).trim();
    if (!parseVersion(value)) throw Error("browser_profile_restore_incompatible");
    return value;
  } catch (error) {
    // Standalone installations may not have the image's build-time version.
    if (error.code !== "ENOENT") throw error;
  }
  const value = await promisify(execFile)(binary.executable, ["--version"], {
    timeout: 10_000,
    signal,
    maxBuffer: 4096,
  }).then((r) => r.stdout.trim());
  if (!parseVersion(value)) throw Error("browser_profile_restore_incompatible");
  return value;
};
export type ProfileRestoreMode =
  "fresh" | "full" | "migrated" | "cookies_only_fallback";

function restoreMode(
  saved: unknown,
  current: unknown,
): Exclude<ProfileRestoreMode, "fresh"> | null {
  if (
    typeof saved !== "string" ||
    !saved ||
    saved.length >= 256 ||
    typeof current !== "string"
  )
    return null;
  const after = parseVersion(current);
  if (!after) return null;
  const before = parseVersion(saved);
  if (!before) return "cookies_only_fallback";
  for (let index = 2; index < 6; index++) {
    const prev = Number(before[index]),
      next = Number(after[index]);
    if (prev !== next) return next > prev ? "migrated" : "cookies_only_fallback";
  }
  return before[1] === after[1] ? "full" : "migrated";
}
const ZSTD_MAGIC = Buffer.from([0x28, 0xb5, 0x2f, 0xfd]);

async function isZstdFile(filePath: string): Promise<boolean> {
  const handle = await fs.open(filePath, "r");
  try {
    const header = Buffer.alloc(4);
    const { bytesRead } = await handle.read(header, 0, 4, 0);
    return bytesRead === 4 && header.equals(ZSTD_MAGIC);
  } finally {
    await handle.close();
  }
}

const transient = isTransientProfilePath;
function measureArchive(limit: number) {
  let byteSize = 0;
  const hash = createHash("sha256");
  const stream = new Transform({
    transform(chunk: Buffer, _, callback) {
      byteSize += chunk.length;
      if (byteSize > limit) return callback(Error("browser_profile_capacity_exceeded"));
      hash.update(chunk);
      callback(null, chunk);
    },
  });
  return { stream, result: () => ({ byteSize, sha256: hash.digest("hex") }) };
}
function safeName(name) {
  return (
    typeof name === "string" &&
    name.length < 4096 &&
    !name.includes("\\") &&
    !name.includes("\0") &&
    !path.posix.isAbsolute(name) &&
    name.split("/").every((part) => part && part !== "." && part !== "..") &&
    (name === "profile" || name.startsWith("profile/") || name === "cookies.json")
  );
}
async function extract(
  plain: string,
  root: string,
  uid: number,
  gid = uid,
  signal?: AbortSignal,
  cookiesOnly = false,
) {
  const unpack = tar().extract();
  let bytes = 0,
    count = 0,
    cookiesExtracted = false;
  let pending: Promise<void>;
  unpack.on("entry", (header, stream, next) => {
    pending = (async () => {
      signal?.throwIfAborted();
      if (
        !safeName(header.name) ||
        !validProfileTreeDepth(header.name) ||
        !["file", "directory"].includes(header.type) ||
        (header.name === "cookies.json" && header.type !== "file") ||
        ++count > MAX_FILES ||
        !Number.isSafeInteger(header.size) ||
        header.size < 0 ||
        (bytes += header.size) > MAX_PROFILE_BYTES
      )
        throw Error("browser_profile_archive_invalid");
      if (transient(header.name) || (cookiesOnly && header.name !== "cookies.json")) {
        stream.once("end", next);
        stream.resume();
        return;
      }
      const target = path.join(root, header.name);
      if (header.type === "directory") {
        await fs.mkdir(target, { recursive: true, mode: 0o700 });
        stream.resume();
      } else {
        await fs.mkdir(path.dirname(target), { recursive: true, mode: 0o700 });
        await pipeline(
          stream,
          createWriteStream(target, { flags: "wx", mode: 0o600 }),
          { signal },
        );
        if (header.name === "cookies.json") cookiesExtracted = true;
      }
      signal?.throwIfAborted();
      next();
    })().catch((error) => unpack.destroy(error));
  });
  try {
    const compressed = await isZstdFile(plain);
    if (compressed)
      await pipeline(createReadStream(plain), createZstdDecompress(), unpack, {
        signal,
      });
    else await pipeline(createReadStream(plain), unpack, { signal });
  } finally {
    // Drain an in-flight filesystem operation before releasing Profile ownership.
    await pending;
  }
  const profileDir = path.join(root, "profile");
  if (cookiesOnly) {
    await fs.mkdir(profileDir, { mode: 0o700 });
    signal?.throwIfAborted();
    await fs.chown(profileDir, uid, gid);
    return { cookiesExtracted };
  }
  // Keep the new Profile root private until all descendants have been processed.
  async function own(dir) {
    const entries = await fs.readdir(dir, { withFileTypes: true });
    await visitProfileFiles(entries, async (name) => {
      signal?.throwIfAborted();
      await fs.chown(path.join(dir, name), uid, gid);
    });
    for (const item of entries) {
      if (!item.isDirectory()) continue;
      signal?.throwIfAborted();
      const file = path.join(dir, item.name);
      await own(file);
      signal?.throwIfAborted();
      await fs.chown(file, uid, gid);
    }
  }
  await own(profileDir);
  signal?.throwIfAborted();
  await fs.chown(profileDir, uid, gid);
  return { cookiesExtracted };
}
async function pack(
  root: string,
  output: string,
  cipher: CipherGCM,
  measurement: Transform,
  signal?: AbortSignal,
  compression: "none" | "zstd" = "none",
) {
  const archive = tar().pack();
  const writing =
    compression === "zstd"
      ? pipeline(
          archive,
          createZstdCompress(),
          cipher,
          measurement,
          createWriteStream(output, { flags: "wx", mode: 0o600 }),
          { signal },
        )
      : pipeline(
          archive,
          cipher,
          measurement,
          createWriteStream(output, { flags: "wx", mode: 0o600 }),
          { signal },
        );
  writing.catch(() => {});
  let bytes = 0,
    count = 0;
  // The execution UID still owns the Profile here, so read only through descriptors opened without following links.
  async function visit(relative: string, location: string) {
    signal?.throwIfAborted();
    if (transient(relative)) return;
    if (!safeName(relative)) throw Error("browser_profile_entry_unsafe");
    // Each level holds a descriptor, so one Profile cannot exhaust descriptors other executions share.
    if (relative.split("/").length > MAX_TREE_DEPTH)
      throw Error("browser_profile_capacity_exceeded");
    const file = await fs.open(location, noFollowFlags).catch((error) => {
      throw ["ELOOP", "ENXIO"].includes(error.code)
        ? Error("browser_profile_entry_unsafe")
        : error;
    });
    try {
      const stat = await file.stat();
      signal?.throwIfAborted();
      if (
        ++count > MAX_FILES ||
        (!stat.isFile() && !stat.isDirectory()) ||
        (stat.nlink > 1 && stat.isFile())
      )
        throw Error("browser_profile_entry_unsafe");
      if (stat.isDirectory()) {
        await new Promise<void>((resolve, reject) =>
          archive.entry({ name: relative, type: "directory", mode: 0o700 }, (error) =>
            error ? reject(error) : resolve(),
          ),
        );
        const directory = pinnedPath(file, location);
        for (const child of (await fs.readdir(directory)).sort())
          await visit(relative + "/" + child, path.join(directory, child));
      } else {
        if ((bytes += stat.size) > MAX_PROFILE_BYTES)
          throw Error("browser_profile_capacity_exceeded");
        const entry = archive.entry({
          name: relative,
          size: stat.size,
          mode: 0o600,
        });
        await pipeline(file.createReadStream({ autoClose: false, start: 0 }), entry, {
          signal,
        });
      }
    } finally {
      await file.close();
    }
  }
  try {
    await visit("profile", path.join(root, "profile"));
    if (await fs.stat(path.join(root, "cookies.json")).catch(() => null))
      await visit("cookies.json", path.join(root, "cookies.json"));
    archive.finalize();
    await writing;
  } catch (error) {
    archive.destroy(error);
    await writing.catch(() => {});
    throw error;
  }
}

/** Browser-owned archive lifecycle. Host only grants HTTP access and records the confirmed reference. */
export function createProfileArchive({
  browserVersion = version,
  fetchImpl = fetch,
  compression = "none",
}: {
  browserVersion?: (signal?: AbortSignal) => Promise<string>;
  fetchImpl?: (input: any, init?: any) => Promise<Response>;
  compression?: "none" | "zstd";
} = {}) {
  return {
    async restore(entry, archive, signal) {
      signal?.throwIfAborted();
      if (archive?.error) throw Error("browser_profile_source_unavailable");
      const seed = archive.seed,
        currentVersion = await browserVersion(signal),
        root = entry.journalDir;
      signal?.throwIfAborted();
      entry.previousSha256 = seed?.sha256 ?? null;
      const mode: ProfileRestoreMode | null = seed
        ? restoreMode(seed.browserVersion, currentVersion)
        : "fresh";
      if (
        seed &&
        (seed.schema !== "browser-sandbox.profile/v1" ||
          !mode ||
          !/^[a-f0-9]{64}$/.test(seed.key ?? "") ||
          !/^[a-f0-9]{64}$/.test(seed.sha256 ?? "") ||
          !/^[a-f0-9]{24}$/.test(seed.iv ?? "") ||
          !/^[a-f0-9]{32}$/.test(seed.tag ?? "") ||
          !Number.isSafeInteger(seed.byteSize) ||
          seed.byteSize < 1 ||
          seed.byteSize > MAX_ARCHIVE_BYTES)
      )
        throw Error("browser_profile_restore_incompatible");
      const plain = path.join(root, "restore.tar");
      try {
        // Remove staging from an interrupted restore before allocating the new file.
        await fs.rm(path.join(root, "restore.bin"), { force: true });
        if (seed) {
          await fs.rm(plain, { force: true });
          const measurement = measureArchive(seed.byteSize);
          const decipher = createDecipheriv(
            "aes-256-gcm",
            Buffer.from(seed.key, "hex"),
            Buffer.from(seed.iv, "hex"),
          );
          decipher.setAAD(Buffer.from(entry.profileId + "\n" + seed.browserVersion));
          decipher.setAuthTag(Buffer.from(seed.tag, "hex"));
          const response = await fetchImpl(seed.url, {
            redirect: "error",
            signal: AbortSignal.any([
              AbortSignal.timeout(120000),
              ...(signal ? [signal] : []),
            ]),
          });
          if (!response.ok || !response.body)
            throw Error("browser_profile_download_failed");
          // GCM emits plaintext before it verifies the tag. Keep it private until
          // the pipeline authenticates it and the ciphertext matches the seed.
          await pipeline(
            Readable.fromWeb(
              response.body as import("node:stream/web").ReadableStream<Uint8Array>,
            ),
            measurement.stream,
            decipher,
            createWriteStream(plain, { flags: "wx", mode: 0o600 }),
            { signal },
          );
          const { byteSize, sha256 } = measurement.result();
          if (byteSize !== seed.byteSize || sha256 !== seed.sha256)
            throw Error("browser_profile_digest_mismatch");
        }
        signal?.throwIfAborted();
        await removeTree(entry.profileDir, signal);
        await fs.rm(path.join(root, "cookies.json"), { force: true });
        let cookiesExtracted = false;
        if (seed) {
          ({ cookiesExtracted } = await extract(
            plain,
            root,
            entry.uid,
            entry.gid ?? entry.uid,
            signal,
            mode === "cookies_only_fallback",
          ));
        } else {
          await fs.mkdir(entry.profileDir, { mode: 0o700 });
          await fs.chown(entry.profileDir, entry.uid, entry.gid ?? entry.uid);
        }
        signal?.throwIfAborted();
        entry.profileVersion = currentVersion;
        return {
          mode,
          savedVersion: seed?.browserVersion ?? null,
          currentVersion,
          cookiesExtracted,
        };
      } catch {
        throw Error("browser_profile_restore_failed");
      } finally {
        await fs.rm(plain, { force: true });
      }
    },
    async save(entry, archive, signal) {
      const target = archive?.target;
      if (!target || !/^[a-f0-9]{64}$/.test(target.key ?? ""))
        throw Error("browser_profile_source_unavailable");
      const root = entry.journalDir,
        encrypted = path.join(root, "checkpoint.bin");
      try {
        signal?.throwIfAborted();
        // Remove any checkpoint left by an older runtime.
        await fs.rm(path.join(root, "checkpoint.tar"), { force: true });
        await fs.rm(encrypted, { force: true });
        await clearWindowState(entry.profileDir, signal);
        const iv = randomBytes(12),
          cipher = createCipheriv("aes-256-gcm", Buffer.from(target.key, "hex"), iv);
        cipher.setAAD(Buffer.from(entry.profileId + "\n" + entry.profileVersion));
        const measurement = measureArchive(MAX_ARCHIVE_BYTES);
        await pack(root, encrypted, cipher, measurement.stream, signal, compression);
        const { byteSize, sha256 } = measurement.result();
        signal?.throwIfAborted();
        const uploadSignal = AbortSignal.any([
          AbortSignal.timeout(120000),
          ...(signal ? [signal] : []),
        ]);
        const response = await fetchImpl(target.url, {
          method: "PUT",
          headers: { ...target.headers, "content-length": String(byteSize) },
          body: createReadStream(encrypted),
          duplex: "half",
          redirect: "error",
          signal: uploadSignal,
        });
        signal?.throwIfAborted();
        if (!response.ok) throw Error("browser_profile_upload_failed");
        return {
          used: true,
          previousSha256: entry.previousSha256,
          archive: {
            schema: "browser-sandbox.profile/v1",
            browserVersion: entry.profileVersion,
            iv: iv.toString("hex"),
            tag: cipher.getAuthTag().toString("hex"),
            sha256,
            byteSize,
            objectKey: target.objectKey,
            keyMaterial: target.keyMaterial,
          },
        };
      } finally {
        await fs.rm(encrypted, { force: true });
      }
    },
  };
}
