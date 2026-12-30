import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createCipheriv, createDecipheriv, createHash, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { zstdDecompressSync } from "node:zlib";
import tar from "tar-stream";
import { createProfileArchive } from "../dist/profiles.js";

test("restore keeps the new tree private until extraction and ownership transfer complete", {
  skip: process.platform !== "linux" || process.getuid?.() !== 0,
}, async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-ownership-"));
  await fs.chmod(root, 0o711);
  const outside = path.join(root, "outside");
  const journalDir = path.join(root, "journal");
  await fs.mkdir(outside, { mode: 0o700 });
  await fs.mkdir(journalDir, { mode: 0o711 });
  const entry = {
    profileId: "race",
    uid: 100001,
    journalDir,
    profileDir: path.join(journalDir, "profile"),
  };
  const pack = tar.pack();
  const chunks = [];
  const collected = (async () => {
    for await (const chunk of pack) chunks.push(chunk);
  })();
  pack.entry({ name: "profile", type: "directory" });
  pack.entry({ name: "profile/redirect", type: "directory" });
  pack.entry({ name: "profile/redirect/payload" }, "restored");
  pack.finalize();
  await collected;
  const key = Buffer.alloc(32, 1),
    iv = Buffer.alloc(12, 2);
  const browserVersion = "Google Chrome 146.0.7680.177";
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(Buffer.from(entry.profileId + "\n" + browserVersion));
  const encrypted = Buffer.concat([
    cipher.update(Buffer.concat(chunks)),
    cipher.final(),
  ]);
  const archive = createProfileArchive({
    browserVersion: async () => browserVersion,
    fetchImpl: async () => new Response(encrypted),
  });
  let attempted = false;
  const chown = fs.chown.bind(fs);
  t.mock.method(fs, "chown", async (name, uid, gid) => {
    await chown(name, uid, gid);
    if (name !== entry.profileDir || uid !== entry.uid || attempted) return;
    attempted = true;
    // Schedule the execution UID exactly when root first grants traversal.
    execFileSync(
      process.execPath,
      [
        "-e",
        `
      try { require('node:fs').symlinkSync(process.argv[1], process.argv[2]); }
      catch (error) { if (!['EEXIST', 'EACCES'].includes(error.code)) throw error; }
    `,
        outside,
        path.join(entry.profileDir, "redirect"),
      ],
      { uid: entry.uid, gid: entry.uid },
    );
  });
  try {
    await archive.restore(entry, {
      seed: {
        schema: "browser-sandbox.profile/v1",
        browserVersion,
        key: key.toString("hex"),
        iv: iv.toString("hex"),
        tag: cipher.getAuthTag().toString("hex"),
        sha256: createHash("sha256").update(encrypted).digest("hex"),
        byteSize: encrypted.length,
        url: "archive",
      },
    });
    assert(attempted);
    assert.equal((await fs.stat(outside)).uid, 0);
    assert.deepEqual(await fs.readdir(outside), []);
    assert.equal(
      await fs.readFile(path.join(entry.profileDir, "redirect", "payload"), "utf8"),
      "restored",
    );
    assert.equal(
      (await fs.stat(path.join(entry.profileDir, "redirect", "payload"))).uid,
      entry.uid,
    );
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("runtime stages at most one archive copy and cold restores only the same Profile", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "profile-archive-")),
    objects = new Map();
  let savingJournal, saveStagingBytes, restoreStagingBytes;
  const stagedBytes = async (journalDir) => {
    const files = (await fs.readdir(journalDir, { withFileTypes: true })).filter(
      (entry) => entry.isFile(),
    );
    const stats = await Promise.all(
      files.map((entry) => fs.stat(path.join(journalDir, entry.name))),
    );
    return stats.reduce((bytes, stat) => bytes + stat.size, 0);
  };
  const archive = createProfileArchive({
    browserVersion: async () => "Google Chrome 146.0.7680.177",
    fetchImpl: async (url, options) => {
      if (options?.method === "PUT") {
        saveStagingBytes = await stagedBytes(savingJournal);
        const chunks = [];
        for await (const chunk of options.body) chunks.push(chunk);
        const encrypted = Buffer.concat(chunks);
        assert.equal(options.headers["content-length"], String(encrypted.length));
        objects.set(url, encrypted);
        return new Response("", { status: 200 });
      }
      return new Response(objects.get(url), {
        status: objects.has(url) ? 200 : 404,
      });
    },
  });
  const entry = async (profileId = "generic:profile-a") => {
    const journalDir = path.join(root, randomUUID());
    await fs.mkdir(journalDir);
    return {
      profileId,
      uid: process.getuid(),
      gid: process.getgid(),
      journalDir,
      profileDir: path.join(journalDir, "profile"),
    };
  };
  const target = {
    url: "object-a",
    key: "a".repeat(64),
    headers: {},
    objectKey: "object-a",
    keyMaterial: { wrapped: true },
  };
  try {
    const a = await entry();
    savingJournal = a.journalDir;
    await archive.restore(a, { seed: null });
    await fs.mkdir(path.join(a.profileDir, "Default", "IndexedDB"), {
      recursive: true,
    });
    await fs.writeFile(
      path.join(a.profileDir, "Default", "IndexedDB", "blob"),
      "native-blob",
    );
    await fs.writeFile(
      path.join(a.profileDir, "Default", "IndexedDB", "SingletonUserData"),
      "retain",
    );
    const result = await archive.save(a, { target });
    assert.equal(result.previousSha256, null);
    const encrypted = objects.get("object-a");
    assert.equal(result.archive.byteSize, encrypted.length);
    assert(encrypted.length < 1024, "small Profile should compress below tar padding");
    assert.equal(
      result.archive.sha256,
      createHash("sha256").update(encrypted).digest("hex"),
    );
    assert(!encrypted.includes(Buffer.from("native-blob")));
    assert(!JSON.stringify(result).includes(target.key));
    await fs.rm(a.journalDir, { recursive: true });
    const seed = { ...result.archive, url: "object-a", key: target.key };
    const b = await entry();
    await fs.writeFile(path.join(b.journalDir, "restore.bin"), encrypted);
    await fs.writeFile(path.join(b.journalDir, "restore.tar"), "interrupted restore");
    const mkdir = fs.mkdir.bind(fs);
    const makeDirectory = t.mock.method(fs, "mkdir", async (name, ...options) => {
      if (name === b.profileDir) restoreStagingBytes = await stagedBytes(b.journalDir);
      return mkdir(name, ...options);
    });
    let active = 0,
      peak = 0;
    const chown = fs.chown.bind(fs);
    const ownership = t.mock.method(fs, "chown", async (...args) => {
      peak = Math.max(peak, ++active);
      try {
        await chown(...args);
      } finally {
        active--;
      }
    });
    try {
      await archive.restore(b, { seed });
      assert.equal(peak, 2);
    } finally {
      ownership.mock.restore();
      makeDirectory.mock.restore();
    }
    assert(
      saveStagingBytes <= encrypted.length && restoreStagingBytes <= encrypted.length,
      `staging held ${saveStagingBytes} save bytes and ${restoreStagingBytes} restore bytes for a ${encrypted.length}-byte archive`,
    );
    assert.equal(
      await fs.readFile(
        path.join(b.profileDir, "Default", "IndexedDB", "blob"),
        "utf8",
      ),
      "native-blob",
    );
    assert.equal(
      await fs.readFile(
        path.join(b.profileDir, "Default", "IndexedDB", "SingletonUserData"),
        "utf8",
      ),
      "retain",
    );
    const journal = path.join(b.journalDir, "cookies.json");
    await fs.writeFile(journal, "existing journal");
    const wrongDigest = "0".repeat(64);
    const wrongTag = (seed.tag[0] === "0" ? "1" : "0") + seed.tag.slice(1);
    const cipher = createCipheriv(
      "aes-256-gcm",
      Buffer.from(target.key, "hex"),
      Buffer.alloc(12, 3),
    );
    cipher.setAAD(Buffer.from(b.profileId + "\n" + seed.browserVersion));
    const unknown = Buffer.concat([cipher.update("unknown format"), cipher.final()]);
    objects.set("future", unknown);
    for (const alteredSeed of [
      { ...seed, byteSize: seed.byteSize - 1 },
      { ...seed, byteSize: seed.byteSize + 1 },
      { ...seed, sha256: wrongDigest },
      { ...seed, tag: wrongTag },
      {
        ...seed,
        url: "future",
        iv: Buffer.alloc(12, 3).toString("hex"),
        tag: cipher.getAuthTag().toString("hex"),
        sha256: createHash("sha256").update(unknown).digest("hex"),
        byteSize: unknown.length,
      },
    ]) {
      await assert.rejects(archive.restore(b, { seed: alteredSeed }), /restore_failed/);
      assert.equal(
        await fs.readFile(
          path.join(b.profileDir, "Default", "IndexedDB", "blob"),
          "utf8",
        ),
        "native-blob",
      );
      assert.equal(await fs.readFile(journal, "utf8"), "existing journal");
      assert.deepEqual((await fs.readdir(b.journalDir)).sort(), [
        "cookies.json",
        "profile",
      ]);
    }
    const foreign = await entry("generic:profile-b");
    await assert.rejects(archive.restore(foreign, { seed }), /restore_failed/);
    await assert.rejects(fs.stat(foreign.profileDir), { code: "ENOENT" });
    const upgrade = createProfileArchive({
      browserVersion: async () => "Google Chrome 147.0.7700.1",
      fetchImpl: async () => new Response(objects.get("object-a")),
    });
    const c = await entry();
    await upgrade.restore(c, { seed });
    assert.equal(c.profileVersion, "Google Chrome 147.0.7700.1");
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("save cancellation stops filesystem traversal and preserves the recoverable Profile", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-cancel-"));
  const entry = {
    journalDir: root,
    profileDir: path.join(root, "profile"),
    profileId: "cancel",
    profileVersion: "Google Chrome 146.0.7680.177",
  };
  const controller = new AbortController();
  await fs.mkdir(entry.profileDir);
  await fs.writeFile(path.join(entry.profileDir, "saved"), "recoverable");
  const readdir = fs.readdir.bind(fs),
    open = fs.open.bind(fs);
  let continued = false;
  // Linux traverses through /proc/self/fd, so the first listing is the Profile root.
  t.mock.method(fs, "readdir", async (...args) => {
    const result = await readdir(...args);
    controller.abort();
    return result;
  });
  t.mock.method(fs, "open", async (name, ...args) => {
    if (controller.signal.aborted && String(name).endsWith("/saved")) continued = true;
    return open(name, ...args);
  });
  const archive = createProfileArchive({
    fetchImpl: async () => {
      throw Error("must not upload");
    },
  });
  try {
    await assert.rejects(
      archive.save(
        entry,
        { target: { key: "a".repeat(64), url: "unused" } },
        controller.signal,
      ),
      { name: "AbortError" },
    );
    assert.equal(continued, false, "traversal continued after cancellation");
    assert.equal(
      await fs.readFile(path.join(entry.profileDir, "saved"), "utf8"),
      "recoverable",
    );
    assert.deepEqual((await fs.readdir(root)).sort(), ["profile"]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("save never follows a Profile entry the execution swaps for a link after inspection", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-swap-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const entry = {
    journalDir: path.join(root, "journal"),
    profileDir: path.join(root, "journal", "profile"),
    profileId: "swap",
    profileVersion: "Google Chrome 146.0.7680.177",
  };
  const victim = path.join(entry.profileDir, "a"),
    secret = path.join(root, "secret");
  await fs.mkdir(entry.profileDir, { recursive: true });
  await fs.writeFile(victim, "original");
  await fs.writeFile(secret, "SECRET!!");
  let swapped = false;
  const swap = async () => {
    if (swapped) return;
    swapped = true;
    await fs.unlink(victim);
    await fs.symlink(secret, victim);
  };
  // Swap right after the runtime inspects the entry, whichever call it uses.
  for (const method of ["open", "lstat"]) {
    const original = fs[method].bind(fs);
    t.mock.method(fs, method, async (name, ...args) => {
      const result = await original(name, ...args);
      if (path.basename(String(name)) === "a") await swap();
      return result;
    });
  }
  let uploaded;
  const archive = createProfileArchive({
    fetchImpl: async (_url, options) => {
      const chunks = [];
      for await (const chunk of options.body) chunks.push(chunk);
      uploaded = Buffer.concat(chunks);
      return new Response("", { status: 200 });
    },
  });
  const key = "a".repeat(64);
  try {
    const result = await archive
      .save(entry, { target: { key, url: "object" } })
      .catch((error) => ({ error }));
    assert.equal(swapped, true);
    if (result.error) {
      assert.match(result.error.message, /browser_profile_entry_unsafe/);
      return;
    }
    const decipher = createDecipheriv(
      "aes-256-gcm",
      Buffer.from(key, "hex"),
      Buffer.from(result.archive.iv, "hex"),
    );
    decipher.setAAD(Buffer.from(entry.profileId + "\n" + entry.profileVersion));
    decipher.setAuthTag(Buffer.from(result.archive.tag, "hex"));
    const plain = zstdDecompressSync(
      Buffer.concat([decipher.update(uploaded), decipher.final()]),
    );
    assert(
      !plain.includes(Buffer.from("SECRET!!")),
      "archived a file outside the Profile",
    );
    assert(plain.includes(Buffer.from("original")));
  } finally {
    t.mock.restoreAll();
  }
});

test("save rejects Profile nesting beyond the shared descriptor bound", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-deep-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const entry = {
    journalDir: root,
    profileDir: path.join(root, "profile"),
    profileId: "deep",
    profileVersion: "Google Chrome 146.0.7680.177",
  };
  let leaf = entry.profileDir;
  for (let depth = 0; depth < 130; depth++) leaf = path.join(leaf, "d");
  await fs.mkdir(leaf, { recursive: true });
  const archive = createProfileArchive({
    fetchImpl: async () => {
      throw Error("must not upload");
    },
  });
  await assert.rejects(
    archive.save(entry, { target: { key: "a".repeat(64), url: "unused" } }),
    /browser_profile_capacity_exceeded/,
  );
  assert.deepEqual((await fs.readdir(root)).sort(), ["profile"]);
});

test("restore clears the old Profile without following a directory swapped for a link", {
  skip: process.platform !== "linux",
}, async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-restore-swap-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const entry = {
    journalDir: path.join(root, "journal"),
    profileDir: path.join(root, "journal", "profile"),
    profileId: "restore-swap",
    uid: process.getuid(),
    gid: process.getgid(),
  };
  const outside = path.join(root, "outside");
  await fs.mkdir(path.join(entry.profileDir, "sub"), { recursive: true });
  await fs.writeFile(path.join(entry.profileDir, "sub", "old"), "old");
  await fs.mkdir(outside);
  await fs.writeFile(path.join(outside, "keep"), "keep");
  const open = fs.open.bind(fs);
  let swapped = false;
  t.mock.method(fs, "open", async (name, ...args) => {
    const handle = await open(name, ...args);
    if (!swapped && path.basename(String(name)) === "sub") {
      swapped = true;
      await fs.rename(path.join(entry.profileDir, "sub"), path.join(root, "moved"));
      await fs.symlink(outside, path.join(entry.profileDir, "sub"));
    }
    return handle;
  });
  try {
    await createProfileArchive({
      browserVersion: async () => "Google Chrome 146.0.7680.177",
    }).restore(entry, { seed: null });
  } finally {
    t.mock.restoreAll();
  }
  assert(swapped, "restore must clear the old Profile through pinned descriptors");
  assert.equal(await fs.readFile(path.join(outside, "keep"), "utf8"), "keep");
  assert.deepEqual(await fs.readdir(entry.profileDir), []);
});

test("restore cancellation drains pending writes before reporting failure and never hands off a partial tree", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "restore-cancel-"));
  const browserVersion = "Google Chrome 146.0.7680.177";
  let encrypted;
  const archive = createProfileArchive({
    browserVersion: async () => browserVersion,
    fetchImpl: async (_url, options) => {
      if (options?.method === "PUT") {
        const chunks = [];
        for await (const chunk of options.body) chunks.push(chunk);
        encrypted = Buffer.concat(chunks);
      }
      return new Response(encrypted);
    },
  });
  const entry = {
    journalDir: root,
    profileDir: path.join(root, "profile"),
    profileId: "cancel",
    uid: process.getuid(),
    gid: process.getgid(),
  };
  const target = { key: "a".repeat(64), url: "archive" };
  try {
    await archive.restore(entry, { seed: null });
    for (const name of ["first", "later"])
      await fs.mkdir(path.join(entry.profileDir, name));
    const saved = await archive.save(entry, { target });
    const controller = new AbortController(),
      reached = Promise.withResolvers(),
      pending = Promise.withResolvers();
    const mkdir = fs.mkdir.bind(fs);
    t.mock.method(fs, "mkdir", async (name, ...args) => {
      const result = await mkdir(name, ...args);
      if (name === path.join(entry.profileDir, "first")) {
        controller.abort();
        reached.resolve();
        await pending.promise;
      }
      return result;
    });
    let settled = false;
    const restoring = archive.restore(
      entry,
      { seed: { ...saved.archive, key: target.key, url: target.url } },
      controller.signal,
    );
    const rejected = assert
      .rejects(restoring, /browser_profile_restore_failed/)
      .finally(() => {
        settled = true;
      });
    try {
      await reached.promise;
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal(settled, false, "restore returned before the pending write drained");
    } finally {
      pending.resolve();
    }
    await rejected;
    await assert.rejects(fs.stat(path.join(entry.profileDir, "later")), {
      code: "ENOENT",
    });
    assert.deepEqual((await fs.readdir(root)).sort(), ["profile"]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

async function packEncrypted(entries, browserVersion, profileId = "tenant/custom") {
  const pack = tar.pack();
  const chunks = [];
  const collected = (async () => {
    for await (const chunk of pack) chunks.push(chunk);
  })();
  for (const [name, content] of entries) {
    if (content === null) pack.entry({ name, type: "directory" });
    else pack.entry({ name }, content);
  }
  pack.finalize();
  await collected;
  const key = Buffer.alloc(32, 7),
    iv = Buffer.alloc(12, 8);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(Buffer.from(`${profileId}\n${browserVersion}`));
  const encrypted = Buffer.concat([
    cipher.update(Buffer.concat(chunks)),
    cipher.final(),
  ]);
  return {
    encrypted,
    seed: {
      schema: "browser-sandbox.profile/v1",
      browserVersion,
      key: key.toString("hex"),
      iv: iv.toString("hex"),
      tag: cipher.getAuthTag().toString("hex"),
      sha256: createHash("sha256").update(encrypted).digest("hex"),
      byteSize: encrypted.length,
      url: "archive",
    },
  };
}

test("restore migrates across Chromium family upgrades and falls back to cookies.json on downgrades", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-tiered-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const objects = new Map();
  const makeArchive = (browserVersion) =>
    createProfileArchive({
      browserVersion: async () => browserVersion,
      fetchImpl: async (url, options) => {
        if (options?.method === "PUT") {
          const chunks = [];
          for await (const chunk of options.body) chunks.push(chunk);
          objects.set(url, Buffer.concat(chunks));
          return new Response("", { status: 200 });
        }
        return new Response(objects.get(url), { status: objects.has(url) ? 200 : 404 });
      },
    });
  const makeEntry = async () => {
    const journalDir = path.join(root, randomUUID());
    await fs.mkdir(journalDir);
    return {
      profileId: "tenant/cross-engine",
      uid: process.getuid(),
      gid: process.getgid(),
      journalDir,
      profileDir: path.join(journalDir, "profile"),
    };
  };
  const saveSeed = async (arch, entry, id) => {
    const key = id.repeat(64);
    const saved = await arch.save(entry, {
      target: { key, url: id, headers: {}, objectKey: id },
    });
    return { saved, seed: { ...saved.archive, key, url: id } };
  };
  const cookiesJson = JSON.stringify([
    {
      name: "session_token",
      value: "abc123",
      domain: "example.com",
      path: "/",
      expires: Math.floor(Date.now() / 1000) + 3600,
      session: false,
      secure: true,
      httpOnly: true,
    },
  ]);

  const cloak = makeArchive("Chromium 146.0.7680.177");
  const chromium161 = makeArchive("Google Chrome for Testing 161.0.8219.4");

  // 1. Seed Chromium 146 archive, then upgrade to Google Chrome for Testing 161 (full migration).
  const e1 = await makeEntry();
  assert.equal((await cloak.restore(e1, { seed: null })).mode, "fresh");
  await fs.mkdir(path.join(e1.profileDir, "Default"), { recursive: true });
  await fs.writeFile(path.join(e1.profileDir, "Default", "state"), "cloak-146");
  await fs.writeFile(path.join(e1.journalDir, "cookies.json"), cookiesJson);
  const { seed: seed146 } = await saveSeed(cloak, e1, "1");

  const e2 = await makeEntry();
  assert.deepEqual(await chromium161.restore(e2, { seed: seed146 }), {
    mode: "migrated",
    savedVersion: "Chromium 146.0.7680.177",
    currentVersion: "Google Chrome for Testing 161.0.8219.4",
    cookiesExtracted: true,
  });
  assert.equal(
    await fs.readFile(path.join(e2.profileDir, "Default", "state"), "utf8"),
    "cloak-146",
  );
  assert.equal(
    await fs.readFile(path.join(e2.journalDir, "cookies.json"), "utf8"),
    cookiesJson,
  );
  assert.equal(e2.profileVersion, "Google Chrome for Testing 161.0.8219.4");
  const { saved: saved161, seed: seed161 } = await saveSeed(chromium161, e2, "2");

  // 2. Downgrade 161 -> 146 falls back to clean profile/ + cookies.json and overwrites head on save.
  const e3 = await makeEntry();
  await fs.mkdir(e3.profileDir, { recursive: true });
  await fs.writeFile(path.join(e3.profileDir, "stale"), "old");
  assert.deepEqual(await cloak.restore(e3, { seed: seed161 }), {
    mode: "cookies_only_fallback",
    savedVersion: "Google Chrome for Testing 161.0.8219.4",
    currentVersion: "Chromium 146.0.7680.177",
    cookiesExtracted: true,
  });
  assert.deepEqual(await fs.readdir(e3.profileDir), []);
  assert.equal(
    await fs.readFile(path.join(e3.journalDir, "cookies.json"), "utf8"),
    cookiesJson,
  );
  const { saved: savedRollback } = await saveSeed(cloak, e3, "3");
  assert.equal(savedRollback.previousSha256, saved161.archive.sha256);
  assert.equal(savedRollback.archive.browserVersion, "Chromium 146.0.7680.177");

  // 3. Downgrade of an archive without cookies.json proceeds with empty profile and cookiesExtracted: false.
  const e4 = await makeEntry();
  await chromium161.restore(e4, { seed: null });
  await fs.writeFile(path.join(e4.profileDir, "native"), "only-profile");
  const { seed: seedNoCookies } = await saveSeed(chromium161, e4, "4");
  const e5 = await makeEntry();
  assert.deepEqual(await cloak.restore(e5, { seed: seedNoCookies }), {
    mode: "cookies_only_fallback",
    savedVersion: "Google Chrome for Testing 161.0.8219.4",
    currentVersion: "Chromium 146.0.7680.177",
    cookiesExtracted: false,
  });
  assert.deepEqual(await fs.readdir(e5.profileDir), []);
  await assert.rejects(fs.stat(path.join(e5.journalDir, "cookies.json")), {
    code: "ENOENT",
  });

  // 4. Unsupported schema, invalid metadata, and tampered AAD reject without touching local state.
  await fs.writeFile(path.join(e5.profileDir, "keep"), "preserved");
  for (const [badSeed, expected] of [
    [
      { ...seed161, schema: "browser-sandbox.profile/v2" },
      /browser_profile_restore_incompatible/,
    ],
    [{ ...seed161, browserVersion: "" }, /browser_profile_restore_incompatible/],
    [
      { ...seed161, browserVersion: "Chromium 146.0.7680.177" },
      /browser_profile_restore_failed/,
    ],
  ]) {
    await assert.rejects(cloak.restore(e5, { seed: badSeed }), expected);
    assert.equal(
      await fs.readFile(path.join(e5.profileDir, "keep"), "utf8"),
      "preserved",
    );
  }
});

test("restore handles unknown engine fallback and rejects directory cookies.json entries", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "archive-custom-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const unknown = await packEncrypted(
    [
      ["profile", null],
      ["profile/foreign-db", "incompatible"],
      ["cookies.json", "[]"],
    ],
    "OtherBrowser 99.0.0.1",
  );
  const entry = {
    profileId: "tenant/custom",
    uid: process.getuid(),
    gid: process.getgid(),
    journalDir: root,
    profileDir: path.join(root, "profile"),
  };
  const archive = createProfileArchive({
    browserVersion: async () => "Chromium 146.0.7680.177",
    fetchImpl: async () => new Response(unknown.encrypted),
  });
  assert.deepEqual(await archive.restore(entry, { seed: unknown.seed }), {
    mode: "cookies_only_fallback",
    savedVersion: "OtherBrowser 99.0.0.1",
    currentVersion: "Chromium 146.0.7680.177",
    cookiesExtracted: true,
  });
  assert.deepEqual(await fs.readdir(entry.profileDir), []);
  assert.equal(await fs.readFile(path.join(root, "cookies.json"), "utf8"), "[]");

  const badCookies = await packEncrypted(
    [
      ["profile", null],
      ["cookies.json", null],
    ],
    "Google Chrome for Testing 161.0.8219.4",
  );
  const badArchive = createProfileArchive({
    browserVersion: async () => "Chromium 146.0.7680.177",
    fetchImpl: async () => new Response(badCookies.encrypted),
  });
  await assert.rejects(
    badArchive.restore(entry, { seed: badCookies.seed }),
    /browser_profile_restore_failed/,
  );
});

test("checkpoint packs small files without a stream per file and streams large files", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "checkpoint-files-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const entry = {
    journalDir: root,
    profileDir: path.join(root, "profile"),
    profileId: "mixed",
    uid: process.getuid(),
    gid: process.getgid(),
  };
  const target = { key: "a".repeat(64), url: "archive", objectKey: "mixed" };
  let saved;
  const archive = createProfileArchive({
    browserVersion: async () => "Chromium 146.0.7680.177",
    fetchImpl: async (_, opts) => {
      if (opts.method === "PUT") {
        saved = await new Response(opts.body).arrayBuffer();
        return new Response(null);
      }
      return new Response(saved);
    },
  });
  await archive.restore(entry, { seed: null });
  const sizes = [0, 4096, 65536, 65537, 262144];
  for (const size of sizes)
    await fs.writeFile(
      path.join(entry.profileDir, String(size)),
      Buffer.alloc(size, 42),
    );
  const streams = [];
  const open = fs.open.bind(fs);
  t.mock.method(fs, "open", async (name, ...args) => {
    const file = await open(name, ...args);
    const size = Number(path.basename(name));
    if (sizes.includes(size)) {
      const stream = file.createReadStream.bind(file);
      t.mock.method(file, "createReadStream", (opts) => {
        streams.push(size);
        return stream(opts);
      });
    }
    return file;
  });
  const result = await archive.save(entry, { target });
  assert.deepEqual(
    streams.sort((a, b) => a - b),
    [65537, 262144],
  );
  await archive.restore(entry, { seed: { ...result.archive, ...target } });
  for (const size of sizes)
    assert.deepEqual(
      await fs.readFile(path.join(entry.profileDir, String(size))),
      Buffer.alloc(size, 42),
    );
});
