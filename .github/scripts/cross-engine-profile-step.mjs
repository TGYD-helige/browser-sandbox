import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
  randomUUID,
} from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { createZstdDecompress } from "node:zlib";
import { archiveFixture } from "/opt/browser-sandbox/.github/scripts/benchmark-storage.mjs";
import { connectCdp } from "/opt/browser-sandbox/dist/cdp.js";
import { attachStorage, hostRequest } from "/opt/browser-sandbox/dist/host-client.js";

const APP_URL = "http://127.0.0.1:18080/app";
const IDB_PUT = `new Promise((resolve, reject) => {
  const req = indexedDB.open("cross_engine", 1);
  req.onupgradeneeded = () => req.result.createObjectStore("kv");
  req.onerror = () => reject(req.error);
  req.onsuccess = () => {
    const tx = req.result.transaction("kv", "readwrite");
    tx.objectStore("kv").put("saved-idb-146", "k");
    tx.oncomplete = () => resolve(true);
    tx.onerror = () => reject(tx.error);
  };
})`;
const IDB_GET = `new Promise((resolve, reject) => {
  const req = indexedDB.open("cross_engine", 1);
  req.onupgradeneeded = () => req.result.createObjectStore("kv");
  req.onerror = () => reject(req.error);
  req.onsuccess = () => {
    const tx = req.result.transaction("kv", "readonly");
    const get = tx.objectStore("kv").get("k");
    get.onsuccess = () => resolve(get.result ?? null);
    get.onerror = () => reject(get.error);
  };
})`;

async function stripCookiesJournal(storeDir, nativeDir, savedMeta, profileId) {
  const tar = createRequire("/opt/browser-sandbox/package.json")("tar-stream");
  const encrypted = await readFile(join(storeDir, "isolated-archive"));
  const decipher = createDecipheriv(
    "aes-256-gcm",
    Buffer.from(savedMeta.key, "hex"),
    Buffer.from(savedMeta.archive.iv, "hex"),
  );
  const aad = Buffer.from(`${profileId}\n${savedMeta.archive.browserVersion}`);
  decipher.setAAD(aad);
  decipher.setAuthTag(Buffer.from(savedMeta.archive.tag, "hex"));
  const plain = Buffer.concat([decipher.update(encrypted), decipher.final()]);

  const extract = tar.extract();
  const pack = tar.pack();
  const packedChunks = [];
  const collecting = (async () => {
    for await (const chunk of pack) packedChunks.push(chunk);
  })();
  let sawNativeCookiesDb = false,
    strippedJournal = false;
  extract.on("entry", (header, stream, next) => {
    if (header.name === "cookies.json") {
      strippedJournal = true;
      stream.once("end", next);
      stream.resume();
      return;
    }
    if (
      (header.name === "profile/Default/Cookies" ||
        header.name === "profile/Default/Network/Cookies") &&
      header.type === "file" &&
      header.size > 0
    )
      sawNativeCookiesDb = true;
    if (header.type === "directory") {
      stream.resume();
      pack.entry(header, next);
      return;
    }
    const entry = pack.entry(header, next);
    stream.pipe(entry);
  });
  const source = Readable.from([plain]);
  if (plain.readUInt32LE() === 0xfd2fb528)
    await pipeline(source, createZstdDecompress(), extract);
  else await pipeline(source, extract);
  pack.finalize();
  await collecting;
  assert(sawNativeCookiesDb, "Seed archive missing persisted native SQLite Cookies DB");
  assert(strippedJournal, "Seed archive missing cookies.json to strip");

  const key = randomBytes(32),
    iv = randomBytes(12);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(aad);
  const reencrypted = Buffer.concat([
    cipher.update(Buffer.concat(packedChunks)),
    cipher.final(),
  ]);
  await writeFile(join(nativeDir, "isolated-archive"), reencrypted);
  return {
    key: key.toString("hex"),
    archive: {
      ...savedMeta.archive,
      iv: iv.toString("hex"),
      tag: cipher.getAuthTag().toString("hex"),
      sha256: createHash("sha256").update(reencrypted).digest("hex"),
      byteSize: reencrypted.length,
    },
  };
}

if (process.argv[2] === "worker") {
  const phase = process.argv[3];
  const cdp = await connectCdp(process.env.BROWSER_WS_ENDPOINT);
  try {
    const version = await cdp.call("Browser.getVersion");
    const { targetId } = await cdp.call("Target.createTarget", { url: APP_URL });
    const { sessionId } = await cdp.call("Target.attachToTarget", {
      targetId,
      flatten: true,
    });
    const evalValue = async (expression, awaitPromise = false) => {
      const reply = await cdp.call(
        "Runtime.evaluate",
        { expression, awaitPromise, returnByValue: true },
        sessionId,
      );
      assert.equal(reply.exceptionDetails, undefined, `Evaluate failed: ${expression}`);
      return reply.result?.value;
    };
    let loaded = false;
    for (let attempt = 0; attempt < 200; attempt++) {
      try {
        if (
          (await evalValue(
            `location.href === ${JSON.stringify(APP_URL)} && document.readyState === "complete"`,
          )) === true
        ) {
          loaded = true;
          break;
        }
      } catch {}
      await delay(25);
    }
    assert(loaded, `Page did not finish loading ${APP_URL}`);
    const expires = Math.floor(Date.now() / 1000) + 86400;
    if (phase === "seed") {
      await cdp.call("Storage.setCookies", {
        cookies: [
          {
            name: "cloak_cookie",
            value: "v1",
            domain: "127.0.0.1",
            path: "/",
            expires,
          },
        ],
      });
      await evalValue("localStorage.setItem('cloak_ls', 'saved-146')");
      assert.equal(await evalValue(IDB_PUT, true), true);
    } else if (phase === "upgrade-native") {
      // cookies.json was stripped; this verifies Chrome 161 natively decrypts CloakBrowser 146's SQLite Cookies DB (os_crypt).
      const { cookies } = await cdp.call("Storage.getCookies");
      assert.equal(
        cookies.find((c) => c.name === "cloak_cookie")?.value,
        "v1",
        "Native os_crypt cookie migration failed without cookies.json",
      );
      assert.equal(await evalValue("localStorage.getItem('cloak_ls')"), "saved-146");
      assert.equal(await evalValue(IDB_GET, true), "saved-idb-146");
    } else if (phase === "upgrade") {
      const { cookies } = await cdp.call("Storage.getCookies");
      assert.equal(cookies.find((c) => c.name === "cloak_cookie")?.value, "v1");
      assert.equal(await evalValue("localStorage.getItem('cloak_ls')"), "saved-146");
      assert.equal(await evalValue(IDB_GET, true), "saved-idb-146");
      await cdp.call("Storage.setCookies", {
        cookies: [
          {
            name: "chromium_cookie",
            value: "v2",
            domain: "127.0.0.1",
            path: "/",
            expires,
          },
        ],
      });
      await evalValue("localStorage.setItem('chromium_ls', 'saved-161')");
    } else if (phase === "downgrade") {
      const { cookies } = await cdp.call("Storage.getCookies");
      assert.equal(cookies.find((c) => c.name === "cloak_cookie")?.value, "v1");
      assert.equal(cookies.find((c) => c.name === "chromium_cookie")?.value, "v2");
      assert.equal(await evalValue("localStorage.getItem('chromium_ls')"), null);
    }
    console.log(JSON.stringify({ phase, product: version.product, ok: true }));
  } finally {
    cdp.close();
    await cdp.closed;
  }
} else {
  const [, , phase, storeDir] = process.argv;
  assert(
    ["seed", "upgrade-native", "upgrade", "downgrade"].includes(phase),
    `Unknown phase ${phase}`,
  );
  assert(storeDir, "Missing store directory");
  const socket = process.env.BROWSER_CONTROL_SOCKET;
  const metaPath = join(storeDir, "meta.json");
  let savedMeta = await readFile(metaPath, "utf8")
    .then(JSON.parse)
    .catch((error) => {
      if (error.code === "ENOENT") return null;
      throw error;
    });
  const profileId = "cross-engine/profile";
  const nativeOnly = phase === "upgrade-native";
  const executionId = randomUUID();
  const uid = 100021;
  const registration = { executionId, executorUid: uid, profileId };
  let nativeDir = null,
    activeMeta = savedMeta,
    archive,
    site,
    pendingKey = null,
    storage,
    child,
    registered = false,
    finalized = false;
  try {
    if (nativeOnly) {
      assert(savedMeta, "upgrade-native requires prior seed archive");
      nativeDir = await mkdtemp(join(tmpdir(), "cross-native-"));
      activeMeta = await stripCookiesJournal(storeDir, nativeDir, savedMeta, profileId);
    }
    archive = await archiveFixture(nativeDir ?? storeDir);
    site = createServer((_req, res) =>
      res
        .writeHead(200, { "content-type": "text/html" })
        .end("<!doctype html><title>cross-engine</title><h1>ok</h1>"),
    );
    site.listen(18080, "127.0.0.1");
    await once(site, "listening");
    storage = await attachStorage(socket, registration, {
      load: async () => ({
        seed: activeMeta
          ? { ...activeMeta.archive, key: activeMeta.key, url: archive.url }
          : null,
      }),
      save: async () => {
        pendingKey = randomBytes(32).toString("hex");
        return {
          target: { key: pendingKey, objectKey: "cross-engine", url: archive.url },
        };
      },
      commit: async (result) => {
        assert.equal(result.previousSha256, activeMeta?.archive.sha256 ?? null);
        if (!nativeOnly) {
          savedMeta = { archive: result.archive, key: pendingKey };
          await writeFile(metaPath, JSON.stringify(savedMeta));
        }
        return { confirmedSha: result.archive.sha256 };
      },
    });
    const { wsEndpoint } = await hostRequest(socket, {
      op: "register",
      ...registration,
      storage: true,
    });
    registered = true;
    child = spawn(process.execPath, [fileURLToPath(import.meta.url), "worker", phase], {
      uid,
      gid: uid,
      env: { PATH: process.env.PATH, BROWSER_WS_ENDPOINT: wsEndpoint },
      stdio: ["ignore", "inherit", "inherit"],
    });
    const [code, signal] = await once(child, "exit", {
      signal: AbortSignal.timeout(90_000),
    });
    assert.equal(code, 0, `worker exited with code=${code} signal=${signal}`);
    await hostRequest(socket, { op: "finalize", executionId });
    finalized = true;
  } finally {
    if (child?.pid && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      await once(child, "exit", { signal: AbortSignal.timeout(5_000) }).catch(() => {
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      });
    }
    if (registered && !finalized)
      await hostRequest(socket, { op: "finalize", executionId }).catch(() => {});
    storage?.close();
    await archive?.close();
    if (site) {
      site.closeAllConnections();
      await new Promise((resolve) => site.close(resolve));
    }
    if (nativeDir) await rm(nativeDir, { recursive: true, force: true });
  }
}
