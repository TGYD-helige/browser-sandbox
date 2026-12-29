import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createCipheriv, createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import { createServer } from "node:http";
import { connect } from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import tar from "tar-stream";
import WebSocket, { WebSocketServer } from "ws";
import { attachCdpProxy } from "../dist/cdp-proxy.js";
import { createController } from "../dist/controller.js";
import { createGrantRegistry } from "../dist/controller-grants.js";
import { createDockerBackend } from "../dist/docker-backend.js";
import { transferFile } from "../dist/files.js";
import { createKubernetesBackend } from "../dist/kubernetes-backend.js";
import { drainKubernetesWorkers } from "../dist/kubernetes-drain.js";
import { createKubernetesOwnership } from "../dist/kubernetes-ownership.js";
import { createProfileStore } from "../dist/profile-store.js";
import { isTransientProfilePath } from "../dist/profile-tree.js";
import { createProfileArchive } from "../dist/profiles.js";
import { BrowserSession } from "../dist/session.js";
import { createSqliteStateStore } from "../dist/storage-seams.js";
import { Takeover } from "../dist/takeover.js";

test("unauthenticated WebSocket upgrade TCP RST does not crash cdp-proxy", async (t) => {
  const server = createServer((_req, res) => res.writeHead(204).end());
  attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions: {
      closing: false,
      resolve: () => undefined,
      disconnected: () => {},
      ensureStarted: () => {},
      retire: () => {},
    },
    resolvePeerUid: async () => 0,
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const port = server.address().port;
  const uncaught = [];
  const capture = (error) => uncaught.push(error);
  process.on("uncaughtException", capture);
  t.after(() => process.off("uncaughtException", capture));

  const socket = connect(port, "127.0.0.1");
  await once(socket, "connect");
  socket.write(
    "GET /bad HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
  );
  socket.resetAndDestroy();
  await new Promise((resolve) => setTimeout(resolve, 50));
  assert.equal((await fetch(`http://127.0.0.1:${port}/health`)).status, 204);
  assert.deepEqual(uncaught, []);
});

test("failed oversized PUT upload removes partial file so retries succeed cleanly", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-files-partial-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const server = createServer((req, res) =>
    transferFile(root, process.getuid(), req.url.slice(1), req, res),
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const base = `http://127.0.0.1:${server.address().port}`;
  const oversized = Buffer.alloc(16 * 1024 * 1024 + 1024, 0x41);
  const failed = await fetch(`${base}/report.bin`, {
    method: "PUT",
    body: oversized,
  });
  assert.equal(failed.status, 400);
  assert.equal((await fetch(`${base}/report.bin`)).status, 404);
  const retry = await fetch(`${base}/report.bin`, {
    method: "PUT",
    body: "valid-payload",
  });
  assert.equal(retry.status, 201);
  assert.equal(await (await fetch(`${base}/report.bin`)).text(), "valid-payload");
});

test("BrowserSession stays live when retention expires with active clients and rejects null duration", async () => {
  let allowRetire = false;
  const session = new BrowserSession(() => allowRetire, 60_000);
  session.starting();
  session.ready(Date.now() + 60_000);
  assert.throws(
    () => session.control("retain", null),
    /browser_session_duration_invalid/,
  );
  assert.throws(
    () => session.control("retain", Number.NaN),
    /browser_session_duration_invalid/,
  );
  session.control("retain", 25);
  await new Promise((resolve) => setTimeout(resolve, 60));
  assert.equal(session.status(1).state, "live");
  assert.equal(session.status(1).expiresAt, undefined);

  allowRetire = true;
  session.control("retain", 25);
  await new Promise((resolve) => setTimeout(resolve, 60));
  assert.equal(session.status(0).state, "expired");
});

test("session-cli rejects invalid non-integer duration arguments", async () => {
  const cli = new URL("../dist/session-cli.js", import.meta.url).pathname;
  for (const invalid of ["5m", "0", "-10", "abc"]) {
    await assert.rejects(
      promisify(execFile)(process.execPath, [cli, "retain", invalid], {
        env: {
          ...process.env,
          BROWSER_WS_ENDPOINT: `ws://127.0.0.1:9222/execution/${"a".repeat(64)}`,
        },
      }),
      (error) => {
        assert.match(error.stderr, /browser_session_duration_invalid/);
        return true;
      },
    );
  }
});

test("Takeover completeRequest and release clear stale targetId so subsequent acquire selects the live tab", async () => {
  let targets = [{ targetId: "tab-a", type: "page", url: "https://a.example/" }];
  const connectCdp = async () => ({
    close() {},
    closed: new Promise(() => {}),
    subscribe() {},
    async call(method) {
      if (method === "Target.getTargets") return { targetInfos: targets };
      if (method === "Target.attachToTarget") return { sessionId: "s1" };
      if (method === "Page.getFrameTree")
        return {
          frameTree: {
            frame: { url: targets[0].url, id: "f1", loaderId: "l1" },
          },
        };
      return {};
    },
  });
  const takeover = new Takeover("ws://fake", async () => {}, connectCdp);
  const first = await takeover.command({
    op: "acquire",
    actorId: "u1",
    leaseId: "u1",
    automationStopped: true,
  });
  assert.equal(first.targetId, "tab-a");
  await takeover.command({
    op: "completeRequest",
    actorId: "u1",
    leaseId: "u1",
    epoch: first.epoch,
  });
  targets = [{ targetId: "tab-b", type: "page", url: "https://b.example/" }];
  const second = await takeover.command({
    op: "acquire",
    actorId: "u1",
    leaseId: "u1",
    automationStopped: true,
  });
  assert.equal(second.targetId, "tab-b");
});

test("profile archive supports zstd streaming round-trip, enforces extract depth, and filters modern caches", async (t) => {
  assert.equal(
    isTransientProfilePath("profile/Default/Service Worker/CacheStorage/x"),
    true,
  );
  assert.equal(isTransientProfilePath("profile/Default/DawnGraphiteCache/a"), true);
  assert.equal(isTransientProfilePath("profile/Crashpad/reports/1"), true);
  assert.equal(isTransientProfilePath("profile/Default/Cookies"), false);

  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-zstd-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  const objects = new Map();
  const browserVersion = async () => "Google Chrome 146.0.7680.177";
  const fetchImpl = async (url, init) => {
    if (init?.method === "PUT") {
      const chunks = [];
      for await (const chunk of init.body) chunks.push(chunk);
      objects.set(url, Buffer.concat(chunks));
      return new Response("", { status: 200 });
    }
    return new Response(objects.get(url), { status: 200 });
  };
  const zstdArchive = createProfileArchive({
    browserVersion,
    fetchImpl,
    compression: "zstd",
  });
  const plainArchive = createProfileArchive({ browserVersion, fetchImpl });

  const dirA = path.join(root, "a");
  await fs.mkdir(path.join(dirA, "profile", "Default"), { recursive: true });
  await fs.writeFile(
    path.join(dirA, "profile", "Default", "Preferences"),
    "x".repeat(4096),
  );
  const entryA = {
    profileId: "p-zstd",
    uid: process.getuid(),
    gid: process.getgid(),
    journalDir: dirA,
    profileDir: path.join(dirA, "profile"),
    profileVersion: await browserVersion(),
    previousSha256: null,
  };
  const saved = await zstdArchive.save(entryA, {
    target: { url: "zstd-obj", key: "b".repeat(64), objectKey: "zstd-obj" },
  });
  assert(saved.archive.byteSize < 1024, "zstd archive should compress repetitive data");
  // Default reader auto-detects zstd magic bytes seamlessly.
  const dirB = path.join(root, "b");
  await fs.mkdir(dirB, { recursive: true });
  await plainArchive.restore(
    {
      profileId: "p-zstd",
      uid: process.getuid(),
      gid: process.getgid(),
      journalDir: dirB,
      profileDir: path.join(dirB, "profile"),
    },
    { seed: { ...saved.archive, url: "zstd-obj", key: "b".repeat(64) } },
  );
  assert.equal(
    await fs.readFile(path.join(dirB, "profile", "Default", "Preferences"), "utf8"),
    "x".repeat(4096),
  );

  // Extract enforces MAX_TREE_DEPTH (128).
  const deepPack = tar.pack();
  const deepChunks = [];
  const done = (async () => {
    for await (const chunk of deepPack) deepChunks.push(chunk);
  })();
  const deepName = `profile/${Array(130).fill("d").join("/")}/leaf`;
  deepPack.entry({ name: deepName }, "too-deep");
  deepPack.finalize();
  await done;
  const key = Buffer.alloc(32, 3),
    iv = Buffer.alloc(12, 4);
  const cipher = createCipheriv("aes-256-gcm", key, iv);
  cipher.setAAD(Buffer.from(`p-deep\n${await browserVersion()}`));
  const encrypted = Buffer.concat([
    cipher.update(Buffer.concat(deepChunks)),
    cipher.final(),
  ]);
  objects.set("deep-obj", encrypted);
  const dirC = path.join(root, "c");
  await fs.mkdir(dirC, { recursive: true });
  await assert.rejects(
    plainArchive.restore(
      {
        profileId: "p-deep",
        uid: process.getuid(),
        gid: process.getgid(),
        journalDir: dirC,
        profileDir: path.join(dirC, "profile"),
      },
      {
        seed: {
          schema: "browser-sandbox.profile/v1",
          browserVersion: await browserVersion(),
          key: key.toString("hex"),
          iv: iv.toString("hex"),
          tag: cipher.getAuthTag().toString("hex"),
          sha256: createHash("sha256").update(encrypted).digest("hex"),
          byteSize: encrypted.length,
          url: "deep-obj",
        },
      },
    ),
    /browser_profile_restore_failed/,
  );
});

test("profile-store deletes superseded archive on commit without prior load() and batches expire()", async (t) => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-pstore-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));
  // Orphan .index file on an empty store must not brick bootstrap.
  await fs.writeFile(path.join(root, `${"a".repeat(64)}.index`), "partial");
  let store;
  let now = 1000;
  const server = createServer((req, res) => {
    store
      .handle(req, res)
      .then((handled) => {
        if (!handled) res.writeHead(404).end();
      })
      .catch(() => res.destroy());
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    await store?.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const baseUrl = `http://127.0.0.1:${server.address().port}`;
  store = await createProfileStore({
    root,
    baseUrl,
    idleTtlMs: 1000,
    now: () => now,
  });
  const upload = async (adapter, bytes, previousSha256 = null) => {
    const { target } = await adapter.save(AbortSignal.timeout(5000));
    const res = await fetch(target.url, { method: "PUT", body: bytes });
    assert.equal(res.status, 200);
    return {
      used: true,
      previousSha256,
      archive: {
        schema: "browser-sandbox.profile/v1",
        browserVersion: "Google Chrome 146.0.7680.177",
        iv: "1".repeat(24),
        tag: "2".repeat(32),
        sha256: createHash("sha256").update(bytes).digest("hex"),
        byteSize: bytes.length,
        objectKey: target.objectKey,
      },
    };
  };
  const a1 = store.open("acct");
  const r1 = await upload(a1, Buffer.from("first-version"));
  await a1.commit(r1, AbortSignal.timeout(5000));
  await a1.close();

  // Simulate controller restart: fresh session overwrites without calling load().
  await store.close();
  store = await createProfileStore({
    root,
    baseUrl,
    idleTtlMs: 1000,
    now: () => now,
  });
  const a2 = store.open("acct");
  const r2 = await upload(a2, Buffer.from("second-version"), r1.archive.sha256);
  await a2.commit(r2, AbortSignal.timeout(5000));
  await a2.close();
  const archives = (await fs.readdir(root)).filter((f) => f.endsWith(".archive"));
  assert.deepEqual(archives, [`${r2.archive.objectKey}.archive`]);

  // Add second profile and expire both in one batch.
  const b1 = store.open("acct-2");
  const rb = await upload(b1, Buffer.from("other"));
  await b1.commit(rb, AbortSignal.timeout(5000));
  await b1.close();
  now += 5000;
  assert.equal(await store.expire(AbortSignal.timeout(5000)), 2);
  assert.equal(
    (await fs.readdir(root)).filter((f) => f.endsWith(".archive")).length,
    0,
  );
});

test("SqliteStateStore enforces CAS, exclusive leases, superseded blob cleanup, and grants", async (t) => {
  const store = await createSqliteStateStore({ filename: ":memory:" });
  t.after(() => store.close());
  const id = randomUUID();
  assert.equal(await store.createExecution(id, { phase: "registered" }), 1);
  await assert.rejects(
    store.createExecution(id, { phase: "registered" }),
    /browser_execution_record_conflict/,
  );
  assert.equal(await store.updateExecution(id, 1, { phase: "active" }), 2);
  await assert.rejects(
    store.updateExecution(id, 1, { phase: "finished" }),
    /browser_execution_record_conflict/,
  );
  assert.deepEqual(await store.listActiveExecutions(), [id]);

  await store.acquireProfileLease("p1", id, 60_000);
  await assert.rejects(
    store.acquireProfileLease("p1", randomUUID(), 60_000),
    /browser_profile_busy/,
  );
  const head1 = {
    profileId: "p1",
    blobKey: "blob-1",
    sha256: "1".repeat(64),
    byteSize: 100,
    schema: "browser-sandbox.profile/v1",
    browserVersion: "Google Chrome 146.0.7680.177",
    iv: "a".repeat(24),
    tag: "b".repeat(32),
    key: "c".repeat(64),
    lastUsed: 1000,
  };
  assert.deepEqual(await store.commitProfileHead("p1", null, head1), {});
  const head2 = { ...head1, blobKey: "blob-2", sha256: "2".repeat(64), lastUsed: 2000 };
  assert.deepEqual(await store.commitProfileHead("p1", head1.sha256, head2), {
    previousBlobKey: "blob-1",
  });
  await store.releaseProfileLease("p1", id);
  const expired = await store.expireProfiles(3000, 10);
  assert.equal(expired.length, 1);
  assert.equal(expired[0].blobKey, "blob-2");

  await store.putGrant({
    tokenHash: "h1",
    executionId: id,
    kind: "cdp",
    control: false,
    resize: false,
  });
  assert.equal((await store.getGrantByHash("h1"))?.executionId, id);
  await store.revokeExecutionGrants(id);
  assert.equal(await store.getGrantByHash("h1"), undefined);
});

test("GrantRegistry enforces per-execution bounds and O(1) execution listing", () => {
  const registry = createGrantRegistry({ maxGlobal: 10, maxPerExecution: 2 });
  const a = { executionId: randomUUID() };
  const b = { executionId: randomUUID() };
  const g1 = registry.issue(a, "cdp", Date.now() + 60_000);
  const g2 = registry.issue(a, "view", Date.now() + 60_000);
  assert.throws(
    () => registry.issue(a, "view", Date.now() + 60_000),
    /browser_access_capacity_exceeded/,
  );
  const g3 = registry.issue(b, "cdp", Date.now() + 60_000);
  assert.deepEqual(registry.listForBinding(a), [g1, g2]);
  assert.deepEqual(registry.listForBinding(b), [g3]);
  registry.revokeBinding(a);
  assert.equal(registry.listForBinding(a).length, 0);
  assert.equal(registry.get(g3.token), g3);
  registry.revokeAll();
  assert.equal(registry.size, 0);
});

test("Docker backend detects exited containers as stopped and avoids lazy runtime connect on list error", async (t) => {
  const execId = randomUUID();
  const incId = randomUUID();
  const socketPath = path.join(os.tmpdir(), `bs-docker-${randomUUID()}.sock`);
  const labels = {
    "browser-sandbox.installation": "test",
    "browser-sandbox.execution": execId,
    "browser-sandbox.incarnation": incId,
    "browser-sandbox.profile": "p1",
    "browser-sandbox.network": "net1",
    "browser-sandbox.origin": "http://bs-test-1:8081",
  };
  let failSecond = false;
  const server = createServer((req, res) => {
    const p = req.url.replace(/^\/v[\d.]+/, "");
    res.setHeader("content-type", "application/json");
    if (p === "/containers/ctrl/json")
      return res.end(JSON.stringify({ Id: "ctrl-id" }));
    if (p.startsWith("/containers/json"))
      return res.end(JSON.stringify([{ Id: "c1" }]));
    if (p === "/containers/c1/json")
      return res.end(
        JSON.stringify({
          Id: "c1",
          Config: { Labels: labels, Env: [] },
          State: { Running: false, Status: "exited", ExitCode: 137 },
        }),
      );
    if (p === "/networks/net1")
      return res.end(
        JSON.stringify({
          Id: "net1",
          Labels: labels,
          Containers: { "ctrl-id": {} },
        }),
      );
    if (p.startsWith("/networks?")) {
      if (failSecond) {
        res.statusCode = 500;
        return res.end(JSON.stringify({ message: "boom" }));
      }
      return res.end(JSON.stringify([]));
    }
    res.statusCode = 404;
    res.end("{}");
  });
  server.listen(socketPath);
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    await fs.rm(socketPath, { force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "ctrl",
    image: `img@sha256:${"a".repeat(64)}`,
    socketPath,
    seccomp: { defaultAction: "SCMP_ACT_ERRNO", syscalls: [] },
  });
  const workers = await backend.list(AbortSignal.timeout(5000));
  assert.equal(workers.length, 1);
  assert.equal(workers[0].stopped, true);
  assert.equal(workers[0].state, "stopped");
  assert.equal(workers[0].hasRuntime(), false);

  failSecond = true;
  await assert.rejects(
    backend.list(AbortSignal.timeout(5000)),
    /browser_worker_discovery_failed/,
  );
});

test("Kubernetes backend fence(stopped=true) avoids lazy runtime connect and removeOwned retries Kubelet 409", async (t) => {
  const execId = randomUUID();
  const incId = randomUUID();
  const ownerUid = "cfg-uid";
  const leaseUid = "lease-uid";
  let deleteAttempts = 0;
  let podVersion = 1;
  let podDeleted = false;
  const pod = () => ({
    metadata: {
      name: "bs-test-worker",
      uid: "pod-uid",
      resourceVersion: String(podVersion),
      labels: {
        "app.kubernetes.io/name": "browser-sandbox",
        "app.kubernetes.io/instance": "test",
        "app.kubernetes.io/component": "worker",
        "browser-sandbox.io/installation": "test",
        "browser-sandbox.io/execution": execId,
        "browser-sandbox.io/incarnation": incId,
        "browser-sandbox.io/profile": "temporary",
      },
      annotations: {
        "browser-sandbox.io/profile-id": "",
        "browser-sandbox.io/epoch": "1",
      },
      ownerReferences: [
        {
          apiVersion: "coordination.k8s.io/v1",
          kind: "Lease",
          name: `bs-test-${execId}`,
          uid: leaseUid,
          controller: true,
          blockOwnerDeletion: false,
        },
      ],
    },
    spec: { restartPolicy: "Never" },
    status: {
      phase: "Failed",
      containerStatuses: [{ name: "worker", state: { terminated: { exitCode: 137 } } }],
    },
  });
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/api/v1/namespaces/ns/configmaps/owner")
      return res.end(
        JSON.stringify({
          metadata: {
            name: "owner",
            uid: ownerUid,
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "test",
            },
          },
        }),
      );
    if (req.url.startsWith("/api/v1/namespaces/ns/pods?"))
      return res.end(JSON.stringify({ items: podDeleted ? [] : [pod()] }));
    if (req.url === "/api/v1/namespaces/ns/pods/bs-test-worker") {
      if (req.method === "GET") {
        if (podDeleted) {
          res.statusCode = 404;
          return res.end("{}");
        }
        return res.end(JSON.stringify(pod()));
      }
      if (req.method === "PATCH") {
        podVersion++;
        return res.end(JSON.stringify(pod()));
      }
      if (req.method === "DELETE") {
        deleteAttempts++;
        if (deleteAttempts === 1) {
          podVersion++;
          res.statusCode = 409;
          return res.end("{}");
        }
        podDeleted = true;
        return res.end("{}");
      }
    }
    res.statusCode = 404;
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const ownership = {
    assertOwned: async () => ({ epoch: 2, uid: leaseUid, name: `bs-test-${execId}` }),
    rethrowOwnedMutationError: () => async (error) => {
      throw error;
    },
    leaseMetadata: () => ({
      uid: leaseUid,
      labels: {
        "browser-sandbox.io/state": "execution",
        "browser-sandbox.io/execution": execId,
      },
      ownerReferences: [
        {
          apiVersion: "v1",
          kind: "ConfigMap",
          name: "owner",
          uid: ownerUid,
          controller: true,
          blockOwnerDeletion: false,
        },
      ],
    }),
  };
  const backend = await createKubernetesBackend({
    namespace: "ns",
    apiServer: `http://127.0.0.1:${server.address().port}`,
    installation: "test",
    ownerName: "owner",
    image: `img@sha256:${"a".repeat(64)}`,
    template: { securityContext: { seccompProfile: { type: "Unconfined" } } },
    ownership,
  });
  const [worker] = await backend.list(AbortSignal.timeout(5000));
  assert.equal(worker.stopped, true);
  // Stopped pod has no podIP: fence(..., stopped=true) must NOT touch worker.runtime getter.
  await backend.fence(worker, 2, AbortSignal.timeout(5000), true);
  assert.equal(worker.hasRuntime(), false);
  // removeOwned must retry Kubelet 409 and succeed on second attempt.
  await backend.remove(worker, AbortSignal.timeout(5000));
  assert.equal(deleteAttempts, 2);
});

test("drainKubernetesWorkers paginates beyond 100 Pods and tolerates empty pages with continue", async (t) => {
  const ownerUid = "cfg-uid";
  let pageCalls = 0;
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/api/v1/namespaces/ns/configmaps/owner")
      return res.end(
        JSON.stringify({
          metadata: {
            name: "owner",
            uid: ownerUid,
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "test",
            },
          },
        }),
      );
    if (req.url.startsWith("/api/v1/namespaces/ns/pods?")) {
      pageCalls++;
      if (!req.url.includes("continue=p2")) {
        return res.end(JSON.stringify({ items: [], metadata: { continue: "p2" } }));
      }
      return res.end(
        JSON.stringify({
          items: [
            {
              metadata: {
                name: "bs-test-persistent",
                uid: "u-pers",
                labels: {
                  "app.kubernetes.io/name": "browser-sandbox",
                  "app.kubernetes.io/instance": "test",
                  "app.kubernetes.io/component": "worker",
                  "browser-sandbox.io/profile": "persistent",
                },
              },
            },
          ],
          metadata: {},
        }),
      );
    }
    res.statusCode = 404;
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  await assert.rejects(
    drainKubernetesWorkers(
      {
        namespace: "ns",
        apiServer: `http://127.0.0.1:${server.address().port}`,
        installation: "test",
        controllerName: "ctrl",
        ownerName: "owner",
      },
      AbortSignal.timeout(5000),
    ),
    /browser_profile_busy/,
  );
  assert.equal(pageCalls, 2);
});

test("Kubernetes ownership observe ignores delayed older same-epoch Watch event after finish", async (t) => {
  const execId = randomUUID();
  const ownerUid = "cfg-uid";
  let watchSend;
  const leases = new Map();
  const secrets = new Map();
  let rv = 10;
  const server = createServer((req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");
    if (url.pathname === "/api/v1/namespaces/ns/configmaps/owner") {
      res.setHeader("content-type", "application/json");
      return res.end(
        JSON.stringify({
          metadata: {
            name: "owner",
            uid: ownerUid,
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "test",
            },
          },
        }),
      );
    }
    if (url.pathname === "/apis/coordination.k8s.io/v1/namespaces/ns/leases") {
      if (req.method === "GET" && url.searchParams.get("watch") === "true") {
        res.writeHead(200, { "content-type": "application/json" });
        watchSend = (ev) => res.write(`${JSON.stringify(ev)}\n`);
        return;
      }
      if (req.method === "GET") {
        res.setHeader("content-type", "application/json");
        return res.end(
          JSON.stringify({
            metadata: { resourceVersion: String(rv) },
            items: [...leases.values()],
          }),
        );
      }
      if (req.method === "POST") {
        let body = "";
        req.on("data", (c) => (body += c));
        req.on("end", () => {
          const obj = JSON.parse(body);
          obj.metadata.uid = "lease-uid-1";
          obj.metadata.resourceVersion = String(++rv);
          leases.set(obj.metadata.name, obj);
          res.setHeader("content-type", "application/json");
          res.end(JSON.stringify(obj));
        });
        return;
      }
    }
    if (url.pathname.startsWith("/apis/coordination.k8s.io/v1/namespaces/ns/leases/")) {
      const name = url.pathname.split("/").at(-1);
      if (req.method === "GET") {
        const found = leases.get(name);
        if (!found) {
          res.statusCode = 404;
          return res.end("{}");
        }
        res.setHeader("content-type", "application/json");
        return res.end(JSON.stringify(found));
      }
      if (req.method === "PUT") {
        let body = "";
        req.on("data", (c) => (body += c));
        req.on("end", () => {
          const obj = JSON.parse(body);
          obj.metadata.resourceVersion = String(++rv);
          leases.set(name, obj);
          res.setHeader("content-type", "application/json");
          res.end(JSON.stringify(obj));
        });
        return;
      }
    }
    if (url.pathname.startsWith("/api/v1/namespaces/ns/secrets")) {
      const parts = url.pathname.split("/");
      if (req.method === "GET") {
        const found = secrets.get(parts.at(-1));
        if (!found) {
          res.statusCode = 404;
          return res.end("{}");
        }
        res.setHeader("content-type", "application/json");
        return res.end(JSON.stringify(found));
      }
      let body = "";
      req.on("data", (c) => (body += c));
      req.on("end", () => {
        const obj = JSON.parse(body);
        obj.metadata.uid = obj.metadata.uid ?? "secret-uid-1";
        obj.metadata.resourceVersion = String(++rv);
        secrets.set(obj.metadata.name, obj);
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify(obj));
      });
      return;
    }
    res.statusCode = 404;
    res.end("{}");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const ownership = await createKubernetesOwnership({
    namespace: "ns",
    apiServer: `http://127.0.0.1:${server.address().port}`,
    installation: "test",
    ownerName: "owner",
    replica: "replica-a",
    peerOrigin: "http://127.0.0.1:8084",
  });
  t.after(async () => {
    await ownership.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  await ownership.refresh();
  void ownership.watch();
  while (!watchSend) await new Promise((r) => setTimeout(r, 10));

  await ownership.resolve(execId, true);
  await ownership.journal.create(execId, { phase: "finished" });
  const activeLease = structuredClone(leases.get(`bs-test-${execId}`));
  await ownership.complete(execId);
  assert.equal(ownership.lookup(execId)?.finished, true);

  // Deliver delayed watch event from before complete() (same uid, same epoch, older rv).
  watchSend({ type: "MODIFIED", object: activeLease });
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(ownership.lookup(execId)?.finished, true);
  assert.equal(ownership.lookup(execId)?.replica, "");
});

test("direct CDP runs authorizeAccess before creating durable registration", async (t) => {
  let registered = 0;
  const controller = await createController({
    port: 0,
    backend: {
      create: async () => {
        registered++;
        throw Error("must not create worker");
      },
      remove: async () => {},
    },
    authorizeAccess: async () => {
      throw Error("denied");
    },
  });
  t.after(() => controller.stop({ finalize: true }));
  const ws = new WebSocket(`${controller.origin.replace(/^http/, "ws")}/`);
  const status = await new Promise((resolve) => {
    ws.once("unexpected-response", (_req, res) => resolve(res.statusCode));
    ws.once("error", () => {});
  });
  assert.equal(status, 403);
  assert.equal(registered, 0);
  const statusSnapshot = await controller.command({ op: "controller_status" });
  assert.equal(statusSnapshot.executions, 0);
});
