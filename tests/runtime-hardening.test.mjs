import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createCipheriv, createHash, randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import fs from "node:fs/promises";
import { createServer } from "node:http";
import { connect } from "node:net";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { promisify } from "node:util";
import tar from "tar-stream";
import WebSocket, { WebSocketServer } from "ws";
import { createAuthRequests } from "../dist/auth-requests.js";
import { createAutomationControl } from "../dist/automation-control.js";
import { attachCdpProxy } from "../dist/cdp-proxy.js";
import { createController, validateControllerRecord } from "../dist/controller.js";
import { createGrantRegistry } from "../dist/controller-grants.js";
import { createDockerBackend } from "../dist/docker-backend.js";
import { createExecutions } from "../dist/executions.js";
import { transferFile } from "../dist/files.js";
import { createKubernetesClient, KubernetesError } from "../dist/kubernetes-api.js";
import { createKubernetesBackend } from "../dist/kubernetes-backend.js";
import { drainKubernetesWorkers } from "../dist/kubernetes-drain.js";
import { createKubernetesOwnership } from "../dist/kubernetes-ownership.js";
import { VerifiedBrowserCheckpointFailure } from "../dist/lifecycle-errors.js";
import { createProfileStore } from "../dist/profile-store.js";
import { isTransientProfilePath } from "../dist/profile-tree.js";
import { createProfileArchive } from "../dist/profiles.js";
import { BrowserSession } from "../dist/session.js";
import { Takeover } from "../dist/takeover.js";
import { startVirtualDisplay } from "../dist/virtual-display.js";

function lifoCleanup(t) {
  const stack = [];
  t.after(async () => {
    let firstError;
    for (let i = stack.length - 1; i >= 0; i--) {
      try {
        await stack[i]();
      } catch (error) {
        firstError ??= error;
      }
    }
    if (firstError) throw firstError;
  });
  return (fn) => {
    stack.push(fn);
  };
}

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
  const defer = lifoCleanup(t);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-files-partial-"));
  defer(() => fs.rm(root, { recursive: true, force: true }));
  const server = createServer((req, res) =>
    transferFile(root, process.getuid(), req.url.slice(1), req, res),
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  defer(async () => {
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

test("BrowserSession stays live when retention expires with active clients or takeover and rejects null duration", async () => {
  let allowRetire = false;
  const expiredCalled = Promise.withResolvers();
  const session = new BrowserSession(() => {
    if (!allowRetire) return false;
    expiredCalled.resolve();
    return true;
  }, 60_000);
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
  session.control("retain", 15);
  await new Promise((resolve) => setTimeout(resolve, 40));
  // Calling control("retain") directly after expiry while onExpire()=false settles to live and re-retains cleanly.
  session.control("retain", 15);
  await new Promise((resolve) => setTimeout(resolve, 40));
  // Even with 0 CDP clients (e.g. active human takeover), onExpire()=false keeps session live.
  assert.equal(session.status(0).state, "live");
  assert.equal(session.status(1).state, "live");
  assert.equal(session.status(1).expiresAt, undefined);

  allowRetire = true;
  session.control("retain", 15);
  await Promise.race([
    expiredCalled.promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(Error("session_expire_timeout")), 2000),
    ),
  ]);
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

test("profile archive enforces extract depth and filters modern caches", async (t) => {
  assert.equal(
    isTransientProfilePath("profile/Default/Service Worker/CacheStorage/x"),
    true,
  );
  assert.equal(isTransientProfilePath("profile/Default/DawnGraphiteCache/a"), true);
  assert.equal(isTransientProfilePath("profile/Crashpad/reports/1"), true);
  assert.equal(isTransientProfilePath("profile/Default/Cookies"), false);

  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-depth-"));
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
  const plainArchive = createProfileArchive({ browserVersion, fetchImpl });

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
  const defer = lifoCleanup(t);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-pstore-"));
  defer(() => fs.rm(root, { recursive: true, force: true }));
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
  defer(async () => {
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

  // New commits must reject an empty browserVersion.
  const aEmpty = store.open("acct-empty");
  const rEmpty = await upload(aEmpty, Buffer.from("empty-ver"));
  rEmpty.archive.browserVersion = "";
  await assert.rejects(
    aEmpty.commit(rEmpty, AbortSignal.timeout(5000)),
    /browser_profile_store_invalid/,
  );
  await aEmpty.close();

  // Add second profile and verify legacy empty browserVersion in index.json still loads on restart.
  const b1 = store.open("acct-2");
  const rb = await upload(b1, Buffer.from("other"));
  await b1.commit(rb, AbortSignal.timeout(5000));
  await b1.close();
  await store.close();
  const indexPath = path.join(root, "index.json");
  const persisted = JSON.parse(await fs.readFile(indexPath, "utf8"));
  const acct2Key = createHash("sha256").update("acct-2").digest("hex");
  persisted.profiles[acct2Key].archive.browserVersion = "";
  await fs.writeFile(indexPath, JSON.stringify(persisted), { mode: 0o600 });
  store = await createProfileStore({
    root,
    baseUrl,
    idleTtlMs: 1000,
    now: () => now,
  });
  const checkLegacy = store.open("acct-2");
  const loadedLegacy = await checkLegacy.load(AbortSignal.timeout(5000));
  assert.equal(loadedLegacy.seed?.browserVersion, "");
  await checkLegacy.close();

  now += 5000;
  assert.equal(await store.expire(AbortSignal.timeout(5000)), 2);
  assert.equal(
    (await fs.readdir(root)).filter((f) => f.endsWith(".archive")).length,
    0,
  );
});

test("GrantRegistry enforces per-execution bounds, exempts restored grants, and lists in O(1)", () => {
  const registry = createGrantRegistry({ maxGlobal: 10, maxPerExecution: 2 });
  const a = { executionId: randomUUID() };
  const b = { executionId: randomUUID() };
  const g1 = registry.issue(a, "cdp", Date.now() + 60_000);
  const g2 = registry.issue(a, "view", Date.now() + 60_000);
  assert.throws(
    () => registry.issue(a, "view", Date.now() + 60_000),
    /browser_access_capacity_exceeded/,
  );
  // Restored journal grants bypass capacity caps so controller restart never drops persisted grants.
  const restored = registry.issue(a, "view", Date.now() + 60_000, {
    restored: { token: "c".repeat(64) },
  });
  const g3 = registry.issue(b, "cdp", Date.now() + 60_000);
  assert.deepEqual(registry.listForBinding(a), [g1, g2, restored]);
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
  assert.equal(typeof workers[0].closeChannel, "function");
  workers[0].closeChannel();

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
  // Stopped pod has no podIP: fence(..., stopped=true) and closeChannel() must NOT touch worker.runtime getter.
  await backend.fence(worker, 2, AbortSignal.timeout(5000), true);
  worker.closeChannel();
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
  const watchReady = Promise.withResolvers();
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
        watchReady.resolve((ev) => res.write(`${JSON.stringify(ev)}\n`));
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
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  const ownership = await createKubernetesOwnership({
    namespace: "ns",
    apiServer: `http://127.0.0.1:${server.address().port}`,
    installation: "test",
    ownerName: "owner",
    replica: "replica-a",
    peerOrigin: "http://127.0.0.1:8084",
  });
  t.after(() => ownership.close());
  await ownership.refresh();
  void ownership.watch();
  const watchSend = await Promise.race([
    watchReady.promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(Error("watch_ready_timeout")), 5000),
    ),
  ]);

  await ownership.resolve(execId, true);
  await ownership.journal.create(execId, { phase: "finished" });
  const activeLease = structuredClone(
    [...leases.values()].find(
      (item) => item.metadata?.labels?.["browser-sandbox.io/execution"] === execId,
    ),
  );
  assert.ok(activeLease, "active lease should exist before complete()");
  await ownership.complete(execId);
  assert.equal(ownership.lookup(execId)?.finished, true);

  // Deliver delayed watch event from before complete() (same uid, same epoch, older rv),
  // followed by a newer unrelated lease event as a barrier to ensure the stream processed both.
  watchSend({ type: "MODIFIED", object: activeLease });
  const barrierExec = randomUUID();
  const barrierLease = structuredClone(activeLease);
  barrierLease.metadata.name = activeLease.metadata.name.replace(execId, barrierExec);
  barrierLease.metadata.uid = "lease-uid-barrier";
  barrierLease.metadata.labels["browser-sandbox.io/execution"] = barrierExec;
  barrierLease.metadata.resourceVersion = String(++rv);
  barrierLease.spec.holderIdentity = "replica-b";
  watchSend({ type: "ADDED", object: barrierLease });
  const deadline = Date.now() + 5000;
  while (!ownership.lookup(barrierExec) && Date.now() < deadline)
    await new Promise((r) => setTimeout(r, 10));
  assert.ok(ownership.lookup(barrierExec), "watch stream should process barrier event");
  assert.equal(ownership.lookup(execId)?.finished, true);
  assert.equal(ownership.lookup(execId)?.replica, "");
});

test("direct CDP runs authorizeAccess before creating durable registration and only once when allowed", async (t) => {
  let authCalls = 0;
  let allow = false;
  let created = 0;
  const controller = await createController({
    port: 0,
    backend: {
      create: async () => {
        created++;
        throw Error("browser_worker_start_failed");
      },
      remove: async () => {},
    },
    authorizeAccess: async () => {
      authCalls++;
      if (!allow) throw Error("denied");
    },
  });
  t.after(() => controller.stop({ finalize: true }));
  const wsDenied = new WebSocket(`${controller.origin.replace(/^http/, "ws")}/`);
  const deniedStatus = await new Promise((resolve) => {
    wsDenied.once("unexpected-response", (_req, res) => resolve(res.statusCode));
    wsDenied.once("error", () => {});
  });
  assert.equal(deniedStatus, 403);
  assert.equal(created, 0);
  assert.equal(authCalls, 1);
  assert.equal((await controller.command({ op: "controller_status" })).executions, 0);

  allow = true;
  authCalls = 0;
  const wsAllowed = new WebSocket(`${controller.origin.replace(/^http/, "ws")}/`);
  await new Promise((resolve) => {
    wsAllowed.once("unexpected-response", (_req, res) => resolve(res.statusCode));
    wsAllowed.once("error", () => {});
  });
  assert.equal(authCalls, 1, "direct CDP upgrade must not call authorizeAccess twice");
});

test("cdp-proxy ignores non-int32/malformed/binary command IDs, counts duplicate IDs, and bounds inflight commands", async (t) => {
  const upstreamSockets = [];
  const upstreamServer = new WebSocketServer({ port: 0, host: "127.0.0.1" });
  await once(upstreamServer, "listening");
  t.after(async () => {
    for (const sock of upstreamSockets) sock.terminate();
    await new Promise((resolve) => upstreamServer.close(resolve));
  });
  const upstreamReceived = [];
  let waitReceived = Promise.withResolvers();
  upstreamServer.on("connection", (ws) => {
    upstreamSockets.push(ws);
    ws.on("message", (data, binary) => {
      upstreamReceived.push({ data: binary ? data : String(data), binary });
      waitReceived.resolve();
      waitReceived = Promise.withResolvers();
    });
  });
  const endpoint = `ws://127.0.0.1:${upstreamServer.address().port}`;
  const capability = "d".repeat(64);
  const entry = {
    executionId: randomUUID(),
    uid: 0,
    revoked: false,
    peers: new Set(),
    abort: new AbortController(),
    starting: undefined,
  };
  const server = createServer((_req, res) => res.writeHead(404).end());
  attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions: {
      closing: false,
      resolve: (token) => (token === capability ? entry : undefined),
      disconnected: () => {},
      ensureStarted: (e) => {
        e.starting ??= Promise.resolve({ endpoint });
        return e.starting;
      },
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

  const client = new WebSocket(
    `ws://127.0.0.1:${server.address().port}/execution/${capability}`,
  );
  t.after(() => client.terminate());
  await once(client, "open");
  const waitForCount = async (count) => {
    const deadline = Date.now() + 5000;
    while (upstreamReceived.length < count) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      let timer;
      await Promise.race([
        waitReceived.promise,
        new Promise((resolve) => {
          timer = setTimeout(resolve, remaining);
        }),
      ]);
      clearTimeout(timer);
    }
    assert.equal(upstreamReceived.length, count);
  };

  // Send malformed JSON, non-int32 id, binary frame, and two duplicate int32 ids.
  client.send("{bad-json");
  client.send(JSON.stringify({ id: 9_000_000_000, method: "Page.enable" }));
  client.send(Buffer.from([1, 2, 3]), { binary: true });
  client.send(JSON.stringify({ id: 7, method: "Runtime.evaluate" }));
  client.send(JSON.stringify({ id: 7, method: "Runtime.evaluate" }));
  await waitForCount(5);

  const [peer] = [...entry.peers];
  assert.equal(peer.inflight.size, 1);
  assert.equal(peer.inflight.get(7), 2);

  // First reply decrements count to 1; second clears id 7 completely.
  const gotReply = () => once(client, "message");
  const r1 = gotReply();
  upstreamSockets[0].send(JSON.stringify({ id: 7, result: {} }));
  await r1;
  assert.equal(peer.inflight.get(7), 1);
  const r2 = gotReply();
  upstreamSockets[0].send(JSON.stringify({ id: 7, result: {} }));
  await r2;
  assert.equal(peer.inflight.size, 0);

  // Exceeding 4096 in-flight commands disconnects the client.
  const closed = once(client, "close");
  for (let i = 1; i <= 4097; i++) {
    if (client.readyState !== WebSocket.OPEN) break;
    client.send(JSON.stringify({ id: i, method: "Runtime.evaluate" }));
  }
  await Promise.race([
    closed,
    new Promise((_, reject) =>
      setTimeout(() => reject(Error("inflight_disconnect_timeout")), 5000),
    ),
  ]);
  assert.equal(entry.peers.size, 0);
});

test("auth-requests resumes automation if acquire fails after pause and clamps retention to maxSessionMs", async () => {
  const actions = [];
  let paused = 0;
  let resumed = 0;
  const automationControl = createAutomationControl({
    pause: async () => {
      paused++;
    },
    resume: async () => {
      resumed++;
    },
  });
  let retained = false;
  let expiresAt;
  const entry = {
    executionId: randomUUID(),
    revoked: false,
    starting: Promise.resolve({ endpoint: "ws://unused" }),
    abort: new AbortController(),
    lifetime: new AbortController(),
    peers: new Set(),
    session: {
      maxRetentionMs: 10_000,
      get retained() {
        return retained;
      },
      status: () => ({
        state: retained ? "retained" : "live",
        hardExpiresAt: Date.now() + 60_000,
        expiresAt: retained ? expiresAt : undefined,
      }),
    },
  };
  const executions = {
    closing: false,
    async dispatch(request) {
      actions.push(request);
      if (request.op === "session" && request.action === "retain") {
        retained = true;
        expiresAt = Date.now() + request.durationMs;
        return { expiresAt };
      }
      if (request.op === "session" && request.action === "renew") {
        assert.ok(
          request.durationMs <= 10_000,
          `renew duration ${request.durationMs} exceeded maxRetentionMs`,
        );
        expiresAt = Date.now() + request.durationMs;
        return { expiresAt };
      }
      if (request.op === "takeover" && request.action.op === "acquire") {
        throw Error("browser_control_busy");
      }
      return {};
    },
  };
  const authRequests = createAuthRequests(executions, automationControl, true);
  const result = await authRequests.request(
    entry,
    {
      targetId: "t1",
      origin: "http://127.0.0.1:8080",
      fields: [{ id: "u", label: "User", type: "text", selector: "#u" }],
    },
    AbortSignal.timeout(5000),
  );
  assert.equal(result.status, "unavailable");
  assert.equal(paused, 1);
  assert.equal(resumed, 1, "automation must resume when acquire fails after pause");
  assert.equal(result.resumed, true);
  assert.ok(
    actions.some((a) => a.op === "session" && a.action === "renew"),
    "retention should be renewed cleanly with clamped duration",
  );
});

test("virtual-display uses 0o711 x11Dir, 0o400 Xauthority, and never traverses colliding socket dirs", async (t) => {
  const defer = lifoCleanup(t);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-xvfb-perms-"));
  defer(() => fs.rm(root, { recursive: true, force: true }));
  const socketDir = path.join(root, "sockets");
  await fs.mkdir(socketDir, { recursive: true });
  await fs.writeFile(path.join(socketDir, "X42"), "stale");

  const handle = await startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 42,
    socketDir,
    signal: AbortSignal.timeout(5000),
    spawnProcess: () => {
      const child = new EventEmitter();
      child.pid = 999999;
      child.exitCode = null;
      child.signalCode = null;
      child.kill = () => {
        child.exitCode = 0;
        queueMicrotask(() => child.emit("exit", 0, null));
        return true;
      };
      void fs.writeFile(path.join(socketDir, "X42"), "live");
      return child;
    },
  });
  defer(() => handle.close());
  const dirMode = (await fs.stat(path.dirname(handle.xauthority))).mode & 0o777;
  const authMode = (await fs.stat(handle.xauthority)).mode & 0o777;
  assert.equal(dirMode, 0o711);
  assert.equal(authMode, 0o400);
  assert.equal(await fs.readFile(path.join(socketDir, "X42"), "utf8"), "live");

  // Colliding directory at socketPath must NOT be traversed or recursively deleted.
  const collidingDir = path.join(socketDir, "X43");
  await fs.mkdir(path.join(collidingDir, "nested"), { recursive: true });
  await fs.writeFile(path.join(collidingDir, "nested", "keep"), "safe");
  await assert.rejects(
    startVirtualDisplay({
      executionRoot: path.join(root, "exec2"),
      uid: process.getuid(),
      displayNumber: 43,
      socketDir,
      readyTimeoutMs: 50,
      signal: AbortSignal.timeout(5000),
      spawnProcess: () => {
        const child = new EventEmitter();
        child.pid = 999998;
        child.exitCode = null;
        child.signalCode = null;
        child.kill = () => {
          child.exitCode = 0;
          queueMicrotask(() => child.emit("exit", 0, null));
          return true;
        };
        return child;
      },
    }),
    /browser_display_start_timeout/,
  );
  assert.equal(
    await fs.readFile(path.join(collidingDir, "nested", "keep"), "utf8"),
    "safe",
  );
});

test("controller shares concurrent stop() and restoreOrphan persists binding before acquireProfile", async (t) => {
  const execId = randomUUID();
  const incId = randomUUID();
  const events = [];
  const records = new Map();
  let removed = 0;
  const ownership = {
    journal: {
      async list() {
        return [...records.values()];
      },
      async read(id) {
        return records.get(id);
      },
      async create(id, data) {
        events.push(`persist:${id}`);
        const rec = { executionId: id, revision: 1, data: structuredClone(data) };
        records.set(id, rec);
        return rec;
      },
      async update(id, revision, data) {
        events.push(`persist:${id}`);
        const rec = {
          executionId: id,
          revision: revision + 1,
          data: structuredClone(data),
        };
        records.set(id, rec);
        return rec;
      },
      async remove(id) {
        records.delete(id);
      },
    },
    active: () => [execId],
    needsRelist: () => false,
    epoch: () => 1,
    owns: (id) => id === execId,
    onLost() {},
    findCapability: () => undefined,
    async indexLegacy() {},
    async assertOwned() {
      return { epoch: 1, uid: "u1" };
    },
    async discardRegistration() {},
    lookup: (id) =>
      id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 1, uid: "u1" }
        : undefined,
    async resolve(id) {
      return id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 1, uid: "u1" }
        : undefined;
    },
    async acquireProfile(id, profileId) {
      events.push(`acquireProfile:${id}`);
      assert.equal(
        records.get(id)?.data?.profileId,
        profileId,
        "orphan record must be persisted before acquireProfile checks record.data.profileId",
      );
    },
    async withUnleasedProfile(_profileId, work) {
      return work();
    },
    async complete() {
      return true;
    },
    async release() {},
    async refresh() {
      return [execId];
    },
    async watch() {},
    async close() {},
  };
  const controller = await createController({
    port: 0,
    ownership,
    backend: {
      preserveWorkersOnShutdown: false,
      create: async () => {
        throw Error("unused");
      },
      list: async () => [
        {
          id: "pod/1",
          executionId: execId,
          incarnation: incId,
          profileId: "acct-orphan",
          origin: "http://127.0.0.1:9999",
          stopped: true,
          closeChannel() {},
          runtime: {
            request: async () => ({}),
            attachStorage: async () => ({ close() {} }),
            close() {},
          },
        },
      ],
      remove: async () => {
        removed++;
      },
    },
  });
  t.after(() => controller.stop({ finalize: true }));
  assert.ok(
    events.indexOf(`persist:${execId}`) !== -1 &&
      events.indexOf(`persist:${execId}`) < events.indexOf(`acquireProfile:${execId}`),
    `expected persist before acquireProfile, got ${JSON.stringify(events)}`,
  );
  assert.equal(records.get(execId)?.data?.storageMode, "host");

  // Concurrent re-entrant stop() must share the in-flight stop promise.
  await Promise.all([
    controller.stop({ finalize: true }),
    controller.stop({ finalize: true }),
  ]);
  assert.equal(removed, 1);
});

test("executions skips unlocked save on finalize during launch and resets profileRestored only on unconfirmed native flush", async (t) => {
  const defer = lifoCleanup(t);
  const dataRoot = await fs.mkdtemp(path.join(os.tmpdir(), "bs-exec-race-"));
  defer(() => fs.rm(dataRoot, { recursive: true, force: true }));
  const launchStarted = Promise.withResolvers();
  const launchGate = Promise.withResolvers();
  let saveCalls = 0;
  let checkpointMode = "gate";

  const executions = await createExecutions({
    dataRoot,
    maxBrowsers: 2,
    startupTimeoutMs: 5000,
    maxSessionMs: 60_000,
    getPort: () => 42010,
    profileStore: {
      async acquire(profileId) {
        const root = path.join(dataRoot, "profiles", profileId);
        const profileDir = path.join(root, "profile");
        await fs.mkdir(profileDir, { recursive: true });
        return {
          root,
          profileDir,
          async release() {},
          async destroy() {},
          async abandon() {},
        };
      },
      async prepare() {},
      async cleanup() {},
    },
    profileArchive: {
      async restore(entry) {
        await fs.mkdir(entry.profileDir, { recursive: true });
        entry.profileRestored = true;
        entry.profileVersion = "Google Chrome 146.0.7680.177";
        return { mode: "fresh" };
      },
      async save() {
        saveCalls++;
        return { used: true, archive: {} };
      },
    },
    launch: async () => {
      if (checkpointMode === "cookie-only")
        throw new VerifiedBrowserCheckpointFailure(Error("browser_cookie_save_failed"));
      if (checkpointMode === "native-dirty")
        throw new VerifiedBrowserCheckpointFailure(
          Error("browser_profile_flush_unconfirmed_forced_kill"),
          { nativeFlushUnconfirmed: true },
        );
      launchStarted.resolve();
      await launchGate.promise;
      throw Error("aborted");
    },
  });
  defer(() => executions.stop().catch(() => {}));

  // 1. Finalize while launch is still pending must NOT run unlocked save().
  const exec1 = randomUUID();
  const reg1 = await executions.dispatch(
    {
      op: "register",
      executionId: exec1,
      profileId: "p-race",
      storage: true,
      executorUid: 100001,
    },
    AbortSignal.timeout(5000),
  );
  const entry1 = executions.resolve(
    new URL(reg1.wsEndpoint).pathname.split("/").at(-1),
  );
  entry1.archiveChannels = new Set([
    {
      async request(op) {
        if (op === "load") return { seed: null };
        if (op === "save")
          return { target: { url: "http://127.0.0.1/u", key: "a".repeat(64) } };
        return { confirmedSha: "x" };
      },
    },
  ]);
  const startPromise = executions.ensureStarted(entry1);
  await Promise.race([
    launchStarted.promise,
    startPromise.then(() => {
      throw Error("unexpected_launch_resolve");
    }),
  ]);
  startPromise.catch(() => {});
  const finPromise = executions.dispatch(
    { op: "finalize", executionId: exec1 },
    AbortSignal.timeout(5000),
  );
  launchGate.resolve();
  await finPromise;
  assert.equal(
    saveCalls,
    0,
    "finalize during pending launch must not run unlocked save()",
  );

  // 2. Cookie-only VerifiedBrowserCheckpointFailure preserves local profileRestored=true.
  checkpointMode = "cookie-only";
  const exec2 = randomUUID();
  const reg2 = await executions.dispatch(
    {
      op: "register",
      executionId: exec2,
      profileId: "p-checkpoint-clean",
      storage: true,
      executorUid: 100002,
    },
    AbortSignal.timeout(5000),
  );
  const entry2 = executions.resolve(
    new URL(reg2.wsEndpoint).pathname.split("/").at(-1),
  );
  entry2.archiveChannels = new Set([
    {
      async request() {
        return { seed: null };
      },
    },
  ]);
  await assert.rejects(
    executions.ensureStarted(entry2),
    (err) => err instanceof VerifiedBrowserCheckpointFailure,
  );
  assert.equal(entry2.profileRestored, true);

  // 3. Unconfirmed native flush resets profileRestored=false to force clean remote restore.
  checkpointMode = "native-dirty";
  const exec3 = randomUUID();
  const reg3 = await executions.dispatch(
    {
      op: "register",
      executionId: exec3,
      profileId: "p-checkpoint-dirty",
      storage: true,
      executorUid: 100003,
    },
    AbortSignal.timeout(5000),
  );
  const entry3 = executions.resolve(
    new URL(reg3.wsEndpoint).pathname.split("/").at(-1),
  );
  entry3.archiveChannels = new Set([
    {
      async request() {
        return { seed: null };
      },
    },
  ]);
  await assert.rejects(
    executions.ensureStarted(entry3),
    (err) => err instanceof VerifiedBrowserCheckpointFailure,
  );
  assert.equal(entry3.profileRestored, false);
});

test("controller access_create rejects durationMs: null and avoids leaking CDP grant at per-execution cap", async (t) => {
  const controller = await createController({
    port: 0,
    backend: {
      create: async () => {
        throw Error("unused");
      },
      remove: async () => {},
    },
  });
  t.after(() => controller.stop({ finalize: true }));
  const executionId = randomUUID();
  await controller.command({ op: "register", executionId });
  await assert.rejects(
    controller.command({ op: "access_create", executionId, durationMs: null }),
    /browser_access_request_invalid/,
  );
  // Register created 1 durable CDP grant; 127 access_create calls add 254 grants = 255 total.
  for (let i = 0; i < 127; i++)
    await controller.command({ op: "access_create", executionId });
  // 128th access_create needs 2 grants (255+2 > 256): must reject without leaking slot 256.
  await assert.rejects(
    controller.command({ op: "access_create", executionId }),
    /browser_access_capacity_exceeded/,
  );
  // Slot 256 is still free for a single CDP grant.
  const lastCdp = await controller.command({
    op: "access_create_cdp",
    executionId,
  });
  assert.ok(lastCdp.cdpUrl);
  await assert.rejects(
    controller.command({ op: "access_create_cdp", executionId }),
    /browser_access_capacity_exceeded/,
  );
});

test("direct CDP client disconnect during async authorizeAccess does not leak capacity and concurrent bursts stay bounded", async (t) => {
  let authCalls = 0;
  let registrations = 0;
  const authStarted = Promise.withResolvers();
  const authRelease = Promise.withResolvers();
  const serverSocketClosed = Promise.withResolvers();
  const burstStarted = Promise.withResolvers();
  const burstRelease = Promise.withResolvers();
  const controller = await createController({
    port: 0,
    maxWorkers: 1,
    maxQueued: 0,
    backend: {
      create: async () => {
        registrations++;
        throw Error("browser_worker_start_failed");
      },
      remove: async () => {},
    },
    authorizeAccess: async (_id, req) => {
      const call = ++authCalls;
      if (call === 1) {
        req.socket.once("close", () => serverSocketClosed.resolve());
        authStarted.resolve();
        await authRelease.promise;
      } else if (call === 2 || call === 3) {
        if (call === 3) burstStarted.resolve();
        await burstRelease.promise;
      }
    },
  });
  t.after(() => controller.stop({ finalize: true }));

  const port = new URL(controller.origin).port;
  const raw = connect(Number(port), "127.0.0.1");
  await once(raw, "connect");
  raw.write(
    "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
  );
  await authStarted.promise;
  raw.destroy();
  await Promise.race([
    serverSocketClosed.promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(Error("server_socket_close_timeout")), 5000),
    ),
  ]);
  authRelease.resolve();

  // Two simultaneous direct CDP upgrades with maxWorkers=1, maxQueued=0:
  // both enter async authorizeAccess, but post-await capacity check admits at most 1.
  const openDirect = () =>
    new Promise((resolve) => {
      const ws = new WebSocket(`${controller.origin.replace(/^http/, "ws")}/`);
      ws.once("unexpected-response", (_req, res) => {
        let data = "";
        res.on("data", (chunk) => (data += chunk));
        res.on("end", () => resolve({ status: res.statusCode, body: data }));
      });
      ws.once("error", () => {});
    });
  const p2 = openDirect();
  const p3 = openDirect();
  await Promise.race([
    burstStarted.promise,
    new Promise((_, reject) =>
      setTimeout(() => reject(Error("burst_start_timeout")), 5000),
    ),
  ]);
  burstRelease.resolve();
  const responses = await Promise.all([p2, p3]);
  assert.equal(authCalls, 3);
  assert.equal(
    responses.filter((r) => /browser_worker_capacity_exceeded/.test(r.body)).length,
    1,
    `expected exactly 1 capacity rejection in 2-way burst, got ${JSON.stringify(responses)}`,
  );
  assert.equal(registrations, 1);
});

test("restoreOrphan updates pre-existing finished record before acquireProfile and retries transient failure on finalize", async (t) => {
  const defer = lifoCleanup(t);
  const execId = randomUUID();
  const incId = randomUUID();
  const records = new Map([
    [execId, { executionId: execId, revision: 1, data: { phase: "finished" } }],
  ]);
  let acquireAttempts = 0;
  let storageAttached = 0;
  let workerFinalized = 0;
  const ownership = {
    journal: {
      async list() {
        return [...records.values()];
      },
      async read(id) {
        return records.get(id);
      },
      async create(id, data) {
        const rec = { executionId: id, revision: 1, data: structuredClone(data) };
        records.set(id, rec);
        return rec;
      },
      async update(id, revision, data) {
        const rec = {
          executionId: id,
          revision: revision + 1,
          data: structuredClone(data),
        };
        records.set(id, rec);
        return rec;
      },
      async remove(id) {
        records.delete(id);
      },
    },
    active: () => [execId],
    needsRelist: () => false,
    epoch: () => 1,
    owns: (id) => id === execId,
    onLost() {},
    findCapability: () => undefined,
    async indexLegacy() {},
    async assertOwned() {
      return { epoch: 1, uid: "u1" };
    },
    async discardRegistration() {},
    lookup: (id) =>
      id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 1, uid: "u1" }
        : undefined,
    async resolve(id) {
      return id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 1, uid: "u1" }
        : undefined;
    },
    async acquireProfile(id, profileId) {
      acquireAttempts++;
      const current = records.get(id);
      assert.equal(
        current?.data?.profileId,
        profileId,
        "pre-existing finished record must be updated with profileId before acquireProfile",
      );
      assert.notEqual(
        current?.data?.phase,
        "finished",
        "pre-existing finished record must transition out of finished before acquireProfile",
      );
      if (acquireAttempts === 1) throw Error("browser_kubernetes_request_failed");
    },
    async withUnleasedProfile(_profileId, work) {
      return work();
    },
    async complete() {
      return true;
    },
    async release() {},
    async refresh() {
      return [execId];
    },
    async watch() {},
    async close() {},
  };
  const profileRoot = await fs.mkdtemp(path.join(os.tmpdir(), "bs-orphan-retry-"));
  defer(() => fs.rm(profileRoot, { recursive: true, force: true }));
  const profileStore = await createProfileStore({
    root: profileRoot,
    baseUrl: "http://127.0.0.1:8083",
  });
  defer(() => profileStore.close());

  let advertisedProtocol = "browser-sandbox.worker/v3";
  const worker = {
    id: "pod/live-orphan",
    executionId: execId,
    incarnation: incId,
    profileId: "acct-retry",
    origin: "http://127.0.0.1:9999",
    closeChannel() {},
    runtime: {
      async request(req) {
        if (req.op === "worker_status")
          return {
            protocol: advertisedProtocol,
            session: { state: "live", generation: "g1" },
          };
        if (req.op === "finalize") {
          workerFinalized++;
          return { stopped: true, used: false };
        }
        return {};
      },
      async attachStorage() {
        storageAttached++;
        return { close() {} };
      },
      close() {},
      setEpoch() {},
      setAutomation() {},
    },
  };
  const controller = await createController({
    port: 0,
    ownership,
    profileStore,
    backend: {
      preserveWorkersOnShutdown: false,
      create: async () => {
        throw Error("unused");
      },
      list: async () => [worker],
      fence: async () => {},
      remove: async () => {},
    },
  });
  defer(() => controller.stop({ finalize: true }));
  assert.equal(acquireAttempts, 1);
  assert.equal(records.get(execId)?.data?.profileAcquired, false);

  // Explicit finalize must validate protocol even after initial storage recovery failed.
  await assert.rejects(
    controller.command({ op: "finalize", executionId: execId }),
    /browser_worker_protocol_unsupported/,
  );
  assert.equal(workerFinalized, 0);

  // Once the orphan advertises a supported protocol, explicit finalize retries storage and finishes.
  advertisedProtocol = "browser-sandbox.worker/v2";
  controller.bindings.get(execId).recoveryError = undefined;
  const fin = await controller.command({ op: "finalize", executionId: execId });
  assert.equal(fin.stopped, true);
  assert.equal(acquireAttempts, 2);
  assert.equal(storageAttached, 1);
  assert.equal(workerFinalized, 1);
});

test("controller accepts custom ExecutionStateStore and ProfileStore seams without disk or K8s", async (t) => {
  const defer = lifoCleanup(t);
  const records = new Map();
  let failAfterCreate = false;
  const stateStore = {
    async read(id) {
      const found = records.get(id);
      return found ? structuredClone(found) : undefined;
    },
    async list() {
      return [...records.values()].map((rec) => structuredClone(rec));
    },
    async create(id, data) {
      if (records.has(id)) throw Error("browser_execution_revoked");
      const rec = { executionId: id, revision: 1, data: structuredClone(data) };
      records.set(id, rec);
      if (failAfterCreate) {
        failAfterCreate = false;
        throw Error("browser_execution_journal_unavailable");
      }
      return structuredClone(rec);
    },
    async update(id, revision, data) {
      const current = records.get(id);
      if (!current || current.revision !== revision)
        throw Error("browser_execution_record_changed");
      const rec = {
        executionId: id,
        revision: revision + 1,
        data: structuredClone(data),
      };
      records.set(id, rec);
      return structuredClone(rec);
    },
  };

  const openedProfiles = [];
  const closedProfiles = [];
  const deletedProfiles = [];
  const storageOps = [];
  let expireCalls = 0;
  // Object-store adapters omit handle() because workers talk directly to presigned URLs.
  const customProfileStore = {
    open(profileId) {
      openedProfiles.push(profileId);
      return {
        async load() {
          storageOps.push(`load:${profileId}`);
          return { seed: null };
        },
        async save() {
          storageOps.push(`save:${profileId}`);
          return {
            target: {
              url: `https://object-store.invalid/presigned/${profileId}`,
              key: "b".repeat(64),
            },
          };
        },
        async commit(result) {
          storageOps.push(`commit:${profileId}`);
          return { confirmedSha: result.archive?.sha256 };
        },
        async close() {
          closedProfiles.push(profileId);
        },
      };
    },
    async delete(profileId) {
      deletedProfiles.push(profileId);
      return true;
    },
    async expire(_signal, isLeased) {
      expireCalls++;
      return isLeased?.("acct-custom") ? 0 : 1;
    },
    async close() {},
  };

  const emptyBackend = {
    create: async () => {
      throw Error("unused");
    },
    list: async () => [],
    remove: async () => {},
  };

  // Validate mutual exclusion (stateDirectory & ownership) and list() requirement on stateStore.
  await assert.rejects(
    createController({
      port: 0,
      stateStore,
      stateDirectory: "/tmp/unused",
      backend: emptyBackend,
    }),
    /browser_controller_configuration_invalid/,
  );
  await assert.rejects(
    createController({
      port: 0,
      stateStore,
      ownership: { journal: stateStore },
      backend: emptyBackend,
    }),
    /browser_controller_configuration_invalid/,
  );
  await assert.rejects(
    createController({
      port: 0,
      stateStore: {
        read: stateStore.read,
        create: stateStore.create,
        update: stateStore.update,
      },
      backend: emptyBackend,
    }),
    /browser_controller_configuration_invalid/,
  );

  // Validate envelope, revision, UUID, and duplicate rejection on stateStore.list().
  const validId = randomUUID();
  const badLists = [
    "not-an-array",
    [{ executionId: "not-a-uuid", revision: 1, data: { phase: "finished" } }],
    [{ executionId: validId, revision: 0, data: { phase: "finished" } }],
    [
      { executionId: validId, revision: 1, data: { phase: "finished" } },
      { executionId: validId, revision: 2, data: { phase: "finished" } },
    ],
  ];
  for (const listValue of badLists) {
    await assert.rejects(
      createController({
        port: 0,
        stateStore: {
          ...stateStore,
          async list() {
            return listValue;
          },
        },
        backend: emptyBackend,
      }),
      /browser_execution_journal_corrupt/,
    );
  }

  let workers = [];
  let removedWorkers = 0;
  const archiveSha = "c".repeat(64);
  const backend = {
    preserveWorkersOnShutdown: true,
    create: async (spec) => {
      let attachedAdapter;
      const worker = {
        id: `worker/${spec.executionId}`,
        executionId: spec.executionId,
        incarnation: spec.incarnation,
        profileId: spec.profileId,
        origin: "http://127.0.0.1:9999",
        closeChannel() {},
        runtime: {
          async request(req) {
            if (req.op === "register")
              return {
                cdpUrl: `ws://127.0.0.1:9999/execution/${"a".repeat(64)}`,
                viewerToken: "f".repeat(64),
              };
            if (req.op === "worker_status")
              return {
                protocol: "browser-sandbox.worker/v2",
                session: { state: "live", generation: "g1" },
              };
            if (req.op === "finalize") {
              await attachedAdapter.load();
              await attachedAdapter.save();
              await attachedAdapter.commit({
                used: true,
                graceful: true,
                archive: { sha256: archiveSha, byteSize: 512 },
              });
              return {
                stopped: true,
                used: true,
                graceful: true,
                archive: { sha256: archiveSha, byteSize: 512 },
              };
            }
            return {};
          },
          async attachStorage(_reg, adapter) {
            attachedAdapter = adapter;
            return { close() {} };
          },
          close() {},
        },
      };
      workers = [worker];
      return worker;
    },
    list: async () => workers,
    remove: async () => {
      removedWorkers++;
      workers = [];
    },
  };

  const c1 = await createController({
    port: 0,
    stateStore,
    profileStore: customProfileStore,
    backend,
  });
  let c1Stopped = false;
  defer(() => (c1Stopped ? undefined : c1.stop({ finalize: true })));

  // Uncertain create that committed on store reconciles via reread() on object-preserving store.
  const execUncertain = randomUUID();
  failAfterCreate = true;
  await assert.rejects(
    c1.command({ op: "register", executionId: execUncertain }),
    /browser_execution_journal_unavailable/,
  );
  assert.equal(c1.bindings.get(execUncertain)?.revision, 1);
  assert.equal(c1.bindings.get(execUncertain)?.pendingRecordData, undefined);
  const finUncertain = await c1.command({
    op: "finalize",
    executionId: execUncertain,
  });
  assert.equal(finUncertain.stopped, true);
  assert.equal(records.get(execUncertain)?.data?.phase, "finished");

  const execId = randomUUID();
  const reg = await c1.command({
    op: "register",
    executionId: execId,
    profileId: "acct-custom",
  });
  assert.match(reg.wsEndpoint, /^ws:\/\//);
  assert.equal(records.get(execId)?.data?.phase, "registered");
  assert.equal(records.get(execId)?.data?.storageMode, "volume");
  assert.deepEqual(openedProfiles, ["acct-custom"]);

  // Trigger lazy worker creation via CDP upgrade (upstream ws fails, but worker attaches storage).
  const probeWs = new WebSocket(reg.wsEndpoint);
  await new Promise((resolve) => {
    probeWs.once("close", resolve);
    probeWs.once("error", resolve);
  });
  assert.equal(records.get(execId)?.data?.phase, "active");

  const access = await c1.command({ op: "access_create", executionId: execId });
  assert.ok(access.viewerUrl);
  // Active lease prevents expiry while registered.
  assert.equal(await c1.expireProfiles(), 0);
  assert.equal(expireCalls, 1);

  await c1.stop({ preserveWorkers: true });
  c1Stopped = true;
  assert.deepEqual(closedProfiles, ["acct-custom"]);

  // Restart on the same in-memory stateStore: restores binding, grants, worker, and volume adapter.
  const c2 = await createController({
    port: 0,
    stateStore,
    profileStore: customProfileStore,
    backend,
  });
  let c2Stopped = false;
  defer(() => (c2Stopped ? undefined : c2.stop({ finalize: true })));
  assert.equal(c2.bindings.get(execId)?.profileId, "acct-custom");
  assert.equal(openedProfiles.length, 2);

  const fin = await c2.command({ op: "finalize", executionId: execId });
  assert.equal(fin.stopped, true);
  assert.equal(fin.archive?.sha256, archiveSha);
  assert.deepEqual(storageOps, [
    "load:acct-custom",
    "save:acct-custom",
    "commit:acct-custom",
  ]);
  assert.equal(records.get(execId)?.data?.phase, "finished");
  assert.equal(await c2.expireProfiles(), 1);
  const del = await c2.command({ op: "profile_delete", profileId: "acct-custom" });
  assert.equal(del.deleted, true);
  assert.deepEqual(deletedProfiles, ["acct-custom"]);

  await c2.stop({ finalize: true });
  c2Stopped = true;

  // Restart with a stopped orphan matching the previously finished executionId.
  workers = [
    {
      id: "worker/orphan-after-finish",
      executionId: execId,
      incarnation: randomUUID(),
      profileId: "acct-custom",
      origin: "http://127.0.0.1:9999",
      stopped: true,
      closeChannel() {},
      runtime: {
        request: async () => ({}),
        attachStorage: async () => ({ close() {} }),
        close() {},
      },
    },
  ];
  const c3 = await createController({
    port: 0,
    stateStore,
    profileStore: customProfileStore,
    backend,
  });
  defer(() => c3.stop({ finalize: true }));
  assert.equal(c3.bindings.has(execId), true);
  await c3.command({ op: "finalize", executionId: execId });
  assert.equal(removedWorkers, 2);
  assert.equal(records.get(execId)?.data?.phase, "finished");
});

test("executions finalize, finish, and stop settle pending startup before evaluating profileUsed", async (t) => {
  const defer = lifoCleanup(t);
  const dataRoot = await fs.mkdtemp(path.join(os.tmpdir(), "bs-exec-settle-"));
  defer(() => fs.rm(dataRoot, { recursive: true, force: true }));
  const archiveSha = "d".repeat(64);

  const makeHarness = async () => {
    let launchStarted = Promise.withResolvers();
    let launchGate = Promise.withResolvers();
    let saveCalls = 0;
    let commitCalls = 0;
    let releaseCalls = 0;
    let abandonCalls = 0;
    const executions = await createExecutions({
      dataRoot: await fs.mkdtemp(path.join(dataRoot, "run-")),
      maxBrowsers: 2,
      startupTimeoutMs: 5000,
      maxSessionMs: 60_000,
      getPort: () => 42020,
      profileStore: {
        async acquire(profileId) {
          const root = path.join(dataRoot, "profiles", profileId);
          const profileDir = path.join(root, "profile");
          await fs.mkdir(profileDir, { recursive: true });
          return {
            root,
            profileDir,
            async release() {
              releaseCalls++;
            },
            async destroy() {},
            async abandon() {
              abandonCalls++;
            },
          };
        },
        async prepare() {},
        async cleanup() {},
      },
      profileArchive: {
        async restore(entry) {
          await fs.mkdir(entry.profileDir, { recursive: true });
          entry.profileRestored = true;
          entry.profileVersion = "Google Chrome 146.0.7680.177";
          return { mode: "fresh" };
        },
        async save() {
          saveCalls++;
          return { used: true, archive: { sha256: archiveSha, byteSize: 128 } };
        },
      },
      launch: async () => {
        launchStarted.resolve();
        await launchGate.promise;
        return {
          endpoint: "ws://127.0.0.1:42020/devtools/browser/fake",
          async close() {},
        };
      },
    });
    const startPending = async (profileId, uid) => {
      launchStarted = Promise.withResolvers();
      launchGate = Promise.withResolvers();
      const executionId = randomUUID();
      const reg = await executions.dispatch(
        {
          op: "register",
          executionId,
          profileId,
          storage: true,
          executorUid: uid,
        },
        AbortSignal.timeout(5000),
      );
      const entry = executions.resolve(
        new URL(reg.wsEndpoint).pathname.split("/").at(-1),
      );
      entry.archiveChannels = new Set([
        {
          async request(op) {
            if (op === "load") return { seed: null };
            if (op === "save")
              return { target: { url: "http://127.0.0.1/u", key: "a".repeat(64) } };
            commitCalls++;
            return { confirmedSha: archiveSha };
          },
        },
      ]);
      const startPromise = executions.ensureStarted(entry);
      await launchStarted.promise;
      return { executionId, entry, startPromise };
    };
    return {
      executions,
      startPending,
      releaseLaunch: () => launchGate.resolve(),
      counts: () => ({ saveCalls, commitCalls, releaseCalls, abandonCalls }),
    };
  };

  // 1. Combined finalize during pending launch that succeeds must save and commit before releasing.
  const h1 = await makeHarness();
  defer(() => h1.executions.stop().catch(() => {}));
  const p1 = await h1.startPending("p-settle-finalize", 100101);
  const finPromise = h1.executions.dispatch(
    { op: "finalize", executionId: p1.executionId },
    AbortSignal.timeout(5000),
  );
  h1.releaseLaunch();
  const finResult = await finPromise;
  await p1.startPromise;
  assert.equal(finResult.stopped, true);
  assert.equal(h1.counts().saveCalls, 1);
  assert.equal(h1.counts().commitCalls, 1);
  assert.equal(h1.counts().releaseCalls, 1);

  // 2. Bare finish during pending launch that succeeds must reject without releasing the Profile,
  // and quiesce must remain rejected while finalizing.
  const h2 = await makeHarness();
  defer(() => h2.executions.stop().catch(() => {}));
  const p2 = await h2.startPending("p-settle-finish", 100102);
  const finishPromise = h2.executions.dispatch(
    { op: "finish", executionId: p2.executionId },
    AbortSignal.timeout(5000),
  );
  h2.releaseLaunch();
  await assert.rejects(finishPromise, /browser_profile_save_unconfirmed/);
  await p2.startPromise;
  assert.equal(h2.counts().releaseCalls, 0);
  assert.ok(
    h2.executions.get(p2.executionId),
    "unconfirmed entry must remain retained",
  );
  await assert.rejects(
    h2.executions.dispatch(
      { op: "quiesce", executionId: p2.executionId },
      AbortSignal.timeout(5000),
    ),
    /browser_profile_finalizing/,
  );

  // 3. stop() during pending launch that succeeds must fail save_unconfirmed and abandon instead of releasing.
  const h3 = await makeHarness();
  const p3 = await h3.startPending("p-settle-stop", 100103);
  const stopPromise = h3.executions.stop();
  h3.releaseLaunch();
  await assert.rejects(stopPromise, (err) =>
    err.errors?.some((inner) => inner?.message === "browser_profile_save_unconfirmed"),
  );
  await p3.startPromise;
  assert.equal(h3.counts().releaseCalls, 0);
  assert.equal(h3.counts().abandonCalls, 1);

  // 4. Pending launch already moved into entry.closing by retire() must still be settled by finalize,
  // profile_finalize, finish, and stop() before evaluating profileUsed.
  const h4 = await makeHarness();
  defer(() => h4.executions.stop().catch(() => {}));
  const p4 = await h4.startPending("p-retire-finalize", 100104);
  h4.executions.retire(p4.entry);
  assert.equal(p4.entry.starting, null);
  const retiredFin = h4.executions.dispatch(
    { op: "finalize", executionId: p4.executionId },
    AbortSignal.timeout(5000),
  );
  h4.releaseLaunch();
  assert.equal((await retiredFin).stopped, true);
  await p4.startPromise;
  assert.equal(h4.counts().saveCalls, 1);
  assert.equal(h4.counts().commitCalls, 1);
  assert.equal(h4.counts().releaseCalls, 1);

  const h5 = await makeHarness();
  defer(() => h5.executions.stop().catch(() => {}));
  const p5 = await h5.startPending("p-retire-finish", 100105);
  h5.executions.retire(p5.entry);
  assert.equal(p5.entry.starting, null);
  const retiredBareFinish = h5.executions.dispatch(
    { op: "finish", executionId: p5.executionId },
    AbortSignal.timeout(5000),
  );
  h5.releaseLaunch();
  await assert.rejects(retiredBareFinish, /browser_profile_save_unconfirmed/);
  await p5.startPromise;
  assert.equal(h5.counts().releaseCalls, 0);

  const h6 = await makeHarness();
  const p6 = await h6.startPending("p-retire-stop", 100106);
  h6.executions.retire(p6.entry);
  assert.equal(p6.entry.starting, null);
  const retiredStop = h6.executions.stop();
  h6.releaseLaunch();
  await assert.rejects(retiredStop, (err) =>
    err.errors?.some((inner) => inner?.message === "browser_profile_save_unconfirmed"),
  );
  await p6.startPromise;
  assert.equal(h6.counts().releaseCalls, 0);
  assert.equal(h6.counts().abandonCalls, 1);

  // 5. Failed/cancelled retired launch preserves no-save behavior and releases cleanly.
  const failStarted = Promise.withResolvers();
  const failGate = Promise.withResolvers();
  let failSaves = 0;
  let failReleases = 0;
  const h7 = await createExecutions({
    dataRoot: await fs.mkdtemp(path.join(dataRoot, "run-fail-")),
    maxBrowsers: 2,
    startupTimeoutMs: 5000,
    maxSessionMs: 60_000,
    getPort: () => 42021,
    profileStore: {
      async acquire(profileId) {
        const root = path.join(dataRoot, "profiles", profileId);
        const profileDir = path.join(root, "profile");
        await fs.mkdir(profileDir, { recursive: true });
        return {
          root,
          profileDir,
          async release() {
            failReleases++;
          },
          async destroy() {},
          async abandon() {},
        };
      },
      async prepare() {},
      async cleanup() {},
    },
    profileArchive: {
      async restore(entry) {
        await fs.mkdir(entry.profileDir, { recursive: true });
        entry.profileRestored = true;
        entry.profileVersion = "Google Chrome 146.0.7680.177";
        return { mode: "fresh" };
      },
      async save() {
        failSaves++;
        return { used: true, archive: { sha256: archiveSha, byteSize: 128 } };
      },
    },
    launch: async () => {
      failStarted.resolve();
      await failGate.promise;
      throw Error("browser_launch_cancelled");
    },
  });
  defer(() => h7.stop().catch(() => {}));
  const execFail = randomUUID();
  const regFail = await h7.dispatch(
    {
      op: "register",
      executionId: execFail,
      profileId: "p-retire-fail",
      storage: true,
      executorUid: 100107,
    },
    AbortSignal.timeout(5000),
  );
  const entryFail = h7.resolve(new URL(regFail.wsEndpoint).pathname.split("/").at(-1));
  entryFail.archiveChannels = new Set([
    {
      async request() {
        return { seed: null };
      },
    },
  ]);
  const startFail = h7.ensureStarted(entryFail);
  await failStarted.promise;
  startFail.catch(() => {});
  h7.retire(entryFail);
  entryFail.revoked = true;
  const reregisterWhileRetiring = h7.command(
    {
      op: "register",
      executionId: execFail,
      profileId: "p-retire-fail",
      storage: true,
      executorUid: 100107,
    },
    true,
    false,
    AbortSignal.timeout(5000),
  );
  const finFail = h7.command(
    { op: "finalize", executionId: execFail },
    true,
    false,
    AbortSignal.timeout(5000),
  );
  failGate.resolve();
  await assert.rejects(
    reregisterWhileRetiring,
    /browser_profile_finalizing|browser_execution_revoked/,
  );
  assert.equal((await finFail).stopped, true);
  assert.equal(failSaves, 0);
  assert.equal(failReleases, 1);
});

test("restoreOrphan keeps fencePending and protocolUnverified when fence or worker_status fails", async (t) => {
  const defer = lifoCleanup(t);
  const execId = randomUUID();
  const incId = randomUUID();
  const records = new Map();
  let fenceCalls = 0;
  let statusCalls = 0;
  let finalizeCalls = 0;
  let advertisedProtocol = "custom/malformed";
  const ownership = {
    journal: {
      async read(id) {
        return records.get(id);
      },
      async create(id, data) {
        const rec = { executionId: id, revision: 1, data: structuredClone(data) };
        records.set(id, rec);
        return rec;
      },
      async update(id, revision, data) {
        const rec = {
          executionId: id,
          revision: revision + 1,
          data: structuredClone(data),
        };
        records.set(id, rec);
        return rec;
      },
    },
    active: () => [execId],
    needsRelist: () => false,
    epoch: () => 2,
    owns: (id) => id === execId,
    onLost() {},
    findCapability: () => undefined,
    async indexLegacy() {},
    async assertOwned() {
      return { epoch: 2, uid: "u2" };
    },
    async discardRegistration() {},
    lookup: (id) =>
      id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 2, uid: "u2" }
        : undefined,
    async resolve(id) {
      return id === execId
        ? { replica: "replica-a", origin: "http://127.0.0.1:8084", epoch: 2, uid: "u2" }
        : undefined;
    },
    async acquireProfile() {},
    async withUnleasedProfile(_profileId, work) {
      return work();
    },
    async complete() {
      return true;
    },
    async release() {},
    async refresh() {
      return [execId];
    },
    async watch() {},
    async close() {},
  };

  const worker = {
    id: "pod/orphan-fence-retry",
    executionId: execId,
    incarnation: incId,
    origin: "http://127.0.0.1:9999",
    closeChannel() {},
    runtime: {
      async request(req) {
        if (req.op === "worker_status") {
          statusCalls++;
          return {
            protocol: advertisedProtocol,
            session: { state: "live", generation: "g1" },
          };
        }
        if (req.op === "finalize") {
          finalizeCalls++;
          return { stopped: true, used: false };
        }
        return {};
      },
      async attachStorage() {
        return { close() {} };
      },
      close() {},
      setEpoch() {},
      setAutomation() {},
    },
  };

  const controller = await createController({
    port: 0,
    ownership,
    backend: {
      preserveWorkersOnShutdown: false,
      create: async () => {
        throw Error("unused");
      },
      list: async () => [worker],
      fence: async () => {
        fenceCalls++;
        if (fenceCalls === 1) throw Error("browser_kubernetes_unavailable");
      },
      remove: async () => {},
    },
  });
  defer(() => controller.stop({ finalize: true }));
  assert.equal(fenceCalls, 1);
  assert.equal(statusCalls, 0);
  assert.equal(controller.bindings.get(execId)?.fencePending, true);
  assert.equal(controller.bindings.get(execId)?.protocolUnverified, true);

  // Malformed status.protocol must reject without poisoning the binding or durable record.
  await assert.rejects(
    controller.command({ op: "finalize", executionId: execId }),
    /browser_worker_protocol_unsupported/,
  );
  assert.equal(fenceCalls, 2);
  assert.equal(statusCalls, 1);
  assert.equal(finalizeCalls, 0);
  assert.equal(controller.bindings.get(execId)?.workerProtocol, undefined);
  assert.doesNotThrow(() => validateControllerRecord(records.get(execId).data));

  // Once worker reports a supported protocol, explicit finalize succeeds cleanly.
  advertisedProtocol = "browser-sandbox.worker/v2";
  controller.bindings.get(execId).recoveryError = undefined;
  const fin = await controller.command({ op: "finalize", executionId: execId });
  assert.equal(fin.stopped, true);
  assert.equal(statusCalls, 2);
  assert.equal(finalizeCalls, 1);

  // Direct restoreOrphan with succeeding fence and malformed status.protocol must still persist a valid record.
  const malformedId = randomUUID();
  const malformedRecords = new Map();
  const malformedController = await createController({
    port: 0,
    stateStore: {
      async read(id) {
        return malformedRecords.get(id);
      },
      async list() {
        return [...malformedRecords.values()];
      },
      async create(id, data) {
        const rec = { executionId: id, revision: 1, data: structuredClone(data) };
        malformedRecords.set(id, rec);
        return rec;
      },
      async update(id, revision, data) {
        const rec = {
          executionId: id,
          revision: revision + 1,
          data: structuredClone(data),
        };
        malformedRecords.set(id, rec);
        return rec;
      },
    },
    backend: {
      preserveWorkersOnShutdown: true,
      create: async () => {
        throw Error("unused");
      },
      list: async () => [
        {
          id: "pod/orphan-malformed-proto",
          executionId: malformedId,
          incarnation: randomUUID(),
          origin: "http://127.0.0.1:9999",
          closeChannel() {},
          runtime: {
            async request(req) {
              if (req.op === "worker_status")
                return {
                  protocol: "custom/malformed",
                  session: { state: "live", generation: "g1" },
                };
              return {};
            },
            async attachStorage() {
              return { close() {} };
            },
            close() {},
          },
        },
      ],
      remove: async () => {},
    },
  });
  defer(() => malformedController.stop({ preserveWorkers: true }));
  assert.equal(
    malformedRecords.get(malformedId)?.data?.recoveryError,
    "browser_worker_protocol_unsupported",
  );
  assert.notEqual(
    malformedRecords.get(malformedId)?.data?.workerProtocol,
    "custom/malformed",
  );
  assert.doesNotThrow(() =>
    validateControllerRecord(malformedRecords.get(malformedId).data),
  );
});

test("createKubernetesClient retries once with refreshed tokenFile after cached-token 401", async (t) => {
  const defer = lifoCleanup(t);
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "bs-k8s-token-"));
  defer(() => fs.rm(dir, { recursive: true, force: true }));
  const tokenFile = path.join(dir, "token");
  await fs.writeFile(tokenFile, "token-v1");

  let expectedToken = "token-v1";
  const seenAuth = [];
  const server = createServer((req, res) => {
    seenAuth.push(req.headers.authorization);
    if (req.headers.authorization !== `Bearer ${expectedToken}`) {
      res.writeHead(401, { "content-type": "application/json" }).end("{}");
      return;
    }
    res.writeHead(200, { "content-type": "application/json" }).end('{"ok":true}');
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  defer(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  const client = createKubernetesClient({
    apiServer: `http://127.0.0.1:${server.address().port}`,
    tokenFile,
  });

  // First call caches token-v1.
  assert.deepEqual(
    await client("/api/v1/test", "GET", undefined, AbortSignal.timeout(5000)),
    { ok: true },
  );
  assert.deepEqual(seenAuth, ["Bearer token-v1"]);

  // Rotate token on server and on disk within the cache window: next call transparently refreshes and succeeds.
  expectedToken = "token-v2";
  await fs.writeFile(tokenFile, "token-v2");
  assert.deepEqual(
    await client("/api/v1/test", "GET", undefined, AbortSignal.timeout(5000)),
    { ok: true },
  );
  assert.deepEqual(seenAuth, ["Bearer token-v1", "Bearer token-v1", "Bearer token-v2"]);

  // If the refreshed token is also rejected, retry at most once and surface the 401.
  expectedToken = "token-v3";
  await assert.rejects(
    client("/api/v1/test", "GET", undefined, AbortSignal.timeout(5000)),
    (err) => err instanceof KubernetesError && err.status === 401,
  );
  assert.equal(seenAuth.length, 5);
});

test("createProfileArchive bounds stalled response.body.cancel() by caller abort signal", async (t) => {
  const defer = lifoCleanup(t);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "bs-cancel-body-"));
  defer(() => fs.rm(root, { recursive: true, force: true }));
  const profileDir = path.join(root, "profile");
  await fs.mkdir(profileDir, { recursive: true });
  await fs.writeFile(path.join(profileDir, "data.txt"), "hello");

  // Cloned Response whose cancel() remains pending until the caller aborts.
  let cancelCount = 0;
  let onCancelCalled = () => {};
  const hangingCancel = () => {
    cancelCount += 1;
    onCancelCalled();
    return new Promise(() => {});
  };
  const archive = createProfileArchive({
    browserVersion: async () => "Google Chrome 146.0.7680.177",
    fetchImpl: async (_url, init) => {
      if (init?.method === "PUT") {
        // Consume upload stream before returning a response with a hanging body.cancel().
        for await (const _chunk of init.body) {
          // drain
        }
        return { ok: true, status: 200, body: { cancel: hangingCancel } };
      }
      return { ok: false, status: 500, body: { cancel: hangingCancel } };
    },
  });

  // 1. Failed download bounds body.cancel() on caller abort instead of hanging indefinitely.
  const dlAbort = new AbortController();
  onCancelCalled = () => queueMicrotask(() => dlAbort.abort());
  await assert.rejects(
    archive.restore(
      {
        profileId: "acct-cancel",
        journalDir: root,
        profileDir,
        uid: process.getuid(),
        gid: process.getgid(),
      },
      {
        seed: {
          schema: "browser-sandbox.profile/v1",
          browserVersion: "Google Chrome 146.0.7680.177",
          url: "http://127.0.0.1:1/archive",
          key: "a".repeat(64),
          iv: "1".repeat(24),
          tag: "2".repeat(32),
          sha256: "3".repeat(64),
          byteSize: 64,
        },
      },
      dlAbort.signal,
    ),
    /browser_profile_restore_failed/,
  );
  assert.equal(cancelCount, 1);
  assert.equal(dlAbort.signal.aborted, true);

  // 2. Upload bounds body.cancel() on caller abort instead of hanging indefinitely.
  const ulAbort = new AbortController();
  onCancelCalled = () => queueMicrotask(() => ulAbort.abort());
  await assert.rejects(
    archive.save(
      {
        profileId: "acct-cancel",
        profileVersion: "Google Chrome 146.0.7680.177",
        previousSha256: null,
        journalDir: root,
        profileDir,
      },
      {
        target: {
          url: "http://127.0.0.1:1/archive",
          key: "a".repeat(64),
          objectKey: "b".repeat(64),
        },
      },
      ulAbort.signal,
    ),
    (err) => err?.name === "AbortError",
  );
  assert.equal(cancelCount, 2);
  assert.equal(ulAbort.signal.aborted, true);
});
