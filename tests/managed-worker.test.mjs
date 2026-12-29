import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import WebSocket, { WebSocketServer } from "ws";
import { connectCdp } from "../dist/cdp.js";
import { createController } from "../dist/controller.js";
import { createGateway } from "../dist/gateway.js";
import { attachStorage } from "../dist/host-client.js";
import { WORKER_UID } from "../dist/managed-backend.js";
import {
  createControllerRuntime,
  createNetworkHostControl,
} from "../dist/network-control.js";
import { sessionRequest } from "../dist/session.js";

test("controller and a private single-execution worker preserve text frames and session retention", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "managed-worker-"));
  const cleanups = [() => rm(root, { recursive: true, force: true })];
  t.after(async () => {
    for (const cleanup of cleanups.reverse()) await cleanup();
  });
  const browser = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(browser, "listening");
  cleanups.push(
    () =>
      new Promise((resolve) => {
        for (const socket of browser.clients) socket.terminate();
        browser.close(resolve);
      }),
  );
  browser.on("connection", (socket) =>
    socket.on("message", (raw) => {
      const request = JSON.parse(String(raw));
      socket.send(
        JSON.stringify({
          id: request.id,
          result:
            request.method === "Target.getTargets"
              ? { targetInfos: [] }
              : { product: "synthetic-browser" },
        }),
      );
    }),
  );
  const executionId = randomUUID();
  const gateway = await createGateway({
    WebSocket,
    WebSocketServer,
    port: 0,
    socketPath: join(root, "control.sock"),
    dataRoot: join(root, "data"),
    healthy: async () => true,
    workerExecutionId: executionId,
    access: { port: 0 },
    launch: async () => ({
      endpoint: `ws://127.0.0.1:${browser.address().port}`,
      close: async () => {},
    }),
  });
  cleanups.push(() => gateway.stop());
  const workerControl = createNetworkHostControl({
    server: gateway.workerServer,
    dispatch: (request, _peer, signal) => gateway.workerCommand(request, signal),
  });
  cleanups.push(() => workerControl.close());
  const origin = `http://127.0.0.1:${gateway.accessPort}`;
  let allocations = 0;
  const controller = await createController({
    port: 0,
    backend: {
      async create(placement) {
        allocations++;
        return {
          ...placement,
          id: "synthetic",
          origin,
          runtime: createControllerRuntime(origin),
        };
      },
      async remove() {},
    },
  });
  cleanups.push(() => controller.stop());
  const runtime = createControllerRuntime(controller.controlOrigin);
  cleanups.push(() => runtime.close());
  await assert.rejects(
    gateway.workerCommand({ op: "register", executionId: randomUUID() }),
    /browser_identity_mismatch/,
  );
  const { wsEndpoint } = await runtime.request({ op: "register", executionId });
  let cdp = await connectCdp(wsEndpoint);
  assert.equal((await cdp.call("Browser.getVersion")).product, "synthetic-browser");
  const metrics = await runtime.request({ op: "worker_metrics", executionId });
  assert(Number.isFinite(metrics.preparation.browserLaunchMs));
  const retained = await sessionRequest(wsEndpoint, "retain", 10000);
  cdp.close();
  await cdp.closed;
  cdp = await connectCdp(wsEndpoint);
  assert.equal((await cdp.call("Browser.getVersion")).product, "synthetic-browser");
  assert.equal((await sessionRequest(wsEndpoint)).generation, retained.generation);
  const access = await runtime.request({ op: "access_create", executionId });
  const viewer = new WebSocket(
    controller.origin.replace("http:", "ws:") + "/view/socket",
    { origin: controller.origin },
  );
  viewer.on("error", () => {});
  cleanups.push(() => viewer.terminate());
  await once(viewer, "open");
  const frame = once(viewer, "message");
  viewer.send(
    JSON.stringify({
      type: "authenticate",
      token: new URL(access.viewerUrl).hash.slice(1),
    }),
  );
  const [raw, binary] = await frame;
  assert.equal(binary, false, "Viewer JSON must remain text over the proxy");
  assert.equal(JSON.parse(String(raw)).type, "state");
  await runtime.request({ op: "access_revoke", executionId });
  await assert.rejects(
    connectCdp(access.cdpUrl),
    /browser_cdp_connect_failed|browser_cdp_closed/,
  );
  assert.equal(
    (await fetch(wsEndpoint.replace("ws:", "http:") + "/session")).status,
    403,
  );
  cdp.close();
  await cdp.closed;
  await runtime.request({ op: "finalize", executionId });
  assert.equal(allocations, 1);
});

test("controller forwards sanitized worker CDP 1011 close reasons fast and logs cdp-close", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "mw-close-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  let index = 0;
  for (const [workerError, expectedCode, expectedReason, expectLogged] of [
    [
      "browser_profile_restore_incompatible",
      1011,
      "browser_profile_restore_incompatible",
      true,
    ],
    ["browser_display_unavailable", 1011, "browser_display_unavailable", true],
    [
      "browser_extensions_directory_invalid",
      1011,
      "browser_extensions_directory_invalid",
      true,
    ],
    ["internal_secret_token_should_not_leak", 1006, "", false],
  ]) {
    const executionId = randomUUID();
    const id = ++index;
    const connected = Promise.withResolvers();
    const events = [];
    let gateway, workerControl, controller, runtime, client;
    try {
      gateway = await createGateway({
        WebSocket,
        WebSocketServer,
        port: 0,
        socketPath: join(root, `c${id}.sock`),
        dataRoot: join(root, `d${id}`),
        healthy: async () => true,
        workerExecutionId: executionId,
        access: { port: 0 },
        launch: async () => {
          await connected.promise;
          throw Error(workerError);
        },
      });
      workerControl = createNetworkHostControl({
        server: gateway.workerServer,
        dispatch: (request, _peer, signal) => gateway.workerCommand(request, signal),
      });
      const origin = `http://127.0.0.1:${gateway.accessPort}`;
      controller = await createController({
        port: 0,
        onConnectionEvent: (event) => {
          events.push(event);
          if (event.type === "cdp-connection" && !event.error) connected.resolve();
        },
        backend: {
          create: async (placement) => ({
            ...placement,
            id: `w-${id}`,
            origin,
            runtime: createControllerRuntime(origin),
          }),
          remove: async () => {},
        },
      });
      runtime = createControllerRuntime(controller.controlOrigin);
      const { wsEndpoint } = await runtime.request({ op: "register", executionId });
      client = new WebSocket(wsEndpoint);
      client.on("error", () => {});
      await once(client, "open");
      // Send a CDP command immediately to exercise backpressured client streams and late writes.
      const started = performance.now();
      client.send(JSON.stringify({ id: 1, method: "Browser.getVersion" }));
      const [code, reason] = await once(client, "close", {
        signal: AbortSignal.timeout(5000),
      });
      const closeMs = performance.now() - started;
      assert.equal(code, expectedCode);
      assert.equal(String(reason), expectedReason);
      assert(closeMs < 500, `close handshake stalled for ${closeMs.toFixed(0)}ms`);
      if (expectLogged) {
        const closeEvent = events.find(
          (event) =>
            event.type === "cdp-close" &&
            event.closeCode === 1011 &&
            event.error === expectedReason,
        );
        assert.ok(closeEvent, `expected cdp-close event for ${expectedReason}`);
        assert.equal(closeEvent.executionId, executionId);
      } else {
        assert.ok(!events.some((event) => event.error === workerError));
      }
      await runtime.request({ op: "finalize", executionId });
    } finally {
      connected.resolve();
      client?.terminate();
      runtime?.close();
      await controller?.stop();
      workerControl?.close();
      await gateway?.stop();
    }
  }
});

test("controller forwards 1011 close reason if worker closes before generation check finishes", async (t) => {
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  t.after(
    () =>
      new Promise((resolve) => {
        for (const socket of upstream.clients) socket.terminate();
        upstream.close(resolve);
      }),
  );
  const clientClosed = Promise.withResolvers();
  upstream.on("connection", (socket) => {
    socket.close(1011, "browser_profile_restore_incompatible");
  });
  const origin = `http://127.0.0.1:${upstream.address().port}`;
  const executionId = randomUUID();
  const events = [];
  const controller = await createController({
    port: 0,
    onConnectionEvent: (event) => events.push(event),
    backend: {
      create: async (placement) => ({
        ...placement,
        id: "early-close",
        origin,
        runtime: {
          async request(request) {
            if (request.op === "register")
              return {
                cdpUrl: `${origin.replace("http:", "ws:")}/execution/${"a".repeat(64)}`,
                viewerToken: "b".repeat(64),
              };
            if (request.op === "worker_status") {
              await clientClosed.promise;
              return {
                protocol: "browser-sandbox.worker/v2",
                session: { state: "unused", generation: null, connectedClients: 0 },
                takeover: "automation",
                pendingAuth: 0,
                controlPending: false,
              };
            }
            return { stopped: true };
          },
        },
      }),
      remove: async () => {},
    },
  });
  t.after(() => {
    clientClosed.resolve();
    return controller.stop();
  });
  const { wsEndpoint } = await controller.command({ op: "register", executionId });
  const client = new WebSocket(wsEndpoint);
  client.on("error", () => {});
  t.after(() => client.terminate());
  await once(client, "open");
  const started = performance.now();
  client.send(JSON.stringify({ id: 1, method: "Browser.getVersion" }));
  const [code, reason] = await once(client, "close", {
    signal: AbortSignal.timeout(5000),
  });
  clientClosed.resolve();
  assert.equal(code, 1011);
  assert.equal(String(reason), "browser_profile_restore_incompatible");
  assert(
    performance.now() - started < 500,
    "paused client stream stalled early 1011 close",
  );
  assert.ok(
    events.find(
      (entry) =>
        entry.type === "cdp-connection" &&
        entry.closeCode === 1011 &&
        entry.error === "browser_profile_restore_incompatible",
    ),
  );
  await controller.command({ op: "finalize", executionId });
});

test("controller preserves 1011 close reason during a burst of buffered CDP writes", async (t) => {
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  t.after(
    () =>
      new Promise((resolve) => {
        for (const socket of upstream.clients) socket.terminate();
        upstream.close(resolve);
      }),
  );
  upstream.on("connection", (socket) => {
    socket.once("message", () => {
      socket.close(1011, "browser_profile_restore_incompatible");
    });
  });
  const origin = `http://127.0.0.1:${upstream.address().port}`;
  const executionId = randomUUID();
  const events = [];
  const connected = Promise.withResolvers();
  const controller = await createController({
    port: 0,
    onConnectionEvent: (event) => {
      events.push(event);
      if (event.type === "cdp-connection" && !event.error) connected.resolve();
    },
    backend: {
      create: async (placement) => ({
        ...placement,
        id: "burst-close",
        origin,
        runtime: {
          async request(request) {
            if (request.op === "register")
              return {
                cdpUrl: `${origin.replace("http:", "ws:")}/execution/${"a".repeat(64)}`,
                viewerToken: "b".repeat(64),
              };
            if (request.op === "worker_status")
              return {
                protocol: "browser-sandbox.worker/v2",
                session: { state: "unused", generation: null, connectedClients: 0 },
                takeover: "automation",
                pendingAuth: 0,
                controlPending: false,
              };
            return { stopped: true };
          },
        },
      }),
      remove: async () => {},
    },
  });
  t.after(() => controller.stop());
  const { wsEndpoint } = await controller.command({ op: "register", executionId });
  const client = new WebSocket(wsEndpoint);
  client.on("error", () => {});
  t.after(() => client.terminate());
  await Promise.all([once(client, "open"), connected.promise]);
  const started = performance.now();
  const payload = "x".repeat(4096);
  for (let i = 1; i <= 64; i++) {
    if (client.readyState !== WebSocket.OPEN) break;
    client.send(
      JSON.stringify({ id: i, method: "Browser.getVersion", params: { payload } }),
    );
  }
  const [code, reason] = await once(client, "close", {
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(code, 1011);
  assert.equal(String(reason), "browser_profile_restore_incompatible");
  assert(performance.now() - started < 500);
  assert.ok(
    events.find(
      (entry) =>
        entry.type === "cdp-close" &&
        entry.closeCode === 1011 &&
        entry.error === "browser_profile_restore_incompatible",
    ),
  );
  await controller.command({ op: "finalize", executionId });
});

test("executions logs browser_profile_restored and warns when cookies_only_fallback has no cookies.json", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "mw-log-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const browser = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(browser, "listening");
  t.after(
    () =>
      new Promise((resolve) => {
        for (const socket of browser.clients) socket.terminate();
        browser.close(resolve);
      }),
  );
  browser.on("connection", (socket) =>
    socket.on("message", (raw) => {
      const request = JSON.parse(String(raw));
      socket.send(JSON.stringify({ id: request.id, result: {} }));
    }),
  );

  let index = 0;
  for (const scenario of [
    {
      mode: "migrated",
      savedVersion: "Chromium 146.0.7680.177",
      currentVersion: "Google Chrome for Testing 161.0.8219.4",
      cookiesExtracted: true,
      expectStderr: false,
    },
    {
      mode: "cookies_only_fallback",
      savedVersion: "Google Chrome for Testing 161.0.8219.4",
      currentVersion: "Chromium 146.0.7680.177",
      cookiesExtracted: false,
      expectStderr: true,
    },
  ]) {
    const executionId = randomUUID();
    const id = ++index;
    const socketPath = join(root, `p${id}.sock`);
    const logs = [],
      errors = [];
    const restoreLog = t.mock.method(console, "log", (...a) => logs.push(a.join(" ")));
    const restoreErr = t.mock.method(console, "error", (...a) =>
      errors.push(a.join(" ")),
    );
    let gateway, storage, cdp;
    try {
      gateway = await createGateway({
        WebSocket,
        WebSocketServer,
        port: 0,
        socketPath,
        dataRoot: join(root, `d${id}`),
        healthy: async () => true,
        workerExecutionId: executionId,
        access: { port: 0 },
        profileStore: {
          acquire: async () => ({
            profileDir: join(root, `p${id}`, "profile"),
            journalDir: join(root, `p${id}`),
            release: async () => {},
          }),
        },
        profileArchive: {
          restore: async () => scenario,
          save: async () => ({
            used: true,
            previousSha256: null,
            archive: { sha256: "a".repeat(64), byteSize: 10 },
          }),
        },
        launch: async () => ({
          endpoint: `ws://127.0.0.1:${browser.address().port}`,
          close: async () => {},
        }),
      });
      const { cdpUrl } = await gateway.workerCommand({
        op: "register",
        executionId,
        profileId: `p-${id}`,
        storage: true,
      });
      storage = await attachStorage(
        socketPath,
        {
          executionId,
          executorUid: WORKER_UID,
          profileId: `p-${id}`,
          existingOnly: true,
        },
        {
          load: async () => ({ seed: null }),
          save: async () => ({ target: { key: "a".repeat(64), url: "unused" } }),
          commit: async (result) => ({ confirmedSha: result.archive.sha256 }),
        },
      );
      cdp = await connectCdp(cdpUrl);
      await cdp.call("Browser.getVersion");
      const metrics = await gateway.workerCommand({
        op: "worker_metrics",
        executionId,
      });
      assert.equal(metrics.preparation.profileRestoreMode, scenario.mode);
      const record = (scenario.expectStderr ? errors : logs)
        .map((line) => {
          try {
            return JSON.parse(line);
          } catch {
            return null;
          }
        })
        .find((entry) => entry?.event === "browser_profile_restored");
      assert.ok(record, `expected browser_profile_restored for ${scenario.mode}`);
      assert.equal(record.mode, scenario.mode);
      assert.equal(record.cookiesExtracted, scenario.cookiesExtracted);
      if (scenario.expectStderr) assert.equal(record.warning, "cookies_missing");
      cdp.close();
      await cdp.closed;
      cdp = null;
      await gateway.workerCommand({ op: "finalize", executionId });
    } finally {
      cdp?.close();
      storage?.close();
      await gateway?.stop();
      restoreLog.mock.restore();
      restoreErr.mock.restore();
    }
  }
});
