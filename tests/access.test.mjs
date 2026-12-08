import assert from "node:assert/strict";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request } from "node:http";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket, { WebSocketServer } from "ws";
import { browserAuthRequest } from "../dist/browser-auth.js";
import { attachCdpProxy } from "../dist/cdp-proxy.js";
import { createController } from "../dist/controller.js";
import { createGateway } from "../dist/gateway.js";
import { hostRequest } from "../dist/host-client.js";
import { createControllerRuntime } from "../dist/network-control.js";
import { sessionRequest } from "../dist/session.js";

async function fixture(t, access = {}, gatewayOptions = {}, managed = false) {
  const executionId = randomUUID();
  const root = await mkdtemp(join(tmpdir(), "browser-view-"));
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  const calls = [];
  const extraTargets = [];
  let blockedTargetRead;
  let blockedCommand;
  let captureFailures = 0;
  let launchError;
  let closeBrowser = async () => {};
  let launches = 0,
    url = "https://example.com/form",
    generation = "document-1";
  const target = () => ({
    targetId: "page",
    type: "page",
    title: "Form <untrusted>",
    url,
  });
  upstream.on("connection", (socket) =>
    socket.on("message", async (raw) => {
      const request = JSON.parse(String(raw));
      calls.push(request);
      const targetRead = blockedTargetRead;
      if (request.method === "Target.getTargets" && targetRead) {
        if (targetRead.firstOnly) blockedTargetRead = undefined;
        targetRead.entered.resolve(socket);
        await targetRead.gate.promise;
        if (socket.readyState !== WebSocket.OPEN) return;
      }
      if (request.method === blockedCommand?.method) {
        blockedCommand.entered.resolve(socket);
        const outcome = await blockedCommand.gate.promise;
        if (outcome === "reject") {
          socket.send(
            JSON.stringify({
              id: request.id,
              error: { code: -32000, message: "command rejected" },
            }),
          );
          return;
        }
      }
      if (request.method === "Page.startScreencast" && captureFailures > 0) {
        captureFailures--;
        socket.send(
          JSON.stringify({
            id: request.id,
            error: { code: -32000, message: "capture unavailable" },
          }),
        );
        return;
      }
      let result = {};
      if (request.method === "Target.getTargets")
        result = {
          targetInfos: [
            target(),
            ...extraTargets,
            { type: "page", targetId: "internal", url: "chrome://settings" },
          ],
        };
      if (request.method === "Target.attachToTarget")
        result = { sessionId: "page-session" };
      if (request.method === "Page.getFrameTree")
        result = { frameTree: { frame: { id: "frame", loaderId: generation, url } } };
      if (request.method === "Page.createIsolatedWorld")
        result = { executionContextId: 99 };
      if (request.method === "Runtime.callFunctionOn")
        result = {
          result: {
            value: request.params.functionDeclaration.includes("const position")
              ? { x: 20, y: 20 }
              : true,
          },
        };
      if (request.method === "Page.captureScreenshot") result = { data: "jpeg" };
      if (request.method === "Page.getLayoutMetrics")
        result = { cssVisualViewport: { clientWidth: 800, clientHeight: 600 } };
      socket.send(JSON.stringify({ id: request.id, result }));
      if (request.method === "Page.startScreencast")
        setTimeout(() => {
          if (socket.readyState === WebSocket.OPEN)
            socket.send(
              JSON.stringify({
                sessionId: "page-session",
                method: "Page.screencastFrame",
                params: {
                  sessionId: 1,
                  data: "jpeg",
                  metadata: { deviceWidth: 800, deviceHeight: 600 },
                },
              }),
            );
        }, 10);
    }),
  );
  const socketPath = join(root, "control.sock");
  const gateway = await createGateway({
    WebSocket,
    WebSocketServer,
    port: 0,
    dataRoot: join(root, "data"),
    socketPath,
    healthy: async () => true,
    resolvePeerUid: async () => {
      throw Error("remote requests must use their own authorization");
    },
    access: { port: 0, ...access },
    workerExecutionId: managed ? executionId : undefined,
    ...gatewayOptions,
    async launch() {
      launches++;
      if (launchError) {
        const error = launchError;
        launchError = undefined;
        throw error;
      }
      return {
        endpoint: `ws://127.0.0.1:${upstream.address().port}`,
        close: () => closeBrowser(),
      };
    },
  });
  const workerOrigin = `http://127.0.0.1:${gateway.accessPort}`;
  let controller,
    runtime,
    worker,
    releaseError,
    lostPrepareReply,
    lostReleaseReply,
    legacyWorker;
  const clients = [];
  t.after(async () => {
    for (const client of clients) client.terminate();
    runtime?.close();
    try {
      await controller?.stop();
    } finally {
      try {
        await gateway.stop();
      } finally {
        for (const client of upstream.clients) client.terminate();
        await new Promise((resolve) => upstream.close(resolve));
        await rm(root, { recursive: true, force: true });
      }
    }
  });
  async function startController(port = 0) {
    controller = await createController({
      port,
      stateDirectory: join(root, "controller"),
      installationId: "viewer-test",
      backend: {
        async create(placement) {
          worker = {
            ...placement,
            id: "test-worker",
            origin: workerOrigin,
            runtime: {
              request: async (request, { signal } = {}) => {
                if (
                  legacyWorker &&
                  ["takeover_prepare_release", "takeover_release"].includes(request.op)
                )
                  throw Error("browser_request_invalid");
                if (request.op === "takeover_release" && releaseError) {
                  const error = releaseError;
                  releaseError = undefined;
                  throw error;
                }
                if (request.op === "takeover_release" && lostReleaseReply) {
                  lostReleaseReply = false;
                  await gateway.workerCommand(request, signal).catch(() => {});
                  throw Error("browser_control_disconnected");
                }
                if (
                  request.op === "takeover_prepare_release" &&
                  lostPrepareReply === "before"
                ) {
                  lostPrepareReply = undefined;
                  throw Error("browser_control_disconnected");
                }
                const result = await gateway.workerCommand(request, signal);
                if (request.op === "takeover_prepare_release" && lostPrepareReply) {
                  lostPrepareReply = undefined;
                  throw Error("browser_control_disconnected");
                }
                if (legacyWorker && ["register", "worker_status"].includes(request.op))
                  delete result.viewerReplacementSupported;
                return result;
              },
            },
          };
          return worker;
        },
        async list() {
          return worker ? [worker] : [];
        },
        async remove() {
          worker = undefined;
        },
      },
    });
    runtime = createControllerRuntime(controller.controlOrigin);
  }
  if (managed) await startController();
  const origin = controller?.origin ?? workerOrigin;
  const host = (request) =>
    runtime ? runtime.request(request) : hostRequest(socketPath, request);
  const registration = await (runtime ? host : gateway.command)({
    op: "register",
    executionId,
    executorUid: 100001,
  });
  async function issue(options = {}) {
    return host({ op: "access_create", executionId, ...options });
  }
  async function agent(url) {
    const client = new WebSocket(url);
    clients.push(client);
    client.on("error", () => {});
    await once(client, "open");
    const reply = once(client, "message");
    client.send(JSON.stringify({ id: 1, method: "Browser.getVersion" }));
    await reply;
    return client;
  }
  async function viewer(url, auth = {}, viewOrigin = origin) {
    const client = new WebSocket(`${viewOrigin.replace(/^http/, "ws")}/view/socket`, {
      origin: viewOrigin,
    });
    clients.push(client);
    client.on("error", () => {});
    const messages = [];
    client.on("message", (raw) => messages.push(JSON.parse(String(raw))));
    await once(client, "open");
    client.send(
      JSON.stringify({
        ...auth,
        type: "authenticate",
        token: new URL(url).hash.slice(1),
      }),
    );
    let id = 0;
    async function wait(predicate, timeout = 5000) {
      const deadline = Date.now() + timeout;
      while (Date.now() < deadline) {
        const found = messages.find(predicate);
        if (found) return found;
        await delay(10);
      }
      throw Error(`Viewer event not received: ${JSON.stringify(messages)}`);
    }
    return {
      client,
      messages,
      wait,
      async command(type, fields = {}) {
        const requestId = ++id;
        client.send(JSON.stringify({ type, id: requestId, ...fields }));
        return wait((message) => message.id === requestId);
      },
    };
  }
  return {
    gateway,
    host,
    useLegacyWorker() {
      legacyWorker = true;
    },
    workerCdpUrl: () => controller.bindings.get(executionId).endpoint.cdpUrl,
    workerViewerToken: () => controller.bindings.get(executionId).endpoint.viewerToken,
    legacyViewer(
      token = controller.bindings.get(executionId).endpoint.viewerToken,
      auth = {},
    ) {
      return viewer(`${workerOrigin}/view#${token}`, auth, workerOrigin);
    },
    failNextViewerRelease() {
      releaseError = Error("browser_control_disconnected");
    },
    loseNextViewerPrepareReply(when = "after") {
      lostPrepareReply = when;
    },
    loseNextViewerReleaseReply() {
      lostReleaseReply = true;
    },
    async restartController(rewriteRecord) {
      runtime.close();
      await controller.stop();
      if (rewriteRecord) {
        const path = join(root, "controller", `${executionId}.json`);
        const record = JSON.parse(await readFile(path, "utf8"));
        await writeFile(path, JSON.stringify(rewriteRecord(record)));
      }
      await startController(Number(new URL(origin).port));
    },
    privateEndpoint: registration.wsEndpoint,
    socketPath,
    origin,
    issue,
    agent,
    viewer,
    calls,
    failNextLaunch: (error) => {
      launchError = error;
    },
    onBrowserClose: (callback) => {
      closeBrowser = callback;
    },
    rawAgent(url) {
      const client = new WebSocket(url);
      clients.push(client);
      client.on("error", () => {});
      return client;
    },
    addTarget: (target) => extraTargets.push(target),
    removeTarget: (id) => {
      const index = extraTargets.findIndex((target) => target.targetId === id);
      if (index >= 0) extraTargets.splice(index, 1);
    },
    failNextCapture: () => {
      captureFailures++;
    },
    disconnectBrowser: () => {
      for (const socket of upstream.clients) socket.terminate();
    },
    executionId,
    blockBrowserCommand(method) {
      const entered = Promise.withResolvers();
      const gate = Promise.withResolvers();
      blockedCommand = { method, entered, gate };
      return { entered: entered.promise, release: gate.resolve };
    },
    blockTargetReads({ firstOnly = false } = {}) {
      const entered = Promise.withResolvers();
      const gate = Promise.withResolvers();
      const blocked = { entered, gate, firstOnly };
      blockedTargetRead = blocked;
      return {
        entered: entered.promise,
        release() {
          if (blockedTargetRead === blocked) blockedTargetRead = undefined;
          gate.resolve();
        },
      };
    },
    get launches() {
      return launches;
    },
    navigate(next) {
      url = next;
      generation += "-next";
    },
  };
}

test("only the trusted host issues access; watching and HTTP assets preserve lazy startup", async (t) => {
  const f = await fixture(t);
  await assert.rejects(
    f.gateway.command({ op: "access_create", executionId: f.executionId }),
    /host_authority/,
  );
  const access = await f.issue();
  const view = await f.viewer(access.viewerUrl);
  const state = await view.wait((message) => message.type === "state");
  assert.equal(state.browser.state, "unused");
  assert.equal(state.canAcquire, false);
  assert.equal(f.launches, 0);
  const page = await fetch(f.origin + "/view");
  assert.equal(page.status, 200);
  assert.match(await page.text(), /browser-viewer/);
  assert.equal(page.headers.get("referrer-policy"), "no-referrer");
  assert.equal((await fetch(f.origin + "/viewer.js")).status, 200);
  assert.equal((await sessionRequest(access.cdpUrl)).state, "unused");
  assert.equal(
    (
      await fetch(
        f.origin + "/execution/" + new URL(access.viewerUrl).hash.slice(1) + "/session",
      )
    ).status,
    403,
  );
  assert.equal((await view.command("acquire")).error, "browser_control_denied");
});

test("remote CDP, files and observation work without bypassing the local UID check", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const frame = await view.wait((message) => message.type === "frame");
  assert.equal(frame.interactive, false);
  view.client.send(JSON.stringify({ type: "ack", sequence: frame.sequence }));
  const targets = await view.wait((message) => message.type === "targets");
  assert.deepEqual(
    targets.targets.map((item) => item.targetId),
    ["page"],
  );
  const file = access.cdpUrl.replace(/^ws/, "http") + "/files/note.txt";
  assert.equal((await fetch(file, { method: "PUT", body: "hello" })).status, 201);
  assert.equal(await (await fetch(file)).text(), "hello");
  assert.equal((await sessionRequest(access.cdpUrl)).connectedClients, 1);
  assert.equal(f.launches, 1);
});

test("view grants cannot assert automation stop and a failed coordinator grants no lease", async (t) => {
  const f = await fixture(t, {
    automation: {
      async pause() {
        throw Error("private diagnostic");
      },
      async resume() {},
    },
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const result = await view.command("acquire", {
    automationStopped: true,
    actorId: "forged",
  });
  assert.equal(result.error, "browser_view_request_failed");
  assert(!f.calls.some((call) => call.method === "Runtime.terminateExecution"));
});

test("confirmed takeover fences all CDP, consumes fresh frames and explicitly hands back a new origin", async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ control: true });
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("acquire", { automationStopped: true })).error,
    "browser_automation_stop_required",
  );
  await hostRequest(f.socketPath, {
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  const closed = once(agent, "close");
  assert.equal((await view.command("acquire")).result.state, "human");
  await closed;
  const frame = await view.wait(
    (message) => message.type === "frame" && message.interactive,
  );
  assert.equal(
    (
      await view.command("input", {
        generation: frame.generation,
        targetId: frame.targetId,
        frameRevision: "stale",
        action: { op: "text", text: "must not type" },
      })
    ).error,
    "browser_frame_stale",
  );
  const before = view.messages.length;
  assert.equal((await view.command("refresh")).type, "result");
  const fresh = view.messages.slice(before).find((message) => message.type === "frame");
  assert.equal(
    (
      await view.command("input", {
        generation: fresh.generation,
        targetId: fresh.targetId,
        frameRevision: fresh.frameRevision,
        action: { op: "text", text: "你好" },
      })
    ).type,
    "result",
  );
  assert(
    f.calls.some(
      (call) => call.method === "Input.insertText" && call.params.text === "你好",
    ),
  );
  f.navigate("https://login.example/complete");
  const index = view.messages.length;
  await view.command("refresh");
  const next = view.messages.slice(index).find((message) => message.type === "frame");
  const release = await view.command("release", {
    targetId: next.targetId,
    frameRevision: next.frameRevision,
  });
  assert.equal(release.result.state, "automation");
  assert.equal(release.result.resumed, false);
  await f.agent(access.cdpUrl);
});

test("grant expiry and explicit revoke close established CDP and viewer connections", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "state");
  const closed = [once(agent, "close"), once(view.client, "close")];
  await hostRequest(f.socketPath, { op: "access_revoke", executionId: f.executionId });
  await Promise.all(closed);
  await assert.rejects(sessionRequest(access.cdpUrl), /session_failed/);
  const short = await f.issue({ durationMs: 100 });
  const client = await f.agent(short.cdpUrl);
  await once(client, "close");
  assert.equal(
    (await fetch(short.cdpUrl.replace(/^ws/, "http") + "/session")).status,
    403,
  );
});

for (const managed of [false, true]) {
  test(`CDP-only access issues one expiring grant without changing viewer handback (${managed ? "managed" : "standalone"})`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, managed);
    const access = await f.issue();
    const original = await f.agent(access.cdpUrl);
    const viewer = await f.viewer(access.viewerUrl);
    await viewer.wait((message) => message.type === "state");
    const release = () =>
      f.host({
        op: "takeover_release_if_current",
        executionId: f.executionId,
        expectedViewerRevision: access.viewerRevision,
      });
    if (managed) {
      f.failNextViewerRelease();
      await assert.rejects(release(), /browser_control_disconnected/);
    }
    const requestedAt = Date.now();
    const durationMs = 60_000;
    const cdp = await f.host({
      op: "access_create_cdp",
      executionId: f.executionId,
      durationMs,
    });
    assert.deepEqual(Object.keys(cdp).sort(), ["cdpUrl", "executionId", "expiresAt"]);
    assert.notEqual(cdp.cdpUrl, access.cdpUrl);
    assert.equal(cdp.executionId, f.executionId);
    assert(cdp.expiresAt >= requestedAt + durationMs);
    assert(cdp.expiresAt <= Date.now() + durationMs);
    assert.equal(viewer.client.readyState, WebSocket.OPEN);
    const client = await f.agent(cdp.cdpUrl);
    const viewerClosed = once(viewer.client, "close");
    assert.equal((await release()).state, "automation");
    await viewerClosed;
    assert.equal(client.readyState, WebSocket.OPEN);
    const reply = once(original, "message", { signal: AbortSignal.timeout(2000) });
    original.send(JSON.stringify({ id: 2, method: "Browser.getVersion" }));
    assert.deepEqual(JSON.parse(String((await reply)[0])), { id: 2, result: {} });
    await f.agent(access.cdpUrl);
  });
}

test("a cancelled host handback blocks viewer issuance until viewport reset settles", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ resize: true });
  await f.agent(access.cdpUrl);
  const viewer = await f.viewer(access.viewerUrl);
  const { generation } = await viewer.wait((message) => message.generation);
  const { targetId } = await viewer.wait((message) => message.type === "frame");
  assert.equal(
    (await viewer.command("resize", { generation, targetId, width: 1024, height: 768 }))
      .type,
    "result",
  );
  const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
  t.after(clear.release);
  const abort = new AbortController();
  const release = f.gateway.command(
    {
      op: "takeover_release_if_current",
      executionId: f.executionId,
      expectedViewerRevision: access.viewerRevision,
    },
    true,
    false,
    abort.signal,
  );
  const cancelled = assert.rejects(release, /browser_control_timeout/);
  await clear.entered;
  abort.abort();
  await cancelled;
  await assert.rejects(f.issue(), /browser_control_busy/);
  const closed = once(viewer.client, "close");
  clear.release();
  await closed;
  const replacement = await f.viewer((await f.issue()).viewerUrl);
  await replacement.wait((message) => message.type === "state");
  await f.agent(access.cdpUrl);
});

test("execution finish revokes links and observing does not keep an idle browser alive", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const idleClosed = once(view.client, "close");
  agent.terminate();
  await idleClosed;
  await assert.rejects(sessionRequest(access.cdpUrl));
  const fresh = await f.issue();
  assert.equal((await sessionRequest(fresh.cdpUrl)).state, "lost");
  const waiting = await f.viewer(fresh.viewerUrl);
  await waiting.wait((message) => message.type === "state");
  const closed = once(waiting.client, "close");
  await f.gateway.command({ op: "finish", executionId: f.executionId }, true);
  await closed;
});

test("cross-origin viewer handshakes and unknown upgrade routes are rejected", async (t) => {
  const f = await fixture(t);
  for (const [path, origin] of [
    ["/view/socket", "https://evil.example"],
    ["/unknown", f.origin],
    ["/execution/invalid", f.origin],
  ]) {
    const client = new WebSocket(f.origin.replace(/^http/, "ws") + path, { origin });
    client.on("error", () => {});
    const status = await new Promise((resolve) =>
      client.once("unexpected-response", (_request, response) => {
        resolve(response.statusCode);
        response.destroy();
        client.terminate();
      }),
    );
    assert.equal(status, 403);
  }
});

for (const mode of ["standalone", "managed"]) {
  test(`${mode}: new viewers get current tabs and can reuse completed reads and capture`, async (t) => {
    let now = performance.now();
    t.mock.method(performance, "now", () => now);
    t.mock.timers.enable({ apis: ["setInterval"] });
    const f = await fixture(t, {}, {}, mode === "managed");
    const first = await f.issue();
    await f.agent(first.cdpUrl);
    f.addTarget({
      targetId: "closed",
      type: "page",
      title: "Closed tab",
      url: "https://example.com/closed",
    });
    const a = await f.viewer(first.viewerUrl);
    const initial = await a.wait((message) => message.type === "targets");
    assert.deepEqual(
      initial.targets.map(({ targetId }) => targetId),
      ["page", "closed"],
    );
    await a.wait((message) => message.type === "frame");
    t.mock.timers.tick(500);
    f.removeTarget("closed");
    const second = await f.issue();
    const b = await f.viewer(second.viewerUrl);
    const current = await b.wait((message) => message.type === "targets");
    assert.deepEqual(
      current.targets.map(({ targetId }) => targetId),
      ["page"],
    );
    await b.wait((message) => message.type === "frame");
    assert.equal(
      f.calls.filter((call) => call.method === "Page.startScreencast").length,
      1,
    );

    const targetReads = () =>
      f.calls.filter((call) => call.method === "Target.getTargets").length;
    const previousReads = targetReads();
    f.addTarget({
      targetId: "next",
      type: "page",
      title: "New tab",
      url: "https://example.com/next",
    });
    now += 1000;
    const sawNewTab = (message) =>
      message.type === "targets" &&
      message.targets.some(({ targetId }) => targetId === "next");
    t.mock.timers.tick(500);
    await a.wait(sawNewTab);
    t.mock.timers.tick(500);
    await b.wait(sawNewTab);
    assert.equal(
      targetReads() - previousReads,
      1,
      "both viewers reuse one periodic read",
    );
  });
}

test("selecting a tab validates it against the current targets", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  f.addTarget({
    targetId: "second",
    type: "page",
    title: "Second tab",
    url: "https://example.com/other",
  });
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).type,
    "result",
  );
  await view.wait(
    (message) => message.type === "frame" && message.targetId === "second",
  );
  f.removeTarget("second");
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).error,
    "browser_page_unavailable",
  );
});

test("configured embedding origins are allowed while credentials remain scoped", async (t) => {
  const f = await fixture(t, { viewerOrigins: ["https://app.example"] });
  const response = await fetch(f.origin + "/view", {
    headers: { Origin: "https://app.example" },
  });
  assert.equal(response.status, 200);
  assert.match(
    response.headers.get("content-security-policy"),
    /frame-ancestors 'self' https:\/\/app.example/,
  );
  assert.equal(
    (await fetch(f.origin + "/view", { headers: { Origin: "https://other.example" } }))
      .status,
    403,
  );
});

test("a user request waits for an observation poll instead of failing with browser_view_busy", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const gate = f.blockTargetReads();
  await gate.entered;
  let result;
  const request = view.command("selectTarget", { targetId: "page" }).then((value) => {
    result = value;
  });
  await delay(30);
  gate.release();
  assert.equal(result, undefined, "a poll must not reject a legitimate action");
  await request;
  assert.equal(result.type, "result");
});

test("a stalled tab query cannot delay another viewer's lease renewal", {
  timeout: 10_000,
}, async (t) => {
  let now = performance.now();
  t.mock.method(performance, "now", () => now);
  t.mock.timers.enable({ apis: ["setInterval"] });
  const f = await fixture(t);
  const observerAccess = await f.issue();
  await f.agent(observerAccess.cdpUrl);
  const observer = await f.viewer(observerAccess.viewerUrl);
  await observer.wait((message) => message.type === "frame");

  t.mock.timers.tick(500);
  const controlAccess = await f.issue({ control: true });
  const controller = await f.viewer(controlAccess.viewerUrl);
  await controller.wait((message) => message.type === "frame");
  await f.host({
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  assert.equal((await controller.command("acquire")).result.state, "human");

  const gate = f.blockTargetReads({ firstOnly: true });
  try {
    now += 1000;
    t.mock.timers.tick(500);
    const stalled = await gate.entered;
    t.mock.timers.tick(500);
    const renewed = await controller.command("renew");
    assert.equal(renewed.result.state, "human");
    assert.equal(stalled.readyState, WebSocket.OPEN);
  } finally {
    gate.release();
  }
});

test("private and remote file routes share one transfer admission limit", async (t) => {
  const f = await fixture(t, {}, { resolvePeerUid: async () => 100001 });
  const local = await f.gateway.command(
    { op: "endpoint", executionId: f.executionId },
    true,
  );
  const remote = await f.issue();
  const localBase = local.wsEndpoint.replace(/^ws/, "http");
  const requests = [];
  try {
    for (let i = 0; i < 16; i++) {
      const upload = request(`${localBase}/files/pending-${i}`, {
        method: "PUT",
        headers: { "content-length": "2" },
      });
      upload.on("error", () => {});
      upload.write("x");
      requests.push(upload);
    }
    let status;
    for (let i = 0; i < 100; i++) {
      const response = await fetch(`${localBase}/files/missing`);
      status = response.status;
      await response.arrayBuffer();
      if (status === 429) break;
      await delay(10);
    }
    assert.equal(status, 429);
    assert.equal(
      (await fetch(remote.cdpUrl.replace(/^ws/, "http") + "/files/missing")).status,
      429,
    );
  } finally {
    for (const upload of requests) upload.destroy();
  }
});

test("only one host-authorized primary viewer can resize the execution viewport", async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ resize: true });
  await assert.rejects(f.issue({ resize: true }), /viewport_busy/);
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const state = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const frame = await view.wait((message) => message.type === "frame");
  const fields = {
    targetId: frame.targetId,
    generation: state.generation,
    width: 1440,
    height: 900,
  };
  assert.equal((await view.command("resize", fields)).type, "result");
  assert(
    f.calls.some(
      (call) =>
        call.method === "Emulation.setDeviceMetricsOverride" &&
        call.params.width === 1440 &&
        call.params.height === 900,
    ),
  );
  const before = f.calls.filter(
    (call) => call.method === "Emulation.setDeviceMetricsOverride",
  ).length;
  assert.equal(
    (await view.command("resize", { ...fields, width: 0 })).error,
    "browser_viewport_invalid",
  );
  assert.equal(
    (await view.command("resize", { ...fields, height: 2161 })).error,
    "browser_viewport_invalid",
  );
  assert.equal(
    f.calls.filter((call) => call.method === "Emulation.setDeviceMetricsOverride")
      .length,
    before,
  );
  const secondary = await f.issue();
  const observer = await f.viewer(secondary.viewerUrl);
  await observer.wait((message) => message.type === "frame");
  assert.equal(
    (await observer.command("resize", fields)).error,
    "browser_viewport_denied",
  );
  await f.gateway.command({ op: "access_revoke", executionId: f.executionId }, true);
  await f.issue({ resize: true });
});

const authSpec = {
  targetId: "page",
  origin: "https://example.com",
  fields: [
    { id: "password", label: "Password", type: "password", selector: "#password" },
  ],
};

test("structured authentication waits for the viewer and returns only status after closing its input channel", async (t) => {
  const events = [];
  const f = await fixture(t, {
    automation: {
      async pause() {
        events.push("pause");
      },
      async resume() {
        events.push("resume");
      },
    },
  });
  const access = await f.issue({ control: true });
  const readOnly = await f.issue();
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const spectator = await f.viewer(readOnly.viewerUrl);
  const resultPromise = browserAuthRequest(access.cdpUrl, authSpec);
  const state = await view.wait((message) => message.authentication);
  const prompt = state.authentication;
  assert.deepEqual(prompt.fields, [
    { id: "password", label: "Password", type: "password", required: true },
  ]);
  assert.equal(agent.readyState !== WebSocket.OPEN, true);
  const spectatorState = await spectator.wait((message) => message.control === "human");
  assert.equal(spectatorState.authentication, undefined);
  await assert.rejects(browserAuthRequest(access.cdpUrl, authSpec), /request_busy/);
  assert.equal(
    (
      await view.command("authRespond", {
        requestId: prompt.requestId,
        response: { action: "submit", values: { extra: "rejected" } },
      })
    ).error,
    "browser_auth_response_invalid",
  );
  const secret = "unit-test-secret";
  assert.equal(
    (
      await view.command("authRespond", {
        requestId: prompt.requestId,
        response: { action: "submit", values: { password: secret } },
      })
    ).type,
    "result",
  );
  const result = await resultPromise;
  assert.equal(result.status, "submitted");
  assert.equal(result.controlReleased, true);
  assert.equal(result.resumed, true);
  assert.deepEqual(events, ["pause", "resume"]);
  assert(!JSON.stringify(result).includes(secret));
  assert(!JSON.stringify(view.messages).includes(secret));
  assert.equal(
    (
      await view.command("authRespond", {
        requestId: prompt.requestId,
        response: { action: "submit", values: { password: secret } },
      })
    ).error,
    "browser_auth_request_stale",
  );
});

test("authentication requires trusted stop confirmation and consumes it once", async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  assert.equal(
    (await browserAuthRequest(access.cdpUrl, authSpec)).status,
    "unavailable",
  );
  await f.gateway.command(
    {
      op: "access_confirm_stopped",
      executionId: f.executionId,
      automationStopped: true,
    },
    true,
  );
  const resultPromise = browserAuthRequest(access.cdpUrl, authSpec);
  const { authentication } = await view.wait((message) => message.authentication);
  await view.command("authRespond", {
    requestId: authentication.requestId,
    response: { action: "cancel" },
  });
  assert.equal((await resultPromise).status, "declined");
  assert.equal(
    (await browserAuthRequest(access.cdpUrl, authSpec)).status,
    "unavailable",
  );
});

test("caller cancellation and timeout clear authentication without blocking finish", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const cancel = new AbortController();
  const waiting = browserAuthRequest(access.cdpUrl, authSpec, cancel.signal);
  await view.wait((message) => message.authentication);
  cancel.abort();
  await assert.rejects(waiting);
  await delay(50);
  const timed = await browserAuthRequest(access.cdpUrl, { ...authSpec, timeoutMs: 50 });
  assert.equal(timed.status, "expired");
  assert.equal(timed.controlReleased, true);
  const pending = browserAuthRequest(access.cdpUrl, authSpec).catch(() => null);
  await delay(100);
  await f.gateway.command({ op: "finalize", executionId: f.executionId }, true);
  await pending;
});

test("authentication rechecks origin before filling and releases the scoped fence after navigation", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const waiting = browserAuthRequest(access.cdpUrl, authSpec);
  const { authentication } = await view.wait((message) => message.authentication);
  f.navigate("https://other.example/login");
  await view.command("authRespond", {
    requestId: authentication.requestId,
    response: { action: "submit", values: { password: "never-injected" } },
  });
  const result = await waiting;
  assert.equal(result.status, "origin_changed");
  assert.equal(result.controlReleased, true);
  assert(!JSON.stringify(f.calls).includes("never-injected"));
});

test("rejected WebSocket upgrades do not consume viewer authentication slots", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  for (let index = 0; index < 64; index++) {
    await new Promise((resolve, reject) => {
      const req = request(
        `${f.origin}/view/socket`,
        {
          headers: {
            Connection: "Upgrade",
            Upgrade: "websocket",
            Origin: f.origin,
            "Sec-WebSocket-Version": "13",
          },
        },
        (res) => {
          assert.equal(res.statusCode, 400);
          res.resume();
          res.on("end", resolve);
        },
      );
      req.on("error", reject);
      req.end();
    });
  }
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "state");
});

test("a manual tab switch ends the bound lease pin", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  f.addTarget({
    type: "page",
    targetId: "third",
    title: "Third",
    url: "https://third.example/third",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (
      await view.command("acquire", {
        targetId: "second",
        origin: "https://second.example",
      })
    ).result.targetId,
    "second",
  );
  assert.equal(
    (await view.command("selectTarget", { targetId: "third" })).type,
    "result",
  );
  f.removeTarget("third");
  await view.wait(
    (message) => message.type === "targets" && message.targets.length === 2,
  );
  assert.equal((await view.command("refresh")).type, "result");
  await view.wait((message) => message.type === "frame" && message.targetId === "page");
});

test("an unbound lease still moves to the first available tab", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).type,
    "result",
  );
  assert.equal((await view.command("acquire")).result.targetId, "second");
  f.removeTarget("second");
  await view.wait(
    (message) => message.type === "targets" && message.targets.length === 1,
  );
  assert.equal((await view.command("refresh")).type, "result");
  await view.wait((message) => message.type === "frame" && message.targetId === "page");
});

test("a held lease keeps its tab until the human selects another", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (
      await view.command("acquire", {
        targetId: "second",
        origin: "https://second.example",
      })
    ).result.targetId,
    "second",
  );
  const before = view.messages.length;
  f.removeTarget("second");
  assert.equal(
    (await view.command("refresh")).error,
    "browser_page_unavailable",
    "a closed leased tab fails instead of switching tabs",
  );
  assert.equal(
    view.messages
      .slice(before)
      .some((message) => message.type === "frame" && message.targetId === "page"),
    false,
    "the connection must not switch to another tab on its own",
  );
  assert.equal(
    (await view.command("selectTarget", { targetId: "page" })).type,
    "result",
  );
  await view.wait((message) => message.type === "frame" && message.targetId === "page");
});

test("a bound acquisition that fails validation never pauses host automation", async (t) => {
  let pauses = 0;
  const f = await fixture(t, {
    automation: {
      async pause() {
        pauses++;
      },
      async resume() {},
    },
  });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  f.removeTarget("second");
  const closed = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(closed.error, "browser_page_unavailable");
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://other.example/second",
  });
  const navigated = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(navigated.error, "browser_origin_mismatch");
  const partial = await view.command("acquire", { origin: "https://second.example" });
  assert.equal(partial.error, "browser_takeover_request_invalid");
  assert.equal(pauses, 0, "a rejected binding must not pause the host's automation");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "automation");
  const takeover = await view.command("acquire", {
    targetId: "second",
    origin: "https://other.example",
  });
  assert.equal(takeover.result.targetId, "second");
  assert.equal(pauses, 1, "a valid bound acquisition pauses automation once");
});

test("a bound acquisition that fails after the pause gives automation back", async (t) => {
  let pauses = 0,
    resumes = 0;
  const f = await fixture(t, {
    automation: {
      async pause() {
        pauses++;
        // The verified tab closes while the host stops its automation.
        f.removeTarget("second");
      },
      async resume() {
        resumes++;
      },
    },
  });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const takeover = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(takeover.error, "browser_page_unavailable");
  assert.equal(takeover.resumed, true);
  assert.equal(pauses, 1);
  assert.equal(resumes, 1, "a failed acquisition returns the host's automation");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "automation");
});

test("a failed resume after a rejected acquisition is reported", async (t) => {
  const f = await fixture(t, {
    automation: {
      async pause() {
        // The verified tab closes while the host stops its automation.
        f.removeTarget("second");
      },
      async resume() {
        throw Error("private diagnostic");
      },
    },
  });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const takeover = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(takeover.error, "browser_page_unavailable");
  assert.equal(takeover.resumed, false, "a failed resume is reported separately");
});

test("a host that confirmed its stop learns that nothing was resumed", async (t) => {
  const f = await fixture(t);
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  await f.host({
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  const gate = f.blockBrowserCommand("Runtime.terminateExecution");
  const acquiring = view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  await gate.entered;
  // The verified tab navigates while automation stops.
  f.removeTarget("second");
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://other.example/second",
  });
  gate.release();
  const takeover = await acquiring;
  assert.equal(takeover.error, "browser_origin_mismatch");
  assert.equal(takeover.resumed, false, "a confirmed stop has nothing to resume");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "automation");
});

test("a fenced acquisition keeps the host's automation stopped", async (t) => {
  let pauses = 0,
    resumes = 0;
  const f = await fixture(t, {
    automation: {
      async pause() {
        pauses++;
      },
      async resume() {
        resumes++;
      },
    },
  });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const gate = f.blockBrowserCommand("Runtime.terminateExecution");
  const acquiring = view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  await gate.entered;
  gate.release("reject");
  const takeover = await acquiring;
  assert.equal(takeover.error, "browser_stop_uncertain");
  assert.equal(takeover.resumed, undefined);
  assert.equal(pauses, 1);
  assert.equal(resumes, 0, "a fenced browser stays closed to automation");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "uncertain");
});

test("takeover retains the viewer's selected tab and exposes its control deadline", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://example.com/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).type,
    "result",
  );
  const takeover = await view.command("acquire");
  assert.equal(takeover.result.targetId, "second");
  const state = await view.wait((message) => message.leasedByYou === true);
  assert.equal(state.leaseExpiresAt, takeover.result.expiresAt);
  const closed = once(view.client, "close");
  view.client.close();
  await closed;
  const reconnected = await f.viewer(access.viewerUrl);
  assert.equal(
    (await reconnected.wait((message) => message.type === "state")).leasedByYou,
    true,
  );
  assert.equal(
    (await reconnected.wait((message) => message.interactive)).targetId,
    "second",
  );
});

test("a bound acquisition hands over the verified tab of two", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const verified = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status", targetId: "second" },
  });
  assert.deepEqual(
    { targetId: verified.targetId, origin: verified.origin },
    { targetId: "second", origin: "https://second.example" },
  );
  const takeover = await view.command("acquire", {
    targetId: verified.targetId,
    origin: verified.origin,
  });
  assert.equal(takeover.type, "result");
  assert.equal(takeover.result.targetId, "second");
  assert.equal(takeover.result.origin, "https://second.example");
});

test("a bound acquisition fails when the verified tab closed", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).type,
    "result",
  );
  f.removeTarget("second");
  const takeover = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(takeover.error, "browser_page_unavailable");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "automation", "no tab may hold a human lease");
});

test("a bound acquisition fails when the verified tab changed origin", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/second",
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  f.removeTarget("second");
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://other.example/second",
  });
  const takeover = await view.command("acquire", {
    targetId: "second",
    origin: "https://second.example",
  });
  assert.equal(takeover.error, "browser_origin_mismatch");
  const status = await f.host({
    op: "takeover",
    executionId: f.executionId,
    action: { op: "status" },
  });
  assert.equal(status.state, "automation", "no tab may hold a human lease");
});

test("authentication parses UTF-8 metadata across HTTP chunks", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const spec = {
    ...authSpec,
    fields: [{ ...authSpec.fields[0], label: "密码", selector: "#密码" }],
  };
  const body = Buffer.from(JSON.stringify(spec));
  const split = body.indexOf(Buffer.from("密")) + 1;
  const resultPromise = new Promise((resolve, reject) => {
    const req = request(
      `${access.cdpUrl.replace(/^ws/, "http")}/auth`,
      { method: "POST" },
      (res) => {
        let output = "";
        res.on("data", (chunk) => {
          output += chunk;
        });
        res.on("end", () => resolve(JSON.parse(output)));
      },
    );
    req.on("error", reject);
    req.write(body.subarray(0, split));
    setTimeout(() => req.end(body.subarray(split)), 25);
  });
  const { authentication } = await view.wait((message) => message.authentication);
  await view.command("authRespond", {
    requestId: authentication.requestId,
    response: { action: "cancel" },
  });
  await resultPromise;
  assert.equal(authentication.fields[0].label, "密码");
});

test("authentication cleanup preserves a newer host retention deadline", async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const waiting = browserAuthRequest(access.cdpUrl, authSpec);
  const { authentication } = await view.wait((message) => message.authentication);
  const extended = await f.gateway.command(
    {
      op: "session",
      executionId: f.executionId,
      action: "renew",
      durationMs: 1_200_000,
    },
    true,
  );
  await view.command("authRespond", {
    requestId: authentication.requestId,
    response: { action: "cancel" },
  });
  await waiting;
  assert.equal((await sessionRequest(access.cdpUrl)).expiresAt, extended.expiresAt);
});

test("browser retirement revokes pre-start grants and requires new access for recovery", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  const dormant = await f.issue();
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const agentClosed = once(agent, "close");
  const viewClosed = once(view.client, "close");
  await f.gateway.command(
    { op: "session", executionId: f.executionId, action: "stop" },
    true,
  );
  await Promise.all([agentClosed, viewClosed]);
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  const oldViewer = await f.viewer(dormant.viewerUrl);
  assert.equal((await once(oldViewer.client, "close"))[0], 1008);
  const recovered = await f.issue();
  await f.agent(recovered.cdpUrl);
  assert.equal(f.launches, 2);
});

test("an upstream disconnect cannot use its old CDP grant to start a replacement", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  const agent = await f.agent(access.cdpUrl);
  const closed = once(agent, "close");
  f.disconnectBrowser();
  await closed;
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  assert.equal(f.launches, 1);
  await f.agent((await f.issue()).cdpUrl);
  assert.equal(f.launches, 2);
});

test("a pending host resume blocks another viewer's acquire transition", async (t) => {
  let completeResume, resumeStarted;
  const entered = new Promise((resolve) => {
    resumeStarted = resolve;
  });
  const gate = new Promise((resolve) => {
    completeResume = resolve;
  });
  let pauses = 0;
  const f = await fixture(t, {
    automation: {
      async pause() {
        pauses++;
      },
      async resume() {
        resumeStarted();
        await gate;
      },
    },
  });
  const access = await f.issue({ control: true });
  const secondAccess = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const a = await f.viewer(access.viewerUrl);
  const b = await f.viewer(secondAccess.viewerUrl);
  await a.wait((message) => message.type === "frame");
  await b.wait((message) => message.type === "frame");
  await a.command("acquire");
  const frame = await a.wait(
    (message) => message.type === "frame" && message.interactive,
  );
  const releasing = a.command("release", {
    targetId: frame.targetId,
    frameRevision: frame.frameRevision,
  });
  await entered;
  assert.equal((await b.command("acquire")).error, "browser_control_busy");
  assert.equal(pauses, 1);
  completeResume();
  assert.equal((await releasing).result.resumed, true);
  assert.equal((await b.command("acquire")).result.state, "human");
  assert.equal(pauses, 2);
});

test("authentication cleanup shares the manual takeover transition lock", async (t) => {
  let completeResume, resumeStarted;
  const entered = new Promise((resolve) => {
    resumeStarted = resolve;
  });
  const gate = new Promise((resolve) => {
    completeResume = resolve;
  });
  let pauses = 0;
  const f = await fixture(t, {
    automation: {
      async pause() {
        pauses++;
      },
      async resume() {
        resumeStarted();
        await gate;
      },
    },
  });
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const waiting = browserAuthRequest(access.cdpUrl, authSpec);
  const { authentication } = await view.wait((message) => message.authentication);
  await view.command("authRespond", {
    requestId: authentication.requestId,
    response: { action: "cancel" },
  });
  await entered;
  assert.equal((await view.command("acquire")).error, "browser_control_busy");
  assert.equal(pauses, 1);
  completeResume();
  assert.equal((await waiting).resumed, true);
  assert.equal((await view.command("acquire")).result.state, "human");
  assert.equal(pauses, 2);
});

test("an existing viewer retries after its initial screencast setup fails", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  f.failNextCapture();
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "error");
  await view.wait((message) => message.type === "frame");
  assert.equal(
    f.calls.filter((call) => call.method === "Page.startScreencast").length,
    2,
  );
});

test("pre-start grants also bind when the private UID transport starts the browser", async (t) => {
  const f = await fixture(t, {}, { resolvePeerUid: async () => 100001 });
  const access = await f.issue();
  await f.agent(f.privateEndpoint);
  await f.gateway.command(
    { op: "session", executionId: f.executionId, action: "stop" },
    true,
  );
  await f.agent(f.privateEndpoint);
  assert.equal(f.launches, 2);
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  const oldView = await f.viewer(access.viewerUrl);
  assert.equal((await once(oldView.client, "close"))[0], 1008);
});

test("remote stop returns its terminal response before the revoked connection closes", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const result = await sessionRequest(access.cdpUrl, "stop");
  assert.equal(result.state, "stopped");
  await assert.rejects(sessionRequest(access.cdpUrl));
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  const fresh = await f.issue();
  assert.equal((await sessionRequest(fresh.cdpUrl)).state, "stopped");
});

test("remote startup failure delivers its sanitized WebSocket close frame and revokes the grant", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  f.failNextLaunch(Error("browser_profile_storage_unavailable"));
  const client = f.rawAgent(access.cdpUrl);
  const closed = once(client, "close");
  const [code, reason] = await closed;
  assert.equal(code, 1011);
  assert.equal(reason.toString(), "browser_profile_storage_unavailable");
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  assert.equal(f.launches, 1);
});

test("an admitted slow stop drains while the same grant already rejects new requests", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let notifyClosing;
  const closing = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  f.onBrowserClose(async () => {
    notifyClosing();
    await delay(1200);
  });
  const stopping = sessionRequest(access.cdpUrl, "stop");
  await closing;
  await assert.rejects(sessionRequest(access.cdpUrl));
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  assert.equal((await stopping).state, "stopped");
});

test("pipelined requests cannot truncate an admitted stop response", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  f.onBrowserClose(() => delay(30));
  const socket = connect(Number(new URL(f.origin).port), "127.0.0.1");
  t.after(() => socket.destroy());
  socket.on("error", () => {});
  let output = "";
  socket.on("data", (data) => {
    output += data;
  });
  const closed = once(socket, "close");
  await once(socket, "connect");
  const path = `${new URL(access.cdpUrl).pathname}/session`;
  const body = JSON.stringify({ action: "stop" });
  socket.write(
    `POST ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}GET ${path} HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n`,
  );
  await closed;
  assert.match(output, /HTTP\/1\.1 200/);
  assert.match(output, /"state":"stopped"/);
  await assert.rejects(f.agent(access.cdpUrl), /403/);
});

test("explicit revocation overrides a generation's terminal-response drain", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let started, release;
  const entered = new Promise((resolve) => {
    started = resolve;
  });
  const closing = new Promise((resolve) => {
    release = resolve;
  });
  f.onBrowserClose(async () => {
    started();
    await closing;
  });
  const stopping = sessionRequest(access.cdpUrl, "stop").then(
    () => "unexpected success",
    () => "cancelled",
  );
  await entered;
  await f.gateway.command({ op: "access_revoke", executionId: f.executionId }, true);
  let timer;
  let outcome;
  try {
    outcome = await Promise.race([
      stopping,
      new Promise((resolve) => {
        timer = setTimeout(() => resolve("not cancelled"), 1000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
    release();
  }
  assert.equal(outcome, "cancelled");
});

test("CDP admission rechecks a grant revoked while authorization was awaited", async (t) => {
  const server = createServer();
  const life = new AbortController();
  let launches = 0;
  const entry = { revoked: false, peers: new Set() };
  const proxy = attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions: {
      closing: false,
      ensureStarted() {
        launches++;
      },
    },
    authorize: async () => {
      queueMicrotask(() => life.abort());
      return { entry, signal: life.signal };
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const client = new WebSocket(
    `ws://127.0.0.1:${server.address().port}/execution/${"a".repeat(64)}`,
  );
  client.on("error", () => {});
  t.after(async () => {
    client.terminate();
    proxy.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const status = await new Promise((resolve) =>
    client.once("unexpected-response", (_req, res) => {
      res.resume();
      resolve(res.statusCode);
    }),
  );
  assert.equal(status, 403);
  assert.equal(launches, 0);
});

test("a stop receipt identifies the stopped generation when a replacement is already starting", async (t) => {
  const f = await fixture(t, {}, { resolvePeerUid: async () => 100001 });
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const original = await sessionRequest(access.cdpUrl);
  let notifyClosing, release;
  const entered = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  const closing = new Promise((resolve) => {
    release = resolve;
  });
  f.onBrowserClose(async () => {
    notifyClosing();
    await closing;
  });
  const stopping = sessionRequest(access.cdpUrl, "stop");
  await entered;
  try {
    const replacement = f.rawAgent(f.privateEndpoint);
    await once(replacement, "open");
    release();
    const stopped = await stopping;
    assert.equal(stopped.state, "stopped");
    assert.equal(stopped.generation, original.generation);
  } finally {
    release();
  }
});

test("a fully read stop request closes at its real deadline while cleanup continues", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let notifyClosing, release;
  const entered = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let cleaned = false;
  f.onBrowserClose(async () => {
    notifyClosing();
    await gate;
    cleaned = true;
  });
  const socket = connect(Number(new URL(f.origin).port), "127.0.0.1");
  t.after(() => socket.destroy());
  socket.on("error", () => {});
  let output = "";
  socket.on("data", (data) => {
    output += data;
  });
  const closed = once(socket, "close");
  await once(socket, "connect");
  const body = JSON.stringify({ action: "stop" });
  const started = Date.now();
  socket.write(
    `POST ${new URL(access.cdpUrl).pathname}/session HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
  );
  await entered;
  let timer;
  try {
    const ended = await Promise.race([
      closed.then(() => true),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve(false), 31_500);
      }),
    ]);
    assert.equal(ended, true, "the response must close at the 30-second deadline");
    assert.ok(Date.now() - started >= 29_000, "the actual server deadline must run");
    assert.equal(output, "");
    assert.equal(cleaned, false);
  } finally {
    clearTimeout(timer);
    release();
    socket.destroy();
  }
  const fresh = await f.issue();
  assert.equal((await sessionRequest(fresh.cdpUrl)).state, "stopped");
  assert.equal(cleaned, true);
});

for (const transport of ["CDP", "viewer"]) {
  test(`a pipelined ${transport} upgrade cannot truncate an admitted stop response`, async (t) => {
    const f = await fixture(t);
    const access = await f.issue();
    await f.agent(access.cdpUrl);
    f.onBrowserClose(() => delay(30));
    const socket = connect(Number(new URL(f.origin).port), "127.0.0.1");
    t.after(() => socket.destroy());
    socket.on("error", () => {});
    let output = "";
    socket.on("data", (data) => {
      output += data;
    });
    const closed = once(socket, "close");
    await once(socket, "connect");
    const path = new URL(access.cdpUrl).pathname;
    const upgradePath = transport === "CDP" ? path : "/view/socket";
    const body = JSON.stringify({ action: "stop" });
    socket.write(
      `POST ${path}/session HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}GET ${upgradePath} HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: ${f.origin}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\nSec-WebSocket-Version: 13\r\n\r\n`,
    );
    await closed;
    assert.match(output, /HTTP\/1\.1 200/);
    assert.match(output, /"state":"stopped"/);
    assert.doesNotMatch(output, /101 Switching Protocols/);
    await assert.rejects(f.agent(access.cdpUrl), /403/);
  });
}

test("managed viewers resume the original lease and the host releases it without revoking CDP", {
  timeout: 8000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const host = (op, fields = {}) =>
    f.host({ op, executionId: f.executionId, ...fields });
  await assert.rejects(f.issue({ actorId: "\n" }), /browser_access_request_invalid/);
  const access = await f.issue({ control: true, resize: true, actorId: "handoff-1" });
  f.addTarget({
    type: "page",
    targetId: "second",
    title: "Second",
    url: "https://second.example/login?code=hidden#private",
  });
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("selectTarget", { targetId: "second" })).type,
    "result",
  );
  await host("access_confirm_stopped", { automationStopped: true });
  const agentClosed = once(agent, "close");
  const lease = (await view.command("acquire")).result;
  assert.equal(lease.state, "human");
  await agentClosed;
  const viewClosed = once(view.client, "close");
  view.client.close();
  await viewClosed;
  await f.restartController();
  const sameLink = await f.viewer(access.viewerUrl);
  const sameState = await sameLink.wait((message) => message.type === "state");
  assert.equal(sameState.leasedByYou, true);
  assert.equal(sameState.leaseExpiresAt, lease.expiresAt);
  const sameClosed = once(sameLink.client, "close");
  const overlapping = await f.viewer(access.viewerUrl);
  const overlappingState = await overlapping.wait(
    (message) => message.type === "state",
  );
  assert.equal(overlappingState.leasedByYou, true);
  assert.equal(overlappingState.canResize, true);
  await sameClosed;

  const overlapClosed = once(overlapping.client, "close");
  const replacement = await f.issue({
    control: true,
    resize: true,
    actorId: "handoff-1",
  });
  const reconnected = await f.viewer(replacement.viewerUrl);
  const freshFrame = await reconnected.wait((message) => message.interactive);
  assert.equal(freshFrame.targetId, "second");
  await overlapClosed;
  assert.equal(
    (await reconnected.wait((message) => message.type === "state")).canResize,
    true,
  );
  const status = (targetId) => host("takeover", { action: { op: "status", targetId } });
  assert.equal((await status()).origin, "https://second.example");
  assert.deepEqual(await status("page"), {
    state: "human",
    expiresAt: lease.expiresAt,
    leasedByYou: false,
    targetId: "page",
    origin: "https://example.com",
  });
  await assert.rejects(status("internal"), /browser_page_unavailable/);
  const spectator = await f.viewer(
    (await f.issue({ actorId: "handoff-1" })).viewerUrl,
    { actorId: "handoff-1", control: true },
  );
  assert.equal(
    (await spectator.wait((message) => message.type === "state")).leasedByYou,
    false,
  );
  assert.equal(
    (await reconnected.command("takeover_release")).error,
    "browser_human_operation_invalid",
  );
  assert.equal((await status()).state, "human");
  const closed = [once(reconnected.client, "close"), once(spectator.client, "close")];
  assert.equal((await host("takeover_release")).state, "automation");
  await Promise.all(closed);
  await f.restartController();
  const stale = await f.viewer(replacement.viewerUrl);
  assert.equal((await once(stale.client, "close"))[0], 1008);
  await f.agent(access.cdpUrl);
  const next = await f.viewer(
    (await f.issue({ control: true, actorId: "handoff-1" })).viewerUrl,
  );
  assert.equal(
    (await next.wait((message) => message.type === "state")).leasedByYou,
    false,
  );
});

test("managed viewer issuance completes an interrupted release after controller restart", {
  timeout: 8000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const host = (op, fields = {}) =>
    f.host({ op, executionId: f.executionId, ...fields });
  const original = await f.issue();
  await f.agent(original.cdpUrl);
  await host("takeover_release"); // Rotate the worker viewer token before interrupting the next release.
  const control = await f.issue({ control: true });
  const viewer = await f.viewer(control.viewerUrl);
  await viewer.wait((message) => message.type === "frame");
  await host("access_confirm_stopped", { automationStopped: true });
  assert.equal((await viewer.command("acquire")).result.state, "human");
  const closed = once(viewer.client, "close");
  f.failNextViewerRelease();
  await assert.rejects(host("takeover_release"), /browser_control_disconnected/);
  assert.equal(viewer.client.readyState, WebSocket.OPEN);
  // The previous controller saved the endpoint but omitted the release marker.
  await f.restartController((record) => {
    assert.equal(record.data.viewerReleasePending, true);
    delete record.data.viewerReleasePending;
    delete record.data.viewerReleasePreviousToken;
    delete record.data.viewerReleaseGrants;
    return record;
  });
  await closed;
  const replacementGrant = await f.issue();
  await f.agent(original.cdpUrl);
  const replacement = await f.viewer(replacementGrant.viewerUrl);
  const state = await replacement.wait((message) => message.type === "state", 1000);
  assert.equal(state.control, "automation");
});

test("managed host release preserves access on a worker without the release operation", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  f.useLegacyWorker();
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  const release = { op: "takeover_release", executionId: f.executionId };
  await assert.rejects(f.host(release), /browser_takeover_release_unsupported/);
  assert.equal(view.client.readyState, WebSocket.OPEN);
  await f.restartController();
  const recovered = await f.viewer(access.viewerUrl);
  await recovered.wait((message) => message.type === "state");
  const fresh = await f.viewer((await f.issue()).viewerUrl);
  await fresh.wait((message) => message.type === "state");
});

test("a worker without replacement support keeps the one-connection limit across controller restart", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  f.useLegacyWorker();
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  await f.host({
    op: "session",
    executionId: f.executionId,
    action: "retain",
    durationMs: 15_000,
  });
  for (let restart = 0; restart < 2; restart++) {
    const current = await f.viewer(access.viewerUrl);
    await current.wait((message) => message.type === "state");
    const duplicate = await f.viewer(access.viewerUrl);
    const [code] = await once(duplicate.client, "close", {
      signal: AbortSignal.timeout(700),
    });
    assert.equal(code, 1008);
    assert.equal(current.client.readyState, WebSocket.OPEN);
    if (!restart) await f.restartController();
  }
});

test("the persisted worker viewer reference supports a legacy handshake after host release", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const oldToken = f.workerViewerToken();
  await f.host({ op: "takeover_release", executionId: f.executionId });
  await f.restartController();
  assert.equal(f.workerViewerToken() === oldToken, false);
  const stale = await f.legacyViewer(oldToken);
  const [code] = await once(stale.client, "close");
  assert.equal(code, 1008);
  const legacy = await f.legacyViewer();
  assert.equal(
    (await legacy.wait((message) => message.type === "state", 1000)).control,
    "automation",
  );
  await f.agent(access.cdpUrl);
});

for (const [managed, loseAck, resize] of [
  [false, false],
  [true, false],
  [true, true],
  [false, false, true],
  [true, true, true],
]) {
  const operation = resize ? "resize" : "input";
  test(`host release ${loseAck ? `fails closed when ${operation} acknowledgement is lost` : `waits for accepted viewer ${operation} to settle`} (${managed ? "managed" : "standalone"})`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, managed);
    const access = await f.issue({ control: true, resize: !!resize });
    await f.agent(access.cdpUrl);
    const view = await f.viewer(access.viewerUrl);
    await view.wait((message) => message.type === "frame");
    await f.host({
      op: "access_confirm_stopped",
      executionId: f.executionId,
      automationStopped: true,
    });
    assert.equal((await view.command("acquire")).result.state, "human");
    const { generation, targetId, frameRevision } = await view.wait(
      (message) => message.interactive,
    );
    const input = f.blockBrowserCommand(
      resize ? "Emulation.setDeviceMetricsOverride" : "Input.insertText",
    );
    t.after(input.release);
    const edit = view.command(operation, {
      generation,
      targetId,
      frameRevision,
      ...(resize
        ? { width: 1000, height: 700 }
        : { action: { op: "text", text: "fixture" } }),
    });
    edit.catch(() => {});
    const chrome = await input.entered;
    const release = { op: "takeover_release", executionId: f.executionId };
    try {
      await assert.rejects(f.host(release), /browser_control_busy/);
      if (loseAck) chrome.terminate();
    } finally {
      input.release();
    }
    if (loseAck) {
      assert.equal((await edit).error, "browser_stop_uncertain");
      await assert.rejects(f.host(release), /browser_stop_uncertain/);
    } else {
      assert.equal((await edit).type, "result");
      await f.host(release);
      await f.agent(access.cdpUrl);
    }
  });
}

for (const loseAck of [false, true]) {
  test(`host handback ${loseAck ? "fails closed on an unconfirmed" : "waits for Chrome to confirm the"} viewport reset`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t);
    const access = await f.issue({ control: true, resize: true });
    await f.agent(access.cdpUrl);
    const view = await f.viewer(access.viewerUrl);
    await view.wait((message) => message.type === "frame");
    await f.host({
      op: "access_confirm_stopped",
      executionId: f.executionId,
      automationStopped: true,
    });
    assert.equal((await view.command("acquire")).result.state, "human");
    const { generation, targetId } = await view.wait((message) => message.interactive);
    assert.equal(
      (await view.command("resize", { generation, targetId, width: 1024, height: 768 }))
        .type,
      "result",
    );
    const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
    t.after(clear.release);
    const release = f.host({ op: "takeover_release", executionId: f.executionId });
    release.catch(() => {});
    const chrome = await clear.entered;
    try {
      await assert.rejects(f.agent(access.cdpUrl), /403/);
      if (loseAck) chrome.terminate();
    } finally {
      clear.release();
    }
    if (loseAck) {
      await assert.rejects(release, /browser_stop_uncertain/);
      await assert.rejects(f.agent(access.cdpUrl), /403/);
    } else {
      assert.equal((await release).state, "automation");
      await f.agent(access.cdpUrl);
    }
  });
}

test("revocation clears the last applied viewport after Chrome rejects a pending resize", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ resize: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const { generation } = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const { targetId } = await view.wait((message) => message.type === "frame");
  const fields = { generation, targetId, width: 1024, height: 700 };
  assert.equal((await view.command("resize", fields)).type, "result");
  const pending = f.blockBrowserCommand("Emulation.setDeviceMetricsOverride");
  t.after(pending.release);
  view.client.send(JSON.stringify({ type: "resize", id: 90, ...fields, width: 1100 }));
  await pending.entered;
  await f.host({ op: "access_revoke", executionId: f.executionId });
  pending.release("reject");
  const deadline = AbortSignal.timeout(1000);
  while (
    !f.calls.some((call) => call.method === "Emulation.clearDeviceMetricsOverride")
  )
    await delay(5, undefined, { signal: deadline });
  await f.host({ op: "takeover_release", executionId: f.executionId });
});

for (const loseAck of [false, true]) {
  test(`resize-only viewer disconnect keeps CDP usable when Chrome ${loseAck ? "drops" : "confirms"} the override`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t);
    const access = await f.issue({ resize: true });
    const agent = await f.agent(access.cdpUrl);
    const view = await f.viewer(access.viewerUrl);
    const { generation } = await view.wait(
      (message) => message.type === "state" && message.generation,
    );
    const { targetId } = await view.wait((message) => message.type === "frame");
    const resize = f.blockBrowserCommand("Emulation.setDeviceMetricsOverride");
    t.after(resize.release);
    view.client.send(
      JSON.stringify({
        type: "resize",
        id: 70,
        generation,
        targetId,
        width: 1024,
        height: 768,
      }),
    );
    const chrome = await resize.entered;
    const closed = once(view.client, "close");
    view.client.close();
    await closed;
    const release = { op: "takeover_release", executionId: f.executionId };
    await assert.rejects(f.host(release), /browser_control_busy/);
    if (loseAck) chrome.terminate();
    resize.release();
    const deadline = AbortSignal.timeout(1000);
    for (;;) {
      try {
        await f.host(release);
        break;
      } catch (error) {
        assert.match(error.message, /browser_control_busy/);
        await delay(5, undefined, { signal: deadline });
      }
    }
    const reply = once(agent, "message", { signal: deadline });
    agent.send(JSON.stringify({ id: 2, method: "Browser.getVersion" }));
    assert.equal(JSON.parse(String((await reply)[0])).id, 2);
    await f.agent(access.cdpUrl);
  });
}

test("a separate viewer acquires control only after revoked presentation cleanup settles", {
  timeout: 5000,
}, async (t) => {
  const paused = Promise.withResolvers();
  const f = await fixture(t, {
    automation: {
      async pause() {
        paused.resolve();
      },
      async resume() {},
    },
  });
  const sizing = await f.issue({ resize: true });
  await f.agent(sizing.cdpUrl);
  await f.host({
    op: "session",
    executionId: f.executionId,
    action: "retain",
    durationMs: 15000,
  });
  const view = await f.viewer(sizing.viewerUrl);
  const { generation } = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const { targetId } = await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("resize", { generation, targetId, width: 1000, height: 700 }))
      .type,
    "result",
  );
  const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
  t.after(clear.release);
  await f.host({ op: "access_revoke", executionId: f.executionId });
  const chrome = await clear.entered;
  const observer = await f.issue({ control: true, actorId: "separate-viewer" });
  const control = await f.viewer(observer.viewerUrl);
  await control.wait((message) => message.type === "frame");
  const acquire = control.command("acquire");
  acquire.catch(() => {});
  try {
    await paused.promise;
    await f.agent(observer.cdpUrl);
    assert.equal(
      (
        await f.gateway.command(
          { op: "worker_status", executionId: f.executionId },
          true,
        )
      ).takeover,
      "automation",
    );
    chrome.terminate();
  } finally {
    clear.release();
  }
  assert.equal((await acquire).result.state, "human");
  assert.equal(
    (await f.host({ op: "takeover_release", executionId: f.executionId })).state,
    "automation",
  );
  await f.agent(observer.cdpUrl);
});

test("a managed presentation disconnect during another viewer's acquire cannot fence the execution", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const sizing = await f.issue({ resize: true });
  await f.agent(sizing.cdpUrl);
  const view = await f.viewer(sizing.viewerUrl);
  const { generation } = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const { targetId } = await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("resize", { generation, targetId, width: 1000, height: 700 }))
      .type,
    "result",
  );
  const handoff = await f.issue({ control: true, actorId: "separate-viewer" });
  const control = await f.viewer(handoff.viewerUrl);
  await control.wait((message) => message.type === "frame");
  await f.host({
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  const stop = f.blockBrowserCommand("Page.stopLoading");
  t.after(stop.release);
  const acquire = control.command("acquire");
  acquire.catch(() => {});
  await stop.entered;
  const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
  t.after(clear.release);
  view.client.close();
  const chrome = await clear.entered;
  const closed = once(chrome, "close", { signal: AbortSignal.timeout(1000) });
  chrome.terminate();
  await closed;
  clear.release();
  stop.release();
  const granted = await acquire;
  assert.equal(granted.result?.state, "human", granted.error);
  assert.equal(
    (await f.host({ op: "takeover_release", executionId: f.executionId })).state,
    "automation",
  );
  await f.agent(handoff.cdpUrl);
});

test("a lost resize-only reset leaves automation and replacement sizing usable", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ resize: true });
  const agent = await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const { generation } = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const { targetId } = await view.wait((message) => message.type === "frame");
  const dimensions = { generation, targetId, width: 1024, height: 700 };
  assert.equal((await view.command("resize", dimensions)).type, "result");
  const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
  t.after(clear.release);
  const handback = f.host({ op: "takeover_release", executionId: f.executionId });
  handback.catch(() => {});
  const chrome = await clear.entered;
  chrome.terminate();
  clear.release();
  assert.equal((await handback).state, "automation");
  const reply = once(agent, "message", { signal: AbortSignal.timeout(1000) });
  agent.send(JSON.stringify({ id: 2, method: "Browser.getVersion" }));
  assert.equal(JSON.parse(String((await reply)[0])).id, 2);
  await f.agent(access.cdpUrl);
  const next = await f.viewer((await f.issue({ resize: true })).viewerUrl);
  const state = await next.wait(
    (message) => message.type === "state" && message.generation,
  );
  const frame = await next.wait((message) => message.type === "frame");
  assert.equal(
    (
      await next.command("resize", {
        ...dimensions,
        generation: state.generation,
        targetId: frame.targetId,
        width: 1280,
      })
    ).type,
    "result",
  );
});

test("revocation during viewer input preflight prevents the browser mutation", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t);
  const access = await f.issue({ control: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  await view.wait((message) => message.type === "frame");
  await f.host({
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  assert.equal((await view.command("acquire")).result.state, "human");
  const { generation, targetId, frameRevision } = await view.wait(
    (message) => message.interactive,
  );
  const preflight = f.blockBrowserCommand("Page.getFrameTree");
  const closed = once(view.client, "close");
  view.client.send(
    JSON.stringify({
      type: "input",
      id: 50,
      generation,
      targetId,
      frameRevision,
      action: { op: "text", text: "fixture" },
    }),
  );
  await preflight.entered;
  try {
    await f.host({ op: "access_revoke", executionId: f.executionId });
    await closed;
  } finally {
    preflight.release();
  }
  const deadline = AbortSignal.timeout(1000);
  const release = { op: "takeover_release", executionId: f.executionId };
  for (;;) {
    try {
      await f.host(release);
      break;
    } catch (error) {
      if (error.message !== "browser_control_busy") throw error;
      await delay(10, undefined, { signal: deadline });
    }
  }
  assert.equal(
    f.calls.some((call) => call.method === "Input.insertText"),
    false,
  );
});

test("an unguarded host retry confirms a completed release without preparing again", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const release = { op: "takeover_release", executionId: f.executionId };
  f.loseNextViewerReleaseReply();
  await assert.rejects(f.host(release), /browser_control_disconnected/);
  const completedToken = f.workerViewerToken();
  f.loseNextViewerPrepareReply();
  assert.deepEqual(await f.host(release), { state: "automation", revoked: true });
  assert.equal(f.workerViewerToken(), completedToken);
  await f.agent(access.cdpUrl);
});

for (const [rollback, lostPrepare] of [
  [false, "after"],
  [true, "after"],
  [true, "before"],
]) {
  test(`an interrupted release ${lostPrepare} worker preparation fences the viewer after ${rollback ? "rollback and re-upgrade" : "controller restart"}`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, true);
    const access = await f.issue({ control: true });
    await f.agent(access.cdpUrl);
    await f.host({
      op: "session",
      executionId: f.executionId,
      action: "retain",
      durationMs: 15_000,
    });
    const connected = await f.viewer(access.viewerUrl);
    await connected.wait((message) => message.type === "state");
    const release = { op: "takeover_release", executionId: f.executionId };
    f.loseNextViewerPrepareReply(lostPrepare);
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    assert.equal((await connected.command("refresh")).error, "browser_control_busy");
    const modern = await f.legacyViewer(f.workerViewerToken(), {
      viewerId: "a".repeat(64),
      control: true,
    });
    assert.equal(
      (
        await once(modern.client, "close", {
          signal: AbortSignal.timeout(1000),
        })
      )[0],
      1008,
    );
    const rollbackToken = randomBytes(32).toString("hex");
    await f.restartController(
      rollback
        ? (record) => {
            const [grant] = record.data.viewerReleaseGrants;
            record.data.grants.push({ ...grant, token: rollbackToken });
            delete record.data.viewerReleaseGrants;
            delete record.data.viewerReleasePending;
            delete record.data.viewerReleasePreparing;
            delete record.data.viewerReleasePreviousToken;
            return record;
          }
        : undefined,
    );
    const blocked = await f.viewer(
      rollback ? `${f.origin}/view#${rollbackToken}` : access.viewerUrl,
    );
    assert.equal(
      (await once(blocked.client, "close", { signal: AbortSignal.timeout(1000) }))[0],
      1008,
    );
    await f.agent(access.cdpUrl);
    assert.deepEqual(await f.host(release), { state: "automation", revoked: true });
    const fresh = await f.viewer((await f.issue()).viewerUrl);
    await fresh.wait((message) => message.type === "state");
  });
}

test("a base journal retaining the active reference recovers the worker's prepared handback", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, {}, {}, true);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  await f.host({
    op: "session",
    executionId: f.executionId,
    action: "retain",
    durationMs: 15_000,
  });
  const current = f.workerViewerToken();
  const release = { op: "takeover_release", executionId: f.executionId };
  f.failNextViewerRelease();
  await assert.rejects(f.host(release), /browser_control_disconnected/);
  const prepared = f.workerViewerToken();
  await f.restartController((record) => {
    record.data.endpoint.viewerToken = current;
    delete record.data.viewerReleasePreviousToken;
    delete record.data.viewerReleaseGrants;
    delete record.data.viewerReleasePending;
    return record;
  });
  assert.deepEqual(await f.host(release), { state: "automation", revoked: true });
  assert.equal(f.workerViewerToken(), prepared);
  const fresh = await f.viewer((await f.issue()).viewerUrl);
  await fresh.wait((message) => message.type === "state");
  await f.agent(access.cdpUrl);
});

for (const delivery of ["before", "after", "release"]) {
  test(`legacy viewer admission preserves takeover across interrupted ${delivery === "release" ? "release delivery" : `prepare (${delivery} delivery)`}`, {
    timeout: 6000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, true);
    const access = await f.issue({ control: true });
    await f.agent(access.cdpUrl);
    const original = f.workerViewerToken();
    const active = await f.viewer(access.viewerUrl);
    await active.wait((m) => m.type === "state");
    await f.host({
      op: "access_confirm_stopped",
      executionId: f.executionId,
      automationStopped: true,
    });
    assert.equal((await active.command("acquire")).result.state, "human");
    if (delivery === "release") f.failNextViewerRelease();
    else f.loseNextViewerPrepareReply(delivery);
    const release = { op: "takeover_release", executionId: f.executionId };
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    const marker = f.workerViewerToken();
    const previousMarker = createHmac("sha256", original)
      .update("viewer-release-intent")
      .digest("hex");
    for (const [token, control] of [
      [previousMarker, true],
      [marker, false],
      [marker, true],
    ]) {
      const rollback = await f.legacyViewer(token, { control });
      assert.equal(
        (
          await once(rollback.client, "close", { signal: AbortSignal.timeout(1000) })
        )[0],
        1008,
      );
    }
    assert.equal(active.client.readyState, WebSocket.OPEN);
    assert.equal(
      (await f.host({ op: "worker_status", executionId: f.executionId })).takeover,
      "human",
    );
    const closed = once(active.client, "close");
    await f.host(release);
    await closed;
    const stale = await f.legacyViewer(original);
    assert.equal((await once(stale.client, "close"))[0], 1008);
    const fresh = await f.viewer((await f.issue()).viewerUrl);
    await fresh.wait((m) => m.control === "automation");
    await f.agent(access.cdpUrl);
  });
}

test("authentication arriving during viewport cleanup cannot turn handback into a busy rejection", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t, { automation: { async pause() {}, async resume() {} } });
  const access = await f.issue({ resize: true });
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const { generation } = await view.wait(
    (message) => message.type === "state" && message.generation,
  );
  const { targetId } = await view.wait((message) => message.type === "frame");
  assert.equal(
    (await view.command("resize", { generation, targetId, width: 1024, height: 768 }))
      .type,
    "result",
  );
  const clear = f.blockBrowserCommand("Emulation.clearDeviceMetricsOverride");
  t.after(clear.release);
  const release = f.host({ op: "takeover_release", executionId: f.executionId });
  release.catch(() => {});
  await clear.entered;
  const closed = once(view.client, "close");
  try {
    const auth = await browserAuthRequest(
      access.cdpUrl,
      authSpec,
      AbortSignal.timeout(1500),
    );
    assert.equal(auth.status, "unavailable");
    assert.equal(auth.controlReleased, false);
  } finally {
    clear.release();
  }
  assert.equal((await release).state, "automation");
  await closed;
  await f.agent(access.cdpUrl);
});

for (const managed of [false, true]) {
  test(`host release during scoped authentication preserves the ${managed ? "managed" : "standalone"} viewer`, {
    timeout: 8000,
  }, async (t) => {
    const f = await fixture(
      t,
      {
        automation: { async pause() {}, async resume() {} },
      },
      {},
      managed,
    );
    const access = await f.issue({ control: true });
    await f.agent(access.cdpUrl);
    const view = await f.viewer(access.viewerUrl);
    const authentication = browserAuthRequest(access.cdpUrl, authSpec);
    const { authentication: prompt } = await view.wait(
      (message) => message.authentication,
    );
    const release = { op: "takeover_release", executionId: f.executionId };
    await assert.rejects(f.host(release), /browser_control_busy/);
    if (managed) {
      await assert.rejects(
        f.host({ ...release, op: "takeover_prepare_release" }),
        /browser_host_operation_invalid/,
      );
      f.failNextViewerRelease();
      await assert.rejects(f.host(release), /browser_control_disconnected/);
      for (const response of [
        { action: "submit", values: { password: "fixture-password" } },
        { action: "cancel" },
      ]) {
        const result = await view.command("authRespond", {
          requestId: prompt.requestId,
          response,
        });
        assert.equal(result.error, "browser_control_busy");
      }
      await assert.rejects(f.host(release), /browser_control_busy/);
    }
    assert.equal(
      (
        await view.command("authRespond", {
          requestId: prompt.requestId,
          response: { action: "cancel" },
        })
      ).type,
      "result",
    );
    assert.equal((await authentication).status, "declined");
    const closed = once(view.client, "close");
    await f.host({ op: "takeover_release", executionId: f.executionId });
    await closed;
    await f.agent(access.cdpUrl);
  });
}

test("standalone same-actor reconnection transfers viewport control to a fresh link", {
  timeout: 5000,
}, async (t) => {
  const f = await fixture(t);
  const options = { control: true, resize: true, actorId: "resize-handoff" };
  const initial = await f.issue(options);
  await f.agent(initial.cdpUrl);
  const current = await f.viewer(initial.viewerUrl);
  await current.wait((message) => message.type === "frame");
  await f.host({
    op: "access_confirm_stopped",
    executionId: f.executionId,
    automationStopped: true,
  });
  assert.equal((await current.command("acquire")).result.state, "human");
  await assert.rejects(
    f.issue({ ...options, actorId: "another-handoff" }),
    /viewport_busy/,
  );
  const currentClosed = once(current.client, "close");
  const replacement = await f.viewer((await f.issue(options)).viewerUrl);
  const state = await replacement.wait((message) => message.type === "state");
  assert.equal(state.leasedByYou, true);
  assert.equal(state.canResize, true);
  await currentClosed;
  const frame = await replacement.wait((message) => message.interactive === true);
  assert.equal(
    (
      await replacement.command("resize", {
        generation: frame.generation,
        targetId: frame.targetId,
        width: 1440,
        height: 900,
      })
    ).type,
    "result",
  );
});

for (const rollback of [false, true]) {
  test(`a rejected release with a lost reply restores recorded grants after ${rollback ? "rollback and re-upgrade" : "restart"}`, {
    timeout: 8000,
  }, async (t) => {
    const f = await fixture(
      t,
      { automation: { async pause() {}, async resume() {} } },
      {},
      true,
    );
    const access = await f.issue({ control: true });
    await f.agent(access.cdpUrl);
    await f.host({
      op: "session",
      executionId: f.executionId,
      action: "retain",
      durationMs: 15_000,
    });
    const view = await f.viewer(access.viewerUrl);
    const authentication = browserAuthRequest(access.cdpUrl, {
      ...authSpec,
      timeoutMs: 3000,
    });
    const { authentication: prompt } = await view.wait(
      (message) => message.authentication,
    );
    const originalToken = f.workerViewerToken();
    const release = { op: "takeover_release", executionId: f.executionId };
    f.loseNextViewerPrepareReply("before");
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    const intent = f.workerViewerToken();
    f.failNextViewerRelease();
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    const rejectedToken = f.workerViewerToken();
    assert.equal(rejectedToken === originalToken, false);
    const busyLegacy = await f.legacyViewer(rejectedToken);
    const [busyCode] = await once(busyLegacy.client, "close", {
      signal: AbortSignal.timeout(1000),
    });
    assert.equal(busyCode, 1008);
    f.loseNextViewerReleaseReply();
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    await assert.rejects(
      f.host({
        op: "worker_status",
        executionId: f.executionId,
        releaseViewerToken: rejectedToken,
      }),
      /browser_host_operation_invalid/,
    );
    const blocked = await view.command("authRespond", {
      requestId: prompt.requestId,
      response: { action: "cancel" },
    });
    assert.equal(blocked.error, "browser_control_busy");
    assert.equal((await authentication).status, "expired");
    const stale = await f.legacyViewer(rejectedToken, { viewerId: "a".repeat(64) });
    const [code] = await once(stale.client, "close", {
      signal: AbortSignal.timeout(1000),
    });
    assert.equal(code, 1008);
    const legacy = await f.legacyViewer(rejectedToken);
    await legacy.wait((message) => message.type === "state");
    const fromIntent = await f.legacyViewer(intent, { control: true });
    await fromIntent.wait((message) => message.type === "state");
    assert.equal(legacy.client.readyState, WebSocket.OPEN);
    const modern = await f.legacyViewer(intent, { viewerId: "b".repeat(64) });
    assert.equal(
      (await once(modern.client, "close", { signal: AbortSignal.timeout(1000) }))[0],
      1008,
    );
    const canonical = await f.legacyViewer(originalToken);
    await canonical.wait((message) => message.type === "state");
    assert.equal(view.client.readyState, WebSocket.OPEN);
    const olderToken = randomBytes(32).toString("hex");
    await f.restartController(
      rollback
        ? (record) => {
            // The older controller writes fresh grants and drops the release-specific fields.
            const [grant] = record.data.viewerReleaseGrants;
            record.data.endpoint.viewerToken = intent;
            record.data.grants.push({ ...grant, token: olderToken });
            delete record.data.viewerReleaseGrants;
            delete record.data.viewerReleasePreviousToken;
            delete record.data.viewerReleasePending;
            return record;
          }
        : undefined,
    );
    if (!rollback) await assert.rejects(f.issue(), /browser_control_busy/);
    assert.equal(f.workerViewerToken(), originalToken);
    if (rollback) {
      const discarded = await f.viewer(access.viewerUrl);
      assert.equal(
        (
          await once(discarded.client, "close", { signal: AbortSignal.timeout(1000) })
        )[0],
        1008,
      );
    }
    const restored = await f.viewer(
      rollback ? `${f.origin}/view#${olderToken}` : access.viewerUrl,
    );
    await restored.wait((message) => message.type === "state");
    const reissued = await f.viewer((await f.issue()).viewerUrl);
    await reissued.wait((message) => message.type === "state");
    f.loseNextViewerPrepareReply("before");
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    const freshIntent = f.workerViewerToken();
    assert.notEqual(freshIntent, intent);
    const undecided = await f.legacyViewer(freshIntent);
    assert.equal((await once(undecided.client, "close"))[0], 1008);
    assert.equal(legacy.client.readyState, WebSocket.OPEN);
    const legacyClosed = once(legacy.client, "close");
    await f.host(release);
    await legacyClosed;
    const retiredIntent = await f.legacyViewer(intent);
    assert.equal((await once(retiredIntent.client, "close"))[0], 1008);
    const retired = await f.legacyViewer(rejectedToken);
    assert.equal(
      (await once(retired.client, "close", { signal: AbortSignal.timeout(1000) }))[0],
      1008,
    );
  });
}

for (const busy of [true, false]) {
  test(`re-upgrade reconciles rollback-era viewer grants when an undecided release ${busy ? "is rejected" : "succeeds"}`, {
    timeout: 8000,
  }, async (t) => {
    const f = await fixture(
      t,
      { automation: { async pause() {}, async resume() {} } },
      {},
      true,
    );
    const access = await f.issue({ control: true });
    await f.agent(access.cdpUrl);
    await f.host({
      op: "session",
      executionId: f.executionId,
      action: "retain",
      durationMs: 15_000,
    });
    const originalToken = f.workerViewerToken();
    const release = { op: "takeover_release", executionId: f.executionId };
    const rollbackToken = randomBytes(32).toString("hex");
    const viewerUrl = `${f.origin}/view#${rollbackToken}`;
    let authentication, prompt;
    if (busy) {
      // The worker-side caller remains connected when the controllers are restarted.
      const workerViewer = await f.legacyViewer(originalToken, { control: true });
      authentication = browserAuthRequest(f.workerCdpUrl(), authSpec);
      ({ authentication: prompt } = await workerViewer.wait(
        (message) => message.authentication,
      ));
    }

    f.failNextViewerRelease();
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    await f.restartController((record) => {
      const [grant] = record.data.viewerReleaseGrants;
      record.data.grants.push({ ...grant, token: rollbackToken });
      delete record.data.viewerReleaseGrants;
      delete record.data.viewerReleasePreviousToken;
      delete record.data.viewerReleasePending;
      return record;
    });
    const assertBlocked = async () => {
      const viewer = await f.viewer(viewerUrl);
      const [code] = await once(viewer.client, "close", {
        signal: AbortSignal.timeout(1000),
      });
      assert.equal(code, 1008);
    };
    await assertBlocked();
    f.failNextViewerRelease();
    await assert.rejects(f.host(release), /browser_control_disconnected/);
    await f.restartController();
    await assertBlocked();

    if (busy) {
      await assert.rejects(f.issue(), /browser_control_busy/);
      const restored = await f.viewer(viewerUrl);
      await restored.wait(
        (message) => message.authentication?.requestId === prompt.requestId,
      );
      await restored.command("authRespond", {
        requestId: prompt.requestId,
        response: { action: "cancel" },
      });
      assert.equal((await authentication).status, "declined");
    } else {
      assert.deepEqual(await f.host(release), { state: "automation", revoked: true });
      await assertBlocked();
    }
    await f.agent(access.cdpUrl);
  });
}

for (const managed of [false, true]) {
  test(`a guarded release retry leaves newer ${managed ? "managed" : "standalone"} viewer grants intact`, {
    timeout: 8000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, managed);
    const original = await f.issue({ control: true });
    assert.equal(typeof original.viewerRevision, "string");
    const release = {
      op: "takeover_release_if_current",
      executionId: f.executionId,
      expectedViewerRevision: original.viewerRevision,
    };
    await f.agent(original.cdpUrl);
    await f.host({
      op: "session",
      executionId: f.executionId,
      action: "retain",
      durationMs: 15_000,
    });
    const oldViewer = await f.viewer(original.viewerUrl);
    await oldViewer.wait((message) => message.type === "state");
    const oldViewerClosed = once(oldViewer.client, "close");
    if (managed) {
      f.loseNextViewerReleaseReply();
      await assert.rejects(f.host(release), /browser_control_disconnected/);
    } else {
      await f.host(release);
    }
    await oldViewerClosed;
    const replacement = await f.issue({ control: true });
    if (managed) await f.restartController();
    const agent = await f.agent(original.cdpUrl);
    const view = await f.viewer(replacement.viewerUrl);
    await view.wait((message) => message.type === "frame");
    await f.host({
      op: "access_confirm_stopped",
      executionId: f.executionId,
      automationStopped: true,
    });
    const agentClosed = once(agent, "close");
    assert.equal((await view.command("acquire")).result.state, "human");
    await agentClosed;
    await assert.rejects(f.host(release), /browser_viewer_revision_changed/);
    assert.equal((await view.command("refresh")).type, "result");
    const closed = once(view.client, "close");
    await f.host({ ...release, expectedViewerRevision: replacement.viewerRevision });
    await closed;
    await f.agent(original.cdpUrl);
  });
}
