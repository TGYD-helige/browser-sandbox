import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket, { WebSocketServer } from "ws";
import { createController } from "../dist/controller.js";
import { createGateway } from "../dist/gateway.js";
import { hostRequest } from "../dist/host-client.js";
import { createControllerRuntime } from "../dist/network-control.js";

async function fixture(t, access = {}, gatewayOptions = {}, managed = false) {
  const executionId = randomUUID();
  const root = await mkdtemp(join(tmpdir(), "browser-view-"));
  let upstream, gateway, controller, runtime;
  const clients = [];
  t.after(async () => {
    for (const client of clients) client.terminate();
    runtime?.close();
    try {
      await controller?.stop();
    } finally {
      try {
        await gateway?.stop();
      } finally {
        try {
          if (upstream) {
            for (const client of upstream.clients) client.terminate();
            await new Promise((resolve) => upstream.close(resolve));
          }
        } finally {
          await rm(root, { recursive: true, force: true });
        }
      }
    }
  });
  let prepares = 0;
  let worker, releaseError, lostPrepareReply, lostReleaseReply, legacyWorker;
  upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  const calls = [];
  const extraTargets = [];
  let blockedTargetRead;
  let blockedCommand;
  let captureFailures = 0;
  let launchError;
  let closeBrowser = async () => {};
  let launches = 0,
    finalizeRequests = 0,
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
      if (
        request.method === blockedCommand?.method &&
        (!blockedCommand.targetId ||
          request.params?.targetId === blockedCommand.targetId)
      ) {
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
  gateway = await createGateway({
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
                if (request.op === "finalize") finalizeRequests++;
                if (request.op === "takeover_prepare_release") prepares++;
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
                if (
                  legacyWorker &&
                  ["register", "worker_status"].includes(request.op)
                ) {
                  delete result.viewerReplacementSupported;
                  delete result.controlPending;
                }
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
    viewerPrepares: () => prepares,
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
    blockBrowserCommand(method, targetId) {
      const entered = Promise.withResolvers();
      const gate = Promise.withResolvers();
      blockedCommand = { method, targetId, entered, gate };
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
    get finalizeRequests() {
      return finalizeRequests;
    },
    async reconcileIdle() {
      controller.bindings.get(executionId).lastActivityAt = 0;
      await controller.reconcile();
    },
    navigate(next) {
      url = next;
      generation += "-next";
    },
  };
}

const authSpec = {
  targetId: "page",
  origin: "https://example.com",
  fields: [
    { id: "password", label: "Password", type: "password", selector: "#password" },
  ],
};

export { authSpec, fixture };
