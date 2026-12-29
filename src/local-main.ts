import { randomBytes } from "node:crypto";
import { createRequire } from "node:module";
import { release } from "node:os";
import { createGateway } from "./gateway.js";
import { resolveBrowserEngine, resolveBrowserLaunchMode } from "./launch-mode.js";
import { createBrowserLauncher } from "./launcher.js";
import {
  DISPLAY_STARTUP_ERRORS,
  EXTENSION_STARTUP_ERRORS,
} from "./lifecycle-errors.js";
import { createBrowserLimiter } from "./limiter.js";
import { type ControlPeer, createNetworkHostControl } from "./network-control.js";
import {
  installBrowserNetworkPolicy,
  installWorkerNetworkPolicy,
  storageDestinations,
} from "./network-policy.js";
import { BROWSER_PRIVACY_ARGS } from "./privacy.js";
import { verifyExecutionRenderer, verifyTarget } from "./probe.js";
import { exitWorkerWithFailure, logWorkerLifecycle } from "./worker-lifecycle.js";
import { createWorkerFence } from "./worker-protocol.js";
import { createWorkerStorage } from "./worker-storage.js";

const workerExecutionId =
  process.argv[2] === "worker" ? process.env.BROWSER_EXECUTION_ID : undefined;
const engine = resolveBrowserEngine(process.env.BROWSER_ENGINE);
const launchMode = resolveBrowserLaunchMode(
  process.env.BROWSER_LAUNCH_MODE,
  workerExecutionId ? "headed" : "headless",
);
const probeAtStartup = !workerExecutionId;
if (process.env.PORT !== "3001") throw Error("browser_internal_port_invalid");
if (process.getuid() !== 0) throw Error("browser_provider_identity_required");
const resolveStarted = performance.now();
const storage = workerExecutionId ? await storageDestinations() : [];
const policyStarted = performance.now();
if (workerExecutionId) installWorkerNetworkPolicy(undefined, undefined, storage);
else installBrowserNetworkPolicy();
const policyFinished = performance.now();
const [major, minor] = release().split(".").map(Number);
if (major < 4 || (major === 4 && minor < 8)) throw Error("browser_kernel_unsupported");
// Set before loading Browserless: the secret never enters execution environments.
process.env.TOKEN = randomBytes(32).toString("hex");
const importStarted = performance.now();
const {
  Browserless,
  BrowserManager,
  Config,
  FileSystem,
  Hooks,
  Limiter,
  Metrics,
  Monitoring,
  WebHooks,
} = await import(process.env.APP_DIR + "/build/exports.js");
const importFinished = performance.now();
const require = createRequire(import.meta.url);
const WebSocket = require("ws"),
  WebSocketServer = WebSocket.WebSocketServer;
const config = new Config(),
  fileSystem = new FileSystem(config);
const base = `http://127.0.0.1:${process.env.PORT}`;
const { hooks, browserManager, launch } = createBrowserLauncher({
  BrowserManager,
  Hooks,
  config,
  fileSystem,
  WebSocket,
  base,
  token: process.env.TOKEN,
  privacyArgs: BROWSER_PRIVACY_ARGS,
  workerExecutionId,
  launchMode,
  engine,
  verifyRenderer: probeAtStartup ? undefined : verifyExecutionRenderer,
  extensionsDir: process.env.BROWSER_EXTENSIONS_DIR,
});
const metrics = new Metrics(),
  monitoring = new Monitoring(config),
  webhooks = new WebHooks(config);
const limiter = createBrowserLimiter(
  Limiter,
  config,
  metrics,
  monitoring,
  webhooks,
  hooks,
);
const backend = new Browserless({
  config,
  fileSystem,
  hooks,
  browserManager,
  limiter,
  metrics,
  monitoring,
  webhooks,
});
await backend.start();
const browserlessFinished = performance.now();
const healthUrl = new URL("/active", base);
healthUrl.searchParams.set("token", process.env.TOKEN);
let verified = false;
let controllerPeer: ControlPeer;
let controllerAutomation = false;
const gatewayStarted = performance.now();
const gateway = await createGateway({
  workerExecutionId,
  launchMode,
  WebSocket,
  WebSocketServer,
  socketPath: process.env.BROWSER_CONTROL_SOCKET ?? "/run/browser-sandbox/control.sock",
  healthy: async () =>
    verified && (await fetch(healthUrl, { signal: AbortSignal.timeout(2000) })).ok,
  launch,
  maxBrowsers: Number(process.env.CONCURRENT ?? 2),
  maxSessionMs: Number(process.env.TIMEOUT ?? 1800000),
  startupTimeoutMs: Number(process.env.BROWSER_STARTUP_TIMEOUT ?? 45000),
  access: workerExecutionId
    ? {
        port: 8081,
        host: "0.0.0.0",
        publicOrigin: process.env.BROWSER_WORKER_ORIGIN,
        automation: {
          available: () => controllerAutomation,
          pause: async (executionId, signal) => {
            await controllerPeer.callback("pause", { executionId }, signal);
          },
          resume: async (executionId, signal) => {
            await controllerPeer.callback("resume", { executionId }, signal);
          },
        },
      }
    : process.env.BROWSER_ACCESS_PORT
      ? {
          port: Number(process.env.BROWSER_ACCESS_PORT),
          host: process.env.BROWSER_ACCESS_HOST ?? "127.0.0.1",
          publicOrigin: process.env.BROWSER_ACCESS_ORIGIN,
          viewerOrigins: process.env.BROWSER_VIEWER_ORIGINS?.split(",")
            .map((value) => value.trim())
            .filter(Boolean),
        }
      : undefined,
});
const gatewayFinished = performance.now();
if (probeAtStartup) {
  const probeStarted = performance.now();
  try {
    const timing = await verifyTarget(gateway, WebSocket);
    if (workerExecutionId)
      logWorkerLifecycle("worker_probe_succeeded", {
        durationMs: performance.now() - probeStarted,
        ...timing,
      });
  } catch (error) {
    if (workerExecutionId) {
      const code =
        error instanceof Error &&
        (EXTENSION_STARTUP_ERRORS.has(error.message) ||
          DISPLAY_STARTUP_ERRORS.has(error.message) ||
          [
            "browser_probe_failed",
            "browser_probe_disconnected",
            "browser_probe_timeout",
            "browser_renderer_probe_failed",
          ].includes(error.message))
          ? error.message
          : "browser_sandbox_probe_failed";
      logWorkerLifecycle(
        "worker_probe_failed",
        {
          code,
          durationMs: performance.now() - probeStarted,
        },
        true,
      );
    } else {
      console.error(
        "Browser startup probe failed:",
        String(error.message).replace(/[a-f0-9]{32,}/g, "[redacted]"),
      );
    }
    try {
      await gateway.stop();
    } finally {
      await backend.stop();
    }
    throw Error("browser_sandbox_probe_failed");
  }
}
const workerStorage = createWorkerStorage(
  process.env.BROWSER_CONTROL_SOCKET ?? "/run/browser-sandbox/control.sock",
);
const networkControl = workerExecutionId
  ? createNetworkHostControl({
      server: gateway.workerServer,
      dispatch: createWorkerFence(
        async (request, peer, signal) => {
          if (!controllerPeer || controllerPeer.signal.aborted || request.automation)
            controllerPeer = peer;
          if (request.op === "register" || request.automation !== undefined)
            controllerAutomation = request.automation === true;
          const storageResult = await workerStorage(request, peer, signal);
          if (storageResult) return storageResult;
          return gateway.workerCommand(request, signal);
        },
        workerExecutionId,
        process.env.BROWSER_OWNER_UID,
      ),
    })
  : undefined;
verified = true;
export const workerStartupTimings = {
  launchMode,
  storageEgressResolutionMs: policyStarted - resolveStarted,
  networkPolicyInstallMs: policyFinished - policyStarted,
  browserlessImportMs: importFinished - importStarted,
  browserlessStartMs: browserlessFinished - importFinished,
  gatewayStartMs: gatewayFinished - gatewayStarted,
};
for (const signal of ["SIGINT", "SIGTERM"])
  process.once(signal, async () => {
    try {
      networkControl?.close();
      await gateway.stop();
      await backend.stop();
      process.exit(0);
    } catch {
      if (workerExecutionId) await exitWorkerWithFailure("worker_shutdown_failed");
      process.exit(1);
    }
  });
