import { channel } from "node:diagnostics_channel";
import { chmod, mkdir } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { type AccessOptions, createAccessServer } from "./access-server.js";
import { createAuthRequests } from "./auth-requests.js";
import { createAutomationControl } from "./automation-control.js";
import { attachCdpProxy } from "./cdp-proxy.js";
import { createExecutions } from "./executions.js";
import { createHostControl } from "./host-control.js";
import { createHttpHandler } from "./http-routes.js";
import type { BrowserLaunchMode } from "./launch-mode.js";
import { WORKER_UID } from "./managed-backend.js";
import { peerUid } from "./peer-identity.js";

/** Host lifecycle and execution-scoped transports over a private Linux network. */
export async function createGateway({
  WebSocket,
  WebSocketServer,
  launch,
  healthy,
  socketPath,
  port = 9222,
  dataRoot = "/browser-data",
  maxBrowsers = 2,
  resolvePeerUid = peerUid,
  profileStore = undefined,
  profileArchive = undefined,
  controlTimeoutMs = 30000,
  profileFinalizeTimeoutMs = 180000,
  startupTimeoutMs = 45000,
  maxSessionMs = 1800000,
  access = undefined as AccessOptions | undefined,
  authenticatedWorker = false,
  workerExecutionId = undefined as string | undefined,
  launchMode = undefined as BrowserLaunchMode | undefined,
}) {
  const server = createServer();
  let preparation: Record<string, unknown>;
  const timing = channel("browser-sandbox.preparation");
  const prepared = (message: any) => {
    if (message.executionId === workerExecutionId) preparation = { ...message };
  };
  if (workerExecutionId) timing.subscribe(prepared);
  let remote: Awaited<ReturnType<typeof createAccessServer>>;
  let executions: Awaited<ReturnType<typeof createExecutions>>;
  const automationControl = createAutomationControl(access?.automation, (entry) =>
    executions.disconnected(entry),
  );
  executions = await createExecutions({
    launch,
    workerExecutionId,
    launchMode,
    dataRoot,
    maxBrowsers,
    getPort: () => (server.address() as AddressInfo).port,
    profileStore,
    profileArchive,
    startupTimeoutMs,
    maxSessionMs,
    controlPending: automationControl.isTransitioning,
    onBrowserStarting: (entry) => remote?.browserStarting(entry),
  });
  const fileTransfers = { active: 0 };
  const authentication = createAuthRequests(
    executions,
    automationControl,
    access?.allowInsecureAuthLoopback,
  );
  server.on(
    "request",
    createHttpHandler({
      executions,
      resolvePeerUid,
      healthy,
      fileTransfers,
      authentication,
    }),
  );
  const ws = attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions,
    resolvePeerUid,
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", resolve);
  });
  await mkdir(join(socketPath, ".."), { recursive: true, mode: 0o700 });
  await chmod(join(socketPath, ".."), 0o755);
  try {
    remote = access
      ? await createAccessServer({
          executions,
          WebSocket,
          WebSocketServer,
          options: { ...access, workerExecutionId },
          fileTransfers,
          authentication,
          automationControl,
          healthy,
        })
      : undefined;
  } catch (error) {
    ws.close();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await executions.stop();
    throw error;
  }
  const accessOperation = (op: string) =>
    op.startsWith("access_") ||
    [
      "takeover_prepare_release",
      "takeover_release",
      "takeover_release_if_current",
    ].includes(op);
  const command = (
    request,
    host = false,
    fromSocket = false,
    signal: AbortSignal = undefined,
  ) => {
    if (typeof request.op === "string" && accessOperation(request.op)) {
      if (!host) return Promise.reject(Error("browser_host_authority_required"));
      if (!remote) return Promise.reject(Error("browser_access_disabled"));
      return Promise.resolve().then(() => {
        signal?.throwIfAborted();
        return remote.command(request, signal);
      });
    }
    return executions.command(request, host, fromSocket, signal);
  };
  const control = await createHostControl({
    socketPath,
    executions,
    controlTimeoutMs,
    profileFinalizeTimeoutMs,
    dispatch: (request, signal) =>
      accessOperation(request.op)
        ? command(request, true, true, signal)
        : executions.dispatch(request, signal),
  });
  return {
    command,
    async workerCommand(request, signal?: AbortSignal) {
      if (!workerExecutionId || request.executionId !== workerExecutionId)
        throw Error("browser_identity_mismatch");
      if (!authenticatedWorker && request.directViewerRelease === true)
        throw Error("browser_identity_mismatch");
      if (request.op === "worker_metrics") return { preparation };
      const commandStartedAt = performance.now();
      if (accessOperation(request.op)) return remote.command(request, signal);
      const result = await executions.dispatch(
        { ...request, executorUid: WORKER_UID },
        signal,
        false,
      );
      if (request.op === "register")
        return {
          ...result,
          ...remote.bindWorker(executions.get(workerExecutionId)),
          viewerReplacementSupported: true,
          ...(authenticatedWorker ? { directViewerRelease: true } : {}),
        };
      if (request.op === "worker_status" && remote)
        return {
          ...result,
          viewerReplacementSupported: true,
          ...(authenticatedWorker ? { directViewerRelease: true } : {}),
          ...remote.viewerReleaseRecovery(request.releaseViewerToken),
        };
      return request.op === "finalize"
        ? { ...result, profileFinalizeMs: performance.now() - commandStartedAt }
        : result;
    },
    port: (server.address() as AddressInfo).port,
    accessPort: remote?.port,
    workerServer: workerExecutionId ? remote?.server : undefined,
    async stop() {
      if (workerExecutionId) timing.unsubscribe(prepared);
      executions.beginShutdown();
      await remote?.stop();
      await control.drain();
      let failure: unknown;
      try {
        await executions.stop();
      } catch (error) {
        failure = error;
      }
      ws.close();
      server.closeAllConnections();
      await Promise.all([
        new Promise<void>((resolve) => server.close(() => resolve())),
        control.stop(),
      ]);
      if (failure) throw failure;
    },
  };
}
