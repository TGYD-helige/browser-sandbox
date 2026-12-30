import { randomUUID } from "node:crypto";
import { connectCdp } from "./cdp.js";
import {
  DISPLAY_STARTUP_ERRORS,
  EXTENSION_STARTUP_ERRORS,
} from "./lifecycle-errors.js";

/** Prove the target can run a sandboxed renderer before admitting executions. */
export async function verifyTarget(
  gateway: { command(request: { op: string; executionId: string }): Promise<any> },
  WebSocket: typeof import("ws").default,
) {
  const executionId = randomUUID();
  let socket: import("ws").default | undefined;
  const started = performance.now();
  let rendererReady: number;
  try {
    const { wsEndpoint } = await gateway.command({
      op: "register",
      executionId,
    });
    const connection = (socket = new WebSocket(wsEndpoint));
    const pending = new Map();
    let id = 0;
    socket.on("message", (data) => {
      const reply = JSON.parse(String(data)),
        entry = pending.get(reply.id);
      if (entry) {
        pending.delete(reply.id);
        reply.error
          ? entry.reject(Error("browser_probe_failed"))
          : entry.resolve(reply.result);
      }
    });
    socket.on("close", (code, reason) => {
      const reasonText = String(reason);
      const message =
        code === 1011 &&
        (EXTENSION_STARTUP_ERRORS.has(reasonText) ||
          DISPLAY_STARTUP_ERRORS.has(reasonText))
          ? reasonText
          : "browser_probe_disconnected";
      for (const entry of pending.values()) entry.reject(Error(message));
      pending.clear();
    });
    await new Promise<void>((resolve, reject) => {
      connection.once("open", resolve);
      connection.once("error", reject);
    });
    const call = (method: string, params = {}, sessionId?: string) =>
      new Promise<any>((resolve, reject) => {
        const key = ++id,
          timer = setTimeout(() => reject(Error("browser_probe_timeout")), 30000);
        pending.set(key, {
          resolve: (value: unknown) => {
            clearTimeout(timer);
            resolve(value);
          },
          reject: (error: unknown) => {
            clearTimeout(timer);
            reject(error);
          },
        });
        connection.send(
          JSON.stringify({
            id: key,
            method,
            params,
            ...(sessionId ? { sessionId } : {}),
          }),
        );
      });
    await captureRenderer(call);
    rendererReady = performance.now();
  } finally {
    socket?.terminate();
    await gateway.command({ op: "finish", executionId });
  }
  return {
    rendererProbeMs: rendererReady - started,
    probeCleanupMs: performance.now() - rendererReady,
  };
}

async function captureRenderer(
  call: Awaited<ReturnType<typeof connectCdp>>["call"],
  browserContextId?: string,
) {
  const { targetId } = await call("Target.createTarget", {
    url: "about:blank",
    ...(browserContextId ? { browserContextId } : {}),
  });
  const { sessionId } = await call("Target.attachToTarget", {
    targetId,
    flatten: true,
  });
  const { data } = await call("Page.captureScreenshot", {}, sessionId);
  if (typeof data !== "string" || data.length < 100)
    throw Error("browser_renderer_probe_failed");
}

export async function verifyExecutionRenderer(endpoint: string, signal: AbortSignal) {
  const cdp = await connectCdp(
    endpoint,
    AbortSignal.any([signal, AbortSignal.timeout(15000)]),
  );
  try {
    const { browserContextId } = await cdp.call("Target.createBrowserContext", {
      disposeOnDetach: true,
    });
    if (typeof browserContextId !== "string" || browserContextId.length === 0)
      throw Error("browser_renderer_probe_failed");
    try {
      await captureRenderer(cdp.call, browserContextId);
    } finally {
      await cdp.call("Target.disposeBrowserContext", { browserContextId });
    }
  } finally {
    cdp.close();
    await cdp.closed;
  }
}
