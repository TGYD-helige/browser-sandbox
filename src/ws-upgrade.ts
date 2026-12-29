import type { IncomingMessage, Server } from "node:http";
import type { Duplex } from "node:stream";
import type WebSocket from "ws";

const guardedSockets = new WeakSet<Duplex>();

/**
 * Node detaches its default HTTP socket error listener before emitting "upgrade".
 * Attach a shared error sink once per socket so aborted/reset upgrades never crash the process.
 */
export function onProtectedUpgrade(
  server: Server,
  handler: (req: IncomingMessage, socket: Duplex, head: Buffer) => void | Promise<void>,
): () => void {
  const listener = (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    if (!guardedSockets.has(socket)) {
      guardedSockets.add(socket);
      socket.on("error", () => socket.destroy());
    }
    try {
      const pending = handler(req, socket, head);
      if (pending && typeof (pending as Promise<void>).catch === "function")
        (pending as Promise<void>).catch(() => socket.destroy());
    } catch {
      socket.destroy();
    }
  };
  server.on("upgrade", listener);
  return () => {
    server.off("upgrade", listener);
  };
}

/** Close a WebSocket with a bounded teardown fallback so silent peers cannot pin slots for 30s. */
export function closeWithTeardown(
  client: WebSocket,
  code: number,
  reason: string,
  timeoutMs = 1000,
) {
  const timer = setTimeout(() => client.terminate(), timeoutMs);
  timer.unref?.();
  client.once("close", () => clearTimeout(timer));
  try {
    client.close(code, reason);
  } catch {
    clearTimeout(timer);
    client.terminate();
  }
}
