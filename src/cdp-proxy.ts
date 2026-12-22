function commandId(data: Buffer) {
  const source = String(data);
  // Only skip parsing complete parameterless commands. A prefix cannot prove
  // valid JSON or rule out a later id overriding the first one.
  const match =
    source.length <= 256 &&
    /^\{"id":(0|[1-9]\d*),"method":"\w+\.\w+"(?:,"params":\{\})?(?:,"sessionId":"[a-fA-F0-9]+")?\}$/.exec(
      source,
    );
  if (match) return Number(match[1]);
  try {
    const message = JSON.parse(source);
    if (message.method) return message.id;
  } catch {}
}

// Chrome serializes command replies with "id" first; events start with "method" and settle nothing.
function replyId(data) {
  const head = String(data.subarray?.(0, 32) ?? data);
  const match = /^\{"id":(\d+)[,}]/.exec(head);
  if (match) return Number(match[1]);
  if (head.startsWith('{"method"')) return undefined;
  try {
    return JSON.parse(String(data)).id;
  } catch {
    return undefined;
  }
}

export function attachCdpProxy({
  server,
  WebSocket,
  WebSocketServer,
  executions,
  resolvePeerUid,
  authorize = undefined,
  canUpgrade = undefined,
}) {
  const ws = new WebSocketServer({
    noServer: true,
    maxPayload: 32 * 1024 * 1024,
  });
  server.on("upgrade", async (req, socket, head) => {
    if (canUpgrade && !canUpgrade(req)) return;
    const match = /^\/execution\/([a-f0-9]{64})$/.exec(req.url ?? "");
    if (authorize && !match) return;
    const authorization = authorize ? await authorize(req).catch(() => null) : null;
    const entry = authorize
      ? authorization?.entry
      : match && executions.resolve(match[1]);
    let authorized = true;
    try {
      if (!authorize && entry?.uid >= 100000)
        authorized = (await resolvePeerUid(req.socket)) === entry.uid;
    } catch {
      authorized = false;
    }
    if (
      !entry ||
      !authorized ||
      (authorize && (!authorization?.signal || authorization.signal.aborted)) ||
      entry.revoked ||
      executions.closing ||
      entry.peers.size >= 16 ||
      (entry.takeover && entry.takeover.state !== "automation")
    ) {
      socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      return;
    }
    ws.handleUpgrade(req, socket, head, (client) => {
      entry.browserRequested = true;
      const pair: any = { client, upstream: null, inflight: new Set() };
      entry.peers.add(pair);
      const isCurrentConnection = () =>
        !entry.revoked &&
        !authorization?.signal.aborted &&
        !entry.abort?.signal.aborted &&
        entry.starting === pair.starting;
      let pending = [],
        pendingBytes = 0;
      clearTimeout(entry.idle);
      entry.idle = null;
      const cleanup = (pair.cleanup = () => {
        if (!entry.peers.delete(pair)) return;
        client.terminate();
        pair.upstream?.terminate();
        pending = [];
        pendingBytes = 0;
        executions.disconnected(entry);
      });
      client.on("error", cleanup);
      client.on("close", cleanup);
      client.on("message", (data, binary) => {
        if (!isCurrentConnection()) return;
        if (entry.takeover && entry.takeover.state !== "automation") return;
        const id = commandId(data);
        if (id !== undefined) pair.inflight.add(id);
        if (pair.inflight.size > 4096) return cleanup();
        if (entry.revoked) return cleanup();
        if ((pair.upstream?.bufferedAmount ?? 0) + data.length > 32 * 1024 * 1024)
          return cleanup();
        if (pair.upstream?.readyState === WebSocket.OPEN)
          pair.upstream.send(data, { binary });
        else {
          pendingBytes += data.length;
          if (pendingBytes > 32 * 1024 * 1024) return cleanup();
          pending.push([data, binary]);
        }
      });
      executions.ensureStarted(entry);
      const starting = (pair.starting = entry.starting);
      starting
        .then((browser) => {
          if (
            !isCurrentConnection() ||
            client.readyState !== WebSocket.OPEN ||
            !entry.peers.has(pair)
          )
            return cleanup();
          const upstream = (pair.upstream = new WebSocket(browser.endpoint, {
            maxPayload: 32 * 1024 * 1024,
          }));
          const lost = () => {
            if (!entry.peers.has(pair)) return; // Normal client disconnect already cleaned up.
            executions.retire(entry, starting, BROWSER_CDP_LOST);
            cleanup(); // Surface the failure; a later connection starts fresh. No automatic replay.
          };
          upstream.on("error", lost);
          upstream.on("close", lost);
          upstream.on("open", () => {
            if (!isCurrentConnection() || client.readyState !== WebSocket.OPEN)
              return cleanup();
            for (const [data, binary] of pending) upstream.send(data, { binary });
            pending = [];
            pendingBytes = 0;
          });
          upstream.on("message", (data, binary) => {
            if (pair.inflight.size) pair.inflight.delete(replyId(data));
            if (client.bufferedAmount + data.length > 32 * 1024 * 1024)
              return cleanup();
            if (isCurrentConnection() && client.readyState === WebSocket.OPEN)
              client.send(data, { binary });
          });
        })
        .catch((error) => {
          const code =
            error instanceof Error &&
            (/^browser_profile_[a-z_]+$/.test(error.message) ||
              EXTENSION_STARTUP_ERRORS.has(error.message) ||
              DISPLAY_STARTUP_ERRORS.has(error.message))
              ? error.message
              : null;
          if (code && client.readyState === WebSocket.OPEN) client.close(1011, code);
          else cleanup();
        });
    });
  });
  return ws;
}

import {
  BROWSER_CDP_LOST,
  DISPLAY_STARTUP_ERRORS,
  EXTENSION_STARTUP_ERRORS,
} from "./lifecycle-errors.js";
