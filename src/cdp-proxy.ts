import { BROWSER_CDP_LOST, isSanitizedStartupError } from "./lifecycle-errors.js";
import { closeWithTeardown, onProtectedUpgrade } from "./ws-upgrade.js";

const INT32_MIN = -2147483648;
const INT32_MAX = 2147483647;

function validCommandId(value: unknown): value is number {
  return (
    typeof value === "number" &&
    Number.isInteger(value) &&
    value >= INT32_MIN &&
    value <= INT32_MAX
  );
}

function commandId(data: Buffer): number | undefined {
  const source = String(data);
  // Only skip parsing complete parameterless commands. A prefix cannot prove
  // valid JSON or rule out a later id overriding the first one.
  const match =
    source.length <= 256 &&
    /^\{"id":(0|[1-9]\d*),"method":"\w+\.\w+"(?:,"params":\{\})?(?:,"sessionId":"[a-fA-F0-9]+")?\}$/.exec(
      source,
    );
  if (match) {
    const id = Number(match[1]);
    return validCommandId(id) ? id : undefined;
  }
  try {
    const message = JSON.parse(source);
    if (
      message &&
      typeof message === "object" &&
      typeof message.method === "string" &&
      message.method.length > 0 &&
      validCommandId(message.id)
    )
      return message.id;
  } catch {}
  return undefined;
}

// Chrome serializes command replies with "id" first; events start with "method" and settle nothing.
function replyId(data): number | undefined {
  const head = String(data.subarray?.(0, 32) ?? data);
  const match = /^\{"id":(-?\d+)[,}]/.exec(head);
  if (match) {
    const id = Number(match[1]);
    return validCommandId(id) ? id : undefined;
  }
  if (head.startsWith('{"method"')) return undefined;
  try {
    const id = JSON.parse(String(data))?.id;
    return validCommandId(id) ? id : undefined;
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
  onProtectedUpgrade(server, async (req, socket, head) => {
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
      const pair: any = { client, upstream: null, inflight: new Map<number, number>() };
      let inflightTotal = 0;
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
        pair.inflight.clear();
        inflightTotal = 0;
        executions.disconnected(entry);
      });
      client.on("error", cleanup);
      client.on("close", cleanup);
      client.on("message", (data, binary) => {
        if (!isCurrentConnection()) return;
        if (entry.takeover && entry.takeover.state !== "automation") return;
        const id = binary ? undefined : commandId(data);
        if (id !== undefined) {
          pair.inflight.set(id, (pair.inflight.get(id) ?? 0) + 1);
          inflightTotal++;
        }
        if (inflightTotal > 4096) return cleanup();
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
            if (inflightTotal > 0 && !binary) {
              const id = replyId(data);
              if (id !== undefined) {
                const count = pair.inflight.get(id);
                if (count !== undefined) {
                  if (count <= 1) pair.inflight.delete(id);
                  else pair.inflight.set(id, count - 1);
                  inflightTotal--;
                }
              }
            }
            if (client.bufferedAmount + data.length > 32 * 1024 * 1024)
              return cleanup();
            if (isCurrentConnection() && client.readyState === WebSocket.OPEN)
              client.send(data, { binary });
          });
        })
        .catch((error) => {
          pending = [];
          pendingBytes = 0;
          const code =
            error instanceof Error && isSanitizedStartupError(error.message)
              ? error.message
              : null;
          if (code && client.readyState === WebSocket.OPEN)
            closeWithTeardown(client, 1011, code);
          else cleanup();
        });
    });
  });
  return ws;
}
