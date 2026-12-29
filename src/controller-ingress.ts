import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer, request as httpRequest, STATUS_CODES } from "node:http";
import { pipeline, Transform, Writable } from "node:stream";
import WebSocket, { createWebSocketStream, WebSocketServer } from "ws";
import { viewerIdentity } from "./access-server.js";
import {
  executionRequestTimeout,
  forwardControllerRequest,
  forwardControllerViewer,
} from "./controller-forwarding.js";
import type { createGrantRegistry, GrantConnection } from "./controller-grants.js";
import {
  type ControllerAccess,
  type ExecutionBinding,
  errorCode,
  errorStatus,
} from "./controller-persistence.js";
import { MAX_FILE_BYTES } from "./files.js";
import { isSanitizedStartupError } from "./lifecycle-errors.js";
import type { ExecutionOwnership } from "./managed-backend.js";
import {
  CONTROL_TIMEOUT_MS,
  type ControlPeer,
  createNetworkHostControl,
} from "./network-control.js";
import { closeWithTeardown, onProtectedUpgrade } from "./ws-upgrade.js";

const EXECUTION_ID_PATTERN =
  /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;

const VIEWER_ASSETS = new Map([
  ["/view", ["index.html", "text/html"]],
  ["/viewer.js", ["browser-viewer.js", "text/javascript"]],
  ["/viewer.css", ["viewer.css", "text/css"]],
]);

export interface ControllerIngressDeps {
  ownership?: ExecutionOwnership;
  viewerOrigins: string[];
  directCdpDigest?: Buffer;
  directCdpExecutions: Set<string>;
  capacityLimits: { maxWorkers: number; maxQueued: number };
  bindings: Map<string, ExecutionBinding>;
  finished: Set<string>;
  grants: ReturnType<typeof createGrantRegistry<ExecutionBinding>>;
  isClosing(): boolean;
  isRestoring(id: string): boolean;
  allowedOrigin(req: import("node:http").IncomingMessage): boolean;
  accessEnded(binding: ExecutionBinding, grant?: ControllerAccess): boolean;
  access(
    grant: ControllerAccess | undefined,
    kind: ControllerAccess["kind"],
    request: any,
    skipAuthorize?: boolean,
  ): Promise<ControllerAccess | undefined>;
  authorizeAccess?: (
    executionId: string,
    request: import("node:http").IncomingMessage,
  ) => Promise<void>;
  ensureWorker(grant: ControllerAccess, signal: AbortSignal): Promise<unknown>;
  checkGeneration(binding: ExecutionBinding, signal?: AbortSignal): Promise<unknown>;
  command(
    request: any,
    peer?: ControlPeer,
    signal?: AbortSignal,
    forwarded?: boolean,
  ): Promise<any>;
  connectionEvent(event: {
    type: "registration" | "cdp-connection" | "cdp-close";
    executionId?: string;
    elapsedMs: number;
    error?: string;
    httpStatus?: number;
    closeCode?: number;
  }): void;
}

/**
 * Owns agent HTTP routes, viewer asset serving, CDP/viewer WebSocket upgrade admission,
 * bidirectional WebSocket tunneling, and cross-replica peer forwarding.
 */
export function createControllerIngress(deps: ControllerIngressDeps) {
  const {
    ownership,
    viewerOrigins,
    directCdpDigest,
    directCdpExecutions,
    capacityLimits,
    bindings,
    finished,
    grants,
    isClosing,
    isRestoring,
    allowedOrigin,
    accessEnded,
    access,
    authorizeAccess,
    ensureWorker,
    checkGeneration,
    command,
    connectionEvent,
  } = deps;

  function assertAgentReady(id: string) {
    if (isRestoring(id) || (!bindings.has(id) && !finished.has(id)))
      throw Error("browser_controller_owner_moved");
  }

  /** Returns the live peer origin, or undefined when this replica serves the request. */
  function agentPeer(id: string, forwarded: boolean) {
    if (ownership.owns(id)) {
      assertAgentReady(id);
      return undefined;
    }
    const owner = ownership.lookup(id);
    // An unseen or released Lease is retryable; only a finished one is final.
    if (!owner?.replica)
      throw Error(
        owner?.finished ? "browser_access_denied" : "browser_controller_owner_moved",
      );
    if (forwarded) throw Error("browser_controller_owner_moved");
    return owner.origin;
  }

  async function routeAgent(
    req: any,
    destination: any,
    head?: Buffer,
    forwarded = false,
    onUnavailable?: (id: string) => void,
  ) {
    if (!ownership) return false;
    const match = /^\/execution\/([a-f0-9-]{36})\/(.+)$/.exec(req.url ?? "");
    const legacy = /^\/execution\/([a-f0-9]{64})(?:\/|$)/.exec(req.url ?? "");
    const id = match?.[1] ?? (legacy ? ownership.findCapability(legacy[1]) : undefined);
    if (!id) return false;
    req.executionId = id;
    const peer = agentPeer(id, forwarded);
    if (peer) {
      forwardControllerRequest(
        req,
        destination,
        peer,
        head,
        onUnavailable && (() => onUnavailable(id)),
      );
      return true;
    }
    if (match)
      req.url = match[2] === "view/socket" ? "/view/socket" : `/execution/${match[2]}`;
    return false;
  }

  const handleAgent = async (req: any, res: any, forwarded = false) => {
    const life = new AbortController();
    res.once("close", () => {
      if (!res.writableEnded) life.abort();
    });
    let grant: ControllerAccess;
    try {
      res.setHeader("cache-control", "no-store");
      res.setHeader("referrer-policy", "no-referrer");
      res.setHeader("x-content-type-options", "nosniff");
      res.setHeader(
        "content-security-policy",
        `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' blob: data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'self' ${viewerOrigins.join(" ")}`,
      );
      if (req.url === "/health") {
        res.writeHead(isClosing() ? 503 : 204).end();
        return;
      }
      if (await routeAgent(req, res, undefined, forwarded)) return;
      if (!allowedOrigin(req)) {
        res.writeHead(403).end();
        return;
      }
      const asset = VIEWER_ASSETS.get(req.url);
      if (asset && req.method === "GET") {
        res.setHeader("content-type", asset[1]);
        res.end(await readFile(new URL(`./viewer/${asset[0]}`, import.meta.url)));
        return;
      }
      const match =
        /^\/execution\/([a-f0-9]{64})(\/(?:session|auth|files\/[^/?]+))$/.exec(
          req.url ?? "",
        );
      grant = match && (await access(grants.get(match[1]), "cdp", req));
      if (!grant) {
        res.writeHead(403).end();
        return;
      }
      const signal = AbortSignal.any([
        life.signal,
        grant.life.signal,
        AbortSignal.timeout(executionRequestTimeout(match[2] === "/auth")),
      ]);
      if (match[2] === "/session") {
        if (!["GET", "POST"].includes(req.method)) {
          res.writeHead(405).end();
          return;
        }
        let input = "";
        for await (const chunk of req) {
          input += chunk;
          if (Buffer.byteLength(input) > 8192) {
            res.writeHead(413).end();
            return;
          }
        }
        let action: { action?: string; durationMs?: number };
        try {
          action = req.method === "POST" ? JSON.parse(input) : { action: "status" };
        } catch {
          res.writeHead(400).end(JSON.stringify({ error: "browser_request_invalid" }));
          return;
        }
        if (!action || typeof action !== "object" || Array.isArray(action)) {
          res.writeHead(400).end(JSON.stringify({ error: "browser_request_invalid" }));
          return;
        }
        const result = await command(
          {
            op: "session",
            executionId: grant.binding.executionId,
            action: action.action,
            durationMs: action.durationMs,
          },
          undefined,
          signal,
        );
        res
          .writeHead(200, { "content-type": "application/json" })
          .end(JSON.stringify(result));
        return;
      }
      const fileRoute = match[2].startsWith("/files/");
      if (fileRoute && Number(req.headers["content-length"]) > MAX_FILE_BYTES) {
        res.writeHead(413, { connection: "close" }).end();
        return;
      }
      await ensureWorker(grant, signal);
      signal.throwIfAborted();
      const target = new URL(grant.binding.endpoint.cdpUrl);
      target.protocol = "http:";
      target.pathname += match[2];
      const headers = { ...req.headers, host: target.host };
      delete headers.authorization;
      delete headers.cookie;
      delete headers.origin;
      const upstream = httpRequest(
        target,
        { method: req.method, headers, signal },
        (response) => {
          if (res.writableEnded || res.destroyed) {
            response.destroy();
            return;
          }
          res.writeHead(response.statusCode, response.headers);
          pipeline(response, res, () => {});
        },
      );
      upstream.on("error", (error) => {
        if (res.writableEnded) return;
        if (!res.headersSent)
          res
            .writeHead(errorStatus(error, grant))
            .end(JSON.stringify({ error: errorCode(error, grant) }));
        else res.destroy();
      });
      if (fileRoute) {
        let bytes = 0,
          exceeded = false;
        const limit = new Transform({
          transform(chunk, _encoding, done) {
            bytes += chunk.length;
            if (bytes > MAX_FILE_BYTES) {
              exceeded = true;
              req.unpipe(limit);
              req.resume();
              if (!res.headersSent) res.writeHead(413, { connection: "close" }).end();
              else res.destroy();
              done(Error("browser_file_too_large"));
              return;
            }
            done(undefined, chunk);
          },
        });
        req.once("error", (error) => limit.destroy(error));
        res.once("close", () => {
          req.unpipe(limit);
          limit.destroy();
        });
        req.pipe(limit);
        pipeline(limit, upstream, (error) => {
          if (error && !exceeded) req.destroy();
        });
      } else pipeline(req, upstream, () => {});
    } catch (error) {
      if (!res.headersSent)
        res
          .writeHead(errorStatus(error, grant))
          .end(JSON.stringify({ error: errorCode(error, grant) }));
      else res.destroy();
    }
  };

  const server = createServer(handleAgent);
  const viewers = new WebSocketServer({ noServer: true, maxPayload: 16384 });
  const cdp = new WebSocketServer({ noServer: true, maxPayload: 32 * 1024 * 1024 });
  let waiting = 0;
  const rawConnections = new Set<import("node:net").Socket>();
  server.on("connection", (socket) => {
    socket.on("error", () => socket.destroy());
    rawConnections.add(socket);
    socket.once("close", () => rawConnections.delete(socket));
  });

  function tunnel(
    client: WebSocket,
    target: string,
    grant: ControllerAccess,
    auth?: any,
    onCdpConnect?: (error?: string, httpStatus?: number, closeCode?: number) => void,
  ) {
    const tunnelStarted = performance.now();
    const upstream = new WebSocket(target, {
      maxPayload: 32 * 1024 * 1024,
      handshakeTimeout: 30000,
      ...(auth ? { origin: grant.binding.worker.origin } : {}),
    });
    const connection: GrantConnection = {
      destroy() {
        client.terminate();
        upstream.terminate();
      },
    };
    grant.connections.add(connection);
    const downstream = createWebSocketStream(client, {
      readableObjectMode: true,
      decodeStrings: false,
      highWaterMark: 1,
    });
    const incoming = createWebSocketStream(upstream, {
      readableObjectMode: true,
      decodeStrings: false,
      highWaterMark: 1,
    });
    // Write CDP frames directly so late burst writes during upstream CLOSING never trigger ws stream destroy/terminate before upstream's close frame arrives.
    const cdpUpstream = !auth
      ? new Writable({
          objectMode: true,
          highWaterMark: 1,
          write(message, _encoding, done) {
            if (upstream.readyState !== WebSocket.OPEN) return done();
            upstream.send(message, (error) => {
              if (!error || upstream.readyState !== WebSocket.OPEN) return done();
              done(error);
            });
          },
        })
      : undefined;
    const viewerRequests = auth
      ? new Transform({
          objectMode: true,
          highWaterMark: 1,
          transform(message, _encoding, done) {
            if (!grant.binding.viewerReleasePending) return done(null, message);
            let request: { type?: unknown; id?: unknown } | null;
            try {
              request = JSON.parse(String(message));
            } catch {
              return done();
            }
            if (request?.type === "ack") return done(null, message);
            if (
              !Number.isSafeInteger(request?.id) ||
              client.readyState !== WebSocket.OPEN
            )
              return done();
            client.send(
              JSON.stringify({
                type: "error",
                id: request.id,
                error: "browser_control_busy",
              }),
              (error) => done(error),
            );
          },
        })
      : undefined;
    let withheldTargets: string | Buffer | undefined;
    const workerReplies = auth
      ? new Writable({
          objectMode: true,
          highWaterMark: 1,
          write: function forward(message, encoding, done) {
            if (!grant.binding.viewerReleasePending && !withheldTargets)
              return client.send(message, done);
            // The worker serializes the type and sequence before any frame data.
            const header = message.slice(0, 256).toString();
            const targets = header.startsWith('{"type":"targets",');
            if (!grant.binding.viewerReleasePending) {
              const previous = withheldTargets;
              withheldTargets = undefined;
              if (previous && !targets)
                return client.send(previous, (error) =>
                  error ? done(error) : forward.call(this, message, encoding, done),
                );
              return client.send(message, done);
            }
            if (targets) {
              // The worker sends targets only when they change.
              withheldTargets = message;
              return done();
            }
            if (/^\{"type":"(?:state|result)"[,}]/.test(header)) {
              try {
                const reply: {
                  authentication?: unknown;
                  result?: { origin?: unknown; targetId?: unknown };
                } = JSON.parse(String(message));
                delete reply.authentication;
                if (reply.result) {
                  delete reply.result.origin;
                  delete reply.result.targetId;
                }
                return client.send(JSON.stringify(reply), done);
              } catch {
                return done();
              }
            }
            if (header.startsWith('{"type":"error",'))
              return client.send(message, done);
            const sequence = Number(
              /^\{"type":"frame","generation":"[^"]*","sequence":(\d+),/.exec(
                header,
              )?.[1],
            );
            // Advance the worker's frame window without delivering the withheld frame.
            if (
              Number.isSafeInteger(sequence) &&
              sequence > 0 &&
              upstream.readyState === WebSocket.OPEN
            )
              upstream.send(JSON.stringify({ type: "ack", sequence }));
            done();
          },
        })
      : undefined;
    const alive = new Set([client, upstream]);
    const clientPong = () => alive.add(client);
    const upstreamPong = () => alive.add(upstream);
    client.on("pong", clientPong);
    upstream.on("pong", upstreamPong);
    const heartbeat = setInterval(() => {
      for (const peer of [client, upstream]) {
        if (peer.readyState !== WebSocket.OPEN) continue;
        const stream = peer === client ? downstream : incoming;
        if (peer.isPaused || (auth && stream.isPaused())) {
          alive.add(peer);
          continue;
        }
        if (!alive.delete(peer)) return close();
        peer.ping();
      }
    }, 30000);
    heartbeat.unref();
    const reportCdp = (error?: string, httpStatus?: number, closeCode?: number) => {
      const report = onCdpConnect;
      onCdpConnect = undefined;
      report?.(error, httpStatus, closeCode);
    };
    let closed = false;
    const close = (forwardedReason?: string) => {
      if (closed) return;
      closed = true;
      if (forwardedReason) {
        if (onCdpConnect) reportCdp(forwardedReason, undefined, 1011);
        else
          connectionEvent({
            type: "cdp-close",
            executionId: grant.binding.executionId,
            elapsedMs: performance.now() - tunnelStarted,
            closeCode: 1011,
            error: forwardedReason,
          });
      } else if (onCdpConnect) {
        const error =
          grant.binding.recoveryError === "browser_session_lost"
            ? "browser_session_lost"
            : errorCode(Error("browser_cdp_connect_failed"), grant);
        reportCdp(error);
      }
      grant.binding.lastActivityAt = Date.now();
      clearInterval(heartbeat);
      client.off("pong", clientPong);
      upstream.off("pong", upstreamPong);
      alive.clear();
      grant.connections.delete(connection);
      downstream.unpipe();
      incoming.unpipe();
      viewerRequests?.unpipe();
      incoming.destroy();
      cdpUpstream?.destroy();
      viewerRequests?.destroy();
      workerReplies?.destroy();
      upstream.terminate();
      if (
        forwardedReason &&
        !grant.life.signal.aborted &&
        client.readyState === WebSocket.OPEN
      ) {
        let grace: ReturnType<typeof setTimeout>;
        const finishClient = () => {
          clearTimeout(grace);
          grant.life.signal.removeEventListener("abort", finishClient);
          downstream.destroy();
          client.terminate();
        };
        grant.life.signal.addEventListener("abort", finishClient, { once: true });
        client.once("close", finishClient);
        grace = setTimeout(finishClient, 1000);
        grace.unref();
        // Resume a backpressured client stream so ws can read the peer's Close reply immediately.
        downstream.resume();
        client.resume();
        client.close(1011, forwardedReason);
        return;
      }
      downstream.destroy();
      connection.destroy();
    };
    const abort = () => close();
    downstream.on("error", abort);
    incoming.on("error", abort);
    cdpUpstream?.on("error", abort);
    viewerRequests?.on("error", abort);
    workerReplies?.on("error", abort);
    client.once("close", abort);
    upstream.once("close", (code, rawReason) => {
      const reason = String(rawReason ?? "");
      close(
        !auth && code === 1011 && isSanitizedStartupError(reason) ? reason : undefined,
      );
    });
    upstream.on("open", async () => {
      try {
        if (closed || grant.life.signal.aborted) return close();
        if (!auth) await checkGeneration(grant.binding, grant.life.signal);
        if (closed || accessEnded(grant.binding, grant)) return close();
        if (auth) {
          if (grant.binding.viewerReleasePending) return close();
          // Wait for worker authentication before forwarding any viewer traffic.
          upstream.once("message", () => {
            if (
              closed ||
              accessEnded(grant.binding, grant) ||
              grant.binding.viewerReleasePending
            )
              return close();
            connection.viewerReady = true;
            downstream
              .pipe(viewerRequests, { end: false })
              .pipe(incoming, { end: false });
            incoming.pipe(workerReplies, { end: false });
          });
          upstream.send(JSON.stringify(auth));
        } else {
          downstream.pipe(cdpUpstream, { end: false });
          incoming.pipe(downstream, { end: false });
          reportCdp();
        }
      } catch (error) {
        if (onCdpConnect) reportCdp(errorCode(error, grant));
        close();
      }
    });
    upstream.on("error", (error) => {
      if (onCdpConnect) {
        const status = /^Unexpected server response: ([1-5]\d{2})$/.exec(error.message);
        if (status) reportCdp("browser_cdp_connect_failed", Number(status[1]));
      }
      close();
    });
  }

  const handleUpgrade = async (
    req: any,
    socket: any,
    head: Buffer,
    forwarded = false,
  ) => {
    const life = new AbortController();
    socket.once("close", () => life.abort());
    const started = performance.now();
    const cdpPath =
      /^\/execution\/(?:(?<executionId>[a-f0-9-]{36})\/)?[a-f0-9]{64}$/.exec(
        req.url ?? "",
      );
    const direct =
      !forwarded && /^\/(?:\?token=([A-Za-z0-9_-]{32,256}))?$/.exec(req.url ?? "");
    let requestedExecutionId = cdpPath?.groups?.executionId;
    const reportCdp = (
      executionId?: string,
      error?: string,
      httpStatus?: number,
      closeCode?: number,
    ) =>
      connectionEvent({
        type: "cdp-connection",
        executionId,
        elapsedMs: performance.now() - started,
        ...(error ? { error } : {}),
        ...(httpStatus === undefined ? {} : { httpStatus }),
        ...(closeCode === undefined ? {} : { closeCode }),
      });
    let grant: ControllerAccess;
    try {
      if (
        await routeAgent(
          req,
          socket,
          head,
          forwarded,
          cdpPath
            ? (id) => reportCdp(id, "browser_controller_owner_moved", 503)
            : undefined,
        )
      )
        return;
      if (direct) {
        if (!allowedOrigin(req)) throw Error("browser_access_denied");
        if (directCdpDigest) {
          const token = direct[1];
          if (
            !token ||
            !timingSafeEqual(
              createHash("sha256").update(token).digest(),
              directCdpDigest,
            )
          )
            throw Error("browser_access_denied");
        }
        if (
          directCdpExecutions.size >=
          capacityLimits.maxWorkers + capacityLimits.maxQueued
        )
          throw Error("browser_worker_capacity_exceeded");

        const executionId = randomUUID();
        requestedExecutionId = executionId;
        // A WebSocket client waits for the upgrade response. Read EOF during auth and startup.
        socket.once("end", () => socket.destroy());
        socket.resume();
        try {
          await authorizeAccess?.(executionId, req);
        } catch {
          throw Error("browser_access_denied");
        }
        if (socket.destroyed || life.signal.aborted)
          throw Error("browser_execution_revoked");
        if (
          directCdpExecutions.size >=
          capacityLimits.maxWorkers + capacityLimits.maxQueued
        )
          throw Error("browser_worker_capacity_exceeded");
        directCdpExecutions.add(executionId);
        // The connection owns its registration, including a disconnect during publication.
        const registered = command(
          { op: "register", executionId },
          undefined,
          AbortSignal.any([life.signal, AbortSignal.timeout(CONTROL_TIMEOUT_MS)]),
        );
        socket.once("close", () => {
          void registered
            .catch(() => {})
            .then(async () => {
              if (bindings.has(executionId))
                await command(
                  { op: "finalize", executionId },
                  undefined,
                  AbortSignal.timeout(executionRequestTimeout(false)),
                );
            })
            .catch(() => {})
            .finally(() => directCdpExecutions.delete(executionId));
        });
        const { wsEndpoint } = await registered;
        life.signal.throwIfAborted();
        const capability = new URL(wsEndpoint).pathname.split("/").at(-1);
        req.url = `/execution/${capability}`;
        if (ownership) req.executionId = executionId;
      }
      if (req.url === "/view/socket" && allowedOrigin(req)) {
        if (isClosing()) throw Error("browser_execution_revoked");
        if (waiting >= 64 || viewers.clients.size >= 64)
          throw Error("browser_viewer_capacity_exceeded");
        viewers.handleUpgrade(req, socket, head, (client) => {
          waiting++;
          let authenticated = false;
          const timer = setTimeout(() => client.terminate(), 5000);
          client.once("close", () => {
            clearTimeout(timer);
            if (!authenticated) waiting--;
          });
          client.on("error", () => client.terminate());
          client.once("message", async (raw) => {
            clearTimeout(timer);
            waiting--;
            authenticated = true;
            client.pause();
            let viewerGrant: ControllerAccess;
            const reservation = { destroy: () => client.terminate() };
            try {
              let auth: { type?: string; token?: string } | null;
              try {
                auth = JSON.parse(String(raw));
              } catch {
                throw Error("browser_access_denied");
              }
              if (ownership && !req.executionId && auth?.type === "authenticate") {
                const id = ownership.findCapability(auth.token);
                if (id) {
                  const peer = agentPeer(id, forwarded);
                  if (peer) {
                    forwardControllerViewer(client, peer, id, auth.token);
                    return;
                  }
                  req.executionId = id;
                }
              }
              viewerGrant =
                auth?.type === "authenticate" &&
                (await access(grants.get(auth.token), "view", req));
              if (!viewerGrant) throw Error("browser_access_denied");
              const { control, resize, connections } = viewerGrant;
              // A replacement may overlap an authenticated control tunnel, not a startup.
              const replacing =
                control &&
                viewerGrant.binding.viewerReplacementSupported &&
                connections.size === 1 &&
                connections.values().next().value?.viewerReady;
              if (!replacing && connections.size >= (control || resize ? 1 : 4))
                throw Error("browser_access_denied");
              viewerGrant.connections.add(reservation);
              client.once("close", () => viewerGrant.connections.delete(reservation));
              await ensureWorker(
                viewerGrant,
                AbortSignal.any([life.signal, viewerGrant.life.signal]),
              );
              if (
                accessEnded(viewerGrant.binding, viewerGrant) ||
                viewerGrant.binding.viewerReleasePending
              )
                throw Error("browser_access_denied");
              tunnel(
                client,
                `${viewerGrant.binding.worker.origin.replace(/^http/, "ws")}/view/socket`,
                viewerGrant,
                {
                  type: "authenticate",
                  token: viewerGrant.binding.endpoint.viewerToken,
                  control: viewerGrant.control,
                  resize: viewerGrant.resize,
                  viewerId: viewerIdentity(viewerGrant.token, viewerGrant.actorId),
                },
              );
              client.resume();
            } catch (error) {
              client.resume();
              const status = errorStatus(error, viewerGrant);
              closeWithTeardown(
                client,
                status === 403 ? 1008 : status === 503 ? 1013 : 1011,
                errorCode(error, viewerGrant).slice(0, 123),
              );
            } finally {
              viewerGrant?.connections.delete(reservation);
            }
          });
        });
        return;
      }
      const match = /^\/execution\/([a-f0-9]{64})$/.exec(req.url ?? "");
      const candidate = match ? grants.get(match[1]) : undefined;
      if (candidate?.kind === "cdp")
        requestedExecutionId ??= candidate.binding.executionId;
      grant = await access(candidate, "cdp", req, Boolean(direct));
      if (!grant) throw Error("browser_access_denied");
      grant.binding.lastActivityAt = Date.now();
      await ensureWorker(grant, AbortSignal.any([life.signal, grant.life.signal]));
      if (socket.destroyed || grant.life.signal.aborted)
        throw Error("browser_execution_revoked");
      let upgraded = false;
      cdp.handleUpgrade(req, socket, head, (client) => {
        upgraded = true;
        tunnel(
          client,
          grant.binding.endpoint.cdpUrl,
          grant,
          undefined,
          (error, httpStatus, closeCode) =>
            reportCdp(grant.binding.executionId, error, httpStatus, closeCode),
        );
      });
      // With no verifyClient hook, ws rejects malformed upgrades synchronously.
      if (!upgraded)
        reportCdp(grant.binding.executionId, "browser_cdp_handshake_rejected");
    } catch (error) {
      const status = errorStatus(error, grant);
      const code = errorCode(error, grant);
      const executionId = req.executionId ?? requestedExecutionId;
      if (cdpPath || direct)
        reportCdp(
          grant?.binding.executionId ??
            (typeof executionId === "string" && EXECUTION_ID_PATTERN.test(executionId)
              ? executionId
              : undefined),
          code,
          status,
        );
      const body = JSON.stringify({ error: code });
      socket.end(
        `HTTP/1.1 ${status} ${STATUS_CODES[status]}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
      );
    }
  };

  onProtectedUpgrade(server, (req, socket, head) => handleUpgrade(req, socket, head));
  const peerServer = ownership
    ? createServer((req, res) => handleAgent(req, res, true))
    : undefined;
  const peerControl = peerServer
    ? createNetworkHostControl({
        server: peerServer,
        dispatch: (request, peer, signal) => command(request, peer, signal, true),
      })
    : undefined;
  if (peerServer)
    onProtectedUpgrade(peerServer, (req, socket, head) => {
      if (req.url !== "/host") return handleUpgrade(req, socket, head, true);
    });

  return {
    server,
    peerServer,
    async closeIngress(
      controlServer: import("node:http").Server,
      closeControl: () => void,
    ) {
      peerControl?.close();
      closeControl();
      grants.revokeAll();
      for (const client of [...viewers.clients, ...cdp.clients]) client.terminate();
      viewers.close();
      cdp.close();
      for (const socket of rawConnections) socket.destroy();
      controlServer.closeAllConnections();
      peerServer?.closeAllConnections();
      await Promise.all(
        [server, controlServer, peerServer]
          .filter((listener) => listener?.listening)
          .map(
            (listener) =>
              new Promise<void>((resolve) => listener.close(() => resolve())),
          ),
      );
    },
  };
}
