import { createHash, randomBytes, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { type AutomationCoordinator, waitForControl } from "./automation-control.js";
import { attachCdpProxy } from "./cdp-proxy.js";
import { createHttpHandler } from "./http-routes.js";
import { MAX_OBSERVATION_TARGETS } from "./observation.js";
import { validViewerTarget } from "./viewer-target.js";
import {
  savedViewerReleaseIntent,
  validViewerReleaseIntent,
} from "./worker-protocol.js";
import { closeWithTeardown, onProtectedUpgrade } from "./ws-upgrade.js";

export type { AutomationCoordinator } from "./automation-control.js";
export interface AccessOptions {
  port: number;
  host?: string;
  publicOrigin?: string;
  viewerOrigins?: string[];
  automation?: AutomationCoordinator;
  /** Test/local development only; production authentication requires HTTPS. */
  allowInsecureAuthLoopback?: boolean;
}
interface Grant {
  token: string;
  entry: any;
  kind: "cdp" | "view";
  control: boolean;
  resize: boolean;
  actorId: string;
  ownerId: string;
  epoch?: string;
  browser?: Promise<unknown>;
  browserSignal?: AbortSignal;
  expiresAt: number;
  life: AbortController;
  connections: Map<any, (browserEnded: boolean) => boolean>;
  timer: ReturnType<typeof setTimeout>;
  cleanup(): void;
  browserEnded(): void;
}
export function validViewerActor(actorId: unknown): boolean {
  return (
    typeof actorId === "string" &&
    actorId.length >= 1 &&
    actorId.length <= 128 &&
    !/[^!-~]/.test(actorId)
  );
}

export function validWorkerViewerToken(token: unknown): boolean {
  return typeof token === "string" && token.length === 64 && /^[a-f0-9]+$/.test(token);
}

export function checkViewerRevision(expected: unknown, current: string | undefined) {
  if (!validViewerRevision(expected)) throw Error("browser_access_request_invalid");
  if (expected !== current) throw Error("browser_viewer_revision_changed");
}

export function validViewerRevision(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value)
  );
}

export function viewerIdentity(token: string, actorId?: string): string {
  return createHash("sha256")
    .update(actorId === undefined ? `grant:${token}` : `actor:${actorId}`)
    .digest("hex");
}

const errorCode = (error: any) =>
  /^browser_[a-z_]+$/.test(error?.message)
    ? error.message
    : "browser_view_request_failed";

const assets = new Map([
  ["/view", ["index.html", "text/html; charset=utf-8"]],
  ["/viewer.js", ["browser-viewer.js", "text/javascript; charset=utf-8"]],
  ["/viewer.css", ["viewer.css", "text/css; charset=utf-8"]],
]);

/** Optional trusted remote entry point. The UID-authenticated local listener stays private. */
export async function createAccessServer({
  executions,
  WebSocket,
  WebSocketServer,
  options,
  fileTransfers,
  authentication,
  automationControl,
  healthy = async () => true,
}: any) {
  const config = options as AccessOptions;
  // Private worker transport carries execution references and trusted viewer context, never grants.
  const worker = options.workerExecutionId as string | undefined;
  let workerEntry: any;
  let pendingViewerToken: string;
  let pendingViewerIntent: string | undefined;
  let rejectedViewerRelease: { token: string; intent?: string } | undefined;
  let completedViewerRelease: {
    token: string;
    error?: Error;
    completedByHost?: true;
  };
  const releasingViewers = new WeakSet<object>();
  const viewerRevisions = new WeakMap<object, string>();
  const references = new Map<string, Grant>();
  const grants = new Map<string, Grant>();
  const viewportOwners = new Map<any, Grant>();
  const controlViewers = new Map<Grant, () => void>();
  let origin = config.publicOrigin;
  if (origin) {
    const url = new URL(origin);
    if (
      !["http:", "https:"].includes(url.protocol) ||
      url.origin !== origin ||
      url.username ||
      url.password
    )
      throw Error("browser_access_origin_invalid");
    if (
      !worker &&
      url.protocol === "http:" &&
      !["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)
    )
      throw Error("browser_access_tls_required");
  }
  if (
    !origin &&
    config.host &&
    !["127.0.0.1", "localhost", "::1"].includes(config.host)
  )
    throw Error("browser_access_origin_required");
  const viewerOrigins = new Set<string>(config.viewerOrigins ?? []);
  if (viewerOrigins.size > 8) throw Error("browser_access_origin_invalid");
  for (const value of viewerOrigins) {
    const url = new URL(value);
    if (
      url.origin !== value ||
      (url.protocol !== "https:" &&
        !(
          url.protocol === "http:" &&
          ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname)
        ))
    )
      throw Error("browser_access_origin_invalid");
  }
  const allowedOrigin = (value: string) => value === origin || viewerOrigins.has(value);
  function bindBrowser(grant: Grant) {
    if (worker || grant.browser || !grant.entry.starting) return;
    grant.browser = grant.entry.starting;
    grant.browserSignal = grant.entry.abort.signal;
    grant.browserSignal.addEventListener("abort", grant.browserEnded, { once: true });
    if (grant.browserSignal.aborted) grant.browserEnded();
  }
  function resolve(token: string, kind: Grant["kind"]) {
    const grant = worker ? references.get(kind) : grants.get(token);
    if (worker && grant?.token !== token) return null;
    if (
      !grant ||
      grant.kind !== kind ||
      (!worker && grant.expiresAt <= Date.now()) ||
      grant.entry.revoked ||
      grant.life.signal.aborted ||
      executions.closing ||
      executions.get(grant.entry.executionId) !== grant.entry
    )
      return null;
    if (
      grant.life.signal.aborted ||
      (grant.browser && grant.browser !== grant.entry.starting)
    ) {
      grant.cleanup();
      return null;
    }
    return grant;
  }
  function track(
    grant: Grant,
    connection: any,
    close = (_browserEnded: boolean) => {
      connection.destroy ? connection.destroy() : connection.terminate();
      return false;
    },
  ) {
    if (grant.connections.has(connection)) return;
    grant.connections.set(connection, close);
    connection.once("close", () => {
      grant.connections.delete(connection);
      if (grant.life.signal.aborted && !grant.connections.size) grant.cleanup();
    });
  }
  function releaseViewport(grant: Grant) {
    if (viewportOwners.get(grant.entry) !== grant) return;
    viewportOwners.delete(grant.entry);
    executions.releaseViewport(grant.entry, grant.ownerId);
  }
  function issue(
    entry: any,
    kind: Grant["kind"],
    control: boolean,
    expiresAt: number,
    resize = false,
    actorId?: string,
    workerIdentity?: string,
  ) {
    const token = randomBytes(32).toString("hex");
    const life = new AbortController();
    const revoke = (browserEnded = false) => {
      releaseViewport(grant);
      life.abort();
      grant.browserSignal?.removeEventListener("abort", grant.browserEnded);
      for (const [connection, close] of grant.connections) {
        if (close(browserEnded) !== true) grant.connections.delete(connection);
      }
      if (!grant.connections.size) {
        grants.delete(token);
        clearTimeout(grant.timer);
        entry.lifetime.signal.removeEventListener("abort", grant.cleanup);
      }
    };
    const grant: Grant = {
      token,
      entry,
      kind,
      control,
      resize,
      actorId: workerIdentity ?? viewerIdentity(token, actorId),
      ownerId: randomUUID(),
      expiresAt,
      life,
      connections: new Map(),
      timer: worker ? undefined : setTimeout(() => revoke(), expiresAt - Date.now()),
      cleanup: () => revoke(),
      browserEnded: () => revoke(true),
    };
    grant.timer?.unref();
    entry.lifetime.signal.addEventListener("abort", grant.cleanup, { once: true });
    grants.set(token, grant);
    bindBrowser(grant);
    return grant;
  }
  const stopResponses = new WeakSet<object>();
  const files = createHttpHandler({
    executions,
    healthy: async () => true,
    resolvePeerUid: undefined,
    fileTransfers,
    authentication,
    onSessionStop: (_req, res) => stopResponses.add(res),
    resolveAccess: (token) => resolve(token, "cdp")?.entry,
  });
  const httpSockets = new WeakSet<object>();
  const server = createServer(async (req, res) => {
    httpSockets.add(req.socket);
    res.setHeader("cache-control", "no-store");
    res.setHeader("referrer-policy", "no-referrer");
    res.setHeader("x-content-type-options", "nosniff");
    res.setHeader(
      "content-security-policy",
      `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' blob: data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'self' ${[...viewerOrigins].join(" ")}`,
    );
    if (req.headers.origin && !allowedOrigin(req.headers.origin)) {
      res.writeHead(403);
      res.end();
      return;
    }
    if (worker && req.url === "/health") {
      res
        .writeHead(
          !executions.closing && (await healthy().catch(() => false)) ? 204 : 503,
        )
        .end();
      return;
    }
    const asset = assets.get(req.url);
    if (asset && req.method === "GET") {
      try {
        res.setHeader("content-type", asset[1]);
        res.end(await readFile(new URL(`./viewer/${asset[0]}`, import.meta.url)));
      } catch {
        res.writeHead(503);
        res.end();
      }
      return;
    }
    const match = /^\/execution\/([a-f0-9]{64})\/(session|auth|files\/[^/?]+)$/.exec(
      req.url ?? "",
    );
    const grant = match && resolve(match[1], "cdp");
    if (!grant) {
      res.writeHead(403);
      res.end();
      return;
    }
    track(grant, res, (browserEnded) => {
      if (browserEnded && stopResponses.has(res)) {
        // Only this admitted terminal response may drain, within the handler's deadline.
        res.shouldKeepAlive = false;
        return true;
      } else {
        req.destroy();
        res.destroy();
        return false;
      }
    });
    await files(req, res);
  });
  // Each socket serves one HTTP request; upgrades must also leave its response intact.
  server.maxRequestsPerSocket = 1;
  const cdp = attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions,
    resolvePeerUid: undefined,
    canUpgrade: (req) => !httpSockets.has(req.socket),
    authorize: async (req) => {
      if (req.headers.origin && !allowedOrigin(req.headers.origin)) return null;
      const token = /^\/execution\/([a-f0-9]{64})$/.exec(req.url ?? "")?.[1];
      const grant = resolve(token, "cdp");
      if (!grant) return null;
      track(grant, req.socket, (browserEnded) => {
        if (!browserEnded) {
          req.socket.destroy();
          return false;
        }
        // The CDP proxy must send its startup-failure close frame before teardown.
        const timer = setTimeout(() => req.socket.destroy(), 1000);
        timer.unref();
        req.socket.once("close", () => clearTimeout(timer));
        return true;
      });
      return { entry: grant.entry, signal: grant.life.signal };
    },
  });
  function reportRejectedRelease(reportViewerToken: boolean | undefined) {
    if (!reportViewerToken) throw Error("browser_viewer_release_rejected_busy");
    return { rejectedBusy: true, viewerToken: references.get("view").token };
  }
  async function releaseViewers(
    entry: any,
    viewerToken: string,
    signal: AbortSignal,
    reportRejectedViewerToken?: boolean,
  ) {
    signal.throwIfAborted();
    if (worker) {
      if (viewerToken === rejectedViewerRelease?.token)
        return reportRejectedRelease(reportRejectedViewerToken);
      if (
        completedViewerRelease &&
        completedViewerRelease.token === viewerToken &&
        references.get("view").token === viewerToken
      ) {
        if (completedViewerRelease.error) throw completedViewerRelease.error;
        return {
          state: "automation",
          revoked: true,
          alreadyReleased: true,
          completedByHost: completedViewerRelease.completedByHost,
        };
      }
      if (!pendingViewerToken || viewerToken !== pendingViewerToken)
        throw Error("browser_access_request_invalid");
    }
    if (releasingViewers.has(entry)) throw Error("browser_viewer_release_in_progress");
    try {
      return await automationControl.run(entry, signal, async () => {
        releasingViewers.add(entry);
        try {
          let result: { state: string; revoked: boolean };
          let stopFailure: Error | undefined;
          try {
            result = await executions.dispatch(
              { op: "takeover_release", executionId: entry.executionId },
              signal,
            );
          } catch (error) {
            if (errorCode(error) !== "browser_stop_uncertain") throw error;
            stopFailure = error as Error;
          }
          automationControl.clearConfirmation(entry);
          viewerRevisions.delete(entry);
          for (const grant of grants.values())
            if (
              grant.entry === entry &&
              grant.kind === "view" &&
              grant !== references.get("view")
            )
              grant.cleanup();
          if (worker) {
            references.get("view").token = viewerToken;
            completedViewerRelease = {
              token: viewerToken,
              error: stopFailure,
              completedByHost:
                reportRejectedViewerToken !== undefined ? true : undefined,
            };
            pendingViewerToken = undefined;
            pendingViewerIntent = undefined;
            rejectedViewerRelease = undefined;
          }
          if (stopFailure) throw stopFailure;
          return result;
        } finally {
          // A cancelled caller can return before the worker settles the release.
          releasingViewers.delete(entry);
        }
      });
    } catch (error) {
      if (
        worker &&
        reportRejectedViewerToken !== undefined &&
        errorCode(error) === "browser_control_busy"
      ) {
        pendingViewerToken = undefined;
        rejectedViewerRelease = { token: viewerToken, intent: pendingViewerIntent };
        pendingViewerIntent = undefined;
        return reportRejectedRelease(reportRejectedViewerToken);
      }
      throw error;
    }
  }

  const viewers = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
  let waiting = 0;
  onProtectedUpgrade(server, (req, socket, head) => {
    if (httpSockets.has(socket) || (worker && req.url === "/host")) return;
    if (/^\/execution\/[a-f0-9]{64}$/.test(req.url ?? "")) return;
    if (
      req.url !== "/view/socket" ||
      !allowedOrigin(req.headers.origin) ||
      waiting >= 64 ||
      viewers.clients.size >= 64 ||
      executions.closing
    ) {
      socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      return;
    }
    viewers.handleUpgrade(req, socket, head, (client) => {
      waiting++;
      const authTimer = setTimeout(() => client.terminate(), 5000);
      let authenticated = false;
      client.once("close", () => {
        clearTimeout(authTimer);
        if (!authenticated) waiting--;
      });
      client.once("message", async (raw) => {
        clearTimeout(authTimer);
        waiting--;
        authenticated = true;
        let grant: Grant;
        try {
          const auth = JSON.parse(String(raw));
          if (auth.type !== "authenticate") throw Error();
          // Admission only resolves a terminal busy receipt. The host owns handback.
          const rejected = rejectedViewerRelease;
          const viewerToken =
            worker &&
            auth.viewerId === undefined &&
            typeof auth.token === "string" &&
            rejected &&
            (auth.token === rejected.token || auth.token === rejected.intent)
              ? references.get("view").token
              : auth.token;
          grant = resolve(viewerToken, "view");
          if (!grant || pendingViewerToken || releasingViewers.has(grant.entry))
            throw Error();
          if (worker) {
            if (auth.viewerId !== undefined && !validWorkerViewerToken(auth.viewerId))
              throw Error("browser_access_denied");
            grant = issue(
              workerEntry,
              "view",
              auth.control === true,
              Number.MAX_SAFE_INTEGER,
              auth.resize === true,
              undefined,
              auth.viewerId,
            );
            grant.token = viewerToken;
            client.once("close", grant.cleanup);
          }
          const previousViewport = viewportOwners.get(grant.entry);
          if (
            grant.resize &&
            previousViewport &&
            previousViewport !== grant &&
            !(
              grant.control &&
              previousViewport.control &&
              previousViewport.actorId === grant.actorId
            )
          )
            throw Error("browser_viewport_busy");
          if (grant.control) {
            for (const [previous, disconnect] of controlViewers) {
              if (previous.entry === grant.entry && previous.actorId === grant.actorId)
                disconnect();
            }
          }
          if (grant.connections.size >= (grant.control || grant.resize ? 1 : 4))
            throw Error();
          if (grant.resize && previousViewport !== grant) {
            if (previousViewport) releaseViewport(previousViewport);
            viewportOwners.set(grant.entry, grant);
          }
        } catch {
          closeWithTeardown(client, 1008, "browser_access_denied");
          return;
        }
        track(grant, client);
        attachViewer(client, grant);
      });
      client.on("error", () => client.terminate());
    });
  });
  function attachViewer(client: any, grant: Grant) {
    const life = new AbortController();
    const signal = AbortSignal.any([life.signal, grant.life.signal]);
    let stream: AbortController;
    const resumed = grant.control
      ? grant.entry.takeover?.resumeViewer(grant.actorId)
      : undefined;
    grant.epoch = resumed?.epoch;
    let selected: string = resumed?.targetId;
    let keepTarget = resumed?.bound === true;
    let generation: string = grant.entry.session.status(
      grant.entry.peers.size,
    ).generation;
    let sequence = 0,
      outstanding = 0;
    let busy = false;
    let polling = false;
    let pollDone = Promise.resolve();
    let finishPoll: () => void;
    let interaction: any;
    let lastTargets = "";
    let activeObservation: any;
    const send = (message: any) => {
      if (signal.aborted || client.readyState !== WebSocket.OPEN) return;
      const value = JSON.stringify(message);
      if (value.length > 12 * 1024 * 1024 || client.bufferedAmount > 1024 * 1024)
        return closeWithTeardown(client, 1013, "browser_view_slow");
      client.send(value);
    };
    const identity = () => ({
      actorId: grant.actorId,
      leaseId: grant.actorId,
      epoch: grant.epoch,
    });
    const control = async (action: any, opSignal = signal) => {
      const result = await executions.dispatch(
        {
          op: "takeover",
          executionId: grant.entry.executionId,
          action: { ...action, ...identity() },
        },
        opSignal,
      );
      if (result.epoch) grant.epoch = result.epoch;
      opSignal.throwIfAborted();
      return result;
    };
    const human = () =>
      grant.entry.takeover?.heldBy(grant.actorId, grant.actorId, grant.epoch) === true;
    const frame = async (opSignal = signal) => {
      interaction = await control({ op: "frame", targetId: selected }, opSignal);
      send({ type: "frame", generation, ...interaction, interactive: true });
    };
    const poll = async () => {
      if (polling || signal.aborted) return;
      polling = true;
      pollDone = new Promise<void>((resolve) => {
        finishPoll = resolve;
      });
      try {
        if (!resolve(grant.token, "view"))
          return closeWithTeardown(client, 1008, "browser_access_denied");
        const status = grant.entry.session.status(grant.entry.peers.size);
        if (generation !== status.generation) {
          generation = status.generation;
          grant.epoch = undefined;
          interaction = undefined;
          activeObservation = undefined;
          stream?.abort();
          selected = undefined;
          outstanding = 0;
        }
        const leasedByYou = human();
        const state = grant.entry.takeover?.state ?? "automation";
        send({
          type: "state",
          generation,
          browser: status,
          control: state,
          canResize: grant.resize,
          canAcquire: grant.control && automationControl.canPause(grant.entry),
          authentication: grant.control
            ? authentication.prompt(grant.entry)
            : undefined,
          leasedByYou,
          leaseExpiresAt: grant.entry.takeover?.leaseExpiresAt,
          expiresAt: grant.expiresAt,
        });
        if (busy) return;
        const observation = await executions.observe(grant.entry, signal);
        if (!observation) return;
        // Start each viewer connection with a fresh list of tabs.
        const targets =
          lastTargets === ""
            ? await observation.targets(signal)
            : await observation.pollTargets(signal);
        const encoded = JSON.stringify(targets);
        if (encoded !== lastTargets) {
          lastTargets = encoded;
          send({ type: "targets", targets });
        }
        const pinned = human() && keepTarget;
        let selectedListed = targets.some((target) => target.targetId === selected);
        if (!pinned && !selectedListed) {
          selected = targets[0]?.targetId;
          selectedListed = !!selected;
          stream?.abort();
          activeObservation = undefined;
          outstanding = 0;
        }
        if (!selected) return;
        if (human()) {
          stream?.abort();
          activeObservation = undefined;
          // A full observation list can omit a live pinned target.
          const checkUnlisted = pinned && targets.length === MAX_OBSERVATION_TARGETS;
          if (!interaction && (selectedListed || checkUnlisted)) {
            busy = true;
            try {
              await frame();
            } catch (error) {
              if (selectedListed || errorCode(error) !== "browser_page_unavailable")
                throw error;
            } finally {
              busy = false;
            }
          }
        } else if (activeObservation !== observation) {
          stream?.abort();
          stream = new AbortController();
          activeObservation = observation;
          await observation.watch(
            selected,
            (value: any) => {
              if (value.error) {
                activeObservation = undefined;
                if (!human() && !busy) send({ type: "error", error: value.error });
                return;
              }
              if (human() || busy) return;
              if (outstanding) return;
              outstanding = ++sequence;
              send({
                type: "frame",
                generation,
                sequence: outstanding,
                ...value,
                interactive: false,
              });
            },
            AbortSignal.any([signal, stream.signal]),
          );
        }
      } catch (error) {
        activeObservation = undefined;
        if (!signal.aborted) send({ type: "error", error: errorCode(error) });
      } finally {
        polling = false;
        finishPoll();
      }
    };
    client.on("message", async (raw) => {
      let message: any;
      try {
        message = JSON.parse(String(raw));
        if (!message || typeof message !== "object" || Array.isArray(message))
          throw Error();
      } catch {
        closeWithTeardown(client, 1008, "browser_request_invalid");
        return;
      }
      if (message.type === "ack") {
        if (message.sequence === outstanding) outstanding = 0;
        return;
      }
      if (busy) {
        send({ type: "error", id: message.id, error: "browser_view_busy" });
        return;
      }
      if (!Number.isSafeInteger(message.id)) {
        closeWithTeardown(client, 1008, "browser_request_invalid");
        return;
      }
      busy = true;
      const opSignal = AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
      try {
        await waitForControl(pollDone, opSignal);
        if (!resolve(grant.token, "view")) throw Error("browser_access_denied");
        let result: any = {};
        let frameError: string | undefined;
        if (message.type === "authRespond") {
          if (!grant.control) throw Error("browser_control_denied");
          authentication.respond(grant.entry, message.requestId, message.response);
        } else if (message.type === "selectTarget") {
          if (typeof message.targetId !== "string" || message.targetId.length > 128)
            throw Error("browser_page_unavailable");
          const observation = await executions.observe(grant.entry, opSignal);
          if (
            !observation ||
            !(await observation.targets(opSignal)).some(
              (target) => target.targetId === message.targetId,
            )
          )
            throw Error("browser_page_unavailable");
          if (selected !== message.targetId) keepTarget = false;
          selected = message.targetId;
          stream?.abort();
          activeObservation = undefined;
          interaction = undefined;
          outstanding = 0;
          if (human()) await frame(opSignal);
        } else if (message.type === "resize") {
          if (!grant.resize || viewportOwners.get(grant.entry) !== grant)
            throw Error("browser_viewport_denied");
          if (message.generation !== generation || message.targetId !== selected)
            throw Error("browser_frame_stale");
          if (
            grant.entry.takeover &&
            grant.entry.takeover.state !== "automation" &&
            !human()
          )
            throw Error("browser_control_busy");
          result = await automationControl.run(grant.entry, opSignal, () =>
            executions.dispatch(
              {
                op: "viewport",
                ownerId: grant.ownerId,
                executionId: grant.entry.executionId,
                targetId: selected,
                width: message.width,
                height: message.height,
              },
              opSignal,
            ),
          );
          interaction = undefined;
          stream?.abort();
          activeObservation = undefined;
          outstanding = 0;
          if (human()) await frame(opSignal);
        } else {
          if (!grant.control) throw Error("browser_control_denied");
          if (["acquire", "acquire_bound"].includes(message.type)) {
            const bound =
              message.type === "acquire_bound" ||
              message.targetId !== undefined ||
              message.origin !== undefined;
            if (bound && !validViewerTarget(message))
              throw Error("browser_takeover_request_invalid");
            if (bound)
              await control(
                {
                  op: "status_bound",
                  targetId: message.targetId,
                  origin: message.origin,
                },
                opSignal,
              );
            result = await automationControl.run(grant.entry, opSignal, async () => {
              const coordinated = await automationControl.pause(grant.entry, opSignal);
              try {
                return await control(
                  {
                    op: bound ? "acquire_bound" : "acquire",
                    automationStopped: true,
                    targetId: bound ? message.targetId : selected,
                    origin: bound ? message.origin : undefined,
                  },
                  opSignal,
                );
              } catch (error) {
                if (
                  bound &&
                  coordinated &&
                  (grant.entry.takeover?.state ?? "automation") === "automation"
                ) {
                  const resumed = await automationControl
                    .resume(grant.entry, opSignal)
                    .catch((cause) => {
                      throw Error("browser_automation_resume_failed", { cause });
                    });
                  if (!resumed) throw Error("browser_automation_resume_failed");
                }
                throw error;
              }
            });
            selected = result.targetId;
            keepTarget =
              grant.entry.takeover?.resumeViewer(grant.actorId)?.bound === true;
            interaction = undefined;
            try {
              await frame(opSignal);
            } catch (error) {
              if (!keepTarget) throw error;
              frameError = errorCode(error);
            }
          } else if (message.type === "input") {
            if (
              !interaction ||
              message.frameRevision !== interaction.frameRevision ||
              message.generation !== generation ||
              message.targetId !== selected
            )
              throw Error("browser_frame_stale");
            const { action } = message;
            if (
              !action ||
              !["pointer", "text", "key", "scroll", "navigate", "reload"].includes(
                action.op,
              )
            )
              throw Error("browser_human_operation_invalid");
            const { frameRevision, origin: pageOrigin, targetId } = interaction;
            interaction = undefined;
            result = await automationControl.run(grant.entry, opSignal, () =>
              control(
                {
                  op: action.op,
                  x: action.x,
                  y: action.y,
                  deltaX: action.deltaX,
                  deltaY: action.deltaY,
                  text: action.text,
                  key: action.key,
                  modifiers: action.modifiers,
                  url: action.url,
                  frameRevision,
                  origin: pageOrigin,
                  targetId,
                },
                opSignal,
              ),
            );
            await frame(opSignal);
          } else if (message.type === "refresh") {
            interaction = undefined;
            await frame(opSignal);
          } else if (message.type === "renew")
            result = await control({ op: "renew" }, opSignal);
          else if (message.type === "release") {
            if (
              !interaction ||
              message.frameRevision !== interaction.frameRevision ||
              message.targetId !== selected
            )
              throw Error("browser_frame_stale");
            result = await automationControl.run(grant.entry, opSignal, async () => {
              await control(
                {
                  op: "confirmTarget",
                  targetId: interaction.targetId,
                  origin: interaction.origin,
                  frameRevision: interaction.frameRevision,
                },
                opSignal,
              );
              const released = await control(
                { op: "release", origin: interaction.origin },
                opSignal,
              );
              grant.epoch = undefined;
              keepTarget = false;
              interaction = undefined;
              activeObservation = undefined;
              let resumed = false;
              try {
                resumed = await automationControl.resume(grant.entry, opSignal);
              } catch {
                /* Control release is separate from host resumption. */
              }
              return { ...released, resumed };
            });
          } else throw Error("browser_human_operation_invalid");
        }
        const publicResult = { ...result };
        delete publicResult.epoch;
        delete publicResult.leaseId;
        send({ type: "result", id: message.id, result: publicResult });
        if (frameError) send({ type: "error", error: frameError });
      } catch (error) {
        send({ type: "error", id: message.id, error: errorCode(error) });
      } finally {
        busy = false;
        void poll();
      }
    });
    const timer = setInterval(() => void poll(), 1000);
    const detach = () => {
      clearInterval(timer);
      life.abort();
      stream?.abort();
      controlViewers.delete(grant);
    };
    if (grant.control) {
      controlViewers.set(grant, () => {
        client.off("close", detach);
        detach();
        grant.connections.delete(client);
        if (worker) grant.cleanup();
        client.terminate();
      });
    }
    client.once("close", detach);
    void poll();
  }
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(config.port, config.host ?? "127.0.0.1", resolve);
  });
  const port = (server.address() as AddressInfo).port;
  origin ??= `http://127.0.0.1:${port}`;
  return {
    port,
    server,
    bindWorker(entry: any) {
      if (!worker || entry.executionId !== worker)
        throw Error("browser_identity_mismatch");
      if (workerEntry === entry)
        return {
          cdpUrl: `${origin.replace(/^http/, "ws")}/execution/${references.get("cdp").token}`,
          viewerToken: references.get("view").token,
        };
      pendingViewerToken = undefined;
      pendingViewerIntent = undefined;
      rejectedViewerRelease = undefined;
      completedViewerRelease = undefined;
      workerEntry = entry;
      references.set("cdp", issue(entry, "cdp", false, Number.MAX_SAFE_INTEGER));
      references.set("view", issue(entry, "view", false, Number.MAX_SAFE_INTEGER));
      return {
        cdpUrl: `${origin.replace(/^http/, "ws")}/execution/${references.get("cdp").token}`,
        viewerToken: references.get("view").token,
      };
    },
    viewerReleaseRecovery(token: unknown) {
      if (token === undefined) return {};
      const current = references.get("view")?.token;
      if (token === pendingViewerToken) return { viewerReleasePending: true };
      const rejected =
        rejectedViewerRelease &&
        (token === rejectedViewerRelease.token ||
          token === rejectedViewerRelease.intent);
      const intent =
        current &&
        savedViewerReleaseIntent(token, current, references.get("cdp").token);
      if (pendingViewerToken && (token === current || rejected || intent))
        return {
          viewerReleasePreparing: true,
          viewerReleaseCurrentToken: current,
          viewerReleaseIntent: pendingViewerIntent,
        };
      if (rejected)
        return { viewerReleasePending: true, viewerReleaseCurrentToken: current };
      if (intent)
        return { viewerReleasePreparing: true, viewerReleaseCurrentToken: current };
      return {};
    },
    browserStarting(entry: any) {
      for (const grant of grants.values())
        if (grant.entry === entry) bindBrowser(grant);
    },
    async command(request: any, signal = AbortSignal.timeout(30_000)) {
      if (
        worker &&
        ![
          "access_confirm_stopped",
          "takeover_prepare_release",
          "takeover_release",
        ].includes(request.op)
      )
        throw Error("browser_host_operation_invalid");
      const entry = executions.get(request.executionId);
      if (!entry || entry.revoked || executions.closing)
        throw Error("browser_execution_revoked");
      if (request.op === "access_create" || request.op === "access_create_cdp") {
        const viewerRequested = request.op === "access_create";
        if (viewerRequested && releasingViewers.has(entry))
          throw Error("browser_control_busy");
        const durationMs =
          request.durationMs === undefined ? 600_000 : request.durationMs;
        if (
          !Number.isInteger(durationMs) ||
          durationMs < 1 ||
          durationMs > 1_800_000 ||
          (request.control !== undefined && typeof request.control !== "boolean") ||
          (request.resize !== undefined && typeof request.resize !== "boolean") ||
          (request.actorId !== undefined && !validViewerActor(request.actorId))
        )
          throw Error("browser_access_request_invalid");
        const viewport = viewportOwners.get(entry);
        if (
          viewerRequested &&
          request.resize &&
          viewport &&
          !(
            request.control === true &&
            request.actorId !== undefined &&
            viewport.control &&
            viewport.actorId === viewerIdentity("", request.actorId)
          )
        )
          throw Error("browser_viewport_busy");
        if (grants.size + (viewerRequested ? 2 : 1) > 2000)
          throw Error("browser_access_capacity_exceeded");
        const expiresAt = Date.now() + durationMs;
        const agent = issue(entry, "cdp", false, expiresAt);
        const cdp = {
          executionId: entry.executionId,
          cdpUrl: `${origin.replace(/^http/, "ws")}/execution/${agent.token}`,
          expiresAt,
        };
        if (!viewerRequested) return cdp;
        const viewer = issue(
          entry,
          "view",
          request.control === true,
          expiresAt,
          request.resize === true,
          request.actorId,
        );
        if (viewer.resize && !viewport) viewportOwners.set(entry, viewer);
        const viewerRevision = randomUUID();
        viewerRevisions.set(entry, viewerRevision);
        return {
          ...cdp,
          viewerUrl: `${origin}/view#${viewer.token}`,
          viewerRevision,
        };
      }
      if (worker && request.op === "takeover_prepare_release") {
        signal.throwIfAborted();
        if (request.intentToken !== undefined) {
          if (
            !validViewerReleaseIntent(
              request.intentToken,
              references.get("view").token,
              references.get("cdp").token,
            )
          )
            throw Error("browser_access_request_invalid");
          if (rejectedViewerRelease?.intent === request.intentToken)
            return { viewerToken: rejectedViewerRelease.token };
          if (pendingViewerIntent && pendingViewerIntent !== request.intentToken)
            throw Error("browser_viewer_release_in_progress");
          pendingViewerIntent = request.intentToken;
        }
        pendingViewerToken ??= randomBytes(32).toString("hex");
        return { viewerToken: pendingViewerToken };
      }
      if (
        request.op === "takeover_release" ||
        request.op === "takeover_release_if_current"
      ) {
        if (worker && !validWorkerViewerToken(request.viewerToken))
          throw Error("browser_access_request_invalid");
        if (request.op === "takeover_release_if_current")
          checkViewerRevision(
            request.expectedViewerRevision,
            viewerRevisions.get(entry),
          );
        return releaseViewers(
          entry,
          request.viewerToken,
          signal,
          request.reportRejectedViewerToken === true,
        );
      }
      if (request.op === "access_revoke") {
        viewerRevisions.delete(entry);
        for (const grant of grants.values()) if (grant.entry === entry) grant.cleanup();
        return { revoked: true };
      }
      if (request.op === "access_confirm_stopped") {
        if (request.automationStopped !== true)
          throw Error("browser_automation_stop_required");
        automationControl.confirm(entry);
        return { confirmed: true };
      }
      throw Error("browser_access_request_invalid");
    },
    async stop() {
      for (const grant of grants.values()) grant.cleanup();
      for (const client of viewers.clients) client.terminate();
      cdp.close();
      viewers.close();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
