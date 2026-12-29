import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer, request as httpRequest, STATUS_CODES } from "node:http";
import type { AddressInfo } from "node:net";
import { pipeline, Transform, Writable } from "node:stream";
import { isDeepStrictEqual } from "node:util";
import WebSocket, { createWebSocketStream, WebSocketServer } from "ws";
import {
  checkViewerRevision,
  validViewerActor,
  validViewerRevision,
  validWorkerViewerToken,
  viewerIdentity,
} from "./access-server.js";
import { waitForControl } from "./automation-control.js";
import { mapBounded } from "./concurrency.js";
import {
  createHostForwarding,
  executionRequestTimeout,
  forwardControllerRequest,
  forwardControllerViewer,
} from "./controller-forwarding.js";
import {
  type ControllerGrant,
  createGrantRegistry,
  type GrantConnection,
} from "./controller-grants.js";
import { createExecutionJournal } from "./execution-journal.js";
import { MAX_FILE_BYTES } from "./files.js";
import type { StorageAdapter } from "./host-client.js";
import { isSanitizedStartupError, WorkerCleanupFailure } from "./lifecycle-errors.js";
import { validProfileId } from "./local-profiles.js";
import type {
  ExecutionOwner,
  ExecutionOwnership,
  ManagedBackend,
  ManagedWorker,
} from "./managed-backend.js";
import {
  CONTROL_TIMEOUT_MS,
  type ControlPeer,
  createNetworkHostControl,
} from "./network-control.js";
import { normalizeAllowedDomains } from "./network-policy.js";
import type { createProfileStore } from "./profile-store.js";
import { MAX_ARCHIVE_BYTES } from "./profiles.js";
import { createSerialWork } from "./serial-work.js";
import type { SessionStatus } from "./session.js";
import { createWorkerAdmission, type WorkerSlot } from "./worker-admission.js";
import {
  LEGACY_WORKER_PROTOCOL,
  savedViewerReleaseIntent,
  validViewerReleaseIntent,
  viewerReleaseIntentToken,
  WORKER_PROTOCOL,
  type WorkerStatus,
  type WorkerViewerReleaseResult,
  workerIdleProtection,
} from "./worker-protocol.js";
import { closeWithTeardown, onProtectedUpgrade } from "./ws-upgrade.js";

export interface ExecutionBinding {
  executionId: string;
  incarnation: string;
  allowedDomains: string[];
  profileId?: string;
  profileAcquired?: boolean;
  storageMode?: "host" | "volume";
  storage?: StorageAdapter;
  storagePeer?: ControlPeer;
  storageDisconnect?: () => void;
  storageConnection?: { close(): void };
  volumeAdapter?: StorageAdapter & { close(): Promise<void> };
  worker?: ManagedWorker;
  starting?: Promise<ManagedWorker>;
  endpoint?: { cdpUrl: string; viewerToken: string };
  life: AbortController;
  revoked: boolean;
  confirmedCommit?: { incarnation: string; result: Record<string, unknown> };
  host?: ControlPeer;
  registeredAt: number;
  lastActivityAt: number;
  phase: string;
  revision: number;
  persisted?: Promise<void>;
  pendingRecordData?: Record<string, unknown>;
  slot?: WorkerSlot;
  creation?: { abort: AbortController; waiters: Map<AbortSignal, Access> };
  creationFailure?: unknown;
  stopConfirmed?: boolean;
  finalResult?: any;
  recoveryError?: string;
  recoveryAttempts?: number;
  recoveryRetryAt?: number;
  recovered?: boolean;
  generation?: string;
  workerProtocol?: string;
  viewerReplacementSupported?: boolean;
  viewerRevision?: string;
  viewerReleasePending?: true;
  viewerReleasePreparing?: true;
  viewerReleasePreviousToken?: string;
  cleanupUnconfirmed?: boolean;
  recoveryPersistPending?: boolean;
  fencePending?: boolean;
  protocolUnverified?: boolean;
  workerDisappearing?: boolean;
  infrastructureOnly?: boolean;
  checkedAt?: number;
  idleProtection?: string;
  launchMode?: string;
  displayReady?: boolean;
  statusError?: string;
  reclaimReason?: "idle" | "maximum-lifetime" | "orphan" | "host-finish";
}
type AccessConnection = GrantConnection;
type Access = ControllerGrant<ExecutionBinding>;
export interface ControllerOptions {
  backend: ManagedBackend;
  /** Retained, private storage; exactly one controller may own this directory. */
  profileStore?: Awaited<ReturnType<typeof createProfileStore>>;
  stateDirectory?: string;
  ownership?: ExecutionOwnership;
  replicas?: number;
  peerPort?: number;
  peerHost?: string;
  installationId?: string;
  port?: number;
  host?: string;
  controlPort?: number;
  controlHost?: string;
  publicOrigin?: string;
  /** Optional credential for direct CDP sessions at the controller root. */
  directCdpToken?: string;
  viewerOrigins?: string[];
  launchMode?: import("./launch-mode.js").BrowserLaunchMode;
  creationTimeoutMs?: number;
  maxWorkers?: number;
  maxPending?: number;
  maxQueued?: number;
  maxExecutionMs?: number;
  idleRegistrationMs?: number;
  reconciliationMs?: number;
  onConnectionEvent?: (event: {
    type: "registration" | "cdp-connection" | "cdp-close";
    executionId?: string;
    elapsedMs: number;
    error?: string;
    httpStatus?: number;
    closeCode?: number;
  }) => void;
  onWorkerEvent?: (event: {
    type: "creating" | "ready" | "failed" | "removed" | "recovery-blocked" | "fenced";
    executionId: string;
    incarnation: string;
    elapsedMs?: number;
    startingPersistMs?: number;
    backendReadyMs?: number;
    workerRegisterMs?: number;
    publishReadyMs?: number;
    backendReadyToPublishMs?: number;
    error?: string;
  }) => void;
  authenticateHost?: Parameters<typeof createNetworkHostControl>[0]["authenticateHost"];
  /** Reserved for future agent identity validation; every protected route crosses this seam. */
  authorizeAccess?: (
    executionId: string,
    request: import("node:http").IncomingMessage,
  ) => Promise<void>;
}

/** Single-controller temporary executions; infrastructure and worker addresses stay behind this interface. */
export async function createController(options: ControllerOptions) {
  const executionIdPattern =
    /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
  const connectionEvent = (
    event: Parameters<NonNullable<ControllerOptions["onConnectionEvent"]>>[0],
  ) => {
    try {
      options.onConnectionEvent?.(event);
    } catch {}
  };
  const bindings = new Map<string, ExecutionBinding>();
  const grants = createGrantRegistry<ExecutionBinding>();
  const storageAttachments = new Set<ExecutionBinding>();
  const finished = new Set<string>();
  const rememberFinished = (id: string) => {
    finished.add(id);
    if (finished.size > 65536) finished.delete(finished.values().next().value);
  };
  let journal: ExecutionOwnership["journal"] | undefined;
  const ownership = options.ownership;
  const scopedCapability = (id: string, token: string, separator: "/" | ".") =>
    ownership ? `${id}${separator}${token}` : token;
  const supportedProtocol = (protocol: unknown) =>
    protocol === WORKER_PROTOCOL || (!ownership && protocol === LEGACY_WORKER_PROTOCOL);
  const forwarding = createHostForwarding();
  if ((options.replicas ?? 1) > 1 && options.profileStore)
    throw Error("browser_profile_store_replicas_unsupported");
  const capacityLimits = {
    maxWorkers: options.maxWorkers ?? 8,
    maxPending: options.maxPending ?? 2,
    maxQueued: options.maxQueued ?? 32,
    creationTimeoutMs: options.creationTimeoutMs ?? 90000,
  };
  const admission = createWorkerAdmission(capacityLimits);
  const directCdpToken = options.directCdpToken;
  if (directCdpToken !== undefined && !/^[A-Za-z0-9_-]{32,256}$/.test(directCdpToken))
    throw Error("browser_direct_cdp_token_invalid");
  const directCdpDigest = directCdpToken
    ? createHash("sha256").update(directCdpToken).digest()
    : undefined;
  const directCdpExecutions = new Set<string>();
  const maxExecutionMs = options.maxExecutionMs ?? 3600000;
  const deadline = (binding: ExecutionBinding) => binding.registeredAt + maxExecutionMs;
  const expired = (binding: ExecutionBinding) => Date.now() >= deadline(binding);
  function accessEnded(binding: ExecutionBinding, grant?: Access) {
    return (
      closing ||
      binding.revoked ||
      expired(binding) ||
      grant?.life.signal.aborted ||
      (grant?.expiresAt !== undefined && Date.now() >= grant.expiresAt)
    );
  }
  function requireLiveAccess(binding: ExecutionBinding, grant?: Access) {
    if (accessEnded(binding, grant)) throw Error("browser_execution_revoked");
  }
  const idleRegistrationMs = options.idleRegistrationMs ?? 900000;
  const reconciliationMs = options.reconciliationMs ?? 1000;
  for (const duration of [maxExecutionMs, idleRegistrationMs, reconciliationMs])
    if (!Number.isSafeInteger(duration) || duration < 1 || duration > 2147483647)
      throw Error("browser_controller_deadline_invalid");
  const profileLeases = new Map<string, { executionId: string; incarnation: string }>();
  const retiredVolumes = new Map<
    string,
    NonNullable<ExecutionBinding["volumeAdapter"]>
  >();
  function closeRetiredVolume(profileId: string) {
    const adapter = retiredVolumes.get(profileId);
    return adapter?.close().then(() => {
      if (retiredVolumes.get(profileId) === adapter) retiredVolumes.delete(profileId);
    });
  }
  let recoveredProfiles = false;
  let recovering: Promise<ManagedWorker[]> | undefined;
  const localLease = (lease: { executionId: string; incarnation: string }) => {
    const binding = bindings.get(lease.executionId);
    return (
      binding?.incarnation === lease.incarnation &&
      (!binding.recovered || binding.phase === "registered")
    );
  };
  const recoverProfiles = async (profileId?: string, owningExecutionId?: string) => {
    if (ownership) return;
    const leases = profileId
      ? [profileLeases.get(profileId)].filter(Boolean)
      : [...profileLeases.values()];
    if (recoveredProfiles && !leases.some((lease) => !localLease(lease)))
      return Promise.resolve();
    if (!options.backend.list) throw Error("browser_profile_leases_unavailable");
    // Share discovery, while finalization stays in each execution's own operation.
    const workers = await (recovering ??= options.backend
      .list(AbortSignal.timeout(30000))
      .finally(() => {
        recovering = undefined;
      }));
    const recovered = new Map<string, ManagedWorker>();
    for (const worker of workers) {
      if (
        !worker.profileId ||
        worker.infrastructureOnly ||
        finished.has(worker.executionId)
      )
        continue;
      if (!validProfileId(worker.profileId) || recovered.has(worker.profileId))
        throw Error("browser_profile_lease_recovery_failed");
      recovered.set(worker.profileId, worker);
    }
    for (const [id, worker] of recovered) {
      const lease = profileLeases.get(id);
      if (lease && localLease(lease) && lease.incarnation !== worker.incarnation)
        throw Error("browser_profile_lease_recovery_failed");
    }
    for (const [id, lease] of profileLeases) {
      if (profileId && id !== profileId) continue;
      const binding = bindings.get(lease.executionId);
      if (!localLease(lease) && binding?.recovered && !recovered.has(id)) {
        const remainder = workers.find(
          (worker) =>
            worker.infrastructureOnly &&
            worker.executionId === binding.executionId &&
            worker.incarnation === binding.incarnation,
        );
        const finish = { op: "finalize", executionId: binding.executionId };
        const cleanup = async () => {
          const current = bindings.get(binding.executionId);
          if (current !== binding) return;
          adoptRecoveredWorker(binding, remainder);
          confirmTerminatedWorker(binding);
          binding.phase = "cleanup-pending";
          await dispatch(finish);
        };
        if (binding.executionId === owningExecutionId) await cleanup();
        else await serializeExecution(binding.executionId, cleanup);
      }
    }
    // Only a successful authoritative read can release recovered occupancy.
    for (const [id, lease] of profileLeases)
      if ((!profileId || id === profileId) && !localLease(lease))
        profileLeases.delete(id);
    for (const [id, worker] of recovered) {
      const lease = profileLeases.get(id);
      if (!lease) profileLeases.set(id, worker);
    }
    recoveredProfiles = true;
  };
  let closing = false;
  let stopped = false;
  let stopping: Promise<void> | undefined;
  let origin = options.publicOrigin;
  if (
    origin &&
    (!/^https?:$/.test(new URL(origin).protocol) || new URL(origin).origin !== origin)
  )
    throw Error("browser_access_origin_invalid");
  if (
    !origin &&
    options.host &&
    !["127.0.0.1", "localhost", "::1"].includes(options.host)
  )
    throw Error("browser_access_origin_required");
  if ((options.viewerOrigins?.length ?? 0) > 8)
    throw Error("browser_access_origin_invalid");
  for (const value of options.viewerOrigins ?? []) {
    const url = new URL(value);
    if (url.origin !== value || !["http:", "https:"].includes(url.protocol))
      throw Error("browser_access_origin_invalid");
  }
  function persist(
    binding: ExecutionBinding,
    mode: "lifecycle" | "recovery-attempt" | "read-endpoint" = "lifecycle",
  ) {
    if (!journal) return Promise.resolve();
    const savedGrants = grants
      .listForBinding(binding)
      .map(({ token, kind, control, resize, actorId, expiresAt }) => ({
        token,
        kind,
        control,
        resize,
        actorId,
        expiresAt,
      }));
    const data = {
      profileId: binding.profileId,
      profileAcquired: binding.profileAcquired,
      storageMode: binding.storageMode,
      infrastructureOnly: binding.infrastructureOnly,
      incarnation: binding.incarnation,
      allowedDomains: binding.allowedDomains,
      registeredAt: binding.registeredAt,
      lastActivityAt: binding.lastActivityAt,
      phase: binding.phase,
      stopConfirmed: binding.stopConfirmed,
      finalResult: binding.finalResult
        ? {
            stopped: binding.finalResult.stopped,
            ...finalizationDetails(binding.finalResult),
          }
        : undefined,
      confirmedCommit: binding.confirmedCommit,
      generation: binding.generation,
      workerProtocol: binding.workerProtocol ?? WORKER_PROTOCOL,
      viewerRevision: binding.viewerRevision,
      viewerReleasePending: binding.viewerReleasePending,
      viewerReleasePreparing: binding.viewerReleasePreparing,
      viewerReleasePreviousToken: binding.viewerReleasePreviousToken,
      viewerReleaseGrants: binding.viewerReleasePending
        ? savedGrants.filter((grant) => grant.kind === "view")
        : undefined,
      cleanupUnconfirmed: binding.cleanupUnconfirmed,
      recoveryAttempts: binding.recoveryAttempts,
      recoveryError: binding.recoveryError,
      reclaimReason: binding.reclaimReason,
      endpoint: binding.endpoint,
      workerId: binding.worker?.id,
      grants: binding.viewerReleasePending
        ? savedGrants.filter((grant) => grant.kind === "cdp")
        : savedGrants,
    };
    const write = async () => {
      // Unknown compatibility must retain the last published binding for rollback.
      const recordData =
        mode === "recovery-attempt" && binding.revision
          ? {
              ...(await journal.read(binding.executionId)).data,
              recoveryAttempts: data.recoveryAttempts,
            }
          : data;
      const reread = async () => {
        const record = await journal.read(binding.executionId).catch((error) => {
          if (error?.code === "ENOENT") return undefined;
          throw error;
        });
        if (!record) {
          if (binding.revision === 0) binding.pendingRecordData = undefined;
          return 0;
        }
        if (
          [recordData, binding.pendingRecordData].some(
            (data) =>
              data && isDeepStrictEqual(record.data, JSON.parse(JSON.stringify(data))),
          )
        ) {
          binding.revision = record.revision;
          binding.pendingRecordData = undefined;
        }
        return record.revision;
      };
      if (binding.pendingRecordData) {
        if ((await reread()) !== binding.revision)
          throw Error("browser_execution_record_changed");
        binding.pendingRecordData = undefined;
      }
      if (
        ownership &&
        (bindings.get(binding.executionId) !== binding ||
          !ownership.owns(binding.executionId))
      )
        throw Error("browser_controller_fenced");
      try {
        const record = binding.revision
          ? await journal.update(
              binding.executionId,
              binding.revision,
              recordData,
              mode === "read-endpoint" ? mode : undefined,
            )
          : await journal.create(binding.executionId, recordData);
        binding.revision = record.revision;
        binding.pendingRecordData = undefined;
      } catch (error) {
        binding.pendingRecordData = recordData;
        try {
          await reread();
        } catch {
          // Unknown disk state cannot confirm this write.
        }
        throw error;
      }
    };
    binding.persisted = (binding.persisted ?? Promise.resolve()).then(write, write);
    return binding.persisted;
  }
  const assets = new Map([
    ["/view", ["index.html", "text/html"]],
    ["/viewer.js", ["browser-viewer.js", "text/javascript"]],
    ["/viewer.css", ["viewer.css", "text/css"]],
  ]);
  const handleAgent = async (req, res, forwarded = false) => {
    const life = new AbortController();
    res.once("close", () => {
      if (!res.writableEnded) life.abort();
    });
    let grant: Access;
    try {
      res.setHeader("cache-control", "no-store");
      res.setHeader("referrer-policy", "no-referrer");
      res.setHeader("x-content-type-options", "nosniff");
      res.setHeader(
        "content-security-policy",
        `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' blob: data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'self' ${(options.viewerOrigins ?? []).join(" ")}`,
      );
      if (req.url === "/health") {
        res.writeHead(closing ? 503 : 204).end();
        return;
      }
      if (await routeAgent(req, res, undefined, forwarded)) return;
      if (!allowedOrigin(req)) {
        res.writeHead(403).end();
        return;
      }
      const asset = assets.get(req.url);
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
  const allowedOrigin = (req) =>
    !req.headers.origin ||
    req.headers.origin === origin ||
    (options.viewerOrigins ?? []).includes(req.headers.origin);
  function revokeExecution(binding: ExecutionBinding) {
    binding.revoked = true;
    binding.life.abort();
    grants.revokeBinding(binding);
  }
  function issue(
    binding: ExecutionBinding,
    kind: Access["kind"],
    durationMs?: number,
    control = false,
    resize = false,
    actorId?: string,
    restored?: { token: string; expiresAt?: number },
  ) {
    if (!restored && expired(binding)) throw Error("browser_execution_revoked");
    return grants.issue(binding, kind, deadline(binding), {
      durationMs,
      control,
      resize,
      actorId,
      restored,
    });
  }
  async function access(
    grant: Access | undefined,
    kind: Access["kind"],
    request,
    skipAuthorize = false,
  ): Promise<Access | undefined> {
    if (
      !grant ||
      grant.kind !== kind ||
      (kind === "view" && grant.binding.viewerReleasePending) ||
      (request.executionId && request.executionId !== grant.binding.executionId) ||
      accessEnded(grant.binding, grant) ||
      !allowedOrigin(request)
    )
      return;
    if (!skipAuthorize) {
      try {
        await options.authorizeAccess?.(grant.binding.executionId, request);
      } catch {
        throw Error("browser_access_denied");
      }
    }
    if (
      accessEnded(grant.binding, grant) ||
      (kind === "view" && grant.binding.viewerReleasePending)
    )
      return;
    return grant;
  }
  const endpoint = (binding: ExecutionBinding) => {
    let grant = grants
      .listForBinding(binding)
      .find((grant) => grant.kind === "cdp" && !grant.expiresAt);
    grant ??= issue(binding, "cdp");
    return {
      protocol: "browser-sandbox.host/v1",
      wsEndpoint: `${origin.replace(/^http/, "ws")}/execution/${scopedCapability(binding.executionId, grant.token, "/")}`,
    };
  };
  const event = (
    binding: Pick<ExecutionBinding, "executionId" | "incarnation">,
    type: Parameters<NonNullable<ControllerOptions["onWorkerEvent"]>>[0]["type"],
    extra = {},
  ) => {
    try {
      options.onWorkerEvent?.({
        type,
        executionId: binding.executionId,
        incarnation: binding.incarnation,
        ...extra,
      });
    } catch {}
  };
  function workerStorage(
    binding: ExecutionBinding,
    worker: ManagedWorker,
    adapter: StorageAdapter,
  ): StorageAdapter {
    return {
      load: (signal) => adapter.load(signal),
      save: (signal) => adapter.save(signal),
      async commit(result, signal) {
        await ownership?.assertOwned(binding.executionId);
        const confirmation = await adapter.commit(result, signal);
        const archive = result.archive as { sha256?: unknown } | undefined;
        if (
          binding.profileId &&
          /^[a-f0-9]{64}$/.test(confirmation?.confirmedSha) &&
          confirmation.confirmedSha === archive?.sha256 &&
          bindings.get(binding.executionId) === binding &&
          binding.incarnation === worker.incarnation &&
          binding.worker === worker
        ) {
          const commit = {
            incarnation: worker.incarnation,
            result: finalizationDetails(result),
          };
          if (!validConfirmedCommit(commit, binding.incarnation))
            throw Error("browser_profile_archive_invalid");
          binding.confirmedCommit = commit;
          await persist(binding);
        }
        return confirmation;
      },
    };
  }
  function finalizationResult(binding: ExecutionBinding, result: any) {
    if (binding.profileId && result.status === "absent") {
      if (binding.confirmedCommit?.incarnation !== binding.incarnation) {
        binding.recoveryError = "browser_profile_finalization_lost";
        throw Error(binding.recoveryError);
      }
      result = { ...binding.confirmedCommit.result, stopped: true };
    }
    if (result.stopped !== true) throw Error("browser_worker_stop_unconfirmed");
    return result;
  }
  function confirmTerminatedWorker(binding: ExecutionBinding) {
    if (binding.stopConfirmed) {
      binding.cleanupUnconfirmed = false;
      return;
    }
    if (
      binding.cleanupUnconfirmed ||
      (!binding.endpoint && binding.reclaimReason !== "orphan")
    ) {
      binding.finalResult = { stopped: true, used: false };
    } else if (binding.confirmedCommit?.incarnation === binding.incarnation) {
      binding.finalResult = finalizationResult(binding, { status: "absent" });
    } else {
      binding.finalResult = { stopped: true, used: true, graceful: false };
      if (binding.profileId)
        binding.recoveryError = "browser_profile_finalization_lost";
    }
    binding.stopConfirmed = true;
    binding.cleanupUnconfirmed = false;
  }
  function automationCallbacks(binding: ExecutionBinding) {
    const invoke = async (
      operation: string,
      executionId: string,
      signal?: AbortSignal,
    ) => {
      if (!binding.host || binding.host.signal.aborted)
        throw Error("browser_automation_unavailable");
      await ownership?.assertOwned(binding.executionId);
      await binding.host.callback(operation, { executionId }, signal);
    };
    return {
      pause: (id: string, signal?: AbortSignal) => invoke("pause", id, signal),
      resume: (id: string, signal?: AbortSignal) => invoke("resume", id, signal),
    };
  }
  function bindStorage(binding: ExecutionBinding) {
    if (!binding.profileId && binding.storageMode !== "host") return;
    if (binding.storageMode === "host") {
      const call = (op: string, payload: unknown, signal?: AbortSignal) => {
        if (!binding.storagePeer || binding.storagePeer.signal.aborted)
          throw Error("browser_storage_disconnected");
        return binding.storagePeer.callback(
          op,
          { executionId: binding.executionId, payload },
          signal,
        );
      };
      binding.storage = {
        load: (signal) => call("load", undefined, signal),
        save: (signal) => call("save", undefined, signal),
        commit: (payload, signal) => call("commit", payload, signal),
      };
    } else {
      if (!options.profileStore) throw Error("browser_profile_storage_unavailable");
      binding.storage = binding.volumeAdapter = options.profileStore.open(
        binding.profileId,
      );
    }
  }
  function checkHostStorageCapacity(binding?: ExecutionBinding) {
    if (
      (!binding || !storageAttachments.has(binding)) &&
      storageAttachments.size >= 2000
    )
      throw Error("browser_access_capacity_exceeded");
  }
  function bindHostStorage(binding: ExecutionBinding, peer: ControlPeer) {
    if (peer.signal.aborted) throw Error("browser_storage_disconnected");
    if (binding.storagePeer === peer) return;
    binding.storageDisconnect?.();
    if (!binding.storage) bindStorage(binding);
    binding.storagePeer = peer;
    storageAttachments.add(binding);
    const disconnect = () => {
      peer.signal.removeEventListener("abort", disconnect);
      if (binding.storagePeer !== peer) return;
      binding.storageConnection?.close();
      binding.storageConnection = undefined;
      binding.storagePeer = undefined;
      binding.storageDisconnect = undefined;
      if (!binding.profileId) binding.storage = undefined;
      storageAttachments.delete(binding);
    };
    binding.storageDisconnect = disconnect;
    peer.signal.addEventListener("abort", disconnect, { once: true });
  }
  async function attachWorkerStorage(binding: ExecutionBinding, signal?: AbortSignal) {
    if (!binding.storage) return;
    binding.storageConnection?.close();
    binding.storageConnection = await binding.worker.runtime.attachStorage(
      {
        executionId: binding.executionId,
        profileId: binding.profileId,
        allowedDomains: binding.allowedDomains,
        storage: binding.profileId ? true : undefined,
      },
      workerStorage(binding, binding.worker, binding.storage),
      binding.storageMode === "host" && binding.storagePeer
        ? AbortSignal.any([binding.storagePeer.signal, ...(signal ? [signal] : [])])
        : signal,
    );
  }
  async function fenceRecoveredWorker(
    binding: ExecutionBinding,
    worker: ManagedWorker,
    allowRevoked: boolean,
    signal = AbortSignal.timeout(15000),
  ) {
    if (!ownership) return;
    try {
      await options.backend.fence?.(
        worker,
        ownership.epoch(binding.executionId),
        signal,
        binding.stopConfirmed,
      );
    } catch (error) {
      if (!allowRevoked || errorCode(error) !== "browser_execution_revoked")
        throw error;
    }
    binding.fencePending = false;
  }
  async function verifyRecoveredWorkerProtocol(
    binding: ExecutionBinding,
    worker: ManagedWorker,
    allowRevoked: boolean,
    signal?: AbortSignal,
  ) {
    try {
      const status = await readWorkerStatus(worker, signal);
      if (!supportedProtocol(status.protocol)) {
        binding.recoveryError = binding.statusError =
          "browser_worker_protocol_unsupported";
        throw Error("browser_worker_protocol_unsupported");
      }
      binding.protocolUnverified = false;
    } catch (error) {
      if (
        !allowRevoked ||
        !supportedProtocol(binding.workerProtocol) ||
        errorCode(error) !== "browser_execution_revoked"
      )
        throw error;
      binding.protocolUnverified = false;
    }
  }
  async function refreshRecoveredWorker(
    binding: ExecutionBinding,
    signal: AbortSignal,
  ) {
    if (!options.backend.list) return binding.worker;
    const workers = await options.backend.list(signal);
    try {
      const worker = workers.find(
        (item) =>
          item.executionId === binding.executionId &&
          item.incarnation === binding.incarnation,
      );
      adoptRecoveredWorker(binding, worker);
      return worker;
    } finally {
      closeUnusedDiscovery(workers);
    }
  }
  function closeWorkerChannel(worker?: ManagedWorker) {
    if (!worker || worker.stopped || worker.infrastructureOnly) return;
    if (worker.closeChannel) {
      worker.closeChannel();
      return;
    }
    let runtime: ManagedWorker["runtime"];
    try {
      runtime = worker.runtime;
    } catch (error) {
      if (error.message !== "browser_worker_not_ready") throw error;
      return;
    }
    runtime?.close?.();
  }
  function adoptRecoveredWorker(binding: ExecutionBinding, worker?: ManagedWorker) {
    if (worker && ownership && !worker.stopped && !worker.infrastructureOnly)
      worker.runtime.setEpoch?.(
        ownership.epoch(binding.executionId),
        ownership.lookup(binding.executionId)?.uid,
      );
    if (
      worker &&
      (worker.profileId !== binding.profileId ||
        (binding.worker &&
          binding.worker.id !== worker.id &&
          !worker.infrastructureOnly))
    )
      throw Error("browser_worker_ownership_mismatch");
    if (binding.worker === worker) return;
    binding.storageConnection?.close();
    binding.storageConnection = undefined;
    closeWorkerChannel(binding.worker);
    binding.worker = worker;
    binding.starting = worker ? Promise.resolve(worker) : undefined;
  }
  function closeUnusedDiscovery(workers: ManagedWorker[]) {
    const live = new Set([...bindings.values()].map((binding) => binding.worker?.id));
    for (const worker of workers) if (!live.has(worker.id)) closeWorkerChannel(worker);
  }
  const readWorkerStatus = async (
    worker: ManagedWorker,
    signal?: AbortSignal,
    releaseViewerToken?: string,
  ) => {
    const status = await worker.runtime.request<WorkerStatus>(
      { op: "worker_status", executionId: worker.executionId, releaseViewerToken },
      { signal, timeoutMs: 10000 },
    );
    const binding = bindings.get(worker.executionId);
    if (binding && binding.worker === worker) {
      binding.launchMode = status?.launchMode;
      binding.displayReady = status?.displayReady;
    }
    return status;
  };
  async function checkGeneration(binding: ExecutionBinding, signal?: AbortSignal) {
    const status = await readWorkerStatus(binding.worker, signal);
    if (!supportedProtocol(status?.protocol))
      throw Error("browser_worker_protocol_unsupported");
    if (!status.session || typeof status.session.state !== "string")
      throw Error("browser_worker_status_invalid");
    if (
      binding.generation &&
      (status.session.generation !== binding.generation ||
        ["lost", "stopped", "expired"].includes(status.session.state))
    ) {
      binding.recoveryError = "browser_session_lost";
      revokeExecution(binding);
      binding.phase = "recovery-required";
      await persist(binding);
      throw Error("browser_session_lost");
    }
    if (
      !binding.generation &&
      ["live", "retained"].includes(status.session.state) &&
      typeof status.session.generation === "string"
    ) {
      binding.generation = status.session.generation;
      await persist(binding);
    }
    return status;
  }
  async function removeWorker(worker: ManagedWorker, signal: AbortSignal) {
    let failure: unknown;
    try {
      await options.backend.remove(worker, signal);
    } catch (error) {
      failure = error;
    }
    try {
      closeWorkerChannel(worker);
    } catch (error) {
      failure = failure ? new WorkerCleanupFailure(failure, error) : error;
    }
    if (failure) throw failure;
  }
  async function ensureWorker(grant: Access, signal: AbortSignal) {
    const { binding } = grant;
    signal.throwIfAborted();
    if (ownership && !ownership.owns(binding.executionId))
      throw Error("browser_controller_fenced");
    requireLiveAccess(binding, grant);
    if (binding.profileAcquired === false) throw Error("browser_profile_busy");
    if (binding.creation?.abort.signal.aborted) {
      await waitForControl(
        binding.starting.catch(() => {}),
        signal,
      );
      return ensureWorker(grant, signal);
    }
    if (
      binding.cleanupUnconfirmed ||
      binding.creationFailure instanceof WorkerCleanupFailure
    )
      throw binding.creationFailure ?? Error("browser_worker_cleanup_unconfirmed");
    if (binding.worker && !binding.endpoint)
      throw binding.creationFailure ?? Error("browser_worker_cleanup_unconfirmed");
    if ((binding.creation?.waiters.size ?? 0) >= 64)
      throw Error("browser_worker_waiters_full");
    binding.lastActivityAt = Date.now();
    if (binding.worker && binding.generation) await checkGeneration(binding, signal);
    if (!binding.starting && binding.worker && binding.endpoint) {
      await persist(binding);
      signal.throwIfAborted();
      requireLiveAccess(binding, grant);
      binding.creationFailure = undefined;
      binding.starting = Promise.resolve(binding.worker);
    }
    if (!binding.starting) {
      const attempt = {
        abort: new AbortController(),
        waiters: new Map<AbortSignal, Access>(),
      };
      binding.creation = attempt;
      binding.recovered = false;
      binding.creationFailure = undefined;
      binding.incarnation = randomUUID();
      binding.workerProtocol = WORKER_PROTOCOL;
      const queuedSignal = AbortSignal.any([binding.life.signal, attempt.abort.signal]);
      const startedAt = performance.now();
      event(binding, "creating");
      const starting = (async () => {
        let startingPersistMs: number;
        let backendStartedAt: number;
        let backendReadyAt: number;
        let workerRegisterMs: number;
        try {
          binding.slot = await admission.acquire(queuedSignal);
          const creationSignal = AbortSignal.any([queuedSignal, binding.slot.signal]);
          const checkCreation = () => {
            creationSignal.throwIfAborted();
            for (const [signal, waiter] of attempt.waiters) {
              if (!signal.aborted && !accessEnded(binding, waiter)) return;
            }
            throw Error("browser_execution_revoked");
          };
          checkCreation();
          binding.phase = "starting";
          const persistStartedAt = performance.now();
          await persist(binding);
          startingPersistMs = performance.now() - persistStartedAt;
          checkCreation();
          backendStartedAt = performance.now();
          const worker = await options.backend.create(
            {
              executionId: binding.executionId,
              incarnation: binding.incarnation,
              profileId: binding.profileId,
              allowedDomains: binding.allowedDomains,
              automation: binding.host ? automationCallbacks(binding) : undefined,
            },
            creationSignal,
          );
          backendReadyAt = performance.now();
          binding.worker = worker;
          worker.runtime.setEpoch?.(
            ownership?.epoch(binding.executionId),
            ownership?.lookup(binding.executionId)?.uid,
          );
          checkCreation();
          const registerStartedAt = performance.now();
          const result = await worker.runtime.request<{
            cdpUrl: string;
            viewerToken: string;
            viewerReplacementSupported?: boolean;
          }>(
            {
              op: "register",
              executionId: binding.executionId,
              profileId: binding.profileId,
              storage: binding.profileId ? true : undefined,
              allowedDomains: binding.allowedDomains,
            },
            { signal: creationSignal },
          );
          workerRegisterMs = performance.now() - registerStartedAt;
          checkCreation();
          await attachWorkerStorage(binding, creationSignal);
          checkCreation();
          binding.slot.ready();
          const { viewerReplacementSupported, ...endpoint } = result;
          binding.endpoint = endpoint;
          binding.viewerReplacementSupported = viewerReplacementSupported === true;
        } catch (operation) {
          let failure = operation;
          binding.cleanupUnconfirmed =
            operation instanceof WorkerCleanupFailure ||
            operation?.message?.startsWith("browser_worker_cleanup_unconfirmed");
          if (binding.worker) {
            try {
              await removeWorker(binding.worker, AbortSignal.timeout(30000));
              binding.worker = undefined;
            } catch (cleanup) {
              binding.cleanupUnconfirmed = true;
              failure = new WorkerCleanupFailure(operation, cleanup);
            }
          }
          binding.endpoint = undefined;
          binding.generation = undefined;
          binding.phase = binding.cleanupUnconfirmed
            ? "recovery-required"
            : "registered";
          if (binding.cleanupUnconfirmed) binding.slot?.retain();
          else {
            binding.slot?.release();
            binding.slot = undefined;
          }
          await persist(binding);
          throw failure;
        }
        // The active write can commit even if its response is lost. Cancellation here
        // must leave the exact worker for a retry or the next controller.
        binding.phase = "active";
        binding.lastActivityAt = Date.now();
        const publishStartedAt = performance.now();
        await persist(binding);
        const readyAt = performance.now();
        queuedSignal.throwIfAborted();
        binding.creation = undefined;
        event(binding, "ready", {
          elapsedMs: readyAt - startedAt,
          startingPersistMs,
          backendReadyMs: backendReadyAt - backendStartedAt,
          workerRegisterMs,
          publishReadyMs: readyAt - publishStartedAt,
          backendReadyToPublishMs: readyAt - backendReadyAt,
        });
        return binding.worker;
      })();
      binding.starting = starting.catch((error) => {
        if (binding.creation === attempt) {
          binding.starting = undefined;
          binding.creation = undefined;
          binding.creationFailure = error;
        }
        event(binding, "failed", {
          elapsedMs: performance.now() - startedAt,
          error: errorCode(error),
        });
        throw error;
      });
    }
    const attempt = binding.creation;
    if (!attempt) {
      requireLiveAccess(binding, grant);
      return binding.starting;
    }
    attempt.waiters.set(signal, grant);
    try {
      const worker = await waitForControl(binding.starting, signal);
      requireLiveAccess(binding, grant);
      return worker;
    } finally {
      attempt.waiters.delete(signal);
      if (!attempt.waiters.size && !binding.endpoint)
        attempt.abort.abort(Error("browser_worker_creation_cancelled"));
    }
  }
  function revokeViewerGrants(binding: ExecutionBinding) {
    binding.viewerRevision = undefined;
    for (const grant of grants.listForBinding(binding))
      if (grant.kind === "view") grants.revoke(grant);
  }
  async function finishViewerRelease(binding: ExecutionBinding, signal: AbortSignal) {
    const { starting } = binding;
    if (!starting) {
      revokeViewerGrants(binding);
      await persist(binding);
      return { alreadyReleased: false, completedByHost: false };
    }
    await persist(binding);
    const worker = await waitForControl(starting, signal);
    if (binding.viewerReleasePreparing) {
      const current =
        binding.viewerReleasePreviousToken ?? binding.endpoint.viewerToken;
      let prepared: { viewerToken: string };
      try {
        prepared = await worker.runtime.request<{ viewerToken: string }>(
          {
            op: "takeover_prepare_release",
            executionId: binding.executionId,
            intentToken: validViewerReleaseIntent(
              binding.endpoint.viewerToken,
              current,
              binding.endpoint.cdpUrl,
            )
              ? binding.endpoint.viewerToken
              : undefined,
          },
          { signal, timeoutMs: 10000 },
        );
      } catch (error) {
        if (
          error instanceof Error &&
          ["browser_host_operation_invalid", "browser_request_invalid"].includes(
            error.message,
          )
        ) {
          binding.viewerReleasePending = undefined;
          binding.viewerReleasePreparing = undefined;
          binding.viewerReleasePreviousToken = undefined;
          binding.endpoint = { ...binding.endpoint, viewerToken: current };
          await persist(binding);
          throw Error("browser_takeover_release_unsupported");
        }
        throw error;
      }
      if (
        !validWorkerViewerToken(prepared.viewerToken) ||
        prepared.viewerToken === current ||
        prepared.viewerToken === binding.endpoint.viewerToken
      )
        throw Error("browser_worker_status_invalid");
      binding.viewerReleasePreviousToken = current;
      binding.endpoint = { ...binding.endpoint, viewerToken: prepared.viewerToken };
      binding.viewerReleasePreparing = undefined;
      await persist(binding);
    }
    const { viewerReleasePreviousToken } = binding;
    // The worker closes active tunnels when it acts, even if this controller loses the reply.
    try {
      const result = await worker.runtime
        .request<WorkerViewerReleaseResult>(
          {
            op: "takeover_release",
            executionId: binding.executionId,
            viewerToken: binding.endpoint.viewerToken,
            reportRejectedViewerToken: true,
          },
          { signal },
        )
        .catch((error) => {
          if (
            error instanceof Error &&
            error.message === "browser_viewer_release_rejected_busy" &&
            viewerReleasePreviousToken
          )
            return {
              rejectedBusy: true as const,
              viewerToken: viewerReleasePreviousToken,
            };
          throw error;
        });
      if ("rejectedBusy" in result) {
        if (
          !validWorkerViewerToken(result.viewerToken) ||
          (viewerReleasePreviousToken &&
            result.viewerToken !== viewerReleasePreviousToken)
        )
          throw Error("browser_worker_status_invalid");
        binding.endpoint = { ...binding.endpoint, viewerToken: result.viewerToken };
        binding.viewerReleasePending = undefined;
        binding.viewerReleasePreviousToken = undefined;
        await persist(binding);
        throw Error("browser_control_busy");
      }
      revokeViewerGrants(binding);
      binding.viewerReleasePending = undefined;
      binding.viewerReleasePreviousToken = undefined;
      await persist(binding);
      return result;
    } catch (error) {
      if (error instanceof Error && error.message === "browser_stop_uncertain") {
        revokeViewerGrants(binding);
        binding.viewerReleasePending = undefined;
        binding.viewerReleasePreviousToken = undefined;
        await persist(binding);
      }
      throw error;
    }
  }

  async function dispatch(
    request: any,
    peer?: ControlPeer,
    signal = AbortSignal.timeout(CONTROL_TIMEOUT_MS),
    internal: { blockedRetry?: boolean } = {},
  ): Promise<any> {
    const blockedRetry = internal.blockedRetry === true;
    if (signal.aborted) throw Error("browser_control_timeout");
    if (request?.op === "controller_status") {
      const id = request.executionId;
      if (id !== undefined && !/^[a-f0-9-]{36}$/.test(id))
        throw Error("browser_request_invalid");
      const binding = bindings.get(id);
      let freshStatus: WorkerStatus | undefined;
      let refreshAttempted = false;
      let refreshFailed = false;
      if (binding?.phase === "active" && binding.worker && !binding.revoked) {
        refreshAttempted = true;
        const worker = binding.worker;
        try {
          const status = await readWorkerStatus(worker, signal);
          if (bindings.get(id) === binding && binding.worker === worker) {
            const now = Date.now();
            freshStatus = status;
            binding.checkedAt = now;
            binding.idleProtection = workerIdleProtection(status, now, !ownership);
            binding.statusError = undefined;
            binding.launchMode = status?.launchMode;
            binding.displayReady = status?.displayReady;
          }
        } catch (error) {
          if (bindings.get(id) === binding && binding.worker === worker) {
            refreshFailed = true;
            binding.checkedAt = Date.now();
            binding.idleProtection = "unknown";
            binding.launchMode = undefined;
            binding.displayReady = undefined;
            binding.statusError = errorCode(error);
          }
        }
      }
      const record =
        !binding && journal && finished.has(id)
          ? await journal.read(id).catch((error) => {
              if (error.code !== "ENOENT") throw error;
              return undefined;
            })
          : undefined;
      const executionLaunchMode = refreshFailed
        ? undefined
        : refreshAttempted
          ? freshStatus?.launchMode
          : binding?.launchMode;
      const executionDisplayReady = refreshFailed
        ? undefined
        : refreshAttempted
          ? freshStatus?.displayReady
          : binding?.displayReady;
      return {
        ...admission.status(),
        ...(options.launchMode ? { launchMode: options.launchMode } : {}),
        limits: { ...capacityLimits, maxExecutionMs, idleRegistrationMs },
        executions: bindings.size,
        recoveryBlocked: [...bindings.values()].filter(
          (item) => item.phase === "recovery-blocked",
        ).length,
        ...(id
          ? {
              execution: {
                phase: binding?.phase ?? (finished.has(id) ? "finished" : "absent"),
                checkedAt: binding?.checkedAt,
                idleProtection: binding?.idleProtection,
                ...(executionLaunchMode !== undefined
                  ? { launchMode: executionLaunchMode }
                  : {}),
                ...(executionDisplayReady !== undefined
                  ? { displayReady: executionDisplayReady }
                  : {}),
                statusError:
                  binding?.statusError ??
                  (record?.data.recoveryError === "browser_profile_finalization_lost"
                    ? record.data.recoveryError
                    : undefined),
                recoveryAttempts: binding?.recoveryAttempts,
                reclaimReason: binding?.reclaimReason ?? record?.data.reclaimReason,
              },
            }
          : {}),
      };
    }
    if (request?.op === "profile_delete") {
      if (!validProfileId(request.profileId) || !options.profileStore)
        throw Error("browser_profile_storage_unavailable");
      await recoverProfiles(request.profileId, request.executionId);
      const remove = () => {
        if (profileLeases.has(request.profileId)) throw Error("browser_profile_busy");
        return options.profileStore.delete(request.profileId, signal);
      };
      const deleted = ownership
        ? await ownership.withUnleasedProfile(request.profileId, remove, signal)
        : await remove();
      if (deleted === undefined) throw Error("browser_profile_busy");
      return { deleted };
    }
    if (
      !request ||
      typeof request.op !== "string" ||
      !executionIdPattern.test(request.executionId ?? "")
    )
      throw Error("browser_request_invalid");
    const id = request.executionId;
    let binding = bindings.get(id);
    if (request.op === "storage_detach") {
      if (binding?.storagePeer && binding.storagePeer !== peer)
        throw Error("browser_host_authority_required");
      binding?.storageDisconnect?.();
      return { detached: true };
    }
    if (request.op === "register" || request.op === "storage_attach") {
      if (request.op === "register" && binding && expired(binding))
        throw Error("browser_execution_revoked");
      const storageReconnect =
        request.op === "storage_attach" &&
        binding?.storageMode === "host" &&
        ["finalizing", "recovery-blocked"].includes(binding.phase);
      if (closing || finished.has(id) || (binding?.revoked && !storageReconnect))
        throw Error("browser_execution_revoked");
      if (request.tenantId !== undefined)
        throw Error("browser_tenant_isolation_unavailable");
      const hostStorage = request.op === "storage_attach" || request.storage === true;
      if (request.profileId !== undefined && !validProfileId(request.profileId))
        throw Error("browser_profile_id_invalid");
      if (
        request.storage !== undefined &&
        (request.storage !== true || !request.profileId)
      )
        throw Error("browser_profile_binding_invalid");
      if (hostStorage && !peer) throw Error("browser_profile_storage_unavailable");
      if (hostStorage && peer.signal.aborted)
        throw Error("browser_storage_disconnected");
      if (hostStorage) checkHostStorageCapacity(binding);
      if (request.profileId) {
        if (!hostStorage && !options.profileStore)
          throw Error("browser_profile_storage_unavailable");
        await recoverProfiles(request.profileId, request.executionId);
        if (ownership && !hostStorage) {
          await closeRetiredVolume(request.profileId);
          if (!ownership.owns(id)) throw Error("browser_controller_fenced");
        }
        signal.throwIfAborted();
        binding = bindings.get(id);
        if (closing || finished.has(id) || (binding?.revoked && !storageReconnect))
          throw Error("browser_execution_revoked");
        if (hostStorage) checkHostStorageCapacity(binding);
      }
      const domains = normalizeAllowedDomains(request.allowedDomains);
      if (binding && JSON.stringify(binding.allowedDomains) !== JSON.stringify(domains))
        throw Error("browser_domains_changed");
      if (
        binding &&
        (binding.profileId !== request.profileId ||
          (hostStorage && binding.storageMode !== "host" && binding.profileId))
      )
        throw Error("browser_profile_binding_changed");
      let createdBinding = false;
      if (!binding) {
        if (bindings.size >= 65536) throw Error("browser_execution_capacity_exceeded");
        if (request.profileId && profileLeases.has(request.profileId))
          throw Error("browser_profile_busy");
        binding = {
          executionId: id,
          incarnation: randomUUID(),
          allowedDomains: domains,
          profileId: request.profileId,
          profileAcquired: ownership && request.profileId ? false : undefined,
          storageMode: hostStorage ? "host" : request.profileId ? "volume" : undefined,
          life: new AbortController(),
          revoked: false,
          host: request.automation ? peer : undefined,
          registeredAt: Date.now(),
          lastActivityAt: Date.now(),
          phase: "registered",
          revision: 0,
        };
        bindStorage(binding);
        if (request.profileId && !ownership)
          profileLeases.set(request.profileId, binding);
        bindings.set(id, binding);
        createdBinding = true;
      }
      if (ownership && binding.profileId && !binding.profileAcquired) {
        await persist(binding);
        signal.throwIfAborted();
        await ownership.acquireProfile(id, binding.profileId);
        signal.throwIfAborted();
        if (bindings.get(id) !== binding) throw Error("browser_controller_fenced");
        if (binding.storageMode === "volume" && !binding.storage) bindStorage(binding);
        binding.profileAcquired = true;
        profileLeases.set(binding.profileId, binding);
      }
      if (
        hostStorage &&
        binding.storagePeer &&
        (request.op === "storage_attach" || binding.storagePeer !== peer) &&
        !binding.storagePeer.signal.aborted
      )
        throw Error("browser_storage_already_attached");
      const previousPeer = binding.storagePeer;
      const previousHost = binding.host;
      let persisted = false;
      try {
        if (hostStorage) {
          if (!binding.storageMode) {
            binding.storageMode = "host";
            bindStorage(binding);
          }
          bindHostStorage(binding, peer);
        }
        if (request.automation && peer) binding.host = peer;
        if (request.op === "storage_attach" && binding.starting) {
          if (binding.recoveryError === "browser_worker_protocol_unsupported")
            throw Error(binding.recoveryError);
          await waitForControl(binding.starting, signal);
          if (binding.fencePending || binding.phase === "recovery-blocked") {
            const worker = await refreshRecoveredWorker(binding, signal);
            if (!worker || worker.stopped || worker.infrastructureOnly)
              throw Error("browser_worker_lost");
          }
          if (
            binding.worker &&
            !binding.worker.stopped &&
            !binding.worker.infrastructureOnly
          ) {
            if (binding.fencePending)
              await fenceRecoveredWorker(binding, binding.worker, true, signal);
            if (binding.protocolUnverified || binding.phase === "recovery-blocked")
              await verifyRecoveredWorkerProtocol(
                binding,
                binding.worker,
                true,
                signal,
              );
          }
          if (!binding.storageConnection) await attachWorkerStorage(binding, signal);
        }
        const result =
          request.op === "storage_attach" ? { attached: true } : endpoint(binding);
        await persist(binding);
        persisted = true;
        if (ownership) signal.throwIfAborted();
        if (request.op === "register") requireLiveAccess(binding);
        return result;
      } catch (error) {
        if (previousPeer !== peer && binding.storagePeer === peer)
          binding.storageDisconnect?.();
        if (request.automation && binding.host === peer) binding.host = previousHost;
        if (
          createdBinding &&
          !persisted &&
          binding.revision === 0 &&
          !binding.pendingRecordData &&
          !ownership &&
          bindings.get(id) === binding
        ) {
          grants.revokeBinding(binding);
          bindings.delete(id);
          if (profileLeases.get(binding.profileId) === binding)
            profileLeases.delete(binding.profileId);
          await binding.volumeAdapter?.close().catch(() => {});
        }
        throw error;
      }
    }
    if (["finalize", "finish"].includes(request.op)) {
      if (binding?.recoveryError === "browser_worker_protocol_unsupported")
        throw Error(binding.recoveryError);
      if (!binding) {
        if (journal && !finished.has(id)) {
          await journal.create(id, { phase: "finished" });
          rememberFinished(id);
        }
        if (ownership?.owns(id)) await ownership.complete(id);
        return { status: "absent" };
      }
      if (
        !blockedRetry &&
        (binding.phase === "recovery-blocked" || binding.fencePending) &&
        options.backend.list
      ) {
        const worker = await refreshRecoveredWorker(binding, signal);
        if (!worker) confirmTerminatedWorker(binding);
      }
      if (binding.worker?.stopped || binding.worker?.infrastructureOnly)
        confirmTerminatedWorker(binding);
      if (
        binding.recoveryError === "browser_profile_finalization_lost" &&
        !binding.stopConfirmed &&
        binding.confirmedCommit?.incarnation !== binding.incarnation
      )
        throw Error(binding.recoveryError);
      if (
        !blockedRetry &&
        binding.worker &&
        !binding.stopConfirmed &&
        !binding.cleanupUnconfirmed &&
        (binding.phase === "recovery-blocked" ||
          binding.fencePending ||
          binding.protocolUnverified ||
          binding.profileAcquired === false ||
          (binding.storageMode === "volume" && !binding.storage))
      ) {
        if (binding.fencePending)
          await fenceRecoveredWorker(binding, binding.worker, true, signal);
        if (binding.protocolUnverified || binding.phase === "recovery-blocked")
          await verifyRecoveredWorkerProtocol(binding, binding.worker, true, signal);
        binding.worker.runtime.setAutomation?.(automationCallbacks(binding));
        await ensureRecoveredProfileStorage(binding);
        if (!binding.storageConnection) await attachWorkerStorage(binding, signal);
      }
      if (request.ifIdle && binding.worker && !binding.stopConfirmed) {
        try {
          binding.finalResult = await binding.worker.runtime.request(
            {
              op: "finalize",
              executionId: id,
              ifIdle: true,
              expectedGeneration: request.expectedGeneration,
            },
            { signal },
          );
          binding.finalResult = finalizationResult(binding, binding.finalResult);
          binding.stopConfirmed = true;
        } catch (error) {
          if (
            !["browser_worker_not_idle", "browser_session_lost"].includes(
              errorCode(error),
            )
          ) {
            revokeExecution(binding);
            binding.phase = "finalizing";
            binding.reclaimReason ??= "host-finish";
            await persist(binding).catch(() => {});
          }
          throw error;
        }
      }
      binding.reclaimReason ??= "host-finish";
      revokeExecution(binding);
      if (!blockedRetry) binding.phase = "finalizing";
      await binding.starting?.catch(() => {});
      if (binding.cleanupUnconfirmed) {
        if (!binding.worker) {
          if (!options.backend.list)
            throw (
              binding.creationFailure ?? Error("browser_worker_discovery_unavailable")
            );
          const workers = await options.backend.list(signal);
          binding.worker = workers.find(
            (worker) =>
              worker.executionId === id && worker.incarnation === binding.incarnation,
          );
        }
        if (binding.worker) {
          // Creation never reached a client: this incarnation received no browser commands.
          await removeWorker(binding.worker, signal);
          binding.worker = undefined;
        }
        binding.cleanupUnconfirmed = false;
      }
      if (!blockedRetry) await persist(binding);
      let finalizationError: Error | undefined;
      let result = binding.finalResult ?? { used: false, stopped: true };
      if (binding.worker) {
        if (!binding.stopConfirmed) {
          if (binding.storage && !binding.storageConnection)
            await attachWorkerStorage(binding, signal);
          try {
            result = await binding.worker.runtime.request(
              { op: "finalize", executionId: id },
              { signal },
            );
          } catch (error) {
            if (
              binding.profileId ||
              ![
                "browser_control_disconnected",
                "browser_control_unavailable",
                "browser_control_timeout",
              ].includes(error.message)
            )
              throw error;
            try {
              await removeWorker(binding.worker, AbortSignal.timeout(30000));
            } catch (cleanup) {
              throw new WorkerCleanupFailure(error, cleanup);
            }
            binding.worker = undefined;
            result = { used: true, stopped: true, graceful: false };
            finalizationError = Error("browser_worker_finalization_failed");
          }
          result = finalizationResult(binding, result);
          binding.stopConfirmed = true;
          binding.finalResult = result;
        }
        binding.phase = "cleanup-pending";
        await persist(binding);
        if (binding.worker) {
          await removeWorker(binding.worker, signal);
        }
      }
      binding.phase = "finished";
      await persist(binding);
      if (ownership) await ownership.complete(id);
      binding.storageDisconnect?.();
      binding.storageConnection?.close();
      await binding.volumeAdapter?.close();
      if (
        binding.profileId &&
        profileLeases.get(binding.profileId)?.incarnation === binding.incarnation
      )
        profileLeases.delete(binding.profileId);
      event(binding, "removed", {
        reason: binding.reclaimReason,
        ...(binding.recoveryError === "browser_profile_finalization_lost"
          ? { error: binding.recoveryError }
          : {}),
      });
      binding.slot?.release();
      binding.slot = undefined;
      bindings.delete(id);
      rememberFinished(id);
      if (finalizationError) throw finalizationError;
      return result;
    }
    if (
      !binding ||
      binding.revoked ||
      closing ||
      (expired(binding) &&
        !["access_revoke", "takeover_release", "takeover_release_if_current"].includes(
          request.op,
        ))
    )
      throw Error(binding?.recoveryError ?? "browser_execution_revoked");
    if (request.op === "endpoint") {
      const result = endpoint(binding);
      await persist(binding, "read-endpoint");
      requireLiveAccess(binding);
      return result;
    }
    if (request.op === "access_create" || request.op === "access_create_cdp") {
      const viewerRequested = request.op === "access_create";
      const durationMs = request.durationMs === undefined ? 600000 : request.durationMs;
      if (
        !Number.isInteger(durationMs) ||
        durationMs < 1 ||
        durationMs > 1800000 ||
        (request.control !== undefined && typeof request.control !== "boolean") ||
        (request.resize !== undefined && typeof request.resize !== "boolean") ||
        (request.actorId !== undefined && !validViewerActor(request.actorId))
      )
        throw Error("browser_access_request_invalid");
      if (binding.worker && binding.generation) await checkGeneration(binding, signal);
      if (viewerRequested && binding.viewerReleasePending)
        await finishViewerRelease(binding, signal);
      if (!grants.canIssue(binding, viewerRequested ? 2 : 1))
        throw Error("browser_access_capacity_exceeded");
      const agent = issue(binding, "cdp", durationMs);
      const cdp = {
        executionId: id,
        cdpUrl: `${origin.replace(/^http/, "ws")}/execution/${scopedCapability(id, agent.token, "/")}`,
        expiresAt: agent.expiresAt,
      };
      if (!viewerRequested) {
        await persist(binding);
        requireLiveAccess(binding, agent);
        return cdp;
      }
      const viewer = issue(
        binding,
        "view",
        durationMs,
        request.control === true,
        request.resize === true,
        request.actorId,
      );
      binding.viewerRevision = randomUUID();
      await persist(binding);
      requireLiveAccess(binding, agent);
      return {
        ...cdp,
        viewerUrl: `${origin}/view#${scopedCapability(id, viewer.token, ".")}`,
        viewerRevision: binding.viewerRevision,
      };
    }
    if (
      request.op === "takeover_prepare_release" ||
      (request.op === "worker_status" && request.releaseViewerToken !== undefined)
    )
      throw Error("browser_host_operation_invalid");
    if (
      request.op === "takeover_release" ||
      request.op === "takeover_release_if_current"
    ) {
      const guarded = request.op === "takeover_release_if_current";
      if (guarded)
        checkViewerRevision(request.expectedViewerRevision, binding.viewerRevision);
      const released = { state: "automation", revoked: true };
      if (binding.viewerReleasePending) {
        const { alreadyReleased, completedByHost } = await finishViewerRelease(
          binding,
          signal,
        );
        if (guarded || !alreadyReleased || completedByHost) return released;
      }
      if (binding.starting) {
        await waitForControl(binding.starting, signal);
        if (binding.viewerReplacementSupported === false)
          throw Error("browser_takeover_release_unsupported");
        // Store the intent before contacting the worker, so an uncertain prepare can be retried.
        binding.viewerReleasePending = true;
        binding.viewerReleasePreparing = true;
        binding.viewerReleasePreviousToken = binding.endpoint.viewerToken;
        binding.endpoint = {
          ...binding.endpoint,
          viewerToken: viewerReleaseIntentToken(
            binding.viewerReleasePreviousToken,
            binding.endpoint.cdpUrl,
          ),
        };
        for (const grant of grants.listForBinding(binding)) {
          if (grant.kind !== "view") continue;
          for (const connection of grant.connections)
            if (!connection.viewerReady) connection.destroy();
        }
      }
      await finishViewerRelease(binding, signal);
      return released;
    }
    if (request.op === "access_revoke") {
      binding.viewerRevision = undefined;
      grants.revokeBinding(binding);
      await persist(binding);
      return { revoked: true };
    }
    if (request.op === "session" && !binding.starting) {
      if ((request.action ?? "status") === "status")
        return { state: "unused", connectedClients: 0 } satisfies SessionStatus;
      throw Error("browser_session_not_live");
    }
    if (!binding.starting) throw Error("browser_session_not_live");
    if (
      request.op === "session" &&
      ["renew", "retain"].includes(request.action) &&
      binding.worker &&
      binding.generation
    ) {
      binding.lastActivityAt = Date.now();
      await checkGeneration(binding, signal);
    }
    const worker = await waitForControl(binding.starting, signal);
    requireLiveAccess(binding);
    const result = await worker.runtime.request<any>(request, { signal });
    if (request.op === "session" && result.generation && !binding.generation) {
      binding.generation = result.generation;
      await persist(binding);
    }
    return result;
  }
  const serializeExecution = createSerialWork();
  const resolveAgain = Symbol();
  async function command(
    request: any,
    peer?: ControlPeer,
    signal = AbortSignal.timeout(CONTROL_TIMEOUT_MS),
    forwarded = false,
  ) {
    if (request?.op !== "register" || forwarded || !options.onConnectionEvent)
      return routeCommand(request, peer, signal, forwarded);
    const started = performance.now();
    const executionId =
      typeof request.executionId === "string" &&
      executionIdPattern.test(request.executionId)
        ? request.executionId
        : undefined;
    try {
      const result = await routeCommand(request, peer, signal, forwarded);
      connectionEvent({
        type: "registration",
        executionId,
        elapsedMs: performance.now() - started,
      });
      return result;
    } catch (error) {
      connectionEvent({
        type: "registration",
        executionId,
        elapsedMs: performance.now() - started,
        error: errorCode(error),
      });
      throw error;
    }
  }
  async function routeCommand(
    request: any,
    peer: ControlPeer | undefined,
    signal: AbortSignal,
    forwarded: boolean,
  ) {
    signal.throwIfAborted();
    const registration = ["register", "storage_attach"].includes(request?.op);
    if (registration && closing) throw Error("browser_execution_revoked");
    let owner: ExecutionOwner | undefined;
    if (ownership && request?.executionId) {
      const cached = ownership.lookup(request.executionId);
      // A released finished Lease is final; answering locally avoids a takeover per poll.
      if (cached?.finished && !cached.replica) rememberFinished(request.executionId);
      else {
        owner = await ownership.resolve(
          request.executionId,
          registration || ["finish", "finalize"].includes(request.op),
          registration ? signal : undefined,
        );
        if (owner && !ownership.owns(request.executionId)) {
          if (forwarded) throw Error("browser_controller_owner_moved");
          return forwarding.request(owner.origin, request, peer, signal);
        }
        if (owner) {
          try {
            await loadOwned(request.executionId);
          } catch (error) {
            if (
              registration &&
              errorCode(error) === "browser_controller_fenced" &&
              ownership.lookup(request.executionId)?.uid !== owner.uid
            )
              return routeCommand(request, peer, signal, forwarded);
            throw error;
          }
        }
      }
    }
    if (request?.op === "controller_status") return dispatch(request, peer, signal);
    const id = request?.executionId;
    const result = await serializeExecution(id, async () => {
      if (!registration || !owner) return dispatch(request, peer, signal);
      if (ownership.lookup(id)?.uid !== owner.uid) return resolveAgain;
      if (!ownership.owns(id)) throw Error("browser_controller_owner_moved");
      if (bindings.has(id) || finished.has(id)) return dispatch(request, peer, signal);
      try {
        return await dispatch(request, peer, signal);
      } catch (error) {
        const binding = bindings.get(id);
        if (ownership.epoch(id) !== owner.epoch || (!binding && !owner.created))
          throw error;
        try {
          if (binding) await dropOwned(id, false);
          await ownership.discardRegistration(id, owner, binding?.incarnation);
        } catch (cleanup) {
          throw Error("browser_registration_cleanup_unconfirmed", {
            cause: new AggregateError([error, cleanup]),
          });
        }
        throw error;
      }
    });
    return result === resolveAgain
      ? routeCommand(request, peer, signal, forwarded)
      : result;
  }
  const controlServer = createServer((_req, res) => res.writeHead(404).end());
  onProtectedUpgrade(controlServer, (req, socket) => {
    if (req.url === "/host") return;
    socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
  });
  const control = createNetworkHostControl({
    server: controlServer,
    dispatch: command,
    authenticateHost: options.authenticateHost,
  });
  const viewers = new WebSocketServer({ noServer: true, maxPayload: 16384 });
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
    grant: Access,
    auth?: any,
    onCdpConnect?: (error?: string, httpStatus?: number, closeCode?: number) => void,
  ) {
    const tunnelStarted = performance.now();
    const upstream = new WebSocket(target, {
      maxPayload: 32 * 1024 * 1024,
      handshakeTimeout: 30000,
      ...(auth ? { origin: grant.binding.worker.origin } : {}),
    });
    const connection: AccessConnection = {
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
  const cdp = new WebSocketServer({ noServer: true, maxPayload: 32 * 1024 * 1024 });
  const handleUpgrade = async (req, socket, head, forwarded = false) => {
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
    let grant: Access;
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
          await options.authorizeAccess?.(executionId, req);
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
        if (closing) throw Error("browser_execution_revoked");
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
            let grant: Access;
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
              grant =
                auth?.type === "authenticate" &&
                (await access(grants.get(auth.token), "view", req));
              if (!grant) throw Error("browser_access_denied");
              const { control, resize, connections } = grant;
              // A replacement may overlap an authenticated control tunnel, not a startup.
              const replacing =
                control &&
                grant.binding.viewerReplacementSupported &&
                connections.size === 1 &&
                connections.values().next().value?.viewerReady;
              if (!replacing && connections.size >= (control || resize ? 1 : 4))
                throw Error("browser_access_denied");
              grant.connections.add(reservation);
              client.once("close", () => grant.connections.delete(reservation));
              await ensureWorker(
                grant,
                AbortSignal.any([life.signal, grant.life.signal]),
              );
              if (
                accessEnded(grant.binding, grant) ||
                grant.binding.viewerReleasePending
              )
                throw Error("browser_access_denied");
              tunnel(
                client,
                `${grant.binding.worker.origin.replace(/^http/, "ws")}/view/socket`,
                grant,
                {
                  type: "authenticate",
                  token: grant.binding.endpoint.viewerToken,
                  control: grant.control,
                  resize: grant.resize,
                  viewerId: viewerIdentity(grant.token, grant.actorId),
                },
              );
              client.resume();
            } catch (error) {
              client.resume();
              const status = errorStatus(error, grant);
              closeWithTeardown(
                client,
                status === 403 ? 1008 : status === 503 ? 1013 : 1011,
                errorCode(error, grant).slice(0, 123),
              );
            } finally {
              grant?.connections.delete(reservation);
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
            (typeof executionId === "string" && executionIdPattern.test(executionId)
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
  async function restoreRecord(
    record,
    discovered: ManagedWorker[],
    owned?: Map<string, ManagedWorker>,
    finishedRevisions?: Map<string, number>,
  ) {
    const id = record.executionId;
    const data = record.data as any;
    validateControllerRecord(data);
    if (data.phase === "finished")
      return void finishedRevisions?.set(id, record.revision);
    let worker = owned?.get(data.workerId);
    if (!owned) worker = discovered.find((item) => item.id === data.workerId);
    worker ??= discovered.find(
      (item) => item.executionId === id && item.incarnation === data.incarnation,
    );
    if (
      worker &&
      (worker.executionId !== id ||
        worker.incarnation !== data.incarnation ||
        worker.profileId !== data.profileId)
    )
      throw Error("browser_worker_ownership_mismatch");
    if (worker && worker.id !== data.workerId && staleCreation(worker)) {
      await discardStaleCreation(worker);
      owned?.delete(worker.id);
      worker = undefined;
    }
    const binding: ExecutionBinding = {
      executionId: id,
      incarnation: data.incarnation,
      profileId: data.profileId,
      profileAcquired: data.profileAcquired,
      storageMode: data.storageMode,
      infrastructureOnly: data.infrastructureOnly,
      allowedDomains: data.allowedDomains,
      registeredAt: data.registeredAt,
      lastActivityAt: data.lastActivityAt,
      phase: data.phase,
      revision: record.revision,
      recovered: true,
      endpoint: data.endpoint,
      viewerRevision: data.viewerRevision,
      viewerReleasePending: data.viewerReleasePending,
      viewerReleasePreparing: data.viewerReleasePreparing,
      viewerReleasePreviousToken: data.viewerReleasePreviousToken,
      life: new AbortController(),
      revoked: false,
      stopConfirmed: data.stopConfirmed,
      finalResult: data.finalResult,
      confirmedCommit: data.confirmedCommit,
      generation: data.generation,
      // Journal v1 originally described worker protocol v1.
      workerProtocol: data.workerProtocol ?? LEGACY_WORKER_PROTOCOL,
      cleanupUnconfirmed: data.cleanupUnconfirmed,
      recoveryAttempts: data.recoveryAttempts,
      recoveryError: data.recoveryError,
      statusError: data.recoveryError,
      reclaimReason: data.reclaimReason,
    };
    if (worker?.infrastructureOnly && data.cleanupUnconfirmed) {
      // Creation never published an endpoint; discovery proves only its network remains.
      binding.infrastructureOnly = true;
      binding.stopConfirmed = true;
      binding.finalResult = { stopped: true, used: false };
      binding.phase = "cleanup-pending";
      binding.revoked = true;
    }
    bindings.set(id, binding);
    if (
      binding.profileId &&
      !binding.infrastructureOnly &&
      binding.profileAcquired !== false
    ) {
      try {
        if (profileLeases.has(binding.profileId))
          throw Error("browser_profile_lease_recovery_failed");
        profileLeases.set(binding.profileId, binding);
        if (ownership) await ownership.acquireProfile(id, binding.profileId);
        if (binding.storageMode === "volume")
          await closeRetiredVolume(binding.profileId);
        if (binding.revoked) return;
        bindStorage(binding);
      } catch (error) {
        if (ownership && bindings.get(id) === binding) dropOwned(id, false);
        throw error;
      }
    }
    if (worker) {
      owned?.delete(worker.id);
      binding.worker = worker;
      binding.starting = Promise.resolve(worker);
      binding.slot = admission.restore();
      if (!binding.stopConfirmed && (ownership || data.phase === "recovery-blocked"))
        binding.protocolUnverified = true;
      if (worker.stopped || worker.infrastructureOnly) {
        binding.revoked = true;
        if (
          !binding.stopConfirmed &&
          (!supportedProtocol(binding.workerProtocol) ||
            binding.recoveryError === "browser_worker_protocol_unsupported")
        ) {
          binding.phase = "recovery-required";
          binding.recoveryError = binding.statusError =
            "browser_worker_protocol_unsupported";
        } else {
          confirmTerminatedWorker(binding);
          binding.phase = "cleanup-pending";
        }
        return;
      }
      try {
        if (!binding.stopConfirmed && !supportedProtocol(binding.workerProtocol))
          throw Error("browser_worker_protocol_unsupported");
        await fenceRecoveredWorker(
          binding,
          worker,
          ["finalizing", "recovery-blocked"].includes(data.phase),
        );
        worker.runtime.setAutomation?.(automationCallbacks(binding));
        if (!binding.stopConfirmed && data.phase !== "recovery-blocked")
          await attachWorkerStorage(binding, AbortSignal.timeout(10000));
        if (
          !binding.stopConfirmed &&
          !["finalizing", "recovery-blocked"].includes(data.phase)
        ) {
          const status = await readWorkerStatus(
            worker,
            undefined,
            binding.endpoint?.viewerToken,
          );
          binding.viewerReplacementSupported =
            status.viewerReplacementSupported === true;
          if (
            binding.endpoint &&
            !data.viewerReleasePending &&
            status.viewerReleasePreparing === true
          ) {
            const current =
              status.viewerReleaseCurrentToken ?? binding.endpoint.viewerToken;
            if (!validWorkerViewerToken(current))
              throw Error("browser_worker_status_invalid");
            const marker = status.viewerReleaseIntent ?? binding.endpoint.viewerToken;
            binding.viewerReleasePending = true;
            binding.viewerReleasePreparing = true;
            binding.viewerReleasePreviousToken = current;
            binding.endpoint = {
              ...binding.endpoint,
              viewerToken: savedViewerReleaseIntent(
                marker,
                current,
                binding.endpoint.cdpUrl,
              )
                ? marker
                : viewerReleaseIntentToken(current, binding.endpoint.cdpUrl),
            };
          } else if (
            binding.endpoint &&
            !data.viewerReleasePending &&
            validWorkerViewerToken(status.viewerReleaseCurrentToken)
          ) {
            // Rollback can replace the pending record with active grants using the rejected reference.
            binding.endpoint = {
              ...binding.endpoint,
              viewerToken: status.viewerReleaseCurrentToken,
            };
          } else if (status.viewerReleasePending === true)
            binding.viewerReleasePending = true;
          if (!supportedProtocol(status.protocol))
            throw Error("browser_worker_protocol_unsupported");
          binding.protocolUnverified = false;
          if (
            !status.session ||
            (binding.generation &&
              (status.session.generation !== binding.generation ||
                ["lost", "stopped", "expired"].includes(status.session.state)))
          )
            throw Error("browser_session_lost");
          binding.generation ??= status.session.generation;
        }
      } catch (error) {
        binding.revoked = true;
        const code = errorCode(error);
        if (code === "browser_worker_protocol_unsupported") {
          binding.phase =
            data.phase === "recovery-blocked"
              ? "recovery-blocked"
              : "recovery-required";
          binding.recoveryError = code;
        } else if (["finalizing", "recovery-blocked"].includes(data.phase)) {
          binding.phase = data.phase;
          if (ownership) binding.fencePending = true;
          if (code === "browser_worker_lost") binding.workerDisappearing = true;
          if (data.phase === "finalizing") {
            binding.recoveryError =
              (error as { retryable?: unknown })?.retryable === true
                ? "browser_worker_discovery_failed"
                : code;
          }
        } else {
          binding.phase = "recovery-required";
          if (ownership) binding.fencePending = true;
          binding.recoveryError = code;
        }
        binding.statusError = code;
      }
    } else if (data.phase !== "registered") {
      binding.revoked = true;
      if (
        data.phase === "recovery-blocked" &&
        !binding.cleanupUnconfirmed &&
        binding.recoveryError !== "browser_worker_protocol_unsupported"
      ) {
        confirmTerminatedWorker(binding);
        binding.phase = "cleanup-pending";
      } else if (data.phase !== "recovery-blocked" || binding.cleanupUnconfirmed) {
        binding.phase = "recovery-required";
      }
    }
    if (
      [
        "finalizing",
        "cleanup-pending",
        "recovery-required",
        "recovery-blocked",
      ].includes(data.phase)
    )
      binding.revoked = true;
    if (binding.revoked || expired(binding)) return;
    // Older controllers store grants issued during rollback in the main list.
    const savedGrants = [...data.grants, ...(data.viewerReleaseGrants ?? [])];
    for (const grant of savedGrants) {
      if (!grant.expiresAt || grant.expiresAt > Date.now())
        issue(
          binding,
          grant.kind,
          grant.expiresAt ? grant.expiresAt - Date.now() : undefined,
          grant.control,
          grant.resize,
          grant.actorId,
          grant,
        );
    }
  }
  async function ensureRecoveredProfileStorage(
    binding: ExecutionBinding,
    persistBeforeLease = false,
  ) {
    if (!binding.profileId || binding.infrastructureOnly) return;
    const needsLease = Boolean(ownership && binding.profileAcquired === false);
    const needsVolume = binding.storageMode === "volume" && !binding.storage;
    const needsLocalLease = profileLeases.get(binding.profileId) !== binding;
    if (!needsLease && !needsVolume && !needsLocalLease) return;
    if (
      profileLeases.has(binding.profileId) &&
      profileLeases.get(binding.profileId) !== binding
    )
      throw Error("browser_profile_lease_recovery_failed");
    profileLeases.set(binding.profileId, binding);
    try {
      if (needsLease) {
        // Persist the binding first so Kubernetes ownership can verify a non-finished record with profileId.
        if (persistBeforeLease || !binding.revision) await persist(binding);
        await ownership.acquireProfile(binding.executionId, binding.profileId);
        if (bindings.get(binding.executionId) !== binding) return;
        binding.profileAcquired = true;
      }
      if (needsVolume) {
        await closeRetiredVolume(binding.profileId);
        if (bindings.get(binding.executionId) !== binding) return;
        bindStorage(binding);
      }
    } catch (error) {
      if (
        binding.profileAcquired === false &&
        profileLeases.get(binding.profileId) === binding
      )
        profileLeases.delete(binding.profileId);
      throw error;
    }
  }
  async function restoreOrphan(worker: ManagedWorker, revision: number) {
    if (bindings.has(worker.executionId))
      throw Error("browser_worker_ownership_mismatch");
    const binding: ExecutionBinding = {
      executionId: worker.executionId,
      incarnation: worker.incarnation,
      profileId: worker.profileId,
      profileAcquired:
        ownership && worker.profileId && !worker.infrastructureOnly ? false : undefined,
      storageMode: worker.profileId
        ? options.profileStore
          ? "volume"
          : "host"
        : undefined,
      infrastructureOnly: worker.infrastructureOnly,
      allowedDomains: [],
      worker,
      starting: Promise.resolve(worker),
      slot: admission.restore(),
      registeredAt: Date.now(),
      lastActivityAt: Date.now(),
      phase: worker.infrastructureOnly ? "cleanup-pending" : "recovery-required",
      stopConfirmed: worker.infrastructureOnly ? true : undefined,
      finalResult: worker.infrastructureOnly
        ? { stopped: true, used: false }
        : undefined,
      reclaimReason: "orphan",
      revision,
      life: new AbortController(),
      revoked: true,
    };
    bindings.set(binding.executionId, binding);
    if (binding.profileId && !binding.infrastructureOnly) {
      if (profileLeases.has(binding.profileId))
        throw Error("browser_profile_lease_recovery_failed");
      try {
        await ensureRecoveredProfileStorage(binding, true);
        if (bindings.get(binding.executionId) !== binding) return;
      } catch (error) {
        binding.recoveryError = errorCode(error);
      }
    }
    if (binding.recoveryError) {
      if (ownership && !worker.infrastructureOnly && !worker.stopped)
        binding.fencePending = true;
      await persist(binding);
      return;
    }
    try {
      if (ownership && !worker.infrastructureOnly && !worker.stopped)
        await options.backend.fence?.(
          worker,
          ownership.epoch(worker.executionId),
          AbortSignal.timeout(15000),
        );
      if (worker.infrastructureOnly || worker.stopped) {
        await persist(binding);
        return;
      }
      await attachWorkerStorage(binding);
      const status = await readWorkerStatus(worker);
      if (typeof status.protocol === "string") binding.workerProtocol = status.protocol;
      if (!supportedProtocol(status.protocol))
        throw Error("browser_worker_protocol_unsupported");
      binding.phase = "finalizing";
    } catch (error) {
      binding.recoveryError = errorCode(error);
    }
    await persist(binding);
  }
  function dropOwned(id: string, fenced = true) {
    const binding = bindings.get(id);
    if (!binding) return;
    if (fenced && !closing && binding.phase !== "finished")
      event(binding, "fenced", { error: "browser_controller_fenced" });
    revokeExecution(binding);
    binding.storageDisconnect?.();
    binding.storageConnection?.close();
    closeWorkerChannel(binding.worker);
    binding.slot?.release();
    bindings.delete(id);
    if (profileLeases.get(binding.profileId) === binding)
      profileLeases.delete(binding.profileId);
    if (binding.volumeAdapter) {
      retiredVolumes.set(binding.profileId, binding.volumeAdapter);
      const cleanup = closeRetiredVolume(binding.profileId);
      cleanup?.catch(() => {});
      return cleanup;
    }
  }
  const restoring = new Set<string>();
  function loadOwned(
    id: string,
    workers?: ManagedWorker[],
    orphan?: ManagedWorker | null,
  ) {
    if (bindings.has(id)) return Promise.resolve();
    const requested = ownership.lookup(id);
    return serializeExecution(id, async () => {
      if (bindings.has(id)) return;
      const current = ownership.lookup(id);
      if (
        finished.has(id) &&
        current &&
        !current.replica &&
        current.uid === requested?.uid &&
        current.epoch === requested.epoch
      )
        return;
      await ownership.assertOwned(id);
      const record = await journal.read(id);
      const terminal = record?.data.phase === "finished";
      if (!terminal) finished.delete(id);
      if (!record && orphan === undefined) return;
      const target = terminal ? id : undefined;
      const discovered =
        workers ?? (await options.backend.list(AbortSignal.timeout(30000), target));
      try {
        if (record && !terminal) {
          restoring.add(id);
          if (Array.isArray(record.data.grants) && record.data.grants.length)
            await ownership.indexLegacy(record);
          await restoreRecord(record, discovered);
          return;
        }
        // A finished record can still have a live orphan. Recover it before releasing the Lease.
        const liveOrphan =
          orphan === undefined
            ? discovered.find((worker) => worker.executionId === id)
            : orphan;
        if (liveOrphan) {
          finished.delete(id);
          await restoreOrphan(liveOrphan, record?.revision ?? 0);
        } else {
          if (!record) await journal.create(id, { phase: "finished" });
          if (await ownership.complete(id)) rememberFinished(id);
        }
      } catch (error) {
        if (bindings.has(id)) await dropOwned(id, false);
        throw error;
      } finally {
        restoring.delete(id);
        if (!workers) closeUnusedDiscovery(discovered);
      }
    });
  }
  const staleCreation = (worker: ManagedWorker) =>
    ownership &&
    worker.epoch !== undefined &&
    worker.epoch < ownership.epoch(worker.executionId);
  async function discardStaleCreation(worker: ManagedWorker) {
    const signal = AbortSignal.timeout(30000);
    // Only unpublished old-epoch resources are discarded; exact recorded workers are reattached.
    await removeWorker(worker, signal);
    event(worker, "removed", { reason: "stale-creation" });
  }
  // The watch keeps ownership current; full relists and orphan scans run on this slower cadence.
  const relistMs = Math.max(60000, reconciliationMs);
  let relistAt = 0;
  const takenOver = new Set<string>();
  async function refreshOwnership() {
    const relist = ownership.needsRelist() || performance.now() >= relistAt;
    const ids = relist ? await ownership.refresh() : ownership.active();
    if (relist) relistAt = performance.now() + relistMs;
    // One unrecoverable execution must not stall the others.
    let failure: unknown;
    const recordFailure = (error: unknown) => {
      // A restarted replica can see its old Lease before it is safe to claim again.
      if (!isOwnershipChange(errorCode(error))) failure ??= error;
    };
    await mapBounded(ids, 8, async (id) => {
      const held = ownership.owns(id);
      try {
        await ownership.resolve(id);
        if (!held && ownership.owns(id)) takenOver.add(id);
      } catch (error) {
        recordFailure(error);
      }
    });
    for (const id of takenOver) if (!ownership.owns(id)) takenOver.delete(id);
    if (!relist && !takenOver.size) return failure;
    const load = async (
      id: string,
      workers: ManagedWorker[],
      orphan?: ManagedWorker | null,
    ) => {
      try {
        await loadOwned(id, workers, orphan);
        takenOver.delete(id);
      } catch (error) {
        if (isOwnershipChange(errorCode(error)) && ownership.owns(id))
          takenOver.add(id);
        recordFailure(error);
      }
    };
    const discovered = await options.backend.list(AbortSignal.timeout(30000));
    const candidates = new Set<string>();
    try {
      const loadIds = (relist ? ids : [...takenOver]).filter((id) =>
        ownership.owns(id),
      );
      await mapBounded(loadIds, 8, (id) => load(id, discovered));
      if (!relist) return failure;
      for (const worker of discovered) {
        try {
          const id = worker.executionId;
          const binding = bindings.get(id);
          if (binding) {
            if (binding.worker?.id !== worker.id && staleCreation(worker))
              await discardStaleCreation(worker);
            continue;
          }
          await ownership.resolve(id, true);
          if (ownership.owns(id)) candidates.add(id);
        } catch (error) {
          if (!isOwnershipChange(errorCode(error))) throw error;
        }
      }
      if (candidates.size) {
        // Resolve every orphan first; all revalidation must follow its ownership handoff.
        const current = await options.backend.list(AbortSignal.timeout(30000));
        try {
          const byExecution = new Map(
            current.map((worker) => [worker.executionId, worker]),
          );
          for (const id of candidates)
            if (ownership.owns(id))
              await load(id, current, byExecution.get(id) ?? null);
        } finally {
          closeUnusedDiscovery(current);
        }
      }
    } finally {
      closeUnusedDiscovery(discovered);
    }
    return failure;
  }
  function assertAgentReady(id: string) {
    if (restoring.has(id) || (!bindings.has(id) && !finished.has(id)))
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
    req,
    destination,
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
  async function closeListeners() {
    forwarding.close();
    peerControl?.close();
    control.close();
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
          (listener) => new Promise<void>((resolve) => listener.close(() => resolve())),
        ),
    );
  }
  let discoveredWorkers: ManagedWorker[] = [];
  async function constructionFailed(error: unknown): Promise<never> {
    closing = true;
    await ownership?.close();
    await closeListeners();
    const workers = new Set([
      ...discoveredWorkers,
      ...[...bindings.values()].map((binding) => binding.worker),
    ]);
    for (const worker of workers) closeWorkerChannel(worker);
    await Promise.allSettled([
      ...[...bindings.values()].map((binding) => binding.volumeAdapter?.close()),
      ...[...retiredVolumes.keys()].map(closeRetiredVolume),
    ]);
    throw error;
  }
  try {
    if (ownership) {
      journal = ownership.journal;
      ownership.onLost(dropOwned);
      const failure = await refreshOwnership();
      if (failure) throw failure;
      void ownership.watch();
    } else if (options.stateDirectory) {
      if (!options.backend.list) throw Error("browser_worker_discovery_unavailable");
      const discovered = await options.backend.list(AbortSignal.timeout(30000));
      discoveredWorkers = discovered;
      const owned = new Map(discovered.map((worker) => [worker.id, worker]));
      const finishedRevisions = new Map<string, number>();
      const localJournal = await createExecutionJournal({
        directory: options.stateDirectory,
        installationId: options.installationId,
        onRecord: (record) =>
          restoreRecord(record, discovered, owned, finishedRevisions),
      });
      journal = localJournal;
      for (const id of localJournal.finishedIds()) rememberFinished(id);
      for (const worker of owned.values())
        await restoreOrphan(
          worker,
          localJournal.has(worker.executionId)
            ? (finishedRevisions.get(worker.executionId) ?? 0)
            : 0,
        );
    }
  } catch (error) {
    await constructionFailed(error);
  }
  let ownershipScan: Promise<unknown>;
  const scanOwnership = () =>
    (ownershipScan ??= refreshOwnership().finally(() => {
      ownershipScan = undefined;
    }));
  let reconciliation: Promise<void> = Promise.resolve();
  function reconcile(scan = true): Promise<void> {
    const scanWork = scan && ownership && !closing ? scanOwnership() : undefined;
    scanWork?.catch(() => {});
    const run = async () => {
      if (closing) return;
      const ownershipFailure = await scanWork;
      const currentBindings = [...bindings.values()];
      const recoveryIncarnations = new Map<ExecutionBinding, string>();
      for (const binding of currentBindings)
        if ((binding.revoked || binding.cleanupUnconfirmed) && !binding.creation)
          recoveryIncarnations.set(binding, binding.incarnation);
      let discovery: Promise<ManagedWorker[]> | undefined;
      let discovered: ManagedWorker[] | undefined;
      const remaining = currentBindings.values();
      const drain = async () => {
        for (const binding of remaining) {
          if (closing) break;
          await serializeExecution(binding.executionId, async () => {
            if (
              closing ||
              bindings.get(binding.executionId) !== binding ||
              (ownership && !ownership.owns(binding.executionId))
            )
              return;
            const blockedProfile =
              binding.phase === "recovery-blocked" &&
              !!binding.profileId &&
              !binding.stopConfirmed;
            const previousRecoveryError = binding.recoveryError;
            const retryableBlocked = retryableProfileRecovery(previousRecoveryError);
            const discoveryOnlyBlocked =
              blockedProfile &&
              !retryableBlocked &&
              (binding.workerDisappearing === true ||
                previousRecoveryError === "browser_worker_lost");
            try {
              if (binding.revoked || binding.cleanupUnconfirmed) {
                // A shared snapshot cannot prove absence for a newer recovery incarnation.
                if (recoveryIncarnations.get(binding) !== binding.incarnation) return;
                if (Date.now() < (binding.recoveryRetryAt ?? 0)) return;
                if (binding.recoveryPersistPending) {
                  try {
                    await persist(binding);
                    binding.recoveryPersistPending = false;
                    binding.statusError = binding.recoveryError;
                  } catch {
                    throw Error("browser_execution_journal_unavailable");
                  }
                }
                if (binding.phase === "recovery-blocked") {
                  if (blockedProfile) {
                    if (
                      !options.backend.list ||
                      (!retryableBlocked && !discoveryOnlyBlocked)
                    )
                      return;
                  } else {
                    binding.phase = binding.stopConfirmed
                      ? "cleanup-pending"
                      : "recovery-required";
                  }
                }
                if (
                  binding.recoveryError === "browser_worker_protocol_unsupported" &&
                  binding.profileId &&
                  !binding.stopConfirmed
                ) {
                  // Preserve the durable descriptor and grants so a compatible controller can roll back.
                  binding.phase = "recovery-blocked";
                  event(binding, "recovery-blocked", { error: binding.recoveryError });
                  return;
                }
                const attempts = Math.min(3, (binding.recoveryAttempts ?? 0) + 1);
                if (attempts !== binding.recoveryAttempts) {
                  const previousAttempts = binding.recoveryAttempts;
                  binding.recoveryAttempts = attempts;
                  try {
                    await persist(binding, "recovery-attempt");
                  } catch {
                    binding.recoveryAttempts = previousAttempts;
                    throw Error("browser_execution_journal_unavailable");
                  }
                }
                if (options.backend.list) {
                  discovered = await (discovery ??= options.backend.list(
                    AbortSignal.timeout(30000),
                  ));
                  const worker = discovered.find(
                    (worker) =>
                      worker.executionId === binding.executionId &&
                      worker.incarnation === binding.incarnation,
                  );
                  if (
                    (worker?.stopped || worker?.infrastructureOnly) &&
                    !binding.stopConfirmed &&
                    binding.recoveryError !== "browser_worker_protocol_unsupported"
                  ) {
                    adoptRecoveredWorker(binding, worker);
                    confirmTerminatedWorker(binding);
                    binding.phase = "cleanup-pending";
                  } else if (!worker) {
                    adoptRecoveredWorker(binding, undefined);
                    confirmTerminatedWorker(binding);
                    binding.phase = "cleanup-pending";
                  } else if (
                    binding.recoveryError === "browser_worker_protocol_unsupported" &&
                    !binding.stopConfirmed
                  ) {
                    throw Error(binding.recoveryError);
                  } else if (!binding.cleanupUnconfirmed && !binding.stopConfirmed) {
                    if (discoveryOnlyBlocked) {
                      binding.recoveryRetryAt = Date.now() + relistMs;
                      return;
                    }
                    const retryingSave = binding.phase === "finalizing";
                    const sameResource =
                      binding.worker?.id === worker.id &&
                      worker.profileId === binding.profileId;
                    const controlFailed =
                      /^browser_control_(disconnected|unavailable|timeout)$/.test(
                        binding.statusError ?? "",
                      );
                    if (!retryingSave || !sameResource || controlFailed)
                      adoptRecoveredWorker(binding, worker);
                    const currentWorker = binding.worker;
                    try {
                      currentWorker.runtime.setAutomation?.(
                        automationCallbacks(binding),
                      );
                      if (binding.fencePending)
                        await fenceRecoveredWorker(
                          binding,
                          currentWorker,
                          retryingSave || blockedProfile,
                        );
                      // A failed save has already revoked the worker's live session.
                      if (!retryingSave || binding.protocolUnverified)
                        await verifyRecoveredWorkerProtocol(
                          binding,
                          currentWorker,
                          retryingSave || blockedProfile,
                        );
                      await ensureRecoveredProfileStorage(binding);
                      if (!binding.storageConnection)
                        await attachWorkerStorage(binding, AbortSignal.timeout(10000));
                      await dispatch(
                        {
                          op: "finalize",
                          executionId: binding.executionId,
                        },
                        undefined,
                        undefined,
                        { blockedRetry: blockedProfile },
                      );
                    } catch (error) {
                      if (
                        !binding.profileId &&
                        binding.recoveryAttempts >= 3 &&
                        errorCode(error) !== "browser_worker_protocol_unsupported"
                      ) {
                        try {
                          if (ownership) {
                            // A successor must see the cleanup decision before Pod deletion.
                            binding.phase = "finalizing";
                            await persist(binding);
                          }
                          await removeWorker(currentWorker, AbortSignal.timeout(30000));
                        } catch (cleanup) {
                          throw new WorkerCleanupFailure(error, cleanup);
                        }
                        binding.worker = undefined;
                        binding.starting = undefined;
                        binding.cleanupUnconfirmed = false;
                        binding.stopConfirmed = true;
                        binding.finalResult = {
                          stopped: true,
                          used: true,
                          graceful: false,
                        };
                        binding.phase = "cleanup-pending";
                        await dispatch({
                          op: "finalize",
                          executionId: binding.executionId,
                        });
                      } else throw error;
                    }
                    return;
                  }
                }
                if (binding.recoveryError === "browser_worker_protocol_unsupported") {
                  if (!binding.stopConfirmed) throw Error(binding.recoveryError);
                  binding.recoveryError = undefined;
                }
                if (
                  binding.worker ||
                  binding.cleanupUnconfirmed ||
                  ["cleanup-pending", "finalizing"].includes(binding.phase) ||
                  binding.stopConfirmed
                )
                  await dispatch({ op: "finalize", executionId: binding.executionId });
                return;
              }
              const now = Date.now();
              if (expired(binding)) {
                binding.reclaimReason = "maximum-lifetime";
                await dispatch({ op: "finalize", executionId: binding.executionId });
                return;
              }
              if (now - binding.lastActivityAt < idleRegistrationMs || binding.creation)
                return;
              if (!binding.worker) return;
              const status = await readWorkerStatus(binding.worker);
              binding.checkedAt = Date.now();
              binding.statusError = undefined;
              binding.idleProtection = workerIdleProtection(status, now, !ownership);
              binding.launchMode = status.launchMode;
              binding.displayReady = status.displayReady;
              if (binding.idleProtection) return;
              binding.reclaimReason = "idle";
              await dispatch({
                op: "finalize",
                executionId: binding.executionId,
                ifIdle: true,
                expectedGeneration: status.session.generation,
              });
            } catch (error) {
              binding.checkedAt = Date.now();
              const code = errorCode(error);
              binding.statusError = code;
              if (code === "browser_worker_lost") binding.workerDisappearing = true;
              const recoveryCode = discoveryOnlyBlocked
                ? previousRecoveryError
                : code === "browser_worker_lost" &&
                    blockedProfile &&
                    previousRecoveryError
                  ? previousRecoveryError
                  : (error as { retryable?: unknown })?.retryable === true
                    ? "browser_worker_discovery_failed"
                    : code === "browser_execution_journal_unavailable" &&
                        blockedProfile &&
                        previousRecoveryError
                      ? previousRecoveryError
                      : code;
              binding.idleProtection = "unknown";
              if (binding.revoked)
                binding.recoveryRetryAt =
                  binding.checkedAt +
                  1000 * 2 ** Math.max(0, (binding.recoveryAttempts ?? 1) - 1);
              if (
                binding.revoked &&
                binding.profileId &&
                !binding.stopConfirmed &&
                binding.statusError === "browser_worker_protocol_unsupported"
              ) {
                binding.phase = "recovery-blocked";
                binding.recoveryError = binding.statusError;
                event(binding, "recovery-blocked", { error: binding.recoveryError });
              } else if (
                binding.revoked &&
                binding.profileId &&
                !binding.stopConfirmed &&
                binding.recoveryAttempts >= 3 &&
                bindings.has(binding.executionId)
              ) {
                const failedPendingPersist =
                  code === "browser_execution_journal_unavailable" &&
                  binding.recoveryPersistPending === true;
                const stateChanged =
                  !blockedProfile ||
                  binding.phase !== "recovery-blocked" ||
                  previousRecoveryError !== recoveryCode ||
                  binding.recoveryPersistPending === true;
                binding.phase = "recovery-blocked";
                binding.recoveryError = recoveryCode;
                binding.recoveryRetryAt = binding.checkedAt + relistMs;
                if (stateChanged && !failedPendingPersist) {
                  try {
                    await persist(binding);
                    binding.recoveryPersistPending = false;
                  } catch {
                    binding.recoveryPersistPending = true;
                    binding.statusError = "browser_execution_journal_unavailable";
                  }
                }
                if (!blockedProfile || previousRecoveryError !== binding.recoveryError)
                  event(binding, "recovery-blocked", {
                    error: binding.statusError ?? binding.recoveryError,
                  });
              }
              /* Unknown status or failed finalization retains resources and ownership. */
            }
          });
        }
      };
      try {
        // Drain all lanes before closing channels from the shared discovery snapshot.
        const results = await Promise.allSettled(
          Array.from({ length: Math.min(4, currentBindings.length) }, drain),
        );
        const failure = results.find((result) => result.status === "rejected");
        if (failure) throw failure.reason;
      } finally {
        if (discovered) closeUnusedDiscovery(discovered);
      }
      if (ownershipFailure) throw ownershipFailure;
    };
    reconciliation = reconciliation.then(run, run);
    return reconciliation;
  }
  let reconciliationTimer: ReturnType<typeof setTimeout>;
  const schedule = () => {
    reconciliationTimer = setTimeout(() => {
      void reconcile(false)
        .catch(() => {})
        .finally(() => {
          if (!closing) schedule();
        });
    }, reconciliationMs);
    reconciliationTimer.unref();
  };
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(options.port ?? 8080, options.host ?? "127.0.0.1", resolve);
  }).catch(constructionFailed);
  await new Promise<void>((resolve, reject) => {
    controlServer.once("error", reject);
    controlServer.listen(
      options.controlPort ?? 0,
      options.controlHost ?? "127.0.0.1",
      resolve,
    );
  }).catch(constructionFailed);
  if (peerServer)
    await new Promise<void>((resolve, reject) => {
      peerServer.once("error", reject);
      peerServer.listen(
        options.peerPort ?? 8084,
        options.peerHost ?? "0.0.0.0",
        resolve,
      );
    }).catch(constructionFailed);
  schedule();
  // Ownership can move while a different worker is waiting for a Profile save.
  const ownershipTimer = ownership
    ? setInterval(() => void scanOwnership().catch(() => {}), reconciliationMs)
    : undefined;
  ownershipTimer?.unref();
  origin ??= `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return {
    controlOrigin: `http://127.0.0.1:${(controlServer.address() as AddressInfo).port}`,
    origin,
    command,
    bindings,
    async expireProfiles(signal?: AbortSignal) {
      if (!options.profileStore) return 0;
      await recoverProfiles();
      return options.profileStore.expire(
        signal,
        (profileId) => profileLeases.has(profileId),
        ownership?.withUnleasedProfile,
      );
    },
    capacity: () => ({
      ...admission.status(),
      recoveryBlocked: [...bindings.values()].filter(
        (binding) => binding.phase === "recovery-blocked",
      ).length,
      waitingClients: [...bindings.values()].reduce(
        (sum, binding) => sum + (binding.creation?.waiters.size ?? 0),
        0,
      ),
    }),
    reconcile,
    async stop(settings: { finalize?: boolean; preserveWorkers?: boolean } = {}) {
      const finalize =
        settings.finalize ??
        !(
          settings.preserveWorkers ??
          (Boolean(journal) || options.backend.preserveWorkersOnShutdown === true)
        );
      if (stopped) return;
      if (stopping) return stopping;
      stopping = (async () => {
        closing = true;
        clearTimeout(reconciliationTimer);
        clearInterval(ownershipTimer);
        const drained = await Promise.allSettled([reconciliation, ownershipScan]);
        let failure: unknown = drained.find(
          (result) => result.status === "rejected",
        )?.reason;
        if (!finalize) for (const binding of bindings.values()) binding.life.abort();
        for (const binding of bindings.values()) {
          const preserve = !finalize && !directCdpExecutions.has(binding.executionId);
          try {
            if (preserve) {
              if (
                binding.creationFailure instanceof WorkerCleanupFailure ||
                binding.cleanupUnconfirmed
              )
                throw (
                  binding.creationFailure ?? Error("browser_worker_cleanup_unconfirmed")
                );
              binding.life.abort();
              if (binding.creation)
                await binding.starting?.catch((error) => {
                  if (
                    error?.name !== "AbortError" &&
                    ![
                      "browser_worker_creation_cancelled",
                      "browser_execution_revoked",
                      "browser_control_timeout",
                      "browser_storage_disconnected",
                    ].includes(error?.message)
                  )
                    throw error;
                });
              await binding.persisted;
            } else await command({ op: "finalize", executionId: binding.executionId });
          } catch (error) {
            failure ??= error;
          } finally {
            if (preserve) {
              binding.storageDisconnect?.();
              binding.storageConnection?.close();
              closeWorkerChannel(binding.worker);
              try {
                await binding.volumeAdapter?.close();
              } catch (error) {
                failure ??= error;
              }
            }
          }
        }
        if (ownership) {
          try {
            await ownership.release();
          } catch (error) {
            failure ??= error;
          } finally {
            await ownership.close();
          }
        }
        for (const profileId of retiredVolumes.keys()) {
          try {
            await closeRetiredVolume(profileId);
          } catch (error) {
            failure ??= error;
          }
        }
        await closeListeners();
        if (failure) throw failure;
      })().finally(() => {
        stopped = true;
        stopping = undefined;
      });
      return stopping;
    },
  };
}
function errorCode(error: any, grant?: Access) {
  // Session loss revokes its own grant; preserve the cause for the detecting request.
  if (
    error?.message === "browser_session_lost" &&
    grant?.binding.recoveryError === "browser_session_lost"
  )
    return "browser_session_lost";
  if (grant?.life.signal.aborted || grant?.binding.revoked)
    return "browser_execution_revoked";
  return /^browser_[a-z_]+$/.test(error?.message)
    ? error.message
    : "browser_worker_unavailable";
}

function isOwnershipChange(code: string) {
  return (
    code === "browser_controller_owner_moved" || code === "browser_controller_fenced"
  );
}

function retryableProfileRecovery(code?: string) {
  return /^browser_(?:control_(?:disconnected|unavailable|timeout)|worker_(?:not_ready|discovery_failed)|storage_already_attached|profile_upload_failed|(?:kubernetes|docker)_unavailable)$/.test(
    code ?? "",
  );
}

function errorStatus(error: unknown, grant?: Access) {
  const code = errorCode(error, grant);
  if (isOwnershipChange(code)) return 503;
  if (["browser_access_denied", "browser_execution_revoked"].includes(code)) return 403;
  return /_(capacity_exceeded|overloaded)$/.test(code) ? 503 : 502;
}

function finalizationDetails(result: any) {
  return {
    ...(typeof result.used === "boolean" ? { used: result.used } : {}),
    ...(typeof result.graceful === "boolean" ? { graceful: result.graceful } : {}),
    ...(result.archive
      ? {
          archive: { sha256: result.archive.sha256, byteSize: result.archive.byteSize },
        }
      : {}),
  };
}
function validConfirmedCommit(commit: any, incarnation: string) {
  const result = commit?.result;
  const archive = result?.archive;
  return (
    !!commit &&
    typeof commit === "object" &&
    !Array.isArray(commit) &&
    typeof commit.incarnation === "string" &&
    commit.incarnation === incarnation &&
    Object.keys(commit).every((key) => ["incarnation", "result"].includes(key)) &&
    !!result &&
    typeof result === "object" &&
    !Array.isArray(result) &&
    Object.keys(result).every((key) => ["used", "graceful", "archive"].includes(key)) &&
    ["used", "graceful"].every(
      (key) => result[key] === undefined || typeof result[key] === "boolean",
    ) &&
    !!archive &&
    typeof archive === "object" &&
    !Array.isArray(archive) &&
    Object.keys(archive).every((key) => ["sha256", "byteSize"].includes(key)) &&
    typeof archive.sha256 === "string" &&
    /^[a-f0-9]{64}$/.test(archive.sha256) &&
    Number.isSafeInteger(archive.byteSize) &&
    archive.byteSize > 0 &&
    archive.byteSize <= MAX_ARCHIVE_BYTES
  );
}
export function validateControllerRecord(data: any) {
  const invalid = () => {
    throw Error("browser_execution_journal_corrupt");
  };
  if (!data || typeof data !== "object" || Array.isArray(data)) invalid();
  if (
    data.workerProtocol !== undefined &&
    (typeof data.workerProtocol !== "string" ||
      !/^browser-sandbox\.worker\/v[1-9][0-9]{0,3}$/.test(data.workerProtocol))
  )
    invalid();
  if (
    data.recoveryError !== undefined &&
    (typeof data.recoveryError !== "string" ||
      !/^browser_[a-z_]+$/.test(data.recoveryError))
  )
    invalid();
  if (
    data.recoveryAttempts !== undefined &&
    (!Number.isInteger(data.recoveryAttempts) ||
      data.recoveryAttempts < 0 ||
      data.recoveryAttempts > 3)
  )
    invalid();
  if (
    ![
      "registered",
      "starting",
      "active",
      "finalizing",
      "cleanup-pending",
      "recovery-required",
      "recovery-blocked",
      "finished",
    ].includes(data.phase)
  )
    invalid();
  for (const key of [
    "stopConfirmed",
    "cleanupUnconfirmed",
    "infrastructureOnly",
    "profileAcquired",
  ])
    if (data[key] !== undefined && typeof data[key] !== "boolean") invalid();
  if (
    data.stopConfirmed &&
    (!["finalizing", "cleanup-pending", "recovery-blocked", "finished"].includes(
      data.phase,
    ) ||
      data.finalResult?.stopped !== true)
  )
    invalid();
  if (
    data.finalResult !== undefined &&
    (!data.finalResult ||
      typeof data.finalResult !== "object" ||
      Array.isArray(data.finalResult) ||
      data.finalResult.stopped !== true)
  )
    invalid();
  if (
    data.confirmedCommit !== undefined &&
    (!data.profileId || !validConfirmedCommit(data.confirmedCommit, data.incarnation))
  )
    invalid();
  if (
    data.cleanupUnconfirmed &&
    (data.generation !== undefined ||
      ![
        "recovery-required",
        "recovery-blocked",
        "finalizing",
        "cleanup-pending",
      ].includes(data.phase))
  )
    invalid();
  if (data.infrastructureOnly && !data.stopConfirmed) invalid();
  if (data.profileId !== undefined && !validProfileId(data.profileId)) invalid();
  if (data.storageMode !== undefined && !["host", "volume"].includes(data.storageMode))
    invalid();
  if (
    (data.profileId !== undefined && data.storageMode === undefined) ||
    (data.storageMode === "volume" && data.profileId === undefined)
  )
    invalid();
  if (data.phase === "finished") return;
  if (
    !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(
      data.incarnation ?? "",
    ) ||
    !Number.isSafeInteger(data.registeredAt) ||
    !Number.isSafeInteger(data.lastActivityAt) ||
    !Array.isArray(data.grants)
  )
    invalid();
  try {
    if (
      JSON.stringify(normalizeAllowedDomains(data.allowedDomains)) !==
      JSON.stringify(data.allowedDomains)
    )
      invalid();
  } catch {
    invalid();
  }
  for (const [key, limit] of [
    ["generation", 128],
    ["workerId", 256],
  ] as const) {
    const value = data[key];
    if (
      value !== undefined &&
      (typeof value !== "string" || !value || value.length > limit)
    )
      invalid();
  }
  if (data.viewerRevision !== undefined && !validViewerRevision(data.viewerRevision))
    invalid();
  if (
    data.viewerReleasePending !== undefined &&
    (data.viewerReleasePending !== true || !data.endpoint)
  )
    invalid();
  if (
    data.viewerReleasePreparing !== undefined &&
    (data.viewerReleasePreparing !== true || data.viewerReleasePending !== true)
  )
    invalid();
  if (data.endpoint !== undefined) {
    if (
      !data.endpoint ||
      typeof data.endpoint !== "object" ||
      !validWorkerViewerToken(data.endpoint.viewerToken)
    )
      invalid();
    try {
      const url = new URL(data.endpoint.cdpUrl);
      if (
        url.protocol !== "ws:" ||
        url.username ||
        url.password ||
        url.search ||
        url.hash ||
        !/^\/execution\/[a-f0-9]{64}$/.test(url.pathname)
      )
        invalid();
    } catch {
      invalid();
    }
  }
  if (
    data.viewerReleasePreviousToken !== undefined &&
    (data.viewerReleasePending !== true ||
      !validWorkerViewerToken(data.viewerReleasePreviousToken) ||
      data.viewerReleasePreviousToken === data.endpoint.viewerToken ||
      (data.viewerReleasePreparing &&
        !savedViewerReleaseIntent(
          data.endpoint.viewerToken,
          data.viewerReleasePreviousToken,
          data.endpoint.cdpUrl,
        )))
  )
    invalid();
  if (
    data.viewerReleaseGrants !== undefined &&
    (data.viewerReleasePending !== true ||
      !Array.isArray(data.viewerReleaseGrants) ||
      data.viewerReleaseGrants.some((grant) => grant?.kind !== "view"))
  )
    invalid();
  const tokens = new Set<string>();
  for (const grant of [...data.grants, ...(data.viewerReleaseGrants ?? [])]) {
    if (
      !grant ||
      !/^[a-f0-9]{64}$/.test(grant.token ?? "") ||
      tokens.has(grant.token) ||
      !["cdp", "view"].includes(grant.kind) ||
      typeof grant.control !== "boolean" ||
      typeof grant.resize !== "boolean" ||
      (grant.actorId !== undefined && !validViewerActor(grant.actorId)) ||
      (grant.expiresAt !== undefined &&
        (!Number.isSafeInteger(grant.expiresAt) || grant.expiresAt < 1))
    )
      invalid();
    tokens.add(grant.token);
  }
}
