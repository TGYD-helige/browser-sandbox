import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import {
  checkViewerRevision,
  validViewerActor,
  validWorkerViewerToken,
} from "./access-server.js";
import { waitForControl } from "./automation-control.js";
import { createHostForwarding } from "./controller-forwarding.js";
import { createGrantRegistry } from "./controller-grants.js";
import { createControllerIngress } from "./controller-ingress.js";
import {
  type ControllerAccess,
  createBindingPersistence,
  type ExecutionBinding,
  errorCode,
  finalizationDetails,
  validConfirmedCommit,
} from "./controller-persistence.js";
import { createControllerRecovery } from "./controller-recovery.js";
import { createExecutionJournal, isExecutionRecord } from "./execution-journal.js";
import type { StorageAdapter } from "./host-client.js";
import { WorkerCleanupFailure } from "./lifecycle-errors.js";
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
import { createSerialWork } from "./serial-work.js";
import type { SessionStatus } from "./session.js";
import type { ExecutionRecord, ExecutionStateStore, ProfileStore } from "./storage.js";
import { createWorkerAdmission } from "./worker-admission.js";
import {
  LEGACY_WORKER_PROTOCOL,
  validViewerReleaseIntent,
  viewerReleaseIntentToken,
  WORKER_PROTOCOL,
  type WorkerStatus,
  type WorkerViewerReleaseResult,
  workerIdleProtection,
} from "./worker-protocol.js";
import { onProtectedUpgrade } from "./ws-upgrade.js";

export type { ExecutionBinding } from "./controller-persistence.js";
export { validateControllerRecord } from "./controller-persistence.js";

type Access = ControllerAccess;

export interface ControllerOptions {
  backend: ManagedBackend;
  /** Durable Profile archive store; default local-disk adapter owns a single private directory. */
  profileStore?: ProfileStore;
  /** Durable CAS execution state store (mutually exclusive with stateDirectory and ownership). */
  stateStore?: ExecutionStateStore & { list(): Promise<ExecutionRecord[]> };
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

/** Managed browser controller; infrastructure, worker addresses, and storage stay behind this interface. */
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
  if (
    options.stateStore &&
    (options.ownership ||
      options.stateDirectory ||
      typeof options.stateStore.list !== "function")
  )
    throw Error("browser_controller_configuration_invalid");
  const bindings = new Map<string, ExecutionBinding>();
  const grants = createGrantRegistry<ExecutionBinding>();
  const storageAttachments = new Set<ExecutionBinding>();
  const finished = new Set<string>();
  const rememberFinished = (id: string) => {
    finished.add(id);
    if (finished.size > 65536) finished.delete(finished.values().next().value);
  };
  let journal: ExecutionStateStore | undefined;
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
  let closing = false;
  let stopped = false;
  let stopping: Promise<void> | undefined;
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
  const persist = createBindingPersistence({
    getStore: () => journal,
    grants,
    bindings,
    ownership,
  });
  const allowedOrigin = (req: import("node:http").IncomingMessage) =>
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
    request: any,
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
      .find((item) => item.kind === "cdp" && !item.expiresAt);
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
  const serializeExecution = createSerialWork();
  const recovery = createControllerRecovery({
    backend: options.backend,
    ownership,
    profileStore: options.profileStore,
    bindings,
    finished,
    profileLeases,
    retiredVolumes,
    admission,
    idleRegistrationMs,
    reconciliationMs,
    isClosing: () => closing,
    expired,
    supportedProtocol,
    rememberFinished,
    closeRetiredVolume,
    serializeExecution,
    persist,
    revokeExecution,
    issue,
    confirmTerminatedWorker,
    automationCallbacks,
    bindStorage,
    attachWorkerStorage,
    dispatch,
    event,
  });
  async function checkGeneration(binding: ExecutionBinding, signal?: AbortSignal) {
    const status = await recovery.readWorkerStatus(binding.worker, signal);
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
            for (const [waiterSignal, waiter] of attempt.waiters) {
              if (!waiterSignal.aborted && !accessEnded(binding, waiter)) return;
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
              await recovery.removeWorker(binding.worker, AbortSignal.timeout(30000));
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
          const status = await recovery.readWorkerStatus(worker, signal);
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
      await recovery.recoverProfiles(request.profileId, request.executionId);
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
        await recovery.recoverProfiles(request.profileId, request.executionId);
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
            const worker = await recovery.refreshRecoveredWorker(binding, signal);
            if (!worker || worker.stopped || worker.infrastructureOnly)
              throw Error("browser_worker_lost");
          }
          if (
            binding.worker &&
            !binding.worker.stopped &&
            !binding.worker.infrastructureOnly
          ) {
            if (binding.fencePending)
              await recovery.fenceRecoveredWorker(
                binding,
                binding.worker,
                true,
                signal,
              );
            if (binding.protocolUnverified || binding.phase === "recovery-blocked")
              await recovery.verifyRecoveredWorkerProtocol(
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
        const worker = await recovery.refreshRecoveredWorker(binding, signal);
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
          await recovery.fenceRecoveredWorker(binding, binding.worker, true, signal);
        if (binding.protocolUnverified || binding.phase === "recovery-blocked")
          await recovery.verifyRecoveredWorkerProtocol(
            binding,
            binding.worker,
            true,
            signal,
          );
        binding.worker.runtime.setAutomation?.(automationCallbacks(binding));
        await recovery.ensureRecoveredProfileStorage(binding);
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
          try {
            binding.worker = workers.find(
              (worker) =>
                worker.executionId === id && worker.incarnation === binding.incarnation,
            );
          } finally {
            recovery.closeUnusedDiscovery(workers);
          }
        }
        if (binding.worker) {
          // Creation never reached a client: this incarnation received no browser commands.
          await recovery.removeWorker(binding.worker, signal);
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
              await recovery.removeWorker(binding.worker, AbortSignal.timeout(30000));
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
          await recovery.removeWorker(binding.worker, signal);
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
            await recovery.loadOwned(request.executionId);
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
          if (binding) await recovery.dropOwned(id, false);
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
  const ingress = createControllerIngress({
    ownership,
    viewerOrigins: options.viewerOrigins ?? [],
    directCdpDigest,
    directCdpExecutions,
    capacityLimits,
    bindings,
    finished,
    grants,
    isClosing: () => closing,
    isRestoring: recovery.isRestoring,
    allowedOrigin,
    accessEnded,
    access,
    authorizeAccess: options.authorizeAccess,
    ensureWorker,
    checkGeneration,
    command,
    connectionEvent,
  });
  async function closeListeners() {
    forwarding.close();
    await ingress.closeIngress(controlServer, () => control.close());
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
    for (const worker of workers) recovery.closeWorkerChannel(worker);
    await Promise.allSettled([
      ...[...bindings.values()].map((binding) => binding.volumeAdapter?.close()),
      ...[...retiredVolumes.keys()].map(closeRetiredVolume),
    ]);
    throw error;
  }
  try {
    if (ownership) {
      journal = ownership.journal;
      ownership.onLost(recovery.dropOwned);
      const failure = await recovery.refreshOwnership();
      if (failure) throw failure;
      void ownership.watch();
    } else if (options.stateDirectory || options.stateStore) {
      if (!options.backend.list) throw Error("browser_worker_discovery_unavailable");
      const discovered = await options.backend.list(AbortSignal.timeout(30000));
      discoveredWorkers = discovered;
      const owned = new Map(discovered.map((worker) => [worker.id, worker]));
      const finishedRevisions = new Map<string, number>();
      let hasFinishedRecord: (id: string) => boolean;
      if (options.stateDirectory) {
        const localJournal = await createExecutionJournal({
          directory: options.stateDirectory,
          installationId: options.installationId,
          onRecord: (record) =>
            recovery.restoreRecord(record, discovered, owned, finishedRevisions),
        });
        journal = localJournal;
        for (const id of localJournal.finishedIds()) rememberFinished(id);
        hasFinishedRecord = (id) => localJournal.has(id);
      } else {
        const stateStore = options.stateStore;
        const records = await stateStore.list();
        if (!Array.isArray(records)) throw Error("browser_execution_journal_corrupt");
        if (records.length > 65536) throw Error("browser_execution_capacity_exceeded");
        const seenIds = new Set<string>();
        for (const record of records) {
          if (
            !record ||
            typeof record.executionId !== "string" ||
            !executionIdPattern.test(record.executionId) ||
            !isExecutionRecord(record, record.executionId) ||
            seenIds.has(record.executionId)
          )
            throw Error("browser_execution_journal_corrupt");
          seenIds.add(record.executionId);
          await recovery.restoreRecord(record, discovered, owned, finishedRevisions);
        }
        journal = stateStore;
        for (const id of finishedRevisions.keys()) rememberFinished(id);
        hasFinishedRecord = (id) => finishedRevisions.has(id);
      }
      for (const worker of owned.values())
        await recovery.restoreOrphan(
          worker,
          hasFinishedRecord(worker.executionId)
            ? (finishedRevisions.get(worker.executionId) ?? 0)
            : 0,
        );
    }
  } catch (error) {
    await constructionFailed(error);
  }
  let reconciliationTimer: ReturnType<typeof setTimeout>;
  const schedule = () => {
    reconciliationTimer = setTimeout(() => {
      void recovery
        .reconcile(false)
        .catch(() => {})
        .finally(() => {
          if (!closing) schedule();
        });
    }, reconciliationMs);
    reconciliationTimer.unref();
  };
  await new Promise<void>((resolve, reject) => {
    ingress.server.once("error", reject);
    ingress.server.listen(options.port ?? 8080, options.host ?? "127.0.0.1", resolve);
  }).catch(constructionFailed);
  origin ??= `http://127.0.0.1:${(ingress.server.address() as AddressInfo).port}`;
  await new Promise<void>((resolve, reject) => {
    controlServer.once("error", reject);
    controlServer.listen(
      options.controlPort ?? 0,
      options.controlHost ?? "127.0.0.1",
      resolve,
    );
  }).catch(constructionFailed);
  if (ingress.peerServer)
    await new Promise<void>((resolve, reject) => {
      ingress.peerServer.once("error", reject);
      ingress.peerServer.listen(
        options.peerPort ?? 8084,
        options.peerHost ?? "0.0.0.0",
        resolve,
      );
    }).catch(constructionFailed);
  schedule();
  // Ownership can move while a different worker is waiting for a Profile save.
  const ownershipTimer = ownership
    ? setInterval(() => void recovery.scanOwnership().catch(() => {}), reconciliationMs)
    : undefined;
  ownershipTimer?.unref();
  return {
    controlOrigin: `http://127.0.0.1:${(controlServer.address() as AddressInfo).port}`,
    origin,
    command,
    bindings,
    async expireProfiles(signal?: AbortSignal) {
      if (!options.profileStore) return 0;
      await recovery.recoverProfiles();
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
    reconcile: recovery.reconcile,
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
        const drained = await recovery.drainBackground();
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
              recovery.closeWorkerChannel(binding.worker);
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
