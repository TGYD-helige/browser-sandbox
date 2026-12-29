import { validWorkerViewerToken } from "./access-server.js";
import type { AutomationCoordinator } from "./automation-control.js";
import { mapBounded } from "./concurrency.js";
import {
  type ExecutionBinding,
  errorCode,
  isOwnershipChange,
  retryableProfileRecovery,
  validateControllerRecord,
  validWorkerProtocol,
} from "./controller-persistence.js";
import { WorkerCleanupFailure } from "./lifecycle-errors.js";
import { validProfileId } from "./local-profiles.js";
import type {
  ExecutionOwnership,
  ManagedBackend,
  ManagedWorker,
} from "./managed-backend.js";
import type { ExecutionRecord, ProfileStore } from "./storage.js";
import type { createWorkerAdmission } from "./worker-admission.js";
import {
  LEGACY_WORKER_PROTOCOL,
  savedViewerReleaseIntent,
  viewerReleaseIntentToken,
  type WorkerStatus,
  workerIdleProtection,
} from "./worker-protocol.js";

export interface ControllerRecoveryDeps {
  backend: ManagedBackend;
  ownership?: ExecutionOwnership;
  profileStore?: ProfileStore;
  bindings: Map<string, ExecutionBinding>;
  finished: Set<string>;
  profileLeases: Map<string, { executionId: string; incarnation: string }>;
  retiredVolumes: Map<string, NonNullable<ExecutionBinding["volumeAdapter"]>>;
  admission: ReturnType<typeof createWorkerAdmission>;
  idleRegistrationMs: number;
  reconciliationMs: number;
  isClosing(): boolean;
  expired(binding: ExecutionBinding): boolean;
  supportedProtocol(protocol: unknown): boolean;
  rememberFinished(id: string): void;
  closeRetiredVolume(profileId: string): Promise<void> | undefined;
  serializeExecution<T>(id: string, work: () => Promise<T>): Promise<T>;
  persist(
    binding: ExecutionBinding,
    mode?: "lifecycle" | "recovery-attempt" | "read-endpoint",
  ): Promise<void>;
  revokeExecution(binding: ExecutionBinding): void;
  issue(
    binding: ExecutionBinding,
    kind: "cdp" | "view",
    durationMs?: number,
    control?: boolean,
    resize?: boolean,
    actorId?: string,
    restored?: { token: string; expiresAt?: number },
  ): unknown;
  confirmTerminatedWorker(binding: ExecutionBinding): void;
  automationCallbacks(binding: ExecutionBinding): AutomationCoordinator;
  bindStorage(binding: ExecutionBinding): void;
  attachWorkerStorage(binding: ExecutionBinding, signal?: AbortSignal): Promise<void>;
  dispatch(
    request: any,
    peer?: any,
    signal?: AbortSignal,
    options?: { blockedRetry?: boolean },
  ): Promise<any>;
  event(
    binding: Pick<ExecutionBinding, "executionId" | "incarnation">,
    type: "creating" | "ready" | "failed" | "removed" | "recovery-blocked" | "fenced",
    extra?: Record<string, unknown>,
  ): void;
}

/**
 * Owns worker discovery adoption, boot recovery, orphan handling, profile lease recovery,
 * ownership refreshes, and periodic reconciliation.
 */
export function createControllerRecovery(deps: ControllerRecoveryDeps) {
  const {
    backend,
    ownership,
    profileStore,
    bindings,
    finished,
    profileLeases,
    retiredVolumes,
    admission,
    idleRegistrationMs,
    reconciliationMs,
    isClosing,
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
  } = deps;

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

  async function removeWorker(worker: ManagedWorker, signal: AbortSignal) {
    let failure: unknown;
    try {
      await backend.remove(worker, signal);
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

  async function fenceRecoveredWorker(
    binding: ExecutionBinding,
    worker: ManagedWorker,
    allowRevoked: boolean,
    signal = AbortSignal.timeout(15000),
  ) {
    if (!ownership) return;
    try {
      await backend.fence?.(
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
      if (validWorkerProtocol(status.protocol))
        binding.workerProtocol = status.protocol;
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
    if (!backend.list) return binding.worker;
    const workers = await backend.list(signal);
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
    if (!backend.list) throw Error("browser_profile_leases_unavailable");
    // Share discovery, while finalization stays in each execution's own operation.
    const workers = await (recovering ??= backend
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

  function dropOwned(id: string, fenced = true) {
    const binding = bindings.get(id);
    if (!binding) return;
    if (fenced && !isClosing() && binding.phase !== "finished")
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

  async function restoreRecord(
    record: ExecutionRecord,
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
    finished.delete(worker.executionId);
    const binding: ExecutionBinding = {
      executionId: worker.executionId,
      incarnation: worker.incarnation,
      profileId: worker.profileId,
      profileAcquired:
        ownership && worker.profileId && !worker.infrastructureOnly ? false : undefined,
      storageMode: worker.profileId ? (profileStore ? "volume" : "host") : undefined,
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
      fencePending:
        ownership && !worker.infrastructureOnly && !worker.stopped ? true : undefined,
      protocolUnverified:
        !worker.infrastructureOnly && !worker.stopped ? true : undefined,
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
      await persist(binding);
      return;
    }
    try {
      if (ownership && !worker.infrastructureOnly && !worker.stopped) {
        await backend.fence?.(
          worker,
          ownership.epoch(worker.executionId),
          AbortSignal.timeout(15000),
        );
        binding.fencePending = false;
      }
      if (worker.infrastructureOnly || worker.stopped) {
        await persist(binding);
        return;
      }
      await attachWorkerStorage(binding);
      const status = await readWorkerStatus(worker);
      if (validWorkerProtocol(status.protocol))
        binding.workerProtocol = status.protocol;
      if (!supportedProtocol(status.protocol))
        throw Error("browser_worker_protocol_unsupported");
      binding.protocolUnverified = false;
      binding.phase = "finalizing";
    } catch (error) {
      binding.recoveryError = errorCode(error);
    }
    await persist(binding);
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
      const store = ownership.journal;
      const record = await store.read(id);
      const terminal = record?.data.phase === "finished";
      if (!terminal) finished.delete(id);
      if (!record && orphan === undefined) return;
      const target = terminal ? id : undefined;
      const discovered =
        workers ?? (await backend.list(AbortSignal.timeout(30000), target));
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
          if (!record) await store.create(id, { phase: "finished" });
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
    const discovered = await backend.list(AbortSignal.timeout(30000));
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
        const current = await backend.list(AbortSignal.timeout(30000));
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

  let ownershipScan: Promise<unknown>;
  const scanOwnership = () =>
    (ownershipScan ??= refreshOwnership().finally(() => {
      ownershipScan = undefined;
    }));

  let reconciliation: Promise<void> = Promise.resolve();
  function reconcile(scan = true): Promise<void> {
    const scanWork = scan && ownership && !isClosing() ? scanOwnership() : undefined;
    scanWork?.catch(() => {});
    const run = async () => {
      if (isClosing()) return;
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
          if (isClosing()) break;
          await serializeExecution(binding.executionId, async () => {
            if (
              isClosing() ||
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
                    if (!backend.list || (!retryableBlocked && !discoveryOnlyBlocked))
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
                if (backend.list) {
                  discovered = await (discovery ??= backend.list(
                    AbortSignal.timeout(30000),
                  ));
                  const worker = discovered.find(
                    (candidate) =>
                      candidate.executionId === binding.executionId &&
                      candidate.incarnation === binding.incarnation,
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

  return {
    closeWorkerChannel,
    closeUnusedDiscovery,
    removeWorker,
    readWorkerStatus,
    fenceRecoveredWorker,
    verifyRecoveredWorkerProtocol,
    refreshRecoveredWorker,
    recoverProfiles,
    dropOwned,
    restoreRecord,
    ensureRecoveredProfileStorage,
    restoreOrphan,
    loadOwned,
    refreshOwnership,
    scanOwnership,
    reconcile,
    isRestoring: (id: string) => restoring.has(id),
    drainBackground: () => Promise.allSettled([reconciliation, ownershipScan]),
  };
}
