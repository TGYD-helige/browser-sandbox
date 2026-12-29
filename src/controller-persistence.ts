import { isDeepStrictEqual } from "node:util";
import {
  validViewerActor,
  validViewerRevision,
  validWorkerViewerToken,
} from "./access-server.js";
import type { ControllerGrant, createGrantRegistry } from "./controller-grants.js";
import type { StorageAdapter } from "./host-client.js";
import { validProfileId } from "./local-profiles.js";
import type { ExecutionOwnership, ManagedWorker } from "./managed-backend.js";
import type { ControlPeer } from "./network-control.js";
import { normalizeAllowedDomains } from "./network-policy.js";
import { MAX_ARCHIVE_BYTES } from "./profiles.js";
import type { ExecutionStateStore } from "./storage.js";
import type { WorkerSlot } from "./worker-admission.js";
import { savedViewerReleaseIntent, WORKER_PROTOCOL } from "./worker-protocol.js";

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
  creation?: { abort: AbortController; waiters: Map<AbortSignal, ControllerAccess> };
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

export type ControllerAccess = ControllerGrant<ExecutionBinding>;

export function errorCode(error: any, grant?: ControllerAccess) {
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

export function isOwnershipChange(code: string) {
  return (
    code === "browser_controller_owner_moved" || code === "browser_controller_fenced"
  );
}

export function retryableProfileRecovery(code?: string) {
  return /^browser_(?:control_(?:disconnected|unavailable|timeout)|worker_(?:not_ready|discovery_failed)|storage_already_attached|profile_upload_failed|(?:kubernetes|docker)_unavailable)$/.test(
    code ?? "",
  );
}

export function errorStatus(error: unknown, grant?: ControllerAccess) {
  const code = errorCode(error, grant);
  if (isOwnershipChange(code)) return 503;
  if (["browser_access_denied", "browser_execution_revoked"].includes(code)) return 403;
  return /_(capacity_exceeded|overloaded)$/.test(code) ? 503 : 502;
}

export function finalizationDetails(result: any) {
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

export function validConfirmedCommit(commit: any, incarnation: string) {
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

export function validWorkerProtocol(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^browser-sandbox\.worker\/v[1-9][0-9]{0,3}$/.test(value)
  );
}

export function validateControllerRecord(data: any) {
  const invalid = () => {
    throw Error("browser_execution_journal_corrupt");
  };
  if (!data || typeof data !== "object" || Array.isArray(data)) invalid();
  if (data.workerProtocol !== undefined && !validWorkerProtocol(data.workerProtocol))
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

/**
 * Single owner for durable execution record serialization and CAS persistence.
 * Reconciles uncertain writes via reread() and preserves unknown disk state on I/O failure.
 */
export function createBindingPersistence({
  getStore,
  grants,
  bindings,
  ownership,
}: {
  getStore(): ExecutionStateStore | undefined;
  grants: ReturnType<typeof createGrantRegistry<ExecutionBinding>>;
  bindings: Map<string, ExecutionBinding>;
  ownership?: ExecutionOwnership;
}) {
  return function persist(
    binding: ExecutionBinding,
    mode: "lifecycle" | "recovery-attempt" | "read-endpoint" = "lifecycle",
  ) {
    const store = getStore();
    if (!store) return Promise.resolve();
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
      let rawRecordData: Record<string, unknown> = data;
      if (mode === "recovery-attempt" && binding.revision) {
        const existing = await store.read(binding.executionId);
        if (!existing) throw Error("browser_execution_record_changed");
        rawRecordData = {
          ...existing.data,
          recoveryAttempts: data.recoveryAttempts,
        };
      }
      // Normalize to JSON-equivalent shape so object-preserving ExecutionStateStore adapters
      // match disk/Kubernetes stores during reread() reconciliation.
      const recordData: Record<string, unknown> = JSON.parse(
        JSON.stringify(rawRecordData),
      );
      const reread = async () => {
        const record = await store.read(binding.executionId).catch((error) => {
          if (error?.code === "ENOENT") return undefined;
          throw error;
        });
        if (!record) {
          if (binding.revision === 0) binding.pendingRecordData = undefined;
          return 0;
        }
        const storedData = JSON.parse(JSON.stringify(record.data));
        if (
          [recordData, binding.pendingRecordData].some(
            (candidate) =>
              candidate &&
              isDeepStrictEqual(storedData, JSON.parse(JSON.stringify(candidate))),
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
          ? await store.update(
              binding.executionId,
              binding.revision,
              recordData,
              mode === "read-endpoint" ? mode : undefined,
            )
          : await store.create(binding.executionId, recordData);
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
  };
}
