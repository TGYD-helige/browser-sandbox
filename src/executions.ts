import { createHash, randomBytes } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import { chmod, lstat, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import type WebSocket from "ws";
import { requestArchive } from "./archive-channel.js";
import { waitForControl } from "./automation-control.js";
import type { BrowserLaunchMode } from "./launch-mode.js";
import {
  BrowserCleanupUnconfirmed,
  VerifiedBrowserCheckpointFailure,
} from "./lifecycle-errors.js";
import {
  clearWindowState,
  createLocalProfiles,
  removeTree,
  validProfileId,
} from "./local-profiles.js";
import { normalizeAllowedDomains } from "./network-policy.js";
import { Observation } from "./observation.js";
import { validExecutorUid } from "./peer-identity.js";
import { createProfileWork } from "./profile-work.js";
import { createProfileArchive, type ProfileRestoreMode } from "./profiles.js";
import { BrowserSession } from "./session.js";
import { Takeover } from "./takeover.js";
import { BrowserViewport } from "./viewport.js";
import { logWorkerLifecycle } from "./worker-lifecycle.js";
import { WORKER_PROTOCOL, type WorkerStatus, workerIdle } from "./worker-protocol.js";
import { closeWithTeardown } from "./ws-upgrade.js";

interface BrowserHandle {
  endpoint: string;
  launchMode?: BrowserLaunchMode;
  displayReady?(): boolean;
  close(): Promise<void>;
  closed?: Promise<unknown>;
  launchTimings?: Record<string, number>;
}
export interface ExecutionPeer {
  client: WebSocket;
  upstream: WebSocket | null;
  inflight: Map<number, number>;
  starting?: Promise<BrowserHandle>;
  cleanup(): void;
}
export interface Execution {
  executionId: string;
  uid: number;
  root: string;
  profileDir: string;
  filesDir: string;
  debugPort: number;
  profileId?: string;
  allowedDomains: string[];
  storageRequired: boolean;
  capability: string;
  peers: Set<ExecutionPeer>;
  session: BrowserSession;
  lifetime: AbortController;
  fileTransfers: Set<Promise<void>>;
  revoked: boolean;
  finishRequested?: boolean;
  browserRequested?: boolean;
  authPending?: boolean;
  starting?: Promise<BrowserHandle>;
  activeBrowser?: BrowserHandle;
  closing?: Promise<void>;
  reusable?: Promise<void>;
  abort?: AbortController;
  idle?: ReturnType<typeof setTimeout>;
  idleAt?: number;
  journalDir?: string;
  profileLease?: Awaited<ReturnType<ReturnType<typeof createLocalProfiles>["acquire"]>>;
  profileUsed?: boolean;
  profileRestored?: boolean;
  finalizing?: boolean;
  finalized?: any;
  takeover?: Takeover;
  observation?: Observation;
  viewport?: BrowserViewport;
  viewportOwner?: string;
}

const preparationTiming = channel("browser-sandbox.preparation");

const MAX_REVOKED_EXECUTIONS = 65536;
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;
const fail = (code) => {
  throw Error(code);
};

export async function createExecutions({
  launch,
  dataRoot,
  maxBrowsers,
  getPort,
  profileStore = createLocalProfiles({ root: join(dataRoot, ".profiles") }),
  profileArchive = createProfileArchive(),
  startupTimeoutMs,
  maxSessionMs,
  workerExecutionId = undefined as string | undefined,
  launchMode = undefined as BrowserLaunchMode | undefined,
  onBrowserStarting = undefined as ((entry: Execution) => void) | undefined,
  controlPending = (_entry: Execution) => false,
}) {
  if (!Number.isSafeInteger(maxBrowsers) || maxBrowsers < 1)
    fail("browser_capacity_invalid");
  if (
    !Number.isSafeInteger(startupTimeoutMs) ||
    startupTimeoutMs < 1 ||
    startupTimeoutMs > 600_000
  )
    fail("browser_startup_timeout_invalid");
  // The fixed debug-port pool bounds live executions and their cleanup waiters.
  const profileWork = createProfileWork(maxBrowsers, 43000 - 42000);
  await mkdir(dataRoot, { recursive: true, mode: 0o755 });
  await chmod(dataRoot, 0o755);
  const executions = new Map<string, Execution>(),
    revoked = new Set(),
    reservedPorts = new Set(),
    reservedUids = new Set();
  const mutations = new Map<string, Promise<void>>();
  let closing = false;
  if (
    !Number.isSafeInteger(maxSessionMs) ||
    maxSessionMs < 1 ||
    maxSessionMs > 86_400_000
  )
    fail("browser_session_duration_invalid");
  async function register({
    executionId,
    executorUid = undefined,
    profileId = undefined,
    storage = undefined,
    allowedDomains = undefined,
  }) {
    const uid = executorUid ?? 20001;
    const domains = normalizeAllowedDomains(allowedDomains);
    if (
      (executorUid !== undefined || profileId !== undefined) &&
      !validExecutorUid(uid)
    )
      fail("browser_executor_identity_invalid");
    if (!uuid.test(executionId ?? "")) fail("browser_identity_invalid");
    if (profileId !== undefined && !validProfileId(profileId))
      fail("browser_profile_binding_invalid");
    if (storage !== undefined && (storage !== true || !profileId))
      fail("browser_profile_binding_invalid");
    if (revoked.has(executionId)) fail("browser_execution_revoked");
    let entry = executions.get(executionId);
    if (entry?.finishRequested) fail("browser_execution_revoked");
    if (!entry && revoked.size >= MAX_REVOKED_EXECUTIONS)
      fail("browser_execution_capacity_exceeded");
    if (entry && entry.profileId !== profileId) fail("browser_profile_binding_changed");
    if (entry && storage !== undefined && !entry.storageRequired)
      fail("browser_profile_binding_changed");
    if (entry && JSON.stringify(entry.allowedDomains) !== JSON.stringify(domains))
      fail("browser_domains_changed");
    if (entry && entry.uid !== uid) fail("browser_identity_mismatch");
    if (entry?.finalizing) fail("browser_profile_finalizing");
    if (entry?.revoked) {
      // Explicit registration can resume a failed quiesce only after retirement.
      // A finish or shutdown arriving during this wait remains authoritative.
      await entry.reusable;
      if (
        closing ||
        entry.finishRequested ||
        revoked.has(executionId) ||
        executions.get(executionId) !== entry
      )
        fail("browser_execution_revoked");
      if (entry.finalizing) fail("browser_profile_finalizing");
      entry.revoked = false;
      entry.lifetime = new AbortController();
    }
    if (!entry) {
      const root = join(dataRoot, executionId);
      if (
        await lstat(join(root, "owner.json")).catch((error) => {
          if (error.code === "ENOENT") return null;
          throw error;
        })
      )
        fail("browser_execution_recovery_required");
      // The kernel peer UID is the endpoint's authority, so two live executions must never share one.
      const exclusiveUid = executorUid !== undefined;
      if (
        exclusiveUid &&
        (reservedUids.has(uid) ||
          [...executions.values()].some((item) => item.uid === uid))
      )
        fail("browser_executor_uid_in_use");
      const occupiedPorts = new Set(reservedPorts);
      for (const execution of executions.values())
        occupiedPorts.add(execution.debugPort);
      let debugPort: number;
      for (let port = 42000; port < 43000; port++)
        if (!occupiedPorts.has(port)) {
          debugPort = port;
          break;
        }
      if (!debugPort) fail("browser_capacity_invalid");
      reservedPorts.add(debugPort);
      if (exclusiveUid) reservedUids.add(uid);
      try {
        await mkdir(root, { recursive: true, mode: 0o711 });
        const profileDir = join(root, "profile");
        await mkdir(join(root, "files"), { mode: 0o700 });
        await writeFile(
          join(root, "owner.json"),
          JSON.stringify({ uid, profileDir, debugPort }),
          { mode: 0o600 },
        );
        entry = {
          executionId,
          allowedDomains: domains,
          uid,
          root,
          profileDir,
          filesDir: join(root, "files"),
          debugPort,
          profileId,
          storageRequired: storage === true,
          capability: randomBytes(32).toString("hex"),
          peers: new Set(),
          session: new BrowserSession(() => {
            if (
              !entry.peers.size &&
              !controlPending(entry) &&
              (!entry.takeover || entry.takeover.state === "automation")
            ) {
              retire(entry);
              return true;
            }
            return false;
          }, maxSessionMs),
          lifetime: new AbortController(),
          fileTransfers: new Set(),
          revoked: false,
        };
        executions.set(executionId, entry);
      } finally {
        reservedPorts.delete(debugPort);
        reservedUids.delete(uid);
      }
    }
    return {
      protocol: "browser-sandbox.host/v1",
      executorUid: entry.uid,
      ...(entry.profileId ? { profileId: entry.profileId } : {}),
      ...(entry.storageRequired ? { storage: true } : {}),
      wsEndpoint: `ws://127.0.0.1:${getPort()}/execution/${entry.capability}`,
    };
  }
  // Invalidate by launch identity: late events from an old browser must never
  // clear a newer launch, and profile reuse must wait for verified shutdown.
  function retire(entry: Execution, starting = entry.starting, reason?: Error) {
    if (!starting || entry.starting !== starting) return entry.closing;
    clearTimeout(entry.idle);
    entry.idle = null;
    entry.session.ended();
    entry.starting = null;
    entry.activeBrowser = undefined;
    entry.takeover = null;
    entry.observation = null;
    entry.viewport = null;
    entry.viewportOwner = undefined;
    entry.abort?.abort(reason);
    // A cancelled successor has not replaced the previous failed checkpoint.
    const previousClosing = entry.closing;
    entry.closing = Promise.resolve(entry.reusable)
      .then(() =>
        starting.catch((error) => {
          if (
            error instanceof BrowserCleanupUnconfirmed ||
            error instanceof VerifiedBrowserCheckpointFailure
          )
            throw error;
          return null; // Ordinary launch rejection guarantees no surviving process.
        }),
      )
      .then((browser) => (browser ? browser.close() : previousClosing));
    entry.closing.catch(() => {});
    // Keep the original failed confirmation for quiesce/finish, independently
    // of the proof needed by a new launch or capacity reclamation.
    entry.reusable = entry.closing.catch((error) => {
      if (!(error instanceof VerifiedBrowserCheckpointFailure)) throw error;
      // An unclean Chrome exit may have left native Profile databases unflushed;
      // force a clean remote restore only when native shutdown was not confirmed.
      if (error.nativeFlushUnconfirmed && entry.profileId && entry.storageRequired)
        entry.profileRestored = false;
    });
    entry.reusable.catch(() => {});
    for (const pair of entry.peers) if (pair.starting === starting) pair.cleanup();
    return entry.closing;
  }
  function reclaimIdle(exclude: Execution = undefined) {
    // Count pending launches too. This also handles an active request already
    // queued when the last client of a slot-holding browser disconnects.
    const claimed = [...executions.values()].filter((entry) => entry.starting);
    let excess = claimed.length - maxBrowsers;
    const idle = claimed
      .filter(
        (entry) =>
          entry !== exclude &&
          !entry.peers.size &&
          !entry.session.retained &&
          !entry.revoked &&
          !controlPending(entry) &&
          (!entry.takeover || entry.takeover.state === "automation"),
      )
      .sort((a, b) => a.idleAt - b.idleAt);
    const released = [];
    for (const entry of idle) {
      if (excess-- <= 0) break;
      retire(entry);
      released.push(entry.reusable);
    }
    return Promise.all(released);
  }
  async function close(entry: Execution, removeProfile: boolean, signal?: AbortSignal) {
    entry.revoked = true;
    entry.lifetime?.abort();
    clearTimeout(entry.idle);
    retire(entry);
    for (const pair of entry.peers) pair.cleanup();
    await entry.closing;
    await Promise.allSettled(entry.fileTransfers);
    entry.lifetime?.abort();
    if (removeProfile) {
      if (entry.profileLease)
        await profileWork.cleanup(() => entry.profileLease.release(signal), signal);
      entry.profileLease = null;
      await removeTree(entry.root);
    }
  }
  function workerStatus(entry: Execution): WorkerStatus {
    const effectiveMode = entry.activeBrowser?.launchMode ?? launchMode;
    return {
      protocol: WORKER_PROTOCOL,
      session: entry.session.status(entry.peers.size),
      takeover: entry.takeover?.state ?? "automation",
      pendingAuth: entry.authPending ? 1 : 0,
      controlPending: controlPending(entry),
      ...(effectiveMode ? { launchMode: effectiveMode } : {}),
      ...(effectiveMode === "headed"
        ? { displayReady: entry.activeBrowser?.displayReady?.() === true }
        : {}),
    };
  }
  function takeoverFor(entry: Execution, endpoint: string) {
    return (entry.takeover ??= new Takeover(endpoint, async () => {
      const deadline = Date.now() + 10_000;
      while ([...entry.peers].some((peer: any) => peer.inflight.size)) {
        if (Date.now() > deadline) fail("browser_stop_uncertain");
        await delay(10);
      }
      for (const peer of entry.peers) peer.cleanup();
    }));
  }
  async function command(request, host = false, fromSocket = false, signal) {
    if (closing) fail("browser_stopping");
    // Grants travel only through the attached storage channel, so a stale host fails loudly instead of skipping its upload.
    if (request.archive !== undefined) fail("browser_profile_binding_invalid");
    if (signal?.aborted) fail("browser_request_cancelled");
    if (request.op === "worker_status") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry || entry.revoked) fail("browser_execution_revoked");
      return workerStatus(entry);
    }
    if (request.op === "session") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry || entry.revoked) fail("browser_execution_revoked");
      if (
        Object.hasOwn(request, "expectedStarting") &&
        entry.starting !== request.expectedStarting
      )
        fail("browser_session_lost");
      if (request.action === "stop") {
        if (entry.takeover && entry.takeover.state !== "automation")
          fail("browser_control_busy");
        retire(entry);
        const stopped = { ...entry.session.status(0), state: "stopped" };
        await entry.closing;
        if (entry.session.status(entry.peers.size).generation === stopped.generation)
          entry.session.ended("stopped");
        return stopped;
      } else {
        entry.session.control(request.action, request.durationMs);
        if (entry.session.retained) {
          clearTimeout(entry.idle);
          entry.idle = null;
        } else if (request.action === "release") disconnected(entry);
      }
      return entry.session.status(entry.peers.size);
    }
    if (request.op === "viewport") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry?.starting || entry.revoked) fail("browser_page_unavailable");
      const starting = entry.starting;
      const browser = await starting;
      signal?.throwIfAborted();
      if (entry.revoked || entry.starting !== starting) fail("browser_view_lost");
      if (
        typeof request.ownerId !== "string" ||
        !request.ownerId ||
        request.ownerId.length > 128
      )
        fail("browser_viewport_invalid");
      if (
        entry.viewport &&
        !entry.viewport.closed &&
        entry.viewportOwner !== request.ownerId
      )
        fail("browser_viewport_busy");
      const takeover = takeoverFor(entry, browser.endpoint);
      if (!entry.viewport || entry.viewport.closed) {
        if (entry.viewport) await entry.viewport.close();
        signal?.throwIfAborted();
        if (entry.revoked || entry.starting !== starting) fail("browser_view_lost");
        entry.viewport = new BrowserViewport(
          browser.endpoint,
          entry.abort.signal,
          takeover,
        );
        entry.viewportOwner = request.ownerId;
      }
      takeover.invalidateFrame();
      return entry.viewport.resize(
        request.targetId,
        request.width,
        request.height,
        AbortSignal.any([entry.abort.signal, ...(signal ? [signal] : [])]),
      );
    }
    if (request.op === "takeover_release") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry || entry.revoked) fail("browser_execution_revoked");
      if (entry.authPending) fail("browser_control_busy");
      const viewport = entry.viewport;
      if (viewport) {
        entry.takeover?.assertHostReleaseAllowed();
        await viewport.close(true);
        if (viewport !== entry.viewport || entry.revoked)
          fail("browser_execution_revoked");
        if (entry.authPending) fail("browser_control_busy");
      }
      entry.takeover?.releaseFromHost();
      disconnected(entry);
      return { state: "automation", revoked: true };
    }
    if (request.op === "takeover") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry?.starting || entry.revoked) fail("browser_page_unavailable");
      const starting = entry.starting;
      const browser = await starting;
      signal?.throwIfAborted();
      if (entry.revoked || entry.starting !== starting) fail("browser_view_lost");
      const { viewport } = entry;
      if (
        viewport?.closed &&
        [
          "acquire",
          "acquire_bound",
          "readback",
          "release",
          "completeRequest",
          "frame",
        ].includes(request.action?.op)
      ) {
        const cleanup = viewport.close();
        await (signal ? waitForControl(cleanup, signal) : cleanup);
        if (entry.revoked || entry.starting !== starting) fail("browser_view_lost");
      }
      const takeover = takeoverFor(entry, browser.endpoint);
      clearTimeout(entry.idle);
      entry.idle = null;
      try {
        return await takeover.command(request.action, signal);
      } finally {
        if (entry.takeover?.state === "automation") disconnected(entry);
      }
    }
    if (request.op === "storage_attach") {
      if (!host || !uuid.test(request.executionId ?? ""))
        fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (entry) {
        if (entry.uid !== request.executorUid) fail("browser_profile_binding_changed");
        if (request.existingOnly && !entry.profileId && !entry.storageRequired)
          return { status: "temporary" };
        if (!entry.storageRequired || entry.profileId !== request.profileId)
          fail("browser_profile_binding_changed");
      } else if (request.existingOnly) return { status: "absent" };
      else await register({ ...request, storage: true });
      return { attached: true };
    }
    if (request.op === "finalize") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry) return { status: "absent" };
      if (request.ifIdle) {
        const status = workerStatus(entry);
        if (status.session.generation !== request.expectedGeneration)
          fail("browser_session_lost");
        if (!workerIdle(status)) fail("browser_worker_not_idle");
      }
      // No await separates the idle recheck from close() revoking this execution.
      let result: any = { used: !!entry.browserRequested };
      if (
        entry.profileId &&
        entry.storageRequired &&
        (entry.profileUsed || entry.starting || entry.closing)
      ) {
        entry.finalizing = true;
        await close(entry, false);
        if (signal?.aborted) fail("browser_request_cancelled");
      }
      if (entry.profileId && entry.profileUsed && entry.storageRequired) {
        result = await command(
          { ...request, op: "profile_finalize" },
          host,
          fromSocket,
          signal,
        );
        const confirmation: any = await requestArchive(entry, "commit", signal, result);
        if (confirmation.confirmedSha !== result.archive.sha256)
          fail("browser_profile_save_unconfirmed");
        request = { ...request, confirmedSha: confirmation.confirmedSha };
      }
      await command({ ...request, op: "finish" }, host, fromSocket, signal);
      return { ...result, stopped: true };
    }
    if (request.op === "profile_finalize") {
      if (!host || !uuid.test(request.executionId ?? ""))
        fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry) return { status: "absent" };
      if (
        !entry.storageRequired ||
        (!entry.profileUsed && !entry.starting && !entry.closing)
      )
        return { used: false };
      entry.finalizing = true;
      await close(entry, false);
      if (signal?.aborted) fail("browser_request_cancelled");
      if (!entry.profileLease || !entry.profileUsed) return { used: false };
      if (!entry.finalized) {
        entry.finalized = await profileWork.run(
          async () =>
            profileArchive.save(
              entry,
              await requestArchive(entry, "save", signal),
              signal,
            ),
          signal,
        );
      }
      return entry.finalized;
    }
    if (request.op === "endpoint") {
      if (!host) fail("browser_host_authority_required");
      const entry = executions.get(request.executionId);
      if (!entry) return { wsEndpoint: null };
      if (entry.revoked) fail("browser_execution_revoked");
      if (entry.profileId !== request.profileId)
        fail("browser_profile_binding_changed");
      return {
        protocol: "browser-sandbox.host/v1",
        executorUid: entry.uid,
        ...(entry.profileId ? { profileId: entry.profileId } : {}),
        ...(entry.storageRequired ? { storage: true } : {}),
        wsEndpoint: `ws://127.0.0.1:${getPort()}/execution/${entry.capability}`,
      };
    }
    if (request.op === "register") {
      if (request.profileId !== undefined && !host)
        fail("browser_host_authority_required");
      // Without an execution UID the endpoint skips the kernel peer check and becomes a bearer URL.
      if (fromSocket && !validExecutorUid(request.executorUid))
        fail("browser_executor_identity_invalid");
      return register(request);
    }
    if (
      !uuid.test(request.executionId ?? "") ||
      !["finish", "quiesce"].includes(request.op)
    )
      fail("browser_request_invalid");
    const entry = executions.get(request.executionId);
    if (entry?.profileId && !host) fail("browser_host_authority_required");
    if (
      request.op === "finish" &&
      entry?.storageRequired &&
      (entry.starting || entry.closing) &&
      !entry.profileUsed
    ) {
      entry.finalizing = true;
      await close(entry, false, signal);
    }
    if (
      request.op === "finish" &&
      entry?.storageRequired &&
      entry.profileUsed &&
      (!entry.finalized ||
        typeof request.confirmedSha !== "string" ||
        request.confirmedSha !== entry.finalized.archive.sha256)
    )
      fail("browser_profile_save_unconfirmed");
    if (request.op === "quiesce" && entry?.finishRequested)
      fail("browser_execution_revoked");
    if (request.op === "quiesce" && entry?.finalizing)
      fail("browser_profile_finalizing");
    if (request.op === "finish") {
      if (revoked.size < MAX_REVOKED_EXECUTIONS) revoked.add(request.executionId);
      // At capacity, a failed cleanup still needs a permanent fence on its live entry.
      if (entry) entry.finishRequested = true;
    }
    if (entry) {
      await close(entry, request.op === "finish", signal);
      if (request.op === "finish") executions.delete(request.executionId);
      else {
        if (entry.finishRequested) fail("browser_execution_revoked");
        if (entry.finalizing) fail("browser_profile_finalizing");
        entry.starting = null;
        entry.revoked = false;
        entry.lifetime = new AbortController();
      }
    }
    return {
      stopped: true,
      ...(request.op === "finish" ? { credentialsScrubbed: !entry?.profileId } : {}),
    };
  }
  function ensureStarted(entry: Execution) {
    if (!entry.starting) {
      entry.session.starting();
      let hardExpiresAt: number;
      const managed = entry.executionId === workerExecutionId;
      const preparationStarted = performance.now();
      let launchStarted: number;
      let profileRestoreMode: ProfileRestoreMode | undefined;
      const phases = {
        profileAcquireMs: 0,
        profileRestoreMs: 0,
        browserLaunchMs: 0,
      };
      const abort = (entry.abort = new AbortController());
      let acquiredLease: Awaited<ReturnType<typeof profileStore.acquire>>;
      const starting = Promise.resolve(entry.reusable)
        .then(() => reclaimIdle(entry))
        .then(async () => {
          if (abort.signal.aborted) fail("browser_launch_cancelled");
          if (entry.profileId) {
            await profileWork.run(async () => {
              if (!entry.profileLease) {
                const start = performance.now();
                entry.profileLease = await profileStore.acquire(
                  entry.profileId,
                  entry.executionId,
                  entry.uid,
                  abort.signal,
                  { skipOwnTree: entry.storageRequired && !entry.profileRestored },
                );
                phases.profileAcquireMs = performance.now() - start;
                acquiredLease = entry.profileLease;
              }
              entry.profileDir = entry.profileLease.profileDir;
              entry.journalDir = entry.profileLease.journalDir;
              if (entry.storageRequired && !entry.profileRestored) {
                const start = performance.now();
                const archive = await requestArchive(entry, "load", abort.signal);
                const restored = await profileArchive.restore(
                  entry,
                  archive,
                  abort.signal,
                );
                phases.profileRestoreMs = performance.now() - start;
                entry.profileRestored = true;
                profileRestoreMode = restored?.mode;
                if (
                  restored?.mode === "migrated" ||
                  restored?.mode === "cookies_only_fallback" ||
                  (managed && restored?.mode === "full")
                ) {
                  const missingCookies =
                    restored.mode === "cookies_only_fallback" &&
                    !restored.cookiesExtracted;
                  logWorkerLifecycle(
                    "browser_profile_restored",
                    {
                      mode: restored.mode,
                      savedVersion: restored.savedVersion,
                      currentVersion: restored.currentVersion,
                      cookiesExtracted: restored.cookiesExtracted,
                      ...(missingCookies ? { warning: "cookies_missing" } : {}),
                    },
                    missingCookies,
                  );
                }
              }
              if (abort.signal.aborted || entry.revoked)
                fail("browser_launch_cancelled");
              await clearWindowState(entry.profileDir, abort.signal);
              await writeFile(
                join(entry.root, "owner.json"),
                JSON.stringify({
                  uid: entry.uid,
                  profileDir: entry.profileDir,
                  debugPort: entry.debugPort,
                }),
                { mode: 0o600 },
              );
            }, abort.signal);
          }
          if (abort.signal.aborted || entry.revoked) fail("browser_launch_cancelled");
          hardExpiresAt = Date.now() + maxSessionMs;
          launchStarted = performance.now();
          const browser = await launch({
            ...entry,
            signal: abort.signal,
            sessionBoundary: !!entry.profileId,
            isDiscarding: () => !!entry.finishRequested && !entry.profileId,
            fingerprint: String(
              parseInt(
                createHash("sha256")
                  .update(entry.profileId ?? entry.executionId)
                  .digest("hex")
                  .slice(0, 8),
                16,
              ),
            ),
          });
          phases.browserLaunchMs = performance.now() - launchStarted;
          return browser;
        })
        .then((browser) => {
          if (entry.profileId) entry.profileUsed = true;
          if (entry.starting === starting && !entry.revoked && !abort.signal.aborted) {
            entry.activeBrowser = browser;
            entry.session.ready(hardExpiresAt);
            if (managed)
              logWorkerLifecycle("browser_launch_succeeded", {
                launchMode: browser.launchMode ?? launchMode ?? "headless",
                displayReady: browser.displayReady?.() === true,
                ...(profileRestoreMode ? { profileRestoreMode } : {}),
                preparationMs: launchStarted - preparationStarted,
                ...phases,
                ...browser.launchTimings,
              });
            if (preparationTiming.hasSubscribers)
              preparationTiming.publish({
                executionId: entry.executionId,
                ...phases,
                ...(profileRestoreMode ? { profileRestoreMode } : {}),
              });
          }
          // Watch Browserless/Chrome even while no MCP client is attached.
          browser.closed?.then(() => retire(entry, starting)).catch(() => {});
          return browser;
        })
        .catch(async (error) => {
          if (managed && entry.starting === starting)
            logWorkerLifecycle(
              "browser_launch_failed",
              {
                phase: launchStarted === undefined ? "preparation" : "chrome",
                durationMs: performance.now() - (launchStarted ?? preparationStarted),
              },
              true,
            );
          if (
            acquiredLease &&
            !entry.finalizing &&
            !(error instanceof BrowserCleanupUnconfirmed) &&
            !(error instanceof VerifiedBrowserCheckpointFailure)
          ) {
            try {
              await profileWork.cleanup(() => acquiredLease.release());
              if (entry.profileLease === acquiredLease) {
                entry.profileLease = null;
                entry.profileUsed = false;
                entry.profileRestored = false;
              }
            } catch (cleanupError) {
              error = new BrowserCleanupUnconfirmed(cleanupError);
            }
          }
          if (entry.starting === starting) {
            abort.abort();
            entry.starting = null;
            entry.session.ended();
            if (
              error instanceof BrowserCleanupUnconfirmed ||
              error instanceof VerifiedBrowserCheckpointFailure
            ) {
              if (
                error instanceof VerifiedBrowserCheckpointFailure &&
                error.nativeFlushUnconfirmed &&
                entry.profileId &&
                entry.storageRequired
              )
                entry.profileRestored = false;
              // The initial handshake can fail before a browser handle/watch is
              // installed. Preserve its checkpoint failure just like retirement.
              entry.closing = Promise.reject(error);
              entry.closing.catch(() => {});
              entry.reusable = entry.closing.catch((error) => {
                if (!(error instanceof VerifiedBrowserCheckpointFailure)) throw error;
              });
              entry.reusable.catch(() => {});
            }
          }
          throw error;
        });
      entry.starting = starting;
      onBrowserStarting?.(entry);
      const startupTimer = setTimeout(() => {
        abort.abort();
        for (const peer of entry.peers)
          if (peer.starting === starting)
            closeWithTeardown(peer.client, 1011, "browser_profile_startup_timeout");
      }, startupTimeoutMs);
      starting.then(
        () => clearTimeout(startupTimer),
        () => clearTimeout(startupTimer),
      );
    }
    return entry.starting;
  }
  function disconnected(entry: Execution) {
    if (
      entry.peers.size ||
      entry.revoked ||
      !entry.starting ||
      entry.session.retained ||
      controlPending(entry) ||
      (entry.takeover && entry.takeover.state !== "automation")
    )
      return;
    entry.idleAt = Date.now();
    entry.idle ??= setTimeout(() => {
      entry.idle = null;
      if (
        !entry.peers.size &&
        !entry.revoked &&
        !entry.session.retained &&
        !controlPending(entry) &&
        (!entry.takeover || entry.takeover.state === "automation")
      )
        retire(entry);
    }, 1000);
    reclaimIdle().catch(() => {});
  }
  return {
    command,
    disconnected,
    ensureStarted,
    dispatch(request, signal, fromSocket = true) {
      const id = request.executionId;
      const work = (mutations.get(id) ?? Promise.resolve()).then(() =>
        command(request, true, fromSocket, signal),
      );
      const settled = work
        .catch(() => {})
        .finally(() => {
          if (mutations.get(id) === settled) mutations.delete(id);
        });
      mutations.set(id, settled);
      return work;
    },
    async drain() {
      await Promise.all(mutations.values());
    },
    retire,
    reclaimIdle,
    releaseViewport(entry: Execution, ownerId: string) {
      if (entry.viewportOwner !== ownerId) return;
      void entry.viewport?.close().catch(() => {});
      entry.viewportOwner = undefined;
    },
    async observe(entry: Execution, signal: AbortSignal) {
      if (entry.revoked || !entry.starting) return null;
      const starting = entry.starting;
      const browser = await starting;
      signal.throwIfAborted();
      if (entry.revoked || entry.starting !== starting)
        throw Error("browser_view_lost");
      return (entry.observation ??= new Observation(
        browser.endpoint,
        entry.abort.signal,
      ));
    },
    get: (id) => executions.get(id),
    resolve: (capability) =>
      [...executions.values()].find(
        (entry) => entry.capability === capability && !entry.revoked,
      ),
    get closing() {
      return closing;
    },
    beginShutdown() {
      closing = true;
    },
    async stop() {
      const cleanup = await Promise.allSettled(
        [...executions.values()].map(async (entry) => {
          try {
            if (
              entry.storageRequired &&
              (entry.profileUsed || entry.starting || entry.closing)
            ) {
              entry.finalizing = true;
              await close(entry, false);
              if (entry.profileUsed) fail("browser_profile_save_unconfirmed");
            }
            await close(entry, true);
          } catch (error) {
            await entry.profileLease?.abandon();
            throw error;
          }
        }),
      );
      const failures = cleanup.filter((result) => result.status === "rejected");
      if (failures.length)
        throw new AggregateError(
          failures.map((result) => result.reason),
          "browser_lifecycle_failed",
        );
    },
  };
}
