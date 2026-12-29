import { createHash } from "node:crypto";
import { performance } from "node:perf_hooks";
import { setTimeout as delay } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { mapBounded } from "./concurrency.js";
import { type ExecutionRecord, isExecutionRecord } from "./execution-journal.js";
import {
  createKubernetesClient,
  executionLeaseSelector,
  hasKubernetesOwner,
  type KubernetesAccess,
  KubernetesError,
  kubernetesOwnerReference,
  listKubernetesPages,
  readKubernetesOwner,
} from "./kubernetes-api.js";
import { validProfileId } from "./local-profiles.js";
import type { ExecutionOwner } from "./managed-backend.js";
import { createSerialWork } from "./serial-work.js";

const prefix = "browser-sandbox.io/";
// Kubernetes MicroTime requires six fractional digits.
const renewTime = () => new Date().toISOString().replace("Z", "000Z");
const validId = (id: string) =>
  /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(id);
const absent = (error: unknown) =>
  error instanceof KubernetesError && error.status === 404;
const conflict = (error: unknown) =>
  error instanceof KubernetesError && error.status === 409;
const uncertainMutation = (error: unknown) =>
  !(error instanceof KubernetesError) ||
  error.status >= 500 ||
  [408, 499].includes(error.status);

const validPeerOrigin = (value: string) => {
  try {
    const url = new URL(value);
    return url.protocol === "http:" && url.origin === value;
  } catch {
    return false;
  }
};

/** Kubernetes conditional writes own arbitration; cached observations only determine expiry. */
export async function createKubernetesOwnership(
  options: KubernetesAccess & {
    installation: string;
    ownerName: string;
    replica: string;
    peerOrigin: string;
    leaseMs?: number;
    maxFinished?: number;
    now?: () => number;
  },
) {
  const leaseMs = options.leaseMs ?? 15000;
  const maxFinished = options.maxFinished ?? 65536;
  if (!Number.isSafeInteger(maxFinished) || maxFinished < 1 || maxFinished > 65536)
    throw Error("browser_controller_configuration_invalid");
  const now = options.now ?? (() => performance.now());
  if (
    !options.installation ||
    !options.replica ||
    !Number.isSafeInteger(leaseMs) ||
    leaseMs < 3000 ||
    leaseMs > 60000
  )
    throw Error("browser_controller_configuration_invalid");
  if (!validPeerOrigin(options.peerOrigin))
    throw Error("browser_controller_configuration_invalid");
  const api = createKubernetesClient(options);
  const parent = await readKubernetesOwner(api, options, AbortSignal.timeout(15000));
  const leases = `/apis/coordination.k8s.io/v1/namespaces/${options.namespace}/leases`;
  const secrets = `/api/v1/namespaces/${options.namespace}/secrets`;
  const salt = createHash("sha256")
    .update(options.installation)
    .digest("hex")
    .slice(0, 12);
  const name = (id: string) => `bs-${salt}-e-${id}`;
  const profileName = (id: string) =>
    `bs-${salt}-p-${createHash("sha256").update(options.installation).update("\0").update(id).digest("hex").slice(0, 32)}`;
  const selector = executionLeaseSelector(options.installation);
  const markerName = `bs-${salt}-journal-import`;
  const markerProtocol = Buffer.from("browser-sandbox.journal-import/v1").toString(
    "base64",
  );
  const labels = {
    [prefix + "installation"]: options.installation,
    [prefix + "state"]: "execution",
  };
  const observed = new Map<
    string,
    { lease: any; changedAt: number; hashes: Set<string> }
  >();
  type LocalOwner = { epoch: number; uid: string; deadline: number; ready: boolean };
  const owned = new Map<string, LocalOwner>();
  const legacyCapabilities = new Map<string, string>();
  let listing: Set<string> | undefined;
  // A watch gap can hide DELETED events; the next reconciliation relists.
  let gap = true;
  const isFinished = (lease: any) =>
    lease.metadata.annotations[prefix + "phase"] === "finished";
  const ownerOf = (lease: any): ExecutionOwner => ({
    replica: lease.spec.holderIdentity,
    origin: lease.metadata.annotations[prefix + "peer"],
    epoch: Number(lease.metadata.annotations[prefix + "epoch"]),
    uid: lease.metadata.uid,
    finished: isFinished(lease),
  });
  const clearLegacy = (id: string) => {
    for (const hash of observed.get(id)?.hashes ?? []) legacyCapabilities.delete(hash);
  };
  const life = new AbortController();
  let watching: Promise<void>;
  let leaseVersion = "";
  let expired = false;
  let lost: (id: string) => void = () => {};
  const signal = (caller?: AbortSignal) =>
    AbortSignal.any([
      life.signal,
      AbortSignal.timeout(15000),
      ...(caller ? [caller] : []),
    ]);
  const verify = (object: any, expectedName: string, state = "execution") => {
    const expected =
      object?.kind === "Secret" && state === "execution"
        ? kubernetesOwnerReference(
            "Lease",
            expectedName,
            object.metadata?.ownerReferences?.[0]?.uid,
          )
        : parent;
    if (
      object?.metadata?.name !== expectedName ||
      object.metadata.labels?.[prefix + "installation"] !== options.installation ||
      object.metadata.labels?.[prefix + "state"] !== state ||
      typeof object.metadata.resourceVersion !== "string" ||
      typeof object.metadata.uid !== "string" ||
      !object.metadata.uid ||
      !hasKubernetesOwner(object, expected)
    )
      throw Error("browser_controller_state_corrupt");
  };
  const forget = (id: string, local = owned.get(id)) => {
    if (owned.get(id) === local && owned.delete(id)) lost(id);
  };
  const evict = (id: string, uid?: string) => {
    if (uid && observed.has(id) && observed.get(id).lease.metadata.uid !== uid) return;
    listing?.add(id);
    clearLegacy(id);
    observed.delete(id);
    forget(id);
  };
  const expiry = setInterval(() => {
    for (const [id, local] of owned) if (now() >= local.deadline) forget(id);
  }, 100);
  expiry.unref();
  const observe = (lease: any) => {
    const id = lease.metadata?.labels?.[prefix + "execution"];
    if (!validId(id)) throw Error("browser_controller_state_corrupt");
    verify(lease, name(id));
    const epoch = Number(lease.metadata.annotations?.[prefix + "epoch"]);
    if (!Number.isSafeInteger(epoch) || epoch < 1)
      throw Error("browser_controller_state_corrupt");
    const previous = observed.get(id);
    if (
      !validPeerOrigin(lease.metadata.annotations?.[prefix + "peer"]) ||
      !Number.isSafeInteger(lease.spec?.leaseDurationSeconds) ||
      lease.spec.leaseDurationSeconds < 1
    )
      throw Error("browser_controller_state_corrupt");
    if (previous?.lease.metadata.uid === lease.metadata.uid) {
      const prevEpoch = ownerOf(previous.lease).epoch;
      if (epoch < prevEpoch) return ownerOf(previous.lease);
      if (epoch === prevEpoch) {
        if (isFinished(previous.lease) && !isFinished(lease))
          return ownerOf(previous.lease);
        const prevRv = previous.lease.metadata.resourceVersion;
        const nextRv = lease.metadata.resourceVersion;
        if (
          typeof prevRv === "string" &&
          typeof nextRv === "string" &&
          /^\d+$/.test(prevRv) &&
          /^\d+$/.test(nextRv) &&
          BigInt(nextRv) <= BigInt(prevRv)
        )
          return ownerOf(previous.lease);
      }
    }
    if (previous?.lease.metadata.resourceVersion === lease.metadata.resourceVersion)
      return ownerOf(previous.lease);
    const legacy = lease.metadata.annotations[prefix + "legacy-capabilities"];
    let hashes: unknown = [];
    try {
      if (legacy !== undefined) hashes = JSON.parse(legacy);
    } catch {
      throw Error("browser_controller_state_corrupt");
    }
    if (
      !Array.isArray(hashes) ||
      hashes.length > 2000 ||
      hashes.some(
        (hash) =>
          typeof hash !== "string" ||
          !/^[a-f0-9]{64}$/.test(hash) ||
          (legacyCapabilities.has(hash) && legacyCapabilities.get(hash) !== id),
      )
    )
      throw Error("browser_controller_state_corrupt");
    const next = new Set<string>(hashes);
    if (legacyCapabilities.size - (previous?.hashes.size ?? 0) + next.size > 200000)
      throw Error("browser_execution_capacity_exceeded");
    clearLegacy(id);
    for (const hash of next) legacyCapabilities.set(hash, id);
    listing?.add(id);
    observed.set(id, { lease, changedAt: now(), hashes: next });
    if (
      owned.has(id) &&
      (lease.spec.holderIdentity !== options.replica ||
        owned.get(id).epoch !== epoch ||
        owned.get(id).uid !== lease.metadata.uid)
    )
      forget(id);
    return ownerOf(lease);
  };
  const get = (path: string, caller?: AbortSignal) =>
    api(path, "GET", undefined, signal(caller)).catch((error) => {
      caller?.throwIfAborted();
      if (!absent(error)) throw error;
    });
  type LeaseFence = Pick<LocalOwner, "uid" | "epoch">;
  const readMatchingLease = async (
    id: string,
    fence: LeaseFence,
    caller?: AbortSignal,
  ) => {
    const remaining = await get(`${leases}/${name(id)}`, caller);
    const owner = remaining && observe(remaining);
    if (!owner) evict(id, fence.uid);
    if (
      owner?.uid === fence.uid &&
      owner.epoch === fence.epoch &&
      owner.replica === options.replica
    )
      return remaining;
  };
  const rethrowOwnedMutationError =
    (id: string, fence: LeaseFence, caller?: AbortSignal) => async (error: unknown) => {
      if (
        (conflict(error) || absent(error)) &&
        !(await readMatchingLease(id, fence, caller))
      )
        throw Error("browser_controller_fenced", { cause: error });
      throw error;
    };
  const readOwnedLease = async (
    id: string,
    local = owned.get(id),
    caller?: AbortSignal,
  ) => {
    const lease =
      local &&
      owned.get(id) === local &&
      now() < local.deadline &&
      (await get(`${leases}/${name(id)}`, caller));
    if (
      !lease ||
      lease.spec?.holderIdentity !== options.replica ||
      lease.metadata?.uid !== local.uid ||
      Number(lease.metadata?.annotations?.[prefix + "epoch"]) !== local.epoch ||
      owned.get(id) !== local ||
      now() >= local.deadline
    ) {
      forget(id, local);
      throw Error("browser_controller_fenced");
    }
    observe(lease);
    return lease;
  };
  const decode = (secret: any, id: string): ExecutionRecord | undefined => {
    verify(secret, name(id));
    let body: any;
    try {
      body = JSON.parse(Buffer.from(secret.data?.record ?? "", "base64").toString());
    } catch {
      throw Error("browser_controller_state_corrupt");
    }
    if (
      body?.protocol !== "browser-sandbox.shared-execution/v1" ||
      body.executionId !== id ||
      (body.record !== undefined && !isExecutionRecord(body.record, id))
    )
      throw Error("browser_controller_state_corrupt");
    return body.record;
  };
  const encode = (id: string, record?: ExecutionRecord) => {
    const json = JSON.stringify({
      protocol: "browser-sandbox.shared-execution/v1",
      executionId: id,
      record,
    });
    if (Buffer.byteLength(json) > 65536)
      throw Error("browser_execution_record_too_large");
    return { record: Buffer.from(json).toString("base64") };
  };
  const save = (
    kind: "Secret" | "Lease",
    metadata: any,
    fields: object,
    owner = parent,
    caller?: AbortSignal,
  ) => {
    const collection = kind === "Secret" ? secrets : leases;
    return api(
      metadata.resourceVersion ? `${collection}/${metadata.name}` : collection,
      metadata.resourceVersion ? "PUT" : "POST",
      {
        apiVersion: kind === "Secret" ? "v1" : "coordination.k8s.io/v1",
        kind,
        ...(kind === "Secret" ? { type: "Opaque" } : {}),
        ...fields,
        metadata: { ...metadata, ownerReferences: [owner] },
      },
      signal(caller),
    );
  };
  const saveRecord = (
    id: string,
    previous: any,
    record: ExecutionRecord | undefined,
    fence: Pick<ExecutionOwner, "uid" | "epoch">,
  ) =>
    save(
      "Secret",
      {
        ...previous?.metadata,
        name: name(id),
        labels,
        annotations: {
          ...previous?.metadata.annotations,
          [prefix + "epoch"]: String(fence.epoch),
        },
      },
      { data: encode(id, record) },
      kubernetesOwnerReference("Lease", name(id), fence.uid),
    );
  const saveLease = async (
    previous: any,
    annotations: Record<string, string>,
    spec: object,
    caller?: AbortSignal,
  ) => {
    const updated = await save(
      "Lease",
      {
        ...previous.metadata,
        annotations: { ...previous.metadata.annotations, ...annotations },
      },
      { spec: { ...previous.spec, ...spec } },
      parent,
      caller,
    );
    if (updated.metadata.labels[prefix + "state"] === "execution") observe(updated);
    return updated;
  };
  const readSecret = async (id: string) => {
    const secret = await get(`${secrets}/${name(id)}`);
    return { secret, record: secret && decode(secret, id) };
  };
  const deleteVersion = (
    path: string,
    { uid, resourceVersion }: { uid: string; resourceVersion: string },
  ) => api(path, "DELETE", { preconditions: { uid, resourceVersion } }, signal());
  const deleteExecutionLease = async (
    id: string,
    metadata: { uid: string; resourceVersion: string },
  ) => {
    const path = `${leases}/${name(id)}`;
    try {
      await deleteVersion(path, metadata);
    } catch (error) {
      if (!absent(error)) {
        if (!uncertainMutation(error)) throw error;
        const remaining = await get(path);
        if (remaining) {
          verify(remaining, name(id));
          if (remaining.metadata.uid === metadata.uid) throw error;
        }
      }
    }
    evict(id, metadata.uid);
  };
  const secretOwnedBy = (secret: any, uid: string) =>
    secret?.metadata.ownerReferences[0].uid === uid;
  const handoff = async (id: string) => {
    for (let attempt = 0; attempt < 16; attempt++) {
      const { secret, record } = await readSecret(id);
      const fence = await assertOwned(id);
      try {
        if (secret && !secretOwnedBy(secret, fence.uid)) {
          await deleteVersion(`${secrets}/${name(id)}`, secret.metadata);
          continue;
        }
        // Epoch metadata makes takeover a real mutation; Kubernetes can elide no-op PUTs.
        await saveRecord(id, secret, record, fence);
        const profileId = record?.data.profileId;
        if (profileId !== undefined) await profile(id, profileId, "fence");
        return;
      } catch (error) {
        if (!conflict(error) && !absent(error)) throw error;
      }
    }
    throw Error("browser_controller_owner_moved");
  };
  const resolveOnce = async (
    id: string,
    create = false,
    callerSignal?: AbortSignal,
  ): Promise<ExecutionOwner | undefined> => {
    callerSignal?.throwIfAborted();
    if (!validId(id)) throw Error("browser_execution_id_invalid");
    let lease =
      observed.get(id)?.lease ?? (await get(`${leases}/${name(id)}`, callerSignal));
    if (
      lease &&
      now() - (observed.get(id)?.changedAt ?? now()) >=
        lease.spec.leaseDurationSeconds * 1000
    ) {
      const staleUid = lease.metadata.uid;
      lease = await get(`${leases}/${name(id)}`, callerSignal);
      if (!lease) evict(id, staleUid);
    }
    let current = lease && observe(lease);
    if (!lease && !create) return;
    const observation = observed.get(id);
    const expired =
      lease &&
      (!current?.replica ||
        now() - observation.changedAt >= lease.spec.leaseDurationSeconds * 1000);
    if (!lease || expired) {
      callerSignal?.throwIfAborted();
      const created = !lease;
      const uid = lease?.metadata.uid;
      const epoch = Number(lease?.metadata.annotations[prefix + "epoch"] ?? 0) + 1;
      const started = now();
      const claim = {
        holderIdentity: options.replica,
        leaseDurationSeconds: Math.ceil(leaseMs / 1000),
        renewTime: renewTime(),
      };
      let acquired = true;
      try {
        lease = await saveLease(
          lease ?? {
            metadata: {
              name: name(id),
              labels: { ...labels, [prefix + "execution"]: id },
            },
          },
          {
            [prefix + "epoch"]: String(epoch),
            [prefix + "peer"]: options.peerOrigin,
            [prefix + "phase"]: "active",
          },
          claim,
        );
      } catch (error) {
        const contended = conflict(error) || absent(error);
        if (!contended && !uncertainMutation(error)) throw error;
        lease = await get(`${leases}/${name(id)}`);
        if (
          !contended &&
          (!lease ||
            (uid && lease.metadata.uid !== uid) ||
            lease.metadata.annotations?.[prefix + "epoch"] !== String(epoch) ||
            lease.metadata.annotations?.[prefix + "peer"] !== options.peerOrigin ||
            lease.spec?.holderIdentity !== claim.holderIdentity ||
            lease.spec?.renewTime !== claim.renewTime)
        )
          throw error;
        if (!lease) {
          if (uid) evict(id, uid);
          if (!create) return;
          throw Error("browser_controller_owner_moved");
        }
        current = observe(lease);
        acquired = !contended;
      }
      if (acquired) {
        owned.set(id, {
          epoch,
          uid: lease.metadata.uid,
          deadline: started + leaseMs,
          ready: false,
        });
        current = { ...ownerOf(lease), created };
      }
    }
    if (current?.replica === options.replica) {
      const local = owned.get(id);
      if (!local) throw Error("browser_controller_fenced");
      if (!local.ready) {
        try {
          await handoff(id);
          await assertOwned(id);
        } catch (error) {
          // This newly created Lease has never admitted a registration or worker.
          if (current.created) {
            try {
              await deleteExecutionLease(id, lease.metadata);
            } catch (cleanup) {
              const failures = [error, cleanup];
              if (conflict(cleanup)) {
                // A newer owner can claim the Lease before the conditional delete.
                let moved = false;
                try {
                  moved = !(await readMatchingLease(id, local));
                } catch (verification) {
                  failures.push(verification);
                }
                if (moved) throw error;
              }
              throw Error("browser_registration_cleanup_unconfirmed", {
                cause: new AggregateError(failures),
              });
            }
          }
          throw error;
        }
        local.ready = true;
      }
    }
    return current;
  };
  const serialize = createSerialWork();
  const resolve = (id: string, create = false, signal?: AbortSignal) =>
    serialize(id, () => resolveOnce(id, create, signal));
  const readOwnedRecord = async (id: string, local = owned.get(id)) => {
    if (!local || owned.get(id) !== local) throw Error("browser_controller_fenced");
    const { secret, record } = await readSecret(id);
    const lease = await readOwnedLease(id, local);
    if (owned.get(id) !== local || !secretOwnedBy(secret, lease.metadata.uid)) {
      forget(id, local);
      throw Error("browser_controller_fenced");
    }
    return { lease, secret, record, local };
  };
  const renewedLease = (previous: any, current: any) =>
    current.metadata.resourceVersion !== previous.metadata.resourceVersion &&
    current.spec.renewTime !== previous.spec.renewTime &&
    isDeepStrictEqual(current.metadata.annotations, previous.metadata.annotations) &&
    isDeepStrictEqual(current.spec, {
      ...previous.spec,
      renewTime: current.spec.renewTime,
    });
  const mutateExecutionLease = async <T>(
    record: ExecutionRecord,
    local: LocalOwner,
    lease: any,
    mutate: (lease: any) => Promise<T>,
  ): Promise<T> => {
    const id = record.executionId;
    for (let attempt = 0; ; attempt++) {
      try {
        return await mutate(lease);
      } catch (error) {
        if (!conflict(error)) return rethrowOwnedMutationError(id, local)(error);
        const current = await readMatchingLease(id, local);
        if (!current) throw Error("browser_controller_fenced", { cause: error });
        if (!renewedLease(lease, current)) throw error;
        // A renewal can change the CAS version while leaving the recorded operation intact.
        if (attempt === 1)
          throw Error("browser_controller_owner_moved", { cause: error });
        const fresh = await readOwnedRecord(id, local);
        if (
          fresh.record?.revision !== record.revision ||
          !renewedLease(lease, fresh.lease)
        )
          throw error;
        lease = fresh.lease;
      }
    }
  };
  const assertOwned = async (id: string, removingWorkerId?: string) => {
    const { lease, record } = removingWorkerId
      ? await readOwnedRecord(id)
      : { lease: await readOwnedLease(id), record: undefined };
    // A Pod DELETE cannot check a Lease and Pod revision atomically. Only allow
    // deletion once the worker is no longer eligible for active recovery.
    if (
      removingWorkerId &&
      record?.data.workerId === removingWorkerId &&
      ![
        "finalizing",
        "cleanup-pending",
        "recovery-required",
        "recovery-blocked",
        "finished",
      ].some((phase) => record.data.phase === phase)
    )
      throw Error("browser_worker_still_active");
    return { ...ownerOf(lease), name: lease.metadata.name };
  };
  const write = async (
    id: string,
    revision: number,
    data: Record<string, unknown>,
    purpose?: "read-endpoint",
  ) => {
    const { lease, secret, record: previous, local } = await readOwnedRecord(id);
    if ((previous?.revision ?? 0) !== revision)
      throw Error(
        revision ? "browser_execution_record_changed" : "browser_execution_revoked",
      );
    const fence = ownerOf(lease);
    // Returning an existing endpoint cannot acknowledge a new local attachment.
    if (
      purpose === "read-endpoint" &&
      previous &&
      secret.metadata.annotations?.[prefix + "epoch"] === String(fence.epoch) &&
      isDeepStrictEqual(previous.data, JSON.parse(JSON.stringify(data)))
    )
      return previous;
    const record = { executionId: id, revision: revision + 1, data };
    try {
      await saveRecord(id, secret, record, fence);
    } catch (error) {
      if (conflict(error)) {
        forget(id, local);
        throw Error("browser_controller_fenced");
      }
      throw error;
    }
    return record;
  };
  const profile = async (
    id: string,
    profileId: unknown,
    action: "acquire" | "release" | "fence",
    local = owned.get(id),
  ) => {
    if (!validProfileId(profileId)) throw Error("browser_profile_id_invalid");
    const key = profileName(profileId),
      path = `${leases}/${key}`;
    for (let attempt = 0; attempt < (action === "fence" ? 16 : 1); attempt++) {
      if (!local || owned.get(id) !== local) throw Error("browser_controller_fenced");
      const previous = await get(path);
      const { lease, record } = await readOwnedRecord(id, local);
      if (!record || record.data.profileId !== profileId)
        throw Error("browser_profile_binding_invalid");
      const finished = record.data.phase === "finished";
      if (action !== "fence" && (action === "release" ? !finished : finished))
        throw Error("browser_execution_revoked");
      if (previous) {
        verify(previous, key, "profile");
        if (previous.spec?.holderIdentity && previous.spec.holderIdentity !== id) {
          if (
            action === "release" ||
            (action === "fence" && (finished || record.data.profileAcquired === false))
          )
            return;
          throw Error("browser_profile_busy");
        }
      }
      const holder =
        action === "fence"
          ? (previous?.spec?.holderIdentity ?? "")
          : action === "release"
            ? ""
            : id;
      // Keep a free tombstone: an old absent-resource POST must not resurrect ownership.
      if (
        action !== "fence" &&
        previous &&
        previous.spec.holderIdentity === holder &&
        previous.metadata.annotations?.[prefix + "execution-uid"] === lease.metadata.uid
      )
        return;
      try {
        await saveLease(
          previous ?? {
            metadata: {
              name: key,
              labels: { ...labels, [prefix + "state"]: "profile" },
            },
          },
          {
            [prefix + "execution-uid"]: lease.metadata.uid,
            [prefix + "epoch"]: String(ownerOf(lease).epoch),
          },
          { holderIdentity: holder },
        );
        return;
      } catch (error) {
        if (!conflict(error)) throw error;
        if (action !== "fence") {
          if (!(await readMatchingLease(id, local)))
            throw Error("browser_controller_fenced", { cause: error });
          throw Error("browser_profile_busy");
        }
      }
    }
    throw Error("browser_controller_owner_moved");
  };
  const serializeProfile = createSerialWork();
  const indexLegacy = async (record: ExecutionRecord) => {
    const id = record.executionId;
    const local = owned.get(id);
    const lease = await readOwnedLease(id, local);
    const grants = Array.isArray(record.data.grants) ? record.data.grants : [];
    const hashes = grants.map((grant: any) => {
      if (!/^[a-f0-9]{64}$/.test(grant.token))
        throw Error("browser_controller_state_corrupt");
      return createHash("sha256").update(grant.token).digest("hex");
    });
    await mutateExecutionLease(record, local, lease, (current) =>
      saveLease(
        current,
        { [prefix + "legacy-capabilities"]: JSON.stringify(hashes) },
        {},
      ),
    );
  };
  const complete = async (id: string) => {
    const { lease, record, local } = await readOwnedRecord(id);
    if (record?.data.phase !== "finished")
      throw Error("browser_execution_record_changed");
    if (record.data.profileId)
      await profile(id, String(record.data.profileId), "release", local);
    return mutateExecutionLease(record, local, lease, async (current) => {
      if (record.data.registrationAborted === true) {
        await deleteExecutionLease(id, current.metadata);
        return false;
      }
      await saveLease(
        current,
        {
          [prefix + "phase"]: "finished",
          // Finished executions keep their fence, not routes; retained hashes would exhaust the index.
          [prefix + "legacy-capabilities"]: "[]",
          [prefix + "finished-at"]:
            current.metadata.annotations[prefix + "finished-at"] ?? String(Date.now()),
        },
        { holderIdentity: "" },
      );
      return true;
    });
  };
  const discardRegistration = async (
    id: string,
    owner: ExecutionOwner,
    incarnation?: string,
  ) => {
    const checkOwner = (lease: any) => {
      if (lease.metadata.uid !== owner.uid || ownerOf(lease).epoch !== owner.epoch)
        throw Error("browser_controller_fenced");
    };
    const aborted = (record?: ExecutionRecord) =>
      record?.data.registrationAborted === true &&
      record.data.incarnation === incarnation;
    for (let attempt = 0; attempt < 16; attempt++) {
      const { lease, secret, record } = await readOwnedRecord(id);
      checkOwner(lease);
      if (aborted(record)) return void (await complete(id));
      if (
        record &&
        (!incarnation ||
          record.data.incarnation !== incarnation ||
          record.data.phase !== "registered" ||
          record.data.workerId !== undefined)
      )
        throw Error("browser_execution_record_changed");
      try {
        // Fence delayed registration writes before releasing the Profile or deleting its Lease.
        await saveRecord(
          id,
          secret,
          {
            executionId: id,
            revision: (record?.revision ?? 0) + 1,
            data: {
              phase: "finished",
              registrationAborted: true,
              incarnation,
              profileId: record?.data.profileId,
              storageMode: record?.data.storageMode,
            },
          },
          owner,
        );
      } catch (error) {
        if (conflict(error)) continue;
        const current = await readOwnedRecord(id);
        checkOwner(current.lease);
        if (!aborted(current.record)) throw error;
      }
      await complete(id);
      return;
    }
    throw Error("browser_controller_owner_moved");
  };
  const compact = async () => {
    const finished = [...observed.entries()]
      .filter(([, entry]) => isFinished(entry.lease))
      .sort(
        (a, b) =>
          Number(a[1].lease.metadata.annotations[prefix + "finished-at"]) -
          Number(b[1].lease.metadata.annotations[prefix + "finished-at"]),
      );
    for (const [id, { lease }] of finished.slice(0, -maxFinished)) {
      if (lease.spec.holderIdentity) continue;
      try {
        // Recovery must change this Lease before changing its record.
        await deleteVersion(`${leases}/${name(id)}`, lease.metadata);
        evict(id, lease.metadata.uid);
      } catch (error) {
        if (absent(error)) evict(id, lease.metadata.uid);
      }
    }
  };

  const active = () =>
    [...observed].filter(([, entry]) => !isFinished(entry.lease)).map(([id]) => id);
  let renewing: Promise<void>;
  const renewLease = async (
    id: string,
    local: LocalOwner,
    renewSignal?: AbortSignal,
  ) => {
    if (owned.get(id) !== local) throw Error("browser_controller_fenced");
    const cached = observed.get(id)?.lease;
    if (
      cached?.spec.holderIdentity === options.replica &&
      cached.metadata.uid === local.uid &&
      ownerOf(cached).epoch === local.epoch
    )
      try {
        return await saveLease(cached, {}, { renewTime: renewTime() }, renewSignal);
      } catch (error) {
        if (!conflict(error)) throw error;
      }
    // A stale cache costs one read; a real takeover still fails the conditional write.
    return saveLease(
      await readOwnedLease(id, local, renewSignal),
      {},
      { renewTime: renewTime() },
      renewSignal,
    );
  };
  const renew = () =>
    (renewing ??= (async () => {
      const entries = [...owned];
      const renewTimeoutMs = Math.max(1000, Math.floor(leaseMs / 3));
      await mapBounded(entries, 32, async ([id, local]) => {
        try {
          if (!local.ready) return;
          const started = now();
          await renewLease(id, local, AbortSignal.timeout(renewTimeoutMs));
          if (owned.get(id) === local) local.deadline = started + leaseMs;
        } catch (error) {
          if (
            now() >= local.deadline ||
            (error as Error).message === "browser_controller_fenced"
          )
            forget(id, local);
        }
      });
    })().finally(() => {
      renewing = undefined;
    }));
  const renewal = setInterval(() => {
    void renew().catch(() => {});
  }, leaseMs / 3);
  renewal.unref();
  return {
    lookup(id: string): ExecutionOwner | undefined {
      const lease = observed.get(id)?.lease;
      return lease && ownerOf(lease);
    },
    active,
    needsRelist: () => gap,
    leaseMetadata: (id: string) => observed.get(id)?.lease.metadata,
    resolve,
    assertOwned,
    rethrowOwnedMutationError,
    discardRegistration,
    complete,
    compact,
    findCapability(token: string) {
      if (!/^[a-f0-9]{64}$/.test(token)) return undefined;
      return legacyCapabilities.get(createHash("sha256").update(token).digest("hex"));
    },
    indexLegacy,
    async migrationComplete() {
      const marker = await get(`${secrets}/${markerName}`);
      if (!marker) return false;
      verify(marker, markerName, "migration");
      if (marker.data?.protocol !== markerProtocol)
        throw Error("browser_controller_state_corrupt");
      return true;
    },
    async finishMigration() {
      try {
        await save(
          "Secret",
          {
            name: markerName,
            labels: { ...labels, [prefix + "state"]: "migration" },
          },
          { data: { protocol: markerProtocol } },
        );
      } catch (error) {
        if (!conflict(error)) throw error;
      }
    },
    async importRecord(record: ExecutionRecord) {
      const id = record.executionId;
      const { lease, secret, record: previous } = await readOwnedRecord(id);
      if (previous) throw Error("browser_execution_migration_conflict");
      await saveRecord(id, secret, record, ownerOf(lease));
    },
    epoch: (id: string) => owned.get(id)?.epoch,
    owns: (id: string) =>
      Boolean(owned.get(id)?.ready && now() < owned.get(id).deadline),
    onLost(callback: (id: string) => void) {
      lost = callback;
    },
    async acquireProfile(id: string, profileId: string) {
      const local = owned.get(id);
      if (!local) throw Error("browser_controller_fenced");
      return serializeProfile(profileId, () =>
        profile(id, profileId, "acquire", local),
      );
    },
    withUnleasedProfile<T>(
      profileId: string,
      work: () => Promise<T>,
      caller?: AbortSignal,
    ) {
      return serializeProfile(profileId, async () => {
        if (!validProfileId(profileId)) throw Error("browser_profile_id_invalid");
        const key = profileName(profileId);
        const lease = await get(`${leases}/${key}`, caller);
        if (lease) {
          verify(lease, key, "profile");
          const holder = lease.spec?.holderIdentity;
          if (typeof holder !== "string" || (holder && !validId(holder)))
            throw Error("browser_controller_state_corrupt");
          if (holder) return;
        }
        return work();
      });
    },
    releaseProfile: (id: string, profileId: string) =>
      profile(id, profileId, "release"),
    journal: {
      async read(id: string) {
        const lease = await get(`${leases}/${name(id)}`);
        if (!lease) return undefined;
        verify(lease, name(id));
        const { secret, record } = await readSecret(id);
        return secretOwnedBy(secret, lease.metadata.uid) ? record : undefined;
      },
      create: (id: string, data: Record<string, unknown>) => write(id, 0, data),
      update: write,
    },
    async refresh() {
      const missing = new Set(observed.keys());
      listing = new Set<string>();
      gap = false;
      try {
        const version = leaseVersion;
        let listedVersion = version;
        for await (const page of listKubernetesPages(
          api,
          leases,
          selector,
          AbortSignal.any([life.signal, AbortSignal.timeout(30000)]),
          131072,
          "browser_execution_capacity_exceeded",
        )) {
          for (const lease of page.items) {
            const id = lease.metadata?.labels?.[prefix + "execution"];
            missing.delete(id);
            if (!listing.has(id)) observe(lease);
          }
          listedVersion = page.metadata?.resourceVersion ?? listedVersion;
        }
        for (const id of missing) if (!listing.has(id)) evict(id);
        // After expiry the watched version is unusable; take the listed snapshot instead.
        if (leaseVersion === version || expired) leaseVersion = listedVersion;
        expired = false;
      } catch (error) {
        gap = true;
        throw error;
      } finally {
        listing = undefined;
      }
      await compact();
      return active();
    },
    renew,
    watch() {
      return (watching ??= (async () => {
        while (!life.signal.aborted) {
          try {
            // After expiry the relist supplies the new version; an unversioned watch would replay every Lease again.
            if (expired) throw Error("browser_kubernetes_watch_expired");
            await api(
              `${leases}?watch=true&allowWatchBookmarks=true&timeoutSeconds=10&labelSelector=${selector}&resourceVersion=${encodeURIComponent(leaseVersion)}`,
              "GET",
              undefined,
              signal(),
              (event) => {
                if (event.type === "ERROR") {
                  expired = gap = true;
                  throw Error("browser_kubernetes_watch_expired");
                }
                leaseVersion = event.object?.metadata?.resourceVersion ?? leaseVersion;
                try {
                  if (["ADDED", "MODIFIED"].includes(event.type)) observe(event.object);
                } catch (error) {
                  // The cache missed this event; the next reconciliation relists and reports it.
                  gap = true;
                  throw error;
                }
                if (event.type === "DELETED") {
                  const id = event.object?.metadata?.labels?.[prefix + "execution"];
                  const uid = event.object?.metadata?.uid;
                  if (validId(id) && typeof uid === "string" && uid) evict(id, uid);
                }
              },
            );
          } catch (error) {
            if (error instanceof KubernetesError && error.status === 410)
              expired = gap = true;
            if (!life.signal.aborted)
              await delay(250, undefined, { signal: life.signal }).catch(() => {});
          }
        }
      })());
    },
    async close() {
      clearInterval(expiry);
      clearInterval(renewal);
      life.abort();
      await watching;
      await renewing;
    },
    async release() {
      clearInterval(renewal);
      await renewing;
      let firstError: unknown;
      await mapBounded([...owned.keys()], 16, async (id) => {
        try {
          const lease = await readOwnedLease(id);
          await saveLease(lease, {}, { holderIdentity: "" });
        } catch (error) {
          if (
            (error as Error).message !== "browser_controller_fenced" &&
            !conflict(error)
          )
            firstError ??= error;
        } finally {
          forget(id);
        }
      });
      if (firstError) throw firstError;
    },
  };
}
export type KubernetesOwnership = Awaited<ReturnType<typeof createKubernetesOwnership>>;
