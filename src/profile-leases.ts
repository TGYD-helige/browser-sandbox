import type { ExecutionBinding } from "./controller-persistence.js";
import { validProfileId } from "./local-profiles.js";
import type { ManagedWorker } from "./managed-backend.js";

type Lease = Pick<ExecutionBinding, "executionId" | "incarnation">;

function sameOwner(lease: Lease, other: Lease | undefined) {
  return (
    other?.executionId === lease.executionId && other.incarnation === lease.incarnation
  );
}

// Local occupancy includes discovered workers. Distributed fencing stays with ownership.
export function createProfileLeases(bindings: ReadonlyMap<string, ExecutionBinding>) {
  const profileLeases = new Map<string, Lease>();
  const retiredVolumes = new Map<
    string,
    NonNullable<ExecutionBinding["volumeAdapter"]>
  >();
  function closeRetired(profileId: string) {
    const adapter = retiredVolumes.get(profileId);
    return adapter?.close().then(() => {
      if (retiredVolumes.get(profileId) === adapter) retiredVolumes.delete(profileId);
    });
  }
  const localLease = (lease: Lease) => {
    const binding = bindings.get(lease.executionId);
    return (
      binding?.incarnation === lease.incarnation &&
      (!binding.recovered || binding.phase === "registered")
    );
  };

  const owns = (binding: ExecutionBinding) =>
    profileLeases.get(binding.profileId) === binding;
  function release(binding: ExecutionBinding) {
    if (owns(binding)) profileLeases.delete(binding.profileId);
  }
  async function reconcile(
    workers: ManagedWorker[],
    finished: ReadonlySet<string>,
    profileId: string | undefined,
    onMissing: (binding: ExecutionBinding) => Promise<void>,
  ) {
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
      if (lease && localLease(lease) && !sameOwner(lease, worker))
        throw Error("browser_profile_lease_recovery_failed");
    }
    const snapshot = [...profileLeases];
    for (const [id, lease] of snapshot) {
      if (profileId && id !== profileId) continue;
      const binding = bindings.get(lease.executionId);
      if (
        profileLeases.get(id) === lease &&
        !localLease(lease) &&
        binding?.recovered &&
        binding.incarnation === lease.incarnation &&
        !recovered.has(id)
      ) {
        await onMissing(binding);
      }
    }
    // Only a successful authoritative read can release recovered occupancy.
    for (const [id, lease] of snapshot)
      if (
        profileLeases.get(id) === lease &&
        (!profileId || id === profileId) &&
        !localLease(lease) &&
        !sameOwner(lease, recovered.get(id))
      )
        profileLeases.delete(id);
    for (const [id, worker] of recovered) {
      const lease = profileLeases.get(id);
      if (!lease && !finished.has(worker.executionId)) profileLeases.set(id, worker);
    }
  }
  return {
    has: (id: string) => profileLeases.has(id),
    owns,
    release,
    reconcile,
    closeRetired,
    retiredIds: () => retiredVolumes.keys(),
    needsDiscovery(profileId?: string) {
      if (profileId) {
        const lease = profileLeases.get(profileId);
        return lease && !localLease(lease);
      }
      return [...profileLeases.values()].some((lease) => !localLease(lease));
    },
    reserve(binding: ExecutionBinding) {
      if (profileLeases.has(binding.profileId) && !owns(binding))
        throw Error("browser_profile_lease_recovery_failed");
      profileLeases.set(binding.profileId, binding);
    },
    finish(binding: ExecutionBinding) {
      // A discovered worker can represent the same execution without sharing its object.
      const lease = profileLeases.get(binding.profileId);
      if (sameOwner(binding, lease)) profileLeases.delete(binding.profileId);
    },
    retire(binding: ExecutionBinding) {
      release(binding);
      if (!binding.volumeAdapter) return;
      retiredVolumes.set(binding.profileId, binding.volumeAdapter);
      const cleanup = closeRetired(binding.profileId);
      cleanup?.catch(() => {});
      return cleanup;
    },
  };
}
