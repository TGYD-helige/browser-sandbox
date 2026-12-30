const phases = [
  "registered",
  "starting",
  "active",
  "finalizing",
  "cleanup-pending",
  "recovery-required",
  "recovery-blocked",
  "finished",
] as const;
type Phase = (typeof phases)[number];
type FinalResult = Record<string, unknown> & { stopped: true };
export interface ExecutionState {
  phase: Phase;
  stopConfirmed?: boolean;
  finalResult?: FinalResult;
}

export function validPhase(value: unknown): value is Phase {
  return phases.some((phase) => phase === value);
}

export function permitsStoppedWorker(phase: Phase) {
  return (
    phase === "finalizing" ||
    phase === "cleanup-pending" ||
    phase === "recovery-blocked" ||
    phase === "finished"
  );
}

export function transition(state: ExecutionState, next: Phase) {
  if (state.stopConfirmed && !permitsStoppedWorker(next))
    throw Error("browser_worker_stop_already_confirmed");
  if (next === "active" && state.phase !== "starting")
    throw Error("browser_worker_start_unconfirmed");
  if (next === "cleanup-pending" && !state.stopConfirmed)
    throw Error("browser_worker_stop_unconfirmed");
  state.phase = next;
}

type StopEvidence =
  | { kind: "reply"; result: Record<string, unknown> }
  | { kind: "exited" }
  | { kind: "temporary-removed" };

export function confirmStop(
  binding: ExecutionState & {
    profileId?: string;
    incarnation: string;
    confirmedCommit?: { incarnation: string; result: Record<string, unknown> };
    endpoint?: unknown;
    infrastructureOnly?: boolean;
    cleanupUnconfirmed?: boolean;
    reclaimReason?: string;
    recoveryError?: string;
  },
  evidence: StopEvidence,
) {
  if (!binding.stopConfirmed) {
    const commit =
      binding.confirmedCommit?.incarnation === binding.incarnation
        ? binding.confirmedCommit.result
        : undefined;
    let result: FinalResult;
    if (evidence.kind === "reply") {
      const reply = evidence.result;
      if (binding.profileId && reply?.status === "absent") {
        if (!commit) {
          binding.recoveryError = "browser_profile_finalization_lost";
          throw Error(binding.recoveryError);
        }
        result = { ...commit, stopped: true };
      } else {
        if (reply?.stopped !== true) throw Error("browser_worker_stop_unconfirmed");
        result = { ...reply, stopped: true };
      }
    } else if (evidence.kind === "temporary-removed") {
      if (binding.profileId) throw Error("browser_worker_stop_unconfirmed");
      result = { stopped: true, used: true, graceful: false };
    } else if (
      binding.infrastructureOnly ||
      binding.cleanupUnconfirmed ||
      (!binding.endpoint && binding.reclaimReason !== "orphan")
    ) {
      result = { stopped: true, used: false };
    } else if (commit) {
      result = { ...commit, stopped: true };
    } else {
      result = { stopped: true, used: true, graceful: false };
      if (binding.profileId)
        binding.recoveryError = "browser_profile_finalization_lost";
    }
    binding.finalResult = result;
    binding.stopConfirmed = true;
  }
  binding.cleanupUnconfirmed = false;
  transition(binding, "cleanup-pending");
}
