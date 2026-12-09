import type { Execution } from "./executions.js";

export interface AutomationCoordinator {
  /** Private worker transport can lose or lack an upstream coordinator. */
  available?(executionId: string): boolean;
  pause(executionId: string, signal: AbortSignal): Promise<void>;
  resume(executionId: string, signal: AbortSignal): Promise<void>;
}

export async function waitForControl<T>(
  work: Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  let cancel: () => void;
  try {
    const result = await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        cancel = () => reject(Error("browser_control_timeout"));
        signal.addEventListener("abort", cancel, { once: true });
        if (signal.aborted) cancel();
      }),
    ]);
    signal.throwIfAborted();
    return result;
  } finally {
    signal.removeEventListener("abort", cancel);
  }
}

/** A transition includes the host callback; a late resume cannot overlap a new pause. */
export function createAutomationControl(
  automation?: AutomationCoordinator,
  onTransitionSettled: (entry: Execution) => void = () => {},
) {
  const transitions = new WeakMap<Execution, Promise<unknown>>();
  const confirmations = new WeakMap<Execution, string>();
  const isTransitioning = (entry: Execution) => transitions.has(entry);
  const generation = (entry: Execution) =>
    entry.session.status(entry.peers.size).generation;
  const confirmed = (entry: Execution) =>
    confirmations.has(entry) && confirmations.get(entry) === generation(entry);
  const available = (entry: Execution) =>
    !!automation && (automation.available?.(entry.executionId) ?? true);
  return {
    confirm(entry: Execution) {
      confirmations.set(entry, generation(entry));
    },
    clearConfirmation: (entry: Execution) => confirmations.delete(entry),
    isTransitioning,
    canPause: (entry: Execution) =>
      !isTransitioning(entry) && (available(entry) || confirmed(entry)),
    async pause(entry: Execution, signal: AbortSignal) {
      const coordinated = available(entry);
      if (coordinated) await automation.pause(entry.executionId, signal);
      else {
        const stopped = confirmed(entry);
        confirmations.delete(entry);
        if (!stopped) throw Error("browser_automation_stop_required");
      }
      signal.throwIfAborted();
      return coordinated;
    },
    async resume(entry: Execution, signal: AbortSignal) {
      if (!available(entry)) return false;
      await automation.resume(entry.executionId, signal);
      signal.throwIfAborted();
      return true;
    },
    run<T>(
      entry: Execution,
      signal: AbortSignal,
      operation: () => Promise<T>,
    ): Promise<T> {
      signal.throwIfAborted();
      if (isTransitioning(entry)) throw Error("browser_control_busy");
      const work = Promise.resolve().then(() => {
        signal.throwIfAborted();
        return operation();
      });
      transitions.set(entry, work);
      const cleanup = () => {
        if (transitions.get(entry) === work) {
          transitions.delete(entry);
          onTransitionSettled(entry);
        }
      };
      // Keep the lock until the underlying callback settles, even if the caller times out.
      work.finally(cleanup).catch(() => {});
      return waitForControl(work, signal);
    },
  };
}
