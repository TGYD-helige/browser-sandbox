import { randomBytes } from "node:crypto";

export interface GrantConnection {
  destroy(): void;
  viewerReady?: true;
}

export interface ControllerGrant<TBinding extends { executionId: string }> {
  token: string;
  binding: TBinding;
  kind: "cdp" | "view";
  control: boolean;
  resize: boolean;
  actorId?: string;
  expiresAt?: number;
  life: AbortController;
  timer?: ReturnType<typeof setTimeout>;
  connections: Set<GrantConnection>;
}

/**
 * Single owner for controller access tokens.
 * Maintains an O(1) execution-to-grants index (eliminating linear scans across all grants)
 * and enforces global and per-execution capacity bounds.
 */
export function createGrantRegistry<TBinding extends { executionId: string }>({
  maxGlobal = 2000,
  maxPerExecution = 256,
}: {
  maxGlobal?: number;
  maxPerExecution?: number;
} = {}) {
  const byToken = new Map<string, ControllerGrant<TBinding>>();
  const byExecution = new Map<string, Set<ControllerGrant<TBinding>>>();

  const revoke = (grant: ControllerGrant<TBinding>) => {
    byToken.delete(grant.token);
    const set = byExecution.get(grant.binding.executionId);
    if (set) {
      set.delete(grant);
      if (!set.size) byExecution.delete(grant.binding.executionId);
    }
    clearTimeout(grant.timer);
    grant.life.abort();
    for (const connection of grant.connections) connection.destroy();
    grant.connections.clear();
  };

  const listForBinding = (binding: TBinding): ControllerGrant<TBinding>[] => {
    const set = byExecution.get(binding.executionId);
    if (!set) return [];
    const matched: ControllerGrant<TBinding>[] = [];
    for (const grant of set) if (grant.binding === binding) matched.push(grant);
    return matched;
  };

  return {
    get size() {
      return byToken.size;
    },
    canIssue(binding: TBinding, count = 1) {
      return (
        byToken.size + count <= maxGlobal &&
        (byExecution.get(binding.executionId)?.size ?? 0) + count <= maxPerExecution
      );
    },
    get(token: string) {
      return byToken.get(token);
    },
    listForBinding,
    revoke,
    revokeBinding(binding: TBinding) {
      for (const grant of listForBinding(binding)) revoke(grant);
    },
    revokeAll() {
      for (const grant of [...byToken.values()]) revoke(grant);
    },
    issue(
      binding: TBinding,
      kind: "cdp" | "view",
      until: number,
      {
        durationMs,
        control = false,
        resize = false,
        actorId,
        restored,
      }: {
        durationMs?: number;
        control?: boolean;
        resize?: boolean;
        actorId?: string;
        restored?: { token: string; expiresAt?: number };
      } = {},
    ): ControllerGrant<TBinding> {
      const existing = byExecution.get(binding.executionId);
      if (
        byToken.size >= maxGlobal ||
        (!restored && existing && existing.size >= maxPerExecution)
      )
        throw Error("browser_access_capacity_exceeded");
      const token = restored?.token ?? randomBytes(32).toString("hex");
      const grant: ControllerGrant<TBinding> = {
        token,
        binding,
        kind,
        control,
        resize,
        actorId,
        life: new AbortController(),
        connections: new Set(),
        expiresAt:
          restored?.expiresAt ??
          (durationMs ? Math.min(Date.now() + durationMs, until) : undefined),
      };
      byToken.set(token, grant);
      let set = existing;
      if (!set) {
        set = new Set();
        byExecution.set(binding.executionId, set);
      }
      set.add(grant);
      const timerUntil = Math.min(grant.expiresAt ?? Infinity, until);
      grant.timer = setTimeout(
        () => revoke(grant),
        Math.max(1, Math.min(2147483647, timerUntil - Date.now())),
      );
      grant.timer.unref();
      return grant;
    },
  };
}
