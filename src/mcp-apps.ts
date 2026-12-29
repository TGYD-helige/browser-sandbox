import { randomUUID } from "node:crypto";
import timers from "node:timers/promises";

export const MCP_APPS_EXTENSION_ID = "io.modelcontextprotocol/ui" as const;
export const MCP_APPS_MIME_TYPE = "text/html;profile=mcp-app" as const;

const MAX_INSTANCES = 1024;
const MAX_PENDING_ACTIONS = 8;
const MAX_CONSUMED_ACTIONS = 1024;
const MAX_RETAINED_HANDOFFS = 32;
const MAX_FAILED_CLEANUPS = 32;
const DEFAULT_CLEANUP_TIMEOUT_MS = 5_000;

const SECRET_PATTERNS = [
  /\/execution\/(?:[a-f0-9-]{36}\/)?[a-f0-9]{16,}/i,
  /\/devtools\/browser\/[a-f0-9-]+/i,
  /\/view\/socket\b/i,
  /#(?:[a-f0-9-]{36}\.)?[a-f0-9]{64}\b/i,
  /\/control\.sock\b/i,
];

export interface McpClientCapabilities {
  extensions?: Record<string, { mimeTypes?: string[] }>;
}

export interface McpToolMeta {
  ui?: {
    resourceUri?: string;
  };
}

export interface McpAppCspMeta {
  connectDomains?: string[];
  resourceDomains?: string[];
}

export interface McpAppResource {
  mimeType: string;
  html: string;
  csp?: McpAppCspMeta;
}

export type InteractionSurfaceResult =
  | { surface: "mcp-app"; resourceUri: string }
  | { surface: "live-view"; reason: "real_page_required" }
  | {
      surface: "text-fallback";
      reason: "no_app_resource" | "app_blocked" | "client_unsupported";
    };

export interface McpAppCleanupFailure {
  instanceId: string;
  viewerHandle?: string;
  unconfirmed?: true;
  error: unknown;
  settled?: Promise<
    { instanceId: string; viewerHandle?: string; error: unknown } | undefined
  >;
}

export interface McpAppHostOptions {
  resolveResource: (uri: string) => Promise<McpAppResource | undefined>;
  invokeTool: (request: {
    instanceId: string;
    userId: string;
    taskId: string;
    executionId?: string;
    profileId?: string;
    toolName: string;
    args: unknown;
  }) => Promise<unknown>;
  openLiveView?: (request: {
    taskId: string;
    userId: string;
    executionId?: string;
    profileId?: string;
    reason?: string;
    target?: { targetId: string; origin: string };
    signal: AbortSignal;
  }) => Promise<{
    automationPaused: boolean;
    executionId?: string;
    profileId?: string;
    viewerHandle?: string;
  }>;
  revokeLiveView?: (request: {
    taskId: string;
    userId: string;
    executionId?: string;
    profileId?: string;
    viewerHandle?: string;
    reason: string;
  }) => Promise<void> | void;
}

interface ActiveHandoff {
  handoffId: string;
  executionId?: string;
  profileId?: string;
  viewerHandle?: string;
  abort: AbortController;
  revoked: boolean;
}

interface AppInstance {
  instanceId: string;
  userId: string;
  taskId: string;
  toolName: string;
  resourceUri: string;
  allowedTools: Set<string>;
  executionId?: string;
  profileId?: string;
  revoked: boolean;
  pendingActions: Set<string>;
  consumedActions: Set<string>;
  handoffPending: boolean;
  handoffAbort?: AbortController;
  inflightHandoff?: PromiseWithResolvers<McpAppCleanupFailure | undefined>;
  activeHandoff?: ActiveHandoff;
  retainedHandoffs: ActiveHandoff[];
  failedCleanups: McpAppCleanupFailure[];
}

export function supportsMcpApps(clientCapabilities?: McpClientCapabilities): boolean {
  const mimeTypes = clientCapabilities?.extensions?.[MCP_APPS_EXTENSION_ID]?.mimeTypes;
  return Array.isArray(mimeTypes) && mimeTypes.includes(MCP_APPS_MIME_TYPE);
}

export function parseAppResourceUri(toolMeta?: McpToolMeta): string | undefined {
  const uri = toolMeta?.ui?.resourceUri;
  if (typeof uri !== "string" || !uri.startsWith("ui://")) return undefined;
  if (/[\s"'<>]/.test(uri) || uri.length > 512) return undefined;
  try {
    const parsed = new URL(uri);
    if (
      parsed.protocol !== "ui:" ||
      !parsed.hostname ||
      parsed.username ||
      parsed.password
    )
      return undefined;
    return uri;
  } catch {
    return undefined;
  }
}

export function selectInteractionSurface({
  clientCapabilities,
  toolMeta,
  requiresRealPage = false,
  appBlocked = false,
}: {
  clientCapabilities?: McpClientCapabilities;
  toolMeta?: McpToolMeta;
  requiresRealPage?: boolean;
  appBlocked?: boolean;
}): InteractionSurfaceResult {
  if (requiresRealPage) return { surface: "live-view", reason: "real_page_required" };
  const resourceUri = parseAppResourceUri(toolMeta);
  if (!resourceUri) return { surface: "text-fallback", reason: "no_app_resource" };
  if (appBlocked) return { surface: "text-fallback", reason: "app_blocked" };
  if (!supportsMcpApps(clientCapabilities))
    return { surface: "text-fallback", reason: "client_unsupported" };
  return { surface: "mcp-app", resourceUri };
}

function validateHttpsOrigins(origins?: string[]): string[] {
  if (!origins) return [];
  if (!Array.isArray(origins)) throw Error("mcp_app_csp_origin_invalid");
  return origins.map((origin) => {
    if (typeof origin !== "string" || origin.includes("*"))
      throw Error("mcp_app_csp_origin_invalid");
    let parsed: URL;
    try {
      parsed = new URL(origin);
    } catch {
      throw Error("mcp_app_csp_origin_invalid");
    }
    if (
      parsed.protocol !== "https:" ||
      parsed.origin !== origin ||
      parsed.username ||
      parsed.password
    )
      throw Error("mcp_app_csp_origin_invalid");
    return parsed.origin;
  });
}

export function buildMcpAppCsp(cspMeta: McpAppCspMeta = {}): string {
  const connect = validateHttpsOrigins(cspMeta.connectDomains);
  const resources = validateHttpsOrigins(cspMeta.resourceDomains);
  const imgSources = ["data:", ...resources].join(" ");
  const connectSources = connect.length ? connect.join(" ") : "'none'";
  const styleSources = ["'unsafe-inline'", ...resources].join(" ");
  const scriptSources = ["'unsafe-inline'", ...resources].join(" ");
  return [
    "default-src 'none'",
    `script-src ${scriptSources}`,
    `style-src ${styleSources}`,
    `img-src ${imgSources}`,
    `connect-src ${connectSources}`,
    "frame-src 'none'",
    "object-src 'none'",
    "base-uri 'none'",
    "form-action 'none'",
  ].join("; ");
}

export function assertSafeAppPayload(value: unknown): void {
  const serialized = typeof value === "string" ? value : JSON.stringify(value ?? "");
  for (const pattern of SECRET_PATTERNS)
    if (pattern.test(serialized)) throw Error("mcp_app_secret_leak_blocked");
}

/**
 * Optional host-side mediator for MCP Apps.
 * Keeps MCP resource handling and UI policy outside the CDP runtime and never
 * allocates a browser unless the trusted host explicitly opens Live View.
 */
export function createMcpAppHost({
  resolveResource,
  invokeTool,
  openLiveView,
  revokeLiveView,
}: McpAppHostOptions) {
  const instances = new Map<string, AppInstance>();
  const pendingOpens = new Set<{ taskId: string; cancelled: boolean }>();

  function activeInstance(instanceId: string, userId: string): AppInstance {
    const instance = instances.get(instanceId);
    if (!instance || instance.revoked) throw Error("mcp_app_instance_stale");
    if (instance.userId !== userId) throw Error("mcp_app_unauthorized");
    return instance;
  }

  function withCleanupDeadline(
    pending: Promise<McpAppCleanupFailure | undefined> | undefined,
    { instanceId, viewerHandle }: { instanceId: string; viewerHandle?: string },
    timeoutMs: number,
  ): Promise<McpAppCleanupFailure | undefined> | undefined {
    if (!pending) return undefined;
    const timer = new AbortController();
    return Promise.race([
      pending.then((failure) => {
        timer.abort();
        return failure;
      }),
      timers.setTimeout(timeoutMs, undefined, { signal: timer.signal }).then(
        (): McpAppCleanupFailure => ({
          instanceId,
          ...(viewerHandle !== undefined ? { viewerHandle } : {}),
          unconfirmed: true,
          error: Error("mcp_app_cleanup_unconfirmed"),
          settled: pending,
        }),
      ),
    ]).finally(() => timer.abort());
  }

  function waitForInflightCleanup(instance: AppInstance, timeoutMs: number) {
    const inflight = instance.inflightHandoff;
    if (!inflight) return undefined;
    return withCleanupDeadline(
      inflight.promise,
      { instanceId: instance.instanceId },
      timeoutMs,
    );
  }

  function revokeHandoffEntry(
    instance: AppInstance,
    handoff: ActiveHandoff,
    reason: string,
    timeoutMs: number,
  ) {
    if (handoff.revoked) return;
    handoff.revoked = true;
    try {
      handoff.abort?.abort();
    } catch {}
    if (typeof revokeLiveView !== "function") return;
    const pending: Promise<McpAppCleanupFailure | undefined> = Promise.resolve()
      .then(() =>
        revokeLiveView({
          taskId: instance.taskId,
          userId: instance.userId,
          executionId: handoff.executionId,
          profileId: handoff.profileId,
          viewerHandle: handoff.viewerHandle,
          reason,
        }),
      )
      .then(
        () => undefined,
        (error) => ({
          instanceId: instance.instanceId,
          viewerHandle: handoff.viewerHandle,
          error,
        }),
      );
    return withCleanupDeadline(
      pending,
      { instanceId: instance.instanceId, viewerHandle: handoff.viewerHandle },
      timeoutMs,
    );
  }

  function revokeActiveHandoff(
    instance: AppInstance,
    reason: string,
    timeoutMs: number,
  ) {
    const active = instance.activeHandoff;
    if (!active) return;
    instance.activeHandoff = undefined;
    return revokeHandoffEntry(instance, active, reason, timeoutMs);
  }

  function revokeRetainedHandoffs(
    instance: AppInstance,
    reason: string,
    timeoutMs: number,
  ) {
    const retained = instance.retainedHandoffs.splice(0);
    return retained
      .map((handoff) => revokeHandoffEntry(instance, handoff, reason, timeoutMs))
      .filter(Boolean) as Promise<McpAppCleanupFailure | undefined>[];
  }

  return {
    async openInstance({
      userId,
      taskId,
      toolName,
      toolMeta,
      clientCapabilities,
      allowedTools = [],
      initialResult,
      executionId,
      profileId,
      requiresRealPage = false,
      appBlocked = false,
    }: {
      userId: string;
      taskId: string;
      toolName: string;
      toolMeta?: McpToolMeta;
      clientCapabilities?: McpClientCapabilities;
      allowedTools?: string[];
      initialResult: unknown;
      executionId?: string;
      profileId?: string;
      requiresRealPage?: boolean;
      appBlocked?: boolean;
    }) {
      assertSafeAppPayload(initialResult);
      const selection = selectInteractionSurface({
        clientCapabilities,
        toolMeta,
        requiresRealPage,
        appBlocked,
      });
      if (selection.surface !== "mcp-app") {
        return {
          surface: selection.surface,
          reason: selection.reason,
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      }
      const pendingOpen = { taskId, cancelled: false };
      pendingOpens.add(pendingOpen);
      let resource: McpAppResource | undefined;
      try {
        resource = await resolveResource(selection.resourceUri);
      } catch {
        if (pendingOpen.cancelled) throw Error("mcp_app_instance_stale");
        return {
          surface: "text-fallback" as const,
          reason: "app_resource_load_failed" as const,
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      } finally {
        pendingOpens.delete(pendingOpen);
      }
      if (pendingOpen.cancelled) throw Error("mcp_app_instance_stale");
      if (
        !resource ||
        resource.mimeType !== MCP_APPS_MIME_TYPE ||
        typeof resource.html !== "string"
      ) {
        return {
          surface: "text-fallback" as const,
          reason: "app_resource_invalid" as const,
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      }
      assertSafeAppPayload(resource.html);
      let csp: string;
      try {
        csp = buildMcpAppCsp(resource.csp);
      } catch {
        return {
          surface: "text-fallback" as const,
          reason: "app_csp_invalid" as const,
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      }
      if (instances.size >= MAX_INSTANCES) throw Error("mcp_app_capacity_exceeded");
      const instanceId = randomUUID();
      instances.set(instanceId, {
        instanceId,
        userId,
        taskId,
        toolName,
        resourceUri: selection.resourceUri,
        allowedTools: new Set(allowedTools),
        executionId,
        profileId,
        revoked: false,
        pendingActions: new Set(),
        consumedActions: new Set(),
        handoffPending: false,
        handoffAbort: undefined,
        inflightHandoff: undefined,
        activeHandoff: undefined,
        retainedHandoffs: [],
        failedCleanups: [],
      });
      return {
        surface: "mcp-app" as const,
        instanceId,
        resourceUri: selection.resourceUri,
        html: resource.html,
        csp,
        sandbox: "allow-scripts" as const,
        taskId,
        executionId,
        initialResult,
      };
    },

    async handleToolCall({
      instanceId,
      userId,
      actionId,
      toolName,
      args,
    }: {
      instanceId: string;
      userId: string;
      actionId: string;
      toolName: string;
      args: unknown;
    }) {
      const instance = activeInstance(instanceId, userId);
      if (!instance.allowedTools.has(toolName))
        throw Error("mcp_app_tool_unauthorized");
      if (typeof actionId !== "string" || !actionId)
        throw Error("mcp_app_action_id_required");
      if (instance.consumedActions.has(actionId))
        throw Error("mcp_app_duplicate_action");
      if (instance.pendingActions.size >= MAX_PENDING_ACTIONS)
        throw Error("mcp_app_pending_limit_exceeded");
      if (instance.consumedActions.size >= MAX_CONSUMED_ACTIONS)
        throw Error("mcp_app_action_limit_exceeded");
      // Reserve actionId permanently for this instance before dispatch so lost
      // replies or post-write validation errors never allow a duplicate side effect.
      instance.consumedActions.add(actionId);
      instance.pendingActions.add(actionId);
      try {
        const result = await invokeTool({
          instanceId,
          userId: instance.userId,
          taskId: instance.taskId,
          executionId: instance.executionId,
          profileId: instance.profileId,
          toolName,
          args,
        });
        if (instance.revoked) throw Error("mcp_app_instance_stale");
        assertSafeAppPayload(result);
        return result;
      } catch (error) {
        if (error instanceof Error) {
          assertSafeAppPayload(error.message);
          if ("cause" in error && error.cause !== undefined)
            assertSafeAppPayload(
              error.cause instanceof Error ? error.cause.message : error.cause,
            );
        } else {
          assertSafeAppPayload(error);
        }
        throw error;
      } finally {
        instance.pendingActions.delete(actionId);
      }
    },

    async requestLiveView({
      instanceId,
      userId,
      reason,
      target,
      cleanupTimeoutMs = DEFAULT_CLEANUP_TIMEOUT_MS,
    }: {
      instanceId: string;
      userId: string;
      reason?: string;
      target?: { targetId: string; origin: string };
      cleanupTimeoutMs?: number;
    }) {
      const instance = activeInstance(instanceId, userId);
      if (typeof openLiveView !== "function")
        throw Error("mcp_app_live_view_unavailable");
      if (instance.handoffPending || instance.activeHandoff)
        throw Error("mcp_app_handoff_in_progress");
      if (
        instance.retainedHandoffs.length >= MAX_RETAINED_HANDOFFS ||
        instance.failedCleanups.length >= MAX_FAILED_CLEANUPS
      )
        throw Error("mcp_app_handoff_limit_exceeded");
      instance.handoffPending = true;
      const handoffAbort = new AbortController();
      instance.handoffAbort = handoffAbort;
      const inflightHandoff = Promise.withResolvers<McpAppCleanupFailure | undefined>();
      instance.inflightHandoff = inflightHandoff;
      let handoff:
        | {
            automationPaused: boolean;
            executionId?: string;
            profileId?: string;
            viewerHandle?: string;
          }
        | undefined;
      let orphanedRevoked = false;
      let inflightFailure: McpAppCleanupFailure | undefined;
      const cleanupOrphanedHandoff = async (
        failureReason: string,
      ): Promise<McpAppCleanupFailure | undefined> => {
        if (!handoff || orphanedRevoked) return undefined;
        orphanedRevoked = true;
        try {
          handoffAbort.abort();
        } catch {}
        if (typeof revokeLiveView !== "function") return undefined;
        const pending: Promise<McpAppCleanupFailure | undefined> = Promise.resolve()
          .then(() =>
            revokeLiveView({
              taskId: instance.taskId,
              userId: instance.userId,
              executionId: handoff.executionId ?? instance.executionId,
              profileId: handoff.profileId ?? instance.profileId,
              viewerHandle: handoff.viewerHandle,
              reason: failureReason,
            }),
          )
          .then(
            () => undefined,
            (error) => ({
              instanceId: instance.instanceId,
              viewerHandle: handoff.viewerHandle,
              error,
            }),
          );
        return withCleanupDeadline(
          pending,
          { instanceId: instance.instanceId, viewerHandle: handoff.viewerHandle },
          cleanupTimeoutMs,
        );
      };
      const failWithCleanup = async (
        error: unknown,
        failureReason: string,
      ): Promise<never> => {
        inflightFailure = await cleanupOrphanedHandoff(failureReason);
        if (inflightFailure) {
          if (!instance.revoked) instance.failedCleanups.push(inflightFailure);
          if (error instanceof Error) {
            Object.assign(error, { cleanupFailure: inflightFailure });
          }
        }
        throw error;
      };
      let activated = false;
      try {
        handoff = await openLiveView({
          taskId: instance.taskId,
          userId: instance.userId,
          executionId: instance.executionId,
          profileId: instance.profileId,
          reason,
          target,
          signal: handoffAbort.signal,
        });
        if (instance.revoked) {
          await failWithCleanup(Error("mcp_app_instance_stale"), "instance_revoked");
        }
        if (!handoff?.automationPaused) {
          await failWithCleanup(
            Error("mcp_app_automation_pause_required"),
            "automation_pause_required",
          );
        }
        try {
          assertSafeAppPayload(handoff);
        } catch (error) {
          await failWithCleanup(error, "secret_leak_blocked");
        }
        if (
          (instance.executionId !== undefined &&
            handoff.executionId !== undefined &&
            handoff.executionId !== instance.executionId) ||
          (instance.profileId !== undefined &&
            handoff.profileId !== undefined &&
            handoff.profileId !== instance.profileId)
        ) {
          await failWithCleanup(
            Error("mcp_app_handoff_identity_mismatch"),
            "handoff_identity_mismatch",
          );
        }
        const handoffId = randomUUID();
        instance.executionId ??= handoff.executionId;
        instance.profileId ??= handoff.profileId;
        instance.activeHandoff = {
          handoffId,
          executionId: instance.executionId,
          profileId: instance.profileId,
          viewerHandle: handoff.viewerHandle,
          abort: handoffAbort,
          revoked: false,
        };
        activated = true;
        return {
          handoffId,
          status: "live_view_opened" as const,
          automationPaused: true as const,
          taskId: instance.taskId,
          executionId: instance.executionId,
          profileId: instance.profileId,
        };
      } finally {
        instance.handoffPending = false;
        if (instance.inflightHandoff === inflightHandoff)
          instance.inflightHandoff = undefined;
        inflightHandoff.resolve(inflightFailure);
        if (!activated && instance.handoffAbort === handoffAbort)
          instance.handoffAbort = undefined;
      }
    },

    completeLiveViewHandoff({
      instanceId,
      userId,
      handoffId,
      verifiedState,
    }: {
      instanceId: string;
      userId: string;
      handoffId: string;
      verifiedState: unknown;
    }) {
      const instance = activeInstance(instanceId, userId);
      if (!instance.activeHandoff || instance.activeHandoff.handoffId !== handoffId)
        throw Error("mcp_app_handoff_invalid");
      assertSafeAppPayload(verifiedState);
      instance.retainedHandoffs.push(instance.activeHandoff);
      if (instance.handoffAbort === instance.activeHandoff.abort)
        instance.handoffAbort = undefined;
      instance.activeHandoff = undefined;
      return {
        surface: "mcp-app" as const,
        instanceId: instance.instanceId,
        taskId: instance.taskId,
        executionId: instance.executionId,
        profileId: instance.profileId,
        verifiedState,
      };
    },

    revokeInstance(
      instanceId: string,
      {
        cleanupTimeoutMs = DEFAULT_CLEANUP_TIMEOUT_MS,
      }: { cleanupTimeoutMs?: number } = {},
    ) {
      const instance = instances.get(instanceId);
      if (!instance)
        return Promise.resolve({
          revoked: false,
          cleanupFailures: [] as McpAppCleanupFailure[],
        });
      // Invalidate local authority before invoking any abort listeners or host callbacks.
      instance.revoked = true;
      instances.delete(instanceId);
      try {
        instance.handoffAbort?.abort();
      } catch {}
      const priorFailures = instance.failedCleanups.splice(0);
      const pending = [
        revokeActiveHandoff(instance, "instance_revoked", cleanupTimeoutMs),
        ...revokeRetainedHandoffs(instance, "instance_revoked", cleanupTimeoutMs),
        waitForInflightCleanup(instance, cleanupTimeoutMs),
      ].filter(Boolean) as Promise<McpAppCleanupFailure | undefined>[];
      return Promise.all(pending).then((results) => ({
        revoked: true,
        cleanupFailures: [
          ...priorFailures,
          ...(results.filter(Boolean) as McpAppCleanupFailure[]),
        ],
      }));
    },

    cancelTask(
      taskId: string,
      {
        cleanupTimeoutMs = DEFAULT_CLEANUP_TIMEOUT_MS,
      }: { cleanupTimeoutMs?: number } = {},
    ) {
      for (const pending of pendingOpens) {
        if (pending.taskId === taskId) pending.cancelled = true;
      }
      // Pass 1: mark and remove every matching instance before firing any abort
      // listener or host callback so synchronous abort listeners cannot dispatch
      // tools against a sibling instance.
      const matched: AppInstance[] = [];
      for (const [id, instance] of instances.entries()) {
        if (instance.taskId === taskId) {
          instance.revoked = true;
          instances.delete(id);
          matched.push(instance);
        }
      }
      // Pass 2: abort signals and collect active, retained, prior, and in-flight revocations.
      const priorFailures: McpAppCleanupFailure[] = [];
      const revocations: Promise<McpAppCleanupFailure | undefined>[] = [];
      for (const instance of matched) {
        priorFailures.push(...instance.failedCleanups.splice(0));
        try {
          instance.handoffAbort?.abort();
        } catch {}
        const active = revokeActiveHandoff(
          instance,
          "task_cancelled",
          cleanupTimeoutMs,
        );
        if (active) revocations.push(active);
        revocations.push(
          ...revokeRetainedHandoffs(instance, "task_cancelled", cleanupTimeoutMs),
        );
        const inflight = waitForInflightCleanup(instance, cleanupTimeoutMs);
        if (inflight) revocations.push(inflight);
      }
      return Promise.all(revocations).then((results) => ({
        cancelled: matched.length,
        cleanupFailures: [
          ...priorFailures,
          ...(results.filter(Boolean) as McpAppCleanupFailure[]),
        ],
      }));
    },
  };
}
