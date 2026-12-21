import { randomUUID } from "node:crypto";

export const MCP_APPS_EXTENSION_ID = "io.modelcontextprotocol/ui";
export const MCP_APPS_MIME_TYPE = "text/html;profile=mcp-app";

const MAX_INSTANCES = 1024;
const MAX_PENDING_ACTIONS = 8;
const MAX_CONSUMED_ACTIONS = 1024;

const SECRET_PATTERNS = [
  /\/execution\/(?:[a-f0-9-]{36}\/)?[a-f0-9]{16,}/i,
  /\/devtools\/browser\/[a-f0-9-]+/i,
  /\/view\/socket\b/i,
  /#(?:[a-f0-9-]{36}\.)?[a-f0-9]{64}\b/i,
  /\/control\.sock\b/i,
];

export function supportsMcpApps(clientCapabilities) {
  const mimeTypes =
    clientCapabilities?.extensions?.[MCP_APPS_EXTENSION_ID]?.mimeTypes;
  return Array.isArray(mimeTypes) && mimeTypes.includes(MCP_APPS_MIME_TYPE);
}

export function parseAppResourceUri(toolMeta) {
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
}) {
  if (requiresRealPage)
    return { surface: "live-view", reason: "real_page_required" };
  const resourceUri = parseAppResourceUri(toolMeta);
  if (!resourceUri)
    return { surface: "text-fallback", reason: "no_app_resource" };
  if (appBlocked) return { surface: "text-fallback", reason: "app_blocked" };
  if (!supportsMcpApps(clientCapabilities))
    return { surface: "text-fallback", reason: "client_unsupported" };
  return { surface: "mcp-app", resourceUri };
}

function validateHttpsOrigins(origins) {
  if (!origins) return [];
  if (!Array.isArray(origins)) throw Error("mcp_app_csp_origin_invalid");
  return origins.map((origin) => {
    if (typeof origin !== "string" || origin.includes("*"))
      throw Error("mcp_app_csp_origin_invalid");
    let parsed;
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

export function buildMcpAppCsp(cspMeta = {}) {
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

export function assertSafeAppPayload(value) {
  const serialized =
    typeof value === "string" ? value : JSON.stringify(value ?? "");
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
}) {
  const instances = new Map();
  const pendingOpens = new Set();

  function activeInstance(instanceId, userId) {
    const instance = instances.get(instanceId);
    if (!instance || instance.revoked) throw Error("mcp_app_instance_stale");
    if (instance.userId !== userId) throw Error("mcp_app_unauthorized");
    return instance;
  }

  function revokeActiveHandoff(instance, reason) {
    const active = instance.activeHandoff;
    if (!active || active.revoked) return;
    active.revoked = true;
    instance.activeHandoff = undefined;
    active.abort?.abort();
    if (typeof revokeLiveView !== "function") return;
    return Promise.resolve()
      .then(() =>
        revokeLiveView({
          taskId: instance.taskId,
          userId: instance.userId,
          executionId: active.executionId,
          profileId: active.profileId,
          viewerHandle: active.viewerHandle,
          reason,
        }),
      )
      .then(
        () => undefined,
        (error) => ({
          instanceId: instance.instanceId,
          viewerHandle: active.viewerHandle,
          error,
        }),
      );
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
      let resource;
      try {
        resource = await resolveResource(selection.resourceUri);
      } catch {
        if (pendingOpen.cancelled) throw Error("mcp_app_instance_stale");
        return {
          surface: "text-fallback",
          reason: "app_resource_load_failed",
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
          surface: "text-fallback",
          reason: "app_resource_invalid",
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      }
      assertSafeAppPayload(resource.html);
      let csp;
      try {
        csp = buildMcpAppCsp(resource.csp);
      } catch {
        return {
          surface: "text-fallback",
          reason: "app_csp_invalid",
          taskId,
          executionId,
          fallbackResult: initialResult,
        };
      }
      if (instances.size >= MAX_INSTANCES)
        throw Error("mcp_app_capacity_exceeded");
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
        activeHandoff: undefined,
      });
      return {
        surface: "mcp-app",
        instanceId,
        resourceUri: selection.resourceUri,
        html: resource.html,
        csp,
        sandbox: "allow-scripts",
        taskId,
        executionId,
        initialResult,
      };
    },

    async handleToolCall({ instanceId, userId, actionId, toolName, args }) {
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
      } finally {
        instance.pendingActions.delete(actionId);
      }
    },

    async requestLiveView({ instanceId, userId, reason, target }) {
      const instance = activeInstance(instanceId, userId);
      if (typeof openLiveView !== "function")
        throw Error("mcp_app_live_view_unavailable");
      if (instance.handoffPending || instance.activeHandoff)
        throw Error("mcp_app_handoff_in_progress");
      instance.handoffPending = true;
      const handoffAbort = new AbortController();
      instance.handoffAbort = handoffAbort;
      let handoff;
      let orphanedRevoked = false;
      const cleanupOrphanedHandoff = async (failureReason) => {
        if (!handoff || orphanedRevoked) return;
        orphanedRevoked = true;
        handoffAbort.abort();
        if (typeof revokeLiveView !== "function") return;
        await Promise.resolve(
          revokeLiveView({
            taskId: instance.taskId,
            userId: instance.userId,
            executionId: handoff.executionId ?? instance.executionId,
            profileId: handoff.profileId ?? instance.profileId,
            viewerHandle: handoff.viewerHandle,
            reason: failureReason,
          }),
        ).catch(() => {});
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
          await cleanupOrphanedHandoff("instance_revoked");
          throw Error("mcp_app_instance_stale");
        }
        if (!handoff?.automationPaused) {
          await cleanupOrphanedHandoff("automation_pause_required");
          throw Error("mcp_app_automation_pause_required");
        }
        try {
          assertSafeAppPayload(handoff);
        } catch (error) {
          await cleanupOrphanedHandoff("secret_leak_blocked");
          throw error;
        }
        if (
          (instance.executionId !== undefined &&
            handoff.executionId !== undefined &&
            handoff.executionId !== instance.executionId) ||
          (instance.profileId !== undefined &&
            handoff.profileId !== undefined &&
            handoff.profileId !== instance.profileId)
        ) {
          await cleanupOrphanedHandoff("handoff_identity_mismatch");
          throw Error("mcp_app_handoff_identity_mismatch");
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
          status: "live_view_opened",
          automationPaused: true,
          taskId: instance.taskId,
          executionId: instance.executionId,
          profileId: instance.profileId,
        };
      } finally {
        instance.handoffPending = false;
        if (!activated && instance.handoffAbort === handoffAbort)
          instance.handoffAbort = undefined;
      }
    },

    completeLiveViewHandoff({ instanceId, userId, handoffId, verifiedState }) {
      const instance = activeInstance(instanceId, userId);
      if (
        !instance.activeHandoff ||
        instance.activeHandoff.handoffId !== handoffId
      )
        throw Error("mcp_app_handoff_invalid");
      assertSafeAppPayload(verifiedState);
      if (instance.handoffAbort === instance.activeHandoff.abort)
        instance.handoffAbort = undefined;
      instance.activeHandoff = undefined;
      return {
        surface: "mcp-app",
        instanceId: instance.instanceId,
        taskId: instance.taskId,
        executionId: instance.executionId,
        profileId: instance.profileId,
        verifiedState,
      };
    },

    revokeInstance(instanceId) {
      const instance = instances.get(instanceId);
      if (!instance)
        return Promise.resolve({ revoked: false, cleanupFailures: [] });
      // Invalidate local authority before invoking any host revocation callback.
      instance.revoked = true;
      instance.handoffAbort?.abort();
      instances.delete(instanceId);
      const pending = revokeActiveHandoff(instance, "instance_revoked");
      return Promise.resolve(pending).then((failure) => ({
        revoked: true,
        cleanupFailures: failure ? [failure] : [],
      }));
    },

    cancelTask(taskId) {
      for (const pending of pendingOpens) {
        if (pending.taskId === taskId) pending.cancelled = true;
      }
      // Invalidate every matching instance locally before running any host callback
      // so one failing revocation cannot leave sibling instances active.
      const matched = [];
      for (const [id, instance] of instances.entries()) {
        if (instance.taskId === taskId) {
          instance.revoked = true;
          instance.handoffAbort?.abort();
          instances.delete(id);
          matched.push(instance);
        }
      }
      const revocations = matched
        .map((instance) => revokeActiveHandoff(instance, "task_cancelled"))
        .filter(Boolean);
      return Promise.all(revocations).then((results) => ({
        cancelled: matched.length,
        cleanupFailures: results.filter(Boolean),
      }));
    },
  };
}
