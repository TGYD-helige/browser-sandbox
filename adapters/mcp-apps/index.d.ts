export const MCP_APPS_EXTENSION_ID: "io.modelcontextprotocol/ui";
export const MCP_APPS_MIME_TYPE: "text/html;profile=mcp-app";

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

export function supportsMcpApps(
  clientCapabilities?: McpClientCapabilities,
): boolean;

export function parseAppResourceUri(toolMeta?: McpToolMeta): string | undefined;

export function selectInteractionSurface(options: {
  clientCapabilities?: McpClientCapabilities;
  toolMeta?: McpToolMeta;
  requiresRealPage?: boolean;
  appBlocked?: boolean;
}): InteractionSurfaceResult;

export function buildMcpAppCsp(cspMeta?: McpAppCspMeta): string;

export function assertSafeAppPayload(value: unknown): void;

export function createMcpAppHost(options: {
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
}): {
  openInstance(options: {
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
  }): Promise<Record<string, unknown>>;
  handleToolCall(options: {
    instanceId: string;
    userId: string;
    actionId: string;
    toolName: string;
    args: unknown;
  }): Promise<unknown>;
  requestLiveView(options: {
    instanceId: string;
    userId: string;
    reason?: string;
    target?: { targetId: string; origin: string };
  }): Promise<{
    handoffId: string;
    status: "live_view_opened";
    automationPaused: true;
    taskId: string;
    executionId?: string;
    profileId?: string;
  }>;
  completeLiveViewHandoff(options: {
    instanceId: string;
    userId: string;
    handoffId: string;
    verifiedState: unknown;
  }): {
    surface: "mcp-app";
    instanceId: string;
    taskId: string;
    executionId?: string;
    profileId?: string;
    verifiedState: unknown;
  };
  revokeInstance(
    instanceId: string,
    options?: { cleanupTimeoutMs?: number },
  ): Promise<{
    revoked: boolean;
    cleanupFailures: {
      instanceId: string;
      viewerHandle?: string;
      unconfirmed?: true;
      error: unknown;
      settled?: Promise<
        { instanceId: string; viewerHandle?: string; error: unknown } | undefined
      >;
    }[];
  }>;
  cancelTask(
    taskId: string,
    options?: { cleanupTimeoutMs?: number },
  ): Promise<{
    cancelled: number;
    cleanupFailures: {
      instanceId: string;
      viewerHandle?: string;
      unconfirmed?: true;
      error: unknown;
      settled?: Promise<
        { instanceId: string; viewerHandle?: string; error: unknown } | undefined
      >;
    }[];
  }>;
};
