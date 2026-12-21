import assert from "node:assert/strict";
import test from "node:test";
import {
  buildMcpAppCsp,
  createMcpAppHost,
  MCP_APPS_EXTENSION_ID,
  MCP_APPS_MIME_TYPE,
  selectInteractionSurface,
} from "../adapters/mcp-apps/index.mjs";

const supportedClient = {
  extensions: {
    [MCP_APPS_EXTENSION_ID]: { mimeTypes: [MCP_APPS_MIME_TYPE] },
  },
};

test("selectInteractionSurface routes real pages, MCP Apps, and fallbacks", () => {
  assert.deepEqual(
    selectInteractionSurface({
      clientCapabilities: supportedClient,
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
      requiresRealPage: true,
    }),
    { surface: "live-view", reason: "real_page_required" },
  );
  assert.deepEqual(
    selectInteractionSurface({
      clientCapabilities: supportedClient,
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    }),
    { surface: "mcp-app", resourceUri: "ui://records/picker" },
  );
  assert.deepEqual(
    selectInteractionSurface({
      clientCapabilities: {},
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    }),
    { surface: "text-fallback", reason: "client_unsupported" },
  );
  assert.deepEqual(
    selectInteractionSurface({
      clientCapabilities: supportedClient,
      toolMeta: { ui: { resourceUri: "https://evil.example.com/app.html" } },
    }),
    { surface: "text-fallback", reason: "no_app_resource" },
  );
});

test("buildMcpAppCsp blocks external origins and nested frames while allowing host iframe embedding", () => {
  const strict = buildMcpAppCsp();
  assert.ok(strict.includes("default-src 'none'"));
  assert.ok(strict.includes("connect-src 'none'"));
  assert.ok(strict.includes("frame-src 'none'"));
  assert.ok(strict.includes("object-src 'none'"));
  assert.ok(!strict.includes("frame-ancestors 'none'"));

  const allowed = buildMcpAppCsp({
    connectDomains: ["https://api.example.com"],
    resourceDomains: ["https://cdn.example.com"],
  });
  assert.ok(allowed.includes("connect-src https://api.example.com"));
  assert.ok(allowed.includes("img-src data: https://cdn.example.com"));

  assert.throws(
    () => buildMcpAppCsp({ connectDomains: ["http://insecure.example.com"] }),
    /mcp_app_csp_origin_invalid/,
  );
  assert.throws(
    () => buildMcpAppCsp({ resourceDomains: ["https://*.example.com"] }),
    /mcp_app_csp_origin_invalid/,
  );
});

test("MCP App host enforces zero browser launches, authorization, deduplication, and cancellation", async () => {
  let browserLaunches = 0;
  let toolInvocations = 0;
  let releaseHandoff;
  const host = createMcpAppHost({
    async resolveResource(uri) {
      if (uri === "ui://records/picker")
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
      if (uri === "ui://records/leaked")
        return {
          mimeType: MCP_APPS_MIME_TYPE,
          html: "<script>fetch('ws://127.0.0.1:9222/execution/abcdef0123456789abcdef')</script>",
        };
    },
    async invokeTool({ toolName, args }) {
      toolInvocations += 1;
      return { ok: true, toolName, args };
    },
    async openLiveView({ executionId, profileId, reason }) {
      browserLaunches += 1;
      if (reason === "hold_for_race") {
        await new Promise((resolve) => {
          releaseHandoff = resolve;
        });
      }
      return {
        automationPaused: true,
        executionId: executionId ?? "00000000-0000-4000-8000-000000000010",
        profileId: profileId ?? "prof-1",
      };
    },
  });

  // 1. App-only flow: zero browser launches.
  const app = await host.openInstance({
    userId: "alice",
    taskId: "task-1",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: { items: ["a", "b"] },
  });
  assert.equal(app.surface, "mcp-app");
  assert.equal(app.sandbox, "allow-scripts");
  assert.equal(browserLaunches, 0);

  // 2. Unauthorized tool call rejected.
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "act-unauth",
        toolName: "delete_everything",
        args: {},
      }),
    /mcp_app_tool_unauthorized/,
  );

  // 3. Cross-user access rejected.
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "bob",
        actionId: "act-bob",
        toolName: "confirm_record",
        args: { id: "a" },
      }),
    /mcp_app_unauthorized/,
  );

  // 4. Duplicate action ID rejected so repeated clicks cannot double-submit.
  const first = await host.handleToolCall({
    instanceId: app.instanceId,
    userId: "alice",
    actionId: "act-1",
    toolName: "confirm_record",
    args: { id: "a" },
  });
  assert.equal(first.ok, true);
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "act-1",
        toolName: "confirm_record",
        args: { id: "a" },
      }),
    /mcp_app_duplicate_action/,
  );
  assert.equal(toolInvocations, 1);

  // 5. Secret leak in app HTML blocked.
  await assert.rejects(
    () =>
      host.openInstance({
        userId: "alice",
        taskId: "task-1",
        toolName: "bad_tool",
        toolMeta: { ui: { resourceUri: "ui://records/leaked" } },
        clientCapabilities: supportedClient,
        allowedTools: [],
        initialResult: {},
      }),
    /mcp_app_secret_leak_blocked/,
  );

  // 6. Continuity: app -> Live View -> app preserves task, execution, and Profile.
  const handoff = await host.requestLiveView({
    instanceId: app.instanceId,
    userId: "alice",
    reason: "sign_in",
  });
  assert.equal(browserLaunches, 1);
  assert.equal(handoff.automationPaused, true);

  // Concurrent/duplicate Live View request while handoff is active must be rejected.
  await assert.rejects(
    () =>
      host.requestLiveView({
        instanceId: app.instanceId,
        userId: "alice",
        reason: "sign_in_again",
      }),
    /mcp_app_handoff_in_progress/,
  );

  const returned = host.completeLiveViewHandoff({
    instanceId: app.instanceId,
    userId: "alice",
    handoffId: handoff.handoffId,
    verifiedState: { signedIn: true },
  });
  assert.equal(returned.taskId, "task-1");
  assert.equal(returned.executionId, handoff.executionId);
  assert.equal(returned.profileId, "prof-1");

  // 7. Revocation while requestLiveView is in flight rejects as stale.
  const inflight = host.requestLiveView({
    instanceId: app.instanceId,
    userId: "alice",
    reason: "hold_for_race",
  });
  await assert.rejects(
    () =>
      host.requestLiveView({
        instanceId: app.instanceId,
        userId: "alice",
        reason: "concurrent",
      }),
    /mcp_app_handoff_in_progress/,
  );
  host.cancelTask("task-1");
  releaseHandoff();
  await assert.rejects(() => inflight, /mcp_app_instance_stale/);

  // 8. Cancelled instance rejects subsequent tool calls.
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "act-2",
        toolName: "confirm_record",
        args: { id: "b" },
      }),
    /mcp_app_instance_stale/,
  );
});
