import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import { createServer } from "node:http";
import test from "node:test";
import {
  buildMcpAppCsp,
  createMcpAppHost,
  MCP_APPS_EXTENSION_ID,
  MCP_APPS_MIME_TYPE,
  selectInteractionSurface,
} from "../dist/mcp-apps.js";
import {
  createMcpAppsJsonRpcBridge,
  pickerHtml,
  records,
  runDemo,
} from "../examples/mcp-apps/demo.mjs";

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

test("MCP App host blocks scoped controller CDP URLs, fences pending opens, preserves uncertain actions, bounds concurrency, and validates handoff identity", async () => {
  const scopedUrl =
    "wss://browser.example.com/execution/00000000-0000-4000-8000-000000000010/abcdef0123456789abcdef0123456789";
  let resolveDeferred;
  let toolCalls = 0;
  const pendingReleases = [];

  const host = createMcpAppHost({
    async resolveResource(uri) {
      if (uri === "ui://records/deferred") {
        await new Promise((resolve) => {
          resolveDeferred = resolve;
        });
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Deferred</h1>" };
      }
      if (uri === "ui://records/failing") throw Error("network_down");
      if (uri === "ui://records/picker")
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool({ toolName, args }) {
      toolCalls += 1;
      if (toolName === "flaky_write") throw Error("upstream_timeout");
      if (toolName === "leaking_write") return { cdpUrl: scopedUrl };
      if (toolName === "slow_tool") {
        await new Promise((resolve) => pendingReleases.push(resolve));
        return { ok: true, args };
      }
      return { ok: true };
    },
    async openLiveView({ reason }) {
      if (reason === "wrong_identity") {
        return {
          automationPaused: true,
          executionId: "00000000-0000-4000-8000-000000000099",
          profileId: "other-profile",
        };
      }
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000010",
        profileId: "prof-1",
      };
    },
  });

  // 1. Active-active scoped CDP URL is blocked even on fallback paths.
  await assert.rejects(
    () =>
      host.openInstance({
        userId: "alice",
        taskId: "task-secret",
        toolName: "list_records",
        toolMeta: { ui: { resourceUri: "ui://records/picker" } },
        clientCapabilities: {},
        initialResult: { endpoint: scopedUrl },
      }),
    /mcp_app_secret_leak_blocked/,
  );

  // 2. Cancelling a task while resolveResource is pending fences the open.
  const opening = host.openInstance({
    userId: "alice",
    taskId: "task-cancel-race",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/deferred" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: { items: [] },
  });
  host.cancelTask("task-cancel-race");
  resolveDeferred();
  await assert.rejects(() => opening, /mcp_app_instance_stale/);

  // 3. Rejected resource load preserves structured fallback.
  const loadFallback = await host.openInstance({
    userId: "alice",
    taskId: "task-fallback",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/failing" } },
    clientCapabilities: supportedClient,
    initialResult: { items: ["keep-me"] },
  });
  assert.equal(loadFallback.surface, "text-fallback");
  assert.equal(loadFallback.reason, "app_resource_load_failed");
  assert.deepEqual(loadFallback.fallbackResult, { items: ["keep-me"] });

  // 4. Uncertain / failed tool call & post-write payload rejection never re-run on retry.
  const app = await host.openInstance({
    userId: "alice",
    taskId: "task-2",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["flaky_write", "leaking_write", "slow_tool"],
    executionId: "00000000-0000-4000-8000-000000000010",
    profileId: "prof-1",
    initialResult: { items: [] },
  });
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "lost-1",
        toolName: "flaky_write",
        args: {},
      }),
    /upstream_timeout/,
  );
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "lost-1",
        toolName: "flaky_write",
        args: {},
      }),
    /mcp_app_duplicate_action/,
  );
  assert.equal(toolCalls, 1);

  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "leak-1",
        toolName: "leaking_write",
        args: {},
      }),
    /mcp_app_secret_leak_blocked/,
  );
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "leak-1",
        toolName: "leaking_write",
        args: {},
      }),
    /mcp_app_duplicate_action/,
  );
  assert.equal(toolCalls, 2);

  // 5. Concurrent pending tool calls are bounded per instance.
  const slowCalls = Array.from({ length: 8 }, (_, idx) =>
    host.handleToolCall({
      instanceId: app.instanceId,
      userId: "alice",
      actionId: `slow-${idx}`,
      toolName: "slow_tool",
      args: { idx },
    }),
  );
  await assert.rejects(
    () =>
      host.handleToolCall({
        instanceId: app.instanceId,
        userId: "alice",
        actionId: "slow-overflow",
        toolName: "slow_tool",
        args: {},
      }),
    /mcp_app_pending_limit_exceeded/,
  );
  for (const release of pendingReleases) release();
  await Promise.all(slowCalls);

  // 6. Handoff that alters bound executionId/profileId is rejected without mutating instance.
  await assert.rejects(
    () =>
      host.requestLiveView({
        instanceId: app.instanceId,
        userId: "alice",
        reason: "wrong_identity",
      }),
    /mcp_app_handoff_identity_mismatch/,
  );
  const validHandoff = await host.requestLiveView({
    instanceId: app.instanceId,
    userId: "alice",
    reason: "sign_in",
  });
  assert.equal(validHandoff.executionId, "00000000-0000-4000-8000-000000000010");
  assert.equal(validHandoff.profileId, "prof-1");
});

test("sandboxed picker UI example renders records, posts selection through host bridge, and updates DOM with zero browser launches", async () => {
  const result = await runDemo();
  assert.equal(result.appOnlyBrowserLaunches, 0);
  assert.equal(result.renderedStatus, "Confirmed: Quarterly Report");
  assert.equal(result.fallbackSurface, "text-fallback");
  assert.equal(result.continuity.verifiedState.signedIn, true);
});

test("MCP App host returns text-fallback on invalid CSP and revokes orphaned Live View handoffs on cancel or identity mismatch", async () => {
  const revoked = [];
  let releasePendingOpen;
  let capturedSignal;
  const host = createMcpAppHost({
    async resolveResource(uri) {
      if (uri === "ui://records/bad-csp")
        return {
          mimeType: MCP_APPS_MIME_TYPE,
          html: "<h1>Blocked</h1>",
          csp: { connectDomains: ["https://*.example.com"] },
        };
      if (uri === "ui://records/picker")
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView({ reason, signal }) {
      capturedSignal = signal;
      if (reason === "mismatch") {
        return {
          automationPaused: true,
          executionId: "00000000-0000-4000-8000-000000000099",
          profileId: "wrong-profile",
          viewerHandle: "vh-mismatch",
        };
      }
      if (reason === "cancel_inflight") {
        await new Promise((resolve) => {
          releasePendingOpen = resolve;
        });
        return {
          automationPaused: true,
          executionId: "00000000-0000-4000-8000-000000000010",
          profileId: "prof-1",
          viewerHandle: "vh-cancelled",
        };
      }
      return { automationPaused: true };
    },
    revokeLiveView(details) {
      revoked.push(details);
    },
  });

  // Invalid CSP must preserve structured fallback without registering an instance.
  const cspFallback = await host.openInstance({
    userId: "alice",
    taskId: "task-csp",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/bad-csp" } },
    clientCapabilities: supportedClient,
    initialResult: { items: ["safe-record"] },
  });
  assert.equal(cspFallback.surface, "text-fallback");
  assert.equal(cspFallback.reason, "app_csp_invalid");
  assert.deepEqual(cspFallback.fallbackResult, { items: ["safe-record"] });

  const app = await host.openInstance({
    userId: "alice",
    taskId: "task-revoke",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    executionId: "00000000-0000-4000-8000-000000000010",
    profileId: "prof-1",
    initialResult: { items: [] },
  });

  // Identity mismatch revokes the orphaned viewer handle.
  await assert.rejects(
    () =>
      host.requestLiveView({
        instanceId: app.instanceId,
        userId: "alice",
        reason: "mismatch",
      }),
    /mcp_app_handoff_identity_mismatch/,
  );
  assert.equal(revoked.length, 1);
  assert.equal(revoked[0].viewerHandle, "vh-mismatch");
  assert.equal(revoked[0].reason, "handoff_identity_mismatch");

  // Task cancellation while openLiveView is in flight aborts its signal and revokes the orphaned viewer.
  const inflight = host.requestLiveView({
    instanceId: app.instanceId,
    userId: "alice",
    reason: "cancel_inflight",
  });
  host.cancelTask("task-revoke");
  assert.equal(capturedSignal.aborted, true);
  releasePendingOpen();
  await assert.rejects(() => inflight, /mcp_app_instance_stale/);
  assert.equal(revoked.length, 2);
  assert.equal(revoked[1].viewerHandle, "vh-cancelled");
  assert.equal(revoked[1].reason, "instance_revoked");

  // Cancellation AFTER requestLiveView resolves must abort its signal and revoke exactly once.
  const openSignals = [];
  const activeRevoked = [];
  const activeHost = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView({ reason, signal }) {
      openSignals.push(signal);
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000010",
        profileId: "prof-1",
        viewerHandle: `vh-${reason}`,
      };
    },
    revokeLiveView(details) {
      activeRevoked.push(details);
    },
  });

  const appCancel = await activeHost.openInstance({
    userId: "alice",
    taskId: "task-post-open-cancel",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    initialResult: {},
  });
  await activeHost.requestLiveView({
    instanceId: appCancel.instanceId,
    userId: "alice",
    reason: "after-open-cancel",
  });
  assert.equal(openSignals[0].aborted, false);
  await activeHost.cancelTask("task-post-open-cancel");
  await activeHost.cancelTask("task-post-open-cancel");
  assert.equal(openSignals[0].aborted, true);
  assert.equal(activeRevoked.length, 1);
  assert.equal(activeRevoked[0].viewerHandle, "vh-after-open-cancel");
  assert.equal(activeRevoked[0].reason, "task_cancelled");

  const appRevoke = await activeHost.openInstance({
    userId: "alice",
    taskId: "task-post-open-revoke",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    initialResult: {},
  });
  await activeHost.requestLiveView({
    instanceId: appRevoke.instanceId,
    userId: "alice",
    reason: "after-open-revoke",
  });
  assert.equal(openSignals[1].aborted, false);
  await activeHost.revokeInstance(appRevoke.instanceId);
  await activeHost.revokeInstance(appRevoke.instanceId);
  assert.equal(openSignals[1].aborted, true);
  assert.equal(activeRevoked.length, 2);
  assert.equal(activeRevoked[1].viewerHandle, "vh-after-open-revoke");
  assert.equal(activeRevoked[1].reason, "instance_revoked");

  // Two-instance task cancellation isolates sync throws and async rejections,
  // invalidates both instances locally first, and exposes unconfirmed cleanup failures.
  for (const mode of ["sync", "async"]) {
    const called = [];
    const flakyHost = createMcpAppHost({
      async resolveResource() {
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
      },
      async invokeTool() {
        return { ok: true };
      },
      async openLiveView({ reason }) {
        return {
          automationPaused: true,
          executionId: "00000000-0000-4000-8000-000000000010",
          profileId: "prof-1",
          viewerHandle: `vh-${mode}-${reason}`,
        };
      },
      revokeLiveView(details) {
        called.push(details.viewerHandle);
        if (details.viewerHandle.endsWith("-first")) {
          if (mode === "sync") throw Error("sync_revoke_failed");
          return Promise.reject(Error("async_revoke_failed"));
        }
      },
    });
    const taskId = `task-multi-${mode}`;
    const first = await flakyHost.openInstance({
      userId: "alice",
      taskId,
      toolName: "list_records",
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
      clientCapabilities: supportedClient,
      allowedTools: ["confirm_record"],
      initialResult: {},
    });
    const second = await flakyHost.openInstance({
      userId: "alice",
      taskId,
      toolName: "list_records",
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
      clientCapabilities: supportedClient,
      allowedTools: ["confirm_record"],
      initialResult: {},
    });
    await flakyHost.requestLiveView({
      instanceId: first.instanceId,
      userId: "alice",
      reason: "first",
    });
    await flakyHost.requestLiveView({
      instanceId: second.instanceId,
      userId: "alice",
      reason: "second",
    });

    const outcome = await flakyHost.cancelTask(taskId);
    assert.equal(outcome.cancelled, 2);
    assert.equal(outcome.cleanupFailures.length, 1);
    assert.equal(outcome.cleanupFailures[0].instanceId, first.instanceId);
    assert.equal(outcome.cleanupFailures[0].viewerHandle, `vh-${mode}-first`);
    assert.match(
      outcome.cleanupFailures[0].error.message,
      new RegExp(`${mode}_revoke_failed`),
    );
    assert.deepEqual(called, [`vh-${mode}-first`, `vh-${mode}-second`]);

    for (const inst of [first, second]) {
      await assert.rejects(
        () =>
          flakyHost.handleToolCall({
            instanceId: inst.instanceId,
            userId: "alice",
            actionId: `after-cancel-${inst.instanceId}`,
            toolName: "confirm_record",
            args: {},
          }),
        /mcp_app_instance_stale/,
      );
    }
  }

  // Abort listener on the first instance must not be able to dispatch a tool on a sibling instance.
  let siblingToolCalls = 0;
  let siblingAttempt;
  let secondInstanceId;
  const abortOrderHost = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      siblingToolCalls += 1;
      return { ok: true };
    },
    async openLiveView({ reason, signal }) {
      if (reason === "first") {
        signal.addEventListener("abort", () => {
          siblingAttempt = abortOrderHost.handleToolCall({
            instanceId: secondInstanceId,
            userId: "alice",
            actionId: "from-abort-listener",
            toolName: "confirm_record",
            args: {},
          });
        });
      }
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000010",
        profileId: "prof-1",
        viewerHandle: `vh-${reason}`,
      };
    },
  });
  const abortFirst = await abortOrderHost.openInstance({
    userId: "alice",
    taskId: "task-abort-order",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: {},
  });
  const abortSecond = await abortOrderHost.openInstance({
    userId: "alice",
    taskId: "task-abort-order",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: {},
  });
  secondInstanceId = abortSecond.instanceId;
  await abortOrderHost.requestLiveView({
    instanceId: abortFirst.instanceId,
    userId: "alice",
    reason: "first",
  });
  await abortOrderHost.cancelTask("task-abort-order");
  await assert.rejects(() => siblingAttempt, /mcp_app_instance_stale/);
  assert.equal(siblingToolCalls, 0);

  // Deferred openLiveView cancelled before resolving: bounded timeout reports unconfirmed
  // cleanup and exposes a settled promise that carries the late revokeLiveView failure.
  let releaseDeferredOpen;
  const lateHost = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView() {
      await new Promise((resolve) => {
        releaseDeferredOpen = resolve;
      });
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000010",
        profileId: "prof-1",
        viewerHandle: "vh-late-orphan",
      };
    },
    async revokeLiveView() {
      throw Error("late_revoke_failed");
    },
  });
  const lateApp = await lateHost.openInstance({
    userId: "alice",
    taskId: "task-late-cleanup",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    initialResult: {},
  });
  const lateRequest = lateHost.requestLiveView({
    instanceId: lateApp.instanceId,
    userId: "alice",
    reason: "deferred",
  });
  const cancelOutcome = await lateHost.cancelTask("task-late-cleanup", {
    cleanupTimeoutMs: 25,
  });
  assert.equal(cancelOutcome.cancelled, 1);
  assert.equal(cancelOutcome.cleanupFailures.length, 1);
  assert.equal(cancelOutcome.cleanupFailures[0].unconfirmed, true);
  assert.match(
    cancelOutcome.cleanupFailures[0].error.message,
    /mcp_app_cleanup_unconfirmed/,
  );
  releaseDeferredOpen();
  await assert.rejects(() => lateRequest, /mcp_app_instance_stale/);
  const lateFailure = await cancelOutcome.cleanupFailures[0].settled;
  assert.equal(lateFailure.viewerHandle, "vh-late-orphan");
  assert.match(lateFailure.error.message, /late_revoke_failed/);

  // Active viewer revocation must also obey cleanupTimeoutMs for both cancelTask and revokeInstance,
  // retaining the known viewerHandle and exposing late callback rejections via settled.
  for (const entryPoint of ["cancelTask", "revokeInstance"]) {
    let rejectRevoke;
    const stalledHost = createMcpAppHost({
      async resolveResource() {
        return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
      },
      async invokeTool() {
        return { ok: true };
      },
      async openLiveView() {
        return {
          automationPaused: true,
          executionId: "00000000-0000-4000-8000-000000000010",
          profileId: "prof-1",
          viewerHandle: `vh-stalled-${entryPoint}`,
        };
      },
      revokeLiveView() {
        return new Promise((_resolve, reject) => {
          rejectRevoke = reject;
        });
      },
    });
    const taskId = `task-stalled-${entryPoint}`;
    const inst = await stalledHost.openInstance({
      userId: "alice",
      taskId,
      toolName: "list_records",
      toolMeta: { ui: { resourceUri: "ui://records/picker" } },
      clientCapabilities: supportedClient,
      initialResult: {},
    });
    await stalledHost.requestLiveView({
      instanceId: inst.instanceId,
      userId: "alice",
      reason: "sign_in",
    });

    const outcome =
      entryPoint === "cancelTask"
        ? await stalledHost.cancelTask(taskId, { cleanupTimeoutMs: 25 })
        : await stalledHost.revokeInstance(inst.instanceId, {
            cleanupTimeoutMs: 25,
          });
    assert.equal(outcome.cleanupFailures.length, 1);
    assert.equal(outcome.cleanupFailures[0].unconfirmed, true);
    assert.equal(outcome.cleanupFailures[0].viewerHandle, `vh-stalled-${entryPoint}`);
    assert.match(
      outcome.cleanupFailures[0].error.message,
      /mcp_app_cleanup_unconfirmed/,
    );
    rejectRevoke(Error(`stalled_${entryPoint}_rejected`));
    const settled = await outcome.cleanupFailures[0].settled;
    assert.equal(settled.viewerHandle, `vh-stalled-${entryPoint}`);
    assert.match(settled.error.message, new RegExp(`stalled_${entryPoint}_rejected`));
  }

  // Completed handoffs must still be aborted and revoked on later task cancellation.
  let completedSignal;
  const completedRevocations = [];
  const retainedHost = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView({ signal }) {
      completedSignal = signal;
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000011",
        profileId: "prof-1",
        viewerHandle: "vh-completed-retained",
      };
    },
    async revokeLiveView(request) {
      completedRevocations.push(request);
    },
  });
  const retainedInst = await retainedHost.openInstance({
    userId: "alice",
    taskId: "task-retained-viewer",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    initialResult: {},
  });
  const openedHandoff = await retainedHost.requestLiveView({
    instanceId: retainedInst.instanceId,
    userId: "alice",
    reason: "sign_in",
  });
  retainedHost.completeLiveViewHandoff({
    instanceId: retainedInst.instanceId,
    userId: "alice",
    handoffId: openedHandoff.handoffId,
    verifiedState: { signedIn: true },
  });
  assert.equal(completedSignal.aborted, false);
  const retainedCancel = await retainedHost.cancelTask("task-retained-viewer");
  assert.equal(retainedCancel.cancelled, 1);
  assert.deepEqual(retainedCancel.cleanupFailures, []);
  assert.equal(completedSignal.aborted, true);
  assert.equal(completedRevocations.length, 1);
  assert.equal(completedRevocations[0].viewerHandle, "vh-completed-retained");
  assert.equal(completedRevocations[0].reason, "task_cancelled");

  // Failed handoffs must bound orphaned viewer cleanup and surface failures both to the caller and on later cancellation.
  let rejectOrphanRevoke;
  const failedCleanupHost = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView() {
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000099",
        profileId: "prof-wrong",
        viewerHandle: "vh-mismatch-stalled",
      };
    },
    revokeLiveView() {
      return new Promise((_resolve, reject) => {
        rejectOrphanRevoke = reject;
      });
    },
  });
  const mismatchInst = await failedCleanupHost.openInstance({
    userId: "alice",
    taskId: "task-failed-handoff-cleanup",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    executionId: "00000000-0000-4000-8000-000000000012",
    profileId: "prof-1",
    initialResult: {},
  });
  let mismatchError;
  try {
    await failedCleanupHost.requestLiveView({
      instanceId: mismatchInst.instanceId,
      userId: "alice",
      reason: "sign_in",
      cleanupTimeoutMs: 25,
    });
  } catch (error) {
    mismatchError = error;
  }
  assert.match(mismatchError?.message ?? "", /mcp_app_handoff_identity_mismatch/);
  assert.equal(mismatchError?.cleanupFailure?.unconfirmed, true);
  assert.equal(mismatchError?.cleanupFailure?.viewerHandle, "vh-mismatch-stalled");
  const failedCancel = await failedCleanupHost.cancelTask(
    "task-failed-handoff-cleanup",
  );
  assert.equal(failedCancel.cancelled, 1);
  assert.equal(failedCancel.cleanupFailures.length, 1);
  assert.equal(failedCancel.cleanupFailures[0].viewerHandle, "vh-mismatch-stalled");
  assert.equal(failedCancel.cleanupFailures[0].unconfirmed, true);
  rejectOrphanRevoke(Error("orphan_revoke_late_failure"));
  const orphanSettled = await mismatchError.cleanupFailure.settled;
  assert.equal(orphanSettled.viewerHandle, "vh-mismatch-stalled");
  assert.match(orphanSettled.error.message, /orphan_revoke_late_failure/);
});

test("createMcpAppsJsonRpcBridge replies with sanitized JSON-RPC error on tool call failure", async () => {
  let failMessage = "record_locked";
  const host = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: pickerHtml };
    },
    async invokeTool() {
      throw Error(failMessage);
    },
  });
  const opened = await host.openInstance({
    userId: "alice",
    taskId: "task-rpc-error",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: { records },
  });
  const replies = [];
  const bridge = createMcpAppsJsonRpcBridge({
    host,
    instanceId: opened.instanceId,
    userId: "alice",
    initialRecords: records,
    sendToApp: (msg) => replies.push(msg),
  });
  await bridge({ jsonrpc: "2.0", id: 1, method: "ui/initialize", params: {} });
  await bridge({ jsonrpc: "2.0", method: "ui/notifications/initialized", params: {} });
  await bridge({
    jsonrpc: "2.0",
    id: 2,
    method: "tools/call",
    params: { name: "confirm_record", arguments: { recordId: "rec-1" } },
  });
  const errorReply = replies.find((msg) => msg.id === 2);
  assert.equal(errorReply?.error?.code, -32000);
  assert.match(errorReply?.error?.message ?? "", /record_locked/);

  // Tool errors containing CDP or viewer credentials must never leak back to the app.
  failMessage =
    "upstream failed at ws://127.0.0.1:9222/devtools/browser/12345678-1234-4123-8123-123456789abc";
  await bridge({
    jsonrpc: "2.0",
    id: 3,
    method: "tools/call",
    params: { name: "confirm_record", arguments: { recordId: "rec-2" } },
  });
  const sanitizedReply = replies.find((msg) => msg.id === 3);
  assert.equal(sanitizedReply?.error?.code, -32000);
  assert.equal(sanitizedReply?.error?.message, "mcp_app_secret_leak_blocked");
  assert.doesNotMatch(sanitizedReply?.error?.message ?? "", /devtools\/browser/);

  // Direct bridge sanitization also blocks raw credential errors from custom host implementations.
  const rawBridgeReplies = [];
  const rawBridge = createMcpAppsJsonRpcBridge({
    host: {
      async handleToolCall() {
        throw Error(
          "viewer https://host.example/view#0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        );
      },
    },
    instanceId: "inst-raw",
    userId: "alice",
    initialRecords: records,
    sendToApp: (msg) => rawBridgeReplies.push(msg),
  });
  await rawBridge({ jsonrpc: "2.0", id: 1, method: "ui/initialize", params: {} });
  await rawBridge({
    jsonrpc: "2.0",
    method: "ui/notifications/initialized",
    params: {},
  });
  await rawBridge({
    jsonrpc: "2.0",
    id: 2,
    method: "tools/call",
    params: { name: "confirm_record", arguments: { recordId: "rec-1" } },
  });
  assert.equal(
    rawBridgeReplies.find((msg) => msg.id === 2)?.error?.message,
    "tool_call_failed",
  );
});

test("MCP App host bounds retained handoffs and failed cleanup records per instance", async () => {
  let handoffSeq = 0;
  const host = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: "<h1>Picker</h1>" };
    },
    async invokeTool() {
      return { ok: true };
    },
    async openLiveView() {
      handoffSeq += 1;
      return {
        automationPaused: true,
        executionId: "00000000-0000-4000-8000-000000000020",
        profileId: "prof-1",
        viewerHandle: `vh-${handoffSeq}`,
      };
    },
    async revokeLiveView() {},
  });
  const inst = await host.openInstance({
    userId: "alice",
    taskId: "task-handoff-cap",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    initialResult: {},
  });
  for (let i = 0; i < 32; i++) {
    const h = await host.requestLiveView({
      instanceId: inst.instanceId,
      userId: "alice",
      reason: "sign_in",
    });
    host.completeLiveViewHandoff({
      instanceId: inst.instanceId,
      userId: "alice",
      handoffId: h.handoffId,
      verifiedState: { step: i },
    });
  }
  await assert.rejects(
    () =>
      host.requestLiveView({
        instanceId: inst.instanceId,
        userId: "alice",
        reason: "sign_in",
      }),
    /mcp_app_handoff_limit_exceeded/,
  );
  await host.cancelTask("task-handoff-cap");
});

const localChrome =
  process.env.CHROME_EXECUTABLE ??
  [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/chromium",
    "/usr/bin/google-chrome",
  ].find((candidate) => existsSync(candidate));

test("pickerHtml initializes and executes tools/call inside a real sandboxed Chromium iframe", {
  skip: !localChrome,
}, async (t) => {
  const { chromium } = await import("playwright-core");
  const browser = await chromium.launch({
    executablePath: localChrome,
    headless: true,
  });
  t.after(() => browser.close());

  const host = createMcpAppHost({
    async resolveResource() {
      return { mimeType: MCP_APPS_MIME_TYPE, html: pickerHtml };
    },
    async invokeTool({ args }) {
      const match = records.find((item) => item.id === args.recordId);
      return { confirmed: true, record: match };
    },
  });
  const opened = await host.openInstance({
    userId: "alice",
    taskId: "task-iframe",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: { records },
  });
  const hostServer = createServer((_req, res) => {
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    res.end(`<!doctype html>
      <html><body>
        <iframe id="app" sandbox="allow-scripts"></iframe>
        <script>
          window.addEventListener("message", (event) => {
            window.__hostBridge(event.data);
          });
        </script>
      </body></html>`);
  });
  await new Promise((resolve) => hostServer.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise((resolve) => hostServer.close(resolve)));
  const { port } = hostServer.address();

  const page = await browser.newPage();
  const methods = [];
  const bridge = createMcpAppsJsonRpcBridge({
    host,
    instanceId: opened.instanceId,
    userId: "alice",
    initialRecords: records,
    sendToApp: (reply) => {
      page.evaluate((payload) => {
        document.querySelector("iframe").contentWindow.postMessage(payload, "*");
      }, reply);
    },
  });
  await page.exposeFunction("__hostBridge", async (msg) => {
    methods.push(msg?.method);
    await bridge(msg);
  });
  await page.goto(`http://127.0.0.1:${port}/`);
  await page.evaluate((html) => {
    document.getElementById("app").srcdoc = html;
  }, opened.html);

  const frame = page.frameLocator("#app");
  await frame.locator("button", { hasText: "Quarterly Report" }).waitFor();
  await frame.locator("button", { hasText: "Quarterly Report" }).click();
  await frame.locator("#status", { hasText: "Confirmed: Quarterly Report" }).waitFor();
  assert.deepEqual(methods, [
    "ui/initialize",
    "ui/notifications/initialized",
    "tools/call",
  ]);
});
