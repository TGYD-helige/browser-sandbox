import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import vm from "node:vm";
import {
  assertSafeAppPayload,
  createMcpAppHost,
  MCP_APPS_EXTENSION_ID,
  MCP_APPS_MIME_TYPE,
} from "../../dist/mcp-apps.js";

export const MCP_APPS_PROTOCOL_VERSION = "2026-01-26";

export const records = [
  { id: "rec-1", title: "Quarterly Report", requiresSignIn: false },
  { id: "rec-2", title: "Partner Portal Export", requiresSignIn: true },
];

// Working sandboxed picker UI speaking the standard MCP Apps JSON-RPC 2.0 bridge:
// ui/initialize -> ui/notifications/initialized -> ui/notifications/tool-result -> tools/call.
export const pickerHtml = `<!doctype html>
<html lang="en">
<body>
  <h1>Select a record</h1>
  <ul id="records"></ul>
  <p id="status" role="status"></p>
  <script>
    const list = document.getElementById("records");
    const status = document.getElementById("status");
    let nextId = 2;
    const pendingCalls = new Map();

    function renderRecords(items) {
      list.replaceChildren(...items.map((rec) => {
        const li = document.createElement("li");
        const btn = document.createElement("button");
        btn.type = "button";
        btn.textContent = rec.title;
        btn.onclick = () => {
          btn.disabled = true;
          const id = nextId++;
          pendingCalls.set(id, rec);
          window.parent.postMessage({
            jsonrpc: "2.0",
            id,
            method: "tools/call",
            params: {
              name: "confirm_record",
              arguments: { recordId: rec.id },
            },
          }, "*");
        };
        li.append(btn);
        return li;
      }));
    }

    window.addEventListener("message", (event) => {
      const msg = event.data;
      if (msg?.jsonrpc !== "2.0") return;
      if (msg.id === 1 && msg.result) {
        window.parent.postMessage({
          jsonrpc: "2.0",
          method: "ui/notifications/initialized",
          params: {},
        }, "*");
        return;
      }
      if (msg.method === "ui/notifications/tool-result") {
        const items = msg.params?.structuredContent?.records ?? msg.params?.records;
        if (Array.isArray(items)) renderRecords(items);
        return;
      }
      if (pendingCalls.has(msg.id)) {
        pendingCalls.delete(msg.id);
        if (msg.error) {
          status.textContent = "Failed: " + (msg.error.message || "tool_call_failed");
          return;
        }
        const data = msg.result?.structuredContent ?? msg.result;
        if (data?.confirmed && data.record) {
          status.textContent = "Confirmed: " + data.record.title;
        }
      }
    });

    window.parent.postMessage({
      jsonrpc: "2.0",
      id: 1,
      method: "ui/initialize",
      params: {
        protocolVersion: "${MCP_APPS_PROTOCOL_VERSION}",
        appInfo: { name: "record-picker", version: "1.0.0" },
        appCapabilities: {},
      },
    }, "*");
  </script>
</body>
</html>`;

/**
 * Standard MCP Apps JSON-RPC 2.0 host-side message handler backed by createMcpAppHost.
 */
export function createMcpAppsJsonRpcBridge({
  host,
  instanceId,
  userId,
  initialRecords,
  sendToApp,
}) {
  let initialized = false;
  return async function onAppMessage(msg) {
    if (msg?.jsonrpc !== "2.0") return;
    if (msg.method === "ui/initialize") {
      sendToApp({
        jsonrpc: "2.0",
        id: msg.id,
        result: {
          protocolVersion: MCP_APPS_PROTOCOL_VERSION,
          hostInfo: { name: "browser-sandbox-example", version: "1.0.0" },
          hostCapabilities: { serverTools: {} },
        },
      });
      return;
    }
    if (msg.method === "ui/notifications/initialized") {
      initialized = true;
      sendToApp({
        jsonrpc: "2.0",
        method: "ui/notifications/tool-result",
        params: {
          structuredContent: { records: initialRecords },
          content: [{ type: "text", text: `${initialRecords.length} records` }],
        },
      });
      return;
    }
    if (msg.method === "tools/call") {
      assert.ok(initialized, "App must complete ui/initialize before tools/call");
      try {
        const result = await host.handleToolCall({
          instanceId,
          userId,
          actionId: `rpc-${msg.id}`,
          toolName: msg.params?.name,
          args: msg.params?.arguments,
        });
        sendToApp({
          jsonrpc: "2.0",
          id: msg.id,
          result: {
            structuredContent: result,
            content: [{ type: "text", text: JSON.stringify(result) }],
          },
        });
      } catch (error) {
        let message = error instanceof Error ? error.message : "tool_call_failed";
        try {
          assertSafeAppPayload(message);
        } catch {
          message = "tool_call_failed";
        }
        sendToApp({
          jsonrpc: "2.0",
          id: msg.id,
          error: {
            code: -32000,
            message,
          },
        });
      }
    }
  };
}

/**
 * Executes the pickerHtml inline script in a sandboxed VM + DOM environment for
 * headless Node runs without a browser binary.
 */
export function runSandboxedPickerBridge({ html, onParentMessage }) {
  const scriptMatch = html.match(/<script>([\s\S]*?)<\/script>/);
  assert.ok(scriptMatch, "pickerHtml must include an inline script");
  const makeNode = (tag) => ({
    tag,
    children: [],
    textContent: "",
    disabled: false,
    onclick: null,
    append(...nodes) {
      this.children.push(...nodes);
    },
    replaceChildren(...nodes) {
      this.children = [...nodes];
    },
  });
  const nodes = { records: makeNode("ul"), status: makeNode("p") };
  const listeners = [];
  const posted = [];
  const context = vm.createContext({
    document: {
      getElementById: (id) => nodes[id],
      createElement: (tag) => makeNode(tag),
    },
    window: {
      addEventListener(type, fn) {
        if (type === "message") listeners.push(fn);
      },
      parent: {
        postMessage(data) {
          posted.push(Promise.resolve().then(() => onParentMessage(data)));
        },
      },
    },
  });
  vm.runInContext(scriptMatch[1], context);
  const sendToApp = (data) => {
    for (const fn of listeners) fn({ data });
  };
  return {
    nodes,
    sendToApp,
    async flushPosted() {
      while (posted.length) {
        await Promise.all(posted.splice(0));
      }
    },
  };
}

export async function runDemo() {
  let browserLaunches = 0;
  const host = createMcpAppHost({
    async resolveResource(uri) {
      if (uri === "ui://records/picker")
        return { mimeType: MCP_APPS_MIME_TYPE, html: pickerHtml };
    },
    async invokeTool({ toolName, args }) {
      if (toolName === "confirm_record") {
        const match = records.find((item) => item.id === args.recordId);
        if (!match) throw Error("record_not_found");
        return { confirmed: true, record: match };
      }
      throw Error("unexpected_tool");
    },
    async openLiveView({ executionId, profileId }) {
      browserLaunches += 1;
      return {
        automationPaused: true,
        executionId: executionId ?? "00000000-0000-4000-8000-000000000099",
        profileId: profileId ?? "partner-profile",
      };
    },
  });

  const supportedClient = {
    extensions: {
      [MCP_APPS_EXTENSION_ID]: { mimeTypes: [MCP_APPS_MIME_TYPE] },
    },
  };

  // 1. App-only flow over standard MCP Apps JSON-RPC 2.0: zero browser launches.
  const opened = await host.openInstance({
    userId: "user-1",
    taskId: "task-1",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: supportedClient,
    allowedTools: ["confirm_record"],
    initialResult: { records },
  });
  assert.equal(opened.surface, "mcp-app");
  assert.equal(browserLaunches, 0);

  const sandbox = runSandboxedPickerBridge({
    html: opened.html,
    onParentMessage: (msg) => onAppMessage(msg),
  });
  const onAppMessage = createMcpAppsJsonRpcBridge({
    host,
    instanceId: opened.instanceId,
    userId: "user-1",
    initialRecords: records,
    sendToApp: (msg) => sandbox.sendToApp(msg),
  });
  await sandbox.flushPosted();
  assert.equal(sandbox.nodes.records.children.length, 2);
  const firstButton = sandbox.nodes.records.children[0].children[0];
  assert.equal(firstButton.textContent, "Quarterly Report");
  firstButton.onclick();
  await sandbox.flushPosted();
  assert.equal(sandbox.nodes.status.textContent, "Confirmed: Quarterly Report");
  assert.equal(browserLaunches, 0);

  // 2. Unsupported client falls back cleanly with structured data.
  const fallback = await host.openInstance({
    userId: "user-1",
    taskId: "task-1",
    toolName: "list_records",
    toolMeta: { ui: { resourceUri: "ui://records/picker" } },
    clientCapabilities: {},
    allowedTools: ["confirm_record"],
    initialResult: { records },
  });
  assert.equal(fallback.surface, "text-fallback");
  assert.deepEqual(fallback.fallbackResult, { records });

  // 3. Continuity contract: app -> Live View -> app on the same task (simulated host callback).
  const handoff = await host.requestLiveView({
    instanceId: opened.instanceId,
    userId: "user-1",
    reason: "sign_in_required",
  });
  assert.equal(handoff.automationPaused, true);
  assert.equal(browserLaunches, 1);

  const resumed = host.completeLiveViewHandoff({
    instanceId: opened.instanceId,
    userId: "user-1",
    handoffId: handoff.handoffId,
    verifiedState: { signedIn: true, origin: "https://partner.example.com" },
  });
  assert.equal(resumed.surface, "mcp-app");
  assert.equal(resumed.executionId, handoff.executionId);
  assert.equal(resumed.profileId, handoff.profileId);

  return {
    appOnlyBrowserLaunches: 0,
    renderedStatus: sandbox.nodes.status.textContent,
    fallbackSurface: fallback.surface,
    continuity: {
      taskId: resumed.taskId,
      executionId: resumed.executionId,
      profileId: resumed.profileId,
      verifiedState: resumed.verifiedState,
    },
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  console.log(JSON.stringify(await runDemo(), null, 2));
}
