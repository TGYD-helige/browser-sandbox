import assert from "node:assert/strict";
import {
  createMcpAppHost,
  MCP_APPS_EXTENSION_ID,
  MCP_APPS_MIME_TYPE,
} from "../../adapters/mcp-apps/index.mjs";

let browserLaunches = 0;
const records = [
  { id: "rec-1", title: "Quarterly Report", requiresSignIn: false },
  { id: "rec-2", title: "Partner Portal Export", requiresSignIn: true },
];

// Working sandboxed picker UI: renders records sent from the host, posts a
// confirm_record tool call over the host bridge, and renders the confirmation.
export const pickerHtml = `<!doctype html>
<html lang="en">
<body>
  <h1>Select a record</h1>
  <ul id="records"></ul>
  <p id="status" role="status"></p>
  <script>
    const list = document.getElementById("records");
    const status = document.getElementById("status");
    window.addEventListener("message", (event) => {
      const msg = event.data || {};
      if (msg.type === "mcp-app:init" && Array.isArray(msg.records)) {
        list.replaceChildren(...msg.records.map((rec) => {
          const li = document.createElement("li");
          const btn = document.createElement("button");
          btn.type = "button";
          btn.textContent = rec.title;
          btn.onclick = () => {
            btn.disabled = true;
            window.parent.postMessage({
              type: "mcp-app:tool-call",
              actionId: "confirm-" + rec.id,
              toolName: "confirm_record",
              args: { recordId: rec.id },
            }, "*");
          };
          li.append(btn);
          return li;
        }));
      } else if (msg.type === "mcp-app:tool-result" && msg.result?.confirmed) {
        status.textContent = "Confirmed: " + msg.result.record.title;
      }
    });
  </script>
</body>
</html>`;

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

// 1. App-only flow: zero browser launches.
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

const confirmed = await host.handleToolCall({
  instanceId: opened.instanceId,
  userId: "user-1",
  actionId: "confirm-rec-1",
  toolName: "confirm_record",
  args: { recordId: "rec-1" },
});
assert.equal(confirmed.confirmed, true);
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

// 3. Continuity: app -> Live View -> app on the same task (simulated host callback).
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

console.log(
  JSON.stringify(
    {
      appOnlyBrowserLaunches: 0,
      fallbackSurface: fallback.surface,
      continuity: {
        taskId: resumed.taskId,
        executionId: resumed.executionId,
        profileId: resumed.profileId,
        verifiedState: resumed.verifiedState,
      },
    },
    null,
    2,
  ),
);
