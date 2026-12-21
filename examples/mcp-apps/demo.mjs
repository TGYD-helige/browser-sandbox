import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";
import vm from "node:vm";
import {
  createMcpAppHost,
  MCP_APPS_EXTENSION_ID,
  MCP_APPS_MIME_TYPE,
} from "../../adapters/mcp-apps/index.mjs";

export const records = [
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

/**
 * Runs the sandboxed pickerHtml script against a minimal DOM + postMessage
 * host bridge so both the demo and unit tests execute the actual UI script.
 */
export async function runSandboxedPickerBridge({ html, onParentMessage }) {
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
      await Promise.all(posted.splice(0));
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

  // 1. App-only flow: execute the actual pickerHtml script over the host bridge with zero browser launches.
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

  const sandbox = await runSandboxedPickerBridge({
    html: opened.html,
    async onParentMessage(msg) {
      if (msg.type === "mcp-app:tool-call") {
        const result = await host.handleToolCall({
          instanceId: opened.instanceId,
          userId: "user-1",
          actionId: msg.actionId,
          toolName: msg.toolName,
          args: msg.args,
        });
        sandbox.sendToApp({ type: "mcp-app:tool-result", result });
      }
    },
  });
  sandbox.sendToApp({ type: "mcp-app:init", records });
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

  // 3. Continuity contract: app -> Live View -> app on the same task.
  // Note: real browser page verification on handback is exercised by the Live View integration tests.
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
