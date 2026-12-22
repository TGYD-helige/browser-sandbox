# MCP Apps optional adapter

This optional adapter (`@amaster.ai/browser-sandbox/mcp-apps`, source in [src/mcp-apps.ts](../../src/mcp-apps.ts)) provides the host-side mediation contract for [MCP Apps](https://modelcontextprotocol.io/extensions/apps/overview) without coupling MCP protocol or UI hosting logic into the core CDP runtime.

## Responsibilities

- Negotiate client support via `extensions["io.modelcontextprotocol/ui"].mimeTypes` containing `text/html;profile=mcp-app`.
- Select between `live-view` (real third-party web pages), `mcp-app` (tool-supplied `ui://` resource), and `text-fallback` (when MCP Apps is unsupported, blocked, or invalid).
- Keep app-only flows browser-free: opening an MCP App never allocates a browser worker.
- Bind each app instance to its authorized `userId`, `taskId`, and explicit `allowedTools`, build strict CSP headers, block leaked CDP/viewer credentials, and deduplicate pending/completed action IDs.
- Mediate `app -> Live View -> app` continuity by asking the trusted host to pause automation and open Live View for the existing execution, then returning verified state to the same task.

## Runnable example

```sh
node examples/mcp-apps/demo.mjs
```
