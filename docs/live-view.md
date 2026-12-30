# Live browser viewing and human control

The optional access listener serves a standalone viewer and standard CDP for local or remote clients. The browser still runs in the supported Linux Browserless/CloakBrowser runtime. Browserless tokens, Profile directories, and the trusted host socket stay private. No Kubernetes service, remote storage, frontend framework, or separate access process is required for a single instance.

## Enable access

Set BROWSER_ACCESS_PORT to enable the listener. BROWSER_ACCESS_HOST defaults to 127.0.0.1. For a published container port, set it to 0.0.0.0 and set BROWSER_ACCESS_ORIGIN to the exact externally visible origin, such as https://browser.example.com. Only loopback public origins may use HTTP; remote access requires a TLS reverse proxy. The listener itself speaks HTTP. Never expose the private 9222 gateway or Chrome ports.

The trusted host authorizes an existing execution and issues separate automation and viewer capabilities:

```js
const access = await hostRequest(socketPath, {
  op: 'access_create', executionId, control: true, resize: true, durationMs: 600_000,
});
// access: { executionId, cdpUrl, viewerUrl, expiresAt }
```

Give cdpUrl to the agent's standard CDP client and viewerUrl to the authorized user. Session and file operations use the existing /session and /files/name suffixes on cdpUrl. Access lasts ten minutes by default and at most thirty minutes. Issuing access or opening a viewer does not launch a browser or restore a Profile. Observers do not count as automation clients or retain a browser; use explicit session retention when waiting for a human.

For automation-only access, the trusted host can call `{ op: "access_create_cdp", executionId, durationMs }` to receive `executionId`, `cdpUrl`, and `expiresAt`. This operation can issue an expiring CDP grant while an interrupted viewer handback remains unresolved. The browser still enforces its current automation fence when the client connects.

Both URLs are credentials. Do not put them in application logs, tickets, analytics, or public pages. Disable or redact proxy access logging for execution capability paths. The viewer secret is in the URL fragment, is removed from the address bar on load, and authenticates in the first WebSocket message. It never appears in the viewer HTTP request. A viewer grant allows observation; control is separately enabled at issuance. Only one connection may use a control-enabled viewer grant at a time; a read-only grant permits four. Create separate grants for separate viewers.

The host can revoke all remote grants for the execution with access_revoke. Expiry, revocation, quiesce/finalization, and shutdown close existing authorized connections as well as rejecting new ones. A new grant does not resume an old command. Standalone runtime restarts lose grants and require explicit recovery. Managed controllers recover persisted grants for a surviving worker. Pre-start grants bind to the first browser generation. Browser retirement or replacement revokes those grants and disconnects their clients; obtain fresh access for recovery. Browser retirement rejects new uses of its grants immediately. An already admitted session stop may finish its terminal response within the existing thirty-second request deadline; a startup failure may send its sanitized CDP close frame within a one-second transport grace period. Explicit access revocation, expiry, or execution shutdown still cancels a pending drain. Remote HTTP connections accept one request each to prevent pipelined requests from truncating an earlier terminal response; WebSocket connections remain long-lived. These drains do not authorize reconnection, new commands, or control of a replacement browser.

## Human takeover

Without a harness integration, control stays disabled until the trusted host stops the execution's browser workers and confirms the stop:

```js
// Retain the live browser before disconnecting workers, within its existing hard deadline.
await hostRequest(socketPath, { op: 'session', executionId, action: 'retain' });
// Stop the actual browser workers next; disconnecting a CDP client is insufficient.
await hostRequest(socketPath, {
  op: 'access_confirm_stopped', executionId, automationStopped: true,
});
```

This confirmation is consumed on acquisition. The browser runtime then fences automation, waits for in-flight commands, and grants its existing ten-minute lease. The web client cannot supply its own actor identity or assert a stop. Do not share the host socket with agents. The host must preserve the paused state until explicit handback, including if the viewer disconnects.

When embedding createGateway, provide access.automation with pause(executionId, signal) and resume(executionId, signal) callbacks. Pause must finish only when browser workers have stopped and cannot send more commands. Honor cancellation; a late pause result must not grant control. Resume must reconnect and inspect the actual page rather than replaying the previous operation. A failed resume is reported separately from a successful control release.

Open the session menu at the right of the address bar and choose Take over browser, click a remote input, and type or paste directly into the page. Chinese IME composition is committed locally before insertion. Input waiting for a previous acknowledgement is bounded and consecutive text is batched; unsubmitted input is discarded on errors, disconnect, or document changes. Alternative text input remains available in a collapsed section. Pointer clicks, scrolling, selection, common navigation/editing keys, and address-bar navigation/back/forward/reload are supported. Escape is forwarded to the page and returns local focus to the address bar, so keyboard focus is not trapped. Human input uses single-use screenshot revisions; the displayed interactive frame is refreshed after each action, at one-second intervals while the controller is idle, or through Refresh view. Inputs are briefly disabled during each refresh so the displayed frame and accepted revision agree. Continuous observation and interactive screenshots have separate revisions. Stale input is rejected, not retried. This is page viewing, not a desktop: native dialogs, audio, drag, and OS shortcuts are outside this implementation.

For a login redirect or a different tab, select the destination and refresh the view before Return to AI in the session menu. Handback explicitly confirms the displayed page and origin using a fresh frame, then releases the lease. Existing strict takeover callers remain unchanged. If the acquired page closed, choose another authorized page before handback. An expired lease or uncertain stop requires explicit host recovery; it never resumes automation silently. Input response loss requires a fresh view and human judgment because the action might already have executed.

For reconnects, an unexpired control-enabled viewer grant resumes its held lease and original target on authentication. The host can issue a fresh viewer grant with the same optional `actorId` on `access_create` to recover the lease across host replicas without sharing the original viewer token. Use an opaque identifier of 1–128 visible ASCII characters, scoped by the runtime to the execution. Reuse it only for the same authorized handoff. A new authenticated control connection for that identity replaces the previous one, including when the previous client has lost its network connection. Reconnect preserves the lease deadline and requires a fresh frame for input.

The trusted host can call `{ op: 'takeover_release', executionId }` to close all viewer connections, revoke their grants, and return control to automation. The operation preserves CDP grants. To guard a release against newer viewer grants, call `{ op: "takeover_release_if_current", executionId, expectedViewerRevision: access.viewerRevision }` using the latest `access_create` result for the handoff you intend to end. Every successful `access_create` returns a new `viewerRevision`. A release with an outdated revision returns `browser_viewer_revision_changed` and preserves the current handoff. An unguarded release applies to the current handoff. Reconnect CDP clients that were disconnected during takeover. The host owns when to restart its automation after this operation. The host can release an expired lease or explicitly release after viewer handback cannot inspect the page or rejects a changed page or origin. The host can also release if acquisition confirmed the stop but could not find an HTTP(S) page. If the automation stop or a viewer input has an uncertain outcome, release returns `browser_stop_uncertain` and the browser stays fenced until teardown. An unconfirmed resize from a human lease, or an unconfirmed reset initiated by the host while returning control to automation, also keeps the browser fenced. If background cleanup of a viewport used only during automation loses confirmation, the runtime drops the sizing session. A separate takeover can then proceed. A concurrent transition, in-flight viewer input or resize, or pending scoped authentication returns `browser_control_busy` and preserves current viewer grants. A new scoped authentication request received during the handback reports `unavailable`. Wait for the operation to settle before retrying. If release is already underway, `browser_viewer_release_in_progress` indicates that the host can retry after the pending release settles. While a managed release is unresolved, the controller suspends frames, target updates, and scoped authentication prompts. Viewer commands, including submitting or canceling authentication, return `browser_control_busy`. A command accepted before the suspension can still return its outcome, with the page origin and target identifier omitted. If release delivery fails, retry the host release to learn the worker's outcome. If the worker rejected release because authentication is pending, that retry returns `browser_control_busy` and the existing viewer can complete or cancel the request before the host retries release again.

For multi-tab workflows, call `{ op: 'takeover', executionId, action: { op: 'status', targetId } }` on the trusted host channel. The response includes the requested page's `targetId` and `origin`, and inspection leaves the selected takeover target unchanged. An unavailable or non-HTTP(S) target returns `browser_page_unavailable`. Use the independent `status_bound` operation with the expected pair to recheck it, returning `browser_origin_mismatch` for a changed origin. Pass that pair to `viewer.acquire({ targetId, origin })` to require the same tab for this acquisition. The viewer sends an independent outer `acquire_bound` message, and the access listener maps it to `status_bound` before pausing automation and `acquire_bound` when asking the worker to commit the lease. An older access listener or worker rejects the operation before pause instead of ignoring its binding. A target that closes or navigates before the lease commits returns an actionable error without a new human lease.

If acquisition fails after the coordinator pauses automation and the worker returns to `automation`, the listener asks the coordinator to resume. `browser_automation_resume_failed` means the host must recover the paused automation. A failure while replacing an expired lease or a stop whose outcome is unconfirmed can leave the worker in `uncertain`. Follow the host release or teardown procedure above for that state. A host that confirmed the stop itself must confirm it again for the next attempt. If the first interactive frame fails after a bound lease commits, the viewer reports the successful acquisition and emits a separate frame error. Omitting the binding preserves selected-tab acquisition and fallback for new leases. A plain retry of a held lease preserves its binding. A bound retry of the same lease must match its original target and origin, and it keeps the existing deadline. A bound lease keeps its tab pinned across reconnects instead of falling back to the first tab when that tab closes; explicitly selecting another tab clears the pin.

## Embed the Web Component

The component fits a host-supplied width and height and has no desktop-shell dependency. Use it in a website, sidebar, modal dialog, or desktop webview. The same compact tab strip and address bar are used in standalone and embedded views; session control and alternative text input live in the address-bar menu. Serve the bundled viewer JavaScript and stylesheet from your frontend origin. Import viewer.js to register browser-viewer, mount the element, and connect after it is attached:

```js
import '@amaster.ai/browser-sandbox/viewer';
import '@amaster.ai/browser-sandbox/viewer.css';

const viewer = document.createElement('browser-viewer');
container.append(viewer);
viewer.connect({ endpoint: 'wss://browser.example.com/view/socket', token });
viewer.addEventListener('browser-viewer-state', ({ detail }) => {
  // detail.connected, detail.control, detail.browser, detail.canAcquire, detail.leasedByYou, detail.leaseExpiresAt
});
// viewer.disconnect() or removing the element closes its connection.
```

Give container an explicit height (for example, 600px or the available flex height). A website can put the same element inside a native dialog, call showModal(), and disconnect it on the dialog's close event. Reconnect with an authorized grant when reopening. The component does not open windows, navigate the host page, or install global keyboard handlers. Pointer coordinates follow the rendered image rather than assuming the popup matches the remote viewport.

For a host-managed panel, pass `autoAcquire: true` to attempt acquisition once when the live selected page is ready and the server reports control is available. Add `target: { targetId, origin }` to bind that automatic attempt to a verified tab; it asks the runtime as soon as control is available so a closed or navigated target reports its error instead of waiting for a selected page. Without `target`, automatic acquisition keeps the selected-tab behavior. An existing lease resumes without a new acquisition. With manual acquisition, call `viewer.acquire()` for the selected tab or `viewer.acquire({ targetId, origin })` for a verified tab when `canAcquire` is true, or use the menu. Set `hideLifecycleControls: true` to hide Return to AI and Extend control time, and `readonlyAddressBar: true` to display the current address while disabling URL entry and submission. These are presentation settings. Grant permissions still come from the trusted host. The equivalent boolean attributes are `auto-acquire`, `hide-lifecycle-controls`, and `readonly-address-bar`. The component reads them when connecting. All three options default to false.

The host obtains token from an authorized viewerUrl fragment. The socket permits the configured public origin by default. For a component served by another frontend, explicitly list its exact HTTPS origin in access.viewerOrigins (or the comma-separated BROWSER_VIEWER_ORIGINS environment variable). This allowlist also controls CSP frame-ancestors for embedding the standalone page; foreign origins are rejected by default. The stylesheet scopes component rules to .browser-viewer so it can be loaded by a host application. Do not forward page content as HTML; titles and URLs are rendered as text. Display URLs omit userinfo, query parameters, and fragments to keep callback credentials out of viewer metadata. browser-viewer-result events expose sanitized operation results without the lease or credential. Host applications should supply their own accessible description of the task; a streamed page image does not expose the remote document's accessibility tree.

## Await user authentication without manual handback

Install [browser-sandbox-auth](../skills/browser-sandbox-auth/SKILL.md) in the harness's supported skill directory to teach its model when and how to call this API using existing code execution. The repository exposes it through .agents/skills/browser-sandbox-auth, and the package includes the portable skill under skills/browser-sandbox-auth. Reload skill discovery according to the harness. The skill includes a standalone scripts/auth.mjs that reads non-secret request metadata from stdin and the endpoint from BROWSER_WS_ENDPOINT; it needs Node.js 22.16 or newer, an existing code execution tool, and host automation coordination, with no SDK installation or additional model tool.

Use browserAuthRequest for a specific sign-in step instead of giving the user a general browser lease. The agent inspects the live page, identifies the target and visible main-frame controls, and awaits this request. A control-enabled viewer displays a local sign-in dialog with the exact destination origin. Credential values travel from that dialog over the authenticated viewer socket into a private CDP connection; the awaited result and viewer events contain only non-secret status. This is a runtime API for harness integrations, not an automatically registered model tool.

```js
import { browserAuthRequest } from '@amaster.ai/browser-sandbox';

const result = await browserAuthRequest(cdpUrl, {
  targetId, // The actual page target found through standard CDP.
  origin: 'https://accounts.example.com',
  fields: [
    { id: 'email', label: 'Email', type: 'email', selector: '#email' },
    { id: 'password', label: 'Password', type: 'password', selector: '#password' },
  ],
  submit: { selector: 'button[type="submit"]' },
  timeoutMs: 300_000,
}, abortSignal);
// result: { requestId, status, controlReleased, resumed, selectedOption? }
// Reconnect the CDP client after release and inspect a fresh page snapshot.
```

The same endpoint works on the private UID-authenticated execution address and on an issued remote cdpUrl; HTTP clients may POST the request JSON to its /auth suffix. No credential values belong in the request JSON supplied by the agent. The host must provide access.automation.pause/resume callbacks or stop the actual browser workers and issue access_confirm_stopped before requesting authentication. One confirmation is consumed once across every grant and authentication request for the execution. The request itself retains an already-live browser while waiting, capped by existing retention and hard deadlines; it never starts an unused browser. If it still owns retention, completion leaves at most thirty seconds for reconnection. Existing retention and newer host retention deadlines are preserved.

The runtime fences standard automation connections before accepting input. When the user submits or cancels, the private input connection closes before the control fence is released, including when submission navigates to a different origin. With coordinator callbacks, resume unparks the harness; otherwise the awaiting caller reconnects after checking controlReleased. No menu handback is needed for this scoped flow. A failed pause grants no input; an unconfirmed release keeps automation fenced. A lost HTTP caller cancels the request without automatically resuming its harness. Honor callback cancellation so timed-out work cannot later restart automation.

submitted means that the selected fields were filled and the optional submit control was clicked; it does not mean login succeeded. The agent must inspect fresh page evidence for a success page, validation error, MFA challenge, or another required step. Repeat the request with current controls for each step. Omit submit for a fill-only step. To ask the user to choose a visible login method, use fields: [] with options: [{ id: 'email', label: 'Use email', selector: '#email-method' }]; choices and credential fields are mutually exclusive. The chosen option ID is returned without field values. All fields are required unless required: false is specified.

Other statuses are declined (user cancellation), cancelled (caller/execution cancellation), expired, page_changed, origin_changed, locator_invalid, submission_failed, and unavailable. controlReleased reports runtime fencing separately from resumed, which reports the host callback. Never infer success or replay a submission from a timeout or connection failure. Only one authentication request may wait per execution. Acquire and release/resume transitions share a per-execution lock, including the underlying host callback; a competing transition is rejected until it settles. Viewer reconnection can recover a still-pending prompt; input fields are cleared after sending, closing, or disconnecting. Read-only viewers never receive prompts or submit responses.

Requests require an exact HTTPS origin, a current page target, and selectors identifying one visible, enabled main-frame input or action. Fields are limited to eight and support text, email, password, and code. Method choices are limited to eight. Requests last at most ten minutes and remain within browser lifetime limits. Page navigation while waiting invalidates the prompt; submission rechecks the document and origin before writing. Main-frame CSS selectors are the initial contract; iframe/shadow-root controls, passkeys, QR scanning, and password-manager integration need separate support. Embedded hosts using an iframe must allow native dialogs, and their proxy must allow the bounded /auth wait and propagate client disconnects.

The API prevents values from appearing in its own results; it does not isolate a page from the website receiving its credentials or from a subsequently authorized raw-CDP client. Harnesses must avoid reading credential field values into model context. The viewer and its host website are trusted input surfaces: serve them over TLS, exclude third-party scripts, and do not record the sign-in dialog. For local integration tests only, createGateway accepts access.allowInsecureAuthLoopback; the packaged service does not enable it.

## Local and Docker deployment

Local Linux hosts may enable the loopback access listener directly. macOS and Windows users run the supported Linux container and connect from the local browser/agent; this does not add a native macOS/Windows runtime.

Build an image, extract its generated seccomp policy, and run the Compose example:

```sh
docker build -t browser-sandbox:live-viewer .
container=$(docker create browser-sandbox:live-viewer)
docker cp "$container:/opt/browser-sandbox/seccomp.json" config/seccomp.json
docker rm "$container"
export BROWSER_SECCOMP_PROFILE="$(pwd)/config/seccomp.json"
docker compose -f examples/compose/compose.yaml up -d
# Run only in the trusted container host context; the output contains capability URLs.
docker compose -f examples/compose/compose.yaml exec browser node /opt/browser-sandbox/examples/live-view.mjs create
```

The example publishes only 127.0.0.1:8080 and retains the image's sandbox, capabilities, and reserved-port requirements. To allow remote users, place it behind a TLS reverse proxy, configure the HTTPS public origin, and restrict the origin listener to trusted proxy traffic. The trusted host remains responsible for execution identity allocation and lifecycle. The example leaves the execution alive; explicitly finalize it afterward with live-view.mjs finish EXECUTION_ID. Before disconnecting browser workers, use live-view.mjs retain EXECUTION_ID; after stopping your agent, use live-view.mjs confirm-stopped EXECUTION_ID to enable a manual acquisition.

## Kubernetes and multiple instances

examples/kubernetes/access.yaml illustrates access routing to one specific runtime instance, not a complete Pod security configuration. Enable the same access listener in the runtime and configure the public HTTPS origin. Preserve the documented runtime sandbox, UID, sysctl, and private-control requirements. Configure ingress WebSocket upgrades, timeouts, and TLS for your controller. Never label interchangeable browser Pods behind a randomly balanced Service for an existing execution.

For multiple instances, the host selects an authoritative execution-to-runtime binding before issuing URLs. Use instance-specific origins or a host routing adapter that preserves that binding. Container/Pod replacement invalidates grants; it does not move live pages. This repository does not introduce a Kubernetes registry or a routing database. Network policies must limit access to the runtime-host control plane and internal CDP ports. Graceful shutdown revokes clients before browser finalization.

Authenticated workers can rotate the private viewer reference in one release request. The controller persists the operation before sending it and retries the same operation after a lost reply. Existing workers retain the prepare and release sequence.

Managed reconnect and host release require a controller and worker that support these operations. Older workers allow one connection per control grant and require a disconnected viewer to finish closing before that link can reconnect. A lease acquired under an older worker's connection-specific identity cannot resume through a new grant. If an older controller rewrites a saved viewer grant, issue a new grant with the original `actorId` after upgrading to resume the lease. A controller returns `browser_takeover_release_unsupported` for an older worker and preserves its grants. A current controller records the release intent before asking the worker to prepare a replacement reference. During that step, the execution record holds a private reference specific to that handback attempt. If preparation or delivery is interrupted, the controller keeps existing viewer grants suspended and resumes the operation before issuing new viewer grants or completing a host retry. A worker with a prepared release refuses new viewer connections using the original reference, including those routed by an older controller. A host retry returns the confirmed result when the worker previously completed that host release. If the worker rejected the release as busy, the controller restores the original reference, keeps the existing grants, and returns `browser_control_busy`. An `access_create` that reports this error issues no new link. A later `access_create` can issue access, and the host can retry release after the active transition settles.

After a controller-only rollback, a fresh viewer link can be used if the worker already rejected the handback as busy. The existing lease remains active. Resuming an actor-bound lease requires a controller that sends the original actor identity. Settle any interrupted handback with a compatible controller before rolling back. If handback is still undecided, an older controller can report successful issuance while the worker rejects viewer authentication and closes the connection. This applies to observation and control links. Restore a compatible controller and retry the host operation before issuing another viewer link. A confirmed busy result restores the active reference and any viewer grants still in the journal, including those issued during rollback. If the older controller rewrote the journal while handback was pending, it discarded the suspended grants. Reissue those links through a compatible controller. Use the original `actorId` to resume an active actor-bound lease. A completed handback revokes the viewer grants. The compatibility route for a rejected attempt ends when the worker rotates its viewer reference or records a newer rejection.

## Cloudflare Worker front door

adapters/cloudflare-worker is a small HTTP/WebSocket proxy, not a browser backend. Configure BROWSER_ORIGIN to a reachable authenticated HTTPS access origin and BROWSER_ACCESS_ORIGIN on that origin to the Worker's public origin. The Worker forwards Origin unchanged so browser handshakes are validated against the public viewer origin. Execution/viewer grants remain authoritative at the browser origin; the Worker does not keep a second in-memory grant registry. No request is automatically retried and upstream redirects are not followed. Configure log redaction and origin network protection separately.

A Worker does not gain reachability to a laptop, Docker bridge, or cluster-private address by configuration alone. Supply reachable authenticated origin connectivity. Cloudflare Containers requires separate validation of the existing Chrome sandbox, UID/firewall/security options, filesystem durability, and lifecycle requirements. Cloudflare Browser Run is a different managed browser backend; it is not an equivalent deployment or a fallback for the pinned Browserless/CloakBrowser runtime. This change does not claim either backend is validated.

## Limits and failure behavior

The access listener bounds grants, viewers, per-execution CDP peers, input messages, frames, and capture targets. Streaming is outside serialized lifecycle control. Slow viewers are disconnected or skip obsolete frames. Each viewer connection reads the current browser targets for its first tab list and when selecting a tab. Later polls can reuse a recent completed result from the same browser. Each connection starts its own query when a fresh read is needed. One target capture is shared among its observers; independent targets are limited to four per browser. No audio or video frame-rate guarantee is made. Session hard deadlines still apply while a human holds control. An access link's expiry does not finalize or delete a persistent Profile.

After a disconnected or expired link, request a new authorized link or reopen an unexpired one. Commands and input are never replayed automatically. Keep observation, human lease, browser retention, and agent task status separate when reporting outcomes. Verify the intended client/harness and deployment before production use.

## Verification commands

Run pnpm test, pnpm typecheck, and pnpm lint for unit/lifecycle and static checks. With CHROME_EXECUTABLE set to a local Chrome executable, pnpm test:viewer runs the real-renderer viewer workflow. After building browser-sandbox:live-viewer, pnpm test:viewer:image runs the same workflow against the sandboxed container browser; it uses a local Chrome instance only to render and drive the viewer UI. VIEWER_OUTPUT selects a directory for desktop/mobile screenshots. These commands do not deploy or publish anything.

## Follow the viewer size

Issue access with resize: true for the primary viewer to make the remote page viewport follow the component's content area. This causes real page reflow, not a stretched or cropped screenshot. The host grants this presentation permission separately from human input. One unexpired primary viewer grant may own viewport sizing per execution; additional viewers observe the resulting viewport without changing it. Where the runtime supports viewer replacement, a grant with `control: true`, `resize: true`, and the same `actorId` takes over sizing when it authenticates. To transfer sizing authority to a different actor, revoke the old grants first. The owner connection is private and kept alive because CDP emulation settings are session-scoped. If the viewer disconnects during a resize, the runtime waits for Chrome’s reply. On grant revocation or host handback, it clears the session-scoped overrides on surviving pages before closing the sizing connection. Control transitions and interactive frames wait for any viewport cleanup already in progress. Cleanup invalidates frames captured before or during the reset. Host handback also waits for pending sizing. CDP remains available while automation owns the browser. If an unconfirmed sizing operation occurs while automation retains control, a later resize opens a fresh private connection. Browser retirement closes the connection with the browser.

ResizeObserver tracks website panels, dialogs, and window changes with a short debounce. Dimensions are limited to 3840 by 2160 CSS pixels and the stream remains bounded by its capture resolution. Input revisions are invalidated when dimensions change, and pointer mapping accounts for letterboxing in secondary viewers. Viewing without resize permission retains the original browser dimensions. Enable following deliberately when the host owns presentation sizing: it changes media queries and can invalidate an automation client's previously measured coordinates.

Choose the size at connection time or change it without reconnecting. The grant must include resize: true for follow or fixed-size updates; the frontend cannot grant itself presentation permissions. Dimensions are CSS pixels:

```js
viewer.connect({ endpoint, token, viewport: 'follow' }); // Default: track the panel.
viewer.connect({ endpoint, token, viewport: 'fit' });    // Fit remote desktop without reflow.
viewer.setViewport({ width: 1920, height: 1080 });       // Fixed remote layout.
viewer.setViewport('fit');                               // Keep current remote viewport.
viewer.setViewport('follow');                            // Resume responsive sizing.
```

Narrow embedded panels can pass `viewport: 'fit'` (or set `<browser-viewer viewport="fit">`) to preserve the remote desktop layout without triggering page reflow. The session menu exposes **Fit desktop** and **Follow panel** controls (with **Follow panel** enabled only when the grant permits `resize: true`) plus an optional **Fullscreen** toggle when supported by the host document. A fixed or fitted layout is letterboxed into the local panel without distorting its aspect ratio, and pointer mapping accounts for scaling and letterboxing. Changing these settings requires no source edits or browser restart.

## Optional MCP Apps adapter

Application-provided interactive UIs that follow the MCP Apps specification live outside the CDP runtime in [adapters/mcp-apps](../adapters/mcp-apps/README.md) with a standalone runnable example in [examples/mcp-apps/demo.mjs](../examples/mcp-apps/demo.mjs). Opening an MCP App does not allocate a browser worker; when an app needs a real third-party website step, it asks the trusted host to pause automation and open Live View for the authorized execution, then returns verified state to the same task.
