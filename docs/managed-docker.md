# Managed Docker backend

Managed mode is an internal-only development preview. The controller is the only agent-facing endpoint; agent and host authentication are deferred. Do not expose it through a public ingress. The Docker socket grants host-level authority and belongs only in the trusted controller. Verify the applicable Browserless hosted-service license and CloakBrowser binary terms before production or third-party deployment.

## Start the controller

Build an image from a revision containing managed mode, then run one controller:

```sh
docker build -t browser-sandbox:managed .
docker run -d --name browser-controller \
  --cap-drop ALL --security-opt no-new-privileges \
  --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
  --mount type=volume,src=browser-controller-data,dst=/controller-data \
  -p 127.0.0.1:8080:8080 \
  -e BROWSER_INSTALLATION=example \
  -e BROWSER_CONTROLLER_ORIGIN=http://127.0.0.1:8080 \
  browser-sandbox:managed controller
```

Keep the private `browser-controller-data` volume and `BROWSER_INSTALLATION` value across controller replacement; the volume holds the execution journal and may also hold Profile archives.

The startup command selects `local` (default), `controller`, or `worker`. Controller startup does not load Browserless, start Chrome, install a browser firewall, or require worker capabilities. The controller creates workers from its own immutable Docker image ID. An explicit `BROWSER_IMAGE` override must be an image digest or immutable image ID. This Docker adapter supports a containerized controller, which resolves worker names on the private Docker networks. Set `BROWSER_CONTROLLER_CONTAINER` to its Docker ID or name if the container hostname does not identify it.

The controller authenticates to each new worker with a distinct credential. Treat Docker inspect output as sensitive. Drain these workers before rolling back to a controller without worker authentication.

The controller creates a private bridge per worker, connecting only that worker and the controller. Workers have no published ports, Docker socket, host credentials, or shared Profile volume. Their Chromium runs as the existing internal UID with Chrome sandboxing, Browserless concurrency one, and the bundled seccomp configuration. Worker egress rejects private IPv4 networks, link-local/cloud metadata, IPv6 local networks, and IPv4-mapped IPv6; this also blocks other workers and controller management ports. Reply traffic for controller-initiated connections remains allowed. Docker administrators and the host kernel remain trusted: private networking is not protection from a host administrator. Use separate Docker networks for agents, allow agents to reach only the controller, and do not grant agents Docker access or place them in worker networks.

## Connect a host and agent

The agent listener is port 8080. Host-control `/host` is served separately on loopback port 8082 by default; the agent listener rejects that route. Run the trusted host adapter in the controller network namespace (for example a trusted adapter container using `--network container:browser-controller`), or bind host control to a dedicated management interface protected from agent and browser networks. Publish only the agent port to agents. The host authentication hook remains available on the separate listener; authentication is still deferred.

```js
import {
  createBrowserSessions,
  createControllerRuntime,
} from '@amaster.ai/browser-sandbox';

const runtime = createControllerRuntime('http://127.0.0.1:8082', {
  automation: {
    async pause(executionId, signal) {
      // Resolve only after this execution's automation has stopped.
      await host.pause(executionId, signal);
    },
    async resume(executionId, signal) {
      await host.resume(executionId, signal);
    },
  },
});
const sessions = createBrowserSessions({
  provider: {
    identity: 'managed',
    async acquire() { return runtime; },
    async release() {},
  },
});
const session = await sessions.open();
// Pass session.wsEndpoint to the agent's standard CDP client.
// Managed handles have no executorUid; local handles keep their Linux UID.
try {
  await runAgent(session.wsEndpoint);
} finally {
  await session.finalize();
  runtime.close();
}
```

`register` and `endpoint` return opaque controller URLs shaped as `/execution/<reference>`. Registration and unused session status queries do not create a worker. First CDP, file, or viewer use allocates one worker; HTTP `/session`, `/files/<name>`, and `/auth` use the same controller reference. `browser-session` and `sessionRequest` derive their HTTP route from the returned endpoint as in local mode. CDP clients that require a client-side shared files mount must instead stage files through HTTP `/files`; remote workers do not share the client's filesystem.

Host-control WebSocket `/host` on the separate management listener carries the existing request operations and bounded bidirectional callbacks. `createControllerRuntime` implements `BrowserRuntime`; `attachStorage` transports small `load`/`save`/`commit` messages and `automation` transports pause/resume confirmations. Dropped connections fail pending work explicitly and abort callback signals. Persistent registrations select an attached host storage adapter, or the controller volume store when configured; see [persistent Profile storage](./profile-store.md). A Profile without either fails explicitly. The controller relays only storage control messages; workers transfer host archives directly. Never replay commands or website writes after a disconnect.

`access_create` returns separate CDP and viewer references, with the requested control/resize flags and an expiry of at most 30 minutes. A fresh access reference resolves the same execution and worker. `access_revoke` terminates active connections and rejects old HTTP, CDP, and viewer references. Request a fresh endpoint/access reference after revocation. Session retain/renew/release and takeover operations remain worker-owned; renewal does not extend the hard browser deadline. Keep the host runtime connection open while automation callbacks are required.

Every protected agent route crosses the controller's `authorizeAccess` function before worker lookup, including the viewer authentication message. Every host connection crosses the separate `authenticateHost` hook. Both hooks are initially no-ops. Workers implement neither hook; their execution check detects misrouting, while Docker network isolation restricts callers.

### Connect a standard CDP client with a fixed URL

On a trusted private network, configure the client once with `ws://controller:8080`. By default, any client that can reach the WebSocket endpoint can allocate a temporary worker within the configured capacity limits.

To require a token, set `BROWSER_DIRECT_CDP_TOKEN` on the controller to a private random value, such as one generated by `openssl rand -hex 32`, and configure the client with `wss://controller?token=<token>` through TLS. Keep the URL private and exclude query strings from access logs.

Each accepted connection starts a temporary execution and allocates a worker through the normal capacity queue. Closing the connection finalizes that execution. A later connection to the same URL starts a fresh worker. For an execution that needs browser reuse, a persistent Profile, or host storage callbacks, register it through the host-control interface above.

## Configuration and lifecycle

| Setting | Meaning |
|---|---|
| `BROWSER_INSTALLATION` | Installation label namespace; default `default`; use a distinct value per controller |
| `BROWSER_CONTROLLER_PORT`, `BROWSER_CONTROLLER_HOST` | Listener; defaults `8080`, `0.0.0.0` |
| `BROWSER_HOST_CONTROL_PORT`, `BROWSER_HOST_CONTROL_HOST` | Separate trusted-host listener; defaults `8082`, `127.0.0.1`; do not publish it to agents |
| `BROWSER_CONTROLLER_ORIGIN` | Host/agent-reachable controller HTTP(S) origin; set explicitly for containers |
| `BROWSER_DIRECT_CDP_TOKEN` | Optional token for the fixed WebSocket endpoint at the controller root. Use 32–256 URL-safe characters |
| `BROWSER_VIEWER_ORIGINS` | Comma-separated allowed embedding/browser origins |
| `BROWSER_DOCKER_SOCKET` | Controller Docker API socket; default `/var/run/docker.sock` |
| `BROWSER_IMAGE` | Optional immutable worker image override; otherwise reuse the controller image |
| `TIMEOUT`, `TZ`, `BROWSER_STARTUP_TIMEOUT`, [`BROWSER_ENGINE`](usage.md#run-the-browser), `BROWSER_LAUNCH_MODE`, `LANG` | Explicit allowlist inherited by workers (`BROWSER_LAUNCH_MODE` defaults to `headed`; set `headless` to roll back newly launched workers without affecting live sessions) |
| `BROWSER_EXTENSIONS_SOURCE` | Optional Docker-host directory mounted read-only as `/browser-extensions` in workers |

Controller management settings and secrets are never copied into worker environments. Browser UID traffic to the worker loopback control listener is also blocked. The adapter overrides role, execution identity, incarnation labels, private origin, `CONCURRENT=1`, and `QUEUED=0`. `createDockerBackend` accepts worker memory and shared-memory sizes (defaults 2 GiB and 512 MiB). Extensions use the same directory permissions and trust requirements as local extensions.

Finalization revokes access, confirms worker runtime finalization, and removes the exact owned container and network. Unused executions finalize without creating infrastructure. Terminal worker-control transport failure force-removes the exact temporary worker and reports `browser_worker_finalization_failed`; failed infrastructure deletion retains the binding for an explicit retry. Worker creation belongs to all current waiters; one disconnect does not cancel other waiters, and the final waiter leaving cancels an unfinished attempt. A failed or cancelled attempt is cleared so later requests can retry after confirmed cleanup. Docker create mutations have independent 30-second deadlines so cancellation waits for their result before cleanup; cleanup also looks up deterministic owned names when no ID was received. A create request that could not connect remains retryable; an unobserved outcome after the request was sent remains unknown even if immediate cleanup sees no resource. An unconfirmed cleanup failure keeps its binding fenced and finalization reports the failure until explicit recovery; it is not treated as an unused execution. A published running worker is never transparently replaced. Cleanup errors preserve the original operation failure and close the runtime channel even when infrastructure deletion fails. Temporary Profile data is container-local and removed with the worker. The controller supports one replica and persists logical bindings, bounded finished fences and cleanup confirmations in its private journal. Startup reattaches exact owned workers. Unused registrations remain available for first use until the host finishes them or they reach the maximum registration lifetime. Eligible idle workers are reclaimed through normal finalization. The default CLI shutdown preserves published workers for restart. Docker has no independent container-lifetime backstop while the controller is absent; Browserless still bounds its browser generation. See [controller recovery](controller-recovery.md) for capacity, retention, failure recovery and deadline guarantees.

Persistent worker finalization failures preserve recovery data and the Profile lease; they do not force-remove the worker. Profile leases recover from worker labels before persistent admission, including stopped resources awaiting cleanup. Unknown discovery stays fenced. Durable bindings preserve the original endpoint across a compatible controller restart.

Use `GET /health` on the controller for readiness. Workers expose runtime readiness only on their private listener. Each execution Chrome passes a real-renderer probe before it receives external CDP commands. Use `docker logs --timestamps <worker-container>` to read the [worker lifecycle events](./kubernetes.md#read-worker-lifecycle-logs). Managed integration CI runs both Docker architectures, records first-browser readiness and direct-versus-proxy measurements, and tests standard CDP, files, session/access renewal, sandbox diagnostics, an existing agent-browser harness, egress denial, and owned cleanup. Measurements describe the test environment; they are not production capacity guarantees.

Viewer grants allow one connection when control or resize is enabled, or four read-only connections. The controller reserves a grant slot before starting or waiting for a worker and limits both unauthenticated waiting sockets and total viewer sockets to 64. Tunnels ping both peers every 30 seconds and terminate a peer that has not answered by the next check, releasing its grant slot. Intentional read pauses from stream backpressure suspend that peer's heartbeat countdown until reads resume. Access denial, revocation, or finalization during admission returns HTTP 403; capacity errors return 503 and other worker creation failures return 502, with sanitized browser error codes. A viewer that has already upgraded receives the corresponding WebSocket policy, overload, or internal-error close code.

Runtime `attachStorage(registration, adapter, signal?)` accepts an optional cancellation signal for attachment setup. Cancellation does not close a successfully attached channel. Session commands and storage setup cancel their own waits without cancelling another browser user. A request arriving during cancelled creation waits for cleanup before attempting creation again.

## Persistent Profile volume

Mount a controller-only Docker volume at `/profile-store` and set `BROWSER_PROFILE_STORE_ROOT=/profile-store/profiles`. Set `BROWSER_PROFILE_STORE_ORIGIN=http://<controller-container-name>:8083` to an address resolvable from each worker bridge. Port 8083 is a private archive listener and must not be published to agents. The worker derives the exact storage destination from this origin and grants access only to its trusted runtime UID. Public host-issued storage URLs keep working directly; private host storage endpoints require exact IP and port entries in `BROWSER_STORAGE_EGRESS`.

Do not mount this volume in workers or remove it when an execution finishes. Archive encryption keys live in the volume metadata. See [store limits, deletion, idle expiry and recovery](./profile-store.md) before configuring persistence. A controller crash preserves the last confirmed archive and leaves existing worker Profile leases occupied until their exact worker incarnation is confirmed cleaned up; it does not silently redirect browser commands to a new worker.

## Multiple Docker instances

Run one independent controller per Docker host with a distinct `BROWSER_INSTALLATION`. The host application selects a controller for each execution and keeps all requests for that execution there. Docker workers belong to one host daemon and private bridge; Kubernetes execution takeover does not apply. Profile leases do not span controllers, so the host must pin each profileId to one instance or otherwise enforce exclusive use across instances. Sharing remote archive storage alone does not provide that exclusivity.
