import { randomBytes } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import type { BrowserLaunchSpec } from "./browser-driver.js";
import { connectCdp } from "./cdp.js";
import { createCookieStore } from "./cookies.js";
import { createExtensionReader } from "./extensions.js";
import {
  type BrowserEngine,
  type BrowserLaunchMode,
  DEBUG_PORT_BASE,
  DEFAULT_VIRTUAL_DISPLAY_HEIGHT,
  DEFAULT_VIRTUAL_DISPLAY_WIDTH,
  displayNumberForDebugPort,
} from "./launch-mode.js";
import {
  BROWSER_CDP_LOST,
  BrowserCleanupUnconfirmed,
  VerifiedBrowserCheckpointFailure,
} from "./lifecycle-errors.js";
import {
  startVirtualDisplay,
  type VirtualDisplayHandle,
  type VirtualDisplayOptions,
  waitForExit,
} from "./virtual-display.js";
import { logWorkerLifecycle } from "./worker-lifecycle.js";

async function requestNativeClose(
  WebSocket: typeof import("ws").default,
  endpoint: string,
) {
  return new Promise<void>((resolve) => {
    const socket = new WebSocket(endpoint);
    let settled = false;
    const finish = () => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        socket.terminate();
        resolve();
      }
    };
    const timer = setTimeout(finish, 5000);
    socket.on("error", finish);
    socket.on("close", finish);
    socket.on("open", () =>
      socket.send(JSON.stringify({ id: 1, method: "Browser.close" })),
    );
    socket.on("message", finish);
  });
}

export function createBrowserLauncher({
  BrowserManager,
  Hooks,
  config,
  fileSystem,
  WebSocket,
  base,
  token,
  privacyArgs,
  extensionsDir,
  connectDownloads = connectCdp,
  cookieStore = createCookieStore,
  workerExecutionId,
  engine = "cloakbrowser",
  launchMode = "headless",
  startDisplay = startVirtualDisplay,
  verifyRenderer,
}: {
  BrowserManager: new (
    ...args: any[]
  ) => {
    getBrowserForRequest(req: { parsed: URL }, ...args: unknown[]): Promise<unknown>;
  };
  Hooks: new () => { after(args: unknown): unknown };
  config: unknown;
  fileSystem: unknown;
  WebSocket: typeof import("ws").default;
  base: string;
  token: string;
  privacyArgs: string[];
  extensionsDir?: string;
  connectDownloads?: typeof connectCdp;
  cookieStore?: typeof createCookieStore;
  workerExecutionId?: string;
  engine?: BrowserEngine;
  launchMode?: BrowserLaunchMode;
  startDisplay?: (options: VirtualDisplayOptions) => Promise<VirtualDisplayHandle>;
  verifyRenderer?: (endpoint: string, signal: AbortSignal) => Promise<void>;
}) {
  const launches = new Map();
  const readExtensions =
    extensionsDir === undefined ? undefined : createExtensionReader(extensionsDir);
  class ExecutionHooks extends Hooks {
    after(args: { status: string; req: { parsed: URL } }) {
      if (args.status === "timedout") {
        const entry = launches.get(args.req.parsed.searchParams.get("trackingId"));
        if (entry) entry.closeRequested = true;
      }
      return super.after(args);
    }

    async browser({ browser, req }: { browser: any; req: { parsed: URL } }) {
      const entry = launches.get(req.parsed.searchParams.get("trackingId"));
      if (!entry) {
        browser.process()?.kill("SIGKILL");
        throw Error("browser_execution_missing");
      }
      const hookStarted = performance.now();
      entry.browser = browser;
      // Track the child before any asynchronous setup can fail.
      entry.child = browser.process();
      if (entry.managed)
        browser.once("close", () => {
          // Browserless can react to a native CDP disconnect before the child emits exit.
          entry.unexpectedDisconnect ||= !entry.closeRequested && !entry.cancelled;
        });
      entry.child?.once(
        "exit",
        (exitCode: number | null, signal: NodeJS.Signals | null) => {
          if (
            entry.managed &&
            entry.ready &&
            (entry.unexpectedDisconnect || (!entry.closeRequested && !entry.cancelled))
          )
            logWorkerLifecycle("browser_unexpected_exit", { exitCode, signal }, true);
          entry.exited.resolve();
          entry.disconnected.resolve();
        },
      );
      if (entry.filesDir) {
        // Chrome resets this setting when its owning CDP session detaches.
        entry.downloadSession = await connectDownloads(
          browser.wsEndpoint(),
          entry.signal,
        );
        await entry.downloadSession.call("Browser.setDownloadBehavior", {
          behavior: "allow",
          downloadPath: entry.filesDir,
        });
      }
      const flushNative = () =>
        (entry.flushing ??= (async () => {
          if (
            entry.child &&
            entry.child.exitCode === null &&
            entry.child.signalCode === null
          ) {
            await requestNativeClose(WebSocket, browser.wsEndpoint());
            await waitForExit(entry.exited.promise, 15000);
          }
        })());
      if (entry.sessionBoundary) {
        // Browserless clears its wrapper on CDP disconnect. Puppeteer's async disposer
        // may then bypass that wrapper and kill Chrome before databases finish flushing.
        const native = browser.browser;
        if (typeof native?.close !== "function")
          throw Error("browser_profile_launcher_upgrade_required");
        const nativeClose = native.close.bind(native);
        native.close = () =>
          (entry.nativeClosing ??= (async () => {
            await flushNative();
            return nativeClose();
          })());
      }

      await entry.cookies.restore(browser.wsEndpoint());
      const close = browser.close.bind(browser);
      browser.close = () => {
        if (!entry.stopping) {
          entry.closeRequested = true;
          const exited = () =>
            entry.child &&
            (entry.child.exitCode !== null || entry.child.signalCode !== null);
          entry.stopping = (async () => {
            try {
              const endpoint = browser.wsEndpoint();
              // Only terminal cleanup deletes the temporary profile. Idle retirement
              // and quiescing still need the journal for the next launch.
              if (endpoint && !exited() && !entry.isDiscarding())
                await entry.cookies.save(endpoint);
            } catch (error) {
              // A dead Chrome cannot checkpoint cookies. Its verified exit still
              // permits retirement; a live-browser checkpoint failure remains an error.
              if (!exited()) {
                entry.checkpointFailure = error;
                throw error;
              }
            } finally {
              if (entry.sessionBoundary && !exited()) {
                // Ask Chrome itself to flush profile databases before Puppeteer cleans up its process.
                await flushNative();
              }
              await close();
            }
          })();
          // Browserless also closes from events without awaiting the promise.
          // Observe rejection while preserving it for explicit lifecycle callers.
          entry.stopping.catch(() => {});
        }
        return entry.stopping;
      };
      if (entry.managed) {
        const probeStarted = performance.now();
        if (verifyRenderer) {
          try {
            await verifyRenderer(browser.wsEndpoint(), entry.signal);
          } catch {
            entry.signal.throwIfAborted();
            entry.probeFailed = true;
            logWorkerLifecycle(
              "browser_renderer_probe_failed",
              {
                durationMs: performance.now() - probeStarted,
              },
              true,
            );
            throw Error("browser_renderer_probe_failed");
          }
        }
        entry.signal.throwIfAborted();
        entry.hookFinished = performance.now();
        entry.launchTimings = {
          browserlessAdmissionMs: entry.browserlessStarted - entry.socketStarted,
          chromeStartupMs: hookStarted - entry.browserlessStarted,
          browserHookSetupMs: probeStarted - hookStarted,
          executionRendererProbeMs: verifyRenderer
            ? entry.hookFinished - probeStarted
            : 0,
        };
      }
    }
  }
  class ExecutionBrowserManager extends BrowserManager {
    constructor(...args: any[]) {
      super(...args);
    }
    getBrowserForRequest(req: { parsed: URL }, ...args: unknown[]) {
      const entry = launches.get(req.parsed.searchParams.get("trackingId"));
      if (!entry || entry.cancelled) throw Error("browser_launch_cancelled");
      entry.browserlessStarted = performance.now();
      // Register before yielding: socket cancellation must await the server's launch, not its handshake.
      return (entry.starting = super.getBrowserForRequest(req, ...args));
    }
  }
  const hooks = new ExecutionHooks();
  const browserManager = new ExecutionBrowserManager(...[config, hooks, fileSystem]);
  return {
    hooks,
    browserManager,
    async launch({
      executionId,
      root,
      uid = 20001,
      debugPort = DEBUG_PORT_BASE,
      profileDir,
      journalDir,
      fingerprint,
      signal,
      sessionBoundary,
      isDiscarding = () => false,
      filesDir = undefined,
      allowedDomains = [],
    }: BrowserLaunchSpec) {
      const extensions = readExtensions ? await readExtensions(signal) : [];
      signal.throwIfAborted();
      let display: VirtualDisplayHandle | undefined;
      if (launchMode === "headed") {
        if (!root) throw Error("browser_display_unavailable");
        display = await startDisplay({
          executionRoot: root,
          uid,
          displayNumber: displayNumberForDebugPort(debugPort),
          signal,
        });
      }
      let trackingId = "";
      let entry: any;
      let held: any;
      try {
        trackingId = randomBytes(16).toString("hex");
        entry = {
          sessionBoundary,
          isDiscarding,
          managed: Boolean(workerExecutionId) && executionId === workerExecutionId,
          launchMode,
          display,
          displayReady: launchMode === "headed" && Boolean(display),
          signal,
          filesDir,
          exited: Promise.withResolvers(),
          cookies: cookieStore(WebSocket, {
            executionId,
            profileDir,
            journalDir,
            sessionBoundary,
          }),
          disconnected: Promise.withResolvers(),
        };
        const url = new URL("/chromium", base);
        url.protocol = "ws:";
        url.searchParams.set("token", token);
        url.searchParams.set("trackingId", trackingId);
        url.searchParams.set(
          "launch",
          JSON.stringify({
            headless: launchMode !== "headed",
            ...(extensions.length
              ? { ignoreDefaultArgs: ["--disable-extensions"] }
              : {}),
            userDataDir: profileDir,
            // The runtime must checkpoint profiles before Puppeteer's process signal handlers close Chrome.
            handleSIGINT: false,
            handleSIGTERM: false,
            handleSIGHUP: false,
            args: [
              `--browser-execution-id=${executionId}`,
              `--browser-launch-mode=${launchMode}`,
              `--browser-engine=${engine}`,
              ...(launchMode === "headed"
                ? [
                    `--window-size=${DEFAULT_VIRTUAL_DISPLAY_WIDTH},${DEFAULT_VIRTUAL_DISPLAY_HEIGHT}`,
                  ]
                : []),
              ...(engine === "cloakbrowser" ? [`--fingerprint=${fingerprint}`] : []),
              ...privacyArgs,
            ],
          }),
        );
        // Keep variable-length arguments in the root-owned execution descriptor.
        if (extensionsDir || allowedDomains.length) {
          await writeFile(
            join(root, "owner.json"),
            JSON.stringify({ uid, profileDir, debugPort, extensions, allowedDomains }),
            { mode: 0o600, signal },
          );
          signal.throwIfAborted();
        }
        launches.set(trackingId, entry);
        entry.socketStarted = performance.now();
        held = new WebSocket(url, { handshakeTimeout: 1800000 });
      } catch (error) {
        if (trackingId) launches.delete(trackingId);
        if (display) {
          try {
            await display.close();
          } catch (cleanupError) {
            if (cleanupError instanceof BrowserCleanupUnconfirmed) throw cleanupError;
            throw new BrowserCleanupUnconfirmed(cleanupError);
          }
        }
        throw error;
      }
      const onHeldDisconnect = () => {
        entry.unexpectedDisconnect ||=
          entry.ready && !entry.closeRequested && !entry.cancelled;
        entry.disconnected.resolve();
      };
      held.on("error", onHeldDisconnect);
      held.on("close", onHeldDisconnect);
      const abort = () => {
        if (signal.reason === BROWSER_CDP_LOST && !entry.closeRequested)
          entry.unexpectedDisconnect = true;
        entry.cancelled = true;
        // Disconnecting Browserless first can kill Chrome before native databases flush.
        if (entry.ready && (sessionBoundary || isDiscarding())) {
          entry.browser
            .close()
            .catch(() => {})
            .finally(() => held.terminate());
        } else held.terminate();
      };
      if (display) {
        display.closed
          .then(({ exitCode, signal: exitSignal }) => {
            entry.displayReady = false;
            if (entry.closeRequested || entry.cancelled) return;
            entry.displayCrashed = true;
            entry.unexpectedDisconnect = true;
            if (entry.managed)
              logWorkerLifecycle(
                "browser_display_crashed",
                { exitCode, signal: exitSignal },
                true,
              );
            abort();
            entry.disconnected.resolve();
          })
          .catch(() => {});
      }
      const close = () =>
        (entry.closing ??= (async () => {
          signal.removeEventListener("abort", abort);
          abort();
          // Failed launches include Browserless cleanup; late queued requests cannot pass the manager guard.
          await entry.starting?.catch(() => null);
          const child = entry.child;
          if (child && child.exitCode === null && child.signalCode === null) {
            const exited = entry.exited.promise;
            // Share one bounded graceful-exit deadline so cookies.save + flushNative cannot stack past pod grace.
            const deadline = Date.now() + (sessionBoundary ? 25000 : 5000);
            if (entry.stopping) {
              await Promise.race([
                entry.stopping.catch(() => {}),
                waitForExit(exited, Math.max(1, deadline - Date.now())),
              ]);
            }
            if (child.exitCode === null && child.signalCode === null) {
              const remaining = deadline - Date.now();
              if (remaining > 0) await waitForExit(exited, remaining);
            }
            if (child.exitCode === null && child.signalCode === null) {
              entry.forcedStop = true;
              // Puppeteer starts a detached process group on Linux. Fall back for non-group leaders.
              try {
                if (!child.pid || process.platform !== "linux") child.kill("SIGKILL");
                else process.kill(-child.pid, "SIGKILL");
              } catch (error) {
                if (
                  !(error instanceof Error && "code" in error && error.code === "ESRCH")
                )
                  throw error;
                child.kill("SIGKILL");
              }
            }
            const confirmed = await waitForExit(exited, 5000);
            if (!confirmed) throw Error("browser_process_exit_unconfirmed");
          }
          launches.delete(trackingId);
          entry.displayReady = false;
          let displayCloseError: unknown;
          if (entry.display) {
            try {
              await entry.display.close();
            } catch (error) {
              displayCloseError = error;
            }
          }
          const nativeFlushUnconfirmed = Boolean(
            sessionBoundary &&
              (entry.forcedStop ||
                child?.signalCode ||
                (child && child.exitCode !== 0)),
          );
          try {
            await entry.stopping;
            if (nativeFlushUnconfirmed)
              throw new VerifiedBrowserCheckpointFailure(
                Error(
                  "browser_profile_flush_unconfirmed_" +
                    (entry.forcedStop
                      ? "forced_kill"
                      : (child?.signalCode?.toLowerCase() ?? "nonzero_exit")),
                ),
                { nativeFlushUnconfirmed: true },
              );
          } catch (error) {
            if (displayCloseError) throw displayCloseError;
            // A failed save and a proven stop are separate outcomes. Preserve the
            // failure for lifecycle callers while permitting safe profile reuse.
            if (
              error === entry.checkpointFailure &&
              child &&
              (child.exitCode !== null || child.signalCode !== null)
            ) {
              throw new VerifiedBrowserCheckpointFailure(error, {
                nativeFlushUnconfirmed,
              });
            }
            throw error;
          }
          if (displayCloseError) throw displayCloseError;
        })()
          .catch((error) => {
            if (entry.managed)
              logWorkerLifecycle(
                "browser_shutdown_failed",
                {
                  code:
                    error instanceof VerifiedBrowserCheckpointFailure
                      ? error.message
                      : "browser_cleanup_unconfirmed",
                },
                true,
              );
            if (error instanceof VerifiedBrowserCheckpointFailure) throw error;
            throw new BrowserCleanupUnconfirmed(error);
          })
          .finally(async () => {
            if (entry.child?.exitCode === null && entry.child?.signalCode === null)
              return;
            entry.downloadSession?.close();
            await entry.downloadSession?.closed;
            entry.downloadSession = null;
          }));
      signal.addEventListener("abort", abort, { once: true });
      if (signal.aborted) abort();
      try {
        await new Promise<void>((resolve, reject) => {
          held.once("open", resolve);
          held.once("error", reject);
          held.once("close", () => reject(Error("browser_session_closed")));
        });
        if (entry.displayCrashed) throw Error("browser_display_crashed");
        if (entry.cancelled || !entry.browser?.wsEndpoint())
          throw Error("browser_session_missing");
        entry.ready = true;
        return {
          endpoint: entry.browser.wsEndpoint(),
          launchMode,
          displayReady: () => entry.displayReady === true,
          close,
          closed: entry.disconnected.promise,
          ...(entry.managed
            ? {
                launchTimings: {
                  ...entry.launchTimings,
                  browserlessHandshakeMs: performance.now() - entry.hookFinished,
                },
              }
            : {}),
        };
      } catch {
        await close();
        throw Error(
          entry.displayCrashed
            ? "browser_display_crashed"
            : entry.probeFailed
              ? "browser_renderer_probe_failed"
              : "browser_session_failed",
        );
      }
    },
  };
}
