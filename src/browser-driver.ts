import { randomBytes } from "node:crypto";
import type { BrowserEngine, BrowserLaunchMode } from "./launch-mode.js";
import { createBrowserLauncher } from "./launcher.js";
import { createBrowserLimiter } from "./limiter.js";
import { BROWSER_PRIVACY_ARGS } from "./privacy.js";
import { verifyExecutionRenderer } from "./probe.js";
export interface BrowserHandle {
  endpoint: string;
  launchMode?: BrowserLaunchMode;
  displayReady?(): boolean;
  close(): Promise<void>;
  closed?: Promise<unknown>;
  launchTimings?: Record<string, number>;
}

export interface BrowserLaunchSpec {
  executionId: string;
  root: string;
  uid: number;
  debugPort: number;
  profileDir: string;
  journalDir?: string;
  fingerprint: string;
  signal: AbortSignal;
  sessionBoundary: boolean;
  isDiscarding(): boolean;
  filesDir?: string;
  allowedDomains?: string[];
}
export interface BrowserDriver {
  launch(spec: BrowserLaunchSpec): Promise<BrowserHandle>;
  healthy(signal: AbortSignal): Promise<boolean>;
  stop(): Promise<void>;
}
export async function startBrowserlessDriver({
  WebSocket,
  engine,
  launchMode,
  workerExecutionId,
  onImported,
}: {
  WebSocket: typeof import("ws").default;
  engine: BrowserEngine;
  launchMode: BrowserLaunchMode;
  workerExecutionId?: string;
  onImported(): void;
}): Promise<BrowserDriver> {
  const probeAtStartup = !workerExecutionId;
  // Set before loading Browserless: the secret never enters execution environments.
  const token = (process.env.TOKEN = randomBytes(32).toString("hex"));

  const {
    Browserless,
    BrowserManager,
    Config,
    FileSystem,
    Hooks,
    Limiter,
    Metrics,
    Monitoring,
    WebHooks,
  } = await import(process.env.APP_DIR + "/build/exports.js");
  onImported();

  const config = new Config(),
    fileSystem = new FileSystem(config);
  const base = `http://127.0.0.1:${process.env.PORT}`;
  const { hooks, browserManager, launch } = createBrowserLauncher({
    BrowserManager,
    Hooks,
    config,
    fileSystem,
    WebSocket,
    base,
    token,
    privacyArgs: BROWSER_PRIVACY_ARGS,
    workerExecutionId,
    launchMode,
    engine,
    verifyRenderer: probeAtStartup ? undefined : verifyExecutionRenderer,
    extensionsDir: process.env.BROWSER_EXTENSIONS_DIR,
  });
  const metrics = new Metrics(),
    monitoring = new Monitoring(config),
    webhooks = new WebHooks(config);
  const limiter = createBrowserLimiter(
    Limiter,
    config,
    metrics,
    monitoring,
    webhooks,
    hooks,
  );
  const backend = new Browserless({
    config,
    fileSystem,
    hooks,
    browserManager,
    limiter,
    metrics,
    monitoring,
    webhooks,
  });
  await backend.start();

  const healthUrl = new URL("/active", base);
  healthUrl.searchParams.set("token", token);

  let stopping: Promise<void> | undefined;
  return {
    launch,
    healthy: async (signal) => !stopping && (await fetch(healthUrl, { signal })).ok,
    stop: () => (stopping ??= Promise.resolve().then(() => backend.stop())),
  };
}
