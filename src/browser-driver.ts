import type { BrowserLaunchMode } from "./launch-mode.js";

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
  root?: string;
  uid?: number;
  debugPort?: number;
  profileDir: string;
  journalDir?: string;
  fingerprint: string;
  signal: AbortSignal;
  sessionBoundary: boolean;
  isDiscarding?: () => boolean;
  filesDir?: string;
  allowedDomains?: string[];
}

/** Narrow seam isolating browser process management (e.g. Browserless or a direct launcher). */
export interface BrowserDriver {
  launch(spec: BrowserLaunchSpec): Promise<BrowserHandle>;
  healthy(signal?: AbortSignal): Promise<boolean>;
  stop(): Promise<void>;
}

export function createBrowserDriver(driver: BrowserDriver): BrowserDriver {
  return driver;
}
