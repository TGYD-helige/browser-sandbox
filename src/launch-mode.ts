export type BrowserEngine = "cloakbrowser" | "chromium";

export function resolveBrowserEngine(value: string | undefined): BrowserEngine {
  if (value === undefined || value === "" || value === "cloakbrowser")
    return "cloakbrowser";
  if (value === "chromium") return value;
  throw Error("browser_engine_invalid");
}

export const browserBinaries = {
  cloakbrowser: {
    executable: "/opt/google/chrome/chrome",
    version: "/opt/browser-sandbox/chrome-version",
  },
  chromium: {
    executable: "/opt/chromium/chrome",
    version: "/opt/browser-sandbox/chromium-version",
  },
} as const;

export type BrowserLaunchMode = "headed" | "headless";

export const DEFAULT_VIRTUAL_DISPLAY_WIDTH = 1280;
export const DEFAULT_VIRTUAL_DISPLAY_HEIGHT = 720;
export const DEFAULT_VIRTUAL_DISPLAY_DEPTH = 24;
export const DEFAULT_VIRTUAL_DISPLAY_SIZE =
  `${DEFAULT_VIRTUAL_DISPLAY_WIDTH}x${DEFAULT_VIRTUAL_DISPLAY_HEIGHT}x${DEFAULT_VIRTUAL_DISPLAY_DEPTH}` as const;

export const DEBUG_PORT_BASE = 42000;
const VIRTUAL_DISPLAY_BASE = 100;

export function displayNumberForDebugPort(debugPort: number): number {
  return debugPort - DEBUG_PORT_BASE + VIRTUAL_DISPLAY_BASE;
}

export function resolveBrowserLaunchMode(
  value: string | undefined,
  defaultMode: BrowserLaunchMode,
): BrowserLaunchMode {
  if (value === undefined || value === "") return defaultMode;
  if (value === "headed" || value === "headless") return value;
  throw Error("browser_launch_mode_invalid");
}

/**
 * Normalizes controller-derived worker environment variables in one place so
 * Profile store origin derivation/removal always precedes worker creation.
 */
export function buildControllerWorkerEnvironment(
  env: Record<string, string | undefined>,
): { launchMode: BrowserLaunchMode; workerEnvironment: Record<string, string> } {
  const launchMode = resolveBrowserLaunchMode(env.BROWSER_LAUNCH_MODE, "headed");
  const workerEnvironment: Record<string, string> = {};
  for (const [key, value] of Object.entries(env)) {
    if (value !== undefined) workerEnvironment[key] = value;
  }
  workerEnvironment.BROWSER_ENGINE = resolveBrowserEngine(env.BROWSER_ENGINE);
  workerEnvironment.BROWSER_LAUNCH_MODE = launchMode;
  if (env.BROWSER_PROFILE_STORE_ROOT) {
    workerEnvironment.BROWSER_PROFILE_STORE_ORIGIN ??= `http://${env.BROWSER_CONTROLLER_CONTAINER ?? env.HOSTNAME}:8083`;
  } else {
    delete workerEnvironment.BROWSER_PROFILE_STORE_ORIGIN;
  }
  return { launchMode, workerEnvironment };
}
