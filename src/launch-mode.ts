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
