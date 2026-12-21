import { type ChildProcess, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmod, chown, lstat, mkdir, rm, unlink, writeFile } from "node:fs/promises";
import { hostname } from "node:os";
import { dirname, join } from "node:path";
import timers from "node:timers/promises";
import { DEFAULT_VIRTUAL_DISPLAY_SIZE } from "./launch-mode.js";

export interface VirtualDisplayHandle {
  display: string;
  xauthority: string;
  configPath: string;
  closed: Promise<{ exitCode: number | null; signal: NodeJS.Signals | null }>;
  close(): Promise<void>;
}

export interface VirtualDisplayOptions {
  executionRoot: string;
  uid: number;
  displayNumber: number;
  signal: AbortSignal;
  size?: string;
  readyTimeoutMs?: number;
  binary?: string;
  socketDir?: string;
  spawnProcess?: typeof spawn;
}

const DISPLAY_MIN = 1;
const DISPLAY_MAX = 9999;

function encodeXauthEntry(
  family: number,
  address: Buffer,
  displayNumber: string,
  cookie: Buffer,
) {
  const num = Buffer.from(displayNumber, "ascii");
  const name = Buffer.from("MIT-MAGIC-COOKIE-1", "ascii");
  const part = (buf: Buffer) => {
    const len = Buffer.alloc(2);
    len.writeUInt16BE(buf.length, 0);
    return Buffer.concat([len, buf]);
  };
  const header = Buffer.alloc(2);
  header.writeUInt16BE(family, 0);
  return Buffer.concat([header, part(address), part(num), part(name), part(cookie)]);
}

export function buildXauthorityBuffer(
  displayNumber: number,
  cookie = randomBytes(16),
  host = hostname(),
) {
  const display = String(displayNumber);
  return Buffer.concat([
    // FamilyWild allows local client auth regardless of container hostname changes.
    encodeXauthEntry(0xffff, Buffer.alloc(0), display, cookie),
    // FamilyLocal matches standard hostname-scoped X11 clients.
    encodeXauthEntry(0x0100, Buffer.from(host, "utf8"), display, cookie),
  ]);
}

export async function waitForExit(exited: Promise<unknown>, timeoutMs: number) {
  const timer = new AbortController();
  try {
    return await Promise.race([
      exited.then(() => true),
      timers.setTimeout(timeoutMs, false, { signal: timer.signal }),
    ]);
  } finally {
    timer.abort();
  }
}

/**
 * Starts an execution-private Xvfb server with TCP disabled and per-execution
 * MIT-MAGIC-COOKIE-1 authorization so concurrent executions cannot observe or
 * inject input into one another's display.
 */
export async function startVirtualDisplay({
  executionRoot,
  uid,
  displayNumber,
  signal,
  size = DEFAULT_VIRTUAL_DISPLAY_SIZE,
  readyTimeoutMs = 10_000,
  binary = "Xvfb",
  socketDir = "/tmp/.X11-unix",
  spawnProcess = spawn,
}: VirtualDisplayOptions): Promise<VirtualDisplayHandle> {
  signal.throwIfAborted();
  if (
    !Number.isInteger(displayNumber) ||
    displayNumber < DISPLAY_MIN ||
    displayNumber > DISPLAY_MAX
  )
    throw Error("browser_display_unavailable");

  const display = `:${displayNumber}`;
  const x11Dir = join(executionRoot, "x11");
  const xauthority = join(x11Dir, "Xauthority");
  const configPath = join(executionRoot, "display.json");
  const socketPath = join(socketDir, `X${displayNumber}`);
  const lockPath = join(dirname(socketDir), `.X${displayNumber}-lock`);

  const isRoot = typeof process.getuid === "function" && process.getuid() === 0;
  // Ensure the X11 socket directory is world-writable with sticky bit owned by root
  // so distinct execution UIDs cannot block one another on a fresh container.
  await mkdir(socketDir, { recursive: true, mode: 0o1777 });
  if (isRoot) {
    await chown(socketDir, 0, 0).catch(() => {});
    await chmod(socketDir, 0o1777).catch(() => {});
  }

  await mkdir(x11Dir, { recursive: true, mode: 0o700 });
  await writeFile(xauthority, buildXauthorityBuffer(displayNumber), { mode: 0o600 });
  if (isRoot) {
    await chown(x11Dir, uid, uid);
    await chown(xauthority, uid, uid);
  }
  await writeFile(configPath, JSON.stringify({ display, xauthority }), { mode: 0o600 });

  // Remove any stale Unix socket and lock file from a previously crashed display slot.
  await unlink(socketPath).catch(() => {});
  await unlink(lockPath).catch(() => {});

  const args = [
    display,
    "-screen",
    "0",
    size,
    "-nolisten",
    "tcp",
    "-noreset",
    "-auth",
    xauthority,
  ];
  let child: ChildProcess;
  try {
    child = spawnProcess(binary, args, {
      stdio: "ignore",
      ...(isRoot ? { uid, gid: uid } : {}),
      env: {
        PATH: process.env.PATH,
        XAUTHORITY: xauthority,
      },
    });
  } catch (error) {
    await cleanupFiles();
    throw Error("browser_display_unavailable", { cause: error });
  }

  let spawnError: Error | undefined;
  let exitedInfo:
    | { exitCode: number | null; signal: NodeJS.Signals | null }
    | undefined;
  const closed = Promise.withResolvers<{
    exitCode: number | null;
    signal: NodeJS.Signals | null;
  }>();

  child.once("error", (error) => {
    spawnError = error;
    if (!exitedInfo) {
      exitedInfo = { exitCode: null, signal: null };
      closed.resolve(exitedInfo);
    }
  });
  child.once("exit", (exitCode, exitSignal) => {
    exitedInfo = { exitCode, signal: exitSignal };
    closed.resolve(exitedInfo);
  });

  async function cleanupFiles() {
    await rm(configPath, { force: true }).catch(() => {});
    await rm(x11Dir, { recursive: true, force: true }).catch(() => {});
    await unlink(socketPath).catch(() => {});
    await unlink(lockPath).catch(() => {});
  }

  let closing: Promise<void> | undefined;
  const close = () =>
    (closing ??= (async () => {
      if (!exitedInfo && child.exitCode === null && child.signalCode === null) {
        try {
          child.kill("SIGTERM");
        } catch {}
        const stopped = await waitForExit(closed.promise, 2000);
        if (
          !stopped &&
          !exitedInfo &&
          child.exitCode === null &&
          child.signalCode === null
        ) {
          try {
            child.kill("SIGKILL");
          } catch {}
          await waitForExit(closed.promise, 2000);
        }
      }
      await cleanupFiles();
    })());

  const deadline = Date.now() + readyTimeoutMs;
  try {
    while (true) {
      if (signal.aborted) throw Error("browser_launch_cancelled");
      if (spawnError) throw Error("browser_display_unavailable", { cause: spawnError });
      if (exitedInfo) throw Error("browser_display_start_failed");
      const ready = await lstat(socketPath).then(
        () => true,
        () => false,
      );
      if (ready && !exitedInfo && !spawnError) break;
      if (Date.now() >= deadline) throw Error("browser_display_start_timeout");
      await timers.setTimeout(25, undefined, { signal }).catch(() => {});
    }
  } catch (error) {
    await close();
    if (signal.aborted) throw Error("browser_launch_cancelled", { cause: error });
    throw error;
  }

  return {
    display,
    xauthority,
    configPath,
    closed: closed.promise,
    close,
  };
}
