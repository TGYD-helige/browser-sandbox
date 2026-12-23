import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { lstat, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { WebSocket, WebSocketServer } from "ws";
import { createController } from "../dist/controller.js";
import { createDockerBackend } from "../dist/docker-backend.js";
import { createGateway } from "../dist/gateway.js";
import {
  buildControllerWorkerEnvironment,
  DEFAULT_VIRTUAL_DISPLAY_SIZE,
  displayNumberForDebugPort,
  resolveBrowserLaunchMode,
} from "../dist/launch-mode.js";
import { createBrowserLauncher } from "../dist/launcher.js";
import { BrowserCleanupUnconfirmed } from "../dist/lifecycle-errors.js";
import { buildXauthorityBuffer, startVirtualDisplay } from "../dist/virtual-display.js";
import { WORKER_PROTOCOL } from "../dist/worker-protocol.js";

function fakeChildProcess({ pid = 12345, ignoreSignals = false } = {}) {
  const child = new EventEmitter();
  child.pid = pid ?? undefined;
  child.exitCode = null;
  child.signalCode = null;
  child.killedSignals = [];
  child.kill = (sig = "SIGTERM") => {
    child.killedSignals.push(sig);
    if (!ignoreSignals && child.exitCode === null && child.signalCode === null) {
      child.signalCode = sig;
      queueMicrotask(() => child.emit("exit", null, sig));
    }
    return true;
  };
  return child;
}

test("buildControllerWorkerEnvironment normalizes Profile store origin before worker creation", () => {
  const withStore = buildControllerWorkerEnvironment({
    BROWSER_PROFILE_STORE_ROOT: "/var/lib/profiles",
    BROWSER_CONTROLLER_CONTAINER: "ctrl-1",
  });
  assert.equal(withStore.launchMode, "headed");
  assert.equal(withStore.workerEnvironment.BROWSER_LAUNCH_MODE, "headed");
  assert.equal(
    withStore.workerEnvironment.BROWSER_PROFILE_STORE_ORIGIN,
    "http://ctrl-1:8083",
  );

  const withoutStore = buildControllerWorkerEnvironment({
    BROWSER_LAUNCH_MODE: "headless",
    BROWSER_PROFILE_STORE_ORIGIN: "http://stale:8083",
  });
  assert.equal(withoutStore.launchMode, "headless");
  assert.equal(withoutStore.workerEnvironment.BROWSER_LAUNCH_MODE, "headless");
  assert.equal(withoutStore.workerEnvironment.BROWSER_PROFILE_STORE_ORIGIN, undefined);
});

test("resolveBrowserLaunchMode enforces valid values and role defaults", () => {
  assert.equal(resolveBrowserLaunchMode(undefined, "headed"), "headed");
  assert.equal(resolveBrowserLaunchMode("", "headless"), "headless");
  assert.equal(resolveBrowserLaunchMode("headed", "headless"), "headed");
  assert.equal(resolveBrowserLaunchMode("headless", "headed"), "headless");
  assert.throws(
    () => resolveBrowserLaunchMode("gui", "headed"),
    /browser_launch_mode_invalid/,
  );
  assert.equal(DEFAULT_VIRTUAL_DISPLAY_SIZE, "1280x720x24");
  assert.equal(displayNumberForDebugPort(42000), 100);
  assert.equal(displayNumberForDebugPort(42005), 105);
});

test("buildXauthorityBuffer writes isolated MIT-MAGIC-COOKIE-1 entries", () => {
  const cookie = Buffer.alloc(16, 0xab);
  const buf = buildXauthorityBuffer(142, cookie, "worker-a");
  assert.equal(buf.readUInt16BE(0), 0xffff);
  assert.ok(buf.includes(Buffer.from("142", "ascii")));
  assert.ok(buf.includes(Buffer.from("MIT-MAGIC-COOKIE-1", "ascii")));
  assert.ok(buf.includes(cookie));
  assert.ok(buf.includes(Buffer.from("worker-a", "utf8")));
});

test("startVirtualDisplay isolates X11 auth, disables TCP, and cleans up socket and lock file", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "bs-xvfb-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const socketDir = join(root, ".X11-unix");
  const staleLock = join(root, ".X105-lock");
  await writeFile(staleLock, "99999\n");

  let spawned;
  const child = fakeChildProcess();
  const handle = await startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 105,
    signal: new AbortController().signal,
    socketDir,
    spawnProcess: (binary, args, options) => {
      spawned = { binary, args, options };
      queueMicrotask(() => {
        writeFile(join(socketDir, "X105"), "").catch(() => {});
        writeFile(staleLock, "12345\n").catch(() => {});
      });
      return child;
    },
  });
  t.after(() => handle.close());

  assert.equal(handle.display, ":105");
  assert.equal(spawned.binary, "Xvfb");
  assert.ok(spawned.args.includes("-nolisten"));
  assert.ok(spawned.args.includes("tcp"));
  assert.ok(spawned.args.includes(DEFAULT_VIRTUAL_DISPLAY_SIZE));
  assert.ok(spawned.args.includes("-auth"));
  assert.ok(spawned.args.includes(handle.xauthority));

  await handle.close();
  assert.deepEqual(child.killedSignals, ["SIGTERM"]);
  await assert.rejects(() => lstat(handle.configPath));
  await assert.rejects(() => lstat(join(root, "x11")));
  await assert.rejects(() => lstat(join(socketDir, "X105")));
  await assert.rejects(() => lstat(staleLock));
});

test("startVirtualDisplay fails cleanly when Xvfb is unavailable or cancelled", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "bs-xvfb-err-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const socketDir = join(root, ".X11-unix");

  await assert.rejects(
    () =>
      startVirtualDisplay({
        executionRoot: root,
        uid: process.getuid(),
        displayNumber: 106,
        signal: new AbortController().signal,
        socketDir,
        spawnProcess: () => {
          const child = fakeChildProcess({ pid: null });
          queueMicrotask(() =>
            child.emit("error", Object.assign(Error("ENOENT"), { code: "ENOENT" })),
          );
          return child;
        },
      }),
    /browser_display_unavailable/,
  );
  await assert.rejects(() => lstat(join(root, "display.json")));

  const controller = new AbortController();
  const child = fakeChildProcess();
  const spawned = Promise.withResolvers();
  const pending = startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 107,
    signal: controller.signal,
    socketDir,
    readyTimeoutMs: 5000,
    spawnProcess: () => {
      spawned.resolve();
      return child;
    },
  });
  await spawned.promise;
  controller.abort();
  await assert.rejects(() => pending, /browser_launch_cancelled/);
  assert.ok(child.killedSignals.includes("SIGTERM"));
  await assert.rejects(() => lstat(join(root, "display.json")));
});

test("launcher runs headed mode with isolated display, rejects missing display, and handles mid-session crash", async (t) => {
  let receivedLaunch;
  let browserChild;
  const server = createServer();
  const wss = new WebSocketServer({ server });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    wss.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const { port } = server.address();

  class FakeHooks {
    after() {}
  }
  class FakeBrowserManager {
    async getBrowserForRequest(req) {
      const browser = new EventEmitter();
      browserChild = fakeChildProcess();
      browser.process = () => browserChild;
      browser.wsEndpoint = () => "ws://127.0.0.1:42000/devtools/browser/test";
      browser.browser = {
        target: () => ({
          createCDPSession: async () => ({
            send: async () => {},
            detach: async () => {},
          }),
        }),
        close: async () => {
          browserChild.kill("SIGTERM");
        },
      };
      browser.close = async () => {
        browserChild.kill("SIGTERM");
      };
      await launcher.hooks.browser({ browser, req });
      return browser;
    }
  }

  let displayClosed = false;
  let displayCrash;
  const launcher = createBrowserLauncher({
    BrowserManager: FakeBrowserManager,
    Hooks: FakeHooks,
    config: {},
    fileSystem: {},
    WebSocket,
    base: `http://127.0.0.1:${port}`,
    token: "secret",
    privacyArgs: [],
    launchMode: "headed",
    engine: "chromium",
    cookieStore: () => ({ restore: async () => {}, save: async () => {} }),
    startDisplay: async ({ displayNumber }) => {
      const closed = Promise.withResolvers();
      displayCrash = () => closed.resolve({ exitCode: 1, signal: null });
      return {
        display: `:${displayNumber}`,
        xauthority: "/tmp/xauth",
        configPath: "/tmp/display.json",
        closed: closed.promise,
        close: async () => {
          displayClosed = true;
          closed.resolve({ exitCode: 0, signal: "SIGTERM" });
        },
      };
    },
  });

  wss.on("connection", async (ws, req) => {
    const parsed = new URL(req.url, `http://127.0.0.1:${port}`);
    receivedLaunch = JSON.parse(parsed.searchParams.get("launch"));
    try {
      await launcher.browserManager.getBrowserForRequest({ parsed });
    } catch {
      ws.close();
    }
  });

  const handle = await launcher.launch({
    executionId: "00000000-0000-4000-8000-000000000001",
    root: "/tmp/exec-1",
    uid: 100001,
    debugPort: 42005,
    profileDir: "/tmp/exec-1/profile",
    journalDir: undefined,
    fingerprint: "12345",
    signal: new AbortController().signal,
    sessionBoundary: false,
  });
  assert.equal(receivedLaunch.headless, false);
  assert.ok(receivedLaunch.args.includes("--browser-launch-mode=headed"));
  assert.ok(receivedLaunch.args.includes("--browser-engine=chromium"));
  assert.ok(!receivedLaunch.args.some((arg) => arg.startsWith("--fingerprint=")));
  assert.ok(receivedLaunch.args.includes("--window-size=1280,720"));
  assert.equal(handle.launchMode, "headed");
  assert.equal(handle.displayReady(), true);

  // Simulate mid-session display crash: must mark display not ready and disconnect browser.
  displayCrash();
  await handle.closed;
  assert.equal(handle.displayReady(), false);
  browserChild.kill("SIGTERM");
  await handle.close();
  assert.equal(displayClosed, true);

  // Unavailable display must never fall back to headless.
  const failingLauncher = createBrowserLauncher({
    BrowserManager: FakeBrowserManager,
    Hooks: FakeHooks,
    config: {},
    fileSystem: {},
    WebSocket,
    base: "http://127.0.0.1:1",
    token: "secret",
    privacyArgs: [],
    launchMode: "headed",
    startDisplay: async () => {
      throw Error("browser_display_unavailable");
    },
  });
  await assert.rejects(
    () =>
      failingLauncher.launch({
        executionId: "00000000-0000-4000-8000-000000000002",
        root: "/tmp/exec-2",
        uid: 100001,
        debugPort: 42006,
        profileDir: "/tmp/exec-2/profile",
        journalDir: undefined,
        fingerprint: "12345",
        signal: new AbortController().signal,
        sessionBoundary: false,
      }),
    /browser_display_unavailable/,
  );
});

test("docker backend validates BROWSER_LAUNCH_MODE and propagates default headed and explicit headless", async (t) => {
  assert.throws(
    () =>
      createDockerBackend({
        installation: "test",
        controllerContainer: "controller",
        image: `sha256:${"a".repeat(64)}`,
        seccomp: {},
        environment: { BROWSER_LAUNCH_MODE: "invalid" },
      }),
    /browser_launch_mode_invalid/,
  );

  const dir = await mkdtemp(join(tmpdir(), "bs-docker-env-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const socketPath = join(dir, "docker.sock");
  const createdEnvs = [];
  const server = createServer((req, res) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk;
    });
    req.on("end", () => {
      if (req.url?.endsWith("/networks/create")) {
        res.writeHead(201, { "content-type": "application/json" });
        res.end(JSON.stringify({ Id: "net-1" }));
        return;
      }
      if (req.url?.includes("/containers/create")) {
        createdEnvs.push(JSON.parse(body).Env);
        res.writeHead(500, { "content-type": "application/json" });
        res.end(JSON.stringify({ message: "stop after capture" }));
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({}));
    });
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));

  for (const [env, expected, unexpected] of [
    [
      undefined,
      ["BROWSER_LAUNCH_MODE=headed", "BROWSER_ENGINE=cloakbrowser"],
      ["BROWSER_PROFILE_STORE_ORIGIN="],
    ],
    [
      { BROWSER_LAUNCH_MODE: "headless", BROWSER_ENGINE: "chromium" },
      ["BROWSER_LAUNCH_MODE=headless", "BROWSER_ENGINE=chromium"],
      ["BROWSER_PROFILE_STORE_ORIGIN="],
    ],
    [
      buildControllerWorkerEnvironment({
        BROWSER_PROFILE_STORE_ROOT: "/var/lib/profiles",
        BROWSER_CONTROLLER_CONTAINER: "ctrl-1",
      }).workerEnvironment,
      ["BROWSER_LAUNCH_MODE=headed", "BROWSER_PROFILE_STORE_ORIGIN=http://ctrl-1:8083"],
      [],
    ],
    [
      buildControllerWorkerEnvironment({
        BROWSER_PROFILE_STORE_ORIGIN: "http://stale:8083",
      }).workerEnvironment,
      ["BROWSER_LAUNCH_MODE=headed"],
      ["BROWSER_PROFILE_STORE_ORIGIN="],
    ],
  ]) {
    const backend = createDockerBackend({
      installation: "test",
      controllerContainer: "controller",
      image: `sha256:${"a".repeat(64)}`,
      socketPath,
      seccomp: {},
      environment: env,
    });
    await assert.rejects(() =>
      backend.create(
        {
          executionId: "00000000-0000-4000-8000-000000000010",
          incarnation: "00000000-0000-4000-8000-000000000011",
        },
        AbortSignal.timeout(5000),
      ),
    );
    const captured = createdEnvs.at(-1);
    for (const item of expected) assert.ok(captured.includes(item));
    for (const prefix of unexpected)
      assert.ok(!captured.some((entry) => entry.startsWith(prefix)));
    assert.equal(
      captured.filter((entry) => entry.startsWith("BROWSER_LAUNCH_MODE=")).length,
      1,
    );
  }
});

test("CDP proxy forwards browser_display_unavailable as a sanitized 1011 close reason", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "bs-cdp-display-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const gateway = await createGateway({
    WebSocket,
    WebSocketServer,
    launch: async () => {
      throw Error("browser_display_unavailable");
    },
    healthy: async () => true,
    socketPath: join(dir, "control.sock"),
    port: 0,
    dataRoot: join(dir, "data"),
    resolvePeerUid: () => 20001,
    launchMode: "headed",
  });
  t.after(() => gateway.stop());

  const { wsEndpoint } = await gateway.command(
    { op: "register", executionId: "00000000-0000-4000-8000-000000000020" },
    true,
  );
  const closed = await new Promise((resolve, reject) => {
    const ws = new WebSocket(wsEndpoint);
    ws.once("close", (code, reason) => resolve({ code, reason: String(reason) }));
    ws.once("error", reject);
  });
  assert.deepEqual(closed, { code: 1011, reason: "browser_display_unavailable" });
});

test("startVirtualDisplay keeps slot occupied on unconfirmed exit and honours abort during readiness check", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "bs-xvfb-unconfirmed-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const socketDir = join(root, ".X11-unix");
  const lockPath = join(root, ".X108-lock");

  // 1. Child that ignores SIGTERM and SIGKILL: slot files must remain and close() must reject.
  const stubborn = fakeChildProcess({ ignoreSignals: true });
  const handle = await startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 108,
    signal: new AbortController().signal,
    socketDir,
    stopTimeoutMs: 25,
    spawnProcess: () => {
      queueMicrotask(() => {
        writeFile(join(socketDir, "X108"), "").catch(() => {});
        writeFile(lockPath, "999\n").catch(() => {});
      });
      return stubborn;
    },
  });
  // Emitting an error on an already-spawned child must not count as proof of exit.
  stubborn.emit("error", Error("ESRCH"));
  await assert.rejects(
    () => handle.close(),
    (error) => error instanceof BrowserCleanupUnconfirmed,
  );
  assert.deepEqual(stubborn.killedSignals, ["SIGTERM", "SIGKILL"]);
  assert.ok(await lstat(join(socketDir, "X108")));
  assert.ok(await lstat(lockPath));

  // Failed launch (readiness timeout) with a stubborn child must also throw BrowserCleanupUnconfirmed
  // so executions.ts keeps the Profile lease fenced and blocks a second launch.
  const stubbornTimeoutChild = fakeChildProcess({ ignoreSignals: true });
  let leaseReleased = false;
  let secondLaunchCalls = 0;
  const execDir = await mkdtemp(join(tmpdir(), "bs-exec-unconfirmed-"));
  t.after(() => rm(execDir, { recursive: true, force: true }));
  const { createExecutions } = await import("../dist/executions.js");
  const executions = await createExecutions({
    dataRoot: execDir,
    maxBrowsers: 1,
    getPort: () => 9222,
    startupTimeoutMs: 5000,
    maxSessionMs: 60_000,
    profileStore: {
      async acquire(_profileId, _executionId, _uid) {
        return {
          profileDir: join(execDir, "p1"),
          journalDir: join(execDir, "j1"),
          async release() {
            leaseReleased = true;
          },
        };
      },
    },
    launch: async (opts) => {
      secondLaunchCalls += 1;
      await startVirtualDisplay({
        executionRoot: opts.root,
        uid: opts.uid,
        displayNumber: 112,
        signal: opts.signal,
        socketDir,
        readyTimeoutMs: 25,
        stopTimeoutMs: 25,
        spawnProcess: () => stubbornTimeoutChild,
        checkReady: async () => false,
      });
      throw Error("unexpected_success");
    },
  });
  const executionId = "00000000-0000-4000-8000-000000000055";
  await executions.command(
    { op: "register", executionId, profileId: "prof-unconfirmed", executorUid: 100001 },
    true,
  );
  const entry = executions.get(executionId);
  await assert.rejects(
    () => executions.ensureStarted(entry),
    (error) => error instanceof BrowserCleanupUnconfirmed,
  );
  assert.equal(leaseReleased, false);
  await assert.rejects(
    () => executions.ensureStarted(entry),
    (error) => error instanceof BrowserCleanupUnconfirmed,
  );
  assert.equal(secondLaunchCalls, 1);

  // 2. Abort during the final readiness lstat barrier must cancel and clean up.
  const controller = new AbortController();
  const child = fakeChildProcess();
  const checkEntered = Promise.withResolvers();
  const releaseCheck = Promise.withResolvers();
  const pending = startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 109,
    signal: controller.signal,
    socketDir,
    spawnProcess: () => child,
    checkReady: async () => {
      checkEntered.resolve();
      await releaseCheck.promise;
      return true;
    },
  });
  await checkEntered.promise;
  controller.abort();
  releaseCheck.resolve();
  await assert.rejects(() => pending, /browser_launch_cancelled/);
  assert.ok(child.killedSignals.includes("SIGTERM"));
  await assert.rejects(() => lstat(join(root, "display.json")));

  // 3. Abort during pre-spawn setup barrier must never spawn Xvfb and must clean partial files.
  const preController = new AbortController();
  const preEntered = Promise.withResolvers();
  const preRelease = Promise.withResolvers();
  let preSpawnCalled = false;
  const prePending = startVirtualDisplay({
    executionRoot: root,
    uid: process.getuid(),
    displayNumber: 110,
    signal: preController.signal,
    socketDir,
    beforeSpawn: async () => {
      preEntered.resolve();
      await preRelease.promise;
    },
    spawnProcess: () => {
      preSpawnCalled = true;
      return fakeChildProcess();
    },
  });
  await preEntered.promise;
  preController.abort();
  preRelease.resolve();
  await assert.rejects(() => prePending, /browser_launch_cancelled/);
  assert.equal(preSpawnCalled, false);
  await assert.rejects(() => lstat(join(root, "display.json")));
  await assert.rejects(() => lstat(join(root, "x11")));
});

test("launcher propagates unconfirmed display exit as BrowserCleanupUnconfirmed", async (t) => {
  const server = createServer();
  const wss = new WebSocketServer({ server });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    wss.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const { port } = server.address();
  let browserChild;
  class FakeHooks {
    after() {}
  }
  class FakeBrowserManager {
    async getBrowserForRequest(req) {
      const browser = new EventEmitter();
      browserChild = fakeChildProcess();
      browser.process = () => browserChild;
      browser.wsEndpoint = () => "ws://127.0.0.1:42000/devtools/browser/test";
      browser.browser = { close: async () => browserChild.kill("SIGTERM") };
      browser.close = async () => browserChild.kill("SIGTERM");
      await launcher.hooks.browser({ browser, req });
      return browser;
    }
  }
  const launcher = createBrowserLauncher({
    BrowserManager: FakeBrowserManager,
    Hooks: FakeHooks,
    config: {},
    fileSystem: {},
    WebSocket,
    base: `http://127.0.0.1:${port}`,
    token: "secret",
    privacyArgs: [],
    launchMode: "headed",
    cookieStore: () => ({ restore: async () => {}, save: async () => {} }),
    startDisplay: async () => ({
      display: ":111",
      xauthority: "/tmp/xauth",
      configPath: "/tmp/display.json",
      closed: new Promise(() => {}),
      close: async () => {
        throw Error("browser_display_exit_unconfirmed");
      },
    }),
  });
  wss.on("connection", async (ws, req) => {
    const parsed = new URL(req.url, `http://127.0.0.1:${port}`);
    try {
      await launcher.browserManager.getBrowserForRequest({ parsed });
    } catch {
      ws.close();
    }
  });
  const handle = await launcher.launch({
    executionId: "00000000-0000-4000-8000-000000000030",
    root: "/tmp/exec-unconfirmed",
    uid: 100001,
    debugPort: 42011,
    profileDir: "/tmp/exec-unconfirmed/profile",
    journalDir: undefined,
    fingerprint: "12345",
    signal: new AbortController().signal,
    sessionBoundary: false,
  });
  browserChild.kill("SIGTERM");
  await assert.rejects(
    () => handle.close(),
    (error) => error instanceof BrowserCleanupUnconfirmed,
  );
});

test("controller_status refreshes launchMode and displayReady, reports refresh errors, and preserves legacy workers", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "bs-ctrl-status-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  let statusMode = "ready";
  const executionId = "00000000-0000-4000-8000-000000000040";
  const controller = await createController({
    installationId: "test",
    stateDirectory: dir,
    port: 0,
    controlPort: 0,
    launchMode: "headed",
    reconciliationMs: 60_000,
    backend: {
      async create(placement) {
        return {
          id: "w-1",
          executionId: placement.executionId,
          incarnation: placement.incarnation,
          origin: "http://127.0.0.1:8081",
          runtime: {
            async request(req) {
              if (req.op === "register")
                return {
                  wsEndpoint: "ws://127.0.0.1:9222/execution/abc",
                  cdpReference: "/execution/abc",
                  viewerToken: "a".repeat(64),
                  viewerReplacementSupported: true,
                };
              if (req.op === "worker_status") {
                if (statusMode === "fail") throw Error("browser_control_unavailable");
                if (statusMode === "legacy")
                  return {
                    protocol: WORKER_PROTOCOL,
                    session: { state: "live", connectedClients: 1, generation: "g1" },
                    takeover: "automation",
                    pendingAuth: 0,
                    controlPending: false,
                  };
                return {
                  protocol: WORKER_PROTOCOL,
                  session: { state: "live", connectedClients: 1, generation: "g1" },
                  takeover: "automation",
                  pendingAuth: 0,
                  controlPending: false,
                  launchMode: "headed",
                  displayReady: statusMode === "ready",
                };
              }
              return { stopped: true };
            },
          },
        };
      },
      async list() {
        return [];
      },
      async remove() {},
    },
  });
  t.after(() => controller.stop());

  const endpoint = await controller.command({ op: "register", executionId });
  await fetch(endpoint.wsEndpoint.replace(/^ws/, "http") + "/files/probe").catch(
    () => {},
  );
  const first = await controller.command({ op: "controller_status", executionId });
  assert.equal(first.launchMode, "headed");
  assert.equal(first.execution.launchMode, "headed");
  assert.equal(first.execution.displayReady, true);
  assert.equal(first.execution.idleProtection, "clients");
  assert.equal(first.execution.statusError, undefined);
  assert.equal(typeof first.execution.checkedAt, "number");

  // Direct ready -> legacy transition must not reuse cached display fields.
  statusMode = "legacy";
  const legacy = await controller.command({ op: "controller_status", executionId });
  assert.equal(legacy.launchMode, "headed");
  assert.equal(legacy.execution.launchMode, undefined);
  assert.equal(legacy.execution.displayReady, undefined);
  assert.equal(legacy.execution.idleProtection, "clients");
  assert.equal(legacy.execution.statusError, undefined);

  // Refresh failure atomically updates idleProtection to unknown, sets statusError, and clears display fields.
  statusMode = "fail";
  const failed = await controller.command({ op: "controller_status", executionId });
  assert.equal(failed.execution.launchMode, undefined);
  assert.equal(failed.execution.displayReady, undefined);
  assert.equal(failed.execution.idleProtection, "unknown");
  assert.equal(failed.execution.statusError, "browser_control_unavailable");
  assert.equal(typeof failed.execution.checkedAt, "number");

  // Subsequent recovery restores consistent status fields and clears statusError.
  statusMode = "ready";
  const recovered = await controller.command({ op: "controller_status", executionId });
  assert.equal(recovered.execution.launchMode, "headed");
  assert.equal(recovered.execution.displayReady, true);
  assert.equal(recovered.execution.idleProtection, "clients");
  assert.equal(recovered.execution.statusError, undefined);
});

test("controller rejects an unrecognized engine before allocating a worker", () => {
  assert.throws(
    () => buildControllerWorkerEnvironment({ BROWSER_ENGINE: "/tmp/chrome" }),
    /browser_engine_invalid/,
  );
});
