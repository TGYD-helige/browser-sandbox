import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { EventEmitter, once } from "node:events";
import fs, { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket, { WebSocketServer } from "ws";
import { createGateway } from "../dist/gateway.js";
import { createBrowserLauncher } from "../dist/launcher.js";
import {
  BrowserCleanupUnconfirmed,
  VerifiedBrowserCheckpointFailure,
} from "../dist/lifecycle-errors.js";

const deferred = () => Promise.withResolvers();

for (const quiesce of [false, true])
  test(`checkpoint failure remains visible but verified retirement permits a new generation (quiesce=${quiesce})`, async () => {
    const WS = WebSocket;
    const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    await once(upstream, "listening");
    upstream.on("connection", (socket) =>
      socket.on("message", (data) => socket.send(data)),
    );
    const root = await mkdtemp(join(tmpdir(), "browser-checkpoint-retirement-"));
    const exitGate = deferred(),
      closeStarted = deferred();
    let checkpoints = 0,
      launches = 0;
    const f = fixture(() => ({
      restore: async () => {},
      save: async () => {
        if (++checkpoints === 1) throw Error("browser_cookie_save_failed");
      },
    }));
    const browsers = [],
      peers = [],
      handles = [];
    const gateway = await createGateway({
      WebSocket: WS,
      WebSocketServer: WebSocketServer,
      healthy: async () => true,
      port: 0,
      dataRoot: join(root, "data"),
      socketPath: join(root, "control.sock"),
      launch: async (entry) => {
        const n = launches++,
          pending = f.launch(entry);
        const starting = f.browserManager.getBrowserForRequest(f.req(n));
        const browser = f.browser(`ws://127.0.0.1:${upstream.address().port}`);
        browser.close = async () => {
          if (n === 0) {
            closeStarted.resolve();
            await exitGate.promise;
          }
          browser.exit();
        };
        browsers.push(browser);
        f.requests[n].resolve(browser);
        await starting;
        f.sockets[n].emit("open");
        const handle = await pending;
        handles.push(handle);
        return handle;
      },
    });
    const executionId = "11111111-1111-4111-8111-111111111111";
    try {
      const { wsEndpoint } = await gateway.command({
        op: "register",
        executionId,
        workspace: join(root, "workspace"),
      });
      const first = new WS(wsEndpoint);
      peers.push(first);
      first.on("error", () => {});
      await once(first, "open");
      const before = once(first, "message");
      first.send("before");
      assert.equal(String((await before)[0]), "before");
      const checkpoint = browsers[0].close();
      checkpoint.catch(() => {});
      await closeStarted.promise;
      // The socket can disappear before Chrome exits. It is not shutdown proof.
      f.sockets[0].emit("close");
      let settled = false;
      const retired = quiesce
        ? gateway.command({ op: "quiesce", executionId })
        : handles[0].close();
      retired.then(
        () => {
          settled = true;
        },
        () => {
          settled = true;
        },
      );
      await delay(20);
      assert.equal(settled, false);
      assert.equal(launches, 1);
      exitGate.resolve();
      await assert.rejects(checkpoint, /browser_cookie_save_failed/);
      await assert.rejects(retired, /browser_cookie/);
      // No command is replayed. A new connection may use only the verified-dead generation's profile.
      const resumed = await gateway.command({
        op: "register",
        executionId,
        workspace: join(root, "workspace"),
      });
      const second = new WS(resumed.wsEndpoint);
      peers.push(second);
      second.on("error", () => {});
      const after = new Promise((resolve, reject) => {
        second.once("message", (data) => resolve(String(data)));
        second.once("close", () =>
          reject(Error("verified retirement still blocks reconnect")),
        );
        second.once("error", reject);
      });
      second.once("open", () => second.send("after"));
      assert.equal(await after, "after");
      assert.equal(launches, 2);
      browsers[0].exit(); // late old-generation event cannot retire the new browser
      const late = once(second, "message");
      second.send("late");
      assert.equal(String((await late)[0]), "late");
      // Finish the live replacement through the host. The earlier retirement
      // needed a checkpoint for reconnect, but finish discards this profile.
      assert.equal(checkpoints, 1);
      assert.deepEqual(await gateway.command({ op: "finish", executionId }), {
        stopped: true,
        credentialsScrubbed: true,
      });
      assert.equal(browsers[1].process().exitCode, 0);
      assert.equal(checkpoints, 1);
      await assert.rejects(
        gateway.command({ op: "register", executionId }),
        /browser_execution_revoked/,
      );
    } finally {
      exitGate.resolve();
      for (const peer of peers) peer.terminate();
      for (const browser of browsers) browser.exit();
      await gateway.stop().catch(() => {});
      for (const socket of upstream.clients) socket.terminate();
      await new Promise((resolve) => upstream.close(resolve));
      await rm(root, { recursive: true, force: true });
    }
  });
function fixture(
  cookieStore = () => ({ restore: async () => {}, save: async () => {} }),
  extensionsDir = undefined,
  workerExecutionId = undefined,
  verifyRenderer = undefined,
  connectDownloads = async () => ({
    call: async () => {},
    close() {},
    closed: Promise.resolve(),
  }),
) {
  const sockets = [],
    requests = [];
  const socketCreated = deferred();
  class Socket extends EventEmitter {
    constructor(url) {
      super();
      this.url = url;
      sockets.push(this);
      socketCreated.resolve();
    }
    terminate() {
      this.closed = true;
      queueMicrotask(() => this.emit("close"));
    }
  }
  class Manager {
    constructor(_config, hooks) {
      this.hooks = hooks;
    }
    async getBrowserForRequest(req) {
      const gate = deferred();
      requests.push(gate);
      const browser = await gate.promise;
      await this.hooks.browser({ browser, req });
      return browser;
    }
  }
  const runtime = createBrowserLauncher({
    BrowserManager: Manager,
    Hooks: class {
      async after() {}
    },
    WebSocket: Socket,
    connectDownloads,
    base: "http://localhost",
    token: "test",
    privacyArgs: [],
    extensionsDir,
    workerExecutionId,
    verifyRenderer,
    cookieStore,
  });
  const req = (index) => ({ parsed: sockets[index].url });
  function browser(endpoint = "ws://localhost/browser") {
    const child = new EventEmitter();
    child.exitCode = null;
    child.signalCode = null;
    child.kill = () => {
      throw Error("unexpected fallback kill");
    };
    return Object.assign(new EventEmitter(), {
      process: () => child,
      wsEndpoint: () => endpoint,
      async close() {
        this.emit("close");
      },
      exit() {
        child.exitCode = 0;
        child.emit("exit", 0, null);
      },
    });
  }
  const start = (signal) =>
    runtime.launch({
      executionId: "same-workspace",
      root: extensionsDir,
      profileDir: "/workspace/browser-data",
      fingerprint: "1",
      signal,
    });
  return {
    ...runtime,
    sockets,
    requests,
    req,
    browser,
    start,
    socketCreated: socketCreated.promise,
  };
}

test("a rejected managed renderer probe prevents Browserless admission", {
  timeout: 2000,
}, async () => {
  const gate = deferred();
  gate.promise.catch(() => {});
  const started = deferred();
  const f = fixture(undefined, undefined, "same-workspace", async () => {
    started.resolve();
    await gate.promise;
  });
  const pending = f.start(new AbortController().signal);
  await f.socketCreated;
  const browser = f.browser();
  const browserless = f.browserManager.getBrowserForRequest(f.req(0)).then(
    () => f.sockets[0].emit("open"),
    async () => {
      browser.exit();
      f.sockets[0].emit("close");
    },
  );
  f.requests[0].resolve(browser);
  try {
    await Promise.race([started.promise, browserless]);
    gate.reject(Error("test renderer failure"));
    await assert.rejects(pending, /browser_renderer_probe_failed/);
  } finally {
    gate.resolve();
    browser.exit();
    f.sockets[0].terminate();
    await browserless;
  }
});

test("a cancelled managed renderer probe does not report a renderer failure", {
  timeout: 2000,
}, async (t) => {
  const logs = [];
  t.mock.method(console, "error", (line) => logs.push(JSON.parse(line)));
  const started = deferred();
  const f = fixture(
    undefined,
    undefined,
    "same-workspace",
    async (_endpoint, signal) => {
      started.resolve();
      await once(signal, "abort");
      throw Error("browser_cdp_closed");
    },
  );
  const abort = new AbortController();
  const pending = f.start(abort.signal);
  await f.socketCreated;
  const browser = f.browser();
  const browserless = f.browserManager
    .getBrowserForRequest(f.req(0))
    .catch(() => browser.exit());
  f.requests[0].resolve(browser);
  try {
    await started.promise;
    abort.abort();
    await assert.rejects(pending, /browser_session_failed/);
    assert.deepEqual(logs, []);
  } finally {
    abort.abort();
    browser.exit();
    await browserless;
  }
});

for (const first of ["gateway", "Browserless", "Browserless timeout"]) {
  test(`a worker classifies Chrome exit after ${first} disconnects first`, {
    timeout: 3000,
  }, async (t) => {
    const root = await mkdtemp(join(tmpdir(), "browser-unexpected-cdp-loss-"));
    const executionId = "11111111-1111-4111-8111-111111111111";
    const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    const logs = [];
    t.mock.method(console, "error", (line) => logs.push(JSON.parse(line)));
    let gateway, client, browser;
    t.after(async () => {
      client?.terminate();
      browser?.exit();
      try {
        await gateway?.stop();
      } finally {
        for (const socket of upstream.clients) socket.terminate();
        await new Promise((resolve) => upstream.close(resolve));
        await rm(root, { recursive: true, force: true });
      }
    });
    await once(upstream, "listening");
    const f = fixture(undefined, undefined, executionId);
    browser = f.browser(`ws://127.0.0.1:${upstream.address().port}`);
    gateway = await createGateway({
      WebSocket,
      WebSocketServer,
      workerExecutionId: executionId,
      healthy: async () => true,
      port: 0,
      dataRoot: join(root, "data"),
      socketPath: join(root, "control.sock"),
      async launch(options) {
        const pending = f.launch(options);
        const starting = f.browserManager.getBrowserForRequest(f.req(0));
        f.requests[0].resolve(browser);
        await starting;
        f.sockets[0].emit("open");
        return pending;
      },
    });
    const { wsEndpoint } = await gateway.command({ op: "register", executionId });
    const connected = once(upstream, "connection");
    client = new WebSocket(wsEndpoint);
    const [native] = await connected;
    const closed = once(client, "close");
    if (first === "Browserless timeout")
      await f.hooks.after({ status: "timedout", req: f.req(0) });
    if (first === "gateway") native.terminate();
    else f.sockets[0].emit("close");
    await closed;
    browser.emit("close");
    browser.exit();
    assert.deepEqual(
      logs,
      first === "Browserless timeout"
        ? []
        : [{ event: "browser_unexpected_exit", exitCode: 0, signal: null }],
    );
  });
}

for (const order of ["exit first", "CDP disconnect first", "requested shutdown"]) {
  test(`managed Chrome exit logging with ${order}`, async (t) => {
    const logs = [];
    t.mock.method(console, "error", (line) => logs.push(JSON.parse(line)));
    const f = fixture(undefined, undefined, "same-workspace");
    const pending = f.start(new AbortController().signal);
    await f.socketCreated;
    const starting = f.browserManager.getBrowserForRequest(f.req(0));
    const browser = f.browser("ws://localhost/private-token");
    f.requests[0].resolve(browser);
    await starting;
    f.sockets[0].emit("open");
    const handle = await pending;
    if (order === "CDP disconnect first") browser.emit("close");
    if (order !== "exit first") await browser.close();
    browser.exit();
    f.sockets[0].emit("close");
    await handle.close();
    assert.deepEqual(
      logs,
      order === "requested shutdown"
        ? []
        : [{ event: "browser_unexpected_exit", exitCode: 0, signal: null }],
    );
  });
}

test("launcher enables configured extensions without bypassing other Chrome defaults", async () => {
  const root = await mkdtemp(join(tmpdir(), "browser-launch-extensions-"));
  try {
    await mkdir(join(root, "example"));
    await writeFile(join(root, "example", "manifest.json"), "{}");
    const f = fixture(undefined, root);
    const pending = f.start(new AbortController().signal);
    await f.socketCreated;
    const options = JSON.parse(f.sockets[0].url.searchParams.get("launch"));
    assert.deepEqual(options.ignoreDefaultArgs, ["--disable-extensions"]);
    assert.deepEqual(
      JSON.parse(await fs.readFile(join(root, "owner.json"), "utf8")).extensions,
      [join(root, "example")],
    );
    assert(!options.args.some((arg) => arg.startsWith("--load-extension")));
    assert.equal(options.headless, true);
    const starting = f.browserManager.getBrowserForRequest(f.req(0));
    const browser = f.browser();
    f.requests[0].resolve(browser);
    await starting;
    f.sockets[0].emit("open");
    const handle = await pending;
    browser.exit();
    await handle.close();
    const abort = new AbortController();
    abort.abort();
    await assert.rejects(f.start(abort.signal), { name: "AbortError" });
    assert.equal(f.sockets.length, 1);
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a stalled extension scan does not block gateway finish or publish a late browser", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "browser-stalled-extensions-"));
  const entered = deferred(),
    release = deferred();
  const opendir = fs.opendir;
  let scans = 0,
    released = 0;
  t.mock.method(fs, "opendir", async (...args) => {
    if (args[0] === join(root, "extensions")) {
      scans++;
      entered.resolve();
      await release.promise;
    }
    return opendir(...args);
  });
  syncBuiltinESMExports();
  const f = fixture(undefined, join(root, "extensions"));
  await mkdir(join(root, "extensions"));
  const gateway = await createGateway({
    WebSocket,
    WebSocketServer,
    healthy: async () => true,
    port: 0,
    dataRoot: join(root, "data"),
    socketPath: join(root, "control.sock"),
    startupTimeoutMs: 200,
    launch: f.launch,
    resolvePeerUid: async () => 100001,
    profileStore: {
      acquire: async () => ({
        profileDir: join(root, "profile"),
        journalDir: join(root, "journal"),
        release: async () => {
          released++;
        },
      }),
    },
  });
  const executionId = "11111111-1111-4111-8111-111111111111";
  let peer;
  try {
    const { wsEndpoint } = await gateway.command(
      { op: "register", executionId, executorUid: 100001, profileId: "test/profile" },
      true,
    );
    peer = new WebSocket(wsEndpoint);
    peer.on("error", () => {});
    const closed = once(peer, "close");
    await entered.promise;
    await closed;
    await Promise.race([
      gateway.command({ op: "finish", executionId }, true),
      delay(1000).then(() => {
        throw Error("finish waited for the extension filesystem");
      }),
    ]);
    assert.equal(released, 1);
    for (let attempt = 0; attempt < 5; attempt++) {
      await assert.rejects(
        f.start(new AbortController().signal),
        /browser_extensions_scan_busy/,
      );
    }
    assert.equal(scans, 1);
    release.resolve();
    await delay(30);
    assert.equal(f.sockets.length, 0);
  } finally {
    release.resolve();
    peer?.terminate();
    await gateway.stop();
    t.mock.restoreAll();
    syncBuiltinESMExports();
    await rm(root, { recursive: true, force: true });
  }
});

test("long extension paths stay out of the Browserless request", async () => {
  const root = await mkdtemp(join(tmpdir(), "browser-long-extensions-"));
  try {
    for (let i = 0; i < 32; i++) {
      const path = join(root, `${i}-${"扩".repeat(30)}`);
      await mkdir(path);
      await writeFile(join(path, "manifest.json"), "{}");
    }
    const f = fixture(undefined, root);
    const pending = f.start(new AbortController().signal);
    await Promise.race([pending, f.socketCreated]);
    assert(f.sockets[0].url.href.length < 4096);
    const owner = JSON.parse(await fs.readFile(join(root, "owner.json"), "utf8"));
    assert.equal(owner.extensions.length, 32);
    const starting = f.browserManager.getBrowserForRequest(f.req(0));
    const browser = f.browser();
    f.requests[0].resolve(browser);
    await starting;
    f.sockets[0].emit("open");
    const handle = await pending;
    browser.exit();
    await handle.close();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("a failed startup cannot claim retirement when process termination throws", async () => {
  const f = fixture(),
    abort = new AbortController();
  const pending = f.start(abort.signal);
  pending.catch(() => {});
  const starting = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser();
  f.requests[0].resolve(browser);
  await starting;
  try {
    abort.abort();
    await assert.rejects(
      pending,
      (error) => error instanceof BrowserCleanupUnconfirmed,
    );
    assert.equal(browser.process().exitCode, null);
  } finally {
    browser.exit();
  }
});

test("SIGKILL without an exit event has a bounded unconfirmed outcome", {
  timeout: 2000,
}, async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const f = fixture();
  const pending = f.start(new AbortController().signal);
  const starting = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser();
  const signals = [];
  browser.process().kill = (signal) => {
    signals.push(signal);
    return true;
  };
  f.requests[0].resolve(browser);
  await starting;
  f.sockets[0].emit("open");
  const handle = await pending;
  const closed = handle.close();
  closed.catch(() => {});
  try {
    await new Promise((resolve) => setImmediate(resolve));
    t.mock.timers.tick(5000);
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(signals, ["SIGKILL"]);
    t.mock.timers.tick(5000);
    await assert.rejects(closed, (error) => error instanceof BrowserCleanupUnconfirmed);
    assert.equal(browser.process().exitCode, null);
    assert.equal(browser.process().signalCode, null);
    await assert.rejects(
      handle.close(),
      (error) => error instanceof BrowserCleanupUnconfirmed,
    );
  } finally {
    browser.exit();
    t.mock.timers.reset();
  }
});

for (const cause of ["timeout", "crash"])
  test(`launcher reports ${cause} without an attached MCP client`, async () => {
    const f = fixture();
    const pending = f.start(new AbortController().signal);
    const starting = f.browserManager.getBrowserForRequest(f.req(0));
    const browser = f.browser();
    f.requests[0].resolve(browser);
    await starting;
    f.sockets[0].emit("open");
    const session = await pending;
    if (cause === "timeout") f.sockets[0].emit("close");
    else browser.exit();
    await Promise.race([
      session.closed,
      delay(1000).then(() => {
        throw Error("browser death was not reported");
      }),
    ]);
    browser.exit();
    await session.close();
  });

test("cancelled client waits for the real server launch and process exit before reconnecting", async () => {
  const f = fixture(),
    abort = new AbortController();
  let settled = false;
  const first = f.start(abort.signal).catch((error) => {
    settled = true;
    return error;
  });
  const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
  abort.abort();
  await delay(20);
  assert.equal(settled, false, "socket close must not settle a pending server launch");
  const oldBrowser = f.browser();
  f.requests[0].resolve(oldBrowser);
  await serverStart;
  await delay(20);
  assert.equal(settled, false, "the profile remains held until Chrome exits");
  oldBrowser.exit();
  assert.match((await first).message, /browser_session_failed/);

  const next = f.start(new AbortController().signal);
  assert.notEqual(
    f.req(0).parsed.searchParams.get("trackingId"),
    f.req(1).parsed.searchParams.get("trackingId"),
  );
  assert.equal(
    JSON.parse(f.req(0).parsed.searchParams.get("launch")).userDataDir,
    JSON.parse(f.req(1).parsed.searchParams.get("launch")).userDataDir,
  );
  assert.throws(
    () => f.browserManager.getBrowserForRequest(f.req(0)),
    /browser_launch_cancelled/,
  );
  const nextServer = f.browserManager.getBrowserForRequest(f.req(1));
  const newBrowser = f.browser();
  f.requests[1].resolve(newBrowser);
  await nextServer;
  f.sockets[1].emit("open");
  const session = await next;
  const closing = session.close();
  newBrowser.exit();
  await closing;
});

test("a cancelled queued request cannot start later or attach to a new launch", async () => {
  const f = fixture(),
    abort = new AbortController();
  const first = assert.rejects(f.start(abort.signal), /browser_session_failed/);
  abort.abort();
  await first;
  const nextAbort = new AbortController();
  const next = assert.rejects(f.start(nextAbort.signal), /browser_session_failed/);
  assert.throws(
    () => f.browserManager.getBrowserForRequest(f.req(0)),
    /browser_launch_cancelled/,
  );
  assert.equal(f.requests.length, 0);
  nextAbort.abort();
  await next;
});

test("server launch failure settles cancellation without waiting for a browser that never started", async () => {
  const f = fixture(),
    abort = new AbortController();
  const first = assert.rejects(f.start(abort.signal), /browser_session_failed/);
  const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
  const serverFailed = assert.rejects(serverStart, /launch failed/);
  abort.abort();
  f.requests[0].reject(Error("launch failed"));
  await Promise.all([first, serverFailed]);
});

test("gateway reconnect cannot reuse the profile while cancelled server startup is still running", async () => {
  const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(upstream, "listening");
  upstream.on("connection", (socket) =>
    socket.on("message", (data) => socket.send(data)),
  );
  const endpoint = `ws://127.0.0.1:${upstream.address().port}`;
  const root = await mkdtemp(join(tmpdir(), "browser-launch-order-"));
  const f = fixture(),
    oldBrowser = f.browser(endpoint),
    newBrowser = f.browser(endpoint);
  const gateway = await createGateway({
    WebSocket,
    WebSocketServer: WebSocketServer,
    launch: f.launch,
    healthy: async () => true,
    port: 0,
    dataRoot: join(root, "data"),
    socketPath: join(root, "control.sock"),
  });
  const waitFor = async (predicate) => {
    const until = Date.now() + 3000;
    while (!predicate()) {
      assert.ok(Date.now() < until, "timed out");
      await delay(10);
    }
  };
  let first, second;
  try {
    const { wsEndpoint } = await gateway.command({
      op: "register",
      executionId: "11111111-1111-4111-8111-111111111111",
      workspace: join(root, "first"),
    });
    first = new WebSocket(wsEndpoint);
    await once(first, "open");
    await waitFor(() => f.sockets.length === 1);
    const oldStarting = f.browserManager.getBrowserForRequest(f.req(0));
    first.close();
    await once(first, "close");
    await waitFor(() => f.sockets[0].closed);
    second = new WebSocket(wsEndpoint);
    await once(second, "open");
    second.send("hi");
    await delay(30);
    assert.equal(f.sockets.length, 1);
    f.requests[0].resolve(oldBrowser);
    await oldStarting;
    await delay(30);
    assert.equal(f.sockets.length, 1, "reconnect must still wait for process exit");
    oldBrowser.exit();
    await waitFor(() => f.sockets.length === 2);
    const nextStarting = f.browserManager.getBrowserForRequest(f.req(1));
    f.requests[1].resolve(newBrowser);
    await nextStarting;
    const echoed = once(second, "message");
    f.sockets[1].emit("open");
    assert.equal(String((await echoed)[0]), "hi");
  } finally {
    oldBrowser.exit();
    newBrowser.exit();
    first?.terminate();
    second?.terminate();
    for (const pending of f.requests) pending.resolve(oldBrowser);
    await gateway.stop();
    await new Promise((resolve) => upstream.close(resolve));
    await rm(root, { recursive: true, force: true });
  }
});

for (const forceKill of [false, true])
  test(`waits for the captured child after Browserless clears its wrapper (fallback=${forceKill})`, async () => {
    const f = fixture(),
      abort = new AbortController();
    const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], {
      stdio: "ignore",
    });
    await once(child, "spawn");
    const exited = once(child, "exit");
    let wrappedChild = child,
      settled = false;
    const browser = {
      process: () => wrappedChild,
      wsEndpoint: () => "ws://localhost/browser",
      close: async () => {},
    };
    const first = f.start(abort.signal).catch((error) => {
      settled = true;
      return error;
    });
    const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
    // Router registers its completion before launch cancellation starts awaiting the same Promise.
    const routerComplete = serverStart.then(() => {
      wrappedChild = null;
    });
    try {
      abort.abort();
      await delay(20);
      f.requests[0].resolve(browser);
      await routerComplete;
      await delay(30);
      assert.equal(browser.process(), null);
      assert.equal(child.exitCode, null);
      assert.equal(child.signalCode, null);
      assert.equal(
        settled,
        false,
        "a cleared Browserless wrapper is not process-exit evidence",
      );
      if (!forceKill) child.kill("SIGTERM");
      await exited;
      assert.match((await first).message, /browser_session_failed/);
      assert.equal(child.signalCode, forceKill ? "SIGKILL" : "SIGTERM");
    } finally {
      f.requests[0].resolve(browser);
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await exited;
      await first;
    }
  });

test("cookie restore precedes admission and persistent cookies are saved before Chrome closes", async () => {
  const events = [];
  const f = fixture(() => ({
    restore: async () => {
      events.push("restore");
    },
    save: async () => {
      events.push("save");
    },
  }));
  const starting = f.start(new AbortController().signal);
  const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser();
  browser.close = async () => {
    events.push("chrome-close");
    browser.exit();
  };
  f.requests[0].resolve(browser);
  await serverStart;
  f.sockets[0].emit("open");
  const session = await starting;
  assert.deepEqual(events, ["restore"]);
  await browser.close();
  await browser.close();
  await session.close();
  assert.deepEqual(events, ["restore", "save", "chrome-close"]);
});

test("cookie save failures still close Chrome and fail lifecycle confirmation", async () => {
  const f = fixture(() => ({
    restore: async () => {},
    save: async () => {
      throw Error("browser_cookie_save_failed");
    },
  }));
  const starting = f.start(new AbortController().signal);
  const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser();
  browser.close = async () => browser.exit();
  f.requests[0].resolve(browser);
  await serverStart;
  f.sockets[0].emit("open");
  const session = await starting;
  await assert.rejects(browser.close(), /browser_cookie_save_failed/);
  assert.equal(browser.process().exitCode, 0);
  await assert.rejects(session.close(), /browser_cookie_save_failed/);
});

test("runtime shutdown owns signals so Puppeteer cannot close Chrome before the Cookie checkpoint", async () => {
  const f = fixture(),
    abort = new AbortController();
  const starting = assert.rejects(f.start(abort.signal), /browser_session_failed/);
  const options = JSON.parse(f.req(0).parsed.searchParams.get("launch"));
  for (const signal of ["handleSIGINT", "handleSIGTERM", "handleSIGHUP"])
    assert.equal(options[signal], false);
  abort.abort();
  await starting;
});

for (const duringSave of [false, true])
  test(`crashed Chrome retires without a cookie checkpoint rejection (duringSave=${duringSave})`, async () => {
    let saves = 0,
      closes = 0,
      browser;
    const f = fixture(() => ({
      restore: async () => {},
      save: async () => {
        saves++;
        browser.exit();
        throw Error("browser_cookie_save_failed");
      },
    }));
    const starting = f.start(new AbortController().signal);
    const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
    browser = f.browser();
    browser.close = async () => {
      closes++;
    };
    f.requests[0].resolve(browser);
    await serverStart;
    f.sockets[0].emit("open");
    const session = await starting;
    if (!duringSave) browser.exit();
    // Model Browserless's event callback that ignores the returned promise.
    browser.close();
    await delay(20);
    await session.close();
    assert.equal(saves, duringSave ? 1 : 0);
    assert.equal(closes, 1);
  });

test("unawaited live-browser checkpoint failures stay observable without terminating the service", async () => {
  const f = fixture(() => ({
    restore: async () => {},
    save: async () => {
      throw Error("browser_cookie_save_failed");
    },
  }));
  const starting = f.start(new AbortController().signal);
  const serverStart = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser();
  browser.close = async () => browser.exit();
  f.requests[0].resolve(browser);
  await serverStart;
  f.sockets[0].emit("open");
  const session = await starting;
  browser.close();
  await delay(20);
  await assert.rejects(session.close(), /browser_cookie_save_failed/);
});

for (const timing of ["before-rejection", "after-rejection"]) {
  for (const op of ["quiesce", "finish", "stop"])
    test(`handshake checkpoint failure survives ${op} (${timing})`, {
      timeout: 10000,
    }, async () => {
      const WS = WebSocket;
      const upstream = new WebSocketServer({ host: "127.0.0.1", port: 0 });
      await once(upstream, "listening");
      upstream.on("connection", (socket) =>
        socket.on("message", (data) => socket.send(data)),
      );
      const root = await mkdtemp(join(tmpdir(), "browser-handshake-checkpoint-"));
      const exitGate = deferred(),
        handshakeFailed = deferred(),
        closeStarted = deferred();
      let launches = 0,
        checkpoints = 0,
        launchFailure,
        stopped = false;
      const browsers = [],
        peers = [];
      const f = fixture(() => ({
        restore: async () => {},
        save: async () => {
          if (++checkpoints === 1) throw Error("browser_cookie_save_failed");
        },
      }));
      const gateway = await createGateway({
        WebSocket: WS,
        WebSocketServer: WebSocketServer,
        healthy: async () => true,
        port: 0,
        dataRoot: join(root, "data"),
        socketPath: join(root, "control.sock"),
        launch: async (entry) => {
          const n = launches++,
            pending = f.launch(entry);
          pending.catch((error) => {
            launchFailure = error;
          });
          const starting = f.browserManager.getBrowserForRequest(f.req(n));
          const browser = f.browser(`ws://127.0.0.1:${upstream.address().port}`);
          browser.close = async () => {
            if (n === 0) {
              closeStarted.resolve();
              await exitGate.promise;
            }
            browser.exit();
          };
          browsers.push(browser);
          f.requests[n].resolve(browser);
          await starting;
          if (n === 0) {
            browser.close().catch(() => {});
            await closeStarted.promise;
            // Browserless closes before its initial websocket handshake completes.
            f.sockets[n].emit("error", Error("handshake failed"));
            handshakeFailed.resolve();
          } else f.sockets[n].emit("open");
          return pending;
        },
      });
      const executionId = "11111111-1111-4111-8111-111111111111";
      const shutdown = () => {
        stopped = true;
        return gateway.stop();
      };
      try {
        const registration = {
          op: "register",
          executionId,
          workspace: join(root, "workspace"),
        };
        const { wsEndpoint } = await gateway.command(registration);
        const first = new WS(wsEndpoint);
        peers.push(first);
        first.on("error", () => {});
        const disconnected = new Promise((resolve) => first.once("close", resolve));
        await handshakeFailed.promise;
        const lifecycle = () =>
          op === "stop" ? shutdown() : gateway.command({ op, executionId });
        let confirmation;
        if (timing === "before-rejection") {
          let settled = false;
          confirmation = lifecycle();
          confirmation.then(
            () => {
              settled = true;
            },
            () => {
              settled = true;
            },
          );
          await delay(20);
          assert.equal(
            settled,
            false,
            "no lifecycle acknowledgement before captured process exit",
          );
        }
        exitGate.resolve();
        await disconnected;
        if (!confirmation) confirmation = lifecycle();
        await assert.rejects(
          confirmation,
          op === "stop" ? /browser_lifecycle_failed/ : /browser_cookie_save_failed/,
        );
        assert.ok(launchFailure instanceof VerifiedBrowserCheckpointFailure);
        if (op === "quiesce") {
          const resumed = await gateway.command(registration);
          const second = new WS(resumed.wsEndpoint);
          peers.push(second);
          second.on("error", () => {});
          const echo = new Promise((resolve, reject) => {
            second.once("message", (data) => resolve(String(data)));
            second.once("close", () =>
              reject(Error("verified exit did not permit recovery")),
            );
            second.once("error", reject);
          });
          second.once("open", () => second.send("recovered"));
          assert.equal(await echo, "recovered");
          assert.equal(launches, 2);
          browsers[0].exit();
          const late = once(second, "message");
          second.send("still-current");
          assert.equal(String((await late)[0]), "still-current");
          await browsers[1].close();
          assert.deepEqual(await gateway.command({ op: "finish", executionId }), {
            stopped: true,
            credentialsScrubbed: true,
          });
        } else if (op === "finish") {
          await assert.rejects(
            gateway.command(registration),
            /browser_execution_revoked/,
          );
          await assert.rejects(shutdown(), /browser_lifecycle_failed/);
        }
      } finally {
        exitGate.resolve();
        for (const browser of browsers) browser.exit();
        for (const peer of peers) peer.terminate();
        if (!stopped) await shutdown().catch(() => {});
        for (const socket of upstream.clients) socket.terminate();
        await new Promise((resolve) => upstream.close(resolve));
        await rm(root, { recursive: true, force: true });
      }
    });
}

for (const clean of [true, false])
  test(`persistent profiles fence Puppeteer async disposal until native exit (clean=${clean})`, async () => {
    const f = fixture(),
      abort = new AbortController();
    const pending = f.launch({
      executionId: "profile-run",
      profileDir: "/profile",
      fingerprint: "1",
      sessionBoundary: true,
      signal: abort.signal,
    });
    const starting = f.browserManager.getBrowserForRequest(f.req(0));
    const browser = f.browser();
    let disposed = 0;
    browser.browser = {
      close: async () => {
        disposed++;
        assert.notEqual(browser.process().exitCode, null);
      },
    };
    browser.close = () => browser.browser.close();
    f.requests[0].resolve(browser);
    await starting;
    f.sockets[0].emit("open");
    const handle = await pending,
      closing = handle.close();
    closing.catch(() => {});
    while (f.sockets.length < 2) await delay(1);
    const nativeRequest = f.sockets[1];
    nativeRequest.send = (source) => {
      assert.equal(JSON.parse(source).method, "Browser.close");
      queueMicrotask(() => nativeRequest.emit("message", '{"id":1,"result":{}}'));
    };
    nativeRequest.emit("open");
    const disposing = browser.browser.close();
    disposing.catch(() => {});
    await delay(10);
    assert.equal(
      disposed,
      0,
      "CDP disconnect must not escalate into an early process kill",
    );
    if (!clean) browser.process().signalCode = "SIGKILL";
    browser.exit();
    if (clean) await closing;
    else await assert.rejects(closing, /browser_profile_flush_unconfirmed_sigkill/);
    await disposing;
    assert.equal(disposed, 1);
  });

test("download configuration stays attached until its browser generation has stopped", {
  timeout: 5000,
}, async (t) => {
  const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  t.after(async () => {
    for (const socket of server.clients) socket.terminate();
    await new Promise((resolve) => server.close(resolve));
  });
  await once(server, "listening");
  let command;
  const closed = Promise.withResolvers();
  server.on("connection", (socket) => {
    socket.once("close", closed.resolve);
    socket.on("message", (data) => {
      command = JSON.parse(String(data));
      socket.send(JSON.stringify({ id: command.id, result: {} }));
    });
  });
  const { connectCdp } = await import("../dist/cdp.js");
  const f = fixture(undefined, undefined, undefined, undefined, connectCdp);
  const pending = f.launch({
    executionId: "download",
    profileDir: "/profile",
    fingerprint: "1",
    filesDir: "/files",
    signal: AbortSignal.timeout(4000),
  });
  const starting = f.browserManager.getBrowserForRequest(f.req(0));
  const browser = f.browser("ws://127.0.0.1:" + server.address().port);
  f.requests[0].resolve(browser);
  await starting;
  f.sockets[0].emit("open");
  const handle = await pending;
  try {
    assert.equal(command?.method, "Browser.setDownloadBehavior");
    assert.equal(command.params.downloadPath, "/files");
    assert.equal(server.clients.size, 1);
  } finally {
    browser.exit();
    await handle.close();
  }
  await closed.promise;
  assert.equal(server.clients.size, 0);
});
