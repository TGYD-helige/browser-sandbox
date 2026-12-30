import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";
import {
  createControllerRuntime,
  createNetworkHostControl,
} from "../dist/network-control.js";
import { createBrowserSessions } from "../dist/runtime-provider.js";

test("network host control transports operations and rejects pending callbacks on disconnect", async (t) => {
  const server = createServer();
  let context;
  const control = createNetworkHostControl({
    server,
    dispatch: async (request, peer, signal) => {
      context = peer;
      if (request.op === "pause")
        return peer.callback("pause", { executionId: request.executionId }, signal);
      return { op: request.op, executionId: request.executionId };
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const runtime = createControllerRuntime(`http://127.0.0.1:${server.address().port}`, {
    automation: {
      pause: async (_id, signal) =>
        new Promise((_, reject) =>
          signal.addEventListener("abort", () => reject(Error("disconnected")), {
            once: true,
          }),
        ),
      resume: async () => {},
    },
  });
  t.after(() => runtime.close());
  assert.deepEqual(await runtime.request({ op: "register", executionId: "example" }), {
    op: "register",
    executionId: "example",
  });
  const pending = runtime.request({ op: "pause", executionId: "example" });
  const rejected = assert.rejects(pending, /browser_control_disconnected/);
  await new Promise((resolve) => setImmediate(resolve));
  runtime.close();
  await rejected;
  if (!context.signal.aborted)
    await new Promise((resolve) =>
      context.signal.addEventListener("abort", resolve, { once: true }),
    );
});

test("storage callbacks cross the host connection without serializing archive bytes", async (t) => {
  const server = createServer();
  const control = createNetworkHostControl({
    server,
    dispatch: async (request, peer, signal) => {
      if (request.op === "storage_attach") return { attached: true };
      const seed = await peer.callback(
        "load",
        { executionId: request.executionId },
        signal,
      );
      const target = await peer.callback(
        "save",
        { executionId: request.executionId },
        signal,
      );
      const committed = await peer.callback(
        "commit",
        {
          executionId: request.executionId,
          payload: { archive: { sha256: "fixture-sha" } },
        },
        signal,
      );
      return { seed, target, committed };
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const runtime = createControllerRuntime(`http://127.0.0.1:${server.address().port}`);
  t.after(() => runtime.close());
  const attached = await runtime.attachStorage(
    { executionId: "storage" },
    {
      load: async () => ({ absent: true }),
      save: async () => ({ url: "https://storage.example.test/archive" }),
      commit: async (payload) => {
        assert.equal(payload.archive.sha256, "fixture-sha");
        return { confirmedSha: "fixture-sha" };
      },
    },
  );
  assert.deepEqual(await runtime.request({ op: "roundtrip", executionId: "storage" }), {
    seed: { absent: true },
    target: { url: "https://storage.example.test/archive" },
    committed: { confirmedSha: "fixture-sha" },
  });
  attached.close();
  await assert.rejects(
    runtime.request({ op: "roundtrip", executionId: "storage" }),
    /browser_storage_disconnected/,
  );
});

test("controller routes attached storage callbacks between the real host and worker transports", async (t) => {
  const { createController } = await import("../dist/controller.js");
  const { randomUUID } = await import("node:crypto");
  const executionId = randomUUID();
  const worker = createServer((_req, res) => res.end("fixture"));
  let callbacks;
  const control = createNetworkHostControl({
    server: worker,
    dispatch: async (request, peer, signal) => {
      if (request.op === "register")
        return {
          cdpUrl: `ws://127.0.0.1:${worker.address().port}/execution/` + "a".repeat(64),
          viewerToken: "b".repeat(64),
        };
      if (request.op === "storage_attach") {
        callbacks = await peer.callback("load", { executionId }, signal);
        return { attached: true };
      }
      return { stopped: true };
    },
  });
  await new Promise((resolve) => worker.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    await new Promise((resolve) => worker.close(resolve));
  });
  const origin = `http://127.0.0.1:${worker.address().port}`;
  const controller = await createController({
    port: 0,
    backend: {
      create: async (placement) => ({
        ...placement,
        id: "synthetic",
        origin,
        runtime: createControllerRuntime(origin),
      }),
      remove: async () => {},
    },
  });
  t.after(() => controller.stop());
  const runtime = createControllerRuntime(controller.controlOrigin);
  t.after(() => runtime.close());
  const attachment = await runtime.attachStorage(
    { executionId },
    {
      load: async () => ({ absent: true }),
      save: async () => ({}),
      commit: async () => ({ confirmedSha: "unused" }),
    },
  );
  const { wsEndpoint } = await runtime.request({ op: "register", executionId });
  assert.equal(callbacks, undefined, "Attachment allocated a worker eagerly");
  assert.equal(
    await (
      await fetch(wsEndpoint.replace("ws:", "http:") + "/files/fixture.txt")
    ).text(),
    "fixture",
  );
  assert.deepEqual(callbacks, { absent: true });
  attachment.close();
  await runtime.request({ op: "storage_detach", executionId });
  const lateAttachment = await runtime.attachStorage(
    { executionId },
    {
      load: async () => ({ absent: false }),
      save: async () => ({}),
      commit: async () => ({ confirmedSha: "unused" }),
    },
  );
  assert.deepEqual(
    callbacks,
    { absent: false },
    "Attachment after worker readiness was silently ignored",
  );
  lateAttachment.close();
  await runtime.request({ op: "finalize", executionId });
  attachment.close();
});

for (const method of ["runtime", "session"])
  test(`${method} storage attachment cancellation reaches the remote operation`, {
    timeout: 2000,
  }, async (t) => {
    const server = createServer();
    let enter, cancelled;
    const entered = new Promise((resolve) => {
      enter = resolve;
    });
    const aborted = new Promise((resolve) => {
      cancelled = resolve;
    });
    const control = createNetworkHostControl({
      server,
      dispatch: async (request, _peer, signal) => {
        if (request.op === "finalize") return { stopped: true };
        enter();
        await new Promise((resolve) =>
          signal.addEventListener("abort", resolve, { once: true }),
        );
        cancelled();
        return { attached: false };
      },
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const runtime = createControllerRuntime(
      `http://127.0.0.1:${server.address().port}`,
    );
    let pending;
    let released = 0;
    t.after(async () => {
      runtime.close();
      control.close();
      await new Promise((resolve) => server.close(resolve));
      await Promise.allSettled([pending]);
    });
    const life = new AbortController();
    pending =
      method === "runtime"
        ? runtime.attachStorage({ executionId: "cancelled" }, {}, life.signal)
        : createBrowserSessions({
            provider: {
              identity: "managed",
              acquire: async () => runtime,
              release: async () => {
                released++;
              },
            },
          }).open({ storage: {}, signal: life.signal });
    const rejected = assert.rejects(pending, /browser_control_timeout/);
    await entered;
    life.abort();
    await rejected;
    await aborted;
    assert.equal(released, method === "session" ? 1 : 0);
  });

test("duplicate attachment and repeated stale close preserve the current host adapter", async (t) => {
  const server = createServer((_req, res) => res.end());
  let attached = false;
  const control = createNetworkHostControl({
    server,
    dispatch: async (request, peer, signal) => {
      if (request.op === "storage_attach") {
        if (attached) throw Error("browser_storage_already_attached");
        attached = true;
        return { attached: true };
      }
      if (request.op === "storage_detach") {
        attached = false;
        return { detached: true };
      }
      if (request.op === "probe")
        return peer.callback("load", { executionId: "fixture" }, signal);
      return {};
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    control.close();
    return new Promise((resolve) => server.close(resolve));
  });
  const runtime = createControllerRuntime(`http://127.0.0.1:${server.address().port}`);
  t.after(() => runtime.close());
  const original = await runtime.attachStorage(
    { executionId: "fixture" },
    { load: async () => ({ marker: "original" }) },
  );
  await assert.rejects(
    runtime.attachStorage(
      { executionId: "fixture" },
      { load: async () => ({ marker: "duplicate" }) },
    ),
    /browser_storage_already_attached/,
  );
  assert.deepEqual(await runtime.request({ op: "probe" }), { marker: "original" });
  original.close();
  await runtime.request({ op: "barrier" });
  const next = await runtime.attachStorage(
    { executionId: "fixture" },
    { load: async () => ({ marker: "next" }) },
  );
  original.close();
  assert.deepEqual(await runtime.request({ op: "probe" }), { marker: "next" });
  next.close();
});

test("storage attachment cancellation reaches an in-flight worker handshake", {
  timeout: 2000,
}, async (t) => {
  const entered = Promise.withResolvers(),
    cancelled = Promise.withResolvers();
  const server = createServer();
  const control = createNetworkHostControl({
    server,
    dispatch: async (_request, _peer, signal) => {
      entered.resolve();
      await new Promise((resolve) =>
        signal.addEventListener("abort", resolve, { once: true }),
      );
      cancelled.resolve();
      signal.throwIfAborted();
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const runtime = createControllerRuntime(`http://127.0.0.1:${server.address().port}`);
  t.after(() => runtime.close());
  const client = new AbortController();
  const pending = runtime.attachStorage({ executionId: "cancel" }, {}, client.signal);
  const rejected = assert.rejects(pending, /browser_control_timeout/);
  await entered.promise;
  client.abort();
  await rejected;
  await cancelled.promise;
});

test("a recovered worker connection can attach the new controller's automation callbacks", async (t) => {
  const server = createServer();
  const control = createNetworkHostControl({
    server,
    dispatch: (request, peer, signal) =>
      peer.callback("pause", { executionId: request.executionId }, signal),
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const runtime = createControllerRuntime(`http://127.0.0.1:${server.address().port}`);
  t.after(() => runtime.close());
  let paused;
  runtime.setAutomation({
    pause: async (executionId) => {
      paused = executionId;
    },
    resume: async () => {},
  });
  await runtime.request({ op: "status", executionId: "recovered" });
  assert.equal(paused, "recovered");
});

test("reconciliation cannot replace a worker channel while host finalization is in flight", {
  timeout: 5000,
}, async (t) => {
  const { createController } = await import("../dist/controller.js");
  const { randomUUID } = await import("node:crypto");
  const entered = Promise.withResolvers(),
    release = Promise.withResolvers();
  const worker = createServer((_req, res) => res.end("fixture"));
  let finalizing = false,
    overlaps = 0,
    resource;
  const control = createNetworkHostControl({
    server: worker,
    dispatch: async (request) => {
      if (request.op === "register")
        return {
          cdpUrl: `ws://127.0.0.1:${worker.address().port}/execution/${"a".repeat(64)}`,
          viewerToken: "b".repeat(64),
        };
      if (request.op === "worker_status")
        return {
          protocol: "browser-sandbox.worker/v2",
          session: { state: "unused", connectedClients: 0 },
          takeover: "automation",
          pendingAuth: 0,
          controlPending: false,
        };
      finalizing = true;
      entered.resolve();
      await release.promise;
      finalizing = false;
      return { stopped: true };
    },
  });
  await new Promise((resolve) => worker.listen(0, "127.0.0.1", resolve));
  t.after(async () => {
    control.close();
    worker.closeAllConnections();
    await new Promise((resolve) => worker.close(resolve));
  });
  const origin = `http://127.0.0.1:${worker.address().port}`;
  const controller = await createController({
    port: 0,
    reconciliationMs: 60000,
    backend: {
      async create(placement) {
        resource = {
          ...placement,
          id: "worker",
          origin,
          runtime: createControllerRuntime(origin),
        };
        return resource;
      },
      async list() {
        if (finalizing) overlaps++;
        return resource
          ? [{ ...resource, runtime: createControllerRuntime(origin) }]
          : [];
      },
      async remove() {
        resource = undefined;
      },
    },
  });
  t.after(() => controller.stop());
  const runtime = createControllerRuntime(controller.controlOrigin);
  t.after(() => runtime.close());
  const executionId = randomUUID();
  const endpoint = await runtime.request({ op: "register", executionId });
  await fetch(endpoint.wsEndpoint.replace("ws:", "http:") + "/files/test");
  const finished = runtime.request({ op: "finalize", executionId }).then(
    (value) => ({ value }),
    (error) => ({ error }),
  );
  await entered.promise;
  const pass = controller.reconcile();
  try {
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(
      overlaps,
      0,
      "Background discovery overlapped the active finalization",
    );
    release.resolve();
    const result = await finished;
    assert.ifError(result.error);
    assert.equal(result.value.stopped, true);
    await pass;
  } finally {
    release.resolve();
    await finished;
    await pass.catch(() => {});
  }
});

test("managed control rejects missing and foreign credentials before dispatch", async (t) => {
  const server = createServer();
  const controlToken = "1".repeat(64);
  let calls = 0;
  const control = createNetworkHostControl({
    server,
    controlToken,
    dispatch: async () => ({ calls: ++calls }),
  });
  t.after(async () => {
    control.close();
    await new Promise((resolve) => server.close(resolve));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  for (const token of [undefined, "2".repeat(64), controlToken]) {
    const client = createControllerRuntime(
      "http://127.0.0.1:" + server.address().port,
      { controlToken: token },
    );
    try {
      const result = client.request(
        { op: "register", executionId: "example" },
        { signal: AbortSignal.timeout(2000) },
      );
      if (token === controlToken) assert.deepEqual(await result, { calls: 1 });
      else await assert.rejects(result, /browser_control_/);
    } finally {
      client.close();
    }
  }
});
