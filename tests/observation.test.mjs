import assert from "node:assert/strict";
import { once } from "node:events";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { WebSocketServer } from "ws";
import { Observation } from "../dist/observation.js";

async function fixture(t, { start, list } = {}) {
  const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(server, "listening");
  let starts = 0;
  const lifetime = new AbortController();
  server.on("connection", (socket) => {
    socket.on("message", (raw) => {
      const request = JSON.parse(String(raw));
      let result = {};
      if (request.method === "Target.getTargets") {
        result = {
          targetInfos: [
            {
              type: "page",
              targetId: "page",
              title: "Login",
              url: "https://user:secret@example.com/login?token=secret#password",
            },
          ],
        };
        const reply = (value = result) =>
          socket.send(JSON.stringify({ id: request.id, result: value }));
        if (list?.(socket, reply) === false) return;
      }
      if (request.method === "Target.attachToTarget") result = { sessionId: "session" };
      if (request.method === "Page.startScreencast") {
        starts++;
        if (start?.(socket, request, starts) === false) return;
      }
      socket.send(JSON.stringify({ id: request.id, result }));
    });
  });
  t.after(async () => {
    lifetime.abort();
    for (const socket of server.clients) socket.terminate();
    await new Promise((resolve) => server.close(resolve));
  });
  const observation = new Observation(
    `ws://127.0.0.1:${server.address().port}`,
    lifetime.signal,
  );
  return {
    observation,
    server,
    get starts() {
      return starts;
    },
  };
}

async function until(predicate) {
  for (let i = 0; i < 100; i++) {
    if (predicate()) return;
    await delay(5);
  }
  assert.fail("Observation did not reach the expected state");
}

test("target metadata omits URL credentials, query and fragment", async (t) => {
  const { observation } = await fixture(t);
  const targets = await observation.targets(new AbortController().signal);
  assert.equal(targets[0].url, "https://example.com/login");
});

test("tab discovery reuses completed reads until they expire and cancels its own pending query", {
  timeout: 5000,
}, async (t) => {
  let now = performance.now();
  t.mock.method(performance, "now", () => now);
  const queries = [];
  const { observation } = await fixture(t, {
    list(socket, reply) {
      queries.push({ closed: once(socket, "close"), reply });
      return false;
    },
  });
  const viewer = new AbortController();
  const firstResult = observation.pollTargets(viewer.signal);
  await until(() => queries.length > 0);
  queries[0].reply();
  const targets = await firstResult;
  assert.deepEqual(
    targets.map(({ targetId }) => targetId),
    ["page"],
  );
  await queries[0].closed;
  assert.deepEqual(await observation.pollTargets(viewer.signal), targets);
  assert.equal(queries.length, 1);

  now += 1000;
  const pending = assert.rejects(
    observation.pollTargets(viewer.signal),
    /browser_cdp_closed/,
  );
  await until(() => queries.length === 2);
  viewer.abort();
  await pending;
  await queries[1].closed;
});

test("a delayed poll uses the newer completed tab list", {
  timeout: 5000,
}, async (t) => {
  let now = performance.now();
  t.mock.method(performance, "now", () => now);
  const replies = [];
  const { observation } = await fixture(t, {
    list(_socket, reply) {
      replies.push(reply);
      return false;
    },
  });
  const { signal } = new AbortController();
  const delayed = observation.pollTargets(signal);
  await until(() => replies.length === 1);
  now += 1;
  const newer = observation.targets(signal);
  await until(() => replies.length === 2);
  replies[1]();
  const current = await newer;
  replies[0]({ targetInfos: [] });
  assert.deepEqual(await delayed, current);
});

test("concurrent watchers share initialization failure and a later watch retries", async (t) => {
  let fail;
  const f = await fixture(t, {
    start(socket, request, starts) {
      if (starts !== 1) return;
      fail = () =>
        socket.send(JSON.stringify({ id: request.id, error: { message: "failed" } }));
      return false;
    },
  });
  const first = f.observation.watch("page", () => {}, new AbortController().signal);
  const firstResult = first.catch((error) => error);
  await until(() => fail);
  const second = f.observation.watch("page", () => {}, new AbortController().signal);
  const secondResult = second.catch((error) => error);
  fail();
  assert.match((await firstResult).message, /browser_cdp_operation_failed/);
  assert.match((await secondResult)?.message ?? "", /browser_cdp_operation_failed/);
  await f.observation.watch("page", () => {}, new AbortController().signal);
  assert.equal(f.starts, 2);
});

test("last watcher disconnect cancels pending initialization and permits retry", async (t) => {
  const f = await fixture(t, { start: (_socket, _request, starts) => starts !== 1 });
  const viewer = new AbortController();
  const watching = f.observation.watch("page", () => {}, viewer.signal);
  const result = watching.catch((error) => error);
  await until(() => f.starts === 1);
  viewer.abort();
  await until(() => f.server.clients.size === 0);
  assert((await result) instanceof Error);
  await f.observation.watch("page", () => {}, new AbortController().signal);
  assert.equal(f.starts, 2);
});

test("one viewer disconnect leaves shared initialization alive for another", async (t) => {
  let finish;
  const f = await fixture(t, {
    start(socket, request) {
      finish = () => socket.send(JSON.stringify({ id: request.id, result: {} }));
      return false;
    },
  });
  const firstViewer = new AbortController();
  const secondViewer = new AbortController();
  const first = f.observation.watch("page", () => {}, firstViewer.signal);
  const firstResult = first.catch((error) => error);
  await until(() => finish);
  const second = f.observation.watch("page", () => {}, secondViewer.signal);
  firstViewer.abort();
  assert((await firstResult) instanceof Error);
  assert.equal(f.server.clients.size, 1);
  finish();
  await second;
  assert.equal(f.starts, 1);
  secondViewer.abort();
  await until(() => f.server.clients.size === 0);
});
