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
        if (
          list?.(socket, () =>
            socket.send(JSON.stringify({ id: request.id, result })),
          ) === false
        )
          return;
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

test("tab discovery shares browser reads while each caller can cancel", {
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
  const first = new AbortController();
  const second = new AbortController();
  const firstResult = assert.rejects(
    observation.pollTargets(first.signal),
    /browser_control_timeout/,
  );
  const secondResult = observation.pollTargets(second.signal);
  await until(() => queries.length > 0);
  first.abort();
  await firstResult;
  queries[0].reply();
  const targets = await secondResult;
  assert.deepEqual(
    targets.map(({ targetId }) => targetId),
    ["page"],
  );
  await queries[0].closed;
  assert.deepEqual(await observation.pollTargets(second.signal), targets);
  assert.equal(queries.length, 1);

  now += 1000;
  const lastResult = assert.rejects(
    observation.pollTargets(second.signal),
    /browser_control_timeout/,
  );
  await until(() => queries.length === 2);
  second.abort();
  await lastResult;
  await queries[1].closed;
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
