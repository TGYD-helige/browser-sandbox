import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import { connect } from "node:net";
import { test } from "node:test";
import {
  createHostForwarding,
  forwardControllerRequest,
} from "../dist/controller-forwarding.js";
import { createNetworkHostControl } from "../dist/network-control.js";

test("concurrent forwarded host commands share the pending WebSocket handshake", async () => {
  const server = createServer();
  const host = createNetworkHostControl({
    server,
    dispatch: async (request) => ({ executionId: request.executionId }),
  });
  const forwarding = createHostForwarding();
  const life = new AbortController();
  try {
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const origin = `http://127.0.0.1:${server.address().port}`;
    const peer = { signal: life.signal, callback: async () => {} };
    const responses = await Promise.all(
      ["a", "b"].map((executionId) =>
        forwarding.request(origin, { executionId }, peer),
      ),
    );
    assert.deepEqual(responses, [{ executionId: "a" }, { executionId: "b" }]);
  } finally {
    life.abort();
    forwarding.close();
    host.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

async function proxyFixture(t, origin, observe = () => {}) {
  const server = createServer((req, res) => {
    observe(res);
    forwardControllerRequest(req, res, origin);
  });
  const connections = new Set();
  server.on("connection", (socket) => {
    connections.add(socket);
    socket.once("close", () => connections.delete(socket));
  });
  server.on("upgrade", (req, socket, head) =>
    forwardControllerRequest(req, socket, origin, head),
  );
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise((resolve) => {
        for (const socket of connections) socket.destroy();
        server.close(resolve);
      }),
  );
  return `http://127.0.0.1:${server.address().port}`;
}

for (const failure of ["refused connection", "TCP reset"])
  test(`a peer ${failure} during a forwarded upgrade returns retryable HTTP 503`, {
    timeout: 5000,
  }, async (t) => {
    const owner = createServer();
    owner.on("upgrade", (_req, socket) => socket.resetAndDestroy());
    const closeOwner = () => new Promise((resolve) => owner.close(resolve));
    await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
    const origin = `http://127.0.0.1:${owner.address().port}`;
    if (failure === "refused connection") await closeOwner();
    else t.after(closeOwner);

    const proxy = await proxyFixture(t, origin);
    const response = await new Promise((resolve, reject) => {
      const req = request(
        proxy,
        { headers: { Connection: "Upgrade", Upgrade: "websocket" } },
        resolve,
      );
      req.once("error", reject);
      req.end();
    });
    let body = "";
    for await (const chunk of response) body += chunk;
    assert.equal(response.statusCode, 503);
    assert.deepEqual(JSON.parse(body), { error: "browser_controller_owner_moved" });
  });

test("a client TCP reset during a forwarded upgrade closes the pending peer handshake", {
  timeout: 5000,
}, async (t) => {
  const owner = createServer();
  let client, ownerSocket;
  t.after(async () => {
    client?.destroy();
    ownerSocket?.destroy();
    owner.closeAllConnections();
    await new Promise((resolve) => owner.close(resolve));
  });
  await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
  const proxy = new URL(
    await proxyFixture(t, `http://127.0.0.1:${owner.address().port}`),
  );
  const upgrade = once(owner, "upgrade");
  client = connect(Number(proxy.port), proxy.hostname);
  await once(client, "connect");
  client.write(
    `GET / HTTP/1.1\r\nHost: ${proxy.host}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n`,
  );
  [, ownerSocket] = await upgrade;
  ownerSocket.on("error", () => ownerSocket.destroy());
  ownerSocket.once("end", () => ownerSocket.destroy());
  ownerSocket.resume();
  const peerClosed = new Promise((resolve) => ownerSocket.once("close", resolve));
  client.resetAndDestroy();
  await peerClosed;

  owner.once("upgrade", (_req, socket) => {
    ownerSocket = socket;
    socket.on("error", () => socket.destroy());
    socket.end(
      "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
    );
  });
  const status = await new Promise((resolve, reject) => {
    const req = request(proxy, {
      headers: { Connection: "Upgrade", Upgrade: "websocket" },
    });
    req.once("error", reject);
    req.once("response", (response) => {
      response.resume();
      resolve(response.statusCode);
    });
    req.once("upgrade", (response, socket) => {
      socket.destroy();
      resolve(response.statusCode);
    });
    req.end();
  });
  assert.equal(status, 101);
});

test("WebSocket forwarding preserves repeated raw 101 response headers", {
  timeout: 2000,
}, async (t) => {
  const owner = createServer();
  const sockets = new Set();
  owner.on("upgrade", (_req, socket) => {
    sockets.add(socket);
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: test\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\n\r\n",
    );
  });
  await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise((resolve) => {
        for (const socket of sockets) socket.destroy();
        owner.close(resolve);
      }),
  );
  const proxy = await proxyFixture(t, `http://127.0.0.1:${owner.address().port}`);
  const headers = await new Promise((resolve, reject) => {
    const req = request(proxy, { headers: { Connection: "Upgrade", Upgrade: "test" } });
    req.once("upgrade", (res, socket) => {
      socket.destroy();
      resolve(res.rawHeaders);
    });
    req.once("error", reject);
    req.end();
  });
  const cookies = headers.flatMap((name, i) =>
    i % 2 === 0 && name.toLowerCase() === "set-cookie" ? [headers[i + 1]] : [],
  );
  assert.deepEqual(cookies, ["a=1", "b=2"]);
});

for (const auth of [false, true])
  test(`streaming forwarding has an end-to-end ${auth ? "pathname auth" : "request"} deadline`, {
    timeout: 2000,
  }, async (t) => {
    const owner = createServer((_req, res) => {
      res.writeHead(200);
      res.write("start");
      const timer = setInterval(() => res.write("still active"), 10);
      res.once("close", () => clearInterval(timer));
    });
    await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
    t.after(
      () =>
        new Promise((resolve) => {
          owner.closeAllConnections();
          owner.close(resolve);
        }),
    );
    let destination;
    const proxy = await proxyFixture(
      t,
      `http://127.0.0.1:${owner.address().port}`,
      (response) => {
        destination = response;
      },
    );
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const path = `/execution/11111111-1111-4111-8111-111111111111/${"a".repeat(64)}/${auth ? "auth?wait=1" : "files"}`;
    const res = await new Promise((resolve, reject) => {
      const req = request(proxy + path, resolve);
      req.once("error", reject);
      req.end();
    });
    res.on("error", () => {});
    await once(res, "data");
    const closed = new Promise((resolve) => res.once("close", resolve));
    if (auth) {
      t.mock.timers.tick(180000);
      await new Promise(setImmediate);
      assert.equal(destination.destroyed, false);
      t.mock.timers.tick(440000);
    } else t.mock.timers.tick(180000);
    await closed;
    assert.equal(res.complete, false);
  });

test("non-101 WebSocket responses retain valid HTTP body framing", async (t) => {
  const owner = createServer((_req, res) =>
    res
      .writeHead(503, { "content-type": "application/json" })
      .end('{"error":"browser_controller_owner_moved"}'),
  );
  await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise((resolve) => {
        owner.closeAllConnections();
        owner.close(resolve);
      }),
  );
  const proxy = await proxyFixture(t, `http://127.0.0.1:${owner.address().port}`);
  const body = await new Promise((resolve, reject) => {
    const req = request(proxy, {
      headers: { Connection: "Upgrade", Upgrade: "websocket" },
    });
    req.once("error", reject);
    req.once("response", (res) => {
      let text = "";
      res.on("data", (chunk) => (text += chunk));
      res.once("error", reject);
      res.once("end", () => resolve(text));
    });
    req.end();
  });
  assert.equal(JSON.parse(body).error, "browser_controller_owner_moved");
});

test("a raw upgrade response deadline never appends a second HTTP response inside its body", {
  timeout: 2000,
}, async (t) => {
  const owner = createServer((_req, res) => {
    res.writeHead(503, { "content-type": "application/json" });
    res.write("partial-body");
  });
  await new Promise((resolve) => owner.listen(0, "127.0.0.1", resolve));
  t.after(
    () =>
      new Promise((resolve) => {
        owner.closeAllConnections();
        owner.close(resolve);
      }),
  );
  const proxy = await proxyFixture(t, `http://127.0.0.1:${owner.address().port}`);
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const res = await new Promise((resolve, reject) => {
    const req = request(
      proxy,
      { headers: { Connection: "Upgrade", Upgrade: "websocket" } },
      resolve,
    );
    req.once("error", reject);
    req.end();
  });
  let body = "";
  res.on("data", (chunk) => (body += chunk));
  res.on("error", () => {});
  await once(res, "data");
  const closed = new Promise((resolve) => res.once("close", resolve));
  t.mock.timers.tick(180000);
  await closed;
  assert.equal(body, "partial-body");
});

test("an already disconnected forwarding peer cannot execute commands on the owner", async (t) => {
  let calls = 0;
  const server = createServer();
  const host = createNetworkHostControl({
    server,
    dispatch: async () => ({ called: ++calls }),
  });
  const forwarding = createHostForwarding();
  t.after(async () => {
    forwarding.close();
    host.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const life = new AbortController();
  life.abort();
  await assert.rejects(
    forwarding.request(
      `http://127.0.0.1:${server.address().port}`,
      { op: "session" },
      { signal: life.signal, callback: async () => {} },
    ),
    /browser_controller_owner_moved/,
  );
  assert.equal(calls, 0);
});

test("an in-flight forwarded command reports disconnect without inviting replay", async (t) => {
  const server = createServer();
  const entered = Promise.withResolvers(),
    resume = Promise.withResolvers();
  const host = createNetworkHostControl({
    server,
    async dispatch() {
      entered.resolve();
      await resume.promise;
      return { stopped: true };
    },
  });
  const forwarding = createHostForwarding();
  t.after(async () => {
    resume.resolve();
    forwarding.close();
    host.close();
    await new Promise((resolve) => server.close(resolve));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const pending = forwarding.request(
    `http://127.0.0.1:${server.address().port}`,
    { op: "finalize", executionId: "example" },
    { signal: new AbortController().signal, callback: async () => {} },
    AbortSignal.timeout(5000),
  );
  const outcome = assert.rejects(pending, { message: "browser_control_disconnected" });
  await entered.promise;
  host.close();
  await outcome;
});
