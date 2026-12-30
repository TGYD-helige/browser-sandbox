import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import { connect } from "node:net";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import WebSocket, { WebSocketServer } from "ws";
import { attachCdpProxy } from "../dist/cdp-proxy.js";
import { sessionRequest } from "../dist/session.js";

import { fixture } from "./access-fixture.mjs";

test("only the trusted host issues access; watching and HTTP assets preserve lazy startup", async (t) => {
  const f = await fixture(t);
  await assert.rejects(
    f.gateway.command({ op: "access_create", executionId: f.executionId }),
    /host_authority/,
  );
  const access = await f.issue();
  const view = await f.viewer(access.viewerUrl);
  const state = await view.wait((message) => message.type === "state");
  assert.equal(state.browser.state, "unused");
  assert.equal(state.canAcquire, false);
  assert.equal(f.launches, 0);
  const page = await fetch(f.origin + "/view");
  assert.equal(page.status, 200);
  assert.match(await page.text(), /browser-viewer/);
  assert.equal(page.headers.get("referrer-policy"), "no-referrer");
  assert.equal((await fetch(f.origin + "/viewer.js")).status, 200);
  assert.equal((await sessionRequest(access.cdpUrl)).state, "unused");
  assert.equal(
    (
      await fetch(
        f.origin + "/execution/" + new URL(access.viewerUrl).hash.slice(1) + "/session",
      )
    ).status,
    403,
  );
  assert.equal((await view.command("acquire")).error, "browser_control_denied");
});

test("remote CDP, files and observation work without bypassing the local UID check", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const view = await f.viewer(access.viewerUrl);
  const frame = await view.wait((message) => message.type === "frame");
  assert.equal(frame.interactive, false);
  view.client.send(JSON.stringify({ type: "ack", sequence: frame.sequence }));
  const targets = await view.wait((message) => message.type === "targets");
  assert.deepEqual(
    targets.targets.map((item) => item.targetId),
    ["page"],
  );
  const file = access.cdpUrl.replace(/^ws/, "http") + "/files/note.txt";
  assert.equal((await fetch(file, { method: "PUT", body: "hello" })).status, 201);
  assert.equal(await (await fetch(file)).text(), "hello");
  assert.equal((await sessionRequest(access.cdpUrl)).connectedClients, 1);
  assert.equal(f.launches, 1);
});

for (const managed of [false, true]) {
  test(`access and session byte limits (${managed ? "managed" : "standalone"})`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, managed);
    for (const options of [
      { durationMs: null },
      { durationMs: 0 },
      { durationMs: 1800001 },
      { actorId: "bad actor" },
      { control: 1 },
      { resize: "true" },
    ])
      await assert.rejects(f.issue(options), /browser_access_request_invalid/);
    const access = await f.issue({ durationMs: 1800000, actorId: "a".repeat(128) });
    const url = access.cdpUrl.replace(/^ws/, "http") + "/session";
    const post = (body) => fetch(url, { method: "POST", body });
    const json = JSON.stringify({ action: "status", extra: "中" });
    const body = json + " ".repeat(8192 - Buffer.byteLength(json));
    for (const input of [body.slice(0, -1), body]) {
      const res = await post(input);
      assert.equal(res.status, 200);
      assert.equal((await res.json()).state, "unused");
    }
    assert.equal((await post(`${body} `)).status, 413);
    const get = request(url, { headers: { "content-length": 8193 } });
    const response = once(get, "response");
    get.end(`${body} `);
    const [oversized] = await response;
    oversized.resume();
    assert.equal(oversized.statusCode, 413);
    assert.equal((await post("[]")).status, 400);
    assert.equal((await post("{")).status, 400);
    assert.equal((await fetch(url, { method: "PUT" })).status, 405);
    assert.equal(f.launches, 0);
  });

  test(`CDP-only access issues one expiring grant without changing viewer handback (${managed ? "managed" : "standalone"})`, {
    timeout: 5000,
  }, async (t) => {
    const f = await fixture(t, {}, {}, managed);
    const access = await f.issue();
    const original = await f.agent(access.cdpUrl);
    const viewer = await f.viewer(access.viewerUrl);
    await viewer.wait((message) => message.type === "state");
    const release = () =>
      f.host({
        op: "takeover_release_if_current",
        executionId: f.executionId,
        expectedViewerRevision: access.viewerRevision,
      });
    if (managed) {
      f.failNextViewerRelease();
      await assert.rejects(release(), /browser_control_disconnected/);
    }
    const requestedAt = Date.now();
    const durationMs = 60_000;
    const cdp = await f.host({
      op: "access_create_cdp",
      executionId: f.executionId,
      durationMs,
    });
    assert.deepEqual(Object.keys(cdp).sort(), ["cdpUrl", "executionId", "expiresAt"]);
    assert.notEqual(cdp.cdpUrl, access.cdpUrl);
    assert.equal(cdp.executionId, f.executionId);
    assert(cdp.expiresAt >= requestedAt + durationMs);
    assert(cdp.expiresAt <= Date.now() + durationMs);
    assert.equal(viewer.client.readyState, WebSocket.OPEN);
    const client = await f.agent(cdp.cdpUrl);
    const viewerClosed = once(viewer.client, "close");
    assert.equal((await release()).state, "automation");
    await viewerClosed;
    assert.equal(client.readyState, WebSocket.OPEN);
    const reply = once(original, "message", { signal: AbortSignal.timeout(2000) });
    original.send(JSON.stringify({ id: 2, method: "Browser.getVersion" }));
    assert.deepEqual(JSON.parse(String((await reply)[0])), { id: 2, result: {} });
    await f.agent(access.cdpUrl);
  });
}

test("private and remote file routes share one transfer admission limit", async (t) => {
  const f = await fixture(t, {}, { resolvePeerUid: async () => 100001 });
  const local = await f.gateway.command(
    { op: "endpoint", executionId: f.executionId },
    true,
  );
  const remote = await f.issue();
  const localBase = local.wsEndpoint.replace(/^ws/, "http");
  const requests = [];
  try {
    for (let i = 0; i < 16; i++) {
      const upload = request(`${localBase}/files/pending-${i}`, {
        method: "PUT",
        headers: { "content-length": "2" },
      });
      upload.on("error", () => {});
      upload.write("x");
      requests.push(upload);
    }
    let status;
    for (let i = 0; i < 100; i++) {
      const response = await fetch(`${localBase}/files/missing`);
      status = response.status;
      await response.arrayBuffer();
      if (status === 429) break;
      await delay(10);
    }
    assert.equal(status, 429);
    assert.equal(
      (await fetch(remote.cdpUrl.replace(/^ws/, "http") + "/files/missing")).status,
      429,
    );
  } finally {
    for (const upload of requests) upload.destroy();
  }
});

test("remote stop returns its terminal response before the revoked connection closes", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const result = await sessionRequest(access.cdpUrl, "stop");
  assert.equal(result.state, "stopped");
  await assert.rejects(sessionRequest(access.cdpUrl));
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  const fresh = await f.issue();
  assert.equal((await sessionRequest(fresh.cdpUrl)).state, "stopped");
});

test("remote startup failure delivers its sanitized WebSocket close frame and revokes the grant", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  f.failNextLaunch(Error("browser_profile_storage_unavailable"));
  const client = f.rawAgent(access.cdpUrl);
  const closed = once(client, "close");
  const [code, reason] = await closed;
  assert.equal(code, 1011);
  assert.equal(reason.toString(), "browser_profile_storage_unavailable");
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  assert.equal(f.launches, 1);
});

test("an admitted slow stop drains while the same grant already rejects new requests", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let notifyClosing;
  const closing = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  f.onBrowserClose(async () => {
    notifyClosing();
    await delay(1200);
  });
  const stopping = sessionRequest(access.cdpUrl, "stop");
  await closing;
  await assert.rejects(sessionRequest(access.cdpUrl));
  await assert.rejects(f.agent(access.cdpUrl), /403/);
  assert.equal((await stopping).state, "stopped");
});

test("explicit revocation overrides a generation's terminal-response drain", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let started, release;
  const entered = new Promise((resolve) => {
    started = resolve;
  });
  const closing = new Promise((resolve) => {
    release = resolve;
  });
  f.onBrowserClose(async () => {
    started();
    await closing;
  });
  const stopping = sessionRequest(access.cdpUrl, "stop").then(
    () => "unexpected success",
    () => "cancelled",
  );
  await entered;
  await f.gateway.command({ op: "access_revoke", executionId: f.executionId }, true);
  let timer;
  let outcome;
  try {
    outcome = await Promise.race([
      stopping,
      new Promise((resolve) => {
        timer = setTimeout(() => resolve("not cancelled"), 1000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
    release();
  }
  assert.equal(outcome, "cancelled");
});

test("CDP admission rechecks a grant revoked while authorization was awaited", async (t) => {
  const server = createServer();
  const life = new AbortController();
  let launches = 0;
  const entry = { revoked: false, peers: new Set() };
  const proxy = attachCdpProxy({
    server,
    WebSocket,
    WebSocketServer,
    executions: {
      closing: false,
      ensureStarted() {
        launches++;
      },
    },
    authorize: async () => {
      queueMicrotask(() => life.abort());
      return { entry, signal: life.signal };
    },
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const client = new WebSocket(
    `ws://127.0.0.1:${server.address().port}/execution/${"a".repeat(64)}`,
  );
  client.on("error", () => {});
  t.after(async () => {
    client.terminate();
    proxy.close();
    await new Promise((resolve) => server.close(resolve));
  });
  const status = await new Promise((resolve) =>
    client.once("unexpected-response", (_req, res) => {
      res.resume();
      resolve(res.statusCode);
    }),
  );
  assert.equal(status, 403);
  assert.equal(launches, 0);
});

test("a stop receipt identifies the stopped generation when a replacement is already starting", async (t) => {
  const f = await fixture(t, {}, { resolvePeerUid: async () => 100001 });
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  const original = await sessionRequest(access.cdpUrl);
  let notifyClosing, release;
  const entered = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  const closing = new Promise((resolve) => {
    release = resolve;
  });
  f.onBrowserClose(async () => {
    notifyClosing();
    await closing;
  });
  const stopping = sessionRequest(access.cdpUrl, "stop");
  await entered;
  try {
    const replacement = f.rawAgent(f.privateEndpoint);
    await once(replacement, "open");
    release();
    const stopped = await stopping;
    assert.equal(stopped.state, "stopped");
    assert.equal(stopped.generation, original.generation);
  } finally {
    release();
  }
});

test("a fully read stop request closes at its real deadline while cleanup continues", async (t) => {
  const f = await fixture(t);
  const access = await f.issue();
  await f.agent(access.cdpUrl);
  let notifyClosing, release;
  const entered = new Promise((resolve) => {
    notifyClosing = resolve;
  });
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let cleaned = false;
  f.onBrowserClose(async () => {
    notifyClosing();
    await gate;
    cleaned = true;
  });
  const socket = connect(Number(new URL(f.origin).port), "127.0.0.1");
  t.after(() => socket.destroy());
  socket.on("error", () => {});
  let output = "";
  socket.on("data", (data) => {
    output += data;
  });
  const closed = once(socket, "close");
  await once(socket, "connect");
  const body = JSON.stringify({ action: "stop" });
  const started = Date.now();
  socket.write(
    `POST ${new URL(access.cdpUrl).pathname}/session HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`,
  );
  await entered;
  let timer;
  try {
    const ended = await Promise.race([
      closed.then(() => true),
      new Promise((resolve) => {
        timer = setTimeout(() => resolve(false), 31_500);
      }),
    ]);
    assert.equal(ended, true, "the response must close at the 30-second deadline");
    assert.ok(Date.now() - started >= 29_000, "the actual server deadline must run");
    assert.equal(output, "");
    assert.equal(cleaned, false);
  } finally {
    clearTimeout(timer);
    release();
    socket.destroy();
  }
  const fresh = await f.issue();
  assert.equal((await sessionRequest(fresh.cdpUrl)).state, "stopped");
  assert.equal(cleaned, true);
});

for (const transport of ["CDP", "viewer"]) {
  test(`a pipelined ${transport} upgrade cannot truncate an admitted stop response`, async (t) => {
    const f = await fixture(t);
    const access = await f.issue();
    await f.agent(access.cdpUrl);
    f.onBrowserClose(() => delay(30));
    const socket = connect(Number(new URL(f.origin).port), "127.0.0.1");
    t.after(() => socket.destroy());
    socket.on("error", () => {});
    let output = "";
    socket.on("data", (data) => {
      output += data;
    });
    const closed = once(socket, "close");
    await once(socket, "connect");
    const path = new URL(access.cdpUrl).pathname;
    const upgradePath = transport === "CDP" ? path : "/view/socket";
    const body = JSON.stringify({ action: "stop" });
    socket.write(
      `POST ${path}/session HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}GET ${upgradePath} HTTP/1.1\r\nHost: 127.0.0.1\r\nOrigin: ${f.origin}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\nSec-WebSocket-Version: 13\r\n\r\n`,
    );
    await closed;
    assert.match(output, /HTTP\/1\.1 200/);
    assert.match(output, /"state":"stopped"/);
    assert.doesNotMatch(output, /101 Switching Protocols/);
    await assert.rejects(f.agent(access.cdpUrl), /403/);
  });
}
