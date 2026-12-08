import assert from "node:assert/strict";
import test from "node:test";
import { Takeover } from "../dist/takeover.js";

test("a lease is granted only after automation has stopped and requires the same holder", async () => {
  let finish;
  const stopped = new Promise((resolve) => {
    finish = resolve;
  });
  const control = new Takeover(
    "ws://unused",
    () => stopped,
    async () => ({
      close() {},
      async call(method) {
        if (method === "Target.getTargets")
          return {
            targetInfos: [
              { type: "page", targetId: "blank", url: "about:blank" },
              { type: "page", targetId: "page", url: "https://example.com/login" },
            ],
          };
        return { sessionId: "session" };
      },
    }),
  );
  const acquiring = control.command({
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  });
  assert.equal(control.state, "stopping");
  await assert.rejects(
    control.command({ op: "release", actorId: "human", leaseId: "lease" }),
    /stale/,
  );
  finish();
  const lease = await acquiring;
  assert.equal(lease.state, "human");
  assert.equal(lease.targetId, "page");
  await assert.rejects(
    control.command({
      op: "release",
      actorId: "other",
      leaseId: "lease",
      epoch: lease.epoch,
      origin: "https://example.com",
    }),
    /stale/,
  );
  assert.equal(
    (
      await control.command({
        op: "release",
        actorId: "human",
        leaseId: "lease",
        epoch: lease.epoch,
        origin: "https://example.com",
      })
    ).state,
    "automation",
  );
  assert.equal(
    (
      await control.command({
        op: "release",
        actorId: "human",
        leaseId: "lease",
        epoch: lease.epoch,
        origin: "https://example.com",
      })
    ).state,
    "automation",
  );
});

test("uncertain automation stop never grants human control", async () => {
  const control = new Takeover("ws://unused", async () => {
    throw Error("still running");
  });
  await assert.rejects(
    control.command({
      op: "acquire",
      actorId: "human",
      leaseId: "lease",
      automationStopped: true,
    }),
    /stop_uncertain/,
  );
  assert.equal(control.state, "uncertain");
});

test("a bound acquisition validates its target before stopping automation", async () => {
  const b = browser();
  let stops = 0;
  const control = new Takeover(
    "ws://unused",
    async () => {
      stops++;
    },
    b.connect,
  );
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
    targetId: "page",
    origin: "https://example.com",
  };
  await assert.rejects(
    control.command({ ...grant, targetId: "missing" }),
    /browser_page_unavailable/,
  );
  await assert.rejects(
    control.command({ ...grant, origin: "https://other.example" }),
    /browser_origin_mismatch/,
  );
  await assert.rejects(
    control.command({ ...grant, targetId: undefined }),
    /browser_takeover_request_invalid/,
  );
  await assert.rejects(
    control.command({
      op: "status",
      targetId: "page",
      origin: "https://other.example",
    }),
    /browser_origin_mismatch/,
  );
  assert.equal(
    (
      await control.command({
        op: "status",
        targetId: "page",
        origin: "https://example.com",
      })
    ).origin,
    "https://example.com",
  );
  assert.equal(stops, 0, "a rejected binding must not stop automation");
  assert.equal(control.state, "automation");
  const lease = await control.command(grant);
  assert.equal(lease.state, "human");
  assert.equal(lease.targetId, "page");
  assert.equal(lease.origin, "https://example.com");
  assert.equal(stops, 1);
});

test("a bound replacement of an expired lease stays fenced when its tab changes", async (t) => {
  const b = browser();
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  let reads = 0,
    navigating = false;
  const control = new Takeover(
    "ws://unused",
    async () => {},
    async () => {
      const cdp = await b.connect();
      return {
        ...cdp,
        async call(method, params, sessionId) {
          if (navigating && method === "Target.getTargets" && ++reads === 2)
            b.navigate("https://other.example/login");
          return cdp.call(method, params, sessionId);
        },
      };
    },
  );
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
    targetId: "page",
  };
  const lease = await control.command({ ...grant, origin: "https://example.com" });
  now = lease.expiresAt;
  navigating = true;
  reads = 0;
  await assert.rejects(
    control.command({ ...grant, origin: "https://example.com" }),
    /browser_origin_mismatch/,
  );
  assert.equal(control.state, "uncertain", "an expired lease stays fenced");
  assert.equal(control.leaseExpiresAt, undefined, "no tab may hold a human lease");
});

test("a bound re-acquisition for another tab is refused while a lease is held", async () => {
  const b = browser();
  const control = new Takeover(
    "ws://unused",
    async () => {},
    async () => {
      const cdp = await b.connect();
      return {
        ...cdp,
        async call(method, params, sessionId) {
          if (method === "Target.getTargets")
            return {
              targetInfos: [
                { type: "page", targetId: "page", url: "https://example.com/login" },
                { type: "page", targetId: "other", url: "https://example.com/other" },
              ],
            };
          return cdp.call(method, params, sessionId);
        },
      };
    },
  );
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  };
  const lease = await control.command({
    ...grant,
    targetId: "page",
    origin: "https://example.com",
  });
  assert.equal(lease.targetId, "page");
  assert.equal(
    (
      await control.command({
        ...grant,
        targetId: "page",
        origin: "https://example.com",
      })
    ).epoch,
    lease.epoch,
  );
  await assert.rejects(
    control.command({ ...grant, targetId: "other", origin: "https://example.com" }),
    /browser_control_busy/,
  );
});

test("a bound target that changes origin while automation stops leaves no lease", async () => {
  const b = browser();
  let reads = 0;
  const control = new Takeover(
    "ws://unused",
    async () => {},
    async () => {
      const cdp = await b.connect();
      return {
        ...cdp,
        async call(method, params, sessionId) {
          // The tab navigates after the pre-check, while automation is being stopped.
          if (method === "Target.getTargets" && ++reads === 2)
            b.navigate("https://other.example/login");
          return cdp.call(method, params, sessionId);
        },
      };
    },
  );
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
    targetId: "page",
  };
  await assert.rejects(
    control.command({ ...grant, origin: "https://example.com" }),
    /browser_origin_mismatch/,
  );
  assert.equal(control.state, "automation", "no tab may hold a human lease");
  assert.equal(control.leaseExpiresAt, undefined);
  const lease = await control.command({
    ...grant,
    origin: "https://other.example",
  });
  assert.equal(lease.state, "human");
});

function browser() {
  const calls = [];
  let url = "https://example.com/login",
    generation = "first";
  return {
    calls,
    navigate(value) {
      url = value;
      generation += "-next";
    },
    connect: async () => ({
      close() {},
      async call(method, params = {}) {
        calls.push({ method, params });
        if (method === "Target.getTargets")
          return { targetInfos: [{ type: "page", targetId: "page", url }] };
        if (method === "Target.attachToTarget") return { sessionId: "session" };
        if (method === "Page.getFrameTree")
          return { frameTree: { frame: { id: "frame", loaderId: generation, url } } };
        if (method === "Page.captureScreenshot") return { data: "jpeg" };
        if (method === "Page.getNavigationHistory")
          return { currentIndex: 1, entries: [{ id: 10 }, { id: 20 }, { id: 30 }] };
        if (method === "Page.getLayoutMetrics")
          return { cssVisualViewport: { clientWidth: 800, clientHeight: 600 } };
        if (method === "Page.createIsolatedWorld") return { executionContextId: 1 };
        if (method === "Runtime.evaluate")
          return {
            result: {
              value: { url: "https://example.com/api/me", text: '{"loggedIn":true}' },
            },
          };
        return {};
      },
    }),
  };
}

test("takeover queries and renews its holder, rejects changed origins on release, and replaces safely", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  };
  const lease = await control.command(grant);
  const identity = { actorId: "human", leaseId: "lease", epoch: lease.epoch };
  assert.equal(
    (await control.command({ op: "status", actorId: "other" })).epoch,
    undefined,
  );
  assert.equal(
    (await control.command({ op: "status", actorId: "human" })).leasedByYou,
    true,
  );
  assert.equal((await control.command(grant)).epoch, lease.epoch);
  assert.equal((await control.command({ ...identity, op: "renew" })).state, "human");
  assert(b.calls.some((call) => call.method === "Runtime.terminateExecution"));
  assert(b.calls.some((call) => call.method === "Page.stopLoading"));
  b.navigate("https://other.example/login");
  await assert.rejects(
    control.command({ ...identity, op: "release", origin: "https://other.example" }),
    /origin_mismatch/,
  );
  assert.equal(control.state, "uncertain");
  const replacement = await control.command({
    ...grant,
    leaseId: "new",
    replaceExisting: true,
  });
  assert.notEqual(replacement.epoch, lease.epoch);
  await assert.rejects(control.command({ ...identity, op: "renew" }), /stale/);
});

test("lease expiry fences input and replacement requires another confirmed automation stop", async (t) => {
  const b = browser();
  let now = Date.now(),
    stops = 0;
  t.mock.method(Date, "now", () => now);
  const control = new Takeover(
    "ws://unused",
    async () => {
      stops++;
    },
    b.connect,
  );
  const grant = {
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  };
  const lease = await control.command(grant);
  const identity = { actorId: "human", leaseId: "lease", epoch: lease.epoch };
  const frame = await control.command({ ...identity, op: "frame" });
  now = lease.expiresAt;
  await assert.rejects(
    control.command({ ...identity, ...frame, op: "text", text: "expired" }),
    /control_expired/,
  );
  assert.equal(
    (await control.command({ op: "status", actorId: "human" })).state,
    "uncertain",
  );
  await assert.rejects(
    control.command({ ...grant, automationStopped: false }),
    /takeover_request_invalid/,
  );
  assert.equal(stops, 1);
  const replacement = await control.command({ ...grant, leaseId: "replacement" });
  assert.equal(stops, 2);
  assert.equal(replacement.state, "human");
  assert.notEqual(replacement.epoch, lease.epoch);
  await assert.rejects(control.command({ ...identity, op: "renew" }), /control_stale/);
});

test("renewal preserves the lease deadline when it expires during the page lookup", {
  timeout: 3000,
}, async (t) => {
  const b = browser();
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const entered = Promise.withResolvers();
  const reply = Promise.withResolvers();
  t.after(reply.resolve);
  let renewing = false;
  const control = new Takeover(
    "ws://unused",
    async () => {},
    async () => {
      const cdp = await b.connect();
      return {
        ...cdp,
        async call(method, params) {
          if (renewing && method === "Target.getTargets") {
            entered.resolve();
            await reply.promise;
          }
          return cdp.call(method, params);
        },
      };
    },
  );
  const grant = { actorId: "human", leaseId: "lease", automationStopped: true };
  const lease = await control.command({ ...grant, op: "acquire" });
  renewing = true;
  const identity = { ...grant, epoch: lease.epoch };
  const renewal = control.command({ ...identity, op: "renew" });
  const rejected = assert.rejects(renewal, /browser_control_expired/);
  await entered.promise;
  now = lease.expiresAt;
  assert.equal(control.heldBy(grant.actorId, grant.leaseId, lease.epoch), false);
  reply.resolve();
  await rejected;
  assert.equal(control.leaseExpiresAt, lease.expiresAt);
  const next = await control.command({ ...grant, actorId: "next", op: "acquire" });
  assert.equal(next.state, "human");
});

test("host release recovers an expired lease and keeps an unconfirmed stop fenced", async (t) => {
  const b = browser();
  let now = Date.now();
  t.mock.method(Date, "now", () => now);
  const grant = {
    op: "acquire",
    actorId: "viewer",
    leaseId: "viewer",
    automationStopped: true,
  };
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const lease = await control.command(grant);
  now = lease.expiresAt;
  assert.equal(control.resumeViewer("viewer"), undefined);
  assert.equal(control.state, "uncertain");
  b.navigate("https://other.example/login");
  await assert.rejects(
    control.command({
      ...grant,
      op: "release",
      epoch: lease.epoch,
      origin: "https://other.example",
    }),
    /browser_origin_mismatch/,
  );
  control.releaseFromHost();
  assert.equal(control.state, "automation");
  assert.equal(control.leaseExpiresAt, undefined);

  const failed = new Takeover(
    "ws://unused",
    async () => {
      throw Error("unconfirmed stop");
    },
    b.connect,
  );
  await assert.rejects(failed.command(grant), /browser_stop_uncertain/);
  now += 600_000;
  assert.throws(() => failed.releaseFromHost(), /browser_stop_uncertain/);
  await assert.rejects(failed.command(grant), /browser_stop_uncertain/);
  assert.equal(failed.state, "uncertain");
});

test("confirmed stop remains recoverable when there is no HTTP page", async () => {
  const b = browser();
  b.navigate("about:blank");
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const acquire = {
    op: "acquire",
    actorId: "viewer",
    leaseId: "viewer",
    automationStopped: true,
  };
  await assert.rejects(control.command(acquire), /browser_page_unavailable/);
  assert(b.calls.some((call) => call.method === "Page.stopLoading"));
  assert.equal(control.state, "uncertain");
  control.releaseFromHost();
  assert.equal(control.state, "automation");
  await assert.rejects(
    control.command({ op: "readback", url: "https://example.com/api/me" }),
    /browser_page_unavailable/,
  );
  assert.equal(control.state, "automation");
  b.navigate("https://example.com/login");
  assert.equal((await control.command(acquire)).state, "human");
});

test("the trusted host can release when the page disappears during viewer handback", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const grant = { actorId: "viewer", leaseId: "viewer" };
  const lease = await control.command({
    op: "acquire",
    ...grant,
    automationStopped: true,
  });
  b.navigate("about:blank");
  await assert.rejects(
    control.command({
      op: "release",
      ...grant,
      epoch: lease.epoch,
      origin: lease.origin,
    }),
    /browser_page_unavailable/,
  );
  assert.equal(control.state, "uncertain");
  control.releaseFromHost();
  assert.equal(control.state, "automation");
});

test("the trusted host can release after a viewer handback rejects a changed origin", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const grant = { actorId: "viewer", leaseId: "viewer" };
  const lease = await control.command({
    op: "acquire",
    ...grant,
    automationStopped: true,
  });
  const identity = { ...grant, epoch: lease.epoch };
  b.navigate("https://other.example/login");
  await assert.rejects(
    control.command({ op: "release", ...identity, origin: "https://other.example" }),
    /browser_origin_mismatch/,
  );
  assert.equal(control.state, "uncertain");
  control.releaseFromHost();
  assert.equal(control.state, "automation");
  await assert.rejects(
    control.command({ op: "renew", ...identity }),
    /browser_control_stale/,
  );
});

test("human input consumes one fresh frame and rejects navigation and out-of-bounds pointers", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const lease = await control.command({
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  });
  const identity = { actorId: "human", leaseId: "lease", epoch: lease.epoch };
  let frame = await control.command({ ...identity, op: "frame" });
  await assert.rejects(
    control.command({ ...identity, ...frame, op: "pointer", x: 800, y: 10 }),
    /pointer_invalid/,
  );
  frame = await control.command({ ...identity, op: "frame" });
  await control.command({ ...identity, ...frame, op: "text", text: "hello" });
  await assert.rejects(
    control.command({ ...identity, ...frame, op: "text", text: "again" }),
    /frame_stale/,
  );
  frame = await control.command({ ...identity, op: "frame" });
  b.navigate("https://example.com/next");
  await assert.rejects(
    control.command({ ...identity, ...frame, op: "text", text: "stale" }),
    /frame_stale/,
  );
});

for (const [op, fail] of [
  ["readback", false],
  ["acquire", false],
  ["acquire", true],
  ["release", false],
]) {
  test(`uncertain viewport cleanup keeps ${op} fenced after ${fail ? "failed" : "successful"} browser reply`, {
    timeout: 3000,
  }, async (t) => {
    const b = browser();
    const entered = Promise.withResolvers();
    const reply = Promise.withResolvers();
    t.after(reply.resolve);
    let block = false,
      reads = 0;
    const control = new Takeover(
      "ws://unused",
      async () => {},
      async () => {
        const cdp = await b.connect();
        return {
          ...cdp,
          async call(method, params) {
            if (
              block &&
              method === "Target.getTargets" &&
              ++reads === (op === "acquire" ? 2 : 1)
            ) {
              entered.resolve();
              await reply.promise;
              if (fail) throw Error("browser_cdp_operation_failed");
            }
            return cdp.call(method, params);
          },
        };
      },
    );
    const identity = { actorId: "viewer", leaseId: "viewer", automationStopped: true };
    const lease =
      op === "release"
        ? await control.command({ op: "acquire", ...identity })
        : undefined;
    block = true;
    const transition = control.command({
      op,
      ...identity,
      epoch: lease?.epoch,
      // An acquire keeps its unbound selected-target behavior here.
      ...(op === "acquire"
        ? {}
        : {
            targetId: "page",
            origin: "https://example.com",
            url: "https://example.com/api/me",
          }),
    });
    await Promise.race([
      entered.promise,
      transition.then(() => assert.fail("The expected CDP query was not issued")),
    ]);
    control.uncertainMutation(Error("browser_cdp_closed"));
    reply.resolve();
    await assert.rejects(transition, /browser_stop_uncertain/);
    assert.equal(control.state, "uncertain");
    assert.throws(() => control.releaseFromHost(), /browser_stop_uncertain/);
  });
}

for (const boundary of [
  "Page.captureScreenshot",
  "Page.getLayoutMetrics",
  "Input.dispatchMouseEvent",
]) {
  test(`viewport invalidation during ${boundary} preserves interactive frame ordering`, {
    timeout: 2000,
  }, async (t) => {
    const b = browser();
    const entered = Promise.withResolvers();
    const unblock = Promise.withResolvers();
    t.after(unblock.resolve);
    let armed = false;
    const control = new Takeover(
      "ws://unused",
      async () => {},
      async () => {
        const cdp = await b.connect();
        return {
          ...cdp,
          async call(method, params) {
            if (armed && method === boundary) {
              armed = false;
              entered.resolve();
              await unblock.promise;
            }
            return cdp.call(method, params);
          },
        };
      },
    );
    const identity = { actorId: "human", leaseId: "lease" };
    const lease = await control.command({
      op: "acquire",
      ...identity,
      automationStopped: true,
    });
    const frame = {
      op: "frame",
      ...identity,
      epoch: lease.epoch,
      targetId: lease.targetId,
    };
    let action = frame;
    if (boundary !== "Page.captureScreenshot")
      action = {
        ...frame,
        ...(await control.command(frame)),
        op: "pointer",
        x: 10,
        y: 10,
      };
    armed = true;
    const result = control.command(action);
    await entered.promise;
    control.invalidateFrame();
    unblock.resolve();
    if (boundary === "Input.dispatchMouseEvent") await result;
    else await assert.rejects(result, /browser_frame_stale/);
    assert.deepEqual(
      b.calls
        .filter((call) => call.method === "Input.dispatchMouseEvent")
        .map((call) => call.params.type),
      boundary === "Input.dispatchMouseEvent" ? ["mousePressed", "mouseReleased"] : [],
    );
    assert.ok((await control.command(frame)).frameRevision);
  });
}

test("same-origin JSON readback fences automation and rejects cross-origin or credentialed URLs", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const result = await control.command({
    op: "readback",
    url: "https://example.com/api/me",
  });
  assert.equal(JSON.parse(result.text).loggedIn, true);
  assert.equal(control.state, "automation");
  assert(b.calls.some((call) => call.method === "Page.createIsolatedWorld"));
  assert(
    b.calls.some(
      (call) =>
        call.method === "Network.setBypassServiceWorker" &&
        call.params.bypass === false,
    ),
  );
  for (const url of [
    "https://other.example/me",
    "https://user:password@example.com/me",
    "http://example.com/me",
  ]) {
    await assert.rejects(control.command({ op: "readback", url }), /origin_mismatch/);
    assert.equal(control.state, "automation");
  }
});

test("scroll uses bounded viewport coordinates and explicit handoff confirms a new origin from a fresh frame", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const lease = await control.command({
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  });
  const identity = { actorId: "human", leaseId: "lease", epoch: lease.epoch };
  assert.equal(control.heldBy("human", "lease", lease.epoch), true);
  assert.equal(control.heldBy("other", "lease", lease.epoch), false);
  let frame = await control.command({ ...identity, op: "frame" });
  await assert.rejects(
    control.command({
      ...identity,
      ...frame,
      op: "scroll",
      x: 10,
      y: 20,
      deltaX: 0,
      deltaY: 2001,
    }),
    /pointer_invalid/,
  );
  frame = await control.command({ ...identity, op: "frame" });
  await control.command({
    ...identity,
    ...frame,
    op: "scroll",
    x: 10,
    y: 20,
    deltaX: 0,
    deltaY: 200,
  });
  assert(
    b.calls.some(
      (call) =>
        call.method === "Input.dispatchMouseEvent" && call.params.type === "mouseWheel",
    ),
  );
  b.navigate("https://other.example/complete");
  frame = await control.command({ ...identity, op: "frame" });
  await assert.rejects(
    control.command({
      ...identity,
      ...frame,
      op: "confirmTarget",
      frameRevision: "old",
    }),
    /frame_stale/,
  );
  await control.command({ ...identity, ...frame, op: "confirmTarget" });
  assert.equal(
    (
      await control.command({
        ...identity,
        op: "release",
        origin: "https://other.example",
      })
    ).state,
    "automation",
  );
});

test("embedded navigation and editing keys retain lease and frame checks", async () => {
  const b = browser();
  const control = new Takeover("ws://unused", async () => {}, b.connect);
  const lease = await control.command({
    op: "acquire",
    actorId: "human",
    leaseId: "lease",
    automationStopped: true,
  });
  const identity = { actorId: "human", leaseId: "lease", epoch: lease.epoch };
  const apply = async (action) =>
    control.command({
      ...identity,
      ...(await control.command({ ...identity, op: "frame" })),
      ...action,
    });
  for (const url of [
    "javascript:alert(1)",
    "file:///etc/passwd",
    "https://user:secret@example.com",
  ])
    await assert.rejects(apply({ op: "navigate", url }), /navigation_invalid/);
  await apply({ op: "navigate", url: "https://example.com/next" });
  await apply({ op: "reload" });
  await apply({ op: "key", key: "Back" });
  await apply({ op: "key", key: "Forward" });
  await apply({ op: "key", key: "SelectAll" });
  await apply({ op: "key", key: "Tab", modifiers: 8 });
  await assert.rejects(
    apply({ op: "key", key: "Tab", modifiers: 2 }),
    /operation_invalid/,
  );
  assert(
    b.calls.some(
      (call) =>
        call.method === "Page.navigate" &&
        call.params.url === "https://example.com/next",
    ),
  );
  assert(b.calls.some((call) => call.method === "Page.reload"));
  assert.deepEqual(
    b.calls
      .filter((call) => call.method === "Page.navigateToHistoryEntry")
      .map((call) => call.params.entryId),
    [10, 30],
  );
  assert(
    b.calls.some(
      (call) =>
        call.method === "Input.dispatchKeyEvent" &&
        call.params.key === "a" &&
        call.params.modifiers === 2,
    ),
  );
});
