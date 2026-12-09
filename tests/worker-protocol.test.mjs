import assert from "node:assert/strict";
import { test } from "node:test";
import {
  WORKER_PROTOCOL,
  workerIdle,
  workerIdleProtection,
} from "../dist/worker-protocol.js";

const status = (session = {}, extra = {}) => ({
  protocol: "browser-sandbox.worker/v2",
  session: {
    state: "live",
    generation: "generation-1",
    connectedClients: 0,
    hardExpiresAt: 10000,
    ...session,
  },
  takeover: "automation",
  pendingAuth: 0,
  controlPending: false,
  ...extra,
});

test("idle reclamation keeps clients, retained pages, takeover and pending sign-in", () => {
  assert.equal(WORKER_PROTOCOL, "browser-sandbox.worker/v2");
  assert.equal(workerIdle(status(), 1000), true);
  assert.equal(workerIdle(status({ connectedClients: 1 }), 1000), false);
  assert.equal(workerIdle(status({ state: "retained", expiresAt: 2000 }), 1000), false);
  assert.equal(workerIdle(status({ state: "starting" }), 1000), false);
  assert.equal(workerIdle(status({}, { takeover: "human" }), 1000), false);
  assert.equal(workerIdle(status({}, { takeover: "stopping" }), 1000), false);
  assert.equal(workerIdle(status({}, { takeover: "uncertain" }), 1000), false);
  assert.equal(workerIdle(status({}, { pendingAuth: 1 }), 1000), false);
  assert.equal(workerIdle(status({}, { controlPending: true }), 1000), false);
  assert.equal(workerIdle(status({ state: "retained", expiresAt: 1000 }), 1000), true);
});

test("failed, incomplete and incompatible status never authorizes idle deletion", () => {
  const legacy = status();
  delete legacy.controlPending;
  assert.equal(workerIdleProtection(legacy, 1000), "unknown");
  assert.equal(
    workerIdleProtection(status({}, { controlPending: "false" }), 1000),
    "unknown",
  );
  for (const value of [
    undefined,
    null,
    {},
    status({}, { protocol: "browser-sandbox.worker/v3" }),
    status({}, { pendingAuth: undefined }),
    status({}, { takeover: undefined }),
    status({ connectedClients: -1 }),
    status({ connectedClients: undefined }),
    status({ state: "retained", expiresAt: undefined }),
    status({ state: "retained", expiresAt: NaN }),
    status({ state: "unrecognized" }),
  ])
    assert.equal(workerIdle(value, 1000), false);
});
