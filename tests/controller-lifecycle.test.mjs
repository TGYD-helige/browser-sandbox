import assert from "node:assert/strict";
import test from "node:test";
import { confirmStop, transition } from "../dist/controller-lifecycle.js";
import { createProfileLeases } from "../dist/profile-leases.js";

test("confirmed stops retain the original outcome and cannot resume activity", () => {
  const binding = {
    phase: "registered",
    incarnation: "current",
    profileId: "account",
    endpoint: {},
    confirmedCommit: { incarnation: "previous", result: { used: true } },
  };
  assert.throws(() => transition(binding, "active"), /start_unconfirmed/);
  assert.throws(() => transition(binding, "cleanup-pending"), /stop_unconfirmed/);
  assert.throws(
    () => confirmStop(binding, { kind: "temporary-removed" }),
    /stop_unconfirmed/,
  );
  assert.throws(
    () => confirmStop(binding, { kind: "reply", result: { status: "absent" } }),
    /finalization_lost/,
  );
  assert.equal(binding.finalResult, undefined);
  confirmStop(binding, { kind: "exited" });
  assert.deepEqual(binding.finalResult, { stopped: true, used: true, graceful: false });
  assert.equal(binding.phase, "cleanup-pending");
  confirmStop(binding, { kind: "reply", result: { stopped: true, graceful: true } });
  assert.equal(binding.finalResult.graceful, false);
  assert.throws(() => transition(binding, "starting"), /already_confirmed/);
});

test("late discovery cleanup cannot release a newer recovered lease", async () => {
  const old = {
    profileId: "account",
    executionId: "first",
    incarnation: "old",
    recovered: true,
    phase: "active",
  };
  const current = { ...old, executionId: "second", incarnation: "new" };
  const bindings = new Map([
    [old.executionId, old],
    [current.executionId, current],
  ]);
  const leases = createProfileLeases(bindings);
  leases.reserve(old);
  await leases.reconcile([{ ...old }], new Set(), old.profileId, assert.fail);
  assert.equal(leases.owns(old), true);
  leases.reserve(old);
  await leases.reconcile([], new Set(), old.profileId, async (binding) => {
    assert.equal(binding, old);
    leases.finish(old);
    leases.reserve(current);
  });
  leases.finish(old);
  assert.equal(leases.owns(current), true);
  assert.throws(() => leases.reserve(old), /lease_recovery_failed/);
});
