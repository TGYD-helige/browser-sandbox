import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { archiveFixture } from "../.github/scripts/benchmark-storage.mjs";
import { createController } from "../dist/controller.js";
import { createControllerRuntime } from "../dist/network-control.js";
import { createProfileStore } from "../dist/profile-store.js";
import { createProfileArchive } from "../dist/profiles.js";

for (const [mode, failure] of ["host", "volume"].flatMap((mode) =>
  [
    "removal",
    "response",
    "unconfirmed response",
    "restart response",
    "restart without witness",
    "idle restart response",
  ].map((failure) => [mode, failure]),
))
  test(`controller ${mode} storage preserves native Profile state after ${failure} failure`, {
    timeout: 10000,
  }, async (t) => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "controller-storage-"));
    t.after(() => fs.rm(root, { recursive: true, force: true }));
    const host = await archiveFixture(root);
    t.after(() => host.close());
    let store;
    const privateServer = createServer((req, res) => store.handle(req, res));
    privateServer.listen(0, "127.0.0.1");
    await once(privateServer, "listening");
    store = await createProfileStore({
      root: path.join(root, "store"),
      baseUrl: `http://127.0.0.1:${privateServer.address().port}`,
    });
    t.after(async () => {
      await store.close();
      privateServer.closeAllConnections();
      await new Promise((resolve) => privateServer.close(resolve));
    });
    const archive = createProfileArchive({
      browserVersion: async () => "Google Chrome 146.0.7680.177",
    });
    const idleRestart = failure === "idle restart response";
    const restart = failure.includes("restart");
    if (idleRestart) t.mock.timers.enable({ apis: ["Date"], now: 1000 });
    const committed = Promise.withResolvers(),
      release = Promise.withResolvers();
    t.after(() => release.resolve());
    const workers = new Map();
    let removed = 0,
      finalizations = 0,
      commits = 0,
      finalizeRequests = 0,
      skipCommit = false,
      failRemoval = false,
      dropResponse = false,
      holdResponse = restart,
      idleLoss = false;
    const backend = {
      async list() {
        return [...workers.values()];
      },
      async create(placement) {
        const journalDir = path.join(root, placement.incarnation);
        await fs.mkdir(journalDir);
        const entry = {
          ...placement,
          journalDir,
          profileDir: path.join(journalDir, "profile"),
          uid: process.getuid(),
          gid: process.getgid(),
        };
        let adapter;
        let closed = false;
        let restored = false;
        let finalized = false;
        const server = createServer(async (req, res) => {
          if (!restored) {
            await archive.restore(
              entry,
              await adapter.load(AbortSignal.timeout(5000)),
              AbortSignal.timeout(5000),
            );
            restored = true;
          }
          if (req.method === "PUT")
            await fs.writeFile(
              path.join(entry.profileDir, "state"),
              "confirmed native data",
            );
          res.end(
            await fs
              .readFile(path.join(entry.profileDir, "state"), "utf8")
              .catch((error) => {
                if (error.code === "ENOENT") return "absent";
                throw error;
              }),
          );
        });
        server.listen(0, "127.0.0.1");
        await once(server, "listening");
        const origin = `http://127.0.0.1:${server.address().port}`;
        const worker = {
          ...placement,
          id: placement.incarnation,
          origin,
          server,
          entry,
          reconnect() {
            closed = false;
          },
          runtime: {
            async attachStorage(registration, storage) {
              assert.equal(registration.profileId, placement.profileId);
              adapter = storage;
              return { close() {} };
            },
            close() {
              closed = true;
            },
            async request(request) {
              if (closed) throw Error("browser_control_disconnected");
              if (request.op === "register") {
                return {
                  cdpUrl:
                    origin.replace("http:", "ws:") + "/execution/" + "a".repeat(64),
                  viewerToken: "b".repeat(64),
                };
              }
              if (request.op === "worker_status") {
                if (finalized) throw Error("browser_execution_revoked");
                const state = idleLoss ? "lost" : "retained";
                return {
                  protocol: "browser-sandbox.worker/v2",
                  session: {
                    state,
                    generation: "original",
                    connectedClients: 0,
                    unexpectedExit: false,
                    expiresAt: idleLoss ? undefined : Date.now() + 10000,
                  },
                  takeover: "automation",
                  pendingAuth: 0,
                };
              }
              if (request.op === "session")
                return {
                  state: idleLoss ? "lost" : "retained",
                  generation: "original",
                  connectedClients: 0,
                  unexpectedExit: false,
                };
              assert.equal(request.op, "finalize");
              if (request.ifIdle) assert.equal(idleRestart, true);
              finalizeRequests++;
              if (finalized) return { status: "absent" };
              finalizations++;
              const result = await archive.save(
                entry,
                await adapter.save(AbortSignal.timeout(5000)),
                AbortSignal.timeout(5000),
              );
              if (idleRestart) {
                result.used = true;
                result.graceful = true;
              }
              if (!skipCommit) {
                assert.equal(
                  (await adapter.commit(result, AbortSignal.timeout(5000)))
                    .confirmedSha,
                  result.archive.sha256,
                );
                commits++;
              }
              finalized = true;
              if (holdResponse) {
                holdResponse = false;
                committed.resolve();
                await release.promise;
                throw Error("browser_control_disconnected");
              }
              if (dropResponse) {
                dropResponse = false;
                throw Error("browser_control_disconnected");
              }
              return { ...result, stopped: true };
            },
          },
        };
        workers.set(worker.id, worker);
        return worker;
      },
      async remove(worker) {
        if (failRemoval) {
          failRemoval = false;
          throw Error("browser_synthetic_worker_removal_failed");
        }
        removed++;
        worker.server.closeAllConnections();
        await new Promise((resolve) => worker.server.close(resolve));
        await fs.rm(worker.entry.journalDir, { recursive: true });
        workers.delete(worker.id);
      },
    };
    const controllerOptions = {
      port: 0,
      backend,
      profileStore: store,
      ...(idleRestart ? { idleRegistrationMs: 100 } : {}),
      ...(restart
        ? {
            stateDirectory: path.join(root, "controller"),
            installationId: "test",
            reconciliationMs: 60000,
          }
        : {}),
    };
    let controller = await createController(controllerOptions);
    t.after(async () => {
      try {
        await controller.stop({
          preserveWorkers: restart || failure.endsWith("unconfirmed response"),
        });
      } finally {
        for (const worker of workers.values()) {
          worker.server.closeAllConnections();
          await new Promise((resolve) => worker.server.close(resolve));
        }
      }
    });
    let runtime = createControllerRuntime(controller.controlOrigin);
    t.after(() => runtime.close());
    let latest, key;
    let failCommit = false;
    const hostAdapter = {
      async load() {
        return { seed: latest ? { ...latest, key, url: host.url } : null };
      },
      async save() {
        key = randomBytes(32).toString("hex");
        return { target: { key, objectKey: "archive", url: host.url } };
      },
      async commit(result) {
        if (failCommit) throw Error("browser_control_disconnected");
        assert.equal(result.previousSha256, latest?.sha256 ?? null);
        latest = result.archive;
        return { confirmedSha: latest.sha256 };
      },
    };
    async function open() {
      const request = { executionId: randomUUID(), profileId: "account" };
      if (mode === "host") await runtime.attachStorage(request, hostAdapter);
      const endpoint = await runtime.request({
        op: "register",
        ...request,
        storage: mode === "host" ? true : undefined,
      });
      return {
        ...request,
        url: endpoint.wsEndpoint.replace("ws:", "http:") + "/files/state",
      };
    }
    const first = await open();
    assert.equal(workers.size, 0, "registration must not request archive data");
    assert.equal(
      await (await fetch(first.url, { method: "PUT" })).text(),
      "confirmed native data",
    );
    if (mode === "host" && !restart) {
      failCommit = true;
      await assert.rejects(
        runtime.request({ op: "finalize", executionId: first.executionId }),
        /browser_control_disconnected/,
      );
      assert.equal(
        removed,
        0,
        "failed confirmation must preserve worker data and ownership",
      );
      await assert.rejects(open(), /browser_profile_busy/);
      failCommit = false;
    }
    if (restart) {
      let finishing, rejected;
      if (idleRestart) {
        await runtime.request({
          op: "session",
          executionId: first.executionId,
          action: "status",
        });
        idleLoss = true;
        t.mock.timers.tick(100);
        finishing = controller.reconcile();
      } else {
        finishing = controller.command({
          op: "finalize",
          executionId: first.executionId,
        });
        rejected = assert.rejects(finishing, /browser_control_disconnected/);
      }
      await committed.promise;
      const record = JSON.parse(
        await fs.readFile(
          path.join(root, "controller", `${first.executionId}.json`),
          "utf8",
        ),
      );
      assert.equal(
        record.data.confirmedCommit.incarnation,
        [...workers.values()][0].incarnation,
      );
      assert.deepEqual(
        Object.keys(record.data.confirmedCommit.result).sort(),
        idleRestart ? ["archive", "graceful", "used"] : ["archive", "used"],
      );
      assert.deepEqual(Object.keys(record.data.confirmedCommit.result.archive).sort(), [
        "byteSize",
        "sha256",
      ]);
      assert.equal(record.data.confirmedCommit.result.used, true);
      if (idleRestart) {
        assert.equal(record.data.phase, "active");
        assert.equal(
          record.data.idleRetirement,
          undefined,
          "an active commit record does not carry the cleanup marker",
        );
      }
      const stopping = controller.stop({ preserveWorkers: true });
      runtime.close();
      release.resolve();
      await (idleRestart ? finishing : rejected);
      await stopping;
      if (idleRestart) {
        // Restore the exact commit-time record to simulate a crash before the response.
        await fs.writeFile(
          path.join(root, "controller", `${first.executionId}.json`),
          JSON.stringify(record),
        );
      }
      if (failure === "restart without witness") {
        // Older journal v1 records contain no durable commit witness.
        delete record.data.confirmedCommit;
        await fs.writeFile(
          path.join(root, "controller", `${first.executionId}.json`),
          JSON.stringify(record),
        );
      }
      for (const worker of workers.values()) worker.reconnect();
      if (idleRestart) controllerOptions.port = Number(new URL(controller.origin).port);
      controller = await createController(controllerOptions);
      runtime = createControllerRuntime(controller.controlOrigin);
      if (mode === "host")
        await runtime.attachStorage(
          { executionId: first.executionId, profileId: first.profileId },
          hostAdapter,
        );
      if (idleRestart) {
        const restored = controller.bindings.get(first.executionId);
        assert.equal(restored.phase, "cleanup-pending");
        assert.equal(restored.stopConfirmed, true);
        assert.equal(restored.idleRetirement, true);
        assert.equal(restored.finalResult.stopped, true);
        assert.equal(restored.finalResult.used, true);
        assert.equal(restored.finalResult.graceful, true);
        assert.deepEqual(
          restored.finalResult.archive,
          restored.confirmedCommit.result.archive,
        );
      }
    } else {
      failRemoval = failure === "removal";
      dropResponse = failure !== "removal";
      skipCommit = failure === "unconfirmed response";
      await assert.rejects(
        runtime.request({ op: "finalize", executionId: first.executionId }),
        failure === "removal"
          ? /browser_synthetic_worker_removal_failed/
          : /browser_control_disconnected/,
      );
    }
    const saves = finalizations,
      confirmations = commits;
    await assert.rejects(open(), /browser_profile_busy/);
    if (skipCommit || failure === "restart without witness") {
      const request = { op: "finalize", executionId: first.executionId };
      await assert.rejects(
        runtime.request(request),
        /browser_profile_finalization_lost/,
      );
      const requests = finalizeRequests;
      await assert.rejects(
        runtime.request(request),
        /browser_profile_finalization_lost/,
      );
      assert.equal(
        finalizeRequests,
        requests,
        "Terminal failure must not retry the worker",
      );
      assert.equal(removed, 0);
      assert.equal(commits, confirmations);
      await assert.rejects(open(), /browser_profile_busy/);
      assert.equal(
        await fs.readFile(
          path.join([...workers.values()][0].entry.profileDir, "state"),
          "utf8",
        ),
        "confirmed native data",
      );
      return;
    }
    if (idleRestart) {
      assert.equal(saves, 1);
      assert.equal(confirmations, 1);
      assert.equal(
        await (await fetch(first.url, { method: "PUT" })).text(),
        "confirmed native data",
        "the original endpoint completes idle cleanup and starts a replacement",
      );
      assert.equal(finalizations, saves, "the confirmed save is not repeated");
      assert.equal(commits, confirmations, "the confirmed commit is not repeated");
      assert.equal(removed, 1, "only the stopped worker is removed");
      assert.equal(workers.size, 1, "exactly one replacement remains");
      await assert.rejects(open(), /browser_profile_busy/);
      idleLoss = false;
      return;
    }
    const saved = await runtime.request({
      op: "finalize",
      executionId: first.executionId,
    });
    assert.equal(saved.stopped, true);
    assert.equal(saved.used, true);
    assert.match(saved.archive.sha256, /^[a-f0-9]{64}$/);
    assert.equal(
      finalizations,
      saves,
      "Cleanup retry must not repeat a confirmed save",
    );
    assert.equal(
      commits,
      confirmations,
      "Cleanup retry must not repeat a confirmed commit",
    );
    const next = await open();
    assert.equal(await (await fetch(next.url)).text(), "confirmed native data");
    await runtime.request({ op: "finalize", executionId: next.executionId });
    assert.equal(removed, 2);
  });
