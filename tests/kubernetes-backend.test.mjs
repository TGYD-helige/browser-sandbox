import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import test from "node:test";
import { createKubernetesBackend } from "../dist/kubernetes-backend.js";
import { WorkerCleanupFailure } from "../dist/lifecycle-errors.js";

const executionId = "11111111-1111-4111-8111-111111111111";
const incarnation = "22222222-2222-4222-8222-222222222222";
const releaseImage = "registry.example.com:5000/amaster/browser-sandbox:v0.2.3";
const digestImage = `amaster/browser-sandbox@sha256:${"a".repeat(64)}`;
const shaImage = `amaster/browser-sandbox:sha-${"b".repeat(40)}`;

test("Kubernetes rejects missing and floating image references before calling its API", async () => {
  for (const image of [
    undefined,
    "browser-sandbox",
    "browser-sandbox:latest",
    "browser-sandbox:sha-abc",
    "browser-sandbox:v0.2.3-rc.1",
  ]) {
    await assert.rejects(
      createKubernetesBackend({
        apiServer: "http://127.0.0.1:0",
        namespace: "test",
        ownerName: "trial-browser-workers",
        installation: "trial",
        image,
        template: { securityContext: { seccompProfile: { type: "Unconfined" } } },
      }),
      { message: "browser_kubernetes_configuration_invalid" },
    );
  }
});

test("Kubernetes creates an owned single-execution Pod and fences deletion by UID", async (t) => {
  let pod;
  let deleted;
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks)) : undefined;
    response.setHeader("content-type", "application/json");
    if (request.url.endsWith("/configmaps/trial-browser-workers")) {
      response.end(
        JSON.stringify({
          metadata: {
            uid: "release-uid",
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "trial",
            },
          },
        }),
      );
    } else if (request.method === "POST") {
      pod = { ...body, metadata: { ...body.metadata, uid: "pod-uid" } };
      response.end(JSON.stringify(pod));
    } else if (request.method === "DELETE") {
      deleted = body;
      response.end("{}");
    } else if (deleted) {
      response.writeHead(404).end("{}");
    } else {
      response.end(
        JSON.stringify({
          ...pod,
          status: {
            phase: "Running",
            podIP: "10.42.1.4",
            conditions: [{ type: "Ready", status: "True" }],
          },
        }),
      );
    }
  });
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const backend = await createKubernetesBackend({
    apiServer: `http://127.0.0.1:${server.address().port}`,
    namespace: "test",
    ownerName: "trial-browser-workers",
    installation: "trial",
    image: releaseImage,
    environment: {
      TIMEOUT: "10000",
      BROWSER_ENGINE: "chromium",
      PRIVATE_SECRET: "never-project",
    },
    maxExecutionMs: 20000,
    template: {
      securityContext: {
        seccompProfile: { type: "Localhost", localhostProfile: "browser-sandbox.json" },
      },
    },
  });
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  assert.equal(worker.origin, "http://10.42.1.4:8081");
  assert.equal(pod.spec.restartPolicy, "Never");
  assert.equal(pod.spec.automountServiceAccountToken, false);
  assert.equal(pod.spec.activeDeadlineSeconds, 380);
  assert.deepEqual(pod.metadata.ownerReferences, [
    {
      apiVersion: "v1",
      kind: "ConfigMap",
      name: "trial-browser-workers",
      uid: "release-uid",
      controller: true,
      blockOwnerDeletion: false,
    },
  ]);
  const env = Object.fromEntries(
    pod.spec.containers[0].env.map((item) => [item.name, item.value]),
  );
  assert.equal(env.PRIVATE_SECRET, undefined);
  assert.equal(env.TIMEOUT, "10000");
  assert.equal(env.BROWSER_ENGINE, "chromium");
  assert.equal(env.BROWSER_EXECUTION_ID, executionId);
  assert.equal(env.CONCURRENT, "1");
  assert.equal(pod.spec.containers[0].image, releaseImage);
  await backend.remove(worker, AbortSignal.timeout(5000));
  assert.deepEqual(deleted.preconditions, { uid: "pod-uid" });
});

async function fixture(
  t,
  {
    pending = false,
    deleteRace = false,
    createStatus,
    waitingReason,
    ownership,
    image = digestImage,
    seccompProfile = { type: "Localhost", localhostProfile: "browser-sandbox.json" },
  } = {},
) {
  const state = {
    pod: undefined,
    deleted: false,
    replacement: false,
    observed: undefined,
    podReads: 0,
    leaseLists: 0,
    extraPods: [],
    listOwner: "release-uid",
    listFailure: false,
    statusOverride: undefined,
    quota: false,
  };
  const server = createServer(async (request, response) => {
    const chunks = [];
    for await (const chunk of request) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks)) : undefined;
    response.setHeader("content-type", "application/json");
    if (request.url.includes("/configmaps/")) {
      response.end(
        JSON.stringify({
          metadata: {
            uid: "release-uid",
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "trial",
            },
          },
        }),
      );
    } else if (request.url.includes("/leases?")) {
      state.leaseLists++;
      response.end(
        JSON.stringify({
          items: [
            {
              metadata: {
                name: "execution-lease",
                uid: "execution-uid",
                labels: {
                  "browser-sandbox.io/execution": executionId,
                  "browser-sandbox.io/state": "execution",
                  "browser-sandbox.io/installation": "trial",
                },
                ownerReferences: [
                  {
                    apiVersion: "v1",
                    kind: "ConfigMap",
                    name: "trial-browser-workers",
                    uid: "release-uid",
                    controller: true,
                  },
                ],
              },
            },
          ],
        }),
      );
    } else if (request.url.includes("/leases/")) {
      response.writeHead(500).end("{}");
    } else if (request.url.includes("/pods?")) {
      if (state.listFailure)
        response
          .writeHead(typeof state.listFailure === "number" ? state.listFailure : 503)
          .end("{}");
      else
        response.end(
          JSON.stringify({
            metadata: {},
            items: [
              {
                ...state.pod,
                metadata: {
                  ...state.pod.metadata,
                  ownerReferences: state.pod.metadata.ownerReferences.map((owner) => ({
                    ...owner,
                    uid: state.listOwner,
                  })),
                },
                spec: state.specOverride
                  ? { ...state.pod.spec, ...state.specOverride }
                  : state.pod.spec,
                status: state.statusOverride ?? {
                  phase: "Running",
                  podIP: "10.42.1.4",
                },
              },
              ...state.extraPods,
            ],
          }),
        );
    } else if (request.method === "POST") {
      await state.beforeCreate?.();
      if (createStatus || state.quota) {
        response.writeHead(createStatus ?? 403).end(
          JSON.stringify({
            message: state.quota
              ? "exceeded quota: test"
              : "private admission diagnostic",
          }),
        );
        return;
      }
      state.pod = {
        ...body,
        metadata: { ...body.metadata, uid: "original", resourceVersion: "1" },
      };
      response.end(JSON.stringify(state.pod));
    } else if (request.method === "PATCH") {
      await state.beforePatch?.();
      if (body.metadata.resourceVersion !== state.pod.metadata.resourceVersion) {
        response.writeHead(409).end("{}");
        return;
      }
      state.pod.metadata.annotations = {
        ...state.pod.metadata.annotations,
        ...body.metadata.annotations,
      };
      if (body.metadata.ownerReferences)
        state.pod.metadata.ownerReferences = body.metadata.ownerReferences;
      state.pod.metadata.resourceVersion = String(
        Number(state.pod.metadata.resourceVersion) + 1,
      );
      response.end(JSON.stringify(state.pod));
    } else if (request.method === "DELETE") {
      if (
        ownership &&
        body.preconditions.resourceVersion !== state.pod.metadata.resourceVersion
      ) {
        response.writeHead(409).end("{}");
        return;
      }
      state.deleted = true;
      if (deleteRace) response.writeHead(404);
      response.end("{}");
    } else if (state.deleted || !state.pod) {
      state.podReads++;
      response.writeHead(404).end("{}");
    } else {
      state.podReads++;
      await state.beforePodRead?.();
      response.end(
        JSON.stringify({
          ...state.pod,
          metadata: {
            ...state.pod.metadata,
            uid: state.replacement ? "replacement" : "original",
          },
          status:
            state.statusOverride ??
            (pending || waitingReason
              ? {
                  phase: "Pending",
                  containerStatuses: waitingReason
                    ? [{ state: { waiting: { reason: waitingReason } } }]
                    : [],
                }
              : {
                  phase: "Running",
                  podIP: "10.42.1.4",
                  conditions: [{ type: "Ready", status: "True" }],
                }),
        }),
      );
      state.observed?.();
    }
  });
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const backend = await createKubernetesBackend({
    ownership,
    apiServer: `http://127.0.0.1:${server.address().port}`,
    namespace: "test",
    installation: "trial",
    ownerName: "trial-browser-workers",
    image,
    template: {
      terminationGracePeriodSeconds: 1,
      securityContext: { seccompProfile },
    },
  });
  return { backend, state };
}

test("Kubernetes preserves digest and commit SHA references on worker Pods", async (t) => {
  for (const image of [digestImage, shaImage]) {
    const { backend, state } = await fixture(t, { image });
    const worker = await backend.create(
      { executionId, incarnation },
      AbortSignal.timeout(5000),
    );
    t.after(() => worker.runtime.close());
    assert.equal(state.pod.spec.containers[0].image, image);
    await backend.remove(worker, AbortSignal.timeout(5000));
  }
});

test("Unconfined skips the worker profile and preserves Pod protections", async (t) => {
  const { backend, state } = await fixture(t, {
    seccompProfile: { type: "Unconfined", localhostProfile: "browser-sandbox.json" },
  });
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  const { command, args, securityContext } = state.pod.spec.containers[0];
  assert.equal(command, undefined);
  assert.deepEqual(args, ["worker"]);
  assert.deepEqual(securityContext.seccompProfile, { type: "Unconfined" });
  assert.equal(securityContext.privileged, false);
  assert.equal(securityContext.allowPrivilegeEscalation, false);
  assert.equal(state.pod.spec.automountServiceAccountToken, false);
  await backend.remove(worker, AbortSignal.timeout(5000));
});

test("stale Kubernetes cleanup cannot delete a replacement Pod", async (t) => {
  const { backend, state } = await fixture(t);
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  state.replacement = true;
  await assert.rejects(
    backend.remove(worker, AbortSignal.timeout(5000)),
    /browser_worker_ownership_mismatch/,
  );
  assert.equal(state.deleted, false);
});

test("cancelling Pending creation deletes its exact partial Pod before returning", async (t) => {
  const { backend, state } = await fixture(t, { pending: true });
  const controller = new AbortController();
  state.observed = () => controller.abort();
  await assert.rejects(
    backend.create({ executionId, incarnation }, controller.signal),
    /browser_worker_creation_cancelled/,
  );
  assert.equal(state.deleted, true);
});

test("cleanup is idempotent when eviction removes the Pod immediately before DELETE", async (t) => {
  const { backend } = await fixture(t, { deleteRace: true });
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  await backend.remove(worker, AbortSignal.timeout(5000));
});

for (const status of [400, 401, 403, 404, 409, 422, 429]) {
  test(`rejected Pod creation (${status}) reports the API failure without cleanup`, async (t) => {
    const { backend, state } = await fixture(t, { createStatus: status });
    await assert.rejects(
      backend.create({ executionId, incarnation }, AbortSignal.timeout(5000)),
      (error) => {
        assert.equal(error.message, "browser_kubernetes_operation_failed");
        assert.equal(error.status, status);
        return true;
      },
    );
    assert.equal(state.podReads, 0);
    assert.equal(state.deleted, false);
  });
}

test("an ambiguous Pod create failure retains the unconfirmed-cleanup contract", async (t) => {
  const { backend } = await fixture(t, { createStatus: 500 });
  await assert.rejects(
    backend.create({ executionId, incarnation }, AbortSignal.timeout(5000)),
    (error) => {
      assert(error instanceof WorkerCleanupFailure);
      assert.equal(error.errors[0].message, "browser_kubernetes_operation_failed");
      return true;
    },
  );
});

test("matching labels and Pod UID cannot authorize deletion under a foreign owner UID", async (t) => {
  const { backend, state } = await fixture(t);
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  state.pod.metadata.ownerReferences[0].uid = "foreign-owner";
  await assert.rejects(
    backend.remove(worker, AbortSignal.timeout(5000)),
    /browser_worker_ownership_mismatch/,
  );
  assert.equal(state.deleted, false);
});

for (const reason of ["CreateContainerError", "RunContainerError"]) {
  test(`Kubernetes fails creation promptly for ${reason}`, async (t) => {
    const { backend, state } = await fixture(t, { waitingReason: reason });
    await assert.rejects(
      backend.create({ executionId, incarnation }, AbortSignal.timeout(1000)),
      { message: "browser_worker_configuration_invalid" },
    );
    assert.equal(state.deleted, true);
  });
}

test("Kubernetes discovery retains Profile ownership from labels and annotations without connecting", async (t) => {
  let profileId = "account/a",
    podIP = "10.42.1.4";
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url.includes("/configmaps/")) {
      res.end(
        JSON.stringify({
          metadata: {
            uid: "owner",
            labels: {
              "app.kubernetes.io/name": "browser-sandbox",
              "app.kubernetes.io/instance": "trial",
            },
          },
        }),
      );
      return;
    }
    const query = new URL(req.url, "http://kubernetes").searchParams;
    assert.equal(query.get("limit"), "100");
    assert(
      query.get("labelSelector").includes("browser-sandbox.io/installation=trial"),
    );
    res.end(
      JSON.stringify({
        metadata: {},
        items: [
          {
            metadata: {
              name: "owned-worker",
              uid: "pod-uid",
              annotations: { "browser-sandbox.io/profile-id": profileId },
              labels: {
                "app.kubernetes.io/name": "browser-sandbox",
                "app.kubernetes.io/instance": "trial",
                "app.kubernetes.io/component": "worker",
                "browser-sandbox.io/installation": "trial",
                "browser-sandbox.io/execution": executionId,
                "browser-sandbox.io/incarnation": incarnation,
                "browser-sandbox.io/profile":
                  "6362e5401d83837484f78ac48a86da27a2bdddee9fb4cc5144f576c910cd33f",
              },
              ownerReferences: [
                {
                  apiVersion: "v1",
                  kind: "ConfigMap",
                  name: "trial-browser-workers",
                  controller: true,
                  uid: "owner",
                },
              ],
            },
            status: { podIP, phase: podIP ? "Running" : "Pending" },
          },
        ],
      }),
    );
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const backend = await createKubernetesBackend({
    apiServer: `http://127.0.0.1:${server.address().port}`,
    namespace: "test",
    ownerName: "trial-browser-workers",
    installation: "trial",
    image: `amaster/browser-sandbox@sha256:${"a".repeat(64)}`,
    template: {
      securityContext: {
        seccompProfile: { type: "Localhost", localhostProfile: "browser-sandbox.json" },
      },
    },
  });
  const [worker] = await backend.list(AbortSignal.timeout(5000));
  assert.equal(worker.profileId, "account/a");
  assert.equal(worker.id, "owned-worker/pod-uid");
  podIP = undefined;
  const [pending] = await backend.list(AbortSignal.timeout(5000));
  assert.equal(pending.profileId, "account/a");
  assert.throws(() => pending.connect(), /browser_worker_not_ready/);
  profileId = undefined;
  await assert.rejects(
    backend.list(AbortSignal.timeout(5000)),
    /browser_worker_discovery_failed/,
  );
});
test("Kubernetes discovery recovers exact UID and rejects foreign release ownership or failed reads", async (t) => {
  const { backend, state } = await fixture(t);
  const original = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => original.runtime.close());
  const workers = await backend.list(AbortSignal.timeout(5000));
  t.after(() => {
    for (const worker of workers) worker.closeChannel();
  });
  assert.equal(workers[0].runtime, undefined);
  assert.equal(workers[0].connect(), workers[0].connect());
  assert.equal(workers[0].id, original.id);
  assert.equal(workers[0].incarnation, incarnation);
  state.listOwner = "foreign-release";
  await assert.rejects(
    backend.list(AbortSignal.timeout(5000)),
    /browser_worker_ownership_mismatch/,
  );
  state.listFailure = true;
  await assert.rejects(
    backend.list(AbortSignal.timeout(5000)),
    /browser_kubernetes_operation_failed/,
  );
  assert.equal(state.deleted, false);
});

test("Kubernetes discovery only confirms exit for a terminal non-restarting worker Pod", async (t) => {
  const { backend, state } = await fixture(t);
  const signal = AbortSignal.timeout(5000);
  const original = await backend.create({ executionId, incarnation }, signal);
  t.after(() => original.runtime.close());
  const terminated = { name: "worker", state: { terminated: { exitCode: 1 } } };
  for (const status of [
    { phase: "Running", containerStatuses: [terminated] },
    { phase: "Failed", containerStatuses: [{ ...terminated, state: {} }] },
  ]) {
    state.statusOverride = status;
    const [worker] = await backend.list(signal);
    assert.equal(worker.stopped, undefined);
  }
  state.statusOverride = {
    phase: "Failed",
    reason: "DeadlineExceeded",
    containerStatuses: [terminated],
  };
  state.specOverride = { restartPolicy: "OnFailure" };
  assert.equal((await backend.list(signal))[0].stopped, undefined);
  state.specOverride = undefined;
  for (const status of [
    { phase: "Failed", reason: "DeadlineExceeded", containerStatuses: [terminated] },
    {
      phase: "Succeeded",
      containerStatuses: [{ name: "worker", state: { terminated: { exitCode: 0 } } }],
    },
  ]) {
    state.statusOverride = status;
    const [worker] = await backend.list(signal);
    assert.equal(worker.id, original.id);
    assert.equal(worker.stopped, true);
    assert.throws(() => worker.connect(), /browser_worker_unavailable/);
  }
  state.listFailure = 410;
  await assert.rejects(
    backend.list(signal),
    (error) =>
      error.message === "browser_worker_discovery_failed" && error.retryable === true,
  );
  state.listFailure = false;
});

test("unschedulable and image-pull failures return explicit errors after owned cleanup", async (t) => {
  for (const [status, code] of [
    [
      {
        phase: "Pending",
        conditions: [
          { type: "PodScheduled", status: "False", reason: "Unschedulable" },
        ],
      },
      /browser_worker_unschedulable/,
    ],
    [
      {
        phase: "Pending",
        containerStatuses: [{ state: { waiting: { reason: "ImagePullBackOff" } } }],
      },
      /browser_worker_image_unavailable/,
    ],
  ]) {
    const { backend, state } = await fixture(t, { pending: true });
    state.statusOverride = status;
    await assert.rejects(
      backend.create({ executionId, incarnation }, AbortSignal.timeout(5000)),
      code,
    );
    assert.equal(state.deleted, true);
  }
});
test("Kubernetes quota rejection reports the cause without allocating a Pod", async (t) => {
  const { backend, state } = await fixture(t);
  state.quota = true;
  await assert.rejects(
    backend.create({ executionId, incarnation }, AbortSignal.timeout(5000)),
    /browser_worker_quota_exceeded/,
  );
  assert.equal(state.pod, undefined);
  assert.equal(state.deleted, false);
});

test("Kubernetes epoch fencing prevents stale deletion and permits confirmed stopped cleanup", async (t) => {
  let epoch = 1;
  const ownership = {
    assertOwned: async () => ({ epoch, uid: "execution-uid", name: "execution-lease" }),
  };
  const { backend, state } = await fixture(t, { ownership });
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "1");
  state.pod.metadata.annotations["browser-sandbox.io/epoch"] = "2";
  await assert.rejects(
    backend.remove(worker, AbortSignal.timeout(5000)),
    /browser_controller_fenced/,
  );
  assert.equal(state.deleted, false);
  epoch = 2;
  await backend.fence(worker, epoch, AbortSignal.timeout(5000), true);
  assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "2");
  assert.equal(state.pod.metadata.ownerReferences[0].uid, "execution-uid");
  epoch = 1;
  await assert.rejects(
    backend.remove(worker, AbortSignal.timeout(5000)),
    /browser_controller_fenced/,
  );
  assert.equal(state.deleted, false);
  epoch = 2;
  await backend.remove(worker, AbortSignal.timeout(5000));
  assert.equal(state.deleted, true);
});

for (const changed of ["status", "Pod UID", "Lease UID"])
  test(`fencing a live Pod across a patch conflict revalidates ${changed}`, async (t) => {
    let epoch = 1;
    let uid = "execution-uid";
    const ownership = {
      assertOwned: async () => ({ epoch, uid, name: "execution-lease" }),
    };
    const { backend, state } = await fixture(t, { ownership });
    const signal = AbortSignal.timeout(5000);
    const worker = await backend.create({ executionId, incarnation }, signal);
    t.after(() => worker.runtime.close());
    let statusChecks = 0;
    worker.runtime.request = async ({ op }) => {
      assert.equal(op, "worker_status");
      statusChecks++;
    };
    epoch = 2;
    state.beforePatch = () => {
      state.beforePatch = undefined;
      state.pod.metadata.resourceVersion = "2";
      if (changed === "Pod UID") state.replacement = true;
      if (changed === "Lease UID") uid = "other-execution-uid";
    };
    if (changed === "status") {
      await backend.fence(worker, epoch, signal);
      assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "2");
      assert.equal(worker.epoch, 2);
      assert.equal(statusChecks, 1);
    } else {
      await assert.rejects(
        backend.fence(worker, epoch, signal),
        changed === "Pod UID"
          ? /browser_worker_ownership_mismatch/
          : /browser_controller_fenced/,
      );
      assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "1");
      assert.equal(statusChecks, 0);
    }
  });

test("a Pod POST paused across takeover cannot publish a stale worker", async (t) => {
  let epoch = 1;
  const ownership = {
    assertOwned: async () => {
      if (epoch !== 1) throw Error("browser_controller_fenced");
      return { epoch, uid: "execution-uid", name: "execution-lease" };
    },
  };
  const { backend, state } = await fixture(t, { ownership });
  const entered = Promise.withResolvers(),
    resume = Promise.withResolvers();
  state.beforeCreate = async () => {
    entered.resolve();
    await resume.promise;
  };
  const creating = backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  creating.catch(() => {});
  await entered.promise;
  epoch = 2;
  resume.resolve();
  try {
    await assert.rejects(creating, /browser_controller_fenced/);
  } finally {
    const worker = await creating.catch(() => undefined);
    worker?.runtime.close();
  }
  assert.equal(
    state.deleted,
    false,
    "stale owner cannot delete across the handoff either",
  );
  assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "1");
});

for (const invalidEpoch of ["malformed", -1, 1.5])
  test(`Kubernetes refuses deletion with invalid Pod epoch ${invalidEpoch}`, async (t) => {
    const ownership = {
      assertOwned: async () => ({
        epoch: 1,
        uid: "execution-uid",
        name: "execution-lease",
      }),
    };
    const { backend, state } = await fixture(t, { ownership });
    const worker = await backend.create(
      { executionId, incarnation },
      AbortSignal.timeout(5000),
    );
    t.after(() => worker.runtime.close());
    state.pod.metadata.annotations["browser-sandbox.io/epoch"] = invalidEpoch;
    await assert.rejects(
      backend.remove(worker, AbortSignal.timeout(5000)),
      /browser_controller_fenced/,
    );
    assert.equal(state.deleted, false);
  });

test("shared fencing adopts a compatible release-owned worker into its execution Lease", async (t) => {
  const ownership = {
    assertOwned: async () => ({
      epoch: 1,
      uid: "execution-uid",
      name: "execution-lease",
    }),
  };
  const { backend, state } = await fixture(t, { ownership });
  const worker = await backend.create(
    { executionId, incarnation },
    AbortSignal.timeout(5000),
  );
  t.after(() => worker.runtime.close());
  state.pod.metadata.ownerReferences = [
    {
      apiVersion: "v1",
      kind: "ConfigMap",
      name: "trial-browser-workers",
      uid: "release-uid",
      controller: true,
      blockOwnerDeletion: false,
    },
  ];
  delete state.pod.metadata.annotations["browser-sandbox.io/epoch"];
  const [discovered] = await backend.list(AbortSignal.timeout(5000));
  t.after(() => discovered.closeChannel());
  await backend.fence(discovered, 1, AbortSignal.timeout(5000), true);
  assert.deepEqual(state.pod.metadata.ownerReferences, [
    {
      apiVersion: "coordination.k8s.io/v1",
      kind: "Lease",
      name: "execution-lease",
      uid: "execution-uid",
      controller: true,
      blockOwnerDeletion: false,
    },
  ]);
  assert.equal(state.pod.metadata.annotations["browser-sandbox.io/epoch"], "1");
});

test("shared discovery lists execution Leases once for multiple Pods", async (t) => {
  const ownership = {
    assertOwned: async () => ({
      epoch: 1,
      uid: "execution-uid",
      name: "execution-lease",
    }),
  };
  const { backend, state } = await fixture(t, { ownership });
  const signal = AbortSignal.timeout(5000);
  const worker = await backend.create({ executionId, incarnation }, signal);
  t.after(() => worker.runtime.close());
  state.listOwner = "execution-uid";
  const old = structuredClone(state.pod);
  old.metadata.name = "old-worker";
  old.metadata.uid = "old-pod";
  old.metadata.ownerReferences[0].uid = "deleted-lease-uid";
  const current = structuredClone(state.pod);
  current.metadata.name = "second-worker";
  current.metadata.uid = "second-pod";
  state.extraPods.push(old, current);
  assert.deepEqual(
    (await backend.list(signal)).map((pod) => pod.id),
    [worker.id, "second-worker/second-pod"],
  );
  assert.equal(state.leaseLists, 1);
  assert.equal((await backend.list(signal, executionId)).length, 2);
  assert.equal(
    state.leaseLists,
    1,
    "Targeted discovery uses the exact authoritative Lease",
  );
  current.metadata.ownerReferences[0].name = "another-execution-lease";
  await assert.rejects(
    backend.list(signal, executionId),
    /browser_worker_ownership_mismatch/,
  );
  await backend.fence(worker, 1, signal, true);
  await backend.remove(worker, signal);
  assert.equal(state.leaseLists, 1);
});

test("a fenced controller cannot successfully fence a missing Pod", async (t) => {
  const { backend, state } = await fixture(t, {
    ownership: {
      assertOwned: async () => {
        throw Error("browser_controller_fenced");
      },
    },
  });
  await assert.rejects(
    backend.fence(
      { id: "missing/old-pod-uid", executionId, incarnation },
      1,
      AbortSignal.timeout(5000),
    ),
    /browser_controller_fenced/,
  );
  assert.equal(state.podReads, 0);
});

test("fencing rechecks ownership after a delayed Pod read", async (t) => {
  let moved = false;
  const { backend, state } = await fixture(t, {
    ownership: {
      async assertOwned() {
        if (moved) throw Error("browser_controller_fenced");
        return { epoch: 1, uid: "execution-uid", name: "execution-lease" };
      },
    },
  });
  const signal = AbortSignal.timeout(5000);
  const worker = await backend.create({ executionId, incarnation }, signal);
  t.after(() => worker.runtime.close());
  state.beforePodRead = () => {
    moved = true;
  };
  await assert.rejects(
    backend.fence(worker, 1, signal, true),
    /browser_controller_fenced/,
  );
});
