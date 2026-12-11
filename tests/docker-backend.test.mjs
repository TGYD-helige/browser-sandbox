import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rename, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createDockerBackend } from "../dist/docker-backend.js";

test("Docker removal checks ownership and is idempotent after confirmed absence", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-control-"));
  const socketPath = join(root, "docker.sock");
  let absent = false;
  const calls = [];
  const server = createServer((req, res) => {
    calls.push(`${req.method} ${req.url}`);
    if (absent) {
      res.writeHead(404).end("{}");
      return;
    }
    res.setHeader("content-type", "application/json");
    res.end(
      JSON.stringify({
        Config: {
          Labels: {
            "browser-sandbox.installation": "different-installation",
            "browser-sandbox.network": "private",
          },
        },
      }),
    );
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: `sha256:${"a".repeat(64)}`,
    socketPath,
    seccomp: {},
  });
  const worker = {
    id: "worker",
    executionId: "execution",
    incarnation: "incarnation",
    origin: "http://worker",
    runtime: {},
  };
  await assert.rejects(
    backend.remove(worker, AbortSignal.timeout(1000)),
    /browser_worker_ownership_mismatch/,
  );
  assert(
    calls.every((call) => call.startsWith("GET ")),
    "Mismatched ownership mutated Docker",
  );
  absent = true;
  await backend.remove(worker, AbortSignal.timeout(1000));
});

test("Docker creation failure removes a network before the controller was attached", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-create-"));
  const socketPath = join(root, "docker.sock");
  let removed = false;
  const labels = {
    "browser-sandbox.installation": "test",
    "browser-sandbox.execution": "execution",
    "browser-sandbox.incarnation": "incarnation",
    "browser-sandbox.profile": "",
  };
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/v1.47/networks/create")
      res.end(JSON.stringify({ Id: "network" }));
    else if (req.url === "/v1.47/networks/network/connect")
      res.writeHead(500).end("{}");
    else if (req.url === "/v1.47/networks/network" && req.method === "GET")
      res.end(JSON.stringify({ Labels: labels, Containers: {} }));
    else if (req.url === "/v1.47/networks/network" && req.method === "DELETE") {
      removed = true;
      res.writeHead(204).end();
    } else res.writeHead(403).end("{}");
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: `sha256:${"a".repeat(64)}`,
    socketPath,
    seccomp: {},
  });
  await assert.rejects(
    backend.create(
      { executionId: "execution", incarnation: "incarnation" },
      AbortSignal.timeout(1000),
    ),
  );
  assert(removed, "Unattached worker network was left behind after failed creation");
});

test("Docker creation reports both operation and cleanup errors", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-cleanup-"));
  const socketPath = join(root, "docker.sock");
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/v1.47/networks/create")
      res.end(JSON.stringify({ Id: "network" }));
    else res.writeHead(500).end("{}");
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: "sha256:" + "a".repeat(64),
    socketPath,
    seccomp: {},
  });
  await assert.rejects(
    backend.create(
      { executionId: "execution", incarnation: "incarnation" },
      AbortSignal.timeout(1000),
    ),
    (error) => {
      assert(error instanceof AggregateError);
      assert.equal(error.errors.length, 3);
      assert.equal(error.errors[2].statusCode, 500);
      assert.equal(error.errors[0].statusCode, 500);
      assert.equal(error.errors[1].statusCode, 500);
      assert.match(error.message, /browser_worker_cleanup_unconfirmed/);
      return true;
    },
  );
});

for (const phase of ["network", "container"]) {
  test(`cancelled Docker ${phase} creation removes resources whose response was not received`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), "docker-cancel-"));
    const socketPath = join(root, "docker.sock");
    let enter, release, commit;
    const entered = new Promise((resolve) => {
      enter = resolve;
    });
    const delayed = new Promise((resolve) => {
      release = resolve;
    });
    const committed = new Promise((resolve) => {
      commit = resolve;
    });
    const resources = new Map();
    const name = "bs-incarnation";
    const server = createServer(async (req, res) => {
      let input = "";
      for await (const chunk of req) input += chunk;
      const body = input ? JSON.parse(input) : {};
      res.setHeader("content-type", "application/json");
      const createNetwork = req.url === "/v1.47/networks/create";
      const createContainer = req.url.startsWith("/v1.47/containers/create?");
      if (createNetwork || createContainer) {
        if ((phase === "network") === createNetwork) {
          enter();
          await delayed;
        }
        resources.set(createNetwork ? "network" : "container", body.Labels);
        if ((phase === "network") === createNetwork) commit();
        res.end(JSON.stringify({ Id: createNetwork ? "network" : "container" }));
        return;
      }
      if (req.url.endsWith("/connect")) return res.end("{}");
      const kind = req.url.includes("/containers/") ? "container" : "network";
      if (!resources.has(kind)) return res.writeHead(404).end("{}");
      assert(req.url.includes(kind) || req.url.includes(name));
      if (req.method === "DELETE") {
        resources.delete(kind);
        return res.writeHead(204).end();
      }
      res.end(
        JSON.stringify(
          kind === "container"
            ? { Config: { Labels: resources.get(kind) } }
            : { Labels: resources.get(kind), Containers: {} },
        ),
      );
    });
    await new Promise((resolve) => server.listen(socketPath, resolve));
    t.after(async () => {
      release();
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      await rm(root, { recursive: true, force: true });
    });
    const backend = createDockerBackend({
      installation: "test",
      controllerContainer: "controller",
      image: "sha256:" + "a".repeat(64),
      socketPath,
      seccomp: {},
    });
    const life = new AbortController();
    const failed = assert.rejects(
      backend.create(
        { executionId: "execution", incarnation: "incarnation" },
        life.signal,
      ),
    );
    await entered;
    life.abort();
    // Let a cancelled client finish its cleanup before the daemon publishes the resource.
    await Promise.race([failed, once(AbortSignal.timeout(100), "abort")]);
    release();
    await committed;
    await failed;
    assert.deepEqual(
      [...resources.keys()],
      [],
      "Cancelled creation leaked Docker resources",
    );
  });
}

test("an unobserved Docker create outcome remains fenced even when cleanup sees absence", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-unknown-"));
  const socketPath = join(root, "docker.sock");
  const server = createServer((req, res) => {
    if (req.url === "/v1.47/networks/create") req.socket.destroy();
    else res.writeHead(404).end("{}");
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: "sha256:" + "a".repeat(64),
    socketPath,
    seccomp: {},
  });
  await assert.rejects(
    backend.create(
      { executionId: "execution", incarnation: "incarnation" },
      AbortSignal.timeout(1000),
    ),
    (error) => {
      assert(error instanceof AggregateError);
      assert.match(error.message, /browser_worker_cleanup_unconfirmed/);
      assert.equal(error.errors[0].message, "browser_docker_unavailable");
      return true;
    },
  );
});

for (const outage of ["ECONNREFUSED", "ENOENT"]) {
  test(`Docker creation retries after pre-send ${outage}`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), "docker-retry-"));
    const socketPath = join(root, "docker.sock");
    let server, worker;
    t.after(async () => {
      worker?.runtime.close();
      if (server) await new Promise((resolve) => server.close(resolve));
      await rm(root, { recursive: true, force: true });
    });
    if (outage === "ECONNREFUSED") {
      const stale = createServer();
      const original = join(root, "active.sock");
      await new Promise((resolve) => stale.listen(original, resolve));
      await rename(original, socketPath);
      await new Promise((resolve) => stale.close(resolve));
    }
    const backend = createDockerBackend({
      installation: "test",
      controllerContainer: "controller",
      image: "sha256:" + "a".repeat(64),
      socketPath,
      seccomp: {},
    });
    const placement = { executionId: "execution", incarnation: "incarnation" };
    await assert.rejects(
      backend.create(placement, AbortSignal.timeout(1000)),
      (error) => {
        assert(
          !(error instanceof AggregateError),
          "A request that never connected must remain retryable",
        );
        assert.equal(error.message, "browser_docker_unavailable");
        assert.equal(error.cause.code, outage);
        return true;
      },
    );
    await rm(socketPath, { force: true });
    const labels = {
      "browser-sandbox.installation": "test",
      "browser-sandbox.execution": "execution",
      "browser-sandbox.incarnation": "incarnation",
      "browser-sandbox.network": "network",
    };
    server = createServer((req, res) => {
      req.resume();
      req.on("end", () => {
        if (req.url === "/v1.47/networks/create")
          res.end(JSON.stringify({ Id: "network" }));
        else if (req.url.startsWith("/v1.47/containers/create?"))
          res.end(JSON.stringify({ Id: "worker" }));
        else if (req.url === "/v1.47/containers/worker/json")
          res.end(
            JSON.stringify({ State: { Running: true }, Config: { Labels: labels } }),
          );
        else res.end("{}");
      });
    });
    await new Promise((resolve) => server.listen(socketPath, resolve));
    t.mock.method(globalThis, "fetch", async (url) => {
      assert.equal(String(url), "http://bs-incarnation:8081/health");
      return new Response(null, { status: 204 });
    });
    worker = await backend.create(placement, AbortSignal.timeout(1000));
    assert.equal(worker.id, "worker");
  });
}

test("Docker discovery recovers Profile labels without connecting to workers and rejects unknown metadata", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-profiles-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const socketPath = join(root, "docker.sock");
  let known = true;
  const executionId = "11111111-1111-4111-8111-111111111111";
  const incarnation = "22222222-2222-4222-8222-222222222222";
  const server = createServer((req, res) => {
    const labels = {
      "browser-sandbox.installation": "test",
      "browser-sandbox.execution": executionId,
      "browser-sandbox.incarnation": incarnation,
      ...(known ? { "browser-sandbox.profile": "account/a" } : {}),
    };
    if (req.url.startsWith("/v1.47/containers/json?all=true&filters=")) {
      const filters = JSON.parse(
        new URL(req.url, "http://docker").searchParams.get("filters"),
      );
      assert.deepEqual(filters, { label: ["browser-sandbox.installation=test"] });
      res.end(JSON.stringify([{ Id: "a".repeat(64), Labels: labels }]));
    } else if (req.url === "/v1.47/containers/controller/json")
      res.end(JSON.stringify({ Id: "controller" }));
    else if (req.url === `/v1.47/containers/${"a".repeat(64)}/json`)
      res.end(
        JSON.stringify({
          Config: {
            Labels: {
              ...labels,
              "browser-sandbox.network": "network",
              "browser-sandbox.origin": `http://bs-${incarnation}:8081`,
            },
          },
        }),
      );
    else if (req.url === "/v1.47/networks/network")
      res.end(JSON.stringify({ Labels: labels, Containers: { controller: {} } }));
    else if (req.url.startsWith("/v1.47/networks?")) res.end("[]");
    else assert.fail(`Unexpected Docker request ${req.method} ${req.url}`);
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(() => new Promise((resolve) => server.close(resolve)));
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: "sha256:" + "a".repeat(64),
    socketPath,
    seccomp: {},
  });
  const [worker] = await backend.list(AbortSignal.timeout(1000));
  assert.equal(worker.profileId, "account/a");
  assert.equal(worker.executionId, executionId);
  assert.equal(worker.incarnation, incarnation);
  known = false;
  await assert.rejects(
    backend.list(AbortSignal.timeout(1000)),
    /browser_worker_discovery_failed/,
  );
});

test("missing Docker image reports its cause after confirmed network cleanup", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-image-"));
  const socketPath = join(root, "docker.sock");
  let removed = false;
  const labels = {
    "browser-sandbox.installation": "test",
    "browser-sandbox.execution": "execution",
    "browser-sandbox.incarnation": "incarnation",
    "browser-sandbox.profile": "",
  };
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    if (req.url === "/v1.47/networks/create")
      res.end(JSON.stringify({ Id: "network" }));
    else if (
      req.url.startsWith("/v1.47/containers/create?") ||
      req.url === "/v1.47/containers/bs-incarnation/json"
    )
      res.writeHead(404).end("{}");
    else if (req.url === "/v1.47/networks/network" && req.method === "GET")
      res.end(
        JSON.stringify({
          Labels: labels,
          Containers: { controller: { Name: "controller" } },
        }),
      );
    else if (req.url === "/v1.47/networks/network" && req.method === "DELETE") {
      removed = true;
      res.writeHead(204).end();
    } else res.end("{}");
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: `sha256:${"a".repeat(64)}`,
    socketPath,
    seccomp: {},
  });
  await assert.rejects(
    backend.create(
      { executionId: "execution", incarnation: "incarnation" },
      AbortSignal.timeout(1000),
    ),
    (error) => {
      assert.equal(error.message, "browser_worker_image_unavailable");
      assert.equal(error.cause.statusCode, 404);
      return true;
    },
  );
  assert.equal(removed, true);
});

test("Docker list treats transient 404/503 responses as retryable discovery failures", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "docker-backend-list-transient-"));
  const socketPath = join(root, "docker.sock");
  let listStatus = 503;
  const server = createServer((req, res) => {
    if (req.url.startsWith("/v1.47/containers/json?")) {
      if (listStatus !== 200) res.writeHead(listStatus).end("{}");
      else res.end(JSON.stringify([{ Id: "vanished-container" }]));
    } else if (req.url === "/v1.47/containers/controller/json")
      res.end(JSON.stringify({ Id: "controller-id" }));
    else if (req.url === "/v1.47/containers/vanished-container/json")
      res.writeHead(404).end("{}");
    else res.end("{}");
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(async () => {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
    await rm(root, { recursive: true, force: true });
  });
  const backend = createDockerBackend({
    installation: "test",
    controllerContainer: "controller",
    image: `sha256:${"a".repeat(64)}`,
    socketPath,
    seccomp: {},
  });
  for (const status of [503, 200]) {
    listStatus = status;
    await assert.rejects(
      backend.list(AbortSignal.timeout(1000)),
      (error) =>
        error.message === "browser_worker_discovery_failed" && error.retryable === true,
    );
  }
});
