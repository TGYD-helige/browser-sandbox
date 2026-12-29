import { readFile } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { resolveBrowserEngine, resolveBrowserLaunchMode } from "./launch-mode.js";
import { WorkerCleanupFailure } from "./lifecycle-errors.js";
import {
  type ManagedBackend,
  type ManagedWorker,
  WORKER_ENVIRONMENT,
} from "./managed-backend.js";
import { createControllerRuntime } from "./network-control.js";
import { WORKER_PROTOCOL } from "./worker-protocol.js";

const prefix = "browser-sandbox.";
export interface DockerBackendOptions {
  installation: string;
  controllerContainer: string;
  image: string;
  socketPath?: string;
  seccomp: object;
  environment?: Record<string, string>;
  memoryBytes?: number;
  shmBytes?: number;
  /** Docker-host absolute directory containing trusted unpacked extensions. */
  extensionsSource?: string;
}

/** Docker management credentials and the socket are confined to the controller. */
export function createDockerBackend(options: DockerBackendOptions): ManagedBackend {
  if (
    !/^[a-z0-9][a-z0-9-]{0,47}$/.test(options.installation) ||
    !/^(sha256:[a-f0-9]{64}|[^\s]+@sha256:[a-f0-9]{64})$/.test(options.image)
  )
    throw Error("browser_docker_configuration_invalid");
  const engine = resolveBrowserEngine(options.environment?.BROWSER_ENGINE);
  const launchMode = resolveBrowserLaunchMode(
    options.environment?.BROWSER_LAUNCH_MODE,
    "headed",
  );
  const api = createDockerClient(options.socketPath);
  const networks = new Map<string, string>();
  const absent = (error: any) => {
    if (error.statusCode === 404) return undefined;
    throw error;
  };
  const labels = (executionId: string, incarnation: string, profileId = "") => ({
    [`${prefix}installation`]: options.installation,
    [`${prefix}execution`]: executionId,
    [`${prefix}incarnation`]: incarnation,
    [`${prefix}profile`]: profileId,
  });
  async function removeNetwork(
    network: string,
    expected: Record<string, string>,
    signal: AbortSignal,
  ) {
    const state = await api(`/networks/${network}`, "GET", undefined, signal).catch(
      absent,
    );
    if (!state) return;
    if (
      !Object.entries(expected).every(([key, value]) => state.Labels?.[key] === value)
    )
      throw Error("browser_worker_ownership_mismatch");
    const connected = Object.entries(state.Containers ?? {}).some(
      ([id, value]: [string, any]) =>
        id.startsWith(options.controllerContainer) ||
        value.Name === options.controllerContainer,
    );
    if (connected)
      await api(
        `/networks/${network}/disconnect`,
        "POST",
        { Container: options.controllerContainer, Force: true },
        signal,
      );
    await api(`/networks/${network}`, "DELETE", undefined, signal).catch(absent);
  }
  async function removeOwned(
    id: string,
    expected: Record<string, string>,
    signal: AbortSignal,
  ) {
    const container = await api(
      `/containers/${id}/json`,
      "GET",
      undefined,
      signal,
    ).catch(absent);
    if (!container) return;
    if (
      !Object.entries(expected).every(
        ([key, value]) => container.Config.Labels?.[key] === value,
      )
    )
      throw Error("browser_worker_ownership_mismatch");
    await api(`/containers/${id}?force=true&v=true`, "DELETE", undefined, signal).catch(
      absent,
    );
  }
  return {
    async create(placement, signal) {
      signal.throwIfAborted();
      const name = `bs-${placement.incarnation}`;
      const expected = labels(
        placement.executionId,
        placement.incarnation,
        placement.profileId,
      );
      let network: string, id: string;
      const createResource = async (path: string, body: object) => {
        signal.throwIfAborted();
        try {
          // Observe mutation completion before cancellation can confirm resource absence.
          return await api(path, "POST", body, AbortSignal.timeout(30000));
        } catch (error) {
          if (error.message === "browser_docker_unavailable" && error.requestSent)
            throw new WorkerCleanupFailure(
              error,
              Error("browser_worker_cleanup_unconfirmed"),
            );
          throw error;
        }
      };
      let requestingImage = false;
      try {
        network = (
          await createResource("/networks/create", {
            Name: name,
            Driver: "bridge",
            EnableIPv6: false,
            Labels: expected,
          })
        ).Id;
        signal.throwIfAborted();
        await api(
          `/networks/${network}/connect`,
          "POST",
          { Container: options.controllerContainer },
          signal,
        );
        const environment = WORKER_ENVIRONMENT.filter(
          (key) => options.environment?.[key] !== undefined,
        ).map((key) => `${key}=${options.environment[key]}`);
        requestingImage = true;
        id = (
          await createResource(`/containers/create?name=${name}`, {
            Image: options.image,
            Cmd: ["worker"],
            Env: [
              ...environment,
              `BROWSER_LAUNCH_MODE=${launchMode}`,
              `BROWSER_ENGINE=${engine}`,
              "CONCURRENT=1",
              "QUEUED=0",
              `BROWSER_WORKER_PROTOCOL=${WORKER_PROTOCOL}`,
              `BROWSER_EXECUTION_ID=${placement.executionId}`,
              `BROWSER_WORKER_ORIGIN=http://${name}:8081`,
              ...(options.extensionsSource
                ? ["BROWSER_EXTENSIONS_DIR=/browser-extensions"]
                : []),
            ],
            Healthcheck: { Test: ["NONE"] },
            Labels: {
              ...expected,
              [`${prefix}network`]: network,
              [`${prefix}origin`]: `http://${name}:8081`,
              [`${prefix}protocol`]: WORKER_PROTOCOL,
            },
            HostConfig: {
              ...(options.extensionsSource
                ? {
                    Mounts: [
                      {
                        Type: "bind",
                        Source: options.extensionsSource,
                        Target: "/browser-extensions",
                        ReadOnly: true,
                      },
                    ],
                  }
                : {}),
              NetworkMode: network,
              CapDrop: ["ALL"],
              CapAdd: [
                "SETUID",
                "SETGID",
                "CHOWN",
                "KILL",
                "DAC_OVERRIDE",
                "SYS_CHROOT",
                "NET_ADMIN",
              ],
              SecurityOpt: [
                "no-new-privileges",
                `seccomp=${JSON.stringify(options.seccomp)}`,
              ],
              ShmSize: options.shmBytes ?? 536870912,
              Memory: options.memoryBytes ?? 2147483648,
              Init: true,
              RestartPolicy: { Name: "no" },
            },
          })
        ).Id;
        requestingImage = false;
        signal.throwIfAborted();
        await api(`/containers/${id}/start`, "POST", undefined, signal);
        const origin = `http://${name}:8081`;
        while (true) {
          signal.throwIfAborted();
          const state = await api(`/containers/${id}/json`, "GET", undefined, signal);
          if (!state.State.Running) throw Error("browser_worker_start_failed");
          try {
            const health = await fetch(`${origin}/health`, {
              signal: AbortSignal.any([signal, AbortSignal.timeout(2000)]),
            });
            if (health.ok) break;
          } catch {
            signal.throwIfAborted();
          }
          await delay(100, undefined, { signal });
        }
        networks.set(id, network);
        return {
          id,
          executionId: placement.executionId,
          incarnation: placement.incarnation,
          origin,
          profileId: placement.profileId,
          runtime: createControllerRuntime(origin, {
            automation: placement.automation,
          }),
        };
      } catch (error) {
        if (!network && error.requestSent === false) throw error;
        const cleanup = AbortSignal.timeout(30000);
        const failures: unknown[] = [];
        try {
          await removeOwned(id ?? name, expected, cleanup);
        } catch (failure) {
          failures.push(failure);
        }
        try {
          await removeNetwork(network ?? name, expected, cleanup);
        } catch (failure) {
          failures.push(failure);
        }
        const failure =
          requestingImage && error.statusCode === 404
            ? Error("browser_worker_image_unavailable", { cause: error })
            : error;
        if (failures.length) throw new WorkerCleanupFailure(failure, ...failures);
        throw failure;
      }
    },
    async list(signal) {
      const filter = encodeURIComponent(
        JSON.stringify({ label: [`${prefix}installation=${options.installation}`] }),
      );
      const workers: ManagedWorker[] = [];
      try {
        const containers = await api(
          `/containers/json?all=true&filters=${filter}`,
          "GET",
          undefined,
          signal,
        );
        if (!Array.isArray(containers)) throw Error("browser_docker_response_invalid");
        const controller = containers.length
          ? await api(
              `/containers/${options.controllerContainer}/json`,
              "GET",
              undefined,
              signal,
            )
          : undefined;
        const accounted = new Set<string>();
        for (const item of containers) {
          const state = await api(
            `/containers/${item.Id}/json`,
            "GET",
            undefined,
            signal,
          );
          const tags = state.Config?.Labels;
          const executionId = tags?.[`${prefix}execution`],
            incarnation = tags?.[`${prefix}incarnation`],
            network = tags?.[`${prefix}network`],
            profileId = tags?.[`${prefix}profile`] || undefined;
          if (typeof tags?.[`${prefix}profile`] !== "string")
            throw Error("browser_worker_discovery_failed");
          if (
            tags?.[`${prefix}installation`] !== options.installation ||
            !/^[a-f0-9-]{36}$/.test(executionId ?? "") ||
            !/^[a-f0-9-]{36}$/.test(incarnation ?? "") ||
            !network
          )
            throw Error("browser_worker_ownership_mismatch");
          const origin =
            tags[`${prefix}origin`] ??
            state.Config.Env?.find((value) =>
              value.startsWith("BROWSER_WORKER_ORIGIN="),
            )?.slice("BROWSER_WORKER_ORIGIN=".length);
          if (!origin || !/^http:\/\/bs-[a-z0-9-]+:8081$/.test(origin))
            throw Error("browser_worker_ownership_mismatch");
          const net = await api(`/networks/${network}`, "GET", undefined, signal);
          if (
            !Object.entries(labels(executionId, incarnation, profileId)).every(
              ([key, value]) => net.Labels?.[key] === value,
            )
          )
            throw Error("browser_worker_ownership_mismatch");
          if (!net.Containers?.[controller.Id])
            await api(
              `/networks/${network}/connect`,
              "POST",
              { Container: options.controllerContainer },
              signal,
            );
          accounted.add(network);
          networks.set(item.Id, network);
          const stopped =
            state.State?.Running === false &&
            ["exited", "dead"].includes(state.State?.Status);
          let runtime: ReturnType<typeof createControllerRuntime>;
          workers.push({
            id: item.Id,
            executionId,
            incarnation,
            origin,
            profileId,
            state: stopped ? "stopped" : "running",
            ...(stopped ? { stopped: true as const } : {}),
            hasRuntime: () => Boolean(runtime),
            closeChannel: () => runtime?.close?.(),
            get runtime() {
              return (runtime ??= createControllerRuntime(origin));
            },
          });
        }
        const remaining = await api(
          `/networks?filters=${filter}`,
          "GET",
          undefined,
          signal,
        );
        if (!Array.isArray(remaining)) throw Error("browser_worker_discovery_failed");
        for (const network of remaining) {
          if (accounted.has(network.Id)) continue;
          const tags = network.Labels;
          const executionId = tags?.[`${prefix}execution`],
            incarnation = tags?.[`${prefix}incarnation`],
            profileId = tags?.[`${prefix}profile`] || undefined;
          if (
            tags?.[`${prefix}installation`] !== options.installation ||
            !/^[a-f0-9-]{36}$/.test(executionId ?? "") ||
            !/^[a-f0-9-]{36}$/.test(incarnation ?? "") ||
            !/^[a-zA-Z0-9-]{1,128}$/.test(network.Id ?? "")
          )
            throw Error("browser_worker_ownership_mismatch");
          workers.push({
            id: `network/${network.Id}`,
            executionId,
            incarnation,
            profileId,
            origin: "",
            state: "infrastructure_only",
            infrastructureOnly: true,
            hasRuntime: () => false,
            closeChannel: () => {},
            runtime: {
              request: async () => {
                throw Error("browser_worker_unavailable");
              },
              attachStorage: async () => {
                throw Error("browser_worker_unavailable");
              },
              close() {},
            },
          });
        }
        return workers;
      } catch (error) {
        for (const worker of workers)
          if (worker.closeChannel) worker.closeChannel();
          else if (!worker.hasRuntime || worker.hasRuntime()) worker.runtime.close?.();
        const status = error?.statusCode;
        if (
          error?.message === "browser_docker_operation_failed" &&
          (status === 404 || status === 429 || (status >= 500 && status <= 599))
        )
          throw Object.assign(
            Error("browser_worker_discovery_failed", { cause: error }),
            {
              retryable: true,
            },
          );
        throw error;
      }
    },
    async remove(worker: ManagedWorker, signal) {
      const expected = labels(worker.executionId, worker.incarnation, worker.profileId);
      if (worker.infrastructureOnly) {
        const [kind, network, extra] = worker.id.split("/");
        if (kind !== "network" || extra || !/^[a-zA-Z0-9-]{1,128}$/.test(network ?? ""))
          throw Error("browser_worker_ownership_mismatch");
        await removeNetwork(network, expected, signal);
        return;
      }
      const state = await api(
        `/containers/${worker.id}/json`,
        "GET",
        undefined,
        signal,
      ).catch(absent);
      if (
        state &&
        !Object.entries(expected).every(
          ([key, value]) => state.Config.Labels?.[key] === value,
        )
      )
        throw Error("browser_worker_ownership_mismatch");
      const network =
        state?.Config.Labels?.[prefix + "network"] ?? networks.get(worker.id);
      if (!network) {
        if (state) throw Error("browser_worker_ownership_mismatch");
        return;
      }
      networks.set(worker.id, network);
      if (state) await removeOwned(worker.id, expected, signal);
      await removeNetwork(network, expected, signal);
      networks.delete(worker.id);
    },
  };
}

export function createDockerClient(socketPath = "/var/run/docker.sock") {
  return (
    path: string,
    method = "GET",
    body?: any,
    signal = AbortSignal.timeout(30000),
  ): Promise<any> =>
    new Promise((resolve, reject) => {
      let requestSent = false;
      const unavailable = (cause: Error) =>
        reject(
          Object.assign(Error("browser_docker_unavailable", { cause }), {
            requestSent,
            retryable: true,
          }),
        );
      const request = httpRequest(
        {
          socketPath,
          path: `/v1.47${path}`,
          method,
          headers: { "content-type": "application/json" },
          signal,
        },
        (response) => {
          requestSent = true;
          const chunks: Buffer[] = [];
          let size = 0;
          response.on("data", (chunk) => {
            size += chunk.length;
            if (size > 1048576) request.destroy();
            else chunks.push(chunk);
          });
          response.on("error", unavailable);
          response.on("end", () => {
            if (response.statusCode < 200 || response.statusCode >= 300) {
              reject(
                Object.assign(Error("browser_docker_operation_failed"), {
                  statusCode: response.statusCode,
                }),
              );
              return;
            }
            try {
              resolve(size ? JSON.parse(Buffer.concat(chunks).toString()) : {});
            } catch {
              reject(Error("browser_docker_response_invalid"));
            }
          });
        },
      );
      request.once("finish", () => {
        requestSent = true;
      });
      request.on("error", unavailable);
      request.end(body ? JSON.stringify(body) : undefined);
    });
}

export async function readDockerSeccomp(
  path = "/opt/browser-sandbox/seccomp.json",
): Promise<object> {
  return JSON.parse(await readFile(path, "utf8"));
}
