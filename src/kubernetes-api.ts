import { readFile } from "node:fs/promises";
import { request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { isIP } from "node:net";

export interface KubernetesAccess {
  namespace: string;
  apiServer?: string;
  ca?: Buffer;
  tokenFile?: string;
}
function defaultApiServer(): string {
  const host = process.env.KUBERNETES_SERVICE_HOST;
  if (!host) throw Error("browser_kubernetes_api_host_required");
  return `https://${isIP(host) === 6 ? `[${host}]` : host}:${process.env.KUBERNETES_SERVICE_PORT_HTTPS ?? 443}`;
}
export async function readKubernetesAccess(): Promise<KubernetesAccess> {
  const apiServer = defaultApiServer();
  const directory = "/var/run/secrets/kubernetes.io/serviceaccount";
  return {
    apiServer,
    namespace:
      process.env.BROWSER_KUBERNETES_NAMESPACE ??
      (await readFile(`${directory}/namespace`, "utf8")).trim(),
    ca: await readFile(`${directory}/ca.crt`),
    tokenFile: `${directory}/token`,
  };
}

export class KubernetesError extends Error {
  readonly retryable: boolean;
  constructor(
    public status: number,
    public quotaExceeded = false,
  ) {
    super("browser_kubernetes_operation_failed");
    this.retryable = status === 429 || (status >= 500 && status <= 599);
  }
}

const kubernetesUnavailable = () =>
  Object.assign(Error("browser_kubernetes_unavailable"), { retryable: true });

const MAX_KUBERNETES_RESPONSE_BYTES = 8 * 1024 * 1024;
const TOKEN_CACHE_MS = 30_000;

export function createKubernetesClient(options: KubernetesAccess) {
  const server = new URL(options.apiServer ?? defaultApiServer());
  if (
    server.username ||
    server.password ||
    (server.protocol !== "https:" &&
      !(
        server.protocol === "http:" && ["127.0.0.1", "[::1]"].includes(server.hostname)
      ))
  )
    throw Error("browser_kubernetes_configuration_invalid");
  let cachedToken: { value: string; expiresAt: number } | undefined;
  return async (
    path: string,
    method: string,
    body: unknown,
    callerSignal: AbortSignal,
    onEvent?: (event: any) => void,
  ): Promise<any> => {
    const signal = AbortSignal.any([callerSignal, AbortSignal.timeout(15000)]);
    signal.throwIfAborted();
    const payload = body === undefined ? undefined : JSON.stringify(body);
    if (payload && Buffer.byteLength(payload) > 1048576)
      throw Error("browser_kubernetes_request_too_large");
    const loadToken = async (
      forceRefresh = false,
    ): Promise<{ value?: string; fromCache: boolean }> => {
      if (!options.tokenFile) return { value: undefined, fromCache: false };
      const now = Date.now();
      if (!forceRefresh && cachedToken && now < cachedToken.expiresAt)
        return { value: cachedToken.value, fromCache: true };
      const value = (await readFile(options.tokenFile, "utf8")).trim();
      cachedToken = { value, expiresAt: now + TOKEN_CACHE_MS };
      return { value, fromCache: false };
    };
    const send = (token?: string) =>
      new Promise((resolve, reject) => {
        const request = (server.protocol === "https:" ? httpsRequest : httpRequest)(
          new URL(path, server),
          {
            method,
            ca: options.ca,
            signal,
            headers: {
              "content-type":
                method === "PATCH"
                  ? "application/merge-patch+json"
                  : "application/json",
              ...(payload
                ? { "content-length": String(Buffer.byteLength(payload)) }
                : {}),
              ...(token ? { authorization: `Bearer ${token}` } : {}),
            },
          },
          (response) => {
            if (onEvent && response.statusCode === 200) {
              let input = "";
              response.setEncoding("utf8");
              // Settle before destroying: an error passed to destroy() after the response ended is uncaught.
              const fail = (code: string) => {
                reject(Error(code));
                request.destroy();
              };
              response.on("data", (chunk) => {
                input += chunk;
                if (Buffer.byteLength(input) > MAX_KUBERNETES_RESPONSE_BYTES)
                  return fail("browser_kubernetes_response_too_large");
                let end: number;
                while ((end = input.indexOf("\n")) >= 0) {
                  const line = input.slice(0, end);
                  input = input.slice(end + 1);
                  if (!line.trim()) continue;
                  try {
                    onEvent(JSON.parse(line));
                  } catch {
                    return fail("browser_kubernetes_response_invalid");
                  }
                }
              });
              response.on("error", () => reject(kubernetesUnavailable()));
              response.on("end", () =>
                input.trim()
                  ? reject(Error("browser_kubernetes_response_invalid"))
                  : resolve({}),
              );
              return;
            }
            const chunks: Buffer[] = [];
            let size = 0;
            response.on("data", (chunk) => {
              size += chunk.length;
              if (size <= MAX_KUBERNETES_RESPONSE_BYTES) return chunks.push(chunk);
              reject(Error("browser_kubernetes_response_too_large"));
              request.destroy();
            });
            response.on("error", () => reject(kubernetesUnavailable()));
            response.on("end", () => {
              if (response.statusCode === 401 && cachedToken?.value === token)
                cachedToken = undefined;
              if (response.statusCode < 200 || response.statusCode >= 300) {
                let quotaExceeded = false;
                if (response.statusCode === 403) {
                  try {
                    const failure = JSON.parse(Buffer.concat(chunks).toString());
                    quotaExceeded =
                      typeof failure.message === "string" &&
                      /\bexceeded quota\b/i.test(failure.message);
                  } catch {}
                }
                reject(new KubernetesError(response.statusCode, quotaExceeded));
                return;
              }
              try {
                resolve(size ? JSON.parse(Buffer.concat(chunks).toString()) : {});
              } catch {
                reject(Error("browser_kubernetes_response_invalid"));
              }
            });
          },
        );
        request.on("error", () => reject(kubernetesUnavailable()));
        request.end(payload);
      });
    const first = await loadToken(false);
    signal.throwIfAborted();
    try {
      return await send(first.value);
    } catch (error) {
      if (
        first.fromCache &&
        error instanceof KubernetesError &&
        error.status === 401 &&
        !signal.aborted
      ) {
        const refreshed = await loadToken(true);
        signal.throwIfAborted();
        return await send(refreshed.value);
      }
      throw error;
    }
  };
}

export function kubernetesOwnerReference(
  kind: "ConfigMap" | "Lease",
  name: string,
  uid: string,
) {
  return {
    apiVersion: kind === "Lease" ? "coordination.k8s.io/v1" : "v1",
    kind,
    name,
    uid,
    controller: true,
    blockOwnerDeletion: false,
  };
}

export function hasKubernetesOwner(
  resource: any,
  expected: ReturnType<typeof kubernetesOwnerReference>,
) {
  const refs = resource?.metadata?.ownerReferences;
  return (
    refs?.length === 1 &&
    refs[0]?.controller === true &&
    typeof expected.uid === "string" &&
    expected.uid.length > 0 &&
    ["apiVersion", "kind", "name", "uid"].every((key) => refs[0][key] === expected[key])
  );
}

export async function readKubernetesOwner(
  api: ReturnType<typeof createKubernetesClient>,
  options: KubernetesAccess & { installation: string; ownerName: string },
  signal: AbortSignal,
) {
  const owner = await api(
    `/api/v1/namespaces/${options.namespace}/configmaps/${options.ownerName}`,
    "GET",
    undefined,
    signal,
  );
  if (
    !owner.metadata?.uid ||
    owner.metadata.labels?.["app.kubernetes.io/instance"] !== options.installation ||
    owner.metadata.labels["app.kubernetes.io/name"] !== "browser-sandbox"
  )
    throw Error("browser_worker_ownership_mismatch");
  return kubernetesOwnerReference("ConfigMap", options.ownerName, owner.metadata.uid);
}

type KubernetesClient = ReturnType<typeof createKubernetesClient>;
export const executionLeaseSelector = (installation: string) =>
  encodeURIComponent(
    `browser-sandbox.io/installation=${installation},browser-sandbox.io/state=execution`,
  );

export async function* listKubernetesPages(
  api: KubernetesClient,
  path: string,
  selector: string,
  signal: AbortSignal,
  maxItems: number,
  error: string,
) {
  const cursors = new Set<string>();
  let cursor = "",
    count = 0;
  do {
    if (cursors.size > Math.ceil(maxItems / 100)) throw Error(error);
    let page: any;
    try {
      page = await api(
        `${path}?labelSelector=${selector}&limit=100&continue=${encodeURIComponent(cursor)}`,
        "GET",
        undefined,
        signal,
      );
    } catch (failure) {
      if (failure instanceof KubernetesError && failure.status === 410)
        throw Object.assign(Error(error, { cause: failure }), { retryable: true });
      throw failure;
    }
    cursor = page.metadata?.continue ?? "";
    if (
      !Array.isArray(page.items) ||
      page.items.length > 100 ||
      (count += page.items.length) > maxItems ||
      typeof cursor !== "string" ||
      cursor.length > 8192 ||
      cursors.has(cursor)
    )
      throw Error(error);
    cursors.add(cursor);
    yield page;
  } while (cursor);
}

/** A missing/replaced Lease belongs to GC; without a watch cache the batch is read only for Lease-owned Pods. */
export function workerOwnerCheck(
  api: KubernetesClient,
  options: KubernetesAccess & { installation: string },
  parent: ReturnType<typeof kubernetesOwnerReference>,
  signal: AbortSignal,
  scope?: { name: string; uid: string },
  cached?: (executionId: string) => any,
) {
  let leases: Promise<Map<string, any>>;
  async function list() {
    const index = new Map<string, any>();
    for await (const { items } of listKubernetesPages(
      api,
      `/apis/coordination.k8s.io/v1/namespaces/${options.namespace}/leases`,
      executionLeaseSelector(options.installation),
      signal,
      131072,
      "browser_worker_discovery_failed",
    )) {
      for (const { metadata } of items) {
        const { name, uid, labels, ownerReferences } = metadata;
        index.set(name, { uid, labels, ownerReferences });
      }
    }
    return index;
  }
  return async (pod: any) => {
    if (hasKubernetesOwner(pod, parent)) return true;
    const ref = pod.metadata?.ownerReferences?.[0];
    if (
      typeof ref?.name !== "string" ||
      !ref.name ||
      (scope && ref.name !== scope.name) ||
      !hasKubernetesOwner(pod, kubernetesOwnerReference("Lease", ref.name, ref.uid))
    )
      throw Error("browser_worker_ownership_mismatch");
    const lease =
      scope ??
      (cached
        ? cached(pod.metadata.labels?.["browser-sandbox.io/execution"])
        : (await (leases ??= list())).get(ref.name));
    if (lease?.uid !== ref.uid) return false;
    if (scope) return true;
    if (
      !hasKubernetesOwner({ metadata: lease }, parent) ||
      lease.labels?.["browser-sandbox.io/state"] !== "execution" ||
      lease.labels?.["browser-sandbox.io/execution"] !==
        pod.metadata.labels?.["browser-sandbox.io/execution"]
    )
      throw Error("browser_worker_ownership_mismatch");
    return true;
  };
}
