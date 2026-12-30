import { lstat, mkdir, open, readdir } from "node:fs/promises";
import { join } from "node:path";
import { Worker } from "node:worker_threads";
import { isExecutionRecord } from "./execution-journal.js";
import type { MetadataRequest } from "./sqlite-worker.js";
import type { ExecutionRecord, ExecutionStateStore } from "./storage.js";

// DatabaseSync and durability barriers run off the controller event loop.
export async function openMetadata(
  directory: string,
  kind: "profiles" | "executions",
  installationId: string,
  maxRecords: number,
) {
  await mkdir(directory, { mode: 0o700, recursive: true });
  const invalid = () => Error("browser_execution_journal_corrupt");
  const root = await lstat(directory);
  if (!root.isDirectory() || root.uid !== process.getuid?.() || root.mode & 0o077)
    throw invalid();
  const name = kind + ".sqlite";
  const entries = await readdir(directory);
  const fresh = !entries.includes(name);
  for (const entry of entries) {
    if ([name, name + "-wal", name + "-shm"].includes(entry)) {
      const stat = await lstat(join(directory, entry));
      if (fresh || !stat.isFile() || stat.nlink !== 1 || stat.uid !== root.uid)
        throw invalid();
    } else if (
      kind === "executions" ||
      entry === "index.json" ||
      (fresh && /\.(upload|archive)$/.test(entry))
    )
      throw invalid();
  }
  if (fresh) await (await open(join(directory, name), "wx", 0o600)).close();
  const worker = new Worker(new URL("./sqlite-worker.js", import.meta.url), {
    workerData: {
      file: join(directory, name),
      fresh,
      kind,
      installationId,
      maxRecords,
    },
    env: {},
    execArgv: [],
  });
  let sequence = 0,
    closed = false;
  const pending = new Map<
    number,
    { resolve: (value: unknown) => void; reject: (error: Error) => void }
  >();
  const stop = () => {
    closed = true;
    for (const task of pending.values()) task.reject(invalid());
    pending.clear();
  };
  worker.once("error", stop);
  worker.once("exit", stop);
  worker.on("message", ({ id, value, error }) => {
    const task = pending.get(id);
    pending.delete(id);
    if (error) task?.reject(Error(error));
    else task?.resolve(value);
  });
  async function call<T>(...request: MetadataRequest): Promise<T> {
    if (closed) throw invalid();
    if (pending.size >= 1024 && request[0] !== "close")
      throw Error("browser_execution_capacity_exceeded");
    const id = ++sequence;
    return new Promise<T>((resolve, reject) => {
      worker.postMessage({ id, request });
      pending.set(id, { resolve: (value) => resolve(value as T), reject });
    });
  }
  try {
    await call("initialize");
  } catch (error) {
    await worker.terminate();
    throw error;
  }
  let closing: Promise<void> | undefined;
  function close() {
    return (closing ??= call<void>("close").finally(async () => {
      await worker.terminate();
    }));
  }
  return { call, close };
}
export async function createSqliteStateStore({
  directory,
  installationId,
  maxRecords = 65536,
}: {
  directory: string;
  installationId: string;
  maxRecords?: number;
}) {
  if (
    !installationId ||
    !Number.isSafeInteger(maxRecords) ||
    maxRecords < 1 ||
    maxRecords > 65536
  )
    throw Error("browser_execution_journal_invalid");
  const { call, close } = await openMetadata(
    directory,
    "executions",
    installationId,
    maxRecords,
  );
  function validate(id: string) {
    if (!/^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id))
      throw Error("browser_execution_id_invalid");
  }
  async function write(
    executionId: string,
    revision: number,
    data: Record<string, unknown>,
  ) {
    validate(executionId);
    const record = { executionId, revision, data };
    if (!isExecutionRecord(record, executionId))
      throw Error("browser_execution_record_invalid");
    if (Buffer.byteLength(JSON.stringify(record)) > 65536)
      throw Error("browser_execution_record_too_large");
    return call<ExecutionRecord>("write", record);
  }
  return {
    close,
    async list() {
      return call<ExecutionRecord[]>("list");
    },
    async read(id: string) {
      validate(id);
      return call<ExecutionRecord | undefined>("read", id);
    },
    create: (id: string, data: Record<string, unknown>) => write(id, 1, data),
    async update(id: string, revision: number, data: Record<string, unknown>) {
      if (!Number.isSafeInteger(revision) || revision < 1)
        throw Error("browser_execution_record_changed");
      return write(id, revision + 1, data);
    },
  } satisfies ExecutionStateStore & { close(): Promise<void> };
}
