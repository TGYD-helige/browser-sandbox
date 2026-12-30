import { DatabaseSync } from "node:sqlite";
import { parentPort, workerData } from "node:worker_threads";
import { isExecutionRecord } from "./execution-journal.js";
import type { ExecutionRecord } from "./storage.js";

const { file, fresh, installationId, maxRecords, kind } = workerData;
if (!parentPort) throw Error("browser_execution_journal_invalid");
const port = parentPort;
const db = new DatabaseSync(file);
const corrupt = () => Error("browser_execution_journal_corrupt");
const schema = "browser-sandbox." + kind + "/v1";
function transaction<T>(work: () => T) {
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = work();
    db.exec("COMMIT");
    return result;
  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}
function initialize() {
  if (!fresh) {
    const info = db.prepare("SELECT schema,installation FROM identity").get();
    if (
      info?.schema !== schema ||
      info.installation !== installationId ||
      db.prepare("PRAGMA quick_check").get()?.quick_check !== "ok"
    )
      throw corrupt();
  }
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL");
  if (fresh)
    transaction(() => {
      db.exec(
        "CREATE TABLE identity(schema TEXT,installation TEXT); CREATE TABLE records(id TEXT PRIMARY KEY, body TEXT NOT NULL, finished INTEGER); CREATE INDEX finished_order ON records(finished) WHERE finished IS NOT NULL",
      );
      db.prepare("INSERT INTO identity VALUES (?,?)").run(schema, installationId);
    });
}
const decode = (id: string, body: unknown) => {
  if (typeof body !== "string" || Buffer.byteLength(body) > 65536) throw corrupt();
  const record: unknown = JSON.parse(body);
  if (!isExecutionRecord(record, id)) throw corrupt();
  return record;
};
function read(id: string) {
  const row = db.prepare("SELECT body FROM records WHERE id=?").get(id);
  return row ? decode(id, row.body) : undefined;
}
function write(record: ExecutionRecord) {
  const { executionId: id, revision } = record;
  const body = JSON.stringify(record);
  if (Buffer.byteLength(body) > 65536)
    throw Error("browser_execution_record_too_large");
  return transaction(() => {
    const previous = read(id);
    if (revision === 1) {
      if (previous) throw Error("browser_execution_revoked");
      if (
        Number(db.prepare("SELECT count(*) AS n FROM records").get()?.n) >= maxRecords
      ) {
        const removed = db
          .prepare(
            "DELETE FROM records WHERE id=(SELECT id FROM records WHERE finished IS NOT NULL ORDER BY finished,rowid LIMIT 1)",
          )
          .run();
        if (!removed.changes) throw Error("browser_execution_capacity_exceeded");
      }
    } else if (previous?.revision !== revision - 1)
      throw Error("browser_execution_record_changed");
    db.prepare(
      "INSERT INTO records VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,finished=CASE WHEN excluded.finished IS NULL THEN NULL ELSE coalesce(records.finished,excluded.finished) END",
    ).run(id, body, record.data.phase === "finished" ? Date.now() : null);
    return record;
  });
}
function list() {
  const records: ExecutionRecord[] = [];
  for (const row of db
    .prepare("SELECT id,body,finished FROM records ORDER BY finished,rowid")
    .iterate()) {
    if (records.length >= maxRecords)
      throw Error("browser_execution_capacity_exceeded");
    const record = decode(String(row.id), row.body);
    if ((record.data.phase === "finished") !== (row.finished !== null)) throw corrupt();
    records.push(record);
  }
  return records;
}
let profileBytes = 0;
function heads() {
  const rows: Record<string, unknown> = Object.create(null);
  let bytes = 0;
  for (const row of db.prepare("SELECT id,body FROM records").iterate()) {
    if (
      typeof row.body !== "string" ||
      (bytes += Buffer.byteLength(row.body)) > 16 * 1024 * 1024
    )
      throw corrupt();
    rows[String(row.id)] = JSON.parse(row.body);
  }
  profileBytes = bytes;
  return rows;
}
function publish(changes: [string, string | null, string | null][]) {
  let bytes = profileBytes;
  for (const [, previous, body] of changes)
    bytes += Buffer.byteLength(body ?? "") - Buffer.byteLength(previous ?? "");
  if (bytes > 16 * 1024 * 1024) throw Error("browser_profile_capacity_exceeded");
  transaction(() => {
    const current = db.prepare("SELECT body FROM records WHERE id=?");
    const put = db.prepare("INSERT OR REPLACE INTO records(id,body) VALUES (?,?)");
    const remove = db.prepare("DELETE FROM records WHERE id=?");
    for (const [id, previous, body] of changes) {
      if ((current.get(id)?.body ?? null) !== previous)
        throw Error("browser_profile_commit_conflict");
      if (body === null) remove.run(id);
      else put.run(id, body);
    }
  });
  profileBytes = bytes;
}
export type MetadataRequest =
  | [op: "initialize" | "list" | "heads" | "close"]
  | [op: "read", input: string]
  | [op: "write", input: ExecutionRecord]
  | [op: "publish", input: Parameters<typeof publish>[0]];
function dispatch([op, input]: MetadataRequest) {
  switch (op) {
    case "initialize":
      return initialize();
    case "list":
      return list();
    case "heads":
      return heads();
    case "close":
      return db.close();
    case "read":
      return read(input);
    case "write":
      return write(input);
    case "publish":
      return publish(input);
  }
}
port.on("message", ({ id, request }: { id: number; request: MetadataRequest }) => {
  try {
    port.postMessage({ id, value: dispatch(request) });
  } catch (error) {
    const message =
      error instanceof Error && /^browser_[a-z_]+$/.test(error.message)
        ? error.message
        : "browser_execution_journal_corrupt";
    port.postMessage({ id, error: message });
  }
  if (request[0] === "close") port.close();
});
