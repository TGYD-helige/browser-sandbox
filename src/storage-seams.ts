import { mkdirSync } from "node:fs";
import { dirname } from "node:path";

export interface ExecutionSnapshot {
  phase: string;
  data: Record<string, unknown>;
}

export interface ProfileHead {
  profileId: string;
  blobKey: string;
  sha256: string;
  byteSize: number;
  schema: string;
  browserVersion: string;
  iv: string;
  tag: string;
  key: string;
  lastUsed: number;
}

export interface GrantRecord {
  tokenHash: string;
  executionId: string;
  kind: "cdp" | "view";
  control: boolean;
  resize: boolean;
  actorId?: string;
  expiresAt?: number;
}

export interface TransferGrant {
  url: string;
  blobKey: string;
  headers?: Record<string, string>;
  expiresAt: number;
}

/**
 * Seam 1: Single owner for structured control-plane state, optimistic concurrency,
 * exclusive profile leases, and O(1) grant lookups.
 * Implementations: built-in SqliteStateStore (single-node), Kubernetes ownership, or future Postgres.
 */
export interface ControlStateStore {
  getExecution(
    id: string,
  ): Promise<{ revision: number; data: Record<string, unknown> } | undefined>;
  createExecution(id: string, data: Record<string, unknown>): Promise<number>;
  updateExecution(
    id: string,
    expectedRev: number,
    data: Record<string, unknown>,
  ): Promise<number>;
  listActiveExecutions(): Promise<string[]>;

  acquireProfileLease(
    profileId: string,
    executionId: string,
    ttlMs: number,
  ): Promise<void>;
  releaseProfileLease(profileId: string, executionId: string): Promise<void>;
  getProfileHead(profileId: string): Promise<ProfileHead | undefined>;
  /** Atomically advances the committed pointer and returns any superseded blobKey for deletion. */
  commitProfileHead(
    profileId: string,
    expectedSha: string | null,
    next: ProfileHead,
  ): Promise<{ previousBlobKey?: string }>;
  expireProfiles(beforeMs: number, limit: number): Promise<ProfileHead[]>;

  putGrant(grant: GrantRecord): Promise<void>;
  getGrantByHash(tokenHash: string): Promise<GrantRecord | undefined>;
  revokeExecutionGrants(executionId: string): Promise<void>;
  close(): Promise<void>;
}

/**
 * Seam 2: Pure immutable archive blob store (zero lock, index, or version-conflict state).
 * Implementations: local disk/PVC store, host RPC storage, or future S3-compatible store.
 */
export interface ProfileBlobStore {
  authorizeRead(blobKey: string, ttlMs: number): Promise<TransferGrant>;
  authorizeWrite(
    blobKey: string,
    maxBytes: number,
    ttlMs: number,
  ): Promise<TransferGrant>;
  delete(blobKey: string): Promise<void>;
  listKeys?(): AsyncIterable<{ key: string; byteSize: number; mtimeMs: number }>;
}

/** Zero-dependency embedded SQLite (WAL) ControlStateStore backed by Node's built-in node:sqlite. */
export async function createSqliteStateStore({
  filename,
  now = () => Date.now(),
}: {
  filename: string;
  now?: () => number;
}): Promise<ControlStateStore> {
  if (filename !== ":memory:") mkdirSync(dirname(filename), { recursive: true });
  const { DatabaseSync } = await import("node:sqlite");
  const db = new DatabaseSync(filename);
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA synchronous = FULL;
    PRAGMA busy_timeout = 5000;
    CREATE TABLE IF NOT EXISTS executions (
      id TEXT PRIMARY KEY,
      revision INTEGER NOT NULL,
      phase TEXT NOT NULL,
      data TEXT NOT NULL,
      updated_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_executions_active ON executions(phase);
    CREATE TABLE IF NOT EXISTS profile_leases (
      profile_id TEXT PRIMARY KEY,
      execution_id TEXT NOT NULL,
      expires_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS profile_heads (
      profile_id TEXT PRIMARY KEY,
      blob_key TEXT NOT NULL,
      sha256 TEXT NOT NULL,
      byte_size INTEGER NOT NULL,
      schema TEXT NOT NULL,
      browser_version TEXT NOT NULL,
      iv TEXT NOT NULL,
      tag TEXT NOT NULL,
      key_hex TEXT NOT NULL,
      last_used INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS idx_profile_heads_last_used ON profile_heads(last_used);
    CREATE TABLE IF NOT EXISTS grants (
      token_hash TEXT PRIMARY KEY,
      execution_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      control INTEGER NOT NULL,
      resize INTEGER NOT NULL,
      actor_id TEXT,
      expires_at INTEGER
    );
    CREATE INDEX IF NOT EXISTS idx_grants_execution ON grants(execution_id);
  `);

  const stmtGetExec = db.prepare("SELECT revision, data FROM executions WHERE id = ?");
  const stmtCreateExec = db.prepare(
    "INSERT INTO executions (id, revision, phase, data, updated_at) VALUES (?, 1, ?, ?, ?)",
  );
  const stmtUpdateExec = db.prepare(
    "UPDATE executions SET revision = revision + 1, phase = ?, data = ?, updated_at = ? WHERE id = ? AND revision = ?",
  );
  const stmtActiveExecs = db.prepare(
    "SELECT id FROM executions WHERE phase != 'finished'",
  );
  const stmtGetLease = db.prepare(
    "SELECT execution_id, expires_at FROM profile_leases WHERE profile_id = ?",
  );
  const stmtUpsertLease = db.prepare(
    "INSERT OR REPLACE INTO profile_leases (profile_id, execution_id, expires_at) VALUES (?, ?, ?)",
  );
  const stmtDelLease = db.prepare(
    "DELETE FROM profile_leases WHERE profile_id = ? AND execution_id = ?",
  );
  const stmtGetHead = db.prepare("SELECT * FROM profile_heads WHERE profile_id = ?");
  const stmtUpsertHead = db.prepare(`
    INSERT OR REPLACE INTO profile_heads
      (profile_id, blob_key, sha256, byte_size, schema, browser_version, iv, tag, key_hex, last_used)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
  const stmtExpiredHeads = db.prepare(`
    SELECT h.* FROM profile_heads h
    LEFT JOIN profile_leases l ON l.profile_id = h.profile_id AND l.expires_at > ?
    WHERE h.last_used <= ? AND l.profile_id IS NULL
    ORDER BY h.last_used ASC
    LIMIT ?
  `);
  const stmtDelHead = db.prepare("DELETE FROM profile_heads WHERE profile_id = ?");
  const stmtPutGrant = db.prepare(`
    INSERT OR REPLACE INTO grants
      (token_hash, execution_id, kind, control, resize, actor_id, expires_at)
    VALUES (?, ?, ?, ?, ?, ?, ?)
  `);
  const stmtGetGrant = db.prepare("SELECT * FROM grants WHERE token_hash = ?");
  const stmtDelExecGrants = db.prepare("DELETE FROM grants WHERE execution_id = ?");

  const toHead = (row: Record<string, any>): ProfileHead => ({
    profileId: row.profile_id,
    blobKey: row.blob_key,
    sha256: row.sha256,
    byteSize: row.byte_size,
    schema: row.schema,
    browserVersion: row.browser_version,
    iv: row.iv,
    tag: row.tag,
    key: row.key_hex,
    lastUsed: row.last_used,
  });

  const runTx = <T>(work: () => T): T => {
    db.exec("BEGIN IMMEDIATE");
    try {
      const value = work();
      db.exec("COMMIT");
      return value;
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  };

  return {
    async getExecution(id) {
      const row = stmtGetExec.get(id) as { revision: number; data: string } | undefined;
      if (!row) return undefined;
      return { revision: row.revision, data: JSON.parse(row.data) };
    },
    async createExecution(id, data) {
      try {
        stmtCreateExec.run(
          id,
          String(data.phase ?? "registered"),
          JSON.stringify(data),
          now(),
        );
        return 1;
      } catch (error: any) {
        if (String(error?.message ?? "").includes("UNIQUE"))
          throw Error("browser_execution_record_conflict");
        throw error;
      }
    },
    async updateExecution(id, expectedRev, data) {
      const result = stmtUpdateExec.run(
        String(data.phase ?? "registered"),
        JSON.stringify(data),
        now(),
        id,
        expectedRev,
      );
      if (result.changes !== 1) throw Error("browser_execution_record_conflict");
      return expectedRev + 1;
    },
    async listActiveExecutions() {
      return (stmtActiveExecs.all() as { id: string }[]).map((row) => row.id);
    },
    async acquireProfileLease(profileId, executionId, ttlMs) {
      runTx(() => {
        const current = stmtGetLease.get(profileId) as
          | { execution_id: string; expires_at: number }
          | undefined;
        const ts = now();
        if (current && current.execution_id !== executionId && current.expires_at > ts)
          throw Error("browser_profile_busy");
        stmtUpsertLease.run(profileId, executionId, ts + ttlMs);
      });
    },
    async releaseProfileLease(profileId, executionId) {
      stmtDelLease.run(profileId, executionId);
    },
    async getProfileHead(profileId) {
      const row = stmtGetHead.get(profileId) as Record<string, any> | undefined;
      return row ? toHead(row) : undefined;
    },
    async commitProfileHead(profileId, expectedSha, next) {
      return runTx(() => {
        const existing = stmtGetHead.get(profileId) as Record<string, any> | undefined;
        const currentSha = existing ? existing.sha256 : null;
        if (currentSha === next.sha256) {
          stmtUpsertHead.run(
            profileId,
            existing.blob_key,
            existing.sha256,
            existing.byte_size,
            existing.schema,
            existing.browser_version,
            existing.iv,
            existing.tag,
            existing.key_hex,
            next.lastUsed,
          );
          return {};
        }
        if (currentSha !== expectedSha) throw Error("browser_profile_commit_conflict");
        stmtUpsertHead.run(
          profileId,
          next.blobKey,
          next.sha256,
          next.byteSize,
          next.schema,
          next.browserVersion,
          next.iv,
          next.tag,
          next.key,
          next.lastUsed,
        );
        return existing && existing.blob_key !== next.blobKey
          ? { previousBlobKey: existing.blob_key as string }
          : {};
      });
    },
    async expireProfiles(beforeMs, limit) {
      return runTx(() => {
        const ts = now();
        const rows = stmtExpiredHeads.all(ts, beforeMs, limit) as Record<string, any>[];
        const expired = rows.map(toHead);
        for (const head of expired) stmtDelHead.run(head.profileId);
        return expired;
      });
    },
    async putGrant(grant) {
      stmtPutGrant.run(
        grant.tokenHash,
        grant.executionId,
        grant.kind,
        grant.control ? 1 : 0,
        grant.resize ? 1 : 0,
        grant.actorId ?? null,
        grant.expiresAt ?? null,
      );
    },
    async getGrantByHash(tokenHash) {
      const row = stmtGetGrant.get(tokenHash) as Record<string, any> | undefined;
      if (!row) return undefined;
      return {
        tokenHash: row.token_hash,
        executionId: row.execution_id,
        kind: row.kind,
        control: row.control === 1,
        resize: row.resize === 1,
        actorId: row.actor_id ?? undefined,
        expiresAt: row.expires_at ?? undefined,
      };
    },
    async revokeExecutionGrants(executionId) {
      stmtDelExecGrants.run(executionId);
    },
    async close() {
      db.close();
    },
  };
}
