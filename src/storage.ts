import type { IncomingMessage, ServerResponse } from "node:http";
import type { StorageAdapter } from "./host-client.js";

/** Durable execution descriptor persisted with monotonic optimistic-concurrency revisions. */
export interface ExecutionRecord {
  executionId: string;
  revision: number;
  data: Record<string, unknown>;
}

/**
 * Durable CAS store for controller execution records.
 * Default adapters use zero external dependencies (local disk journal or Kubernetes Secrets);
 * external database adapters implement this same interface without modifying controller logic.
 */
export interface ExecutionStateStore {
  read(id: string): Promise<ExecutionRecord | undefined>;
  create(id: string, data: Record<string, unknown>): Promise<ExecutionRecord>;
  update(
    id: string,
    revision: number,
    data: Record<string, unknown>,
    purpose?: "read-endpoint",
  ): Promise<ExecutionRecord>;
  /** Enumerate retained records during single-controller bootstrap. */
  list?(): Promise<ExecutionRecord[]>;
}

/**
 * Durable Profile archive store seam.
 * Default adapter serves encrypted archives from a local volume; future S3/object-store
 * adapters implement this interface (for example by issuing presigned URLs from open()
 * and returning false from handle()).
 */
export interface ProfileStore {
  open(profileId: string): StorageAdapter & { close(): Promise<void> };
  handle(req: IncomingMessage, res: ServerResponse): Promise<boolean>;
  delete(profileId: string, signal?: AbortSignal): Promise<boolean>;
  expire(
    signal?: AbortSignal,
    isLeased?: (profileId: string) => boolean,
    whenUnleased?: (
      profileId: string,
      work: () => Promise<void>,
      signal?: AbortSignal,
    ) => Promise<void>,
  ): Promise<number>;
  close(): Promise<void>;
}
