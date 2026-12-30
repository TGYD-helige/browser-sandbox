import { createHash } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";

export function validViewerActor(actorId: unknown): actorId is string {
  return (
    typeof actorId === "string" &&
    actorId.length >= 1 &&
    actorId.length <= 128 &&
    !/[^!-~]/.test(actorId)
  );
}

export function validWorkerViewerToken(token: unknown): boolean {
  return typeof token === "string" && token.length === 64 && /^[a-f0-9]+$/.test(token);
}

export function checkViewerRevision(expected: unknown, current: string | undefined) {
  if (!validViewerRevision(expected)) throw Error("browser_access_request_invalid");
  if (expected !== current) throw Error("browser_viewer_revision_changed");
}

export function validViewerRevision(value: unknown): value is string {
  return (
    typeof value === "string" &&
    /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(value)
  );
}

export function viewerIdentity(token: string, actorId?: string): string {
  return createHash("sha256")
    .update(actorId === undefined ? `grant:${token}` : `actor:${actorId}`)
    .digest("hex");
}

export function parseAccessRequest(request: Record<string, unknown>) {
  const { durationMs = 600_000, control, resize, actorId } = request;
  if (
    typeof durationMs !== "number" ||
    !Number.isInteger(durationMs) ||
    durationMs < 1 ||
    durationMs > 1_800_000 ||
    (control !== undefined && typeof control !== "boolean") ||
    (resize !== undefined && typeof resize !== "boolean") ||
    (actorId !== undefined && !validViewerActor(actorId))
  )
    throw Error("browser_access_request_invalid");
  return {
    durationMs,
    control: control === true,
    resize: resize === true,
    actorId: typeof actorId === "string" ? actorId : undefined,
  };
}

export async function readSessionRequest(
  req: IncomingMessage,
  res: ServerResponse,
): Promise<{ action?: string; durationMs?: number } | undefined> {
  if (req.method !== "POST" && req.method !== "GET") {
    res.writeHead(405).end();
    return;
  }
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 8192) {
      res.writeHead(413).end();
      return;
    }
    if (req.method === "POST") chunks.push(chunk);
  }
  if (req.method === "GET") return { action: "status" };
  try {
    const input = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (input && typeof input === "object" && !Array.isArray(input)) return input;
  } catch {
    // Malformed JSON and non-object requests share the same public error.
  }
  res
    .writeHead(400, { "content-type": "application/json" })
    .end(JSON.stringify({ error: "browser_request_invalid" }));
}
