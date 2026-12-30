import { randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { link, open, unlink } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import { dirname, join } from "node:path";
import { finished, pipeline } from "node:stream/promises";

export const MAX_FILE_BYTES = 16 * 1024 * 1024;

/** Single-level filenames and pinned descriptors keep browser-owned links out. */
export async function transferFile(
  directory: string,
  uid: number,
  name: string,
  request: IncomingMessage,
  response: ServerResponse,
) {
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/.test(name)) {
    response.writeHead(400);
    response.end();
    return;
  }
  if (!["PUT", "GET"].includes(request.method ?? "")) {
    response.writeHead(405);
    response.end();
    return;
  }
  const deadline = setTimeout(() => {
    request.destroy();
    response.destroy();
  }, 30_000);
  let file: Awaited<ReturnType<typeof open>> | undefined;
  const targetPath = join(directory, name);
  // Stage in the runtime-owned parent. The browser can rename entries inside files/.
  const staging =
    request.method === "PUT"
      ? join(dirname(directory), ".upload-" + randomUUID())
      : undefined;
  let staged = false;
  const cleanupPartial = async () => {
    try {
      if (staging && staged) {
        await unlink(staging);
        staged = false;
      }
    } finally {
      await file?.close();
      file = undefined;
    }
  };
  try {
    file = await open(
      staging ?? targetPath,
      constants.O_NOFOLLOW |
        constants.O_NONBLOCK |
        (request.method === "PUT"
          ? constants.O_CREAT | constants.O_EXCL | constants.O_WRONLY
          : constants.O_RDONLY),
      0o600,
    );
    staged = !!staging;
    const stat = await file.stat();
    if (!stat.isFile() || stat.nlink !== 1 || stat.size > MAX_FILE_BYTES)
      throw Error("browser_file_invalid");
    if (staging) {
      let size = 0;
      for await (const chunk of request) {
        size += chunk.length;
        if (size > MAX_FILE_BYTES) throw Error("browser_file_too_large");
        await file.writeFile(chunk);
      }
      if (process.getuid?.() === 0) await file.chown(uid, uid);
      if (response.destroyed || !request.complete)
        throw Error("browser_file_cancelled");
      // Atomic create-if-absent. rename() would replace a competing writer.
      await link(staging, targetPath);
      await cleanupPartial();
      response.writeHead(201, { "content-type": "application/json" });
      const sent = finished(response, { cleanup: true });
      response.end(JSON.stringify({ name, path: targetPath, byteSize: size }));
      await sent;
    } else {
      response.writeHead(200, {
        "content-type": "application/octet-stream",
        "content-length": stat.size,
      });
      if (stat.size > 0) {
        const source = file.createReadStream({ autoClose: false, end: stat.size - 1 });
        // Validate before ending: strictContentLength throws outside pipeline's promise.
        await pipeline(source, response, { end: false });
        if (source.bytesRead !== stat.size) throw Error("browser_file_changed");
      }
      const sent = finished(response, { cleanup: true });
      response.end();
      await sent;
    }
  } catch (error) {
    const code = error instanceof Error && "code" in error ? error.code : undefined;
    if (!response.headersSent && !response.destroyed) {
      response.writeHead(code === "ENOENT" ? 404 : code === "EEXIST" ? 409 : 400);
      response.end();
    } else response.destroy();
  } finally {
    clearTimeout(deadline);
    await cleanupPartial();
  }
}
