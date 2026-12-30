import { createHash, randomBytes } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { domainToASCII } from "node:url";

type SocketConstructor = typeof import("ws").default;
function cdp(
  WebSocket: SocketConstructor,
  endpoint: string,
  method: string,
  params = {},
) {
  return new Promise<{ cookies: any[] }>((resolve, reject) => {
    const socket = new WebSocket(endpoint);
    let settled = false;
    const finish = (error: string | null, result?: { cookies: any[] }) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.terminate();
      if (error || !result)
        reject(Error("browser_cookie_protocol_failed_" + (error ?? "json")));
      else resolve(result);
    };
    const timer = setTimeout(() => finish("timeout"), 5000);
    socket.on("error", () => finish("socket"));
    socket.on("close", () => finish("closed"));
    socket.on("open", () => socket.send(JSON.stringify({ id: 1, method, params })));
    socket.on("message", (data) => {
      try {
        const reply = JSON.parse(String(data));
        if (reply.id === 1) finish(reply.error ? "cdp" : null, reply.result);
      } catch {
        finish("json");
      }
    });
  });
}

function validHost(host: string) {
  const ascii = domainToASCII(host);
  return (
    ascii.replace(/\.$/, "").split(".").every(Boolean) &&
    !/[\s/\\?#@%\p{Cc}]/u.test(host)
  );
}

// Validate before filtering: a malformed expiry must not become a deletion.
function validCookie(cookie: Record<string, any>) {
  return (
    typeof cookie?.name === "string" &&
    !/[;=\p{Cc}]/u.test(cookie.name) &&
    typeof cookie.value === "string" &&
    !/[;\p{Cc}]/u.test(cookie.value) &&
    typeof cookie.domain === "string" &&
    validHost(cookie.domain.replace(/^\./, "")) &&
    typeof cookie.path === "string" &&
    cookie.path.startsWith("/") &&
    !/\p{Cc}/u.test(cookie.path) &&
    typeof cookie.session === "boolean" &&
    Number.isFinite(cookie.expires) &&
    typeof cookie.secure === "boolean" &&
    typeof cookie.httpOnly === "boolean" &&
    (cookie.partitionKeyOpaque === undefined ||
      typeof cookie.partitionKeyOpaque === "boolean") &&
    cookie.url === undefined &&
    (cookie.priority === undefined ||
      ["Low", "Medium", "High"].includes(cookie.priority)) &&
    (cookie.sourceScheme === undefined ||
      ["Unset", "NonSecure", "Secure"].includes(cookie.sourceScheme)) &&
    (cookie.sourcePort === undefined ||
      cookie.sourcePort === -1 ||
      (Number.isInteger(cookie.sourcePort) &&
        cookie.sourcePort > 0 &&
        cookie.sourcePort <= 65535)) &&
    (cookie.sameSite === undefined ||
      ["Strict", "Lax", "None"].includes(cookie.sameSite)) &&
    (cookie.partitionKey === undefined ||
      (typeof cookie.partitionKey?.topLevelSite === "string" &&
        validHost(URL.parse(cookie.partitionKey.topLevelSite)?.hostname ?? "") &&
        typeof cookie.partitionKey.hasCrossSiteAncestor === "boolean"))
  );
}

// Chrome can exit before its delayed Cookie DB commit. Journal persistent cookies across managed closes.
export function createCookieStore(
  WebSocket: SocketConstructor,
  {
    executionId,
    profileDir,
    journalDir,
    dataRoot = "/browser-data",
    sessionBoundary = false,
  }: {
    executionId: string;
    profileDir: string;
    journalDir?: string;
    dataRoot?: string;
    sessionBoundary?: boolean;
  },
) {
  const directory =
    journalDir ??
    (profileDir === join(dataRoot, executionId, "profile")
      ? join(dataRoot, executionId)
      : join(
          dataRoot,
          ".cookies",
          createHash("sha256").update(profileDir).digest("hex"),
        ));
  const path = join(directory, "cookies.json");
  const profileExisted = existsSync(profileDir);
  const persistent = (cookies: unknown) => {
    if (!Array.isArray(cookies) || !cookies.every(validCookie))
      throw Error("browser_cookie_invalid");
    const result = cookies.filter(
      (cookie) => !cookie.session && cookie.expires > Date.now() / 1000,
    );
    if (sessionBoundary && result.some((cookie) => cookie.partitionKeyOpaque))
      throw Error("browser_cookie_partition_unsupported");
    return result.filter((cookie) => !cookie.partitionKeyOpaque);
  };
  return {
    async restore(endpoint: string) {
      if (!profileExisted) {
        await rm(path, { force: true });
        return;
      }
      let source: string;
      try {
        source = await readFile(path, "utf8");
      } catch (error) {
        if (!(error instanceof Error && "code" in error && error.code === "ENOENT"))
          throw Error("browser_cookie_restore_failed");
        if (!sessionBoundary) return;
        // A new Chrome process is a new browser session, including after an unclean exit.
        const { cookies } = await cdp(WebSocket, endpoint, "Storage.getCookies");
        const retained = persistent(cookies);
        await cdp(WebSocket, endpoint, "Storage.clearCookies");
        await cdp(WebSocket, endpoint, "Storage.setCookies", { cookies: retained });
        return;
      }
      try {
        const records = JSON.parse(source);
        // Only a positive, persistent expiry can have been live at save time.
        if (
          !Array.isArray(records) ||
          records.some(
            (cookie) =>
              cookie?.session || cookie?.partitionKeyOpaque || cookie?.expires <= 0,
          )
        )
          throw Error("browser_cookie_invalid");
        const cookies = persistent(records);
        // Replace the prior disk state as well: deleted cookies must not reappear.
        await cdp(WebSocket, endpoint, "Storage.clearCookies");
        await cdp(WebSocket, endpoint, "Storage.setCookies", { cookies });
        await rm(path);
      } catch {
        throw Error("browser_cookie_restore_failed");
      }
    },
    async save(endpoint: string) {
      const temporary = join(
        directory,
        `cookies-${randomBytes(16).toString("hex")}.tmp`,
      );
      let stage = "protocol";
      try {
        const { cookies } = await cdp(WebSocket, endpoint, "Storage.getCookies");
        // These directories are runtime-owned; browser UID 20001 cannot redirect root writes.
        const snapshot = JSON.stringify(persistent(cookies));
        stage = "mkdir";
        await mkdir(directory, { recursive: true, mode: 0o700 });
        stage = "write";
        await writeFile(temporary, snapshot, { mode: 0o600, flag: "wx" });
        stage = "rename";
        await rename(temporary, path);
      } catch (cause) {
        const error: NodeJS.ErrnoException = cause instanceof Error ? cause : Error();
        throw Error(
          error.message === "browser_cookie_partition_unsupported"
            ? error.message
            : /^browser_cookie_protocol_failed_[a-z]+$/.test(error.message)
              ? "browser_cookie_save_failed_" +
                error.message.slice("browser_cookie_protocol_failed_".length)
              : "browser_cookie_save_failed_" +
                stage +
                "_" +
                (error.code && /^[A-Z_0-9]+$/.test(error.code)
                  ? error.code.toLowerCase()
                  : "error"),
        );
      } finally {
        await rm(temporary, { force: true });
      }
    },
  };
}
