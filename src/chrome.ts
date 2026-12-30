#!/usr/bin/env node
import { chownSync, mkdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import {
  browserBinaries,
  resolveBrowserEngine,
  resolveBrowserLaunchMode,
} from "./launch-mode.js";

// Browserless owns lifecycle; the wrapper supplies Cloak's flags and drops the execution UID.
const supplied = process.argv
  .slice(2)
  .filter(
    (arg) => !["--no-sandbox", "--disable-setuid-sandbox"].includes(arg.split("=")[0]),
  );
const executionId = supplied
  .find((arg) => arg.startsWith("--browser-execution-id="))
  ?.split("=")[1];
const engine = resolveBrowserEngine(
  supplied.find((arg) => arg.startsWith("--browser-engine="))?.split("=")[1],
);
const launchMode = resolveBrowserLaunchMode(
  supplied.find((arg) => arg.startsWith("--browser-launch-mode="))?.split("=")[1],
  "headless",
);
if (!/^[0-9a-f-]{36}$/.test(executionId ?? "") || process.getuid() !== 0)
  throw Error("browser_identity_invalid");
const root = "/browser-data/" + executionId;
const {
  uid,
  profileDir,
  debugPort,
  extensions = [],
  allowedDomains = [],
} = JSON.parse(readFileSync(join(root, "owner.json"), "utf8"));
let displayEnv: { DISPLAY: string; XAUTHORITY: string } | undefined;
if (launchMode === "headed") {
  let displayConfig: { display?: unknown; xauthority?: unknown };
  try {
    displayConfig = JSON.parse(readFileSync(join(root, "display.json"), "utf8"));
  } catch {
    throw Error("browser_display_unavailable");
  }
  const expectedXauthority = join(root, "x11", "Xauthority");
  if (
    typeof displayConfig.display !== "string" ||
    !/^:\d{1,4}$/.test(displayConfig.display) ||
    displayConfig.xauthority !== expectedXauthority
  )
    throw Error("browser_display_unavailable");
  displayEnv = {
    DISPLAY: displayConfig.display,
    XAUTHORITY: expectedXauthority,
  };
}
const directory = supplied
  .find((arg) => arg.startsWith("--user-data-dir="))
  ?.slice("--user-data-dir=".length);
if (
  !Number.isInteger(uid) ||
  (uid !== 20001 && (uid < 100000 || uid >= 2000000000)) ||
  !Number.isInteger(debugPort) ||
  debugPort < 42000 ||
  debugPort >= 43000 ||
  directory !== profileDir
)
  throw Error("browser_identity_invalid");
for (const name of [
  "home",
  "tmp",
  "files",
  ...(directory === join(root, "profile") ? ["profile"] : []),
]) {
  const path = join(root, name);
  mkdirSync(path, { recursive: true, mode: 0o700 });
  chownSync(path, uid, uid);
}
const baseArgs: string[] =
  engine === "chromium"
    ? []
    : JSON.parse(
        readFileSync(
          launchMode === "headed"
            ? "/opt/google/chrome/args-headed.json"
            : "/opt/google/chrome/args.json",
          "utf8",
        ),
      );
const args = [
  ...baseArgs,
  ...(extensions.length
    ? [
        `--disable-extensions-except=${extensions.join(",")}`,
        `--load-extension=${extensions.join(",")}`,
      ]
    : []),
  ...(allowedDomains.length
    ? [
        `--host-resolver-rules=MAP * ~NOTFOUND, ${allowedDomains.map((domain: string) => `EXCLUDE ${domain}`).join(", ")}`,
      ]
    : []),
  ...supplied.filter(
    (arg) =>
      ![
        "--browser-execution-id=",
        "--browser-launch-mode=",
        "--browser-engine=",
        "--remote-debugging-port=",
        "--remote-debugging-address=",
      ].some((prefix) => arg.startsWith(prefix)),
  ),
].filter(
  (arg) =>
    !["--no-sandbox", "--disable-setuid-sandbox"].includes(arg.split("=")[0]) &&
    (launchMode !== "headed" || arg.split("=")[0] !== "--headless"),
);
args.push(
  "--remote-debugging-address=127.0.0.1",
  `--remote-debugging-port=${debugPort}`,
);
const binary = browserBinaries[engine].executable;
const env = {
  PATH: process.env.PATH,
  HOME: join(root, "home"),
  TMPDIR: join(root, "tmp"),
  LANG: process.env.LANG || "C.UTF-8",
  TZ: process.env.TZ ?? "UTC",
  ...(displayEnv ?? {}),
};
process.setgroups([]);
process.setgid(uid);
process.setuid(uid);
mkdirSync(directory, { recursive: true, mode: 0o700 });
process.execve(binary, [binary, ...args], env);
