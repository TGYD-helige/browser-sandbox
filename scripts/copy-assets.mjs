import { cp } from "node:fs/promises";

for (const name of ["index.html", "viewer.css"])
  await cp(
    new URL(`../src/viewer/${name}`, import.meta.url),
    new URL(`../dist/viewer/${name}`, import.meta.url),
  );
await cp(
  new URL("../skills/browser-sandbox-auth/scripts/auth.mjs", import.meta.url),
  new URL("../dist/auth-client.mjs", import.meta.url),
);
