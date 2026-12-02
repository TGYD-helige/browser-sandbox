import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { test } from "node:test";
import { peerUid } from "../dist/peer-identity.js";

test("peer identity tolerates repeated kernel rows and rejects conflicting sockets", {
  skip: process.platform !== "linux",
}, async (t) => {
  const socket = { remotePort: 40000, localPort: 9222 };
  const row = (slot, uid, inode) =>
    `${slot}: 0100007F:9C40 0100007F:2406 01 0:0 0:0 0 ${uid} 0 ${inode}`;
  const original = row(1, 100001, 1234);
  let rows = [original, row(2, 100001, 1234)];
  const readFile = fs.readFile;
  t.mock.method(fs, "readFile", (path, ...args) =>
    path === "/proc/net/tcp"
      ? Promise.resolve(["header", ...rows].join("\n"))
      : readFile(path, ...args),
  );

  assert.equal(await peerUid(socket), 100001);
  for (const conflict of [row(2, 100001, 5678), row(2, 100002, 1234)]) {
    rows = [original, conflict];
    await assert.rejects(peerUid(socket), /browser_peer_identity_unavailable/);
  }
  rows = [row(1, 100001, 0)];
  await assert.rejects(peerUid(socket), /browser_peer_identity_unavailable/);
});
