import fs from "node:fs/promises";

/** Execution UIDs the runtime's network policy fences from internal ports. */
export const validExecutorUid = (uid) =>
  Number.isInteger(uid) && uid >= 100000 && uid < 2000000000;

/** Socket ownership comes from the kernel, never HTTP headers or a claimed Run ID. */
export async function peerUid(socket) {
  if (process.platform !== "linux") throw Error("browser_peer_identity_unavailable");
  const rows = (await fs.readFile("/proc/net/tcp", "utf8")).trim().split("\n").slice(1);
  let peer: { uid: number; inode: string } | undefined;
  for (const row of rows) {
    const fields = row.trim().split(/\s+/);
    const [local, localPort] = fields[1].split(":");
    const [remote, remotePort] = fields[2].split(":");
    if (
      local !== "0100007F" ||
      remote !== "0100007F" ||
      parseInt(localPort, 16) !== socket.remotePort ||
      parseInt(remotePort, 16) !== socket.localPort ||
      fields[3] !== "01"
    )
      continue;
    const uid = Number(fields[7]);
    const inode = fields[9];
    // A read concurrent with TCP table changes can repeat the same socket row.
    if (
      !Number.isSafeInteger(uid) ||
      !/^[1-9]\d*$/.test(inode) ||
      (peer && (peer.uid !== uid || peer.inode !== inode))
    )
      throw Error("browser_peer_identity_unavailable");
    peer ??= { uid, inode };
  }
  if (!peer) throw Error("browser_peer_identity_unavailable");
  return peer.uid;
}
