import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import type { BrowserLaunchMode } from "./launch-mode.js";
import type { ControlPeer } from "./network-control.js";
import type { SessionStatus } from "./session.js";
import type { ControlState } from "./takeover.js";

export const LEGACY_WORKER_PROTOCOL = "browser-sandbox.worker/v1";
export const WORKER_PROTOCOL = "browser-sandbox.worker/v2";

/** Bind each release intent to its operation and both private execution references. */
function intentMac(current: string, cdpReference: string, nonce?: string) {
  const cdpToken = cdpReference.slice(cdpReference.lastIndexOf("/") + 1);
  const mac = createHmac("sha256", cdpToken).update(`viewer-release-intent:${current}`);
  return (nonce === undefined ? mac : mac.update(`:${nonce}`)).digest("hex");
}
export function viewerReleaseIntentToken(current: string, cdpReference: string) {
  const nonce = randomBytes(16).toString("hex");
  return nonce + intentMac(current, cdpReference, nonce).slice(0, 32);
}
export function validViewerReleaseIntent(
  token: unknown,
  current: string,
  cdpReference: string,
) {
  if (typeof token !== "string" || !/^[a-f0-9]{64}$/.test(token)) return false;
  const nonce = token.slice(0, 32);
  return timingSafeEqual(
    Buffer.from(token.slice(32), "hex"),
    Buffer.from(intentMac(current, cdpReference, nonce).slice(0, 32), "hex"),
  );
}
/** Legacy preparing journals are recoverable through private status only. */
export function savedViewerReleaseIntent(
  token: unknown,
  current: string,
  cdpReference: string,
) {
  return (
    validViewerReleaseIntent(token, current, cdpReference) ||
    token === intentMac(current, cdpReference) ||
    token ===
      createHmac("sha256", current).update("viewer-release-intent").digest("hex")
  );
}
export interface WorkerStatus {
  protocol: typeof WORKER_PROTOCOL;
  session: SessionStatus;
  takeover: ControlState;
  pendingAuth: number;
  controlPending?: boolean;
  launchMode?: BrowserLaunchMode;
  displayReady?: boolean;
  viewerReplacementSupported?: true;
  directViewerRelease?: true;
  viewerReleasePending?: true;
  viewerReleasePreparing?: true;
  viewerReleaseCurrentToken?: string;
  viewerReleaseIntent?: string;
}

export type WorkerViewerReleaseResult =
  | {
      state: "automation";
      revoked: true;
      alreadyReleased?: true;
      completedByHost?: true;
    }
  | { rejectedBusy: true; viewerToken: string };

export type IdleProtection =
  "unknown" | "auth" | "takeover" | "clients" | "retention" | "transition";

/** One conservative classification drives controller reporting and the worker's atomic recheck. */
export function workerIdleProtection(
  value: unknown,
  now = Date.now(),
  allowLegacy = false,
): IdleProtection | undefined {
  const status = value as WorkerStatus;
  if (
    !status ||
    (status.protocol !== WORKER_PROTOCOL &&
      !(allowLegacy && (status.protocol as string) === LEGACY_WORKER_PROTOCOL))
  )
    return "unknown";
  const session = status.session;
  if (
    !session ||
    !["unused", "live", "retained", "expired", "stopped", "lost"].includes(
      session.state,
    ) ||
    !Number.isSafeInteger(session.connectedClients) ||
    session.connectedClients < 0 ||
    !Number.isSafeInteger(status.pendingAuth) ||
    status.pendingAuth < 0 ||
    !["automation", "stopping", "human", "uncertain"].includes(status.takeover) ||
    typeof status.controlPending !== "boolean"
  )
    return "unknown";
  if (status.controlPending) return "transition";
  if (status.pendingAuth) return "auth";
  if (status.takeover !== "automation") return "takeover";
  if (session.connectedClients) return "clients";
  if (session.state === "retained") {
    if (!Number.isSafeInteger(session.expiresAt)) return "unknown";
    if (session.expiresAt > now) return "retention";
  }
}

export function workerIdle(value: unknown, now = Date.now()): boolean {
  return workerIdleProtection(value, now) === undefined;
}

/** Epoch zero preserves single-controller clients; seeing a fenced owner permanently disables it. */
export function createWorkerFence(
  dispatch: (request: any, peer: ControlPeer, signal: AbortSignal) => Promise<any>,
  executionId: string,
  ownerUid?: string,
) {
  let highest = 0;
  let ownership = new AbortController();
  let peers = new WeakMap<ControlPeer, ControlPeer>();
  return async (request: any, peer: ControlPeer, signal: AbortSignal) => {
    if (request?.executionId !== executionId) throw Error("browser_identity_mismatch");
    const epoch = request.epoch ?? 0;
    if (!Number.isSafeInteger(epoch) || epoch < 0)
      throw Error("browser_controller_epoch_invalid");
    if (
      request.ownerUid !== undefined &&
      (typeof request.ownerUid !== "string" || !request.ownerUid)
    )
      throw Error("browser_identity_mismatch");
    if ((ownerUid && request.ownerUid !== ownerUid) || epoch < highest)
      throw Error("browser_controller_fenced");
    ownerUid ??= request.ownerUid;
    if (epoch > highest) {
      highest = epoch;
      ownership.abort();
      ownership = new AbortController();
      peers = new WeakMap();
    }
    const check = () => {
      if (epoch !== highest) throw Error("browser_controller_fenced");
    };
    const ownerSignal = AbortSignal.any([peer.signal, ownership.signal]);
    let fencedPeer = peers.get(peer);
    if (!fencedPeer) {
      fencedPeer = {
        signal: ownerSignal,
        callback: async (op, payload, callbackSignal) => {
          check();
          const result = await peer.callback(
            op,
            payload,
            AbortSignal.any([ownerSignal, ...(callbackSignal ? [callbackSignal] : [])]),
          );
          check();
          return result;
        },
      };
      peers.set(peer, fencedPeer);
    }
    const result = await dispatch(
      request,
      fencedPeer,
      AbortSignal.any([signal, ownerSignal]),
    );
    check();
    return result;
  };
}
