export type { AccessOptions, AutomationCoordinator } from "./access-server.js";
export type {
  BrowserAuthField,
  BrowserAuthOption,
  BrowserAuthPrompt,
  BrowserAuthRequest,
  BrowserAuthResult,
  BrowserAuthStatus,
} from "./browser-auth.js";
export { browserAuthRequest } from "./browser-auth.js";
export type {
  BrowserDriver,
  BrowserHandle,
  BrowserLaunchSpec,
} from "./browser-driver.js";
export { createBrowserDriver } from "./browser-driver.js";
export type { ControllerOptions, ExecutionBinding } from "./controller.js";
export { createController } from "./controller.js";
export type { DockerBackendOptions } from "./docker-backend.js";
export { createDockerBackend } from "./docker-backend.js";
export { createGateway } from "./gateway.js";
export type {
  BrowserAccess,
  BrowserCdpAccess,
  Endpoint,
  Registration,
  StorageAdapter,
} from "./host-client.js";
export { attachStorage, hostRequest } from "./host-client.js";
export type { BrowserLaunchMode } from "./launch-mode.js";
export {
  DEFAULT_VIRTUAL_DISPLAY_SIZE,
  resolveBrowserLaunchMode,
} from "./launch-mode.js";
export {
  BrowserCleanupUnconfirmed,
  VerifiedBrowserCheckpointFailure,
  WorkerCleanupFailure,
} from "./lifecycle-errors.js";
export { createLocalProfiles, validProfileId } from "./local-profiles.js";
export type {
  ManagedBackend,
  ManagedWorker,
  WorkerState,
} from "./managed-backend.js";
export type { ControllerRuntime, ControlPeer } from "./network-control.js";
export {
  createControllerRuntime,
  createNetworkHostControl,
} from "./network-control.js";
export type { ProfileStoreOptions } from "./profile-store.js";
export { createProfileStore } from "./profile-store.js";
export { createProfileArchive } from "./profiles.js";
export type {
  BrowserRuntime,
  BrowserSessionHandle,
  BrowserSessionOptions,
  Placement,
  RuntimeProvider,
} from "./runtime-provider.js";
export {
  createBrowserSessions,
  createLocalRuntimeProvider,
  createSocketRuntime,
} from "./runtime-provider.js";
export type { SessionAction, SessionState, SessionStatus } from "./session.js";
export { sessionRequest } from "./session.js";
export type {
  ControlStateStore,
  ExecutionSnapshot,
  GrantRecord,
  ProfileBlobStore,
  ProfileHead,
  TransferGrant,
} from "./storage-seams.js";
export { createSqliteStateStore } from "./storage-seams.js";
