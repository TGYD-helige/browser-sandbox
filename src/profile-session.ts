import type { createLocalProfiles } from "./local-profiles.js";
import type { createProfileArchive } from "./profiles.js";

type Lease = Awaited<ReturnType<ReturnType<typeof createLocalProfiles>["acquire"]>>;
type Upload = Awaited<ReturnType<ReturnType<typeof createProfileArchive>["save"]>>;

// Finalization fences new launches immediately, even while an existing acquisition
// is still resolving. Only a browser that actually started can publish a checkpoint.
export class ProfileSession {
  private state: "idle" | "leased" | "restored" | "active" | "dirty" | "uploaded" =
    "idle";
  private current?: Lease;
  private upload?: Upload;
  private finishing = false;
  get lease() {
    return this.current;
  }
  get used() {
    return (
      this.state === "active" || this.state === "dirty" || this.state === "uploaded"
    );
  }
  get restored() {
    return (
      this.state === "restored" || this.state === "active" || this.state === "uploaded"
    );
  }
  get finalizing() {
    return this.finishing;
  }
  get finalized() {
    return this.upload;
  }
  beginFinalize() {
    this.finishing = true;
  }
  acquire(lease: Lease) {
    if (this.current) throw Error("browser_profile_busy");
    this.current = lease;
    this.state = "leased";
  }
  restore() {
    if (!this.current) throw Error("browser_profile_lease_lost");
    this.state = "restored";
  }
  started() {
    if (!this.current) throw Error("browser_profile_lease_lost");
    this.state = "active";
  }
  invalidate() {
    if (this.current) this.state = this.used ? "dirty" : "leased";
  }
  async checkpoint(save: () => Promise<Upload>) {
    if (this.upload) return this.upload;
    if (!this.finishing || !this.current || this.state !== "active")
      throw Error("browser_profile_save_unconfirmed");
    this.upload = await save();
    this.state = "uploaded";
    return this.upload;
  }
  released(lease: Lease) {
    if (this.current !== lease) return;
    this.current = undefined;
    this.upload = undefined;
    this.state = "idle";
  }
}
