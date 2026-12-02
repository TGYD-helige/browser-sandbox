import { connectCdp } from "./cdp.js";
import { viewablePage } from "./observation.js";
import type { Takeover } from "./takeover.js";

/** Emulation is session-scoped: keep the authorized owner's connection until release. */
export class BrowserViewport {
  closed = false;
  private life = new AbortController();
  private applying?: Promise<void>;
  private closing?: Promise<void>;
  private connecting?: ReturnType<typeof connectCdp>;
  private sessions = new Map<string, string>();
  private stop = () => {
    void this.close().catch(() => {});
  };
  constructor(
    private endpoint: string,
    private signal: AbortSignal,
    private takeover: Takeover,
  ) {
    signal.addEventListener("abort", this.stop, { once: true });
    if (signal.aborted) this.stop();
  }
  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    this.signal.removeEventListener("abort", this.stop);
    this.closing = (async () => {
      try {
        if (this.applying) {
          try {
            await this.applying;
          } catch (error) {
            // Chrome rejected this size; earlier acknowledged overrides still need clearing.
            if (
              !(
                error instanceof Error &&
                error.message === "browser_cdp_operation_failed"
              )
            )
              throw error;
          }
        }
        if (this.signal.aborted || !this.sessions.size) return;
        const cdp = await this.connecting;
        await Promise.all(
          Array.from(this.sessions, async ([targetId, sessionId]) => {
            try {
              await cdp.call("Emulation.clearDeviceMetricsOverride", {}, sessionId);
            } catch (error) {
              // A closed page no longer has a viewport to restore.
              if (
                error instanceof Error &&
                error.message === "browser_cdp_operation_failed"
              ) {
                const { targetInfos } = await cdp.call("Target.getTargets");
                if (!targetInfos.some((target: any) => target.targetId === targetId))
                  return;
              }
              throw error;
            }
          }),
        );
      } catch (error) {
        if (!this.signal.aborted) throw this.takeover.uncertainMutation(error);
      } finally {
        this.life.abort();
        this.sessions.clear();
      }
    })();
    return this.closing;
  }
  async resize(targetId: string, width: number, height: number, signal: AbortSignal) {
    if (
      typeof targetId !== "string" ||
      !Number.isInteger(width) ||
      !Number.isInteger(height) ||
      width < 1 ||
      height < 1 ||
      width > 3840 ||
      height > 2160
    )
      throw Error("browser_viewport_invalid");
    signal.throwIfAborted();
    if (this.closed) throw Error("browser_view_lost");
    signal.addEventListener("abort", this.stop, { once: true });
    try {
      this.connecting ??= connectCdp(
        this.endpoint,
        AbortSignal.any([this.signal, this.life.signal]),
      )
        .then((cdp) => {
          cdp.closed.then(this.stop);
          return cdp;
        })
        .catch((error) => {
          this.stop();
          throw error;
        });
      const cdp = await this.connecting;
      const { targetInfos } = await cdp.call("Target.getTargets");
      if (
        !targetInfos.some(
          (target: any) => target.targetId === targetId && viewablePage(target),
        )
      )
        throw Error("browser_page_unavailable");
      for (const id of this.sessions.keys())
        if (!targetInfos.some((target: any) => target.targetId === id))
          this.sessions.delete(id);
      let sessionId = this.sessions.get(targetId);
      if (!sessionId) {
        if (this.sessions.size >= 64) throw Error("browser_view_capacity_exceeded");
        ({ sessionId } = await cdp.call("Target.attachToTarget", {
          targetId,
          flatten: true,
        }));
      }
      if (this.closed) throw Error("browser_view_lost");
      this.sessions.set(targetId, sessionId);
      // Once sent, keep the session alive until Chrome replies, even if the viewer disconnects.
      this.applying = this.takeover.confirmMutation(signal, () =>
        cdp.call(
          "Emulation.setDeviceMetricsOverride",
          { width, height, deviceScaleFactor: 1, mobile: false },
          sessionId,
        ),
      );
      try {
        await this.applying;
      } finally {
        this.applying = undefined;
      }
      signal.throwIfAborted();
      return { targetId, width, height };
    } finally {
      signal.removeEventListener("abort", this.stop);
    }
  }
}
