import { createHash, randomUUID } from "node:crypto";
import { connectCdp } from "./cdp.js";
import { readBrowserJson } from "./readback.js";
import { validViewerTarget } from "./viewer-target.js";

export type ControlState = "automation" | "stopping" | "human" | "uncertain";

/** The gateway owns the fence; host authentication owns who may request a lease. */
export class Takeover {
  state: ControlState = "automation";
  private epoch = randomUUID();
  private actorId = "";
  private leaseId = "";
  private expiresAt = 0;
  private uncertainReason?: "expired" | "stopped" | "stop" | "mutation";
  private origin?: string;
  private targetId?: string;
  private bound = false;
  private lastRelease?: {
    actorId: string;
    leaseId: string;
    epoch: string;
    result: any;
  };
  private viewportRevision = 0;
  private frame?: { revision: string; generation: string; capturedAt: number };
  constructor(
    private endpoint: string,
    private stopAutomation: () => Promise<void>,
    private connect = connectCdp,
  ) {}

  get leaseExpiresAt(): number | undefined {
    return this.state === "human" || this.state === "uncertain"
      ? this.expiresAt || undefined
      : undefined;
  }

  invalidateFrame() {
    this.viewportRevision++;
    this.frame = undefined;
  }

  async confirmMutation(
    signal: AbortSignal | undefined,
    send: () => Promise<unknown>,
    presentationOnly = false,
  ) {
    signal?.throwIfAborted();
    this.checkMutation();
    try {
      await send();
      this.checkMutation();
    } catch (error) {
      if (
        error instanceof Error &&
        ["browser_cdp_closed", "browser_cdp_timeout"].includes(error.message)
      ) {
        throw this.uncertainMutation(error, presentationOnly);
      }
      throw error;
    }
  }

  uncertainMutation(cause: unknown, presentationOnly = false) {
    if (presentationOnly) return Error("browser_view_lost", { cause });

    this.state = "uncertain";
    this.uncertainReason = "mutation";
    return Error("browser_stop_uncertain", { cause });
  }

  private checkMutation() {
    if (this.uncertainReason === "mutation") throw Error("browser_stop_uncertain");
  }

  private expireLease() {
    if (this.state === "human" && Date.now() >= this.expiresAt) {
      this.state = "uncertain";
      this.uncertainReason = "expired";
    }
  }

  resumeViewer(actorId: string) {
    this.expireLease();
    if (this.state === "human" && actorId === this.actorId && actorId === this.leaseId)
      return { epoch: this.epoch, targetId: this.targetId, bound: this.bound };
  }

  assertHostReleaseAllowed() {
    this.expireLease();
    if (this.state === "automation") return;
    if (this.state === "stopping") throw Error("browser_control_busy");
    if (
      this.state === "uncertain" &&
      this.uncertainReason !== "expired" &&
      this.uncertainReason !== "stopped"
    )
      throw Error("browser_stop_uncertain");
  }

  releaseFromHost() {
    this.assertHostReleaseAllowed();
    if (this.state === "automation") return;
    this.epoch = randomUUID();
    this.state = "automation";
    this.expiresAt = 0;
    this.uncertainReason = undefined;
    this.frame = undefined;
    this.targetId = undefined;
    this.origin = undefined;
    this.bound = false;
  }

  heldBy(actorId: string, leaseId: string, epoch?: string) {
    this.expireLease();
    return (
      this.state === "human" &&
      this.actorId === actorId &&
      this.leaseId === leaseId &&
      this.epoch === epoch
    );
  }

  async command(request: any, signal?: AbortSignal) {
    const bound = request.op === "acquire_bound";
    const boundStatus = request.op === "status_bound";
    if (bound || boundStatus) {
      if (!validViewerTarget(request)) throw Error("browser_takeover_request_invalid");
      request = { ...request, op: bound ? "acquire" : "status" };
    }
    if (request.op === "readback") {
      if (this.state !== "automation") throw Error("browser_control_busy");
      this.state = "stopping";
      let stopped = false;
      try {
        await this.stopAutomation();
        await this.stopTargets(signal);
        stopped = true;
        const page = await this.page(signal);
        const url = new URL(request.url);
        if (
          url.protocol !== "https:" ||
          url.username ||
          url.password ||
          url.origin !== page.origin
        )
          throw Error("browser_readback_origin_mismatch");
        const cdp = await this.connect(this.endpoint, signal);
        try {
          const { sessionId } = await cdp.call("Target.attachToTarget", {
            targetId: page.targetId,
            flatten: true,
          });
          try {
            return {
              ...(await readBrowserJson(cdp, sessionId, url.href)),
              targetId: page.targetId,
              capturedAt: Date.now(),
            };
          } finally {
            await cdp.call("Target.detachFromTarget", { sessionId });
          }
        } finally {
          cdp.close();
        }
      } finally {
        this.checkMutation();
        this.uncertainReason = stopped ? undefined : "stop";
        this.state = stopped ? "automation" : "uncertain";
      }
    }
    if (request.op === "status") {
      this.expireLease();
      const targetId = request.targetId;
      if (
        targetId !== undefined &&
        (typeof targetId !== "string" || !targetId || targetId.length > 128)
      )
        throw Error("browser_page_unavailable");
      const page = boundStatus
        ? await this.verifiedPage(targetId, request.origin, signal)
        : await this.page(signal, targetId);
      this.expireLease();
      return {
        state: this.state,
        expiresAt: this.expiresAt || undefined,
        leasedByYou: request.actorId === this.actorId,
        ...(request.actorId === this.actorId
          ? { epoch: this.epoch, leaseId: this.leaseId }
          : {}),
        ...page,
      };
    }
    if (this.uncertainReason === "stop" || this.uncertainReason === "mutation")
      throw Error("browser_stop_uncertain");
    if (request.op === "acquire") {
      if (
        typeof request.actorId !== "string" ||
        !request.actorId ||
        typeof request.leaseId !== "string" ||
        !request.leaseId ||
        request.automationStopped !== true
      )
        throw Error("browser_takeover_request_invalid");
      const same = request.actorId === this.actorId && request.leaseId === this.leaseId;
      if (
        this.state === "human" &&
        same &&
        Date.now() < this.expiresAt &&
        (!bound || request.targetId === this.targetId)
      ) {
        const epoch = this.epoch;
        const page = bound
          ? await this.verifiedPage(request.targetId, request.origin, signal)
          : await this.page(signal);
        this.checkMutation();
        if (bound) {
          signal?.throwIfAborted();
          if (!this.heldBy(request.actorId, request.leaseId, epoch))
            throw Error(
              this.uncertainReason === "expired"
                ? "browser_control_expired"
                : "browser_control_stale",
            );
          if (page.origin !== this.origin) throw Error("browser_origin_mismatch");
          this.bound = true;
        }
        return {
          state: this.state,
          epoch: this.epoch,
          expiresAt: this.expiresAt,
          ...page,
        };
      }
      const busy = () =>
        this.state !== "automation" &&
        !(
          this.state !== "stopping" &&
          (Date.now() >= this.expiresAt ||
            (request.replaceExisting === true && request.actorId === this.actorId))
        );
      if (busy()) throw Error("browser_control_busy");
      if (bound) {
        await this.verifiedPage(request.targetId, request.origin, signal);
        signal?.throwIfAborted();
        this.checkMutation();
      }
      if (busy()) throw Error("browser_control_busy");
      const previous = this.state;
      this.uncertainReason = undefined;
      this.actorId = request.actorId;
      this.leaseId = request.leaseId;
      this.epoch = randomUUID();
      this.expiresAt = 0;
      this.state = "stopping";
      let stopped = false;
      try {
        await this.stopAutomation();
        await this.stopTargets(signal, bound ? request.targetId : undefined);
        stopped = true;
        const page = bound
          ? await this.verifiedPage(request.targetId, request.origin, signal)
          : await this.page(signal, request.targetId ?? this.targetId);
        signal?.throwIfAborted();
        this.checkMutation();
        this.origin = page.origin;
        this.targetId = page.targetId;
        this.bound = bound;
        this.expiresAt = Date.now() + 10 * 60_000;
        this.frame = undefined;
        this.state = "human";
        return {
          state: this.state,
          epoch: this.epoch,
          expiresAt: this.expiresAt,
          ...page,
        };
      } catch (error) {
        if (
          bound &&
          stopped &&
          previous === "automation" &&
          error instanceof Error &&
          ["browser_page_unavailable", "browser_origin_mismatch"].includes(
            error.message,
          )
        ) {
          this.checkMutation();
          this.uncertainReason = undefined;
          this.state = "automation";
          throw error;
        }
        this.checkMutation();
        this.uncertainReason = stopped ? "stopped" : "stop";
        this.state = "uncertain";
        if (stopped) throw error;
        throw Error("browser_stop_uncertain");
      }
    }
    if (
      request.op === "release" &&
      this.state === "automation" &&
      this.lastRelease &&
      request.actorId === this.lastRelease.actorId &&
      request.leaseId === this.lastRelease.leaseId &&
      request.epoch === this.lastRelease.epoch
    )
      return this.lastRelease.result;
    if (
      (this.state !== "human" &&
        !(
          ["release", "completeRequest"].includes(request.op) &&
          this.state === "uncertain"
        )) ||
      request.actorId !== this.actorId ||
      request.leaseId !== this.leaseId ||
      request.epoch !== this.epoch
    )
      throw Error("browser_control_stale");
    if (request.op === "completeRequest") {
      // The trusted request owner has closed its private input channel before releasing.
      this.epoch = randomUUID();
      this.state = "automation";
      this.frame = undefined;
      return { state: this.state };
    }
    if (request.op === "release") {
      this.expireLease();
      this.uncertainReason ??= "stopped";
      this.state = "stopping";
      try {
        const page = await this.page(signal);
        this.checkMutation();
        if (
          page.origin !== this.origin ||
          request.origin !== page.origin ||
          page.targetId !== this.targetId
        )
          throw Error("browser_origin_mismatch");
        const epoch = this.epoch;
        this.epoch = randomUUID();
        this.state = "automation";
        this.uncertainReason = undefined;
        this.frame = undefined;
        const result = { state: this.state, epoch: this.epoch, ...page };
        this.lastRelease = {
          actorId: this.actorId,
          leaseId: this.leaseId,
          epoch,
          result,
        };
        return result;
      } catch (error) {
        this.checkMutation();
        this.state = "uncertain";
        throw error;
      }
    }
    if (Date.now() >= this.expiresAt) {
      this.expireLease();
      throw Error("browser_control_expired");
    }
    if (request.op === "renew") {
      const page = await this.page(signal);
      signal?.throwIfAborted();
      this.checkMutation();
      if (!this.heldBy(request.actorId, request.leaseId, request.epoch))
        throw Error(
          this.uncertainReason === "expired"
            ? "browser_control_expired"
            : "browser_control_stale",
        );
      if (page.origin !== this.origin || page.targetId !== this.targetId)
        throw Error("browser_origin_mismatch");
      this.expiresAt = Date.now() + 10 * 60_000;
      return {
        state: this.state,
        epoch: this.epoch,
        expiresAt: this.expiresAt,
        ...page,
      };
    }
    if (request.op === "confirmTarget") {
      const cdp = await this.connect(this.endpoint, signal);
      try {
        const { targetInfos } = await cdp.call("Target.getTargets");
        const target = targetInfos.find(
          (item: any) => item.type === "page" && item.targetId === request.targetId,
        );
        if (
          !target ||
          !/^https?:/.test(target.url) ||
          new URL(target.url).origin !== request.origin
        )
          throw Error("browser_target_changed");
        const { sessionId } = await cdp.call("Target.attachToTarget", {
          targetId: target.targetId,
          flatten: true,
        });
        try {
          const generation = JSON.stringify(
            (await cdp.call("Page.getFrameTree", {}, sessionId)).frameTree.frame,
          );
          if (
            !this.frame ||
            request.frameRevision !== this.frame.revision ||
            this.frame.generation !== generation ||
            Date.now() - this.frame.capturedAt > 30_000
          )
            throw Error("browser_frame_stale");
          this.targetId = target.targetId;
          this.origin = request.origin;
          this.frame = undefined;
          return { state: this.state, targetId: this.targetId, origin: this.origin };
        } finally {
          await cdp.call("Target.detachFromTarget", { sessionId });
        }
      } finally {
        cdp.close();
      }
    }
    const viewportRevision = this.viewportRevision;
    const cdp = await this.connect(this.endpoint, signal);
    try {
      const { targetInfos } = await cdp.call("Target.getTargets");
      const target = targetInfos.find(
        (item: any) =>
          item.type === "page" && item.targetId === (request.targetId ?? this.targetId),
      );
      if (!target || !/^https?:/.test(target.url))
        throw Error("browser_page_unavailable");
      const origin = new URL(target.url).origin;
      // Selecting another tab for an interactive frame explicitly ends the lease pin.
      if (request.op === "frame" && target.targetId !== this.targetId)
        this.bound = false;
      if (
        request.op !== "frame" &&
        (request.targetId !== target.targetId || request.origin !== origin)
      )
        throw Error("browser_target_changed");
      const { sessionId } = await cdp.call("Target.attachToTarget", {
        targetId: target.targetId,
        flatten: true,
      });
      const generation = async () =>
        JSON.stringify(
          (await cdp.call("Page.getFrameTree", {}, sessionId)).frameTree.frame,
        );
      const before = await generation();
      if (request.op === "frame") {
        const { data } = await cdp.call(
          "Page.captureScreenshot",
          { format: "jpeg", quality: 70 },
          sessionId,
        );
        const { cssVisualViewport } = await cdp.call(
          "Page.getLayoutMetrics",
          {},
          sessionId,
        );
        if (
          before !== (await generation()) ||
          this.viewportRevision !== viewportRevision
        )
          throw Error("browser_frame_stale");
        this.frame = {
          revision: randomUUID(),
          generation: before,
          capturedAt: Date.now(),
        };
        return {
          data,
          frameRevision: this.frame.revision,
          documentId: createHash("sha256").update(before).digest("hex"),
          targetId: target.targetId,
          origin,
          viewportWidth: cssVisualViewport.clientWidth,
          viewportHeight: cssVisualViewport.clientHeight,
        };
      }
      if (
        !this.frame ||
        request.frameRevision !== this.frame.revision ||
        this.frame.generation !== before ||
        Date.now() - this.frame.capturedAt > 30_000
      )
        throw Error("browser_frame_stale");
      this.frame = undefined;
      let inputStarted = false;
      const input = (...args: Parameters<typeof cdp.call>) => {
        if (!inputStarted && this.viewportRevision !== viewportRevision)
          throw Error("browser_frame_stale");
        inputStarted = true;
        return this.confirmMutation(signal, () => cdp.call(...args));
      };
      if (
        ["pointer", "scroll"].includes(request.op) &&
        Number.isFinite(request.x) &&
        Number.isFinite(request.y)
      ) {
        const { cssVisualViewport: viewport } = await cdp.call(
          "Page.getLayoutMetrics",
          {},
          sessionId,
        );
        if (
          request.x < 0 ||
          request.y < 0 ||
          request.x >= viewport.clientWidth ||
          request.y >= viewport.clientHeight
        )
          throw Error("browser_pointer_invalid");
        if (request.op === "scroll") {
          if (
            !Number.isFinite(request.deltaX) ||
            !Number.isFinite(request.deltaY) ||
            Math.abs(request.deltaX) > 2000 ||
            Math.abs(request.deltaY) > 2000
          )
            throw Error("browser_pointer_invalid");
          await input(
            "Input.dispatchMouseEvent",
            {
              type: "mouseWheel",
              x: request.x,
              y: request.y,
              deltaX: request.deltaX,
              deltaY: request.deltaY,
            },
            sessionId,
          );
        } else
          for (const type of ["mousePressed", "mouseReleased"])
            await input(
              "Input.dispatchMouseEvent",
              { type, x: request.x, y: request.y, button: "left", clickCount: 1 },
              sessionId,
            );
      } else if (request.op === "navigate") {
        if (typeof request.url !== "string" || request.url.length > 2048)
          throw Error("browser_navigation_invalid");
        const url = new URL(request.url);
        if (!["http:", "https:"].includes(url.protocol) || url.username || url.password)
          throw Error("browser_navigation_invalid");
        await input("Page.navigate", { url: url.href }, sessionId);
      } else if (request.op === "reload") {
        await input("Page.reload", {}, sessionId);
      } else if (
        request.op === "text" &&
        typeof request.text === "string" &&
        request.text.length <= 2000
      ) {
        await input("Input.insertText", { text: request.text }, sessionId);
      } else if (
        request.op === "key" &&
        [
          "Enter",
          "Tab",
          "Backspace",
          "Escape",
          "PageUp",
          "PageDown",
          "Back",
          "Forward",
          "Delete",
          "ArrowLeft",
          "ArrowRight",
          "ArrowUp",
          "ArrowDown",
          "Home",
          "End",
          "SelectAll",
        ].includes(request.key)
      ) {
        if (request.modifiers !== undefined && ![0, 8].includes(request.modifiers))
          throw Error("browser_human_operation_invalid");
        if (["Back", "Forward"].includes(request.key)) {
          const history = await cdp.call("Page.getNavigationHistory", {}, sessionId);
          const index = history.currentIndex + (request.key === "Back" ? -1 : 1);
          if (index >= 0 && index < history.entries.length)
            await input(
              "Page.navigateToHistoryEntry",
              { entryId: history.entries[index].id },
              sessionId,
            );
          return {};
        }
        for (const type of ["keyDown", "keyUp"])
          await input(
            "Input.dispatchKeyEvent",
            {
              type,
              key: request.key === "SelectAll" ? "a" : request.key,
              modifiers: request.key === "SelectAll" ? 2 : (request.modifiers ?? 0),
              windowsVirtualKeyCode: {
                Enter: 13,
                Tab: 9,
                Backspace: 8,
                Escape: 27,
                PageUp: 33,
                PageDown: 34,
                Delete: 46,
                ArrowLeft: 37,
                ArrowRight: 39,
                ArrowUp: 38,
                ArrowDown: 40,
                Home: 36,
                End: 35,
                SelectAll: 65,
              }[request.key],
            },
            sessionId,
          );
      } else throw Error("browser_human_operation_invalid");
      return {};
    } finally {
      cdp.close();
    }
  }
  private async verifiedPage(
    targetId: string | undefined,
    origin: string,
    signal?: AbortSignal,
  ) {
    const page = await this.page(signal, targetId);
    if (page.origin !== origin) throw Error("browser_origin_mismatch");
    return page;
  }
  private async page(signal?: AbortSignal, targetId = this.targetId) {
    const cdp = await this.connect(this.endpoint, signal);
    try {
      const { targetInfos } = await cdp.call("Target.getTargets");
      const target = targetInfos.find(
        (item: any) =>
          item.type === "page" &&
          (!targetId || item.targetId === targetId) &&
          /^https?:/.test(item.url),
      );
      if (!target || !/^https?:/.test(target.url))
        throw Error("browser_page_unavailable");
      return { targetId: target.targetId, origin: new URL(target.url).origin };
    } finally {
      cdp.close();
    }
  }
  private async stopTargets(signal?: AbortSignal, boundTargetId?: string) {
    const cdp = await this.connect(this.endpoint, signal);
    try {
      const { targetInfos } = await cdp.call("Target.getTargets");
      for (const target of targetInfos.filter((item: any) => item.type === "page")) {
        try {
          const { sessionId } = await cdp.call("Target.attachToTarget", {
            targetId: target.targetId,
            flatten: true,
          });
          try {
            await cdp.call("Runtime.terminateExecution", {}, sessionId);
            await cdp.call("Page.stopLoading", {}, sessionId);
          } finally {
            await cdp.call("Target.detachFromTarget", { sessionId });
          }
        } catch (error) {
          if (
            target.targetId !== boundTargetId ||
            !(error instanceof Error) ||
            error.message !== "browser_cdp_operation_failed"
          )
            throw error;
          // The binding check will report a closed tab after the other pages stop.
          const { targetInfos: current } = await cdp.call("Target.getTargets");
          if (current.some((item: any) => item.targetId === boundTargetId)) throw error;
        }
      }
    } finally {
      cdp.close();
    }
  }
}
