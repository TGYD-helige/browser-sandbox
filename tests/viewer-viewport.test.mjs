import assert from "node:assert/strict";
import test from "node:test";
import { BrowserViewer, mapViewerPointer } from "../dist/viewer/browser-viewer.js";

test("mapViewerPointer maps 1:1 desktop coordinates accurately", () => {
  const point = mapViewerPointer({
    clientX: 640,
    clientY: 360,
    rect: { left: 0, top: 0, width: 1280, height: 720 },
    naturalWidth: 1280,
    naturalHeight: 720,
    viewportWidth: 1280,
    viewportHeight: 720,
  });
  assert.deepEqual(point, { x: 640, y: 360 });
});

test("mapViewerPointer accounts for top/bottom letterboxing in narrow panels", () => {
  const rect = { left: 20, top: 40, width: 640, height: 720 };
  const inside = mapViewerPointer({
    clientX: 20 + 320,
    clientY: 40 + 180 + 180,
    rect,
    naturalWidth: 1280,
    naturalHeight: 720,
    viewportWidth: 1280,
    viewportHeight: 720,
  });
  assert.deepEqual(inside, { x: 640, y: 360 });

  assert.equal(
    mapViewerPointer({
      clientX: 20 + 320,
      clientY: 40 + 50,
      rect,
      naturalWidth: 1280,
      naturalHeight: 720,
      viewportWidth: 1280,
      viewportHeight: 720,
    }),
    undefined,
  );
  assert.equal(
    mapViewerPointer({
      clientX: 20 + 320,
      clientY: 40 + 600,
      rect,
      naturalWidth: 1280,
      naturalHeight: 720,
      viewportWidth: 1280,
      viewportHeight: 720,
    }),
    undefined,
  );
});

test("mapViewerPointer accounts for left/right letterboxing in ultrawide panels", () => {
  const rect = { left: 0, top: 0, width: 1920, height: 720 };
  assert.deepEqual(
    mapViewerPointer({
      clientX: 320,
      clientY: 0,
      rect,
      naturalWidth: 1280,
      naturalHeight: 720,
      viewportWidth: 1280,
      viewportHeight: 720,
    }),
    { x: 0, y: 0 },
  );
  assert.equal(
    mapViewerPointer({
      clientX: 319,
      clientY: 360,
      rect,
      naturalWidth: 1280,
      naturalHeight: 720,
      viewportWidth: 1280,
      viewportHeight: 720,
    }),
    undefined,
  );
});

test("BrowserViewer.setViewport validates fit, follow, and fixed dimensions", () => {
  const viewer = new BrowserViewer();
  assert.doesNotThrow(() => viewer.setViewport("fit"));
  assert.doesNotThrow(() => viewer.setViewport("follow"));
  assert.doesNotThrow(() => viewer.setViewport({ width: 1280, height: 720 }));
  assert.throws(() => viewer.setViewport("stretch"), /Invalid viewer viewport/);
  assert.throws(
    () => viewer.setViewport({ width: 0, height: 720 }),
    /Invalid viewer viewport/,
  );
  assert.throws(
    () => viewer.setViewport({ width: 4000, height: 720 }),
    /Invalid viewer viewport/,
  );
});
