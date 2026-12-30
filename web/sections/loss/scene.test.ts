import { describe, expect, it, vi } from "vitest";

import { createDatagramsScene } from "../datagrams/scene";
import { recordingStage } from "../recording";
import { createLossScene } from "./scene";

// The browser's media queries and theme, which the stage reads as it loads, aren't here.
vi.mock("$lib/stage/motion", () => ({ reducedMotion: () => false }));
vi.mock("$lib/stage/palette", () => ({ palette: () => ({}), onPaletteChange: () => () => {} }));

describe("the still frame a stage starts with", () => {
  const waiting = /^\d+ arrived, waiting for the lost one$/;

  it.each([320, 640, 960, 1280, 1920, 2560])("shows stacks on a %i px stage", (width) => {
    const still = (scene: ReturnType<typeof createLossScene>) => {
      const stage = recordingStage(scene, { width, stretch: Math.max(1, width / 640) });
      stage.prewarm();
      return stage.labels().filter((label) => waiting.test(label));
    };
    // Over TCP and over QUIC, and on the stream but not for the datagrams.
    expect(still(createLossScene())).toHaveLength(2);
    expect(still(createDatagramsScene())).toHaveLength(1);
  });
});
