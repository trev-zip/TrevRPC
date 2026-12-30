import { comparisons } from "$lib/data/benchmarks";
import type { Palette, Scene } from "$lib/stage";
import { contrast, textContrast } from "$lib/stage/color";
import { bandColor } from "$lib/stage/draw";
import { tokens } from "$lib/stage/tokens";
import { describe, expect, it, vi } from "vitest";

import { themes } from "../vite/theme";
import { createCallsScene } from "./calls/scene";
import { createCompressionScene } from "./compression/scene";
import { createDatagramsScene } from "./datagrams/scene";
import { createDroppableScene } from "./droppable/scene";
import { createFallbackScene } from "./fallback/scene";
import { createFirstCallScene } from "./first-call/scene";
import { createHeroScene } from "./hero/scene";
import { createLossScene } from "./loss/scene";
import { createMultipathScene } from "./multipath/scene";
import { createPriorityScene } from "./priority/scene";
import { recordingStage, type Ball, type DrawnText } from "./recording";
import { createSpeedScene } from "./speed/scene";
import { createValidationScene } from "./validation/scene";

// The browser's media queries and theme, which the stage reads as it loads, aren't here.
vi.mock("$lib/stage/motion", () => ({ reducedMotion: () => false }));
vi.mock("$lib/stage/palette", () => ({ palette: () => ({}), onPaletteChange: () => () => {} }));

const scenes: Record<string, () => Scene> = {
  hero: createHeroScene,
  calls: createCallsScene,
  loss: createLossScene,
  fallback: createFallbackScene,
  multipath: createMultipathScene,
  "first-call": createFirstCallScene,
  compression: createCompressionScene,
  droppable: createDroppableScene,
  datagrams: createDatagramsScene,
  priority: createPriorityScene,
  validation: createValidationScene,
  speed: () => createSpeedScene(comparisons[0]!),
};

/** The colors a theme's stages draw with, which a page reads from its styles. */
function stagePalette(theme: "light" | "dark"): Palette {
  return Object.fromEntries(
    Object.entries(tokens).map(([name, token]) => [name, themes[theme][token]!]),
  ) as Palette;
}

describe.each(["light", "dark"] as const)("text on a stage in the %s theme", (theme) => {
  const palette = stagePalette(theme);

  it.each(Object.keys(scenes))("reads in %s", (name) => {
    const stage = recordingStage(scenes[name]!(), { width: 640, palette });
    // Long enough for each scene to show all it says: the longest goes round in 16 s.
    const seen = new Map<string, number>();
    for (let t = 0; t < 20; t += 0.2) {
      stage.run(0.2);
      for (const drawn of stage.draw().texts) {
        const behind = drawn.ball?.fill ?? bandColor(palette);
        const kind = drawn.ball ? "a ball's label" : drawn.text.replace(/[\d.,]+/g, "#");
        seen.set(`${kind}: ${drawn.color} on ${behind}`, contrast(drawn.color, behind));
      }
    }
    expect(seen.size).toBeGreaterThan(0);
    expect([...seen].filter(([, ratio]) => ratio < textContrast)).toEqual([]);
  });
});

describe("a dropped frame", () => {
  const overlaps = (ball: Ball, text: DrawnText) => {
    const x = Math.max(text.left, Math.min(ball.x, text.right));
    const y = Math.max(text.top, Math.min(ball.y, text.bottom));
    return Math.hypot(ball.x - x, ball.y - y) < ball.radius;
  };

  // The stage's heights are the ones its section gives it.
  it.each([
    { width: 320, height: 352 },
    { width: 360, height: 352 },
    { width: 414, height: 352 },
    { width: 640, height: 352 },
    { width: 768, height: 384 },
    { width: 1024, height: 384 },
    { width: 1440, height: 384 },
    { width: 1920, height: 384 },
  ])("falls clear of the labels on a $width px stage", ({ width, height }) => {
    const stretch = Math.max(1, width / 640);
    const stage = recordingStage(createDroppableScene(), { width, height, stretch });
    let dropped = 0;
    const hit = new Set<string>();
    // The link congests from 2 s to 7.5 s, stretched or not.
    for (let t = 0; t < 20; t += 1 / 30) {
      stage.run(1 / 30);
      const { texts, balls } = stage.draw();
      const labels = texts.filter((text) => text.ball === null);
      for (const text of labels) {
        // A label off the stage's sides would be cut off.
        expect(text.left, text.text).toBeGreaterThanOrEqual(0);
        expect(text.right, text.text).toBeLessThanOrEqual(width);
      }
      for (const ball of balls) {
        if (ball.alpha < 1) dropped++;
        for (const text of labels) if (overlaps(ball, text)) hit.add(text.text);
      }
    }
    expect(dropped).toBeGreaterThan(0);
    expect([...hit]).toEqual([]);
  });
});
