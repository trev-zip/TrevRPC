import { describe, expect, it, vi } from "vitest";

import { recordingStage } from "../recording";
import { createMultipathScene } from "./scene";

// The browser's media queries and theme, which the stage reads as it loads, aren't here.
vi.mock("$lib/stage/motion", () => ({ reducedMotion: () => false }));
vi.mock("$lib/stage/palette", () => ({ palette: () => ({}), onPaletteChange: () => () => {} }));

describe("the multipath scene", () => {
  it.each([
    { width: 320, stretch: 1 },
    { width: 640, stretch: 1 },
    { width: 1920, stretch: 3 },
  ])(
    "gets every message across once, in order, there and back on a $width px stage",
    ({ width, stretch }) => {
      const stage = recordingStage(createMultipathScene(), { width, stretch });
      const statuses = new Set<string>();
      /** Where each message that arrived was last, whose height is that of its pipe. */
      const arrived = new Map<number, { x: number; y: number }>();
      // Three failures of Wi-Fi, and the returns to it.
      for (let t = 0; t < 40; t += 1 / 30) {
        stage.run(1 / 30);
        for (const { text, ball } of stage.draw().texts) {
          if (!ball) {
            statuses.add(text);
            continue;
          }
          // Those lost never get this far.
          if (ball.x <= width * 0.9) continue;
          const number = Number(text);
          const before = arrived.get(number);
          if (before) {
            // A message only moves on, so one behind where it was is a second copy.
            expect(ball.y, `the pipe message ${number} arrived through`).toBe(before.y);
            expect(ball.x, `message ${number} arrives once`).toBeGreaterThanOrEqual(before.x);
          }
          arrived.set(number, { x: ball.x, y: ball.y });
        }
      }
      expect([...statuses]).toEqual(
        expect.arrayContaining(["no answer", "given up", "works again", "open, standing by"]),
      );
      expect(arrived.size).toBeGreaterThan(60);
      expect([...arrived.keys()]).toEqual([...arrived.keys()].map((_, index) => index + 1));

      // Wi-Fi, the upper pipe, carries the call again after each failure.
      const pipes = [...arrived.values()].map(({ y }) => y);
      const turns = pipes.filter((pipe, index) => pipe !== pipes[index - 1]);
      const [wifi, mobile] = [Math.min(...pipes), Math.max(...pipes)];
      // On a wide stage the first failure comes before anything has got past it on Wi-Fi.
      const failover = turns.indexOf(mobile);
      expect(turns.slice(failover, failover + 4)).toEqual([mobile, wifi, mobile, wifi]);
    },
  );

  it("carries the call over mobile data in the still frame that a stage starts with", () => {
    const stage = recordingStage(createMultipathScene(), { width: 640 });
    stage.prewarm();
    expect(stage.labels()).toEqual(expect.arrayContaining(["given up", "carrying the call"]));
    expect(stage.labels()).not.toContain("open, standing by");
  });
});
