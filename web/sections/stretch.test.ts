import type { Palette, Scene, View } from "$lib/stage";
import { describe, expect, it, vi } from "vitest";

import { createFallbackScene } from "./fallback/scene";
import { createFirstCallScene } from "./first-call/scene";
import { createHeroScene } from "./hero/scene";
import { createPriorityScene } from "./priority/scene";

// The browser's media queries and theme, which the stage reads as it loads, aren't here.
vi.mock("$lib/stage/motion", () => ({ reducedMotion: () => false }));
vi.mock("$lib/stage/palette", () => ({ palette: () => ({}), onPaletteChange: () => () => {} }));

/** A stage `width` wide whose canvas keeps only the text drawn on it, as the scene's labels. */
function recordingStage(scene: Scene, width: number, stretch: number) {
  const texts: string[] = [];
  const state: Record<string | symbol, unknown> = {};
  const ctx = new Proxy(state, {
    get: (target, key) => {
      if (key === "fillText") return (text: string) => texts.push(text);
      if (key === "measureText") return () => ({ width: 0 });
      return key in target ? target[key] : () => {};
    },
    set: (target, key, value) => {
      target[key] = value;
      return true;
    },
  }) as unknown as CanvasRenderingContext2D;
  const palette = new Proxy({}, { get: () => "#808080" }) as Palette;
  const view: View = { ctx, width, height: 400, ratio: 1, palette };
  // As a stage does: the stretch for its width, then a first draw for the scene to learn its size.
  scene.stretch?.(stretch);
  scene.draw(view);
  let now = 0;
  return {
    /** Runs the scene for `seconds` in frames of a 60 Hz screen. */
    run(seconds: number) {
      for (const end = now + seconds; now < end - 1e-9; now += 1 / 60) scene.step(1 / 60);
    },
    /** The text the scene draws now. */
    labels() {
      texts.length = 0;
      scene.draw(view);
      return [...texts];
    },
  };
}

/** The labels a scene shows over `seconds`, sampled four times a second, each once in order. */
function labelsOver(stage: ReturnType<typeof recordingStage>, seconds: number, pick: RegExp) {
  const seen: string[] = [];
  for (let t = 0; t < seconds; t += 0.25) {
    stage.run(0.25);
    for (const label of stage.labels()) {
      if (pick.test(label) && !seen.includes(label)) seen.push(label);
    }
  }
  return seen;
}

describe("recordingStage", () => {
  it("records the labels a scene draws, and runs it", () => {
    const stage = recordingStage(createHeroScene(), 1000, 1);
    expect(stage.labels()).toEqual(["One QUIC connection, many streams", "← Client", "Server →"]);
    stage.run(0.5);
    expect(stage.labels()).toEqual(["One QUIC connection, many streams", "← Client", "Server →"]);
  });

  it("samples each label once, in the order it first shows", () => {
    const stage = recordingStage(createFirstCallScene(), 600, 1);
    const clock = labelsOver(stage, 1.5, /^\d+ ms$/).map((label) => Number.parseInt(label));
    expect(clock[0]).toBe(0);
    expect(clock.length).toBeGreaterThan(3);
    // A clock that only goes up shows each of its labels once.
    clock.slice(1).forEach((ms, index) => expect(ms).toBeGreaterThan(clock[index]!));
  });
});

describe("a stretched stage", () => {
  const status = /^(connected|no answer|not needed|starts if)/;

  it("races the fallback right behind QUIC, which wins on an open network", () => {
    // At a stretch of 3 a handshake takes 3.3 s to cross, and the fallback starts at 0.9 s.
    const stage = recordingStage(createFallbackScene(), 1920, 3);
    stage.run(0.5);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([
      "starts if QUIC isn't ready soon",
      "starts if QUIC isn't ready soon",
    ]);
    stage.run(2);
    expect(stage.labels().filter((label) => status.test(label))).toEqual(["no answer"]);
    stage.run(1.1);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([
      "connected: carrying the calls",
      "not needed",
      "no answer",
    ]);
  });

  it("delays the fallback by the stretch that comes after an attempt starts", () => {
    // Stretched at 0.2 s, before the 0.3 s it was first set for, the fallback starts at 0.9 s.
    const fallback = createFallbackScene();
    const stage = recordingStage(fallback, 1920, 1);
    stage.run(0.2);
    fallback.stretch!(3);
    stage.run(0.6);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([
      "starts if QUIC isn't ready soon",
      "starts if QUIC isn't ready soon",
    ]);
    stage.run(0.2);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([]);
  });

  it("falls back where UDP is blocked", () => {
    // Behind the firewall, the fallback's handshake, which left at 0.9 s, connects at 4.2 s.
    const stage = recordingStage(createFallbackScene(), 1920, 3);
    stage.run(4);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([
      "connected: carrying the calls",
      "not needed",
      "no answer",
    ]);
    stage.run(0.4);
    expect(stage.labels().filter((label) => status.test(label))).toEqual([
      "connected: carrying the calls",
      "not needed",
      "no answer",
      "connected: carrying the calls",
    ]);
  });

  it("answers the first call in as many round trips, and as many ms, as an unstretched one", () => {
    const answers = /^answered in/;
    // Every client is answered within four round trips: 6.4 s unstretched, 18.4 s at 3.
    const plain = labelsOver(recordingStage(createFirstCallScene(), 600, 1), 7.5, answers);
    const stretched = labelsOver(recordingStage(createFirstCallScene(), 1920, 3), 19.5, answers);
    expect(plain).toEqual([
      "answered in 100 ms: 1 round trip",
      "answered in 200 ms: 2 round trips",
      "answered in 300 ms: 3 round trips",
      "answered in 400 ms: 4 round trips",
    ]);
    expect(stretched).toEqual(plain);
  });

  it("answers each call before the next, in the time an unstretched one takes", () => {
    const answers = /^Save answered/;
    const seconds = (labels: string[]) =>
      labels.slice(0, 2).map((label) => Number.parseFloat(label.replace(/^\D+/, "")));
    // The first call is made at 3 s, and answered by 7.9 s unstretched and 17.6 s at 3.
    const plain = seconds(labelsOver(recordingStage(createPriorityScene(), 600, 1), 8, answers));
    const stage = recordingStage(createPriorityScene(), 1920, 3);
    const stretched = seconds(labelsOver(stage, 18, answers));
    // The crossings, 4.8 s, and the turns the call's pieces take to go in, at 0.4 s a turn: 3.5
    // with the backup at urgency 7, and 6.5 taking turns with it.
    expect(plain).toEqual([6.2, 7.4]);
    expect(stretched).toEqual(plain);

    // The next call, at 22.4 s at a stretch of 3, is answered too.
    const statuses: string[] = [];
    for (let t = 0; t < 20; t += 0.25) {
      stage.run(0.25);
      statuses.push(stage.labels().find((label) => label.startsWith("Save"))!);
    }
    const next = statuses.findIndex((label) => !answers.test(label));
    expect(next).toBeGreaterThanOrEqual(0);
    expect(statuses.slice(next).some((label) => answers.test(label))).toBe(true);
  });
});
