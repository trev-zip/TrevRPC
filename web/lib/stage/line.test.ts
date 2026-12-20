import { describe, expect, it } from "vitest";

import { gap, QueuedLine } from "./line";

/** Places `keys` front first, each with a radius of 5, all headed for `target`. */
function place(line: QueuedLine, keys: string[], target = 100) {
  return keys.map((key) => line.place(key, target, 5));
}

describe("QueuedLine", () => {
  it("stops each message behind the one ahead of it, and behind the front", () => {
    const line = new QueuedLine();
    line.frame(0, 100, 50);
    // Each is its radius and the gap behind the back of the one ahead: 5 + 3 + 5 apart.
    expect(gap).toBe(3);
    expect(place(line, ["a", "b", "c"])).toEqual([42, 29, 16]);
    expect(line.back).toBe(11);
  });

  it("glides forward no faster than half again as fast as messages cross", () => {
    const line = new QueuedLine();
    line.frame(0, 100);
    place(line, ["a", "b"], 0);

    // The one ahead leaves, so "b" may move up to "a"'s place, 13 ahead, at 150 a second.
    line.frame(0.05, 100);
    expect(place(line, ["b"], 0)).toEqual([-13 + 7.5]);
    line.frame(0.1, 100);
    expect(place(line, ["b"], 0)).toEqual([0]);
  });

  it("goes back to a place behind at once, as one that catches up stops", () => {
    const line = new QueuedLine();
    line.frame(0, 100);
    place(line, ["a"], 50);
    line.frame(0.05, 100, 20);
    expect(place(line, ["a"], 50)).toEqual([20 - gap - 5]);
  });

  it("jumps to its place after a pause", () => {
    const line = new QueuedLine();
    line.frame(0, 100);
    place(line, ["a", "b"], 0);
    line.frame(1, 100);
    expect(place(line, ["b"], 0)).toEqual([0]);
  });

  it("starts a message that joins the line behind where its back was, and glides it on", () => {
    const line = new QueuedLine();
    line.frame(0, 100, 0);
    place(line, ["a", "b"]);
    // The line's back was at -26; "a" leaves as "c" joins, whose place is behind "b" at -26 - 3 - 5.
    line.frame(0.02, 100, 0);
    const [b, c] = place(line, ["b", "c"]);
    expect(b).toBeCloseTo(-21 + 3);
    expect(c).toBeCloseTo(-34 + 3);
  });

  it("starts where it is placed when it joins a line that wasn't drawn a moment ago", () => {
    const line = new QueuedLine();
    line.frame(0, 100, 0);
    expect(place(line, ["a"])).toEqual([-8]);
    line.frame(5, 100, 0);
    expect(place(line, ["b", "c"])).toEqual([-8, -21]);
  });

  it("keeps a value for the next frame only", () => {
    const line = new QueuedLine();
    line.frame(0, 100);
    line.keep("start", 7);
    line.frame(0.01, 100);
    expect(line.was("start")).toBe(7);
    line.frame(0.02, 100);
    expect(line.was("start")).toBeUndefined();
  });
});
