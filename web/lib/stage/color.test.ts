import { describe, expect, it } from "vitest";

import { contrast, mix } from "./color";

describe("contrast", () => {
  it("is WCAG's ratio, whichever color comes first", () => {
    expect(contrast("#000000", "#ffffff")).toBeCloseTo(21);
    expect(contrast("#ffffff", "#000000")).toBeCloseTo(21);
    expect(contrast("#767676", "#ffffff")).toBeCloseTo(4.54, 2);
    expect(contrast("#336699", "#336699")).toBe(1);
  });
});

describe("mix", () => {
  it("blends two colors channel by channel", () => {
    expect(mix("#000000", "#ffffff", 0)).toBe("#000000");
    expect(mix("#000000", "#ffffff", 1)).toBe("#ffffff");
    expect(mix("#102030", "#305070", 0.5)).toBe("#203850");
  });

  it("clamps the amount", () => {
    expect(mix("#102030", "#305070", -1)).toBe("#102030");
    expect(mix("#102030", "#305070", 2)).toBe("#305070");
  });
});
