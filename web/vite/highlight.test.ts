import { describe, expect, it } from "vitest";

import { contrast, textContrast } from "../lib/stage/color";
import { highlight, legible } from "./highlight";
import { themes } from "./theme";

describe("highlight", () => {
  it("keeps the code as it was, line by line", async () => {
    const code = "service Greeter {\n  rpc Say(Hi) returns (Hello);\n}";
    const snippet = await highlight(code, "proto");

    expect(snippet.lang).toBe("proto");
    expect(snippet.lines.map((line) => line.map((token) => token.content).join(""))).toEqual(
      code.split("\n"),
    );
  });

  it("gives each token both themes' colors as variables", async () => {
    const snippet = await highlight(
      "service Greeter {\n  rpc Say(Hi) returns (Hello);\n}",
      "proto",
    );
    const keyword = snippet.lines[1]!.find((token) => token.content === "rpc");

    expect(keyword?.style).toMatchObject({
      "--shiki-light": expect.stringMatching(/^#/),
      "--shiki-dark": expect.stringMatching(/^#/),
    });
    expect(keyword?.style["--shiki-light"]).not.toBe(keyword?.style["--shiki-dark"]);
  });

  it("gives every token a legible color on the box it is in", async () => {
    // Keywords, types, strings, numbers, comments and operators, whose Latte colors are too light.
    const code = `// Says hello.
message Hi {
  string name = 1 [(buf.validate.field).string.min_len = 1, deprecated = true];
}`;
    for (const token of (await highlight(code, "proto")).lines.flat()) {
      for (const theme of ["light", "dark"] as const) {
        const color = token.style[`--shiki-${theme}`]!;
        expect(
          contrast(color, themes[theme]["--color-surface"]!),
          `${token.content}: ${color} on the ${theme} surface`,
        ).toBeGreaterThanOrEqual(textContrast);
      }
    }
  });
});

describe("legible", () => {
  it("keeps a color that already reads", () => {
    expect(legible("#4c4f69", "#e6e9ef")).toBe("#4c4f69");
    expect(legible("#CDD6F4", "#181825")).toBe("#CDD6F4");
  });

  it("darkens a color on a light background, and lightens it on a dark one", () => {
    expect(contrast(legible("#df8e1d", "#e6e9ef"), "#000000")).toBeLessThan(
      contrast("#df8e1d", "#000000"),
    );
    expect(contrast(legible("#45475a", "#181825"), "#000000")).toBeGreaterThan(
      contrast("#45475a", "#000000"),
    );
  });
});
