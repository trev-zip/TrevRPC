import { readdirSync, readFileSync } from "node:fs";

import { contrast, textContrast } from "$lib/stage/color";
import { describe, expect, it } from "vitest";

import { themes, type Tokens } from "./vite/theme";

/** The site's components, which are the files that write text with Tailwind's classes. */
const components = readdirSync(new URL(".", import.meta.url), { recursive: true, encoding: "utf8" })
  .filter(
    (path) => /^(index|layout|sections|lib)\b.*\.tsx?$/.test(path) && !path.includes(".test."),
  )
  .map((path) => ({ path, source: readFileSync(new URL(path, import.meta.url), "utf8") }));

/** Every color the site gives text with a class, such as `foreground-subtle`, and the files that do. */
function textColors(): Map<string, string[]> {
  // The first words of the tokens, such as `foreground`, tell a color from a size such as text-sm.
  const families = new Set(
    Object.keys(themes.light).map((token) => token.replace("--color-", "").split("-")[0]!),
  );
  const colors = new Map<string, string[]>();
  for (const { path, source } of components) {
    for (const [, name] of source.matchAll(/\btext-([a-z]+(?:-[a-z]+)*)/g)) {
      if (families.has(name!.split("-")[0]!)) {
        colors.set(name!, [...(colors.get(name!) ?? []), path]);
      }
    }
  }
  return colors;
}

/** What text of a color is written on, where that isn't the page or a box on it. */
const fills: Record<string, string[]> = {
  "primary-foreground": ["primary", "primary-hover"],
  // Also on what a pointer is over: links in the header, and the secondary button.
  foreground: ["background", "surface", "fill-subtle"],
};
const layers = ["background", "surface"];

const color = (theme: Tokens, name: string) => {
  const value = theme[`--color-${name}`];
  if (!value) throw new Error(`theme.css sets no --color-${name}`);
  return value;
};

describe.each(["light", "dark"] as const)("the %s theme", (name) => {
  const theme = themes[name];

  it("gives the page's text a contrast of 4.5:1 or more", () => {
    const colors = textColors();
    expect([...colors.keys()]).toContain("foreground-subtle");
    for (const [text, paths] of colors) {
      for (const behind of fills[text] ?? layers) {
        const ratio = contrast(color(theme, text), color(theme, behind));
        expect(ratio, `${text} on ${behind}, in ${paths[0]}`).toBeGreaterThanOrEqual(textContrast);
      }
    }
  });
});
