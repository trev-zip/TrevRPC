import { readFileSync } from "node:fs";

/** The tokens theme.css sets, by name (`--color-link`), as each of the site's themes has them. */
export type Tokens = Record<string, string>;

const css = readFileSync(new URL("../theme.css", import.meta.url), "utf8");
const [light = "", dark = ""] = css.split(":root.dark");

function declarations(block: string): Tokens {
  return Object.fromEntries(
    [...block.matchAll(/(--[\w-]+):\s*([^;]+);/g)].map((match) => [match[1]!, match[2]!.trim()]),
  );
}

/** What the dark theme sets itself; the page has the light theme's value of any other token. */
export const darkOverrides = declarations(dark);

export const themes: { light: Tokens; dark: Tokens } = {
  light: declarations(light),
  dark: { ...declarations(light), ...darkOverrides },
};
