import { readFile } from "node:fs/promises";
import { extname } from "node:path";

import { createHighlighter, type BundledLanguage, type Highlighter } from "shiki";
import type { Plugin } from "vite";

import type { Snippet } from "../lib/code/snippet";
import { contrast, mix, textContrast } from "../lib/stage/color.ts";
import { themes as siteThemes } from "./theme.ts";

/** The languages snippets are written in, by their files' extensions. */
export const languages: Record<string, BundledLanguage> = {
  ".proto": "proto",
  ".go": "go",
  ".rs": "rust",
  ".ts": "typescript",
  ".js": "javascript",
  ".kt": "kotlin",
  ".kts": "kotlin",
  ".py": "python",
  ".swift": "swift",
  ".erl": "erlang",
  ".ex": "elixir",
  ".exs": "elixir",
  ".gleam": "gleam",
  ".nim": "nim",
  ".toml": "toml",
  // Commands to type, rather than scripts: .sh files are shellchecked as scripts.
  ".shell": "shellscript",
};

/** The site's own themes: Catppuccin Latte and Mocha, as in theme.css. */
const codeThemes = { light: "catppuccin-latte", dark: "catppuccin-mocha" } as const;

/**
 * `color`, or the nearest shade of it that reads as text on `background`: darker on a light
 * background and lighter on a dark one. Latte's accents are too light for text this small.
 */
export function legible(color: string, background: string): string {
  const end =
    contrast("#000000", background) > contrast("#ffffff", background) ? "#000000" : "#ffffff";
  for (let t = 0; t < 1; t += 0.02) {
    const shade = mix(color, end, t);
    if (contrast(shade, background) >= textContrast) return t === 0 ? color : shade;
  }
  return end;
}

/** A token's style with both themes' colors legible on the surface that lib/code's box is. */
function legibleStyle(style: Record<string, string>): Record<string, string> {
  const result = { ...style };
  for (const theme of ["light", "dark"] as const) {
    const color = style[`--shiki-${theme}`];
    if (color) {
      result[`--shiki-${theme}`] = legible(color, siteThemes[theme]["--color-surface"]!);
    }
  }
  return result;
}

let highlighter: Promise<Highlighter> | undefined;

/** Highlights `code` as `lang` in both themes. */
export async function highlight(code: string, lang: BundledLanguage): Promise<Snippet> {
  highlighter ??= createHighlighter({
    themes: Object.values(codeThemes),
    langs: Object.values(languages),
  });
  const { tokens } = (await highlighter).codeToTokens(code, {
    lang,
    themes: codeThemes,
    defaultColor: false,
  });
  return {
    lang,
    lines: tokens.map((line) =>
      line.map((token) => ({ content: token.content, style: legibleStyle(token.htmlStyle ?? {}) })),
    ),
  };
}

/**
 * Highlights a file imported with `?highlight` when the site is built, so that the page gets its
 * tokens and none of the highlighter. The language comes from the file's extension.
 */
export function highlightPlugin(): Plugin {
  return {
    name: "highlight",
    async load(id) {
      const [path, query] = id.split("?");
      if (query !== "highlight" || !path) return null;
      const lang = languages[extname(path)];
      if (!lang) this.error(`no language to highlight ${extname(path)} files as`);
      this.addWatchFile(path);
      const code = (await readFile(path, "utf8")).replace(/\n$/, "");
      return `export default ${JSON.stringify(await highlight(code, lang))};`;
    },
  };
}
