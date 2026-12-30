import { expect, it } from "vitest";

import { indentation } from "./code";

it("measures a line's indentation in spaces and tabs, across its tokens", () => {
  const line = (...contents: string[]) => contents.map((content) => ({ content, style: {} }));
  expect(indentation(line())).toBe(0);
  expect(indentation(line("func", " main"))).toBe(0);
  expect(indentation(line("  returns", " (Forecast)"))).toBe(2);
  expect(indentation(line("\t\t", "print", '("  two  ")'))).toBe(8);
  expect(indentation(line("  ", "  spaces"))).toBe(4);
});
