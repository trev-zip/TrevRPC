import { readFileSync } from "node:fs";

import { expect, it } from "vitest";

import { clients, examples, load, paths, servers } from "./examples";

/** The text of a file of an example, by its path in `examples`. */
function read(path: string): string {
  return readFileSync(new URL(`./examples/${path}`, import.meta.url), "utf8");
}

it("has every example's proto and its program in every language, and no other files", () => {
  const programs = [...servers, ...clients].map((language) => language.file);
  const expected = examples.flatMap(({ value }) =>
    [`${value}.proto`, ...programs].map((file) => `${value}/${file}`),
  );
  expect(paths.toSorted()).toEqual(expected.toSorted());
});

it("keeps every line within the 60 columns that the section shows side by side", () => {
  for (const path of paths) {
    // The column beside the text is narrower.
    const width = path.endsWith(".proto") ? 48 : 60;
    for (const line of read(path).split("\n")) {
      const columns = line.replaceAll("\t", "    ").length;
      expect(columns, `${path}: ${line}`).toBeLessThanOrEqual(width);
    }
  }
});

// The first file loaded starts the highlighter, which takes seconds on a busy machine.
it("loads the file it is asked for", { timeout: 60_000 }, async () => {
  const { lines } = await load("weather", "weather.proto");
  const text = lines.map((line) => line.map((token) => token.content).join("")).join("\n");
  expect(`${text}\n`).toBe(read("weather/weather.proto"));
  await expect(load("weather", "client.cobol")).rejects.toThrow("there is no client.cobol");
});
