import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";

import {
  comparisons,
  compression,
  datagrams,
  failover,
  firstCall,
  liveFrames,
  priority,
} from "./benchmarks";
import { wiki } from "./links";

/** A page of the wiki, from wiki/ in the repository. */
function page(name: string): string {
  return readFileSync(new URL(`../../../wiki/${name}.md`, import.meta.url), "utf8");
}

/** The anchor the wiki gives a heading. */
function slug(heading: string): string {
  return heading
    .toLowerCase()
    .replace(/[^a-z0-9 -]/g, "")
    .replace(/ /g, "-");
}

/**
 * The text a link into the wiki points at: the whole page, or with an anchor, its heading's section
 * up to the next heading of the same level or higher. Fails when the page or heading is gone.
 */
function section(source: string): string {
  const url = new URL(source);
  expect(source.startsWith(`${wiki}/`)).toBe(true);
  const text = page(url.pathname.split("/").pop()!);
  const anchor = url.hash.slice(1);
  if (!anchor) return text;

  const lines = text.split("\n");
  const start = lines.findIndex((line) => {
    const heading = line.match(/^(#+) (.*)$/);
    return heading !== null && slug(heading[2]!) === anchor;
  });
  expect(start, `a heading with the anchor #${anchor}`).not.toBe(-1);
  const level = lines[start]!.match(/^#+/)![0].length;
  const end = lines.findIndex(
    (line, index) => index > start && (line.match(/^(#+) /)?.[1]?.length ?? Infinity) <= level,
  );
  return lines.slice(start, end === -1 ? undefined : end).join("\n");
}

/** Whether `text` has `figure` in it as a whole number, not part of a longer one. */
function mentions(text: string, figure: string): boolean {
  const escaped = figure.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  return new RegExp(`(?<![\\d.,])${escaped}(?![\\d]|[.,]\\d)`).test(text);
}

/**
 * The Markdown tables in `text`, each as its rows, and each row as its cells by the heading of
 * their column.
 */
function tables(text: string): Record<string, string>[][] {
  const cells = (line: string) =>
    line
      .split("|")
      .slice(1, -1)
      .map((cell) => cell.trim());
  const found: Record<string, string>[][] = [];
  let heading: string[] | null = null;
  for (const line of text.split("\n")) {
    if (!line.startsWith("|")) {
      heading = null;
      continue;
    }
    if (heading === null) {
      heading = cells(line);
      found.push([]);
    } else if (!/^\|[\s:|-]+\|$/.test(line)) {
      const row = cells(line);
      found.at(-1)!.push(Object.fromEntries(heading.map((name, i) => [name, row[i] ?? ""])));
    }
  }
  return found;
}

/** A figure as the wiki writes it: with thousands separators, and `digits` decimals. */
function figure(value: number, digits = 0): string {
  return value.toLocaleString("en-US", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

/**
 * The site shows figures copied from the wiki's benchmarks. These check that each one is still in
 * the section of the wiki it links to, so that rerunning the benchmarks without updating the site
 * fails here instead of leaving it showing old numbers.
 */
describe("benchmark figures", () => {
  for (const comparison of comparisons) {
    it(`match the wiki for ${comparison.id}`, () => {
      const text = section(comparison.source);
      for (const lane of comparison.lanes) {
        expect(mentions(text, figure(lane.value)), `${lane.name}: ${lane.value}`).toBe(true);
      }
      // The figures its setup quotes, such as 5,678k, too.
      for (const quoted of comparison.setup.match(/\d[\d,]*k/g) ?? []) {
        expect(mentions(text, quoted.replace(/k$/, "")), quoted).toBe(true);
      }
    });
  }

  it("match the wiki for compression", () => {
    const text = section(compression.source);
    for (const lane of compression.wireBytes) {
      expect(mentions(text, figure(lane.value)), `${lane.name}: ${lane.value} B`).toBe(true);
    }
    for (const lane of compression.upload) {
      expect(mentions(text, figure(lane.value, 1)), `${lane.name}: ${lane.value}k`).toBe(true);
    }
  });

  it("match the wiki for datagrams", () => {
    const text = section(datagrams.source);
    for (const lane of datagrams.lanes) {
      expect(mentions(text, `${figure(lane.value)} ms`), `${lane.name}: ${lane.value} ms`).toBe(
        true,
      );
    }
  });

  it("match the wiki for first calls", () => {
    const rows = tables(section(firstCall.source)).flat();
    for (const lane of firstCall.lanes) {
      const cells = rows.filter((row) => Object.values(row)[0] === lane.row);
      expect(
        cells.map((row) => row[lane.column]),
        `${lane.name}: ${lane.value} ms in ${lane.row}, ${lane.column}`,
      ).toContain(figure(lane.value, 1));
    }
  });

  it("match the wiki for call priority", () => {
    // The table's cells are p50 / p99, and every lane's median is in the same row of one table.
    const medians = tables(section(priority.source))
      .flatMap((table) => table.filter((row) => Object.values(row)[0] === priority.row))
      .map((row) => priority.lanes.map((lane) => row[lane.column]?.split(" / ")[0]));
    const expected = priority.lanes.map((lane) => figure(lane.value));
    expect(medians, `a ${priority.row} row with medians ${expected.join(", ")}`).toContainEqual(
      expected,
    );
  });

  it("match the wiki for live frames", () => {
    const text = section(liveFrames.source);
    expect(text).toContain(liveFrames.droppableAge);
    expect(text).toContain(liveFrames.streamAge);
  });

  it("match the wiki for failover", () => {
    expect(section(failover.source)).toContain(`after ${failover.silent} seconds`);
  });
});
