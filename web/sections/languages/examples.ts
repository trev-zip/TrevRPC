import type { Snippet } from "$lib/code";
import { repository, wikiPage } from "$lib/data/links";

/** The services the section has examples of, in `examples/<id>/<id>.proto`. */
export const examples = [
  { value: "weather", label: "Weather" },
  { value: "countdown", label: "Countdown" },
  { value: "parrot", label: "Talking parrot" },
] as const;

export type Example = (typeof examples)[number]["value"];

type Language = {
  value: string;
  label: string;
  /** Its program's file in each example's directory. */
  file: string;
  guide: string;
};

const guides = {
  go: wikiPage("Go-Guide"),
  rust: wikiPage("Rust-Guide"),
  typescript: wikiPage("JavaScript-Guide"),
  python: wikiPage("Python-Guide"),
  kotlin: wikiPage("Kotlin-Guide"),
  swift: `${repository}/src/branch/main/trevrpc-swift`,
  erlang: wikiPage("Erlang-Guide"),
  gleam: wikiPage("Erlang-Guide", "gleam"),
  elixir: wikiPage("Erlang-Guide", "elixir"),
  nim: `${repository}/src/branch/main/trevrpc-nim`,
};

export const servers = [
  { value: "go", label: "Go", file: "server.go", guide: guides.go },
  { value: "rust", label: "Rust", file: "server.rs", guide: guides.rust },
  { value: "typescript", label: "TypeScript", file: "server.ts", guide: guides.typescript },
  { value: "erlang", label: "Erlang", file: "server.erl", guide: guides.erlang },
  { value: "elixir", label: "Elixir", file: "server.ex", guide: guides.elixir },
  { value: "gleam", label: "Gleam", file: "server.gleam", guide: guides.gleam },
  { value: "nim", label: "Nim", file: "server.nim", guide: guides.nim },
] as const satisfies Language[];

export const clients = [
  { value: "typescript", label: "TypeScript", file: "client.ts", guide: guides.typescript },
  { value: "swift", label: "Swift", file: "client.swift", guide: guides.swift },
  { value: "kotlin", label: "Kotlin", file: "Client.kt", guide: guides.kotlin },
  { value: "python", label: "Python", file: "client.py", guide: guides.python },
  { value: "go", label: "Go", file: "client.go", guide: guides.go },
  { value: "rust", label: "Rust", file: "client.rs", guide: guides.rust },
  { value: "erlang", label: "Erlang", file: "client.erl", guide: guides.erlang },
  { value: "elixir", label: "Elixir", file: "client.exs", guide: guides.elixir },
  { value: "gleam", label: "Gleam", file: "client.gleam", guide: guides.gleam },
  { value: "nim", label: "Nim", file: "client.nim", guide: guides.nim },
] as const satisfies Language[];

export type Server = (typeof servers)[number]["value"];
export type Client = (typeof clients)[number]["value"];

/** Every example's files, each loaded once it is shown, so that the page doesn't start with them all. */
const files = import.meta.glob<Snippet>("./examples/*/*", {
  query: "?highlight",
  import: "default",
});

/** The files there are, as `<example>/<file>`. */
export const paths = Object.keys(files).map((path) => path.replace("./examples/", ""));

/** Loads a file of an example, highlighted. */
export async function load(example: Example, file: string): Promise<Snippet> {
  const read = files[`./examples/${example}/${file}`];
  if (!read) throw new Error(`there is no ${file} in the ${example} example`);
  return read();
}
