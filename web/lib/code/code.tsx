import { For } from "solid-js";

import type { Snippet, Token } from "./snippet";

/** How many columns further in than its line a wrapped line goes on. */
const hang = 4;
/** The columns a tab takes, as Tailwind's `tab-size`. */
const tab = 4;

/** The columns that a line is indented by. */
export function indentation(line: Token[]): number {
  let columns = 0;
  for (const character of line.map((token) => token.content).join("")) {
    if (character === " ") columns++;
    else if (character === "\t") columns += tab;
    else break;
  }
  return columns;
}

type CodeProps = {
  snippet: Snippet;
  class?: string;
  /** What the code is, for a box that `class` makes scroll, which the keyboard then reaches too. */
  label?: string;
};

/**
 * A highlighted snippet in a box. A line too long for it wraps, and goes on further in than its own
 * start, so that the code keeps its shape however narrow the box is.
 */
export function Code(props: CodeProps) {
  return (
    <pre
      role={props.label ? "region" : undefined}
      aria-label={props.label}
      tabindex={props.label ? 0 : undefined}
      class={[
        "shiki rounded-xl border border-line-subtle bg-surface p-3 font-mono text-xs leading-relaxed whitespace-pre-wrap focus-visible:outline-2 focus-visible:outline-ring",
        props.class,
      ]}
    >
      <code>
        <For each={props.snippet.lines}>
          {(line) => (
            <span class="line" style={{ "--hang": `${indentation(line) + hang}ch` }}>
              <For each={line}>{(token) => <span style={token.style}>{token.content}</span>}</For>
              {"\n"}
            </span>
          )}
        </For>
      </code>
    </pre>
  );
}
