import { createUniqueId, For } from "solid-js";

export type Option<T extends string> = { value: T; label: string };

type ChoiceProps<T extends string> = {
  /** What is chosen, above the options. */
  legend: string;
  options: readonly Option<T>[];
  value: T;
  onChange: (value: T) => void;
};

/** One of several options, as a row of pills that wraps: radio buttons, which the arrow keys move between. */
export function Choice<T extends string>(props: ChoiceProps<T>) {
  const name = createUniqueId();
  return (
    <fieldset class="flex flex-col gap-2">
      <legend class="mb-2 text-xs font-semibold tracking-widest text-foreground-subtle uppercase">
        {props.legend}
      </legend>
      <div class="flex flex-wrap gap-1.5">
        <For each={props.options}>
          {(option) => (
            <label class="relative cursor-pointer rounded-full border border-line-subtle bg-surface px-3 py-1 text-sm font-medium text-foreground-subtle transition-colors hover:border-line-strong hover:text-foreground has-checked:border-primary has-checked:bg-primary has-checked:text-primary-foreground has-focus-visible:outline-2 has-focus-visible:outline-offset-2 has-focus-visible:outline-ring">
              <input
                type="radio"
                class="sr-only"
                name={name}
                value={option.value}
                checked={props.value === option.value}
                onChange={() => props.onChange(option.value)}
              />
              {option.label}
            </label>
          )}
        </For>
      </div>
    </fieldset>
  );
}
