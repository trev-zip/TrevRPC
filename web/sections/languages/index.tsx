import { Code } from "$lib/code";
import { wikiPage } from "$lib/data/links";
import { Choice } from "$lib/ui/choice";
import { createDeferred, createSignal, Errored, Loading } from "solid-js";

import { Section } from "../section";
import {
  clients,
  examples,
  load,
  servers,
  type Client,
  type Example,
  type Server,
} from "./examples";

/** A file of an example, which stays on screen until the next one chosen has loaded. */
function File(props: { example: Example; file: string; label: string; class?: string }) {
  const snippet = createDeferred(() => load(props.example, props.file));
  return (
    <Errored
      fallback={
        <p class="text-sm text-foreground-subtle">
          The code didn't load. Reload the page to try again.
        </p>
      }
    >
      <Loading fallback={<div class={props.class} />}>
        <Code snippet={snippet()} label={props.label} class={props.class} />
      </Loading>
    </Errored>
  );
}

/**
 * One side of an example: the choice of its language, its program and that language's guide. Beside
 * each other, the sides share their rows, so that their programs line up however the choices wrap.
 */
function Side<T extends string>(props: {
  side: "Server" | "Client";
  example: Example;
  languages: readonly { value: T; label: string; file: string; guide: string }[];
  value: T;
  onChange: (value: T) => void;
}) {
  const language = () => props.languages.find(({ value }) => value === props.value)!;
  return (
    <div class="flex flex-col gap-3 lg:row-span-3 lg:grid lg:grid-rows-subgrid">
      <Choice
        legend={props.side}
        options={props.languages}
        value={props.value}
        onChange={props.onChange}
      />
      <File
        example={props.example}
        file={language().file}
        label={`${props.side} in ${language().label}`}
        class="max-h-[28rem] overflow-y-auto lg:h-[32rem] lg:max-h-none"
      />
      <a
        href={language().guide}
        class="self-start justify-self-start text-sm text-link hover:underline"
      >
        {language().label} guide
      </a>
    </div>
  );
}

export function Languages() {
  const [example, setExample] = createSignal<Example>("weather");
  const [server, setServer] = createSignal<Server>("go");
  const [client, setClient] = createSignal<Client>("typescript");

  return (
    <Section
      id="languages"
      eyebrow="Languages"
      title="Each side in the language it wants"
      aside={
        <>
          <Choice legend="Example" options={examples} value={example()} onChange={setExample} />
          <File
            example={example()}
            file={`${example()}.proto`}
            label="Protobuf service"
            class="md:h-[27rem]"
          />
        </>
      }
      visual={
        <div class="mx-auto grid w-full max-w-6xl grid-cols-[minmax(0,1fr)] gap-8 px-4 md:px-8 lg:grid-cols-2 lg:gap-x-6 lg:gap-y-3">
          <Side
            side="Server"
            example={example()}
            languages={servers}
            value={server()}
            onChange={setServer}
          />
          <Side
            side="Client"
            example={example()}
            languages={clients}
            value={client()}
            onChange={setClient}
          />
        </div>
      }
    >
      <p>
        One <code class="font-mono">.proto</code> file gives every language typed code of its own. A
        Go server can't tell whether Swift, Python or Elixir is calling: they all speak the same
        protocol, and TrevRPC's interop tests call its servers from the clients of other languages.
      </p>
      <p>
        Pick an example, then a language for each side. Beyond what is generated from the proto,
        this is all the code there is.
      </p>
      <p class="text-sm">
        TypeScript clients run in browsers and in Node.js. To serve browsers, turn on WebTransport
        in the server's options.{" "}
        <a href={wikiPage("WebTransport")} class="text-link hover:underline">
          WebTransport
        </a>
      </p>
    </Section>
  );
}
