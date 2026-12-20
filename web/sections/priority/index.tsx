import { Code } from "$lib/code";
import { priority } from "$lib/data/benchmarks";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Figures, Section } from "../section";
import photos from "./photos.proto?highlight";
import { createPriorityScene } from "./scene";

export function Priority() {
  return (
    <Section
      id="priority"
      eyebrow="Call priority"
      title="Background work waits its turn"
      aside={
        <>
          <Code snippet={photos} />
          <Figures
            figures={priority.lanes.map((lane) => ({
              label: lane.name,
              value: `${lane.value} ${priority.unit}`,
              trevrpc: lane.trevrpc,
            }))}
            caption="Median round trip of a 64 KiB message from TrevRPC's Go client to its server over QUIC, on a 20 ms round trip at 50 Mbit/s, on its own and next to a bulk download."
            source={priority.source}
          />
        </>
      }
      visual={
        <Stage
          scene={createPriorityScene()}
          label="Two rows, each a call's stream and a backup's stream in lanes of their own that join into one connection to the server. The backup's pieces queue where the lanes join. Every few seconds the app makes the same call in both rows, whose request goes in four numbered pieces with a ring that set off together, and the server answers once all four arrive, back along the call's lane. At the same priority, the connection takes a piece from each stream in turn. With the backup at urgency 7, the call's four pieces go through first, and the answer comes back sooner."
          class={band("h-[22rem] md:h-[25rem]")}
        />
      }
    >
      <p>
        One connection carries every call, so a big upload or download can hold up the calls a user
        is waiting for. Give a method a priority in your schema, or a single call one when you make
        it, and the sender puts the most urgent calls' messages first among what it has queued, from
        urgency 0 down to 7.
      </p>
      <p>
        Calls of the same urgency take turns, so a large request shares the connection with the bulk
        transfer. With the bulk transfer at urgency 7, it goes first. A small message gains nothing:
        it takes the next turn either way, and waits only for the network's own queue.
      </p>
      <p class="text-sm">
        The client schedules its requests and the server its responses, over QUIC and QMux. Priority
        is advisory: the HTTP/2 fallback ignores it, and some stacks can't schedule by it, such as
        the Go server's over HTTP/3 and WebTransport, and the Swift and Kotlin clients'.{" "}
        <a
          href={wikiPage("Current-Limitations", "call-priority")}
          class="text-link hover:underline"
        >
          Current limitations
        </a>
      </p>
    </Section>
  );
}
