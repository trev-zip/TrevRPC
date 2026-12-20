import { Code } from "$lib/code";
import { firstCall } from "$lib/data/benchmarks";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Figures, Section } from "../section";
import accounts from "./accounts.proto?highlight";
import { createFirstCallScene, roundTripMs } from "./scene";

export function FirstCall() {
  return (
    <Section
      id="first-call"
      eyebrow="0-RTT"
      title="The first call doesn't wait for handshakes"
      aside={
        <>
          <Code snippet={accounts} />
          <Figures
            figures={firstCall.lanes.map((lane) => ({
              label: lane.name,
              value: `${lane.value.toFixed(1)} ${firstCall.unit}`,
              trevrpc: lane.trevrpc,
            }))}
            caption="Median time from the dial to the answer of a first call over a 100 ms round trip, from Go clients to their own servers. 0-RTT is on a connection that resumes a session."
            source={firstCall.source}
          />
        </>
      }
      visual={
        <Stage
          scene={createFirstCallScene()}
          label={`Four clients dial a server at once and make one call. The hollow balls are handshake packets, the yellow ones the call and its answer. gRPC goes back and forth four times before its answer arrives, Connect three times, TrevRPC twice, and TrevRPC with 0-RTT sends the call with its first packet and has the answer after one round trip. Clocks count the wait in round trips of ${roundTripMs} ms.`}
          class={band("h-[24rem] md:h-[27rem]")}
        />
      }
    >
      <p>
        A command-line tool, a serverless function or an app coming back from the background makes
        its first call on a new connection. Over TCP that call waits for TCP's handshake and then
        TLS's, and grpc-go also waits for the server's HTTP/2 settings. QUIC sets up the connection
        and TLS in one round trip, so TrevRPC's first call takes two in all.
      </p>
      <p>
        A client that has connected before can resume its TLS session and send the call in its very
        first packet, as 0-RTT early data. The answer is back one round trip after it dials. Anyone
        on the path can capture early data and replay it, so only the methods your schema marks as
        safe to run twice go early, and the server checks its own schema.
      </p>
      <p class="text-sm">
        0-RTT is off by default: turn on early data in both the server and the client, and the
        client needs a session it kept from an earlier connection. Over native QUIC, Go, Rust and
        Erlang servers accept early data, and Go, Rust, Erlang and Python clients send it.{" "}
        <a
          href={wikiPage("Connection-Lifecycle", "tls-resumption-and-0-rtt")}
          class="text-link hover:underline"
        >
          TLS resumption and 0-RTT
        </a>
      </p>
    </Section>
  );
}
