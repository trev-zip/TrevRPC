import { lossyUnary } from "$lib/data/benchmarks";
import { Stage } from "$lib/stage";

import { band, Figures, Section } from "../section";
import { createLossScene } from "./scene";

export function Loss() {
  return (
    <Section
      id="loss"
      eyebrow="Lost packets"
      title="A lost packet holds up one call, not all of them"
      aside={
        <Figures
          figures={lossyUnary.lanes.map((lane) => ({
            label: lane.name,
            value: `${lossyUnary.format(lane.value)} ${lossyUnary.unit}`,
            trevrpc: lane.trevrpc,
          }))}
          caption={lossyUnary.setup}
          source={lossyUnary.source}
        />
      }
      visual={
        <Stage
          scene={createLossScene()}
          label="Two pipes carry the same messages from four calls and lose the same ones. What follows a lost message turns grey and still crosses, but stops at a line at the server, where it stacks up with a number that counts it. In the TCP pipe, every message behind the lost one joins the stack. In the QUIC pipe each call has its own lane, and only the lost message's lane stacks up while the others go on past the line. When the client's resend, with a ring around it, reaches the line, the whole stack is delivered with it."
          class={band("h-[24rem] md:h-[28rem]")}
        />
      }
    >
      <p>
        gRPC and Connect send every call on a connection through one TCP byte stream. When a packet
        is lost, TCP holds back everything behind it, from every call, until it is sent again.
      </p>
      <p>
        QUIC orders each stream on its own, so the same loss holds up only the call it belonged to.
        What follows a lost message turns grey. It still reaches the server, but stacks up at the
        line there, undelivered, until the ringed resend arrives and lets the whole stack go.
      </p>
      <p class="text-sm">
        The animation loses messages far more often than a real link does, so that you see it
        happen.
      </p>
    </Section>
  );
}
