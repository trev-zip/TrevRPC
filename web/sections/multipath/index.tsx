import { Code } from "$lib/code";
import { failover } from "$lib/data/benchmarks";
import { wikiPage } from "$lib/data/links";
import { Stage } from "$lib/stage";

import { band, Section } from "../section";
import channel from "./channel.kts?highlight";
import { createMultipathScene } from "./scene";

export function Multipath() {
  return (
    <Section
      id="multipath"
      eyebrow="Multipath"
      title="Calls keep going when Wi-Fi doesn't"
      aside={
        <>
          <Code snippet={channel} />
          <p class="text-sm text-foreground-subtle">
            On a Galaxy S25 whose Wi-Fi stayed connected but stopped getting through, a stream went
            on over LTE after {failover.silent} seconds. Without multipath it stalled for as long as
            Wi-Fi did.{" "}
            <a href={failover.source} class="text-link hover:underline">
              Changing networks
            </a>
          </p>
        </>
      }
      visual={
        <Stage
          scene={createMultipathScene()}
          label="One connection has two pipes to the server, Wi-Fi on top and mobile data, the backup path, below. A call's numbered messages cross the Wi-Fi pipe until a wall comes down across it, where the next few are lost. The client then gives Wi-Fi up, sends the lost messages again through the mobile data pipe, each with a ring around it, and the rest of the call follows them. Once Wi-Fi works again, the messages go back to it."
          class={band("h-[20rem] md:h-[22rem]")}
        />
      }
    >
      <p>
        Walk out of the house in the middle of a call, and Wi-Fi often fades long before the phone
        lets go of it. With multipath QUIC, a TrevRPC connection keeps a second path open over
        mobile data. When Wi-Fi stops answering, the same connection goes on over the other path.
      </p>
      <p>
        The call doesn't fail and isn't made again. What its streams had on the way is sent once
        more, ringed in the animation, and the server gets every message, in order. When Wi-Fi works
        again, the connection goes back to it.
      </p>
      <p class="text-sm">
        It is failover, not more bandwidth: one path carries everything at a time. Rust and Kotlin
        clients can turn it on, and Rust, Erlang, Node.js and Nim servers support it by default.{" "}
        <a
          href={wikiPage("Connection-Lifecycle", "backup-paths")}
          class="text-link hover:underline"
        >
          Backup paths
        </a>
      </p>
    </Section>
  );
}
