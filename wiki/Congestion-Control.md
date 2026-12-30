# Congestion Control

A QUIC connection's congestion controller decides how fast its end sends: how much it may have in flight, and, for some controllers, at what rate it paces packets. Each end runs its own for what it sends, so a client and its server can use different ones. The TCP fallbacks (QMux over TLS and QMux over WebSocket) use the kernel's TCP congestion control, which the operating system configures (on Linux, `net.ipv4.tcp_congestion_control`).

## Choosing one

The runtimes on the Rust runtime (Rust, Node.js, Erlang, Gleam, Elixir, Python, Kotlin, Swift and the C ABI) offer two controllers, for servers and clients alike:

- **Cubic** (RFC 9438), the default, with TrevRPC's [two changes](#trevrpcs-cubic). It grows the window until packets are lost, then cuts it by 30%.
- **BBRv3** ([draft-ietf-ccwg-bbr-07](https://www.ietf.org/archive/id/draft-ietf-ccwg-bbr-07.html)), from `trev-quinn`. It measures the path's bandwidth and round-trip time and paces packets to match them. Loss and ECN marks bound that model instead of cutting the window at every loss, and it stops probing for more once a round trip loses more than about 2% of its packets. It is designed to keep its throughput on links that drop packets without being congested, such as Wi-Fi and cellular links, and to keep queues short on links with deep buffers.

BBRv3 is **experimental**: the draft is, and so is its implementation. TrevRPC's changes to Cubic do not apply to it. In [TrevRPC's measurements](Benchmarks.md#congestion-control), on emulated links:

- **It helps** downloads over LTE, by about a quarter to a half, and links that lose packets in bursts without being congested, where it carried 1.5-13 times as much.
- **It makes little difference** on Wi-Fi, while roaming, on 5G and on a link without loss, where the rates are within 5% of each other. Messages sent at a fixed rate arrived in time about as often as with Cubic, or more often.
- **It costs a little** in three cases on LTE. When small calls alone kept the uplink full, their slowest 1% took 200-215 instead of 130-160 ms, because BBRv3 sends less for a moment every 10 s to measure the round trip. With half as many calls, there was no difference. Uploads were 1-4% slower. And while driving, downloads were 4-6% slower and uploads 1-7%, because it can take 2-3 s to look for more bandwidth.
- **Next to a Cubic flow** it takes about 55-70% of a link with a short queue. In front of a deep queue it has 25-35% in the first 30 s, and about 55% after a minute.
- **Next to a flow with another round trip,** it can take most of the link: [with 160 ms next to 40 ms](Benchmarks.md#sharing-a-link), 64-90% in front of a deep queue, whatever controller the other has. A Cubic flow with 160 ms next to a BBRv3 flow with 40 ms gets 8% in front of a short queue, and 57-63% in front of a deep one.
- **Alone on a link,** it keeps a deep queue almost empty, where Cubic fills it.

These costs [follow from BBRv3's design](Benchmarks.md#where-bbrv3-trails-cubic): changing the parts of it that cause them made it take more from a Cubic flow, or kept other flows waiting longer. And a server that sends with BBRv3 can crowd out other flows on the same link, those of other applications included. So Cubic stays the default, and which one to expect more from depends on the link and the traffic:

- **BBRv3** for downloads over LTE, except while driving, for links that lose packets without being congested, and where a connection has a link with a deep queue to itself and latency matters.
- **Cubic** for many small calls at once that keep a slow uplink full, for downloads or uploads of less than half a minute that compete with others in front of a deep queue, and where sharing a link evenly matters more than speed.

Each end's controller only affects what that end sends, so to try BBRv3, set it on the server for downloads to clients on LTE or lossy links, and on the client for uploads over lossy links. Measure it on your own network before you rely on it.

| Runtime                                                             | Server                                                       | Client                                                                                   |
| ------------------------------------------------------------------- | ------------------------------------------------------------ | ---------------------------------------------------------------------------------------- |
| [Rust](Rust-Guide.md)                                               | `ServerOptions::with_congestion_control`                     | `ChannelConfig::with_congestion_control`                                                 |
| [Node.js](JavaScript-Guide.md#nodejs)                               | `congestionController: "cubic" \| "bbr3"`                    | `congestionController: "cubic" \| "bbr3"`, for `"quic"`                                  |
| [Erlang and Elixir](Erlang-Guide.md)                                | `congestion_control => cubic \| bbr3`                        | `congestion_control => cubic \| bbr3`                                                    |
| [Gleam](Erlang-Guide.md#gleam)                                      | `server.Config(congestion_control: congestion_control.Bbr3)` | `channel.Config(congestion_control: congestion_control.Bbr3)`                            |
| [Python](Python-Guide.md)                                           | none                                                         | `congestion_control="cubic"` or `"bbr3"`                                                 |
| [Kotlin](Kotlin-Guide.md)                                           | none                                                         | `RpcChannelOptions(congestionControl = CongestionControl.BBR3)`                          |
| [Swift](https://trev.zip/llc/TrevRPC/src/branch/main/trevrpc-swift) | none                                                         | `ChannelOptions.congestionControl`: `.cubic` or `.bbr3`                                  |
| C ABI (`trevrpc-ffi`)                                               | `TrevrpcServerOptions.congestion_control`                    | `TrevrpcChannelOptions.congestion_control`, and `ChannelOptions.CongestionControl` in C# |

Rust applications that build their own Quinn configuration get the controller only from `ServerOptions::quic_config` and `ChannelConfig::quic_config`: set it before calling them. A Quinn configuration built without them keeps Quinn's own controller, and a message on a [message stream](Rust-Guide.md#message-streams) may then wait for acknowledgements of the ones before it even when the connection has nothing left to send.

The other runtimes have controllers of their own:

- **Go** uses quic-go's, NewReno by default. quic-go also has Prague, which is experimental and needs ECN, falling back to NewReno without it. `DialOptions.QUICConfig` and `ListenOptions.QUICConfig` pass it through: `&quic.Config{CongestionControl: quic.CongestionControlPrague}`.
- **Browsers** pick their own. The `congestionControl` connect option is a hint that the `WebTransport` constructor takes (`"default"`, `"low-latency"` or `"throughput"`), which browsers may ignore.

## TrevRPC's Cubic

Cubic in the Rust runtime is Quinn's, with two changes.

- **Paced senders keep room in the window.** A connection counts as limited by its window while the most it had in flight in the last two round trips reaches half the window, or comes within three packets of it (RFC 7661 does the same for TCP). Quinn on its own grows the window only after the window blocked a packet, which a paced sender, such as one sending datagrams on a schedule, almost never runs into: its window stays at what it sends per round trip, every loss cuts it below that, and the next messages wait a round trip. On the earlier bench host, with 1% loss on a 20 ms round trip, that delayed one datagram in ten by a round trip.
- **A connection does not fill a deep queue in the network.** Cubic grows the window until packets are lost. In front of a slow link with a deep queue that takes seconds, and by then every message waits for seconds in that queue. So once two round trips in a row take longer than about two and a half times the shortest one plus 125 ms, and the connection uses at least half of its window, it lowers what it has in flight by up to a quarter and looks whether the round trip falls with it. If it does, the queue is the connection's own: further cuts, while round trips stay long, take up to half, and the window stays capped at what fills the link at the best rate of the last 4 to 8 seconds. If not, as next to a download that keeps the queue full anyway, or when the queue is on the way back, holding back would only give up the connection's share: the cap is lifted, and the connection tries again after 1 to 8 seconds. A server first waits for five such round trips instead of two, because the round trip is also the client's, and both ends trying at once would mislead each other. On an uplink of 256 kbit/s with a queue of 400 KB, 1,000-byte datagram messages sent at twice that rate arrive about 1 second old, where they were 8 seconds old after 15 seconds and still getting older. A connection that starts on such a link still queues up to about 3 seconds of messages at first, until the cuts take hold, and a server's own queue there takes longer to shorten. Links whose queue holds less than 125 ms never see a cap. On a link whose rate changes as quickly as LTE's does in a moving car, a cut that turns out to be wrong costs an upload about 5% of its throughput.
