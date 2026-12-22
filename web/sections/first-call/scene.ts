import { World, type Link, type Message } from "$lib/sim";
import {
  across,
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawText,
  handshake,
  isCompact,
  layoutRows,
  type BallStyle,
  type Scene,
} from "$lib/stage";

/** Seconds a packet takes to cross the stage, half a round trip. */
const latency = 0.75;
/** The round trip the clocks count in, in milliseconds, as over the benchmark's slower link. */
export const roundTripMs = 100;
/** Seconds before every client dials, and that the answers stay up after the slowest one. */
const before = 0.4;
const after = 2.6;

type Packet = { handshake: boolean };

/** One flight of packets one way, and what the client is waiting for while it crosses. */
type Flight = { to: "server" | "client"; packets: Packet[]; doing: string };

const hello: Packet = { handshake: true };
const call: Packet = { handshake: false };
/** A round trip of handshake packets, from the client and back. */
const handshakeRoundTrip = (doing: string): Flight[] => [
  { to: "server", packets: [hello], doing },
  { to: "client", packets: [hello], doing },
];

type Row = { name: string; short: string; flights: Flight[] };

const rows: Row[] = [
  {
    name: "gRPC: TCP, TLS, then the server's settings",
    short: "gRPC",
    flights: [
      ...handshakeRoundTrip("TCP handshake"),
      ...handshakeRoundTrip("TLS handshake"),
      ...handshakeRoundTrip("waiting for the server's HTTP/2 settings"),
      { to: "server", packets: [call], doing: "the call" },
      { to: "client", packets: [call], doing: "the call" },
    ],
  },
  {
    name: "Connect: TCP, then TLS",
    short: "Connect",
    flights: [
      ...handshakeRoundTrip("TCP handshake"),
      ...handshakeRoundTrip("TLS handshake"),
      {
        to: "server",
        packets: [hello, call],
        doing: "the call, after the handshake's last flight",
      },
      { to: "client", packets: [call], doing: "the call" },
    ],
  },
  {
    name: "TrevRPC: QUIC sets up TLS in one round trip",
    short: "TrevRPC",
    flights: [
      ...handshakeRoundTrip("QUIC and TLS handshake"),
      {
        to: "server",
        packets: [hello, call],
        doing: "the call, after the handshake's last flight",
      },
      { to: "client", packets: [call], doing: "the call" },
    ],
  },
  {
    name: "TrevRPC with 0-RTT: the call goes in the first flight",
    short: "TrevRPC, 0-RTT",
    flights: [
      { to: "server", packets: [hello, call], doing: "the call, as early data" },
      { to: "client", packets: [hello, call], doing: "the answer, with the handshake" },
    ],
  },
];

type Lane = {
  request: Link<Packet>;
  response: Link<Packet>;
  /** The flight crossing now, or the number of flights once the call is answered. */
  flight: number;
  answeredAt: number | null;
};

/**
 * The first call on a new connection, with every client dialing at once: each crosses the
 * handshakes its protocol takes, one flight at a time, and then makes the call, and a clock counts
 * how long it waits, in round trips of `roundTripMs`. Once the slowest is answered, they all start
 * over.
 */
export function createFirstCallScene(): Scene {
  let world: World;
  let lanes: Lane[];
  let end = Infinity;
  let stretch = 1;

  const start = () => {
    world = new World(stretch);
    end = Infinity;
    lanes = rows.map((row) => {
      const send = (index: number) => {
        lane.flight = index;
        const flight = row.flights[index];
        if (!flight) {
          lane.answeredAt = world.now;
          if (lanes.every((other) => other.answeredAt !== null)) end = world.now + after;
          return;
        }
        const link = flight.to === "server" ? lane.request : lane.response;
        for (const packet of flight.packets) link.send({ data: packet });
      };
      // The next flight leaves once the last packet of this one arrives.
      const onDeliver = (_: Message<Packet>, link: Link<Packet>) => {
        if (link.flying.length === 0) send(lane.flight + 1);
      };
      const lane: Lane = {
        request: world.link<Packet>({ latency, onDeliver }),
        response: world.link<Packet>({ latency, onDeliver }),
        flight: -1,
        answeredAt: null,
      };
      world.after(before, () => send(0));
      return lane;
    });
  };
  start();

  return {
    step(dt) {
      world.advance(dt);
      if (world.now > end) start();
    },
    stretch: (factor) => {
      stretch = factor;
      world.stretch(factor);
    },
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 18,
        maxRowHeight: 110,
        half: (rowHeight) => Math.min(rowHeight * 0.2, 20),
      });
      const radius = layout.half * 0.4;
      const style = (message: Message<Packet>, base: BallStyle): BallStyle =>
        message.data.handshake ? handshake(view, base) : base;
      const size = compact ? 11 : 12;
      // Calls going out cross the top of the pipe, and answers come back along the bottom.
      const toServer = across(view, "server");
      const toClient = across(view, "client");

      rows.forEach((row, index) => {
        const lane = lanes[index]!;
        const y = layout.rows[index]!;
        const answered = lane.answeredAt !== null;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        // The clock runs from the dial to the answer, in the benchmark's round trips.
        const waited = Math.max(0, (lane.answeredAt ?? world.now) - before);
        const roundTrip = 2 * lane.request.latency;
        const ms = Math.round((waited / roundTrip) * roundTripMs);
        const trips = Math.round(waited / roundTrip);
        drawRowLabel(
          view,
          layout,
          y,
          answered
            ? `answered in ${ms} ms: ${trips} round trip${trips === 1 ? "" : "s"}`
            : `${ms} ms`,
          {
            side: "right",
            color: answered ? palette.foreground : palette.foregroundSubtle,
            weight: 600,
            size,
          },
        );
        const doing = row.flights[lane.flight]?.doing ?? "";
        drawText(view, doing, layout.left, y + layout.half + 15, {
          color: palette.foregroundSubtle,
          size,
        });

        drawLink(view, lane.request, {
          ...toServer,
          y: y - layout.half * 0.42,
          radius: () => radius,
          style,
        });
        drawLink(view, lane.response, {
          ...toClient,
          y: y + layout.half * 0.42,
          radius: () => radius,
          style,
        });
      });
      drawEnds(view);
    },
  };
}
