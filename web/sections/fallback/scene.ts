import { World, type Link, type Message } from "$lib/sim";
import {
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

/** Seconds a message takes to cross the stage. */
const latency = 1.1;
/**
 * Seconds after starting QUIC that the client starts the fallback too, standing for its 300 ms. It
 * is shorter than a handshake takes to cross, so that the fallback's handshake follows right behind
 * QUIC's and races it; on an open network QUIC's still arrives first. It stretches with the
 * crossing, so that the handshakes are as far apart on any stage.
 */
const fallbackDelay = 0.3;
/**
 * Seconds each attempt lasts, after which both clients start over. An attempt is mostly crossings,
 * so it stretches with them.
 */
const cycle = 7;
/** Seconds between the calls the client makes once connected. */
const callInterval = 0.28;
/** Where the firewall stands across the QUIC pipe, as a fraction of the stage's width. */
const wallAt = 0.55;

type Packet = { handshake: boolean };

type Transport = {
  name: string;
  short: string;
  request: Link<Packet>;
  response: Link<Packet>;
};

type Network = { name: string; short: string; blocked: boolean };

const networks: Network[] = [
  { name: "Open network", short: "Open network", blocked: false },
  { name: "UDP blocked by a firewall", short: "UDP blocked", blocked: true },
];

type Attempt = {
  /** Whether UDP is blocked, as by a firewall, on this attempt's network. */
  blocked: boolean;
  quic: Transport;
  tcp: Transport;
  connected: Transport | null;
  /** Whether the client has started the fallback. */
  fallback: boolean;
  /**
   * Starts the fallback if it is due by the stretch there is now, or checks again when it will be,
   * so that a stretch after the attempt started still counts.
   */
  checkFallback: () => void;
};

/**
 * Two clients connecting at the same time, one on an open network and one where a firewall drops
 * UDP. Each starts QUIC, and the TCP fallback a moment later unless QUIC is ready by then;
 * whichever connects first carries the calls. On the open network QUIC wins at once, and behind
 * the firewall the fallback does.
 */
export function createFallbackScene(): Scene {
  let width = 1000;
  let world: World;
  let attempts: Attempt[];
  let stretch = 1;

  const attempt = (blocked: boolean): Attempt => {
    const transport = (name: string, short: string, udp: boolean): Transport => {
      const response = world.link<Packet>({ latency });
      const request = world.link<Packet>({
        latency,
        // The firewall drops what QUIC sends on a blocked network.
        lossAt: () => (udp && blocked ? (wallAt * width + 40) / (width + 80) : null),
        onDeliver: (message) => {
          if (!message.data.handshake) {
            world.after(0.1, () => response.send({ data: { handshake: false } }));
          } else if (!current.connected) {
            current.connected = self;
            world.every(callInterval, () => {
              self.request.send({ data: { handshake: false } });
            });
          }
        },
      });
      const self = { name, short, request, response };
      return self;
    };
    const current: Attempt = {
      blocked,
      quic: transport("QUIC over UDP", "QUIC", true),
      tcp: transport("QMux over TLS over TCP, the fallback", "QMux over TCP", false),
      connected: null,
      fallback: false,
      checkFallback: () => {
        if (current.connected || current.fallback) return;
        const due = fallbackDelay * stretch;
        if (world.now < due) {
          world.at(due, current.checkFallback);
          return;
        }
        current.fallback = true;
        current.tcp.request.send({ data: { handshake: true } });
      },
    };
    current.quic.request.send({ data: { handshake: true } });
    world.after(fallbackDelay * stretch, current.checkFallback);
    return current;
  };
  const start = () => {
    world = new World(stretch);
    attempts = networks.map((network) => attempt(network.blocked));
  };
  start();

  return {
    step(dt) {
      world.advance(dt);
      if (world.now > cycle * stretch) start();
    },
    stretch: (factor) => {
      stretch = factor;
      world.stretch(factor);
      // The fallback may be due sooner, or later, than it was set for.
      for (const current of attempts) world.after(0, current.checkFallback);
    },
    draw(view) {
      width = view.width;
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: 2 * networks.length,
        below: 18,
        maxRowHeight: 130,
        half: (rowHeight) => Math.min(rowHeight * 0.2, 22),
      });
      const radius = layout.half * 0.4;
      const style = (message: Message<Packet>, base: BallStyle): BallStyle =>
        message.data.handshake ? handshake(view, base) : base;

      const rows = attempts.flatMap((attempt, index) =>
        [attempt.quic, attempt.tcp].map((transport) => ({
          attempt,
          network: networks[index]!,
          transport,
        })),
      );
      rows.forEach(({ attempt, network, transport }, index) => {
        const y = layout.rows[index]!;
        const udp = transport === attempt.quic;
        if (udp && index > 0) {
          // A line between the networks, halfway from the last one's note to this one's label.
          const { ctx } = view;
          const between = (layout.rows[index - 1]! + layout.half + y - layout.half) / 2 + 2;
          ctx.save();
          ctx.strokeStyle = palette.line;
          ctx.setLineDash([4, 4]);
          ctx.beginPath();
          ctx.moveTo(layout.left, between);
          ctx.lineTo(layout.right, between);
          ctx.stroke();
          ctx.restore();
        }
        const active = attempt.connected === transport;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, compact ? transport.short : transport.name, {
          color: active ? palette.foreground : palette.foregroundSubtle,
        });
        if (udp) {
          drawRowLabel(view, layout, y, compact ? network.short : network.name, {
            side: "right",
            color: network.blocked ? palette.lost : palette.foreground,
            weight: 700,
          });
        }

        let status = "";
        let color = palette.foregroundSubtle;
        if (active) {
          status = "connected: carrying the calls";
          color = palette.foreground;
        } else if (udp && attempt.blocked && transport.request.lost > 0) {
          status = "no answer";
          color = palette.lost;
        } else if (!udp && attempt.connected) {
          status = "not needed";
        } else if (!udp && !attempt.fallback) {
          status = "starts if QUIC isn't ready soon";
        }
        drawText(view, status, layout.right, y + layout.half + 17, {
          align: "right",
          color,
          size: compact ? 11 : 12,
          weight: active ? 600 : 500,
        });

        drawLink(view, transport.request, {
          from: -40,
          to: view.width + 40,
          y: y - layout.half * 0.42,
          radius: () => radius,
          style,
        });
        drawLink(view, transport.response, {
          from: view.width + 40,
          to: -40,
          y: y + layout.half * 0.42,
          radius: () => radius,
          style,
        });

        if (udp && attempt.blocked) {
          // The firewall that drops UDP.
          const x = view.width * wallAt;
          const { ctx } = view;
          ctx.save();
          ctx.fillStyle = palette.lost;
          ctx.fillRect(x - 3, y - layout.half - 6, 6, layout.half * 2 + 12);
          ctx.restore();
          drawText(view, "firewall drops UDP", x, y + layout.half + 22, {
            align: "center",
            color: palette.lost,
            size: compact ? 11 : 12,
            weight: 600,
          });
        }
      });
      drawEnds(view);
    },
  };
}
