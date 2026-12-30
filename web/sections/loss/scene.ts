import { hash, HoldLine, type HoldScope } from "$lib/sim";
import {
  drawBall,
  drawEnds,
  drawLoss,
  drawPipe,
  drawRowLabel,
  drawText,
  isCompact,
  layoutRows,
  type Scene,
  type View,
} from "$lib/stage";

/** Seconds a message takes to cross the stage. */
const latency = 2.4;
/** Seconds after a loss that the client learns of it, so it stretches with the crossing. */
const resendDelay = 0.35;
/**
 * Seconds from one loss to the next, far fewer than on a real link, so that the animation shows it
 * often: the next message to be lost leaves about when what the last one held up is delivered, on
 * any stage, as it stretches with the crossing.
 */
const lossEvery = 3.4;
const firstLoss = 0.9;
/**
 * Seconds that the first stacks have built up for in the still frame of visitors who prefer reduced
 * motion, which stretches with the crossing. It is before the resend arrives and lets them go.
 */
const stillStacking = 0.3;
/** How far across the stage the server holds what it can't deliver yet. */
const gate = 0.76;
/** Seconds a loss flashes for. */
const flash = 0.6;
/** How far beyond the stage messages start and end, in pixels. */
const offstage = 40;
/** How many messages of a stack are drawn at most, which its number counts all of. */
const stackDrawn = 5;

export type LossyRow = {
  name: string;
  short: string;
  /** What a lost message holds up. */
  scope: HoldScope;
};

export type LossyOptions = {
  rows: LossyRow[];
  /** How many streams the client's messages are spread over, each in a lane of its own where a loss holds up only its stream. */
  streams: number;
  /** Messages a second that the client sends. */
  rate: number;
};

/** Messages on top of each other, seen a little from the side, with how many they are. */
function drawStack(
  view: View,
  x: number,
  y: number,
  radius: number,
  { count, held, ring }: { count: number; held: boolean; ring?: string },
) {
  const { palette } = view;
  const drawn = Math.min(count, stackDrawn);
  for (let index = drawn - 1; index >= 0; index--) {
    drawBall(view, x - index * radius * 0.3, y, radius, {
      fill: held ? palette.messageStale : palette.message,
      // Darker than a held message on its way, so that those in the stack stand out from each other.
      edge: held ? palette.foregroundSubtle : palette.messageEdge,
      alpha: 1,
      ring: index === 0 ? ring : undefined,
    });
  }
  if (count > 1 || held) {
    drawText(view, `×${count}`, x + radius + 9, y + 0.5, {
      baseline: "middle",
      color: palette.foreground,
      size: isCompact(view) ? 12 : 14,
      weight: 700,
    });
  }
}

/**
 * The same messages over a lossy link once per row, each row with its own idea of what a loss holds
 * up; every row loses the same messages. What follows a lost message keeps coming, greyed, but the
 * server can't deliver it, so it stacks up at a line there. The client sends the lost message
 * again, and when it reaches the line, the whole stack is delivered with it at once.
 */
export function createLossyScene(options: LossyOptions): Scene {
  const { rows, streams, rate } = options;
  const lines = rows.map(
    (row) =>
      new HoldLine({
        latency,
        streams,
        rate,
        scope: row.scope,
        gate,
        firstLoss,
        lossEvery,
        lossAt: (n) => 0.25 + 0.3 * hash(n, 7),
        resendDelay,
      }),
  );

  let stretch = 1;

  return {
    step: (dt) => {
      for (const line of lines) line.advance(dt);
    },
    // The first message to be lost goes in the first turn after `firstLoss`, and its stream's next
    // one, which starts the stack once it has crossed to the line, when the streams have been round.
    prewarm: () => firstLoss + (1 + streams) / rate + (gate * latency + stillStacking) * stretch,
    stretch: (factor) => {
      stretch = factor;
      for (const line of lines) {
        line.latency = latency * factor;
        line.lossEvery = lossEvery * factor;
        line.resendDelay = resendDelay * factor;
      }
    },
    draw(view) {
      const { ctx, palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 20,
        maxRowHeight: 190,
        half: (rowHeight) => Math.min(rowHeight * 0.28, streams > 1 ? 48 : 24),
      });
      const x = (at: number) => -offstage + at * (view.width + 2 * offstage);

      rows.forEach((row, index) => {
        const line = lines[index]!;
        const y = layout.rows[index]!;
        const half = layout.half;
        const laneHeight = (half * 2) / streams;
        const radius = Math.min(laneHeight * 0.36, half * 0.5);
        // A loss that holds up only its stream gives each stream a lane; TCP carries them all in
        // single file.
        const lanes = row.scope === "stream" ? streams : 1;
        const laneY = (stream: number) =>
          y + (lanes > 1 ? (stream - (streams - 1) / 2) * laneHeight : 0);

        drawPipe(view, y, half);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        // The line where the server delivers messages, shut where a stack waits at it.
        const stacks = Array.from({ length: lanes }, (_, lane) =>
          line.waiting.filter((ball) => lanes === 1 || ball.stream === lane),
        );
        const lineX = x(gate) + radius + 4;
        stacks.forEach((stack, lane) => {
          const shut = stack.length > 0;
          const width = shut ? 4 : 2;
          const height = (half * 2) / lanes;
          ctx.fillStyle = shut ? palette.blocked : palette.lineStrong;
          ctx.fillRect(lineX - width / 2, y - half + lane * height, width, height);
        });

        // A dashed ring goes on in the lost message's place, up to the line.
        if (row.scope !== "none") {
          for (const hole of line.holes) {
            if (hole.at >= gate) continue;
            ctx.setLineDash([3, 3]);
            ctx.strokeStyle = palette.lost;
            ctx.lineWidth = 1.5;
            ctx.beginPath();
            ctx.arc(x(hole.at), laneY(hole.stream), radius, 0, Math.PI * 2);
            ctx.stroke();
            ctx.setLineDash([]);
          }
        }
        stacks.forEach((stack, lane) => {
          if (stack.length === 0) return;
          drawStack(view, x(gate), laneY(lane), radius, { count: stack.length, held: true });
        });
        for (const ball of line.balls) {
          const ring = ball.resent ? palette.foreground : undefined;
          if (ball.count > 1) {
            drawStack(view, x(ball.at), laneY(ball.stream), radius, {
              count: ball.count,
              held: false,
              ring,
            });
            continue;
          }
          drawBall(view, x(ball.at), laneY(ball.stream), radius, {
            fill: ball.held ? palette.messageStale : palette.message,
            edge: ball.held ? palette.mark : palette.messageEdge,
            alpha: 1,
            ring,
          });
        }
        for (const loss of line.losses) {
          const age = (line.now - loss.time) / flash;
          if (age < 1) drawLoss(view, x(loss.at), laneY(loss.stream), radius, age);
        }

        const waiting = line.waiting.length;
        const note =
          row.scope === "none"
            ? `${line.lost} lost, none resent`
            : waiting > 0
              ? `${waiting} arrived, waiting for the lost one`
              : "nothing waiting";
        drawText(view, note, layout.right, y + half + 18, {
          align: "right",
          color: waiting > 0 ? palette.blocked : palette.foregroundSubtle,
          weight: waiting > 0 ? 600 : 500,
          size: compact ? 11 : 12,
        });
      });
      drawEnds(view);
    },
  };
}

/** Four calls over TCP, where a lost packet holds up every one, and over QUIC, where it holds up one. */
export function createLossScene(): Scene {
  return createLossyScene({
    streams: 4,
    rate: 5,
    rows: [
      {
        name: "gRPC and Connect: every call shares one TCP byte stream",
        short: "gRPC, Connect: one TCP stream",
        scope: "connection",
      },
      {
        name: "TrevRPC: each call is a QUIC stream of its own",
        short: "TrevRPC: QUIC streams",
        scope: "stream",
      },
    ],
  });
}
