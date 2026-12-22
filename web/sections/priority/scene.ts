import { World, type Link, type Message } from "$lib/sim";
import {
  drawBall,
  drawEnds,
  drawLink,
  drawText,
  gap,
  inset,
  isCompact,
  layoutRows,
  QueuedLine,
  type BallStyle,
  type Scene,
  type View,
} from "$lib/stage";

/** Seconds a piece takes to cross the whole stage, from its stream's lane to the server. */
const latency = 2.4;
/** Pieces a second the connection carries: the link is the bottleneck. */
const capacity = 2.5;
/** Pieces a second a stream's lane brings to where the lanes join, faster than the connection. */
const laneRate = 5;
/** The pieces the call's request goes in. */
const callPieces = 4;
/**
 * Seconds from one call to the next besides the time its crossings take, which a stretch adds to:
 * enough for the slower call's pieces to go and its answer to show a while.
 */
const callGap = 5;
/** Places of each stream's queue in view before the lanes join: enough for the call's pieces. */
const queueSlots = callPieces + 0.5;

type Stream = "call" | "backup";

type Piece = {
  /** The call the piece belongs to, or null for the backup's. */
  call: number | null;
  /** Its piece of the call, from 1, or 0 for the backup's and the answer. */
  index: number;
};

const streamOf = (piece: Piece): Stream => (piece.call === null ? "backup" : "call");

type Row = {
  name: string;
  short: string;
  /** Whether the backup is at urgency 7, below the call, rather than at the call's urgency. */
  urgentCall: boolean;
};

const rows: Row[] = [
  {
    name: "Same priority: the call and the backup take turns",
    short: "Same priority",
    urgentCall: false,
  },
  {
    name: "Backup at urgency 7: the call goes first",
    short: "Backup at urgency 7",
    urgentCall: true,
  },
];

type Lane = {
  /** Each stream's lane, from the app to where the lanes join the connection. */
  lanes: Record<Stream, Link<Piece>>;
  /** The pieces waiting where the lanes join, in each stream's order, for the connection. */
  waiting: Record<Stream, Message<Piece>[]>;
  /** The connection, from where the lanes join to the server, and the answer back. */
  connection: Link<Piece>;
  response: Link<Piece>;
  /** The stream that sent last, which takes turns with the other at the same urgency. */
  last: Stream;
  /** The latest call, and how many of its pieces have arrived. */
  call: number;
  arrived: number;
  /**
   * The connection's turn the call's first piece reached the join in time for, and the turn its
   * last piece went in, which time its answer.
   */
  firstTurn: number | null;
  lastTurn: number;
  /** How long the latest call took to answer, once it has been. */
  answeredIn: number | null;
  /** Where each stream's waiting pieces are drawn, queued in its lane before the join. */
  queues: Record<Stream, QueuedLine>;
};

/** Where the two streams' lanes run and join the connection, in one row. */
type Fork = {
  y: number;
  /** Half the thickness of the connection's pipe, and of each stream's. */
  half: number;
  branchHalf: number;
  /** How far each stream's lane is from the row's center line. */
  spread: number;
  /** Where the lanes start to join, where they have, and the point between them. */
  joinStart: number;
  joined: number;
  crotch: number;
};

/** The center line of a stream's lane. */
const laneY = (fork: Fork, stream: Stream) =>
  fork.y + (stream === "call" ? -fork.spread : fork.spread);

/** Between `from` before `fork.joinStart` and `to` after `fork.joined`, smoothly. */
function bend(fork: Fork, x: number, from: number, to: number) {
  const t = Math.min(1, Math.max(0, (x - fork.joinStart) / (fork.joined - fork.joinStart)));
  return from + (to - from) * t * t * (3 - 2 * t);
}

/** Two pipes, one per stream, that join into one: the connection. */
function drawFork(view: View, fork: Fork) {
  const { ctx, palette } = view;
  const { y, half, branchHalf, spread, joinStart, joined, crotch } = fork;
  const left = -2;
  const right = view.width + 2;
  const outer = (side: number): [number, number][] => [
    [left, y + side * (spread + branchHalf)],
    [joinStart, y + side * (spread + branchHalf)],
    [joined, y + side * half],
    [right, y + side * half],
  ];
  const inner: [number, number][] = [
    [left, y + spread - branchHalf],
    [joinStart, y + spread - branchHalf],
    [crotch, y],
    [joinStart, y - spread + branchHalf],
    [left, y - spread + branchHalf],
  ];
  const trace = (points: [number, number][], move: boolean) =>
    points.forEach(([x, py], i) => (i === 0 && move ? ctx.moveTo(x, py) : ctx.lineTo(x, py)));

  ctx.beginPath();
  trace(outer(-1), true);
  trace(outer(1).reverse(), false);
  trace(inner, false);
  ctx.closePath();
  ctx.fillStyle = palette.sunken;
  ctx.fill();

  ctx.lineWidth = 1;
  ctx.strokeStyle = palette.line;
  for (const wall of [outer(-1), outer(1), inner]) {
    ctx.beginPath();
    trace(wall, true);
    ctx.stroke();
  }
}

/**
 * A backup uploading on the same connection as a call the app makes now and then, whose request
 * goes in several pieces. Each is a stream with its own lane, and the lanes join into the
 * connection, which the client fills from the pieces waiting where they join, by priority: at one
 * urgency the streams take turns, so the call's pieces alternate with the backup's, and with the
 * backup at urgency 7 the call's go first. The server answers the call once all its pieces have
 * arrived.
 */
export function createPriorityScene(): Scene {
  const world = new World();
  let stretch = 1;
  // The stage's width and where the lanes join, which each drawing sets, and the crossings' times
  // they make.
  let width = 640;
  let joinStart = 220;
  const retime = () => {
    // Pieces cross as many pixels a second everywhere, as fast as the answer crosses the stage.
    const speed = (width + 80) / (latency * stretch);
    const set = (link: Link<Piece>, length: number) => {
      if (Math.abs(link.latency - length / speed) > 1e-9) link.setLatency(length / speed);
    };
    for (const lane of lanes) {
      for (const link of Object.values(lane.lanes)) set(link, joinStart + 40);
      set(lane.connection, width + 40 - joinStart);
      set(lane.response, width + 80);
    }
  };

  // The connection's turns so far, each 1 / capacity seconds, which is the next one's number.
  let turn = 0;
  const lanes: Lane[] = rows.map(() => {
    const lane: Lane = {
      waiting: { call: [], backup: [] },
      last: "call",
      call: -1,
      arrived: 0,
      firstTurn: null,
      lastTurn: 0,
      answeredIn: null,
      queues: { call: new QueuedLine(), backup: new QueuedLine() },
      lanes: {
        call: world.link<Piece>({
          latency: 1,
          bandwidth: laneRate,
          onDeliver: (message) => {
            lane.waiting.call.push(message);
            lane.firstTurn ??= turn;
          },
        }),
        backup: world.link<Piece>({
          latency: 1,
          bandwidth: laneRate,
          onDeliver: (message) => lane.waiting.backup.push(message),
        }),
      },
      response: world.link<Piece>({
        latency,
        onDeliver: (message) => {
          // An answer to an earlier call, which a stretch can hold up past the next, is no answer.
          if (message.data.call !== lane.call) return;
          // The crossings as on a stage that doesn't stretch, and the turns the call's pieces took
          // to go in, from half a turn's wait for the first, on average: the same on any stage,
          // where the time the first piece waits for its turn depends on how far it came.
          const turns = lane.lastTurn - (lane.firstTurn ?? lane.lastTurn) + 0.5;
          lane.answeredIn = 2 * latency + turns / capacity;
        },
      }),
      connection: world.link<Piece>({
        latency: 1,
        onDeliver: (message) => {
          const piece = message.data;
          if (piece.call !== lane.call || ++lane.arrived < callPieces) return;
          // The answer is one small message, which is no piece of the request.
          lane.response.send({ data: { ...piece, index: 0 } });
        },
      }),
    };
    return lane;
  });
  retime();

  // The backup always has pieces on their way to the connection, so that one is always waiting.
  world.every(0.05, () => {
    for (const lane of lanes) {
      const backup = lane.lanes.backup;
      const pending = lane.waiting.backup.length + backup.queue.length + backup.flying.length;
      const enough = Math.ceil(capacity * backup.latency) + 3;
      for (let count = pending; count < enough; count++) {
        backup.send({ data: { call: null, index: 0 } });
      }
    }
  });

  // The client fills the connection a piece at a time, as fast as it carries them, by priority.
  world.every(1 / capacity, () => {
    const now = turn++;
    rows.forEach((row, index) => {
      const lane = lanes[index]!;
      let stream: Stream;
      if (row.urgentCall) stream = lane.waiting.call.length > 0 ? "call" : "backup";
      else {
        // The streams take turns, unless the other has nothing waiting.
        const other: Stream = lane.last === "call" ? "backup" : "call";
        stream = lane.waiting[other].length > 0 ? other : lane.last;
      }
      const next = lane.waiting[stream].shift();
      if (!next) return;
      lane.last = stream;
      if (next.data.call === lane.call && next.data.index === callPieces) lane.lastTurn = now;
      lane.connection.send({ data: next.data });
    });
  });

  // The app makes the call on both connections at once, so that its pieces set off together.
  const call = () => {
    for (const lane of lanes) {
      lane.call++;
      lane.arrived = 0;
      lane.firstTurn = null;
      lane.answeredIn = null;
      for (let index = 1; index <= callPieces; index++) {
        lane.lanes.call.send({ data: { call: lane.call, index } });
      }
    }
    world.after(callGap + 2 * latency * stretch, call);
  };
  // The backup has been running a while, so its pieces fill the pipe from the start, and the first
  // call comes soon after.
  world.after(latency + 0.6, call);
  world.advance(latency);

  return {
    step: (dt) => world.advance(dt),
    stretch: (factor) => {
      stretch = factor;
      retime();
    },
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        above: compact ? 64 : 68,
        below: 34,
        maxRowHeight: 180,
        half: (rowHeight) => Math.min(rowHeight * 0.18, 26),
      });
      const half = layout.half;
      const branchHalf = half * 0.62;
      const radius = Math.min(branchHalf * 0.72, half * 0.4);
      const slot = 2 * radius + gap;
      const funnel = compact ? 60 : 90;
      width = view.width;
      joinStart = inset(view) + queueSlots * slot;
      retime();
      const speed = (width + 80) / (latency * stretch);

      // The call's pieces are numbered, and they and its answer ringed; the backup is plain.
      const style = (message: Message<Piece>, base: BallStyle): BallStyle =>
        message.data.call === null
          ? base
          : {
              ...base,
              ring: palette.foreground,
              label: message.data.index > 0 ? String(message.data.index) : undefined,
              text: palette.messageForeground,
            };

      rows.forEach((row, index) => {
        const lane = lanes[index]!;
        const y = layout.rows[index]!;
        const fork: Fork = {
          y,
          half,
          branchHalf,
          spread: half * 1.15,
          joinStart,
          joined: joinStart + funnel,
          crotch: joinStart + funnel * 0.25,
        };
        const top = y - fork.spread - branchHalf;
        drawFork(view, fork);
        drawText(view, compact ? row.short : row.name, layout.left, top - 9, {
          color: palette.foreground,
          weight: 600,
        });
        drawText(view, "the backup's stream", layout.left, y + fork.spread + branchHalf + 15, {
          color: palette.foregroundSubtle,
          size: compact ? 10 : 12,
        });

        const waiting = lane.waiting.call.length + lane.lanes.call.queue.length;
        const inLane = lane.lanes.call.flying.length;
        let status = "";
        if (lane.answeredIn !== null) {
          status = `Save answered in ${lane.answeredIn.toFixed(1)} s`;
        } else if (lane.call >= 0) {
          status = `Save: ${callPieces - waiting - inLane} of ${callPieces} pieces sent`;
        }
        drawText(view, status, layout.right, top - 9, {
          align: "right",
          color: lane.answeredIn !== null ? palette.foreground : palette.foregroundSubtle,
          weight: 600,
          size: compact ? 11 : 12,
        });

        // Each stream's waiting pieces queue in its lane before the join, and the pieces on their
        // way along it stop behind them.
        for (const stream of ["call", "backup"] as const) {
          const queue = lane.queues[stream];
          queue.frame(world.now, speed, joinStart);
          const base: BallStyle = { fill: palette.message, edge: palette.messageEdge, alpha: 1 };
          for (const message of lane.waiting[stream]) {
            const x = queue.place(String(message.id), joinStart, radius);
            drawBall(view, x, laneY(fork, stream), radius, style(message, base));
          }
          drawLink(view, lane.lanes[stream], {
            from: -40,
            to: joinStart,
            y: laneY(fork, stream),
            radius: () => radius,
            style,
            barrier: queue.back,
            handoff: true,
          });
        }

        // The connection carries both streams' pieces on top, and the answer underneath, which
        // goes back along the call's lane.
        const requestY = y - half * 0.42;
        const responseY = y + half * 0.42;
        drawLink(view, lane.connection, {
          from: joinStart,
          to: view.width + 40,
          y: (x, message) => bend(fork, x, laneY(fork, streamOf(message.data)), requestY),
          radius: () => radius,
          style,
        });
        drawLink(view, lane.response, {
          from: view.width + 40,
          to: -40,
          y: (x) => bend(fork, x, laneY(fork, "call"), responseY),
          radius: () => radius,
          style,
        });
      });
      drawEnds(view);
    },
  };
}
