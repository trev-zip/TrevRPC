import { World, type Link, type Message } from "$lib/sim";
import {
  across,
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  isCompact,
  layoutRows,
  type BallStyle,
  type Scene,
} from "$lib/stage";

/** Seconds a piece takes to cross the stage. */
const latency = 1.4;
/** Pieces a second the connection carries: the link is the bottleneck. */
const capacity = 4;
/** Pieces of the backup the client keeps queued, so that it always has one ready to send. */
const backlog = 6;
/**
 * The pieces the call's request goes in, and how often the app makes the call, in seconds, on a
 * stage that doesn't stretch: a stretch adds the time it adds to the call's round trip.
 */
const callPieces = 4;
const callEvery = 6.5;

type Piece = {
  /** The call the piece belongs to, or null for the backup's. */
  call: number | null;
  /** Its piece of the call, from 1. */
  index: number;
  urgency: number;
  /** Its turn among the pieces of its urgency, which take turns between their calls. */
  turn: number;
};

type Row = { name: string; short: string; backupUrgency: number };

const rows: Row[] = [
  {
    name: "Same priority: the call takes turns with the backup",
    short: "Same priority",
    backupUrgency: 3,
  },
  {
    name: "Backup at urgency 7: the call goes first",
    short: "Backup at urgency 7",
    backupUrgency: 7,
  },
];

type Lane = {
  request: Link<Piece>;
  response: Link<Piece>;
  /** The latest call, when the app made it, and how long it took to answer once it has been. */
  call: number;
  calledAt: number;
  arrived: number;
  answeredIn: number | null;
};

/**
 * A backup uploading on the same connection as a call the app makes now and then, whose request
 * goes in several pieces. The client sends what it has queued by priority: at one urgency the
 * calls take turns, so the call's pieces alternate with the backup's, and with the backup at
 * urgency 7 they go ahead of it. The server answers the call once all its pieces have arrived.
 */
export function createPriorityScene(): Scene {
  const world = new World();
  let stretch = 1;
  const lanes: Lane[] = rows.map((row) => {
    let backupTurn = 0;
    const lane: Lane = {
      call: -1,
      calledAt: 0,
      arrived: 0,
      answeredIn: null,
      response: world.link<Piece>({
        latency,
        onDeliver: () => {
          // Less what a stretch adds to the call's round trip, so that it reads as on any stage.
          const stretched = 2 * (lane.request.latency - latency);
          lane.answeredIn = world.now - lane.calledAt - stretched;
        },
      }),
      request: world.link<Piece>({
        latency,
        bandwidth: capacity,
        order: (a, b) => a.urgency - b.urgency || a.turn - b.turn,
        onDeliver: (message) => {
          const piece = message.data;
          if (piece.call !== lane.call || ++lane.arrived < callPieces) return;
          // The answer is one small message, which is no piece of the request.
          lane.response.send({ data: { ...piece, index: 0 } });
        },
      }),
    };
    const queued = (backup: boolean) =>
      lane.request.queue.filter((message) => (message.data.call === null) === backup);

    world.every(0.05, () => {
      for (let count = queued(true).length; count < backlog; count++) {
        lane.request.send({
          data: { call: null, index: 0, urgency: row.backupUrgency, turn: backupTurn++ },
        });
      }
    });
    const call = () => {
      lane.call++;
      lane.calledAt = world.now;
      lane.arrived = 0;
      lane.answeredIn = null;
      // The call's first piece takes the next turn, and the rest every other turn after it.
      const next = queued(true)[0]?.data.turn ?? backupTurn;
      for (let index = 1; index <= callPieces; index++) {
        lane.request.send({
          data: { call: lane.call, index, urgency: 3, turn: next - 1.5 + index },
        });
      }
      world.after(callEvery + 2 * latency * (stretch - 1), call);
    };
    world.after(latency + 0.6, call);
    return lane;
  });
  // The backup has been running a while, so its pieces fill the pipe from the start, and the first
  // call comes soon after.
  world.advance(latency);

  return {
    step: (dt) => world.advance(dt),
    stretch: (factor) => {
      stretch = factor;
      world.stretch(factor);
    },
    draw(view) {
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: rows.length,
        below: 12,
        maxRowHeight: 150,
        half: (rowHeight) => Math.min(rowHeight * 0.24, 30),
      });
      const toServer = across(view, "server");
      const toClient = across(view, "client");
      // Pieces leave up to `capacity` a second, so they must be small enough to fit that far apart
      // at the speed they cross.
      const spacing = (view.width + 80) / lanes[0]!.request.latency / capacity;
      const radius = Math.max(4, Math.min(layout.half * 0.36, (spacing - 6) / 2));
      // The call's request pieces are numbered, and they and its answer ringed; the backup is plain.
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
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, compact ? row.short : row.name);

        const waiting = lane.request.queue.filter((message) => message.data.call === lane.call);
        let status = "";
        if (lane.answeredIn !== null) {
          status = `Save answered in ${lane.answeredIn.toFixed(1)} s`;
        } else if (lane.call >= 0) {
          status = `Save: ${callPieces - waiting.length} of ${callPieces} pieces sent`;
        }
        drawRowLabel(view, layout, y, status, {
          side: "right",
          color: lane.answeredIn !== null ? palette.foreground : palette.foregroundSubtle,
          size: compact ? 11 : 12,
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
