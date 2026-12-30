/**
 * What a lost message holds up at the receiver until it is resent.
 *
 * - `connection`: every message sent after it, from every stream, as one TCP byte stream does to
 *   gRPC's and Connect's calls.
 * - `stream`: the messages sent after it on its own stream, as a QUIC stream does.
 * - `none`: nothing, and it is never resent, as with datagrams.
 */
export type HoldScope = "connection" | "stream" | "none";

export type HoldLineOptions = {
  /** Seconds a message takes to cross, from 0 to 1, which `latency` can change later. */
  latency: number;
  /** How many streams messages are spread over, in turn. */
  streams: number;
  /** Messages a second sent over all the streams together. */
  rate: number;
  scope: HoldScope;
  /** Where along the line, from 0 to 1, the receiver holds what it can't deliver yet. */
  gate: number;
  /** Seconds until the first message that will be lost is sent. */
  firstLoss: number;
  /** Seconds from sending one message that will be lost to the next, which `lossEvery` can change later. */
  lossEvery: number;
  /** Where along the line the `n`th loss happens, counted from 0, which is before the gate. */
  lossAt: (n: number) => number;
  /**
   * Seconds after a loss that the sender learns of it, which `resendDelay` can change later. The
   * lost message then goes again in its stream's next turn, in place of a new one.
   */
  resendDelay: number;
};

export type HoldBall = {
  readonly id: number;
  readonly stream: number;
  /** How far along the line it is, from 0 to 1. */
  at: number;
  /** Whether this is a lost message sent again. */
  readonly resent: boolean;
  /** Whether it is behind a lost message that holds it up, so that it will wait at the gate. */
  held: boolean;
  /** How many messages it is: more than one for a resend and the stack it let go, delivered at once. */
  count: number;
  /** Where along the line it will be lost, or null if it gets through. */
  readonly lossAt: number | null;
};

/** A lost message that hasn't arrived again yet. */
export type Hole = {
  readonly id: number;
  readonly stream: number;
  /** Where it would be had it not been lost: it moves on with the others, up to the gate. */
  at: number;
  readonly since: number;
  /** The message sent again, once it is. */
  resend: HoldBall | null;
};

/** A message lost where and when it was. */
export type Loss = { readonly stream: number; readonly at: number; readonly time: number };

/**
 * Messages crossing a lossy line to a receiver that delivers them in order. What follows a lost
 * message keeps coming, but the receiver can't deliver it: it stacks up at the gate until the lost
 * message, sent again, arrives there, and then all of it is delivered at once.
 *
 * Lines with the same options but for their scope send the same messages at the same times and lose
 * the same ones, so that only what a loss holds up differs. One of datagrams leaves out the resends.
 */
export class HoldLine {
  now = 0;
  /** Seconds a message takes to cross. Changing it keeps every message where it is. */
  latency: number;
  lossEvery: number;
  resendDelay: number;
  /** The messages on their way, and those delivered, up to the end of the line. */
  readonly balls: HoldBall[] = [];
  /** The messages that wait at the gate, in the order they arrived. */
  readonly waiting: HoldBall[] = [];
  readonly holes: Hole[] = [];
  /** Recent losses, for a drawing to flash. */
  readonly losses: Loss[] = [];
  lost = 0;
  private nextId = 0;
  private nextLoss: number;
  private sentLost = 0;

  constructor(private readonly options: HoldLineOptions) {
    this.latency = options.latency;
    this.lossEvery = options.lossEvery;
    this.resendDelay = options.resendDelay;
    this.nextLoss = options.firstLoss;
  }

  /** Whether a lost message that arrives after `ball` holds it up. */
  private holds(ball: HoldBall): boolean {
    const { scope } = this.options;
    if (scope === "none") return false;
    return this.holes.some(
      (hole) =>
        hole.id < ball.id &&
        (scope === "connection" || hole.stream === ball.stream) &&
        (hole.resend === null || hole.resend.at < ball.at),
    );
  }

  /** Sends what `stream` has to in its turn at `due`: a lost message again, or a new one. */
  private send(stream: number, due: number) {
    const at = (this.now - due) / this.latency;
    const again = this.holes.find(
      (hole) =>
        hole.stream === stream &&
        hole.resend === null &&
        due - hole.since >= this.resendDelay - 1e-9,
    );
    if (again) {
      if (this.options.scope === "none") {
        this.holes.splice(this.holes.indexOf(again), 1);
        return;
      }
      again.resend = {
        id: again.id,
        stream,
        at,
        resent: true,
        held: false,
        count: 1,
        lossAt: null,
      };
      this.balls.push(again.resend);
      return;
    }
    let lossAt: number | null = null;
    if (due >= this.nextLoss) {
      lossAt = this.options.lossAt(this.sentLost++);
      this.nextLoss = due + this.lossEvery;
    }
    this.balls.push({
      id: this.nextId++,
      stream,
      at,
      resent: false,
      held: false,
      count: 1,
      lossAt,
    });
  }

  /** Has `ball` wait at the gate if it is held up, or deliver what waited for it. */
  private arrive(ball: HoldBall) {
    if (ball.resent) {
      this.holes.splice(
        this.holes.findIndex((hole) => hole.resend === ball),
        1,
      );
    }
    if (this.holds(ball)) {
      this.balls.splice(this.balls.indexOf(ball), 1);
      this.waiting.push(ball);
      return;
    }
    for (let index = 0; index < this.waiting.length;) {
      if (this.holds(this.waiting[index]!)) {
        index++;
        continue;
      }
      ball.count += this.waiting.splice(index, 1)[0]!.count;
    }
  }

  /** Moves the line on by `dt` seconds. */
  advance(dt: number): void {
    const { gate, rate, streams } = this.options;
    const before = this.now;
    this.now += dt;
    const step = dt / this.latency;

    for (const hole of this.holes) hole.at = Math.min(gate, hole.at + step);
    // Front first, so that a resend lets go only what arrived before it.
    for (const ball of this.balls.toSorted((a, b) => b.at - a.at)) {
      const from = ball.at;
      ball.at += step;
      if (ball.lossAt !== null && ball.at >= ball.lossAt) {
        this.balls.splice(this.balls.indexOf(ball), 1);
        this.lost++;
        const { id, stream, lossAt: at } = ball;
        this.losses.push({ stream, at, time: this.now });
        this.holes.push({ id, stream, at, since: this.now, resend: null });
      } else if (from < gate && ball.at >= gate) {
        this.arrive(ball);
      } else if (ball.at > 1) {
        this.balls.splice(this.balls.indexOf(ball), 1);
      }
    }

    // The streams take turns, evenly spaced: turn 0 is due at 0.
    for (let turn = Math.floor(before * rate) + 1; turn <= Math.floor(this.now * rate); turn++) {
      this.send(turn % streams, turn / rate);
    }
    for (const ball of this.balls) ball.held = ball.at < gate && this.holds(ball);

    while (this.losses.length > 0 && this.now - this.losses[0]!.time > 1) this.losses.shift();
  }
}
