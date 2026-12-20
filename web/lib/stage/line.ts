/** The room between neighboring messages that queue. */
export const gap = 3;
/** Seconds without a frame after which messages jump to their places rather than glide there. */
const pause = 0.5;
/** How many times as fast as messages cross that one glides forward to a new place. */
const glideFactor = 1.5;

/**
 * Where a line of messages is drawn, front first, from one frame to the next, along the way they
 * go. None passes the one ahead of it: each stops behind it, and moves on when it does. One whose
 * place moves forward at once, such as when the one ahead of it in a queue leaves, glides there
 * instead of jumping, no faster than half again as fast as messages cross. One that joins the line
 * starts behind where the line's back was, so it glides into place too if the line has moved on.
 */
export class QueuedLine {
  private previous = new Map<string, number>();
  private next = new Map<string, number>();
  private time: number | undefined;
  private dt = Infinity;
  private speed = 0;
  /** The back of the message placed last, which the next one stops behind. */
  private ahead = Infinity;
  /** Where the line's back was on the last frame, if it was drawn a moment ago. */
  private lastBack: number | undefined;

  /**
   * Starts a frame at `now`, on a clock in seconds, of messages crossing `speed` a second, none of
   * which passes `front`.
   */
  frame(now: number, speed: number, front = Infinity): void {
    this.dt = this.time === undefined ? Infinity : now - this.time;
    this.time = now;
    this.lastBack = this.dt > pause ? undefined : this.ahead;
    this.previous = this.next;
    this.next = new Map();
    this.speed = speed;
    this.ahead = front;
  }

  /**
   * Places a message with `radius` that would be at `target`, behind those placed before it this
   * frame, and returns where it is drawn.
   */
  place(key: string, target: number, radius: number): number {
    const place = Math.min(target, this.ahead - gap - radius);
    const before =
      this.previous.get(key) ??
      (this.lastBack === undefined ? undefined : this.lastBack - gap - radius);
    const along =
      before === undefined || place <= before || this.dt > pause
        ? place
        : Math.min(place, before + this.speed * glideFactor * this.dt);
    this.ahead = along - radius;
    this.next.set(key, along);
    return along;
  }

  /** Keeps the messages placed after this behind `back`, as one that isn't placed but is there does. */
  block(back: number): void {
    this.ahead = Math.min(this.ahead, back);
  }

  /** The back of the line: of the message placed last, or the front if there is none. */
  get back(): number {
    return this.ahead;
  }

  /** What was kept for `key` on the last frame, such as where something started. */
  was(key: string): number | undefined {
    return this.previous.get(key);
  }

  /** Keeps `value` for `key` until the next frame. */
  keep(key: string, value: number): void {
    this.next.set(key, value);
  }
}
