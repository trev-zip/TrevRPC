import { describe, expect, it } from "vitest";

import { HoldLine, type HoldLineOptions } from "./hold";

/**
 * Two streams that take turns sending a message a second between them, the first, message 0, at 1 s
 * on stream 1. Message 2, sent at 3 s on stream 1, is lost at 7 s, and sent again in its stream's
 * first turn from 9 s on, at 9 s, in place of message 8. The gate is 8 s from the sender.
 */
function line(scope: HoldLineOptions["scope"], options: Partial<HoldLineOptions> = {}) {
  return new HoldLine({
    latency: 10,
    streams: 2,
    rate: 1,
    scope,
    gate: 0.8,
    firstLoss: 2.5,
    lossEvery: 1000,
    lossAt: () => 0.4,
    resendDelay: 1.5,
    ...options,
  });
}

const frame = 1 / 64;

/** Runs `hold` until its clock shows just past `until` seconds. */
function run(hold: HoldLine, until: number) {
  while (hold.now < until + frame) hold.advance(frame);
}

const ids = (balls: readonly { id: number }[]) => balls.map((ball) => ball.id);

describe("HoldLine", () => {
  it("sends the streams in turn, evenly spaced", () => {
    const hold = line("none");
    run(hold, 4);
    expect(hold.balls.map((ball) => [ball.id, ball.stream])).toEqual([
      [0, 1],
      [1, 0],
      [2, 1],
      [3, 0],
    ]);
    expect(hold.balls[0]!.at - hold.balls[1]!.at).toBeCloseTo(0.1);
  });

  it("keeps every message where it is when its latency changes", () => {
    const hold = line("none");
    run(hold, 4);
    const before = hold.balls.map((ball) => ball.at);
    hold.latency = 20;
    hold.advance(0.5);
    hold.balls.forEach((ball, index) => expect(ball.at - before[index]!).toBeCloseTo(0.5 / 20));
  });

  it("keeps messages coming after a loss, and stacks them at the gate", () => {
    const hold = line("connection");
    run(hold, 7);
    expect(ids(hold.holes)).toEqual([2]);
    // Those behind the loss are held up, though they go on, and those ahead of it aren't.
    expect(ids(hold.balls.filter((ball) => ball.held))).toEqual([3, 4, 5, 6]);
    expect(ids(hold.balls.filter((ball) => !ball.held))).toEqual([0, 1]);

    // Message 3 arrives at 12 s, and one more each second until the resend does at 17 s.
    run(hold, 11);
    expect(ids(hold.waiting)).toEqual([]);
    run(hold, 12);
    expect(ids(hold.waiting)).toEqual([3]);
    run(hold, 16);
    expect(ids(hold.waiting)).toEqual([3, 4, 5, 6, 7]);
  });

  it("delivers the stack at once when the resend arrives", () => {
    const hold = line("connection");
    run(hold, 9);
    const resend = hold.balls.find((ball) => ball.resent)!;
    expect(resend.id).toBe(2);
    expect(resend.at).toBeCloseTo(0, 1);
    // What is sent behind the resend waits for nothing.
    run(hold, 10);
    expect(hold.balls.at(-1)).toMatchObject({ id: 8, held: false });

    run(hold, 16.9);
    expect(resend.count).toBe(1);
    run(hold, 17);
    expect(hold.holes).toEqual([]);
    expect(hold.waiting).toEqual([]);
    // The resend and messages 3 to 7.
    expect(resend.count).toBe(6);
  });

  it("holds only the lost message's own stream on a stream", () => {
    const hold = line("stream");
    run(hold, 16);
    expect(ids(hold.waiting)).toEqual([4, 6]);
    run(hold, 17);
    expect(hold.balls.find((ball) => ball.resent)!.count).toBe(3);
  });

  it("goes on holding what is behind another loss", () => {
    // Message 5, sent at 6 s, is lost at 10 s, and sent again at 12 s, to arrive at 20 s.
    const hold = line("connection", { lossEvery: 3 });
    run(hold, 11);
    expect(ids(hold.holes)).toEqual([2, 5]);
    run(hold, 17);
    // The first resend lets messages 3 and 4 go, and not those behind message 5.
    expect(hold.balls.find((ball) => ball.id === 2)!.count).toBe(3);
    expect(ids(hold.waiting)).toEqual([6, 7]);
  });

  it("holds nothing and resends nothing for datagrams, which keep the same time", () => {
    const stream = line("stream");
    const datagrams = line("none");
    for (const until of [5, 8, 11]) {
      run(stream, until);
      run(datagrams, until);
      const without = stream.balls.filter((ball) => !ball.resent);
      expect(datagrams.balls.map(({ id, at }) => [id, at])).toEqual(
        without.map(({ id, at }) => [id, at]),
      );
    }
    run(datagrams, 30);
    expect(datagrams.lost).toBe(1);
    expect(datagrams.waiting).toEqual([]);
    expect(datagrams.balls.some((ball) => ball.held || ball.resent)).toBe(false);
  });
});
