import { describe, expect, it } from "vitest";

import { HoldLine, type HoldLineOptions } from "./hold";

/** A line of two streams sending a message a second each, which loses message 2 halfway. */
function line(scope: HoldLineOptions["scope"]) {
  return new HoldLine({
    latency: 10,
    streams: 2,
    rate: 2,
    scope,
    lossAt: (id) => (id === 2 ? 0.5 : null),
    resendDelay: 3,
  });
}

function run(hold: HoldLine, seconds: number) {
  for (let t = 0; t < seconds - 1e-9; t += 0.01) hold.advance(0.01);
}

describe("HoldLine", () => {
  it("sends the streams in turn, evenly spaced", () => {
    const hold = line("none");
    run(hold, 2.05);

    expect(hold.balls.map((ball) => [ball.id, ball.stream])).toEqual([
      [0, 1],
      [1, 0],
      [2, 1],
      [3, 0],
    ]);
    const positions = hold.balls.map((ball) => ball.at);
    expect(positions[0]! - positions[1]!).toBeCloseTo(0.05);
  });

  it("keeps every message where it is when its latency changes", () => {
    const hold = line("none");
    run(hold, 2.05);
    const before = hold.balls.map((ball) => ball.at);

    hold.latency = 20;
    hold.advance(1);
    const after = hold.balls.slice(0, before.length).map((ball) => ball.at);
    after.forEach((at, index) => expect(at - before[index]!).toBeCloseTo(1 / 20));
  });

  it("holds every message behind a loss on a connection, and its sender, until the resend", () => {
    // Message 2 leaves at 1.5 s and is lost halfway across at 6.5 s; it is sent again at 9.5 s,
    // and the resend fills its hole halfway across at 14.5 s.
    const hold = line("connection");
    run(hold, 6.7);

    expect(hold.holes.map((hole) => hole.id)).toEqual([2]);
    const behind = hold.balls.filter((ball) => ball.at < 0.5);
    expect(behind.length).toBeGreaterThan(0);
    expect(behind.every((ball) => ball.held)).toBe(true);
    expect(hold.balls.filter((ball) => ball.at > 0.5).every((ball) => !ball.held)).toBe(true);
    const sent = hold.balls.length;
    const positions = behind.map((ball) => ball.at);

    run(hold, 2);
    expect(hold.balls.length).toBe(sent);
    expect(hold.balls.filter((ball) => ball.at < 0.5).map((ball) => ball.at)).toEqual(positions);

    run(hold, 5.6);
    expect(hold.holes.map((hole) => hole.id)).toEqual([2]);
    expect(hold.balls.filter((ball) => ball.at < 0.5).map((ball) => ball.at)).toEqual(positions);
    run(hold, 0.2);
    expect(hold.holes).toEqual([]);
    expect(hold.balls.some((ball) => ball.id === 2 && ball.resent)).toBe(true);
    expect(hold.balls.every((ball) => !ball.held)).toBe(true);
  });

  it("sends the resend from the sender, which crosses at the line's pace to the hole", () => {
    // Message 2 is lost halfway across at 6.5 s and sent again at 9.5 s.
    const hold = line("stream");
    run(hold, 9.4);
    expect(hold.holes.map((hole) => hole.resend)).toEqual([null]);

    run(hold, 2.1);
    expect(hold.holes[0]!.resend).toBeCloseTo(0.2);
    // It keeps its place when the line's latency changes, and goes on at the new pace.
    hold.latency = 20;
    run(hold, 2);
    expect(hold.holes[0]!.resend).toBeCloseTo(0.3);

    // It fills the hole at 17.5 s, where the message was lost, and goes on from there.
    run(hold, 3.9);
    expect(hold.holes.map((hole) => hole.id)).toEqual([2]);
    run(hold, 0.2);
    expect(hold.holes).toEqual([]);
    const resent = hold.balls.find((ball) => ball.id === 2)!;
    expect(resent.resent).toBe(true);
    expect(resent.at).toBeGreaterThanOrEqual(0.5);
    expect(resent.at).toBeLessThan(0.51);
  });

  it("resends after the delay there is when the resend is due, even for a hole made before", () => {
    // Message 2 is lost at 6.5 s, so a resend delay of 5 s sends it again at 11.5 s.
    const hold = line("stream");
    run(hold, 6.7);
    expect(hold.holes.map((hole) => hole.id)).toEqual([2]);

    hold.resendDelay = 5;
    run(hold, 4.6);
    expect(hold.holes.map((hole) => hole.resend)).toEqual([null]);
    run(hold, 0.4);
    expect(hold.holes[0]!.resend).toBeGreaterThan(0);
  });

  it("holds only the lost message's own stream on a stream", () => {
    const hold = line("stream");
    run(hold, 7.5);

    const lostStream = hold.holes[0]!.stream;
    for (const ball of hold.balls.filter((ball) => ball.at < 0.5)) {
      expect(ball.held).toBe(ball.stream === lostStream);
    }
  });

  it("holds nothing and resends nothing for datagrams", () => {
    const hold = line("none");
    run(hold, 20);

    expect(hold.holes).toEqual([]);
    expect(hold.balls.some((ball) => ball.held || ball.id === 2)).toBe(false);
    expect(hold.delivered).toBeGreaterThan(0);
  });
});
