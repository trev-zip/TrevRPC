import { World, type Message } from "$lib/sim";
import {
  across,
  drawEnds,
  drawLink,
  drawPipe,
  drawRowLabel,
  drawText,
  drawWall,
  isCompact,
  layoutRows,
  progressAt,
  type BallStyle,
  type Scene,
} from "$lib/stage";

/** Seconds a message takes to cross the stage, over either network. */
const latency = 2.2;
/** Seconds between the messages the client sends. */
const interval = 0.45;
/** Where Wi-Fi stops getting through, as a fraction of the stage's width. */
const wallAt = 0.25;
/**
 * Seconds after Wi-Fi fails that the client gives it up, standing for the few round trips without an
 * answer that it takes. What it sent meanwhile is lost.
 */
const noticeDelay = 1.2;
/** Seconds that Wi-Fi is out, and after which the client goes back to it once it works again. */
const outage = 6;
const returnDelay = 1;
/**
 * Seconds from one failure of Wi-Fi to the next, and until the first, early enough that the still
 * frame of visitors who prefer reduced motion shows mobile data carrying the messages.
 */
const cycle = 13;
const firstFailure = 1.3;
/** Messages a second that enter mobile data at most, so that those sent again don't overlap. */
const resendRate = 6;

type Packet = { number: number; resent: boolean };

/**
 * One connection with a path over Wi-Fi and a backup path over mobile data, carrying one call's
 * numbered messages. Now and then Wi-Fi stops getting through: the messages on their way to where
 * it fails are lost, until the client gives the path up, sends them again over mobile data, and goes
 * on there. It goes back to Wi-Fi once that works again.
 */
export function createMultipathScene(): Scene {
  const world = new World();
  let width = 1000;
  let wifiWorks = true;
  let active: "wifi" | "mobile" = "wifi";
  /** The messages lost since Wi-Fi failed, which the client has yet to send again. */
  let lost: number[] = [];

  const wall = () => progressAt(width, wallAt * width);
  const wifi = world.link<Packet>({
    latency,
    lossAt: () => (wifiWorks ? null : wall()),
    onLose: ({ data }) => {
      // The client sent those on their way when it gave Wi-Fi up again already.
      if (active === "wifi") lost.push(data.number);
    },
  });
  const mobile = world.link<Packet>({ latency, bandwidth: resendRate });

  let next = 1;
  world.every(interval, () => {
    const link = active === "wifi" ? wifi : mobile;
    link.send({ data: { number: next++, resent: false } });
  });

  const giveUp = () => {
    active = "mobile";
    const underWay = wifi.flying.filter((message) => message.lossAt !== null);
    const numbers = [...lost, ...underWay.map((message) => message.data.number)];
    lost = [];
    for (const number of numbers) mobile.send({ data: { number, resent: true } });
  };
  world.every(
    cycle,
    () => {
      wifiWorks = false;
      // Messages past the failure still arrive; those short of it never will.
      for (const message of wifi.flying) {
        if (wifi.progress(message) < wall()) message.lossAt = wall();
      }
      world.after(noticeDelay, giveUp);
      world.after(outage, () => {
        wifiWorks = true;
      });
      world.after(outage + returnDelay, () => {
        active = "wifi";
      });
    },
    firstFailure,
  );

  return {
    step: (dt) => world.advance(dt),
    stretch: (factor) => world.stretch(factor),
    draw(view) {
      width = view.width;
      const { palette } = view;
      const compact = isCompact(view);
      const layout = layoutRows(view, {
        rows: 2,
        below: 22,
        maxRowHeight: 150,
        half: (rowHeight) => Math.min(rowHeight * 0.2, 26),
      });
      const radius = layout.half * 0.56;
      const style = (message: Message<Packet>, base: BallStyle): BallStyle => ({
        ...base,
        label: String(message.data.number % 100),
        text: palette.messageForeground,
        ring: message.data.resent ? palette.foreground : undefined,
      });

      const carrying = { text: "carrying the call", color: palette.foreground };
      const wifiStatus = () => {
        if (active === "wifi") {
          return wifiWorks ? carrying : { text: "no answer", color: palette.lost };
        }
        return wifiWorks
          ? { text: "works again", color: palette.foregroundSubtle }
          : { text: "given up", color: palette.lost };
      };
      const paths = [
        { id: "wifi", name: "Wi-Fi", link: wifi, status: wifiStatus() },
        {
          id: "mobile",
          name: compact ? "Mobile data (backup)" : "Mobile data, the backup path",
          link: mobile,
          status:
            active === "mobile"
              ? carrying
              : { text: "open, standing by", color: palette.foregroundSubtle },
        },
      ];
      paths.forEach(({ id, name, link, status }, index) => {
        const y = layout.rows[index]!;
        drawPipe(view, y, layout.half);
        drawRowLabel(view, layout, y, name, {
          color: active === id ? palette.foreground : palette.foregroundSubtle,
        });
        drawText(view, status.text, layout.right, y + layout.half + 18, {
          align: "right",
          color: status.color,
          size: compact ? 11 : 12,
          weight: status === carrying ? 600 : 500,
        });
        drawLink(view, link, { ...across(view, "server"), y, radius: () => radius, style });
        if (id === "wifi" && !wifiWorks) {
          drawWall(view, view.width * wallAt, y, layout.half, "out of range");
        }
      });
      drawEnds(view);
    },
  };
}
