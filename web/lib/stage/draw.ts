import type { Effect, Link, Message } from "$lib/sim";

import { mix } from "./color";
import { gap, QueuedLine } from "./line";
import type { Palette } from "./tokens";

/**
 * What a scene draws on: a canvas context in CSS pixels, its size, how many device pixels the
 * canvas has per CSS pixel, and the theme's colors.
 */
export type View = {
  ctx: CanvasRenderingContext2D;
  width: number;
  height: number;
  ratio: number;
  palette: Palette;
};

/** The color behind a stage: that of the page's band it fills, the surface at 60% over the background. */
export function bandColor(palette: Palette): string {
  return mix(palette.background, palette.surface, 0.6);
}

const fontFamily = 'ui-sans-serif, system-ui, sans-serif, "Apple Color Emoji", "Segoe UI Emoji"';

/** The page's content column, which `inset` lines labels up with: max-w-6xl. */
const contentWidth = 1152;

/** Whether the stage is narrow enough, as on a phone, to draw smaller labels. */
export function isCompact(view: View): boolean {
  return view.width < 640;
}

/** How far labels sit from the stage's sides, so that they line up with the page's text. */
export function inset(view: View): number {
  const padding = view.width >= 768 ? 32 : 16;
  return Math.max(padding, (view.width - contentWidth) / 2 + padding);
}

export type TextOptions = {
  align?: CanvasTextAlign;
  baseline?: CanvasTextBaseline;
  color?: string;
  size?: number;
  weight?: number;
  alpha?: number;
};

function font(view: View, options: TextOptions) {
  return `${options.weight ?? 500} ${options.size ?? (isCompact(view) ? 11 : 13)}px ${fontFamily}`;
}

/** How wide `text` is drawn with `options`, in CSS pixels. */
export function textWidth(view: View, text: string, options: TextOptions = {}): number {
  view.ctx.font = font(view, options);
  return view.ctx.measureText(text).width;
}

export function drawText(
  view: View,
  text: string,
  x: number,
  y: number,
  options: TextOptions = {},
) {
  const { ctx } = view;
  ctx.save();
  ctx.globalAlpha = options.alpha ?? 1;
  ctx.font = font(view, options);
  ctx.textAlign = options.align ?? "left";
  ctx.textBaseline = options.baseline ?? "alphabetic";
  ctx.fillStyle = options.color ?? view.palette.foregroundSubtle;
  ctx.fillText(text, x, y);
  ctx.restore();
}

/** A point of a pipe's outline: at `x`, the pipe is `half` from its center line to each wall. */
export type PipePoint = { x: number; half: number };

/**
 * A horizontal pipe centered on `y` whose walls follow `outline` from left to right, so that it
 * can narrow on the way. By default it runs off both sides of the stage at one thickness.
 */
export function drawPipe(view: View, y: number, half: number | PipePoint[]) {
  const { ctx, palette } = view;
  const outline =
    typeof half === "number"
      ? [
          { x: -2, half },
          { x: view.width + 2, half },
        ]
      : half;
  const trace = (side: number, points: PipePoint[]) => {
    points.forEach((point, i) => {
      if (i === 0) ctx.moveTo(point.x, y + side * point.half);
      else ctx.lineTo(point.x, y + side * point.half);
    });
  };
  ctx.beginPath();
  trace(-1, outline);
  for (const point of [...outline].reverse()) ctx.lineTo(point.x, y + point.half);
  ctx.closePath();
  ctx.fillStyle = palette.sunken;
  ctx.fill();

  ctx.lineWidth = 1;
  ctx.strokeStyle = palette.line;
  for (const side of [-1, 1]) {
    ctx.beginPath();
    trace(side, outline);
    ctx.stroke();
  }
}

export type BallStyle = {
  fill: string;
  edge: string;
  alpha: number;
  /** A ring around the ball, to mark it out, such as a resend or a request that breaks its rules. */
  ring?: string;
  /** Text inside the ball, such as a frame number, and its color. */
  label?: string;
  text?: string;
};

/** A handshake packet, which is no protobuf message, so it is drawn hollow. */
export function handshake(view: View, base: BallStyle): BallStyle {
  return { ...base, fill: view.palette.surface, edge: view.palette.foreground };
}

export function drawBall(view: View, x: number, y: number, r: number, style: BallStyle) {
  if (r <= 0.2 || style.alpha <= 0) return;
  const { ctx } = view;
  ctx.globalAlpha = style.alpha;
  ctx.beginPath();
  ctx.arc(x, y, r, 0, Math.PI * 2);
  ctx.fillStyle = style.fill;
  ctx.fill();
  ctx.lineWidth = Math.max(1, r * 0.14);
  ctx.strokeStyle = style.edge;
  ctx.stroke();
  if (style.ring) {
    ctx.beginPath();
    ctx.arc(x, y, r + 2.5, 0, Math.PI * 2);
    ctx.lineWidth = 2;
    ctx.strokeStyle = style.ring;
    ctx.stroke();
  }
  ctx.globalAlpha = 1;
  if (style.label && r >= 6) {
    drawText(view, style.label, x, y + 0.5, {
      align: "center",
      baseline: "middle",
      size: Math.round(r * 0.95),
      weight: 700,
      color: style.text ?? style.edge,
      alpha: style.alpha,
    });
  }
}

/** A lost message's red flash, `age` of the way from the loss, 0, to gone, 1. */
export function drawLoss(view: View, x: number, y: number, r: number, age: number) {
  const { ctx, palette } = view;
  drawBall(view, x, y, r * (1 + age * 0.6), {
    fill: palette.lost,
    edge: palette.lost,
    alpha: (1 - age) * 0.6,
  });
  ctx.globalAlpha = 1 - age;
  ctx.strokeStyle = palette.lost;
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.arc(x, y, r * (1.3 + age * 1.8), 0, Math.PI * 2);
  ctx.stroke();
  ctx.globalAlpha = 1;
}

/** Rows of pipes, one under another, with the room each row's labels need. */
export type Layout = {
  /** The center line of each row's pipe. */
  rows: number[];
  rowHeight: number;
  /** Half the thickness of each pipe. */
  half: number;
  /** Where labels start on the left and end on the right. */
  left: number;
  right: number;
};

export type LayoutOptions = {
  rows: number;
  /** Half the thickness of each pipe, for rows of a given height. */
  half: (rowHeight: number) => number;
  /** Room above each pipe for its label, and below it for a note. */
  above?: number;
  below?: number;
  /** The tallest a row gets, so that a few rows don't spread out over a tall stage. */
  maxRowHeight?: number;
};

/** Room at the bottom of the stage for the labels of its two ends. */
const footer = 26;

export function layoutRows(view: View, options: LayoutOptions): Layout {
  const compact = isCompact(view);
  const above = options.above ?? (compact ? 20 : 24);
  const below = options.below ?? 0;
  const top = 12;
  const available = view.height - top - footer;
  const rowHeight = Math.min(available / options.rows, options.maxRowHeight ?? 150);
  const start = top + (available - rowHeight * options.rows) / 2;
  const rows = Array.from(
    { length: options.rows },
    (_, i) => start + rowHeight * i + above + (rowHeight - above - below) / 2,
  );
  const side = inset(view);
  return { rows, rowHeight, half: options.half(rowHeight), left: side, right: view.width - side };
}

/**
 * Names the ends of the stage under its pipes: the sender of messages that run right on the left,
 * and their receiver on the right.
 */
export function drawEnds(view: View, left = "Client", right = "Server") {
  const y = view.height - 10;
  const side = inset(view);
  const options = { color: view.palette.foreground, weight: 600, size: isCompact(view) ? 11 : 13 };
  drawText(view, `← ${left}`, side, y, options);
  drawText(view, `${right} →`, view.width - side, y, { ...options, align: "right" });
}

/** A label above a row's pipe, on the left or the right. */
export function drawRowLabel(
  view: View,
  layout: Layout,
  y: number,
  text: string,
  options: TextOptions & { side?: "left" | "right" } = {},
) {
  const right = options.side === "right";
  drawText(view, text, right ? layout.right : layout.left, y - layout.half - 9, {
    color: view.palette.foreground,
    weight: 600,
    ...options,
    align: right ? "right" : "left",
  });
}

/** How far off the stage messages start and end, so that they fly in and out of view. */
const offstage = 40;

/** The ends of a link that runs across the whole stage, to the server on the right or back to the client. */
export function across(view: View, to: "server" | "client") {
  return to === "server"
    ? { from: -offstage, to: view.width + offstage }
    : { from: view.width + offstage, to: -offstage };
}

/** How far along a link that runs `across` a stage `width` wide to the server `x` is, from 0 to 1. */
export function progressAt(width: number, x: number): number {
  return (x + offstage) / (width + 2 * offstage);
}

/** A wall across a pipe at `x`, where messages stop, with what it is under it. */
export function drawWall(view: View, x: number, y: number, half: number, label: string) {
  const { ctx, palette } = view;
  ctx.save();
  ctx.fillStyle = palette.lost;
  ctx.fillRect(x - 3, y - half - 6, 6, half * 2 + 12);
  ctx.restore();
  drawText(view, label, x, y + half + 22, {
    align: "center",
    color: palette.lost,
    size: isCompact(view) ? 11 : 12,
    weight: 600,
  });
}

/** Where and how a link's messages are drawn. */
export type LinkDrawing<T> = {
  /** Where messages enter and leave the pipe; `to` is left of `from` for a link running leftwards. */
  from: number;
  to: number;
  /**
   * The height of the lane messages run along, or the height of a message's lane at each `x`, for
   * a lane that bends, such as one that joins another.
   */
  y: number | ((x: number, message: Message<T>) => number);
  /** The radius of a message. */
  radius: (message: Message<T>) => number;
  /** Changes to a message's default look. */
  style?: (message: Message<T>, base: BallStyle) => BallStyle;
  /** How many queued messages are shown at most. */
  maxQueue?: number;
  /** A point no crossing message passes, such as the back of another link's queue. */
  barrier?: number;
  /** Whether delivered messages go on into another link, which draws them from there. */
  handoff?: boolean;
  /** Whether lost messages vanish without a flash, as one another link takes over from does. */
  quietLosses?: boolean;
};

/** Where each link's messages were last drawn, along the link, so that what happens next starts there. */
const lines = new WeakMap<Link<never>, QueuedLine>();

/**
 * Draws a link's messages: queued behind where it starts, crossing, and what just happened to them.
 * They form one line, front to back: those just delivered and leaving, those crossing, and those
 * queued. None passes the one ahead of it: one that catches up stops behind it, and moves on when
 * it does. Returns where the back of the queue is.
 */
export function drawLink<T>(view: View, link: Link<T>, drawing: LinkDrawing<T>): number {
  const { palette } = view;
  const direction = Math.sign(drawing.to - drawing.from) || 1;
  const length = Math.abs(drawing.to - drawing.from);
  const speed = length / link.latency;
  const x = (along: number) => drawing.from + direction * along;
  const base: BallStyle = { fill: palette.message, edge: palette.messageEdge, alpha: 1 };
  const style = (message: Message<T>) => drawing.style?.(message, base) ?? base;

  const key = link as unknown as Link<never>;
  const line = lines.get(key) ?? new QueuedLine();
  lines.set(key, line);
  const front =
    drawing.barrier === undefined ? Infinity : (drawing.barrier - drawing.from) * direction;
  line.frame(link.now, speed, front);
  const follow = (message: Message<T>, target: number) =>
    line.place(`m${message.id}`, target, drawing.radius(message));
  const lane = drawing.y;
  const y = (message: Message<T>, along: number) =>
    typeof lane === "number" ? lane : lane(x(along), message);
  const draw = (message: Message<T>, along: number, look: BallStyle) =>
    drawBall(view, x(along), y(message, along), drawing.radius(message), look);
  const startOf = (effect: Effect<T>) => {
    const id = `e${effect.kind}${effect.message.id}:${effect.at}`;
    const start = line.was(id) ?? line.was(`m${effect.message.id}`) ?? effect.progress * length;
    line.keep(id, start);
    return start;
  };

  // Delivered messages carry on out of the pipe at the speed they crossed, frontmost first.
  if (!drawing.handoff) {
    const leaving = link.effects
      .filter((effect) => effect.kind === "delivered")
      .map((effect) => ({ effect, along: startOf(effect) + speed * (link.now - effect.at) }))
      .sort((a, b) => b.along - a.along);
    for (const { effect, along } of leaving) {
      const message = effect.message;
      line.block(along - drawing.radius(message));
      const age = (link.now - effect.at) / link.linger;
      draw(message, along, { ...style(message), alpha: 1 - age ** 3 });
    }
  }

  const flying = [...link.flying].sort((a, b) => link.progress(b) - link.progress(a));
  for (const message of flying) {
    // A message leaves from the head of the queue, where it waited.
    const head = -(drawing.radius(message) + gap);
    draw(message, follow(message, head + link.progress(message) * (length - head)), style(message));
  }

  // Queued messages line up behind the start.
  let tail = 0;
  link.queue.forEach((message, index) => {
    const along = follow(message, -(drawing.radius(message) + gap));
    tail = Math.min(tail, along - drawing.radius(message) - gap);
    if (index < (drawing.maxQueue ?? Infinity)) draw(message, along, style(message));
  });

  for (const effect of link.effects) {
    if (effect.kind === "delivered") continue;
    const message = effect.message;
    const start = startOf(effect);
    const age = (link.now - effect.at) / link.linger;
    const at = y(message, start);
    const r = drawing.radius(message);
    switch (effect.kind) {
      case "lost":
        if (!drawing.quietLosses) drawLoss(view, x(start), at, r, age);
        break;
      case "dropped":
        // Dropped from where it waited, it falls out of the pipe and fades.
        drawBall(view, x(start), at + 70 * age * age, r, {
          ...style(message),
          fill: palette.messageStale,
          edge: palette.mark,
          alpha: 1 - age,
        });
        break;
    }
  }

  return x(tail);
}

/** A thin bar that fills from left to right, for a race or a counter. */
export function drawBar(
  view: View,
  x: number,
  y: number,
  width: number,
  fraction: number,
  color: string,
) {
  const { ctx, palette } = view;
  ctx.beginPath();
  ctx.roundRect(x, y, width, 4, 2);
  ctx.fillStyle = palette.fill;
  ctx.fill();
  if (fraction > 0) {
    ctx.beginPath();
    ctx.roundRect(x, y, width * Math.min(1, fraction), 4, 2);
    ctx.fillStyle = color;
    ctx.fill();
  }
}
