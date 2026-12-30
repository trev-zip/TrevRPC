import { createEffect, createSignal, onSettled, untrack } from "solid-js";

import { bandColor, type View } from "./draw";
import { reducedMotion } from "./motion";
import { onPaletteChange, palette } from "./palette";
import { onTick } from "./ticker";

/** An animation: a simulation that moves on in time and draws itself. */
export type Scene = {
  /** Moves the scene on by `dt` seconds. */
  step(dt: number): void;
  /** Draws the scene as it is now. */
  draw(view: View): void;
  /**
   * Makes the time messages take to cross the stage `factor` times what the scene was timed for,
   * from 1 up, which a stage wider than `timedWidth` asks for. What else the scene times, such as
   * how often it sends, stays as it is.
   */
  stretch?(factor: number): void;
  /**
   * Seconds the scene runs ahead before it is first drawn, once it is stretched, in place of the
   * usual 4: for one that takes longer on a wide stage to get to what its still frame should show.
   */
  prewarm?(): number;
};

/** How far ahead `scene` runs before it is first drawn, so it never starts empty. */
export function prewarmSeconds(scene: Scene): number {
  return scene.prewarm?.() ?? 4;
}
/** The longest step a frame takes, so that a stalled tab does not jump the scene ahead. */
const maxStep = 1 / 15;
/**
 * The widest stage a scene is timed for. A message crosses the stage in a set time, so on a wider
 * one it would move faster, too fast to follow on a desktop screen, and the messages sent in that
 * time would spread out over it. A wider stage stretches its scene's crossings instead, in
 * proportion to its width: messages move no more pixels a second than on a stage this wide, and as
 * many fill each pixel of the way.
 */
const timedWidth = 640;
/** The most canvas pixels a stage draws per CSS pixel, which more would cost without showing. */
const maxRatio = 2;

/** The device pixels a canvas has per CSS pixel. */
function pixelRatio() {
  return Math.min(maxRatio, window.devicePixelRatio || 1);
}

type StageProps = {
  /** The scene, which the stage reads once: a stage never changes scenes. */
  scene: Scene;
  /** What the animation shows, for screen readers. */
  label: string;
  class?: string;
};

/**
 * Draws a scene on a canvas that fills the stage, and runs it while it is on screen. Visitors who
 * prefer reduced motion get a still frame of it.
 */
export function Stage(props: StageProps) {
  let container!: HTMLDivElement;
  let canvas!: HTMLCanvasElement;
  // A prop is a getter, which for `scene={createScene()}` would make a new scene on every read.
  const scene = untrack(() => props.scene);
  const [visible, setVisible] = createSignal(false);
  let width = 0;
  let height = 0;

  const draw = () => {
    // An opaque canvas composites faster than a transparent one, so it paints the band's color
    // itself.
    const ctx = canvas.getContext("2d", { alpha: false });
    if (!ctx || width === 0 || height === 0) return;
    const ratio = pixelRatio();
    const colors = palette();
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.fillStyle = bandColor(colors);
    ctx.fillRect(0, 0, width, height);
    scene.draw({ ctx, width, height, ratio, palette: colors });
  };

  onSettled(() => {
    let warm = false;
    const resize = new ResizeObserver(([entry]) => {
      if (!entry) return;
      width = entry.contentRect.width;
      height = entry.contentRect.height;
      const ratio = pixelRatio();
      canvas.width = Math.round(width * ratio);
      canvas.height = Math.round(height * ratio);
      scene.stretch?.(Math.max(1, width / timedWidth));
      if (!warm) {
        // A scene learns the stage's size as it draws, and may need it to run, as the places of its
        // checks and walls depend on it, so it draws once before it runs ahead.
        warm = true;
        draw();
        const ahead = prewarmSeconds(scene);
        for (let t = 0; t < ahead; t += maxStep) scene.step(maxStep);
      }
      draw();
    });
    resize.observe(container);

    const intersection = new IntersectionObserver(([entry]) =>
      setVisible(entry?.isIntersecting ?? false),
    );
    intersection.observe(container);

    const stopPalette = onPaletteChange(draw);
    return () => {
      resize.disconnect();
      intersection.disconnect();
      stopPalette();
    };
  });

  createEffect(
    () => visible() && !reducedMotion(),
    (running) => {
      if (!running) return;
      return onTick((dt) => {
        scene.step(Math.min(maxStep, dt));
        draw();
      });
    },
  );

  return (
    <div ref={(el) => (container = el)} class={["relative overflow-hidden", props.class]}>
      <canvas
        ref={(el) => (canvas = el)}
        role="img"
        aria-label={props.label}
        class="absolute inset-0 size-full"
      />
    </div>
  );
}
