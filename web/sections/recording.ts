import { prewarmSeconds, type Palette, type Scene, type View } from "$lib/stage";

/** Text a scene drew, with the box it takes, about, and the ball it is written on, if any. */
export type DrawnText = {
  text: string;
  color: string;
  alpha: number;
  left: number;
  right: number;
  top: number;
  bottom: number;
  ball: Ball | null;
};

export type Ball = { x: number; y: number; radius: number; fill: string; alpha: number };

/**
 * A stage without a browser, for tests: a canvas `width` wide that keeps only the text and the
 * balls drawn on it. A test that uses it mocks `$lib/stage/motion` and `$lib/stage/palette`, which
 * read the browser's media queries and theme as they load.
 */
export function recordingStage(
  scene: Scene,
  {
    width,
    height = 400,
    stretch = 1,
    palette = new Proxy({}, { get: () => "#808080" }) as Palette,
  }: { width: number; height?: number; stretch?: number; palette?: Palette },
) {
  const texts: DrawnText[] = [];
  const balls: Ball[] = [];
  let arc: { x: number; y: number; radius: number } | null = null;
  const state = { font: "", textAlign: "left", fillStyle: "", globalAlpha: 1 };

  // About as wide as a sans-serif draws it, or a little wider.
  const measure = (text: string) =>
    text.length * 0.58 * Number.parseFloat(state.font.match(/([\d.]+)px/)?.[1] ?? "0");
  const methods = {
    beginPath() {
      arc = null;
    },
    arc(x: number, y: number, radius: number) {
      arc = { x, y, radius };
    },
    fill() {
      if (arc) balls.push({ ...arc, fill: state.fillStyle, alpha: state.globalAlpha });
    },
    measureText: (text: string) => ({ width: measure(text) }),
    fillText(text: string, x: number, y: number) {
      const size = Number.parseFloat(state.font.match(/([\d.]+)px/)?.[1] ?? "0");
      const across = measure(text);
      const align = state.textAlign;
      const left = align === "right" ? x - across : align === "center" ? x - across / 2 : x;
      // A ball's label is drawn right after it, in its middle.
      const last = balls.at(-1);
      const ball = last && last.x === x && Math.abs(last.y - y) < 1 ? last : null;
      texts.push({
        text,
        color: state.fillStyle,
        alpha: state.globalAlpha,
        left,
        right: left + across,
        top: y - size * 0.8,
        bottom: y + size * 0.25,
        ball,
      });
    },
  };
  const ctx = new Proxy({} as Record<string | symbol, unknown>, {
    get: (_, key) => {
      if (Object.hasOwn(methods, key)) return methods[key as keyof typeof methods];
      return Object.hasOwn(state, key) ? state[key as keyof typeof state] : () => {};
    },
    set: (_, key, value) => {
      if (Object.hasOwn(state, key)) Object.assign(state, { [key]: value });
      return true;
    },
  }) as unknown as CanvasRenderingContext2D;

  const view: View = { ctx, width, height, ratio: 1, palette };
  // As a stage does: the stretch for its width, then a first draw for the scene to learn its size.
  scene.stretch?.(stretch);
  scene.draw(view);
  let now = 0;
  const draw = () => {
    texts.length = 0;
    balls.length = 0;
    scene.draw(view);
    return { texts: [...texts], balls: [...balls] };
  };
  const run = (seconds: number) => {
    for (const end = now + seconds; now < end - 1e-9; now += 1 / 60) scene.step(1 / 60);
  };
  return {
    /** Runs the scene for `seconds` in frames of a 60 Hz screen. */
    run,
    /**
     * Runs the scene as far ahead as a stage does before it first draws it, which is the still frame
     * that visitors who prefer reduced motion get.
     */
    prewarm: () => run(prewarmSeconds(scene)),
    /** The text and the balls the scene draws now. */
    draw,
    /** The text the scene draws now. */
    labels: () => draw().texts.map((drawn) => drawn.text),
  };
}

export type RecordingStage = ReturnType<typeof recordingStage>;
