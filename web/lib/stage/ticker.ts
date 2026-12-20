/** Something run once a frame with the seconds since the last one. */
type Tick = (dt: number) => void;

const ticks = new Set<Tick>();
let frame = 0;
let last: number | null = null;

/**
 * Runs every tick on each of the screen's frames. It skips none, even on screens faster than 60 Hz:
 * messages cross a wide stage fast, and a frame that stays up for two of the screen's frames
 * smears them for an eye that follows them.
 */
function loop(time: number) {
  frame = requestAnimationFrame(loop);
  const dt = last === null ? 0 : (time - last) / 1000;
  last = time;
  for (const tick of ticks) tick(dt);
}

/**
 * Runs `tick` every frame, on one animation loop that every stage shares, until the returned
 * function is called.
 */
export function onTick(tick: Tick): () => void {
  ticks.add(tick);
  if (frame === 0) {
    last = null;
    frame = requestAnimationFrame(loop);
  }
  return () => {
    ticks.delete(tick);
    if (ticks.size === 0) {
      cancelAnimationFrame(frame);
      frame = 0;
    }
  };
}
