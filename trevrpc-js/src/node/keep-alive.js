// Keeps the process running while something is awaited, which the addon's threads do not.

/** The longest delay of a timer, 24 days, for one that only keeps the process running. */
export const Forever = 2 ** 31 - 1;

let timer;
let holds = 0;

/** Keeps the process running until as many calls of release(). */
export function hold() {
  holds += 1;
  if (holds === 1) {
    timer ??= setInterval(() => {}, Forever);
    timer.ref();
  }
}

export function release() {
  holds -= 1;
  if (holds === 0) {
    timer.unref();
  }
}

/** Settles like `promise`, and keeps the process running until then. */
export function held(promise) {
  hold();
  return promise.finally(release);
}
