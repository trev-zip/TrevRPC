// The bytes a message takes on the wire, for the load benchmark (bench/README.md,
// "wire_bytes_per_msg").

/**
 * Samples a count of bytes and the messages that moved at the start and at the end of the window, so
 * that the bytes are divided by the messages of the same interval. Whoever first sees a boundary
 * pass takes its sample: a timer, or a worker about to start an operation or to send a message,
 * since a busy event loop delays timers. See runBench() in interop-browser/bench.js, which drives it.
 *
 * bytes() returns the count, or undefined once it lost some, as when a connection was lost that had
 * counted them: there is then nothing to report.
 */
export class WireMeter {
  #bytes;
  #start = Infinity;
  #end = Infinity;
  #messages = 0;
  #first;
  #last;

  constructor(bytes) {
    this.#bytes = bytes;
  }

  begin(start, end) {
    this.#start = start;
    this.#end = end;
  }

  /** The time is `at`, on the window's clock. */
  observe(at) {
    if (at >= this.#start) {
      this.#first ??= this.#sample();
      if (at >= this.#end) {
        this.#last ??= this.#sample();
      }
    }
  }

  /** `count` messages moved. */
  moved(count) {
    this.#messages += count;
  }

  #sample() {
    return { bytes: this.#bytes(), messages: this.#messages };
  }

  /**
   * The bytes per message between the samples, or undefined without any. `windowed` is how many
   * messages the window counted, which stand in when none moved between the samples.
   */
  perMessage(windowed) {
    const messages = this.#last?.messages - this.#first?.messages || windowed;
    const bytes = this.#last?.bytes - this.#first?.bytes;
    // Fewer than at the start is as good as none: something took its count with it.
    return messages > 0 && bytes >= 0 ? bytes / messages : undefined;
  }
}
