// Makes a watching build start again when a file that it lacked appears.
import { existsSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

/**
 * Waits for missing files, and tells the bundler with a file of its own, the signal, which it
 * watches. Rolldown doesn't notice when a file that it watches appears. It does notice changes in a
 * directory, but never stops watching one: if the output is in it, each build starts the next.
 */
export class MissingFiles {
  #paths = new Set();
  #directory;
  #timer;

  /** Waits for `paths` too, and returns the path of the signal, for the bundler to watch. */
  add(paths) {
    // By its real path, as watchers report it: macOS's temporary directory is in a symbolic link.
    this.#directory ??= mkdtempSync(join(realpathSync(tmpdir()), "trevrpc-proto-import-"));
    const signal = join(this.#directory, "signal");
    if (!existsSync(signal)) {
      writeFileSync(signal, "");
    }
    for (const path of paths) {
      this.#paths.add(path);
    }
    // Signals until the next build clears the paths, as the bundler may not watch the signal yet.
    let count = 0;
    this.#timer ??= setInterval(() => {
      if ([...this.#paths].some((path) => existsSync(path))) {
        writeFileSync(signal, String(++count));
      }
    }, 250).unref();
    return signal;
  }

  /** Stops waiting, as when a build starts, which adds the files that it lacks again. */
  clear() {
    clearInterval(this.#timer);
    this.#timer = undefined;
    this.#paths.clear();
  }

  /** Stops waiting, and removes the signal. */
  close() {
    this.clear();
    if (this.#directory !== undefined) {
      rmSync(this.#directory, { recursive: true, force: true });
      this.#directory = undefined;
    }
  }
}
