// What the tests share.
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setImmediate as nextTurn } from "node:timers/promises";
import { promisify } from "node:util";

/** A certificate for localhost and 127.0.0.1 with its key, in files until the test ends. */
export async function certificate(t) {
  const directory = await mkdtemp(join(tmpdir(), "trevrpc-bench-baseline-node-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const files = { cert: join(directory, "cert.pem"), key: join(directory, "key.pem") };
  await promisify(execFile)("openssl", [
    ..."req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 2".split(" "),
    "-subj",
    "/CN=localhost",
    "-addext",
    "subjectAltName=DNS:localhost,IP:127.0.0.1",
    "-keyout",
    files.key,
    "-out",
    files.cert,
  ]);
  return { files, cert: await readFile(files.cert), key: await readFile(files.key) };
}

/**
 * A clock that every look at it advances, so that a window holds a number of operations rather than
 * a time, however busy the machine is. A sleep lets the event loop turn.
 */
export function countingClock() {
  let time = 0;
  return {
    now: () => (time += 0.5),
    timeOrigin: Date.now(),
    // By the machine's clock, so longer than any test.
    graceMs: 2 ** 30,
    sleep: async (ms) => {
      time += ms;
      await nextTurn();
    },
  };
}
