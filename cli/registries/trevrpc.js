#!/usr/bin/env node
// Runs the trevrpc executable, which npm installs from the package of this platform, one of
// @trevrpc/cli's optional dependencies.
"use strict";

const { spawn } = require("node:child_process");
const { constants } = require("node:os");
const { optionalDependencies } = require("../package.json");

const platform = `${process.platform}-${process.arch}`;
const name = `@trevrpc/cli-${platform}`;

/** Stops with trevrpc's exit code for errors. */
function fail(message) {
  process.stderr.write(`trevrpc: ${message}\n`);
  process.exit(1);
}

function findExecutable() {
  if (!Object.hasOwn(optionalDependencies, name)) {
    fail(
      `@trevrpc/cli has no executable for ${platform}; see ` +
        "https://trev.zip/llc/TrevRPC/src/branch/main/cli#install for other ways to install it",
    );
  }
  const file = process.platform === "win32" ? "trevrpc.exe" : "trevrpc";
  try {
    return require.resolve(`${name}/bin/${file}`);
  } catch {
    return fail(
      `${name} isn't installed; reinstall @trevrpc/cli with its optional dependencies, on the ` +
        "platform that runs it",
    );
  }
}

// A terminal interrupts trevrpc too, but npm and process managers may signal only this process,
// which would leave `trevrpc watch` running. Node runs these once this file has, so none comes
// before the child is there.
let child;
const signals = ["SIGINT", "SIGTERM", "SIGHUP"];
for (const signal of signals) {
  process.on(signal, () => child.kill(signal));
}

child = spawn(findExecutable(), process.argv.slice(2), { stdio: "inherit" });
child.on("error", (error) => fail(error.message));
child.on("exit", (code, signal) => {
  if (signal === null) {
    process.exit(code);
  }
  // Ends as trevrpc did, or, for a signal that Node ignores, such as SIGPIPE, with the status that a
  // shell gives it.
  process.exitCode = 128 + constants.signals[signal];
  for (const forwarded of signals) {
    process.removeAllListeners(forwarded);
  }
  process.kill(process.pid, signal);
});
