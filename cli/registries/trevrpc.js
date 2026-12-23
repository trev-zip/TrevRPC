#!/usr/bin/env node
// Runs the trevrpc executable that npm installed for this platform.
"use strict";

const { spawn } = require("node:child_process");
const { constants } = require("node:os");
const { findExecutable } = require("../index.js");

/** Stops with trevrpc's exit code for errors. */
function fail(message) {
  process.stderr.write(`trevrpc: ${message}\n`);
  process.exit(1);
}

let executable;
try {
  executable = findExecutable();
} catch (error) {
  fail(error.message);
}

// A terminal interrupts trevrpc too, but npm and process managers may signal only this process,
// which would leave `trevrpc watch` running. Node runs these once this file has, so none comes
// before the child is there.
let child;
const signals = ["SIGINT", "SIGTERM", "SIGHUP"];
for (const signal of signals) {
  process.on(signal, () => child.kill(signal));
}

child = spawn(executable, process.argv.slice(2), { stdio: "inherit" });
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
