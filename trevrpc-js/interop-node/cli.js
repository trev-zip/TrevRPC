#!/usr/bin/env node
// trevrpc-interop-js: the interop executable of trevrpc-js in Node.js, with the `server` and
// `client` subcommands of interop/README.md, and the `bench` one of bench/README.md.
import { UsageError } from "../interop-browser/arguments.js";
import { BenchUsage, runBenchCommand } from "./bench.js";
import { ClientUsage, runClient } from "./client.js";
import { ServerUsage, runServer } from "./server.js";

const Commands = {
  bench: { usage: BenchUsage, run: runBenchCommand },
  client: { usage: ClientUsage, run: runClient },
  server: { usage: ServerUsage, run: runServer },
};

const [name, ...args] = process.argv.slice(2);
const command = Object.hasOwn(Commands, name ?? "") ? Commands[name] : undefined;
if (command === undefined) {
  console.error(`${ServerUsage}\n${ClientUsage}\n${BenchUsage}`);
  process.exitCode = 2;
} else {
  try {
    // The process ends by itself, which shows that nothing keeps it running.
    process.exitCode = await command.run(args);
    process.stdin.destroy();
  } catch (error) {
    if (!(error instanceof UsageError)) {
      throw error;
    }
    console.error(`trevrpc-interop-js ${name}: ${error.message}\n${command.usage}`);
    process.exitCode = 2;
  }
}
