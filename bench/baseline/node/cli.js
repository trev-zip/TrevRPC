#!/usr/bin/env node
// trevrpc-bench-baseline-node: the grpc-js and connect-node baselines of the load benchmarks, with the
// `server` and `bench` subcommands of bench/baseline/README.md.
import { parseBenchArguments, parseServerArguments, Usage, UsageError } from "./arguments.js";
import { runBench } from "./bench.js";
import { openConnect } from "./connect-client.js";
import { openGrpc } from "./grpc-client.js";
import { serve } from "./server.js";

const Open = { grpc: openGrpc, connect: openConnect };

/** Serves until stdin ends, which is when the clients are done. */
async function runServer(args) {
  const server = await serve(await parseServerArguments(args));
  console.log(JSON.stringify(server.ports));
  await new Promise((resolve) => {
    process.stdin.on("end", resolve).on("error", resolve).resume();
  });
  server.close();
}

async function runClient(args) {
  const config = await parseBenchArguments(args);
  const onError = (error) => console.error(`first failure: ${error?.message ?? error}`);
  console.log(JSON.stringify(await runBench(config, Open[config.transport], { onError })));
}

const Commands = { bench: runClient, server: runServer };
const [name, ...args] = process.argv.slice(2);
try {
  if (!Object.hasOwn(Commands, name ?? "")) {
    throw new UsageError("the subcommand must be server or bench");
  }
  await Commands[name](args);
} catch (error) {
  const isUsage = error instanceof UsageError;
  console.error(`trevrpc-bench-baseline-node: ${error?.message ?? error}`);
  if (isUsage) {
    console.error(Usage);
  }
  process.exitCode = isUsage ? 2 : 1;
}
