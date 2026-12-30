// trevrpc-interop-browser bench: the load benchmark's browser client (bench/README.md). It runs one
// scenario in a browser over one lane and prints the result as one JSON line, as the native
// clients' `bench` subcommands do.
//
//   trevrpc-interop-browser bench --browser chromium|firefox --transport <lane> --url <url>
//       [--ws-url <url>] [--cert-hash <hex>] [--cert <pem>] [--scenario S] [--size N]
//       [--metadata-size N] [--concurrency N] [--duration S] [--warmup S] [--messages N]
//       [--rate N] [--pause S] [--payload repeat|records|structured] [--compression MODE]
//       [--dictionary <file>]
//       [--slow-us N] [--timeline-ms N] [--validation none|standard|cel]
//       [--client-validation off|on]
//
// The lanes are webtransport and websocket, the TrevRPC transports (--url is the WebTransport URL
// and --cert-hash trusts its certificate; --ws-url is the WebSocket URL), and connect-web,
// connect-web-h3 and grpc-web, which call a Connect server at --url through fetch over HTTP/2 or
// HTTP/3, and json and json-h3, which call the baseline's JSON API at --url with plain fetch. The
// HTTP/3 lanes need --cert to trust the certificate for HTTP/3.
//
// The live scenarios (live, live-droppable, live-video, live-video-layers and live-video-urgent)
// run over the TrevRPC lanes with --payload repeat and no compression: each worker makes one call
// for the whole run, and --rate is the frames per second the server sends on it. They measure
// staleness by the wall clock, which is the page's performance.timeOrigin plus performance.now(),
// so the server must run on this machine. The video scenarios send a keyframe of four times
// --size (so --size is at most 1 MiB) a second, a group of pictures being --rate rounded frames,
// and count a frame once it and the frames it depends on have arrived; their result also has
// keyframe_us (bench/README.md, "Video frames").
//
// --payload structured sends the records payload's log records as typed fields (bench/README.md,
// "Structured") in EchoRequest.records, in the four Echo scenarios: protobuf messages on the
// TrevRPC, connect-web and gRPC-Web lanes, and an array of plain objects in the JSON body on the
// JSON lanes, which they stringify and parse as a REST app does. The result's payload_bytes is the
// mean size of a request that carries only the payload: its Protobuf encoding, or on the JSON lanes
// the byte length of the JSON body the page posts.
//
// The burst-stream scenario runs over the TrevRPC lanes with no compression: each worker keeps one
// Echo.Bidi stream open and, after each burst of --messages echoes, leaves it idle for --pause
// seconds (default 1; 0 is allowed).
//
// The validation scenarios (validation-unary and validation-client-stream) run over the TrevRPC
// lanes with no compression, on the ValidationBench methods of the rule set --validation names;
// --validation other than none goes with them only. --client-validation on makes the page check
// each request against the rules of its rule set with @trevrpc/protovalidate before it sends it,
// and goes with them only too.
//
// Only the TrevRPC lanes compress: --compression is none, dictionary, stream or
// stream-dictionary, and the dictionary modes compress Echo messages with the zstd dictionary
// in --dictionary, as the native clients do.
//
// The page is cross-origin isolated, so its timers resolve to microseconds; servers reached
// through fetch must answer CORS requests.
import { parseCertHash, parseOptions, UsageError } from "./arguments.js";
import { ScenarioOptions, scenarioDictionary, scenarioInput } from "./bench-arguments.js";
import { BenchLanes, BrowserCompressions } from "./bench-lanes.js";
import {
  Browsers,
  describe,
  LaunchAttempts,
  LaunchTimeoutMs,
  pageHtml,
  runPage,
} from "./driver.js";

export const BenchUsage =
  "usage: trevrpc-interop-browser bench --browser chromium|firefox --transport <lane> --url <url>" +
  " [--ws-url <url>] [--cert-hash <hex>] [--cert <pem>] [--scenario S] [--size N]" +
  " [--metadata-size N] [--concurrency N] [--duration S] [--warmup S] [--messages N]" +
  " [--rate N] [--pause S] [--payload repeat|records|structured] [--compression MODE]" +
  " [--dictionary <file>]" +
  " [--slow-us N] [--timeline-ms N] [--validation none|standard|cel]" +
  " [--client-validation off|on]";
const BenchBundle = new URL("../build/interop/bench.js", import.meta.url);
/**
 * How long the page may take to open, and the room on top of the warmup and the window for
 * connecting and for the last operations. Opening covers every launch attempt, and under an
 * emulated lossy link, a connection to the server that loses its first packets backs off for
 * seconds. Together they stay within the 80 seconds run.py allows on top of the warmup and the
 * window.
 */
const SetupTimeoutMs = LaunchAttempts * LaunchTimeoutMs + 20_000;
const SlackMs = 15_000;

/**
 * Runs the bench subcommand with args, printing its result line; resolves with the exit code, or
 * rejects with a UsageError when args do not describe a run.
 */
export async function runBenchCommand(args) {
  const { browser, extra, ...input } = await parseBenchArguments(args);
  try {
    const { result } = await runPage({
      browser,
      extra,
      html: pageHtml("bench.js"),
      bundles: { "/bench.js": BenchBundle },
      input,
      isolated: true,
      setupTimeoutMs: SetupTimeoutMs,
      runTimeoutMs: (input.warmup + input.duration) * 1000 + SlackMs,
      timeoutMessage: "the benchmark did not finish in time",
    });
    console.log(JSON.stringify(result));
    return 0;
  } catch (error) {
    console.error(`trevrpc-interop-browser bench: ${describe(error)}`);
    return 1;
  }
}

/** The run args describe; rejects with a UsageError when they do not describe one. */
export async function parseBenchArguments(args) {
  const values = parseOptions(args, {
    browser: { type: "string" },
    transport: { type: "string" },
    url: { type: "string" },
    "ws-url": { type: "string" },
    "cert-hash": { type: "string" },
    cert: { type: "string" },
    ...ScenarioOptions,
  });

  const browser = Browsers[values.browser];
  if (browser === undefined || browser.name === "safari") {
    throw new UsageError("--browser must be chromium or firefox");
  }
  const lane = BenchLanes[values.transport];
  if (lane === undefined) {
    throw new UsageError(`--transport must be one of ${Object.keys(BenchLanes).join(", ")}`);
  }
  if (!values.url || !URL.canParse(values.url)) {
    throw new UsageError("--url must be an absolute URL");
  }
  const input = scenarioInput(values, {
    runner: `the ${values.transport} lane`,
    scenarios: lane.scenarios,
    compressions: lane.transport === undefined ? ["none"] : BrowserCompressions,
  });
  // Only WebTransport needs the hash, to trust the certificate.
  const certHash =
    lane.transport === "webtransport"
      ? parseCertHash(values["cert-hash"])
      : values["cert-hash"] && [...Buffer.from(values["cert-hash"], "hex")];
  let extra = {};
  if (lane.http === "h3") {
    if (browser.forceQuic === undefined) {
      throw new UsageError(`${browser.name} cannot be made to call over HTTP/3`);
    }
    if (!values.cert) {
      throw new UsageError(`the ${values.transport} lane needs --cert`);
    }
    extra = await browser.forceQuic(new URL(values.url).host, values.cert);
  }

  return {
    browser,
    extra,
    transport: values.transport,
    url: values.url,
    webSocketUrl: values["ws-url"],
    certHash,
    ...input,
    dictionary: await scenarioDictionary(values),
  };
}
