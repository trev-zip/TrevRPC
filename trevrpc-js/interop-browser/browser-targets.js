// What the load benchmark's page runs its scenarios on: a TrevRPC channel or a fetch client over the
// lane it was asked for.
import { createClient as createConnectClient } from "@connectrpc/connect";
import { createConnectTransport, createGrpcWebTransport } from "@connectrpc/connect-web";

import { Echo } from "../build/interop/gen/interop_pb.js";
import { BenchLanes } from "./bench-lanes.js";
import { callMetadata, channelCompression, channelTarget } from "./bench.js";
import { fetchOperations } from "./echo-operations.js";
import { createJsonClient } from "./json-client.js";
import { connectLane } from "./lane.js";
import { connecting, ConnectTimeoutMs } from "./measure.js";

/**
 * Connects over the lane that input.transport names, for runBench(). Besides what runBench() reads,
 * input has url, webSocketUrl and certHash; see bench-cli.js.
 */
export function openLane(input, signal) {
  const lane = BenchLanes[input.transport];
  return lane.transport ? trevrpcTarget(input, signal) : fetchTarget(input, lane, signal);
}

/** A TrevRPC channel over the lane's transport. */
async function trevrpcTarget(input, signal) {
  const compression = await channelCompression(input);
  const channel = await connecting(() =>
    connectLane({
      url: input.url,
      certHash: input.certHash,
      transport: input.transport,
      webSocketUrl: input.webSocketUrl,
      ...(compression && { compression }),
      signal: AbortSignal.timeout(ConnectTimeoutMs),
    }),
  );
  if (channel.transport !== input.transport) {
    channel.close();
    throw new Error(`connected over ${channel.transport}, want ${input.transport}`);
  }
  return channelTarget(input, [channel], signal);
}

/**
 * The resource timing entry of the last request to a URL under url, or undefined after timeoutMs.
 * Chromium can add the entry of a fetch after the fetch has resolved, so it waits for one.
 */
function resourceTiming(url, timeoutMs) {
  const matches = (entry) => entry.name.startsWith(url);
  const queued = performance.getEntriesByType("resource").findLast(matches);
  if (queued) {
    return Promise.resolve(queued);
  }
  return new Promise((resolve) => {
    const finish = (entry) => {
      clearTimeout(timer);
      observer.disconnect();
      resolve(entry);
    };
    const observer = new PerformanceObserver((list) => {
      const entry = list.getEntries().findLast(matches);
      if (entry) {
        finish(entry);
      }
    });
    const timer = setTimeout(() => finish(undefined), timeoutMs);
    observer.observe({ type: "resource", buffered: true });
  });
}

/** The lane's fetch client of Echo: connect-web, gRPC-Web, or plain JSON. */
function fetchClient(input, lane) {
  if (lane.protocol === "json") {
    return createJsonClient(input.url);
  }
  const createTransport =
    lane.protocol === "connect" ? createConnectTransport : createGrpcWebTransport;
  return createConnectClient(Echo, createTransport({ baseUrl: input.url, useBinaryFormat: true }));
}

/**
 * A connect-web, gRPC-Web or JSON client over the lane's HTTP version, checked with a first call.
 */
async function fetchTarget(input, lane, signal) {
  const client = fetchClient(input, lane);
  const headers = callMetadata(input);
  const options = { signal, ...(headers && { headers }) };

  await connecting(() =>
    client.unary({ message: "probe" }, { signal: AbortSignal.timeout(ConnectTimeoutMs) }),
  );
  const probe = await resourceTiming(input.url, ConnectTimeoutMs);
  if (!probe) {
    throw new Error(`the probe call left no resource timing entry within ${ConnectTimeoutMs} ms`);
  }
  if (probe.nextHopProtocol !== lane.http) {
    throw new Error(
      `called over ${probe.nextHopProtocol || "an unknown protocol"}, want ${lane.http}`,
    );
  }
  // Every call would add an entry to the resource timeline.
  performance.clearResourceTimings();
  performance.setResourceTimingBufferSize(0);

  const operations = fetchOperations(client, options);
  return {
    // The JSON lanes post the structured payload's records as JSON objects.
    json: lane.protocol === "json",
    operation: (scenario, payload, count) => operations[scenario](payload, count),
    close: () => {},
  };
}
