// The load client's grpc-js side.
import { compressionAlgorithms, credentials, Metadata } from "@grpc/grpc-js";
import { CompressionFilter } from "@grpc/grpc-js/build/src/compression-filter.js";

import { echoOperations, echoRequest, expectCount, expectEcho, once } from "./echo-operations.js";
import { Echo } from "./grpc-echo.js";
import { connecting, ConnectTimeoutMs } from "./measure.js";

/**
 * Makes grpc-js accept responses in `encoding` only. It says that it accepts gzip and deflate and has
 * no option for it, and tonic's server then compresses every response. `encoding` is a single one,
 * since grpcbox's server reads only the start of the header.
 */
function acceptOnly(encoding) {
  const filter = CompressionFilter.prototype;
  const send = Object.getOwnPropertyDescriptor(filter, "sendMetadata").value;
  filter.sendMetadata = async function (metadata) {
    const headers = await send.call(this, metadata);
    headers.set("grpc-accept-encoding", encoding);
    return headers;
  };
}

/** Connects a channel for runBench(). */
export async function openGrpc(config) {
  const isGzip = config.compression === "gzip";
  acceptOnly(isGzip ? "gzip" : "identity");
  const connect = (options) =>
    new Echo(config.addr, credentials.createSsl(config.ca), {
      "grpc.ssl_target_name_override": config.serverName,
      // The environment names no proxy for the benchmark.
      "grpc.enable_http_proxy": 0,
      ...(isGzip && { "grpc.default_compression_algorithm": compressionAlgorithms.gzip }),
      ...options,
    });
  const pad = new Metadata();
  if (config.metadataSize > 0) {
    pad.set("bench-pad", "x".repeat(config.metadataSize));
  }
  const encodedSize = (request) => Echo.service.Unary.requestSerialize(request).length;

  if (config.scenario === "first-call") {
    // Channels otherwise share the connections to an address.
    const own = { "grpc.use_local_subchannel_pool": 1 };
    return {
      operation: (payload) => firstCall(() => echoClient(connect(own), pad), payload),
      encodedSize,
      close() {},
    };
  }

  const client = connect();
  await connecting(
    () =>
      new Promise((resolve, reject) => {
        client.waitForReady(Date.now() + ConnectTimeoutMs, (error) =>
          error ? reject(error) : resolve(),
        );
      }),
  ).catch((error) => {
    client.close();
    throw error;
  });
  const echo = echoClient(client, pad);
  const operations = { ...echoOperations(echo), "server-stream": serverStream(client, pad) };
  return {
    operation: (payload) => operations[config.scenario](payload, config.messages),
    encodedSize,
    close: echo.close,
  };
}

/** An operation that makes a unary call on a channel of its own, which it closes untimed. */
function firstCall(connect, payload) {
  let echo;
  const close = () => {
    echo?.close();
    echo = undefined;
  };
  return {
    async open() {
      close();
    },
    async run() {
      const message = payload.next();
      echo = connect();
      expectEcho(await echo.unary(echoRequest(message)), message);
      return 1;
    },
    async settle() {
      close();
    },
    close,
  };
}

/**
 * The server-stream scenario, whose responses come as the stream's `data` events, as grpc-js's
 * documentation reads them. echoOperations() would iterate over the stream.
 */
function serverStream(client, pad) {
  return (payload, count) =>
    once(
      (moved) =>
        new Promise((resolve, reject) => {
          const message = payload.next();
          let received = 0;
          const call = client.serverStream({ ...echoRequest(message), count }, pad.clone());
          const settle = (check) => {
            try {
              check();
            } catch (error) {
              call.cancel();
              reject(error);
            }
          };
          call
            .on("data", (response) =>
              settle(() => {
                expectEcho(response, message);
                received++;
                moved();
              }),
            )
            // A call that fails says so before it ends.
            .on("error", reject)
            .on("end", () => settle(() => resolve(expectCount(received, count))));
        }),
    );
}

/** The calls of client as echoOperations() makes them, each with pad's metadata. */
function echoClient(client, pad) {
  return {
    unary: (request) =>
      new Promise((resolve, reject) => {
        client.unary(request, pad.clone(), (error, response) =>
          error ? reject(error) : resolve(response),
        );
      }),
    async clientStream() {
      const { promise: response, resolve, reject } = Promise.withResolvers();
      const call = client.clientStream(pad.clone(), (error, answer) => {
        if (error) {
          sender.fail(error);
          reject(error);
        } else {
          resolve(answer);
        }
      });
      const sender = newSender(call);
      // A send may fail first, and nobody then asks for the response.
      response.catch(() => {});
      return {
        send: (request) => sender.send(request),
        closeAndRecv() {
          call.end();
          return response;
        },
        close: async () => call.cancel(),
      };
    },
    async bidi() {
      const call = client.bidi(pad.clone());
      const sender = newSender(call);
      const receiver = newReceiver();
      call
        .on("data", (response) => receiver.push(response))
        .on("end", () => receiver.push(undefined))
        .on("error", (error) => {
          sender.fail(error);
          receiver.fail(error);
        });
      return {
        send: (request) => sender.send(request),
        recv: () => receiver.next(),
        close: async () => call.cancel(),
      };
    },
    close: () => client.close(),
  };
}

/** Writes to call, waiting while its buffer is full, until fail() says why the call failed. */
function newSender(call) {
  let waiter;
  let failure;
  call.on("drain", () => {
    waiter?.resolve();
    waiter = undefined;
  });
  return {
    async send(request) {
      if (failure !== undefined) {
        throw failure;
      }
      if (!call.write(request)) {
        waiter = Promise.withResolvers();
        await waiter.promise;
      }
    },
    fail(error) {
      failure = error;
      waiter?.reject(error);
    },
  };
}

/** Hands what push() gets to next(), one caller at a time, until fail() says why there is no more. */
function newReceiver() {
  const received = [];
  let waiter;
  let failure;
  return {
    push(value) {
      if (waiter === undefined) {
        received.push(value);
      } else {
        waiter.resolve(value);
        waiter = undefined;
      }
    },
    fail(error) {
      failure = error;
      waiter?.reject(error);
    },
    async next() {
      if (received.length > 0) {
        return received.shift();
      }
      if (failure !== undefined) {
        throw failure;
      }
      waiter = Promise.withResolvers();
      return waiter.promise;
    },
  };
}
