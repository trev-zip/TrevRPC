// The Echo servers of grpc-js and connect-node, with the behavior of interop/README.md.
import { createSecureServer } from "node:http2";

import { Code, ConnectError } from "@connectrpc/connect";
import { connectNodeAdapter } from "@connectrpc/connect-node";
import { Metadata, Server, ServerCredentials } from "@grpc/grpc-js";

import { CompressMinBytes, ServerCompressions } from "./compression.js";
import { Echo as ConnectEcho } from "./gen/interop_pb.js";
import { Echo as GrpcEcho } from "./grpc-echo.js";

const Host = "127.0.0.1";
const SuffixKey = "interop-suffix";
const HeaderKey = "interop-header";
const TrailerKey = "interop-trailer";
/**
 * How many streams clients may reset, at once and per second: more than any do. Node.js otherwise
 * ends a connection after 1000, and then 33 a second. connect-rust's client resets every server
 * stream, since it stops reading at Connect's last message, before the HTTP/2 stream ends.
 */
const StreamResets = { streamResetBurst: 1_000_000_000, streamResetRate: 1_000_000_000 };

/**
 * Serves Echo with both libraries, each on a port of its own, which `ports` names. close() ends the
 * connections there are.
 */
export async function serve({ cert, key }) {
  const grpc = await serveGrpc({ cert, key });
  const connect = await serveConnect({ cert, key });
  return {
    ports: { grpc: grpc.port, connect: connect.port },
    close() {
      grpc.close();
      connect.close();
    },
  };
}

async function serveGrpc({ cert, key }) {
  const server = new Server();
  server.addService(GrpcEcho.service, grpcHandlers);
  const credentials = ServerCredentials.createSsl(null, [{ cert_chain: cert, private_key: key }]);
  const port = await new Promise((resolve, reject) => {
    server.bindAsync(`${Host}:0`, credentials, (error, bound) =>
      error ? reject(error) : resolve(bound),
    );
  });
  return { port, close: () => server.forceShutdown() };
}

async function serveConnect({ cert, key }) {
  const server = createSecureServer(
    { cert, key, ...StreamResets },
    connectNodeAdapter({
      routes: (router) => router.service(ConnectEcho, connectHandlers),
      acceptCompression: ServerCompressions,
      compressMinBytes: CompressMinBytes,
    }),
  );
  const sessions = new Set();
  server.on("session", (session) => {
    sessions.add(session);
    session.once("close", () => sessions.delete(session));
  });
  await new Promise((resolve, reject) => {
    server.once("error", reject).listen(0, Host, resolve);
  });
  return {
    port: server.address().port,
    close() {
      server.close();
      for (const session of sessions) {
        session.destroy();
      }
    },
  };
}

/** The error of a grpc-js call whose request asks for one. */
const grpcFailure = ({ failCode, failMessage }) => ({ code: failCode, details: failMessage });

/** Sends the response headers that the request's metadata asks for, and returns the trailers. */
function grpcHeaders(call) {
  const [value] = call.metadata.get(HeaderKey);
  if (value === undefined) {
    return undefined;
  }
  const headers = new Metadata();
  headers.set(HeaderKey, value);
  call.sendMetadata(headers);
  const trailers = new Metadata();
  trailers.set(TrailerKey, value);
  return trailers;
}

const grpcHandlers = {
  unary(call, callback) {
    const { request } = call;
    if (request.failCode !== 0) {
      callback(grpcFailure(request));
      return;
    }
    const trailers = grpcHeaders(call);
    const [suffix = ""] = call.metadata.get(SuffixKey);
    const response = { message: request.message + suffix, records: request.records };
    callback(null, response, trailers);
  },

  clientStream(call, callback) {
    const trailers = grpcHeaders(call);
    let message = "";
    let index = 0;
    const records = [];
    let failed = false;
    call
      .on("data", (request) => {
        if (failed) {
          return;
        }
        if (request.failCode !== 0) {
          failed = true;
          callback(grpcFailure(request));
          return;
        }
        message += request.message;
        for (const record of request.records) {
          records.push(record);
        }
        index++;
      })
      .on("end", () => {
        if (!failed) {
          callback(null, { message, index, records }, trailers);
        }
      });
  },

  async serverStream(call) {
    const { request } = call;
    const trailers = grpcHeaders(call);
    for (let index = 0; index < request.count && !call.cancelled; index++) {
      if (!call.write({ message: request.message, index, records: request.records })) {
        await writable(call);
      }
    }
    if (request.failCode === 0) {
      call.end(trailers);
    } else {
      call.emit("error", grpcFailure(request));
    }
  },

  bidi(call) {
    const trailers = grpcHeaders(call);
    let index = 0;
    let failed = false;
    call
      .on("data", (request) => {
        if (failed) {
          return;
        }
        if (request.failCode !== 0) {
          failed = true;
          call.emit("error", grpcFailure(request));
          return;
        }
        const response = { message: request.message, index, records: request.records };
        index++;
        let writes = true;
        for (let i = 0; i < Math.max(request.count, 1); i++) {
          writes = call.write(response);
        }
        if (!writes) {
          // No more requests until the client has read some of the responses.
          call.pause();
          call.once("drain", () => call.resume());
        }
      })
      .on("end", () => {
        if (!failed) {
          call.end(trailers);
        }
      });
  },
};

/** Resolves once call takes more responses, or is cancelled. */
function writable(call) {
  return new Promise((resolve) => {
    const done = () => {
      call.off("drain", done).off("cancelled", done);
      resolve();
    };
    call.on("drain", done).on("cancelled", done);
  });
}

/** The error of a connect-node call whose request asks for one. */
const connectFailure = ({ failCode, failMessage }) =>
  new ConnectError(failMessage, failCode in Code ? failCode : Code.Unknown);

/** Sets the response headers and trailers that the request's headers ask for. */
function connectHeaders({ requestHeader, responseHeader, responseTrailer }) {
  const value = requestHeader.get(HeaderKey);
  if (value !== null) {
    responseHeader.set(HeaderKey, value);
    responseTrailer.set(TrailerKey, value);
  }
}

const connectHandlers = {
  unary(request, context) {
    if (request.failCode !== 0) {
      throw connectFailure(request);
    }
    connectHeaders(context);
    const suffix = context.requestHeader.get(SuffixKey) ?? "";
    return { message: request.message + suffix, records: request.records };
  },

  async clientStream(requests, context) {
    connectHeaders(context);
    let message = "";
    let index = 0;
    const records = [];
    for await (const request of requests) {
      if (request.failCode !== 0) {
        throw connectFailure(request);
      }
      message += request.message;
      for (const record of request.records) {
        records.push(record);
      }
      index++;
    }
    return { message, index, records };
  },

  async *serverStream(request, context) {
    connectHeaders(context);
    for (let index = 0; index < request.count; index++) {
      yield { message: request.message, index, records: request.records };
    }
    if (request.failCode !== 0) {
      throw connectFailure(request);
    }
  },

  async *bidi(requests, context) {
    connectHeaders(context);
    let index = 0;
    for await (const request of requests) {
      if (request.failCode !== 0) {
        throw connectFailure(request);
      }
      for (let i = 0; i < Math.max(request.count, 1); i++) {
        yield { message: request.message, index, records: request.records };
      }
      index++;
    }
  },
};
