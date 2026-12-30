import type { DescMethod } from "@bufbuild/protobuf";
import { TrevRpcError, Code, connect, type TransportKind } from "trevrpc/client";
import {
  bearerAuthorizer,
  bearerToken,
  chainAuthorizers,
  createRateLimit,
  createServer,
  setRuntimeLog,
  type AuthorizationContext,
  type FinishedCall,
  type RatePolicy,
  type RuntimeLogEvent,
  type Server,
  type ServerAuthorizer,
  type ServerContext,
  type ServerInterceptor,
  type ServerMetrics,
  type StartedCall,
  type ServiceImplementation,
  type SessionAdmission,
} from "trevrpc/server";

import { Echo, type EchoRequest, type EchoResponse } from "../../build/interop/gen/interop_pb.js";

const authenticate: ServerInterceptor = async (context) => {
  if (context.metadata["authorization"] === undefined) {
    throw new TrevRpcError(Code.Unauthenticated, "who?");
  }
  context.values.set("user", "u");
  return ({ code, error }) => console.log(context.method, code, error);
};

((context) => context.adoptAsyncContext()) satisfies ServerInterceptor;

const metrics: ServerMetrics = {
  callStarted(call) {
    call satisfies StartedCall;
    // @ts-expect-error it did not end yet
    void call.code;
  },
  callFinished: ({ registered, method, code, elapsedMs }: FinishedCall) =>
    console.log(registered ? method : "other", code === Code.Ok, elapsedMs / 1000),
};
createServer({ developmentCertificate: true, metrics, multipath: false });
// @ts-expect-error not a callback of metrics
createServer({ developmentCertificate: true, metrics: { callEnded() {} } });

setRuntimeLog();
setRuntimeLog({ level: "none" });
setRuntimeLog({
  level: "debug",
  log(event) {
    event satisfies RuntimeLogEvent;
    console[event.level](event.message, event.fields["peer"] satisfies string | undefined);
  },
});
// @ts-expect-error not a level
setRuntimeLog({ level: "trace" });

const authorize: ServerAuthorizer = async (context) => {
  context.descriptor satisfies DescMethod | undefined;
  context.clientCertificates satisfies readonly Uint8Array[];
  context.values.set("token", bearerToken(context.metadata));
  // @ts-expect-error the call has no response yet
  context.setResponseHeader("key", "value");
};
// @ts-expect-error an authorizer throws to refuse a call
(() => false) satisfies ServerAuthorizer;
// @ts-expect-error also one that waits
(async () => true) satisfies ServerAuthorizer;
null as unknown as ServerContext satisfies AuthorizationContext;

const implementation: ServiceImplementation<typeof Echo> = {
  unary(request, context) {
    request satisfies EchoRequest;
    context satisfies ServerContext;
    context.setResponseHeader("key", "value");
    return { message: request.message };
  },
  async clientStream(requests) {
    let message = "";
    for await (const request of requests) {
      message += request.message;
    }
    return { message };
  },
  async *serverStream({ message, count }, { signal }) {
    for (let index = 0; index < count && !signal.aborted; index += 1) {
      yield { message, index };
    }
  },
  async *bidi(requests) {
    for await (const batch of requests.batches()) {
      yield* batch.map(({ message }) => ({ message }));
    }
  },
};
// @ts-expect-error a response of another type
({ unary: () => ({ message: 5 }) }) satisfies ServiceImplementation<typeof Echo>;
// @ts-expect-error a method that the service does not have
({ other: () => ({}) }) satisfies ServiceImplementation<typeof Echo>;

const perSecond: RatePolicy = { requests: 100, windowMs: 1000 };
const rateLimit = createRateLimit({
  policies: { "/trevrpc.interop.v1.Echo/Unary": { requests: 5, windowMs: 60_000 } },
  default: perSecond,
  key: ({ values }) => String(values.get("user")),
  ipv6Prefix: 56,
  maxBuckets: 100_000,
}) satisfies ServerInterceptor;
// @ts-expect-error a key that is no string
createRateLimit({ default: perSecond, key: ({ values }) => values.get("user") });
new TrevRpcError(Code.ResourceExhausted, "busy", {}, { retryDelayMs: 500 });

const admit: SessionAdmission = async ({ method, authority, path, origin, headers, ...rest }) => {
  const { remoteAddress, signal } = rest;
  await fetch(`https://${authority}${path}`, { method, signal });
  return origin === undefined || headers.get("cookie") === remoteAddress?.address;
};
const allTenants = { allowedOrigins: "*", admit: () => true } as const;
createServer({ developmentCertificate: true, webTransport: allTenants });
// @ts-expect-error an answer that admits nobody
createServer({ webTransport: { admit: () => {} } });

const server: Server = createServer({
  developmentCertificate: ["localhost"],
  webTransport: { allowedOrigins: ["http://localhost:5173"], admit },
  authorizer: chainAuthorizers(bearerAuthorizer("token"), authorize),
  interceptors: [authenticate, rateLimit],
  clientCertificates: { ca: ["PEM", new Uint8Array()], required: false },
  addressValidation: { aboveRate: 1000 },
  congestionController: "bbr3",
  fetch: (request, { protocol, clientCertificates }) =>
    new Response(`${request.url} ${protocol} ${clientCertificates.length}`),
  onError: (error, context) => console.error(context?.method, error),
}).addService(Echo, implementation);
createServer({
  tls: { cert: "", key: "", serverNames: { "*.example.com": { cert: "", key: "" } } },
});
createServer({ tls: null });
// @ts-expect-error a certificate without its key
createServer({ tls: { cert: "", key: "", serverNames: { "a.example.com": { cert: "" } } } });
// @ts-expect-error no authorities
createServer({ developmentCertificate: true, clientCertificates: { required: true } });
const { port, tcpPort } = await server.listen({ port: 4433 });
server.setCertificate({ cert: "", key: "", serverNames: {} });
server.setAcmeChallenge("example.com", { cert: "", key: "" });
server.removeAcmeChallenge("example.com");
port satisfies number;
tcpPort satisfies number | undefined;

const channel = await connect(`https://localhost:${port}`, {
  transports: ["quic", "qmux"],
  tls: { ca: server.developmentCertificate?.pem ?? "", serverName: "localhost" },
  serverCertificateHashes: server.developmentCertificate?.hashes ?? [],
  earlyData: true,
  congestionController: "cubic",
  tcpAddress: `localhost:${tcpPort}`,
  connectTimeoutMs: 10_000,
  idleTimeoutMs: 30_000,
  tcpUserTimeoutMs: 30_000,
  minQuicConnections: 1,
  maxQuicConnections: 4,
});
// @ts-expect-error a congestion controller that QUIC connections do not have
createServer({ congestionController: "reno" });
channel.transport satisfies TransportKind | undefined;
null as unknown as EchoResponse satisfies { message: string };
await server.close();
await server.closed;
