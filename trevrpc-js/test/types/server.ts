import { TrevRpcError, Code, connect, type TransportKind } from "@trevrpc/trevrpc-js";
import {
  createServer,
  type Server,
  type ServerContext,
  type ServerInterceptor,
  type ServiceImplementation,
} from "@trevrpc/trevrpc-js/server";

import { Echo, type EchoRequest, type EchoResponse } from "../../build/interop/gen/interop_pb.js";
import { EchoCodecs } from "../../build/interop/gen/interop_trevrpc.js";

const authenticate: ServerInterceptor = async (context) => {
  if (context.metadata["authorization"] === undefined) {
    throw new TrevRpcError(Code.Unauthenticated, "who?");
  }
  context.values.set("user", "u");
  return ({ code, error }) => console.log(context.method, code, error);
};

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

const server: Server = createServer({
  developmentCertificate: ["localhost"],
  webTransport: { allowedOrigins: ["http://localhost:5173"] },
  interceptors: [authenticate],
  addressValidation: { aboveRate: 1000 },
  fetch: (request, { protocol }) => new Response(`${request.url} ${protocol}`),
  onError: (error, context) => console.error(context?.method, error),
}).addService(Echo, implementation, { codecs: EchoCodecs });
const { port, tcpPort } = await server.listen({ port: 4433 });
port satisfies number;
tcpPort satisfies number | undefined;

const channel = await connect(`https://localhost:${port}`, {
  transports: ["quic", "qmux"],
  tls: { ca: server.developmentCertificate?.pem ?? "", serverName: "localhost" },
  serverCertificateHashes: server.developmentCertificate?.hashes ?? [],
  earlyData: true,
});
channel.transport satisfies TransportKind | undefined;
null as unknown as EchoResponse satisfies { message: string };
await server.close();
await server.closed;
