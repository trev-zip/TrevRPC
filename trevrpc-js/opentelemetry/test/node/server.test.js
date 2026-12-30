// The metrics, spans and trace context of calls between the client and the server of @trevrpc/native,
// over the loopback interface.
import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as nextTurn } from "node:timers/promises";

import { SpanKind, SpanStatusCode, context, propagation, trace } from "@opentelemetry/api";
import { Code, TrevRpcError, connect, createClient } from "trevrpc/client";
import { createServer } from "trevrpc/server";

import { Echo } from "../../build/test/gen/echo_pb.js";
import {
  createClientPropagation,
  createServerMetrics,
  createServerTracing,
} from "../../src/index.js";
import { meter, propagator, tracer } from "../support.js";

/** Serves Echo with `handlers` until the test ends, and returns a client of it. */
async function serve(t, handlers, options, { transports, ...clientOptions } = {}) {
  const server = createServer({ developmentCertificate: true, ...options });
  server.addService(Echo, handlers);
  const { port, tcpPort } = await server.listen({ host: "127.0.0.1" });
  t.after(() => server.close());
  const channel = await connect(`https://127.0.0.1:${port}`, {
    tls: { ca: server.developmentCertificate.pem, serverName: "localhost" },
    tcpAddress: `127.0.0.1:${tcpPort}`,
    transports,
  });
  t.after(() => channel.close());
  return createClient(Echo, channel, clientOptions);
}

/** The server span of `spans`, and the others by name. */
function split(spans) {
  const server = spans.filter(({ kind }) => kind === SpanKind.SERVER);
  assert.equal(server.length, 1);
  const others = spans.filter((span) => span !== server[0]);
  return [server[0], Object.fromEntries(others.map((span) => [span.name, span]))];
}

/** Settles once `count` spans ended: a client can hear of the end of its call before the span does. */
async function ended(spans, count) {
  const deadline = performance.now() + 5_000;
  while (spans().length < count) {
    assert.ok(performance.now() < deadline, `${spans().length} of ${count} spans ended`);
    await nextTurn();
  }
  return spans();
}

for (const [transport, network] of [
  ["quic", "quic"],
  ["qmux", "tcp"],
]) {
  test(`a call over ${transport} has a span that its handler's are children of`, async (t) => {
    const { tracerProvider, spans } = tracer();
    const { meterProvider, measured } = meter();
    const tracing = tracerProvider.getTracer("test");
    const client = await serve(
      t,
      {
        async *serverStream() {
          for (const name of ["first", "second"]) {
            await tracing.startActiveSpan(name, async (span) => {
              await nextTurn();
              span.end();
            });
            yield {};
          }
        },
      },
      {
        interceptors: [createServerTracing({ tracerProvider, propagator })],
        metrics: createServerMetrics({ meterProvider }),
      },
      { transports: [transport] },
    );
    for await (const _ of await client.serverStream({}));

    const [server, { first, second }] = split(await ended(spans, 3));
    assert.equal(server.name, "opentelemetry.v1.Echo/ServerStream");
    assert.equal(server.instrumentationScope.name, "@trevrpc/opentelemetry");
    assert.equal(server.parentSpanContext, undefined);
    assert.deepEqual(server.links, []);
    assert.equal(server.status.code, SpanStatusCode.UNSET);
    const port = server.attributes["client.port"];
    assert.ok(port > 0);
    assert.deepEqual(server.attributes, {
      "rpc.system.name": "trevrpc",
      "rpc.method": "opentelemetry.v1.Echo/ServerStream",
      "network.transport": network,
      "trevrpc.transport": transport,
      "client.address": "127.0.0.1",
      "client.port": port,
      "rpc.response.status_code": "OK",
    });
    for (const span of [first, second]) {
      assert.equal(span.parentSpanContext.spanId, server.spanContext().spanId);
      assert.equal(span.spanContext().traceId, server.spanContext().traceId);
    }
    const [{ attributes, value }] = (await measured()).metrics["rpc.server.call.duration"]
      .dataPoints;
    assert.equal(attributes["trevrpc.transport"], transport);
    assert.equal(value.count, 1);
  });
}

for (const trustRemote of [false, true]) {
  test(`a client's trace is ${trustRemote ? "continued" : "linked"}`, async (t) => {
    const { tracerProvider, spans } = tracer();
    let baggage;
    const client = await serve(
      t,
      {
        unary() {
          baggage = propagation.getActiveBaggage()?.getEntry("tenant")?.value;
          return {};
        },
      },
      { interceptors: [createServerTracing({ tracerProvider, propagator, trustRemote })] },
      { interceptors: [createClientPropagation({ propagator })] },
    );
    const parent = tracerProvider.getTracer("test").startSpan("client");
    const active = propagation.setBaggage(
      trace.setSpan(context.active(), parent),
      propagation.createBaggage({ tenant: { value: "t" } }),
    );
    await context.with(active, () => client.unary({}));
    parent.end();

    const [server] = split(await ended(spans, 2));
    const { traceId, spanId } = parent.spanContext();
    if (trustRemote) {
      assert.equal(server.spanContext().traceId, traceId);
      assert.equal(server.parentSpanContext.spanId, spanId);
      assert.deepEqual(server.links, []);
    } else {
      assert.notEqual(server.spanContext().traceId, traceId);
      assert.equal(server.parentSpanContext, undefined);
      assert.deepEqual(
        server.links.map((link) => [link.context.traceId, link.context.spanId]),
        [[traceId, spanId]],
      );
    }
    assert.equal(baggage, trustRemote ? "t" : undefined);
  });
}

test("a global tracer provider that is set after the server is made is used", async (t) => {
  const { tracerProvider, spans } = tracer();
  const interceptors = [createServerTracing()];
  trace.setGlobalTracerProvider(tracerProvider);
  t.after(() => trace.disable());
  const client = await serve(t, { unary: () => ({}) }, { interceptors });
  await client.unary({});
  const [{ instrumentationScope }] = await ended(spans, 1);
  assert.equal(instrumentationScope.name, "@trevrpc/opentelemetry");
  assert.equal(instrumentationScope.schemaUrl, "https://opentelemetry.io/schemas/1.43.0");
});

test("the span of a failed call says why, also when the client is not told", async (t) => {
  const { tracerProvider, exporter, spans } = tracer();
  const failures = {
    notFound: new TrevRpcError(Code.NotFound, "no such thing"),
    unavailable: new TrevRpcError(Code.Unavailable, "busy", {}, { cause: new Error("the pool") }),
    internal: new TrevRpcError(Code.Internal, "the disk is full"),
    bug: new TypeError("a bug"),
    text: "just text",
  };
  const client = await serve(
    t,
    {
      unary({ message }) {
        throw failures[message];
      },
    },
    { interceptors: [createServerTracing({ tracerProvider })], onError() {} },
  );
  for (const [name, type, message] of [
    ["notFound"],
    ["unavailable", "UNAVAILABLE", /busy/],
    ["internal", "INTERNAL", /the disk is full/],
    ["bug", "INTERNAL", /^a bug$/],
    ["text", "INTERNAL", /^just text$/],
  ]) {
    exporter.reset();
    await assert.rejects(client.unary({ message: name }), TrevRpcError);
    const [{ attributes, status, events }] = await ended(spans, 1);
    assert.equal(attributes["error.type"], type);
    if (type === undefined) {
      assert.equal(attributes["rpc.response.status_code"], "NOT_FOUND");
      assert.equal(status.code, SpanStatusCode.UNSET);
      assert.deepEqual(events, []);
    } else {
      assert.equal(attributes["rpc.response.status_code"], type);
      assert.deepEqual(status, { code: SpanStatusCode.ERROR, message: type });
      assert.deepEqual(
        events.map((event) => event.name),
        ["exception"],
      );
      assert.match(events[0].attributes["exception.message"], message);
    }
  }
});

test("trace context that is no text, or nonsense, is left out", async (t) => {
  const { tracerProvider, exporter, spans } = tracer();
  const client = await serve(
    t,
    { unary: () => ({}) },
    { interceptors: [createServerTracing({ tracerProvider, propagator, trustRemote: true })] },
  );
  for (const traceparent of [new Uint8Array([0xff, 0xfe]), "nonsense"]) {
    exporter.reset();
    await client.unary({}, { metadata: { traceparent } });
    const [span] = await ended(spans, 1);
    assert.equal(span.parentSpanContext, undefined);
  }
});
