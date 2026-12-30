import assert from "node:assert/strict";
import test from "node:test";

import { metrics as api } from "@opentelemetry/api";
import { Code } from "trevrpc/client";

import { createServerMetrics } from "../src/index.js";
import { meter } from "./support.js";

const call = {
  id: 1,
  method: "/opentelemetry.v1.Echo/Unary",
  service: "opentelemetry.v1.Echo",
  name: "Unary",
  registered: true,
  kind: "unary",
  transport: "quic",
  remoteAddress: undefined,
  requestBytes: 100,
  responseBytes: 5000,
  elapsedMs: 30,
  code: Code.Ok,
  message: "",
  unreported: 0,
};

test("the duration and sizes of a call are recorded", async () => {
  const { meterProvider, measured } = meter();
  createServerMetrics({ meterProvider }).callFinished(call);
  const { scope, metrics } = await measured();
  assert.equal(scope.name, "@trevrpc/opentelemetry");
  assert.equal(scope.schemaUrl, "https://opentelemetry.io/schemas/1.43.0");
  const recorded = Object.entries(metrics).map(([name, { descriptor, dataPoints }]) => {
    const [{ value, attributes }] = dataPoints;
    assert.equal(dataPoints.length, 1);
    assert.deepEqual(attributes, {
      "rpc.system.name": "trevrpc",
      "rpc.method": "opentelemetry.v1.Echo/Unary",
      "rpc.response.status_code": "OK",
      "network.transport": "quic",
      "trevrpc.transport": "quic",
    });
    const bucket = value.buckets.counts.indexOf(1);
    const { boundaries } = value.buckets;
    return [name, descriptor.unit, value.sum, boundaries[bucket - 1], boundaries[bucket]];
  });
  assert.deepEqual(recorded, [
    ["rpc.server.call.duration", "s", 0.03, 0.025, 0.05],
    ["rpc.server.request.size", "By", 100, 64, 256],
    ["rpc.server.response.size", "By", 5000, 4096, 16384],
  ]);
});

test("the attributes say how a call arrived and ended", async () => {
  const cases = [
    [{ code: Code.NotFound }, { "rpc.response.status_code": "NOT_FOUND" }],
    [{ code: Code.Internal }, { "rpc.response.status_code": "INTERNAL", "error.type": "INTERNAL" }],
    [{ transport: "qmux" }, { "network.transport": "tcp", "trevrpc.transport": "qmux" }],
    [
      { transport: "webtransport" },
      { "network.transport": "quic", "trevrpc.transport": "webtransport" },
    ],
    [{ transport: "websocket" }, { "network.transport": "tcp", "trevrpc.transport": "websocket" }],
    // Clients must not add series.
    [
      { registered: false, service: "made", name: "up", code: Code.Unimplemented },
      {
        "rpc.method": "_OTHER",
        "rpc.response.status_code": "UNIMPLEMENTED",
        "error.type": "UNIMPLEMENTED",
      },
    ],
  ];
  for (const [differs, expected] of cases) {
    const { meterProvider, measured } = meter();
    createServerMetrics({ meterProvider }).callFinished({ ...call, ...differs });
    const { metrics } = await measured();
    for (const { dataPoints } of Object.values(metrics)) {
      assert.deepEqual(dataPoints[0].attributes, {
        "rpc.system.name": "trevrpc",
        "rpc.method": "opentelemetry.v1.Echo/Unary",
        "rpc.response.status_code": "OK",
        "network.transport": "quic",
        "trevrpc.transport": "quic",
        ...expected,
      });
    }
  }
});

test("every code has the name that gRPC gives it", async () => {
  const { meterProvider, measured } = meter();
  const metrics = createServerMetrics({ meterProvider });
  for (const code of Object.values(Code)) {
    metrics.callFinished({ ...call, code });
  }
  const { dataPoints } = (await measured()).metrics["rpc.server.call.duration"];
  const names = dataPoints.map(({ attributes }) => attributes["rpc.response.status_code"]);
  assert.deepEqual(
    new Set(names),
    new Set(
      Object.keys(Code).map((name) => name.replaceAll(/(?<=[a-z])(?=[A-Z])/g, "_").toUpperCase()),
    ),
  );
});

test("a global meter provider that is set after the server is made is used", async (t) => {
  const { meterProvider, measured } = meter();
  const metrics = createServerMetrics();
  api.setGlobalMeterProvider(meterProvider);
  t.after(() => api.disable());
  metrics.callFinished(call);
  assert.ok((await measured()).metrics["rpc.server.call.duration"]);
});
