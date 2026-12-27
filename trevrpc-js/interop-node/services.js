import { isFieldSet } from "@bufbuild/protobuf";
import { BinaryWriter, WireType } from "@bufbuild/protobuf/wire";

// The services of the interop server; see interop/README.md for what each does.
import {
  CompressedEcho,
  RefusingEcho as SchemaRefusingEcho,
} from "../build/interop/gen/compressed_pb.js";
import {
  CompressedEchoCodecs,
  RefusingEchoCodecs,
} from "../build/interop/gen/compressed_trevrpc.js";
import { EarlyDataEcho } from "../build/interop/gen/early_data_pb.js";
import { EarlyDataEchoCodecs } from "../build/interop/gen/early_data_trevrpc.js";
import { EditionsEcho, EditionsRequestSchema } from "../build/interop/gen/editions_pb.js";
import { EditionsEchoCodecs } from "../build/interop/gen/editions_trevrpc.js";
import { Echo } from "../build/interop/gen/interop_pb.js";
import { EchoCodecs } from "../build/interop/gen/interop_trevrpc.js";
import { DroppableEcho, UnreliableEcho } from "../build/interop/gen/unreliable_pb.js";
import {
  DroppableEchoCodecs,
  UnreliableEchoCodecs,
} from "../build/interop/gen/unreliable_trevrpc.js";
import { ValidatedEcho } from "../build/interop/gen/validated_pb.js";
import { ValidatedEchoCodecs } from "../build/interop/gen/validated_trevrpc.js";
import { ValidationBench } from "../build/interop/gen/validation_bench_pb.js";
import { ValidationBenchCodecs } from "../build/interop/gen/validation_bench_trevrpc.js";
import { createRequestValidator } from "../protovalidate/src/index.js";
import { Code, TrevRpcError } from "../src/node/index.js";

const decoder = new TextDecoder();

/** Answers the `interop-header` request metadata with a header and a trailer. */
function answerHeader(context) {
  const value = context.metadata["interop-header"];
  if (value !== undefined) {
    context.setResponseHeader("interop-header", value);
    context.setResponseMetadata("interop-trailer", value);
  }
}

/** The priority the client gave the call, as the priority scenarios report it. */
function clientPriority(context) {
  const { priority } = context;
  return priority === undefined
    ? "none"
    : `u=${priority.urgency}${priority.incremental ? ", i" : ""}`;
}

/** A google.rpc.RetryInfo of 1.5 seconds. */
function retryInfo() {
  const duration = new BinaryWriter()
    .tag(1, WireType.Varint)
    .int64(1)
    .tag(2, WireType.Varint)
    .int32(500_000_000)
    .finish();
  return {
    type: "google.rpc.RetryInfo",
    value: new BinaryWriter().tag(1, WireType.LengthDelimited).bytes(duration).finish(),
  };
}

/** Throws the status that a request asks to fail with, if any. */
function failAsRequested({ failCode, failMessage }) {
  if (failCode !== 0) {
    const details = failCode === Code.ResourceExhausted ? [retryInfo()] : [];
    throw new TrevRpcError(failCode, failMessage, {}, { details });
  }
}

/** The requests' messages concatenated and their records joined, with their count as the index. */
async function concatenate(requests) {
  let message = "";
  let index = 0;
  const records = [];
  for await (const request of requests) {
    if (request.failCode) {
      failAsRequested(request);
    }
    message += request.message;
    if (request.records !== undefined) {
      records.push(...request.records);
    }
    index += 1;
  }
  return { message, index, records };
}

/** Answers each request as it arrives with `max(count, 1)` echoes, until one asks to fail. */
async function* echoEach(requests) {
  let index = 0;
  for await (const request of requests) {
    failAsRequested(request);
    const { message, count, records } = request;
    for (let echo = 0; echo < Math.max(count, 1); echo += 1) {
      yield { message, index, records };
    }
    index += 1;
  }
}

const echo = {
  unary(request, context) {
    failAsRequested(request);
    answerHeader(context);
    const { metadata } = context;
    if (metadata["interop-transport"] !== undefined) {
      context.setResponseMetadata("interop-transport", context.transport);
    }
    if (metadata["interop-priority"] !== undefined) {
      context.setResponseMetadata("interop-priority", clientPriority(context));
    }
    const suffix = metadata["interop-suffix"];
    return {
      message: suffix === undefined ? request.message : request.message + decoder.decode(suffix),
      index: 0,
      records: request.records,
    };
  },

  async clientStream(requests, context) {
    const response = await concatenate(requests);
    answerHeader(context);
    return response;
  },

  async *serverStream(request, context) {
    answerHeader(context);
    const target = context.metadata["interop-priority-update"];
    if (target !== undefined) {
      yield { message: clientPriority(context), index: 0 };
      await reached(context, decoder.decode(target));
      yield { message: clientPriority(context), index: 1 };
      return;
    }
    const { message, count, records } = request;
    for (let index = 0; index < count; index += 1) {
      yield { message, index, records };
    }
    failAsRequested(request);
  },

  async *bidi(requests, context) {
    answerHeader(context);
    if (context.metadata["interop-priority-update"] === undefined) {
      yield* echoEach(requests);
      return;
    }
    let index = 0;
    for await (const _ of requests) {
      yield { message: clientPriority(context), index };
      index += 1;
    }
  },
};

/** Waits until the client's priority reads `target`, for at most 5 seconds. */
async function reached(context, target) {
  const deadline = performance.now() + 5000;
  while (clientPriority(context) !== target && performance.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

function reportCompressed(context) {
  const { streamCompressed, fieldCompressed } = context.requestsReceived();
  context.setResponseMetadata("interop-stream-compressed-received", String(streamCompressed));
  context.setResponseMetadata("interop-field-compressed-received", String(fieldCompressed));
}

const compressedEcho = {
  unary: (request, context) => echo.unary(request, context),

  async *bidi(requests, context) {
    answerHeader(context);
    yield* echoEach(requests);
    reportCompressed(context);
  },

  async clientStream(requests, context) {
    const response = await concatenate(requests);
    answerHeader(context);
    reportCompressed(context);
    return response;
  },

  plain(request, context) {
    answerHeader(context);
    const { compressed } = context.requestsReceived();
    context.setResponseMetadata("interop-plain-compressed-received", String(compressed));
    return request;
  },
};

/** Sends `count` responses for each request; see `echo_requests` in the Rust server. */
async function* echoRequests(requests, context, supersede, report) {
  let received = 0;
  for await (const request of requests) {
    if (supersede) {
      if (request.supersede) {
        context.supersedeResponses(...supersedeFilters(request));
      }
      const { group, layer, urgency } = request;
      context.setMessageOptions({ group: Number(group), layer, urgency });
    }
    for (let index = 0; index < request.count; index += 1) {
      yield { message: request.message, index };
    }
    received += 1;
  }
  context.setResponseMetadata("interop-received", String(received));
  report(context.requestsReceived());
}

function supersedeFilters({ supersedeBeforeGroup, supersedeFromLayer }) {
  const filters = [];
  if (Number(supersedeBeforeGroup) !== 0) {
    filters.push({ beforeGroup: Number(supersedeBeforeGroup) });
  }
  if (supersedeFromLayer !== 0) {
    filters.push({ fromLayer: supersedeFromLayer });
  }
  return filters;
}

const unreliableEcho = {
  bidi(requests, context) {
    answerHeader(context);
    return echoRequests(requests, context, false, ({ datagrams }) =>
      context.setResponseMetadata("interop-datagrams-received", String(datagrams)),
    );
  },
};

const droppableEcho = {
  bidi(requests, context) {
    answerHeader(context);
    return echoRequests(requests, context, true, ({ messageStreams }) =>
      context.setResponseMetadata("interop-message-streams-received", String(messageStreams)),
    );
  },
};

const validatedEcho = {
  unary: ({ message }) => ({ message, index: 0 }),
  clientStream: concatenate,
};

const validationBench = {
  unary: validatedEcho.unary,
  clientStream: concatenate,
  standardUnary: validatedEcho.unary,
  standardClientStream: concatenate,
  celUnary: validatedEcho.unary,
  celClientStream: concatenate,
};

const earlyDataEcho = {
  unary({ message }, context) {
    answerHeader(context);
    context.setResponseMetadata("interop-early-data", context.earlyData ? "1" : "0");
    return { message, index: 0 };
  },
};

/** What the request held, changed so that a field the server failed to read cannot come back. */
const editionsEcho = {
  unary(request) {
    const swap = ({ x, y }) => ({ x: y, y: x });
    const set = (name) => isFieldSet(request, EditionsRequestSchema.field[name]);
    return {
      textPresent: set("text"),
      ...(set("text") && { text: request.text }),
      count: (request.count + 1) | 0,
      ...(set("point") && { point: swap(request.point) }),
      packed: request.expanded,
      expanded: request.packed,
      ...(set("openLevel") && { openLevel: request.openLevel }),
      ...(set("closedLevel") && { closedLevel: request.closedLevel }),
      points: request.points.map(({ x, y }) => ({ x, y })).reverse(),
    };
  },
};

/**
 * RefusingEcho as a server built from a schema without COMPRESSION_STREAM has it: it refuses every
 * optimistic call, and clients replay them.
 */
const RefusingEcho = {
  ...SchemaRefusingEcho,
  methods: SchemaRefusingEcho.methods.map((method) => ({
    ...method,
    proto: { ...method.proto, options: undefined },
  })),
};

/** Adds every interop service to `server`. */
export function addServices(server) {
  const validator = createRequestValidator();
  server
    .addService(Echo, echo, { codecs: EchoCodecs })
    .addService(CompressedEcho, compressedEcho, { codecs: CompressedEchoCodecs })
    .addService(
      RefusingEcho,
      { clientStream: (requests) => concatenate(requests) },
      { codecs: RefusingEchoCodecs },
    )
    .addService(UnreliableEcho, unreliableEcho, { codecs: UnreliableEchoCodecs })
    .addService(DroppableEcho, droppableEcho, { codecs: DroppableEchoCodecs })
    .addService(ValidatedEcho, validatedEcho, { codecs: ValidatedEchoCodecs, validator })
    .addService(ValidationBench, validationBench, { codecs: ValidationBenchCodecs, validator })
    .addService(EarlyDataEcho, earlyDataEcho, { codecs: EarlyDataEchoCodecs })
    .addService(EditionsEcho, editionsEcho, { codecs: EditionsEchoCodecs });
}
