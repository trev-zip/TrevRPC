import { create } from "@bufbuild/protobuf";
import { createClient, type MessageCodec, type Transport } from "@trevrpc/client";

import {
  Codecs,
  ScalarsCodec,
  ScalarsSchema,
  SubsetSchema,
  type Scalars,
} from "../../build/test/gen/codec_pb.js";

declare const transport: Transport;

ScalarsCodec satisfies MessageCodec<typeof ScalarsSchema>;

const client = createClient(Codecs, transport);
(await client.echo({ i32: 1 })) satisfies Scalars;
// @ts-expect-error codecs come with their service
createClient(Codecs, transport, { codecs: [ScalarsCodec] });

const bytes: Uint8Array<ArrayBuffer> = ScalarsCodec.encode(create(ScalarsSchema, { s: "x" }));
ScalarsCodec.decode(bytes) satisfies Scalars;
// @ts-expect-error a codec encodes messages of its own type
ScalarsCodec.encode(create(SubsetSchema));
