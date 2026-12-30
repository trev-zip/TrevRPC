// Echo for grpc-js, as @grpc/proto-loader makes it when it loads interop.proto (see README.md).
import { fileURLToPath } from "node:url";

import { loadPackageDefinition } from "@grpc/grpc-js";
import { loadSync } from "@grpc/proto-loader";

const proto = fileURLToPath(new URL("gen/interop.proto", import.meta.url));
// Without `defaults`, a field that has its default value is missing from a message.
const definition = loadPackageDefinition(loadSync(proto, { defaults: true }));

/** The client's constructor, whose `service` is what a server adds. */
export const { Echo } = definition.trevrpc.interop.v1;
