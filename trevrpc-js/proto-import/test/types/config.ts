// The plugin's type is one that Vite and Rolldown take. The types of imported protos are checked by
// test/content-mapper.test.js.
import { protoImport, type ProtoImportOptions } from "@trevrpc/proto-import";
import type { Plugin as RolldownPlugin } from "rolldown";
import { defineConfig, type Plugin } from "vite";

export default defineConfig({ plugins: [protoImport({ roots: "proto" })] });

export const vite: Plugin = protoImport({ roots: ["proto", "shared"], compiler: "protoc" });
export const rolldown: RolldownPlugin = protoImport({ roots: ["proto"] });

export const options: ProtoImportOptions = { roots: ["proto"], compiler: undefined };

protoImport();
// @ts-expect-error a root is a path
protoImport({ roots: [1] });
