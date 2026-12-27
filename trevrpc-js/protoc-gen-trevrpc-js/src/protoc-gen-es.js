// protoc-gen-es's generator, whose code this plugin generates its own into: the messages, enums and
// extensions of a `_pb.js` are protoc-gen-es's, and the codecs and services are this plugin's, in the
// same file, so that protoplugin keeps the names each of them imports apart from all the others.
//
// protoc-gen-es exports only its plugin, which runs on a request of its own, not its generator
// functions. Its module passes them to protoplugin's createEcmaScriptPlugin() when it loads, so it
// is loaded here with a `require` that hands it a createEcmaScriptPlugin() that keeps them. The
// module is protoc-gen-es's own, and package.json pins its exact version, as it isn't part of the
// package's API and may change in any release; the tests compare what this plugin generates with
// what protoc-gen-es does.
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { dirname } from "node:path";
import { compileFunction } from "node:vm";

const file = createRequire(import.meta.url).resolve(
  "@bufbuild/protoc-gen-es/dist/cjs/src/protoc-gen-es-plugin.js",
);

/**
 * What protoc-gen-es passes to createEcmaScriptPlugin(): `{ name, version, parseOptions,
 * generateTs, generateJs, generateDts }`.
 */
export const protocGenEs = load();

function load() {
  const require = createRequire(file);
  let init;
  const requireCapturing = (id) => {
    const exports = require(id);
    if (id !== "@bufbuild/protoplugin") {
      return exports;
    }
    return { ...exports, createEcmaScriptPlugin: (options) => (init = options) };
  };
  const module = { exports: {} };
  const parameters = ["exports", "require", "module", "__filename", "__dirname"];
  compileFunction(readFileSync(file, "utf8"), parameters, { filename: file })(
    module.exports,
    requireCapturing,
    module,
    file,
    dirname(file),
  );
  for (const name of ["parseOptions", "generateTs", "generateJs", "generateDts"]) {
    if (typeof init?.[name] !== "function") {
      throw new Error(`protoc-gen-es at ${file} did not create a plugin with ${name}()`);
    }
  }
  return init;
}
