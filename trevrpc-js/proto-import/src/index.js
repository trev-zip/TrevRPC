// The Vite plugin, which also works in Rolldown and Rollup: loads an imported .proto file as the
// JavaScript that protoc-gen-es and protoc-gen-trevrpc-js generate for it.
//
// An import of `greeter.proto` is a module that exports everything of two others: the code of
// protoc-gen-es (`greeter.proto?trevrpc-pb`) and of protoc-gen-trevrpc-js
// (`greeter.proto?trevrpc-codecs`). They stay apart because each generator picks names that are
// unique only within its own file: a message named Reader would clash with the codecs' import.
import { existsSync } from "node:fs";
import { dirname, isAbsolute, join, resolve } from "node:path";

import { findCompiler, ProtoCompiler, ProtoError, replaceImports, slashed } from "./compiler.js";

const Id = /^([^?]+\.proto)(?:\?trevrpc-(pb|codecs))?$/;
/** Before the import path of a file that is only in the compiler, such as trevrpc/options.proto. */
const Carried = "trevrpc-proto:";

/** See index.d.ts. */
export function protoImport({ roots, compiler: command }) {
  const directories = typeof roots === "string" ? [roots] : roots;
  if (!Array.isArray(directories) || directories.length === 0) {
    throw new TypeError("protoImport() needs the roots option: the directories protos are in");
  }
  let base = process.cwd();
  let compiler;
  /** The paths of each proto that doesn't compile and of what it imports, by its own path. */
  const broken = new Map();

  // The compiler is looked for at the first .proto import, and again after it wasn't found.
  const getCompiler = () => {
    compiler ??= findCompiler(command, base).then(
      (found) =>
        new ProtoCompiler({
          roots: directories.map((root) => resolve(base, root)),
          compiler: found,
          target: "js",
        }),
    );
    compiler.catch(() => (compiler = undefined));
    return compiler;
  };

  return {
    name: "trevrpc:proto-import",
    enforce: "pre",

    configResolved(config) {
      base = config.root;
    },

    configureServer(server) {
      // The dev server only watches files in its root and those that exist when they are loaded.
      server.watcher.add(directories.map((root) => resolve(base, root)));
    },

    hotUpdate({ file, modules }) {
      // The dev server doesn't know what a proto that failed to load imports, and doesn't update a
      // module that never loaded, nor those that import it. Have it load the proto again, and the
      // browser the page, which shows the error until then.
      const { hot, moduleGraph } = this.environment;
      const failed = Array.from(broken).flatMap(([path, files]) =>
        files.has(file) ? [...(moduleGraph.getModulesByFile(path) ?? [])] : [],
      );
      if (failed.length === 0) {
        return undefined;
      }
      hot.send({ type: "full-reload" });
      return [...new Set([...modules, ...failed])];
    },

    resolveId: {
      async handler(source, importer) {
        if (source.startsWith(Carried)) {
          return `\0${source}`;
        }
        if (Id.exec(source)?.[2] !== undefined && isAbsolute(source)) {
          return source;
        }
        // The generated code imports @bufbuild/protobuf and @trevrpc/trevrpc-js from wherever the
        // protos are, which may be outside the project. Use the project's copies, the same as its
        // own code does.
        if (importer !== undefined && isOwn(importer) && !/^[./\0]/.test(source)) {
          return await this.resolve(source, join(base, "index.js"), { skipSelf: true });
        }
        return undefined;
      },
    },

    load: {
      filter: { id: /\.proto(?:\?trevrpc-(?:pb|codecs))?$/ },
      async handler(id) {
        const [, file, part] = Id.exec(id) ?? [];
        if (file === undefined || !isOwn(id)) {
          return undefined;
        }
        const protos = await getCompiler();
        let entry;
        if (file.startsWith(`\0${Carried}`)) {
          entry = await protos.generateCarried(file.slice(Carried.length + 1));
        } else {
          this.addWatchFile(file);
          try {
            entry = await protos.generate(file);
          } catch (error) {
            if (error instanceof ProtoError) {
              const { found, missing } = await protos.imports(file);
              broken.set(slashed(file), new Set([file, ...found, ...missing].map(slashed)));
              found.forEach((path) => this.addWatchFile(path));
              // Rolldown doesn't notice a file it watches appear, but does a change of a directory.
              missing.forEach((path) => this.addWatchFile(existingDirectory(path)));
              const [{ line, column }] = error.errors;
              this.error({ message: error.message, id: file, loc: { file, line, column } });
            }
            throw error;
          }
          broken.delete(slashed(file));
          // What a file generates depends on the files it imports, such as on whether a type is
          // a message or an enum.
          entry.dependencies.forEach((dependency) => this.addWatchFile(dependency));
        }
        return {
          code: await moduleCode(protos, entry, file, part),
          map: { mappings: "" },
          moduleSideEffects: false,
        };
      },
    },
  };
}

/** Whether a module is one this plugin loads. Rollup ignores hook filters it doesn't know. */
function isOwn(id) {
  const file = Id.exec(id)?.[1];
  return file !== undefined && (isAbsolute(file) || file.startsWith(`\0${Carried}`));
}

/** The innermost directory that `path` is in or would be in. */
function existingDirectory(path) {
  let directory = dirname(path);
  while (!existsSync(directory) && directory !== dirname(directory)) {
    directory = dirname(directory);
  }
  return directory;
}

async function moduleCode(protos, entry, file, part) {
  if (part === undefined) {
    const parts = entry.codecs === "" ? ["pb"] : ["pb", "codecs"];
    return parts
      .map((name) => `export * from ${JSON.stringify(`${file}?trevrpc-${name}`)};\n`)
      .join("");
  }
  const code = part === "pb" ? entry.code : entry.codecs;
  return await replaceImports(code, entry.name, async (specifier, imported, kind) => {
    if (imported === undefined) {
      return specifier;
    }
    const path = (await protos.locate(imported)) ?? `${Carried}${imported}`;
    const target = `${path}?trevrpc-${kind === "pb" ? "pb" : "codecs"}`;
    return JSON.stringify(target).slice(1, -1);
  });
}
