// The Vite plugin, which also works in Rolldown and Rollup: loads an imported .proto file as the
// JavaScript that protoc-gen-trevrpc-js generates for it, protoc-gen-es's code with the codecs.
import { existsSync } from "node:fs";
import { isAbsolute, join, resolve } from "node:path";

import {
  configFiles,
  findCompiler,
  findRoots,
  ProtoCompiler,
  ProtoError,
  replaceImports,
  slashed,
} from "./compiler.js";
import { MissingFiles } from "./missing-files.js";

const Id = /^([^?]+\.proto)$/;
/** Before the import path of a file that is only in the compiler, such as trevrpc/options.proto. */
const Carried = "trevrpc-proto:";

/** See index.d.ts. */
export function protoImport({ roots, compiler: command } = {}) {
  const directories = typeof roots === "string" ? [roots] : roots;
  if (directories !== undefined && (!Array.isArray(directories) || directories.length === 0)) {
    throw new TypeError("protoImport()'s roots option must name the directories protos are in");
  }
  let base = process.cwd();
  let server;
  let compiler;
  /**
   * The paths of each proto that doesn't load, of what it imports and of the files its roots are
   * from, by its own path.
   */
  const broken = new Map();
  const missingFiles = new MissingFiles();

  /** The files that the roots are from, whether or not they exist. */
  const settings = () => (directories === undefined ? configFiles(base) : []);
  const ownRoots = () => directories?.map((root) => resolve(base, root));

  const openCompiler = async () => {
    const found = await findCompiler(command, base);
    const { roots: own, deps } =
      directories === undefined ? await findRoots(found, base) : { roots: ownRoots(), deps: [] };
    server?.watcher.add(own);
    return new ProtoCompiler({ roots: [...own, ...deps], compiler: found, target: "js" });
  };
  // Opened at the first .proto import, and again after it failed or the settings changed.
  const getCompiler = () => {
    if (compiler === undefined) {
      const opening = openCompiler();
      compiler = opening;
      opening.catch(() => {
        if (compiler === opening) {
          compiler = undefined;
        }
      });
    }
    return compiler;
  };

  return {
    name: "trevrpc:proto-import",
    enforce: "pre",

    configResolved(config) {
      base = config.root;
    },

    configureServer(devServer) {
      // The dev server only watches files in its root and those that exist when they are loaded.
      server = devServer;
      server.watcher.add(ownRoots() ?? settings());
    },

    buildStart() {
      missingFiles.clear();
    },

    closeWatcher() {
      missingFiles.close();
    },

    watchChange(id) {
      if (settings().some((file) => slashed(file) === slashed(id))) {
        compiler = undefined;
      }
    },

    hotUpdate({ file, modules, timestamp }) {
      const { hot, moduleGraph } = this.environment;
      // The code of a proto depends on the protos it imports, such as on whether a type is a
      // message or an enum, but the dev server keeps the code of a module that imports a changed
      // one, and only has it import the new one. Have it load the protos that import it again.
      const importers = new Set();
      const addImporters = (module) => {
        for (const importer of module.importers) {
          if (isOwn(importer.id ?? "") && !importers.has(importer)) {
            importers.add(importer);
            addImporters(importer);
          }
        }
      };
      modules.forEach(addImporters);
      importers.forEach((module) =>
        moduleGraph.invalidateModule(module, new Set(), timestamp, true),
      );
      // The dev server doesn't know what a proto that failed to load imports, and doesn't update a
      // module that never loaded, nor those that import it. Have it load the proto again, and the
      // browser the page, which shows the error until then.
      const failed = Array.from(broken).flatMap(([path, files]) =>
        files.has(file) ? [...(moduleGraph.getModulesByFile(path) ?? [])] : [],
      );
      if (failed.length > 0) {
        hot.send({ type: "full-reload" });
      } else if (importers.size === 0) {
        return undefined;
      }
      return [...new Set([...modules, ...importers, ...failed])];
    },

    resolveId: {
      async handler(source, importer) {
        if (source.startsWith(Carried)) {
          return `\0${source}`;
        }
        // What moduleCode() imports. An application's own import may be absolute too, from the root
        // of its project, which the bundler resolves.
        if (importer !== undefined && isOwn(importer) && isOwn(source)) {
          return source;
        }
        // The generated code imports @bufbuild/protobuf and @trevrpc/client from wherever the
        // protos are, which may be outside the project. Use the project's copies, the same as its
        // own code does.
        if (importer !== undefined && isOwn(importer) && !/^[./\0]/.test(source)) {
          return await this.resolve(source, join(base, "index.js"), { skipSelf: true });
        }
        return undefined;
      },
    },

    load: {
      filter: { id: /\.proto$/ },
      async handler(id) {
        const [, file] = Id.exec(id) ?? [];
        if (file === undefined || !isOwn(id)) {
          return undefined;
        }
        const settingsFiles = settings();
        settingsFiles.filter(existsSync).forEach((path) => this.addWatchFile(path));
        const carried = file.startsWith(`\0${Carried}`);
        if (!carried) {
          this.addWatchFile(file);
        }
        let protos;
        let entry;
        try {
          protos = await getCompiler();
          entry = carried
            ? await protos.generateCarried(file.slice(Carried.length + 1))
            : await protos.generate(file);
        } catch (error) {
          // Whatever the error is, the change that fixes it may be in a file that this one imports.
          const { found, missing } = (await protos?.imports(file)) ?? {
            found: new Set(),
            missing: new Set(),
          };
          broken.set(
            slashed(file),
            new Set([file, ...found, ...missing, ...settingsFiles].map(slashed)),
          );
          found.forEach((path) => this.addWatchFile(path));
          if (protos === undefined) {
            // trevrpc.toml may be missing, or the trevrpc.lock beside it.
            settingsFiles.filter((path) => !existsSync(path)).forEach((path) => missing.add(path));
          }
          // The dev server watches the roots and the settings itself.
          if (this.meta.watchMode && server === undefined && missing.size > 0) {
            this.addWatchFile(missingFiles.add(missing));
          }
          if (error instanceof ProtoError) {
            const [{ line, column }] = error.errors;
            this.error({ message: error.message, id: file, loc: { file, line, column } });
          }
          throw error;
        }
        broken.delete(slashed(file));
        // What a file generates depends on the files it imports, such as on whether a type is a
        // message or an enum.
        entry.dependencies.forEach((dependency) => this.addWatchFile(dependency));
        return {
          code: await moduleCode(protos, entry),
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

/** A proto's module: its code, which imports other protos by their paths. */
async function moduleCode(protos, entry) {
  return await replaceImports(entry.code, entry.name, async (specifier, imported) => {
    if (imported === undefined) {
      return specifier;
    }
    const path = (await protos.locate(imported)) ?? `${Carried}${imported}`;
    return JSON.stringify(path).slice(1, -1);
  });
}
