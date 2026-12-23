export interface ProtoImportOptions {
  /**
   * The directories that hold protos, relative to Vite's root (in Rolldown and Rollup, to the
   * working directory). Protos import each other by their paths within them, as with `protoc -I`.
   * Give the `roots` of the content mapper in `tsconfig.json` the same directories.
   */
  roots: string | readonly string[];
  /**
   * The program that compiles the protos: `trevrpc` or `protoc`, by a name on `PATH` or a path. By
   * default, `trevrpc` if it is on `PATH`, or else `protoc`.
   */
  compiler?: string | undefined;
}

/** The plugin, as Vite, Rolldown and Rollup take it. */
export interface ProtoImportPlugin {
  name: string;
  enforce: "pre";
  configResolved(config: { root: string }): void;
  configureServer(server: { watcher: { add(paths: string[]): unknown } }): void;
  hotUpdate<Module>(
    this: {
      environment: {
        hot: { send(message: { type: "full-reload" }): void };
        moduleGraph: { getModulesByFile(file: string): Set<Module> | undefined };
      };
    },
    options: { file: string; modules: Module[] },
  ): Module[] | undefined;
  resolveId: {
    handler(
      this: {
        resolve(
          source: string,
          importer?: string,
          options?: { skipSelf?: boolean },
        ): Promise<{ id: string } | null>;
      },
      source: string,
      importer: string | undefined,
    ): Promise<string | { id: string } | null | undefined>;
  };
  load: {
    filter: { id: RegExp };
    handler(
      this: {
        addWatchFile(id: string): void;
        error(error: {
          message: string;
          id: string;
          loc: { file: string; line: number; column: number };
        }): never;
      },
      id: string,
    ): Promise<{ code: string; map: { mappings: "" }; moduleSideEffects: boolean } | undefined>;
  };
}

/**
 * A plugin for Vite, Rolldown and Rollup that loads `.proto` imports: the messages and services as
 * `protoc-gen-es` generates them, and their codecs as `protoc-gen-trevrpc-js` does.
 *
 * ```ts
 * import { protoImport } from "@trevrpc/proto-import";
 * import { defineConfig } from "vite";
 *
 * export default defineConfig({ plugins: [protoImport({ roots: "proto" })] });
 * ```
 *
 * TypeScript reads the types of the same imports with this package as a content mapper; see the
 * README.
 */
export function protoImport(options: ProtoImportOptions): ProtoImportPlugin;
