export interface ProtoImportOptions {
  /**
   * The directories that hold protos, relative to Vite's root (in Rolldown and Rollup, to the
   * working directory). Protos import each other by their paths within them, as with `protoc -I`.
   * By default, `trevrpc` reads them from the `inputs`, `includes` and `deps` of `trevrpc.toml`, in
   * Vite's root or above it. If set, give the content mapper in `tsconfig.json` the same ones.
   */
  roots?: string | readonly string[] | undefined;
  /**
   * The program that compiles the protos: `trevrpc` or `protoc`, by a name or a path. Names are
   * looked up on `PATH`, but `trevrpc` in the project's `@trevrpc/cli` first. By default, `trevrpc`
   * if it is found, or else `protoc`.
   */
  compiler?: string | undefined;
}

/** The plugin, as Vite, Rolldown and Rollup take it. */
export interface ProtoImportPlugin {
  name: string;
  enforce: "pre";
  configResolved(config: { root: string }): void;
  configureServer(server: { watcher: { add(paths: string[]): unknown } }): void;
  buildStart(): void;
  closeWatcher(): void;
  watchChange(id: string): void;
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
        meta: { watchMode: boolean };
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
 * `protoc-gen-trevrpc-js` generates them: `protoc-gen-es`'s code, with the codecs of the messages,
 * which the services carry.
 *
 * ```ts
 * import { protoImport } from "@trevrpc/proto-import";
 * import { defineConfig } from "vite";
 *
 * export default defineConfig({ plugins: [protoImport()] });
 * ```
 *
 * TypeScript reads the types of the same imports with this package as a content mapper; see the
 * README.
 */
export function protoImport(options?: ProtoImportOptions): ProtoImportPlugin;
