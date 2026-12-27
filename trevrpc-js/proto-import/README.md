# @trevrpc/proto-import

Import `.proto` files in TypeScript, without generated files in the project, for the [TrevRPC](https://trev.zip/llc/TrevRPC) browser client, [`@trevrpc/client`](https://www.npmjs.com/package/@trevrpc/client):

```ts
import { connect, createClient } from "@trevrpc/client";

import { Greeter } from "../proto/greeter.proto";

const channel = await connect("https://example.com:4433/trevrpc");
const greeter = createClient(Greeter, channel);
```

The package has two parts, which run the same generator in memory:

- a plugin for Vite, Rolldown and Rollup, which loads a `.proto` import as JavaScript;
- a [content mapper](https://www.typescriptlang.org/docs/handbook/content-mappers/introduction.html) for TypeScript 7.1 and later, which gives the import its types, in `tsc` and in editors.

An imported file exports what [`@trevrpc/protoc-gen-trevrpc-js`](https://www.npmjs.com/package/@trevrpc/protoc-gen-trevrpc-js) generates for it: what [`protoc-gen-es`](https://github.com/bufbuild/protobuf-es) does (`HelloRequestSchema`, `HelloRequest`, `Greeter`), and the codecs of the messages (`HelloRequestCodec`), which the services carry, so that their clients and servers use them. Builds leave out the codecs that aren't used.

## Setup

```sh
npm install @trevrpc/client @bufbuild/protobuf
npm install --save-dev @trevrpc/proto-import @trevrpc/protoc-gen-trevrpc-js @trevrpc/cli
```

The protos are those of the project's `trevrpc.toml`, in the directory of `tsconfig.json` and Vite's root or above it, as [`trevrpc generate`](https://trev.zip/llc/TrevRPC/src/branch/main/cli#trevrpctoml) finds it. [`trevrpc init`](https://trev.zip/llc/TrevRPC/src/branch/main/cli#trevrpc-init) writes one:

```toml
inputs = ["proto"]
```

[`trevrpc`](https://trev.zip/llc/TrevRPC/src/branch/main/cli), which [`@trevrpc/cli`](https://www.npmjs.com/package/@trevrpc/cli) installs, compiles the protos. It is used wherever it is installed in the project or above it, in editors too. Without it, or on a platform that it has no executable for, `trevrpc` on `PATH` is used, or else `protoc`. `trevrpc` carries `trevrpc/options.proto` and `buf/validate/validate.proto`; with `protoc`, schemas that import them need them in one of the roots.

Add the plugin to `vite.config.ts`:

```ts
import { protoImport } from "@trevrpc/proto-import";
import { defineConfig } from "vite";

export default defineConfig({ plugins: [protoImport()] });
```

and the content mapper to `tsconfig.json`:

```jsonc
{
  "compilerOptions": {
    // ...
  },
  "contentMappers": [{ "package": "@trevrpc/proto-import" }],
}
```

`tsc` only runs content mappers with `--runExternalCode`:

```sh
tsc --noEmit --runExternalCode
```

Editors run them in trusted workspaces.

## Options

Neither part needs any. Both take the same ones, and need the same values:

| Option     | Value                    | Default                                               | Meaning                                                                                                                                                    |
| ---------- | ------------------------ | ----------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `roots`    | a path or a list of them | the `inputs`, `includes` and `deps` of `trevrpc.toml` | The directories that hold protos, which import each other by their paths within them, as with `protoc -I`. Relative to Vite's root, and to `tsconfig.json` |
| `compiler` | a name or a path         | `trevrpc`, or `protoc` if it isn't found              | The program that compiles protos: a `trevrpc` or a `protoc`. Names are looked up on `PATH`, but `trevrpc` in the project's `@trevrpc/cli` first            |

In `tsconfig.json` they go in the mapper's `options`:

```jsonc
"contentMappers": [{ "package": "@trevrpc/proto-import", "options": { "roots": "../proto" } }]
```

`trevrpc` reads `trevrpc.toml`, with `trevrpc roots`, and downloads the `deps` that `trevrpc.lock` pins if its cache lacks them. A project without it, which compiles with `protoc`, sets `roots`. Of `trevrpc.toml`, only the roots apply: the options of `[js]` are those of generated files.

The roots may be outside the project, such as `../proto` in a monorepo: generated code uses the project's `@bufbuild/protobuf` and `@trevrpc/client`.

## Behavior

- An import names the file with its extension, relative to the importing file, as any other module.
- A proto that doesn't compile fails the build, and shows its errors at their place in the `.proto` file, in `tsc`, editors and Vite.
- A change to a proto also updates the protos that import it, and one to `trevrpc.toml` or `trevrpc.lock` all of them, in Vite's dev server, `tsc --watch`, `tsc --incremental` and editors.
- In editors, go to definition leads from a message, enum, service, field, oneof, enum value, method or extension in TypeScript to its name in the proto, and find references leads from there to its uses in TypeScript. Renaming one in TypeScript doesn't change the proto.

## Limitations

- Only bundlers with the plugin load `.proto` imports: Node.js on its own, and tools that don't run the plugins of Vite, Rolldown or Rollup, fail on them. [Vitest](https://vitest.dev) runs Vite's.
- `tsc` emits declarations for `.proto` files, and no JavaScript. A library that others import should publish the output of a bundler, or generated files.
- Editors start TypeScript when a TypeScript file is opened, not for a `.proto` file alone.
- `tsc --watch` doesn't watch directories near the root of the file system, so it doesn't notice changes to a `trevrpc.toml` directly in a directory such as `~/app` or `/srv/app`, unless `tsconfig.json` is beside it.
- The options of `protoc-gen-es`, such as `json_types`, can't be set.

Projects that need any of these can generate files with [`trevrpc generate --js`](https://trev.zip/llc/TrevRPC/src/branch/main/cli) or `protoc` instead.

## Development

```sh
npm ci --prefix ..
npm ci --prefix ../protoc-gen-trevrpc-js
npm ci
npm run check      # format check, lint, typecheck, tests
```

The tests run with `protoc`, and also with `trevrpc` if it is on `PATH`, for which `cargo build` in `cli/` makes `cli/target/debug/trevrpc`. `nix build .#trevrpc-js-proto-import` runs them with both. `TS_CONTENT_MAPPER_DEBUG=1` makes `tsc` print what it exchanges with the content mapper.

The generated code is that of `@trevrpc/protoc-gen-trevrpc-js`, which runs the generator of the exact `@bufbuild/protoc-gen-es` version it depends on.
