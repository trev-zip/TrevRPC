# @trevrpc/protoc-gen-trevrpc-js

A `protoc` plugin that generates the messages and services of [`protoc-gen-es`](https://github.com/bufbuild/protobuf-es) for [TrevRPC](https://trev.zip/llc/TrevRPC), with a codec for each message, which the services carry: clients of [`@trevrpc/client`](https://www.npmjs.com/package/@trevrpc/client) and servers of [`@trevrpc/server`](https://www.npmjs.com/package/@trevrpc/server) encode and decode their messages with them, without any setup. A codec encodes and decodes the same protobuf-es messages as `toBinary` and `fromBinary`, to the same bytes, with code written for its message type instead of protobuf-es's generic per-field dispatch.

The plugin takes the place of `protoc-gen-es`, whose generator it runs, and writes the same `<file>_pb.js`, with the codecs added. Services that `protoc-gen-es` generates alone work too, with protobuf-es's encoding.

> **Compatibility:** the plugin shares its version with `@trevrpc/client` and the other TrevRPC runtimes:
> generated code needs the `@trevrpc/client` of the plugin's version or later. Compatibility
> across different versions isn't guaranteed yet; that's a milestone for 2.0.
> `protoc-gen-trevrpc-js --version` prints the plugin's version, as `protoc-gen-trevrpc-js <version>`.

```sh
npm install @trevrpc/client @bufbuild/protobuf
npm install --save-dev @trevrpc/protoc-gen-trevrpc-js
```

Run it in place of `protoc-gen-es`, in `buf.gen.yaml`:

```yaml
version: v2
plugins:
  - local: protoc-gen-trevrpc-js
    out: src/gen
    opt: target=ts
    include_imports: true
```

and use the service as any other:

```ts
import { createClient } from "@trevrpc/client";

import { Greeter } from "./gen/greeter_pb.js";

const greeter = createClient(Greeter, channel); // encodes and decodes with the codecs
```

- Each message gets a codec, such as `GreetRequestCodec`, next to its schema, and each service carries the codecs of its request and response types.
- Messages are the usual protobuf-es messages, with the same property order and `$unknown` for unknown fields, so `create`, `equals`, `toJson` and the generated types work on them as before.
- A codec fails where protobuf-es fails, with protobuf-es's error: invalid values such as an `int32` of 1.5, invalid UTF-8 in a string, truncated input, and messages nested more than 100 deep.
- Decoding differs on two kinds of malformed input: a known field sent with another wire type is kept in `$unknown`, as the Go and Rust runtimes keep it, where `fromBinary` reads it as its declared type anyway; and a nested message or group whose last field runs past its length makes the codec fail and fall back to `fromBinary`, which accepts it, so such input is decoded twice. It differs on one kind of valid input too: when a message has fields it doesn't know besides a number its closed enum doesn't know, `fromBinary` loses the number (a bug of protobuf-es), where the codec keeps both in `$unknown`, in the order they came.
- Methods whose types have no codec, such as the well-known types, use protobuf-es. A codec applies only to the schema in its own file.
- `GreetRequestCodec.encode(message)` and `GreetRequestCodec.decode(bytes)` run a codec directly, like `toBinary` and `fromBinary`.
- Bundlers leave out the codecs of the services and messages that aren't used.
- A codec whose name is taken in its file, by an enum, a service or an extension, ends with a `$`: next to an `enum VideoCodec`, the codec of `message Video` is `VideoCodec$`.

The generated code covers the messages of proto3, proto2 and editions files (every edition protoc-gen-es accepts): explicit and implicit presence, `required` fields, closed enums, groups and other delimited messages, packed and expanded lists, `[default = ...]` values, and fields that don't validate UTF-8, all as protobuf-es handles them: a field that was never set reads its default from the prototype chain of the same object protobuf-es uses, a number a closed enum doesn't have goes to `$unknown`, and a message without a `required` field fails to encode with protobuf-es's error. Messages with a field that protobuf-es represents specially (a wrapper type such as `google.protobuf.StringValue`, which it unboxes, or `google.protobuf.Struct`, which is a JSON object) get a codec that runs protobuf-es, as do fields of message types that weren't generated in the same run, such as the other well-known types, which stay protobuf-es's even inside a group. Their encoding is unchanged; only their speed is protobuf-es's.

The plugin takes the options of `protoc-gen-es`: protoplugin's, such as `target` (`js`, `ts`, `dts`, or a combination like `js+dts`), `import_extension` and `js_import_style`, and its own, `json_types`, `valid_types` and `erasable_syntax`. It runs the generator of the exact `@bufbuild/protoc-gen-es` version it depends on, through a module of that package that isn't part of its API (`src/protoc-gen-es.js`); its tests check that the code is `protoc-gen-es`'s.

## Development

The plugin runs from this directory with the dependencies of trevrpc-js, whose tests generate codecs with it and check them against protobuf-es (`test/codec.test.js`):

```sh
npm ci --prefix ..
npm run build --prefix ..
npm test --prefix ..
npm ci
npm test           # its own tests: the code of protoc-gen-es, and the services' codecs (needs protoc)
npm run check      # format check, lint
```

`nix build .#trevrpc-js.protocGen` checks the published files and runs the installed plugin; `nix build .#trevrpc-js` builds it too and puts it next to the library.
