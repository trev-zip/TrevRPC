# grpc-js and connect-node baselines

`trevrpc-bench-baseline-node` is the Node.js baseline of the [load benchmarks](../../README.md) (see [the baselines](../README.md)): servers and a load client on [grpc-js](https://www.npmjs.com/package/@grpc/grpc-js), and on [connect-node](https://www.npmjs.com/package/@connectrpc/connect-node), so that TrevRPC in Node.js can be compared with the gRPC and Connect that Node.js already has. Both run on Node.js's own `http2` and `tls`. It is an npm project of its own that does not depend on `trevrpc-js`, and it has no [REST](../README.md#rest).

`server --cert --key` serves `trevrpc.interop.v1.Echo` with the behavior in [`interop/README.md`](../../../interop/README.md#service) with both libraries, over HTTP/2 with TLS, each on a port of its own on `127.0.0.1`, prints `{"grpc":<port>,"connect":<port>}` once both accept, and exits when stdin reaches EOF. One process, and so one JavaScript thread, serves both, but `run.py` calls one at a time.

`bench --transport grpc|connect` follows the [baseline contract](../README.md#contract): the Go baseline's flags and JSON line, every worker an async function on the one JavaScript thread, as in TrevRPC's Node.js client, with one call in flight, all of them sharing one HTTP/2 connection. It measures with the very code of that client: [`measure.js`](measure.js) (the workers and the window), [`echo-operations.js`](echo-operations.js) (the scenarios and what they check), [`records.js`](records.js) (the payloads) and [`wire-meter.js`](wire-meter.js) are links to the files in `trevrpc-js`, none of which imports anything. Like that client, it logs the first operation that fails, not each worker's.

## Messages

- **grpc-js** has no messages of its own. It takes them from [`@grpc/proto-loader`](https://www.npmjs.com/package/@grpc/proto-loader), which loads `interop.proto` at runtime and encodes with protobuf.js, as gRPC's own [Node.js tutorial](https://grpc.io/docs/languages/node/basics/) does. The other way that gRPC documents, `grpc-tools`, generates code for `google-protobuf`, whose messages are classes with getters and setters, and ships a prebuilt `protoc`. protobuf-es generates no services for grpc-js, so using its messages here would measure an adapter of ours. The loader has its default options but for `defaults`, without which a field with its default value is missing from a message; a `uint64` is thus a `Long`.
- **connect-node** uses protobuf-es, the only messages it has, which TrevRPC's Node.js client and server use too.

## Defaults

The libraries keep their defaults, but for the TLS settings, the compression, and these:

- **grpc-js's accepted encodings.** grpc-js's client says that it accepts gzip and deflate, whatever it compresses with, and has no option for it. tonic's server then compresses every response. So the client replaces that header, in grpc-js's `CompressionFilter`, with the encoding of its mode: `identity`, or `gzip` alone, since grpcbox's server reads only the start of it. Against grpc-js's own server and grpc-go's it changes nothing but the header.
- **connect-node's socket.** connect-node lets `http2` open its connection. The client opens it itself, with the same options, as a TCP socket with TLS on top, which is how grpc-js opens its own, so that the socket counts what TCP carries.
- **connect-node's small messages.** connect-node leaves a message under 1 KiB uncompressed. With `--compression`, the client compresses every message, and so does the server for a request that asks for it (`compressMinBytes: 0`), as the other baselines do.
- **connect-node's server and stream resets.** Node.js's `http2` ends a connection, with `INTERNAL_ERROR`, once its client has reset 1000 streams, and then more than 33 a second. connect-rust's client resets every server stream: it stops reading at Connect's last message, before the HTTP/2 stream ends. One worker thus lost the connection within a second. The server allows a billion (`streamResetBurst` and `streamResetRate`), as the Erlang baseline raises cowboy's flood guards.
- **connect-node's accepted encodings.** Without `--compression`, the client accepts none. It otherwise accepts gzip and brotli, and connect servers then compress their responses.

The server-stream responses of grpc-js are read from the stream's `data` events, as its documentation reads them, and those of connect-node by iterating over the call. The requests of a client stream go to grpc-js with `write()`, waiting for `drain` when it says so, and to connect-node from an async generator.

## Compression

| Mode   | grpc-js                                                                          | connect-node                                                                             |
| ------ | -------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `gzip` | its own gzip, at zlib's default level (6), for requests; its server has no other | its `compressionGzip`, at zlib's default level (6), in both directions                   |
| `zstd` | none                                                                             | Node.js's zstd at level 1, as TrevRPC compresses, in a `Compression` like its gzip's own |

grpc-js's server decompresses gzipped requests but cannot compress a response, so `run.py` skips every compression mode against it: half a cell's messages would be uncompressed. Its client runs `gzip` against the other gRPC servers. connect-node's server also accepts brotli.

## First calls

Both clients run `first-call`, each operation on a new grpc-js channel, with a subchannel pool of its own, or a new connect-node transport, timed from making it to the response. Only connect-node runs `first-call-resumed`: grpc-js has no way to give a connection a TLS session, or to read the one it got.

A server on Node.js's `tls` gives two session tickets to a connection with a full handshake, and none to one that resumed. So connect-node's client resumes the last session that it was given, again if the server gave no newer one, and an operation fails when its connection did not resume. The other languages' clients wait for a new ticket after every call, and `run.py` skips `first-call-resumed` for them against these servers.

## Wire bytes

`wire_bytes_per_msg` counts the bytes of the client's TCP connection, TLS records and HTTP/2 framing included, by the counters of its socket (`bytesRead` and `bytesWritten`). Node.js announces each socket on the `net.client.socket` diagnostics channel, which gives the client grpc-js's without a change to the library. The client says on stderr when the workers used more than one connection.

## Development

`npm run build` generates `gen/`, which is not committed: protobuf-es's code for `interop.proto`, and a copy of that file for the proto loader.

```sh
cd bench/baseline/node
npm ci
npm run build
npm test
node cli.js bench --addr 127.0.0.1:PORT --ca ca.pem --transport grpc --scenario unary
```

The tests run every scenario, payload and compression mode of both clients against the servers in one process, compare the servers with what `interop/README.md` says, and run the executable. The package runs them, and the last ones again on what it installs. The check is `lint`: oxfmt and oxlint.
