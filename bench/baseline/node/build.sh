#!/usr/bin/env bash
# Generates gen/, which Git ignores: protobuf-es's messages of interop.proto for connect-node, and a
# copy of interop.proto, which @grpc/proto-loader loads at runtime for grpc-js. protoc comes from PATH,
# and protoc-gen-es from node_modules/.
set -euo pipefail

cd "$(dirname "$0")"
proto=../../../interop/proto

rm -rf gen
mkdir gen
cp "$proto/interop.proto" gen/
protoc --plugin=node_modules/.bin/protoc-gen-es --es_out=gen --es_opt=target=js \
	--proto_path="$proto" interop.proto
