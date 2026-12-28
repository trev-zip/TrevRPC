"""trevrpc-bench-baseline-python: the grpcio, connect-py and httpx baselines of TrevRPC's load
benchmarks.

`bench --transport grpc|connect|rest|rest-h1` is a load client with the flags and JSON line of the
Go baseline's (see README.md), over grpcio's asyncio API, connect-py's async client, or httpx's
async client on the JSON API, each with its library's defaults. It has no server: like TrevRPC's
Python client, it runs against the Go baseline's.
"""

from __future__ import annotations

import asyncio
import gzip
import ipaddress
import json
import socket
import ssl
import sys
from collections.abc import AsyncGenerator, AsyncIterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import grpc
import httpx
from connectrpc.compression import Compression
from connectrpc.compression.gzip import GzipCompression
from connectrpc.compression.zstd import ZstdCompression
from gen import interop_pb2, interop_pb2_grpc
from gen.interop_connect import EchoClient
from gen.interop_pb import EchoRequest, EchoResponse, LogRecord
from pyqwest import Client, HTTPTransport

from bench import (
    CONNECT_TIMEOUT,
    PAD_KEY,
    PROGRAM,
    ZSTD_LEVEL,
    BenchError,
    BidiCall,
    Config,
    Message,
    Response,
    ResponseStream,
    Transport,
    parse_args,
    run_bench,
)

USAGE = f"usage: {PROGRAM} bench [flags]"
# grpcio's compression of each --compression mode; the channel compresses every request with it,
# and the Go server answers with the request's.
GRPC_COMPRESSIONS = {"none": grpc.Compression.NoCompression, "gzip": grpc.Compression.Gzip}
# The algorithms the channel advertises in grpc-accept-encoding in each mode, as grpcio's bitset of
# identity (1), deflate (2) and gzip (4): only the mode's. By default it advertises deflate and
# gzip, and servers such as tonic then gzip their responses to an uncompressed call.
GRPC_ACCEPTED = {"none": 1, "gzip": 1 | 4}


type GrpcBidiCall = grpc.aio.StreamStreamCall[interop_pb2.EchoRequest, interop_pb2.EchoResponse]
type GrpcServerStreamCall = grpc.aio.UnaryStreamCall[
    interop_pb2.EchoRequest, interop_pb2.EchoResponse
]


class GrpcServerStream:
    """A ServerStream call's responses, which aclose cancels: grpcio ends a call once its last
    response is read, or once it is cancelled."""

    def __init__(self, call: GrpcServerStreamCall) -> None:
        self.call: GrpcServerStreamCall = call

    def __aiter__(self) -> AsyncIterator[Response]:
        return cast(AsyncIterator[Response], aiter(self.call))

    async def aclose(self) -> None:
        _ = self.call.cancel()


class GrpcBidi:
    def __init__(self, call: GrpcBidiCall) -> None:
        self.call: GrpcBidiCall = call

    async def receive(self) -> Response | None:
        response = await self.call.read()
        if response is grpc.aio.EOF:
            return None
        return cast(Response, response)

    async def cancel(self) -> None:
        _ = self.call.cancel()


class GrpcTransport:
    """grpcio's asyncio channel, which multiplexes every call over one HTTP/2 connection."""

    def __init__(self, channel: grpc.aio.Channel, metadata: tuple[tuple[str, str], ...] | None):
        self.channel: grpc.aio.Channel = channel
        self.stub: interop_pb2_grpc.EchoStub = interop_pb2_grpc.EchoStub(channel)
        self.metadata: tuple[tuple[str, str], ...] | None = metadata

    def request(self, message: Message, count: int = 0) -> object:
        return interop_pb2.EchoRequest(
            message=message.text,
            count=count,
            records=message.records_as(interop_pb2.LogRecord),
        )

    def encoded_size(self, request: object) -> int:
        return cast(interop_pb2.EchoRequest, request).ByteSize()

    async def unary(self, request: object) -> Response:
        return cast(Response, await self.stub.Unary(request, metadata=self.metadata))

    def server_stream(self, request: object) -> ResponseStream:
        return GrpcServerStream(self.stub.ServerStream(request, metadata=self.metadata))

    async def client_stream(self, requests: AsyncIterator[object]) -> Response:
        return cast(Response, await self.stub.ClientStream(requests, metadata=self.metadata))

    def bidi(self, requests: AsyncIterator[object]) -> GrpcBidi:
        return GrpcBidi(self.stub.Bidi(requests, metadata=self.metadata))

    async def close(self) -> None:
        await self.channel.close()


async def dial_grpc(config: Config, ca: bytes) -> GrpcTransport:
    """Connects grpcio's channel, with its defaults but the TLS server name and the encodings it
    accepts, and waits until its connection is established. Like the Go baseline, it says it could
    not connect when the connection fails, which run.py runs a cell again on."""
    channel = grpc.aio.secure_channel(
        config.addr,
        grpc.ssl_channel_credentials(root_certificates=ca),
        options=[
            ("grpc.ssl_target_name_override", config.server_name),
            ("grpc.compression_enabled_algorithms_bitset", GRPC_ACCEPTED[config.compression]),
        ],
        compression=GRPC_COMPRESSIONS[config.compression],
    )
    ready = grpc.ChannelConnectivity.READY
    failed = (grpc.ChannelConnectivity.TRANSIENT_FAILURE, grpc.ChannelConnectivity.SHUTDOWN)
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            while (state := channel.get_state(try_to_connect=True)) != ready:
                if state in failed:
                    raise BenchError(f"could not connect to {config.addr}: {state.name}")
                await channel.wait_for_state_change(state)
    except BaseException as exc:
        await channel.close()
        if isinstance(exc, TimeoutError):
            raise BenchError(f"could not connect to {config.addr}: timed out") from exc
        raise
    pad = (((PAD_KEY, "x" * config.metadata_size),)) if config.metadata_size else None
    return GrpcTransport(channel, pad)


class ConnectBidi:
    def __init__(self, responses: AsyncIterator[EchoResponse]) -> None:
        self.responses: AsyncIterator[EchoResponse] = responses

    async def receive(self) -> Response | None:
        try:
            return await anext(self.responses)
        except StopAsyncIteration:
            return None

    async def cancel(self) -> None:
        if isinstance(self.responses, AsyncGenerator):
            await self.responses.aclose()


class ConnectServerStream:
    """A ServerStream call's responses, which aclose closes, ending the call."""

    def __init__(self, responses: AsyncIterator[EchoResponse]) -> None:
        self.responses: AsyncIterator[EchoResponse] = responses

    def __aiter__(self) -> AsyncIterator[Response]:
        return self.responses

    async def aclose(self) -> None:
        if isinstance(self.responses, AsyncGenerator):
            await self.responses.aclose()


class ConnectTransport:
    """connect-py's async client on the Connect protocol, over pyqwest's HTTP client, which
    negotiates HTTP/2 with ALPN and multiplexes every call over one connection."""

    def __init__(
        self, client: EchoClient, http: HTTPTransport, headers: dict[str, str] | None
    ) -> None:
        self.client: EchoClient = client
        self.http: HTTPTransport = http
        self.headers: dict[str, str] | None = headers

    def request(self, message: Message, count: int = 0) -> object:
        return EchoRequest(
            message=message.text,
            count=count,
            records=message.records_as(LogRecord),
        )

    def encoded_size(self, request: object) -> int:
        return len(cast(EchoRequest, request).to_binary())

    async def unary(self, request: object) -> Response:
        return await self.client.unary(cast(EchoRequest, request), headers=self.headers)

    def server_stream(self, request: object) -> ResponseStream:
        return ConnectServerStream(
            self.client.server_stream(cast(EchoRequest, request), headers=self.headers)
        )

    async def client_stream(self, requests: AsyncIterator[object]) -> Response:
        stream = cast(AsyncIterator[EchoRequest], requests)
        return await self.client.client_stream(stream, headers=self.headers)

    def bidi(self, requests: AsyncIterator[object]) -> ConnectBidi:
        stream = cast(AsyncIterator[EchoRequest], requests)
        return ConnectBidi(self.client.bidi(stream, headers=self.headers))

    async def close(self) -> None:
        await self.client.close()
        await self.http.aclose()


def connect_compression(mode: str) -> Compression | None:
    match mode:
        case "gzip":
            return GzipCompression()
        case "zstd":
            return ZstdCompression(level=ZSTD_LEVEL)
        case _:
            return None


async def dial_connect(config: Config, ca: bytes) -> ConnectTransport:
    """Connects connect-py's client, with its defaults but the CA, the TLS server name and the
    compression, and makes one call, which establishes the connection the workers share.
    Without --compression it compresses nothing: connect-py otherwise gzips every request and
    accepts gzipped responses, which the Go server would then send."""
    host, _, port = config.addr.rpartition(":")
    host = host.strip("[]")
    overrides: dict[str, list[str]] = {}
    if host != config.server_name:
        try:
            _ = ipaddress.ip_address(host)
            overrides[config.server_name] = [host]
        except ValueError:
            infos = socket.getaddrinfo(host, int(port), type=socket.SOCK_STREAM)
            overrides[config.server_name] = [str(info[4][0]) for info in infos]
    http = HTTPTransport(
        tls_ca_cert=ca, dns_overrides=overrides or None, connect_timeout=CONNECT_TIMEOUT
    )
    compression = connect_compression(config.compression)
    client = EchoClient(
        f"https://{config.server_name}:{port}",
        http_client=Client(http),
        accept_compression=() if compression is None else (compression,),
        send_compression=compression,
    )
    headers: dict[str, str] | None = None
    if config.metadata_size:
        headers = {PAD_KEY: "x" * config.metadata_size}
    transport = ConnectTransport(client, http, headers)
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            _ = await client.unary(EchoRequest())
    except Exception as exc:
        await transport.close()
        raise BenchError(f"could not connect to {config.addr}: {exc!r}") from exc
    return transport


# The routes of the JSON API, as the Go baseline's server serves them.
JSON_UNARY_PATH = "/json/unary"
JSON_SERVER_STREAM_PATH = "/json/server-stream"
# The level the REST client gzips request bodies at: zlib's default, as Go's gzip writer and the
# other REST clients use, rather than gzip.compress's 9.
GZIP_LEVEL = 6
# The HTTP version every response of each REST transport must come over, as httpx names it.
REST_HTTP_VERSIONS = {"rest": "HTTP/2", "rest-h1": "HTTP/1.1"}


class JSONResponse:
    """An EchoResponse as the JSON API spells it: message, index and records, the records left as
    the decoded objects, which only their number is checked of."""

    __slots__: tuple[str, ...] = ("index", "message", "records")

    def __init__(self, fields: dict[str, object]) -> None:
        self.message: str = cast(str, fields.get("message", ""))
        self.index: int = cast(int, fields.get("index", 0))
        self.records: list[object] = cast(list[object], fields.get("records") or [])


@dataclass(frozen=True, slots=True)
class RestRequest:
    """A request of the JSON API: `fields`, the JSON object it sends, and the message and count it
    was made of, which payload_bytes measures in Protobuf."""

    fields: dict[str, object]
    message: Message
    count: int


class RestTransport:
    """httpx's async client on the JSON API, with encoding/json's counterpart, the json module, in
    each direction: rest over one HTTP/2 connection, rest-h1 over a keep-alive pool of up to a
    connection per worker. Requests are JSON objects of the message, the count and the records,
    and in gzip mode their bodies are gzipped, with Content-Encoding, as a REST client gzips
    them; httpx then asks for and decodes gzip responses, and otherwise asks for none."""

    def __init__(self, client: httpx.AsyncClient, config: Config) -> None:
        self.client: httpx.AsyncClient = client
        self.gzip: bool = config.compression == "gzip"
        self.http_version: str = REST_HTTP_VERSIONS[config.transport]
        base = f"https://{config.addr}"
        self.unary_url: str = base + JSON_UNARY_PATH
        self.server_stream_url: str = base + JSON_SERVER_STREAM_PATH
        self.headers: dict[str, str] = {
            "content-type": "application/json",
            "accept-encoding": "gzip" if self.gzip else "identity",
        }
        if self.gzip:
            self.headers["content-encoding"] = "gzip"
        if config.metadata_size:
            self.headers[PAD_KEY] = "x" * config.metadata_size
        # httpx connects to --addr, and sends --server-name as the TLS server name and checks the
        # server's certificate against it, as the Go baseline's ServerName does.
        self.extensions: dict[str, object] = {"sni_hostname": config.server_name}

    def request(self, message: Message, count: int = 0) -> object:
        fields: dict[str, object] = {"message": message.text}
        if count:
            fields["count"] = count
        if message.records:
            fields["records"] = message.records_as(dict[str, object])
        return RestRequest(fields, message, count)

    def encoded_size(self, request: object) -> int:
        """The Protobuf size of the request, as every other cell's payload_bytes is."""
        rest = cast(RestRequest, request)
        return interop_pb2.EchoRequest(
            message=rest.message.text,
            count=rest.count,
            records=rest.message.records_as(interop_pb2.LogRecord),
        ).ByteSize()

    def body(self, request: object) -> bytes:
        fields = cast(RestRequest, request).fields
        content = json.dumps(fields, separators=(",", ":")).encode()
        return gzip.compress(content, compresslevel=GZIP_LEVEL) if self.gzip else content

    def check(self, response: httpx.Response) -> None:
        """Raises BenchError unless `response` is a 200 over the transport's HTTP version, so
        that a cell never measures another version than its transport says."""
        if response.http_version != self.http_version:
            raise BenchError(f"response over {response.http_version}, want {self.http_version}")
        if response.status_code != httpx.codes.OK:
            raise BenchError(f"response status {response.status_code}")

    async def unary(self, request: object) -> Response:
        response = await self.client.post(
            self.unary_url, content=self.body(request), headers=self.headers,
            extensions=self.extensions,
        )  # fmt: skip
        self.check(response)
        return JSONResponse(json.loads(response.content))

    async def server_stream(self, request: object) -> AsyncGenerator[Response]:
        """The responses, one JSON object a line, as each arrives. Closing the generator closes
        the response, which over rest-h1 closes a connection that is not read to its end."""
        async with self.client.stream(
            "POST", self.server_stream_url, content=self.body(request), headers=self.headers,
            extensions=self.extensions,
        ) as response:  # fmt: skip
            self.check(response)
            async for line in response.aiter_lines():
                if line:
                    yield JSONResponse(json.loads(line))

    async def client_stream(self, requests: AsyncIterator[object]) -> Response:
        raise BenchError("REST has no request streams")

    def bidi(self, requests: AsyncIterator[object]) -> BidiCall:
        raise BenchError("REST has no request streams")

    async def close(self) -> None:
        await self.client.aclose()


async def dial_rest(config: Config, ca: bytes) -> RestTransport:
    """Connects httpx's client, with its defaults but the TLS settings, the protocol, the pool and
    the timeouts, and makes as many calls at once as it has connections, which establishes the one
    the workers share, or for rest-h1 the whole pool. A connection of the pool that opened later
    could do so in the measured window, whose wire bytes would then be unknown (see WireSampler):

    - rest speaks HTTP/2 only, over at most one connection, as the Go baseline's rest does;
    - rest-h1 speaks HTTP/1.1 only, with a pool of at most --concurrency connections, all of
      which it keeps between calls;
    - connecting may take CONNECT_TIMEOUT, and a call any time, as in the other transports,
      rather than httpx's 5 seconds;
    - it ignores the proxy settings of the environment."""
    h1 = config.transport == "rest-h1"
    connections = config.concurrency if h1 else 1
    client = httpx.AsyncClient(
        verify=ssl.create_default_context(cadata=ca.decode()),
        http1=h1,
        http2=not h1,
        limits=httpx.Limits(max_connections=connections, max_keepalive_connections=connections),
        timeout=httpx.Timeout(None, connect=CONNECT_TIMEOUT),
        trust_env=False,
    )
    transport = RestTransport(client, config)
    try:
        async with asyncio.timeout(CONNECT_TIMEOUT):
            # Each starts before any has an answer, so none finds a connection it could reuse.
            _ = await asyncio.gather(
                *(transport.unary(transport.request(Message())) for _ in range(connections))
            )
    except Exception as exc:
        await transport.close()
        raise BenchError(f"could not connect to {config.addr}: {exc!r}") from exc
    return transport


async def dial(config: Config) -> Transport:
    ca = Path(config.ca).read_bytes()
    match config.transport:
        case "connect":
            return await dial_connect(config, ca)
        case "rest" | "rest-h1":
            return await dial_rest(config, ca)
        case _:
            return await dial_grpc(config, ca)


def main(argv: Sequence[str]) -> int:
    if not argv or argv[0] != "bench":
        print(USAGE, file=sys.stderr)
        return 1
    config = parse_args(argv[1:])
    try:
        line = asyncio.run(run_bench(config, dial))
    except (BenchError, OSError) as exc:
        print(f"{PROGRAM}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(line, separators=(",", ":")), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
