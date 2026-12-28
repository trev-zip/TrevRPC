"""Channels: a connection to one server that generated clients make calls on."""

from __future__ import annotations

import asyncio
import math
import socket
import ssl
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self, TypedDict, Unpack, cast

from protobuf import Message

from . import _native
from ._call import (
    BidiStreamingCall,
    CallOptions,
    ClientStreamingCall,
    ResponseStream,
    _StreamingCall,
    call_settings,
    connected_by,
    decode,
    frame_limit,
    native_error,
    retrieve,
    serialize,
    wait,
)
from ._compression import DEFAULT_STREAM_COMPRESSION_MEMORY, Compression, redacted
from ._connection_stats import ConnectionStats
from ._loop import reactor
from ._metadata import Metadata, MetadataInput, normalize_metadata
from ._method import Method, MethodCompression, MethodKind
from ._native import Session
from ._status import Code, TrevRpcError
from ._validator import MessageValidator, Validator

ALPN = "trevrpc/1"
"""The ALPN protocol of TrevRPC over native QUIC."""

QMUX_ALPN = "qmux-02.trevrpc-1"
"""The ALPN protocol of TrevRPC over QMux over TLS."""

DEFAULT_MAX_FRAME_SIZE = 4 * 1024 * 1024
"""The default size limit of a frame's payload."""

type Transport = Literal["quic", "qmux"]
"""The transport a channel's connection uses: native QUIC, or QMux over TLS."""

type TransportPolicy = Literal["auto", "quic", "tcp"]
"""Which transports a channel uses: QUIC with a QMux over TLS fallback, or either alone."""

type CongestionControl = Literal["cubic", "bbr3"]
"""The congestion controller of a channel's QUIC connections: Cubic, or BBRv3, which is
experimental. See "Congestion Control" in the wiki."""

DEFAULT_CONNECT_TIMEOUT = 10.0
DEFAULT_IDLE_TIMEOUT = 30.0
DEFAULT_FALLBACK_DELAY = 0.3
DEFAULT_REPROBE_INTERVAL = 300.0


class ChannelOptions(TypedDict, total=False):
    """How a channel connects, passed to `Channel` and `connect` as keyword arguments."""

    server_name: str
    """The name to verify the server's certificate against; the host by default."""
    ca: str
    """A PEM file of the certificates to trust instead of the system's; one that cannot be read
    raises its `OSError` at the first call."""
    cadata: bytes
    """PEM or DER certificates to trust instead of the system's."""
    verify: bool
    """Whether to verify the server's certificate at all; `True` by default."""
    max_frame_size: int
    """Largest frame accepted or sent, in bytes; 4 MiB by default."""
    connect_timeout: float
    """How long a connection attempt may take, in seconds; 10 by default."""
    idle_timeout: float
    """How long the server may stay silent before the client gives the connection up, in seconds,
    unless the server closes it sooner; 30 by default. The client sends keep-alives at a third of
    it, and at least every 10 seconds, so a connection to a server that is there stays open. 0
    leaves it to the server."""
    tcp_user_timeout: float
    """How long data sent on the QMux over TLS connection may stay unacknowledged before the kernel
    drops it, in seconds (`TCP_USER_TIMEOUT` on Linux; elsewhere it is not set), so that a server
    that vanishes is noticed: QMux restarts its idle timeout on every record sent. `idle_timeout`
    by default; 0 leaves it to the kernel."""
    transport: TransportPolicy
    """`auto` (the default) connects over QUIC and falls back to QMux over TLS on the server's
    TCP listener when QUIC does not connect within `fallback_delay`; `quic` and `tcp` use one
    transport only."""
    congestion_control: CongestionControl
    """The congestion controller of the channel's QUIC connections, which decides how fast the
    client sends: `cubic` (the default) or `bbr3`, which is experimental. The server picks its own
    for what it sends, and QMux over TLS uses the kernel's."""
    tcp_address: str
    """The `host:port` of the server's TCP listener; the channel's address by default. Another one
    is resolved once, when the channel first connects."""
    fallback_delay: float
    """How long QUIC may take to connect, in seconds, before QMux over TLS races it; 0.3 by
    default. A QUIC attempt that fails starts the race at once."""
    reprobe_interval: float
    """How long reconnects keep using QMux over TLS after it won a race, in seconds, before QUIC
    is tried again; 300 by default."""
    compression: Compression
    """Dictionaries to compress messages with, and the zstd level (1 by default; 0 means 1).
    Compression without a dictionary and stream compression, on the methods whose schema allows
    them, need no settings."""
    connection_metadata: MetadataInput
    """Request metadata for every call of the channel, such as a bearer token. Each connection
    carries it until the server confirms it stored it, and calls refer to it after that. A call's
    own metadata wins for a key both have. `Channel.set_connection_metadata()` replaces it."""
    stream_compression_memory: int
    """The memory, in bytes, that stream compression may hold for the channel's calls: about 350
    KiB for a direction it decodes and 585 KiB for one it compresses, and the requests an
    optimistic call keeps until the server answers, up to 1 MiB per call; field compression holds
    about 246 KiB for a direction it decodes and, for one it encodes, what its state holds, in
    steps of 32 KiB. Calls beyond it compress per message. 96 MiB by default; 0, or a negative
    value, turns stream compression and field compression off."""
    field_compression: bool
    """Whether calls may also encode the messages of a stream-compressed direction field by field
    against its earlier messages, which needs no zstd and shares the stream compression memory;
    `True` by default."""
    early_data: bool
    """Whether a QUIC connection that resumes a session sends calls as 0-RTT early data, a round
    trip before its handshake completes, when the server accepts it; `False` by default. Anyone on
    the path can replay early data, so only the calls of methods with the `early_data` method
    option go early, and only unary and server-streaming ones without datagram messages, message
    streams or priority updates; the others wait for the handshake. A resumed connection counts
    as ready once it can send early, so it skips the race with QMux over TLS; when its handshake
    does not complete, it fails with its calls, and the next connection starts afresh, without the
    session, racing QMux. When the server rejects early data, the calls go again as soon as the
    handshake completes: the server never saw them. Early data is not
    forward secret, and
    that includes the connection metadata. QMux over TLS never sends early data."""
    session: Session | None
    """A TLS session for the channel's first QUIC connection to resume, from another channel's
    `Channel.session`; `None` by default. It saves a round trip of the handshake,
    and with `early_data` the calls that may go early go as 0-RTT; it does not need `early_data`.
    A session names the server name it was issued for, and a channel for another server name
    rejects it with `INVALID_ARGUMENT`. It resumes only on a channel that verifies the server as
    the one it comes from does, with the same `ca`, `cadata` and `verify`; another one makes a full
    handshake. Give it to one channel only, as a server may accept each session once. One
    connection uses it, whether it resumes or not; the sessions the server sends on that
    connection are what the next one resumes. QMux over TLS does not resume sessions."""
    validator: Validator
    """Checks every request message before it is sent, such as
    `trevrpc.protovalidate.RequestValidator()` for `buf.validate` rules. A request it rejects is not
    sent: a unary or server-streaming call fails, and `send()` of a client-streaming or
    bidirectional call raises while the call goes on. None by default."""


def parse_address(address: str) -> tuple[str, int]:
    """Splits `host:port` or `[ipv6]:port`."""
    host, sep, port = address.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise TrevRpcError(Code.INVALID_ARGUMENT, f"address {address!r} is not host:port")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    elif ":" in host:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"address {address!r}: put an IPv6 host in brackets"
        )
    return host, int(port)


class Channel:
    """A connection to one server, opened when first needed, and again by itself after it fails:
    native QUIC, with QMux over TLS as the fallback for networks that block UDP. A busy channel
    spreads its calls over a few QUIC connections. A call never moves between connections: one that
    was running when its connection failed fails too. A call made while the channel reconnects has
    it dial at once, and fails if that dial does.

    It belongs to the event loop of its first call.

    Generated clients take a channel; its `unary`, `server_stream`, `client_stream` and
    `bidi_stream` methods are what they call. Use it as an `async with` block, or call `close()`.
    """

    def __init__(self, address: str, /, **options: Unpack[ChannelOptions]) -> None:
        """Creates a channel to `address`, the server's `host:port`; it connects at the first
        call. See `ChannelOptions` for the options."""
        self._host, self._port = parse_address(address)
        self._server_name = options.get("server_name") or self._host
        self._options = options
        if options.get("transport", "auto") not in ("auto", "quic", "tcp"):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT,
                f"transport {options.get('transport')!r} is not auto, quic or tcp",
            )
        if options.get("congestion_control", "cubic") not in ("cubic", "bbr3"):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT,
                f"congestion_control {options.get('congestion_control')!r} is not cubic or bbr3",
            )
        for name in ("connect_timeout", "idle_timeout", "tcp_user_timeout", "fallback_delay",
                     "reprobe_interval"):  # fmt: skip
            seconds = options.get(name)
            if seconds is not None and not (
                isinstance(seconds, int | float) and math.isfinite(seconds) and seconds >= 0
            ):
                raise TrevRpcError(
                    Code.INVALID_ARGUMENT, f"{name} {seconds!r} is not a number of seconds"
                )
        session = options.get("session")
        if session is not None and not isinstance(session, Session):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, f"session {session!r} is not a session from Channel.session"
            )
        if session is not None and session.server_name != self._server_name:
            # TLS 1.3 resumes only with the same server name.
            raise TrevRpcError(
                Code.INVALID_ARGUMENT,
                f"session is for server name {session.server_name!r}, not {self._server_name!r}",
            )
        self._session: Session | None = session
        """The `session` option, or what a closed channel would resume."""
        tcp_address = options.get("tcp_address")
        self._tcp = parse_address(tcp_address) if tcp_address else None
        self.max_frame_size = options.get("max_frame_size", DEFAULT_MAX_FRAME_SIZE)
        self.compression = options.get("compression") or Compression()
        validator = options.get("validator")
        self.validator = MessageValidator(validator) if validator is not None else None
        self._metadata = normalize_metadata(options.get("connection_metadata"))
        self._methods: dict[int, tuple[Method[Any, Any], _native.Method]] = {}
        self._client: _native.Client | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        """The event loop the client completes futures on."""
        self._connecting: asyncio.Task[_native.Client] | None = None
        self._closed = False
        self._ready = asyncio.Event()
        """Set once the channel connected or closed, for `wait_for_session`. An event binds to the
        loop of its first wait, not of its creation, so a channel made outside a running loop has
        one too."""

    @property
    def transport(self) -> Transport | None:
        """The transport of the current connection, or `None` while there is none."""
        client = self._client
        return cast("Transport | None", client.transport()) if client is not None else None

    @property
    def session(self) -> Session | None:
        """The TLS session the channel's next QUIC connection would resume: the newest
        session its QUIC connections received, or the `session` option before the first connection
        uses it. `None` before one arrives, and after a new connection used it. The server
        sends sessions after the handshake, so one may arrive a little after the first call's
        response: `wait_for_session()` waits for it. Reading it does not use it up: pass it to a
        new channel's `session` option to resume the session there."""
        client = self._client
        return client.session() if client is not None else self._session

    async def wait_for_session(self) -> Session:
        """Returns the TLS session the channel's next QUIC connection would resume, what `session`
        returns, as soon as there is one: at once if there is one already. Like reading `session`,
        it does not use the session up. It does not connect, and waits for one from a
        connection that a call or `connect()` makes, which a server may never send: bound it with
        `asyncio.timeout`. A closed channel gets no more sessions, so it raises a `CANCELLED`
        `TrevRpcError`, as calls do, when the channel is closed or closes while it waits; a
        session the closed channel kept is still returned."""
        while (session := self.session) is None:
            if self._closed:
                raise _closed_error()
            client = self._client
            if client is None:
                # Nothing connected yet: a session comes only after that.
                await self._ready.wait()
                continue
            await wait(client.wait_session, client.forget_session)
        return session

    def connection_stats(self) -> ConnectionStats | None:
        """A snapshot of the stats of the current connection, read now: its round-trip time,
        congestion window and loss, as the client sees them (see `ConnectionStats`), or `None`
        while there is none. It reads a few counters, or makes one getsockopt call over QMux, so it
        is cheap enough to call for every message."""
        client = self._client
        transport = self.transport
        stats = client.stats() if client is not None else None
        return ConnectionStats(transport, *stats) if transport and stats else None

    def wire_bytes(self) -> int:
        """The UDP payload bytes the open QUIC connections sent and received, for the bench client;
        not part of the API."""
        client = self._client
        return sum(client.wire()[:2]) if client is not None else 0

    def datagrams_received(self) -> int:
        """The DATAGRAM frames the open QUIC connections received, for the interop client; not part
        of the API."""
        client = self._client
        return client.wire()[2] if client is not None else 0

    def set_connection_metadata(self, metadata: MetadataInput | None) -> None:
        """Replaces the channel's connection metadata, for example when a token is refreshed;
        empty metadata removes it. Calls that start afterwards carry the new set, which each
        connection offers until its server confirms it, and calls in flight keep theirs. Raises an
        `INVALID_ARGUMENT` `TrevRpcError` for metadata that breaks the limits of request
        metadata."""
        self._metadata = normalize_metadata(metadata)
        if self._client is not None:
            self._client.set_connection_metadata(self._metadata)

    async def connect(self) -> None:
        """Connects now instead of at the first call; raises an `UNAVAILABLE` `TrevRpcError` if
        the server cannot be reached."""
        await self.connected()

    async def close(self) -> None:
        """Closes the connection; calls still running, or waiting for it to open, fail with
        `CANCELLED`."""
        self._closed = True
        self._ready.set()
        if self._connecting is not None:
            self._connecting.cancel()
        client, self._client = self._client, None
        if client is not None:
            self._session = client.session()
            closed = asyncio.get_running_loop().create_future()
            client.close(closed)
            await closed

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    def client_on(self, loop: asyncio.AbstractEventLoop) -> _native.Client | None:
        """The channel in the runtime, once it connected, for a call on `loop`. It reconnects by
        itself."""
        if self._loop is not loop and self._loop is not None:
            raise RuntimeError("a trevrpc.Channel belongs to the event loop of its first call")
        return self._client

    async def connected(self) -> _native.Client:
        """The client, connected first if it is not yet."""
        if self._closed:
            raise _closed_error()
        loop = asyncio.get_running_loop()
        client = self.client_on(loop)
        if client is not None:
            return client
        connecting = self._connecting
        if connecting is None:
            self._loop = loop
            connecting = loop.create_task(self._connect())
            connecting.add_done_callback(retrieve)
            self._connecting = connecting
        try:
            return await asyncio.shield(connecting)
        except asyncio.CancelledError:
            if connecting.cancelled():
                raise _closed_error() from None
            raise

    async def _connect(self) -> _native.Client:
        try:
            loop = asyncio.get_running_loop()
            options = self._options
            client = _native.Client(reactor(loop), self._session)
            done = loop.create_future()
            tcp_address = None
            if self._tcp is not None and self._tcp != (self._host, self._port):
                tcp_address = await _resolve(loop, *self._tcp)
            host = f"[{self._host}]" if ":" in self._host else self._host
            idle = options.get("idle_timeout", DEFAULT_IDLE_TIMEOUT)
            verify = options.get("verify", True)
            metadata = self._metadata
            cancel = client.connect(
                done,
                f"{host}:{self._port}",
                self._server_name,
                _roots(options.get("ca"), options.get("cadata")) if verify else None,
                verify,
                options.get("transport", "auto"),
                tcp_address,
                options.get("connect_timeout", DEFAULT_CONNECT_TIMEOUT),
                options.get("fallback_delay", DEFAULT_FALLBACK_DELAY),
                options.get("reprobe_interval", DEFAULT_REPROBE_INTERVAL),
                idle,
                options.get("tcp_user_timeout", idle),
                self.max_frame_size,
                self.compression.native,
                max(options.get("stream_compression_memory", DEFAULT_STREAM_COMPRESSION_MEMORY), 0),
                options.get("field_compression", True),
                metadata,
                options.get("early_data", False),
                options.get("congestion_control", "cubic"),
            )
            try:
                failure = await done
            except asyncio.CancelledError:
                cancel.cancel()
                raise
            if failure is not None:
                raise native_error(failure)
            if self._metadata is not metadata:
                # Replaced while this connected.
                client.set_connection_metadata(self._metadata)
            self._client = client
            self._session = None
            self._ready.set()
            return client
        finally:
            self._connecting = None

    def native_method(self, method: Method[Any, Any]) -> _native.Method:
        """The runtime's descriptor of `method`, made at its first call."""
        known = self._methods.get(id(method))
        if known is None:
            # The method stays referenced, so that its ID stays its own.
            known = self._methods[id(method)] = (method, _native_method(method))
        return known[1]

    async def unary[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], request: Req, /, **options: Unpack[CallOptions]
    ) -> Resp:
        """Sends one request and returns the response."""
        _check_kind(method, MethodKind.UNARY)
        loop = asyncio.get_running_loop()
        settings = call_settings(loop, method, options)
        limit = frame_limit(self, options) if options else self.max_frame_size
        payload = serialize(request, limit, self.validator)
        client = self.client_on(loop)
        if client is None:
            client = await connected_by(self, settings.deadline)
        future = loop.create_future()
        call = client.unary(
            future,
            self.native_method(method),
            payload,
            settings.timeout(loop),
            settings.metadata,
            settings.priority,
            limit,
        )
        try:
            result = await future
        except asyncio.CancelledError:
            call.cancel()
            raise
        if type(result) is bytes:
            headers: Metadata = {}
            trailers: Metadata = {}
        elif len(result) == 3:
            result, headers, trailers = result
        else:
            raise native_error(result)
        if options:
            if (on_headers := options.get("on_response_headers")) is not None:
                on_headers(headers)
            if (on_metadata := options.get("on_response_metadata")) is not None:
                on_metadata(trailers)
        return decode(method.response, result)

    def server_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], request: Req, /, **options: Unpack[CallOptions]
    ) -> ResponseStream[Resp]:
        """Sends one request and returns the stream of responses."""
        _check_kind(method, MethodKind.SERVER_STREAMING)
        return ResponseStream(_StreamingCall(self, method, options, request))

    def client_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], /, **options: Unpack[CallOptions]
    ) -> ClientStreamingCall[Req, Resp]:
        """Starts a call that sends a stream of requests and receives one response."""
        _check_kind(method, MethodKind.CLIENT_STREAMING)
        return ClientStreamingCall(_StreamingCall(self, method, options, None))

    def bidi_stream[Req: Message, Resp: Message](
        self, method: Method[Req, Resp], /, **options: Unpack[CallOptions]
    ) -> BidiStreamingCall[Req, Resp]:
        """Starts a call that sends and receives streams of messages."""
        _check_kind(method, MethodKind.BIDI_STREAMING)
        return BidiStreamingCall(_StreamingCall(self, method, options, None))


def _closed_error() -> TrevRpcError:
    return TrevRpcError(Code.CANCELLED, "channel closed")


async def _resolve(loop: asyncio.AbstractEventLoop, host: str, port: int) -> str:
    """The first address of the server's TCP listener."""
    try:
        found = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError as error:
        raise TrevRpcError(Code.UNAVAILABLE, f"cannot resolve {host}: {error}") from error
    address = str(found[0][4][0])
    return f"[{address}]:{port}" if ":" in address else f"{address}:{port}"


def _native_method(method: Method[Any, Any]) -> _native.Method:
    request, response = method.request.desc(), method.response.desc()
    compress = method.compression >= MethodCompression.MESSAGE
    directions = (compress and not redacted(request), compress and not redacted(response))
    streams = method.compression == MethodCompression.STREAM
    return _native.Method(
        method.path,
        method.kind,
        request.type_name,
        response.type_name,
        method.request_delivery,
        method.response_delivery,
        directions,
        (streams and directions[0], streams and directions[1]),
        method.early_data,
    )


def _roots(ca: str | None, cadata: bytes | None) -> list[bytes] | None:
    """The certificates to trust instead of the system's, as DER, if any are given."""
    if ca is None and cadata is None:
        return None
    return [
        *(_certificates(Path(ca).read_bytes()) if ca is not None else ()),
        *(_certificates(cadata) if cadata is not None else ()),
    ]


def _certificates(data: bytes) -> list[bytes]:
    """The certificates of `data`, PEM or DER, each as DER."""
    if b"-----BEGIN" not in data:
        return _der_certificates(data)
    begin, end = b"-----BEGIN CERTIFICATE-----", b"-----END CERTIFICATE-----"
    blocks = [part.split(end)[0] for part in data.split(begin)[1:]]
    return [
        ssl.PEM_cert_to_DER_cert((begin + block + end + b"\n").decode("ascii")) for block in blocks
    ]


def _der_certificates(data: bytes) -> list[bytes]:
    """Splits DER certificates that follow each other, by the length that each starts with. What is
    none stays whole, for the runtime to refuse."""
    certificates: list[bytes] = []
    while data:
        length, size = data[1] if len(data) > 1 else 0, 2
        if length >= 0x80:
            size += length & 0x7F
            length = int.from_bytes(data[2:size])
        end = size + length if data[0] == 0x30 else len(data)
        certificates.append(data[:end])
        data = data[end:]
    return certificates


def _check_kind(method: Method[Any, Any], kind: MethodKind) -> None:
    if method.kind != kind:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"{method.path} is {method.kind.name}, not {kind.name}"
        )


async def connect(address: str, /, **options: Unpack[ChannelOptions]) -> Channel:
    """Creates a channel to `address` and connects it; see `ChannelOptions` for the options."""
    channel = Channel(address, **options)
    try:
        await channel.connect()
    except BaseException:
        await channel.close()
        raise
    return channel
