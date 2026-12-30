"""The extension module of trevrpc-rust/crates/trevrpc-pyo3."""

import asyncio
from collections.abc import Callable, Sequence

type NativeStatus = tuple[int, str, dict[str, bytes], list[tuple[str, bytes]]]
type NativeTiming = tuple[float, float, int, int]

class Reactor:
    def __new__(cls, notify: Callable[[], None] | None = None) -> Reactor: ...
    def fileno(self) -> int: ...
    def drain(self) -> None: ...

class Session:
    """A TLS session that a channel's next QUIC connection can resume, from `Channel.session`. It is
    opaque, and lives as long as the process: it cannot be pickled or stored."""

    @property
    def server_name(self) -> str:
        """The server name the session is for."""
        ...

class Compression:
    def __new__(cls, level: int, dictionaries: list[tuple[bytes, list[str]]]) -> Compression: ...

def retry_delay(detail: bytes) -> float | None: ...

class Cancel:
    def cancel(self) -> None: ...

class Method:
    def __new__(
        cls,
        path: str,
        kind: int,
        request: str,
        response: str,
        request_delivery: int,
        response_delivery: int,
        compress: tuple[bool, bool],
        compress_stream: tuple[bool, bool],
        early_data: bool,
    ) -> Method: ...

class Stream:
    def take(
        self,
    ) -> list[bytes] | list[tuple[bytes, NativeTiming | None]] | NativeStatus | None: ...
    def wait(self, future: asyncio.Future[None]) -> bool: ...
    def headers(self) -> dict[str, bytes] | None: ...
    def wait_headers(self, future: asyncio.Future[None], reporting: bool) -> bool: ...
    def status(self) -> NativeStatus | None: ...
    def wait_status(self, future: asyncio.Future[None]) -> bool: ...
    def send(
        self,
        body: bytes,
        group: int,
        layer: int,
        urgency: int | None,
    ) -> int | NativeStatus | None: ...
    def send_failure(self) -> NativeStatus | None: ...
    def wait_send(self, future: asyncio.Future[None]) -> bool: ...
    def wait_sent(self, future: asyncio.Future[None]) -> bool: ...
    def forget(self, future: asyncio.Future[None]) -> None: ...
    def finish(self) -> None: ...
    def supersede(self, filters: Sequence[tuple[int, int]]) -> None: ...
    def set_priority(self, urgency: int, incremental: bool) -> None: ...
    def cancel(self, message: str) -> None: ...

class Client:
    def __new__(cls, reactor: Reactor, session: Session | None) -> Client: ...
    def connect(
        self,
        future: asyncio.Future[NativeStatus | None],
        address: str,
        server_name: str,
        roots: list[bytes] | None,
        verify: bool,
        transport: str,
        tcp_address: str | None,
        connect_timeout: float,
        fallback_delay: float,
        reprobe_interval: float,
        idle_timeout: float,
        tcp_user_timeout: float,
        max_frame_size: int,
        compression: Compression,
        stream_compression_memory: int,
        field_compression: bool,
        metadata: dict[str, bytes],
        early_data: bool,
        congestion_control: str,
    ) -> Cancel: ...
    def close(self, future: asyncio.Future[None]) -> None: ...
    def set_connection_metadata(self, metadata: dict[str, bytes]) -> None: ...
    def session(self) -> Session | None: ...
    def wait_session(self, future: asyncio.Future[None]) -> bool: ...
    def forget_session(self, future: asyncio.Future[None]) -> None: ...
    def transport(self) -> str | None: ...
    def stats(
        self,
    ) -> (
        tuple[
            float | None,
            float | None,
            float | None,
            float | None,
            int | None,
            int | None,
            int | None,
            int | None,
            int | None,
        ]
        | None
    ): ...
    def wire(self) -> tuple[int, int, int]: ...
    def unary(
        self,
        future: asyncio.Future[
            bytes | tuple[bytes, dict[str, bytes], dict[str, bytes]] | NativeStatus
        ],
        method: Method,
        body: bytes,
        timeout: float | None,
        metadata: dict[str, bytes] | None,
        priority: tuple[int, bool] | None,
        max_frame_size: int,
    ) -> Cancel: ...
    def stream(
        self,
        method: Method,
        body: bytes | None,
        timeout: float | None,
        metadata: dict[str, bytes] | None,
        priority: tuple[int, bool] | None,
        max_frame_size: int,
        clock: Callable[[], float] | None,
        priority_updates: bool,
        limits: tuple[int | None, int | None, float | None] | None,
    ) -> Stream: ...
