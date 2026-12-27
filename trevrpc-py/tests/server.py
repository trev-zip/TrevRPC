"""The server the tests call: trevrpc-rust's, run by `examples/test_server.rs` of the crate that the
runtime's extension module comes from, whose comment lists its methods.

`TREVRPC_TEST_SERVER` names the executable; otherwise it is the one cargo built in the checkout::

    cargo build -p trevrpc-pyo3 --example test_server
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, ClassVar, Self, Unpack, override

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import (
    ChannelOptions,
    Code,
    Delivery,
    Method,
    MethodCompression,
    MethodKind,
    TrevRpcError,
)

WAIT = 10.0
"""Seconds before a wait that should end fails its test instead of hanging it."""


def s(value: str) -> StringValue:
    return StringValue(value=value)


def method(
    name: str,
    kind: MethodKind = MethodKind.UNARY,
    *,
    delivery: Delivery = Delivery.RELIABLE,
    compression: MethodCompression = MethodCompression.UNSPECIFIED,
    early_data: bool = False,
) -> Method[StringValue, StringValue]:
    return Method(
        f"/test.Echo/{name}",
        kind,
        StringValue,
        StringValue,
        request_delivery=delivery,
        response_delivery=delivery,
        compression=compression,
        early_data=early_data,
    )


UNARY = method("Unary")
EARLY = method("Early", early_data=True)
SERVER_STREAM = method("ServerStream", MethodKind.SERVER_STREAMING)
CLIENT_STREAM = method("ClientStream", MethodKind.CLIENT_STREAMING)
BIDI = method("Bidi", MethodKind.BIDI_STREAMING)
DROPPABLE = method("Droppable", MethodKind.BIDI_STREAMING, delivery=Delivery.DROPPABLE)
UNRELIABLE = method("Unreliable", MethodKind.BIDI_STREAMING, delivery=Delivery.UNRELIABLE)
COMPRESSED = method("Compressed", MethodKind.BIDI_STREAMING, compression=MethodCompression.STREAM)
PRIORITIZED = method("Prioritized", MethodKind.SERVER_STREAMING)


def executable() -> Path:
    if path := os.environ.get("TREVRPC_TEST_SERVER"):
        return Path(path)
    name = "test_server.exe" if sys.platform == "win32" else "test_server"
    target = Path(__file__).parents[2] / "trevrpc-rust" / "target"
    built = [
        path
        for profile in ("debug", "release")
        if (path := target / profile / "examples" / name).exists()
    ]
    if not built:
        raise FileNotFoundError("build the test server first; see tests/server.py")
    return max(built, key=lambda path: path.stat().st_mtime)


class Server:
    """A running test server."""

    def __init__(self) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.ca = str(Path(self._directory.name) / "ca.pem")
        self._process = subprocess.Popen(
            [executable(), self.ca], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        )
        ports = self._read()
        self.quic: int = ports["quic"]
        self.tcp: int = ports["tcp"]

    def _read(self) -> Any:
        assert self._process.stdout is not None
        line = self._process.stdout.readline()
        if not line:
            raise RuntimeError("the test server ended")
        return json.loads(line)

    def _ask(self, command: str) -> Any:
        assert self._process.stdin is not None
        self._process.stdin.write(command + "\n")
        self._process.stdin.flush()
        return self._read()

    def stop(self) -> None:
        """Closes every connection and stops listening."""
        self._ask("stop")

    def start(self) -> None:
        """Listens on the same ports again."""
        self._ask("start")

    def stats(self) -> dict[str, dict[str, int]]:
        """The `calls` and `cancelled` calls of each method since this was last asked."""
        return self._ask("stats")

    async def priority(self) -> str:
        """The next priority that a call of `Prioritized` has, once it changed."""
        try:
            return await asyncio.wait_for(asyncio.to_thread(self._ask, "priority"), WAIT)
        except TimeoutError:
            # The thread waits for the answer, and the event loop for the thread.
            self.kill()
            raise

    async def cancelled(self, name: str) -> None:
        """Waits until a call of the method `name` was cancelled."""
        async with asyncio.timeout(WAIT):
            while name not in self.stats()["cancelled"]:
                await asyncio.sleep(0.005)

    async def called(self, name: str) -> None:
        """Waits until the method `name` was called."""
        async with asyncio.timeout(WAIT):
            while name not in self.stats()["calls"]:
                await asyncio.sleep(0.005)

    def channel(self, **options: Unpack[ChannelOptions]) -> trevrpc.Channel:
        """A channel to the server, over QUIC unless the options say otherwise."""
        settings: ChannelOptions = {
            "ca": self.ca,
            "server_name": "localhost",
            "transport": "quic",
            "tcp_address": f"127.0.0.1:{self.tcp}",
        }
        settings.update(options)
        return trevrpc.Channel(f"127.0.0.1:{self.quic}", **settings)

    def kill(self) -> None:
        """Ends the server's process without a word to its clients."""
        self._process.kill()
        self._process.wait(WAIT)

    def close(self) -> None:
        assert self._process.stdin is not None and self._process.stdout is not None
        self._process.stdin.close()
        self._process.wait(WAIT)
        self._process.stdout.close()
        self._directory.cleanup()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class ServerTest(unittest.IsolatedAsyncioTestCase):
    """Tests with a server of their class, and a channel of their own."""

    server: ClassVar[Server]
    transport: ClassVar[trevrpc.TransportPolicy] = "quic"

    @classmethod
    @override
    def setUpClass(cls) -> None:
        cls.server = cls.enterClassContext(Server())

    @override
    async def asyncSetUp(self) -> None:
        self.server.stats()
        self.channel = self.server.channel(transport=self.transport)
        self.addAsyncCleanup(self.channel.close)

    async def expect(self, call: Any, code: Code) -> TrevRpcError:
        """Awaits `call` and returns the `code` error it fails with."""
        with self.assertRaises(TrevRpcError) as raised:
            await asyncio.wait_for(call, WAIT)
        self.assertEqual(raised.exception.code, code, raised.exception)
        return raised.exception
