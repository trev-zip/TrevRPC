"""How messages travel: datagrams, message streams and compression. The runtime's own tests cover
the protocol; these cover that a method's options and the channel's reach it."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Sequence
from pathlib import Path

import trevrpc
from protobuf.wkt.google.protobuf.wrappers_pb import StringValue
from trevrpc import Code, Dictionary, Method, before_group, from_layer

from .server import COMPRESSED, DROPPABLE, UNRELIABLE, WAIT, ServerTest, s

type Echo = Method[StringValue, StringValue]


class DeliveryTest(ServerTest):
    async def echo(
        self, method: Echo, values: Sequence[str], **options: int
    ) -> tuple[list[str], trevrpc.Metadata]:
        """The responses to `values`, sorted, and the trailers of the call."""
        async with asyncio.timeout(WAIT):
            async with self.channel.bidi_stream(method, metadata={"headers": ""}) as call:
                await call.headers()
                for value in values:
                    await call.send(s(value), **options)
                await call.close_send()
                responses = sorted([reply.value async for reply in call])
                return responses, (await call.status()).metadata

    async def test_droppable_messages_travel_on_streams_of_their_own(self) -> None:
        values = [f"{index:03}" for index in range(50)]
        responses, trailers = await self.echo(DROPPABLE, values, group=1, layer=2, urgency=3)
        self.assertEqual(responses, values)
        self.assertEqual(trailers["received"], b"50")
        self.assertGreater(int(trailers["streams"]), 0)

    async def test_unreliable_messages_travel_in_datagrams(self) -> None:
        _, trailers = await self.echo(UNRELIABLE, [str(index) for index in range(50)])
        self.assertGreater(int(trailers["datagrams"]), 0)
        self.assertGreater(self.channel.datagrams_received(), 0)

    async def test_over_qmux_every_message_travels_on_the_calls_stream(self) -> None:
        self.channel = self.server.channel(transport="tcp")
        self.addAsyncCleanup(self.channel.close)
        for method in (DROPPABLE, UNRELIABLE):
            responses, trailers = await self.echo(method, ["a", "b", "c"])
            self.assertEqual(responses, ["a", "b", "c"])
            self.assertEqual((trailers["streams"], trailers["datagrams"]), (b"0", b"0"))

    async def test_a_superseded_group_is_dropped(self) -> None:
        """Once a call has message streams, a message of a group below the latest superseded one
        goes nowhere, and sending it succeeds."""
        async with asyncio.timeout(WAIT), self.channel.bidi_stream(DROPPABLE) as call:
            # Its echo shows that the server's ANSWER, which allows message streams, arrived.
            await call.send(s("first"), group=1)
            self.assertEqual((await call.recv() or s("")).value, "first")
            call.supersede_requests(before_group(5), from_layer(255))
            await call.send(s("old"), group=4)
            await call.send(s("new"), group=5)
            await call.close_send()
            self.assertEqual([reply.value async for reply in call], ["new"])

    async def test_message_options_out_of_range_raise(self) -> None:
        async with self.channel.bidi_stream(DROPPABLE) as call:
            for options in ({"group": -1}, {"group": 1 << 64}, {"layer": 256}, {"urgency": -1}):
                with self.subTest(options=options), self.assertRaises(ValueError):
                    await call.send(s(""), **options)
            await call.send(s("a"), group=(1 << 64) - 1, layer=255, urgency=100)


class CompressionTest(ServerTest):
    async def compressed(self, **options: object) -> int:
        """How many of a call's 20 requests came stream-compressed."""
        channel = self.server.channel(**options)  # pyrefly: ignore[bad-argument-type]
        async with channel, channel.bidi_stream(COMPRESSED) as call:
            for index in range(20):
                value = f"{index} the same words again and again, as messages have " * 8
                await call.send(s(value))
                self.assertEqual((await call.recv() or s("")).value, value)
            await call.close_send()
            return int((await call.status()).metadata["compressed"])

    async def test_a_method_with_the_option_is_stream_compressed(self) -> None:
        self.assertGreater(await self.compressed(field_compression=False), 0)

    async def test_a_channel_without_memory_for_it_is_not(self) -> None:
        for memory in (0, -1):
            self.assertEqual(await self.compressed(stream_compression_memory=memory), 0)

    async def test_the_level(self) -> None:
        compression = trevrpc.Compression(level=3)
        self.assertGreater(
            await self.compressed(compression=compression, field_compression=False), 0
        )


class CompressionSettingsTest(unittest.TestCase):
    def test_the_level_defaults_to_1(self) -> None:
        self.assertEqual([trevrpc.Compression(level=level).level for level in (0, 1, 7)], [1, 1, 7])

    def test_invalid_dictionaries_are_refused(self) -> None:
        with self.assertRaises(ValueError):
            trevrpc.Compression([Dictionary(b"raw content")])

    def test_dictionaries(self) -> None:
        dictionary = self.train()
        name = "google.protobuf.StringValue"
        trevrpc.Compression([Dictionary(dictionary, [name])])
        with self.assertRaisesRegex(ValueError, "share ID"):
            trevrpc.Compression([Dictionary(dictionary), Dictionary(dictionary, [name])])
        with self.assertRaisesRegex(ValueError, "invalid message type"):
            trevrpc.Compression([Dictionary(dictionary, ["not a name"])])

    def train(self) -> bytes:
        """A dictionary from Python's own zstd."""
        from compression import zstd

        samples = [f"message {index} of a few words that repeat".encode() for index in range(2000)]
        return zstd.train_dict(samples, 1024).dict_content


class ImportTest(unittest.TestCase):
    def test_importing_starts_no_threads(self) -> None:
        """A program that forks after it imported the package has nothing to lose."""
        code = "import threading, trevrpc; assert threading.active_count() == 1"
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run(
                [sys.executable, "-c", code],
                check=True,
                cwd=directory,
                env={"PYTHONPATH": str(Path(trevrpc.__file__).parents[1])},
            )

    def test_the_code_of_an_unknown_status(self) -> None:
        self.assertEqual(trevrpc.TrevRpcError(99).code, Code.UNKNOWN)
