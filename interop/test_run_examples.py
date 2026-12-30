"""Unit tests for the runner of the website's examples. Run with
`python3 -I -m unittest discover -s interop`."""

import argparse
import io
import os
import tempfile
import unittest
from pathlib import Path
from typing import override
from unittest import mock

import harness
import run_examples
from run_examples import ExampleError, Lines, Programs, Runner

# Lines of /proc/net/udp and tcp, whose ports are 50051 (C383) and 443 (01BB).
HEADER = "  sl  local_address rem_address   st tx_queue rx_queue\n"
UDP = "  1: 00000000:C383 00000000:0000 07 00000000:00000000\n"
OTHER = "  2: 0100007F:01BB 00000000:0000 0A 00000000:00000000\n"
LISTENS = "  3: 00000000000000000000000000000000:C383 00000000:0000 0A 00000000:00000000\n"
CONNECTED = "  4: 0100007F:C383 0100007F:9C40 01 00000000:00000000\n"

# What a client of the parrot example does.
PARROT = "echo 'hello!'; echo 'pretty bird!'"


class BoundTest(unittest.TestCase):
    """Which protocols a server has the port for."""

    def bound(self, **files: str) -> set[str]:
        with tempfile.TemporaryDirectory() as directory:
            for name, lines in files.items():
                _ = (Path(directory) / name).write_text(HEADER + lines)
            return run_examples.bound(Path(directory))

    def test_takes_either_address_family(self) -> None:
        self.assertEqual({"udp", "tcp"}, self.bound(udp=UDP, tcp="", tcp6=LISTENS))

    def test_ignores_other_ports(self) -> None:
        self.assertEqual(set(), self.bound(udp="", tcp=OTHER))

    def test_ignores_connections_that_a_stopped_server_left(self) -> None:
        self.assertEqual(set(), self.bound(udp="", tcp=CONNECTED))


class ProgramsTest(unittest.TestCase):
    def test_parses_a_name_and_a_directory(self) -> None:
        self.assertEqual(Programs("go", Path("/a=b")), run_examples.programs("go=/a=b"))
        for value in ("go", "=/programs", "go="):
            with self.assertRaises(argparse.ArgumentTypeError):
                _ = run_examples.programs(value)

    def test_a_program_that_is_missing_stops_the_run(self) -> None:
        # Before any of the others runs, rather than leaving its calls out.
        with tempfile.TemporaryDirectory() as directory:
            for example in ("countdown", "parrot"):
                for role in ("server", "client"):
                    (Path(directory) / f"{example}-{role}").touch()
            with self.assertRaisesRegex(harness.RunnerError, "go has no .*/weather-server"):
                _ = run_examples.main([f"--server=go={directory}", f"--client=go={directory}"])


class LinesTest(unittest.TestCase):
    def test_ends_with_none_every_time(self) -> None:
        lines = Lines(io.BytesIO("21 °C\r\nlast".encode()))
        self.assertEqual("21 °C", lines.next(10))
        self.assertEqual("last", lines.next(10))
        self.assertIsNone(lines.next(10))
        self.assertIsNone(lines.next(10))

    def test_gives_up_on_a_program_that_prints_nothing(self) -> None:
        reader, writer = os.pipe()
        with os.fdopen(reader, "rb") as stream, os.fdopen(writer, "wb"):
            lines = Lines(stream)
            self.assertRaises(TimeoutError, lines.next, 0.01)


class RunnerTest(unittest.TestCase):
    """What clients are held to, with shell scripts for clients and for the watched server."""

    directory: Path
    runner: Runner

    @override
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        # Long enough for a busy machine: only what never happens waits for it.
        self.runner = Runner(self.directory, dict(os.environ), timeout=60, window=60)

    def script(self, name: str, text: str) -> Path:
        path = self.directory / name
        _ = path.write_text(f"#!/bin/sh\n{text}\n")
        path.chmod(0o755)
        return path

    def call(self, script: str) -> None:
        self.runner.call(self.script("client", script), "parrot")

    def watch(self, client: str, server: str, example: str = "parrot") -> None:
        with self.runner.start(self.script("server", server), watched=True) as process:
            try:
                self.runner.watch(process, self.script("client", client), example)
            finally:
                process.kill()

    def test_a_client_prints_what_its_example_does(self) -> None:
        self.call(PARROT)

    def test_a_client_that_prints_something_else_fails(self) -> None:
        with self.assertRaisesRegex(ExampleError, r"should print \['hello!'.*it printed \['hi'\]"):
            self.call("echo hi")

    def test_a_client_that_fails_says_why(self) -> None:
        _ = self.runner.log.write_text("a handler crashed\n")
        with self.assertRaisesRegex(
            ExampleError, r"(?s)exited with 3.*it wrote:\n  refused.*the server wrote:\n  a handler"
        ):
            self.call(f"{PARROT}; echo refused >&2; exit 3")

    def test_a_watched_client_gets_the_end_only_after_it_waited(self) -> None:
        # The client waits for what the server only does once the runner released the end.
        os.mkfifo(self.directory / "end")
        self.runner = Runner(self.directory, dict(os.environ), timeout=60, window=0.01)
        self.watch(f"{PARROT}; read end <end", "read line; echo end >end; echo ended Ok")

    def test_a_watched_client_prints_messages_as_they_come(self) -> None:
        # The client gets each number once the runner released it, and then the end.
        os.mkfifo(self.directory / "ticks")
        self.runner = Runner(self.directory, dict(os.environ), timeout=60, window=0.01)
        self.watch(
            "while read tick; do echo $tick; done <ticks",
            "exec 3>ticks; for tick in 2 1 0; do read line; echo $tick >&3; done; read line; "
            "exec 3>&-; echo ended Ok",
            "countdown",
        )

    def test_a_watched_client_that_holds_messages_back_fails(self) -> None:
        following = Lines.next
        waits: list[float] = []

        def first_only(lines: Lines, timeout: float) -> str | None:
            # What the client never prints would take the whole timeout.
            waits.append(timeout)
            if len(waits) > 1:
                raise TimeoutError
            return following(lines, timeout)

        with (
            mock.patch.object(Lines, "next", first_only),
            self.assertRaisesRegex(ExampleError, "didn't print '1' once the server had sent it"),
        ):
            self.watch("echo 2; exec sleep 600", "exec cat", "countdown")

    def test_a_watched_client_that_ends_its_call_early_fails(self) -> None:
        with self.assertRaisesRegex(ExampleError, "didn't wait.*the server says 'ended Cancelled'"):
            self.watch(f"{PARROT}; exec sleep 600", "echo ended Cancelled; exec cat")

    def test_a_watched_client_that_exits_early_fails(self) -> None:
        with self.assertRaisesRegex(ExampleError, r"(?s)didn't wait.*it exited.*it wrote:\n  bye"):
            self.watch(f"{PARROT}; echo bye >&2", "exec cat")

    def test_a_watched_server_that_exits_before_a_message_fails_the_call(self) -> None:
        # The client prints the first once the server stopped reading, so the next release fails.
        # Closing the server's pipe afterwards must not: that error would end the whole run.
        os.mkfifo(self.directory / "closed")
        with self.assertRaisesRegex(ExampleError, "the server exited"):
            self.watch(
                "read line <closed; echo 2; exec sleep 600",
                "read line; exec 0<&-; echo >closed; exit 1",
                "countdown",
            )

    def test_a_watched_server_that_exits_before_the_end_fails_the_call(self) -> None:
        with self.assertRaisesRegex(
            ExampleError, r"(?s)the server exited.*the server wrote:\n  a handler crashed"
        ):
            self.watch(f"{PARROT}; exec sleep 600", "echo a handler crashed >&2; exit 1")

    def test_a_watched_client_that_fails_at_the_end_fails(self) -> None:
        os.mkfifo(self.directory / "end")
        self.runner = Runner(self.directory, dict(os.environ), timeout=60, window=0.01)
        with self.assertRaisesRegex(ExampleError, "exited with 4"):
            self.watch(
                f"{PARROT}; read end <end; exit 4", "read line; echo end >end; echo ended Ok"
            )


if __name__ == "__main__":
    _ = unittest.main()
