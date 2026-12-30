#!/usr/bin/env python3
"""Runs the website's example programs (web/sections/languages/examples), which
interop/examples builds, against each other: see "Website examples" in interop/README.md.

Every client calls every language's server and has to print what the example's client prints. That
says nothing about how it got there, so every client also calls Go servers that this script watches
(interop/examples/go/watch.go). They send each message of the countdown only once the client printed
the one before, end a stream only when told to, and say how they saw the call end.
"""

from __future__ import annotations

import argparse
import contextlib
import os
import pty
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import IO, cast

# The shared harness; appended so it never shadows modules next to this script.
sys.path.append(str(Path(__file__).resolve().parents[1] / "interop"))

import harness

# What each example's client prints, whatever language it and the server are in.
EXPECTED = {
    "weather": ["Sunny in Oslo, 21 °C"],
    "countdown": ["2", "1", "0"],
    "parrot": ["hello!", "pretty bird!"],
}
# The port that every example has in its code, in hexadecimal as /proc/net has it.
PORT = f"{50051:04X}"
# The state of a listening TCP socket in /proc/net/tcp.
LISTENING = "0A"
# The examples whose responses are a stream, whose end a watched server holds back.
STREAMS = {"countdown", "parrot"}
# How often to look whether a server listens or stopped doing so, or a client exited.
POLL = 0.05
# How long a watched client that doesn't wait for the end of its call has to show it, by exiting or
# by ending the call. One that takes longer passes, and one that waits never fails.
WINDOW = 1.0
# How many clients run at once. Some give up on a connection after 5 seconds, as the page shows,
# which a virtual machine that starts beside many others on a busy computer may take.
CLIENTS = 4
# How many lines from the end of what a program wrote an error has.
TAIL = 10


class ExampleError(harness.RunnerError):
    """An example that doesn't do what the website says."""


@dataclass(frozen=True)
class Programs:
    """The programs of a language in one role: `<example>-<role>` for every example, in a directory
    of theirs. One that isn't there is an error, as its calls would go missing unnoticed."""

    name: str
    directory: Path

    def of(self, example: str, role: str) -> Path:
        path = self.directory / f"{example}-{role}"
        if not path.is_file():
            raise harness.RunnerError(f"{self.name} has no {path}")
        return path


def programs(value: str) -> Programs:
    """Parses a `NAME=DIRECTORY` argument, as an argparse type."""
    name, separator, directory = value.partition("=")
    if not separator or not name or not directory:
        raise argparse.ArgumentTypeError(f"expected NAME=DIRECTORY, got {value!r}")
    return Programs(name, Path(directory))


def explain(problem: str, *sources: tuple[str, str]) -> ExampleError:
    """An error with what programs wrote: the end of each text, under what it is."""
    lines = [problem]
    for what, text in sources:
        if written := [line for line in text.splitlines() if line.strip()][-TAIL:]:
            lines += [f"{what}:", *(f"  {line}" for line in written)]
    return ExampleError("\n".join(lines))


def bound(proc: Path, port: str = PORT) -> set[str]:
    """The protocols of `port` that a server takes connections on, as `proc`, /proc/net, lists
    them: both `udp` and `tcp` once it is ready."""
    found: set[str] = set()
    for protocol in ("udp", "tcp"):
        for family in ("", "6"):
            with contextlib.suppress(FileNotFoundError):
                for line in (proc / f"{protocol}{family}").read_text().splitlines()[1:]:
                    fields = line.split()
                    listens = protocol == "udp" or fields[3] == LISTENING
                    if fields[1].endswith(f":{port}") and listens:
                        found.add(protocol)
    return found


class Lines:
    """The lines that a program prints, read on a thread of their own, so that waiting for one can
    time out."""

    def __init__(self, stream: IO[bytes]) -> None:
        self.queue: queue.Queue[str | None] = queue.Queue()
        self.thread = threading.Thread(target=self._read, args=(stream,), daemon=True)
        self.thread.start()

    def _read(self, stream: IO[bytes]) -> None:
        # A terminal whose program exited fails to be read, instead of ending.
        with contextlib.suppress(OSError):
            for line in stream:
                self.queue.put(line.decode(errors="replace").rstrip("\r\n"))
        self.queue.put(None)

    def next(self, timeout: float) -> str | None:
        """The next line, or None once there are no more. Raises TimeoutError without either."""
        try:
            line = self.queue.get(timeout=timeout)
        except queue.Empty:
            raise TimeoutError from None
        if line is None:
            self.queue.put(None)
        return line


@dataclass(frozen=True)
class Runner:
    """Where the programs run, which has the certificates that they read, and with what."""

    directory: Path
    environment: dict[str, str]
    timeout: float
    window: float = WINDOW

    @property
    def log(self) -> Path:
        """What the running server writes."""
        return self.directory / "server.log"

    def server_log(self) -> tuple[str, str]:
        return "the server wrote", self.log.read_text(errors="replace") if self.log.exists() else ""

    def start(self, program: Path, *, watched: bool = False) -> subprocess.Popen[bytes]:
        """Starts a server. The output of a watched one is for `watch` to read, and that of the
        others goes to the log."""
        with self.log.open("wb") as log:
            return subprocess.Popen(
                [program],
                # What a server that exited didn't read would be left in a buffer, and fail again as
                # its pipe is closed.
                bufsize=0,
                cwd=self.directory,
                env=self.environment,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE if watched else log,
                stderr=log,
                start_new_session=True,
            )

    @contextlib.contextmanager
    def serving(
        self, program: Path, *, watched: bool = False
    ) -> Generator[subprocess.Popen[bytes]]:
        """A running server that is ready. Afterwards its port is free for the next one."""
        with self.start(program, watched=watched) as process:
            try:
                self._wait(process, {"udp", "tcp"}, "listen")
                yield process
            finally:
                harness.stop_group(process)
        self._wait(None, set(), "free its port")

    def _wait(self, process: subprocess.Popen[bytes] | None, state: set[str], what: str) -> None:
        deadline = time.monotonic() + self.timeout
        while bound(Path("/proc/net")) != state:
            exited = process is not None and process.poll() is not None
            if exited or time.monotonic() > deadline:
                raise explain(f"the server didn't {what}", self.server_log())
            time.sleep(POLL)

    def call(self, client: Path, example: str) -> None:
        """Runs a client to its end and checks what it printed."""
        with tempfile.TemporaryFile("w+", errors="replace") as errors:
            done = harness.run_with_deadline(
                ["env", "-C", str(self.directory), str(client)],
                self.timeout,
                stdout=subprocess.PIPE,
                stderr=errors,
                env=self.environment,
            )
            _ = errors.seek(0)
            written = errors.read()
        printed = done.stdout.splitlines()
        if done.returncode is None:
            problem = f"didn't exit within {self.timeout:.0f}s"
        elif done.returncode != 0:
            problem = f"exited with {done.returncode}"
        elif printed != EXPECTED[example]:
            problem = f"should print {EXPECTED[example]}"
        else:
            return
        raise explain(
            f"{problem}; it printed {printed}",
            ("it wrote", written),
            self.server_log(),
            ("meanwhile", "\n".join(done.stalls)),
        )

    def watch(self, server: subprocess.Popen[bytes], client: Path, example: str) -> None:
        """Runs a client on a terminal, where a program prints each line at once, against a watched
        server: it has to print each message before the server sends the next one, and to wait until
        the server ended its call."""
        assert server.stdout is not None
        ended = Lines(server.stdout)
        controller, terminal = pty.openpty()
        with tempfile.TemporaryFile("w+", errors="replace") as errors:
            process = subprocess.Popen(
                [client],
                cwd=self.directory,
                env=self.environment,
                stdin=subprocess.DEVNULL,
                stdout=terminal,
                stderr=errors,
                start_new_session=True,
            )
            os.close(terminal)
            with process, os.fdopen(controller, "rb") as output:
                try:
                    self._follow(server, ended, process, Lines(output), example)
                except ExampleError as error:
                    _ = errors.seek(0)
                    raise explain(
                        str(error), ("it wrote", errors.read()), self.server_log()
                    ) from None
                finally:
                    harness.signal_group(process.pid, signal.SIGKILL)

    def _follow(
        self,
        server: subprocess.Popen[bytes],
        ended: Lines,
        client: subprocess.Popen[bytes],
        printed: Lines,
        example: str,
    ) -> None:
        """Follows a watched client's call from its first message to its end."""
        for expected in EXPECTED[example]:
            if example == "countdown":
                self._release(server)
            try:
                line = printed.next(self.timeout)
            except TimeoutError:
                raise ExampleError(
                    f"didn't print {expected!r} once the server had sent it, before the server "
                    "sent more"
                ) from None
            if line != expected:
                raise ExampleError(f"printed {line!r} instead of {expected!r}")
        if example in STREAMS:
            self._expect_waiting(ended, client)
            self._release(server)
        try:
            end = ended.next(self.timeout)
        except TimeoutError:
            end = "nothing"
        if end is None:
            raise ExampleError("the server exited")
        if end != "ended Ok":
            raise ExampleError(f"the server says {end!r} of its call, not 'ended Ok'")
        try:
            status = client.wait(self.timeout)
        except subprocess.TimeoutExpired:
            raise ExampleError(f"didn't exit within {self.timeout:.0f}s") from None
        if status != 0:
            raise ExampleError(f"exited with {status}")

    def _release(self, server: subprocess.Popen[bytes]) -> None:
        """Lets a watched server send the next message, or end the stream."""
        assert server.stdin is not None
        try:
            _ = server.stdin.write(b"\n")
            server.stdin.flush()
        except BrokenPipeError:
            raise ExampleError("the server exited") from None

    def _expect_waiting(self, ended: Lines, client: subprocess.Popen[bytes]) -> None:
        """Fails when a client that got every message doesn't wait for the end of its call, which
        the server holds back meanwhile."""
        deadline = time.monotonic() + self.window
        while time.monotonic() < deadline:
            with contextlib.suppress(TimeoutError):
                if (end := ended.next(POLL)) is None:
                    raise ExampleError("the server exited")
                raise ExampleError(f"didn't wait for its call to end: the server says {end!r}")
            if client.poll() is not None:
                raise ExampleError("didn't wait for its call to end: it exited")


def environment(certificate: harness.Certificate, directory: Path) -> dict[str, str]:
    """What the programs run with: the CA as each language's way to trust the system's
    certificates."""
    store = directory / "ca.p12"
    _ = harness.run_checked(
        [
            "openssl", "pkcs12", "-export", "-nokeys", "-in", str(certificate.ca),
            "-jdktrust", "anyExtendedKeyUsage", "-passout", "pass:password", "-out", str(store),
        ]
    )  # fmt: skip
    return {
        **os.environ,
        "HOME": str(directory),
        # Node.js colors the numbers it prints on a terminal.
        "NO_COLOR": "1",
        "NODE_EXTRA_CA_CERTS": str(certificate.ca),
        "SSL_CERT_FILE": str(certificate.ca),
        "TRUST_STORE": str(store),
    }


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for option, what in (
        ("--server", "a language's servers"),
        ("--client", "a language's clients"),
        ("--watched-server", "the servers that watch each client"),
    ):
        watched = option == "--watched-server"
        _ = parser.add_argument(
            option,
            action="store" if watched else "append",
            default=None if watched else [],
            type=Path if watched else programs,
            metavar="DIRECTORY" if watched else "NAME=DIRECTORY",
            help=f"{what}, <example>-{option.rpartition('-')[2]} for every example in a directory",
        )
    _ = parser.add_argument("--example", action="append", default=[], choices=sorted(EXPECTED))
    _ = parser.add_argument("--timeout", type=float, default=60, help="seconds for each wait")
    args = harness.parse_with_defaults(parser, argv, ("server", "client", "watched_server"))
    examples = cast(list[str], args.example) or list(EXPECTED)

    # Every program there has to be, looked for before any runs.
    servers = [
        (example, each.name, each.of(example, "server"))
        for example in examples
        for each in cast(list[Programs], args.server)
    ]
    clients = {
        example: [
            (each.name, each.of(example, "client")) for each in cast(list[Programs], args.client)
        ]
        for example in examples
    }
    watcher = cast(Path | None, args.watched_server)
    watchers: list[tuple[str, Path]] = []
    if watcher is not None:
        watched_servers = Programs("the watched server", watcher)
        watchers = [(example, watched_servers.of(example, "server")) for example in examples]
    if not clients[examples[0]] or not (servers or watchers):
        parser.error("name a --client, and a --server or --watched-server")

    failures: list[harness.Failure] = []

    def report(name: str, error: harness.RunnerError | None) -> None:
        print(f"{'fail' if error else 'ok'} {name}", flush=True)
        if error is not None:
            failures.append(harness.Failure(name, str(error).splitlines()))

    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)
        certificate = harness.generate_certificate(directory)
        runner = Runner(directory, environment(certificate, directory), cast(float, args.timeout))

        def call(client: Path, example: str) -> harness.RunnerError | None:
            try:
                runner.call(client, example)
            except harness.RunnerError as error:
                return error
            return None

        for example, name, server in servers:
            try:
                with runner.serving(server), ThreadPoolExecutor(CLIENTS) as pool:
                    calls = [
                        (caller, pool.submit(call, path, example))
                        for caller, path in clients[example]
                    ]
                    for caller, result in calls:
                        report(f"{example}: {caller} calls {name}", result.result())
            except harness.RunnerError as error:
                report(f"{example}: {name} serves", error)

        for example, server in watchers:
            for caller, client in clients[example]:
                failure = None
                try:
                    # A server for each, as one that fails may leave messages for the next.
                    with runner.serving(server, watched=True) as process:
                        runner.watch(process, client, example)
                except harness.RunnerError as error:
                    failure = error
                report(f"{example}: {caller} is watched", failure)

    if failures:
        print(harness.failure_summary(failures), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except harness.RunnerError as error:
        sys.exit(f"error: {error}")
