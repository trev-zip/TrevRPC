"""Shared helpers for interop/run.py, bench/run.py, and the Android interop runner.

They generate a throwaway certificate, run interop-style servers (see interop/README.md), and run
commands under a deadline in their own process group, so a command that hangs is stopped along
with any processes it started.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import queue
import shlex
import signal
import ssl
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Protocol, cast

# Default flags a package wrapper sets for its runner; see parse_with_defaults.
DEFAULTS_VARIABLE = "TREVRPC_RUNNER_DEFAULTS"
SERVER_TIMEOUT = 30
SHUTDOWN_TIMEOUT = 10
KILL_GRACE = 5
# How long a server that did not exit, or a command past its deadline, gets after SIGQUIT to print
# its state. A Go program prints the stack of every goroutine and exits.
DUMP_GRACE = 5
# How often a group past its deadline is checked for processes that are left.
GROUP_POLL = 0.05
# How many lines from the end of a server's log a server that did not stop cleanly prints.
SERVER_LOG_LINES = 2000


class RunnerError(RuntimeError):
    """An infrastructure failure that stops the whole run."""


# --- arguments -------------------------------------------------------------------------------


@dataclass(frozen=True)
class NamedCommand:
    """A `NAME=CMD` argument; CMD is split like a shell command line."""

    name: str
    command: list[str]


def command_line(value: str) -> list[str]:
    """Parses a command that may carry arguments, as an argparse type."""
    try:
        command = shlex.split(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"cannot parse command {value!r}: {error}") from error
    if not command:
        raise argparse.ArgumentTypeError("empty command")
    return command


def named_command(value: str) -> NamedCommand:
    """Parses a `NAME=CMD` argument, as an argparse type."""
    name, separator, command = value.partition("=")
    if not separator or not name:
        raise argparse.ArgumentTypeError(f"expected NAME=CMD, got {value!r}")
    return NamedCommand(name, command_line(command))


def comma_list(value: str) -> list[str]:
    """Parses a comma-separated list, as an argparse type."""
    return [item for item in value.split(",") if item]


def parse_with_defaults(
    parser: argparse.ArgumentParser, argv: list[str], matrix: tuple[str, ...]
) -> argparse.Namespace:
    """Parses argv, falling back to the packaged matrix when no matrix option was given.

    A package wrapper puts the default flags, such as the packaged servers and clients, in
    TREVRPC_RUNNER_DEFAULTS. They apply only when none of the `matrix` options (argparse dests)
    is on the command line, so an explicit matrix replaces the defaults instead of adding to them.
    """
    defaults = os.environ.pop(DEFAULTS_VARIABLE, "")
    args = parser.parse_args(argv)
    if defaults and not any(getattr(args, name) for name in matrix):
        try:
            default_argv = shlex.split(defaults)
        except ValueError as error:
            parser.error(f"cannot parse {DEFAULTS_VARIABLE}: {error}")
        args = parser.parse_args([*default_argv, *argv])
    return args


# --- /proc -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Stat:
    """What /proc/PID/stat says about a process: its state, a letter (see proc_pid_stat(5)), its
    parent and its process group, when it started, in clock ticks since boot, which tells it from
    a later process with the same ID, the CPU time it has used, in seconds, its resident set, in
    bytes, and how often it waited for a page to be read from disk, its major faults."""

    state: str
    ppid: int
    pgrp: int
    start: int
    user: float
    system: float
    rss: int
    major_faults: int


class Proc:
    """Reads processes from a /proc directory, a fake one in the tests."""

    root: Path
    ticks: int
    page: int

    def __init__(self, root: Path = Path("/proc")) -> None:
        self.root = root
        # /proc counts CPU time in clock ticks and the resident set in pages.
        self.ticks = os.sysconf("SC_CLK_TCK")
        self.page = os.sysconf("SC_PAGE_SIZE")

    def available(self) -> bool:
        return (self.root / "self" / "stat").exists()

    def pids(self) -> set[int]:
        try:
            return {int(name) for name in os.listdir(self.root) if name.isdigit()}
        except OSError:
            return set()

    def stat(self, pid: int) -> Stat | None:
        """The process's stat, or None once it is gone."""
        try:
            text = (self.root / str(pid) / "stat").read_bytes().decode(errors="replace")
        except OSError:
            return None
        # The command name, in parentheses, may hold spaces and parentheses itself: the fields
        # after it start after the last one. They count from field 3, the state.
        fields = text[text.rfind(")") + 2 :].split()
        try:
            return Stat(
                state=fields[0],
                ppid=int(fields[1]),
                pgrp=int(fields[2]),
                start=int(fields[19]),
                user=int(fields[11]) / self.ticks,
                system=int(fields[12]) / self.ticks,
                rss=int(fields[21]) * self.page,
                major_faults=int(fields[9]),
            )
        except IndexError, ValueError:
            return None

    def thread_states(self, pid: int) -> list[str]:
        """The state of each of the process's threads, none once it is gone. Its own stat only has
        its main thread's, which mostly waits while others work."""
        states: list[str] = []
        for path in (self.root / str(pid) / "task").glob("*/stat"):
            with contextlib.suppress(OSError):
                text = path.read_bytes().decode(errors="replace")
                states += text[text.rfind(")") + 2 :].split()[:1]
        return states

    def cmdline(self, pid: int) -> list[str] | None:
        """The process's command line, or None once it is gone or has none: a zombie, which has
        exited and waits for its parent to reap it, has an empty one. A process that rewrote it,
        as Chromium's zygote's children do, may hold its arguments in one string with spaces."""
        try:
            text = (self.root / str(pid) / "cmdline").read_bytes().decode(errors="replace")
        except OSError:
            return None
        return text.replace("\0", " ").split() or None

    def peak_rss(self, pid: int) -> int | None:
        """The process's peak resident set (VmHWM) in bytes, or None once it is gone."""
        try:
            text = (self.root / str(pid) / "status").read_text(errors="replace")
        except OSError:
            return None
        for line in text.splitlines():
            if line.startswith("VmHWM:"):
                parts = line.split()
                try:
                    return int(parts[1]) * 1024
                except IndexError, ValueError:
                    return None
        return None

    def stalls(self) -> dict[str, float]:
        """How long, in seconds since boot, tasks of the machine waited for the CPU, memory and
        I/O: the totals of /proc/pressure, as `cpu some` when at least one task did, and as
        `memory full` when every task that could have run did. Empty where the kernel does not
        count them."""
        stalls: dict[str, float] = {}
        for resource in ("cpu", "memory", "io"):
            try:
                text = (self.root / "pressure" / resource).read_text(encoding="ascii")
            except OSError:
                continue
            for line in text.splitlines():
                kind, _, rest = line.partition(" ")
                total = rest.rpartition("total=")[2]
                if total.isdigit():
                    stalls[f"{resource} {kind}"] = int(total) / 1e6
        return stalls


def descendants(stats: Mapping[int, Stat], ancestors: Collection[int]) -> dict[int, Stat]:
    """The processes of `stats` that descend from the `ancestors`, by their parent process IDs,
    whichever was listed first. The process group would miss some: Playwright gives a browser one
    of its own."""
    found: dict[int, Stat] = {}
    pending = {pid: stat for pid, stat in stats.items() if pid not in ancestors}
    while children := [
        pid for pid, stat in pending.items() if stat.ppid in ancestors or stat.ppid in found
    ]:
        for pid in children:
            found[pid] = pending.pop(pid)
    return found


class StallReport:
    """Tells a command that failed or hung by itself from one that the machine kept from running.
    Make it when the command starts: it says how much of the time since the machine's tasks were
    stalled."""

    proc: Proc
    started: float
    stalls: dict[str, float]

    def __init__(self, proc: Proc | None = None, now: float | None = None) -> None:
        self.proc = proc or Proc()
        self.started = time.monotonic() if now is None else now
        self.stalls = self.proc.stalls()

    def processes(self, pgid: int) -> list[str]:
        """What the processes of the command's group, and those they started, are doing and have
        done, as far as /proc says."""
        stats = {pid: stat for pid in self.proc.pids() if (stat := self.proc.stat(pid)) is not None}
        group = {pid: stat for pid, stat in stats.items() if stat.pgrp == pgid}
        group |= descendants(stats, group)
        states = sorted(state for pid in group for state in self.proc.thread_states(pid))
        if not states:
            return []
        counts = ", ".join(f"{states.count(state)} {state}" for state in dict.fromkeys(states))
        cpu = sum(stat.user + stat.system for stat in group.values())
        faults = sum(stat.major_faults for stat in group.values())
        return [
            f"threads of its {len(group)} process(es), by state: {counts}; they used {cpu:.2f}s of "
            f"CPU time and waited for {faults} pages from disk"
        ]

    def machine(self, now: float | None = None) -> list[str]:
        """How the machine fared since the command started, as far as /proc says."""
        elapsed = (time.monotonic() if now is None else now) - self.started
        after = self.proc.stalls()
        shares = [
            f"{name} {(after[name] - before) / elapsed:.0%}"
            for name, before in self.stalls.items()
            # Never counted for the whole machine, so it would read as if none stalled.
            if name in after and name != "cpu full" and elapsed > 0
        ]
        if not shares:
            return []
        return [f"the machine's tasks were stalled meanwhile: {', '.join(shares)}"]


# --- processes -------------------------------------------------------------------------------


def signal_group(pgid: int, signal_number: int) -> None:
    """Sends a signal to a process group, if any process of it is left that the runner may signal.

    The ones it may not are processes of another user, such as what `sudo` runs as root. Only
    `sudo` itself can pass a signal on to them, so a group is terminated before it is killed:
    SIGKILL ends `sudo` without passing anything on, and leaves its command running.
    """
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, signal_number)


def stop_group(
    process: subprocess.Popen[str] | subprocess.Popen[bytes], grace: float = KILL_GRACE
) -> None:
    """Terminates a running process's group, then kills it after `grace` seconds."""
    for signal_number, timeout in ((signal.SIGTERM, grace), (signal.SIGKILL, None)):
        if process.poll() is not None:
            return
        signal_group(process.pid, signal_number)
        with contextlib.suppress(subprocess.TimeoutExpired):
            _ = process.wait(timeout=timeout)


@dataclass(frozen=True)
class Completed:
    """A finished command: its exit status, or None if its deadline passed, its stdout, and what a
    StallReport says, for the caller to print if the command failed: about its processes too if
    its deadline passed, and only about the machine if they are gone."""

    returncode: int | None
    stdout: str
    stalls: tuple[str, ...] = ()


def run_with_deadline(
    command: list[str],
    timeout: float,
    *,
    stdout: IO[str] | int | None = None,
    stderr: IO[str] | int | None = None,
    env: dict[str, str] | None = None,
    started: Callable[[int], None] | None = None,
) -> Completed:
    """Runs a command in a new process group and stops the group when the deadline passes,
    after sending the command SIGQUIT and giving it DUMP_GRACE to exit: a Go program prints every
    goroutine's stack to its stderr, which so says where it hung. The group then gets SIGTERM,
    and SIGKILL if any process of it is still left KILL_GRACE later.

    stdout is captured only when it is subprocess.PIPE, and is what the command wrote before it
    was stopped if it was. `env` replaces the environment. `started` gets the command's process
    ID once it runs.
    """
    report = StallReport()
    try:
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            text=True,
            start_new_session=True,
            env=env,
        )
    except OSError as error:
        raise RunnerError(f"could not run {shlex.join(command)}: {error}") from error
    with process:
        try:
            if started is not None:
                started(process.pid)
            ended, output = _read_for(process, timeout)
            if ended:
                return Completed(process.returncode, output, tuple(report.machine()))
            stalls = (*report.processes(process.pid), *report.machine())
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(process.pid, signal.SIGQUIT)
            # Reading on, so that a command writing to a captured stdout cannot block on it.
            ended, output = _read_for(process, DUMP_GRACE)
            # Whether or not the command exited on SIGQUIT, what it started may still run, which
            # stop_group would leave behind once the command has exited.
            signal_group(process.pid, signal.SIGTERM)
            deadline = time.monotonic() + KILL_GRACE
            while (remaining := deadline - time.monotonic()) > 0:
                if not ended:
                    ended, output = _read_for(process, min(GROUP_POLL, remaining))
                elif _group_alive(process.pid):
                    time.sleep(min(GROUP_POLL, remaining))
                else:
                    break
            signal_group(process.pid, signal.SIGKILL)
            if not ended:
                _, output = _read_for(process, GROUP_POLL)
            return Completed(None, output, stalls)
        finally:
            stop_group(process)


def _read_for(process: subprocess.Popen[str], timeout: float) -> tuple[bool, str]:
    """Waits up to `timeout` seconds for a process to exit and its captured stdout to end.

    Returns whether both happened and what the process has written so far: communicate keeps what
    it read across calls that time out, and hands it to TimeoutExpired as bytes.
    """
    try:
        output, _ = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        partial = cast(bytes | str | None, error.output)
        if isinstance(partial, bytes):
            return False, partial.decode(errors="replace")
        return False, partial or ""
    return True, output or ""


def _group_alive(pgid: int) -> bool:
    """Whether any process of a group is left, counting the ones the runner may not signal."""
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


class Deadline(Protocol):
    """When run_checked stops a command that is still running."""

    def next_check(self) -> float:
        """How many seconds to wait for the command before asking `expired` again."""
        ...

    def expired(self) -> bool: ...

    def describe(self) -> str:
        """How long the command had, for the error once the deadline expired, such as
        `after 60s`."""
        ...


class Timeout:
    """A fixed deadline, `seconds` after it was made."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self.deadline = time.monotonic() + seconds

    def next_check(self) -> float:
        return max(0.0, self.deadline - time.monotonic())

    def expired(self) -> bool:
        return time.monotonic() >= self.deadline

    def describe(self) -> str:
        return f"after {self.seconds}s"


def run_checked(
    command: list[str],
    *,
    timeout: float = 60,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
    deadline: Deadline | None = None,
) -> str:
    """Runs a command to completion and returns its stdout, raising RunnerError on failure.

    The command runs in a process group of its own. Once `deadline` expires, by default `timeout`
    seconds after it started, or the runner is interrupted, the whole group is killed and its
    pipes are not read any further, so a process the command left behind cannot hold the runner.
    """
    deadline = deadline or Timeout(timeout)
    try:
        process = subprocess.Popen(
            command,
            stdin=None if input_text is None else subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            start_new_session=True,
        )
    except OSError as error:
        raise RunnerError(f"could not run {shlex.join(command)}: {error}") from error
    with process:
        try:
            # communicate takes the input only on its first call.
            pending_input = input_text
            while True:
                try:
                    stdout, stderr = process.communicate(
                        pending_input, timeout=deadline.next_check()
                    )
                    break
                except subprocess.TimeoutExpired as error:
                    pending_input = None
                    if deadline.expired():
                        raise RunnerError(
                            f"timed out {deadline.describe()}: {shlex.join(command)}"
                        ) from error
        except BaseException:
            signal_group(process.pid, signal.SIGKILL)
            _ = process.wait()
            raise
    if process.returncode != 0:
        detail = stderr.strip() or stdout.strip()
        raise RunnerError(f"exited {process.returncode}: {shlex.join(command)}\n{detail}")
    return stdout


# How many lines of a failed cell's log the closing summary repeats.
FAILURE_LINES = 20


@dataclass(frozen=True)
class Failure:
    """A failed cell, or a server that did not stop cleanly, with the lines that say why."""

    name: str
    details: list[str]


def failure_details(log: str, limit: int = FAILURE_LINES) -> list[str]:
    """The last `limit` lines of a failed cell's log that are not passing or skipped interop
    scenarios: its `fail` lines, browser errors, timeouts, and anything a crashing client
    printed."""
    lines = [
        line for line in log.splitlines() if line.strip() and not line.startswith(("ok ", "skip "))
    ]
    return lines[-limit:]


def failure_summary(failures: list[Failure]) -> str:
    """The closing report of failed cells and why each failed. It comes last, so it survives a
    log truncated to its final lines, as CI and Nix print them."""
    lines: list[str] = []
    for failure in failures:
        lines.append(f"failed: {failure.name}")
        lines += [f"    {detail}" for detail in failure.details]
    return "\n".join(lines)


# --- scenario exemptions ---------------------------------------------------------------------


@dataclass(frozen=True)
class ScenarioExemption:
    """A scenario that one runtime may skip without `--may-skip`, because it cannot run it yet: as
    a server, as a client, or as either when `role` is None. It exempts nothing else: any other
    skip, and the same skip by another runtime or in the other role, still fails the run. Runs
    report every exempt skip, so none passes silently."""

    runtime: str
    scenario: str
    reason: str
    role: str | None = None

    @property
    def who(self) -> str:
        """The runtime the exemption covers, and in which role, such as `erlang servers`."""
        return f"{self.runtime} {self.role}s" if self.role is not None else self.runtime

    @property
    def what(self) -> str:
        """What may be skipped."""
        return self.scenario

    def covers(self, client: str | None, server: str | None) -> bool:
        """Whether the exemption covers a cell with this client and server."""
        if self.role == "client":
            return client == self.runtime
        if self.role == "server":
            return server == self.runtime
        return self.runtime in (client, server)


# The scenarios runtimes may skip. Delete an entry once its runtime runs the scenario, and the
# skip fails again.
SCENARIO_EXEMPTIONS = (
    ScenarioExemption(
        "erlang",
        "editions",
        "gpb cannot represent editions files, so the Erlang runtime cannot generate code for "
        "EditionsEcho: its server leaves the scenario out of its readiness line and its client "
        "skips it (#1111)",
    ),
    ScenarioExemption(
        "nim",
        "validation",
        "there is no protovalidate for Nim, so its server cannot check requests and leaves the "
        "scenario out of its readiness line",
        role="server",
    ),
)


def scenario_exemption(
    scenario: str, client: str | None = None, server: str | None = None
) -> ScenarioExemption | None:
    """The exemption that lets a cell with this client and server, either of which may be
    unknown, skip SCENARIO."""
    for exemption in SCENARIO_EXEMPTIONS:
        if exemption.scenario == scenario and exemption.covers(client, server):
            return exemption
    return None


@dataclass(frozen=True)
class PortExemption:
    """Ports that one runtime's server may leave out of its readiness line without `--may-skip`,
    because it cannot serve what they are for yet: the cells that need one of them, and no other
    port that is missing, are skipped. As for scenarios, runs report every exempt skip."""

    runtime: str
    ports: frozenset[str]
    reason: str

    @property
    def who(self) -> str:
        """The runtime the exemption covers, as a server."""
        return f"{self.runtime} servers"

    @property
    def what(self) -> str:
        """What may be skipped."""
        return f"cells over {' and '.join(sorted(self.ports))}"


# The ports servers may leave out. Delete an entry once its runtime serves them, and the skipped
# cells fail again.
PORT_EXEMPTIONS = (
    PortExemption(
        "nim",
        frozenset({"http2", "http3"}),
        "trevrpc-ffi, which the Nim runtime is on, has no hook for HTTP requests that are no "
        "calls, so its server cannot serve the interop page",
    ),
)


def port_exemption(server: str | None, missing: Collection[str]) -> PortExemption | None:
    """The exemption that lets a cell with this server be skipped for all of its MISSING ports."""
    for exemption in PORT_EXEMPTIONS:
        if exemption.runtime == server and missing and exemption.ports.issuperset(missing):
            return exemption
    return None


# --- compression -----------------------------------------------------------------------------

# The golden vector holding the interop dictionary, which every interop server and compressing
# client holds for the Echo messages.
DICTIONARY_ENTRY = "dict.d1.dictionary = "


def write_vectors_dictionary(vectors: str, origin: str, directory: Path) -> Path:
    """Writes the interop dictionary from the text of the compression golden vectors, read from
    ORIGIN, to DIRECTORY and returns its path."""
    for line in vectors.splitlines():
        if line.startswith(DICTIONARY_ENTRY):
            path = directory / "interop.dict"
            _ = path.write_bytes(bytes.fromhex(line.removeprefix(DICTIONARY_ENTRY)))
            return path
    raise RunnerError(f"{origin} has no {DICTIONARY_ENTRY.strip(' =')}")


# --- certificates ----------------------------------------------------------------------------


@dataclass(frozen=True)
class Certificate:
    """A server certificate and its key, and the CA that issued it, which clients trust."""

    cert: Path
    key: Path
    ca: Path

    def der(self) -> bytes:
        """The server certificate, DER-encoded."""
        return ssl.PEM_cert_to_DER_cert(self.cert.read_text(encoding="ascii"))

    def ca_der(self) -> bytes:
        """The CA certificate, DER-encoded."""
        return ssl.PEM_cert_to_DER_cert(self.ca.read_text(encoding="ascii"))


def generate_certificate(directory: Path, addresses: tuple[str, ...] = ()) -> Certificate:
    """Writes an ECDSA P-256 CA and a server certificate it issues for localhost, 127.0.0.1 and
    `addresses`, such as an Android emulator's alias for the host, both valid 10 days.

    Clients trust the CA rather than the server certificate itself: rustls rejects a CA
    certificate as a server's identity, and swift-certificates rejects a self-signed certificate
    that is not a CA as a trust root."""
    directory.mkdir(parents=True, exist_ok=True)
    certificate = Certificate(directory / "cert.pem", directory / "key.pem", directory / "ca.pem")
    ca_key, request, extensions = (
        directory / "ca.key",
        directory / "cert.csr",
        directory / "cert.ext",
    )
    names = ",".join(["DNS:localhost", "IP:127.0.0.1", *(f"IP:{address}" for address in addresses)])
    lines = [
        f"subjectAltName={names}",
        "basicConstraints=critical,CA:FALSE",
        "keyUsage=critical,digitalSignature",
        "extendedKeyUsage=serverAuth",
    ]
    _ = extensions.write_text("\n".join(lines) + "\n", encoding="utf-8")
    curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    _ = run_checked(
        [
            "openssl", "req", "-x509", *curve, "-days", "10", "-subj", "/CN=TrevRPC interop CA",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout", str(ca_key), "-out", str(certificate.ca),
        ]
    )  # fmt: skip
    _ = run_checked(
        [
            "openssl", "req", "-new", *curve, "-subj", "/CN=localhost",
            "-keyout", str(certificate.key), "-out", str(request),
        ]
    )  # fmt: skip
    _ = run_checked(
        [
            "openssl", "x509", "-req", "-in", str(request), "-days", "10",
            "-CA", str(certificate.ca), "-CAkey", str(ca_key), "-CAcreateserial",
            "-extfile", str(extensions), "-out", str(certificate.cert),
        ]
    )  # fmt: skip
    return certificate


# --- servers ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Readiness:
    """What a server's readiness line reports: the ports of the transports it serves, and the
    scenarios it supports, or None when it supports every scenario."""

    ports: dict[str, int]
    scenarios: list[str] | None


def parse_readiness(line: str) -> Readiness:
    """Parses a server's readiness line, such as `{"native":N,"qmux":N,...}`. A server that
    serves only some transports leaves the others' ports out, and one that supports only some
    scenarios lists them under `scenarios`."""
    try:
        value = cast(object, json.loads(line))
    except json.JSONDecodeError as error:
        raise RunnerError(f"server readiness line is not JSON: {line!r}") from error
    if not isinstance(value, dict):
        raise RunnerError(f"server readiness line is not a JSON object of ports: {line!r}")
    fields = dict(cast(dict[str, object], value))
    scenarios: list[str] | None = None
    if "scenarios" in fields:
        listed = fields.pop("scenarios")
        if not isinstance(listed, list) or not all(
            isinstance(name, str) and name for name in cast(list[object], listed)
        ):
            raise RunnerError(f"server readiness line has invalid scenarios: {line!r}")
        scenarios = cast(list[str], listed)
    if not fields:
        raise RunnerError(f"server readiness line reports no port: {line!r}")
    ports: dict[str, int] = {}
    for name, port in fields.items():
        if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
            raise RunnerError(f"server readiness line has an invalid {name!r} port: {line!r}")
        ports[name] = port
    return Readiness(ports, scenarios)


class Service:
    """A running command that prints one JSON line once it is ready and runs until its stdin
    reaches EOF, such as an interop server. Its stderr lands in `log`, and `line` is what it
    printed."""

    kind: str
    name: str
    log: Path
    line: str
    process: subprocess.Popen[str]

    def __init__(
        self,
        kind: str,
        name: str,
        argv: list[str],
        log: Path,
        timeout: float,
        reports: str = "that it is ready",
    ) -> None:
        """Starts ARGV and waits up to TIMEOUT seconds for its line; `reports` says what the line
        reports, for the error when it does not come."""
        self.kind = kind
        self.name = name
        self.log = log
        with self.log.open("w", encoding="utf-8") as stderr:
            try:
                self.process = subprocess.Popen(
                    argv,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=stderr,
                    text=True,
                    start_new_session=True,
                )
            except OSError as error:
                raise RunnerError(f"could not start {kind} {shlex.join(argv)}: {error}") from error
        # A thread reads the line, then drains stdout so the command never blocks on it.
        lines: queue.Queue[str] = queue.Queue()
        stdout = cast(IO[str], self.process.stdout)
        threading.Thread(target=_drain, args=(stdout, lines), daemon=True).start()
        try:
            try:
                line = lines.get(timeout=timeout).strip()
            except queue.Empty:
                raise RunnerError(
                    f"{kind} {name} did not report {reports} within {timeout:g}s" + self._log_tail()
                ) from None
            if not line:
                status = self.process.wait(timeout=timeout)
                raise RunnerError(
                    f"{kind} {name} exited with {status} before reporting {reports}"
                    + self._log_tail()
                )
        except BaseException:
            _ = self.stop()
            raise
        self.line = line

    def stop(self, timeout: float | None = None) -> str | None:
        """Closes stdin and waits for the command to exit, by default for SHUTDOWN_TIMEOUT.
        After that, it sends SIGQUIT, on which a Go server logs every goroutine's stack, and
        kills the command DUMP_GRACE later.

        Returns a description of the problem unless the command exited cleanly by itself.
        """
        timeout = SHUTDOWN_TIMEOUT if timeout is None else timeout
        if self.process.stdin is not None:
            with contextlib.suppress(OSError):
                self.process.stdin.close()
        problem = None
        try:
            status = self.process.wait(timeout=timeout)
            if status != 0:
                problem = f"{self.kind} {self.name} exited with {status}; see {self.log}"
        except subprocess.TimeoutExpired:
            problem = (
                f"{self.kind} {self.name} did not exit within {timeout:g}s; "
                "sent SIGQUIT and killed it"
            )
            with contextlib.suppress(ProcessLookupError):
                os.kill(self.process.pid, signal.SIGQUIT)
            with contextlib.suppress(subprocess.TimeoutExpired):
                _ = self.process.wait(timeout=DUMP_GRACE)
            stop_group(self.process, grace=0)
        return problem

    def log_size(self) -> int:
        """How many bytes the command has logged so far, for log_since."""
        try:
            return self.log.stat().st_size
        except OSError:
            return 0

    def log_since(self, offset: int) -> list[str]:
        """The non-empty lines the command logged after log_size returned OFFSET."""
        try:
            with self.log.open("rb") as log:
                _ = log.seek(offset)
                text = log.read().decode("utf-8", errors="replace")
        except OSError:
            return []
        return [line for line in text.splitlines() if line.strip()]

    def _log_tail(self) -> str:
        lines = self.log.read_text(encoding="utf-8", errors="replace").splitlines()
        return "; log:\n" + "\n".join(lines[-40:]) if lines else ""


class Server(Service):
    """A running `CMD server --cert --key ARG...`, which prints its ports as one JSON line and
    runs until its stdin reaches EOF.

    Its ports land in OUT/server-NAME.ports and its stderr in OUT/server-NAME.log.
    """

    ports: dict[str, int]
    # The scenarios the server supports, or None for every scenario.
    scenarios: list[str] | None

    def __init__(
        self,
        name: str,
        command: list[str],
        certificate: Certificate,
        out: Path,
        arguments: list[str] | None = None,
    ) -> None:
        argv = [
            *command,
            "server",
            "--cert",
            str(certificate.cert),
            "--key",
            str(certificate.key),
            *(arguments or []),
        ]
        super().__init__(
            "server", name, argv, out / f"server-{name}.log", SERVER_TIMEOUT, "its ports"
        )
        try:
            readiness = parse_readiness(self.line)
        except BaseException:
            _ = self.stop()
            raise
        self.ports = readiness.ports
        self.scenarios = readiness.scenarios
        _ = (out / f"server-{name}.ports").write_text(self.line + "\n", encoding="utf-8")

    def port(self, name: str) -> int:
        try:
            return self.ports[name]
        except KeyError:
            raise RunnerError(f"server {self.name} did not report a {name!r} port") from None

    def missing(self, *names: str) -> list[str]:
        """The transports among `names` the server does not serve."""
        return [name for name in names if name not in self.ports]


def server_details(server: Server, offset: int, limit: int = FAILURE_LINES) -> list[str]:
    """The last `limit` lines the server logged while a cell ran, from the log_size OFFSET
    taken before it, to add to the cell's failure."""
    return [f"server {server.name}: {line}" for line in server.log_since(offset)[-limit:]]


def stop_server(server: Service, timeout: float | None = None) -> Failure | None:
    """Stops the server, or another service, waiting up to `timeout` (by default
    SHUTDOWN_TIMEOUT). Unless it exited cleanly by itself, it prints why and the end of its log,
    which holds a Go server's goroutines if it hung, and returns the failure, with the last lines
    of the log, for the closing summary."""
    problem = server.stop(timeout)
    if problem is None:
        return None
    lines = server.log_since(0)
    print(problem, file=sys.stderr)
    if lines:
        print(f"--- {server.log}, at most its last {SERVER_LOG_LINES} lines", file=sys.stderr)
        print("\n".join(lines[-SERVER_LOG_LINES:]), file=sys.stderr)
        print(f"--- end of {server.log}", file=sys.stderr, flush=True)
    return Failure(f"{server.kind}-{server.name}", [problem, *lines[-FAILURE_LINES:]])


def _drain(stdout: IO[str], lines: queue.Queue[str]) -> None:
    with stdout:
        lines.put(stdout.readline())
        for _ in stdout:
            pass
