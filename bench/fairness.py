#!/usr/bin/env python3
"""Measures how flows with different congestion controllers share a link; see README.md.

    fairness.py --binary CMD [--links LIST] [--flows LIST] [--duration SECONDS]
                [--warmup SECONDS] [--repeat N] [--out DIR]

Each run starts one bulk download per flow, from a server of its own, so that the servers'
controllers fill the same queue, next to a probe: one worker of small unary calls, whose latency is
the link's round trip plus that queue. Linux only: the link is emulated as `run.py --netem` does.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import os
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

# The shared harness and the modules next to this script, which `python3 -I` leaves out; appended,
# so that they never shadow the standard library.
sys.path.append(str(Path(__file__).resolve().parent))
sys.path.append(str(Path(__file__).resolve().parents[1] / "interop"))

import netem
import run
from harness import (
    Certificate,
    RunnerError,
    Server,
    comma_list,
    command_line,
    generate_certificate,
    parse_with_defaults,
    run_with_deadline,
)

# Every link's round trip, in seconds.
ROUND_TRIP = 0.040
# How long a client may take past its window, in seconds.
GRACE = 60.0
# A bulk flow's calls: this many responses of this many bytes each. They are short because the
# client drops what a call received if the call still runs STRAGGLER_GRACE after the window, without
# an error, which would take from the slower flow's share.
CALL_MESSAGES = 100
MESSAGE_BYTES = 1024
# STRAGGLER_GRACE of trevrpc-interop-rust's bench.rs, in seconds.
STRAGGLER_GRACE = 10.0
# The fewest calls a bulk flow has in flight.
MIN_WORKERS = 8


@dataclass(frozen=True)
class Link:
    """A bottleneck: the rate downloads share, in Mbit/s, and how much its queue holds, in
    bandwidth-delay products."""

    mbit: int
    queue: float

    @property
    def product(self) -> float:
        """The bandwidth-delay product, in bytes."""
        return self.mbit * 1e6 * ROUND_TRIP / 8

    @property
    def workers(self) -> int:
        """How many calls a bulk flow has in flight: half as much again as fills the link and its
        queue, so that a flow alone can fill both, and little more, so that a slow flow's calls
        still end in time."""
        room = self.product * (1 + self.queue)
        return max(MIN_WORKERS, math.ceil(1.5 * room / (CALL_MESSAGES * MESSAGE_BYTES)))

    @property
    def profile(self) -> str:
        """The link as a netem profile. netem's `limit` also counts the packets that it delays, half
        a bandwidth-delay product each way. Uploads carry little but acknowledgements, so their
        direction never fills."""
        frames = self.product / netem.FRAME_BYTES
        return (
            f"delay {ROUND_TRIP / 2 * 1000:g}ms up rate 100mbit limit 100000"
            f" down rate {self.mbit}mbit limit {round(frames * (0.5 + self.queue))}"
        )


LINKS = {
    "50mbit-0.5bdp": Link(50, 0.5),
    "50mbit-1bdp": Link(50, 1),
    "50mbit-5bdp": Link(50, 5),
    "10mbit-1bdp": Link(10, 1),
    "10mbit-10bdp": Link(10, 10),
}


@dataclass(frozen=True)
class Flow:
    """What a flow's ends run: the transport, and the congestion controller of their QUIC."""

    transport: str
    control: str


# The probe's own few packets need no other controller than the default.
PROBE = Flow("quic", "cubic")
FLOWS = {
    "cubic": Flow("quic", "cubic"),
    "bbr3": Flow("quic", "bbr3"),
    # The kernel's TCP, under QMux: Cubic, unless net.ipv4.tcp_congestion_control says otherwise.
    "tcp": Flow("tcp", "cubic"),
}
# The flows that run together: each alone, then against its own kind and the others.
DEFAULT_FLOWS = (
    "cubic", "bbr3", "tcp",
    "cubic+cubic", "bbr3+bbr3", "bbr3+cubic", "bbr3+tcp", "cubic+tcp",
)  # fmt: skip


@dataclass(frozen=True)
class Outcome:
    """One run: each flow's payload rate in Mbit/s, and the probe's latencies in ms."""

    rates: tuple[float, ...]
    p50: float
    p99: float

    @property
    def share(self) -> float:
        """The first flow's share of what all of them carried, in percent."""
        return 100 * self.rates[0] / sum(self.rates)


def flows(value: str) -> list[tuple[str, ...]]:
    """Parses flows that run together, such as `cubic,bbr3+cubic`, as an argparse type."""
    groups = [tuple(group.split("+")) for group in comma_list(value)]
    if unknown := {name for group in groups for name in group} - set(FLOWS):
        raise argparse.ArgumentTypeError(f"unknown flows: {', '.join(sorted(unknown))}")
    return groups


def links(value: str) -> list[str]:
    """Parses the names of links, as an argparse type."""
    names = comma_list(value)
    if unknown := set(names) - set(LINKS):
        raise argparse.ArgumentTypeError(f"unknown links: {', '.join(sorted(unknown))}")
    return names


# The probe: one small call after another.
PROBE_LOAD = ("--scenario", "unary", "--size", "64", "--concurrency", "1")


def bulk_load(workers: int) -> list[str]:
    """The load of a bulk flow with `workers` calls in flight."""
    return [
        "--scenario", "server-stream", "--size", str(MESSAGE_BYTES),
        "--messages", str(CALL_MESSAGES), "--concurrency", str(workers),
    ]  # fmt: skip


def client_command(
    binary: list[str],
    flow: Flow,
    server: Server,
    certificate: Certificate,
    load: Sequence[str],
) -> list[str]:
    """The bench client of a flow, with the flags of what it does."""
    return [
        *binary, "bench",
        "--addr", f"127.0.0.1:{server.port('native')}",
        "--tcp-addr", f"127.0.0.1:{server.port('qmux')}",
        "--ca", str(certificate.ca), "--server-name", "localhost",
        "--transport", flow.transport, "--congestion-control", flow.control,
        *load,
    ]  # fmt: skip


def measure(command: list[str], log: Path, until: float, deadline: float) -> run.Result:
    """Runs a bench client, logging to `log`, and returns its result. Its window ends `until`
    seconds after it connected, and it is stopped after `deadline`.

    It fails if the client may have cut off a call, whose messages the result then lacks. The client
    exits once every call ended, so one that exits sooner cut none off, however slow its calls
    were: a flow that gets little of the link is a result, not a failure."""
    started = time.monotonic()
    with log.open("w", encoding="utf-8") as stderr:
        completed = run_with_deadline(command, deadline, stdout=subprocess.PIPE, stderr=stderr)
    elapsed = time.monotonic() - started
    if completed.returncode is None:
        raise RunnerError(f"timed out after {deadline:g}s (see {log})")
    if completed.returncode != 0:
        raise RunnerError(f"exited {completed.returncode} (see {log})")
    try:
        result = run.parse_result("rust", "rust", completed.stdout.strip())
    except ValueError as error:
        raise RunnerError(f"printed an invalid result ({error}): {completed.stdout}") from error
    if result.errors != 0 or result.msgs == 0:
        raise RunnerError(f"reported errors or no messages: {completed.stdout.strip()}")
    if elapsed >= until + STRAGGLER_GRACE:
        raise RunnerError(f"may have cut off calls that took too long: {completed.stdout.strip()}")
    return result


def stop(server: Server) -> None:
    """Stops a server, which has to exit cleanly."""
    if (failure := server.stop()) is not None:
        raise RunnerError(f"server {server.name}: {failure}")


def outcome(results: Sequence[run.Result]) -> Outcome:
    """What the bulk flows and, last, the probe measured."""
    *bulk, probe = results
    if probe.p50_us is None or probe.p99_us is None:
        raise RunnerError("the probe has no latencies")
    return Outcome(
        tuple(result.bytes_per_sec * 8 / 1e6 for result in bulk),
        probe.p50_us / 1000,
        probe.p99_us / 1000,
    )


def summary(outcomes: Iterable[tuple[str, tuple[str, ...], Sequence[Outcome]]]) -> str:
    """A table with a row for each link and group of flows, of medians over its runs, with the
    range of the first flow's share."""
    rows = [["link", "flows", "Mbit/s", "share%", "range", "p50ms", "p99ms"]]
    for link, group, runs in outcomes:
        shares = [one.share for one in runs]
        rates = zip(*(one.rates for one in runs), strict=True)
        rows.append([
            link,
            "+".join(group),
            " + ".join(f"{statistics.median(rate):.1f}" for rate in rates),
            f"{statistics.median(shares):.0f}" if len(group) > 1 else "-",
            f"{min(shares):.0f}-{max(shares):.0f}" if len(group) > 1 else "-",
            f"{statistics.median(one.p50 for one in runs):.0f}",
            f"{statistics.median(one.p99 for one in runs):.0f}",
        ])  # fmt: skip
    widths = [max(len(row[column]) for row in rows) for column in range(len(rows[0]))]
    return "".join(
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        + "\n"
        for row in rows
    )


class Runner:
    """Runs groups of flows over the namespace's emulated link."""

    def __init__(self, args: argparse.Namespace, work: Path, out: Path) -> None:
        self.binary: list[str] = args.binary
        duration: float = args.duration
        warmup: float = args.warmup
        self.window = ["--duration", f"{duration:g}", "--warmup", f"{warmup:g}"]
        self.until = warmup + duration
        self.out = out
        self.certificate = generate_certificate(work)
        self.link = netem.Link()

    def run_once(self, link: str, group: tuple[str, ...], cell: str) -> Outcome:
        """Runs the group's flows and the probe at once, and returns what they measured."""
        members = [*(FLOWS[name] for name in group), PROBE]
        with contextlib.ExitStack() as stack:
            servers: list[Server] = []
            for index, flow in enumerate(members):
                name = f"{cell}-{index}"
                arguments = ["--congestion-control", flow.control]
                server = Server(name, self.binary, self.certificate, self.out, arguments)
                _ = stack.callback(stop, server)
                servers.append(server)
            self.link.serve(port for server in servers for port in server.ports.values())
            bulk = bulk_load(LINKS[link].workers)
            commands = [
                client_command(
                    self.binary,
                    flow,
                    server,
                    self.certificate,
                    [*(PROBE_LOAD if flow is PROBE else bulk), *self.window],
                )
                for flow, server in zip(members, servers, strict=True)
            ]
            with (
                self.link.impairments(LINKS[link].profile, self.until),
                ThreadPoolExecutor(len(commands)) as pool,
            ):
                pending = [
                    pool.submit(
                        measure,
                        command,
                        self.out / f"{cell}-{index}.log",
                        self.until,
                        self.until + GRACE,
                    )
                    for index, command in enumerate(commands)
                ]
                results = [one.result() for one in pending]
        measured = outcome(results)
        record = {
            "link": link,
            "netem": LINKS[link].profile,
            "flows": group,
            "mbit_per_sec": measured.rates,
            "probe_p50_ms": measured.p50,
            "probe_p99_ms": measured.p99,
            "results": [result.record for result in results],
        }
        with (self.out / "results.jsonl").open("a", encoding="utf-8") as jsonl:
            _ = jsonl.write(json.dumps(record, separators=(",", ":")) + "\n")
        return measured


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="trevrpc-bench-fairness",
        description="Measures how flows with different congestion controllers share a link.",
    )
    _ = parser.add_argument(
        "--binary",
        type=command_line,
        metavar="CMD",
        help="the Rust interop executable (default: the packaged one)",
    )
    _ = parser.add_argument(
        "--links", type=links, default=list(LINKS), metavar="LIST", help=f"from {', '.join(LINKS)}"
    )
    _ = parser.add_argument(
        "--flows",
        type=flows,
        default=flows(",".join(DEFAULT_FLOWS)),
        metavar="LIST",
        help=f"what runs together, from {', '.join(FLOWS)}, such as bbr3+cubic "
        f"(default: {','.join(DEFAULT_FLOWS)})",
    )
    _ = parser.add_argument("--duration", type=run.seconds, default=30.0)
    _ = parser.add_argument("--warmup", type=run.seconds, default=5.0)
    _ = parser.add_argument("--repeat", type=run.positive_int, default=1, metavar="N")
    _ = parser.add_argument(
        "--out", type=Path, help="where results go (default: a new trevrpc-fairness.* in $TMPDIR)"
    )
    args = parse_with_defaults(parser, argv, ("binary",))
    if args.binary is None:
        parser.error("need --binary")
    return args


def execute(args: argparse.Namespace, work: Path, out: Path) -> str:
    """Runs every group of flows over every link, all of them once before any runs again, so that
    whatever else changes during a session changes for all of them. Returns the summary."""
    names: list[str] = args.links
    groups: list[tuple[str, ...]] = args.flows
    repeat: int = args.repeat
    runner = Runner(args, work, out)
    runner.link.configure([LINKS[name].profile for name in names])
    _ = (out / "results.jsonl").write_text("", encoding="utf-8")
    outcomes: dict[tuple[str, tuple[str, ...]], list[Outcome]] = {
        (link, group): [] for link in names for group in groups
    }
    for index in range(repeat):
        for (link, group), runs in outcomes.items():
            cell = f"{link}-{'+'.join(group)}-r{index + 1}"
            try:
                measured = runner.run_once(link, group, cell)
            except RunnerError as error:
                raise RunnerError(f"{cell}: {error}") from error
            runs.append(measured)
            rates = " + ".join(f"{rate:.1f}" for rate in measured.rates)
            print(f"{cell}: {rates} Mbit/s, probe p50 {measured.p50:.0f} ms", flush=True)
    return summary((link, group, runs) for (link, group), runs in outcomes.items())


def main(argv: list[str]) -> int:
    # parse_args consumes the package wrapper's defaults from the environment, and a runner
    # re-executed in a namespace needs them again.
    environment = dict(os.environ)
    args = parse_args(argv)
    try:
        if not netem.inside_namespace():
            netem.enter_namespace(Path(__file__).resolve(), argv, environment)
        out: Path = args.out or Path(tempfile.mkdtemp(prefix="trevrpc-fairness."))
        out.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="trevrpc-fairness-work.") as work:
            table = execute(args, Path(work), out)
    except RunnerError as error:
        print(f"trevrpc-bench-fairness: {error}", file=sys.stderr)
        return 1
    _ = sys.stdout.write("\n" + table)
    _ = (out / "summary.txt").write_text(table, encoding="utf-8")
    print(f"results in {out / 'results.jsonl'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
