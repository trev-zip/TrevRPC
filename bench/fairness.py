#!/usr/bin/env python3
"""Measures how flows with different congestion controllers share a link; see README.md.

    fairness.py --binary CMD [--links LIST] [--flows LIST] [--duration SECONDS]
                [--warmup SECONDS] [--repeat N] [--out DIR]

Each run has one bulk download per flow, from a server of its own, so that the servers'
controllers fill the same queue, next to a probe: one worker of small unary calls, whose latency is
the link's round trip plus that queue. Flows can be many, start later than others, or have a longer
round trip. Linux only: the link is emulated as `run.py --netem` does.
"""

from __future__ import annotations

import argparse
import contextlib
import itertools
import json
import math
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import cast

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

# Every link's round trip, in seconds, unless a flow has one of its own, and the part of it that all
# flows have in common: the way down, through the bottleneck.
ROUND_TRIP = 0.040
DOWN_DELAY = ROUND_TRIP / 2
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
# Of more flows than this, each has less in flight, and shorter calls, but still enough to take
# this many times its equal share.
FEW_FLOWS = 3
# The fewest messages of a call.
MIN_CALL_MESSAGES = 10
# The intervals of the clients' timelines, and of the shares over time, in seconds.
TIMELINE_BUCKET = 1
SHARE_INTERVAL = 10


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

    def load(self, flows: int = 1, round_trip: float = ROUND_TRIP) -> tuple[int, int]:
        """How many calls a bulk flow has in flight when `flows` of them run, and how many messages
        each call has. Together they are half as much again as fills the link, for the longest
        `round_trip`, and its queue, so that a flow alone can fill both, and little more, so that a
        slow flow's calls still end in time. Of many flows, none needs to fill the link alone."""
        room = self.product * (round_trip / ROUND_TRIP + self.queue)
        part = min(1, FEW_FLOWS / flows)
        messages = max(MIN_CALL_MESSAGES, round(CALL_MESSAGES * part))
        return max(MIN_WORKERS, math.ceil(1.5 * room * part / (messages * MESSAGE_BYTES))), messages

    @property
    def profile(self) -> str:
        """The link as a netem profile. netem's `limit` also counts the packets that it delays, half
        a bandwidth-delay product each way. Uploads carry little but acknowledgements, so their
        direction never fills."""
        frames = self.product / netem.FRAME_BYTES
        return (
            f"delay {DOWN_DELAY * 1000:g}ms up rate 100mbit limit 100000"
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


@dataclass(frozen=True)
class Member:
    """Flows of one kind in a group, as `text` describes them: how many, their round trip and when
    they start, in seconds."""

    text: str
    kind: str
    count: int = 1
    round_trip: float = ROUND_TRIP
    start: float = 0

    @property
    def flow(self) -> Flow:
        return FLOWS[self.kind]


# What runs together. The shares are those of its first member.
Group = tuple[Member, ...]
MEMBER = re.compile(r"(?:(\d+)x)?([a-z][a-z0-9]*)(?:~(\d+)ms)?(?:@(\d+)s)?")


def member(text: str) -> Member:
    """Parses `[COUNTx]KIND[~ROUND_TRIPms][@STARTs]`, such as `5xbbr3` or `cubic~160ms@15s`."""
    match = MEMBER.fullmatch(text)
    if match is None:
        raise argparse.ArgumentTypeError(
            f"expected [COUNTx]KIND[~ROUND_TRIPms][@STARTs] instead of {text!r}"
        )
    count, kind, round_trip, start = cast(
        tuple[str | None, str, str | None, str | None], match.groups()
    )
    if kind not in FLOWS:
        raise argparse.ArgumentTypeError(f"unknown flow: {kind}")
    parsed = Member(
        text,
        kind,
        int(count or 1),
        int(round_trip) / 1000 if round_trip else ROUND_TRIP,
        int(start or 0),
    )
    if parsed.count < 1:
        raise argparse.ArgumentTypeError(f"no flows in {text!r}")
    if parsed.round_trip < DOWN_DELAY:
        raise argparse.ArgumentTypeError(f"a round trip takes at least {DOWN_DELAY * 1000:g} ms")
    return parsed


def label(group: Group) -> str:
    return "+".join(one.text for one in group)


# The flows that run together: each alone, then against its own kind and the others.
DEFAULT_FLOWS = (
    "cubic", "bbr3", "tcp",
    "cubic+cubic", "bbr3+bbr3", "bbr3+cubic", "bbr3+tcp", "cubic+tcp",
)  # fmt: skip


@dataclass(frozen=True)
class Outcome:
    """One run: each flow's payload rate in Mbit/s, the probe's latencies in ms, how many of the
    flows belong to the group's first member, and that member's share in each SHARE_INTERVAL of the
    window."""

    rates: tuple[float, ...]
    p50: float
    p99: float
    first: int = 1
    over_time: tuple[float, ...] = ()

    @property
    def share(self) -> float:
        """The first member's share of what all flows carried, in percent."""
        return 100 * sum(self.rates[: self.first]) / sum(self.rates)

    @property
    def least(self) -> float:
        """What the slowest flow carried, in percent of an equal share."""
        return 100 * min(self.rates) * len(self.rates) / sum(self.rates)


def flows(value: str) -> list[Group]:
    """Parses flows that run together, such as `cubic,5xbbr3+cubic@15s`, as an argparse type."""
    return [tuple(map(member, group.split("+"))) for group in comma_list(value)]


def links(value: str) -> list[str]:
    """Parses the names of links, as an argparse type."""
    names = comma_list(value)
    if unknown := set(names) - set(LINKS):
        raise argparse.ArgumentTypeError(f"unknown links: {', '.join(sorted(unknown))}")
    return names


# The probe: one small call after another.
PROBE_LOAD = ("--scenario", "unary", "--size", "64", "--concurrency", "1")


def bulk_load(workers: int, messages: int) -> list[str]:
    """The load of a bulk flow with `workers` calls of `messages` responses in flight."""
    return [
        "--scenario", "server-stream", "--size", str(MESSAGE_BYTES),
        "--messages", str(messages), "--concurrency", str(workers),
        "--timeline-ms", str(TIMELINE_BUCKET * 1000),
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


def measure(
    command: list[str], log: Path, until: float, deadline: float, start: float = 0
) -> run.Result:
    """Runs a bench client `start` seconds from now, logging to `log`, and returns its result. Its
    window ends `until` seconds after it connected, and it is stopped after `deadline`.

    It fails if the client may have cut off a call, whose messages the result then lacks. The client
    exits once every call ended, so one that exits sooner cut none off, however slow its calls
    were: a flow that gets little of the link is a result, not a failure."""
    time.sleep(start)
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


def timeline(result: run.Result) -> list[float]:
    """The messages a bulk flow delivered in each interval of its window."""
    recorded = result.record.get("timeline")
    counts = cast(dict[str, object], recorded).get("msgs") if isinstance(recorded, dict) else None
    if not isinstance(counts, list):
        raise RunnerError("a flow has no timeline")
    return [float(cast(float, count)) for count in cast(list[object], counts)]


def shares_over_time(timelines: Sequence[Sequence[float]], first: int) -> tuple[float, ...]:
    """The share of the first `first` flows in each SHARE_INTERVAL, in percent."""
    width = SHARE_INTERVAL // TIMELINE_BUCKET
    shares: list[float] = []
    for start in range(0, min(map(len, timelines)), width):
        delivered = [sum(counts[start : start + width]) for counts in timelines]
        shares.append(100 * sum(delivered[:first]) / (sum(delivered) or math.inf))
    return tuple(shares)


def outcome(results: Sequence[run.Result], group: Group) -> Outcome:
    """What the group's flows and, last, the probe measured."""
    *bulk, probe = results
    if probe.p50_us is None or probe.p99_us is None:
        raise RunnerError("the probe has no latencies")
    return Outcome(
        tuple(result.bytes_per_sec * 8 / 1e6 for result in bulk),
        probe.p50_us / 1000,
        probe.p99_us / 1000,
        group[0].count,
        shares_over_time([timeline(result) for result in bulk], group[0].count)
        if len(group) > 1
        else (),
    )


def member_rates(group: Group, rates: Sequence[float]) -> list[float]:
    """What the flows of each member carried together, from the rate of each flow."""
    ends = list(itertools.accumulate(one.count for one in group))
    return [sum(rates[end - one.count : end]) for one, end in zip(group, ends, strict=True)]


def summary(outcomes: Iterable[tuple[str, Group, Sequence[Outcome]]]) -> str:
    """A table with a row for each link and group of flows, of medians over its runs, with the
    range of the first member's share."""
    rows = [[
        "link", "flows", "Mbit/s", "share%", "range", "least%", "p50ms", "p99ms",
        f"share% per {SHARE_INTERVAL}s",
    ]]  # fmt: skip
    for link, group, runs in outcomes:
        shares = [one.share for one in runs]
        rates = zip(*(member_rates(group, one.rates) for one in runs), strict=True)
        over_time = zip(*(one.over_time for one in runs), strict=True)
        rows.append([
            link,
            label(group),
            " + ".join(f"{statistics.median(rate):.1f}" for rate in rates),
            f"{statistics.median(shares):.0f}" if len(group) > 1 else "-",
            f"{min(shares):.0f}-{max(shares):.0f}" if len(group) > 1 else "-",
            f"{statistics.median(one.least for one in runs):.0f}",
            f"{statistics.median(one.p50 for one in runs):.0f}",
            f"{statistics.median(one.p99 for one in runs):.0f}",
            " ".join(f"{statistics.median(share):.0f}" for share in over_time) or "-",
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
        self.duration = duration
        self.warmup = warmup
        self.out = out
        self.certificate = generate_certificate(work)
        self.link = netem.Link()

    def run_once(self, link: str, group: Group, cell: str) -> Outcome:
        """Runs the group's flows and the probe, and returns what they measured in the window they
        share, which starts after the warmup, and not before every flow has."""
        flows = [one for one in group for _ in range(one.count)]
        members = [*(one.flow for one in flows), PROBE]
        starts = [*(one.start for one in flows), 0]
        opens = max(self.warmup, *starts)
        until = opens + self.duration
        with contextlib.ExitStack() as stack:
            servers: list[Server] = []
            for index, flow in enumerate(members):
                name = f"{cell}-{index}"
                arguments = ["--congestion-control", flow.control]
                server = Server(name, self.binary, self.certificate, self.out, arguments)
                _ = stack.callback(stop, server)
                servers.append(server)
            self.link.serve(
                (port for server in servers for port in server.ports.values()),
                {
                    port: one.round_trip - DOWN_DELAY
                    for one, server in zip(flows, servers[:-1], strict=True)
                    if one.round_trip != ROUND_TRIP
                    for port in server.ports.values()
                },
            )
            round_trip = max(one.round_trip for one in group)
            bulk = bulk_load(*LINKS[link].load(len(flows), round_trip))
            commands = [
                client_command(
                    self.binary,
                    flow,
                    server,
                    self.certificate,
                    [
                        *(PROBE_LOAD if flow is PROBE else bulk),
                        "--duration",
                        f"{self.duration:g}",
                        "--warmup",
                        f"{opens - start:g}",
                    ],
                )
                for flow, server, start in zip(members, servers, starts, strict=True)
            ]
            with (
                self.link.impairments(LINKS[link].profile, until),
                ThreadPoolExecutor(len(commands)) as pool,
            ):
                pending = [
                    pool.submit(
                        measure,
                        command,
                        self.out / f"{cell}-{index}.log",
                        until - start,
                        until - start + GRACE,
                        start,
                    )
                    for index, (command, start) in enumerate(zip(commands, starts, strict=True))
                ]
                results = [one.result() for one in pending]
        measured = outcome(results, group)
        record = {
            "link": link,
            "netem": LINKS[link].profile,
            "flows": [one.text for one in group],
            "mbit_per_sec": measured.rates,
            "share": measured.share,
            "share_over_time": measured.over_time,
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
        help=f"what runs together, from {', '.join(FLOWS)}, such as bbr3+cubic, 5xbbr3+5xcubic, "
        "bbr3@15s+cubic, which starts BBRv3 15 s later, or bbr3~160ms+cubic, which gives it a "
        f"round trip of 160 ms (default: {','.join(DEFAULT_FLOWS)})",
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
    groups: list[Group] = args.flows
    repeat: int = args.repeat
    runner = Runner(args, work, out)
    runner.link.configure([LINKS[name].profile for name in names])
    _ = (out / "results.jsonl").write_text("", encoding="utf-8")
    outcomes: dict[tuple[str, Group], list[Outcome]] = {
        (link, group): [] for link in names for group in groups
    }
    for index in range(repeat):
        for (link, group), runs in outcomes.items():
            cell = f"{link}-{label(group)}-r{index + 1}"
            try:
                measured = runner.run_once(link, group, cell)
            except RunnerError as error:
                raise RunnerError(f"{cell}: {error}") from error
            runs.append(measured)
            rates = " + ".join(f"{rate:.1f}" for rate in member_rates(group, measured.rates))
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
