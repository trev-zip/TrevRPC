"""Measures what a benchmark run costs its client and its server in CPU time and memory, from
outside the processes, by sampling /proc; see README.md's CPU and memory. Only Linux has /proc:
elsewhere, `available` is false and runs report no usage.

A sampler thread reads the process tree of the client and of the server, every process descended
from the one the runner started, every SAMPLE_INTERVAL seconds while the client runs. The client's
window is known only once it reports it, so the samples are kept, and `Sampler.window` reads the
CPU time each tree used between the window's start and end off them by linear interpolation.
"""

from __future__ import annotations

import itertools
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

# How often the sampler reads the trees, in seconds. A sample reads the stat of every process of
# both trees, and lists /proc to find new ones, so it costs about 0.4 ms of the runner's CPU time
# with 600 processes on the machine: less than half a percent of a core at this interval.
SAMPLE_INTERVAL = 0.1


@dataclass(frozen=True)
class Stat:
    """What /proc/PID/stat says about a process: its parent, when it started, in clock ticks
    since boot, which tells it from a later process with the same ID, the CPU time it has used,
    in seconds, and its resident set, in bytes."""

    ppid: int
    start: int
    user: float
    system: float
    rss: int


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
                ppid=int(fields[1]),
                start=int(fields[19]),
                user=int(fields[11]) / self.ticks,
                system=int(fields[12]) / self.ticks,
                rss=int(fields[21]) * self.page,
            )
        except IndexError, ValueError:
            return None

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


@dataclass(frozen=True)
class Sample:
    """A tree's state at `at`, by the wall clock: the CPU time its processes have used, counting
    the processes that have exited by what they had used when last seen, its resident set, and
    the sum of its processes' peak resident sets, when the tree's peaks are read."""

    at: float
    user: float
    system: float
    rss: int
    peak_rss: int | None


class Tree:
    """A process and its descendants, found by their parent process IDs. A process stays in the
    tree once it is in, even when its parent exits and it is reparented. A process that exits
    keeps counting the CPU time it had used when last seen, so the tree's CPU time never goes
    down; it misses what the process used after the sample before it exited."""

    root: int
    # Whether samples read the processes' peak resident sets, which costs a read of each one's
    # status on top of its stat.
    peaks: bool
    # The processes in the tree, with their last stat.
    members: dict[int, Stat]
    # The CPU time of the processes of the tree that exited.
    gone_user: float
    gone_system: float
    # The largest peak resident set each process of the tree had when last seen, exited or not.
    peak: dict[int, int]
    samples: list[Sample]
    # Whether a sample found the root, without which the tree says nothing.
    found: bool

    def __init__(self, root: int, peaks: bool = False) -> None:
        self.root = root
        self.peaks = peaks
        self.members = {}
        self.gone_user = 0.0
        self.gone_system = 0.0
        self.peak = {}
        self.samples = []
        self.found = False

    def sample(self, proc: Proc, at: float, new: dict[int, Stat]) -> None:
        """Reads the tree's processes at `at`. `new` holds the stat of every process that appeared
        since the last sample of any tree, among which the tree finds its new members."""
        for pid, last in list(self.members.items()):
            stat = proc.stat(pid)
            if stat is None or stat.start != last.start:
                del self.members[pid]
                self.gone_user += last.user
                self.gone_system += last.system
            else:
                self.members[pid] = stat
        # A new process may be the child of another new one, whichever was listed first.
        pending = {pid: stat for pid, stat in new.items() if pid not in self.members}
        while found := [
            pid for pid, stat in pending.items() if pid == self.root or stat.ppid in self.members
        ]:
            for pid in found:
                self.members[pid] = pending.pop(pid)
            self.found = True
        if self.peaks:
            for pid in self.members:
                if (peak := proc.peak_rss(pid)) is not None:
                    self.peak[pid] = max(peak, self.peak.get(pid, 0))
        self.samples.append(
            Sample(
                at=at,
                user=self.gone_user + sum(stat.user for stat in self.members.values()),
                system=self.gone_system + sum(stat.system for stat in self.members.values()),
                rss=sum(stat.rss for stat in self.members.values()),
                peak_rss=sum(self.peak.values()) if self.peaks else None,
            )
        )

    def window(self, start: float, end: float) -> Usage | None:
        """What the tree used between `start` and `end`, by the wall clock, or None if no sample
        found its root. CPU time is interpolated between the samples on either side of each end,
        and the window is cut to the samples' span: the first sample comes right after the
        process starts, before its window, and the last after it exits, after its window."""
        if not self.found or end <= start:
            return None
        user_start, system_start = cpu_at(self.samples, start)
        user_end, system_end = cpu_at(self.samples, end)
        inside = [sample for sample in self.samples if sample.at <= end]
        return Usage(
            user=user_end - user_start,
            system=system_end - system_start,
            seconds=end - start,
            rss=inside[-1].rss if inside else None,
            peak_rss=(
                self.samples[-1].peak_rss
                if self.peaks
                else max(sample.rss for sample in self.samples)
            ),
        )


def cpu_at(samples: list[Sample], at: float) -> tuple[float, float]:
    """The user and system CPU time the samples' tree had used at `at`, interpolated linearly
    between the samples on either side, or the first or last sample's outside their span."""
    if at <= samples[0].at:
        return samples[0].user, samples[0].system
    for before, after in itertools.pairwise(samples):
        if before.at <= at <= after.at:
            share = (at - before.at) / (after.at - before.at) if after.at > before.at else 1.0
            return (
                before.user + (after.user - before.user) * share,
                before.system + (after.system - before.system) * share,
            )
    return samples[-1].user, samples[-1].system


@dataclass(frozen=True)
class Usage:
    """What a tree used in a window: its user and system CPU time and the window's length, in
    seconds, and in bytes its resident set at the end of the window and its peak resident set
    over the run: the sum of its processes' peaks (VmHWM) for a tree whose peaks are read, and
    otherwise the largest resident set a sample saw, as a server's peak over its lifetime would
    only say which cell so far took the most."""

    user: float
    system: float
    seconds: float
    rss: int | None
    peak_rss: int | None

    @property
    def cpu(self) -> float:
        return self.user + self.system

    def per_msg(self, msgs: float) -> float | None:
        """The CPU time per message, in microseconds, or None when no message moved."""
        return self.cpu / msgs * 1e6 if msgs > 0 else None

    def record(self, msgs: float) -> dict[str, object]:
        """The usage as a result record's `client_usage` or `server_usage`: CPU time in seconds,
        per message moved in the window in microseconds, and as the share of one core it kept
        busy, and the resident sets in bytes."""
        record: dict[str, object] = {
            "user_s": round(self.user, 3),
            "system_s": round(self.system, 3),
            "cores": round(self.cpu / self.seconds, 3),
        }
        if (per_msg := self.per_msg(msgs)) is not None:
            record["cpu_us_per_msg"] = round(per_msg, 3)
        if self.rss is not None:
            record["rss_bytes"] = self.rss
        if self.peak_rss is not None:
            record["peak_rss_bytes"] = self.peak_rss
        return record


@dataclass
class Sampler:
    """Samples the server's tree, if any, from the start of the block, and the client's once
    `watch` names it, every SAMPLE_INTERVAL seconds until the block ends, then once more. Use it
    as a context manager around the client's run."""

    server: int | None
    proc: Proc = field(default_factory=Proc)
    interval: float = SAMPLE_INTERVAL
    clock: Callable[[], float] = time.time
    client: Tree | None = None
    server_tree: Tree | None = None
    # The processes seen in the last listing of /proc, which no tree needs to read again unless it
    # holds them.
    seen: set[int] = field(default_factory=set)
    lock: threading.Lock = field(default_factory=threading.Lock)
    stopped: threading.Event = field(default_factory=threading.Event)
    thread: threading.Thread | None = None

    def __enter__(self) -> Sampler:
        if self.server is not None:
            self.server_tree = Tree(self.server)
        self.sample()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stopped.set()
        if self.thread is not None:
            self.thread.join()
        self.sample()

    def watch(self, pid: int) -> None:
        """Starts sampling the client's tree, from the process the runner started."""
        with self.lock:
            self.client = Tree(pid, peaks=True)
            # The client, and anything it started already, may be in the last listing, which
            # the next sample then reads in full.
            self.seen = set()
        self.sample()

    def run(self) -> None:
        while not self.stopped.wait(self.interval):
            self.sample()

    def sample(self) -> None:
        with self.lock:
            trees = [tree for tree in (self.client, self.server_tree) if tree is not None]
            if not trees:
                return
            listing = self.proc.pids()
            new: dict[int, Stat] = {}
            for pid in listing - self.seen:
                if (stat := self.proc.stat(pid)) is not None:
                    new[pid] = stat
            self.seen = listing
            at = self.clock()
            for tree in trees:
                tree.sample(self.proc, at, new)

    def window(self, start: float, end: float) -> tuple[Usage | None, Usage | None]:
        """What the client's and the server's trees used between `start` and `end`."""
        with self.lock:
            return (
                None if self.client is None else self.client.window(start, end),
                None if self.server_tree is None else self.server_tree.window(start, end),
            )
