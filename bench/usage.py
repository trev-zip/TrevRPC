"""Measures what a benchmark run costs its client and its server in CPU time and memory, from
outside the processes, by sampling /proc; see README.md's CPU and memory. Only Linux has /proc:
elsewhere, `available` is false and runs report no usage.

A sampler thread reads the process tree of the client and of the server, every process descended
from the one the runner started, every SAMPLE_INTERVAL seconds while the client runs. The client's
window is known only once it reports it, so the samples are kept, and `Sampler.window` reads the
CPU time each tree used between the window's start and end off them by linear interpolation.

Each process has a role, from its command line (see `role`): a browser's processes by what they do,
and every other process as the `DRIVER`. A tree with a browser in it counts the browser's processes
only, and says what each role used; a browser lane's driver is Node, which runs Playwright and
serves the page, test harness rather than what the browser costs.
"""

from __future__ import annotations

import itertools
import os
import re
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path

# How often the sampler reads the trees, in seconds. A sample reads the stat of every process of
# both trees, and lists /proc to find new ones, so it costs about 0.4 ms of the runner's CPU time
# with 600 processes on the machine: less than half a percent of a core at this interval.
SAMPLE_INTERVAL = 0.1
# How long after a tree first sees a process its samples read the process's role again, in
# seconds: a forked process runs another program, and a Chromium zygote's child renames itself,
# within milliseconds of the fork, and command lines of browsers run to kilobytes.
ROLE_SETTLE = 2.0
# The role of every process that is not a browser's: a native client and its helpers, a server, or
# the driver of a browser lane.
DRIVER = "driver"
# The roles of a browser's processes, by Chromium's --type, or the type of a Firefox content
# process, where they differ from it.
CHROMIUM_TYPES = {"gpu-process": "gpu"}
CHROMIUM_UTILITIES = {"network.mojom.NetworkService": "network"}
FIREFOX_TYPES = {"tab": "renderer", "socket": "network"}
# The executables of a browser's main process, by their name.
BROWSER_EXECUTABLES = re.compile(r"chrom|headless_shell|firefox")


def role(argv: list[str]) -> str:
    """A process's role, from its command line: a Chromium child process by its --type (a
    `renderer`, `gpu`, `network` for the network service, any other utility as `utility`,
    `zygote` and so on), a Firefox content process by its type, the last argument (`renderer`
    for a tab, `network` for the socket process, `gpu`, `rdd` and so on), either's main process
    as `browser`, Chromium's crash handler as `crashpad`, and every other process as DRIVER."""
    if not argv:
        return DRIVER
    flags = dict(
        arg.removeprefix("--").split("=", 1) for arg in argv if arg.startswith("--") and "=" in arg
    )
    kind = flags.get("type")
    if kind == "utility":
        return CHROMIUM_UTILITIES.get(flags.get("utility-sub-type", ""), "utility")
    if kind is not None:
        return CHROMIUM_TYPES.get(kind, kind)
    if "-contentproc" in argv:
        return FIREFOX_TYPES.get(argv[-1], argv[-1])
    name = Path(argv[0]).name
    if "crashpad" in name:
        return "crashpad"
    return "browser" if BROWSER_EXECUTABLES.search(name) else DRIVER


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


@dataclass(frozen=True)
class Part:
    """What the processes of one role of a tree had used at a sample: their CPU time, counting
    those that exited by what they had used when last seen, their resident set, and the sum of
    their peak resident sets, when the tree's peaks are read."""

    user: float
    system: float
    rss: int
    peak_rss: int | None


@dataclass(frozen=True)
class Sample:
    """A tree's state at `at`, by the wall clock, by the role of its processes."""

    at: float
    roles: Mapping[str, Part]

    @property
    def user(self) -> float:
        """The user CPU time of every role."""
        return sum(part.user for part in self.roles.values())

    @property
    def system(self) -> float:
        """The system CPU time of every role."""
        return sum(part.system for part in self.roles.values())


class Tree:
    """A process and its descendants, found by their parent process IDs. A process stays in the
    tree once it is in, even when its parent exits and it is reparented. A process that exits
    keeps counting the CPU time it had used when last seen, so the tree's CPU time never goes
    down; it misses what the process used after the sample before it exited.

    Samples read a process's role again (see `role`) for ROLE_SETTLE seconds after the tree first
    sees it: a new process starts with its parent's command line until it runs another program,
    or until a Chromium zygote's child renames itself. The CPU time it used before it changed
    roles stays with the role it had, so that no role's CPU time goes down."""

    root: int
    # Whether samples read the processes' peak resident sets, which costs a read of each one's
    # status on top of its stat.
    peaks: bool
    # The processes in the tree, with their last stat and role, and the user and system CPU time
    # they had used when they took that role.
    members: dict[int, Stat]
    roles: dict[int, str]
    offsets: dict[int, tuple[float, float]]
    # When the tree first saw each process, by the wall clock.
    seen: dict[int, float]
    # The CPU time of the processes of the tree that exited, by their last role.
    gone: dict[str, tuple[float, float]]
    # The largest peak resident set each process of the tree had when last seen, exited or not,
    # with its last role.
    peak: dict[int, tuple[str, int]]
    samples: list[Sample]
    # Whether a sample found the root, without which the tree says nothing.
    found: bool

    def __init__(self, root: int, peaks: bool = False) -> None:
        self.root = root
        self.peaks = peaks
        self.members = {}
        self.roles = {}
        self.offsets = {}
        self.seen = {}
        self.gone = {}
        self.peak = {}
        self.samples = []
        self.found = False

    def sample(self, proc: Proc, at: float, new: dict[int, Stat]) -> None:
        """Reads the tree's processes at `at`. `new` holds the stat of every process that appeared
        since the last sample of any tree, among which the tree finds its new members."""
        previous = dict(self.members)
        for pid, last in previous.items():
            stat = proc.stat(pid)
            if stat is None or stat.start != last.start:
                self.leave(pid, last)
                del self.members[pid], self.roles[pid], self.offsets[pid], self.seen[pid]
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
        for pid, stat in self.members.items():
            settled = at - self.seen.setdefault(pid, at) > ROLE_SETTLE
            argv = None if settled else proc.cmdline(pid)
            now = DRIVER if argv is None else role(argv)
            if pid not in self.roles:
                self.roles[pid], self.offsets[pid] = now, (0.0, 0.0)
            elif argv is not None and now != self.roles[pid]:
                # What it used up to the last sample stays with its old role.
                last = previous.get(pid, stat)
                self.leave(pid, last)
                self.roles[pid], self.offsets[pid] = now, (last.user, last.system)
            if self.peaks and (peak := proc.peak_rss(pid)) is not None:
                self.peak[pid] = (self.roles[pid], max(peak, self.peak.get(pid, ("", 0))[1]))
        totals = {name: (user, system, 0) for name, (user, system) in self.gone.items()}
        for pid, stat in self.members.items():
            user, system, rss = totals.get(self.roles[pid], (0.0, 0.0, 0))
            user_offset, system_offset = self.offsets[pid]
            totals[self.roles[pid]] = (
                user + stat.user - user_offset,
                system + stat.system - system_offset,
                rss + stat.rss,
            )
        peaks: dict[str, int] = {}
        for name, peak in self.peak.values():
            peaks[name] = peaks.get(name, 0) + peak
        self.samples.append(
            Sample(
                at=at,
                roles={
                    name: Part(
                        user=user,
                        system=system,
                        rss=rss,
                        peak_rss=peaks.get(name, 0) if self.peaks else None,
                    )
                    for name, (user, system, rss) in totals.items()
                },
            )
        )

    def leave(self, pid: int, last: Stat) -> None:
        """Keeps what a process used in its role, from when it took the role to its `last` stat,
        once it exits or takes another role."""
        name = self.roles[pid]
        user_offset, system_offset = self.offsets[pid]
        user, system = self.gone.get(name, (0.0, 0.0))
        self.gone[name] = (user + last.user - user_offset, system + last.system - system_offset)

    def window(self, start: float, end: float) -> Usage | None:
        """What the tree used between `start` and `end`, by the wall clock, or None if no sample
        found its root. CPU time is interpolated between the samples on either side of each end,
        and the window is cut to the samples' span: the first sample comes right after the
        process starts, before its window, and the last after it exits, after its window.

        A tree with a browser's processes in it counts those only, and says what each role used
        in `processes`, its driver's included."""
        if not self.found or end <= start:
            return None
        names = sorted({name for sample in self.samples for name in sample.roles})
        browser = [name for name in names if name != DRIVER]
        usages = {name: self.part(start, end, [name]) for name in names}
        if not browser:
            return self.part(start, end, names)
        return replace(self.part(start, end, browser), processes=usages)

    def part(self, start: float, end: float, names: list[str]) -> Usage:
        """What the processes of the roles `names` used between `start` and `end`."""
        user_start, system_start = cpu_at(self.samples, start, names)
        user_end, system_end = cpu_at(self.samples, end, names)
        inside = [sample for sample in self.samples if sample.at <= end]

        def rss(sample: Sample) -> int:
            return sum(sample.roles[name].rss for name in names if name in sample.roles)

        peak_rss = (
            sum(
                self.samples[-1].roles[name].peak_rss or 0
                for name in names
                if name in self.samples[-1].roles
            )
            if self.peaks
            else max(rss(sample) for sample in self.samples)
        )
        return Usage(
            user=user_end - user_start,
            system=system_end - system_start,
            seconds=end - start,
            rss=rss(inside[-1]) if inside else None,
            peak_rss=peak_rss,
        )


def cpu_at(samples: list[Sample], at: float, names: list[str]) -> tuple[float, float]:
    """The user and system CPU time the processes of the roles `names` had used at `at`,
    interpolated linearly between the samples on either side, or the first or last sample's
    outside their span. A role a sample has no process of yet counts none."""

    def cpu(sample: Sample) -> tuple[float, float]:
        parts = [sample.roles[name] for name in names if name in sample.roles]
        return sum(part.user for part in parts), sum(part.system for part in parts)

    if at <= samples[0].at:
        return cpu(samples[0])
    for before, after in itertools.pairwise(samples):
        if before.at <= at <= after.at:
            share = (at - before.at) / (after.at - before.at) if after.at > before.at else 1.0
            (user_before, system_before), (user_after, system_after) = cpu(before), cpu(after)
            return (
                user_before + (user_after - user_before) * share,
                system_before + (system_after - system_before) * share,
            )
    return cpu(samples[-1])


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
    # What each role of a tree with a browser in it used, by role.
    processes: Mapping[str, Usage] = field(default_factory=dict[str, "Usage"])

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
        if self.processes:
            record["processes"] = {
                name: usage.record(msgs) for name, usage in self.processes.items()
            }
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
