"""Unit tests for usage.py. Run with `python3 -I -m unittest discover -s bench`."""

import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import cast, override

import usage


class FakeProc:
    """A fake /proc directory, whose processes the tests start, run and end by hand."""

    def __init__(self, root: Path) -> None:
        self.root: Path = root
        self.proc: usage.Proc = usage.Proc(root)
        (root / "self").mkdir()
        _ = (root / "self" / "stat").write_text("")

    def set(
        self,
        pid: int,
        ppid: int,
        user: float = 0,
        system: float = 0,
        rss: int = 0,
        peak: int | None = None,
        start: int = 1,
        comm: str = "worker",
        argv: list[str] | None = None,
    ) -> None:
        """Writes a process's stat, with CPU times in seconds and sizes in bytes, its status with
        its VmHWM, if any, and its command line, by default a native client's."""
        directory = self.root / str(pid)
        directory.mkdir(exist_ok=True)
        ticks, page = self.proc.ticks, self.proc.page
        fields = [
            "S", ppid, ppid, ppid, 0, -1, 0, 0, 0, 0, 0,
            round(user * ticks), round(system * ticks), 0, 0, 20, 0, 1, 0, start, 0, rss // page,
        ]  # fmt: skip
        _ = (directory / "stat").write_text(f"{pid} ({comm}) {' '.join(map(str, fields))}\n")
        status = "Name:\tworker\n" + ("" if peak is None else f"VmHWM:\t{peak // 1024} kB\n")
        _ = (directory / "status").write_text(status)
        command = argv if argv is not None else ["/bin/trevrpc-interop-go", "bench"]
        _ = (directory / "cmdline").write_bytes(b"".join(arg.encode() + b"\0" for arg in command))

    def end(self, pid: int) -> None:
        for name in ("stat", "status", "cmdline"):
            (self.root / str(pid) / name).unlink()
        (self.root / str(pid)).rmdir()


# The command lines of a Chromium browser lane's processes, as Playwright starts them.
NODE = ["/nix/store/x-nodejs/bin/node", "/nix/store/x-trevrpc-js/interop-browser/bench-cli.js"]
# The Node.js client's and server's.
NODE_CLIENT = [
    NODE[0],
    "/nix/store/x-interop-node/interop-node/cli.js",
    "bench",
    "--payload=repeat",
]
NODE_SERVER = [NODE[0], "/nix/store/x-interop-node/interop-node/cli.js", "server"]
CHROME = "/nix/store/x-playwright-browsers/chromium-1200/chrome-linux/chrome"
BROWSER = [CHROME, "--disable-field-trial-config", "--headless", "--remote-debugging-pipe"]
RENDERER = [CHROME, "--type=renderer", "--enable-crash-reporter", "--lang=en-US"]
NETWORK = [CHROME, "--type=utility", "--utility-sub-type=network.mojom.NetworkService"]
GPU = [CHROME, "--type=gpu-process", "--headless"]


class Clock:
    def __init__(self) -> None:
        self.now: float = 1000.0

    def __call__(self) -> float:
        return self.now


class ProcTest(unittest.TestCase):
    def test_reads_a_stat_whose_command_name_holds_spaces_and_parentheses(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeProc(Path(directory))
            fake.set(7, 1, user=1.5, system=0.25, rss=8 * fake.proc.page, comm="a) (b c")

            stat = fake.proc.stat(7)

        self.assertEqual(usage.Stat(state="S", ppid=1, pgrp=1, start=1, user=1.5, system=0.25,
                                    rss=8 * fake.proc.page, major_faults=0), stat)  # fmt: skip

    def test_a_process_that_is_gone_has_no_stat(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeProc(Path(directory))

            self.assertIsNone(fake.proc.stat(7))
            self.assertIsNone(fake.proc.peak_rss(7))
            self.assertEqual(set(), fake.proc.pids())

    def test_reads_the_peak_resident_set(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeProc(Path(directory))
            fake.set(7, 1, peak=4 << 20)
            fake.set(8, 1)

            self.assertEqual(4 << 20, fake.proc.peak_rss(7))
            self.assertIsNone(fake.proc.peak_rss(8))
            self.assertEqual({7, 8}, fake.proc.pids())

    def test_reads_this_process_from_the_real_proc(self) -> None:
        proc = usage.Proc()
        if not proc.available():
            self.skipTest("no /proc")
        stat = proc.stat(os.getpid())

        self.assertIsNotNone(stat)
        assert stat is not None
        self.assertEqual(os.getppid(), stat.ppid)
        self.assertGreater(stat.rss, 0)
        self.assertGreater(proc.peak_rss(os.getpid()) or 0, 0)


class RoleTest(unittest.TestCase):
    def test_names_a_browsers_processes_by_what_they_do(self) -> None:
        cases: list[tuple[list[str], str]] = [
            (BROWSER, "browser"),
            (RENDERER, "renderer"),
            (NETWORK, "network"),
            ([CHROME, "--type=utility", "--utility-sub-type=storage.mojom.StorageService"],
             "utility"),
            (GPU, "gpu"),
            ([CHROME, "--type=zygote", "--no-zygote-sandbox"], "zygote"),
            (["/x/chrome_crashpad_handler", "--database=/tmp/crash"], "crashpad"),
            (["/x/chrome-headless-shell", "--headless"], "browser"),
            (["/x/firefox/firefox", "-no-remote", "-headless"], "browser"),
            (["/x/firefox/firefox", "-contentproc", "-isForBrowser", "{uuid}", "123", "tab"],
             "renderer"),
            (["/x/firefox/firefox", "-contentproc", "{uuid}", "123", "socket"], "network"),
            (["/x/firefox/firefox", "-contentproc", "{uuid}", "123", "rdd"], "rdd"),
            (NODE, usage.DRIVER),
            (["/bin/trevrpc-interop-go", "bench", "--scenario", "unary"], usage.DRIVER),
            ([], usage.DRIVER),
        ]  # fmt: skip
        for argv, expected in cases:
            with self.subTest(argv=argv):
                self.assertEqual(expected, usage.role(argv))

    def test_reads_a_command_line_that_its_process_rewrote_into_one_string(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fake = FakeProc(Path(directory))
            fake.set(7, 1)
            _ = (Path(directory) / "7" / "cmdline").write_bytes(" ".join(RENDERER).encode())

            argv = fake.proc.cmdline(7)

        self.assertEqual(RENDERER, argv)
        self.assertEqual("renderer", usage.role(argv or []))


class SamplerTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self.directory: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
        self.fake: FakeProc = FakeProc(Path(self.directory.name))
        self.clock: Clock = Clock()
        # The sampler is driven by hand: its thread would sample at times the test does not set.
        self.sampler: usage.Sampler = usage.Sampler(
            server=10, proc=self.fake.proc, interval=3600, clock=self.clock
        )

    @override
    def tearDown(self) -> None:
        self.directory.cleanup()

    def at(self, now: float) -> None:
        self.clock.now = now
        self.sampler.sample()

    def test_interpolates_cpu_time_at_the_ends_of_the_window(self) -> None:
        fake = self.fake
        fake.set(10, 1, user=5)  # the server, which earlier cells kept busy
        with self.sampler:
            fake.set(20, 1, user=0.1)
            self.sampler.watch(20)
            fake.set(20, 1, user=0.5, system=0.1)
            fake.set(10, 1, user=5.2)
            self.at(1001)
            fake.set(20, 1, user=1.5, system=0.3)
            fake.set(10, 1, user=5.6, system=0.2)
            self.at(1002)
            fake.set(20, 1, user=2.5, system=0.5)
            fake.set(10, 1, user=6.0, system=0.4)
            self.at(1003)
            fake.end(20)
            self.clock.now = 1004

        # The window runs from halfway between the first two samples to halfway between the last
        # two.
        client, server = self.sampler.window(1001.5, 1002.5)
        assert client is not None and server is not None
        self.assertAlmostEqual(1.0, client.user)
        self.assertAlmostEqual(0.2, client.system)
        self.assertAlmostEqual(0.4, server.user)
        self.assertAlmostEqual(0.2, server.system)
        self.assertAlmostEqual(1.0, client.seconds)
        self.assertEqual(
            {"user_s": 0.4, "system_s": 0.2, "cores": 0.6, "cpu_us_per_msg": 6000.0,
             "rss_bytes": 0, "peak_rss_bytes": 0},
            server.record(100),
        )  # fmt: skip
        self.assertAlmostEqual(12000, client.per_msg(100) or 0)
        self.assertIsNone(client.per_msg(0))

    def test_sums_the_tree_and_leaves_out_other_processes(self) -> None:
        fake = self.fake
        with self.sampler:
            fake.set(20, 1, user=1)  # the client
            fake.set(21, 20, user=1, rss=1 << 20, peak=2 << 20)  # its child
            fake.set(30, 1, user=7)  # not the client's
            self.sampler.watch(20)
            # A grandchild, listed before its parent, which is new too.
            fake.set(22, 23, user=0.5, rss=1 << 20, peak=1 << 20)
            fake.set(23, 21, user=0.5, rss=1 << 20, peak=3 << 20)
            fake.set(31, 30, user=7)
            self.at(1001)
            fake.set(20, 1, user=2)
            fake.set(21, 20, user=2, rss=1 << 20, peak=2 << 20)
            fake.set(22, 23, user=1.5, rss=1 << 20, peak=1 << 20)
            fake.set(23, 21, user=1.5, rss=1 << 20, peak=3 << 20)
            fake.set(30, 1, user=70)
            fake.set(31, 30, user=70)
            self.at(1002)

        client, _ = self.sampler.window(1001, 1002)
        assert client is not None
        self.assertAlmostEqual(4.0, client.user)
        self.assertEqual(3 << 20, client.rss)
        # The sum of the processes' own peaks.
        self.assertEqual(6 << 20, client.peak_rss)

    def test_a_process_that_exits_mid_window_keeps_what_it_used(self) -> None:
        fake = self.fake
        with self.sampler:
            fake.set(20, 1, user=1)
            fake.set(21, 20, user=1)
            self.sampler.watch(20)
            fake.set(21, 20, user=2)
            self.at(1001)
            # It exits before the next sample: what it used since the last one is lost.
            fake.end(21)
            fake.set(20, 1, user=2)
            self.at(1002)
            fake.set(20, 1, user=3)
            self.at(1003)

        client, _ = self.sampler.window(1000, 1003)
        assert client is not None
        self.assertAlmostEqual(3.0, client.user)
        self.assertEqual(0, client.rss)
        self.assertEqual([2.0, 3.0, 4.0, 5.0, 5.0], [s.user for s in self.client_samples()])

    def test_a_reparented_process_stays_and_a_reused_id_does_not(self) -> None:
        fake = self.fake
        with self.sampler:
            fake.set(20, 1, user=1)
            fake.set(21, 20, user=1)
            self.sampler.watch(20)
            # The parent exits and its child is reparented to init.
            fake.end(20)
            fake.set(21, 1, user=2)
            self.at(1001)
            # The child exits, and an unrelated process gets its ID.
            fake.end(21)
            fake.set(21, 1, user=50, start=99)
            self.at(1002)

        self.assertEqual([2.0, 3.0, 3.0, 3.0], [s.user for s in self.client_samples()])

    def test_a_browser_lane_counts_the_browsers_processes_by_role(self) -> None:
        fake = self.fake
        mib = 1 << 20

        def run(at: float, scale: float) -> None:
            fake.set(20, 1, user=1 * scale, rss=50 * mib, peak=60 * mib, argv=NODE)
            fake.set(21, 20, user=0.5 * scale, rss=200 * mib, peak=300 * mib, argv=BROWSER)
            fake.set(22, 21, user=2 * scale, system=1 * scale, rss=100 * mib, peak=150 * mib,
                     argv=RENDERER)  # fmt: skip
            fake.set(23, 21, user=1 * scale, system=2 * scale, rss=20 * mib, peak=40 * mib,
                     argv=NETWORK)  # fmt: skip
            fake.set(24, 21, user=0.1 * scale, rss=10 * mib, peak=20 * mib, argv=GPU)
            self.at(at)

        with self.sampler:
            fake.set(20, 1, argv=NODE)
            self.sampler.watch(20)
            run(1001, 1)
            run(1002, 2)

        client, _ = self.sampler.window(1001, 1002)
        assert client is not None
        # The browser's processes, without Node.
        self.assertAlmostEqual(3.6, client.user)
        self.assertAlmostEqual(3.0, client.system)
        self.assertEqual(330 * mib, client.rss)
        self.assertEqual(510 * mib, client.peak_rss)
        processes = client.processes
        self.assertEqual({"browser", "renderer", "network", "gpu", usage.DRIVER}, set(processes))
        self.assertAlmostEqual(2.0, processes["renderer"].user)
        self.assertAlmostEqual(1.0, processes["renderer"].system)
        self.assertAlmostEqual(2.0, processes["network"].system)
        self.assertAlmostEqual(1.0, processes[usage.DRIVER].user)
        self.assertEqual(60 * mib, processes[usage.DRIVER].peak_rss)
        self.assertEqual({}, processes["renderer"].processes)
        record = client.record(100)
        self.assertEqual(66000.0, record["cpu_us_per_msg"])
        self.assertEqual(
            {"user_s": 2.0, "system_s": 1.0, "cores": 3.0, "cpu_us_per_msg": 30000.0,
             "rss_bytes": 100 * mib, "peak_rss_bytes": 150 * mib},
            cast(dict[str, object], record["processes"])["renderer"],
        )  # fmt: skip

    def test_a_native_client_counts_its_whole_tree_without_roles(self) -> None:
        fake = self.fake
        with self.sampler:
            fake.set(20, 1, user=1)
            fake.set(21, 20, user=1, argv=["/bin/sh", "-c", "helper"])
            self.sampler.watch(20)
            fake.set(20, 1, user=2)
            fake.set(21, 20, user=3, argv=["/bin/sh", "-c", "helper"])
            self.at(1001)

        client, _ = self.sampler.window(1000, 1001)
        assert client is not None
        self.assertAlmostEqual(3.0, client.user)
        self.assertEqual({}, client.processes)
        self.assertNotIn("processes", client.record(1))

    def test_the_node_client_and_server_count_as_native_ones(self) -> None:
        fake = self.fake
        mib = 1 << 20
        fake.set(10, 1, user=5, argv=NODE_SERVER)
        with self.sampler:
            fake.set(20, 1, argv=NODE_CLIENT)
            self.sampler.watch(20)
            fake.set(10, 1, user=7, system=1, rss=30 * mib, argv=NODE_SERVER)
            fake.set(20, 1, user=3, system=0.5, rss=50 * mib, peak=60 * mib, argv=NODE_CLIENT)
            self.at(1001)

        client, server = self.sampler.window(1000, 1001)
        assert client is not None and server is not None
        # Node.js is the client itself here, not the driver of a browser.
        self.assertAlmostEqual(3.0, client.user)
        self.assertAlmostEqual(0.5, client.system)
        self.assertEqual(60 * mib, client.peak_rss)
        self.assertAlmostEqual(2.0, server.user)
        self.assertAlmostEqual(1.0, server.system)
        for measured in (client, server):
            self.assertNotIn("processes", measured.record(1))

    def test_a_process_keeps_its_cpu_time_in_the_role_it_takes(self) -> None:
        fake = self.fake
        with self.sampler:
            fake.set(20, 1, argv=NODE)
            # Node forked it, and it has not run Chromium yet.
            fake.set(21, 20, user=0.01, argv=NODE)
            self.sampler.watch(20)
            fake.set(21, 20, user=1, argv=BROWSER)
            self.at(1001)
            # Then a Chromium zygote's child, which renames itself after the fork.
            fake.set(22, 21, user=0.01, argv=BROWSER)
            self.at(1002)
            fake.set(22, 21, user=2, argv=RENDERER)
            self.at(1003)
            # A renderer that exits keeps counting as a renderer.
            fake.end(22)
            self.at(1004)

        client, _ = self.sampler.window(1000, 1004)
        assert client is not None
        # What each used before it changed roles stays with the role it had: the 0.01 s before
        # Node's child ran Chromium with Node, which it used before the window, and the 0.01 s
        # before the zygote's child renamed itself with the browser.
        self.assertAlmostEqual(1.99, client.processes["renderer"].user)
        self.assertAlmostEqual(1.0, client.processes["browser"].user)
        self.assertAlmostEqual(0.0, client.processes[usage.DRIVER].user)
        self.assertAlmostEqual(2.99, client.user)

    def test_a_zombie_keeps_its_role(self) -> None:
        fake = self.fake
        mib = 1 << 20
        with self.sampler:
            fake.set(20, 1, argv=NODE)
            fake.set(21, 20, argv=BROWSER)
            self.sampler.watch(20)
            fake.set(22, 21, user=1, rss=100 * mib, peak=150 * mib, argv=RENDERER)
            self.at(1001)
            # It exited and its parent has not reaped it yet: its command line is empty.
            fake.set(22, 21, user=2, peak=150 * mib, argv=[])
            self.at(1002)

        client, _ = self.sampler.window(1000, 1002)
        assert client is not None
        self.assertEqual(set(), {"renderer"} - set(client.processes))
        self.assertAlmostEqual(2.0, client.processes["renderer"].user)
        self.assertEqual(150 * mib, client.processes["renderer"].peak_rss)
        self.assertEqual(0, client.processes[usage.DRIVER].peak_rss)
        self.assertEqual(150 * mib, client.peak_rss)

    def test_no_window_without_a_sample_or_a_tree(self) -> None:
        with self.sampler:
            pass
        self.assertEqual((None, None), self.sampler.window(1000, 1001))
        tree = usage.Tree(20)
        self.assertIsNone(tree.window(1000, 1001))

    def test_samples_on_its_thread_until_the_block_ends(self) -> None:
        fake = self.fake
        fake.set(10, 1, user=1)
        reads = 0
        # Set once the thread has sampled twice: the block's own first sample is the first read.
        sampled = threading.Event()

        def clock() -> float:
            nonlocal reads
            reads += 1
            if reads == 3:
                sampled.set()
            return 1000.0 + reads

        sampler = usage.Sampler(server=10, proc=fake.proc, interval=0.001, clock=clock)
        with sampler:
            self.assertTrue(sampled.wait(timeout=10))
        # The thread has stopped, and the block took a last sample after it.
        assert sampler.thread is not None and sampler.server_tree is not None
        self.assertFalse(sampler.thread.is_alive())
        self.assertEqual(reads, len(sampler.server_tree.samples))
        self.assertEqual(1000.0 + reads, sampler.server_tree.samples[-1].at)

    def client_samples(self) -> list[usage.Sample]:
        assert self.sampler.client is not None
        return self.sampler.client.samples


class RealProcessTest(unittest.TestCase):
    def test_measures_a_busy_child_on_the_real_proc(self) -> None:
        if not usage.Proc().available():
            self.skipTest("no /proc")
        sampler = usage.Sampler(server=None, interval=0.02)
        busy = "import time\nend = time.time() + 0.5\nwhile time.time() < end: pass"
        with sampler:
            start = time.time()
            process = subprocess.Popen([sys.executable, "-I", "-c", busy])
            sampler.watch(process.pid)
            _ = process.wait()

        client, server = sampler.window(start, start + 0.5)
        assert client is not None
        self.assertIsNone(server)
        # However busy the machine is, a process that spins for half a second uses some of it,
        # and no more than all of it.
        self.assertGreater(client.cpu, 0)
        self.assertLessEqual(client.cpu, 0.5 + 0.05)
        self.assertGreater(client.peak_rss or 0, 0)


if __name__ == "__main__":
    _ = unittest.main()
