"""Unit tests for the fairness runner. Run with `python3 -I -m unittest discover -s bench`."""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fairness
import netem
import run
from harness import Certificate, RunnerError, Server


class LinkTest(unittest.TestCase):
    def test_the_queue_comes_on_top_of_the_packets_on_their_way(self) -> None:
        # 50 Mbit/s for 40 ms is 250 KB, 165 frames, half of which are on their way down.
        self.assertIn("down rate 50mbit limit 248", fairness.Link(50, 1).profile)
        self.assertIn("down rate 50mbit limit 908", fairness.Link(50, 5).profile)

    def test_a_flows_calls_fill_the_link_and_end_in_time(self) -> None:
        call = fairness.CALL_MESSAGES * fairness.MESSAGE_BYTES
        for name, link in fairness.LINKS.items():
            with self.subTest(link=name):
                in_flight = link.workers * call
                self.assertGreater(in_flight, link.product * (1 + link.queue))
                # Even for a flow that gets a tenth of the link.
                seconds = in_flight * 8 / (link.mbit * 1e6 / 10)
                self.assertLess(seconds, fairness.STRAGGLER_GRACE)

    def test_every_link_is_a_netem_profile_with_the_round_trip(self) -> None:
        for name, link in fairness.LINKS.items():
            with self.subTest(link=name):
                self.assertEqual(fairness.ROUND_TRIP, netem.round_trip(link.profile))


class ArgumentsTest(unittest.TestCase):
    def test_flows_that_run_together_are_joined_by_a_plus(self) -> None:
        args = fairness.parse_args(["--binary", "rust", "--flows", "cubic,bbr3+tcp"])

        self.assertEqual([("cubic",), ("bbr3", "tcp")], args.flows)
        self.assertEqual(list(fairness.LINKS), args.links)

    def test_unknown_flows_and_links_are_refused(self) -> None:
        for argv in (["--flows", "reno"], ["--links", "dialup"]):
            with (
                self.subTest(argv=argv),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                _ = fairness.parse_args(["--binary", "rust", *argv])

    def test_a_client_runs_its_flows_transport_and_controller(self) -> None:
        server = mock.Mock(spec=Server)
        server.port.side_effect = {"native": 1, "qmux": 2}.__getitem__
        certificate = Certificate(Path("cert.pem"), Path("key.pem"), Path("ca.pem"))

        def command(name: str) -> str:
            load = fairness.bulk_load(9)
            return " ".join(
                fairness.client_command(["rust"], fairness.FLOWS[name], server, certificate, load)
            )

        self.assertIn("--transport quic --congestion-control bbr3", command("bbr3"))
        self.assertIn("--transport tcp --congestion-control cubic", command("tcp"))
        self.assertTrue(command("cubic").endswith("--concurrency 9"))


class MeasureTest(unittest.TestCase):
    # A flow that got so little of the link that its calls took longer than the grace, or that none
    # finished inside the window.
    SLOW = tuple(
        f'{{"scenario":"server-stream","transport":"quic","size":1024,"concurrency":8,{calls},'
        '"errors":0,"msgs":5,"ops_per_sec":1,"msgs_per_sec":5,"bytes_per_sec":5120}'
        for calls in ('"ops":1,"latency_us":{"p50":1,"p99":15000000}', '"ops":0')
    )

    def measure(self, script: str, until: float = 60, deadline: float = 60) -> run.Result:
        """Measures a client that runs `script`. The defaults leave a loaded machine time for it."""
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "client.log"
            return fairness.measure(["sh", "-c", script], log, until, deadline)

    def test_a_client_that_fails_stops_the_run(self) -> None:
        for script, reason in (("exit 3", "exited 3"), ("echo nonsense", "invalid result")):
            with self.subTest(script=script), self.assertRaisesRegex(RunnerError, reason):
                _ = self.measure(script)

    def test_a_client_that_hangs_stops_the_run(self) -> None:
        # Without a core dump from the SIGQUIT that a late client gets.
        with self.assertRaisesRegex(RunnerError, "timed out"):
            _ = self.measure("ulimit -c 0; exec sleep 60", deadline=0.5)

    def test_a_flow_with_little_of_the_link_is_a_result(self) -> None:
        for result in self.SLOW:
            with self.subTest(result=result):
                self.assertEqual(5120, self.measure(f"echo '{result}'").bytes_per_sec)

    def test_a_client_that_may_have_cut_off_calls_stops_the_run(self) -> None:
        for result in self.SLOW:
            with (
                self.subTest(result=result),
                self.assertRaisesRegex(RunnerError, "may have cut off calls"),
            ):
                _ = self.measure(f"echo '{result}'", until=-fairness.STRAGGLER_GRACE)


class SummaryTest(unittest.TestCase):
    def test_reports_medians_and_the_range_of_the_first_flows_share(self) -> None:
        runs = [
            fairness.Outcome((30.0, 10.0), 50, 60),
            fairness.Outcome((20.0, 20.0), 52, 70),
            fairness.Outcome((24.0, 16.0), 60, 65),
        ]
        alone = [fairness.Outcome((47.0,), 41, 59)]

        table = fairness.summary(
            [
                ("50mbit-1bdp", ("bbr3", "cubic"), runs),
                ("50mbit-1bdp", ("bbr3",), alone),
            ]
        )

        _, pair, single = [line.split() for line in table.splitlines()]
        self.assertEqual(
            ["50mbit-1bdp", "bbr3+cubic", "24.0", "+", "16.0", "60", "50-75", "52", "65"], pair
        )
        self.assertEqual(["50mbit-1bdp", "bbr3", "47.0", "-", "-", "41", "59"], single)


if __name__ == "__main__":
    _ = unittest.main()
