"""Unit tests for the fairness runner. Run with `python3 -I -m unittest discover -s bench`."""

import contextlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fairness
import netem
import run
from harness import Certificate, RunnerError, Server


def group(*members: str) -> fairness.Group:
    return tuple(map(fairness.member, members))


class LinkTest(unittest.TestCase):
    def test_the_queue_comes_on_top_of_the_packets_on_their_way(self) -> None:
        # 50 Mbit/s for 40 ms is 250 KB, 165 frames, half of which are on their way down.
        self.assertIn("down rate 50mbit limit 248", fairness.Link(50, 1).profile)
        self.assertIn("down rate 50mbit limit 908", fairness.Link(50, 5).profile)

    def test_a_flows_calls_fill_the_link_and_end_in_time(self) -> None:
        for name, link in fairness.LINKS.items():
            for round_trip in (fairness.ROUND_TRIP, 0.16):
                with self.subTest(link=name, round_trip=round_trip):
                    workers, messages = link.load(2, round_trip)
                    in_flight = workers * messages * fairness.MESSAGE_BYTES
                    room = link.product * (round_trip / fairness.ROUND_TRIP + link.queue)
                    self.assertGreater(in_flight, room)
                    # Even for a flow that gets a tenth of the link.
                    seconds = in_flight * 8 / (link.mbit * 1e6 / 10)
                    self.assertLess(seconds, fairness.STRAGGLER_GRACE)

    def test_each_of_many_flows_has_enough_for_more_than_its_share(self) -> None:
        for name, link in fairness.LINKS.items():
            for flows in (10, 20):
                with self.subTest(link=name, flows=flows):
                    workers, messages = link.load(flows)
                    in_flight = workers * messages * fairness.MESSAGE_BYTES
                    self.assertGreater(in_flight, 3 * link.product * (1 + link.queue) / flows)
                    # Even for a flow that gets a quarter of an equal share.
                    seconds = in_flight * 8 / (link.mbit * 1e6 / flows / 4)
                    self.assertLess(seconds, fairness.STRAGGLER_GRACE)

    def test_every_link_is_a_netem_profile_with_the_round_trip(self) -> None:
        for name, link in fairness.LINKS.items():
            with self.subTest(link=name):
                self.assertEqual(fairness.ROUND_TRIP, netem.round_trip(link.profile))


class ArgumentsTest(unittest.TestCase):
    def test_flows_that_run_together_are_joined_by_a_plus(self) -> None:
        args = fairness.parse_args(["--binary", "rust", "--flows", "cubic,bbr3+tcp"])

        self.assertEqual(["cubic", "bbr3+tcp"], [fairness.label(group) for group in args.flows])
        self.assertEqual("tcp", args.flows[1][1].flow.transport)
        self.assertEqual(list(fairness.LINKS), args.links)

    def test_a_member_has_a_count_a_round_trip_and_a_start(self) -> None:
        self.assertEqual(
            fairness.Member("5xbbr3~160ms@15s", "bbr3", 5, 0.16, 15),
            fairness.member("5xbbr3~160ms@15s"),
        )
        self.assertEqual(
            fairness.Member("cubic", "cubic", 1, fairness.ROUND_TRIP, 0), fairness.member("cubic")
        )

    def test_unknown_flows_and_links_are_refused(self) -> None:
        malformed = ("reno", "0xbbr3", "bbr3~160", "bbr3~10ms", "bbr3@5")
        for argv in (*(["--flows", name] for name in malformed), ["--links", "dialup"]):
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
            load = fairness.bulk_load(9, 30)
            return " ".join(
                fairness.client_command(["rust"], fairness.FLOWS[name], server, certificate, load)
            )

        self.assertIn("--transport quic --congestion-control bbr3", command("bbr3"))
        self.assertIn("--transport tcp --congestion-control cubic", command("tcp"))
        self.assertIn("--messages 30 --concurrency 9", command("cubic"))


class SharesTest(unittest.TestCase):
    def test_shares_over_time_are_those_of_the_first_member(self) -> None:
        # The first two flows start with nothing and end with half of the link.
        timelines = [[0.0] * 10 + [10.0] * 5, [0.0] * 10 + [15.0] * 5, [50.0] * 10 + [25.0] * 5]

        self.assertEqual((0, 50), fairness.shares_over_time(timelines, 2))
        self.assertEqual((0,), fairness.shares_over_time([[0.0], [0.0]], 1))

    def test_an_outcome_counts_the_first_members_flows(self) -> None:
        one = fairness.Outcome((10, 20, 30, 20), 40, 50, first=2)

        self.assertEqual(37.5, one.share)
        # The slowest had 10 of the 20 Mbit/s that an equal share is.
        self.assertEqual(50, one.least)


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

    def test_a_late_client_starts_late(self) -> None:
        # Not time.sleep itself, which subprocess also calls while it waits for the client's end.
        with mock.patch.object(fairness, "time") as time, self.assertRaises(RunnerError):
            _ = fairness.measure(["false"], Path(os.devnull), 60, 60, start=15)

        time.sleep.assert_called_once_with(15)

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
                ("50mbit-1bdp", group("bbr3", "cubic"), runs),
                ("50mbit-1bdp", group("bbr3"), alone),
            ]
        )

        _, pair, single = [line.split() for line in table.splitlines()]
        self.assertEqual(
            [
                "50mbit-1bdp",
                "bbr3+cubic",
                "24.0",
                "+",
                "16.0",
                "60",
                "50-75",
                "80",
                "52",
                "65",
                "-",
            ],
            pair,
        )
        self.assertEqual(["50mbit-1bdp", "bbr3", "47.0", "-", "-", "100", "41", "59", "-"], single)

    def test_reports_what_each_member_carried_and_its_share_over_time(self) -> None:
        runs = [
            fairness.Outcome((5.0, 5.0, 10.0), 50, 60, first=2, over_time=(10, 50)),
            fairness.Outcome((5.0, 5.0, 10.0), 50, 60, first=2, over_time=(20, 50)),
        ]

        table = fairness.summary([("10mbit-1bdp", group("2xbbr3@5s", "cubic"), runs)])

        self.assertTrue(table.splitlines()[1].endswith("15 50"))
        self.assertIn("10.0 + 10.0", table)


if __name__ == "__main__":
    _ = unittest.main()
