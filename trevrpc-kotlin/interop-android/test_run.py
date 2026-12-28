"""Unit tests for the interop runner's host-side logic. Run with `python3 -I -m unittest`."""

import contextlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import zipfile
from collections.abc import Generator
from pathlib import Path
from typing import cast
from unittest import mock

import run

SUCCESS = textwrap.dedent(
    """\
    INSTRUMENTATION_STATUS: class=zip.trev.trevrpc.interop.android.EchoScenarioTest
    INSTRUMENTATION_STATUS: numtests=3
    INSTRUMENTATION_STATUS: stream=
    zip.trev.trevrpc.interop.android.EchoScenarioTest:
    INSTRUMENTATION_STATUS: test=scenario[unary]
    INSTRUMENTATION_STATUS_CODE: 1
    INSTRUMENTATION_STATUS: numtests=3
    INSTRUMENTATION_STATUS: test=scenario[unary]
    INSTRUMENTATION_STATUS_CODE: 0
    INSTRUMENTATION_STATUS: test=scenario[unary-error]
    INSTRUMENTATION_STATUS_CODE: 1
    INSTRUMENTATION_STATUS: stack=java.lang.AssertionError: unary-error: expected NOT_FOUND
    \tat zip.trev.Test.run(Test.kt:1)
    INSTRUMENTATION_STATUS: test=scenario[unary-error]
    INSTRUMENTATION_STATUS_CODE: -2
    INSTRUMENTATION_STATUS: test=scenario[bidi]
    INSTRUMENTATION_STATUS_CODE: 1
    INSTRUMENTATION_STATUS: test=scenario[bidi]
    INSTRUMENTATION_STATUS_CODE: 0
    INSTRUMENTATION_RESULT: stream=

    Time: 1.5
    INSTRUMENTATION_CODE: -1
    """
)


class ParseInstrumentationTest(unittest.TestCase):
    def test_reports_each_scenario_with_first_line_of_failure(self) -> None:
        outcomes = run.parse_instrumentation(SUCCESS)

        self.assertEqual(
            [
                "ok unary",
                "fail unary-error: java.lang.AssertionError: unary-error: expected NOT_FOUND",
                "ok bidi",
            ],
            outcomes.lines(),
        )
        self.assertFalse(outcomes.passed)

    def test_passes_only_when_every_scenario_passes(self) -> None:
        text = SUCCESS.replace("-2", "0")

        self.assertTrue(run.parse_instrumentation(text).passed)

    def test_crash_fails_unfinished_scenario_and_instrumentation(self) -> None:
        text = textwrap.dedent(
            """\
            INSTRUMENTATION_STATUS: test=scenario[unary-large]
            INSTRUMENTATION_STATUS_CODE: 1
            INSTRUMENTATION_RESULT: shortMsg=Process crashed.
            INSTRUMENTATION_CODE: 0
            """
        )

        outcomes = run.parse_instrumentation(text)

        self.assertFalse(outcomes.passed)
        self.assertEqual(
            [
                "fail unary-large: the instrumentation process ended before the scenario finished",
                "fail instrumentation: Process crashed.",
            ],
            outcomes.lines(),
        )

    def test_no_scenarios_is_a_failure(self) -> None:
        outcomes = run.parse_instrumentation("INSTRUMENTATION_CODE: -1\n")

        self.assertFalse(outcomes.passed)
        self.assertEqual(
            ["fail instrumentation: the instrumented test ran no scenarios"],
            outcomes.lines(),
        )

    SKIPPED = SUCCESS.replace("-2", "-4").replace(
        "java.lang.AssertionError: unary-error: expected NOT_FOUND",
        "org.junit.AssumptionViolatedException: not in --scenarios",
    )

    def test_skips_pass_only_with_may_skip(self) -> None:
        outcomes = run.parse_instrumentation(self.SKIPPED)
        outcomes.listed = ["unary", "bidi"]

        self.assertFalse(outcomes.passed)
        self.assertEqual(
            [
                "ok unary",
                "skip unary-error: not in --scenarios",
                "ok bidi",
                "fail skips: 1 scenarios skipped, without --may-skip",
            ],
            outcomes.lines(),
        )
        outcomes.may_skip = True
        self.assertTrue(outcomes.passed)
        self.assertEqual(
            ["ok unary", "skip unary-error: not in --scenarios", "ok bidi"], outcomes.lines()
        )

    def test_an_exempt_runtime_may_skip_its_scenario_without_may_skip(self) -> None:
        # The server leaves unary-error out, as the Erlang server leaves editions out.
        outcomes = run.parse_instrumentation(self.SKIPPED.replace("unary-error", "editions"))
        outcomes.listed, outcomes.server_runtime = ["unary", "bidi"], "erlang"

        self.assertTrue(outcomes.passed)
        self.assertEqual(
            [
                "ok unary",
                "skip editions: not in --scenarios (exempt: erlang may skip editions)",
                "ok bidi",
            ],
            outcomes.lines(),
        )

    def test_an_exemption_covers_only_its_runtime_and_scenario(self) -> None:
        editions = self.SKIPPED.replace("unary-error", "editions")
        for text, runtime in [
            (self.SKIPPED, "erlang"),
            (editions, "go"),
            (editions, "rust"),
            (editions, None),
        ]:
            with self.subTest(text=text is editions, runtime=runtime):
                outcomes = run.parse_instrumentation(text)
                outcomes.listed, outcomes.server_runtime = ["unary", "bidi"], runtime

                self.assertFalse(outcomes.passed)
                self.assertIn(
                    "fail skips: 1 scenarios skipped, without --may-skip", outcomes.lines()
                )

    def test_an_exemption_does_not_let_a_listed_scenario_be_skipped(self) -> None:
        outcomes = run.parse_instrumentation(self.SKIPPED.replace("unary-error", "editions"))
        outcomes.listed, outcomes.server_runtime = ["unary", "editions", "bidi"], "erlang"

        self.assertFalse(outcomes.passed)
        self.assertIn(
            "fail editions: skipped, but the server supports it (not in --scenarios)",
            outcomes.lines(),
        )

    def test_may_skip_does_not_pass_failures(self) -> None:
        outcomes = run.parse_instrumentation(SUCCESS)
        outcomes.may_skip, outcomes.listed = True, ["unary", "bidi"]

        self.assertFalse(outcomes.passed)

    def test_a_scenario_the_server_supports_may_not_be_skipped(self) -> None:
        for listed in (["unary", "unary-error", "bidi"], None):
            with self.subTest(listed=listed):
                outcomes = run.parse_instrumentation(self.SKIPPED)
                outcomes.may_skip, outcomes.listed = True, listed

                self.assertFalse(outcomes.passed)
                self.assertIn(
                    "fail unary-error: skipped, but the server supports it (not in --scenarios)",
                    outcomes.lines(),
                )

    def test_a_run_that_skipped_every_scenario_fails(self) -> None:
        text = textwrap.dedent(
            """\
            INSTRUMENTATION_STATUS: test=scenario[validation]
            INSTRUMENTATION_STATUS_CODE: 1
            INSTRUMENTATION_STATUS: stack=org.junit.AssumptionViolatedException: not in --scenarios
            INSTRUMENTATION_STATUS: test=scenario[validation]
            INSTRUMENTATION_STATUS_CODE: -4
            INSTRUMENTATION_CODE: -1
            """
        )
        outcomes = run.parse_instrumentation(text)
        outcomes.may_skip, outcomes.listed = True, ["unary"]

        self.assertFalse(outcomes.passed)
        self.assertEqual(
            ["skip validation: not in --scenarios", "fail scenarios: every scenario was skipped"],
            outcomes.lines(),
        )

    def test_keeps_reports_apart_from_test_statuses(self) -> None:
        text = textwrap.dedent(
            """\
            INSTRUMENTATION_STATUS: test=bench
            INSTRUMENTATION_STATUS_CODE: 1
            INSTRUMENTATION_STATUS: trevrpc-bench={"ops":1}
            INSTRUMENTATION_STATUS_CODE: 2
            INSTRUMENTATION_STATUS: test=bench
            INSTRUMENTATION_STATUS_CODE: 0
            INSTRUMENTATION_CODE: -1
            """
        )

        outcomes = run.parse_instrumentation(text)

        self.assertEqual({"trevrpc-bench": '{"ops":1}'}, outcomes.reports)
        self.assertEqual(["ok bench"], outcomes.lines())
        self.assertTrue(outcomes.passed)

    def test_truncated_output_is_a_failure(self) -> None:
        outcomes = run.parse_instrumentation(
            "INSTRUMENTATION_STATUS: test=scenario[unary]\nINSTRUMENTATION_STATUS_CODE: 0\n"
        )

        self.assertFalse(outcomes.passed)


class ArgumentsTest(unittest.TestCase):
    def test_the_server_runtime_is_optional(self) -> None:
        required = ["--server-command", "s", "--output", "o", "--work-dir", "w"]
        required += ["--app-apk", "a", "--test-apk", "t"]

        self.assertIsNone(run.parse_args(required).server_runtime)
        self.assertEqual(
            "erlang", run.parse_args([*required, "--server-runtime", "erlang"]).server_runtime
        )


class InstrumentationArgumentsTest(unittest.TestCase):
    def test_passes_the_scenarios_a_server_lists(self) -> None:
        server = ["-e", "class", run.SCENARIO_CLASS, "-e", "host", run.EMULATOR_HOST]
        server += ["-e", "port", "4433", "-e", "transport", "quic"]

        self.assertEqual(server, run.instrumentation_arguments(4433, "quic", None))
        self.assertEqual(
            [*server, "-e", "scenarios", "unary,bidi"],
            run.instrumentation_arguments(4433, "quic", ["unary", "bidi"]),
        )
        self.assertEqual(
            [*server, "-e", "early-port", "4434"],
            run.instrumentation_arguments(4433, "quic", None, 4434),
        )


def fake_server(root: Path, ports: str) -> list[str]:
    """Writes a server that logs its arguments, reports `ports`, and runs until stdin closes."""
    server = root / "fake-server"
    script = ["#!/bin/sh", 'echo "$@" >&2', f"echo '{ports}'", "cat >/dev/null"]
    _ = server.write_text("\n".join(script) + "\n", encoding="utf-8")
    server.chmod(server.stat().st_mode | stat.S_IXUSR)
    return [str(server)]


class StartServerTest(unittest.TestCase):
    def test_appends_tls_and_host_flags_and_reads_ports(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, '{"native":4434,"http3":1,"webtransport":1,"qmux":4436}')
            certificate = run.Certificate(root / "server.pem", root / "server.key", root / "ca.pem")

            dictionary = root / "interop.dict"
            server = run.start_server(command, certificate, "0.0.0.0", dictionary, root)
            problem = server.stop()

            self.assertIsNone(problem)
            self.assertEqual(4434, server.port("native"))
            self.assertEqual(4436, server.port("qmux"))
            self.assertEqual(
                f"server --cert {certificate.cert} --key {certificate.key} --host 0.0.0.0"
                + f" --dictionary {dictionary}",
                server.log.read_text(encoding="utf-8").strip(),
            )

    def test_reads_the_scenarios_a_server_lists(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, '{"native":4434,"qmux":4436,"scenarios":["unary"]}')
            certificate = run.Certificate(root / "server.pem", root / "server.key", root / "ca.pem")

            server = run.start_server(command, certificate, "0.0.0.0", root / "interop.dict", root)
            _ = server.stop()

            self.assertEqual(["unary"], server.scenarios)

    def test_requires_a_port_for_every_transport(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = fake_server(root, '{"native":4434,"http3":1}')
            certificate = run.Certificate(root / "server.pem", root / "server.key", root / "ca.pem")

            with self.assertRaisesRegex(run.RunnerError, "'qmux'"):
                _ = run.start_server(command, certificate, "0.0.0.0", root / "interop.dict", root)


class HostLoadTest(unittest.TestCase):
    def test_reports_cpu_count_and_load_average(self) -> None:
        with mock.patch.object(run.os, "getloadavg", return_value=(1.5, 0.25, 2.0)):
            self.assertEqual(
                f"host has {os.cpu_count()} CPUs, load average 1.50 0.25 2.00", run.host_load()
            )

    def test_reports_an_unknown_load_average(self) -> None:
        with mock.patch.object(run.os, "getloadavg", side_effect=OSError):
            self.assertTrue(run.host_load().endswith("load average unknown"))


class EmulatorSerialsTest(unittest.TestCase):
    def test_lists_emulators_in_any_state_and_skips_other_lines(self) -> None:
        devices = (
            "List of devices attached\n"
            "emulator-5556\tdevice\n"
            "192.168.1.2:5555\tdevice\n"
            "emulator-5558\toffline\n"
            "\n"
        )

        self.assertEqual(["emulator-5556", "emulator-5558"], run.emulator_serials(devices))


def connectivity(default: str, *networks: str) -> str:
    """`dumpsys connectivity` output with the given default network and network agents, each
    given as `ID TYPE STATE`, in the format Android 13 prints."""
    agents = [
        f"  NetworkAgentInfo{{network{{{network_id}}}  handle{{432902426637}}  ni{{{kind} {state}"
        + " extra: } created=2026-11-19T01:03:26.855Z Score(Policies : TRANSPORT_PRIMARY)"
        for network_id, kind, state in (network.split() for network in networks)
    ]
    return "\n".join(["NetworkProviders for:", f"Active default network: {default}", *agents])


MOBILE_ONLY = connectivity("100", "100 MOBILE[HSPA] CONNECTED")


class MobileDataProblemTest(unittest.TestCase):
    def test_accepts_a_connected_mobile_default_network(self) -> None:
        self.assertIsNone(run.mobile_data_problem(MOBILE_ONLY))

    def test_accepts_a_wifi_network_that_has_disconnected(self) -> None:
        dumpsys = connectivity("100", "100 MOBILE[LTE] CONNECTED", "101 WIFI DISCONNECTED")

        self.assertIsNone(run.mobile_data_problem(dumpsys))

    def test_rejects_wifi_as_the_default_network(self) -> None:
        dumpsys = connectivity("101", "100 MOBILE[LTE] CONNECTED", "101 WIFI CONNECTED")

        self.assertEqual("Wi-Fi network 101 is CONNECTED", run.mobile_data_problem(dumpsys))

    def test_rejects_wifi_that_could_still_become_the_default(self) -> None:
        dumpsys = connectivity("100", "100 MOBILE[LTE] CONNECTED", "101 WIFI CONNECTING")

        self.assertEqual("Wi-Fi network 101 is CONNECTING", run.mobile_data_problem(dumpsys))

    def test_rejects_no_default_network(self) -> None:
        self.assertEqual(
            "there is no default network", run.mobile_data_problem(connectivity("none"))
        )
        self.assertEqual(
            "default network 100 is not a connected mobile network",
            run.mobile_data_problem(connectivity("100", "100 MOBILE[LTE] CONNECTING")),
        )


def write_executable(path: Path, lines: list[str]) -> None:
    _ = path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


# The adb stand-in. Its state lives in files in ROOT, its first argument; tests create or read them:
#   adb-calls.log      every call's arguments, one JSON list per line
#   adb-server-fails   if present, the server exits at once as if its port were taken
#   wifi_on            the wifi_on setting ("1" until `svc wifi disable` writes "0")
#   wifi-stuck         how many `svc wifi disable` calls to ignore ("forever" ignores them all)
#   dumpsys-0, -1, ... `dumpsys connectivity` prints these in turn, then repeats the last
#   ping-fails         if present, `ping` gets no answer
#   boot-polls         how many `getprop sys.boot_completed` calls answer before the boot completes
#   log-moves          if present, each `logcat -t 1` prints a newer line, or for as many reads as
#                      it holds a number, then the same one; without it, always the same one
#   install-fails      if present, `install` exits 1
# The server knows two emulators: emulator-5554 belongs to another run, and emulator-5556 answers to
# the AVD name the fake emulator was started with. `reboot` changes the boot ID.
FAKE_ADB = """\
import hashlib, json, os, shutil, socket, sys, time
from pathlib import Path

root = Path(sys.argv[1])
arguments = sys.argv[2:]
with (root / "adb-calls.log").open("a") as log:
    print(json.dumps(arguments), file=log)


def read(name, default):
    path = root / name
    return path.read_text() if path.exists() else default


if arguments == ["nodaemon", "server"]:
    if (root / "adb-server-fails").exists():
        sys.exit("could not install *smartsocket* listener: Address already in use")
    environment = {
        name: os.environ.get(name)
        for name in ("ANDROID_ADB_SERVER_PORT", "ADB_LOCAL_TRANSPORT_MAX_PORT")
    }
    _ = (root / "adb-server-env.json").write_text(json.dumps(environment))
    listener = socket.create_server(("localhost", int(os.environ["ANDROID_ADB_SERVER_PORT"])))
    time.sleep(600)
elif arguments == ["devices"]:
    print("List of devices attached")
    print("emulator-5554\\tdevice")
    print("emulator-5556\\tdevice")
elif arguments[:1] == ["-s"]:
    serial, command = arguments[1], arguments[2:]
    if command == ["emu", "avd", "name"]:
        print(read("avd-name", "") if serial == "emulator-5556" else "other")
        print("OK")
    elif command == ["get-state"]:
        print("device")
    elif command == ["shell", "getprop", "sys.boot_completed"]:
        polls = int(read("getprop-calls", "0")) + 1
        _ = (root / "getprop-calls").write_text(str(polls))
        print("1" if polls > int(read("boot-polls", "0")) else "")
    elif command == ["logcat", "-t", "1", "-v", "epoch"]:
        lines = int(read("log-lines", "0"))
        moves = read("log-moves", None)
        if moves is not None and (not moves or lines < int(moves)):
            lines += 1
        _ = (root / "log-lines").write_text(str(lines))
        print(f"{lines}.000000 1 1 I init: line {lines}")
    elif command[:2] == ["install", "-r"]:
        if (root / "install-fails").exists():
            sys.exit("adb: failed to install: INSTALL_FAILED_INSUFFICIENT_STORAGE")
        print("Success")
    elif command == ["shell", "cat", "/proc/sys/kernel/random/boot_id"]:
        print("boot-" + read("boots", "0"))
    elif command == ["reboot"]:
        _ = (root / "boots").write_text(str(int(read("boots", "0")) + 1))
    elif command == ["shell", "id", "-u"]:
        print("0")
    elif command[:1] == ["push"]:
        _ = shutil.copyfile(command[1], root / "pushed")
    elif command[:2] == ["shell", "sha256sum"]:
        print(hashlib.sha256((root / "pushed").read_bytes()).hexdigest(), command[2])
    elif command == ["shell", "settings", "get", "global", "wifi_on"]:
        print(read("wifi_on", "1"))
    elif command == ["shell", "svc", "wifi", "disable"]:
        disables = int(read("wifi-disables", "0")) + 1
        _ = (root / "wifi-disables").write_text(str(disables))
        stuck = read("wifi-stuck", "0")
        if stuck != "forever" and disables > int(stuck):
            _ = (root / "wifi_on").write_text("0")
    elif command == ["shell", "dumpsys", "connectivity"]:
        outputs = sorted(root.glob("dumpsys-[0-9]*"), key=lambda path: int(path.name[8:]))
        calls = int(read("dumpsys-calls", "0"))
        _ = (root / "dumpsys-calls").write_text(str(calls + 1))
        print(outputs[min(calls, len(outputs) - 1)].read_text())
    elif command[:2] == ["shell", "ping"]:
        sys.exit(1 if (root / "ping-fails").exists() else 0)
"""


def fake_android_tools(root: Path) -> Path:
    """Writes avdmanager, emulator and adb stand-ins to ROOT/bin and returns that directory."""
    tools = root / "bin"
    tools.mkdir()
    write_executable(tools / "avdmanager", ["#!/bin/sh", "cat >/dev/null"])
    write_executable(
        tools / "emulator",
        [
            f"#!{sys.executable}",
            "import json, os, sys, time",
            "from pathlib import Path",
            f"root = Path({str(root)!r})",
            "_ = (root / 'emulator-args.json').write_text(json.dumps(sys.argv[1:]))",
            "_ = (root / 'emulator-tmpdir').write_text(os.environ['TMPDIR'])",
            "_ = (root / 'avd-name').write_text(sys.argv[sys.argv.index('-avd') + 1])",
            "time.sleep(600)",
        ],
    )
    _ = (root / "fake_adb.py").write_text(FAKE_ADB, encoding="utf-8")
    write_executable(
        tools / "adb", ["#!/bin/sh", f'exec {sys.executable} {root / "fake_adb.py"} {root} "$@"']
    )
    return tools


def adb_calls(root: Path) -> list[list[str]]:
    """The arguments of every call to the fake adb, without `-s SERIAL`."""
    calls = [
        cast(list[str], json.loads(line))
        for line in (root / "adb-calls.log").read_text(encoding="utf-8").splitlines()
    ]
    return [call[2:] if call[:1] == ["-s"] else call for call in calls]


@contextlib.contextmanager
def fake_emulator(root: Path, stderr: io.StringIO | None = None) -> Generator[run.Emulator]:
    """An Emulator on the fake tools in ROOT that has started; it is shut down afterwards. The
    runner's progress lines go to `stderr`, or nowhere."""
    tools = fake_android_tools(root)
    path = f"{tools}{os.pathsep}{os.environ.get('PATH', '')}"
    with (
        mock.patch.dict(os.environ, {"PATH": path}),
        contextlib.redirect_stderr(stderr or io.StringIO()),
    ):
        emulator = run.Emulator(root, root, run.DEFAULT_SYSTEM_IMAGE)
        try:
            yield emulator
        finally:
            emulator.shutdown()


@contextlib.contextmanager
def booted_emulator(root: Path, stderr: io.StringIO | None = None) -> Generator[run.Emulator]:
    """A fake_emulator that has booted."""
    with fake_emulator(root, stderr) as emulator:
        emulator.wait_for_boot()
        yield emulator


class EmulatorTest(unittest.TestCase):
    def test_runs_its_own_adb_server_and_finds_its_emulator_by_avd_name(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            stderr = io.StringIO()
            with booted_emulator(root, stderr) as emulator:
                pass

            self.assertEqual("emulator-5556", emulator.serial)
            self.assertRegex(
                stderr.getvalue(), r"emulator booted in \d+s; host has \d+ CPUs, load average "
            )
            server_env = cast(
                dict[str, str],
                json.loads((root / "adb-server-env.json").read_text(encoding="utf-8")),
            )
            self.assertEqual(
                {
                    "ANDROID_ADB_SERVER_PORT": emulator.env["ANDROID_ADB_SERVER_PORT"],
                    "ADB_LOCAL_TRANSPORT_MAX_PORT": run.ADB_SCAN_MAX_PORT,
                },
                server_env,
            )
            emulator_args = cast(
                list[str],
                json.loads((root / "emulator-args.json").read_text(encoding="utf-8")),
            )
            self.assertNotIn("-port", emulator_args)
            self.assertEqual(
                str(root / "tmp"), (root / "emulator-tmpdir").read_text(encoding="utf-8")
            )
            self.assertIsNotNone(emulator.adb_server.poll())
            self.assertIsNotNone(emulator.process.poll())

    def test_fails_without_starting_the_emulator_when_the_adb_server_exits(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tools = fake_android_tools(root)
            (root / "adb-server-fails").touch()
            path = f"{tools}{os.pathsep}{os.environ.get('PATH', '')}"
            with (
                mock.patch.dict(os.environ, {"PATH": path}),
                self.assertRaisesRegex(run.RunnerError, "Address already in use"),
            ):
                _ = run.Emulator(root, root, run.DEFAULT_SYSTEM_IMAGE)

            self.assertFalse((root / "avd-name").exists())


@mock.patch.object(run, "STALL_TIMEOUT", 1)
@mock.patch.object(run, "BOOT_TIMEOUT", 2)
class SlowBootTest(unittest.TestCase):
    def test_a_boot_that_keeps_logging_gets_past_its_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "log-moves").touch()
            (root / "boot-polls").write_text("4", encoding="utf-8")
            stderr = io.StringIO()
            with mock.patch.object(run, "BOOT_LIMIT", 30), fake_emulator(root, stderr) as emulator:
                emulator.wait_for_boot()

            # It booted on the fifth poll, past the 2 s timeout.
            self.assertEqual("5", (root / "getprop-calls").read_text(encoding="utf-8"))
            self.assertRegex(stderr.getvalue(), r"emulator booted in ([3-9]|\d{2,})s;")

    def test_a_boot_whose_log_is_still_fails_at_its_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "boot-polls").write_text("1000", encoding="utf-8")
            with (
                mock.patch.object(run, "BOOT_LIMIT", 30),
                fake_emulator(root) as emulator,
                self.assertRaisesRegex(
                    run.WaitTimeout,
                    r"^emulator did not boot within (2s|\d+s, .* until its log was still for 1s)$",
                ),
            ):
                emulator.wait_for_boot()

            self.assertLess(int((root / "getprop-calls").read_text(encoding="utf-8")), 10)

    def test_a_boot_whose_log_goes_still_fails_a_stall_after_its_last_line(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "log-moves").write_text("4", encoding="utf-8")
            (root / "boot-polls").write_text("1000", encoding="utf-8")
            with (
                mock.patch.object(run, "BOOT_LIMIT", 30),
                fake_emulator(root) as emulator,
                self.assertRaisesRegex(
                    run.WaitTimeout,
                    r"^emulator did not boot within \d+s, waiting past 2s while the device "
                    + r"logged, until its log was still for 1s$",
                ),
            ):
                emulator.wait_for_boot()

            # It read every moving line, then stopped a second after the last one, long before
            # the limit.
            self.assertEqual("4", (root / "log-lines").read_text(encoding="utf-8"))
            self.assertLess(int((root / "getprop-calls").read_text(encoding="utf-8")), 15)

    def test_a_boot_that_logs_but_never_completes_fails_at_its_limit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "log-moves").touch()
            (root / "boot-polls").write_text("1000", encoding="utf-8")
            with (
                mock.patch.object(run, "BOOT_LIMIT", 4),
                fake_emulator(root) as emulator,
                self.assertRaisesRegex(
                    run.WaitTimeout,
                    r"^emulator did not boot within \d+s, waiting past 2s while the device "
                    + r"logged, until the 4s limit$",
                ),
            ):
                emulator.wait_for_boot()


class InstallTest(unittest.TestCase):
    def test_reads_the_log_only_once_its_emulator_has_registered(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with fake_emulator(root) as emulator:
                before = emulator.latest_log_line()
                emulator.wait_for_boot()
                after = emulator.latest_log_line()

            self.assertIsNone(before)
            self.assertEqual("0.000000 1 1 I init: line 0", after)
            logcats = [call for call in adb_calls(root) if call[:1] == ["logcat"]]
            self.assertEqual([["logcat", "-t", "1", "-v", "epoch"]], logcats)

    def test_installs_an_apk_on_the_device(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            apk = root / "app.apk"
            apk.touch()
            with booted_emulator(root) as emulator:
                run.install(emulator.adb_command(), apk, emulator.env)

            self.assertIn(["install", "-r", str(apk)], adb_calls(root))

    def test_reports_a_failed_install(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "install-fails").touch()
            with (
                booted_emulator(root) as emulator,
                self.assertRaisesRegex(
                    run.RunnerError, r"^exited 1: adb -s emulator-5556 install -r .*\n.*STORAGE$"
                ),
            ):
                run.install(emulator.adb_command(), root / "app.apk", emulator.env)

    def test_execute_installs_both_apks_through_install(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            app_apk, test_apk = root / "app.apk", root / "test.apk"
            app_apk.touch()
            test_apk.touch()
            args = run.parse_args(
                ["--server-command", "server", "--output", str(root / "out"), "--work-dir",
                 str(root / "work"), "--app-apk", str(app_apk), "--test-apk", str(test_apk)]
            )  # fmt: skip
            emulator = mock.MagicMock()
            emulator.adb_command.return_value = ["adb", "-s", "emulator-5556"]
            emulator.env = {"ANDROID_ADB_SERVER_PORT": "5037"}
            server = mock.MagicMock(scenarios=None)
            server.stop.return_value = None
            installs: list[tuple[list[str], Path, dict[str, str] | None]] = []

            def record_install(adb: list[str], apk: Path, env: dict[str, str] | None) -> None:
                installs.append((adb, apk, env))

            with (
                mock.patch.object(run, "require_commands"),
                mock.patch.object(run, "require_free_space"),
                mock.patch.object(run, "generate_certificate"),
                mock.patch.object(run, "extract_dictionary"),
                mock.patch.object(run, "start_server", return_value=server),
                mock.patch.object(run, "Emulator", return_value=emulator),
                mock.patch.object(run, "collect_logcat"),
                mock.patch.object(run, "run_instrumentation", return_value=run.Outcomes()),
                mock.patch.object(run, "install", record_install),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                _ = run.execute(args)

            self.assertEqual(
                [
                    (["adb", "-s", "emulator-5556"], app_apk, emulator.env),
                    (["adb", "-s", "emulator-5556"], test_apk, emulator.env),
                ],
                installs,
            )


class LogLines:
    """A latest_log stand-in whose line changes on every read, on the first `moves` reads, or
    never, and which records when it last changed."""

    def __init__(self, moving: bool, moves: int | None = None) -> None:
        self.moving = moving
        self.moves = moves
        self.reads = 0
        self.changed = time.monotonic()
        self.line = 0

    def __call__(self) -> str:
        self.reads += 1
        if self.moving and (self.moves is None or self.line < self.moves):
            self.line += 1
            self.changed = time.monotonic()
        return f"line {self.line}"


@mock.patch.object(run, "STALL_TIMEOUT", 1)
class PatientRunCheckedTest(unittest.TestCase):
    def test_returns_the_output_of_a_command_that_outlasts_its_timeout_while_the_log_moves(
        self,
    ) -> None:
        patience = run.Patience(1, 30, LogLines(moving=True))

        output = run.run_checked(["sh", "-c", "sleep 3; echo done"], deadline=patience)

        self.assertEqual("done\n", output)

    def test_stops_a_command_at_its_timeout_when_the_log_is_still(self) -> None:
        patience = run.Patience(2, 30, LogLines(moving=False))

        with self.assertRaisesRegex(
            run.RunnerError,
            r"^timed out within (2s|\d+s, .* until its log was still for 1s): sleep 30$",
        ):
            _ = run.run_checked(["sleep", "30"], deadline=patience)

        self.assertLess(patience.elapsed(), 10)

    def test_stops_a_command_a_stall_after_the_log_goes_still(self) -> None:
        log = LogLines(moving=True, moves=3)
        patience = run.Patience(1, 30, log)

        with self.assertRaisesRegex(run.RunnerError, r"until its log was still for 1s: sleep 30$"):
            _ = run.run_checked(["sleep", "30"], deadline=patience)

        self.assertEqual(3, log.line)
        stopped_after = time.monotonic() - log.changed
        self.assertGreaterEqual(stopped_after, 1)
        self.assertLess(stopped_after, 5)

    def test_stops_a_command_at_its_limit_while_the_log_moves(self) -> None:
        patience = run.Patience(1, 3, LogLines(moving=True))

        with self.assertRaisesRegex(run.RunnerError, r"until the 3s limit: sleep 30$"):
            _ = run.run_checked(["sleep", "30"], deadline=patience)

        self.assertLess(patience.elapsed(), 10)

    def test_without_a_limit_it_never_reads_the_log(self) -> None:
        log = LogLines(moving=True)
        patience = run.Patience(1, 1, log)

        with self.assertRaisesRegex(run.RunnerError, r"^timed out within 1s: sleep 30$"):
            _ = run.run_checked(["sleep", "30"], deadline=patience)

        self.assertEqual(0, log.reads)

    def test_reports_a_failed_command_with_its_output(self) -> None:
        patience = run.Patience(5, 5, LogLines(moving=False))

        with self.assertRaisesRegex(run.RunnerError, r"^exited 3: sh -c .*\nbroken$"):
            _ = run.run_checked(["sh", "-c", "echo broken >&2; exit 3"], deadline=patience)


class MobileDataTest(unittest.TestCase):
    def test_turns_wifi_off_until_the_setting_reads_off(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with booted_emulator(root) as emulator:
                emulator.use_mobile_data(timeout=5)

            self.assertIn(["shell", "svc", "wifi", "disable"], adb_calls(root))
            self.assertEqual("0", (root / "wifi_on").read_text(encoding="utf-8"))

    def test_asks_again_until_wifi_goes_off(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wifi-stuck").write_text("2", encoding="utf-8")
            with booted_emulator(root) as emulator:
                emulator.use_mobile_data(timeout=60)

            self.assertEqual(3, adb_calls(root).count(["shell", "svc", "wifi", "disable"]))
            self.assertEqual("0", (root / "wifi_on").read_text(encoding="utf-8"))

    def test_fails_when_wifi_never_goes_off(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wifi-stuck").write_text("forever", encoding="utf-8")
            with (
                booted_emulator(root) as emulator,
                self.assertRaisesRegex(run.WaitTimeout, "did not turn Wi-Fi off within 1s"),
            ):
                emulator.use_mobile_data(timeout=1)

    def test_polls_until_mobile_data_is_the_only_network(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wifi_on").write_text("0", encoding="utf-8")
            outputs = [
                connectivity("101", "100 MOBILE[LTE] CONNECTED", "101 WIFI CONNECTED"),
                connectivity("none"),
                MOBILE_ONLY,
            ]
            for index, output in enumerate(outputs):
                _ = (root / f"dumpsys-{index}").write_text(output, encoding="utf-8")
            with booted_emulator(root) as emulator:
                emulator.wait_for_mobile_data(timeout=10)

            self.assertEqual("3", (root / "dumpsys-calls").read_text(encoding="utf-8"))

    def test_turns_wifi_off_again_if_it_comes_back(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wifi_on").write_text("1", encoding="utf-8")
            _ = (root / "dumpsys-0").write_text(MOBILE_ONLY, encoding="utf-8")
            with booted_emulator(root) as emulator:
                emulator.wait_for_mobile_data(timeout=10)

            self.assertIn(["shell", "svc", "wifi", "disable"], adb_calls(root))

    def test_names_the_unmet_condition_and_keeps_the_last_dumpsys(self) -> None:
        wifi = connectivity("100", "100 MOBILE[LTE] CONNECTED", "101 WIFI CONNECTED")
        for dumpsys, ping_fails, problem in [
            (wifi, False, "Wi-Fi network 101 is CONNECTED"),
            (MOBILE_ONLY, True, f"{run.EMULATOR_HOST} did not answer a ping"),
        ]:
            with self.subTest(problem=problem), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "wifi_on").write_text("0", encoding="utf-8")
                _ = (root / "dumpsys-0").write_text(dumpsys, encoding="utf-8")
                if ping_fails:
                    (root / "ping-fails").touch()
                with (
                    booted_emulator(root) as emulator,
                    self.assertRaisesRegex(run.WaitTimeout, f"within 1s: {problem}$"),
                ):
                    emulator.wait_for_mobile_data(timeout=1)

                self.assertEqual(dumpsys, (root / "connectivity.log").read_text(encoding="utf-8"))

    def test_passes_an_emulator_exit_through_without_a_network_reason(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _ = (root / "dumpsys-0").write_text(MOBILE_ONLY, encoding="utf-8")
            with booted_emulator(root) as emulator:
                emulator.process.kill()
                _ = emulator.process.wait()
                with self.assertRaises(run.RunnerError) as raised:
                    emulator.wait_for_mobile_data(timeout=10)

            self.assertNotIsInstance(raised.exception, run.WaitTimeout)
            self.assertRegex(str(raised.exception), "^emulator exited with ")

    def test_prepare_turns_wifi_off_before_the_ca_reboots_and_waits_after_them(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            _ = (root / "dumpsys-0").write_text(MOBILE_ONLY, encoding="utf-8")
            certificate = run.generate_certificate(root / "certificates", (run.EMULATOR_HOST,))
            with booted_emulator(root) as emulator:
                emulator.prepare(certificate.ca, root)

            calls = adb_calls(root)
            last = {str(call): index for index, call in enumerate(calls)}
            first_disable = calls.index(["shell", "svc", "wifi", "disable"])
            self.assertLess(first_disable, calls.index(["disable-verity"]))
            self.assertGreater(
                last[str(["shell", "dumpsys", "connectivity"])], last[str(["reboot"])]
            )
            self.assertGreater(
                last[str(["shell", "ping", "-c", "1", "-W", "1", run.EMULATOR_HOST])],
                last[str(["reboot"])],
            )
            self.assertEqual("2", (root / "boots").read_text(encoding="utf-8"))


class ExtractDictionaryTest(unittest.TestCase):
    def test_writes_the_dictionary_of_the_vectors_in_the_test_apk(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            apk = root / "test.apk"
            with zipfile.ZipFile(apk, "w") as archive:
                archive.writestr(
                    run.DICTIONARY_VECTORS,
                    "# vectors\ndict.d1.id = 1\ndict.d1.dictionary = 37a430ec\n",
                )

            path = run.extract_dictionary(apk, root)

            self.assertEqual(bytes.fromhex("37a430ec"), path.read_bytes())

    def test_reports_an_apk_without_the_vectors(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            apk = root / "test.apk"
            with zipfile.ZipFile(apk, "w") as archive:
                archive.writestr("other.txt", "")

            with self.assertRaisesRegex(run.RunnerError, run.DICTIONARY_VECTORS):
                _ = run.extract_dictionary(apk, root)


class CertificatesTest(unittest.TestCase):
    def test_server_certificate_validates_for_the_emulator_host_and_localhost(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            certificates = run.generate_certificate(Path(temporary), (run.EMULATOR_HOST,))

            for name, value in [
                ("-verify_ip", run.EMULATOR_HOST),
                ("-verify_ip", "127.0.0.1"),
                ("-verify_hostname", "localhost"),
            ]:
                result = subprocess.run(
                    [
                        "openssl",
                        "verify",
                        "-CAfile",
                        str(certificates.ca),
                        name,
                        value,
                        "-x509_strict",
                        str(certificates.cert),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                self.assertEqual(
                    0,
                    result.returncode,
                    f"{name} {value}: {result.stdout}{result.stderr}",
                )

            text = subprocess.run(
                [
                    "openssl",
                    "x509",
                    "-noout",
                    "-text",
                    "-in",
                    str(certificates.cert),
                ],
                capture_output=True,
                text=True,
                check=True,
            ).stdout
            self.assertIn("ecdsa-with-SHA256", text)
            self.assertIn("prime256v1", text)
            self.assertIn("CA:FALSE", text)
            self.assertTrue(
                json.dumps(certificates.key.read_text(encoding="utf-8")).startswith(
                    '"-----BEGIN PRIVATE KEY'
                )
            )


if __name__ == "__main__":
    _ = unittest.main()
