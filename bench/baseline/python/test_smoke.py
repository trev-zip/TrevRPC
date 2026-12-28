"""Runs the load client briefly against the Go baseline's servers: every scenario over every
transport that runs it, each compression mode the transport has, and the metadata, slow and
timeline options, checking the JSON line. Skipped unless TREVRPC_BENCH_BASELINE_GO names the Go
baseline's executable, as the trevrpc-bench-baseline-python-smoke check does. It also checks,
against an HTTP/2 server of its own, the encodings the gRPC client accepts.
TREVRPC_BENCH_BASELINE_PYTHON names the client to run, by default this checkout's
trevrpc_bench_baseline.py."""

from __future__ import annotations

import json
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import IO, cast, override

import h2.config
import h2.connection
import h2.events
import h2.exceptions

from bench import COMPRESSED_SCENARIOS, COMPRESSIONS, STARVED, transport_scenarios

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "interop"))
from harness import generate_certificate  # noqa: E402

GO = os.environ.get("TREVRPC_BENCH_BASELINE_GO")
CLIENT = os.environ.get("TREVRPC_BENCH_BASELINE_PYTHON")
# Generous for a loaded machine: each run lasts well under a second.
RUN_TIMEOUT = 60
# How many more times a run that measured nothing or did not connect runs, as in bench/run.py.
RETRIES = 2


@unittest.skipUnless(GO, "TREVRPC_BENCH_BASELINE_GO is not set")
class SmokeTest(unittest.TestCase):
    directory: tempfile.TemporaryDirectory[str]
    server: subprocess.Popen[str]
    ports: dict[str, int]
    ca: Path

    @classmethod
    @override
    def setUpClass(cls) -> None:
        cls.directory = tempfile.TemporaryDirectory()
        certificate = generate_certificate(Path(cls.directory.name))
        cls.ca = certificate.ca
        assert GO is not None
        cls.server = subprocess.Popen(
            [GO, "server", "--cert", str(certificate.cert), "--key", str(certificate.key)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        cls.ports = cast(dict[str, int], json.loads(cast(IO[str], cls.server.stdout).readline()))

    @classmethod
    @override
    def tearDownClass(cls) -> None:
        cast(IO[str], cls.server.stdin).close()
        _ = cls.server.wait(timeout=30)
        cast(IO[str], cls.server.stdout).close()
        cls.directory.cleanup()

    def port(self, transport: str) -> int:
        """The server's port of `transport`: rest-h1 calls the rest port, which also speaks
        HTTP/1.1."""
        return self.ports["rest" if transport == "rest-h1" else transport]

    def bench(self, transport: str, *flags: str) -> dict[str, object]:
        client = [CLIENT] if CLIENT else [sys.executable, str(HERE / "trevrpc_bench_baseline.py")]
        command = [
            *client, "bench", "--addr", f"127.0.0.1:{self.port(transport)}",
            "--ca", str(self.ca), "--transport", transport, "--concurrency", "4",
            "--duration", "0.3", "--warmup", "0.1", "--messages", "5", *flags,
        ]  # fmt: skip
        # As run.py does, a run that measured nothing or did not connect runs again up to twice:
        # on a busy machine a short window may not fit a single call.
        for _ in range(1 + RETRIES):
            run = subprocess.run(command, capture_output=True, text=True, timeout=RUN_TIMEOUT)
            if not any(reason in run.stderr for reason in (STARVED, "could not connect")):
                break
        self.assertEqual(run.returncode, 0, f"{' '.join(command)}: {run.stderr}")
        line = cast(dict[str, object], json.loads(run.stdout))
        self.assertEqual(line["transport"], transport)
        self.assertEqual(line["errors"], 0, run.stderr)
        self.assertGreater(cast(int, line["msgs"]), 0)
        self.assertIn("latency_us", line)
        self.assertGreater(cast(float, line["wire_bytes_per_msg"]), 0)
        # Every worker shares one connection, or over rest-h1 has at most one of its own.
        self.assertNotIn("connections", run.stderr)
        return line

    def test_scenarios(self) -> None:
        for transport in COMPRESSIONS:
            for scenario in transport_scenarios(transport):
                with self.subTest(transport=transport, scenario=scenario):
                    line = self.bench(transport, "--scenario", scenario)
                    self.assertEqual(line["scenario"], scenario)
                    # The encoded size of 64 letters in EchoRequest.message, in each library.
                    self.assertEqual(line["payload_bytes"], 66.0)

    def test_structured_payload(self) -> None:
        # The payload_bytes every protobuf client reports, in each library's encoding.
        for transport in COMPRESSIONS:
            for scenario in transport_scenarios(transport):
                with self.subTest(transport=transport, scenario=scenario):
                    line = self.bench(
                        transport, "--scenario", scenario, "--payload", "structured",
                        "--size", "1024",
                    )  # fmt: skip
                    self.assertEqual(line["payload"], "structured")
                    self.assertEqual(line["payload_bytes"], 483.07)
            with self.subTest(transport=transport, size=64):
                line = self.bench(
                    transport, "--scenario", "unary", "--payload", "structured", "--size", "64"
                )
                self.assertEqual(line["payload_bytes"], 96.93)
            with self.subTest(transport=transport, compression="gzip"):
                line = self.bench(
                    transport, "--scenario", "unary", "--payload", "structured",
                    "--size", "1024", "--compression", "gzip",
                )  # fmt: skip
                self.assertEqual(line["compression"], "gzip")

    def test_compression(self) -> None:
        for transport, modes in COMPRESSIONS.items():
            for mode in modes:
                scenarios = set(COMPRESSED_SCENARIOS) & set(transport_scenarios(transport))
                for scenario in sorted(scenarios):
                    with self.subTest(transport=transport, mode=mode, scenario=scenario):
                        line = self.bench(
                            transport, "--scenario", scenario, "--payload", "records",
                            "--size", "1024", "--compression", mode,
                        )  # fmt: skip
                        self.assertEqual(line["compression"], mode)
                        self.assertEqual(line["payload_bytes"], 1027.0)

    def test_options(self) -> None:
        for transport in COMPRESSIONS:
            with self.subTest(transport=transport):
                line = self.bench(
                    transport, "--scenario", "unary", "--metadata-size", "256",
                    "--slow-us", "1", "--timeline-ms", "100",
                )  # fmt: skip
                self.assertEqual(line["metadata_size"], 256)
                self.assertIn("slow", line)
                timeline = cast(dict[str, object], line["timeline"])
                self.assertEqual(len(cast(list[int], timeline["msgs"])), 3)

    def test_every_connection_is_open_before_the_first_operation(self) -> None:
        # Without a warmup the window starts with the workers. One that had to open a connection
        # then would leave the wire bytes unknown, which bench checks they are not.
        for transport in COMPRESSIONS:
            with self.subTest(transport=transport):
                line = self.bench(transport, "--scenario", "unary", "--warmup", "0")
                self.assertGreater(cast(int, line["ops"]), 0)

    def test_could_not_connect(self) -> None:
        client = [CLIENT] if CLIENT else [sys.executable, str(HERE / "trevrpc_bench_baseline.py")]
        for transport in COMPRESSIONS:
            with self.subTest(transport=transport):
                command = [
                    *client, "bench", "--addr", "127.0.0.1:1", "--ca", str(self.ca),
                    "--transport", transport, "--scenario", "unary",
                ]  # fmt: skip
                run = subprocess.run(command, capture_output=True, text=True, timeout=RUN_TIMEOUT)
                self.assertEqual(run.returncode, 1)
                self.assertIn("could not connect", run.stderr)


class AcceptEncodingTest(unittest.TestCase):
    """The gRPC client advertises only its compression mode's encoding in grpc-accept-encoding,
    since servers such as tonic gzip their responses to any client that accepts gzip. grpcio's
    servers hide the header from their handlers, so an HTTP/2 server of the test's own records it
    and fails every call."""

    def test_the_grpc_client_accepts_only_its_mode_s_encoding(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            certificate = generate_certificate(Path(directory))
            context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            context.load_cert_chain(certificate.cert, certificate.key)
            context.set_alpn_protocols(["h2"])
            with socket.create_server(("127.0.0.1", 0)) as listener:
                headers: list[str] = []
                thread = threading.Thread(
                    target=serve_failing_grpc, args=(listener, context, headers), daemon=True
                )
                thread.start()
                client = (
                    [CLIENT]
                    if CLIENT
                    else [sys.executable, str(HERE / "trevrpc_bench_baseline.py")]
                )
                for mode, want in (("none", "identity"), ("gzip", "identity, gzip")):
                    with self.subTest(mode=mode):
                        headers.clear()
                        command = [
                            *client, "bench", "--addr", f"127.0.0.1:{listener.getsockname()[1]}",
                            "--ca", str(certificate.ca), "--transport", "grpc",
                            "--scenario", "unary", "--compression", mode,
                            "--duration", "0.1", "--warmup", "0",
                        ]  # fmt: skip
                        # Every call fails, so the run does too.
                        _ = subprocess.run(command, capture_output=True, timeout=RUN_TIMEOUT)
                        self.assertTrue(headers, "the client made no call")
                        self.assertEqual(set(headers), {want})


def serve_failing_grpc(
    listener: socket.socket, context: ssl.SSLContext, headers: list[str]
) -> None:
    """Accepts HTTP/2 connections one at a time until the listener closes, notes each request's
    grpc-accept-encoding in `headers`, and fails each call with UNIMPLEMENTED."""
    while True:
        try:
            raw, _ = listener.accept()
        except OSError:
            return
        try:
            with context.wrap_socket(raw, server_side=True) as tls:
                connection = h2.connection.H2Connection(
                    h2.config.H2Configuration(client_side=False, header_encoding="utf-8")
                )
                connection.initiate_connection()
                tls.sendall(connection.data_to_send())
                while data := tls.recv(65536):
                    for event in connection.receive_data(data):
                        if isinstance(event, h2.events.RequestReceived):
                            fields = dict(cast(list[tuple[str, str]], event.headers))
                            headers.append(fields.get("grpc-accept-encoding", ""))
                            connection.send_headers(
                                event.stream_id,
                                [(":status", "200"), ("content-type", "application/grpc"),
                                 ("grpc-status", "12")],
                                end_stream=True,
                            )  # fmt: skip
                    tls.sendall(connection.data_to_send())
        except OSError, h2.exceptions.H2Error:
            continue


if __name__ == "__main__":
    _ = unittest.main()
