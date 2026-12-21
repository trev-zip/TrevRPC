//! Runs the executable as `bench/run.py` does: its `server`, and its `bench` client against it in
//! every scenario over every transport, checking the result lines.

use std::io::{BufRead, BufReader, Read as _, Write as _};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_trevrpc-bench-baseline-rust");
const TRANSPORTS: [&str; 2] = ["grpc", "connect"];
const SCENARIOS: [&str; 4] = ["unary", "server-stream", "client-stream", "bidi"];
/// The REST transports, which run the scenarios of `REST_SCENARIOS`, both on the server's `rest`
/// port.
const REST_TRANSPORTS: [&str; 2] = ["rest", "rest-h1"];
const REST_SCENARIOS: [&str; 2] = ["unary", "server-stream"];
/// How many more times a run in which no operation completed runs, as `run.py`'s `RETRIES`: a
/// short window on a busy machine may not fit a single call.
const RETRIES: usize = 2;

/// A CA and a certificate it issues for localhost, as `run.py` makes them: rustls rejects a CA
/// certificate as a server's identity.
struct Certificates {
    dir: PathBuf,
}

impl Certificates {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "trevrpc-bench-baseline-rust-{}-{name}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
        std::fs::write(dir.join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
        Self { dir }
    }

    fn path(&self, name: &str) -> String {
        self.dir.join(name).to_string_lossy().into_owned()
    }
}

impl Drop for Certificates {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Server {
    process: Child,
    stdin: Option<ChildStdin>,
    ports: serde_json::Map<String, Value>,
    certificates: Certificates,
}

impl Server {
    fn start(name: &str) -> Self {
        let certificates = Certificates::new(name);
        let mut process = Command::new(BIN)
            .args(["server", "--cert", &certificates.path("cert.pem")])
            .args(["--key", &certificates.path("key.pem")])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let ports = match serde_json::from_str(&line) {
            Ok(Value::Object(ports)) => ports,
            other => panic!("port line {line:?} is not an object: {other:?}"),
        };
        let stdin = process.stdin.take();
        Self {
            process,
            stdin,
            ports,
            certificates,
        }
    }

    /// The address of the server's port for the transport: the REST transports share one.
    fn addr(&self, transport: &str) -> String {
        let port = if transport.starts_with("rest") {
            "rest"
        } else {
            transport
        };
        format!("127.0.0.1:{}", self.ports[port])
    }

    /// Runs `bench` against the server's port for the transport, again up to `RETRIES` times when
    /// no operation completed, and returns its result line.
    fn bench(&self, transport: &str, args: &[&str]) -> Value {
        self.bench_at(&self.addr(transport), transport, args)
    }

    /// `bench`, against `addr`.
    fn bench_at(&self, addr: &str, transport: &str, args: &[&str]) -> Value {
        let ca = self.certificates.path("ca.pem");
        for _ in 0..=RETRIES {
            let output = Command::new(BIN)
                .args([
                    "bench",
                    "--addr",
                    addr,
                    "--ca",
                    &ca,
                    "--transport",
                    transport,
                ])
                .args(args)
                .output()
                .unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            if stderr.contains("no operation completed") {
                continue;
            }
            assert!(output.status.success(), "bench {args:?} failed: {stderr}");
            return serde_json::from_slice(&output.stdout).unwrap();
        }
        panic!(
            "bench {args:?} completed no operation in {} runs",
            RETRIES + 1
        );
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[test]
fn server_prints_its_three_ports_and_exits_on_stdin_eof() {
    let mut server = Server::start("eof");
    let mut names: Vec<_> = server.ports.keys().cloned().collect();
    names.sort();
    assert_eq!(names, ["connect", "grpc", "rest"]);
    let mut stdin = server.stdin.take().unwrap();
    stdin.flush().unwrap();
    drop(stdin);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = server.process.try_wait().unwrap() {
            assert!(status.success(), "server exited with {status}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not exit after stdin EOF"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn check(line: &Value, transport: &str, scenario: &str, concurrency: u64) {
    assert_eq!(line["transport"], transport, "{line}");
    assert_eq!(line["scenario"], scenario, "{line}");
    assert_eq!(line["concurrency"], concurrency, "{line}");
    assert_eq!(line["errors"], 0, "{line}");
    assert!(line["msgs"].as_u64().unwrap() > 0, "{line}");
    assert!(line["msgs_per_sec"].as_f64().unwrap() > 0.0, "{line}");
    // reqwest makes its connections itself, so the REST client cannot count their bytes.
    if transport.starts_with("rest") {
        assert!(line.get("wire_bytes_per_msg").is_none(), "{line}");
    } else {
        assert!(line["wire_bytes_per_msg"].as_f64().unwrap() > 0.0, "{line}");
    }
    if line["ops"].as_u64().unwrap() > 0 {
        for percentile in ["p50", "p90", "p99", "p999"] {
            assert!(
                line["latency_us"][percentile].as_f64().unwrap() > 0.0,
                "{line}"
            );
        }
    }
    assert!(line.get("slow").is_none(), "{line}");
    assert!(line.get("timeline").is_none(), "{line}");
    // The window started after the warmup, a moment ago by the wall clock.
    let now_us = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap();
    let start_us = line["window_start_unix_us"].as_u64().unwrap();
    assert!((now_us - 600_000_000..now_us).contains(&start_us), "{line}");
}

#[test]
fn bench_runs_every_scenario_over_both_transports() {
    let server = Server::start("scenarios");
    for transport in TRANSPORTS {
        for scenario in SCENARIOS {
            for concurrency in [1, 4] {
                let workers = concurrency.to_string();
                let line = server.bench(
                    transport,
                    &[
                        "--scenario",
                        scenario,
                        "--size",
                        "64",
                        "--concurrency",
                        &workers,
                        "--messages",
                        "10",
                        "--metadata-size",
                        "100",
                        "--duration",
                        "0.3",
                        "--warmup",
                        "0.05",
                    ],
                );
                check(&line, transport, scenario, concurrency);
                assert_eq!(line["metadata_size"], 100, "{line}");
            }
        }
    }
}

/// The first-call scenarios dial a new connection for every operation: each call is one message,
/// and no wire bytes are reported, since no connection outlives its call. The resumed one waits for
/// its connection's session ticket before it closes it, which the server sends after the handshake.
#[test]
fn bench_runs_the_first_call_scenarios_over_every_transport() {
    let server = Server::start("first-call");
    for transport in TRANSPORTS.into_iter().chain(REST_TRANSPORTS) {
        for scenario in ["first-call", "first-call-resumed"] {
            for concurrency in [1, 4] {
                let workers = concurrency.to_string();
                let line = server.bench(
                    transport,
                    &[
                        "--scenario",
                        scenario,
                        "--size",
                        "64",
                        "--concurrency",
                        &workers,
                        "--payload",
                        "records",
                        "--metadata-size",
                        "100",
                        "--duration",
                        "0.5",
                        "--warmup",
                        "0.1",
                    ],
                );
                assert_eq!(line["transport"], transport, "{line}");
                assert_eq!(line["scenario"], scenario, "{line}");
                assert_eq!(line["concurrency"], concurrency, "{line}");
                assert_eq!(line["errors"], 0, "{line}");
                assert_eq!(line["msgs"], line["ops"], "{line}");
                assert!(line["ops"].as_u64().unwrap() > 0, "{line}");
                assert!(line["latency_us"]["p50"].as_f64().unwrap() > 0.0, "{line}");
                assert!(line.get("wire_bytes_per_msg").is_none(), "{line}");
                assert!(line.get("early_ops").is_none(), "{line}");
            }
        }
    }
}

/// 64 Connect client streams of 100 small messages, each message a DATA frame of its own, which
/// the server must hold unread without h2 closing the connection for too many small DATA frames,
/// as it did with connect-rust's adaptive window (see `CONNECT_CONNECTION_WINDOW` in server.rs).
#[test]
fn connect_server_takes_many_client_streams_of_small_messages() {
    let server = Server::start("small-frames");
    let line = server.bench(
        "connect",
        &[
            "--scenario",
            "client-stream",
            "--size",
            "64",
            "--concurrency",
            "64",
            "--messages",
            "100",
            "--duration",
            "0.5",
            "--warmup",
            "0.1",
        ],
    );
    check(&line, "connect", "client-stream", 64);
}

/// The structured payload runs the four Echo scenarios over both transports, and the result line
/// says what a request of it costs: more for larger messages, and less than the records text the
/// message of that size stands for.
#[test]
fn bench_runs_the_structured_payload_in_the_echo_scenarios() {
    let server = Server::start("structured");
    for transport in TRANSPORTS {
        for scenario in SCENARIOS {
            let bytes: Vec<f64> = ["64", "1024"]
                .into_iter()
                .map(|size| {
                    let line = server.bench(
                        transport,
                        &[
                            "--scenario",
                            scenario,
                            "--size",
                            size,
                            "--concurrency",
                            "2",
                            "--messages",
                            "10",
                            "--payload",
                            "structured",
                            "--duration",
                            "0.3",
                            "--warmup",
                            "0.05",
                        ],
                    );
                    check(&line, transport, scenario, 2);
                    assert_eq!(line["payload"], "structured", "{line}");
                    line["payload_bytes"].as_f64().unwrap()
                })
                .collect();
            assert!(
                0.0 < bytes[0] && bytes[0] < bytes[1] && bytes[1] < 1024.0,
                "{transport} {scenario}: {bytes:?}"
            );
        }
    }
}

/// The text payloads report their encoded size too: the message field and its tag and length.
#[test]
fn bench_reports_the_encoded_size_of_the_payload() {
    let server = Server::start("payload-bytes");
    for (payload, size, want) in [("repeat", "64", 66.0), ("records", "1024", 1027.0)] {
        let line = server.bench(
            "grpc",
            &[
                "--scenario",
                "unary",
                "--size",
                size,
                "--payload",
                payload,
                "--duration",
                "0.2",
                "--warmup",
                "0.05",
            ],
        );
        assert_eq!(line["payload_bytes"].as_f64().unwrap(), want, "{line}");
    }
}

#[test]
fn bench_compresses_records_in_every_mode() {
    let server = Server::start("compression");
    for transport in TRANSPORTS {
        let mut wire = Vec::new();
        for compression in ["none", "gzip", "zstd"] {
            let line = server.bench(
                transport,
                &[
                    "--scenario",
                    "bidi",
                    "--size",
                    "1024",
                    "--concurrency",
                    "2",
                    "--payload",
                    "records",
                    "--compression",
                    compression,
                    "--duration",
                    "0.3",
                    "--warmup",
                    "0.05",
                ],
            );
            check(&line, transport, "bidi", 2);
            assert_eq!(line["compression"], compression, "{line}");
            assert_eq!(line["payload"], "records", "{line}");
            wire.push(line["wire_bytes_per_msg"].as_f64().unwrap());
        }
        // Both directions of every round trip are compressed.
        assert!(
            wire[1] < wire[0] * 0.75 && wire[2] < wire[0] * 0.75,
            "{transport}: {wire:?}"
        );
    }
}

#[test]
fn bench_reports_slow_and_timeline_when_asked() {
    let server = Server::start("options");
    for transport in TRANSPORTS {
        let line = server.bench(
            transport,
            &[
                "--scenario",
                "unary",
                "--duration",
                "0.3",
                "--warmup",
                "0.05",
                "--slow-us",
                "1",
                "--timeline-ms",
                "100",
            ],
        );
        assert_eq!(line["slow"], line["ops"], "{line}");
        let timeline = &line["timeline"];
        assert_eq!(timeline["bucket_ms"], 100, "{line}");
        assert_eq!(timeline["msgs"].as_array().unwrap().len(), 3, "{line}");
        let counted: u64 = timeline["msgs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|count| count.as_u64().unwrap())
            .sum();
        assert_eq!(counted, line["msgs"].as_u64().unwrap(), "{line}");
        // The timeline starts with the window.
        assert_eq!(
            timeline["start_unix_us"], line["window_start_unix_us"],
            "{line}"
        );
    }
}

#[test]
fn bench_says_when_it_could_not_connect() {
    let certificates = Certificates::new("unconnected");
    // A port nothing listens on: bind one, then close it.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for transport in TRANSPORTS.into_iter().chain(REST_TRANSPORTS) {
        let output = Command::new(BIN)
            .args(["bench", "--addr", &format!("127.0.0.1:{port}")])
            .args([
                "--ca",
                &certificates.path("ca.pem"),
                "--transport",
                transport,
            ])
            .args(["--scenario", "unary"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("could not connect"), "{stderr}");
    }
}

#[test]
fn bench_refuses_what_it_does_not_run() {
    for args in [
        &["--transport", "quic", "--scenario", "unary"][..],
        &["--scenario", "paced"],
        &["--scenario", "unary", "--metadata-size", "9000"],
        &["--scenario", "unary", "--compression", "dictionary"],
        &["--scenario", "server-stream", "--compression", "gzip"],
        &["--scenario", "unary", "--slow-us", "-1"],
        // The first-call scenarios run without compression, and the baselines have no early data.
        &["--scenario", "first-call", "--compression", "gzip"],
        &["--scenario", "first-call-resumed", "--compression", "zstd"],
        &["--scenario", "first-call-early"],
        // The structured payload runs the four Echo scenarios only.
        &["--scenario", "first-call", "--payload", "structured"],
        &[
            "--scenario",
            "first-call-resumed",
            "--payload",
            "structured",
        ],
        // A REST service streams no requests, and has gzip only.
        &["--transport", "rest", "--scenario", "client-stream"],
        &["--transport", "rest-h1", "--scenario", "bidi"],
        &[
            "--transport",
            "rest",
            "--scenario",
            "unary",
            "--compression",
            "zstd",
        ],
    ] {
        let output = Command::new(BIN)
            .args(["bench", "--addr", "127.0.0.1:1", "--ca", "ca.pem"])
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?} ran");
    }
    let output = Command::new(BIN).output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("server|bench"));
}

/// A TCP relay in front of a server's port that counts the connections it accepts and the bytes
/// it carries both ways: what the REST client, whose connections reqwest makes itself, cannot.
struct Relay {
    addr: String,
    connections: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
}

impl Relay {
    fn start(target: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let connections = Arc::new(AtomicU64::new(0));
        let bytes = Arc::new(AtomicU64::new(0));
        let (accepted, carried) = (Arc::clone(&connections), Arc::clone(&bytes));
        std::thread::spawn(move || {
            for client in listener.incoming() {
                let Ok(client) = client else { return };
                accepted.fetch_add(1, Ordering::Relaxed);
                let server = TcpStream::connect(&target).unwrap();
                for (from, to) in [
                    (client.try_clone().unwrap(), server.try_clone().unwrap()),
                    (server, client),
                ] {
                    from.set_nodelay(true).unwrap();
                    let carried = Arc::clone(&carried);
                    std::thread::spawn(move || relay(from, to, &carried));
                }
            }
        });
        Self {
            addr,
            connections,
            bytes,
        }
    }
}

/// Copies `from` to `to`, counting the bytes, until either ends.
fn relay(mut from: TcpStream, mut to: TcpStream, bytes: &AtomicU64) {
    let mut buffer = [0; 65536];
    while let Ok(read @ 1..) = from.read(&mut buffer) {
        bytes.fetch_add(read as u64, Ordering::Relaxed);
        if to.write_all(&buffer[..read]).is_err() {
            break;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
}

/// Both REST transports run their scenarios with every payload they take, one worker and four,
/// checking each response's HTTP version, and send the pad header.
#[test]
fn bench_runs_every_rest_scenario() {
    let server = Server::start("rest");
    for transport in REST_TRANSPORTS {
        for scenario in REST_SCENARIOS {
            for payload in ["repeat", "records", "structured"] {
                for concurrency in [1, 4] {
                    let workers = concurrency.to_string();
                    let line = server.bench(
                        transport,
                        &[
                            "--scenario",
                            scenario,
                            "--size",
                            "1024",
                            "--concurrency",
                            &workers,
                            "--messages",
                            "10",
                            "--payload",
                            payload,
                            "--metadata-size",
                            "100",
                            "--duration",
                            "0.3",
                            "--warmup",
                            "0.05",
                        ],
                    );
                    check(&line, transport, scenario, concurrency);
                    assert_eq!(line["payload"], payload, "{line}");
                    assert_eq!(line["metadata_size"], 100, "{line}");
                }
            }
        }
    }
}

/// `rest` runs every worker over one HTTP/2 connection, and `rest-h1` keeps a pool of HTTP/1.1
/// connections. reqwest does not cap it: workers that call before their last connection is back
/// in the pool open more, about two per worker in all, which then stay. A pool that churned,
/// opening connections for most calls, would open hundreds in a window; four per worker is the
/// most this allows.
#[test]
fn rest_connections() {
    const WORKERS: u64 = 8;
    let server = Server::start("rest-connections");
    for (transport, most) in [("rest", 1), ("rest-h1", 4 * WORKERS)] {
        let relay = Relay::start(server.addr(transport));
        let workers = WORKERS.to_string();
        let line = server.bench_at(
            &relay.addr,
            transport,
            &[
                "--scenario",
                "unary",
                "--concurrency",
                &workers,
                "--duration",
                "0.5",
                "--warmup",
                "0.1",
            ],
        );
        check(&line, transport, "unary", WORKERS);
        let connections = relay.connections.load(Ordering::Relaxed);
        assert!(
            (1..=most).contains(&connections),
            "{transport}: {connections} connections, want 1 to {most}"
        );
    }
}

/// gzip shrinks a unary call of 1 KiB records messages to less than 60% of its bytes: so much
/// shows that the server gzips its answers too, not only that the client gzips its requests.
#[test]
fn rest_gzip_shrinks_both_directions() {
    let server = Server::start("rest-gzip");
    for transport in REST_TRANSPORTS {
        let per_call: Vec<f64> = ["none", "gzip"]
            .into_iter()
            .map(|compression| {
                let relay = Relay::start(server.addr(transport));
                let line = server.bench_at(
                    &relay.addr,
                    transport,
                    &[
                        "--scenario",
                        "unary",
                        "--size",
                        "1024",
                        "--payload",
                        "records",
                        "--compression",
                        compression,
                        "--duration",
                        "0.3",
                        "--warmup",
                        "0",
                    ],
                );
                check(&line, transport, "unary", 1);
                assert_eq!(line["compression"], compression, "{line}");
                let calls = line["ops"].as_u64().unwrap();
                #[allow(clippy::cast_precision_loss)]
                let per_call = relay.bytes.load(Ordering::Relaxed) as f64 / calls as f64;
                per_call
            })
            .collect();
        assert!(per_call[1] < 0.6 * per_call[0], "{transport}: {per_call:?}");
    }
}
