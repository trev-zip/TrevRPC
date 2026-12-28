//! An Echo server that answers as the interop servers do, where the clients of these tests look, and
//! the libraries cargo built.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use tokio::process::Command;
use tokio::sync::Notify;
use trevrpc::server::{DevelopmentCertificate, RequestContext, RouteOptions, Server};
use trevrpc::{BoxStream, MethodDelivery, RpcKind, Status};

/// More calls than a client of these tests has open at once.
const MAX_CALLS: usize = 4096;

/// What the server saw.
#[derive(Default)]
pub struct Seen {
    pub datagrams: AtomicU64,
    pub bidi_calls: AtomicU64,
    /// Calls whose requests reached their end.
    pub finished: AtomicU64,
    /// Calls that are over, whichever way.
    pub ended: AtomicU64,
}

struct Ended(Arc<Seen>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.ended.fetch_add(1, Ordering::Relaxed);
    }
}

/// Answers `interop-header` with a header and a trailer, as the interop servers do.
fn answer_header(context: &RequestContext) -> Result<(), Status> {
    let Some(value) = context.metadata().get("interop-header") else {
        return Ok(());
    };
    context.set_response_header("interop-header", value.clone())?;
    context.set_response_metadata("interop-trailer", value.clone())
}

/// Echoes each request, which reads the same as the response to it.
fn echo(
    seen: &Arc<Seen>,
    context: RequestContext,
    requests: BoxStream<Bytes>,
) -> BoxStream<Vec<u8>> {
    seen.bidi_calls.fetch_add(1, Ordering::Relaxed);
    let state = (requests, context, Ended(Arc::clone(seen)));
    Box::pin(futures_util::stream::unfold(
        state,
        |(mut requests, context, ended)| async move {
            if let Some(request) = requests.next().await {
                return Some((
                    request.map(|body| body.to_vec()),
                    (requests, context, ended),
                ));
            }
            let datagrams = context.datagram_requests_received();
            ended.0.datagrams.fetch_add(datagrams, Ordering::Relaxed);
            ended.0.finished.fetch_add(1, Ordering::Relaxed);
            None
        },
    ))
}

/// Hands over the first of `requests`, and the others once `release` is notified. Until then the
/// call takes no more of them than the runtime buffers.
fn held(requests: BoxStream<Bytes>, release: Arc<Notify>) -> BoxStream<Bytes> {
    Box::pin(requests.enumerate().then(move |(index, request)| {
        let release = Arc::clone(&release);
        async move {
            if index == 1 {
                release.notified().await;
            }
            request
        }
    }))
}

fn routes(seen: &Arc<Seen>) -> Server {
    let mut server = Server::new();
    // The clients open hundreds of calls at once and cancel most of them right away. A server that
    // falls behind, as under a busy CI machine, still holds the cancelled ones when the next calls
    // arrive, and the default limits would turn those away as Unavailable: these tests are about
    // how a call's events interleave, not about admission. A limit, rather than none, keeps the
    // connection receive window the default limit gives.
    let options = server
        .options()
        .clone()
        .with_max_concurrent_streams_per_connection(Some(MAX_CALLS))
        .with_max_concurrent_requests(Some(MAX_CALLS));
    server.set_options(options);
    server.route_with_context(
        "/trevrpc.interop.v1.Echo/Unary",
        |context, body| async move {
            // An EchoRequest that is only `fail_code: 8`.
            if *body == [0x18, 8] {
                let status = Status::resource_exhausted("asked to");
                return Err(status.with_retry_delay(Duration::from_millis(1500)).into());
            }
            answer_header(&context)?;
            Ok(body.to_vec())
        },
    );
    // Answers with its requests, one after the other.
    server.route_streaming_with_options(
        "/trevrpc.interop.v1.Echo/ClientStream",
        RpcKind::ClientStreaming,
        RouteOptions::new(),
        |context, _first, mut requests: BoxStream<Bytes>| async move {
            answer_header(&context)?;
            let mut all = Vec::new();
            while let Some(request) = requests.next().await {
                all.extend_from_slice(&request?);
            }
            let response: BoxStream<Vec<u8>> =
                Box::pin(futures_util::stream::iter([Ok::<_, trevrpc::Error>(all)]));
            Ok(response)
        },
    );
    // Answers with its request, as often as `interop-count` says.
    server.route_streaming_with_options(
        "/trevrpc.interop.v1.Echo/ServerStream",
        RpcKind::ServerStreaming,
        RouteOptions::new(),
        |context, first, _requests: BoxStream<Bytes>| async move {
            answer_header(&context)?;
            let count = context
                .metadata()
                .get("interop-count")
                .and_then(|count| std::str::from_utf8(count).ok()?.parse::<usize>().ok())
                .unwrap_or(1);
            let body = first.to_vec();
            let responses = std::iter::repeat_n(body, count).map(Ok::<_, trevrpc::Error>);
            let responses: BoxStream<Vec<u8>> = Box::pin(futures_util::stream::iter(responses));
            Ok(responses)
        },
    );
    for (path, delivery) in [
        ("/trevrpc.interop.v1.Echo/Bidi", MethodDelivery::RELIABLE),
        (
            "/trevrpc.interop.v1.UnreliableEcho/Bidi",
            MethodDelivery::UNRELIABLE,
        ),
        (
            "/trevrpc.interop.v1.DroppableEcho/Bidi",
            MethodDelivery::DROPPABLE,
        ),
    ] {
        let seen = Arc::clone(seen);
        server.route_streaming_with_options(
            path,
            RpcKind::BidirectionalStreaming,
            RouteOptions::new().with_delivery(delivery),
            move |context, _first, requests| {
                let answered = answer_header(&context);
                let responses = echo(&seen, context, requests);
                async move {
                    answered?;
                    Ok(responses)
                }
            },
        );
    }

    // A DroppableEcho that falls behind until a call of Release, for one call.
    let release = Arc::new(Notify::new());
    let released = Arc::clone(&release);
    let seen = Arc::clone(seen);
    server.route_streaming_with_options(
        "/trevrpc.ffi.test.HeldEcho/Bidi",
        RpcKind::BidirectionalStreaming,
        RouteOptions::new().with_delivery(MethodDelivery::DROPPABLE),
        move |context, _first, requests| {
            let responses = echo(&seen, context, held(requests, Arc::clone(&released)));
            async move { Ok(responses) }
        },
    );
    server.route_with_context(
        "/trevrpc.ffi.test.HeldEcho/Release",
        move |_context, _body| {
            release.notify_one();
            async { Ok(Vec::new()) }
        },
    );
    server
}

/// Runs `program`, which must exit with success, and returns what it printed.
pub async fn finish(program: &mut Command) -> String {
    let output = program.kill_on_drop(true).output();
    let output = tokio::time::timeout(Duration::from_mins(1), output)
        .await
        .expect("the program should finish")
        .expect("the program should run");
    let printed = String::from_utf8_lossy(&output.stdout).into_owned();
    let errors = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{printed}{errors}");
    // Such as a panic of the library, which it catches.
    assert_eq!(errors, "", "the program should print no errors");
    printed
}

/// Runs `client` with the URL and the root certificate of a server of its own, which must exit with
/// success, and returns what it printed and what the server saw.
pub async fn run(mut client: Command, dir: &Path) -> (String, Arc<Seen>) {
    let certificate = DevelopmentCertificate::new().expect("a certificate");
    let roots = dir.join("roots.pem");
    std::fs::write(&roots, certificate.pem().expect("a PEM certificate")).expect("written roots");

    let seen = Arc::new(Seen::default());
    let server = routes(&seen);
    let config = server
        .quic_config(certificate.server_config())
        .expect("a QUIC configuration");
    let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let endpoint = quinn::Endpoint::server(config, loopback).expect("an endpoint");
    let addr = endpoint.local_addr().expect("a local address");
    let serving = tokio::spawn(server.serve(endpoint));

    client.arg(format!("https://{addr}")).arg(&roots);
    let printed = finish(&mut client).await;

    // The server hears of the end of every call it saw, cancelled ones included.
    let ended = async {
        while seen.ended.load(Ordering::Relaxed) < seen.bidi_calls.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), ended)
        .await
        .expect("every call should end on the server");
    serving.abort();
    (printed, seen)
}

/// The directory cargo built the crate's libraries in, next to the test.
pub fn libraries() -> PathBuf {
    let test = std::env::current_exe().expect("the test has a path");
    test.ancestors()
        .find(|dir| dir.join("libtrevrpc_ffi.so").exists())
        .expect("cargo should have built the shared library")
        .to_owned()
}
