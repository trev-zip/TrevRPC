//! Asynchronous admission of browser sessions, over `WebTransport` and over `QMux` on WebSocket:
//! what ends the wait for its answer, and what becomes of the session.
//!
//! The tests run on one thread, with the server's, so an admission that held one would hang them.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::StatusCode;
use quinn::rustls::pki_types::CertificateDer;
use tokio::sync::{mpsc, oneshot};
use trevrpc::server::{Server, ServerOptions, WebTransportAdmission, WebTransportAdmissionRequest};

use crate::support::{self, Serving, TestResult, webtransport};
use crate::tcp_integration::{
    EchoFallback, fallback_options, http3_exchange, http3_sender, websocket_session,
    websocket_session_at,
};

/// Less than the graceful shutdown timeout, so that a server that waits for that fails the test.
const TEST_TIMEOUT: Duration = Duration::from_secs(20);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(60);
const ORIGIN: &str = "https://app.example.test";

/// The transports of browser sessions.
#[derive(Clone, Copy, Debug)]
enum Browser {
    WebTransport,
    WebSocket,
}

const BROWSERS: [Browser; 2] = [Browser::WebTransport, Browser::WebSocket];

/// A session of either, which a test only opens and closes.
enum Session {
    WebTransport(
        #[allow(dead_code)] webtransport::Client,
        webtransport::Session,
    ),
    WebSocket(trevrpc::qmux::Session),
}

impl Session {
    async fn close(self) -> TestResult {
        match self {
            Self::WebTransport(_client, session) => session.close(0, "done").await?,
            Self::WebSocket(session) => session.close(0, "done"),
        }
        Ok(())
    }
}

/// Asks for a session from a page of [`ORIGIN`], or returns the status that refuses it.
async fn open(browser: Browser, server: &Serving) -> TestResult<Result<Session, StatusCode>> {
    open_at(browser, server.udp, server.tcp, &server.cert).await
}

async fn open_at(
    browser: Browser,
    udp: SocketAddr,
    tcp: SocketAddr,
    cert: &CertificateDer<'static>,
) -> TestResult<Result<Session, StatusCode>> {
    match browser {
        Browser::WebTransport => {
            let client = webtransport::Client::new(cert)?;
            let uri = format!("https://{udp}/trevrpc").parse()?;
            let request = webtransport::ConnectRequest::new(uri)
                .with_header(http::header::ORIGIN, http::HeaderValue::from_static(ORIGIN));
            match client.connect(request).await {
                Ok(session) => Ok(Ok(Session::WebTransport(client, session))),
                Err(webtransport::ConnectError::Rejected(status)) => Ok(Err(status)),
                Err(webtransport::ConnectError::Failed(error)) => Err(error),
            }
        }
        Browser::WebSocket => Ok(websocket_session_at(tcp, cert, ORIGIN, "qmux-02.trevrpc-1")
            .await?
            .map(Session::WebSocket)),
    }
}

/// A session that waits for its admission.
struct Asked {
    method: String,
    origin: Option<String>,
    answer: oneshot::Sender<bool>,
    /// How long the admission waited, once the server dropped it.
    dropped: oneshot::Receiver<Duration>,
}

impl Asked {
    /// Waits until the server ends the wait, for another reason than that it took too long.
    async fn given_up(self) -> TestResult {
        let waited = within!(TEST_TIMEOUT, self.dropped)??;
        ensure!(
            waited < WebTransportAdmission::TIMEOUT,
            "the admission ended only after {waited:?}"
        );
        Ok(())
    }
}

/// Says when it is dropped, and how long after it was made.
struct Waiting(Instant, Option<oneshot::Sender<Duration>>);

impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some(dropped) = self.1.take() {
            let _ = dropped.send(self.0.elapsed());
        }
    }
}

/// An admission whose answers the test gives, to the requests it receives.
fn asking() -> (WebTransportAdmission, mpsc::UnboundedReceiver<Asked>) {
    let (asks, asked) = mpsc::unbounded_channel();
    let admission = WebTransportAdmission::new_async(move |request| {
        let (answer, answered) = oneshot::channel();
        let (dropping, dropped) = oneshot::channel();
        let waiting = Waiting(Instant::now(), Some(dropping));
        let _ = asks.send(Asked {
            method: request.method.to_owned(),
            origin: request.origin.map(ToOwned::to_owned),
            answer,
            dropped,
        });
        async move {
            let _waiting = waiting;
            answered.await.unwrap_or(false)
        }
    });
    (admission, asked)
}

async fn serve(options: ServerOptions, admission: WebTransportAdmission) -> TestResult<Serving> {
    let mut server = Server::new();
    server.set_options(
        options
            .with_webtransport_enabled(true)
            .with_webtransport_admission(Some(admission))
            .with_graceful_shutdown_timeout(Some(SHUTDOWN_TIMEOUT)),
    );
    support::serve(server, support::self_signed()?).await
}

async fn next(asked: &mut mpsc::UnboundedReceiver<Asked>) -> TestResult<Asked> {
    Ok(within!(TEST_TIMEOUT, asked.recv())?.ok_or("the server is gone")?)
}

#[tokio::test]
async fn sessions_wait_for_the_answer() -> TestResult {
    let (admission, mut asked) = asking();
    let server = serve(ServerOptions::new(), admission).await?;
    for (browser, method) in BROWSERS.into_iter().zip(["CONNECT", "GET"]) {
        for answer in [Some(true), Some(false), None] {
            let opening = open(browser, &server);
            tokio::pin!(opening);
            let request = tokio::select! {
                request = next(&mut asked) => request?,
                opened = &mut opening => {
                    return Err(format!("{browser:?} opened: {}", opened?.is_ok()).into());
                }
            };
            ensure_eq!(request.method, method);
            ensure_eq!(request.origin.as_deref(), Some(ORIGIN));
            // Meanwhile the server answers others.
            let (other, ()) = tokio::join!(open(browser, &server), async {
                if let Ok(other) = next(&mut asked).await {
                    let _ = other.answer.send(true);
                }
            });
            other?
                .map_err(|status| format!("{browser:?} was refused with {status}"))?
                .close()
                .await?;
            match answer {
                Some(answer) => {
                    let _ = request.answer.send(answer);
                }
                None => drop(request.answer),
            }
            match within!(TEST_TIMEOUT, opening)?? {
                Ok(session) => {
                    ensure_eq!(answer, Some(true), "{browser:?}");
                    session.close().await?;
                }
                Err(status) => {
                    ensure!(answer != Some(true), "{browser:?} was refused");
                    ensure_eq!(status, StatusCode::FORBIDDEN, "{browser:?}");
                }
            }
        }
    }
    server.stop(TEST_TIMEOUT).await
}

/// A session that waits holds a connection, which it frees once its client leaves.
#[tokio::test]
async fn a_client_that_leaves_ends_the_wait_and_frees_its_connection() -> TestResult {
    for browser in BROWSERS {
        let (admission, mut asked) = asking();
        let options = ServerOptions::new().with_max_concurrent_connections(Some(1));
        let server = serve(options, admission).await?;
        let request = {
            let opening = open(browser, &server);
            tokio::pin!(opening);
            let request = tokio::select! {
                request = next(&mut asked) => request?,
                _ = &mut opening => return Err(format!("{browser:?} did not wait").into()),
            };
            for other in BROWSERS {
                let refused = within!(TEST_TIMEOUT, open(other, &server))?;
                ensure!(refused.is_err(), "{other:?} got past the connection limit");
            }
            ensure!(asked.try_recv().is_err(), "the admission was asked again");
            request
        };
        // The client dropped its connection.
        request.given_up().await?;

        // The server lets go of the connection right after that.
        let answers = async {
            while let Ok(request) = next(&mut asked).await {
                let _ = request.answer.send(true);
            }
        };
        let reopen = async {
            loop {
                if let Ok(Ok(session)) = open(browser, &server).await {
                    return session.close().await;
                }
                tokio::task::yield_now().await;
            }
        };
        within!(TEST_TIMEOUT, async {
            tokio::select! {
                closed = reopen => closed,
                () = answers => Err("no request came".into()),
            }
        })??;
        server.stop(TEST_TIMEOUT).await?;
    }
    Ok(())
}

/// A client can give up its session alone, and use the HTTP/3 connection for others.
#[tokio::test]
async fn a_connect_request_that_is_given_up_leaves_its_connection() -> TestResult {
    let (admission, mut asked) = asking();
    let fallback = EchoFallback::default();
    let server = serve(fallback_options(ServerOptions::new(), &fallback), admission).await?;
    let (_endpoint, mut sender) = http3_sender(&server, true).await?;
    let port = server.udp.port();
    let connect = || {
        http::Request::builder()
            .method(http::Method::CONNECT)
            .uri(format!("https://localhost:{port}/trevrpc"))
            .extension(h3::ext::Protocol::WEB_TRANSPORT)
            .body(())
    };

    // By resetting its side of the stream alone, and by stopping the server's alone.
    let mut reset = sender.send_request(connect()?).await?;
    let request = next(&mut asked).await?;
    reset.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
    request.given_up().await?;
    let mut stopped = sender.send_request(connect()?).await?;
    let request = next(&mut asked).await?;
    stopped.stop_sending(h3::error::Code::H3_REQUEST_CANCELLED);
    request.given_up().await?;

    let get = http::Request::get(format!("https://localhost:{port}/app/index.html")).body(())?;
    let (response, _) = http3_exchange(&mut sender, get, Bytes::new()).await?;
    ensure_eq!(response.status(), StatusCode::OK);
    let mut session = sender.send_request(connect()?).await?;
    let request = next(&mut asked).await?;
    let _ = request.answer.send(true);
    let response = within!(TEST_TIMEOUT, session.recv_response())??;
    ensure_eq!(response.status(), StatusCode::OK);
    drop((reset, stopped, session));
    server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn shutdown_ends_the_wait() -> TestResult {
    for browser in BROWSERS {
        let (admission, mut asked) = asking();
        let server = serve(ServerOptions::new(), admission).await?;
        let Serving { udp, tcp, cert, .. } = &server;
        let (udp, tcp, cert) = (*udp, *tcp, cert.clone());
        let opening = tokio::spawn(async move { open_at(browser, udp, tcp, &cert).await });
        // The test keeps the request, so that only the server can end the wait.
        let request = next(&mut asked).await?;
        server.stop(TEST_TIMEOUT).await?;
        // The refusal may not get out before the connection closes.
        if let Ok(opened) = within!(TEST_TIMEOUT, opening)?? {
            ensure_eq!(opened.err(), Some(StatusCode::SERVICE_UNAVAILABLE));
        }
        request.given_up().await?;
    }
    Ok(())
}

/// The protocols a client offers are checked first, so that nobody is asked in vain.
#[tokio::test]
async fn a_session_of_another_protocol_is_not_asked_about() -> TestResult {
    let (admission, mut asked) = asking();
    let server = serve(ServerOptions::new(), admission).await?;
    let client = webtransport::Client::new(&server.cert)?;
    let uri = format!("https://127.0.0.1:{}/trevrpc", server.udp.port()).parse()?;
    let request = webtransport::ConnectRequest::new(uri).with_protocol("trevrpc-2");
    match client.connect(request).await {
        Err(webtransport::ConnectError::Rejected(status)) => {
            ensure_eq!(status, StatusCode::BAD_REQUEST);
        }
        Err(error) => return Err(error.into()),
        Ok(_) => return Err("the session was accepted".into()),
    }
    ensure_eq!(
        websocket_session(&server, ORIGIN, "chat").await?.err(),
        Some(StatusCode::BAD_REQUEST)
    );
    ensure!(asked.try_recv().is_err(), "the admission was asked");
    server.stop(TEST_TIMEOUT).await
}

/// `admits` is for admissions that call others, where an asynchronous one has no answer.
#[test]
fn an_asynchronous_admission_refuses_where_it_cannot_wait() {
    let request = WebTransportAdmissionRequest {
        remote_addr: ([127, 0, 0, 1], 1).into(),
        method: "GET",
        path: "/trevrpc",
        authority: None,
        origin: None,
        secure: true,
        headers: &[],
    };
    assert!(WebTransportAdmission::new(|_| true).admits(&request));
    assert!(!WebTransportAdmission::new_async(|_| async { true }).admits(&request));
}
