//! The certificates that clients present, as authorizers, interceptors, handlers and the HTTP fallback
//! see them over every transport, on full and resumed TLS handshakes and in 0-RTT early data.

use std::collections::HashSet;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use quinn::rustls;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, SerialNumber};
use rustls::client::{ClientSessionStore, Resumption};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use trevrpc::client::{CallOptions, Channel, ChannelConfig, QmuxTransport, StreamingRpcTransport};
use trevrpc::fallback::{FallbackBody, HttpFallback};
use trevrpc::server::{
    AuthorizationRequest, Authorizer, Finish, Interceptor, RequestContext, RouteOptions, Server,
    ServerOptions, WebTransportAdmission,
};
use trevrpc::{BoxStream, ClientCertificates, RpcKind, ServerTlsConfig, Status};

use crate::early_data::{CountedTickets, Relay};
use crate::greeter::{self, greeter_paths};
use crate::support::{self, ClientVerifier, Serving, TestResult, WebTransportRpc, webtransport};
use crate::tcp_integration::{
    connect_tls_with, http1_exchange, http2_request, http2_sender_on, http3_exchange,
    http3_sender_with, unary_frame, websocket_session_on,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
/// A server-streaming method, whose calls are authorized elsewhere than unary ones.
const STREAM: &str = greeter_paths::LOTS_OF_REPLIES;

type Chain = Vec<CertificateDer<'static>>;

/// What one of the server's hooks saw.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Seen {
    by: &'static str,
    chain: Chain,
    early_data: bool,
}

/// What the server's hooks saw since the last time.
#[derive(Clone, Default)]
struct Record(Arc<Mutex<Vec<Seen>>>);

impl Record {
    fn add(&self, by: &'static str, certificates: &ClientCertificates, early_data: bool) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Seen {
                by,
                chain: certificates.to_vec(),
                early_data,
            });
    }

    fn take(&self) -> Vec<Seen> {
        std::mem::take(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

#[trevrpc::async_trait]
impl Authorizer for Record {
    async fn authorize(&self, request: &AuthorizationRequest<'_>) -> Result<(), Status> {
        self.add(
            "authorizer",
            request.client_certificates,
            request.early_data,
        );
        Ok(())
    }
}

#[trevrpc::async_trait]
impl Interceptor for Record {
    async fn intercept(&self, context: &mut RequestContext) -> Result<Option<Finish>, Status> {
        self.add(
            "interceptor",
            context.client_certificates(),
            context.early_data(),
        );
        Ok(None)
    }
}

impl tower_service::Service<http::Request<FallbackBody>> for Record {
    type Response = http::Response<http_body_util::Empty<Bytes>>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<FallbackBody>) -> Self::Future {
        if let Some(certificates) = request.extensions().get::<ClientCertificates>() {
            self.add("fallback", certificates, false);
        }
        Box::pin(async { Ok(http::Response::new(http_body_util::Empty::new())) })
    }
}

/// The serial number of the client's certificate.
const SERIAL: u64 = 1;

/// A client whose certificate an intermediate authority issued.
struct Identity {
    root: CertificateDer<'static>,
    intermediate: Issuer<'static, KeyPair>,
    chain: Chain,
    key: PrivateKeyDer<'static>,
}

fn identity() -> TestResult<Identity> {
    let authority = |name: &str| -> TestResult<CertificateParams> {
        let mut params = CertificateParams::new([name.to_owned()])?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Ok(params)
    };
    let (params, key) = (authority("root")?, KeyPair::generate()?);
    let root = params.self_signed(&key)?;
    let issuer = Issuer::new(params, key);
    let (params, key) = (authority("intermediate")?, KeyPair::generate()?);
    let intermediate = params.signed_by(&key, &issuer)?;
    let issuer = Issuer::new(params, key);
    let key = KeyPair::generate()?;
    let mut params = CertificateParams::new(["client".to_owned()])?;
    params.serial_number = Some(SerialNumber::from(SERIAL));
    let client = params.signed_by(&key, &issuer)?;
    Ok(Identity {
        root: root.into(),
        intermediate: issuer,
        chain: vec![client.into(), intermediate.into()],
        key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
    })
}

impl Identity {
    fn roots(&self) -> TestResult<rustls::RootCertStore> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.root.clone())?;
        Ok(roots)
    }
}

struct Fixture {
    server: Serving,
    record: Record,
    verifier: Arc<ClientVerifier>,
    identity: Identity,
}

/// Serves with every transport to clients with a certificate and to those without one. Asks the
/// verifier about clients that resume too.
async fn fixture() -> TestResult<Fixture> {
    let identity = identity()?;
    let verifier = ClientVerifier::new(
        WebPkiClientVerifier::builder_with_provider(
            identity.roots()?.into(),
            trevrpc::crypto::provider(),
        )
        .allow_unauthenticated()
        .build()?,
    );
    let (cert, server_key) = support::self_signed_key()?;
    let tls = ServerTlsConfig::with_client_cert_verifier(
        trevrpc::crypto::server_config_builder(),
        Arc::<ClientVerifier>::clone(&verifier),
        |builder| builder.with_single_cert(vec![cert.clone()], server_key),
    )?;

    let record = Record::default();
    let mut server = Server::new();
    server.set_options(
        ServerOptions::new()
            .with_early_data(true)
            .with_webtransport_enabled(true)
            .with_webtransport_admission(Some(WebTransportAdmission::new(|_| true)))
            .with_http_fallback(Some(HttpFallback::new(record.clone())))
            .with_graceful_shutdown_timeout(Some(Duration::from_millis(500))),
    );
    server.set_authorizer(record.clone());
    server.add_interceptor(record.clone());
    let handler = record.clone();
    server.route_with_options(
        greeter_paths::SAY_HELLO,
        RouteOptions::new().with_early_data(),
        move |context, body| {
            handler.add(
                "handler",
                context.client_certificates(),
                context.early_data(),
            );
            async move { Ok(body.to_vec()) }
        },
    );
    let handler = record.clone();
    server.route_streaming_with_options(
        STREAM,
        RpcKind::ServerStreaming,
        RouteOptions::new(),
        move |context, _, _| {
            handler.add(
                "handler",
                context.client_certificates(),
                context.early_data(),
            );
            let replies: BoxStream<Vec<u8>> = Box::pin(futures_util::stream::empty());
            async move { Ok(replies) }
        },
    );
    Ok(Fixture {
        server: support::serve(server, (cert, tls)).await?,
        record,
        verifier,
        identity,
    })
}

impl Fixture {
    /// The TLS configuration of a client, with the certificate if it is `certified`. Its clones
    /// resume each other's sessions, whose tickets it counts.
    fn client(&self, certified: bool) -> TestResult<(rustls::ClientConfig, Arc<CountedTickets>)> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.server.cert.clone())?;
        let builder = trevrpc::crypto::client_config_builder().with_root_certificates(roots);
        let mut tls = if certified {
            builder
                .with_client_auth_cert(self.identity.chain.clone(), self.identity.key.clone_key())?
        } else {
            builder.with_no_client_auth()
        };
        let tickets = CountedTickets::new();
        let store: Arc<dyn ClientSessionStore> = Arc::<CountedTickets>::clone(&tickets);
        tls.resumption = Resumption::store(store);
        Ok((tls, tickets))
    }

    fn expected(&self, certified: bool) -> Chain {
        if certified {
            self.identity.chain.clone()
        } else {
            Chain::new()
        }
    }
}

/// How a client reaches the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    Quic,
    WebTransport,
    Qmux,
    WebSocket,
    Http1,
    Http2,
    Http3,
}

fn with_alpn(mut tls: rustls::ClientConfig, alpn: &[u8]) -> rustls::ClientConfig {
    tls.alpn_protocols = vec![alpn.to_vec()];
    tls
}

async fn connect_channel(addr: SocketAddr, tls: rustls::ClientConfig) -> TestResult<Channel> {
    let config = ChannelConfig::new().with_early_data(true);
    let endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
    endpoint.set_default_client_config(config.quic_config(tls)?);
    Ok(Channel::connect_with_config(endpoint, addr, "localhost", config).await?)
}

async fn say_hello<T: StreamingRpcTransport>(transport: &T) -> TestResult {
    trevrpc::client::unary::<_, _, greeter::HelloReply, _>(
        transport,
        greeter_paths::SAY_HELLO,
        &greeter::HelloRequest::default(),
        CallOptions::default(),
        trevrpc::codec::Prost,
    )
    .early_data()
    .await?;
    Ok(())
}

/// A unary call, and one that streams its responses.
async fn calls<T: StreamingRpcTransport>(transport: &T) -> TestResult {
    use futures_util::StreamExt as _;

    say_hello(transport).await?;
    let replies = trevrpc::client::server_streaming::<_, _, greeter::HelloReply, _>(
        transport,
        STREAM,
        &greeter::HelloRequest::default(),
        CallOptions::default(),
        trevrpc::codec::Prost,
    )
    .await?
    .collect::<Vec<_>>()
    .await;
    ensure!(replies.is_empty(), "{replies:?}");
    Ok(())
}

/// Connects with `tls`, makes calls or a request, and closes the connection once `tickets` has a
/// session to resume.
async fn visit(
    way: Way,
    server: &Serving,
    tls: rustls::ClientConfig,
    tickets: &CountedTickets,
) -> TestResult {
    let uri = |port: u16| format!("https://localhost:{port}/page");
    let before = tickets.count();
    match way {
        Way::Quic => {
            let channel = connect_channel(server.udp, tls).await?;
            calls(&channel).await?;
            tickets.received_after(before).await?;
            channel.close();
        }
        Way::WebTransport => {
            let client = webtransport::Client::with_tls(tls)?;
            let uri = format!("https://{}/trevrpc", server.udp).parse()?;
            let session = client
                .connect(webtransport::ConnectRequest::new(uri))
                .await?;
            calls(&WebTransportRpc::new(session.clone())).await?;
            tickets.received_after(before).await?;
            session.close(0, "done").await?;
        }
        Way::Qmux => {
            let transport = QmuxTransport::connect(server.tcp, "localhost", tls).await?;
            calls(&transport).await?;
            tickets.received_after(before).await?;
            transport.close();
        }
        Way::WebSocket => {
            let tls = connect_tls_with(server.tcp, with_alpn(tls, b"http/1.1")).await?;
            let session = websocket_session_on(tls, "https://localhost", "qmux-02.trevrpc-1")
                .await?
                .map_err(|status| format!("WebSocket upgrade refused with {status}"))?;
            let (mut send, mut recv) = session.open_stream().await?;
            send.write_all(&unary_frame("websocket")?).await?;
            send.finish()?;
            recv.read_to_end(usize::MAX).await?;
            tickets.received_after(before).await?;
            session.close(0, "done");
        }
        Way::Http1 => {
            let tls = connect_tls_with(server.tcp, with_alpn(tls, b"http/1.1")).await?;
            let request = "GET /page HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            ensure_eq!(http1_exchange(tls, request).await?.0, http::StatusCode::OK);
            tickets.received_after(before).await?;
        }
        Way::Http2 => {
            let tls = connect_tls_with(server.tcp, with_alpn(tls, b"h2")).await?;
            let sender = http2_sender_on(tls).await?;
            let request = http::Request::get(uri(server.tcp.port())).body(())?;
            let (status, _, _) = http2_request(&sender, request, Bytes::new()).await?;
            ensure_eq!(status, http::StatusCode::OK);
            tickets.received_after(before).await?;
        }
        Way::Http3 => {
            let tls = with_alpn(tls, trevrpc::HTTP3_ALPN);
            let (_endpoint, mut sender) = http3_sender_with(server, false, tls).await?;
            let request = http::Request::get(uri(server.udp.port())).body(())?;
            let (response, _) = http3_exchange(&mut sender, request, Bytes::new()).await?;
            ensure_eq!(response.status(), http::StatusCode::OK);
            tickets.received_after(before).await?;
        }
    }
    Ok(())
}

/// Visits the server twice over `way`, with a certificate and without one.
async fn sees_the_certificates(way: Way) -> TestResult {
    let fixture = fixture().await?;
    let hooks: &[&str] = match way {
        Way::Http1 | Way::Http2 | Way::Http3 => &["fallback"],
        _ => &["authorizer", "interceptor", "handler"],
    };
    for certified in [true, false] {
        let (tls, tickets) = fixture.client(certified)?;
        let full = fixture.verifier.full_handshakes();
        for connection in ["full", "resumed"] {
            within!(
                TEST_TIMEOUT,
                visit(way, &fixture.server, tls.clone(), &tickets)
            )??;
            let seen = fixture.record.take();
            let by: HashSet<_> = seen.iter().map(|seen| seen.by).collect();
            ensure_eq!(by, hooks.iter().copied().collect(), "{connection}");
            for seen in seen {
                ensure_eq!(
                    seen.chain,
                    fixture.expected(certified),
                    "{} of a {connection} connection, certified: {certified}",
                    seen.by
                );
            }
        }
        // Only the first handshake was a full one.
        ensure_eq!(
            fixture.verifier.full_handshakes(),
            full.saturating_add(usize::from(certified))
        );
    }
    fixture.server.stop(TEST_TIMEOUT).await
}

/// Has the client's certificate revoked while it has a session, and visits the server again.
async fn refuses_a_revoked_client(way: Way) -> TestResult {
    let fixture = fixture().await?;
    let (tls, tickets) = fixture.client(true)?;
    let visit = || async {
        within!(
            TEST_TIMEOUT,
            visit(way, &fixture.server, tls.clone(), &tickets)
        )
    };
    for _ in 0..2 {
        visit().await??;
    }
    ensure_eq!(fixture.verifier.full_handshakes(), 1);
    ensure_eq!(fixture.verifier.verified(), 2);
    fixture.record.take();

    let Identity { intermediate, .. } = &fixture.identity;
    fixture.verifier.replace(support::revoking(
        fixture.identity.roots()?,
        intermediate,
        &[SERIAL],
    )?);
    ensure!(visit().await?.is_err(), "the client got in");
    // Neither with its session nor with its certificate.
    ensure!(fixture.verifier.verified() > 3, "it resumed no session");
    ensure_eq!(fixture.verifier.full_handshakes(), 1);
    ensure_eq!(fixture.record.take(), []);
    fixture.server.stop(TEST_TIMEOUT).await
}

macro_rules! over_each_way {
    ($($name:ident: $way:ident,)*) => {
        $(
            mod $name {
                use super::*;

                #[tokio::test]
                async fn calls_see_the_certificates() -> TestResult {
                    sees_the_certificates(Way::$way).await
                }

                #[tokio::test]
                async fn a_revoked_client_is_refused() -> TestResult {
                    refuses_a_revoked_client(Way::$way).await
                }
            }
        )*
    };
}

over_each_way! {
    quic: Quic,
    webtransport_sessions: WebTransport,
    qmux: Qmux,
    websocket: WebSocket,
    http1: Http1,
    http2: Http2,
    http3: Http3,
}

/// A call that runs before the handshake completed is of a resumed session, whose certificates are
/// there already, and those that follow see the same.
#[tokio::test]
async fn early_data() -> TestResult {
    let fixture = fixture().await?;
    for certified in [true, false] {
        let (tls, tickets) = fixture.client(certified)?;
        visit(Way::Quic, &fixture.server, tls.clone(), &tickets).await?;
        fixture.record.take();

        // The relay holds back what completes the client's handshake.
        let relay = Relay::start(fixture.server.udp).await?;
        let channel = within!(TEST_TIMEOUT, connect_channel(relay.addr, tls))??;
        for early_data in [true, false] {
            if !early_data {
                relay.release().await;
                // It waits for the handshake.
                within!(TEST_TIMEOUT, calls(&channel))??;
                fixture.record.take();
            }
            within!(TEST_TIMEOUT, say_hello(&channel))??;
            let expected = ["authorizer", "interceptor", "handler"].map(|by| Seen {
                by,
                chain: fixture.expected(certified),
                early_data,
            });
            ensure_eq!(fixture.record.take(), expected);
        }
        channel.close();
    }
    fixture.server.stop(TEST_TIMEOUT).await
}

#[test]
fn contexts_built_outside_a_connection_have_the_certificates_they_are_given() {
    let context = RequestContext::new(&trevrpc::RpcRequest::new("/a.B/C"), None);
    assert!(context.client_certificates().is_empty());
    let chain = vec![CertificateDer::from(vec![1, 2, 3])];
    let context = context.with_client_certificates(chain.clone());
    assert_eq!(context.client_certificates()[..], chain);
}
