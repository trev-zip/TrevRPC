//! Clients whose certificate expires, or is revoked, while they hold TLS sessions of the server: none
//! of these is resumed, over QUIC, with and without early data, and over `QMux`. The tests set the
//! server's clock, and replace its verifier.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use quinn::rustls;
use rcgen::{
    BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, SerialNumber, date_time_ymd,
};
use rustls::client::{ResolvesClientCert, Resumption};
use rustls::pki_types::{PrivateKeyDer, UnixTime};
use rustls::server::{ServerSessionMemoryCache, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::time_provider::TimeProvider;
use rustls::{RootCertStore, SignatureScheme};
use trevrpc::ServerTlsConfig;
use trevrpc::client::{Channel, ChannelConfig, QmuxTransport};
use trevrpc::server::Server;

use crate::early_data::{self, CountedTickets, Counts, Relay, SAFE, call, joined};
use crate::support::{self, ClientVerifier, Serving, TestResult};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);
/// The serial number of the certificate that the client has at first.
const SERIAL: u64 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Over {
    Quic,
    /// With calls in 0-RTT early data.
    EarlyQuic,
    Qmux,
}

const EACH: [Over; 3] = [Over::Quic, Over::EarlyQuic, Over::Qmux];

/// The server's clock, in seconds since 1970.
#[derive(Debug)]
struct Clock(AtomicU64);

impl TimeProvider for Clock {
    fn current_time(&self) -> Option<UnixTime> {
        let seconds = self.0.load(Ordering::SeqCst);
        Some(UnixTime::since_unix_epoch(Duration::from_secs(seconds)))
    }
}

/// What the client presents, which can be replaced while it keeps its sessions.
#[derive(Debug)]
struct Presented(Mutex<Arc<CertifiedKey>>);

impl ResolvesClientCert for Presented {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(
            &self.0.lock().unwrap_or_else(PoisonError::into_inner),
        ))
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// A server that requires certificates, and a client that keeps the sessions it gets.
struct Pair {
    over: Over,
    clock: Arc<Clock>,
    roots: RootCertStore,
    issuer: Issuer<'static, KeyPair>,
    server: Serving,
    counts: Arc<Counts>,
    verifier: Arc<ClientVerifier>,
    presented: Arc<Presented>,
    sessions: Arc<CountedTickets>,
    tls: rustls::ClientConfig,
}

/// A certificate for a client that is valid until the start of `year`.
fn client_certificate(
    issuer: &Issuer<'static, KeyPair>,
    serial: u64,
    year: i32,
) -> TestResult<Arc<CertifiedKey>> {
    let mut params = CertificateParams::new([])?;
    params.serial_number = Some(SerialNumber::from(serial));
    params.not_after = date_time_ymd(year, 1, 1);
    let key = KeyPair::generate()?;
    let chain = vec![params.signed_by(&key, issuer)?.into()];
    let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
    Ok(Arc::new(CertifiedKey::from_der(
        chain,
        key,
        &trevrpc::crypto::provider(),
    )?))
}

impl Pair {
    /// The client's certificate is in its last second. The server asks its verifier about clients that
    /// resume if it `rechecks` them.
    async fn start(over: Over, rechecks: bool) -> TestResult<Self> {
        let mut params = CertificateParams::new([])?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate()?;
        let mut roots = RootCertStore::empty();
        roots.add(params.self_signed(&key)?.into())?;
        let issuer = Issuer::new(params, key);

        let last_second = date_time_ymd(2030, 1, 1).unix_timestamp().try_into()?;
        let clock = Arc::new(Clock(AtomicU64::new(last_second)));
        let verifier = ClientVerifier::new(
            WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots.clone()),
                trevrpc::crypto::provider(),
            )
            .build()?,
        );
        let (cert, key) = support::self_signed_key()?;
        let finish = |builder: rustls::ConfigBuilder<_, rustls::server::WantsServerCert>| {
            let mut tls = builder.with_single_cert(vec![cert.clone()], key)?;
            tls.time_provider = Arc::<Clock>::clone(&clock);
            Ok(tls)
        };
        let builder = trevrpc::crypto::server_config_builder();
        let asked = Arc::<ClientVerifier>::clone(&verifier);
        let tls = if rechecks {
            ServerTlsConfig::with_client_cert_verifier(builder, asked, finish)?
        } else {
            finish(builder.with_client_cert_verifier(asked))?.into()
        };
        let (server, counts) = early_data::serve_tls(over == Over::EarlyQuic, (cert, tls)).await?;

        let presented = Arc::new(Presented(Mutex::new(client_certificate(
            &issuer, SERIAL, 2030,
        )?)));
        let sessions = CountedTickets::new();
        let mut tls = support::client_tls(&server.cert, &[])?;
        tls.client_auth_cert_resolver = Arc::<Presented>::clone(&presented);
        tls.resumption = Resumption::store(Arc::<CountedTickets>::clone(&sessions));
        Ok(Self {
            over,
            clock,
            roots,
            issuer,
            server,
            counts,
            verifier,
            presented,
            sessions,
            tls,
        })
    }

    fn verified(&self) -> usize {
        self.verifier.verified()
    }

    /// The certificate is no longer valid. No more than a second passes, as the server takes early
    /// data only when its clock and the client's agree on how old the session is.
    fn expire(&self) {
        self.clock.0.fetch_add(1, Ordering::SeqCst);
    }

    /// The server learns that the certificate with this serial number was revoked.
    fn revoke(&self, serial: u64) -> TestResult {
        let verifier = support::revoking(self.roots.clone(), &self.issuer, &[serial])?;
        self.verifier.replace(verifier);
        Ok(())
    }

    fn renew(&self) -> TestResult {
        let renewed = client_certificate(&self.issuer, SERIAL + 1, 2031)?;
        *self
            .presented
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = renewed;
        Ok(())
    }

    async fn channel(&self, addr: SocketAddr) -> TestResult<Channel> {
        let config = ChannelConfig::new().with_early_data(self.over == Over::EarlyQuic);
        let endpoint = quinn::Endpoint::client(SocketAddr::from(([127, 0, 0, 1], 0)))?;
        endpoint.set_default_client_config(config.quic_config(self.tls.clone())?);
        Ok(within!(
            TEST_TIMEOUT,
            Channel::connect_with_config(endpoint, addr, "localhost", config),
        )??)
    }

    /// Makes a call on a connection of its own, and waits for a session to resume with the next.
    async fn call(&self) -> TestResult {
        let tickets = self.sessions.count();
        match self.over {
            Over::Quic | Over::EarlyQuic => {
                let channel = self.channel(self.server.udp).await?;
                let called = call(channel.clone(), SAFE, true).await;
                if called.is_ok() {
                    self.sessions.received_after(tickets).await?;
                }
                channel.close();
                called
            }
            Over::Qmux => {
                let transport = within!(
                    TEST_TIMEOUT,
                    QmuxTransport::connect(self.server.tcp, "localhost", self.tls.clone()),
                )??;
                call(transport.clone(), SAFE, false).await?;
                self.sessions.received_after(tickets).await
            }
        }
    }

    /// [`Pair::call`] with a call that runs before the handshake of its connection completes.
    async fn call_early(&self) -> TestResult {
        let tickets = self.sessions.count();
        let relay = Relay::start(self.server.udp).await?;
        let channel = self.channel(relay.addr).await?;
        joined(tokio::spawn(call(channel.clone(), SAFE, true))).await?;
        ensure_eq!(self.counts.early(SAFE), [false, true]);
        relay.release().await;
        self.sessions.received_after(tickets).await?;
        channel.close();
        Ok(())
    }

    /// Has the client connect, and resume its session while its certificate is good.
    async fn resume(&self) -> TestResult {
        self.call().await?;
        ensure_eq!(self.verified(), 1);
        if self.over == Over::EarlyQuic {
            self.call_early().await?;
        } else {
            self.call().await?;
        }
        ensure_eq!(self.verifier.full_handshakes(), 1);
        ensure_eq!(self.counts.safe(), 2);
        Ok(())
    }

    /// Checks that the client only ever called early when it resumed its session with
    /// [`Pair::resume`].
    fn ran_early_only_before(&self) -> TestResult {
        let early = self.counts.early(SAFE).into_iter().filter(|&early| early);
        ensure_eq!(early.count(), usize::from(self.over == Over::EarlyQuic));
        Ok(())
    }
}

#[tokio::test]
async fn a_client_whose_certificate_expired_is_refused_when_it_resumes() -> TestResult {
    for over in EACH {
        expired(over)
            .await
            .map_err(|error| format!("{over:?}: {error}"))?;
    }
    Ok(())
}

async fn expired(over: Over) -> TestResult {
    let pair = Pair::start(over, false).await?;
    pair.resume().await?;
    pair.expire();
    ensure!(pair.call().await.is_err(), "the call succeeded");
    // It was asked for its certificate again.
    ensure!(pair.verified() > 1, "the server resumed a session");
    let Pair { server, counts, .. } = pair;
    server.stop(TEST_TIMEOUT).await?;
    ensure_eq!(counts.safe(), 2);
    Ok(())
}

#[tokio::test]
async fn a_client_with_a_renewed_certificate_connects_with_an_old_session() -> TestResult {
    for over in EACH {
        renewed(over)
            .await
            .map_err(|error| format!("{over:?}: {error}"))?;
    }
    Ok(())
}

async fn renewed(over: Over) -> TestResult {
    let pair = Pair::start(over, false).await?;
    pair.resume().await?;
    pair.expire();
    pair.renew()?;
    pair.call().await?;
    ensure_eq!(pair.verified(), 2);
    pair.ran_early_only_before()?;
    ensure_eq!(pair.counts.safe(), 3);
    pair.server.stop(TEST_TIMEOUT).await
}

#[tokio::test]
async fn a_client_whose_certificate_was_revoked_is_refused_when_it_resumes() -> TestResult {
    for over in EACH {
        revoked(over)
            .await
            .map_err(|error| format!("{over:?}: {error}"))?;
    }
    Ok(())
}

async fn revoked(over: Over) -> TestResult {
    let pair = Pair::start(over, true).await?;
    pair.resume().await?;
    // It was asked about the client that resumed too, and is again.
    ensure_eq!(pair.verified(), 2);
    pair.revoke(SERIAL)?;
    ensure!(pair.call().await.is_err(), "the call succeeded");
    ensure!(
        pair.verified() > 3,
        "the server did no full handshake after it was asked to resume a session"
    );
    ensure_eq!(pair.verifier.full_handshakes(), 1);
    pair.ran_early_only_before()?;

    // With a new certificate, the client gets in.
    pair.renew()?;
    pair.call().await?;
    ensure_eq!(pair.verifier.full_handshakes(), 2);
    pair.ran_early_only_before()?;
    let Pair { server, counts, .. } = pair;
    server.stop(TEST_TIMEOUT).await?;
    ensure_eq!(counts.safe(), 3);
    Ok(())
}

#[tokio::test]
async fn a_client_goes_on_resuming_when_the_certificate_of_another_was_revoked() -> TestResult {
    for over in EACH {
        other_revoked(over)
            .await
            .map_err(|error| format!("{over:?}: {error}"))?;
    }
    Ok(())
}

async fn other_revoked(over: Over) -> TestResult {
    let pair = Pair::start(over, true).await?;
    pair.revoke(SERIAL + 1)?;
    pair.resume().await?;
    ensure_eq!(pair.verified(), 2);
    pair.server.stop(TEST_TIMEOUT).await
}

/// An application can update its lists by giving the endpoint that it serves on a new configuration,
/// which keeps the sessions of the last.
#[tokio::test]
async fn a_new_configuration_of_the_endpoint_applies_to_the_sessions_of_the_last() -> TestResult {
    let mut pair = Pair::start(Over::Quic, true).await?;
    let (cert, key) = support::self_signed_key()?;
    let sessions = ServerSessionMemoryCache::new(8);
    let tls = |verifier: &Arc<ClientVerifier>| {
        ServerTlsConfig::with_client_cert_verifier(
            trevrpc::crypto::server_config_builder(),
            Arc::<ClientVerifier>::clone(verifier),
            |builder| {
                let mut tls = builder.with_single_cert(vec![cert.clone()], key.clone_key())?;
                tls.time_provider = Arc::<Clock>::clone(&pair.clock);
                tls.session_storage = Arc::<ServerSessionMemoryCache>::clone(&sessions);
                Ok(tls)
            },
        )
    };
    let none = ClientVerifier::new(support::revoking(pair.roots.clone(), &pair.issuer, &[])?);
    let revoked = support::revoking(pair.roots.clone(), &pair.issuer, &[SERIAL])?;
    let revoked = ClientVerifier::new(revoked);

    let mut server = Server::new();
    server.route(SAFE, |body| async move { Ok(body.to_vec()) });
    let first = server.quic_config(tls(&none)?)?;
    let second = server.quic_config(tls(&revoked)?)?;
    let endpoint = quinn::Endpoint::server(first, SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(server.serve_with_shutdown(endpoint.clone(), async move {
        let _ = stopped.await;
    }));

    // The client of the pair calls this server instead of the pair's own.
    pair.server.udp = endpoint.local_addr()?;
    let resolver = Arc::clone(&pair.tls.client_auth_cert_resolver);
    let resumption = pair.tls.resumption.clone();
    pair.tls = support::client_tls(&cert, &[])?;
    pair.tls.client_auth_cert_resolver = resolver;
    pair.tls.resumption = resumption;
    pair.call().await?;
    pair.call().await?;
    ensure_eq!((none.verified(), none.full_handshakes()), (2, 1));

    endpoint.set_server_config(Some(second));
    ensure!(pair.call().await.is_err(), "the call succeeded");
    ensure!(
        revoked.verified() > 1,
        "the server did no full handshake after it was asked to resume a session"
    );
    ensure_eq!((none.verified(), revoked.full_handshakes()), (2, 0));
    pair.renew()?;
    pair.call().await?;
    ensure_eq!(revoked.full_handshakes(), 1);

    let _ = stop.send(());
    within!(TEST_TIMEOUT, serving)???;
    pair.server.stop(TEST_TIMEOUT).await
}
