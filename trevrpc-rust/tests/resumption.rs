//! Clients whose certificate expires while they hold TLS sessions of the server: none of these is
//! resumed, over QUIC, with and without early data, and over `QMux`. The tests set the server's
//! clock.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use quinn::rustls;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, date_time_ymd};
use rustls::client::danger::HandshakeSignatureValid;
use rustls::client::{ResolvesClientCert, Resumption};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::sign::CertifiedKey;
use rustls::time_provider::TimeProvider;
use rustls::{DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use trevrpc::client::{Channel, ChannelConfig, QmuxTransport};

use crate::early_data::{self, CountedTickets, Counts, Relay, SAFE, call, joined, until};
use crate::support::{self, Serving, TestResult};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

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

/// Counts the certificates that the server verifies: one in each full handshake.
#[derive(Debug)]
struct CountedVerifier {
    verifier: Arc<dyn ClientCertVerifier>,
    verified: AtomicUsize,
}

impl ClientCertVerifier for CountedVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        self.verifier.root_hint_subjects()
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.verified.fetch_add(1, Ordering::SeqCst);
        self.verifier
            .verify_client_cert(end_entity, intermediates, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.verifier.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.verifier.supported_verify_schemes()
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
    issuer: Issuer<'static, KeyPair>,
    server: Serving,
    counts: Arc<Counts>,
    verifier: Arc<CountedVerifier>,
    presented: Arc<Presented>,
    sessions: Arc<CountedTickets>,
    tls: rustls::ClientConfig,
}

/// A certificate for a client that is valid until the start of `year`.
fn client_certificate(
    issuer: &Issuer<'static, KeyPair>,
    year: i32,
) -> TestResult<Arc<CertifiedKey>> {
    let mut params = CertificateParams::new([])?;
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
    /// The client's certificate is in its last second.
    async fn start(over: Over) -> TestResult<Self> {
        let mut params = CertificateParams::new([])?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate()?;
        let mut roots = RootCertStore::empty();
        roots.add(params.self_signed(&key)?.into())?;
        let issuer = Issuer::new(params, key);

        let last_second = date_time_ymd(2030, 1, 1).unix_timestamp().try_into()?;
        let clock = Arc::new(Clock(AtomicU64::new(last_second)));
        let verifier = Arc::new(CountedVerifier {
            verifier: WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                trevrpc::crypto::provider(),
            )
            .build()?,
            verified: AtomicUsize::new(0),
        });
        let (cert, key) = support::self_signed_key()?;
        let mut tls = trevrpc::crypto::server_config_builder()
            .with_client_cert_verifier(Arc::<CountedVerifier>::clone(&verifier))
            .with_single_cert(vec![cert.clone()], key)?;
        tls.time_provider = Arc::<Clock>::clone(&clock);
        let (server, counts) = early_data::serve_tls(over == Over::EarlyQuic, (cert, tls)).await?;

        let presented = Arc::new(Presented(Mutex::new(client_certificate(&issuer, 2030)?)));
        let sessions = CountedTickets::new();
        let mut tls = support::client_tls(&server.cert, &[])?;
        tls.client_auth_cert_resolver = Arc::<Presented>::clone(&presented);
        tls.resumption = Resumption::store(Arc::<CountedTickets>::clone(&sessions));
        Ok(Self {
            over,
            clock,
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
        self.verifier.verified.load(Ordering::SeqCst)
    }

    /// The certificate is no longer valid. No more than a second passes, as the server takes early
    /// data only when its clock and the client's agree on how old the session is.
    fn expire(&self) {
        self.clock.0.fetch_add(1, Ordering::SeqCst);
    }

    fn renew(&self) -> TestResult {
        let renewed = client_certificate(&self.issuer, 2031)?;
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
        let another = || self.sessions.count() > tickets;
        match self.over {
            Over::Quic | Over::EarlyQuic => {
                let channel = self.channel(self.server.udp).await?;
                let called = call(channel.clone(), SAFE, true).await;
                if called.is_ok() {
                    until("a session ticket", another).await?;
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
                until("a session ticket", another).await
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
        until("a session ticket", || self.sessions.count() > tickets).await?;
        channel.close();
        Ok(())
    }

    /// Has the client connect, and resume its session while its certificate is valid.
    async fn resume(&self) -> TestResult {
        self.call().await?;
        ensure_eq!(self.verified(), 1);
        if self.over == Over::EarlyQuic {
            self.call_early().await?;
        } else {
            self.call().await?;
        }
        ensure_eq!(self.verified(), 1);
        ensure_eq!(self.counts.safe(), 2);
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
    let pair = Pair::start(over).await?;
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
    let pair = Pair::start(over).await?;
    pair.resume().await?;
    pair.expire();
    pair.renew()?;
    pair.call().await?;
    ensure_eq!(pair.verified(), 2);
    // Only the call that resumed the session before ran early.
    let early = usize::from(over == Over::EarlyQuic);
    let ran_early = |calls: Vec<bool>| calls.into_iter().filter(|&early| early).count();
    ensure_eq!(ran_early(pair.counts.early(SAFE)), early);
    ensure_eq!(pair.counts.safe(), 3);
    pair.server.stop(TEST_TIMEOUT).await
}
