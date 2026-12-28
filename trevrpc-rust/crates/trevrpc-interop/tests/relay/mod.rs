//! A QUIC relay in front of a server that notes how many bytes each call's request takes on its
//! stream. A connection's wire bytes also hold its handshake, acknowledgements, path probes and
//! retransmissions, which depend on timing; the bytes of a stream do not.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};

use quinn::rustls::RootCertStore;
use quinn::rustls::pki_types::pem::PemObject;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::runtime::Runtime;
use trevrpc::client::ChannelConfig;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// More than any call the tests make takes.
const MAX_STREAM: usize = 1 << 20;

/// A running relay, which stops when dropped.
pub struct Relay {
    pub addr: SocketAddr,
    requests: Arc<Mutex<Vec<usize>>>,
    _runtime: Runtime,
}

impl Relay {
    /// Relays the calls of each connection it accepts, one at a time, over a connection of its own
    /// to the server at `server`, and presents that server's certificate, `cert`, with its `key`.
    pub fn start(server: SocketAddr, cert: &Path, key: &Path) -> Result<Self, BoxError> {
        let cert = CertificateDer::from_pem_file(cert)?;
        let key = PrivateKeyDer::from_pem_file(key)?;
        let mut roots = RootCertStore::empty();
        roots.add(cert.clone())?;
        let client_tls = trevrpc::crypto::client_config_builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server_tls = trevrpc::crypto::server_config_builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key)?;

        let runtime = Runtime::new()?;
        let (endpoint, upstream) = {
            let _guard = runtime.enter();
            let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
            let endpoint = quinn::Endpoint::server(
                trevrpc::server::Server::new().quic_config(server_tls)?,
                loopback,
            )?;
            let upstream = quinn::Endpoint::client(loopback)?;
            upstream.set_default_client_config(ChannelConfig::new().quic_config(client_tls)?);
            (endpoint, upstream)
        };
        let addr = endpoint.local_addr()?;
        let requests = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&requests);
        runtime.spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                // Dropping a connection that failed closes it, which fails the client's calls.
                let _ = relay_connection(incoming, &upstream, server, &noted).await;
            }
        });
        Ok(Self {
            addr,
            requests,
            _runtime: runtime,
        })
    }

    /// The size of each request so far, in the order they arrived, which the relay then forgets.
    pub fn take_requests(&self) -> Vec<usize> {
        std::mem::take(&mut self.requests.lock().unwrap())
    }
}

/// Relays the calls of one connection, one at a time, until the client closes it.
async fn relay_connection(
    incoming: quinn::Incoming,
    upstream: &quinn::Endpoint,
    server: SocketAddr,
    requests: &Mutex<Vec<usize>>,
) -> Result<(), BoxError> {
    let client = incoming.await?;
    let server = upstream.connect(server, "localhost")?.await?;
    loop {
        let (mut answer, mut request) = client.accept_bi().await?;
        let request = request.read_to_end(MAX_STREAM).await?;
        requests.lock().unwrap().push(request.len());
        let (mut forwarded, mut response) = server.open_bi().await?;
        forwarded.write_all(&request).await?;
        forwarded.finish()?;
        answer
            .write_all(&response.read_to_end(MAX_STREAM).await?)
            .await?;
        answer.finish()?;
    }
}
