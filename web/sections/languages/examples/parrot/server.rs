use futures_util::TryStreamExt;
use rustls::pki_types::{
    CertificateDer, PrivateKeyDer, pem::PemObject,
};
use trevrpc::server::{RequestContext, Server};
use trevrpc::{
    BoxStream, Status, tcp::TcpFallback, udp::QuicEndpoint,
};

mod parrot {
    include!(concat!(env!("OUT_DIR"), "/parrot.v1.rs"));
}

struct Service;

#[trevrpc::async_trait]
impl parrot::Parrot for Service {
    async fn repeat(
        &self,
        _context: RequestContext,
        phrases: BoxStream<parrot::Phrase>,
    ) -> Result<BoxStream<parrot::Phrase>, Status> {
        Ok(Box::pin(phrases.map_ok(|phrase| {
            parrot::Phrase { text: phrase.text + "!" }
        })))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let certs = CertificateDer::pem_file_iter("cert.pem")?
        .collect::<Result<_, _>>()?;
    let key = PrivateKeyDer::from_pem_file("key.pem")?;
    let tls = trevrpc::crypto::server_config_builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;

    let mut server = Server::new();
    parrot::register_parrot(&mut server, Service);

    let address = "[::]:50051".parse()?;
    let quic = server.quic_config(tls.clone())?;
    let endpoint = QuicEndpoint::server(quic, address, [])?;
    let listener = trevrpc::tcp::bind(address)?;
    let tls = server.tcp_tls_config(tls);
    let tcp = TcpFallback::new(listener, tls);
    let shutdown = std::future::pending();
    server.serve_with_tcp(endpoint, tcp, shutdown).await?;
    Ok(())
}
