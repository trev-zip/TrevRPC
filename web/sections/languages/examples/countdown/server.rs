use std::time::Duration;

use futures_util::{StreamExt, stream};
use rustls::pki_types::{
    CertificateDer, PrivateKeyDer, pem::PemObject,
};
use tokio::time::sleep;
use trevrpc::server::{RequestContext, Server};
use trevrpc::{
    BoxStream, Status, tcp::TcpFallback, udp::QuicEndpoint,
};

mod countdown {
    include!(concat!(env!("OUT_DIR"), "/countdown.v1.rs"));
}

struct Service;

#[trevrpc::async_trait]
impl countdown::Countdown for Service {
    async fn start(
        &self,
        _context: RequestContext,
        request: countdown::StartRequest,
    ) -> Result<BoxStream<countdown::Tick>, Status> {
        let seconds = (0..request.seconds).rev();
        let ticks =
            stream::iter(seconds).then(async |left| {
                sleep(Duration::from_secs(1)).await;
                Ok(countdown::Tick { remaining: left })
            });
        Ok(Box::pin(ticks))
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
    countdown::register_countdown(&mut server, Service);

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
