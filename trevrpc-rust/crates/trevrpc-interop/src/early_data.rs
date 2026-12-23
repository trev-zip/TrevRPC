//! `EarlyDataEcho`, whose one method takes 0-RTT early data, and the `early-data` scenario; see
//! `interop/README.md`.

use std::sync::Arc;

use quinn::rustls;
use rustls::client::ClientSessionMemoryCache;
use trevrpc::client::{Channel, ChannelConfig, TransportPolicy};
use trevrpc::server::RequestContext;
use trevrpc::{Metadata, Status};

use crate::client::{self, Scenario, expect_response};
use crate::connect::{self, CLOSE_GRACE, drain};
use crate::proto::{EarlyDataEcho, EarlyDataEchoClient, EchoRequest, EchoResponse};
use crate::server::answer_header;
use crate::sessions::SignalledTickets;
use crate::{BoxError, Flags};

/// The trailing metadata key that says whether the call ran from early data.
pub(crate) const EARLY_DATA_METADATA_KEY: &str = "interop-early-data";

/// Whether the server says in the trailing `metadata` of a response that its call ran from early
/// data.
pub(crate) fn ran_early(metadata: &Metadata) -> Result<bool, String> {
    match metadata.get(EARLY_DATA_METADATA_KEY).map(Vec::as_slice) {
        Some(b"1") => Ok(true),
        Some(b"0") => Ok(false),
        other => Err(format!(
            "expected trailing metadata {EARLY_DATA_METADATA_KEY} 1 or 0, got {other:?}"
        )),
    }
}

pub(crate) struct EarlyDataEchoService;

#[trevrpc::async_trait]
impl EarlyDataEcho for EarlyDataEchoService {
    /// Echoes the message, like `Echo.Unary`, and reports in the trailing metadata
    /// `interop-early-data` whether the call ran from 0-RTT early data: `1` if it did, `0` if not.
    async fn unary(
        &self,
        context: RequestContext,
        request: EchoRequest,
    ) -> Result<EchoResponse, Status> {
        answer_header(&context)?;
        let early = if context.early_data() { "1" } else { "0" };
        context.set_response_metadata(EARLY_DATA_METADATA_KEY, early)?;
        Ok(EchoResponse {
            message: request.message,
            index: 0,
            ..EchoResponse::default()
        })
    }
}

/// The `early-data` scenario. Without `--early-addr`, one call on the scenarios' own channel,
/// which sends no early data. With it, two connections, one to `--addr` and one to that address,
/// the second of which resumes the first's session and sends its call as 0-RTT early data. The
/// first connects past the relay at that address, which would wait in vain for early data.
pub(crate) async fn scenario(flags: &Flags, client: &EarlyDataEchoClient<Channel>) -> Scenario {
    if flags.get("early-addr").is_none() {
        return call(client, "late", false).await;
    }
    let tls = connect::tls_config(flags).map_err(|error| error.to_string())?;
    let sessions = SignalledTickets::new(Arc::new(ClientSessionMemoryCache::new(4)));
    let mut tls = tls;
    tls.resumption = sessions.resumption();

    let first = dial(flags, "addr", &tls)
        .await
        .map_err(|error| format!("first connection: {error}"))?;
    let outcome = async {
        call(&first.0, "prime", false).await?;
        // The server sends the ticket after the handshake.
        sessions.received().await
    }
    .await
    .map_err(|error| format!("first connection: {error}"));
    first.1.close();
    drain([&first.2], CLOSE_GRACE).await;
    outcome?;

    let second = dial(flags, "early-addr", &tls)
        .await
        .map_err(|error| format!("resumed connection: {error}"))?;
    let outcome = call(&second.0, "early", true)
        .await
        .map_err(|error| format!("resumed connection: {error}"));
    second.1.close();
    drain([&second.2], CLOSE_GRACE).await;
    outcome
}

/// Dials a QUIC-only channel to the address in the flag `name`, with early data on and `tls`'s
/// session store, and returns its client, the channel and its endpoint.
async fn dial(
    flags: &Flags,
    name: &str,
    tls: &rustls::ClientConfig,
) -> Result<(EarlyDataEchoClient<Channel>, Channel, quinn::Endpoint), BoxError> {
    let addr = connect::resolve(flags, name).await?;
    let config = ChannelConfig::new()
        .with_compression(connect::compression(flags)?)
        .with_transport_policy(TransportPolicy::QuicOnly)
        .with_early_data(true);
    let (channel, endpoint) =
        connect::quic_channel(addr, connect::server_name(flags), tls.clone(), config).await?;
    Ok((EarlyDataEchoClient::new(channel.clone()), channel, endpoint))
}

/// Calls `EarlyDataEcho.Unary` with `message`, and checks the echo and that the server says it ran
/// from early data exactly when `early`.
async fn call(client: &EarlyDataEchoClient<Channel>, message: &str, early: bool) -> Scenario {
    let response = client
        .unary(&EchoRequest {
            message: message.to_owned(),
            ..EchoRequest::default()
        })
        .options(|_| client::options())
        .with_response()
        .await
        .map_err(client::rpc)?;
    expect_response(response.message(), message, 0)?;
    let expected = Metadata::from([(
        EARLY_DATA_METADATA_KEY.to_owned(),
        if early { b"1".to_vec() } else { b"0".to_vec() },
    )]);
    if response.metadata() == &expected {
        Ok(())
    } else {
        Err(format!(
            "expected trailing metadata {expected:?}, got {:?}",
            response.metadata()
        ))
    }
}
