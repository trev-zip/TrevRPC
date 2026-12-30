//! HTTP/2 on the TCP listener (ALPN `h2`), which carries the requests of the HTTP fallback.

use std::future::{pending, poll_fn};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderValue, Request, Response, StatusCode};
use http_body::Body as _;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::fallback::{
    FallbackBody, ResponseBody, ResponseSink, advertise_http3, method_not_allowed,
    multiplexed_head, rejection_head, write_body,
};
use crate::misdirected::HostCheck;
use crate::serve::{drain_tasks, log_task_error, transport_limits, unless_shutting_down};
use crate::server::Server;
use crate::server_transport::try_acquire_permit;
use crate::{ClientCertificates, Error, Result, Status};

/// Serves one HTTP/2 connection from the client at `remote_addr`, which presented
/// `client_certificates`, until it closes or the server shuts down.
#[allow(clippy::too_many_arguments)]
pub async fn handle_connection<T>(
    server: Server,
    io: T,
    remote_addr: SocketAddr,
    client_certificates: ClientCertificates,
    host_check: HostCheck,
    alt_svc: Option<HeaderValue>,
    handshake_timeout: Duration,
    mut shutdown: watch::Receiver<bool>,
) where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let options = server.options();
    let limits = transport_limits(options);
    let mut builder = h2::server::Builder::new();
    builder
        .initial_window_size(window_size(limits.stream_receive_window))
        .initial_connection_window_size(window_size(limits.connection_receive_window));
    if let Some(streams) = options.max_concurrent_streams_per_connection() {
        // One spare stream lets an over-limit request still receive a status.
        builder
            .max_concurrent_streams(u32::try_from(streams.saturating_add(1)).unwrap_or(u32::MAX));
    }
    // The client's preface may never come, so shutdown ends the wait for it.
    let handshake = tokio::time::timeout(handshake_timeout, builder.handshake::<_, Bytes>(io));
    let Some(Ok(Ok(mut connection))) = unless_shutting_down(&mut shutdown, handshake).await else {
        return;
    };
    let stream_limit = options
        .max_concurrent_streams_per_connection()
        .map(|limit| Arc::new(Semaphore::new(limit)));
    let graceful_shutdown_timeout = options.graceful_shutdown_timeout();
    let mut stream_tasks = JoinSet::new();
    let mut drain_deadline: Option<Option<Instant>> = None;

    loop {
        let drained = async {
            match drain_deadline {
                Some(Some(deadline)) => tokio::time::sleep_until(deadline).await,
                _ => pending().await,
            }
        };
        tokio::select! {
            // The connection is polled throughout, even while draining: it drives every stream.
            accepted = connection.accept() => {
                let Some(Ok((request, respond))) = accepted else {
                    break;
                };
                if host_check.rejects(&request, remote_addr) {
                    reject(respond, StatusCode::MISDIRECTED_REQUEST);
                    continue;
                }
                let Some(stream_permit) = try_acquire_permit(stream_limit.as_ref()) else {
                    reject(respond, StatusCode::SERVICE_UNAVAILABLE);
                    continue;
                };
                let server = server.clone();
                let client_certificates = client_certificates.clone();
                let alt_svc = alt_svc.clone();
                stream_tasks.spawn(async move {
                    // Held until the response ends.
                    let _stream_permit = stream_permit;
                    handle_request(server, remote_addr, client_certificates, request, respond, alt_svc).await;
                });
            }
            changed = shutdown.changed(), if drain_deadline.is_none() => {
                if changed.is_err() || *shutdown.borrow() {
                    // GOAWAY: in-flight requests finish, and the connection then ends.
                    connection.graceful_shutdown();
                    drain_deadline = Some(graceful_shutdown_timeout.and_then(|timeout| Instant::now().checked_add(timeout)));
                }
            }
            () = drained => break,
            result = stream_tasks.join_next(), if !stream_tasks.is_empty() => {
                log_task_error(result, "HTTP/2 request task failed");
            }
        }
    }

    drop(connection);
    drain_tasks(&mut stream_tasks, graceful_shutdown_timeout).await;
}

/// HTTP/2 windows are at most 2^31 - 1 bytes.
fn window_size(window: u64) -> u32 {
    u32::try_from(window.min((1 << 31) - 1)).unwrap_or(u32::MAX)
}

async fn handle_request(
    server: Server,
    remote_addr: SocketAddr,
    client_certificates: ClientCertificates,
    request: Request<h2::RecvStream>,
    mut respond: h2::server::SendResponse<Bytes>,
    alt_svc: Option<HeaderValue>,
) {
    let options = server.options();
    let path = request.uri().path();
    if let Some(mut response) = options.certificate_hashes_response(request.method(), path) {
        advertise_http3(&mut response, alt_svc);
        send_response(response, respond).await;
    } else if options.claims_path(path) {
        // The path serves sessions only, and browsers open none over HTTP/2: their WebSockets are
        // HTTP/1.1 upgrades.
        send_response(method_not_allowed(""), respond).await;
    } else if let Some(fallback) = options.http_fallback() {
        let request = request.map(FallbackBody::http2);
        let response = tokio::select! {
            response = fallback.call(request, remote_addr, client_certificates, alt_svc) => response,
            // The client gave the request up, or is gone, before there was a response.
            _ = poll_fn(|context| respond.poll_reset(context)) => return,
        };
        send_response(response, respond).await;
    } else {
        reject(respond, StatusCode::NOT_FOUND);
    }
}

/// Writes `response` to the request stream.
async fn send_response(
    response: Response<ResponseBody>,
    mut respond: h2::server::SendResponse<Bytes>,
) {
    let (parts, body) = response.into_parts();
    let end = body.is_end_stream();
    let Ok(send) = respond.send_response(multiplexed_head(parts), end) else {
        return;
    };
    if !end {
        write_body(body, H2Sink(send)).await;
    }
}

fn reject(mut respond: h2::server::SendResponse<Bytes>, status: StatusCode) {
    let _ = respond.send_response(rejection_head(status), true);
}

struct H2Sink(h2::SendStream<Bytes>);

impl ResponseSink for H2Sink {
    async fn write(&mut self, mut chunk: Bytes) -> Result<()> {
        while !chunk.is_empty() {
            self.0.reserve_capacity(chunk.len());
            let capacity = poll_fn(|context| self.0.poll_capacity(context))
                .await
                .ok_or_else(|| Error::from(Status::cancelled("HTTP/2 stream reset by peer")))?
                .map_err(Error::transport)?;
            let len = capacity.min(chunk.len());
            if len == 0 {
                continue;
            }
            self.0
                .send_data(chunk.split_to(len), false)
                .map_err(Error::transport)?;
        }
        Ok(())
    }

    fn finish(&mut self) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(
            self.0
                .send_data(Bytes::new(), true)
                .map_err(Error::transport),
        )
    }

    fn reset(&mut self) {
        self.0.send_reset(h2::Reason::CANCEL);
    }

    /// A peer `RST_STREAM` stops the response.
    async fn stopped(&mut self) -> Result<()> {
        poll_fn(|context| self.0.poll_reset(context))
            .await
            .map(|_| ())
            .map_err(Error::transport)
    }

    fn send_trailers(
        &mut self,
        trailers: http::HeaderMap,
    ) -> impl Future<Output = Result<()>> + Send {
        std::future::ready(self.0.send_trailers(trailers).map_err(Error::transport))
    }
}
