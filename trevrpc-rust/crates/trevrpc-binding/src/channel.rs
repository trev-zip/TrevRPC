//! How a channel connects, and how its calls end when it closes.

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;
use quinn::rustls::ClientConfig;
use quinn::rustls::client::Resumption;
use tokio::sync::watch;
use trevrpc::client::{CallOptions, Channel, ChannelConfig};
use trevrpc::{Code, Error, Status};

use crate::Wake;
use crate::tls::Sessions;

/// The most that closing a channel waits for its connections to say so.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(250);

/// How to connect a channel.
#[derive(Clone)]
pub struct Connect {
    /// The server's `host:port`, or its URL.
    pub address: String,
    /// The name in the server's certificate, or none for the address's host.
    pub server_name: Option<String>,
    /// Bounds each connection attempt, or none for the default.
    pub timeout: Option<Duration>,
    /// The settings other than TLS.
    pub config: ChannelConfig,
    /// Whether to connect over QUIC alone.
    pub quic_only: bool,
}

impl Connect {
    /// Connects a channel that trusts as `tls` says and resumes `sessions`.
    ///
    /// # Errors
    ///
    /// When the address is invalid or the server cannot be reached.
    pub async fn connect<W: Wake>(
        self,
        mut tls: ClientConfig,
        sessions: &Arc<Sessions<W>>,
    ) -> Result<Channel, Error> {
        let mut config = self.config;
        if !self.quic_only {
            // QMux over TLS resumes no sessions: a ticket from it is none for QUIC.
            let mut tcp = tls.clone();
            tcp.resumption = Resumption::disabled();
            config = config.with_tcp_fallback(tcp);
        }
        tls.resumption = sessions.resumption();
        let mut builder = Channel::builder(&self.address)?;
        if let Some(server_name) = self.server_name {
            builder = builder.server_name(server_name);
        }
        if let Some(timeout) = self.timeout {
            builder = builder.connect_timeout(timeout);
        }
        let builder = builder.config(config).tcp_fallback(false).tls(tls);
        Box::pin(builder.connect()).await
    }
}

/// Waits for `ready`, which the timeout of `options` bounds, and returns the options with the time
/// that is left.
///
/// # Errors
///
/// When `ready` fails, or takes longer than the timeout.
pub async fn bounded<T, E: Into<Error>>(
    options: CallOptions,
    ready: impl Future<Output = Result<T, E>>,
) -> Result<(T, CallOptions), Error> {
    let Some(timeout) = options.timeout() else {
        return Ok((ready.await.map_err(Into::into)?, options));
    };
    let started = tokio::time::Instant::now();
    let ready = tokio::time::timeout(timeout, ready)
        .await
        .map_err(|_| Status::deadline_exceeded("deadline exceeded"))?
        .map_err(Into::into)?;
    let left = timeout.saturating_sub(started.elapsed());
    Ok((ready, options.with_timeout(left)))
}

/// Waits for `channel` to have a connection, which `options` bound too, and returns the options with
/// the time that is left. Usually it has one.
///
/// # Errors
///
/// When the server cannot be reached in time, or the channel is closed.
pub async fn connected(channel: &Channel, options: CallOptions) -> Result<CallOptions, Error> {
    if let Some(connected) = channel.connected().now_or_never() {
        return connected.map(|()| options);
    }
    let ((), options) = bounded(options, channel.connected()).await?;
    Ok(options)
}

/// Closes `channel`, on a thread of its runtime or one that entered it. The future it returns ends
/// once the server was told, or could not be for a while, after which the process may exit.
pub fn close(channel: &Channel) -> impl Future<Output = ()> + Send + 'static {
    let closing = channel
        .quic_connections()
        .into_iter()
        // One that ended before says nothing more.
        .filter(|connection| connection.close_reason().is_none())
        .map(|connection| {
            let datagrams = connection.stats().udp_tx.datagrams;
            (connection, datagrams)
        })
        .collect();
    channel.close();
    async move {
        let _ = tokio::time::timeout(CLOSE_TIMEOUT, closes_sent(closing)).await;
    }
}

/// Waits until each connection that was just closed has told its server so. quinn sends that at once,
/// and then keeps the connection for a while to answer late packets, which nobody has to wait for. It
/// does not say when it sent it, but a closed connection sends nothing else, so it is there once
/// `datagrams`, the number sent before the close, grew.
async fn closes_sent(connections: Vec<(quinn::Connection, u64)>) {
    for (connection, datagrams) in connections {
        let mut turns = 0_u32;
        while connection.stats().udp_tx.datagrams <= datagrams {
            // It usually takes a few turns of another thread.
            if turns < 100 {
                turns = turns.saturating_add(1);
                tokio::task::yield_now().await;
            } else {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
}

/// Whether the caller closed a channel.
#[derive(Clone, Default)]
pub struct Closed(Arc<watch::Sender<bool>>);

impl Closed {
    /// Says that the channel is closed, before any call can end because of it.
    pub fn close(&self) {
        self.0.send_replace(true);
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        *self.0.borrow()
    }

    /// The status of what a closed channel refuses or ends.
    #[must_use]
    pub fn cancelled() -> Status {
        Status::cancelled("channel closed")
    }

    /// The status of a call that ends with `error` now, on this side: `CANCELLED` when it lost its
    /// connection to the channel being closed.
    #[must_use]
    pub fn status(&self, error: Error) -> Status {
        let status = error.into_status();
        if status.code() == Code::Unavailable && self.is_closed() {
            return Self::cancelled();
        }
        status
    }

    /// Resolves with the status of a call that the closing ends, once the channel is closed.
    pub async fn ended(&self) -> Status {
        // The sender is this one, so it cannot be gone.
        let _ = self.0.subscribe().wait_for(|closed| *closed).await;
        Self::cancelled()
    }
}
