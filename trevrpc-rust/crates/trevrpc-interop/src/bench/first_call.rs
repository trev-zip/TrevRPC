//! The `first-call`, `first-call-resumed` and `first-call-early` scenarios: every operation dials a
//! new channel of one QUIC connection over an endpoint of its own, makes one unary call on it and
//! reads the response, and closes it without waiting for it to drain. Its latency runs from the
//! start of the dial to the response; see "First calls" in `bench/README.md`.
//!
//! `first-call` keeps no TLS session, so every handshake is a full one. The resumed scenarios give
//! each worker a session store that its successive connections share, and after the response wait
//! for the connection's new session ticket, which rustls uses once, so that the next connection
//! has one to resume. `first-call-early` also sends the call as 0-RTT early data and counts the
//! calls the server ran from it.

use std::net::SocketAddr;
use std::sync::Arc;

use quinn::rustls::client::{ClientSessionMemoryCache, ClientSessionStore, Resumption};
use tokio::time::{Instant, sleep, timeout_at};
use trevrpc::client::{CallOptions, Channel, ChannelConfig, TransportPolicy};

use super::{
    ERROR_BACKOFF, Messages, Outcome, Params, Scenario, Timeline, Window, WorkerResult,
    measured_window, worker_timeline,
};
use crate::early_data;
use crate::proto::{EarlyDataEchoClient, EchoClient, EchoRequest};
use crate::sessions::SignalledTickets;
use crate::{BoxError, Flags, connect};

/// How many server names a worker's session store keeps sessions for: the server's alone.
const STORED_SERVERS: usize = 1;

/// Fails when `scenario` is a first-call scenario and `--transport` is not `quic`, the only
/// transport it dials.
pub(super) fn check_transport(flags: &Flags, scenario: Scenario) -> Result<(), BoxError> {
    if scenario.first_call() && flags.get("transport").unwrap_or("quic") != "quic" {
        return Err(format!(
            "--scenario {} runs over --transport quic only",
            scenario.name()
        )
        .into());
    }
    Ok(())
}

/// Runs the workers of a first-call scenario against `--addr` from the start of the warmup to the
/// end of the window, and returns what each measured with, for `first-call-early`, how many of the
/// counted calls the server ran from early data, and when the window started by the wall clock, in
/// microseconds since the Unix epoch.
pub(super) async fn measure(
    flags: &Flags,
    params: &Params,
) -> Result<(Vec<WorkerResult>, Option<u64>, u64), BoxError> {
    let addr = connect::resolve(flags, "addr").await?;
    let server_name = connect::server_name(flags).to_owned();
    let tls = {
        // The default session store of a configuration is shared by every clone of it, so a
        // scenario that resumes nothing has to turn it off, not just not use it.
        let mut tls = connect::tls_config(flags)?;
        tls.resumption = Resumption::disabled();
        tls
    };
    let config = ChannelConfig::new()
        .with_congestion_control(connect::congestion_control(flags)?)
        .with_multipath(connect::multipath(flags, false)?)
        .with_compression(connect::compression(flags)?)
        .with_transport_policy(TransportPolicy::QuicOnly)
        .with_connection_metadata(params.connection_metadata())
        // Each operation is one call on one connection.
        .with_min_quic_connections(1)
        .with_max_quic_connections(1)
        .with_early_data(params.scenario == Scenario::FirstCallEarly);
    // Once everything is set up, since the warmup starts now.
    let (window, start_unix_us) = measured_window(params)?;
    let workers: Vec<_> = (0..params.concurrency)
        .map(|index| {
            let worker = Worker {
                scenario: params.scenario,
                addr,
                server_name: server_name.clone(),
                tls: tls.clone(),
                config: config.clone(),
                // Every worker has sessions of its own, so that workers do not resume each
                // other's.
                sessions: params.scenario.resumes().then(new_sessions),
                messages: Messages::new(params.payload, params.size, index),
                options: params.call_options(),
            };
            tokio::spawn(work(
                worker,
                worker_timeline(params, window, start_unix_us),
                window,
                params.slow,
            ))
        })
        .collect();
    let mut results = Vec::with_capacity(workers.len());
    for worker in workers {
        results.push(worker.await?);
    }
    let early_ops = (params.scenario == Scenario::FirstCallEarly).then(|| {
        results
            .iter()
            .fold(0_u64, |total, result| total.saturating_add(result.early))
    });
    Ok((results, early_ops, start_unix_us))
}

/// A worker's session store, which its connections share.
fn new_sessions() -> Arc<dyn ClientSessionStore> {
    Arc::new(ClientSessionMemoryCache::new(STORED_SERVERS))
}

/// One load worker.
struct Worker {
    scenario: Scenario,
    addr: SocketAddr,
    server_name: String,
    /// The TLS settings of every connection, which resume nothing.
    tls: quinn::rustls::ClientConfig,
    config: ChannelConfig,
    /// The sessions the worker's connections resume, for the resumed scenarios.
    sessions: Option<Arc<dyn ClientSessionStore>>,
    messages: Messages,
    options: CallOptions,
}

/// An operation that got its response.
struct Answer {
    /// When the dial started.
    started: Instant,
    /// When the response arrived.
    answered: Instant,
    /// Whether the server ran the call from early data, which only `first-call-early` asks.
    early: bool,
}

impl Worker {
    /// Dials a new connection, calls on it and closes it. A resumed scenario waits, after the
    /// response, until the connection has received a new session ticket, so that the next
    /// connection resumes; a connection that gets none in time fails the operation.
    async fn operation(&mut self) -> Result<Answer, String> {
        let message = self.messages.next().text;
        let tickets = self
            .sessions
            .as_ref()
            .map(|sessions| SignalledTickets::new(Arc::clone(sessions)));
        let mut tls = self.tls.clone();
        if let Some(tickets) = &tickets {
            tls.resumption = tickets.resumption();
        }
        let started = Instant::now();
        let (channel, _endpoint) =
            connect::quic_channel(self.addr, &self.server_name, tls, self.config.clone())
                .await
                .map_err(|error| error.to_string())?;
        let early = self.call(&channel, message).await;
        let answered = Instant::now();
        let outcome = match (early, tickets) {
            (Ok(early), Some(tickets)) => tickets.received().await.map(|()| early),
            (early, _) => early,
        };
        // Without waiting for the connection to drain: over a long round trip that would take
        // seconds.
        channel.close();
        outcome.map(|early| Answer {
            started,
            answered,
            early,
        })
    }

    /// Calls the scenario's method on `channel` with `message`, and returns whether the server says
    /// the call ran from early data, which only `first-call-early` asks.
    async fn call(&self, channel: &Channel, message: String) -> Result<bool, String> {
        let want = message.len();
        let request = EchoRequest {
            message,
            ..EchoRequest::default()
        };
        let (got, early) = if self.scenario == Scenario::FirstCallEarly {
            let response = EarlyDataEchoClient::new(channel.clone())
                .unary(&request)
                .options(|_| self.options.clone())
                .with_response()
                .await
                .map_err(|error| error.to_string())?;
            (
                response.message().message.len(),
                early_data::ran_early(response.metadata())?,
            )
        } else {
            let response = EchoClient::new(channel.clone())
                .unary(&request)
                .options(|_| self.options.clone())
                .await
                .map_err(|error| error.to_string())?;
            (response.message.len(), false)
        };
        if got == want {
            Ok(early)
        } else {
            Err(format!("response message is {got} bytes, want {want}"))
        }
    }
}

/// Runs operations back to back until the window ends. An operation counts, and a failed one as an
/// error, when it finishes inside the window, whenever it started; a successful one finishes when
/// its response arrives, whatever it waits for after it.
async fn work(
    mut worker: Worker,
    timeline: Option<Timeline>,
    window: Window,
    slow: Option<std::time::Duration>,
) -> WorkerResult {
    let mut result = WorkerResult {
        timeline,
        ..WorkerResult::default()
    };
    loop {
        if Instant::now() >= window.end {
            return result;
        }
        let outcome = match timeout_at(window.straggler_deadline(), worker.operation()).await {
            Ok(outcome) => outcome,
            Err(_) => Err("operation timed out".to_owned()),
        };
        match outcome {
            Ok(answer) => {
                result.count(
                    window,
                    answer.started,
                    answer.answered,
                    Ok(Outcome::delivered(1)),
                    &[],
                    slow,
                );
                if answer.early && window.contains(answer.answered) {
                    result.early = result.early.saturating_add(1);
                }
            }
            Err(message) => {
                result.fail(window, Instant::now(), message);
                // Do not spin on a server that is gone.
                sleep(ERROR_BACKOFF).await;
            }
        }
    }
}
