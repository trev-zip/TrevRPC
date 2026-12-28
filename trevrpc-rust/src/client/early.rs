//! A generation that a channel uses before its server has answered.
//!
//! A QUIC connection that resumes a session holds 0-RTT keys at once, so the calls that may go as
//! early data need not wait for the handshake. But holding the keys says nothing about whether the
//! server can be reached: on a network that blocks UDP, or at an address where nobody is, it never
//! answers. So the dial goes on behind such a generation, with the server's other addresses, the TCP
//! fallback and the connect timeout, until one connection is answered. When that is another one, the
//! calls that the first got no answer to move to it.

use std::sync::Arc;

use bytes::Bytes;
use futures_util::StreamExt as _;
use tokio::sync::watch;
use tokio::task::AbortHandle;

use super::channel::CLOSE_REASON;
use super::quic::may_go_early;
use super::race::GenerationTransport;
use super::{CallInfo, QuicTransport, RpcTransport, StreamingRpcTransport};
use crate::early_data::Handshake;
use crate::{
    BoxStream, Error, ResponseEnvelope, ResponseFrame, Result, RpcKind, RpcRequest, Status,
};

/// A generation whose dial goes on; see the module.
#[derive(Clone)]
pub struct EarlyGeneration {
    inner: Arc<Inner>,
}

struct Inner {
    /// The connection that holds 0-RTT keys.
    quic: QuicTransport,
    handshake: Handshake,
    outcome: Arc<Outcome>,
    dial: AbortHandle,
}

/// What the dial ended with, `None` while it goes on. The first to end it, the dial itself or closing
/// the generation, does so for good.
struct Outcome(watch::Sender<Option<Result<GenerationTransport>>>);

impl Outcome {
    /// Ends the dial with `result`, or closes what it connected if the generation was closed before.
    fn publish(&self, result: Result<GenerationTransport>) {
        let mut result = Some(result);
        self.0.send_if_modified(|outcome| {
            let open = outcome.is_none();
            if open {
                *outcome = result.take();
            }
            open
        });
        if let Some(Ok(late)) = result {
            late.close(CLOSE_REASON);
        }
    }

    /// Ends the dial for good, and returns what it had connected.
    fn close(&self) -> Option<GenerationTransport> {
        self.0.send_replace(Some(Err(closed())))?.ok()
    }
}

fn closed() -> Error {
    Error::from(Status::unavailable("channel is closed"))
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.dial.abort();
    }
}

impl EarlyGeneration {
    /// Uses `quic`, whose `handshake` has yet to complete, while `dial` goes on. `dial` connects with
    /// it, or with whatever answers first.
    pub(crate) fn new(
        quic: QuicTransport,
        handshake: Handshake,
        dial: impl Future<Output = Result<GenerationTransport>> + Send + 'static,
    ) -> Self {
        let outcome = Arc::new(Outcome(watch::Sender::new(None)));
        let settled = Arc::clone(&outcome);
        let dial = tokio::spawn(async move { settled.publish(dial.await) }).abort_handle();
        Self {
            inner: Arc::new(Inner {
                quic,
                handshake,
                outcome,
                dial,
            }),
        }
    }

    /// What the dial ended with, if it has.
    pub(crate) fn outcome(&self) -> Option<Result<GenerationTransport>> {
        self.inner.outcome.0.borrow().clone()
    }

    /// Waits for the connection that was answered, or for the dial to fail.
    pub(crate) async fn settled(&self) -> Result<GenerationTransport> {
        let mut outcome = self.inner.outcome.0.subscribe();
        // The sender is this generation's, so it cannot be gone.
        let _ = outcome.wait_for(Option::is_some).await;
        self.outcome().unwrap_or_else(|| Err(closed()))
    }

    /// The connection that holds 0-RTT keys.
    pub(crate) fn connection(&self) -> &quinn::Connection {
        self.inner.quic.connection()
    }

    /// Whether `winner`, which the dial ended with, goes on with this generation's connection.
    pub(crate) fn is_kept_by(&self, winner: &GenerationTransport) -> bool {
        matches!(winner, GenerationTransport::Quic(pool)
            if pool.primary().stable_id() == self.connection().stable_id())
    }

    pub(crate) fn close(&self, reason: &[u8]) {
        self.inner.dial.abort();
        self.connection().close(0_u32.into(), reason);
        if let Some(winner) = self.inner.outcome.close() {
            winner.close(reason);
        }
    }

    /// Whether a call of `kind` can go now, as early data.
    fn sends_early(&self, kind: RpcKind, info: &CallInfo) -> bool {
        may_go_early(kind, info) && self.inner.handshake.pending()
    }

    /// Resolves once the calls have to leave this generation's connection, as the dial ended
    /// without it, with where to go.
    async fn left(&self) -> Result<GenerationTransport> {
        match self.settled().await {
            Ok(winner) if self.is_kept_by(&winner) => std::future::pending().await,
            outcome => outcome,
        }
    }

    /// Whether the connection ended before the server answered, which the calls on it fail with
    /// while the dial goes on.
    fn is_lost(&self) -> bool {
        self.connection().close_reason().is_some() && !self.inner.handshake.is_completed()
    }

    /// The outcome of `call`, a call sent early, or where to send it again.
    async fn answer<T>(
        &self,
        call: impl Future<Output = T>,
        failed: impl Fn(&T) -> bool,
    ) -> Answer<T> {
        tokio::select! {
            biased;
            answer = call => {
                if failed(&answer) && self.is_lost() {
                    return Answer::Moved(self.settled().await);
                }
                Answer::Here(answer)
            }
            winner = self.left() => Answer::Moved(winner),
        }
    }
}

enum Answer<T> {
    Here(T),
    /// The call has to go again, over another connection if there is one.
    Moved(Result<GenerationTransport>),
}

#[crate::async_trait]
impl RpcTransport for EarlyGeneration {
    async fn call(&self, request: RpcRequest, body: Vec<u8>) -> Result<ResponseEnvelope<Bytes>> {
        self.call_with_info(request, body, CallInfo::default())
            .await
    }

    async fn call_with_info(
        &self,
        request: RpcRequest,
        body: Vec<u8>,
        info: CallInfo,
    ) -> Result<ResponseEnvelope<Bytes>> {
        if !self.sends_early(RpcKind::Unary, &info) {
            let winner = self.settled().await?;
            return winner.call_with_info(request, body, info).await;
        }
        let early = self
            .inner
            .quic
            .call_with_info(request.clone(), body.clone(), info.clone());
        match self.answer(early, Result::is_err).await {
            Answer::Here(result) => result,
            Answer::Moved(winner) => winner?.call_with_info(request, body, info).await,
        }
    }
}

#[crate::async_trait]
impl StreamingRpcTransport for EarlyGeneration {
    async fn streaming_call(
        &self,
        request: RpcRequest,
        request_body: BoxStream<Vec<u8>>,
    ) -> Result<BoxStream<ResponseFrame>> {
        self.streaming_call_with_info(request, request_body, CallInfo::default())
            .await
    }

    async fn streaming_call_with_info(
        &self,
        request: RpcRequest,
        mut request_body: BoxStream<Vec<u8>>,
        info: CallInfo,
    ) -> Result<BoxStream<ResponseFrame>> {
        if !self.sends_early(request.rpc_kind(), &info) {
            let winner = self.settled().await?;
            return winner
                .streaming_call_with_info(request, request_body, info)
                .await;
        }
        // The request of a server-streaming call is its one message, which another connection needs
        // again.
        let message = request_body.next().await.transpose()?;
        let body = move || -> BoxStream<Vec<u8>> {
            Box::pin(futures_util::stream::iter(message.clone().map(Ok)))
        };
        let early = self
            .inner
            .quic
            .streaming_call_with_info(request.clone(), body(), info.clone());
        let mut frames = match self.answer(early, Result::is_err).await {
            Answer::Here(frames) => frames?,
            Answer::Moved(winner) => {
                return winner?
                    .streaming_call_with_info(request, body(), info)
                    .await;
            }
        };
        // Until its first frame, the response can still come from another connection.
        let generation = self.clone();
        let frames = async move {
            let first = generation
                .answer(frames.next(), |first| matches!(first, Some(Err(_))))
                .await;
            let moved = match first {
                Answer::Here(first) => {
                    let frames: BoxStream<ResponseFrame> =
                        Box::pin(futures_util::stream::iter(first).chain(frames));
                    return frames;
                }
                Answer::Moved(Ok(winner)) => {
                    winner.streaming_call_with_info(request, body(), info).await
                }
                Answer::Moved(Err(error)) => Err(error),
            };
            moved.unwrap_or_else(|error| Box::pin(futures_util::stream::iter([Err(error)])))
        };
        Ok(Box::pin(futures_util::stream::once(frames).flatten()))
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::watch;

    use super::{Outcome, closed};
    use crate::{Error, Status};

    #[test]
    fn what_the_dial_ends_with_after_closing_does_not_count() {
        let outcome = Outcome(watch::Sender::new(None));
        assert!(outcome.close().is_none());
        outcome.publish(Err(Error::from(Status::internal("late"))));
        let ended = outcome.0.borrow().clone();
        let status = ended.and_then(Result::err).map(Error::into_status);
        assert_eq!(status, Some(closed().into_status()));
    }
}
