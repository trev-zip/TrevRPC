//! Whether the application waits for the peer of a call, for the bindings that read ahead of it.

use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures_util::Stream;
use trevrpc::server::RequestStream;

use crate::lock;

/// Whether the application waits for what the runtime reads next of a call, on which its idle timeout
/// depends. The parts that the peer sends are numbered from one as they go to the application, such as
/// the headers of a response, and each message. The application names the last part it waits for, so
/// what is on its way to it counts as there.
#[derive(Default)]
pub struct Attention(Mutex<Parts>);

#[derive(Default)]
struct Parts {
    wanted: u64,
    delivered: u64,
    /// The reading task, and whether it was told that the application waits.
    reader: Option<(bool, Waker)>,
}

impl Parts {
    const fn is_awaited(&self) -> bool {
        self.wanted > self.delivered
    }
}

impl Attention {
    /// The application waits for the parts up to `part`.
    pub fn wants(&self, part: u64) {
        self.change(|parts| parts.wanted = parts.wanted.max(part));
    }

    /// The application waits no longer, though what it waited for has not come.
    pub fn gives_up(&self) {
        self.change(|parts| parts.wanted = 0);
    }

    /// Wakes the reading task if what it was told is no longer so after `change`.
    fn change(&self, change: impl FnOnce(&mut Parts)) {
        let reader = {
            let mut parts = lock(&self.0);
            change(&mut parts);
            let awaited = parts.is_awaited();
            parts.reader.take_if(|(told, _)| *told != awaited)
        };
        if let Some((_, reader)) = reader {
            reader.wake();
        }
    }

    /// Another part goes to the application. The reading task says so, before it polls the response
    /// again.
    pub fn delivered(&self) {
        let mut parts = lock(&self.0);
        parts.delivered = parts.delivered.saturating_add(1);
    }

    /// Whether the application waits, which the reading task tells the response or the requests before
    /// it polls them. The task is woken once that changes.
    #[must_use]
    pub fn attend(&self, cx: &Context<'_>) -> bool {
        let mut parts = lock(&self.0);
        let awaited = parts.is_awaited();
        parts.reader = Some((awaited, cx.waker().clone()));
        awaited
    }

    /// That of a handler for the messages of `requests`, if these have an idle timeout.
    #[must_use]
    pub fn to(requests: &RequestStream) -> Option<Self> {
        requests.idles().then(Self::default)
    }
}

/// The request messages of a call to a server, for the task that reads them ahead of the handler. With
/// an [`Attention`], which is to be told what messages the handler waits for, their idle timeout counts
/// only while it does.
pub struct Attended<'a> {
    requests: RequestStream,
    attention: Option<&'a Attention>,
}

impl<'a> Attended<'a> {
    #[must_use]
    pub const fn new(requests: RequestStream, attention: Option<&'a Attention>) -> Self {
        Self {
            requests,
            attention,
        }
    }
}

impl Stream for Attended<'_> {
    type Item = trevrpc::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(attention) = self.attention else {
            return Pin::new(&mut self.requests).poll_next(cx);
        };
        self.requests.set_awaited(attention.attend(cx));
        let next = Pin::new(&mut self.requests).poll_next(cx);
        if matches!(next, Poll::Ready(Some(Ok(_)))) {
            attention.delivered();
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::pin::pin;
    use std::sync::Arc;

    use bytes::Bytes;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio::time::{Instant, sleep, timeout};
    use trevrpc::client::{CallOptions, server_streaming};
    use trevrpc::codec::{Raw, RawMessage};
    use trevrpc::{Code, ResponseFrame, Status};

    use super::Attention;
    use crate::testing::{Frames, IDLE, message};

    /// A call with an idle timeout, on the test's own paused runtime, whose messages a task passes to
    /// the application as soon as they arrive.
    struct Call {
        attention: Arc<Attention>,
        frames: mpsc::UnboundedSender<ResponseFrame>,
        messages: mpsc::UnboundedReceiver<Bytes>,
        end: JoinHandle<Status>,
    }

    impl Call {
        async fn start() -> Self {
            let (frames, transport) = Frames::new();
            let options = CallOptions::new().with_stream_idle_timeout(Some(IDLE));
            let request = RawMessage::new(Vec::new());
            let path = "/test.Service/Method";
            let call = server_streaming::<_, _, Bytes, _>(&transport, path, &request, options, Raw);
            let mut response = call.await.expect("a response");
            let attention = Arc::new(Attention::default());
            let (passed, messages) = mpsc::unbounded_channel();
            let reading = Arc::clone(&attention);
            let end = tokio::spawn(async move {
                loop {
                    let next = poll_fn(|cx| {
                        response.set_awaited(reading.attend(cx));
                        pin!(response.recv_timed()).poll(cx)
                    });
                    match next.await {
                        Ok(Some((message, _))) => {
                            reading.delivered();
                            let _ = passed.send(message);
                        }
                        Ok(None) => return Status::ok(),
                        Err(error) => return error.into_status(),
                    }
                }
            });
            Self {
                attention,
                frames,
                messages,
                end,
            }
        }

        fn send(&self) {
            self.frames.send(message()).expect("the call runs");
        }

        /// Lets the time pass that nobody waits, after which the call goes on.
        async fn nobody_waits(&self) {
            sleep(IDLE.saturating_mul(5)).await;
            assert!(!self.end.is_finished(), "nobody waited");
        }

        /// Checks that the call ends once the application waited for `part` for `left`.
        async fn ends_after(self, part: u64, left: std::time::Duration) {
            let waited = Instant::now();
            self.attention.wants(part);
            let end = timeout(IDLE.saturating_mul(100), self.end).await;
            let end = end.expect("the call timed out").expect("no panic");
            assert_eq!(waited.elapsed(), left);
            assert_eq!(end.code(), Code::Unavailable);
            assert_eq!(end.message(), "response stream idle timeout");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_idle_timeout_counts_only_while_the_application_waits() {
        let mut call = Call::start().await;
        call.nobody_waits().await;
        for part in 1..=2 {
            call.attention.wants(part);
            sleep(IDLE / 2).await;
            call.send();
            call.messages.recv().await.expect("a message");
            call.nobody_waits().await;
        }
        call.ends_after(3, IDLE).await;
    }

    /// The time between two waits does not count, and the waits themselves add up.
    #[tokio::test(start_paused = true)]
    async fn only_the_waits_add_up_after_one_was_given_up() {
        let call = Call::start().await;
        for _ in 0..2 {
            call.attention.wants(1);
            sleep(IDLE / 4).await;
            call.attention.gives_up();
            call.nobody_waits().await;
        }
        call.ends_after(1, IDLE / 2).await;
    }

    /// The application says that it waits for a message that the runtime sent it already, or is
    /// about to.
    #[tokio::test(start_paused = true)]
    async fn a_message_on_its_way_is_not_waited_for() {
        let mut call = Call::start().await;
        call.send();
        call.messages.recv().await.expect("a message");
        call.attention.wants(1);
        call.nobody_waits().await;

        call.send();
        call.attention.wants(2);
        call.nobody_waits().await;
        call.messages.try_recv().expect("the message arrived");
        call.ends_after(3, IDLE).await;
    }
}
