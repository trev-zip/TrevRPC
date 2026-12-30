//! Whether the application waits for a response, for the bindings that send it what they read ahead.

use std::sync::Mutex;
use std::task::{Context, Waker};

use trevrpc::client::ResponseStream;

use crate::lock;

/// Whether the application waits for what the runtime reads next of a call, on which its idle timeout
/// depends. The parts of a response are numbered from one as they go to the application, such as the
/// headers and each message. The application names the last part it waits for, so what is on its way
/// to it counts as there.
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

    /// Tells `response`, before it is polled, whether the application waits for it, and has the task
    /// woken once that changes.
    pub fn attend<T, C>(&self, response: &mut ResponseStream<T, C>, cx: &Context<'_>)
    where
        C: trevrpc::codec::Decode<T>,
    {
        let awaited = {
            let mut parts = lock(&self.0);
            let awaited = parts.is_awaited();
            parts.reader = Some((awaited, cx.waker().clone()));
            awaited
        };
        response.set_awaited(awaited);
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
                        reading.attend(&mut response, cx);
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
