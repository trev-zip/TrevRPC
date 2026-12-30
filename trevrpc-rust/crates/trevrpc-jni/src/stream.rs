//! Streaming calls. `trevrpc-binding` has how they run; this has how Kotlin waits for them.
//!
//! Kotlin takes and sends without waiting. When it has to wait, the call remembers that and wakes it
//! once, so messages that arrive while Kotlin is busy cost no call into the JVM.

use std::sync::{Arc, Mutex};

use jni::objects::{Global, JObject};
use trevrpc::client::CallOptions;
use trevrpc::codec::RawMessage;
use trevrpc::{MessageOptions, Metadata, Priority, Status, SupersedeFilter};
use trevrpc_binding::{Event, Method, Sent, Taken, Wake, lock};

use crate::client::{Client, runtime};
use crate::java;

/// The call's `SignalCallback`.
struct Callback(Global<JObject<'static>>);

/// Whoever waits in Kotlin. One wake reaches them all, and each looks again. It has no size, as Kotlin
/// waits again after every wake, and those who wait for the end stay until then.
struct Waiting;

const _: () = assert!(size_of::<Waiting>() == 0);

impl Wake for Callback {
    type Waiter = Waiting;

    fn wake(&self, waiters: Vec<Waiting>) {
        if !waiters.is_empty() {
            java::wake(&self.0);
        }
    }
}

/// A streaming call.
pub struct Stream {
    call: trevrpc_binding::Stream<Arc<Callback>>,
    callback: Arc<Callback>,
    /// What the last send failed with, when that was known at once.
    failure: Mutex<Option<Status>>,
    /// Whether Kotlin asked for the times of the messages.
    pub timed: bool,
}

impl Stream {
    /// Starts a call. `body` is the request of a server-streaming one. `callback` is a
    /// `SignalCallback`.
    pub fn start(
        client: Arc<Client>,
        method: Arc<Method>,
        body: Vec<u8>,
        options: CallOptions,
        timed: bool,
        callback: Global<JObject<'static>>,
    ) -> Result<Self, Status> {
        let callback = Arc::new(Callback(callback));
        let call = trevrpc_binding::Stream::start(
            Arc::clone(&callback),
            runtime()?.handle(),
            client.closed().clone(),
            method.kind(),
            |reading| async move {
                let (channel, options) = client.ready(options).await?;
                method
                    .stream(&channel, RawMessage::new(body), options, reading)
                    .await
            },
        );
        Ok(Self {
            call,
            callback,
            failure: Mutex::default(),
            timed,
        })
    }

    /// What `look` finds, or nothing yet: Kotlin is woken then after `event`.
    fn look<T>(&self, event: Event, look: impl Fn() -> Option<T>) -> Option<T> {
        look().or_else(|| {
            // It may have happened in between.
            self.call.wait(event, Waiting).and_then(|_| look())
        })
    }

    /// Every response read so far, or how the call ended after the last of them, or nothing yet:
    /// Kotlin is woken once there is.
    pub fn take(&self) -> Taken {
        self.look(Event::Response, || match self.call.take() {
            Taken::Nothing => None,
            taken => Some(taken),
        })
        .unwrap_or(Taken::Nothing)
    }

    /// The response headers, once known. Until then, Kotlin is woken when they are, or the call
    /// ended. The call's idle timeout counts only a wait that is `awaited` by the application.
    pub fn headers(&self, awaited: bool) -> Option<Metadata> {
        let event = if awaited {
            Event::Headers
        } else {
            Event::ReportHeaders
        };
        self.look(event, || self.call.headers())
    }

    /// The status the call ended with. Until then, Kotlin is woken when it has. For `awaited`, see
    /// [`Self::headers`].
    pub fn status(&self, awaited: bool) -> Option<Status> {
        let event = if awaited {
            Event::End
        } else {
            Event::ReportEnd
        };
        self.look(event, || self.call.status())
    }

    /// Ends the wait for `event` of someone in Kotlin who gave up. Whoever else waits for it is woken,
    /// and looks again.
    pub fn forget(&self, event: Event) {
        self.call.forget_all(event);
        self.callback.wake(vec![Waiting]);
    }

    /// Sends a message. Kotlin is woken once one that was taken is queued or failed, and once one
    /// that was refused may be sent again.
    pub fn send(&self, body: Vec<u8>, options: MessageOptions) -> Sent {
        let sent = self.call.send(body, options);
        if matches!(sent, Sent::Refused) {
            // At once, if that is so already.
            self.callback
                .wake(self.call.wait(Event::Send, Waiting).into_iter().collect());
        }
        *lock(&self.failure) = match &sent {
            Sent::Failed(status) => Some(status.clone()),
            _ => None,
        };
        sent
    }

    /// Whether the message that was taken still waits to be queued. Kotlin is woken once it does not.
    pub fn sending(&self) -> bool {
        self.call.wait(Event::Sent, Waiting).is_none()
    }

    /// What the last send failed with, once.
    pub fn send_failure(&self) -> Option<Status> {
        let failure = lock(&self.failure).take();
        failure.or_else(|| self.call.send_failure())
    }

    /// Ends the requests after the message that waits.
    pub fn finish(&self) {
        self.call.finish();
    }

    /// Abandons the unfinished messages that any of `filters` selects, or all without any.
    pub fn supersede(&self, filters: &[SupersedeFilter]) {
        self.call.supersede(filters);
    }

    pub fn set_priority(&self, priority: Priority) {
        self.call.set_priority(priority);
    }

    /// Cancels the call unless it ended.
    pub fn cancel(&self) {
        self.call
            .cancel("the call was closed before its final status");
    }
}
