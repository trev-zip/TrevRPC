//! Streaming calls: a task that reads the responses ahead, and the state it shares with the other
//! language's threads.

use std::borrow::Cow;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, RequestSender, ResponseStream, TimedResponseStream};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{Error, MessageOptions, Metadata, Priority, RpcKind, Status, SupersedeFilter};

use crate::ahead::{Ahead, Message, Ready, Room, Taken, poll_batch};
use crate::channel::Closed;
use crate::{Wake, lock};

/// The response side of a call.
struct Responses<T> {
    /// The messages, and how the call ended.
    ahead: Ahead,
    headers: Option<Metadata>,
    /// Who waits for a message or the end, for the headers, and for the end.
    receivers: Vec<T>,
    header_waiters: Vec<T>,
    end_waiters: Vec<T>,
    /// Who hands the headers and the end to callbacks, for which the application does not wait.
    header_reporters: Vec<T>,
    end_reporters: Vec<T>,
    /// The reading task of a call with an idle timeout, and whether it was told that the application
    /// waits.
    reader: Option<(bool, Waker)>,
}

impl<T> Responses<T> {
    /// Whether the application waits for what the reading task reads next.
    const fn is_awaited(&self) -> bool {
        !self.receivers.is_empty()
            || !self.end_waiters.is_empty()
            || (self.headers.is_none() && !self.header_waiters.is_empty())
    }

    /// Who waits for `event`, one of the response.
    const fn waiters(&mut self, event: Event) -> &mut Vec<T> {
        match event {
            Event::Response => &mut self.receivers,
            Event::Headers => &mut self.header_waiters,
            Event::ReportHeaders => &mut self.header_reporters,
            Event::ReportEnd => &mut self.end_reporters,
            _ => &mut self.end_waiters,
        }
    }

    /// The reading task, to be woken once this is unlocked, if whether the application waits is not
    /// what it was told.
    fn misled_reader(&mut self) -> Option<Waker> {
        let awaited = self.is_awaited();
        self.reader
            .take_if(|(told, _)| *told != awaited)
            .map(|(_, reader)| reader)
    }
}

impl<T> Default for Responses<T> {
    fn default() -> Self {
        Self {
            ahead: Ahead::default(),
            headers: None,
            receivers: Vec::new(),
            header_waiters: Vec::new(),
            end_waiters: Vec::new(),
            header_reporters: Vec::new(),
            end_reporters: Vec::new(),
            reader: None,
        }
    }
}

type Sender = RequestSender<RawMessage, Raw>;

enum Phase {
    /// The call has not opened yet.
    Opening,
    Ready(Sender),
    /// An accepted message waits for room, or for the requests to finish after it.
    Busy(Sender),
    Finished,
}

/// The request side of a call.
struct Requests<T> {
    phase: Phase,
    /// Whether the requests finish once the accepted message is sent.
    finish: bool,
    /// Whether an accepted message is still to be queued or to fail, which outlasts the phase when
    /// the call is cancelled.
    sending: bool,
    /// What the last accepted message that had to wait failed with.
    failure: Option<Status>,
    /// Who waits for the phase to change.
    waiters: Vec<T>,
    /// Who waits for what became of the accepted message.
    sent_waiters: Vec<T>,
    /// Priority changes for a server-streaming call, whose response stream takes them.
    updates: mpsc::UnboundedSender<Priority>,
}

struct Shared<W: Wake> {
    wake: W,
    closed: Closed,
    kind: RpcKind,
    responses: Mutex<Responses<W::Waiter>>,
    requests: Mutex<Requests<W::Waiter>>,
}

/// What a send reports once the call ended with `end`.
fn after_end(end: Status) -> Status {
    if end.is_ok() {
        return Status::cancelled("the call ended before the request stream did");
    }
    end
}

impl<W: Wake> Shared<W> {
    /// What a send that failed with `error` reports: how the call ended, when that is known.
    fn send_status(&self, error: Error) -> Status {
        let end = lock(&self.responses).ahead.end.clone();
        end.filter(|status| !status.is_ok())
            .unwrap_or_else(|| self.closed.status(error))
    }

    /// Ends the call, unless it ended before. Returns whether it did.
    fn end(&self, status: Status, clear: bool) -> bool {
        let waiters = {
            let mut responses = lock(&self.responses);
            if responses.ahead.end.is_some() {
                return false;
            }
            responses.ahead.end = Some(status);
            if clear {
                responses.ahead.clear();
            }
            let mut waiters = std::mem::take(&mut responses.receivers);
            waiters.append(&mut responses.header_waiters);
            waiters.append(&mut responses.end_waiters);
            waiters.append(&mut responses.header_reporters);
            waiters.append(&mut responses.end_reporters);
            waiters
        };
        self.wake.wake(waiters);
        let waiters = std::mem::take(&mut lock(&self.requests).waiters);
        self.wake.wake(waiters);
        true
    }
}

/// The reading task's side of a call.
pub struct Reading<W: Wake> {
    shared: Arc<Shared<W>>,
    updates: mpsc::UnboundedReceiver<Priority>,
    /// The call's deadline.
    deadline: Option<tokio::time::Instant>,
    /// Whether the call has an idle timeout, whose time runs only while the application waits.
    idles: bool,
}

impl<W: Wake> Reading<W> {
    /// Hands the opened call its sender.
    pub(crate) fn opened(&self, sender: Sender) {
        let waiters = {
            let mut requests = lock(&self.shared.requests);
            if requests.finish {
                requests.phase = Phase::Finished;
                // It never fails.
                let _ = sender.finish();
            } else {
                requests.phase = Phase::Ready(sender);
            }
            std::mem::take(&mut requests.waiters)
        };
        self.shared.wake.wake(waiters);
    }

    /// Sets how long the call may still take, and whether it may be quiet, as `options` say.
    pub(crate) fn bound(&mut self, options: &CallOptions) {
        self.deadline = options
            .timeout()
            .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
        self.idles = options.stream_idle_timeout().is_some();
    }

    /// Tells `response`, before it is polled, whether the application waits for it, which its idle
    /// timeout depends on, and has the task woken once that changes. Returns whether it waits for the
    /// end, and so goes on waiting after a message.
    fn attend(&self, response: &mut ResponseStream<Bytes, Raw>, cx: &Context<'_>) -> bool {
        if !self.idles {
            return false;
        }
        let (awaited, for_end) = {
            let mut responses = lock(&self.shared.responses);
            let awaited = responses.is_awaited();
            responses.reader = Some((awaited, cx.waker().clone()));
            (awaited, !responses.end_waiters.is_empty())
        };
        response.set_awaited(awaited);
        for_end
    }

    /// Waits until more may be read ahead, and returns how many messages and bytes. The response
    /// stream sees neither a priority change, the deadline nor the channel closing while nobody
    /// reads it, so this passes the changes to `set_priority`, and fails for the others.
    async fn room(&mut self, mut set_priority: impl FnMut(Priority)) -> Result<Room, Error> {
        let (shared, updates) = (&self.shared, &mut self.updates);
        // Usually there is, and reading passes on the changes too.
        let room = lock(&shared.responses).ahead.room();
        if let Some(room) = room {
            return Ok(room);
        }
        let room = poll_fn(|cx| {
            while let Poll::Ready(Some(priority)) = updates.poll_recv(cx) {
                set_priority(priority);
            }
            lock(&shared.responses).ahead.poll_room(cx)
        });
        let room = async {
            tokio::select! {
                biased;
                room = room => Ok(room),
                closed = shared.closed.ended() => Err(closed.into()),
            }
        };
        let Some(deadline) = self.deadline else {
            return room.await;
        };
        tokio::time::timeout_at(deadline, room)
            .await
            .unwrap_or_else(|_| Err(Status::deadline_exceeded("RPC deadline exceeded").into()))
    }

    /// Reads every response until the call ends, and returns its status.
    pub(crate) async fn read(
        mut self,
        mut response: ResponseStream<Bytes, Raw>,
    ) -> Result<Status, Error> {
        let headers = poll_fn(|cx| {
            self.reprioritize(&response, cx);
            self.attend(&mut response, cx);
            // Waiting keeps nothing between polls but in the response itself.
            let headers = pin!(response.headers());
            headers.poll(cx).map(Result::<&Metadata, _>::cloned)
        });
        let headers = match headers.await {
            Ok(headers) => headers,
            Err(error) => return ended(&response, error),
        };
        let waiters = {
            let mut responses = lock(&self.shared.responses);
            responses.headers = Some(headers);
            let mut waiters = std::mem::take(&mut responses.header_waiters);
            waiters.append(&mut responses.header_reporters);
            waiters
        };
        self.shared.wake.wake(waiters);

        let one = self.shared.kind == RpcKind::ClientStreaming;
        let mut received = 0_usize;
        let mut response = response.timed();
        let mut batch = Vec::new();
        loop {
            let room = self
                .room(|priority| response.get_mut().set_priority(priority))
                .await?;
            let end = poll_fn(|cx| {
                self.reprioritize(response.get_mut(), cx);
                let for_end = self.attend(response.get_mut(), cx);
                let mut messages = Read(&mut response, for_end);
                poll_batch(&mut messages, cx, &mut batch, room, |message| message)
            })
            .await;
            received = received.saturating_add(batch.len());
            if one && received > 1 {
                return Err(Status::internal("more than one response message").into());
            }
            self.received(&mut batch);
            if let Some(end) = end {
                let response = response.get_mut();
                let status = match end {
                    Ok(()) => response
                        .terminal_status()
                        .cloned()
                        .unwrap_or_else(Status::ok),
                    Err(error) => ended(response, error)?,
                };
                if one && received != 1 && status.is_ok() {
                    return Err(Status::internal("OK status without a response message").into());
                }
                return Ok(status);
            }
        }
    }

    /// Passes on the priority changes made meanwhile.
    fn reprioritize(&mut self, response: &ResponseStream<Bytes, Raw>, cx: &mut Context<'_>) {
        while let Poll::Ready(Some(priority)) = self.updates.poll_recv(cx) {
            response.set_priority(priority);
        }
    }

    fn received(&self, batch: &mut Vec<Message>) {
        if batch.is_empty() {
            return;
        }
        let waiters = {
            let mut responses = lock(&self.shared.responses);
            // Nothing, if it was cancelled while this task ran, which is aborted only once it waits.
            responses.ahead.add(batch);
            std::mem::take(&mut responses.receivers)
        };
        self.shared.wake.wake(waiters);
    }
}

/// How a call ended whose `response` failed with `error`: with the server's status if that is what
/// the error is, or else with the error, on this side.
fn ended(response: &ResponseStream<Bytes, Raw>, error: Error) -> Result<Status, Error> {
    match response.terminal_status() {
        Some(status) if !status.is_ok() => Ok(status.clone()),
        _ => Err(error),
    }
}

/// The messages of a batch, and whether the application waits for the end. Unless it does, whoever
/// waited has a message after the first, so nobody waits for the next.
struct Read<'a>(&'a mut TimedResponseStream<Bytes, Raw>, bool);

impl futures_util::Stream for Read<'_> {
    type Item = trevrpc::Result<Message>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = Pin::new(&mut *self.0).poll_next(cx);
        if !self.1 && matches!(next, Poll::Ready(Some(Ok(_)))) {
            self.0.get_mut().set_awaited(false);
        }
        next
    }
}

/// A send that was handed to the call's queue, or waits to be.
type Sending = Pin<Box<dyn Future<Output = trevrpc::Result<()>> + Send>>;

/// Ends a call whose task stopped without saying how it ended, so that nobody waits forever.
struct Running<W: Wake>(Arc<Shared<W>>);

impl<W: Wake> Drop for Running<W> {
    fn drop(&mut self) {
        // Nothing, if it ended.
        self.0.end(stopped(), false);
    }
}

/// How a call ends whose task stopped by itself: it panicked, or its runtime is gone.
fn stopped() -> Status {
    Status::internal(if std::thread::panicking() {
        "the client panicked"
    } else {
        "the client stopped"
    })
}

/// Says what became of a message that was taken, also if the task that waits for it stops.
struct Taking<W: Wake> {
    shared: Arc<Shared<W>>,
    failure: Option<Status>,
}

impl<W: Wake> Taking<W> {
    async fn wait(mut self, sending: Sending) {
        self.failure = Some(Status::internal("the client panicked"));
        // It ends with the call at the latest.
        let sent = sending.await;
        self.failure = sent.err().map(|error| self.shared.send_status(error));
    }
}

impl<W: Wake> Drop for Taking<W> {
    fn drop(&mut self) {
        self.shared.sent(self.failure.take());
    }
}

/// A streaming call. It goes on when this is dropped: [`Stream::cancel`] it.
pub struct Stream<W: Wake> {
    shared: Arc<Shared<W>>,
    runtime: Handle,
    task: AbortHandle,
}

impl<W: Wake> Stream<W> {
    /// Starts a call of a method of `kind` that `run` makes, on the threads of `runtime`, on a channel
    /// that `closed` says the closing of.
    pub fn start<F>(
        wake: W,
        runtime: &Handle,
        closed: Closed,
        kind: RpcKind,
        run: impl FnOnce(Reading<W>) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = Result<Status, Error>> + Send,
    {
        let (changes, updates) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            wake,
            closed,
            kind,
            responses: Mutex::default(),
            requests: Mutex::new(Requests {
                phase: if matches!(kind, RpcKind::ServerStreaming | RpcKind::Unary) {
                    Phase::Finished
                } else {
                    Phase::Opening
                },
                finish: false,
                sending: false,
                failure: None,
                waiters: Vec::new(),
                sent_waiters: Vec::new(),
                updates: changes,
            }),
        });
        let running = Running(Arc::clone(&shared));
        let task = runtime.spawn(async move {
            let call = &running.0;
            let reading = Reading {
                shared: Arc::clone(call),
                updates,
                deadline: None,
                idles: false,
            };
            let status = run(reading)
                .await
                .unwrap_or_else(|error| call.closed.status(error));
            call.end(status, false);
        });
        Self {
            shared,
            runtime: runtime.clone(),
            task: task.abort_handle(),
        }
    }
}

/// What a wait is for. The waits for the first three are the application's, which the call's idle
/// timeout counts.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// A response, or the end.
    Response,
    /// The response headers, or the end.
    Headers,
    /// The end.
    End,
    /// As [`Event::Headers`], to hand them to a callback, for which nobody waits.
    ReportHeaders,
    /// As [`Event::End`], to tell a callback of it or to look for it in passing, for which nobody
    /// waits.
    ReportEnd,
    /// A send may be taken again, or the end.
    Send,
    /// The message that was taken is queued or failed.
    Sent,
}

/// What a send did.
pub enum Sent {
    /// The message is queued.
    Queued,
    /// The message was taken, and is queued or failed (see [`Stream::send_failure`]) after
    /// [`Event::Sent`].
    Taken,
    /// The message was not taken, and may be sent again after [`Event::Send`].
    Refused,
    Failed(Status),
}

impl<W: Wake> Stream<W> {
    /// Takes every response read so far, or how the call ended after the last of them.
    #[must_use]
    pub fn take(&self) -> Taken {
        let (taken, reader) = lock(&self.shared.responses).ahead.take();
        if let Some(reader) = reader {
            reader.wake();
        }
        taken
    }

    /// What [`Self::take`] would find now, which leaves it there.
    #[must_use]
    pub fn ready(&self) -> Ready {
        lock(&self.shared.responses).ahead.ready()
    }

    /// The response headers, once known.
    #[must_use]
    pub fn headers(&self) -> Option<Metadata> {
        lock(&self.shared.responses).headers.clone()
    }

    /// The status the call ended with, once it has.
    #[must_use]
    pub fn status(&self) -> Option<Status> {
        lock(&self.shared.responses).ahead.end.clone()
    }

    /// Whether the call stopped reading, as nobody took what it read ahead. For tests.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        lock(&self.shared.responses).ahead.is_paused()
    }

    /// Whether a message that was taken still waits for room. For tests.
    #[must_use]
    pub fn is_sending(&self) -> bool {
        lock(&self.shared.requests).sending
    }

    /// Has `waiter` woken once `event` happened, or returns it when that is so already.
    pub fn wait(&self, event: Event, waiter: W::Waiter) -> Option<W::Waiter> {
        match event {
            Event::Response
            | Event::Headers
            | Event::End
            | Event::ReportHeaders
            | Event::ReportEnd => self.wait_response(event, waiter),
            Event::Send | Event::Sent => self.wait_request(event, waiter),
        }
    }

    /// Drops the waiters that `gone` selects, who gave up.
    pub fn forget(&self, gone: impl Fn(&W::Waiter) -> bool) {
        {
            let mut responses = lock(&self.shared.responses);
            responses.receivers.retain(|waiter| !gone(waiter));
            responses.header_waiters.retain(|waiter| !gone(waiter));
            responses.end_waiters.retain(|waiter| !gone(waiter));
            responses.header_reporters.retain(|waiter| !gone(waiter));
            responses.end_reporters.retain(|waiter| !gone(waiter));
            // The time that nobody waits is not to count from now on.
            let reader = responses.misled_reader();
            drop(responses);
            if let Some(reader) = reader {
                reader.wake();
            }
        }
        let mut requests = lock(&self.shared.requests);
        requests.waiters.retain(|waiter| !gone(waiter));
        requests.sent_waiters.retain(|waiter| !gone(waiter));
    }

    /// Drops everyone who waits for `event`, one of the response, for a language that wakes all of
    /// them at once and so need not tell them apart.
    pub fn forget_all(&self, event: Event) {
        let mut responses = lock(&self.shared.responses);
        responses.waiters(event).clear();
        // As in `forget`.
        let reader = responses.misled_reader();
        drop(responses);
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    fn wait_response(&self, event: Event, waiter: W::Waiter) -> Option<W::Waiter> {
        let mut responses = lock(&self.shared.responses);
        let over = match event {
            Event::Response => responses.ahead.is_ready(),
            Event::Headers | Event::ReportHeaders => {
                responses.headers.is_some() || responses.ahead.end.is_some()
            }
            _ => responses.ahead.end.is_some(),
        };
        if over {
            return Some(waiter);
        }
        responses.waiters(event).push(waiter);
        let reader = responses.misled_reader();
        drop(responses);
        if let Some(reader) = reader {
            reader.wake();
        }
        None
    }

    fn wait_request(&self, event: Event, waiter: W::Waiter) -> Option<W::Waiter> {
        let mut requests = lock(&self.shared.requests);
        if matches!(event, Event::Sent) {
            if !requests.sending {
                return Some(waiter);
            }
            requests.sent_waiters.push(waiter);
            return None;
        }
        if !matches!(requests.phase, Phase::Opening | Phase::Busy(_)) {
            return Some(waiter);
        }
        requests.waiters.push(waiter);
        drop(requests);
        // The call may have ended before the waiter joined those that its end wakes.
        if lock(&self.shared.responses).ahead.end.is_some() {
            let waiters = std::mem::take(&mut lock(&self.shared.requests).waiters);
            self.shared.wake.wake(waiters);
        }
        None
    }

    /// Sends a message, which is only copied if it is borrowed.
    pub fn send<'a>(&self, body: impl Into<Cow<'a, [u8]>>, options: MessageOptions) -> Sent {
        let mut requests = lock(&self.shared.requests);
        let sender = match &requests.phase {
            Phase::Ready(sender) => sender,
            Phase::Opening | Phase::Busy(_) => {
                drop(requests);
                // One that ended before it opened never takes a message.
                return self
                    .status()
                    .map_or(Sent::Refused, |end| Sent::Failed(after_end(end)));
            }
            Phase::Finished => {
                drop(requests);
                return Sent::Failed(self.status().map_or_else(
                    || Status::failed_precondition("the request stream is closed"),
                    after_end,
                ));
            }
        };
        let send = |body| sender.send_with(RawMessage::new(body), options);
        let context = &mut Context::from_waker(Waker::noop());
        // A send that has to wait may start a timer.
        let entered = self.runtime.enter();
        // The send, if it has to wait, or else how it ended.
        let tried: Result<_, Sending> = match body.into() {
            // The queue usually has room, so the send is first tried without a box for it. Dropping
            // the try takes the message back.
            Cow::Borrowed(body) => match pin!(send(body.to_vec())).poll(context) {
                Poll::Ready(result) => Ok(result),
                Poll::Pending => Err(Box::pin(send(body.to_vec()))),
            },
            // A try without a box would lose the message if it had to wait.
            Cow::Owned(body) => {
                let mut sending: Sending = Box::pin(send(body));
                match sending.as_mut().poll(context) {
                    Poll::Ready(result) => Ok(result),
                    Poll::Pending => Err(sending),
                }
            }
        };
        drop(entered);
        match tried {
            Ok(Ok(())) => Sent::Queued,
            Ok(Err(error)) => {
                drop(requests);
                Sent::Failed(self.shared.send_status(error))
            }
            Err(sending) => {
                let phase = std::mem::replace(&mut requests.phase, Phase::Finished);
                requests.phase = match phase {
                    Phase::Ready(sender) => Phase::Busy(sender),
                    phase => phase,
                };
                requests.sending = true;
                requests.failure = None;
                drop(requests);
                let taking = Taking {
                    shared: Arc::clone(&self.shared),
                    failure: None,
                };
                self.runtime.spawn(taking.wait(sending));
                Sent::Taken
            }
        }
    }

    /// What the last message that was taken but not queued yet failed with, once.
    #[must_use]
    pub fn send_failure(&self) -> Option<Status> {
        lock(&self.shared.requests).failure.take()
    }

    /// Ends the requests after those that were taken.
    pub fn finish(&self) {
        let mut requests = lock(&self.shared.requests);
        requests.finish = true;
        if matches!(requests.phase, Phase::Ready(_))
            && let Phase::Ready(sender) = std::mem::replace(&mut requests.phase, Phase::Finished)
        {
            // It never fails.
            let _ = sender.finish();
        }
    }

    /// Abandons the unfinished messages that any of `filters` selects, or all without any.
    pub fn supersede(&self, filters: &[SupersedeFilter]) {
        if let Phase::Ready(sender) | Phase::Busy(sender) = &lock(&self.shared.requests).phase {
            sender.supersede_requests_matching(filters);
        }
    }

    /// Changes the call's priority.
    pub fn set_priority(&self, priority: Priority) {
        let requests = lock(&self.shared.requests);
        match &requests.phase {
            Phase::Ready(sender) | Phase::Busy(sender) => sender.set_priority(priority),
            _ => {
                let _ = requests.updates.send(priority);
            }
        }
    }

    /// Cancels the call with `message`, unless it ended, and returns whether it did. The responses
    /// not taken yet are dropped with it.
    pub fn cancel(&self, message: impl Into<String>) -> bool {
        // First, or the aborted task would say that it stopped.
        let cancelled = self.shared.end(Status::cancelled(message), true);
        self.task.abort();
        // Dropping the sender resets the request stream of a call that ended before them.
        lock(&self.shared.requests).phase = Phase::Finished;
        cancelled
    }
}

impl<W: Wake> Shared<W> {
    /// Takes the next message, or finishes, once the message that kept the call busy is queued.
    fn sent(&self, failure: Option<Status>) {
        let waiters = {
            let mut requests = lock(&self.requests);
            requests.sending = false;
            requests.failure = failure;
            let phase = std::mem::replace(&mut requests.phase, Phase::Finished);
            requests.phase = match phase {
                Phase::Busy(sender) if requests.finish => {
                    // It never fails.
                    let _ = sender.finish();
                    Phase::Finished
                }
                Phase::Busy(sender) => Phase::Ready(sender),
                phase => phase,
            };
            let mut waiters = std::mem::take(&mut requests.waiters);
            waiters.append(&mut requests.sent_waiters);
            waiters
        };
        self.wake.wake(waiters);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::{FutureExt as _, StreamExt as _, stream};
    use tokio::sync::oneshot;
    use trevrpc::client::{CallOptions, RpcTransport, StreamingRpcTransport, server_streaming};
    use trevrpc::codec::{Raw, RawMessage};
    use trevrpc::{BoxStream, Code, ResponseEnvelope, ResponseFrame, RpcKind, RpcRequest, Status};

    use super::{Event, Reading, Sending, Stream, Taking};
    use crate::ahead::{BATCH, MESSAGES};
    use crate::testing::runtime;
    use crate::{Closed, Taken, Wake, lock};

    /// Tells a test that a waiter was woken.
    struct Wakes;

    impl Wake for Wakes {
        type Waiter = mpsc::Sender<()>;

        fn wake(&self, waiters: Vec<Self::Waiter>) {
            for waiter in waiters {
                waiter.send(()).expect("the test waits");
            }
        }
    }

    fn call<F>(
        kind: RpcKind,
        run: impl FnOnce(Reading<Wakes>) -> F + Send + 'static,
    ) -> Stream<Wakes>
    where
        F: Future<Output = Result<Status, trevrpc::Error>> + Send,
    {
        Stream::start(Wakes, runtime().handle(), Closed::default(), kind, run)
    }

    fn woken(call: &Stream<Wakes>, event: Event) -> mpsc::Receiver<()> {
        let (waiter, woken) = mpsc::channel();
        if let Some(waiter) = call.wait(event, waiter) {
            waiter.send(()).expect("the test waits");
        }
        woken
    }

    const SOON: Duration = Duration::from_secs(30);

    #[test]
    fn a_call_whose_task_panics_ends() {
        let (go, gone) = tokio::sync::oneshot::channel::<()>();
        let call = call(RpcKind::BidirectionalStreaming, |_reading| async move {
            let _ = gone.await;
            panic!("the task of a test");
        });
        let waits = [Event::Response, Event::Headers, Event::End, Event::Send]
            .map(|event| woken(&call, event));
        go.send(()).expect("the call goes on");
        for woken in waits {
            woken.recv_timeout(SOON).expect("nobody was woken");
        }
        let end = call.status().expect("the call ended");
        assert_eq!(end.code(), Code::Internal);
        assert_eq!(end.message(), "the client panicked");
    }

    #[test]
    fn a_send_whose_task_panics_fails() {
        let call = call(RpcKind::BidirectionalStreaming, |_reading| {
            std::future::pending()
        });
        lock(&call.shared.requests).sending = true;
        let sent = woken(&call, Event::Sent);
        let sending: Sending = Box::pin(async { panic!("the task of a test") });
        let taking = Taking {
            shared: Arc::clone(&call.shared),
            failure: None,
        };
        runtime().spawn(taking.wait(sending));
        sent.recv_timeout(SOON).expect("nobody was woken");
        let failure = call.send_failure().expect("the send failed");
        assert_eq!(failure.message(), "the client panicked");
        call.cancel("done");
    }

    #[test]
    fn a_cancelled_call_ends_as_cancelled() {
        for _ in 0..200 {
            let call = call(RpcKind::ServerStreaming, |_reading| std::future::pending());
            let end = woken(&call, Event::End);
            assert!(call.cancel("enough"));
            end.recv_timeout(SOON).expect("nobody was woken");
            assert_eq!(call.status(), Some(Status::cancelled("enough")));
            assert!(!call.cancel("again"));
        }
    }

    /// The reading task may be in the middle of handing over responses as the call is cancelled.
    #[test]
    fn responses_that_arrive_after_a_cancel_are_dropped() {
        let call = call(RpcKind::ServerStreaming, |_reading| std::future::pending());
        let reading = Reading {
            shared: Arc::clone(&call.shared),
            updates: tokio::sync::mpsc::unbounded_channel().1,
            deadline: None,
            idles: false,
        };
        let message = || vec![(Bytes::from_static(b"message"), None)];
        reading.received(&mut message());
        assert!(matches!(call.take(), Taken::Messages(messages) if messages.len() == 1));
        call.cancel("enough");
        reading.received(&mut message());
        let end = match call.take() {
            Taken::End(end) => Some(end),
            Taken::Nothing | Taken::Messages(_) => None,
        };
        assert_eq!(end, Some(Status::cancelled("enough")));
    }

    /// Nobody takes the responses, so reading stops at the limit, and goes on once somebody does.
    #[test]
    fn reading_ahead_pauses() {
        let call = call(RpcKind::ServerStreaming, |mut reading| async move {
            loop {
                let (messages, _) = reading.room(|_| {}).await?;
                let mut batch = vec![(Bytes::from_static(b"message"), None); messages.min(BATCH)];
                reading.received(&mut batch);
                // Once the call is cancelled there is always room, and only here can the task end.
                tokio::task::yield_now().await;
            }
        });
        for _ in 0..3 {
            let paused = std::time::Instant::now();
            while !call.is_paused() {
                assert!(paused.elapsed() < SOON, "it should stop reading");
                std::thread::yield_now();
            }
            let taken = match call.take() {
                Taken::Messages(messages) => messages.len(),
                Taken::Nothing | Taken::End(_) => 0,
            };
            assert_eq!(taken, MESSAGES);
        }
        call.cancel("done");
    }

    /// Tells an asynchronous test that a waiter was woken.
    struct Signals;

    impl Wake for Signals {
        type Waiter = oneshot::Sender<()>;

        fn wake(&self, waiters: Vec<Self::Waiter>) {
            for waiter in waiters {
                let _ = waiter.send(());
            }
        }
    }

    /// Answers a call with the frames that the test sends.
    struct Frames(std::sync::Mutex<Option<BoxStream<ResponseFrame>>>);

    #[trevrpc::async_trait]
    impl RpcTransport for Frames {
        async fn call(
            &self,
            _request: RpcRequest,
            _body: Vec<u8>,
        ) -> trevrpc::Result<ResponseEnvelope<Bytes>> {
            Err(Status::unimplemented("streaming only").into())
        }
    }

    #[trevrpc::async_trait]
    impl StreamingRpcTransport for Frames {
        async fn streaming_call(
            &self,
            _request: RpcRequest,
            _body: BoxStream<Vec<u8>>,
        ) -> trevrpc::Result<BoxStream<ResponseFrame>> {
            let frames = lock(&self.0).take();
            frames.ok_or_else(|| Status::unavailable("one call only").into())
        }
    }

    const IDLE: Duration = Duration::from_secs(1);

    /// A call with an idle timeout, on the test's own paused runtime, that gets the frames that the
    /// test sends.
    struct Quiet {
        call: Stream<Signals>,
        frames: tokio::sync::mpsc::UnboundedSender<ResponseFrame>,
    }

    impl Quiet {
        fn start() -> Self {
            let (frames, received) = tokio::sync::mpsc::unbounded_channel();
            let received = stream::unfold(received, |mut received| async move {
                received.recv().await.map(|frame| (Ok(frame), received))
            });
            let options = CallOptions::new().with_stream_idle_timeout(Some(IDLE));
            let kind = RpcKind::ServerStreaming;
            let handle = tokio::runtime::Handle::current();
            let transport = Frames(std::sync::Mutex::new(Some(received.boxed())));
            let call = Stream::start(
                Signals,
                &handle,
                Closed::default(),
                kind,
                |mut reading| async move {
                    reading.bound(&options);
                    let request = RawMessage::new(Vec::new());
                    let path = "/test.Service/Method";
                    let call = server_streaming::<_, _, Bytes, _>(
                        &transport, path, &request, options, Raw,
                    );
                    reading.read(call.await?).await
                },
            );
            Self { call, frames }
        }

        fn send(&self, frame: ResponseFrame) {
            self.frames.send(frame).expect("the call runs");
        }

        fn wait(&self, event: Event) -> oneshot::Receiver<()> {
            let (waiter, woken) = oneshot::channel();
            let waiter = self.call.wait(event, waiter);
            assert!(waiter.is_none(), "nothing happened yet");
            woken
        }

        /// Lets the time pass that nobody waits, after which the call goes on.
        async fn nobody_waits(&self) {
            tokio::time::sleep(IDLE.saturating_mul(5)).await;
            assert_eq!(self.call.status(), None);
        }

        /// Checks that the call ends once the application waited for `event` for `left`.
        async fn ends_after(&self, event: Event, left: Duration) {
            let waited = tokio::time::Instant::now();
            ended(self.wait(event)).await;
            assert_eq!(waited.elapsed(), left);
            let end = self.call.status().expect("the call ended");
            assert_eq!(end.code(), Code::Unavailable);
            assert_eq!(end.message(), "response stream idle timeout");
            let let_go = self.frames.closed().now_or_never().is_some();
            assert!(let_go, "the call let go of the response");
        }
    }

    /// Waits for the end of a call, which fails rather than hangs if the call does not time out.
    async fn ended(woken: oneshot::Receiver<()>) {
        let woken = tokio::time::timeout(IDLE.saturating_mul(100), woken).await;
        woken.expect("the call timed out").expect("the call ended");
    }

    fn message() -> ResponseFrame {
        ResponseFrame::message(Bytes::from_static(b"message"))
    }

    /// Although the task reads ahead, the idle timeout counts only while someone waits: a server that
    /// waits for the application, which takes its time, did not stop sending.
    #[tokio::test(start_paused = true)]
    async fn the_idle_timeout_counts_only_while_someone_waits() {
        let quiet = Quiet::start();
        // Neither before the headers nor after them does it count while nobody waits.
        quiet.nobody_waits().await;
        let headers = quiet.wait(Event::Headers);
        quiet.send(ResponseFrame::Headers(trevrpc::Metadata::new()));
        headers.await.expect("the headers arrived");
        quiet.nobody_waits().await;
        for _ in 0..2 {
            let response = quiet.wait(Event::Response);
            tokio::time::sleep(IDLE / 2).await;
            quiet.send(message());
            response.await.expect("a message arrived");
            // Whether or not the application took it.
            quiet.nobody_waits().await;
            assert!(matches!(quiet.call.take(), Taken::Messages(messages) if messages.len() == 1));
            quiet.nobody_waits().await;
        }
        quiet.ends_after(Event::Response, IDLE).await;
    }

    /// The bindings wait for the headers and the end by themselves to hand them to callbacks.
    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_callback_does_not_count_as_idle_time() {
        let quiet = Quiet::start();
        let headers = quiet.wait(Event::ReportHeaders);
        let end = quiet.wait(Event::ReportEnd);
        quiet.nobody_waits().await;
        quiet.send(message());
        headers.await.expect("the headers are known");
        quiet.nobody_waits().await;
        assert!(matches!(quiet.call.take(), Taken::Messages(messages) if messages.len() == 1));
        quiet.ends_after(Event::Response, IDLE).await;
        end.await.expect("the end is known");
    }

    /// A message is not what the application waits for that waits for the end.
    #[tokio::test(start_paused = true)]
    async fn waiting_for_the_end_counts_as_idle_time() {
        let quiet = Quiet::start();
        quiet.ends_after(Event::End, IDLE).await;

        let quiet = Quiet::start();
        let end = quiet.wait(Event::End);
        tokio::time::sleep(IDLE / 2).await;
        quiet.send(message());
        let started = tokio::time::Instant::now();
        ended(end).await;
        assert_eq!(started.elapsed(), IDLE, "the message started it over");
        assert_eq!(
            quiet.call.status().expect("an end").code(),
            Code::Unavailable
        );
    }

    /// The time between two waits does not count, and the waits themselves add up.
    #[tokio::test(start_paused = true)]
    async fn only_the_waits_add_up_after_one_was_given_up() {
        for (event, all) in [Event::Response, Event::Headers, Event::End]
            .into_iter()
            .flat_map(|event| [(event, false), (event, true)])
        {
            let quiet = Quiet::start();
            let waiting = quiet.wait(event);
            tokio::time::sleep(IDLE / 4).await;
            if all {
                quiet.call.forget_all(event);
            } else {
                quiet.call.forget(|_| true);
            }
            waiting.await.expect_err("the waiter is gone");
            quiet.nobody_waits().await;
            quiet.ends_after(event, IDLE * 3 / 4).await;
        }
    }

    #[test]
    fn a_waiter_that_gave_up_is_not_woken() {
        let call = call(RpcKind::ServerStreaming, |_reading| std::future::pending());
        let end = woken(&call, Event::End);
        call.forget(|_| true);
        call.cancel("done");
        assert!(end.recv_timeout(SOON).is_err());
    }
}
