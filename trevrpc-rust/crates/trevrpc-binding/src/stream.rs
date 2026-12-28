//! Streaming calls: a task that reads the responses ahead, and the state it shares with the other
//! language's threads.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream as _;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use trevrpc::client::{RequestSender, ResponseStream};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{
    Error, MessageOptions, MessageTiming, Metadata, Priority, RpcKind, Status, SupersedeFilter,
};

use crate::channel::Closed;
use crate::{Wake, lock};

/// How far a call reads ahead of its caller: up to this many messages, or this many bytes and what
/// is left of one message. The caller takes all of them at once, so more messages mean fewer trips
/// between the two languages.
const READ_AHEAD_MESSAGES: usize = 128;
const READ_AHEAD_BYTES: usize = 1 << 20;
/// The most messages handed over at once, so that a fast server's first ones do not wait.
const BATCH: usize = 32;

/// A response message, and when it arrived in a call that asked for it.
pub type Message = (Bytes, Option<MessageTiming>);

/// The response side of a call.
struct Responses<T> {
    messages: VecDeque<Message>,
    bytes: usize,
    headers: Option<Metadata>,
    /// How the call ended, which follows the queued messages.
    end: Option<Status>,
    /// Who waits for a message or the end, for the headers, and for the end.
    receivers: Vec<T>,
    header_waiters: Vec<T>,
    end_waiters: Vec<T>,
    /// The reading task, while it waits for room.
    reader: Option<Waker>,
}

impl<T> Default for Responses<T> {
    fn default() -> Self {
        Self {
            messages: VecDeque::new(),
            bytes: 0,
            headers: None,
            end: None,
            receivers: Vec::new(),
            header_waiters: Vec::new(),
            end_waiters: Vec::new(),
            reader: None,
        }
    }
}

impl<T> Responses<T> {
    /// How many messages and bytes more may be read ahead, unless either is none.
    fn room(&self) -> Option<(usize, usize)> {
        let messages = READ_AHEAD_MESSAGES.saturating_sub(self.messages.len());
        let bytes = READ_AHEAD_BYTES.saturating_sub(self.bytes);
        (messages > 0 && bytes > 0).then_some((messages, bytes))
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
        let end = lock(&self.responses).end.clone();
        end.filter(|status| !status.is_ok())
            .unwrap_or_else(|| self.closed.status(error))
    }

    /// Ends the call, unless it ended before. Returns whether it did.
    fn end(&self, status: Status, clear: bool) -> bool {
        let waiters = {
            let mut responses = lock(&self.responses);
            if responses.end.is_some() {
                return false;
            }
            responses.end = Some(status);
            if clear {
                responses.messages.clear();
            }
            let mut waiters = std::mem::take(&mut responses.receivers);
            waiters.append(&mut responses.header_waiters);
            waiters.append(&mut responses.end_waiters);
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
}

/// What reading some responses ended with.
enum Read {
    /// More may come.
    Messages,
    End(Status),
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

    /// Sets how long the call may still take.
    pub(crate) fn bound(&mut self, timeout: Option<Duration>) {
        self.deadline =
            timeout.and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
    }

    /// Waits until more may be read ahead, and returns how many messages and bytes. The response
    /// stream sees neither a priority change, the deadline nor the channel closing while nobody
    /// reads it, so this passes the changes to `set_priority`, and fails for the others.
    async fn room(
        &mut self,
        mut set_priority: impl FnMut(Priority),
    ) -> Result<(usize, usize), Error> {
        let (shared, updates) = (&self.shared, &mut self.updates);
        // Usually there is, and reading passes on the changes too.
        let room = lock(&shared.responses).room();
        if let Some(room) = room {
            return Ok(room);
        }
        let room = poll_fn(|cx| {
            while let Poll::Ready(Some(priority)) = updates.poll_recv(cx) {
                set_priority(priority);
            }
            let mut responses = lock(&shared.responses);
            if let Some(room) = responses.room() {
                return Poll::Ready(room);
            }
            responses.reader = Some(cx.waker().clone());
            Poll::Pending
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
        let headers = {
            let updates = &mut self.updates;
            match response_priority(&mut response, updates).await {
                Ok(headers) => headers,
                Err(error) => return ended(&response, error),
            }
        };
        let waiters = {
            let mut responses = lock(&self.shared.responses);
            responses.headers = Some(headers);
            std::mem::take(&mut responses.header_waiters)
        };
        self.shared.wake.wake(waiters);

        let one = self.shared.kind == RpcKind::ClientStreaming;
        let mut received = 0_usize;
        let mut response = response.timed();
        let mut batch = Vec::new();
        loop {
            let (messages, bytes) = self
                .room(|priority| response.get_mut().set_priority(priority))
                .await?;
            let mut batch_bytes = 0_usize;
            let read = poll_fn(|cx| {
                while let Poll::Ready(Some(priority)) = self.updates.poll_recv(cx) {
                    response.get_mut().set_priority(priority);
                }
                loop {
                    match Pin::new(&mut response).poll_next(cx) {
                        Poll::Ready(Some(Ok(message))) => {
                            batch_bytes = batch_bytes.saturating_add(message.0.len());
                            batch.push(message);
                            if batch.len() >= messages.min(BATCH) || batch_bytes >= bytes {
                                return Poll::Ready(Ok(Read::Messages));
                            }
                        }
                        Poll::Ready(Some(Err(error))) => {
                            let ended = ended(response.get_mut(), error);
                            return Poll::Ready(ended.map(Read::End));
                        }
                        Poll::Ready(None) => {
                            let status = response.get_mut().terminal_status().cloned();
                            return Poll::Ready(Ok(Read::End(status.unwrap_or_else(Status::ok))));
                        }
                        Poll::Pending if batch.is_empty() => return Poll::Pending,
                        Poll::Pending => return Poll::Ready(Ok(Read::Messages)),
                    }
                }
            })
            .await;
            received = received.saturating_add(batch.len());
            if one && received > 1 {
                return Err(Status::internal("more than one response message").into());
            }
            self.received(&mut batch);
            if let Read::End(status) = read? {
                if one && received != 1 && status.is_ok() {
                    return Err(Status::internal("OK status without a response message").into());
                }
                return Ok(status);
            }
        }
    }

    fn received(&self, batch: &mut Vec<Message>) {
        if batch.is_empty() {
            return;
        }
        let waiters = {
            let mut responses = lock(&self.shared.responses);
            if responses.end.is_some() {
                // Cancelled while this task ran, and it is aborted only once it waits.
                batch.clear();
                return;
            }
            let bytes = batch.iter().map(|(body, _)| body.len()).sum::<usize>();
            responses.bytes = responses.bytes.saturating_add(bytes);
            responses.messages.extend(batch.drain(..));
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

/// Waits for the response headers, and passes on the priority changes made meanwhile.
async fn response_priority(
    response: &mut ResponseStream<Bytes, Raw>,
    updates: &mut mpsc::UnboundedReceiver<Priority>,
) -> Result<Metadata, Error> {
    loop {
        tokio::select! {
            biased;
            Some(priority) = updates.recv() => response.set_priority(priority),
            headers = response.headers() => return Ok(headers?.clone()),
        }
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

/// What [`Stream::take`] found.
pub enum Taken {
    /// Nothing yet.
    Nothing,
    /// Every response read so far.
    Messages(VecDeque<Message>),
    /// How the call ended, after the last response.
    End(Status),
}

/// What [`Stream::take`] would find.
pub enum Ready {
    Nothing,
    Messages,
    /// How the call ended, whose responses were all taken.
    End(Status),
}

/// What a wait is for.
#[derive(Clone, Copy)]
pub enum Event {
    /// A response, or the end.
    Response,
    /// The response headers, or the end.
    Headers,
    /// The end.
    End,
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
    pub fn take(&self) -> Taken {
        let (messages, reader) = {
            let mut responses = lock(&self.shared.responses);
            if responses.messages.is_empty() {
                // Read under the same lock: messages that arrive later come before a later end.
                return responses.end.clone().map_or(Taken::Nothing, Taken::End);
            }
            responses.bytes = 0;
            (
                std::mem::take(&mut responses.messages),
                responses.reader.take(),
            )
        };
        if let Some(reader) = reader {
            reader.wake();
        }
        Taken::Messages(messages)
    }

    /// What [`Self::take`] would find now, which leaves it there.
    #[must_use]
    pub fn ready(&self) -> Ready {
        let responses = lock(&self.shared.responses);
        if !responses.messages.is_empty() {
            return Ready::Messages;
        }
        responses.end.clone().map_or(Ready::Nothing, Ready::End)
    }

    /// The response headers, once known.
    #[must_use]
    pub fn headers(&self) -> Option<Metadata> {
        lock(&self.shared.responses).headers.clone()
    }

    /// The status the call ended with, once it has.
    #[must_use]
    pub fn status(&self) -> Option<Status> {
        lock(&self.shared.responses).end.clone()
    }

    /// Whether the call stopped reading, as nobody took what it read ahead. For tests.
    #[must_use]
    pub fn is_paused(&self) -> bool {
        lock(&self.shared.responses).reader.is_some()
    }

    /// Whether a message that was taken still waits for room. For tests.
    #[must_use]
    pub fn is_sending(&self) -> bool {
        lock(&self.shared.requests).sending
    }

    /// Has `waiter` woken once `event` happened, or returns it when that is so already.
    pub fn wait(&self, event: Event, waiter: W::Waiter) -> Option<W::Waiter> {
        match event {
            Event::Response | Event::Headers | Event::End => self.wait_response(event, waiter),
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
        }
        let mut requests = lock(&self.shared.requests);
        requests.waiters.retain(|waiter| !gone(waiter));
        requests.sent_waiters.retain(|waiter| !gone(waiter));
    }

    fn wait_response(&self, event: Event, waiter: W::Waiter) -> Option<W::Waiter> {
        let mut responses = lock(&self.shared.responses);
        let over = responses.end.is_some()
            || match event {
                Event::Response => !responses.messages.is_empty(),
                Event::Headers => responses.headers.is_some(),
                _ => false,
            };
        if over {
            return Some(waiter);
        }
        match event {
            Event::Response => responses.receivers.push(waiter),
            Event::Headers => responses.header_waiters.push(waiter),
            _ => responses.end_waiters.push(waiter),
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
        if lock(&self.shared.responses).end.is_some() {
            let waiters = std::mem::take(&mut lock(&self.shared.requests).waiters);
            self.shared.wake.wake(waiters);
        }
        None
    }

    /// Sends a message.
    pub fn send(&self, body: &[u8], options: MessageOptions) -> Sent {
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
        let send = || sender.send_with(RawMessage::new(body.to_vec()), options);
        // A send that has to wait may start a timer.
        let entered = self.runtime.enter();
        // The queue usually has room, so the send is first tried without a box for it.
        let tried = pin!(send()).poll(&mut Context::from_waker(Waker::noop()));
        match tried {
            Poll::Ready(Ok(())) => Sent::Queued,
            Poll::Ready(Err(error)) => {
                drop(requests);
                Sent::Failed(self.shared.send_status(error))
            }
            Poll::Pending => {
                // Dropping the try took the message back.
                let sending: Sending = Box::pin(send());
                drop(entered);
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
    use std::sync::{Arc, OnceLock, mpsc};
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::runtime::{Builder, Runtime};
    use trevrpc::{Code, RpcKind, Status};

    use super::{BATCH, Event, READ_AHEAD_MESSAGES, Reading, Sending, Stream, Taken, Taking};
    use crate::{Closed, Wake, lock};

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

    fn runtime() -> &'static Runtime {
        static RUNTIME: OnceLock<Runtime> = OnceLock::new();
        RUNTIME.get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("a runtime")
        })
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
            assert_eq!(taken, READ_AHEAD_MESSAGES);
        }
        call.cancel("done");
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
