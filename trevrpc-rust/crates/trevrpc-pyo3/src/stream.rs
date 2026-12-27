//! Streaming calls: a task that reads the responses ahead, and the state it shares with Python.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::Stream as _;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use trevrpc::client::{RequestSender, ResponseStream};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{Error, MessageOptions, MessageTiming, Metadata, Priority, Status, SupersedeFilter};

use crate::client::Closed;
use crate::convert;
use crate::reactor::{Queue, Ready, forget};
use crate::runtime::lock;

/// How far a call reads ahead of Python: up to this many messages, or this many bytes and what is
/// left of one message. Python takes all of them at once, so more messages mean fewer trips between the two.
const READ_AHEAD_MESSAGES: usize = 128;
const READ_AHEAD_BYTES: usize = 1 << 20;
/// The most messages handed over at once, so that a fast server's first ones do not wait.
const BATCH: usize = 32;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    ClientStreaming,
    ServerStreaming,
    Bidirectional,
}

impl Kind {
    /// From `trevrpc.MethodKind`. A unary method has no stream, so its kind does not matter.
    pub fn from_wire(kind: u8) -> PyResult<Self> {
        match kind {
            0 | 3 => Ok(Self::Bidirectional),
            1 => Ok(Self::ClientStreaming),
            2 => Ok(Self::ServerStreaming),
            _ => Err(PyValueError::new_err("not a method kind")),
        }
    }
}

type Message = (Bytes, Option<MessageTiming>);

/// The response side of a call.
#[derive(Default)]
struct Responses {
    messages: VecDeque<Message>,
    bytes: usize,
    headers: Option<Metadata>,
    /// How the call ended, which follows the queued messages.
    end: Option<Status>,
    /// Who waits for a message or the end, for the headers, and for the end.
    receivers: Vec<Py<PyAny>>,
    header_waiters: Vec<Py<PyAny>>,
    end_waiters: Vec<Py<PyAny>>,
    /// The reading task, while it waits for room.
    reader: Option<Waker>,
}

impl Responses {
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
struct Requests {
    phase: Phase,
    /// Whether the requests finish once the accepted message is sent.
    finish: bool,
    /// Whether an accepted message is still to be queued or to fail, which outlasts the phase when
    /// the call is cancelled.
    sending: bool,
    /// What the last accepted message that had to wait failed with.
    failure: Option<Status>,
    /// Who waits for the phase to change.
    waiters: Vec<Py<PyAny>>,
    /// Who waits for what became of the accepted message.
    sent_waiters: Vec<Py<PyAny>>,
    /// Priority changes for a server-streaming call, whose response stream takes them.
    updates: mpsc::UnboundedSender<Priority>,
}

pub struct Shared {
    queue: Arc<Queue>,
    closed: Closed,
    kind: Kind,
    responses: Mutex<Responses>,
    requests: Mutex<Requests>,
}

impl Shared {
    fn wake(&self, waiters: Vec<Py<PyAny>>) {
        if !waiters.is_empty() {
            self.queue.extend(waiters.into_iter().map(Ready::Wake));
        }
    }

    /// What a send that failed with `error` reports: how the call ended, when that is known.
    fn send_status(&self, error: Error) -> Status {
        let end = lock(&self.responses).end.clone();
        end.filter(|status| !status.is_ok())
            .unwrap_or_else(|| self.closed.status(error))
    }

    /// Ends the call, unless it ended before.
    fn end(&self, status: Status, clear: bool) {
        let waiters = {
            let mut responses = lock(&self.responses);
            if responses.end.is_some() {
                return;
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
        self.wake(waiters);
        let waiters = std::mem::take(&mut lock(&self.requests).waiters);
        self.wake(waiters);
    }
}

/// The reading task's side of a call.
pub struct Reading {
    shared: Arc<Shared>,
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

impl Reading {
    /// Hands the opened call its sender.
    pub fn opened(&self, sender: Sender) {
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
        self.shared.wake(waiters);
    }

    /// Sets how long the call may still take.
    pub fn bound(&mut self, timeout: Option<Duration>) {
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
    pub async fn read(mut self, mut response: ResponseStream<Bytes, Raw>) -> Result<Status, Error> {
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
        self.shared.wake(waiters);

        let one = self.shared.kind == Kind::ClientStreaming;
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
            let bytes = batch.iter().map(|(body, _)| body.len()).sum::<usize>();
            responses.bytes = responses.bytes.saturating_add(bytes);
            responses.messages.extend(batch.drain(..));
            std::mem::take(&mut responses.receivers)
        };
        self.shared.wake(waiters);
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

/// An instant, and the time that `clock`, an event loop's, told then. The thread may be descheduled
/// between the two, which would put off every time of the call, so this takes the closest of a few.
pub fn epoch(clock: &Bound<'_, PyAny>) -> PyResult<(Instant, f64)> {
    let read = || {
        let instant = Instant::now();
        let time = clock.call0()?.extract::<f64>()?;
        PyResult::Ok((instant.elapsed(), instant, time))
    };
    let mut closest = read()?;
    for _ in 0..2 {
        let next = read()?;
        if next.0 < closest.0 {
            closest = next;
        }
    }
    Ok((closest.1, closest.2))
}

/// A streaming call.
#[pyclass(frozen)]
pub struct Stream {
    shared: Arc<Shared>,
    runtime: &'static Runtime,
    task: AbortHandle,
    /// An instant and the event loop's time then, for a timed call.
    epoch: Option<(Instant, f64)>,
}

impl Stream {
    pub fn start<F>(
        queue: Arc<Queue>,
        runtime: &'static Runtime,
        closed: Closed,
        kind: Kind,
        epoch: Option<(Instant, f64)>,
        run: impl FnOnce(Reading) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = Result<Status, Error>> + Send,
    {
        let (changes, updates) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            queue,
            closed,
            kind,
            responses: Mutex::default(),
            requests: Mutex::new(Requests {
                phase: if kind == Kind::ServerStreaming {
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
        let call = Arc::clone(&shared);
        let task = runtime.spawn(async move {
            let reading = Reading {
                shared: Arc::clone(&call),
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
            runtime,
            task: task.abort_handle(),
            epoch,
        }
    }
}

fn python_status(py: Python<'_>, status: Option<Status>) -> PyResult<Option<Bound<'_, PyAny>>> {
    status
        .map(|status| convert::status(py, &status).map(Bound::into_any))
        .transpose()
}

/// What a `send` did, besides sending the message (`None`) and failing (a status).
const ACCEPTED: u8 = 1;
const REFUSED: u8 = 2;

#[pymethods]
impl Stream {
    /// Every response read so far, as a list of bytes, or of `(bytes, timing)` for a timed call;
    /// the status the call ended with, after the last of them; or `None` when there is nothing
    /// yet.
    fn take<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let (messages, reader) = {
            let mut responses = lock(&self.shared.responses);
            if responses.messages.is_empty() {
                // Read under the same lock: messages that arrive later come before a later end.
                let end = responses.end.clone();
                drop(responses);
                return python_status(py, end);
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
        let Some((epoch, epoch_time)) = self.epoch else {
            let messages = messages.iter().map(|(body, _)| PyBytes::new(py, body));
            return PyList::new(py, messages.collect::<Vec<_>>()).map(|list| Some(list.into_any()));
        };
        let time = |at: Instant| match at.checked_duration_since(epoch) {
            Some(later) => epoch_time + later.as_secs_f64(),
            None => epoch_time - epoch.saturating_duration_since(at).as_secs_f64(),
        };
        let list = PyList::empty(py);
        for (body, timing) in &messages {
            let timing = timing.map(|timing| {
                (
                    time(timing.first_byte_at),
                    time(timing.last_byte_at),
                    timing.wire_size,
                    timing.later_bytes,
                )
            });
            list.append((PyBytes::new(py, body), timing))?;
        }
        Ok(Some(list.into_any()))
    }

    /// Resolves `future` once there is a response or the call ended, or returns false when that
    /// is so already.
    fn wait(&self, future: Py<PyAny>) -> bool {
        let mut responses = lock(&self.shared.responses);
        if !responses.messages.is_empty() || responses.end.is_some() {
            return false;
        }
        responses.receivers.push(future);
        true
    }

    /// The response headers, once known.
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        // Copied, since making Python objects may run a finalizer that calls back into a call.
        let headers = lock(&self.shared.responses).headers.clone();
        headers
            .map(|headers| convert::metadata(py, &headers))
            .transpose()
    }

    /// As `wait`, for the headers or the end.
    fn wait_headers(&self, future: Py<PyAny>) -> bool {
        let mut responses = lock(&self.shared.responses);
        if responses.headers.is_some() || responses.end.is_some() {
            return false;
        }
        responses.header_waiters.push(future);
        true
    }

    /// The status the call ended with, once it has.
    fn status<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let end = lock(&self.shared.responses).end.clone();
        python_status(py, end)
    }

    /// As `wait`, for the end.
    fn wait_status(&self, future: Py<PyAny>) -> bool {
        let mut responses = lock(&self.shared.responses);
        if responses.end.is_some() {
            return false;
        }
        responses.end_waiters.push(future);
        true
    }

    /// Drops a future that one of the `wait` methods took and nobody awaits any more.
    fn forget(&self, future: Py<PyAny>) {
        {
            let mut responses = lock(&self.shared.responses);
            forget(&mut responses.receivers, &future);
            forget(&mut responses.header_waiters, &future);
            forget(&mut responses.end_waiters, &future);
        }
        let mut requests = lock(&self.shared.requests);
        forget(&mut requests.waiters, &future);
        forget(&mut requests.sent_waiters, &future);
    }

    /// Sends a message. Returns `None` once it is queued, 1 when it was taken and is queued or
    /// failed (see `send_failure`) after `wait_sent`, 2 when it was not taken and may be sent again
    /// after `wait_send`, or the status the call ended with.
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &[u8],
        group: u64,
        layer: u8,
        urgency: Option<u8>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let mut options = MessageOptions::new().with_group(group).with_layer(layer);
        if let Some(urgency) = urgency {
            options = options.with_urgency(urgency);
        }
        let answer = |value: u8| Ok(Some(value.into_pyobject(py)?.into_any()));
        let mut requests = lock(&self.shared.requests);
        let sender = match &requests.phase {
            Phase::Ready(sender) => sender,
            Phase::Opening | Phase::Busy(_) => return answer(REFUSED),
            Phase::Finished => {
                let closed = Status::failed_precondition("the request stream is closed");
                return convert::status(py, &closed).map(|status| Some(status.into_any()));
            }
        };
        let runtime = self.runtime;
        let mut sending: Sending =
            Box::pin(sender.send_with(RawMessage::new(body.to_vec()), options));
        // A send that has to wait may start a timer.
        let tried = {
            let _entered = runtime.enter();
            sending
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        };
        match tried {
            Poll::Ready(Ok(())) => Ok(None),
            Poll::Ready(Err(error)) => {
                drop(requests);
                let status = self.shared.send_status(error);
                convert::status(py, &status).map(|status| Some(status.into_any()))
            }
            Poll::Pending => {
                let phase = std::mem::replace(&mut requests.phase, Phase::Finished);
                requests.phase = match phase {
                    Phase::Ready(sender) => Phase::Busy(sender),
                    phase => phase,
                };
                requests.sending = true;
                requests.failure = None;
                drop(requests);
                let shared = Arc::clone(&self.shared);
                runtime.spawn(async move {
                    // It ends with the call at the latest.
                    let failure = sending.await.err().map(|error| shared.send_status(error));
                    shared.sent(failure);
                });
                answer(ACCEPTED)
            }
        }
    }

    /// What the last message that was taken but not queued yet failed with, once.
    fn send_failure<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let failure = lock(&self.shared.requests).failure.take();
        python_status(py, failure)
    }

    /// Resolves `future` once the message that was taken is queued or failed, or returns false when
    /// that is so already.
    fn wait_sent(&self, future: Py<PyAny>) -> bool {
        let mut requests = lock(&self.shared.requests);
        if requests.sending {
            requests.sent_waiters.push(future);
        }
        requests.sending
    }

    /// Resolves `future` once a send may be taken again or the call ended, or returns false when
    /// that is so already.
    fn wait_send(&self, future: Py<PyAny>) -> bool {
        if lock(&self.shared.responses).end.is_some() {
            return false;
        }
        let mut requests = lock(&self.shared.requests);
        if !matches!(requests.phase, Phase::Opening | Phase::Busy(_)) {
            return false;
        }
        requests.waiters.push(future);
        drop(requests);
        // The call may have ended in between, and woken the waiters before this one joined them.
        if lock(&self.shared.responses).end.is_some() {
            let waiters = std::mem::take(&mut lock(&self.shared.requests).waiters);
            self.shared.wake(waiters);
        }
        true
    }

    /// Ends the requests after those that were taken.
    fn finish(&self) {
        let mut requests = lock(&self.shared.requests);
        requests.finish = true;
        if matches!(requests.phase, Phase::Ready(_))
            && let Phase::Ready(sender) = std::mem::replace(&mut requests.phase, Phase::Finished)
        {
            // It never fails.
            let _ = sender.finish();
        }
    }

    /// Abandons the unfinished messages that any `(kind, value)` of `filters` selects, or all:
    /// kind 0 is before a group, and 1 from a layer.
    fn supersede(&self, filters: Vec<(u8, u64)>) {
        let filters = filters
            .into_iter()
            .map(|(kind, value)| match kind {
                0 => SupersedeFilter::before_group(value),
                _ => SupersedeFilter::from_layer(u8::try_from(value).unwrap_or(u8::MAX)),
            })
            .collect::<Vec<_>>();
        if let Phase::Ready(sender) | Phase::Busy(sender) = &lock(&self.shared.requests).phase {
            sender.supersede_requests_matching(&filters);
        }
    }

    fn set_priority(&self, urgency: u8, incremental: bool) {
        let priority = Priority::new(urgency, incremental);
        let requests = lock(&self.shared.requests);
        match &requests.phase {
            Phase::Ready(sender) | Phase::Busy(sender) => sender.set_priority(priority),
            _ => {
                let _ = requests.updates.send(priority);
            }
        }
    }

    /// Cancels the call unless it ended.
    fn cancel(&self, message: String) {
        self.task.abort();
        self.shared.end(Status::cancelled(message), true);
        // Dropping the sender resets the request stream of a call that ended before them.
        lock(&self.shared.requests).phase = Phase::Finished;
    }
}

impl Shared {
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
        self.wake(waiters);
    }
}
