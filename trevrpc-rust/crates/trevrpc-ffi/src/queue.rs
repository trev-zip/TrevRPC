//! A queue's channels, servers and calls, addressed by handles, and what became of them.

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, Channel, ChannelPhase};
use trevrpc::codec::RawMessage;
use trevrpc::server::RequestContext;
use trevrpc::{
    ConnectionStats, MessageOptions, Metadata, Priority, ResponseEnvelope, RpcKind, Status,
    SupersedeFilter,
};
use trevrpc_binding::{
    Authorization, Closed, Connect, Event as Wait, Message, Method, Ready, Report, Sent, Session,
    Sessions, Stream, Taken, Wire, connected, lock,
};

use crate::authorizing::Question;
use crate::events::{EventQueue, Item, Later, Waiter, WakeFunction};
use crate::http::{HttpHead, HttpRequest};
use crate::runtime::{Threads, Trust};
use crate::serving::{Announced, Answering, ServerEntry, gone};
use crate::{TrevrpcEventKind, TrevrpcResult};

/// How a call that the application cancels ends.
const CANCELLED: &str = "the call was cancelled";

/// An event as the application gets it.
pub struct Event {
    pub kind: TrevrpcEventKind,
    pub handle: u64,
    pub user_data: u64,
    /// How a channel, server, call or its requests ended.
    pub status: Option<Status>,
    /// The path of the method of a call to authorize.
    pub path: String,
    /// The response of a unary call, or the request of one to a server.
    pub body: Bytes,
    pub headers: Metadata,
    /// What an HTTP request asks for.
    pub http: Option<Box<HttpHead>>,
    /// What a server reports of a call, and how many calls it did not report so far.
    pub report: Option<(Box<Report>, u64)>,
}

impl Event {
    pub fn new(kind: TrevrpcEventKind, handle: u64, user_data: u64) -> Self {
        Self {
            kind,
            handle,
            user_data,
            status: None,
            path: String::new(),
            body: Bytes::new(),
            headers: Metadata::new(),
            http: None,
            report: None,
        }
    }

    fn ended(kind: TrevrpcEventKind, handle: u64, user_data: u64, status: Status) -> Self {
        Self {
            status: Some(status),
            ..Self::new(kind, handle, user_data)
        }
    }
}

pub struct ChannelEntry {
    /// The channel, once connected.
    channel: Option<Channel>,
    closed: Closed,
    sessions: Arc<Sessions<Later>>,
    /// Whether an event will say that there is a session.
    awaits_session: bool,
    user_data: u64,
    /// The most bytes of a response message, if the channel says so.
    max_message_size: Option<usize>,
    task: AbortHandle,
}

pub struct Streaming {
    stream: Stream<Arc<EventQueue>>,
    user_data: u64,
    /// When the call started, which the times of its messages count from.
    started: Instant,
    /// Whether the call says by itself when there are responses or it ended: an event of that is
    /// waited for or queued. Otherwise the application has it, and `receive` starts over.
    waiting: AtomicBool,
    /// Whether a send was refused since the last `SEND_READY`.
    refused: AtomicBool,
    /// Whether the call takes no more requests: it has none, or they were finished.
    finished: AtomicBool,
    /// Whether the application cancelled the call, and so takes no more responses.
    cancelled: AtomicBool,
}

impl Streaming {
    /// Has the call say when `event` happened, or says so at once if it has.
    fn wait(&self, events: &EventQueue, waiter: Waiter) {
        if let Some(waiter) = self.stream.wait(waiter.event, waiter) {
            events.push(Item::Call(waiter));
        }
    }

    /// Has the call say again when there are responses or it ended, unless it does.
    fn resume(&self, events: &EventQueue, call: u64) {
        if !self.waiting.swap(true, Ordering::SeqCst) {
            let event = Wait::Response;
            self.wait(events, Waiter { call, event });
        }
    }

    /// Leaves it to the application to take the responses that there are, unless it cancelled the
    /// call. It may have done so on another thread since the call was found to have some, when the
    /// call still said by itself what comes next: then that is the end, which the call says again.
    fn hand_over(&self, events: &EventQueue, call: u64) -> bool {
        self.waiting.store(false, Ordering::SeqCst);
        let cancelled = self.cancelled.load(Ordering::SeqCst);
        if cancelled {
            self.resume(events, call);
        }
        !cancelled
    }
}

#[derive(Clone)]
pub enum Call {
    Unary(AbortHandle),
    Streaming(Arc<Streaming>),
    /// One to a server, which the application answers.
    Incoming(Arc<Answering>),
    /// An HTTP request that is no call, which the application answers.
    Http(Arc<HttpRequest>),
    /// One to a server, before, which the application authorizes.
    Asking(Arc<Authorization<Question>>),
}

#[derive(Default)]
pub struct Handles {
    last: u64,
    pub channels: HashMap<u64, ChannelEntry>,
    pub servers: HashMap<u64, ServerEntry>,
    pub calls: HashMap<u64, Call>,
    /// Whether the queue is gone, though servers may still have calls for it.
    pub closed: bool,
}

impl Handles {
    /// A handle that was never used before, so that a stale one never names something else.
    pub const fn next(&mut self) -> u64 {
        // Never wraps: that takes centuries at a billion a second.
        self.last = self.last.wrapping_add(1);
        self.last
    }
}

#[derive(Default)]
pub struct Shared {
    pub events: Arc<EventQueue>,
    pub handles: Mutex<Handles>,
}

/// How to connect a channel.
pub struct ConnectOptions {
    pub connect: Connect,
    pub trust: Trust,
    pub max_message_size: Option<usize>,
    /// What the first connection resumes.
    pub session: Option<Session>,
    pub user_data: u64,
}

pub struct Queue {
    pub threads: Arc<Threads>,
    pub shared: Arc<Shared>,
}

impl Queue {
    pub fn new(threads: Arc<Threads>) -> Self {
        Self {
            threads,
            shared: Arc::default(),
        }
    }

    pub fn set_wake(&self, wake: Option<WakeFunction>) {
        self.shared.events.set_wake(wake);
    }

    /// Takes up to `max` events, waiting up to `timeout` for the first. Fewer mean that there are no
    /// more.
    pub fn poll(&self, max: usize, timeout: Duration) -> Vec<Event> {
        let started = Instant::now();
        let mut events = Vec::new();
        loop {
            let room = max.saturating_sub(events.len());
            let left = if events.is_empty() {
                timeout.saturating_sub(started.elapsed())
            } else {
                Duration::ZERO
            };
            let items = self.shared.events.take(room, left);
            let emptied = items.len() < room;
            // Some come to nothing, such as room in a call that ended since.
            events.extend(items.into_iter().filter_map(|item| self.event(item)));
            if events.len() >= max || (emptied && (!events.is_empty() || left.is_zero())) {
                return events;
            }
        }
    }

    /// The event that `item` is by now, if any.
    fn event(&self, item: Item) -> Option<Event> {
        match item {
            Item::Changed {
                kind,
                handle,
                user_data,
            } => {
                // Nothing comes after its end.
                let mut handles = lock(&self.shared.handles);
                let channel = handles.channels.get_mut(&handle);
                let is_channel = channel.is_some();
                if let (Some(channel), TrevrpcEventKind::ChannelSession) = (channel, kind) {
                    channel.awaits_session = false;
                }
                let open = is_channel || handles.servers.contains_key(&handle);
                open.then(|| Event::new(kind, handle, user_data))
            }
            Item::Ended {
                kind,
                handle,
                user_data,
                status,
            } => {
                {
                    let mut handles = lock(&self.shared.handles);
                    handles.channels.remove(&handle);
                    handles.servers.remove(&handle);
                }
                Some(Event::ended(kind, handle, user_data, status))
            }
            Item::Unary {
                call,
                user_data,
                result,
            } => {
                lock(&self.shared.handles).calls.remove(&call);
                let kind = TrevrpcEventKind::CallEnded;
                Some(match result {
                    Ok(response) => {
                        let (body, headers, trailers) = response.into_parts();
                        let status = Status::ok().with_metadata(trailers);
                        Event {
                            body,
                            headers,
                            ..Event::ended(kind, call, user_data, status)
                        }
                    }
                    Err(status) => Event::ended(kind, call, user_data, status),
                })
            }
            Item::Call(waiter) => match self.call(waiter.call) {
                Ok(Call::Streaming(call)) => self.call_event(&call, waiter),
                Ok(Call::Incoming(call)) => call.reports().event(waiter),
                Ok(Call::Http(request)) => request.reports().event(waiter),
                // It ended, and its last event was taken.
                _ => None,
            },
            Item::Report {
                server,
                user_data,
                report,
            } => self.report_event(server, user_data, report),
            Item::Authorize(call) => {
                let (question, path, headers) = self.shared.announce_question(call)?;
                let kind = TrevrpcEventKind::CallAuthorize;
                Some(Event {
                    path,
                    headers,
                    ..Event::new(kind, call, question.asked().user_data)
                })
            }
            Item::Incoming(call) => Some(match self.shared.announce(call)? {
                Announced::Call(answering, body) => {
                    let user_data = answering.reports().user_data;
                    Event {
                        body,
                        headers: answering.context().metadata().clone(),
                        ..Event::new(TrevrpcEventKind::CallReceived, call, user_data)
                    }
                }
                Announced::Http(user_data, head) => Event {
                    http: Some(head),
                    ..Event::new(TrevrpcEventKind::HttpRequest, call, user_data)
                },
            }),
            Item::Cancelled { call, status } => {
                // The application may have answered it since.
                let ended = lock(&self.shared.handles).calls.remove(&call);
                let user_data = match ended? {
                    Call::Incoming(answering) => answering.reports().user_data,
                    Call::Http(request) => request.reports().user_data,
                    Call::Asking(question) => question.asked().user_data,
                    Call::Unary(_) | Call::Streaming(_) => return None,
                };
                let kind = TrevrpcEventKind::CallEnded;
                Some(Event::ended(kind, call, user_data, status))
            }
        }
    }

    /// What a server reports of a call, unless the server is gone.
    fn report_event(&self, server: u64, user_data: u64, report: Box<Report>) -> Option<Event> {
        let unreported = report.taken();
        // Nothing comes after the server's end.
        if !lock(&self.shared.handles).servers.contains_key(&server) {
            return None;
        }
        let (kind, status) = match &report.end {
            Some(end) => (
                TrevrpcEventKind::CallFinished,
                Some(Status::new(end.code, end.message.as_str())),
            ),
            None => (TrevrpcEventKind::CallStarted, None),
        };
        Some(Event {
            status,
            report: Some((report, unreported)),
            ..Event::new(kind, server, user_data)
        })
    }

    fn call_event(&self, call: &Streaming, waiter: Waiter) -> Option<Event> {
        let id = waiter.call;
        let event = |kind| Event::new(kind, id, call.user_data);
        match waiter.event {
            Wait::Headers => {
                let headers = call
                    .stream
                    .headers()
                    .filter(|headers| !headers.is_empty())?;
                Some(Event {
                    headers,
                    ..event(TrevrpcEventKind::Headers)
                })
            }
            Wait::Send => {
                call.refused.store(false, Ordering::SeqCst);
                Some(event(TrevrpcEventKind::SendReady))
            }
            _ => {
                if call.cancelled.load(Ordering::SeqCst) {
                    // They are nobody's any more, and the end comes after them.
                    let _ = call.stream.take();
                }
                match call.stream.ready() {
                    Ready::Messages => {
                        let readable = call.hand_over(&self.shared.events, id);
                        readable.then(|| event(TrevrpcEventKind::Readable))
                    }
                    Ready::End(status) => {
                        lock(&self.shared.handles).calls.remove(&id);
                        let kind = TrevrpcEventKind::CallEnded;
                        Some(Event::ended(kind, id, call.user_data, status))
                    }
                    Ready::Nothing => {
                        // The application took them before it was told.
                        call.wait(&self.shared.events, waiter);
                        None
                    }
                }
            }
        }
    }

    pub fn connect(&self, mut options: ConnectOptions) -> u64 {
        // Held until the channel is in the table, which its task looks in.
        let mut handles = lock(&self.shared.handles);
        let id = handles.next();
        let max_message_size = options.max_message_size;
        let user_data = options.user_data;
        let later = Later(Arc::clone(&self.shared.events));
        let sessions = Sessions::new(later, options.session.take());
        let end = End::new(&self.shared, TrevrpcEventKind::ChannelClosed, id, user_data);
        let task = run_channel(options, Arc::clone(&sessions), end);
        let task = self.threads.handle.spawn(task).abort_handle();
        handles.channels.insert(
            id,
            ChannelEntry {
                channel: None,
                closed: Closed::default(),
                sessions,
                awaits_session: false,
                user_data,
                max_message_size,
                task,
            },
        );
        id
    }

    pub fn close_channel(&self, channel: u64) -> TrevrpcResult {
        let Some(entry) = lock(&self.shared.handles).channels.remove(&channel) else {
            return TrevrpcResult::Ended;
        };
        self.close(entry);
        TrevrpcResult::Ok
    }

    fn close(&self, entry: ChannelEntry) {
        // Before any call can end because of it.
        entry.closed.close();
        entry.sessions.close();
        if let Some(channel) = entry.channel {
            self.threads.close(&channel);
        }
        // Its End reports it.
        entry.task.abort();
    }

    fn channel(&self, channel: u64) -> Result<Channel, TrevrpcResult> {
        let handles = lock(&self.shared.handles);
        let entry = handles.channels.get(&channel).ok_or(TrevrpcResult::Ended)?;
        entry.channel.clone().ok_or(TrevrpcResult::NotConnected)
    }

    pub fn set_metadata(&self, channel: u64, metadata: Metadata) -> TrevrpcResult {
        match self.channel(channel) {
            Ok(channel) => match channel.set_connection_metadata(metadata) {
                Ok(()) => TrevrpcResult::Ok,
                Err(_) => TrevrpcResult::InvalidArgument,
            },
            Err(result) => result,
        }
    }

    /// Replaces the local addresses that a channel's QUIC connections keep backup paths from.
    pub fn set_backup_addresses(&self, channel: u64, addresses: Vec<IpAddr>) -> TrevrpcResult {
        match self.channel(channel) {
            Ok(channel) => match channel.set_backup_addrs(addresses) {
                Ok(()) => TrevrpcResult::Ok,
                Err(_) => TrevrpcResult::InvalidArgument,
            },
            Err(result) => result,
        }
    }

    /// The stats of a channel's connection, which are empty while it has none.
    pub fn stats(&self, channel: u64) -> Result<ConnectionStats, TrevrpcResult> {
        self.channel(channel)
            .map(|channel| channel.connection_stats())
    }

    /// What a channel's QUIC connections carried.
    pub fn wire(&self, channel: u64) -> Result<Wire, TrevrpcResult> {
        self.channel(channel).map(|channel| Wire::of(&channel))
    }

    /// The TLS session that the channel's next QUIC connection resumes. Without one, an event says
    /// when there is.
    pub fn session(&self, channel: u64) -> Result<Session, TrevrpcResult> {
        let mut handles = lock(&self.shared.handles);
        let entry = handles
            .channels
            .get_mut(&channel)
            .ok_or(TrevrpcResult::Ended)?;
        loop {
            if let Some(session) = entry.sessions.newest() {
                return Ok(session);
            }
            if entry.awaits_session {
                return Err(TrevrpcResult::WouldBlock);
            }
            // Refused if one came since, and not because there will be none: a channel that closes is
            // no longer in the table.
            let event = Item::Changed {
                kind: TrevrpcEventKind::ChannelSession,
                handle: channel,
                user_data: entry.user_data,
            };
            entry.awaits_session = entry.sessions.wait(event).is_none();
        }
    }

    /// Starts a call. `request` is the message of a unary or server-streaming one.
    pub fn start(
        &self,
        channel: u64,
        method: Arc<Method>,
        request: RawMessage,
        mut options: CallOptions,
        user_data: u64,
    ) -> Result<u64, TrevrpcResult> {
        // Held until the call is in the table, which its events are looked up in.
        let mut handles = lock(&self.shared.handles);
        let entry = handles.channels.get(&channel).ok_or(TrevrpcResult::Ended)?;
        let channel = entry.channel.clone().ok_or(TrevrpcResult::NotConnected)?;
        if let Some(size) = entry.max_message_size {
            options = options.with_max_response_body_size(size);
        }
        let closed = entry.closed.clone();
        let id = handles.next();
        let call = if method.kind() == RpcKind::Unary {
            let end = UnaryEnd {
                events: Arc::clone(&self.shared.events),
                call: id,
                user_data,
                result: None,
            };
            let task = run_unary(channel, closed, method, request, options, end);
            Call::Unary(self.threads.handle.spawn(task).abort_handle())
        } else {
            let kind = method.kind();
            let started = Instant::now();
            let stream = Stream::start(
                Arc::clone(&self.shared.events),
                &self.threads.handle,
                closed,
                kind,
                move |call| async move {
                    let options = connected(&channel, options).await?;
                    method.stream(&channel, request, options, call).await
                },
            );
            let call = Streaming {
                stream,
                user_data,
                started,
                waiting: AtomicBool::new(false),
                refused: AtomicBool::new(false),
                finished: AtomicBool::new(kind == RpcKind::ServerStreaming),
                cancelled: AtomicBool::new(false),
            };
            let event = Wait::Headers;
            call.wait(&self.shared.events, Waiter { call: id, event });
            call.resume(&self.shared.events, id);
            Call::Streaming(Arc::new(call))
        };
        handles.calls.insert(id, call);
        Ok(id)
    }

    pub fn call(&self, call: u64) -> Result<Call, TrevrpcResult> {
        let handles = lock(&self.shared.handles);
        handles
            .calls
            .get(&call)
            .cloned()
            .ok_or(TrevrpcResult::Ended)
    }

    /// The messages of a streaming call that arrived, and what their times count from.
    pub fn receive(&self, id: u64) -> Result<(VecDeque<Message>, Instant), TrevrpcResult> {
        let call = match self.call(id)? {
            Call::Streaming(call) => call,
            // Its messages have no times.
            Call::Incoming(call) => {
                return call
                    .reports()
                    .receive()
                    .map(|taken| (taken, Instant::now()));
            }
            Call::Http(request) => {
                return request
                    .reports()
                    .receive()
                    .map(|taken| (taken, Instant::now()));
            }
            Call::Unary(_) | Call::Asking(_) => return Err(TrevrpcResult::InvalidArgument),
        };
        let messages = match call.stream.take() {
            Taken::Messages(messages) => messages,
            // The end comes as an event.
            Taken::Nothing | Taken::End(_) => VecDeque::new(),
        };
        call.resume(&self.shared.events, id);
        Ok((messages, call.started))
    }

    pub fn send(&self, id: u64, body: &[u8], options: MessageOptions) -> TrevrpcResult {
        let call = match self.call(id) {
            Ok(Call::Streaming(call)) => call,
            Ok(Call::Incoming(call)) => return call.respond(body, options),
            Ok(Call::Http(request)) => return request.send(body),
            Ok(Call::Unary(_)) => return TrevrpcResult::Finished,
            Ok(Call::Asking(_)) => return TrevrpcResult::InvalidArgument,
            Err(result) => return result,
        };
        // The stream would refuse it as long as an earlier message waits for room.
        if call.finished.load(Ordering::SeqCst) {
            return call.sending_ended();
        }
        match call.stream.send(body, options) {
            // How one that was taken fails is how the call ends.
            Sent::Queued | Sent::Taken => TrevrpcResult::Ok,
            Sent::Refused => {
                if !call.refused.swap(true, Ordering::SeqCst) {
                    let event = Wait::Send;
                    call.wait(&self.shared.events, Waiter { call: id, event });
                }
                TrevrpcResult::WouldBlock
            }
            Sent::Failed(_) => call.sending_ended(),
        }
    }

    pub fn finish(&self, call: u64) -> TrevrpcResult {
        match self.call(call) {
            Ok(Call::Unary(_)) => TrevrpcResult::Finished,
            Ok(Call::Incoming(_) | Call::Http(_) | Call::Asking(_)) => {
                TrevrpcResult::InvalidArgument
            }
            Ok(Call::Streaming(call)) => {
                if call.stream.status().is_some() || call.finished.swap(true, Ordering::SeqCst) {
                    return call.sending_ended();
                }
                call.stream.finish();
                TrevrpcResult::Ok
            }
            Err(result) => result,
        }
    }

    pub fn supersede(&self, call: u64, filters: &[SupersedeFilter]) -> TrevrpcResult {
        self.with_open(
            call,
            |stream| stream.supersede(filters),
            |context| context.supersede_responses_matching(filters),
        )
    }

    pub fn set_priority(&self, call: u64, priority: Priority) -> TrevrpcResult {
        self.with_open(
            call,
            |stream| stream.set_priority(priority),
            |context| context.set_priority(priority),
        )
    }

    /// Runs `body` with a streaming call that has not ended, or `answered` with one to a server. A
    /// unary one has nothing to change.
    fn with_open(
        &self,
        call: u64,
        body: impl FnOnce(&Stream<Arc<EventQueue>>),
        answered: impl FnOnce(&RequestContext),
    ) -> TrevrpcResult {
        match self.call(call) {
            Ok(Call::Unary(_)) => TrevrpcResult::Ok,
            Ok(Call::Http(_) | Call::Asking(_)) => TrevrpcResult::InvalidArgument,
            Ok(Call::Incoming(call)) => {
                if call.is_closed() {
                    return TrevrpcResult::Ended;
                }
                answered(call.context());
                TrevrpcResult::Ok
            }
            Ok(Call::Streaming(call)) => {
                if call.stream.status().is_some() {
                    return TrevrpcResult::Ended;
                }
                body(&call.stream);
                TrevrpcResult::Ok
            }
            Err(result) => result,
        }
    }

    pub fn cancel(&self, id: u64) -> TrevrpcResult {
        match self.call(id) {
            // Its UnaryEnd reports the end.
            Ok(Call::Unary(task)) => task.abort(),
            Ok(Call::Incoming(_) | Call::Http(_) | Call::Asking(_)) => {
                return TrevrpcResult::InvalidArgument;
            }
            Ok(Call::Streaming(call)) => {
                call.cancelled.store(true, Ordering::SeqCst);
                if !call.stream.cancel(CANCELLED) {
                    // It ended before, which leaves what was not taken.
                    let _ = call.stream.take();
                }
                // The application may have the event that says there is something to receive, which
                // it need not do any more.
                call.resume(&self.shared.events, id);
            }
            Err(result) => return result,
        }
        TrevrpcResult::Ok
    }
}

impl Drop for Queue {
    fn drop(&mut self) {
        // Nobody can poll any more.
        self.shared.events.set_wake(None);
        let (channels, servers, calls) = {
            let mut handles = lock(&self.shared.handles);
            handles.closed = true;
            (
                std::mem::take(&mut handles.channels),
                std::mem::take(&mut handles.servers),
                std::mem::take(&mut handles.calls),
            )
        };
        for server in servers.into_values() {
            self.threads.close_server(server.close());
        }
        for call in calls.into_values() {
            match call {
                Call::Unary(task) => task.abort(),
                Call::Streaming(call) => {
                    call.stream.cancel(CANCELLED);
                }
                Call::Incoming(call) => call.abandon(),
                Call::Http(request) => request.abandon(),
                // One that was accepted finds no queue to go on in.
                Call::Asking(question) => question.answer(Err(gone())),
            }
        }
        for entry in channels.into_values() {
            self.close(entry);
        }
    }
}

impl Streaming {
    /// Why the call takes no more requests.
    fn sending_ended(&self) -> TrevrpcResult {
        if self.stream.status().is_none() && self.finished.load(Ordering::SeqCst) {
            TrevrpcResult::Finished
        } else {
            TrevrpcResult::Ended
        }
    }
}

/// Reports the end of a channel or a server once it is dropped, however its task ended.
pub struct End {
    pub shared: Arc<Shared>,
    /// The event of the end.
    kind: TrevrpcEventKind,
    pub id: u64,
    user_data: u64,
    /// Why it ended, unless it was closed.
    pub status: Option<Status>,
}

impl End {
    pub fn new(shared: &Arc<Shared>, kind: TrevrpcEventKind, id: u64, user_data: u64) -> Self {
        Self {
            shared: Arc::clone(shared),
            kind,
            id,
            user_data,
            status: None,
        }
    }

    /// Reports something that happened before the end.
    pub fn push(&self, kind: TrevrpcEventKind) {
        self.shared.events.push(Item::Changed {
            kind,
            handle: self.id,
            user_data: self.user_data,
        });
    }
}

impl Drop for End {
    fn drop(&mut self) {
        // It takes no lock of the queue, which may be held where a runtime that is gone drops the
        // task it was just given.
        let status = self.status.take().unwrap_or_else(|| {
            if std::thread::panicking() {
                Status::internal("TrevRPC panicked")
            } else {
                Status::ok()
            }
        });
        self.shared.events.push(Item::Ended {
            kind: self.kind,
            handle: self.id,
            user_data: self.user_data,
            status,
        });
    }
}

/// What there is to say of a channel that had the connection `before` and has `now`, each by its
/// generation.
const fn changes(before: Option<u64>, now: Option<u64>) -> &'static [TrevrpcEventKind] {
    match (before, now) {
        // One that got calls early gives way to another that a server answered, or it was lost and
        // replaced before this looked.
        (Some(before), Some(now)) if before != now => &[
            TrevrpcEventKind::ChannelDisconnected,
            TrevrpcEventKind::ChannelConnected,
        ],
        (Some(_), None) => &[TrevrpcEventKind::ChannelDisconnected],
        (None, Some(_)) => &[TrevrpcEventKind::ChannelConnected],
        (Some(_), Some(_)) | (None, None) => &[],
    }
}

/// Connects a channel, and then says when it loses its connection and has one again, until it is
/// closed.
async fn run_channel(options: ConnectOptions, sessions: Arc<Sessions<Later>>, mut end: End) {
    let ConnectOptions { connect, trust, .. } = options;
    let connected = async {
        let tls = trust.config()?;
        connect.connect(tls, &sessions).await
    };
    let channel = match connected.await {
        Ok(channel) => channel,
        Err(error) => {
            end.status = Some(error.into_status());
            return;
        }
    };
    let mut states = channel.subscribe_state();
    {
        let mut handles = lock(&end.shared.handles);
        let Some(entry) = handles.channels.get_mut(&end.id) else {
            // Closed while the connection attempt finished.
            channel.close();
            drop(handles);
            return;
        };
        entry.channel = Some(channel);
    }
    end.push(TrevrpcEventKind::ChannelConnected);
    // The first is generation 1, which may be over by now.
    let mut connection = Some(1);
    loop {
        let state = *states.borrow_and_update();
        // The application closed it, which aborts this task.
        if state.phase() == ChannelPhase::Closed {
            break;
        }
        let now = state.is_ready().then(|| state.generation());
        for &kind in changes(connection, now) {
            end.push(kind);
        }
        connection = now;
        if states.changed().await.is_err() {
            break;
        }
    }
}

/// Reports the end of a unary call once it is dropped, however its task ended.
struct UnaryEnd {
    events: Arc<EventQueue>,
    call: u64,
    user_data: u64,
    /// How the call ended, or `None` when it was cancelled.
    result: Option<Result<ResponseEnvelope<Bytes>, Status>>,
}

impl Drop for UnaryEnd {
    fn drop(&mut self) {
        let result = self.result.take().unwrap_or_else(|| {
            Err(if std::thread::panicking() {
                Status::internal("the client panicked")
            } else {
                Status::cancelled(CANCELLED)
            })
        });
        self.events.push(Item::Unary {
            call: self.call,
            user_data: self.user_data,
            result,
        });
    }
}

async fn run_unary(
    channel: Channel,
    closed: Closed,
    method: Arc<Method>,
    request: RawMessage,
    options: CallOptions,
    mut end: UnaryEnd,
) {
    let result = async {
        let options = connected(&channel, options).await?;
        method.unary(&channel, request, options).await
    };
    let result = result.await.map_err(|error| closed.status(error));
    end.result = Some(result);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_that_replaces_another_is_said() {
        use TrevrpcEventKind::{ChannelConnected, ChannelDisconnected};
        assert_eq!(changes(Some(1), Some(1)), []);
        assert_eq!(changes(Some(1), None), [ChannelDisconnected]);
        assert_eq!(changes(None, None), []);
        assert_eq!(changes(None, Some(2)), [ChannelConnected]);
        assert_eq!(
            changes(Some(1), Some(2)),
            [ChannelDisconnected, ChannelConnected]
        );
    }

    /// A call that says by itself what happens next, of a stream that never does anything.
    fn call(runtime: &tokio::runtime::Runtime, events: &Arc<EventQueue>) -> Streaming {
        let kind = RpcKind::ServerStreaming;
        let stream = Stream::start(
            Arc::clone(events),
            runtime.handle(),
            Closed::default(),
            kind,
            |_reading| std::future::pending(),
        );
        Streaming {
            stream,
            user_data: 0,
            started: Instant::now(),
            waiting: AtomicBool::new(true),
            refused: AtomicBool::new(false),
            finished: AtomicBool::new(true),
            cancelled: AtomicBool::new(false),
        }
    }

    /// Another thread cancels the call after the poll found that it has responses, and before the poll
    /// hands them over.
    #[test]
    fn a_call_cancelled_as_it_is_handed_over_still_ends() {
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let events = Arc::<EventQueue>::default();
        let call = call(&runtime, &events);
        call.cancelled.store(true, Ordering::SeqCst);
        call.stream.cancel(CANCELLED);
        call.resume(&events, 7);
        assert!(
            events.take(1, Duration::ZERO).is_empty(),
            "the call waits already"
        );

        assert!(
            !call.hand_over(&events, 7),
            "nobody takes the responses of a cancelled call"
        );
        let said = events.take(2, Duration::ZERO);
        assert!(
            matches!(said.iter().collect::<Vec<_>>()[..], [Item::Call(waiter)] if waiter.call == 7),
            "the call should say that it ended"
        );
        assert!(matches!(call.stream.ready(), Ready::End(_)));
    }

    #[test]
    fn a_call_hands_over_its_responses_once() {
        let runtime = tokio::runtime::Runtime::new().expect("a runtime");
        let events = Arc::<EventQueue>::default();
        let call = call(&runtime, &events);
        assert!(call.hand_over(&events, 7));
        assert!(!call.waiting.load(Ordering::SeqCst));
        assert!(events.take(1, Duration::ZERO).is_empty());
    }
}
