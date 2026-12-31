//! Channels, and calls on them, which Erlang processes own.
//!
//! A call sends its process `{trevrpc, Id, ...}` messages: `opened` once it can take requests, the
//! response headers if there are any, response messages in batches with how the call ended in the
//! last one, and `room` once a send that had to wait may be followed by the next one. Dropping a
//! call's resource cancels it, as when its process is gone.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use quinn::rustls;
use rustler::{Atom, Encoder, Env, Error, LocalPid, Monitor, NifResult, ResourceArc, Term};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::AbortHandle;
use trevrpc::client::{
    CallOptions, Channel, ChannelConfig, ChannelPhase, RequestSender, ResponseStream,
    TransportPolicy, bidirectional_streaming, client_streaming, server_streaming, unary,
};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{
    MessageOptions, MessageTiming, Metadata, Priority, ResponseEnvelope, Status, SupersedeFilter,
};
use trevrpc_binding::{Attention, Wire};

use crate::server::{compress, compress_stream, delivery, modes};
use crate::term::{
    atoms, binaries, binary, compression, congestion_control, decode_metadata, decode_priority,
    encode_metadata, encode_stats, encode_status, encode_transport, intern, iodata, is, lock,
    message_options, option, optional, send, supersede_filters, text, timeout,
};
use crate::tls::Sessions;
use crate::{BATCHES, clock, gather, next_id, runtime};

/// The most messages, and bytes, of a call that wait to be sent before its next send waits.
const QUEUE_MESSAGES: usize = 64;
pub const QUEUE_BYTES: usize = 256 * 1024;

type Future<T> = Pin<Box<dyn std::future::Future<Output = T> + Send>>;

/// A unary call that its process started itself: the call runs on the process's thread until it
/// first waits, which is once its request is written, and on the runtime from then on, which its
/// waker moves it to. That saves handing every call to another thread twice.
struct Unary(Arc<Call>);

/// A unary call that waits on no thread.
#[derive(Default)]
struct Parked {
    response: Option<Future<UnaryResponse>>,
    /// Whether the call was woken, which can be before it is parked.
    woken: bool,
}

type UnaryResponse = Result<ResponseEnvelope<Bytes>, trevrpc::Error>;

impl Unary {
    fn start(call: Arc<Call>, mut response: Future<UnaryResponse>) {
        let unary = Arc::new(Self(call));
        let waker = Waker::from(Arc::clone(&unary));
        // A call may start timers.
        let entered = runtime().enter();
        let polled = response.as_mut().poll(&mut Context::from_waker(&waker));
        drop(entered);
        match polled {
            // Only the runtime's threads can send messages.
            Poll::Ready(response) => unary.resume(Box::pin(std::future::ready(response))),
            Poll::Pending => {
                let mut parked = lock(&unary.0.parked);
                if parked.woken {
                    drop(parked);
                    unary.resume(response);
                } else {
                    parked.response = Some(response);
                }
            }
        }
    }

    fn resume(&self, response: Future<UnaryResponse>) {
        let call = Arc::clone(&self.0);
        self.0.spawn(async move {
            call.receiver.respond(response.await);
        });
    }
}

impl Wake for Unary {
    fn wake(self: Arc<Self>) {
        let mut parked = lock(&self.0.parked);
        parked.woken = true;
        let response = parked.response.take();
        drop(parked);
        if let Some(response) = response {
            self.resume(response);
        }
    }
}

pub struct ConnectedChannel(Channel);

#[rustler::resource_impl]
impl rustler::Resource for ConnectedChannel {
    /// The channel's process is gone, though its callers may still hold the channel.
    fn down<'a>(&'a self, _env: Env<'a>, _owner: LocalPid, _monitor: Monitor) {
        self.0.close();
    }
}

impl Drop for ConnectedChannel {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct Connect {
    url: String,
    server_name: Option<String>,
    /// The TCP listener's host and port, when they aren't the URL's.
    tcp_host: Option<(String, u16)>,
    tls: rustls::ClientConfig,
    tcp: bool,
    config: ChannelConfig,
}

fn channel_config(options: Term<'_>) -> NifResult<ChannelConfig> {
    let mut config = ChannelConfig::new()
        .with_compression(compression(options)?)
        .with_early_data(option(options, atoms::early_data())?.unwrap_or(false));
    if let Some(size) = option(options, atoms::max_frame_size())? {
        config = config.with_max_frame_size(size);
    }
    if let Some(bytes) = option(options, atoms::stream_compression_memory())? {
        config = config.with_stream_compression_memory(bytes);
    }
    if let Some(enabled) = option(options, atoms::field_compression())? {
        config = config.with_field_compression(enabled);
    }
    if let Some(control) = congestion_control(options)? {
        config = config.with_congestion_control(control);
    }
    if let Some(connections) = option(options, atoms::min_quic_connections())? {
        config = config.with_min_quic_connections(connections);
    }
    if let Some(connections) = option(options, atoms::max_quic_connections())? {
        config = config.with_max_quic_connections(connections);
    }
    if let Some(metadata) = option(options, atoms::connection_metadata())? {
        config = config.with_connection_metadata(decode_metadata(metadata)?);
    }
    if let Some(Some(timeout)) = timeout(options, atoms::connect_timeout())? {
        config = config.with_connect_timeout(timeout);
    }
    if let Some(Some(delay)) = timeout(options, atoms::fallback_delay())? {
        config = config.with_fallback_delay(delay);
    }
    if let Some(Some(interval)) = timeout(options, atoms::reprobe_interval())? {
        config = config.with_reprobe_interval(interval);
    }
    if let Some(Some(timeout)) = timeout(options, atoms::idle_timeout())? {
        config = config.with_idle_timeout(timeout);
    }
    if let Some(timeout) = timeout(options, atoms::tcp_user_timeout())? {
        config = config.with_tcp_user_timeout(timeout);
    }
    if let Some(rate) = option(options, atoms::quic_connection_call_rate())? {
        config = config.with_quic_connection_call_rate(rate);
    }
    if let Some(rate) = option(options, atoms::quic_connection_byte_rate())? {
        config = config.with_quic_connection_byte_rate(rate);
    }
    if let Some(Some(wait)) = timeout(options, atoms::quic_crowded_dial_wait())? {
        config = config.with_quic_crowded_dial_wait(wait);
    }
    if let Some(Some(timeout)) = timeout(options, atoms::quic_connection_idle_timeout())? {
        config = config.with_quic_connection_idle_timeout(timeout);
    }
    Ok(match option::<Atom>(options, atoms::transport())? {
        Some(transport) if transport == atoms::quic() => {
            config.with_transport_policy(TransportPolicy::QuicOnly)
        }
        Some(transport) if transport == atoms::tcp() => {
            config.with_transport_policy(TransportPolicy::TcpOnly)
        }
        _ => config,
    })
}

impl Connect {
    async fn connect(self) -> trevrpc::Result<Channel> {
        let mut config = self.config;
        if let Some((host, port)) = self.tcp_host {
            config = config.with_tcp_host(host, port);
        }
        let mut builder = Channel::builder(&self.url)?
            .config(config)
            .tls(self.tls)
            .tcp_fallback(self.tcp);
        if let Some(name) = self.server_name {
            builder = builder.server_name(name);
        }
        Box::pin(builder.connect()).await
    }
}

/// Connects a channel for the calling process, which gets `{trevrpc_nif, connected, Channel}` or
/// `{trevrpc_nif, failed, Status}`, and then `{trevrpc_nif, state, State, Generation}` whenever the
/// channel's state changes.
#[rustler::nif]
fn channel_connect(env: Env<'_>, options: Term<'_>) -> NifResult<Atom> {
    let owner = env.pid();
    let sessions: ResourceArc<Sessions> =
        option(options, atoms::sessions())?.ok_or(Error::BadArg)?;
    let string = |name| option::<Term<'_>>(options, name)?.map(text).transpose();
    let connect = Connect {
        url: string(atoms::url())?.ok_or(Error::BadArg)?,
        server_name: string(atoms::server_name())?,
        tcp_host: option::<(Term<'_>, u16)>(options, atoms::tcp_host())?
            .map(|(host, port)| Ok::<_, Error>((text(host)?, port)))
            .transpose()?,
        tcp: option::<Atom>(options, atoms::transport())?
            .is_none_or(|transport| transport != atoms::quic()),
        tls: sessions.tls.clone(),
        config: channel_config(options)?,
    };
    runtime().spawn(async move {
        let channel = match connect.connect().await {
            Ok(channel) => channel,
            Err(error) => {
                let status = error.into_status();
                send(owner, |env| {
                    (
                        atoms::trevrpc_nif(),
                        atoms::failed(),
                        encode_status(env, &status),
                    )
                        .encode(env)
                });
                return;
            }
        };
        let mut states = channel.subscribe_state();
        let channel = ResourceArc::new(ConnectedChannel(channel));
        if channel.monitor(None, &owner).is_none() {
            // The process is gone already.
            return;
        }
        send(owner, |env| {
            (atoms::trevrpc_nif(), atoms::connected(), channel).encode(env)
        });
        loop {
            let state = *states.borrow_and_update();
            let phase = match state.phase() {
                ChannelPhase::Ready => atoms::ready(),
                ChannelPhase::Reconnecting => atoms::connecting(),
                ChannelPhase::Closed => atoms::closed(),
            };
            send(owner, |env| {
                (
                    atoms::trevrpc_nif(),
                    atoms::state(),
                    phase,
                    state.generation(),
                )
                    .encode(env)
            });
            if matches!(state.phase(), ChannelPhase::Closed) || states.changed().await.is_err() {
                return;
            }
        }
    });
    Ok(atoms::ok())
}

#[rustler::nif]
fn channel_close(channel: ResourceArc<ConnectedChannel>) -> Atom {
    channel.0.close();
    atoms::ok()
}

#[rustler::nif]
fn channel_transport(channel: ResourceArc<ConnectedChannel>) -> Atom {
    encode_transport(channel.0.transport())
}

/// The stats of the channel's connection now.
#[rustler::nif]
fn channel_stats(env: Env<'_>, channel: ResourceArc<ConnectedChannel>) -> Term<'_> {
    encode_stats(env, &channel.0.connection_stats())
}

/// How many datagrams the channel's QUIC connections received.
#[rustler::nif]
fn channel_datagrams(channel: ResourceArc<ConnectedChannel>) -> u64 {
    Wire::of(&channel.0).datagrams
}

#[rustler::nif]
fn channel_set_metadata<'a>(
    env: Env<'a>,
    channel: ResourceArc<ConnectedChannel>,
    metadata: Term<'a>,
) -> NifResult<Term<'a>> {
    let metadata = decode_metadata(metadata)?;
    Ok(match channel.0.set_connection_metadata(metadata) {
        Ok(()) => atoms::ok().encode(env),
        Err(error) => env.error_tuple(encode_status(env, &error.into_status())),
    })
}

/// How a call is made: `{Timeout | undefined, Metadata, {RequestType, ResponseType} | undefined,
/// Modes, Priority | undefined, {MaxMessages, MaxBody, IdleTimeout} | undefined}`.
struct Options {
    call: CallOptions,
    types: Option<(&'static str, &'static str)>,
    modes: u32,
}

type EncodedOptions<'a> = (Term<'a>, Term<'a>, Term<'a>, u32, Term<'a>, Term<'a>);

fn call_options(term: Term<'_>) -> NifResult<Options> {
    let (timeout, metadata, types, modes, priority, limits): EncodedOptions<'_> = term.decode()?;
    let mut options = CallOptions::new().with_delivery(delivery(modes));
    if let Some(timeout) = optional(timeout)? {
        options = options.with_timeout(Duration::from_millis(timeout));
    }
    if metadata.map_size()? > 0 {
        options = options.with_metadata_map(decode_metadata(metadata)?);
    }
    if let Some(priority) = optional(priority)? {
        options = options.with_priority(decode_priority(priority));
    }
    if modes & modes::PRIORITY_UPDATES != 0 {
        options = options.with_priority_updates();
    }
    if modes & modes::MESSAGE_TIMING != 0 {
        options = options.with_message_timing();
    }
    if let Some((messages, body, idle)) = optional::<(Term<'_>, Term<'_>, Term<'_>)>(limits)? {
        options = options
            .with_max_response_messages(optional(messages)?)
            .with_max_response_stream_body_size(optional(body)?)
            .with_stream_idle_timeout(optional(idle)?.map(Duration::from_millis));
    }
    let types = optional::<(Term<'_>, Term<'_>)>(types)?
        .map(|(request, response)| Ok::<_, Error>((intern(request)?, intern(response)?)))
        .transpose()?;
    Ok(Options {
        call: options,
        types,
        modes,
    })
}

/// Makes `$call` as its options and generated Rust code would.
macro_rules! prepare {
    ($call:expr, $types:expr, $modes:expr) => {{
        let mut call = $call
            .compress(compress($modes))
            .compress_stream(compress_stream($modes));
        if let Some((request, response)) = $types {
            call = call.message_types(request, response);
        }
        if $modes & modes::EARLY_DATA != 0 {
            call = call.early_data();
        }
        call
    }};
}

/// The process of a call, until it cancels the call, after which it gets no more messages.
struct Receiver {
    id: u64,
    pid: LocalPid,
    live: Mutex<bool>,
}

impl Receiver {
    /// Sends the process a message unless it cancelled the call. The lock makes sure that a process
    /// that did, and then drops the call's messages it has, gets none later.
    fn send(&self, build: impl for<'a> FnOnce(Env<'a>) -> Term<'a>) {
        let live = lock(&self.live);
        if *live {
            send(self.pid, build);
        }
        drop(live);
    }

    /// Reports the response headers.
    fn headers(&self, headers: &Metadata) {
        self.send(|env| {
            let headers = encode_metadata(env, headers);
            (atoms::trevrpc(), self.id, atoms::headers(), headers).encode(env)
        });
    }

    /// Reports the end of a unary call.
    fn respond(&self, response: Result<ResponseEnvelope<Bytes>, trevrpc::Error>) {
        self.send(|env| match response {
            Ok(response) => {
                let (body, headers, trailers) = response.into_parts();
                (
                    atoms::trevrpc(),
                    self.id,
                    atoms::ok(),
                    binary(env, &body),
                    encode_metadata(env, &headers),
                    encode_metadata(env, &trailers),
                )
                    .encode(env)
            }
            Err(error) => self.failure(env, &error.into_status()),
        });
    }

    fn failure<'a>(&self, env: Env<'a>, status: &Status) -> Term<'a> {
        (
            atoms::trevrpc(),
            self.id,
            atoms::error(),
            encode_status(env, status),
        )
            .encode(env)
    }
}

pub struct ClientCall {
    call: Arc<Call>,
}

#[rustler::resource_impl]
impl rustler::Resource for ClientCall {
    /// The process that started the call is gone, though another may still hold the call.
    fn down<'a>(&'a self, _env: Env<'a>, _owner: LocalPid, _monitor: Monitor) {
        self.call.cancel();
    }
}

impl Drop for ClientCall {
    fn drop(&mut self) {
        self.call.cancel();
    }
}

struct Call {
    receiver: Receiver,
    /// The batches of responses the runtime may send.
    credit: Semaphore,
    /// For a streaming call with an idle timeout, whether the process waits for the response. Its
    /// parts are the headers, unless they are empty, and each message.
    attention: Option<Attention>,
    upload: Mutex<Upload>,
    /// A unary call before it was first woken.
    parked: Mutex<Parked>,
    tasks: Mutex<Vec<AbortHandle>>,
}

/// The request side of a streaming call.
#[derive(Default)]
struct Upload {
    sender: Sender,
    /// Messages that wait for the one before them, while a task sends them.
    queue: VecDeque<(Vec<u8>, MessageOptions)>,
    queued_bytes: usize,
    sending: bool,
    /// Whether the process waits for room.
    waiting: bool,
    finish: bool,
    failed: Option<Status>,
}

#[derive(Default)]
enum Sender {
    #[default]
    None,
    Requests(RequestSender<RawMessage, Raw>),
    /// A server-streaming call's priority changes, which its response stream makes.
    Priority(mpsc::UnboundedSender<Priority>),
}

impl Sender {
    fn send(&self, body: Vec<u8>, options: MessageOptions) -> Future<trevrpc::Result<()>> {
        match self {
            Self::Requests(sender) => Box::pin(sender.send_with(RawMessage::new(body), options)),
            Self::None | Self::Priority(_) => Box::pin(std::future::ready(Err(Status::cancelled(
                "request stream is closed",
            )
            .into()))),
        }
    }

    /// The status that says why a send failed: the server's, which can be OK, if it ended the call.
    fn failure(&self, error: trevrpc::Error) -> Status {
        match self {
            Self::Requests(sender) => sender.terminal_status(),
            Self::None | Self::Priority(_) => None,
        }
        .unwrap_or_else(|| error.into_status())
    }

    fn finish(self) {
        if let Self::Requests(sender) = self {
            // It never fails.
            let _ = sender.finish();
        }
    }
}

impl Upload {
    fn has_room(&self) -> bool {
        self.queue.len() < QUEUE_MESSAGES && self.queued_bytes < QUEUE_BYTES
    }
}

impl Call {
    fn new(pid: LocalPid, attention: Option<Attention>) -> Arc<Self> {
        Arc::new(Self {
            receiver: Receiver {
                id: next_id(),
                pid,
                live: Mutex::new(true),
            },
            credit: Semaphore::new(BATCHES),
            attention,
            upload: Mutex::default(),
            parked: Mutex::default(),
            tasks: Mutex::default(),
        })
    }

    fn spawn(&self, task: impl std::future::Future<Output = ()> + Send + 'static) {
        let task = runtime().spawn(task).abort_handle();
        let mut tasks = lock(&self.tasks);
        if *lock(&self.receiver.live) {
            tasks.push(task);
        } else {
            drop(tasks);
            // The call was cancelled. The runtime drops the task, not this thread: Quinn wakes calls
            // while it holds the lock of their connection, which dropping one takes too.
            task.abort();
        }
    }

    fn cancel(&self) {
        *lock(&self.receiver.live) = false;
        let tasks = std::mem::take(&mut *lock(&self.tasks));
        for task in tasks {
            task.abort();
        }
        // Dropped outside the locks, as dropping them can wake the call.
        let parked = lock(&self.parked).response.take();
        drop(parked);
        let sender = std::mem::take(&mut lock(&self.upload).sender);
        drop(sender);
    }

    /// Ends the requests, once the queued ones are sent.
    fn finish(&self) {
        let mut upload = lock(&self.upload);
        upload.finish = true;
        if !upload.sending {
            let sender = std::mem::take(&mut upload.sender);
            drop(upload);
            sender.finish();
        }
    }

    /// Sends `first`, which found no room, and the messages queued since.
    async fn send_queued(self: Arc<Self>, first: Future<trevrpc::Result<()>>) {
        let mut sending = first;
        loop {
            let result = sending.await;
            let mut upload = lock(&self.upload);
            if let Err(error) = result {
                upload.failed = Some(upload.sender.failure(error));
                upload.queue.clear();
                upload.queued_bytes = 0;
            }
            let next = upload.queue.pop_front();
            if let Some((body, _)) = &next {
                upload.queued_bytes = upload.queued_bytes.saturating_sub(body.len());
            }
            let room = upload.waiting
                && upload.queue.len() <= QUEUE_MESSAGES / 2
                && upload.queued_bytes <= QUEUE_BYTES / 2;
            if room {
                upload.waiting = false;
            }
            let next = next.map(|(body, options)| upload.sender.send(body, options));
            let mut finished = None;
            if next.is_none() {
                upload.sending = false;
                if upload.finish {
                    finished = Some(std::mem::take(&mut upload.sender));
                }
            }
            drop(upload);
            if room {
                self.receiver
                    .send(|env| (atoms::trevrpc(), self.receiver.id, atoms::room()).encode(env));
            }
            if let Some(sender) = finished {
                sender.finish();
            }
            match next {
                Some(next) => sending = next,
                None => return,
            }
        }
    }

    fn opened(&self, sender: Sender) {
        lock(&self.upload).sender = sender;
        self.receiver
            .send(|env| (atoms::trevrpc(), self.receiver.id, atoms::opened()).encode(env));
    }

    /// Reports that the call did not open.
    fn unopened(&self, error: trevrpc::Error) {
        let status = error.into_status();
        self.receiver
            .send(|env| self.receiver.failure(env, &status));
    }

    /// Makes the priority changes of a server-streaming call, and tells `response` whether the process
    /// waits for it.
    fn before_poll(
        &self,
        response: &mut ResponseStream<Bytes, Raw>,
        priorities: Option<&mut mpsc::UnboundedReceiver<Priority>>,
        cx: &mut Context<'_>,
    ) {
        reprioritize(response, priorities, cx);
        if let Some(attention) = &self.attention {
            response.set_awaited(attention.attend(cx));
        }
    }

    /// The headers or another message go to the process.
    fn delivered(&self) {
        if let Some(attention) = &self.attention {
            attention.delivered();
        }
    }

    /// Sends the process the response, in batches of what has arrived, and makes the priority
    /// changes of a server-streaming call. Only one message is right for a call that is `single`.
    async fn receive(
        &self,
        mut response: ResponseStream<Bytes, Raw>,
        single: bool,
        mut priorities: Option<mpsc::UnboundedReceiver<Priority>>,
    ) {
        let headers = std::future::poll_fn(|cx| {
            self.before_poll(&mut response, priorities.as_mut(), cx);
            // Waiting keeps nothing between polls but in the response itself.
            let headers = std::pin::pin!(response.headers());
            headers.poll(cx).map(Result::<&Metadata, _>::cloned)
        });
        // The stream returns an error too.
        if let Ok(headers) = headers.await
            && !headers.is_empty()
        {
            self.delivered();
            self.receiver.headers(&headers);
        }
        let mut batch = Vec::new();
        let mut received = 0_usize;
        loop {
            let mut credit = std::pin::pin!(self.credit.acquire());
            let credit = std::future::poll_fn(|cx| {
                reprioritize(&mut response, priorities.as_mut(), cx);
                credit.as_mut().poll(cx)
            });
            if let Ok(credit) = credit.await {
                credit.forget();
            }
            let mut messages = Messages {
                call: self,
                response: &mut response,
                priorities: priorities.as_mut(),
            };
            let mut end = gather(&mut messages, |(message, _)| message.len(), &mut batch).await;
            received = received.saturating_add(batch.len());
            if single && received != 1 && matches!(end, Some(Ok(()))) {
                end = Some(Err(Status::internal(format!(
                    "client-streaming RPC returned {received} response messages; expected exactly one"
                ))));
            }
            self.receiver.send(|env| {
                let end = match &end {
                    None => atoms::more().encode(env),
                    Some(Ok(())) => {
                        let none = Metadata::new();
                        let trailers = response.terminal_metadata().unwrap_or(&none);
                        (atoms::eof(), encode_metadata(env, trailers)).encode(env)
                    }
                    Some(Err(status)) => (atoms::error(), encode_status(env, status)).encode(env),
                };
                let messages = encode_messages(env, &batch);
                (atoms::trevrpc(), self.receiver.id, messages, end).encode(env)
            });
            if end.is_some() {
                return;
            }
            batch.clear();
        }
    }
}

/// Makes the priority changes that arrived for a call, and has `cx` woken for the next one. The
/// response is borrowed mutably as it can't be shared among threads.
fn reprioritize(
    response: &mut ResponseStream<Bytes, Raw>,
    priorities: Option<&mut mpsc::UnboundedReceiver<Priority>>,
    cx: &mut Context<'_>,
) {
    if let Some(priorities) = priorities {
        while let Poll::Ready(Some(priority)) = priorities.poll_recv(cx) {
            response.set_priority(priority);
        }
    }
}

type Message = (Bytes, Option<MessageTiming>);

/// The response messages of a call, which makes the call's priority changes while it waits.
struct Messages<'a> {
    call: &'a Call,
    response: &'a mut ResponseStream<Bytes, Raw>,
    priorities: Option<&'a mut mpsc::UnboundedReceiver<Priority>>,
}

impl Stream for Messages<'_> {
    type Item = trevrpc::Result<Message>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let messages = &mut *self;
        let priorities = messages.priorities.as_deref_mut();
        messages.call.before_poll(messages.response, priorities, cx);
        // Receiving keeps nothing between polls but in the response itself.
        let next = std::pin::pin!(messages.response.recv_timed());
        let next = next.poll(cx).map(Result::transpose);
        if matches!(next, Poll::Ready(Some(Ok(_)))) {
            messages.call.delivered();
        }
        next
    }
}

/// The messages as binaries, or, of a call that records when they arrived, as `{Message, First,
/// Last, WireSize, LaterBytes}` with the times on the runtime's clock.
fn encode_messages<'a>(env: Env<'a>, messages: &[Message]) -> Term<'a> {
    let plain = || {
        let messages = messages
            .iter()
            .map(|(message, _)| message.clone())
            .collect::<Vec<_>>();
        binaries(env, &messages)
    };
    if messages.iter().all(|(_, timing)| timing.is_none()) {
        return plain();
    }
    let timed = messages
        .iter()
        .map(|(message, timing)| {
            let message = binary(env, message);
            match timing {
                Some(timing) => (
                    message,
                    clock(timing.first_byte_at),
                    clock(timing.last_byte_at),
                    timing.wire_size,
                    timing.later_bytes,
                )
                    .encode(env),
                None => message,
            }
        })
        .collect::<Vec<_>>();
    timed.encode(env)
}

/// Starts a unary call, which sends its process `{trevrpc, Id, ok, Response, Headers, Trailers}` or
/// `{trevrpc, Id, error, Status}`.
fn start_unary<'a>(
    env: Env<'a>,
    channel: ResourceArc<ConnectedChannel>,
    method: Term<'a>,
    request: Term<'a>,
    options: Term<'a>,
) -> NifResult<(u64, ResourceArc<ClientCall>)> {
    let method = text(method)?;
    let request = RawMessage::new(iodata(request)?);
    let Options {
        call: options,
        types,
        modes,
    } = call_options(options)?;
    let call = Call::new(env.pid(), None);
    let channel = channel.0.clone();
    let response = Box::pin(async move {
        let call = unary::<_, _, Bytes, _>(&channel, &method, &request, options, Raw);
        prepare!(call, types, modes).with_response().await
    });
    Unary::start(Arc::clone(&call), response);
    Ok((call.receiver.id, ResourceArc::new(ClientCall { call })))
}

by_size! { unary_start_small, unary_start_large:
    start_unary(
        channel: [ResourceArc<ConnectedChannel>],
        method: [Term<'a>],
        request: [Term<'a>],
        options: [Term<'a>]
    ) -> [NifResult<(u64, ResourceArc<ClientCall>)>]
}

/// Starts a streaming call of kind 1 (client), 2 (server, whose request is `request`) or 3
/// (bidirectional).
fn start_stream<'a>(
    env: Env<'a>,
    channel: ResourceArc<ConnectedChannel>,
    method: Term<'a>,
    kind: u8,
    request: Term<'a>,
    options: Term<'a>,
) -> NifResult<(u64, ResourceArc<ClientCall>)> {
    let method = text(method)?;
    let request = RawMessage::new(iodata(request)?);
    let Options {
        call: options,
        types,
        modes,
    } = call_options(options)?;
    let attention = options.stream_idle_timeout().map(|_| Attention::default());
    let call = Call::new(env.pid(), attention);
    let task = Arc::clone(&call);
    let channel = channel.0.clone();
    match kind {
        1 => call.spawn(async move {
            let call = client_streaming::<_, RawMessage, Bytes, _>(&channel, &method, options, Raw);
            match prepare!(call, types, modes).await {
                Ok(call) => {
                    let (sender, response) = call.split();
                    task.opened(Sender::Requests(sender));
                    task.receive(response, true, None).await;
                }
                Err(error) => task.unopened(error),
            }
        }),
        2 => {
            let priorities = (modes & modes::PRIORITY_UPDATES != 0).then(|| {
                let (sender, receiver) = mpsc::unbounded_channel();
                lock(&call.upload).sender = Sender::Priority(sender);
                receiver
            });
            call.spawn(async move {
                let call =
                    server_streaming::<_, _, Bytes, _>(&channel, &method, &request, options, Raw);
                match prepare!(call, types, modes).await {
                    Ok(response) => task.receive(response, false, priorities).await,
                    Err(error) => task.unopened(error),
                }
            });
        }
        3 => call.spawn(async move {
            let call =
                bidirectional_streaming::<_, RawMessage, Bytes, _>(&channel, &method, options, Raw);
            match prepare!(call, types, modes).await {
                Ok(call) => {
                    let (sender, response) = call.split();
                    task.opened(Sender::Requests(sender));
                    task.receive(response, false, None).await;
                }
                Err(error) => task.unopened(error),
            }
        }),
        _ => return Err(Error::BadArg),
    }
    let id = call.receiver.id;
    let call = ResourceArc::new(ClientCall { call });
    // It runs, so this does not fail.
    let _ = call.monitor(Some(env), &env.pid());
    Ok((id, call))
}

by_size! { stream_start_small, stream_start_large:
    start_stream(
        channel: [ResourceArc<ConnectedChannel>],
        method: [Term<'a>],
        kind: [u8],
        request: [Term<'a>],
        options: [Term<'a>]
    ) -> [NifResult<(u64, ResourceArc<ClientCall>)>]
}

/// Sends a request message. `wait` means that it was taken, and that the next one should wait for
/// `{trevrpc, Id, room}`.
fn send_request<'a>(
    env: Env<'a>,
    call: ResourceArc<ClientCall>,
    message: Term<'a>,
    options: Term<'a>,
) -> NifResult<Term<'a>> {
    let message = iodata(message)?;
    let options = if is(options, atoms::undefined()) {
        MessageOptions::new()
    } else {
        message_options(options)?
    };
    let call = &call.call;
    let mut upload = lock(&call.upload);
    if let Some(status) = &upload.failed {
        return Ok(env.error_tuple(encode_status(env, status)));
    }
    if upload.finish {
        let status = Status::cancelled("request stream is closed");
        return Ok(env.error_tuple(encode_status(env, &status)));
    }
    if upload.sending {
        upload.queued_bytes = upload.queued_bytes.saturating_add(message.len());
        upload.queue.push_back((message, options));
        return Ok(if upload.has_room() {
            atoms::ok()
        } else {
            upload.waiting = true;
            atoms::wait()
        }
        .encode(env));
    }
    let mut sending = upload.sender.send(message, options);
    // A send that has to wait may start a timer.
    let entered = runtime().enter();
    // There is usually room, so the message goes from here, without a task.
    let sent = sending
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    drop(entered);
    Ok(match sent {
        Poll::Ready(Ok(())) => atoms::ok().encode(env),
        Poll::Ready(Err(error)) => {
            env.error_tuple(encode_status(env, &upload.sender.failure(error)))
        }
        Poll::Pending => {
            upload.sending = true;
            drop(upload);
            call.spawn(Arc::clone(call).send_queued(sending));
            atoms::ok().encode(env)
        }
    })
}

by_size! { stream_send_small, stream_send_large:
    send_request(
        call: [ResourceArc<ClientCall>],
        message: [Term<'a>],
        options: [Term<'a>]
    ) -> [NifResult<Term<'a>>]
}

/// Ends the requests of a streaming call.
#[rustler::nif]
fn stream_finish(call: ResourceArc<ClientCall>) -> Atom {
    call.call.finish();
    atoms::ok()
}

/// Says that the process took a batch of responses.
#[rustler::nif]
fn stream_ack(call: ResourceArc<ClientCall>) -> Atom {
    call.call.credit.add_permits(1);
    atoms::ok()
}

/// Says that the process waits for the response up to `part`, counted from one: the headers it is
/// sent, if any, and each message. For a call with an idle timeout, which counts only then.
#[rustler::nif]
fn stream_await(call: ResourceArc<ClientCall>, part: u64) -> Atom {
    if let Some(attention) = &call.call.attention {
        attention.wants(part);
    }
    atoms::ok()
}

/// Says that the process gave up waiting for the response.
#[rustler::nif]
fn stream_unawait(call: ResourceArc<ClientCall>) -> Atom {
    if let Some(attention) = &call.call.attention {
        attention.gives_up();
    }
    atoms::ok()
}

#[rustler::nif]
fn stream_supersede(call: ResourceArc<ClientCall>, filters: Vec<(Atom, u64)>) -> NifResult<Atom> {
    let filters: Vec<SupersedeFilter> = supersede_filters(filters)?;
    match &lock(&call.call.upload).sender {
        Sender::Requests(sender) => sender.supersede_requests_matching(&filters),
        Sender::None | Sender::Priority(_) => {}
    }
    Ok(atoms::ok())
}

#[rustler::nif]
fn stream_set_priority(call: ResourceArc<ClientCall>, priority: u8) -> Atom {
    let priority = decode_priority(priority);
    match &lock(&call.call.upload).sender {
        Sender::Requests(sender) => sender.set_priority(priority),
        Sender::Priority(priorities) => {
            let _ = priorities.send(priority);
        }
        Sender::None => {}
    }
    atoms::ok()
}

/// Cancels a call unless it ended. No message of it is sent afterwards.
#[rustler::nif]
fn cancel_call(call: ResourceArc<ClientCall>) -> Atom {
    call.call.cancel();
    atoms::ok()
}
