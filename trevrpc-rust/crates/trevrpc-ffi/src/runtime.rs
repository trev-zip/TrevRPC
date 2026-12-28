//! The client's channels and calls, addressed by handles, on a tokio runtime of their own.

use std::collections::HashMap;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::join_all;
use rustls_pki_types::CertificateDer;
use rustls_pki_types::pem::PemObject as _;
use tokio::runtime::{Builder, Handle};
use tokio::sync::Semaphore;
use tokio::task::AbortHandle;
use trevrpc::client::{
    CallOptions, Channel, ChannelConfig, RequestSender, bidirectional_streaming, unary,
};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::{CongestionControl, Error, MessageOptions, Metadata, Status, SupersedeFilter};

use crate::events::{Event, EventQueue, Wake};
use crate::{TrevrpcEventKind, TrevrpcResult};

/// The most messages of a call that wait to be polled or released. The call then takes no more from `trevrpc`,
/// which stops reading so that flow control holds the server back. While a send waits for room it
/// reads on, up to 4096 messages or 16 MiB, since the status that ends the call may come after them.
const RECEIVE_QUEUE: usize = 64;
/// How long freeing the runtime waits for servers to hear that its connections closed.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(250);
/// How long freeing the runtime then waits for its threads. A name lookup that takes longer keeps
/// its thread until the system answers.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How to connect a channel.
pub struct Connect {
    pub url: String,
    pub server_name: Option<String>,
    /// PEM certificates to trust besides the default roots.
    pub roots: Vec<u8>,
    pub timeout: Option<Duration>,
    pub tcp_fallback: bool,
    pub congestion_control: CongestionControl,
    /// Metadata that joins every call's own.
    pub metadata: Metadata,
}

impl Connect {
    async fn connect(self) -> trevrpc::Result<Channel> {
        let roots = CertificateDer::pem_slice_iter(&self.roots)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                Status::invalid_argument(format!("invalid root certificates: {error}"))
            })?;
        let mut builder = Channel::builder(&self.url)?
            .config(
                ChannelConfig::new()
                    .with_connection_metadata(self.metadata)
                    .with_congestion_control(self.congestion_control),
            )
            .add_root_certificates(roots)
            .tcp_fallback(self.tcp_fallback);
        if let Some(server_name) = self.server_name {
            builder = builder.server_name(server_name);
        }
        if let Some(timeout) = self.timeout {
            builder = builder.connect_timeout(timeout);
        }
        Box::pin(builder.connect()).await
    }
}

struct ChannelEntry {
    /// The channel, once connected.
    channel: Option<Channel>,
    task: AbortHandle,
}

#[derive(Default)]
struct Handles {
    last: u64,
    channels: HashMap<u64, ChannelEntry>,
    calls: HashMap<u64, (Arc<Call>, AbortHandle)>,
}

impl Handles {
    /// A handle that was never used before, so that a stale one never names something else.
    const fn next(&mut self) -> u64 {
        // Never wraps: that takes centuries at a billion a second.
        self.last = self.last.wrapping_add(1);
        self.last
    }
}

#[derive(Default)]
struct Shared {
    events: EventQueue,
    handles: Mutex<Handles>,
}

pub struct Runtime {
    /// Taken when the runtime is dropped.
    tokio: Option<tokio::runtime::Runtime>,
    handle: Handle,
    shared: Arc<Shared>,
}

impl Runtime {
    pub fn new(worker_threads: usize) -> std::io::Result<Self> {
        let tokio = Builder::new_multi_thread()
            .worker_threads(worker_threads.max(1))
            .thread_name("trevrpc")
            .enable_all()
            .build()?;
        Ok(Self {
            handle: tokio.handle().clone(),
            tokio: Some(tokio),
            shared: Arc::default(),
        })
    }

    pub fn poll(&self, max: usize, timeout: Duration) -> Vec<Event> {
        self.shared.events.take(max, timeout)
    }

    pub fn set_wake(&self, wake: Option<Wake>) {
        self.shared.events.set_wake(wake);
    }

    pub fn connect(&self, connect: Connect, user_data: u64) -> u64 {
        // Held until the channel is in the table, which its task looks in.
        let mut handles = lock(&self.shared.handles);
        let id = handles.next();
        let end = ChannelEnd {
            shared: Arc::clone(&self.shared),
            id,
            user_data,
            status: None,
        };
        let task = self.handle.spawn(run_channel(connect, end)).abort_handle();
        handles.channels.insert(
            id,
            ChannelEntry {
                channel: None,
                task,
            },
        );
        id
    }

    pub fn close_channel(&self, channel: u64) -> TrevrpcResult {
        let Some(entry) = lock(&self.shared.handles).channels.remove(&channel) else {
            return TrevrpcResult::Ended;
        };
        if let Some(channel) = entry.channel {
            channel.close();
        }
        // Its ChannelEnd reports the end.
        entry.task.abort();
        TrevrpcResult::Ok
    }

    pub fn set_metadata(&self, channel: u64, metadata: Metadata) -> TrevrpcResult {
        let connected = lock(&self.shared.handles)
            .channels
            .get(&channel)
            .map(|entry| entry.channel.clone());
        match connected {
            None => TrevrpcResult::Ended,
            Some(None) => TrevrpcResult::NotConnected,
            Some(Some(channel)) => match channel.set_connection_metadata(metadata) {
                Ok(()) => TrevrpcResult::Ok,
                Err(_) => TrevrpcResult::InvalidArgument,
            },
        }
    }

    pub fn unary(
        &self,
        channel: u64,
        method: String,
        request: Vec<u8>,
        options: CallOptions,
        user_data: u64,
    ) -> Result<u64, TrevrpcResult> {
        self.start(channel, SendPhase::Finished, user_data, |channel, end| {
            run_unary(channel, method, request, options, end)
        })
    }

    pub fn bidi(
        &self,
        channel: u64,
        method: String,
        options: CallOptions,
        user_data: u64,
    ) -> Result<u64, TrevrpcResult> {
        self.start(channel, SendPhase::Opening, user_data, |channel, end| {
            run_bidi(channel, method, options, end)
        })
    }

    /// Starts a call that `run` runs on `channel`.
    fn start<F>(
        &self,
        channel: u64,
        phase: SendPhase,
        user_data: u64,
        run: impl FnOnce(Channel, CallEnd) -> F,
    ) -> Result<u64, TrevrpcResult>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // Held until the call is in the table, which its end removes it from.
        let mut handles = lock(&self.shared.handles);
        let entry = handles.channels.get(&channel).ok_or(TrevrpcResult::Ended)?;
        let channel = entry.channel.clone().ok_or(TrevrpcResult::NotConnected)?;
        let call = Arc::new(Call {
            id: handles.next(),
            user_data,
            ended: AtomicBool::new(false),
            send: Mutex::new(SendSide {
                phase,
                sender: None,
                early: None,
                finish: false,
                notify: false,
            }),
        });
        let end = CallEnd {
            shared: Arc::clone(&self.shared),
            call: Arc::clone(&call),
            status: None,
        };
        let task = self.handle.spawn(run(channel, end)).abort_handle();
        let id = call.id;
        handles.calls.insert(id, (call, task));
        Ok(id)
    }

    fn call(&self, call: u64) -> Result<Arc<Call>, TrevrpcResult> {
        lock(&self.shared.handles)
            .calls
            .get(&call)
            .map(|(call, _)| Arc::clone(call))
            .ok_or(TrevrpcResult::Ended)
    }

    pub fn send(&self, call: u64, body: &[u8], options: MessageOptions) -> TrevrpcResult {
        let call = match self.call(call) {
            Ok(call) => call,
            Err(result) => return result,
        };
        let mut side = lock(&call.send);
        match side.phase {
            // It ended since it was looked up.
            SendPhase::Ended => TrevrpcResult::Ended,
            SendPhase::Finished => TrevrpcResult::Finished,
            _ if side.finish => TrevrpcResult::Finished,
            SendPhase::Opening if side.early.is_none() => {
                side.early = Some((body.to_vec(), options));
                TrevrpcResult::Ok
            }
            SendPhase::Opening | SendPhase::Busy => {
                side.notify = true;
                TrevrpcResult::WouldBlock
            }
            SendPhase::Ready => {
                let Some(sender) = &side.sender else {
                    return TrevrpcResult::Finished;
                };
                let send = || sender.send_with(RawMessage::new(body.to_vec()), options);
                // A send that has to wait may start a timer.
                let _entered = self.handle.enter();
                // The queue usually has room, so the send is first tried without a box for it.
                let tried = pin!(send()).poll(&mut Context::from_waker(Waker::noop()));
                match tried {
                    Poll::Ready(Ok(())) => TrevrpcResult::Ok,
                    // The server ended the call, which its last event says.
                    Poll::Ready(Err(_)) => TrevrpcResult::Ended,
                    Poll::Pending => {
                        // Dropping the try took the message back. This one is accepted, and the
                        // call takes the next one once it found room.
                        let sending = Box::pin(send());
                        side.phase = SendPhase::Busy;
                        drop(side);
                        let shared = Arc::clone(&self.shared);
                        self.handle.spawn(async move {
                            // The call's last event says how a failed send ended it.
                            let _ = sending.await;
                            call.sent(&shared);
                        });
                        TrevrpcResult::Ok
                    }
                }
            }
        }
    }

    pub fn supersede(&self, call: u64, filters: &[SupersedeFilter]) -> TrevrpcResult {
        match self.call(call) {
            Ok(call) => {
                let side = lock(&call.send);
                if matches!(side.phase, SendPhase::Ended) {
                    return TrevrpcResult::Ended;
                }
                // A call that has not opened yet has nothing to abandon.
                if let Some(sender) = &side.sender {
                    sender.supersede_requests_matching(filters);
                }
                TrevrpcResult::Ok
            }
            Err(result) => result,
        }
    }

    pub fn finish(&self, call: u64) -> TrevrpcResult {
        match self.call(call) {
            Ok(call) => lock(&call.send).finish(),
            Err(result) => result,
        }
    }

    pub fn cancel(&self, call: u64) -> TrevrpcResult {
        // Taken out of the table's lock, which the call's end takes too.
        let task = lock(&self.shared.handles)
            .calls
            .get(&call)
            .map(|(_, task)| task.clone());
        let Some(task) = task else {
            return TrevrpcResult::Ended;
        };
        // Its CallEnd reports the end.
        task.abort();
        TrevrpcResult::Ok
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let Some(tokio) = self.tokio.take() else {
            return;
        };
        // Nobody can poll any more.
        self.shared.events.set_wake(None);
        let (channels, calls) = {
            let mut handles = lock(&self.shared.handles);
            (
                std::mem::take(&mut handles.channels),
                std::mem::take(&mut handles.calls),
            )
        };
        for (_, task) in calls.into_values() {
            task.abort();
        }
        let channels = channels.into_values().filter_map(|entry| {
            entry.task.abort();
            entry.channel
        });
        let channels = channels.inspect(Channel::close).collect::<Vec<_>>();
        tokio.block_on(async {
            let idle = join_all(channels.iter().map(Channel::wait_idle));
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, idle).await;
        });
        drop(channels);
        tokio.shutdown_timeout(SHUTDOWN_TIMEOUT);
    }
}

/// Reports the end of a channel once it is dropped, however its task ended.
struct ChannelEnd {
    shared: Arc<Shared>,
    id: u64,
    user_data: u64,
    /// Why the channel ended, or `None` when it was closed.
    status: Option<Status>,
}

impl Drop for ChannelEnd {
    fn drop(&mut self) {
        lock(&self.shared.handles).channels.remove(&self.id);
        let status = self.status.take().unwrap_or_else(|| {
            if std::thread::panicking() {
                Status::internal("the client panicked")
            } else {
                Status::ok()
            }
        });
        self.shared.events.push(ended(
            TrevrpcEventKind::ChannelClosed,
            self.id,
            self.user_data,
            status,
        ));
    }
}

/// Connects a channel, and then holds its [`ChannelEnd`] until the channel is closed.
async fn run_channel(connect: Connect, mut end: ChannelEnd) {
    let channel = match connect.connect().await {
        Ok(channel) => channel,
        Err(error) => {
            end.status = Some(error.into_status());
            return;
        }
    };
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
    end.shared.events.push(Event::new(
        TrevrpcEventKind::ChannelConnected,
        end.id,
        end.user_data,
    ));
    std::future::pending::<()>().await;
}

struct Call {
    id: u64,
    user_data: u64,
    /// Whether the call's last event is queued; the event queue's lock guards it.
    ended: AtomicBool,
    send: Mutex<SendSide>,
}

/// The request side of a call.
struct SendSide {
    phase: SendPhase,
    /// The call's sender, from when it opened until its requests finish.
    sender: Option<RequestSender<RawMessage, Raw>>,
    /// A message sent before the call opened.
    early: Option<(Vec<u8>, MessageOptions)>,
    /// Whether the requests finish once the accepted messages are sent.
    finish: bool,
    /// Whether a send was refused, so that the application waits to hear when to try again.
    notify: bool,
}

enum SendPhase {
    /// The call has not opened yet.
    Opening,
    /// A message can be sent.
    Ready,
    /// An accepted message waits for room.
    Busy,
    /// The call takes no more messages.
    Finished,
    /// The call ended, however far its requests came.
    Ended,
}

impl SendSide {
    fn finish(&mut self) -> TrevrpcResult {
        if matches!(self.phase, SendPhase::Ended) {
            return TrevrpcResult::Ended;
        }
        if self.finish || matches!(self.phase, SendPhase::Finished) {
            return TrevrpcResult::Finished;
        }
        self.finish = true;
        if matches!(self.phase, SendPhase::Ready) {
            self.finish_now();
        }
        TrevrpcResult::Ok
    }

    fn finish_now(&mut self) {
        self.phase = SendPhase::Finished;
        if let Some(sender) = self.sender.take() {
            // It never fails.
            let _ = sender.finish();
        }
    }
}

impl Call {
    fn event(&self, kind: TrevrpcEventKind) -> Event {
        Event::new(kind, self.id, self.user_data)
    }

    fn message(&self, body: Bytes) -> Event {
        Event {
            body,
            ..self.event(TrevrpcEventKind::Message)
        }
    }

    /// Reports the response headers, unless there are none.
    fn headers(&self, shared: &Shared, metadata: Metadata) {
        if !metadata.is_empty() {
            shared.events.push(Event {
                metadata,
                ..self.event(TrevrpcEventKind::Headers)
            });
        }
    }

    /// Takes the next message, or finishes, once the message that kept the call busy is queued.
    fn sent(&self, shared: &Shared) {
        let mut side = lock(&self.send);
        if !matches!(side.phase, SendPhase::Busy) {
            // The call ended.
            return;
        }
        if side.finish {
            side.finish_now();
            return;
        }
        side.phase = SendPhase::Ready;
        if std::mem::take(&mut side.notify) {
            shared
                .events
                .push_unless(self.event(TrevrpcEventKind::SendReady), &self.ended);
        }
    }

    /// Hands the opened call its sender, after sending the message that was sent before.
    async fn opened(&self, shared: &Shared, sender: RequestSender<RawMessage, Raw>) {
        let sending = {
            let mut side = lock(&self.send);
            side.phase = SendPhase::Busy;
            let early = side.early.take();
            let sending =
                early.map(|(body, options)| sender.send_with(RawMessage::new(body), options));
            side.sender = Some(sender);
            sending
        };
        if let Some(sending) = sending {
            // The first message always finds room; a failure is the call's, which its response
            // reports.
            let _ = sending.await;
        }
        self.sent(shared);
    }
}

/// Reports the end of a call once it is dropped, however its task ended.
struct CallEnd {
    shared: Arc<Shared>,
    call: Arc<Call>,
    /// How the call ended, or `None` when it was cancelled.
    status: Option<Status>,
}

impl Drop for CallEnd {
    fn drop(&mut self) {
        let status = self.status.take().unwrap_or_else(|| {
            if std::thread::panicking() {
                Status::internal("the client panicked")
            } else {
                Status::cancelled("the call was cancelled")
            }
        });
        lock(&self.shared.handles).calls.remove(&self.call.id);
        {
            let mut side = lock(&self.call.send);
            side.phase = SendPhase::Ended;
            side.sender = None;
        }
        self.shared.events.push_last(
            ended(
                TrevrpcEventKind::CallEnded,
                self.call.id,
                self.call.user_data,
                status,
            ),
            &self.call.ended,
        );
    }
}

async fn run_unary(
    channel: Channel,
    method: String,
    request: Vec<u8>,
    options: CallOptions,
    mut end: CallEnd,
) {
    let request =
        unary::<_, _, Bytes, _>(&channel, &method, &RawMessage::new(request), options, Raw);
    end.status = Some(match request.with_response().await {
        Ok(response) => {
            let (body, headers, trailers) = response.into_parts();
            end.call.headers(&end.shared, headers);
            end.shared.events.push(end.call.message(body));
            Status::ok().with_metadata(trailers)
        }
        Err(error) => error.into_status(),
    });
}

async fn run_bidi(channel: Channel, method: String, options: CallOptions, mut end: CallEnd) {
    let call = bidirectional_streaming::<_, RawMessage, Bytes, _>(&channel, &method, options, Raw);
    let (sender, mut response) = match call.await {
        Ok(call) => call.split(),
        Err(error) => {
            end.status = Some(error.into_status());
            return;
        }
    };
    end.call.opened(&end.shared, sender).await;

    // An error is the stream's too, which returns it below.
    if let Ok(headers) = response.headers().await {
        end.call.headers(&end.shared, headers.clone());
    }

    let room = Arc::new(Semaphore::new(RECEIVE_QUEUE));
    end.status = Some(loop {
        let credit = Arc::clone(&room).acquire_owned().await;
        match response.next().await {
            Some(Ok(body)) => {
                let mut event = end.call.message(body);
                // Never an error: nothing closes the semaphore.
                event.credit = credit.ok();
                end.shared.events.push(event);
            }
            Some(Err(error)) => break Error::into_status(error),
            None => {
                break response
                    .terminal_status()
                    .cloned()
                    .unwrap_or_else(Status::ok);
            }
        }
    });
}

/// The last event of a handle.
fn ended(kind: TrevrpcEventKind, handle: u64, user_data: u64, status: Status) -> Event {
    let metadata = status.metadata().clone();
    let details = status.details().to_vec();
    let (code, message) = status.into_parts();
    Event {
        code: code.as_u32(),
        body: Bytes::from(message),
        metadata,
        details,
        ..Event::new(kind, handle, user_data)
    }
}

#[cfg(test)]
mod tests {
    use super::{Arc, AtomicBool, Call, Mutex, Runtime, SendPhase, SendSide, lock};
    use crate::TrevrpcResult;
    use trevrpc::MessageOptions;

    /// A call that ends after a function looked it up, and before the function took its request
    /// side, has ended, whether its requests were finished or not.
    #[test]
    fn a_call_that_ends_during_a_function_has_ended() {
        let runtime = Runtime::new(1).expect("a runtime");
        for (id, finish) in [(1, false), (2, true)] {
            let call = Arc::new(Call {
                id,
                user_data: 0,
                ended: AtomicBool::new(false),
                send: Mutex::new(SendSide {
                    phase: SendPhase::Ended,
                    sender: None,
                    early: None,
                    finish,
                    notify: false,
                }),
            });
            let task = runtime.handle.spawn(std::future::pending::<()>());
            lock(&runtime.shared.handles)
                .calls
                .insert(id, (call, task.abort_handle()));

            let sent = runtime.send(id, b"late", MessageOptions::new());
            assert_eq!(sent, TrevrpcResult::Ended);
            assert_eq!(runtime.finish(id), TrevrpcResult::Ended);
            assert_eq!(runtime.supersede(id, &[]), TrevrpcResult::Ended);
        }
    }
}
