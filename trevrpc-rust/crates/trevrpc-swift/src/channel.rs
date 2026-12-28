//! Channels, which connect at their first call, and unary calls.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, Either, Shared};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, Channel};
use trevrpc::codec::RawMessage;
use trevrpc::{Error, Metadata, ResponseEnvelope, Status};
use trevrpc_binding::{Closed, Connect, Method, Session, Sessions, Stream, bounded, lock};

use crate::tls::Trust;
use crate::waiter::{Waiter, Wake};

/// A connection attempt that every call which needs it waits for.
type Dial = Shared<BoxFuture<'static, Result<Channel, Status>>>;

enum Phase {
    /// Not connected yet, or the last attempt failed.
    Idle,
    Dialing(Dial, AbortHandle),
    /// Connected once. It reconnects by itself from now on.
    Connected(Channel),
    Closed,
}

struct State {
    phase: Phase,
    metadata: Metadata,
}

struct Inner {
    runtime: &'static Runtime,
    connect: Connect,
    trust: Trust,
    state: Mutex<State>,
    closed: Closed,
    sessions: Arc<Sessions<Wake>>,
}

/// What a call was started with, besides its method and messages.
pub struct Settings {
    pub options: CallOptions,
    pub timed: bool,
}

/// A channel, which connects at its first call.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

impl Client {
    pub fn new(
        runtime: &'static Runtime,
        connect: Connect,
        trust: Trust,
        metadata: Metadata,
        session: Option<Session>,
    ) -> Self {
        Self(Arc::new(Inner {
            runtime,
            connect,
            trust,
            state: Mutex::new(State {
                phase: Phase::Idle,
                metadata,
            }),
            closed: Closed::default(),
            sessions: Sessions::new(Wake, session),
        }))
    }

    pub fn runtime(&self) -> &'static Runtime {
        self.0.runtime
    }

    /// The channel, once it connected.
    pub fn current(&self) -> Option<Channel> {
        match &lock(&self.0.state).phase {
            Phase::Connected(channel) => Some(channel.clone()),
            _ => None,
        }
    }

    /// Waits for the channel to have a connection, dialing one if it has none.
    pub async fn connected(&self) -> Result<Channel, Status> {
        let next = {
            let mut state = lock(&self.0.state);
            match &state.phase {
                Phase::Closed => return Err(Closed::cancelled()),
                Phase::Connected(channel) => Either::Left(channel.clone()),
                Phase::Dialing(dial, _) => Either::Right(dial.clone()),
                Phase::Idle => {
                    let (dial, task) = self.dial(state.metadata.clone());
                    state.phase = Phase::Dialing(dial.clone(), task);
                    Either::Right(dial)
                }
            }
        };
        match next {
            Either::Left(channel) => {
                // Usually it has a connection.
                let connected = channel.connected().await;
                connected.map_err(|error| self.0.closed.status(error))?;
                Ok(channel)
            }
            Either::Right(dial) => dial.await,
        }
    }

    /// Starts connecting, in a task of its own, so that a call that gives up takes no other with it.
    fn dial(&self, metadata: Metadata) -> (Dial, AbortHandle) {
        let (done, result) = oneshot::channel();
        let mut connect = self.0.connect.clone();
        connect.config = connect.config.with_connection_metadata(metadata.clone());
        let trust = self.0.trust.clone();
        let sessions = Arc::clone(&self.0.sessions);
        // Weak, so that a channel nobody holds any more closes.
        let inner = Arc::downgrade(&self.0);
        let task = self.0.runtime.spawn(async move {
            let connected = async {
                let tls = tokio::task::spawn_blocking(|| trust.config())
                    .await
                    .map_err(|error| Status::internal(error.to_string()))??;
                connect.connect(tls, &sessions).await
            }
            .await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            let mut state = lock(&inner.state);
            if matches!(state.phase, Phase::Closed) {
                return;
            }
            let connected = match connected {
                Ok(channel) => {
                    if state.metadata != metadata {
                        // Replaced meanwhile, and checked then.
                        let _ = channel.set_connection_metadata(state.metadata.clone());
                    }
                    state.phase = Phase::Connected(channel.clone());
                    Ok(channel)
                }
                Err(error) => {
                    state.phase = Phase::Idle;
                    Err(error.into_status())
                }
            };
            drop(state);
            // Nobody may wait any more.
            let _ = done.send(connected);
        });
        // Closing the channel ends the task without an answer.
        let dial = result.map(|result| result.unwrap_or_else(|_| Err(Closed::cancelled())));
        (dial.boxed().shared(), task.abort_handle())
    }

    pub fn set_metadata(&self, metadata: Metadata) -> Result<(), Status> {
        let mut state = lock(&self.0.state);
        if let Phase::Connected(channel) = &state.phase {
            channel
                .set_connection_metadata(metadata.clone())
                .map_err(Error::into_status)?;
        }
        state.metadata = metadata;
        Ok(())
    }

    pub fn is_closed(&self) -> bool {
        self.0.closed.is_closed()
    }

    pub fn close(&self) {
        // Before any call can end because of it.
        self.0.closed.close();
        let phase = std::mem::replace(&mut lock(&self.0.state).phase, Phase::Closed);
        match phase {
            Phase::Dialing(_, task) => task.abort(),
            Phase::Connected(channel) => channel.close(),
            Phase::Idle | Phase::Closed => {}
        }
        self.0.sessions.close();
    }

    /// The TLS session the next QUIC connection resumes.
    pub fn session(&self) -> Option<Session> {
        self.0.sessions.newest()
    }

    /// Wakes `waiter` once there is a session, or the channel closed.
    pub fn wait_session(&self, waiter: Waiter) {
        // One that is returned wakes as it is dropped.
        drop(self.0.sessions.wait(waiter));
    }

    /// Wakes everyone who waits for a session.
    pub fn wake_sessions(&self) {
        self.0.sessions.wake();
    }

    /// Starts a unary call, which tells `done` how it ended, exactly once.
    pub fn unary(
        &self,
        method: Arc<Method>,
        request: RawMessage,
        settings: Settings,
        done: Done,
    ) -> AbortHandle {
        let client = self.clone();
        let task = self.0.runtime.spawn(async move {
            let closed = client.0.closed.clone();
            let result = async move {
                let (channel, options) = bounded(settings.options, client.connected()).await?;
                method.unary(&channel, request, options).await
            }
            .await;
            done.finish(result.map_err(|error| closed.status(error)));
        });
        task.abort_handle()
    }

    /// Starts a streaming call. `request` is the message of a server-streaming one.
    pub fn stream(
        &self,
        method: Arc<Method>,
        request: RawMessage,
        settings: Settings,
    ) -> Stream<Wake> {
        let client = self.clone();
        let Settings { mut options, timed } = settings;
        if timed {
            options = options.with_message_timing();
        }
        let closed = self.0.closed.clone();
        let kind = method.kind();
        let runtime = self.0.runtime.handle();
        Stream::start(Wake, runtime, closed, kind, move |call| async move {
            let (channel, options) = bounded(options, client.connected()).await?;
            method.stream(&channel, request, options, call).await
        })
    }
}

pub type UnaryResult = Result<ResponseEnvelope<Bytes>, Status>;

/// Tells Swift how a unary call ended, exactly once: dropped, as it is when the call is cancelled,
/// it says so.
pub struct Done(Option<Box<dyn FnOnce(UnaryResult) + Send>>);

impl Done {
    pub fn new(done: impl FnOnce(UnaryResult) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }

    fn finish(mut self, result: UnaryResult) {
        if let Some(done) = self.0.take() {
            done(result);
        }
    }
}

impl Drop for Done {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err(if std::thread::panicking() {
                Status::internal("the client panicked")
            } else {
                Status::cancelled("call cancelled")
            }));
        }
    }
}
