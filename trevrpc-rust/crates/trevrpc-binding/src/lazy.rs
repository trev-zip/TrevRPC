//! Channels that connect when they are first needed.

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, Either, Shared};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use trevrpc::client::{Channel, Network};
use trevrpc::{Error, Metadata, Status};

use crate::{Closed, lock};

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
    backup_networks: Vec<Network>,
}

struct Inner {
    runtime: &'static Runtime,
    dial: Box<dyn Fn(Metadata) -> BoxFuture<'static, Result<Channel, Error>> + Send + Sync>,
    state: Mutex<State>,
    closed: Closed,
}

/// A channel, which connects when it is first needed, and then reconnects by itself.
#[derive(Clone)]
pub struct LazyChannel(Arc<Inner>);

impl LazyChannel {
    /// `dial` makes each attempt to connect until one succeeds, with the connection metadata it is
    /// given, which is `metadata` until [`Self::set_metadata`] replaces it.
    pub fn new(
        runtime: &'static Runtime,
        metadata: Metadata,
        dial: impl Fn(Metadata) -> BoxFuture<'static, Result<Channel, Error>> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(Inner {
            runtime,
            dial: Box::new(dial),
            state: Mutex::new(State {
                phase: Phase::Idle,
                metadata,
                backup_networks: Vec::new(),
            }),
            closed: Closed::default(),
        }))
    }

    #[must_use]
    pub fn runtime(&self) -> &'static Runtime {
        self.0.runtime
    }

    /// Whether the channel is closed, which its calls watch.
    #[must_use]
    pub fn closed(&self) -> &Closed {
        &self.0.closed
    }

    /// The channel, once it connected.
    #[must_use]
    pub fn current(&self) -> Option<Channel> {
        match &lock(&self.0.state).phase {
            Phase::Connected(channel) => Some(channel.clone()),
            _ => None,
        }
    }

    /// Waits for the channel to have a connection, dialing one if it has none.
    ///
    /// # Errors
    ///
    /// When that attempt fails, or the channel is closed.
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
        let connecting = (self.0.dial)(metadata.clone());
        // Weak, so that a channel nobody holds any more closes.
        let inner = Arc::downgrade(&self.0);
        let task = self.0.runtime.spawn(async move {
            // A panic is a failure like any other, after which the next call tries again.
            let connected = AssertUnwindSafe(connecting)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(Status::internal("the client panicked").into()));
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
                    if !state.backup_networks.is_empty() {
                        // The caller made a channel that takes them, and few enough.
                        let _ = channel.set_backup_networks(state.backup_networks.clone());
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

    /// Replaces the metadata that every call carries.
    ///
    /// # Errors
    ///
    /// When the channel refuses it.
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

    /// Replaces the networks that the channel's connections keep backup paths over, now or once it
    /// connects; see [`Channel::set_backup_networks`].
    ///
    /// # Errors
    ///
    /// When the channel is connected and refuses them.
    pub fn set_backup_networks(&self, networks: Vec<Network>) -> Result<(), Status> {
        let mut state = lock(&self.0.state);
        if let Phase::Connected(channel) = &state.phase {
            channel
                .set_backup_networks(networks.clone())
                .map_err(Error::into_status)?;
        }
        state.backup_networks = networks;
        Ok(())
    }

    /// Closes the channel at once, and returns what [`Channel::close_flushed`] does.
    pub fn close(&self) -> impl Future<Output = ()> + Send + 'static + use<> {
        // Before any call can end because of it.
        self.0.closed.close();
        let phase = std::mem::replace(&mut lock(&self.0.state).phase, Phase::Closed);
        let flushed = match phase {
            Phase::Dialing(_, task) => {
                task.abort();
                None
            }
            Phase::Connected(channel) => Some(channel.close_flushed()),
            Phase::Idle | Phase::Closed => None,
        };
        async move {
            if let Some(flushed) = flushed {
                flushed.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures_util::FutureExt as _;
    use trevrpc::{Code, Metadata, Status};

    use super::LazyChannel;
    use crate::testing::runtime;

    #[test]
    fn calls_share_an_attempt_and_the_next_one_tries_again() {
        let dials = Arc::new(AtomicUsize::new(0));
        let channel = LazyChannel::new(runtime(), Metadata::new(), {
            let dials = Arc::clone(&dials);
            move |_| {
                dials.fetch_add(1, Ordering::SeqCst);
                async {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Err(Status::unavailable("nobody there").into())
                }
                .boxed()
            }
        });
        for attempt in 1..=2 {
            let (one, other) = runtime()
                .block_on(async { tokio::join!(channel.connected(), channel.connected()) });
            for connected in [one, other] {
                let status = connected.err().expect("it cannot connect");
                assert_eq!(status, Status::unavailable("nobody there"));
            }
            assert_eq!(dials.load(Ordering::SeqCst), attempt);
        }
    }

    #[test]
    fn an_attempt_that_panics_fails_and_the_next_call_tries_again() {
        let channel = LazyChannel::new(runtime(), Metadata::new(), |_| {
            async { panic!("the attempt of a test") }.boxed()
        });
        for _ in 0..2 {
            let status = runtime().block_on(channel.connected()).err();
            assert_eq!(status.map(|status| status.code()), Some(Code::Internal));
        }
    }

    #[test]
    fn closing_ends_the_attempt_and_every_later_call() {
        let channel = LazyChannel::new(runtime(), Metadata::new(), |_| {
            std::future::pending().boxed()
        });
        runtime().block_on(async {
            let mut connecting = Box::pin(channel.connected());
            assert!(connecting.as_mut().now_or_never().is_none());
            channel.close().await;
            for connected in [connecting.await, channel.connected().await] {
                let code = connected.err().map(|status| status.code());
                assert_eq!(code, Some(Code::Cancelled));
            }
        });
        assert!(channel.closed().is_closed());
    }
}
