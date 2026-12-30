//! Channels, which connect at their first call, and unary calls.

use std::sync::Arc;

use futures_util::FutureExt as _;
use tokio::runtime::Runtime;
use tokio::task::AbortHandle;
use trevrpc::client::{CallOptions, Channel, Network};
use trevrpc::codec::RawMessage;
use trevrpc::{Metadata, Status};
use trevrpc_binding::{
    BackupNetworks, Connect, Done, LazyChannel, Method, Session, Sessions, Stream, bounded,
};

use crate::tls::Trust;
use crate::waiter::{Waiter, Wake};

/// What a call was started with, besides its method and messages.
pub struct Settings {
    pub options: CallOptions,
    pub timed: bool,
}

/// A channel, which connects at its first call.
#[derive(Clone)]
pub struct Client {
    channel: LazyChannel,
    sessions: Arc<Sessions<Wake>>,
    /// By the names of their interfaces.
    backup_networks: Arc<BackupNetworks<String>>,
}

impl Client {
    pub fn new(
        runtime: &'static Runtime,
        connect: Connect,
        trust: Trust,
        metadata: Metadata,
        session: Option<Session>,
    ) -> Self {
        let sessions = Sessions::new(Wake, session);
        let resumed = Arc::clone(&sessions);
        let channel = LazyChannel::new(runtime, metadata, move |metadata| {
            let mut connect = connect.clone();
            connect.config = connect.config.with_connection_metadata(metadata);
            let (trust, sessions) = (trust.clone(), Arc::clone(&resumed));
            async move {
                let tls = tokio::task::spawn_blocking(|| trust.config())
                    .await
                    .map_err(|error| Status::internal(error.to_string()))??;
                connect.connect(tls, &sessions).await
            }
            .boxed()
        });
        Self {
            channel,
            sessions,
            backup_networks: Arc::default(),
        }
    }

    pub fn runtime(&self) -> &'static Runtime {
        self.channel.runtime()
    }

    /// The channel, once it connected.
    pub fn current(&self) -> Option<Channel> {
        self.channel.current()
    }

    /// Waits for the channel to have a connection, dialing one if it has none.
    pub async fn connected(&self) -> Result<Channel, Status> {
        self.channel.connected().await
    }

    pub fn set_metadata(&self, metadata: Metadata) -> Result<(), Status> {
        self.channel.set_metadata(metadata)
    }

    /// Moves the QUIC connection to the network that is the default one now; see
    /// [`LazyChannel::network_changed`].
    pub fn network_changed(&self) -> Result<(), Status> {
        self.channel.network_changed()
    }

    /// Keeps a backup path over the interface of this name, or none.
    pub fn set_backup_interface(&self, name: Option<String>) -> Result<(), Status> {
        self.backup_networks.set(
            name,
            |name| Network::interface(name.clone()),
            |networks| self.channel.set_backup_networks(networks),
        )
    }

    pub fn is_closed(&self) -> bool {
        self.channel.closed().is_closed()
    }

    pub fn close(&self) {
        // It is closed at once, and nobody waits until the server knows.
        drop(self.channel.close());
        self.sessions.close();
    }

    /// The TLS session the next QUIC connection resumes.
    pub fn session(&self) -> Option<Session> {
        self.sessions.newest()
    }

    /// Wakes `waiter` once there is a session, or the channel closed.
    pub fn wait_session(&self, waiter: Waiter) {
        // One that is returned wakes as it is dropped.
        drop(self.sessions.wait(waiter));
    }

    /// Wakes everyone who waits for a session.
    pub fn wake_sessions(&self) {
        self.sessions.wake();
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
        let task = self.runtime().spawn(async move {
            let closed = client.channel.closed().clone();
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
        let closed = self.channel.closed().clone();
        let kind = method.kind();
        let runtime = self.runtime().handle();
        Stream::start(Wake, runtime, closed, kind, move |call| async move {
            let (channel, options) = bounded(options, client.connected()).await?;
            method.stream(&channel, request, options, call).await
        })
    }
}
