//! Channels, which connect when they are first needed, and unary calls.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::{Abortable, abortable};
use jni::objects::{Global, JObject};
use tokio::runtime::{Builder, Runtime};
use trevrpc::client::{CallOptions, Channel, ChannelBuilder, Network};
use trevrpc::codec::RawMessage;
use trevrpc::{
    CompressMessages, CompressStream, Delivery, Error, Metadata, MethodDelivery, RpcKind, Status,
    TransportKind,
};
use trevrpc_binding::{Closed, Done, LazyChannel, Method, Wire, bounded, lock, worker_threads};

use crate::handles::UNARY;
use crate::{java, network};

/// The threads that carry every channel, unless `TREVRPC_WORKER_THREADS` says otherwise. A phone's
/// calls seldom keep more than one of them busy.
const WORKER_THREADS: usize = 2;
/// How long a connection that moved to a new network has to hear from its server there before the
/// channel replaces it.
const MOVE_TIMEOUT: Duration = Duration::from_secs(2);

/// The runtime of the process, which lives as long as it does.
pub fn runtime() -> Result<&'static Runtime, Status> {
    static RUNTIME: Mutex<Option<&'static Runtime>> = Mutex::new(None);
    let mut current = lock(&RUNTIME);
    if let Some(runtime) = *current {
        return Ok(runtime);
    }
    let runtime = Builder::new_multi_thread()
        .worker_threads(worker_threads(WORKER_THREADS))
        .thread_name("trevrpc")
        .enable_all()
        .build()
        .map_err(|error| Status::internal(format!("cannot start the network threads: {error}")))?;
    let runtime: &'static Runtime = Box::leak(Box::new(runtime));
    *current = Some(runtime);
    Ok(runtime)
}

const fn delivery(value: i32) -> Delivery {
    match value & 3 {
        1 => Delivery::Droppable,
        2 => Delivery::Unreliable,
        _ => Delivery::Reliable,
    }
}

/// Describes a method, for all of its calls. `flags` has the deliveries of the requests and the
/// responses in two bits each, and then a bit for each of: compressing requests, responses, the
/// request stream and the response stream, and early data.
pub fn method(path: String, kind: i32, request: String, response: String, flags: i32) -> Method {
    let flag = |bit: i32| flags & (1 << bit) != 0;
    let kind = match kind {
        0 => RpcKind::Unary,
        1 => RpcKind::ClientStreaming,
        2 => RpcKind::ServerStreaming,
        _ => RpcKind::BidirectionalStreaming,
    };
    Method::new(path, kind, request, response)
        .with_delivery(MethodDelivery::new(delivery(flags), delivery(flags >> 2)))
        .with_compression(
            CompressMessages {
                requests: flag(4),
                responses: flag(5),
            },
            CompressStream {
                requests: flag(6),
                responses: flag(7),
            },
        )
        .with_early_data(flag(8))
}

/// A channel, which connects when it is first needed, and then reconnects by itself.
pub struct Client {
    channel: LazyChannel,
    /// The backup networks, by their handles.
    backup_networks: Mutex<Vec<(u64, Network)>>,
}

impl Client {
    /// `builder` starts each attempt to connect until one succeeds, with the metadata that every
    /// call carries, which is `metadata` at first.
    pub fn new(
        metadata: Metadata,
        builder: impl Fn(Metadata) -> Result<ChannelBuilder, Error> + Send + Sync + 'static,
    ) -> Result<Self, Status> {
        let dial = move |metadata| {
            let builder = builder(metadata);
            async move { Box::pin(builder?.connect()).await }.boxed()
        };
        Ok(Self {
            channel: LazyChannel::new(runtime()?, metadata, dial),
            backup_networks: Mutex::default(),
        })
    }

    /// Whether [`Self::close`] closed the channel.
    pub fn closed(&self) -> &Closed {
        self.channel.closed()
    }

    /// Waits for the channel to have a connection, within the time that `options` give the call, of
    /// which the result have what is left.
    pub async fn ready(&self, options: CallOptions) -> Result<(Channel, CallOptions), Error> {
        // Usually there is a connection.
        if let Some(connected) = self.channel.connected().now_or_never() {
            return Ok((connected?, options));
        }
        bounded(options, self.channel.connected()).await
    }

    /// Connects now, and tells `callback`, a `DoneCallback`.
    pub fn connect(&self, callback: Global<JObject<'static>>) {
        let channel = self.channel.clone();
        self.channel.runtime().spawn(async move {
            let failure = channel.connected().await.err();
            java::finished(&callback, failure.as_ref());
        });
    }

    /// Closes the channel, and tells `callback`, a `DoneCallback`, once it told the server, or could
    /// not (see [`Channel::close_flushed`]).
    pub fn close(&self, callback: Global<JObject<'static>>) {
        let flushed = self.channel.close();
        self.channel.runtime().spawn(async move {
            flushed.await;
            java::finished(&callback, None);
        });
    }

    /// Replaces the metadata that every call carries.
    pub fn set_connection_metadata(&self, metadata: Metadata) {
        // Kotlin checked it.
        let _ = self.channel.set_metadata(metadata);
    }

    /// Replaces the networks that the QUIC connections keep backup paths over, by their handles.
    pub fn set_backup_networks(&self, handles: &[u64]) -> Result<(), Status> {
        let mut current = lock(&self.backup_networks);
        let known = |handle: u64| {
            let mut known = current.iter();
            // The same one again, so that its path stays.
            known.find_map(|(other, network)| (*other == handle).then(|| network.clone()))
        };
        let networks: Vec<_> = handles
            .iter()
            .map(|&handle| (handle, known(handle).unwrap_or_else(|| network::of(handle))))
            .collect();
        self.channel.set_backup_networks(
            networks
                .iter()
                .map(|(_, network)| network.clone())
                .collect(),
        )?;
        *current = networks;
        Ok(())
    }

    /// Moves the QUIC connection to the network that is the default one now. A connection that
    /// does not get through there, such as when only the old network had IPv6, is replaced.
    ///
    /// A TCP connection cannot move. Android ends those of a network that is gone, which the
    /// channel answers with a new one, and lets those of a network that lingers go on.
    pub fn network_changed(&self) -> Result<(), Status> {
        let Some(channel) = self.channel.current() else {
            return Ok(());
        };
        if channel.transport() != Some(TransportKind::Quic) {
            return Ok(());
        }
        let runtime = self.channel.runtime();
        // The new socket registers with the runtime's reactor.
        let _entered = runtime.enter();
        channel
            .migrate()
            .map_err(|error| Status::unavailable(format!("cannot open a new socket: {error}")))?;
        for connection in channel.quic_connections() {
            // Quinn pings the server from the new socket at once, so a path that works answers.
            let received = connection.stats().udp_rx.datagrams;
            runtime.spawn(async move {
                tokio::time::sleep(MOVE_TIMEOUT).await;
                if connection.stats().udp_rx.datagrams == received {
                    connection.close(0_u32.into(), b"the network changed");
                }
            });
        }
        Ok(())
    }

    /// The transport: 1 for QUIC, 2 for `QMux`, and 0 while there is no connection.
    pub fn transport(&self) -> i32 {
        match self
            .channel
            .current()
            .and_then(|channel| channel.transport())
        {
            Some(TransportKind::Quic) => 1,
            Some(_) => 2,
            None => 0,
        }
    }

    /// The fields of Kotlin's `ConnectionStats` after the transport, times in nanoseconds; -1 is
    /// unknown.
    pub fn stats(&self) -> [i64; 9] {
        let Some(channel) = self.channel.current() else {
            return [-1; 9];
        };
        let count =
            |value: Option<u64>| value.map_or(-1, |value| i64::try_from(value).unwrap_or(i64::MAX));
        let nanos = |time: Option<Duration>| {
            time.map_or(-1, |time| {
                i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
            })
        };
        let stats = channel.connection_stats();
        [
            nanos(stats.smoothed_rtt),
            nanos(stats.min_rtt),
            nanos(stats.latest_rtt),
            nanos(stats.rtt_variation),
            count(stats.congestion_window),
            count(stats.bytes_sent),
            count(stats.packets_sent),
            count(stats.bytes_lost),
            count(stats.packets_lost),
        ]
    }

    /// The UDP payload bytes that the QUIC connections sent and received, and the DATAGRAM frames
    /// they received, for the bench and interop clients.
    pub fn wire(&self) -> [i64; 3] {
        let wire = self
            .channel
            .current()
            .as_ref()
            .map(Wire::of)
            .unwrap_or_default();
        [wire.sent, wire.received, wire.datagrams]
            .map(|count| i64::try_from(count).unwrap_or(i64::MAX))
    }

    /// Starts a unary call, which tells `callback`, a `UnaryCallback`, how it ended, also when it is
    /// cancelled by its handle.
    pub fn unary(
        self: Arc<Self>,
        method: Arc<Method>,
        body: Vec<u8>,
        options: CallOptions,
        callback: Global<JObject<'static>>,
    ) -> i64 {
        let closed = self.closed().clone();
        let runtime = self.channel.runtime();
        let handle = UNARY.reserve();
        let done = Done::new(move |result| {
            UNARY.remove(handle);
            java::done(&callback, result);
        });
        let (call, abort): (Abortable<_>, _) = abortable(async move {
            let (channel, options) = self.ready(options).await?;
            method.unary(&channel, RawMessage::new(body), options).await
        });
        // Before the call runs, which removes it when it ends.
        UNARY.insert(handle, Arc::new(abort));
        runtime.spawn(async move {
            // An aborted call drops `done`, which says so.
            if let Ok(result) = call.await {
                done.finish(result.map_err(|error| closed.status(error)));
            }
        });
        handle
    }
}
