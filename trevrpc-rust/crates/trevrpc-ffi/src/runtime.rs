//! The threads that carry channels, and the TLS configurations these share.

use std::time::Duration;

use quinn::rustls::{ClientConfig, RootCertStore};
use tokio::runtime::{Builder, Handle};
use tokio::task::JoinSet;
use trevrpc::Status;
use trevrpc::client::Channel;
use trevrpc_binding::{Configs, add_roots, block_sigpipe, lock};

use std::sync::{Arc, Mutex};

/// How long freeing a runtime waits for its threads. A name lookup that takes longer keeps its thread
/// until the system answers.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Whom a channel trusts.
#[derive(Clone, PartialEq, Eq)]
pub struct Trust {
    /// Whether it trusts the Mozilla roots.
    pub mozilla: bool,
    /// PEM certificates it trusts too.
    pub roots: Vec<u8>,
}

impl Trust {
    /// The client configuration of channels that trust so, which they share.
    pub fn config(self) -> Result<ClientConfig, Status> {
        static CONFIGS: Configs<Trust> = Configs::new();
        CONFIGS.get(self, |trust| {
            let mut store = RootCertStore::empty();
            if trust.mozilla {
                store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            }
            let added = add_roots(&mut store, &trust.roots)?;
            if added == 0 && !(trust.mozilla && trust.roots.is_empty()) {
                return Err(Status::invalid_argument(
                    "invalid trust roots: no certificates in them",
                ));
            }
            Ok(trevrpc::crypto::client_config_builder()
                .with_root_certificates(store)
                .with_no_client_auth())
        })
    }
}

/// What the queues of a runtime use of it. They may outlive it: what they start then ends at once.
pub struct Threads {
    pub handle: Handle,
    /// The channels that are telling their servers that they closed.
    closing: Mutex<JoinSet<()>>,
}

impl Threads {
    /// Closes `channel` without waiting until its server was told, which freeing the runtime does.
    pub fn close(&self, channel: &Channel) {
        let channel = channel.clone();
        let mut closing = lock(&self.closing);
        while closing.try_join_next().is_some() {}
        // Closing connections wants the runtime, which this thread cannot enter when the process
        // exits: the data that takes is gone then.
        closing.spawn_on(
            async move { trevrpc_binding::close(&channel).await },
            &self.handle,
        );
    }
}

pub struct Runtime {
    /// Taken when the runtime is dropped.
    tokio: Option<tokio::runtime::Runtime>,
    pub threads: Arc<Threads>,
}

impl Runtime {
    pub fn new(worker_threads: usize) -> std::io::Result<Self> {
        let tokio = Builder::new_multi_thread()
            .worker_threads(worker_threads)
            .thread_name("trevrpc")
            .on_thread_start(block_sigpipe)
            .enable_all()
            .build()?;
        Ok(Self {
            threads: Arc::new(Threads {
                handle: tokio.handle().clone(),
                closing: Mutex::default(),
            }),
            tokio: Some(tokio),
        })
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let Some(tokio) = self.tokio.take() else {
            return;
        };
        let mut closing = std::mem::take(&mut *lock(&self.threads.closing));
        // Waits without entering the runtime, as above. Each gives up after a while.
        let (closed, all_closed) = std::sync::mpsc::channel::<()>();
        tokio.spawn(async move {
            while closing.join_next().await.is_some() {}
            drop(closed);
        });
        let _ = all_closed.recv();
        tokio.shutdown_timeout(SHUTDOWN_TIMEOUT);
    }
}
