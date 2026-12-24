//! A UDP relay in front of a server that stands in for a slow uplink.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::TestResult;

/// The largest UDP packet the relay reads.
const MAX_PACKET: usize = 64 * 1024;

/// A relay between one client and a server that carries what the client sends at a fixed rate,
/// behind a queue that drops what does not fit, and what the server sends at once. It stops when
/// it is dropped.
pub struct SlowLink {
    /// Where the client connects.
    pub addr: SocketAddr,
    _tasks: JoinSet<()>,
}

impl SlowLink {
    /// Relays to `server`, carrying `bytes_per_second` from the client behind a queue of
    /// `queue` bytes.
    pub async fn to(server: SocketAddr, bytes_per_second: u32, queue: usize) -> TestResult<Self> {
        let client_side = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?);
        let server_side = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?);
        server_side.connect(server).await?;
        let addr = client_side.local_addr()?;
        let (client_known, client) = tokio::sync::watch::channel(None);
        let (sender, mut packets) = mpsc::unbounded_channel::<Vec<u8>>();
        let queued = Arc::new(AtomicUsize::new(0));
        let mut tasks = JoinSet::new();

        // Into the queue, unless it is full.
        let (from_client, waiting) = (Arc::clone(&client_side), Arc::clone(&queued));
        tasks.spawn(async move {
            let mut packet = Vec::with_capacity(MAX_PACKET);
            while let Ok((len, from)) = from_client.recv_buf_from(&mut packet).await {
                client_known.send_replace(Some(from));
                if waiting.load(Ordering::Relaxed).saturating_add(len) <= queue {
                    waiting.fetch_add(len, Ordering::Relaxed);
                    let _ = sender.send(packet.clone());
                }
                packet.clear();
            }
        });

        // Out of the queue, each packet once the link has carried it.
        let to_server = Arc::clone(&server_side);
        tasks.spawn(async move {
            let mut free_at = Instant::now();
            while let Some(packet) = packets.recv().await {
                let seconds = f64::from(u32::try_from(packet.len()).unwrap_or(u32::MAX))
                    / f64::from(bytes_per_second);
                let carried = free_at
                    .max(Instant::now())
                    .checked_add(Duration::from_secs_f64(seconds));
                free_at = carried.unwrap_or(free_at);
                tokio::time::sleep_until(free_at).await;
                queued.fetch_sub(packet.len(), Ordering::Relaxed);
                let _ = to_server.send(&packet).await;
            }
        });

        // Back to the client.
        tasks.spawn(async move {
            let mut packet = Vec::with_capacity(MAX_PACKET);
            while server_side.recv_buf(&mut packet).await.is_ok() {
                let client = *client.borrow();
                if let Some(client) = client {
                    let _ = client_side.send_to(&packet, client).await;
                }
                packet.clear();
            }
        });
        Ok(Self {
            addr,
            _tasks: tasks,
        })
    }
}
