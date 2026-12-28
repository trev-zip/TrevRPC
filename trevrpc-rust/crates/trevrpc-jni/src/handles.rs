//! What Kotlin holds: numbers that are never reused, so that one whose channel or call is gone finds
//! nothing instead of freed memory.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use trevrpc_binding::lock;

const SHARDS: usize = 16;

/// Objects by their handles, in shards so that calls on different threads seldom meet.
pub struct Table<T> {
    next: AtomicI64,
    shards: [Mutex<HashMap<i64, Arc<T>>>; SHARDS],
}

impl<T> Table<T> {
    pub fn new() -> Self {
        Self {
            next: AtomicI64::new(1),
            shards: std::array::from_fn(|_| Mutex::default()),
        }
    }

    fn shard(&self, handle: i64) -> &Mutex<HashMap<i64, Arc<T>>> {
        let index = usize::try_from(handle).unwrap_or_default() % SHARDS;
        self.shards.get(index).unwrap_or(&self.shards[0])
    }

    /// A handle for what [`Self::insert`] adds later. 0 is none.
    pub fn reserve(&self) -> i64 {
        self.next.fetch_add(1, Ordering::Relaxed)
    }

    pub fn insert(&self, handle: i64, value: Arc<T>) {
        lock(self.shard(handle)).insert(handle, value);
    }

    pub fn get(&self, handle: i64) -> Option<Arc<T>> {
        lock(self.shard(handle)).get(&handle).cloned()
    }

    pub fn remove(&self, handle: i64) -> Option<Arc<T>> {
        lock(self.shard(handle)).remove(&handle)
    }
}

pub static CHANNELS: LazyLock<Table<crate::client::Client>> = LazyLock::new(Table::new);
pub static METHODS: LazyLock<Table<trevrpc_binding::Method>> = LazyLock::new(Table::new);
pub static UNARY: LazyLock<Table<futures_util::future::AbortHandle>> = LazyLock::new(Table::new);
pub static STREAMS: LazyLock<Table<crate::stream::Stream>> = LazyLock::new(Table::new);
pub static SESSIONS: LazyLock<Table<crate::tls::Sessions>> = LazyLock::new(Table::new);
