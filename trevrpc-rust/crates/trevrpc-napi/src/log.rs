//! The runtime's log events, which go to JavaScript.
//!
//! The runtime is the process's, but its main thread and workers each have a JavaScript environment of
//! their own, with a queue of its own. So that nothing is logged twice, the events go to one of them: the
//! last one that asked for them, or else the first one there is. The next one gets them once that ends.

use std::sync::{Arc, Mutex, Once};

use trevrpc_binding::{forward_log, set_log_level};

use crate::events::Queue;
use crate::runtime::lock;

struct Listener {
    queue: Arc<Queue>,
    level: u8,
}

/// The environments, of which the first gets the events.
static LISTENERS: Mutex<Vec<Listener>> = Mutex::new(Vec::new());

/// Has `queue` hear of the events up to `level`, from 0 for none to 4 for debug events: before the other
/// environments if it `asked`, and otherwise once those that are there are gone.
pub fn listen(queue: &Arc<Queue>, level: u8, asked: bool) {
    static FORWARDED: Once = Once::new();
    FORWARDED.call_once(|| {
        forward_log(|event| {
            let queue = lock(&LISTENERS)
                .first()
                .map(|first| Arc::clone(&first.queue));
            if let Some(queue) = queue {
                queue.push_log(event);
            }
        });
    });
    let mut listeners = lock(&LISTENERS);
    listeners.retain(|listener| !Arc::ptr_eq(&listener.queue, queue));
    let at = if asked { 0 } else { listeners.len() };
    let queue = Arc::clone(queue);
    listeners.insert(at, Listener { queue, level });
    apply(&listeners);
}

/// Forgets an environment that is gone.
pub fn leave(queue: &Arc<Queue>) {
    let mut listeners = lock(&LISTENERS);
    listeners.retain(|listener| !Arc::ptr_eq(&listener.queue, queue));
    apply(&listeners);
}

/// Sets the level to that of the environment that gets the events. The lock is held meanwhile, so that
/// the level is the one of the last change; nothing that this does is logged.
fn apply(listeners: &[Listener]) {
    set_log_level(listeners.first().map_or(0, |first| first.level));
}
