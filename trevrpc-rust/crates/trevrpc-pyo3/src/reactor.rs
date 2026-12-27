//! Resolves asyncio futures from tokio's threads without taking the GIL there.
//!
//! `loop.call_soon_threadsafe` per completion would take the GIL and write to the loop's wakeup
//! socket every time. Instead a completion joins a queue, and only the one that finds the queue
//! empty wakes the loop, which then resolves everything queued in one go.

use std::io;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;

use bytes::Bytes;
use pyo3::exceptions::PyNotImplementedError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use trevrpc::{ResponseEnvelope, Status};

use crate::convert;
use crate::runtime::lock;

/// How the loop hears that its queue is no longer empty.
enum Wake {
    /// A byte on a socket that the loop watches with `add_reader`.
    #[cfg(unix)]
    Socket(std::os::unix::net::UnixStream),
    /// A thread that takes the GIL to call into the loop, for one that cannot watch sockets, such
    /// as Windows's default. It ends with the queue.
    Thread(SyncSender<()>),
}

impl Wake {
    fn wake(&self) {
        // Neither can fill in a way that matters: a wakeup that is still pending will do.
        match self {
            #[cfg(unix)]
            Self::Socket(socket) => {
                let _ = io::Write::write(&mut &*socket, &[0]);
            }
            Self::Thread(thread) => {
                let _ = thread.try_send(());
            }
        }
    }
}

/// Starts the thread that calls `notify`, a Python function, whenever it is woken.
fn notifier(notify: Py<PyAny>) -> io::Result<Wake> {
    let (sender, receiver) = sync_channel(1);
    thread::Builder::new()
        .name("trevrpc-wake".to_owned())
        .spawn(move || {
            while receiver.recv().is_ok() {
                // An interpreter that is shutting down cannot be attached to, and a loop that was
                // closed raises. Nobody waits for either any more.
                let _ = Python::try_attach(|py| {
                    let _ = notify.call0(py);
                });
            }
        })?;
    Ok(Wake::Thread(sender))
}

/// An `asyncio.Future`, and what to resolve it with.
pub enum Ready {
    /// `None`: the waiter looks again.
    Wake(Py<PyAny>),
    /// `None`, or the status that something failed with.
    Done(Py<PyAny>, Option<Status>),
    /// The response of a unary call.
    Unary(Py<PyAny>, Result<ResponseEnvelope<Bytes>, Status>),
}

impl Ready {
    fn resolve(self, py: Python<'_>) -> PyResult<()> {
        let (future, value) = match self {
            Self::Wake(future) | Self::Done(future, None) => (future, py.None().into_bound(py)),
            Self::Done(future, Some(status)) | Self::Unary(future, Err(status)) => {
                (future, convert::status(py, &status)?.into_any())
            }
            Self::Unary(future, Ok(response)) => {
                let (body, headers, trailers) = response.into_parts();
                let body = PyBytes::new(py, &body);
                let value = if headers.is_empty() && trailers.is_empty() {
                    body.into_any()
                } else {
                    let headers = convert::metadata(py, &headers)?;
                    let trailers = convert::metadata(py, &trailers)?;
                    (body, headers, trailers).into_pyobject(py)?.into_any()
                };
                (future, value)
            }
        };
        // It raises for a future that was cancelled meanwhile, whose waiter is gone.
        let _ = future
            .bind(py)
            .call_method1(intern!(py, "set_result"), (value,));
        Ok(())
    }
}

/// Drops `future` from those that wait: nobody awaits it any more. The caller holds a reference, so
/// this runs no finalizer, which could want a lock that the caller of this has.
pub fn forget(waiters: &mut Vec<Py<PyAny>>, future: &Py<PyAny>) {
    waiters.retain(|waiter| !waiter.is(future));
}

pub struct Queue {
    ready: Mutex<Vec<Ready>>,
    wake: Wake,
}

impl Queue {
    pub fn push(&self, ready: Ready) {
        self.extend([ready]);
    }

    pub fn extend(&self, more: impl IntoIterator<Item = Ready>) {
        let wake = {
            let mut ready = lock(&self.ready);
            let idle = ready.is_empty();
            ready.extend(more);
            idle && !ready.is_empty()
        };
        if wake {
            self.wake.wake();
        }
    }
}

/// An event loop's queue, which the loop empties with `drain`.
#[pyclass(frozen)]
pub struct Reactor {
    pub queue: Arc<Queue>,
    /// The loop's end of the socket.
    #[cfg(unix)]
    woken: Option<std::os::unix::net::UnixStream>,
}

impl Reactor {
    const fn queue(wake: Wake) -> Queue {
        Queue {
            ready: Mutex::new(Vec::new()),
            wake,
        }
    }
}

#[pymethods]
impl Reactor {
    /// A queue that calls `notify` from a thread of its own when it needs to be drained, or
    /// without one, makes `fileno` readable.
    #[new]
    #[pyo3(signature = (notify=None))]
    fn new(notify: Option<Py<PyAny>>) -> PyResult<Self> {
        if let Some(notify) = notify {
            return Ok(Self {
                queue: Arc::new(Self::queue(notifier(notify)?)),
                #[cfg(unix)]
                woken: None,
            });
        }
        #[cfg(unix)]
        {
            let (wake, woken) = std::os::unix::net::UnixStream::pair()?;
            wake.set_nonblocking(true)?;
            woken.set_nonblocking(true)?;
            Ok(Self {
                queue: Arc::new(Self::queue(Wake::Socket(wake))),
                woken: Some(woken),
            })
        }
        #[cfg(not(unix))]
        Err(PyNotImplementedError::new_err(
            "this platform needs a function to notify",
        ))
    }

    #[cfg(unix)]
    fn fileno(&self) -> PyResult<i32> {
        let woken = self.woken.as_ref().map(std::os::fd::AsRawFd::as_raw_fd);
        woken.ok_or_else(|| PyNotImplementedError::new_err("the reactor notifies"))
    }

    fn drain(&self, py: Python<'_>) -> PyResult<()> {
        #[cfg(unix)]
        if let Some(mut woken) = self.woken.as_ref() {
            // Before the queue is taken: what joins it later writes again.
            let _ = io::Read::read(&mut woken, &mut [0; 64]);
        }
        let ready = std::mem::take(&mut *lock(&self.queue.ready));
        ready.into_iter().try_for_each(|ready| ready.resolve(py))
    }
}
