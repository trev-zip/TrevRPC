//! Streaming calls, as Python objects.

use std::sync::Arc;
use std::time::Instant;

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use trevrpc::{MessageOptions, Priority, Status, SupersedeFilter};
use trevrpc_binding::{Event, Sent, Taken};

use crate::convert;
use crate::reactor::Queue;

/// An instant, and the time that `clock`, an event loop's, told then. The thread may be descheduled
/// between the two, which would put off every time of the call, so this takes the closest of a few.
pub fn epoch(clock: &Bound<'_, PyAny>) -> PyResult<(Instant, f64)> {
    let read = || {
        let instant = Instant::now();
        let time = clock.call0()?.extract::<f64>()?;
        PyResult::Ok((instant.elapsed(), instant, time))
    };
    let mut closest = read()?;
    for _ in 0..2 {
        let next = read()?;
        if next.0 < closest.0 {
            closest = next;
        }
    }
    Ok((closest.1, closest.2))
}

/// A streaming call.
#[pyclass(frozen)]
pub struct Stream {
    call: trevrpc_binding::Stream<Arc<Queue>>,
    /// An instant and the event loop's time then, for a timed call.
    epoch: Option<(Instant, f64)>,
}

impl Stream {
    pub const fn new(
        call: trevrpc_binding::Stream<Arc<Queue>>,
        epoch: Option<(Instant, f64)>,
    ) -> Self {
        Self { call, epoch }
    }
}

fn python_status(py: Python<'_>, status: Option<Status>) -> PyResult<Option<Bound<'_, PyAny>>> {
    status
        .map(|status| convert::status(py, &status).map(Bound::into_any))
        .transpose()
}

/// What a `send` did, besides sending the message (`None`) and failing (a status).
const ACCEPTED: u8 = 1;
const REFUSED: u8 = 2;

#[pymethods]
impl Stream {
    /// Every response read so far, as a list of bytes, or of `(bytes, timing)` for a timed call;
    /// the status the call ended with, after the last of them; or `None` when there is nothing
    /// yet.
    fn take<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let messages = match self.call.take() {
            Taken::Nothing => return Ok(None),
            Taken::End(end) => return python_status(py, Some(end)),
            Taken::Messages(messages) => messages,
        };
        let Some((epoch, epoch_time)) = self.epoch else {
            let messages = messages.iter().map(|(body, _)| PyBytes::new(py, body));
            return PyList::new(py, messages.collect::<Vec<_>>()).map(|list| Some(list.into_any()));
        };
        let time = |at: Instant| match at.checked_duration_since(epoch) {
            Some(later) => epoch_time + later.as_secs_f64(),
            None => epoch_time - epoch.saturating_duration_since(at).as_secs_f64(),
        };
        let list = PyList::empty(py);
        for (body, timing) in &messages {
            let timing = timing.map(|timing| {
                (
                    time(timing.first_byte_at),
                    time(timing.last_byte_at),
                    timing.wire_size,
                    timing.later_bytes,
                )
            });
            list.append((PyBytes::new(py, body), timing))?;
        }
        Ok(Some(list.into_any()))
    }

    /// Resolves `future` once there is a response or the call ended, or returns false when that
    /// is so already.
    fn wait(&self, future: Py<PyAny>) -> bool {
        self.call.wait(Event::Response, future).is_none()
    }

    /// The response headers, once known.
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let headers = self.call.headers();
        headers
            .map(|headers| convert::metadata(py, &headers))
            .transpose()
    }

    /// As `wait`, for the headers or the end. A wait for a callback, `reporting`, is none of the
    /// application's, which the idle timeout counts.
    fn wait_headers(&self, future: Py<PyAny>, reporting: bool) -> bool {
        let event = if reporting {
            Event::ReportHeaders
        } else {
            Event::Headers
        };
        self.call.wait(event, future).is_none()
    }

    /// The status the call ended with, once it has.
    fn status<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        python_status(py, self.call.status())
    }

    /// As `wait`, for the end.
    fn wait_status(&self, future: Py<PyAny>) -> bool {
        self.call.wait(Event::End, future).is_none()
    }

    /// Drops a future that one of the `wait` methods took and nobody awaits any more.
    fn forget(&self, future: Py<PyAny>) {
        // The caller holds a reference, so this runs no finalizer, which could want a lock that is
        // held meanwhile.
        self.call.forget(|waiter| waiter.is(&future));
    }

    /// Sends a message. Returns `None` once it is queued, 1 when it was taken and is queued or
    /// failed (see `send_failure`) after `wait_sent`, 2 when it was not taken and may be sent again
    /// after `wait_send`, or the status the call ended with.
    fn send<'py>(
        &self,
        py: Python<'py>,
        body: &[u8],
        group: u64,
        layer: u8,
        urgency: Option<u8>,
    ) -> PyResult<Option<Bound<'py, PyAny>>> {
        let mut options = MessageOptions::new().with_group(group).with_layer(layer);
        if let Some(urgency) = urgency {
            options = options.with_urgency(urgency);
        }
        let answer = |value: u8| Ok(Some(value.into_pyobject(py)?.into_any()));
        match self.call.send(body, options) {
            Sent::Queued => Ok(None),
            Sent::Taken => answer(ACCEPTED),
            Sent::Refused => answer(REFUSED),
            Sent::Failed(status) => python_status(py, Some(status)),
        }
    }

    /// What the last message that was taken but not queued yet failed with, once.
    fn send_failure<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        python_status(py, self.call.send_failure())
    }

    /// Resolves `future` once the message that was taken is queued or failed, or returns false when
    /// that is so already.
    fn wait_sent(&self, future: Py<PyAny>) -> bool {
        self.call.wait(Event::Sent, future).is_none()
    }

    /// Resolves `future` once a send may be taken again or the call ended, or returns false when
    /// that is so already.
    fn wait_send(&self, future: Py<PyAny>) -> bool {
        self.call.wait(Event::Send, future).is_none()
    }

    /// Ends the requests after those that were taken.
    fn finish(&self) {
        self.call.finish();
    }

    /// Abandons the unfinished messages that any `(kind, value)` of `filters` selects, or all:
    /// kind 0 is before a group, and 1 from a layer.
    fn supersede(&self, filters: Vec<(u8, u64)>) {
        let filters = filters
            .into_iter()
            .map(|(kind, value)| match kind {
                0 => SupersedeFilter::before_group(value),
                _ => SupersedeFilter::from_layer(u8::try_from(value).unwrap_or(u8::MAX)),
            })
            .collect::<Vec<_>>();
        self.call.supersede(&filters);
    }

    fn set_priority(&self, urgency: u8, incremental: bool) {
        self.call.set_priority(Priority::new(urgency, incremental));
    }

    /// Cancels the call unless it ended.
    fn cancel(&self, message: String) {
        self.call.cancel(message);
    }
}
