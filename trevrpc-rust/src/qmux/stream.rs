//! `QMux` streams: their state, which the session holds, and the halves the application uses.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::{Buf, Bytes, BytesMut};

use super::error::{Error, TransportError, TransportErrorCode};
use super::session::{Handle, State};

/// The most data of a STREAM frame that is joined with the unread data before it. A chunk of its
/// own costs a few dozen bytes on top of its data, so chunks larger than this cost little and are
/// kept without copying them.
const SMALL_CHUNK: usize = 512;
/// The most data joined into one chunk.
const JOINED_CHUNK: usize = 16 * 1024;

/// The state of one stream, guarded by the session's lock.
#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)] // Protocol state: each flag is a stream event.
pub(super) struct StreamState {
    /// Received data the application has not read, in stream order, followed by `recv_tail`.
    recv: VecDeque<Bytes>,
    /// The data of small STREAM frames that arrived behind other unread data, joined.
    recv_tail: BytesMut,
    /// Bytes received.
    pub received: u64,
    /// Bytes read or discarded.
    pub read: u64,
    /// The flow control limit advertised to the peer.
    pub recv_max: u64,
    pub recv_window: u64,
    pub final_size: Option<u64>,
    pub fin_received: bool,
    /// The code of the peer's `RESET_STREAM`.
    pub reset_received: Option<u64>,
    /// The code the application stopped reading with.
    pub read_stopped: Option<u64>,
    pub recv_waker: Option<Waker>,

    /// Data the application wrote that has not been framed, in stream order.
    pub send: VecDeque<Bytes>,
    pub send_buffered: usize,
    /// Bytes framed.
    pub sent: u64,
    /// The flow control limit the peer granted.
    pub send_max: u64,
    pub fin_requested: bool,
    pub fin_sent: bool,
    /// The code the application, or the peer's `STOP_SENDING`, reset the stream with.
    pub reset_sent: Option<u64>,
    /// The code of the peer's `STOP_SENDING`.
    pub stop_received: Option<u64>,
    pub send_waker: Option<Waker>,
    /// Whether the stream is in the send queue.
    pub queued: bool,
    pub priority: i32,

    /// Whether the stream is in the queue of streams that owe the peer the control frames below.
    pub control_queued: bool,
    pub send_max_stream_data: bool,
    pub send_stop_sending: bool,
    pub send_reset: bool,

    /// Whether the application has the stream: it opened or accepted it.
    pub accepted: bool,
    /// How many of the stream's halves, or accept-queue slots, are alive.
    pub handles: u8,
    /// Set once both directions have ended and the application has the stream; see
    /// [`State::check_complete`].
    pub completed: bool,
}

impl StreamState {
    pub fn new(send_max: u64, recv_window: u64, accepted: bool) -> Self {
        Self {
            recv: VecDeque::new(),
            recv_tail: BytesMut::new(),
            received: 0,
            read: 0,
            recv_max: recv_window,
            recv_window,
            final_size: None,
            fin_received: false,
            reset_received: None,
            read_stopped: None,
            recv_waker: None,
            send: VecDeque::new(),
            send_buffered: 0,
            sent: 0,
            send_max,
            fin_requested: false,
            fin_sent: false,
            reset_sent: None,
            stop_received: None,
            send_waker: None,
            queued: false,
            priority: 0,
            control_queued: false,
            send_max_stream_data: false,
            send_stop_sending: false,
            send_reset: false,
            accepted,
            handles: 2,
            completed: false,
        }
    }

    /// Whether the stream sends no more data: it sent its FIN or was reset.
    pub const fn send_done(&self) -> bool {
        self.fin_sent || self.reset_sent.is_some()
    }

    pub fn recv_done(&self) -> bool {
        self.final_size == Some(self.read)
    }

    /// Appends received `data`, without copying it if it is `zero_copy`, unless it is small and
    /// there is unread data to join it with: a peer that sends its data in tiny frames would
    /// otherwise make each of them cost a chunk.
    pub fn push_recv(&mut self, data: Bytes, zero_copy: bool) {
        let unread = !self.recv.is_empty() || !self.recv_tail.is_empty();
        if unread && data.len() <= SMALL_CHUNK {
            if self.recv_tail.len().saturating_add(data.len()) > JOINED_CHUNK {
                self.end_recv_tail();
            }
            self.recv_tail.extend_from_slice(&data);
            return;
        }
        self.end_recv_tail();
        self.recv.push_back(if zero_copy {
            data
        } else {
            Bytes::copy_from_slice(&data)
        });
    }

    /// Makes the joined data a chunk of its own, behind the others.
    fn end_recv_tail(&mut self) {
        if !self.recv_tail.is_empty() {
            self.recv
                .push_back(std::mem::take(&mut self.recv_tail).freeze());
        }
    }

    /// Takes the next chunk of unread data, at most `max` bytes of it.
    pub fn pop_recv(&mut self, max: usize) -> Option<Bytes> {
        if self.recv.is_empty() {
            self.end_recv_tail();
        }
        let chunk = self.recv.front_mut()?;
        if chunk.len() <= max {
            self.recv.pop_front()
        } else {
            Some(chunk.split_to(max))
        }
    }

    /// Discards the unread data.
    pub fn clear_recv(&mut self) {
        self.recv.clear();
        self.recv_tail = BytesMut::new();
    }

    /// How many chunks hold the unread data; for tests.
    #[cfg(test)]
    pub fn recv_chunks(&self) -> usize {
        self.recv
            .len()
            .saturating_add(usize::from(!self.recv_tail.is_empty()))
    }

    /// Hands the task waiting to receive to `wakers`, which wake once the session's lock is
    /// released.
    pub fn wake_recv(&mut self, wakers: &mut Vec<Waker>) {
        wakers.extend(self.recv_waker.take());
    }

    /// Hands the task waiting to send to `wakers`, as [`StreamState::wake_recv`] does.
    pub fn wake_send(&mut self, wakers: &mut Vec<Waker>) {
        wakers.extend(self.send_waker.take());
    }

    /// Takes `len` bytes of the data waiting to be sent, appending them to `out`.
    pub fn take_send(&mut self, mut len: usize, out: &mut BytesMut) {
        self.send_buffered = self.send_buffered.saturating_sub(len);
        while len > 0 {
            let Some(chunk) = self.send.front_mut() else {
                return;
            };
            let n = len.min(chunk.len());
            out.extend_from_slice(chunk.get(..n).unwrap_or_default());
            len = len.saturating_sub(n);
            if n == chunk.len() {
                self.send.pop_front();
            } else {
                chunk.advance(n);
            }
        }
    }
}

fn register(slot: &mut Option<Waker>, cx: &Context<'_>) {
    match slot {
        Some(waker) if waker.will_wake(cx.waker()) => {}
        _ => *slot = Some(cx.waker().clone()),
    }
}

/// The sending half of a stream. Dropping it before [`SendStream::finish`] resets the stream with
/// code 0.
pub struct SendStream {
    handle: Arc<Handle>,
    id: u64,
    /// Whether [`SendStream::write_final_chunks`] queued the FIN.
    finished: bool,
}

/// The receiving half of a stream. Dropping it before the end of the stream stops it with code 0.
pub struct RecvStream {
    handle: Arc<Handle>,
    id: u64,
}

pub(super) fn halves(handle: &Arc<Handle>, id: u64) -> (SendStream, RecvStream) {
    (
        SendStream {
            handle: Arc::clone(handle),
            id,
            finished: false,
        },
        RecvStream {
            handle: Arc::clone(handle),
            id,
        },
    )
}

impl SendStream {
    /// The QUIC stream ID.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Queues `chunks` for sending, in order, waiting while the stream's send buffer is full.
    /// Each chunk is emptied once it has been queued.
    ///
    /// # Errors
    ///
    /// Fails once the stream was finished, reset or stopped, or the session has ended.
    pub async fn write_chunks(&mut self, chunks: &mut [Bytes]) -> Result<(), Error> {
        self.write(chunks, false).await
    }

    /// Queues `chunks` as [`SendStream::write_chunks`] does, and the FIN together with the last of
    /// them, after which [`SendStream::finish`] has nothing left to do. Finishing after the write
    /// instead takes the session's lock and wakes its writer a second time, and a writer that has
    /// already sent the data sends the FIN in a STREAM frame of its own.
    ///
    /// # Errors
    ///
    /// As [`SendStream::write_chunks`].
    pub async fn write_final_chunks(&mut self, chunks: &mut [Bytes]) -> Result<(), Error> {
        self.write(chunks, true).await?;
        self.finished = true;
        Ok(())
    }

    /// Queues `chunks`, and with `fin` the FIN once all of them are queued.
    async fn write(&mut self, chunks: &mut [Bytes], fin: bool) -> Result<(), Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        let mut next = 0;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let send_buffer = state.stream_send_buffer;
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Ready(Err(closed.unwrap_or(Error::WriteAfterFinish)));
                };
                if let Some(code) = stream.stop_received {
                    return Poll::Ready(Err(Error::StreamStopped { code, remote: true }));
                }
                if let Some(code) = stream.reset_sent {
                    return Poll::Ready(Err(Error::StreamReset {
                        code,
                        remote: false,
                    }));
                }
                if stream.fin_requested {
                    return Poll::Ready(Err(Error::WriteAfterFinish));
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                let mut queued = false;
                while let Some(chunk) = chunks.get_mut(next) {
                    if chunk.is_empty() {
                        next = next.saturating_add(1);
                        continue;
                    }
                    let space = send_buffer.saturating_sub(stream.send_buffered);
                    if space == 0 {
                        break;
                    }
                    let piece = if chunk.len() <= space {
                        next = next.saturating_add(1);
                        std::mem::take(chunk)
                    } else {
                        chunk.split_to(space)
                    };
                    stream.send_buffered = stream.send_buffered.saturating_add(piece.len());
                    stream.send.push_back(piece);
                    queued = true;
                }
                let done = next >= chunks.len();
                if !done {
                    register(&mut stream.send_waker, cx);
                }
                stream.fin_requested = done && fin;
                if queued || stream.fin_requested {
                    state.mark_ready(id);
                }
                if done {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            })
        })
        .await
    }

    /// Queues `data` for sending, as [`SendStream::write_chunks`] does.
    ///
    /// # Errors
    ///
    /// As [`SendStream::write_chunks`].
    pub async fn write_all(&mut self, data: &[u8]) -> Result<(), Error> {
        self.write_chunks(&mut [Bytes::copy_from_slice(data)]).await
    }

    /// Ends the stream with a FIN once the data queued before it is sent.
    ///
    /// # Errors
    ///
    /// Fails once the stream was reset or stopped, unless the FIN was queued already.
    pub fn finish(&mut self) -> Result<(), Error> {
        if self.finished {
            return Ok(());
        }
        let id = self.id;
        self.handle.shared.with_state(|state| {
            let Some(stream) = state.streams.get_mut(&id) else {
                return Ok(());
            };
            if let Some(code) = stream.stop_received {
                return Err(Error::StreamStopped { code, remote: true });
            }
            if let Some(code) = stream.reset_sent {
                return Err(Error::StreamReset {
                    code,
                    remote: false,
                });
            }
            if !stream.fin_requested {
                stream.fin_requested = true;
                state.mark_ready(id);
            }
            Ok(())
        })
    }

    /// Abandons the stream with `RESET_STREAM` and `code`, discarding the data not yet sent.
    pub fn reset(&mut self, code: u64) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.reset_send(id, code));
    }

    /// Sets the stream's priority, sent highest first. It applies to the data not yet sent.
    pub fn set_priority(&mut self, priority: i32) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.set_priority(id, priority));
    }

    /// Resolves with the code of the peer's `STOP_SENDING`. It never resolves once the stream has
    /// sent its FIN or been reset.
    ///
    /// # Errors
    ///
    /// Fails when the session ends first.
    pub async fn stopped(&mut self) -> Result<u64, Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Pending;
                };
                if let Some(code) = stream.stop_received {
                    return Poll::Ready(Ok(code));
                }
                if stream.send_done() {
                    return Poll::Pending;
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                register(&mut stream.send_waker, cx);
                Poll::Pending
            })
        })
        .await
    }
}

impl Drop for SendStream {
    fn drop(&mut self) {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            if state
                .streams
                .get(&id)
                .is_some_and(|stream| !stream.fin_requested && !stream.send_done())
            {
                state.reset_send(id, 0);
            }
            state.release(id);
        });
    }
}

impl RecvStream {
    /// The QUIC stream ID.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    fn poll_chunk(&self, cx: &Context<'_>, max: usize) -> Poll<Result<Option<Bytes>, Error>> {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            let closed = state.close.clone();
            let Some(stream) = state.streams.get_mut(&id) else {
                return Poll::Ready(Ok(None));
            };
            if let Some(code) = stream.read_stopped {
                return Poll::Ready(Err(Error::StreamStopped {
                    code,
                    remote: false,
                }));
            }
            if let Some(code) = stream.reset_received {
                return Poll::Ready(Err(Error::StreamReset { code, remote: true }));
            }
            if let Some(chunk) = stream.pop_recv(max) {
                state.consumed(id, u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                return Poll::Ready(Ok(Some(chunk)));
            }
            if stream.recv_done() {
                return Poll::Ready(Ok(None));
            }
            if let Some(error) = closed {
                return Poll::Ready(Err(error));
            }
            register(&mut stream.recv_waker, cx);
            Poll::Pending
        })
    }

    /// The next chunk of received data, or `None` after the peer's FIN.
    ///
    /// # Errors
    ///
    /// Fails after the peer reset the stream, after [`RecvStream::stop`], or once the session has
    /// ended.
    pub async fn read_chunk(&mut self) -> Result<Option<Bytes>, Error> {
        poll_fn(|cx| self.poll_chunk(cx, usize::MAX)).await
    }

    /// Reads into `buf`, returning how many bytes were read, or `None` after the peer's FIN.
    ///
    /// # Errors
    ///
    /// As [`RecvStream::read_chunk`].
    pub async fn read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, Error> {
        if buf.is_empty() {
            return Ok(Some(0));
        }
        let chunk = poll_fn(|cx| self.poll_chunk(cx, buf.len())).await?;
        Ok(chunk.map(|chunk| {
            let len = chunk.len();
            if let Some(head) = buf.get_mut(..len) {
                head.copy_from_slice(&chunk);
            }
            len
        }))
    }

    /// Reads the rest of the stream, up to `limit` bytes.
    ///
    /// # Errors
    ///
    /// As [`RecvStream::read_chunk`], and with an `INTERNAL_ERROR` [`Error::Transport`] past
    /// `limit`.
    pub async fn read_to_end(&mut self, limit: usize) -> Result<Bytes, Error> {
        let mut out = BytesMut::new();
        while let Some(chunk) = self.read_chunk().await? {
            if out.len().saturating_add(chunk.len()) > limit {
                return Err(Error::Transport {
                    error: TransportError::new(
                        TransportErrorCode::INTERNAL_ERROR,
                        0,
                        "stream longer than the read limit",
                    ),
                    remote: false,
                });
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out.freeze())
    }

    /// Abandons the stream with `STOP_SENDING` and `code`. Data that still arrives is discarded.
    pub fn stop(&mut self, code: u64) {
        let id = self.id;
        self.handle
            .shared
            .with_state(|state| state.stop_recv(id, code));
    }

    /// Resolves once the stream has ended: `Ok` after the peer's FIN, and otherwise with the
    /// reason. It reads nothing, so data not yet read stays readable, and it is cancel-safe.
    ///
    /// # Errors
    ///
    /// Fails after the peer reset the stream, after [`RecvStream::stop`], or once the session has
    /// ended first.
    pub async fn closed(&mut self) -> Result<(), Error> {
        let shared = &self.handle.shared;
        let id = self.id;
        poll_fn(|cx| {
            shared.with_state(|state| {
                let closed = state.close.clone();
                let Some(stream) = state.streams.get_mut(&id) else {
                    return Poll::Ready(Ok(()));
                };
                if let Some(code) = stream.reset_received {
                    return Poll::Ready(Err(Error::StreamReset { code, remote: true }));
                }
                if let Some(code) = stream.read_stopped {
                    return Poll::Ready(Err(Error::StreamStopped {
                        code,
                        remote: false,
                    }));
                }
                if stream.fin_received {
                    return Poll::Ready(Ok(()));
                }
                if let Some(error) = closed {
                    return Poll::Ready(Err(error));
                }
                register(&mut stream.recv_waker, cx);
                Poll::Pending
            })
        })
        .await
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        let id = self.id;
        self.handle.shared.with_state(|state| {
            state.stop_recv(id, 0);
            state.release(id);
        });
    }
}

impl State {
    /// Queues stream `id` for the writer, which may have data, a FIN or new credit to act on. A
    /// stream that sent its FIN or was reset has nothing left to send, whatever credit arrives.
    pub(super) fn mark_ready(&mut self, id: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.send_done() {
            return;
        }
        if !stream.queued {
            stream.queued = true;
            self.queue.push_back(id, stream.priority);
        }
        self.wake_writer = true;
    }

    pub(super) fn set_priority(&mut self, id: u64, priority: i32) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.priority == priority {
            return;
        }
        let old = std::mem::replace(&mut stream.priority, priority);
        if stream.queued {
            self.queue.remove(id, old);
            self.queue.push_back(id, priority);
            self.wake_writer = true;
        }
    }

    /// Discards the data of stream `id` not yet sent and queues `RESET_STREAM`.
    pub(super) fn reset_send(&mut self, id: u64, code: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.send_done() {
            return;
        }
        stream.send.clear();
        stream.send_buffered = 0;
        stream.reset_sent = Some(code);
        stream.send_reset = true;
        stream.wake_send(&mut self.wakers);
        if stream.queued {
            stream.queued = false;
            let priority = stream.priority;
            self.queue.remove(id, priority);
        }
        self.queue_control(id);
    }

    /// Abandons the receiving direction of stream `id` with `STOP_SENDING`, discarding its data.
    pub(super) fn stop_recv(&mut self, id: u64, code: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        if stream.read_stopped.is_some() || stream.reset_received.is_some() || stream.recv_done() {
            return;
        }
        stream.read_stopped = Some(code);
        let unread = stream.received.saturating_sub(stream.read);
        stream.read = stream.received;
        stream.clear_recv();
        let final_known = stream.final_size.is_some();
        stream.send_stop_sending = !final_known;
        stream.wake_recv(&mut self.wakers);
        self.connection_consumed(unread);
        if !final_known {
            self.queue_control(id);
        }
        self.check_complete(id);
    }

    /// Notes that the application read `n` bytes of stream `id`, returning credit to the peer.
    pub(super) fn consumed(&mut self, id: u64, n: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        stream.read = stream.read.saturating_add(n);
        let update = stream.final_size.is_none()
            && stream.recv_max.saturating_sub(stream.read) <= stream.recv_window / 2;
        if update {
            stream.recv_max = stream.read.saturating_add(stream.recv_window);
            stream.send_max_stream_data = true;
            self.queue_control(id);
        }
        self.connection_consumed(n);
        self.check_complete(id);
    }

    /// Notes that one of stream `id`'s halves, or its accept-queue slot, is gone, and forgets the
    /// stream once none is left and both directions have ended.
    pub(super) fn release(&mut self, id: u64) {
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        stream.handles = stream.handles.saturating_sub(1);
        if stream.handles == 0 && stream.completed {
            self.streams.remove(&id);
        }
    }
}
