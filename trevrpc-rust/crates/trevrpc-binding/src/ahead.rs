//! Messages read ahead of who takes them, on the incoming side of a call.

use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures_util::Stream;
use trevrpc::{Error, MessageTiming, Status};

/// How far a call reads ahead: up to this many messages, or this many bytes and what is left of one
/// message. The other language takes all of them at once, so more messages mean fewer trips between
/// the two.
pub const MESSAGES: usize = 128;
pub const BYTES: usize = 1 << 20;
/// The most messages handed over at once, so that a fast peer's first ones do not wait.
pub const BATCH: usize = 32;

/// A message, and when it arrived in a call that asked for it.
pub type Message = (Bytes, Option<MessageTiming>);

/// What there is to take.
pub enum Taken {
    /// Nothing yet.
    Nothing,
    /// Every message read so far.
    Messages(VecDeque<Message>),
    /// How the call, or its requests, ended, after the last message.
    End(Status),
}

/// What there would be to take.
pub enum Ready {
    Nothing,
    Messages,
    /// How the call, or its requests, ended, whose messages were all taken.
    End(Status),
}

/// Messages that nobody took yet, and how they ended.
pub struct Ahead {
    messages: VecDeque<Message>,
    bytes: usize,
    /// How many bytes are read ahead.
    most: usize,
    /// How they ended, which follows the queued messages.
    pub end: Option<Status>,
    /// The reading task, while it waits for room.
    reader: Option<Waker>,
}

/// How many messages and bytes more may be read.
pub type Room = (usize, usize);

impl Default for Ahead {
    fn default() -> Self {
        Self::new(BYTES)
    }
}

impl Ahead {
    /// Nothing yet, of which `most` bytes are read ahead.
    pub const fn new(most: usize) -> Self {
        Self {
            messages: VecDeque::new(),
            bytes: 0,
            most,
            end: None,
            reader: None,
        }
    }

    /// How much more may be read ahead, unless there is no room.
    pub fn room(&self) -> Option<Room> {
        let messages = MESSAGES.saturating_sub(self.messages.len());
        let bytes = self.most.saturating_sub(self.bytes);
        (messages > 0 && bytes > 0).then_some((messages, bytes))
    }

    pub fn poll_room(&mut self, cx: &Context<'_>) -> Poll<Room> {
        if let Some(room) = self.room() {
            return Poll::Ready(room);
        }
        self.reader = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Whether the reading task waits for room.
    pub const fn is_paused(&self) -> bool {
        self.reader.is_some()
    }

    /// Queues the messages of `batch`, unless they ended already.
    pub fn add(&mut self, batch: &mut Vec<Message>) {
        if self.end.is_some() {
            batch.clear();
            return;
        }
        let bytes = batch.iter().map(|(body, _)| body.len()).sum::<usize>();
        self.bytes = self.bytes.saturating_add(bytes);
        self.messages.extend(batch.drain(..));
    }

    pub fn clear(&mut self) {
        self.messages.clear();
    }

    /// Takes what there is. The waker, if any, is to be woken once this is unlocked.
    pub fn take(&mut self) -> (Taken, Option<Waker>) {
        if self.messages.is_empty() {
            return (self.end.clone().map_or(Taken::Nothing, Taken::End), None);
        }
        self.bytes = 0;
        let messages = std::mem::take(&mut self.messages);
        (Taken::Messages(messages), self.reader.take())
    }

    pub fn ready(&self) -> Ready {
        if !self.messages.is_empty() {
            return Ready::Messages;
        }
        self.end.clone().map_or(Ready::Nothing, Ready::End)
    }

    /// Whether there is something to take.
    pub fn is_ready(&self) -> bool {
        self.end.is_some() || !self.messages.is_empty()
    }
}

/// Reads what has arrived of `messages` into `batch`, which is empty at first, as far as there is
/// `room`. Returns how they ended if they did, and else `None` once `batch` has some.
pub fn poll_batch<S: Stream<Item = Result<T, Error>> + Unpin, T>(
    messages: &mut S,
    cx: &mut Context<'_>,
    batch: &mut Vec<Message>,
    room: Room,
    message: impl Fn(T) -> Message,
) -> Poll<Option<Result<(), Error>>> {
    let mut bytes = 0_usize;
    loop {
        match Pin::new(&mut *messages).poll_next(cx) {
            Poll::Ready(Some(Ok(next))) => {
                let next = message(next);
                bytes = bytes.saturating_add(next.0.len());
                batch.push(next);
                if batch.len() >= room.0.min(BATCH) || bytes >= room.1 {
                    return Poll::Ready(None);
                }
            }
            Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => return Poll::Ready(Some(Ok(()))),
            Poll::Pending if batch.is_empty() => return Poll::Pending,
            Poll::Pending => return Poll::Ready(None),
        }
    }
}
