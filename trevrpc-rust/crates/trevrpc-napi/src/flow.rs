//! How far the runtime reads ahead of JavaScript.

use std::pin::Pin;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use trevrpc::MessageTiming;

use crate::events::{Event, Queue};
use crate::runtime::lock;

/// How far a call reads ahead: up to this many messages, or this many bytes and one message.
/// bridge.js says what it handed out once that is half of either.
const AHEAD_MESSAGES: usize = 128;
const AHEAD_BYTES: usize = 1 << 20;
/// The most messages, and about the most bytes, that go to JavaScript in one event, so that a fast
/// peer's first ones do not wait for the rest.
const BATCH: usize = 32;
const BATCH_BYTES: usize = 256 * 1024;

/// A message, with when it arrived if the call records that.
pub type Message = (Bytes, Option<MessageTiming>);

/// What JavaScript has of one call and has not handed out.
#[derive(Default)]
pub struct Credit(Mutex<Outstanding>);

#[derive(Default)]
struct Outstanding {
    messages: usize,
    bytes: usize,
    reader: Option<Waker>,
}

impl Credit {
    /// JavaScript handed out this much.
    pub fn consumed(&self, messages: usize, bytes: usize) {
        let reader = {
            let mut outstanding = lock(&self.0);
            outstanding.messages = outstanding.messages.saturating_sub(messages);
            outstanding.bytes = outstanding.bytes.saturating_sub(bytes);
            outstanding.reader.take()
        };
        if let Some(reader) = reader {
            reader.wake();
        }
    }

    fn poll_room(&self, cx: &Context<'_>) -> Poll<()> {
        let mut outstanding = lock(&self.0);
        if outstanding.messages < AHEAD_MESSAGES && outstanding.bytes < AHEAD_BYTES {
            return Poll::Ready(());
        }
        outstanding.reader = Some(cx.waker().clone());
        Poll::Pending
    }

    fn add(&self, messages: usize, bytes: usize) {
        let mut outstanding = lock(&self.0);
        outstanding.messages = outstanding.messages.saturating_add(messages);
        outstanding.bytes = outstanding.bytes.saturating_add(bytes);
    }

    /// Passes the messages that `next` yields to call `id` in JavaScript as events, as far ahead as
    /// it may, and returns how they end.
    pub async fn forward<E>(
        &self,
        queue: &Queue,
        id: i64,
        mut next: impl FnMut(&mut Context<'_>) -> Poll<Option<Result<Message, E>>> + Send,
    ) -> Result<(), E> {
        let mut messages = Vec::new();
        loop {
            let mut bytes = 0_usize;
            let end = std::future::poll_fn(|cx| {
                if messages.is_empty() && self.poll_room(cx).is_pending() {
                    return Poll::Pending;
                }
                loop {
                    match next(cx) {
                        Poll::Ready(Some(Ok(message))) => {
                            bytes = bytes.saturating_add(message.0.len());
                            messages.push(message);
                            if messages.len() >= BATCH || bytes >= BATCH_BYTES {
                                return Poll::Ready(None);
                            }
                        }
                        Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                        Poll::Ready(None) => return Poll::Ready(Some(Ok(()))),
                        Poll::Pending if messages.is_empty() => return Poll::Pending,
                        Poll::Pending => return Poll::Ready(None),
                    }
                }
            })
            .await;
            if !messages.is_empty() {
                self.add(messages.len(), bytes);
                queue.push(Event::Messages {
                    id,
                    messages: std::mem::take(&mut messages),
                });
            }
            if let Some(end) = end {
                return end;
            }
        }
    }
}

/// Polls a stream that can be moved.
pub fn poll_stream<S: futures_util::Stream + Unpin>(
    stream: &mut S,
    cx: &mut Context<'_>,
) -> Poll<Option<S::Item>> {
    Pin::new(stream).poll_next(cx)
}
