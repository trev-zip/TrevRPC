//! Questions to the other language that the runtime waits for the answers of without a thread.
//!
//! A question has two sides. [`Question`] is what the other language answers through, from any of its
//! threads. The runtime's side waits for the answer, and if it is dropped before that, [`Asked::gone`]
//! says so: nobody waits for the answer any more.

use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

use crate::{Cancelled, lock};

/// What the other language was asked with, and how it hears that this was in vain.
pub trait Asked: Send + Sync + 'static {
    /// Nobody waits for the answer any more, as `cancelled` says, such as because the client gave up
    /// what the question is about.
    ///
    /// Without `cancelled`, it is about a call that was authorized and then ends without a handler: its
    /// method does not exist, say, or the client has to send it again. Whatever was kept for its
    /// handler can go. Nothing is said after any other answer.
    fn gone(&self, cancelled: Option<Cancelled>);
}

/// A question to the other language, whose answer is a `T`.
pub struct Question<A, T> {
    asked: A,
    state: Mutex<State<T>>,
}

struct State<T> {
    answer: Option<T>,
    waker: Option<Waker>,
    /// Whether the runtime's side is done with the question.
    closed: bool,
}

impl<A, T: Clone> Question<A, T> {
    pub fn new(asked: A) -> Arc<Self> {
        Arc::new(Self {
            asked,
            state: Mutex::new(State {
                answer: None,
                waker: None,
                closed: false,
            }),
        })
    }

    pub const fn asked(&self) -> &A {
        &self.asked
    }

    /// Whether nobody waits for the answer any more.
    pub fn is_closed(&self) -> bool {
        lock(&self.state).closed
    }

    /// Answers the question. Only the first answer counts.
    pub fn answer(&self, answer: T) {
        let waker = {
            let mut state = lock(&self.state);
            if state.answer.is_none() {
                state.answer = Some(answer);
            }
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) async fn answered(&self) -> T {
        std::future::poll_fn(|cx| {
            let mut state = lock(&self.state);
            if let Some(answer) = &state.answer {
                return Poll::Ready(answer.clone());
            }
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    /// Says that the runtime's side is done with the question. Returns the answer, if there is one, or
    /// `Err` if it was done before.
    pub(crate) fn close(&self) -> Result<Option<T>, AlreadyClosed> {
        let mut state = lock(&self.state);
        if std::mem::replace(&mut state.closed, true) {
            return Err(AlreadyClosed);
        }
        Ok(state.answer.clone())
    }
}

/// The runtime's side was done with the question before.
pub struct AlreadyClosed;
