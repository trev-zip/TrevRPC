//! Admission of browser sessions in another language.
//!
//! [`Admission`] is what the other language answers through, and the session waits for that as
//! [`WebTransportAdmission::new_async`] says: only so long, and only while its client does.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::time::Instant;
use trevrpc::server::{WebTransportAdmission, WebTransportAdmissionRequest};

use crate::Cancelled;
use crate::question::{Asked, Question};

/// A browser session that the other language admits with `true`, or refuses.
pub type Admission<A> = Question<A, bool>;

/// The session, which waits for the answer.
struct Asking<A: Asked> {
    admission: Arc<Admission<A>>,
    deadline: Instant,
    /// Whether the server stops, which refuses the sessions that wait.
    stopping: Arc<AtomicBool>,
}

impl<A: Asked> Drop for Asking<A> {
    fn drop(&mut self) {
        if !matches!(self.admission.close(), Ok(None)) {
            return;
        }
        let cancelled = if self.stopping.load(Ordering::Acquire) {
            Cancelled::Shutdown
        } else if self.deadline <= Instant::now() {
            Cancelled::Deadline
        } else {
            Cancelled::Client
        };
        self.admission.asked().gone(Some(cancelled));
    }
}

/// Has the other language admit browser sessions, of which `ask` tells it. Without a question, it
/// refuses the session right away. `stopping` says whether the server stops, as that of
/// [`crate::Stop`] does.
pub fn admission<A: Asked>(
    stopping: Arc<AtomicBool>,
    ask: impl Fn(&WebTransportAdmissionRequest<'_>) -> Option<Arc<Admission<A>>> + Send + Sync + 'static,
) -> WebTransportAdmission {
    WebTransportAdmission::new_async(move |request| {
        let admitted = ask(request).map(|admission| admitted(admission, Arc::clone(&stopping)));
        async move {
            match admitted {
                Some(admitted) => admitted.await,
                None => false,
            }
        }
    })
}

/// Waits for the answer, for the time that the server gives it from now on.
fn admitted<A: Asked>(
    admission: Arc<Admission<A>>,
    stopping: Arc<AtomicBool>,
) -> impl Future<Output = bool> + Send + 'static {
    let now = Instant::now();
    let asking = Asking {
        admission,
        deadline: now
            .checked_add(WebTransportAdmission::TIMEOUT)
            .unwrap_or(now),
        stopping,
    };
    async move { asking.admission.answered().await }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use tokio::time::timeout;
    use trevrpc::server::WebTransportAdmission;

    use super::{Admission, admitted};
    use crate::{Asked, Cancelled, lock};

    /// Keeps what it hears.
    #[derive(Default)]
    struct Session(Mutex<Vec<String>>);

    impl Asked for Session {
        fn gone(&self, cancelled: Option<Cancelled>) {
            lock(&self.0).push(format!("{cancelled:?}"));
        }
    }

    fn heard(admission: &Admission<Session>) -> Vec<String> {
        lock(&admission.asked().0).clone()
    }

    #[tokio::test]
    async fn the_first_answer_counts_and_nothing_more_is_said() {
        for answer in [true, false] {
            let admission = Admission::new(Session::default());
            let waiting = tokio::spawn(admitted(Arc::clone(&admission), Arc::default()));
            admission.answer(answer);
            admission.answer(!answer);
            assert_eq!(waiting.await.expect("no panic"), answer);
            assert!(admission.is_closed());
            assert_eq!(heard(&admission), Vec::<String>::new());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_that_ends_first_says_why() {
        let stopping = Arc::new(AtomicBool::new(false));

        let admission = Admission::new(Session::default());
        drop(admitted(Arc::clone(&admission), Arc::clone(&stopping)));
        assert_eq!(heard(&admission), ["Some(Client)"]);
        assert!(admission.is_closed());
        // It has no effect any more.
        admission.answer(true);

        // As the server waits.
        let admission = Admission::new(Session::default());
        let waiting = admitted(Arc::clone(&admission), Arc::clone(&stopping));
        let waited = timeout(WebTransportAdmission::TIMEOUT, waiting).await;
        assert!(waited.is_err());
        assert_eq!(heard(&admission), ["Some(Deadline)"]);

        let admission = Admission::new(Session::default());
        let waiting = admitted(Arc::clone(&admission), Arc::clone(&stopping));
        stopping.store(true, Ordering::Release);
        drop(waiting);
        assert_eq!(heard(&admission), ["Some(Shutdown)"]);
    }
}
