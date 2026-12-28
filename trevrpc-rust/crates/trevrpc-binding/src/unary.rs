//! How a unary call reports its end.

use bytes::Bytes;
use trevrpc::{ResponseEnvelope, Status};

/// How a unary call ended.
pub type UnaryResult = Result<ResponseEnvelope<Bytes>, Status>;

/// Tells whoever waits for a unary call how it ended, exactly once: dropped, as it is when the call
/// is cancelled or its task panics, it says so.
pub struct Done(Option<Box<dyn FnOnce(UnaryResult) + Send>>);

impl Done {
    pub fn new(done: impl FnOnce(UnaryResult) + Send + 'static) -> Self {
        Self(Some(Box::new(done)))
    }

    pub fn finish(mut self, result: UnaryResult) {
        if let Some(done) = self.0.take() {
            done(result);
        }
    }
}

impl Drop for Done {
    fn drop(&mut self) {
        if let Some(done) = self.0.take() {
            done(Err(if std::thread::panicking() {
                Status::internal("the client panicked")
            } else {
                Status::cancelled("call cancelled")
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use trevrpc::Status;

    use super::Done;
    use crate::testing::runtime;

    #[test]
    fn a_call_whose_task_panics_or_is_aborted_says_so() {
        for (panics, expected) in [
            (true, Status::internal("the client panicked")),
            (false, Status::cancelled("call cancelled")),
        ] {
            let (ended, end) = mpsc::channel();
            let done = Done::new(move |result| ended.send(result.err()).expect("the test waits"));
            let task = runtime().spawn(async move {
                tokio::task::yield_now().await;
                assert!(!panics, "the task of a test");
                std::future::pending::<()>().await;
                drop(done);
            });
            if !panics {
                task.abort();
            }
            let status = end.recv_timeout(Duration::from_secs(30));
            assert_eq!(status.expect("nobody was told"), Some(expected));
        }
    }
}
