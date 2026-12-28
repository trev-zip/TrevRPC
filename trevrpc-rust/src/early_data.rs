//! 0-RTT early data: a client that resumes a session sends calls before the handshake completes,
//! one round trip sooner. Anyone on the path can replay early data, and it is not forward secret,
//! so only the methods the schema opts in may run from it: those with the `early_data` method
//! option, which generated code passes as [`Call::early_data`](crate::client::Call::early_data)
//! and [`RouteOptions::with_early_data`](crate::server::RouteOptions::with_early_data).
//!
//! The server enforces it with its own routes, whatever the client claims: a call whose route
//! does not take early data waits until the handshake of its connection completes. A replayed
//! flight never completes the handshake, since the attacker does not hold the keys, so a replayed
//! call of any other method never runs.

use std::error::Error as StdError;
use std::fmt;
use std::sync::{Arc, OnceLock};

use futures_util::FutureExt as _;

use crate::{Error, Status};

/// Whether `error` failed a stream that the server's rejection of 0-RTT discarded, which the
/// server never saw. Only the connection makes such an error, so a status from the server, whatever
/// it says, is not one. The handshake has completed by then.
pub fn rejected_early(error: &Error) -> bool {
    fn is<E: StdError + PartialEq + 'static>(
        error: &(dyn StdError + Send + Sync + 'static),
        rejected: &E,
    ) -> bool {
        error.downcast_ref::<E>() == Some(rejected)
    }
    let Error::Transport(error) = error else {
        return false;
    };
    is(error.as_ref(), &quinn::ReadError::ZeroRttRejected)
        || is(error.as_ref(), &quinn::WriteError::ZeroRttRejected)
        || is(error.as_ref(), &quinn::StoppedError::ZeroRttRejected)
}

/// The handshake of a QUIC connection that may carry 0-RTT early data, on either end.
///
/// On a server, the calls of routes that do not take early data wait for it. On a client that holds
/// 0-RTT keys, the calls that may not go early do.
///
/// quinn's driver takes in the packets that complete the handshake and marks the connection as
/// authenticated without releasing the connection's lock in between, so asking it is exact: a
/// stream that only the completed handshake let in, such as one a client opened with 1-RTT keys, is
/// never accepted before the handshake shows as completed. A task that waited for the handshake to
/// set a flag could run after such a stream was read (#1203).
#[derive(Clone)]
pub struct Handshake {
    connection: quinn::Connection,
    /// Whether it completed, once it settled, which a later failure of the connection does not
    /// change. A connection that failed before anything asked counts as one whose handshake failed.
    settled: Arc<OnceLock<bool>>,
}

impl Handshake {
    /// Watches the handshake of `connection`, which has 0-RTT or 0.5-RTT keys.
    pub fn new(connection: &quinn::Connection) -> Self {
        Self {
            connection: connection.clone(),
            settled: Arc::new(OnceLock::new()),
        }
    }

    /// Whether the handshake completed, without waiting; `None` while it runs.
    fn now(&self) -> Option<bool> {
        if let Some(&completed) = self.settled.get() {
            return Some(completed);
        }
        self.connection
            .authenticated()
            .now_or_never()
            .map(|authenticated| *self.settled.get_or_init(|| authenticated.is_ok()))
    }

    /// Whether the handshake has neither completed nor failed yet.
    pub fn pending(&self) -> bool {
        self.now().is_none()
    }

    /// Whether the handshake has completed.
    pub fn is_completed(&self) -> bool {
        self.now() == Some(true)
    }

    /// Waits until the handshake completes, and fails when the connection failed first.
    pub async fn completed(&self) -> crate::Result<()> {
        let completed = if let Some(&completed) = self.settled.get() {
            completed
        } else {
            let authenticated = self.connection.authenticated().await;
            *self.settled.get_or_init(|| authenticated.is_ok())
        };
        if completed {
            Ok(())
        } else {
            Err(Error::from(Status::unavailable(
                "transport unavailable: the QUIC handshake failed",
            )))
        }
    }
}

impl fmt::Debug for Handshake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handshake")
            .field("completed", &self.now())
            .finish_non_exhaustive()
    }
}
