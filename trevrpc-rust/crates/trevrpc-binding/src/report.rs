//! What a server reports of its calls to the other language: that each started, and how it finished.
//!
//! The reports wait until the other language takes them, and one that is slower than its server's
//! calls come must not have them pile up without end: the server refuses calls faster than any
//! language hears of it. So only so many reports wait, and the calls that would add to them are not
//! reported, but counted. A call whose start was reported always has its end reported too, so that
//! whoever counts the calls that run is not wrong forever.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use trevrpc::server::{Metrics, RpcFinished, RpcStarted, Server};
use trevrpc::{Code, RpcKind, Status, TransportKind};

use crate::lock;

/// How many reports wait at most, besides the ends of the calls whose starts were reported.
const MOST: usize = 16 * 1024;

/// The most bytes of the path of a method that the server does not have, and of a status message.
/// Clients choose the former, which can also be part of the latter.
const MOST_PATH: usize = 256;
const MOST_MESSAGE: usize = 1024;

/// How long a server that stopped waits for the reports of calls that it had to abort.
const TIMEOUT: Duration = Duration::from_secs(1);

/// Which reports the other language wants. The others cost nothing.
#[derive(Clone, Copy, Debug)]
pub struct Reported {
    pub starts: bool,
    pub ends: bool,
}

/// What is reported of a call.
#[derive(Debug)]
pub struct Report {
    /// The number of the call, the same in both of its reports.
    pub call: u64,
    /// The path of the method, empty if the call named none.
    pub path: String,
    /// Whether the server has the method. Otherwise a client made up the path, of which this has the
    /// beginning.
    pub registered: bool,
    pub kind: Option<RpcKind>,
    pub transport: Option<TransportKind>,
    pub address: Option<SocketAddr>,
    pub request_size: usize,
    /// How the call ended, or none of one that started.
    pub end: Option<End>,
    /// What it waits in, until it is taken.
    backlog: Arc<Backlog>,
}

/// How a call ended.
#[derive(Debug)]
pub struct End {
    pub response_size: usize,
    pub elapsed: Duration,
    pub code: Code,
    /// The beginning of the message of the status, as the server knows it: that of an internal error
    /// is not the one that the client got.
    pub message: String,
}

impl Report {
    /// Makes room for another report, as the other language takes this one, and returns how many calls
    /// were not reported so far.
    #[must_use]
    pub fn taken(&self) -> u64 {
        let mut waiting = lock(&self.backlog.0);
        waiting.reports = waiting.reports.saturating_sub(1);
        waiting.unreported
    }
}

/// The reports that nobody took yet.
#[derive(Debug, Default)]
struct Backlog(Mutex<Waiting>);

#[derive(Debug, Default)]
struct Waiting {
    reports: usize,
    /// How many calls were not reported so far.
    unreported: u64,
    /// Those of them that run, if starts are reported.
    running: HashSet<u64>,
}

impl Waiting {
    /// Counts another report that waits, or another call that is not reported, for want of room.
    const fn admit(&mut self) -> bool {
        let has_room = self.reports < MOST;
        if has_room {
            self.reports = self.reports.saturating_add(1);
        } else {
            self.unreported = self.unreported.saturating_add(1);
        }
        has_room
    }
}

struct Reporter<F> {
    reported: Reported,
    report: F,
    backlog: Arc<Backlog>,
    /// How many calls run, reported or not.
    running: watch::Sender<usize>,
}

/// Knows when a server reported the last of its calls.
#[derive(Clone, Debug)]
pub struct ReportedCalls(watch::Receiver<usize>);

impl ReportedCalls {
    /// Waits until no call runs whose end is still to be reported, for a second at the most. A server
    /// that stopped has ended every call, but those that it aborted say so from tasks of their own.
    pub async fn ended(&mut self) {
        self.ended_within(TIMEOUT).await;
    }

    async fn ended_within(&mut self, timeout: Duration) {
        let ended = self.0.wait_for(|&running| running == 0);
        let _ = tokio::time::timeout(timeout, ended).await;
    }
}

impl<F> Reporter<F> {
    /// Whether the start of a call is reported.
    fn starts(&self, call: u64) -> bool {
        if !self.reported.starts {
            return false;
        }
        let mut waiting = lock(&self.backlog.0);
        let admitted = waiting.admit();
        if !admitted && self.reported.ends {
            waiting.running.insert(call);
        }
        admitted
    }

    /// Whether the end of a call is reported: if its start was, or if there is room without that.
    fn ends(&self, call: u64) -> bool {
        if !self.reported.ends {
            return false;
        }
        let mut waiting = lock(&self.backlog.0);
        if !self.reported.starts {
            return waiting.admit();
        }
        if waiting.running.remove(&call) {
            return false;
        }
        waiting.reports = waiting.reports.saturating_add(1);
        true
    }
}

impl<F: Fn(Report) + Send + Sync + 'static> Metrics for Reporter<F> {
    fn rpc_started(&self, event: &RpcStarted) {
        self.running
            .send_modify(|running| *running = running.saturating_add(1));
        if self.starts(event.call) {
            (self.report)(Report {
                call: event.call,
                path: path(&event.service, &event.method, event.registered),
                registered: event.registered,
                kind: event.kind,
                transport: event.transport,
                address: event.remote_addr,
                request_size: event.request_body_len,
                end: None,
                backlog: Arc::clone(&self.backlog),
            });
        }
    }

    fn rpc_finished(&self, event: &RpcFinished) {
        if self.ends(event.call) {
            let message = event.error.as_ref().map_or("", Status::message);
            (self.report)(Report {
                call: event.call,
                path: path(&event.service, &event.method, event.registered),
                registered: event.registered,
                kind: event.kind,
                transport: event.transport,
                address: event.remote_addr,
                request_size: event.request_body_len,
                end: Some(End {
                    response_size: event.response_body_len,
                    elapsed: event.elapsed,
                    code: event.code,
                    message: cut(message, MOST_MESSAGE).to_owned(),
                }),
                backlog: Arc::clone(&self.backlog),
            });
        }
        self.running
            .send_modify(|running| *running = running.saturating_sub(1));
    }
}

/// The path of a method as a call named it, empty if it named none.
fn path(service: &str, method: &str, registered: bool) -> String {
    if service.is_empty() {
        return String::new();
    }
    let mut path = format!("/{service}/{method}");
    if !registered {
        path.truncate(cut(&path, MOST_PATH).len());
    }
    path
}

/// As much of `text` as fits, in whole characters.
fn cut(text: &str, most: usize) -> &str {
    text.get(..text.floor_char_boundary(most))
        .unwrap_or_default()
}

/// Has `server` report its calls to `report`, which queues them for the other language: it runs on
/// the task of the call. Whoever takes one from the queue says so with [`Report::taken`].
pub fn report_calls(
    server: &mut Server,
    reported: Reported,
    report: impl Fn(Report) + Send + Sync + 'static,
) -> ReportedCalls {
    let (running, calls) = watch::channel(0);
    if reported.starts || reported.ends {
        server.set_metrics(Reporter {
            reported,
            report,
            backlog: Arc::default(),
            running,
        });
    }
    ReportedCalls(calls)
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use bytes::Bytes;
    use trevrpc::RpcRequest;

    use super::*;
    use crate::testing::runtime;

    const KNOWN: &str = "/s/Known";
    const BOTH: Reported = Reported {
        starts: true,
        ends: true,
    };

    fn started(call: u64) -> RpcStarted {
        RpcStarted {
            call,
            service: "s".to_owned(),
            method: "Known".to_owned(),
            kind: Some(RpcKind::Unary),
            remote_addr: None,
            request_body_len: 0,
            registered: true,
            transport: None,
        }
    }

    fn finished(call: u64) -> RpcFinished {
        RpcFinished {
            call,
            service: "s".to_owned(),
            method: "Known".to_owned(),
            kind: Some(RpcKind::Unary),
            remote_addr: None,
            request_body_len: 0,
            response_body_len: 0,
            code: Code::Ok,
            elapsed: Duration::ZERO,
            error: None,
            registered: true,
            transport: None,
        }
    }

    fn reporter(wanted: Reported) -> (impl Metrics, Arc<Backlog>, mpsc::Receiver<Report>) {
        let (reports, received) = mpsc::channel();
        let backlog = Arc::<Backlog>::default();
        let reporter = Reporter {
            reported: wanted,
            report: move |report| reports.send(report).expect("a receiver"),
            backlog: Arc::clone(&backlog),
            running: watch::Sender::new(0),
        };
        (reporter, backlog, received)
    }

    /// The calls of the reports that wait, whether each is an end, and how many calls were not
    /// reported when it was taken.
    fn take(reports: &mpsc::Receiver<Report>, most: usize) -> Vec<(u64, bool, u64)> {
        let reports = reports.try_iter().take(most);
        reports
            .map(|report| (report.call, report.end.is_some(), report.taken()))
            .collect()
    }

    fn most() -> u64 {
        u64::try_from(MOST).expect("a number")
    }

    #[test]
    fn reports_that_nobody_takes_do_not_pile_up() {
        let (reporter, backlog, reports) = reporter(BOTH);
        for call in 0..most() * 2 {
            reporter.rpc_started(&started(call));
        }
        // Half of them were not reported, nor are their ends. The others' always are.
        for call in 0..most() * 2 {
            reporter.rpc_finished(&finished(call));
        }
        assert!(lock(&backlog.0).running.is_empty());
        let starts = (0..most()).map(|call| (call, false, most()));
        let ends = (0..most()).map(|call| (call, true, most()));
        assert!(
            take(&reports, usize::MAX)
                .into_iter()
                .eq(starts.chain(ends))
        );
        assert_eq!(lock(&backlog.0).reports, 0);
    }

    #[test]
    fn calls_are_reported_again_once_there_is_room() {
        let (reporter, _, reports) = reporter(BOTH);
        for call in 0..=most() {
            reporter.rpc_started(&started(call));
        }
        assert_eq!(take(&reports, 1), [(0, false, 1)]);
        reporter.rpc_started(&started(most() + 1));
        reporter.rpc_started(&started(most() + 2));
        // Whoever takes any hears of all that were left out.
        let expected = (1..most()).chain([most() + 1]).map(|call| (call, false, 2));
        assert!(take(&reports, usize::MAX).into_iter().eq(expected));
    }

    #[test]
    fn only_the_reports_that_are_wanted_are_made() {
        let ends = Reported {
            starts: false,
            ends: true,
        };
        let (reporter, backlog, reports) = self::reporter(ends);
        for call in 0..=most() {
            reporter.rpc_started(&started(call));
            reporter.rpc_finished(&finished(call));
        }
        let expected = (0..most()).map(|call| (call, true, 1));
        assert!(take(&reports, usize::MAX).into_iter().eq(expected));
        assert!(lock(&backlog.0).running.is_empty());

        let starts = Reported {
            starts: true,
            ends: false,
        };
        let (reporter, backlog, reports) = self::reporter(starts);
        for call in 0..=most() {
            reporter.rpc_started(&started(call));
            reporter.rpc_finished(&finished(call));
        }
        let expected = (0..most()).map(|call| (call, false, 1));
        assert!(take(&reports, usize::MAX).into_iter().eq(expected));
        assert!(lock(&backlog.0).running.is_empty());
    }

    #[test]
    fn a_server_waits_for_the_last_report() {
        const WAIT: Duration = Duration::from_secs(10);
        let (sender, received) = mpsc::channel();
        let (starts, started) = mpsc::channel();
        let mut server = Server::new();
        let mut reports = report_calls(&mut server, BOTH, move |report| {
            let _ = if report.end.is_some() {
                sender.send(report.call)
            } else {
                starts.send(report.call)
            };
        });
        server.route(KNOWN, |_: Bytes| std::future::pending());
        let runtime = runtime();
        // Nothing runs yet.
        runtime.block_on(reports.ended_within(Duration::MAX));
        let call = runtime.spawn(async move {
            let request = RpcRequest::new(KNOWN);
            server.handle_request(request, Bytes::new()).await
        });
        let id = started.recv_timeout(WAIT).expect("a start");
        runtime.block_on(reports.ended_within(Duration::from_millis(1)));
        assert!(received.try_recv().is_err());

        // It ends on a task that nobody joins.
        call.abort();
        runtime.block_on(reports.ended_within(WAIT));
        assert_eq!(received.try_recv(), Ok(id));
    }

    #[test]
    fn clients_do_not_choose_how_much_waits() {
        let (sender, reports) = mpsc::channel();
        let mut server = Server::new();
        let _reports = report_calls(&mut server, BOTH, move |report| {
            sender.send(report).expect("a receiver");
        });
        server.route(KNOWN, |body: Bytes| async move { Ok(body.to_vec()) });
        let call = |path: &str| {
            let request = RpcRequest::new(path);
            let _ = runtime().block_on(server.handle_request(request, Bytes::from_static(b"four")));
            let reports: Vec<_> = reports.try_iter().collect();
            let [started, finished] = <[_; 2]>::try_from(reports).expect("a start and an end");
            assert!(started.end.is_none());
            assert_eq!(started.call, finished.call);
            assert_eq!(started.path, finished.path);
            assert_eq!(started.registered, finished.registered);
            assert_eq!((started.request_size, finished.request_size), (4, 4));
            let end = finished.end.expect("an end");
            (finished.path, finished.registered, end)
        };
        let (path, registered, end) = call(KNOWN);
        assert_eq!((path.as_str(), registered), (KNOWN, true));
        assert_eq!((end.code, end.response_size), (Code::Ok, 4));

        // Cut between characters.
        let (path, registered, end) = call(&format!("/s/{}", "ü".repeat(100_000)));
        assert!(!registered && path.starts_with("/s/ü"));
        assert!((MOST_PATH - 1..=MOST_PATH).contains(&path.len()));
        assert_eq!(end.code, Code::Unimplemented);
        assert!((MOST_MESSAGE - 1..=MOST_MESSAGE).contains(&end.message.len()));

        // One that names no method.
        let (path, registered, end) = call(&"x".repeat(100_000));
        assert_eq!((path.as_str(), registered), ("", false));
        assert_eq!(end.code, Code::InvalidArgument);
        assert_eq!(end.message.len(), MOST_MESSAGE);
    }
}
