//! The integration tests of the trevrpc crate, built as one test binary: each file is a module, so
//! the tests link once and run in one process instead of one binary per file.

#[allow(dead_code)]
#[path = "../examples/shared/greeter.rs"]
mod greeter;
#[macro_use]
mod support;

mod acme;
mod call_termination;
mod channel;
mod client_certificates;
mod compression;
mod connection_stats;
mod datagrams;
mod early_data;
mod message_streams;
mod message_timing;
#[cfg(target_os = "linux")]
mod multipath;
mod priority;
mod quinn_integration;
mod rate_limit;
mod remote_addr;
mod resumption;
mod session_admission;
mod tcp_integration;
mod transport;
