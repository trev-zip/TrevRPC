// The exceptions are the getsockopt that reads the kernel's TCP stats in connection_stats, and the
// setsockopt in tcp for Apple's TCP options.
#![deny(unsafe_code)]
#![allow(clippy::missing_errors_doc, clippy::module_name_repetitions)]
// docs.rs builds with nightly and sets docsrs; doc_cfg labels the items that need a feature.
#![cfg_attr(docsrs, feature(doc_cfg))]

//! `TrevRPC`: protobuf RPC over QUIC.
//!
//! Clients speak native QUIC through [`client::Channel`]. A [`server::Server`] serves native QUIC
//! (ALPN [`ALPN`]) and `WebTransport` (`/trevrpc`) from one Quinn endpoint, dispatching on the
//! negotiated ALPN.
//!
//! Streaming methods can set the [`Delivery`] of their messages: [`Delivery::Unreliable`] messages
//! travel in QUIC datagrams where the connection has them. See "Delivery" in the protocol
//! specification (`Protocol-and-Wire-Format.md#delivery`).

extern crate self as trevrpc;

mod admission;
mod bearer;
mod call_completion;
pub mod client;
mod client_certificates;
pub mod codec;
pub mod compression;
mod congestion;
mod connection_metadata;
mod connection_stats;
mod control_message;
pub mod crypto;
mod datagram;
mod delivery;
#[cfg(feature = "dev-certificate")]
mod dev_certificate;
mod early_data;
pub mod error;
pub mod fallback;
mod framed;
pub mod framing;
mod http1;
mod http2;
mod http3;
mod idle;
mod latest;
mod limits;
mod message_flow;
mod message_options;
mod message_stream;
mod message_timing;
mod misdirected;
mod mux;
mod native;
mod networks;
mod priority;
mod proxy_protocol;
#[doc(hidden)]
pub mod qmux;
mod qmux_conn;
mod queue;
mod quic;
mod rate_limit;
mod request_pump;
pub mod response;
mod response_state;
mod resumption;
mod retry_info;
mod serve;
pub mod server;
#[cfg(test)]
mod server_call_lifecycle;
mod server_tls;
mod server_transport;
mod shards;
pub mod status;
pub mod stream;
mod structured_fields;
mod sync;
pub mod tcp;
#[cfg(test)]
mod test_io;
mod transport_error;
mod transport_kind;
pub mod udp;
pub mod varint;
mod wake_gate;
mod websocket;
mod webtransport;
pub mod wire;

/// ALPN protocol identifier for native `TrevRPC` over QUIC.
pub const ALPN: &[u8] = b"trevrpc/1";
/// ALPN protocol identifier for HTTP/3, which carries `WebTransport` and the HTTP fallback.
pub const HTTP3_ALPN: &[u8] = b"h3";
/// Identifier of `TrevRPC` over `QMux` (draft-ietf-quic-qmux-02): the TLS ALPN protocol of `QMux`
/// over TLS and the WebSocket subprotocol of `QMux` over WebSocket.
pub const QMUX_ALPN: &[u8] = b"qmux-02.trevrpc-1";

pub use async_trait::async_trait;
pub use bearer::bearer_metadata;
/// The buffer type of request message bodies, re-exported so that hand-written routes and
/// transports need no `bytes` dependency of their own.
pub use bytes::Bytes;
pub use client_certificates::ClientCertificates;
pub use compression::{CompressMessages, CompressStream, Compression, Dictionary};
pub use congestion::CongestionControl;
pub use connection_stats::ConnectionStats;
pub use delivery::{Delivery, MethodDelivery};
pub use error::{Error, Result};
pub use framing::ResponseFrame;
pub use futures_core::Stream;
pub use message_options::{MessageOptions, SupersedeFilter};
pub use message_timing::MessageTiming;
pub use priority::Priority;
pub use response::ResponseEnvelope;
pub use server_tls::ServerTlsConfig;
pub use status::{Code, Detail, Status};
pub use stream::BoxStream;
pub use transport_kind::TransportKind;
pub use wire::{
    ConnectionMetadata, Metadata, RpcAnswer, RpcHeaders, RpcKind, RpcPriority, RpcRequest,
    RpcStatus,
};
