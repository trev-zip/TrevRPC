//// What a call travelled over: the same four transports, with the same
//// names, in every TrevRPC runtime. See `handler.transport` for the
//// transport of a server call, `server.CallInfo` for the one hooks see, and
//// `channel.transport` for the one a channel connected over.
////
//// This is not `channel.Transport`, which is the policy a channel is
//// configured with (`Auto`, `Quic` or `Tcp`) before it connects. Import
//// this module qualified: it shares the constructor `Quic` with that type.

pub type Transport {
  /// Native TrevRPC over QUIC.
  Quic
  /// Native TrevRPC over QMux over TLS, a TCP fallback.
  Qmux
  /// WebTransport over HTTP/3.
  WebTransport
  /// QMux over WebSocket, a TCP fallback.
  WebSocket
}

/// The transport's name, as every TrevRPC runtime spells it: `quic`, `qmux`,
/// `webtransport` or `websocket`.
pub fn name(transport: Transport) -> String {
  case transport {
    Quic -> "quic"
    Qmux -> "qmux"
    WebTransport -> "webtransport"
    WebSocket -> "websocket"
  }
}
