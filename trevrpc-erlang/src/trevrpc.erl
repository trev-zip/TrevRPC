-module(trevrpc).
-moduledoc """
TrevRPC protocol identifiers and defaults shared by every transport.

See the wiki's Protocol and Wire Format page for what each identifier
names.
""".

-export([
    alpn/0,
    qmux_alpn/0,
    http3_alpn/0,
    webtransport_protocol/0,
    default_max_frame_size/0
]).

-export_type([transport/0]).

%% What a call travelled over, the same four names in every TrevRPC runtime:
%% `quic` (native TrevRPC over QUIC), `qmux` (native TrevRPC over QMux over
%% TLS), `webtransport` (WebTransport over HTTP/3) and `websocket` (QMux over
%% WebSocket). `qmux` and `websocket` are the TCP fallbacks; `quic` and
%% `webtransport` travel over UDP. See
%% `trevrpc_call:transport/1`, `transport` in `t:trevrpc_server:call_info/0` and `trevrpc_channel:transport/1`.
-type transport() :: quic | qmux | webtransport | websocket.

-doc "The TLS ALPN of native TrevRPC over QUIC, wire version 1.".
-spec alpn() -> binary().
alpn() -> <<"trevrpc/1">>.

-doc """
The TLS ALPN of TrevRPC over QMux over TLS, and the WebSocket
subprotocol of TrevRPC over QMux over WebSocket.
""".
-spec qmux_alpn() -> binary().
qmux_alpn() -> <<"qmux-02.trevrpc-1">>.

-doc "The TLS ALPN of HTTP/3, which WebTransport and the HTTP fallback use.".
-spec http3_alpn() -> binary().
http3_alpn() -> <<"h3">>.

-doc "The WebTransport protocol (WT-Protocol) of wire version 1.".
-spec webtransport_protocol() -> binary().
webtransport_protocol() -> <<"trevrpc-1">>.

-doc "The default limit on a frame's payload, 4 MiB.".
-spec default_max_frame_size() -> pos_integer().
default_max_frame_size() -> 4194304.
