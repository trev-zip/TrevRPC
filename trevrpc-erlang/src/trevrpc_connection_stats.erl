-module(trevrpc_connection_stats).
-moduledoc """
The stats of a connection, as this end sees them: its round-trip time,
congestion window, and what this end sent and lost.
`trevrpc_call:connection_stats/1` reads them for the connection a server
call runs on, and `trevrpc_channel:connection_stats/1` for a channel's
current connection. Every runtime reports the same fields (see the
wiki's Connection Stats section).

Native QUIC, HTTP/3 and WebTransport connections have every field. The TCP
fallbacks (QMux over TLS, HTTP/2 and QMux over WebSocket) read the kernel's `TCP_INFO` on Linux, which has every
field but the latest RTT, and `TCP_CONNECTION_INFO` on macOS, which has every
field but the minimum RTT, in whole milliseconds; elsewhere, and once their
socket has closed, they report only the transport.

A read takes a few counters, or one getsockopt over TCP, so it is cheap
enough for every message.
""".

-export([decode/1]).

-export_type([stats/0]).

%% A snapshot of the stats. RTTs are in microseconds. A field the
%% transport does not know is missing.
-type stats() :: #{
    %% The transport of the connection, as `trevrpc_call:transport/1` or
    %% `trevrpc_channel:transport/1`.
    transport := trevrpc:transport(),
    %% The smoothed round-trip time (RFC 9002, Section 5.3; on TCP, the
    %% kernel's srtt).
    smoothed_rtt => non_neg_integer(),
    %% The smallest round-trip time seen on the connection's path.
    min_rtt => non_neg_integer(),
    %% The most recent round-trip time sample.
    latest_rtt => non_neg_integer(),
    %% The variation of the round-trip time samples (rttvar).
    rtt_variation => non_neg_integer(),
    %% This end's congestion window toward the peer, in bytes: how much it
    %% may have in flight.
    congestion_window => non_neg_integer(),
    %% The bytes this end sent on the connection, retransmissions
    %% included: TCP payload bytes.
    bytes_sent => non_neg_integer(),
    %% The QUIC packets or TCP segments this end sent, lost ones
    %% included.
    packets_sent => non_neg_integer(),
    %% The bytes sent that were declared lost: on TCP, the bytes
    %% retransmitted, spurious retransmissions included.
    bytes_lost => non_neg_integer(),
    %% The packets sent that were declared lost: on TCP, the segments
    %% retransmitted, spurious retransmissions included.
    packets_lost => non_neg_integer()
}.

-define(FIELDS, [
    smoothed_rtt,
    min_rtt,
    latest_rtt,
    rtt_variation,
    congestion_window,
    bytes_sent,
    packets_sent,
    bytes_lost,
    packets_lost
]).

%% The stats as the runtime gives them.
-doc false.
-spec decode({trevrpc:transport(), [non_neg_integer() | undefined]}) -> stats().
decode({Transport, Values}) ->
    maps:from_list([
        {transport, Transport}
        | [{Field, Value} || {Field, Value} <- lists:zip(?FIELDS, Values), Value =/= undefined]
    ]).
