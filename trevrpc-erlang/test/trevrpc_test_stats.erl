%% The connection stats a server call reads, for the tests of each
%% transport: a route that answers with them, and what they should hold.
-module(trevrpc_test_stats).

-include_lib("eunit/include/eunit.hrl").

-export([route/0, decode/1, check/2]).

%% A unary route that answers with the stats its call reads, encoded.
route() ->
    #{
        kind => unary,
        handler => fun(_Request, Call) ->
            {ok, term_to_binary(trevrpc_call:connection_stats(Call))}
        end
    }.

%% The stats a response of the route carries.
decode(Response) ->
    binary_to_term(Response).

%% Checks that `Stats`, read by a call over `Transport` on a loopback
%% connection, has exactly the fields the transport reports, and returns it.
check(Stats, Transport) ->
    ?assertEqual(Transport, maps:get(transport, Stats)),
    ?assertEqual(lists:sort([transport | known(Transport)]), lists:sort(maps:keys(Stats))),
    %% The server sent its handshake, through a window.
    _ = [
        ?assertMatch({Key, N} when N > 0, {Key, maps:get(Key, Stats)})
     || Key <- [congestion_window, packets_sent, bytes_sent],
        is_map_key(Key, Stats)
    ],
    Stats.

%% QUIC knows every field, Linux's TCP_INFO no latest RTT, macOS's
%% TCP_CONNECTION_INFO no minimum RTT, and other platforms nothing.
known(Transport) ->
    Counters = [
        smoothed_rtt,
        congestion_window,
        bytes_sent,
        packets_sent,
        bytes_lost,
        packets_lost
    ],
    case {lists:member(Transport, [quic, http3, webtransport]), os:type()} of
        {true, _} -> [min_rtt, latest_rtt, rtt_variation | Counters];
        {false, {unix, linux}} -> [min_rtt, rtt_variation | Counters];
        {false, {unix, darwin}} -> [latest_rtt, rtt_variation | Counters];
        {false, _} -> []
    end.
