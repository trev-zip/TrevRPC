-module(trevrpc_bench_baseline_chatterbox_tests).
-moduledoc """
The regression tests of chatterbox-rollback.patch and chatterbox-send-lock.patch:
a send that overdraws the connection's send window rolls the stream back to its
body queued once, senders sharing a connection deliver every stream's bytes
whole and in order, and a sender killed while it holds the send lock does not
block the others.
""".

-include_lib("eunit/include/eunit.hrl").

%% Concurrent senders overdraw the connection's send window, and a send that
%% finds it overdrawn rolls its stream back; with the window already
%% negative, one send in this process does the same.
rollback_queues_the_body_once_test() ->
    Streams = chatterbox_h2_stream_set:new(client, {gen_tcp, undefined}, undefined, [], false),
    {_Pid, Id, _} = chatterbox_h2_stream_set:new_stream(next, self(), undefined, [], Streams),
    chatterbox_h2_stream_set:set_socket_send_window_size(-1, Streams),
    ok = chatterbox_h2_connection:send_body(Streams, Id, <<"body">>, [{send_end_stream, false}]),
    ?assertEqual(
        <<"body">>,
        chatterbox_h2_stream_set:queued_data(chatterbox_h2_stream_set:get(Id, Streams))
    ),
    ?assertEqual(-1, chatterbox_h2_stream_set:socket_send_window_size(Streams)).

-define(STREAMS, 64).
-define(MESSAGES, 100).
-define(MESSAGE_SIZE, 490).
-define(HEADERS, [
    {<<":method">>, <<"POST">>},
    {<<":path">>, <<"/chatterbox">>},
    {<<":scheme">>, <<"http">>},
    {<<":authority">>, <<"localhost">>}
]).

%% A sender killed while it holds the send lock, as the benchmark kills a
%% worker still running after its deadline, leaves the lock naming it, and
%% the next sender takes the lock over instead of waiting forever. The lock
%% word is written here as chatterbox-send-lock.patch writes it: the stream
%% set's eighth atomic, the dead pid's number and serial plus one.
a_dead_holder_does_not_block_sends_test() ->
    Streams = chatterbox_h2_stream_set:new(client, {gen_tcp, undefined}, undefined, [], false),
    {_Pid, Id, _} = chatterbox_h2_stream_set:new_stream(next, self(), undefined, [], Streams),
    chatterbox_h2_stream_set:set_socket_send_window_size(65535, Streams),
    {Dead, Monitor} = spawn_monitor(fun() -> ok end),
    receive
        {'DOWN', Monitor, process, Dead, _} -> ok
    end,
    {ok, [Number, Serial], ""} = io_lib:fread("<0.~d.~d>", pid_to_list(Dead)),
    atomics:put(element(3, Streams), 8, ((Number bsl 32) bor Serial) + 1),
    ok = chatterbox_h2_connection:send_body(Streams, Id, <<"body">>, [{send_end_stream, false}]),
    ?assertEqual(
        done, chatterbox_h2_stream_set:queued_data(chatterbox_h2_stream_set:get(Id, Streams))
    ).

%% How many times senders_share_a_connection_in_order_test_ runs the scenario: on one
%% core, one run without the lock came out whole 6 times in 10, so ten runs
%% all come out whole without it less than once in 100.
-define(ROUNDS, 10).

%% 64 streams each send 100 messages over one connection whose 65535-byte
%% window they exhaust many times over. The peer, which reads the DATA frames
%% off a loopback socket, grants the window back as chatterbox's own reader
%% does: the connection's with a pass over the streams, a stream's with a send
%% on that stream. Without the lock, the senders' frames reached a stream's
%% process in a different order than they took them from the stream, and a
%% rollback restored a stream another sender had since changed, so messages
%% arrived reordered, repeated or not at all.
senders_share_a_connection_in_order_test_() ->
    {timeout, 600, fun() -> lists:foreach(fun run_round/1, lists:seq(1, ?ROUNDS)) end}.

run_round(Round) ->
    {ok, Listener} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listener),
    {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}]),
    {ok, Server} = gen_tcp:accept(Listener),
    ok = gen_tcp:close(Listener),
    Streams = chatterbox_h2_stream_set:new(client, {gen_tcp, Client}, undefined, [], false),
    chatterbox_h2_stream_set:set_socket_send_window_size(65535, Streams),
    Ids = [
        begin
            {_Pid, Id, _} = chatterbox_h2_stream_set:new_stream(
                next, self(), undefined, [], Streams
            ),
            ok = chatterbox_h2_connection:send_headers(Streams, Id, ?HEADERS),
            Id
        end
     || _ <- lists:seq(1, ?STREAMS)
    ],
    Self = self(),
    Peer = spawn_link(fun() -> peer(Server, Streams, Self, ?STREAMS * ?MESSAGES * ?MESSAGE_SIZE) end),
    [
        spawn_link(fun() ->
            [
                ok = chatterbox_h2_connection:send_body(
                    Streams, Id, message(Id, N), [{send_end_stream, false}]
                )
             || N <- lists:seq(1, ?MESSAGES)
            ]
        end)
     || Id <- Ids
    ],
    %% The peer answers once every byte arrived or nothing arrived for 10 s.
    Received =
        receive
            {Peer, Result} -> Result
        after 60000 -> error({round, Round, peer_did_not_answer})
        end,
    ok = gen_tcp:close(Client),
    ok = gen_tcp:close(Server),
    ?assertEqual(
        {round, Round, []},
        {round, Round, [
            {Id, damage(maps:get(Id, Received, <<>>))}
         || Id <- Ids, maps:get(Id, Received, <<>>) =/= expected(Id)
        ]}
    ).

%% The message N of stream Id: both numbers, then filler.
message(Id, N) ->
    <<Id:32, N:32, (binary:copy(<<(N rem 251)>>, ?MESSAGE_SIZE - 8))/binary>>.

expected(Id) ->
    iolist_to_binary([message(Id, N) || N <- lists:seq(1, ?MESSAGES)]).

%% What differs in the bytes a stream received, as its messages' numbers.
damage(Bytes) ->
    Numbers = [N || <<_:32, N:32, _:(?MESSAGE_SIZE - 8)/binary>> <= Bytes],
    #{
        messages => length(Numbers),
        partial => byte_size(Bytes) rem ?MESSAGE_SIZE,
        numbers => Numbers
    }.

%% Reads DATA frames from the socket until Total bytes of them have arrived, or
%% nothing arrives for ten seconds, and sends Parent each stream's bytes.
peer(Socket, Streams, Parent, Total) ->
    Parent ! {self(), peer(Socket, Streams, Total, #{}, 0)}.

peer(_Socket, _Streams, Total, Received, Total) ->
    maps:map(fun(_Id, Chunks) -> iolist_to_binary(lists:reverse(Chunks)) end, Received);
peer(Socket, Streams, Total, Received, Count) ->
    case gen_tcp:recv(Socket, 9, 10000) of
        {ok, <<Length:24, Type, _Flags, _:1, Id:31>>} ->
            {ok, Payload} = gen_tcp:recv(Socket, Length, 10000),
            case Type of
                0 ->
                    grant(Streams, Id, Length),
                    peer(
                        Socket,
                        Streams,
                        Total,
                        maps:update_with(
                            Id, fun(Chunks) -> [Payload | Chunks] end, [Payload], Received
                        ),
                        Count + Length
                    );
                _Headers ->
                    peer(Socket, Streams, Total, Received, Count)
            end;
        {error, _} ->
            maps:map(fun(_Id, Chunks) -> iolist_to_binary(lists:reverse(Chunks)) end, Received)
    end.

%% The WINDOW_UPDATEs for Length bytes of stream Id's DATA, as the connection's
%% reader handles them.
grant(Streams, Id, Length) ->
    chatterbox_h2_stream_set:increment_socket_send_window(Length, Streams),
    spawn(fun() -> chatterbox_h2_stream_set:send_all_we_can(Streams) end),
    chatterbox_h2_stream_set:send_what_we_can(
        Id,
        fun(Stream) -> chatterbox_h2_stream_set:increment_send_window_size(Length, Stream) end,
        Streams
    ).
