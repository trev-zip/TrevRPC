%% What the message stream tests share: the signal that a sender waits for the
%% peer's stream credit, and that it, or its connection, waits for credit that
%% the peer holds back, a reader of the streams a raw peer sends, which
%% returns their credit, and a stand-in for the erlang_quic connection of the
%% receiving side, which tells the test what the router and the reader do to
%% the streams, and a raw QUIC server for a channel to call, which sends what
%% the Erlang server never does.
-module(trevrpc_test_message_streams).

-export([trace_credit_requests/0, await_credit_request/0, stop_credit_requests/1]).
-export([tracing_credit/1, await_streams_held/1, await_bytes_held/1]).
-export([read_streams/3, with_peer/3, request_and_rest/2]).
-export([conn/0, consumed/1, stopped/1, credit_returned/0, held/0, nothing_else/0]).

%% Tells the calling process, as the senders of message streams the processes
%% it starts, and the processes they start, ask for stream credit that the
%% peer has not granted, that they do (see
%% trevrpc_message_stream_sender:ask_credit/2).
-spec trace_credit_requests() -> {module(), atom(), arity()}.
trace_credit_requests() ->
    Ask = {trevrpc_message_stream_sender, ask_credit, 2},
    {module, _} = code:ensure_loaded(trevrpc_message_stream_sender),
    1 = erlang:trace_pattern(Ask, true, [local]),
    _ = erlang:trace(new_processes, true, [call, {tracer, self()}]),
    Ask.

-spec await_credit_request() -> ok.
await_credit_request() ->
    receive
        {trace, _Sender, call, {trevrpc_message_stream_sender, ask_credit, _}} -> ok
    after 10000 ->
        erlang:error(no_credit_request)
    end.

-spec stop_credit_requests({module(), atom(), arity()}) -> ok.
stop_credit_requests(Ask) ->
    _ = erlang:trace(new_processes, false, [call]),
    _ = erlang:trace_pattern(Ask, false, [local]),
    ok.

%% Runs `Fun()` with the calling process told of what `await_streams_held/1`
%% and `await_bytes_held/1` wait for, in every process: the writers that a
%% router has wait for stream credit, the connections that are to hold back
%% credit, and the MAX_DATA frames that connections send.
-spec tracing_credit(fun(() -> Result)) -> Result when Result :: term().
tracing_credit(Fun) ->
    Patterns = [
        {
            {trevrpc_message_streams, await_credit, 5},
            ['_', '_', '$1', '$2', '_'],
            {{waits, '$1', '$2'}}
        },
        {{quic, hold_credit, 2}, ['$1', '_'], {{holds, '$1'}}},
        {{quic_connection, send_frame, 2}, [{max_data, '$1'}, '_'], {{max_data, '$1'}}}
    ],
    _ = [
        begin
            {module, _} = code:ensure_loaded(Module),
            1 = erlang:trace_pattern(Function, [{Args, [], [{message, Told}]}], [local])
        end
     || {{Module, _, _} = Function, Args, Told} <- Patterns
    ],
    %% The arguments, a connection's state among them, stay out of the messages.
    _ = erlang:trace(all, true, [call, arity, {tracer, self()}]),
    try
        Fun()
    after
        _ = erlang:trace(all, false, [call, arity]),
        _ = [erlang:trace_pattern(Function, false, [local]) || {Function, _, _} <- Patterns],
        flush_traces()
    end.

flush_traces() ->
    ok = traces_delivered(all),
    drop_traces().

drop_traces() ->
    receive
        {trace, _, call, _, _} -> drop_traces()
    after 0 -> ok
    end.

%% Every trace message `Tracee` caused so far is in the mailbox once this
%% returns.
traces_delivered(Tracee) ->
    Delivered = erlang:trace_delivered(Tracee),
    receive
        {trace_delivered, Tracee, Delivered} -> ok
    end.

%% Waits until a sender of message streams is out of stream credit and its peer
%% holds back more. A refusal alone does not say so: a sender that is faster
%% than its peer is refused too, and the credit is on its way. But what the
%% peer granted for the streams it received comes before the answer of a call
%% that `RoundTrip()` makes after them on the same connection, and raises the
%% epoch of the sender's flow. Credit that keeps coming, as it does if nothing is
%% held back, ends in an error once the sender has sent everything.
-spec await_streams_held(fun(() -> term())) -> ok.
await_streams_held(RoundTrip) ->
    receive
        {trace, _Router, call, _, {waits, Credit, Epoch}} ->
            Granted = fun() -> trevrpc_datagram_flows:uni_epoch(Credit) > Epoch end,
            case Granted() orelse granted_after(RoundTrip, Granted) of
                true -> await_streams_held(RoundTrip);
                false -> ok
            end
    after 10000 ->
        erlang:error(no_streams_held)
    end.

granted_after(RoundTrip, Granted) ->
    _ = RoundTrip(),
    Granted().

%% Waits until the first connection that held back credit since
%% `tracing_credit/1`, whose window is `Window` bytes and which is new since then
%% too, received all the bytes it granted its peer and grants no more. It
%% decides that as it receives the bytes: if nothing is held back, it grants
%% more once less than half the window is left, long before the last of them.
-spec await_bytes_held(pos_integer()) -> ok.
await_bytes_held(Window) ->
    receive
        {trace, _Router, call, _, {holds, Conn}} -> await_bytes_held(Conn, Window, 1000)
    after 10000 ->
        erlang:error(no_bytes_held)
    end.

await_bytes_held(_Conn, _Limit, 0) ->
    erlang:error(no_bytes_held);
await_bytes_held(Conn, Limit, Tries) ->
    {ok, #{data_received := Received}} = quic:get_stats(Conn),
    ok = traces_delivered(Conn),
    case granted_bytes(Conn, Limit) of
        Granted when Received >= Granted ->
            ok;
        Granted ->
            timer:sleep(10),
            await_bytes_held(Conn, Granted, Tries - 1)
    end.

%% The limit of the last MAX_DATA that `Conn` sent, if any since `Limit`.
granted_bytes(Conn, Limit) ->
    receive
        {trace, Conn, call, _, {max_data, More}} -> granted_bytes(Conn, max(Limit, More))
    after 0 -> Limit
    end.

%% Reads the message streams that come on connection `Conn`, returning each
%% one's credit as it comes, until `Count` ended: what each carried, decoded
%% with frames of up to `MaxFrameSize` bytes.
-spec read_streams(pid(), non_neg_integer(), pos_integer()) -> [term()].
read_streams(Conn, Count, MaxFrameSize) ->
    read_streams(Conn, Count, MaxFrameSize, #{}, []).

read_streams(_Conn, Count, _MaxFrameSize, _Open, Done) when length(Done) =:= Count ->
    Done;
read_streams(Conn, Count, MaxFrameSize, Open, Done) ->
    receive
        {quic, Conn, {stream_data, Uni, Bin, Fin}} when Uni band 2 =/= 0 ->
            _ = quic:consume(Conn, Uni, byte_size(Bin)),
            Whole = <<(maps:get(Uni, Open, <<>>))/binary, Bin/binary>>,
            case Fin of
                true ->
                    Message = trevrpc_message_stream:decode(Whole, MaxFrameSize),
                    read_streams(Conn, Count, MaxFrameSize, maps:remove(Uni, Open), [
                        Message | Done
                    ]);
                false ->
                    read_streams(Conn, Count, MaxFrameSize, Open#{Uni => Whole}, Done)
            end
    after 10000 ->
        erlang:error({streams_stuck, Done})
    end.

%% Runs `Fun(Channel, ServerConnection)` against a raw QUIC server, whose
%% connection's events come to the calling process, with frames of up to
%% `MaxFrame` bytes. `ServerOptions` are for the server's QUIC listener; its
%% streams earn credit as the test consumes them.
-spec with_peer(pos_integer(), map(), fun((pid(), pid()) -> Result)) -> Result when
    Result :: term().
with_peer(MaxFrame, ServerOptions, Fun) ->
    {ok, _} = application:ensure_all_started(quic),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    Self = self(),
    Name = list_to_atom(
        "trevrpc_message_stream_peer_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    Opts = trevrpc_quic:transport_opts(MaxFrame, 64, 30000),
    {ok, _} = quic:start_server(
        Name,
        0,
        maps:merge(Opts, ServerOptions#{
            cert => Cert,
            key => Key,
            connection_handler => fun(Conn) ->
                %% The peer's streams earn credit as the test consumes them.
                ok = trevrpc_transport:hold_streams({quic, Conn}),
                Self ! {server_conn, Conn},
                {ok, Self}
            end
        })
    ),
    {ok, Port} = quic:get_server_port(Name),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => quic,
        server_name => "localhost",
        cacerts => CaCerts,
        max_frame_size => MaxFrame
    }),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        Conn =
            receive
                {server_conn, ServerConn} -> ServerConn
            after 10000 -> erlang:error(no_server_connection)
            end,
        Fun(Channel, Conn)
    after
        trevrpc_channel:close(Channel),
        _ = quic:stop_server(Name),
        logger:set_primary_config(level, notice)
    end.

%% The call's REQUEST on the server's side, the stream it came on, and the
%% frames that came with the REQUEST.
-spec request_and_rest(pid(), pos_integer()) -> {non_neg_integer(), map(), [term()]}.
request_and_rest(Conn, MaxFrame) ->
    receive
        {quic, Conn, {stream_opened, _}} ->
            request_and_rest(Conn, MaxFrame);
        {quic, Conn, {stream_data, Id, Bin, _Fin}} ->
            {ok, [{request, Payload} | Rest], _} = trevrpc_frame:feed(
                Bin, trevrpc_frame:reader(MaxFrame)
            ),
            {ok, Request} = trevrpc_wire:decode_request(Payload),
            {Id, Request, Rest}
    after 10000 ->
        erlang:error(no_request)
    end.

%% A stand-in for a connection that answers the calls the receiving side
%% makes, telling the calling process of each: `{consume, Id, Bytes}`,
%% `{stop_sending, Id, Code}`, `{flow_control, Id}` (a stream in manual
%% flow control), `credit_returned`, `{hold_credit, Unread}` and
%% `{release_credit, Unread}`.
-spec conn() -> pid().
conn() ->
    trevrpc_test_support:flush(),
    Test = self(),
    Conn = spawn_link(fun() -> conn_loop(Test) end),
    _ = put(?MODULE, Conn),
    Conn.

conn_loop(Test) ->
    receive
        {'$gen_call', From, {consume, Id, Bytes}} ->
            Test ! {consume, Id, Bytes},
            gen:reply(From, ok);
        {'$gen_call', From, {stop_sending, Id, Code}} ->
            Test ! {stop_sending, Id, Code},
            gen:reply(From, ok);
        {'$gen_cast', {set_stream_flow_control, Id, {manual, 0}}} ->
            Test ! {flow_control, Id};
        {'$gen_cast', credit_returned} ->
            Test ! credit_returned;
        {'$gen_cast', {Held, Unread}} when Held =:= hold_credit; Held =:= release_credit ->
            Test ! {Held, Unread};
        {sync, From, Tag} ->
            From ! Tag
    end,
    conn_loop(Test).

%% Waits until the last connection `conn/0` started has told of what was asked
%% of it without waiting.
sync() ->
    Tag = make_ref(),
    get(?MODULE) ! {sync, self(), Tag},
    receive
        Tag -> ok
    after 5000 -> erlang:error(no_sync)
    end.

%% How often the connection was told that credit of streams that ended was
%% returned.
-spec credit_returned() -> non_neg_integer().
credit_returned() ->
    ok = sync(),
    count_returned(0).

count_returned(Count) ->
    receive
        credit_returned -> count_returned(Count + 1)
    after 0 -> Count
    end.

%% The counters the connection was asked to hold credit back for, or no
%% longer to, in order.
-spec held() -> [{hold_credit | release_credit, counters:counters_ref()}].
held() ->
    ok = sync(),
    take_held().

take_held() ->
    receive
        {Held, Unread} when Held =:= hold_credit; Held =:= release_credit ->
            [{Held, Unread} | take_held()]
    after 0 -> []
    end.

%% The bytes of stream `Id` that were returned as credit so far.
-spec consumed(non_neg_integer()) -> non_neg_integer().
consumed(Id) ->
    receive
        {consume, Id, Bytes} -> Bytes + consumed(Id)
    after 0 -> 0
    end.

%% The code stream `Id` was stopped with, if it was.
-spec stopped(non_neg_integer()) -> non_neg_integer() | not_stopped.
stopped(Id) ->
    receive
        {stop_sending, Id, Code} -> Code
    after 0 -> not_stopped
    end.

%% Fails if the connection was asked to stop a stream, or to return credit
%% for it, and the test did not take that.
-spec nothing_else() -> ok.
nothing_else() ->
    receive
        {stop_sending, Id, Code} -> erlang:error({unexpected_stop, Id, Code});
        {consume, Id, Bytes} -> erlang:error({unexpected_consume, Id, Bytes})
    after 0 ->
        ok
    end.
