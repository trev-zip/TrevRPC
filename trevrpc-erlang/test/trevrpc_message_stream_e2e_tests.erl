%% Message streams between an Erlang client and server on loopback: over
%% native QUIC, where the messages of droppable directions travel on
%% unidirectional streams of their own, and over QMux on TLS, where they stay
%% on the call's stream.
-module(trevrpc_message_stream_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BIDI, <<"/test.MessageStreams/Bidi">>).
-define(GATED, <<"/test.MessageStreams/Gated">>).
-define(SINK, <<"/test.MessageStreams/Sink">>).
-define(FLOOD, <<"/test.MessageStreams/Flood">>).
-define(STALLED, <<"/test.MessageStreams/Stalled">>).
-define(URGENCIES, <<"/test.MessageStreams/Urgencies">>).
-define(MIXED, <<"/test.MessageStreams/Mixed">>).
-define(GATE, trevrpc_message_stream_gate).
-define(DROPPABLE, #{requests => droppable, responses => droppable}).
-define(UNRELIABLE, #{requests => unreliable, responses => droppable}).

%%% Fixture

routes() ->
    #{
        %% Echoes each request, and ends with how many arrived, and how many
        %% of them on message streams, in its trailers.
        ?BIDI => #{
            kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?DROPPABLE
        },
        %% The same, once the test lets the call through its authorizer
        %% (see start_server/2), which runs before the call's ANSWER, as
        %% interceptors do not.
        ?GATED => #{
            kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?DROPPABLE
        },
        %% Answers "<requests>:<on message streams>".
        ?SINK => #{
            kind => client_streaming,
            handler => fun(Call) -> sink(Call, 0) end,
            delivery => #{requests => droppable}
        },
        %% The same as ?SINK, but reads nothing until the test, which
        %% registers as the gate, tells it to go. Its headers tell the client
        %% that the ANSWER, which is ahead of them, arrived.
        ?STALLED => #{
            kind => client_streaming,
            handler => fun(Call) ->
                ok = trevrpc_call:send_headers(Call, #{<<"x-stalled">> => <<"true">>}),
                ?GATE ! {stalled, self()},
                receive
                    go -> sink(Call, 0)
                end
            end,
            delivery => #{requests => droppable}
        },
        %% "<count>:<size>": sends `count` responses of `size` bytes.
        ?FLOOD => #{
            kind => server_streaming, handler => fun flood/2, delivery => #{responses => droppable}
        },
        %% Three responses: one that takes the call's priority, and two that
        %% have an urgency of their own.
        ?URGENCIES => #{
            kind => server_streaming,
            handler => fun urgencies/2,
            delivery => #{responses => droppable}
        },
        %% Echoes as ?BIDI does, with unreliable requests.
        ?MIXED => #{
            kind => bidirectional_streaming,
            handler => fun bidi/1,
            delivery => #{requests => unreliable, responses => droppable}
        }
    }.

bidi(Call) ->
    bidi(Call, 0, 0).

%% `First` is how many message streams the first message came on. It is counted
%% before the echo, which a client can wait for before it sends more.
bidi(Call, Received, First) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} when Received =:= 0 ->
            Streams = trevrpc_call:message_streams_received(Call),
            ok = trevrpc_call:send(Call, Message),
            bidi(Call, 1, Streams);
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            bidi(Call, Received + 1, First);
        eof ->
            trevrpc_call:set_trailers(Call, #{
                <<"x-received">> => integer_to_binary(Received),
                <<"x-first-message-streams">> => integer_to_binary(First),
                <<"x-message-streams">> =>
                    integer_to_binary(trevrpc_call:message_streams_received(Call))
            }),
            ok;
        {error, Status} ->
            {error, Status}
    end.

sink(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, _} ->
            sink(Call, Received + 1);
        eof ->
            Streams = trevrpc_call:message_streams_received(Call),
            {ok, iolist_to_binary(io_lib:format("~b:~b", [Received, Streams]))};
        {error, Status} ->
            {error, Status}
    end.

flood(Request, Call) ->
    [Count, Size] = [binary_to_integer(Part) || Part <- binary:split(Request, <<":">>)],
    lists:foreach(
        fun(N) ->
            Message = <<N:32, (binary:copy(<<"f">>, Size))/binary>>,
            ok = trevrpc_call:send(Call, Message),
            persistent_term:get(?MODULE) =:= none orelse
                counters:add(persistent_term:get(?MODULE), 1, 1)
        end,
        lists:seq(1, Count)
    ).

urgencies(_Request, Call) ->
    ok = trevrpc_call:send(Call, <<1:32>>),
    ok = trevrpc_call:send(Call, <<2:32>>, #{urgency => 0}),
    ok = trevrpc_call:send(Call, <<3:32>>, #{urgency => 6}).

start_server(Credentials, Opts) ->
    %% The gated method waits for the test before its call goes on, which
    %% registers to hear of it.
    Gate = fun
        (#{method := ?GATED}) ->
            ?GATE ! {gated, self()},
            receive
                go -> ok
            after 10000 ->
                {error, trevrpc_status:new(aborted, <<"the test never opened the gate">>)}
            end;
        (_Info) ->
            ok
    end,
    trevrpc_test_support:start_server(
        Credentials, #{routes => routes(), authorizer => Gate}, Opts
    ).

connect(Credentials, Server) ->
    trevrpc_test_support:connect(Credentials, Server).

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    persistent_term:put(?MODULE, none),
    Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    #{
        transport => Transport,
        credentials => Credentials,
        server => Server,
        channel => connect(Credentials, Server)
    }.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    persistent_term:erase(?MODULE),
    logger:set_primary_config(level, notice).

message_stream_test_() ->
    [{atom_to_list(Transport), tests(Transport)} || Transport <- [quic, tcp]].

tests(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 60, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"droppable requests, after the ANSWER", fun client_droppable_test/1},
                {"large responses wait for the peer's acknowledgements",
                    fun large_responses_test/1},
                {"messages with an urgency of their own", fun urgency_test/1},
                {"a client stream's requests", fun client_stream_test/1},
                {"responses with an urgency of their own", fun server_urgency_test/1},
                {"a superseded group's messages are dropped", fun supersede_test/1},
                {"requests sent before the ANSWER arrive", fun before_answer_test/1},
                {"large unreliable messages on message streams", fun unreliable_large_test/1},
                {"a server call that reads nothing holds its client back",
                    fun stalled_server_test/1},
                {"large requests are held back by their bytes", fun stalled_server_bytes_test/1},
                {"a call that ends unread holds back no other", fun stalled_server_ends_test/1},
                {"a client call that reads nothing holds its server back",
                    fun stalled_client_test/1},
                {"a client call that ends unread holds back no other",
                    fun stalled_client_ends_test/1}
            ]
        ]
    end}.

%%% Tests

%% A sender writes the next message once the peer acknowledged enough of the
%% streams before it, which the connection tells the router of: 30 responses
%% of 40,000 bytes are more than the congestion window of a new connection
%% takes, so most wait for an acknowledgement, and every one arrives.
large_responses_test(Env) ->
    {ok, Call} = trevrpc_client:server_stream(
        env_channel(Env), ?FLOOD, <<"30:40000">>, #{delivery => ?DROPPABLE}
    ),
    {Responses, _Trailers} = drain(Call, []),
    ?assertEqual(
        lists:seq(1, 30), lists:sort([N || <<N:32, _/binary>> <- Responses])
    ).

%% Once the ANSWER accepted message streams, each request of a droppable
%% direction goes on one. The first request does too if the ANSWER overtakes it,
%% so only the streams after it count.
client_droppable_test(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?DROPPABLE}),
    %% The first response is behind the ANSWER, which the call took by then.
    ok = trevrpc_client:send(Call, <<"first">>),
    ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
    Requests = [integer_to_binary(N) || N <- lists:seq(1, 30)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Requests],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(lists:sort(Requests), lists:sort(Responses)),
    ?assertEqual(<<"31">>, maps:get(<<"x-received">>, Trailers)),
    First = binary_to_integer(maps:get(<<"x-first-message-streams">>, Trailers)),
    Streams = binary_to_integer(maps:get(<<"x-message-streams">>, Trailers)),
    case Transport of
        quic -> ?assertEqual(30, Streams - First);
        tcp -> ?assertEqual(0, Streams)
    end.

%% Messages with an urgency of their own, in range or above it, arrive like
%% the others, and one out of range raises before anything is sent. The
%% streams' priorities are the sender's tests'.
urgency_test(Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{
        delivery => ?DROPPABLE, priority => #{urgency => 5}
    }),
    ok = trevrpc_client:send(Call, <<"first">>),
    ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:send(Call, <<"own">>, #{urgency => 0}),
    ok = trevrpc_client:send(Call, <<"above">>, #{group => 1, urgency => 9}),
    ?assertError(badarg, trevrpc_client:send(Call, <<"bad">>, #{urgency => -1})),
    ?assertError(badarg, trevrpc_client:send(Call, <<"bad">>, #{urgency => 1.5})),
    ok = trevrpc_client:set_priority(Call, #{urgency => 2}),
    ok = trevrpc_client:send(Call, <<"after">>, #{urgency => 1}),
    ok = trevrpc_client:send(Call, <<"plain">>),
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(
        lists:sort([<<"own">>, <<"above">>, <<"after">>, <<"plain">>]), lists:sort(Responses)
    ),
    ?assertEqual(<<"5">>, maps:get(<<"x-received">>, Trailers)).

%% The first request goes before the server's ANSWER, on the call's stream,
%% unless it was still queued then.
client_stream_test(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:client_stream(env_channel(Env), ?SINK, #{
        delivery => #{requests => droppable}
    }),
    _ = [ok = trevrpc_client:send(Call, integer_to_binary(N)) || N <- lists:seq(1, 20)],
    {ok, Counts} = trevrpc_client:close_and_recv(Call),
    [<<"20">>, Streams] = binary:split(Counts, <<":">>),
    Transport =:= tcp andalso ?assertEqual(<<"0">>, Streams).

server_urgency_test(Env) ->
    {ok, Call} = trevrpc_client:server_stream(env_channel(Env), ?URGENCIES, <<>>, #{
        delivery => #{responses => droppable}
    }),
    {Responses, _Trailers} = drain(Call, []),
    ?assertEqual([<<1:32>>, <<2:32>>, <<3:32>>], lists:sort(Responses)).

%% Superseding what came before a group drops the messages of older groups
%% sent later too, on message streams, which only native QUIC has.
supersede_test(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?DROPPABLE}),
    ok = trevrpc_client:send(Call, <<"first">>, #{group => 1}),
    %% The echo is behind the ANSWER, which the call took by then.
    ?assertEqual({ok, <<"first">>}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:supersede(Call, [{before_group, 2}]),
    ok = trevrpc_client:send(Call, <<"old">>, #{group => 1}),
    ok = trevrpc_client:send(Call, <<"new">>, #{group => 2}),
    ok = trevrpc_client:close_send(Call),
    {Responses, _Trailers} = drain(Call, []),
    ?assertEqual(
        case Transport of
            quic -> [<<"new">>];
            tcp -> [<<"new">>, <<"old">>]
        end,
        lists:sort(Responses)
    ).

%% The server's ANSWER, which waits for its interceptor here, comes after the
%% requests the client sent meanwhile, which travel on the call's stream
%% unless they were still queued then.
before_answer_test(Env) ->
    true = register(?GATE, self()),
    try
        gated(Env)
    after
        unregister(?GATE)
    end.

gated(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?GATED, #{delivery => ?DROPPABLE}),
    Gated =
        receive
            {gated, Pid} -> Pid
        after 5000 -> erlang:error(not_gated)
        end,
    Early = [<<"early-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Early],
    Gated ! go,
    %% An echo is behind the ANSWER, which the call took by then.
    {ok, Echo} = trevrpc_client:recv(Call),
    ?assert(lists:member(Echo, Early)),
    Late = [<<"late-", (integer_to_binary(N))/binary>> || N <- lists:seq(1, 5)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Late],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual(lists:sort((Early -- [Echo]) ++ Late), lists:sort(Responses)),
    ?assertEqual(<<"10">>, maps:get(<<"x-received">>, Trailers)),
    Streams = binary_to_integer(maps:get(<<"x-message-streams">>, Trailers)),
    case Transport of
        %% Early ones that the connection had yet to write follow the ANSWER.
        quic -> ?assert(Streams >= 5 andalso Streams =< 10, Streams);
        tcp -> ?assertEqual(0, Streams)
    end.

%% A message that does not fit a datagram goes on a message stream, where the
%% call has them, and else on the stream.
unreliable_large_test(#{transport := Transport} = Env) ->
    Large = binary:copy(<<"L">>, 4096),
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?MIXED, #{delivery => ?UNRELIABLE}),
    ok = trevrpc_client:send(Call, Large),
    %% The echo is behind the ANSWER, which the call took by then.
    ?assertEqual({ok, Large}, trevrpc_client:recv(Call)),
    ok = trevrpc_client:send(Call, Large),
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    ?assertEqual([Large], Responses),
    ?assertEqual(<<"2">>, maps:get(<<"x-received">>, Trailers)),
    Streams = binary_to_integer(maps:get(<<"x-message-streams">>, Trailers)),
    case Transport of
        %% The first may have gone before the ANSWER, on the stream.
        quic -> ?assert(Streams >= 1 andalso Streams =< 2, Streams);
        tcp -> ?assertEqual(0, Streams)
    end.

%%% Backpressure

%% A server's call that reads none of its requests takes only what flow
%% control and the runtime's batches allow: a stream that ended counts until
%% the call read it (#1337). The client then waits, and the call gets every
%% request once it reads.
stalled_server_test(Env) ->
    with_stalled(Env, 5000, 100, fun(Client, Handler, Sent) ->
        held(Env, Sent),
        Handler ! go,
        ?assertMatch({ok, <<"5000:", _/binary>>}, answer(Client))
    end).

%% 200 requests of 250,000 bytes are fewer than the streams that a client may
%% open, so nothing but their bytes holds it back.
stalled_server_bytes_test(Env) ->
    with_stalled(Env, 200, 250000, fun(Client, Handler, Sent) ->
        ?assert(settled(Sent) < 150),
        Handler ! go,
        ?assertMatch({ok, <<"200:", _/binary>>}, answer(Client))
    end).

%% What a call that was killed had not read holds back the rest of its
%% connection no longer.
stalled_server_ends_test(Env) ->
    with_stalled(Env, 5000, 100, fun(Client, Handler, Sent) ->
        held(Env, Sent),
        exit(Handler, kill),
        ?assertMatch({error, _}, answer(Client))
    end),
    with_stalled(Env, 5000, 100, fun(Client, Handler, _Sent) ->
        Handler ! go,
        ?assertMatch({ok, <<"5000:", _/binary>>}, answer(Client))
    end).

%% A client's call that reads none of its responses holds the server back
%% likewise, and gets them all once it reads.
stalled_client_test(Env) ->
    Sent = counters:new(1, []),
    persistent_term:put(?MODULE, Sent),
    try
        {ok, Call} = trevrpc_client:server_stream(
            env_channel(Env), ?FLOOD, <<"5000:100">>, #{delivery => ?DROPPABLE}
        ),
        held(Env, Sent),
        {Responses, _Trailers} = drain(Call, []),
        ?assertEqual(lists:seq(1, 5000), lists:sort([N || <<N:32, _/binary>> <- Responses]))
    after
        persistent_term:put(?MODULE, none)
    end.

%% More calls end unread than the connection has streams for.
stalled_client_ends_test(Env) ->
    lists:foreach(
        fun(_) ->
            Sent = counters:new(1, []),
            persistent_term:put(?MODULE, Sent),
            {ok, Call} = trevrpc_client:server_stream(
                env_channel(Env), ?FLOOD, <<"5000:100">>, #{delivery => ?DROPPABLE}
            ),
            held(Env, Sent),
            ok = trevrpc_client:cancel(Call)
        end,
        lists:seq(1, 4)
    ),
    persistent_term:put(?MODULE, none),
    {ok, Last} = trevrpc_client:server_stream(
        env_channel(Env), ?FLOOD, <<"200:100">>, #{delivery => ?DROPPABLE}
    ),
    {Responses, _Trailers} = drain(Last, []),
    ?assertEqual(200, length(Responses)).

%% Runs `Fun(Client, Handler, Sent)`: `Client` sends `Count` requests of `Size`
%% bytes on a call to ?STALLED, counts them in `Sent`, and then sends the test
%% its answer, and `Handler` is the process of the call on the server.
with_stalled(Env, Count, Size, Fun) ->
    true = register(?GATE, self()),
    Test = self(),
    Sent = counters:new(1, []),
    try
        Client = spawn_link(fun() ->
            {ok, Call} = trevrpc_client:client_stream(env_channel(Env), ?STALLED, #{
                delivery => #{requests => droppable}
            }),
            %% Requests sent before the ANSWER go on the call's stream, whose
            %% window has room for them all, so none may.
            {ok, #{<<"x-stalled">> := _}} = trevrpc_client:headers(Call),
            Request = binary:copy(<<"r">>, Size),
            Test ! {answer, self(), send_requests(Call, Count, Request, Sent)}
        end),
        receive
            {stalled, Handler} -> Fun(Client, Handler, Sent)
        after 10000 -> erlang:error(not_called)
        end
    after
        unregister(?GATE)
    end.

send_requests(Call, 0, _Request, _Sent) ->
    trevrpc_client:close_and_recv(Call);
send_requests(Call, Left, Request, Sent) ->
    case trevrpc_client:send(Call, Request) of
        ok ->
            counters:add(Sent, 1, 1),
            send_requests(Call, Left - 1, Request, Sent);
        {error, _} = Error ->
            Error
    end.

answer(Client) ->
    receive
        {answer, Client, Answer} -> Answer
    after 30000 -> erlang:error(no_answer)
    end.

%% The sender of small messages waits. Over QMux they stay on the call's stream,
%% whose window has room for them all.
held(#{transport := quic}, Sent) -> ?assert(settled(Sent) < 2500);
held(#{transport := tcp}, _Sent) -> ok.

%% How many messages were sent once no more go: the count after it stayed the
%% same for half a second.
settled(Sent) ->
    settled(Sent, counters:get(Sent, 1), 10).

settled(_Sent, Count, 0) when Count > 0 ->
    Count;
settled(Sent, Count, Left) ->
    timer:sleep(50),
    case counters:get(Sent, 1) of
        Count -> settled(Sent, Count, max(Left - 1, 0));
        More -> settled(Sent, More, 10)
    end.

%%% Helpers

env_channel(#{channel := Channel}) -> Channel.

%% Reads a call's responses up to its end.
drain(Call, Acc) ->
    case trevrpc_client:recv(Call) of
        {ok, Message} -> drain(Call, [Message | Acc]);
        {eof, Trailers} -> {lists:reverse(Acc), Trailers}
    end.
