%% Datagram messages between an Erlang client and server on loopback: over
%% native QUIC, where they travel as datagrams, and over QMux on TLS, where
%% they stay on the stream.
-module(trevrpc_datagram_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-define(BIDI, <<"/test.Datagrams/Bidi">>).
-define(SINK, <<"/test.Datagrams/Sink">>).
-define(FLOOD, <<"/test.Datagrams/Flood">>).
-define(BOTH, #{requests => unreliable, responses => unreliable}).

%%% Fixture

routes() ->
    #{
        %% Echoes each request, and ends with how many arrived, and how many
        %% of them as datagrams, in its trailers.
        ?BIDI => #{kind => bidirectional_streaming, handler => fun bidi/1, delivery => ?BOTH},
        %% Answers "<requests>:<datagrams>".
        ?SINK => #{
            kind => client_streaming,
            handler => fun(Call) -> sink(Call, 0) end,
            delivery => #{requests => unreliable}
        },
        %% "<count>:<size>": sends `count` responses of `size` bytes.
        ?FLOOD => #{
            kind => server_streaming, handler => fun flood/2, delivery => #{responses => unreliable}
        }
    }.

bidi(Call) ->
    bidi(Call, 0).

bidi(Call, Received) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            bidi(Call, Received + 1);
        eof ->
            trevrpc_call:set_trailers(Call, #{
                <<"x-received">> => integer_to_binary(Received),
                <<"x-datagrams">> => integer_to_binary(trevrpc_call:datagrams_received(Call))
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
            Datagrams = trevrpc_call:datagrams_received(Call),
            {ok, iolist_to_binary(io_lib:format("~b:~b", [Received, Datagrams]))};
        {error, Status} ->
            {error, Status}
    end.

flood(Request, Call) ->
    [Count, Size] = [binary_to_integer(Part) || Part <- binary:split(Request, <<":">>)],
    Message = binary:copy(<<"f">>, Size),
    lists:foreach(fun(_) -> ok = trevrpc_call:send(Call, Message) end, lists:seq(1, Count)).

start_server(Credentials, Opts) ->
    trevrpc_test_support:start_server(Credentials, #{routes => routes()}, Opts).

connect(Credentials, Server) ->
    trevrpc_test_support:connect(Credentials, Server).

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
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
    logger:set_primary_config(level, notice).

datagram_test_() ->
    [{atom_to_list(Transport), tests(Transport)} || Transport <- [quic, tcp]].

tests(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a bidirectional call's messages", fun bidi_test/1},
                {"a message too large for a datagram takes the stream", fun large_test/1},
                {"a client stream's requests", fun sink_test/1},
                {"server-streamed responses", fun flood_test/1}
            ]
        ]
    end}.

%% How many datagrams the client's QUIC connection delivered to it.
delivered(#{transport := quic, channel := Channel}) ->
    #{delivered := Delivered} = trevrpc_channel:datagram_stats(Channel),
    Delivered;
delivered(#{transport := tcp, channel := Channel}) ->
    none = trevrpc_channel:datagram_stats(Channel),
    0.

%%% Tests

bidi_test(#{transport := Transport} = Env) ->
    Before = delivered(Env),
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?BOTH}),
    Requests = [integer_to_binary(N) || N <- lists:seq(1, 20)],
    _ = [ok = trevrpc_client:send(Call, Request) || Request <- Requests],
    ok = trevrpc_client:close_send(Call),
    {Responses, Trailers} = drain(Call, []),
    Received = binary_to_integer(maps:get(<<"x-received">>, Trailers)),
    Datagrams = binary_to_integer(maps:get(<<"x-datagrams">>, Trailers)),
    case Transport of
        quic ->
            %% Datagrams may be lost, even on loopback, and come in any
            %% order, but never twice; some travelled as datagrams.
            ?assertEqual(lists:usort(Responses), lists:sort(Responses)),
            ?assertEqual([], Responses -- Requests),
            ?assert(Received >= 1 andalso Received =< 20, Received),
            ?assert(Datagrams >= 1, Datagrams),
            ?assert(delivered(Env) > Before);
        tcp ->
            ?assertEqual(Requests, Responses),
            ?assertEqual({20, 0}, {Received, Datagrams})
    end.

large_test(Env) ->
    {ok, Call} = trevrpc_client:bidi(env_channel(Env), ?BIDI, #{delivery => ?BOTH}),
    Large = binary:copy(<<"L">>, 4096),
    ok = trevrpc_client:send(Call, Large),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({[Large], #{<<"x-datagrams">> := <<"0">>}}, drain(Call, [])).

sink_test(#{transport := Transport} = Env) ->
    {ok, Call} = trevrpc_client:client_stream(env_channel(Env), ?SINK, #{
        delivery => #{requests => unreliable}
    }),
    _ = [ok = trevrpc_client:send(Call, integer_to_binary(N)) || N <- lists:seq(1, 20)],
    {ok, Counts} = trevrpc_client:close_and_recv(Call),
    [Received, Datagrams] = [binary_to_integer(N) || N <- binary:split(Counts, <<":">>)],
    case Transport of
        quic -> ?assert(Received >= 1 andalso Received =< 20 andalso Datagrams >= 1);
        tcp -> ?assertEqual({20, 0}, {Received, Datagrams})
    end.

flood_test(#{transport := Transport} = Env) ->
    Before = delivered(Env),
    {ok, Call} = trevrpc_client:server_stream(
        env_channel(Env), ?FLOOD, <<"50:100">>, #{delivery => ?BOTH}
    ),
    {Responses, _Trailers} = drain(Call, []),
    case Transport of
        quic ->
            ?assert(length(Responses) >= 1 andalso length(Responses) =< 50),
            ?assert(delivered(Env) > Before);
        tcp ->
            ?assertEqual(50, length(Responses))
    end.

%%% Helpers

env_channel(#{channel := Channel}) -> Channel.

%% Reads a call's responses up to its end.
drain(Call, Acc) ->
    case trevrpc_client:recv(Call) of
        {ok, Message} -> drain(Call, [Message | Acc]);
        {eof, Trailers} -> {lists:reverse(Acc), Trailers}
    end.
