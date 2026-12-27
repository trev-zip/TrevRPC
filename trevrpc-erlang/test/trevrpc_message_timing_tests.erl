%% When the Erlang client's response messages arrived (the `message_timing`
%% call option, `trevrpc_client:recv_timed/1,2`), over native QUIC and over
%% QMux on TLS.
-module(trevrpc_message_timing_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Timing/Unary">>).
-define(ECHO, <<"/test.Timing/Echo">>).

%% The times of a timing were taken between `Before` and `After`, readings of
%% `erlang:monotonic_time(microsecond)`.
within(Before, After, #{first_byte_at := First, last_byte_at := Last}) ->
    ?assert(Before =< First),
    ?assert(First =< Last),
    ?assert(Last =< After).

clock() ->
    erlang:monotonic_time(microsecond).

%%% An Erlang server

echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            echo(Call);
        eof ->
            ok
    end.

timing_test_() ->
    [{atom_to_list(Transport), calls(Transport)} || Transport <- [quic, tcp]].

calls(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"a response is timed", fun timed_echo_test/1},
                {"a call without the option is not", fun untimed_echo_test/1},
                {"a unary call ignores the option", fun unary_test/1}
            ]
        ]
    end}.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        cert => Cert,
        key => Key,
        routes => #{
            ?ECHO => #{kind => bidirectional_streaming, handler => fun echo/1},
            ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        tcp_port => TcpPort,
        transport => Transport,
        server_name => "localhost",
        cacerts => CaCerts
    }),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    #{server => Server, channel => Channel, transport => Transport}.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

timed_echo_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?ECHO, #{message_timing => true}),
    Before = clock(),
    ok = trevrpc_client:send(Call, <<"hello">>),
    {ok, <<"hello">>, Timing} = trevrpc_client:recv_timed(Call, 10000),
    After = clock(),
    ?assertMatch(#{wire_size := 7}, Timing),
    within(Before, After, Timing),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv_timed(Call, 10000)).

untimed_echo_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?ECHO, #{}),
    ok = trevrpc_client:send(Call, <<"hello">>),
    ?assertEqual({ok, <<"hello">>, none}, trevrpc_client:recv_timed(Call, 10000)),
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv_timed(Call)).

unary_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"x">>, _},
        trevrpc_client:unary(Channel, ?UNARY, <<"x">>, #{message_timing => true})
    ).
