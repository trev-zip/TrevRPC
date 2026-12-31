%% Erlang client against Erlang server on loopback, over native QUIC and
%% over QMux on TLS.
-module(trevrpc_e2e_tests).

-include_lib("eunit/include/eunit.hrl").

-export([log/2]).

-define(UNARY, <<"/test.Echo/Unary">>).
-define(CLIENT_STREAM, <<"/test.Echo/ClientStream">>).
-define(SERVER_STREAM, <<"/test.Echo/ServerStream">>).
-define(BIDI, <<"/test.Echo/Bidi">>).
-define(SLEEP, <<"/test.Echo/Sleep">>).
-define(PARK, <<"/test.Echo/Park">>).
-define(FALL_QUIET, <<"/test.Echo/FallQuiet">>).
-define(DRIVEN_UPLOAD, <<"/test.Echo/DrivenUpload">>).
-define(DRIVEN_BIDI, <<"/test.Echo/DrivenBidi">>).
-define(CRASH, <<"/test.Echo/Crash">>).
-define(TICK, <<"/test.Echo/Tick">>).
-define(PLAIN, <<"/test.Compressed/Plain">>).
-define(TEXT_UNARY, <<"/test.Compressed/Unary">>).
-define(TEXT_BIDI, <<"/test.Compressed/Bidi">>).
-define(STREAM_CLIENT_STREAM, <<"/test.Streamed/ClientStream">>).
-define(STREAM_SERVER_STREAM, <<"/test.Streamed/ServerStream">>).
-define(STREAM_BIDI, <<"/test.Streamed/Bidi">>).
%% A route that allows stream compression, but whose requests are droppable.
-define(DROPPABLE_CLIENT_STREAM, <<"/test.Streamed/DroppableClientStream">>).
%% The message type the golden dictionary compresses.
-define(TEXT, <<"test.Text">>).

%%% Fixture

%% A parked handler reports its pid to the test process registered as
%% trevrpc_e2e_parked.
routes() ->
    #{
        ?UNARY => #{kind => unary, handler => fun unary/2},
        ?CLIENT_STREAM => #{kind => client_streaming, handler => fun client_stream/1},
        ?SERVER_STREAM => #{kind => server_streaming, handler => fun server_stream/2},
        ?BIDI => #{kind => bidirectional_streaming, handler => fun bidi/1},
        ?SLEEP => #{kind => unary, handler => fun(_Request, _Call) -> timer:sleep(infinity) end},
        ?PARK => #{kind => bidirectional_streaming, handler => fun park/1},
        ?FALL_QUIET => #{kind => server_streaming, handler => fun fall_quiet/2},
        ?DRIVEN_UPLOAD => #{kind => client_streaming, handler => fun driven/1},
        ?DRIVEN_BIDI => #{kind => bidirectional_streaming, handler => fun driven/1},
        ?CRASH => #{kind => unary, handler => fun(_Request, _Call) -> erlang:error(boom) end},
        ?TICK => #{kind => server_streaming, handler => fun tick/2},
        ?PLAIN => #{kind => unary, handler => fun counted_unary/2, compression => message},
        ?TEXT_UNARY => typed(#{kind => unary, handler => fun counted_unary/2}),
        ?TEXT_BIDI => typed(#{kind => bidirectional_streaming, handler => fun counted_bidi/1}),
        ?STREAM_CLIENT_STREAM => typed(#{
            kind => client_streaming, handler => fun counted_client_stream/1, compression => stream
        }),
        ?STREAM_SERVER_STREAM => typed(#{
            kind => server_streaming, handler => fun server_stream/2, compression => stream
        }),
        ?STREAM_BIDI => typed(#{
            kind => bidirectional_streaming, handler => fun counted_bidi/1, compression => stream
        }),
        ?DROPPABLE_CLIENT_STREAM => typed(#{
            kind => client_streaming,
            handler => fun counted_client_stream/1,
            compression => stream,
            delivery => #{requests => droppable}
        })
    }.

typed(Route) ->
    Route#{request_type => ?TEXT, response_type => ?TEXT}.

%% Echoes, ending with how many requests arrived compressed in its
%% trailers.
counted_unary(Request, Call) ->
    count_trailers(Call),
    {ok, Request}.

counted_client_stream(Call) ->
    counted_client_stream(Call, []).

counted_client_stream(Call, Acc) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            counted_client_stream(Call, [Message | Acc]);
        eof ->
            count_trailers(Call),
            {ok, iolist_to_binary(lists:reverse(Acc))};
        {error, Status} ->
            {error, Status}
    end.

counted_bidi(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Message} ->
            ok = trevrpc_call:send(Call, Message),
            counted_bidi(Call);
        eof ->
            count_trailers(Call),
            ok;
        {error, Status} ->
            {error, Status}
    end.

count_trailers(Call) ->
    #{dictionary := Dictionary, plain := Plain, stream := Stream, field := Field} =
        trevrpc_call:compressed_received(Call),
    trevrpc_call:set_trailers(Call, #{
        <<"x-dictionary">> => integer_to_binary(Dictionary),
        <<"x-plain">> => integer_to_binary(Plain),
        <<"x-stream">> => integer_to_binary(Stream),
        <<"x-field">> => integer_to_binary(Field)
    }).

unary(<<"fail">>, _Call) ->
    {error, #{
        code => resource_exhausted,
        message => <<"slow down">>,
        metadata => #{<<"x-why">> => <<"limit">>},
        details => [#{type => <<"google.rpc.RetryInfo">>, value => <<10, 4, 8, 1, 16, 2>>}]
    }};
unary(<<"internal">>, _Call) ->
    {error, trevrpc_status:new(internal, <<"database password is hunter2">>)};
unary(Request, Call) ->
    Metadata = trevrpc_call:metadata(Call),
    case Metadata of
        #{<<"interop-header">> := Value} ->
            ok = trevrpc_call:send_headers(Call, #{<<"interop-header">> => Value}),
            trevrpc_call:set_trailers(Call, #{<<"interop-trailer">> => Value});
        #{} ->
            ok
    end,
    {ok, <<Request/binary, (maps:get(<<"interop-suffix">>, Metadata, <<>>))/binary>>}.

client_stream(Call) ->
    client_stream(Call, <<>>, 0).

client_stream(Call, Acc, Count) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"fail">>} ->
            {error, trevrpc_status:new(aborted, <<"abort">>)};
        {ok, Message} ->
            client_stream(Call, <<Acc/binary, Message/binary>>, Count + 1);
        eof ->
            Suffix = maps:get(<<"interop-suffix">>, trevrpc_call:metadata(Call), <<>>),
            {ok, <<Acc/binary, ":", (integer_to_binary(Count))/binary, Suffix/binary>>};
        {error, Status} ->
            {error, Status}
    end.

%% "<count>:<message>[:fail]"
server_stream(Request, Call) ->
    [Count, Message | Rest] = binary:split(Request, <<":">>, [global]),
    case trevrpc_call:metadata(Call) of
        #{<<"interop-header">> := Value} ->
            ok = trevrpc_call:send_headers(Call, #{<<"interop-header">> => Value});
        #{} ->
            ok
    end,
    [ok = trevrpc_call:send(Call, Message) || _ <- lists:seq(1, binary_to_integer(Count))],
    case Rest of
        [<<"fail">>] -> {error, trevrpc_status:new(failed_precondition, <<"stop">>)};
        [] -> ok
    end.

%% "<count>:<milliseconds>": sends `count` messages, each that long after
%% the one before.
tick(Request, Call) ->
    [Count, Interval] = binary:split(Request, <<":">>),
    lists:foreach(
        fun(_) ->
            timer:sleep(binary_to_integer(Interval)),
            ok = trevrpc_call:send(Call, <<"tick">>)
        end,
        lists:seq(1, binary_to_integer(Count))
    ).

bidi(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"fail">>} ->
            {error, trevrpc_status:new(aborted, <<"abort">>)};
        {ok, Message} ->
            case trevrpc_call:send(Call, Message) of
                ok -> bidi(Call);
                Error -> Error
            end;
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% Sends headers and as many messages as the request says, and parks.
fall_quiet(Request, Call) ->
    ok = trevrpc_call:send_headers(Call, #{<<"x-quiet">> => <<"soon">>}),
    [ok = trevrpc_call:send(Call, <<"m">>) || _ <- lists:seq(1, binary_to_integer(Request))],
    park(Call).

park(_Call) ->
    trevrpc_e2e_parked ! {parked, self()},
    timer:sleep(infinity).

%% Reports its pid as a parked handler does, and does what it is told: it
%% receives, and says what it got, sends, or returns.
driven(Call) ->
    trevrpc_e2e_parked ! {parked, self()},
    obey(Call).

obey(Call) ->
    receive
        {recv, Test} ->
            Test ! {self(), trevrpc_call:recv(Call)},
            obey(Call);
        {send, Message} ->
            ok = trevrpc_call:send(Call, Message),
            obey(Call);
        {return, Result} ->
            Result
    end.

start_server(Credentials, Opts) ->
    trevrpc_test_support:start_server(Credentials, #{routes => routes()}, Opts).

%% The server's ports, for a next server to listen on.
ports(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{port => Port, tcp_port => TcpPort}.

%% A channel to the server over the transport the fixture names: `quic`
%% (the default) or `tcp` for QMux over TLS.
connect(Credentials, Server) ->
    Channel = start_channel(Server, Credentials),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

start_channel(Server, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => maps:get(transport, Credentials, quic),
            server_name => "localhost",
            cacerts => maps:get(cacerts, Credentials),
            max_quic_connections => 1
        }
    ),
    Channel.

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    #{
        credentials => Credentials,
        server => Server,
        channel => connect(Credentials, Server)
    }.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

e2e_test_() ->
    [{atom_to_list(Transport), e2e(Transport)} || Transport <- [quic, tcp]].

e2e(Transport) ->
    {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> Test(Env) end}}
         || {Name, Test} <- [
                {"unary", fun unary_test/1},
                {"unary metadata, headers and trailers", fun unary_metadata_test/1},
                {"unary error with details", fun unary_error_test/1},
                {"internal errors are masked", fun internal_test/1},
                {"handler crash", fun crash_test/1},
                {"unary 1 MiB", fun unary_large_test/1},
                {"client stream", fun client_stream_test/1},
                {"server stream", fun server_stream_test/1},
                {"server stream error", fun server_stream_error_test/1},
                {"server stream headers", fun server_stream_headers_test/1},
                {"bidi", fun bidi_test/1},
                {"bidi error", fun bidi_error_test/1},
                {"recv with a timeout", fun recv_timeout_test/1},
                {"unknown method", fun unknown_method_test/1},
                {"deadline", fun deadline_test/1},
                {"cancel", fun cancel_test/1},
                {"caller exit cancels", fun caller_exit_test/1},
                {"invalid metadata", fun invalid_metadata_test/1},
                {"many concurrent calls", fun concurrent_test/1},
                {"bulk streams in both directions", fun bulk_test/1}
            ]
        ]
    end}.

%%% Calls

unary_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"hello">>, #{headers := #{}, trailers := #{}}},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
    ).

unary_metadata_test(#{channel := Channel}) ->
    ?assertMatch(
        {ok, <<"hello!">>, _},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{
            metadata => #{<<"interop-suffix">> => <<"!">>}
        })
    ),
    ?assertEqual(
        {ok, <<"hello">>, #{
            headers => #{<<"interop-header">> => <<"h">>},
            trailers => #{<<"interop-trailer">> => <<"h">>}
        }},
        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{
            metadata => #{<<"interop-header">> => <<"h">>}
        })
    ).

unary_error_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{
            code => resource_exhausted,
            message => <<"slow down">>,
            metadata => #{<<"x-why">> => <<"limit">>},
            details => [#{type => <<"google.rpc.RetryInfo">>, value => <<10, 4, 8, 1, 16, 2>>}]
        }},
        trevrpc_client:unary(Channel, ?UNARY, <<"fail">>, #{})
    ).

internal_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => internal, message => <<"internal server error">>}},
        trevrpc_client:unary(Channel, ?UNARY, <<"internal">>, #{})
    ).

crash_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => internal, message => <<"internal server error">>}},
        trevrpc_client:unary(Channel, ?CRASH, <<>>, #{})
    ).

unary_large_test(#{channel := Channel}) ->
    Large = binary:copy(<<"x">>, 1048576),
    ?assertMatch({ok, Large, _}, trevrpc_client:unary(Channel, ?UNARY, Large, #{timeout => 10000})).

client_stream_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 5000}),
    [ok = trevrpc_client:send(Call, M) || M <- [<<"a">>, <<"b">>, <<"c">>]],
    ?assertEqual({ok, <<"abc:3">>}, trevrpc_client:close_and_recv(Call)).

server_stream_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:s">>, #{timeout => 5000}),
    ?assertEqual([{ok, <<"s">>}, {ok, <<"s">>}, {ok, <<"s">>}, {eof, #{}}], recv_all(Call)).

server_stream_error_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:s:fail">>, #{}),
    ?assertEqual(
        [
            {ok, <<"s">>},
            {ok, <<"s">>},
            {error, #{code => failed_precondition, message => <<"stop">>}}
        ],
        recv_all(Call)
    ).

server_stream_headers_test(#{channel := Channel}) ->
    Opts = #{metadata => #{<<"interop-header">> => <<"h">>}},
    {ok, Call} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:s">>, Opts),
    ?assertEqual({ok, #{<<"interop-header">> => <<"h">>}}, trevrpc_client:headers(Call)),
    ?assertEqual([{ok, <<"s">>}, {ok, <<"s">>}, {eof, #{}}], recv_all(Call)).

recv_all(Call) ->
    case trevrpc_client:recv(Call) of
        {ok, _} = Message -> [Message | recv_all(Call)];
        End -> [End]
    end.

bidi_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    [
        begin
            ok = trevrpc_client:send(Call, M),
            ?assertEqual({ok, M}, trevrpc_client:recv(Call))
        end
     || M <- [<<"1">>, <<"2">>, <<"3">>]
    ],
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({eof, #{}}, trevrpc_client:recv(Call)).

bidi_error_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    ok = trevrpc_client:send(Call, <<"1">>),
    ?assertEqual({ok, <<"1">>}, trevrpc_client:recv(Call)),
    Abort = #{code => aborted, message => <<"abort">>},
    %% The second send may already find the call ended.
    case trevrpc_client:send(Call, <<"fail">>) of
        ok -> ok;
        {error, Status} -> ?assertEqual(Abort, Status)
    end,
    ?assertEqual({error, Abort}, trevrpc_client:recv(Call)).

%% recv/2 gives up waiting without ending the call, which goes on until its
%% own deadline.
recv_timeout_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 5000}),
    ?assertEqual(timeout, trevrpc_client:recv(Call, 0)),
    ?assertEqual(timeout, trevrpc_client:recv(Call, 50)),
    ok = trevrpc_client:send(Call, <<"1">>),
    ?assertEqual({ok, <<"1">>}, trevrpc_client:recv(Call, 5000)),
    ok = trevrpc_client:send(Call, <<"2">>),
    ?assertEqual({ok, <<"2">>}, trevrpc_client:recv(Call, infinity)),
    ok = trevrpc_client:close_send(Call),
    ?assertEqual({eof, #{}}, trevrpc_client:recv(Call, 5000)),
    {ok, Short} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 300}),
    ?assertEqual(
        {error, #{code => deadline_exceeded, message => <<"RPC deadline exceeded">>}},
        trevrpc_client:recv(Short, 5000)
    ).

unknown_method_test(#{channel := Channel}) ->
    ?assertEqual(
        {error, #{code => unimplemented, message => <<"unknown RPC method /test.Echo/Nope">>}},
        trevrpc_client:unary(Channel, <<"/test.Echo/Nope">>, <<>>, #{})
    ),
    ?assertMatch(
        {error, #{code := unimplemented}},
        trevrpc_client:unary(Channel, ?BIDI, <<>>, #{})
    ).

%% The client gives up at its deadline and resets the stream; the server
%% stops the handler.
deadline_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{timeout => 300}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertEqual(
            {error, #{code => deadline_exceeded, message => <<"RPC deadline exceeded">>}},
            trevrpc_client:recv(Call)
        ),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end,
    ?assertEqual(
        {error, #{code => deadline_exceeded, message => <<"RPC deadline exceeded">>}},
        trevrpc_client:unary(Channel, ?SLEEP, <<>>, #{timeout => 200})
    ).

cancel_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ok = trevrpc_client:cancel(Call),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

caller_exit_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        Caller = spawn(fun() ->
            {ok, _Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
            timer:sleep(infinity)
        end),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        exit(Caller, kill),
        receive
            {'DOWN', Monitor, process, Handler, _} -> ok
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

invalid_metadata_test(#{channel := Channel}) ->
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_client:unary(Channel, ?UNARY, <<>>, #{metadata => #{<<"Bad Key">> => <<>>}})
    ).

concurrent_test(#{channel := Channel}) ->
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            Message = integer_to_binary(N),
            Self ! {self(), trevrpc_client:unary(Channel, ?UNARY, Message, #{timeout => 10000})}
        end)
     || N <- lists:seq(1, 50)
    ],
    Results = [
        receive
            {Pid, Result} -> Result
        after 15000 -> timeout
        end
     || Pid <- Pids
    ],
    ?assertEqual(
        [{ok, integer_to_binary(N)} || N <- lists:seq(1, 50)],
        [{ok, Message} || {ok, Message, _} <- Results]
    ).

%% 64 calls at once, each sending 100 messages of 4 KiB before it reads the
%% 100 the server echoes: about 25 MiB each way at once, more than the
%% sockets' buffers hold, so both ends write and read at the same time.
%% Nothing may stall.
bulk_test(#{channel := Channel}) ->
    Message = binary:copy(<<"b">>, 4096),
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 50000}),
            Sent = [trevrpc_client:send(Call, Message) || _ <- lists:seq(1, 100)],
            ok = trevrpc_client:close_send(Call),
            Received = [trevrpc_client:recv(Call) || _ <- lists:seq(1, 101)],
            Self ! {self(), lists:usort(Sent), lists:usort(Received)}
        end)
     || _ <- lists:seq(1, 64)
    ],
    [
        receive
            {Pid, Sent, Received} ->
                ?assertEqual([ok], Sent),
                ?assertEqual([{eof, #{}}, {ok, Message}], Received)
        after 55000 -> error(stalled)
        end
     || Pid <- Pids
    ].

%%% Connection metadata

connection_metadata_test_() ->
    [{atom_to_list(Transport), connection_metadata(Transport)} || Transport <- [quic, tcp]].

connection_metadata(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
            #{credentials => Credentials, server => start_server(Credentials, #{})}
        end,
        fun(#{server := Server}) ->
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"calls carry the channel's connection metadata",
                        fun connection_metadata_test/1},
                    {"invalid connection metadata", fun invalid_connection_metadata_test/1}
                ]
            ]
        end}.

connection_metadata_test(Env) ->
    Channel = metadata_channel(Env, #{connection_metadata => #{<<"interop-suffix">> => <<"!">>}}),
    ?assertEqual(<<"a!">>, suffixed(Channel, <<"a">>, #{})),
    ?assertEqual(<<"b!">>, suffixed(Channel, <<"b">>, #{})),
    %% The call's own entry wins.
    Own = #{metadata => #{<<"interop-suffix">> => <<"?">>}},
    ?assertEqual(<<"c?">>, suffixed(Channel, <<"c">>, Own)),
    ok = trevrpc_channel:set_connection_metadata(Channel, #{<<"interop-suffix">> => <<"#">>}),
    ?assertEqual(<<"d#">>, suffixed(Channel, <<"d">>, #{})),
    ok = trevrpc_channel:set_connection_metadata(Channel, #{}),
    ?assertEqual(<<"e">>, suffixed(Channel, <<"e">>, #{})),
    trevrpc_channel:close(Channel).

suffixed(Channel, Message, Opts) ->
    {ok, Reply, _} = trevrpc_client:unary(Channel, ?UNARY, Message, Opts#{timeout => 5000}),
    Reply.

%% A channel of its own, so that its connection holds no sets yet.
metadata_channel(#{credentials := Credentials, server := Server}, Opts) ->
    {ok, Channel} = trevrpc_channel:start(
        maps:merge(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => maps:get(transport, Credentials),
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                max_quic_connections => 1
            },
            Opts
        )
    ),
    ok = trevrpc_channel:wait_until_ready(Channel, 30000),
    Channel.

invalid_connection_metadata_test(#{credentials := Credentials, server := Server}) ->
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:connect(
            (ports(Server))#{
                host => {127, 0, 0, 1},
                transport => maps:get(transport, Credentials),
                server_name => "localhost",
                cacerts => maps:get(cacerts, Credentials),
                connection_metadata => #{<<"Bad Key">> => <<>>}
            },
            5000
        )
    ),
    Channel = metadata_channel(#{credentials => Credentials, server => Server}, #{}),
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:set_connection_metadata(Channel, #{<<"trevrpc-x">> => <<>>})
    ),
    trevrpc_channel:close(Channel).

%%% Compression

compression_test_() ->
    [{atom_to_list(Transport), compression(Transport)} || Transport <- [quic, tcp]].

compression(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{
                transport => Transport, compression => dictionary_settings()
            },
            #{
                credentials => Credentials,
                server => start_server(Credentials, #{compression => dictionary_settings()})
            }
        end,
        fun(#{server := Server}) ->
            trevrpc_server:stop(Server),
            logger:set_primary_config(level, notice)
        end,
        fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"compression without a dictionary", fun plain_test/1},
                    {"compression with a dictionary", fun dictionary_test/1},
                    {"stream compression", fun stream_compression_test/1},
                    {"field compression", fun field_compression_test/1},
                    {"invalid compression settings", fun invalid_settings_test/1}
                ]
            ]
        end}.

dictionary_settings() ->
    #{dictionaries => [#{data => golden("dict.d1.dictionary"), messages => [?TEXT]}]}.

%% A value of the golden zstd vectors.
golden(Name) ->
    {ok, Vectors} = file:read_file(
        filename:join(
            os:getenv("TREVRPC_TESTDATA", filename:join("..", "testdata")),
            "zstd-golden-vectors.txt"
        )
    ),
    {match, [Hex]} = re:run(Vectors, ["^\\Q", Name, "\\E\\s*=\\s*([0-9a-f]+)"], [
        multiline, {capture, all_but_first, binary}
    ]),
    binary:decode_hex(Hex).

%% A 71-byte message the golden dictionary compresses.
small() ->
    golden("ok.small.message").

typed_opts() ->
    #{request_type => ?TEXT, response_type => ?TEXT, timeout => 5000}.

compressed_channel(#{credentials := #{compression := Compression}} = Env) ->
    metadata_channel(Env, #{compression => Compression}).

%% How many of a call's requests arrived compressed, by the way they were.
received(Kind, {ok, _, #{trailers := Trailers}}) -> received(Kind, {eof, Trailers});
received(Kind, {eof, Trailers}) -> binary_to_integer(maps:get(<<"x-", Kind/binary>>, Trailers)).

plain_test(Env) ->
    Channel = metadata_channel(Env, #{}),
    Text = binary:copy(<<"{\"service\":\"search\",\"status\":404}">>, 12),
    Plain = fun(Message, Opts) ->
        {ok, Message, _} = Result = trevrpc_client:unary(Channel, ?PLAIN, Message, Opts),
        received(<<"plain">>, Result)
    end,
    Opts = #{compression => message, timeout => 5000},
    %% The first request goes before the server's answer, the second
    %% compressed.
    ?assertEqual(0, Plain(Text, Opts)),
    ?assertEqual(1, Plain(Text, Opts)),
    %% Not below 256 bytes, nor where the call's options do not allow it.
    ?assertEqual(0, Plain(binary:part(Text, 0, 255), Opts)),
    ?assertEqual(0, Plain(Text, #{})),
    trevrpc_channel:close(Channel).

dictionary_test(Env) ->
    Channel = compressed_channel(Env),
    Message = small(),
    Unary = fun(Opts) ->
        {ok, Message, _} = Result = trevrpc_client:unary(Channel, ?TEXT_UNARY, Message, Opts),
        received(<<"dictionary">>, Result)
    end,
    ?assertEqual(0, Unary(typed_opts())),
    ?assertEqual(1, Unary(typed_opts())),
    %% With the shared set known, a stream compresses from its first request.
    {ok, Call} = trevrpc_client:bidi(Channel, ?TEXT_BIDI, typed_opts()),
    [ok = trevrpc_client:send(Call, Message) || _ <- lists:seq(1, 3)],
    ok = trevrpc_client:close_send(Call),
    [?assertEqual({ok, Message}, trevrpc_client:recv(Call)) || _ <- lists:seq(1, 3)],
    ?assertEqual(3, received(<<"dictionary">>, trevrpc_client:recv(Call))),
    %% Types without a dictionary go uncompressed.
    ?assertEqual(0, Unary(#{timeout => 5000})),
    trevrpc_channel:close(Channel).

%% A stream's messages share a context after the first two, and a droppable
%% direction, on either side, has none, but compresses message by message.
stream_compression_test(Env) ->
    Channel = compressed_channel(Env),
    Messages = [<<(small())/binary, (integer_to_binary(I))/binary>> || I <- lists:seq(1, 8)],
    Upload = fun(Method, Opts) ->
        {ok, Call} = trevrpc_client:client_stream(
            Channel, Method, maps:merge((typed_opts())#{compression => stream}, Opts)
        ),
        [ok = trevrpc_client:send(Call, Message) || Message <- Messages],
        ok = trevrpc_client:close_send(Call),
        %% Droppable requests arrive in any order.
        {ok, Joined} = trevrpc_client:recv(Call),
        ?assertEqual(iolist_size(Messages), byte_size(Joined)),
        End = trevrpc_client:recv(Call),
        {received(<<"stream">>, End), received(<<"dictionary">>, End)}
    end,
    Droppable = #{delivery => #{requests => droppable}},
    ?assertMatch({6, _}, Upload(?STREAM_CLIENT_STREAM, #{})),
    ?assertEqual({0, 8}, Upload(?STREAM_CLIENT_STREAM, Droppable)),
    ?assertMatch({0, _}, Upload(?DROPPABLE_CLIENT_STREAM, #{})),
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?STREAM_SERVER_STREAM, <<"8:message">>, (typed_opts())#{compression => stream}
    ),
    ?assertEqual(lists:duplicate(8, {ok, <<"message">>}), lists:droplast(recv_all(Call))),
    trevrpc_channel:close(Channel).

%% Canonical protobuf messages compress field by field, once the server
%% answered the call, unless the channel has field compression off.
field_compression_test(Env) ->
    lists:foreach(
        fun({Opts, Expected}) ->
            Channel = metadata_channel(Env, Opts),
            {ok, Call} = trevrpc_client:bidi(
                Channel, ?STREAM_BIDI, (typed_opts())#{compression => stream}
            ),
            [
                begin
                    %% field 1, a string, and field 2, a varint
                    Message = <<10, 4, "ACME", 16, N, 26, 8, "exchange">>,
                    ok = trevrpc_client:send(Call, Message),
                    ?assertEqual({ok, Message}, trevrpc_client:recv(Call))
                end
             || N <- lists:seq(1, 8)
            ],
            ok = trevrpc_client:close_send(Call),
            ?assertEqual(Expected, received(<<"field">>, trevrpc_client:recv(Call)) >= 7),
            trevrpc_channel:close(Channel)
        end,
        [{#{}, true}, {#{field_compression => false}, false}]
    ).

invalid_settings_test(#{credentials := Credentials, server := Server}) ->
    Invalid = #{dictionaries => [#{data => <<"not a dictionary">>}]},
    ?assertMatch(
        {error, #{code := invalid_argument}},
        trevrpc_channel:connect(
            (ports(Server))#{host => {127, 0, 0, 1}, compression => Invalid}, 1000
        )
    ),
    ?assertMatch(
        {error, {compression, _}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            routes => routes(),
            compression => Invalid
        })
    ),
    ?assertMatch(
        {error, {route, ?PLAIN, {invalid_compression, everything}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            routes => #{
                ?PLAIN => #{
                    kind => unary, handler => fun counted_unary/2, compression => everything
                }
            }
        })
    ).

%%% Stream idle timeouts and response stream limits

stream_limits_test_() ->
    [{atom_to_list(Transport), stream_limits(Transport)} || Transport <- [quic, tcp]].

%% A server with a stream idle timeout of a second, ten times as long as
%% the gaps of the streams that must outlast it.
stream_limits(Transport) ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            logger:set_primary_config(level, none),
            Credentials = (trevrpc_test_tls:credentials())#{transport => Transport},
            Server = start_server(Credentials, #{stream_idle_timeout => 1000}),
            #{credentials => Credentials, server => Server, channel => connect(Credentials, Server)}
        end,
        fun cleanup/1, fun(Env) ->
            [
                {Name, {timeout, 30, fun() -> Test(Env) end}}
             || {Name, Test} <- [
                    {"a quiet request stream ends the call", fun quiet_requests_test/1},
                    {"a bidirectional handler waiting for a quiet client gets the status",
                        fun quiet_bidi_test/1},
                    {"a quiet handler ends the call", fun quiet_handler_test/1},
                    {"messages keep a stream from idling", fun busy_streams_test/1},
                    {"a write waiting for flow control is not idle", fun blocked_write_test/1},
                    {"response message limit", fun response_messages_test/1},
                    {"response body limit", fun response_body_test/1},
                    {"client stream idle timeout", fun client_idle_test/1},
                    {"a slow process is no idle server", fun slow_process_test/1},
                    {"a slow handler is no idle client", fun slow_handler_test/1}
                ]
            ]
        end}.

-define(IDLE(Side), #{code := unavailable, message := <<Side, " stream idle timeout">>}).

%% A client-streaming handler waiting for a request that does not come
%% gets an `unavailable` status, which ends the call.
quiet_requests_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 10000}),
    ok = trevrpc_client:send(Call, <<"a">>),
    Started = erlang:monotonic_time(millisecond),
    ?assertMatch({error, ?IDLE("request")}, trevrpc_client:recv(Call)),
    ?assert(erlang:monotonic_time(millisecond) - Started >= 900).

%% So does a bidirectional one, whose own silence is bound too: either may end
%% the call first.
quiet_bidi_test(#{channel := Channel}) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?BIDI, #{timeout => 10000}),
    ok = trevrpc_client:send(Call, <<"a">>),
    ?assertEqual({ok, <<"a">>}, trevrpc_client:recv(Call)),
    ?assertMatch({error, #{code := unavailable}}, trevrpc_client:recv(Call)).

%% A handler that sends nothing is stopped, whatever it waits for.
quiet_handler_test(#{channel := Channel}) ->
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{timeout => 10000}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(Call)),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end
    after
        unregister(trevrpc_e2e_parked)
    end.

%% A stream whose messages come within the timeout runs past it, on the
%% response side and on the request side.
busy_streams_test(#{channel := Channel}) ->
    {ok, Ticks} = trevrpc_client:server_stream(Channel, ?TICK, <<"15:100">>, #{timeout => 10000}),
    ?assertEqual(lists:duplicate(15, {ok, <<"tick">>}) ++ [{eof, #{}}], recv_all(Ticks)),
    {ok, Call} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, #{timeout => 10000}),
    send_every(Call, 100, 15),
    ?assertEqual({ok, <<"aaaaaaaaaaaaaaa:15">>}, trevrpc_client:close_and_recv(Call)).

send_every(Call, Interval, Count) ->
    lists:foreach(
        fun(_) ->
            timer:sleep(Interval),
            ok = trevrpc_client:send(Call, <<"a">>)
        end,
        lists:seq(1, Count)
    ).

%% A handler whose responses wait for a client that does not read them is
%% not idle: the call goes on once the client reads.
blocked_write_test(#{channel := Channel}) ->
    Message = binary:copy(<<0>>, 1048576),
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?SERVER_STREAM, <<"20:", Message/binary>>, #{timeout => 20000}
    ),
    timer:sleep(2500),
    Sizes = [
        case Received of
            {ok, Response} -> {ok, byte_size(Response)};
            End -> End
        end
     || Received <- recv_all(Call)
    ],
    ?assertEqual(lists:duplicate(20, {ok, byte_size(Message)}) ++ [{eof, #{}}], Sizes).

response_messages_test(#{channel := Channel}) ->
    Opts = #{timeout => 5000, max_response_messages => 3},
    {ok, Exact} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:s">>, Opts),
    ?assertEqual(lists:duplicate(3, {ok, <<"s">>}) ++ [{eof, #{}}], recv_all(Exact)),
    {ok, Over} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"5:s">>, Opts),
    ?assertEqual(
        lists:duplicate(3, {ok, <<"s">>}) ++
            [
                {error, #{
                    code => resource_exhausted,
                    message => <<"response stream exceeded maximum of 3 messages">>
                }}
            ],
        recv_all(Over)
    ).

%% Bytes count decompressed; the byte past the most ends the call.
response_body_test(#{channel := Channel}) ->
    Opts = #{timeout => 5000, max_response_stream_body_size => 10},
    {ok, Exact} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"2:abcde">>, Opts),
    ?assertEqual([{ok, <<"abcde">>}, {ok, <<"abcde">>}, {eof, #{}}], recv_all(Exact)),
    {ok, Over} = trevrpc_client:server_stream(Channel, ?SERVER_STREAM, <<"3:abcd">>, Opts),
    ?assertEqual(
        [
            {ok, <<"abcd">>},
            {ok, <<"abcd">>},
            {error, #{
                code => resource_exhausted,
                message => <<"response stream exceeded maximum body size of 10 bytes">>
            }}
        ],
        recv_all(Over)
    ).

%% The client's own idle timeout, on a server without one; it cancels the
%% call. The waits of recv/2 since the last frame count towards it
%% together: two waits that end 1.5 s before it time out, and a third
%% shorter than the timeout reaches it, which it would not if each wait
%% started the timeout again. Only the first two depend on timing: they
%% fail only if they run 1.5 s late between them.
client_idle_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{stream_idle_timeout => 3000}),
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        ?assertEqual(timeout, trevrpc_client:recv(Call, 750)),
        ?assertEqual(timeout, trevrpc_client:recv(Call, 750)),
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(Call, 2900)),
        receive
            {'DOWN', Monitor, process, Handler, Reason} -> ?assertEqual(killed, Reason)
        after 5000 -> error(handler_alive)
        end,
        %% Frames reset it: a 2.5 s wait after a frame stays within it,
        %% which it would not if the timeout went on from the 750 ms wait
        %% before the frame. Whether a wait times out or idles compares
        %% the two deadlines, not when the wait ends, so only the echo of
        %% "b" depends on timing: it fails only if it comes 2.25 s late.
        %% The echo of "a" reads the headers first, so that the timeout
        %% starts with the 750 ms wait.
        {ok, Echo} = trevrpc_client:bidi(Channel, ?BIDI, #{stream_idle_timeout => 3000}),
        ok = trevrpc_client:send(Echo, <<"a">>),
        ?assertEqual({ok, <<"a">>}, trevrpc_client:recv(Echo)),
        ?assertEqual(timeout, trevrpc_client:recv(Echo, 750)),
        ok = trevrpc_client:send(Echo, <<"b">>),
        ?assertEqual({ok, <<"b">>}, trevrpc_client:recv(Echo)),
        ?assertEqual(timeout, trevrpc_client:recv(Echo, 2500)),
        ok = trevrpc_client:close_send(Echo),
        ?assertEqual([{eof, #{}}], recv_all(Echo))
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The client's idle timeout counts only while the process waits: the calls
%% outlast a pause longer than it, whatever they did before, and end once the
%% process waits for a server that stays quiet. `recv/2` with 0 finds a call
%% that ended without waiting for it. Only answers that take 3 s, or two waits
%% that end 1.5 s late between them, would fail it on a busy machine.
slow_process_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    Parked = fun() ->
        receive
            {parked, _} -> ok
        after 5000 -> error(not_parked)
        end
    end,
    try
        Opts = #{stream_idle_timeout => 3000},
        %% Nobody waited for anything of this one, not even the headers.
        {ok, Unread} = trevrpc_client:bidi(Channel, ?PARK, Opts),
        ok = Parked(),
        %% One whose waits were given up, which add up.
        {ok, GivenUp} = trevrpc_client:bidi(Channel, ?PARK, Opts),
        ok = Parked(),
        ?assertEqual(timeout, trevrpc_client:recv(GivenUp, 750)),
        ?assertEqual(timeout, trevrpc_client:recv_timed(GivenUp, 750)),
        %% Ones whose waits brought a message.
        {ok, Echo} = trevrpc_client:bidi(Channel, ?BIDI, Opts),
        Echoes = fun(Message) ->
            ok = trevrpc_client:send(Echo, Message),
            ?assertEqual({ok, Message}, trevrpc_client:recv(Echo))
        end,
        ok = Echoes(<<"a">>),
        ok = Echoes(<<"b">>),
        {ok, Quiet} = trevrpc_client:server_stream(
            Channel, ?FALL_QUIET, <<"3">>, Opts#{message_timing => true}
        ),
        ?assertEqual({ok, #{<<"x-quiet">> => <<"soon">>}}, trevrpc_client:headers(Quiet)),
        [?assertMatch({ok, <<"m">>, #{}}, trevrpc_client:recv_timed(Quiet)) || _ <- [1, 2, 3]],
        ok = Parked(),
        {ok, Sent} = trevrpc_client:client_stream(Channel, ?CLIENT_STREAM, Opts),
        ok = trevrpc_client:send(Sent, <<"a">>),

        timer:sleep(4000),
        [
            ?assertEqual({Name, timeout}, {Name, trevrpc_client:recv(Call, 0)})
         || {Name, Call} <- [
                {unread, Unread}, {given_up, GivenUp}, {echo, Echo}, {quiet, Quiet}, {sent, Sent}
            ]
        ],
        ok = Echoes(<<"c">>),
        ?assertEqual({ok, <<"a:1">>}, trevrpc_client:close_and_recv(Sent)),
        %% Shorter than the timeout, so it ends only with the waits before.
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(GivenUp, 2900)),
        ?assertMatch({error, ?IDLE("response")}, trevrpc_client:recv(Quiet, 20000))
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The request side of a server's idle timeout counts only while the handler
%% waits: the handlers outlast a pause longer than it, whatever they did before,
%% and get what arrived in it and after it. One that then waits for a client that
%% stays quiet still gets the status. Only messages that take 3 s, or responses
%% that come 2.5 s late, would fail it on a busy machine.
slow_handler_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{stream_idle_timeout => 3000}),
    Channel = connect(Credentials, Server),
    register(trevrpc_e2e_parked, self()),
    Start = fun(Open, Method) ->
        {ok, Call} = trevrpc_client:Open(Channel, Method, #{timeout => 60000}),
        receive
            {parked, Handler} -> {Call, Handler}
        after 5000 -> error(not_parked)
        end
    end,
    Receives = fun(Handler) ->
        Handler ! {recv, self()},
        receive
            {Handler, Received} -> Received
        after 20000 -> error(nothing_received)
        end
    end,
    Send = fun({Call, _}, Message) -> ok = trevrpc_client:send(Call, Message) end,
    try
        %% Its handler asks for nothing before the pause.
        {_, UnreadHandler} = Unread = Start(client_stream, ?DRIVEN_UPLOAD),
        %% Those of the others got a message.
        {UploadCall, UploadHandler} = Upload = Start(client_stream, ?DRIVEN_UPLOAD),
        {_, ChatHandler} = Chat = Start(bidi, ?DRIVEN_BIDI),
        %% The requests of this one end before its handler asks for the last.
        {ClosedCall, ClosedHandler} = Closed = Start(client_stream, ?DRIVEN_UPLOAD),
        [Send(Call, <<"a">>) || Call <- [Upload, Chat, Closed]],
        [
            ?assertEqual({ok, <<"a">>}, Receives(Handler))
         || Handler <- [UploadHandler, ChatHandler, ClosedHandler]
        ],
        Send(Closed, <<"b">>),
        ok = trevrpc_client:close_send(ClosedCall),

        %% A bidirectional handler must not be silent itself.
        lists:foreach(
            fun(_) ->
                ChatHandler ! {send, <<"tick">>},
                timer:sleep(500)
            end,
            lists:seq(1, 8)
        ),

        ?assertEqual({ok, <<"b">>}, Receives(ClosedHandler)),
        ?assertEqual(eof, Receives(ClosedHandler)),
        [Send(Call, <<"b">>) || Call <- [Unread, Upload, Chat]],
        [
            ?assertEqual({ok, <<"b">>}, Receives(Handler))
         || Handler <- [UnreadHandler, UploadHandler, ChatHandler]
        ],
        Quiet = Receives(UploadHandler),
        ?assertMatch({error, ?IDLE("request")}, Quiet),
        UploadHandler ! {return, Quiet},
        ?assertMatch({error, ?IDLE("request")}, trevrpc_client:recv(UploadCall))
    after
        unregister(trevrpc_e2e_parked),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%%% Address validation

address_validation_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            [
                {timeout, 30, fun() -> retries_unvalidated_addresses(Credentials) end},
                {timeout, 30, fun() -> no_retry_by_default(Credentials) end},
                {timeout, 60, fun() -> retries_above_a_rate(Credentials) end},
                {timeout, 30, fun() -> validate_all_wins_over_rate(Credentials) end},
                fun() -> address_validation_checked(Credentials) end
            ]
        end}.

%% With `validate_all_addresses`, the server answers a client's first
%% Initial with a Retry, and the call goes through once the client sent it
%% back with the Retry's token.
retries_unvalidated_addresses(Credentials) ->
    Server = start_server(Credentials, #{validate_all_addresses => true}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(retry, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

no_retry_by_default(Credentials) ->
    Server = start_server(Credentials, #{}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(initial, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% With `address_validation_rate => 1`, the first attempt goes through with an
%% Initial, and one of those that come right after it is answered with a Retry.
retries_above_a_rate(Credentials) ->
    Server = start_server(Credentials, #{address_validation_rate => 1}),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(initial, relayed_call(Relay, Credentials)),
        ok = until_retry(Relay, Credentials, 100)
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

until_retry(_Relay, _Credentials, 0) ->
    error(no_retry);
until_retry(Relay, Credentials, Attempts) ->
    case relayed_call(Relay, Credentials) of
        retry -> ok;
        initial -> until_retry(Relay, Credentials, Attempts - 1)
    end.

%% With both options, every attempt is asked, as in the Go server.
validate_all_wins_over_rate(Credentials) ->
    Server = start_server(Credentials, #{
        validate_all_addresses => true, address_validation_rate => 100
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    try
        ?assertEqual(retry, relayed_call(Relay, Credentials))
    after
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

address_validation_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, Option}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                Option => Value
            })
        )
     || {Option, Values} <- [
            {validate_all_addresses, [always, 1, <<"true">>]},
            {address_validation_rate, [0, -1, 1000000001, 1.5, infinity, <<"10">>]}
        ],
        Value <- Values
    ],
    %% The rates at both ends of the range are accepted.
    _ = [
        trevrpc_server:stop(start_server(Credentials, #{address_validation_rate => Rate}))
     || Rate <- [1, 1000000000]
    ],
    ok.

port(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    Port.

%% Makes a unary call on a channel of its own through `Relay`, and returns
%% the type of the first Initial or Retry packet the server sent it.
relayed_call(Relay, Credentials) ->
    ok = trevrpc_test_relay:watch(Relay),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        )
    after
        trevrpc_channel:close(Channel)
    end,
    trevrpc_test_relay:seen(Relay).

%% A QUIC channel to the server through `Relay`.
relayed_channel(Relay, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => trevrpc_test_relay:port(Relay),
        transport => quic,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials),
        max_quic_connections => 1
    }),
    Channel.

%%% PROXY protocol

proxy_protocol_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            trevrpc_test_tls:credentials()
        end,
        fun(Credentials) ->
            V6 = <<16#2001:16, 16#db8:16, 0:80, 7:16, 0:128, 50000:16, 443:16>>,
            [
                {"a version 1 header names the client of a QMux connection", fun() ->
                    proxied_peer(
                        Credentials,
                        {<<"PROXY TCP4 192.0.2.1 127.0.0.1 51234 443\r\n">>, apart},
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a version 1 header and the ClientHello in one segment", fun() ->
                    proxied_peer(
                        Credentials,
                        {<<"PROXY TCP4 192.0.2.1 127.0.0.1 51234 443\r\n">>, together},
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a version 2 header names an IPv6 client", fun() ->
                    proxied_peer(
                        Credentials,
                        {proxy_v2(1, 16#21, V6), together},
                        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 7}, 50000}
                    )
                end},
                {"a trusted proxy's connection without a header is closed", fun() ->
                    missing_proxy_header(Credentials)
                end},
                {"other peers are never read for a header", fun() ->
                    untrusted_peer(Credentials)
                end},
                fun() -> trusted_tcp_proxies_checked(Credentials) end,
                {"a UDP header names the client of a QUIC connection", fun() ->
                    udp_proxied_peer(
                        Credentials,
                        proxy_v2(1, 16#12, <<192, 0, 2, 1, 127, 0, 0, 1, 51234:16, 443:16>>),
                        {{192, 0, 2, 1}, 51234}
                    )
                end},
                {"a UDP header names an IPv6 client", fun() ->
                    udp_proxied_peer(
                        Credentials,
                        proxy_v2(1, 16#22, V6),
                        {{16#2001, 16#db8, 0, 0, 0, 0, 0, 7}, 50000}
                    )
                end},
                {"a trusted UDP proxy's datagrams without a header are dropped", fun() ->
                    udp_missing_proxy_header(Credentials)
                end},
                {"UDP peers outside the trusted networks are never read for a header", fun() ->
                    udp_untrusted_peer(Credentials)
                end},
                {"a proxied connection moves a large request through the headers", fun() ->
                    udp_proxied_large_call(Credentials)
                end},
                {"a header forged later does not move a connection to another client", fun() ->
                    udp_forged_header_keeps_peer(Credentials)
                end},
                {"a dual-stack socket's IPv4 proxies name their clients", fun() ->
                    udp_dual_stack_peer(Credentials)
                end},
                fun() -> trusted_udp_proxies_checked(Credentials) end
            ]
        end}.

proxy_v2(Command, Family, Block) ->
    <<"\r\n\r\n\0\r\nQUIT\n", 2:4, Command:4, Family, (byte_size(Block)):16, Block/binary>>.

%% An authorizer that sends the test each call's peer.
peer_reporter() ->
    Test = self(),
    fun(#{peer := Peer}) ->
        Test ! {peer, Peer},
        ok
    end.

reported_peer() ->
    receive
        {peer, Peer} -> Peer
    after 5000 -> error(no_peer)
    end.

%% A QMux call through a proxy that sends `Header` gets the client `Peer`
%% the header names, or with `proxy` the proxy's own address.
proxied_peer(Credentials, Header, Peer) ->
    Server = start_server(Credentials, #{
        trusted_tcp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Proxy = tcp_proxy(TcpPort, Header),
    Channel = tcp_channel(Server, tcp_proxy_port(Proxy), Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch({ok, <<"hello">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{})),
        case Peer of
            proxy -> ?assertMatch({{127, 0, 0, 1}, _}, reported_peer());
            _ -> ?assertEqual(Peer, reported_peer())
        end
    after
        trevrpc_channel:close(Channel),
        tcp_proxy_stop(Proxy),
        trevrpc_server:stop(Server)
    end.

%% A connection from a trusted network that starts with a TLS handshake
%% rather than a header never connects.
missing_proxy_header(Credentials) ->
    Server = start_server(Credentials, #{trusted_tcp_proxies => [<<"127.0.0.1/32">>]}),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Channel = tcp_channel(Server, TcpPort, Credentials),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A connection from outside the trusted networks is served as it is, with
%% its own address.
untrusted_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_tcp_proxies => [<<"10.0.0.0/8">>, <<"::1/128">>], authorizer => peer_reporter()
    }),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    Channel = tcp_channel(Server, TcpPort, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch({ok, <<"hello">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{})),
        ?assertMatch({{127, 0, 0, 1}, _}, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

trusted_tcp_proxies_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, trusted_tcp_proxies}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                trusted_tcp_proxies => Value
            })
        )
     || Value <- [<<"10.0.0.0/8">>, [<<"10.0.0.0">>], [{{10, 0, 0, 0}, 33}], [{10, 0, 0, 0}]]
    ],
    ok.

trusted_udp_proxies_checked(Credentials) ->
    _ = [
        ?assertEqual(
            {error, {invalid_option, trusted_udp_proxies}},
            trevrpc_server:start(#{
                cert => maps:get(cert, Credentials),
                key => maps:get(key, Credentials),
                routes => routes(),
                trusted_udp_proxies => Value
            })
        )
     || Value <- [<<"10.0.0.0/8">>, [<<"10.0.0.0">>], [{{10, 0, 0, 0}, 33}], [{10, 0, 0, 0}]]
    ],
    ok.

%% A QUIC call through a UDP load balancer that puts `Header` in front of
%% every datagram gets the client `Peer` the header names, or with `proxy`
%% the load balancer's own address.
udp_proxied_peer(Credentials, Header, Peer) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    ok = trevrpc_test_relay:set_header(Relay, Header),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        case Peer of
            proxy -> ?assertMatch({{127, 0, 0, 1}, _}, reported_peer());
            _ -> ?assertEqual(Peer, reported_peer())
        end
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% Datagrams from a trusted network that carry no header are dropped, so
%% the client never connects. The server reports the first drop as soon as it
%% happens, which the test waits for instead of a time.
udp_missing_proxy_header(Credentials) ->
    Server = start_server(Credentials, #{trusted_udp_proxies => [<<"127.0.0.1/32">>]}),
    Relay = trevrpc_test_relay:start(port(Server)),
    Primary = logger:get_primary_config(),
    ok = logger:add_handler(?MODULE, ?MODULE, #{
        config => self(),
        level => all,
        filters => [{trevrpc, {fun logger_filters:domain/2, {log, sub, [trevrpc]}}}],
        filter_default => stop
    }),
    ok = logger:set_primary_config(level, all),
    Channel = relayed_channel(Relay, Credentials),
    try
        receive
            {report, #{phase := runtime, message := Message}, warning} ->
                ?assertMatch({_, _}, binary:match(Message, <<"trusted UDP proxies">>))
        after 10000 -> error(no_report)
        end,
        ?assertEqual(none, trevrpc_channel:transport(Channel))
    after
        ok = logger:remove_handler(?MODULE),
        ok = logger:set_primary_config(Primary),
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

log(#{level := Level, msg := {report, Report}}, #{config := Pid}) ->
    Pid ! {report, Report, Level};
log(_Event, _Config) ->
    ok.

%% Datagrams from outside the trusted networks are served as they are, with
%% their own address.
udp_untrusted_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"10.0.0.0/8">>, <<"::1/128">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        ?assertMatch({{127, 0, 0, 1}, _}, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The client of a QUIC connection is the one that the datagrams named when a
%% call first asked, and a header that names another client later, as a
%% forged one could, does not move the connection: the table does take the
%% new client, and a second call on the connection still sees the first.
udp_forged_header_keeps_peer(Credentials) ->
    Server = start_server(Credentials, #{
        trusted_udp_proxies => [<<"127.0.0.0/8">>], authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    First = {{192, 0, 2, 1}, 51234},
    Forged = {{198, 51, 100, 66}, 666},
    ok = trevrpc_test_relay:set_header(Relay, udp_header(First)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"one">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"one">>, #{timeout => 5000})
        ),
        ?assertEqual(First, reported_peer()),
        ok = trevrpc_test_relay:set_header(Relay, udp_header(Forged)),
        ?assertMatch(
            {ok, <<"two">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"two">>, #{timeout => 5000})
        ),
        ?assertEqual(First, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A server on a dual-stack `::` socket sees an IPv4 proxy's address as an
%% IPv4-mapped IPv6 one, both in the datagram filter and in the connection's
%% peername, so the table's key matches and the client the header names is
%% found.
udp_dual_stack_peer(Credentials) ->
    Server = start_server(Credentials, #{
        ip => {0, 0, 0, 0, 0, 0, 0, 0},
        trusted_udp_proxies => [<<"127.0.0.0/8">>],
        authorizer => peer_reporter()
    }),
    Relay = trevrpc_test_relay:start(port(Server)),
    Client = {{192, 0, 2, 1}, 51234},
    ok = trevrpc_test_relay:set_header(Relay, udp_header(Client)),
    Channel = relayed_channel(Relay, Credentials),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, <<"hello">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => 5000})
        ),
        ?assertEqual(Client, reported_peer())
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% The version 2 header of a UDP load balancer for `Client`.
udp_header({{A, B, C, D}, Port}) ->
    proxy_v2(1, 16#12, <<A, B, C, D, 127, 0, 0, 1, Port:16, 443:16>>).

%% A request of a few hundred datagrams, every one with a header in front
%% of it, arrives whole.
udp_proxied_large_call(Credentials) ->
    Server = start_server(Credentials, #{trusted_udp_proxies => [<<"127.0.0.0/8">>]}),
    Relay = trevrpc_test_relay:start(port(Server)),
    ok = trevrpc_test_relay:set_header(
        Relay, proxy_v2(1, 16#12, <<192, 0, 2, 1, 127, 0, 0, 1, 51234:16, 443:16>>)
    ),
    Channel = relayed_channel(Relay, Credentials),
    Request = binary:copy(<<"0123456789abcdef">>, 32768),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 10000),
        ?assertMatch(
            {ok, Request, _},
            trevrpc_client:unary(Channel, ?UNARY, Request, #{timeout => 20000})
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_test_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

%% A QMux channel to the server through the TCP port `TcpPort`.
tcp_channel(Server, TcpPort, Credentials) ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => port(Server),
        tcp_port => TcpPort,
        transport => tcp,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    Channel.

%% A TCP load balancer in front of the server's TCP port `TcpPort` that
%% starts each connection it forwards with `Header`: `apart` sends it on its
%% own as soon as it connects, and `together` sends it with the client's
%% first bytes, its TLS ClientHello, in one segment, which the server reads
%% past the header in one go.
tcp_proxy(TcpPort, Header) ->
    Test = self(),
    Pid = spawn(fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {ip, {127, 0, 0, 1}}, {active, false}]),
        {ok, Port} = inet:port(Listen),
        Test ! {self(), Port},
        tcp_proxy_accept(Listen, TcpPort, Header)
    end),
    receive
        {Pid, Port} -> {Pid, Port}
    after 5000 -> error(tcp_proxy_start)
    end.

tcp_proxy_port({_Pid, Port}) ->
    Port.

%% The proxy's process owns every socket, and the pipes are linked to it,
%% so they all go with it.
tcp_proxy_stop({Pid, _Port}) ->
    exit(Pid, kill),
    ok.

tcp_proxy_accept(Listen, TcpPort, {Header, Mode} = Proxy) ->
    {ok, Client} = gen_tcp:accept(Listen),
    {ok, Server} = gen_tcp:connect({127, 0, 0, 1}, TcpPort, [binary, {active, false}]),
    ok =
        case Mode of
            apart ->
                gen_tcp:send(Server, Header);
            together ->
                {ok, Hello} = gen_tcp:recv(Client, 0, 5000),
                gen_tcp:send(Server, <<Header/binary, Hello/binary>>)
        end,
    _ = spawn_link(fun() -> tcp_pipe(Client, Server) end),
    _ = spawn_link(fun() -> tcp_pipe(Server, Client) end),
    tcp_proxy_accept(Listen, TcpPort, Proxy).

tcp_pipe(From, To) ->
    case gen_tcp:recv(From, 0) of
        {ok, Data} ->
            _ = gen_tcp:send(To, Data),
            tcp_pipe(From, To);
        {error, _} ->
            _ = gen_tcp:shutdown(To, write),
            ok
    end.

%%% Congestion control

congestion_control_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            logger:set_primary_config(level, none),
            trevrpc_test_tls:credentials()
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> congestion_controls(Credentials) end},
                {timeout, 30, fun() -> unknown_congestion_control(Credentials) end}
            ]
        end}.

%% A channel and a server each send with the congestion controller they were
%% given, in either combination.
congestion_controls(Credentials) ->
    Big = binary:copy(<<"x">>, 1 bsl 20),
    lists:foreach(
        fun({ClientControl, ServerControl}) ->
            Server = start_server(Credentials, #{congestion_control => ServerControl}),
            {ok, Channel} = trevrpc_channel:start(
                (ports(Server))#{
                    host => {127, 0, 0, 1},
                    transport => quic,
                    server_name => "localhost",
                    cacerts => maps:get(cacerts, Credentials),
                    congestion_control => ClientControl
                }
            ),
            try
                ok = trevrpc_channel:wait_until_ready(Channel, 30000),
                ?assertMatch(
                    {ok, Big, _},
                    trevrpc_client:unary(Channel, ?UNARY, Big, #{}),
                    {ClientControl, ServerControl}
                )
            after
                trevrpc_channel:close(Channel),
                trevrpc_server:stop(Server)
            end
        end,
        [{bbr3, cubic}, {cubic, bbr3}, {bbr3, bbr3}]
    ).

%% A congestion controller that QUIC connections do not have fails the start
%% of a server and of a channel.
unknown_congestion_control(#{cert := Cert, key := Key}) ->
    ?assertEqual(
        {error, {invalid_option, congestion_control}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => Cert,
            key => Key,
            routes => routes(),
            congestion_control => reno
        })
    ),
    ?assertEqual(
        {error, {invalid_option, congestion_control}},
        trevrpc_channel:start(#{host => {127, 0, 0, 1}, port => 4433, congestion_control => reno})
    ).

%%% Transport selection

transport_selection_test_() ->
    {setup,
        fun() ->
            {ok, _} = application:ensure_all_started(trevrpc),
            logger:set_primary_config(level, none),
            trevrpc_test_tls:credentials()
        end,
        fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
            [
                {timeout, 30, fun() -> auto_prefers_quic(Credentials) end},
                {timeout, 30, fun() -> auto_falls_back_to_qmux(Credentials) end},
                {timeout, 30, fun() -> tcp_off(Credentials) end},
                {timeout, 30, fun() -> self_signed(quic) end},
                {timeout, 30, fun() -> self_signed(tcp) end},
                {timeout, 30, fun() -> expired_self_signed(Credentials) end}
            ]
        end}.

%% With both transports up, QUIC wins the race: QMux only starts after the
%% fallback delay.
auto_prefers_quic(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials#{transport => auto}, Server),
    try
        ?assertEqual(quic, trevrpc_channel:transport(Channel)),
        ?assertMatch({ok, <<"q">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"q">>, #{}))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A UDP port that swallows every datagram stands in for a network that
%% drops QUIC: the channel connects over QMux once the fallback delay
%% passed, without waiting for QUIC to time out.
auto_falls_back_to_qmux(Credentials) ->
    Server = start_server(Credentials, #{}),
    {ok, Sink} = gen_udp:open(0, [{ip, {127, 0, 0, 1}}, {active, false}]),
    {ok, SinkPort} = inet:port(Sink),
    #{tcp_port := TcpPort} = ports(Server),
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => SinkPort,
        tcp_port => TcpPort,
        fallback_delay => 50,
        connect_timeout => 20000,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    }),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 5000),
        ?assertEqual(qmux, trevrpc_channel:transport(Channel)),
        ?assertMatch({ok, <<"t">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"t">>, #{}))
    after
        trevrpc_channel:close(Channel),
        gen_udp:close(Sink),
        trevrpc_server:stop(Server)
    end.

%% A server without TCP serves QUIC alone: a QMux-only channel never
%% connects.
tcp_off(Credentials) ->
    Server = start_server(Credentials, #{tcp => false}),
    {ok, Port} = trevrpc_server:port(Server),
    Opts = #{
        host => {127, 0, 0, 1},
        port => Port,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials)
    },
    {ok, Auto} = trevrpc_channel:start(Opts),
    {ok, Tcp} = trevrpc_channel:start(Opts#{transport => tcp}),
    try
        ?assertEqual({error, disabled}, trevrpc_server:tcp_port(Server)),
        ok = trevrpc_channel:wait_until_ready(Auto, 30000),
        ?assertEqual(quic, trevrpc_channel:transport(Auto)),
        ?assertMatch({error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Tcp, 500))
    after
        trevrpc_channel:close(Auto),
        trevrpc_channel:close(Tcp),
        trevrpc_server:stop(Server)
    end.

%% A self-signed server certificate the client trusts by itself is accepted,
%% but still only for its own host name.
self_signed(Transport) ->
    Credentials = (trevrpc_test_tls:self_signed())#{transport => Transport},
    Server = start_server(Credentials, #{}),
    Channel = connect(Credentials, Server),
    Other = start_channel(Server, Credentials),
    ok = trevrpc_channel:close(Other),
    {ok, Wrong} = trevrpc_channel:start(
        (ports(Server))#{
            host => {127, 0, 0, 1},
            transport => Transport,
            server_name => "elsewhere",
            cacerts => maps:get(cacerts, Credentials)
        }
    ),
    try
        ?assertMatch({ok, <<"s">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"s">>, #{})),
        ?assertMatch({error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Wrong, 1000))
    after
        trevrpc_channel:close(Wrong),
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% Trusting a self-signed certificate by itself does not make it valid after
%% it expired.
expired_self_signed(_Credentials) ->
    Credentials = (trevrpc_test_tls:self_signed([{validity, {{2020, 1, 1}, {2020, 1, 2}}}]))#{
        transport => tcp
    },
    Server = start_server(Credentials, #{}),
    Channel = start_channel(Server, Credentials),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.
