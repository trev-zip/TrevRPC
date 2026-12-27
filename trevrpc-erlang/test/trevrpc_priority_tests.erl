%% The priority of calls, over native QUIC and QMux: what a priority may be,
%% and the priorities that handlers read, as the client gives and changes
%% them. The Rust runtime's tests cover what priorities do to streams.
-module(trevrpc_priority_tests).

-include_lib("eunit/include/eunit.hrl").

-define(REPORT, <<"/test.Priority/Report">>).
-define(DEFAULTED, <<"/test.Priority/Defaulted">>).
-define(WATCH, <<"/test.Priority/Watch">>).
-define(AWAIT, <<"/test.Priority/Await">>).
-define(REPORT_UNARY, <<"/test.Priority/ReportUnary">>).
-define(COLLECT, <<"/test.Priority/Collect">>).

%%% Specs

new_test_() ->
    [
        ?_assertEqual({ok, #{urgency => 3, incremental => false}}, trevrpc_priority:new(#{})),
        ?_assertEqual(
            {ok, #{urgency => 0, incremental => true}},
            trevrpc_priority:new(#{urgency => 0, incremental => true})
        ),
        ?_assertEqual(
            {ok, #{urgency => 7, incremental => false}}, trevrpc_priority:new(#{urgency => 9})
        ),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => -1})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => high})),
        ?_assertEqual(error, trevrpc_priority:new(#{incremental => yes})),
        ?_assertEqual(error, trevrpc_priority:new(#{urgency => 1, weight => 2})),
        ?_assertEqual(error, trevrpc_priority:new(3))
    ].

invalid_route_priority_test() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:credentials(),
    Route = #{
        kind => bidirectional_streaming, handler => fun report/1, priority => #{urgency => -1}
    },
    ?assertEqual(
        {error, {route, ?REPORT, {invalid_priority, #{urgency => -1}}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => Cert,
            key => Key,
            tcp => false,
            routes => #{?REPORT => Route}
        })
    ).

%%% Calls

priority_test_() ->
    [
        {setup, fun() -> setup(Transport) end, fun cleanup/1, fun(#{channel := Channel}) ->
            [
                {
                    lists:concat([Name, " over ", Transport]),
                    {timeout, 30, fun() -> Test(Channel) end}
                }
             || {Name, Test} <- [
                    {"the handler reads the call's priority", fun call_priority_case/1},
                    {"the handler sets its response's priority", fun handler_case/1},
                    {"an invalid priority fails the call", fun invalid_case/1},
                    {"a server stream's priority changes as it runs", fun server_stream_case/1},
                    {"a server stream's priority changes before its first response", fun(C) ->
                        unread_case(C, 0)
                    end},
                    %% More than the runtime sends ahead of what a process took.
                    {"a server stream's priority changes while nobody reads it", fun(C) ->
                        unread_case(C, 1000)
                    end},
                    {"a server stream that asked for no updates keeps its priority",
                        fun no_updates_case/1},
                    {"the latest of several changes wins", fun client_stream_case/1},
                    {"a change after the requests, or the call, does nothing", fun closed_case/1},
                    {"only the call's process may change it, to a priority", fun misuse_case/1}
                ]
            ]
        end}
     || Transport <- [quic, tcp]
    ].

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    Credentials = trevrpc_test_tls:credentials(),
    Report = #{kind => bidirectional_streaming, handler => fun report/1},
    Server = trevrpc_test_support:start_server(Credentials, #{}, #{
        routes => #{
            ?REPORT => Report,
            ?DEFAULTED => Report#{priority => #{urgency => 5, incremental => true}},
            ?WATCH => #{kind => server_streaming, handler => fun watch/2},
            ?AWAIT => #{kind => server_streaming, handler => fun await_change/2},
            ?REPORT_UNARY => #{
                kind => unary,
                handler => fun(_Request, Call) ->
                    {ok, term_to_binary(trevrpc_call:request_priority(Call))}
                end
            },
            ?COLLECT => #{kind => client_streaming, handler => fun(Call) -> collect(Call, []) end}
        }
    }),
    #{
        server => Server,
        channel => trevrpc_test_support:connect(Credentials#{transport => Transport}, Server)
    }.

cleanup(#{server := Server, channel := Channel}) ->
    trevrpc_channel:close(Channel),
    trevrpc_server:stop(Server),
    logger:set_primary_config(level, notice).

%% Answers each request: `report` with the call's request priority, and a
%% priority by setting it and answering with what that returned.
report(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, <<"report">>} ->
            ok = trevrpc_call:send(Call, term_to_binary(trevrpc_call:request_priority(Call))),
            report(Call);
        {ok, Spec} ->
            Set =
                try
                    trevrpc_call:set_priority(Call, binary_to_term(Spec))
                catch
                    error:badarg -> badarg
                end,
            ok = trevrpc_call:send(Call, term_to_binary(Set)),
            report(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.

%% Sends the call's request priority at once, and again each time it changes,
%% until it sent as many as the request says.
watch(Request, Call) ->
    watch(Call, binary_to_integer(Request), none).

watch(_Call, 0, _Seen) ->
    ok;
watch(Call, Left, Seen) ->
    case trevrpc_call:request_priority(Call) of
        Seen ->
            timer:sleep(1),
            watch(Call, Left, Seen);
        Priority ->
            ok = trevrpc_call:send(Call, term_to_binary(Priority)),
            watch(Call, Left - 1, Priority)
    end.

%% Sends as many messages as the request says, and then the priority once it
%% changed. It tells the process registered as the test when it read the first
%% priority, and the one it changed to.
await_change(Request, Call) ->
    _ = [
        ok = trevrpc_call:send(Call, <<"early">>)
     || _ <- lists:seq(1, binary_to_integer(Request))
    ],
    Before = trevrpc_call:request_priority(Call),
    ?MODULE ! watching,
    await_change(Call, Before, 1000).

await_change(Call, Before, Left) when Left > 0 ->
    case trevrpc_call:request_priority(Call) of
        Before ->
            timer:sleep(10),
            await_change(Call, Before, Left - 1);
        Priority ->
            ?MODULE ! {changed, Priority},
            ok = trevrpc_call:send(Call, term_to_binary(Priority))
    end.

%% Answers with the request priority the handler read at each request, once
%% the requests ended.
collect(Call, Seen) ->
    case trevrpc_call:recv(Call) of
        {ok, _} -> collect(Call, [trevrpc_call:request_priority(Call) | Seen]);
        eof -> {ok, term_to_binary(lists:reverse(Seen))};
        {error, Status} -> {error, Status}
    end.

%% Sends a request and returns the handler's answer.
ask(Call, Request) ->
    ok = trevrpc_client:send(Call, Request),
    next(Call).

next(Call) ->
    {ok, Answer} = trevrpc_client:recv(Call),
    binary_to_term(Answer).

finish(Call) ->
    ok = trevrpc_client:close_send(Call),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)).

opts(Priority) ->
    #{timeout => 10000, priority => Priority}.

%% A priority without `incremental` is not incremental, as in RFC 9218,
%% urgencies above 7 count as 7, and a route's default is the response's
%% alone.
call_priority_case(Channel) ->
    lists:foreach(
        fun({Method, Opts, Expected}) ->
            {ok, Call} = trevrpc_client:bidi(Channel, Method, Opts),
            ?assertEqual(Expected, ask(Call, <<"report">>)),
            finish(Call)
        end,
        [
            {?REPORT, opts(#{urgency => 6}), #{urgency => 6, incremental => false}},
            {?REPORT, opts(#{urgency => 100}), #{urgency => 7, incremental => false}},
            {?REPORT, #{timeout => 10000}, undefined},
            {?DEFAULTED, #{timeout => 10000}, undefined},
            {?DEFAULTED, opts(#{urgency => 0, incremental => true}), #{
                urgency => 0, incremental => true
            }}
        ]
    ),
    {ok, Unary, _} = trevrpc_client:unary(Channel, ?REPORT_UNARY, <<>>, opts(#{urgency => 1})),
    ?assertEqual(#{urgency => 1, incremental => false}, binary_to_term(Unary)).

%% The request's priority stays what the client sent.
handler_case(Channel) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, opts(#{urgency => 2})),
    ?assertEqual(ok, ask(Call, term_to_binary(#{urgency => 7}))),
    ?assertEqual(badarg, ask(Call, term_to_binary(#{urgency => -1}))),
    ?assertEqual(#{urgency => 2, incremental => false}, ask(Call, <<"report">>)),
    finish(Call).

invalid_case(Channel) ->
    Invalid = #{code => invalid_argument, message => <<"invalid priority option">>},
    {error, Bidi} = trevrpc_client:bidi(Channel, ?REPORT, opts(#{urgency => -1})),
    ?assertEqual(Invalid, maps:with([code, message], Bidi)),
    {error, Unary} = trevrpc_client:unary(Channel, ?REPORT_UNARY, <<>>, opts(urgent)),
    ?assertEqual(Invalid, maps:with([code, message], Unary)).

server_stream_case(Channel) ->
    Opts = (opts(#{urgency => 2}))#{priority_updates => true},
    {ok, Call} = trevrpc_client:server_stream(Channel, ?WATCH, <<"3">>, Opts),
    ?assertEqual(#{urgency => 2, incremental => false}, next(Call)),
    ok = trevrpc_client:set_priority(Call, #{urgency => 6, incremental => true}),
    ?assertEqual(#{urgency => 6, incremental => true}, next(Call)),
    ok = trevrpc_client:set_priority(Call, #{urgency => 9}),
    ?assertEqual(#{urgency => 7, incremental => false}, next(Call)),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)).

%% The change reaches the server although the call has read nothing.
unread_case(Channel, Early) ->
    true = register(?MODULE, self()),
    try
        Opts = (opts(#{urgency => 2}))#{priority_updates => true},
        {ok, Call} = trevrpc_client:server_stream(
            Channel, ?AWAIT, integer_to_binary(Early), Opts
        ),
        receive
            watching -> ok
        after 5000 -> error(not_watching)
        end,
        ok = trevrpc_client:set_priority(Call, #{urgency => 6}),
        Changed =
            receive
                {changed, Priority} -> Priority
            after 5000 -> error(not_changed)
            end,
        ?assertEqual(#{urgency => 6, incremental => false}, Changed),
        _ = [
            ?assertEqual({ok, <<"early">>}, trevrpc_client:recv(Call))
         || _ <- lists:seq(1, Early)
        ],
        ?assertEqual(Changed, next(Call)),
        ?assertMatch({eof, _}, trevrpc_client:recv(Call))
    after
        unregister(?MODULE)
    end.

no_updates_case(Channel) ->
    {ok, Call} = trevrpc_client:server_stream(
        Channel, ?WATCH, <<"2">>, (opts(#{urgency => 2}))#{timeout => 300}
    ),
    ?assertEqual(#{urgency => 2, incremental => false}, next(Call)),
    ?assertEqual(ok, trevrpc_client:set_priority(Call, #{urgency => 6})),
    ?assertMatch({error, #{code := deadline_exceeded}}, trevrpc_client:recv(Call)).

client_stream_case(Channel) ->
    {ok, Call} = trevrpc_client:client_stream(Channel, ?COLLECT, #{timeout => 10000}),
    ok = trevrpc_client:set_priority(Call, #{urgency => 2}),
    ok = trevrpc_client:send(Call, <<"a">>),
    ok = trevrpc_client:set_priority(Call, #{urgency => 1}),
    ok = trevrpc_client:set_priority(Call, #{urgency => 6, incremental => true}),
    ok = trevrpc_client:send(Call, <<"b">>),
    {ok, Seen} = trevrpc_client:close_and_recv(Call),
    ?assertMatch([_, #{urgency := 6, incremental := true}], binary_to_term(Seen)).

closed_case(Channel) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, opts(#{urgency => 2})),
    ok = trevrpc_client:close_send(Call),
    ?assertEqual(ok, trevrpc_client:set_priority(Call, #{urgency => 6})),
    ?assertMatch({eof, _}, trevrpc_client:recv(Call)),
    ?assertEqual(ok, trevrpc_client:set_priority(Call, #{urgency => 6})),
    {ok, Cancelled} = trevrpc_client:client_stream(Channel, ?COLLECT, #{timeout => 10000}),
    ok = trevrpc_client:cancel(Cancelled),
    ?assertEqual(ok, trevrpc_client:set_priority(Cancelled, #{urgency => 6})).

misuse_case(Channel) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?REPORT, opts(#{urgency => 2})),
    ?assertError(badarg, trevrpc_client:set_priority(Call, #{urgency => -1})),
    ?assertError(badarg, trevrpc_client:set_priority(Call, urgent)),
    {_, Monitor} = spawn_monitor(fun() ->
        ?assertError(not_owner, trevrpc_client:set_priority(Call, #{urgency => 1}))
    end),
    receive
        {'DOWN', Monitor, process, _, Reason} -> ?assertEqual(normal, Reason)
    end,
    ?assertEqual(#{urgency => 2, incremental => false}, ask(Call, <<"report">>)),
    finish(Call).
