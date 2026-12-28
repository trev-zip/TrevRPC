%% How servers and channels start, stop and find each other again, and the
%% limits a server holds its clients to.
-module(trevrpc_lifecycle_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Lifecycle/Unary">>).
-define(PARK, <<"/test.Lifecycle/Park">>).

lifecycle_test_() ->
    [
        {setup, fun() -> setup(Transport) end,
            fun(_) -> logger:set_primary_config(level, notice) end, fun(Credentials) ->
                [
                    {
                        lists:concat([Name, " over ", Transport]),
                        {timeout, 60, fun() ->
                            trevrpc_test_support:flush(),
                            Test(Credentials)
                        end}
                    }
                 || {Name, Test} <- [
                        {"calls past the stream limit are refused", fun stream_limit/1},
                        {"a request past the frame limit is refused", fun frame_limit/1},
                        {"a channel reconnects to the next server", fun shutdown_and_reconnect/1},
                        {"a channel tries every address of a host", fun every_address/1},
                        {"a channel takes an IPv6 address", fun ipv6_address/1},
                        {"subscribers see each state", fun subscriptions/1},
                        {"an untrusted server is refused", fun untrusted_server/1},
                        {"a stopped server is gone", fun stop_exits/1},
                        {"an exit signal stops a server", fun exit_signal_stops/1},
                        {"a normal exit signal does not", fun normal_exit_signal_ignored/1},
                        {"a server goes with the process it is linked to", fun linked_server/1},
                        {"a port in use fails the start", fun port_in_use/1},
                        {"a port that is none fails the start", fun invalid_ports/1},
                        {"a start that raises leaves nothing", fun raised_start/1},
                        {"a server that is killed is gone", fun killed_server/1},
                        {"a channel that is killed is closed", fun killed_channel/1},
                        {"callers forget the channels that are gone", fun forgotten_channels/1},
                        {"a killed handler fails a call that others hold", fun killed_handler/1},
                        {"a killed caller cancels a call that others hold", fun killed_caller/1},
                        {"a call that waits for room outlives a collection",
                            fun collected_while_sending/1},
                        {"a client stream needs one response and OK", fun sole_response/1},
                        {"a send after the call ended with OK says so", fun sent_after_ok/1}
                    ]
                ]
            end}
     || Transport <- [quic, tcp]
    ].

setup(Transport) ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    (trevrpc_test_tls:credentials())#{transport => Transport}.

start_server(Credentials, Opts) ->
    Test = self(),
    trevrpc_test_support:start_server(
        Credentials,
        #{
            routes => #{
                ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end},
                ?PARK => #{
                    kind => bidirectional_streaming,
                    handler => fun(_Call) ->
                        Test ! {parked, self()},
                        timer:sleep(infinity)
                    end
                }
            }
        },
        Opts
    ).

ports(Server) ->
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{port => Port, tcp_port => TcpPort}.

parked_call(Channel) ->
    {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
    receive
        {parked, _} -> Call
    after 5000 -> error(not_parked)
    end.

await_state(Channel, Expected) ->
    receive
        {trevrpc_channel, Channel, State} -> ?assertEqual(Expected, State)
    after 30000 -> error({no_state, Expected})
    end.

stream_limit(Credentials) ->
    Server = start_server(Credentials, #{max_streams_per_connection => 2}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        Calls = [parked_call(Channel) || _ <- [1, 2]],
        ?assertEqual(
            {error, #{
                code => unavailable, message => <<"too many concurrent streams on connection">>
            }},
            trevrpc_client:unary(Channel, ?UNARY, <<"x">>, #{timeout => 5000})
        ),
        lists:foreach(fun trevrpc_client:cancel/1, Calls)
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

frame_limit(Credentials) ->
    Server = start_server(Credentials, #{max_frame_size => 1024}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        ?assertMatch(
            {ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, binary:copy(<<"x">>, 1024), #{})
        ),
        ?assertEqual(
            {error, #{
                code => resource_exhausted, message => <<"frame length 1025 exceeds maximum 1024">>
            }},
            trevrpc_client:unary(Channel, ?UNARY, binary:copy(<<"x">>, 1025), #{timeout => 5000})
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% A call in flight when the server shuts down fails; the channel fails calls
%% while reconnecting, then reconnects to the next server on the same port.
shutdown_and_reconnect(Credentials) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 500}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 1}),
        Call = parked_call(Channel),
        Ports = ports(Server),
        ok = trevrpc_server:stop(Server),
        %% Its stream is reset, and then the connection closed.
        {error, #{code := Code}} = trevrpc_client:recv(Call),
        ?assert(lists:member(Code, [cancelled, unavailable])),
        %% Once the channel noticed the server is gone, calls fail at once.
        await_state(Channel, connecting),
        ?assertMatch(
            {error, #{code := unavailable}},
            trevrpc_client:unary(Channel, ?UNARY, <<>>, #{timeout => 1000})
        ),
        Server2 = start_server(Credentials, Ports),
        try
            await_state(Channel, {ready, 2}),
            ?assertEqual(2, trevrpc_channel:generation(Channel)),
            ?assertMatch(
                {ok, <<"again">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"again">>, #{})
            )
        after
            trevrpc_server:stop(Server2)
        end
    after
        trevrpc_channel:close(Channel)
    end.

%% `localhost' is `::1' as well as `127.0.0.1' on most systems, and the server
%% only listens on the latter. The TCP listener's host is resolved the same way
%% when it is named.
every_address(#{cacerts := CaCerts} = Credentials) ->
    Server = start_server(Credentials, #{}),
    #{port := Port, tcp_port := TcpPort} = ports(Server),
    Named = [
        #{tcp_host => Host, tcp_port => TcpPort}
     || Host <- ["localhost", <<"localhost">>, localhost, {127, 0, 0, 1}]
    ],
    try
        lists:foreach(
            fun(Tcp) ->
                called(Tcp#{
                    host => "localhost",
                    port => Port,
                    transport => maps:get(transport, Credentials),
                    cacerts => CaCerts
                })
            end,
            [#{} || TcpPort =:= Port] ++ Named
        )
    after
        trevrpc_server:stop(Server)
    end.

ipv6_address(#{cacerts := CaCerts} = Credentials) ->
    Loopback = {0, 0, 0, 0, 0, 0, 0, 1},
    case gen_udp:open(0, [inet6, {ip, Loopback}]) of
        {ok, Socket} ->
            ok = gen_udp:close(Socket),
            Server = start_server(Credentials, #{ip => Loopback}),
            try
                lists:foreach(
                    fun(Host) ->
                        called((ports(Server))#{
                            host => Host,
                            server_name => "localhost",
                            transport => maps:get(transport, Credentials),
                            cacerts => CaCerts
                        })
                    end,
                    [Loopback, "::1", <<"::1">>]
                )
            after
                trevrpc_server:stop(Server)
            end;
        %% The machine has no IPv6.
        {error, _} ->
            ok
    end.

called(Opts) ->
    {ok, Channel} = trevrpc_channel:connect(Opts, 5000),
    ?assertMatch({ok, <<"hello">>, _}, trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{})),
    ok = trevrpc_channel:close(Channel).

%% Subscribers get every change once, however often they subscribed, and a
%% last `closed`; an unsubscribed one gets nothing. A later call to the
%% channel returns only after every state message the channel sent before it,
%% so an empty mailbox then means none was sent.
subscriptions(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    ok = trevrpc_channel:subscribe(Channel),
    ok = trevrpc_channel:subscribe(Channel),
    await_state(Channel, {ready, 1}),
    await_state(Channel, {ready, 1}),
    Ports = ports(Server),
    ok = trevrpc_server:stop(Server),
    await_state(Channel, connecting),
    no_state(Channel),
    ok = trevrpc_channel:unsubscribe(Channel),
    Server2 = start_server(Credentials, Ports),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, 30000),
        no_state(Channel),
        ok = trevrpc_channel:subscribe(Channel),
        await_state(Channel, {ready, 2}),
        trevrpc_channel:close(Channel),
        await_state(Channel, closed)
    after
        trevrpc_server:stop(Server2)
    end.

no_state(Channel) ->
    _ = trevrpc_channel:generation(Channel),
    receive
        {trevrpc_channel, Channel, State} -> error({state, State})
    after 0 -> ok
    end.

untrusted_server(#{transport := Transport} = Credentials) ->
    Server = start_server(Credentials, #{}),
    #{cacerts := Others} = trevrpc_test_tls:credentials(),
    {ok, Channel} = trevrpc_channel:start((ports(Server))#{
        host => {127, 0, 0, 1},
        transport => Transport,
        server_name => "localhost",
        cacerts => Others
    }),
    try
        ?assertMatch(
            {error, #{code := unavailable}}, trevrpc_channel:wait_until_ready(Channel, 1000)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% stop/1 returns once the server is down, and it exits `normal`.
stop_exits(Credentials) ->
    Server = start_server(Credentials, #{}),
    Monitor = monitor(process, Server),
    ?assertEqual(ok, trevrpc_server:stop(Server)),
    ?assertEqual(normal, down_reason(Monitor)),
    ?assertExit({noproc, _}, trevrpc_server:port(Server)).

%% A server started with start/1 is its own parent: an exit signal that
%% would end a process not trapping exits ends it, gracefully, and frees its
%% ports.
exit_signal_stops(Credentials) ->
    Server = start_server(Credentials, #{}),
    Ports = ports(Server),
    Monitor = monitor(process, Server),
    exit(Server, shutdown),
    ?assertEqual(shutdown, down_reason(Monitor)),
    trevrpc_server:stop(start_server(Credentials, Ports)).

normal_exit_signal_ignored(Credentials) ->
    Server = start_server(Credentials, #{}),
    exit(Server, normal),
    ?assertMatch({ok, _}, trevrpc_server:port(Server)),
    trevrpc_server:stop(Server).

%% A server killed outright, or linked to a process that is, leaves its ports
%% free as well.
linked_server(#{cert := Cert, key := Key} = Credentials) ->
    Test = self(),
    Parent = spawn(fun() ->
        {ok, Server} = trevrpc_server:start_link(#{
            ip => {127, 0, 0, 1}, cert => Cert, key => Key, routes => #{}
        }),
        Test ! {started, Server},
        timer:sleep(infinity)
    end),
    Server =
        receive
            {started, Pid} -> Pid
        after 10000 -> error(not_started)
        end,
    Ports = ports(Server),
    Monitor = monitor(process, Server),
    exit(Parent, kill),
    ?assertEqual(killed, down_reason(Monitor)),
    trevrpc_server:stop(start_server(Credentials, Ports)).

port_in_use(#{cert := Cert, key := Key} = Credentials) ->
    Server = start_server(Credentials, #{}),
    #{port := Port, tcp_port := TcpPort} = ports(Server),
    Opts = #{ip => {127, 0, 0, 1}, cert => Cert, key => Key, routes => #{}},
    ?assertMatch({error, _}, trevrpc_server:start(Opts#{port => Port, tcp => false})),
    ?assertMatch({error, _}, trevrpc_server:start(Opts#{port => 0, tcp_port => TcpPort})),
    trevrpc_server:stop(Server).

invalid_ports(#{cert := Cert, key := Key}) ->
    Server = #{cert => Cert, key => Key, routes => #{}},
    Channel = #{host => "localhost", port => 1, verify => false},
    [
        begin
            Invalid = {error, {invalid_option, Option}},
            ?assertEqual(Invalid, trevrpc_server:start(Server#{Option => Port})),
            ?assertEqual(Invalid, trevrpc_channel:start(Channel#{Option => Port}))
        end
     || Option <- [port, tcp_port], Port <- [70000, -1, "4433"]
    ].

%% The runtime does not take the size, once the server's processes run.
raised_start(#{cert := Cert, key := Key}) ->
    Before = processes(),
    Hooks = hooks(),
    ?assertMatch(
        {error, {badarg, _}},
        trevrpc_server:start(#{
            cert => Cert, key => Key, routes => #{}, max_frame_size => none, telemetry => true
        })
    ),
    ?assertEqual([], hooks() -- Hooks),
    eventually(fun() -> [P || P <- processes() -- Before, is_process_alive(P)] =:= [] end).

%% Nothing of a server is left once its process was killed, which runs no
%% cleanup of its own: the next one has the ports at once, its handlers stop,
%% and so do the processes that waited for calls.
killed_server(Credentials) ->
    Before = processes(),
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 200}),
    Hooks = hooks(),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
    Handler =
        receive
            {parked, Pid} -> Pid
        after 5000 -> error(not_parked)
        end,
    Monitor = monitor(process, Handler),
    Ports = ports(Server),
    exit(Server, kill),
    Next = start_server(Credentials, Ports),
    ?assertEqual(shutdown, down_reason(Monitor)),
    ?assertMatch({error, _}, trevrpc_client:recv(Call)),
    ok = trevrpc_channel:close(Channel),
    ok = trevrpc_server:stop(Next),
    eventually(fun() -> length(hooks()) < length(Hooks) end),
    eventually(fun() -> [P || P <- processes() -- Before, is_process_alive(P)] =:= [] end).

%% The hooks that servers keep in persistent_term.
hooks() ->
    [Key || {{trevrpc_server, _} = Key, _} <- persistent_term:get()].

eventually(Test) ->
    eventually(Test, 500).

eventually(Test, 0) ->
    ?assert(Test());
eventually(Test, Left) ->
    case Test() of
        true ->
            ok;
        false ->
            timer:sleep(10),
            eventually(Test, Left - 1)
    end.

killed_channel(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        ?assertMatch({ok, _, _}, trevrpc_client:unary(Channel, ?UNARY, <<>>, #{})),
        Call = parked_call(Channel),
        Monitor = monitor(process, Channel),
        exit(Channel, kill),
        killed = down_reason(Monitor),
        ?assertMatch({error, _}, trevrpc_client:recv(Call)),
        ?assertMatch(
            {error, #{code := unavailable}},
            trevrpc_client:unary(Channel, ?UNARY, <<>>, #{timeout => 5000})
        )
    after
        trevrpc_server:stop(Server)
    end.

%% Another process closes the channels, as when a supervisor restarts them.
forgotten_channels(Credentials) ->
    Server = start_server(Credentials, #{}),
    try
        lists:foreach(
            fun(_) ->
                Channel = trevrpc_test_support:connect(Credentials, Server),
                {ok, _, _} = trevrpc_client:unary(Channel, ?UNARY, <<>>, #{}),
                {_, Monitor} = spawn_monitor(fun() -> trevrpc_channel:close(Channel) end),
                normal = down_reason(Monitor)
            end,
            lists:seq(1, 60)
        ),
        {_Limit, Remembered} = get(trevrpc_channel),
        ?assert(map_size(Remembered) =< 20)
    after
        trevrpc_server:stop(Server)
    end.

killed_handler(Credentials) ->
    Test = self(),
    Server = start_server(Credentials, #{
        routes => #{
            ?PARK => #{
                kind => bidirectional_streaming,
                handler => fun(Call) ->
                    Test ! {held, Call},
                    exit(self(), kill)
                end
            }
        }
    }),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        Held =
            receive
                {held, Theirs} -> Theirs
            after 5000 -> error(not_held)
            end,
        ?assertMatch({error, #{code := internal}}, trevrpc_client:recv(Call, 5000)),
        %% The test held it all along.
        ?assertEqual(?PARK, trevrpc_call:method(Held))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

killed_caller(Credentials) ->
    Server = start_server(Credentials, #{}),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    Test = self(),
    try
        Caller = spawn(fun() ->
            {ok, Call} = trevrpc_client:bidi(Channel, ?PARK, #{}),
            Test ! {held, Call},
            timer:sleep(infinity)
        end),
        Held =
            receive
                {held, Call} -> Call
            after 5000 -> error(not_held)
            end,
        Handler =
            receive
                {parked, Pid} -> Pid
            after 5000 -> error(not_parked)
            end,
        Monitor = monitor(process, Handler),
        exit(Caller, kill),
        ?assertEqual(killed, down_reason(Monitor)),
        ?assertError(not_owner, trevrpc_client:cancel(Held))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The last send of a process is the last use it has for the call. Which one
%% waits depends on the connection, so processes send up to around the first
%% that does.
collected_while_sending(Credentials) ->
    Test = self(),
    Server = start_server(Credentials, #{
        routes => #{
            ?PARK => #{
                kind => client_streaming,
                handler => fun(Call) ->
                    Test ! {parked, self()},
                    receive
                        go -> count(Call, 0)
                    end
                end
            }
        }
    }),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    try
        {Endless, Parked} = sender(Channel, 1000),
        First = blocked(Endless, -1, 0),
        exit(Endless, kill),
        ?assert(First < 1000),
        exit(Parked, kill),
        lists:foreach(
            fun(Count) ->
                {Sender, Handler} = sender(Channel, Count),
                Sent = blocked(Sender, -1, 0),
                Monitor = monitor(process, Sender),
                _ = [erlang:garbage_collect(Sender) || _ <- [1, 2]],
                timer:sleep(20),
                Handler ! go,
                ?assertEqual({Count, normal}, {Count, down_reason(Monitor, normal)}),
                ?assert(Sent =< Count)
            end,
            lists:seq(max(1, First - 1), First + 3)
        )
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

count(Call, Count) ->
    case trevrpc_call:recv(Call) of
        {ok, _} -> count(Call, Count + 1);
        eof -> {ok, integer_to_binary(Count)};
        {error, Status} -> {error, Status}
    end.

%% A process that sends `Count` requests and then ends, and its handler. The
%% process sends once the handler runs: its end cancels the call, and a call that
%% is cancelled before its handler runs never gets one.
sender(Channel, Count) ->
    Pid = spawn(fun() ->
        {ok, Call} = trevrpc_client:client_stream(Channel, ?PARK, #{}),
        receive
            parked -> send(Call, Count, binary:copy(<<"x">>, 100000), 0)
        end
    end),
    receive
        {parked, Handler} ->
            Pid ! parked,
            {Pid, Handler}
    after 5000 -> error(not_parked)
    end.

send(Call, 1, Message, Sent) ->
    put(sent, Sent),
    trevrpc_client:send(Call, Message);
send(Call, Left, Message, Sent) ->
    put(sent, Sent),
    ok = trevrpc_client:send(Call, Message),
    send(Call, Left - 1, Message, Sent + 1).

%% How many requests a sender had sent once it sent no more.
blocked(_Pid, Sent, 10) ->
    Sent;
blocked(Pid, Sent, Same) ->
    timer:sleep(20),
    case process_info(Pid, dictionary) of
        {dictionary, Dictionary} ->
            case proplists:get_value(sent, Dictionary, 0) of
                Sent -> blocked(Pid, Sent, Same + 1);
                More -> blocked(Pid, More, 0)
            end;
        undefined ->
            Sent
    end.

%% A handler answers once, with its status, so what an odd server or a lost
%% connection makes of a response comes as messages of the runtime's.
sole_response(Credentials) ->
    Server = start_server(Credentials, #{
        routes => #{
            ?PARK => #{kind => client_streaming, handler => fun(_) -> timer:sleep(infinity) end},
            ?UNARY => #{kind => client_streaming, handler => fun(_) -> {ok, <<"one">>} end}
        }
    }),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    Lost = {14, <<"lost">>, #{}, []},
    Response = fun(Batches) ->
        {ok, Call} = trevrpc_client:client_stream(Channel, ?PARK, #{}),
        %% The record's ID, which its messages carry.
        Id = element(3, Call),
        _ = [self() ! {trevrpc, Id, Messages, End} || {Messages, End} <- Batches],
        trevrpc_client:close_and_recv(Call)
    end,
    try
        {ok, Real} = trevrpc_client:client_stream(Channel, ?UNARY, #{}),
        ?assertEqual({ok, <<"one">>}, trevrpc_client:close_and_recv(Real)),
        ?assertEqual({ok, <<"a">>}, Response([{[<<"a">>], {eof, #{}}}])),
        ?assertEqual({ok, <<"a">>}, Response([{[<<"a">>], more}, {[], {eof, #{}}}])),
        ?assertMatch({error, #{code := unavailable}}, Response([{[<<"a">>], {error, Lost}}])),
        ?assertMatch(
            {error, #{code := unavailable}}, Response([{[<<"a">>], more}, {[], {error, Lost}}])
        ),
        ?assertMatch({error, #{code := internal}}, Response([{[<<"a">>, <<"b">>], {eof, #{}}}])),
        ?assertMatch({error, #{code := internal}}, Response([{[], {eof, #{}}}]))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

%% The server's OK, with its trailers, whether or not the process read it yet.
sent_after_ok(Credentials) ->
    Server = start_server(Credentials, #{
        routes => #{
            ?PARK => #{
                kind => bidirectional_streaming,
                handler => fun(Call) ->
                    ok = trevrpc_call:set_trailers(Call, #{<<"x-end">> => <<"early">>}),
                    ok
                end
            }
        }
    }),
    Channel = trevrpc_test_support:connect(Credentials, Server),
    Ended = {error, #{code => ok, metadata => #{<<"x-end">> => <<"early">>}}},
    try
        {ok, Unread} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        ?assertEqual(Ended, send_until_ended(Unread, 500)),
        ?assertMatch({eof, #{<<"x-end">> := <<"early">>}}, trevrpc_client:recv(Unread)),
        {ok, Read} = trevrpc_client:bidi(Channel, ?PARK, #{}),
        %% Reads the end, and keeps it for the next one that asks.
        {ok, #{}} = trevrpc_client:headers(Read),
        ?assertEqual(Ended, trevrpc_client:send(Read, <<"x">>))
    after
        trevrpc_channel:close(Channel),
        trevrpc_server:stop(Server)
    end.

send_until_ended(Call, Left) when Left > 0 ->
    case trevrpc_client:send(Call, <<"x">>) of
        ok ->
            timer:sleep(10),
            send_until_ended(Call, Left - 1);
        Ended ->
            Ended
    end.

down_reason(Monitor) ->
    receive
        {'DOWN', Monitor, process, _, Reason} -> Reason
    after 10000 -> error(still_running)
    end.

%% `Gone' if the process ended before it was monitored.
down_reason(Monitor, Gone) ->
    case down_reason(Monitor) of
        noproc -> Gone;
        Reason -> Reason
    end.
