%% 0-RTT early data over native QUIC: a channel that resumes a session sends
%% the calls of methods that take early data before its handshake completes;
%% the server runs them at once when it takes early data, and holds every
%% other call until the handshake completes, which a replay never does; and a
%% call the server rejected early is sent again, once. The Rust runtime's tests
%% cover the rest: these are about the options and what Erlang's handlers and
%% callers see.
%%
%% A relay between the channel and the server holds back the packets that
%% complete the channel's handshake until the test releases them, so nothing
%% here depends on how long anything takes.
-module(trevrpc_early_data_tests).

-include_lib("eunit/include/eunit.hrl").

-define(SAFE, <<"/test.Early/Safe">>).
-define(UNSAFE, <<"/test.Early/Unsafe">>).
-define(WATCH, <<"/test.Early/Watch">>).
-define(WAIT, 10000).

early_data_test_() ->
    {setup, fun setup/0, fun(_) -> ok end, fun(_) ->
        [
            {"opted-in calls run before the handshake, others wait",
                {timeout, 60, fresh(fun runs_only_opted_in_calls/0)}},
            {"calls the server rejected early are sent again",
                {timeout, 60, fresh(fun rejected_calls_are_sent_again/0)}},
            {"the relay keeps to the new client while the last one closes",
                {timeout, 60, fresh(fun relay_keeps_new_client/0)}},
            {"a server without early data runs no call early",
                {timeout, 60, fresh(fun server_without_early_data/0)}},
            {"a channel that has not connected has no session",
                {timeout, 60, fresh(fun no_session/0)}},
            {"a session needs early data and is a channel's", fun session_option_validation/0},
            {"only unary and server-streaming routes take early data", fun route_validation/0}
        ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    ok.

%% A server whose handlers tell the test process when they run.
start_server(Credentials, EarlyData) ->
    Self = self(),
    Echo = fun(Name) ->
        fun(Request, Call) ->
            Self ! {ran, Name, trevrpc_call:early_data(Call)},
            {ok, Request}
        end
    end,
    trevrpc_test_support:start_server(
        Credentials,
        #{
            early_data => EarlyData,
            routes => #{
                ?SAFE => #{kind => unary, handler => Echo(safe), early_data => true},
                ?UNSAFE => #{kind => unary, handler => Echo(unsafe)},
                ?WATCH => #{
                    kind => server_streaming,
                    early_data => true,
                    handler => fun(Request, Call) ->
                        Self ! {ran, watch, trevrpc_call:early_data(Call)},
                        ok = trevrpc_call:send(Call, Request),
                        ok = trevrpc_call:send(Call, Request)
                    end
                }
            }
        },
        #{tcp => false}
    ).

%% Runs the test `Test` after dropping what a test before it that failed left
%% in the mailbox, so that the failure cannot fail this test too.
fresh(Test) ->
    fun() ->
        trevrpc_test_support:flush(),
        Test()
    end.

channel_options(Credentials, Relay) ->
    #{
        host => {127, 0, 0, 1},
        port => trevrpc_test_early_relay:port(Relay),
        transport => quic,
        server_name => "localhost",
        cacerts => maps:get(cacerts, Credentials),
        early_data => true
    }.

%% Runs `Test` with a channel that resumes a session of a server that takes
%% early data or not. The channel's handshake runs, and the relay holds it
%% back until `Test` releases it; `Prepare` runs before the channel starts.
with_resumed(Credentials, Server, Prepare, Test) ->
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Options = channel_options(Credentials, Relay),
    try
        Session = session(Options),
        ok = Prepare(Relay),
        ok = trevrpc_test_early_relay:hold(Relay),
        {ok, Channel} = trevrpc_channel:start(Options#{session => Session}),
        try
            Test(Channel, Relay)
        after
            trevrpc_channel:close(Channel)
        end
    after
        trevrpc_test_early_relay:stop(Relay)
    end.

%% The session of a channel that made a call, for the next one.
session(Options) ->
    {ok, Channel} = trevrpc_channel:start(Options),
    try
        ok = trevrpc_channel:wait_until_ready(Channel, ?WAIT),
        ?assertMatch({ok, <<"prime">>, _}, trevrpc_client:unary(Channel, ?SAFE, <<"prime">>, #{})),
        %% The first call of a new connection waits for nothing.
        ?assertEqual(false, ran(safe)),
        session(Channel, erlang:monotonic_time(millisecond) + ?WAIT)
    after
        trevrpc_channel:close(Channel)
    end.

%% The session tickets follow the handshake.
session(Channel, Deadline) ->
    case trevrpc_channel:session(Channel) of
        undefined ->
            ?assert(erlang:monotonic_time(millisecond) < Deadline),
            timer:sleep(5),
            session(Channel, Deadline);
        Session ->
            Session
    end.

%% Checks that no handler ran more often than the test waited for: a call
%% made last runs after anything still on its way, whose runs the test
%% process then holds.
no_more_runs(Channel) ->
    ?assertMatch({ok, <<"last">>, _}, trevrpc_client:unary(Channel, ?SAFE, <<"last">>, #{})),
    ?assertEqual(false, ran(safe)),
    not_run().

not_run() ->
    receive
        {ran, Name, _} -> error({ran, Name})
    after 0 -> ok
    end.

%% Makes a call in a process of its own, which sends the test process its
%% result, or how it failed.
spawn_call(Channel, Method, Request, Opts) ->
    Self = self(),
    Ref = make_ref(),
    spawn(fun() ->
        Result =
            try
                case Method of
                    ?WATCH ->
                        watch(Channel, Request, Opts);
                    _ ->
                        trevrpc_client:unary(
                            Channel, Method, Request, maps:merge(#{timeout => ?WAIT}, Opts)
                        )
                end
            catch
                Class:Reason -> {Class, Reason}
            end,
        Self ! {Ref, Result}
    end),
    Ref.

watch(Channel, Request, Opts) ->
    maybe
        {ok, Call} ?=
            trevrpc_client:server_stream(
                Channel, ?WATCH, Request, maps:merge(#{timeout => ?WAIT}, Opts)
            ),
        {ok, First} ?= trevrpc_client:recv(Call),
        {ok, Second} ?= trevrpc_client:recv(Call),
        {ok, [First, Second], trevrpc_client:recv(Call)}
    end.

result(Ref) ->
    receive
        {Ref, Result} -> Result
    after ?WAIT -> error(no_result)
    end.

%% Waits for the handler of `Name` to run, and returns whether it ran from
%% early data.
ran(Name) ->
    receive
        {ran, Name, Early} -> Early
    after ?WAIT -> error({not_run, Name})
    end.

runs_only_opted_in_calls() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    try
        with_resumed(Credentials, Server, fun(_) -> ok end, fun(Channel, Relay) ->
            %% A client that marks a call for early data when its method does
            %% not take it sends it early, but the server holds it.
            Lying = spawn_call(Channel, ?UNSAFE, <<"lying">>, #{early_data => true}),
            %% A call of a method that does not take early data waits for the
            %% handshake in the channel.
            Honest = spawn_call(Channel, ?UNSAFE, <<"honest">>, #{}),
            Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
            Watch = spawn_call(Channel, ?WATCH, <<"watch">>, #{early_data => true}),
            %% These run while the handshake is held back.
            ?assertEqual(true, ran(safe)),
            ?assertEqual(true, ran(watch)),
            not_run(),
            ok = trevrpc_test_early_relay:release(Relay),
            ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
            ?assertMatch({ok, [<<"watch">>, <<"watch">>], {eof, _}}, result(Watch)),
            ?assertMatch({ok, <<"lying">>, _}, result(Lying)),
            ?assertMatch({ok, <<"honest">>, _}, result(Honest)),
            %% Held calls ran after the handshake, so they are no early data,
            %% although the lying one was sent early.
            ?assertEqual(false, ran(unsafe)),
            ?assertEqual(false, ran(unsafe)),
            no_more_runs(Channel)
        end)
    after
        trevrpc_server:stop(Server)
    end.

%% Another server with the same certificate, which knows nothing of the
%% session, does a full handshake, rejecting the early data.
rejected_calls_are_sent_again() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, true),
    Other = start_server(Credentials, true),
    {ok, OtherPort} = trevrpc_server:port(Other),
    try
        with_resumed(
            Credentials,
            Server,
            fun(Relay) -> trevrpc_test_early_relay:retarget(Relay, OtherPort) end,
            fun(Channel, Relay) ->
                Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
                Watch = spawn_call(Channel, ?WATCH, <<"watch">>, #{early_data => true}),
                ok = trevrpc_test_early_relay:release(Relay),
                ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
                ?assertMatch({ok, [<<"watch">>, <<"watch">>], {eof, _}}, result(Watch)),
                ?assertEqual(false, ran(safe)),
                ?assertEqual(false, ran(watch)),
                no_more_runs(Channel)
            end
        )
    after
        trevrpc_server:stop(Server),
        trevrpc_server:stop(Other)
    end.

%% A connection that is closing may send its last packets after the first ones
%% of the next connection, which the server's answers must still reach.
relay_keeps_new_client() ->
    Options = [binary, {ip, {127, 0, 0, 1}}, {active, false}],
    [Server, Old, New] =
        Sockets = [element(2, {ok, _} = gen_udp:open(0, Options)) || _ <- lists:seq(1, 3)],
    {ok, ServerPort} = inet:port(Server),
    Relay = trevrpc_test_early_relay:start(ServerPort),
    %% Sends a datagram through the relay, and returns the port it came from.
    Send = fun(Socket, Data) ->
        ok = gen_udp:send(Socket, {127, 0, 0, 1}, trevrpc_test_early_relay:port(Relay), Data),
        {ok, {_, Port, Data}} = gen_udp:recv(Server, 0, ?WAIT),
        Port
    end,
    %% The headers of version 1's Initial packet and of a 1-RTT packet.
    Initial = <<16#C0, 1:32, 0, 0, 0, 1, 0>>,
    OneRtt = <<16#40, 0:64>>,
    try
        _ = Send(Old, Initial),
        _ = Send(New, Initial),
        Back = Send(Old, OneRtt),
        ok = gen_udp:send(Server, {127, 0, 0, 1}, Back, <<"answer">>),
        ?assertMatch({ok, {_, _, <<"answer">>}}, gen_udp:recv(New, 0, ?WAIT))
    after
        trevrpc_test_early_relay:stop(Relay),
        lists:foreach(fun gen_udp:close/1, Sockets)
    end.

%% Its tickets leave 0-RTT out, so its clients have no early data to send.
server_without_early_data() ->
    Credentials = trevrpc_test_tls:credentials(),
    Server = start_server(Credentials, false),
    {ok, Port} = trevrpc_server:port(Server),
    Relay = trevrpc_test_early_relay:start(Port),
    Options = channel_options(Credentials, Relay),
    try
        {ok, Channel} = trevrpc_channel:start(Options#{session => session(Options)}),
        try
            Safe = spawn_call(Channel, ?SAFE, <<"safe">>, #{early_data => true}),
            ?assertMatch({ok, <<"safe">>, _}, result(Safe)),
            ?assertEqual(false, ran(safe)),
            no_more_runs(Channel)
        after
            trevrpc_channel:close(Channel)
        end
    after
        trevrpc_test_early_relay:stop(Relay),
        trevrpc_server:stop(Server)
    end.

no_session() ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1}, port => 1, transport => quic, early_data => true, verify => false
    }),
    try
        ?assertEqual(undefined, trevrpc_channel:session(Channel))
    after
        trevrpc_channel:close(Channel)
    end.

session_option_validation() ->
    Opts = #{host => {127, 0, 0, 1}, port => 4433, transport => quic},
    lists:foreach(
        fun(Session) ->
            ?assertEqual({error, {invalid_option, session}}, trevrpc_channel:start(Session))
        end,
        [Opts#{session => make_ref()}, Opts#{early_data => true, session => ticket}]
    ).

route_validation() ->
    Credentials = trevrpc_test_tls:credentials(),
    Handler = fun(_Call) -> {ok, <<>>} end,
    lists:foreach(
        fun(Kind) ->
            ?assertMatch(
                {error, {route, ?SAFE, {invalid_early_data, true}}},
                trevrpc_server:start(#{
                    ip => {127, 0, 0, 1},
                    cert => maps:get(cert, Credentials),
                    key => maps:get(key, Credentials),
                    tcp => false,
                    routes => #{?SAFE => #{kind => Kind, handler => Handler, early_data => true}}
                })
            )
        end,
        [client_streaming, bidirectional_streaming]
    ),
    ?assertMatch(
        {error, {route, ?SAFE, {invalid_early_data, yes}}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            tcp => false,
            routes => #{
                ?SAFE => #{kind => unary, handler => fun(_, _) -> {ok, <<>>} end, early_data => yes}
            }
        })
    ),
    ?assertMatch(
        {error, {invalid_option, early_data}},
        trevrpc_server:start(#{
            ip => {127, 0, 0, 1},
            cert => maps:get(cert, Credentials),
            key => maps:get(key, Credentials),
            tcp => false,
            early_data => yes,
            routes => #{}
        })
    ).
