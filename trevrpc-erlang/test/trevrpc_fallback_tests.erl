%% The HTTP fallback: what its handlers read and answer with, the processes
%% they run in, and how those end; and the admission that decides which
%% requests at the HTTP path become sessions. The Rust runtime's tests cover
%% HTTP itself, over each of its versions.
-module(trevrpc_fallback_tests).

-include_lib("eunit/include/eunit.hrl").

-import(trevrpc_test_http, [
    connect/1, connect/2, close/1, request/3, request/5, send/5, response/2, header/2
]).

-define(UNARY, <<"/test.Fallback/Unary">>).
-define(CHUNK, 65536).
-define(LARGE, 4 * 1024 * 1024).

fallback_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, 30, fun() -> run(Test, Env) end}}
         || {Name, Test} <- [
                {"unclaimed paths go to the fallback", fun serves_test/1},
                {"the HTTP path stays TrevRPC's", fun claimed_test/1},
                {"a fallback alone serves every path", fun alone_test/1},
                {"a request for another name than the connection's gets 421",
                    fun misdirected_test/1},
                {"misdirected_request_check => false serves every name", fun unchecked_test/1},
                {"a HEAD response keeps the headers of its body", fun head_test/1},
                {"a large response goes out whole", fun large_reply_test/1},
                {"request bodies are read as they come", fun upload_test/1},
                {"a read ends at its timeout with what came", fun read_timeout_test/1},
                {"response bodies are streamed", fun download_test/1},
                {"a handler that fails before it answers gets 500", fun crash_test/1},
                {"a handler that fails while it streams cuts the response off",
                    fun crash_stream_test/1},
                {"a handler that does not answer gets 204", fun silent_test/1},
                {"a status that is none fails the handler", fun invalid_status_test/1},
                {"a handler answers once", fun twice_test/1},
                {"a body read after the response fails", fun read_after_reply_test/1},
                {"a read that waits fails after the response", fun waiting_read_test/1},
                {"what came of a body is read after the response", fun part_after_reply_test/1},
                {"a killed handler fails a request that others hold", fun shared_crash_test/1},
                {"a request is for its handler's process", fun owner_test/1},
                {"a handler's own Alt-Svc wins", fun own_alt_svc_test/1},
                {"a client that goes away stops the handler", fun gone_test/1},
                {"shutdown lets requests finish, then cuts off", fun shutdown_test/1},
                {"the admission decides on sessions", fun admission_test/1},
                {"browsers are refused without an admission", fun default_admission_test/1},
                {"shutdown does not wait for an admission", fun waiting_admission_test/1},
                {"an admission stops with its session", fun given_up_admission_test/1},
                {"invalid options", fun invalid_test/1}
            ]
        ]
    end}.

%% Handlers report to the test that runs. The tests share a process, so
%% what earlier ones left behind goes first.
run(Test, Env) ->
    trevrpc_test_support:flush(),
    persistent_term:put(?MODULE, self()),
    Test(Env).

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    Credentials = trevrpc_test_tls:credentials(),
    Admission = fun
        (#{origin := <<"https://evil.example">>}) -> false;
        (#{origin := <<"https://crash.example">>}) -> error(crash);
        (#{origin := <<"https://killed.example">>}) -> exit(self(), kill);
        (#{}) -> true
    end,
    Server = start_server(Credentials, #{
        webtransport => true, webtransport_admission => Admission
    }),
    #{credentials => Credentials, server => Server}.

cleanup(#{server := Server}) ->
    trevrpc_server:stop(Server),
    persistent_term:erase(?MODULE),
    logger:set_primary_config(level, notice).

start_server(Credentials, Opts) ->
    trevrpc_test_support:start_server(
        Credentials,
        #{
            routes => #{
                ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
            },
            http_fallback => fun fallback/1
        },
        Opts
    ).

fallback(Req) ->
    Test = persistent_term:get(?MODULE),
    case trevrpc_http_request:path(Req) of
        <<"/hold">> ->
            %% Answers once told to, reporting its start.
            Test ! {holding, self()},
            receive
                release -> trevrpc_http_request:reply(Req, 200, [], <<"released">>)
            end;
        <<"/trap">> ->
            %% Traps exits and never answers.
            process_flag(trap_exit, true),
            Test ! {holding, self()},
            receive
            after infinity -> ok
            end;
        <<"/upload">> ->
            {Size, Hash} = read_all(Req, 0, crypto:hash_init(sha256)),
            Body = [integer_to_binary(Size), $\s, binary:encode_hex(Hash)],
            trevrpc_http_request:reply(Req, 200, [], Body);
        <<"/slow-upload">> ->
            {more, <<"one">>, _} = trevrpc_http_request:read_body(Req, #{timeout => 500}),
            {error, timeout} = trevrpc_http_request:read_body(Req, #{timeout => 10}),
            Test ! {timed_out, self()},
            {ok, <<"two">>, _} = trevrpc_http_request:read_body(Req),
            {ok, <<>>, _} = trevrpc_http_request:read_body(Req),
            trevrpc_http_request:reply(Req, 200, [], <<"read">>);
        <<"/download">> ->
            Count = binary_to_integer(trevrpc_http_request:qs(Req)),
            ok = trevrpc_http_request:stream_reply(Req, 200, [
                {<<"content-type">>, <<"application/octet-stream">>}
            ]),
            lists:foreach(
                fun(N) ->
                    ok = trevrpc_http_request:stream_body(Req, binary:copy(<<N>>, ?CHUNK), nofin)
                end,
                lists:seq(1, Count)
            ),
            trevrpc_http_request:stream_body(Req, <<>>, fin);
        <<"/crash">> ->
            error(crash);
        <<"/crash-stream">> ->
            ok = trevrpc_http_request:stream_reply(Req, 200, []),
            ok = trevrpc_http_request:stream_body(Req, <<"part">>, nofin),
            Test ! {holding, self()},
            receive
                release -> error(crash)
            end;
        <<"/silent">> ->
            ok;
        <<"/read-after-reply">> ->
            ok = trevrpc_http_request:reply(Req, 200, [], <<"done">>),
            Test ! {read, read_until_gone(Req, 100)};
        <<"/waiting-read">> ->
            %% The runtime goes on reading for the next read.
            {error, timeout} = trevrpc_http_request:read_body(Req, #{timeout => 10}),
            ok = trevrpc_http_request:reply(Req, 200, [], <<"done">>),
            Test ! {read, read_twice(Req)};
        <<"/part-after-reply">> ->
            {error, timeout} = trevrpc_http_request:read_body(Req, #{timeout => 10}),
            Test ! {timed_out, self()},
            %% The part is here before the response, and still to be read.
            receive
                {trevrpc, _, body, _} = Part -> self() ! Part
            end,
            ok = trevrpc_http_request:reply(Req, 200, [], <<"done">>),
            Test ! {read, read_twice(Req)};
        <<"/shared-crash">> ->
            Test ! {shared, Req},
            exit(self(), kill);
        <<"/status">> ->
            Status = binary_to_integer(trevrpc_http_request:qs(Req)),
            trevrpc_http_request:reply(Req, Status, [], <<>>);
        <<"/twice">> ->
            ok = trevrpc_http_request:reply(Req, 200, [], <<"once">>),
            try
                trevrpc_http_request:reply(Req, 200, [], <<"twice">>)
            catch
                error:Reason -> Test ! {twice, Reason}
            end;
        <<"/other-process">> ->
            {_, Ref} = spawn_monitor(fun() -> trevrpc_http_request:path(Req) end),
            receive
                {'DOWN', Ref, process, _, {Reason, _}} -> Test ! {other_process, Reason}
            end;
        <<"/head">> ->
            trevrpc_http_request:reply(Req, 200, [], <<"hello">>);
        <<"/large">> ->
            trevrpc_http_request:reply(Req, 200, [], binary:copy(<<"l">>, ?LARGE));
        <<"/alt-svc">> ->
            trevrpc_http_request:reply(Req, 200, [{<<"Alt-Svc">>, <<"clear">>}], <<>>);
        Path ->
            {ok, Body, _} = trevrpc_http_request:read_body(Req),
            {{127, 0, 0, 1}, _} = trevrpc_http_request:peer(Req),
            Reply = lists:join($\s, [
                trevrpc_http_request:protocol(Req),
                trevrpc_http_request:method(Req),
                trevrpc_http_request:authority(Req),
                Path,
                [$?, trevrpc_http_request:qs(Req)],
                trevrpc_http_request:header(<<"x-test">>, Req, <<"-">>),
                Body
            ]),
            trevrpc_http_request:reply(
                Req, 200, [{<<"Content-Type">>, <<"text/plain">>}], Reply
            )
    end.

%% Reads until the runtime is done with the request, which is soon after the
%% whole response went out.
read_until_gone(_Req, 0) ->
    not_gone;
read_until_gone(Req, Left) ->
    case trevrpc_http_request:read_body(Req, #{timeout => 10}) of
        {error, timeout} ->
            timer:sleep(10),
            read_until_gone(Req, Left - 1);
        {more, _, _} ->
            read_until_gone(Req, Left - 1);
        Result ->
            Result
    end.

%% Two reads that wait for as long as it takes.
read_twice(Req) ->
    [
        case trevrpc_http_request:read_body(Req, #{timeout => infinity}) of
            {error, Reason} -> {error, Reason};
            {Outcome, Data, _} -> {Outcome, Data}
        end
     || _ <- [1, 2]
    ].

read_all(Req, Size, Hash) ->
    case trevrpc_http_request:read_body(Req, #{length => ?CHUNK}) of
        {ok, Data, _} ->
            {Size + byte_size(Data), crypto:hash_final(crypto:hash_update(Hash, Data))};
        {more, Data, _} ->
            read_all(Req, Size + byte_size(Data), crypto:hash_update(Hash, Data))
    end.

%%% Tests

serves_test(#{server := Server}) ->
    {ok, Port} = trevrpc_server:port(Server),
    AltSvc = iolist_to_binary(io_lib:format("h3=\":~b\"; ma=86400", [Port])),
    Client = connect(Server),
    %% Request after request, on one connection.
    lists:foreach(
        fun(N) ->
            Body = <<"body ", (integer_to_binary(N))/binary>>,
            {200, Headers, Reply} = request(
                Client, <<"POST">>, <<"/some/path?n=1">>, [{<<"X-Test">>, <<"t">>}], Body
            ),
            ?assertEqual(
                <<"HTTP/1.1 POST localhost /some/path ?n=1 t ", Body/binary>>, Reply
            ),
            ?assertEqual(<<"text/plain">>, header(<<"content-type">>, Headers)),
            ?assertEqual(AltSvc, header(<<"alt-svc">>, Headers))
        end,
        [1, 2]
    ),
    close(Client).

claimed_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({426, _, _}, request(Client, <<"GET">>, <<"/trevrpc">>)),
    %% As the HTTP mapping that servers used to have carried calls.
    {405, Headers, _} = request(
        Client,
        <<"POST">>,
        <<"/trevrpc">>,
        [{<<"content-type">>, <<"application/trevrpc">>}],
        <<"call">>
    ),
    ?assertEqual(<<"GET">>, header(<<"allow">>, Headers)),
    close(Client).

alone_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{}),
    try
        Client = connect(Server),
        %% Without WebTransport, nothing is claimed.
        ?assertMatch(
            {200, _, <<"HTTP/1.1 GET localhost /trevrpc ? - ">>},
            request(Client, <<"GET">>, <<"/trevrpc">>)
        ),
        close(Client),
        %% Native calls go on.
        Channel = trevrpc_test_support:connect(Credentials, Server),
        ?assertMatch(
            {ok, <<"native">>, _},
            trevrpc_client:unary(Channel, ?UNARY, <<"native">>, #{timeout => 5000})
        ),
        trevrpc_channel:close(Channel)
    after
        trevrpc_server:stop(Server)
    end.

%% The port, case and a trailing dot do not count, and a connection without a
%% server name serves every host.
misdirected_test(#{server := Server}) ->
    Client = connect(Server, "localhost"),
    Get = fun(Client1, Path, Host) ->
        {Status, _, _} = request(Client1, <<"GET">>, Path, [{<<"host">>, Host}], <<>>),
        Status
    end,
    ?assertEqual(421, Get(Client, <<"/app">>, <<"other.example">>)),
    ?assertEqual(421, Get(Client, <<"/trevrpc">>, <<"other.example:443">>)),
    ?assertEqual(200, Get(Client, <<"/app">>, <<"localhost">>)),
    ?assertEqual(200, Get(Client, <<"/app">>, <<"LocalHost.:443">>)),
    close(Client),
    Unnamed = connect(Server),
    ?assertEqual(200, Get(Unnamed, <<"/app">>, <<"other.example">>)),
    close(Unnamed).

unchecked_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{misdirected_request_check => false}),
    try
        Client = connect(Server, "localhost"),
        ?assertMatch(
            {200, _, _},
            request(Client, <<"GET">>, <<"/app">>, [{<<"host">>, <<"other.example">>}], <<>>)
        ),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

head_test(#{server := Server}) ->
    Client = connect(Server),
    {200, Headers, Body} = request(Client, <<"HEAD">>, <<"/head">>),
    ?assertEqual(<<"5">>, header(<<"content-length">>, Headers)),
    ?assertEqual(<<>>, Body),
    %% The connection carries on.
    ?assertMatch({200, _, <<"hello">>}, request(Client, <<"GET">>, <<"/head">>)),
    close(Client).

large_reply_test(#{server := Server}) ->
    Client = connect(Server),
    {200, _, Body} = request(Client, <<"GET">>, <<"/large">>),
    ?assert(binary:copy(<<"l">>, ?LARGE) =:= Body),
    close(Client).

upload_test(#{server := Server}) ->
    Client = connect(Server),
    Body = crypto:strong_rand_bytes(3 * 1024 * 1024 + 17),
    Expected = iolist_to_binary([
        integer_to_binary(byte_size(Body)), $\s, binary:encode_hex(crypto:hash(sha256, Body))
    ]),
    ?assertMatch({200, _, Expected}, request(Client, <<"POST">>, <<"/upload">>, [], Body)),
    close(Client).

read_timeout_test(#{server := Server}) ->
    Client = connect(Server),
    Length = [{<<"content-length">>, <<"6">>}],
    ok = send(Client, <<"POST">>, <<"/slow-upload">>, Length, <<"one">>),
    receive
        {timed_out, _} -> ok
    after 5000 -> error(not_timed_out)
    end,
    ok = ssl:send(Client, <<"two">>),
    ?assertMatch({200, _, <<"read">>}, response(Client, <<"POST">>)),
    close(Client).

download_test(#{server := Server}) ->
    Client = connect(Server),
    {200, Headers, Body} = request(Client, <<"GET">>, <<"/download?64">>),
    ?assertEqual(<<"application/octet-stream">>, header(<<"content-type">>, Headers)),
    ?assertEqual(<<"chunked">>, header(<<"transfer-encoding">>, Headers)),
    ?assert(iolist_to_binary([binary:copy(<<N>>, ?CHUNK) || N <- lists:seq(1, 64)]) =:= Body),
    close(Client).

crash_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({500, _, <<>>}, request(Client, <<"GET">>, <<"/crash">>)),
    %% The connection carries on.
    ?assertMatch({200, _, _}, request(Client, <<"GET">>, <<"/after">>)),
    close(Client).

%% The client learns that the body is cut off: the connection closes without
%% its last chunk.
crash_stream_test(#{server := Server}) ->
    Client = connect(Server),
    ok = send(Client, <<"GET">>, <<"/crash-stream">>, [], <<>>),
    <<"HTTP/1.1 200 OK", _/binary>> = until(Client, <<"part\r\n">>, <<>>),
    holding() ! release,
    ?assertEqual({error, closed}, ssl:recv(Client, 0, 5000)).

%% Reads until the bytes `End`.
until(Client, End, Read) ->
    case binary:longest_common_suffix([Read, End]) =:= byte_size(End) of
        true ->
            Read;
        false ->
            {ok, More} = ssl:recv(Client, 0, 5000),
            until(Client, End, <<Read/binary, More/binary>>)
    end.

silent_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({204, _, <<>>}, request(Client, <<"GET">>, <<"/silent">>)),
    close(Client).

%% With nothing left to come, a read ends rather than waits.
read_after_reply_test(#{server := Server}) ->
    Client = connect(Server),
    %% The rest of the body never comes.
    ok = send(
        Client, <<"POST">>, <<"/read-after-reply">>, [{<<"content-length">>, <<"9">>}], <<"part">>
    ),
    ?assertMatch({200, _, <<"done">>}, trevrpc_test_http:response(Client, <<"POST">>)),
    receive
        {read, Result} -> ?assertMatch({error, _}, Result)
    after 5000 -> error(still_reading)
    end,
    close(Client).

%% The client never finishes its body, which the runtime waits for.
waiting_read_test(#{server := Server}) ->
    Client = connect(Server),
    Length = [{<<"content-length">>, <<"9">>}],
    ok = send(Client, <<"POST">>, <<"/waiting-read">>, Length, <<>>),
    ?assertMatch({200, _, <<"done">>}, response(Client, <<"POST">>)),
    ?assertEqual([{error, closed}, {error, closed}], reads()),
    close(Client).

part_after_reply_test(#{server := Server}) ->
    Client = connect(Server),
    Length = [{<<"content-length">>, <<"9">>}],
    ok = send(Client, <<"POST">>, <<"/part-after-reply">>, Length, <<>>),
    receive
        {timed_out, _} -> ok
    after 5000 -> error(not_timed_out)
    end,
    ok = ssl:send(Client, <<"part">>),
    ?assertMatch({200, _, <<"done">>}, response(Client, <<"POST">>)),
    ?assertEqual([{more, <<"part">>}, {error, closed}], reads()),
    close(Client).

reads() ->
    receive
        {read, Reads} -> Reads
    after 5000 -> error(still_reading)
    end.

shared_crash_test(#{server := Server}) ->
    Client = connect(Server),
    ok = send(Client, <<"GET">>, <<"/shared-crash">>, [], <<>>),
    Shared =
        receive
            {shared, Req} -> Req
        after 5000 -> error(not_shared)
        end,
    ?assertMatch({500, _, <<>>}, trevrpc_test_http:response(Client, <<"GET">>)),
    %% The test held it all along.
    ?assertError(badarg, trevrpc_http_request:path(Shared)),
    close(Client).

%% The second is 200 in its low 16 bits.
invalid_status_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({500, _, _}, request(Client, <<"GET">>, <<"/status?1000">>)),
    ?assertMatch({500, _, _}, request(Client, <<"GET">>, <<"/status?65736">>)),
    close(Client).

twice_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({200, _, <<"once">>}, request(Client, <<"GET">>, <<"/twice">>)),
    receive
        {twice, Reason} -> ?assertEqual(response_already_sent, Reason)
    after 5000 -> error(no_answer)
    end,
    close(Client).

owner_test(#{server := Server}) ->
    Client = connect(Server),
    ?assertMatch({204, _, _}, request(Client, <<"GET">>, <<"/other-process">>)),
    receive
        {other_process, Reason} -> ?assertEqual(badarg, Reason)
    after 5000 -> error(no_answer)
    end,
    close(Client).

own_alt_svc_test(#{server := Server}) ->
    Client = connect(Server),
    {200, Headers, _} = request(Client, <<"GET">>, <<"/alt-svc">>),
    ?assertEqual([<<"clear">>], proplists:get_all_values(<<"alt-svc">>, Headers)),
    close(Client).

gone_test(#{server := Server}) ->
    Client = connect(Server),
    ok = send(Client, <<"GET">>, <<"/hold">>, [], <<>>),
    Monitor = monitor(process, holding()),
    close(Client),
    down(Monitor).

shutdown_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{graceful_shutdown_timeout => 1000}),
    Client = connect(Server),
    ok = send(Client, <<"GET">>, <<"/hold">>, [], <<>>),
    Holder = holding(),
    Trapped = connect(Server),
    ok = send(Trapped, <<"GET">>, <<"/trap">>, [], <<>>),
    Trapper = monitor(process, holding()),
    {_, Stopped} = spawn_monitor(fun() -> trevrpc_server:stop(Server) end),
    Holder ! release,
    ?assertMatch({200, _, <<"released">>}, response(Client, <<"GET">>)),
    %% One that does not finish within the graceful shutdown timeout is cut
    %% off, and its process killed.
    ?assertEqual({error, closed}, ssl:recv(Trapped, 0, 5000)),
    down(Trapper),
    down(Stopped).

down(Monitor) ->
    receive
        {'DOWN', Monitor, process, _, _} -> ok
    after 5000 -> error(not_down)
    end.

holding() ->
    receive
        {holding, Pid} -> Pid
    after 5000 -> error(not_started)
    end.

%% The status of a WebSocket upgrade from a page of `Origin`, or from none.
upgrade(Server, Origin) ->
    Client = connect(Server),
    {Status, _, _} = request(
        Client,
        <<"GET">>,
        <<"/trevrpc">>,
        [
            {<<"connection">>, <<"Upgrade">>},
            {<<"upgrade">>, <<"websocket">>},
            {<<"sec-websocket-version">>, <<"13">>},
            {<<"sec-websocket-key">>, base64:encode(crypto:strong_rand_bytes(16))},
            {<<"sec-websocket-protocol">>, trevrpc:qmux_alpn()}
            | [{<<"origin">>, Origin} || Origin =/= undefined]
        ],
        <<>>
    ),
    close(Client),
    Status.

admission_test(#{server := Server}) ->
    ?assertEqual(403, upgrade(Server, <<"https://evil.example">>)),
    ?assertEqual(403, upgrade(Server, <<"https://crash.example">>)),
    %% Right away: one that decides nothing is refused after 5 seconds.
    {Time, Killed} = timer:tc(fun() -> upgrade(Server, <<"https://killed.example">>) end),
    ?assertEqual(403, Killed),
    ?assert(Time < 4500000),
    ?assertEqual(101, upgrade(Server, <<"https://app.example">>)).

default_admission_test(#{credentials := Credentials}) ->
    Server = start_server(Credentials, #{webtransport => true}),
    try
        ?assertEqual(403, upgrade(Server, <<"https://app.example">>)),
        ?assertEqual(101, upgrade(Server, undefined))
    after
        trevrpc_server:stop(Server)
    end.

%% A server whose admission tells the test that it runs, and never decides.
undecided_server(Credentials) ->
    Test = self(),
    Admission = fun(#{method := <<"GET">>, protocol := <<"HTTP/1.1">>}) ->
        Test ! {holding, self()},
        receive
            never -> true
        end
    end,
    start_server(Credentials, #{webtransport => true, webtransport_admission => Admission}).

%% An admission does not outlive its session, or a client that asks for sessions
%% and leaves would have ever more of them run.
given_up_admission_test(#{credentials := Credentials}) ->
    Server = undecided_server(Credentials),
    try
        Client = spawn(fun() -> upgrade(Server, undefined) end),
        Admitting = monitor(process, holding()),
        exit(Client, kill),
        %% The server gives an admission 5 seconds by itself.
        receive
            {'DOWN', Admitting, process, _, _} -> ok
        after 4000 -> error(still_admitting)
        end
    after
        trevrpc_server:stop(Server)
    end.

%% The session is refused right away, long before the graceful shutdown
%% timeout.
waiting_admission_test(#{credentials := Credentials}) ->
    Server = undecided_server(Credentials),
    {_, Refused} = spawn_monitor(fun() -> ?assertEqual(503, upgrade(Server, undefined)) end),
    Waiting = monitor(process, holding()),
    {_, Stopped} = spawn_monitor(fun() -> trevrpc_server:stop(Server) end),
    receive
        {'DOWN', Refused, process, _, Reason} -> ?assertEqual(normal, Reason)
    after 5000 -> error(not_refused)
    end,
    down(Stopped),
    down(Waiting).

invalid_test(#{credentials := Credentials}) ->
    Opts = (maps:with([cert, key], Credentials))#{routes => #{}},
    [
        ?assertEqual(
            {error, {invalid_option, Option}}, trevrpc_server:start(Opts#{Option => Value})
        )
     || {Option, Value} <- [
            {misdirected_request_check, yes},
            {http_fallback, fun(_, _) -> ok end},
            {webtransport_admission, yes}
        ]
    ].
