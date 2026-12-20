-module(trevrpc_bench_baseline_tests).
-moduledoc """
The smoke tests: a server in the test VM, and the bench client as the
benchmark runs it, in a VM of its own, against it.
""".

-include_lib("eunit/include/eunit.hrl").

%% How long collect/2 waits for the bench client's next output or its exit.
-define(CLIENT_TIMEOUT_MS, 60000).

%% bench/payload.py's GOLDEN_SHA256: the SHA-256 of the messages of sizes 64,
%% 256, 1024 and 4096, in that order, from worker 0's seed.
-define(GOLDEN, <<"1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98">>).

records_match_the_reference_test() ->
    Payload = trevrpc_bench_baseline_payload:new(records, 0, 0),
    {Messages, _} = lists:mapfoldl(
        fun(Size, P) ->
            {Message, Next} = trevrpc_bench_baseline_payload:next(P, Size),
            ?assertEqual(Size, byte_size(Message)),
            {Message, Next}
        end,
        Payload,
        [64, 256, 1024, 4096]
    ),
    ?assertEqual(?GOLDEN, binary:encode_hex(crypto:hash(sha256, Messages), lowercase)).

%% bench/payload.py's STRUCTURED_GOLDEN_SHA256: the SHA-256 of the structured
%% messages of the same sizes from worker 0's seed, each written as its
%% records' lines and an empty line.
-define(STRUCTURED_GOLDEN,
    <<"5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c">>
).

structured_matches_the_reference_test() ->
    Payload = trevrpc_bench_baseline_payload:new(structured, 0, 0),
    {Messages, _} = lists:mapfoldl(
        fun(Size, P) ->
            {#{records := Records} = Fields, Next} = trevrpc_bench_baseline_payload:request(
                P, Size
            ),
            ?assertEqual([records], maps:keys(Fields)),
            ?assertNotEqual([], Records),
            {[[line(Record) || Record <- Records], $\n], Next}
        end,
        Payload,
        [64, 256, 1024, 4096]
    ),
    ?assertEqual(
        ?STRUCTURED_GOLDEN, binary:encode_hex(crypto:hash(sha256, Messages), lowercase)
    ).

%% The record as a line of the records text, written from its fields alone.
line(#{
    ts := Ts,
    service := Service,
    region := Region,
    method := Method,
    route := Route,
    status := Status,
    latency_ms := Latency,
    trace := Trace,
    user := User
}) ->
    io_lib:format(
        "{\"ts\":~b,\"service\":\"~s\",\"region\":\"~s\","
        "\"method\":\"~s\",\"route\":\"~s\",\"status\":~b,"
        "\"latency_ms\":~b,\"trace\":\"~s\",\"user\":~b}\n",
        [Ts, Service, Region, Method, Route, Status, Latency, Trace, User]
    ).

%% The mean encoded size of an EchoRequest that carries only the payload,
%% which every protobuf client reports the same: these are the Go client's.
payload_bytes_is_the_encoded_request_test() ->
    ?assertEqual(66.0, trevrpc_bench_baseline_payload:payload_bytes(repeat, 64)),
    ?assertEqual(1027.0, trevrpc_bench_baseline_payload:payload_bytes(records, 1024)),
    ?assertEqual(96.93, trevrpc_bench_baseline_payload:payload_bytes(structured, 64)),
    ?assertEqual(483.07, trevrpc_bench_baseline_payload:payload_bytes(structured, 1024)).

config_refuses_what_grpcbox_lacks_test() ->
    Flags = #{"addr" => "127.0.0.1:1", "ca" => "ca.pem", "scenario" => "unary"},
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"compression" => "zstd"})),
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"transport" => "connect"})),
    ?assertThrow(
        {usage, _},
        trevrpc_bench_baseline_bench:config(Flags#{
            "scenario" => "server-stream", "compression" => "gzip"
        })
    ),
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"scenario" => "paced"})),
    ?assertThrow({usage, _}, trevrpc_bench_baseline_bench:config(Flags#{"payload" => "nope"})).

smoke_test_() ->
    {setup, fun start/0, fun stop/1, fun(Server) ->
        lists:map(
            fun client_timeout/1,
            [
                ?_test(scenario(Server, Scenario, []))
             || Scenario <- ["unary", "server-stream", "client-stream", "bidi"]
            ] ++
                [
                    ?_test(scenario(Server, Scenario, ["--payload", "structured"]))
                 || Scenario <- ["unary", "server-stream", "client-stream", "bidi"]
                ] ++
                [
                    ?_test(
                        scenario(Server, Scenario, [
                            "--payload",
                            "structured",
                            "--compression",
                            "gzip"
                        ])
                    )
                 || Scenario <- ["unary", "client-stream", "bidi"]
                ] ++
                [
                    ?_test(
                        scenario(Server, Scenario, [
                            "--payload",
                            "records",
                            "--compression",
                            "gzip",
                            "--metadata-size",
                            "64",
                            "--slow-us",
                            "1",
                            "--timeline-ms",
                            "100"
                        ])
                    )
                 || Scenario <- ["unary", "client-stream", "bidi"]
                ] ++
                [?_test(unconnected(Server))]
        )
    end}.

%% Each test runs the bench client in a VM of its own, which on a loaded
%% machine takes longer than eunit's 5 s default, so it gets longer than
%% collect/2 waits for the client, which then fails it with a clear timeout.
client_timeout(Test) ->
    {timeout, ?CLIENT_TIMEOUT_MS div 1000 + 30, Test}.

%% Runs a scenario briefly and checks its JSON line.
scenario(#{addr := Addr, ca := Ca}, Scenario, Extra) ->
    {0, Output} = bench(
        [
            "--addr",
            Addr,
            "--ca",
            Ca,
            "--scenario",
            Scenario,
            "--duration",
            "0.5",
            "--warmup",
            "0.2",
            "--concurrency",
            "2",
            "--messages",
            "5",
            "--size",
            "256"
        ] ++ Extra
    ),
    Result = json:decode(Output),
    ?assertMatch(
        #{
            <<"transport">> := <<"grpc">>,
            <<"errors">> := 0,
            <<"latency_us">> := #{<<"p50">> := _, <<"p99">> := _},
            <<"size">> := 256,
            <<"concurrency">> := 2
        },
        Result
    ),
    ?assertEqual(list_to_binary(Scenario), maps:get(<<"scenario">>, Result)),
    ?assert(maps:get(<<"ops">>, Result) > 0),
    ?assert(maps:get(<<"msgs">>, Result) >= maps:get(<<"ops">>, Result)),
    ?assert(maps:get(<<"wire_bytes_per_msg">>, Result) > 0),
    %% The window started after the warmup, a moment ago by the wall clock.
    WindowStart = maps:get(<<"window_start_unix_us">>, Result),
    ?assert(WindowStart < erlang:system_time(microsecond)),
    ?assert(WindowStart > erlang:system_time(microsecond) - 600000000),
    %% The mean encoded size of the payload at --size 256.
    Kind =
        case lists:member("structured", Extra) of
            true -> structured;
            false -> repeat
        end,
    ?assertEqual(
        trevrpc_bench_baseline_payload:payload_bytes(Kind, 256),
        maps:get(<<"payload_bytes">>, Result)
    ),
    case lists:member("--timeline-ms", Extra) of
        true ->
            #{
                <<"timeline">> := #{
                    <<"start_unix_us">> := WindowStart,
                    <<"bucket_ms">> := 100,
                    <<"msgs">> := Buckets
                }
            } = Result,
            ?assertEqual(5, length(Buckets)),
            ?assertEqual(maps:get(<<"msgs">>, Result), lists:sum(Buckets)),
            ?assertEqual(maps:get(<<"ops">>, Result), maps:get(<<"slow">>, Result));
        false ->
            ?assertNot(maps:is_key(<<"timeline">>, Result))
    end.

%% A client that cannot connect says so, as run.py retries it on.
unconnected(#{ca := Ca}) ->
    {Status, _} = bench(["--addr", "127.0.0.1:1", "--ca", Ca, "--scenario", "unary"]),
    ?assertEqual(1, Status).

%% Runs `bench Args` in a VM of its own with this one's code path, returning
%% its exit status and stdout; its stderr is this VM's.
bench(Args) ->
    Erl = os:find_executable("erl"),
    Paths = [Path || Path <- code:get_path(), not lists:prefix(code:root_dir(), Path)],
    Port = open_port({spawn_executable, Erl}, [
        {args,
            ["-noshell"] ++ lists:append([["-pa", Path] || Path <- Paths]) ++
                ["-s", "trevrpc_bench_baseline", "main", "-extra", "bench" | Args]},
        exit_status,
        binary
    ]),
    collect(Port, []).

collect(Port, Acc) ->
    receive
        {Port, {data, Data}} -> collect(Port, [Data | Acc]);
        {Port, {exit_status, Status}} -> {Status, iolist_to_binary(lists:reverse(Acc))}
    after ?CLIENT_TIMEOUT_MS -> error(timeout)
    end.

%% A CA and a certificate for localhost it signed, and the server with them.
start() ->
    Dir = string:trim(os:cmd("mktemp -d")),
    #{server_config := ServerConfig} = public_key:pkix_test_data(#{
        server_chain => #{
            root => [{key, {namedCurve, secp256r1}}, {digest, sha256}],
            peer => [
                {key, {namedCurve, secp256r1}},
                {digest, sha256},
                {extensions, [{'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]}]}
            ]
        },
        client_chain => #{
            root => [{key, {namedCurve, secp256r1}}],
            peer => [{key, {namedCurve, secp256r1}}]
        }
    }),
    Cert = proplists:get_value(cert, ServerConfig),
    {'ECPrivateKey', Key} = proplists:get_value(key, ServerConfig),
    CaCerts = proplists:get_value(cacerts, ServerConfig),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    CaFile = filename:join(Dir, "ca.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(KeyFile, public_key:pem_encode([{'ECPrivateKey', Key, not_encrypted}])),
    ok = file:write_file(
        CaFile, public_key:pem_encode([{'Certificate', Der, not_encrypted} || Der <- CaCerts])
    ),
    {ok, Server} = trevrpc_bench_baseline_server:start(#{"cert" => CertFile, "key" => KeyFile}),
    unlink(Server),
    Port = trevrpc_bench_baseline_server:port(Server),
    #{server => Server, dir => Dir, ca => CaFile, addr => "127.0.0.1:" ++ integer_to_list(Port)}.

stop(#{server := Server, dir := Dir}) ->
    Monitor = monitor(process, Server),
    exit(Server, shutdown),
    receive
        {'DOWN', Monitor, process, Server, _} -> ok
    end,
    ok = file:del_dir_r(Dir).
