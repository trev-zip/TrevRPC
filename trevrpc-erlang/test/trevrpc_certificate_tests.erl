%% A server's certificate resolver: the certificate each QUIC and TCP
%% handshake asks it for, by server name, one that renews, the handshakes it
%% fails, and the TLS-ALPN-01 challenge of an ACME certificate authority on
%% the TCP listener (RFC 8737). The cases mirror the Go and Rust servers'
%% tests of their certificate resolvers and of acme-tls/1.
-module(trevrpc_certificate_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Echo/Unary">>).
-define(ACME_ALPN, <<"acme-tls/1">>).

certificate_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(_) ->
        %% The tests share a process, so what the hellos of one left behind
        %% goes first.
        [
            {Name, fun() ->
                flush_hellos(),
                Test()
            end}
         || {Name, Test} <- tests()
        ]
    end}.

tests() ->
    [
        {"each handshake asks for the certificate of its server name", fun server_name_case/0},
        {"a renewed certificate is served from the next handshake", fun renewal_case/0},
        {"calls work with a resolver's certificate", fun call_case/0},
        {"a resolver's error or crash fails the handshake, not the server", fun failure_case/0},
        {"acme-tls/1 asks for the challenge certificate, then closes", fun acme_case/0},
        {"a client that offers a served protocol too is no challenge", fun acme_with_served_case/0},
        {"acme-tls/1 is refused without acme_tls_alpn", fun acme_off_case/0},
        {"a resolver that stalls is stopped", fun slow_resolver_case/0},
        {"a malformed key or chain fails the handshake", fun malformed_case/0},
        {"a client without SNI gets a hello without a server name", fun no_sni_case/0},
        {"certificates from PEM", fun pem_case/0},
        {"the resolver's process leaves nothing behind", fun helper_case/0},
        {"invalid options", fun invalid_options_case/0}
    ].

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none).

cleanup(_) ->
    logger:set_primary_config(level, notice).

%% A server whose resolver reports each hello to the test, and answers with
%% what `Answer` returns for it.
start_server(Answer, Opts) ->
    Test = self(),
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                certificate => fun(Hello) ->
                    Test ! {hello, Hello},
                    Answer(Hello)
                end,
                routes => #{
                    ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
                }
            },
            Opts
        )
    ),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    {Server, Port, TcpPort}.

credentials(Name) ->
    maps:with([cert, key], trevrpc_test_tls:self_signed(Name, [])).

hello() ->
    receive
        {hello, Hello} -> Hello
    after 10000 -> error(no_hello)
    end.

no_hello() ->
    receive
        {hello, Hello} -> error({hello, Hello})
    after 0 -> ok
    end.

%% Whether a QUIC handshake for `ServerName` presents `Cert`: a channel that
%% trusts only it becomes ready.
quic_presents(Port, ServerName, Cert) ->
    quic_connect(Port, #{server_name => ServerName, cacerts => [Cert]}, 10000).

%% Whether no QUIC handshake for `ServerName` succeeds.
quic_refuses(Port, ServerName, Cert) ->
    not quic_connect(Port, #{server_name => ServerName, cacerts => [Cert]}, 500).

quic_connect(Port, Opts, Timeout) ->
    {ok, Channel} = trevrpc_channel:start(Opts#{
        host => {127, 0, 0, 1}, port => Port, transport => quic
    }),
    try
        trevrpc_channel:wait_until_ready(Channel, Timeout) =:= ok
    after
        trevrpc_channel:close(Channel)
    end.

%% The certificate a TCP handshake presents for `ServerName`.
tcp_cert(Port, ServerName) ->
    {ok, Socket} = tcp_connect(Port, ServerName, [trevrpc:qmux_alpn()]),
    {ok, Der} = ssl:peercert(Socket),
    ssl:close(Socket),
    Der.

tcp_connect(Port, ServerName, Alpn) ->
    ssl:connect(
        {127, 0, 0, 1},
        Port,
        [
            binary,
            {active, false},
            {verify, verify_none},
            {server_name_indication, ServerName},
            {alpn_advertised_protocols, Alpn}
        ],
        10000
    ).

server_name_case() ->
    Certs = #{<<"a.test">> => credentials("a.test"), <<"b.test">> => credentials("b.test")},
    {Server, Port, TcpPort} = start_server(
        fun(#{server_name := Name}) -> maps:find(Name, Certs) end, #{}
    ),
    try
        lists:foreach(
            fun(Name) ->
                #{cert := Cert} = maps:get(Name, Certs),
                ?assert(quic_presents(Port, binary_to_list(Name), Cert)),
                ?assertEqual(
                    #{server_name => Name, transport => quic, acme_challenge => false}, hello()
                ),
                ?assertEqual(Cert, tcp_cert(TcpPort, binary_to_list(Name))),
                ?assertEqual(
                    #{server_name => Name, transport => tcp, acme_challenge => false}, hello()
                )
            end,
            maps:keys(Certs)
        ),
        %% A name it has no certificate for fails the handshake.
        ?assertMatch({error, _}, tcp_connect(TcpPort, "c.test", [trevrpc:qmux_alpn()])),
        ?assertEqual(
            #{server_name => <<"c.test">>, transport => tcp, acme_challenge => false}, hello()
        )
    after
        trevrpc_server:stop(Server)
    end.

renewal_case() ->
    persistent_term:put(?MODULE, credentials("old.test")),
    {Server, Port, TcpPort} = start_server(fun(_) -> {ok, persistent_term:get(?MODULE)} end, #{
        http_fallback => fun(Req) -> trevrpc_http_request:reply(Req, 204, [], <<>>) end
    }),
    try
        #{cert := Old} = persistent_term:get(?MODULE),
        ?assert(quic_presents(Port, "old.test", Old)),
        ?assertEqual(Old, tcp_cert(TcpPort, "old.test")),
        New = credentials("new.test"),
        persistent_term:put(?MODULE, New),
        ?assert(quic_presents(Port, "new.test", maps:get(cert, New))),
        ?assertEqual(maps:get(cert, New), tcp_cert(TcpPort, "new.test"))
    after
        trevrpc_server:stop(Server),
        persistent_term:erase(?MODULE)
    end.

call_case() ->
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    {Server, Port, TcpPort} = start_server(
        fun(_) -> {ok, #{cert => Cert, key => Key}} end, #{webtransport => true}
    ),
    try
        lists:foreach(
            fun(Transport) ->
                {ok, Channel} = trevrpc_channel:start(#{
                    host => {127, 0, 0, 1},
                    port => Port,
                    tcp_port => TcpPort,
                    transport => Transport,
                    server_name => "localhost",
                    cacerts => CaCerts
                }),
                try
                    ?assertEqual(ok, trevrpc_channel:wait_until_ready(Channel, 10000)),
                    ?assertMatch(
                        {ok, <<"hi">>, _},
                        trevrpc_client:unary(Channel, ?UNARY, <<"hi">>, #{timeout => 10000})
                    )
                after
                    trevrpc_channel:close(Channel)
                end
            end,
            [quic, tcp]
        )
    after
        trevrpc_server:stop(Server)
    end.

failure_case() ->
    #{cert := Cert} = Good = credentials("ok.test"),
    {Server, Port, TcpPort} = start_server(
        fun
            (#{server_name := <<"error.test">>}) -> {error, no_certificate};
            (#{server_name := <<"crash.test">>}) -> error(crash);
            (#{server_name := <<"exit.test">>}) -> exit(self(), boom);
            (#{server_name := <<"other.test">>}) -> {ok, #{certificate => none}};
            (_) -> {ok, Good}
        end,
        #{}
    ),
    try
        lists:foreach(
            fun(Name) ->
                ?assertMatch({error, _}, tcp_connect(TcpPort, Name, [trevrpc:qmux_alpn()])),
                ?assertMatch(#{server_name := _}, hello()),
                ?assert(quic_refuses(Port, Name, Cert)),
                ?assertMatch(#{server_name := _}, hello())
            end,
            ["error.test", "crash.test", "exit.test", "other.test"]
        ),
        ?assertEqual(Cert, tcp_cert(TcpPort, "ok.test")),
        ?assert(quic_presents(Port, "ok.test", Cert))
    after
        trevrpc_server:stop(Server)
    end.

acme_case() ->
    Challenge = trevrpc_test_tls:acme_challenge("trevrpc.test"),
    Normal = credentials("trevrpc.test"),
    {Server, _Port, TcpPort} = start_server(
        fun
            (#{acme_challenge := true}) -> {ok, Challenge};
            (_) -> {ok, Normal}
        end,
        #{acme_tls_alpn => true}
    ),
    try
        {ok, Socket} = tcp_connect(TcpPort, "trevrpc.test", [?ACME_ALPN]),
        ?assertEqual(
            #{server_name => <<"trevrpc.test">>, transport => tcp, acme_challenge => true}, hello()
        ),
        ?assertEqual({ok, ?ACME_ALPN}, ssl:negotiated_protocol(Socket)),
        ?assertEqual({ok, maps:get(cert, Challenge)}, ssl:peercert(Socket)),
        %% The certificate authority only needs the handshake.
        ?assertEqual({error, closed}, ssl:recv(Socket, 0, 10000)),
        ssl:close(Socket),
        %% Everything else is served as before.
        ?assertEqual(maps:get(cert, Normal), tcp_cert(TcpPort, "trevrpc.test")),
        ?assertMatch(#{acme_challenge := false}, hello())
    after
        trevrpc_server:stop(Server)
    end.

acme_with_served_case() ->
    Normal = credentials("trevrpc.test"),
    {Server, _Port, TcpPort} = start_server(fun(_) -> {ok, Normal} end, #{acme_tls_alpn => true}),
    try
        {ok, Socket} = tcp_connect(TcpPort, "trevrpc.test", [?ACME_ALPN, trevrpc:qmux_alpn()]),
        ?assertMatch(#{acme_challenge := false}, hello()),
        ?assertEqual({ok, trevrpc:qmux_alpn()}, ssl:negotiated_protocol(Socket)),
        ssl:close(Socket)
    after
        trevrpc_server:stop(Server)
    end.

acme_off_case() ->
    Normal = credentials("trevrpc.test"),
    {Server, _Port, TcpPort} = start_server(fun(_) -> {ok, Normal} end, #{}),
    try
        ?assertMatch({error, _}, tcp_connect(TcpPort, "trevrpc.test", [?ACME_ALPN])),
        ?assertMatch(#{acme_challenge := false}, hello())
    after
        trevrpc_server:stop(Server)
    end.

flush_hellos() ->
    receive
        {hello, _} -> flush_hellos()
    after 0 -> ok
    end.

invalid_options_case() ->
    #{cert := Cert, key := Key} = credentials("trevrpc.test"),
    Resolver = fun(_) -> {ok, #{cert => Cert, key => Key}} end,
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    Cases = [
        {certificate, #{certificate => fun() -> ok end}},
        {certificate, #{certificate => Resolver, cert => Cert, key => Key}},
        {certificate, #{certificate => Resolver, certfile => "cert.pem", keyfile => "key.pem"}},
        {certificate, #{certificate => Resolver, development_certificate => Certificate}},
        {acme_tls_alpn, #{cert => Cert, key => Key, acme_tls_alpn => true}},
        {acme_tls_alpn, #{certificate => Resolver, acme_tls_alpn => yes}},
        {acme_tls_alpn, #{certificate => Resolver, acme_tls_alpn => true, tcp => false}}
    ],
    try
        lists:foreach(
            fun({Option, Opts}) ->
                ?assertEqual(
                    {error, {invalid_option, Option}}, trevrpc_server:start(Opts#{routes => #{}})
                )
            end,
            Cases
        )
    after
        trevrpc_dev_certificate:stop(Certificate)
    end,
    no_hello().

slow_resolver_case() ->
    #{cert := Cert} = Good = credentials("ok.test"),
    {Server, Port, TcpPort} = start_server(
        fun
            (#{server_name := <<"slow.test">>}) ->
                receive
                after infinity -> ok
                end;
            (_) ->
                {ok, Good}
        end,
        #{}
    ),
    try
        Started = erlang:monotonic_time(millisecond),
        ?assertMatch({error, _}, tcp_connect(TcpPort, "slow.test", [trevrpc:qmux_alpn()])),
        %% It was stopped, not left to wait.
        ?assert(erlang:monotonic_time(millisecond) - Started < 5000),
        ?assert(quic_refuses(Port, "slow.test", Cert)),
        ?assertEqual(Cert, tcp_cert(TcpPort, "ok.test")),
        ?assert(quic_presents(Port, "ok.test", Cert))
    after
        trevrpc_server:stop(Server)
    end.

malformed_case() ->
    #{cert := Cert, key := Key} = Good = credentials("ok.test"),
    Answers = #{
        <<"key.test">> => #{cert => Cert, key => not_a_key},
        <<"chain.test">> => #{cert => Cert, key => Key, cert_chain => not_a_list},
        <<"links.test">> => #{cert => Cert, key => Key, cert_chain => [not_a_certificate]},
        %% A record that is no key: ssl cannot encode it.
        <<"record.test">> => #{cert => Cert, key => {'ECPrivateKey', bogus}}
    },
    {Server, Port, TcpPort} = start_server(
        fun(#{server_name := Name}) -> {ok, maps:get(Name, Answers, Good)} end, #{}
    ),
    try
        lists:foreach(
            fun(Name) ->
                ?assertMatch(
                    {error, _}, tcp_connect(TcpPort, binary_to_list(Name), [trevrpc:qmux_alpn()])
                )
            end,
            maps:keys(Answers)
        ),
        lists:foreach(
            fun(Name) ->
                ?assert(quic_refuses(Port, Name, Cert))
            end,
            maps:keys(Answers)
        ),
        ?assertEqual(Cert, tcp_cert(TcpPort, "ok.test"))
    after
        trevrpc_server:stop(Server)
    end.

no_sni_case() ->
    #{cert := Cert} = Good = credentials("ok.test"),
    {Server, Port, TcpPort} = start_server(fun(_) -> {ok, Good} end, #{}),
    try
        %% The certificate is not for the address, which the client checks.
        ?assertNot(quic_connect(Port, #{cacerts => [Cert]}, 500)),
        ?assertEqual(
            #{server_name => undefined, transport => quic, acme_challenge => false}, hello()
        ),
        %% The channel may have tried again.
        flush_hellos(),
        {ok, Socket} = ssl:connect(
            {127, 0, 0, 1},
            TcpPort,
            [
                {verify, verify_none},
                {server_name_indication, disable},
                {alpn_advertised_protocols, [trevrpc:qmux_alpn()]}
            ],
            10000
        ),
        ssl:close(Socket),
        ?assertEqual(
            #{server_name => undefined, transport => tcp, acme_challenge => false}, hello()
        )
    after
        trevrpc_server:stop(Server)
    end.

pem_case() ->
    #{cert := Cert, key := Key} = credentials("pem.test"),
    #{key := OtherKey} = credentials("other.test"),
    CertPem = public_key:pem_encode([{'Certificate', Cert, not_encrypted}]),
    KeyPem = public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)]),
    OtherKeyPem = public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', OtherKey)]),
    ?assertEqual(
        {ok, #{cert => Cert, key => Key, cert_chain => []}},
        trevrpc_certificate:pem_certificate(CertPem, KeyPem)
    ),
    ?assertEqual({error, key_mismatch}, trevrpc_certificate:pem_certificate(CertPem, OtherKeyPem)),
    ?assertEqual({error, {no_certificate, pem}}, trevrpc_certificate:pem_certificate(<<>>, KeyPem)),
    ?assertEqual(
        {error, {no_private_key, pem}}, trevrpc_certificate:pem_certificate(CertPem, CertPem)
    ),
    Encrypted = public_key:pem_encode([
        public_key:pem_entry_encode(
            'ECPrivateKey', Key, {{"AES-128-CBC", crypto:strong_rand_bytes(16)}, "secret"}
        )
    ]),
    ?assertEqual(
        {error, {encrypted_private_key, pem}},
        trevrpc_certificate:pem_certificate(CertPem, Encrypted)
    ),
    Corrupt = public_key:pem_encode([{'ECPrivateKey', <<"not DER">>, not_encrypted}]),
    ?assertEqual(
        {error, {invalid_private_key, pem}}, trevrpc_certificate:pem_certificate(CertPem, Corrupt)
    ),
    %% RSA keys are matched too.
    #{cert := RsaCert, key := RsaKey} = public_key:pkix_test_root_cert("rsa.test", [
        {key, {rsa, 2048, 65537}}
    ]),
    RsaCertPem = public_key:pem_encode([{'Certificate', RsaCert, not_encrypted}]),
    RsaKeyPem = public_key:pem_encode([public_key:pem_entry_encode('RSAPrivateKey', RsaKey)]),
    ?assertMatch({ok, _}, trevrpc_certificate:pem_certificate(RsaCertPem, RsaKeyPem)),
    ?assertEqual({error, key_mismatch}, trevrpc_certificate:pem_certificate(RsaCertPem, KeyPem)).

%% resolve/2 from a caller that traps exits: the resolver's process is gone
%% once it returns, and so are its messages, whether the resolver answered or ran out of time, and it dies
%% with a caller that dies first. A resolver that exits, or is killed,
%% fails the handshake without taking a caller that does not trap exits
%% down.
helper_case() ->
    Good = credentials("ok.test"),
    Test = self(),
    Hello = #{server_name => undefined, transport => quic, acme_challenge => false},
    Resolve = fun(Resolver) ->
        {Caller, Ref} = spawn_monitor(fun() ->
            process_flag(trap_exit, true),
            Result = trevrpc_certificate:resolve(Resolver, Hello),
            {messages, Messages} = process_info(self(), messages),
            Test ! {self(), Result, Messages}
        end),
        receive
            {Caller, Result, Messages} ->
                receive
                    {'DOWN', Ref, process, Caller, _} -> ok
                end,
                {Result, Messages}
        after 10000 -> error(no_result)
        end
    end,
    Answer = fun(_) ->
        Test ! {resolver, self()},
        {ok, Good}
    end,
    ?assertMatch({{ok, #{cert := _}}, []}, Resolve(Answer)),
    gone(resolver()),
    Stall = fun(_) ->
        Test ! {resolver, self()},
        receive
        after infinity -> ok
        end
    end,
    ?assertEqual({{error, certificate_timeout}, []}, Resolve(Stall)),
    gone(resolver()),
    %% A resolver that traps exits is killed all the same.
    Trap = fun(Hello1) ->
        process_flag(trap_exit, true),
        Stall(Hello1)
    end,
    ?assertEqual({{error, certificate_timeout}, []}, Resolve(Trap)),
    gone(resolver()),
    lists:foreach(
        fun(Reason) ->
            Exit = fun(_) -> exit(self(), Reason) end,
            ?assertEqual({error, certificate_panic}, trevrpc_certificate:resolve(Exit, Hello))
        end,
        [boom, kill]
    ),
    %% A caller that dies while the resolver runs takes it along, even one
    %% that traps exits.
    lists:foreach(
        fun(Resolver) ->
            Caller = spawn(fun() -> trevrpc_certificate:resolve(Resolver, Hello) end),
            Worker = resolver(),
            exit(Caller, kill),
            gone(Worker)
        end,
        [Stall, Trap]
    ).

%% Waits for `Pid` to be gone, which it may not be yet when its caller
%% returns.
gone(Pid) ->
    Monitor = monitor(process, Pid),
    receive
        {'DOWN', Monitor, process, Pid, _} -> ok
    after 5000 -> error({alive, Pid})
    end.

resolver() ->
    receive
        {resolver, Pid} -> Pid
    after 10000 -> error(no_resolver)
    end.
