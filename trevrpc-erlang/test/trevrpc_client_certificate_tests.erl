%% The certificates that a server asks its clients for: whom it accepts and
%% refuses over QUIC and TCP, whatever it presents itself, and the options that
%% would accept nobody, or everybody by mistake.
-module(trevrpc_client_certificate_tests).

-include_lib("eunit/include/eunit.hrl").

-define(UNARY, <<"/test.Echo/Unary">>).

client_certificate_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(_) ->
        [
            {"fixed credentials", fun() -> served_case(fixed) end},
            {"a development certificate", fun() -> served_case(development) end},
            {"a certificate resolver", fun() -> served_case(resolver) end},
            {"authorities from a file", fun file_case/0},
            {"an ACME challenge needs no certificate", fun acme_case/0},
            {"invalid options", fun invalid_options_case/0}
        ]
    end}.

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none).

cleanup(_) ->
    logger:set_primary_config(level, notice).

%% Servers that present `Kind`: one that requires a certificate, one that does
%% not, and one that asks for none.
served_case(Kind) ->
    Ours = #{cacerts := CaCerts} = trevrpc_test_tls:client(),
    Theirs = trevrpc_test_tls:client(),
    with_server(Kind, #{client_cacerts => CaCerts}, fun(Server) ->
        ?assertEqual(refused, quic(Server)),
        ?assertEqual(refused, request(Server, none)),
        ?assertEqual(refused, request(Server, Theirs)),
        ?assertEqual(accepted, request(Server, Ours))
    end),
    Optional = #{client_cacerts => CaCerts, client_certificate_required => false},
    with_server(Kind, Optional, fun(Server) ->
        ?assertEqual(accepted, quic(Server)),
        ?assertEqual(accepted, request(Server, none)),
        ?assertEqual(refused, request(Server, Theirs)),
        ?assertEqual(accepted, request(Server, Ours))
    end),
    with_server(Kind, #{}, fun(Server) ->
        ?assertEqual(accepted, quic(Server)),
        ?assertEqual(accepted, request(Server, Theirs))
    end).

file_case() ->
    [Ours, Second, Theirs] = [trevrpc_test_tls:client() || _ <- lists:seq(1, 3)],
    Pem = public_key:pem_encode([
        {'Certificate', Der, not_encrypted}
     || #{cacerts := CaCerts} <- [Ours, Second], Der <- CaCerts
    ]),
    {File, Dir} = trevrpc_test_ffi:write_temporary(Pem),
    try
        with_server(fixed, #{client_cacertfile => File}, fun(Server) ->
            ?assertEqual(accepted, request(Server, Ours)),
            ?assertEqual(accepted, request(Server, Second)),
            ?assertEqual(refused, request(Server, Theirs)),
            ?assertEqual(refused, request(Server, none))
        end)
    after
        trevrpc_test_ffi:remove(Dir)
    end.

%% The certificate authority has no certificate for the server, and has seen the
%% challenge's by the time it is refused for that.
acme_case() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:acme_challenge("localhost"),
    #{cacerts := CaCerts} = trevrpc_test_tls:client(),
    Resolver = fun
        (#{acme_challenge := true}) -> {ok, #{cert => Cert, key => Key}};
        (_) -> {error, none}
    end,
    {ok, Server} = trevrpc_server:start(#{
        ip => {127, 0, 0, 1},
        routes => #{},
        certificate => Resolver,
        acme_tls_alpn => true,
        client_cacerts => CaCerts
    }),
    try
        {ok, TcpPort} = trevrpc_server:tcp_port(Server),
        {ok, Socket} = connect(TcpPort, none, [<<"acme-tls/1">>]),
        ?assertEqual({ok, Cert}, ssl:peercert(Socket)),
        ssl:close(Socket)
    after
        trevrpc_server:stop(Server)
    end.

invalid_options_case() ->
    #{cacerts := CaCerts} = trevrpc_test_tls:client(),
    {NoCertificate, Dir} = trevrpc_test_ffi:write_temporary(<<"no PEM">>),
    Missing = filename:join(Dir, "missing.pem"),
    Cases = [
        {{invalid_option, client_cacerts}, #{client_cacerts => []}},
        {{invalid_option, client_cacerts}, #{client_cacerts => undefined}},
        {{invalid_option, client_cacerts}, #{client_cacerts => hd(CaCerts)}},
        {{invalid_option, client_cacerts}, #{client_cacerts => [certificate]}},
        {
            {invalid_option, client_cacertfile},
            #{client_cacerts => CaCerts, client_cacertfile => NoCertificate}
        },
        {{no_certificate, NoCertificate}, #{client_cacertfile => NoCertificate}},
        {{enoent, Missing}, #{client_cacertfile => Missing}},
        {
            {invalid_option, client_certificate_required},
            #{client_cacerts => CaCerts, client_certificate_required => undefined}
        },
        %% Without authorities, it would refuse nobody.
        {{invalid_option, client_certificate_required}, #{client_certificate_required => true}}
    ],
    #{cert := Cert, key := Key} = trevrpc_test_tls:self_signed(),
    Start = fun(Opts) ->
        trevrpc_server:start(Opts#{cert => Cert, key => Key, routes => #{}})
    end,
    try
        [?assertEqual({error, Reason}, Start(Opts)) || {Reason, Opts} <- Cases],
        %% The runtime reads the certificates themselves.
        ?assertMatch({error, <<_, _/binary>>}, Start(#{client_cacerts => CaCerts ++ [<<"DER">>]}))
    after
        trevrpc_test_ffi:remove(Dir)
    end.

with_server(Kind, Opts, Test) ->
    {Presented, CaCerts, Stop} = presented(Kind),
    {ok, Server} = trevrpc_server:start(
        maps:merge(maps:merge(Presented, Opts), #{
            ip => {127, 0, 0, 1},
            routes => #{
                ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
            },
            http_fallback => fun(Request) ->
                trevrpc_http_request:reply(Request, 204, [], <<>>)
            end
        })
    ),
    try
        {ok, Port} = trevrpc_server:port(Server),
        {ok, TcpPort} = trevrpc_server:tcp_port(Server),
        Test(#{port => Port, tcp_port => TcpPort, cacerts => CaCerts})
    after
        trevrpc_server:stop(Server),
        Stop()
    end.

%% What a server presents, the roots of a client that trusts it, and what to do
%% once it stopped.
presented(development) ->
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    Pem = trevrpc_dev_certificate:pem(Certificate),
    CaCerts = [Der || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(Pem)],
    {#{development_certificate => Certificate}, CaCerts, fun() ->
        trevrpc_dev_certificate:stop(Certificate)
    end};
presented(Kind) ->
    #{cert := Cert, key := Key, cacerts := CaCerts} = trevrpc_test_tls:credentials(),
    Own = #{cert => Cert, key => Key},
    Presented =
        case Kind of
            fixed -> Own;
            resolver -> #{certificate => fun(_Hello) -> {ok, Own} end}
        end,
    {Presented, CaCerts, fun() -> ok end}.

%% What becomes of a call over QUIC, of this runtime's client, which has no
%% certificate. It may be connected before it is refused, as with TCP below.
quic(#{port := Port, cacerts := CaCerts}) ->
    {ok, Channel} = trevrpc_channel:start(#{
        host => {127, 0, 0, 1},
        port => Port,
        transport => quic,
        server_name => "localhost",
        cacerts => CaCerts
    }),
    try
        _ = trevrpc_channel:wait_until_ready(Channel, 10000),
        case trevrpc_client:unary(Channel, ?UNARY, <<"hi">>, #{timeout => 10000}) of
            {ok, <<"hi">>, _} -> accepted;
            {error, #{code := unavailable}} -> refused
        end
    after
        trevrpc_channel:close(Channel)
    end.

%% What becomes of an HTTP request of a client with this certificate. With TLS
%% 1.3, it is connected before the server refuses it.
request(#{tcp_port := TcpPort}, Client) ->
    maybe
        {ok, Socket} ?= connect(TcpPort, Client, [<<"http/1.1">>]),
        _ = ssl:send(Socket, <<"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n">>),
        Answer = ssl:recv(Socket, 0, 10000),
        ssl:close(Socket),
        case Answer of
            {ok, <<"HTTP/1.1 204", _/binary>>} -> accepted;
            {error, Reason} when Reason =/= timeout -> refused
        end
    else
        {error, {tls_alert, _}} -> refused
    end.

connect(TcpPort, Client, Alpn) ->
    Own =
        case Client of
            none -> [];
            #{cert := Cert, key := Key} -> [{cert, Cert}, {key, Key}]
        end,
    ssl:connect(
        {127, 0, 0, 1},
        TcpPort,
        [
            binary,
            {active, false},
            {verify, verify_none},
            {server_name_indication, "localhost"},
            {alpn_advertised_protocols, Alpn}
            | Own
        ],
        10000
    ).
