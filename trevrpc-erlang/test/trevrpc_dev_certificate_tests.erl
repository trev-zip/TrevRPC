%% The development certificate: what it certifies, the hashes a server
%% publishes over HTTP, and a server that presents it over QUIC and TCP to
%% clients that trust its PEM. The Rust runtime's tests cover its rotation.
-module(trevrpc_dev_certificate_tests).

-include_lib("eunit/include/eunit.hrl").
%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").

-import(trevrpc_test_http, [connect/1, close/1, request/3, request/5, header/2]).

-define(UNARY, <<"/test.Echo/Unary">>).
-define(HASHES, <<"/trevrpc/certificate-hashes">>).
%% call_test/2's waits for each channel to be ready and each call, in ms,
%% and its case's timeout, in s: the sum and 5 s for the rest.
-define(FIRST_READY, 25000).
-define(READY, 10000).
-define(CALL, 10000).
-define(CALL_TEST_TIMEOUT, ((?FIRST_READY + ?READY + 2 * ?CALL) div 1000 + 5)).

%% Each case starts a development certificate. The first one in a run loads
%% crypto and the public_key modules that build certificates, which takes
%% longer than eunit's default 5 s on a loaded machine, so each gets 30 s.
certificate_cases(Cases) ->
    [{timeout, 30, Case} || Case <- Cases].

%%% What it certifies

certifies_test_() ->
    certificate_cases([fun defaults/0, fun hosts/0, fun pem/0, fun registered_name/0]).

%% A self-signed ECDSA P-256 server certificate for the default names, with
%% a name of its own and no CA rights, as Go and Rust generate.
defaults() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    [Der, _Next] = ders(Certificate),
    ?assertMatch(
        #'OTPSubjectPublicKeyInfo'{
            algorithm = #'PublicKeyAlgorithm'{parameters = {namedCurve, ?secp256r1}}
        },
        (tbs(Der))#'OTPTBSCertificate'.subjectPublicKeyInfo
    ),
    ?assert(public_key:pkix_is_self_signed(Der)),
    ?assertEqual(
        [{dNSName, "localhost"}, {iPAddress, <<127, 0, 0, 1>>}, {iPAddress, <<1:128>>}],
        extension(Der, ?'id-ce-subjectAltName')
    ),
    ?assertEqual([?'id-kp-serverAuth'], extension(Der, ?'id-ce-extKeyUsage')),
    ?assertEqual(undefined, extension(Der, ?'id-ce-basicConstraints')),
    ?assertMatch(
        #'OTPTBSCertificate'{
            subject =
                {rdnSequence, [
                    [
                        #'AttributeTypeAndValue'{
                            type = ?'id-at-commonName',
                            value = {utf8String, <<"TrevRPC development">>}
                        }
                    ]
                ]}
        },
        tbs(Der)
    ),
    ?assert(public_key:pkix_verify_hostname(Der, [{dns_id, "localhost"}])),
    ?assert(public_key:pkix_verify_hostname(Der, [{ip, {127, 0, 0, 1}}])),
    ?assert(public_key:pkix_verify_hostname(Der, [{ip, {0, 0, 0, 0, 0, 0, 0, 1}}])),
    ?assertNot(public_key:pkix_verify_hostname(Der, [{dns_id, "example.com"}])),
    ok = trevrpc_dev_certificate:stop(Certificate).

%% Names that parse as IP addresses become IP address names, and the
%% defaults stand in for none.
hosts() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(#{
        hosts => [<<"dev.example">>, "192.0.2.1", "2001:db8::2"]
    }),
    [Der, _Next] = ders(Certificate),
    ?assertEqual(
        [
            {dNSName, "dev.example"},
            {iPAddress, <<192, 0, 2, 1>>},
            {iPAddress, <<16#20010db8:32, 2:96>>}
        ],
        extension(Der, ?'id-ce-subjectAltName')
    ),
    ok = trevrpc_dev_certificate:stop(Certificate),
    {ok, Defaults} = trevrpc_dev_certificate:start_link(#{hosts => []}),
    [DefaultDer, _DefaultNext] = ders(Defaults),
    ?assertMatch([{dNSName, "localhost"} | _], extension(DefaultDer, ?'id-ce-subjectAltName')),
    ok = trevrpc_dev_certificate:stop(Defaults).

%% The PEM holds the current and the next certificate, whose hashes are the
%% published ones.
pem() ->
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    ?assertEqual(
        trevrpc_dev_certificate:hashes(Certificate),
        [crypto:hash(sha256, Der) || Der <- ders(Certificate)]
    ),
    ok = trevrpc_dev_certificate:stop(Certificate).

registered_name() ->
    {ok, Pid} = trevrpc_dev_certificate:start_link(#{name => trevrpc_dev_certificate_test}),
    ?assertEqual(
        trevrpc_dev_certificate:hashes(Pid),
        trevrpc_dev_certificate:hashes(trevrpc_dev_certificate_test)
    ),
    ok = trevrpc_dev_certificate:stop(trevrpc_dev_certificate_test).

invalid_options_test() ->
    ?assertEqual(
        {error, {invalid_option, hosts}},
        trevrpc_dev_certificate:start_link(#{hosts => "localhost"})
    ),
    ?assertEqual(
        {error, {invalid_option, hosts}}, trevrpc_dev_certificate:start_link(#{hosts => [42]})
    ),
    ?assertEqual(
        {error, {invalid_option, hosts}}, trevrpc_dev_certificate:start_link(#{hosts => [""]})
    ),
    ?assertEqual(
        {error, {invalid_option, name}}, trevrpc_dev_certificate:start_link(#{name => "name"})
    ),
    ?assertEqual(
        {error, {invalid_option, port}}, trevrpc_dev_certificate:start_link(#{port => 1})
    ),
    ?assertEqual(
        {error, {invalid_option, options}}, trevrpc_dev_certificate:start_link([])
    ).

tbs(Der) ->
    #'OTPCertificate'{tbsCertificate = Tbs} = public_key:pkix_decode_cert(Der, otp),
    Tbs.

extension(Der, Id) ->
    #'OTPTBSCertificate'{extensions = Extensions} = tbs(Der),
    case lists:keyfind(Id, #'Extension'.extnID, Extensions) of
        #'Extension'{extnValue = Value} -> Value;
        false -> undefined
    end.

%% The current and the next certificate.
ders(Certificate) ->
    [
        Der
     || {'Certificate', Der, not_encrypted} <- public_key:pem_decode(
            trevrpc_dev_certificate:pem(Certificate)
        )
    ].

hashes_json(Current, Next) ->
    iolist_to_binary([
        <<"[{\"algorithm\":\"sha-256\",\"value\":\"">>,
        binary:encode_hex(Current, lowercase),
        <<"\"},{\"algorithm\":\"sha-256\",\"value\":\"">>,
        binary:encode_hex(Next, lowercase),
        <<"\"}]">>
    ]).

%%% A server that presents it

%% The cases make handshakes, which take longer than eunit's default 5 s on
%% a loaded machine, so each gets the 30 s of the other end-to-end tests, and
%% the call cases the budget of call_test/2.
server_test_() ->
    {setup, fun setup/0, fun cleanup/1, fun(Env) ->
        [
            {Name, {timeout, ?CALL_TEST_TIMEOUT, fun() -> call_case(Transport, Env) end}}
         || {Name, Transport} <- [
                {"calls over native QUIC trust the PEM", quic},
                {"calls over QMux over TLS trust the PEM", tcp}
            ]
        ] ++
            [
                {Name, {timeout, 30, Test}}
             || {Name, Test} <- server_tests(Env)
            ]
    end}.

server_tests(Env) ->
    [
        {"the hashes are published", fun() -> published_case(Env) end},
        {"the hashes path is claimed without a certificate", fun() -> not_found_case() end},
        {"a fallback alone publishes the hashes", fun() -> fallback_only_case(Env) end},
        {"a fallback handler publishes the hashes", fun() -> handler_case(Env) end},
        {"it excludes other certificates", fun() -> exclusive_case(Env) end},
        {"it must be running", fun() -> not_running_case() end},
        {"a server goes on with one that stopped", fun() -> stopped_case() end}
    ].

setup() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    logger:set_primary_config(level, none),
    %% Not linked to the process eunit's setup runs in.
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    #{certificate => Certificate}.

cleanup(#{certificate := Certificate}) ->
    ok = trevrpc_dev_certificate:stop(Certificate),
    logger:set_primary_config(level, notice).

start_server(Opts) ->
    {ok, Server} = trevrpc_server:start(
        maps:merge(
            #{
                ip => {127, 0, 0, 1},
                routes => #{
                    ?UNARY => #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
                },
                http_fallback => fun(Req) ->
                    trevrpc_http_request:reply(Req, 200, [], <<"fallback">>)
                end
            },
            Opts
        )
    ),
    Server.

%% The first channel loads the code of both ends, which takes long on a loaded
%% machine, so it gets ?FIRST_READY to be ready, and the second one ?READY. The
%% case's timeout, ?CALL_TEST_TIMEOUT, covers both channels' waits and calls.
call_case(Transport, #{certificate := Certificate}) ->
    Server = start_server(#{development_certificate => Certificate, webtransport => true}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    CaCerts = ders(Certificate),
    Hosts = [
        {{127, 0, 0, 1}, #{}, ?FIRST_READY},
        {{127, 0, 0, 1}, #{server_name => "localhost"}, ?READY}
    ],
    try
        lists:foreach(
            fun({Host, Extra, Ready}) ->
                {ok, Channel} = trevrpc_channel:start(Extra#{
                    host => Host,
                    port => Port,
                    tcp_port => TcpPort,
                    transport => Transport,
                    cacerts => CaCerts
                }),
                try
                    ?assertEqual(ok, trevrpc_channel:wait_until_ready(Channel, Ready)),
                    ?assertMatch(
                        {ok, <<"hello">>, _},
                        trevrpc_client:unary(Channel, ?UNARY, <<"hello">>, #{timeout => ?CALL})
                    )
                after
                    trevrpc_channel:close(Channel)
                end
            end,
            Hosts
        )
    after
        trevrpc_server:stop(Server)
    end.

published_case(#{certificate := Certificate}) ->
    with_client(
        #{
            development_certificate => Certificate,
            webtransport => true,
            http_path => <<"/api/rpc/">>
        },
        fun(Client) ->
            Path = <<"/api/rpc/certificate-hashes">>,
            [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
            {200, Headers, Body} = request(Client, <<"GET">>, Path),
            ?assertEqual(hashes_json(Current, Next), Body),
            ?assertEqual(<<"application/json">>, header(<<"content-type">>, Headers)),
            ?assertEqual(<<"no-store">>, header(<<"cache-control">>, Headers)),
            ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
            %% A query does not change the path.
            ?assertMatch({200, _, Body}, request(Client, <<"GET">>, <<Path/binary, "?t=1">>)),
            {405, Refused, _} = request(Client, <<"POST">>, Path, [], <<"x">>),
            ?assertEqual(<<"GET, HEAD">>, header(<<"allow">>, Refused)),
            %% Other paths stay the fallback's.
            ?assertMatch({200, _, <<"fallback">>}, request(Client, <<"GET">>, ?HASHES))
        end
    ).

not_found_case() ->
    with_client(
        (maps:with([cert, key], trevrpc_test_tls:credentials()))#{webtransport => true},
        fun(Client) ->
            {404, Headers, _} = request(Client, <<"GET">>, ?HASHES),
            ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers))
        end
    ).

%% A server that serves HTTP only for its fallback still claims the hashes
%% path, under the default HTTP path.
fallback_only_case(#{certificate := Certificate}) ->
    with_client(#{development_certificate => Certificate}, fun(Client) ->
        [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
        {200, _, Body} = request(Client, <<"GET">>, ?HASHES),
        ?assertEqual(hashes_json(Current, Next), Body),
        ?assertMatch({200, _, <<"fallback">>}, request(Client, <<"GET">>, <<"/trevrpc">>))
    end).

%% The handler answers as the server's own path does, and 500 once its
%% certificate stopped.
handler_case(_Env) ->
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    Opts = maps:with([cert, key], trevrpc_test_tls:credentials()),
    with_client(
        Opts#{http_fallback => trevrpc_dev_certificate:handler(Certificate)}, fun(Client) ->
            [Current, Next] = trevrpc_dev_certificate:hashes(Certificate),
            {200, Headers, Body} = request(Client, <<"GET">>, <<"/hashes">>),
            ?assertEqual(hashes_json(Current, Next), Body),
            ?assertEqual(<<"application/json">>, header(<<"content-type">>, Headers)),
            ?assertEqual(<<"no-store">>, header(<<"cache-control">>, Headers)),
            ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Headers)),
            ?assertMatch({200, _, <<>>}, request(Client, <<"HEAD">>, <<"/hashes">>)),
            {405, Refused, _} = request(Client, <<"POST">>, <<"/hashes">>),
            ?assertEqual(<<"GET, HEAD">>, header(<<"allow">>, Refused)),
            ?assertEqual(<<"*">>, header(<<"access-control-allow-origin">>, Refused)),
            ok = trevrpc_dev_certificate:stop(Certificate),
            ?assertMatch({500, _, _}, request(Client, <<"GET">>, <<"/hashes">>))
        end
    ).

exclusive_case(#{certificate := Certificate}) ->
    lists:foreach(
        fun(Others) ->
            ?assertEqual(
                {error, {invalid_option, development_certificate}},
                trevrpc_server:start(Others#{
                    development_certificate => Certificate, routes => #{}
                })
            )
        end,
        [
            maps:with([cert, key], trevrpc_test_tls:credentials()),
            #{certfile => "cert.pem", keyfile => "key.pem"}
        ]
    ),
    ?assertEqual(
        {error, {invalid_option, development_certificate}},
        trevrpc_server:start(#{development_certificate => "certificate", routes => #{}})
    ).

not_running_case() ->
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    ok = trevrpc_dev_certificate:stop(Certificate),
    ?assertEqual(
        {error, {invalid_option, development_certificate}},
        trevrpc_server:start(#{development_certificate => Certificate, routes => #{}})
    ).

stopped_case() ->
    {ok, Certificate} = trevrpc_dev_certificate:start(),
    Server = start_server(#{development_certificate => Certificate}),
    try
        [Der, _Next] = ders(Certificate),
        ok = trevrpc_dev_certificate:stop(Certificate),
        Client = connect(Server),
        ?assertEqual({ok, Der}, ssl:peercert(Client)),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.

with_client(Opts, Test) ->
    Server = start_server(Opts),
    try
        Client = connect(Server),
        Test(Client),
        close(Client)
    after
        trevrpc_server:stop(Server)
    end.
