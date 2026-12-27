%% Loads trevrpc with the library of the trevrpc_native package for this platform, and makes a call
%% through it over QUIC and over TCP. The arguments are the packages, {Application, Os,
%% Architecture}, each of which trevrpc_nif:package/2 must name for its platform.
main(Targets) ->
    false = os:getenv("TREVRPC_NIF"),
    [] = filelib:wildcard(filename:join(code:lib_dir(trevrpc), "priv/*")),
    lists:foreach(fun check/1, Targets),
    {error, {unsupported_platform, "riscv64-unknown-linux-gnu"}} =
        trevrpc_nif:package({unix, linux}, "riscv64-unknown-linux-gnu"),

    {ok, _} = application:ensure_all_started(trevrpc),
    {ok, Certificate} = trevrpc_dev_certificate:start_link(),
    {ok, Server} = trevrpc_server:start_link(#{
        port => 0,
        development_certificate => Certificate,
        routes => #{
            <<"/test.Load/Echo">> =>
                #{kind => unary, handler => fun(Request, _Call) -> {ok, Request} end}
        }
    }),
    {ok, Port} = trevrpc_server:port(Server),
    CaCerts = [
        Der
     || {_, Der, _} <- public_key:pem_decode(trevrpc_dev_certificate:pem(Certificate))
    ],
    lists:foreach(
        fun({Transport, Expected}) ->
            {ok, Channel} = trevrpc_channel:connect(
                #{host => "localhost", port => Port, cacerts => CaCerts, transport => Transport},
                5000
            ),
            Expected = trevrpc_channel:transport(Channel),
            {ok, <<"hello">>, _} =
                trevrpc_client:unary(Channel, <<"/test.Load/Echo">>, <<"hello">>, #{timeout => 5000}),
            ok = trevrpc_channel:close(Channel)
        end,
        [{quic, quic}, {tcp, qmux}]
    ),
    ok = trevrpc_server:stop(Server),
    io:format("called ~s over QUIC and QMux~n", [erlang:system_info(system_architecture)]).

check(Target) ->
    {ok, Tokens, _} = erl_scan:string(Target ++ "."),
    {ok, {Application, Os, Architecture}} = erl_parse:parse_term(Tokens),
    {ok, Application} = trevrpc_nif:package(Os, Architecture).
