-module(trevrpc_bench_baseline_server).
-moduledoc """
The `server` subcommand: `trevrpc.interop.v1.Echo` over gRPC with grpcbox,
over HTTP/2 with TLS, and the REST transports' JSON API with cowboy, over
HTTP/2 or HTTP/1.1 with TLS, each on a port of its own. It prints
`{"grpc":<port>,"rest":<port>}` once both accept, and runs until its stdin
reaches EOF.

The gRPC server is grpcbox's, with its defaults, started as
`grpcbox:start_server/1` starts one (`grpcbox_services_sup`'s children),
except for the acceptor pool's TLS options: see
`m:trevrpc_bench_baseline_tls_pool`. The REST server is
`m:trevrpc_bench_baseline_rest_server`.
""".

-behaviour(supervisor).

-export([run/1, flags/0, start/1, start_rest/1, port/1, init/1]).

-doc "The flags `server` takes, without their `--`.".
-spec flags() -> [string()].
flags() ->
    ["cert", "key", "host", "port", "rest-port"].

-doc "Serves until stdin reaches EOF.".
-spec run(#{string() => string()}) -> 0.
run(Flags) ->
    {ok, Server} = start(Flags),
    {ok, Rest} = start_rest(Flags),
    io:format("~s~n", [
        json:encode(#{
            grpc => port(Server), rest => trevrpc_bench_baseline_rest_server:port(Rest)
        })
    ]),
    wait_for_eof(),
    0.

wait_for_eof() ->
    case io:get_line(standard_io, "") of
        eof -> ok;
        {error, _} -> ok;
        _ -> wait_for_eof()
    end.

-doc """
Starts grpcbox and a server with `--cert` and `--key` on `--host`
(127.0.0.1) and `--port` (0, a free one), returning its supervisor.
""".
-spec start(#{string() => string()}) -> supervisor:startlink_ret().
start(Flags) ->
    Cert = required(Flags, "cert"),
    Key = required(Flags, "key"),
    Host = host(Flags),
    Port = port_flag(Flags, "port"),
    {ok, _} = application:ensure_all_started([ssl, grpcbox]),
    ListenOpts = #{ip => Host, port => Port},
    GrpcOpts = #{
        service_protos => [interop_pb],
        services => #{'trevrpc.interop.v1.Echo' => trevrpc_bench_baseline_echo}
    },
    SslOpts = [
        {certfile, Cert},
        {keyfile, Key},
        {alpn_preferred_protocols, [<<"h2">>]}
    ],
    supervisor:start_link(?MODULE, {ListenOpts, GrpcOpts, SslOpts}).

-doc """
Starts the REST server with `--cert` and `--key` on `--host` (127.0.0.1)
and `--rest-port` (0, a free one), returning its listener's reference.
""".
-spec start_rest(#{string() => string()}) -> {ok, ranch:ref()} | {error, term()}.
start_rest(Flags) ->
    trevrpc_bench_baseline_rest_server:start(
        required(Flags, "cert"), required(Flags, "key"), host(Flags), port_flag(Flags, "rest-port")
    ).

host(Flags) ->
    case inet:parse_address(maps:get("host", Flags, "127.0.0.1")) of
        {ok, Host} -> Host;
        {error, _} -> throw({usage, "--host must be an IP address"})
    end.

port_flag(Flags, Name) ->
    try list_to_integer(maps:get(Name, Flags, "0")) of
        P when P >= 0, P =< 65535 -> P;
        _ -> throw({usage, "--" ++ Name ++ " must be between 0 and 65535"})
    catch
        error:badarg -> throw({usage, "--" ++ Name ++ " must be a number"})
    end.

required(Flags, Name) ->
    case Flags of
        #{Name := Value} -> Value;
        #{} -> throw({usage, "server needs --cert and --key"})
    end.

-doc "The port the server listens on.".
-spec port(pid()) -> inet:port_number().
port(Server) ->
    [Socket] = [
        Pid
     || {grpcbox_socket, Pid, _, _} <- supervisor:which_children(Server), is_pid(Pid)
    ],
    %% grpcbox_socket keeps its listening socket as its state.
    {Listener, _Monitor} = sys:get_state(Socket),
    {ok, Port} = inet:port(Listener),
    Port.

-doc """
grpcbox_services_sup's children, the services table it makes in this
process, and its socket, with only the acceptor pool replaced.
""".
init({ListenOpts, GrpcOpts, SslOpts}) ->
    Name = grpcbox_services_sup:services_sup_name(ListenOpts),
    {ok, {Flags, Children}} = grpcbox_services_sup:init([
        #{}, GrpcOpts, ListenOpts, #{}, #{}, Name
    ]),
    {ok, {Flags, [tls_pool(Child, SslOpts) || Child <- Children]}}.

tls_pool(#{id := grpcbox_pool, start := {grpcbox_pool, start_link, Args}} = Child, SslOpts) ->
    [Pool, Settings, ChatterboxOpts, _TransportOpts] = Args,
    Child#{
        start =>
            {trevrpc_bench_baseline_tls_pool, start_link, [
                Pool, Settings, ChatterboxOpts, SslOpts
            ]}
    };
tls_pool(Child, _SslOpts) ->
    Child.
