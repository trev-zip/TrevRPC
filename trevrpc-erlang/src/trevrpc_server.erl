-module(trevrpc_server).
-moduledoc """
A TrevRPC server over native QUIC (ALPN `trevrpc/1`), with QMux over
TLS on a TCP listener for clients that cannot reach UDP.

```erlang
Routes = #{
    <<"/example.greeter.Greeter/SayHello">> => #{
        kind => unary,
        handler => fun(Request, _Call) -> {ok, reply(Request)} end
    }
},
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433, certfile => "cert.pem", keyfile => "key.pem", routes => Routes
}),
{ok, Port} = trevrpc_server:port(Server).
```

With `webtransport => true`, the server also serves browsers, at the
HTTP path (`http_path`, `/trevrpc` by default), for the sessions that
`webtransport_admission` accepts (see `m:trevrpc_admission`): WebTransport over HTTP/3 on the UDP socket,
and QMux over WebSocket on the TCP listener. Each HTTP/3 connection
carries at most one WebTransport session, whose calls count against
`max_streams_per_connection` as a connection's would.

With `http_fallback => Handler`, every other HTTP request on the same
sockets goes to `Handler`, over HTTP/3, HTTP/2 and HTTP/1.1, such as the
static content of a web application: see `m:trevrpc_http_request`.
TrevRPC claims the HTTP path while `webtransport` is on, and refuses
requests there that open no session; setting a fallback serves those HTTP
versions even with it off. HTTP/2 and HTTP/1.1 responses advertise HTTP/3 through `Alt-Svc`.

With `development_certificate => Certificate` (see `m:trevrpc_dev_certificate`), the server presents that rotating self-signed
certificate over QUIC and TCP, in place of `cert` or `certfile`, which it
excludes, as the hashes it publishes would not match another
certificate. It answers `GET` and `HEAD` requests for its HTTP path
followed by `/certificate-hashes` with the certificate's hashes as JSON,
over every HTTP version it speaks, for the JavaScript client's
`fetchServerCertificateHashes` option. That path is claimed whenever the
server speaks HTTP: without a development certificate it answers `404`,
which tells the client that the browser trusts the certificate already,
instead of passing the request to the fallback. Both responses allow any
origin to read them.

With `certificate => Resolver`, every QUIC and TCP handshake asks
`Resolver` for its certificate, as Go's `GetCertificate` does, so a
certificate that renews, or one per server name, is served from the next
handshake on: an ACME client's, for one. It gets a `t:tls_hello/0`:
the server name (SNI) the client sent, if any, the transport, and
whether the handshake is the TLS-ALPN-01 challenge of an ACME
certificate authority. It returns `{ok, #{cert, key}}`, with a
`cert_chain` if the certificate has one, as the `cert`, `key` and
`cert_chain` options take them, or `{error, Reason}`, which fails the
handshake, as when it has no certificate yet; one that crashes or
returns anything else fails it too, and is logged as an error. It runs
in a process of its own, once per handshake, and must return at once, from
what it holds, not from a certificate authority: the server's other QUIC
connections wait while it answers a QUIC handshake. One that takes 900 ms is
killed, which fails the handshake and is logged as an error. It excludes the
other TLS credentials.

With `acme_tls_alpn => true`, which takes a `certificate` resolver and
the TCP listener, the TCP listener also offers `acme-tls/1`, for the
TLS-ALPN-01 challenge (RFC 8737): a handshake that offers it and none of
the protocols served is one, which asks the resolver with
`acme_challenge => true` for the challenge certificate, and the
connection is closed once the handshake completed. QUIC never offers it,
as certificate authorities validate that challenge over TCP only.

With `client_cacertfile => File`, a PEM file of certificate authorities, or
`client_cacerts`, the same as DER certificates, the server asks every client for
a certificate that one of them issued, and refuses clients without one, or with
`client_certificate_required => false` only those with another. That goes for
everything on its two ports: native calls, browser sessions and the requests of
the HTTP fallback. A client that resumes a TLS session is not asked again.
Authorizers and interceptors get the certificate of a call's client in
`t:call_info/0`, handlers with `trevrpc_call:client_certificates/1`, and the
HTTP fallback with `trevrpc_http_request:client_certificates/1`. Authorities
that are missing or cannot be read fail the start.

With `validate_all_addresses => true`, every connection attempt over
QUIC from an address QUIC has not validated must first prove it: the
UDP socket answers its Initial packet with a Retry, and keeps no state
for the connection until the client sends it back with the Retry's
token, which costs the client a round trip. This protects against a
flood of handshakes from spoofed addresses. A client that kept the
address validation token (NEW_TOKEN) of an earlier connection to the
address skips the round trip. It is off by default. Once a connection
has completed its handshake, its address is proven either way, so the
client's address in `t:call_info/0` is a sound key for per-client
limits, except for the calls that run from 0-RTT early data
(`early_data`), which a replay can send from any address.

With `address_validation_rate => Rate`, as the Go and Rust servers have,
only the attempts that arrive faster than that many a second must prove
their address, so that no client pays the round trip while the server is
not under a flood. The rate is a token bucket over the attempts from
addresses that have not validated: the first `Rate` attempts of a second
go through, and bursts of up to a second's worth, and the bucket refills
at `Rate` a second. `Rate` is from 1 to 1,000,000,000. An attempt that carries a token of an earlier
connection never takes one from it. `validate_all_addresses` wins when both
are set. Neither is on by default.

With `trusted_tcp_proxies`, the networks of TCP load balancers that pass
TLS through (`{Address, PrefixLength}`, or CIDR notation as
`<<"10.0.0.0/8">>`), a TCP connection from one of them must begin with a
PROXY protocol header, version 1 or 2, before its TLS handshake and
within its timeout. The client the header names is the connection's
peer: in `t:call_info/0`, admission requests and the HTTP fallback's
requests. A version 2 `LOCAL` header, as health checks send, a version 1
`UNKNOWN` one, or one for another address family than TCP over IPv4 or
IPv6 leaves the load balancer's own address. A connection without a
valid header is closed and logged, at warning level. Connections from anywhere else are never read for a header, so
clients cannot claim another address. IPv4 networks also match the
IPv4-mapped peers of a dual-stack socket. There are none by default.

With `trusted_udp_proxies`, the networks (in the same notation) of UDP
load balancers, every datagram from one of them must begin with a PROXY
protocol header, version 2, as the Go and Rust servers read. The server
strips it before QUIC reads the datagram, so QUIC keeps talking to the
load balancer, whose address is where replies go, and the client the
header names is the peer of the connection's calls, admission requests
and fallback requests, like a TCP proxy's. The load balancer's address
is kept while its datagrams come. A datagram without a valid header is
dropped, and the datagrams dropped are logged at warning level, at most once
every 10 seconds. A `LOCAL` header, or one for another address family than UDP over IPv4
or IPv6, leaves the load balancer's own address. Datagrams from anywhere
else are never read for a header, so clients cannot claim another
address. There are none by default.

An HTTP request whose host is another name than the TLS server name (SNI)
its client sent for the connection is answered `421 Misdirected Request`,
over every HTTP version and whatever its path, before admission,
browser sessions or the fallback see it. Browsers send such requests
when the certificate covers both names (connection coalescing), and
retry them on a new connection after a `421`, which a proxy that routes
by SNI then sends to the right server. The port, a trailing dot and case
do not count, and a connection without SNI, as a client opens to an IP
address, or a request for an IP address is always served; an SNI that
is an IP address counts as none. Each `421` is logged at debug level,
and comes before the certificate hashes too.
`misdirected_request_check => false` serves every host, as a server
whose clients reach it through a proxy that terminates TLS and sends a
server name of its own needs.

Messages are opaque binaries here: a handler decodes its request and
encodes its response, usually through generated code. See
`m:trevrpc_call` for the handler API.

With a `validator`, request messages are checked after they are decoded
and before a handler sees them, so that a request that breaks its rules,
such as its `buf.validate` ones, fails with `invalid_argument` and a
`buf.validate.Violations` detail: see `m:trevrpc_validator`. Without
one, requests are not checked.

With an `authorizer`, every call that passed the protocol's checks is
authorized before the server looks up its method, so that a caller the
authorizer rejects learns nothing about which methods exist. With
`interceptors`, each runs around the handler of every call that reached
it, once per handler invocation, and can register a function the server
calls once with how the call ended. See `t:authorizer/0` and `t:interceptor/0`, and `m:trevrpc_authorizer` for ready-made
authorizers.

With `telemetry` set to `true`, every call emits the `telemetry` events
of `m:trevrpc_telemetry`. They are off by default, as a server that
nothing listens to should not pay for them: each call then builds and
emits nothing.

The Rust runtime, a library that the VM loads, runs every connection and the
protocol on threads of its own. Each call runs its handler in a process of
its own, which can be stopped at any moment: that is how deadlines,
cancellation and shutdown end a handler, whether or not it cooperates.
""".

-behaviour(gen_server).

-export([start_link/1, start/1, port/1, tcp_port/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).
-export([is_congestion_control/1]).

-export_type([options/0, routes/0, route/0, handler/0, result/0, prefix/0]).
-export_type([congestion_control/0]).
-export_type([authorizer/0, interceptor/0, finish/0, call_info/0, finished/0]).
-export_type([certificate_resolver/0, tls_hello/0]).

%% A handler's outcome. `ok` (streaming responses) and `{ok, Response}`
%% (single responses) end the call with OK; `{error, Status}` with that
%% status. A response is the message's bytes, or a term the route's codec
%% encodes.
-type result() :: ok | {ok, term()} | {error, trevrpc_status:status()}.

%% What an authorizer and the interceptors know of a call: its method path
%% (`/package.Service/Method`), split into its service and method names,
%% its kind, its request metadata (the connection metadata merged in), the
%% client's address if the transport knows it, the verified certificate chain
%% of the client in DER (`client_certificates`, empty for a client without one;
%% see `trevrpc_call:client_certificates/1`), the transport it travelled
%% over (see `t:trevrpc:transport/0`), whether it runs from 0-RTT early
%% data (`early_data`, see `trevrpc_call:early_data/1`), and its deadline in
%% `erlang:monotonic_time(millisecond)` units. Interceptors also get the
%% `context` that the authorizer and the interceptors before them passed
%% on.
-type call_info() :: #{
    method := binary(),
    service := binary(),
    method_name := binary(),
    kind := trevrpc_method:kind(),
    metadata := trevrpc_metadata:metadata(),
    peer := {inet:ip_address(), inet:port_number()} | undefined,
    client_certificates := [public_key:der_encoded()],
    transport := trevrpc:transport(),
    early_data := boolean(),
    deadline := integer() | infinity,
    context => map()
}.

%% Authorizes a call, after the protocol's checks and before the server
%% looks up the call's method, so that it treats a method the server does
%% not have like every other: a caller it rejects learns nothing about
%% which methods exist. It does not see request messages. `ok` and `{ok,
%% Context}` authorize the call; a context is what the authorizer passes on
%% to the interceptors and the handler (`trevrpc_call:context/1`),
%% such as the user it found for the request's credentials, so that the
%% handler need not look it up again. `{error, Status}` rejects the call
%% with that status, usually `unauthenticated` or `permission_denied`.
%%
%% It runs in the call's process, once the server admitted the call, so the
%% call's deadline, its cancellation and the server's shutdown stop it as
%% they stop a handler. One that crashes, or returns anything else, fails
%% the call with `internal`, and the cause goes to the logger. A call that
%% the server refuses for optimistic stream compression is replayed by the
%% client and authorized again, so an authorizer must not have side effects
%% that a second authorization of the same call would repeat: put those,
%% such as counting calls against a rate limit, in an interceptor, which
%% runs once per handler invocation.
-type authorizer() ::
    fun((call_info()) -> ok | {ok, map()} | {error, trevrpc_status:status()}).

%% Runs around the handler of every call that the authorizer accepted and
%% whose method the server has, for what each call needs once, such as a
%% log line, a trace span or a rate limit. Interceptors run in order, in
%% the call's process, immediately before the handler, so once per handler
%% invocation: a call replayed after a refusal of optimistic stream
%% compression reaches them once. They do not see messages.
%%
%% `ok` lets the call go on; `{ok, Finish}` also registers a function the
%% server calls once when the call ends, with how it ended (`undefined` for
%% none), and `{ok, Finish, Context}` adds to the context the handler gets,
%% as an authorizer's does. `{error, Status}` ends the call with that status
%% instead, without running the handler or later interceptors; the finish
%% functions of the earlier ones still run. One that crashes, or returns
%% anything else, ends the call with `internal`, and the cause goes to the
%% logger.
-type interceptor() ::
    fun(
        (call_info()) ->
            ok
            | {ok, finish() | undefined}
            | {ok, finish() | undefined, map()}
            | {error, trevrpc_status:status()}
    ).

%% Called once when a call that registered it ends, however it ends: after
%% its terminal status went out, or when its deadline, the client, the
%% server's shutdown or the connection's end stopped it. The finish
%% functions of a call run in a process of their own, the last registered
%% first, so a function cannot hold the connection back, and must capture
%% what it needs, such as a trace span, rather than read the call's process
%% dictionary. One that crashes is logged, and the others still run.
%%
%% Each call that registered any starts such a process when it ends, so
%% finish functions must not block: one that waits on the network, such as
%% an exporter, would let a process pile up for every call under load. Hand
%% slow work to a process of the application's own, which can bound and
%% batch it.
-type finish() :: fun((finished()) -> term()).

%% How a call ended: its method, as in `t:call_info/0`, the status it
%% ended with, and the microseconds since its stream opened. The status is
%% the one the server decided on, which is what the client got, except that
%% an `internal` status keeps the message the client does not see.
-type finished() :: #{
    method := binary(),
    service := binary(),
    method_name := binary(),
    kind := trevrpc_method:kind(),
    status := trevrpc_status:status(),
    elapsed := non_neg_integer()
}.

%% Unary and server-streaming handlers get the request message;
%% client-streaming and bidirectional ones read requests from the call.
-type handler() ::
    fun((term(), trevrpc_call:call()) -> result())
    | fun((trevrpc_call:call()) -> result()).

%% `request_type` and `response_type` are the protobuf full names of the
%% method's messages, which pick their compression dictionaries, and
%% `compression` how its messages may be compressed without one (see
%% `t:trevrpc_compression:directions/0`). With a `codec`, handlers get and give
%% decoded messages; without one, their bytes.
%%
%% `delivery` (see `t:trevrpc_method:deliveries/0`) lets the
%% responses of a server-streaming or bidirectional method travel as
%% datagrams when it makes them `unreliable`, on calls whose client gave
%% them a flow over native QUIC: they can be lost or reordered, but are never
%% duplicated. Each goes on a message stream of its own instead when it does
%% not fit a datagram, if the client's REQUEST asked for message streams, and
%% else on the call's stream. `droppable` responses all go on message streams
%% so, where the client asks for them, which a handler may abandon once they
%% are stale with `trevrpc_call:supersede/1,2`. Message streams are
%% opened on native QUIC only: on WebTransport the responses stay on the
%% call's stream. Request datagrams and request message streams are
%% accepted on every call with a flow, so `requests` only turns the route's
%% stream compression of requests into per-message compression, as the
%% client compresses them.
%%
%% `priority` (see `t:trevrpc_priority:spec/0`) is the default priority
%% of the route's responses, for calls whose request carries none; a handler
%% can change its call's with `trevrpc_call:set_priority/2`.
%%
%% `early_data => true` lets the route's calls run from 0-RTT early data,
%% where a replay can run them again, on a server with `early_data => true`;
%% only unary and server-streaming routes can take it. Generated routes
%% carry the method's schema options.
-type route() :: #{
    kind := trevrpc_method:kind(),
    handler := handler(),
    request_type => binary(),
    response_type => binary(),
    compression => trevrpc_compression:directions(),
    codec => trevrpc_codec:codec(),
    delivery => trevrpc_method:deliveries(),
    priority => trevrpc_priority:spec(),
    early_data => boolean()
}.

%% What a TLS handshake tells of the certificate it wants: the server name
%% (SNI) the client sent, if any, the transport, and whether it is the
%% TLS-ALPN-01 challenge of an ACME certificate authority, which offers
%% only `acme-tls/1` (RFC 8737), over TCP.
-type tls_hello() :: #{
    server_name := binary() | undefined,
    transport := quic | tcp,
    acme_challenge := boolean()
}.

%% Returns the certificate a handshake presents, which may have a chain but
%% needs none, or why it has none, which fails the handshake.
-type certificate_resolver() :: fun(
    (tls_hello()) ->
        {ok, #{
            cert := public_key:der_encoded(),
            key := term(),
            cert_chain => [public_key:der_encoded()]
        }}
        | {error, term()}
).

%% A network: an address and the length of its prefix in bits, or the same in
%% CIDR notation, as `"10.0.0.0/8"`.
-type prefix() :: {inet:ip_address(), 0..128} | unicode:chardata().

%% Method paths (`/package.Service/Method`) to their routes.
-type routes() :: #{binary() => route()}.

%% A congestion controller of QUIC connections: Cubic, the default, or BBRv3,
%% which is experimental. See "Congestion Control" in the wiki.
-type congestion_control() :: cubic | bbr3.

-type options() :: #{
    routes := routes(),
    port => inet:port_number(),
    ip => inet:ip_address(),
    cert => public_key:der_encoded(),
    cert_chain => [public_key:der_encoded()],
    key => term(),
    certfile => file:filename_all(),
    keyfile => file:filename_all(),
    development_certificate => trevrpc_dev_certificate:certificate(),
    certificate => certificate_resolver(),
    acme_tls_alpn => boolean(),
    client_cacerts => [public_key:der_encoded(), ...],
    client_cacertfile => file:filename_all(),
    client_certificate_required => boolean(),
    tcp => boolean(),
    tcp_port => inet:port_number(),
    trusted_tcp_proxies => [prefix()],
    trusted_udp_proxies => [prefix()],
    max_frame_size => pos_integer(),
    max_connections => pos_integer(),
    validate_all_addresses => boolean(),
    %% 1 to 1,000,000,000.
    address_validation_rate => pos_integer(),
    max_streams_per_connection => pos_integer(),
    max_concurrent_requests => pos_integer(),
    max_stream_messages => pos_integer() | infinity,
    max_stream_body_size => pos_integer() | infinity,
    initial_request_timeout => timeout(),
    %% How long a streaming call's request side may go without a message
    %% while its handler waits for one in trevrpc_call:recv/1, and a handler
    %% that streams responses without sending one, whatever it waits for; the
    %% call then fails with `unavailable`. None by default.
    stream_idle_timeout => pos_integer() | infinity,
    connection_idle_timeout => pos_integer() | infinity,
    %% How long data sent on a TCP connection may stay unacknowledged before
    %% the kernel drops it (TCP_USER_TIMEOUT, Linux only), so that a client
    %% that vanishes is let go; connection_idle_timeout by default.
    tcp_user_timeout => pos_integer() | infinity,
    graceful_shutdown_timeout => non_neg_integer(),
    compression => trevrpc_compression:settings(),
    %% What stream compression contexts and field compression state may hold
    %% on the whole server, in bytes (384 MiB by default); zero turns both off.
    stream_compression_memory => non_neg_integer(),
    %% Whether the server takes part in field compression (on by default):
    %% it decodes field-compressed requests and field-compresses responses
    %% where its routes allow stream compression and the client asked for it.
    %% Field compression shares the stream compression memory.
    field_compression => boolean(),
    %% Whether native QUIC calls of routes with `early_data => true` run
    %% as they arrive in 0-RTT early data, a round trip before the handshake
    %% completes (off by default). Off, the server's session tickets leave
    %% 0-RTT out, so clients send nothing early, and early data a client
    %% offers anyway, with a ticket from before, is rejected: the client
    %% sends the calls again once the handshake completes. On, the server
    %% holds every call of a route without `early_data => true` until the
    %% handshake completes, which a replay never does.
    %% A call that runs from early data can be replayed, from any source
    %% address: do not key its rate limits or authorization on the peer in
    %% `t:call_info/0`.
    early_data => boolean(),
    %% The congestion controller of QUIC connections, HTTP/3 and WebTransport
    %% included, which decides how fast the server sends: `cubic' (the
    %% default) or `bbr3', which is experimental. Each client picks its own
    %% for what it sends, and TCP connections use the kernel's.
    congestion_control => congestion_control(),
    webtransport => boolean(),
    webtransport_admission => trevrpc_admission:admission(),
    http_path => binary(),
    http_fallback => trevrpc_http_request:handler(),
    misdirected_request_check => boolean(),
    validator => trevrpc_validator:validator(),
    authorizer => authorizer(),
    interceptors => [interceptor()],
    telemetry => boolean()
}.

-record(state, {
    server :: trevrpc_nif:resource(),
    %% The key of the hooks in persistent_term.
    key :: term(),
    ports :: {inet:port_number(), inet:port_number() | undefined},
    dispatchers :: [pid()],
    telemetry :: [pid()],
    %% What the runtime asks this process for.
    resolver :: certificate_resolver() | undefined,
    admission :: trevrpc_admission:admission(),
    %% The processes that decide on browser sessions, by their monitors.
    admitting = #{} :: #{reference() => {pid(), trevrpc_nif:resource()}},
    grace :: non_neg_integer(),
    %% The processes that stop the server, and whether it stopped.
    stopping = [] :: [gen_server:from()],
    stopped = false :: boolean()
}).

-record(dispatcher, {
    key :: term(),
    grace :: non_neg_integer(),
    %% The handlers that were told to stop, by their monitors.
    stopping = #{} :: #{reference() => pid()},
    %% Whether the runtime's server ended, and whether the server's process did.
    closed = false :: boolean(),
    orphaned = false :: boolean()
}).

%% The options that go to the runtime as they are.
-define(PASSED, [
    port,
    tcp,
    tcp_port,
    max_frame_size,
    max_connections,
    validate_all_addresses,
    address_validation_rate,
    max_streams_per_connection,
    max_concurrent_requests,
    max_stream_messages,
    max_stream_body_size,
    initial_request_timeout,
    stream_idle_timeout,
    connection_idle_timeout,
    tcp_user_timeout,
    graceful_shutdown_timeout,
    stream_compression_memory,
    field_compression,
    early_data,
    congestion_control,
    webtransport,
    http_path,
    misdirected_request_check
]).
%% How many processes wait for calls. A burst of more is spawned by the
%% dispatchers.
-define(WAITING, 128).
-define(GRACE, 30000).

-doc "Starts a server linked to the caller, listening once it returns.".
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    gen_server:start_link(?MODULE, Opts, []).

-doc "Starts a server, listening once it returns.".
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

-doc """
The UDP port the server listens on. Like every call to the server,
it exits (`noproc`) once the server is down, and with the server's exit
reason when the server goes down while it waits, as during a stop.
""".
-spec port(pid()) -> {ok, inet:port_number()} | {error, term()}.
port(Server) ->
    gen_server:call(Server, port).

-doc """
The TCP port the server listens on for QMux over TLS, or `{error,
disabled}` with TCP off. It exits once the server is down, as port/1
does.
""".
-spec tcp_port(pid()) -> {ok, inet:port_number()} | {error, term()}.
tcp_port(Server) ->
    gen_server:call(Server, tcp_port).

-doc """
Shuts the server down gracefully: it stops taking connections and
calls, cancels the calls in flight, gives their handlers up to the
graceful shutdown timeout to exit, then closes every connection, and
exits `normal`. Returns once the server is down; exits (`noproc`) if it
already is, as gen_server:stop/1 does, so a server is stopped once.
""".
-spec stop(pid()) -> ok.
stop(Server) ->
    gen_server:call(Server, stop, infinity).

%%% gen_server

%% A failed start returns its error without taking a linked caller down. The
%% server traps exits to stop gracefully with its parent.
-spec init(options()) -> {ok, #state{}} | {error, term()}.
init(Opts) ->
    process_flag(trap_exit, true),
    %% Calls emit telemetry events, whose handlers live in its table.
    _ = application:ensure_all_started(telemetry),
    maybe
        {ok, Credentials} ?= trevrpc_certificate:credentials(Opts),
        {ok, Authorities} ?= trevrpc_certificate:client_authorities(Opts),
        {ok, Compression} ?=
            case trevrpc_compression:encode(maps:get(compression, Opts, #{})) of
                {ok, Encoded} -> {ok, Encoded};
                {error, Message} -> {error, {compression, Message}}
            end,
        ok ?= check_routes(maps:get(routes, Opts)),
        ok ?= check_browsers(Opts),
        ok ?= check_hooks(Opts),
        ok ?= check_values(Opts),
        ok ?= check_acme(Opts),
        {ok, Udp} ?= prefixes(trusted_udp_proxies, Opts),
        {ok, Tcp} ?= prefixes(trusted_tcp_proxies, Opts),
        {ok, Validators} ?= validators(Opts),
        Proxies = #{trusted_udp_proxies => Udp, trusted_tcp_proxies => Tcp},
        Checked = maps:merge(Proxies, Authorities),
        listen(Opts, Credentials, maps:merge(Compression, Checked), Validators)
    end.

%% A route's options are checked once, so that a mistake fails
%% the start rather than every call.
check_routes(Routes) ->
    Invalid = [
        {route, Method, Reason}
     || Method := Route <- Routes,
        Reason <- route_errors(Route)
    ],
    case Invalid of
        [] -> ok;
        [Error | _] -> {error, Error}
    end.

%% Each route's check is bound once, so that rules that cannot be enforced
%% fail the start rather than every call.
validators(Opts) ->
    Validator = maps:get(validator, Opts, undefined),
    case trevrpc_validator:check(Validator) of
        ok -> trevrpc_validator:bind(Validator, maps:get(routes, Opts));
        error -> {error, {invalid_option, validator}}
    end.

check_browsers(Opts) ->
    case Opts of
        #{webtransport := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, webtransport}};
        #{webtransport_admission := Admission} when not is_function(Admission, 1) ->
            {error, {invalid_option, webtransport_admission}};
        #{http_fallback := Fallback} when not is_function(Fallback, 1) ->
            {error, {invalid_option, http_fallback}};
        #{misdirected_request_check := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, misdirected_request_check}};
        #{http_path := <<"/", _/binary>>} ->
            ok;
        #{http_path := _} ->
            {error, {invalid_option, http_path}};
        #{} ->
            ok
    end.

check_hooks(Opts) ->
    case Opts of
        #{authorizer := Authorizer} when not is_function(Authorizer, 1) ->
            {error, {invalid_option, authorizer}};
        #{telemetry := Telemetry} when not is_boolean(Telemetry) ->
            {error, {invalid_option, telemetry}};
        #{interceptors := Interceptors} when not is_list(Interceptors) ->
            {error, {invalid_option, interceptors}};
        #{interceptors := Interceptors} ->
            case lists:all(fun(I) -> is_function(I, 1) end, Interceptors) of
                true -> ok;
                false -> {error, {invalid_option, interceptors}}
            end;
        #{} ->
            ok
    end.

%% The options whose types the runtime would reject without saying which, and the
%% ports, which it would cut down to 16 bits.
check_values(Opts) ->
    Booleans = [field_compression, early_data, validate_all_addresses, tcp],
    Ports = [port, tcp_port],
    Limits = [
        max_connections,
        max_streams_per_connection,
        max_concurrent_requests,
        max_stream_messages,
        max_stream_body_size,
        initial_request_timeout,
        stream_idle_timeout,
        connection_idle_timeout,
        tcp_user_timeout
    ],
    Valid = fun
        (_, undefined) ->
            true;
        (address_validation_rate, Rate) ->
            is_integer(Rate) andalso Rate > 0 andalso Rate =< 1000000000;
        (congestion_control, Control) ->
            is_congestion_control(Control);
        (Option, Value) ->
            case {lists:member(Option, Booleans), lists:member(Option, Ports)} of
                {true, _} -> is_boolean(Value);
                {_, true} -> is_integer(Value) andalso Value >= 0 andalso Value =< 65535;
                _ -> Value =:= infinity orelse (is_integer(Value) andalso Value > 0)
            end
    end,
    Invalid = [
        Option
     || Option <- [address_validation_rate, congestion_control | Booleans ++ Ports ++ Limits],
        not Valid(Option, maps:get(Option, Opts, undefined))
    ],
    case Invalid of
        [] -> ok;
        [Option | _] -> {error, {invalid_option, Option}}
    end.

%% Whether `Control` names a congestion controller; trevrpc_channel checks its
%% option with it too.
-doc false.
-spec is_congestion_control(term()) -> boolean().
is_congestion_control(Control) ->
    lists:member(Control, [cubic, bbr3]).

%% Networks as the runtime takes them, in CIDR notation.
prefixes(Option, Opts) ->
    try
        {ok, [prefix(Prefix) || Prefix <- maps:get(Option, Opts, [])]}
    catch
        error:_ -> {error, {invalid_option, Option}}
    end.

prefix({Ip, Bits}) when
    is_integer(Bits), Bits >= 0, Bits =< tuple_size(Ip) * 8 * (tuple_size(Ip) div 4)
->
    iolist_to_binary([inet:ntoa(Ip), $/, integer_to_binary(Bits)]);
prefix(Text) when not is_tuple(Text) ->
    [Address, Bits] = binary:split(unicode:characters_to_binary(Text), <<"/">>),
    {ok, Ip} = inet:parse_strict_address(binary_to_list(Address)),
    prefix({Ip, binary_to_integer(Bits)}).

check_acme(Opts) ->
    case Opts of
        #{acme_tls_alpn := Enabled} when not is_boolean(Enabled) ->
            {error, {invalid_option, acme_tls_alpn}};
        %% Only a resolver can present the challenge certificate, and only
        %% the TCP listener can be asked for it.
        #{acme_tls_alpn := true, certificate := _, tcp := false} ->
            {error, {invalid_option, acme_tls_alpn}};
        #{acme_tls_alpn := true, certificate := _} ->
            ok;
        #{acme_tls_alpn := true} ->
            {error, {invalid_option, acme_tls_alpn}};
        #{} ->
            ok
    end.

route_errors(Route) ->
    Directions =
        try trevrpc_compression:directions(maps:get(compression, Route, none)) of
            _ -> []
        catch
            error:_ -> [{invalid_compression, maps:get(compression, Route)}]
        end,
    Types = [
        {invalid_type, Key}
     || Key <- [request_type, response_type],
        not is_binary(maps:get(Key, Route, <<>>))
    ],
    Codec =
        case trevrpc_codec:check(maps:get(codec, Route, undefined)) of
            ok -> [];
            error -> [{invalid_codec, maps:get(codec, Route)}]
        end,
    Delivery =
        case trevrpc_method:check_delivery(maps:get(delivery, Route, #{})) of
            ok -> [];
            error -> [{invalid_delivery, maps:get(delivery, Route)}]
        end,
    Priority =
        case Route of
            #{priority := Spec} ->
                case trevrpc_priority:new(Spec) of
                    {ok, _} -> [];
                    error -> [{invalid_priority, Spec}]
                end;
            #{} ->
                []
        end,
    EarlyData =
        case Route of
            #{early_data := false} ->
                [];
            #{early_data := true, kind := Kind} when Kind =:= unary; Kind =:= server_streaming ->
                [];
            #{early_data := Value} ->
                [{invalid_early_data, Value}];
            #{} ->
                []
        end,
    Directions ++ Types ++ Codec ++ Delivery ++ Priority ++ EarlyData.

listen(Opts, Credentials, Encoded, Validators) ->
    Routes = maps:to_list(maps:get(routes, Opts)),
    Key = {?MODULE, make_ref()},
    Fallback = maps:get(http_fallback, Opts, undefined),
    Hooks = #{
        routes => list_to_tuple([
            trevrpc_call:route(Method, Route, maps:get(Method, Validators, undefined))
         || {Method, Route} <- Routes
        ]),
        authorizer => maps:get(authorizer, Opts, undefined),
        interceptors => maps:get(interceptors, Opts, []),
        idles => maps:get(stream_idle_timeout, Opts, infinity) =/= infinity,
        fallback => Fallback
    },
    Schedulers = lists:seq(1, erlang:system_info(schedulers_online)),
    Grace = maps:get(graceful_shutdown_timeout, Opts, ?GRACE),
    %% Handlers read the hooks from here rather than each getting a copy.
    ok = persistent_term:put(Key, Hooks),
    Dispatchers = [
        spawn_link(fun() ->
            %% They clean up after a server whose process was killed.
            process_flag(trap_exit, true),
            dispatch(#dispatcher{key = Key, grace = Grace})
        end)
     || _ <- Schedulers
    ],
    Telemetry =
        case maps:get(telemetry, Opts, false) of
            true -> [spawn_link(fun() -> trevrpc_telemetry:loop(#{}) end) || _ <- Schedulers];
            false -> []
        end,
    try
        trevrpc_nif:server_start(
            maps:merge(options(Opts), Encoded),
            presented(Credentials, Opts),
            [encode_route(Method, Route) || {Method, Route} <- Routes],
            {Dispatchers, Telemetry}
        )
    of
        {ok, Server, Port, TcpPort} ->
            lists:foreach(
                fun(_) -> spawn(fun() -> wait(Key, Server) end) end, lists:seq(1, ?WAITING)
            ),
            {ok, #state{
                server = Server,
                key = Key,
                ports = {Port, TcpPort},
                dispatchers = Dispatchers,
                telemetry = Telemetry,
                resolver =
                    case Credentials of
                        {resolver, Resolver} -> Resolver;
                        _ -> undefined
                    end,
                admission = maps:get(
                    webtransport_admission, Opts, fun trevrpc_admission:no_origin/1
                ),
                grace = Grace
            }};
        {error, Reason} ->
            abandon(Key, Dispatchers ++ Telemetry),
            {error, Reason}
    catch
        %% An option of a type that the runtime does not take.
        Class:Reason:Stacktrace ->
            abandon(Key, Dispatchers ++ Telemetry),
            erlang:raise(Class, Reason, Stacktrace)
    end.

%% Cleans up after a start that failed. The dispatchers trap exits, and wait for
%% the end of a server that never ran.
abandon(Key, Pids) ->
    lists:foreach(
        fun(Pid) ->
            unlink(Pid),
            exit(Pid, kill)
        end,
        Pids
    ),
    _ = persistent_term:erase(Key),
    ok.

options(Opts) ->
    Passed = maps:with(?PASSED, Opts),
    maps:merge(Passed, #{
        ip => list_to_binary(inet:ntoa(maps:get(ip, Opts, {0, 0, 0, 0}))),
        webtransport_admission => maps:get(webtransport, Opts, false),
        http_fallback => is_map_key(http_fallback, Opts),
        authorizer => is_map_key(authorizer, Opts),
        interceptors => maps:get(interceptors, Opts, []) =/= []
    }).

presented({resolver, _}, Opts) ->
    {resolver, maps:get(acme_tls_alpn, Opts, false)};
presented({development, Certificate}, _Opts) ->
    {development, Certificate};
presented(Certificate, _Opts) ->
    {Certificates, Key} = trevrpc_certificate:encode(Certificate),
    {fixed, Certificates, Key}.

encode_route(Method, #{kind := Kind} = Route) ->
    Modes = trevrpc_method:modes(
        maps:get(compression, Route, none),
        maps:get(delivery, Route, #{}),
        [early_data || maps:get(early_data, Route, false)]
    ),
    Priority =
        case Route of
            #{priority := Spec} ->
                {ok, Encoded} = trevrpc_nif:encode_priority(Spec),
                Encoded;
            #{} ->
                undefined
        end,
    {Method, trevrpc_method:kind(Kind), trevrpc_method:types(Route), Modes, Priority}.

%%% Calls

%% Waits for a call, or a request of the HTTP fallback, spawns the process that
%% waits in its place, and handles it. The runtime says `closed` once the server
%% ended.
wait(Key, Server) ->
    case trevrpc_nif:server_wait(Server) of
        closed ->
            ok;
        ok ->
            receive
                closed ->
                    ok;
                Message ->
                    _ = spawn(fun() -> wait(Key, Server) end),
                    handle(Key, Message)
            end
    end.

handle(Key, {request, Resource, Id, Request}) ->
    #{fallback := Fallback} = persistent_term:get(Key),
    trevrpc_http_request:run(Fallback, Resource, Id, Request);
handle(Key, Message) ->
    trevrpc_call:run(persistent_term:get(Key), Message).

%% Spawns the processes of calls that found none waiting, runs finish
%% functions, and stops the handlers of calls that ended before them: at once,
%% or, when the server stops, once those that trap exits had the grace period to
%% return. It ends once the server's process and the runtime's server both have,
%% whichever is first: a process that was killed stops its server, but does
%% nothing else.
dispatch(#dispatcher{key = Key, grace = Grace, stopping = Stopping} = State) ->
    receive
        {cancel, Handler} ->
            exit(Handler, kill),
            dispatch(State);
        {shutdown, Handler} ->
            _ = map_size(Stopping) =:= 0 andalso erlang:send_after(Grace, self(), overdue),
            Monitor = monitor(process, Handler),
            exit(Handler, shutdown),
            dispatch(State#dispatcher{stopping = Stopping#{Monitor => Handler}});
        overdue when map_size(Stopping) > 0 ->
            trevrpc_log:log(error, server, shutdown_incomplete, #{
                calls => map_size(Stopping), graceful_shutdown_timeout => Grace
            }),
            _ = [exit(Handler, kill) || Handler <- maps:values(Stopping)],
            dispatch(State);
        overdue ->
            dispatch(State);
        {'DOWN', Monitor, process, _Handler, _Reason} ->
            dispatch(State#dispatcher{stopping = maps:remove(Monitor, Stopping)});
        {finish, Finishes, Method, Kind, Ended} ->
            _ = trevrpc_call:run_finishes(Finishes, Method, Kind, Ended),
            dispatch(State);
        %% The server stopped, so no other handler is to be stopped.
        {drain, From} ->
            drain(Grace, Stopping),
            From ! {drained, self()},
            dispatch(State#dispatcher{stopping = #{}});
        {'EXIT', _Server, _Reason} when State#dispatcher.closed ->
            ended(State);
        {'EXIT', _Server, _Reason} ->
            dispatch(State#dispatcher{orphaned = true});
        closed when State#dispatcher.orphaned ->
            ended(State);
        closed ->
            dispatch(State#dispatcher{closed = true});
        Message ->
            _ = spawn(fun() -> handle(Key, Message) end),
            dispatch(State)
    end.

ended(#dispatcher{key = Key, grace = Grace, stopping = Stopping}) ->
    drain(Grace, Stopping),
    _ = persistent_term:erase(Key),
    ok.

drain(_Grace, Stopping) when map_size(Stopping) =:= 0 ->
    ok;
drain(Grace, Stopping) ->
    receive
        {'DOWN', Monitor, process, _Handler, _Reason} ->
            drain(Grace, maps:remove(Monitor, Stopping));
        overdue ->
            trevrpc_log:log(error, server, shutdown_incomplete, #{
                calls => map_size(Stopping), graceful_shutdown_timeout => Grace
            }),
            _ = [exit(Handler, kill) || Handler <- maps:values(Stopping)],
            drain(Grace, Stopping)
    end.

-spec handle_call(term(), gen_server:from(), #state{}) ->
    {reply, term(), #state{}} | {noreply, #state{}}.
handle_call(port, _From, #state{ports = {Port, _}} = State) ->
    {reply, {ok, Port}, State};
handle_call(tcp_port, _From, #state{ports = {_, undefined}} = State) ->
    {reply, {error, disabled}, State};
handle_call(tcp_port, _From, #state{ports = {_, Port}} = State) ->
    {reply, {ok, Port}, State};
handle_call(stop, From, #state{server = Server, stopping = Stopping} = State) ->
    ok = trevrpc_nif:server_stop(Server),
    {noreply, State#state{stopping = [From | Stopping]}}.

-spec handle_cast(term(), #state{}) -> {noreply, #state{}}.
handle_cast(_Message, State) ->
    {noreply, State}.

%% What the runtime asks runs in processes of its own, so that one that is slow
%% holds back no other.
-spec handle_info(term(), #state{}) -> {noreply, #state{}} | {stop, term(), #state{}}.
handle_info({trevrpc_nif, certificate, Resolution, Hello}, #state{resolver = Resolver} = State) ->
    _ = spawn(fun() -> resolve(Resolver, Resolution, Hello) end),
    {noreply, State};
handle_info({trevrpc_nif, admit, Admission, Request}, #state{admission = Admit} = State) ->
    {Pid, Monitor} = spawn_monitor(fun() -> admit(Admit, Admission, Request) end),
    case trevrpc_nif:admission_start(Admission, Pid) of
        ok -> ok;
        cancelled -> exit(Pid, kill)
    end,
    Admitting = State#state.admitting,
    {noreply, State#state{admitting = Admitting#{Monitor => {Pid, Admission}}}};
handle_info({trevrpc_nif, given_up, Pid}, State) ->
    true = exit(Pid, kill),
    {noreply, State};
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, #state{admitting = Admitting} = State) ->
    case maps:take(Monitor, Admitting) of
        {{_, Admission}, Others} ->
            %% Refuses the session if the process ended without an answer.
            ok = trevrpc_nif:admission_reply(Admission, false),
            {noreply, State#state{admitting = Others}};
        error ->
            {noreply, State}
    end;
handle_info({trevrpc_nif, stopped, ok}, State) ->
    %% The replies go out once terminate/2 cleaned up.
    {stop, normal, State#state{stopped = true}};
handle_info({trevrpc_nif, stopped, Reason}, State) ->
    trevrpc_log:log(error, server, listener_exited, #{reason => Reason}),
    {stop, {listener, Reason}, State#state{stopped = true}};
handle_info({'EXIT', _From, normal}, State) ->
    {noreply, State};
handle_info({'EXIT', _From, Reason}, State) ->
    %% A server started with start/1 is its own parent, so gen_server leaves
    %% every exit signal to it: one that would end a process not trapping
    %% exits ends the server, gracefully, as its parent's would.
    {stop, Reason, State};
handle_info(_Message, State) ->
    {noreply, State}.

resolve(Resolver, Resolution, {ServerName, Transport, Acme}) ->
    Hello = #{server_name => ServerName, transport => Transport, acme_challenge => Acme},
    Presented =
        case trevrpc_certificate:resolve(Resolver, Hello) of
            {ok, Certificate} -> trevrpc_certificate:encode(Certificate);
            {error, _Reason} -> undefined
        end,
    case trevrpc_nif:certificate_reply(Resolution, Presented) of
        ok -> ok;
        {error, Reason} -> trevrpc_log:log(error, server, invalid_certificate, #{result => Reason})
    end.

admit(Admit, Admission, {{Method, Protocol}, Path, Authority, Origin, Secure, Headers, Peer}) ->
    Request0 = #{
        method => Method,
        protocol => Protocol,
        path => Path,
        authority =>
            case Authority of
                undefined -> <<>>;
                _ -> Authority
            end,
        secure => Secure,
        headers => Headers,
        peer => Peer
    },
    Request =
        case Origin of
            undefined -> Request0;
            _ -> Request0#{origin => Origin}
        end,
    Admitted =
        case trevrpc_admission:admit(Admit, Request) of
            {error, Report} ->
                trevrpc_log:log(error, server, admission_panic, Report),
                false;
            Answer ->
                Answer
        end,
    trevrpc_nif:admission_reply(Admission, Admitted).

%% Stops the runtime's server, and waits for it and for the handlers it cut
%% off.
-spec terminate(term(), #state{}) -> ok.
terminate(_Reason, #state{server = Server, grace = Grace, stopped = Stopped} = State) ->
    #state{dispatchers = Dispatchers, telemetry = Telemetry, key = Key} = State,
    ok = trevrpc_nif:server_stop(Server),
    %% The runtime waits as long itself, and a little for its connections.
    ok = await_stopped(Stopped, erlang:monotonic_time(millisecond) + Grace + 5000),
    _ = [Pid ! {drain, self()} || Pid <- Dispatchers],
    ok = await_drained(Dispatchers, erlang:monotonic_time(millisecond) + Grace + 1000),
    _ = [exit(Pid, shutdown) || Pid <- Dispatchers ++ Telemetry],
    _ = [exit(Pid, kill) || {Pid, _} <- maps:values(State#state.admitting)],
    _ = persistent_term:erase(Key),
    _ = [gen_server:reply(From, ok) || From <- State#state.stopping],
    ok.

await_stopped(true, _Deadline) ->
    ok;
await_stopped(false, Deadline) ->
    receive
        {trevrpc_nif, stopped, _} -> ok
    after max(0, Deadline - erlang:monotonic_time(millisecond)) ->
        trevrpc_log:log(error, server, shutdown_incomplete, #{waiting_for => runtime})
    end.

await_drained([], _Deadline) ->
    ok;
await_drained([Pid | Rest] = Dispatchers, Deadline) ->
    receive
        {drained, Pid} -> await_drained(Rest, Deadline);
        %% One that crashed.
        {'EXIT', Pid, _Reason} -> await_drained(Rest, Deadline)
    after max(0, Deadline - erlang:monotonic_time(millisecond)) ->
        trevrpc_log:log(error, server, shutdown_incomplete, #{
            waiting_for => handlers, dispatchers => length(Dispatchers)
        })
    end.
