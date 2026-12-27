-module(trevrpc_dev_certificate).
-moduledoc """
A self-signed ECDSA P-256 certificate for local development that
rotates itself, as the Go runtime has too, so that a server works
without any certificate setup and browsers can trust it through the
WebTransport `serverCertificateHashes` option, which accepts only
certificates valid for at most 14 days. Production servers use a
certificate from a certificate authority instead.

Each certificate is valid for 13 days and presented for 6, and the next
one is generated a period ahead. `hashes/1` and the JSON a server
publishes list both, so a page that fetched them before a rotation still
trusts the certificate presented after it; `pem/1` has both too,
for native clients to trust as roots.

A development certificate is a process that holds its certificates, so
it starts before the servers that present it:

```erlang
{ok, Certificate} = trevrpc_dev_certificate:start_link(),
{ok, Server} = trevrpc_server:start_link(#{
    port => 4433, development_certificate => Certificate, webtransport => true,
    routes => Routes
}),
ok = file:write_file("trevrpc-cert.pem", trevrpc_dev_certificate:pem(Certificate)).
```

A server with `development_certificate` presents the certificate over
QUIC and TCP, so it takes no `cert`, `certfile`, `key` or `keyfile`, and
it answers `GET` and `HEAD` requests for its HTTP path followed by
`/certificate-hashes` with the hashes as JSON, such as
`[{"algorithm":"sha-256","value":"<hex>"}]`, over every HTTP version it
speaks, for the JavaScript client's `fetchServerCertificateHashes`
option: a web app mounts and proxies nothing. `handler/1` answers
the same, for publishing the hashes elsewhere, such as from the HTTP
fallback of the server that serves the web app.
""".

-behaviour(gen_server).

-export([start_link/0, start_link/1, start/0, start/1, stop/1]).
-export([hashes/1, pem/1, handler/1]).
-export([init/1, handle_call/3, handle_cast/2]).

%% Called by trevrpc_certificate.
-export([resource/1]).

-export_type([certificate/0, options/0]).

%% The process, or the name it was registered under.
-type certificate() :: pid() | atom().

%% `hosts`: the DNS names and IP addresses the certificates cover, `localhost`,
%% `127.0.0.1` and `::1` by default. `name`: the name to register the process
%% under.
-type options() :: #{hosts => [unicode:chardata(), ...], name => atom()}.

-doc """
Starts a development certificate for `localhost`, `127.0.0.1` and
`::1`, linked to the calling process.
""".
-spec start_link() -> {ok, pid()} | ignore | {error, term()}.
start_link() ->
    start_link(#{}).

-doc """
Starts a development certificate, linked to the calling process. An
error says which option is invalid.
""".
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    start(start_link, Opts).

-doc """
Starts a development certificate for `localhost`, `127.0.0.1` and
`::1`, not linked to the calling process.
""".
-spec start() -> {ok, pid()} | ignore | {error, term()}.
start() ->
    start(#{}).

-doc """
Starts a development certificate, not linked to the calling
process.
""".
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    start(start, Opts).

start(Start, Opts) when is_map(Opts) ->
    maybe
        [] ?= maps:keys(maps:without([hosts, name], Opts)),
        {ok, Hosts} ?= hosts(maps:get(hosts, Opts, [])),
        case Opts of
            #{name := Name} when is_atom(Name) ->
                gen_server:Start({local, Name}, ?MODULE, Hosts, []);
            #{name := _} ->
                {error, {invalid_option, name}};
            #{} ->
                gen_server:Start(?MODULE, Hosts, [])
        end
    else
        [Key | _] -> {error, {invalid_option, Key}};
        {error, _} = Error -> Error
    end;
start(_Start, _Opts) ->
    {error, {invalid_option, options}}.

%% DNS names and IP addresses; the runtime's defaults for none.
hosts(Hosts) when is_list(Hosts) ->
    try
        {ok, [<<_, _/binary>> = unicode:characters_to_binary(Host) || Host <- Hosts]}
    catch
        error:_ -> {error, {invalid_option, hosts}}
    end;
hosts(_Hosts) ->
    {error, {invalid_option, hosts}}.

-spec stop(certificate()) -> ok.
stop(Certificate) ->
    gen_server:stop(Certificate).

%% The certificate as the runtime holds it, which a server presents.
-doc false.
-spec resource(certificate()) -> trevrpc_nif:resource().
resource(Certificate) ->
    gen_server:call(Certificate, resource).

-doc """
The SHA-256 hashes of the current and the next certificate, for
`serverCertificateHashes`.
""".
-spec hashes(certificate()) -> [<<_:256>>, ...].
hashes(Certificate) ->
    gen_server:call(Certificate, hashes).

-doc """
The current and the next certificate PEM-encoded, for native clients
to trust as roots. A client that loads them keeps trusting the server
across one rotation.
""".
-spec pem(certificate()) -> binary().
pem(Certificate) ->
    gen_server:call(Certificate, pem).

-doc """
An HTTP fallback handler (see `m:trevrpc_http_request`) that
answers `GET` and `HEAD` requests with the hashes as JSON, as a server
with `development_certificate` answers them at its HTTP path followed by
`/certificate-hashes`. Its responses allow any origin to read them. Use
it only to publish the hashes elsewhere, such as on the server that
serves the web app, and point the client's `serverCertificateHashesUrl`
option at it.
""".
-spec handler(certificate()) -> trevrpc_http_request:handler().
handler(Certificate) ->
    fun(Req) ->
        {Status, Headers, Body} = hashes_response(Certificate, trevrpc_http_request:method(Req)),
        trevrpc_http_request:reply(Req, Status, Headers, Body)
    end.

%% The answer to a request with `Method` for the hashes, which any origin may
%% read, as a development web server such as Vite serves the page from another
%% origin than the TrevRPC server. The hashes are no secret: any client that
%% connects sees the certificate.
hashes_response(Certificate, Method) when Method =:= <<"GET">>; Method =:= <<"HEAD">> ->
    try hashes(Certificate) of
        Hashes ->
            Headers = cors([
                {<<"content-type">>, <<"application/json">>},
                {<<"cache-control">>, <<"no-store">>}
            ]),
            Body =
                case Method of
                    <<"HEAD">> -> <<>>;
                    <<"GET">> -> hashes_json(Hashes)
                end,
            {200, Headers, Body}
    catch
        exit:_ ->
            Headers = cors([{<<"content-type">>, <<"text/plain; charset=utf-8">>}]),
            {500, Headers, <<"development certificate unavailable\n">>}
    end;
hashes_response(_Certificate, _Method) ->
    Headers = cors([
        {<<"content-type">>, <<"text/plain; charset=utf-8">>}, {<<"allow">>, <<"GET, HEAD">>}
    ]),
    {405, Headers, <<"method not allowed\n">>}.

cors(Headers) ->
    [{<<"access-control-allow-origin">>, <<"*">>} | Headers].

%% Each hash as a WebTransport serverCertificateHashes entry with a hex
%% value.
hashes_json(Hashes) ->
    Entries = [
        <<"{\"algorithm\":\"sha-256\",\"value\":\"", (binary:encode_hex(Hash, lowercase))/binary,
            "\"}">>
     || Hash <- Hashes
    ],
    iolist_to_binary([$[, lists:join($,, Entries), $]]).

%%% gen_server

-spec init([binary()]) -> {ok, trevrpc_nif:resource()} | {error, term()}.
init(Hosts) ->
    trevrpc_nif:development_new(Hosts).

-spec handle_call(resource | hashes | pem, gen_server:from(), trevrpc_nif:resource()) ->
    {reply, term(), trevrpc_nif:resource()}.
handle_call(resource, _From, Resource) ->
    {reply, Resource, Resource};
handle_call(Request, _From, Resource) ->
    {ok, Hashes, Pem} = trevrpc_nif:development_info(Resource),
    Reply =
        case Request of
            hashes -> Hashes;
            pem -> Pem
        end,
    {reply, Reply, Resource}.

-spec handle_cast(term(), trevrpc_nif:resource()) -> {noreply, trevrpc_nif:resource()}.
handle_cast(_Request, Resource) ->
    {noreply, Resource}.
