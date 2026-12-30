-module(trevrpc_http_request).
-moduledoc """
A request of the HTTP fallback: an HTTP request on the server's
sockets that TrevRPC does not claim, such as one for the static content
of a web application served from the same port.

With `http_fallback => Handler`, the server serves HTTP/3 on its UDP
socket, and HTTP/2 and HTTP/1.1 on its TCP listener, even with
`webtransport` off. TrevRPC claims the HTTP path while it is on; every
other request goes to `Handler`, a fun of one argument run in
a process of its own, which answers with the functions here:

```erlang
Fallback = fun(Req) ->
    case trevrpc_http_request:path(Req) of
        <<"/">> ->
            trevrpc_http_request:reply(
                Req, 200, [{<<"content-type">>, <<"text/html">>}], Html
            );
        _ ->
            trevrpc_http_request:reply(Req, 404, [], <<>>)
    end
end,
trevrpc_server:start_link(#{..., http_fallback => Fallback}).
```

A request takes a stream slot of its connection like a call, so a
connection at `max_streams_per_connection` answers it with `503` without
running the handler, as does a server that is shutting down. It does not
count toward `max_concurrent_requests`, and the admissions do not apply
to it.

The handler answers with `reply/4`, or with `stream_reply/3`
and then `stream_body/3`. A handler that returns without answering
gets `204`; one that fails before it answered, `500`; and one that fails
while it streams a response body, or returns before it ended the body,
has the body ended for it, or the stream reset when it failed. A client
that resets the stream kills the handler's process. HTTP/1.1 and HTTP/2
responses advertise HTTP/3 through `Alt-Svc` unless the handler set the
header itself.

The request is only for the process that runs the handler: the
functions fail with `badarg` in any other.
""".

-export([
    method/1,
    path/1,
    qs/1,
    headers/1,
    header/2,
    header/3,
    authority/1,
    protocol/1,
    peer/1,
    client_certificates/1,
    read_body/1,
    read_body/2,
    reply/4,
    stream_reply/3,
    stream_body/3
]).

%% Called by trevrpc_server.
-export([run/4]).

-export_type([req/0, handler/0, headers/0, read_opts/0]).

-opaque req() :: #{
    method := binary(),
    path := binary(),
    qs := binary(),
    headers := headers(),
    authority := binary(),
    protocol := binary(),
    peer := {inet:ip_address(), inet:port_number()} | undefined,
    client_certificates := [public_key:der_encoded()],
    %% What the functions use, and the process they may be used in.
    resource := trevrpc_nif:resource(),
    id := pos_integer(),
    owner := pid()
}.

%% Header names are in lower case.
-type headers() :: [{binary(), binary()}].

-type handler() :: fun((req()) -> term()).

%% `length`: the bytes read_body/2 collects before it returns, at least
%% one chunk; `timeout`: the milliseconds it waits for them.
-type read_opts() :: #{length => pos_integer(), timeout => timeout()}.

%% The response so far, in the process dictionary of the request's process.
-define(RESPONSE, {?MODULE, response}).
%% How the request body ended, `eof` or an error, and whether a part of it is on
%% its way to this process.
-define(FIN, {?MODULE, fin}).
-define(READING, {?MODULE, reading}).
-define(READ_LENGTH, 8000000).
-define(READ_TIMEOUT, 15000).
%% Headers that only HTTP/1.1 uses, which HTTP/2 and HTTP/3 forbid (RFC
%% 9113 Section 8.2.2, RFC 9114 Section 4.2).
-define(CONNECTION_HEADERS, [
    <<"connection">>,
    <<"keep-alive">>,
    <<"proxy-connection">>,
    <<"te">>,
    <<"transfer-encoding">>,
    <<"upgrade">>
]).

%%% Requests

-spec method(req()) -> binary().
method(Req) -> get(method, Req).

-doc "The path of the request target, without its query.".
-spec path(req()) -> binary().
path(Req) -> get(path, Req).

-doc """
The query of the request target, without its `?`: empty when
there is none.
""".
-spec qs(req()) -> binary().
qs(Req) -> get(qs, Req).

-doc """
The request's header fields, pseudo-headers left out, with names
in lower case.
""".
-spec headers(req()) -> headers().
headers(Req) -> get(headers, Req).

-doc "The first value of header `Name` (in lower case), or `undefined`.".
-spec header(binary(), req()) -> binary() | undefined.
header(Name, Req) -> header(Name, Req, undefined).

-spec header(binary(), req(), Default) -> binary() | Default.
header(Name, Req, Default) ->
    case lists:keyfind(Name, 1, get(headers, Req)) of
        {_, Value} -> Value;
        false -> Default
    end.

-doc "The request's `:authority`, or its `Host` header.".
-spec authority(req()) -> binary().
authority(Req) -> get(authority, Req).

-doc """
`<<"HTTP/3.0">>`, `<<"HTTP/2.0">>` or `<<"HTTP/1.1">>`.
""".
-spec protocol(req()) -> binary().
protocol(Req) -> get(protocol, Req).

-doc "The client's address, when known.".
-spec peer(req()) -> {inet:ip_address(), inet:port_number()} | undefined.
peer(Req) -> get(peer, Req).

-doc """
The certificate chain that the client presented and the server verified, empty
for a client without one; see `trevrpc_call:client_certificates/1`.
""".
-spec client_certificates(req()) -> [public_key:der_encoded()].
client_certificates(Req) -> get(client_certificates, Req).

get(Key, #{owner := Owner} = Req) when Owner =:= self() -> maps:get(Key, Req);
get(_Key, Req) -> error(badarg, [Req]).

%%% Request bodies

-doc "Reads the request body, with the default options.".
-spec read_body(req()) -> {ok, binary(), req()} | {more, binary(), req()} | {error, term()}.
read_body(Req) ->
    read_body(Req, #{}).

-doc """
Reads the request body: `{ok, Data, Req}` with the rest of it,
`{more, Data, Req}` with at least `length` bytes (8 MB by default) of
it, or with what arrived within `timeout` (15 s by default), and `{error,
timeout}` if nothing did. Once the client is gone or has the whole response,
it returns what had arrived, and then another error. The
client may send a window past what the handler read, so a handler that reads
slowly holds it back.
""".
-spec read_body(req(), read_opts()) ->
    {ok, binary(), req()} | {more, binary(), req()} | {error, term()}.
read_body(Req, Opts) ->
    Resource = get(resource, Req),
    case get(?FIN) of
        eof ->
            {ok, <<>>, Req};
        {error, Reason} ->
            {error, Reason};
        undefined ->
            Length = maps:get(length, Opts, ?READ_LENGTH),
            Deadline = deadline(maps:get(timeout, Opts, ?READ_TIMEOUT)),
            collect(Req, Resource, Length, Deadline, [], 0)
    end.

deadline(infinity) -> infinity;
deadline(Timeout) -> erlang:monotonic_time(millisecond) + Timeout.

collect(Req, Resource, Length, Deadline, Acc, Size) ->
    case get(?READING) =:= true orelse trevrpc_nif:http_read(Resource) of
        %% The client is gone, or has the whole response.
        closed ->
            failed(Req, closed, Acc, Size);
        _ ->
            put(?READING, true),
            await_part(Req, Resource, Length, Deadline, Acc, Size)
    end.

await_part(#{id := Id} = Req, Resource, Length, Deadline, Acc, Size) ->
    Timeout =
        case Deadline of
            infinity -> infinity;
            _ -> max(0, Deadline - erlang:monotonic_time(millisecond))
        end,
    receive
        {trevrpc, Id, body, eof} ->
            put(?FIN, eof),
            {ok, iolist_to_binary(Acc), Req};
        {trevrpc, Id, body, {error, Reason}} ->
            failed(Req, Reason, Acc, Size);
        {trevrpc, Id, body, Data} ->
            put(?READING, false),
            Total = Size + byte_size(Data),
            case Total >= Length of
                true -> {more, iolist_to_binary([Acc, Data]), Req};
                false -> collect(Req, Resource, Length, Deadline, [Acc, Data], Total)
            end
    after Timeout ->
        case Size of
            0 -> {error, timeout};
            _ -> {more, iolist_to_binary(Acc), Req}
        end
    end.

%% No more of the body comes. What came goes to the handler first, and the next
%% read fails.
failed(Req, Reason, Acc, Size) ->
    put(?FIN, {error, Reason}),
    case Size of
        0 -> {error, Reason};
        _ -> {more, iolist_to_binary(Acc), Req}
    end.

%%% Responses

-doc """
Answers with the whole response. The response to a `HEAD` request
leaves `Body` out, and keeps the headers that describe it, such as
`content-length`.
""".
-spec reply(req(), 100..599, headers(), iodata()) -> ok | {error, term()}.
reply(Req, Status, Headers, Body) ->
    Resource = get(resource, Req),
    case get(?RESPONSE) of
        none ->
            case respond(Resource, Status, response_headers(Headers, Body, Req)) of
                ok ->
                    put(?RESPONSE, done),
                    Sent =
                        case get(method, Req) of
                            <<"HEAD">> -> <<>>;
                            _ -> Body
                        end,
                    sent(trevrpc_nif:http_send(Resource, Sent, true));
                Error ->
                    Error
            end;
        _ ->
            error(response_already_sent, [Req, Status, Headers, Body])
    end.

respond(Resource, Status, Headers) ->
    case trevrpc_nif:http_respond(Resource, Status, Headers) of
        ok -> ok;
        closed -> {error, closed}
    end.

%% The runtime took a part of a body. One that finds no room for the next part
%% waits for it at the next part.
sent(closed) -> {error, closed};
sent(_Taken) -> ok.

-doc """
Answers with the response head, whose body follows with
`stream_body/3`. Over HTTP/1.1, a response without
`content-length` is sent chunked.
""".
-spec stream_reply(req(), 100..599, headers()) -> ok | {error, term()}.
stream_reply(Req, Status, Headers) ->
    Resource = get(resource, Req),
    case get(?RESPONSE) of
        none ->
            case respond(Resource, Status, response_headers(Headers, undefined, Req)) of
                ok ->
                    put(?RESPONSE, streaming),
                    ok;
                Error ->
                    Error
            end;
        _ ->
            error(response_already_sent, [Req, Status, Headers])
    end.

-doc """
Sends part of the response body, the last part with `fin`. It
waits for a client that reads slowly, and returns an error once the
client is gone.
""".
-spec stream_body(req(), iodata(), fin | nofin) -> ok | {error, term()}.
stream_body(#{id := Id} = Req, Data, IsFin) ->
    Resource = get(resource, Req),
    case get(?RESPONSE) of
        streaming ->
            _ = IsFin =:= fin andalso put(?RESPONSE, done),
            Sent =
                case get(method, Req) of
                    <<"HEAD">> -> <<>>;
                    _ -> Data
                end,
            case trevrpc_nif:http_send(Resource, Sent, IsFin =:= fin) of
                ok ->
                    ok;
                %% The process is stopped should the client go meanwhile.
                wait ->
                    receive
                        {trevrpc, Id, room} -> ok
                    end;
                closed ->
                    {error, closed}
            end;
        _ ->
            error(badarg, [Req, Data, IsFin])
    end.

%% HTTP/2 and HTTP/3 drop the headers they forbid. A whole response says how
%% long it is, unless its handler did, as HTTP/1.1 would chunk it otherwise.
response_headers(Headers, Body, #{protocol := Protocol}) ->
    Lower = [{string:lowercase(iolist_to_binary(Name)), Value} || {Name, Value} <- Headers],
    Allowed =
        case Protocol of
            <<"HTTP/1.1">> ->
                Lower;
            _ ->
                [Header || {Name, _} = Header <- Lower, not lists:member(Name, ?CONNECTION_HEADERS)]
        end,
    Known =
        Body =:= undefined orelse
            lists:keymember(<<"content-length">>, 1, Allowed) orelse
            lists:keymember(<<"transfer-encoding">>, 1, Allowed),
    case Known of
        true -> Allowed;
        false -> Allowed ++ [{<<"content-length">>, integer_to_binary(iolist_size(Body))}]
    end.

%%% The request's process

%% Runs `Handler` on a request in the calling process, and ends its response.
-doc false.
-spec run(handler(), trevrpc_nif:resource(), pos_integer(), tuple()) -> ok.
run(Handler, Resource, Id, Request) ->
    {Method, Path, Qs, Headers, Authority, Protocol, {Peer, Certificates}} = Request,
    case trevrpc_nif:http_start(Resource) of
        cancelled ->
            ok;
        ok ->
            Req = #{
                method => Method,
                path => Path,
                qs => Qs,
                headers => Headers,
                authority => Authority,
                protocol => Protocol,
                peer => Peer,
                client_certificates => Certificates,
                resource => Resource,
                id => Id,
                owner => self()
            },
            put(?RESPONSE, none),
            Outcome =
                try Handler(Req) of
                    _ -> ok
                catch
                    Class:Reason:Stacktrace -> {failed, Class, Reason, Stacktrace}
                end,
            finish(Outcome, Req)
    end.

finish(Outcome, Req) ->
    _ =
        case Outcome of
            ok -> ok;
            {failed, Class, Reason, Stacktrace} -> log_failure(Req, Class, Reason, Stacktrace)
        end,
    case {get(?RESPONSE), Outcome} of
        {done, _} ->
            ok;
        {none, ok} ->
            _ = reply(Req, 204, [], <<>>),
            ok;
        {none, _} ->
            _ = reply(Req, 500, [], <<>>),
            ok;
        {streaming, ok} ->
            _ = stream_body(Req, <<>>, fin),
            ok;
        {streaming, _} ->
            %% The runtime resets a response that its process leaves open.
            ok
    end.

log_failure(Req, Class, Reason, Stacktrace) ->
    trevrpc_log:log(error, server, fallback_panic, (trevrpc_log:exception(
        Class, Reason, Stacktrace
    ))#{
        http_method => get(method, Req), path => get(path, Req)
    }).
