-module(trevrpc_call).
-moduledoc """
A server call, as its handler sees it.

A handler runs in a process of its own, and only that process can read
and write the call. The server ends the process when the call's deadline
passes, when the client cancels it, when the server shuts down (giving
handlers that trap exits its graceful shutdown timeout first), and, with
a `stream_idle_timeout`, when a streaming handler sends no response
message for that long.

```erlang
%% A bidirectional handler echoing every request.
fun(Call) -> echo(Call) end.

echo(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, Request} ->
            ok = trevrpc_call:send(Call, Request),
            echo(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.
```
""".

-export([
    method/1,
    metadata/1,
    deadline/1,
    context/1,
    peer/1,
    client_certificates/1,
    transport/1,
    early_data/1,
    connection_stats/1,
    request_priority/1,
    set_priority/2,
    supersede/1,
    supersede/2,
    recv/1,
    send/2,
    send/3,
    send_headers/2,
    set_trailers/2,
    trailers/1,
    compressed_received/1,
    datagrams_received/1,
    message_streams_received/1
]).

%% Used by trevrpc_server.
-export([route/3, run/2, run_finishes/4]).

-export_type([call/0, route/0, hooks/0]).

%% What a server knows of a method.
-record(route, {
    method :: binary(),
    kind :: trevrpc_method:kind(),
    handler :: trevrpc_server:handler(),
    codec :: trevrpc_codec:codec() | undefined,
    validate :: trevrpc_validator:validate() | undefined
}).

%% What a handler holds: the call's immutable facts.
-record(call, {
    resource :: trevrpc_nif:resource(),
    id :: pos_integer(),
    route :: #route{},
    metadata :: trevrpc_metadata:metadata(),
    deadline :: deadline(),
    %% What the server's authorizer and interceptors passed on.
    context = #{} :: map(),
    %% Whether the requests have an idle timeout, which has to know when the
    %% handler waits for one.
    idles :: boolean(),
    owner :: pid()
}).

-opaque route() :: #route{}.
%% Opaque to handlers.
-opaque call() :: #call{}.

-type deadline() :: integer() | infinity.

%% What runs around the handlers of a server, and its routes.
-type hooks() :: #{
    routes := tuple(),
    authorizer := trevrpc_server:authorizer() | undefined,
    interceptors := [trevrpc_server:interceptor()],
    %% Whether the server has a stream idle timeout.
    idles := boolean()
}.

%% The process dictionary's keys, as a process handles one call: the requests
%% that arrived and what follows them, how many arrived in all if they have an
%% idle timeout, and the trailers.
-define(REQUESTS, {?MODULE, requests}).
-define(ARRIVED, {?MODULE, arrived}).
-define(TRAILERS, {?MODULE, trailers}).

-doc "The method path, `/package.Service/Method`.".
-spec method(call()) -> binary().
method(#call{route = #route{method = Method}}) -> Method.

-doc "The request metadata, with the connection metadata merged in.".
-spec metadata(call()) -> trevrpc_metadata:metadata().
metadata(#call{metadata = Metadata}) -> Metadata.

-doc """
The call's deadline in `erlang:monotonic_time(millisecond)` units,
or `infinity`.
""".
-spec deadline(call()) -> deadline().
deadline(#call{deadline = Deadline}) -> Deadline.

-doc """
What the server's authorizer and interceptors passed on to the
handler, such as the user an authorizer found for the request's
credentials: the maps they returned, merged in the order they ran, so
a later one wins for a key both have. Empty without them; see
`t:trevrpc_server:authorizer/0`.
""".
-spec context(call()) -> map().
context(#call{context = Context}) -> Context.

-doc """
The client's address: the source address of its QUIC or TCP
connection, or `undefined` when the transport does not know it.
""".
-spec peer(call()) -> {inet:ip_address(), inet:port_number()} | undefined.
peer(#call{resource = Resource}) -> element(2, trevrpc_nif:call_info(Resource)).

-doc """
The certificate chain that the client presented and the server verified,
with the client's own certificate first, each in DER. Empty for a client
without a certificate, which a server with `client_certificate_required =>
false` lets in, and on a server that asks for none. It is the same over every
transport, for a client that resumed a TLS session, and for a call that runs
from 0-RTT early data.

`public_key:pkix_decode_cert/2` reads a certificate. Only the first says who
the client is: it may send any others along with that. Behind a proxy that
terminates TLS, it is the proxy's certificate, if that has one, and not the
client's.

The binaries are not copied, but refer to memory that all calls of the client's
connection share, and keep it for as long as anything refers to them; see
`binary:copy/1`.
""".
-spec client_certificates(call()) -> [public_key:der_encoded()].
client_certificates(#call{resource = Resource}) -> trevrpc_nif:call_client_certificates(Resource).

-doc """
What the call travelled over: `quic` or `qmux` for native TrevRPC,
`webtransport` for browsers with WebTransport and `websocket` for QMux
over WebSocket (see `t:trevrpc:transport/0`). `qmux` and `websocket` are TCP
fallbacks, so a handler can tell a client that fell back from UDP.
""".
-spec transport(call()) -> trevrpc:transport().
transport(#call{resource = Resource}) -> element(1, trevrpc_nif:call_info(Resource)).

-doc """
Whether the call runs from 0-RTT early data, before the handshake of its
connection completed, so that anyone on the path could have replayed it,
from any source address. Only a call of a route with `early_data => true`
runs so, on a server with `early_data => true` and a native QUIC
connection whose handshake was still pending when the call arrived. Every
other call waits for the handshake first, and a call on another transport
has none: it gets `false`. Do not key rate limits or authorization on
`peer/1` when this is `true`.
""".
-spec early_data(call()) -> boolean().
early_data(#call{resource = Resource}) -> element(3, trevrpc_nif:call_info(Resource)).

-doc """
A snapshot of the stats of the connection the call runs on, read now:
its round-trip time, congestion window, and what the server sent and
lost, as a map whose RTTs are in microseconds and which lacks the fields
the transport does not know (see `t:trevrpc_connection_stats:stats/0`
for what each transport reports). Any process may call it, for every message
if need be.
""".
-spec connection_stats(call()) -> trevrpc_connection_stats:stats().
connection_stats(#call{resource = Resource}) ->
    trevrpc_connection_stats:decode(trevrpc_nif:call_stats(Resource)).

-doc """
The priority the client gave the call (see `m:trevrpc_priority`): the
latest the server read, which is the one its request carries until the
client changes it with a priority update, or `undefined` when neither
carries one. Any process may call it.
""".
-spec request_priority(call()) -> trevrpc_priority:priority() | undefined.
request_priority(#call{resource = Resource}) ->
    trevrpc_nif:priority(trevrpc_nif:call_priority(Resource)).

-doc """
Changes the priority of the call's response stream (see `m:trevrpc_priority`), for the response data not sent yet, so it matters to
streaming responses; it may be called any number of times. The response
starts with the request's priority, or else the route's default. The latest
change wins: a priority update the client sends afterwards replaces it, as it
replaces the client's earlier ones. Raises `badarg` for a priority that is not a `t:trevrpc_priority:spec/0`.
""".
-spec set_priority(call(), trevrpc_priority:spec()) -> ok.
set_priority(#call{resource = Resource}, Spec) ->
    case trevrpc_nif:encode_priority(Spec) of
        {ok, Priority} -> trevrpc_nif:call_set_priority(Resource, Priority);
        error -> erlang:error(badarg)
    end.

-doc """
Abandons the response messages that are still being written on
message streams, which a newer message makes worthless, such as a fresh
snapshot of state or the next video frame: each message stream of the
response direction that has not been written to its end yet is reset
(QUIC `RESET_STREAM`, code 1), so the client drops its message, and
does not count towards the STREAM_COUNT that ends the responses. That is
the messages the call sent while the connection had no room for another
stream, or no stream credit, or while the client had not acknowledged the
streams before them, which are more than two congestion windows, unless the
connection had sent everything it was given; a stream
the connection took, its FIN included, is not reset, even before the client
acknowledged it, so its message still arrives. It affects only the messages `send/2` already
put on message streams, never those it sends afterwards (but see
`{before_group, Group}` in `supersede/2`), and does nothing
where the call has no message streams: on a route whose responses are not
`droppable` or `unreliable`, when the client did not ask for message
streams, on transports other than native QUIC, and on WebTransport.
`supersede/2` abandons only the messages that tags select.
""".
-spec supersede(call()) -> ok.
supersede(Call) ->
    supersede(Call, []).

-doc """
`supersede/1` for only the response messages that `Filters` select by the tags
they were sent with (see `send/3`), such as the messages of the older groups of
pictures, or the frames that no other frame depends on. A message is abandoned
if any filter selects it, and the others are written as if nothing happened:

- `{before_group, Group}` selects the messages whose group is below `Group`
  (an unsigned 64-bit integer): superseding with it right before the first
  message of a new group, such as a keyframe, abandons what is left of the
  older groups without touching the messages of the new group that are still
  being written. Unlike the other filters, it lasts: the sender also drops
  every message of a group below `Group` that it takes for a message stream
  afterwards, so the messages of older groups that were not handed to it yet
  when the call superseded, such as those a datagram that failed was to carry,
  do not go out after it either, and neither do those sent later. The send
  of a dropped message succeeds, as one that went out. A call that supersedes
  by group should therefore tag every message: an untagged one is group 0,
  which any `before_group` above 0 drops.
- `{from_layer, Layer}` (0 to 255) selects the messages whose layer is `Layer`
  or higher, in every group: it sheds the messages that fewer others depend on
  and keeps the lower layers, such as the base layer of a video, decodable.
  `{from_layer, 0}` selects every message.

An empty list of filters selects every message, as `supersede/1` does. Raises
`badarg` for a filter that is none of these. Like `supersede/1`, it affects
only the messages `send/2,3` already put on message streams, except that
`before_group` also drops the messages of the older groups sent afterwards, as
above; messages that went in datagrams, or on the call's stream, ignore their
tags and are never dropped.
""".
-spec supersede(call(), [trevrpc_message_options:filter()]) -> ok.
supersede(#call{resource = Resource}, Filters) ->
    trevrpc_nif:call_supersede(Resource, trevrpc_message_options:filters(Filters)).

-doc """
Reads the next request message of a client-streaming or
bidirectional call, decoded with the route's codec if it has one.
`eof` means the client sent every request. A message the codec cannot
decode returns an `invalid_argument` status, and one the server's
validator rejects returns the status the validator gave (see `m:trevrpc_validator`); either way, the call can go on reading. With a
`stream_idle_timeout`, a message that does not come while this waits that
long ends the request side with an `unavailable` status. The time between
two calls of this does not count, however long the handler takes.
""".
-spec recv(call()) -> {ok, term()} | eof | {error, trevrpc_status:status()}.
recv(#call{route = #route{kind = Kind}} = Call) when
    Kind =:= client_streaming; Kind =:= bidirectional_streaming
->
    ok = owned(Call),
    next(Call);
recv(_Call) ->
    erlang:error(badarg).

next(Call) ->
    case get(?REQUESTS) of
        {[Message | Rest], End} ->
            put(?REQUESTS, {Rest, End}),
            decode(Call, Message, <<"failed to decode message">>);
        {[], eof} ->
            eof;
        {[], {error, _Status} = Error} ->
            Error;
        _ ->
            ok = read(Call),
            next(Call)
    end.

%% Waits for the next requests, and takes them. The runtime reads ahead of the
%% process, so of requests with an idle timeout, which counts only while the
%% process waits, it has to know when that is: from when nothing is there until
%% the next request goes to the process.
read(#call{idles = false} = Call) ->
    take(Call, infinity);
read(#call{idles = true, resource = Resource} = Call) ->
    case take(Call, 0) of
        ok ->
            ok;
        timeout ->
            ok = trevrpc_nif:call_await(Resource, arrived() + 1),
            take(Call, infinity)
    end.

%% Takes the requests that arrive within `Timeout`.
take(#call{resource = Resource, id = Id} = Call, Timeout) ->
    receive
        {trevrpc, Id, Messages, more} ->
            ok = trevrpc_nif:call_ack(Resource),
            arrived(Call, Messages, more);
        {trevrpc, Id, Messages, eof} ->
            arrived(Call, Messages, eof);
        {trevrpc, Id, Messages, {error, Status}} ->
            arrived(Call, Messages, {error, trevrpc_nif:status(Status)})
    after Timeout ->
        timeout
    end.

arrived(#call{idles = Idles}, Messages, End) ->
    _ = Idles andalso put(?ARRIVED, arrived() + length(Messages)),
    put(?REQUESTS, {Messages, End}),
    ok.

arrived() ->
    case get(?ARRIVED) of
        undefined -> 0;
        Arrived -> Arrived
    end.

decode(#call{route = Route}, Message, Failure) ->
    #route{codec = Codec, validate = Validate, method = Method} = Route,
    case trevrpc_codec:decode(Codec, Message) of
        {ok, Decoded} ->
            case trevrpc_validator:validate(Validate, Method, Decoded, Message) of
                ok -> {ok, Decoded};
                {error, Status} -> {error, Status}
            end;
        error ->
            {error, trevrpc_status:new(invalid_argument, Failure)}
    end.

%% Only the call's process gets its messages.
owned(#call{owner = Owner}) when Owner =:= self() -> ok;
owned(_Call) -> erlang:error(not_owner).

-doc """
Sends a response message of a server-streaming or bidirectional
call, after the headers if they are waiting. With a codec, `Response` is
encoded with it first, and one it cannot encode returns an `internal`
status without sending anything; without one, it is the message's bytes.
Over native QUIC, a message may be queued without waiting for the
connection, up to 4 KiB and 50 ms at a time, so that a client that stopped
reading, or a connection that ended, is reported by the next send that
waits, at the latest by the one that ends the call.
""".
-spec send(call(), term()) -> ok | {error, trevrpc_status:status()}.
send(Call, Response) ->
    send(Call, Response, #{}).

-doc """
`send/2` for a response message sent with `Options`, a map of its tags:

- `group` (an unsigned 64-bit integer, 0 if absent) says which independently
  usable run of messages the message belongs to, such as a group of pictures,
  which begins with a keyframe that nothing before it is needed to decode.
  Groups are meant to increase.
- `layer` (0 to 255, 0 if absent) says how much the other messages depend on
  the message: 0 for the base, which the others need, and higher for messages
  fewer others need.
- `urgency` (0, most urgent, to 7; larger integers count as 7, as they do in a
  call's priority) gives the message's stream an urgency of its own instead of
  the call's, such as a keyframe or an audio frame that should go ahead of the
  video frames queued before it. The stream keeps the call's `incremental`
  flag (a call without a priority ranks as incremental), and keeps the urgency
  when the call's priority changes, by `set_priority/2` or the client's
  updates: only the messages without one follow the call. Absent, the message
  takes the call's priority. It matters only to a message that goes on a
  message stream, over a transport that schedules streams by priority
  (native QUIC, WebTransport and QMux).

`supersede/2` abandons the unfinished messages by the group and the layer.
The options stay with the sender and are never sent, and matter only to a
message that goes on a message stream, as `supersede/1` describes. Raises
`badarg` for options that are not such a map, unknown keys included, or whose
`urgency` is not a non-negative integer, before anything is sent.
""".
-spec send(call(), term(), trevrpc_message_options:options()) ->
    ok | {error, trevrpc_status:status()}.
send(#call{route = #route{kind = Kind, codec = Codec}} = Call, Response, Options) when
    Kind =:= server_streaming; Kind =:= bidirectional_streaming
->
    ok = owned(Call),
    Tag = trevrpc_nif:tag(Options),
    case trevrpc_codec:encode(Codec, Response) of
        {ok, Message} -> send_message(Call, Message, Tag);
        error -> {error, trevrpc_status:new(internal, <<"failed to encode response">>)}
    end;
send(_Call, _Message, _Options) ->
    erlang:error(badarg).

send_message(#call{resource = Resource, id = Id}, Message, Tag) ->
    case trevrpc_nif:call_send(Resource, Message, Tag) of
        ok ->
            ok;
        %% The process is stopped should the call end meanwhile.
        wait ->
            receive
                {trevrpc, Id, room} -> ok
            end;
        closed ->
            {error, trevrpc_status:new(cancelled, <<"the call ended">>)}
    end.

-doc """
Sends the response headers at once, before any response message.
They can be sent once, and only before the first response message.
""".
-spec send_headers(call(), trevrpc_metadata:metadata()) -> ok | {error, trevrpc_status:status()}.
send_headers(#call{resource = Resource}, Metadata) ->
    case trevrpc_metadata:validate(Metadata) of
        ok ->
            case trevrpc_nif:call_headers(Resource, Metadata) of
                ok -> ok;
                {error, Status} -> {error, trevrpc_nif:status(Status)}
            end;
        {error, Message} ->
            {error, trevrpc_status:new(internal, Message)}
    end.

-doc "Sets the trailing metadata the call's terminal status carries.".
-spec set_trailers(call(), trevrpc_metadata:metadata()) -> ok.
set_trailers(Call, Metadata) ->
    ok = owned(Call),
    put(?TRAILERS, Metadata),
    ok.

-doc "The trailing metadata set so far.".
-spec trailers(call()) -> trevrpc_metadata:metadata().
trailers(Call) ->
    ok = owned(Call),
    case get(?TRAILERS) of
        undefined -> #{};
        Trailers -> Trailers
    end.

-doc """
How many of the request messages read so far arrived compressed
with a dictionary (`dictionary`), without one (`plain`), with the request
stream's context (`stream`: ZSTD_STREAM_MESSAGE, FIELD_MESSAGE and
ZSTD_FIELD_MESSAGE frames), and field-compressed (`field`: FIELD_MESSAGE and
ZSTD_FIELD_MESSAGE frames).
""".
-spec compressed_received(call()) ->
    #{
        dictionary := non_neg_integer(),
        plain := non_neg_integer(),
        stream := non_neg_integer(),
        field := non_neg_integer()
    }.
compressed_received(#call{resource = Resource}) ->
    {_, _, Stream, Field, Plain, Dictionary} = trevrpc_nif:call_counts(Resource),
    #{dictionary => Dictionary, plain => Plain, stream => Stream, field => Field}.

-doc """
How many of the request messages read so far arrived as datagrams:
none on transports without datagrams and on calls without a flow.
""".
-spec datagrams_received(call()) -> non_neg_integer().
datagrams_received(#call{resource = Resource}) ->
    element(1, trevrpc_nif:call_counts(Resource)).

-doc """
How many of the request messages read so far arrived on message
streams: none on transports without them and on calls that did not
negotiate them.
""".
-spec message_streams_received(call()) -> non_neg_integer().
message_streams_received(#call{resource = Resource}) ->
    element(2, trevrpc_nif:call_counts(Resource)).

%%% The call's process

-doc false.
-spec route(binary(), trevrpc_server:route(), trevrpc_validator:validate() | undefined) -> route().
route(Method, #{kind := Kind, handler := Handler} = Route, Validate) ->
    #route{
        method = Method,
        kind = Kind,
        handler = Handler,
        codec = maps:get(codec, Route, undefined),
        validate = Validate
    }.

%% Handles, in the calling process, a call that the runtime sent: at once, or,
%% on a server with an authorizer, once the call is authorized and the runtime
%% found its route.
-doc false.
-spec run(hooks(), tuple()) -> ok.
run(Hooks, {authorize, Authorization, Info}) ->
    case trevrpc_nif:authorization_start(Authorization) of
        cancelled -> ok;
        ok -> authorize(Hooks, Authorization, Info)
    end;
run(Hooks, {call, _, _, _, _, _, _} = Message) ->
    handle(Hooks, Message, #{}).

authorize(#{authorizer := Authorizer} = Hooks, Authorization, Reported) ->
    {Method, Kind, Metadata, {Peer, Certificates}, Transport, Early, Left} = Reported,
    {Service, Name} = trevrpc_method:names(Method),
    Info = #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => trevrpc_method:from_kind(Kind),
        metadata => Metadata,
        peer => Peer,
        client_certificates => Certificates,
        transport => Transport,
        early_data => Early,
        deadline => deadline_in(Left)
    },
    Authorized =
        try Authorizer(Info) of
            ok -> {ok, #{}};
            {ok, Context} when is_map(Context) -> {ok, Context};
            {error, #{code := Code} = Status} when Code =/= ok -> {error, Status};
            Other -> invalid_hook(authorizer, Method, Other)
        catch
            Class:Reason:Stack -> failed_hook(authorizer, Method, {Class, Reason, Stack})
        end,
    case Authorized of
        {ok, Passed} ->
            ok = trevrpc_nif:authorization_reply(Authorization, ok),
            %% The process is stopped should the call go no further.
            receive
                {call, _, _, _, _, _, _} = Message -> handle(Hooks, Message, Passed)
            end;
        {error, Rejected} ->
            _ = log_internal(Method, Rejected),
            trevrpc_nif:authorization_reply(Authorization, trevrpc_nif:encode_status(Rejected))
    end.

deadline_in(infinity) -> infinity;
deadline_in(Left) -> erlang:monotonic_time(millisecond) + Left.

handle(
    #{routes := Routes, idles := Idles} = Hooks,
    {call, Index, Resource, Id, Body, Metadata, Left},
    Context
) ->
    case trevrpc_nif:call_start(Resource) of
        cancelled ->
            ok;
        ok ->
            Call = #call{
                resource = Resource,
                id = Id,
                route = element(Index, Routes),
                metadata = Metadata,
                deadline = deadline_in(Left),
                context = Context,
                idles = Idles,
                owner = self()
            },
            finish(Call, intercepted(Hooks, Call, Body))
    end.

intercepted(#{interceptors := []}, Call, Body) ->
    invoke(Call, Body);
intercepted(#{interceptors := Interceptors}, Call, Body) ->
    #call{route = #route{method = Method, kind = Kind}, resource = Resource} = Call,
    {Service, Name} = trevrpc_method:names(Method),
    {Transport, Peer, Early} = trevrpc_nif:call_info(Resource),
    Info = #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => Kind,
        metadata => Call#call.metadata,
        peer => Peer,
        client_certificates => client_certificates(Call),
        transport => Transport,
        early_data => Early,
        deadline => Call#call.deadline,
        context => Call#call.context
    },
    case intercept(Interceptors, Info, Resource) of
        {ok, Context} -> invoke(Call#call{context = Context}, Body);
        Error -> Error
    end.

%% Runs the interceptors in order, each with the context the ones before it
%% passed on, and registers their finish functions: the context the handler
%% gets, or the status that ends the call instead.
intercept([], #{context := Context}, _Resource) ->
    {ok, Context};
intercept([Interceptor | Rest], #{method := Method} = Info, Resource) ->
    Result =
        try Interceptor(Info) of
            ok -> {ok, undefined, #{}};
            {ok, Finish} -> {ok, Finish, #{}};
            {ok, Finish, Context} when is_map(Context) -> {ok, Finish, Context};
            {error, #{code := Code} = Status} when Code =/= ok -> {error, Status};
            Other -> invalid_hook(interceptor, Method, Other)
        catch
            Class:Reason:Stack -> failed_hook(interceptor, Method, {Class, Reason, Stack})
        end,
    case Result of
        {ok, undefined, Added} ->
            intercept(Rest, merge_context(Info, Added), Resource);
        {ok, Finish1, Added} when is_function(Finish1, 1) ->
            _ =
                case trevrpc_nif:call_on_finish(Resource, Finish1) of
                    ok ->
                        ok;
                    %% The call ended while the interceptor ran.
                    {ended, Ended} ->
                        #{kind := Kind} = Info,
                        run_finishes([Finish1], Method, trevrpc_method:kind(Kind), Ended)
                end,
            intercept(Rest, merge_context(Info, Added), Resource);
        {ok, Other1, _} ->
            invalid_hook(interceptor, Method, {ok, Other1});
        {error, Status1} ->
            {error, Status1}
    end.

merge_context(#{context := Context} = Info, Added) ->
    Info#{context := maps:merge(Context, Added)}.

%% A hook gets the call's metadata, credentials included, so what it
%% returned or raised is reported by its shape, never its terms.
invalid_hook(Hook, Method, Result) ->
    trevrpc_log:log(error, server, invalid_response, #{
        source => Hook, method => Method, returned => trevrpc_log:shape(Result)
    }),
    internal().

failed_hook(Hook, Method, {Class, Reason, Stack}) ->
    Phase =
        case Hook of
            authorizer -> authorizer_panic;
            interceptor -> interceptor_panic
        end,
    trevrpc_log:log(error, server, Phase, (trevrpc_log:exception(Class, Reason, Stack))#{
        method => Method
    }),
    internal().

%% Runs the finish functions of a call that ended, in a process of their own.
-doc false.
-spec run_finishes([trevrpc_server:finish()], binary(), 0..3, {term(), non_neg_integer()}) -> pid().
run_finishes(Finishes, Method, Kind, {Status, Elapsed}) ->
    {Service, Name} = trevrpc_method:names(Method),
    Finished = #{
        method => Method,
        service => Service,
        method_name => Name,
        kind => trevrpc_method:from_kind(Kind),
        status => trevrpc_nif:status(Status),
        elapsed => Elapsed
    },
    spawn(fun() -> lists:foreach(fun(Finish) -> run_finish(Finish, Finished) end, Finishes) end).

run_finish(Finish, #{method := Method} = Finished) ->
    try
        Finish(Finished)
    catch
        Class:Reason:Stack ->
            trevrpc_log:log(error, server, interceptor_panic, (trevrpc_log:exception(
                Class, Reason, Stack
            ))#{
                method => Method, finish => true
            })
    end.

invoke(#call{route = #route{handler = Handler, method = Method}} = Call, Body) ->
    try
        case Body of
            undefined ->
                encoded(Call, Handler(Call));
            _ ->
                case decode(Call, Body, <<"failed to decode request">>) of
                    {ok, Request} -> encoded(Call, Handler(Request, Call));
                    Error -> Error
                end
        end
    catch
        Class:Reason:Stack ->
            trevrpc_log:log(error, server, handler_panic, (trevrpc_log:exception(
                Class, Reason, Stack
            ))#{
                method => Method
            }),
            internal()
    end.

%% A single response, encoded with the route's codec. One it cannot encode
%% ends the call with an `internal` status, which the client sees as an
%% internal server error, as for a crashing handler.
encoded(#call{route = #route{kind = Kind, codec = Codec}}, {ok, Response}) when
    Kind =:= unary; Kind =:= client_streaming
->
    case trevrpc_codec:encode(Codec, Response) of
        {ok, Message} -> {ok, Message};
        error -> {error, trevrpc_status:new(internal, <<"failed to encode response">>)}
    end;
encoded(_Call, Result) ->
    Result.

finish(#call{resource = Resource, route = Route} = Call, Result) ->
    #route{method = Method, kind = Kind} = Route,
    Single = Kind =:= unary orelse Kind =:= client_streaming,
    case Result of
        {ok, Message} when Single ->
            finished(Call, Message);
        ok when not Single ->
            finished(Call, undefined);
        {error, #{code := Code} = Status} when Code =/= ok ->
            _ = log_internal(Method, Status),
            trevrpc_nif:call_fail(Resource, trevrpc_nif:encode_status(Status));
        Other ->
            trevrpc_log:log(error, server, invalid_response, #{
                source => handler, method => Method, returned => trevrpc_log:shape(Other)
            }),
            {error, Status} = internal(),
            trevrpc_nif:call_fail(Resource, trevrpc_nif:encode_status(Status))
    end.

finished(#call{resource = Resource} = Call, Message) ->
    try
        trevrpc_nif:call_finish(Resource, Message, trailers(Call))
    catch
        %% A response without a codec that is no iodata, or trailers that are
        %% no metadata.
        error:badarg ->
            #call{route = #route{method = Method}} = Call,
            trevrpc_log:log(error, server, invalid_response, #{
                source => handler, method => Method, returned => trevrpc_log:shape(Message)
            }),
            {error, Status} = internal(),
            trevrpc_nif:call_fail(Resource, trevrpc_nif:encode_status(Status))
    end.

internal() ->
    {error, trevrpc_status:new(internal, <<"internal server error">>)}.

%% The client does not see what an `internal` status says, which the runtime
%% leaves out, so it is logged; the ones made here are logged already.
log_internal(Method, #{code := internal} = Status) ->
    case trevrpc_status:message(Status) of
        <<"internal server error">> ->
            ok;
        Message ->
            trevrpc_log:log(error, server, internal_error, #{method => Method, message => Message})
    end;
log_internal(_Method, _Status) ->
    ok.
