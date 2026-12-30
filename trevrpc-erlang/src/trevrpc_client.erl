-module(trevrpc_client).
-moduledoc """
Calls on a `m:trevrpc_channel`.

```erlang
{ok, Reply, #{headers := Headers, trailers := Trailers}} =
    trevrpc_client:unary(Channel, <<"/pkg.Svc/Unary">>, Request, #{timeout => 5000}),

{ok, Call} = trevrpc_client:bidi(Channel, <<"/pkg.Svc/Bidi">>, #{}),
ok = trevrpc_client:send(Call, Request),
{ok, Response} = trevrpc_client:recv(Call),
ok = trevrpc_client:close_send(Call),
{eof, Trailers} = trevrpc_client:recv(Call).
```

Messages are binaries, unless the call has a `codec` (see
`m:trevrpc_codec`): then requests are terms it encodes and responses
terms it decoded. Code that protoc-gen-trevrpc-erlang generates passes
one. A response the codec cannot decode ends the call with an `internal`
status.

A channel with a `validator` checks the requests of calls that name their
`request_type`, as generated code's do, before they are sent (see
`m:trevrpc_validator`): a unary or server-streaming call whose
request breaks its rules fails with the validator's status, normally
`invalid_argument` with a `buf.validate.Violations` detail, without
reaching the server, and `send/2` returns `{invalid, Status}` for
a streamed one, which is not sent, while the call goes on.

A call is read and written by the process that started it, which owns
its stream; if that process exits first, the channel cancels the call. So
does dropping the call: one that the process no longer refers to is
cancelled when the process is next garbage-collected, so keep `Call` for as
long as the call should go on, even to only wait for the server. A call is
finished once `recv/1` returns `{eof, Trailers}` or
`{error, Status}`, or after `cancel/1`. `recv/2` waits for a
response only so long, so that the process can also send on a schedule.

Options: `timeout` (milliseconds) or `deadline` (in
`erlang:monotonic_time(millisecond)` units), sent to the server and
enforced locally, and `metadata`, the request metadata. `request_type`
and `response_type` are the protobuf full names of the method's
messages, which pick their compression dictionaries, and `compression`
says how its messages may be compressed without one (see
`t:trevrpc_compression:directions/0`), as the method's schema options do.

With `compression => stream`, a call offers stream compression for the
directions it streams. Its requests are compressed optimistically, before
the server answers, while the connection's server accepts that: the call
keeps a copy of up to 1 MiB of its requests until the answer arrives, and
if the server refuses the call before its handler runs, replays it
without stream compression on a new stream, transparently. A send that
would keep more waits for the answer.

Such a call also offers field compression, unless the channel's
`field_compression` option is `false`: the server may then encode its
responses field by field against the earlier ones, and the call does the
same for the requests it sends after the server's answer, which are never
optimistic. A message that is not canonical protobuf goes another way.

`delivery` (see `t:trevrpc_method:deliveries/0`), which generated
code passes from the method's schema options, gives a streaming call a
flow when a direction it streams is `droppable` or `unreliable` and the
connection is native QUIC and its server takes datagrams or
unidirectional streams. Its requests then travel as datagrams if
`requests` is `unreliable`, and each on a message stream of its own if it
is `droppable`, or `unreliable` and the message does not fit a datagram,
once the server's ANSWER accepted message streams: until then they go on
the call's stream, as they do on a connection that has none. The server's
response datagrams and message streams are accepted whichever directions
are set. Such messages can be lost or reordered, never duplicated; those
of message streams are lost only if `supersede/1,2` abandoned them, all
of them or those a tag selects (see `send/3`).
Such a call is never optimistic. Neither a call nor a server
stream-compresses a `droppable` or `unreliable` direction: it offers and
answers stream compression only for the others, and its messages are
compressed one by one instead.

`priority` (see `m:trevrpc_priority`), which generated code passes
from the method's schema option, ranks the call against the other calls
on its connection: the call's stream takes it as it opens, and the
REQUEST carries it to the server, which schedules the response stream by
it. A call without one ranks as urgency 3, incremental. `set_priority/2`
changes the priority of a streaming call while it runs. Client-streaming
and bidirectional calls take such changes as they are, while a
server-streaming call takes them only with `priority_updates => true`.
The option makes the call hold back the end of its request stream until
its response ends, so that it can send the changes to the server: that
keeps the request stream open. Servers of TrevRPC 1.14 and earlier wait for
the end of the request stream before they run the call, so a call to one
must not set it. Without the option, a server-streaming call ends its
request stream with its message.

A call's response stream has no limits of its own by default, so that
long and quiet streams work: `max_response_messages` and
`max_response_stream_body_size` end a call whose responses go past that
many messages or (decompressed) bytes with `resource_exhausted`, and
`stream_idle_timeout` (milliseconds) one that waits that long for its
next response frame with `unavailable`, as the Rust client's call
options do. A call that ends for them cancels its stream. The idle time
counts only while the process waits, in `recv/1,2`, `recv_timed/1,2`,
`close_and_recv/1` or `headers/1`, so that the time it takes to handle a
message does not. The waits of `recv/2` and `recv_timed/2` that time out
add up until something arrives; one of 0 milliseconds is none.

`message_timing => true` makes a server-streaming or bidirectional call
record when each response message arrived, which `recv_timed/1,2` returns
with the message as a map (`t:trevrpc_arrival:timing/0`):

- `first_byte_at`: when the read that brought the first byte of the
  message's frame arrived.
- `last_byte_at`: when the read that brought its last byte arrived.
- `wire_size`: the size of the message's frame as it arrived, header
  included, and compressed if the message was. The prefix of a message stream
  and the flow ID of a datagram are not part of it.
- `later_bytes`: how many of the `wire_size` bytes arrived after the read that
  brought the first byte.

The times are integers in `erlang:monotonic_time(microsecond)` units, taken by
the runtime as it reads the message off its stream; only their differences,
and differences to other `erlang:monotonic_time(microsecond)` readings in the
same VM, mean anything. A message that arrived as a datagram arrived at once, so
its two times are equal, as are those of a message that came in one read. The
runtime reads up to four batches of messages ahead of the caller, of 64 messages
or 256 KiB each. A caller that falls further behind finds the bytes of later
messages already buffered, which delays their times. To estimate how fast the network delivers, divide `later_bytes` by
`last_byte_at - first_byte_at`: the bytes of the first read may have waited in a
buffer, so they say nothing about how long they took to arrive. A message that
arrived in one read has no later bytes, and gives no estimate. Messages on
message streams (`droppable` responses, and `unreliable` ones that do not fit a
datagram) are timed the same way, by the bytes of their own stream.

A call without the option, and a unary or client-streaming call, records
nothing and stamps nothing: `recv_timed/1,2` returns `none` for every message.
""".

-export([
    unary/4,
    server_stream/4,
    client_stream/3,
    bidi/3,
    send/2,
    send/3,
    close_send/1,
    close_and_recv/1,
    recv/1,
    recv/2,
    recv_timed/1,
    recv_timed/2,
    headers/1,
    supersede/1,
    supersede/2,
    set_priority/2,
    cancel/1
]).

-export_type([call/0, options/0]).

-type options() :: #{
    timeout => non_neg_integer(),
    deadline => integer(),
    metadata => trevrpc_metadata:metadata(),
    request_type => binary(),
    response_type => binary(),
    compression => trevrpc_compression:directions(),
    codec => trevrpc_codec:codec(),
    delivery => trevrpc_method:deliveries(),
    priority => trevrpc_priority:spec(),
    priority_updates => boolean(),
    max_response_messages => non_neg_integer() | infinity,
    max_response_stream_body_size => non_neg_integer() | infinity,
    stream_idle_timeout => non_neg_integer() | infinity,
    message_timing => boolean(),
    %% Whether the call may go as 0-RTT early data, on a channel with
    %% `early_data => true` (see trevrpc_channel): generated code passes the
    %% method's `early_data` schema option. Only unary and server-streaming
    %% calls without datagram messages, message streams or priority updates
    %% go early.
    early_data => boolean()
}.

-record(client_call, {
    resource :: trevrpc_nif:resource(),
    id :: pos_integer(),
    kind :: trevrpc_method:kind(),
    owner :: pid(),
    codec :: trevrpc_codec:codec() | undefined,
    %% What checks the requests the call sends, if anything: the channel's
    %% validator's check of the call's request type.
    check :: fun((term(), binary()) -> ok | {error, trevrpc_status:status()}) | undefined
}).

-opaque call() :: #client_call{}.

%% What changes as a call runs, in the calling process's dictionary under
%% {trevrpc_client, Id}, until the call finished.
-record(progress, {
    %% The messages that arrived, those of a call that records it with when, and
    %% what follows them.
    messages = [] :: [binary() | {binary(), trevrpc_arrival:timing() | none}],
    'end' = more :: more | terminal(),
    %% The response headers, once known: a HEADERS frame, or empty once a
    %% message or a clean end came first.
    headers :: trevrpc_metadata:metadata() | undefined,
    send_closed = false :: boolean(),
    %% How many parts of the response arrived, the headers and each message, of
    %% a call with an idle timeout.
    taken :: non_neg_integer() | undefined
}).

-type terminal() :: {eof, trevrpc_metadata:metadata()} | {error, trevrpc_status:status()}.

-doc "A unary call. `trailers` is the trailing metadata of the OK status.".
-spec unary(pid(), binary(), term(), options()) ->
    {ok, term(), #{
        headers := trevrpc_metadata:metadata(), trailers := trevrpc_metadata:metadata()
    }}
    | {error, trevrpc_status:status()}.
unary(Channel, Method, Request, Opts) ->
    maybe
        {ok, Prepared} ?= prepare(Channel, Method, unary, Opts, {message, Request}),
        {Resource, Message, Encoded, #client_call{codec = Codec}} = Prepared,
        {Id, Call} = trevrpc_nif:unary_start(Resource, Method, Message, Encoded),
        Response =
            receive
                {trevrpc, Id, ok, Body, Headers, Trailers} ->
                    case decode(Codec, Body) of
                        {ok, Decoded} ->
                            {ok, Decoded, #{headers => Headers, trailers => Trailers}};
                        Error ->
                            Error
                    end;
                {trevrpc, Id, error, Status} ->
                    {error, trevrpc_nif:status(Status)}
            end,
        ok = trevrpc_nif:keep(Call),
        Response
    end.

-doc """
Starts a server-streaming call; read its responses with
`recv/1`.
""".
-spec server_stream(pid(), binary(), term(), options()) ->
    {ok, call()} | {error, trevrpc_status:status()}.
server_stream(Channel, Method, Request, Opts) ->
    start(Channel, Method, server_streaming, Opts, {message, Request}).

-doc """
Starts a client-streaming call: send its requests with
`send/2`, then get the response with `close_and_recv/1`.
""".
-spec client_stream(pid(), binary(), options()) -> {ok, call()} | {error, trevrpc_status:status()}.
client_stream(Channel, Method, Opts) ->
    start(Channel, Method, client_streaming, Opts, none).

-doc "Starts a bidirectional call.".
-spec bidi(pid(), binary(), options()) -> {ok, call()} | {error, trevrpc_status:status()}.
bidi(Channel, Method, Opts) ->
    start(Channel, Method, bidirectional_streaming, Opts, none).

start(Channel, Method, Kind, Opts, First) ->
    maybe
        {ok, {Resource, Message, Encoded, Prepared}} ?=
            prepare(Channel, Method, Kind, Opts, First),
        {Id, Handle} = trevrpc_nif:stream_start(
            Resource, Method, trevrpc_method:kind(Kind), Message, Encoded
        ),
        Call = Prepared#client_call{resource = Handle, id = Id},
        put_progress(Call, #progress{
            send_closed = Kind =:= server_streaming,
            taken =
                case Opts of
                    #{stream_idle_timeout := Idle} when Idle =/= infinity -> 0;
                    #{} -> undefined
                end
        }),
        ok ?= opened(Call),
        {ok, Call}
    end.

%% A call that streams requests takes them once its stream opened.
opened(#client_call{kind = server_streaming}) ->
    ok;
opened(#client_call{id = Id} = Call) ->
    receive
        {trevrpc, Id, opened} ->
            ok;
        {trevrpc, Id, error, Status} ->
            done(Call),
            {error, trevrpc_nif:status(Status)}
    end.

%% What a call needs from its options, all checked, and its first message
%% encoded and checked, before anything starts.
prepare(Channel, Method, Kind, Opts, First) ->
    Metadata = maps:get(metadata, Opts, #{}),
    Codec = maps:get(codec, Opts, undefined),
    Delivery = maps:get(delivery, Opts, #{}),
    maybe
        {ok, Timeout} ?= timeout(Opts),
        ok ?=
            case trevrpc_metadata:validate(Metadata) of
                ok -> ok;
                {error, Reason} -> invalid(Reason)
            end,
        ok ?=
            case trevrpc_codec:check(Codec) of
                ok -> ok;
                error -> invalid(<<"invalid codec">>)
            end,
        {ok, Check} ?=
            case
                trevrpc_validator:request_check(
                    Channel, Method, maps:get(request_type, Opts, undefined)
                )
            of
                {error, _} = Unbound -> Unbound;
                Bound -> {ok, Bound}
            end,
        {ok, Message} ?=
            case First of
                none -> {ok, <<>>};
                {message, Request} -> first(encode(Codec, Check, Request))
            end,
        ok ?=
            case trevrpc_method:check_delivery(Delivery) of
                ok -> ok;
                error -> invalid(<<"invalid delivery option">>)
            end,
        {ok, Priority} ?=
            case Opts of
                #{priority := Spec} ->
                    case trevrpc_nif:encode_priority(Spec) of
                        {ok, _} = Encoded -> Encoded;
                        error -> invalid(<<"invalid priority option">>)
                    end;
                #{} ->
                    {ok, undefined}
            end,
        {ok, Resource} ?= trevrpc_channel:resource(Channel, Timeout),
        Modes = trevrpc_method:modes(maps:get(compression, Opts, none), Delivery, [
            Flag
         || Flag <- [early_data, priority_updates, message_timing],
            maps:get(Flag, Opts, false) =:= true
        ]),
        Options = {
            case Timeout of
                infinity -> undefined;
                _ -> Timeout
            end,
            Metadata,
            trevrpc_method:types(Opts),
            Modes,
            Priority,
            limits(Opts)
        },
        {ok,
            {Resource, Message, Options, #client_call{
                resource = Resource,
                id = 1,
                kind = Kind,
                owner = self(),
                codec = Codec,
                check = Check
            }}}
    end.

invalid(Message) ->
    {error, trevrpc_status:new(invalid_argument, Message)}.

first({invalid, Status}) -> {error, Status};
first(Result) -> Result.

timeout(#{deadline := Deadline}) -> left(Deadline - erlang:monotonic_time(millisecond));
timeout(#{timeout := Timeout}) -> left(Timeout);
timeout(#{}) -> {ok, infinity}.

left(Left) when Left > 0 -> {ok, Left};
left(_Left) -> {error, trevrpc_status:new(deadline_exceeded, <<"deadline exceeded">>)}.

%% `undefined` for a limit that is not set, and for none.
limits(Opts) ->
    Names = [max_response_messages, max_response_stream_body_size, stream_idle_timeout],
    Limits = [
        case Opts of
            #{Name := Value} when Value =/= infinity -> Value;
            #{} -> undefined
        end
     || Name <- Names
    ],
    case Limits of
        [undefined, undefined, undefined] -> undefined;
        _ -> list_to_tuple(Limits)
    end.

%% A request the validator rejects is `invalid`, with its status.
encode(Codec, Check, Request) ->
    case trevrpc_codec:encode(Codec, Request) of
        {ok, Message} when Check =:= undefined ->
            {ok, Message};
        {ok, Message} ->
            Encoded = iolist_to_binary(Message),
            case Check(Request, Encoded) of
                ok -> {ok, Encoded};
                {error, Status} -> {invalid, Status}
            end;
        error ->
            {error, trevrpc_status:new(internal, <<"failed to encode request">>)}
    end.

decode(Codec, Body) ->
    case trevrpc_codec:decode(Codec, Body) of
        {ok, _} = Decoded -> Decoded;
        error -> {error, trevrpc_status:new(internal, <<"failed to decode response">>)}
    end.

-doc """
Sends a request message of a client-streaming or bidirectional
call, encoded with the call's codec if it has one. `{error, Status}`
means the call ended, with `Status` (which is OK when the server
finished it successfully); its responses can still be read. A request
the codec cannot encode abandons the call with an `internal` status.
`{invalid, Status}` means the channel's validator rejected the request
(see `m:trevrpc_validator`): it was not sent, and the call goes on. Over
native QUIC, a request may be queued without waiting for the connection,
up to 4 KiB and 50 ms at a time, so that a server that stopped reading, or
a connection that ended, is reported by the next send that waits, at the
latest by `close_send/1`.
""".
-spec send(call(), term()) ->
    ok | {invalid, trevrpc_status:status()} | {error, trevrpc_status:status()}.
send(Call, Request) ->
    send(Call, Request, #{}).

-doc """
`send/2` for a request message sent with `Options`, a map of its tags:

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
  when the call's priority changes, by `set_priority/2`: only the messages
  without one follow the call. Absent, the message takes the call's priority.
  It matters only to a message that goes on a message stream, over a transport
  that schedules streams by priority (native QUIC, WebTransport and QMux).

`supersede/2` abandons the unfinished messages by the group and the layer. The
options stay with the sender and are never sent, and matter only to a message
that goes on a message stream, as `supersede/1` describes; a message that
travels in a datagram or on the call's stream ignores them. Raises `badarg`
for options that are not such a map, unknown keys included, or whose `urgency`
is not a non-negative integer, before anything is sent.
""".
-spec send(call(), term(), trevrpc_message_options:options()) ->
    ok | {invalid, trevrpc_status:status()} | {error, trevrpc_status:status()}.
send(#client_call{kind = Kind, codec = Codec, check = Check} = Call, Request, Options) when
    Kind =:= client_streaming; Kind =:= bidirectional_streaming
->
    Tag = trevrpc_nif:tag(Options),
    case progress(Call) of
        #progress{send_closed = true} ->
            erlang:error(send_closed);
        #progress{'end' = more} = Progress ->
            case encode(Codec, Check, Request) of
                {ok, Message} ->
                    send_message(Call, Message, Tag);
                {invalid, Status} ->
                    {invalid, Status};
                {error, Status} ->
                    ok = cancel(Call),
                    %% The next recv returns it too.
                    put_progress(Call, Progress#progress{messages = [], 'end' = {error, Status}}),
                    {error, Status}
            end;
        #progress{'end' = End} ->
            {error, terminal_status(End)}
    end;
send(_Call, _Message, _Options) ->
    erlang:error(badarg).

send_message(#client_call{resource = Resource, id = Id}, Message, Tag) ->
    case trevrpc_nif:stream_send(Resource, Message, Tag) of
        ok ->
            ok;
        wait ->
            receive
                {trevrpc, Id, room} -> ok
            end,
            %% The call goes on, whether or not it is used again.
            trevrpc_nif:keep(Resource);
        {error, {0, _, Trailers, _}} ->
            {error, terminal_status({eof, Trailers})};
        {error, Status} ->
            {error, trevrpc_nif:status(Status)}
    end.

terminal_status({eof, Trailers}) -> #{code => ok, metadata => Trailers};
terminal_status({error, Status}) -> Status.

-doc """
Ends the requests of a client-streaming or bidirectional call. A
call that sent request datagrams announces how many first.
""".
-spec close_send(call()) -> ok | {error, trevrpc_status:status()}.
close_send(#client_call{resource = Resource} = Call) ->
    case progress(Call) of
        #progress{send_closed = true} ->
            ok;
        #progress{'end' = more} = Progress ->
            put_progress(Call, Progress#progress{send_closed = true}),
            trevrpc_nif:stream_finish(Resource);
        #progress{'end' = End} ->
            {error, terminal_status(End)}
    end.

-doc """
Ends the requests of a client-streaming call and returns its
response, once the server ended the call with OK after exactly one.
""".
-spec close_and_recv(call()) -> {ok, term()} | {error, trevrpc_status:status()}.
close_and_recv(#client_call{kind = client_streaming} = Call) ->
    _ = close_send(Call),
    case recv(Call) of
        {ok, Message} ->
            sole_response(Call, Message);
        {eof, _Trailers} ->
            {error, trevrpc_status:new(internal, <<"response carried no message">>)};
        {error, Status} ->
            {error, Status}
    end;
close_and_recv(_Call) ->
    erlang:error(badarg).

%% `Message`, if the call ends with OK right after it.
sole_response(Call, Message) ->
    case next(Call) of
        {eof, _Trailers} ->
            {ok, Message};
        {ok, _Extra, _Timing} ->
            ok = cancel(Call),
            {error, trevrpc_status:new(internal, <<"response carried more than one message">>)};
        {error, Status} ->
            {error, Status}
    end.

-doc """
Reads the next response message, decoded with the call's codec if
it has one. `{eof, Trailers}` ends a call with an OK status and its
trailing metadata; `{error, Status}` ends it with any other.
""".
-spec recv(call()) -> {ok, term()} | terminal().
recv(Call) ->
    case next(Call) of
        {ok, Message, _Timing} -> {ok, Message};
        End -> End
    end.

-doc """
Reads the next response message as `recv/1` does, waiting
for it at most `Timeout` milliseconds: `timeout` means none arrived in
time, and the call goes on. The call's deadline still ends it, as does its
`stream_idle_timeout`, towards which these waits add up.
""".
-spec recv(call(), timeout()) -> {ok, term()} | terminal() | timeout.
recv(Call, Timeout) ->
    case next(Call, Timeout) of
        {ok, Message, _Timing} -> {ok, Message};
        Other -> Other
    end.

-doc """
Reads the next response message as `recv/1` does, with when it arrived:
`{ok, Message, Timing}`, where `Timing` is a `t:trevrpc_arrival:timing/0` for a
call started with the `message_timing` option, and `none` for any other. The
other results are those of `recv/1`.
""".
-spec recv_timed(call()) -> {ok, term(), trevrpc_arrival:timing() | none} | terminal().
recv_timed(Call) ->
    next(Call).

-doc """
Reads the next response message as `recv_timed/1` does, waiting for it at
most `Timeout` milliseconds, as `recv/2` does.
""".
-spec recv_timed(call(), timeout()) ->
    {ok, term(), trevrpc_arrival:timing() | none} | terminal() | timeout.
recv_timed(Call, Timeout) ->
    next(Call, Timeout).

next(Call) ->
    case next(Call, infinity) of
        timeout -> next(Call);
        Next -> Next
    end.

next(Call, Timeout) ->
    case progress(Call) of
        #progress{messages = [{Message, Timing} | Rest]} = Progress ->
            put_progress(Call, Progress#progress{messages = Rest}),
            case decode(Call#client_call.codec, Message) of
                {ok, Decoded} ->
                    {ok, Decoded, Timing};
                Error ->
                    ok = cancel(Call),
                    Error
            end;
        #progress{messages = [Message | Rest]} = Progress ->
            put_progress(Call, Progress#progress{messages = Rest}),
            case decode(Call#client_call.codec, Message) of
                {ok, Decoded} ->
                    {ok, Decoded, none};
                Error ->
                    ok = cancel(Call),
                    Error
            end;
        #progress{'end' = more} = Progress ->
            Deadline =
                case Timeout of
                    infinity -> infinity;
                    _ -> erlang:monotonic_time(millisecond) + Timeout
                end,
            case read(Call, Progress, Timeout) of
                timeout -> timeout;
                ok when Deadline =:= infinity -> next(Call, infinity);
                ok -> next(Call, max(0, Deadline - erlang:monotonic_time(millisecond)))
            end;
        #progress{'end' = End} ->
            done(Call),
            End
    end.

%% Waits for what arrives next, and takes it. The runtime reads ahead of the
%% process, so of a call with an idle timeout, which counts only while the
%% process waits, it has to know when that is: from when nothing is there until
%% the next part of the response goes to the process, or the process gives up.
read(Call, #progress{taken = undefined} = Progress, Timeout) ->
    take(Call, Progress, Timeout);
read(#client_call{resource = Resource} = Call, #progress{taken = Taken} = Progress, Timeout) ->
    case take(Call, Progress, 0) of
        timeout when Timeout =/= 0 ->
            ok = trevrpc_nif:stream_await(Resource, Taken + 1),
            case take(Call, Progress, Timeout) of
                ok ->
                    ok;
                timeout ->
                    ok = trevrpc_nif:stream_unawait(Resource),
                    timeout
            end;
        Result ->
            Result
    end.

%% Takes what arrives within `Timeout`.
take(#client_call{resource = Resource, id = Id} = Call, Progress, Timeout) ->
    receive
        {trevrpc, Id, headers, Headers} ->
            Taken = taken(Progress, [Headers]),
            put_progress(Call, Progress#progress{headers = Headers, taken = Taken});
        {trevrpc, Id, error, Status} ->
            put_progress(Call, Progress#progress{'end' = {error, trevrpc_nif:status(Status)}});
        {trevrpc, Id, Messages, End} ->
            Arrived = Progress#progress{
                messages = arrived(Messages), taken = taken(Progress, Messages)
            },
            put_progress(
                Call,
                case End of
                    more ->
                        ok = trevrpc_nif:stream_ack(Resource),
                        without_headers(Arrived);
                    {eof, Trailers} ->
                        without_headers(Arrived#progress{'end' = {eof, Trailers}});
                    {error, Status} when Messages =:= [] ->
                        Arrived#progress{'end' = {error, trevrpc_nif:status(Status)}};
                    {error, Status} ->
                        without_headers(Arrived#progress{
                            'end' = {error, trevrpc_nif:status(Status)}
                        })
                end
            )
    after Timeout ->
        timeout
    end.

%% How many parts of the response arrived, with `Parts`.
taken(#progress{taken = undefined}, _Parts) -> undefined;
taken(#progress{taken = Taken}, Parts) -> Taken + length(Parts).

%% Only a call that records when its messages arrive gets them with that.
arrived([Entry | _] = Entries) when is_tuple(Entry) -> trevrpc_arrival:times(Entries);
arrived(Messages) -> Messages.

%% A message, or a clean end, without headers before it says there are none.
without_headers(#progress{headers = undefined} = Progress) -> Progress#progress{headers = #{}};
without_headers(Progress) -> Progress.

-doc """
The response headers, reading as far as needed: up to the HEADERS
frame, or the first message or the status, after which they are empty.
""".
-spec headers(call()) -> {ok, trevrpc_metadata:metadata()} | {error, trevrpc_status:status()}.
headers(Call) ->
    case progress(Call) of
        #progress{headers = undefined, 'end' = more} = Progress ->
            ok = read(Call, Progress, infinity),
            headers(Call);
        #progress{headers = undefined, 'end' = {error, Status}} ->
            {error, Status};
        #progress{headers = Headers} ->
            {ok, Headers}
    end.

-doc """
Abandons the request messages that are still being written on
message streams, which a newer request makes worthless, such as a fresh
snapshot of state or the next video frame: each message stream of the
request direction that has not been written to its end yet is reset (QUIC
`RESET_STREAM`, code 1), so the server drops its message, and does not
count towards the STREAM_COUNT that ends the requests. That is the
requests `send/2` handed over while the connection had no room for
another stream, or no stream credit, or while the server had not
acknowledged the streams before them, which are more than two congestion
windows, unless the connection had sent everything it was given; a stream the connection took, its FIN included, is not reset, even
before the server acknowledged it, so its message still arrives. It affects only the requests already put on message
streams, never those sent afterwards (but see `{before_group, Group}` in
`supersede/2`), and does nothing where the call has
no message streams: when its `delivery` does not make the requests
`droppable` or `unreliable`, before the server's ANSWER accepted them, on
connections other than native QUIC, and on servers without them. Raises
`badarg` on a call that does not stream requests. `supersede/2` abandons
only the requests that tags select.
""".
-spec supersede(call()) -> ok.
supersede(Call) ->
    supersede(Call, []).

-doc """
`supersede/1` for only the request messages that `Filters` select by the tags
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
  when the call superseded, such as those a datagram that failed was to carry or that the application
  holds in a buffer of its own,
  do not go out after it either, and neither do those sent later. The send
  of a dropped message succeeds, as one that went out. Requests that went in
  a datagram, or on the call's stream, are never dropped. A call that supersedes
  by group should therefore tag every message: an untagged one is group 0,
  which any `before_group` above 0 drops.
- `{from_layer, Layer}` (0 to 255) selects the messages whose layer is `Layer`
  or higher, in every group: it sheds the messages that fewer others depend on
  and keeps the lower layers, such as the base layer of a video, decodable.
  `{from_layer, 0}` selects every message.

An empty list of filters selects every message, as `supersede/1` does. Raises
`badarg` for a filter that is none of these, and on a call that does not stream
requests. Like `supersede/1`, it affects only the requests already put on
message streams, except that `before_group` also drops the requests of the
older groups that the call takes afterwards, as above.
""".
-spec supersede(call(), [trevrpc_message_options:filter()]) -> ok.
supersede(#client_call{kind = Kind, resource = Resource} = Call, Filters) when
    Kind =:= client_streaming; Kind =:= bidirectional_streaming
->
    Selected = trevrpc_message_options:filters(Filters),
    #progress{} = progress(Call),
    trevrpc_nif:stream_supersede(Resource, Selected);
supersede(_Call, _Filters) ->
    erlang:error(badarg).

-doc """
Changes the priority of the running call (see `m:trevrpc_priority`),
which its `priority` option set when it started: `Spec` is read as that
option is, and raises `badarg` when it is not a
`t:trevrpc_priority:spec/0`. The call's stream and the request message
streams it opens from now on take the new priority, as those it is
still writing do, and a PRIORITY_UPDATE frame on the stream carries it
to the server, in order with the requests, which schedules the response
stream by it from when it reads it. The latest change wins.

A server-streaming call started with `priority_updates => true` can be
changed until its response ends: it holds back the end of its request
stream for that, and sends it once it read the STATUS. One started
without it ended its request stream with its message, so this does
nothing for it. A client-streaming or bidirectional call can be changed
until `close_send/1`, with no option. Afterwards, and once the call
ended, it does nothing. It never waits for the connection: an update the
send queue has no room for waits, replaced by any later one, for the
call's next write, or its next read. Updates are advisory: a server may
ignore them. On connections where the server's HTTP stack schedules the
response stream, which no channel uses, nothing is sent: a
server-streaming call ends its requests with its message there, with the
option too, and a client-streaming or bidirectional call changes only
its own streams.
""".
-spec set_priority(call(), trevrpc_priority:spec()) -> ok.
set_priority(#client_call{resource = Resource} = Call, Spec) ->
    ok = owned(Call),
    case trevrpc_nif:encode_priority(Spec) of
        {ok, Priority} -> trevrpc_nif:stream_set_priority(Resource, Priority);
        error -> erlang:error(badarg)
    end.

-doc """
Cancels the call: resets the request side and stops reading the
response.
""".
-spec cancel(call()) -> ok.
cancel(#client_call{resource = Resource} = Call) ->
    ok = owned(Call),
    ok = trevrpc_nif:cancel_call(Resource),
    done(Call).

%% Only the process that started a call gets its messages.
owned(#client_call{owner = Owner}) when Owner =:= self() -> ok;
owned(_Call) -> erlang:error(not_owner).

%% Forgets a call that ended, and its messages that nobody read.
done(#client_call{id = Id}) ->
    _ = erase({?MODULE, Id}),
    flush(Id).

flush(Id) ->
    receive
        {trevrpc, Id, _} -> flush(Id);
        {trevrpc, Id, _, _} -> flush(Id)
    after 0 -> ok
    end.

progress(#client_call{id = Id} = Call) ->
    ok = owned(Call),
    case get({?MODULE, Id}) of
        #progress{} = Progress -> Progress;
        undefined -> erlang:error(call_finished)
    end.

put_progress(#client_call{id = Id}, Progress) ->
    put({?MODULE, Id}, Progress),
    ok.
