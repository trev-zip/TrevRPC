-module(trevrpc_bench_baseline_json).
-moduledoc """
The JSON API of the REST transports (see bench/baseline/README.md's REST),
as both ends encode and decode it with OTP's `json`: an `EchoRequest` is
`{"message":…}` or `{"records":[…]}`, with `"count"` for a server stream,
and an `EchoResponse` `{"message":…,"index":…}`, with the request's records
when it has any.

Both ends decode records into `trevrpc_bench_baseline_payload:log_record()`
maps, checking each field's type, as a REST service decodes its data into
its own types rather than passing the decoder's maps along.
""".

-export([encode_request/1, decode_request/1, encode_response/3, decode_response/1]).

-export_type([request/0, response/0]).

-type log_record() :: trevrpc_bench_baseline_payload:log_record().

%% A decoded request: what a missing field leaves is its zero value.
-type request() :: #{
    message := binary(),
    count := non_neg_integer(),
    records := [log_record()]
}.

%% A decoded response.
-type response() :: #{
    message := binary(),
    index := non_neg_integer(),
    records := [log_record()]
}.

-doc "The body of a request carrying `Fields`, and `count` when it has one.".
-spec encode_request(#{message => binary(), records => [log_record()], count => pos_integer()}) ->
    iodata().
encode_request(Fields) ->
    json:encode(Fields).

-doc "The request a body carries, or why it is not one.".
-spec decode_request(binary()) -> {ok, request()} | {error, term()}.
decode_request(Body) ->
    decode(Body, fun(Object) ->
        #{
            message => field(Object, <<"message">>, binary, <<>>),
            count => field(Object, <<"count">>, integer, 0),
            records => records(Object)
        }
    end).

-doc """
A response line: `Message`, `Index`, and `Records` when there are any, as
one JSON object and a newline.
""".
-spec encode_response(binary(), non_neg_integer(), [log_record()]) -> iodata().
encode_response(Message, Index, []) ->
    [json:encode(#{message => Message, index => Index}), $\n];
encode_response(Message, Index, Records) ->
    [json:encode(#{message => Message, index => Index, records => Records}), $\n].

-doc "The response a body or a line carries, or why it is not one.".
-spec decode_response(binary()) -> {ok, response()} | {error, term()}.
decode_response(Body) ->
    decode(Body, fun(Object) ->
        #{
            message => field(Object, <<"message">>, binary, <<>>),
            index => field(Object, <<"index">>, integer, 0),
            records => records(Object)
        }
    end).

%% Both json:decode/1 and Typed, which checks the fields, fail with an error.
decode(Body, Typed) ->
    try
        case json:decode(Body) of
            Object when is_map(Object) -> {ok, Typed(Object)};
            Other -> {error, {not_an_object, Other}}
        end
    catch
        error:Reason -> {error, Reason}
    end.

field(Object, Key, Type, Default) ->
    case Object of
        #{Key := Value} when Type =:= binary, is_binary(Value) -> Value;
        #{Key := Value} when Type =:= integer, is_integer(Value), Value >= 0 -> Value;
        #{Key := Value} -> error({bad_field, Key, Value});
        #{} -> Default
    end.

records(#{<<"records">> := Records}) when is_list(Records) ->
    [record(Record) || Record <- Records];
records(#{<<"records">> := Other}) ->
    error({bad_field, <<"records">>, Other});
records(#{}) ->
    [].

record(#{
    <<"ts">> := Ts,
    <<"service">> := Service,
    <<"region">> := Region,
    <<"method">> := Method,
    <<"route">> := Route,
    <<"status">> := Status,
    <<"latency_ms">> := Latency,
    <<"trace">> := Trace,
    <<"user">> := User
}) when
    is_integer(Ts),
    Ts >= 0,
    is_binary(Service),
    is_binary(Region),
    is_binary(Method),
    is_binary(Route),
    is_integer(Status),
    Status >= 0,
    is_integer(Latency),
    Latency >= 0,
    is_binary(Trace),
    is_integer(User),
    User >= 0
->
    #{
        ts => Ts,
        service => Service,
        region => Region,
        method => Method,
        route => Route,
        status => Status,
        latency_ms => Latency,
        trace => Trace,
        user => User
    };
record(Other) ->
    error({bad_record, Other}).
