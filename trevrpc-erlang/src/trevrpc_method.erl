-module(trevrpc_method).
-moduledoc """
What a method is, from its schema: its kind, how its messages travel and how
they may be compressed, in the forms that routes and calls take them, and as
the runtime does.
""".

-export([kind/1, from_kind/1, names/1, check_delivery/1, modes/3, types/1]).

-export_type([kind/0, delivery/0, deliveries/0]).

-type kind() :: unary | client_streaming | server_streaming | bidirectional_streaming.

%% How a direction's messages travel, as the method's `trevrpc.method`
%% schema option says (the Delivery section of the wire format): `reliable`
%% in order on the call's stream, `droppable` each on a unidirectional stream
%% of its own (a message stream), and `unreliable` in a datagram when it fits,
%% and else on a message stream. Neither `droppable` nor `unreliable`
%% directions are stream-compressed: their messages are compressed one by one
%% instead.
-type delivery() :: reliable | droppable | unreliable.

%% The `delivery` option of a method: how each direction's messages travel,
%% `reliable` for a direction it does not name. `requests` applies to
%% client-streaming and bidirectional methods and `responses` to
%% server-streaming and bidirectional ones; a setting for a direction that
%% does not stream has no effect.
-type deliveries() :: #{requests => delivery(), responses => delivery()}.

-doc false.
-spec kind(kind()) -> 0..3.
kind(unary) -> 0;
kind(client_streaming) -> 1;
kind(server_streaming) -> 2;
kind(bidirectional_streaming) -> 3.

-doc false.
-spec from_kind(0..3) -> kind().
from_kind(0) -> unary;
from_kind(1) -> client_streaming;
from_kind(2) -> server_streaming;
from_kind(3) -> bidirectional_streaming.

-doc "The service and the method that a path (`/package.Service/Method`) names.".
-spec names(binary()) -> {binary(), binary()}.
names(<<$/, Path/binary>>) ->
    case binary:split(Path, <<"/">>) of
        [Service, Name] -> {Service, Name};
        _ -> {<<>>, <<>>}
    end;
names(_Method) ->
    {<<>>, <<>>}.

-doc false.
-spec check_delivery(term()) -> ok | error.
check_delivery(#{} = Delivery) ->
    Valid = fun(Key, Value) ->
        lists:member(Key, [requests, responses]) andalso
            lists:member(Value, [reliable, droppable, unreliable])
    end,
    case lists:all(fun({Key, Value}) -> Valid(Key, Value) end, maps:to_list(Delivery)) of
        true -> ok;
        false -> error
    end;
check_delivery(_) ->
    error.

%% How a method's messages travel, as the bits of `server::modes` in
%% trevrpc-rust/crates/trevrpc-nif.
-doc false.
-spec modes(trevrpc_compression:directions(), deliveries(), [
    early_data | priority_updates | message_timing
]) -> non_neg_integer().
modes(none, Delivery, []) when Delivery =:= #{} ->
    0;
modes(Compression, Delivery, Flags) ->
    {Requests, Responses} = trevrpc_compression:directions(Compression),
    lists:foldl(
        fun(Flag, Bits) -> Bits bor flag(Flag) end,
        compressed(Requests) bor (compressed(Responses) bsl 1) bor
            delivered(maps:get(requests, Delivery, reliable)) bor
            (delivered(maps:get(responses, Delivery, reliable)) bsl 1),
        Flags
    ).

compressed(none) -> 0;
compressed(message) -> 1;
compressed(stream) -> 1 bor (1 bsl 2).

delivered(reliable) -> 0;
delivered(droppable) -> 1 bsl 4;
delivered(unreliable) -> 1 bsl 6.

flag(early_data) -> 1 bsl 8;
flag(priority_updates) -> 1 bsl 9;
flag(message_timing) -> 1 bsl 10.

%% The names of a method's message types, if its options have both.
-doc false.
-spec types(map()) -> {binary(), binary()} | undefined.
types(#{request_type := Request, response_type := Response}) -> {Request, Response};
types(#{}) -> undefined.
