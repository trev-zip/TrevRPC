-module(trevrpc_arrival).
-moduledoc """
When a received response message arrived, for calls that opted in with
the `message_timing` option (see `m:trevrpc_client`).
""".

-export([times/1]).

-export_type([timing/0, entry/0]).

-type timing() :: #{
    first_byte_at := integer(),
    last_byte_at := integer(),
    wire_size := pos_integer(),
    later_bytes := non_neg_integer()
}.

%% A message as the runtime gives it: on its own, or with when the reads that
%% brought the first and the last byte of its frame returned, on the runtime's
%% clock, the size of the frame, and how much of it came after the first read.
-type entry() :: binary() | {binary(), integer(), integer(), pos_integer(), non_neg_integer()}.

%% Turns the times of `Entries` into Erlang monotonic time. The runtime's clock
%% and Erlang's run at slightly different rates, so both are read now rather
%% than once.
-doc false.
-spec times([entry()]) -> [{binary(), timing() | none}].
times(Entries) ->
    Offset = erlang:monotonic_time(nanosecond) - trevrpc_nif:now(),
    Micros = fun(Time) -> erlang:convert_time_unit(Time + Offset, nanosecond, microsecond) end,
    [
        case Entry of
            {Message, First, Last, Size, Later} ->
                {Message, #{
                    first_byte_at => Micros(First),
                    last_byte_at => Micros(Last),
                    wire_size => Size,
                    later_bytes => Later
                }};
            Message ->
                {Message, none}
        end
     || Entry <- Entries
    ].
