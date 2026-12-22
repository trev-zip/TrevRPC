%% A limit that many processes share: a server's connections, its requests
%% in flight, and the memory of a server's or channel's stream compression.
%%
%% `reserve/2` takes from it in one step, so concurrent processes together
%% never hold more than the limit, and one that finds no room changes
%% nothing: it never makes another see the limit as reached.
-module(trevrpc_budget).
-moduledoc false.

-export([new/1, reserve/2, has_room/2, release/2]).

-export_type([budget/0]).

%% What is left.
-opaque budget() :: atomics:atomics_ref().

-doc "A budget of `Size`, or `undefined` for zero, which has no room.".
-spec new(non_neg_integer()) -> budget() | undefined.
new(0) ->
    undefined;
new(Size) when is_integer(Size), Size > 0 ->
    Budget = atomics:new(1, [{signed, true}]),
    atomics:put(Budget, 1, Size),
    Budget.

-doc "Takes `Cost` from `Budget`, if it has that much left.".
-spec reserve(budget() | undefined, non_neg_integer()) -> boolean().
reserve(undefined, _Cost) ->
    false;
reserve(Budget, Cost) ->
    reserve(Budget, Cost, atomics:get(Budget, 1)).

reserve(_Budget, Cost, Available) when Available < Cost ->
    false;
reserve(Budget, Cost, Available) ->
    case atomics:compare_exchange(Budget, 1, Available, Available - Cost) of
        ok -> true;
        Now -> reserve(Budget, Cost, Now)
    end.

-doc "Whether `Budget` has `Cost` left now, without taking it.".
-spec has_room(budget() | undefined, non_neg_integer()) -> boolean().
has_room(undefined, _Cost) -> false;
has_room(Budget, Cost) -> atomics:get(Budget, 1) >= Cost.

-doc "Gives `Cost` back to `Budget`.".
-spec release(budget() | undefined, non_neg_integer()) -> ok.
release(undefined, _Cost) ->
    ok;
release(_Budget, 0) ->
    ok;
release(Budget, Cost) ->
    atomics:add(Budget, 1, Cost).
