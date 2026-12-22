-module(trevrpc_budget_tests).

-include_lib("eunit/include/eunit.hrl").

reserve_and_release_test() ->
    ?assertEqual(undefined, trevrpc_budget:new(0)),
    ?assertNot(trevrpc_budget:reserve(undefined, 1)),
    ?assertNot(trevrpc_budget:has_room(undefined, 1)),
    Budget = trevrpc_budget:new(1000),
    ?assert(trevrpc_budget:reserve(Budget, 600)),
    ?assertNot(trevrpc_budget:reserve(Budget, 600)),
    ?assertNot(trevrpc_budget:has_room(Budget, 600)),
    ok = trevrpc_budget:release(Budget, 600),
    ?assert(trevrpc_budget:reserve(Budget, 1000)),
    ?assertNot(trevrpc_budget:reserve(Budget, 1)).

%% Processes that reserve one at the same moment get what there is: no more,
%% and no less because of one that was refused.
concurrent_reserves_test() ->
    Budget = trevrpc_budget:new(4),
    Reserved = together(32, fun() -> trevrpc_budget:reserve(Budget, 1) end),
    ?assertEqual(4, length([true || true <- Reserved])).

%% Processes that take turns holding one never hold more than there is
%% between them, and all of it is there once they are done.
concurrent_holders_test() ->
    Budget = trevrpc_budget:new(4),
    Held = atomics:new(1, []),
    Most = together(32, fun() -> hold(5000, Budget, Held, 0) end),
    ?assert(lists:max(Most) =< 4),
    ?assert(trevrpc_budget:reserve(Budget, 4)).

%% The most that were held at once, as seen by a process that reserves one
%% Times times, and gives it back each time.
hold(0, _Budget, _Held, Most) ->
    Most;
hold(Times, Budget, Held, Most) ->
    case trevrpc_budget:reserve(Budget, 1) of
        true ->
            Now = atomics:add_get(Held, 1, 1),
            ok = atomics:sub(Held, 1, 1),
            ok = trevrpc_budget:release(Budget, 1),
            hold(Times - 1, Budget, Held, max(Most, Now));
        false ->
            hold(Times - 1, Budget, Held, Most)
    end.

%% What Fun returns in each of Count processes that run it at once.
together(Count, Fun) ->
    Self = self(),
    Pids = [
        spawn_link(fun() ->
            receive
                go -> Self ! {self(), Fun()}
            end
        end)
     || _ <- lists:seq(1, Count)
    ],
    _ = [Pid ! go || Pid <- Pids],
    [
        receive
            {Pid, Result} -> Result
        end
     || Pid <- Pids
    ].
