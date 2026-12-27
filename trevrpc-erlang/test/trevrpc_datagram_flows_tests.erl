%% The datagram flows of a connection, with the test process as every
%% call's reader and the clock passed in.
-module(trevrpc_datagram_flows_tests).

-include_lib("eunit/include/eunit.hrl").

-define(F, trevrpc_datagram_flows).

datagram(Flow, Messages) ->
    iolist_to_binary(trevrpc_datagram:encode_messages(Flow, Messages)).

%% A datagram of `Flow` whose frame runs past its end.
malformed(Flow) ->
    iolist_to_binary([qmux_varint:encode(Flow), 0, 5, "ab"]).

reg(Flow, Flows) ->
    reg(Flow, true, Flows).

reg(Flow, Receives, Flows) ->
    Ref = make_ref(),
    Credit = ?F:credit(),
    {ok, Registered} = ?F:register(Flow, self(), Ref, Credit, Receives, Flows),
    {Ref, Credit, Registered}.

%% The datagrams the test process got for `Ref`, as lists of messages.
received(Ref) ->
    receive
        {trevrpc_stream, Ref, {datagram, Messages, _Bytes}} ->
            [[Payload || {message, Payload} <- Messages] | received(Ref)]
    after 0 -> []
    end.

%% Whether the reader of `Ref` heard that the datagrams it waits for came.
arrived(Ref) ->
    receive
        {trevrpc_stream, Ref, datagrams_arrived} -> true
    after 0 -> false
    end.

client_allocates_from_one_test() ->
    Flows0 = ?F:new(client, 0),
    {1, _, Flows1} = ?F:allocate(self(), make_ref(), true, Flows0),
    {2, _, Flows2} = ?F:allocate(self(), make_ref(), true, Flows1),
    ?assert(?F:in_use(1, Flows2)),
    ?assertNot(?F:in_use(3, Flows2)).

registered_flow_gets_its_datagrams_test() ->
    {Ref, _Credit, Flows} = reg(5, ?F:new(server, 8)),
    Next = ?F:dispatch(datagram(5, [<<"a">>, <<"b">>]), 0, Flows),
    ?assertEqual([[<<"a">>, <<"b">>]], received(Ref)),
    %% Datagrams of no flow, or of flow 0, are dropped.
    _ = ?F:dispatch(<<>>, 0, ?F:dispatch(datagram(0, [<<"c">>]), 0, Next)),
    ?assertEqual([], received(Ref)).

flow_in_use_test() ->
    {_Ref, _Credit, Flows} = reg(5, ?F:new(server, 8)),
    ?assertEqual(in_use, ?F:register(5, self(), make_ref(), ?F:credit(), true, Flows)).

held_until_registered_test() ->
    Flows = ?F:dispatch(datagram(7, [<<"early">>]), 0, ?F:new(server, 8)),
    {Ref, _Credit, _} = reg(7, Flows),
    ?assertEqual([[<<"early">>]], received(Ref)),
    trevrpc_test_support:flush().

held_datagrams_expire_test() ->
    Held = ?F:dispatch(datagram(7, [<<"early">>]), 0, ?F:new(server, 8)),
    {Ref, _Credit, _} = reg(7, ?F:expire(500, Held)),
    ?assertEqual([], received(Ref)),
    %% One that has not waited long enough stays.
    {Kept, _Credit2, _} = reg(7, ?F:expire(499, Held)),
    ?assertEqual([[<<"early">>]], received(Kept)),
    trevrpc_test_support:flush().

%% At most 64 datagrams are held; one past it is dropped, but counted on a
%% datagram of its flow that is held.
hold_limit_test() ->
    Full = lists:foldl(
        fun(N, Acc) -> ?F:dispatch(datagram(N, [<<"x">>]), 0, Acc) end,
        ?F:new(server, 8),
        lists:seq(1, 64)
    ),
    Over = ?F:dispatch(datagram(1, [<<"y">>]), 0, ?F:dispatch(datagram(65, [<<"z">>]), 0, Full)),
    {Ref1, _, Flows1} = reg(1, Over),
    ?assertEqual([[<<"x">>]], received(Ref1)),
    Await1 = ?F:await(1, self(), Ref1, 2, Flows1),
    ?assert(arrived(Ref1)),
    {Ref65, _, _} = reg(65, Await1),
    ?assertEqual([], received(Ref65)),
    trevrpc_test_support:flush().

hold_bytes_test() ->
    Big = binary:copy(<<"b">>, 40000),
    Flows = ?F:dispatch(
        datagram(2, [Big]), 0, ?F:dispatch(datagram(1, [Big]), 0, ?F:new(server, 8))
    ),
    {Ref1, _, Registered} = reg(1, Flows),
    ?assertEqual([[Big]], received(Ref1)),
    {Ref2, _, _} = reg(2, Registered),
    ?assertEqual([], received(Ref2)),
    trevrpc_test_support:flush().

%% A server drops the late datagrams of a flow that ended, instead of
%% holding them.
ended_flows_test() ->
    {_Ref, _Credit, Flows} = reg(3, ?F:new(server, 1)),
    Ended = ?F:release(3, Flows),
    Late = ?F:dispatch(datagram(3, [<<"late">>]), 0, Ended),
    {Again, _, Registered} = reg(3, Late),
    ?assertEqual([], received(Again)),
    %% It remembers one ended flow here: a second pushes the first out.
    Evicted = ?F:release(4, ?F:release(3, Registered)),
    {Held, _, _} = reg(3, ?F:dispatch(datagram(3, [<<"held">>]), 0, Evicted)),
    ?assertEqual([[<<"held">>]], received(Held)),
    trevrpc_test_support:flush().

%% A malformed datagram delivers nothing, but counts.
malformed_counts_test() ->
    {Ref, _Credit, Flows} = reg(5, ?F:new(server, 8)),
    Next = ?F:dispatch(malformed(5), 0, Flows),
    ?assertEqual([], received(Ref)),
    _ = ?F:await(5, self(), Ref, 1, Next),
    ?assert(arrived(Ref)),
    %% Held too, as a count.
    {Held, _, Claimed} = reg(6, ?F:dispatch(malformed(6), 0, ?F:new(server, 8))),
    _ = ?F:await(6, self(), Held, 1, Claimed),
    ?assert(arrived(Held)).

await_test() ->
    {Ref, _Credit, Flows} = reg(5, ?F:new(server, 8)),
    One = ?F:dispatch(datagram(5, [<<"a">>]), 0, Flows),
    Waiting = ?F:await(5, self(), Ref, 2, One),
    ?assertNot(arrived(Ref)),
    _ = ?F:dispatch(datagram(5, [<<"b">>]), 0, Waiting),
    ?assert(arrived(Ref)),
    %% A flow that is gone has nothing more coming.
    Gone = make_ref(),
    _ = ?F:await(9, self(), Gone, 1, Flows),
    ?assert(arrived(Gone)),
    trevrpc_test_support:flush().

%% The credit bounds what a reader that falls behind gets: 128 messages.
credit_test() ->
    {Ref, Credit, Flows} = reg(5, ?F:new(server, 8)),
    Sent = lists:foldl(
        fun(_, Acc) -> ?F:dispatch(datagram(5, [<<"m">>]), 0, Acc) end, Flows, lists:seq(1, 130)
    ),
    ?assertEqual(128, length(received(Ref))),
    %% Taking messages makes room.
    ok = ?F:take(Credit, 1, 1),
    Room = ?F:dispatch(datagram(5, [<<"m">>]), 0, Sent),
    ?assertEqual(1, length(received(Ref))),
    %% A closed credit gets nothing more.
    ok = ?F:take(Credit, 128, 128),
    ok = ?F:close(Credit),
    _ = ?F:dispatch(datagram(5, [<<"m">>]), 0, Room),
    ?assertEqual([], received(Ref)).

%% A flow's credit counts compressed messages at the size they decompress to,
%% whether they came in one datagram or in several: 64 KiB of them wait at
%% once, or a single larger one.
compressed_credit_test() ->
    Config = trevrpc_zstd:plain(),
    Zstd = fun(Size) ->
        {ok, Payload} = trevrpc_zstd:compress(Config, 0, binary:copy(<<"z">>, Size)),
        {zstd_message, Payload}
    end,
    {Ref, Credit, Flows} = reg(5, ?F:new(server, 8)),
    Quarter = Zstd(16384),
    Next = ?F:dispatch(frames(5, [Quarter || _ <- lists:seq(1, 6)]), 0, Flows),
    Unopened = {without_room, {[0], 16384}},
    ?assertEqual([{[Unopened, Quarter, Quarter, Quarter, Quarter], 65536}], queued(Ref)),
    Full = ?F:dispatch(frames(5, [{message, <<"m">>}]), 0, Next),
    ?assertEqual([], queued(Ref)),
    ok = ?F:take(Credit, 5, 65536),
    %% A message larger than the queue goes alone, and the smaller ones of its
    %% datagram find no room.
    Large = Zstd(1 bsl 20),
    Room = ?F:dispatch(frames(5, [Large, Quarter, Large]), 0, Full),
    ?assertEqual([{[{without_room, {[0], 1 bsl 20}}, Large], 65536}], queued(Ref)),
    ok = ?F:take(Credit, 2, 65536),
    %% A message that finds no room is not decompressed, so one whose body is
    %% corrupt, behind a header that is not, leaves the others alone.
    Corrupt =
        {zstd_message, <<2:2, 1:1, 0:5, 16384:32/little, ((3 bsl 3) bor 5):24/little, 0, 0, 0>>},
    ?assertMatch({ok, 0, 16384}, trevrpc_zstd:parse_header(element(2, Corrupt))),
    ?assertMatch(drop, trevrpc_datagram:messages([Corrupt], Config, all, 1 bsl 20)),
    Whole = [{message, binary:copy(<<"w">>, 60000)}],
    Room1 = ?F:dispatch(frames(5, Whole ++ [Corrupt]), 0, Room),
    [{Delivered, 60000}] = queued(Ref),
    ?assertEqual([Unopened | Whole], Delivered),
    ?assertMatch({ok, [{_, raw}]}, trevrpc_datagram:messages(Delivered, Config, all, 1 bsl 20)),
    %% The call still drops the datagram if the header is reason to: its message
    %% is larger than a frame may be, or its dictionary is not accepted.
    ?assertEqual(drop, trevrpc_datagram:messages(Delivered, Config, [], 1 bsl 20)),
    ?assertEqual(drop, trevrpc_datagram:messages(Delivered, Config, none, 1 bsl 20)),
    ?assertEqual(
        drop,
        trevrpc_datagram:messages(
            [{without_room, {[0], 1001}}, {message, <<"m">>}], Config, all, 1000
        )
    ),
    ok = ?F:take(Credit, 2, 60000),
    %% One without a declared size drops its datagram.
    Last = ?F:dispatch(frames(5, [{message, <<"a">>}, {zstd_message, <<0, 0>>}]), 0, Room1),
    ?assertEqual([], queued(Ref)),
    _ = ?F:dispatch(frames(5, [{message, <<"b">>}]), 0, Last),
    ?assertEqual([{[{message, <<"b">>}], 1}], queued(Ref)).

%% A call that reads when its messages arrived gets what it has to check of the
%% messages without room as any other call does.
timed_without_room_test() ->
    Credit = ?F:credit(),
    Stream = trevrpc_stream:datagrams(
        Credit,
        trevrpc_stream:new({qmux, self()}, 0, make_ref(), self(), trevrpc_frame:reader(1024))
    ),
    Unopened = {without_room, {[1], 5}},
    Read = trevrpc_stream:event({datagram, [Unopened, {message, <<"m">>}], 1, 0}, Stream),
    ?assertMatch(
        {datagram, [Unopened, {message, <<"m">>, _Arrival}], _}, trevrpc_stream:next_frame(Read, 0)
    ).

frames(Flow, Messages) ->
    iolist_to_binary(
        trevrpc_datagram:encode(Flow, [
            trevrpc_frame:encode(Type, Payload)
         || {Type, Payload} <- Messages
        ])
    ).

%% The datagrams the test process got for `Ref`, with what they count.
queued(Ref) ->
    receive
        {trevrpc_stream, Ref, {datagram, Messages, Bytes}} -> [{Messages, Bytes} | queued(Ref)]
    after 0 -> []
    end.

%% A call that reads no stream in the direction only counts its datagrams.
not_receiving_test() ->
    {Ref, _Credit, Flows} = reg(5, false, ?F:new(server, 8)),
    Next = ?F:dispatch(datagram(5, [<<"a">>]), 0, Flows),
    ?assertEqual([], received(Ref)),
    _ = ?F:await(5, self(), Ref, 1, Next),
    ?assert(arrived(Ref)).

%% A client holds nothing: its calls register before the server sends.
client_holds_nothing_test() ->
    Flows = ?F:dispatch(datagram(1, [<<"a">>]), 0, ?F:new(client, 0)),
    {Ref, _Credit, _} = reg(1, Flows),
    ?assertEqual([], received(Ref)).

%% A call that reads message streams makes its flow's streams its own, until
%% it ends them; the others' are stopped.
message_streams_test() ->
    Ref = make_ref(),
    Credit = ?F:credit(),
    {ok, Flows} = ?F:register(5, self(), Ref, Credit, true, true, ?F:new(server, 8)),
    ?assertEqual({ok, self(), Ref, false, Credit}, ?F:message_streams(5, Flows)),
    ?assertEqual(error, ?F:message_streams(6, Flows)),
    %% They end apart from the datagrams, which are still read.
    ok = ?F:close_streams(Credit),
    ?assertEqual(error, ?F:message_streams(5, Flows)),
    Next = ?F:dispatch(datagram(5, [<<"d">>]), 0, Flows),
    ?assertEqual([[<<"d">>]], received(Ref)),
    ?assertEqual(error, ?F:message_streams(5, ?F:release(5, Next))).

a_call_without_message_streams_has_none_test() ->
    {_Ref, _Credit, Flows} = reg(5, ?F:new(server, 8)),
    ?assertEqual(error, ?F:message_streams(5, Flows)),
    {Flow, _Credit2, Allocated} = ?F:allocate(self(), make_ref(), true, true, ?F:new(client, 0)),
    ?assertMatch({ok, _, _, false, _}, ?F:message_streams(Flow, Allocated)),
    {Other, _, Plain} = ?F:allocate(self(), make_ref(), true, ?F:new(client, 0)),
    ?assertEqual(error, ?F:message_streams(Other, Plain)).

%% A call that reads when its datagrams and message streams arrived gets a
%% time with each datagram, which it sends from the connection's process, and
%% its streams are marked as timed.
a_timed_flow_stamps_its_datagrams_test() ->
    Ref = make_ref(),
    {ok, Flows} = ?F:register(5, self(), Ref, ?F:credit(), true, true, true, ?F:new(client, 0)),
    ?assertMatch({ok, _, Ref, true, _}, ?F:message_streams(5, Flows)),
    Before = erlang:monotonic_time(microsecond),
    _ = ?F:dispatch(datagram(5, [<<"a">>, <<"b">>]), 0, Flows),
    After = erlang:monotonic_time(microsecond),
    receive
        {trevrpc_stream, Ref, {datagram, Messages, Bytes, At}} ->
            ?assertEqual([{message, <<"a">>}, {message, <<"b">>}], Messages),
            ?assertEqual(2, Bytes),
            ?assert(Before =< At),
            ?assert(At =< After)
    after 0 -> erlang:error(no_datagram)
    end,
    %% A call that does not read them gets none.
    {Plain, _, Untimed} = reg(6, ?F:new(client, 0)),
    _ = ?F:dispatch(datagram(6, [<<"c">>]), 0, Untimed),
    ?assertEqual([[<<"c">>]], received(Plain)).
