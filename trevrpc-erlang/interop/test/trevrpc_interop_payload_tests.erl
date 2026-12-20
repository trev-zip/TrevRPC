-module(trevrpc_interop_payload_tests).

-include_lib("eunit/include/eunit.hrl").

%% bench/payload.py's GOLDEN_SHA256: the SHA-256 of the messages of sizes 64,
%% 256, 1024 and 4096, in that order, from worker 0's seed.
-define(GOLDEN, <<"1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98">>).

records_match_the_reference_test() ->
    Payload = trevrpc_interop_payload:new(records, 0, 0),
    {Messages, _} = lists:mapfoldl(
        fun(Size, P) ->
            {Message, Next} = trevrpc_interop_payload:next(P, Size),
            ?assertEqual(Size, byte_size(Message)),
            {Message, Next}
        end,
        Payload,
        [64, 256, 1024, 4096]
    ),
    ?assertEqual(?GOLDEN, binary:encode_hex(crypto:hash(sha256, Messages), lowercase)).

%% bench/payload.py's STRUCTURED_GOLDEN_SHA256: the SHA-256 of the structured
%% messages of the same sizes from worker 0's seed, each written as its
%% records' lines and an empty line.
-define(STRUCTURED_GOLDEN,
    <<"5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c">>
).

structured_matches_the_reference_test() ->
    Payload = trevrpc_interop_payload:new(structured, 0, 0),
    {Messages, _} = lists:mapfoldl(
        fun(Size, P) ->
            {#{records := Records} = Fields, Next} = trevrpc_interop_payload:request(P, Size),
            ?assertEqual([records], maps:keys(Fields)),
            ?assertNotEqual([], Records),
            {[[line(Record) || Record <- Records], $\n], Next}
        end,
        Payload,
        [64, 256, 1024, 4096]
    ),
    ?assertEqual(
        ?STRUCTURED_GOLDEN, binary:encode_hex(crypto:hash(sha256, Messages), lowercase)
    ).

%% A structured message holds as many whole records as fit in its size as
%% text, and at least one.
structured_messages_fit_their_size_test() ->
    Sizes = [0, 1, 64, 256, 1024],
    lists:foldl(
        fun(Size, P) ->
            {#{records := Records}, Next} = trevrpc_interop_payload:request(P, Size),
            Length = lists:sum([iolist_size(line(Record)) || Record <- Records]),
            ?assert(Length =< Size orelse length(Records) =:= 1),
            ?assertEqual(
                {0, length(Records)}, trevrpc_interop_payload:shape(#{records => Records})
            ),
            Next
        end,
        trevrpc_interop_payload:new(structured, 0, 0),
        Sizes
    ).

%% The record as a line of the records text, written from its fields alone.
line(#{
    ts := Ts,
    service := Service,
    region := Region,
    method := Method,
    route := Route,
    status := Status,
    latency_ms := Latency,
    trace := Trace,
    user := User
}) ->
    io_lib:format(
        "{\"ts\":~b,\"service\":\"~s\",\"region\":\"~s\","
        "\"method\":\"~s\",\"route\":\"~s\",\"status\":~b,"
        "\"latency_ms\":~b,\"trace\":\"~s\",\"user\":~b}\n",
        [Ts, Service, Region, Method, Route, Status, Latency, Trace, User]
    ).

%% The mean encoded size of an EchoRequest that carries only the payload,
%% which every protobuf client reports the same: these are the Go client's.
payload_bytes_is_the_encoded_request_test() ->
    ?assertEqual(66.0, trevrpc_interop_payload:payload_bytes(repeat, 64)),
    ?assertEqual(1027.0, trevrpc_interop_payload:payload_bytes(records, 1024)),
    ?assertEqual(96.93, trevrpc_interop_payload:payload_bytes(structured, 64)),
    ?assertEqual(483.07, trevrpc_interop_payload:payload_bytes(structured, 1024)).

echoes_checks_bytes_and_records_test() ->
    Record = #{ts => 1},
    ?assert(trevrpc_interop_payload:echoes({3, 0}, #{message => <<"abc">>, index => 0})),
    ?assert(
        trevrpc_interop_payload:echoes({0, 2}, #{message => <<>>, records => [Record, Record]})
    ),
    ?assertNot(trevrpc_interop_payload:echoes({3, 0}, #{message => <<"ab">>})),
    ?assertNot(trevrpc_interop_payload:echoes({0, 2}, #{message => <<>>, records => [Record]})),
    ?assertNot(trevrpc_interop_payload:echoes({0, 1}, #{message => <<>>})).

payloads_differ_per_worker_and_per_message_test() ->
    {A, First} = trevrpc_interop_payload:next(trevrpc_interop_payload:new(records, 256, 0)),
    {B, _} = trevrpc_interop_payload:next(First),
    {C, _} = trevrpc_interop_payload:next(trevrpc_interop_payload:new(records, 256, 1)),
    ?assertNotEqual(A, B),
    ?assertNotEqual(A, C),
    {D, Second} = trevrpc_interop_payload:request(trevrpc_interop_payload:new(structured, 256, 0)),
    {E, _} = trevrpc_interop_payload:request(Second),
    {F, _} = trevrpc_interop_payload:request(trevrpc_interop_payload:new(structured, 256, 1)),
    ?assertNotEqual(D, E),
    ?assertNotEqual(D, F),
    Repeat = trevrpc_interop_payload:new(repeat, 4, 0),
    ?assertMatch({<<"xxxx">>, _}, trevrpc_interop_payload:next(Repeat)).
