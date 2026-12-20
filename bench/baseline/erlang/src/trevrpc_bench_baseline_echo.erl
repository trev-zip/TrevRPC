-module(trevrpc_bench_baseline_echo).
-moduledoc """
`trevrpc.interop.v1.Echo` as interop/README.md describes it, as a grpcbox
service: grpcbox calls each method's snake-cased function.
""".

-export([unary/2, client_stream/2, server_stream/2, bidi/2]).

-define(SUFFIX, <<"interop-suffix">>).

-doc """
Echoes the message, with the `interop-suffix` metadata value appended, and
the records, or fails with `fail_code`.
""".
-spec unary(ctx:t(), interop_pb:echo_request()) ->
    {ok, interop_pb:echo_response(), ctx:t()} | {grpc_error, {binary(), binary()}}.
unary(_Ctx, #{fail_code := Code} = Request) when Code =/= 0 ->
    {grpc_error, status(Request)};
unary(Ctx, Request) ->
    Suffix = maps:get(?SUFFIX, grpcbox_metadata:from_incoming_ctx(Ctx), <<>>),
    Message = <<(maps:get(message, Request, <<>>))/binary, Suffix/binary>>,
    {ok, response(Message, 0, maps:get(records, Request, [])), Ctx}.

-doc """
Reads every request, then answers with their messages concatenated, their
records joined in order and their count, or fails with the first
`fail_code`.
""".
-spec client_stream(reference(), grpcbox_stream:t()) ->
    {ok, interop_pb:echo_response(), grpcbox_stream:t()}.
client_stream(Ref, Stream) ->
    client_stream(Ref, Stream, [], [], 0).

client_stream(Ref, Stream, Messages, Records, Count) ->
    receive
        {Ref, eos} ->
            Message = iolist_to_binary(lists:reverse(Messages)),
            {ok, response(Message, Count, lists:append(lists:reverse(Records))), Stream};
        {Ref, #{fail_code := Code} = Request} when Code =/= 0 ->
            fail(Request);
        {Ref, Request} ->
            client_stream(
                Ref,
                Stream,
                [maps:get(message, Request, <<>>) | Messages],
                [maps:get(records, Request, []) | Records],
                Count + 1
            )
    end.

-doc """
Sends `count` echoes of the message and the records, then ends with
`fail_code` if it is set.
""".
-spec server_stream(interop_pb:echo_request(), grpcbox_stream:t()) -> ok.
server_stream(Request, Stream) ->
    Message = maps:get(message, Request, <<>>),
    Records = maps:get(records, Request, []),
    lists:foreach(
        fun(Index) -> grpcbox_stream:send(response(Message, Index, Records), Stream) end,
        lists:seq(0, maps:get(count, Request, 0) - 1)
    ),
    case Request of
        #{fail_code := Code} when Code =/= 0 -> fail(Request);
        #{} -> ok
    end.

-doc """
Answers the i-th request with `max(count, 1)` echoes of index i, or ends
with its `fail_code`.
""".
-spec bidi(reference(), grpcbox_stream:t()) -> ok.
bidi(Ref, Stream) ->
    bidi(Ref, Stream, 0).

bidi(Ref, Stream, Index) ->
    receive
        {Ref, eos} ->
            ok;
        {Ref, #{fail_code := Code} = Request} when Code =/= 0 ->
            fail(Request);
        {Ref, Request} ->
            Response = response(
                maps:get(message, Request, <<>>), Index, maps:get(records, Request, [])
            ),
            lists:foreach(
                fun(_) -> grpcbox_stream:send(Response, Stream) end,
                lists:seq(1, max(maps:get(count, Request, 0), 1))
            ),
            bidi(Ref, Stream, Index + 1)
    end.

response(Message, Index, Records) ->
    #{message => Message, index => Index, records => Records}.

status(Request) ->
    {integer_to_binary(maps:get(fail_code, Request)), maps:get(fail_message, Request, <<>>)}.

%% Ends a streaming call with the request's status: grpcbox ends the stream
%% with the status a handler exits with.
-spec fail(interop_pb:echo_request()) -> no_return().
fail(Request) ->
    {Status, Message} = status(Request),
    grpcbox_stream:error(Status, Message).
