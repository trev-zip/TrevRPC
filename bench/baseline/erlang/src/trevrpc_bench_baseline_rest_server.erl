-module(trevrpc_bench_baseline_rest_server).
-moduledoc """
The REST server of the `rest` and `rest-h1` transports: the JSON API of
bench/baseline/README.md's REST, with cowboy over TLS on a port of its own,
which negotiates HTTP/2 or HTTP/1.1 with ALPN, as `cowboy:start_tls/3` does
by default.

It is written as a typical cowboy service is: a plain handler per route,
OTP's `json` (see `m:trevrpc_bench_baseline_json`), and cowboy's own stream
handlers for gzip, `cowboy_decompress_h` for gzipped requests and
`cowboy_compress_h` for responses to requests that accept gzip, with their
defaults: responses under 300 bytes are not compressed, and a request that
decompresses to more than 20 times its size is refused.

It keeps cowboy's defaults but two limits that the benchmark's load trips
over, and that the Go and Rust servers do not have (see README.md):

- HTTP/2 closes a connection that receives more than 10,000 frames in
  10 s, a flood guard: one connection carrying about 500 unary calls a
  second hits it, and 64 workers over loopback hit it in their first
  second. The server allows a thousand times as many.
- HTTP/1.1 closes a connection after 1,000 requests, so a pool of
  connections busy with calls is reopened every few hundred milliseconds.
  The server keeps them open.
""".

-behaviour(cowboy_handler).

-export([start/4, start/5, port/1, stop/1, init/2]).

-define(UNARY_PATH, "/json/unary").
-define(SERVER_STREAM_PATH, "/json/server-stream").
%% HTTP/2's frame limit: cowboy's default of 10,000 frames per 10 s, times
%% a thousand.
-define(MAX_RECEIVED_FRAME_RATE, {10_000_000, 10_000}).
%% HTTP/1.1's requests per connection, cowboy's 1,000 by default: as many
%% as a connection may carry in practice.
-define(MAX_KEEPALIVE, 1 bsl 32).

-doc """
Starts the listener with the certificate and key files on `Host` and
`Port` (0 picks a free one), returning its ranch reference.
""".
-spec start(string(), string(), inet:ip_address(), inet:port_number()) ->
    {ok, ranch:ref()} | {error, term()}.
start(Cert, Key, Host, Port) ->
    start(Cert, Key, Host, Port, #{}).

-doc """
`start/4` with cowboy protocol options `Extra` on top of the server's,
which the tests count connections with.
""".
-spec start(string(), string(), inet:ip_address(), inet:port_number(), cowboy:opts()) ->
    {ok, ranch:ref()} | {error, term()}.
start(Cert, Key, Host, Port, Extra) ->
    {ok, _} = application:ensure_all_started([ssl, cowboy]),
    Ref = {?MODULE, make_ref()},
    Dispatch = cowboy_router:compile([
        {'_', [
            {?UNARY_PATH, ?MODULE, unary},
            {?SERVER_STREAM_PATH, ?MODULE, server_stream}
        ]}
    ]),
    TransportOpts = #{
        socket_opts => [{ip, Host}, {port, Port}, {certfile, Cert}, {keyfile, Key}]
    },
    ProtocolOpts = #{
        env => #{dispatch => Dispatch},
        stream_handlers => [cowboy_decompress_h, cowboy_compress_h, cowboy_stream_h],
        max_received_frame_rate => ?MAX_RECEIVED_FRAME_RATE,
        max_keepalive => ?MAX_KEEPALIVE
    },
    case cowboy:start_tls(Ref, TransportOpts, maps:merge(ProtocolOpts, Extra)) of
        {ok, _} -> {ok, Ref};
        {error, _} = Error -> Error
    end.

-doc "The port the listener listens on, which a started listener has.".
-spec port(ranch:ref()) -> inet:port_number().
port(Ref) ->
    case ranch:get_port(Ref) of
        Port when is_integer(Port) -> Port
    end.

-doc "Stops the listener and closes its connections.".
-spec stop(ranch:ref()) -> ok | {error, not_found}.
stop(Ref) ->
    cowboy:stop_listener(Ref).

-doc """
Answers a POST to a route: `unary` echoes the request's message and
records, and `server_stream` answers with `count` such echoes as
newline-delimited JSON, sending each line as it is written.
""".
-spec init(cowboy_req:req(), unary | server_stream) ->
    {ok, cowboy_req:req(), unary | server_stream}.
init(#{method := <<"POST">>} = Req0, Route) ->
    {Body, Req} = read_body(Req0, []),
    case trevrpc_bench_baseline_json:decode_request(Body) of
        {ok, Request} ->
            {ok, answer(Route, Request, Req), Route};
        {error, Reason} ->
            Text = io_lib:format("~0p", [Reason]),
            {ok, cowboy_req:reply(400, #{<<"content-type">> => <<"text/plain">>}, Text, Req), Route}
    end;
init(Req, Route) ->
    {ok, cowboy_req:reply(405, #{<<"allow">> => <<"POST">>}, Req), Route}.

read_body(Req0, Acc) ->
    case cowboy_req:read_body(Req0) of
        {ok, Data, Req} -> {iolist_to_binary(lists:reverse(Acc, [Data])), Req};
        {more, Data, Req} -> read_body(Req, [Data | Acc])
    end.

answer(unary, #{message := Message, records := Records}, Req) ->
    cowboy_req:reply(
        200,
        #{<<"content-type">> => <<"application/json">>},
        trevrpc_bench_baseline_json:encode_response(Message, 0, Records),
        Req
    );
answer(server_stream, #{message := Message, records := Records, count := Count}, Req0) ->
    Req = cowboy_req:stream_reply(200, #{<<"content-type">> => <<"application/x-ndjson">>}, Req0),
    stream(Req, Message, Records, 0, Count),
    Req.

%% Sends the lines from `Index` to `Count - 1`, the last one ending the
%% response.
stream(Req, _Message, _Records, 0, 0) ->
    cowboy_req:stream_body(<<>>, fin, Req);
stream(Req, Message, Records, Index, Count) ->
    Line = trevrpc_bench_baseline_json:encode_response(Message, Index, Records),
    case Index + 1 of
        Count ->
            cowboy_req:stream_body(Line, fin, Req);
        Next ->
            ok = cowboy_req:stream_body(Line, nofin, Req),
            stream(Req, Message, Records, Next, Count)
    end.
