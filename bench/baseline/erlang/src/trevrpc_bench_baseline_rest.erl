-module(trevrpc_bench_baseline_rest).
-moduledoc """
The REST client of the `rest` and `rest-h1` transports: gun, with its
defaults, calling the JSON API of bench/baseline/README.md's REST with
OTP's `json` (see `m:trevrpc_bench_baseline_json`).

`rest` is one gun connection over HTTP/2, which every worker shares, as the
gRPC client's channel is. `rest-h1` is one gun connection over HTTP/1.1
per worker, a pool of `--concurrency` connections: gun has no pool of its
own, and a process that owns its connection is how an Erlang service keeps
one. Each connection's protocol is the one ALPN settled on when it came up,
which `connect/1` checks is the transport's.

gun leaves compression to its caller. With gzip, a client gzips every
request body with `zlib:gzip/1` (zlib's default level, 6, as Go's), says
so in `content-encoding`, asks for gzipped responses with
`accept-encoding`, and gunzips a response that is; without it, it asks for
none.
""".

-export([connect/1, client/2, unary/3, server_stream/6]).

-export_type([client/0, protocol/0]).

-define(UNARY_PATH, <<"/json/unary">>).
-define(SERVER_STREAM_PATH, <<"/json/server-stream">>).
-define(PAD_KEY, <<"bench-pad">>).

-type protocol() :: http | http2.

-record(client, {
    conn :: pid(),
    headers :: [{binary(), iodata()}],
    gzip :: boolean()
}).

-opaque client() :: #client{}.

-doc """
Opens `connections` gun connections over TLS to `host` and `port`, which
must come up over `protocol` within `timeout` milliseconds, and returns
them. The calling process owns them.
""".
-spec connect(#{
    host := string(),
    port := inet:port_number(),
    ca := string(),
    server_name := string(),
    protocol := protocol(),
    connections := pos_integer(),
    timeout := timeout()
}) -> {ok, [pid()]} | {error, term()}.
connect(#{protocol := Protocol, connections := Connections, timeout := Timeout} = Options) ->
    {ok, _} = application:ensure_all_started([ssl, gun]),
    #{host := Host, port := Port, ca := Ca, server_name := ServerName} = Options,
    %% retry => 0: gun otherwise retries a refused or dropped connection 5
    %% times, 5 seconds apart, so that connecting would time out instead of
    %% failing, and a connection that drops during the run would be reopened
    %% quietly instead of failing its calls.
    %% tcp_opts: gun opens its socket without nodelay, so over HTTP/2, where
    %% it writes a request's HEADERS and DATA frames separately, Nagle's
    %% algorithm held the DATA frame behind the server's delayed ACK: against
    %% the Go and Rust servers, which wait for the end of the request, every
    %% call took 40 ms. The send timeouts are gun's defaults, which tcp_opts
    %% replaces.
    Opts = #{
        transport => tls,
        protocols => [Protocol],
        retry => 0,
        tcp_opts => [{nodelay, true}, {send_timeout, 15000}, {send_timeout_close, true}],
        tls_opts => [
            {verify, verify_peer},
            {cacertfile, Ca},
            {server_name_indication, ServerName}
        ]
    },
    %% gun:open/3 connects in the background, so the connections come up
    %% together.
    Opened = [gun:open(Host, Port, Opts) || _ <- lists:seq(1, Connections)],
    Conns = [Conn || {ok, Conn} <- Opened],
    Up = [{Conn, gun:await_up(Conn, Timeout)} || Conn <- Conns],
    case
        [Error || {error, _} = Error <- Opened] ++
            [
                {error, Why}
             || {_, Result} <- Up,
                Why <-
                    case Result of
                        {ok, Protocol} -> [];
                        {ok, Other} -> [{protocol, Other, want, Protocol}];
                        {error, Reason} -> [Reason]
                    end
            ]
    of
        [] ->
            {ok, Conns};
        [Error | _] ->
            lists:foreach(fun gun:close/1, Conns),
            Error
    end.

-doc """
A client of `Conn` whose calls carry a `bench-pad` header of `Pad` bytes,
or none for 0, and are gzipped when `Gzip` says so.
""".
-spec client(pid(), #{pad := non_neg_integer(), gzip := boolean()}) -> client().
client(Conn, #{pad := Pad, gzip := Gzip}) ->
    Compression =
        case Gzip of
            true -> [{<<"content-encoding">>, <<"gzip">>}, {<<"accept-encoding">>, <<"gzip">>}];
            false -> []
        end,
    Padding =
        case Pad of
            0 -> [];
            Size -> [{?PAD_KEY, binary:copy(<<"x">>, Size)}]
        end,
    #client{
        conn = Conn,
        headers = [{<<"content-type">>, <<"application/json">>} | Compression ++ Padding],
        gzip = Gzip
    }.

-doc """
POSTs `Fields` to `/json/unary` and returns the decoded response, by
`Deadline` (`erlang:monotonic_time(nanosecond)`).
""".
-spec unary(client(), trevrpc_bench_baseline_payload:fields(), integer()) ->
    {ok, trevrpc_bench_baseline_json:response()} | {error, term()}.
unary(#client{conn = Conn} = Client, Fields, Deadline) ->
    case post(Client, ?UNARY_PATH, Fields, Deadline) of
        {ok, Ref, Headers} ->
            case gun:await_body(Conn, Ref, remaining(Deadline)) of
                {ok, Body} -> trevrpc_bench_baseline_json:decode_response(decoded(Headers, Body));
                {error, Reason} -> cancel(Conn, Ref, Reason)
            end;
        Error ->
            Error
    end.

-doc """
POSTs `Fields` with `count` `Count` to `/json/server-stream`, and folds
`Fold` over each response line as it arrives, by `Deadline`. `Fold`
returns `{ok, Acc}` to go on, or an error that ends the call.
""".
-spec server_stream(
    client(),
    trevrpc_bench_baseline_payload:fields(),
    pos_integer(),
    integer(),
    fun((trevrpc_bench_baseline_json:response(), Acc) -> {ok, Acc} | term()),
    Acc
) -> {ok, Acc} | term().
server_stream(#client{conn = Conn} = Client, Fields, Count, Deadline, Fold, Acc) ->
    case post(Client, ?SERVER_STREAM_PATH, Fields#{count => Count}, Deadline) of
        {ok, Ref, _Headers} -> lines(Conn, Ref, Deadline, Fold, Acc, <<>>);
        Error -> Error
    end.

%% Reads the stream's data, folding over each complete line.
lines(Conn, Ref, Deadline, Fold, Acc0, Partial) ->
    case gun:await(Conn, Ref, remaining(Deadline)) of
        {data, IsFin, Data} ->
            [Rest | Complete] = lists:reverse(
                binary:split(<<Partial/binary, Data/binary>>, <<"\n">>, [global])
            ),
            case fold(lists:reverse(Complete), Fold, Acc0) of
                {ok, Acc} when IsFin =:= fin, Rest =:= <<>> ->
                    {ok, Acc};
                {ok, _} when IsFin =:= fin ->
                    {error, {unterminated_line, Rest}};
                {ok, Acc} ->
                    lines(Conn, Ref, Deadline, Fold, Acc, Rest);
                Error ->
                    cancel(Conn, Ref, Error)
            end;
        {error, Reason} ->
            cancel(Conn, Ref, Reason);
        Other ->
            cancel(Conn, Ref, {unexpected, Other})
    end.

fold([], _Fold, Acc) ->
    {ok, Acc};
fold([Line | Lines], Fold, Acc0) ->
    case trevrpc_bench_baseline_json:decode_response(Line) of
        {ok, Response} ->
            case Fold(Response, Acc0) of
                {ok, Acc} -> fold(Lines, Fold, Acc);
                Error -> Error
            end;
        Error ->
            Error
    end.

%% Sends the request and waits for its response's headers, which must say it
%% succeeded.
post(#client{conn = Conn, headers = Headers, gzip = Gzip}, Path, Fields, Deadline) ->
    Json = trevrpc_bench_baseline_json:encode_request(Fields),
    Body =
        case Gzip of
            true -> zlib:gzip(Json);
            false -> Json
        end,
    Ref = gun:post(Conn, Path, Headers, Body, #{reply_to => self()}),
    case gun:await(Conn, Ref, remaining(Deadline)) of
        {response, nofin, 200, ResponseHeaders} ->
            {ok, Ref, ResponseHeaders};
        {response, fin, Status, _} ->
            {error, {status, Status}};
        {response, nofin, Status, _} ->
            Text =
                case gun:await_body(Conn, Ref, remaining(Deadline)) of
                    {ok, Answer} -> Answer;
                    {error, _} -> <<>>
                end,
            {error, {status, Status, Text}};
        {error, Reason} ->
            cancel(Conn, Ref, Reason);
        Other ->
            cancel(Conn, Ref, {unexpected, Other})
    end.

%% A response body, gunzipped if the server gzipped it.
decoded(Headers, Body) ->
    case lists:keyfind(<<"content-encoding">>, 1, Headers) of
        {_, <<"gzip">>} -> zlib:gunzip(Body);
        _ -> Body
    end.

%% Cancels a call that failed and drops what it left in the mailbox.
cancel(Conn, Ref, Reason) ->
    gun:cancel(Conn, Ref),
    gun:flush(Ref),
    {error, Reason}.

remaining(Deadline) ->
    max(0, (Deadline - erlang:monotonic_time(nanosecond)) div 1000000).
