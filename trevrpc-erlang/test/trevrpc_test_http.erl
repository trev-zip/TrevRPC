%% A small HTTP/1.1 client over TLS for the tests of what a server answers
%% besides calls: the HTTP fallback, the certificate hashes, and WebSocket
%% upgrades. The runtime's own tests cover the other HTTP versions, which reach
%% Erlang the same way.
-module(trevrpc_test_http).

-export([connect/1, connect/2, close/1, request/3, request/5, send/5]).
-export([response/2, response_head/1, response_body/2, header/2]).

-define(TIMEOUT, 10000).

%% A connection to a server's TCP listener, or its port.
connect(Server) ->
    connect(Server, disable).

%% One whose handshake asks for `ServerName`.
connect(Server, ServerName) when is_pid(Server) ->
    {ok, Port} = trevrpc_server:tcp_port(Server),
    connect(Port, ServerName);
connect(Port, ServerName) ->
    {ok, _} = application:ensure_all_started(ssl),
    {ok, Socket} = ssl:connect(
        {127, 0, 0, 1},
        Port,
        [
            binary,
            {active, false},
            {verify, verify_none},
            {server_name_indication, ServerName},
            {alpn_advertised_protocols, [<<"http/1.1">>]}
        ],
        ?TIMEOUT
    ),
    Socket.

close(Socket) ->
    ssl:close(Socket).

%% The status, the headers, their names in lower case, and the body of the
%% response to a request.
request(Socket, Method, Path) ->
    request(Socket, Method, Path, [], <<>>).

request(Socket, Method, Path, Headers, Body) ->
    ok = send(Socket, Method, Path, Headers, Body),
    response(Socket, Method).

%% Sends a request, for the host `localhost` unless `Headers` name another.
send(Socket, Method, Path, Headers, Body) ->
    Host = [{<<"host">>, <<"localhost">>} || not lists:keymember(<<"host">>, 1, Headers)],
    Length = [
        {<<"content-length">>, integer_to_binary(byte_size(Body))}
     || Body =/= <<>>, not lists:keymember(<<"content-length">>, 1, Headers)
    ],
    ssl:send(Socket, [
        [Method, " ", Path, " HTTP/1.1\r\n"],
        [[Name, ": ", Value, "\r\n"] || {Name, Value} <- Host ++ Length ++ Headers],
        "\r\n",
        Body
    ]).

response(Socket, Method) ->
    {Status, Headers} = response_head(Socket),
    Body =
        case Method =:= <<"HEAD">> orelse Status < 200 orelse Status =:= 204 of
            true -> <<>>;
            false -> response_body(Socket, Headers)
        end,
    {Status, Headers, Body}.

response_head(Socket) ->
    ok = ssl:setopts(Socket, [{packet, http_bin}]),
    {ok, {http_response, {1, 1}, Status, _}} = ssl:recv(Socket, 0, ?TIMEOUT),
    ok = ssl:setopts(Socket, [{packet, httph_bin}]),
    Headers = headers(Socket),
    ok = ssl:setopts(Socket, [{packet, raw}]),
    {Status, Headers}.

%% The body that follows a head with `Headers`.
response_body(Socket, Headers) ->
    case {header(<<"content-length">>, Headers), header(<<"transfer-encoding">>, Headers)} of
        {undefined, <<"chunked">>} -> chunks(Socket, []);
        {Length, _} -> bytes(Socket, binary_to_integer(Length))
    end.

headers(Socket) ->
    case ssl:recv(Socket, 0, ?TIMEOUT) of
        {ok, {http_header, _, Name, _, Value}} ->
            [{string:lowercase(name(Name)), Value} | headers(Socket)];
        {ok, http_eoh} ->
            []
    end.

name(Name) when is_atom(Name) -> atom_to_binary(Name);
name(Name) -> Name.

%% The body of a chunked response.
chunks(Socket, Acc) ->
    ok = ssl:setopts(Socket, [{packet, line}]),
    {ok, Line} = ssl:recv(Socket, 0, ?TIMEOUT),
    ok = ssl:setopts(Socket, [{packet, raw}]),
    Size = binary_to_integer(string:trim(Line), 16),
    Chunk = bytes(Socket, Size),
    <<"\r\n">> = bytes(Socket, 2),
    case Size of
        0 -> iolist_to_binary(Acc);
        _ -> chunks(Socket, [Acc, Chunk])
    end.

bytes(_Socket, 0) ->
    <<>>;
bytes(Socket, Size) ->
    {ok, Bytes} = ssl:recv(Socket, Size, ?TIMEOUT),
    Bytes.

%% The first value of a header, or `undefined`.
header(Name, Headers) ->
    proplists:get_value(Name, Headers).
