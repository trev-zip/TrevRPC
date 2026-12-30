%% What the Gleam tests need from Erlang: running them, a self-signed
%% certificate for localhost in PEM files, waiting, watching a process by a
%% name it registers, quieting the logger, and HTTP requests.
-module(trevrpc_test_ffi).

-export([run_tests/0]).
-export([credentials/0, remove/1, sleep/1, register_self/1, is_alive/1, monitor/1, wait_down/2]).
-export([write_temporary/1, read_text/1, certificate_map/0]).
-export([quietly/1, tcp_rtts/0, monotonic_microseconds/0]).
-export([inbox/0, send/2, receive_within/1]).
-export([client_identity/0, certified_call/4]).
-export([http_exchange/5, http_status_for/3, http_unfinished/2, http_upload_in_two/4]).

%% Runs the tests in trevrpc_test, with eunit's timeouts scaled as gleeunit
%% scales them, and halts with their result.
run_tests() ->
    case eunit:test(trevrpc_test, [verbose, {scale_timeouts, 10}]) of
        ok -> erlang:halt(0);
        error -> erlang:halt(1)
    end.

%% `Contents` in a file of a new directory: the file's path and the
%% directory's.
write_temporary(Contents) ->
    Dir = temporary_directory(),
    File = filename:join(Dir, "file"),
    ok = file:write_file(File, Contents),
    {list_to_binary(File), list_to_binary(Dir)}.

certificate_map() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:self_signed(),
    {#{cert => Cert, key => Key}, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])}.

read_text(Path) ->
    {ok, Contents} = file:read_file(Path),
    Contents.

temporary_directory() ->
    Dir = filename:join(
        os:getenv("TMPDIR", "/tmp"),
        "trevrpc_test_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
    ok = filelib:ensure_path(Dir),
    Dir.

%% A client's certificate and key, that certificate alone in DER, the file of the
%% authority that issued it, and the directory that holds this.
client_identity() ->
    #{cert := Cert, cacerts := [CaCert]} = Client = trevrpc_test_tls:client(),
    {CaFile, Dir} = write_temporary(
        public_key:pem_encode([{'Certificate', CaCert, not_encrypted}])
    ),
    {Client, Cert, CaFile, Dir}.

%% Makes a call with a client's certificate that is answered with `Message`.
certified_call(Port, Client, Method, Message) ->
    _ = trevrpc_test_qmux:unary(Port, {Method, Message}, Client, new),
    nil.

%% The certificate's and key's files, and the directory that holds them.
credentials() ->
    #{cert := Cert, key := Key} = trevrpc_test_tls:self_signed(),
    Dir = temporary_directory(),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(
        KeyFile, public_key:pem_encode([public_key:pem_entry_encode('ECPrivateKey', Key)])
    ),
    {list_to_binary(CertFile), list_to_binary(KeyFile), list_to_binary(Dir)}.

remove(Dir) ->
    ok = file:del_dir_r(Dir),
    nil.

sleep(Milliseconds) ->
    timer:sleep(Milliseconds),
    nil.

register_self(Name) ->
    true = register(binary_to_atom(Name), self()),
    nil.

is_alive(Name) ->
    whereis(binary_to_atom(Name)) =/= undefined.

%% Monitors the process registered as `Name`.
monitor(Name) ->
    erlang:monitor(process, binary_to_atom(Name)).

%% Whether the monitored process exits within `Timeout` milliseconds.
wait_down(Ref, Timeout) ->
    receive
        {'DOWN', Ref, process, _, _} -> true
    after Timeout ->
        erlang:demonitor(Ref, [flush]),
        false
    end.

%% The calling process, to which `send/2` sends what `receive_within/1`
%% takes there, as the hooks of the server's calls report to the test.
inbox() -> self().

send(Inbox, Message) ->
    Inbox ! {trevrpc_test, Message},
    nil.

receive_within(Timeout) ->
    receive
        {trevrpc_test, Message} -> {ok, Message}
    after Timeout -> {error, nil}
    end.

%% Sends a request over HTTP/1.1 to the server on `Port` of 127.0.0.1, on a
%% connection of its own, and returns the response.
http_exchange(Port, Method, Path, Headers, Body) ->
    Client = trevrpc_test_http:connect(Port),
    Response = trevrpc_test_http:request(Client, Method, Path, Headers, Body),
    trevrpc_test_http:close(Client),
    Response.

%% Sends a GET for `Authority` on a connection of its own that sends the TLS
%% server name `ServerName`, and returns the response's status.
http_status_for(Port, ServerName, Authority) ->
    Client = trevrpc_test_http:connect(Port, binary_to_list(ServerName)),
    {Status, _, _} = trevrpc_test_http:request(
        Client, <<"GET">>, <<"/">>, [{<<"host">>, Authority}], <<>>
    ),
    trevrpc_test_http:close(Client),
    Status.

%% Opens a request whose body never comes, and returns the response's status.
http_unfinished(Port, Path) ->
    Client = trevrpc_test_http:connect(Port),
    ok = trevrpc_test_http:send(Client, <<"POST">>, Path, [{<<"content-length">>, <<"1">>}], <<>>),
    {Status, _, _} = trevrpc_test_http:response(Client, <<"POST">>),
    trevrpc_test_http:close(Client),
    Status.

%% Sends a request body in two parts, the second only once the response head
%% arrived, and returns the response's status and body.
http_upload_in_two(Port, Path, First, Rest) ->
    Client = trevrpc_test_http:connect(Port),
    Length = integer_to_binary(byte_size(First) + byte_size(Rest)),
    ok = trevrpc_test_http:send(Client, <<"POST">>, Path, [{<<"content-length">>, Length}], First),
    {Status, Headers} = trevrpc_test_http:response_head(Client),
    ok = ssl:send(Client, Rest),
    Body = trevrpc_test_http:response_body(Client, Headers),
    trevrpc_test_http:close(Client),
    {Status, Body}.

%% The RTTs that the platform reports of TCP connections, or none if it
%% reports no stats of them.
-spec tcp_rtts() -> binary().
tcp_rtts() ->
    case os:type() of
        {unix, linux} -> <<"smoothed_rtt min_rtt rtt_variation">>;
        {unix, darwin} -> <<"smoothed_rtt latest_rtt rtt_variation">>;
        _ -> <<>>
    end.

%% Runs `Fun` with the logger off, for handlers that fail on purpose.
quietly(Fun) ->
    #{level := Level} = logger:get_primary_config(),
    ok = logger:set_primary_config(level, none),
    try
        Fun()
    after
        logger:set_primary_config(level, Level)
    end.

%% The reading message timing's times are of.
monotonic_microseconds() ->
    erlang:monotonic_time(microsecond).
