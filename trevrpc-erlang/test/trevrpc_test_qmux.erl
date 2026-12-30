%% A small QMux client over TLS with a certificate of its own, which the
%% runtime's channels cannot have, for the tests of what a server knows of its
%% clients.
-module(trevrpc_test_qmux).

-export([unary/4, connect/4]).

-define(TIMEOUT, 10000).

%% Makes a unary call to a server's TCP port that is answered with its own
%% request, `Message`, on a connection of its own. `Client` is `none` or a map
%% with a `cert` and `key`. Returns the TLS session, which another call resumes
%% if it gets that instead of `new`.
%%
%% It takes TLS 1.2: with 1.3, ssl does not tell a server that it can resume
%% sessions before it has one, and rustls then gives it none.
unary(Port, {Method, Message}, Client, Session) ->
    Reuse =
        case Session of
            new -> [];
            _ -> [{reuse_session, Session}]
        end,
    Options = [{versions, ['tlsv1.2']} | Reuse],
    {ok, Socket} = connect(Port, Client, [<<"qmux-02.trevrpc-1">>], Options),
    {ok, Connection} =
        ssl:connection_information(Socket, [session_resumption, session_id, session_data]),
    #{session_resumption := Resumed, session_id := Id, session_data := Data} =
        maps:from_list(Connection),
    true = Resumed =:= (Session =/= new),
    %% params.client of testdata/qmux-golden-vectors.txt.
    Parameters = binary:decode_hex(
        <<"FF5153300D0A0D0A19040480400004050480400004C571C59429CD08450480010000">>
    ),
    %% REQUEST with the method as its first field, and MESSAGE.
    Length = byte_size(Method),
    true = Length < 128,
    Request = [frame(1, [16#0A, Length, Method]), frame(0, Message)],
    %% All of stream 0, which ends with it.
    Stream = [16#0B, 0, sized(Request)],
    ok = ssl:send(Socket, [sized(Parameters), sized(Stream)]),
    ok = answered(Socket, Message, <<>>),
    ok = ssl:close(Socket),
    {Id, Data}.

answered(Socket, Message, Received) ->
    case binary:match(Received, Message) of
        nomatch ->
            {ok, More} = ssl:recv(Socket, 0, ?TIMEOUT),
            answered(Socket, Message, <<Received/binary, More/binary>>);
        _ ->
            ok
    end.

frame(Type, Payload) -> [Type, sized(Payload)].

%% Bytes after their length, as a QUIC variable-length integer of two bytes.
sized(Bytes) ->
    Size = iolist_size(Bytes),
    true = Size < 16#4000,
    [<<1:2, Size:14>>, Bytes].

%% A TLS connection to a TCP port on the loopback interface that offers the
%% protocols of `Alpn`.
connect(Port, Client, Alpn, Options) ->
    {ok, _} = application:ensure_all_started(ssl),
    Own =
        case Client of
            none -> [];
            #{cert := Cert, key := Key} -> [{cert, Cert}, {key, Key}]
        end,
    ssl:connect(
        {127, 0, 0, 1},
        Port,
        [
            binary,
            {active, false},
            {verify, verify_none},
            {server_name_indication, "localhost"},
            {alpn_advertised_protocols, Alpn}
        ] ++ Own ++ Options,
        ?TIMEOUT
    ).
