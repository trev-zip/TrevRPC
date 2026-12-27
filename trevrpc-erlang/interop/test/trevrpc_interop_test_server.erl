%% The Erlang interop server the tests run against, in their VM, with a
%% self-signed certificate for localhost.
-module(trevrpc_interop_test_server).

-export([start/0, stop/1]).

%% Starts trevrpc and the server, returning the server, the temporary
%% directory holding the certificate, and the client flags that reach the
%% server: --addr, --tcp-addr and --ca.
start() ->
    {ok, _} = application:ensure_all_started(trevrpc),
    Dir = string:trim(os:cmd("mktemp -d")),
    %% For localhost, and no CA, as clients take none for a server; with an
    %% Ed25519 key, as public_key encodes the algorithms of other test
    %% certificates as the runtime takes them from nobody.
    Extensions = [
        {'Extension', {2, 5, 29, 17}, false, [{dNSName, "localhost"}]},
        {'Extension', {2, 5, 29, 19}, false, {'BasicConstraints', false, asn1_NOVALUE}}
    ],
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert("localhost", [
        {key, {namedCurve, ed25519}}, {digest, sha256}, {extensions, Extensions}
    ]),
    CertFile = filename:join(Dir, "cert.pem"),
    KeyFile = filename:join(Dir, "key.pem"),
    ok = file:write_file(CertFile, public_key:pem_encode([{'Certificate', Cert, not_encrypted}])),
    ok = file:write_file(
        KeyFile, public_key:pem_encode([public_key:pem_entry_encode('PrivateKeyInfo', Key)])
    ),
    {ok, Server} = trevrpc_interop:start_server(#{"cert" => CertFile, "key" => KeyFile}),
    {ok, Port} = trevrpc_server:port(Server),
    {ok, TcpPort} = trevrpc_server:tcp_port(Server),
    #{
        server => Server,
        dir => Dir,
        flags => #{
            "addr" => "127.0.0.1:" ++ integer_to_list(Port),
            "tcp-addr" => "127.0.0.1:" ++ integer_to_list(TcpPort),
            "ca" => CertFile
        }
    }.

%% Stops the server and removes the directory.
stop(#{server := Server, dir := Dir}) ->
    ok = trevrpc_server:stop(Server),
    ok = file:del_dir_r(Dir).
