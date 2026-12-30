-module(trevrpc_certificate).
-moduledoc """
The certificates that servers present and clients trust, as the runtime takes
them: the credentials in a server's options, what a certificate resolver
returns, and PEM.
""".

-export([
    credentials/1,
    client_authorities/1,
    resolve/2,
    pem_certificate/2,
    certificate/1,
    read_certificates/1,
    encode/1
]).

-export_type([credentials/0, certificate/0]).

%% A certificate, its chain and its decoded key.
-type certificate() :: #{
    cert := public_key:der_encoded(), key := term(), cert_chain := [public_key:der_encoded()]
}.

%% The certificate every handshake presents, or what each handshake asks
%% for its own.
-type credentials() ::
    certificate()
    | {resolver, trevrpc_server:certificate_resolver()}
    | {development, trevrpc_nif:resource()}.

%% How long a resolver may take, a little less than the runtime waits for it.
-define(RESOLVE_TIMEOUT, 900).

-doc """
The certificate, chain and key for TLS, from `cert`, `cert_chain`
and `key` (DER certificates and a decoded key), or from `certfile` and
`keyfile` (PEM files; the certificate file may hold the chain after the
certificate); or what each handshake asks for its own, a `certificate`
resolver or a `development_certificate`. Those two exclude the others,
and each other.
""".
-spec credentials(map()) -> {ok, credentials()} | {error, term()}.
credentials(#{certificate := Resolver} = Opts) ->
    Others = maps:with(
        [cert, cert_chain, key, certfile, keyfile, development_certificate], Opts
    ),
    case is_function(Resolver, 1) andalso map_size(Others) =:= 0 of
        true -> {ok, {resolver, Resolver}};
        false -> {error, {invalid_option, certificate}}
    end;
credentials(#{development_certificate := Certificate} = Opts) ->
    Others = maps:with([cert, cert_chain, key, certfile, keyfile], Opts),
    %% One that is not running fails the start.
    try
        (is_pid(Certificate) orelse is_atom(Certificate)) andalso map_size(Others) =:= 0 andalso
            trevrpc_dev_certificate:resource(Certificate)
    of
        false -> {error, {invalid_option, development_certificate}};
        Resource -> {ok, {development, Resource}}
    catch
        exit:_ -> {error, {invalid_option, development_certificate}}
    end;
credentials(#{cert := Cert, key := Key} = Opts) ->
    {ok, #{cert => Cert, key => Key, cert_chain => maps:get(cert_chain, Opts, [])}};
credentials(#{certfile := CertFile, keyfile := KeyFile}) ->
    maybe
        {ok, [Cert | Chain]} ?= read_certificates(CertFile),
        {ok, Key} ?= read_key(KeyFile),
        {ok, #{cert => Cert, key => Key, cert_chain => Chain}}
    end;
credentials(_Opts) ->
    {error, no_certificate}.

-doc """
Whose certificates a server accepts from its clients, as the runtime takes
them, from `client_cacerts` (DER certificates) or `client_cacertfile` (a PEM
file), and `client_certificate_required`. Empty without them. A mistake in them
is an error, so that it never lets every client in.
""".
-spec client_authorities(map()) -> {ok, map()} | {error, term()}.
client_authorities(#{client_cacerts := _, client_cacertfile := _}) ->
    {error, {invalid_option, client_cacertfile}};
client_authorities(#{client_certificate_required := Required}) when not is_boolean(Required) ->
    {error, {invalid_option, client_certificate_required}};
client_authorities(#{client_cacerts := CaCerts} = Opts) ->
    try lists:all(fun is_binary/1, CaCerts) andalso CaCerts =/= [] of
        true -> {ok, authorities(CaCerts, Opts)};
        false -> {error, {invalid_option, client_cacerts}}
    catch
        error:_ -> {error, {invalid_option, client_cacerts}}
    end;
client_authorities(#{client_cacertfile := File} = Opts) ->
    maybe
        {ok, CaCerts} ?= read_certificates(File),
        {ok, authorities(CaCerts, Opts)}
    end;
client_authorities(#{client_certificate_required := _}) ->
    %% Required of whom?
    {error, {invalid_option, client_certificate_required}};
client_authorities(#{}) ->
    {ok, #{}}.

authorities(CaCerts, Opts) ->
    #{
        client_cacerts => CaCerts,
        client_certificate_required => maps:get(client_certificate_required, Opts, true)
    }.

-doc """
What a resolver has a handshake present. The resolver runs in a process of
its own, killed when it takes too long: the server's other connections wait
meanwhile. One that runs out of time, crashes, exits, or returns anything else
than a certificate or an error is a bug, which is logged as an error; any of
them fails the handshake, and none takes the caller down.
""".
-spec resolve(trevrpc_server:certificate_resolver(), trevrpc_server:tls_hello()) ->
    {ok, certificate()} | {error, term()}.
resolve(Resolver, Hello) ->
    Caller = self(),
    {Pid, Ref} = spawn_monitor(fun() -> supervise(Caller, Resolver, Hello) end),
    receive
        {Pid, Result} ->
            true = demonitor(Ref, [flush]),
            Result;
        {'DOWN', Ref, process, Pid, Reason} ->
            {error, {certificate_failed, Reason}}
    after ?RESOLVE_TIMEOUT ->
        %% The helper kills the resolver, which a kill of the helper would
        %% reach only as a link signal, which a resolver that traps exits
        %% survives.
        exit(Pid, shutdown),
        %% Nothing it sent can come after its 'DOWN'.
        receive
            {'DOWN', Ref, process, Pid, _} -> ok
        end,
        receive
            {Pid, _} -> ok
        after 0 -> ok
        end,
        trevrpc_log:log(error, server, certificate_timeout, #{timeout => ?RESOLVE_TIMEOUT}),
        {error, certificate_timeout}
    end.

%% Runs the resolver in a linked process, which it kills, which no resolver
%% can trap, when the caller stops it on a timeout or goes down: the caller
%% is not linked, so that a resolver that exits, or is killed, cannot take
%% it down.
supervise(Caller, Resolver, Hello) ->
    process_flag(trap_exit, true),
    CallerRef = monitor(process, Caller),
    Self = self(),
    Worker = spawn_link(fun() -> Self ! {self(), run_resolver(Resolver, Hello)} end),
    receive
        {Worker, Result} ->
            Caller ! {Self, Result};
        {'EXIT', Worker, Reason} ->
            trevrpc_log:log(
                error, server, certificate_panic, trevrpc_log:exception(exit, Reason, [])
            ),
            Caller ! {Self, {error, certificate_panic}};
        {'DOWN', CallerRef, process, Caller, _} ->
            exit(Worker, kill);
        {'EXIT', Caller, _} ->
            exit(Worker, kill)
    end.

run_resolver(Resolver, Hello) ->
    try Resolver(Hello) of
        {ok, Term} = Result ->
            case certificate(Term) of
                {ok, Certificate} -> {ok, Certificate};
                error -> invalid_certificate(Result)
            end;
        {error, Reason} ->
            {error, Reason};
        Other ->
            invalid_certificate(Other)
    catch
        Class:Reason:Stack ->
            trevrpc_log:log(
                error, server, certificate_panic, trevrpc_log:exception(Class, Reason, Stack)
            ),
            {error, certificate_panic}
    end.

-doc """
`Term` as a certificate a handshake can present: a map with the DER
certificate `cert`, its decoded private key `key`, and the DER
certificates of its chain, `cert_chain`, if it has one.
""".
-spec certificate(term()) -> {ok, certificate()} | error.
certificate(#{cert := Cert, key := Key} = Term) when is_binary(Cert) ->
    Chain = maps:get(cert_chain, Term, []),
    case is_private_key(Key) andalso is_list(Chain) andalso lists:all(fun is_binary/1, Chain) of
        true -> {ok, #{cert => Cert, key => Key, cert_chain => Chain}};
        false -> error
    end;
certificate(_Term) ->
    error.

-doc "A certificate as the runtime takes it: all DER-encoded, the key as PKCS #8.".
-spec encode(certificate()) -> {[public_key:der_encoded(), ...], binary()}.
encode(#{cert := Cert, cert_chain := Chain, key := Key}) ->
    {[Cert | Chain], encode_key(Key)}.

encode_key(Key) ->
    {'PrivateKeyInfo', Der, not_encrypted} = public_key:pem_entry_encode('PrivateKeyInfo', Key),
    Der.

%% A decoded private key, such as an `#'ECPrivateKey'{}`: one that encodes.
is_private_key(Key) when is_tuple(Key), tuple_size(Key) > 1, is_atom(element(1, Key)) ->
    try encode_key(Key) of
        _ -> true
    catch
        error:_ -> false
    end;
is_private_key(_Key) ->
    false.

%% Logs a certificate that a resolver returned which cannot be presented,
%% a bug, and fails its handshake.
-spec invalid_certificate(term()) -> {error, invalid_certificate}.
invalid_certificate(Result) ->
    trevrpc_log:log(error, server, invalid_certificate, #{result => trevrpc_log:shape(Result)}),
    {error, invalid_certificate}.

-doc "The certificates of a PEM file, in order.".
-spec read_certificates(file:filename_all()) ->
    {ok, [public_key:der_encoded(), ...]} | {error, term()}.
read_certificates(Path) ->
    maybe
        {ok, Entries} ?= read_pem(Path),
        {ok, _} ?= certificates(Entries, Path)
    end.

read_key(Path) ->
    maybe
        {ok, Entries} ?= read_pem(Path),
        {ok, _} ?= key(Entries, Path)
    end.

-doc """
A certificate from PEM: the certificate, with its chain after it,
and its key, as a resolver returns them. The key must be unencrypted,
and the certificate's.
""".
-spec pem_certificate(iodata(), iodata()) -> {ok, certificate()} | {error, term()}.
pem_certificate(CertPem, KeyPem) ->
    maybe
        {ok, [Cert | Chain]} ?= certificates(pem_decode(CertPem), pem),
        {ok, Key} ?= key(pem_decode(KeyPem), pem),
        ok ?= key_matches(Cert, Key),
        {ok, #{cert => Cert, key => Key, cert_chain => Chain}}
    end.

%% Whether `Key` is the private key of the certificate `Der`, for EC and RSA
%% keys, by their kind and public parts; other keys are taken as they are.
key_matches(Der, Key) ->
    try public_key:pkix_decode_cert(Der, otp) of
        {'OTPCertificate', Tbs, _, _} ->
            {'OTPSubjectPublicKeyInfo', _Algorithm, Public} = element(8, Tbs),
            Matches =
                case {Key, Public} of
                    {{'ECPrivateKey', _, _, _, Point, _}, {'ECPoint', Other}} ->
                        not is_binary(Point) orelse Point =:= Other;
                    {
                        {'RSAPrivateKey', _, Modulus, Exponent, _, _, _, _, _, _, _},
                        {'RSAPublicKey', OtherModulus, OtherExponent}
                    } ->
                        {Modulus, Exponent} =:= {OtherModulus, OtherExponent};
                    %% An EC or RSA key for a certificate of another kind.
                    {{'ECPrivateKey', _, _, _, _, _}, _} ->
                        false;
                    {{'RSAPrivateKey', _, _, _, _, _, _, _, _, _, _}, _} ->
                        false;
                    _ ->
                        true
                end,
            case Matches of
                true -> ok;
                false -> {error, key_mismatch}
            end
    catch
        error:_ -> {error, invalid_certificate}
    end.

pem_decode(Pem) ->
    try
        public_key:pem_decode(iolist_to_binary(Pem))
    catch
        error:_ -> []
    end.

certificates(Entries, Source) ->
    case [Der || {'Certificate', Der, not_encrypted} <- Entries] of
        [] -> {error, {no_certificate, Source}};
        Certs -> {ok, Certs}
    end.

key(Entries, Source) ->
    case [Entry || {Type, _, _} = Entry <- Entries, is_key(Type)] of
        [{_, _, not_encrypted} = Entry | _] ->
            try
                {ok, public_key:pem_entry_decode(Entry)}
            catch
                error:_ -> {error, {invalid_private_key, Source}}
            end;
        [_ | _] ->
            {error, {encrypted_private_key, Source}};
        [] ->
            {error, {no_private_key, Source}}
    end.

read_pem(Path) ->
    case file:read_file(Path) of
        {ok, Pem} -> {ok, public_key:pem_decode(Pem)};
        {error, Reason} -> {error, {Reason, Path}}
    end.

is_key('RSAPrivateKey') -> true;
is_key('ECPrivateKey') -> true;
is_key('PrivateKeyInfo') -> true;
is_key(_) -> false.
