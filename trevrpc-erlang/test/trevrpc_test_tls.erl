%% Test certificates: a server certificate for localhost and the CA that
%% trusts it.
-module(trevrpc_test_tls).

%% The certificate records, whose fields public_key leaves untyped, which
%% warn_untyped_record would fail the build over.
% elp:ignore W0054 (no_nowarn_suppressions)
-compile(nowarn_untyped_record).
-include_lib("public_key/include/public_key.hrl").

-export([acme_challenge/1, credentials/0, client/0, self_signed/0, self_signed/1, self_signed/2]).

%% TLS 1.3 takes neither DSA keys nor SHA-1 signatures, pkix_test_data's
%% defaults.
-define(KEY, [{key, {namedCurve, secp256r1}}, {digest, sha256}]).

%% Server credentials in the form trevrpc_server takes them, with the
%% client's `cacerts`. Each call makes a new CA.
credentials() ->
    #{cert := CaCert, key := CaKey} = Ca = public_key:pkix_test_root_cert("trevrpc test CA", ?KEY),
    #{server_config := Server} = public_key:pkix_test_data(#{
        server_chain => #{
            root => Ca, intermediates => [], peer => [{extensions, [san("localhost")]} | ?KEY]
        },
        client_chain => #{root => ?KEY, intermediates => [], peer => ?KEY}
    }),
    {KeyType, KeyDer} = proplists:get_value(key, Server),
    #{
        cert => sign(proplists:get_value(cert, Server), CaKey),
        key => public_key:der_decode(KeyType, KeyDer),
        cacerts => [sign(CaCert, CaKey)]
    }.

%% The certificate and key of a client, with the CA that issued it. Each call
%% makes a new CA.
client() ->
    #{cert := CaCert, key := CaKey} = Ca = public_key:pkix_test_root_cert("client CA", ?KEY),
    #{client_config := Client} = public_key:pkix_test_data(#{
        server_chain => #{root => ?KEY, intermediates => [], peer => ?KEY},
        client_chain => #{root => Ca, intermediates => [], peer => ?KEY}
    }),
    #{
        cert => sign(proplists:get_value(cert, Client), CaKey),
        key => proplists:get_value(key, Client),
        cacerts => [sign(CaCert, CaKey)]
    }.

%% A self-signed certificate for localhost that clients trust by itself, as
%% the interop runner's is.
self_signed() ->
    self_signed([]).

%% The same with more pkix_test_root_cert options, such as `validity`.
self_signed(Opts) ->
    self_signed("localhost", Opts).

%% The same for the DNS name `Name`.
self_signed(Name, Opts) ->
    %% Clients take no CA for a server.
    Leaf = #'Extension'{
        extnID = ?'id-ce-basicConstraints',
        critical = false,
        extnValue = #'BasicConstraints'{cA = false}
    },
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert(
        Name, [{extensions, [san(Name), Leaf]} | Opts] ++ ?KEY
    ),
    Signed = sign(Cert, Key),
    #{cert => Signed, key => Key, cacerts => [Signed]}.

%% The certificate that answers a TLS-ALPN-01 challenge for the DNS name `Name`
%% (RFC 8737), with its key. Its critical extension is what sets it apart.
acme_challenge(Name) ->
    Digest = crypto:hash(sha256, <<"key authorization">>),
    Identifier = #'Extension'{
        extnID = {1, 3, 6, 1, 5, 5, 7, 1, 31}, critical = true, extnValue = <<4, 32, Digest/binary>>
    },
    #{cert := Cert, key := Key} = public_key:pkix_test_root_cert(
        Name, [{extensions, [san(Name), Identifier]} | ?KEY]
    ),
    #{cert => sign(Cert, Key), key => Key}.

san(Name) ->
    #'Extension'{
        extnID = ?'id-ce-subjectAltName', critical = false, extnValue = [{dNSName, Name}]
    }.

%% The certificate signed again, with the algorithm written as RFC 5758
%% Section 3.2 has it, without parameters: public_key's test certificates have
%% NULL ones, which the runtime refuses.
sign(Der, Key) ->
    #'OTPCertificate'{tbsCertificate = Tbs} = public_key:pkix_decode_cert(Der, otp),
    Algorithm = #'SignatureAlgorithm'{
        algorithm = ?'ecdsa-with-SHA256', parameters = asn1_NOVALUE
    },
    public_key:pkix_sign(Tbs#'OTPTBSCertificate'{signature = Algorithm}, Key).
