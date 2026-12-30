-module(parrot_server).
-behaviour(parrot_v1_parrot).
-export([start_link/0, repeat/1]).

start_link() ->
    trevrpc_server:start_link(#{
        port => 50051,
        certfile => "cert.pem",
        keyfile => "key.pem",
        routes => parrot_v1_parrot:routes(?MODULE)
    }).

repeat(Call) ->
    case trevrpc_call:recv(Call) of
        {ok, #{text := Text}} ->
            Reply = #{text => <<Text/binary, "!">>},
            ok = trevrpc_call:send(Call, Reply),
            repeat(Call);
        eof ->
            ok;
        {error, Status} ->
            {error, Status}
    end.
