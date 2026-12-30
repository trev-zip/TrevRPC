-module(countdown_server).
-behaviour(countdown_v1_countdown).
-export([start_link/0, start/2]).

start_link() ->
    trevrpc_server:start_link(#{
        port => 50051,
        certfile => "cert.pem",
        keyfile => "key.pem",
        routes => countdown_v1_countdown:routes(?MODULE)
    }).

start(#{seconds := Seconds}, Call) ->
    tick(Seconds - 1, Call).

tick(Remaining, _Call) when Remaining < 0 ->
    ok;
tick(Remaining, Call) ->
    timer:sleep(1000),
    ok = trevrpc_call:send(Call, #{remaining => Remaining}),
    tick(Remaining - 1, Call).
