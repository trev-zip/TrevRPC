-module(weather_server).
-behaviour(weather_v1_weather).
-export([start_link/0, get_forecast/2]).

start_link() ->
    trevrpc_server:start_link(#{
        port => 50051,
        certfile => "cert.pem",
        keyfile => "key.pem",
        routes => weather_v1_weather:routes(?MODULE)
    }).

get_forecast(#{city := City}, _Call) ->
    {ok, #{
        summary => <<"Sunny in ", City/binary>>,
        celsius => 21
    }}.
