-module(weather_client).
-export([main/0]).

main() ->
    Server = #{host => "example.com", port => 50051},
    {ok, Channel} = trevrpc_channel:connect(Server, 5000),
    Request = #{city => <<"Oslo">>},
    {ok, Forecast, _Metadata} =
        weather_v1_weather:get_forecast(Channel, Request),
    #{summary := Summary, celsius := Celsius} = Forecast,
    io:format("~ts, ~b °C~n", [Summary, Celsius]),
    trevrpc_channel:close(Channel).
