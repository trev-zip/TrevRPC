-module(parrot_client).
-export([main/0]).

main() ->
    Server = #{host => "example.com", port => 50051},
    {ok, Channel} = trevrpc_channel:connect(Server, 5000),
    {ok, Call} = parrot_v1_parrot:repeat(Channel),
    say(Call, <<"hello">>),
    say(Call, <<"pretty bird">>),
    ok = trevrpc_client:close_send(Call),
    % The call succeeded once its replies end.
    {eof, _Trailers} = trevrpc_client:recv(Call),
    trevrpc_channel:close(Channel).

say(Call, Text) ->
    ok = trevrpc_client:send(Call, #{text => Text}),
    {ok, #{text := Reply}} = trevrpc_client:recv(Call),
    io:format("~ts~n", [Reply]).
