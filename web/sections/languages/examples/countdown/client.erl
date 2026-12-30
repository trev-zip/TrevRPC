-module(countdown_client).
-export([main/0]).

main() ->
    Server = #{host => "example.com", port => 50051},
    {ok, Channel} = trevrpc_channel:connect(Server, 5000),
    Request = #{seconds => 3},
    {ok, Call} =
        countdown_v1_countdown:start(Channel, Request),
    print_ticks(Call),
    trevrpc_channel:close(Channel).

print_ticks(Call) ->
    case trevrpc_client:recv(Call) of
        {ok, #{remaining := Remaining}} ->
            io:format("~b~n", [Remaining]),
            print_ticks(Call);
        {eof, _Trailers} ->
            ok
    end.
