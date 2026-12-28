%% A UDP relay to a QUIC server on 127.0.0.1, for the tests of 0-RTT early
%% data and of deadlines. It relays one client at a time: the last one that
%% sent a datagram starting with an Initial packet, as a new connection's
%% first ones do. One that is closing may still send others, and must not take
%% the server's answers from the client after it. While it holds (hold/1), it
%% keeps back every datagram of the server, so the client's handshake cannot
%% complete and its connection stays in 0-RTT, and the client's datagrams
%% that carry Handshake or 1-RTT packets, which would complete the server's,
%% until release/1 sends them on in order. The client's Initial packets and
%% 0-RTT packets always pass. retarget/2 sends what comes next to another
%% server, as a load balancer may.
-module(trevrpc_test_early_relay).

-export([start/1, port/1, hold/1, release/1, retarget/2, stop/1]).

-export_type([relay/0]).

-opaque relay() :: {pid(), inet:port_number()}.

-define(LOOPBACK, {127, 0, 0, 1}).

%% Starts a relay to the server's UDP port `ServerPort`, which passes
%% everything until hold/1.
-spec start(inet:port_number()) -> relay().
start(ServerPort) ->
    Parent = self(),
    Pid = spawn(fun() ->
        {ok, Front} = gen_udp:open(0, socket_opts()),
        {ok, Back} = gen_udp:open(0, socket_opts()),
        {ok, Port} = inet:port(Front),
        Parent ! {self(), Port},
        relay(#{
            front => Front,
            back => Back,
            server_port => ServerPort,
            client => undefined,
            held => none,
            held_back => []
        })
    end),
    receive
        {Pid, Port} -> {Pid, Port}
    after 5000 -> error(relay_start)
    end.

%% The UDP port that clients reach the server through.
-spec port(relay()) -> inet:port_number().
port({_Pid, Port}) ->
    Port.

%% Keeps back the client's datagrams that complete its handshake.
-spec hold(relay()) -> ok.
hold(Relay) ->
    request(Relay, hold).

%% Sends the datagrams kept back, in order, and passes everything again.
-spec release(relay()) -> ok.
release(Relay) ->
    request(Relay, release).

%% Sends the client's datagrams to the server on `ServerPort` from now on.
-spec retarget(relay(), inet:port_number()) -> ok.
retarget(Relay, ServerPort) ->
    request(Relay, {retarget, ServerPort}).

-spec stop(relay()) -> ok.
stop({Pid, _Port}) ->
    Pid ! stop,
    ok.

request({Pid, _Port}, Request) ->
    Ref = monitor(process, Pid),
    Pid ! {Request, self(), Ref},
    receive
        {Ref, Reply} ->
            demonitor(Ref, [flush]),
            Reply;
        {'DOWN', Ref, process, Pid, Reason} ->
            error({relay_down, Reason})
    end.

socket_opts() ->
    [binary, {ip, ?LOOPBACK}, {active, true}, {recbuf, 1 bsl 20}, {buffer, 65536}].

relay(#{front := Front, back := Back, server_port := ServerPort, held := Held} = State) ->
    receive
        {udp, Front, IP, Port, Data} ->
            Client =
                case starts_with_initial(Data) of
                    true -> {IP, Port};
                    false -> maps:get(client, State)
                end,
            case {Held, advances_handshake(Data)} of
                {Datagrams, true} when Held =/= none ->
                    relay(State#{client := Client, held := [Data | Datagrams]});
                _ ->
                    _ = gen_udp:send(Back, ?LOOPBACK, ServerPort, Data),
                    relay(State#{client := Client})
            end;
        {udp, Back, _IP, _Port, Data} ->
            case Held of
                none ->
                    to_client(Data, State),
                    relay(State);
                _ ->
                    relay(State#{held_back := [Data | maps:get(held_back, State)]})
            end;
        {hold, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{held := [], held_back := []});
        {release, From, Ref} ->
            _ =
                case Held of
                    none -> ok;
                    _ -> [gen_udp:send(Back, ?LOOPBACK, ServerPort, D) || D <- lists:reverse(Held)]
                end,
            _ = [to_client(D, State) || D <- lists:reverse(maps:get(held_back, State))],
            From ! {Ref, ok},
            relay(State#{held := none, held_back := []});
        {{retarget, NewPort}, From, Ref} ->
            From ! {Ref, ok},
            relay(State#{server_port := NewPort});
        stop ->
            ok
    end.

to_client(Data, #{front := Front} = State) ->
    case State of
        #{client := {IP, Port}} -> gen_udp:send(Front, IP, Port, Data);
        #{} -> ok
    end.

%% Whether a datagram starts with an Initial packet of QUIC version 1, a long
%% header of type 0 (RFC 9000 §17.2.2).
-spec starts_with_initial(binary()) -> boolean().
starts_with_initial(<<1:1, _Fixed:1, 0:2, _:4, 1:32, _/binary>>) -> true;
starts_with_initial(_Datagram) -> false.

%% Whether a client datagram carries a Handshake or 1-RTT packet: the
%% client's Finished, or what it sends once it has sent it. It reads the
%% long headers of QUIC version 1 (RFC 9000 §17.2) to find coalesced
%% packets; padding after the last one is zeros.
-spec advances_handshake(binary()) -> boolean().
advances_handshake(<<>>) ->
    false;
advances_handshake(<<First, _/binary>> = Datagram) ->
    case First of
        0 ->
            false;
        _ when First band 16#80 =:= 0 ->
            %% A short header: 1-RTT.
            true;
        _ ->
            case (First bsr 4) band 3 of
                2 ->
                    true;
                Type ->
                    case skip_long_header(Datagram, Type) of
                        {ok, Rest} -> advances_handshake(Rest);
                        error -> false
                    end
            end
    end.

skip_long_header(
    <<_First, _Version:32, DcidLen, _Dcid:DcidLen/binary, ScidLen, _Scid:ScidLen/binary,
        Rest/binary>>,
    Type
) ->
    maybe
        {ok, AfterToken} ?=
            case Type of
                0 ->
                    case varint(Rest) of
                        {ok, TokenLen, Tail} when byte_size(Tail) >= TokenLen ->
                            {ok, binary:part(Tail, TokenLen, byte_size(Tail) - TokenLen)};
                        _ ->
                            error
                    end;
                _ ->
                    {ok, Rest}
            end,
        {ok, Length, Payload} ?= varint(AfterToken),
        true ?= byte_size(Payload) >= Length,
        {ok, binary:part(Payload, Length, byte_size(Payload) - Length)}
    else
        _ -> error
    end;
skip_long_header(_Datagram, _Type) ->
    error.

varint(<<0:2, V:6, Rest/binary>>) -> {ok, V, Rest};
varint(<<1:2, V:14, Rest/binary>>) -> {ok, V, Rest};
varint(<<2:2, V:30, Rest/binary>>) -> {ok, V, Rest};
varint(<<3:2, V:62, Rest/binary>>) -> {ok, V, Rest};
varint(_) -> error.
