-module(trevrpc_channel).
-moduledoc """
A long-lived client channel to one TrevRPC server, over native QUIC
with QMux over TLS as the fallback for networks that block UDP.

```erlang
{ok, Channel} = trevrpc_channel:connect(#{
    host => "localhost", port => 4433, cacertfile => "ca.pem"
}, 5000),
{ok, Reply, _Metadata} = trevrpc_client:unary(Channel, <<"/pkg.Svc/Method">>, Request, #{}).
```

The channel reconnects on its own. Each ready connection is a generation:
a call stays on the generation it started on, fails if that generation
dies, and is never retried or moved. A call made while the channel is
connecting fails at once with `unavailable`, except on a channel started with
the session of another (see below); `wait_until_ready/2` waits for the next
generation. Reconnects back off from 100 ms, doubling
each attempt up to 30 s, with 20 percent jitter, and start over once a
generation is ready.

With the `auto` transport (the default) each connection races the two
transports, as the Go and Rust channels do: QUIC starts first, QMux over
TLS after the fallback delay (300 ms) or as soon as QUIC fails, and the
first to be ready wins while the other is closed. Once QMux won,
reconnects use it directly until the reprobe interval (5 minutes) has
passed, then race again. `quic` and `tcp` pin one transport. `transport/1` says which one the current generation is on.

Over native QUIC, a generation keeps a pool of connections: at least
`min_quic_connections` (1 by default), and under load up to
`max_quic_connections` (half the CPUs, from one to four, by default). The
generation's own connection is the pool's first and decides its life; the
others, its extras, are dialled when it is ready, or when the pool grows. An
extra that is lost fails only its own calls, and one of the minimum is dialled
again; one the pool added closes once it went unused for
`quic_connection_idle_timeout` (30 s by default). When the generation
ends its extras drain: they take no new calls and close after their
last.

The Rust runtime, a library that the VM loads, runs the connections on threads
of its own, and the channel process holds them open. A calling process asks it
for them once, and makes its calls without it from then on; see
`m:trevrpc_client`.

With `early_data => true`, a QUIC connection that resumes a session
sends calls as 0-RTT early data, a round trip before its handshake
completes, when its server accepts it: the channel keeps the session tickets
of its QUIC connections and resumes with one the next time it connects over
QUIC. Anyone on the path
can replay early data, so only the calls the generated code marks with the
method's `early_data` option (`trevrpc_client`'s `early_data` call
option) go early, and only unary and server-streaming ones without
datagram messages, message streams or priority updates; every other call
made while the resumed connection's handshake runs waits for it. A call sent
early whose server rejects 0-RTT is sent again
once the handshake completes: the server never saw it. Early data is not
forward secret, and that includes the connection metadata. QMux over TLS
never sends early data.

A new channel can resume the session of another: `session/1` returns the
session a channel's next connection would resume, and a channel started
with it as its `session` option dials with it at once, so the calls made
right after `start_link/1` can go early. Keep a session for one channel
only: a server takes each ticket once.
""".

-behaviour(gen_server).

-export([
    start_link/1,
    start/1,
    connect/2,
    wait_until_ready/2,
    generation/1,
    transport/1,
    connection_stats/1,
    datagram_stats/1,
    subscribe/1,
    unsubscribe/1,
    close/1,
    set_connection_metadata/2,
    session/1
]).
%% Used by trevrpc_client.
-export([resource/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-export_type([options/0, session/0, state/0]).

%% A channel's state: ready with the number of its generation, connecting
%% (before the first generation and between generations), or closed for
%% good.
-type state() :: {ready, pos_integer()} | connecting | closed.

%% `tcp_host` and `tcp_port` address the server's TCP listener, by default
%% the same host and port as QUIC.
-type options() :: #{
    host := inet:hostname() | inet:ip_address() | binary(),
    port := inet:port_number(),
    tcp_host => inet:hostname() | inet:ip_address() | binary(),
    tcp_port => inet:port_number(),
    transport => auto | quic | tcp,
    fallback_delay => non_neg_integer(),
    reprobe_interval => non_neg_integer(),
    server_name => string(),
    verify => boolean(),
    cacertfile => file:filename_all(),
    cacerts => [public_key:der_encoded()],
    max_frame_size => pos_integer(),
    connect_timeout => pos_integer(),
    %% How long the server may stay silent before the channel gives the
    %% connection up. With it, the channel sends keep-alives, so that quiet
    %% calls keep the connection.
    idle_timeout => pos_integer(),
    %% How long data sent on the QMux over TLS connection may stay
    %% unacknowledged before the kernel drops it (TCP_USER_TIMEOUT, Linux
    %% only), so that a server that vanishes is noticed; idle_timeout by
    %% default.
    tcp_user_timeout => pos_integer() | infinity,
    compression => trevrpc_compression:settings(),
    %% What stream compression contexts and field compression state may hold
    %% for the channel's calls, in bytes (96 MiB by default); zero turns both
    %% off.
    stream_compression_memory => non_neg_integer(),
    %% Whether the channel's calls offer field compression (on by default),
    %% on the methods that allow stream compression. It shares the stream
    %% compression memory.
    field_compression => boolean(),
    min_quic_connections => pos_integer(),
    max_quic_connections => pos_integer(),
    %% The congestion controller of the channel's QUIC connections, which
    %% decides how fast the client sends: `cubic' (the default) or `bbr3',
    %% which is experimental. The server picks its own for what it sends,
    %% and QMux over TLS uses the kernel's.
    congestion_control => trevrpc_server:congestion_control(),
    %% Calls and bytes per second, per connection, the pool spreads and
    %% grows at (5000 and 100 MB/s by default).
    quic_connection_call_rate => pos_integer(),
    quic_connection_byte_rate => pos_integer(),
    %% How long a streaming call that finds its connection crowded waits for
    %% the connection the pool dials, in milliseconds (100 by default).
    quic_crowded_dial_wait => non_neg_integer(),
    quic_connection_idle_timeout => pos_integer(),
    %% Request metadata every call carries, sent once per connection; see
    %% set_connection_metadata/2.
    connection_metadata => trevrpc_metadata:metadata(),
    %% Checks the requests of calls before they are sent; see
    %% trevrpc_validator.
    validator => trevrpc_validator:validator(),
    %% Whether resumed QUIC connections send calls as 0-RTT early data (off
    %% by default); see the module documentation.
    early_data => boolean(),
    %% The session of an earlier channel (see session/1), which this
    %% channel's first QUIC connection resumes, as its own reconnects do.
    %% Needs early_data.
    session => session()
}.

%% A session to resume: the ticket of a QUIC connection and the address it was
%% dialled at.
-type session() :: #{
    ticket := term(), addr := {inet:hostname() | inet:ip_address() | binary(), inet:port_number()}
}.

-record(state, {
    %% The options as the runtime takes them.
    options :: map(),
    %% The runtime's channel, once it connected first; it reconnects by itself.
    resource :: trevrpc_nif:resource() | undefined,
    %% Whether calls wait for the first connection, which resumes a session.
    early :: boolean(),
    state = connecting :: state(),
    %% Who waits to be ready, or, with `resource`, for the runtime's channel, and
    %% why the last attempt to connect failed.
    waiting = #{} :: #{reference() => {ready | resource, gen_server:from()}},
    failure :: trevrpc_status:status() | undefined,
    attempts = 0 :: non_neg_integer(),
    subscribers = #{} :: #{reference() => pid()},
    %% The TLS sessions, how many tickets had arrived when the channel started,
    %% and the address it dials.
    sessions :: trevrpc_nif:resource(),
    tickets :: non_neg_integer(),
    addr :: {inet:hostname() | inet:ip_address() | binary(), inet:port_number()}
}).

%% The options that go to the runtime as they are.
-define(PASSED, [
    transport,
    fallback_delay,
    reprobe_interval,
    max_frame_size,
    connect_timeout,
    idle_timeout,
    tcp_user_timeout,
    stream_compression_memory,
    field_compression,
    min_quic_connections,
    max_quic_connections,
    quic_connection_call_rate,
    quic_connection_byte_rate,
    quic_crowded_dial_wait,
    quic_connection_idle_timeout,
    connection_metadata,
    early_data,
    congestion_control
]).
-define(CONNECT_TIMEOUT, 10000).
%% How many channels a process remembers before it looks for those that are gone.
-define(REMEMBERED, 16).
%% The backoff of attempts to connect first, as the runtime's between
%% generations.
-define(FIRST_RETRY, 100).
-define(MAX_RETRY, 30000).

-doc """
Starts a channel linked to the caller. It connects in the
background.
""".
-spec start_link(options()) -> {ok, pid()} | ignore | {error, term()}.
start_link(Opts) ->
    gen_server:start_link(?MODULE, Opts, []).

-doc "Starts a channel. It connects in the background.".
-spec start(options()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

-doc """
Starts a channel linked to the caller and waits up to `Timeout`
milliseconds for its first connection.
""".
-spec connect(options(), timeout()) -> {ok, pid()} | {error, trevrpc_status:status()}.
connect(Opts, Timeout) ->
    case start_link(Opts) of
        {ok, Channel} ->
            case wait_until_ready(Channel, Timeout) of
                ok ->
                    {ok, Channel};
                {error, Status} ->
                    close(Channel),
                    {error, Status}
            end;
        {error, {compression, Message}} ->
            {error, trevrpc_status:new(invalid_argument, Message)};
        {error, {connection_metadata, Message}} ->
            {error, trevrpc_status:new(invalid_argument, Message)};
        {error, {invalid_option, Name}} ->
            {error,
                trevrpc_status:new(invalid_argument, <<"invalid ", (atom_to_binary(Name))/binary>>)}
    end.

-doc "Waits up to `Timeout` milliseconds for the channel to be ready.".
-spec wait_until_ready(pid(), timeout()) -> ok | {error, trevrpc_status:status()}.
wait_until_ready(Channel, Timeout) ->
    ask(Channel, {wait, ready, Timeout}).

%% The runtime's channel, for a call that may take `Timeout`. The calling
%% process remembers those of the channels it uses, with the size at which it next
%% forgets the ones that are gone, so that it holds at most about twice as many
%% as there are.
-doc false.
-spec resource(pid(), timeout()) ->
    {ok, trevrpc_nif:resource()} | {error, trevrpc_status:status()}.
resource(Channel, Timeout) ->
    case get(?MODULE) of
        {_, #{Channel := Resource}} ->
            {ok, Resource};
        Known ->
            case ask(Channel, {wait, resource, Timeout}) of
                {ok, Resource} ->
                    put(?MODULE, remember(Channel, Resource, Known)),
                    {ok, Resource};
                Error ->
                    Error
            end
    end.

remember(Channel, Resource, undefined) ->
    {?REMEMBERED, #{Channel => Resource}};
remember(Channel, Resource, {Limit, Known}) when map_size(Known) < Limit ->
    {Limit, Known#{Channel => Resource}};
remember(Channel, Resource, {_Limit, Known}) ->
    Left = #{Pid => Held || Pid := Held <- Known, is_process_alive(Pid)},
    {max(?REMEMBERED, 2 * map_size(Left)), Left#{Channel => Resource}}.

forget(Channel) ->
    case get(?MODULE) of
        {Limit, #{Channel := _} = Known} ->
            put(?MODULE, {Limit, maps:remove(Channel, Known)}),
            ok;
        _ ->
            ok
    end.

ask(Channel, Request) ->
    try
        gen_server:call(Channel, Request, infinity)
    catch
        exit:_ -> {error, closed_status()}
    end.

closed_status() ->
    trevrpc_status:new(unavailable, <<"channel is closed">>).

-doc "The number of the current generation, 0 before the first.".
-spec generation(pid()) -> non_neg_integer().
generation(Channel) ->
    gen_server:call(Channel, generation).

-doc """
The transport of the current generation, `quic` or `qmux` (see
`t:trevrpc:transport/0`), or `none` while connecting. Calls started
now travel over it.
""".
-spec transport(pid()) -> quic | qmux | none.
transport(Channel) ->
    gen_server:call(Channel, transport).

-doc """
A snapshot of the stats of the current connection, read now: its
round-trip time, congestion window, and what the client sent and lost,
as `trevrpc_call:connection_stats/1` gives a server call's (see
`t:trevrpc_connection_stats:stats/0`), or `none` while connecting and
once closed.
""".
-spec connection_stats(pid()) -> trevrpc_connection_stats:stats() | none.
connection_stats(Channel) ->
    try
        gen_server:call(Channel, connection_stats)
    catch
        %% A closed channel has no connection.
        exit:{Reason, _} when
            Reason =:= noproc;
            Reason =:= normal;
            Reason =:= shutdown;
            is_tuple(Reason), element(1, Reason) =:= shutdown
        ->
            none
    end.

-doc """
How many datagrams the current connections received, as `delivered`, or `none`
while connecting and over QMux, which has none.
""".
-spec datagram_stats(pid()) -> #{delivered := non_neg_integer()} | none.
datagram_stats(Channel) ->
    gen_server:call(Channel, datagram_stats).

-doc """
Sends the calling process the channel's state now and after every
change, as `{trevrpc_channel, Channel, State}` messages, until it
unsubscribes or exits; `closed` is the last. Subscribing again only sends
the current state again.
""".
-spec subscribe(pid()) -> ok.
subscribe(Channel) ->
    gen_server:call(Channel, {subscribe, self()}).

-doc "Stops the state messages to the calling process.".
-spec unsubscribe(pid()) -> ok.
unsubscribe(Channel) ->
    gen_server:call(Channel, {unsubscribe, self()}).

-doc """
Closes the channel for good: its connection closes, its calls fail,
and it does not reconnect.
""".
-spec close(pid()) -> ok.
close(Channel) ->
    ok = forget(Channel),
    try
        gen_server:call(Channel, close, infinity)
    catch
        exit:_ -> ok
    end.

-doc """
Replaces the channel's connection metadata: request metadata that
every call carries, such as a bearer token, which crosses each connection
in its first calls instead of in every call. Calls that start afterwards
carry the new metadata, and calls in flight keep theirs; each connection
offers it until its server confirms it stored it, and refers to it by ID
after that. The server merges it into each call's metadata before
validation, the call's own entry winning for a key both have. Empty
metadata removes it.
""".
-spec set_connection_metadata(pid(), trevrpc_metadata:metadata()) ->
    ok | {error, trevrpc_status:status()}.
set_connection_metadata(Channel, Metadata) ->
    case trevrpc_metadata:validate(Metadata) of
        ok -> ask(Channel, {set_connection_metadata, Metadata});
        {error, Message} -> {error, trevrpc_status:new(invalid_argument, Message)}
    end.

-doc """
The session the channel's next QUIC connection would resume, for another
channel's `session` option, or `undefined` while it holds none: before its
QUIC connection received a session ticket, and once a reconnect used the
ticket up. Needs `early_data => true`.
""".
-spec session(pid()) -> session() | undefined.
session(Channel) ->
    gen_server:call(Channel, session).

%%% gen_server

%% Invalid settings fail the start without taking a linked caller down.
-spec init(options()) ->
    {ok, #state{}}
    | {error, {compression | connection_metadata, binary()} | {invalid_option, atom()} | term()}.
init(Opts) ->
    process_flag(trap_exit, true),
    Metadata = maps:get(connection_metadata, Opts, #{}),
    Validator = maps:get(validator, Opts, undefined),
    maybe
        ok ?= check_options(Opts),
        {ok, Compression} ?=
            case trevrpc_compression:encode(maps:get(compression, Opts, #{})) of
                {ok, Encoded} -> {ok, Encoded};
                {error, Message} -> {error, {compression, Message}}
            end,
        ok ?=
            case trevrpc_metadata:validate(Metadata) of
                ok -> ok;
                {error, Invalid} -> {error, {connection_metadata, Invalid}}
            end,
        ok ?=
            case trevrpc_validator:check(Validator) of
                ok -> ok;
                error -> {error, {invalid_option, validator}}
            end,
        {ok, Sessions, Addr} ?= sessions(Opts),
        Options = maps:merge(options(Opts, Addr, Sessions), Compression),
        ok = trevrpc_validator:install(Validator),
        %% Counted before the connection starts, which can get its tickets before
        %% this process runs on.
        Tickets = trevrpc_nif:sessions_tickets(Sessions),
        ok = trevrpc_nif:channel_connect(Options),
        {ok, #state{
            options = Options,
            early = is_map_key(session, Opts),
            sessions = Sessions,
            tickets = Tickets,
            addr = Addr
        }}
    end.

check_options(Opts) ->
    Early = maps:get(early_data, Opts, false),
    Checks = [
        {field_compression, is_boolean(maps:get(field_compression, Opts, true))},
        {early_data, is_boolean(Early)},
        {congestion_control,
            trevrpc_server:is_congestion_control(maps:get(congestion_control, Opts, cubic))},
        {verify, is_boolean(maps:get(verify, Opts, true))},
        {transport, lists:member(maps:get(transport, Opts, auto), [auto, quic, tcp])},
        {port, is_port_number(maps:get(port, Opts, 0))},
        {tcp_port, is_port_number(maps:get(tcp_port, Opts, 0))},
        {tcp_user_timeout,
            case maps:get(tcp_user_timeout, Opts, infinity) of
                infinity -> true;
                Timeout -> is_integer(Timeout) andalso Timeout > 0
            end},
        {session,
            case Opts of
                #{session := #{ticket := Ticket, addr := {_, Port}}} ->
                    Early =:= true andalso is_reference(Ticket) andalso is_integer(Port);
                #{session := _} ->
                    false;
                #{} ->
                    true
            end}
    ],
    case [Option || {Option, false} <- Checks] of
        [] -> ok;
        [Invalid | _] -> {error, {invalid_option, Invalid}}
    end.

%% The runtime would cut a larger one down to 16 bits.
is_port_number(Port) ->
    is_integer(Port) andalso Port >= 0 andalso Port =< 65535.

%% The TLS configuration and its sessions, and the address to dial: another
%% channel's, or new ones.
sessions(#{session := #{ticket := Sessions, addr := Addr}}) ->
    {ok, Sessions, Addr};
sessions(#{host := Host, port := Port} = Opts) ->
    maybe
        {ok, Roots} ?= roots(Opts),
        {ok, Sessions} ?= trevrpc_nif:sessions_new(Roots),
        {ok, Sessions, {Host, Port}}
    end.

%% The certificates that the server's must chain to, or `undefined` to take any.
roots(#{verify := false}) ->
    {ok, undefined};
roots(#{cacerts := CaCerts}) ->
    {ok, CaCerts};
roots(#{cacertfile := File}) ->
    trevrpc_certificate:read_certificates(File);
roots(#{}) ->
    try
        {ok, [Der || {cert, Der, _Decoded} <- public_key:cacerts_get()]}
    catch
        error:Reason -> {error, Reason}
    end.

options(Opts, {Host, Port} = Addr, Sessions) ->
    Tcp =
        case {maps:get(tcp_host, Opts, Host), maps:get(tcp_port, Opts, Port)} of
            Addr -> #{};
            {TcpHost, TcpPort} -> #{tcp_host => {host(TcpHost), TcpPort}}
        end,
    Named =
        case Opts of
            #{server_name := Name} -> #{server_name => unicode:characters_to_binary(Name)};
            #{} -> #{}
        end,
    Defaults = #{connect_timeout => ?CONNECT_TIMEOUT},
    maps:merge(maps:merge(Defaults, maps:with(?PASSED, Opts)), (maps:merge(Named, Tcp))#{
        url => url(host(Host), Port),
        sessions => Sessions
    }).

url(Host, Port) ->
    Bracketed =
        case binary:match(Host, <<":">>) of
            nomatch -> Host;
            _ -> [$[, Host, $]]
        end,
    iolist_to_binary(["https://", Bracketed, $:, integer_to_list(Port)]).

%% A host as the library resolves it: a name, or an address without brackets.
host(Host) when is_tuple(Host) -> list_to_binary(inet:ntoa(Host));
host(Host) when is_atom(Host) -> atom_to_binary(Host);
host(Host) -> unicode:characters_to_binary(Host).

-spec handle_call(term(), gen_server:from(), #state{}) ->
    {reply, term(), #state{}} | {noreply, #state{}} | {stop, normal, ok, #state{}}.
handle_call({wait, ready, _Timeout}, _From, #state{state = {ready, _}} = State) ->
    {reply, ok, State};
handle_call({wait, resource, _Timeout}, _From, #state{resource = Resource} = State) when
    Resource =/= undefined
->
    {reply, {ok, Resource}, State};
handle_call({wait, resource, _Timeout}, _From, #state{early = false} = State) ->
    {reply, {error, trevrpc_status:new(unavailable, <<"channel is connecting">>)}, State};
handle_call({wait, What, Timeout}, From, #state{waiting = Waiting} = State) ->
    Ref =
        case Timeout of
            infinity -> make_ref();
            _ -> erlang:start_timer(Timeout, self(), waited)
        end,
    {noreply, State#state{waiting = Waiting#{Ref => {What, From}}}};
handle_call(close, _From, State) ->
    {stop, normal, ok, State};
handle_call(generation, _From, #state{state = {ready, Generation}} = State) ->
    {reply, Generation, State};
handle_call(generation, _From, State) ->
    {reply, 0, State};
handle_call(transport, _From, #state{state = {ready, _}, resource = Resource} = State) ->
    {reply, current(trevrpc_nif:channel_transport(Resource)), State};
handle_call(transport, _From, State) ->
    {reply, none, State};
handle_call(connection_stats, _From, #state{state = {ready, _}, resource = Resource} = State) ->
    Stats =
        case trevrpc_nif:channel_stats(Resource) of
            {unknown, _} -> none;
            Encoded -> trevrpc_connection_stats:decode(Encoded)
        end,
    {reply, Stats, State};
handle_call(connection_stats, _From, State) ->
    {reply, none, State};
handle_call(datagram_stats, _From, #state{state = {ready, _}, resource = Resource} = State) ->
    Stats =
        case trevrpc_nif:channel_transport(Resource) of
            quic -> #{delivered => trevrpc_nif:channel_datagrams(Resource)};
            _ -> none
        end,
    {reply, Stats, State};
handle_call(datagram_stats, _From, State) ->
    {reply, none, State};
handle_call(session, _From, #state{sessions = Sessions, tickets = Before, addr = Addr} = State) ->
    case trevrpc_nif:sessions_tickets(Sessions) > Before of
        true -> {reply, #{ticket => Sessions, addr => Addr}, State};
        false -> {reply, undefined, State}
    end;
handle_call({subscribe, Pid}, _From, #state{subscribers = Subscribers} = State) ->
    Pid ! {trevrpc_channel, self(), State#state.state},
    case lists:member(Pid, maps:values(Subscribers)) of
        true ->
            {reply, ok, State};
        false ->
            Monitor = monitor(process, Pid),
            {reply, ok, State#state{subscribers = Subscribers#{Monitor => Pid}}}
    end;
handle_call({unsubscribe, Pid}, _From, #state{subscribers = Subscribers} = State) ->
    {Gone, Left} = maps:fold(
        fun
            (Monitor, Subscriber, {Gone, Left}) when Subscriber =:= Pid -> {[Monitor | Gone], Left};
            (Monitor, Subscriber, {Gone, Left}) -> {Gone, Left#{Monitor => Subscriber}}
        end,
        {[], #{}},
        Subscribers
    ),
    _ = [demonitor(Monitor, [flush]) || Monitor <- Gone],
    {reply, ok, State#state{subscribers = Left}};
handle_call({set_connection_metadata, Metadata}, _From, #state{resource = undefined} = State) ->
    #state{options = Options} = State,
    {reply, ok, State#state{options = Options#{connection_metadata => Metadata}}};
handle_call({set_connection_metadata, Metadata}, _From, #state{resource = Resource} = State) ->
    case trevrpc_nif:channel_set_metadata(Resource, Metadata) of
        ok -> {reply, ok, State};
        {error, Status} -> {reply, {error, trevrpc_nif:status(Status)}, State}
    end.

current(unknown) -> none;
current(Transport) -> Transport.

-spec handle_cast(term(), #state{}) -> {noreply, #state{}}.
handle_cast(_Message, State) ->
    {noreply, State}.

-spec handle_info(term(), #state{}) -> {noreply, #state{}} | {stop, term(), #state{}}.
handle_info({trevrpc_nif, connected, Resource}, #state{options = Options} = State) ->
    %% Metadata set while this attempt ran.
    _ =
        case Options of
            #{connection_metadata := Metadata} ->
                trevrpc_nif:channel_set_metadata(Resource, Metadata);
            #{} ->
                ok
        end,
    {noreply, answer(resource, {ok, Resource}, State#state{resource = Resource})};
handle_info({trevrpc_nif, failed, Status}, #state{attempts = Attempts} = State) ->
    %% The runtime's channel reconnects by itself only once it connected.
    Delay = min(?MAX_RETRY, ?FIRST_RETRY bsl min(Attempts, 16)),
    _ = erlang:send_after(Delay - rand:uniform(Delay div 5), self(), connect),
    Failure = trevrpc_nif:status(Status),
    {noreply, State#state{attempts = Attempts + 1, failure = Failure}};
handle_info(connect, #state{options = Options} = State) ->
    ok = trevrpc_nif:channel_connect(Options),
    {noreply, State};
handle_info({trevrpc_nif, state, ready, Generation}, State) ->
    {noreply, answer(ready, ok, changed({ready, Generation}, State))};
handle_info({trevrpc_nif, state, Phase, _Generation}, State) ->
    {noreply, changed(Phase, State)};
handle_info({timeout, Timer, waited}, #state{waiting = Waiting} = State) ->
    case maps:take(Timer, Waiting) of
        {{_What, From}, Left} ->
            gen_server:reply(From, {error, unready(State)}),
            {noreply, State#state{waiting = Left}};
        error ->
            {noreply, State}
    end;
handle_info({'DOWN', Monitor, process, _Pid, _Reason}, #state{subscribers = Subscribers} = State) ->
    {noreply, State#state{subscribers = maps:remove(Monitor, Subscribers)}};
handle_info({'EXIT', _From, normal}, State) ->
    {noreply, State};
handle_info({'EXIT', _From, Reason}, State) ->
    {stop, Reason, State};
handle_info(_Message, State) ->
    {noreply, State}.

%% Why a channel that did not get ready in time did not.
unready(#state{failure = undefined}) ->
    trevrpc_status:new(unavailable, <<"channel is not ready">>);
unready(#state{failure = Failure}) ->
    trevrpc_status:new(
        unavailable, <<"channel is not ready: ", (trevrpc_status:message(Failure))/binary>>
    ).

answer(What, Answer, #state{waiting = Waiting} = State) ->
    Left = maps:filter(
        fun
            (Ref, {Asked, From}) when Asked =:= What ->
                _ = erlang:cancel_timer(Ref),
                gen_server:reply(From, Answer),
                false;
            (_Ref, _Other) ->
                true
        end,
        Waiting
    ),
    State#state{waiting = Left}.

changed(New, #state{state = New} = State) ->
    State;
changed(New, #state{subscribers = Subscribers} = State) ->
    _ = [Pid ! {trevrpc_channel, self(), New} || Pid <- maps:values(Subscribers)],
    State#state{state = New}.

-spec terminate(term(), #state{}) -> ok.
terminate(_Reason, #state{resource = Resource, waiting = Waiting} = State) ->
    _ = Resource =:= undefined orelse trevrpc_nif:channel_close(Resource),
    ok = trevrpc_validator:uninstall(),
    _ = [gen_server:reply(From, {error, closed_status()}) || {_, From} <- maps:values(Waiting)],
    _ = changed(closed, State),
    ok.
