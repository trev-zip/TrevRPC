-module(trevrpc_nif).
-moduledoc false.

%% The functions of trevrpc-rust/crates/trevrpc-nif, which documents them, and
%% the conversions of what they take and return. None of them waits but those
%% on dirty schedulers.

-on_load(load/0).

-nifs([
    server_start/4,
    server_stop/1,
    server_wait/1,
    admission_reply/2,
    admission_start/2,
    certificate_reply/2,
    authorization_start/1,
    authorization_reply/2,
    call_start/1,
    call_ack/1,
    call_await/2,
    call_send_small/3,
    call_send_large/3,
    call_headers/2,
    call_finish_small/3,
    call_finish_large/3,
    call_fail/2,
    call_on_finish/2,
    call_info/1,
    call_client_certificates/1,
    call_stats/1,
    call_counts/1,
    call_priority/1,
    call_set_priority/2,
    call_supersede/2,
    http_start/1,
    http_read/1,
    http_respond/3,
    http_send_small/3,
    http_send_large/3,
    development_new/1,
    development_info/1,
    compression_check/1,
    sessions_new/1,
    sessions_tickets/1,
    channel_connect/1,
    channel_close/1,
    channel_transport/1,
    channel_stats/1,
    channel_datagrams/1,
    channel_set_metadata/2,
    unary_start_small/4,
    unary_start_large/4,
    stream_start_small/5,
    stream_start_large/5,
    stream_send_small/3,
    stream_send_large/3,
    stream_finish/1,
    stream_ack/1,
    stream_await/2,
    stream_unawait/1,
    stream_supersede/2,
    stream_set_priority/2,
    cancel_call/1,
    log_events/1,
    now/0
]).

-export([
    server_start/4,
    server_stop/1,
    server_wait/1,
    admission_reply/2,
    admission_start/2,
    certificate_reply/2,
    authorization_start/1,
    authorization_reply/2,
    call_start/1,
    call_ack/1,
    call_await/2,
    call_send/3,
    call_headers/2,
    call_finish/3,
    call_fail/2,
    call_on_finish/2,
    call_info/1,
    call_client_certificates/1,
    call_stats/1,
    call_counts/1,
    call_priority/1,
    call_set_priority/2,
    call_supersede/2,
    http_start/1,
    http_read/1,
    http_respond/3,
    http_send/3,
    development_new/1,
    development_info/1,
    compression_check/1,
    sessions_new/1,
    sessions_tickets/1,
    channel_connect/1,
    channel_close/1,
    channel_transport/1,
    channel_stats/1,
    channel_datagrams/1,
    channel_set_metadata/2,
    unary_start/4,
    stream_start/5,
    stream_send/3,
    stream_finish/1,
    stream_ack/1,
    stream_await/2,
    stream_unawait/1,
    stream_supersede/2,
    stream_set_priority/2,
    cancel_call/1,
    log_events/1,
    now/0
]).
-export([keep/1, priority/1, encode_priority/1, tag/1, status/1, encode_status/1]).
-export([package/2]).

-export_type([resource/0]).

-type resource() :: reference().
-type encoded_status() :: {non_neg_integer(), binary(), map(), [{binary(), binary()}]}.
-type tag() :: trevrpc_message_options:tag() | undefined.

load() ->
    maybe
        {ok, Path} ?= library(),
        ok ?= erlang:load_nif(Path, 0),
        trevrpc_log:start()
    end.

%% The library, without its extension: the one TREVRPC_NIF names, such as one
%% that cargo just built, or the application's own, which builds from source
%% have, or that of the Hex package for this platform, which trevrpc's own Hex
%% package depends on.
library() ->
    case os:getenv("TREVRPC_NIF") of
        false ->
            maybe
                error ?= library(trevrpc),
                {ok, Package} ?= package(os:type(), erlang:system_info(system_architecture)),
                error ?= library(Package),
                {error, {missing_package, Package}}
            end;
        File ->
            {ok, filename:rootname(File)}
    end.

library(Application) ->
    maybe
        Priv = [_ | _] ?= code:priv_dir(Application),
        Path = filename:join(Priv, "trevrpc_nif"),
        true ?= lists:any(fun(Type) -> filelib:is_regular(Path ++ Type) end, [".so", ".dll"]),
        {ok, Path}
    else
        _ -> error
    end.

%% The Hex package with the library for a platform, by its os:type/0 and
%% system_architecture (see native/targets.nix).
-spec package({atom(), atom()}, string()) ->
    {ok, atom()} | {error, {unsupported_platform, string()}}.
package({OsFamily, OsName}, Architecture) ->
    [Cpu | _] = string:split(Architecture, "-"),
    Musl = string:find(Architecture, "musl") =/= nomatch,
    case {OsFamily, OsName, Cpu} of
        {unix, linux, "x86_64"} when Musl -> {ok, trevrpc_native_linux_musl_x86_64};
        {unix, linux, "x86_64"} -> {ok, trevrpc_native_linux_x86_64};
        {unix, linux, "aarch64"} when Musl -> {ok, trevrpc_native_linux_musl_aarch64};
        {unix, linux, "aarch64"} -> {ok, trevrpc_native_linux_aarch64};
        {unix, darwin, "aarch64"} -> {ok, trevrpc_native_macos_aarch64};
        %% What config.guess calls it on some versions of macOS.
        {unix, darwin, "arm"} -> {ok, trevrpc_native_macos_aarch64};
        {win32, _, "x86_64"} -> {ok, trevrpc_native_windows_x86_64};
        _ -> {error, {unsupported_platform, Architecture}}
    end.

-spec server_start(map(), tuple(), [tuple()], {[pid()], [pid()]}) ->
    {ok, resource(), inet:port_number(), inet:port_number() | undefined}
    | {error, eaddrinuse | binary()}.
server_start(_Options, _Credentials, _Routes, _Processes) -> erlang:nif_error(not_loaded).
-spec server_stop(resource()) -> ok.
server_stop(_Server) -> erlang:nif_error(not_loaded).
-spec server_wait(resource()) -> ok | closed.
server_wait(_Server) -> erlang:nif_error(not_loaded).
-spec admission_reply(resource(), boolean()) -> ok.
admission_reply(_Admission, _Admitted) -> erlang:nif_error(not_loaded).
-spec admission_start(resource(), pid()) -> ok | cancelled.
admission_start(_Admission, _Process) -> erlang:nif_error(not_loaded).
-spec certificate_reply(resource(), {[binary(), ...], binary()} | undefined) ->
    ok | {error, binary()}.
certificate_reply(_Resolution, _Certificate) -> erlang:nif_error(not_loaded).
-spec authorization_start(resource()) -> ok | cancelled.
authorization_start(_Authorization) -> erlang:nif_error(not_loaded).
-spec authorization_reply(resource(), ok | encoded_status()) -> ok.
authorization_reply(_Authorization, _Answer) -> erlang:nif_error(not_loaded).
-spec call_start(resource()) -> ok | cancelled.
call_start(_Call) -> erlang:nif_error(not_loaded).
-spec call_ack(resource()) -> ok.
call_ack(_Call) -> erlang:nif_error(not_loaded).
-spec call_await(resource(), pos_integer()) -> ok.
call_await(_Call, _Message) -> erlang:nif_error(not_loaded).
-spec call_send(resource(), iodata(), tag()) -> ok | wait | closed.
call_send(Call, Message, Tag) ->
    case is_large(Message) of
        false -> call_send_small(Call, Message, Tag);
        true -> call_send_large(Call, Message, Tag)
    end.
-spec call_send_small(resource(), iodata(), tag()) -> ok | wait | closed.
call_send_small(_Call, _Message, _Tag) -> erlang:nif_error(not_loaded).
-spec call_send_large(resource(), iodata(), tag()) -> ok | wait | closed.
call_send_large(_Call, _Message, _Tag) -> erlang:nif_error(not_loaded).
-spec call_headers(resource(), map()) -> ok | {error, encoded_status()}.
call_headers(_Call, _Headers) -> erlang:nif_error(not_loaded).
-spec call_finish(resource(), iodata() | undefined, map()) -> ok.
call_finish(Call, Message, Trailers) ->
    case is_large(Message) of
        false -> call_finish_small(Call, Message, Trailers);
        true -> call_finish_large(Call, Message, Trailers)
    end.
-spec call_finish_small(resource(), iodata() | undefined, map()) -> ok.
call_finish_small(_Call, _Message, _Trailers) -> erlang:nif_error(not_loaded).
-spec call_finish_large(resource(), iodata() | undefined, map()) -> ok.
call_finish_large(_Call, _Message, _Trailers) -> erlang:nif_error(not_loaded).
-spec call_fail(resource(), encoded_status()) -> ok.
call_fail(_Call, _Status) -> erlang:nif_error(not_loaded).
-spec call_on_finish(resource(), trevrpc_server:finish()) ->
    ok | {ended, {ok | encoded_status(), non_neg_integer()}}.
call_on_finish(_Call, _Finish) -> erlang:nif_error(not_loaded).
-spec call_info(resource()) ->
    {trevrpc:transport(), {inet:ip_address(), inet:port_number()} | undefined, boolean()}.
call_info(_Call) -> erlang:nif_error(not_loaded).
-spec call_client_certificates(resource()) -> [public_key:der_encoded()].
call_client_certificates(_Call) -> erlang:nif_error(not_loaded).
-spec call_stats(resource()) -> {trevrpc:transport(), [non_neg_integer() | undefined]}.
call_stats(_Call) -> erlang:nif_error(not_loaded).
-spec call_counts(resource()) ->
    {
        Datagrams :: non_neg_integer(),
        MessageStreams :: non_neg_integer(),
        Stream :: non_neg_integer(),
        Field :: non_neg_integer(),
        Plain :: non_neg_integer(),
        Dictionary :: non_neg_integer()
    }.
call_counts(_Call) -> erlang:nif_error(not_loaded).
-spec call_priority(resource()) -> non_neg_integer() | undefined.
call_priority(_Call) -> erlang:nif_error(not_loaded).
-spec call_set_priority(resource(), non_neg_integer()) -> ok.
call_set_priority(_Call, _Priority) -> erlang:nif_error(not_loaded).
-spec call_supersede(resource(), [trevrpc_message_options:filter()]) -> ok.
call_supersede(_Call, _Filters) -> erlang:nif_error(not_loaded).
-spec http_start(resource()) -> ok | cancelled.
http_start(_Request) -> erlang:nif_error(not_loaded).
-spec http_read(resource()) -> ok | closed.
http_read(_Request) -> erlang:nif_error(not_loaded).
-spec http_respond(resource(), 100..999, [{iodata(), iodata()}]) -> ok | closed.
http_respond(_Request, _Status, _Headers) -> erlang:nif_error(not_loaded).
-spec http_send(resource(), iodata(), boolean()) -> ok | wait | closed.
http_send(Request, Data, Fin) ->
    case is_large(Data) of
        false -> http_send_small(Request, Data, Fin);
        true -> http_send_large(Request, Data, Fin)
    end.
-spec http_send_small(resource(), iodata(), boolean()) -> ok | wait | closed.
http_send_small(_Request, _Data, _Fin) -> erlang:nif_error(not_loaded).
-spec http_send_large(resource(), iodata(), boolean()) -> ok | wait | closed.
http_send_large(_Request, _Data, _Fin) -> erlang:nif_error(not_loaded).
-spec development_new([binary()]) -> {ok, resource()} | {error, binary()}.
development_new(_Hosts) -> erlang:nif_error(not_loaded).
-spec development_info(resource()) -> {ok, [<<_:256>>, ...], binary()} | {error, binary()}.
development_info(_Certificate) -> erlang:nif_error(not_loaded).
-spec compression_check(map()) -> ok | {error, binary()}.
compression_check(_Settings) -> erlang:nif_error(not_loaded).
-spec sessions_new([public_key:der_encoded()] | undefined) ->
    {ok, resource()} | {error, no_certificate}.
sessions_new(_Roots) -> erlang:nif_error(not_loaded).
-spec sessions_tickets(resource()) -> non_neg_integer().
sessions_tickets(_Sessions) -> erlang:nif_error(not_loaded).
-spec channel_connect(map()) -> ok.
channel_connect(_Options) -> erlang:nif_error(not_loaded).
-spec channel_close(resource()) -> ok.
channel_close(_Channel) -> erlang:nif_error(not_loaded).
-spec channel_transport(resource()) -> quic | qmux | unknown.
channel_transport(_Channel) -> erlang:nif_error(not_loaded).
-spec channel_stats(resource()) ->
    {trevrpc:transport() | unknown, [non_neg_integer() | undefined]}.
channel_stats(_Channel) -> erlang:nif_error(not_loaded).
-spec channel_datagrams(resource()) -> non_neg_integer().
channel_datagrams(_Channel) -> erlang:nif_error(not_loaded).
-spec channel_set_metadata(resource(), map()) -> ok | {error, encoded_status()}.
channel_set_metadata(_Channel, _Metadata) -> erlang:nif_error(not_loaded).
-spec unary_start(resource(), binary(), iodata(), tuple()) -> {pos_integer(), resource()}.
unary_start(Channel, Method, Request, Options) ->
    case is_large(Request) of
        false -> unary_start_small(Channel, Method, Request, Options);
        true -> unary_start_large(Channel, Method, Request, Options)
    end.
-spec unary_start_small(resource(), binary(), iodata(), tuple()) -> {pos_integer(), resource()}.
unary_start_small(_Channel, _Method, _Request, _Options) -> erlang:nif_error(not_loaded).
-spec unary_start_large(resource(), binary(), iodata(), tuple()) -> {pos_integer(), resource()}.
unary_start_large(_Channel, _Method, _Request, _Options) -> erlang:nif_error(not_loaded).
-spec stream_start(resource(), binary(), 1..3, iodata(), tuple()) -> {pos_integer(), resource()}.
stream_start(Channel, Method, Kind, Request, Options) ->
    case is_large(Request) of
        false -> stream_start_small(Channel, Method, Kind, Request, Options);
        true -> stream_start_large(Channel, Method, Kind, Request, Options)
    end.
-spec stream_start_small(resource(), binary(), 1..3, iodata(), tuple()) ->
    {pos_integer(), resource()}.
stream_start_small(_Channel, _Method, _Kind, _Request, _Options) -> erlang:nif_error(not_loaded).
-spec stream_start_large(resource(), binary(), 1..3, iodata(), tuple()) ->
    {pos_integer(), resource()}.
stream_start_large(_Channel, _Method, _Kind, _Request, _Options) -> erlang:nif_error(not_loaded).
-spec stream_send(resource(), iodata(), tag()) -> ok | wait | {error, encoded_status()}.
stream_send(Call, Message, Tag) ->
    case is_large(Message) of
        false -> stream_send_small(Call, Message, Tag);
        true -> stream_send_large(Call, Message, Tag)
    end.
-spec stream_send_small(resource(), iodata(), tag()) -> ok | wait | {error, encoded_status()}.
stream_send_small(_Call, _Message, _Tag) -> erlang:nif_error(not_loaded).
-spec stream_send_large(resource(), iodata(), tag()) -> ok | wait | {error, encoded_status()}.
stream_send_large(_Call, _Message, _Tag) -> erlang:nif_error(not_loaded).
-spec stream_finish(resource()) -> ok.
stream_finish(_Call) -> erlang:nif_error(not_loaded).
-spec stream_ack(resource()) -> ok.
stream_ack(_Call) -> erlang:nif_error(not_loaded).
-spec stream_await(resource(), pos_integer()) -> ok.
stream_await(_Call, _Part) -> erlang:nif_error(not_loaded).
-spec stream_unawait(resource()) -> ok.
stream_unawait(_Call) -> erlang:nif_error(not_loaded).
-spec stream_supersede(resource(), [trevrpc_message_options:filter()]) -> ok.
stream_supersede(_Call, _Filters) -> erlang:nif_error(not_loaded).
-spec stream_set_priority(resource(), non_neg_integer()) -> ok.
stream_set_priority(_Call, _Priority) -> erlang:nif_error(not_loaded).
-spec cancel_call(resource()) -> ok.
cancel_call(_Call) -> erlang:nif_error(not_loaded).
-spec log_events(0..4) -> ok.
log_events(_Level) -> erlang:nif_error(not_loaded).
-spec now() -> integer().
now() -> erlang:nif_error(not_loaded).

%% Whether copying a message would hold a scheduler up, so that a dirty one
%% should: a NIF should take less than a millisecond, and the copy and what
%% follows take about 0.7 microseconds per KiB.
is_large(undefined) -> false;
is_large(Message) -> iolist_size(Message) > 131072.

%% Keeps `Resource` alive until here: one that is not used any more can be
%% collected, which cancels its call. The compiler does not look into other
%% modules' functions.
-spec keep(term()) -> ok.
keep(_Resource) -> ok.

-spec priority(non_neg_integer() | undefined) -> trevrpc_priority:priority() | undefined.
priority(undefined) -> undefined;
priority(Encoded) -> #{urgency => Encoded bsr 1, incremental => Encoded band 1 =:= 1}.

-spec encode_priority(trevrpc_priority:spec()) -> {ok, non_neg_integer()} | error.
encode_priority(Spec) ->
    case trevrpc_priority:new(Spec) of
        {ok, #{urgency := Urgency, incremental := true}} -> {ok, Urgency * 2 + 1};
        {ok, #{urgency := Urgency}} -> {ok, Urgency * 2};
        error -> error
    end.

-spec tag(trevrpc_message_options:options()) -> tag().
tag(Options) when Options =:= #{} -> undefined;
tag(Options) -> trevrpc_message_options:normalize(Options).

%% A status, with metadata and details only if it has any; `ok` stands for the
%% one without either.
-spec status(ok | encoded_status()) -> trevrpc_status:status().
status(ok) ->
    trevrpc_status:ok();
status({Code, Message, Metadata, Details}) ->
    Status = trevrpc_status:new(trevrpc_status:from_int(Code), Message),
    maps:merge(
        Status,
        #{
            Key => Value
         || {Key, Value} <- [
                {metadata, Metadata},
                {details, [#{type => Type, value => Detail} || {Type, Detail} <- Details]}
            ],
            Value =/= #{},
            Value =/= []
        }
    ).

-spec encode_status(trevrpc_status:status()) -> encoded_status().
encode_status(Status) ->
    {
        trevrpc_status:to_int(trevrpc_status:code(Status)),
        trevrpc_status:message(Status),
        maps:get(metadata, Status, #{}),
        [
            {maps:get(type, Detail, <<>>), maps:get(value, Detail, <<>>)}
         || Detail <- maps:get(details, Status, [])
        ]
    }.
