-module(trevrpc_telemetry).
-moduledoc """
The server's call metrics, as `telemetry` events.

A server started with `telemetry => true` (see `m:trevrpc_server`)
emits two events for every call whose REQUEST arrived, whatever
becomes of it, calls that the protocol's checks, the admission, the
authorizer or an unknown method rejected before a handler ran included,
as the Go and Rust servers' metrics see them:

- `[trevrpc, server, call, start]`, with the measurements
  `monotonic_time` and `system_time`, when the REQUEST arrived, in native
  units.
- `[trevrpc, server, call, stop]`, once the call ended, with the
  measurements `duration` (native units since the REQUEST arrived),
  `monotonic_time`, and `request_body_len` and `response_body_len`, the
  bytes of a call's single request and single response messages (0 for
  a direction that streams, and for a message that never came).

Both have the metadata `method` (the path), `service`, `method_name`,
`kind`, `registered`, `peer` (the client's address, or `undefined`),
`transport` (the `t:trevrpc:transport/0` the call came in on, always
known, unlike `peer`, so never `undefined`) and `telemetry_span_context`,
a reference shared by a call's two events; the
stop event also has `status`, the status the call ended with, which is
what the client got, except that an `internal` one keeps the message the
client does not see. `registered` is false when the server has no such
method: `method`, `service` and `method_name` are then whatever the
client sent, unchecked (empty for a REQUEST that did not decode), so
metrics should not use them as labels. A call that its deadline, the
client, the server's shutdown or the end of its connection stopped
still emits its stop, with `deadline_exceeded`, `cancelled` or
`unavailable`.

```erlang
telemetry:attach(my_metrics, [trevrpc, server, call, stop],
    fun(_Event, #{duration := Duration}, #{status := Status, registered := true} = Meta, _) ->
        record(maps:get(method, Meta), trevrpc_status:code(Status), Duration);
       (_Event, _Measurements, _Meta, _) ->
        ok
    end, []).
```

Each call's events are emitted once and in pairs, however it ended, by one
of the server's telemetry processes, one per scheduler. Handlers run inline
there, so one that blocks delays the events of other calls, though never the
calls; `telemetry` detaches one that crashes. Neither event holds the
request's metadata or messages.
""".

-export([loop/1]).

-define(START, [trevrpc, server, call, start]).
-define(STOP, [trevrpc, server, call, stop]).

%% Emits the events of the calls that the runtime reports to this process:
%% `Calls` has the metadata of those that started.
-doc false.
-spec loop(#{pos_integer() => {integer(), map()}}) -> no_return().
loop(Calls) ->
    receive
        {started, Call, At, Reported} ->
            Now = erlang:monotonic_time(),
            Age = erlang:convert_time_unit(trevrpc_nif:now() - At, nanosecond, native),
            Started = Now - Age,
            Meta = meta(Reported),
            telemetry:execute(
                ?START,
                #{monotonic_time => Started, system_time => Started + erlang:time_offset()},
                Meta
            ),
            loop(Calls#{Call => {Started, Meta}});
        {finished, Call, Elapsed, Status, RequestBytes, ResponseBytes} ->
            {{Started, Meta}, Rest} = maps:take(Call, Calls),
            Duration = erlang:convert_time_unit(Elapsed, nanosecond, native),
            telemetry:execute(
                ?STOP,
                #{
                    duration => Duration,
                    monotonic_time => Started + Duration,
                    request_body_len => RequestBytes,
                    response_body_len => ResponseBytes
                },
                Meta#{status => trevrpc_nif:status(Status)}
            ),
            loop(Rest)
    end.

meta({Service, Name, Kind, Registered, Peer, Transport}) ->
    #{
        method =>
            case Service of
                <<>> -> <<>>;
                _ -> <<$/, Service/binary, $/, Name/binary>>
            end,
        service => Service,
        method_name => Name,
        kind =>
            case Kind of
                undefined -> undefined;
                _ -> trevrpc_method:from_kind(Kind)
            end,
        registered => Registered,
        peer => Peer,
        transport => Transport,
        telemetry_span_context => make_ref()
    }.
