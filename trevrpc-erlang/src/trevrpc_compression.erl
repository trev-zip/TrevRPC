-module(trevrpc_compression).
-moduledoc """
How messages may be compressed: the dictionaries of a server or a channel, and
what a method's schema allows without one. See the wiki's Compression page.
""".

-export([encode/1, directions/1]).

-export_type([settings/0, dictionary/0, mode/0, directions/0]).

%% The `compression` option of servers and channels: the zstd dictionaries that
%% messages may be compressed with, and the compression level (1 by default).
-type settings() :: #{
    dictionaries => [dictionary()],
    level => integer()
}.

%% A dictionary as `zstd --train` writes it, and the full names of the message
%% types it compresses. A type may be in one dictionary only. Peers that hold
%% the dictionary, by the ID in its header, get those messages compressed with
%% it.
-type dictionary() :: #{data := binary(), messages => [binary()]}.

%% How a method's messages may be compressed without a dictionary, from the
%% `compression` of its `trevrpc.method` schema option: not at all (`none`,
%% for COMPRESSION_UNSPECIFIED), one message at a time (`message`, for
%% COMPRESSION_MESSAGE), or also with one zstd context per call (`stream`,
%% for COMPRESSION_STREAM). A map sets the two directions apart, so that a
%% direction whose message type has a field marked `debug_redact` can be
%% `none`.
-type mode() :: none | message | stream.
-type directions() :: mode() | #{requests => mode(), responses => mode()}.

-doc false.
-spec encode(settings()) -> {ok, map()} | {error, binary()}.
encode(#{} = Settings) ->
    try
        Encoded = #{
            dictionaries => [
                {iolist_to_binary(Data), maps:get(messages, Dictionary, [])}
             || #{data := Data} = Dictionary <- maps:get(dictionaries, Settings, [])
            ],
            level => maps:get(level, Settings, 0)
        },
        case trevrpc_nif:compression_check(Encoded) of
            ok -> {ok, Encoded};
            {error, Message} -> {error, Message}
        end
    catch
        error:_ -> {error, <<"invalid compression settings">>}
    end;
encode(_Settings) ->
    {error, <<"invalid compression settings">>}.

%% The modes of the requests and the responses. Raises for what is no
%% directions/0.
-doc false.
-spec directions(directions()) -> {mode(), mode()}.
directions(#{} = Directions) ->
    {mode(maps:get(requests, Directions, none)), mode(maps:get(responses, Directions, none))};
directions(Mode) ->
    {mode(Mode), mode(Mode)}.

mode(Mode) when Mode =:= none; Mode =:= message; Mode =:= stream -> Mode;
mode(Other) -> erlang:error({badarg, {compression, Other}}).
