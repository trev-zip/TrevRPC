-module(qmux_binary).
-moduledoc """
Received data that may wait in a mailbox or a buffer.

A slice of a received record, packet or socket read keeps all of it in
memory. Flow control counts only the slice, so a peer that sends slivers of
data among padding, or among the data of streams that are read, would hold
far more memory than its credit in a stream that nobody reads. Unpinned
data keeps at most 4 times what flow control counts.
""".

-export([unpin/1]).

%% How many times its own size a slice may keep in memory. Copying only below
%% that leaves bulk data, which fills most of what carries it, uncopied.
-define(MAX_PINNED, 4).

-doc """
`Data`, copied out of the binary it is a slice of if that is more than 4
times as large.
""".
-spec unpin(binary()) -> binary().
unpin(Data) ->
    case binary:referenced_byte_size(Data) > ?MAX_PINNED * byte_size(Data) of
        true -> binary:copy(Data);
        false -> Data
    end.
