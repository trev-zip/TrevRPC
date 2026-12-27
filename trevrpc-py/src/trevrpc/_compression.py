"""Compression settings of a channel, and which messages may be compressed. The runtime negotiates
and compresses; see the wiki's Compression page."""

from __future__ import annotations

import functools
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from protobuf import DescMessage

from . import _native

DEFAULT_STREAM_COMPRESSION_MEMORY = 96 * 1024 * 1024
"""A channel's default budget: room for 64 bidirectional calls that compress both directions
with zstd and field compression, about 1.2 MiB each."""


@dataclass(frozen=True, slots=True)
class Dictionary:
    """A zstd dictionary, as `zstd --train` writes them, and the protobuf message types it
    compresses, by full name. One without message types is offered and accepted, but this peer
    compresses nothing with it."""

    data: bytes
    messages: Sequence[str] = ()


class Compression:
    """Compression settings for a channel: dictionaries and the zstd level.

    Compression without a dictionary and stream compression need no settings; the level applies to
    them too. `level` is 1 by default, and 0 means 1, as in the other runtimes, not libzstd's
    default of 3. Raises `ValueError` for an invalid dictionary, an ID used twice, or a message
    type in two dictionaries.
    """

    __slots__ = ("level", "native")

    def __init__(self, dictionaries: Iterable[Dictionary] = (), *, level: int = 1) -> None:
        self.level = level or 1
        self.native = _native.Compression(
            self.level, [(d.data, list(d.messages)) for d in dictionaries]
        )
        """The settings as the runtime takes them."""


@functools.cache
def redacted(message: DescMessage) -> bool:
    """Whether a message type contains a field marked `debug_redact`, directly or in a nested
    message. Such types neither compress without a dictionary nor stream-compress."""
    seen: set[str] = set()

    def walk(desc: DescMessage) -> bool:
        if desc.type_name in seen:
            return False
        seen.add(desc.type_name)
        for f in desc.fields:
            options = f.proto.options
            if options is not None and options.debug_redact:
                return True
            value = f.value
            nested = getattr(value, "message", None) or getattr(value, "element", None)
            if nested is None:
                nested = getattr(value, "value", None)
            if isinstance(nested, DescMessage) and walk(nested):
                return True
        return False

    return walk(message)
