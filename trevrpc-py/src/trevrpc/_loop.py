"""How the runtime's threads reach an asyncio event loop."""

from __future__ import annotations

import asyncio
import contextlib
import sys
import weakref

from . import _native

_reactors: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _native.Reactor] = (
    weakref.WeakKeyDictionary()
)


def reactor(loop: asyncio.AbstractEventLoop) -> _native.Reactor:
    """What resolves the futures of `loop` that the runtime completes. A loop has one, which it
    keeps until it is garbage-collected: every channel of the loop shares it.

    The runtime wakes the loop once for all it completed since the loop last looked: through a
    socket the loop watches, which costs the least, or on a loop that cannot watch sockets, such as
    Windows's default one, from a thread that calls into the loop."""
    known = _reactors.get(loop)
    if known is None:
        known = _reactors[loop] = _watched(loop) or _notified(loop)
    return known


def _watched(loop: asyncio.AbstractEventLoop) -> _native.Reactor | None:
    if sys.platform != "win32":
        with contextlib.suppress(NotImplementedError):
            watched = _native.Reactor()
            loop.add_reader(watched.fileno(), watched.drain)
            return watched
    return None


def _notified(loop: asyncio.AbstractEventLoop) -> _native.Reactor:
    # The thread must keep neither the loop nor its reactor, whose end ends the thread.
    weak = weakref.ref(loop)

    def notify() -> None:
        loop = weak()
        known = _reactors.get(loop) if loop is not None else None
        if loop is not None and known is not None:
            loop.call_soon_threadsafe(known.drain)

    return _native.Reactor(notify)
