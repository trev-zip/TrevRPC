"""What a connection does when its own code raises where no call would see it: in a callback the
event loop runs, or in a task of the connection's own.

asyncio hands such an exception to the loop's exception handler, which logs it and carries on, and
the connection stops sending without anything failing its calls, so a call without a deadline
waits forever. The transports catch it instead, log it with its traceback, close the connection,
and fail its calls with the error `internal_failure` returns. The channel then opens a new
connection for its next call.
"""

from __future__ import annotations

import logging

from ._status import Code, TrevRpcError

LOGGER = logging.getLogger("trevrpc")
"""The logger of the connections' internal failures."""


def internal_failure(transport: str, error: BaseException) -> TrevRpcError:
    """Logs `error`, which ended a `transport` connection, with its traceback, and returns the
    `INTERNAL` error that fails the connection's calls."""
    LOGGER.error("%s connection failed on an internal error", transport, exc_info=error)
    return TrevRpcError(
        Code.INTERNAL,
        f"transport failed: internal error: {type(error).__name__}: {error}",
    )
