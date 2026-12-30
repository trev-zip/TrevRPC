"""Calls: their options, and the request and response streams of one RPC."""

from __future__ import annotations

import asyncio
import contextlib
import math
import sys
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, Any, Protocol, Self, TypedDict, cast, override

from protobuf import Message

from ._arrival import MessageTiming
from ._message_options import UNTAGGED, MessageOptions, SupersedeFilter, message_options
from ._metadata import Metadata, MetadataInput, normalize_metadata
from ._method import Method, MethodKind, Priority
from ._status import Code, StatusDetail, TrevRpcError
from ._validator import MessageValidator

if TYPE_CHECKING:
    from . import _native


class CallOptions(TypedDict, total=False):
    """Options of one call, passed to a generated client's methods as keyword arguments."""

    timeout: float
    """Deadline for the whole call in seconds, from its start to its final status."""
    metadata: MetadataInput
    """Request metadata. Keys are lowercased; the `trevrpc-` prefix is reserved."""
    max_frame_size: int
    """Largest frame accepted or sent, in bytes: from 1 up to the channel's `max_frame_size`, which
    is the default (4 MiB). The channel's sizes the connection's receive windows, so a larger value
    raises `INVALID_ARGUMENT`."""
    max_response_messages: int
    """The most messages the response stream may have: one more fails the call with
    `RESOURCE_EXHAUSTED`. There is no limit by default. Like the two limits below, it guards against
    a server that streams without end, and has no effect on unary calls. A negative value raises
    `INVALID_ARGUMENT`."""
    max_response_stream_body_size: int
    """The most bytes the messages of the response stream may add up to, each at its decompressed
    size: a message that goes past it fails the call with `RESOURCE_EXHAUSTED`. There is no limit by
    default. A negative value raises `INVALID_ARGUMENT`."""
    stream_idle_timeout: float
    """How long, in seconds, the caller may wait for the next response message, or for the headers
    or the end, before the call fails with `UNAVAILABLE`. The time starts when the caller waits and
    nothing is there, and starts over with everything that arrives, so the caller may take its time
    between messages. A wait that is cancelled leaves the next one the rest of the time, and
    `on_response_headers` is no wait. There is no limit by default. A value that is not positive and
    finite raises `INVALID_ARGUMENT`."""
    on_response_headers: Callable[[Metadata], None]
    """Called with the response headers, empty when the server sent none: by a unary call with its
    response, and by a streaming call as soon as the headers, the first message or the final status
    arrive. A callback that raises fails the call."""
    on_response_metadata: Callable[[Metadata], None]
    """Called with the trailing metadata of a successful call's final status, before its result is
    returned or its responses end. A failed call reports its metadata on the `TrevRpcError`."""
    priority: Priority
    """The call's priority (see `Priority`), over its method's default. A priority whose urgency is
    not a non-negative integer, or whose incremental is not a bool, raises `INVALID_ARGUMENT`."""
    priority_updates: bool
    """Lets a server-streaming call change its priority while it runs, with `set_priority()`. The
    call holds its request side open for the changes until the response ends, instead of ending it
    with the request message, which costs an open stream and, on the server, a reader for the rest
    of the request. Servers of TrevRPC 1.14 and earlier wait for the end of the request before they
    run the call, so a call with this option stalls there until their request timeout: leave it off
    against them. Client-streaming and bidirectional calls can change their priority without it,
    until they close their requests, and unary calls cannot."""
    message_timing: bool
    """Records when each response message arrived, which `recv_timed()` and `timed()` return with
    it (see `MessageTiming`). It reads the clock once per read of the transport that brings bytes
    of the call, which a call that does not use the times need not pay for. It has no effect on
    unary and client-streaming calls, which have no timed receive."""


@dataclass(frozen=True, slots=True)
class Status:
    """A call's final OK status."""

    code: Code
    message: str
    metadata: Metadata


class CallChannel(Protocol):
    """What a call needs of its channel."""

    max_frame_size: int
    validator: MessageValidator | None

    def client_on(self, loop: asyncio.AbstractEventLoop) -> _native.Client | None:
        """The channel in the runtime, once it connected, for a call on `loop`."""
        ...

    async def connected(self) -> _native.Client:
        """Connects the channel unless it is connected."""
        ...

    def native_method(self, method: Method[Any, Any]) -> _native.Method: ...


def native_priority(priority: Priority) -> tuple[int, bool]:
    """A priority as the runtime takes it, its urgency clamped to 7. Raises `INVALID_ARGUMENT` for
    an urgency that is not a non-negative integer, or an incremental that is not a bool."""
    urgency = getattr(priority, "urgency", None)
    incremental = getattr(priority, "incremental", None)
    if type(urgency) is not int or urgency < 0:
        raise TrevRpcError(Code.INVALID_ARGUMENT, "priority urgency must be an integer from 0 to 7")
    if type(incremental) is not bool:
        raise TrevRpcError(Code.INVALID_ARGUMENT, "priority incremental must be a bool")
    return min(urgency, 7), incremental


@dataclass(frozen=True, slots=True)
class CallSettings:
    """A call's options as the runtime takes them, and its deadline on the loop's clock."""

    deadline: float | None
    metadata: Metadata | None
    priority: tuple[int, bool] | None
    limits: tuple[int | None, int | None, float | None] | None = None
    """The most response messages, the most bytes of them, and the idle timeout."""

    def timeout(self, loop: asyncio.AbstractEventLoop) -> float | None:
        """The time left."""
        return None if self.deadline is None else max(self.deadline - loop.time(), 0.0)


_NO_SETTINGS = CallSettings(None, None, None)


def _count(options: CallOptions, name: str) -> int | None:
    value = options.get(name)
    if value is None:
        return None
    if type(value) is not int or value < 0:
        raise TrevRpcError(Code.INVALID_ARGUMENT, f"{name} must be a non-negative integer")
    return min(value, sys.maxsize)


def response_limits(
    options: CallOptions,
) -> tuple[int | None, int | None, float | None] | None:
    """The limits on a response stream, or `None` if there are none."""
    messages = _count(options, "max_response_messages")
    body_size = _count(options, "max_response_stream_body_size")
    idle_timeout = options.get("stream_idle_timeout")
    if idle_timeout is not None:
        if not (idle_timeout > 0 and math.isfinite(idle_timeout)):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT,
                "stream_idle_timeout must be a positive finite number of seconds",
            )
        if idle_timeout * 1e9 >= 1 << 64:
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, "stream_idle_timeout does not fit in 64-bit nanoseconds"
            )
    if messages is None and body_size is None and idle_timeout is None:
        return None
    return messages, body_size, idle_timeout


def call_settings(
    loop: asyncio.AbstractEventLoop, method: Method[Any, Any], options: CallOptions
) -> CallSettings:
    priority = options.get("priority", method.priority)
    if not options and priority is None:
        return _NO_SETTINGS
    timeout = options.get("timeout")
    deadline = None
    if timeout is not None:
        if not (timeout >= 0 and math.isfinite(timeout)):
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, "RPC timeout must be a non-negative finite number of seconds"
            )
        if timeout * 1e9 >= 1 << 64:
            raise TrevRpcError(
                Code.INVALID_ARGUMENT, "RPC timeout does not fit in 64-bit nanoseconds"
            )
        deadline = loop.time() + timeout
    return CallSettings(
        deadline,
        normalize_metadata(options.get("metadata")) or None,
        native_priority(priority) if priority is not None else None,
        response_limits(options),
    )


def native_error(status: _native.NativeStatus) -> TrevRpcError:
    """The error of a call that ended with `status`."""
    code, message, metadata, details = status
    return TrevRpcError(code, message, metadata, [StatusDetail(*detail) for detail in details])


async def wait(
    register: Callable[[asyncio.Future[None]], bool], forget: Callable[[asyncio.Future[None]], None]
) -> None:
    """Waits until the runtime resolves a future that `register` hands it, unless that says there is
    nothing to wait for. The runtime is told to `forget` it when the wait is cancelled: what it
    waits for may never happen, however often a caller tries."""
    future = asyncio.get_running_loop().create_future()
    if register(future):
        try:
            await future
        except BaseException:
            forget(future)
            raise


def frame_limit(channel: CallChannel, options: CallOptions) -> int:
    """The call's frame size limit. It cannot exceed the channel's, which sizes the connection's
    stream receive windows: a larger frame could never arrive in full."""
    limit = options.get("max_frame_size")
    if limit is None:
        return channel.max_frame_size
    if not 0 < limit <= channel.max_frame_size:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT,
            f"max_frame_size must be between 1 and the channel's {channel.max_frame_size} bytes",
        )
    return limit


def serialize(message: Message, max_frame_size: int, validator: MessageValidator | None) -> bytes:
    """A request message's bytes, once `validator`, if any, found it valid."""
    if validator is not None:
        validator.validate(message)
    try:
        payload = message.to_binary()
    except Exception as error:
        raise TrevRpcError(
            Code.INVALID_ARGUMENT, f"failed to encode request message: {error}"
        ) from error
    if len(payload) > max_frame_size:
        raise TrevRpcError(
            Code.RESOURCE_EXHAUSTED,
            f"request message of {len(payload)} bytes exceeds the {max_frame_size}-byte limit",
        )
    return payload


def decode[T: Message](message_type: type[T], payload: bytes) -> T:
    try:
        return message_type.from_binary(payload)
    except Exception as error:
        raise TrevRpcError(Code.INTERNAL, f"failed to decode response message: {error}") from error


async def connected_by(channel: CallChannel, deadline: float | None) -> _native.Client:
    """`channel.connected()`, with a call's deadline."""
    try:
        async with asyncio.timeout_at(deadline):
            return await channel.connected()
    except TimeoutError:
        raise TrevRpcError(Code.DEADLINE_EXCEEDED, "deadline exceeded") from None


class _StreamingCall[Req: Message, Resp: Message]:
    """The shared state of a streaming call, whatever its kind.

    The runtime runs the call on threads of its own, from when it starts: it reads the responses
    ahead, up to 128 messages or 1 MiB, so that the final status is seen even while nobody calls
    `recv()`, and takes requests until its queue is full. This takes the responses it read, all of
    them at once, and decodes each when the caller receives it."""

    def __init__(
        self,
        channel: CallChannel,
        method: Method[Req, Resp],
        options: CallOptions,
        first: Req | None,
    ) -> None:
        loop = asyncio.get_running_loop()
        self._loop = loop
        self._channel = channel
        self._method = method
        self._options = options
        self._settings = call_settings(loop, method, options)
        self._limit = frame_limit(channel, options)
        self._payload = (
            serialize(first, self._limit, channel.validator) if first is not None else None
        )
        self._timed = bool(options.get("message_timing")) and method.kind in (
            MethodKind.SERVER_STREAMING,
            MethodKind.BIDI_STREAMING,
        )
        self._priority: tuple[int, bool] | None = None
        """The latest priority `set_priority` was given, for a call that is yet to start."""
        self._queue: list[Any] = []
        """The responses taken from the runtime, the next one last."""
        self._failure: TrevRpcError | None = None
        """An error on this side, which ended the call and dropped its responses."""
        self._succeeded = False
        self._refused = False
        """Whether a send failed because the call had ended, which the responses report."""
        self._send_lock = asyncio.Lock()
        self._upload_ended = first is not None
        self._stream: _native.Stream | None = None
        self._opening: asyncio.Task[_native.Stream] | None = None
        client = channel.client_on(loop)
        if client is not None:
            self._stream = self._open(client)
        else:
            self._opening = loop.create_task(self._connect())
            self._opening.add_done_callback(retrieve)
        self._callback: asyncio.Task[None] | None = None
        if (on_headers := options.get("on_response_headers")) is not None:
            self._callback = loop.create_task(self._report_headers(on_headers))
            self._callback.add_done_callback(retrieve)

    def _open(self, client: _native.Client) -> _native.Stream:
        settings = self._settings
        stream = client.stream(
            self._channel.native_method(self._method),
            self._payload,
            settings.timeout(self._loop),
            settings.metadata,
            settings.priority,
            self._limit,
            self._loop.time if self._timed else None,
            bool(self._options.get("priority_updates"))
            and self._method.kind is MethodKind.SERVER_STREAMING,
            settings.limits,
        )
        if self._priority is not None:
            stream.set_priority(*self._priority)
        return stream

    async def _connect(self) -> _native.Stream:
        try:
            client = await connected_by(self._channel, self._settings.deadline)
        except TrevRpcError as error:
            self._failure = self._failure or error
            raise
        if self._failure is not None:
            raise self._failure
        self._stream = self._open(client)
        return self._stream

    async def _ready(self) -> _native.Stream:
        if self._stream is not None:
            return self._stream
        if self._failure is not None:
            raise self._failure
        assert self._opening is not None
        try:
            return await asyncio.shield(self._opening)
        except asyncio.CancelledError:
            if self._failure is not None and self._opening.cancelled():
                # The call was cancelled, not the caller.
                raise self._failure from None
            raise

    async def _report_headers(self, on_headers: Callable[[Metadata], None]) -> None:
        headers: Metadata = {}
        with contextlib.suppress(TrevRpcError):
            headers = await self.headers(reporting=True)
        if self._failure is not None:
            # The call ended on this side, before anything arrived.
            return
        try:
            on_headers(headers)
        except Exception as error:
            self._fail(TrevRpcError.wrap(error))

    def _fail(self, error: TrevRpcError) -> None:
        if self._failure is None and not self._succeeded:
            self._failure = error
            self._queue.clear()
            if self._stream is not None:
                self._stream.cancel(error.message)
            elif self._opening is not None:
                self._opening.cancel()

    def _outcome(self, status: _native.NativeStatus) -> Status:
        """The call's OK status, or raises its error."""
        if self._failure is not None:
            raise self._failure
        if status[0] != Code.OK:
            raise native_error(status)
        result = Status(Code.OK, status[1], status[2])
        if not self._succeeded:
            on_metadata = self._options.get("on_response_metadata")
            if on_metadata is not None:
                try:
                    on_metadata(result.metadata)
                except Exception as error:
                    self._failure = TrevRpcError.wrap(error)
                    raise self._failure from error
            self._succeeded = True
        return result

    # Responses

    async def _take(self) -> Any:
        """The next response, as the runtime gave it, or `None` after the OK status."""
        stream = self._stream or await self._ready()
        while True:
            if self._callback is not None and not self._callback.done():
                # The headers are reported before the first response, and a callback that raises
                # fails the call.
                await wait(lambda future: stream.wait_headers(future, False), stream.forget)
                await asyncio.shield(self._callback)
            if self._queue:
                return self._queue.pop()
            if self._failure is not None:
                raise self._failure
            taken = stream.take()
            if type(taken) is list:
                taken.reverse()
                self._queue = taken
            elif taken is not None:
                self._outcome(cast("_native.NativeStatus", taken))
                return None
            else:
                await wait(stream.wait, stream.forget)

    def _decoded(self, body: bytes) -> Resp:
        try:
            return self._method.response.from_binary(body)
        except Exception as error:
            failure = TrevRpcError(Code.INTERNAL, f"failed to decode response message: {error}")
            self._fail(failure)
            raise failure from error

    async def recv(self) -> Resp | None:
        queue = self._queue
        body = queue.pop() if queue and self._callback is None else await self._take()
        if body is None:
            return None
        return self._decoded(body[0] if self._timed else body)

    async def recv_timed(self) -> tuple[Resp, MessageTiming | None] | None:
        taken = await self._take()
        if taken is None:
            return None
        if not self._timed:
            return self._decoded(taken), None
        body, timing = taken
        return self._decoded(body), MessageTiming(*timing) if timing is not None else None

    async def headers(self, *, reporting: bool = False) -> Metadata:
        """The response headers. The idle timeout does not count a wait that is `reporting` them to
        a callback, as the caller does not wait then."""
        stream = await self._ready()
        while (headers := stream.headers()) is None:
            if (status := stream.status()) is not None:
                self._outcome(status)
                return {}
            await wait(lambda future: stream.wait_headers(future, reporting), stream.forget)
        return headers

    async def status(self) -> Status:
        stream = await self._ready()
        while (status := stream.status()) is None:
            await wait(stream.wait_status, stream.forget)
        return self._outcome(status)

    # Requests

    def _ended(self, status: _native.NativeStatus) -> TrevRpcError:
        """What a send fails with once the call ended."""
        if self._failure is not None:
            return self._failure
        self._refused = True
        if status[0] == Code.OK:
            return TrevRpcError(Code.CANCELLED, "the call ended before the request stream did")
        return native_error(status)

    async def send(self, request: Req, options: MessageOptions = UNTAGGED) -> None:
        stream = self._stream
        if stream is None or self._send_lock.locked():
            async with self._send_lock:
                # The connection, or the senders before this one.
                stream = await self._ready()
        payload = self._sendable(request)
        # A send that finds room never suspends, so it needs no lock.
        sent = stream.send(payload, options.group, options.layer, options.urgency)
        if sent is None:
            return
        async with self._send_lock:
            while sent == 2:
                # The one before it still waits for room, or the call has not opened.
                await wait(stream.wait_send, stream.forget)
                if (status := stream.status()) is not None:
                    raise self._ended(status)
                sent = stream.send(payload, options.group, options.layer, options.urgency)
            if sent == 1:
                # It was taken, and is yet to be queued, or to fail with the call.
                await wait(stream.wait_sent, stream.forget)
                sent = stream.send_failure()
                if self._failure is not None:
                    raise self._failure
        if sent is not None:
            raise self._ended(cast("_native.NativeStatus", sent))

    def _sendable(self, request: Req) -> bytes:
        if self._upload_ended:
            raise self._failure or TrevRpcError(
                Code.FAILED_PRECONDITION, "the request stream is closed"
            )
        return serialize(request, self._limit, self._channel.validator)

    def supersede_requests(self, filters: tuple[SupersedeFilter, ...] = ()) -> None:
        if self._stream is not None:
            self._stream.supersede([(int(f.kind == "from_layer"), f.value) for f in filters])

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        # Whether an error is that of a send, not of `requests`.
        sending = False
        try:
            if isinstance(requests, AsyncIterable):
                async for request in requests:
                    sending = True
                    await self.send(request)
                    sending = False
            else:
                for request in requests:
                    sending = True
                    await self.send(request)
                    sending = False
        except BaseException as error:
            # With a status that arrived, or one still behind responses that nobody has received,
            # which a send learns of. The responses report it.
            ended = self._refused or (
                self._stream is not None and self._stream.status() is not None
            )
            if sending and isinstance(error, TrevRpcError):
                if ended and self._failure is None:
                    return
            elif not ended and not isinstance(error, asyncio.CancelledError):
                self._fail(TrevRpcError.wrap(error))
            raise
        await self.close_send()

    async def close_send(self) -> None:
        async with self._send_lock:
            if self._upload_ended:
                return
            self._upload_ended = True
            with contextlib.suppress(TrevRpcError):
                (await self._ready()).finish()

    def set_priority(self, priority: Priority) -> None:
        self._priority = native_priority(priority)
        if self._stream is not None:
            self._stream.set_priority(*self._priority)

    # Cancellation

    async def aclose(self) -> None:
        self.cancel()

    def cancel(self) -> None:
        stream = self._stream
        if stream is not None and stream.status() is not None:
            # It ended, and its responses stay readable; what is left of its requests goes.
            stream.cancel("call cancelled")
            return
        self._fail(TrevRpcError(Code.CANCELLED, "call cancelled"))


def _cancel_dropped(call: _StreamingCall[Any, Any] | None) -> None:
    """Cancels a call whose wrapper was garbage-collected: the runtime goes on with it otherwise,
    and nobody can read its responses or end its requests any more."""
    if call is not None:
        # The event loop may already be closed.
        with contextlib.suppress(RuntimeError):
            call.cancel()


def retrieve[T](future: asyncio.Future[T]) -> None:
    if not future.cancelled():
        future.exception()


class ResponseStream[Resp: Message]:
    """The responses of a server-streaming call: iterate with `async for`.

    Iteration ends after the final OK status and raises a `TrevRpcError` for any other outcome.
    Use the stream as an `async with` block, or call `aclose()`, to cancel it when leaving early.
    """

    def __init__(self, call: _StreamingCall[Any, Resp]) -> None:
        self._call = call

    def __del__(self) -> None:
        _cancel_dropped(getattr(self, "_call", None))

    async def recv(self) -> Resp | None:
        """The next response message, or `None` after the final OK status."""
        return await self._call.recv()

    async def recv_timed(self) -> tuple[Resp, MessageTiming | None] | None:
        """The next response message with when it arrived (see `MessageTiming`), or `None` after
        the final OK status. The timing is `None` unless the call was started with
        `message_timing=True`."""
        return await self._call.recv_timed()

    async def timed(self) -> AsyncIterator[tuple[Resp, MessageTiming | None]]:
        """Iterates over the responses with when each arrived, like `recv_timed()`, and ends after
        the final OK status or raises a `TrevRpcError` for any other outcome."""
        while (received := await self._call.recv_timed()) is not None:
            yield received

    async def headers(self) -> Metadata:
        """The response headers, empty when the server sent none."""
        return await self._call.headers()

    async def status(self) -> Status:
        """The final OK status; raises the call's error otherwise. It follows the responses, of
        which 128 or 1 MiB are read ahead: when more are left unread, it waits for them to be
        received, or for the call's deadline, its cancellation or the channel's `close()`."""
        return await self._call.status()

    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, with the meaning of the `priority` call
        option: the client sends what it still sends of the call by it at once, its message streams
        included except those of messages with an urgency of their own, and it tells the server
        with a priority update, which reprioritizes the responses the server has not sent yet. The
        latest change wins, the server handler's included. Changes made while the request stream
        waits on flow control go out as one, the latest, once it is free. It never waits on the
        network. Priority is advisory, and a server may ignore the change.

        It needs the `priority_updates` call option, which holds the call's request side open for
        the changes until the response ends; without it, and once the call ended, it does nothing.
        A priority whose urgency is not a non-negative integer, or whose incremental is not a
        bool, raises `INVALID_ARGUMENT`."""
        self._call.set_priority(priority)

    async def aclose(self) -> None:
        """Cancels the call unless it already finished."""
        await self._call.aclose()

    def __aiter__(self) -> AsyncIterator[Resp]:
        return self

    async def __anext__(self) -> Resp:
        message = await self._call.recv()
        if message is None:
            raise StopAsyncIteration
        return message

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class ClientStreamingCall[Req: Message, Resp: Message]:
    """A client-streaming call: `send()` requests, then `close_and_recv()` the response."""

    def __init__(self, call: _StreamingCall[Req, Resp]) -> None:
        self._call = call

    def __del__(self) -> None:
        _cancel_dropped(getattr(self, "_call", None))

    async def send(
        self, request: Req, *, group: int = 0, layer: int = 0, urgency: int | None = None
    ) -> None:
        """Sends one request message, waiting while the transport is not ready for more.

        `group` and `layer` tag the message for `supersede_requests`, which can then abandon it
        by its tag while it is unfinished, or, with `before_group`, once its group is below one
        that was superseded; see `MessageOptions`. `urgency` (0, the most urgent, to 7, with the
        meaning of a call `Priority`'s; larger counts as 7) gives the message's own stream an
        urgency instead of the call's, which a later `set_priority()` does not change. They matter
        only to a message that goes on a message stream, and raise `ValueError` out of range.

        Raises as soon as the server ended the call: with its error if the status is not OK, and
        with `CANCELLED` if it is (`close_and_recv()` returns the response)."""
        await self._call.send(request, message_options(group, layer, urgency))

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        """Sends every message of `requests`, then closes the request stream. If the server ended
        the call first, the rest is not sent and this returns; the responses report how it ended.
        An error that `requests` raises is raised here, and cancels the call unless it ended."""
        await self._call.send_all(requests)

    def supersede_requests(self, *filters: SupersedeFilter) -> None:
        """Abandons the request messages that the runtime is still sending on message streams,
        because newer ones make them worthless, such as a fresh snapshot of state or a newer video
        frame. Call it before sending the newer message.

        It abandons the messages that the runtime took from the call's queue and has not finished a
        message stream for: it resets the streams being written (code 1), which the server then
        drops, and drops the messages it holds back. Neither counts in the STREAM_COUNT that ends
        the requests, so the server never waits for them. A message whose stream was finished
        arrives, however long it takes, since the server may have read it, and so does one still in
        the queue, unless `before_group` selects it.

        With no filter it abandons every such message. Given `before_group(g)` and `from_layer(l)`
        filters, which select the messages sent with a `group` below `g` and with a `layer` of
        `l` or higher, it abandons only the messages that any of them selects, and the others go
        on: `before_group(g)` right before a new group's first message drops what is left of
        the older groups, and `from_layer(l)` sheds the messages fewer others depend on. A
        message is tagged by the `group` and `layer` arguments of `send()`, and an untagged one
        is group 0 and layer 0. Tags stay with the sender: the server only sees the streams that
        were reset.

        It affects the messages already handed to `send()`, and later ones are sent as usual,
        except that `before_group(g)` lasts: every message of a group below `g` that the runtime
        takes for a message stream afterwards is dropped too, and its `send()` succeeds as if it
        went out. A later `before_group` of a lower group does not lower that, and `from_layer`
        and a supersede without filters do not set it. A call that supersedes by group should
        therefore tag every message: an untagged one is group 0, which any `before_group` above 0
        drops. It does nothing where the call has no message streams: on a method whose requests are
        neither `DROPPABLE` nor `UNRELIABLE`, over QMux, or before the server's ANSWER accepted
        them, and for a request that travels as a datagram or on the call's stream, which ignore
        their tags."""
        self._call.supersede_requests(filters)

    async def close_and_recv(self) -> Resp:
        """Closes the request stream and returns the response."""
        await self._call.close_send()
        message = await self._call.recv()
        if message is None:
            raise TrevRpcError(Code.INTERNAL, "OK status without a response message")
        await self._call.status()
        return message

    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, as `ResponseStream.set_priority` does, until
        the request stream is closed: the change goes to the server on the request stream, after
        the requests sent before it and ahead of those sent after it. It does nothing once
        `close_and_recv()` or `send_all()` closed the requests, or the call ended."""
        self._call.set_priority(priority)

    async def headers(self) -> Metadata:
        """The response headers, empty when the server sent none."""
        return await self._call.headers()

    async def status(self) -> Status:
        """The final OK status; raises the call's error otherwise."""
        return await self._call.status()

    async def aclose(self) -> None:
        """Cancels the call unless it already finished."""
        await self._call.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.aclose()


class BidiStreamingCall[Req: Message, Resp: Message](ResponseStream[Resp]):
    """A bidirectional-streaming call: `send()` requests and iterate over the responses."""

    def __init__(self, call: _StreamingCall[Req, Resp]) -> None:
        super().__init__(call)
        self._bidi = call

    async def send(
        self, request: Req, *, group: int = 0, layer: int = 0, urgency: int | None = None
    ) -> None:
        """Sends one request message, waiting while the transport is not ready for more.

        `group` and `layer` tag the message for `supersede_requests`, which can then abandon it
        by its tag while it is unfinished, or, with `before_group`, once its group is below one
        that was superseded; see `MessageOptions`. `urgency` (0, the most urgent, to 7, with the
        meaning of a call `Priority`'s; larger counts as 7) gives the message's own stream an
        urgency instead of the call's, which a later `set_priority()` does not change. They matter
        only to a message that goes on a message stream, and raise `ValueError` out of range.

        Raises as soon as the server ended the call: with its error if the status is not OK, and
        with `CANCELLED` if it is (the responses then end after those the server sent)."""
        await self._bidi.send(request, message_options(group, layer, urgency))

    async def send_all(self, requests: Iterable[Req] | AsyncIterable[Req]) -> None:
        """Sends every message of `requests`, then closes the request stream. If the server ended
        the call first, the rest is not sent and this returns; the responses report how it ended.
        An error that `requests` raises is raised here, and cancels the call unless it ended."""
        await self._bidi.send_all(requests)

    def supersede_requests(self, *filters: SupersedeFilter) -> None:
        """Abandons the request messages that the runtime is still sending on message streams,
        because newer ones make them worthless, such as a fresh snapshot of state or a newer video
        frame. Call it before sending the newer message.

        It abandons the messages that the runtime took from the call's queue and has not finished a
        message stream for: it resets the streams being written (code 1), which the server then
        drops, and drops the messages it holds back. Neither counts in the STREAM_COUNT that ends
        the requests, so the server never waits for them. A message whose stream was finished
        arrives, however long it takes, since the server may have read it, and so does one still in
        the queue, unless `before_group` selects it.

        With no filter it abandons every such message. Given `before_group(g)` and `from_layer(l)`
        filters, which select the messages sent with a `group` below `g` and with a `layer` of
        `l` or higher, it abandons only the messages that any of them selects, and the others go
        on: `before_group(g)` right before a new group's first message drops what is left of
        the older groups, and `from_layer(l)` sheds the messages fewer others depend on. A
        message is tagged by the `group` and `layer` arguments of `send()`, and an untagged one
        is group 0 and layer 0. Tags stay with the sender: the server only sees the streams that
        were reset.

        It affects the messages already handed to `send()`, and later ones are sent as usual,
        except that `before_group(g)` lasts: every message of a group below `g` that the runtime
        takes for a message stream afterwards is dropped too, and its `send()` succeeds as if it
        went out. A later `before_group` of a lower group does not lower that, and `from_layer`
        and a supersede without filters do not set it. A call that supersedes by group should
        therefore tag every message: an untagged one is group 0, which any `before_group` above 0
        drops. It does nothing where the call has no message streams: on a method whose requests are
        neither `DROPPABLE` nor `UNRELIABLE`, over QMux, or before the server's ANSWER accepted
        them, and for a request that travels as a datagram or on the call's stream, which ignore
        their tags."""
        self._bidi.supersede_requests(filters)

    @override
    def set_priority(self, priority: Priority) -> None:
        """Changes the call's priority while it runs, as `ResponseStream.set_priority` does, but
        without the `priority_updates` option, until the request stream is closed: the change goes
        to the server on the request stream, after the requests sent before it and ahead of those
        sent after it. It does nothing once `close_send()` or `send_all()` closed the requests, or
        the call ended."""
        self._bidi.set_priority(priority)

    async def close_send(self) -> None:
        """Closes the request stream while the responses stay readable."""
        await self._bidi.close_send()
