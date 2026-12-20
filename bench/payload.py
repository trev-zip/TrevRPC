"""The `records` and `structured` payloads of the load benchmarks: realistic log records in which
every message differs; see README.md. The clients implement the same generator, and check it
against GOLDEN_SHA256 and STRUCTURED_GOLDEN_SHA256.

A generator is an xorshift64 state. A `records` message is log records, one JSON object per line,
appended until the message reaches its size and then cut to exactly that size; the rest of the
last record is discarded, and the next message starts a new record. A `structured` message is the
same records as typed fields: as many whole records as fit in its size as `records` text, and at
least one; the record that does not fit is discarded, and the next message starts a new record.
"""

from __future__ import annotations

from dataclasses import dataclass

# The seed of worker i is WORKER_SEED + i.
WORKER_SEED = 0x9E3779B97F4A7C15
# The seed of the dictionary's training samples.
TRAINING_SEED = 0xD1B54A32D192ED03
TRAINING_SIZES = (64, 256, 1024, 4096)
TRAINING_MESSAGES = 2000
# SHA-256 of the messages of sizes 64, 256, 1024 and 4096, in that order, from WORKER_SEED.
GOLDEN_SHA256 = "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98"
# SHA-256 of the structured messages of the same sizes from WORKER_SEED, in that order, each written
# as its records' lines (Record.line) followed by an empty line.
STRUCTURED_GOLDEN_SHA256 = "5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c"

MASK = (1 << 64) - 1
SERVICES = ("checkout", "cart", "payments", "inventory", "search", "auth", "gateway", "notifier")
REGIONS = ("us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1")
METHODS = ("GET", "POST", "PUT", "DELETE")
ROUTES = (
    "/api/v1/orders",
    "/api/v1/orders/{id}",
    "/api/v1/cart",
    "/api/v1/users/{id}",
    "/api/v1/search",
    "/healthz",
)
STATUSES = (200, 200, 200, 200, 200, 201, 204, 400, 404, 500)
HEX = "0123456789abcdef"
BASE_TIMESTAMP_MS = 1_790_000_000_000


# The fields of a record, in Record's order.
Fields = tuple[int, str, str, str, str, int, int, str, int]


def line(
    ts: int,
    service: str,
    region: str,
    method: str,
    route: str,
    status: int,
    latency_ms: int,
    trace: str,
    user: int,
) -> str:
    """A record as a line of `records` text: a JSON object and a newline."""
    return (
        f'{{"ts":{ts},"service":"{service}","region":"{region}",'
        + f'"method":"{method}","route":"{route}","status":{status},'
        + f'"latency_ms":{latency_ms},"trace":"{trace}","user":{user}}}\n'
    )


@dataclass(slots=True)
class Record:
    """One log record: the fields of a `records` line, and of a `structured` message's LogRecord."""

    ts: int
    service: str
    region: str
    method: str
    route: str
    status: int
    latency_ms: int
    trace: str
    user: int

    def line(self) -> str:
        """The record as a line of `records` text: a JSON object and a newline."""
        return line(
            self.ts,
            self.service,
            self.region,
            self.method,
            self.route,
            self.status,
            self.latency_ms,
            self.trace,
            self.user,
        )


class Records:
    """A generator of `records` and `structured` messages."""

    def __init__(self, seed: int) -> None:
        self.state: int = seed & MASK
        self.count: int = 0

    def next(self) -> int:
        x = self.state
        x ^= (x << 13) & MASK
        x ^= x >> 7
        x ^= (x << 17) & MASK
        self.state = x
        return x

    def pick[T](self, values: tuple[T, ...]) -> T:
        return values[self.next() % len(values)]

    def between(self, low: int, high: int) -> int:
        return low + self.next() % (high - low + 1)

    def fields(self) -> Fields:
        """The fields of the next record, drawn in order. `message` formats them straight into
        text, so the Python baseline, which runs this generator in its measured loop, makes no
        Record for the records payload."""
        timestamp = BASE_TIMESTAMP_MS + self.count * 13 + self.between(0, 12)
        self.count += 1
        return (
            timestamp,
            self.pick(SERVICES),
            self.pick(REGIONS),
            self.pick(METHODS),
            self.pick(ROUTES),
            self.pick(STATUSES),
            self.between(1, 2000),
            "".join(HEX[self.next() % 16] for _ in range(32)),
            self.between(1, 1_000_000),
        )

    def record(self) -> Record:
        """The next record."""
        return Record(*self.fields())

    def message(self, size: int) -> bytes:
        """The next `records` message: records text cut to exactly size bytes."""
        parts: list[str] = []
        length = 0
        while length < size:
            text = line(*self.fields())
            parts.append(text)
            length += len(text)
        return "".join(parts).encode("ascii")[:size]

    def structured(self, size: int) -> list[Record]:
        """The next `structured` message: the records whose lines fit in size bytes, at least one.
        The first record that does not fit is generated and discarded."""
        records = [self.record()]
        length = len(records[0].line())
        while True:
            record = self.record()
            length += len(record.line())
            if length > size:
                return records
            records.append(record)


def _varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append(value & 0x7F | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _field(number: int, value: int | str | bytes) -> bytes:
    """One Protobuf field: a varint for an int, length-delimited for text and bytes."""
    if isinstance(value, int):
        return _varint(number << 3) + _varint(value)
    data = value.encode("ascii") if isinstance(value, str) else value
    return _varint(number << 3 | 2) + _varint(len(data)) + data


# EchoRequest.records' field number in interop.proto.
ECHO_REQUEST_RECORDS = 11


def encode_structured(records: list[Record]) -> bytes:
    """The Protobuf encoding of an EchoRequest that carries only these records, as every client
    encodes it: LogRecord's fields in field-number order, none of them zero."""
    return b"".join(
        _field(
            ECHO_REQUEST_RECORDS,
            b"".join(
                _field(number, value)
                for number, value in enumerate(
                    (
                        record.ts,
                        record.service,
                        record.region,
                        record.method,
                        record.route,
                        record.status,
                        record.latency_ms,
                        record.trace,
                        record.user,
                    ),
                    start=1,
                )
            ),
        )
        for record in records
    )


def training_samples(kind: str = "records") -> list[bytes]:
    """The messages the benchmark's dictionary for the payload KIND is trained on:
    TRAINING_MESSAGES of the training sizes in turn, from TRAINING_SEED, so they never repeat a
    worker's messages. For `records` they are the message text; for `structured`, the encoded
    EchoRequest, since the records' field tags and lengths repeat as much as their keys do."""
    generator = Records(TRAINING_SEED)
    sizes = [TRAINING_SIZES[index % len(TRAINING_SIZES)] for index in range(TRAINING_MESSAGES)]
    if kind == "structured":
        return [encode_structured(generator.structured(size)) for size in sizes]
    return [generator.message(size) for size in sizes]
