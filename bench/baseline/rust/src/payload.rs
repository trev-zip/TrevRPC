//! The request messages of `--payload` (see `bench/README.md`): `repeat`, the same `x`s in every
//! request, `records`, new log records as text in every request, or `structured`, new log records
//! as typed fields in every request. The generator is the one of `bench/payload.py`, record for
//! record, copied from the TrevRPC Rust interop client because this program does not depend on
//! TrevRPC.

use std::fmt::Write as _;

/// The messages one worker sends.
pub enum Payload {
    Repeat(String),
    Records { records: Records, size: usize },
    Structured { records: Records, size: usize },
}

/// What one request carries: `EchoRequest.message` for the repeat and `records` payloads, and
/// `EchoRequest.records` for the structured one.
pub struct Message {
    pub text: String,
    pub records: Vec<Record>,
}

impl Message {
    const fn text(text: String) -> Self {
        Self {
            text,
            records: Vec::new(),
        }
    }

    /// How much an echo of the message holds.
    pub fn extent(&self) -> Extent {
        Extent::new(self.text.len(), self.records.len())
    }
}

/// How much a message holds, or its echo or the echoes of several: the bytes of its text and the
/// number of its records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extent {
    pub bytes: usize,
    pub records: usize,
}

impl Extent {
    pub const fn new(bytes: usize, records: usize) -> Self {
        Self { bytes, records }
    }

    pub fn add(&mut self, other: Self) {
        self.bytes += other.bytes;
        self.records += other.records;
    }

    /// Fails unless `got`, what a response holds, is as much as this.
    pub fn check(self, got: Self) -> Result<(), String> {
        if got == self {
            Ok(())
        } else {
            Err(format!(
                "response has {} bytes and {} records, want {} and {}",
                got.bytes, got.records, self.bytes, self.records
            ))
        }
    }
}

impl Payload {
    /// The payload of worker number `worker`, from 0.
    pub fn new(kind: &str, size: usize, worker: usize) -> Self {
        let seed = WORKER_SEED.wrapping_add(u64::try_from(worker).unwrap_or(u64::MAX));
        match kind {
            "records" => Self::Records {
                records: Records::new(seed),
                size,
            },
            "structured" => Self::Structured {
                records: Records::new(seed),
                size,
            },
            _ => Self::Repeat("x".repeat(size)),
        }
    }

    /// The message of the next request.
    pub fn next(&mut self) -> Message {
        match self {
            Self::Repeat(message) => Message::text(message.clone()),
            Self::Records { records, size } => Message::text(records.message(*size)),
            Self::Structured { records, size } => Message {
                text: String::new(),
                records: records.structured(*size),
            },
        }
    }
}

/// The seed of worker `i` is `WORKER_SEED + i`.
pub const WORKER_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

const SERVICES: [&str; 8] = [
    "checkout",
    "cart",
    "payments",
    "inventory",
    "search",
    "auth",
    "gateway",
    "notifier",
];
const REGIONS: [&str; 5] = [
    "us-east-1",
    "us-west-2",
    "eu-west-1",
    "eu-central-1",
    "ap-southeast-1",
];
const METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const ROUTES: [&str; 6] = [
    "/api/v1/orders",
    "/api/v1/orders/{id}",
    "/api/v1/cart",
    "/api/v1/users/{id}",
    "/api/v1/search",
    "/healthz",
];
const STATUSES: [u32; 10] = [200, 200, 200, 200, 200, 201, 204, 400, 404, 500];
const HEX: &[u8; 16] = b"0123456789abcdef";
const BASE_TIMESTAMP_MS: u64 = 1_790_000_000_000;

/// One log record: the fields of a line of `records` text, and of a `structured` message's
/// `LogRecord`.
pub struct Record {
    pub ts: u64,
    pub service: &'static str,
    pub region: &'static str,
    pub method: &'static str,
    pub route: &'static str,
    pub status: u32,
    pub latency_ms: u32,
    /// 32 lowercase hex digits.
    trace: [u8; 32],
    pub user: u32,
}

impl Record {
    pub fn trace(&self) -> &str {
        std::str::from_utf8(&self.trace).unwrap_or_default()
    }

    /// Appends the record as a line of `records` text, a JSON object and a newline, to `out`.
    pub fn write_line(&self, out: &mut String) {
        let Self {
            ts,
            service,
            region,
            method,
            route,
            status,
            latency_ms,
            user,
            ..
        } = self;
        let trace = self.trace();
        let _ = writeln!(
            out,
            r#"{{"ts":{ts},"service":"{service}","region":"{region}","method":"{method}","route":"{route}","status":{status},"latency_ms":{latency_ms},"trace":"{trace}","user":{user}}}"#
        );
    }
}

/// A generator of `records` and `structured` messages: an xorshift64 state and the number of
/// records it made.
pub struct Records {
    state: u64,
    count: u64,
}

impl Records {
    pub const fn new(seed: u64) -> Self {
        Self {
            state: seed,
            count: 0,
        }
    }

    const fn next(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x.wrapping_shl(13);
        x ^= x.wrapping_shr(7);
        x ^= x.wrapping_shl(17);
        self.state = x;
        x
    }

    /// `x % len`, for a length that is a small non-zero constant.
    fn below(&mut self, len: usize) -> usize {
        let len = u64::try_from(len).unwrap_or(u64::MAX);
        usize::try_from(self.next().checked_rem(len).unwrap_or(0)).unwrap_or(0)
    }

    fn pick<T: Copy + Default, const N: usize>(&mut self, values: &[T; N]) -> T {
        values.get(self.below(N)).copied().unwrap_or_default()
    }

    fn between(&mut self, low: u64, high: u64) -> u64 {
        let span = high.saturating_sub(low).saturating_add(1);
        low.saturating_add(self.next().checked_rem(span).unwrap_or(0))
    }

    /// The next record.
    fn record(&mut self) -> Record {
        let ts = BASE_TIMESTAMP_MS
            .wrapping_add(self.count.wrapping_mul(13))
            .wrapping_add(self.between(0, 12));
        self.count = self.count.wrapping_add(1);
        let service = self.pick(&SERVICES);
        let region = self.pick(&REGIONS);
        let method = self.pick(&METHODS);
        let route = self.pick(&ROUTES);
        let status = self.pick(&STATUSES);
        let latency_ms = u32::try_from(self.between(1, 2000)).unwrap_or_default();
        let mut trace = [0_u8; 32];
        for digit in &mut trace {
            *digit = HEX.get(self.below(HEX.len())).copied().unwrap_or(b'0');
        }
        let user = u32::try_from(self.between(1, 1_000_000)).unwrap_or_default();
        Record {
            ts,
            service,
            region,
            method,
            route,
            status,
            latency_ms,
            trace,
            user,
        }
    }

    /// The next message: records appended until they reach `size` bytes, cut to exactly `size`.
    pub fn message(&mut self, size: usize) -> String {
        let mut out = String::with_capacity(size.saturating_add(256));
        while out.len() < size {
            self.record().write_line(&mut out);
        }
        // Records are ASCII, so every byte is a character boundary.
        out.truncate(size);
        out
    }

    /// The next `structured` message: the records whose lines fit in `size` bytes, and at least
    /// one. The first record that does not fit is generated and discarded.
    pub fn structured(&mut self, size: usize) -> Vec<Record> {
        let mut line = String::new();
        let first = self.record();
        first.write_line(&mut line);
        let mut length = line.len();
        let mut records = vec![first];
        loop {
            let record = self.record();
            line.clear();
            record.write_line(&mut line);
            length = length.saturating_add(line.len());
            if length > size {
                return records;
            }
            records.push(record);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use sha2::{Digest, Sha256};

    use super::{Extent, Payload, Records, WORKER_SEED};

    /// `payload.GOLDEN_SHA256` in `bench/payload.py`.
    const GOLDEN_SHA256: &str = "1414f2e3835a891eecc8579d6736157e456eee7f4f3547b5a326b48f625a8a98";
    /// `payload.STRUCTURED_GOLDEN_SHA256` in `bench/payload.py`.
    const STRUCTURED_GOLDEN_SHA256: &str =
        "5c1aa5815d5e53e98e6ded378e9e1f037f778077b83c116fa064b0d641c1bd6c";

    fn hex(digest: Sha256) -> String {
        digest
            .finalize()
            .iter()
            .fold(String::new(), |mut hex, byte| {
                let _ = write!(hex, "{byte:02x}");
                hex
            })
    }

    #[test]
    fn messages_match_the_reference_generator() {
        let mut records = Records::new(WORKER_SEED);
        let mut digest = Sha256::new();
        for size in [64, 256, 1024, 4096] {
            let message = records.message(size);
            assert_eq!(message.len(), size);
            digest.update(message.as_bytes());
        }
        assert_eq!(hex(digest), GOLDEN_SHA256);
    }

    /// The structured messages of sizes 64, 256, 1024 and 4096, each written as its records' lines
    /// and an empty line, which is what `STRUCTURED_GOLDEN_SHA256` hashes.
    #[test]
    fn structured_messages_match_the_reference_generator() {
        let mut records = Records::new(WORKER_SEED);
        let mut messages = String::new();
        for size in [64, 256, 1024, 4096] {
            let message = records.structured(size);
            assert_ne!(message.len(), 0);
            for record in &message {
                record.write_line(&mut messages);
            }
            messages.push('\n');
        }
        let mut digest = Sha256::new();
        digest.update(messages.as_bytes());
        assert_eq!(hex(digest), STRUCTURED_GOLDEN_SHA256);
    }

    #[test]
    fn a_structured_message_has_a_record_even_when_none_fits() {
        assert_eq!(Records::new(WORKER_SEED).structured(1).len(), 1);
    }

    #[test]
    fn workers_start_from_their_own_seed() {
        let mut first = Payload::new("records", 64, 0);
        let mut second = Payload::new("records", 64, 1);
        let message = first.next().text;
        assert!(message.starts_with(r#"{"ts":17900000000"#), "{message}");
        assert_ne!(message, first.next().text);
        assert_ne!(message, second.next().text);
        assert_eq!(Payload::new("repeat", 3, 0).next().text, "xxx");
    }

    /// A structured message carries records and no text, and an echo must hold as many bytes and
    /// records as the messages it echoes.
    #[test]
    fn structured_messages_carry_records_and_no_text() {
        let message = Payload::new("structured", 256, 0).next();
        assert_eq!(message.text, "");
        assert_ne!(message.records.len(), 0);
        let extent = message.extent();
        assert_eq!(extent.bytes, 0);
        assert_eq!(extent.records, message.records.len());
        let mut both = extent;
        both.add(extent);
        assert!(both.check(extent).is_err());
        assert!(
            both.check(Extent {
                records: 2 * extent.records,
                ..extent
            })
            .is_ok()
        );
        assert!(extent.check(Extent { bytes: 1, ..extent }).is_err());
    }
}
