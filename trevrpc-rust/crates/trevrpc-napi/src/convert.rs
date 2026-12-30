//! What crosses from JavaScript.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;

use napi::bindgen_prelude::{Result, Uint8Array};
use napi_derive::napi;
use prost::Message as _;
use trevrpc::{
    Compression, CongestionControl, ConnectionStats, Delivery, Dictionary, MessageOptions,
    Metadata, Priority, RpcHeaders, RpcStatus, Status, SupersedeFilter,
};

use crate::runtime::lock;

/// A mistake of bridge.js, or a value that only Rust checks.
pub fn invalid(message: impl Into<String>) -> napi::Error {
    napi::Error::new(napi::Status::InvalidArg, message.into())
}

/// A status as an error that JavaScript throws. bridge.js makes it an `InvalidArgument`, the only
/// code that anything thrown has.
pub fn thrown(status: &Status) -> napi::Error {
    invalid(status.message())
}

/// Metadata as `RpcHeaders`, or nothing for none.
pub fn metadata(bytes: Option<&[u8]>) -> Result<Metadata> {
    let Some(bytes) = bytes else {
        return Ok(Metadata::new());
    };
    RpcHeaders::decode(bytes)
        .map(|headers| headers.metadata)
        .map_err(|error| invalid(error.to_string()))
}

/// A status as `RpcStatus`, or nothing for `OK`.
pub fn status(bytes: Option<&[u8]>) -> Result<Status> {
    let Some(bytes) = bytes else {
        return Ok(Status::ok());
    };
    RpcStatus::decode(bytes)
        .map(Status::from)
        .map_err(|error| invalid(error.to_string()))
}

/// The congestion controller that `name` (`"cubic"` or `"bbr3"`) names, or the default for none.
pub fn congestion_control(name: Option<&str>) -> Result<CongestionControl> {
    name.map_or(Ok(CongestionControl::default()), |name| {
        name.parse()
            .map_err(|error: trevrpc::Error| thrown(&error.into_status()))
    })
}

/// A timeout in milliseconds. One too long to be a duration is none.
pub fn timeout(milliseconds: Option<f64>) -> Option<Duration> {
    milliseconds.and_then(|timeout| Duration::try_from_secs_f64(timeout.max(0.0) / 1000.0).ok())
}

/// A timeout option, whose zero turns it off.
pub fn timeout_option(milliseconds: f64) -> Option<Duration> {
    timeout(Some(milliseconds)).filter(|timeout| !timeout.is_zero())
}

/// A count or size option, whose zero turns the limit off.
pub fn limit(value: u32) -> Option<usize> {
    usize::try_from(value).ok().filter(|&limit| limit != 0)
}

/// `value` if it is a whole number that is not absurdly large.
pub fn whole(value: f64) -> Option<usize> {
    #[expect(
        clippy::as_conversions,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the value is a whole number in range"
    )]
    if value >= 0.0 && value <= f64::from(u32::MAX) * 1024.0 && value.fract() == 0.0 {
        Some(value as usize)
    } else {
        None
    }
}

pub fn bytes_size(value: f64) -> Result<usize> {
    whole(value).ok_or_else(|| invalid("not a size in bytes"))
}

/// The number of a call among other numbers, which are floating-point ones.
#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    reason = "calls are numbered with whole numbers far below 2^53"
)]
pub const fn call_id(value: f64) -> i64 {
    value as i64
}

/// A priority as its urgency, plus eight if it is incremental.
pub const fn priority(code: u8) -> Priority {
    Priority::new(code & 7, code & 8 != 0)
}

pub fn priority_code(priority: Priority) -> u8 {
    priority.urgency() | if priority.incremental() { 8 } else { 0 }
}

pub fn delivery(value: u8) -> Result<Delivery> {
    match value {
        0 => Ok(Delivery::Reliable),
        1 => Ok(Delivery::Droppable),
        2 => Ok(Delivery::Unreliable),
        _ => Err(invalid("not a delivery")),
    }
}

/// Message options, whose missing urgency is negative.
pub fn message_options(group: i64, layer: u8, urgency: i32) -> MessageOptions {
    let options = MessageOptions::new()
        .with_group(u64::try_from(group).unwrap_or_default())
        .with_layer(layer);
    match u8::try_from(urgency) {
        Ok(urgency) => options.with_urgency(urgency),
        Err(_) => options,
    }
}

/// The filters that select the groups below `before_group` and the layers from `from_layer`, where
/// zero and anything above 255 select none, or no filter, which selects everything, for `all`.
pub fn supersede_filters(all: bool, before_group: i64, from_layer: u32) -> Vec<SupersedeFilter> {
    let mut filters = Vec::new();
    if all {
        return filters;
    }
    filters.push(SupersedeFilter::before_group(
        u64::try_from(before_group).unwrap_or_default(),
    ));
    if let Ok(layer) = u8::try_from(from_layer) {
        filters.push(SupersedeFilter::from_layer(layer));
    }
    filters
}

/// The one copy of a message type's name that lives as long as the process, which `trevrpc` wants
/// since generated Rust passes literals. There are as many as the program has message types.
pub fn intern(name: String) -> &'static str {
    static NAMES: Mutex<Option<HashSet<&'static str>>> = Mutex::new(None);
    let mut names = lock(&NAMES);
    let names = names.get_or_insert_default();
    if let Some(name) = names.get(name.as_str()) {
        return name;
    }
    let name: &'static str = Box::leak(name.into_boxed_str());
    names.insert(name);
    name
}

/// Compression settings: the zstd level, and dictionaries with the message types each compresses.
#[napi(object, object_to_js = false)]
pub struct CompressionOptions {
    pub level: i32,
    pub dictionaries: Vec<DictionaryOptions>,
}

#[napi(object, object_to_js = false)]
pub struct DictionaryOptions {
    pub data: Uint8Array,
    pub messages: Vec<String>,
}

pub fn compression(options: Option<CompressionOptions>) -> Result<Compression> {
    let Some(options) = options else {
        return Ok(Compression::new());
    };
    let compression = options.dictionaries.into_iter().fold(
        Compression::new().with_level(options.level),
        |compression, dictionary| {
            compression.with_dictionary(
                Dictionary::new(dictionary.data.to_vec()).with_messages(dictionary.messages),
            )
        },
    );
    compression
        .check()
        .map_err(|error| thrown(&error.into_status()))?;
    Ok(compression)
}

/// The fields of `ConnectionStats` in index.d.ts, with times in milliseconds.
#[napi(object, object_from_js = false)]
pub struct Stats {
    pub transport: Option<&'static str>,
    pub smoothed_rtt: Option<f64>,
    pub min_rtt: Option<f64>,
    pub latest_rtt: Option<f64>,
    pub rtt_variation: Option<f64>,
    pub congestion_window: Option<f64>,
    pub bytes_sent: Option<f64>,
    pub packets_sent: Option<f64>,
    pub bytes_lost: Option<f64>,
    pub packets_lost: Option<f64>,
}

impl From<ConnectionStats> for Stats {
    fn from(stats: ConnectionStats) -> Self {
        let milliseconds = |time: Option<Duration>| time.map(|time| time.as_secs_f64() * 1000.0);
        let number = |value: Option<u64>| value.map(count);
        Self {
            transport: stats.transport.map(trevrpc::TransportKind::as_str),
            smoothed_rtt: milliseconds(stats.smoothed_rtt),
            min_rtt: milliseconds(stats.min_rtt),
            latest_rtt: milliseconds(stats.latest_rtt),
            rtt_variation: milliseconds(stats.rtt_variation),
            congestion_window: number(stats.congestion_window),
            bytes_sent: number(stats.bytes_sent),
            packets_sent: number(stats.packets_sent),
            bytes_lost: number(stats.bytes_lost),
            packets_lost: number(stats.packets_lost),
        }
    }
}

/// A counter, which a number holds exactly up to 2^53.
#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "a counter above 2^53 may lose its last digit"
)]
pub const fn count(value: u64) -> f64 {
    value as f64
}
