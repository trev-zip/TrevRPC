//! The `TrevRPC` client behind JNI, for trevrpc-kotlin: the native methods of
//! `zip.trev.trevrpc.Native`, which `trevrpc-kotlin/core` loads.
//!
//! The client runs on tokio's threads. What happens there reaches Kotlin through a callback object
//! per call, which only resumes a coroutine, and only one that waits. Kotlin holds channels and calls
//! by number (see `handles`), so using one that is gone finds nothing.
#![allow(
    clippy::significant_drop_tightening,
    clippy::too_many_arguments,
    reason = "locks are held on purpose for a whole change of state, and one call with many \
              arguments beats building an options object per RPC"
)]

mod client;
mod handles;
mod java;
mod network;
mod stream;
mod tls;

use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use jni::errors::{Result, ThrowRuntimeExAndDefault};
use jni::objects::{JByteArray, JClass, JLongArray, JObject, JObjectArray, JString};
use jni::strings::JNIString;
use jni::sys::{jboolean, jint, jlong};
use jni::{Env, EnvUnowned, jni_str};
use trevrpc::client::{CallOptions, Channel, ChannelConfig, TransportPolicy};
use trevrpc::{
    Compression, CongestionControl, Dictionary, MessageOptions, MessageTiming, Metadata, Priority,
    Status, SupersedeFilter,
};
use trevrpc_binding::{Closed, Event, Message, Sent, Taken};

use crate::client::Client;
use crate::handles::{CHANNELS, METHODS, SESSIONS, STREAMS, UNARY};
use crate::stream::Stream;

/// The most bytes per message, on average, of messages that cross over in one array. Each array
/// takes several calls into the JVM, which cost more than copying a small message once more.
const PACKED_AVERAGE: usize = 1024;

type Arrays<'local> = JObjectArray<'local, JByteArray<'local>>;

/// Defines the native method `$name` of `Native`, whose body runs with the JVM's `env` and throws
/// its errors and panics as a `RuntimeException`.
macro_rules! native {
    ($(#[$meta:meta])* fn $name:ident<$local:lifetime>($env:ident $(, $arg:ident: $type:ty)* $(,)?) -> $ret:ty $body:block) => {
        $(#[$meta])*
        #[unsafe(no_mangle)]
        pub extern "system" fn $name<$local>(
            mut env: EnvUnowned<$local>,
            _class: JClass<$local>,
            $($arg: $type),*
        ) -> $ret {
            env.with_env(|$env| -> Result<$ret> { $body })
                .resolve::<ThrowRuntimeExAndDefault>()
        }
    };
}

/// Throws an `IllegalArgumentException`: only mistakes in a channel's options fail so, and calls
/// report how they ended through their callbacks.
fn illegal<T>(env: &mut Env<'_>, message: &str) -> Result<T> {
    let message = JNIString::from(message);
    env.throw_new(jni_str!("java/lang/IllegalArgumentException"), message)?;
    Err(jni::errors::Error::JavaException)
}

/// Throws an error that is not the application's, such as when the process has no threads left.
fn failed<T>(status: &Status) -> Result<T> {
    Err(jni::errors::Error::ParseFailed(status.message().to_owned()))
}

/// The time a call into the library and Kotlin's `System.nanoTime` count from.
static EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

/// `at` in nanoseconds since [`EPOCH`].
fn nanos(at: Instant) -> i64 {
    let since = |later: Instant, earlier: Instant| {
        i64::try_from(later.saturating_duration_since(earlier).as_nanos()).unwrap_or(i64::MAX)
    };
    since(at, *EPOCH).saturating_sub(since(*EPOCH, at))
}

/// A time that Kotlin gives in nanoseconds, or none for 0 and less.
fn duration(nanos: i64) -> Option<Duration> {
    u64::try_from(nanos)
        .ok()
        .filter(|nanos| *nanos > 0)
        .map(Duration::from_nanos)
}

/// A priority as its urgency, with 8 added when it is incremental, or none for less than 0.
fn priority(value: i32) -> Option<Priority> {
    let value = u8::try_from(value).ok()?;
    Some(Priority::new(value & 7, value & 8 != 0))
}

fn option(env: &Env<'_>, string: &JString<'_>) -> Result<Option<String>> {
    if string.is_null() {
        return Ok(None);
    }
    string.try_to_string(env).map(Some)
}

/// The bytes of `array`, or none for null.
fn bytes(env: &Env<'_>, array: &JByteArray<'_>) -> Result<Vec<u8>> {
    if array.is_null() {
        return Ok(Vec::new());
    }
    env.convert_byte_array(array)
}

native! {
    /// Looks up Kotlin's callbacks. Runs once, before anything else.
    fn Java_zip_trev_trevrpc_Native_load<'local>(env) -> () {
        LazyLock::force(&EPOCH);
        java::load(env)
    }
}

native! {
    /// The time that message timings count in.
    fn Java_zip_trev_trevrpc_Native_now<'local>(_env) -> jlong {
        Ok(nanos(Instant::now()))
    }
}

native! {
    /// Makes a store of TLS sessions, which `closeSessions` drops unless a channel still uses it.
    fn Java_zip_trev_trevrpc_Native_sessions<'local>(_env) -> jlong {
        let handle = SESSIONS.reserve();
        SESSIONS.insert(handle, Arc::default());
        Ok(handle)
    }
}

native! {
    /// Calls `callback` once there is a session or the store is closed, and returns the wait, for
    /// `forgetSessionWait`; 0 when that is so already.
    fn Java_zip_trev_trevrpc_Native_waitSession<'local>(
        env,
        sessions: jlong,
        callback: JObject<'local>,
    ) -> jlong {
        let callback = env.new_global_ref(callback)?;
        Ok(SESSIONS.get(sessions).and_then(|sessions| sessions.wait(callback)).unwrap_or(0))
    }
}

native! {
    /// Drops the callback of a wait that was given up.
    fn Java_zip_trev_trevrpc_Native_forgetSessionWait<'local>(
        _env,
        sessions: jlong,
        wait: jlong,
    ) -> () {
        if let Some(sessions) = SESSIONS.get(sessions) {
            sessions.forget(wait);
        }
        Ok(())
    }
}

native! {
    fn Java_zip_trev_trevrpc_Native_closeSessions<'local>(_env, sessions: jlong) -> () {
        if let Some(sessions) = SESSIONS.remove(sessions) {
            sessions.close();
        }
        Ok(())
    }
}

/// The numbers among a channel's options, in the order that `RpcChannel` has them.
struct Settings {
    connect_timeout: Duration,
    idle_timeout: Duration,
    tcp_user_timeout: Option<Duration>,
    fallback_delay: Duration,
    reprobe_interval: Duration,
    max_frame_size: usize,
    stream_compression_memory: usize,
    level: i32,
    field_compression: bool,
    early_data: bool,
    congestion_control: CongestionControl,
    multipath: bool,
}

impl Settings {
    fn new(values: [i64; 12]) -> Self {
        let [
            connect,
            idle,
            user,
            fallback,
            reprobe,
            frame,
            memory,
            level,
            fields,
            early,
            congestion,
            multipath,
        ] = values;
        let size = |value: i64| usize::try_from(value).unwrap_or_default();
        Self {
            connect_timeout: duration(connect).unwrap_or_default(),
            idle_timeout: duration(idle).unwrap_or_default(),
            tcp_user_timeout: duration(user),
            fallback_delay: duration(fallback).unwrap_or_default(),
            reprobe_interval: duration(reprobe).unwrap_or_default(),
            max_frame_size: size(frame),
            stream_compression_memory: size(memory),
            level: i32::try_from(level).unwrap_or_default(),
            field_compression: fields != 0,
            early_data: early != 0,
            congestion_control: match congestion {
                1 => CongestionControl::Bbr3,
                _ => CongestionControl::Cubic,
            },
            multipath: multipath != 0,
        }
    }
}

native! {
    /// Makes a channel, which does not connect yet. `dictionaries` has each one's bytes, and then the
    /// names of the message types it compresses, each on a line. Throws an
    /// `IllegalArgumentException` for a dictionary, a URL or a server name that is none.
    fn Java_zip_trev_trevrpc_Native_channel<'local>(
        env,
        url: JString<'local>,
        server_name: JString<'local>,
        tcp_host: JString<'local>,
        tcp_port: jint,
        transport: jint,
        settings: JLongArray<'local>,
        dictionaries: Arrays<'local>,
        metadata: Arrays<'local>,
        verifier: JObject<'local>,
        sessions: jlong,
    ) -> jlong {
        let mut values = [0; 12];
        settings.get_region(env, 0, &mut values)?;
        let settings = Settings::new(values);
        let mut compression = Compression::new().with_level(settings.level);
        let mut dictionaries = java::items(env, &dictionaries)?.into_iter();
        while let (Some(data), Some(messages)) = (dictionaries.next(), dictionaries.next()) {
            let messages = String::from_utf8_lossy(&messages);
            let messages = messages.lines().map(str::to_owned);
            compression =
                compression.with_dictionary(Dictionary::new(data).with_messages(messages));
        }
        if let Err(error) = compression.check() {
            return illegal(env, error.into_status().message());
        }
        let metadata = java::metadata(env, &metadata)?;
        let transport = match transport {
            1 => TransportPolicy::QuicOnly,
            2 => TransportPolicy::TcpOnly,
            _ => TransportPolicy::Auto,
        };
        let sessions = SESSIONS.get(sessions).unwrap_or_default();
        let (quic, tcp) = tls::configs(env, &verifier, &sessions)?;
        let mut config = ChannelConfig::new()
            .with_transport_policy(transport)
            .with_fallback_delay(settings.fallback_delay)
            .with_reprobe_interval(settings.reprobe_interval)
            .with_tcp_user_timeout(settings.tcp_user_timeout)
            .with_idle_timeout(settings.idle_timeout)
            .with_max_frame_size(settings.max_frame_size)
            .with_compression(compression)
            .with_stream_compression_memory(settings.stream_compression_memory)
            .with_field_compression(settings.field_compression)
            .with_early_data(settings.early_data)
            .with_congestion_control(settings.congestion_control)
            .with_multipath(settings.multipath);
        if !matches!(transport, TransportPolicy::QuicOnly) {
            config = config.with_tcp_fallback(tcp);
        }
        if let Some(host) = option(env, &tcp_host)? {
            config = config.with_tcp_host(host, u16::try_from(tcp_port).unwrap_or_default());
        }
        let url = url.try_to_string(env)?;
        let server_name = option(env, &server_name)?;
        let builder = move |metadata| {
            let builder = Channel::builder(&url)?
                .config(config.clone().with_connection_metadata(metadata))
                .connect_timeout(settings.connect_timeout)
                // The configuration has it.
                .tcp_fallback(false)
                .tls(quic.clone());
            Ok(match &server_name {
                Some(name) => builder.server_name(name),
                None => builder,
            })
        };
        if let Err(error) = builder(metadata.clone()) {
            return illegal(env, trevrpc::Error::into_status(error).message());
        }
        let client = Client::new(metadata, builder).or_else(|status| failed(&status))?;
        let handle = CHANNELS.reserve();
        CHANNELS.insert(handle, Arc::new(client));
        Ok(handle)
    }
}

native! {
    /// Connects the channel unless it is, and tells `callback`.
    fn Java_zip_trev_trevrpc_Native_connect<'local>(
        env,
        channel: jlong,
        callback: JObject<'local>,
    ) -> () {
        let callback = env.new_global_ref(callback)?;
        let Some(client) = CHANNELS.get(channel) else {
            java::finished(&callback, Some(&Closed::cancelled()));
            return Ok(());
        };
        client.connect(callback);
        Ok(())
    }
}

native! {
    /// Closes a channel, which ends its calls, and tells `callback` once the server knows.
    fn Java_zip_trev_trevrpc_Native_closeChannel<'local>(
        env,
        channel: jlong,
        callback: JObject<'local>,
    ) -> () {
        let callback = env.new_global_ref(callback)?;
        let Some(client) = CHANNELS.remove(channel) else {
            java::finished(&callback, None);
            return Ok(());
        };
        client.close(callback);
        Ok(())
    }
}

native! {
    fn Java_zip_trev_trevrpc_Native_setConnectionMetadata<'local>(
        env,
        channel: jlong,
        metadata: Arrays<'local>,
    ) -> () {
        let metadata = java::metadata(env, &metadata)?;
        if let Some(client) = CHANNELS.get(channel) {
            client.set_connection_metadata(metadata);
        }
        Ok(())
    }
}

native! {
    /// Tells a channel that the default network changed. Returns why it cannot follow, or null.
    fn Java_zip_trev_trevrpc_Native_networkChanged<'local>(env, channel: jlong) -> JString<'local> {
        match CHANNELS.get(channel).map(|client| client.network_changed()) {
            Some(Err(status)) => env.new_string(status.message()),
            _ => Ok(JString::null()),
        }
    }
}

native! {
    /// Replaces the networks that a channel keeps backup paths over, by their handles. Returns why it
    /// cannot, or null.
    fn Java_zip_trev_trevrpc_Native_setBackupNetworks<'local>(
        env,
        channel: jlong,
        handles: JLongArray<'local>,
    ) -> JString<'local> {
        let mut values = vec![0; handles.len(env)?];
        handles.get_region(env, 0, &mut values)?;
        let handles: Vec<_> = values.into_iter().map(i64::cast_unsigned).collect();
        match CHANNELS.get(channel).map(|client| client.set_backup_networks(&handles)) {
            Some(Err(status)) => env.new_string(status.message()),
            _ => Ok(JString::null()),
        }
    }
}

native! {
    /// See `Client::transport`.
    fn Java_zip_trev_trevrpc_Native_transport<'local>(_env, channel: jlong) -> jint {
        Ok(CHANNELS.get(channel).map_or(0, |client| client.transport()))
    }
}

fn longs<'local>(env: &mut Env<'local>, values: &[i64]) -> Result<JLongArray<'local>> {
    let array = env.new_long_array(values.len())?;
    array.set_region(env, 0, values)?;
    Ok(array)
}

native! {
    /// See `Client::stats`.
    fn Java_zip_trev_trevrpc_Native_stats<'local>(env, channel: jlong) -> JLongArray<'local> {
        let stats = CHANNELS.get(channel).map_or([-1; 9], |client| client.stats());
        longs(env, &stats)
    }
}

native! {
    /// See `Client::wire`.
    fn Java_zip_trev_trevrpc_Native_wire<'local>(env, channel: jlong) -> JLongArray<'local> {
        let wire = CHANNELS.get(channel).map_or([0; 3], |client| client.wire());
        longs(env, &wire)
    }
}

native! {
    /// Describes a method, once per process. See `client::method` for the flags.
    fn Java_zip_trev_trevrpc_Native_method<'local>(
        env,
        path: JString<'local>,
        kind: jint,
        request: JString<'local>,
        response: JString<'local>,
        flags: jint,
    ) -> jlong {
        let method = client::method(
            path.try_to_string(env)?,
            kind,
            request.try_to_string(env)?,
            response.try_to_string(env)?,
            flags,
        );
        let handle = METHODS.reserve();
        METHODS.insert(handle, Arc::new(method));
        Ok(handle)
    }
}

/// The options that every call has.
fn call_options(
    timeout_nanos: i64,
    max_response_size: i32,
    rank: i32,
    metadata: Metadata,
) -> CallOptions {
    let mut options = CallOptions::new()
        .with_max_response_body_size(usize::try_from(max_response_size).unwrap_or_default())
        .with_metadata_map(metadata);
    if let Some(timeout) = duration(timeout_nanos) {
        options = options.with_timeout(timeout);
    }
    if let Some(priority) = priority(rank) {
        options = options.with_priority(priority);
    }
    options
}

native! {
    /// Starts a unary call and returns it, for `cancelUnary`; 0 when the channel is closed.
    fn Java_zip_trev_trevrpc_Native_unary<'local>(
        env,
        channel: jlong,
        method: jlong,
        body: JByteArray<'local>,
        timeout_nanos: jlong,
        max_response_size: jint,
        rank: jint,
        metadata: Arrays<'local>,
        callback: JObject<'local>,
    ) -> jlong {
        let (Some(client), Some(method)) = (CHANNELS.get(channel), METHODS.get(method)) else {
            return Ok(0);
        };
        let metadata = java::metadata(env, &metadata)?;
        let options = call_options(timeout_nanos, max_response_size, rank, metadata);
        let body = bytes(env, &body)?;
        let callback = env.new_global_ref(callback)?;
        Ok(client.unary(method, body, options, callback))
    }
}

native! {
    fn Java_zip_trev_trevrpc_Native_cancelUnary<'local>(_env, call: jlong) -> () {
        if let Some(call) = UNARY.remove(call) {
            call.abort();
        }
        Ok(())
    }
}

native! {
    /// Starts a streaming call and returns it, which holds it until `closeStream`; 0 when the channel
    /// is closed. A limit less than 0 is none. The first bit of `flags` asks for the times of the
    /// messages, and the second for priority updates.
    fn Java_zip_trev_trevrpc_Native_openStream<'local>(
        env,
        channel: jlong,
        method: jlong,
        body: JByteArray<'local>,
        timeout_nanos: jlong,
        max_response_size: jint,
        max_messages: jint,
        max_stream_size: jlong,
        idle_nanos: jlong,
        rank: jint,
        flags: jint,
        metadata: Arrays<'local>,
        callback: JObject<'local>,
    ) -> jlong {
        let (Some(client), Some(method)) = (CHANNELS.get(channel), METHODS.get(method)) else {
            return Ok(0);
        };
        let metadata = java::metadata(env, &metadata)?;
        let mut options = call_options(timeout_nanos, max_response_size, rank, metadata)
            .with_max_response_messages(usize::try_from(max_messages).ok())
            .with_max_response_stream_body_size(usize::try_from(max_stream_size).ok())
            .with_stream_idle_timeout(duration(idle_nanos));
        let timed = flags & 1 != 0;
        if timed {
            options = options.with_message_timing();
        }
        if flags & 2 != 0 {
            options = options.with_priority_updates();
        }
        let body = bytes(env, &body)?;
        let callback = env.new_global_ref(callback)?;
        match Stream::start(client, method, body, options, timed, callback) {
            Ok(stream) => {
                let handle = STREAMS.reserve();
                STREAMS.insert(handle, Arc::new(stream));
                Ok(handle)
            }
            Err(status) => failed(&status),
        }
    }
}

native! {
    /// Every response read so far: `byte[][]`, or for small ones a `byte[]` that has each after its
    /// length in 32 bits, big-endian. For a call that asked for the messages' times it is always
    /// `byte[][]`, whose last item has them (see `timings`). Null when there is none yet, and an empty
    /// `byte[]` when the call ended.
    fn Java_zip_trev_trevrpc_Native_take<'local>(env, stream: jlong) -> JObject<'local> {
        let Some(stream) = STREAMS.get(stream) else {
            return Ok(env.new_byte_array(0)?.into());
        };
        let messages = match stream.take() {
            Taken::Messages(messages) => messages,
            Taken::End(_) => return Ok(env.new_byte_array(0)?.into()),
            Taken::Nothing => return Ok(JObject::null()),
        };
        if stream.timed {
            let timings = timings(messages.iter());
            let mut items: Vec<&[u8]> = messages.iter().map(|(body, _)| body.as_ref()).collect();
            items.push(&timings);
            return Ok(java::arrays(env, items.into_iter())?.into());
        }
        let size = messages.iter().map(|(body, _)| body.len()).sum::<usize>();
        if messages.len() == 1 || size.checked_div(messages.len()) > Some(PACKED_AVERAGE) {
            let bodies = messages.iter().map(|(body, _): &Message| Bytes::as_ref(body));
            return Ok(java::arrays(env, bodies)?.into());
        }
        let mut packed = Vec::with_capacity(messages.len().saturating_mul(4).saturating_add(size));
        for (message, _) in &messages {
            // No message is longer than a frame, whose length has 30 bits.
            let length = u32::try_from(message.len()).unwrap_or(u32::MAX);
            packed.extend_from_slice(&length.to_be_bytes());
            packed.extend_from_slice(message);
        }
        Ok(env.byte_array_from_slice(&packed)?.into())
    }
}

/// The times of `messages`, each as four 64-bit integers, big-endian: when its first and its last
/// byte came (see `now`), its size on the wire, and how many of those bytes came later than the first.
/// A message without a time has a size of 0.
fn timings<'a>(messages: impl Iterator<Item = &'a Message>) -> Vec<u8> {
    let count = |value: usize| i64::try_from(value).unwrap_or(i64::MAX);
    let mut packed = Vec::new();
    for (_, timing) in messages {
        let values = timing.map_or([0; 4], |timing: MessageTiming| {
            [
                nanos(timing.first_byte_at),
                nanos(timing.last_byte_at),
                count(timing.wire_size),
                count(timing.later_bytes),
            ]
        });
        for value in values {
            packed.extend_from_slice(&value.to_be_bytes());
        }
    }
    packed
}

native! {
    /// The response headers, or null when they are not known yet, which wakes Kotlin once they are.
    /// The idle timeout counts only a wait that is `awaited` by the application.
    fn Java_zip_trev_trevrpc_Native_headers<'local>(
        env,
        stream: jlong,
        awaited: jboolean,
    ) -> Arrays<'local> {
        match STREAMS.get(stream).and_then(|stream| stream.headers(awaited)) {
            Some(headers) => java::entries(env, &headers),
            None => Ok(Arrays::null()),
        }
    }
}

native! {
    /// The status the call ended with, or null while it goes on, which wakes Kotlin once it ended. For
    /// `awaited`, see `headers`.
    fn Java_zip_trev_trevrpc_Native_status<'local>(
        env,
        stream: jlong,
        awaited: jboolean,
    ) -> Arrays<'local> {
        match STREAMS.get(stream).and_then(|stream| stream.status(awaited)) {
            Some(status) => java::status(env, &status),
            None => Ok(Arrays::null()),
        }
    }
}

native! {
    /// Ends the wait of someone who gave up: 0 for `take`, 1 for `headers`, and 2 for `status`, whose
    /// other waits are woken to look again.
    fn Java_zip_trev_trevrpc_Native_forget<'local>(_env, stream: jlong, wait: jint) -> () {
        if let Some(stream) = STREAMS.get(stream) {
            stream.forget(match wait {
                0 => Event::Response,
                1 => Event::Headers,
                _ => Event::End,
            });
        }
        Ok(())
    }
}

native! {
    /// Sends a message: 0 when it is queued, 1 when it was taken and is queued or failed once
    /// `sending` is false, 2 when it was not taken and may be sent again after a wake, and 3 when the
    /// call takes no more messages or not this one, for which `sendFailure` has the reason.
    /// `urgency` is less than 0 for the call's.
    fn Java_zip_trev_trevrpc_Native_send<'local>(
        env,
        stream: jlong,
        body: JByteArray<'local>,
        group: jlong,
        layer: jint,
        urgency: jint,
    ) -> jint {
        let Some(stream) = STREAMS.get(stream) else {
            return Ok(3);
        };
        let mut options = MessageOptions::new()
            // Kotlin's unsigned 64-bit integer.
            .with_group(group.cast_unsigned())
            .with_layer(u8::try_from(layer).unwrap_or(u8::MAX));
        if let Ok(urgency) = u8::try_from(urgency) {
            options = options.with_urgency(urgency);
        }
        Ok(match stream.send(bytes(env, &body)?, options) {
            Sent::Queued => 0,
            Sent::Taken => 1,
            Sent::Refused => 2,
            Sent::Failed(_) => 3,
        })
    }
}

native! {
    fn Java_zip_trev_trevrpc_Native_sending<'local>(_env, stream: jlong) -> bool {
        Ok(STREAMS.get(stream).is_some_and(|stream| stream.sending()))
    }
}

native! {
    /// The status the last send failed with, once, or null.
    fn Java_zip_trev_trevrpc_Native_sendFailure<'local>(env, stream: jlong) -> Arrays<'local> {
        match STREAMS.get(stream).and_then(|stream| stream.send_failure()) {
            Some(status) => java::status(env, &status),
            None => Ok(Arrays::null()),
        }
    }
}

native! {
    /// Ends the requests.
    fn Java_zip_trev_trevrpc_Native_finish<'local>(_env, stream: jlong) -> () {
        if let Some(stream) = STREAMS.get(stream) {
            stream.finish();
        }
        Ok(())
    }
}

native! {
    /// Abandons the unfinished requests that any of `filters` selects, or all without any. A filter is
    /// two numbers: 0 and the group that the messages are before, or 1 and the layer they are from.
    fn Java_zip_trev_trevrpc_Native_supersede<'local>(
        env,
        stream: jlong,
        filters: JLongArray<'local>,
    ) -> () {
        let mut values = vec![0; filters.len(env)?];
        filters.get_region(env, 0, &mut values)?;
        let filters: Vec<_> = values
            .as_chunks::<2>()
            .0
            .iter()
            .map(|filter| match *filter {
                [0, group] => SupersedeFilter::before_group(group.cast_unsigned()),
                [_, layer] => SupersedeFilter::from_layer(u8::try_from(layer).unwrap_or(u8::MAX)),
            })
            .collect();
        if let Some(stream) = STREAMS.get(stream) {
            stream.supersede(&filters);
        }
        Ok(())
    }
}

native! {
    fn Java_zip_trev_trevrpc_Native_setPriority<'local>(_env, stream: jlong, rank: jint) -> () {
        if let (Some(stream), Some(priority)) = (STREAMS.get(stream), priority(rank)) {
            stream.set_priority(priority);
        }
        Ok(())
    }
}

native! {
    /// Forgets a streaming call, and cancels it unless it ended.
    fn Java_zip_trev_trevrpc_Native_closeStream<'local>(_env, stream: jlong) -> () {
        if let Some(stream) = STREAMS.remove(stream) {
            stream.cancel();
        }
        Ok(())
    }
}
