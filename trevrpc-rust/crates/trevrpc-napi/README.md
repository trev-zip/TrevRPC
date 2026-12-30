# trevrpc-napi

The Rust client and server as a [Node-API](https://nodejs.org/api/n-api.html) addon, built with [napi-rs](https://napi.rs), on which [`trevrpc-js`](../../../trevrpc-js) runs in Node.js. It is not published as a crate; the npm packages `@trevrpc/native-<platform>` contain it ([`trevrpc-js/native`](../../../trevrpc-js/native)).

## Model

- **It binds the `trevrpc` crate at the level of calls.** Framing, compression, delivery and flow control stay in Rust. JavaScript encodes and decodes the messages, and runs the interceptors, validators and handlers.
- **Network threads never touch JavaScript.** What they finish joins a queue (`events.rs`), and only what finds it empty wakes the event loop, which then takes everything queued. A promise and a wake-up for every call, as napi-rs makes for an `async fn`, would cost more than most calls do.
- **A batch of events crosses as numbers and a few buffers,** so what it costs hardly depends on how many events it has. Small bodies share buffers of up to 64 KiB. `trevrpc-js/src/node/bridge.js` reads it.
- **So does a batch of streamed messages** on the way here. JavaScript encodes those that it sends in quick succession into one buffer, and sends them with one call (`send_gathered`). `trevrpc-js/src/node/outbox.js` decides which wait for others, and for how long.
- **Numbers name calls,** not objects that a garbage collector would have to find: positive ones those JavaScript started, and negative ones those that arrived at its servers.
- **Every stream is bounded.** A call reads up to 128 messages or 1 MiB ahead of JavaScript (`flow.rs`), and JavaScript waits before it sends once 64 messages or 256 KiB wait, which it may learn up to 64 messages or 256 KiB late when it gathers them. Messages that newer ones may supersede do not wait here at all, where `trevrpc` would not find them.
- **A channel here is one connection.** The JavaScript channel reconnects, by connecting another, so that it behaves as it does in browsers.
- **Channels that trust the same share a TLS configuration,** and with it their sessions, so that a new channel to a server resumes the last one's.
- **One runtime for the process,** which starts with the first channel or server and never stops. Worker threads share it, and what one of them started ends with it.
- **`ABI` in `lib.rs` goes up with every change to what `bridge.js` expects,** so that releases that do not fit each other say so.
