# trevrpc-binding

What the runtimes of the Python client ([`trevrpc-pyo3`](../trevrpc-pyo3)), the Kotlin client ([`trevrpc-jni`](../trevrpc-jni)), the Swift client ([`trevrpc-swift`](../trevrpc-swift)), Node.js ([`trevrpc-napi`](../trevrpc-napi)), Erlang ([`trevrpc-nif`](../trevrpc-nif)) and the C ABI for others ([`trevrpc-ffi`](../trevrpc-ffi)) share. It is not published: they are only built from this workspace.

For the clients, of which those of Node.js and Erlang have their own code still:

- **Streaming calls:** a task that reads the responses ahead, and the state that the other language's threads take them from and hand their requests to.
- **Whether the application waits** for a response, on which the idle timeout of a call depends, for the clients of Node.js and Erlang, which send it what they read ahead. The servers need the same for requests.
- **Method descriptors,** and how a call is made with one.
- **Channels:** one that connects when it is first needed (Kotlin and Swift), connecting with one TLS configuration for QUIC and for TCP, and how calls end when their channel closes.
- **Following a device** from one network to another, and keeping backup paths over its other networks (Kotlin and Swift, and Node.js for the latter).
- **Unary calls** that say how they ended exactly once, however they do.
- **TLS sessions** that a channel's next connection resumes, and the configurations that channels with the same trust share. Kotlin's channels keep sessions in their own way: they share one store of sessions for many servers.

For the servers of Node.js, Erlang and the C ABI:

- **Listening** on UDP and TCP, also where a server that just stopped may still hold the port, and stopping so that the next one can.
- **Calls to a server:** what a handler in the other language answers through, from any thread, and the runtime's side, which waits for that and says with the `Handler` trait when there is room for more responses and when the call is over, and why.
- **Authorizers:** a question to the other language for each call, whose answer the runtime waits for without holding a thread, and which goes to the call's handler with what the authorizer found.
- **Admission of browser sessions:** a question to the other language for each session, which waits for the answer in the same way and only for a few seconds. The C ABI does not use it yet.
- **Reports of a server's calls,** that each started and how it finished, for metrics in the other language: those that wait to be taken are bounded, as a server can refuse calls faster than the language hears of it. Erlang does not use it yet.
- **Reading requests ahead,** as clients do responses, with an idle timeout that counts only while the handler waits.
- **HTTP requests that are no calls:** the same two sides as for calls, with the head of a response and the parts of its body, and the request's body in parts.
- **The TLS of a server:** the certificates it presents, by server name, which can be replaced while it runs, those that answer the TLS-ALPN-01 challenges of an ACME certificate authority, and the authorities whose certificates it asks its clients for. Erlang, which asks a function for each certificate, shares only the authorities and what it takes to answer the challenges.

For the log of the other language, in Erlang and Node.js so far: **what the runtime reports** as `tracing` events, such as connections that a server turns away, up to a level that can change, below which they cost next to nothing.

A binding says how to wake whoever waits, with the `Wake` trait: Python resolves futures through its event loop's queue, Kotlin calls back into the JVM, Swift resumes continuations, and the C ABI queues events. No lock of this crate is held while it does. The rest of a binding turns values into the other language's.
