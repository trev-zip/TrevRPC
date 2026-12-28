# trevrpc-binding

What the runtimes of the Python client ([`trevrpc-pyo3`](../trevrpc-pyo3)), the Swift client ([`trevrpc-swift`](../trevrpc-swift)), Node.js ([`trevrpc-napi`](../trevrpc-napi)), Erlang ([`trevrpc-nif`](../trevrpc-nif)) and the C ABI for others ([`trevrpc-ffi`](../trevrpc-ffi)) share. It is not published: they are only built from this workspace.

For the clients, of which those of Node.js and Erlang have their own code still:

- **Streaming calls:** a task that reads the responses ahead, and the state that the other language's threads take them from and hand their requests to.
- **Method descriptors,** and how a call is made with one.
- **Channels:** connecting with one TLS configuration for QUIC and for TCP, closing them so that the server hears of it, and how calls end then.
- **TLS sessions** that a channel's next connection resumes, and the configurations that channels with the same trust share.

For the servers of Node.js, Erlang and the C ABI:

- **Listening** on UDP and TCP, also where a server that just stopped may still hold the port, and stopping so that the next one can.
- **Calls to a server:** what a handler in the other language answers through, from any thread, and the runtime's side, which waits for that and says with the `Handler` trait when there is room for more responses and when the call is over, and why.
- **Reading requests ahead,** as clients do responses.
- **The certificate a server presents,** which can be replaced while it runs.

A binding says how to wake whoever waits, with the `Wake` trait: Python resolves futures through its event loop's queue, Swift resumes continuations, and the C ABI queues events. No lock of this crate is held while it does. The rest of a binding turns values into the other language's.
