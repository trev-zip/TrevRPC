# trevrpc-binding

What the runtimes of the Python client ([`trevrpc-pyo3`](../trevrpc-pyo3)) and the Swift client ([`trevrpc-swift`](../trevrpc-swift)) share. It is not published: both are only built from this workspace.

- **Streaming calls:** a task that reads the responses ahead, and the state that the other language's threads take them from and hand their requests to.
- **Method descriptors,** and how a call is made with one.
- **Channels:** connecting with one TLS configuration for QUIC and for TCP, and how calls end when their channel closes.
- **TLS sessions** that a channel's next connection resumes, and the configurations that channels with the same trust share.

A binding says how to wake whoever waits, with the `Wake` trait: Python resolves futures through its event loop's queue, and Swift resumes continuations. No lock of this crate is held while it does. The rest of a binding turns values into the other language's.
