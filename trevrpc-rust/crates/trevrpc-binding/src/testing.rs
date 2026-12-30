//! What the tests of this crate share.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt as _, stream};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc;
use trevrpc::client::{RpcTransport, StreamingRpcTransport};
use trevrpc::{BoxStream, ResponseEnvelope, ResponseFrame, RpcRequest, Status};

use crate::lock;

pub fn runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime")
    })
}

/// The idle timeout of the calls that have one, whose tests pause the time.
pub const IDLE: Duration = Duration::from_secs(1);

/// Answers a call with the frames that the test sends.
pub struct Frames(Mutex<Option<BoxStream<ResponseFrame>>>);

impl Frames {
    pub fn new() -> (mpsc::UnboundedSender<ResponseFrame>, Self) {
        let (frames, received) = mpsc::unbounded_channel();
        let received = stream::unfold(received, |mut received| async move {
            received.recv().await.map(|frame| (Ok(frame), received))
        });
        (frames, Self(Mutex::new(Some(received.boxed()))))
    }
}

#[trevrpc::async_trait]
impl RpcTransport for Frames {
    async fn call(
        &self,
        _request: RpcRequest,
        _body: Vec<u8>,
    ) -> trevrpc::Result<ResponseEnvelope<Bytes>> {
        Err(Status::unimplemented("streaming only").into())
    }
}

#[trevrpc::async_trait]
impl StreamingRpcTransport for Frames {
    async fn streaming_call(
        &self,
        _request: RpcRequest,
        _body: BoxStream<Vec<u8>>,
    ) -> trevrpc::Result<BoxStream<ResponseFrame>> {
        let frames = lock(&self.0).take();
        frames.ok_or_else(|| Status::unavailable("one call only").into())
    }
}

pub fn message() -> ResponseFrame {
    ResponseFrame::message(Bytes::from_static(b"message"))
}
