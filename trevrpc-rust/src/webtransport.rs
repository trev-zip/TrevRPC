//! RPC streams of `WebTransport` sessions: how their frames are carried, and how calls on them are
//! served.

use std::future::pending;
use std::sync::Arc;

use ::h3_quinn::trev_quinn as h3_quinn;
use bytes::{Buf, BufMut as _, Bytes};
use tokio::sync::{Semaphore, watch};

use crate::connection_metadata::ConnectionMetadataStore;
use crate::datagram::Demux;
use crate::framed::{self, FrameRead, FrameWrite, ResponseCodec};
use crate::priority::{PriorityOrder, StreamPriority};
use crate::quic::ServerConnection;
use crate::request_pump::{RequestPumpReader, RequestTransportEvent, poll_peer_reset};
use crate::server::{Origin, Server};
use crate::server_transport::{
    self, IncomingRequest, Permit, ResponseWriter, open_flow, reject_unreadable,
    resolve_connection_metadata,
};
use crate::{Error, Priority, ResponseFrame, Result, Status, TransportKind};

/// `WebTransport` reserves a range of HTTP/3 error codes for application protocol errors. Code 1
/// maps to the first of them plus one; the division term is zero for this value.
pub const CANCELLED_STREAM_CODE: u64 = 0x52e4_a40f_a8dc;

type BidiStream = h3_webtransport::stream::BidiStream<h3_quinn::BidiStream<Bytes>, Bytes>;
type SendStream = h3_webtransport::stream::SendStream<h3_quinn::SendStream<Bytes>, Bytes>;
type RecvStream = h3_webtransport::stream::RecvStream<h3_quinn::RecvStream, Bytes>;

/// What the RPC streams of one session share.
#[derive(Default)]
pub struct SessionState {
    /// The session's datagrams, when it has them.
    pub demux: Option<Arc<Demux>>,
    pub connection_metadata: ConnectionMetadataStore,
}

/// The server's response writer on a session's stream.
struct Writer {
    send: SendStream,
    /// Maps priorities onto the connection's stream priorities.
    order: Arc<PriorityOrder>,
    max_frame_size: usize,
    codec: ResponseCodec,
}

impl FrameWrite for Writer {
    async fn write_frame_chunks(&mut self, chunks: &mut [Bytes]) -> Result<()> {
        for chunk in chunks {
            let chunk = std::mem::take(chunk);
            let mut chunk = &chunk[..];
            while !chunk.is_empty() {
                let written = std::future::poll_fn(|context| {
                    h3::quic::SendStreamUnframed::poll_send(&mut self.send, context, &mut chunk)
                })
                .await
                .map_err(Error::transport)?;
                if written == 0 {
                    return Err(Error::from(Status::internal(
                        "WebTransport stream write made no progress",
                    )));
                }
            }
        }
        Ok(())
    }
}

impl ResponseWriter for Writer {
    async fn write_frames(&mut self, frames: &mut Vec<ResponseFrame>) -> Result<()> {
        let max_frame_size = self.max_frame_size;
        // The writer is the frames' destination too, so the codec is moved out meanwhile.
        let mut codec = std::mem::take(&mut self.codec);
        let written = framed::write_response_frames(self, frames, max_frame_size, &mut codec).await;
        self.codec = codec;
        written
    }

    fn codec(&mut self) -> &mut ResponseCodec {
        &mut self.codec
    }

    async fn stopped(&mut self) -> Result<()> {
        stopped(self.send.stopped().await).await
    }

    fn reset(&mut self) {
        h3::quic::SendStream::reset(&mut self.send, CANCELLED_STREAM_CODE);
    }

    async fn finish(&mut self) -> Result<()> {
        std::future::poll_fn(|context| h3::quic::SendStream::poll_finish(&mut self.send, context))
            .await
            .map_err(Error::transport)
    }

    fn prioritizes(&self) -> bool {
        true
    }

    fn set_priority(&mut self, priority: Priority) {
        h3::quic::SendStream::set_priority(&mut self.send, self.order.order(priority));
    }

    fn stream_priority(&self) -> Option<StreamPriority> {
        Some(StreamPriority::new(
            h3::quic::SendStream::priority(&self.send),
            Arc::clone(&self.order),
        ))
    }
}

/// Maps an h3 `stopped()` result to [`ResponseWriter::stopped`]: `Ok(Some(_))` is the peer's
/// `STOP_SENDING`, `Ok(None)` means the stream is closed and can no longer be stopped, and an
/// error means the connection was lost.
pub async fn stopped<C, E>(result: std::result::Result<Option<C>, E>) -> Result<()>
where
    E: std::error::Error + Send + Sync + 'static,
{
    match result {
        Ok(Some(_)) => Ok(()),
        Ok(None) => pending().await,
        Err(error) => Err(Error::transport(error)),
    }
}

/// The server's request reader on a session's stream.
struct Reader {
    recv: RecvStream,
    connection: ServerConnection,
    /// What is left of the last chunk received.
    chunk: Bytes,
}

impl FrameRead for Reader {
    async fn read_frame_bytes(&mut self, bytes: &mut [u8]) -> Result<Option<usize>> {
        while self.chunk.is_empty() {
            let chunk = std::future::poll_fn(|context| {
                h3::quic::RecvStream::poll_data(&mut self.recv, context)
            })
            .await
            .map_err(Error::transport)?;
            let Some(mut chunk) = chunk else {
                return Ok(None);
            };
            self.chunk = chunk.copy_to_bytes(chunk.remaining());
        }
        let len = bytes.len().min(self.chunk.len());
        let mut dest = bytes;
        dest.put((&mut self.chunk).take(len));
        Ok(Some(len))
    }
}

impl RequestPumpReader for Reader {
    fn stop_trevrpc(&mut self) {
        h3::quic::RecvStream::stop_sending(&mut self.recv, CANCELLED_STREAM_CODE);
    }

    async fn backpressure_event(&mut self) -> Option<RequestTransportEvent> {
        let Self {
            recv, connection, ..
        } = self;
        let reset =
            poll_peer_reset(|context| h3::quic::RecvStream::poll_received_reset(recv, context));
        tokio::select! {
            event = reset => event,
            error = connection.closed() => Some(RequestTransportEvent::connection_lost(error)),
        }
    }
}

/// A stream that a client opened for a call on a session.
pub struct SessionStream {
    pub stream: BidiStream,
    pub session: Arc<SessionState>,
    pub connection: ServerConnection,
    /// Maps priorities onto the connection's stream priorities.
    pub order: Arc<PriorityOrder>,
}

impl SessionStream {
    /// Reads the initial request frame, resolves its connection metadata and, unless
    /// `without_flow`, opens its datagram flow, replying with the failure status when any of them
    /// fails. The stream slot is released before that reply.
    async fn read_request(
        self,
        server: &Server,
        stream_permit: &mut Permit,
        without_flow: bool,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Option<(Writer, Reader, IncomingRequest)> {
        let Self {
            stream,
            session,
            connection,
            order,
        } = self;
        let remote_addr = Some(connection.client_addr());
        let client_certificates = connection.client_certificates();
        let transport = Some(TransportKind::WebTransport);
        let stats = connection.stats();
        let (send, recv) = h3::quic::BidiStream::split(stream);
        let writer = Writer {
            send,
            order,
            max_frame_size: server.max_frame_size(),
            codec: ResponseCodec::default(),
        };
        let mut reader = Reader {
            recv,
            connection,
            chunk: Bytes::new(),
        };
        let incoming = server_transport::read_initial_request(server, &mut reader, shutdown)
            .await
            .and_then(|mut incoming| {
                incoming.remote_addr = remote_addr;
                incoming.client_certificates = client_certificates;
                incoming.transport = transport;
                incoming.stats = Some(stats);
                resolve_connection_metadata(&session.connection_metadata, &mut incoming)?;
                let demux = session.demux.as_deref().filter(|_| !without_flow);
                open_flow(server, demux, &mut incoming)?;
                Ok(incoming)
            });
        match incoming {
            Ok(incoming) => Some((writer, reader, incoming)),
            Err(error) => {
                // Boxed: the rare failure keeps its room out of every stream's future.
                Box::pin(reject_unreadable(
                    server,
                    stream_permit,
                    writer,
                    Origin {
                        remote_addr,
                        transport,
                        early_data: false,
                    },
                    error,
                ))
                .await;
                None
            }
        }
    }

    /// Serves the stream's call, holding `stream_permit` until its STATUS is written.
    pub async fn serve(
        self,
        server: Server,
        request_limit: Option<Arc<Semaphore>>,
        mut stream_permit: Permit,
        mut shutdown: watch::Receiver<bool>,
    ) {
        // The call's future is made in a block, so that what `read_request` returned is not kept
        // beside it in this future.
        let call = {
            let Some((writer, reader, incoming)) = self
                .read_request(&server, &mut stream_permit, false, &mut shutdown)
                .await
            else {
                return;
            };
            server_transport::handle_stream(
                server,
                request_limit,
                stream_permit,
                writer,
                reader,
                incoming,
                shutdown,
            )
        };
        call.await;
    }

    /// Answers the stream's call with the over-limit status.
    pub async fn reject(self, server: Server, mut shutdown: watch::Receiver<bool>) {
        // A rejected stream opens no datagram flow, as on native connections: it is answered at
        // once.
        if let Some((writer, reader, incoming)) = self
            .read_request(&server, &mut Permit::none(), true, &mut shutdown)
            .await
        {
            server_transport::reject_stream(server, writer, reader, incoming).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use h3::quic::{BidiStream as _, SendStream as _};
    use h3_webtransport::server::AcceptedBi;
    use tokio::io::AsyncWriteExt as _;

    use super::Writer;
    use crate::Priority;
    use crate::framed::ResponseCodec;
    use crate::priority::PriorityOrder;
    use crate::server_transport::ResponseWriter as _;

    /// The writer of a call's response gives its stream the transport priority of each priority
    /// it is given.
    #[tokio::test]
    async fn a_response_takes_the_mapped_priority() {
        let (_endpoints, session, client) = crate::test_io::webtransport_pair().await;
        let mut send = client.open_bi(client.session_id()).await.expect("a stream");
        send.write_all(b"x").await.expect("a write");
        let resolver = session
            .accept_bi()
            .await
            .expect("a stream")
            .expect("a stream");
        let Ok(AcceptedBi::BidiStream(_, stream)) = resolver.resolve().await else {
            panic!("expected a WebTransport stream");
        };

        let (send, _recv) = stream.split();
        let mut writer = Writer {
            send,
            order: Arc::new(PriorityOrder::default()),
            max_frame_size: 1024,
            codec: ResponseCodec::default(),
        };
        assert!(writer.prioritizes());
        let expected = PriorityOrder::default();
        for priority in [
            Priority::new(6, true),
            Priority::new(0, false),
            Priority::new(2, false),
        ] {
            writer.set_priority(priority);
            assert_eq!(
                writer.send.priority(),
                Some(expected.order(priority)),
                "{priority:?}"
            );
        }
    }
}
