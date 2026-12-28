//! Method descriptors, and the calls made with them.

use std::collections::HashSet;
use std::sync::Mutex;

use bytes::Bytes;
use trevrpc::client::{
    Call, CallOptions, Channel, bidirectional_streaming, client_streaming, server_streaming, unary,
};
use trevrpc::codec::{Raw, RawMessage};
use trevrpc::server::RouteOptions;
use trevrpc::{
    CompressMessages, CompressStream, Error, MethodDelivery, Priority, ResponseEnvelope, RpcKind,
    Status,
};

use crate::stream::Reading;
use crate::{Wake, lock};

/// The one copy of a message type's name that lives as long as the process, which `trevrpc` wants
/// since generated Rust passes literals. There are as many as the program has message types.
fn intern(name: String) -> &'static str {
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

/// A method's descriptor, made once per method.
pub struct Method {
    path: String,
    kind: RpcKind,
    request: &'static str,
    response: &'static str,
    delivery: MethodDelivery,
    compress: CompressMessages,
    compress_stream: CompressStream,
    early_data: bool,
}

impl Method {
    /// The method at `path`, of the messages with these full names.
    #[must_use]
    pub fn new(path: String, kind: RpcKind, request: String, response: String) -> Self {
        Self {
            path,
            kind,
            request: intern(request),
            response: intern(response),
            delivery: MethodDelivery::default(),
            compress: CompressMessages::default(),
            compress_stream: CompressStream::default(),
            early_data: false,
        }
    }

    #[must_use]
    pub const fn with_delivery(mut self, delivery: MethodDelivery) -> Self {
        self.delivery = delivery;
        self
    }

    #[must_use]
    pub const fn with_compression(
        mut self,
        messages: CompressMessages,
        stream: CompressStream,
    ) -> Self {
        self.compress = messages;
        self.compress_stream = stream;
        self
    }

    #[must_use]
    pub const fn with_early_data(mut self, early_data: bool) -> Self {
        self.early_data = early_data;
        self
    }

    #[must_use]
    pub const fn kind(&self) -> RpcKind {
        self.kind
    }

    #[must_use]
    pub const fn delivery(&self) -> MethodDelivery {
        self.delivery
    }

    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// How a server takes the method's calls, whose responses have `priority`.
    ///
    /// # Errors
    ///
    /// `INVALID_ARGUMENT` when it cannot take them.
    pub fn route_options(&self, priority: Option<Priority>) -> Result<RouteOptions, Status> {
        trevrpc::wire::validate_method_path(&self.path)?;
        let mut options = RouteOptions::new()
            .with_compress(self.compress)
            .with_compress_stream(self.compress_stream)
            .with_delivery(self.delivery)
            .with_message_types(self.request, self.response);
        if let Some(priority) = priority {
            options = options.with_priority(priority);
        }
        if self.early_data {
            if !matches!(self.kind, RpcKind::Unary | RpcKind::ServerStreaming) {
                let error = "streams requests, so it takes no early data";
                return Err(Status::invalid_argument(format!("{} {error}", self.path)));
            }
            options = options.with_early_data();
        }
        Ok(options)
    }

    fn prepare<'a, S>(&self, call: Call<'a, Channel, S>) -> Call<'a, Channel, S> {
        let call = call
            .default_delivery(self.delivery)
            .message_types(self.request, self.response)
            .compress(self.compress)
            .compress_stream(self.compress_stream);
        if self.early_data {
            call.early_data()
        } else {
            call
        }
    }

    /// Makes a unary call.
    ///
    /// # Errors
    ///
    /// When the call fails.
    pub async fn unary(
        &self,
        channel: &Channel,
        request: RawMessage,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<Bytes>, Error> {
        let call = unary::<_, _, Bytes, _>(channel, &self.path, &request, options, Raw);
        self.prepare(call).with_response().await
    }

    /// Makes a streaming call, and hands its requests and responses to `call` until it ends.
    /// `request` is the message of a server-streaming one.
    ///
    /// # Errors
    ///
    /// When the call fails on this side, rather than with the server's status.
    pub async fn stream<W: Wake>(
        &self,
        channel: &Channel,
        request: RawMessage,
        options: CallOptions,
        mut call: Reading<W>,
    ) -> Result<Status, Error> {
        call.bound(options.timeout());
        let path = &self.path;
        match self.kind {
            RpcKind::ServerStreaming | RpcKind::Unary => {
                let opening =
                    server_streaming::<_, _, Bytes, _>(channel, path, &request, options, Raw);
                call.read(self.prepare(opening).await?).await
            }
            RpcKind::ClientStreaming => {
                let opening =
                    client_streaming::<_, RawMessage, Bytes, _>(channel, path, options, Raw);
                let (sender, response) = self.prepare(opening).await?.split();
                call.opened(sender);
                call.read(response).await
            }
            RpcKind::BidirectionalStreaming => {
                let opening =
                    bidirectional_streaming::<_, RawMessage, Bytes, _>(channel, path, options, Raw);
                let (sender, response) = self.prepare(opening).await?.split();
                call.opened(sender);
                call.read(response).await
            }
        }
    }
}
