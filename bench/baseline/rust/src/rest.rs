//! REST: the JSON API of `bench/baseline/README.md`'s REST section, with no RPC framework on either
//! end. The server is an axum router with tower-http's gzip layers, served over TLS by hyper-util's
//! HTTP/1.1-or-HTTP/2 server, and the client is reqwest, over HTTP/2 on one connection (`rest`) or
//! over HTTP/1.1 with a keep-alive pool (`rest-h1`). Both decode JSON into typed values with serde.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::header;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use futures_util::stream;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use serde::ser::SerializeSeq as _;
use serde::{Deserialize, Serialize, Serializer};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tower_http::compression::CompressionLayer;
use tower_http::decompression::RequestDecompressionLayer;

use crate::BoxError;
use crate::bench::Config;
use crate::client::{Echo, PAD_KEY};
use crate::payload::{Extent, Message, Record};

/// The REST transports: HTTP/2 on one connection, and HTTP/1.1 with a keep-alive pool.
pub const REST: &str = "rest";
pub const REST_H1: &str = "rest-h1";
/// The scenarios the REST transports run: a REST service streams no requests.
pub const SCENARIOS: [&str; 4] = ["unary", "server-stream", "first-call", "first-call-resumed"];
/// The `--compression` modes of the REST transports: gzip, as `Content-Encoding`.
pub const COMPRESSIONS: [&str; 2] = ["none", "gzip"];

/// The routes of the JSON API, the Go baseline's (`echo_json.go`).
pub const UNARY_PATH: &str = "/json/unary";
pub const SERVER_STREAM_PATH: &str = "/json/server-stream";

/// How long a stop waits for calls in flight before the server's connections are dropped.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
/// The most of an error response's body an error quotes.
const QUOTED_ERROR_BYTES: usize = 512;

/// Whether `transport` is a REST transport.
pub fn is_rest(transport: &str) -> bool {
    transport == REST || transport == REST_H1
}

/// A record as the JSON API spells it, with the keys of a line of the records payload.
#[derive(Clone, Serialize, Deserialize)]
pub struct JsonRecord {
    ts: u64,
    service: String,
    region: String,
    method: String,
    route: String,
    status: u32,
    latency_ms: u32,
    trace: String,
    user: u32,
}

/// The body of a request, as the server decodes it.
#[derive(Deserialize)]
struct JsonRequest {
    #[serde(default)]
    message: String,
    #[serde(default)]
    count: u32,
    #[serde(default)]
    records: Vec<JsonRecord>,
}

/// An answer, as the server encodes it: the message and index always, and the records when there
/// are any.
#[derive(Serialize)]
struct JsonResponse<'a> {
    message: &'a str,
    index: u32,
    #[serde(skip_serializing_if = "<[JsonRecord]>::is_empty")]
    records: &'a [JsonRecord],
}

/// The JSON API with tower-http's gzip layers: a gzipped request body is decompressed (another
/// encoding is refused with 415), and a response is gzipped when the request's `Accept-Encoding`
/// takes gzip and it is larger than 32 bytes, tower-http's default.
pub fn router() -> Router {
    Router::new()
        .route(UNARY_PATH, post(unary))
        .route(SERVER_STREAM_PATH, post(server_stream))
        .layer(RequestDecompressionLayer::new())
        .layer(CompressionLayer::new())
}

async fn unary(Json(request): Json<JsonRequest>) -> Response {
    Json(JsonResponse {
        message: &request.message,
        index: 0,
        records: &request.records,
    })
    .into_response()
}

/// Answers `count` responses as newline-delimited JSON, each line a chunk of its own. The stream
/// yields to the runtime between lines, so that hyper, which writes what a body has ready in one
/// go, sends each line as it is made, as the Go server flushes each one.
async fn server_stream(Json(request): Json<JsonRequest>) -> Response {
    let lines = stream::unfold((request, 0_u32), |(request, index)| async move {
        if index >= request.count {
            return None;
        }
        if index > 0 {
            tokio::task::yield_now().await;
        }
        let line = serde_json::to_vec(&JsonResponse {
            message: &request.message,
            index,
            records: &request.records,
        })
        .map(|mut line| {
            line.push(b'\n');
            Bytes::from(line)
        });
        Some((line, (request, index + 1)))
    });
    (
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        Body::from_stream(lines),
    )
        .into_response()
}

/// Serves `router()` on `listener` with `tls`, which offers HTTP/2 and HTTP/1.1 by ALPN, until
/// `stop` resolves, then gives the connections up to `SHUTDOWN_GRACE` to finish their calls.
/// Accepted connections set `TCP_NODELAY`, as tonic's server and Go's `net/http` do.
pub async fn serve(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    stop: impl Future<Output = ()>,
) -> Result<(), Infallible> {
    let acceptor = TlsAcceptor::from(tls);
    let service = TowerToHyperService::new(router());
    let builder = auto::Builder::new(TokioExecutor::new());
    let graceful = GracefulShutdown::new();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                // A failed accept, such as one past the open file limit, leaves the others.
                let Ok((tcp, _)) = accepted else {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    continue;
                };
                let _ = tcp.set_nodelay(true);
                let (acceptor, service, builder) =
                    (acceptor.clone(), service.clone(), builder.clone());
                let watcher = graceful.watcher();
                tokio::spawn(async move {
                    let Ok(stream) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let connection = builder
                        .serve_connection(TokioIo::new(stream), service)
                        .into_owned();
                    let _ = watcher.watch(connection).await;
                });
            }
            () = &mut stop => break,
        }
    }
    drop(listener);
    let _ = tokio::time::timeout(SHUTDOWN_GRACE, graceful.shutdown()).await;
    Ok(())
}

/// A REST client, which every worker's clone shares: reqwest's `Client` with its defaults, but for
/// what `README.md` lists.
#[derive(Clone)]
pub struct RestClient {
    client: reqwest::Client,
    unary_url: reqwest::Url,
    server_stream_url: reqwest::Url,
    /// The `bench-pad` header's value, without `--metadata-size` `None`.
    pad: Option<String>,
    gzip: bool,
    /// The HTTP version every response must come over, so that a cell never measures another one
    /// than its transport says.
    version: reqwest::Version,
}

impl RestClient {
    /// A client of `config.transport` over `tls`, whose ALPN it sets to the transport's protocol
    /// alone, that has not connected: its first call connects.
    pub fn new(config: &Config, mut tls: rustls::ClientConfig) -> Result<Self, BoxError> {
        let h1 = config.transport == REST_H1;
        tls.alpn_protocols = vec![if h1 {
            b"http/1.1".to_vec()
        } else {
            b"h2".to_vec()
        }];
        let mut builder = reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            // Every connection goes to the server, whatever proxy the environment names.
            .no_proxy()
            // reqwest asks for gzip responses and decompresses them whenever its gzip feature is
            // on; only the gzip mode asks.
            .gzip(config.compression == "gzip");
        if h1 {
            builder = builder.http1_only();
        }
        // The certificate is the server name's, as the other transports verify it, while the
        // connection goes to --addr.
        let base = match config.addr.parse::<SocketAddr>() {
            Ok(addr) => {
                builder = builder.resolve(&config.server_name, addr);
                format!("https://{}:{}", config.server_name, addr.port())
            }
            Err(_) => format!("https://{}", config.addr),
        };
        Ok(Self {
            client: builder.build()?,
            unary_url: reqwest::Url::parse(&format!("{base}{UNARY_PATH}"))?,
            server_stream_url: reqwest::Url::parse(&format!("{base}{SERVER_STREAM_PATH}"))?,
            pad: (config.metadata_size > 0).then(|| "x".repeat(config.metadata_size)),
            gzip: config.compression == "gzip",
            version: if h1 {
                reqwest::Version::HTTP_11
            } else {
                reqwest::Version::HTTP_2
            },
        })
    }

    /// Posts `message` as JSON, asking for `count` responses, and returns the response once its
    /// status says it succeeded.
    async fn post(
        &self,
        url: &reqwest::Url,
        message: &Message,
        count: u32,
    ) -> Result<reqwest::Response, BoxError> {
        let mut body = serde_json::to_vec(&JsonEchoRequest {
            message: &message.text,
            count,
            records: Records(&message.records),
        })?;
        let mut request = self
            .client
            .post(url.clone())
            .header(header::CONTENT_TYPE, "application/json");
        if self.gzip {
            body = gzip(&body)?;
            request = request.header(header::CONTENT_ENCODING, "gzip");
        }
        if let Some(pad) = &self.pad {
            request = request.header(PAD_KEY, pad);
        }
        let response = request.body(body).send().await?;
        if response.version() != self.version {
            return Err(format!(
                "the response came over {:?}, not {:?}",
                response.version(),
                self.version
            )
            .into());
        }
        let status = response.status();
        if !status.is_success() {
            let text = response.bytes().await.unwrap_or_default();
            let quoted = String::from_utf8_lossy(&text[..text.len().min(QUOTED_ERROR_BYTES)]);
            return Err(format!("{} answered {status}: {quoted:?}", url.path()).into());
        }
        Ok(response)
    }

    pub async fn unary(&self, message: Message) -> Result<Echo, BoxError> {
        let response = self.post(&self.unary_url, &message, 0).await?;
        let echo: JsonEcho = serde_json::from_slice(&response.bytes().await?)?;
        Ok(echo.into())
    }

    pub async fn server_stream(
        &self,
        message: Message,
        count: u32,
    ) -> Result<RestResponses, BoxError> {
        let response = self.post(&self.server_stream_url, &message, count).await?;
        Ok(RestResponses {
            response,
            buffer: Vec::new(),
            scanned: 0,
        })
    }
}

/// gzips `body` at flate2's default level (6), as Go's `compress/gzip` does by default.
fn gzip(body: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(
        Vec::with_capacity(body.len() / 2),
        flate2::Compression::default(),
    );
    encoder.write_all(body)?;
    encoder.finish()
}

/// The body of a request, as the client encodes it, leaving out what is empty as the Go client
/// does: `{"message":…}` for the text payloads, `{"records":[…]}` for the structured one.
#[derive(Serialize)]
struct JsonEchoRequest<'a> {
    #[serde(skip_serializing_if = "str::is_empty")]
    message: &'a str,
    #[serde(skip_serializing_if = "is_zero")]
    count: u32,
    #[serde(skip_serializing_if = "Records::is_empty")]
    records: Records<'a>,
}

#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero(count: &u32) -> bool {
    *count == 0
}

/// A message's records, encoded as an array of objects as they are generated.
struct Records<'a>(&'a [Record]);

impl Records<'_> {
    const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl Serialize for Records<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for record in self.0 {
            seq.serialize_element(&RecordRef {
                ts: record.ts,
                service: record.service,
                region: record.region,
                method: record.method,
                route: record.route,
                status: record.status,
                latency_ms: record.latency_ms,
                trace: record.trace(),
                user: record.user,
            })?;
        }
        seq.end()
    }
}

/// A generated record, encoded as the JSON API spells a record.
#[derive(Serialize)]
struct RecordRef<'a> {
    ts: u64,
    service: &'a str,
    region: &'a str,
    method: &'a str,
    route: &'a str,
    status: u32,
    latency_ms: u32,
    trace: &'a str,
    user: u32,
}

/// An answer, as the client decodes it.
#[derive(Deserialize)]
struct JsonEcho {
    #[serde(default)]
    message: String,
    #[serde(default)]
    index: u32,
    #[serde(default)]
    records: Vec<JsonRecord>,
}

impl From<JsonEcho> for Echo {
    fn from(echo: JsonEcho) -> Self {
        Self {
            extent: Extent::new(echo.message.len(), echo.records.len()),
            index: echo.index,
        }
    }
}

/// A server stream's newline-delimited JSON, one answer a line, read as each arrives.
pub struct RestResponses {
    response: reqwest::Response,
    /// What has arrived and is not yet a whole line.
    buffer: Vec<u8>,
    /// How much of `buffer` has been searched for a newline.
    scanned: usize,
}

impl RestResponses {
    /// The next answer, or `None` once the body ended.
    pub async fn next(&mut self) -> Result<Option<Echo>, BoxError> {
        loop {
            if let Some(newline) = self.buffer[self.scanned..]
                .iter()
                .position(|&byte| byte == b'\n')
            {
                let end = self.scanned + newline;
                let line = &self.buffer[..end];
                let echo = if line.iter().all(u8::is_ascii_whitespace) {
                    None
                } else {
                    Some(serde_json::from_slice::<JsonEcho>(line)?)
                };
                self.buffer.drain(..=end);
                self.scanned = 0;
                match echo {
                    Some(echo) => return Ok(Some(echo.into())),
                    None => continue,
                }
            }
            self.scanned = self.buffer.len();
            match self.response.chunk().await? {
                Some(chunk) => self.buffer.extend_from_slice(&chunk),
                None if self.buffer.iter().all(u8::is_ascii_whitespace) => return Ok(None),
                None => return Err("the server stream ended inside a line".into()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use tower::ServiceExt as _;

    use super::{Records, UNARY_PATH, router};
    use crate::payload::Payload;

    async fn call(request: Request<Body>) -> (StatusCode, header::HeaderMap, Vec<u8>) {
        let response = router().oneshot(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = axum::body::to_bytes(body, usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (parts.status, parts.headers, body)
    }

    fn post(path: &str) -> axum::http::request::Builder {
        Request::post(path).header(header::CONTENT_TYPE, "application/json")
    }

    #[tokio::test]
    async fn unary_echoes_the_message_and_the_records() {
        let record = r#"{"ts":1790000000011,"service":"gateway","region":"us-east-1","method":"GET","route":"/api/v1/cart","status":201,"latency_ms":368,"trace":"abe53deff85f9dfaed43fdd75acd2693","user":938593}"#;
        for (body, want) in [
            (
                format!(r#"{{"records":[{record}]}}"#),
                format!(r#"{{"message":"","index":0,"records":[{record}]}}"#),
            ),
            (
                r#"{"message":"m"}"#.to_owned(),
                r#"{"message":"m","index":0}"#.to_owned(),
            ),
        ] {
            let request = post(UNARY_PATH).body(Body::from(body)).unwrap();
            let (status, _, got) = call(request).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(String::from_utf8(got).unwrap(), want);
        }
    }

    #[tokio::test]
    async fn server_stream_answers_count_lines() {
        let request = post(super::SERVER_STREAM_PATH)
            .body(Body::from(r#"{"message":"s","count":3}"#))
            .unwrap();
        let (status, headers, body) = call(request).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "application/x-ndjson");
        assert_eq!(
            String::from_utf8(body).unwrap(),
            "{\"message\":\"s\",\"index\":0}\n{\"message\":\"s\",\"index\":1}\n{\"message\":\"s\",\"index\":2}\n"
        );
    }

    /// A gzipped request is read, and the answer gzipped when the request takes gzip; another
    /// encoding is refused.
    #[tokio::test]
    async fn gzip_in_both_directions() {
        let message = "x".repeat(1000);
        let body = super::gzip(format!(r#"{{"message":"{message}"}}"#).as_bytes()).unwrap();
        let request = post(UNARY_PATH)
            .header(header::CONTENT_ENCODING, "gzip")
            .header(header::ACCEPT_ENCODING, "gzip")
            .body(Body::from(body))
            .unwrap();
        let (status, headers, body) = call(request).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_ENCODING], "gzip");
        assert!(body.len() < 100, "{} bytes", body.len());
        let mut text = String::new();
        std::io::Read::read_to_string(&mut flate2::read::GzDecoder::new(&body[..]), &mut text)
            .unwrap();
        assert_eq!(text, format!(r#"{{"message":"{message}","index":0}}"#));

        let request = post(UNARY_PATH)
            .body(Body::from(r#"{"message":"m"}"#))
            .unwrap();
        let (_, headers, _) = call(request).await;
        assert!(headers.get(header::CONTENT_ENCODING).is_none());

        let request = post(UNARY_PATH)
            .header(header::CONTENT_ENCODING, "br")
            .body(Body::from("{}"))
            .unwrap();
        assert_eq!(call(request).await.0, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    /// The client spells a structured message's records with the keys of a line of the records
    /// payload, the same object `Record::write_line` writes.
    #[test]
    fn records_encode_as_the_records_payload_lines() {
        let mut payload = Payload::new("structured", 1024, 0);
        let message = payload.next();
        let encoded = serde_json::to_string(&Records(&message.records)).unwrap();
        let mut lines = String::new();
        for record in &message.records {
            record.write_line(&mut lines);
        }
        let want = format!("[{}]", lines.trim_end().replace('\n', ","));
        assert_eq!(encoded, want);
    }
}
