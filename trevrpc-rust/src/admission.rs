//! Validation and admission of browser sessions, over `WebTransport` and WebSocket.

use std::net::SocketAddr;

use http::StatusCode;
use tokio::sync::watch;

use crate::serve::unless_shutting_down;
use crate::server::{AdmissionAnswer, AdmissionHeader, Server, WebTransportAdmission};

/// The request headers as an admission callback sees them.
pub fn admission_headers(headers: &http::HeaderMap) -> Vec<AdmissionHeader<'_>> {
    headers
        .iter()
        .map(|(name, value)| AdmissionHeader {
            name: name.as_str(),
            value: value.as_bytes(),
        })
        .collect()
}

/// A browser session request that was not refused: admitted, or waiting for the answer of an
/// asynchronous admission.
pub struct Admission(Option<AdmissionAnswer>);

impl Admission {
    /// Waits until the session is admitted, or returns the status to refuse it with. It does not
    /// notice a client that leaves meanwhile: the transport does, and drops this then.
    pub async fn admitted(self, shutdown: &mut watch::Receiver<bool>) -> Result<(), StatusCode> {
        let Some(answer) = self.0 else {
            return Ok(());
        };
        let answer = tokio::time::timeout(WebTransportAdmission::TIMEOUT, answer);
        match unless_shutting_down(shutdown, answer).await {
            Some(Ok(true)) => Ok(()),
            Some(Ok(false)) => Err(StatusCode::FORBIDDEN),
            Some(Err(_)) => {
                tracing::warn!("refused a browser session whose admission took too long");
                Err(StatusCode::FORBIDDEN)
            }
            None => Err(StatusCode::SERVICE_UNAVAILABLE),
        }
    }
}

/// Validates a browser session request (`WebTransport` or WebSocket) from the client at
/// `remote_addr` against the shared path and the session admission policy, returning the
/// rejection status when it is refused right away.
#[allow(clippy::too_many_arguments)]
pub fn validate_webtransport_admission(
    server: &Server,
    remote_addr: SocketAddr,
    method: &str,
    path: &str,
    authority: Option<&str>,
    origin: Option<&str>,
    secure: bool,
    headers: &[crate::server::AdmissionHeader<'_>],
) -> Result<Admission, StatusCode> {
    let options = server.options();
    if !options.webtransport_enabled() || path != options.http_path() {
        return Err(StatusCode::NOT_FOUND);
    }
    if let Some(admission) = options.webtransport_admission() {
        let request = crate::server::WebTransportAdmissionRequest {
            remote_addr,
            method,
            path,
            authority,
            origin,
            secure,
            headers,
        };
        return match admission.ask(&request) {
            Ok(true) => Ok(Admission(None)),
            Ok(false) => Err(StatusCode::FORBIDDEN),
            Err(answer) => Ok(Admission(Some(answer))),
        };
    }
    let allowed_authorities = options.webtransport_allowed_authorities();
    if !allowed_authorities.is_empty()
        && !authority.is_some_and(|authority| {
            allowed_authorities
                .iter()
                .any(|allowed| allowed == authority || allowed == authority_host(authority))
        })
    {
        return Err(StatusCode::FORBIDDEN);
    }
    if origin.is_some_and(|origin| {
        let origin = parse_origin(origin);
        !options
            .webtransport_allowed_origins()
            .iter()
            .any(|allowed| origin.is_some() && parse_origin(allowed) == origin)
    }) {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Admission(None))
}

/// Returns the normalized form of an origin serialized as `scheme://host[:port]` (see
/// [`normalize_origin`]), or `None` when `origin` is not one, such as the opaque origin `null`.
pub fn parse_origin(origin: &str) -> Option<String> {
    let (scheme, hostport) = origin.split_once("://")?;
    normalize_origin(scheme, hostport)
}

/// Returns `scheme://host[:port]` with the scheme and host in lower case and the port in decimal,
/// omitted when it is the scheme's default, or `None` when `scheme` or `hostport` is malformed.
pub fn normalize_origin(scheme: &str, hostport: &str) -> Option<String> {
    if scheme.is_empty()
        || !scheme
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+-.".contains(&byte))
        || hostport.is_empty()
        || hostport.contains(['/', '?', '#', '@', '\\', ' '])
    {
        return None;
    }
    let scheme = scheme.to_ascii_lowercase();

    let (host, port) = if let Some(rest) = hostport.strip_prefix('[') {
        // An IPv6 address, which must be in brackets.
        let (host, after) = rest.split_once(']')?;
        if !host.contains(':') {
            return None;
        }
        let port = if after.is_empty() {
            None
        } else {
            Some(after.strip_prefix(':').filter(|port| !port.is_empty())?)
        };
        (host, port)
    } else if let Some((host, port)) = hostport.split_once(':') {
        if port.is_empty() || port.contains(':') {
            return None;
        }
        (host, Some(port))
    } else {
        (hostport, None)
    };
    if host.is_empty() {
        return None;
    }

    let port = match port {
        Some(port) if port.bytes().all(|byte| byte.is_ascii_digit()) => {
            let port = port.parse::<u16>().ok()?;
            (Some(port) != default_port(&scheme)).then_some(port)
        }
        Some(_) => return None,
        None => None,
    };

    let host = host.to_ascii_lowercase();
    let mut origin = scheme;
    origin.push_str("://");
    if host.contains(':') {
        origin.push('[');
        origin.push_str(&host);
        origin.push(']');
    } else {
        origin.push_str(&host);
    }
    if let Some(port) = port {
        origin.push(':');
        origin.push_str(&port.to_string());
    }
    Some(origin)
}

/// Returns the port a URL of `scheme` has when it names none.
fn default_port(scheme: &str) -> Option<u16> {
    match scheme {
        "https" | "wss" => Some(443),
        "http" | "ws" => Some(80),
        _ => None,
    }
}

/// Returns the host of an HTTP authority without its port and the brackets of an IPv6 address.
pub fn authority_host(authority: &str) -> &str {
    if let Some(authority) = authority.strip_prefix('[')
        && let Some((host, _)) = authority.split_once(']')
    {
        return host;
    }
    authority
        .rsplit_once(':')
        .map_or(authority, |(host, _)| host)
}

#[cfg(test)]
mod tests {
    use http::StatusCode;
    use tokio::sync::{oneshot, watch};
    use tokio::time::{Duration, Instant};

    use super::{Admission, validate_webtransport_admission};
    use crate::server::{Server, ServerOptions, WebTransportAdmission};

    #[tokio::test(start_paused = true)]
    async fn an_admission_that_takes_too_long_refuses() {
        let (_running, mut shutdown) = watch::channel(false);
        let mut admit = async |after| {
            let (alive, mut dropped) = oneshot::channel::<()>();
            let answer = async move {
                let _alive = alive;
                tokio::time::sleep(after).await;
                true
            };
            let started = Instant::now();
            let admitted = Admission(Some(Box::pin(answer)))
                .admitted(&mut shutdown)
                .await;
            assert_eq!(
                dropped.try_recv(),
                Err(oneshot::error::TryRecvError::Closed)
            );
            (admitted, started.elapsed())
        };
        let timeout = WebTransportAdmission::TIMEOUT;
        let just = timeout.checked_sub(Duration::from_millis(1)).unwrap();
        assert_eq!(admit(just).await, (Ok(()), just));
        assert_eq!(
            admit(Duration::MAX).await,
            (Err(StatusCode::FORBIDDEN), timeout)
        );
    }

    #[test]
    fn allowed_origins_compare_as_browsers_serialize_them() {
        let mut server = Server::new();
        server.set_options(
            ServerOptions::new()
                .with_webtransport_enabled(true)
                .with_webtransport_allowed_origins(["HTTPS://App.Example:443", "null"]),
        );
        let admit = |origin| {
            validate_webtransport_admission(
                &server,
                "127.0.0.1:1".parse().unwrap(),
                "CONNECT",
                "/trevrpc",
                Some("rpc.example"),
                Some(origin),
                true,
                &[],
            )
            .err()
        };
        assert_eq!(admit("https://app.example"), None);
        assert_eq!(admit("https://APP.example:443"), None);
        assert_eq!(
            admit("https://app.example:8443"),
            Some(StatusCode::FORBIDDEN)
        );
        assert_eq!(admit("http://app.example"), Some(StatusCode::FORBIDDEN));
        // The opaque origin is never admitted, even when listed.
        assert_eq!(admit("null"), Some(StatusCode::FORBIDDEN));
    }
}
