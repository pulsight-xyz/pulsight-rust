use std::io;
use std::sync::Arc;

use futures::future::BoxFuture;
use reqwest::Url;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::handshake::client::generate_key;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::WebSocketStream;

use super::error::{Error, HandshakeError};

pub(crate) const READ_LIMIT: usize = 16 << 20;
const HEAD_LIMIT: usize = 16 << 10;
const HANDSHAKE_BODY_LIMIT: usize = 4 << 10;

pub(crate) trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}

pub(crate) type Io = Box<dyn Duplex>;

pub(crate) type Ws = WebSocketStream<Io>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) tls: bool,
}

pub(crate) type Connector = Arc<dyn Fn(Target) -> BoxFuture<'static, io::Result<Io>> + Send + Sync>;

pub(crate) fn endpoint(raw: &str, timing: bool) -> Result<Url, Error> {
    let mut url =
        Url::parse(raw).map_err(|err| Error::Url(format!("the URL does not parse: {err}")))?;
    let scheme = match url.scheme() {
        "ws" | "http" => "ws",
        "wss" | "https" => "wss",
        other => {
            return Err(Error::Url(format!(
                "the URL's scheme is {other:?}, not wss"
            )))
        }
    };
    if url.set_scheme(scheme).is_err() || url.host().is_none() {
        return Err(Error::Url("the URL names no host".to_string()));
    }
    if timing {
        set_query(&mut url, "timing", "1");
    }
    Ok(url)
}

pub(crate) fn dial_url(base: &Url, replaces: Option<&str>) -> Url {
    let mut url = base.clone();
    if let Some(id) = replaces.filter(|id| !id.is_empty()) {
        set_query(&mut url, "replaces", id);
    }
    url
}

fn set_query(url: &mut Url, key: &str, value: &str) {
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k != key)
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    url.query_pairs_mut()
        .clear()
        .extend_pairs(kept)
        .append_pair(key, value);
}

pub(crate) fn target_of(url: &Url) -> Target {
    let host = url
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let tls = url.scheme() == "wss";
    Target {
        host,
        port: url.port().unwrap_or(if tls { 443 } else { 80 }),
        tls,
    }
}

pub(crate) fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(READ_LIMIT))
        .max_frame_size(Some(READ_LIMIT))
}

fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

pub(crate) fn tls_config() -> Result<Arc<rustls::ClientConfig>, Error> {
    let provider = crypto_provider();
    let verifier =
        rustls_platform_verifier::Verifier::new(provider.clone()).map_err(Error::transport)?;
    client_config(provider, verifier)
}

#[cfg(test)]
pub(crate) fn tls_config_trusting(
    roots: Vec<rustls::pki_types::CertificateDer<'static>>,
) -> Result<Arc<rustls::ClientConfig>, Error> {
    let provider = crypto_provider();
    let verifier =
        rustls_platform_verifier::Verifier::new_with_extra_roots(roots, provider.clone())
            .map_err(Error::transport)?;
    client_config(provider, verifier)
}

fn client_config(
    provider: Arc<rustls::crypto::CryptoProvider>,
    verifier: rustls_platform_verifier::Verifier,
) -> Result<Arc<rustls::ClientConfig>, Error> {
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(Error::transport)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

pub(crate) fn network(tls: Option<Arc<rustls::ClientConfig>>) -> Connector {
    Arc::new(move |target: Target| {
        let tls = tls.clone();
        Box::pin(async move { open(target, tls).await })
    })
}

async fn open(target: Target, tls: Option<Arc<rustls::ClientConfig>>) -> io::Result<Io> {
    let tcp = TcpStream::connect((target.host.as_str(), target.port)).await?;
    tcp.set_nodelay(true)?;
    if !target.tls {
        return Ok(Box::new(tcp));
    }
    let config = tls.ok_or_else(|| io::Error::other("no TLS configuration for a wss URL"))?;
    let name = rustls::pki_types::ServerName::try_from(target.host)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    Ok(Box::new(
        tokio_rustls::TlsConnector::from(config)
            .connect(name, tcp)
            .await?,
    ))
}

pub(crate) fn header_safe(token: &str) -> bool {
    !token.is_empty() && token.bytes().all(|b| b.is_ascii_graphic())
}

fn request_head(url: &Url, key: &str) -> String {
    let mut target = url.path().to_string();
    if let Some(query) = url.query() {
        target.push('?');
        target.push_str(query);
    }
    let host = match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_string(),
    };
    format!(
        "GET {target} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
    )
}

fn handshake_failure(message: &str) -> Error {
    Error::transport(io::Error::new(
        io::ErrorKind::InvalidData,
        format!("the upgrade failed: {message}"),
    ))
}

fn header<'a>(headers: &'a [httparse::Header<'a>], name: &str) -> Option<&'a [u8]> {
    headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value)
}

fn has_token(value: Option<&[u8]>, token: &str) -> bool {
    value.is_some_and(|v| {
        String::from_utf8_lossy(v)
            .split(',')
            .any(|part| part.trim().eq_ignore_ascii_case(token))
    })
}

pub(crate) async fn upgrade(mut io: Io, url: &Url, token: &str) -> Result<Ws, Error> {
    let key = generate_key();
    let mut request = request_head(url, &key).into_bytes();
    request.extend_from_slice(b"Authorization: Bearer ");
    request.extend_from_slice(token.as_bytes());
    request.extend_from_slice(b"\r\n\r\n");
    io.write_all(&request).await.map_err(Error::transport)?;
    io.flush().await.map_err(Error::transport)?;

    let mut buf = Vec::with_capacity(1024);
    let head_len = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
        if buf.len() > HEAD_LIMIT {
            return Err(handshake_failure("the response's head exceeds 16 KiB"));
        }
        let mut chunk = [0u8; 4096];
        let n = io.read(&mut chunk).await.map_err(Error::transport)?;
        if n == 0 {
            return Err(handshake_failure(
                "the connection closed before the server answered",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut headers);
    match response.parse(&buf[..head_len]) {
        Ok(httparse::Status::Complete(_)) => {}
        _ => return Err(handshake_failure("the response does not parse")),
    }
    let status = response.code.unwrap_or(0);
    if status != 101 {
        let wants_body = status == 401 || status == 403;
        let content_length = header(response.headers, "content-length")
            .and_then(|v| std::str::from_utf8(v).ok())
            .and_then(|v| v.trim().parse::<usize>().ok());
        let length = match content_length {
            Some(n) if wants_body && n <= HANDSHAKE_BODY_LIMIT => n,
            _ => 0,
        };
        let mut body = buf[head_len..].to_vec();
        while body.len() < length {
            let mut chunk = [0u8; 1024];
            match io.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => body.extend_from_slice(&chunk[..n]),
            }
        }
        body.truncate(length);
        return Err(Error::Handshake(HandshakeError::new(status, &body)));
    }
    if !has_token(header(response.headers, "upgrade"), "websocket")
        || !has_token(header(response.headers, "connection"), "upgrade")
    {
        return Err(handshake_failure(
            "the server did not switch to the WebSocket protocol",
        ));
    }
    if header(response.headers, "sec-websocket-accept")
        != Some(derive_accept_key(key.as_bytes()).as_bytes())
    {
        return Err(handshake_failure(
            "the server's Sec-WebSocket-Accept does not match the key",
        ));
    }
    if header(response.headers, "sec-websocket-extensions").is_some_and(|v| !v.is_empty()) {
        return Err(handshake_failure(
            "the server answered with an extension the SDK did not offer",
        ));
    }
    let rest = buf[head_len..].to_vec();
    Ok(WebSocketStream::from_partially_read(io, rest, Role::Client, Some(ws_config())).await)
}
