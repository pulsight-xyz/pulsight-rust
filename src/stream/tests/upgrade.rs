use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

use super::super::{dial, Error, Options, Stream};
use super::{bounded, welcome, TOKEN};

struct Raw {
    url: String,
    seen: Arc<Mutex<Vec<u8>>>,
    accepted: Arc<AtomicUsize>,
}

impl Raw {
    async fn start(answer: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> Raw {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://127.0.0.1:{}/", listener.local_addr().unwrap().port());
        let seen: Arc<Mutex<Vec<u8>>> = Arc::default();
        let accepted: Arc<AtomicUsize> = Arc::default();
        let (record, count, answer) = (seen.clone(), accepted.clone(), Arc::new(answer));
        tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                let (record, answer) = (record.clone(), answer.clone());
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut chunk = [0u8; 4096];
                    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                        match tcp.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => head.extend_from_slice(&chunk[..n]),
                        }
                    }
                    record.lock().unwrap().extend_from_slice(&head);
                    if head.is_empty() {
                        return;
                    }
                    let text = String::from_utf8_lossy(&head).into_owned();
                    let key = text
                        .lines()
                        .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                    let _ = tcp.write_all(&answer(&key)).await;
                    let _ = tcp.flush().await;
                    while let Ok(n) = tcp.read(&mut chunk).await {
                        if n == 0 {
                            break;
                        }
                    }
                });
            }
        });
        Raw {
            url,
            seen,
            accepted,
        }
    }

    fn request(&self) -> String {
        String::from_utf8_lossy(&self.seen.lock().unwrap()).into_owned()
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

fn switching(headers: &str) -> Vec<u8> {
    format!("HTTP/1.1 101 Switching Protocols\r\n{headers}\r\n").into_bytes()
}

fn accept_of(key: &str) -> String {
    derive_accept_key(key.as_bytes())
}

fn text_frame(text: &str) -> Vec<u8> {
    let payload = text.as_bytes();
    let mut out = vec![0x81];
    match payload.len() {
        n if n < 126 => out.push(n as u8),
        n if n <= 0xFFFF => {
            out.push(126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            out.push(127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
    out
}

async fn dial_to(url: &str, token: &str) -> Result<Stream, Error> {
    match tokio::time::timeout(
        Duration::from_secs(5),
        dial(token, Options::default().url(url)),
    )
    .await
    {
        Ok(dialed) => dialed,
        Err(_) => panic!("the dial did not end within 5 s"),
    }
}

fn refused(dialed: Result<Stream, Error>) -> String {
    match dialed {
        Err(Error::Transport(err)) => err.to_string(),
        Err(other) => panic!("got {other:?}, want a transport error"),
        Ok(_) => panic!("the upgrade was accepted"),
    }
}

#[tokio::test]
async fn an_upgrade_answered_with_a_wrong_accept_key_is_refused() {
    let _bound = bounded();
    let raw = Raw::start(|_| {
        switching("Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: bm90IHRoZSBrZXk=\r\n")
    })
    .await;
    let err = refused(dial_to(&raw.url, TOKEN).await);
    assert!(err.contains("Sec-WebSocket-Accept"), "{err}");
}

#[tokio::test]
async fn a_101_without_its_upgrade_or_connection_header_is_refused() {
    let _bound = bounded();
    for missing in ["Upgrade", "Connection"] {
        let raw = Raw::start(move |key| {
            let mut headers = String::new();
            if missing != "Upgrade" {
                headers.push_str("Upgrade: websocket\r\n");
            }
            if missing != "Connection" {
                headers.push_str("Connection: Upgrade\r\n");
            }
            headers.push_str(&format!("Sec-WebSocket-Accept: {}\r\n", accept_of(key)));
            switching(&headers)
        })
        .await;
        let err = refused(dial_to(&raw.url, TOKEN).await);
        assert!(err.contains("did not switch"), "without {missing}: {err}");
    }
}

#[tokio::test]
async fn a_101_naming_an_extension_the_sdk_did_not_offer_is_refused() {
    let _bound = bounded();
    let raw = Raw::start(|key| {
        switching(&format!(
            "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n",
            accept_of(key)
        ))
    })
    .await;
    let err = refused(dial_to(&raw.url, TOKEN).await);
    assert!(err.contains("extension"), "{err}");
}

#[tokio::test]
async fn a_head_that_never_ends_is_refused_at_its_bound_not_at_the_dial_timeout() {
    let _bound = bounded();
    let raw = Raw::start(|_| {
        let mut head = b"HTTP/1.1 101 Switching Protocols\r\n".to_vec();
        for _ in 0..64 {
            head.extend_from_slice(format!("X-Filler: {}\r\n", "a".repeat(1000)).as_bytes());
        }
        head
    })
    .await;
    let err = refused(dial_to(&raw.url, TOKEN).await);
    assert!(err.contains("16 KiB"), "{err}");
}

#[tokio::test]
async fn a_token_an_http_header_cannot_carry_is_refused_before_the_server_sees_a_byte() {
    let _bound = bounded();
    let raw =
        Raw::start(|_| b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n".to_vec())
            .await;
    for token in [
        "pk_live_a\rb",
        "pk_live_a\nb",
        "pk_live_a\r\nX-Injected: 1",
        "pk_live_a b",
        "pk_live_aéb",
        "",
    ] {
        let err = refused(dial_to(&raw.url, token).await);
        assert!(err.contains("HTTP header"), "{token:?}: {err}");
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        (raw.accepted(), raw.request()),
        (0, String::new()),
        "the server saw the token"
    );
}

#[tokio::test]
async fn a_first_frame_in_the_same_segment_as_the_101_is_not_lost() {
    let _bound = bounded();
    let raw = Raw::start(|key| {
        let mut answer = switching(&format!(
            "Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n",
            accept_of(key)
        ));
        answer.extend_from_slice(&text_frame(&welcome("same-segment")));
        answer
    })
    .await;
    let s = dial_to(&raw.url, TOKEN).await.expect("the dial succeeds");
    assert_eq!(s.welcome().connection_id, "same-segment");
}

#[tokio::test]
async fn a_refusal_body_past_4_kib_or_without_a_length_maps_to_no_rest_error_and_is_not_awaited() {
    let _bound = bounded();
    let error = r#"{"error":"invalid api token"}"#;
    let answers = [
        (
            format!(
                "HTTP/1.1 401 Unauthorized\r\nContent-Length: {}\r\n\r\n{error}",
                error.len()
            ),
            true,
        ),
        (
            format!("HTTP/1.1 401 Unauthorized\r\nContent-Length: 5000\r\n\r\n{error}"),
            false,
        ),
        (
            format!("HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\n\r\n{error}"),
            false,
        ),
    ];
    for (answer, maps) in answers {
        let bytes = answer.clone().into_bytes();
        let raw = Raw::start(move |_| bytes.clone()).await;
        match dial_to(&raw.url, TOKEN).await {
            Err(Error::Handshake(he)) => {
                assert_eq!(he.status, 401);
                assert_eq!(
                    he.rest_error().is_some(),
                    maps,
                    "{answer:?} maps to {:?}",
                    he.rest_error()
                );
            }
            Err(other) => panic!("{answer:?}: got {other:?}"),
            Ok(_) => panic!("{answer:?} was accepted"),
        }
    }
}

#[tokio::test]
async fn a_path_or_query_cannot_put_a_second_line_in_the_request() {
    let _bound = bounded();
    let raw =
        Raw::start(|_| b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n".to_vec())
            .await;
    let url = format!("{}a b\r\nX-Injected: 1?q=1\r\nX-Other: 2 3", raw.url);
    match dial_to(&url, TOKEN).await {
        Err(Error::Handshake(he)) => assert_eq!(he.status, 503),
        other => panic!("got {other:?}"),
    }
    let request = raw.request();
    let mut lines = request.split("\r\n");
    let first = lines.next().unwrap_or_default();
    let parts: Vec<&str> = first.split(' ').collect();
    assert_eq!(
        (parts.len(), parts[0], parts[parts.len() - 1]),
        (3, "GET", "HTTP/1.1"),
        "{first:?}"
    );
    for line in lines {
        assert!(
            !line.starts_with("X-Injected") && !line.starts_with("X-Other"),
            "{request:?}"
        );
    }
}
