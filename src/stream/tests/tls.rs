use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use rcgen::{BasicConstraints, Certificate, CertificateParams, IsCa, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use super::super::transport::{network, tls_config_trusting};
use super::super::{dial, dial_with, Error, Internals, Options, Stream};
use super::{bounded, welcome, TOKEN};

struct Authority {
    cert: Certificate,
    key: KeyPair,
}

impl Authority {
    fn new() -> Authority {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Authority { cert, key }
    }

    fn root(&self) -> CertificateDer<'static> {
        self.cert.der().clone()
    }

    fn server_for(&self, name: &str) -> Arc<rustls::ServerConfig> {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .signed_by(&key, &self.cert, &self.key)
            .unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let mut config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
            .unwrap();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Arc::new(config)
    }
}

#[derive(Default)]
struct Seen {
    refused: usize,
    alpn: Option<Vec<u8>>,
    authorization: Option<String>,
}

#[allow(clippy::result_large_err)]
async fn tls_server(config: Arc<rustls::ServerConfig>) -> (u16, Arc<Mutex<Seen>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let record = seen.clone();
    let acceptor = tokio_rustls::TlsAcceptor::from(config);
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (acceptor, record) = (acceptor.clone(), record.clone());
            tokio::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    record.lock().unwrap().refused += 1;
                    return;
                };
                record.lock().unwrap().alpn = tls.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
                let headers = record.clone();
                let upgraded = tokio_tungstenite::accept_hdr_async(
                    tls,
                    move |req: &Request, resp: Response| {
                        headers.lock().unwrap().authorization = req
                            .headers()
                            .get("authorization")
                            .map(|v| v.to_str().unwrap_or_default().to_string());
                        Ok(resp)
                    },
                )
                .await;
                let Ok(mut ws) = upgraded else {
                    return;
                };
                let _ = ws.send(WsMessage::text(welcome("over-tls"))).await;
                while let Some(Ok(_)) = ws.next().await {}
            });
        }
    });
    (port, seen)
}

fn trusting(authority: &Authority) -> Internals {
    let config = tls_config_trusting(vec![authority.root()]).expect("the test root is accepted");
    Internals {
        connector: Some(network(Some(config))),
        jitter: |_| 0,
    }
}

async fn bounded_dial(
    dialing: impl std::future::Future<Output = Result<Stream, Error>>,
) -> Result<Stream, Error> {
    tokio::time::timeout(Duration::from_secs(10), dialing)
        .await
        .expect("the dial ended within 10 s")
}

fn refused(dialed: Result<Stream, Error>) -> String {
    match dialed {
        Err(Error::Transport(err)) => err.to_string(),
        Err(other) => panic!("got {other:?}, want a transport error"),
        Ok(_) => panic!("the TLS handshake was accepted"),
    }
}

async fn settle() {
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test]
async fn a_server_no_trusted_root_vouches_for_is_refused_before_it_receives_the_upgrade() {
    let _bound = bounded();
    let authority = Authority::new();
    let (port, seen) = tls_server(authority.server_for("localhost")).await;
    let err = refused(
        bounded_dial(dial(
            TOKEN,
            Options::default().url(format!("wss://localhost:{port}/")),
        ))
        .await,
    );
    assert!(err.contains("UnknownIssuer"), "{err}");
    settle().await;
    let seen = seen.lock().unwrap();
    assert!(seen.refused >= 1, "the server finished a TLS handshake");
    assert_eq!(seen.authorization, None, "the server received the upgrade");
}

#[tokio::test]
async fn a_certificate_from_the_trusted_root_for_another_name_is_refused() {
    let _bound = bounded();
    let authority = Authority::new();
    let (port, seen) = tls_server(authority.server_for("elsewhere.test")).await;
    let url = format!("wss://localhost:{port}/");
    let err = refused(
        bounded_dial(dial_with(
            TOKEN,
            Options::default().url(url),
            trusting(&authority),
        ))
        .await,
    );
    assert!(err.contains("not valid for name"), "{err}");
    settle().await;
    let seen = seen.lock().unwrap();
    assert!(seen.refused >= 1, "the server finished a TLS handshake");
    assert_eq!(seen.authorization, None, "the server received the upgrade");
}

#[tokio::test]
async fn with_the_root_trusted_the_upgrade_completes_over_tls_on_http_1_1() {
    let _bound = bounded();
    let authority = Authority::new();
    for host in ["localhost", "127.0.0.1"] {
        let (port, seen) = tls_server(authority.server_for(host)).await;
        let url = format!("wss://{host}:{port}/");
        let s = bounded_dial(dial_with(
            TOKEN,
            Options::default().url(url),
            trusting(&authority),
        ))
        .await
        .unwrap_or_else(|err| panic!("{host}: {err}"));
        assert_eq!(s.welcome().connection_id, "over-tls", "{host}");
        let seen = seen.lock().unwrap();
        assert_eq!(
            seen.alpn.as_deref(),
            Some(&b"http/1.1"[..]),
            "{host}: the agreed protocol"
        );
        assert_eq!(
            seen.authorization,
            Some(format!("Bearer {TOKEN}")),
            "{host}"
        );
    }
}
