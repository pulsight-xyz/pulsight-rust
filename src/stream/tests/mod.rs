mod golden;
mod stream;
mod tls;
mod upgrade;

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::DuplexStream;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::WebSocketStream;

use super::transport::{Connector, Io, Target};
use super::{dial_with, Disconnected, Error, Internals, Message, Options, Reconnected, Stream};

pub(super) const TOKEN: &str = "pk_live_c0ffee5ecret7a1e";
pub(super) const TEST_TIMEOUT: Duration = Duration::from_secs(300);
const REAL_TIME_BOUND: Duration = Duration::from_secs(60);

pub(super) struct Bound {
    done: Option<std_mpsc::Sender<()>>,
}

impl Drop for Bound {
    fn drop(&mut self) {
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
    }
}

pub(super) fn bounded() -> Bound {
    let name = std::thread::current()
        .name()
        .unwrap_or("a test")
        .to_string();
    let (done, finished) = std_mpsc::channel::<()>();
    std::thread::spawn(move || {
        if let Err(std_mpsc::RecvTimeoutError::Timeout) = finished.recv_timeout(REAL_TIME_BOUND) {
            eprintln!(
                "{name} ran past {} s; the run stops here",
                REAL_TIME_BOUND.as_secs()
            );
            std::process::exit(101);
        }
    });
    Bound { done: Some(done) }
}

pub(super) async fn within<F: std::future::Future>(what: &str, fut: F) -> F::Output {
    match tokio::time::timeout(TEST_TIMEOUT, fut).await {
        Ok(out) => out,
        Err(_) => panic!("{what} did not happen within {} s", TEST_TIMEOUT.as_secs()),
    }
}

#[derive(Deserialize)]
pub(super) struct GoldenClose {
    pub(super) code: u16,
    pub(super) reason: String,
}

#[derive(Deserialize)]
pub(super) struct GoldenFrame {
    pub(super) name: String,
    #[serde(default)]
    pub(super) frame: Option<String>,
    #[serde(default)]
    pub(super) close: Option<GoldenClose>,
}

#[derive(Deserialize)]
pub(super) struct GoldenCloseException {
    pub(super) action: String,
}

#[derive(Deserialize)]
pub(super) struct GoldenCloseRule {
    #[serde(default)]
    pub(super) close: Option<u16>,
    #[serde(default)]
    pub(super) http: Option<String>,
    pub(super) action: String,
    #[serde(default)]
    pub(super) except: Option<GoldenCloseException>,
}

#[derive(Deserialize)]
struct GoldenDoc {
    frames: Vec<GoldenFrame>,
    closes: Vec<GoldenCloseRule>,
}

fn golden_doc() -> &'static GoldenDoc {
    static DOC: OnceLock<GoldenDoc> = OnceLock::new();
    DOC.get_or_init(|| {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/testdata/golden-frames.json"
        ))
        .expect("the golden frames are readable");
        let doc: GoldenDoc = serde_json::from_str(&text).expect("the golden frames parse");
        assert!(!doc.frames.is_empty(), "the golden file holds no frame");
        assert!(
            !doc.closes.is_empty(),
            "the golden file holds no close list"
        );
        doc
    })
}

pub(super) fn golden() -> &'static [GoldenFrame] {
    &golden_doc().frames
}

pub(super) fn golden_closes() -> &'static [GoldenCloseRule] {
    &golden_doc().closes
}

pub(super) fn golden_named(name: &str) -> String {
    golden()
        .iter()
        .find(|g| g.name == name)
        .and_then(|g| g.frame.clone())
        .unwrap_or_else(|| panic!("no golden frame is named {name}"))
}

pub(super) fn welcome_with(id: &str, edit: impl FnOnce(&mut Value)) -> String {
    let mut w: Value =
        serde_json::from_str(&golden_named("welcome")).expect("the golden welcome parses");
    w["connection_id"] = json!(id);
    edit(&mut w);
    w.to_string()
}

pub(super) fn welcome(id: &str) -> String {
    welcome_with(id, |_| {})
}

pub(super) fn probe(n: u64) -> String {
    json!({"type": "event", "room": "r", "kind": "probe", "data": {"n": n}}).to_string()
}

pub(super) fn joined_reply(id: &str, joined: &[&str], refused: &[(&str, &str)]) -> String {
    let rooms: Vec<Value> = joined
        .iter()
        .map(|room| json!({"room": room, "class": "bulk", "kind": "trade", "from": null}))
        .collect();
    let refused: Vec<Value> = refused
        .iter()
        .map(|(room, code)| json!({"room": room, "code": code, "message": "refused"}))
        .collect();
    json!({"type": "joined", "id": id, "rooms": rooms, "refused": refused}).to_string()
}

pub(super) fn error_reply(id: Option<&str>, code: &str, room: Option<&str>, fatal: bool) -> String {
    json!({"type": "error", "id": id, "code": code, "message": format!("{code} here"), "room": room, "fatal": fatal})
        .to_string()
}

pub(super) fn refusal(status: u16, content_type: &str, body: &str) -> ErrorResponse {
    let mut builder = http::Response::builder()
        .status(status)
        .header("content-length", body.len().to_string());
    if !content_type.is_empty() {
        builder = builder.header("content-type", content_type);
    }
    builder
        .body(Some(body.to_string()))
        .expect("a refusal builds")
}

pub(super) fn redirect(location: &str) -> ErrorResponse {
    http::Response::builder()
        .status(307)
        .header("location", location)
        .header("content-length", "0")
        .body(None)
        .expect("a redirect builds")
}

pub(super) type Refuse = Arc<dyn Fn(usize, &Request) -> Option<ErrorResponse> + Send + Sync>;

struct Inner {
    host: String,
    port: u16,
    attempts: AtomicUsize,
    attempted: Mutex<Vec<tokio::time::Instant>>,
    refuse: Mutex<Option<Refuse>>,
    conns: mpsc::UnboundedSender<FakeConn>,
}

pub(super) struct FakeServer {
    inner: Arc<Inner>,
    accepted: tokio::sync::Mutex<mpsc::UnboundedReceiver<FakeConn>>,
}

impl FakeServer {
    pub(super) fn new(host: &str) -> FakeServer {
        let (conns, accepted) = mpsc::unbounded_channel();
        FakeServer {
            inner: Arc::new(Inner {
                host: host.to_string(),
                port: 8000,
                attempts: AtomicUsize::new(0),
                attempted: Mutex::new(Vec::new()),
                refuse: Mutex::new(None),
                conns,
            }),
            accepted: tokio::sync::Mutex::new(accepted),
        }
    }

    pub(super) fn url(&self) -> String {
        format!("ws://{}:{}/", self.inner.host, self.inner.port)
    }

    pub(super) fn attempts(&self) -> usize {
        self.inner.attempts.load(Ordering::SeqCst)
    }

    pub(super) fn attempted(&self) -> Vec<tokio::time::Instant> {
        self.inner.attempted.lock().unwrap().clone()
    }

    pub(super) fn refuse(
        &self,
        refuse: impl Fn(usize, &Request) -> Option<ErrorResponse> + Send + Sync + 'static,
    ) {
        *self.inner.refuse.lock().unwrap() = Some(Arc::new(refuse));
    }

    pub(super) async fn accept(&self) -> FakeConn {
        let mut accepted = self.accepted.lock().await;
        within("a connection", accepted.recv())
            .await
            .expect("the fake server is open")
    }
}

pub(super) fn connector(servers: &[&FakeServer]) -> Connector {
    let servers: Vec<Arc<Inner>> = servers.iter().map(|s| s.inner.clone()).collect();
    Arc::new(move |target: Target| {
        let server = servers
            .iter()
            .find(|s| s.host == target.host && s.port == target.port)
            .cloned();
        Box::pin(async move {
            let Some(server) = server else {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    "no fake server there",
                ));
            };
            let (client, side) = tokio::io::duplex(64 << 20);
            tokio::spawn(serve_one(server, side));
            Ok(Box::new(client) as Io)
        })
    })
}

#[allow(clippy::result_large_err)]
async fn serve_one(server: Arc<Inner>, side: DuplexStream) {
    let attempt = server.attempts.fetch_add(1, Ordering::SeqCst) + 1;
    server
        .attempted
        .lock()
        .unwrap()
        .push(tokio::time::Instant::now());
    let refuse = server.refuse.lock().unwrap().clone();
    let seen: Arc<Mutex<(String, HashMap<String, String>)>> = Arc::default();
    let record = seen.clone();
    let callback = move |req: &Request, resp: Response| {
        let path = req
            .uri()
            .path_and_query()
            .map(|p| p.as_str().to_string())
            .unwrap_or_default();
        let headers = req
            .headers()
            .iter()
            .map(|(k, v)| {
                (
                    k.as_str().to_string(),
                    String::from_utf8_lossy(v.as_bytes()).into_owned(),
                )
            })
            .collect();
        *record.lock().unwrap() = (path, headers);
        match refuse.as_ref().and_then(|refuse| refuse(attempt, req)) {
            Some(refusal) => Err(refusal),
            None => Ok(resp),
        }
    };
    let config = WebSocketConfig::default()
        .max_message_size(None)
        .max_frame_size(None);
    let Ok(ws) =
        tokio_tungstenite::accept_hdr_async_with_config(side, callback, Some(config)).await
    else {
        return;
    };
    let (path, headers) = seen.lock().unwrap().clone();
    let (out, outgoing) = mpsc::unbounded_channel();
    let (inbound_tx, inbound) = mpsc::unbounded_channel();
    let (closed_tx, closed) = watch::channel(None);
    let (pongs_tx, pongs) = watch::channel(0usize);
    let answer = Arc::new(AtomicBool::new(true));
    let (gone_tx, gone) = watch::channel(false);
    let answering = answer.clone();
    tokio::spawn(async move {
        conn_task(ws, outgoing, inbound_tx, answering, closed_tx, pongs_tx).await;
        gone_tx.send_replace(true);
    });
    let _ = server.conns.send(FakeConn {
        path,
        headers,
        out,
        inbound,
        answer,
        closed,
        pongs,
        gone,
    });
}

enum Out {
    Text(String),
    Close(u16, String),
    Ping,
    Drop,
}

pub(super) struct FakeConn {
    pub(super) path: String,
    pub(super) headers: HashMap<String, String>,
    out: mpsc::UnboundedSender<Out>,
    inbound: mpsc::UnboundedReceiver<Value>,
    answer: Arc<AtomicBool>,
    closed: watch::Receiver<Option<(u16, String)>>,
    pongs: watch::Receiver<usize>,
    gone: watch::Receiver<bool>,
}

fn heartbeat_pong(ping: &Value) -> String {
    json!({
        "type": "pong",
        "id": ping["id"],
        "t0_us": ping["t0_us"],
        "recv_us": ping["t0_us"],
        "send_us": ping["t0_us"],
        "slot": 1,
    })
    .to_string()
}

async fn conn_task(
    ws: WebSocketStream<DuplexStream>,
    mut outgoing: mpsc::UnboundedReceiver<Out>,
    inbound: mpsc::UnboundedSender<Value>,
    answer: Arc<AtomicBool>,
    closed: watch::Sender<Option<(u16, String)>>,
    pongs: watch::Sender<usize>,
) {
    let (mut sink, mut read) = ws.split();
    let mut open = true;
    loop {
        tokio::select! {
            out = outgoing.recv(), if open => match out {
                Some(Out::Text(text)) => {
                    if sink.send(WsMessage::text(text)).await.is_err() {
                        return;
                    }
                }
                Some(Out::Close(code, reason)) => {
                    let frame = CloseFrame { code: CloseCode::from(code), reason: reason.into() };
                    let _ = sink.send(WsMessage::Close(Some(frame))).await;
                }
                Some(Out::Ping) => {
                    let _ = sink.send(WsMessage::Ping(Vec::from("are you there").into())).await;
                }
                Some(Out::Drop) => return,
                None => open = false,
            },
            msg = read.next() => match msg {
                Some(Ok(WsMessage::Text(text))) => {
                    let Ok(v) = serde_json::from_str::<Value>(text.as_str()) else {
                        continue;
                    };
                    let heartbeat = v["type"] == "ping" && v["id"].as_str().is_some_and(|id| id.starts_with('h'));
                    if heartbeat && answer.load(Ordering::SeqCst) {
                        if sink.send(WsMessage::text(heartbeat_pong(&v))).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let _ = inbound.send(v);
                }
                Some(Ok(WsMessage::Close(frame))) => {
                    let frame = frame.map(|f| (u16::from(f.code), f.reason.to_string())).unwrap_or((1005, String::new()));
                    closed.send_replace(Some(frame));
                }
                Some(Ok(WsMessage::Pong(_))) => {
                    pongs.send_modify(|n| *n += 1);
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return,
            },
        }
    }
}

impl FakeConn {
    pub(super) fn send(&self, text: impl Into<String>) {
        let _ = self.out.send(Out::Text(text.into()));
    }

    pub(super) fn send_golden(&self, name: &str) {
        self.send(golden_named(name));
    }

    pub(super) fn close(&self, code: u16, reason: &str) {
        let _ = self.out.send(Out::Close(code, reason.to_string()));
    }

    pub(super) fn close_as_golden(&self, name: &str) {
        let g = golden()
            .iter()
            .find(|g| g.name == name)
            .unwrap_or_else(|| panic!("no golden {name}"));
        if let Some(frame) = &g.frame {
            self.send(frame.clone());
        }
        let close = g
            .close
            .as_ref()
            .unwrap_or_else(|| panic!("{name} is no close"));
        self.close(close.code, &close.reason);
    }

    pub(super) async fn barrier(&mut self) {
        let seen = *self.pongs.borrow();
        self.ws_ping();
        self.pongs(seen + 1).await;
    }

    pub(super) fn ws_ping(&self) {
        let _ = self.out.send(Out::Ping);
    }

    pub(super) fn drop_now(&self) {
        let _ = self.out.send(Out::Drop);
    }

    pub(super) fn answer_heartbeats(&self, answer: bool) {
        self.answer.store(answer, Ordering::SeqCst);
    }

    pub(super) fn query(&self, key: &str) -> Option<String> {
        let query = self.path.split_once('?').map(|(_, q)| q).unwrap_or("");
        query.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (k == key).then(|| v.to_string())
        })
    }

    pub(super) async fn next_message(&mut self) -> Value {
        within("a client message", self.inbound.recv())
            .await
            .expect("the connection is open")
    }

    pub(super) async fn expect(&mut self, message_type: &str) -> Value {
        let m = self.next_message().await;
        assert_eq!(m["type"], message_type, "got {m}, want a {message_type}");
        m
    }

    pub(super) fn pending_message(&mut self) -> Option<Value> {
        self.inbound.try_recv().ok()
    }

    pub(super) async fn client_close(&mut self) -> (u16, String) {
        let closed = within("the client's close", self.closed.wait_for(Option::is_some)).await;
        closed
            .expect("the connection task is alive")
            .clone()
            .expect("a close")
    }

    pub(super) async fn gone(&mut self) {
        let _ = self.gone.wait_for(|gone| *gone).await;
    }

    pub(super) async fn pongs(&mut self, n: usize) {
        let _ = within("the client's pongs", self.pongs.wait_for(|seen| *seen >= n)).await;
    }
}

pub(super) fn internals(servers: &[&FakeServer]) -> Internals {
    Internals {
        connector: Some(connector(servers)),
        jitter: |_| 0,
    }
}

pub(super) async fn dial_welcomed(
    fs: &FakeServer,
    welcome: String,
    options: Options,
) -> (Stream, FakeConn) {
    let dialing = dial_with(TOKEN, options.url(fs.url()), internals(&[fs]));
    let accepting = async {
        let conn = fs.accept().await;
        conn.send(welcome);
        conn
    };
    let (stream, conn) = within("the dial", async { tokio::join!(dialing, accepting) }).await;
    (stream.expect("the dial succeeds"), conn)
}

pub(super) async fn dial_test(fs: &FakeServer) -> (Stream, FakeConn) {
    dial_welcomed(fs, welcome("c1"), Options::default()).await
}

pub(super) async fn next(s: &Stream) -> Message {
    within("a message", s.next())
        .await
        .unwrap_or_else(|err| panic!("next: {err}"))
}

pub(super) async fn ended(s: &Stream) -> Error {
    match within("the end of the stream", s.next()).await {
        Ok(m) => panic!("got {m:?} before the error that ended the stream"),
        Err(err) => err,
    }
}

pub(super) async fn disconnected(s: &Stream) -> Disconnected {
    match next(s).await {
        Message::Disconnected(d) => d,
        other => panic!("got {other:?}, want a Disconnected"),
    }
}

pub(super) async fn reconnected(s: &Stream) -> Reconnected {
    let d = disconnected(s).await;
    match next(s).await {
        Message::Reconnected(r) => {
            assert_eq!(
                (r.cause.status, &r.cause.code),
                (d.cause.status, &d.cause.code),
                "the reconnect's cause"
            );
            r
        }
        other => panic!("got {other:?}, want a Reconnected"),
    }
}

pub(super) async fn join_all(s: &Stream, conn: &mut FakeConn, rooms: &[&str]) {
    let replying = async {
        let m = conn.expect("join").await;
        assert_eq!(m["rooms"], json!(rooms));
        conn.send(joined_reply(m["id"].as_str().unwrap(), rooms, &[]));
    };
    let (joined, ()) = within("the join", async {
        tokio::join!(s.join(rooms.iter().copied()), replying)
    })
    .await;
    joined.expect("the join succeeds");
}
