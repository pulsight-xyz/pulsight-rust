use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use super::super::error::Code;
use super::super::session::{
    backoff, Held, HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, MAX_BACKOFF, READER_TURN,
};
use super::super::transport::READ_LIMIT;
use super::super::{
    dial, dial_with, Class, Error, Kind, Message, Options, Payload, Position, Stream,
};
use super::*;

fn names(s: &Stream) -> Vec<String> {
    s.rooms().into_iter().map(|r| r.name).collect()
}

fn event_raw(m: Message) -> String {
    match m {
        Message::Event(e) => e.raw,
        other => panic!("got {other:?}, want an event"),
    }
}

fn close_error(err: Error) -> super::super::CloseError {
    match err {
        Error::Close(e) => e,
        other => panic!("got {other:?}, want a close error"),
    }
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn dial_authenticates_with_the_token_and_exposes_the_welcome() {
    let _bound = bounded();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let seen: Arc<Mutex<Vec<(String, String)>>> = Arc::default();
        let record = seen.clone();
        let ws = tokio_tungstenite::accept_hdr_async(tcp, move |req: &Request, resp: Response| {
            let mut seen = record.lock().unwrap();
            seen.push(("uri".into(), req.uri().to_string()));
            for (k, v) in req.headers() {
                seen.push((
                    k.as_str().to_string(),
                    v.to_str().unwrap_or_default().to_string(),
                ));
            }
            Ok(resp)
        })
        .await
        .unwrap();
        let (mut sink, read) = ws.split();
        sink.send(WsMessage::text(welcome("c1"))).await.unwrap();
        let seen = seen.lock().unwrap().clone();
        (seen, sink, read)
    });
    let url = format!("ws://127.0.0.1:{port}/?x=1");
    let s = within(
        "the dial",
        dial(TOKEN, Options::default().url(url).timing(true)),
    )
    .await
    .expect("the dial succeeds");
    let (seen, _sink, _read) = server.await.unwrap();
    let header = |name: &str| seen.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone());
    assert_eq!(header("uri").as_deref(), Some("/?x=1&timing=1"));
    assert_eq!(header("authorization"), Some(format!("Bearer {TOKEN}")));
    assert_eq!(
        header("sec-websocket-extensions"),
        None,
        "the SDK offers no compression"
    );
    assert_eq!(s.welcome().connection_id, "c1");
    assert_eq!(s.welcome().limits.max_rooms, 20);
    assert_eq!(s.welcome().compression, "none");
}

#[tokio::test(start_paused = true)]
async fn dial_makes_one_attempt_and_returns_the_servers_refusal() {
    let _bound = bounded();
    let busy = FakeServer::new("busy");
    busy.refuse(|_, _| Some(refusal(503, "", "")));
    let err = dial_with(
        TOKEN,
        Options::default().url(busy.url()),
        internals(&[&busy]),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::Handshake(he) if he.status == 503),
        "{err:?}"
    );
    assert_eq!(busy.attempts(), 1);

    let refusing = FakeServer::new("refusing");
    let (dialed, ()) = tokio::join!(
        dial_with(
            TOKEN,
            Options::default().url(refusing.url()),
            internals(&[&refusing])
        ),
        async {
            refusing
                .accept()
                .await
                .close_as_golden("error.fatal.UNAUTHENTICATED");
        }
    );
    let ce = close_error(dialed.unwrap_err());
    assert_eq!((ce.status, ce.code), (4002, Some(Code::Unauthenticated)));
    assert_eq!(refusing.attempts(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_redirect_is_never_followed_so_no_other_origin_receives_the_token() {
    let _bound = bounded();
    let elsewhere = FakeServer::new("elsewhere");
    let away = FakeServer::new("away");
    let target = elsewhere.url();
    away.refuse(move |_, _| Some(redirect(&target)));
    let err = dial_with(
        TOKEN,
        Options::default().url(away.url()),
        internals(&[&away, &elsewhere]),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::Handshake(he) if he.status == 307),
        "{err:?}"
    );
    assert_eq!(
        (away.attempts(), elsewhere.attempts()),
        (1, 0),
        "the other origin was asked"
    );

    let here = FakeServer::new("here");
    here.refuse(|_, req| (req.uri().path() != "/moved").then(|| redirect("/moved")));
    let err = dial_with(
        TOKEN,
        Options::default().url(here.url()),
        internals(&[&here]),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::Handshake(he) if he.status == 307),
        "{err:?}"
    );
    assert_eq!(
        here.attempts(),
        1,
        "a redirect on the same origin was followed"
    );
}

struct Captured;

static LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

impl log::Log for Captured {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        LINES
            .lock()
            .unwrap()
            .push(format!("{} {}", record.target(), record.args()));
    }

    fn flush(&self) {}
}

static LOGGER: Captured = Captured;

#[tokio::test(start_paused = true)]
async fn the_token_reaches_neither_the_url_nor_an_error_a_log_line_or_a_debug_output() {
    let _bound = bounded();
    if log::set_logger(&LOGGER).is_ok() {
        log::set_max_level(log::LevelFilter::Trace);
    }
    let fs = FakeServer::new("tokens");
    let (s, c) = dial_test(&fs).await;
    assert!(!c.path.contains(TOKEN), "{}", c.path);
    assert_eq!(
        c.headers.get("authorization").map(String::as_str),
        Some(format!("Bearer {TOKEN}").as_str())
    );

    let denied = FakeServer::new("denied");
    denied.refuse(|_, _| {
        Some(refusal(
            401,
            "application/json",
            r#"{"error":"invalid api token"}"#,
        ))
    });
    let refused = dial_with(
        TOKEN,
        Options::default().url(denied.url()),
        internals(&[&denied]),
    )
    .await
    .unwrap_err();
    c.close_as_golden("error.fatal.UNAUTHENTICATED");
    let ended = ended(&s).await;
    let mut shown = vec![
        format!("{s:?}"),
        format!("{refused}"),
        format!("{refused:?}"),
        format!("{ended}"),
        format!("{ended:?}"),
    ];
    shown.push(format!("{:?}", refused.rest_error()));
    shown.push(format!("{:?}", std::error::Error::source(&refused)));
    shown.extend(LINES.lock().unwrap().iter().cloned());
    assert!(
        LINES.lock().unwrap().len() > 1,
        "the logger captured nothing"
    );
    for line in shown {
        assert!(!line.contains(TOKEN), "the token shows in {line}");
    }
}

#[tokio::test(start_paused = true)]
async fn join_returns_each_rooms_own_outcome() {
    let _bound = bounded();
    let fs = FakeServer::new("join");
    let (s, mut c) = dial_test(&fs).await;
    let replying = async {
        let m = c.expect("join").await;
        assert_eq!(m["rooms"], json!(["trades.mint.A", "legs.pool.B", "nope"]));
        c.send(
            json!({"type": "joined", "id": m["id"], "rooms": [
                {"room": "legs.pool.B", "class": "bulk", "kind": "leg", "from": {"slot": 7, "tx_index": 2}},
                {"room": "trades.mint.A", "class": "conflated", "kind": "trade", "from": null}
            ], "refused": [{"room": "nope", "code": "INVALID_ROOM", "message": "no such room"}]})
            .to_string(),
        );
    };
    let (joined, ()) = within("the join", async {
        tokio::join!(
            s.join(["trades.mint.A", "legs.pool.B", "trades.mint.A", "nope"]),
            replying
        )
    })
    .await;
    let joined = joined.unwrap();
    assert_eq!(joined.len(), 3);
    assert_eq!(
        (
            joined[0].room.as_str(),
            joined[0].joined(),
            &joined[0].class,
            &joined[0].kind,
            joined[0].from
        ),
        (
            "trades.mint.A",
            true,
            &Some(Class::Conflated),
            &Some(Kind::Trade),
            None
        )
    );
    assert_eq!(
        (joined[1].room.as_str(), &joined[1].kind, joined[1].from),
        (
            "legs.pool.B",
            &Some(Kind::Leg),
            Some(Position {
                slot: 7,
                tx_index: 2
            })
        )
    );
    let refusal = joined[2].refusal.as_ref().expect("nope is refused");
    assert_eq!(
        (joined[2].joined(), &refusal.code, refusal.message.as_str()),
        (false, &Code::InvalidRoom, "no such room")
    );
    assert_eq!(names(&s), ["legs.pool.B", "trades.mint.A"]);
}

#[tokio::test(start_paused = true)]
async fn join_splits_rooms_by_the_welcome_limits() {
    let _bound = bounded();
    let fs = FakeServer::new("split");
    let w = welcome_with("c1", |w| {
        w["limits"]["max_rooms_per_message"] = json!(2);
        w["limits"]["max_client_message_bytes"] = json!(90);
    });
    let (s, mut c) = dial_welcomed(&fs, w, Options::default()).await;
    let long = "x".repeat(40);
    let rooms = ["r1", "r2", long.as_str(), "r3", "r4", "r5"];
    let replying = async {
        let mut sent = Vec::new();
        for _ in 0..3 {
            let m = c.expect("join").await;
            let chunk: Vec<String> = serde_json::from_value(m["rooms"].clone()).unwrap();
            let chunk: Vec<&str> = chunk.iter().map(String::as_str).collect();
            c.send(joined_reply(m["id"].as_str().unwrap(), &chunk, &[]));
            sent.push(m["rooms"].clone());
        }
        sent
    };
    let (joined, sent) = within("the join", async { tokio::join!(s.join(rooms), replying) }).await;
    assert_eq!(
        sent,
        [json!(["r1", "r2"]), json!(["r3", "r4"]), json!(["r5"])]
    );
    let joined = joined.unwrap();
    let outcome: Vec<(&str, bool)> = joined
        .iter()
        .map(|r| (r.room.as_str(), r.joined()))
        .collect();
    assert_eq!(
        outcome,
        [
            ("r1", true),
            ("r2", true),
            (long.as_str(), false),
            ("r3", true),
            ("r4", true),
            ("r5", true)
        ]
    );
    assert_eq!(joined[2].refusal.as_ref().unwrap().code, Code::InvalidRoom);
}

#[tokio::test(start_paused = true)]
async fn join_refused_as_a_whole_is_a_request_error() {
    let _bound = bounded();
    let fs = FakeServer::new("bad");
    let (s, mut c) = dial_test(&fs).await;
    let replying = async {
        let m = c.expect("join").await;
        c.send(error_reply(m["id"].as_str(), "BAD_REQUEST", None, false));
    };
    let (joined, ()) = within("the join", async {
        tokio::join!(s.join(["a.b"]), replying)
    })
    .await;
    assert!(
        matches!(
            joined,
            Err(Error::Request {
                code: Code::BadRequest,
                ..
            })
        ),
        "{joined:?}"
    );
    assert!(s.rooms().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_join_while_reconnecting_waits_for_the_rejoin() {
    let _bound = bounded();
    let fs = FakeServer::new("waits");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A"]).await;
    c.close_as_golden("close.restarting");
    assert!(matches!(next(&s).await, Message::Disconnected(_)));
    let serving = async {
        let mut c2 = fs.accept().await;
        c2.send(welcome("c2"));
        let rejoin = c2.expect("join").await;
        assert_eq!(rejoin["rooms"], json!(["trades.mint.A"]));
        c2.send(joined_reply(
            rejoin["id"].as_str().unwrap(),
            &["trades.mint.A"],
            &[],
        ));
        let m = c2.expect("join").await;
        assert_eq!(m["rooms"], json!(["trades.mint.B"]));
        c2.send(joined_reply(
            m["id"].as_str().unwrap(),
            &["trades.mint.B"],
            &[],
        ));
        c2
    };
    let (joined, _c2) = within("the join", async {
        tokio::join!(s.join(["trades.mint.B"]), serving)
    })
    .await;
    assert!(joined.unwrap()[0].joined());
    assert!(matches!(next(&s).await, Message::Reconnected(_)));
    assert_eq!(names(&s), ["trades.mint.A", "trades.mint.B"]);
}

#[tokio::test(start_paused = true)]
async fn a_join_the_connection_drops_before_answering_is_not_held() {
    let _bound = bounded();
    let fs = FakeServer::new("drops");
    let (s, mut c) = dial_test(&fs).await;
    let dropping = async {
        c.expect("join").await;
        c.drop_now();
    };
    let (joined, ()) = within("the join", async {
        tokio::join!(s.join(["trades.mint.A"]), dropping)
    })
    .await;
    assert!(
        matches!(&joined, Err(Error::Disconnected { rooms }) if rooms.is_empty()),
        "{joined:?}"
    );
    assert!(s.rooms().is_empty());
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let r = reconnected(&s).await;
    assert!(r.rooms.is_empty());
    assert!(c2.pending_message().is_none(), "the rejoin named a room");
}

#[tokio::test(start_paused = true)]
async fn events_arrive_typed_with_their_room() {
    let _bound = bounded();
    let fs = FakeServer::new("events");
    let (s, c) = dial_test(&fs).await;
    c.send_golden("event.trade");
    let Message::Event(e) = next(&s).await else {
        panic!("an event")
    };
    let golden: Value = serde_json::from_str(&golden_named("event.trade")).unwrap();
    assert_eq!(e.room, golden["room"].as_str().unwrap());
    assert_eq!(e.kind, Kind::Trade);
    let Some(Payload::Trade(trade)) = &e.data else {
        panic!("{:?}", e.decode_error)
    };
    assert_eq!(trade.slot, golden["data"]["slot"].as_u64().unwrap());
    assert_eq!(
        serde_json::from_str::<Value>(&e.raw).unwrap(),
        golden["data"]
    );
    assert!(e.timing.is_none());
}

#[tokio::test(start_paused = true)]
async fn a_message_the_sdk_does_not_know_arrives_raw() {
    let _bound = bounded();
    let fs = FakeServer::new("unknown");
    let (s, c) = dial_test(&fs).await;
    let novel = r#"{"type":"novel","n":18446744073709551616}"#;
    c.send(novel);
    c.send(probe(1));
    match next(&s).await {
        Message::Unknown(u) => {
            assert_eq!((u.message_type.as_str(), u.raw.as_str()), ("novel", novel))
        }
        other => panic!("got {other:?}"),
    }
    let Message::Event(e) = next(&s).await else {
        panic!("an event")
    };
    assert_eq!(
        (
            e.kind,
            e.data.is_none(),
            e.decode_error.is_none(),
            e.raw.as_str()
        ),
        (Kind::Unknown("probe".into()), true, true, r#"{"n":1}"#)
    );
}

#[tokio::test(start_paused = true)]
async fn a_gap_is_delivered_and_never_filled() {
    let _bound = bounded();
    let fs = FakeServer::new("gap");
    let (s, c) = dial_test(&fs).await;
    c.send_golden("gap");
    c.send(probe(1));
    let Message::Gap(gap) = next(&s).await else {
        panic!("a gap")
    };
    assert!(gap.last < gap.next);
    assert_eq!(event_raw(next(&s).await), r#"{"n":1}"#);
}

#[tokio::test(start_paused = true)]
async fn a_dropped_room_is_reported_and_no_longer_held() {
    let _bound = bounded();
    let fs = FakeServer::new("dropped");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A", "trades.mint.B"]).await;
    c.send(error_reply(
        None,
        "ROOM_UNAVAILABLE",
        Some("trades.mint.A"),
        false,
    ));
    c.send(error_reply(None, "CAPACITY", None, false));
    match next(&s).await {
        Message::RoomDropped(d) => assert_eq!(
            (d.room.as_str(), d.code),
            ("trades.mint.A", Code::RoomUnavailable)
        ),
        other => panic!("got {other:?}"),
    }
    assert_eq!(names(&s), ["trades.mint.B"]);
    assert!(matches!(next(&s).await, Message::Unknown(u) if u.message_type == "error"));
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_rejoins_the_rooms_and_reports_its_cause_and_outcome() {
    let _bound = bounded();
    let fs = FakeServer::new("rejoin");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A", "trades.mint.B"]).await;
    c.close(1012, "service restart");
    let mut c2 = fs.accept().await;
    assert_eq!(c2.query("replaces").as_deref(), Some("c1"));
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    assert_eq!(m["rooms"], json!(["trades.mint.A", "trades.mint.B"]));
    assert!(m["id"].as_str().unwrap().starts_with('r'));
    c2.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["trades.mint.A"],
        &[("trades.mint.B", "ROOM_LIMIT")],
    ));
    let r = reconnected(&s).await;
    assert_eq!(
        (
            r.cause.status,
            r.cause.reason.as_str(),
            r.attempts,
            r.welcome.connection_id.as_str()
        ),
        (1012, "service restart", 1, "c2")
    );
    let outcome: Vec<(&str, bool)> = r
        .rooms
        .iter()
        .map(|room| (room.room.as_str(), room.joined()))
        .collect();
    assert_eq!(outcome, [("trades.mint.A", true), ("trades.mint.B", false)]);
    assert_eq!(r.rooms[1].refusal.as_ref().unwrap().code, Code::RoomLimit);
    assert_eq!(names(&s), ["trades.mint.A"]);
    assert_eq!(s.welcome().connection_id, "c2");
}

#[tokio::test(start_paused = true)]
async fn a_rejoin_keeps_reading_while_it_paces_its_joins() {
    let _bound = bounded();
    let fs = FakeServer::new("paced");
    let (s, mut c) = dial_test(&fs).await;
    let rooms = ["r1", "r2", "r3", "r4", "r5"];
    join_all(&s, &mut c, &rooms).await;
    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(welcome_with("c2", |w| {
        w["limits"]["max_rooms_per_message"] = json!(1);
        w["limits"]["client_messages_per_second"] = json!(1);
    }));
    let first = c2.expect("join").await;
    assert_eq!(first["rooms"], json!(["r1"]));
    c2.send(error_reply(first["id"].as_str(), "ROOM_LIMIT", None, false));
    let started = Instant::now();
    while names(&s).contains(&"r1".to_string()) {
        assert!(
            started.elapsed() < Duration::from_millis(300),
            "the refusal was not read while the rejoin paced its joins"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let mut asked = 1;
    while c2.pending_message().is_some() {
        asked += 1;
    }
    assert!(
        asked < rooms.len(),
        "every join went out before the refusal was read"
    );
    for _ in asked..rooms.len() {
        let m = c2.expect("join").await;
        let room: Vec<String> = serde_json::from_value(m["rooms"].clone()).unwrap();
        c2.send(joined_reply(
            m["id"].as_str().unwrap(),
            &[room[0].as_str()],
            &[],
        ));
    }
    let r = reconnected(&s).await;
    let outcome: Vec<(&str, bool)> = r
        .rooms
        .iter()
        .map(|room| (room.room.as_str(), room.joined()))
        .collect();
    assert_eq!(
        outcome,
        [
            ("r1", false),
            ("r2", true),
            ("r3", true),
            ("r4", true),
            ("r5", true)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_abnormal_drop_reconnects() {
    let _bound = bounded();
    let fs = FakeServer::new("abnormal");
    let (s, c) = dial_test(&fs).await;
    c.drop_now();
    fs.accept().await.send(welcome("c2"));
    let r = reconnected(&s).await;
    assert_eq!((r.cause.status, r.rooms.len()), (1006, 0));
    assert!(
        std::error::Error::source(&r.cause).is_some(),
        "a 1006 carries the transport's error"
    );
}

#[tokio::test(start_paused = true)]
async fn a_drop_is_reported_as_it_happens_before_the_reconnect() {
    let _bound = bounded();
    let fs = FakeServer::new("reported");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A"]).await;
    c.send_golden("event.trade");
    c.send_golden("gap");
    c.close_as_golden("close.restarting");
    assert!(matches!(next(&s).await, Message::Event(_)));
    assert!(matches!(next(&s).await, Message::Gap(_)));
    let d = disconnected(&s).await;
    assert_eq!(
        (d.cause.status, d.cause.reason.as_str()),
        (1001, "the server is restarting")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), s.next())
            .await
            .is_err(),
        "a message while the stream reconnects"
    );
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    c2.send_golden("event.trade");
    c2.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["trades.mint.A"],
        &[],
    ));
    match next(&s).await {
        Message::Reconnected(r) => assert_eq!(
            (
                r.cause.status,
                r.attempts,
                r.rooms.len(),
                r.rooms[0].joined()
            ),
            (1001, 1, 1, true)
        ),
        other => panic!("got {other:?}"),
    }
    assert!(matches!(next(&s).await, Message::Event(_)));
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_one_disconnected_however_many_attempts_it_takes() {
    let _bound = bounded();
    let fs = FakeServer::new("outage");
    fs.refuse(|attempt, _| (attempt == 2).then(|| refusal(503, "", "")));
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A"]).await;
    c.close_as_golden("close.restarting");
    let mut opened = fs.accept().await;
    opened.send(welcome("c3"));
    opened.expect("join").await;
    opened.drop_now();
    let mut last = fs.accept().await;
    last.send(welcome("c4"));
    let m = last.expect("join").await;
    last.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["trades.mint.A"],
        &[],
    ));
    last.send_golden("event.trade");
    let d = disconnected(&s).await;
    match next(&s).await {
        Message::Reconnected(r) => assert_eq!(
            (d.cause.status, r.cause.status, r.attempts),
            (1001, 1001, 3)
        ),
        other => panic!("got {other:?}"),
    }
    assert!(matches!(next(&s).await, Message::Event(_)));
}

#[tokio::test(start_paused = true)]
async fn a_disconnected_is_delivered_with_the_buffer_full_and_never_counts() {
    let _bound = bounded();
    let fs = FakeServer::new("full");
    let (s, c) = dial_welcomed(&fs, welcome("c1"), Options::default().buffer(2)).await;
    c.send(probe(0));
    c.send(probe(1));
    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    assert_eq!(event_raw(next(&s).await), r#"{"n":0}"#);
    c2.send(welcome("c2"));
    c2.barrier().await;
    assert_eq!(event_raw(next(&s).await), r#"{"n":1}"#);
    reconnected(&s).await;
    c2.send(probe(2));
    assert_eq!(event_raw(next(&s).await), r#"{"n":2}"#);
}

#[tokio::test(start_paused = true)]
async fn every_reconnect_names_the_connection_it_follows() {
    let _bound = bounded();
    let fs = FakeServer::new("names");
    let (s, c) = dial_welcomed(
        &fs,
        welcome_with("first", |w| w["timing"] = json!(true)),
        Options::default().timing(true),
    )
    .await;
    assert_eq!(
        (c.query("replaces"), c.query("timing").as_deref()),
        (None, Some("1"))
    );
    c.drop_now();
    let refused = fs.accept().await;
    refused.close_as_golden("error.fatal.STREAM_LIMIT");
    let accepted = fs.accept().await;
    accepted.send(welcome_with("second", |w| w["timing"] = json!(true)));
    let r = reconnected(&s).await;
    assert_eq!(
        (r.attempts, r.welcome.connection_id.as_str()),
        (2, "second")
    );
    for attempt in [&refused, &accepted] {
        assert_eq!(
            (
                attempt.query("replaces").as_deref(),
                attempt.query("timing").as_deref()
            ),
            (Some("first"), Some("1"))
        );
    }
    accepted.close_as_golden("close.restarting");
    assert_eq!(
        fs.accept().await.query("replaces").as_deref(),
        Some("second")
    );
}

#[tokio::test(start_paused = true)]
async fn a_5xx_before_the_upgrade_is_retried_and_another_status_ends_the_stream() {
    let _bound = bounded();
    let busy = FakeServer::new("busy5xx");
    busy.refuse(|attempt, _| (attempt == 2).then(|| refusal(503, "", "")));
    let (s, c) = dial_test(&busy).await;
    c.drop_now();
    busy.accept().await.send(welcome("c3"));
    let r = reconnected(&s).await;
    assert_eq!((r.cause.status, r.attempts), (1006, 2));

    let refusing = FakeServer::new("refusing4xx");
    refusing.refuse(|attempt, _| (attempt == 2).then(|| refusal(400, "", "")));
    let (s, c) = dial_test(&refusing).await;
    c.drop_now();
    disconnected(&s).await;
    let err = ended(&s).await;
    assert!(
        matches!(&err, Error::Handshake(he) if he.status == 400),
        "{err:?}"
    );
}

async fn waits_at_least_five_seconds(
    status: u16,
    golden: Option<&str>,
) -> super::super::CloseError {
    {
        let fs = FakeServer::new(&format!("busy{status}"));
        fs.refuse(|attempt, _| (attempt == 2).then(|| refusal(429, "", "")));
        let (s, c) = dial_test(&fs).await;
        let closed = Instant::now();
        match golden {
            Some(name) => c.close_as_golden(name),
            None => c.close(status, "busy"),
        }
        fs.accept().await.send(welcome("c3"));
        let r = reconnected(&s).await;
        assert_eq!(r.attempts, 2);
        let attempted = fs.attempted();
        assert_eq!(attempted.len(), 3);
        assert!(
            attempted[1] - closed >= Duration::from_secs(5),
            "{status}: waited {:?}",
            attempted[1] - closed
        );
        assert!(
            attempted[2] - attempted[1] >= Duration::from_secs(5),
            "after a 429: waited {:?}",
            attempted[2] - attempted[1]
        );
        r.cause
    }
}

#[tokio::test(start_paused = true)]
async fn the_sdk_waits_at_least_five_seconds_after_a_1012_or_1013_close_or_a_429() {
    let _bound = bounded();
    assert_eq!(waits_at_least_five_seconds(1012, None).await.status, 1012);
    assert_eq!(
        waits_at_least_five_seconds(1013, Some("close.capacity"))
            .await
            .status,
        1013
    );
}

#[tokio::test(start_paused = true)]
async fn a_close_code_the_transport_does_not_recognise_reconnects_after_at_least_five_seconds() {
    let _bound = bounded();
    let cause = waits_at_least_five_seconds(1014, None).await;
    assert_eq!(
        (cause.status, cause.reason.as_str()),
        (1002, "Protocol violation"),
        "tungstenite no longer replaces a 1014 with its 1002: the substitution rule is dead, remove it"
    );
    assert_eq!(
        cause.to_string(),
        "pulsight stream: closed with a code the transport does not recognise, which it replaced with 1002: Protocol violation"
    );
}

#[tokio::test(start_paused = true)]
async fn a_protocol_error_close_with_its_own_reason_ends_the_stream() {
    let _bound = bounded();
    let fs = FakeServer::new("protocol");
    let (s, c) = dial_test(&fs).await;
    c.close(1002, "a protocol error");
    let ce = close_error(ended(&s).await);
    assert_eq!((ce.status, ce.reason.as_str()), (1002, "a protocol error"));
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(fs.attempts(), 1, "a reconnect after a 1002 the server sent");
}

#[tokio::test(start_paused = true)]
async fn a_stream_limit_after_a_drop_is_retried_until_the_slot_is_free() {
    let _bound = bounded();
    let fs = FakeServer::new("slot");
    let (s, c) = dial_welcomed(
        &fs,
        welcome_with("c1", |w| w["limits"]["ping_interval_ms"] = json!(25_000)),
        Options::default(),
    )
    .await;
    c.drop_now();
    fs.accept()
        .await
        .close_as_golden("error.fatal.STREAM_LIMIT");
    fs.accept().await.send(welcome("c3"));
    let r = reconnected(&s).await;
    assert_eq!((r.cause.status, r.attempts), (1006, 2));
    let attempted = fs.attempted();
    assert!(
        attempted[2] - attempted[1] >= Duration::from_secs(5),
        "waited {:?} after a 4004",
        attempted[2] - attempted[1]
    );
}

#[tokio::test(start_paused = true)]
async fn a_stream_limit_after_a_drop_is_retried_until_the_dead_connection_must_be_gone() {
    let _bound = bounded();
    let fs = FakeServer::new("gone");
    let (s, c) = dial_welcomed(
        &fs,
        welcome_with("c1", |w| w["limits"]["ping_interval_ms"] = json!(25_000)),
        Options::default(),
    )
    .await;
    let dropped = Instant::now();
    c.drop_now();
    let deadline = dropped + Duration::from_secs(25) + Duration::from_secs(60);
    let refusing = async {
        loop {
            fs.accept()
                .await
                .close_as_golden("error.fatal.STREAM_LIMIT");
        }
    };
    let ending = async {
        let d = disconnected(&s).await;
        (d, ended(&s).await)
    };
    let (d, err) = tokio::select! {
        _ = refusing => unreachable!(),
        ended = ending => ended,
    };
    assert_eq!(d.cause.status, 1006);
    let ce = close_error(err);
    assert_eq!((ce.status, ce.code), (4004, Some(Code::StreamLimit)));
    let tried = &fs.attempted()[1..];
    assert!(tried.len() >= 3, "{} attempts", tried.len());
    for at in &tried[..tried.len() - 1] {
        assert!(
            *at < deadline,
            "a 4004 {:?} after the deadline was retried",
            *at - deadline
        );
    }
    assert!(
        *tried.last().unwrap() >= deadline,
        "the stream ended before the deadline"
    );
    for pair in tried.windows(2) {
        assert!(
            pair[1] - pair[0] >= Duration::from_secs(5),
            "waited {:?} after a 4004",
            pair[1] - pair[0]
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_limit_on_dial_or_after_a_server_close_ends_the_stream() {
    let _bound = bounded();
    let refusing = FakeServer::new("limit");
    let (dialed, ()) = tokio::join!(
        dial_with(
            TOKEN,
            Options::default().url(refusing.url()),
            internals(&[&refusing])
        ),
        async {
            refusing
                .accept()
                .await
                .close_as_golden("error.fatal.STREAM_LIMIT");
        }
    );
    assert_eq!(close_error(dialed.unwrap_err()).status, 4004);

    let fs = FakeServer::new("limit2");
    let (s, c) = dial_test(&fs).await;
    c.close_as_golden("close.restarting");
    fs.accept()
        .await
        .close_as_golden("error.fatal.STREAM_LIMIT");
    assert_eq!(disconnected(&s).await.cause.status, 1001);
    let ce = close_error(ended(&s).await);
    assert_eq!((ce.status, ce.code), (4004, Some(Code::StreamLimit)));
    assert_eq!(fs.attempts(), 2);
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_refused_with_the_apis_error_unwraps_to_the_rest_clients_error() {
    let _bound = bounded();
    let refuse = |status: u16, content_type: &'static str, body: &'static str| async move {
        let fs = FakeServer::new(&format!("api{status}{}", body.len()));
        fs.refuse(move |_, _| Some(refusal(status, content_type, body)));
        match dial_with(TOKEN, Options::default().url(fs.url()), internals(&[&fs])).await {
            Err(Error::Handshake(he)) => {
                assert_eq!(he.status, status);
                he
            }
            other => panic!("got {other:?}, want a handshake error {status}"),
        }
    };
    let he = refuse(
        403,
        "application/json",
        r#"{"error":"api token lacks the stream:read scope"}"#,
    )
    .await;
    assert!(
        matches!(he.rest_error(), Some(crate::Error::MissingScope { message }) if message == "api token lacks the stream:read scope")
    );
    assert!(he.to_string().contains("stream:read"), "{he}");
    let source = std::error::Error::source(&he).and_then(|s| s.downcast_ref::<crate::Error>());
    assert!(matches!(source, Some(crate::Error::MissingScope { .. })));
    assert!(matches!(
        Error::Handshake(he).rest_error(),
        Some(crate::Error::MissingScope { .. })
    ));

    let he = refuse(401, "application/json", r#"{"error":"invalid api token"}"#).await;
    assert!(
        matches!(he.rest_error(), Some(crate::Error::Api { status: 401, .. })),
        "{:?}",
        he.rest_error()
    );

    for (status, content_type, body) in [
        (403, "text/html", "<html>blocked at the edge</html>"),
        (401, "", ""),
        (404, "application/json", r#"{"error":"not found"}"#),
    ] {
        let he = refuse(status, content_type, body).await;
        assert!(
            he.rest_error().is_none(),
            "HTTP {status} {body:?} maps to {:?}",
            he.rest_error()
        );
        assert!(std::error::Error::source(&he).is_none());
    }
}

#[test]
fn backoff_doubles_to_its_cap_with_jitter() {
    let _bound = bounded();
    let bases = [1, 2, 4, 8, 16, 30, 30, 30].map(Duration::from_secs);
    for (attempt, base) in bases.into_iter().enumerate() {
        let attempt = attempt as u32;
        let (lo, hi) = (
            backoff(attempt, false, |_| 0),
            backoff(attempt, false, |n| n - 1),
        );
        assert_eq!((lo, hi), (base / 2, base), "attempt {attempt}");
        assert!(
            backoff(attempt, true, |_| 0) >= Duration::from_secs(5),
            "attempt {attempt} when busy"
        );
        assert!(hi <= MAX_BACKOFF);
    }
}

const FATAL_CLOSES: [(&str, u16, Option<Code>); 9] = [
    ("error.fatal.MISSING_SCOPE", 4003, Some(Code::MissingScope)),
    (
        "error.fatal.CREDIT_EXHAUSTED",
        4005,
        Some(Code::CreditExhausted),
    ),
    ("error.fatal.RATE_LIMITED", 4010, Some(Code::RateLimited)),
    ("error.fatal.STREAM_LIMIT", 4004, Some(Code::StreamLimit)),
    (
        "error.fatal.PROTOCOL_ERROR",
        4009,
        Some(Code::ProtocolError),
    ),
    ("error.fatal.EGRESS_LIMIT", 4012, Some(Code::EgressLimit)),
    ("error.fatal.REPLACED", 4013, Some(Code::Replaced)),
    ("error.fatal.MONTHLY_CAP", 4006, Some(Code::MonthlyCap)),
    ("close.message_too_big", 1009, None),
];

fn rest_of(code: &Option<Code>, err: &Error) -> bool {
    match code {
        Some(Code::MissingScope) => {
            matches!(err.rest_error(), Some(crate::Error::MissingScope { .. }))
        }
        Some(Code::CreditExhausted) => {
            matches!(err.rest_error(), Some(crate::Error::CreditExhausted { .. }))
        }
        Some(Code::RateLimited) => {
            matches!(err.rest_error(), Some(crate::Error::RateLimited { .. }))
        }
        _ => err.rest_error().is_none(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_fatal_close_ends_the_stream_with_its_typed_error() {
    let _bound = bounded();
    for (i, (name, status, code)) in FATAL_CLOSES.into_iter().enumerate() {
        let fs = FakeServer::new(&format!("fatal{i}"));
        let (s, c) = dial_test(&fs).await;
        c.send_golden("event.trade");
        c.close_as_golden(name);
        assert!(
            matches!(next(&s).await, Message::Event(_)),
            "{name}: the messages before the close come first"
        );
        let err = ended(&s).await;
        assert!(
            rest_of(&code, &err),
            "{name}: {err:?} and the REST client's error"
        );
        let ce = close_error(err);
        assert_eq!((ce.status, &ce.code), (status, &code), "{name}");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(fs.attempts(), 1, "{name}: a reconnect after a fatal close");
    }
}

#[tokio::test(start_paused = true)]
async fn a_fatal_error_whose_close_is_lost_still_ends_the_stream_with_its_typed_error() {
    let _bound = bounded();
    for (i, (name, status, code)) in FATAL_CLOSES.into_iter().enumerate() {
        if code.is_none() {
            continue;
        }
        let fs = FakeServer::new(&format!("lost{i}"));
        let (s, mut c) = dial_test(&fs).await;
        c.send_golden("event.trade");
        c.send_golden(name);
        c.barrier().await;
        c.drop_now();
        assert!(
            matches!(next(&s).await, Message::Event(_)),
            "{name}: the messages before the error come first"
        );
        let err = ended(&s).await;
        assert!(
            rest_of(&code, &err),
            "{name}: {err:?} and the REST client's error"
        );
        let ce = close_error(err);
        assert_eq!((ce.status, &ce.code), (status, &code), "{name}");
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(fs.attempts(), 1, "{name}: a reconnect after a fatal error");
    }
}

#[tokio::test(start_paused = true)]
async fn close_while_the_stream_reconnects_ends_it() {
    let _bound = bounded();
    let fs = FakeServer::new("closing");
    fs.refuse(|attempt, _| (attempt > 1).then(|| refusal(503, "", "")));
    let (s, c) = dial_test(&fs).await;
    c.drop_now();
    disconnected(&s).await;
    tokio::time::sleep(Duration::from_secs(10)).await;
    within("the close", s.close()).await;
    assert!(matches!(s.next().await, Err(Error::Closed)));
    let attempts = fs.attempts();
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(
        fs.attempts(),
        attempts,
        "the stream kept reconnecting after its close"
    );
}

#[tokio::test(start_paused = true)]
async fn a_leave_lets_go_of_its_rooms_at_once_so_a_drop_before_the_answer_does_not_rejoin_them() {
    let _bound = bounded();
    let fs = FakeServer::new("leaves");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A", "trades.mint.B"]).await;
    let dropping = async {
        let m = c.expect("leave").await;
        assert_eq!(m["rooms"], json!(["trades.mint.A"]));
        assert_eq!(
            names(&s),
            ["trades.mint.B"],
            "a room held while its leave is unanswered"
        );
        c.drop_now();
    };
    let (left, ()) = within("the leave", async {
        tokio::join!(s.leave(["trades.mint.A"]), dropping)
    })
    .await;
    left.expect("the leave succeeds");
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    assert_eq!(m["rooms"], json!(["trades.mint.B"]));
    c2.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["trades.mint.B"],
        &[],
    ));
    let r = reconnected(&s).await;
    assert_eq!(
        r.rooms.iter().map(|r| r.room.as_str()).collect::<Vec<_>>(),
        ["trades.mint.B"]
    );
    assert_eq!(names(&s), ["trades.mint.B"]);
}

#[tokio::test(start_paused = true)]
async fn leave_stops_rejoining_the_room() {
    let _bound = bounded();
    let fs = FakeServer::new("stops");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["trades.mint.A", "trades.mint.B"]).await;
    let answering = async {
        let m = c.expect("leave").await;
        c.send(json!({"type": "left", "id": m["id"], "rooms": ["trades.mint.A"]}).to_string());
    };
    let (left, ()) = within("the leave", async {
        tokio::join!(s.leave(["trades.mint.A"]), answering)
    })
    .await;
    left.unwrap();
    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    assert_eq!(m["rooms"], json!(["trades.mint.B"]));
}

fn event_of_size(n: usize) -> String {
    let (head, tail) = (
        r#"{"type":"event","room":"r","kind":"probe","data":""#,
        r#""}"#,
    );
    format!("{head}{}{tail}", "a".repeat(n - head.len() - tail.len()))
}

#[tokio::test(start_paused = true)]
async fn a_message_past_the_read_bound_ends_the_stream() {
    let _bound = bounded();
    let fs = FakeServer::new("bound");
    let (s, mut c) = dial_test(&fs).await;
    c.send(event_of_size(READ_LIMIT));
    assert!(matches!(next(&s).await, Message::Event(e) if e.kind == Kind::Unknown("probe".into())));
    c.send(event_of_size(READ_LIMIT + 1));
    let ce = close_error(ended(&s).await);
    assert_eq!(ce.status, 1009);
    assert_eq!(
        ce.reason,
        format!(
            "a message of at least {} bytes exceeded the SDK's read bound of {READ_LIMIT} bytes",
            READ_LIMIT + 1
        )
    );
    assert_eq!(c.client_close().await.0, 1009);
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert_eq!(
        fs.attempts(),
        1,
        "a reconnect after a message past the bound"
    );
}

#[tokio::test(start_paused = true)]
async fn falling_behind_ends_the_stream_without_dropping_a_message() {
    let _bound = bounded();
    let fs = FakeServer::new("behind");
    let (s, mut c) = dial_welcomed(&fs, welcome("c1"), Options::default().buffer(4)).await;
    for n in 0..5 {
        c.send(probe(n));
    }
    assert_eq!(
        c.client_close().await,
        (1000, "the client fell behind".to_string())
    );
    for n in 0..4 {
        assert_eq!(event_raw(next(&s).await), format!(r#"{{"n":{n}}}"#));
    }
    assert!(matches!(
        ended(&s).await,
        Error::BufferOverflow { capacity: 4 }
    ));
}

#[tokio::test(start_paused = true)]
async fn falling_behind_while_a_rejoin_holds_the_messages_keeps_room_for_them_and_the_reconnect() {
    let _bound = bounded();
    let fs = FakeServer::new("holds");
    let (s, mut c) = dial_welcomed(&fs, welcome("c1"), Options::default().buffer(4)).await;
    join_all(&s, &mut c, &["trades.mint.A"]).await;
    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    for n in 0..3 {
        c2.send(probe(n));
    }
    c2.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["trades.mint.A"],
        &[],
    ));
    reconnected(&s).await;
    for n in 0..3 {
        assert_eq!(event_raw(next(&s).await), format!(r#"{{"n":{n}}}"#));
    }

    let fs = FakeServer::new("holds2");
    let (s, mut c) = dial_welcomed(&fs, welcome("c1"), Options::default().buffer(4)).await;
    join_all(&s, &mut c, &["trades.mint.A"]).await;
    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    c2.expect("join").await;
    for n in 0..4 {
        c2.send(probe(n));
    }
    assert_eq!(c2.client_close().await.0, 1000);
    assert!(matches!(next(&s).await, Message::Disconnected(_)));
    assert!(matches!(
        ended(&s).await,
        Error::BufferOverflow { capacity: 4 }
    ));
}

#[tokio::test(start_paused = true)]
async fn the_socket_is_read_on_while_the_caller_is_slow() {
    let _bound = bounded();
    let fs = FakeServer::new("slow");
    let (s, mut c) = dial_welcomed(&fs, welcome("c1"), Options::default().buffer(64)).await;
    for n in 0..40 {
        c.send(probe(n));
    }
    c.barrier().await;
    for n in 0..40 {
        assert_eq!(event_raw(next(&s).await), format!(r#"{{"n":{n}}}"#));
    }
}

#[tokio::test(start_paused = true)]
async fn server_pings_are_answered() {
    let _bound = bounded();
    let fs = FakeServer::new("pings");
    let (_s, mut c) = dial_test(&fs).await;
    c.barrier().await;
    c.barrier().await;
}

#[tokio::test(start_paused = true)]
async fn clock_offset_comes_from_the_sdks_own_pings() {
    let _bound = bounded();
    let skew_us: i64 = 2_000_000;
    let fs = FakeServer::new("clock");
    let (s, mut c) = dial_welcomed(
        &fs,
        welcome_with("c1", |w| w["timing"] = json!(true)),
        Options::default().timing(true),
    )
    .await;
    assert!(s.clock_offset().is_none(), "an offset before any pong");
    let pong = |ping: &Value, t0: i64| {
        let recv = ping["t0_us"].as_i64().unwrap() + skew_us;
        json!({"type": "pong", "id": ping["id"], "t0_us": t0, "recv_us": recv, "send_us": recv, "slot": 1}).to_string()
    };
    let first = c.expect("ping").await;
    assert!(
        first["id"].as_str().is_some_and(|id| !id.is_empty())
            && first["t0_us"].as_i64().unwrap() > 0,
        "{first}"
    );
    c.send(pong(&first, first["t0_us"].as_i64().unwrap() + 1));
    let second = c.expect("ping").await;
    assert!(
        s.clock_offset().is_none(),
        "a pong that does not echo the ping's t0 was measured"
    );
    c.send(pong(&second, second["t0_us"].as_i64().unwrap()));
    c.barrier().await;
    let off = s.clock_offset().expect("an offset");
    assert!(
        (off.offset_us - skew_us).unsigned_abs() <= off.uncertainty.as_micros() as u64 + 1000,
        "{off:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn close_ends_the_stream() {
    let _bound = bounded();
    let fs = FakeServer::new("close");
    let (s, mut c) = dial_test(&fs).await;
    c.send(probe(1));
    c.barrier().await;
    let (closed, client_close) = tokio::join!(s.close(), async {
        let close = c.client_close().await;
        c.close(1000, "");
        close
    });
    let () = closed;
    assert_eq!(client_close.0, 1000);
    assert!(matches!(s.next().await, Err(Error::Closed)));
    assert!(matches!(s.join(["a"]).await, Err(Error::Closed)));
    assert!(matches!(s.leave(["a"]).await, Err(Error::Closed)));
    within("a second close", s.close()).await;
}

#[tokio::test(start_paused = true)]
async fn dropping_the_stream_closes_it() {
    let _bound = bounded();
    let fs = FakeServer::new("dropping");
    let (s, mut c) = dial_test(&fs).await;
    drop(s);
    assert_eq!(c.client_close().await.0, 1000);
}

#[tokio::test(start_paused = true)]
async fn the_messages_view_ends_with_the_error_that_ended_the_stream() {
    let _bound = bounded();
    let fs = FakeServer::new("view");
    let (s, c) = dial_test(&fs).await;
    c.send(probe(1));
    c.close_as_golden("error.fatal.PROTOCOL_ERROR");
    let items: Vec<Result<Message, Error>> = within("the view", s.messages().collect()).await;
    assert_eq!(items.len(), 2);
    assert!(matches!(&items[0], Ok(Message::Event(_))));
    assert!(matches!(&items[1], Err(Error::Close(ce)) if ce.status == 4009));
}

#[tokio::test(start_paused = true)]
async fn a_silent_connection_is_a_drop_once_the_heartbeat_times_out() {
    let _bound = bounded();
    let fs = FakeServer::new("silent");
    fs.refuse(|attempt, _| (attempt == 2).then(|| refusal(503, "", "")));
    let (s, mut c) = dial_test(&fs).await;
    c.answer_heartbeats(false);
    let opened = Instant::now();
    let ping = c.expect("ping").await;
    assert!(
        ping["id"].as_str().is_some_and(|id| id.starts_with('h')),
        "{ping}"
    );
    assert_eq!(Instant::now() - opened, HEARTBEAT_INTERVAL);
    let d = disconnected(&s).await;
    assert_eq!(d.cause.status, 1006);
    let closed_at_once = tokio::time::timeout(Duration::from_millis(10), c.gone()).await;
    assert!(
        closed_at_once.is_ok(),
        "the silent connection stayed open past the verdict"
    );
    assert_eq!(
        d.cause.to_string(),
        "pulsight stream: connection lost: no message arrived in the 10 s after a ping"
    );
    assert!(Instant::now() - opened >= HEARTBEAT_INTERVAL + HEARTBEAT_TIMEOUT);
    let accepted = fs.accept().await;
    accepted.send(welcome("c3"));
    match next(&s).await {
        Message::Reconnected(r) => assert_eq!(
            (r.cause.status, r.attempts, r.cause.to_string()),
            (1006, 2, d.cause.to_string())
        ),
        other => panic!("got {other:?}"),
    }
    assert_eq!(accepted.query("replaces").as_deref(), Some("c1"));
}

#[tokio::test(start_paused = true)]
async fn events_keep_a_connection_up_while_its_pong_is_withheld() {
    let _bound = bounded();
    let fs = FakeServer::new("events-up");
    let (s, mut c) = dial_test(&fs).await;
    c.answer_heartbeats(false);
    c.expect("ping").await;
    tokio::time::sleep(HEARTBEAT_TIMEOUT / 2).await;
    c.send(probe(1));
    assert_eq!(event_raw(next(&s).await), r#"{"n":1}"#);
    c.expect("ping").await;
    assert_eq!(fs.attempts(), 1, "the connection was replaced");
}

#[tokio::test(start_paused = true)]
async fn a_pong_in_time_keeps_the_connection_up() {
    let _bound = bounded();
    let fs = FakeServer::new("pong-up");
    let (_s, mut c) = dial_test(&fs).await;
    c.answer_heartbeats(false);
    for _ in 0..3 {
        let ping = c.expect("ping").await;
        c.send(json!({"type": "pong", "id": ping["id"], "t0_us": ping["t0_us"], "recv_us": 1, "send_us": 1, "slot": 1}).to_string());
    }
    assert_eq!(fs.attempts(), 1, "the connection was replaced");
}

#[tokio::test(start_paused = true)]
async fn a_late_verdict_gives_the_messages_still_arriving_their_turn() {
    let _bound = bounded();
    let fs = FakeServer::new("late");
    let (s, mut c) = dial_test(&fs).await;
    c.answer_heartbeats(false);
    c.expect("ping").await;
    tokio::time::sleep(HEARTBEAT_TIMEOUT + READER_TURN / 2).await;
    c.send(probe(1));
    assert_eq!(event_raw(next(&s).await), r#"{"n":1}"#);
    c.expect("ping").await;
    assert_eq!(
        fs.attempts(),
        1,
        "the late verdict condemned a connection whose message was arriving"
    );
}

#[tokio::test(start_paused = true)]
async fn the_heartbeats_pongs_feed_the_clock_offset_only_with_timing() {
    let _bound = bounded();
    let skew_us: i64 = 3_000_000;
    let answer = |ping: &Value| {
        let recv = ping["t0_us"].as_i64().unwrap() + skew_us;
        json!({"type": "pong", "id": ping["id"], "t0_us": ping["t0_us"], "recv_us": recv, "send_us": recv, "slot": 1}).to_string()
    };

    let fs = FakeServer::new("untimed");
    let (s, mut c) = dial_test(&fs).await;
    c.answer_heartbeats(false);
    let ping = c.expect("ping").await;
    c.send(answer(&ping));
    c.barrier().await;
    assert!(s.clock_offset().is_none(), "an offset without timing");
    c.expect("ping").await;
    assert_eq!(fs.attempts(), 1);

    let fs = FakeServer::new("timed");
    let (s, mut c) = dial_welcomed(
        &fs,
        welcome_with("c1", |w| w["timing"] = json!(true)),
        Options::default().timing(true),
    )
    .await;
    c.answer_heartbeats(false);
    for _ in 0..4 {
        let burst = c.expect("ping").await;
        assert!(
            burst["id"].as_str().is_some_and(|id| id.starts_with('p')),
            "{burst}"
        );
        let wrong = burst["t0_us"].as_i64().unwrap() - 1;
        c.send(json!({"type": "pong", "id": burst["id"], "t0_us": wrong, "recv_us": 1, "send_us": 1, "slot": 1}).to_string());
    }
    c.barrier().await;
    assert!(
        s.clock_offset().is_none(),
        "the burst's pongs with a wrong t0 gave an offset"
    );
    let ping = c.expect("ping").await;
    assert!(
        ping["id"].as_str().is_some_and(|id| id.starts_with('h')),
        "{ping}"
    );
    c.send(answer(&ping));
    c.barrier().await;
    let off = s
        .clock_offset()
        .expect("the heartbeat's pong gave an offset");
    assert!(
        (off.offset_us - skew_us).unsigned_abs() <= off.uncertainty.as_micros() as u64 + 1000,
        "{off:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn rooms_keep_their_join_order_across_join_refusal_leave_and_rejoin() {
    let _bound = bounded();
    let fs = FakeServer::new("order");
    let (s, mut c) = dial_test(&fs).await;
    join_all(&s, &mut c, &["a", "b", "c"]).await;
    assert_eq!(names(&s), ["a", "b", "c"]);

    let replying = async {
        let m = c.expect("join").await;
        assert_eq!(
            m["rooms"],
            json!(["d", "b", "e"]),
            "a room named twice is sent once, where first named"
        );
        c.send(joined_reply(
            m["id"].as_str().unwrap(),
            &["d", "b"],
            &[("e", "ROOM_LIMIT")],
        ));
    };
    let (joined, ()) = within("the join", async {
        tokio::join!(s.join(["d", "b", "d", "e"]), replying)
    })
    .await;
    joined.unwrap();
    assert_eq!(
        names(&s),
        ["a", "b", "c", "d"],
        "a re-joined room keeps its place, a refused one is not held"
    );

    let answering = async {
        let m = c.expect("leave").await;
        c.send(json!({"type": "left", "id": m["id"], "rooms": ["b"]}).to_string());
    };
    let (left, ()) = within("the leave", async {
        tokio::join!(s.leave(["b"]), answering)
    })
    .await;
    left.unwrap();
    assert_eq!(names(&s), ["a", "c", "d"]);
    join_all(&s, &mut c, &["b"]).await;
    assert_eq!(
        names(&s),
        ["a", "c", "d", "b"],
        "a room joined again after its leave comes last"
    );

    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(welcome("c2"));
    let m = c2.expect("join").await;
    assert_eq!(
        m["rooms"],
        json!(["a", "c", "d", "b"]),
        "the rejoin follows the join order"
    );
    c2.send(joined_reply(
        m["id"].as_str().unwrap(),
        &["a", "d", "b"],
        &[("c", "ROOM_LIMIT")],
    ));
    let r = reconnected(&s).await;
    let outcome: Vec<(&str, bool)> = r
        .rooms
        .iter()
        .map(|room| (room.room.as_str(), room.joined()))
        .collect();
    assert_eq!(
        outcome,
        [("a", true), ("c", false), ("d", true), ("b", true)]
    );
    assert_eq!(names(&s), ["a", "d", "b"]);
}

#[test]
fn the_held_rooms_keep_their_order_through_a_compaction() {
    let _bound = bounded();
    let room = |name: &str, class: Class| super::super::Room {
        name: name.to_string(),
        class,
        kind: None,
    };
    let mut held = Held::default();
    for i in 0..100 {
        held.keep(room(&format!("r{i}"), Class::Bulk));
    }
    for i in (0..100).filter(|i| i % 5 != 0) {
        held.release(&format!("r{i}"));
    }
    held.keep(room("r1", Class::Bulk));
    held.keep(room("r50", Class::Conflated));
    held.release("r0");
    let mut want: Vec<String> = (5..100).step_by(5).map(|i| format!("r{i}")).collect();
    want.push("r1".to_string());
    let got: Vec<String> = held.rooms().map(|r| r.name.clone()).collect();
    assert_eq!(got, want);
    let r50 = held.rooms().find(|r| r.name == "r50").expect("r50 is held");
    assert_eq!(
        r50.class,
        Class::Conflated,
        "a room kept again is updated in its place"
    );
    held.release("r1");
    held.release("r95");
    assert_eq!(held.rooms().count(), 18);
}

#[test]
fn rooms_left_leave_no_slots_behind() {
    let _bound = bounded();
    let mut held = Held::default();
    held.keep(super::super::Room {
        name: "kept".to_string(),
        class: Class::Bulk,
        kind: None,
    });
    for i in 0..1000 {
        let name = format!("r{i}");
        held.keep(super::super::Room {
            name: name.clone(),
            class: Class::Bulk,
            kind: None,
        });
        held.release(&name);
    }
    assert!(held.slots() < 100, "{} slots hold one room", held.slots());
    let names: Vec<&str> = held.rooms().map(|r| r.name.as_str()).collect();
    assert_eq!(names, ["kept"]);
}

#[tokio::test(start_paused = true)]
async fn rooms_past_several_messages_are_each_named_once_in_order_by_the_join_the_rejoin_and_the_leave(
) {
    let _bound = bounded();
    let fs = FakeServer::new("many");
    let seven = |id: &str| welcome_with(id, |w| w["limits"]["max_rooms_per_message"] = json!(7));
    let (s, mut c) = dial_welcomed(&fs, seven("c1"), Options::default()).await;
    let rooms: Vec<String> = (0..250).map(|i| format!("trades.mint.m{i:03}")).collect();

    let replying = async {
        let mut named: Vec<String> = Vec::new();
        while named.len() < rooms.len() {
            let m = c.expect("join").await;
            let chunk: Vec<String> = serde_json::from_value(m["rooms"].clone()).unwrap();
            assert!(chunk.len() <= 7, "{} rooms in one message", chunk.len());
            let names: Vec<&str> = chunk.iter().map(String::as_str).collect();
            c.send(joined_reply(m["id"].as_str().unwrap(), &names, &[]));
            named.extend(chunk);
        }
        named
    };
    let (joined, named) = within("the join", async {
        tokio::join!(s.join(rooms.clone()), replying)
    })
    .await;
    assert_eq!(named, rooms, "the join's messages");
    let joined: Vec<String> = joined.unwrap().into_iter().map(|r| r.room).collect();
    assert_eq!(joined, rooms, "the join's outcomes");

    c.close_as_golden("close.restarting");
    let mut c2 = fs.accept().await;
    c2.send(seven("c2"));
    let mut rejoined: Vec<String> = Vec::new();
    while rejoined.len() < rooms.len() {
        let m = c2.expect("join").await;
        let chunk: Vec<String> = serde_json::from_value(m["rooms"].clone()).unwrap();
        let names: Vec<&str> = chunk.iter().map(String::as_str).collect();
        c2.send(joined_reply(m["id"].as_str().unwrap(), &names, &[]));
        rejoined.extend(chunk);
    }
    assert_eq!(rejoined, rooms, "the rejoin's messages");
    let r = reconnected(&s).await;
    assert!(r.rooms.iter().all(|room| room.joined()));
    assert_eq!(r.rooms.len(), rooms.len());

    let answering = async {
        let mut named: Vec<String> = Vec::new();
        while named.len() < rooms.len() {
            let m = c2.expect("leave").await;
            c2.send(json!({"type": "left", "id": m["id"], "rooms": m["rooms"]}).to_string());
            named.extend(serde_json::from_value::<Vec<String>>(m["rooms"].clone()).unwrap());
        }
        named
    };
    let (left, named) = within("the leave", async {
        tokio::join!(s.leave(rooms.clone()), answering)
    })
    .await;
    left.unwrap();
    assert_eq!(named, rooms, "the leave's messages");
    assert!(s.rooms().is_empty());
}
