use std::process::ExitCode;
use std::sync::Arc;

use pulsight::stream::{dial, Error, Message, Options, RoomResult, Stream};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

type Out = Arc<Mutex<tokio::io::Stdout>>;

async fn report(out: &Out, line: Value) {
    let mut out = out.lock().await;
    let _ = out.write_all(format!("{line}\n").as_bytes()).await;
    let _ = out.flush().await;
}

fn outcomes(rooms: &[RoomResult]) -> Value {
    Value::Array(
        rooms
            .iter()
            .map(|r| {
                json!({
                    "room": r.room,
                    "joined": r.joined(),
                    "class": r.class.as_ref().map(|c| c.as_str().to_string()),
                    "kind": r.kind.as_ref().map(|k| k.as_str().to_string()),
                    "code": r.refusal.as_ref().map(|f| f.code.as_str().to_string()),
                })
            })
            .collect(),
    )
}

fn described(m: &Message) -> Value {
    match m {
        Message::Event(e) => {
            let data = e
                .data
                .as_ref()
                .and_then(|p| serde_json::to_value(p).ok())
                .unwrap_or(Value::Null);
            json!({
                "type": "event",
                "room": e.room,
                "kind": e.kind.as_str(),
                "decoded": e.data.is_some(),
                "timed": e.timing.is_some(),
                "slot": data.get("slot").cloned().unwrap_or(Value::Null),
                "tx_index": data.get("tx_index").cloned().unwrap_or(Value::Null),
            })
        }
        Message::Gap(g) => json!({
            "type": "gap",
            "source": g.source,
            "last": {"slot": g.last.slot, "tx_index": g.last.tx_index},
            "next": {"slot": g.next.slot, "tx_index": g.next.tx_index},
        }),
        Message::Disconnected(d) => json!({
            "type": "disconnected",
            "status": d.cause.status,
            "code": d.cause.code.as_ref().map(|c| c.as_str().to_string()),
        }),
        Message::Reconnected(r) => json!({
            "type": "reconnected",
            "status": r.cause.status,
            "code": r.cause.code.as_ref().map(|c| c.as_str().to_string()),
            "attempts": r.attempts,
            "connection_id": r.welcome.connection_id,
            "rooms": outcomes(&r.rooms),
        }),
        Message::RoomDropped(d) => {
            json!({"type": "room_dropped", "room": d.room, "code": d.code.as_str()})
        }
        Message::Usage(_) => json!({"type": "usage"}),
        Message::Unknown(u) => json!({"type": "unknown", "kind": u.message_type}),
        _ => json!({"type": "other"}),
    }
}

fn failure(err: &Error) -> Value {
    match err {
        Error::Close(e) => json!({
            "status": e.status,
            "code": e.code.as_ref().map(|c| c.as_str().to_string()),
            "error": err.to_string(),
        }),
        _ => json!({"error": err.to_string()}),
    }
}

fn with_op(op: &str, mut body: Value) -> Value {
    if let Value::Object(map) = &mut body {
        map.insert("op".to_string(), Value::String(op.to_string()));
    }
    body
}

async fn pump(stream: Arc<Stream>, out: Out) {
    loop {
        match stream.next().await {
            Ok(m) => report(&out, with_op("message", described(&m))).await,
            Err(err) => {
                report(&out, with_op("ended", failure(&err))).await;
                return;
            }
        }
    }
}

fn rooms_of(cmd: &Value) -> Vec<String> {
    cmd.get("rooms")
        .and_then(Value::as_array)
        .map(|rooms| {
            rooms
                .iter()
                .filter_map(|r| r.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

async fn run(url: String, token: String) -> ExitCode {
    let out: Out = Arc::new(Mutex::new(tokio::io::stdout()));
    let stream = match dial(&token, Options::default().url(url).timing(true)).await {
        Ok(stream) => Arc::new(stream),
        Err(err) => {
            report(&out, with_op("ended", failure(&err))).await;
            return ExitCode::FAILURE;
        }
    };
    let w = stream.welcome();
    report(
        &out,
        json!({
            "op": "welcome",
            "connection_id": w.connection_id,
            "max_rooms": w.limits.max_rooms,
            "timing": w.timing,
            "compression": w.compression,
        }),
    )
    .await;
    let reading = tokio::spawn(pump(stream.clone(), out.clone()));
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let cmd: Value = serde_json::from_str(&line).unwrap_or(Value::Null);
        match cmd.get("op").and_then(Value::as_str) {
            Some("join") => match stream.join(rooms_of(&cmd)).await {
                Ok(rooms) => report(&out, json!({"op": "joined", "rooms": outcomes(&rooms)})).await,
                Err(err) => report(&out, with_op("error", failure(&err))).await,
            },
            Some("leave") => match stream.leave(rooms_of(&cmd)).await {
                Ok(()) => report(&out, json!({"op": "left"})).await,
                Err(err) => report(&out, with_op("error", failure(&err))).await,
            },
            Some("clock") => {
                let off = stream.clock_offset();
                report(
                    &out,
                    json!({
                        "op": "clock",
                        "offset_ms": off.map(|o| o.offset_us as f64 / 1000.0),
                        "uncertainty_ms": off.map(|o| o.uncertainty.as_secs_f64() * 1000.0),
                    }),
                )
                .await;
            }
            Some("close") => {
                stream.close().await;
                let _ = reading.await;
                report(&out, json!({"op": "closed"})).await;
                return ExitCode::SUCCESS;
            }
            _ => {
                report(
                    &out,
                    json!({"op": "error", "error": format!("unknown command {cmd}")}),
                )
                .await
            }
        }
    }
    stream.close().await;
    let _ = reading.await;
    ExitCode::SUCCESS
}

#[tokio::main]
async fn main() -> ExitCode {
    let (Ok(url), Ok(token)) = (
        std::env::var("PULSIGHT_STREAM_URL"),
        std::env::var("PULSIGHT_API_TOKEN"),
    ) else {
        eprintln!("PULSIGHT_STREAM_URL and PULSIGHT_API_TOKEN must be set");
        return ExitCode::from(2);
    };
    run(url, token).await
}
