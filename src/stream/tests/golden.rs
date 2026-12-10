use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::value::RawValue;
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;

use super::super::error::{reconnects_on, CloseError, Code, Error, HandshakeError};
use super::super::frames::{parse_frame, Frame};
use super::super::payloads::{CurveAmount, Kind, Payload};
use super::super::session::{of_close_frame, retryable};
use super::{golden, golden_closes, golden_named};

#[derive(Debug, PartialEq)]
enum Exact {
    Null,
    Bool(bool),
    Number(bool, String, i64),
    Text(String),
    List(Vec<Exact>),
    Object(BTreeMap<String, Exact>),
}

fn number(text: &str) -> Exact {
    let (negative, text) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(i) => (
            &text[..i],
            text[i + 1..].parse::<i64>().expect("a number's exponent"),
        ),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let mut exponent = exponent - fraction.len() as i64;
    let digits = digits.trim_start_matches('0');
    let trimmed = digits.trim_end_matches('0');
    exponent += (digits.len() - trimmed.len()) as i64;
    if trimmed.is_empty() {
        return Exact::Number(false, String::new(), 0);
    }
    Exact::Number(negative, trimmed.to_string(), exponent)
}

fn exact(text: &str) -> Exact {
    let raw: Box<RawValue> =
        serde_json::from_str(text).unwrap_or_else(|err| panic!("{err}: {text}"));
    let t = raw.get().trim();
    match t.as_bytes().first() {
        Some(b'{') => {
            let fields: BTreeMap<String, Box<RawValue>> =
                serde_json::from_str(t).expect("an object");
            Exact::Object(
                fields
                    .into_iter()
                    .map(|(k, v)| (k, exact(v.get())))
                    .collect(),
            )
        }
        Some(b'[') => {
            let items: Vec<Box<RawValue>> = serde_json::from_str(t).expect("a list");
            Exact::List(items.iter().map(|v| exact(v.get())).collect())
        }
        Some(b'"') => Exact::Text(serde_json::from_str(t).expect("a string")),
        Some(b't') => Exact::Bool(true),
        Some(b'f') => Exact::Bool(false),
        Some(b'n') => Exact::Null,
        _ => number(t),
    }
}

fn diff(want: &Exact, got: &Exact, path: &str) -> Option<String> {
    match (want, got) {
        (Exact::Object(w), Exact::Object(g)) => {
            let keys: BTreeSet<&String> = w.keys().chain(g.keys()).collect();
            keys.into_iter().find_map(|k| match (w.get(k), g.get(k)) {
                (Some(_), None) => Some(format!("{path}.{k} is missing")),
                (None, Some(_)) => Some(format!("{path}.{k} is extra")),
                (Some(wv), Some(gv)) => diff(wv, gv, &format!("{path}.{k}")),
                (None, None) => None,
            })
        }
        (Exact::List(w), Exact::List(g)) if w.len() == g.len() => w
            .iter()
            .zip(g)
            .enumerate()
            .find_map(|(i, (wv, gv))| diff(wv, gv, &format!("{path}[{i}]"))),
        _ if want == got => None,
        _ => Some(path.to_string()),
    }
}

#[test]
fn every_golden_frame_decodes_to_its_type_and_reencodes_to_the_same_json() {
    let _bound = super::bounded();
    for g in golden() {
        let Some(text) = &g.frame else {
            continue;
        };
        let frame = parse_frame(text);
        match &frame {
            Frame::Unknown(u) => panic!(
                "{}: decoded as an unknown {:?} message",
                g.name, u.message_type
            ),
            Frame::Event(e) => {
                assert!(e.decode_error.is_none(), "{}: {:?}", g.name, e.decode_error);
                let payload = e
                    .data
                    .as_ref()
                    .unwrap_or_else(|| panic!("{}: kind {} has no payload type", g.name, e.kind));
                assert_eq!(payload.kind(), e.kind, "{}: the payload's kind", g.name);
                assert!(
                    !matches!(e.kind, Kind::Unknown(_)),
                    "{}: an unknown kind",
                    g.name
                );
            }
            _ => {}
        }
        let again = serde_json::to_string(&frame).unwrap_or_else(|err| panic!("{}: {err}", g.name));
        if let Some(at) = diff(&exact(text), &exact(&again), "$") {
            panic!(
                "{}: the re-encoded frame differs at {at}\n got {again}\nwant {text}",
                g.name
            );
        }
    }
}

#[test]
fn the_golden_frames_hold_every_kind_message_and_code() {
    let _bound = super::bounded();
    let (mut kinds, mut types, mut codes) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for g in golden() {
        let Some(text) = &g.frame else {
            continue;
        };
        let v: Value = serde_json::from_str(text).expect("a golden frame parses");
        types.insert(v["type"].as_str().unwrap_or_default().to_string());
        kinds.insert(v["kind"].as_str().unwrap_or_default().to_string());
        codes.insert(v["code"].as_str().unwrap_or_default().to_string());
        for r in v["refused"].as_array().into_iter().flatten() {
            codes.insert(r["code"].as_str().unwrap_or_default().to_string());
        }
    }
    for kind in Kind::known() {
        assert!(
            kinds.contains(kind.as_str()),
            "no golden event of kind {kind}"
        );
    }
    for message_type in [
        "welcome", "joined", "left", "pong", "error", "event", "gap", "usage",
    ] {
        assert!(
            types.contains(message_type),
            "no golden {message_type} message"
        );
    }
    for code in Code::known() {
        assert!(
            codes.contains(code.as_str()),
            "no golden message carries {code}"
        );
    }
}

#[test]
fn every_golden_close_is_classified_by_the_reconnect_rule() {
    let _bound = super::bounded();
    let actions: HashMap<u16, &str> = golden_closes()
        .iter()
        .filter_map(|rule| rule.close.map(|close| (close, rule.action.as_str())))
        .collect();
    for g in golden() {
        let Some(close) = &g.close else {
            continue;
        };
        let fatal = g.frame.as_deref().map(|text| match parse_frame(text) {
            Frame::Error(f) if f.fatal => f,
            _ => panic!("{}: a close's frame is a fatal error, got {text}", g.name),
        });
        let frame = CloseFrame {
            code: CloseCode::from(close.code),
            reason: close.reason.clone().into(),
        };
        let cause = of_close_frame(Some(&frame), fatal.as_ref());
        assert_eq!(
            (cause.status, cause.reason.as_str()),
            (close.code, close.reason.as_str()),
            "{}",
            g.name
        );
        if let Some(f) = &fatal {
            assert_eq!(
                (cause.code.as_ref(), cause.message.as_deref()),
                (Some(&f.code), Some(f.message.as_str())),
                "{}",
                g.name
            );
        }
        let action = actions
            .get(&close.code)
            .unwrap_or_else(|| panic!("the close list has no {}", close.code));
        assert_eq!(
            reconnects_on(cause.status),
            *action != "final",
            "{}: reconnects on {}",
            g.name,
            close.code
        );
    }
}

fn verdict((retry, busy): (bool, bool)) -> &'static str {
    match (retry, busy) {
        (false, _) => "final",
        (true, true) => "wait",
        (true, false) => "reconnect",
    }
}

fn answer_class(status: u16) -> &'static str {
    match status {
        429 => "429",
        500.. => "5xx",
        _ => "other",
    }
}

#[test]
fn every_line_of_the_close_list_is_the_sdks_verdict() {
    let mut answers = HashMap::new();
    for rule in golden_closes() {
        let Some(status) = rule.close else {
            let class = rule
                .http
                .as_deref()
                .expect("a line names a close or an HTTP answer");
            answers.insert(class, rule.action.as_str());
            continue;
        };
        let err = Error::Close(CloseError::new(status, ""));
        assert_eq!(
            verdict(retryable(&err, false)),
            rule.action,
            "close {status}"
        );
        let held = rule
            .except
            .as_ref()
            .map_or(rule.action.as_str(), |except| except.action.as_str());
        assert_eq!(
            verdict(retryable(&err, true)),
            held,
            "close {status} while a dropped connection may hold the slot"
        );
    }
    for status in 100..600u16 {
        let want = answers
            .get(answer_class(status))
            .unwrap_or_else(|| panic!("the close list has no line for HTTP {status}"));
        let err = Error::Handshake(HandshakeError::new(status, b""));
        assert_eq!(verdict(retryable(&err, false)), *want, "HTTP {status}");
    }
}

#[test]
fn a_fatal_close_unwraps_to_the_rest_clients_typed_error() {
    let _bound = super::bounded();
    for (name, matches) in [
        (
            "error.fatal.MISSING_SCOPE",
            (|e: &crate::Error| matches!(e, crate::Error::MissingScope { message } if message.contains("stream:read")))
                as fn(&crate::Error) -> bool,
        ),
        (
            "error.fatal.CREDIT_EXHAUSTED",
            |e| matches!(e, crate::Error::CreditExhausted { pool } if pool == "api"),
        ),
        ("error.fatal.RATE_LIMITED", |e| {
            matches!(e, crate::Error::RateLimited { retry_after: None })
        }),
    ] {
        let Frame::Error(fatal) = parse_frame(&golden_named(name)) else {
            panic!("{name} is an error frame");
        };
        let status = fatal
            .code
            .close_status()
            .expect("a fatal code has a close status");
        let frame = CloseFrame {
            code: CloseCode::from(status),
            reason: fatal.code.as_str().to_string().into(),
        };
        let cause = of_close_frame(Some(&frame), Some(&fatal));
        let rest = cause
            .rest_error()
            .unwrap_or_else(|| panic!("{name}: no REST error"));
        assert!(matches(rest), "{name}: {rest:?}");
        let source =
            std::error::Error::source(&cause).and_then(|s| s.downcast_ref::<crate::Error>());
        assert!(
            source.is_some_and(matches),
            "{name}: the source is not the REST error"
        );
        let err = Error::Close(cause);
        assert!(
            err.rest_error().is_some_and(matches),
            "{name}: the stream's error does not carry the REST error"
        );
    }
}

fn payload_of(name: &str) -> Payload {
    match parse_frame(&golden_named(name)) {
        Frame::Event(e) => e.data.unwrap_or_else(|| panic!("{name} decodes")),
        _ => panic!("{name} is an event"),
    }
}

#[test]
fn the_awkward_golden_values_keep_their_meaning() {
    let _bound = super::bounded();
    let two_64 = 1u128 << 64;
    let Payload::Curve(complete) = payload_of("event.curve.complete") else {
        panic!("a curve")
    };
    assert_eq!(complete.done, Some(CurveAmount(23058430092136939520)));
    assert!(complete.done.unwrap().get() > two_64);
    assert_eq!(complete.target, Some(CurveAmount(two_64)));
    assert_eq!(complete.done.unwrap().to_string(), "23058430092136939520");

    let Payload::Curve(unmeasured) = payload_of("event.curve.unmeasured") else {
        panic!("a curve")
    };
    assert_eq!(
        (
            unmeasured.done,
            unmeasured.target,
            &unmeasured.quote_mint,
            unmeasured.target_value
        ),
        (None, None, &None, None)
    );

    let Payload::Leg(leg) = payload_of("event.leg") else {
        panic!("a leg")
    };
    let Payload::Leg(unpriced) = payload_of("event.leg.unpriced") else {
        panic!("a leg")
    };
    let one_null = |m: super::super::Money| m.sol.is_none() != m.usd.is_none();
    assert!(
        one_null(leg.value) || one_null(unpriced.value),
        "no leg value keeps one figure null"
    );

    let Payload::PoolCreated(created) = payload_of("event.pool_created") else {
        panic!("a pool creation")
    };
    assert_eq!(created.quote_mint_id, Some(14834973663119319336));

    let Payload::MintStats(stats) = payload_of("event.mint_stats") else {
        panic!("mint stats")
    };
    assert_eq!(
        (stats.lifetime.volume_sol, stats.lifetime.volume_usd),
        (Some(63333335333333333), Some(9500000400000001))
    );

    let Payload::Pnl(pnl) = payload_of("event.pnl") else {
        panic!("a pnl")
    };
    assert_eq!(pnl.version, 9007199254740993);
}

fn trade_with(edit: impl FnOnce(&mut Value)) -> String {
    let mut frame: Value =
        serde_json::from_str(&golden_named("event.trade")).expect("the golden trade parses");
    edit(&mut frame["data"]);
    frame.to_string()
}

fn trade_text_with(field: &str, literal: &str) -> String {
    let frame = trade_with(|data| data[field] = json!("@@"));
    frame.replace("\"@@\"", literal)
}

fn event_of(text: &str) -> super::super::Event {
    match parse_frame(text) {
        Frame::Event(e) => e,
        _ => panic!("an event: {text}"),
    }
}

#[test]
fn integers_of_any_width_arrive_whole() {
    let _bound = super::bounded();
    let past_u64 = "-340282366920938463463374607431768211";
    let e = event_of(&trade_text_with("qty", past_u64));
    let Some(Payload::Trade(trade)) = &e.data else {
        panic!("{:?}", e.decode_error)
    };
    assert_eq!(trade.qty, -340282366920938463463374607431768211_i128);
    assert!(trade.qty.unsigned_abs() > u128::from(u64::MAX));
    let again = serde_json::to_string(&e).expect("the event re-encodes");
    assert!(again.contains(&format!("\"qty\":{past_u64}")), "{again}");

    let mut curve: Value =
        serde_json::from_str(&golden_named("event.curve")).expect("the golden curve parses");
    curve["data"]["done"] = json!("340282366920938463463374607431768211455");
    let e = event_of(&curve.to_string());
    let Some(Payload::Curve(c)) = &e.data else {
        panic!("{:?}", e.decode_error)
    };
    assert_eq!(c.done, Some(CurveAmount(u128::MAX)));
    curve["data"]["done"] = json!("340282366920938463463374607431768211456");
    assert!(
        event_of(&curve.to_string()).decode_error.is_some(),
        "a curve amount past 2^128 decodes"
    );
}

#[test]
fn null_is_never_zero_and_a_missing_field_is_a_decode_error_with_the_raw_kept() {
    let _bound = super::bounded();
    let e = event_of(&trade_with(|data| {
        data["value"] = json!({"sol": null, "usd": 0})
    }));
    let Some(Payload::Trade(trade)) = &e.data else {
        panic!("{:?}", e.decode_error)
    };
    assert_eq!((trade.value.sol, trade.value.usd), (None, Some(0)));

    for (what, text) in [
        (
            "a missing required field",
            trade_with(|data| {
                data.as_object_mut().unwrap().remove("mint_id");
            }),
        ),
        (
            "a missing nullable field",
            trade_with(|data| {
                data.as_object_mut().unwrap().remove("counter_mint");
            }),
        ),
        (
            "a null required field",
            trade_with(|data| data["slot"] = Value::Null),
        ),
        (
            "a money figure without usd",
            trade_with(|data| data["value"] = json!({"sol": 1})),
        ),
    ] {
        let e = event_of(&text);
        assert!(e.data.is_none(), "{what} decoded");
        let err = e
            .decode_error
            .as_ref()
            .unwrap_or_else(|| panic!("{what}: no decode error"));
        assert!(
            err.to_string().starts_with("pulsight stream: trade data:"),
            "{what}: {err}"
        );
        let data: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&e.raw).unwrap(),
            data["data"],
            "{what}: the raw data"
        );
    }

    let mut launch: Value =
        serde_json::from_str(&golden_named("event.pool_created.launch")).unwrap();
    launch["data"]["launch"]["phases"][0]["swap_point"] = Value::Null;
    assert!(
        event_of(&launch.to_string()).decode_error.is_some(),
        "an absent-or-set field took null"
    );
}

#[test]
fn a_boolean_is_no_integer_and_a_number_past_a_double_is_a_decode_error() {
    let _bound = super::bounded();
    for (field, literal) in [
        ("slot", "true"),
        ("mint_id", "false"),
        ("qty", "true"),
        ("decimals", "300"),
        ("ts_ms", "1.5"),
    ] {
        let e = event_of(&trade_text_with(field, literal));
        assert!(
            e.data.is_none() && e.decode_error.is_some(),
            "{field}: {literal} decoded"
        );
    }
    for literal in ["1e400", "-1e400"] {
        let e = event_of(&trade_text_with("sol_usd", literal));
        assert!(e.data.is_none(), "sol_usd {literal} decoded");
    }
    let e = event_of(&trade_text_with("sol_usd", "1e308"));
    assert!(e.data.is_some(), "a double decodes: {:?}", e.decode_error);
}

#[test]
fn a_kind_a_field_or_an_envelope_the_sdk_does_not_know_arrives_raw() {
    let _bound = super::bounded();
    let e =
        event_of(r#"{"type":"event","room":"r","kind":"probe","data":{"n":18446744073709551616}}"#);
    assert_eq!(
        (e.kind.clone(), e.data.is_none(), e.decode_error.is_none()),
        (Kind::Unknown("probe".into()), true, true)
    );
    assert_eq!(e.raw, r#"{"n":18446744073709551616}"#);

    let e = event_of(&trade_with(|data| data["novel"] = json!({"deep": [1, 2]})));
    assert!(
        e.data.is_some() && e.raw.contains("novel"),
        "an unknown field"
    );

    for text in [
        r#"{"type":"event","kind":"trade","data":{}}"#,
        r#"{"type":"event","room":"r","kind":"trade","data":{},"t":{"fanout_us":"soon"}}"#,
        r#"{"type":"novel","x":1}"#,
        r#"["not","an","object"]"#,
    ] {
        match parse_frame(text) {
            Frame::Unknown(u) => assert_eq!(u.raw, text),
            other => panic!("{text} decoded as {other:?}"),
        }
    }
}
