use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use super::error::{CloseError, Code, DecodeError};
use super::payloads::{nullable, present, Kind, Payload, Position, Timing};

macro_rules! open_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident = $wire:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $(
                #[doc = concat!("`", $wire, "`.")]
                $variant,
            )+
            /// A value the SDK does not know.
            Unknown(String),
        }

        impl $name {
            /// The value's name on the wire.
            pub fn as_str(&self) -> &str {
                match self {
                    $($name::$variant => $wire,)+
                    $name::Unknown(other) => other,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.serialize_str(self.as_str())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let wire = String::deserialize(d)?;
                Ok(match wire.as_str() {
                    $($wire => $name::$variant,)+
                    _ => $name::Unknown(wire),
                })
            }
        }
    };
}

open_enum! {
    /// A room's class, which weighs its metering.
    Class { Bulk = "bulk", Conflated = "conflated", Discovery = "discovery" }
}

open_enum! {
    /// How a stream is metered.
    MeteringMode { Off = "off", Shadow = "shadow", Enforce = "enforce" }
}

/// A message the stream delivers.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Message {
    /// A data message: one payload delivered for one room.
    Event(Event),
    /// Events of a source lost upstream.
    Gap(Gap),
    /// The stream's metering for one period.
    Usage(Usage),
    /// A room the server stopped serving.
    RoomDropped(RoomDropped),
    /// A dropped connection, reported as soon as the stream sees it.
    Disconnected(Disconnected),
    /// The end of an outage: a new connection opened and the stream rejoined its rooms.
    Reconnected(Reconnected),
    /// A server message of a type the SDK does not know.
    Unknown(Unknown),
}

/// A data message: one payload delivered for one room. An event matching several rooms of the
/// stream arrives once per room.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Event {
    /// The room the event was delivered for.
    pub room: String,
    /// The payload's shape.
    pub kind: Kind,
    /// The payload decoded by `kind`, `None` when the SDK does not know the kind or the payload
    /// did not decode (`decode_error` then says why).
    pub data: Option<Payload>,
    /// The data object exactly as the server sent it, fields the SDK does not know included.
    pub raw: String,
    /// The event's `t` object on a stream opened with timing, `None` otherwise.
    pub timing: Option<Timing>,
    /// Why `data` is `None` for a kind the SDK knows.
    pub decode_error: Option<DecodeError>,
}

#[derive(Serialize)]
struct Tagged<'a, T> {
    #[serde(rename = "type")]
    message_type: &'static str,
    #[serde(flatten)]
    body: &'a T,
}

fn tagged<S: Serializer, T: Serialize>(
    s: S,
    message_type: &'static str,
    body: &T,
) -> Result<S::Ok, S::Error> {
    Tagged { message_type, body }.serialize(s)
}

impl Serialize for Event {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Frame<'a> {
            #[serde(rename = "type")]
            message_type: &'static str,
            room: &'a str,
            kind: &'a Kind,
            data: Data<'a>,
            #[serde(rename = "t", skip_serializing_if = "Option::is_none")]
            timing: &'a Option<Timing>,
        }

        enum Data<'a> {
            Decoded(&'a Payload),
            Raw(&'a str),
        }

        impl Serialize for Data<'_> {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                match self {
                    Data::Decoded(payload) => payload.serialize(s),
                    Data::Raw(raw) => RawValue::from_string(raw.to_string())
                        .map_err(serde::ser::Error::custom)?
                        .serialize(s),
                }
            }
        }

        let data = match &self.data {
            Some(payload) => Data::Decoded(payload),
            None => Data::Raw(&self.raw),
        };
        Frame {
            message_type: "event",
            room: &self.room,
            kind: &self.kind,
            data,
            timing: &self.timing,
        }
        .serialize(s)
    }
}

/// Events of a source lost upstream between two positions. The server never replays them and the
/// SDK never fills them: backfill the rooms from their REST reads.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Gap {
    /// The source.
    pub source: String,
    /// The stream's rooms fed by the source.
    pub rooms: Vec<String>,
    /// The last position of the source delivered before the loss.
    pub last: Position,
    /// The first position of the source after the loss.
    pub next: Position,
}

impl Serialize for Gap {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            source: &'a str,
            rooms: &'a [String],
            last: &'a Position,
            next: &'a Position,
        }
        tagged(
            s,
            "gap",
            &Body {
                source: &self.source,
                rooms: &self.rooms,
                last: &self.last,
                next: &self.next,
            },
        )
    }
}

/// Event bytes by room class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ClassBytes {
    /// Bulk rooms' bytes.
    pub bulk: i64,
    /// Conflated rooms' bytes.
    pub conflated: i64,
    /// Discovery rooms' bytes.
    pub discovery: i64,
}

/// The stream's metering for one period, about once a minute.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub struct Usage {
    /// The metering mode.
    pub mode: MeteringMode,
    /// The period's start, in milliseconds since the Unix epoch.
    pub from_ms: i64,
    /// The period's end, in milliseconds since the Unix epoch.
    pub to_ms: i64,
    /// This stream's uncompressed event bytes over the period, before multipliers.
    pub bytes: ClassBytes,
    /// This stream's credits for the period.
    pub credits: i64,
    /// The account's api credit pool after the period's debit, `None` when it could not be read.
    #[serde(default)]
    pub credits_remaining: Option<i64>,
    /// The account's event bytes this UTC month on a plan with a monthly cap, `None` otherwise.
    #[serde(default)]
    pub month_bytes: Option<i64>,
}

impl Serialize for Usage {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            mode: &'a MeteringMode,
            from_ms: i64,
            to_ms: i64,
            bytes: &'a ClassBytes,
            credits: i64,
            credits_remaining: Option<i64>,
            month_bytes: Option<i64>,
        }
        tagged(
            s,
            "usage",
            &Body {
                mode: &self.mode,
                from_ms: self.from_ms,
                to_ms: self.to_ms,
                bytes: &self.bytes,
                credits: self.credits,
                credits_remaining: self.credits_remaining,
                month_bytes: self.month_bytes,
            },
        )
    }
}

/// A room the server stopped serving (`ROOM_UNAVAILABLE` or `CAPACITY`). The room is no longer
/// held; join it again to resume.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RoomDropped {
    /// The room.
    pub room: String,
    /// Why the server dropped it.
    pub code: Code,
    /// The server's text.
    pub message: String,
}

/// A dropped connection, reported as soon as the stream sees it while the stream reconnects. It
/// follows every message the dropped connection delivered, and what follows it is the
/// [`Reconnected`] that ends the outage, however many attempts that takes, or the error that ends
/// the stream. Nothing flows in between, so whatever the caller derived from its rooms is stale
/// until then. A close that ends the stream is reported by its error alone.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Disconnected {
    /// Why the connection dropped; the [`Reconnected`] that follows carries the same one.
    pub cause: CloseError,
}

/// The end of the outage the [`Disconnected`] before it began: a new connection opened and the
/// stream rejoined its rooms. Continuity is not guaranteed across it: events between the two
/// connections are lost, so a client that needs them compares each room's `from` with the last
/// position it received and backfills the room from its REST read between the two.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Reconnected {
    /// Why the previous connection ended.
    pub cause: CloseError,
    /// How many connections the reconnect opened, the successful one included.
    pub attempts: u32,
    /// The new connection's welcome.
    pub welcome: Welcome,
    /// Every room held when the connection dropped: rejoined, or refused and no longer held.
    pub rooms: Vec<RoomResult>,
}

/// A server message of a type the SDK does not know, delivered as received.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Unknown {
    /// The message's `type`, empty when it has none.
    pub message_type: String,
    /// The message exactly as the server sent it.
    pub raw: String,
}

impl Serialize for Unknown {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        RawValue::from_string(self.raw.clone())
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}

/// The limits in force for a connection.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Limits {
    /// Rooms the stream may hold.
    pub max_rooms: i64,
    /// Rooms a join or leave may name.
    pub max_rooms_per_message: i64,
    /// Messages the server queues for the stream before it closes it as a slow consumer.
    pub queue_messages: i64,
    /// Bytes of messages the server queues for the stream before it closes it as a slow consumer.
    pub queue_bytes: i64,
    /// The largest message the client may send.
    pub max_client_message_bytes: i64,
    /// Messages the client may send per second.
    pub client_messages_per_second: i64,
    /// The interval a conflated room sends at most one message per key in.
    pub conflation_ms: i64,
    /// The server's WebSocket ping interval.
    pub ping_interval_ms: i64,
    /// Whether the stream's plan may join the firehose rooms.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub firehose: Option<bool>,
}

/// Each room class's weight.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Multipliers {
    /// Bulk rooms' weight.
    pub bulk: f64,
    /// Conflated rooms' weight.
    pub conflated: f64,
    /// Discovery rooms' weight.
    pub discovery: f64,
}

/// The metering in force for a connection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Metering {
    /// The metering mode.
    pub mode: MeteringMode,
    /// The plan's credits per megabyte.
    pub credits_per_mb: i64,
    /// Each room class's weight.
    pub multipliers: Multipliers,
    /// The plan's monthly data cap in megabytes, `None` without one.
    #[serde(default)]
    pub monthly_mb_cap: Option<i64>,
}

impl Default for Metering {
    fn default() -> Metering {
        Metering {
            mode: MeteringMode::Off,
            credits_per_mb: 0,
            multipliers: Multipliers::default(),
            monthly_mb_cap: None,
        }
    }
}

/// The server's first message on a connection.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct Welcome {
    /// Identifies the connection; quote it when reporting a problem. The stream names it in
    /// `replaces` when it reconnects.
    pub connection_id: String,
    /// The limits in force.
    pub limits: Limits,
    /// The metering in force.
    pub metering: Metering,
    /// `permessage-deflate` or `none`; this SDK offers no compression, so `none`.
    pub compression: String,
    /// Whether events carry their [`Timing`].
    pub timing: bool,
    /// The server's clock when it sent the welcome, in milliseconds since the Unix epoch.
    pub server_time_ms: i64,
}

impl Serialize for Welcome {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Body<'a> {
            connection_id: &'a str,
            limits: &'a Limits,
            metering: &'a Metering,
            compression: &'a str,
            timing: bool,
            server_time_ms: i64,
        }
        tagged(
            s,
            "welcome",
            &Body {
                connection_id: &self.connection_id,
                limits: &self.limits,
                metering: &self.metering,
                compression: &self.compression,
                timing: self.timing,
                server_time_ms: self.server_time_ms,
            },
        )
    }
}

/// A room the stream holds.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Room {
    /// The room's name.
    pub name: String,
    /// The room's class.
    pub class: Class,
    /// The kind of the room's events, `None` when the server did not name it.
    pub kind: Option<Kind>,
}

/// The server's reason for refusing a room.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Refusal {
    /// The refusal's code.
    pub code: Code,
    /// The server's text.
    pub message: String,
}

/// One room's outcome of a join, or of the rejoin after a reconnect.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RoomResult {
    /// The room.
    pub room: String,
    /// A joined room's class.
    pub class: Option<Class>,
    /// A joined room's kind, `None` when the server did not name it.
    pub kind: Option<Kind>,
    /// The position of the last event of the room's source the server had handled before the room
    /// went live, `None` when unknown.
    pub from: Option<Position>,
    /// Why the room was refused, `None` when it was joined.
    pub refusal: Option<Refusal>,
}

impl RoomResult {
    /// Whether the room was joined.
    pub fn joined(&self) -> bool {
        self.refusal.is_none()
    }

    pub(crate) fn of_joined(r: &JoinedRoom) -> RoomResult {
        RoomResult {
            room: r.room.clone(),
            class: Some(r.class.clone()),
            kind: r.kind.clone(),
            from: r.from,
            refusal: None,
        }
    }

    pub(crate) fn refused(room: String, code: Code, message: String) -> RoomResult {
        RoomResult {
            room,
            class: None,
            kind: None,
            from: None,
            refusal: Some(Refusal { code, message }),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct JoinedRoom {
    pub(crate) room: String,
    pub(crate) class: Class,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) kind: Option<Kind>,
    #[serde(default)]
    pub(crate) from: Option<Position>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RefusalFrame {
    pub(crate) room: String,
    pub(crate) code: Code,
    pub(crate) message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct JoinedFrame {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) id: Option<String>,
    pub(crate) rooms: Vec<JoinedRoom>,
    pub(crate) refused: Vec<RefusalFrame>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct LeftFrame {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) id: Option<String>,
    pub(crate) rooms: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PongFrame {
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) id: Option<String>,
    #[serde(deserialize_with = "nullable")]
    pub(crate) t0_us: Option<i64>,
    pub(crate) recv_us: i64,
    pub(crate) send_us: i64,
    pub(crate) slot: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ErrorFrame {
    #[serde(default)]
    pub(crate) id: Option<String>,
    pub(crate) code: Code,
    pub(crate) message: String,
    #[serde(default)]
    pub(crate) room: Option<String>,
    pub(crate) fatal: bool,
}

#[derive(Debug)]
pub(crate) enum Frame {
    Welcome(Welcome),
    Event(Event),
    Gap(Gap),
    Usage(Usage),
    Joined(JoinedFrame),
    Left(LeftFrame),
    Pong(PongFrame),
    Error(ErrorFrame),
    Unknown(Unknown),
}

impl Serialize for Frame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Frame::Welcome(w) => w.serialize(s),
            Frame::Event(e) => e.serialize(s),
            Frame::Gap(g) => g.serialize(s),
            Frame::Usage(u) => u.serialize(s),
            Frame::Joined(j) => tagged(s, "joined", j),
            Frame::Left(l) => tagged(s, "left", l),
            Frame::Pong(p) => tagged(s, "pong", p),
            Frame::Error(e) => tagged(s, "error", e),
            Frame::Unknown(u) => u.serialize(s),
        }
    }
}

#[derive(Deserialize)]
struct Head {
    #[serde(rename = "type")]
    message_type: String,
}

#[derive(Deserialize)]
struct EventEnvelope<'a> {
    room: String,
    kind: String,
    #[serde(borrow)]
    data: &'a RawValue,
    #[serde(default, rename = "t", deserialize_with = "present")]
    timing: Option<Timing>,
}

fn unknown(message_type: &str, text: &str) -> Frame {
    Frame::Unknown(Unknown {
        message_type: message_type.to_string(),
        raw: text.to_string(),
    })
}

fn strict<'a, T: Deserialize<'a>>(
    message_type: &str,
    text: &'a str,
    wrap: fn(T) -> Frame,
) -> Frame {
    match serde_json::from_str::<T>(text) {
        Ok(frame) => wrap(frame),
        Err(_) => unknown(message_type, text),
    }
}

pub(crate) fn parse_frame(text: &str) -> Frame {
    let Ok(head) = serde_json::from_str::<Head>(text) else {
        return unknown("", text);
    };
    let message_type = head.message_type.as_str();
    match message_type {
        "event" => match serde_json::from_str::<EventEnvelope<'_>>(text) {
            Ok(envelope) => Frame::Event(event(envelope)),
            Err(_) => unknown(message_type, text),
        },
        "welcome" => strict(message_type, text, Frame::Welcome),
        "joined" => strict(message_type, text, Frame::Joined),
        "left" => strict(message_type, text, Frame::Left),
        "pong" => strict(message_type, text, Frame::Pong),
        "error" => strict(message_type, text, Frame::Error),
        "gap" => strict(message_type, text, Frame::Gap),
        "usage" => strict(message_type, text, Frame::Usage),
        _ => unknown(message_type, text),
    }
}

fn event(envelope: EventEnvelope<'_>) -> Event {
    let kind = Kind::from_name(&envelope.kind);
    let raw = envelope.data.get();
    let (data, decode_error) = match kind.decode(raw) {
        None => (None, None),
        Some(Ok(payload)) => (Some(payload), None),
        Some(Err(err)) => (None, Some(DecodeError::new(kind.as_str(), err))),
    };
    Event {
        room: envelope.room,
        kind,
        data,
        raw: raw.to_string(),
        timing: envelope.timing,
        decode_error,
    }
}
