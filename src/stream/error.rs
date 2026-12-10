use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::RoomResult;

macro_rules! codes {
    ($($variant:ident = $name:literal),+ $(,)?) => {
        /// A protocol error code, carried by refusals, room drops and closes.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum Code {
            $(
                #[doc = concat!("`", $name, "`.")]
                $variant,
            )+
            /// A code the SDK does not know.
            Unknown(String),
        }

        impl Code {
            /// The code's name on the wire.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Code::$variant => $name,)+
                    Code::Unknown(name) => name,
                }
            }

            pub(crate) fn from_name(name: &str) -> Code {
                match name {
                    $($name => Code::$variant,)+
                    other => Code::Unknown(other.to_string()),
                }
            }

            #[cfg(test)]
            pub(crate) fn known() -> Vec<Code> {
                vec![$(Code::$variant),+]
            }
        }
    };
}

codes! {
    AuthRequired = "AUTH_REQUIRED",
    Unauthenticated = "UNAUTHENTICATED",
    MissingScope = "MISSING_SCOPE",
    CredentialNotAllowed = "CREDENTIAL_NOT_ALLOWED",
    AccountInactive = "ACCOUNT_INACTIVE",
    StreamsNotInPlan = "STREAMS_NOT_IN_PLAN",
    StreamLimit = "STREAM_LIMIT",
    CreditExhausted = "CREDIT_EXHAUSTED",
    MonthlyCap = "MONTHLY_CAP",
    LimitsReduced = "LIMITS_REDUCED",
    SlowConsumer = "SLOW_CONSUMER",
    ProtocolError = "PROTOCOL_ERROR",
    RateLimited = "RATE_LIMITED",
    PingTimeout = "PING_TIMEOUT",
    EgressLimit = "EGRESS_LIMIT",
    Replaced = "REPLACED",
    BadRequest = "BAD_REQUEST",
    InvalidRoom = "INVALID_ROOM",
    RoomLimit = "ROOM_LIMIT",
    FirehoseNotInPlan = "FIREHOSE_NOT_IN_PLAN",
    FirehoseSeatsFull = "FIREHOSE_SEATS_FULL",
    Capacity = "CAPACITY",
    RoomUnavailable = "ROOM_UNAVAILABLE",
}

impl Code {
    pub(crate) fn close_status(&self) -> Option<u16> {
        Some(match self {
            Code::AuthRequired => 4001,
            Code::Unauthenticated => 4002,
            Code::MissingScope
            | Code::CredentialNotAllowed
            | Code::AccountInactive
            | Code::StreamsNotInPlan => 4003,
            Code::StreamLimit => STATUS_STREAM_LIMIT,
            Code::CreditExhausted => 4005,
            Code::MonthlyCap => 4006,
            Code::LimitsReduced => 4007,
            Code::SlowConsumer => STATUS_SLOW_CONSUMER,
            Code::ProtocolError => 4009,
            Code::RateLimited => 4010,
            Code::PingTimeout => STATUS_PING_TIMEOUT,
            Code::EgressLimit => 4012,
            Code::Replaced => STATUS_REPLACED,
            _ => return None,
        })
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Code {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Code {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d).map(|name| Code::from_name(&name))
    }
}

pub(crate) const STATUS_NORMAL: u16 = 1000;
pub(crate) const STATUS_GOING_AWAY: u16 = 1001;
pub(crate) const STATUS_PROTOCOL_ERROR: u16 = 1002;
pub(crate) const STATUS_NO_STATUS: u16 = 1005;
pub(crate) const STATUS_ABNORMAL: u16 = 1006;
pub(crate) const STATUS_MESSAGE_TOO_BIG: u16 = 1009;
pub(crate) const STATUS_INTERNAL: u16 = 1011;
pub(crate) const STATUS_SERVICE_RESTART: u16 = 1012;
pub(crate) const STATUS_TRY_AGAIN: u16 = 1013;
pub(crate) const STATUS_BAD_GATEWAY: u16 = 1014;
pub(crate) const STATUS_STREAM_LIMIT: u16 = 4004;
pub(crate) const STATUS_SLOW_CONSUMER: u16 = 4008;
pub(crate) const STATUS_PING_TIMEOUT: u16 = 4011;
pub(crate) const STATUS_REPLACED: u16 = 4013;

pub(crate) fn reconnects_on(status: u16) -> bool {
    matches!(
        status,
        STATUS_GOING_AWAY
            | STATUS_NO_STATUS
            | STATUS_ABNORMAL
            | STATUS_INTERNAL
            | STATUS_SERVICE_RESTART
            | STATUS_TRY_AGAIN
            | STATUS_BAD_GATEWAY
            | STATUS_SLOW_CONSUMER
            | STATUS_PING_TIMEOUT
    )
}

pub(crate) fn waits_longer(status: u16) -> bool {
    matches!(
        status,
        STATUS_SERVICE_RESTART | STATUS_TRY_AGAIN | STATUS_BAD_GATEWAY
    )
}

pub(crate) fn transient_status(status: u16) -> bool {
    status == 429 || status >= 500
}

type Cause = Arc<dyn std::error::Error + Send + Sync>;

pub(crate) const SUBSTITUTED_REASON: &str = "Protocol violation";

/// How a connection ended. It is the stream's terminal error when the SDK does not reconnect,
/// and the cause a [`Disconnected`](super::Disconnected) and a
/// [`Reconnected`](super::Reconnected) report when it does.
#[derive(Clone, Debug)]
pub struct CloseError {
    /// The close frame's status: 1006 when the connection ended without one, and 1009 when the
    /// SDK closed it over a message past its 16 MiB read bound.
    pub status: u16,
    /// The close frame's reason; for the SDK's own 1009, the message's size and the read bound.
    pub reason: String,
    /// The code of the error message the server sent before closing, `None` when it sent none.
    pub code: Option<Code>,
    /// That error message's text, `None` when the server sent none.
    pub message: Option<String>,
    transport: Option<Cause>,
    rest: Option<Arc<crate::Error>>,
    unrecognised: bool,
}

impl CloseError {
    pub(crate) fn new(status: u16, reason: impl Into<String>) -> CloseError {
        CloseError {
            status,
            reason: reason.into(),
            code: None,
            message: None,
            transport: None,
            rest: None,
            unrecognised: false,
        }
    }

    pub(crate) fn of_frame(status: u16, reason: &str) -> CloseError {
        let mut cause = CloseError::new(status, reason);
        cause.unrecognised = status == STATUS_PROTOCOL_ERROR && reason == SUBSTITUTED_REASON;
        cause
    }

    pub(crate) fn reconnects(&self) -> bool {
        reconnects_on(self.status) || self.unrecognised
    }

    pub(crate) fn waits_longer(&self) -> bool {
        waits_longer(self.status) || self.unrecognised
    }

    pub(crate) fn lost(cause: impl std::error::Error + Send + Sync + 'static) -> CloseError {
        CloseError {
            transport: Some(Arc::new(cause)),
            ..CloseError::new(STATUS_ABNORMAL, "")
        }
    }

    pub(crate) fn with_fatal(mut self, code: Code, message: String) -> CloseError {
        self.rest = match code {
            Code::MissingScope => Some(Arc::new(crate::Error::MissingScope {
                message: message.clone(),
            })),
            Code::CreditExhausted => Some(Arc::new(crate::Error::CreditExhausted {
                pool: "api".to_string(),
            })),
            Code::RateLimited => Some(Arc::new(crate::Error::RateLimited { retry_after: None })),
            _ => None,
        };
        self.code = Some(code);
        self.message = Some(message);
        self
    }

    /// The REST client's error for the codes the two share: `MISSING_SCOPE`, `CREDIT_EXHAUSTED`
    /// and `RATE_LIMITED`.
    pub fn rest_error(&self) -> Option<&crate::Error> {
        self.rest.as_deref()
    }
}

impl fmt::Display for CloseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(code) = &self.code {
            let message = self.message.as_deref().unwrap_or("");
            return write!(
                f,
                "pulsight stream: closed with {} {code}: {message}",
                self.status
            );
        }
        if let Some(cause) = &self.transport {
            return write!(f, "pulsight stream: connection lost: {cause}");
        }
        if self.unrecognised {
            return write!(
                f,
                "pulsight stream: closed with a code the transport does not recognise, which it replaced with {}: {}",
                self.status, self.reason
            );
        }
        if !self.reason.is_empty() {
            return write!(
                f,
                "pulsight stream: closed with {}: {}",
                self.status, self.reason
            );
        }
        write!(f, "pulsight stream: closed with {}", self.status)
    }
}

impl std::error::Error for CloseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Some(rest) = &self.rest {
            return Some(rest.as_ref());
        }
        self.transport
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

/// An upgrade the server answered with an HTTP status instead of a connection.
#[derive(Clone, Debug)]
pub struct HandshakeError {
    /// The HTTP status.
    pub status: u16,
    message: Option<String>,
    rest: Option<Arc<crate::Error>>,
}

impl HandshakeError {
    pub(crate) fn new(status: u16, body: &[u8]) -> HandshakeError {
        let mut he = HandshakeError {
            status,
            message: None,
            rest: None,
        };
        if status != 401 && status != 403 {
            return he;
        }
        let Some(message) = crate::errors::api_error_text(body) else {
            return he;
        };
        he.rest = Some(Arc::new(crate::errors::error_for_status(status, body)));
        he.message = Some(message);
        he
    }

    /// The REST client's error for a 401 or 403 whose body is the API's error:
    /// [`crate::Error::MissingScope`] for a 403, [`crate::Error::Api`] for a 401.
    pub fn rest_error(&self) -> Option<&crate::Error> {
        self.rest.as_deref()
    }
}

impl fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.message {
            Some(message) => write!(
                f,
                "pulsight stream: the upgrade was answered with HTTP {}: {message}",
                self.status
            ),
            None => write!(
                f,
                "pulsight stream: the upgrade was answered with HTTP {}",
                self.status
            ),
        }
    }
}

impl std::error::Error for HandshakeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.rest
            .as_deref()
            .map(|rest| rest as &(dyn std::error::Error + 'static))
    }
}

/// Why a payload did not decode into its kind's type.
#[derive(Clone, Debug)]
pub struct DecodeError {
    kind: String,
    cause: Arc<serde_json::Error>,
}

impl DecodeError {
    pub(crate) fn new(kind: &str, cause: serde_json::Error) -> DecodeError {
        DecodeError {
            kind: kind.to_string(),
            cause: Arc::new(cause),
        }
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pulsight stream: {} data: {}", self.kind, self.cause)
    }
}

impl std::error::Error for DecodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

/// The stream's errors.
#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The connection closed and the stream does not reconnect: a fatal code, a close status the
    /// SDK does not retry, or a message past the read bound.
    #[error(transparent)]
    Close(CloseError),
    /// The server answered the upgrade with an HTTP status.
    #[error(transparent)]
    Handshake(HandshakeError),
    /// The caller fell `capacity` messages behind; the stream ended once the buffered messages
    /// were read.
    #[error("pulsight stream: the caller fell {capacity} messages behind, the inbound buffer's capacity")]
    BufferOverflow {
        /// The inbound buffer's capacity.
        capacity: usize,
    },
    /// The server refused a whole join or leave.
    #[error("pulsight stream: {code}: {message}")]
    Request {
        /// The refusal's code.
        code: Code,
        /// The refusal's text.
        message: String,
    },
    /// The connection dropped before the server answered a join: `rooms` holds the outcomes
    /// answered before the drop, and the rooms it did not answer are not held.
    #[error("pulsight stream: the connection dropped before the server answered")]
    Disconnected {
        /// The outcomes answered before the drop.
        rooms: Vec<RoomResult>,
    },
    /// The connection could not be opened, or the upgrade and welcome took longer than 30 s.
    #[error("pulsight stream: {0}")]
    Transport(Cause),
    /// The URL does not parse or does not name a WebSocket endpoint.
    #[error("pulsight stream: {0}")]
    Url(String),
    /// The stream was closed.
    #[error("pulsight stream: closed")]
    Closed,
}

impl Error {
    pub(crate) fn transport(cause: impl std::error::Error + Send + Sync + 'static) -> Error {
        Error::Transport(Arc::new(cause))
    }

    /// The REST client's error for the codes the stream shares with it: a close with
    /// `MISSING_SCOPE`, `CREDIT_EXHAUSTED` or `RATE_LIMITED`, and a 401 or 403 upgrade answered
    /// with the API's error.
    pub fn rest_error(&self) -> Option<&crate::Error> {
        match self {
            Error::Close(e) => e.rest_error(),
            Error::Handshake(e) => e.rest_error(),
            _ => None,
        }
    }
}

impl From<CloseError> for Error {
    fn from(e: CloseError) -> Error {
        Error::Close(e)
    }
}

impl From<HandshakeError> for Error {
    fn from(e: HandshakeError) -> Error {
        Error::Handshake(e)
    }
}
