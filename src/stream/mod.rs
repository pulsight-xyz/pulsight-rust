//! A client for the Pulsight Datastream, the public WebSocket stream of the ledger's events.
//!
//! [`dial`] opens a stream with an api token carrying the `stream:read` scope; the token rides
//! the upgrade's `Authorization` header and never the URL. [`Stream::join`] and
//! [`Stream::leave`] change the rooms it holds, and [`Stream::next`] returns each message: an
//! [`Event`] with its payload decoded by kind, a [`Gap`], a [`Usage`], a [`RoomDropped`], a
//! [`Disconnected`], a [`Reconnected`] or an [`Unknown`].
//!
//! The stream reconnects by itself. When a connection drops, [`Stream::next`] returns a
//! [`Disconnected`] as soon as the stream sees the drop, after every message the dropped
//! connection delivered, and the [`Reconnected`] that ends the outage once a new connection has
//! rejoined the rooms, however many attempts that takes; nothing flows in between. A close that
//! ends the stream is reported by its error alone. Each reconnect names the connection it follows
//! in `replaces`, so the server frees the dropped connection's slot at once. Attempts back off
//! exponentially from 1 s to 30 s with jitter, waiting at least 5 s after a close 1012 to 1014 or
//! an HTTP 429. A `STREAM_LIMIT` refusal is retried only while the dropped connection may still
//! hold the slot: after a connection that ended without a close frame, until the server's ping
//! interval plus its 60 s ping timeout have passed; anywhere else it ends the stream. A fatal
//! code, `REPLACED` included, ends the stream with a [`CloseError`]; [`dial`] itself makes one
//! attempt.
//!
//! Every 15 s on an open connection the stream sends the contract's `ping`. If nothing at all
//! arrives on the connection in the 10 s after one, its `pong` or any other message, the stream
//! closes it and reports a [`Disconnected`] of status 1006 naming that silence, then reconnects. A
//! check that comes late first gives the messages already waiting their turn. With timing, the
//! answers to those pings and to a burst of pings when a connection opens give
//! [`Stream::clock_offset`]; without it they are not exposed.
//!
//! The stream reads every message as it arrives into a buffer of at most [`Options::buffer`]
//! messages, 4096 by default; a caller that falls further behind ends the stream with
//! [`Error::BufferOverflow`], never a silent drop. A [`Disconnected`] never counts against the
//! buffer. A message over 16 MiB ends the stream with a [`CloseError`] of status 1009: the read
//! stops at that bound, and a reconnect would only meet the same message.
//!
//! The stream offers no compression: every message arrives uncompressed and the welcome reports
//! `none`. Metering counts uncompressed bytes either way, so only the bandwidth differs.
//!
//! [`dial`] must run inside a Tokio runtime; the stream's tasks run on it.

mod clock;
mod error;
mod frames;
mod payloads;
mod session;
mod transport;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

pub use clock::ClockOffset;
pub use error::{CloseError, Code, DecodeError, Error, HandshakeError};
pub use frames::{
    Class, ClassBytes, Disconnected, Event, Gap, Limits, Message, Metering, MeteringMode,
    Multipliers, Reconnected, Refusal, Room, RoomDropped, RoomResult, Unknown, Usage, Welcome,
};
pub use payloads::{
    Arb, Candle, Costs, Curve, CurveAmount, CurveCross, Graduation, Hop, Kind, LaunchPhase,
    LedgerId, Leg, Liquidity, MintLifetime, MintStats, MintWindow, Money, Payload, Pnl,
    PoolCreated, PoolLaunch, PoolStats, PoolUpdate, PoolWindow, Position, Price, RawAmount, Safety,
    Slot, Timing, TokenUpdate, Trade, Transfer, TxIndex, Volume, VolumeWindow,
};

use session::{next_chunk, random_jitter, rooms_message, unique, Config, Reply, Shared, Trip};
use transport::{endpoint, header_safe, network, tls_config, Connector};

/// The Datastream endpoint.
pub const DEFAULT_URL: &str = "wss://stream.pulsight.xyz/";

const DEFAULT_BUFFER: usize = 4096;

/// How [`dial`] opens a stream.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// The endpoint, [`DEFAULT_URL`] by default.
    pub url: String,
    /// Opens the stream with `timing=1`: every event carries its [`Timing`], and the stream
    /// measures the server's clock against this host's from its own pings.
    pub timing: bool,
    /// How many messages the stream holds for [`Stream::next`], 4096 by default, besides the
    /// [`Disconnected`] messages, which never count.
    pub buffer: usize,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            url: DEFAULT_URL.to_string(),
            timing: false,
            buffer: DEFAULT_BUFFER,
        }
    }
}

impl Options {
    /// Connects to `url` instead of [`DEFAULT_URL`].
    pub fn url(mut self, url: impl Into<String>) -> Options {
        self.url = url.into();
        self
    }

    /// Opens the stream with timing.
    pub fn timing(mut self, timing: bool) -> Options {
        self.timing = timing;
        self
    }

    /// Holds up to `messages` messages for [`Stream::next`]; 0 keeps the default.
    pub fn buffer(mut self, messages: usize) -> Options {
        self.buffer = messages;
        self
    }
}

pub(crate) struct Internals {
    pub(crate) connector: Option<Connector>,
    pub(crate) jitter: fn(u64) -> u64,
}

impl Default for Internals {
    fn default() -> Internals {
        Internals {
            connector: None,
            jitter: random_jitter,
        }
    }
}

/// An open Datastream connection that reconnects by itself. Its methods take `&self` and are
/// safe to call from several tasks; [`Stream::next`] is meant for one reader. Dropping the stream
/// closes it.
pub struct Stream {
    shared: Arc<Shared>,
}

/// Opens a stream with an api token carrying the `stream:read` scope. It makes one attempt and
/// returns its failure: [`Error::Handshake`] when the server answered the upgrade with an HTTP
/// status, [`Error::Close`] when it refused the connection, or the transport's error. Once open,
/// the stream reconnects by itself.
pub async fn dial(token: &str, options: Options) -> Result<Stream, Error> {
    dial_with(token, options, Internals::default()).await
}

pub(crate) async fn dial_with(
    token: &str,
    options: Options,
    internals: Internals,
) -> Result<Stream, Error> {
    if !header_safe(token) {
        return Err(Error::transport(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the api token holds a character an HTTP header cannot carry",
        )));
    }
    let url = endpoint(&options.url, options.timing)?;
    let connector = match internals.connector {
        Some(connector) => connector,
        None if url.scheme() == "wss" => network(Some(tls_config()?)),
        None => network(None),
    };
    let shared = Shared::new(Config {
        url,
        token: token.to_string(),
        timing: options.timing,
        buffer: if options.buffer > 0 {
            options.buffer
        } else {
            DEFAULT_BUFFER
        },
        connector,
        jitter: internals.jitter,
    });
    let link = shared.connect(None).await?;
    shared.mark_ready(&link.session());
    tokio::spawn(session::run(shared.clone(), link));
    Ok(Stream { shared })
}

impl Stream {
    /// The welcome of the stream's connection, the last one while it reconnects.
    pub fn welcome(&self) -> Welcome {
        self.shared.welcome()
    }

    /// The rooms the stream holds, in the order they were joined. The stream rejoins them after a
    /// reconnect.
    pub fn rooms(&self) -> Vec<Room> {
        self.shared.rooms()
    }

    /// The server's clock against this host's, measured on the current connection of a stream
    /// opened with timing; `None` until a measurement exists.
    pub fn clock_offset(&self) -> Option<ClockOffset> {
        self.shared.clock_offset()
    }

    /// The next message. Once the stream has ended it returns the messages still buffered, then
    /// the error that ended it, again on every later call: [`Error::Close`],
    /// [`Error::Handshake`], [`Error::BufferOverflow`] or the transport's error. After
    /// [`Stream::close`] it returns [`Error::Closed`].
    pub async fn next(&self) -> Result<Message, Error> {
        self.shared.next().await
    }

    /// The messages as a [`futures::Stream`]: each message, then the error that ended the stream
    /// as the last item; it ends without one after [`Stream::close`].
    pub fn messages(&self) -> impl futures::Stream<Item = Result<Message, Error>> + '_ {
        futures::stream::unfold(Some(self), |stream| async move {
            let stream = stream?;
            match stream.next().await {
                Ok(message) => Some((Ok(message), Some(stream))),
                Err(Error::Closed) => None,
                Err(err) => Some((Err(err), None)),
            }
        })
    }

    /// Joins rooms and returns each one's outcome in the order given, duplicates removed: joined
    /// with its class and kind, or refused with its code. A refused room is never retried by the
    /// SDK. A join waits while the stream reconnects. When the connection drops before the server
    /// answers, it returns [`Error::Disconnected`] with the outcomes answered so far; the rooms it
    /// did not answer are not held.
    pub async fn join<I, S>(&self, rooms: I) -> Result<Vec<RoomResult>, Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let names = unique(rooms);
        let mut answered: HashMap<String, RoomResult> = HashMap::new();
        let ordered = |answered: &HashMap<String, RoomResult>| -> Vec<RoomResult> {
            names
                .iter()
                .filter_map(|name| answered.get(name).cloned())
                .collect()
        };
        let mut start = 0;
        while start < names.len() {
            let sess = self.shared.ready_session().await?;
            let (chunk, consumed, oversized) = next_chunk(sess.limits(), &names[start..]);
            for name in oversized {
                answered.insert(
                    name.clone(),
                    RoomResult::refused(
                        name,
                        Code::InvalidRoom,
                        "the room name does not fit in a client message".to_string(),
                    ),
                );
            }
            if !chunk.is_empty() {
                let id = self.shared.next_id("j");
                let text = rooms_message("join", &id, &chunk);
                match self.shared.round_trip(&sess, id, text).await {
                    Err(Trip::Stale) => continue,
                    Err(Trip::Ended) => {
                        return Err(Error::Disconnected {
                            rooms: ordered(&answered),
                        })
                    }
                    Err(Trip::Done(err)) => return Err(err),
                    Ok(Reply::Joined(f)) => {
                        for j in &f.rooms {
                            answered.insert(j.room.clone(), RoomResult::of_joined(j));
                        }
                        for r in f.refused {
                            answered.insert(
                                r.room.clone(),
                                RoomResult::refused(r.room, r.code, r.message),
                            );
                        }
                    }
                    Ok(Reply::Error(f)) => {
                        return Err(Error::Request {
                            code: f.code,
                            message: f.message,
                        })
                    }
                    Ok(_) => {}
                }
            }
            start += consumed;
        }
        Ok(ordered(&answered))
    }

    /// Leaves rooms. The stream stops rejoining them at once, so a leave the connection drops
    /// before the server answers has still taken effect. A leave waits while the stream
    /// reconnects.
    pub async fn leave<I, S>(&self, rooms: I) -> Result<(), Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let names = unique(rooms);
        let mut start = 0;
        while start < names.len() {
            let sess = self.shared.ready_session().await?;
            let (chunk, consumed, oversized) = next_chunk(sess.limits(), &names[start..]);
            self.shared.release(&oversized);
            if !chunk.is_empty() {
                self.shared.release(&chunk);
                let id = self.shared.next_id("l");
                let text = rooms_message("leave", &id, &chunk);
                match self.shared.round_trip(&sess, id, text).await {
                    Err(Trip::Stale) => continue,
                    Err(Trip::Ended) => {}
                    Err(Trip::Done(err)) => return Err(err),
                    Ok(Reply::Error(f)) => {
                        return Err(Error::Request {
                            code: f.code,
                            message: f.message,
                        })
                    }
                    Ok(_) => {}
                }
            }
            start += consumed;
        }
        Ok(())
    }

    /// Closes the stream and returns once its connection is closed; [`Stream::next`] then returns
    /// [`Error::Closed`].
    pub async fn close(&self) {
        self.shared.begin_close();
        self.shared.wait_done().await;
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.shared.begin_close();
    }
}

impl fmt::Debug for Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("connection_id", &self.shared.welcome().connection_id)
            .finish_non_exhaustive()
    }
}
