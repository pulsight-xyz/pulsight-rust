use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use reqwest::Url;
use serde::Serialize;
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::{sleep, sleep_until, timeout, Instant};
use tokio_tungstenite::tungstenite::error::CapacityError;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

use super::clock::{offset_sample, ClockEstimator, ClockOffset, Limiter, Stamp};
use super::error::{
    transient_status, CloseError, Error, STATUS_ABNORMAL, STATUS_MESSAGE_TOO_BIG, STATUS_NORMAL,
    STATUS_NO_STATUS, STATUS_STREAM_LIMIT,
};
use super::frames::{
    parse_frame, Disconnected, ErrorFrame, Frame, JoinedFrame, JoinedRoom, Limits, Message,
    PongFrame, Reconnected, Room, RoomDropped, RoomResult, Unknown, Welcome,
};
use super::transport::{dial_url, target_of, upgrade, Connector, Ws, READ_LIMIT};

const DIAL_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const CLOCK_PING_TIMEOUT: Duration = Duration::from_secs(10);
const SERVER_PING_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
pub(crate) const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const READER_TURN: Duration = Duration::from_millis(100);
const TIMING_BURST: usize = 4;
const TIMING_BURST_GAP: Duration = Duration::from_millis(250);
const MIN_BACKOFF: Duration = Duration::from_secs(1);
pub(crate) const MAX_BACKOFF: Duration = Duration::from_secs(30);
const BUSY_FLOOR: Duration = Duration::from_secs(5);
const CLOSE_FELL_BEHIND: &str = "the client fell behind";

static ENVELOPE_BYTES: LazyLock<usize> = LazyLock::new(|| {
    serde_json::to_string(&RoomsMessage {
        message_type: "leave",
        id: "l18446744073709551615",
        rooms: &[],
    })
    .map(|text| text.len())
    .unwrap_or(64)
});

#[derive(Serialize)]
struct RoomsMessage<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    id: &'a str,
    rooms: &'a [String],
}

#[derive(Serialize)]
struct PingMessage<'a> {
    #[serde(rename = "type")]
    message_type: &'static str,
    id: &'a str,
    t0_us: i64,
}

pub(crate) fn rooms_message(message_type: &'static str, id: &str, rooms: &[String]) -> String {
    serde_json::to_string(&RoomsMessage {
        message_type,
        id,
        rooms,
    })
    .unwrap_or_default()
}

fn ping_message(id: &str, t0: Stamp) -> String {
    serde_json::to_string(&PingMessage {
        message_type: "ping",
        id,
        t0_us: t0.wall_us,
    })
    .unwrap_or_default()
}

#[derive(Debug)]
struct Silence;

impl fmt::Display for Silence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "no message arrived in the {} s after a ping",
            HEARTBEAT_TIMEOUT.as_secs()
        )
    }
}

impl std::error::Error for Silence {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kill {
    Silent,
    WriteTimeout,
}

pub(crate) fn random_jitter(n: u64) -> u64 {
    if n == 0 {
        return 0;
    }
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(n);
    hasher.finish() % n
}

pub(crate) fn backoff(attempt: u32, busy: bool, jitter: fn(u64) -> u64) -> Duration {
    let mut base = if attempt < 5 {
        (MIN_BACKOFF * 2u32.pow(attempt)).min(MAX_BACKOFF)
    } else {
        MAX_BACKOFF
    };
    if busy && base < 2 * BUSY_FLOOR {
        base = 2 * BUSY_FLOOR;
    }
    let half = base / 2;
    let half_ns = u64::try_from(half.as_nanos()).unwrap_or(u64::MAX - 1);
    half + Duration::from_nanos(jitter(half_ns + 1))
}

pub(crate) fn unique<I, S>(rooms: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut seen = HashSet::new();
    let mut out: Vec<String> = Vec::new();
    for room in rooms {
        let room = room.into();
        if seen.insert(room.clone()) {
            out.push(room);
        }
    }
    out
}

#[derive(Default)]
pub(super) struct Held {
    slots: Vec<Option<Room>>,
    index: HashMap<String, usize>,
}

impl Held {
    pub(super) fn keep(&mut self, room: Room) {
        match self.index.get(&room.name) {
            Some(&slot) => self.slots[slot] = Some(room),
            None => {
                self.index.insert(room.name.clone(), self.slots.len());
                self.slots.push(Some(room));
            }
        }
    }

    pub(super) fn release(&mut self, name: &str) {
        let Some(slot) = self.index.remove(name) else {
            return;
        };
        self.slots[slot] = None;
        if self.slots.len() > 2 * self.index.len() + 32 {
            self.slots.retain(Option::is_some);
            for (slot, room) in self.slots.iter().flatten().enumerate() {
                if let Some(at) = self.index.get_mut(&room.name) {
                    *at = slot;
                }
            }
        }
    }

    pub(super) fn rooms(&self) -> impl Iterator<Item = &Room> {
        self.slots.iter().flatten()
    }

    #[cfg(test)]
    pub(super) fn slots(&self) -> usize {
        self.slots.len()
    }
}

pub(crate) fn next_chunk(limits: &Limits, rooms: &[String]) -> (Vec<String>, usize, Vec<String>) {
    let max_count = usize::try_from(limits.max_rooms_per_message)
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(100);
    let max_bytes = usize::try_from(limits.max_client_message_bytes)
        .ok()
        .filter(|n| *n > 0)
        .unwrap_or(16 << 10);
    let envelope = *ENVELOPE_BYTES;
    let (mut chunk, mut oversized) = (Vec::new(), Vec::new());
    let mut size = envelope;
    for (i, room) in rooms.iter().enumerate() {
        let n = serde_json::to_string(room)
            .map(|q| q.len())
            .unwrap_or(usize::MAX - envelope - 1)
            + 1;
        if envelope + n > max_bytes {
            oversized.push(room.clone());
            continue;
        }
        if chunk.len() == max_count || size + n > max_bytes {
            return (chunk, i, oversized);
        }
        chunk.push(room.clone());
        size += n;
    }
    (chunk, rooms.len(), oversized)
}

pub(crate) struct Config {
    pub(crate) url: Url,
    pub(crate) token: String,
    pub(crate) timing: bool,
    pub(crate) buffer: usize,
    pub(crate) connector: Connector,
    pub(crate) jitter: fn(u64) -> u64,
}

enum Outgoing {
    Text(String, oneshot::Sender<bool>),
    Close(u16, String, oneshot::Sender<()>),
}

#[derive(Clone, Copy)]
struct Beat {
    id: u64,
    t0: Stamp,
}

pub(crate) struct Session {
    welcome: Welcome,
    opened: Instant,
    limiter: Limiter,
    outgoing: mpsc::Sender<Outgoing>,
    received: AtomicU64,
    beat: Mutex<Option<Beat>>,
    silent: AtomicBool,
    killed: watch::Sender<Option<Kill>>,
    ended: watch::Sender<bool>,
}

impl Session {
    pub(crate) fn limits(&self) -> &Limits {
        &self.welcome.limits
    }

    async fn until_ended(&self) {
        let mut ended = self.ended.subscribe();
        let _ = ended.wait_for(|ended| *ended).await;
    }

    async fn pause(&self, wait: Duration) -> bool {
        tokio::select! {
            _ = sleep(wait) => true,
            _ = self.until_ended() => false,
        }
    }

    fn kill(&self, why: Kill) {
        self.killed.send_if_modified(|kill| {
            if kill.is_some() {
                return false;
            }
            *kill = Some(why);
            true
        });
    }

    fn end(&self) {
        self.ended.send_replace(true);
    }

    async fn send(&self, text: String) -> Result<(), ()> {
        tokio::select! {
            _ = self.limiter.wait() => {}
            _ = self.until_ended() => return Err(()),
        }
        let (ack, acked) = oneshot::channel();
        let written = timeout(WRITE_TIMEOUT, async {
            self.outgoing
                .send(Outgoing::Text(text, ack))
                .await
                .map_err(|_| ())?;
            acked.await.map_err(|_| ())
        })
        .await;
        match written {
            Ok(Ok(true)) => Ok(()),
            Ok(_) => Err(()),
            Err(_) => {
                self.kill(Kill::WriteTimeout);
                Err(())
            }
        }
    }

    async fn close_frame(&self, status: u16, reason: &str) {
        let (ack, acked) = oneshot::channel();
        let _ = timeout(CLOSE_TIMEOUT, async {
            if self
                .outgoing
                .send(Outgoing::Close(status, reason.to_string(), ack))
                .await
                .is_ok()
            {
                let _ = acked.await;
            }
        })
        .await;
    }
}

async fn write(
    mut sink: SplitSink<Ws, WsMessage>,
    mut outgoing: mpsc::Receiver<Outgoing>,
    sess: Arc<Session>,
) {
    loop {
        let next = tokio::select! {
            next = outgoing.recv() => next,
            _ = sess.until_ended() => None,
        };
        let Some(next) = next else {
            return;
        };
        match next {
            Outgoing::Text(text, ack) => {
                let sent = tokio::select! {
                    sent = sink.send(WsMessage::text(text)) => sent.is_ok(),
                    _ = sess.until_ended() => false,
                };
                let _ = ack.send(sent);
                if !sent {
                    return;
                }
            }
            Outgoing::Close(status, reason, ack) => {
                let frame = CloseFrame {
                    code: CloseCode::from(status),
                    reason: reason.into(),
                };
                tokio::select! {
                    _ = sink.send(WsMessage::Close(Some(frame))) => {}
                    _ = sess.until_ended() => {}
                }
                let _ = ack.send(());
            }
        }
    }
}

pub(crate) struct Link {
    sess: Arc<Session>,
    read: SplitStream<Ws>,
    killed: watch::Receiver<Option<Kill>>,
    fatal: Option<ErrorFrame>,
    rejoin: Option<HashMap<String, Vec<String>>>,
    results: HashMap<String, RoomResult>,
    order: Vec<String>,
    hold: Vec<Message>,
    cause: Option<CloseError>,
    attempts: u32,
}

impl Link {
    pub(crate) fn session(&self) -> Arc<Session> {
        self.sess.clone()
    }

    fn retire(self) -> Retired {
        Retired {
            sess: self.sess,
            rejoining: self.rejoin.is_some(),
            cause: self.cause,
            attempts: self.attempts,
        }
    }
}

struct Retired {
    sess: Arc<Session>,
    rejoining: bool,
    cause: Option<CloseError>,
    attempts: u32,
}

pub(crate) enum Reply {
    Joined(JoinedFrame),
    Left,
    Pong(PongFrame),
    Error(ErrorFrame),
    Ended,
}

pub(crate) enum Trip {
    Stale,
    Ended,
    Done(Error),
}

struct Call {
    sess: Arc<Session>,
    reply: oneshot::Sender<Reply>,
}

struct State {
    welcome: Welcome,
    held: Held,
    calls: HashMap<String, Call>,
    clock: ClockEstimator,
}

#[derive(Default)]
struct Inbox {
    queue: VecDeque<Message>,
    counted: usize,
}

pub(crate) struct Shared {
    pub(crate) cfg: Config,
    state: Mutex<State>,
    inbox: Mutex<Inbox>,
    arrived: Notify,
    ready: watch::Sender<Option<Arc<Session>>>,
    closing: AtomicBool,
    stop: watch::Sender<bool>,
    done: watch::Sender<bool>,
    terminal: Mutex<Option<Error>>,
    seq: AtomicU64,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct CallGuard<'a> {
    shared: &'a Shared,
    id: String,
}

impl Drop for CallGuard<'_> {
    fn drop(&mut self) {
        locked(&self.shared.state).calls.remove(&self.id);
    }
}

impl Shared {
    pub(crate) fn new(cfg: Config) -> Arc<Shared> {
        Arc::new(Shared {
            cfg,
            state: Mutex::new(State {
                welcome: Welcome::default(),
                held: Held::default(),
                calls: HashMap::new(),
                clock: ClockEstimator::default(),
            }),
            inbox: Mutex::new(Inbox::default()),
            arrived: Notify::new(),
            ready: watch::Sender::new(None),
            closing: AtomicBool::new(false),
            stop: watch::Sender::new(false),
            done: watch::Sender::new(false),
            terminal: Mutex::new(None),
            seq: AtomicU64::new(0),
        })
    }

    pub(crate) fn next_id(&self, prefix: &str) -> String {
        format!("{prefix}{}", self.seq.fetch_add(1, Ordering::Relaxed) + 1)
    }

    pub(crate) fn closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst)
    }

    pub(crate) fn begin_close(&self) -> bool {
        let first = !self.closing.swap(true, Ordering::SeqCst);
        if first {
            self.stop.send_replace(true);
            self.arrived.notify_waiters();
        }
        first
    }

    pub(crate) async fn wait_done(&self) {
        let mut done = self.done.subscribe();
        let _ = done.wait_for(|done| *done).await;
    }

    fn is_done(&self) -> bool {
        *self.done.borrow()
    }

    pub(crate) fn terminal(&self) -> Error {
        if self.closing() {
            return Error::Closed;
        }
        locked(&self.terminal).clone().unwrap_or(Error::Closed)
    }

    pub(crate) fn welcome(&self) -> Welcome {
        locked(&self.state).welcome.clone()
    }

    pub(crate) fn rooms(&self) -> Vec<Room> {
        locked(&self.state).held.rooms().cloned().collect()
    }

    pub(crate) fn clock_offset(&self) -> Option<ClockOffset> {
        locked(&self.state).clock.best()
    }

    fn is_ready(&self, sess: &Arc<Session>) -> bool {
        self.ready
            .borrow()
            .as_ref()
            .is_some_and(|ready| Arc::ptr_eq(ready, sess))
    }

    pub(crate) async fn next(&self) -> Result<Message, Error> {
        loop {
            if self.closing() {
                return Err(Error::Closed);
            }
            let arrived = self.arrived.notified();
            tokio::pin!(arrived);
            arrived.as_mut().enable();
            if let Some(message) = self.pop() {
                return Ok(message);
            }
            if self.is_done() {
                return self.pop().ok_or_else(|| self.terminal());
            }
            arrived.await;
        }
    }

    fn pop(&self) -> Option<Message> {
        let mut inbox = locked(&self.inbox);
        let message = inbox.queue.pop_front()?;
        if !matches!(message, Message::Disconnected(_)) {
            inbox.counted -= 1;
        }
        Some(message)
    }

    fn buffered(&self) -> usize {
        locked(&self.inbox).counted
    }

    fn enqueue(&self, message: Message) {
        {
            let mut inbox = locked(&self.inbox);
            if !matches!(message, Message::Disconnected(_)) {
                inbox.counted += 1;
            }
            inbox.queue.push_back(message);
        }
        self.arrived.notify_waiters();
    }

    fn deliver(&self, link: &mut Link, message: Message) -> Result<(), Error> {
        let capacity = self.cfg.buffer;
        if link.rejoin.is_some() {
            if link.hold.len() + 2 + self.buffered() > capacity {
                return Err(Error::BufferOverflow { capacity });
            }
            link.hold.push(message);
            return Ok(());
        }
        if self.buffered() >= capacity {
            return Err(Error::BufferOverflow { capacity });
        }
        self.enqueue(message);
        Ok(())
    }

    fn disconnected(&self, cause: CloseError) {
        self.enqueue(Message::Disconnected(Disconnected { cause }));
    }

    pub(crate) async fn ready_session(&self) -> Result<Arc<Session>, Error> {
        let mut ready = self.ready.subscribe();
        loop {
            if self.closing() {
                return Err(Error::Closed);
            }
            if let Some(sess) = ready.borrow_and_update().clone() {
                return Ok(sess);
            }
            if self.is_done() {
                return Err(self.terminal());
            }
            tokio::select! {
                changed = ready.changed() => {
                    if changed.is_err() {
                        return Err(self.terminal());
                    }
                }
                _ = self.wait_done() => return Err(self.terminal()),
            }
        }
    }

    pub(crate) async fn round_trip(
        &self,
        sess: &Arc<Session>,
        id: String,
        text: String,
    ) -> Result<Reply, Trip> {
        let (reply, answered) = oneshot::channel();
        {
            let mut state = locked(&self.state);
            if !self.is_ready(sess) {
                return Err(Trip::Stale);
            }
            state.calls.insert(
                id.clone(),
                Call {
                    sess: sess.clone(),
                    reply,
                },
            );
        }
        let _guard = CallGuard { shared: self, id };
        if sess.send(text).await.is_err() {
            return Err(Trip::Ended);
        }
        tokio::select! {
            answer = answered => match answer {
                Ok(Reply::Ended) | Err(_) => Err(Trip::Ended),
                Ok(reply) => Ok(reply),
            },
            _ = self.wait_done() => Err(Trip::Done(self.terminal())),
        }
    }

    fn resolve(&self, id: Option<&str>, reply: Reply) {
        let Some(id) = id else {
            return;
        };
        let call = locked(&self.state).calls.remove(id);
        if let Some(call) = call {
            let _ = call.reply.send(reply);
        }
    }

    pub(crate) fn keep(&self, rooms: &[JoinedRoom]) {
        let mut state = locked(&self.state);
        for r in rooms {
            let room = Room {
                name: r.room.clone(),
                class: r.class.clone(),
                kind: r.kind.clone(),
            };
            state.held.keep(room);
        }
    }

    pub(crate) fn release(&self, names: &[String]) {
        if names.is_empty() {
            return;
        }
        let mut state = locked(&self.state);
        for name in names {
            state.held.release(name);
        }
    }

    pub(crate) async fn connect(self: &Arc<Self>, replaces: Option<&str>) -> Result<Link, Error> {
        match timeout(DIAL_TIMEOUT, self.open(replaces)).await {
            Ok(opened) => opened,
            Err(_) => Err(Error::transport(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "the upgrade and the welcome took longer than {} s",
                    DIAL_TIMEOUT.as_secs()
                ),
            ))),
        }
    }

    async fn open(self: &Arc<Self>, replaces: Option<&str>) -> Result<Link, Error> {
        let url = dial_url(&self.cfg.url, replaces);
        let io = (self.cfg.connector)(target_of(&url))
            .await
            .map_err(Error::transport)?;
        let ws = upgrade(io, &url, &self.cfg.token).await?;
        let (mut sink, mut read) = ws.split();
        let mut fatal: Option<ErrorFrame> = None;
        let mut closed: Option<Option<CloseFrame>> = None;
        loop {
            let text = match read.next().await {
                Some(Ok(WsMessage::Text(text))) => text.to_string(),
                Some(Ok(WsMessage::Binary(bytes))) => String::from_utf8_lossy(&bytes).into_owned(),
                Some(Ok(WsMessage::Close(frame))) => {
                    closed = Some(frame);
                    continue;
                }
                Some(Ok(_)) => continue,
                Some(Err(err)) => {
                    let cause = cause_of_error(err, fatal.as_ref(), closed.as_ref());
                    if cause.status == STATUS_MESSAGE_TOO_BIG {
                        let frame = CloseFrame {
                            code: CloseCode::from(STATUS_MESSAGE_TOO_BIG),
                            reason: "message too big".into(),
                        };
                        let _ =
                            timeout(CLOSE_TIMEOUT, sink.send(WsMessage::Close(Some(frame)))).await;
                    }
                    return Err(Error::Close(cause));
                }
                None => return Err(Error::Close(cause_of_end(fatal.as_ref(), closed.as_ref()))),
            };
            match parse_frame(&text) {
                Frame::Welcome(welcome) => return Ok(self.link(welcome, sink, read)),
                Frame::Error(f) if f.fatal => fatal = Some(f),
                _ => {}
            }
        }
    }

    fn link(
        self: &Arc<Self>,
        welcome: Welcome,
        sink: SplitSink<Ws, WsMessage>,
        read: SplitStream<Ws>,
    ) -> Link {
        let (outgoing, queued) = mpsc::channel(64);
        let (killed, kill) = watch::channel(None);
        let sess = Arc::new(Session {
            limiter: Limiter::new(welcome.limits.client_messages_per_second),
            welcome,
            opened: Instant::now(),
            outgoing,
            received: AtomicU64::new(0),
            beat: Mutex::new(None),
            silent: AtomicBool::new(false),
            killed,
            ended: watch::Sender::new(false),
        });
        tokio::spawn(write(sink, queued, sess.clone()));
        Link {
            sess,
            read,
            killed: kill,
            fatal: None,
            rejoin: None,
            results: HashMap::new(),
            order: Vec::new(),
            hold: Vec::new(),
            cause: None,
            attempts: 0,
        }
    }

    pub(crate) fn mark_ready(self: &Arc<Self>, sess: &Arc<Session>) {
        {
            let mut state = locked(&self.state);
            state.welcome = sess.welcome.clone();
            state.clock = ClockEstimator::default();
        }
        self.ready.send_replace(Some(sess.clone()));
        if self.cfg.timing {
            tokio::spawn(measure_clock(self.clone(), sess.clone()));
        }
    }

    fn end_session(&self, sess: &Arc<Session>) {
        sess.end();
        self.ready.send_if_modified(|ready| {
            if ready.as_ref().is_some_and(|r| Arc::ptr_eq(r, sess)) {
                *ready = None;
                return true;
            }
            false
        });
        let orphans: Vec<Call> = {
            let mut state = locked(&self.state);
            let ids: Vec<String> = state
                .calls
                .iter()
                .filter(|(_, c)| Arc::ptr_eq(&c.sess, sess))
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| state.calls.remove(&id))
                .collect()
        };
        for call in orphans {
            let _ = call.reply.send(Reply::Ended);
        }
    }

    fn finish(&self, end: Error) {
        *locked(&self.terminal) = Some(end);
        self.ready.send_replace(None);
        self.done.send_replace(true);
        self.arrived.notify_waiters();
        let orphans: Vec<Call> = locked(&self.state).calls.drain().map(|(_, c)| c).collect();
        for call in orphans {
            let _ = call.reply.send(Reply::Ended);
        }
    }

    fn dispatch(self: &Arc<Self>, link: &mut Link, text: &str) -> Result<(), Error> {
        match parse_frame(text) {
            Frame::Event(e) => self.deliver(link, Message::Event(e)),
            Frame::Gap(g) => self.deliver(link, Message::Gap(g)),
            Frame::Usage(u) => self.deliver(link, Message::Usage(u)),
            Frame::Unknown(u) => self.deliver(link, Message::Unknown(u)),
            Frame::Welcome(_) => Ok(()),
            Frame::Joined(f) => self.on_joined(link, f),
            Frame::Left(f) => {
                self.release(&f.rooms);
                self.resolve(f.id.as_deref(), Reply::Left);
                Ok(())
            }
            Frame::Pong(p) => {
                let beat = *locked(&link.sess.beat);
                match beat {
                    Some(beat) if p.id.as_deref() == Some(format!("h{}", beat.id).as_str()) => {
                        self.measure(&link.sess, beat.t0, &p);
                    }
                    _ => {
                        let id = p.id.clone();
                        self.resolve(id.as_deref(), Reply::Pong(p));
                    }
                }
                Ok(())
            }
            Frame::Error(f) => self.on_error(link, f, text),
        }
    }

    fn on_joined(self: &Arc<Self>, link: &mut Link, f: JoinedFrame) -> Result<(), Error> {
        self.keep(&f.rooms);
        let refused: Vec<String> = f.refused.iter().map(|r| r.room.clone()).collect();
        self.release(&refused);
        let Some(id) = f.id.clone() else {
            return Ok(());
        };
        let Some(rejoin) = link
            .rejoin
            .as_mut()
            .filter(|rejoin| rejoin.contains_key(&id))
        else {
            self.resolve(Some(&id), Reply::Joined(f));
            return Ok(());
        };
        rejoin.remove(&id);
        let complete = rejoin.is_empty();
        for j in &f.rooms {
            link.results
                .insert(j.room.clone(), RoomResult::of_joined(j));
        }
        for r in f.refused {
            link.results.insert(
                r.room.clone(),
                RoomResult::refused(r.room, r.code, r.message),
            );
        }
        if complete {
            return self.complete_rejoin(link);
        }
        Ok(())
    }

    fn on_error(self: &Arc<Self>, link: &mut Link, f: ErrorFrame, raw: &str) -> Result<(), Error> {
        if f.fatal {
            link.fatal = Some(f);
            return Ok(());
        }
        if let Some(id) = f.id.clone() {
            let rooms = link.rejoin.as_mut().and_then(|rejoin| rejoin.remove(&id));
            let Some(rooms) = rooms else {
                self.resolve(Some(&id), Reply::Error(f));
                return Ok(());
            };
            for room in &rooms {
                link.results.insert(
                    room.clone(),
                    RoomResult::refused(room.clone(), f.code.clone(), f.message.clone()),
                );
            }
            self.release(&rooms);
            if link.rejoin.as_ref().is_some_and(HashMap::is_empty) {
                return self.complete_rejoin(link);
            }
            return Ok(());
        }
        if let Some(room) = f.room {
            self.release(std::slice::from_ref(&room));
            return self.deliver(
                link,
                Message::RoomDropped(RoomDropped {
                    room,
                    code: f.code,
                    message: f.message,
                }),
            );
        }
        self.deliver(
            link,
            Message::Unknown(Unknown {
                message_type: "error".to_string(),
                raw: raw.to_string(),
            }),
        )
    }

    fn rejoin(self: &Arc<Self>, link: &mut Link) -> Result<(), Error> {
        let order: Vec<String> = locked(&self.state)
            .held
            .rooms()
            .map(|r| r.name.clone())
            .collect();
        let mut rejoin = HashMap::new();
        let mut joins = Vec::new();
        let mut start = 0;
        while start < order.len() {
            let (chunk, consumed, _) = next_chunk(&link.sess.welcome.limits, &order[start..]);
            if !chunk.is_empty() {
                let id = self.next_id("r");
                joins.push(rooms_message("join", &id, &chunk));
                rejoin.insert(id, chunk);
            }
            start += consumed;
        }
        link.rejoin = Some(rejoin);
        link.results.clear();
        link.order = order;
        if joins.is_empty() {
            return self.complete_rejoin(link);
        }
        let sess = link.sess.clone();
        tokio::spawn(async move {
            for join in joins {
                if sess.send(join).await.is_err() {
                    return;
                }
            }
        });
        Ok(())
    }

    fn complete_rejoin(self: &Arc<Self>, link: &mut Link) -> Result<(), Error> {
        let rooms: Vec<RoomResult> = link
            .order
            .iter()
            .filter_map(|name| link.results.get(name).cloned())
            .collect();
        let held = std::mem::take(&mut link.hold);
        link.rejoin = None;
        let reconnected = Reconnected {
            cause: link
                .cause
                .clone()
                .unwrap_or_else(|| CloseError::new(STATUS_ABNORMAL, "")),
            attempts: link.attempts,
            welcome: link.sess.welcome.clone(),
            rooms,
        };
        self.deliver(link, Message::Reconnected(reconnected))?;
        for message in held {
            self.deliver(link, message)?;
        }
        self.mark_ready(&link.sess);
        Ok(())
    }

    fn measure(&self, sess: &Arc<Session>, t0: Stamp, p: &PongFrame) {
        if !self.cfg.timing || p.t0_us != Some(t0.wall_us) {
            return;
        }
        let sample = offset_sample(t0, p.recv_us, p.send_us);
        let mut state = locked(&self.state);
        if self.is_ready(sess) {
            state.clock.add(sample);
        }
    }

    fn slot_held_until(&self, cause: &CloseError, dropped: &Session) -> Option<Instant> {
        if cause.status != STATUS_ABNORMAL {
            return None;
        }
        let interval = Duration::from_millis(
            u64::try_from(dropped.welcome.limits.ping_interval_ms).unwrap_or(0),
        );
        Some(Instant::now() + interval + SERVER_PING_TIMEOUT)
    }

    async fn reconnect(
        self: &Arc<Self>,
        cause: CloseError,
        prev: &Retired,
        attempt: &mut u32,
    ) -> Result<Link, Error> {
        let mut busy = cause.waits_longer();
        let slot_held_until = self.slot_held_until(&cause, &prev.sess);
        let (cause, mut attempts) = match &prev.cause {
            Some(outage) if prev.rejoining => (outage.clone(), prev.attempts),
            _ => {
                if prev.sess.opened.elapsed() >= MAX_BACKOFF {
                    *attempt = 0;
                }
                (cause, 0)
            }
        };
        let mut stop = self.stop.subscribe();
        loop {
            let wait = backoff(*attempt, busy, self.cfg.jitter);
            tokio::select! {
                _ = sleep(wait) => {}
                _ = stopped(&mut stop) => return Err(Error::Closed),
            }
            *attempt += 1;
            attempts += 1;
            let connected = tokio::select! {
                connected = self.connect(Some(&prev.sess.welcome.connection_id)) => connected,
                _ = stopped(&mut stop) => return Err(Error::Closed),
            };
            let mut link = match connected {
                Ok(link) => link,
                Err(err) => {
                    if self.closing() {
                        return Err(Error::Closed);
                    }
                    let slot_may_be_held =
                        slot_held_until.is_some_and(|until| Instant::now() < until);
                    let (retry, slow) = retryable(&err, slot_may_be_held);
                    if !retry {
                        return Err(err);
                    }
                    busy = slow;
                    continue;
                }
            };
            link.cause = Some(cause.clone());
            link.attempts = attempts;
            if self.closing() {
                self.end_session(&link.sess);
                return Err(Error::Closed);
            }
            if let Err(err) = self.rejoin(&mut link) {
                link.sess
                    .close_frame(STATUS_NORMAL, CLOSE_FELL_BEHIND)
                    .await;
                self.end_session(&link.sess);
                return Err(err);
            }
            return Ok(link);
        }
    }

    async fn serve(self: &Arc<Self>, link: &mut Link) -> (CloseError, Option<Error>) {
        tokio::spawn(heartbeat(self.clone(), link.sess.clone()));
        let mut stop = self.stop.subscribe();
        let mut ending: Option<(Instant, Error, CloseError)> = None;
        let mut closed: Option<Option<CloseFrame>> = None;
        loop {
            if ending.is_none() && self.closing() {
                link.sess.close_frame(STATUS_NORMAL, "").await;
                ending = Some((
                    Instant::now() + CLOSE_TIMEOUT,
                    Error::Closed,
                    CloseError::new(STATUS_NORMAL, ""),
                ));
            }
            let deadline = ending.as_ref().map(|(deadline, _, _)| *deadline);
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                let (_, end, cause) = ending.take().expect("an ending set its deadline");
                return (cause, Some(end));
            }
            let read = tokio::select! {
                biased;
                read = link.read.next() => read,
                kill = killed(&mut link.killed) => {
                    let cause = match kill {
                        Kill::Silent => CloseError::lost(Silence),
                        Kill::WriteTimeout => CloseError::lost(io::Error::new(io::ErrorKind::TimedOut, "a write took longer than 10 s")),
                    };
                    return self.verdict(link, cause, ending.take());
                }
                _ = stopped(&mut stop), if ending.is_none() => continue,
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => continue,
            };
            let text = match read {
                Some(Ok(WsMessage::Text(text))) => text.to_string(),
                Some(Ok(WsMessage::Binary(bytes))) => String::from_utf8_lossy(&bytes).into_owned(),
                Some(Ok(WsMessage::Close(frame))) => {
                    closed = Some(frame);
                    continue;
                }
                Some(Ok(_)) => continue,
                Some(Err(err)) => {
                    let cause = cause_of_error(err, link.fatal.as_ref(), closed.as_ref());
                    if cause.status == STATUS_MESSAGE_TOO_BIG {
                        link.sess
                            .close_frame(STATUS_MESSAGE_TOO_BIG, "message too big")
                            .await;
                    }
                    return self.verdict(link, cause, ending.take());
                }
                None => {
                    let cause = cause_of_end(link.fatal.as_ref(), closed.as_ref());
                    return self.verdict(link, cause, ending.take());
                }
            };
            link.sess.received.fetch_add(1, Ordering::SeqCst);
            if ending.is_some() {
                continue;
            }
            if let Err(end) = self.dispatch(link, &text) {
                link.sess
                    .close_frame(STATUS_NORMAL, CLOSE_FELL_BEHIND)
                    .await;
                ending = Some((
                    Instant::now() + CLOSE_TIMEOUT,
                    end,
                    CloseError::new(STATUS_NORMAL, CLOSE_FELL_BEHIND),
                ));
            }
        }
    }

    fn verdict(
        &self,
        link: &Link,
        cause: CloseError,
        ending: Option<(Instant, Error, CloseError)>,
    ) -> (CloseError, Option<Error>) {
        if let Some((_, end, cause)) = ending {
            return (cause, Some(end));
        }
        let cause = if link.sess.silent.load(Ordering::SeqCst) {
            CloseError::lost(Silence)
        } else {
            cause
        };
        if self.closing() {
            return (cause, Some(Error::Closed));
        }
        if !cause.reconnects() {
            return (cause.clone(), Some(Error::Close(cause)));
        }
        (cause, None)
    }
}

async fn killed(kill: &mut watch::Receiver<Option<Kill>>) -> Kill {
    let why = kill
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|kill| *kill);
    match why {
        Some(why) => why,
        None => std::future::pending().await,
    }
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    if stop.wait_for(|stop| *stop).await.is_err() {
        std::future::pending::<()>().await;
    }
}

pub(crate) async fn run(shared: Arc<Shared>, mut link: Link) {
    let mut attempt: u32 = 0;
    let end = loop {
        let (cause, end) = shared.serve(&mut link).await;
        shared.end_session(&link.sess);
        let retired = link.retire();
        if let Some(end) = end {
            break end;
        }
        if !retired.rejoining {
            shared.disconnected(cause.clone());
        }
        match shared.reconnect(cause, &retired, &mut attempt).await {
            Ok(next) => link = next,
            Err(err) => break err,
        }
    };
    shared.finish(end);
}

pub(super) fn retryable(err: &Error, slot_may_be_held: bool) -> (bool, bool) {
    match err {
        Error::Handshake(he) => (transient_status(he.status), he.status == 429),
        Error::Close(ce) if ce.status == STATUS_STREAM_LIMIT && slot_may_be_held => (true, true),
        Error::Close(ce) => (ce.reconnects(), ce.waits_longer()),
        _ => (true, false),
    }
}

fn too_big(size: usize) -> CloseError {
    CloseError::new(
        STATUS_MESSAGE_TOO_BIG,
        format!("a message of at least {size} bytes exceeded the SDK's read bound of {READ_LIMIT} bytes"),
    )
}

fn with_fatal(cause: CloseError, fatal: Option<&ErrorFrame>) -> CloseError {
    match fatal {
        Some(f) => cause.with_fatal(f.code.clone(), f.message.clone()),
        None => cause,
    }
}

pub(super) fn of_close_frame(frame: Option<&CloseFrame>, fatal: Option<&ErrorFrame>) -> CloseError {
    let cause = match frame {
        Some(frame) => CloseError::of_frame(u16::from(frame.code), frame.reason.as_str()),
        None => CloseError::new(STATUS_NO_STATUS, ""),
    };
    with_fatal(cause, fatal)
}

fn lost(
    cause: impl std::error::Error + Send + Sync + 'static,
    fatal: Option<&ErrorFrame>,
) -> CloseError {
    if let Some(f) = fatal {
        if let Some(status) = f.code.close_status() {
            let mut lost = CloseError::lost(cause).with_fatal(f.code.clone(), f.message.clone());
            lost.status = status;
            return lost;
        }
    }
    CloseError::lost(cause)
}

fn cause_of_error(
    err: WsError,
    fatal: Option<&ErrorFrame>,
    closed: Option<&Option<CloseFrame>>,
) -> CloseError {
    if let WsError::Capacity(CapacityError::MessageTooLong { size, .. }) = err {
        return too_big(size);
    }
    if let Some(frame) = closed {
        return of_close_frame(frame.as_ref(), fatal);
    }
    lost(err, fatal)
}

fn cause_of_end(fatal: Option<&ErrorFrame>, closed: Option<&Option<CloseFrame>>) -> CloseError {
    match closed {
        Some(frame) => of_close_frame(frame.as_ref(), fatal),
        None => lost(
            io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the connection ended without a close frame",
            ),
            fatal,
        ),
    }
}

async fn heartbeat(shared: Arc<Shared>, sess: Arc<Session>) {
    let mut wait = HEARTBEAT_INTERVAL;
    loop {
        if !sess.pause(wait).await {
            return;
        }
        wait = HEARTBEAT_INTERVAL - HEARTBEAT_TIMEOUT;
        let id = shared.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let t0 = Stamp::now();
        let mark = sess.received.load(Ordering::SeqCst);
        *locked(&sess.beat) = Some(Beat { id, t0 });
        if sess
            .send(ping_message(&format!("h{id}"), t0))
            .await
            .is_err()
        {
            return;
        }
        if !sess.pause(HEARTBEAT_TIMEOUT).await {
            return;
        }
        if sess.received.load(Ordering::SeqCst) != mark {
            continue;
        }
        if !sess.pause(READER_TURN).await {
            return;
        }
        if sess.received.load(Ordering::SeqCst) == mark {
            sess.silent.store(true, Ordering::SeqCst);
            sess.kill(Kill::Silent);
            return;
        }
    }
}

async fn measure_clock(shared: Arc<Shared>, sess: Arc<Session>) {
    for i in 0..TIMING_BURST {
        if i > 0 && !sess.pause(TIMING_BURST_GAP).await {
            return;
        }
        let id = shared.next_id("p");
        let t0 = Stamp::now();
        let text = ping_message(&id, t0);
        if let Ok(Ok(Reply::Pong(p))) =
            timeout(CLOCK_PING_TIMEOUT, shared.round_trip(&sess, id, text)).await
        {
            shared.measure(&sess, t0, &p);
        }
    }
}
