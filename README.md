# pulsight (Rust)

Official Rust client for the [Pulsight](https://pulsight.xyz)
[Solana Data API](https://pulsight.xyz/solana-data-api) and
[Datastream](https://pulsight.xyz/solana-datastream): wallet PnL and leaderboards, tokens,
candles, swaps and backtests, plus the live WebSocket stream.

📦 **[crates.io/crates/pulsight](https://crates.io/crates/pulsight)** — `cargo add pulsight`

## How generation works

Unlike the Go/Python SDKs, the Rust core is generated **at compile time** by
the `progenitor::generate_api!("spec/public.json")` macro in `src/lib.rs` —
there is no committed `generated/` directory and no separate generate step.
`cargo build` reads the committed spec and emits the `generated::Client`
in-memory.

The spec lives **inside the crate** at `spec/public.json` (a copy of the
canonical `sdks/openapi/public.json`, kept in sync by `make sdk-public-spec`).
Keeping it in-crate is what lets a standalone `pulsight-xyz/pulsight-rust`
checkout build and `cargo publish` succeed — the macro path resolves against
`CARGO_MANIFEST_DIR`, and crates.io only packages files under the crate root.

```sh
make sdk-rust      # = cargo build in sdks/rust (regenerates the spec first)
# or:
cd sdks/rust && cargo build
```

The handwritten ergonomic layer (`src/errors.rs`, the `new*` constructors in
`src/lib.rs`) adds api-token auth and typed errors; it never touches the
generated core.

## Usage

```rust
let client = pulsight::new("pk_live_…")?;          // api token from settings UI
let resp = client.get_traders().send().await?;      // generated operation (operationId getTraders)
// progenitor decodes 2xx; for raw responses, map non-2xx with
// pulsight::map_response(resp).await? and read pulsight::credits_remaining(headers).
```

## Error mapping (`pulsight::Error`)

| HTTP | Variant |
|---|---|
| 402 `CREDIT_EXHAUSTED` | `Error::CreditExhausted { pool }` |
| 429 | `Error::RateLimited { retry_after }` |
| 403 (missing scope) | `Error::MissingScope { message }` |
| other non-2xx | `Error::Api { status, body }` |
| transport | `Error::Transport(reqwest::Error)` |

## Datastream

`pulsight::stream` reads the live ledger from `wss://stream.pulsight.xyz/` with an api token that
carries the `stream:read` scope. It is the default `stream` feature; `default-features = false`
leaves the REST client as it is, without Tokio or the WebSocket stack. It runs on Tokio: call
`dial` inside a Tokio runtime, and the stream's tasks run on it. Every method takes `&self`, so one
task can read while others join and leave.

```rust
use pulsight::stream::{dial, Error, Message, Options, Payload};

async fn follow(token: &str, mint: &str) -> Result<(), Error> {
    let stream = dial(token, Options::default().timing(true)).await?; // .url(..), .buffer(..)
    for r in stream.join([format!("trades.mint.{mint}"), format!("price.mint.{mint}")]).await? {
        if let Some(refusal) = &r.refusal {
            println!("{} refused: {} {}", r.room, refusal.code, refusal.message);
        }
    }
    loop {
        match stream.next().await? {
            Message::Event(e) => {
                if let Some(Payload::Trade(t)) = &e.data {
                    println!("{} {} {} {}", e.room, t.signature, t.kind, t.qty);
                }
                // a kind this SDK does not know, or a payload that did not decode:
                // e.data is None, e.decode_error says why, e.raw holds it
            }
            Message::Gap(_gap) => {}            // lost upstream between gap.last and gap.next
            Message::Disconnected(_d) => {}     // the rooms are stale until the Reconnected
            Message::Reconnected(_r) => {}      // r.rooms says which rooms came back
            _ => {}
        }
    }
}
```

`stream.messages()` is the same sequence as a `futures::Stream`, ending with the error that ended
the stream.

**Transport.** The token travels in the upgrade's `Authorization` header, never in the URL, a log
line, an error or a `Debug` output: the SDK writes the upgrade request itself, so the WebSocket
library's handshake trace never sees it. `dial` refuses an empty token, or one holding anything
but visible ASCII (a space, a control character, a non-ASCII byte), with `Error::Transport` before
it connects. TLS is the REST client's: rustls with the process's default crypto provider when one
is installed, else aws-lc-rs, and the platform's certificate verifier; the SDK never installs a
provider for the process. The stream offers no compression, since `tokio-tungstenite` has no
permessage-deflate: `welcome().compression` is `none` and every message arrives uncompressed.
Metering counts uncompressed bytes either way, so the price is the same and only the bandwidth
differs. The server pings and the stream answers. The stream connects directly, reading no proxy
from the environment, and follows no redirect: an upgrade answered with a 3xx ends `dial` with
that status, so no other origin ever receives the token.

**Cancellation.** Every method returns a future the caller may drop or bound with
`tokio::time::timeout`. Dropping a `next()` leaves the stream open with its messages buffered, and
a join dropped before its answer still holds the rooms the server joins. Dropping the `Stream`
closes it.

**Reconnects.** A restart (`1001`, or `1012` from a proxy), an internal error (`1011`), capacity
(`1013`), a bad gateway (`1014`), a slow-consumer close (`4008`), a missed ping (`4011`), a close
frame without a status (`1005`), a dropped
connection, or an HTTP 429 or 5xx answer to the upgrade: the stream reconnects with jittered
backoff from 1 s up to 30 s, at least 5 s after a `1012`, `1013`, `1014` or 429, as many times as
it takes, and rejoins the rooms it held. Each reconnect names the connection it follows, the last
welcome's `connection_id`, in the URL's `replaces` parameter, and the server admits it in that
connection's place, even one it has not yet noticed is gone. Against a server that ignores the
parameter a dropped connection counts until its pings time it out, so after a drop a `STREAM_LIMIT`
refusal is retried, at least 5 s apart, until the welcome's `ping_interval_ms` plus the 60 s ping
timeout has passed. `tokio-tungstenite` carries no close code it does not recognise, `1014`
included: it replaces the code with `1002` and the reason `Protocol violation`. The stream treats
exactly that close as a code the transport could not carry and reconnects after at least 5 s, as
after a `1012` to `1014`, reporting the close as it arrived, status `1002` with that reason and an
error text saying the transport replaced a code it does not recognise; a `1002` with any other
reason ends the stream. A `Disconnected` reports the drop as it happens, naming its `cause`, after
every message the dropped connection delivered; what follows it is the `Reconnected` that ends the
outage, with the same `cause`, the attempts it took and each room's outcome, or the error that ends
the stream. An outage is one such pair however many attempts it takes, and a close that ends the
stream is reported by its error alone. Between the two nothing flows, so whatever the caller
derived from its rooms is stale. Events sent between the two connections are lost: a client that
needs every event compares each room's `from` in `Reconnected` with the last position it received
and backfills the events between them from the REST read the room's channel names in the contract
(`backfill:` in `sdks/asyncapi/datastream.yaml`), removing duplicates by `data.key`. `dial` itself
makes one attempt: a refused upgrade returns `Error::Handshake`, a connection that ends before the
welcome `Error::Close`, and one the server does not welcome within 30 s `Error::Transport`.

**Liveness.** Every 15 s the stream sends the contract's `ping` on its connection. If nothing at
all has arrived in the 10 s after one, neither its `pong` nor any other message, the connection is
dead: the stream closes it and treats it as a dropped connection, so a `Disconnected` whose
`cause` has status `1006` and says no message arrived for that long comes first, then the
reconnect above. Any message proves the connection alive, so a stream whose `pong` waits behind its
events stays up, and a check that runs late first lets the messages already waiting through. No
option changes the two durations.

**Gaps.** A `Gap` reports events the server lost upstream; the SDK delivers it and never fills it.

**Fatal closes.** Any other close ends the stream: `next()` returns the messages still buffered,
then `Error::Close`, a `CloseError` whose `code` names it (`MISSING_SCOPE`, `CREDIT_EXHAUSTED`,
`STREAM_LIMIT`, `EGRESS_LIMIT`, …), and returns it again on every later call. `REPLACED` (`4013`)
means another stream of the account named this one in `replaces`; it ends the stream so that two
streams naming each other never take turns. For the codes REST shares, `rest_error()` and the
error's `source()` are the REST client's `Error::MissingScope`, `Error::CreditExhausted` or
`Error::RateLimited`. `pulsight::Error` itself does not change, so a caller who wants one error
type for the two wraps them in its own. Any other HTTP status answering the
upgrade ends `dial` or the stream with `Error::Handshake` carrying its `status`; for a 401 or 403
whose body is the API's error, its `rest_error()` is the REST client's error for that answer
(`MissingScope` for a 403, `Api` for a 401). `close()` ends the stream, and `next`, `join` and
`leave` then return `Error::Closed`. A join the server refuses as a whole returns
`Error::Request`, and one the connection drops before the server answers `Error::Disconnected`
whose `rooms` holds the outcomes answered before the drop.

**Limits.** `join` splits its rooms by the welcome's `max_rooms_per_message` and
`max_client_message_bytes`, and paces messages under `client_messages_per_second`; `welcome()`
returns the limits in force. The stream reads every message as it arrives into a buffer of at most
`Options::buffer` messages, 4096 by default: a caller that falls further behind ends the stream
with `Error::BufferOverflow`, never a silent drop. A `Disconnected` never counts against it. A
message over 16 MiB ends the stream with a `CloseError` of status `1009` naming its size and the
bound: the read stops at the bound, and a reconnect would only meet the same message.

**Numbers and nulls.** Every `LedgerId`, `RawAmount` and integer the contract marks `format:
uint64` is a `u64`, every one it marks `format: int64` an `i64`, `qty` an `i128`, and a
`CurveAmount`, which the wire carries as a decimal string, a `u128` that serializes back to that
string. Every other integer takes the narrowest type the contract's bounds allow: `u8` for
`decimals`, which it bounds to 255 (255 when unknown), `u64` for one with only a minimum of 0, and
`i64` for one it leaves unbounded. A figure the contract allows to be null is an `Option`, `None`
when null, never 0 (a `Money` is two `Option<i64>`). A payload missing a required field or holding
a value of the wrong type (a boolean where an integer goes, a number past a double) is an `Event`
whose `data` is `None` and whose `decode_error` names the field; `raw` holds each event's payload
exactly as the server wrote it, an event of a kind the SDK does not know has `data` `None` and no
error, and a message type it does not know is a `Message::Unknown` holding the frame. Every message
the server sends serializes back to the server's JSON.

**Clock.** Opened with `timing`, the stream sends a burst of pings when each connection opens, and
`clock_offset()` returns the server's clock against this host's (`offset_us`) from those and the
liveness pings: the shortest round trip on the current connection, with half that round trip as
its `uncertainty`; `None` before the first sample.

**Tests.** `make sdk-rust-test` runs clippy and the tests with and without the `stream` feature,
and `make sdk-rust-e2e` runs `examples/stream_e2e.rs` against the gateway (`sdks/README.md`). That
example is the harness's client, not an example of the API, so `Cargo.toml` excludes it from the
published crate.

## Spec normalization (why the build is green)

progenitor is stricter than the other generators, so the swaggo-emitted spec is
run through `sdks/scripts/normalize-public-spec.py` (by `make sdk-public-spec` and
in CI) before generation:

- **operationIds** — progenitor requires one on every operation (`missing
  operation ID` otherwise); swaggo emits none. The normalizer injects a
  deterministic id from method+path, which also gives Go/Python/JS stable,
  readable method names instead of per-generator synthesized ones.
- **duplicate enum values** — swaggo emits a value twice when two Go consts alias
  it (`VenueID` had `solana` twice), so progenitor emits a duplicate variant
  (`E0428`). The normalizer drops the duplicate.

Version pinning matters: **progenitor `0.14`** (0.8 mis-generated `.to_string()`
on array query params like `/api/mints?dex=`), and because progenitor-client 0.14
pulls **reqwest `0.13`**, this crate's `reqwest` must stay on 0.13 too — a skew
pulls two reqwests and won't compile (see the `Cargo.toml` note; `rustls-tls`
became `rustls` in reqwest 0.13).

## If progenitor chokes

If a future spec change hits a schema progenitor still can't model (per
an accepted risk), fall back to `openapi-generator`
(rust-reqwest) into a `generated/` dir and point `lib.rs` at it instead of the
macro:

```sh
openapi-generator generate -i sdks/openapi/public.json -g rust \
  -o sdks/rust/generated --additional-properties=library=reqwest,packageName=pulsight_api
```
