use std::collections::BTreeMap;
use std::fmt;

use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize, Serializer};

/// A ledger id: an internal join key derived from the address beside it, 0 when the address is
/// unknown.
pub type LedgerId = u64;

/// An amount in a token's raw units, no decimals applied.
pub type RawAmount = u64;

/// A slot.
pub type Slot = u64;

/// A transaction's index in its block.
pub type TxIndex = u64;

pub(crate) fn nullable<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d)
}

pub(crate) fn present<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(d).map(Some)
}

/// A figure in both currencies, stamped at execution: SOL in lamports and USD in micro-USD.
/// Each is `None` where the figure could not be priced in that currency, which is never the same
/// as 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Money {
    /// The figure in lamports.
    #[serde(deserialize_with = "nullable")]
    pub sol: Option<i64>,
    /// The figure in micro-USD.
    #[serde(deserialize_with = "nullable")]
    pub usd: Option<i64>,
}

/// A curve quantity held whole: a decimal string of digits on the wire, in the curve measure's
/// unit (a token's raw units, or a Q64.64 sqrt price), that can exceed 2^64.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CurveAmount(pub u128);

impl CurveAmount {
    /// The quantity.
    pub fn get(self) -> u128 {
        self.0
    }
}

impl fmt::Display for CurveAmount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Serialize for CurveAmount {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for CurveAmount {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Digits;

        impl Visitor<'_> for Digits {
            type Value = CurveAmount;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a curve amount, a decimal string of digits")
            }

            fn visit_str<E: de::Error>(self, s: &str) -> Result<CurveAmount, E> {
                if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(E::invalid_value(de::Unexpected::Str(s), &self));
                }
                s.parse::<u128>().map(CurveAmount).map_err(|_| {
                    E::invalid_value(de::Unexpected::Str(s), &"a curve amount below 2^128")
                })
            }
        }

        d.deserialize_str(Digits)
    }
}

/// A chain position: a slot and a transaction's index in its block. Positions order by slot,
/// then by index.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Position {
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in the slot's block.
    pub tx_index: TxIndex,
}

/// The `t` object every event carries on a stream opened with timing. Each figure is microseconds
/// since the Unix epoch on the server's clock.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Timing {
    /// When the ledger received the transaction the event reports; `None` when the ledger did not
    /// stamp it.
    #[serde(deserialize_with = "nullable")]
    pub ingest_us: Option<i64>,
    /// The uncertainty of `ingest_us`'s conversion to the server's clock; `None` when the server
    /// holds no measurement, and `ingest_us` is then on the ledger's clock.
    #[serde(deserialize_with = "nullable")]
    pub ingest_err_us: Option<u64>,
    /// When the server encoded the message.
    pub fanout_us: i64,
}

/// One pool a trade crossed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Hop {
    /// The pool's ledger id.
    pub pool_id: LedgerId,
    /// The ledger id of the token that went in.
    pub mint_in_id: LedgerId,
    /// The ledger id of the token that came out.
    pub mint_out_id: LedgerId,
}

/// What a transaction's payer paid, repeated on each of the payer's trade rows in the
/// transaction: never sum it across rows.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Costs {
    /// The payer.
    pub payer: String,
    /// The base fee.
    pub base_fee: Money,
    /// The priority fee.
    pub priority_fee: Money,
    /// The tip to a block-landing service.
    pub tip: Money,
    /// The block-landing service the tip went to, empty when none.
    pub tip_service: String,
    /// The venues' fees.
    pub dex_fee: Money,
    /// Cashback paid on top of the trade.
    pub cashback_on_top: Money,
    /// The trading platform's fee.
    pub platform_fee: Money,
    /// The trading platform the platform fee went to, empty when none.
    pub platform: String,
    /// The top-up.
    pub topup: Money,
    /// Rent paid.
    pub rent_paid: Money,
    /// Rent refunded.
    pub rent_refunded: Money,
}

/// The arbitrage a trade row books.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Arb {
    /// `cycle`, `exotic_cycle` or `partial`.
    pub kind: String,
    /// What the trader took home.
    pub take_home: Money,
    /// The funding.
    pub funding: Money,
    /// The gross.
    pub gross: Money,
    /// The notional.
    pub notional: Money,
    /// Whether the arbitrage was priced.
    pub priced: bool,
    /// The pools the arbitrage crossed.
    pub pools: i64,
    /// The program the transaction is booked to, `None` when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    /// The compute units the whole transaction consumed, `None` when the frame does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_units: Option<u32>,
}

/// One trader's net change in one token in one transaction (kind `trade`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Trade {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The trader.
    pub trader: String,
    /// How the row is attributed to the trader.
    pub attribution: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The token's decimals, 255 when unknown.
    pub decimals: u8,
    /// `buy`, `sell`, `wash`, `arb` or `convert`.
    pub kind: String,
    /// The signed change in the token, in raw units; it can exceed 64 bits.
    pub qty: i128,
    /// The value traded.
    pub value: Money,
    /// The SOL price in USD at execution.
    pub sol_usd: f64,
    /// Where the value came from.
    pub v_source: String,
    /// Where the price came from.
    pub price_source: String,
    /// The price's age, in milliseconds.
    pub price_age_ms: i64,
    /// The token on the other side of the trade.
    #[serde(deserialize_with = "nullable")]
    pub counter_mint: Option<String>,
    /// That token's ledger id.
    pub counter_mint_id: LedgerId,
    /// The amount of that token, in raw units.
    pub counter_amount: RawAmount,
    /// The token the cost basis was carried from.
    #[serde(deserialize_with = "nullable")]
    pub carry_from_mint: Option<String>,
    /// That token's ledger id.
    pub carry_from_mint_id: LedgerId,
    /// The trade's primary pool.
    #[serde(deserialize_with = "nullable")]
    pub primary_pool: Option<String>,
    /// That pool's ledger id.
    pub primary_pool_id: LedgerId,
    /// The pools the trade crossed.
    pub route: Vec<Hop>,
    /// What the transaction's payer paid.
    #[serde(deserialize_with = "nullable")]
    pub costs: Option<Costs>,
    /// Whether the row is an arbitrage.
    pub is_arb: bool,
    /// The arbitrage the row books.
    #[serde(deserialize_with = "nullable")]
    pub arb: Option<Arb>,
    /// The realized PnL.
    #[serde(deserialize_with = "nullable")]
    pub realized: Option<Money>,
    /// The cashback accrued.
    pub cashback_accrued: Money,
    /// The fees.
    pub fees: Money,
    /// The trader's SOL balance after the transaction, in lamports.
    pub sol_post_lamports: RawAmount,
    /// The trader's wrapped SOL balance after the transaction, in lamports.
    pub wsol_post_lamports: RawAmount,
    /// The row's flags.
    pub flags: i64,
}

/// One swap leg on one pool (kind `leg`). Amounts and reserves are raw units; prices are per raw
/// unit, `None` where unpriced.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Leg {
    /// The leg's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The pool.
    #[serde(deserialize_with = "nullable")]
    pub pool: Option<String>,
    /// The pool's ledger id.
    pub pool_id: LedgerId,
    /// The venue.
    pub dex: String,
    /// The trader.
    pub trader: String,
    /// How the leg is attributed to the trader.
    pub attribution: String,
    /// Whether the leg bought the token.
    pub is_buy: bool,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// That token's ledger id.
    pub quote_mint_id: LedgerId,
    /// The token amount.
    pub base_amount: RawAmount,
    /// The quote amount.
    pub quote_amount: RawAmount,
    /// The token reserve before the leg.
    pub base_reserve_pre: RawAmount,
    /// The quote reserve before the leg.
    pub quote_reserve_pre: RawAmount,
    /// The token reserve after the leg.
    pub base_reserve_post: RawAmount,
    /// The quote reserve after the leg.
    pub quote_reserve_post: RawAmount,
    /// The price in the quote token.
    #[serde(deserialize_with = "nullable")]
    pub price_quote: Option<f64>,
    /// The price in SOL.
    #[serde(deserialize_with = "nullable")]
    pub price_sol: Option<f64>,
    /// The price in USD.
    #[serde(deserialize_with = "nullable")]
    pub price_usd: Option<f64>,
    /// Where the price came from.
    pub price_source: String,
    /// The value traded.
    pub value: Money,
    /// The pool's depth.
    pub depth: Money,
    /// The venue's fee, in raw units.
    pub venue_fee: RawAmount,
    /// The ledger id of the venue fee's token.
    pub venue_fee_mint_id: LedgerId,
    /// The pool's swap fee, in basis points.
    pub swap_fee_bps: i64,
    /// The leg's flags.
    pub flags: i64,
}

/// A position fold step of one wallet in one token (kind `pnl`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Pnl {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The wallet.
    pub trader: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The position's version.
    pub version: u64,
    /// The realized PnL.
    pub realized: Money,
    /// The change in cost basis.
    pub basis_delta: Money,
    /// The token the cost basis was carried to.
    #[serde(deserialize_with = "nullable")]
    pub carry_to_mint: Option<String>,
    /// That token's ledger id.
    pub carry_to_mint_id: LedgerId,
    /// The cost basis carried.
    pub carry_basis: Money,
    /// Whether the cost is unknown.
    pub unknown_cost: bool,
    /// Whether the wallet sold more than it held.
    pub oversold: bool,
    /// Whether the wallet sold without a buy.
    pub without_buy: bool,
}

/// A token movement between owners, a mint or a burn (kind `transfer`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Transfer {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The transfer's ordinal in the transaction.
    pub ordinal: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// `transfer`, `mint` or `burn`.
    pub kind: String,
    /// The owner the tokens left.
    #[serde(deserialize_with = "nullable")]
    pub from_owner: Option<String>,
    /// The owner the tokens reached.
    #[serde(deserialize_with = "nullable")]
    pub to_owner: Option<String>,
    /// The token account the tokens left.
    #[serde(deserialize_with = "nullable")]
    pub from_account: Option<String>,
    /// The token account the tokens reached.
    #[serde(deserialize_with = "nullable")]
    pub to_account: Option<String>,
    /// The amount, in raw units.
    pub amount: RawAmount,
    /// Whether both sides have the same owner.
    pub same_owner: bool,
}

/// A deposit, withdrawal or LP burn on a pool (kind `liquidity`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Liquidity {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The pool.
    pub pool: String,
    /// The pool's ledger id.
    pub pool_id: LedgerId,
    /// The venue.
    pub dex: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// That token's ledger id.
    pub quote_mint_id: LedgerId,
    /// The signer.
    pub signer: String,
    /// `add`, `remove` or `burn`.
    pub op: String,
    /// The token amount.
    pub base_amount: RawAmount,
    /// The quote amount.
    pub quote_amount: RawAmount,
    /// The LP token.
    #[serde(deserialize_with = "nullable")]
    pub lp_mint: Option<String>,
    /// The LP amount.
    pub lp_amount: RawAmount,
    /// The value moved.
    pub value: Money,
    /// The row's flags.
    pub flags: i64,
}

/// A burn, an authority change, a freeze, a thaw or a mint of a token (kind `safety`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Safety {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// `burn`, `lp_burn`, `authority_change`, `freeze`, `thaw` or `mint`.
    pub kind: String,
    /// The authority changed.
    #[serde(deserialize_with = "nullable")]
    pub authority_type: Option<String>,
    /// The new authority.
    #[serde(deserialize_with = "nullable")]
    pub new_authority: Option<String>,
    /// The account.
    #[serde(deserialize_with = "nullable")]
    pub account: Option<String>,
    /// The amount, in raw units.
    pub amount: RawAmount,
    /// The signer.
    #[serde(deserialize_with = "nullable")]
    pub signer: Option<String>,
}

/// One phase of a launch pool. Each point is set only for the mode that names it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct LaunchPhase {
    /// `open`, `price_target` or `time`.
    pub mode: String,
    /// The price increase the phase targets, in basis points.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub target_increase_bps: Option<i64>,
    /// When swaps open.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub swap_point: Option<i64>,
    /// When adding liquidity opens.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub add_liquidity_point: Option<i64>,
    /// When removing liquidity opens.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub remove_liquidity_point: Option<i64>,
}

/// A launch pool's terms.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PoolLaunch {
    /// The initial sqrt price, Q64.64.
    pub initial_sqrt_price: CurveAmount,
    /// `slot` or `timestamp`.
    pub activation_type: String,
    /// When the pool activates, in the activation type's unit.
    pub activation_point: i64,
    /// The phases.
    pub phases: Vec<LaunchPhase>,
    /// The wallet allowed to swap, if any.
    #[serde(deserialize_with = "nullable")]
    pub whitelisted_swap: Option<String>,
    /// The wallet allowed to add liquidity, if any.
    #[serde(deserialize_with = "nullable")]
    pub whitelisted_add_liquidity: Option<String>,
    /// The wallet allowed to remove liquidity, if any.
    #[serde(deserialize_with = "nullable")]
    pub whitelisted_remove_liquidity: Option<String>,
}

/// A pool's creation (kind `pool_created`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PoolCreated {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The token's decimals, 255 when unknown.
    pub decimals: u8,
    /// The token's program.
    #[serde(deserialize_with = "nullable")]
    pub token_program: Option<String>,
    /// The pool.
    pub pool: String,
    /// The pool's ledger id.
    pub pool_id: LedgerId,
    /// The venue.
    pub dex: String,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// That token's ledger id.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint_id: Option<LedgerId>,
    /// The initial token reserve.
    #[serde(deserialize_with = "nullable")]
    pub initial_base: Option<RawAmount>,
    /// The initial quote reserve.
    #[serde(deserialize_with = "nullable")]
    pub initial_quote: Option<RawAmount>,
    /// The creator.
    #[serde(deserialize_with = "nullable")]
    pub creator: Option<String>,
    /// Whether the transaction also created the token.
    pub mint_created: bool,
    /// `static`, `dynamic` or `launch`.
    #[serde(deserialize_with = "nullable")]
    pub pool_type: Option<String>,
    /// A launch pool's terms.
    #[serde(deserialize_with = "nullable")]
    pub launch: Option<PoolLaunch>,
}

/// A token's move from its launch pool to its AMM pool (kind `graduation`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Graduation {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The launch pool.
    #[serde(deserialize_with = "nullable")]
    pub from_pool: Option<String>,
    /// The launch pool's ledger id.
    pub from_pool_id: LedgerId,
    /// The launch venue.
    pub from_dex: String,
    /// The AMM pool.
    pub to_pool: String,
    /// The AMM pool's ledger id.
    pub to_pool_id: LedgerId,
    /// The AMM venue.
    pub to_dex: String,
}

/// A launch curve's progress (kind `curve`). `done` and `target` are `None` when the curve's
/// measure cannot be read; `progress_pct` is `None` when unknown.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Curve {
    /// The row's key.
    pub key: String,
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The transaction's signature.
    pub signature: String,
    /// The token.
    pub mint: String,
    /// The token's ledger id.
    pub mint_id: LedgerId,
    /// The curve's pool.
    pub pool: String,
    /// The pool's ledger id.
    pub pool_id: LedgerId,
    /// The venue.
    pub dex: String,
    /// The curve's config.
    #[serde(deserialize_with = "nullable")]
    pub config: Option<String>,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// That token's ledger id.
    pub quote_mint_id: LedgerId,
    /// `base_sold`, `quote_reserve` or `price_target`.
    pub measure: String,
    /// How far the curve has come, in the measure's unit.
    #[serde(deserialize_with = "nullable")]
    pub done: Option<CurveAmount>,
    /// Where the curve completes, in the measure's unit.
    #[serde(deserialize_with = "nullable")]
    pub target: Option<CurveAmount>,
    /// The progress, in percent.
    #[serde(deserialize_with = "nullable")]
    pub progress_pct: Option<f64>,
    /// Whether the curve is complete.
    pub complete: bool,
    /// The quote reserve, in raw units.
    #[serde(deserialize_with = "nullable")]
    pub quote_reserve: Option<RawAmount>,
    /// The quote reserve's value.
    #[serde(deserialize_with = "nullable")]
    pub quote_reserve_value: Option<Money>,
    /// The value at which the curve completes.
    #[serde(deserialize_with = "nullable")]
    pub target_value: Option<Money>,
    /// The price increase a price-target curve aims for, in basis points.
    #[serde(deserialize_with = "nullable")]
    pub target_increase_bps: Option<i64>,
    /// The venue the token graduates to.
    #[serde(deserialize_with = "nullable")]
    pub to_dex: Option<String>,
}

/// A curve crossing the progress threshold its room names (kind `curve_cross`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CurveCross {
    /// The curve.
    #[serde(flatten)]
    pub curve: Curve,
    /// The threshold crossed, in percent.
    pub threshold_pct: i64,
}

/// A token's or a pool's price (kind `price`), per raw unit, `None` where unpriced.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Price {
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The token.
    pub mint: String,
    /// The pool.
    pub pool: String,
    /// The venue.
    pub dex: String,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// `reference` or `pool`.
    pub basis: String,
    /// The price in the quote token.
    #[serde(deserialize_with = "nullable")]
    pub price_quote: Option<f64>,
    /// The price in SOL.
    #[serde(deserialize_with = "nullable")]
    pub price_sol: Option<f64>,
    /// The price in USD.
    #[serde(deserialize_with = "nullable")]
    pub price_usd: Option<f64>,
}

/// A pool's state after its latest swap (kind `pool_update`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PoolUpdate {
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The pool.
    pub pool: String,
    /// The venue.
    pub dex: String,
    /// The token.
    pub mint: String,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// The token reserve.
    pub base_reserve: RawAmount,
    /// The quote reserve.
    pub quote_reserve: RawAmount,
    /// The pool's depth.
    pub depth: Money,
    /// The price in the quote token.
    #[serde(deserialize_with = "nullable")]
    pub price_quote: Option<f64>,
    /// The price in SOL.
    #[serde(deserialize_with = "nullable")]
    pub price_sol: Option<f64>,
    /// The price in USD.
    #[serde(deserialize_with = "nullable")]
    pub price_usd: Option<f64>,
    /// The pool's swap fee, in basis points.
    pub swap_fee_bps: i64,
}

/// A token's price, market cap and liquidity in whole units (kind `token_update`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TokenUpdate {
    /// The slot.
    pub slot: Slot,
    /// The transaction's index in its block.
    pub tx_index: TxIndex,
    /// The instruction's index in the transaction.
    pub ix_index: i64,
    /// The block time, in milliseconds since the Unix epoch.
    pub ts_ms: i64,
    /// The token.
    pub mint: String,
    /// The pool the update comes from.
    pub pool: String,
    /// The token's reference pool.
    #[serde(deserialize_with = "nullable")]
    pub reference_pool: Option<String>,
    /// The price in SOL.
    #[serde(deserialize_with = "nullable")]
    pub price_sol: Option<f64>,
    /// The price in USD.
    #[serde(deserialize_with = "nullable")]
    pub price_usd: Option<f64>,
    /// The market cap in SOL.
    #[serde(deserialize_with = "nullable")]
    pub market_cap_sol: Option<f64>,
    /// The market cap in USD.
    #[serde(deserialize_with = "nullable")]
    pub market_cap_usd: Option<f64>,
    /// The liquidity in SOL.
    #[serde(deserialize_with = "nullable")]
    pub liquidity_sol: Option<f64>,
    /// The liquidity in USD.
    #[serde(deserialize_with = "nullable")]
    pub liquidity_usd: Option<f64>,
}

/// One OHLCV bar (kind `candle`). `tx_index` is `None` when the bar ends on a whole slot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Candle {
    /// The token.
    pub mint: String,
    /// The pool, `None` for the token's own market.
    #[serde(deserialize_with = "nullable")]
    pub pool: Option<String>,
    /// The timeframe.
    pub tf: String,
    /// `native`, `sol` or `usd`.
    pub quote: String,
    /// Whether the bar is closed.
    pub closed: bool,
    /// The bar's start, in seconds since the Unix epoch.
    pub time: i64,
    /// The open.
    pub open: f64,
    /// The high.
    pub high: f64,
    /// The low.
    pub low: f64,
    /// The close.
    pub close: f64,
    /// The buy volume, in lamports.
    pub buy_volume_sol: i64,
    /// The sell volume, in lamports.
    pub sell_volume_sol: i64,
    /// The volume, in lamports.
    pub volume_sol: i64,
    /// The buy volume, in micro-USD.
    pub buy_volume_usd: i64,
    /// The sell volume, in micro-USD.
    pub sell_volume_usd: i64,
    /// The volume, in micro-USD.
    pub volume_usd: i64,
    /// The token reserve.
    pub base_reserve: RawAmount,
    /// The quote reserve.
    pub quote_reserve: RawAmount,
    /// The depth, in lamports.
    pub depth_sol: i64,
    /// The depth, in micro-USD.
    pub depth_usd: i64,
    /// The swaps in the bar.
    pub swap_count: i64,
    /// The slot the bar ends on.
    pub slot: Slot,
    /// The transaction index the bar ends on.
    #[serde(deserialize_with = "nullable")]
    pub tx_index: Option<i64>,
}

/// One window of a token's statistics, money in lamports and micro-USD, each figure `None` where
/// unmeasured.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct MintWindow {
    /// The volume, in lamports.
    #[serde(default)]
    pub volume_sol: Option<i64>,
    /// The buy volume, in lamports.
    #[serde(default)]
    pub buy_volume_sol: Option<i64>,
    /// The sell volume, in lamports.
    #[serde(default)]
    pub sell_volume_sol: Option<i64>,
    /// The net buy, in lamports.
    #[serde(default)]
    pub net_buy_sol: Option<i64>,
    /// The price change, in percent.
    #[serde(default)]
    pub price_change_pct: Option<f64>,
    /// The swaps.
    #[serde(default)]
    pub swap_count: Option<i64>,
    /// The pool's SOL.
    #[serde(default)]
    pub pool_sol: Option<i64>,
    /// The buys.
    #[serde(default)]
    pub buy_swap_count: Option<i64>,
    /// The sells.
    #[serde(default)]
    pub sell_swap_count: Option<i64>,
    /// The fees, in lamports.
    #[serde(default)]
    pub total_fees_sol: Option<i64>,
    /// The volume, in micro-USD.
    #[serde(default)]
    pub volume_usd: Option<i64>,
    /// The buy volume, in micro-USD.
    #[serde(default)]
    pub buy_volume_usd: Option<i64>,
    /// The sell volume, in micro-USD.
    #[serde(default)]
    pub sell_volume_usd: Option<i64>,
    /// The net buy, in micro-USD.
    #[serde(default)]
    pub net_buy_usd: Option<i64>,
    /// The pool's value, in micro-USD.
    #[serde(default)]
    pub pool_usd: Option<i64>,
    /// The fees, in micro-USD.
    #[serde(default)]
    pub total_fees_usd: Option<i64>,
}

/// A token's lifetime totals.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct MintLifetime {
    /// The swaps.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub swap_count: Option<i64>,
    /// The buys.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub buy_swap_count: Option<i64>,
    /// The sells.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub sell_swap_count: Option<i64>,
    /// The volume, in lamports.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub volume_sol: Option<i64>,
    /// The volume, in micro-USD.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub volume_usd: Option<i64>,
    /// The first trade, in milliseconds since the Unix epoch.
    #[serde(default)]
    pub first_trade_ms: Option<i64>,
    /// The last trade, in milliseconds since the Unix epoch.
    #[serde(default)]
    pub last_trade_ms: Option<i64>,
}

/// A token's statistics by window (kind `mint_stats`), keyed by window: `1m`, `5m`, `30m`, `1h`,
/// `6h`, `12h` and `24h`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct MintStats {
    /// The token.
    pub mint: String,
    /// When the statistics were computed, as the server's RFC 3339 text.
    pub as_of: String,
    /// The statistics by window.
    pub stats: BTreeMap<String, MintWindow>,
    /// The lifetime fees, in lamports.
    #[serde(default)]
    pub total_fees_lifetime_sol: Option<i64>,
    /// The lifetime fees, in micro-USD.
    #[serde(default)]
    pub total_fees_lifetime_usd: Option<i64>,
    /// The lifetime transactions.
    #[serde(default)]
    pub total_tx_count_lifetime: Option<i64>,
    /// The lifetime totals.
    pub lifetime: MintLifetime,
    /// The slot of the newest event the statistics include.
    pub slot: Slot,
    /// The transaction index of that event.
    #[serde(deserialize_with = "nullable")]
    pub tx_index: Option<i64>,
}

/// The traded volume of one window, in lamports and micro-USD.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct VolumeWindow {
    /// The volume, in lamports.
    pub volume_sol: i64,
    /// The buy volume, in lamports.
    pub buy_volume_sol: i64,
    /// The sell volume, in lamports.
    pub sell_volume_sol: i64,
    /// The volume, in micro-USD.
    pub volume_usd: i64,
    /// The buy volume, in micro-USD.
    pub buy_volume_usd: i64,
    /// The sell volume, in micro-USD.
    pub sell_volume_usd: i64,
    /// The swaps.
    pub swap_count: i64,
}

/// One window of a pool's statistics.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PoolWindow {
    /// The window's volume.
    #[serde(flatten)]
    pub volume: VolumeWindow,
    /// The price change, in percent.
    #[serde(default)]
    pub price_change_pct: Option<f64>,
    /// The depth, in lamports.
    #[serde(default)]
    pub depth_sol: Option<i64>,
    /// The depth, in micro-USD.
    #[serde(default)]
    pub depth_usd: Option<i64>,
}

/// A pool's statistics by window (kind `pool_stats`), keyed as [`MintStats::stats`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PoolStats {
    /// The pool.
    pub pool: String,
    /// The token.
    pub mint: String,
    /// The pool's quote token.
    #[serde(deserialize_with = "nullable")]
    pub quote_mint: Option<String>,
    /// When the statistics were computed, as the server's RFC 3339 text.
    pub as_of: String,
    /// The statistics by window.
    pub stats: BTreeMap<String, PoolWindow>,
    /// The lifetime totals.
    pub lifetime: VolumeWindow,
    /// The slot of the newest event the statistics include.
    pub slot: Slot,
    /// The transaction index of that event.
    #[serde(deserialize_with = "nullable")]
    pub tx_index: Option<i64>,
}

/// A token's or a pool's volume by window (kind `volume`): exactly one of `mint` and `pool` is
/// set, as the room names it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Volume {
    /// The token.
    #[serde(default)]
    pub mint: Option<String>,
    /// The pool.
    #[serde(default)]
    pub pool: Option<String>,
    /// When the volume was computed, as the server's RFC 3339 text.
    pub as_of: String,
    /// The volume by window.
    pub windows: BTreeMap<String, VolumeWindow>,
    /// The slot of the newest event the volume includes.
    pub slot: Slot,
    /// The transaction index of that event.
    #[serde(deserialize_with = "nullable")]
    pub tx_index: Option<i64>,
}

macro_rules! kinds {
    ($($variant:ident($ty:ident) = $name:literal),+ $(,)?) => {
        /// The shape of an event's data.
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum Kind {
            $(
                #[doc = concat!("`", $name, "`.")]
                $variant,
            )+
            /// A kind the SDK does not know, its data delivered raw.
            Unknown(String),
        }

        impl Kind {
            /// The kind's name on the wire.
            pub fn as_str(&self) -> &str {
                match self {
                    $(Kind::$variant => $name,)+
                    Kind::Unknown(name) => name,
                }
            }

            pub(crate) fn from_name(name: &str) -> Kind {
                match name {
                    $($name => Kind::$variant,)+
                    other => Kind::Unknown(other.to_string()),
                }
            }

            pub(crate) fn decode(&self, raw: &str) -> Option<Result<Payload, serde_json::Error>> {
                match self {
                    $(Kind::$variant => Some(serde_json::from_str::<$ty>(raw).map(|p| Payload::$variant(Box::new(p)))),)+
                    Kind::Unknown(_) => None,
                }
            }

            #[cfg(test)]
            pub(crate) fn known() -> Vec<Kind> {
                vec![$(Kind::$variant),+]
            }
        }

        /// The decoded data of an event.
        #[derive(Clone, Debug, PartialEq)]
        #[non_exhaustive]
        pub enum Payload {
            $(
                #[doc = concat!("A `", $name, "` event's data.")]
                $variant(Box<$ty>),
            )+
        }

        impl Payload {
            /// The payload's kind.
            pub fn kind(&self) -> Kind {
                match self {
                    $(Payload::$variant(_) => Kind::$variant,)+
                }
            }
        }

        impl Serialize for Payload {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                match self {
                    $(Payload::$variant(p) => p.serialize(s),)+
                }
            }
        }
    };
}

kinds! {
    Trade(Trade) = "trade",
    Leg(Leg) = "leg",
    Pnl(Pnl) = "pnl",
    Transfer(Transfer) = "transfer",
    Liquidity(Liquidity) = "liquidity",
    Safety(Safety) = "safety",
    PoolCreated(PoolCreated) = "pool_created",
    Graduation(Graduation) = "graduation",
    Curve(Curve) = "curve",
    CurveCross(CurveCross) = "curve_cross",
    Price(Price) = "price",
    PoolUpdate(PoolUpdate) = "pool_update",
    TokenUpdate(TokenUpdate) = "token_update",
    Candle(Candle) = "candle",
    MintStats(MintStats) = "mint_stats",
    PoolStats(PoolStats) = "pool_stats",
    Volume(Volume) = "volume",
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Kind {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Kind {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d).map(|name| Kind::from_name(&name))
    }
}
