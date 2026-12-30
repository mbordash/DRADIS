// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS — autonomous trading engine for crypto prediction markets.
// Copyright (C) 2026 Michael Bordash
//
// This file is part of DRADIS. DRADIS is free software: you can redistribute it
// and/or modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.
//
// DRADIS is distributed in the hope that it will be useful, but WITHOUT ANY
// WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS FOR
// A PARTICULAR PURPOSE. See the GNU Affero General Public License for details.
//
// You should have received a copy of the GNU Affero General Public License along
// with this program. If not, see <https://www.gnu.org/licenses/>.

//! Wire models for the Kalshi Trade API v2 (`external-api.kalshi.com`).
//!
//! Lenient by design: every field is `#[serde(default)]` so market records
//! with missing/extra fields never fail the whole response. The V2 API uses
//! **fixed-point dollar strings** (`"0.5600"`) for prices and fractional
//! contract counts (`"10.00"`) — parsed into `Decimal` at the boundary.

use rust_decimal::Decimal;
use serde::Deserialize;

/// Parse a Kalshi fixed-point dollar/count string, tolerating missing values.
pub fn fp(s: &str) -> Option<Decimal> {
    if s.is_empty() {
        return None;
    }
    s.parse().ok()
}

// ─── Markets (GET /markets, /markets/{ticker}) ───────────────────────────────

/// One page of `/events?with_nested_markets=true`.
///
/// Kalshi's discovery is series-based, and there are thousands of series — 2,226
/// under Politics alone — so enumerating them individually is not viable. The
/// events endpoint carries a `category` and nests each event's open markets, so
/// one paginated sweep yields every tradeable market grouped by category.
#[derive(Debug, Clone, Deserialize)]
pub struct EventsResponse {
    #[serde(default)]
    pub events: Vec<KalshiEvent>,
    #[serde(default)]
    pub cursor: String,
}

/// An event and the markets under it.
#[derive(Debug, Clone, Deserialize)]
pub struct KalshiEvent {
    #[serde(default)]
    pub event_ticker: String,
    /// Kalshi's own taxonomy: "Elections", "Politics", "Sports", "Economics", …
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub markets: Vec<KalshiMarket>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MarketsResponse {
    #[serde(default)]
    pub markets: Vec<KalshiMarket>,
    #[serde(default)]
    pub cursor: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MarketResponse {
    #[serde(default)]
    pub market: KalshiMarket,
}

/// One binary market (a single strike within an event).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct KalshiMarket {
    #[serde(default)]
    pub ticker: String,
    /// Exchange shard this market trades on. Kalshi runs separate matching
    /// engines per category (0 default, 1 combos, 2 crypto and commodities,
    /// 3 sports) and each keeps its own balance; a market never migrates.
    /// Absent on older responses, hence `Option`.
    #[serde(default)]
    pub exchange_index: Option<i64>,
    #[serde(default)]
    pub event_ticker: String,
    #[serde(default)]
    pub title: String,
    /// `"Yes" outcome subtitle, e.g. "$73,800 or above"`.
    #[serde(default)]
    pub yes_sub_title: String,
    #[serde(default)]
    pub no_sub_title: String,
    /// `active`, `initialized`, `closed`, `finalized`, `settled`, …
    #[serde(default)]
    pub status: String,
    /// Which side paid, once the exchange has determined the market: `yes`,
    /// `no`, `void`, scalar values on non-binary markets — or empty while
    /// undetermined, INCLUDING on markets already closed to trading.
    ///
    /// This is the exchange's own settlement record and the authoritative input
    /// for settlement booking (verified live 2026-08-31: a finalized
    /// `KXBTC15M-26AUG312345-45` carried `result: "yes"` alongside
    /// `settlement_value_dollars: "1.0000"`). Only `yes`/`no` are decisive for
    /// a binary leg; everything else must be treated as no answer.
    #[serde(default)]
    pub result: String,
    /// What a YES contract paid, once the market is final. The only figure for
    /// a `scalar` result: a tied game carried `"0.5000"` (2026-12-20).
    #[serde(default)]
    pub settlement_value_dollars: Option<String>,
    #[serde(default)]
    pub market_type: String,
    /// `greater` | `less` | `between` (strike semantics), or `custom`: no
    /// strike fields at all, the threshold spelled only in the ticker (the
    /// Dogecoin hourly ladder; see [`ticker_threshold`]).
    #[serde(default)]
    pub strike_type: String,
    #[serde(default)]
    pub floor_strike: Option<f64>,
    #[serde(default)]
    pub cap_strike: Option<f64>,
    #[serde(default)]
    pub open_time: String,
    #[serde(default)]
    pub close_time: String,
    #[serde(default)]
    pub expected_expiration_time: String,
    // Fixed-point dollar strings (V2). Empty when the book is blank.
    #[serde(default)]
    pub yes_bid_dollars: String,
    #[serde(default)]
    pub yes_ask_dollars: String,
    #[serde(default)]
    pub no_bid_dollars: String,
    #[serde(default)]
    pub no_ask_dollars: String,
    #[serde(default)]
    pub last_price_dollars: String,
    #[serde(default)]
    pub liquidity_dollars: String,
    #[serde(default)]
    pub notional_value_dollars: String,
    /// Fixed-point contract counts.
    #[serde(default)]
    pub volume_fp: String,
    #[serde(default)]
    pub open_interest_fp: String,
    #[serde(default)]
    pub rules_primary: String,
}

impl KalshiMarket {
    /// The market as DRADIS names it everywhere: the title plus what YES means.
    /// The title alone is shared by every strike of an event.
    pub fn question(&self) -> String {
        if self.yes_sub_title.is_empty() { self.title.clone() } else { format!("{} — {}", self.title, self.yes_sub_title) }
    }

    /// Market open time, parsed; `None` when the venue did not publish one.
    pub fn open_time_utc(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.open_time
            .parse::<chrono::DateTime<chrono::Utc>>()
            .ok()
    }

    /// Market close time, parsed.
    pub fn close_time_utc(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.close_time
            .parse::<chrono::DateTime<chrono::Utc>>()
            .ok()
    }

    /// The strike price for above/below markets (floor for `greater*`,
    /// cap for `less*`); `between` markets return the floor (range low).
    ///
    /// `None` for a `custom` listing with neither field; a crypto ladder falls
    /// back to [`ticker_threshold`] (see `pair_from_market`).
    pub fn strike(&self) -> Option<f64> {
        // Live values include `greater_or_equal` / `less_or_equal` variants.
        if self.strike_type.starts_with("greater") {
            self.floor_strike
        } else if self.strike_type.starts_with("less") {
            self.cap_strike
        } else {
            self.floor_strike.or(self.cap_strike)
        }
    }
}

/// The threshold a Kalshi ticker spells in its last segment (`…-T0.2349999`
/// → 0.2349999). `None` for a ticker whose last segment is not a `T` price,
/// such as a 15-minute `…-45` window or a `B` range.
///
/// [B125] Some crypto ladders are listed with `strike_type: "custom"` and
/// neither strike field (the Dogecoin hourly `KXDOGED` series, checked live
/// 2026-11-27: `KXDOGED-26NOV2705-T0.2349999` carried only its subtitle
/// "$0.235 or above" and the rules text). The ticker still spells the
/// threshold, so the crypto rotation reads it from there; without it the loop
/// could not read the ladder and sat on a strike four times the spot price.
pub fn ticker_threshold(ticker: &str) -> Option<f64> {
    let tail = ticker.rsplit('-').next()?;
    let price = tail.strip_prefix('T')?;
    price.parse::<f64>().ok().filter(|p| p.is_finite() && *p > 0.0)
}

// ─── Series (GET /series) ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
pub struct SeriesListResponse {
    #[serde(default)]
    pub series: Vec<KalshiSeries>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct KalshiSeries {
    #[serde(default)]
    pub ticker: String,
    #[serde(default)]
    pub title: String,
    /// `hourly` | `fifteen_min` | `daily` | `weekly` | …
    #[serde(default)]
    pub frequency: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub fee_type: String,
    #[serde(default)]
    pub fee_multiplier: Option<f64>,
}

// ─── Orderbook (GET /markets/{ticker}/orderbook) ─────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OrderbookResponse {
    #[serde(default)]
    pub orderbook_fp: OrderbookFp,
}

/// Bids-only book: a YES bid at P ≡ a NO ask at 1−P, so yes+no bids together
/// describe the full market. Levels are `[price_dollars, quantity_fp]` pairs.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct OrderbookFp {
    #[serde(default)]
    pub yes_dollars: Vec<[String; 2]>,
    #[serde(default)]
    pub no_dollars: Vec<[String; 2]>,
}

impl OrderbookFp {
    /// Best YES bid (highest yes level), as `(price, qty)`.
    pub fn best_yes_bid(&self) -> Option<(Decimal, Decimal)> {
        Self::best(&self.yes_dollars)
    }

    /// Best NO bid (highest no level), as `(price, qty)`.
    pub fn best_no_bid(&self) -> Option<(Decimal, Decimal)> {
        Self::best(&self.no_dollars)
    }

    /// Best YES ask, derived: 1 − best NO bid.
    pub fn best_yes_ask(&self) -> Option<(Decimal, Decimal)> {
        self.best_no_bid()
            .map(|(p, q)| (Decimal::ONE - p, q))
    }

    fn best(levels: &[[String; 2]]) -> Option<(Decimal, Decimal)> {
        levels
            .iter()
            .filter_map(|l| Some((fp(&l[0])?, fp(&l[1])?)))
            .max_by(|a, b| a.0.cmp(&b.0))
    }
}

// ─── Portfolio ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
pub struct BalanceResponse {
    /// Available balance in fixed-point dollars (string) — V2 shape; older
    /// deployments return integer cents in `balance`. Summed over every
    /// exchange shard unless the request named one.
    #[serde(default)]
    pub balance_dollars: String,
    #[serde(default)]
    pub balance: Option<i64>,
    /// Balance per exchange shard. Omitted for subaccount-restricted API keys.
    #[serde(default)]
    pub balance_breakdown: Option<Vec<IndexedBalance>>,
}

/// One exchange shard's balance, as `GET /portfolio/balance` lists it.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct IndexedBalance {
    #[serde(default)]
    pub exchange_index: i64,
    /// Fixed-point dollars (string), unlike the top-level `balance` in cents.
    #[serde(default)]
    pub balance: String,
}

/// Body of `POST /portfolio/intra_exchange_instance_transfer`: move `amount`
/// dollars of event-contract collateral between two exchange shards. Kalshi
/// counts the amount in centicents (one ten-thousandth of a dollar) and refuses
/// a repeat of an accepted `client_transfer_id` on the same route.
pub fn transfer_body(from_shard: i64, to_shard: i64, amount: Decimal, client_transfer_id: &str) -> serde_json::Value {
    serde_json::json!({
        "source": "event_contract",
        "destination": "event_contract",
        "source_exchange_shard": from_shard,
        "destination_exchange_shard": to_shard,
        "amount": centicents(amount),
        "client_transfer_id": client_transfer_id,
    })
}

/// Dollars to Kalshi's transfer unit, rounded to the nearest centicent.
pub fn centicents(dollars: Decimal) -> i64 {
    (dollars * Decimal::from(10_000)).round().to_string().parse().unwrap_or(0)
}

/// `GET /portfolio/intra_exchange_instance_transfer`'s acknowledgement.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TransferResponse {
    #[serde(default)]
    pub transfer_id: String,
}

/// `GET /portfolio/target_balance_allocation`: how Kalshi spreads sweepable
/// balance across shards every ten seconds, when a target is set.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AllocationResponse {
    #[serde(default)]
    pub allocations: Vec<ShardAllocation>,
    #[serde(default)]
    pub resting_margin_reservation: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ShardAllocation {
    #[serde(default)]
    pub exchange_index: i64,
    #[serde(default)]
    pub percent: i64,
}

/// Body of `POST /portfolio/target_balance_allocation`. Kalshi requires the
/// percentages to total 100; an empty list disables rebalancing. The margin
/// reservation stays at Kalshi's default (`sum`: collateral behind every
/// resting order is left where it is).
pub fn allocation_body(targets: &[(i64, u8)]) -> serde_json::Value {
    serde_json::json!({
        "allocations": targets.iter().map(|(i, p)| serde_json::json!({"exchange_index": i, "percent": p})).collect::<Vec<_>>(),
        "resting_margin_reservation": "sum",
    })
}

/// What Kalshi opens on each exchange shard (docs: Series Shard Assignments).
pub fn shard_label(index: i64) -> String {
    let what = match index {
        0 => "default",
        1 => "combos",
        2 => "crypto and commodities",
        3 => "sports",
        _ => "other",
    };
    format!("{what} (shard {index})")
}

impl BalanceResponse {
    pub fn dollars(&self) -> Decimal {
        if let Some(d) = fp(&self.balance_dollars) {
            return d;
        }
        // Legacy integer cents.
        self.balance
            .map(|c| Decimal::new(c, 2))
            .unwrap_or_default()
    }

    /// The per-shard pools, or the whole wallet as one pool when Kalshi gave
    /// no breakdown (a subaccount-restricted key). Shards Kalshi opens markets
    /// on (0 through 3) always appear, at zero when the account holds nothing
    /// there, so an unfunded shard is visible rather than merely missing.
    pub fn pools(&self) -> Vec<crate::venues::core::CollateralPool> {
        let Some(rows) = self.balance_breakdown.as_ref() else {
            return vec![crate::venues::core::CollateralPool {
                id: "wallet".into(),
                label: "wallet".into(),
                balance: self.dollars(),
            }];
        };
        let mut by_index: std::collections::BTreeMap<i64, Decimal> =
            (0..=3).map(|i| (i, Decimal::ZERO)).collect();
        for r in rows {
            *by_index.entry(r.exchange_index).or_default() += fp(&r.balance).unwrap_or_default();
        }
        by_index
            .into_iter()
            .map(|(i, balance)| crate::venues::core::CollateralPool {
                id: i.to_string(),
                label: shard_label(i),
                balance,
            })
            .collect()
    }

    /// Balance of one shard, if Kalshi broke the balance down.
    pub fn shard_dollars(&self, index: i64) -> Option<Decimal> {
        let rows = self.balance_breakdown.as_ref()?;
        Some(
            rows.iter()
                .filter(|r| r.exchange_index == index)
                .map(|r| fp(&r.balance).unwrap_or_default())
                .sum(),
        )
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct PositionsResponse {
    #[serde(default)]
    pub market_positions: Vec<MarketPosition>,
    #[serde(default)]
    pub cursor: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct MarketPosition {
    #[serde(default)]
    pub ticker: String,
    /// Signed fixed-point contracts: positive = long YES, negative = long NO.
    #[serde(default)]
    pub position_fp: String,
    /// Legacy integer shape.
    #[serde(default)]
    pub position: Option<i64>,
    #[serde(default)]
    pub market_exposure_dollars: String,
    #[serde(default)]
    pub total_traded_dollars: String,
}

impl MarketPosition {
    /// Signed position in contracts (positive YES / negative NO).
    pub fn signed_contracts(&self) -> Decimal {
        if let Some(d) = fp(&self.position_fp) {
            return d;
        }
        self.position.map(Decimal::from).unwrap_or_default()
    }
}

// ─── Orders (V2: POST /portfolio/events/orders) ──────────────────────────────

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OrderResponse {
    #[serde(default)]
    pub order: KalshiOrder,
}

/// Pull the order out of a create-order response.
///
/// `POST /portfolio/events/orders` returns the order's fields at the top level,
/// not wrapped in `{"order": …}`. Deserializing the wrapper against a flat
/// payload succeeds into an all-default `KalshiOrder` (every field is
/// `#[serde(default)]`), which is how an empty `order_id` and a fabricated fill
/// count reached the trader unnoticed. Accept either shape.
pub fn order_from_response(raw: &serde_json::Value) -> KalshiOrder {
    let body = raw.get("order").unwrap_or(raw);
    serde_json::from_value(body.clone()).unwrap_or_default()
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct OrdersResponse {
    #[serde(default)]
    pub orders: Vec<KalshiOrder>,
    #[serde(default)]
    pub cursor: String,
}

/// One Kalshi order, as returned by either the create-order response or the
/// resting-orders listing.
///
/// The two endpoints do **not** use the same key names: the listing returns the
/// `*_fp` fixed-point variants, while `POST /portfolio/events/orders` returns
/// bare `count` / `remaining_count` / `fill_count`. Both spellings are declared
/// separately rather than via `#[serde(alias)]` — a payload carrying *both* keys
/// would make an aliased field a duplicate-field error, silently defaulting the
/// whole struct. Read them through the accessors below, never directly.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct KalshiOrder {
    #[serde(default)]
    pub order_id: String,
    #[serde(default)]
    pub client_order_id: String,
    #[serde(default)]
    pub ticker: String,
    /// `bid` (buy YES) | `ask` (sell YES ≡ buy NO) — V2 single-book sides.
    #[serde(default)]
    pub side: String,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub price_dollars: String,
    /// Original requested count (listing spelling).
    #[serde(default)]
    pub count_fp: String,
    /// Original requested count (create-order spelling).
    #[serde(default)]
    pub count: String,
    /// Count still resting (listing spelling).
    #[serde(default)]
    pub remaining_count_fp: String,
    /// Count still resting (create-order spelling).
    #[serde(default)]
    pub remaining_count: String,
    /// Contracts actually filled. Authoritative on the create-order response;
    /// absent from the resting-orders listing.
    #[serde(default)]
    pub fill_count: String,
    #[serde(default)]
    pub fill_count_fp: String,
    /// Volume-weighted fill price **in YES-book terms**, regardless of which leg
    /// the intent named — a NO buy at $0.33 reports `0.6700`.
    #[serde(default)]
    pub average_fill_price: String,
    /// Per-contract taker fee actually charged (Kalshi's quadratic schedule).
    #[serde(default)]
    pub average_fee_paid: String,
    #[serde(default)]
    pub time_in_force: String,
    #[serde(default)]
    pub created_time: String,
}

impl KalshiOrder {
    /// Contracts originally requested, from whichever spelling is present.
    pub fn requested_count(&self) -> Option<Decimal> {
        fp(&self.count_fp).or_else(|| fp(&self.count))
    }

    /// Contracts still resting, from whichever spelling is present.
    pub fn remaining(&self) -> Option<Decimal> {
        fp(&self.remaining_count_fp).or_else(|| fp(&self.remaining_count))
    }

    /// Contracts actually filled.
    ///
    /// Prefers the explicit `fill_count`; falls back to `requested − remaining`
    /// only when both of those are present. Returns `None` when the shape is
    /// unrecognized — callers must treat that as "unknown", never as "filled".
    pub fn filled_count(&self) -> Option<Decimal> {
        if let Some(f) = self.explicit_fill_count() {
            return Some(f);
        }
        match (self.requested_count(), self.remaining()) {
            (Some(total), Some(rem)) => Some((total - rem).max(Decimal::ZERO)),
            _ => None,
        }
    }

    /// The fill count Kalshi STATED (`fill_count_fp`, else `fill_count`), and
    /// nothing derived. `requested − remaining` is a fill only while the order
    /// rests: a cancelled or expired order reports nothing remaining, so the
    /// derivation would call an unfilled quote fully filled [B74]. The lifecycle
    /// reads a single order by id through this, and treats `None` as "the
    /// venue did not say".
    pub fn explicit_fill_count(&self) -> Option<Decimal> {
        fp(&self.fill_count_fp).or_else(|| fp(&self.fill_count)).map(|f| f.max(Decimal::ZERO))
    }

    /// Does the order still work on the book, by Kalshi's own status word?
    /// `None` for a status this code does not know, so the lifecycle treats it
    /// as unanswered rather than guessing either way [B74].
    pub fn is_resting(&self) -> Option<bool> {
        match self.status.as_str() {
            "resting" | "pending" => Some(true),
            "executed" | "canceled" | "cancelled" | "expired" => Some(false),
            _ => None,
        }
    }

    /// Average fill price expressed on the requested leg.
    ///
    /// Kalshi quotes a single YES book, so `average_fill_price` is always a YES
    /// price; the NO leg is its complement.
    pub fn avg_fill_price_for_leg(&self, is_yes: bool) -> Option<Decimal> {
        let yes_price = fp(&self.average_fill_price)?;
        if yes_price <= Decimal::ZERO || yes_price >= Decimal::ONE {
            return None;
        }
        Some(if is_yes { yes_price } else { Decimal::ONE - yes_price })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// [B74] A cancelled or expired order reports nothing remaining. The derived
    /// `requested − remaining` would read that as fully filled; the stated fill
    /// count is the only figure the lifecycle may trust for a single order.
    #[test]
    fn a_cancelled_order_without_a_stated_fill_count_states_nothing() {
        let cancelled: KalshiOrder = serde_json::from_str(r#"{"order_id":"01a1","ticker":"KXBTCD-26OCT2917-T80499.99",
            "side":"yes","status":"canceled","count_fp":"26.67","remaining_count_fp":"0.00","price_dollars":"0.3000"}"#).unwrap();
        assert_eq!(cancelled.explicit_fill_count(), None, "nothing stated: the lifecycle must not infer a fill");
        assert_eq!(cancelled.is_resting(), Some(false));
        assert_eq!(cancelled.filled_count(), Some(dec!(26.67)), "the derived count is what the old accessor says, which is why order_fill does not use it");

        let executed: KalshiOrder = serde_json::from_str(r#"{"order_id":"01a2","status":"executed","count_fp":"26.67",
            "remaining_count_fp":"0.00","fill_count_fp":"26.67"}"#).unwrap();
        assert_eq!(executed.explicit_fill_count(), Some(dec!(26.67)));
        assert_eq!(executed.is_resting(), Some(false));
        let resting: KalshiOrder = serde_json::from_str(r#"{"order_id":"01a4","status":"resting","count_fp":"26.67","remaining_count_fp":"26.67","fill_count_fp":"0.00"}"#).unwrap();
        assert_eq!(resting.is_resting(), Some(true));
        assert_eq!(resting.explicit_fill_count(), Some(Decimal::ZERO));
        let odd: KalshiOrder = serde_json::from_str(r#"{"order_id":"01a5","status":"something_new"}"#).unwrap();
        assert_eq!(odd.is_resting(), None, "an unknown status is not a guess either way");

        let partial: KalshiOrder = serde_json::from_str(r#"{"order_id":"01a3","status":"canceled","count":"26.67",
            "remaining_count":"0.00","fill_count":"10.00"}"#).unwrap();
        assert_eq!(partial.explicit_fill_count(), Some(dec!(10)), "the bare spelling counts too");
    }

    /// The balance Kalshi reports is the sum over every exchange shard, so the
    /// pools must come from the breakdown, with the shards Kalshi opens markets
    /// on present at zero when the account has never funded them.
    #[test]
    fn pools_come_from_the_shard_breakdown_and_show_unfunded_shards_at_zero() {
        let b: BalanceResponse = serde_json::from_str(
            r#"{"balance":4232,"balance_dollars":"42.3268","portfolio_value":0,
                "balance_breakdown":[{"exchange_index":0,"balance":"12.3268"},{"exchange_index":2,"balance":"30.0000"}]}"#,
        ).unwrap();
        let pools = b.pools();
        let by_id: Vec<(&str, Decimal)> = pools.iter().map(|p| (p.id.as_str(), p.balance)).collect();
        assert_eq!(by_id, vec![("0", dec!(12.3268)), ("1", dec!(0)), ("2", dec!(30.0000)), ("3", dec!(0))]);
        assert_eq!(pools[2].label, "crypto and commodities (shard 2)");
        assert_eq!(b.shard_dollars(2), Some(dec!(30.0000)));
        assert_eq!(b.shard_dollars(3), Some(dec!(0)));
        assert_eq!(b.dollars(), dec!(42.3268));
    }

    /// Kalshi counts transfers in centicents; a dollar amount must land there
    /// exactly, with the idempotency id and both shards in the body.
    #[test]
    fn a_transfer_body_counts_dollars_in_centicents() {
        assert_eq!(centicents(dec!(30)), 300_000);
        assert_eq!(centicents(dec!(12.50)), 125_000);
        assert_eq!(centicents(dec!(0.0001)), 1);
        let b = transfer_body(0, 2, dec!(30), "id-1");
        assert_eq!(b["amount"], 300_000);
        assert_eq!(b["source_exchange_shard"], 0);
        assert_eq!(b["destination_exchange_shard"], 2);
        assert_eq!(b["client_transfer_id"], "id-1");
        assert_eq!(b["source"], "event_contract");
    }

    /// The allocation body lists one entry per shard and keeps Kalshi's default
    /// margin reservation; an empty target turns rebalancing off.
    #[test]
    fn an_allocation_body_lists_shards_with_their_percentages() {
        let b = allocation_body(&[(0, 20), (2, 60), (3, 20)]);
        assert_eq!(b["allocations"].as_array().unwrap().len(), 3);
        assert_eq!(b["allocations"][1]["exchange_index"], 2);
        assert_eq!(b["allocations"][1]["percent"], 60);
        assert_eq!(b["resting_margin_reservation"], "sum");
        assert_eq!(allocation_body(&[])["allocations"].as_array().unwrap().len(), 0);
    }

    /// A subaccount-restricted key gets no breakdown; the wallet is one pool
    /// and no shard balance can be claimed.
    #[test]
    fn without_a_breakdown_the_wallet_is_one_pool() {
        let b: BalanceResponse = serde_json::from_str(r#"{"balance_dollars":"42.3268"}"#).unwrap();
        let pools = b.pools();
        assert_eq!(pools.len(), 1);
        assert_eq!((pools[0].id.as_str(), pools[0].balance), ("wallet", dec!(42.3268)));
        assert_eq!(b.shard_dollars(2), None);
    }

    /// A market response names its shard; older responses without the field
    /// still parse, with the shard unknown rather than guessed as 0.
    #[test]
    fn a_market_carries_its_exchange_index_when_kalshi_sends_one() {
        let m: KalshiMarket = serde_json::from_str(r#"{"ticker":"KXBTCD-26OCT1810-T81999.99","exchange_index":2}"#).unwrap();
        assert_eq!(m.exchange_index, Some(2));
        let m: KalshiMarket = serde_json::from_str(r#"{"ticker":"KXBTCD-26OCT1810-T81999.99"}"#).unwrap();
        assert_eq!(m.exchange_index, None);
    }

    #[test]
    fn orderbook_best_levels() {
        let book = OrderbookFp {
            yes_dollars: vec![
                ["0.0200".into(), "100.00".into()],
                ["0.0230".into(), "43.00".into()],
            ],
            no_dollars: vec![
                ["0.9700".into(), "50.00".into()],
                ["0.9760".into(), "12.00".into()],
            ],
        };
        assert_eq!(book.best_yes_bid(), Some((dec!(0.0230), dec!(43.00))));
        assert_eq!(book.best_no_bid(), Some((dec!(0.9760), dec!(12.00))));
        // yes ask = 1 - best no bid
        assert_eq!(book.best_yes_ask(), Some((dec!(0.0240), dec!(12.00))));
    }

    #[test]
    fn balance_prefers_dollars_string() {
        let b = BalanceResponse {
            balance_dollars: "120.5000".into(),
            balance: Some(999),
            balance_breakdown: None,
        };
        assert_eq!(b.dollars(), dec!(120.5000));
        let legacy = BalanceResponse {
            balance_dollars: String::new(),
            balance: Some(12050),
            balance_breakdown: None,
        };
        assert_eq!(legacy.dollars(), dec!(120.50));
    }

    #[test]
    fn market_strike_semantics() {
        let above = KalshiMarket {
            strike_type: "greater".into(),
            floor_strike: Some(73799.99),
            ..Default::default()
        };
        assert_eq!(above.strike(), Some(73799.99));
        let below = KalshiMarket {
            strike_type: "less".into(),
            cap_strike: Some(55200.0),
            ..Default::default()
        };
        assert_eq!(below.strike(), Some(55200.0));
    }

    /// [B125] The live Dogecoin hourly listing on 2026-11-27: `custom` strike
    /// type, no floor or cap, threshold only in the ticker.
    #[test]
    fn a_custom_strike_market_reads_its_threshold_from_the_ticker() {
        let doge = KalshiMarket {
            ticker: "KXDOGED-26NOV2705-T0.2349999".into(),
            strike_type: "custom".into(),
            ..Default::default()
        };
        assert_eq!(doge.strike(), None, "the listing itself carries no strike");
        assert_eq!(ticker_threshold(&doge.ticker), Some(0.2349999));
        // A window ticker has no threshold to fall back on.
        assert_eq!(ticker_threshold("KXDOGE15M-26NOV270445-45"), None);
        assert_eq!(ticker_threshold("KXBTCD-26NOV2011-T59299.99"), Some(59299.99));
        assert_eq!(ticker_threshold("KXBTC-26NOV27-B59299.99"), None);
        assert_eq!(ticker_threshold("KXBTCD-26NOV2011-T"), None);
    }

    #[test]
    fn position_signed_contracts() {
        let long_yes = MarketPosition {
            position_fp: "500.00".into(),
            ..Default::default()
        };
        assert_eq!(long_yes.signed_contracts(), dec!(500.00));
        let long_no = MarketPosition {
            position_fp: "-25.00".into(),
            ..Default::default()
        };
        assert_eq!(long_no.signed_contracts(), dec!(-25.00));
    }

    /// Verbatim create-order response for a filled NO buy (2026-08-10 02:16 ET,
    /// KXBTCD-26AUG1003 NO @ $0.33 × 8.93).
    const FILLED_BUY: &str = r#"{
        "average_fee_paid":"0.0154","average_fill_price":"0.6700",
        "client_order_id":"b4c96f93-b432-4335-be43-edff6af2c638",
        "fill_count":"8.93","order_id":"d6feeda5-377e-4c86-92e1-4f67107f3520",
        "remaining_count":"0.00","ts_ms":1786342601398
    }"#;

    /// Verbatim create-order response for the stop-loss that did NOT fill
    /// (2026-08-10 02:18 ET). Booking this as filled abandoned a live position.
    const ZERO_FILL_SELL: &str = r#"{
        "client_order_id":"5e869d1b-43ed-4a77-a54c-8b4a55375f62",
        "fill_count":"0.00","order_id":"eaf13dcd-eac5-4ce6-8bfa-b30e296ff372",
        "remaining_count":"0.00","ts_ms":1786342726821
    }"#;

    fn parse(s: &str) -> KalshiOrder {
        order_from_response(&serde_json::from_str(s).unwrap())
    }

    #[test]
    fn flat_create_order_response_is_parsed() {
        let o = parse(FILLED_BUY);
        assert_eq!(o.order_id, "d6feeda5-377e-4c86-92e1-4f67107f3520");
        assert_eq!(o.filled_count(), Some(dec!(8.93)));
    }

    #[test]
    fn zero_fill_is_not_reported_as_filled() {
        let o = parse(ZERO_FILL_SELL);
        assert_eq!(o.order_id, "eaf13dcd-eac5-4ce6-8bfa-b30e296ff372");
        assert_eq!(o.filled_count(), Some(dec!(0.00)));
    }

    #[test]
    fn avg_fill_price_is_yes_denominated() {
        let o = parse(FILLED_BUY);
        // Reported 0.6700 on the YES book == $0.33 on the NO leg we bought.
        assert_eq!(o.avg_fill_price_for_leg(false), Some(dec!(0.3300)));
        assert_eq!(o.avg_fill_price_for_leg(true), Some(dec!(0.6700)));
        assert_eq!(fp(&o.average_fee_paid), Some(dec!(0.0154)));
    }

    #[test]
    fn nested_listing_shape_still_parses() {
        let o = parse(
            r#"{"order":{"order_id":"abc","ticker":"KXBTCD-1","side":"bid",
                "count_fp":"10.00","remaining_count_fp":"4.00","price_dollars":"0.4200"}}"#,
        );
        assert_eq!(o.order_id, "abc");
        assert_eq!(o.requested_count(), Some(dec!(10.00)));
        // No fill_count on the listing — fall back to requested − remaining.
        assert_eq!(o.filled_count(), Some(dec!(6.00)));
    }

    #[test]
    fn unrecognized_shape_reports_unknown_not_filled() {
        let o = parse(r#"{"something_else":"1.00"}"#);
        assert!(o.order_id.is_empty());
        assert_eq!(o.filled_count(), None, "unknown must never read as filled");
    }
}

// ─── Public market data for the Markets page ──────────────────────────────────

/// One leg's depth from the fixed-point book. Kalshi publishes YES bids and NO
/// bids; a YES ask is a NO bid seen through one dollar, and the reverse.
pub fn leg_book_from_fp(book: &OrderbookFp, is_yes: bool) -> crate::venues::core::LegBook {
    let levels = |v: &[[String; 2]]| -> Vec<(Decimal, Decimal)> {
        v.iter().filter_map(|l| Some((fp(&l[0])?, fp(&l[1])?))).collect()
    };
    let yes_bids = levels(&book.yes_dollars);
    let no_bids = levels(&book.no_dollars);
    let through_one = |v: &[(Decimal, Decimal)]| -> Vec<(Decimal, Decimal)> {
        v.iter().map(|(p, q)| (Decimal::ONE - p, *q)).collect()
    };
    if is_yes {
        crate::venues::core::LegBook::from_levels(yes_bids, through_one(&no_bids))
    } else {
        crate::venues::core::LegBook::from_levels(no_bids, through_one(&yes_bids))
    }
}

/// `GET /markets/trades?ticker=` response. Fields arrive in the fixed-point
/// dollar form on current API versions and as integer cents on older ones;
/// both are accepted and neither is required, so a row missing its price is
/// skipped rather than read as free.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TradesResponse {
    #[serde(default)]
    pub trades: Vec<KalshiTrade>,
    /// Pagination cursor for the next page; empty or absent on the last one.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct KalshiTrade {
    #[serde(default)]
    pub created_time: String,
    #[serde(default)]
    pub yes_price_dollars: String,
    /// Legacy cents, sent as a number on some responses and a string on
    /// others, like the order types' `count` fields; read leniently.
    #[serde(default)]
    pub yes_price: serde_json::Value,
    #[serde(default)]
    pub count_fp: String,
    #[serde(default)]
    pub count: serde_json::Value,
    /// "yes" or "no": which side the taker bought.
    #[serde(default)]
    pub taker_side: String,
}

/// An integer that Kalshi sends as a number or as a string.
fn lenient_int(v: &serde_json::Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
}

/// A Kalshi trade as a tape print on the leg the taker bought. A taker that
/// bought NO printed on the NO leg at one minus the YES price.
pub fn print_from_trade(t: &KalshiTrade) -> Option<crate::venues::core::TapePrint> {
    let yes_price = fp(&t.yes_price_dollars).or_else(|| lenient_int(&t.yes_price).map(|c| Decimal::new(c, 2)))?;
    let size = fp(&t.count_fp).or_else(|| lenient_int(&t.count).map(Decimal::from))?;
    let at = chrono::DateTime::parse_from_rfc3339(t.created_time.trim()).ok()?.with_timezone(&chrono::Utc);
    let leg_is_yes = match t.taker_side.trim().to_ascii_lowercase().as_str() {
        "yes" => true,
        "no" => false,
        _ => return None,
    };
    let price = if leg_is_yes { yes_price } else { Decimal::ONE - yes_price };
    Some(crate::venues::core::TapePrint { at, taker_side: crate::venues::core::Side::Buy, leg_is_yes, price, size })
}

#[cfg(test)]
mod market_data_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// Kalshi's book is YES bids and NO bids. The NO leg's asks are the YES bids
    /// through one dollar, and the YES leg's asks the NO bids through one.
    #[test]
    fn the_no_leg_book_is_the_yes_bids_seen_through_one_dollar() {
        let book = OrderbookFp {
            yes_dollars: vec![["0.55".into(), "10".into()], ["0.50".into(), "20".into()]],
            no_dollars: vec![["0.43".into(), "5".into()]],
        };
        let yes = leg_book_from_fp(&book, true);
        assert_eq!(yes.bids[0].price, dec!(0.55));
        assert_eq!(yes.asks, vec![crate::venues::core::BookLevel { price: dec!(0.57), size: dec!(5) }]);
        let no = leg_book_from_fp(&book, false);
        assert_eq!(no.bids[0].price, dec!(0.43));
        assert_eq!(no.asks.iter().map(|l| l.price).collect::<Vec<_>>(), vec![dec!(0.45), dec!(0.50)]);
    }

    /// Dollar fields win, cents are the fallback, and a row with neither is no print.
    #[test]
    fn a_trade_prints_on_the_leg_the_taker_bought() {
        let t = KalshiTrade { created_time: "2026-10-09T12:00:00Z".into(), yes_price_dollars: "0.6200".into(), count_fp: "3.00".into(), taker_side: "no".into(), ..Default::default() };
        let p = print_from_trade(&t).unwrap();
        assert!(!p.leg_is_yes);
        assert_eq!(p.price, dec!(0.38));
        assert_eq!(p.size, dec!(3));
        let legacy = KalshiTrade { created_time: "2026-10-09T12:00:00Z".into(), yes_price: serde_json::json!(62), count: serde_json::json!("3"), taker_side: "yes".into(), ..Default::default() };
        let p = print_from_trade(&legacy).unwrap();
        assert_eq!(p.price, dec!(0.62));
        assert_eq!(p.size, dec!(3), "a string count is still a count");
        assert!(print_from_trade(&KalshiTrade { created_time: "2026-10-09T12:00:00Z".into(), ..Default::default() }).is_none());
        let no_side = KalshiTrade { created_time: "2026-10-09T12:00:00Z".into(), yes_price_dollars: "0.6200".into(), count_fp: "1".into(), ..Default::default() };
        assert!(print_from_trade(&no_side).is_none(), "a print with no taker side is skipped, not called YES");
        let resp: TradesResponse = serde_json::from_str(r#"{"trades":[{"created_time":"2026-10-09T12:00:00Z","yes_price":"62","count":"3","taker_side":"no"}]}"#).unwrap();
        assert_eq!(resp.trades.len(), 1);
    }
}
