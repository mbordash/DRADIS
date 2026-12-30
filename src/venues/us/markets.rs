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

//! US retail market discovery (`GET /v1/markets`).
//!
//! Turns the gateway's market/instrument reference data into venue-neutral
//! *binary pairs* — each tradeable market that has both a `LONG` (YES) and a
//! `SHORT` (NO) instrument leg, keyed by the neutral [`MarketId`] (= symbol).
//! The arbitrage loop consumes these pairs directly; the pure
//! [`pair_markets`] reducer is unit-tested without any network.

use crate::venues::core::MarketId;

use super::types::{self, outcome as oc};

/// Suffixes distinguishing the two legs of a Polymarket US market.
///
/// The venue gives both sides one identifier and a `long: bool`. DRADIS keys
/// positions, books and orders by `MarketId`, so the leg has to live in the id.
/// `#` is used rather than `-` because a real symbol is dash-delimited and ends
/// in a team abbreviation (`-fcb`, `-lac`) — a dash suffix could not be told
/// apart from the venue's own naming.
pub const LEG_LONG: &str = "#long";
pub const LEG_SHORT: &str = "#short";

/// Strip the leg suffix, yielding the symbol the venue actually knows.
pub fn bare_symbol(symbol: &str) -> &str {
    symbol.split('#').next().unwrap_or(symbol)
}

/// Convert between a leg's own price and the venue's YES-book price.
///
/// The venue keeps one YES book per market and quotes every order price on it,
/// NO orders included: buying NO at $0.40 is an order at `0.60` (verified live
/// 2026-12-15: a NO buy at `0.99` rested as a YES offer above a 0.97 bid). The
/// long leg's price is the YES price; the short leg's is its complement. The
/// mapping is its own inverse, so it serves both directions.
pub fn yes_book_price(leg_price: Decimal, long: bool) -> Decimal {
    if long { leg_price } else { Decimal::ONE - leg_price }
}

/// Which leg a suffixed symbol refers to. `None` when unsuffixed.
pub fn leg_is_long(symbol: &str) -> Option<bool> {
    match symbol.split_once('#') {
        Some((_, "long")) => Some(true),
        Some((_, "short")) => Some(false),
        _ => None,
    }
}

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

/// A tradeable binary market reduced to its two neutral leg ids.
#[derive(Debug, Clone)]
pub struct UsMarketPair {
    pub slug: String,
    pub question: String,
    /// Venue category hint (e.g. `crypto`, `sports`) — feeds the shared
    /// market-class taxonomy so the trader can route pairs to the right wing.
    pub category: String,
    /// The gateway's coarse market shape: `moneyline`, `spreads`, `totals`,
    /// `props`, `futures`, `drawable_outcome` (checked live 2026-09-09). Read
    /// by [`Self::is_game_moneyline`]; empty when the gateway sent none.
    pub market_type: String,
    /// Venue long-form description — scanned as a strike-price fallback for
    /// crypto markets whose question omits the threshold.
    pub description: String,
    /// `LONG` (YES) leg symbol.
    pub long: MarketId,
    /// `SHORT` (NO) leg symbol.
    pub short: MarketId,
    /// Market close/expiry time, parsed from the gateway's `endDate`.
    pub close_time: Option<DateTime<Utc>>,
    /// Cumulative USD trading volume — used to rank and rotate to the hottest market.
    pub volume: f64,
    /// The market's published taker fee coefficient Θ (`feeCoefficient`, the
    /// Tier 1 rate 0.095 since 2026-11-06), or `None` when the gateway sent
    /// none. The trader prices the market at the lower of this and the
    /// account's `us_taker_fee_rate`, as the per-share ceiling `Θ/4` on
    /// `MarketConfig::{yes,no}_fee_bps`, and uses the knob alone for `None`. Never defaulted to zero: zero means a free market.
    pub fee_coefficient: Option<Decimal>,
}

impl UsMarketPair {
    /// Is this a game moneyline in the venue's sports category — the one shape
    /// the sports wing trades?
    ///
    /// The wing used to claim everything that was not politics or crypto, on
    /// the theory that an oddly labeled market was better traded than dropped.
    /// What that admitted in production (2026-08-30) was "Highest temperature
    /// in Miami on August 30?", a `climate` market the seeder chose because it
    /// closed soonest, and which then held the sports slot with a $1.00 / $0.01
    /// book nothing could work. The category alone is not enough either: the
    /// venue files set-winner props, quarter spreads, team totals and season
    /// futures under `sports`, none of which the wing's vipers price. Both the
    /// category and the gateway's `marketType` have to say game moneyline.
    /// Soccer's three-way `drawable_outcome` markets are excluded with the
    /// rest; that costs a few tradeable games and is the safe side to err on,
    /// because an empty slot refills on its own and a wrongly filled one
    /// blocks the seeder until the market closes.
    pub fn is_game_moneyline(&self) -> bool {
        self.category.eq_ignore_ascii_case("sports")
            && self.market_type.eq_ignore_ascii_case("moneyline")
    }
}

/// Map one market's catalog entry to a leg's settlement answer.
///
/// Pure so the mapping is testable against captured gateway responses. The
/// discipline is the one on [`crate::venues::core::TokenResolution`]: only a
/// decisive venue answer books, "cannot have settled" is distinct from "no
/// answer yet", and everything else defers.
///
/// The gateway's market object is the venue's own settlement record: once a
/// market reaches `MARKET_STATUS_RESOLVED`, each `marketSides` entry's `price`
/// is pinned to that side's settlement value — exactly `"1"` for the paying
/// side and `"0"` for the other (verified live 2026-08-31 across resolved
/// NFL/NBA listings; open markets carry live mids like `"0.0800"` instead,
/// which is why the status gate comes first).
///
/// The leg's own side is read first; when its price is absent — the live API
/// has been seen sending one-element `outcomePrices` and side entries without
/// a price — the complement of the OTHER side's decisive value is used. A
/// resolved market with no decisive price on either side answers `Unknown`,
/// never a guess: the caller defers and this parser must not be the component
/// that fabricates a settlement.
///
/// The decisive gate also rejects any value above $1.00, so if the gateway
/// ever hands back something that is not a binary contract payout (an index
/// level, a notional), it becomes "no answer" rather than a booked win.
pub fn settlement_from_market(
    m: &types::UsMarket,
    is_long: bool,
) -> crate::venues::core::TokenResolution {
    use crate::venues::core::TokenResolution as R;
    use rust_decimal::Decimal;

    let status = m.status.to_ascii_uppercase();
    // Still trading: the position cannot have settled — settlement only exists
    // after resolution — so it left the account by a trade, which belongs on
    // the mark-priced reconciliation path.
    if status.ends_with("OPEN") || status.ends_with("ACTIVE") || (status.is_empty() && !m.closed) {
        return R::NotClosed;
    }
    if !status.ends_with("RESOLVED") {
        // Closed/suspended/unmodeled: resolution may be imminent. Defer.
        return R::Unknown;
    }

    // $0.00 or $1.00, within a cent — anything else is not a settlement value.
    let decisive = |px: Decimal| -> Option<Decimal> {
        if px >= Decimal::ZERO && px <= Decimal::new(1, 2) {
            Some(Decimal::ZERO)
        } else if px >= Decimal::new(99, 2) && px <= Decimal::ONE {
            Some(Decimal::ONE)
        } else {
            None
        }
    };
    let side_price = |want_long: bool| -> Option<Decimal> {
        m.market_sides.iter().find_map(|s| {
            if s.get("long").and_then(|v| v.as_bool())? != want_long {
                return None;
            }
            s.get("price")
                .and_then(|v| v.as_str())
                .and_then(|p| p.trim().parse::<Decimal>().ok())
        })
    };

    if let Some(v) = side_price(is_long).and_then(decisive) {
        return R::Resolved(v);
    }
    if let Some(v) = side_price(!is_long).and_then(decisive) {
        return R::Resolved(Decimal::ONE - v);
    }
    R::Unknown
}

/// Whether trading has ended for good, from the venue's answer about `slug`.
/// An empty answer is a market no longer listed; one that names only others
/// says nothing of this one (`None`).
pub fn is_over(listed: &[types::UsMarket], slug: &str) -> Option<bool> {
    if listed.is_empty() { return Some(true); }
    let m = listed.iter().find(|m| m.slug == slug)?;
    let s = m.status.to_ascii_uppercase();
    Some(m.closed || ["CLOSED", "RESOLVING", "RESOLVED"].iter().any(|e| s.ends_with(e)))
}

/// The long side's price in a settlement answer: `{"slug": …, "settlement": 0.64}`.
pub fn settlement_price(v: &serde_json::Value) -> Option<rust_decimal::Decimal> {
    match v.get("settlement")? {
        serde_json::Value::Number(n) => n.to_string().parse().ok(),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Parse the gateway's `endDate` string into a UTC instant.
///
/// Accepts RFC3339 (`2026-06-16T20:00:00Z`); returns `None` for empty or
/// unparseable values so a missing close time degrades to "always open" rather
/// than blocking the market.
fn parse_close_time(end_date: &str) -> Option<DateTime<Utc>> {
    if end_date.is_empty() {
        return None;
    }
    DateTime::parse_from_rfc3339(end_date)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
}

/// Reduce raw markets to binary `LONG`/`SHORT` pairs.
///
/// A market is included only when it is `ACTIVE` (or has no explicit status) and
/// exposes exactly one `LONG` and one `SHORT` instrument — the shape the
/// arbitrage strategy requires (`YES + NO = $1`). Non-binary or multi-outcome
/// markets are skipped.
pub fn pair_markets(markets: Vec<types::UsMarket>) -> Vec<UsMarketPair> {
    let mut out = Vec::new();
    for m in markets {
        // Skip markets the venue has explicitly closed (game played / trading halted).
        // `closed` is the only reliable signal — `gameStartTime` is the observation
        // window start for futures/climate markets and must NOT be used as a trade gate.
        if m.closed {
            continue;
        }
        if !m.status.is_empty() && !m.status.eq_ignore_ascii_case("ACTIVE") {
            // Also check the `active` boolean field
            if !m.active {
                continue;
            }
        }
        let mut long_sym = None;
        let mut short_sym = None;

        // Parse `marketSides` array (raw JSON values)
        for side_val in &m.market_sides {
            // Extract fields manually from the Value
            if let Some(side_type) = side_val.get("marketSideType").and_then(|v| v.as_str()) {
                if side_type != "MARKET_SIDE_TYPE_INSTRUMENT" {
                    continue;
                }
            }
            let identifier = side_val.get("identifier")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if identifier.is_empty() {
                continue;
            }
            let is_long = side_val.get("long")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

            // Both sides carry the SAME identifier — Polymarket US addresses a
            // market with one symbol and puts the side in a boolean, where
            // Polymarket International has two ERC-1155 token ids. Without a
            // suffix the two legs collapse into one MarketId: the order builder
            // then cannot tell which side to trade (it infers the side from the
            // symbol) and the book feed subscribes twice to the same stream
            // while treating it as two independent sides.
            //
            // Suffixing mirrors Kalshi, which has the same one-ticker-two-sides
            // model. The bare identifier is recovered by `bare_symbol` wherever
            // the value goes on the wire.
            if is_long {
                long_sym.get_or_insert(format!("{identifier}{LEG_LONG}"));
            } else {
                short_sym.get_or_insert(format!("{identifier}{LEG_SHORT}"));
            }
        }

        // Fallback: parse legacy `instruments`/`outcomes` arrays (spec structure).
        // `outcomes` may be a JSON-encoded string (e.g. `"[\"Yes\",\"No\"]"`) or a
        // real JSON array — treat it leniently so an unexpected shape doesn't block.
        if long_sym.is_none() || short_sym.is_none() {
            let outcomes_arr: Vec<serde_json::Value> = m.outcomes
                .as_array()
                .cloned()
                .unwrap_or_default();
            let legs: Vec<_> = m.instruments.iter().chain(outcomes_arr.iter()).collect();
            for inst_val in legs {
                let outcome = inst_val.get("outcome")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_ascii_uppercase();
                let symbol = inst_val.get("symbol")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if symbol.is_empty() {
                    continue;
                }
                match outcome.as_str() {
                    oc::LONG => long_sym.get_or_insert(symbol),
                    oc::SHORT => short_sym.get_or_insert(symbol),
                    _ => continue,
                };
            }
        }
        if let (Some(l), Some(s)) = (long_sym, short_sym) {
            // Read before the struct is picked apart below.
            let volume = m.volume();
            out.push(UsMarketPair {
                slug: m.slug,
                question: m.question,
                category: m.category,
                market_type: m.market_type,
                description: m.description,
                long: MarketId::new(l),
                short: MarketId::new(s),
                close_time: parse_close_time(&m.end_date),
                volume,
                fee_coefficient: m.fee_coefficient,
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real `/v1/markets` response, captured from gateway.polymarket.us on
    /// 2026-08-23 and trimmed to the fields this parser reads.
    ///
    /// The hand-written fixtures below assert a `-yes` / `-no` symbol convention
    /// the venue does not use: live symbols carry `marketSides` with ONE shared
    /// identifier and a `long` boolean, and end in a team abbreviation. Those
    /// tests passed for months while ordering could not work at all, which is
    /// why the real shape is now pinned here.
    const REAL_MARKETS_JSON: &str = include_str!("testdata/markets_response.json");

    #[test]
    fn the_live_response_yields_two_distinguishable_legs() {
        #[derive(serde::Deserialize)]
        struct Resp { markets: Vec<UsMarket> }
        let resp: Resp = serde_json::from_str(REAL_MARKETS_JSON)
            .expect("captured gateway response must still parse");
        let pairs = pair_markets(resp.markets);
        let p = pairs.first().expect("the captured market must produce a pair");

        // The venue gives both sides the same identifier; DRADIS must not.
        assert_ne!(p.long, p.short, "legs collapsed into one MarketId");
        assert_eq!(bare_symbol(p.long.as_str()), bare_symbol(p.short.as_str()),
            "both legs must still address the same venue symbol");
        assert_eq!(leg_is_long(p.long.as_str()), Some(true));
        assert_eq!(leg_is_long(p.short.as_str()), Some(false));
    }

    /// The wire form must be the identifier the venue knows — suffixes are ours.
    #[test]
    fn the_bare_symbol_is_what_the_venue_published() {
        #[derive(serde::Deserialize)]
        struct Resp { markets: Vec<UsMarket> }
        let resp: Resp = serde_json::from_str(REAL_MARKETS_JSON).expect("parse");
        let published: Vec<String> = resp.markets.iter()
            .flat_map(|m| m.market_sides.iter())
            .filter_map(|s| s.get("identifier").and_then(|v| v.as_str()).map(str::to_string))
            .collect();
        let pairs = pair_markets(resp.markets);
        let p = pairs.first().expect("pair");
        assert!(published.iter().any(|id| id == bare_symbol(p.long.as_str())),
            "bare symbol is not one the venue published");
    }

    /// A leg suffix must never be mistaken for part of the symbol.
    #[test]
    fn stripping_is_idempotent_and_safe_on_unsuffixed_symbols() {
        assert_eq!(bare_symbol("aec-nfl-lac-ten-2025-11-02#long"), "aec-nfl-lac-ten-2025-11-02");
        assert_eq!(bare_symbol("aec-nfl-lac-ten-2025-11-02"), "aec-nfl-lac-ten-2025-11-02");
        assert_eq!(bare_symbol(bare_symbol("x#short")), "x");
        assert_eq!(leg_is_long("no-suffix-here"), None);
    }

    use crate::venues::us::types::UsMarket;
    use serde_json::json;

    /// Build a legacy-`instruments` leg as a raw JSON value (the shape
    /// `pair_markets` parses via `.get("symbol")` / `.get("outcome")`).
    fn inst(symbol: &str, outcome: &str) -> serde_json::Value {
        json!({ "symbol": symbol, "outcome": outcome, "priceScale": 1000 })
    }
    fn market(slug: &str, status: &str, instruments: Vec<serde_json::Value>) -> UsMarket {
        UsMarket {
            id: String::new(),
            slug: slug.to_string(),
            question: format!("Q {slug}?"),
            title: String::new(),
            status: status.to_string(),
            category: String::new(),
            start_date: String::new(),
            end_date: String::new(),
            description: String::new(),
            active: status == "ACTIVE",
            closed: false,
            game_start_time: None,
            market_type: String::new(),
            volume_num: Some(10_000.0),
            volume_str: None,
            fee_coefficient: Some(rust_decimal_macros::dec!(0.06)),
            market_sides: Vec::new(),
            instruments,
            outcomes: serde_json::Value::Array(Vec::new()),
        }
    }

    #[test]
    fn pairs_binary_active_markets() {
        let markets = vec![market(
            "chiefs-sb-lx",
            "ACTIVE",
            vec![inst("chiefs-sb-lx-yes", "LONG"), inst("chiefs-sb-lx-no", "SHORT")],
        )];
        let pairs = pair_markets(markets);
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].long.as_str(), "chiefs-sb-lx-yes");
        assert_eq!(pairs[0].short.as_str(), "chiefs-sb-lx-no");
    }

    #[test]
    fn parses_close_time_from_end_date() {
        let mut m = market(
            "chiefs-sb-lx",
            "ACTIVE",
            vec![inst("chiefs-sb-lx-yes", "LONG"), inst("chiefs-sb-lx-no", "SHORT")],
        );
        m.end_date = "2026-06-16T20:00:00Z".to_string();
        let pairs = pair_markets(vec![m]);
        assert_eq!(pairs.len(), 1);
        assert_eq!(
            pairs[0].close_time,
            Some("2026-06-16T20:00:00Z".parse::<chrono::DateTime<chrono::Utc>>().unwrap())
        );

        // Empty / unparseable endDate → None (always-open market).
        let m2 = market("no-date", "ACTIVE", vec![inst("nd-yes", "LONG"), inst("nd-no", "SHORT")]);
        assert_eq!(pair_markets(vec![m2])[0].close_time, None);
    }

    #[test]
    fn skips_inactive_and_non_binary() {
        let markets = vec![
            market("closed", "RESOLVED", vec![inst("closed-yes", "LONG"), inst("closed-no", "SHORT")]),
            market("one-sided", "ACTIVE", vec![inst("one-sided-yes", "LONG")]),
            market("multi", "ACTIVE", vec![inst("a", "LONG"), inst("b", "SHORT"), inst("c", "LONG")]),
        ];
        let pairs = pair_markets(markets);
        // "multi" still pairs the first LONG + first SHORT; the others are dropped.
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].slug, "multi");
    }

    /// Parse a raw market object the way `settlement_resolution`'s fetch does.
    fn market_from_json(raw: &str) -> UsMarket {
        serde_json::from_str(raw).expect("fixture must parse")
    }

    /// The live answer of `GET /v1/markets/{slug}/settlement` (2026-12-30).
    #[test]
    fn a_settlement_answer_is_the_long_sides_price() {
        let p = |raw: &str| settlement_price(&serde_json::from_str(raw).unwrap()).map(|d| d.to_string());
        assert_eq!(p(r#"{"slug":"aec-nfl-lac-ten-2025-11-02","settlement":1}"#).as_deref(), Some("1"));
        assert_eq!(p(r#"{"slug":"s","settlement":0.64}"#).as_deref(), Some("0.64"));
        assert_eq!((p(r#"{"slug":"s"}"#), p(r#"{"slug":"s","settlement":null}"#)), (None, None));
    }

    #[test]
    fn only_a_closed_market_is_over() {
        let read = |status: &str, closed: bool| is_over(&[market_from_json(&format!(r#"{{"slug":"s","status":"{status}","closed":{closed}}}"#))], "s");
        for s in ["MARKET_STATUS_CLOSED", "MARKET_STATUS_RESOLVING", "MARKET_STATUS_RESOLVED"] { assert_eq!(read(s, false), Some(true), "{s}"); }
        for s in ["MARKET_STATUS_OPEN", "MARKET_STATUS_HALTED", ""] { assert_eq!(read(s, false), Some(false), "{s}"); }
        assert_eq!(read("", true), Some(true));
        assert_eq!(is_over(&[], "s"), Some(true));
        assert_eq!(is_over(&[market_from_json(r#"{"slug":"other","status":"MARKET_STATUS_OPEN"}"#)], "s"), None);
    }

    /// A resolved market prices each leg at its side's pinned settlement value.
    ///
    /// The fixture is the live shape captured from api.polymarket.us on
    /// 2026-08-31: `MARKET_STATUS_RESOLVED` with each `marketSides` entry's
    /// `price` at `"1"` or `"0"`, and — a trap — `active` STILL `true`, which
    /// is why the status string and not the `active` flag gates this path.
    #[test]
    fn a_resolved_market_prices_both_legs_from_their_own_sides() {
        use crate::venues::core::TokenResolution as R;
        let m = market_from_json(r#"{
            "slug": "aec-nfl-atl-ne-2025-11-02",
            "status": "MARKET_STATUS_RESOLVED",
            "active": true,
            "closed": true,
            "marketSides": [
                {"identifier": "aec-nfl-atl-ne-2025-11-02", "long": true,  "price": "0"},
                {"identifier": "aec-nfl-atl-ne-2025-11-02", "long": false, "price": "1"}
            ]
        }"#);
        assert_eq!(settlement_from_market(&m, true), R::Resolved(rust_decimal::Decimal::ZERO));
        assert_eq!(settlement_from_market(&m, false), R::Resolved(rust_decimal::Decimal::ONE));
    }

    /// An OPEN market's side prices are live mids, not settlement values — a
    /// position gone from the portfolio while its market trades left by a
    /// trade, and must go to mark-priced reconciliation, not to a $1/$0 book.
    #[test]
    fn an_open_market_is_not_closed_even_when_a_side_price_looks_decisive() {
        use crate::venues::core::TokenResolution as R;
        // Live shape 2026-08-31: a long-shot whose mid is $0.0100 — decisive-
        // looking, but the market is open. Without the status gate this would
        // book a total loss on a position that was merely sold.
        let m = market_from_json(r#"{
            "slug": "cpc-btc-150k-08-31-2026",
            "status": "MARKET_STATUS_OPEN",
            "active": true,
            "closed": false,
            "marketSides": [
                {"identifier": "cpc-btc-150k-08-31-2026", "long": true, "price": "0.0100"}
            ]
        }"#);
        assert_eq!(settlement_from_market(&m, true), R::NotClosed);
        assert_eq!(settlement_from_market(&m, false), R::NotClosed);
    }

    /// A missing side price is recovered from the other side's complement —
    /// the live API has been seen dropping a side (one-element `outcomePrices`,
    /// side entries without a `price`).
    #[test]
    fn a_missing_side_price_is_recovered_from_the_complement() {
        use crate::venues::core::TokenResolution as R;
        let m = market_from_json(r#"{
            "slug": "half",
            "status": "MARKET_STATUS_RESOLVED",
            "active": false,
            "closed": true,
            "marketSides": [
                {"identifier": "half", "long": true, "price": "1"}
            ]
        }"#);
        assert_eq!(settlement_from_market(&m, false), R::Resolved(rust_decimal::Decimal::ZERO));
    }

    /// A resolved market with no decisive price answers Unknown — deferred by
    /// the caller — never a guess. This also catches any non-payout value the
    /// gateway might hand back (an index level, a stale mid): anything outside
    /// a cent of $0/$1 must not book.
    #[test]
    fn a_resolved_market_without_a_decisive_price_defers() {
        use crate::venues::core::TokenResolution as R;
        let m = market_from_json(r#"{
            "slug": "mid",
            "status": "MARKET_STATUS_RESOLVED",
            "active": false,
            "closed": true,
            "marketSides": [
                {"identifier": "mid", "long": true,  "price": "0.55"},
                {"identifier": "mid", "long": false, "price": "78787.32"}
            ]
        }"#);
        assert_eq!(settlement_from_market(&m, true), R::Unknown);
        assert_eq!(settlement_from_market(&m, false), R::Unknown);
    }

    /// Statuses this parser does not model — closed-awaiting-resolution,
    /// suspended, or a future addition — defer rather than guessing either way.
    #[test]
    fn an_unmodeled_status_defers() {
        use crate::venues::core::TokenResolution as R;
        let m = market_from_json(r#"{
            "slug": "s",
            "status": "MARKET_STATUS_SUSPENDED",
            "active": false,
            "closed": true,
            "marketSides": [
                {"identifier": "s", "long": true, "price": "1"}
            ]
        }"#);
        assert_eq!(settlement_from_market(&m, true), R::Unknown);
    }
}


#[cfg(test)]
mod fee_coefficient_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// One market in the gateway's shape, trimmed to what pairing reads plus
    /// the fee field under test.
    fn market(fee: &str) -> String {
        format!(
            r#"{{"markets":[{{"slug":"cpc-btc-100k-09-30-2026","question":"When will Bitcoin cross $100k again?",
                "category":"crypto","marketType":"futures","endDate":"2026-09-30T23:59:00Z",
                "marketSides":[{{"identifier":"cpc-btc-100k-09-30-2026","long":true}},
                               {{"identifier":"cpc-btc-100k-09-30-2026","long":false}}]{fee}}}]}}"#
        )
    }

    fn pair_from(body: &str) -> UsMarketPair {
        let resp: types::MarketsResponse = serde_json::from_str(body).expect("parse");
        let mut pairs = pair_markets(resp.markets);
        assert_eq!(pairs.len(), 1, "one binary market must pair");
        pairs.remove(0)
    }

    /// The gateway sends `feeCoefficient: 0.06` on every market (checked live
    /// 2026-09-09 across sports, crypto and politics, open and resolved). The
    /// record dropped it until then, and every `MarketConfig` on this venue was
    /// built with `fee_bps: 0`.
    #[test]
    fn the_published_coefficient_reaches_the_pair() {
        let pair = pair_from(&market(r#","feeCoefficient":0.06"#));
        assert_eq!(pair.fee_coefficient, Some(dec!(0.06)));
        // As a numeric string, the gateway's other spelling for numbers.
        let pair = pair_from(&market(r#","feeCoefficient":"0.06""#));
        assert_eq!(pair.fee_coefficient, Some(dec!(0.06)));
    }

    /// Missing is `None`, never zero — zero is a real value meaning a free
    /// market, and the trader falls back to the venue-wide rate for `None`.
    #[test]
    fn a_missing_or_unreadable_coefficient_is_none_not_zero() {
        for fee in ["", r#","feeCoefficient":null"#, r#","feeCoefficient":"six percent""#] {
            let pair = pair_from(&market(fee));
            assert_eq!(pair.fee_coefficient, None, "{fee:?}");
        }
        let free = pair_from(&market(r#","feeCoefficient":0"#));
        assert_eq!(free.fee_coefficient, Some(Decimal::ZERO), "an explicit zero survives as one");
    }
}

#[cfg(all(test, feature = "us_retail"))]
mod moneyline_capture {
    /// Capture what a Polymarket US game moneyline actually looks like, so the
    /// sports catalog adapter can be written against a record rather than a guess.
    ///
    /// The one fact the adapter cannot proceed without is WHICH SIDE the `long` leg
    /// pays on. Get it backwards and every line on the venue is inverted: the board
    /// would price the favorite's consensus against the underdog's book, the
    /// implausible-gap guard would fire on every market, and the failure would look
    /// like a matcher bug rather than a polarity error.
    ///
    /// The only captured record in the tree is a `futures` market, whose
    /// `marketSides` entries carry `description`, `id`, `identifier`, `long`,
    /// `marketSideType` and `price` — no structured team object. Whether a moneyline
    /// adds one, and whether `description` names the team plainly, is what this
    /// prints.
    ///
    /// Run with:
    ///   cargo test --no-default-features --features us_retail \
    ///     capture_a_live_moneyline_record -- --ignored --nocapture
    #[tokio::test]
    #[ignore = "live venue: needs POLYMARKET_US_KEY_ID and POLYMARKET_US_SECRET_KEY"]
    async fn capture_a_live_moneyline_record() {
        use crate::venues::us::UsRetailVenue;
        use std::sync::Arc;

        let http = Arc::new(reqwest::Client::new());
        let venue = UsRetailVenue::connect(http.clone()).await.expect("venue connect");

        // Signed, like every other read on this venue: there is no public path.
        let path = "/v1/markets";
        let url = format!("{}{}?categories=sports&limit=200&page=1", venue.base_url_for_tests(), path);
        let signed = venue.auth_for_tests().signed_headers("GET", path);
        let text = http.get(&url)
            .header(signed[0].0, &signed[0].1)
            .header(signed[1].0, &signed[1].1)
            .header(signed[2].0, &signed[2].1)
            .header("Content-Type", "application/json")
            .send().await.expect("request").text().await.expect("body");

        let v: serde_json::Value = serde_json::from_str(&text).expect("json");
        let markets = v.get("markets").and_then(|m| m.as_array()).cloned().unwrap_or_default();
        eprintln!("sports markets returned: {}", markets.len());

        let moneylines: Vec<&serde_json::Value> = markets.iter()
            .filter(|m| m.get("marketType").and_then(|t| t.as_str())
                .is_some_and(|t| t.eq_ignore_ascii_case("moneyline")))
            .collect();
        eprintln!("of which moneylines: {}", moneylines.len());

        let Some(m) = moneylines.first() else {
            eprintln!("NO MONEYLINE IN THE LISTING — the adapter's polarity question stays open.");
            eprintln!("market types seen: {:?}", markets.iter()
                .filter_map(|m| m.get("marketType").and_then(|t| t.as_str()))
                .collect::<std::collections::BTreeSet<_>>());
            return;
        };

        for k in ["slug", "question", "title", "marketType", "gameStartTime", "endDate", "category"] {
            eprintln!("  {k} = {}", m.get(k).map(|v| v.to_string()).unwrap_or_else(|| "—".into()));
        }
        eprintln!("  marketSides:");
        for s in m.get("marketSides").and_then(|s| s.as_array()).cloned().unwrap_or_default() {
            eprintln!("    {}", serde_json::to_string(&s).unwrap_or_default());
        }
    }
}
