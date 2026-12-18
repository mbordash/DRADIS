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

//! [E130] Baskets: one viper decision made of 2 to 4 legs on different
//! markets, held and scored as one position.
//!
//! A script returns
//!
//! ```text
//! #{ basket: [ #{ market: "self", side: "yes", price: 0.48, shares: 5 },
//!              #{ market: "peer:eth-open:ultra", side: "no", price: 0.47, shares: 5 } ],
//!    reason: "..." }
//! ```
//!
//! and a leg's `market` is one the engine has a live book for: `self` (the
//! viper's own market), `peer:<squadron_id>:<hourly|window|ultra>` (as in
//! `ctx.peers`) or `watch:<name>:<strike>` (a rung of a declared
//! `strike_ladder` watch, the strike as `ctx.watch.<name>.rungs[i].strike`).
//!
//! This module parses the legs and prices each against the engine's own books
//! (never the script's numbers), refusing the whole basket on the first leg
//! that cannot be bought as asked. Nothing here writes or orders.

use chrono::{DateTime, Utc};
use rhai::{Dynamic, Map};
use rust_decimal::Decimal;

use super::adapter::{check_buy, CheckedBuy};
use super::runtime::Side;
use crate::orchestrator::strategy::StrategyContext;
use crate::venues::core::MarketId;

pub const MIN_LEGS: usize = 2;
pub const MAX_LEGS: usize = 4;

/// Where a leg trades.
#[derive(Debug, Clone, PartialEq)]
pub enum LegRef {
    Own,
    Peer { squadron: String, role: String },
    Watch { name: String, strike: Decimal },
}

impl LegRef {
    pub fn parse(s: &str) -> Result<Self, String> {
        let s = s.trim();
        if s == "self" { return Ok(Self::Own); }
        let parts: Vec<&str> = s.split(':').collect();
        match parts.as_slice() {
            ["peer", sq, role] if !sq.is_empty() => {
                if !matches!(*role, "hourly" | "window" | "ultra") {
                    return Err(format!("leg market '{s}': the role must be hourly, window or ultra"));
                }
                Ok(Self::Peer { squadron: sq.to_string(), role: role.to_string() })
            }
            ["watch", name, strike] if !name.is_empty() => {
                let k: Decimal = strike.trim().parse()
                    .map_err(|_| format!("leg market '{s}': '{strike}' is not a strike"))?;
                Ok(Self::Watch { name: name.to_string(), strike: k })
            }
            _ => Err(format!("leg market '{s}' must be \"self\", \"peer:<squadron>:<role>\" or \"watch:<name>:<strike>\"")),
        }
    }
}

/// One leg as the script asked for it.
#[derive(Debug, Clone, PartialEq)]
pub struct LegSpec {
    pub market: LegRef,
    /// The script's text for the market, for reasons and the ledger.
    pub label: String,
    pub side: Side,
    pub price: Decimal,
    pub shares: Decimal,
}

/// What the engine knows about a leg's market and side: enough to price,
/// order and settle it.
#[derive(Debug, Clone, PartialEq)]
pub struct LegQuote {
    /// The coin of the leg's own market.
    pub asset: String,
    pub market_name: String,
    pub condition_id: String,
    pub token: MarketId,
    /// The market's other side, for the live netting check: a leg is refused
    /// while any position, of any viper, is open on either side.
    pub other_token: MarketId,
    pub fee_bps: u32,
    pub is_neg_risk: bool,
    /// The market as one key for both its sides (its YES token): two legs on
    /// one market, the same side twice or both sides (a box that only pays
    /// fees), are refused.
    pub market_key: String,
    pub close: Option<DateTime<Utc>>,
    pub ask: Decimal,
    pub ask_depth: Decimal,
    /// Age of the leg's book; `None` where no feed has stamped it.
    pub book_age_ms: Option<i64>,
}

/// A leg priced and checked: what paper records or live orders.
#[derive(Debug, Clone, PartialEq)]
pub struct PricedLeg {
    pub spec: LegSpec,
    pub quote: LegQuote,
    pub buy: CheckedBuy,
}

impl PricedLeg {
    pub fn cost(&self) -> Decimal { self.buy.price * self.buy.shares + self.buy.fee }
}

fn decimal(m: &Map, key: &str, leg: usize) -> Result<Decimal, String> {
    let v = m.get(key).filter(|v| !v.is_unit()).ok_or_else(|| format!("basket leg {leg} needs '{key}'"))?;
    if let Ok(d) = v.as_decimal() { return Ok(d); }
    if let Ok(i) = v.as_int() { return Ok(Decimal::from(i)); }
    Err(format!("basket leg {leg}: '{key}' must be a number, got {}", v.type_name()))
}

/// The legs of a `basket:` value.
pub fn parse(v: &Dynamic) -> Result<Vec<LegSpec>, String> {
    let Some(arr) = v.clone().try_cast::<rhai::Array>() else {
        return Err("'basket' must be an array of legs".into());
    };
    if arr.len() < MIN_LEGS || arr.len() > MAX_LEGS {
        return Err(format!("a basket has {MIN_LEGS} to {MAX_LEGS} legs, got {}", arr.len()));
    }
    arr.into_iter().enumerate().map(|(i, leg)| {
        let Some(m) = leg.try_cast::<Map>() else { return Err(format!("basket leg {i} must be a map")) };
        if m.contains_key("take_profit") {
            return Err(format!("basket leg {i}: a basket is held to settlement; no take_profit on a leg"));
        }
        let label = m.get("market").filter(|v| !v.is_unit()).map(|v| v.to_string())
            .ok_or_else(|| format!("basket leg {i} needs 'market'"))?;
        let market = LegRef::parse(&label)?;
        let side = match m.get("side").map(|v| v.to_string().to_ascii_lowercase()).as_deref() {
            Some("yes") => Side::Yes,
            Some("no") => Side::No,
            other => return Err(format!("basket leg {i}: 'side' must be \"yes\" or \"no\", got {other:?}")),
        };
        Ok(LegSpec { market, label, side, price: decimal(&m, "price", i)?, shares: decimal(&m, "shares", i)? })
    }).collect()
}

/// The viper's own market as a leg.
fn own_quote(ctx: &StrategyContext, side: Side, now: DateTime<Utc>) -> Result<LegQuote, String> {
    let m = &ctx.market;
    let s = &ctx.snapshot;
    if m.market_close_time.is_some_and(|t| t <= now) {
        return Err(format!("{} has closed", m.market_name));
    }
    let (token, other_token, ask, depth, fee_bps) = match side {
        Side::Yes => (m.yes_token.clone(), m.no_token.clone(), s.yes_ask, s.yes_ask_depth, m.yes_fee_bps),
        Side::No => (m.no_token.clone(), m.yes_token.clone(), s.no_ask, s.no_ask_depth, m.no_fee_bps),
    };
    Ok(LegQuote {
        asset: super::peers::asset_of(ctx),
        market_name: m.market_name.clone(),
        condition_id: m.condition_id.clone(),
        token,
        other_token,
        fee_bps,
        is_neg_risk: m.is_neg_risk,
        market_key: m.yes_token.as_str().to_string(),
        close: m.market_close_time,
        ask,
        ask_depth: depth,
        book_age_ms: crate::helpers::book_clock::last_for_tokens(m.yes_token.as_str(), m.no_token.as_str())
            .map(|t| (now - t).num_milliseconds().max(0)),
    })
}

/// The plain account a basket is checked against.
pub struct Budget {
    pub paper: bool,
    pub exposure: Decimal,
    pub max_exposure: Decimal,
    pub collateral: Option<Decimal>,
}

/// Price every leg against the engine's books and check it as a buy, in the
/// script's order; the first leg that fails refuses the basket. `watch` names
/// the viper's declared watches (a `watch:` leg must name one).
pub fn price(ctx: &StrategyContext, legs: &[LegSpec], watch: &[super::manifest::WatchSpec],
             budget: &Budget, now: DateTime<Utc>) -> Result<Vec<PricedLeg>, String> {
    // A live leg is whole shares everywhere: Polymarket International signs
    // a buy for whole shares, so a fractional size could never fill whole.
    let whole = crate::venues::venue_name() != "intl_clob" || !budget.paper;
    let min_shares = crate::venues::min_order_shares();
    let asset = super::peers::asset_of(ctx);
    let mut out: Vec<PricedLeg> = Vec::with_capacity(legs.len());
    let mut keys: Vec<String> = Vec::new();
    let mut spent = Decimal::ZERO;
    for (i, spec) in legs.iter().enumerate() {
        let quote = match &spec.market {
            LegRef::Own => own_quote(ctx, spec.side, now),
            LegRef::Peer { squadron, role } => super::peers::leg_quote(squadron, role, spec.side, now),
            LegRef::Watch { name, strike } => {
                match watch.iter().find(|w| &w.name == name) {
                    Some(w) if w.kind == "strike_ladder" => super::watch::rung_quote(&asset, *strike, spec.side, now),
                    Some(w) => Err(format!("watch '{name}' is a {} watch, not a ladder", w.kind)),
                    None => Err(format!("this viper declares no watch named '{name}'")),
                }
            }
        }.map_err(|e| format!("leg {i} ({}): {e}", spec.label))?;
        if quote.close.is_some_and(|t| t <= now) {
            return Err(format!("leg {i} ({}): {} has closed", spec.label, quote.market_name));
        }
        // A leg's book age is the time since that book last CHANGED: on a
        // push feed a quiet book is still current, so age is recorded with
        // the leg, not refused on (refusing would admit baskets only while
        // every leg is moving). A script that wants fresh books bounds
        // `book_age_ms` itself, as it reads it in ctx.peers and ctx.watch.
        let key = quote.market_key.clone();
        if keys.contains(&key) {
            return Err(format!("leg {i} ({}): two legs on one market", spec.label));
        }
        keys.push(key);
        // Each leg is a buy like any other: on the venue's price grid, at most
        // two ticks over the ask, whole contracts where the venue trades them,
        // at least the venue minimum, inside the cap with the legs before it.
        let buy = check_buy(
            spec.side, spec.price, spec.shares, None, quote.ask, quote.ask_depth, budget.paper,
            budget.exposure + spent, budget.max_exposure, None,
            budget.collateral.map(|c| c - spent), whole, min_shares,
        ).map_err(|e| format!("leg {i} ({}): {e}", spec.label))?;
        // A basket is the legs at the sizes asked or nothing: a single paper
        // buy is cut to the ask's depth, a basket leg is refused instead, so
        // its legs stay matched.
        let asked = if whole { spec.shares.floor() } else { spec.shares.round_dp(2) };
        if buy.shares < asked {
            return Err(format!("leg {i} ({}): the ask {} shows only {} of the {asked} contracts asked",
                               spec.label, quote.ask, quote.ask_depth));
        }
        spent += buy.price * buy.shares + buy.fee;
        out.push(PricedLeg { spec: spec.clone(), quote, buy });
    }
    Ok(out)
}

/// The basket's cost: every leg's price times shares plus its fee.
pub fn cost(legs: &[PricedLeg]) -> Decimal { legs.iter().map(PricedLeg::cost).sum() }

/// The spread between the freshest and the oldest leg book, in ms: how far
/// apart in time the prices the basket was decided on are.
pub fn book_age_spread_ms(legs: &[PricedLeg]) -> Option<i64> {
    let ages: Vec<i64> = legs.iter().filter_map(|l| l.quote.book_age_ms).collect();
    Some(ages.iter().max()? - ages.iter().min()?)
}

pub fn new_id(script: &str, squadron: &str, now: DateTime<Utc>) -> String {
    format!("b-{script}-{squadron}-{}", now.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn leg(market: &str, side: &str) -> Dynamic {
        let mut m = Map::new();
        m.insert("market".into(), market.into());
        m.insert("side".into(), side.into());
        m.insert("price".into(), Dynamic::from_decimal(dec!(0.5)));
        m.insert("shares".into(), (5 as rhai::INT).into());
        Dynamic::from_map(m)
    }

    #[test]
    fn leg_markets_parse_and_bad_ones_say_why() {
        assert_eq!(LegRef::parse("self").unwrap(), LegRef::Own);
        assert_eq!(LegRef::parse("peer:eth-open:ultra").unwrap(), LegRef::Peer { squadron: "eth-open".into(), role: "ultra".into() });
        assert_eq!(LegRef::parse("watch:ladder:99999.99").unwrap(), LegRef::Watch { name: "ladder".into(), strike: dec!(99999.99) });
        assert!(LegRef::parse("peer:eth-open:daily").unwrap_err().contains("hourly, window or ultra"));
        assert!(LegRef::parse("watch:ladder:abc").unwrap_err().contains("not a strike"));
        assert!(LegRef::parse("eth").is_err());
    }

    #[test]
    fn a_basket_has_two_to_four_legs_and_no_take_profit() {
        let two: rhai::Array = vec![leg("self", "yes"), leg("peer:eth-open:ultra", "NO")];
        let legs = parse(&Dynamic::from_array(two)).unwrap();
        assert_eq!((legs.len(), legs[1].side), (2, Side::No));
        assert!(parse(&Dynamic::from_array(vec![leg("self", "yes")])).unwrap_err().contains("2 to 4 legs"));
        assert!(parse(&Dynamic::from_array(vec![leg("self", "yes"); 5])).unwrap_err().contains("2 to 4 legs"));
        let mut tp = leg("self", "yes").cast::<Map>();
        tp.insert("take_profit".into(), Dynamic::from_decimal(dec!(0.9)));
        assert!(parse(&Dynamic::from_array(vec![Dynamic::from_map(tp), leg("peer:a:hourly", "no")])).unwrap_err().contains("no take_profit"));
        assert!(parse(&Dynamic::from_array(vec![leg("self", "up"), leg("peer:a:hourly", "no")])).unwrap_err().contains("'side'"));
        assert!(parse(&Dynamic::from("x")).unwrap_err().contains("array"));
    }

    #[test]
    fn a_script_returning_a_basket_needs_level_two() {
        let m: super::super::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": "bx", "display_name": "B", "classes": ["crypto"], "max_exposure_usdc": 5 })).unwrap();
        assert_eq!(super::super::store::needed_api_level(&m, "fn entry(ctx) { #{ basket: [] } }\nfn exit(ctx, pos) { () }"), 2);
        assert_eq!(super::super::store::needed_api_level(&m, "fn entry(ctx) { #{ hold: \"basket: later\" } }\nfn exit(ctx, pos) { () }"), 1);
        assert_eq!(super::super::store::needed_api_level(&m, "fn entry(ctx) { #{ \"basket\": [] } }\nfn exit(ctx, pos) { () }"), 2);
        assert_eq!(super::super::store::needed_api_level(&m, "fn entry(ctx) { let m = #{}; m.basket = []; m }\nfn exit(ctx, pos) { () }"), 2);
    }
}
