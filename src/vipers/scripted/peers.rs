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

//! [E130] `ctx.peers`: every squadron's markets, as each squadron's loop last
//! saw them, for script vipers that read more than one market.
//!
//! Every venue loop publishes its tick's `StrategyContext` here (intl
//! `patrol_impl.rs`, Kalshi and Polymarket US `trader.rs`), and a script reads
//!
//! ```text
//! ctx.peers["eth-open"].ultra.yes.ask
//! ```
//!
//! Shape, per squadron id (the script's own squadron included):
//!
//! ```text
//! #{ squadron_id, asset, market_class, oracle, age_ms,
//!    hourly: #{ market_name, strike, secs_to_close, window_secs, book_age_ms,
//!               yes: #{ bid, ask, bid_depth, ask_depth, obi }, no: #{ .. } },
//!    window: #{ .. }, ultra: #{ .. } }
//! ```
//!
//! The reading rule is the price feed's: a value or `()`, never a default.
//! - A squadron whose loop has not published for [`PEER_MAX_AGE_MS`] (stood
//!   down, rotating, or stalled) reads `()` as a whole.
//! - A role the squadron does not fly, or whose book is empty, reads `()`.
//! - `oracle` is `()` without a live price feed (B95: never a zero price).
//! - `book_age_ms` is the time since the venue last changed that book,
//!   stamped at the feed handler ([`crate::helpers::book_clock`]); `()` where
//!   no feed has said. A quiet book on a push feed is still current. On
//!   Polymarket International, which keeps one book per outcome token, it is
//!   the newer of the two.
//! - A market that has closed reads `()`; so does a side nobody is bidding
//!   (`bid`) or selling (`ask`): the engine's sentinels are not prices.
//! - Each market appears under one role: a 15-minute primary is `ultra`
//!   (with `hourly` then `()`), and `window` is `()` unless the squadron has a
//!   window market of its own. `ultra` on Kalshi exists only while that
//!   squadron flies its ultra-short market.
//!
//! Read-only: a script trades only its own squadron's markets. Peers are for
//! deciding, not ordering (baskets are Phase 2).

use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

use chrono::{DateTime, Utc};
use rhai::{Dynamic, Map};
use rust_decimal::Decimal;

use crate::orchestrator::strategy::StrategyContext;
use crate::state::{MarketConfig, MarketSnapshot};

/// A squadron that has not published for this long reads `()`. The loops tick
/// every 50 ms; three seconds covers a slow tick and a rotation's pause
/// without showing a stood-down squadron's last book as live.
pub const PEER_MAX_AGE_MS: i64 = 3_000;
/// A squadron silent for this long is left out of `ctx.peers` altogether.
const FORGET_AFTER_SECS: i64 = 600;
/// A primary market this short (or shorter) is a 15-minute market and is filed
/// under `ultra`, whatever slot the loop carries it in.
const ULTRA_MAX_WINDOW_SECS: i64 = 900;

#[derive(Debug, Clone, PartialEq)]
struct SideView {
    bid: Decimal,
    ask: Decimal,
    bid_depth: Decimal,
    ask_depth: Decimal,
    obi: Decimal,
}

#[derive(Debug, Clone, PartialEq)]
struct RoleView {
    market_name: String,
    strike: Option<Decimal>,
    close: Option<DateTime<Utc>>,
    window_secs: Option<i64>,
    book_at: Option<DateTime<Utc>>,
    yes: SideView,
    no: SideView,
    /// [E130 baskets] What a basket leg on this market is ordered and settled
    /// by. Internal: never rendered into `ctx.peers`.
    condition_id: String,
    yes_token: crate::venues::core::MarketId,
    no_token: crate::venues::core::MarketId,
    yes_fee_bps: u32,
    no_fee_bps: u32,
    is_neg_risk: bool,
}

#[derive(Debug, Clone)]
struct Peer {
    asset: String,
    market_class: Option<String>,
    oracle: Option<Decimal>,
    published: DateTime<Utc>,
    hourly: Option<RoleView>,
    window: Option<RoleView>,
    ultra: Option<RoleView>,
}

static PEERS: OnceLock<RwLock<HashMap<String, Peer>>> = OnceLock::new();

fn peers() -> &'static RwLock<HashMap<String, Peer>> {
    PEERS.get_or_init(|| RwLock::new(HashMap::new()))
}

fn role(m: &MarketConfig, s: &MarketSnapshot, whole_book: bool) -> Option<RoleView> {
    let has_book = s.yes_ask < Decimal::ONE || s.no_ask < Decimal::ONE
        || s.yes_bid > Decimal::ZERO || s.no_bid > Decimal::ZERO;
    // Intl's placeholder when a squadron has no hourly market is token 0 with
    // the empty default feed, which `has_book` already refuses.
    if !has_book || m.yes_token.as_str().is_empty() || m.yes_token.as_str() == "0" {
        return None;
    }
    Some(RoleView {
        market_name: m.market_name.clone(),
        strike: m.strike_price,
        close: m.market_close_time,
        window_secs: m.window_secs,
        book_at: crate::helpers::book_clock::last_for_tokens(m.yes_token.as_str(), m.no_token.as_str()),
        yes: SideView { bid: s.yes_bid, ask: s.yes_ask, bid_depth: s.yes_bid_depth, ask_depth: s.yes_ask_depth, obi: s.yes_obi(whole_book) },
        no: SideView { bid: s.no_bid, ask: s.no_ask, bid_depth: s.no_bid_depth, ask_depth: s.no_ask_depth, obi: s.no_obi(whole_book) },
        condition_id: m.condition_id.clone(),
        yes_token: m.yes_token.clone(),
        no_token: m.no_token.clone(),
        yes_fee_bps: m.yes_fee_bps,
        no_fee_bps: m.no_fee_bps,
        is_neg_risk: m.is_neg_risk,
    })
}

/// The asset a squadron trades, as scripts see it (`btc`, or the market class
/// for a squadron with no crypto underlying).
pub fn asset_of(ctx: &StrategyContext) -> String {
    ctx.crypto_filter.to_lowercase()
}

/// Publish this tick's view of the squadron. Called by every venue loop right
/// after it builds the tick's context.
pub fn publish(ctx: &StrategyContext) {
    let whole = ctx.dynamic_config.obi_use_whole_book;
    let oracle = (ctx.has_price_feed && ctx.snapshot.oracle_price > Decimal::ZERO).then_some(ctx.snapshot.oracle_price);
    // Each market appears under one role only. The loops alias the primary
    // into the window slot when there is no window market (and intl's
    // single-market arbitrage does the same), and on Kalshi a squadron whose
    // primary is the 15-minute market carries it in the ultra slot too.
    let primary = ctx.market.yes_token.as_str();
    let primary_is_ultra = ctx.ultra_market.as_ref().is_some_and(|u| u.yes_token.as_str() == primary)
        || ctx.market.window_secs.is_some_and(|w| w > 0 && w <= ULTRA_MAX_WINDOW_SECS);
    let primary_view = role(&ctx.market, &ctx.snapshot, whole);
    let window = match (&ctx.maker_market, &ctx.maker_snapshot) {
        (Some(m), Some(s)) if m.yes_token.as_str() != primary => role(m, s, whole),
        _ => None,
    };
    let ultra = if primary_is_ultra {
        primary_view.clone()
    } else {
        match (&ctx.ultra_market, &ctx.ultra_snapshot) {
            (Some(m), Some(s)) => role(m, s, whole),
            _ => None,
        }
    };
    let peer = Peer {
        asset: asset_of(ctx),
        market_class: ctx.market_class.clone(),
        oracle,
        published: Utc::now(),
        hourly: if primary_is_ultra { None } else { primary_view },
        window,
        ultra,
    };
    let mut map = match peers().write() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    map.insert(ctx.squadron_id.clone(), peer);
}

fn d(x: Decimal) -> Dynamic { Dynamic::from_decimal(x) }
fn opt<T>(x: Option<T>, g: impl FnOnce(T) -> Dynamic) -> Dynamic { x.map(g).unwrap_or(Dynamic::UNIT) }

/// A side with nobody bidding has bid `()`, and one with nobody selling has
/// ask `()`: the engine's internal sentinels (bid 0, ask 1 at depth 0) are
/// not prices, and a mid taken over them reads as a lean.
fn side_value(s: &SideView) -> Dynamic {
    let mut x = Map::new();
    let no_bid = s.bid <= Decimal::ZERO && s.bid_depth <= Decimal::ZERO;
    let no_ask = s.ask >= Decimal::ONE && s.ask_depth <= Decimal::ZERO;
    x.insert("bid".into(), if no_bid { Dynamic::UNIT } else { d(s.bid) });
    x.insert("ask".into(), if no_ask { Dynamic::UNIT } else { d(s.ask) });
    x.insert("bid_depth".into(), d(s.bid_depth));
    x.insert("ask_depth".into(), d(s.ask_depth));
    x.insert("obi".into(), d(s.obi));
    Dynamic::from_map(x)
}

/// `()` once the market has closed: a loop still holding positions keeps
/// publishing a settled book (0.99 / 0.01), which is not a live price.
fn role_value(r: &RoleView, now: DateTime<Utc>) -> Dynamic {
    if r.close.is_some_and(|t| t <= now) {
        return Dynamic::UNIT;
    }
    let mut x = Map::new();
    x.insert("market_name".into(), r.market_name.clone().into());
    x.insert("strike".into(), opt(r.strike, d));
    x.insert("secs_to_close".into(), opt(r.close, |t| Dynamic::from_int((t - now).num_seconds())));
    x.insert("window_secs".into(), opt(r.window_secs, Dynamic::from_int));
    x.insert("book_age_ms".into(), opt(r.book_at, |t| Dynamic::from_int((now - t).num_milliseconds().max(0))));
    x.insert("yes".into(), side_value(&r.yes));
    x.insert("no".into(), side_value(&r.no));
    Dynamic::from_map(x)
}

fn peer_value(id: &str, p: &Peer, now: DateTime<Utc>) -> Dynamic {
    let age_ms = (now - p.published).num_milliseconds().max(0);
    if age_ms > PEER_MAX_AGE_MS {
        return Dynamic::UNIT;
    }
    let mut x = Map::new();
    x.insert("squadron_id".into(), id.to_string().into());
    x.insert("asset".into(), p.asset.clone().into());
    x.insert("market_class".into(), opt(p.market_class.clone(), Dynamic::from));
    x.insert("oracle".into(), opt(p.oracle, d));
    x.insert("age_ms".into(), Dynamic::from_int(age_ms));
    x.insert("hourly".into(), opt(p.hourly.as_ref(), |r| role_value(r, now)));
    x.insert("window".into(), opt(p.window.as_ref(), |r| role_value(r, now)));
    x.insert("ultra".into(), opt(p.ultra.as_ref(), |r| role_value(r, now)));
    Dynamic::from_map(x)
}

/// `ctx.peers`: squadron id → view, or `()` for a squadron gone quiet.
pub fn ctx_value() -> Dynamic {
    let now = Utc::now();
    // Copied out under the lock and turned into script values after it, so a
    // reader never holds up a loop's publish.
    let live: Vec<(String, Peer)> = {
        let map = match peers().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        map.iter()
            .filter(|(_, p)| (now - p.published).num_seconds() <= FORGET_AFTER_SECS)
            .map(|(id, p)| (id.clone(), p.clone()))
            .collect()
    };
    let mut out = Map::new();
    for (id, p) in &live {
        out.insert(id.as_str().into(), peer_value(id, p, now));
    }
    Dynamic::from_map(out)
}

/// [E130 baskets] A basket leg on `squadron`'s `role` market (`hourly`,
/// `window` or `ultra`), read under the same rules as `ctx.peers`: a squadron
/// silent past [`PEER_MAX_AGE_MS`], a role it does not fly, a closed market,
/// or a side nobody is selling is an error saying which.
pub fn leg_quote(squadron: &str, role_name: &str, side: super::runtime::Side, now: DateTime<Utc>)
    -> Result<super::basket::LegQuote, String>
{
    let p = {
        let map = match peers().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        map.get(squadron).cloned()
    };
    let Some(p) = p else { return Err(format!("no squadron '{squadron}' in ctx.peers")) };
    if (now - p.published).num_milliseconds() > PEER_MAX_AGE_MS {
        return Err(format!("squadron '{squadron}' has not published for over {} s", PEER_MAX_AGE_MS / 1000));
    }
    let r = match role_name {
        "hourly" => p.hourly.as_ref(),
        "window" => p.window.as_ref(),
        "ultra" => p.ultra.as_ref(),
        other => return Err(format!("'{other}' is not a peer role (hourly, window or ultra)")),
    };
    let Some(r) = r else { return Err(format!("squadron '{squadron}' has no {role_name} market")) };
    if r.close.is_some_and(|t| t <= now) {
        return Err(format!("{} has closed", r.market_name));
    }
    // A 15-minute market lists before its window opens; it is not trading yet.
    if let (Some(close), Some(w)) = (r.close, r.window_secs) {
        if w > 0 && now < close - chrono::Duration::seconds(w) {
            return Err(format!("{}'s window has not opened", r.market_name));
        }
    }
    let (sv, token, other_token, fee_bps) = match side {
        super::runtime::Side::Yes => (&r.yes, r.yes_token.clone(), r.no_token.clone(), r.yes_fee_bps),
        super::runtime::Side::No => (&r.no, r.no_token.clone(), r.yes_token.clone(), r.no_fee_bps),
    };
    let no_ask = sv.ask >= Decimal::ONE && sv.ask_depth <= Decimal::ZERO;
    if no_ask || sv.ask <= Decimal::ZERO || sv.ask >= Decimal::ONE {
        return Err(format!("no {} ask on {}", side.as_str().to_uppercase(), r.market_name));
    }
    Ok(super::basket::LegQuote {
        asset: p.asset.clone(),
        market_name: r.market_name.clone(),
        condition_id: r.condition_id.clone(),
        token,
        other_token,
        fee_bps,
        is_neg_risk: r.is_neg_risk,
        market_key: r.yes_token.as_str().to_string(),
        close: r.close,
        ask: sv.ask,
        ask_depth: sv.ask_depth,
        book_age_ms: r.book_at.map(|t| (now - t).num_milliseconds().max(0)),
    })
}

/// Does a script read `ctx.peers`? Only those get it built (a plain substring
/// test: a mention in a comment just costs the build).
pub fn reads_peers(source: &str) -> bool {
    source.contains("peers")
}

/// Take a squadron out of `ctx.peers` (its loop ended). Without this its last
/// book would read as live until [`PEER_MAX_AGE_MS`] passed.
pub fn retire(squadron_id: &str) {
    let mut map = match peers().write() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    map.remove(squadron_id);
}

/// Retires the squadron when the loop that publishes it returns, by any path.
pub struct RetireOnDrop(pub String);

impl Drop for RetireOnDrop {
    fn drop(&mut self) {
        retire(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn side(bid: Decimal, ask: Decimal) -> SideView {
        SideView { bid, ask, bid_depth: dec!(10), ask_depth: dec!(20), obi: dec!(0) }
    }

    fn view() -> RoleView {
        RoleView {
            market_name: "ETH 15m".into(), strike: Some(dec!(3000)), close: None, window_secs: Some(900),
            book_at: None, yes: side(dec!(0.47), dec!(0.49)), no: side(dec!(0.51), dec!(0.53)),
            condition_id: "eth-15m".into(), yes_token: crate::venues::core::MarketId::new("eth-15m#yes"),
            no_token: crate::venues::core::MarketId::new("eth-15m#no"), yes_fee_bps: 0, no_fee_bps: 0, is_neg_risk: false,
        }
    }

    fn peer(published: DateTime<Utc>) -> Peer {
        Peer { asset: "eth".into(), market_class: Some("crypto".into()), oracle: None, published,
               hourly: None, window: None, ultra: Some(view()) }
    }

    #[test]
    fn a_fresh_peer_shows_its_roles_and_unflown_roles_read_unit() {
        let now = Utc::now();
        let v = peer_value("eth-open", &peer(now), now).cast::<Map>();
        assert_eq!(v["asset"].clone().into_string().unwrap(), "eth");
        assert!(v["oracle"].is_unit(), "no price feed: (), never 0");
        assert!(v["hourly"].is_unit() && v["window"].is_unit());
        let ultra = v["ultra"].clone().cast::<Map>();
        assert!(ultra["book_age_ms"].is_unit(), "no feed stamp: ()");
        assert!(ultra["secs_to_close"].is_unit());
        let yes = ultra["yes"].clone().cast::<Map>();
        assert_eq!(yes["ask"].clone().as_decimal().unwrap(), dec!(0.49));
    }

    #[test]
    fn a_closed_market_and_an_empty_side_read_unit() {
        let now = Utc::now();
        let mut r = view();
        r.close = Some(now - chrono::Duration::seconds(1));
        assert!(role_value(&r, now).is_unit(), "a settled book is not a live price");
        r.close = Some(now + chrono::Duration::seconds(60));
        r.yes = SideView { bid: dec!(0.69), ask: dec!(1), bid_depth: dec!(5), ask_depth: dec!(0), obi: dec!(1) };
        r.no = SideView { bid: dec!(0), ask: dec!(0.31), bid_depth: dec!(0), ask_depth: dec!(5), obi: dec!(-1) };
        let v = role_value(&r, now).cast::<Map>();
        let yes = v["yes"].clone().cast::<Map>();
        assert!(yes["ask"].is_unit(), "nobody selling: (), not 1");
        assert_eq!(yes["bid"].clone().as_decimal().unwrap(), dec!(0.69));
        assert!(v["no"].clone().cast::<Map>()["bid"].is_unit(), "nobody bidding: (), not 0");
    }

    #[test]
    fn only_scripts_that_mention_peers_get_them() {
        assert!(reads_peers("let b = ctx.peers[\"btc-open\"];"));
        assert!(!reads_peers("fn entry(ctx) { () } fn exit(ctx, pos) { () }"));
    }

    #[test]
    fn a_quiet_squadron_reads_unit() {
        let now = Utc::now();
        let old = now - chrono::Duration::milliseconds(PEER_MAX_AGE_MS + 1);
        assert!(peer_value("eth-open", &peer(old), now).is_unit());
    }

    #[test]
    fn book_age_counts_from_the_feed_stamp() {
        let now = Utc::now();
        let mut r = view();
        r.book_at = Some(now - chrono::Duration::milliseconds(250));
        r.close = Some(now + chrono::Duration::seconds(120));
        let v = role_value(&r, now).cast::<Map>();
        assert_eq!(v["book_age_ms"].as_int().unwrap(), 250);
        assert_eq!(v["secs_to_close"].as_int().unwrap(), 120);
    }

    #[test]
    fn an_empty_book_is_no_role() {
        let m = MarketConfig {
            yes_token: crate::venues::core::MarketId::new("T#yes"), no_token: crate::venues::core::MarketId::new("T#no"),
            market_name: "T".into(), market_close_time: None, strike_price: None, window_secs: None,
            is_neg_risk: false, condition_id: "T".into(), yes_fee_bps: 0, no_fee_bps: 0,
        };
        let s = MarketSnapshot {
            yes_bid: dec!(0), yes_bid_depth: dec!(0), yes_ask: dec!(1), yes_ask_depth: dec!(0),
            no_bid: dec!(0), no_bid_depth: dec!(0), no_ask: dec!(1), no_ask_depth: dec!(0),
            yes_bid_depth_total: dec!(0), yes_ask_depth_total: dec!(0),
            no_bid_depth_total: dec!(0), no_ask_depth_total: dec!(0),
            oracle_price: dec!(0), velocity: dec!(0), velocity_1s: dec!(0), acceleration: dec!(0),
            funding_rate: dec!(0), oracle_drift_60m: dec!(0), oracle_drift_10m: dec!(0), hist_vol: dec!(0),
            institutional_pulse: dec!(0), tide_coherence: dec!(0), tradfi_velocity: dec!(0), macro_coherence: dec!(0),
            vix_proxy: dec!(0), vix_velocity: dec!(0), oi_delta_pct: dec!(0), cvd_ratio: dec!(0),
            secs_to_expiry: 0, timestamp: Utc::now(),
        };
        assert!(role(&m, &s, false).is_none());
        let mut s2 = s.clone();
        s2.yes_ask = dec!(0.6);
        assert!(role(&m, &s2, false).is_some());
    }
}
