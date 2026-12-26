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

//! `ScriptedStrategy`: one operator script behind the `Strategy` trait.
//!
//! A script can only ask. Every check that protects money is here, in Rust,
//! because the engine has no central one: `Strategy::max_exposure` is a label
//! in the startup log, and each built-in viper enforces its own budget and
//! drawdown check (B91 was Anchor forgetting the latter). So, whatever the
//! script returns:
//!
//! * **Paper unless live.** With the viper's own Live switch off, nothing
//!   reaches the order path: the viper trades in its paper ledger
//!   (`paper.rs`). With it on, orders go out as real ones only while the
//!   instance is live too; on a simulated instance they are the instance's
//!   ordinary simulated orders.
//! * **Exposure cap.** Open cost basis plus the new order, fee included, must
//!   fit the smaller of the manifest's cap and the operator's. An order that
//!   does not fit is refused, not resized.
//! * **Daily drawdown.** Real-money entries stop with every other viper's.
//! * **Order sanity.** A price strictly inside (0, 1) on the tick, at least the
//!   venue's minimum size, only this squadron's market, one position per side,
//!   and a sale only of what this viper holds.
//!
//! Script errors, malformed returns and refusals become the viper's refusal
//! reason on its card. Nothing a script does can panic the patrol.

use std::collections::HashMap;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use tracing::{info, warn};

use chrono::Utc;

use crate::config;
use crate::helpers::dynamic_config::CustomViperConfig;
use crate::helpers::viper_status;
use crate::orchestrator::strategy::{Strategy, StrategyContext};
use crate::state::{OrderParams, StrategySignal, StrategyStatus};
use crate::venues::core::{MarketId, TimeInForce};

use super::context::{self, Account, PosView};
use super::paper::{self, PaperRow};
use super::runtime::{self, Action, Side};
use super::store::{self, Script};

pub struct ScriptedStrategy {
    script: String,
    name: String,
}

/// A script context built on first use, at most once.
struct LazyCtx<'a> {
    cell: std::sync::OnceLock<rhai::Map>,
    build: Box<dyn Fn() -> rhai::Map + Send + Sync + 'a>,
}

impl<'a> LazyCtx<'a> {
    fn new(build: impl Fn() -> rhai::Map + Send + Sync + 'a) -> Self {
        Self { cell: std::sync::OnceLock::new(), build: Box::new(build) }
    }

    fn get(&self) -> &rhai::Map {
        self.cell.get_or_init(|| (self.build)())
    }
}

impl ScriptedStrategy {
    pub fn new(script: &str) -> Self {
        Self { script: script.to_string(), name: store::strategy_name(script) }
    }
}

/// How this viper's orders are handled right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// The paper ledger; nothing reaches the order path.
    Paper,
    /// The order path, simulated or real as the instance is.
    Orders { ghost: bool },
}

/// [E95] Why a script holds when its squadron does not fly its market.
pub fn no_market_reason(role: crate::orchestrator::strategy::MarketRole) -> String {
    use crate::orchestrator::strategy::MarketRole;
    match role {
        MarketRole::UltraShort => "no ultra-short market on this squadron (this venue lists none for it, or the ultra-short market is off)".into(),
        MarketRole::Window => "no window market on this squadron".into(),
        MarketRole::Hourly => "no market".into(),
    }
}

/// The refusal while the squadron's price feed has no price yet [B95].
pub const ORACLE_UNKNOWN: &str = "oracle price unknown (the price feed has not printed yet)";

pub fn mode(cfg: &CustomViperConfig, instance_ghost: bool) -> Mode {
    // [E102a] Live on the instance, but paper on a squadron that says so.
    if cfg.live && !cfg.paper_here { Mode::Orders { ghost: instance_ghost } } else { Mode::Paper }
}

/// A buy, checked and sized; what the adapter will actually do.
#[derive(Debug, Clone, PartialEq)]
pub struct CheckedBuy {
    pub side: Side,
    pub price: Decimal,
    pub shares: Decimal,
    pub fee: Decimal,
    pub take_profit: Option<Decimal>,
}

/// The most a taker order's limit may sit past the touch: two ticks.
pub const MAX_SLIPPAGE: Decimal = rust_decimal_macros::dec!(0.02);

/// [E130] `ctx.basket`: the open basket among `rows` (a viper holds at most
/// one per squadron), or `()`. `rows` are the open rows, so `legs` and `cost`
/// are the legs not yet settled: a leg that has settled leaves the list.
pub fn basket_value(rows: &[PaperRow], now: chrono::DateTime<Utc>) -> rhai::Dynamic {
    let Some(id) = rows.iter().filter(|r| r.closed_at.is_none()).find_map(|r| r.basket_id.clone()) else {
        return rhai::Dynamic::UNIT;
    };
    let mut legs: Vec<&PaperRow> = rows.iter().filter(|r| r.basket_id.as_deref() == Some(id.as_str())).collect();
    legs.sort_by_key(|r| r.leg_index.unwrap_or(0));
    let d = rhai::Dynamic::from_decimal;
    let arr: rhai::Array = legs.iter().map(|r| {
        let mut m = rhai::Map::new();
        m.insert("market_name".into(), r.market.clone().into());
        m.insert("side".into(), r.side.to_ascii_lowercase().into());
        m.insert("shares".into(), d(r.shares));
        m.insert("avg_entry".into(), d(r.entry_price));
        m.insert("secs_to_close".into(), r.close_time.map_or(rhai::Dynamic::UNIT, |t| rhai::Dynamic::from_int((t - now).num_seconds())));
        rhai::Dynamic::from_map(m)
    }).collect();
    let mut m = rhai::Map::new();
    m.insert("id".into(), id.into());
    m.insert("cost".into(), d(legs.iter().map(|r| r.cost()).sum()));
    m.insert("opened_secs_ago".into(), rhai::Dynamic::from_int(legs.first().map_or(0, |r| (now - r.opened_at).num_seconds())));
    m.insert("legs".into(), rhai::Dynamic::from_array(arr));
    rhai::Dynamic::from_map(m)
}

/// [E130] A live basket's legs as rows `basket_value` reads, per (squadron,
/// script), refreshed at most every two seconds from `open_positions`.
type LiveBaskets = HashMap<(String, String), (std::time::Instant, Vec<PaperRow>)>;

fn live_baskets() -> &'static std::sync::Mutex<LiveBaskets> {
    static L: std::sync::OnceLock<std::sync::Mutex<LiveBaskets>> = std::sync::OnceLock::new();
    L.get_or_init(Default::default)
}

async fn refresh_live_basket(strategy: &str, script: &str, squadron: &str) {
    let key = (squadron.to_string(), script.to_string());
    if live_baskets().lock().unwrap_or_else(|p| p.into_inner()).get(&key).is_some_and(|(at, _)| at.elapsed().as_secs() < 2) {
        return;
    }
    let rows = crate::helpers::db::live_basket_rows(strategy, squadron).await.into_iter()
        .map(|(token, market, side, px, n, fee, ts, basket, leg)| PaperRow {
            id: 0, script: script.to_string(), squadron_id: squadron.to_string(), condition_id: String::new(),
            token_id: token, market, side, opened_at: chrono::DateTime::parse_from_rfc3339(&ts).map(|t| t.with_timezone(&Utc)).unwrap_or_else(|_| Utc::now()),
            close_time: None, entry_price: px.parse().unwrap_or_default(), shares: n.parse().unwrap_or_default(),
            entry_fee: fee.and_then(|f| f.parse().ok()).unwrap_or_default(), take_profit: None, entry_reason: String::new(),
            script_hash: String::new(), closed_at: None, exit_price: None, exit_fee: None, exit_reason: None, close_hash: None,
            pnl: None, basket_id: Some(basket), leg_index: Some(leg), leg_asset: None, leg_book_age_ms: None,
        }).collect();
    live_baskets().lock().unwrap_or_else(|p| p.into_inner()).insert(key, (std::time::Instant::now(), rows));
}

fn live_basket_cached(squadron: &str, script: &str) -> Vec<PaperRow> {
    live_baskets().lock().unwrap_or_else(|p| p.into_inner())
        .get(&(squadron.to_string(), script.to_string())).map(|(_, r)| r.clone()).unwrap_or_default()
}

/// Everything about a buy the adapter decides, with the book and the viper's
/// budget as plain values so it can be checked without a squadron.
#[allow(clippy::too_many_arguments)]
pub fn check_buy(
    side: Side, price: Decimal, shares: Decimal, take_profit: Option<Decimal>,
    ask: Decimal, ask_depth: Decimal, paper: bool,
    exposure: Decimal, max_exposure: Decimal, held: Option<Side>,
    collateral: Option<Decimal>, whole_contracts: bool, min_shares: Decimal,
) -> Result<CheckedBuy, String> {
    let s = side.as_str().to_uppercase();
    // One position per market: holding both sides of one market is a box
    // that only pays the fees, and the intl patrol refuses it anyway.
    if let Some(h) = held {
        return Err(format!("already holds {} on this market", h.as_str().to_uppercase()));
    }
    // The limit is the script's price on the venue's grid at the ask
    // (`taker_price_step`: a whole cent, or a tenth of a cent where Kalshi
    // quotes one), capped at `MAX_SLIPPAGE` over the ask below.
    //
    // A venue that quotes finer than a cent (Kalshi: $0.9720) puts the ask
    // between cents. A script buying AT that ask must not be rounded below it
    // and refused as unfillable (production 2026-11-08 00:41 ET: "buy price
    // 0.97 is below the NO ask 0.9720"); and it must not be sent out at the
    // next whole cent either, because a FAK at that cent fills whatever has
    // arrived up to it: with a 0.99 limit the closing sniper's 0.985 cap let 9
    // of 145 fills land at 0.9853-0.9872 (2026-11-20..25). On the venue's own
    // grid the limit is the ask's level, which fills at the ask or not at all,
    // and the script asks again next tick.
    // A price from 0.995 to just under $1 rounds to $1 on a cent grid; it is
    // a buy at the ask like any other, so it takes the same path. [B106] Where
    // the grid is a tenth of a cent the limit stays under $1; elsewhere the
    // refusal below stands, because the order would go out at a whole cent. A
    // price of $1 or more is refused below.
    let step = crate::venues::taker_price_step(ask);
    let mut price_r = (price / step).round() * step;
    if price >= ask && price < Decimal::ONE && (price_r < ask || price_r >= Decimal::ONE) {
        price_r = (ask / step).ceil() * step;
    }
    if price_r <= Decimal::ZERO || price_r >= Decimal::ONE {
        return Err(format!("buy price {price} is not inside (0, 1)"));
    }
    if ask <= Decimal::ZERO || ask >= Decimal::ONE {
        return Err(format!("no {s} ask to buy from"));
    }
    if price_r < ask {
        return Err(format!("buy price {price_r} is below the {s} ask {ask}: a taker order would not fill"));
    }
    let mut shares = if whole_contracts { shares.floor() } else { shares.round_dp(2) };
    // A taker fills at the ask, and only as deep as the ask is. The paper
    // ledger fills what a real order would; a real FAK does this itself, up
    // to its limit, which is never more than `MAX_SLIPPAGE` over the ask: a
    // script asking 0.95 against an ask of 0.42 would otherwise sweep the book,
    // and the paper ledger (filling at the ask) would flatter it.
    // The cap itself sits on the venue's grid where it lands: two ticks over
    // an ask of 0.095 is 0.115, which is between whole cents.
    let limit = price_r.min(on_grid_down(ask + MAX_SLIPPAGE));
    let fill_price = if paper { ask } else { limit };
    if paper && ask_depth > Decimal::ZERO && shares > ask_depth {
        shares = if whole_contracts { ask_depth.floor() } else { ask_depth.round_dp(2) };
    }
    if shares < min_shares {
        // The ask had no depth to fill even one contract: say so, rather than
        // "0 shares is under the venue minimum", which reads as a sizing error.
        if paper && ask_depth > Decimal::ZERO && ask_depth < min_shares {
            return Err(format!("the {s} ask {ask} shows only {ask_depth} contracts, under the venue minimum {min_shares}: nothing to fill"));
        }
        return Err(format!("{shares} shares is under the venue minimum {min_shares}"));
    }
    let fee = crate::venues::taker_fee_per_share(fill_price) * shares;
    let cost = fill_price * shares + fee;
    if exposure + cost > max_exposure {
        return Err(format!(
            "exposure cap: ${exposure:.2} open + ${cost:.2} for this order is over ${max_exposure:.2}"
        ));
    }
    if let Some(c) = collateral {
        if cost > c {
            return Err(format!("collateral ${c:.2} does not cover ${cost:.2}"));
        }
    }
    let take_profit = match take_profit {
        None => None,
        Some(tp) => {
            let tp = on_grid_nearest(tp);
            if tp <= fill_price || tp >= Decimal::ONE {
                return Err(format!("take_profit {tp} must be above the entry {fill_price} and below 1"));
            }
            Some(tp)
        }
    };
    Ok(CheckedBuy { side, price: fill_price, shares, fee, take_profit })
}

/// Take-profits of positions held through the order path, by (squadron,
/// script) then token. Kalshi and Polymarket US have no resting exit
/// (`MakerRestingExit` is a no-op there), so the adapter watches the bid and
/// sells as a taker when it reaches the target, the same on every venue and in
/// the paper ledger.
///
/// The target stays armed until the viper no longer holds the token: a sale
/// that does not fill (a FAK miss, the venue loop backing off, a partial fill)
/// is simply tried again next tick. It is written to `script_take_profit` so a
/// restart does not drop it, and read back the first time a (squadron, script)
/// is seen.
#[derive(Default)]
struct TpBook {
    loaded: bool,
    by_token: HashMap<String, (Decimal, chrono::DateTime<Utc>)>,
}

fn tp_books() -> &'static std::sync::Mutex<HashMap<(String, String), TpBook>> {
    static M: std::sync::OnceLock<std::sync::Mutex<HashMap<(String, String), TpBook>>> = std::sync::OnceLock::new();
    M.get_or_init(Default::default)
}

fn tp_lock() -> std::sync::MutexGuard<'static, HashMap<(String, String), TpBook>> {
    tp_books().lock().unwrap_or_else(|p| p.into_inner())
}

/// A target armed this recently is kept even though its position has not
/// appeared yet: the entry is in flight.
const TP_FILL_GRACE_SECS: i64 = 300;

async fn tp_load(pool: &sqlx::SqlitePool, sq: &str, script: &str) {
    let key = (sq.to_string(), script.to_string());
    if tp_lock().get(&key).is_some_and(|b| b.loaded) { return; }
    let rows: Vec<(String, f64)> = sqlx::query_as(
        "SELECT token_id, take_profit FROM script_take_profit WHERE squadron_id = ? AND script = ?"
    ).bind(sq).bind(script).fetch_all(pool).await.unwrap_or_default();
    let mut m = tp_lock();
    let b = m.entry(key).or_default();
    if b.loaded { return; }
    // [B79] The prune's grace counts from this read, not from when the target was
    // set: after a restart a 15-minute position comes back a few ticks later.
    let now = Utc::now();
    for (t, tp) in rows {
        b.by_token.entry(t).or_insert((Decimal::from_f64_retain(tp).unwrap_or_default().round_dp(4), now));
    }
    b.loaded = true;
}

fn tp_get(sq: &str, script: &str, token: &str) -> Option<Decimal> {
    tp_lock().get(&(sq.to_string(), script.to_string())).and_then(|b| b.by_token.get(token)).map(|(t, _)| *t)
}

async fn tp_set(pool: Option<&sqlx::SqlitePool>, sq: &str, script: &str, token: &str, tp: Option<Decimal>) {
    {
        let mut m = tp_lock();
        let b = m.entry((sq.to_string(), script.to_string())).or_default();
        match tp {
            Some(t) => { b.by_token.insert(token.to_string(), (t, Utc::now())); }
            None => { b.by_token.remove(token); }
        }
    }
    let Some(pool) = pool else { return };
    let _ = match tp {
        Some(t) => sqlx::query(
            "INSERT INTO script_take_profit (squadron_id, script, token_id, take_profit, set_at) VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(squadron_id, script, token_id) DO UPDATE SET take_profit = excluded.take_profit, set_at = excluded.set_at"
        ).bind(sq).bind(script).bind(token).bind(t.to_f64().unwrap_or(0.0)).bind(Utc::now().to_rfc3339())
            .execute(pool).await,
        None => sqlx::query("DELETE FROM script_take_profit WHERE squadron_id = ? AND script = ? AND token_id = ?")
            .bind(sq).bind(script).bind(token).execute(pool).await,
    };
}

/// Disarm the targets of tokens this viper no longer holds, past the grace an
/// in-flight entry needs.
async fn tp_prune(pool: Option<&sqlx::SqlitePool>, sq: &str, script: &str, held: &[String]) {
    let now = Utc::now();
    let stale: Vec<String> = tp_lock().get(&(sq.to_string(), script.to_string()))
        .map(|b| b.by_token.iter()
            .filter(|(t, (_, at))| !held.contains(t) && (now - *at).num_seconds() > TP_FILL_GRACE_SECS)
            .map(|(t, _)| t.clone()).collect())
        .unwrap_or_default();
    for t in stale { tp_set(pool, sq, script, &t, None).await; }
}

/// This strategy's open cost basis in `open_positions` across every database,
/// fee estimated at the taker rate, with the (squadron, token) of every row it
/// counted so a reservation whose position has landed stops counting twice
/// [E102b]. Read at most every two seconds per strategy: the entry tick runs
/// every 50 ms.
async fn db_exposure_landed(strategy: &str) -> (Decimal, Landed) {
    type Entry = (std::time::Instant, Decimal, Landed);
    static CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<String, Entry>>> = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    if let Some((at, v, l)) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(strategy) {
        if at.elapsed().as_secs() < 2 { return (*v, l.clone()); }
    }
    let mut total = Decimal::ZERO;
    let mut landed = Landed::new();
    for pool in crate::helpers::db::all_pools() {
        let rows: Vec<(String, String, Option<String>, String)> = sqlx::query_as(
            "SELECT entry_price, shares, squadron_id, token_id FROM open_positions WHERE strategy = ?")
            .bind(strategy).fetch_all(&pool).await.unwrap_or_default();
        for (p, n, sq, tok) in rows {
            landed.insert((sq.unwrap_or_default(), tok));
            let (Ok(p), Ok(n)) = (p.parse::<Decimal>(), n.parse::<Decimal>()) else { continue };
            total += p * n + crate::venues::taker_fee_per_share(p) * n;
        }
    }
    cache.lock().unwrap_or_else(|p| p.into_inner()).insert(strategy.to_string(), (std::time::Instant::now(), total, landed.clone()));
    (total, landed)
}

/// (squadron, token) pairs this viper already holds in the ledger or a loop's
/// position map.
pub type Landed = std::collections::HashSet<(String, String)>;

/// [E102b] `db_exposure_landed` for one squadron.
async fn db_exposure_here(strategy: &str, squadron: &str) -> Decimal {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<HashMap<(String, String), (std::time::Instant, Decimal)>>> = std::sync::OnceLock::new();
    let cache = CACHE.get_or_init(Default::default);
    let key = (strategy.to_string(), squadron.to_string());
    if let Some((at, v)) = cache.lock().unwrap_or_else(|p| p.into_inner()).get(&key) {
        if at.elapsed().as_secs() < 2 { return *v; }
    }
    let mut total = Decimal::ZERO;
    for pool in crate::helpers::db::all_pools() {
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT entry_price, shares FROM open_positions WHERE strategy = ? AND squadron_id = ?")
            .bind(strategy).bind(squadron).fetch_all(&pool).await.unwrap_or_default();
        for (p, n) in rows {
            let (Ok(p), Ok(n)) = (p.parse::<Decimal>(), n.parse::<Decimal>()) else { continue };
            total += p * n + crate::venues::taker_fee_per_share(p) * n;
        }
    }
    cache.lock().unwrap_or_else(|p| p.into_inner()).insert(key, (std::time::Instant::now(), total));
    total
}

/// [E102b] How long a live entry's reserved cost counts against the cap if
/// nothing releases it: past a slow fill and the 2 s exposure cache. It stops
/// counting earlier once its position is in the ledger or a position map, and
/// a venue loop releases it when it drops or fails to fill the entry.
pub const RESERVATION_SECS: u64 = 15;

/// One live entry in flight: (script, squadron, token) -> (cost, when).
type Reservations = HashMap<(String, String, String), (Decimal, std::time::Instant)>;

fn reservations() -> &'static std::sync::Mutex<Reservations> {
    static R: std::sync::OnceLock<std::sync::Mutex<Reservations>> = std::sync::OnceLock::new();
    R.get_or_init(Default::default)
}

/// Pure rule behind [`reserve_entry`]: `reserved` and `reserved_here` are the
/// other live reservations of this script, in total and on this squadron.
pub fn entry_fits(
    exposure: Decimal, exposure_here: Decimal, reserved: Decimal, reserved_here: Decimal, cost: Decimal,
    max_exposure: Decimal, max_here: Option<Decimal>,
) -> Result<(), String> {
    if exposure + reserved + cost > max_exposure {
        return Err(format!(
            "exposure cap: ${exposure:.2} open + ${reserved:.2} in flight + ${cost:.2} for this order is over ${max_exposure:.2}"
        ));
    }
    if let Some(cap) = max_here {
        if exposure_here + reserved_here + cost > cap {
            return Err(format!(
                "squadron cap: ${exposure_here:.2} open here + ${reserved_here:.2} in flight + ${cost:.2} for this order is over this squadron's ${cap:.2} (Cap here on this squadron's script card)"
            ));
        }
    }
    Ok(())
}

/// Check the caps with every other live reservation counted, and reserve (or
/// refresh) this entry's own, atomically: two squadrons cannot both pass on one
/// tick. Keyed by (script, squadron, token), so a script re-asking each tick
/// refreshes its reservation instead of stacking it or blocking itself, and a
/// reservation whose position has `landed` no longer counts.
#[allow(clippy::too_many_arguments)]
pub fn reserve_entry(
    script: &str, squadron: &str, token: &str, landed: &Landed,
    exposure: Decimal, exposure_here: Decimal, cost: Decimal,
    max_exposure: Decimal, max_here: Option<Decimal>,
) -> Result<(), String> {
    let mut r = reservations().lock().unwrap_or_else(|p| p.into_inner());
    r.retain(|_, (_, at)| at.elapsed().as_secs() < RESERVATION_SECS);
    let me = (script.to_string(), squadron.to_string(), token.to_string());
    let others = r.iter().filter(|((s, q, t), _)| {
        s == script && (q.as_str(), t.as_str()) != (squadron, token) && !landed.contains(&(q.clone(), t.clone()))
    });
    let (mut reserved, mut reserved_here) = (Decimal::ZERO, Decimal::ZERO);
    for ((_, q, _), (c, _)) in others {
        reserved += *c;
        if q == squadron { reserved_here += *c; }
    }
    // [E130] A basket of this script still being sent holds its whole cost.
    if let Some((_, q, c)) = super::basket_exec::in_flight(script) {
        reserved += c;
        if q == squadron { reserved_here += c; }
    }
    entry_fits(exposure, exposure_here, reserved, reserved_here, cost, max_exposure, max_here)?;
    r.insert(me, (cost, std::time::Instant::now()));
    Ok(())
}

/// [E130] A live basket leg inside its market's last this-many seconds is
/// refused: a failed basket needs a market still trading to sell back into.
pub const BASKET_MIN_SECS_TO_CLOSE: i64 = 120;

/// [E130] After a basket's rows are written: a reservation for its cost that
/// lapses on its own in [`RESERVATION_SECS`], bridging the exposure cache.
pub fn hold_after_basket(script: &str, squadron: &str, id: &str, cost: Decimal) {
    let mut r = reservations().lock().unwrap_or_else(|p| p.into_inner());
    r.insert((script.to_string(), squadron.to_string(), format!("basket:{id}")), (cost, std::time::Instant::now()));
}

/// [E130] A loop dropped a basket at its gates: free the in-flight slot.
pub fn release_basket(signal: &StrategySignal) {
    if let StrategySignal::Basket(b) = signal { super::basket_exec::end(&b.script, &b.id); }
}

/// [E102b] Free a script entry's reservation: the venue loop dropped it or it
/// filled nothing. `strategy` is the strategy name (`Script:<name>`); anything
/// else is ignored, so a loop can call this for every dropped entry.
pub fn release_reservation(strategy: &str, squadron: &str, token: &str) {
    let Some(script) = strategy.strip_prefix(super::store::NAME_PREFIX) else { return };
    let mut r = reservations().lock().unwrap_or_else(|p| p.into_inner());
    r.remove(&(script.to_string(), squadron.to_string(), token.to_string()));
}

/// One warning per script per minute, so a broken script does not flood the log.
fn warn_throttled(script: &str, msg: &str) {
    if throttle_ok(script, 60) { warn!("📜 Script viper '{script}': {msg}"); }
}

/// Whether a throttled warning under `key` may print now (at most once per
/// `secs`).
fn throttle_ok(key: &str, secs: u64) -> bool {
    static LAST: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> = std::sync::OnceLock::new();
    let mut m = LAST.get_or_init(Default::default).lock().unwrap_or_else(|p| p.into_inner());
    if m.get(key).is_none_or(|t| t.elapsed().as_secs() >= secs) {
        m.insert(key.to_string(), std::time::Instant::now());
        true
    } else {
        false
    }
}

/// [B107] For an exposure-cap refusal, which cap is in force and where to
/// raise it: the lower of the manifest's and the operator's applies.
fn cap_hint(reason: &str, live: &Live) -> String {
    if !reason.starts_with("exposure cap") { return String::new(); }
    let manifest = live.script.manifest.max_exposure_usdc;
    match live.cfg.max_exposure_usdc {
        Some(own) if own < manifest => format!(" (cap in force: your ${own}, below the manifest's ${manifest}; raise it in the viper's settings)"),
        _ => format!(" (cap in force: the manifest's ${manifest}; raise Max exposure in Build a Viper)"),
    }
}

struct Live {
    script: std::sync::Arc<Script>,
    cfg: CustomViperConfig,
    mode: Mode,
    max_exposure: Decimal,
}

impl ScriptedStrategy {
    fn reason(&self, ctx: &StrategyContext, r: &str) {
        viper_status::report_reason(&ctx.crypto_filter, &self.name, r);
    }

    /// [B173] File the call just made, straight after it (see `last_ops`).
    fn note_call(&self, ctx: &StrategyContext, live: &Live, error: Option<&String>) {
        store::note_call(&ctx.squadron_id, &self.script, &live.script.hash, runtime::last_ops(), error.map(String::as_str));
    }

    /// [B173] A return the function may not make: the script's fault too.
    fn wrong_return(&self, ctx: &StrategyContext, live: &Live, msg: &str) {
        self.reason(ctx, msg);
        store::note_call(&ctx.squadron_id, &self.script, &live.script.hash, 0, Some(msg));
    }

    /// The script, its settings and its mode, whether or not it may enter
    /// here. Exits need only this: a viper switched off, or taken off live,
    /// still manages what it holds.
    fn settings(&self, ctx: &StrategyContext) -> Option<Live> {
        let script = store::get(&self.script)?;
        let cfg = ctx.dynamic_config.custom_viper(&self.script);
        let instance_ghost = config::GHOST_MODE || ctx.dynamic_config.ghost_mode;
        let max_exposure = cfg.max_exposure_usdc
            .map_or(script.manifest.max_exposure_usdc, |m| m.min(script.manifest.max_exposure_usdc));
        Some(Live { mode: mode(&cfg, instance_ghost), script, cfg, max_exposure })
    }

    /// Why this viper may not open anything here, if it may not.
    fn entry_refusal(live: &Live, ctx: &StrategyContext) -> Option<String> {
        if !live.cfg.enabled {
            return Some(viper_status::DISABLED_IN_CONFIG.into());
        }
        // [E106] Outside its schedule a viper opens nothing; what it holds
        // keeps its exits, which never pass through here.
        if !super::schedule::is_open(&live.cfg.schedule, Utc::now()) {
            return Some(super::schedule::closed_reason(&live.cfg.schedule));
        }
        if !live.script.manifest.runs_on(crate::venues::venue_name()) {
            return Some(format!("not declared for venue {}", crate::venues::venue_name()));
        }
        if let Some(class) = ctx.market_class.as_deref() {
            if !live.script.manifest.classes.iter().any(|c| c == class) {
                return Some(format!("not declared for class {class}"));
            }
        }
        // [B95] A squadron whose price feed has not printed yet reads an oracle
        // of 0. The context gives the script `()` there, but a comparison with
        // `()` is false rather than an error, so `if ctx.oracle > ctx.strike
        // { .. } else { buy }` would still open on it. The engine refuses the
        // entry itself, as Maker and Time Decay do; exits keep running.
        if ctx.has_price_feed && ctx.snapshot.oracle_price <= Decimal::ZERO {
            return Some(ORACLE_UNKNOWN.into());
        }
        // [E95] A market listed ahead of its window (a venue publishes the
        // next 15-minute market before the current one closes): its reference
        // price does not exist yet, so nothing is entered before it opens.
        if live.script.manifest.market == crate::orchestrator::strategy::MarketRole::UltraShort
            && ctx.market_started_at > Utc::now()
        {
            return Some("the market's window has not opened yet".into());
        }
        None
    }

    fn asset(ctx: &StrategyContext) -> String { super::peers::asset_of(ctx) }

    /// This viper's order-path positions: on this squadron, or (for the
    /// exposure cap, which is the viper's, not the squadron's) on every one.
    async fn order_positions(&self, ctx: &StrategyContext, every_squadron: bool) -> Vec<(MarketId, crate::state::Position)> {
        let map = ctx.positions.lock().await;
        map.iter()
            .filter(|(k, _)| k.strategy == self.name && (every_squadron || k.squadron == ctx.squadron_id))
            .map(|(k, p)| (k.market.clone(), p.clone()))
            .collect()
    }

    /// This viper's open cost basis, fees included, across every squadron, and
    /// the side it holds on this squadron's market, if any.
    async fn holdings(&self, ctx: &StrategyContext, paper_mode: bool) -> Option<(Decimal, Decimal, Option<Side>, Landed)> {
        if paper_mode {
            let pool = crate::helpers::db::pool_for(&Self::asset(ctx))?;
            let here = paper::cached_open(&pool, &ctx.squadron_id, &self.script).await;
            let exposure = paper::cached_all(&self.script).iter().map(PaperRow::cost).sum();
            let exposure_here = here.iter().map(PaperRow::cost).sum();
            Some((exposure, exposure_here, here.iter().find_map(|r| Self::side_of(ctx, &r.token_id)), Landed::new()))
        } else {
            // Each market loop (Kalshi, US) and each asset (intl) has its own
            // position map, so the map alone would let the cap multiply by the
            // number of loops. `open_positions` is written by every loop; the
            // larger of the two counts an entry still in flight as well.
            if store::get(&self.script).is_some_and(|s| s.source.contains("basket")) {
                refresh_live_basket(&self.name, &self.script, &ctx.squadron_id).await;
            }
            let here = self.order_positions(ctx, true).await;
            let in_map: Decimal = here.iter().map(|(_, p)| p.avg_entry * p.shares + p.entry_fee).sum();
            let (db_total, mut landed) = db_exposure_landed(&self.name).await;
            let exposure = in_map.max(db_total);
            // Everything a position map already holds has landed too.
            {
                let map = ctx.positions.lock().await;
                for k in map.keys().filter(|k| k.strategy == self.name) {
                    landed.insert((k.squadron.clone(), k.market.as_str().to_string()));
                }
            }
            let mine = self.order_positions(ctx, false).await;
            let here_in_map: Decimal = mine.iter().map(|(_, p)| p.avg_entry * p.shares + p.entry_fee).sum();
            let exposure_here = here_in_map.max(db_exposure_here(&self.name, &ctx.squadron_id).await);
            let held = mine.iter().find_map(|(t, _)| Self::side_of(ctx, t.as_str()));
            Some((exposure, exposure_here, held, landed))
        }
    }

    /// [E95] The market and book a held token trades on, from the squadron's
    /// full context (hourly, window or ultra-short), with its side: exits
    /// follow the position's token, not the market the script enters on.
    fn resolve<'a>(full: &'a StrategyContext, token: &str) -> Option<(Side, &'a crate::state::MarketConfig, &'a crate::state::MarketSnapshot)> {
        let (m, s) = crate::vipers::venue_for_token(full, &MarketId::new(token))?;
        let side = if token == m.yes_token.as_str() { Side::Yes } else { Side::No };
        Some((side, m, s))
    }

    fn bid_fee(m: &crate::state::MarketConfig, s: &crate::state::MarketSnapshot, side: Side) -> (Decimal, u32) {
        match side {
            Side::Yes => (s.yes_bid, m.yes_fee_bps),
            Side::No => (s.no_bid, m.no_fee_bps),
        }
    }

    fn side_of(ctx: &StrategyContext, token: &str) -> Option<Side> {
        if token == ctx.market.yes_token.as_str() { Some(Side::Yes) }
        else if token == ctx.market.no_token.as_str() { Some(Side::No) }
        else { None }
    }

    fn book(ctx: &StrategyContext, side: Side) -> (MarketId, Decimal, Decimal, Decimal, u32) {
        let s = &ctx.snapshot;
        let m = &ctx.market;
        match side {
            Side::Yes => (m.yes_token.clone(), s.yes_bid, s.yes_ask, s.yes_ask_depth, m.yes_fee_bps),
            Side::No => (m.no_token.clone(), s.no_bid, s.no_ask, s.no_ask_depth, m.no_fee_bps),
        }
    }

    fn order(ctx: &StrategyContext, token: MarketId, price: Decimal, shares: Decimal, fee_bps: u32, ghost: bool) -> OrderParams {
        Self::order_on(&ctx.market, token, price, shares, fee_bps, ghost)
    }

    fn order_on(m: &crate::state::MarketConfig, token: MarketId, price: Decimal, shares: Decimal, fee_bps: u32, ghost: bool) -> OrderParams {
        OrderParams {
            token_id: token,
            price,
            shares,
            fee_bps: fee_bps as u16,
            is_neg_risk: m.is_neg_risk,
            market_name: m.market_name.clone(),
            condition_id: m.condition_id.clone(),
            order_type: TimeInForce::Fak,
            post_only: false,
            ghost_mode: ghost,
        }
    }

    async fn paper_summary(&self, ctx: &StrategyContext) {
        if let Some(pool) = crate::helpers::db::pool_for(&Self::asset(ctx)) {
            let s = paper::summary(&pool, &self.script).await;
            viper_status::report_detail(&ctx.crypto_filter, &self.name, Some(format!(
                "paper: {} open, {} closed, {} of {} won, net ${:+.2}", s.open, s.closed, s.wins, s.scored, s.pnl
            )));
        }
    }

    async fn entry(&self, ctx: &StrategyContext) -> StrategySignal {
        let Some(live) = self.settings(ctx) else {
            self.reason(ctx, "script removed");
            viper_status::report_reads(&ctx.crypto_filter, &self.name, None);
            return StrategySignal::NoSignal;
        };
        if let Some(r) = Self::entry_refusal(&live, ctx) {
            self.reason(ctx, &r);
            // Not evaluated, so it read nothing: its card shows no stale reads.
            viper_status::report_reads(&ctx.crypto_filter, &self.name, None);
            return StrategySignal::NoSignal;
        }
        let paper = live.mode == Mode::Paper;
        if !paper && crate::vipers::drawdown_limit_hit(ctx) {
            self.reason(ctx, "daily drawdown limit hit");
            return StrategySignal::NoSignal;
        }
        let asset = Self::asset(ctx);
        let pool = crate::helpers::db::pool_for(&asset);
        let Some((exposure, exposure_here, held, landed)) = self.holdings(ctx, paper).await else {
            self.reason(ctx, "no database for the paper ledger");
            return StrategySignal::NoSignal;
        };

        let cmap = self.context(ctx, &live, exposure);
        store::note_context(&ctx.squadron_id, self.market_role(), &cmap);
        let ast = std::sync::Arc::clone(&live.script.ast);
        let out = store::with_state(&ctx.squadron_id, &self.script, |st| runtime::call_entry(&ast, cmap, st));
        self.note_call(ctx, &live, out.as_ref().err());
        let action = match out {
            Ok(a) => a,
            Err(e) => {
                warn_throttled(&self.script, &e);
                self.reason(ctx, &format!("script error: {e}"));
                return StrategySignal::NoSignal;
            }
        };
        if let Action::Basket { legs, reason } = action {
            return self.basket_entry(ctx, &live, legs, reason, (exposure, exposure_here, held), pool.as_ref()).await;
        }
        let (side, price, shares, tp, why) = match action {
            Action::Hold(r) => {
                self.reason(ctx, r.as_deref().unwrap_or("holding"));
                return StrategySignal::NoSignal;
            }
            Action::Buy { side, price, shares, take_profit, reason } => (side, price, shares, take_profit, reason),
            other => {
                self.wrong_return(ctx, &live, &format!("entry() may only hold or buy, got {other:?}"));
                return StrategySignal::NoSignal;
            }
        };
        // [E109] The venue is not taking orders: no live order can be sent and a
        // paper row against a closed venue would score nothing real. The
        // executor holds live entries too; this stops the side effects first.
        if crate::helpers::venue_status::paused() {
            self.reason(ctx, crate::helpers::venue_status::PAUSED_REASON);
            return StrategySignal::NoSignal;
        }
        let (token, _bid, ask, ask_depth, fee_bps) = Self::book(ctx, side);
        let checked = check_buy(
            side, price, shares, tp, ask, ask_depth, paper, exposure, live.max_exposure, held,
            (!paper).then_some(ctx.available_collateral),
            // Kalshi trades whole contracts and Polymarket US buys go out whole;
            // only the intl CLOB takes fractional entries.
            crate::venues::venue_name() != "intl_clob", crate::venues::min_order_shares(),
        );
        let b = match checked {
            Ok(b) => b,
            // Already holding this market is the one-position rule doing its
            // job (a script that buys and holds asks again every tick), not a
            // buy lost.
            Err(r) if r.starts_with("already holds") => { self.reason(ctx, &r); return StrategySignal::NoSignal; }
            Err(r) => {
                // [B107] The script decided to buy and a check refused it. That
                // is pinned on the card and logged, because it fires only on
                // the few ticks a buy is ready and would otherwise sit under
                // the ledger's top kinds while `last_signal_at` stays empty.
                viper_status::report_buy_refused(&ctx.crypto_filter, &self.name, &r);
                // [E124] Throttled per market: one key per script hid every
                // other squadron's refusal for five minutes, so a cap that
                // turned away three coins in one window logged one line.
                if throttle_ok(&format!("{}#buy-refused#{}", self.script, token.as_str()), 300) {
                    warn!("📜 [{}] {} buy refused on {}: {r}{}", self.name, side.as_str().to_uppercase(),
                          ctx.market.market_name, cap_hint(&r, &live));
                }
                return StrategySignal::NoSignal;
            }
        };
        // [E102b] This squadron's share of the cap, and a reservation of the
        // order's cost taken before it is sent: positions land in the ledger
        // after their fill, so without it two squadrons entering on the same
        // tick would each pass the instance cap against the same open amount.
        // Paper rows are visible the moment they are written and race nothing
        // real, so paper checks the squadron share without reserving.
        let cost = b.price * b.shares + b.fee;
        let fits = if paper {
            entry_fits(exposure, exposure_here, Decimal::ZERO, Decimal::ZERO, cost, live.max_exposure, live.cfg.max_exposure_here_usdc)
        } else {
            reserve_entry(&self.script, &ctx.squadron_id, token.as_str(), &landed, exposure, exposure_here, cost,
                          live.max_exposure, live.cfg.max_exposure_here_usdc)
        };
        if let Err(r) = fits {
            viper_status::report_buy_refused(&ctx.crypto_filter, &self.name, &r);
            if throttle_ok(&format!("{}#buy-refused#{}", self.script, token.as_str()), 300) {
                warn!("📜 [{}] {} buy refused on {}: {r}{}", self.name, side.as_str().to_uppercase(),
                      ctx.market.market_name, cap_hint(&r, &live));
            }
            return StrategySignal::NoSignal;
        }
        let why = why.unwrap_or_else(|| "script entry".into());
        let label = side.as_str().to_uppercase();

        if paper {
            let Some(pool) = pool else { return StrategySignal::NoSignal };
            let mut r = PaperRow {
                id: 0, script: self.script.clone(), squadron_id: ctx.squadron_id.clone(),
                condition_id: ctx.market.condition_id.clone(), token_id: token.as_str().to_string(),
                market: ctx.market.market_name.clone(), side: label.clone(), opened_at: Utc::now(),
                close_time: ctx.market.market_close_time, entry_price: b.price, shares: b.shares,
                entry_fee: b.fee, take_profit: b.take_profit, entry_reason: why.clone(),
                script_hash: live.script.hash.clone(), closed_at: None, exit_price: None,
                exit_fee: None, exit_reason: None, close_hash: None, pnl: None, basket_id: None, leg_index: None, leg_asset: None, leg_book_age_ms: None,
            };
            match paper::insert(&pool, &asset, &r).await {
                Some(id) => {
                    r.id = id;
                    paper::cache_add(&ctx.squadron_id, &self.script, r);
                    info!("📜 [{}] PAPER {label} {} @ ${:.2} (fee ${:.4}) on {}{} — {why} [v{}]",
                          self.name, b.shares, b.price, b.fee, ctx.market.market_name,
                          b.take_profit.map_or(String::new(), |t| format!(", take-profit ${}", fmt_px(t))), live.script.hash);
                    self.paper_summary(ctx).await;
                }
                None => self.reason(ctx, "paper ledger write failed"),
            }
            return StrategySignal::NoSignal;
        }

        let Mode::Orders { ghost } = live.mode else { unreachable!() };
        if let Some(t) = b.take_profit {
            tp_set(pool.as_ref(), &ctx.squadron_id, &self.script, token.as_str(), Some(t)).await;
        }
        info!("📜 [{}] {label} {} @ ${:.2} limit on {}{} — {why} [v{}]{}", self.name, b.shares, b.price,
              ctx.market.market_name, b.take_profit.map_or(String::new(), |t| format!(", take-profit ${}", fmt_px(t))),
              live.script.hash, if ghost { " (simulated)" } else { "" });
        // [E124] The script's own account of this entry rides to the entries
        // ledger with the fill, so the closed trade keeps it; the paper ledger
        // has carried `entry_reason` from the start.
        crate::helpers::metrics::stash_entry_reason(&self.name, token.as_str(), &why);
        StrategySignal::Entry {
            params: Self::order(ctx, token, b.price, b.shares, fee_bps, ghost),
            pair_params: None,
        }
    }

    /// [E130] A basket from `entry()`: every leg priced against the engine's
    /// books and checked, then all legs written at once or none.
    async fn basket_entry(&self, ctx: &StrategyContext, live: &Live, legs: Vec<super::basket::LegSpec>,
                          reason: Option<String>, (exposure, exposure_here, held): (Decimal, Decimal, Option<Side>),
                          pool: Option<&sqlx::SqlitePool>) -> StrategySignal {
        if crate::helpers::venue_status::paused() {
            self.reason(ctx, crate::helpers::venue_status::PAUSED_REASON);
            return StrategySignal::NoSignal;
        }
        // [E130] Baskets go live only with their own switch: a viper live on
        // single buys keeps its baskets on paper until `baskets_live` is on.
        let paper = live.mode == Mode::Paper || !live.cfg.baskets_live;
        if !paper {
            return self.live_basket(ctx, live, legs, reason).await;
        }
        // A live viper's holdings were read from the order path; its paper
        // baskets are checked against its paper ledger.
        let (exposure, exposure_here, held) = if live.mode == Mode::Paper {
            (exposure, exposure_here, held)
        } else {
            match self.holdings(ctx, true).await {
                Some((e, h, s, _)) => (e, h, s),
                None => { self.reason(ctx, "no database for the paper ledger"); return StrategySignal::NoSignal; }
            }
        };
        let Some(pool) = pool else { return StrategySignal::NoSignal };
        // One open basket per viper per squadron: a script that returns its
        // basket every tick holds quietly while it has one.
        let open = paper::cached_open(pool, &ctx.squadron_id, &self.script).await;
        if let Some(b) = open.iter().find_map(|r| r.basket_id.clone()) {
            self.reason(ctx, &format!("already holds basket {b}"));
            return StrategySignal::NoSignal;
        }
        // A single position already held on the viper's own market: a `self`
        // leg would box it or double it.
        if let Some(h) = held.filter(|_| legs.iter().any(|l| l.market == super::basket::LegRef::Own)) {
            self.reason(ctx, &format!("already holds {} on this market; a basket's self leg would add to it", h.as_str().to_uppercase()));
            return StrategySignal::NoSignal;
        }
        let now = Utc::now();
        let budget = super::basket::Budget { paper, exposure, max_exposure: live.max_exposure, collateral: None };
        let priced = match super::basket::price(ctx, &legs, &live.script.manifest.watch, &budget, now) {
            Ok(p) => p,
            Err(r) => {
                let r = format!("basket refused: {r}");
                viper_status::report_buy_refused(&ctx.crypto_filter, &self.name, &r);
                if throttle_ok(&format!("{}#basket-refused#{}", self.script, ctx.squadron_id), 300) {
                    warn!("📜 [{}] {r}{}", self.name, cap_hint(&r, live));
                }
                return StrategySignal::NoSignal;
            }
        };
        // Counted once, as one entry, against the viper's cap and this
        // squadron's share of it.
        let cost = super::basket::cost(&priced);
        if let Err(r) = entry_fits(exposure, exposure_here, Decimal::ZERO, Decimal::ZERO, cost, live.max_exposure, live.cfg.max_exposure_here_usdc) {
            let r = format!("basket refused: {r}");
            viper_status::report_buy_refused(&ctx.crypto_filter, &self.name, &r);
            return StrategySignal::NoSignal;
        }
        let why = reason.unwrap_or_else(|| "script basket".into());
        let id = super::basket::new_id(&self.script, &ctx.squadron_id, now);
        let own_asset = Self::asset(ctx).to_lowercase();
        let rows: Vec<PaperRow> = priced.iter().enumerate().map(|(i, l)| PaperRow {
            id: 0, script: self.script.clone(), squadron_id: ctx.squadron_id.clone(),
            condition_id: l.quote.condition_id.clone(), token_id: l.quote.token.as_str().to_string(),
            market: l.quote.market_name.clone(), side: l.spec.side.as_str().to_uppercase(), opened_at: now,
            close_time: l.quote.close, entry_price: l.buy.price, shares: l.buy.shares, entry_fee: l.buy.fee,
            take_profit: None, entry_reason: why.clone(), script_hash: live.script.hash.clone(),
            closed_at: None, exit_price: None, exit_fee: None, exit_reason: None, close_hash: None, pnl: None,
            basket_id: Some(id.clone()), leg_index: Some(i as i64),
            leg_asset: (l.quote.asset.to_lowercase() != own_asset).then(|| l.quote.asset.to_lowercase()),
            leg_book_age_ms: l.quote.book_age_ms,
        }).collect();
        let Some(ids) = paper::insert_basket(pool, &Self::asset(ctx), &rows).await else {
            self.reason(ctx, "paper ledger write failed");
            return StrategySignal::NoSignal;
        };
        for (mut r, rid) in rows.into_iter().zip(ids) {
            r.id = rid;
            paper::cache_add(&ctx.squadron_id, &self.script, r);
        }
        let legs_text: Vec<String> = priced.iter().map(|l| format!("{} {} @ ${:.3} on {}",
            l.spec.side.as_str().to_uppercase(), l.buy.shares, l.buy.price, l.quote.market_name)).collect();
        info!("📜 [{}] PAPER BASKET {id}: {} (cost ${cost:.2}, leg books {}) — {why} [v{}]",
              self.name, legs_text.join(" + "),
              super::basket::book_age_spread_ms(&priced).map_or("unstamped".into(), |s| format!("{s} ms apart")),
              live.script.hash);
        self.paper_summary(ctx).await;
        StrategySignal::NoSignal
    }

    /// [E130] A live basket: checked and priced here, sent by the loop after
    /// its own entry gates (`basket_exec::run`), never from this tick.
    async fn live_basket(&self, ctx: &StrategyContext, live: &Live, legs: Vec<super::basket::LegSpec>,
                         reason: Option<String>) -> StrategySignal {
        let Mode::Orders { ghost } = live.mode else { return StrategySignal::NoSignal };
        let refuse = |r: String| {
            viper_status::report_buy_refused(&ctx.crypto_filter, &self.name, &r);
            if throttle_ok(&format!("{}#basket-refused#{}", self.script, ctx.squadron_id), 300) {
                warn!("📜 [{}] {r}{}", self.name, cap_hint(&r, live));
            }
            StrategySignal::NoSignal
        };
        if !crate::venues::live_baskets_supported() {
            return refuse(format!("basket refused: live baskets are not available on {} yet; switch this viper's Baskets to Paper", crate::venues::venue_display_name()));
        }
        if let Some((b, _, _)) = super::basket_exec::in_flight(&self.script) {
            self.reason(ctx, &format!("basket {b} is being sent"));
            return StrategySignal::NoSignal;
        }
        if let Some(left) = super::basket_exec::cooling(&self.script) {
            self.reason(ctx, &format!("baskets paused {left}s more: a leg's reported fill never reached the account"));
            return StrategySignal::NoSignal;
        }
        match crate::helpers::db::open_basket_for(&self.name, &ctx.squadron_id).await {
            Ok(Some(b)) => { self.reason(ctx, &format!("already holds basket {b}")); return StrategySignal::NoSignal; }
            Ok(None) => {}
            Err(e) => return refuse(format!("basket refused: could not read the open baskets ({e})")),
        }
        let now = Utc::now();
        let (exposure, mut landed) = db_exposure_landed(&self.name).await;
        let exposure_here = db_exposure_here(&self.name, &ctx.squadron_id).await;
        let budget = super::basket::Budget { paper: false, exposure, max_exposure: live.max_exposure, collateral: Some(ctx.available_collateral) };
        let priced = match super::basket::price(ctx, &legs, &live.script.manifest.watch, &budget, now) {
            Ok(p) => p,
            Err(r) => return refuse(format!("basket refused: {r}")),
        };
        // Time to send every leg and repair: where each fill waits on the
        // account (Polymarket International), a leg can take the confirm
        // window to buy and again to sell back.
        let confirm_secs = crate::venues::fill_confirm().map(|(w, _)| w.as_secs() as i64).unwrap_or(0);
        let min_secs = BASKET_MIN_SECS_TO_CLOSE + 2 * confirm_secs * priced.len() as i64;
        // A venue that nets folds a leg into any position on its market, the
        // viper's own or another's: refused, on either side.
        for l in &priced {
            let tokens = [l.quote.token.as_str(), l.quote.other_token.as_str()];
            match crate::helpers::db::tokens_in_use(&tokens).await {
                Ok(false) => {}
                Ok(true) => return refuse(format!("basket refused: a position is already open on {} (any viper, either side)", l.quote.market_name)),
                Err(e) => return refuse(format!("basket refused: could not check {} for open positions ({e})", l.quote.market_name)),
            }
            // Time to repair: a leg inside its market's last two minutes is
            // refused, so a failed basket can still sell what it bought.
            if l.quote.close.is_none_or(|c| (c - now).num_seconds() < min_secs) {
                return refuse(format!("basket refused: {} closes within {min_secs}s (or has no known close), too late to repair a failed basket", l.quote.market_name));
            }
        }
        // The whole basket, entry fees and the taker fee of selling every leg
        // back, against the cap before the first leg goes out.
        let cost = super::basket::cost(&priced)
            + priced.iter().map(|l| crate::venues::taker_fee_per_share(l.buy.price) * l.buy.shares).sum::<Decimal>();
        let id = super::basket::new_id(&self.script, &ctx.squadron_id, now);
        let key = format!("basket:{id}");
        landed.remove(&(ctx.squadron_id.clone(), key.clone()));
        if let Err(r) = reserve_entry(&self.script, &ctx.squadron_id, &key, &landed, exposure, exposure_here, cost,
                                      live.max_exposure, live.cfg.max_exposure_here_usdc) {
            return refuse(format!("basket refused: {r}"));
        }
        // The in-flight slot carries the reservation from here (the 15 s one
        // could expire while a repair still runs); taken before the short one
        // is let go, so the cost is never held by neither.
        if !super::basket_exec::begin(&self.script, &id, &ctx.squadron_id, cost) {
            release_reservation(&self.name, &ctx.squadron_id, &key);
            self.reason(ctx, "another basket of this viper is being sent");
            return StrategySignal::NoSignal;
        }
        release_reservation(&self.name, &ctx.squadron_id, &key);
        let why = reason.unwrap_or_else(|| "script basket".into());
        let legs_text: Vec<String> = priced.iter().map(|l| format!("{} {} @ ${:.3} on {}",
            l.spec.side.as_str().to_uppercase(), l.buy.shares, l.buy.price, l.quote.market_name)).collect();
        info!("📜 [{}] {}BASKET {id}: {} (up to ${cost:.2} with exit fees) — {why} [v{}]",
              self.name, if ghost { "👻 GHOST " } else { "LIVE " }, legs_text.join(" + "), live.script.hash);
        StrategySignal::Basket(Box::new(crate::state::BasketOrder {
            id, script: self.script.clone(), squadron_id: ctx.squadron_id.clone(), legs: priced,
            repair: live.cfg.basket_repair, slippage: live.script.manifest.max_sell_slippage, ghost, reason: why, reserved: cost,
        }))
    }

    fn context(&self, ctx: &StrategyContext, live: &Live, exposure: Decimal) -> rhai::Map {
        self.context_as(ctx, live, exposure, !matches!(live.mode, Mode::Orders { ghost: false }))
    }

    /// `ghost` is what `ctx.ghost` tells the script: a position held through the
    /// order path is sold real on a live instance even after the viper went
    /// back to paper, and its exit must say so.
    fn context_as(&self, ctx: &StrategyContext, live: &Live, exposure: Decimal, ghost: bool) -> rhai::Map {
        let params = live.script.manifest.resolve_params(&live.cfg.params);
        let acct = Account {
            ghost,
            exposure, max_exposure: live.max_exposure, day_pnl: crate::vipers::day_pnl(ctx),
        };
        let mut map = context::build(ctx, &params, &acct);
        // [E130] What the script reads beyond its own market, for its card.
        let mut reads = serde_json::Map::new();
        // [E130] Only a script that reads peers pays for building them.
        if super::peers::reads_peers(&live.script.source) {
            let peers = super::peers::ctx_value();
            reads.insert("peers".into(), super::reads::peers_summary(&peers));
            map.insert("peers".into(), peers);
        }
        // [E130] The basket this viper holds on this squadron, or `()`.
        if live.script.source.contains("basket") {
            // A viper whose baskets go live reads its live basket (rows in
            // `open_positions`, refreshed by `holdings`); otherwise its paper one.
            let rows = if live.mode != Mode::Paper && live.cfg.baskets_live {
                live_basket_cached(&ctx.squadron_id, &self.script)
            } else {
                paper::cached_for(&ctx.squadron_id, &self.script)
            };
            map.insert("basket".into(), basket_value(&rows, Utc::now()));
        }
        // [E130] The markets this viper declared under `watch`, each a value
        // or `()`, with `ctx.watch_status.<name>` saying which and why.
        if !live.script.manifest.watch.is_empty() {
            let reference = (ctx.has_price_feed && ctx.snapshot.oracle_price > Decimal::ZERO)
                .then(|| rust_decimal::prelude::ToPrimitive::to_f64(&ctx.snapshot.oracle_price))
                .flatten();
            let asset = Self::asset(ctx);
            let now = chrono::Utc::now();
            let (mut watch, mut status) = (rhai::Map::new(), rhai::Map::new());
            let mut watched = Vec::new();
            for w in &live.script.manifest.watch {
                let got = match w.kind.as_str() {
                    "strike_ladder" => super::watch::ladder_view(&asset, w.near_money, reference, now),
                    other => Err(format!("unknown watch kind '{other}'")),
                };
                let (v, s) = match got {
                    Ok(v) => (v, "ready".to_string()),
                    Err(why) => (rhai::Dynamic::UNIT, why),
                };
                watched.push(super::reads::watch_summary(&w.name, &w.kind, &v, &s));
                watch.insert(w.name.as_str().into(), v);
                status.insert(w.name.as_str().into(), s.into());
            }
            map.insert("watch".into(), rhai::Dynamic::from_map(watch));
            map.insert("watch_status".into(), rhai::Dynamic::from_map(status));
            reads.insert("watch".into(), serde_json::Value::Array(watched));
        }
        viper_status::report_reads(&ctx.crypto_filter, &self.name,
            (!reads.is_empty()).then_some(serde_json::Value::Object(reads)));
        map
    }

    /// Exits run for whatever the viper holds, whatever its switches say now:
    /// switching a viper off, or taking it off live, stops new entries only.
    /// A position it opened keeps its stop and its take-profit until it is
    /// closed or settles. Paper rows keep being managed after the viper goes
    /// live, so the paper record stays honest.
    /// `ctx` is what the script's exit() sees (its market's view); `full` is the
    /// squadron's whole context, which each held token is resolved against.
    async fn exit(&self, ctx: &StrategyContext, full: &StrategyContext) -> StrategySignal {
        let Some(live) = self.settings(ctx) else { return StrategySignal::NoSignal };
        let paper_mode = live.mode == Mode::Paper;
        let exposure = self.holdings(ctx, paper_mode).await.map_or(Decimal::ZERO, |(e, _, _, _)| e);
        // [E130 review] Built only when a held position asks exit(): building
        // it reads `ctx.watch`, which keeps a ladder streaming, and a viper
        // switched off with nothing held must let its ladder idle out.
        let paper_ctx = LazyCtx::new(|| self.context_as(ctx, &live, exposure, true));
        self.paper_exits(ctx, full, &live, &paper_ctx).await;
        let ghost = config::GHOST_MODE || ctx.dynamic_config.ghost_mode;
        let order_ctx = LazyCtx::new(|| self.context_as(ctx, &live, exposure, ghost));
        self.order_exits(ctx, full, &live, &order_ctx, ghost).await
    }

    fn call_exit(&self, ctx: &StrategyContext, live: &Live, cmap: &LazyCtx<'_>, pos: &PosView) -> Result<Action, String> {
        let ast = std::sync::Arc::clone(&live.script.ast);
        let cmap = cmap.get().clone();
        let out = store::with_state(&ctx.squadron_id, &self.script, |st| runtime::call_exit(&ast, cmap, context::position(pos), st));
        self.note_call(ctx, live, out.as_ref().err());
        out
    }

    /// Book paper rows whose market has closed, at the venue's resolution.
    async fn paper_settle(&self, ctx: &StrategyContext, hash: &str) {
        let Some(pool) = crate::helpers::db::pool_for(&Self::asset(ctx)) else { return };
        let now = Utc::now();
        for r in paper::cached_open(&pool, &ctx.squadron_id, &self.script).await {
            let since_close = (now - r.close_time.unwrap_or(r.opened_at + chrono::Duration::hours(24))).num_seconds();
            if since_close < paper::SETTLE_GRACE_SECS { continue; }
            if let Some(px) = paper::resolution(&r.condition_id, &r.token_id) {
                let pnl = paper::pnl_at(&r, px, Decimal::ZERO);
                if paper::close(&pool, r.id, px, Decimal::ZERO, "settled", hash, Some(pnl)).await {
                    paper::cache_remove(&ctx.squadron_id, &self.script, r.id);
                    paper::forget_resolution(&r.token_id);
                    info!("📜 [{}] PAPER settled {} {} at ${:.2}: {:+.4}", self.name, r.market, r.side, px, pnl);
                    self.paper_summary(ctx).await;
                }
            } else if since_close >= paper::GIVE_UP_SECS
                && paper::close(&pool, r.id, r.entry_price, Decimal::ZERO, "unresolved after 24h, not scored", hash, None).await
            {
                paper::cache_remove(&ctx.squadron_id, &self.script, r.id);
                warn!("📜 [{}] PAPER row #{} on {} written off unscored: the venue never resolved it", self.name, r.id, r.market);
            }
        }
    }

    async fn paper_exits(&self, ctx: &StrategyContext, full: &StrategyContext, live: &Live, cmap: &LazyCtx<'_>) {
        self.paper_settle(ctx, &live.script.hash).await;
        let Some(pool) = crate::helpers::db::pool_for(&Self::asset(ctx)) else { return };
        let now = Utc::now();
        for r in paper::cached_open(&pool, &ctx.squadron_id, &self.script).await {
            // [E130] A basket is held to settlement as one position: no
            // exit() and no take-profit on a single leg.
            if r.basket_id.is_some() { continue; }
            let Some((side, m, snap)) = Self::resolve(full, &r.token_id) else { continue };
            let (bid, _) = Self::bid_fee(m, snap, side);
            let decided = if r.take_profit.is_some_and(|tp| bid > Decimal::ZERO && bid >= tp) {
                Some(format!("take-profit ${} reached", fmt_px(r.take_profit.unwrap_or_default())))
            } else {
                let pv = PosView {
                    side: side.as_str(), shares: r.shares, avg_entry: r.entry_price, entry_fee: r.entry_fee,
                    held_secs: (now - r.opened_at).num_seconds(), take_profit: r.take_profit, market_name: r.market.clone(),
                };
                match self.call_exit(ctx, live, cmap, &pv) {
                    Ok(Action::Sell { price, reason }) => match check_sell(price, bid, live.script.manifest.max_sell_slippage) {
                        Ok(_) => Some(reason.unwrap_or_else(|| "script exit".into())),
                        Err(e) => { self.reason(ctx, &e); None }
                    },
                    Ok(Action::TakeProfit { price }) => {
                        let tp = on_grid_nearest(price);
                        if tp > Decimal::ZERO && tp < Decimal::ONE && r.take_profit != Some(tp)
                            && paper::set_take_profit(&pool, r.id, tp).await {
                            paper::cache_set_tp(&ctx.squadron_id, &self.script, r.id, tp);
                        }
                        None
                    }
                    Ok(Action::Hold(_)) => None,
                    Ok(other) => { self.wrong_return(ctx, live, &format!("exit() may only hold, sell or set take_profit, got {other:?}")); None }
                    Err(e) => { warn_throttled(&self.script, &e); self.reason(ctx, &format!("script error: {e}")); None }
                }
            };
            // A paper sale fills at the bid, as a taker's would.
            if let Some(why) = decided {
                let fee = crate::venues::taker_fee_per_share(bid) * r.shares;
                let pnl = paper::pnl_at(&r, bid, fee);
                if paper::close(&pool, r.id, bid, fee, &why, &live.script.hash, Some(pnl)).await {
                    paper::cache_remove(&ctx.squadron_id, &self.script, r.id);
                    info!("📜 [{}] PAPER sold {} {} @ ${:.2}: {:+.4} — {why} [v{}]", self.name, r.market, r.side, bid, pnl, live.script.hash);
                    self.paper_summary(ctx).await;
                }
            }
        }
    }

    async fn order_exits(&self, ctx: &StrategyContext, full: &StrategyContext, live: &Live, cmap: &LazyCtx<'_>, ghost: bool) -> StrategySignal {
        let pool = crate::helpers::db::pool_for(&Self::asset(ctx));
        let held = self.order_positions(ctx, false).await;
        if let Some(p) = pool.as_ref() { tp_load(p, &ctx.squadron_id, &self.script).await; }
        let tokens: Vec<String> = held.iter().map(|(t, _)| t.as_str().to_string()).collect();
        tp_prune(pool.as_ref(), &ctx.squadron_id, &self.script, &tokens).await;
        let now = Utc::now();
        for (token, p) in held {
            let Some((side, m, snap)) = Self::resolve(full, token.as_str()) else { continue };
            let (bid, fee_bps) = Self::bid_fee(m, snap, side);
            let tp = tp_get(&ctx.squadron_id, &self.script, token.as_str());
            let sell = |price: Decimal, why: String| StrategySignal::Exit {
                params: Self::order_on(m, token.clone(), price, p.shares, fee_bps, ghost),
                reason: format!("{}: {why} [v{}]", self.name, live.script.hash),
                exit_pair: false,
            };
            // The target stays armed: if this sale does not fill, the next
            // tick tries again. It is disarmed once the position is gone.
            if tp.is_some_and(|t| bid > Decimal::ZERO && bid >= t) {
                return sell(bid, format!("take-profit ${} reached, bid ${bid:.2}", fmt_px(tp.unwrap_or_default())));
            }
            let pv = PosView {
                side: side.as_str(), shares: p.shares, avg_entry: p.avg_entry, entry_fee: p.entry_fee,
                held_secs: (now - p.opened_at).num_seconds(), take_profit: tp, market_name: p.market_name.clone(),
            };
            match self.call_exit(ctx, live, cmap, &pv) {
                Ok(Action::Sell { price, reason }) => match check_sell(price, bid, live.script.manifest.max_sell_slippage) {
                    Ok(limit) => {
                        let mut why = reason.unwrap_or_else(|| "script exit".into());
                        // [E113] The clamp used to be silent: the exit line showed a
                        // limit the script never asked for and nothing said why. It
                        // now rides in the exit's reason, so the log line and the
                        // trade log row both carry it.
                        if limit > price {
                            why = format!("{why}; sell limit raised from {price} to {limit}: at most {} under the bid {bid} (max_sell_slippage)", live.script.manifest.max_sell_slippage);
                        }
                        return sell(limit, why);
                    }
                    Err(e) => self.reason(ctx, &e),
                },
                Ok(Action::TakeProfit { price }) => {
                    let t = on_grid_nearest(price);
                    if t > Decimal::ZERO && t < Decimal::ONE && tp != Some(t) {
                        tp_set(pool.as_ref(), &ctx.squadron_id, &self.script, token.as_str(), Some(t)).await;
                    }
                }
                Ok(Action::Hold(_)) => {}
                Ok(other) => self.wrong_return(ctx, &live, &format!("exit() may only hold, sell or set take_profit, got {other:?}")),
                Err(e) => { warn_throttled(&self.script, &e); self.reason(ctx, &format!("script error: {e}")); }
            }
        }
        StrategySignal::NoSignal
    }
}

/// A taker sale's limit: inside (0, 1), at or under the bid, and never more
/// than `max_slippage` under it ([E113] the manifest's `max_sell_slippage`,
/// two ticks unless the script asks for more).
pub fn check_sell(price: Decimal, bid: Decimal, max_slippage: Decimal) -> Result<Decimal, String> {
    let step = crate::venues::taker_price_step(bid);
    let mut p = (price / step).round() * step;
    // The mirror of `check_buy`: a sale AT a bid between ticks ($0.975) must
    // not round above it and be refused; its limit is the bid's level on the
    // venue's grid, rounded down.
    if p > bid && price <= bid {
        p = (bid / step).floor() * step;
    }
    if p <= Decimal::ZERO || p >= Decimal::ONE {
        return Err(format!("sell price {price} is not inside (0, 1)"));
    }
    if bid <= Decimal::ZERO {
        return Err("no bid to sell into".into());
    }
    if p > bid {
        return Err(format!("sell at {p} is above the bid {bid}: a taker order would not fill"));
    }
    Ok(p.max(on_grid_up(bid - max_slippage)))
}

/// `price` on the venue's grid where it sits, rounded down (a buy limit never
/// rises past what was asked) or up (a sale limit never falls under it).
fn on_grid_down(price: Decimal) -> Decimal {
    let step = crate::venues::taker_price_step(price);
    (price / step).floor() * step
}

fn on_grid_up(price: Decimal) -> Decimal {
    let step = crate::venues::taker_price_step(price);
    (price / step).ceil() * step
}

/// A price for a log line: two decimals, or three where it sits on a
/// tenth-of-a-cent tick, so a 0.995 take-profit does not print as $1.00.
fn fmt_px(p: Decimal) -> String {
    let two = p.round_dp(2);
    if two == p { format!("{two:.2}") } else { format!("{:.3}", p.round_dp(3)) }
}

/// `price` on the venue's grid where it sits, to the nearest tick. [B107f] A
/// take-profit used to be rounded to the whole cent whatever the venue quoted,
/// so 0.995 on Kalshi (tenths of a cent above 0.90 since B106) became 1.00 and
/// was refused as "below 1"; on the venue's own grid it stays 0.995.
fn on_grid_nearest(price: Decimal) -> Decimal {
    let step = crate::venues::taker_price_step(price);
    (price / step).round() * step
}

#[async_trait::async_trait]
impl Strategy for ScriptedStrategy {
    // [E95] A script runs against the market it declared: the squadron's
    // context viewed with that market as the primary. Without that market here
    // its entries hold with the reason; its exits still run on the squadron's
    // context, so paper rows on markets already left are settled.
    async fn evaluate_entry(&self, ctx: &StrategyContext) -> anyhow::Result<StrategySignal> {
        let role = self.market_role();
        if role == crate::orchestrator::strategy::MarketRole::Hourly {
            return Ok(self.entry(ctx).await);
        }
        match ctx.view(role) {
            Some(v) => Ok(self.entry(&v).await),
            None => {
                self.reason(ctx, &no_market_reason(role));
                Ok(StrategySignal::NoSignal)
            }
        }
    }

    async fn evaluate_exit(&self, ctx: &StrategyContext) -> anyhow::Result<StrategySignal> {
        let role = self.market_role();
        if role == crate::orchestrator::strategy::MarketRole::Hourly {
            return Ok(self.exit(ctx, ctx).await);
        }
        match ctx.view(role) {
            Some(v) => Ok(self.exit(&v, ctx).await),
            None => Ok(self.exit(ctx, ctx).await),
        }
    }

    fn market_role(&self) -> crate::orchestrator::strategy::MarketRole {
        store::get(&self.script).map(|s| s.manifest.market).unwrap_or_default()
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { self.name.clone() }
    fn venue(&self) -> &'static str { "Script" }
    fn max_exposure(&self) -> Decimal {
        store::get(&self.script).map_or(Decimal::ZERO, |s| s.manifest.max_exposure_usdc)
    }
    fn risk_model(&self) -> &'static str { "Operator script (adapter-enforced cap)" }
}

/// Dry run: evaluate `entry`, and `exit` for each paper position this viper
/// holds on the squadron's current market, against the last context the
/// squadron handed a script, with a copy of the state, and dispatch nothing.
/// `source` evaluates unsaved code. Order-path positions are not visible from
/// here (they live in the venue loop); their exits are evaluated on the tick.
///
/// The recorded context is whichever script last ran on that squadron, so its
/// `params` (and `exposure`) are replaced with this script's: the parameter
/// values `params` resolves (from the draft's manifest when one is being
/// tested), and this viper's paper exposure.
pub fn dry_run(squadron: &str, script: &str, source: Option<&str>,
               params: &std::collections::BTreeMap<String, crate::vipers::scripted::manifest::ParamValue>,
               role: crate::orchestrator::strategy::MarketRole) -> Result<serde_json::Value, String> {
    if source.is_some_and(|s| s.len() > store::MAX_SOURCE_BYTES) {
        return Err(format!("the script is over {} KB", store::MAX_SOURCE_BYTES / 1024));
    }
    let last = store::last_context(squadron, role).ok_or_else(|| format!(
        "no {} context recorded for squadron '{squadron}' yet: a context is recorded each tick a script trading that market runs there",
        role.label(),
    ))?;
    let ast = match source {
        Some(src) => runtime::compile(src)?,
        None => store::get(script).map(|s| (*s.ast).clone()).ok_or_else(|| format!("no script '{script}'"))?,
    };
    let mut ctx = last.ctx.clone();
    ctx.insert("params".into(), context::params_value(params));
    // [E130 review] The recorded context is whichever script ticked last on
    // the squadron; the watches are this script's own (its saved manifest).
    ctx.remove("watch");
    ctx.remove("watch_status");
    if let Some(saved) = store::get(script).filter(|s| !s.manifest.watch.is_empty()) {
        let asset = ctx.get("asset").map(|a| a.to_string()).unwrap_or_default();
        let reference = ctx.get("oracle").and_then(|o| o.clone().try_cast::<Decimal>())
            .and_then(|o| rust_decimal::prelude::ToPrimitive::to_f64(&o)).filter(|o| *o > 0.0);
        let (mut watch, mut status) = (rhai::Map::new(), rhai::Map::new());
        for w in &saved.manifest.watch {
            let got = match w.kind.as_str() {
                "strike_ladder" => super::watch::ladder_view(&asset, w.near_money, reference, Utc::now()),
                other => Err(format!("unknown watch kind '{other}'")),
            };
            let (v, s) = got.map_or_else(|why| (rhai::Dynamic::UNIT, why), |v| (v, "ready".to_string()));
            watch.insert(w.name.as_str().into(), v);
            status.insert(w.name.as_str().into(), s.into());
        }
        ctx.insert("watch".into(), rhai::Dynamic::from_map(watch));
        ctx.insert("watch_status".into(), rhai::Dynamic::from_map(status));
    }
    let exposure: Decimal = paper::cached_all(script).iter().map(PaperRow::cost).sum();
    ctx.insert("exposure".into(), rhai::Dynamic::from_decimal(exposure));
    // [E130] This viper's own basket, not whichever script ticked last.
    ctx.insert("basket".into(), basket_value(&paper::cached_for(squadron, script), Utc::now()));
    let last = store::LastContext { at: last.at, ctx };
    let mut st = store::state_copy(squadron, script);
    let t = std::time::Instant::now();
    let entry = runtime::call_entry(&ast, last.ctx.clone(), &mut st);
    let mut operations = runtime::last_ops();
    let show = |r: Result<Action, String>| match r {
        Ok(a) => serde_json::json!({ "ok": format!("{a:?}") }),
        Err(e) => serde_json::json!({ "error": e }),
    };
    let market = last.ctx.get("market_name").map(|m| m.to_string()).unwrap_or_default();
    let now = Utc::now();
    let exits: Vec<serde_json::Value> = paper::cached_for(squadron, script).into_iter()
        .filter(|r| r.basket_id.is_none())
        .filter(|r| r.market == market)
        .map(|r| {
            let pv = PosView {
                side: if r.side == "YES" { "yes" } else { "no" }, shares: r.shares, avg_entry: r.entry_price,
                entry_fee: r.entry_fee, held_secs: (now - r.opened_at).num_seconds(),
                take_profit: r.take_profit, market_name: r.market.clone(),
            };
            let exit = runtime::call_exit(&ast, last.ctx.clone(), context::position(&pv), &mut st);
            operations = operations.max(runtime::last_ops());
            serde_json::json!({ "paper_row": r.id, "side": r.side, "exit": show(exit) })
        })
        .collect();
    let micros = t.elapsed().as_micros();
    Ok(serde_json::json!({
        "squadron": squadron,
        "context_at": last.at,
        "context": serde_json::to_value(rhai::Dynamic::from_map(last.ctx.clone())).unwrap_or(serde_json::Value::Null),
        "entry": show(entry),
        "exits": exits,
        "micros": micros,
        "operations": operations,
        "max_operations": runtime::MAX_OPERATIONS,
        "note": "evaluated against a copy of the viper's state; nothing was sent. The adapter's exposure, size and price checks still apply on a real tick; a basket's legs are priced and checked only on a real tick, and a refusal shows on the viper card.",
    }))
}

#[cfg(test)]
mod tests {
    /// [E102b] The instance cap counts entries in flight, and a squadron's
    /// share caps what is open there.
    #[test]
    fn e102b_caps_count_entries_in_flight_and_the_squadron_share() {
        use rust_decimal_macros::dec;
        assert!(entry_fits(dec!(10), dec!(10), dec!(0), dec!(0), dec!(9.9), dec!(20), None).is_ok());
        let e = entry_fits(dec!(10), dec!(0), dec!(9.9), dec!(0), dec!(9.9), dec!(20), None).unwrap_err();
        assert!(e.starts_with("exposure cap") && e.contains("in flight"), "{e}");
        let e = entry_fits(dec!(0), dec!(0), dec!(0), dec!(0), dec!(9.9), dec!(20), Some(dec!(5))).unwrap_err();
        assert!(e.starts_with("squadron cap"), "{e}");
        assert!(entry_fits(dec!(9.9), dec!(0), dec!(0), dec!(0), dec!(9.9), dec!(20), Some(dec!(10))).is_ok(),
            "another squadron's position counts against the instance cap, not this squadron's share");
    }

    /// [E102b] Two squadrons on the same tick: the second sees the first's
    /// reservation and is refused, though neither position has landed yet; a
    /// script re-asking refreshes its own instead of stacking it; a landed
    /// position stops its reservation counting; a release frees it.
    #[test]
    fn e102b_reservations_are_atomic_refreshed_landed_aware_and_releasable() {
        use rust_decimal_macros::dec;
        let script = "e102b-race-test";
        let none = Landed::new();
        assert!(reserve_entry(script, "btc-open", "BTC#yes", &none, dec!(0), dec!(0), dec!(9.9), dec!(15), None).is_ok());
        let e = reserve_entry(script, "eth-open", "ETH#yes", &none, dec!(0), dec!(0), dec!(9.9), dec!(15), None).unwrap_err();
        assert!(e.contains("in flight"), "{e}");
        // The same squadron and token asking again is its own retry, not a second order.
        assert!(reserve_entry(script, "btc-open", "BTC#yes", &none, dec!(0), dec!(0), dec!(9.9), dec!(15), None).is_ok());
        // Once btc-open's position is in the ledger, its reservation stops counting
        // (the ledger figure carries it now).
        let landed: Landed = [("btc-open".to_string(), "BTC#yes".to_string())].into_iter().collect();
        assert!(reserve_entry(script, "eth-open", "ETH#yes", &landed, dec!(0), dec!(0), dec!(5), dec!(15), None).is_ok());
        // Released (dropped or unfilled): SOL fits again.
        release_reservation(&format!("{}{script}", super::super::store::NAME_PREFIX), "eth-open", "ETH#yes");
        release_reservation(&format!("{}{script}", super::super::store::NAME_PREFIX), "btc-open", "BTC#yes");
        assert!(reserve_entry(script, "sol-open", "SOL#no", &none, dec!(0), dec!(0), dec!(9.9), dec!(15), None).is_ok());
        release_reservation("NotAScript", "sol-open", "SOL#no");
        reservations().lock().unwrap().retain(|(s, _, _), _| s != script);
    }

    /// [E102a] Paper here narrows a live script to paper on one squadron.
    #[test]
    fn e102a_paper_here_keeps_a_live_script_on_paper() {
        use crate::helpers::dynamic_config::CustomViperConfig;
        let live = CustomViperConfig { live: true, ..Default::default() };
        assert!(matches!(mode(&live, false), Mode::Orders { ghost: false }));
        let here = CustomViperConfig { live: true, paper_here: true, ..Default::default() };
        assert!(matches!(mode(&here, false), Mode::Paper));
        let paper = CustomViperConfig { paper_here: true, ..Default::default() };
        assert!(matches!(mode(&paper, false), Mode::Paper));
    }

    use super::*;
    use rust_decimal_macros::dec;
    use std::sync::Arc;
    use crate::helpers::dynamic_config::DynamicConfig;
    use crate::state::{MarketConfig, MarketSnapshot, PositionMap};

    const E2E: &str = r#"
        fn entry(ctx) {
            if ctx.params.armed != true { return #{ hold: "parked" }; }
            #{ buy: "yes", price: ctx.yes.ask, shares: ctx.params.contracts,
               take_profit: ctx.yes.ask + 0.05, reason: `test entry v${ctx.velocity}` }
        }
        fn exit(ctx, pos) { () }
    "#;

    fn manifest(name: &str, cap: Decimal) -> crate::vipers::scripted::manifest::Manifest {
        serde_json::from_value(serde_json::json!({
            "name": name, "display_name": "E2E", "classes": ["crypto"], "max_exposure_usdc": cap,
            "params": {
                "armed": { "type": "bool", "default": true },
                "contracts": { "type": "int", "default": 5, "min": 1, "max": 50 }
            }
        })).unwrap()
    }

    fn ctx(asset: &str, dc: DynamicConfig) -> StrategyContext {
        StrategyContext {
            market_class: Some("crypto".into()),
            has_price_feed: true,
            squadron_id: format!("{asset}-open"),
            market: MarketConfig {
                yes_token: MarketId::new(&format!("{asset}-yes")), no_token: MarketId::new(&format!("{asset}-no")),
                market_name: "Bitcoin above $100,000 at 3PM ET".into(),
                market_close_time: Some(Utc::now() + chrono::Duration::minutes(30)),
                strike_price: Some(dec!(100000)), window_secs: None, is_neg_risk: false,
                condition_id: format!("{asset}-cid"), yes_fee_bps: 0, no_fee_bps: 0,
            },
            snapshot: MarketSnapshot {
                yes_bid: dec!(0.40), yes_bid_depth: dec!(200), yes_ask: dec!(0.42), yes_ask_depth: dec!(150),
                no_bid: dec!(0.57), no_bid_depth: dec!(180), no_ask: dec!(0.59), no_ask_depth: dec!(160),
                yes_bid_depth_total: dec!(1200), yes_ask_depth_total: dec!(900),
                no_bid_depth_total: dec!(1100), no_ask_depth_total: dec!(950),
                // Real units: velocity and drifts are dollar moves, hist_vol the
                // 0-1 flatness index (about 0.003 for ordinary BTC).
                oracle_price: dec!(100100), velocity: dec!(120), velocity_1s: dec!(30), acceleration: dec!(0),
                funding_rate: dec!(0), oracle_drift_60m: dec!(-250), oracle_drift_10m: dec!(80), hist_vol: dec!(0.003),
                institutional_pulse: dec!(0), tide_coherence: dec!(0), tradfi_velocity: dec!(0),
                macro_coherence: dec!(0), vix_proxy: dec!(0), vix_velocity: dec!(0),
                oi_delta_pct: dec!(0), cvd_ratio: dec!(1), secs_to_expiry: 1800, timestamp: Utc::now(),
            },
            positions: Arc::new(tokio::sync::Mutex::new(PositionMap::new())),
            session_pnl: dec!(0), starting_collateral: dec!(100), available_collateral: dec!(100),
            crypto_filter: asset.into(), market_started_at: Utc::now(),
            maker_market: None, maker_snapshot: None,
            ultra_market: None, ultra_snapshot: None,
            dynamic_config: Arc::new(dc), arb_market_lockouts: None, sports: None,
        }
    }

    async fn pool(asset: &str) -> sqlx::SqlitePool {
        let path = std::env::temp_dir().join(format!("dradis-{asset}-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        crate::helpers::db::init_for_asset(asset, path.to_str().unwrap()).await.unwrap();
        crate::helpers::db::pool_for(asset).unwrap()
    }

    /// A tick end to end: a paper buy at the ask with the taker fee, the cap
    /// counting it, a second buy of the same side refused, and the take-profit
    /// sold as a taker once the bid reaches it.
    #[tokio::test]
    async fn a_paper_viper_buys_refuses_a_second_and_takes_its_profit() {
        let asset = "scripte2epaper";
        let pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(10)), E2E);
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());

        assert!(matches!(strat.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal), "paper never dispatches");
        let rows = paper::open_rows(&pool, &c.squadron_id, asset).await;
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!((r.side.as_str(), r.entry_price, r.shares, r.take_profit), ("YES", dec!(0.42), dec!(5), Some(dec!(0.47))));
        assert_eq!(r.entry_fee, (crate::venues::taker_fee_per_share(dec!(0.42)) * dec!(5)).round_dp(6));
        assert!(r.entry_reason.starts_with("test entry v120"), "{}", r.entry_reason);

        strat.evaluate_entry(&c).await.unwrap();
        assert_eq!(paper::open_rows(&pool, &c.squadron_id, asset).await.len(), 1, "one position per side");
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("already holds YES"), "{status}");

        let mut up = c.clone();
        up.snapshot.yes_bid = dec!(0.48);
        strat.evaluate_exit(&up).await.unwrap();
        assert!(paper::open_rows(&pool, &c.squadron_id, asset).await.is_empty(), "the take-profit sold");
        let done = &paper::recent(&pool, asset, 5).await[0];
        let fee_out = crate::venues::taker_fee_per_share(dec!(0.48)) * dec!(5);
        assert_eq!(done.exit_price, Some(dec!(0.48)));
        assert_eq!(done.pnl, Some(((dec!(0.48) - dec!(0.42)) * dec!(5) - r.entry_fee - fee_out).round_dp(6)));
    }

    /// [E95] A script that declares the ultra-short market trades that market's
    /// own tokens, at its book, with its clock; on a squadron without one it
    /// holds and says why. Its take-profit is watched on that market's book.
    #[tokio::test]
    async fn an_ultra_short_script_trades_the_ultra_market_or_holds_without_one() {
        use crate::orchestrator::strategy::MarketRole;
        let asset = "scriptultra";
        let pool = pool(asset).await;
        let mut m = manifest(asset, dec!(10));
        m.market = MarketRole::UltraShort;
        store::insert_hidden_for_test(m, E2E);
        let strat = ScriptedStrategy::new(asset);
        assert_eq!(strat.market_role(), MarketRole::UltraShort);

        let c = ctx(asset, DynamicConfig::default());
        strat.evaluate_entry(&c).await.unwrap();
        assert!(paper::open_rows(&pool, &c.squadron_id, asset).await.is_empty(), "no ultra market, no entry");
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("no ultra-short market on this squadron"), "{status}");

        let mut u = c.clone();
        let close = Utc::now() + chrono::Duration::minutes(5);
        u.ultra_market = Some(MarketConfig {
            yes_token: MarketId::new("u-yes"), no_token: MarketId::new("u-no"),
            market_name: "BTC price up in next 15 mins?".into(), market_close_time: Some(close),
            strike_price: Some(dec!(100050)), window_secs: Some(900), is_neg_risk: false,
            condition_id: "u-cid".into(), yes_fee_bps: 0, no_fee_bps: 0,
        });
        let mut us = c.snapshot.clone();
        us.yes_ask = dec!(0.30); us.yes_bid = dec!(0.28);
        u.ultra_snapshot = Some(us);
        let v = u.view(MarketRole::UltraShort).unwrap();
        assert_eq!(v.market_started_at, close - chrono::Duration::seconds(900), "the clock is the ultra market's");

        strat.evaluate_entry(&u).await.unwrap();
        let rows = paper::open_rows(&pool, &c.squadron_id, asset).await;
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].token_id.as_str(), rows[0].condition_id.as_str(), rows[0].entry_price), ("u-yes", "u-cid", dec!(0.30)));
        assert_eq!(rows[0].market, "BTC price up in next 15 mins?");

        let mut up = u.clone();
        up.ultra_snapshot.as_mut().unwrap().yes_bid = dec!(0.40);
        strat.evaluate_exit(&up).await.unwrap();
        assert!(paper::open_rows(&pool, &c.squadron_id, asset).await.is_empty(), "the take-profit read the ultra book");
    }

    /// [E95] A market listed ahead of its window is not entered before it opens.
    #[tokio::test]
    async fn a_market_whose_window_has_not_opened_is_not_entered() {
        use crate::orchestrator::strategy::MarketRole;
        let asset = "scriptultraearly";
        let pool = pool(asset).await;
        let mut m = manifest(asset, dec!(10));
        m.market = MarketRole::UltraShort;
        store::insert_hidden_for_test(m, E2E);
        let strat = ScriptedStrategy::new(asset);
        let mut u = ctx(asset, DynamicConfig::default());
        u.ultra_market = Some(MarketConfig {
            yes_token: MarketId::new("e-yes"), no_token: MarketId::new("e-no"),
            market_name: "next window".into(), market_close_time: Some(Utc::now() + chrono::Duration::minutes(16)),
            strike_price: None, window_secs: Some(900), is_neg_risk: false,
            condition_id: "e-cid".into(), yes_fee_bps: 0, no_fee_bps: 0,
        });
        u.ultra_snapshot = Some(u.snapshot.clone());
        strat.evaluate_entry(&u).await.unwrap();
        assert!(paper::open_rows(&pool, &u.squadron_id, asset).await.is_empty());
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("has not opened yet"), "{status}");
    }

    /// The cap is the manifest's (or the operator's, if lower), and the Live
    /// switch sends an order through the path with the instance's ghost flag.
    #[tokio::test]
    async fn the_cap_refuses_and_the_live_switch_reaches_the_order_path() {
        let asset = "scripte2elive";
        let _pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(1)), E2E);
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        strat.evaluate_entry(&c).await.unwrap();
        assert!(serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap().contains("exposure cap"), "5 × 0.42 is over $1");

        store::insert_hidden_for_test(manifest(asset, dec!(10)), E2E);
        let mut dc = DynamicConfig::default();
        dc.ghost_mode = true;
        dc.custom_vipers.insert(asset.into(), CustomViperConfig { live: true, ..Default::default() });
        let c = ctx(asset, dc.clone());
        let StrategySignal::Entry { params, pair_params: None } = strat.evaluate_entry(&c).await.unwrap() else {
            panic!("the live switch sends an order");
        };
        assert!(params.ghost_mode, "on a simulated instance the order is simulated");
        assert_eq!((params.price, params.shares, params.order_type), (dec!(0.42), dec!(5), TimeInForce::Fak));

        dc.custom_vipers.insert(asset.into(), CustomViperConfig { live: true, max_exposure_usdc: Some(dec!(1)), ..Default::default() });
        assert!(matches!(strat.evaluate_entry(&ctx(asset, dc.clone())).await.unwrap(), StrategySignal::NoSignal),
            "the operator's lower cap wins");
        dc.custom_vipers.insert(asset.into(), CustomViperConfig { enabled: false, live: true, ..Default::default() });
        assert!(matches!(strat.evaluate_entry(&ctx(asset, dc.clone())).await.unwrap(), StrategySignal::NoSignal), "switched off");

        // [E106] A schedule that excludes today refuses the entry with its
        // reason; one that covers every minute of every day lets it through.
        use crate::vipers::scripted::schedule::ScheduleWindow;
        use chrono::Datelike;
        let et_day = || chrono::Utc::now().with_timezone(&chrono_tz::US::Eastern).weekday().number_from_monday() as u8;
        // The adapter reads the real clock, so the day is taken before and after
        // the call: a run that straddles ET midnight is retried rather than
        // asserted against the wrong day.
        let signal = loop {
            let today = et_day();
            let other_days: Vec<u8> = (1..=7u8).filter(|d| *d != today).collect();
            // Same-day windows only, so a listed day's evening cannot spill into today.
            dc.custom_vipers.insert(asset.into(), CustomViperConfig {
                live: true, schedule: vec![ScheduleWindow { days: other_days, start: "00:00".into(), end: "24:00".into() }], ..Default::default()
            });
            let sig = strat.evaluate_entry(&ctx(asset, dc.clone())).await.unwrap();
            if et_day() == today { break sig; }
        };
        assert!(matches!(signal, StrategySignal::NoSignal), "outside the schedule");
        assert!(serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap().contains("outside the viper's schedule"));
        dc.custom_vipers.insert(asset.into(), CustomViperConfig {
            live: true, schedule: vec![ScheduleWindow { days: (1..=7).collect(), start: "00:00".into(), end: "24:00".into() }], ..Default::default()
        });
        assert!(matches!(strat.evaluate_entry(&ctx(asset, dc)).await.unwrap(), StrategySignal::Entry { .. }), "inside the schedule");
    }

    /// [E124] A refusal's log throttle is per market: two coins turned away in
    /// the same window both log, and the same coin logs once per window.
    #[test]
    fn refusal_throttles_are_per_market() {
        assert!(throttle_ok("e124-script#buy-refused#tok-a", 300));
        assert!(throttle_ok("e124-script#buy-refused#tok-b", 300), "another market is not throttled by the first");
        assert!(!throttle_ok("e124-script#buy-refused#tok-a", 300), "the same market is");
    }

    fn buy(price: Decimal, shares: Decimal, ask: Decimal, depth: Decimal, paper: bool, exposure: Decimal) -> Result<CheckedBuy, String> {
        check_buy(Side::Yes, price, shares, Some(price + dec!(0.10)), ask, depth, paper, exposure, dec!(10), None, Some(dec!(100)), true, dec!(1))
    }

    #[test]
    fn a_paper_buy_fills_at_the_ask_as_deep_as_the_ask_with_the_taker_fee() {
        let b = buy(dec!(0.45), dec!(10), dec!(0.42), dec!(6), true, dec!(0)).unwrap();
        assert_eq!(b.price, dec!(0.42), "a taker pays the ask, not its limit");
        assert_eq!(b.shares, dec!(6), "only what the ask shows");
        assert_eq!(b.fee, crate::venues::taker_fee_per_share(dec!(0.42)) * dec!(6));
    }

    #[test]
    fn the_cap_is_the_adapters_and_counts_what_is_already_open() {
        let e = buy(dec!(0.50), dec!(10), dec!(0.50), dec!(100), true, dec!(6)).unwrap_err();
        assert!(e.starts_with("exposure cap: $6.00 open"), "{e}");
        assert!(buy(dec!(0.50), dec!(5), dec!(0.50), dec!(100), true, dec!(0)).is_ok());
    }

    #[test]
    fn prices_sizes_and_targets_are_checked() {
        assert!(buy(dec!(0.40), dec!(5), dec!(0.42), dec!(100), true, dec!(0)).unwrap_err().contains("below the YES ask"));
        assert!(buy(dec!(1.20), dec!(5), dec!(0.42), dec!(100), true, dec!(0)).unwrap_err().contains("not inside (0, 1)"));
        assert!(buy(dec!(0.42), dec!(0.6), dec!(0.42), dec!(100), true, dec!(0)).unwrap_err().contains("venue minimum"),
            "whole contracts on Kalshi: 0.6 floors to 0");
        let e = check_buy(Side::No, dec!(0.42), dec!(5), Some(dec!(0.40)), dec!(0.42), dec!(100), true,
            dec!(0), dec!(10), None, None, true, dec!(1)).unwrap_err();
        assert!(e.contains("take_profit"), "{e}");
        // [B107f] A take-profit sits on the venue's taker grid, not the whole cent:
        // 0.995 stays 0.995 where the venue quotes tenths above 0.90 (Kalshi,
        // B106), and is 1.00, refused, only where it does not.
        let sub = crate::venues::SUB_CENT_TAKER_PRICES;
        let r = check_buy(Side::Yes, dec!(0.98), dec!(5), Some(dec!(0.995)), dec!(0.98), dec!(100), true,
            dec!(0), dec!(10), None, None, true, dec!(1));
        if sub {
            assert_eq!(r.unwrap().take_profit, Some(dec!(0.995)), "0.995 is a tick on this venue");
        } else {
            assert!(r.unwrap_err().contains("take_profit"), "0.995 rounds to 1.00 on a whole-cent venue");
        }
        // A paper buy against an ask with no depth for one contract says so.
        let e = check_buy(Side::Yes, dec!(0.42), dec!(5), None, dec!(0.42), dec!(0.4), true,
            dec!(0), dec!(10), None, None, true, dec!(1)).unwrap_err();
        assert!(e.contains("nothing to fill") && e.contains("0.4 contracts"), "{e}");
        let e = check_buy(Side::No, dec!(0.42), dec!(5), None, dec!(0.42), dec!(100), true,
            dec!(0), dec!(10), Some(Side::Yes), None, true, dec!(1)).unwrap_err();
        assert_eq!(e, "already holds YES on this market", "one position per market, either side");
        let e = check_buy(Side::Yes, dec!(0.42), dec!(5), None, dec!(0.42), dec!(100), false,
            dec!(0), dec!(10), None, Some(dec!(1)), true, dec!(1)).unwrap_err();
        assert!(e.starts_with("collateral"), "{e}");
    }

    /// [production 2026-11-08 00:41 ET] Kalshi quotes to a tenth of a cent. A
    /// buy at an ask of 0.972 was rounded to 0.97 and refused as below the
    /// ask. Its limit is the ask's own level where the venue prices tenths of
    /// a cent (0.972) and the next cent elsewhere (0.98); paper fills at the
    /// ask itself. A sale at a bid of 0.975 sells with a 0.975 or 0.97 limit
    /// instead of being refused.
    #[test]
    fn a_price_between_ticks_is_rounded_toward_a_fill() {
        let sub = crate::venues::SUB_CENT_TAKER_PRICES;
        let live = check_buy(Side::No, dec!(0.972), dec!(5), None, dec!(0.972), dec!(100), false,
            dec!(0), dec!(10), None, Some(dec!(100)), true, dec!(1)).unwrap();
        assert_eq!(live.price, if sub { dec!(0.972) } else { dec!(0.98) }, "the limit is the ask on the venue's grid");
        let paper = check_buy(Side::No, dec!(0.972), dec!(5), None, dec!(0.972), dec!(100), true,
            dec!(0), dec!(10), None, Some(dec!(100)), true, dec!(1)).unwrap();
        assert_eq!(paper.price, dec!(0.972), "paper fills at the ask itself");
        assert!(check_buy(Side::No, dec!(0.96), dec!(5), None, dec!(0.972), dec!(100), false,
            dec!(0), dec!(10), None, Some(dec!(100)), true, dec!(1)).unwrap_err().contains("below the NO ask"),
            "a price under the ask is still refused");
        assert_eq!(check_sell(dec!(0.975), dec!(0.975), MAX_SLIPPAGE), Ok(if sub { dec!(0.975) } else { dec!(0.97) }));
        assert_eq!(check_sell(dec!(0.42), dec!(0.42), MAX_SLIPPAGE), Ok(dec!(0.42)));
    }

    /// A taker limit is the script's price on the venue's grid at the touch,
    /// never rounded past the venue's step. The closing sniper buying at an
    /// ask of 0.985 went out at 0.99 and filled at 0.9853-0.9872 when the book
    /// moved between the read and the order (9 of 145 fills, 2026-11-20..25);
    /// on Kalshi it now goes out at 0.985 and misses instead. Whole cents
    /// between 0.10 and 0.90 on every venue, and everywhere on Polymarket.
    #[test]
    fn a_limit_at_the_ask_stays_on_the_venues_grid() {
        let buy = |price, ask| check_buy(Side::No, price, dec!(20), None, ask, dec!(500), false,
            dec!(0), dec!(60), None, Some(dec!(100)), true, dec!(1)).map(|b| b.price);
        let sub = crate::venues::SUB_CENT_TAKER_PRICES;
        assert_eq!(crate::venues::taker_price_step(dec!(0.985)), if sub { dec!(0.001) } else { dec!(0.01) });
        assert_eq!(crate::venues::taker_price_step(dec!(0.055)), if sub { dec!(0.001) } else { dec!(0.01) });
        assert_eq!(crate::venues::taker_price_step(dec!(0.90)), dec!(0.01), "0.90 is the last whole-cent level");
        assert_eq!(crate::venues::taker_price_step(dec!(0.50)), dec!(0.01));
        assert_eq!(buy(dec!(0.985), dec!(0.985)), Ok(if sub { dec!(0.985) } else { dec!(0.99) }), "the sniper's buy at the ask");
        assert_eq!(buy(dec!(0.98), dec!(0.98)), Ok(dec!(0.98)), "a whole-cent ask is its own limit everywhere");
        assert_eq!(buy(dec!(0.986), dec!(0.9853)), Ok(if sub { dec!(0.986) } else { dec!(0.99) }), "a price over an off-cent ask");
        assert!(buy(dec!(0.985), dec!(0.9853)).unwrap_err().contains("below the NO ask"), "the ask moved past the script's price: no order");
        assert_eq!(buy(dec!(0.055), dec!(0.055)), Ok(if sub { dec!(0.055) } else { dec!(0.06) }), "the low end of the ladder");
        assert_eq!(buy(dec!(0.42), dec!(0.42)), Ok(dec!(0.42)));
        assert_eq!(buy(dec!(0.45), dec!(0.42)), Ok(dec!(0.44)), "two cents over the touch at most");
        assert_eq!(check_sell(dec!(0.82), dec!(0.82), MAX_SLIPPAGE), Ok(dec!(0.82)));
        assert_eq!(check_sell(dec!(0.905), dec!(0.905), MAX_SLIPPAGE), Ok(if sub { dec!(0.905) } else { dec!(0.90) }));
        // The two-tick cap stays on the ladder where it lands: 0.115 is not a level.
        assert_eq!(buy(dec!(0.12), dec!(0.095)), Ok(dec!(0.11)), "0.115 is not a level on either grid");
        assert_eq!(check_sell(dec!(0.80), dec!(0.905), MAX_SLIPPAGE), Ok(dec!(0.89)));
    }

    /// [B106] An ask of 0.991-0.999 used to round up to $1 and be refused as
    /// "not inside (0, 1)". Where the venue's order path prices at a tenth of
    /// a cent (Kalshi), the limit is the script's price at that precision;
    /// elsewhere the refusal stands, because the order would go out at a cent.
    #[test]
    fn an_ask_above_99_cents_buys_only_where_tenths_of_a_cent_are_priced() {
        let buy = |price, ask| check_buy(Side::Yes, price, dec!(11), None, ask, dec!(100), false,
            dec!(0), dec!(20), None, Some(dec!(100)), true, dec!(1));
        if crate::venues::SUB_CENT_TAKER_PRICES {
            assert_eq!(buy(dec!(0.995), dec!(0.995)).unwrap().price, dec!(0.995));
            assert_eq!(buy(dec!(0.9987), dec!(0.991)).unwrap().price, dec!(0.999), "the script's price, rounded to a tenth of a cent");
            assert_eq!(buy(dec!(0.9999), dec!(0.999)).unwrap().price, dec!(0.999), "never $1");
            assert!(buy(dec!(1), dec!(0.999)).unwrap_err().contains("not inside (0, 1)"), "a script asking $1 is still refused");
            assert!(buy(dec!(0.99), dec!(0.991)).unwrap_err().contains("below the YES ask"), "a price under the ask is still refused");
            assert_eq!(buy(dec!(0.972), dec!(0.972)).unwrap().price, dec!(0.972), "above 0.90 the ask's own level is the limit");
            assert_eq!(buy(dec!(0.42), dec!(0.42)).unwrap().price, dec!(0.42), "between 0.10 and 0.90 the cent rule is unchanged");
        } else {
            assert!(buy(dec!(0.995), dec!(0.995)).unwrap_err().contains("not inside (0, 1)"));
            assert_eq!(buy(dec!(0.995), dec!(0.99)).unwrap().price, dec!(0.99), "0.995 against a 0.99 ask buys at the ask's cent");
        }
    }

    #[test]
    fn a_limit_never_strays_more_than_two_ticks_past_the_touch() {
        let b = check_buy(Side::Yes, dec!(0.95), dec!(5), None, dec!(0.42), dec!(100), false,
            dec!(0), dec!(10), None, Some(dec!(100)), true, dec!(1)).unwrap();
        assert_eq!(b.price, dec!(0.44), "a buy at 0.95 against an ask of 0.42 is limited to 0.44");
        assert_eq!(check_sell(dec!(0.10), dec!(0.40), MAX_SLIPPAGE), Ok(dec!(0.38)), "a sale at 0.10 into a 0.40 bid sells at 0.38 at worst");
        // [E113] A script that declares a wider `max_sell_slippage` gets it, no further.
        assert_eq!(check_sell(dec!(0.10), dec!(0.40), dec!(0.05)), Ok(dec!(0.35)), "a five-cent cap sells at 0.35 at worst");
        assert_eq!(check_sell(dec!(0.37), dec!(0.40), dec!(0.05)), Ok(dec!(0.37)), "a limit inside the cap is kept");
        assert_eq!(check_sell(dec!(0.40), dec!(0.40), MAX_SLIPPAGE), Ok(dec!(0.40)));
        assert!(check_sell(dec!(0.45), dec!(0.40), MAX_SLIPPAGE).unwrap_err().contains("above the bid"));
        assert!(check_sell(dec!(0.30), dec!(0), MAX_SLIPPAGE).unwrap_err().contains("no bid"));
    }

    fn hold(c: &StrategyContext, asset: &str, token: &MarketId) -> crate::state::PositionKey {
        crate::state::PositionKey::new(c.squadron_id.clone(), store::strategy_name(asset), token.clone())
    }

    fn position(c: &StrategyContext) -> crate::state::Position {
        crate::state::Position {
            shares: dec!(5), avg_entry: dec!(0.42), opened_at: Utc::now(), close_time: c.market.market_close_time,
            market_name: c.market.market_name.clone(), pair_token_id: c.market.no_token.clone(),
            fill_confirmed_at: Some(Utc::now()), paired_leg_token_id: None, entry_fee: dec!(0.07),
        }
    }

    /// A real position's take-profit stays armed through a sale that does not
    /// fill, survives a restart (it is read back from the database), and keeps
    /// firing after the viper is switched off and taken off live: switching a
    /// viper off stops entries, never the exits of what it holds.
    #[tokio::test]
    async fn take_profits_stay_armed_persist_and_outlive_the_switches() {
        let asset = "scripte2etp";
        let pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(10)), E2E);
        let strat = ScriptedStrategy::new(asset);
        let mut dc = DynamicConfig::default();
        dc.custom_vipers.insert(asset.into(), CustomViperConfig { live: true, ..Default::default() });
        let mut c = ctx(asset, dc.clone());
        let yes = c.market.yes_token.clone();
        c.positions.lock().await.insert(hold(&c, asset, &yes), position(&c));
        tp_set(Some(&pool), &c.squadron_id, asset, yes.as_str(), Some(dec!(0.47))).await;

        assert!(matches!(strat.evaluate_exit(&c).await.unwrap(), StrategySignal::NoSignal), "bid 0.40 is under the target");
        c.snapshot.yes_bid = dec!(0.48);
        for attempt in 0..2 {
            let StrategySignal::Exit { params, .. } = strat.evaluate_exit(&c).await.unwrap() else {
                panic!("attempt {attempt}: the target fires and stays armed after a sale that did not fill");
            };
            assert_eq!((params.price, params.shares), (dec!(0.48), dec!(5)));
        }

        tp_lock().clear(); // a restart: memory gone, the database remembers
        let mut off = DynamicConfig::default();
        off.custom_vipers.insert(asset.into(), CustomViperConfig { enabled: false, live: false, ..Default::default() });
        c.dynamic_config = Arc::new(off);
        assert!(matches!(strat.evaluate_exit(&c).await.unwrap(), StrategySignal::Exit { .. }),
            "read back after the restart, and still managed with the viper off and paper");

        c.positions.lock().await.clear();
        assert!(matches!(strat.evaluate_exit(&c).await.unwrap(), StrategySignal::NoSignal), "nothing held, nothing sold");
    }

    /// A paper position still open when its market closes is booked at the
    /// venue's resolution, without an exit fee.
    #[tokio::test]
    async fn a_paper_position_settles_at_the_venues_resolution() {
        let asset = "scripte2esettle";
        let pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(10)), E2E);
        let strat = ScriptedStrategy::new(asset);
        let mut c = ctx(asset, DynamicConfig::default());
        c.market.market_close_time = Some(Utc::now() - chrono::Duration::minutes(5));
        strat.evaluate_entry(&c).await.unwrap();
        let r = paper::open_rows(&pool, &c.squadron_id, asset).await.remove(0);

        strat.evaluate_exit(&c).await.unwrap();
        assert_eq!(paper::open_rows(&pool, &c.squadron_id, asset).await.len(), 1, "no answer from the venue yet");
        paper::set_resolution_for_test(&r.token_id, dec!(1));
        strat.evaluate_exit(&c).await.unwrap();
        let done = &paper::recent(&pool, asset, 1).await[0];
        assert_eq!(done.exit_reason.as_deref(), Some("settled"));
        assert_eq!(done.pnl, Some(((dec!(1) - r.entry_price) * r.shares - r.entry_fee).round_dp(6)), "no fee at settlement");
    }

    /// The real-money cap counts the viper's positions in `open_positions`,
    /// which every market loop writes, not only this loop's position map.
    #[tokio::test]
    async fn the_live_cap_counts_positions_held_by_other_loops() {
        let asset = "scripte2ecap";
        let pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(10)), E2E);
        sqlx::query("INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares)
                     VALUES (?, 's', ?, 'other-loop-token', 'another market', 'YES', '0.90', '9')")
            .bind(Utc::now().to_rfc3339()).bind(store::strategy_name(asset)).execute(&pool).await.unwrap();
        let mut dc = DynamicConfig::default();
        dc.custom_vipers.insert(asset.into(), CustomViperConfig { live: true, ..Default::default() });
        let strat = ScriptedStrategy::new(asset);
        assert!(matches!(strat.evaluate_entry(&ctx(asset, dc)).await.unwrap(), StrategySignal::NoSignal),
            "$8.10 held elsewhere plus $2.10 here is over $10");
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("exposure cap"), "{status}");
    }

    /// Every starter runs against a real context without a script error: a
    /// template that only compiles could still fail on its first tick.
    #[tokio::test]
    async fn every_template_runs_against_a_real_context() {
        for t in crate::vipers::scripted::templates::all() {
            let asset = format!("scripttpl{}", t.id.replace('_', ""));
            let _pool = pool(&asset).await;
            let mut m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(t.manifest.clone()).unwrap();
            m.name = asset.clone();
            store::insert_hidden_for_test(m, t.source);
            let strat = ScriptedStrategy::new(&asset);
            let mut c = ctx(&asset, DynamicConfig::default());
            c.market.market_close_time = Some(Utc::now() + chrono::Duration::minutes(5));
            strat.evaluate_entry(&c).await.unwrap();
            strat.evaluate_exit(&c).await.unwrap();
            let status = serde_json::to_string(&viper_status::snapshot(Some(&asset))).unwrap();
            assert!(!status.contains("script error"), "{}: {status}", t.id);
        }
    }

    /// [B173] A script that fails only on a rare branch is a fault on the API and
    /// the card, however many ordinary holds come before and after it; a save of
    /// a new version starts it clean.
    #[tokio::test]
    async fn an_error_on_a_rare_branch_shows_as_a_fault() {
        let asset = "scriptfault";
        let _pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Fault", "classes": ["crypto"], "max_exposure_usdc": 5
        })).unwrap();
        store::insert_hidden_for_test(m.clone(), "fn entry(ctx) { if ctx.yes.ask < 0.10 { let n = 0; loop { n += 1; } } \
            #{ hold: \"not yet\" } } fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let calm = ctx(asset, DynamicConfig::default());
        let sq = calm.squadron_id.clone();
        for _ in 0..5 { strat.evaluate_entry(&calm).await.unwrap(); }
        let h = store::health(&sq, asset).unwrap();
        assert_eq!((h.errors, h.near_limit), (0, false));
        assert!(h.peak_operations > 0 && h.peak_operations < 1_000, "{}", h.peak_operations);
        assert!(!store::faults().iter().any(|(s, _, _)| s == asset));

        let mut rare = ctx(asset, DynamicConfig::default());
        rare.snapshot.yes_ask = dec!(0.05);
        strat.evaluate_entry(&rare).await.unwrap();
        for _ in 0..5 { strat.evaluate_entry(&calm).await.unwrap(); }
        let h = store::health(&sq, asset).unwrap();
        assert_eq!(h.errors, 1, "holds after it do not hide it");
        assert!(h.last_error.as_deref().is_some_and(|e| e.contains("Too many operations")), "{:?}", h.last_error);
        assert_eq!((h.peak_operations, h.near_limit), (runtime::MAX_OPERATIONS, true));
        assert!(store::faults().iter().any(|(s, q, _)| s == asset && *q == sq));

        store::insert_hidden_for_test(m, "fn entry(ctx) { () } fn exit(ctx, pos) { () }");
        assert!(!store::faults().iter().any(|(s, _, _)| s == asset), "the failing version is gone");
        assert!(store::health(&sq, asset).is_none(), "a fix does not wear the old version's errors before it runs");
        strat.evaluate_entry(&calm).await.unwrap();
        assert_eq!(store::health(&sq, asset).unwrap().errors, 0);
    }

    /// [E130] A script reads squadrons through `ctx.peers` (its own included),
    /// a squadron that never published reads `()`, and `ctx.asset` /
    /// `ctx.squadron_id` say where it runs.
    #[tokio::test]
    async fn a_script_reads_peers_and_a_missing_squadron_is_unit() {
        let asset = "scriptpeers";
        let _pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Peers", "classes": ["crypto"], "max_exposure_usdc": 5
        })).unwrap();
        store::insert_hidden_for_test(m, "fn entry(ctx) { let me = ctx.peers[ctx.squadron_id]; \
            let gone = ctx.peers[\"no-such-squadron\"]; \
            #{ hold: `ask ${me.hourly.yes.ask} asset ${ctx.asset} id ${ctx.squadron_id} gone ${gone == ()} ultra ${me.ultra == ()}` } } \
            fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        crate::vipers::scripted::peers::publish(&c);
        strat.evaluate_entry(&c).await.unwrap();
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        let want = format!("ask {} asset {asset} id {asset}-open gone true ultra true", c.snapshot.yes_ask);
        assert!(status.contains(&want), "want {want} in {status}");
    }

    /// [E130 review] A production-sized instance: twelve squadrons publishing
    /// full views. Whole-map operations on `ctx` and `ctx.peers` must not hit
    /// the engine's map-size limit.
    #[tokio::test]
    async fn twelve_peers_fit_in_a_scripts_context() {
        let asset = "scriptmanypeers";
        let _pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Many", "classes": ["crypto"], "max_exposure_usdc": 5
        })).unwrap();
        store::insert_hidden_for_test(m, "fn entry(ctx) { let n = 0; for id in ctx.peers.keys() { n += 1; } \
            ctx.tmp = 1; let k = \"peers\" in ctx; let all = ctx.peers.values(); \
            #{ hold: `peers ok ${n >= 12} ${k}` } } fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let base = ctx(asset, DynamicConfig::default());
        for i in 0..12 {
            let mut c = ctx(asset, DynamicConfig::default());
            c.squadron_id = format!("manypeers-{i}");
            c.maker_market = Some(MarketConfig { yes_token: MarketId::new(&format!("mp{i}-w-yes")), ..c.market.clone() });
            c.maker_snapshot = Some(c.snapshot.clone());
            c.ultra_market = Some(MarketConfig { yes_token: MarketId::new(&format!("mp{i}-u-yes")), ..c.market.clone() });
            c.ultra_snapshot = Some(c.snapshot.clone());
            crate::vipers::scripted::peers::publish(&c);
        }
        strat.evaluate_entry(&base).await.unwrap();
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("peers ok true true"), "{status}");
    }

    /// [E130 review] An exit pass with nothing held builds no context, so it
    /// reads no watch: a switched-off viper lets its ladder idle out.
    #[tokio::test]
    async fn an_exit_pass_with_nothing_held_reads_no_watch() {
        let asset = "scriptwatchidle";
        let _pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Watch idle", "classes": ["crypto"], "max_exposure_usdc": 5,
            "watch": [{ "name": "ladder", "kind": "strike_ladder", "near_money": 4 }]
        })).unwrap();
        store::insert_hidden_for_test(m, "fn entry(ctx) { () } fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        strat.evaluate_exit(&c).await.unwrap();
        let row = viper_status::snapshot(Some(asset)).into_iter().find(|r| r.strategy == strat.name);
        assert!(row.and_then(|r| r.reads).is_none(), "an exit pass with nothing held read the watch");
    }

    /// [E130] A script that declares a `strike_ladder` watch reads `()` with a
    /// reason until the ladder is ready, then its rungs and fit.
    #[tokio::test]
    async fn a_watched_ladder_reads_unit_with_a_reason_then_its_rungs_and_fit() {
        let asset = "scriptwatch";
        let _pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Watch", "classes": ["crypto"], "max_exposure_usdc": 5,
            "watch": [{ "name": "ladder", "kind": "strike_ladder", "near_money": 4 }]
        })).unwrap();
        store::insert_hidden_for_test(m, "fn entry(ctx) { let l = ctx.watch.ladder; \
            if l == () { return #{ hold: `waiting: ${ctx.watch_status.ladder}` }; } \
            #{ hold: `rungs ${l.rungs.len()} fit ${l.fit.n} first ${l.rungs[0].strike} status ${ctx.watch_status.ladder}` } } \
            fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        strat.evaluate_entry(&c).await.unwrap();
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("waiting: listing the ladder"), "{status}");

        let rungs: Vec<crate::venues::core::LadderListing> = (0..6).map(|i| crate::venues::core::LadderListing {
            strike: Decimal::from(99_800 + 100 * i), yes_token: MarketId::new(&format!("{asset}-r{i}#yes")),
            no_token: MarketId::new(&format!("{asset}-r{i}#no")), book_key: format!("{asset}-r{i}"), yes_mid: None, volume: 0.0,
            condition_id: format!("{asset}-r{i}"), market_name: format!("{asset} r{i}"), is_neg_risk: false,
        }).collect();
        let now = Utc::now();
        // Not across an hour boundary: the ladder inserted below must be the
        // one the next read asks for.
        if crate::vipers::scripted::watch::next_hour_close(now) - now < chrono::Duration::seconds(5) {
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        }
        let now = Utc::now();
        for (i, p) in [(1, dec!(0.70)), (2, dec!(0.55)), (3, dec!(0.40)), (4, dec!(0.25))] {
            crate::helpers::book_clock::note(&format!("{asset}-r{i}"), now,
                crate::helpers::book_tape::Top { bid: p - dec!(0.01), bid_sz: dec!(10), ask: p + dec!(0.01), ask_sz: dec!(10) });
        }
        // The four middle rungs have books; the reader's width (4) is taken
        // around the ladder's own at-the-money rung (no oracle in this test
        // context reaches those strikes).
        let rungs: Vec<_> = rungs.into_iter().skip(1).take(4).collect();
        crate::vipers::scripted::watch::insert_ready_for_test(asset, crate::vipers::scripted::watch::next_hour_close(now), rungs);
        strat.evaluate_entry(&c).await.unwrap();
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("rungs 4 fit 4 first 99900 status ready"), "{status}");
        // [E130 1d] The card's summary of the same read.
        let row = viper_status::snapshot(Some(asset)).into_iter().find(|r| r.strategy == strat.name).unwrap();
        let w = &row.reads.as_ref().expect("reads")["watch"][0];
        assert_eq!((w["status"].as_str(), w["streamed"].as_i64(), w["quoted"].as_i64()), (Some("ready"), Some(4), Some(4)), "{w}");
        assert_eq!(w["fit"]["n"].as_i64(), Some(4));
    }

    /// [E130] A paper basket on the viper's own market and a peer's: both
    /// legs written at once under one id, counted once, never sold leg by
    /// leg, never holding the squadron's rotation, and a second basket
    /// refused while the first is open.
    #[tokio::test]
    async fn a_paper_basket_buys_its_legs_together_and_holds_them_as_one() {
        let asset = "basketself";
        let pool = pool(asset).await;
        let peer = ctx("basketpeer", DynamicConfig::default());
        crate::vipers::scripted::peers::publish(&peer);
        store::insert_hidden_for_test(manifest(asset, dec!(20)), "fn entry(ctx) { \
            #{ basket: [ #{ market: \"self\", side: \"yes\", price: 0.42, shares: 5 }, \
                         #{ market: \"peer:basketpeer-open:hourly\", side: \"no\", price: 0.59, shares: 5 } ], \
               reason: `pair, holding ${ctx.basket}` } } \
            fn exit(ctx, pos) { #{ sell: 0.01, reason: \"must not run on a leg\" } }");
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        strat.evaluate_entry(&c).await.unwrap();
        let rows = paper::open_rows(&pool, &c.squadron_id, asset).await;
        assert_eq!(rows.len(), 2, "{rows:?}");
        let id = rows[0].basket_id.clone().expect("a basket id");
        assert!(rows.iter().all(|r| r.basket_id.as_deref() == Some(id.as_str())));
        let mut legs: Vec<_> = rows.iter().map(|r| (r.leg_index, r.token_id.clone(), r.side.clone(), r.leg_asset.clone())).collect();
        legs.sort();
        assert_eq!(legs, vec![
            (Some(0), "basketself-yes".to_string(), "YES".to_string(), None),
            (Some(1), "basketpeer-no".to_string(), "NO".to_string(), Some("basketpeer".to_string())),
        ]);
        assert!(rows.iter().all(|r| r.entry_reason.starts_with("pair, holding")), "the script saw no basket before it had one");

        strat.evaluate_entry(&c).await.unwrap();
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("already holds basket"), "{status}");
        assert_eq!(paper::open_rows(&pool, &c.squadron_id, asset).await.len(), 2, "no second basket");

        strat.evaluate_exit(&c).await.unwrap();
        assert_eq!(paper::open_rows(&pool, &c.squadron_id, asset).await.len(), 2, "exit() never sells a leg");
        assert!(!paper::holds_open(&c.squadron_id, Utc::now()), "a basket does not hold the squadron's rotation");
        let s = paper::summary(&pool, asset).await;
        assert_eq!((s.open, s.closed), (1, 0), "one basket is one open position");

        // The script sees what it holds.
        let v = basket_value(&paper::cached_for(&c.squadron_id, asset), Utc::now()).cast::<rhai::Map>();
        assert_eq!(v["id"].clone().into_string().unwrap(), id);
        assert_eq!(v["legs"].clone().cast::<rhai::Array>().len(), 2);
    }

    /// [E130] A basket's legs settle one by one at their own close; the basket
    /// scores once every leg has, as the sum of its legs.
    #[tokio::test]
    async fn a_basket_scores_once_its_last_leg_settles() {
        let asset = "basketsettle";
        let pool = pool(asset).await;
        store::insert_hidden_for_test(manifest(asset, dec!(20)), E2E);
        let strat = ScriptedStrategy::new(asset);
        let c = ctx(asset, DynamicConfig::default());
        let now = Utc::now();
        let leg = |i: i64, token: &str, close: chrono::DateTime<Utc>| PaperRow {
            id: 0, script: asset.into(), squadron_id: c.squadron_id.clone(), condition_id: format!("{token}-c"),
            token_id: token.into(), market: token.into(), side: "YES".into(), opened_at: now - chrono::Duration::minutes(30),
            close_time: Some(close), entry_price: dec!(0.40), shares: dec!(5), entry_fee: dec!(0.05), take_profit: None,
            entry_reason: "t".into(), script_hash: "h".into(), closed_at: None, exit_price: None, exit_fee: None,
            exit_reason: None, close_hash: None, pnl: None, basket_id: Some("b-test".into()), leg_index: Some(i),
            leg_asset: None, leg_book_age_ms: Some(10),
        };
        let early = now - chrono::Duration::minutes(5);
        let late = now + chrono::Duration::minutes(30);
        paper::insert_basket(&pool, asset, &[leg(0, "bs-a", early), leg(1, "bs-b", late)]).await.unwrap();
        paper::set_resolution_for_test("bs-a", dec!(1));
        strat.evaluate_exit(&c).await.unwrap();
        let s = paper::summary(&pool, asset).await;
        assert_eq!((s.open, s.closed, s.scored), (1, 0, 0), "one leg settled, the basket is still open");
        let page = paper::window_page(&pool, &paper::PaperWindowFilter::default(), None, 1).await;
        assert_eq!(page.len(), 2, "a page never splits a basket");
        // The second leg's close passes and it settles at 0.
        sqlx::query("UPDATE script_paper SET close_time = ? WHERE token_id = 'bs-b'").bind(early.to_rfc3339()).execute(&pool).await.unwrap();
        paper::cache_remove(&c.squadron_id, asset, 0);
        let mut b = paper::open_rows(&pool, &c.squadron_id, asset).await;
        assert_eq!(b.len(), 1);
        let mut r = b.remove(0);
        paper::cache_remove(&c.squadron_id, asset, r.id);
        r.close_time = Some(early);
        paper::cache_add(&c.squadron_id, asset, r);
        paper::set_resolution_for_test("bs-b", dec!(0));
        strat.evaluate_exit(&c).await.unwrap();
        let s = paper::summary(&pool, asset).await;
        assert_eq!((s.open, s.closed, s.scored, s.wins), (0, 1, 1, 1));
        // (1 - 0.40) * 5 - 0.05 + (0 - 0.40) * 5 - 0.05
        assert_eq!(s.pnl, dec!(0.90));
        let t = paper::window_totals(&pool, &paper::PaperWindowFilter::default()).await;
        assert_eq!((t.closed, t.wins, t.open), (1, 1, 0));
    }

    /// [E130] Ladder legs from a declared watch, YES at the rung's ask and NO
    /// off its YES bid, and the refusals that keep a basket whole.
    #[tokio::test]
    async fn watch_legs_price_off_the_rung_and_a_bad_leg_refuses_the_basket() {
        use crate::vipers::scripted::basket::{price, Budget, LegSpec, LegRef};
        use crate::vipers::scripted::runtime::Side;
        let asset = "basketwatch";
        let now = Utc::now();
        if crate::vipers::scripted::watch::next_hour_close(now) - now < chrono::Duration::seconds(5) {
            tokio::time::sleep(std::time::Duration::from_secs(6)).await;
        }
        let now = Utc::now();
        let rungs: Vec<crate::venues::core::LadderListing> = (0..3).map(|i| crate::venues::core::LadderListing {
            strike: Decimal::from(99_900 + 100 * i), yes_token: MarketId::new(&format!("{asset}-r{i}#yes")),
            no_token: MarketId::new(&format!("{asset}-r{i}#no")), book_key: format!("{asset}-r{i}"), yes_mid: None, volume: 0.0,
            condition_id: format!("{asset}-r{i}"), market_name: format!("{asset} above {}", 99_900 + 100 * i), is_neg_risk: false,
        }).collect();
        crate::helpers::book_clock::note(&format!("{asset}-r0"), now,
            crate::helpers::book_tape::Top { bid: dec!(0.60), bid_sz: dec!(40), ask: dec!(0.62), ask_sz: dec!(30) });
        crate::helpers::book_clock::note(&format!("{asset}-r1"), now - chrono::Duration::seconds(30),
            crate::helpers::book_tape::Top { bid: dec!(0.45), bid_sz: dec!(40), ask: dec!(0.47), ask_sz: dec!(30) });
        crate::helpers::book_clock::note(&format!("{asset}-r2"), now,
            crate::helpers::book_tape::Top { bid: dec!(0), bid_sz: dec!(0), ask: dec!(0.30), ask_sz: dec!(3) });
        crate::vipers::scripted::watch::insert_ready_for_test(asset, crate::vipers::scripted::watch::next_hour_close(now), rungs);
        let watch = vec![crate::vipers::scripted::manifest::WatchSpec { name: "ladder".into(), kind: "strike_ladder".into(), near_money: 12 }];
        let c = ctx(asset, DynamicConfig::default());
        let budget = Budget { paper: true, exposure: Decimal::ZERO, max_exposure: dec!(20), collateral: None };
        let leg = |m: &str, side: Side, price: Decimal, shares: Decimal| LegSpec {
            market: LegRef::parse(m).unwrap(), label: m.into(), side, price, shares,
        };
        let ok = price(&c, &[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:ladder:99900", Side::No, dec!(0.40), dec!(5))],
                       &watch, &budget, Utc::now()).unwrap();
        assert_eq!(ok[1].quote.ask, dec!(0.40), "NO at 1 - the YES bid 0.60");
        assert_eq!(ok[1].quote.token.as_str(), "basketwatch-r0#no");
        assert_eq!(ok[1].quote.condition_id, "basketwatch-r0");
        let yes = price(&c, &[leg("self", Side::No, dec!(0.59), dec!(5)), leg("watch:ladder:99900.00", Side::Yes, dec!(0.62), dec!(5))],
                        &watch, &budget, Utc::now()).unwrap();
        assert_eq!(yes[1].quote.ask, dec!(0.62), "a strike matches however it is written");
        let refused = |legs: &[LegSpec]| price(&c, legs, &watch, &budget, Utc::now()).unwrap_err();
        let quiet = price(&c, &[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:ladder:100000", Side::Yes, dec!(0.47), dec!(5))],
                          &watch, &budget, Utc::now()).unwrap();
        assert!(quiet[1].quote.book_age_ms.is_some_and(|a| a >= 30_000), "a quiet book is priced, its age recorded");
        assert!(refused(&[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:ladder:100100", Side::No, dec!(0.99), dec!(5))]).contains("no NO ask"),
                "an empty YES bid is no NO ask, not a NO at $1");
        assert!(refused(&[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:ladder:100100", Side::Yes, dec!(0.30), dec!(5))]).contains("shows only"),
                "a leg is refused, not cut, when the ask is shallower than asked");
        assert!(refused(&[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("self", Side::No, dec!(0.59), dec!(5))]).contains("two legs on one market"));
        assert!(refused(&[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:other:99900", Side::Yes, dec!(0.62), dec!(5))]).contains("no watch named"));
        assert!(refused(&[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("peer:nobody-open:hourly", Side::Yes, dec!(0.5), dec!(5))]).contains("no squadron"));
        assert!(refused(&[leg("self", Side::Yes, dec!(0.30), dec!(5)), leg("watch:ladder:99900", Side::No, dec!(0.40), dec!(5))]).contains("below the YES ask"));
        let tight = Budget { max_exposure: dec!(3), ..budget };
        assert!(price(&c, &[leg("self", Side::Yes, dec!(0.42), dec!(5)), leg("watch:ladder:99900", Side::No, dec!(0.40), dec!(5))],
                      &watch, &tight, Utc::now()).unwrap_err().contains("exposure cap"), "the cap counts the legs together");
    }

    /// [B95] A feed that has not printed yet (oracle 0 after a start, or while
    /// it is down) is no price at all: every template holds, and the context
    /// says so, instead of reading a level of $0.
    #[tokio::test]
    async fn an_oracle_of_zero_is_no_price_and_every_template_holds() {
        for t in crate::vipers::scripted::templates::all() {
            let asset = format!("scriptzero{}", t.id.replace('_', ""));
            let pool = pool(&asset).await;
            let mut m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(t.manifest.clone()).unwrap();
            m.name = asset.clone();
            store::insert_hidden_for_test(m.clone(), t.source);
            let strat = ScriptedStrategy::new(&asset);
            let mut c = ctx(&asset, DynamicConfig::default());
            c.market.market_close_time = Some(Utc::now() + chrono::Duration::minutes(5));
            c.snapshot.oracle_price = Decimal::ZERO;
            c.snapshot.velocity = Decimal::ZERO;
            let map = crate::vipers::scripted::context::build(&c, &m.resolve_params(&Default::default()), &crate::vipers::scripted::context::Account { ghost: false, exposure: Decimal::ZERO, max_exposure: dec!(5), day_pnl: Decimal::ZERO });
            assert!(map["oracle"].is_unit(), "{}: oracle must be ()", t.id);
            assert!(map["velocity"].is_unit(), "{}: velocity must be ()", t.id);
            assert_eq!(map["has_price_feed"].as_bool().ok(), Some(false), "{}", t.id);
            strat.evaluate_entry(&c).await.unwrap();
            let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM script_paper").fetch_one(&pool).await.unwrap();
            assert_eq!(n, 0, "{}: no paper entry on a $0 oracle", t.id);
        }
        // A script that compares without checking for `()`: the comparison is
        // false, its else branch buys, and only the engine's refusal stops it.
        let asset = "scriptzerocmp";
        let pool = pool(asset).await;
        let m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(serde_json::json!({
            "name": asset, "display_name": "Cmp", "classes": ["crypto"], "max_exposure_usdc": 5
        })).unwrap();
        store::insert_hidden_for_test(m, "fn entry(ctx) { if ctx.oracle > ctx.strike { #{ hold: \"above\" } } \
            else { #{ buy: \"no\", price: ctx.no.ask, shares: 5 } } } fn exit(ctx, pos) { () }");
        let strat = ScriptedStrategy::new(asset);
        let mut c = ctx(asset, DynamicConfig::default());
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::minutes(5));
        c.snapshot.oracle_price = Decimal::ZERO;
        strat.evaluate_entry(&c).await.unwrap();
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM script_paper").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "the engine refuses the entry while the feed has no price");
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("oracle price unknown"), "{status}");
    }

    /// The momentum starter in real units: `ctx.velocity` is a dollar move, the
    /// threshold a fraction of the price, so at $100,100 and 0.001 the line is
    /// about $100. A $30 move holds; a $120 move buys the side it points to.
    #[tokio::test]
    async fn the_momentum_starter_reads_velocity_in_dollars() {
        let t = crate::vipers::scripted::templates::all().into_iter().find(|t| t.id == "momentum").unwrap();
        let asset = "scriptmomunits";
        let pool = pool(asset).await;
        let mut m: crate::vipers::scripted::manifest::Manifest = serde_json::from_value(t.manifest.clone()).unwrap();
        m.name = asset.into();
        store::insert_hidden_for_test(m, t.source);
        let strat = ScriptedStrategy::new(asset);

        let mut c = ctx(asset, DynamicConfig::default());
        c.snapshot.velocity = dec!(30);
        strat.evaluate_entry(&c).await.unwrap();
        assert!(paper::open_rows(&pool, &c.squadron_id, asset).await.is_empty(), "$30 in five seconds is noise at $100,100");
        let status = serde_json::to_string(&viper_status::snapshot(Some(asset))).unwrap();
        assert!(status.contains("inside ±$100.10"), "{status}");

        c.snapshot.velocity = dec!(-120);
        strat.evaluate_entry(&c).await.unwrap();
        let rows = paper::open_rows(&pool, &c.squadron_id, asset).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].side, "NO", "a fall buys NO");
    }

    #[test]
    fn only_the_live_switch_reaches_the_order_path_and_the_instance_decides_real() {
        let mut c = CustomViperConfig::default();
        assert_eq!(mode(&c, false), Mode::Paper, "off by default, even on a live instance");
        c.live = true;
        assert_eq!(mode(&c, true), Mode::Orders { ghost: true }, "a simulated instance simulates");
        assert_eq!(mode(&c, false), Mode::Orders { ghost: false }, "real only when both are on");
    }
}
