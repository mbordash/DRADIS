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

//! [E132] Closing Sniper: in the last minutes of a squadron's 15-minute crypto
//! market, buy the side the market already calls a near-certainty and hold it
//! to settlement.
//!
//! The rule, in order:
//! 1. The favorite is the side with the higher bid (the higher real ask when
//!    neither side has a bid).
//! 2. Its bid must have held at or above `sniper_hold_floor` for
//!    `sniper_hold_secs` without a break, so a one-tick spike does not count.
//! 3. Only in the last `sniper_window_secs` before the close (the venue loop's
//!    own entry cutoff still stops entries in the final minute).
//! 4. Only while the favorite's ask is inside `sniper_min_ask`..=`sniper_max_ask`,
//!    and the ask shows enough contracts for the order.
//! 5. With `sniper_min_z` above 0 (off by default), only while the oracle sits at
//!    least that many expected moves past the strike on the favorite's side
//!    ([`strike_z`]), and has for `sniper_z_hold_secs` without a break; a
//!    distance that cannot be measured refuses the entry.
//! 6. One position per market, inside the squadron's exposure cap; taker at the
//!    ask; held to settlement, unless `sniper_exit_on_cross` is on (off by
//!    default): then it sells when the oracle crosses the strike against the
//!    position while the bid is still worth taking ([`cross_exit`]), and does
//!    not buy that market again.
//!
//! The payoff is lopsided by construction: a win earns the few cents between
//! the ask and $1 less the taker fee, a loss costs the whole stake. The market
//! prices these favorites close to fairly, so this viper is shipped for what it
//! shows (a steady, explainable stream of decisions on a fresh install in ghost
//! mode), not for a promised edge. The defaults are conservative on purpose.
//!
//! Venue agnostic: it trades the squadron's ultra-short market wherever the
//! venue's loop flies one (Kalshi, Polymarket International) and idles with the
//! reason where none is listed (Polymarket US). It needs no oracle or strike,
//! only the market's own book and close time, unless the strike distance floor
//! or the cross exit is on, which need both.

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};

use crate::orchestrator::strategy::{MarketRole, Strategy, StrategyContext};
use crate::state::{OrderParams, PositionKey, StrategySignal, StrategyStatus};
use crate::venues::core::TimeInForce;

pub const STRATEGY_NAME: &str = "SniperStrategy";
/// Taxonomy kind id (`viper_kind.id`), the Control Tower card's `statusKey`.
pub const KIND: &str = "sniper";

/// A book older than this is not traded against.
const MAX_SNAPSHOT_AGE_SECS: i64 = 10;
/// Evaluations further apart than this break a hold run: the bid was not being
/// watched, so it cannot be said to have held. Loose enough for a slow tick
/// (Kalshi's dashboard pass runs inline) not to cost a run; the loops tick at
/// least twice a second (every 50 ms on Polymarket International), so even its
/// 30 s hold is watched hundreds of times, not two or three.
const HOLD_GAP_SECS: i64 = 15;
/// The same for the strike distance, whose hold is only seconds long: a gap near
/// the hold itself would let two readings pass for a run. Kalshi's inline account
/// syncs usually take well under this; one that stalls for longer starts the hold
/// again, so a slow venue delays a buy and never lets one through unwatched.
const Z_GAP_SECS: i64 = 4;
/// The venue loops' default last-minute entry cutoff on a 15-minute market.
const ULTRA_ENTRY_CUTOFF_SECS: i64 = 60;
/// Runs not touched for this long are dropped (markets rotate every 15 minutes).
const RUN_PRUNE_SECS: i64 = 3600;

/// Which side the market favors on a tick, by the higher bid, else the higher
/// real ask (see [`favorite`]). Ties go to YES, which is as arbitrary as any
/// choice and only matters on a 50/50 book the hold floor rejects anyway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fav { Yes, No }

impl Fav {
    fn label(self) -> &'static str { match self { Fav::Yes => "yes", Fav::No => "no" } }
}

/// An ask that is really there: the loops fill an empty side with 1.00 and no
/// depth, which would otherwise read as the strongest favorite of all.
fn real_ask(ask: Decimal, depth: Decimal) -> Option<Decimal> {
    (ask > Decimal::ZERO && ask < Decimal::ONE && depth > Decimal::ZERO).then_some(ask)
}

/// A bid that is really there: an empty bid side reads 0.
fn real_bid(bid: Decimal) -> Option<Decimal> {
    (bid > Decimal::ZERO && bid < Decimal::ONE).then_some(bid)
}

/// The favorite: the side with the higher bid, or, with no bid on either side,
/// the higher ask that is really there; `None` with neither.
///
/// The bid decides first because it is what the hold run tracks, and because
/// late in a window the winning side's ask is often gone (nobody sells below
/// $1) while the losing side still offers at a cent or two. Choosing by asks
/// alone named the loser the favorite on those ticks, read its empty bid, and
/// restarted the run, so on Polymarket International's books the 120 s hold
/// was never reached (0 entries in the first ~35 demo windows, 2026-12-17).
pub fn favorite(yes_bid: Decimal, yes_ask: Decimal, yes_depth: Decimal,
                no_bid: Decimal, no_ask: Decimal, no_depth: Decimal) -> Option<Fav> {
    match (real_bid(yes_bid), real_bid(no_bid)) {
        (Some(y), Some(n)) if y != n => return Some(if y > n { Fav::Yes } else { Fav::No }),
        (Some(_), None) => return Some(Fav::Yes),
        (None, Some(_)) => return Some(Fav::No),
        _ => {}
    }
    match (real_ask(yes_ask, yes_depth), real_ask(no_ask, no_depth)) {
        (Some(y), Some(n)) => Some(if y >= n { Fav::Yes } else { Fav::No }),
        (Some(_), None) => Some(Fav::Yes),
        (None, Some(_)) => Some(Fav::No),
        (None, None) => None,
    }
}

/// A run of evaluations during which one side's bid stayed at or above the
/// floor: when it began, and when it was last seen.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Run { side: Fav, since: DateTime<Utc>, last: DateTime<Utc> }

fn runs() -> &'static Mutex<HashMap<String, Run>> {
    static R: OnceLock<Mutex<HashMap<String, Run>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Per squadron and market: two squadrons on one market (or one squadron on
/// consecutive markets) never share a run.
fn run_key(squadron: &str, market_yes_token: &str) -> String {
    format!("{squadron}|{market_yes_token}")
}

/// Record this tick's observation and return how long the favorite's bid has
/// held above the floor (0 when it does not hold now).
fn observe(key: &str, side: Fav, bid_holds: bool, now: DateTime<Utc>) -> i64 {
    track(key, side, bid_holds, HOLD_GAP_SECS, now)
}

/// The strike distance's own run, per rule: changing the minimum or how it is
/// measured starts a new one, as time held under the old rule says nothing.
fn z_run_key(key: &str, dc: &crate::helpers::dynamic_config::DynamicConfig) -> String {
    format!("{key}|z|{}|{}", dc.sniper_min_z.normalize(), dc.sniper_z_recent_vol)
}

/// How long the strike distance has held at or above its minimum. Half the hold
/// is the longest it may go unwatched, so a short hold still needs readings
/// inside it.
fn observe_z(z_key: &str, side: Fav, clears: bool, hold: i64, now: DateTime<Utc>) -> i64 {
    track(z_key, side, clears, Z_GAP_SECS.min((hold / 2).max(1)), now)
}

/// Seconds a condition has held without a break. A side change, a tick where it
/// does not hold, or more than `max_gap` between evaluations starts it again.
fn track(key: &str, side: Fav, holds: bool, max_gap: i64, now: DateTime<Utc>) -> i64 {
    let mut m = runs().lock().unwrap_or_else(|p| p.into_inner());
    if m.len() > 256 {
        m.retain(|_, r| (now - r.last).num_seconds() <= RUN_PRUNE_SECS);
    }
    if !holds {
        m.remove(key);
        return 0;
    }
    let r = m.entry(key.to_string()).or_insert(Run { side, since: now, last: now });
    if r.side != side || (now - r.last).num_seconds() > max_gap {
        *r = Run { side, since: now, last: now };
    }
    r.last = now;
    (now - r.since).num_seconds().max(0)
}

// ── [E135/E140] Strike distance ──────────────────────────────────────────────
// One-minute moves over the last hour and ten-second moves over the last ten
// minutes, as in the paper scripts the floor was tested with (sniper_zfloor,
// sniper_zfloor_v2), but overlapping: a move is taken from every sample, not
// from one a minute. With one a minute the reading depended on which second the
// samples happened to land on, by about 14%, and near the floor that alone
// decided four entries in ten (2026-12-28 study, after a loss that passed at
// 2.29 on a reading the steadier one puts at 2.11).

/// Prices kept for the last hour's volatility, and the move they are read over.
const SLOW_STEP_SECS: i64 = 10;
const SLOW_LAG_SECS: i64 = 60;
const SLOW_KEEP: usize = 361;
/// A move across a longer gap is not one step of the walk, and is skipped.
const SLOW_MAX_GAP_SECS: i64 = 180;
/// Less than this watched and the volatility is unknown.
const SLOW_MIN_COVER_SECS: i64 = 2_400;
/// The same for the last ten minutes'.
const FAST_STEP_SECS: i64 = 1;
const FAST_LAG_SECS: i64 = 10;
const FAST_KEEP: usize = 601;
const FAST_MAX_GAP_SECS: i64 = 30;
const FAST_MIN_COVER_SECS: i64 = 400;
const FAST_WINDOW_SECS: i64 = 600;
/// The settlement averages the index over the last minute, so about half of it
/// does not add to the distance the price can still travel.
const SETTLE_AVG_SECS: i64 = 30;
const MIN_TAU_SECS: i64 = 10;

/// One squadron's recent oracle prices as (unix seconds, price).
#[derive(Debug, Default)]
struct OraclePath { slow: VecDeque<(i64, f64)>, fast: VecDeque<(i64, f64)> }

impl OraclePath {
    fn push(&mut self, now: i64, price: f64) {
        if !(price.is_finite() && price > 0.0) { return; }
        for (q, step, keep) in [(&mut self.slow, SLOW_STEP_SECS, SLOW_KEEP), (&mut self.fast, FAST_STEP_SECS, FAST_KEEP)] {
            if q.back().is_none_or(|(t, _)| now - t >= step) {
                q.push_back((now, price));
                if q.len() > keep { q.pop_front(); }
            }
        }
    }
}

/// Variance of the log return per second from overlapping moves: each sample
/// against the latest one at least `lag` seconds before it. Matched by time, not
/// by position, so a slow tick stretches one move instead of skewing them all.
/// `None` with under `min_cover` seconds watched.
fn variance_per_sec(samples: impl Iterator<Item = (i64, f64)>, lag: i64, max_gap: i64, min_cover: i64) -> Option<f64> {
    let s: Vec<(i64, f64)> = samples.collect();
    let (mut sum, mut secs, mut cover, mut j) = (0.0, 0i64, 0i64, 0usize);
    for i in 1..s.len() {
        let (t, p) = s[i];
        let step = t - s[i - 1].0;
        if step <= max_gap { cover += step; }
        while s[j + 1].0 <= t - lag { j += 1; }
        let dt = t - s[j].0;
        if dt >= lag && dt <= max_gap {
            sum += (p / s[j].1).ln().powi(2);
            secs += dt;
        }
    }
    (cover >= min_cover && secs > 0).then(|| sum / secs as f64)
}

/// How far past the strike the oracle sits on the favorite's side, in expected
/// moves over the time left. Negative when it is on the wrong side.
#[derive(Debug, Clone, Copy, PartialEq)]
struct StrikeZ {
    /// By the last hour's volatility.
    hour: f64,
    /// By the larger of the last hour's and the last ten minutes'; `None`
    /// while the ten-minute one is unknown.
    recent: Option<f64>,
}

/// Why a strike distance could not be measured, in the operator's words.
type Unknown = &'static str;
const NO_STRIKE: Unknown = "the market's strike price is not known yet";
const NO_ORACLE: Unknown = "no oracle price";
const NOT_YET: Unknown = "the entry window is not open yet";
const WARMING_UP: Unknown = "still collecting prices, about 40 minutes after an engine start";
const FLAT: Unknown = "the price has not moved in the last hour";
const NO_RECENT: Unknown = "too few prices in the last ten minutes";

fn strike_z(path: &OraclePath, side: Fav, oracle: f64, strike: f64, now: i64, secs_to_close: i64) -> std::result::Result<StrikeZ, Unknown> {
    if !(strike.is_finite() && strike > 0.0) { return Err(NO_STRIKE); }
    if !(oracle.is_finite() && oracle > 0.0) { return Err(NO_ORACLE); }
    let v60 = variance_per_sec(path.slow.iter().copied(), SLOW_LAG_SECS, SLOW_MAX_GAP_SECS, SLOW_MIN_COVER_SECS).ok_or(WARMING_UP)?;
    // A price that never moved gives no volatility to measure against.
    if v60 <= 0.0 { return Err(FLAT); }
    let v10 = variance_per_sec(
        path.fast.iter().copied().filter(|(t, _)| *t >= now - FAST_WINDOW_SECS && *t < now).chain(std::iter::once((now, oracle))),
        FAST_LAG_SECS, FAST_MAX_GAP_SECS, FAST_MIN_COVER_SECS);
    let tau = (secs_to_close - SETTLE_AVG_SECS).max(MIN_TAU_SECS) as f64;
    let gap = match side { Fav::Yes => (oracle / strike).ln(), Fav::No => (strike / oracle).ln() };
    let z = |v: f64| gap / (v * tau).sqrt();
    Ok(StrikeZ { hour: z(v60), recent: v10.map(|v| z(v.max(v60))) })
}

/// The strike distance floor: `Err` with the reason when it refuses the entry.
/// Off at zero (or below). A distance that is unknown refuses, because the floor
/// is there to stop entries nothing vouches for.
fn z_floor(min_z: Decimal, use_recent: bool, z: std::result::Result<StrikeZ, Unknown>) -> std::result::Result<(), String> {
    if min_z <= Decimal::ZERO { return Ok(()); }
    let floor = min_z.to_f64().unwrap_or(f64::INFINITY);
    match z.and_then(|z| if use_recent { z.recent.ok_or(NO_RECENT) } else { Ok(z.hour) }) {
        Err(why) => Err(format!("strike distance unknown: {why}")),
        Ok(v) if v < floor => Err(format!("strike distance {v:.2} is under the {min_z} minimum")),
        Ok(_) => Ok(()),
    }
}

// ── Cross exit ───────────────────────────────────────────────────────────────
// The rule the paper copy `sniper_stop_oracle` ran from 2026-11-20: 1,260 paper
// trades, 14 losses cut, 16 winners sold, net about zero. It is insurance
// against a whole-stake loss, not an edge, which is why it ships off.

/// Above this the market still calls the position a near-certainty, whatever
/// one oracle tick says: not a flip.
const EXIT_MAX_BID: Decimal = dec!(0.90);
/// Never sold under this: by then most of the stake is gone, and holding keeps
/// the chance of a reversal.
const EXIT_MIN_BID: Decimal = dec!(0.50);
/// Not sold in the first moments: the entry is still settling.
const EXIT_MIN_HELD_SECS: i64 = 5;
/// Not sold this close to the close: the settlement average is mostly made.
const EXIT_MIN_SECS_TO_CLOSE: i64 = 20;

/// What the cross exit makes of a held position this tick.
#[derive(Debug, Clone, Copy, PartialEq)]
enum CrossExit {
    /// The oracle is at or past the strike on our side, or cannot be read.
    Hold,
    /// Crossed, but not sold, with why.
    CrossedHeld(&'static str),
    Sell,
}

fn cross_exit(side: Fav, oracle: Decimal, strike: Option<Decimal>, bid: Decimal, held_secs: i64, secs_to_close: i64) -> CrossExit {
    // No price or no strike is not a cross: an outage must never sell.
    let Some(strike) = strike.filter(|k| *k > Decimal::ZERO) else { return CrossExit::Hold };
    if oracle <= Decimal::ZERO { return CrossExit::Hold; }
    let crossed = match side { Fav::Yes => oracle < strike, Fav::No => oracle > strike };
    if !crossed { return CrossExit::Hold; }
    if held_secs < EXIT_MIN_HELD_SECS { return CrossExit::CrossedHeld("just bought"); }
    if secs_to_close <= EXIT_MIN_SECS_TO_CLOSE { return CrossExit::CrossedHeld("too close to the close to sell"); }
    if bid > EXIT_MAX_BID { return CrossExit::CrossedHeld("the bid is still above 0.90"); }
    if bid < EXIT_MIN_BID { return CrossExit::CrossedHeld("the bid is under 0.50"); }
    CrossExit::Sell
}

/// Markets a cross exit has signalled on, by [`run_key`]: not bought again, or a
/// price swinging across the strike would be bought and sold in turns.
fn exited() -> &'static Mutex<HashMap<String, DateTime<Utc>>> {
    static X: OnceLock<Mutex<HashMap<String, DateTime<Utc>>>> = OnceLock::new();
    X.get_or_init(|| Mutex::new(HashMap::new()))
}

fn paths() -> &'static Mutex<HashMap<String, OraclePath>> {
    static P: OnceLock<Mutex<HashMap<String, OraclePath>>> = OnceLock::new();
    P.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The order size: whole contracts outside Polymarket International (Kalshi and
/// Polymarket US buy whole), and never below the venue's minimum.
pub fn order_shares(contracts: Decimal, whole: bool, min_shares: Decimal) -> Option<Decimal> {
    let s = if whole { contracts.floor() } else { contracts };
    (s > Decimal::ZERO && s >= min_shares).then_some(s)
}

/// The sale's limit. On Kalshi and Polymarket US, the floor itself: the order
/// still fills at the best bids there are, and a book falling while it is sent
/// trades down to the floor instead of killing it. A simulated sale books its
/// limit, and Polymarket International's loop takes its own tick off the price
/// and reads it as the bid it was marked at, so there it is the bid.
fn exit_limit(bid: Decimal, ghost: bool, intl: bool) -> Decimal {
    if ghost || intl { bid } else { EXIT_MIN_BID }
}

/// Why the squadron has no 15-minute market to trade, in the operator's words.
fn no_market_reason() -> &'static str {
    if crate::venues::venue_name() == "us_retail" {
        "no 15-minute markets on this venue"
    } else if !crate::helpers::dynamic_config::ultra_short_market_enabled() {
        "the 15-minute market is off (Setup: Ultra-short Market)"
    } else {
        "waiting for this squadron's 15-minute market"
    }
}

pub struct SniperStrategy;

impl SniperStrategy {
    pub fn new() -> Self { Self }
}

impl Default for SniperStrategy {
    fn default() -> Self { Self::new() }
}

#[async_trait]
impl Strategy for SniperStrategy {
    async fn evaluate_entry(&self, full: &StrategyContext) -> Result<StrategySignal> {
        let dc = &full.dynamic_config;
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&full.crypto_filter, STRATEGY_NAME, r);
        // One clock for the sample and the measurement below.
        let now = Utc::now();
        // Sampled on every tick, switched off or between markets included, so the
        // strike distance is ready when the floor or the viper is switched on. An
        // oracle of 0 is "no price", which `push` drops.
        if full.has_price_feed {
            if let Some(p) = full.snapshot.oracle_price.to_f64().filter(|p| *p > 0.0) {
                paths().lock().unwrap_or_else(|e| e.into_inner())
                    .entry(full.squadron_id.clone()).or_default().push(now.timestamp(), p);
            }
        }
        if !dc.sniper_enabled {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }
        if full.sports.is_some() || full.market_class.as_deref().is_some_and(|c| c != "crypto") {
            idle("not a crypto market");
            return Ok(StrategySignal::NoSignal);
        }
        let Some(ctx) = full.view(MarketRole::UltraShort) else {
            idle(no_market_reason());
            return Ok(StrategySignal::NoSignal);
        };
        let (market, snap) = (&ctx.market, &ctx.snapshot);
        // Standing lines (not refusals) go to the card's detail, so the refusal
        // ledger the advisor reads counts only what actually stopped a buy.
        let note = |d: String| {
            crate::helpers::viper_status::report_detail(&full.crypto_filter, STRATEGY_NAME, Some(d));
        };

        // One position per market, whichever side it was taken on; said first,
        // so the card reads "holding" while it holds rather than a band check.
        let exposure = {
            let pos = ctx.positions.lock().await;
            for tok in [&market.yes_token, &market.no_token] {
                if pos.get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, tok.clone()))
                    .is_some_and(|p| p.shares > Decimal::ZERO)
                {
                    if dc.sniper_exit_on_cross {
                        note(format!("holding {}, sells if the price crosses the strike", market.market_name));
                        idle("holding this market");
                    } else {
                        note(format!("holding {} to settlement", market.market_name));
                        idle("holding this market to settlement");
                    }
                    return Ok(StrategySignal::NoSignal);
                }
            }
            pos.iter()
                .filter(|(k, _)| k.strategy == STRATEGY_NAME && k.squadron == ctx.squadron_id)
                .filter(|(_, p)| p.counts_toward_exposure(now))
                .map(|(_, p)| p.shares * p.avg_entry)
                .sum::<Decimal>()
        };

        let key = run_key(&ctx.squadron_id, market.yes_token.as_str());
        if exited().lock().unwrap_or_else(|e| e.into_inner()).contains_key(&key) {
            idle("already sold this market after the price crossed the strike");
            return Ok(StrategySignal::NoSignal);
        }

        let Some(close) = market.market_close_time else {
            idle("market has no close time");
            return Ok(StrategySignal::NoSignal);
        };
        let t = (close - now).num_seconds();

        // The run is tracked on every tick, inside the window or not, so a
        // favorite that settled early is ready the moment the window opens. A
        // quiet book (an old snapshot) does not break it: nothing has changed.
        let Some(side) = favorite(snap.yes_bid, snap.yes_ask, snap.yes_ask_depth, snap.no_bid, snap.no_ask, snap.no_ask_depth) else {
            // Nothing to measure a distance for: its hold is broken.
            runs().lock().unwrap_or_else(|p| p.into_inner()).remove(&z_run_key(&key, dc));
            idle("no clear favorite (no bid leads and no ask on either side)");
            return Ok(StrategySignal::NoSignal);
        };
        let (token, bid, ask, ask_depth, fee_bps) = match side {
            Fav::Yes => (market.yes_token.clone(), snap.yes_bid, snap.yes_ask, snap.yes_ask_depth, market.yes_fee_bps),
            Fav::No => (market.no_token.clone(), snap.no_bid, snap.no_ask, snap.no_ask_depth, market.no_fee_bps),
        };
        let held = observe(&key, side, bid > Decimal::ZERO && bid >= dc.sniper_hold_floor, now);

        // Measured from just before the window opens, whatever the checks below
        // say, so the distance's own hold runs alongside them and not after.
        // Measured with the floor off too, for the entry's logged reason.
        let z = if t > dc.sniper_window_secs + dc.sniper_z_hold_secs.max(0) { Err(NOT_YET) } else {
            match (market.strike_price.and_then(|k| k.to_f64()), snap.oracle_price.to_f64().filter(|_| ctx.has_price_feed)) {
                (None, _) => Err(NO_STRIKE),
                (_, None) => Err(NO_ORACLE),
                (Some(strike), Some(oracle)) => paths().lock().unwrap_or_else(|e| e.into_inner())
                    .get(&ctx.squadron_id).ok_or(NO_ORACLE)
                    .and_then(|p| strike_z(p, side, oracle, strike, now.timestamp(), t)),
            }
        };
        let floor_on = dc.sniper_min_z > Decimal::ZERO;
        let cleared = z_floor(dc.sniper_min_z, dc.sniper_z_recent_vol, z);
        let z_held = if floor_on { observe_z(&z_run_key(&key, dc), side, cleared.is_ok(), dc.sniper_z_hold_secs, now) } else { 0 };

        if t <= 0 {
            idle("market closed");
            return Ok(StrategySignal::NoSignal);
        }
        if t > dc.sniper_window_secs {
            note(format!("watching {}: {}s to close, enters in the last {}s", market.market_name, t, dc.sniper_window_secs));
            idle(&format!("outside the last {}s", dc.sniper_window_secs));
            return Ok(StrategySignal::NoSignal);
        }
        if held < dc.sniper_hold_secs {
            if bid > Decimal::ZERO {
                idle(&format!("{} bid {} has held at or above {} for {}s of {}s",
                    side.label(), bid, dc.sniper_hold_floor, held, dc.sniper_hold_secs));
            } else {
                idle(&format!("{} has no bid yet (needs one at or above {} for {}s)",
                    side.label(), dc.sniper_hold_floor, dc.sniper_hold_secs));
            }
            return Ok(StrategySignal::NoSignal);
        }
        if ask < dc.sniper_min_ask || ask > dc.sniper_max_ask {
            idle(&format!("{} ask {} outside {}-{}", side.label(), ask, dc.sniper_min_ask, dc.sniper_max_ask));
            return Ok(StrategySignal::NoSignal);
        }
        if (now - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS {
            idle("order book is stale");
            return Ok(StrategySignal::NoSignal);
        }
        if let Err(why) = cleared {
            idle(&why);
            return Ok(StrategySignal::NoSignal);
        }
        if floor_on && z_held < dc.sniper_z_hold_secs {
            idle(&format!("strike distance has held at or above the {} minimum for {}s of {}s",
                dc.sniper_min_z, z_held, dc.sniper_z_hold_secs));
            return Ok(StrategySignal::NoSignal);
        }
        // The loop would drop the entry in these cases; say so here instead of
        // emitting a buy every tick that never goes out.
        let cutoff = dc.entry_cutoff_secs_or(ULTRA_ENTRY_CUTOFF_SECS);
        if t < cutoff {
            idle(&crate::helpers::viper_status::entry_cutoff_reason(cutoff));
            return Ok(StrategySignal::NoSignal);
        }
        if dc.squadron_held {
            idle(crate::helpers::viper_status::SQUADRON_HELD);
            return Ok(StrategySignal::NoSignal);
        }
        if crate::helpers::venue_status::paused() {
            idle(crate::helpers::venue_status::PAUSED_REASON);
            return Ok(StrategySignal::NoSignal);
        }

        let whole = crate::venues::venue_name() != "intl_clob";
        let Some(shares) = order_shares(dc.sniper_contracts, whole, crate::venues::min_order_shares()) else {
            idle(&format!("{} contracts is below this venue's minimum order of {}",
                dc.sniper_contracts, crate::venues::min_order_shares()));
            return Ok(StrategySignal::NoSignal);
        };
        if ask_depth < shares {
            idle(&format!("only {} contracts offered at {}, wants {}", ask_depth, ask, shares));
            return Ok(StrategySignal::NoSignal);
        }
        let cost = ask * shares;
        if exposure + cost > dc.sniper_max_exposure_usdc {
            crate::helpers::viper_status::report_buy_refused(&full.crypto_filter, STRATEGY_NAME, &format!(
                "exposure cap: ${:.2} open + ${:.2} for this order is over ${}", exposure, cost, dc.sniper_max_exposure_usdc));
            return Ok(StrategySignal::NoSignal);
        }
        if !dc.ghost_mode && crate::vipers::drawdown_limit_hit(full) {
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }

        let distance = z.ok().map(|z| format!(", z {:.2}{}{}", z.hour,
            z.recent.map(|r| format!(", recent z {r:.2}")).unwrap_or_default(),
            if floor_on { format!(", cleared for {z_held}s") } else { String::new() })).unwrap_or_default();
        let why = format!("{} favorite at {}, bid held at or above {} for {}s, {}s to close{}",
            side.label(), ask, dc.sniper_hold_floor, held, t, distance);
        // Debug only: the dispatcher logs the fill, and the loop may still
        // drop the signal (its action cooldown), which would repeat this line.
        tracing::debug!("🎯 [Closing Sniper] {} {} @ ${} on {} — {}{}", side.label().to_uppercase(), shares, ask,
            market.market_name, why, if dc.ghost_mode { " (simulated)" } else { "" });
        crate::helpers::metrics::stash_entry_reason(STRATEGY_NAME, token.as_str(), &why);
        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id: token,
                price: ask,
                shares,
                fee_bps: fee_bps as u16,
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market.condition_id.clone(),
                order_type: TimeInForce::Fak,
                post_only: false,
                ghost_mode: dc.ghost_mode,
            },
            pair_params: None,
        })
    }

    /// Held to settlement, unless the cross exit is on. It watches a position
    /// even after the viper is switched off: that stops new buys, not the
    /// protection on what is already held.
    async fn evaluate_exit(&self, full: &StrategyContext) -> Result<StrategySignal> {
        let dc = &full.dynamic_config;
        if !dc.sniper_exit_on_cross { return Ok(StrategySignal::NoSignal); }
        let Some(ctx) = full.view(MarketRole::UltraShort) else { return Ok(StrategySignal::NoSignal) };
        let (market, snap) = (&ctx.market, &ctx.snapshot);
        let now = Utc::now();
        let Some(close) = market.market_close_time else { return Ok(StrategySignal::NoSignal) };
        // A book or a price that stopped moving says nothing about a cross.
        if !ctx.has_price_feed || (now - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS {
            return Ok(StrategySignal::NoSignal);
        }
        for (side, token, bid, fee_bps) in [
            (Fav::Yes, &market.yes_token, snap.yes_bid, market.yes_fee_bps),
            (Fav::No, &market.no_token, snap.no_bid, market.no_fee_bps),
        ] {
            let Some((shares, opened_at)) = ctx.positions.lock().await
                .get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, token.clone()))
                .filter(|p| p.shares > Decimal::ZERO).map(|p| (p.shares, p.opened_at)) else { continue };
            let secs_to_close = (close - now).num_seconds();
            match cross_exit(side, snap.oracle_price, market.strike_price, bid, (now - opened_at).num_seconds(), secs_to_close) {
                CrossExit::Hold => {}
                CrossExit::CrossedHeld(why) => {
                    crate::helpers::viper_status::report_detail(&full.crypto_filter, STRATEGY_NAME, Some(format!(
                        "holding {}: the price crossed the strike, not sold: {why}", market.market_name)));
                }
                CrossExit::Sell => {
                    {
                        let mut x = exited().lock().unwrap_or_else(|e| e.into_inner());
                        x.retain(|_, t| (now - *t).num_seconds() <= RUN_PRUNE_SECS);
                        x.insert(run_key(&ctx.squadron_id, market.yes_token.as_str()), now);
                    }
                    return Ok(StrategySignal::Exit {
                        params: OrderParams {
                            token_id: token.clone(),
                            price: exit_limit(bid, dc.ghost_mode, crate::venues::venue_name() == "intl_clob"),
                            shares,
                            fee_bps: fee_bps as u16,
                            is_neg_risk: market.is_neg_risk,
                            market_name: market.market_name.clone(),
                            condition_id: market.condition_id.clone(),
                            order_type: TimeInForce::Fak,
                            post_only: false,
                            ghost_mode: dc.ghost_mode,
                        },
                        reason: format!("price crossed the strike: {} vs {}, {} bid {bid}, {secs_to_close}s to close",
                            snap.oracle_price.round_dp(6).normalize(), market.strike_price.unwrap_or_default().normalize(), side.label()),
                        exit_pair: false,
                    });
                }
            }
        }
        Ok(StrategySignal::NoSignal)
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { STRATEGY_NAME.to_string() }
    fn venue(&self) -> &'static str { "Ultra-short" }
    fn market_role(&self) -> MarketRole { MarketRole::UltraShort }
    fn max_exposure(&self) -> Decimal { crate::config::SNIPER_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Hold to settlement (whole stake at risk); optional exit on a strike cross" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: i64) -> DateTime<Utc> { DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap() }

    #[test]
    fn with_no_bids_the_favorite_is_the_higher_ask_that_is_really_there() {
        // No bids: the asks decide.
        let z = Decimal::ZERO;
        assert_eq!(favorite(z, dec!(0.98), dec!(10), z, dec!(0.03), dec!(10)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(0.02), dec!(10), z, dec!(0.975), dec!(10)), Some(Fav::No));
        // An empty side reads 1.00 with no depth: not the favorite.
        assert_eq!(favorite(z, dec!(0.98), dec!(10), z, dec!(1), dec!(0)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(1), dec!(0), z, dec!(0.03), dec!(4)), Some(Fav::No));
        assert_eq!(favorite(z, dec!(1), dec!(0), z, dec!(1), dec!(0)), None);
    }

    #[test]
    fn the_favorite_with_no_ask_left_is_still_the_favorite() {
        // Late in a window: YES bid 0.998, nobody selling YES; NO offered at
        // 0.01 with no bid. The ask-only rule named NO and reset the run.
        let z = Decimal::ZERO;
        assert_eq!(favorite(dec!(0.998), dec!(1), z, z, dec!(0.01), dec!(50)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(0.01), dec!(50), dec!(0.97), dec!(1), z), Some(Fav::No));
        // Both bids: the higher one; equal bids fall through to the asks.
        assert_eq!(favorite(dec!(0.02), dec!(0.98), dec!(5), dec!(0.96), dec!(0.97), dec!(5)), Some(Fav::No));
        assert_eq!(favorite(dec!(0.5), dec!(0.52), dec!(5), dec!(0.5), dec!(0.51), dec!(5)), Some(Fav::Yes));
    }

    #[test]
    fn a_run_counts_only_while_the_same_side_holds_without_a_gap() {
        let k = "sq|run-test-1";
        assert_eq!(observe(k, Fav::Yes, true, at(0)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(4)), 4);
        assert_eq!(observe(k, Fav::Yes, true, at(8)), 8);
        // A bid under the floor ends it.
        assert_eq!(observe(k, Fav::Yes, false, at(9)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(10)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(13)), 3);
        // The other side taking over starts again.
        assert_eq!(observe(k, Fav::No, true, at(14)), 0);
        assert_eq!(observe(k, Fav::No, true, at(18)), 4);
        // A slow tick does not; a real gap in evaluations does.
        assert_eq!(observe(k, Fav::No, true, at(30)), 16);
        assert_eq!(observe(k, Fav::No, true, at(50)), 0);
    }

    #[test]
    fn runs_are_per_squadron_and_market() {
        assert_eq!(observe("a|m-run-2", Fav::Yes, true, at(0)), 0);
        assert_eq!(observe("b|m-run-2", Fav::Yes, true, at(3)), 0);
        assert_eq!(observe("a|m-run-2", Fav::Yes, true, at(5)), 5);
    }

    #[test]
    fn shares_are_whole_where_the_venue_needs_it_and_never_under_its_minimum() {
        assert_eq!(order_shares(dec!(5), true, dec!(1)), Some(dec!(5)));
        assert_eq!(order_shares(dec!(5.7), true, dec!(1)), Some(dec!(5)));
        assert_eq!(order_shares(dec!(5.7), false, dec!(5)), Some(dec!(5.7)));
        assert_eq!(order_shares(dec!(3), false, dec!(5)), None);
        assert_eq!(order_shares(dec!(0.5), true, dec!(1)), None);
    }

    /// 70 minutes of prices every 10 s alternating by `bp`, ending at second 0.
    fn path(bp: impl Fn(i64) -> f64) -> OraclePath {
        let mut p = OraclePath::default();
        let mut px: f64 = 50_000.0;
        for i in 0..420 {
            let t = (i - 419) * 10;
            px *= 1.0 + if i % 2 == 0 { bp(t) } else { -bp(t) } / 10_000.0;
            p.push(t, px);
        }
        p
    }

    /// Minute samples that alternate by `bp` a minute, ten-second ones flat.
    fn minute_path(bp: f64) -> OraclePath {
        let mut p = OraclePath::default();
        for i in 0..61 {
            let px = if i % 2 == 0 { 50_000.0 } else { 50_000.0 * (bp / 10_000.0).exp() };
            p.slow.push_back(((i - 60) * 60, px));
        }
        p
    }

    #[test]
    fn strike_z_is_the_gap_over_the_expected_move() {
        // 6 bp a minute, 270 s to close = 240 s that count = 4 minutes:
        // expected move 12 bp. An 18 bp cushion is z 1.5.
        let p = minute_path(6.0);
        let k: f64 = 50_000.0;
        let up = k * (18.0f64 / 10_000.0).exp();
        let z = strike_z(&p, Fav::Yes, up, k, 0, 270).unwrap();
        assert!((z.hour - 1.5).abs() < 1e-6, "{z:?}");
        assert_eq!(z.recent, None, "no ten-second samples");
        // The other side of the same price is exactly as far the wrong way.
        assert!((strike_z(&p, Fav::No, up, k, 0, 270).unwrap().hour + 1.5).abs() < 1e-6);
        // The last seconds never divide by zero.
        assert!(strike_z(&p, Fav::Yes, up, k, 0, 5).unwrap().hour.is_finite());
    }

    /// A repeatable random walk of `n` seconds, one price a second.
    fn walk(n: i64) -> Vec<f64> {
        let (mut x, mut seed, mut out) = (0.0f64, 12_345u64, Vec::new());
        for _ in 0..n {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            x += ((seed >> 40) as f64 / (1u64 << 24) as f64 - 0.5) * 2.0e-4;
            out.push(50_000.0 * x.exp());
        }
        out
    }

    #[test]
    fn the_reading_does_not_depend_on_which_second_sampling_began() {
        let px = walk(5_000);
        let (now, last) = (4_999i64, px[4_999]);
        let read = |start: i64| {
            let mut p = OraclePath::default();
            for t in start..=now { p.push(t, px[t as usize]); }
            strike_z(&p, Fav::Yes, last, last * 0.998, now, 200).unwrap()
        };
        let all: Vec<StrikeZ> = (0..60).map(read).collect();
        let spread = |f: &dyn Fn(&StrikeZ) -> f64| {
            let v: Vec<f64> = all.iter().map(f).collect();
            let (lo, hi) = (v.iter().cloned().fold(f64::MAX, f64::min), v.iter().cloned().fold(f64::MIN, f64::max));
            (hi - lo) / lo
        };
        assert!(spread(&|z| z.hour) < 0.03, "{}", spread(&|z| z.hour));
        assert!(spread(&|z| z.recent.unwrap()) < 0.03, "{}", spread(&|z| z.recent.unwrap()));
        // One price a minute, as it used to be read, moves far more.
        let old: Vec<f64> = (0..60).map(|q| (0..60).map(|k| {
            let t = (now - q - 60 * k) as usize;
            (px[t] / px[t - 60]).ln().powi(2)
        }).sum::<f64>().sqrt()).collect();
        let (lo, hi) = (old.iter().cloned().fold(f64::MAX, f64::min), old.iter().cloned().fold(f64::MIN, f64::max));
        assert!((hi - lo) / lo > 0.10, "{}", (hi - lo) / lo);
    }

    #[test]
    fn a_move_is_matched_by_time_and_a_gap_is_not_one() {
        let v = |s: &[(i64, f64)], cover| variance_per_sec(s.iter().copied(), 10, 30, cover);
        // One 1% step seen by every sample within ten seconds after it, over 20 s.
        let steady: Vec<(i64, f64)> = (0..=20).map(|t| (t, if t < 5 { 100.0 } else { 101.0 })).collect();
        let step = (101.0f64 / 100.0).ln().powi(2);
        assert!((v(&steady, 20).unwrap() - 5.0 * step / 110.0).abs() < 1e-12);
        // Samples 3 s apart: each move spans 12 s and is counted as 12 s.
        let slow: Vec<(i64, f64)> = (0..=8).map(|i| (i * 3, 100.0 * (i as f64 * 0.001).exp())).collect();
        assert!((v(&slow, 20).unwrap() - 0.004f64.powi(2) / 12.0).abs() < 1e-12);
        // A 100 s hole is neither a move nor time watched.
        let mut hole: Vec<(i64, f64)> = (0..=20).map(|t| (t, 100.0)).collect();
        hole.extend((120..=140).map(|t| (t, 200.0)));
        assert_eq!(v(&hole, 40), Some(0.0));
        assert_eq!(v(&hole, 41), None);
        assert_eq!(v(&[], 0), None);
        assert_eq!(v(&[(0, 100.0)], 0), None);
    }

    #[test]
    fn the_distance_hold_starts_again_on_a_dip_a_flip_or_a_gap() {
        let k = "sq|z-run-1";
        assert_eq!(observe_z(k, Fav::No, true, 10, at(0)), 0);
        assert_eq!(observe_z(k, Fav::No, true, 10, at(4)), 4);
        assert_eq!(observe_z(k, Fav::No, false, 10, at(5)), 0);
        assert_eq!(observe_z(k, Fav::No, true, 10, at(6)), 0);
        assert_eq!(observe_z(k, Fav::No, true, 10, at(9)), 3);
        assert_eq!(observe_z(k, Fav::Yes, true, 10, at(10)), 0);
        assert_eq!(observe_z(k, Fav::Yes, true, 10, at(15)), 0, "5 s unwatched");
        // Another run started meanwhile leaves this one alone.
        assert_eq!(observe("sq|z-run-bid", Fav::Yes, true, at(16)), 0);
        assert_eq!(observe_z(k, Fav::Yes, true, 10, at(17)), 2);
        // A short hold needs readings inside it: 3 s unwatched is not 3 s held.
        assert_eq!(observe_z("sq|z-run-2", Fav::Yes, true, 3, at(0)), 0);
        assert_eq!(observe_z("sq|z-run-2", Fav::Yes, true, 3, at(3)), 0);
    }

    #[test]
    fn a_choppy_last_ten_minutes_lowers_only_the_recent_z() {
        // Alternating ticks cancel on the minute, so the slow samples are set.
        let mut p = path(|t| if t >= -600 { 4.0 } else { 1.0 });
        p.slow = minute_path(3.0).slow;
        let oracle = p.fast.back().unwrap().1;
        let z = strike_z(&p, Fav::Yes, oracle, oracle * 0.998, 0, 200).unwrap();
        assert!(z.recent.unwrap() < z.hour, "{z:?}");
        // A calm ten minutes never raises it above the hour's.
        let mut q = path(|_| 0.1);
        q.slow = minute_path(3.0).slow;
        let oracle = q.fast.back().unwrap().1;
        let z = strike_z(&q, Fav::Yes, oracle, oracle * 0.998, 0, 200).unwrap();
        assert_eq!(z.recent, Some(z.hour));
    }

    #[test]
    fn strike_z_is_unknown_without_enough_prices_or_a_strike() {
        let mut p = minute_path(6.0);
        assert_eq!(strike_z(&p, Fav::Yes, 0.0, 50_000.0, 0, 200), Err(NO_ORACLE));
        assert_eq!(strike_z(&p, Fav::Yes, 50_000.0, 0.0, 0, 200), Err(NO_STRIKE));
        while p.slow.len() > 41 { p.slow.pop_front(); }
        assert!(strike_z(&p, Fav::Yes, 50_100.0, 50_000.0, 0, 200).is_ok(), "40 minutes");
        p.slow.pop_front();
        assert_eq!(strike_z(&p, Fav::Yes, 50_100.0, 50_000.0, 0, 200), Err(WARMING_UP), "39 minutes");
        assert_eq!(strike_z(&minute_path(0.0), Fav::Yes, 50_100.0, 50_000.0, 0, 200), Err(FLAT));
    }

    #[test]
    fn samples_keep_their_spacing_and_their_limit() {
        let mut p = OraclePath::default();
        for t in 0..10_000 { p.push(t, 100.0); }
        p.push(10_000, 0.0);
        p.push(10_001, f64::NAN);
        assert_eq!((p.slow.len(), p.fast.len()), (SLOW_KEEP, FAST_KEEP));
        assert!(p.slow.iter().zip(p.slow.iter().skip(1)).all(|(a, b)| b.0 - a.0 == SLOW_STEP_SECS));
        assert!(p.fast.iter().zip(p.fast.iter().skip(1)).all(|(a, b)| b.0 - a.0 == FAST_STEP_SECS));
        assert!(p.fast.iter().all(|(_, x)| *x == 100.0));
    }

    #[test]
    fn the_floor_is_off_at_zero_and_refuses_what_it_cannot_measure() {
        let z = |hour, recent| Ok(StrikeZ { hour, recent });
        assert!(z_floor(dec!(0), false, Err(NO_STRIKE)).is_ok(), "off by default");
        assert!(z_floor(dec!(0), true, z(-3.0, None)).is_ok());
        assert!(z_floor(dec!(2.25), false, Err(NO_STRIKE)).is_err());
        assert!(z_floor(dec!(2.25), false, z(2.25, None)).is_ok(), "at the floor passes");
        assert!(z_floor(dec!(2.25), false, z(2.24, Some(9.0))).is_err());
        // The recent setting reads the recent figure, and needs it.
        assert!(z_floor(dec!(2.25), true, z(3.0, Some(2.0))).is_err());
        assert!(z_floor(dec!(2.25), true, z(3.0, Some(2.3))).is_ok());
        assert!(z_floor(dec!(2.25), true, z(3.0, None)).unwrap_err().contains(NO_RECENT));
    }

    /// Through `evaluate_entry`: the same book buys with the floor off or
    /// cleared, and is refused, with the reason on the card, when it is not.
    #[tokio::test]
    async fn the_floor_decides_a_real_entry() {
        use crate::helpers::dynamic_config::DynamicConfig;
        use crate::state::{MarketConfig, MarketSnapshot, PositionMap};
        use std::sync::Arc;
        let run_at = |secs: i64, min_z: Decimal, primed: bool, hold: i64, tag: &'static str| async move {
            let now = Utc::now();
            let mut dc = DynamicConfig::default();
            dc.ghost_mode = true;
            dc.sniper_enabled = true;
            dc.sniper_hold_secs = 0;
            dc.sniper_min_ask = dec!(0.97);
            dc.sniper_max_ask = dec!(0.985);
            dc.sniper_contracts = dec!(5);
            dc.sniper_max_exposure_usdc = dec!(5);
            dc.sniper_min_z = min_z;
            dc.sniper_z_hold_secs = hold;
            let market = MarketConfig {
                yes_token: crate::venues::core::MarketId::new(format!("{tag}-y")),
                no_token: crate::venues::core::MarketId::new(format!("{tag}-n")),
                market_name: tag.into(), strike_price: Some(dec!(50000)), window_secs: Some(900),
                market_close_time: Some(now + chrono::Duration::seconds(secs)),
                is_neg_risk: false, condition_id: "cid".into(), yes_fee_bps: 0, no_fee_bps: 0,
            };
            // 9 bp over the strike; with 200 s left that is z ~0.9 at 6 bp a minute.
            let zero = Decimal::ZERO;
            let snap = MarketSnapshot {
                yes_bid: dec!(0.97), yes_bid_depth: dec!(100), yes_ask: dec!(0.975), yes_ask_depth: dec!(100),
                no_bid: dec!(0.02), no_bid_depth: dec!(100), no_ask: dec!(0.03), no_ask_depth: dec!(100),
                yes_bid_depth_total: dec!(100), yes_ask_depth_total: dec!(100),
                no_bid_depth_total: dec!(100), no_ask_depth_total: dec!(100),
                oracle_price: dec!(50045),
                velocity: zero, velocity_1s: zero, acceleration: zero, funding_rate: zero,
                oracle_drift_60m: zero, oracle_drift_10m: zero, hist_vol: zero,
                institutional_pulse: zero, tide_coherence: zero, tradfi_velocity: zero, macro_coherence: zero,
                vix_proxy: zero, vix_velocity: zero, oi_delta_pct: zero, cvd_ratio: zero,
                secs_to_expiry: 200, timestamp: now,
            };
            if primed {
                let mut p = minute_path(6.0);
                for s in p.slow.iter_mut() { s.0 += now.timestamp(); }
                paths().lock().unwrap().insert(tag.into(), p);
            }
            let c = StrategyContext {
                market_class: Some("crypto".into()), has_price_feed: true, squadron_id: tag.into(),
                market: market.clone(), snapshot: snap.clone(),
                positions: Arc::new(tokio::sync::Mutex::new(PositionMap::new())),
                session_pnl: dec!(0), starting_collateral: dec!(100), available_collateral: dec!(100),
                crypto_filter: tag.into(), market_started_at: now,
                maker_market: None, maker_snapshot: None,
                ultra_market: Some(market), ultra_snapshot: Some(snap),
                dynamic_config: Arc::new(dc), arb_market_lockouts: None, sports: None,
            };
            let sig = SniperStrategy::new().evaluate_entry(&c).await.unwrap();
            let reason = crate::helpers::viper_status::snapshot(Some(tag)).into_iter()
                .find(|v| v.strategy == STRATEGY_NAME).and_then(|v| v.last_reason).unwrap_or_default();
            (matches!(sig, StrategySignal::Entry { .. }), reason)
        };
        let run = |min_z, primed, hold, tag| run_at(200, min_z, primed, hold, tag);
        assert!(run(dec!(0), false, 10, "z-off").await.0, "off: buys with nothing measured");
        assert!(run(dec!(0.5), true, 0, "z-clear").await.0, "cleared");
        // Cleared, but only just: it waits, and buys once the run is long enough.
        let (bought, why) = run(dec!(0.5), true, 10, "z-hold").await;
        assert!(!bought && why.contains("for 0s of 10s"), "{why}");
        let began = Utc::now() - chrono::Duration::seconds(12);
        runs().lock().unwrap().insert(format!("{}|z|0.5|false", run_key("z-hold", "z-hold-y")),
            Run { side: Fav::Yes, since: began, last: Utc::now() });
        assert!(run(dec!(0.5), true, 10, "z-hold").await.0, "held long enough");
        // Time held at 0.5 does not count toward a minimum raised to 0.6.
        let (bought, why) = run(dec!(0.6), true, 10, "z-hold").await;
        assert!(!bought && why.contains("for 0s of 10s"), "{why}");
        // The hold starts its own length before the window, while the entry is
        // still refused for being early, and not sooner.
        let begun = |tag: &str| runs().lock().unwrap().contains_key(&format!("{}|z|0.3|false", run_key(tag, &format!("{tag}-y"))));
        let window = DynamicConfig::default().sniper_window_secs;
        let (bought, why) = run_at(window + 6, dec!(0.3), true, 10, "z-pre").await;
        assert!(!bought && why.contains("outside the last") && begun("z-pre"), "{why}");
        run_at(window + 20, dec!(0.3), true, 10, "z-early").await;
        assert!(!begun("z-early"));
        let (bought, why) = run(dec!(2.25), true, 0, "z-under").await;
        assert!(!bought && why.contains("is under the 2.25 minimum"), "{why}");
        let (bought, why) = run(dec!(2.25), false, 0, "z-cold").await;
        assert!(!bought && why.contains(WARMING_UP), "{why}");
    }

    #[test]
    fn a_cross_sells_only_while_the_bid_is_worth_taking() {
        let k = Some(dec!(50000));
        let (under, over) = (dec!(49990), dec!(50010));
        // Each side loses on its own side of the strike.
        assert_eq!(cross_exit(Fav::Yes, under, k, dec!(0.70), 60, 90), CrossExit::Sell);
        assert_eq!(cross_exit(Fav::No, over, k, dec!(0.70), 60, 90), CrossExit::Sell);
        assert_eq!(cross_exit(Fav::Yes, over, k, dec!(0.70), 60, 90), CrossExit::Hold);
        assert_eq!(cross_exit(Fav::No, under, k, dec!(0.70), 60, 90), CrossExit::Hold);
        assert_eq!(cross_exit(Fav::Yes, dec!(50000), k, dec!(0.70), 60, 90), CrossExit::Hold, "at the strike is not across it");
        // The bid band, inclusive at both ends.
        assert_eq!(cross_exit(Fav::Yes, under, k, dec!(0.90), 60, 90), CrossExit::Sell);
        assert_eq!(cross_exit(Fav::Yes, under, k, dec!(0.50), 60, 90), CrossExit::Sell);
        for bid in [dec!(0.901), dec!(0.499), dec!(0)] {
            assert!(matches!(cross_exit(Fav::Yes, under, k, bid, 60, 90), CrossExit::CrossedHeld(_)), "{bid}");
        }
        // Just bought, and the last seconds.
        assert!(matches!(cross_exit(Fav::Yes, under, k, dec!(0.70), 4, 90), CrossExit::CrossedHeld(_)));
        assert_eq!(cross_exit(Fav::Yes, under, k, dec!(0.70), 5, 21), CrossExit::Sell);
        assert!(matches!(cross_exit(Fav::Yes, under, k, dec!(0.70), 60, 20), CrossExit::CrossedHeld(_)));
        // A missing price or strike never sells.
        assert_eq!(cross_exit(Fav::Yes, dec!(0), k, dec!(0.70), 60, 90), CrossExit::Hold);
        assert_eq!(cross_exit(Fav::No, over, None, dec!(0.70), 60, 90), CrossExit::Hold);
        assert_eq!(cross_exit(Fav::No, over, Some(dec!(0)), dec!(0.70), 60, 90), CrossExit::Hold);
    }

    #[test]
    fn a_live_sale_may_fill_down_to_the_floor() {
        assert_eq!(exit_limit(dec!(0.72), false, false), EXIT_MIN_BID);
        assert_eq!(exit_limit(dec!(0.72), false, true), dec!(0.72), "the loop there takes its own tick off");
        assert_eq!(exit_limit(dec!(0.72), true, false), dec!(0.72), "a simulated sale fills at its limit");
    }

    /// Through `evaluate_exit` and back through `evaluate_entry`.
    #[tokio::test]
    async fn the_cross_exit_sells_a_real_position_once_and_only_when_on() {
        use crate::helpers::dynamic_config::DynamicConfig;
        use crate::state::{MarketConfig, MarketSnapshot, Position, PositionMap};
        use crate::venues::core::MarketId;
        use std::sync::Arc;
        let ctx = |tag: &str, on: bool, enabled: bool, oracle: Decimal, no_bid: Decimal, age: i64, held: bool| {
            let now = Utc::now();
            let mut dc = DynamicConfig::default();
            dc.ghost_mode = false;
            dc.sniper_enabled = enabled;
            dc.sniper_exit_on_cross = on;
            dc.sniper_hold_secs = 0;
            let market = MarketConfig {
                yes_token: MarketId::new(format!("{tag}-y")), no_token: MarketId::new(format!("{tag}-n")),
                market_name: tag.into(), strike_price: Some(dec!(50000)), window_secs: Some(900),
                market_close_time: Some(now + chrono::Duration::seconds(100)),
                is_neg_risk: false, condition_id: "cid".into(), yes_fee_bps: 0, no_fee_bps: 0,
            };
            let zero = Decimal::ZERO;
            let snap = MarketSnapshot {
                yes_bid: Decimal::ONE - no_bid - dec!(0.01), yes_bid_depth: dec!(100), yes_ask: Decimal::ONE - no_bid, yes_ask_depth: dec!(100),
                no_bid, no_bid_depth: dec!(100), no_ask: no_bid + dec!(0.01), no_ask_depth: dec!(100),
                yes_bid_depth_total: dec!(100), yes_ask_depth_total: dec!(100),
                no_bid_depth_total: dec!(100), no_ask_depth_total: dec!(100),
                oracle_price: oracle,
                velocity: zero, velocity_1s: zero, acceleration: zero, funding_rate: zero,
                oracle_drift_60m: zero, oracle_drift_10m: zero, hist_vol: zero,
                institutional_pulse: zero, tide_coherence: zero, tradfi_velocity: zero, macro_coherence: zero,
                vix_proxy: zero, vix_velocity: zero, oi_delta_pct: zero, cvd_ratio: zero,
                secs_to_expiry: 100, timestamp: now - chrono::Duration::seconds(age),
            };
            let mut pos = PositionMap::new();
            if held {
                pos.insert(PositionKey::new(tag, STRATEGY_NAME, market.no_token.clone()), Position {
                    shares: dec!(20), avg_entry: dec!(0.98), opened_at: now - chrono::Duration::seconds(60), close_time: None,
                    market_name: tag.into(), pair_token_id: market.yes_token.clone(), fill_confirmed_at: Some(now),
                    paired_leg_token_id: None, entry_fee: dec!(0.03),
                });
            }
            StrategyContext {
                market_class: Some("crypto".into()), has_price_feed: true, squadron_id: tag.into(),
                market: market.clone(), snapshot: snap.clone(),
                positions: Arc::new(tokio::sync::Mutex::new(pos)),
                session_pnl: dec!(0), starting_collateral: dec!(100), available_collateral: dec!(100),
                crypto_filter: tag.into(), market_started_at: now,
                maker_market: None, maker_snapshot: None,
                ultra_market: Some(market), ultra_snapshot: Some(snap),
                dynamic_config: Arc::new(dc), arb_market_lockouts: None, sports: None,
            }
        };
        let s = SniperStrategy::new();
        let sells = |c: StrategyContext| async move {
            !matches!(SniperStrategy::new().evaluate_exit(&c).await.unwrap(), StrategySignal::NoSignal)
        };
        let over = dec!(50020);
        assert!(!sells(ctx("x-off", false, true, over, dec!(0.70), 0, true)).await, "off holds to settlement");
        assert!(!sells(ctx("x-ours", true, true, dec!(49980), dec!(0.70), 0, true)).await, "still on our side");
        assert!(!sells(ctx("x-stale", true, true, over, dec!(0.70), 11, true)).await, "a stale book is not a cross");
        assert!(!sells(ctx("x-flat", true, true, over, dec!(0.70), 0, false)).await, "nothing held");
        assert!(sells(ctx("x-disabled", true, false, over, dec!(0.70), 0, true)).await, "a held position keeps its protection when the viper is switched off");

        let StrategySignal::Exit { params, reason, exit_pair } = s.evaluate_exit(&ctx("x-on", true, true, over, dec!(0.70), 0, true)).await.unwrap()
            else { panic!("expected a sale") };
        assert_eq!((params.token_id.as_str(), params.shares, params.order_type, exit_pair), ("x-on-n", dec!(20), TimeInForce::Fak, false));
        assert!(reason.contains("crossed the strike") && reason.contains("no bid 0.70"), "{reason}");
        // Sold: the same market is left alone even when the favorite is back.
        let why = |tag: &'static str| crate::helpers::viper_status::snapshot(Some(tag)).into_iter()
            .find(|v| v.strategy == STRATEGY_NAME).and_then(|v| v.last_reason).unwrap_or_default();
        assert!(matches!(s.evaluate_entry(&ctx("x-on", true, true, dec!(49000), dec!(0.97), 0, false)).await.unwrap(), StrategySignal::NoSignal));
        assert!(why("x-on").contains("already sold this market"), "{}", why("x-on"));
        assert!(matches!(s.evaluate_entry(&ctx("x-new", true, true, dec!(49000), dec!(0.97), 0, false)).await.unwrap(), StrategySignal::Entry { .. }),
            "another market still buys: {}", why("x-new"));
    }

    #[test]
    fn it_trades_the_ultra_short_market() {
        assert_eq!(SniperStrategy::new().market_role(), MarketRole::UltraShort);
    }
}
