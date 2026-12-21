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

//! [E137 S] Convergence's observe-only shadow ledger.
//!
//! Every historical test of Convergence's signals failed (E137 phase 0 and
//! follow-ups B–H), but two things cannot be tested from history: the
//! sub-second velocity and Kalshi order-book gates, and P&L net of fees at the
//! real ask. This ledger records, on BTC hourly markets between 10:00 and 15:30
//! ET, the first qualifying minute of each hour in four pre-registered lanes:
//!
//! * `gates`: the live signal stack (pulse direction through the OBI veto),
//!   the persistence debounce and the price gates: what Convergence would buy,
//!   minus its position, exposure and cooldown checks.
//! * `no_pulse`: the same stack with the direction taken from CVD and the
//!   pulse and coherence gates skipped.
//! * `giveback`: follow-up F's lean as a fresh test: BTC's 10- and 60-minute
//!   drift agree, both past the coherence deadband, the 60-minute drift under
//!   the exhaustion cap, and the 10-minute drift on the same side for 15
//!   minutes; buy the side AGAINST the drift.
//! * `control`: a fixed side per hour (alternating by the close), a
//!   calibration check of what paying the ask costs (about −fee − half-spread).
//!
//! Each row carries the entry side's ask and bid, the opposite side's ask at
//! the same instant, and every gate input; it is scored at the venue's
//! resolution, net of the taker fee on whole contracts rounded up to the cent
//! (as Kalshi charges). It never places an order, never touches positions or
//! the trade list, and runs whether or not Convergence is enabled and whether
//! or not the drawdown halt is on. Database work is spawned so a slow write
//! never stalls the venue loop.
//!
//! Read rule (pre-registered, ROADMAP-DETAILS E137 phase S): `pnl_hold` per
//! contract is the sole primary; a lane has an edge only if it is > 0 with
//! day-clustered z >= 2.4 at a single look (100 settled rows per lane or eight
//! weeks, whichever first) and the same sign in both halves.

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use chrono::{DateTime, Timelike, Utc};
use chrono_tz::America::New_York as Eastern;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use tracing::{info, warn};

use crate::config;
use crate::helpers::db;
use crate::orchestrator::StrategyContext;
use crate::venues::core::{MarketId, TokenResolution};
use crate::vipers::convergence_impl::{price_gates, signal_gates, streak_holds, obi_yes, Direction, Streak, ConvergenceStrategyImpl};

pub const LANE_GATES: &str = "gates";
pub const LANE_NO_PULSE: &str = "no_pulse";
pub const LANE_GIVEBACK: &str = "giveback";
pub const LANE_CONTROL: &str = "control";
pub const LANES: [&str; 4] = [LANE_GATES, LANE_NO_PULSE, LANE_GIVEBACK, LANE_CONTROL];

/// Entry window, minutes after midnight US/Eastern: 10:00 to 15:30.
const WINDOW_FROM_MIN_ET: u32 = 10 * 60;
const WINDOW_TO_MIN_ET: u32 = 15 * 60 + 30;
/// The live stack refuses under 900 s to resolution (`ENTRY_MIN_SECS_TO_RESOLUTION`).
const MIN_SECS_LEFT: i64 = 900;
/// Kalshi pins the hourly strike by minute 5–7; start every lane after that so
/// all four see the same strike.
const PIN_SECS: i64 = 8 * 60;
/// Not in the first minute after the squadron took the market.
const MIN_SECS_SINCE_START: i64 = 60;
/// A snapshot older than this is not a reading.
const MAX_SNAPSHOT_AGE_SECS: i64 = 5;
/// Giveback: the 10-minute drift must have stayed on one side this long.
const GIVEBACK_HOLD_SECS: u64 = 15 * 60;
/// Giveback and control buy anything in this band; the gated lanes use the
/// viper's own entry band through `price_gates`.
const WIDE_BAND: (Decimal, Decimal) = (dec!(0.20), dec!(0.80));
const SWEEP_SECS: u64 = 10;
/// One resolver call per token at most this often (Anchor's cadence).
const PROBE_SECS: u64 = 60;
/// Back-off after a failed ledger load or write.
const RETRY_SECS: u64 = 60;
/// Giveback's drift deadband, fixed so the pre-registered lane cannot move
/// under a Control Tower knob (follow-up F used 0.05%).
const GIVEBACK_DEADBAND_PCT: Decimal = dec!(0.0005);
/// An unresolved row is written off, unscored, this long after its close.
const GIVE_UP_SECS: i64 = 24 * 3600;

#[derive(Default)]
struct Globals {
    /// Restart guard: (lane, close_s) already in the table, loaded once.
    recorded: Mutex<HashSet<(String, i64)>>,
    loaded: Mutex<LoadState>,
    /// Writes in flight, so one tick's spawn is not repeated by the next.
    inflight: Mutex<HashSet<(String, i64)>>,
    /// Persistence streaks per (lane, market), so two BTC hourly squadrons on
    /// different strikes do not reset each other.
    streaks: Mutex<HashMap<(&'static str, String), Streak>>,
    /// Giveback: sign of the 10-minute drift and when it took that sign.
    d10_side: Mutex<Option<(bool, Instant)>>,
    /// Rows still open, by (lane, close_s): extremes of the entry side's bid.
    extremes: Mutex<HashMap<(String, i64), Extremes>>,
    last_sweep: Mutex<Option<Instant>>,
    sweeping: Mutex<bool>,
    /// Last resolver call per token.
    probed: Mutex<HashMap<String, Instant>>,
    /// Earliest next load attempt after a failed one.
    load_retry_at: Mutex<Option<Instant>>,
    /// Writes that failed, by (lane, close_s), and when.
    failed: Mutex<HashMap<(String, i64), Instant>>,
}

#[derive(Default, PartialEq, Eq, Clone, Copy, Debug)]
enum LoadState { #[default] No, Loading, Done }

#[derive(Clone, Debug)]
struct Extremes { token: String, peak: f64, peak_at: DateTime<Utc>, trough: f64, trough_at: DateTime<Utc> }

fn globals(asset: &str) -> &'static Globals {
    static R: OnceLock<Mutex<HashMap<String, &'static Globals>>> = OnceLock::new();
    let mut m = R.get_or_init(Default::default).lock().unwrap_or_else(|p| p.into_inner());
    m.entry(asset.to_string()).or_insert_with(|| Box::leak(Box::default()))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> { m.lock().unwrap_or_else(|p| p.into_inner()) }

/// Minutes after midnight US/Eastern.
fn et_minute(now: DateTime<Utc>) -> u32 {
    let et = now.with_timezone(&Eastern);
    et.hour() * 60 + et.minute()
}

/// Inside the entry window: weekday 10:00–15:30 ET, at least `PIN_SECS` into
/// the hour and `MIN_SECS_LEFT` before the close.
fn in_window(now: DateTime<Utc>, secs_left: i64, secs_since_start: i64) -> bool {
    use chrono::Datelike;
    let wd = now.with_timezone(&Eastern).weekday().number_from_monday();
    let m = et_minute(now);
    wd <= 5
        && (WINDOW_FROM_MIN_ET..=WINDOW_TO_MIN_ET).contains(&m)
        && (MIN_SECS_LEFT..=3600 - PIN_SECS).contains(&secs_left)
        && secs_since_start >= MIN_SECS_SINCE_START
}

/// Taker fee for `contracts` whole contracts at `price`, rounded up to the cent
/// per order, as Kalshi charges it.
pub(crate) fn order_fee(price: Decimal, contracts: Decimal) -> f64 {
    let raw = crate::venues::taker_fee_per_share(price) * contracts;
    let cents = (raw * dec!(100)).ceil();
    (cents / dec!(100)).to_f64().unwrap_or(0.0)
}

/// Whole contracts the viper's position size buys at `ask`, at least one.
fn contracts_for(size: Decimal, ask: Decimal) -> Decimal {
    if ask <= Decimal::ZERO { return Decimal::ONE; }
    (size / ask).floor().max(Decimal::ONE)
}

/// Net P&L of holding `contracts` bought at `ask` (paying `fee`) to a
/// resolution price `px` (1, 0, or 0.5 on a tie).
pub(crate) fn hold_pnl(contracts: f64, ask: f64, fee: f64, px: f64) -> f64 {
    contracts * (px - ask) - fee
}

/// The giveback rule at this instant: `Some(buy_yes)` (true = buy YES, i.e.
/// fade a fall) when it fires. `d10_side` is the side the 10-minute drift has
/// held and since when.
fn giveback_side(d10: Decimal, d60: Decimal, deadband: Decimal, exhaustion: Decimal, d10_side: Option<(bool, Instant)>, now: Instant) -> Option<bool> {
    let up = d10 > Decimal::ZERO;
    let aligned = (d10 > Decimal::ZERO) == (d60 > Decimal::ZERO) && d10 != Decimal::ZERO && d60 != Decimal::ZERO;
    let held = d10_side.is_some_and(|(s, since)| s == up && now.saturating_duration_since(since).as_secs() >= GIVEBACK_HOLD_SECS);
    (aligned && d10.abs() >= deadband && d60.abs() >= deadband && d60.abs() < exhaustion && held).then_some(!up)
}

/// The control lane's side for an hour: a deterministic hash of the close
/// (splitmix64), so the side is not confounded with the hour of day.
fn control_buys_yes(close_s: i64) -> bool {
    let mut z = (close_s as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    (z ^ (z >> 31)) & 1 == 0
}

/// Called every entry tick from Convergence, before its enable check. Cheap
/// when nothing qualifies; any database work is spawned.
pub fn observe(ctx: &StrategyContext) {
    let dc = &ctx.dynamic_config;
    if !dc.convergence_shadow_enabled { return; }
    if ctx.sports.is_some() || ctx.market_class.as_deref().is_some_and(|c| c != "crypto") { return; }
    if !ConvergenceStrategyImpl::is_btc(ctx) || crate::vipers::oracle_unknown(ctx) { return; }
    let asset = ctx.crypto_filter.to_lowercase();
    let g = globals(&asset);
    let now = Utc::now();
    let tick = Instant::now();
    let snap = &ctx.snapshot;
    if (now - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS { return; }

    // Giveback's 10-minute drift side, tracked every tick so the hold is real.
    {
        let up = snap.oracle_drift_10m > Decimal::ZERO;
        let mut side = lock(&g.d10_side);
        if snap.oracle_drift_10m == Decimal::ZERO {
            *side = None;
        } else if side.is_none_or(|(s, _)| s != up) {
            *side = Some((up, tick));
        }
    }

    let market = &ctx.market;
    // Bid extremes of open rows' entry sides.
    {
        let mut ex = lock(&g.extremes);
        if !ex.is_empty() {
            let yes_bid = snap.yes_bid.to_f64().unwrap_or(0.0);
            let no_bid = snap.no_bid.to_f64().unwrap_or(0.0);
            for e in ex.values_mut() {
                let bid = if e.token == market.yes_token.as_str() { yes_bid }
                          else if e.token == market.no_token.as_str() { no_bid }
                          else { continue };
                if bid <= 0.0 { continue; }
                if bid > e.peak { e.peak = bid; e.peak_at = now; }
                if bid < e.trough { e.trough = bid; e.trough_at = now; }
            }
        }
    }

    if market.window_secs != Some(3600) { return; }
    let (Some(strike), Some(close)) = (market.strike_price, market.market_close_time) else { return };
    if strike <= Decimal::ZERO { return; }
    let secs_left = (close - now).num_seconds();
    let close_s = close.timestamp();
    let secs_since_start = (now - ctx.market_started_at).num_seconds();
    if !in_window(now, secs_left, secs_since_start) { return; }
    let Some(pool) = db::pool_for(&asset) else { return };

    // Load what this asset already recorded, once, off the loop.
    {
        let mut st = lock(&g.loaded);
        match *st {
            LoadState::Done => {}
            LoadState::Loading => return,
            LoadState::No => {
                if lock(&g.load_retry_at).is_some_and(|t| tick < t) { return; }
                *st = LoadState::Loading;
                let (asset_c, pool_c) = (asset.clone(), pool.clone());
                tokio::spawn(async move {
                    let g = globals(&asset_c);
                    let since = Utc::now().timestamp() - 2 * 86_400;
                    let recorded = db::convergence_shadow_recorded(&pool_c, &asset_c, since).await;
                    let live = db::convergence_shadow_live(&pool_c, &asset_c, Utc::now().timestamp()).await;
                    match (recorded, live) {
                        (Some(r), Some(l)) => {
                            lock(&g.recorded).extend(r);
                            let t = Utc::now();
                            let mut ex = lock(&g.extremes);
                            for row in l {
                                // No bid seen yet for a row recorded before the restart.
                                ex.entry((row.lane, row.close_s)).or_insert(Extremes { token: row.token_id, peak: f64::MIN, peak_at: t, trough: f64::MAX, trough_at: t });
                            }
                            *lock(&g.loaded) = LoadState::Done;
                        }
                        _ => {
                            warn!("⚠️ Convergence shadow could not read its ledger; retrying in {RETRY_SECS}s");
                            *lock(&g.load_retry_at) = Some(Instant::now() + std::time::Duration::from_secs(RETRY_SECS));
                            *lock(&g.loaded) = LoadState::No;
                        }
                    }
                });
                return;
            }
        }
    }

    let deadband = config::oracle_threshold(GIVEBACK_DEADBAND_PCT, snap.oracle_price);
    let exhaustion = config::oracle_threshold(config::CONVERGENCE_EXHAUSTION_DRIFT_60M_PCT, snap.oracle_price);
    let d10_side = *lock(&g.d10_side);

    for lane in LANES {
        let key = (lane.to_string(), close_s);
        if lock(&g.recorded).contains(&key) || lock(&g.inflight).contains(&key) { continue; }
        if lock(&g.failed).get(&key).is_some_and(|t| t.elapsed().as_secs() < RETRY_SECS) { continue; }
        let buy_yes = match lane {
            LANE_GATES | LANE_NO_PULSE => {
                let dir = if lane == LANE_GATES { Direction::Pulse } else { Direction::Cvd };
                let Ok(want_bull) = signal_gates(ctx, dir) else { continue };
                let held = {
                    let mut streaks = lock(&g.streaks);
                    if streaks.len() > 64 {
                        streaks.retain(|_, s| s.as_ref().is_some_and(|(_, _, _, last)| tick.saturating_duration_since(*last).as_secs() < 3600));
                    }
                    streak_holds(streaks.entry((lane, market.condition_id.clone())).or_default(), &market.condition_id, want_bull, tick)
                };
                if !held { continue; }
                let (ask, bid) = if want_bull { (snap.yes_ask, snap.yes_bid) } else { (snap.no_ask, snap.no_bid) };
                if price_gates(dc, ask, bid).is_err() { continue; }
                want_bull
            }
            LANE_GIVEBACK => match giveback_side(snap.oracle_drift_10m, snap.oracle_drift_60m, deadband, exhaustion, d10_side, tick) {
                Some(b) => b,
                None => continue,
            },
            _ => control_buys_yes(close_s),
        };
        let (token, comp_token, ask, bid, comp_ask) = if buy_yes {
            (&market.yes_token, &market.no_token, snap.yes_ask, snap.yes_bid, snap.no_ask)
        } else {
            (&market.no_token, &market.yes_token, snap.no_ask, snap.no_bid, snap.yes_ask)
        };
        if ask <= Decimal::ZERO || ask >= Decimal::ONE || comp_ask <= Decimal::ZERO || comp_ask >= Decimal::ONE { continue; }
        if matches!(lane, LANE_GIVEBACK | LANE_CONTROL) && (ask < WIDE_BAND.0 || ask > WIDE_BAND.1) { continue; }

        let contracts = contracts_for(dc.convergence_position_size_usdc, ask);
        let signals = serde_json::json!({
            "pulse": snap.institutional_pulse.to_string(),
            "coherence": snap.tide_coherence.to_string(),
            "cvd": snap.cvd_ratio.to_string(),
            "oi_delta_pct": snap.oi_delta_pct.to_string(),
            "drift_10m": snap.oracle_drift_10m.to_string(),
            "drift_60m": snap.oracle_drift_60m.to_string(),
            "velocity": snap.velocity.to_string(),
            "obi_yes": obi_yes(ctx).to_string(),
            "oracle": snap.oracle_price.to_string(),
            "yes_bid": snap.yes_bid.to_string(), "yes_ask": snap.yes_ask.to_string(),
            "no_bid": snap.no_bid.to_string(), "no_ask": snap.no_ask.to_string(),
            "secs_since_start": secs_since_start,
            "live_stack": match signal_gates(ctx, Direction::Pulse) { Ok(b) => if b { "bull" } else { "bear" }, Err(r) => r },
            "cvd_stack": match signal_gates(ctx, Direction::Cvd) { Ok(b) => if b { "bull" } else { "bear" }, Err(r) => r },
        }).to_string();
        let row = db::ConvergenceShadowRow {
            asset: asset.clone(), lane: lane.to_string(), squadron_id: ctx.squadron_id.clone(),
            condition_id: market.condition_id.clone(), token_id: token.as_str().to_string(),
            comp_token_id: comp_token.as_str().to_string(), market: market.market_name.clone(),
            side: if buy_yes { "YES" } else { "NO" }.to_string(), close_s, secs_left,
            entry_ask: ask.to_f64().unwrap_or(0.0), comp_ask: comp_ask.to_f64().unwrap_or(0.0),
            entry_bid: bid.to_f64().unwrap_or(0.0), contracts: contracts.to_f64().unwrap_or(1.0),
            entry_fee: order_fee(ask, contracts), comp_fee: order_fee(comp_ask, contracts),
            spot: snap.oracle_price.to_f64().unwrap_or(0.0), strike: strike.to_f64().unwrap_or(0.0),
            signals,
        };
        lock(&g.inflight).insert(key.clone());
        let (asset_c, pool_c) = (asset.clone(), pool.clone());
        tokio::spawn(async move {
            let g = globals(&asset_c);
            match db::convergence_shadow_open(&pool_c, &row).await {
                Ok(written) => {
                    if written {
                        info!(
                            "🔭 Convergence shadow [{}] {} {} at ${:.2} (opposite ${:.2}), {} contracts, {}s left",
                            row.lane, row.market, row.side, row.entry_ask, row.comp_ask, row.contracts, row.secs_left,
                        );
                        let t = Utc::now();
                        lock(&g.extremes).insert(key.clone(), Extremes { token: row.token_id.clone(), peak: row.entry_bid, peak_at: t, trough: row.entry_bid, trough_at: t });
                    }
                    lock(&g.recorded).insert(key.clone());
                    lock(&g.failed).remove(&key);
                }
                Err(e) => {
                    warn!("⚠️ Convergence shadow write failed for {} {} ({e}); retrying in {RETRY_SECS}s", row.lane, row.market);
                    lock(&g.failed).insert(key.clone(), Instant::now());
                }
            }
            lock(&g.inflight).remove(&key);
        });
    }
}

/// Called every exit tick from Convergence, before anything else. Throttled;
/// the work is spawned.
pub fn sweep(ctx: &StrategyContext) {
    if !ConvergenceStrategyImpl::is_btc(ctx) { return; }
    let asset = ctx.crypto_filter.to_lowercase();
    let g = globals(&asset);
    {
        let mut last = lock(&g.last_sweep);
        if last.is_some_and(|t| t.elapsed().as_secs() < SWEEP_SECS) { return; }
        *last = Some(Instant::now());
    }
    {
        let mut busy = lock(&g.sweeping);
        if *busy { return; }
        *busy = true;
    }
    let Some(pool) = db::pool_for(&asset) else { *lock(&g.sweeping) = false; return };
    tokio::spawn(async move {
        let g = globals(&asset);
        let now_s = Utc::now().timestamp();
        if let Some(rows) = db::convergence_shadow_due(&pool, &asset, now_s).await {
            // One resolver call per token per sweep, and per token at most every
            // PROBE_SECS: several lanes often hold the same token.
            let mut answers: HashMap<String, Option<TokenResolution>> = HashMap::new();
            for row in rows {
                let resolved = match answers.get(&row.token_id) {
                    Some(a) => a.clone(),
                    None => {
                        let due = {
                            let mut probed = lock(&g.probed);
                            probed.retain(|_, at| at.elapsed().as_secs() < 2 * GIVE_UP_SECS as u64);
                            let due = probed.get(&row.token_id).is_none_or(|at| at.elapsed().as_secs() >= PROBE_SECS);
                            if due { probed.insert(row.token_id.clone(), Instant::now()); }
                            due
                        };
                        let a = if due { crate::venues::core::resolve_leg(&row.condition_id, &MarketId::new(&row.token_id)).await } else { None };
                        answers.insert(row.token_id.clone(), a.clone());
                        a
                    }
                };
                let key = (row.lane.clone(), row.close_s);
                match resolved {
                    Some(TokenResolution::Resolved(px)) => {
                        let px = px.to_f64().unwrap_or(0.0);
                        let pnl = hold_pnl(row.contracts, row.entry_ask, row.entry_fee, px);
                        let comp = hold_pnl(row.contracts, row.comp_ask, row.comp_fee, 1.0 - px);
                        let ext = lock(&g.extremes).get(&key).cloned();
                        let (peak, trough) = match ext {
                            Some(e) if e.peak > f64::MIN => (Some((e.peak, e.peak_at.to_rfc3339())), Some((e.trough, e.trough_at.to_rfc3339()))),
                            _ => (None, None),
                        };
                        if db::convergence_shadow_settle(&pool, row.id, px, pnl, comp, peak, trough).await {
                            lock(&g.extremes).remove(&key);
                            info!(
                                "🔭 Convergence shadow settled [{}] {} {} at ${:.2} -> {:.2}: {:+.2} USD net ({} contracts)",
                                row.lane, row.market, row.side, row.entry_ask, px, pnl, row.contracts,
                            );
                        }
                    }
                    _ if now_s >= row.close_s + GIVE_UP_SECS
                        && db::convergence_shadow_abandon(&pool, row.id, "unresolved").await =>
                    {
                        lock(&g.extremes).remove(&key);
                        warn!("🔭 Convergence shadow row written off unscored [{}] {}: never resolved", row.lane, row.market);
                    }
                    _ => {}
                }
            }
        }
        *lock(&g.sweeping) = false;
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn the_window_is_weekday_us_hours_after_the_pin_and_before_the_cutoff() {
        // Mon 2026-12-21 11:20 ET = 16:20 UTC.
        let t = Utc.with_ymd_and_hms(2026, 12, 21, 16, 20, 0).unwrap();
        assert!(in_window(t, 2400, 1200));
        assert!(!in_window(t, 899, 1200), "under 900 s to close");
        assert!(!in_window(t, 3600 - 300, 1200), "before the strike pin");
        assert!(!in_window(t, 2400, 30), "first minute after the squadron took the market");
        // 09:59 ET and 15:31 ET.
        assert!(!in_window(Utc.with_ymd_and_hms(2026, 12, 21, 14, 59, 0).unwrap(), 2400, 1200));
        assert!(!in_window(Utc.with_ymd_and_hms(2026, 12, 21, 20, 31, 0).unwrap(), 2400, 1200));
        // Saturday.
        assert!(!in_window(Utc.with_ymd_and_hms(2026, 12, 19, 16, 20, 0).unwrap(), 2400, 1200));
    }

    #[test]
    fn the_fee_is_on_whole_contracts_rounded_up_to_the_cent() {
        if crate::venues::taker_fee_rate() != dec!(0.07) { return; }
        // 7 × 0.07 × 0.68 × 0.32 = 0.10662 -> $0.11.
        assert_eq!(order_fee(dec!(0.68), dec!(7)), 0.11);
        // One contract at 0.78: 0.012012 -> $0.02.
        assert_eq!(order_fee(dec!(0.78), dec!(1)), 0.02);
        assert_eq!(contracts_for(dec!(5), dec!(0.68)), dec!(7));
        assert_eq!(contracts_for(dec!(0.5), dec!(0.68)), dec!(1));
    }

    #[test]
    fn hold_pnl_is_net_of_the_entry_fee() {
        assert!((hold_pnl(7.0, 0.68, 0.11, 1.0) - (7.0 * 0.32 - 0.11)).abs() < 1e-12);
        assert!((hold_pnl(7.0, 0.68, 0.11, 0.0) - (-7.0 * 0.68 - 0.11)).abs() < 1e-12);
    }

    #[test]
    fn giveback_fades_a_held_aligned_unexhausted_drift() {
        let now = Instant::now();
        let long_ago = now - std::time::Duration::from_secs(GIVEBACK_HOLD_SECS + 1);
        let (db_, ex) = (dec!(40), dec!(120));
        // Up drift held 15 min: buy NO.
        assert_eq!(giveback_side(dec!(50), dec!(80), db_, ex, Some((true, long_ago)), now), Some(false));
        // Down drift: buy YES.
        assert_eq!(giveback_side(dec!(-50), dec!(-80), db_, ex, Some((false, long_ago)), now), Some(true));
        // Not held long enough.
        assert_eq!(giveback_side(dec!(50), dec!(80), db_, ex, Some((true, now)), now), None);
        // Exhausted, misaligned, inside the deadband.
        assert_eq!(giveback_side(dec!(50), dec!(130), db_, ex, Some((true, long_ago)), now), None);
        assert_eq!(giveback_side(dec!(50), dec!(-80), db_, ex, Some((true, long_ago)), now), None);
        assert_eq!(giveback_side(dec!(30), dec!(80), db_, ex, Some((true, long_ago)), now), None);
    }

    #[test]
    fn control_sides_are_balanced_and_not_tied_to_the_hour() {
        // Over 200 trading days, each ET hour gets both sides in roughly equal
        // numbers.
        let base = 1_798_000_000 / 86_400 * 86_400;
        for h in 15..21 {
            let yes = (0..200).filter(|d| control_buys_yes(base + d * 86_400 + h * 3600)).count();
            assert!((70..=130).contains(&yes), "hour {h}: {yes}/200 YES");
        }
    }

    fn row(lane: &str, side: &str, close_s: i64, ask: f64) -> db::ConvergenceShadowRow {
        db::ConvergenceShadowRow {
            asset: "btc".into(), lane: lane.into(), squadron_id: "btc-open".into(), condition_id: format!("cid-{close_s}"),
            token_id: format!("tok-{side}-{close_s}"), comp_token_id: format!("tok-comp-{close_s}"), market: "Bitcoin price at 3PM".into(),
            side: side.into(), close_s, secs_left: 1800, entry_ask: ask, comp_ask: 1.0 - ask + 0.02, entry_bid: ask - 0.01,
            contracts: 7.0, entry_fee: 0.11, comp_fee: 0.11, spot: 90_000.0, strike: 89_900.0, signals: "{}".into(),
        }
    }

    #[tokio::test]
    async fn the_ledger_records_once_per_lane_and_close_then_settles_and_summarizes() {
        use sqlx::sqlite::SqlitePoolOptions;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        let now = Utc::now().timestamp();
        let (c1, c2) = (now - 86_400 - 3600, now - 3600);
        assert!(db::convergence_shadow_open(&p, &row(LANE_NO_PULSE, "YES", c1, 0.68)).await.unwrap());
        assert!(!db::convergence_shadow_open(&p, &row(LANE_NO_PULSE, "NO", c1, 0.60)).await.unwrap(), "one row per lane per close");
        assert!(db::convergence_shadow_open(&p, &row(LANE_CONTROL, "NO", c1, 0.60)).await.unwrap(), "another lane is free");
        assert!(db::convergence_shadow_open(&p, &row(LANE_NO_PULSE, "NO", c2, 0.70)).await.unwrap());
        let rec = db::convergence_shadow_recorded(&p, "btc", 0).await.unwrap();
        assert_eq!(rec.len(), 3);
        assert!(db::convergence_shadow_live(&p, "btc", now).await.unwrap().is_empty(), "all three have closed");
        let due = db::convergence_shadow_due(&p, "btc", now).await.unwrap();
        assert_eq!(due.len(), 3);
        for r in &due {
            // The YES row wins, the two NO rows lose.
            let px = if r.side == "YES" { 1.0 } else { 0.0 };
            let pnl = hold_pnl(r.contracts, r.entry_ask, r.entry_fee, px);
            let comp = hold_pnl(r.contracts, r.comp_ask, r.comp_fee, 1.0 - px);
            assert!(db::convergence_shadow_settle(&p, r.id, px, pnl, comp, Some((0.9, "t".into())), None).await);
            assert!(!db::convergence_shadow_settle(&p, r.id, px, pnl, comp, None, None).await, "settles once");
        }
        assert!(db::convergence_shadow_due(&p, "btc", now).await.unwrap().is_empty());
        let cells = db::convergence_shadow_summary(&p, "btc", 0).await.unwrap();
        let all = cells.iter().find(|c| c.lane == LANE_NO_PULSE && c.side == "all").unwrap();
        assert_eq!((all.settled, all.wins, all.open), (2, 1, 0));
        let want = (7.0 * 0.32 - 0.11) + (-7.0 * 0.70 - 0.11);
        assert!((all.net_usd - want).abs() < 1e-9);
        assert!((all.net_per_contract - want / 14.0).abs() < 1e-9);
        assert!(all.se_per_contract > 0.0, "two days give a clustered SE");
        let ctl = cells.iter().find(|c| c.lane == LANE_CONTROL && c.side == "NO").unwrap();
        assert_eq!((ctl.settled, ctl.wins), (1, 0));
        assert_eq!(ctl.se_per_contract, 0.0, "one day: no SE");
    }
}
