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

// Strategy modules for DRADIS
//
// Architecture (orchestrator-based):
//   - momentum_impl, arbitrage_impl, time_decay_impl, maker_impl, basis_impl (implement Strategy trait)

pub mod momentum_impl;
pub mod arbitrage_impl;
pub mod time_decay_impl;
pub mod maker_impl;
pub mod basis_impl;
pub mod gboost_planb;
pub mod gboost_planb_train;
pub mod gboost_planb_record;
pub mod trendreversal_impl;
pub mod convergence_impl;
pub mod convergence_shadow;
pub mod fairvalue_impl;
pub mod anchor_impl;
pub mod sniper_impl;
/// Bookline: the maker-first sports viper (ghost-only, disabled by default).
pub mod bookline_impl;
pub mod bookline_board;
pub mod helm_impl;
pub mod scripted;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use crate::config;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::info;

static LAST_DRAWDOWN_REJECT_LOG: AtomicU64 = AtomicU64::new(0);

/// Registry behind [`gate_log_permitted`]: `strategy → asset → key → last logged at`.
///
/// Nested maps so every lookup borrows `&str`: this runs on every patrol tick
/// for every viper, and a tuple key would allocate three Strings per tick just
/// to ask whether to stay quiet. Process-global rather than a field on the
/// strategy because patrol rebuilds every strategy object on each market
/// rotation, which would reset per-instance state every hour.
type GateLogKeys = std::collections::HashMap<String, std::time::Instant>;
type GateLogAssets = std::collections::HashMap<String, GateLogKeys>;
fn gate_log_state() -> &'static std::sync::Mutex<std::collections::HashMap<String, GateLogAssets>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, GateLogAssets>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// True when a throttled gate line for `key` from `strategy` on `asset` may be
/// written now: none has been written for that key within `interval_secs`.
/// Records the emit when it returns true; allocates only then.
///
/// The "why no trades?" registry (`viper_status::report_reason`) is a live
/// snapshot with no history, so a viper that reports only there leaves nothing
/// on disk about what held it. Momentum and TimeDecay each grew their own copy
/// of this throttle; this is the shared one. Keyed per reason rather than on
/// "last reason" alone: Momentum's commonest transition is velocity crossing
/// its trigger and falling back, several times a second in a choppy tape, and
/// a last-reason throttle would log every one of those flips.
pub fn gate_log_permitted(strategy: &str, asset: &str, key: &str, interval_secs: u64) -> bool {
    let mut reg = match gate_log_state().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let quiet = reg.get(strategy)
        .and_then(|by_asset| by_asset.get(asset))
        .and_then(|by_key| by_key.get(key))
        .is_some_and(|at| at.elapsed().as_secs() < interval_secs);
    if quiet { return false; }
    reg.entry(strategy.to_string()).or_default()
        .entry(asset.to_string()).or_default()
        .insert(key.to_string(), std::time::Instant::now());
    true
}

/// The daily drawdown limit in dollars: the operator's Setup value when set,
/// otherwise the profile's compiled limit.
///
/// The compiled limit alone ($3 or 0.75% of collateral on the conservative
/// profile the AMI ships) could not be changed at all: on 2026-11-11 two Anchor
/// losses ($4.01) tripped it at 04:02 ET and held the closing sniper, whose
/// single loss is ~$10 by design, out of the market until midnight.
pub fn daily_drawdown_limit(starting_collateral: Decimal) -> Decimal {
    drawdown_limit_with(crate::helpers::dynamic_config::max_daily_drawdown_override(), starting_collateral)
}

fn drawdown_limit_with(operator: Option<Decimal>, starting_collateral: Decimal) -> Decimal {
    operator.filter(|v| *v > Decimal::ZERO)
        .unwrap_or_else(|| config::max_session_drawdown(starting_collateral))
}

/// Shared risk utility: is `pnl` a loss at or past the drawdown limit?
/// Strategies call `drawdown_limit_hit(ctx)`, which passes the day's P&L.
pub fn is_drawdown_limit_hit(pnl: Decimal, starting_collateral: Decimal) -> bool {
    let max_dd = daily_drawdown_limit(starting_collateral);
    if pnl <= -max_dd {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let last = LAST_DRAWDOWN_REJECT_LOG.load(Ordering::Relaxed);
        if now >= last + 60 { // Rate limit: 1 minute
            LAST_DRAWDOWN_REJECT_LOG.store(now, Ordering::Relaxed);
            info!("🛡️ Risk Reject: Daily Drawdown ${:.2} since 00:00 ET >= Max ${:.2} (clears at midnight ET)", pnl.abs(), max_dd);
        }
        return true;
    }
    false
}

/// [B90] The drawdown limit counts the ET calendar day, not the process.
///
/// Session P&L runs from process start (`venues::core::starting_collateral`),
/// and until 1.6.0 the guard compared that figure against the limit, so once
/// it tripped it held until someone restarted the engine. On 2026-11-04 a $3.64
/// loss at 20:02 ET paused every viper on production for 19 hours, until the
/// next deploy happened to clear it. The guard now measures the session P&L
/// gained or lost since the first tick after midnight ET: a bad evening costs
/// the rest of that day, and the next day starts with the full allowance.
/// Session P&L as reported (dashboard, snapshots, advisor) is unchanged.
///
/// Keyed by the squadron's asset because on Polymarket International each
/// asset runs its own `SessionState` with its own P&L; on Kalshi and US the
/// figure is account-wide and every key sees the same numbers. A key first seen
/// on the day the process started anchors at zero (the whole session is that
/// day); a key first seen on a later day anchors at its first reading.
struct DayAnchor { day: chrono::NaiveDate, anchor: Decimal }

static DAY_ANCHORS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, DayAnchor>>> =
    std::sync::LazyLock::new(Default::default);
static FIRST_DAY: std::sync::OnceLock<chrono::NaiveDate> = std::sync::OnceLock::new();

fn day_pnl_in(
    anchors: &mut std::collections::HashMap<String, DayAnchor>,
    first_day: chrono::NaiveDate,
    scope: &str,
    session_pnl: Decimal,
    today: chrono::NaiveDate,
) -> Decimal {
    let a = anchors.entry(scope.to_string()).or_insert_with(|| DayAnchor {
        day: today,
        anchor: if today == first_day { Decimal::ZERO } else { session_pnl },
    });
    if a.day != today {
        a.day = today;
        a.anchor = session_pnl;
    }
    session_pnl - a.anchor
}

/// Session P&L since midnight ET for this squadron's scope [B90], plus, on the
/// day the process started, what that scope realized earlier the same day
/// before the start [B105].
pub fn day_pnl(ctx: &crate::orchestrator::strategy::StrategyContext) -> Decimal {
    let today = chrono::Utc::now().with_timezone(&chrono_tz::US::Eastern).date_naive();
    // The day the process started, not the day of the first tick: a start at
    // 23:59 ET whose first tick lands after midnight must not carry the whole
    // previous day into the new one [B105].
    let first_day = *FIRST_DAY.get_or_init(|| PROCESS_START.get()
        .map(|t| t.with_timezone(&chrono_tz::US::Eastern).date_naive())
        .unwrap_or(today));
    let scope = ctx.crypto_filter.to_lowercase();
    let since_start = {
        let mut anchors = DAY_ANCHORS.lock().unwrap_or_else(|e| e.into_inner());
        day_pnl_in(&mut anchors, first_day, &scope, ctx.session_pnl, today)
    };
    let vipers = if today == first_day { since_start + day_carry(&scope) } else { since_start };
    // [E148] What the operator's own software lost today counts too.
    vipers + crate::external::day::loss_today(crate::helpers::dynamic_config::ghosting_now())
}

/// [B105] The day's loss survives a restart.
///
/// Session P&L starts at zero with the process, so until 1.8.2 a restart
/// forgot the day: on 2026-11-11 a deploy at 07:55 ET cleared a guard tripped
/// at 04:02 ET by $3.54 of losses. The first time a scope is evaluated, this
/// reads what was realized between midnight ET and the process start and
/// counts it toward the day, matching the guard's scope: the coin's own trade
/// database on Polymarket International, where each coin has its own session,
/// and every trade database on Kalshi and Polymarket US (one per wing on US),
/// where session P&L is the account's (`venues::SESSION_PNL_ACCOUNT_WIDE`).
///
/// Live instances only, real-money rows only. A simulating instance's session
/// P&L counts only some of its simulated rows (shadow lanes and several ghost
/// settlements are booked without reaching it), so carrying every ghost row
/// would make a restarted simulation stricter than one left running.
///
/// Not covered: a settlement the venue paid while the engine was down is
/// booked after the start, so it is in neither the carry nor (already in the
/// starting value) the session P&L.
///
/// Loaded in the background: until the read lands (milliseconds after the
/// first tick) the carry is 0, the pre-1.8.2 behavior. A failed read keeps 0
/// and says so.
static DAY_CARRY: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Option<Decimal>>>> =
    std::sync::LazyLock::new(Default::default);

/// When this process started, for the end of the carry window. Pinned early in
/// `main` by `mark_process_start`; first use otherwise (tests).
static PROCESS_START: std::sync::OnceLock<chrono::DateTime<chrono::Utc>> = std::sync::OnceLock::new();

/// Record the process start time. Call once, before any squadron ticks.
pub fn mark_process_start() {
    let _ = PROCESS_START.get_or_init(chrono::Utc::now);
}

fn day_carry(scope: &str) -> Decimal {
    let mut carry = DAY_CARRY.lock().unwrap_or_else(|e| e.into_inner());
    match carry.get(scope) {
        Some(v) => v.unwrap_or(Decimal::ZERO),
        None => {
            // Only from inside the runtime; a test context has none and keeps 0.
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                carry.insert(scope.to_string(), None);
                rt.spawn(load_day_carry(scope.to_string()));
            }
            Decimal::ZERO
        }
    }
}

/// Midnight ET of the day `at` falls on, in UTC.
pub(crate) fn et_midnight_before(at: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    let day = at.with_timezone(&chrono_tz::US::Eastern).date_naive();
    chrono_tz::US::Eastern
        .from_local_datetime(&day.and_hms_opt(0, 0, 0).expect("midnight exists"))
        .earliest()
        .map(|t| t.with_timezone(&chrono::Utc))
        .unwrap_or(at)
}

async fn load_day_carry(scope: String) {
    let start = *PROCESS_START.get_or_init(chrono::Utc::now);
    let midnight = et_midnight_before(start);
    if crate::helpers::dynamic_config::ghosting_now() {
        DAY_CARRY.lock().unwrap_or_else(|e| e.into_inner()).insert(scope, Some(Decimal::ZERO));
        return;
    }
    // Pools for a venue can come up after its first tick (the US pool inits
    // after venue connect): wait briefly rather than read nothing.
    let mut pool = None;
    for _ in 0..40 {
        pool = crate::helpers::db::pool_for(&scope);
        if pool.is_some() { break; }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let pools = match pool {
        Some(_) if crate::venues::SESSION_PNL_ACCOUNT_WIDE => crate::helpers::db::all_pools(),
        Some(p) => vec![p],
        None => Vec::new(),
    };
    let mut read = if pools.is_empty() { None } else { Some(Decimal::ZERO) };
    for p in &pools {
        read = match (read, crate::helpers::db::realized_pnl_between(p, midnight, start, false).await) {
            (Some(acc), Some(v)) => Some(acc + v),
            _ => None,
        };
    }
    let value = match read {
        Some(v) => {
            if !v.is_zero() {
                info!("🛡️ Daily drawdown [{}]: counting ${:.2} realized since 00:00 ET before this start toward today's limit",
                      scope, v);
            }
            v
        }
        None => {
            tracing::warn!("⚠️ Daily drawdown [{}]: could not read today's earlier trades; the day counts from this start", scope);
            Decimal::ZERO
        }
    };
    DAY_CARRY.lock().unwrap_or_else(|e| e.into_inner()).insert(scope, Some(value));
}

/// The day's loss has reached the limit, without the reject log line.
pub fn drawdown_breached(ctx: &crate::orchestrator::strategy::StrategyContext) -> bool {
    day_pnl(ctx) <= -daily_drawdown_limit(ctx.starting_collateral)
}

/// [B96] The idle reason for an entry refused because the price is unknown.
pub const ORACLE_UNKNOWN_REASON: &str = "no oracle price (price feed not connected)";

/// [B96] The squadron has a price feed but no price: the raptor publishes a
/// level of 0, with every rate 0, while it has none to give (disconnected,
/// a silent feed, or a dollar venue's conversion factor gone stale). Every
/// oracle-relative threshold is then 0, and a comparison like
/// `drift_10m <= -thr` passes on a flat zero, so a viper that reads the
/// oracle refuses entries while this holds. Exits keep running on the mark.
/// A squadron with no price feed at all (sports, politics) always reads 0
/// and is not affected.
pub fn oracle_unknown(ctx: &crate::orchestrator::strategy::StrategyContext) -> bool {
    ctx.has_price_feed && ctx.snapshot.oracle_price <= Decimal::ZERO
}

/// The entry guard every viper checks: the day's loss has reached the limit.
pub fn drawdown_limit_hit(ctx: &crate::orchestrator::strategy::StrategyContext) -> bool {
    is_drawdown_limit_hit(day_pnl(ctx), ctx.starting_collateral)
}

/// [E136] The daily drawdown halt as the operator sees it (`/api/status`
/// `trading_halts`).
///
/// Until now a tripped guard showed only as a log line once a minute: on
/// 2026-12-19 production lost $22.02 against a $20 limit at 18:30 ET and every
/// viper held its entries until midnight, while the Control Tower looked like
/// a quiet evening. The executor reads the guard once per squadron tick
/// ([`note_drawdown_tick`]), before any viper runs, so the reading does not
/// depend on which vipers are on or how far their own gates get. A tripped
/// reading stands for its ET day until a later reading says otherwise (a
/// raised limit, open positions recovering the loss); midnight ends it.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct DrawdownHalt {
    /// The guard's scope: the coin on Polymarket International, where each
    /// coin keeps its own session; on Kalshi and Polymarket US the session is
    /// the account's, so scopes normally carry the same figures and the
    /// Control Tower folds identical readings into one.
    pub scope: String,
    /// Whether the scope's P&L is the account's (Kalshi, Polymarket US) or
    /// one coin's (Polymarket International): on a per-coin venue the banner
    /// names the coin, since the others may still be trading.
    pub account_wide: bool,
    /// The day's loss so far, as a positive figure. Decimals travel as the
    /// API's other Decimals do (strings); the Control Tower reads them with
    /// Number().
    pub day_loss_usdc: Decimal,
    pub limit_usdc: Decimal,
    /// Next midnight US/Eastern, when the day and the guard reset.
    pub clears_at: chrono::DateTime<chrono::Utc>,
    pub clears_in_secs: u64,
    /// Seconds since a tick last read this scope's guard.
    pub checked_secs_ago: u64,
}

#[derive(Debug, Clone)]
struct GuardReading { hit: bool, day_pnl: Decimal, limit: Decimal, at: chrono::DateTime<chrono::Utc> }

static GUARD_READINGS: std::sync::LazyLock<std::sync::Mutex<std::collections::BTreeMap<String, GuardReading>>> =
    std::sync::LazyLock::new(Default::default);

/// [E136] Read the drawdown guard for this squadron's scope, without the
/// reject log line, and keep the reading for the status endpoint. Called by
/// the executor once per tick, before the vipers evaluate.
pub fn note_drawdown_tick(ctx: &crate::orchestrator::strategy::StrategyContext) {
    let pnl = day_pnl(ctx);
    let limit = daily_drawdown_limit(ctx.starting_collateral);
    let reading = GuardReading { hit: pnl <= -limit, day_pnl: pnl, limit, at: chrono::Utc::now() };
    GUARD_READINGS.lock().unwrap_or_else(|e| e.into_inner())
        .insert(ctx.crypto_filter.to_lowercase(), reading);
}

/// The next midnight US/Eastern after `now`.
fn next_et_midnight(now: chrono::DateTime<chrono::Utc>) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    let tomorrow = now.with_timezone(&chrono_tz::US::Eastern).date_naive() + chrono::Duration::days(1);
    chrono_tz::US::Eastern
        .from_local_datetime(&tomorrow.and_hms_opt(0, 0, 0).expect("midnight exists"))
        .earliest()
        .map(|t| t.with_timezone(&chrono::Utc))
        .unwrap_or(now + chrono::Duration::days(1))
}

fn halts_in(
    readings: &std::collections::BTreeMap<String, GuardReading>,
    now: chrono::DateTime<chrono::Utc>,
    account_wide: bool,
) -> Vec<DrawdownHalt> {
    let today = now.with_timezone(&chrono_tz::US::Eastern).date_naive();
    let clears_at = next_et_midnight(now);
    readings.iter()
        .filter(|(_, r)| r.hit && r.at.with_timezone(&chrono_tz::US::Eastern).date_naive() == today)
        .map(|(scope, r)| DrawdownHalt {
            scope: scope.clone(),
            account_wide,
            day_loss_usdc: (-r.day_pnl).max(Decimal::ZERO),
            limit_usdc: r.limit,
            clears_at,
            clears_in_secs: (clears_at - now).num_seconds().max(0) as u64,
            checked_secs_ago: (now - r.at).num_seconds().max(0) as u64,
        })
        .collect()
}

/// [E136] Scopes whose entries the daily drawdown guard is holding now.
pub fn drawdown_halts() -> Vec<DrawdownHalt> {
    let readings = GUARD_READINGS.lock().unwrap_or_else(|e| e.into_inner()).clone();
    halts_in(&readings, chrono::Utc::now(), crate::venues::SESSION_PNL_ACCOUNT_WIDE)
}

#[cfg(test)]
mod day_drawdown_tests {
    use super::*;
    use chrono::NaiveDate;

    fn d(n: u32) -> NaiveDate { NaiveDate::from_ymd_opt(2026, 11, n).unwrap() }

    #[test]
    fn the_carry_window_starts_at_midnight_eastern() {
        use chrono::TimeZone;
        // 07:55 EST = 12:55 UTC on 2026-11-11; midnight EST = 05:00 UTC.
        let at = chrono::Utc.with_ymd_and_hms(2026, 11, 11, 12, 55, 0).unwrap();
        assert_eq!(et_midnight_before(at), chrono::Utc.with_ymd_and_hms(2026, 11, 11, 5, 0, 0).unwrap());
        // 23:30 EDT on 2026-07-01 = 03:30 UTC on the 2nd; midnight EDT = 04:00 UTC on the 1st.
        let summer = chrono::Utc.with_ymd_and_hms(2026, 7, 2, 3, 30, 0).unwrap();
        assert_eq!(et_midnight_before(summer), chrono::Utc.with_ymd_and_hms(2026, 7, 1, 4, 0, 0).unwrap());
    }

    #[test]
    fn the_operator_limit_replaces_the_profile_limit_and_zero_keeps_it() {
        let profile = config::max_session_drawdown(dec!(300));
        assert_eq!(drawdown_limit_with(None, dec!(300)), profile);
        assert_eq!(drawdown_limit_with(Some(Decimal::ZERO), dec!(300)), profile);
        assert_eq!(drawdown_limit_with(Some(dec!(25)), dec!(300)), dec!(25));
        // Lower than the profile is honored too: it is the operator's tolerance.
        assert_eq!(drawdown_limit_with(Some(dec!(1)), dec!(300)), dec!(1));
    }

    #[test]
    fn a_loss_trips_the_day_and_clears_at_midnight_et() {
        let mut m = Default::default();
        let loss = -config::max_session_drawdown(dec!(100)) - dec!(0.64);
        // Process starts on the 4th; the whole session is that day.
        assert_eq!(day_pnl_in(&mut m, d(4), "btc", loss, d(4)), loss);
        assert!(is_drawdown_limit_hit(day_pnl_in(&mut m, d(4), "btc", loss, d(4)), dec!(100)));
        // Midnight: the day restarts from the loss carried over.
        assert_eq!(day_pnl_in(&mut m, d(4), "btc", loss, d(5)), Decimal::ZERO);
        assert!(!is_drawdown_limit_hit(day_pnl_in(&mut m, d(4), "btc", loss, d(5)), dec!(100)));
        // A further loss on the 5th counts from there.
        assert_eq!(day_pnl_in(&mut m, d(4), "btc", loss - dec!(1.36), d(5)), dec!(-1.36));
    }

    fn reading(hit: bool, pnl: Decimal, at: chrono::DateTime<chrono::Utc>) -> GuardReading {
        GuardReading { hit, day_pnl: pnl, limit: dec!(20), at }
    }

    #[test]
    fn a_fresh_tripped_reading_is_a_halt_until_et_midnight() {
        use chrono::TimeZone;
        // 2026-12-19 20:10 EST = 2026-12-20 01:10 UTC; midnight EST = 05:00 UTC.
        let now = chrono::Utc.with_ymd_and_hms(2026, 12, 20, 1, 10, 0).unwrap();
        let mut m = std::collections::BTreeMap::new();
        m.insert("btc".to_string(), reading(true, dec!(-22.02), now - chrono::Duration::seconds(30)));
        m.insert("eth".to_string(), reading(false, dec!(-3), now));
        let h = halts_in(&m, now, true);
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].scope, "btc");
        assert_eq!(h[0].day_loss_usdc, dec!(22.02));
        assert_eq!(h[0].limit_usdc, dec!(20));
        assert_eq!(h[0].clears_at, chrono::Utc.with_ymd_and_hms(2026, 12, 20, 5, 0, 0).unwrap());
        assert_eq!(h[0].clears_in_secs, 3 * 3600 + 50 * 60);
        assert_eq!(h[0].checked_secs_ago, 30);
        assert!(h[0].account_wide);
    }

    #[test]
    fn a_halt_stands_for_its_day_until_a_later_reading_clears_it() {
        use chrono::TimeZone;
        let now = chrono::Utc.with_ymd_and_hms(2026, 12, 20, 1, 10, 0).unwrap();
        let mut m = std::collections::BTreeMap::new();
        // A gap in ticks (a rotation, a waiting squadron) does not end it.
        m.insert("btc".to_string(), reading(true, dec!(-22), now - chrono::Duration::minutes(20)));
        assert_eq!(halts_in(&m, now, true).len(), 1);
        // A later reading under the limit (raised limit, recovered loss) does.
        m.insert("btc".to_string(), reading(false, dec!(-19), now));
        assert!(halts_in(&m, now, true).is_empty());
        // Read at 23:59 ET, asked again just after midnight: yesterday's word.
        let after_midnight = chrono::Utc.with_ymd_and_hms(2026, 12, 20, 5, 0, 30).unwrap();
        m.insert("btc".to_string(), reading(true, dec!(-22), after_midnight - chrono::Duration::seconds(60)));
        assert!(halts_in(&m, after_midnight, true).is_empty());
    }

    #[test]
    fn a_halt_serializes_the_fields_the_control_tower_reads() {
        use chrono::TimeZone;
        let now = chrono::Utc.with_ymd_and_hms(2026, 12, 20, 1, 10, 0).unwrap();
        let mut m = std::collections::BTreeMap::new();
        m.insert("btc".to_string(), reading(true, dec!(-22.02), now));
        let v = serde_json::to_value(&halts_in(&m, now, false)[0]).unwrap();
        for k in ["scope", "account_wide", "day_loss_usdc", "limit_usdc", "clears_at", "clears_in_secs", "checked_secs_ago"] {
            assert!(v.get(k).is_some(), "missing {k}: {v}");
        }
        assert_eq!(v["day_loss_usdc"].to_string().trim_matches('"'), "22.02");
    }

    #[test]
    fn the_reset_follows_daylight_saving() {
        use chrono::TimeZone;
        // 2026-07-01 22:00 EDT = 07-02 02:00 UTC; next midnight EDT = 07-02 04:00 UTC.
        let summer = chrono::Utc.with_ymd_and_hms(2026, 7, 2, 2, 0, 0).unwrap();
        assert_eq!(next_et_midnight(summer), chrono::Utc.with_ymd_and_hms(2026, 7, 2, 4, 0, 0).unwrap());
    }

    #[test]
    fn scopes_keep_their_own_day() {
        let mut m = Default::default();
        assert_eq!(day_pnl_in(&mut m, d(4), "btc", dec!(-2), d(4)), dec!(-2));
        assert_eq!(day_pnl_in(&mut m, d(4), "eth", dec!(1), d(4)), dec!(1));
        // A scope first seen on a later day anchors at its first reading.
        assert_eq!(day_pnl_in(&mut m, d(4), "sol", dec!(-7), d(6)), Decimal::ZERO);
        assert_eq!(day_pnl_in(&mut m, d(4), "sol", dec!(-8), d(6)), dec!(-1));
    }
}

/// Shared liquidity/timing entry gate for directional vipers (2026-06-29).
///
/// Returns `Some(reason)` when a new entry should be BLOCKED because the book is
/// likely to gap straight through the stop, or `None` when entry is allowed.
///
/// Two checks:
///   1. **Near-resolution**: block when fewer than `ENTRY_MIN_SECS_TO_RESOLUTION`
///      seconds remain before the market resolves (books gap violently into close).
///   2. **Exit-side depth**: block when the resting depth on the side we would sell
///      into to exit (`exit_bid_depth`, in shares) is less than our intended
///      position size × `ENTRY_MIN_EXIT_BID_DEPTH_RATIO`. If we are larger than the
///      resting bid, a stop walks an empty book and gaps through.
///
/// `secs_left` is `None` for open-ended (no close time) markets, which skip check 1.
pub fn entry_liquidity_gate(
    secs_left: Option<i64>,
    intended_shares: Decimal,
    exit_bid_depth: Decimal,
) -> Option<String> {
    if let Some(s) = secs_left {
        if s < config::ENTRY_MIN_SECS_TO_RESOLUTION {
            return Some(format!(
                "near-resolution ({}s < {}s) — gap-through risk",
                s, config::ENTRY_MIN_SECS_TO_RESOLUTION
            ));
        }
    }
    let required = intended_shares * config::ENTRY_MIN_EXIT_BID_DEPTH_RATIO;
    if exit_bid_depth < required {
        return Some(format!(
            "thin exit book (bid_depth={:.1}sh < required {:.1}sh for {:.1}sh position) — stop would gap through",
            exit_bid_depth, required, intended_shares
        ));
    }
    None
}

/// Refuse a taker entry whose round-trip fee would dominate its take-profit plan.
///
/// For a strategy with no fair-value model — Momentum, and in the same shape
/// Convergence and TrendReversal — the plan is the edge: a percentage target
/// against a percentage stop. The venue's taker fee is a fixed toll on that plan
/// and it scales with entry price, `2 × rate × (1 − p)` of notional (see
/// [`crate::venues::round_trip_fee_pct`]): 6.6% at $0.53, 11.9% at $0.15. A
/// take-profit floor (`*_tp_fee_margin_mult`) can lift the target so the trade
/// clears the fee, but it cannot make a trade whose fee is most of its target a
/// good bet — it just moves the finish line further out on a plan that was
/// already fee-dominated. This is the refusal for that case.
///
/// Returns the refusal reason when `fee / target` exceeds `max_ratio`, else
/// `None`. A zero target (nothing to clear) is refused outright when a fee is
/// charged. On a venue with no taker fee the fee is zero at every price and
/// the gate never binds, which is the correct answer there.
///
/// First live Momentum trade on the aggressive profile, 2026-09-09 11:00 ET:
/// YES at $0.53, 15% target, round trip 6.58% of notional — the fee was 44% of
/// the plan. The position was closed 62s later at −5.66% gross and the fee was
/// 116% of that loss.
pub fn fee_dominated_entry(ask: Decimal, target_pct: Decimal, max_ratio: Decimal) -> Option<String> {
    let fee = crate::venues::round_trip_fee_pct(ask);
    if fee <= Decimal::ZERO {
        return None;
    }
    if target_pct <= Decimal::ZERO {
        return Some(format!(
            "fee-dominated: round-trip fee {:.2}% of notional at ${:.2} against no take-profit target",
            fee * dec!(100), ask,
        ));
    }
    let share = fee / target_pct;
    if share > max_ratio {
        return Some(format!(
            "fee-dominated: round-trip fee {:.2}% is {:.0}% of the {:.1}% target at ${:.2} (max {:.0}%)",
            fee * dec!(100), share * dec!(100), target_pct * dec!(100), ask, max_ratio * dec!(100),
        ));
    }
    None
}

/// Price of a fixed resting post-only take-profit ask, or `None` when no ask
/// can rest. Shared by Momentum and Convergence.
///
/// The ask sits at `entry × (1 + target)` rounded UP to the tick — the price
/// the take-profit FAK would sell at — held fixed for the life of the position
/// so it never chases the book or gives up its queue position, and capped at
/// `ceiling` when one is given (Momentum's `momentum_take_profit_ceiling`, the
/// price at which its FAK take-profit sells regardless of target; zero for a
/// strategy with no ceiling). A lift at the ceiling is that same sale minus
/// the fee. `None` when the price is at or through the bid (a post-only sell
/// there crosses the book and is rejected; the FAK rules own that case), when
/// rounding carries it to $1.00, or when there is no target.
///
/// Deliberately not FairValue's `resting_tp_price`: FairValue raises its ask
/// to $0.99 inside a model-backed settlement hold and rests nothing when its
/// target is unreachable, because settlement is its upside. Neither strategy
/// here has a model to back a hold, so the ceiling is a cap and the target is
/// the whole plan.
pub fn resting_tp_price(avg_entry: Decimal, target_pct: Decimal, bid: Decimal, ceiling: Decimal) -> Option<Decimal> {
    if avg_entry <= Decimal::ZERO || target_pct <= Decimal::ZERO { return None; }
    let mut price = crate::helpers::price::ceil_to_tick_size(avg_entry * (Decimal::ONE + target_pct));
    if ceiling > Decimal::ZERO && price > ceiling { price = ceiling; }
    if price <= bid || price >= Decimal::ONE { return None; }
    Some(price)
}

// ── Venue resolution for an open position ────────────────────────────────────

/// Which of this tick's two markets actually quotes `token_id`?
///
/// Returns `None` when the token belongs to NEITHER, which is the case for any
/// position that has outlived a market rotation. Callers must skip such a
/// position, not price it against a venue that does not quote it.
///
/// Every exit path used to assume the answer instead of checking it. The shape
/// was: test the token against the maker market, and if it does not match, fall
/// through to the hourly market without testing it there either. After an hourly
/// rotation a surviving token matches nothing, so it silently inherited an
/// unrelated market's prices, close time and token identity.
///
/// That ran in production on 2026-08-30. A winning YES position on the 11PM ET
/// market was carried past the rotation onto the 12AM ET market, and FairValue
/// priced it there: `token_is_yes` compared the old token against the NEW
/// market's yes_token, came back false, so the position was read as NO and
/// valued at the new market's NO bid of $0.31. The strategy concluded the
/// position had reversed 62.65% and exited a position that was actually worth
/// $1.00 and about to redeem. The sell landed on the correct token so the money
/// was not lost, but it paid $0.06 of avoidable exit fees, and the trade was
/// written to the ledger against the wrong market, on the wrong side, with a
/// reason describing a loss that never happened.
///
/// Skipping is the honest answer. A rotated-away market is closing, so the
/// position redeems on-chain and the settlement path books it correctly. The
/// alternative, acting on prices from an unrelated market, is how the above
/// happened.
pub fn venue_for_token<'a>(
    ctx: &'a crate::orchestrator::strategy::StrategyContext,
    token_id: &crate::venues::core::MarketId,
) -> Option<(&'a crate::state::MarketConfig, &'a crate::state::MarketSnapshot)> {
    if let (Some(mk), Some(ms)) = (&ctx.maker_market, &ctx.maker_snapshot) {
        if token_id == &mk.yes_token || token_id == &mk.no_token {
            return Some((mk, ms));
        }
    }
    // [E95] The ultra-short market, checked before the primary: when the
    // primary IS the 15-minute market both carry the same book, so either
    // answer is right.
    if let (Some(um), Some(us)) = (&ctx.ultra_market, &ctx.ultra_snapshot) {
        if token_id == &um.yes_token || token_id == &um.no_token {
            return Some((um, us));
        }
    }
    if token_id == &ctx.market.yes_token || token_id == &ctx.market.no_token {
        return Some((&ctx.market, &ctx.snapshot));
    }
    None
}

/// Report, at most once a minute per token, that a position has no live venue.
///
/// Skipping such a position is correct but silent, and silence is how the
/// original defect survived: the strategy appeared to be managing the position
/// while pricing it against an unrelated market. An operator watching a position
/// ride to settlement is entitled to know why nothing is acting on it.
pub fn note_position_without_venue(strategy: &str, token_id: &crate::venues::core::MarketId) {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;

    static LAST: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    let map = LAST.get_or_init(|| Mutex::new(HashMap::new()));
    let Ok(mut guard) = map.lock() else { return };

    let key = format!("{strategy}:{token_id}");
    let due = guard.get(&key).is_none_or(|t| t.elapsed().as_secs() >= 60);
    if !due {
        return;
    }
    guard.insert(key, Instant::now());
    // Prune so a long session cannot grow this without bound as markets rotate.
    guard.retain(|_, t| t.elapsed().as_secs() < 3600);

    info!(
        "⏸️  [{}] position on token {} has no live venue this tick — its market has rotated away. \
         Holding to settlement rather than pricing it against a different market.",
        strategy, token_id,
    );
}

/// Report, at most once a minute per token, that a position is below the
/// venue's minimum order and is being held to settlement.
///
/// A sell smaller than the minimum is refused, and the patrol re-emits a refused
/// exit every few seconds for the rest of the hour, so the strategy holds the
/// position instead. A short fill on a thin touch is how one arises: a 5-share
/// order into a touch holding four leaves four.
pub fn note_position_below_venue_minimum(
    strategy: &str,
    token_id: &crate::venues::core::MarketId,
    market_name: &str,
    shares: rust_decimal::Decimal,
    minimum: rust_decimal::Decimal,
) {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    use std::time::Instant;

    static LAST: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    let map = LAST.get_or_init(|| Mutex::new(HashMap::new()));
    let Ok(mut guard) = map.lock() else { return };

    let key = format!("{strategy}:{token_id}");
    if !guard.get(&key).is_none_or(|t| t.elapsed().as_secs() >= 60) {
        return;
    }
    guard.insert(key, Instant::now());
    guard.retain(|_, t| t.elapsed().as_secs() < 3600);

    info!(
        "⏸️  [{}] {} holds {:.2} shares, below the venue's {}-share minimum order: no exit can be placed, \
         holding to settlement.",
        strategy, market_name, shares, minimum,
    );
}

#[cfg(test)]
mod venue_resolution_tests {
    use super::*;
    use crate::orchestrator::strategy::StrategyContext;
    use crate::state::{MarketConfig, MarketSnapshot, PositionMap};
    use crate::venues::core::MarketId;
    use crate::helpers::dynamic_config::DynamicConfig;
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    fn market(yes: &str, no: &str, name: &str) -> MarketConfig {
        MarketConfig {
            yes_token: MarketId::new(yes), no_token: MarketId::new(no),
            market_name: name.to_string(),
            market_close_time: Some(Utc::now() + chrono::Duration::hours(1)),
            strike_price: None, window_secs: None, is_neg_risk: false,
            condition_id: "cid".to_string(), yes_fee_bps: 0, no_fee_bps: 0,
        }
    }

    fn snap(yes_bid: rust_decimal::Decimal) -> MarketSnapshot {
        MarketSnapshot {
            yes_bid, yes_bid_depth: dec!(200),
            yes_ask: dec!(0.52), yes_ask_depth: dec!(150),
            no_bid: dec!(0.48), no_bid_depth: dec!(180),
            no_ask: dec!(0.50), no_ask_depth: dec!(160),
            yes_bid_depth_total: dec!(1200), yes_ask_depth_total: dec!(900),
            no_bid_depth_total: dec!(1100), no_ask_depth_total: dec!(950),
            oracle_price: dec!(95000),
            velocity: dec!(0), velocity_1s: dec!(0), acceleration: dec!(0),
            funding_rate: dec!(0), oracle_drift_60m: dec!(0),
            oracle_drift_10m: dec!(0), hist_vol: dec!(0.003),
            institutional_pulse: dec!(0), tide_coherence: dec!(0),
            tradfi_velocity: dec!(0), macro_coherence: dec!(0),
            vix_proxy: dec!(0), vix_velocity: dec!(0),
            oi_delta_pct: dec!(0), cvd_ratio: dec!(1),
            secs_to_expiry: 3600, timestamp: Utc::now(),
        }
    }

    fn ctx(maker: Option<MarketConfig>) -> StrategyContext {
        StrategyContext {
            market_class: None,
            has_price_feed: true,
            squadron_id: "btc-open".to_string(),
            market: market("h-yes", "h-no", "Hourly"),
            snapshot: snap(dec!(0.40)),
            positions: Arc::new(Mutex::new(PositionMap::new())),
            session_pnl: dec!(0), starting_collateral: dec!(100),
            available_collateral: dec!(100),
            crypto_filter: "btc".to_string(),
            market_started_at: Utc::now(),
            maker_snapshot: maker.as_ref().map(|_| snap(dec!(0.70))),
            maker_market: maker,
            ultra_market: None, ultra_snapshot: None,
            dynamic_config: Arc::new(DynamicConfig::default()),
            arb_market_lockouts: None,
            sports: None,
        }
    }

    /// The production incident, reduced. A token from a rotated-away market
    /// matches neither venue and must resolve to nothing — NOT silently to the
    /// hourly market, whose prices describe a different event entirely.
    #[test]
    fn a_token_from_a_rotated_away_market_resolves_to_no_venue() {
        let c = ctx(Some(market("m-yes", "m-no", "Window/Daily")));
        assert!(venue_for_token(&c, &MarketId::new("stale-token")).is_none());
    }

    /// And with no maker venue at all, which is the state during the gap between
    /// window markets — still must not adopt the hourly market by default.
    #[test]
    fn a_stale_token_resolves_to_nothing_when_there_is_no_maker_venue() {
        let c = ctx(None);
        assert!(venue_for_token(&c, &MarketId::new("stale-token")).is_none());
    }

    #[test]
    fn a_maker_token_resolves_to_the_maker_venue() {
        let c = ctx(Some(market("m-yes", "m-no", "Window/Daily")));
        for t in ["m-yes", "m-no"] {
            let (m, s) = venue_for_token(&c, &MarketId::new(t)).expect("maker token resolves");
            assert_eq!(m.market_name, "Window/Daily");
            assert_eq!(s.yes_bid, dec!(0.70), "must carry the MAKER snapshot, not the hourly one");
        }
    }

    #[test]
    fn an_hourly_token_resolves_to_the_hourly_venue() {
        let c = ctx(Some(market("m-yes", "m-no", "Window/Daily")));
        for t in ["h-yes", "h-no"] {
            let (m, s) = venue_for_token(&c, &MarketId::new(t)).expect("hourly token resolves");
            assert_eq!(m.market_name, "Hourly");
            assert_eq!(s.yes_bid, dec!(0.40));
        }
    }

    /// The mislabel that made a YES position book as NO: whichever venue is
    /// resolved must be the one that actually contains the token, so a
    /// `token == market.yes_token` test downstream answers truthfully.
    #[test]
    fn the_resolved_venue_always_contains_the_token() {
        let c = ctx(Some(market("m-yes", "m-no", "Window/Daily")));
        for t in ["m-yes", "m-no", "h-yes", "h-no"] {
            let id = MarketId::new(t);
            let (m, _) = venue_for_token(&c, &id).expect("resolves");
            assert!(
                id == m.yes_token || id == m.no_token,
                "{t} resolved to a venue that does not quote it",
            );
        }
    }

    /// [B96] An oracle of 0 is "no price" only on a squadron with a feed.
    #[test]
    fn an_oracle_of_zero_is_unknown_only_with_a_price_feed() {
        let mut c = ctx(None);
        assert!(!oracle_unknown(&c));
        c.snapshot.oracle_price = dec!(0);
        assert!(oracle_unknown(&c));
        c.has_price_feed = false;
        assert!(!oracle_unknown(&c), "sports and politics squadrons always read 0");
    }

    /// [B96] With no price every oracle-relative threshold is 0. Each viper
    /// that scales its gates by the oracle refuses the entry and says why,
    /// rather than reading a flat zero drift as a signal.
    #[tokio::test]
    async fn the_oracle_relative_vipers_refuse_entries_with_no_price() {
        use crate::orchestrator::strategy::Strategy;
        use crate::state::StrategySignal;
        let mut dc = DynamicConfig::default();
        dc.enable_trendcapture = true;
        dc.enable_convergence = true;
        dc.enable_basis = true;
        dc.enable_momentum = true;
        let strategies: Vec<Box<dyn Strategy>> = vec![
            Box::new(crate::vipers::trendreversal_impl::TrendReversalStrategyImpl::new()),
            Box::new(crate::vipers::convergence_impl::ConvergenceStrategyImpl::new()),
            Box::new(crate::vipers::basis_impl::BasisStrategyImpl::new()),
            Box::new(crate::vipers::momentum_impl::MomentumStrategyImpl::new()),
        ];
        for s in strategies {
            let mut c = ctx(None);
            c.crypto_filter = "b96".to_string();
            c.snapshot.oracle_price = dec!(0);
            c.dynamic_config = Arc::new(dc.clone());
            let sig = s.evaluate_entry(&c).await.expect("evaluates");
            assert!(matches!(sig, StrategySignal::NoSignal), "{} entered with no price", s.name());
            let reason = crate::helpers::viper_status::snapshot(Some("b96")).into_iter()
                .find(|v| v.strategy == s.name())
                .and_then(|v| v.last_reason)
                .unwrap_or_default();
            assert!(reason.contains("no oracle price"), "{}: reason was {reason:?}", s.name());
        }
    }

    /// [E95] The ultra-short market's tokens resolve to its own book.
    #[test]
    fn an_ultra_short_token_resolves_to_the_ultra_book() {
        let mut c = ctx(Some(market("m-yes", "m-no", "Window/Daily")));
        c.ultra_market = Some(market("u-yes", "u-no", "Ultra-short"));
        c.ultra_snapshot = Some(snap(dec!(0.91)));
        let (m, s) = venue_for_token(&c, &MarketId::new("u-no")).expect("ultra token resolves");
        assert_eq!(m.market_name, "Ultra-short");
        assert_eq!(s.yes_bid, dec!(0.91));
        assert_eq!(venue_for_token(&c, &MarketId::new("h-yes")).unwrap().0.market_name, "Hourly");
    }
}

#[cfg(test)]
mod venue_agnostic_guard {
    /// Only `src/venues/mod.rs` may select on a venue feature. A viper that does
    /// is venue-specific by construction, which is how GBoost came to refuse
    /// Kalshi outright until 2026-10-17. Test modules are exempt (they may need
    /// a venue's fixtures), so only the code before each file's first
    /// `#[cfg(test)]` is scanned.
    #[test]
    fn no_viper_selects_on_a_venue_feature() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/vipers");
        let mut offenders = Vec::new();
        for entry in std::fs::read_dir(&dir).expect("src/vipers is readable") {
            let path = entry.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("rs") { continue; }
            let src = std::fs::read_to_string(&path).expect("viper source is readable");
            let code = src.split("#[cfg(test)]").next().unwrap_or("");
            for (i, line) in code.lines().enumerate() {
                if line.contains("#[cfg(feature") || line.contains("#[cfg(not(feature") {
                    offenders.push(format!("{}:{}: {}", path.display(), i + 1, line.trim()));
                }
            }
        }
        assert!(offenders.is_empty(), "vipers must not select on a venue feature:\n{}", offenders.join("\n"));
    }
}

