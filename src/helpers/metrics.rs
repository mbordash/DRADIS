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

/// Metrics utility for tracking bot performance and trade stats.
/// Database-only architecture — all reads and writes use SQLite.
/// Fully asynchronous and non-blocking for high-frequency trading.

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use chrono::{DateTime, Utc};
use tracing::info;
use crate::helpers::db;
use crate::state::{MarketSnapshot, TradeScope};

/// Process-global stash for per-viper gate/decision state, keyed by token_id.
/// A viper calls `stash_entry_signals_json` immediately before returning an Entry
/// signal; the patrol's `record_entry_signal` (spawned after the order is placed)
/// drains it into the `entry_signals.signals_json` column.  Global because the
/// viper and the recorder run in different tasks with no shared handle, and keyed
/// by token so concurrent entries from different vipers can't cross wires.
/// Entries are drained on read (or overwritten on re-stash), so the map stays tiny.
fn entry_signals_json_stash() -> &'static std::sync::Mutex<std::collections::HashMap<String, String>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, String>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Stash the viper's gate/decision state (a JSON value) for `token_id`, to be
/// attached to the entry_signals row when the entry is recorded.
pub fn stash_entry_signals_json(token_id: &str, json: serde_json::Value) {
    let mut reg = match entry_signals_json_stash().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    reg.insert(token_id.to_string(), json.to_string());
}

/// Like `stash_entry_signals_json`, but only an entry recorded under `strategy` drains it.
/// For a viper whose signal the patrol may drop before placing it (a cooldown, a pending
/// order), so that a later entry by another viper on the same token does not inherit its
/// decision record.
pub fn stash_entry_signals_json_for(strategy: &str, token_id: &str, json: serde_json::Value) {
    let mut reg = match entry_signals_json_stash().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    // A dropped entry's scoped record is never drained or overwritten by another viper,
    // so bound what can accumulate.
    if reg.len() >= 256 {
        reg.retain(|k, _| !k.contains('|'));
    }
    reg.insert(scoped_stash_key(strategy, token_id), json.to_string());
}

fn scoped_stash_key(strategy: &str, token_id: &str) -> String {
    format!("{strategy}|{token_id}")
}

/// Take (and remove) the stashed gate-state JSON for `strategy`'s entry on `token_id`, if any.
fn take_entry_signals_json(strategy: &str, token_id: &str) -> Option<String> {
    let mut reg = match entry_signals_json_stash().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    reg.remove(&scoped_stash_key(strategy, token_id)).or_else(|| reg.remove(token_id))
}

/// [E124] The reason a viper gave for an entry it is about to send, keyed by
/// strategy and token, drained onto the `entries` row when the fill is
/// recorded (`db::record_entry_db`, which every venue loop reaches through
/// [`record_entry`]). The trade row written at exit carries only the exit
/// reason, so until now the entry's own account of itself (for a scripted
/// viper its `reason` string: the prices it saw, how long a bid had held,
/// seconds to close) was lost the moment the position closed, and questions
/// about entry quality could only be asked of the last day of logs.
/// Each record carries the sequence number of its stash, so the bound can
/// evict the oldest signal rather than every signal: clearing the map could
/// drop the reason of an entry whose order is in flight at that moment.
fn entry_reason_stash() -> &'static std::sync::Mutex<(u64, std::collections::HashMap<String, (u64, String)>)> {
    static REG: std::sync::OnceLock<std::sync::Mutex<(u64, std::collections::HashMap<String, (u64, String)>)>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new((0, std::collections::HashMap::new())))
}

const ENTRY_REASON_STASH_CAP: usize = 256;

/// Stash `reason` for `strategy`'s next entry on `token_id`. An entry that is
/// refused or never fills leaves its record here until the next signal on the
/// token overwrites it; the map is bounded so a viper that signals on many
/// tokens without filling cannot grow it without limit, and the oldest record
/// goes first when it is full.
pub fn stash_entry_reason(strategy: &str, token_id: &str, reason: &str) {
    let mut g = match entry_reason_stash().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let (seq, reg) = &mut *g;
    let key = scoped_stash_key(strategy, token_id);
    if reg.len() >= ENTRY_REASON_STASH_CAP && !reg.contains_key(&key) {
        if let Some(oldest) = reg.iter().min_by_key(|(_, (s, _))| *s).map(|(k, _)| k.clone()) {
            reg.remove(&oldest);
        }
    }
    *seq += 1;
    reg.insert(key, (*seq, reason.to_string()));
}

/// Take (and remove) the stashed reason for `strategy`'s entry on `token_id`.
pub(crate) fn take_entry_reason(strategy: &str, token_id: &str) -> Option<String> {
    let mut g = match entry_reason_stash().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    g.1.remove(&scoped_stash_key(strategy, token_id)).map(|(_, r)| r)
}

/// Records a completed trade to the SQLite database.
///
/// `asset` — lowercase crypto symbol, e.g. `"btc"`.  Drives the SQLite pool selection.

// ── Realised session P&L ─────────────────────────────────────────────────────

/// Realised profit and loss for this process, summed across every venue.
///
/// Exists because the venues derive session P&L from portfolio VALUE —
/// `total - starting`, where total is live collateral plus live positions. That
/// is correct against real money and structurally always zero in ghost mode:
/// the wallet never moves because no order is placed, and a simulated position
/// is not one the venue reports, so closing one returns total to its baseline
/// and the realised result vanishes.
///
/// The consequence was not cosmetic. `is_drawdown_limit_hit` reads session P&L,
/// so the session drawdown limit could never fire in ghost mode: measured
/// overnight on 2026-08-25, Kalshi realised -$26.42 against a $4.00 limit and
/// the guard never once engaged. The LLM circuit breaker reads the same figure,
/// so autonomy ran with no safety net either — and ghost mode is exactly where
/// an operator would satisfy themselves that their risk settings work before
/// trusting them with money.
///
/// Every venue's realised trade funnels through `record_trade_with_timestamp`,
/// so accumulating here covers all of them without touching a trade loop.
static REALISED_PNL: std::sync::Mutex<Decimal> = std::sync::Mutex::new(Decimal::ZERO);

/// Realised P&L so far this process.
pub fn realised_session_pnl() -> Decimal {
    REALISED_PNL.lock().map(|g| *g).unwrap_or(Decimal::ZERO)
}

/// Reset the accumulator — for a new session, and for tests.
pub fn reset_realised_session_pnl() {
    if let Ok(mut g) = REALISED_PNL.lock() {
        *g = Decimal::ZERO;
    }
}

pub async fn record_trade(
    scope: &TradeScope,
    fees: Decimal,
    strategy: String,
    market: String,
    side: String,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    profit_usdc: Decimal,
    reason: String,
) {
    record_trade_with_timestamp(scope, fees, strategy, market, side, entry_price, exit_price, shares, profit_usdc, reason, None).await;
}

/// Record a trade with an explicit timestamp (for retrospective settlements).
/// If `timestamp` is None, uses current time.
pub async fn record_trade_with_timestamp(
    scope: &TradeScope,
    fees: Decimal,
    strategy: String,
    market: String,
    side: String,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    profit_usdc: Decimal,
    reason: String,
    timestamp: Option<DateTime<Utc>>,
) {
    // Counted before persistence so a DB hiccup cannot silently drop a realised
    // loss from the figure the drawdown limit reads.
    if let Ok(mut acc) = REALISED_PNL.lock() {
        *acc += profit_usdc;
    }
    if let Some(pool) = db::pool_for(&scope.shard) {
        db::record_trade_db(&pool, scope, fees, &strategy, &market, &side, entry_price, exit_price, shares, profit_usdc, &reason, timestamp).await;
        info!("📊 Trade recorded to database: {} {} {} [venue={} class={} underlying={}]",
            strategy, market, side,
            if scope.venue.is_empty() { db::venue_for_shard(&scope.shard) } else { scope.venue.clone() },
            scope.market_class.as_deref().unwrap_or("-"),
            scope.underlying.as_deref().unwrap_or("-"));
    }
}

/// Records a position entry event to the database for recovery after bot restarts.
///
/// `scope` — the trade's filing dimensions. `scope.shard` drives SQLite pool
/// selection; venue/class/underlying are persisted on the row.
/// `token_id` — stored as decimal string representation (same as U256::to_string()).
pub async fn record_entry(
    scope: &TradeScope,
    strategy: String,
    token_id: String,
    market: String,
    side: String,
    entry_price: Decimal,
    shares: Decimal,
) {
    if let Some(pool) = db::pool_for(&scope.shard) {
        db::record_entry_db(&pool, scope, &strategy, &token_id, &market, &side, entry_price, shares).await;
    }
}

/// Captures the entry-time signal feature-vector and persists it to `entry_signals`,
/// so trade outcomes can later be correlated with the conditions that produced them.
///
/// `snap` is the venue-appropriate orderbook/oracle snapshot the strategy evaluated
/// (maker snapshot for Window/Daily strategies, hourly snapshot otherwise).
#[allow(clippy::too_many_arguments)]
pub async fn record_entry_signal(
    asset: &str,
    strategy: String,
    token_id: String,
    market: String,
    side: String,
    entry_price: Decimal,
    shares: Decimal,
    snap: &MarketSnapshot,
) {
    if let Some(pool) = db::pool_for(asset) {
        // Order-book imbalance for the YES token: (bid_depth − ask_depth) / total.
        // Zero when depth is unavailable (avoids divide-by-zero).
        let yes_depth = snap.yes_bid_depth + snap.yes_ask_depth;
        let obi_yes = if yes_depth > dec!(0) {
            (snap.yes_bid_depth - snap.yes_ask_depth) / yes_depth
        } else {
            dec!(0)
        };
        let row = db::EntrySignalRow {
            signals_json: take_entry_signals_json(&strategy, &token_id),
            strategy,
            token_id,
            market,
            side,
            entry_price,
            shares,
            oracle_price:        snap.oracle_price,
            drift_10m:           snap.oracle_drift_10m,
            drift_60m:           snap.oracle_drift_60m,
            obi_yes,
            ask_sum:             snap.yes_ask + snap.no_ask,
            bid_sum:             snap.yes_bid + snap.no_bid,
            funding_rate:        snap.funding_rate,
            institutional_pulse: snap.institutional_pulse,
            cvd_ratio:           snap.cvd_ratio,
            oi_delta_pct:        snap.oi_delta_pct,
            velocity:            snap.velocity,
            secs_to_expiry:      snap.secs_to_expiry,
        };
        db::record_entry_signal_db(&pool, &row).await;
    }
}

/// Looks up entry data from the database for the given token_id (decimal string).
/// Returns `(entry_price, strategy_name)`, or None if no record exists.
///
/// Checks open_positions table first (highest authority), then falls back to entries table.
/// Searches ALL asset-specific DBs (btc, eth, sol) so that ETH/SOL position records
/// are found correctly — not just the primary (BTC) pool.
/// Used by `reconcile_orphaned_positions` to recover entry prices and assign positions
/// to the correct strategy after bot restarts.
pub async fn lookup_entry_from_csv(token_id_str: &str) -> Option<(Decimal, String)> {
    // ── open_positions table: search ALL asset DBs (highest authority) ────────
    // Bug fix (2026-06-12): previously only checked db::pool() which is the primary
    // (BTC) pool.  ETH/SOL open_position records were never found, causing all
    // reconciled ETH/SOL positions to fall back to "discount@25%" and be wrongly
    // attributed to MomentumStrategy instead of the originating strategy.
    for asset in db::available_assets() {
        if let Some(pool) = db::pool_for(&asset) {
            if let Some((price, strategy)) = db::lookup_open_position_strategy(&pool, token_id_str).await {
                info!("📦 DB: found open_position strategy={} entry_price={} for token {} (asset={})", strategy, price, token_id_str, asset);
                return Some((price, strategy));
            }
        }
    }

    // ── entries table: search ALL asset DBs (fallback) ───────────────────────
    for asset in db::available_assets() {
        if let Some(pool) = db::pool_for(&asset) {
            if let Some((price, strategy)) = db::lookup_entry_db(&pool, token_id_str).await {
                info!("📦 DB: found entry_price={} strategy={} for token {} (asset={})", price, strategy, token_id_str, asset);
                return Some((price, strategy));
            }
        }
    }

    None
}

/// Convenience wrapper — returns only the entry price (for callers that don't need the strategy).
pub async fn lookup_entry_price_from_csv(token_id_str: &str) -> Option<Decimal> {
    lookup_entry_from_csv(token_id_str).await.map(|(price, _)| price)
}


#[cfg(test)]
mod entry_reason_stash_tests {
    use super::{stash_entry_reason, take_entry_reason, ENTRY_REASON_STASH_CAP};

    /// One test, sequenced: the stash is a process global shared with every
    /// other test that stashes, so the keys here are its own and the phases
    /// run in order. A second stash on a key replaces the first; a take drains
    /// once; another strategy's key is not touched; at the bound the oldest
    /// record is evicted and the newest kept.
    #[test]
    fn a_reason_is_replaced_drained_once_and_the_oldest_goes_first() {
        stash_entry_reason("Script:ers", "tok-1", "first");
        stash_entry_reason("Script:ers", "tok-1", "second");
        stash_entry_reason("Script:ers-other", "tok-1", "theirs");
        assert_eq!(take_entry_reason("Script:ers", "tok-1").as_deref(), Some("second"));
        assert_eq!(take_entry_reason("Script:ers", "tok-1"), None, "drained once");
        assert_eq!(take_entry_reason("Script:ers-other", "tok-1").as_deref(), Some("theirs"));

        stash_entry_reason("Script:ers", "oldest", "goes first");
        for i in 0..ENTRY_REASON_STASH_CAP + 8 {
            stash_entry_reason("Script:ers", &format!("fill-{i}"), "filler");
        }
        assert_eq!(take_entry_reason("Script:ers", "oldest"), None, "evicted at the bound");
        assert_eq!(take_entry_reason("Script:ers", &format!("fill-{}", ENTRY_REASON_STASH_CAP + 7)).as_deref(), Some("filler"), "the newest survives");
        for i in 0..ENTRY_REASON_STASH_CAP + 7 {
            take_entry_reason("Script:ers", &format!("fill-{i}"));
        }
    }
}

#[cfg(test)]
mod realised_pnl_tests {
    use super::{realised_session_pnl, reset_realised_session_pnl, REALISED_PNL};
    use crate::vipers::is_drawdown_limit_hit;
    use rust_decimal_macros::dec;

    fn add(v: rust_decimal::Decimal) {
        *REALISED_PNL.lock().unwrap() += v;
    }

    /// One test rather than four, deliberately: the accumulator is a process
    /// global and Rust runs tests in parallel, so separate cases sharing it
    /// would interleave and fail intermittently. Sequencing the phases here
    /// keeps it deterministic.
    #[test]
    fn realised_pnl_drives_the_drawdown_limit() {
        // Losses accumulate. The venues derive session P&L from portfolio
        // value, which never moves in ghost mode, so this is the only figure
        // that reflects a simulated loss — and the drawdown guard reads it.
        reset_realised_session_pnl();
        add(dec!(-3.13));
        add(dec!(-1.45));
        assert_eq!(realised_session_pnl(), dec!(-4.58));

        // Wins net against losses, so a profitable session does not drift
        // toward a drawdown trip it has not earned.
        reset_realised_session_pnl();
        add(dec!(2.00));
        add(dec!(-0.50));
        assert_eq!(realised_session_pnl(), dec!(1.50));

        // A small loss inside the limit must NOT trip it, or the guard would
        // halt trading the moment a session went a cent negative.
        reset_realised_session_pnl();
        add(dec!(-1.00));
        assert!(!is_drawdown_limit_hit(realised_session_pnl(), dec!(120)));

        // The exact case that went unguarded overnight on 2026-08-25: Kalshi
        // realised -$26.42 against a $4.00 limit and the guard never fired,
        // because the figure it reads was structurally zero in ghost mode.
        reset_realised_session_pnl();
        add(dec!(-26.42));
        assert!(is_drawdown_limit_hit(realised_session_pnl(), dec!(120)),
                "a -$26.42 session must trip a $4.00 drawdown limit");

        reset_realised_session_pnl();
    }
}

#[cfg(test)]
mod scoped_entry_signal_stash_tests {
    use super::*;

    #[test]
    fn a_scoped_record_is_drained_only_by_its_own_strategy() {
        let token = "90000000000000000000000000000000000000000000000000000000000000000001";
        stash_entry_signals_json_for("GboostStrategy", token, serde_json::json!({"viper": "GBoostPlanB"}));
        assert_eq!(take_entry_signals_json("FairValueStrategy", token), None, "another viper's entry must not inherit it");
        stash_entry_signals_json(token, serde_json::json!({"viper": "FairValue"}));
        assert_eq!(take_entry_signals_json("FairValueStrategy", token).as_deref(), Some(r#"{"viper":"FairValue"}"#));
        assert_eq!(take_entry_signals_json("GboostStrategy", token).as_deref(), Some(r#"{"viper":"GBoostPlanB"}"#));
        assert_eq!(take_entry_signals_json("GboostStrategy", token), None);
    }
}
