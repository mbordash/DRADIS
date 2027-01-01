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

/// SQLite persistence layer for DRADIS.
///
/// Provides:
///   - Async connection pool (one shared pool via OnceLock)
///   - Schema initialization (trades, entries, pnl_snapshots, config, sessions, config_history)
///   - Write helpers for trades, entries, and P&L snapshots
///   - Key-value store for DynamicConfig JSON blobs
///   - Session tracking: each process start is a distinct session
///   - Config change audit log: full history of every DynamicConfig mutation
///     · `startup_dynamic`  — DynamicConfig (runtime-tunable params) at session start
///     · `startup_static`   — compile-time constants from config.rs at session start
///       (these can only change with a recompile; snapshotted so developers can diff
///        what was active across sessions and correlate constant changes with P&L shifts)
///     · `operator`         — Control Tower PATCH /api/config change
///     · `llm_advisor`      — recommendation applied by operator
///   - Lookup helper for entry price recovery (faster than CSV scan)
///
/// Call `db::init("logs/dradis.db")` once at startup before any other DB calls.
/// All other functions silently no-op if the pool is not yet initialized.

use std::sync::OnceLock;
use sqlx::{SqlitePool, sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous}, Row};
use rust_decimal::Decimal;
use chrono::{DateTime, Utc};
use anyhow::Result;
use serde::Serialize;
use tracing::{error, info, debug, warn};

use crate::config;
use crate::state::TradeScope;

// ─── Shared pool ────────────────────────────────────────────────────────────

/// Primary-asset pool — the first asset initialized owns this slot.
/// Kept for backward-compat callers that use `pool()` without an asset key.
static DB_POOL: OnceLock<SqlitePool> = OnceLock::new();

/// Per-asset pool registry.  Key = lowercase asset symbol (e.g. "btc", "eth").
/// Populated by `init_for_asset()` at startup; readable thereafter.
static DB_POOLS: OnceLock<std::sync::Mutex<std::collections::HashMap<String, SqlitePool>>> =
    OnceLock::new();

/// Convenience accessor for the per-asset pool map (lazy-initialized on first call).
fn pools_map() -> &'static std::sync::Mutex<std::collections::HashMap<String, SqlitePool>> {
    DB_POOLS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// shard key → owning venue, populated by `init_shard`.
fn shard_venues() -> &'static std::sync::Mutex<std::collections::HashMap<String, String>> {
    static V: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, String>>> =
        std::sync::OnceLock::new();
    V.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// database file path → owning venue, populated by `init_shard`.
///
/// Reconciliation paths inside this module hold a `SqlitePool` but no shard key,
/// and threading one through every caller (including the settlement and purge
/// helpers) would be churn for no gain. One file is one shard is one venue, so
/// the file path recovers the venue exactly.
fn path_venues() -> &'static std::sync::Mutex<std::collections::HashMap<String, String>> {
    static V: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, String>>> =
        std::sync::OnceLock::new();
    V.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Venue that owns whatever database this pool is connected to.
pub fn venue_for_pool(pool: &SqlitePool) -> String {
    let file = pool.connect_options().get_filename().to_string_lossy().to_string();
    path_venues()
        .lock()
        .ok()
        .and_then(|m| m.get(&file).cloned())
        .unwrap_or_default()
}

/// Which venue owns a shard. Empty string when the shard was initialized
/// without one (tests, or the legacy `init_for_asset` path).
pub fn venue_for_shard(shard: &str) -> String {
    shard_venues()
        .lock()
        .ok()
        .and_then(|m| m.get(&shard.to_lowercase()).cloned())
        .unwrap_or_default()
}

/// The venue to file a row under: whatever the caller stated, else the venue
/// bound to the shard at init. `None` (rather than `""`) when neither is known,
/// so the column stays honestly NULL instead of holding an empty string.
fn resolved_venue(scope: &TradeScope) -> Option<String> {
    let v = if scope.venue.is_empty() { venue_for_shard(&scope.shard) } else { scope.venue.clone() };
    (!v.is_empty()).then_some(v)
}

/// `resolved_venue`, then the venue bound to the database `pool` writes to.
///
/// The last leg catches a writer that names its shard by asset on a venue whose
/// shard is the venue itself: GBoost's shadow lane files under shard "btc" while
/// the Kalshi registry key is "kalshi", so the shard lookup missed and every
/// shadow row sat with a NULL venue until the next restart's backfill. The pool
/// knows which file it is connected to, and one file belongs to one venue.
fn resolved_venue_for(scope: &TradeScope, pool: &SqlitePool) -> Option<String> {
    resolved_venue(scope).or_else(|| {
        let v = venue_for_pool(pool);
        (!v.is_empty()).then_some(v)
    })
}

/// The session ID for the current process lifetime.  Set once by `init_session()`
/// and remains stable for the entire run.  Format: RFC-3339 timestamp so it is
/// human-readable and lexicographically sortable.
static CURRENT_SESSION_ID: OnceLock<String> = OnceLock::new();

/// Returns the current session ID, or "unknown" if not yet initialized.
pub fn current_session_id() -> &'static str {
    CURRENT_SESSION_ID.get().map(|s| s.as_str()).unwrap_or("unknown")
}

/// Initialize the SQLite connection pool for a specific asset and register it
/// in the per-asset registry.
///
/// The **first** call designates that asset as the "primary" — `pool()` returns
/// its pool for backward-compat callers (API handlers, cleanup tasks, etc.).
/// Subsequent calls add additional asset pools without overwriting the primary.
///
/// `asset` should be a lowercase symbol, e.g. `"btc"`, `"eth"`, `"sol"`.
pub async fn init_for_asset(asset: &str, path: &str) -> Result<()> {
    init_shard(asset, path, "").await
}

/// What the `-wal` file is cut back to after a checkpoint. A long read (an
/// instance backup) keeps the log growing until it ends; without a limit the
/// file would stay at that size on disk for good.
const WAL_SIZE_LIMIT_BYTES: u32 = 64 * 1024 * 1024;

/// Open one database file for the engine, in write-ahead-log mode [B177].
///
/// In SQLite's default rollback-journal mode a commit has to wait for every
/// read in progress and holds new reads off meanwhile, so one long read makes
/// everything else queue: on production 2026-12-26 a one-row config lookup
/// took 3.4 s behind the chart's paper-trade download. In WAL mode readers and
/// the writer do not wait for each other (there is still one writer at a time).
///
/// `synchronous` stays FULL: every commit is on disk before it returns, as it
/// was before. NORMAL is faster, but a power cut could lose the last commits,
/// and those can be fills.
///
/// The mode is stored in the file, so an older engine opens it unchanged. It is
/// best effort: a file another process is holding keeps its old mode for this
/// start, with a warning, after the 5 s busy timeout. WAL needs shared memory,
/// so the file must be on a local disk, not a network share.
///
/// The engine exits without closing its pools, so the last commits are often
/// still in the `-wal` file: a copy of the `.db` file alone is not the whole
/// record. Each start folds the log back in, while nothing else reads it.
///
/// A transaction that reads first and writes later can be refused at once in
/// WAL mode when another connection wrote in between (`SQLITE_BUSY_SNAPSHOT`;
/// the busy timeout does not apply). Every `pool.begin()` in this codebase
/// writes first; keep it so.
pub(crate) async fn open_shard_pool(path: &str) -> Result<SqlitePool> {
    use std::str::FromStr;
    let options = SqliteConnectOptions::from_str(&format!("sqlite://{}?mode=rwc", path))?
        .synchronous(SqliteSynchronous::Full)
        .pragma("journal_size_limit", WAL_SIZE_LIMIT_BYTES.to_string());
    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(options)
        .await?;
    match sqlx::query_scalar::<_, String>("PRAGMA journal_mode = WAL").fetch_one(&pool).await {
        // An in-memory database (tests) has no log to write ahead to.
        Ok(m) if m.eq_ignore_ascii_case("memory") => {}
        Ok(m) if m.eq_ignore_ascii_case("wal") => {
            if let Err(e) = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)").execute(&pool).await {
                warn!("⚠️ SQLite {path}: could not fold the write-ahead log back in this start: {e}");
            }
        }
        Ok(m) => warn!("⚠️ SQLite {path}: write-ahead logging is not available here (journal mode {m}); long reads will hold up writes"),
        Err(e) => warn!("⚠️ SQLite {path}: could not switch to write-ahead logging this start: {e}"),
    }
    Ok(pool)
}

/// Initialize a shard and record which venue owns it.
///
/// The shard key ("asset") is a storage location, not a market attribute — it is
/// an underlying symbol on the intl CLOB but a venue name elsewhere. Binding the
/// venue here means every write path gets the venue right without threading it
/// through, including reconciliation paths that only know the shard.
pub async fn init_shard(shard: &str, path: &str, venue: &str) -> Result<()> {
    let pool = open_shard_pool(path).await?;
    init_schema(&pool).await?;
    run_migrations(&pool).await;
    if !venue.is_empty() {
        shard_venues()
            .lock()
            .unwrap()
            .insert(shard.to_lowercase(), venue.to_string());
        let file = pool.connect_options().get_filename().to_string_lossy().to_string();
        path_venues().lock().unwrap().insert(file, venue.to_string());
        backfill_venue(&pool, venue).await;
    }

    // Register in per-asset map.
    pools_map().lock().unwrap().insert(shard.to_string(), pool.clone());
    let asset = shard;

    // First successful call → claim the primary-pool slot (subsequent calls
    // return Err from OnceLock::set which we intentionally discard).
    let _ = DB_POOL.set(pool);

    info!("📦 SQLite initialized [{}]: {}", asset, path);
    Ok(())
}

/// Backward-compat wrapper: initializes for a single asset, deriving the asset
/// name from the file stem (e.g. `"logs/btc-dradis.db"` → `"btc"`).
/// New code should call `init_for_asset` directly.
pub async fn init(path: &str) -> Result<()> {
    let asset = std::path::Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("primary")
        .trim_end_matches("-dradis");
    init_for_asset(asset, path).await
}

/// Returns a reference to the **primary** asset's pool (first initialized),
/// or `None` if no pool has been initialized yet.
///
/// Use `pool_for(asset)` to retrieve a specific asset's pool.
pub fn pool() -> Option<&'static SqlitePool> {
    DB_POOL.get()
}

/// Every registered pool, one per distinct database file. The instance backup
/// (`helpers::migration`) snapshots each of them.
pub fn all_pools() -> Vec<SqlitePool> {
    let map = pools_map().lock().unwrap();
    let mut seen = std::collections::HashSet::new();
    map.values()
        .filter(|p| seen.insert(p.connect_options().get_filename().to_path_buf()))
        .cloned()
        .collect()
}

/// Alias registry: dashboard asset key → the pool key that actually backs it.
/// Populated by [`alias_pool`]; consulted by [`pool_for`] only on a miss.
static POOL_ALIASES: OnceLock<std::sync::Mutex<std::collections::HashMap<String, String>>> =
    OnceLock::new();

fn pool_aliases() -> &'static std::sync::Mutex<std::collections::HashMap<String, String>> {
    POOL_ALIASES.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Point `alias` at an already-initialized pool key.
///
/// A venue's DB scope and its squadron's asset identity are not always the same
/// name: the Kalshi venue owns one pool (`"kalshi"`), but its squadron registers
/// under the crypto underlying (`"btc"`) so the taxonomy classifies it as crypto
/// and the raptor health map lines up. The Control Tower then queries
/// `/api/trades?asset=btc` and `/api/positions?asset=btc`, which resolved to no
/// pool at all — every request logged "Database pool not available" and returned
/// an empty list, so a filled trade could never appear in the UI.
///
/// Aliases are deliberately kept OUT of [`available_assets`] so the asset
/// selector still lists one entry per real database.
pub fn alias_pool(alias: &str, target: &str) {
    let (alias, target) = (alias.to_lowercase(), target.to_lowercase());
    if alias == target {
        return;
    }
    let mut map = match pool_aliases().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    if map.get(&alias).map(|t| t == &target).unwrap_or(false) {
        return; // already pointed there — stay quiet across market rotations
    }
    info!("🔗 DB pool alias: '{alias}' → '{target}'");
    map.insert(alias, target);
}

/// Returns a clone of the pool for `asset`, or `None` if that asset has neither
/// its own pool nor an alias to one.  `SqlitePool` is cheaply cloneable
/// (Arc-backed).
pub fn pool_for(asset: &str) -> Option<SqlitePool> {
    let asset = asset.to_lowercase();
    let direct = pools_map().lock().ok()?.get(&asset).cloned();
    if direct.is_some() {
        return direct;
    }
    let target = pool_aliases().lock().ok()?.get(&asset).cloned()?;
    pools_map().lock().ok()?.get(&target).cloned()
}

/// Register a pool under an asset name so a test can drive code that looks it up.
#[cfg(test)]
pub(crate) fn install_test_pool(asset: &str, pool: SqlitePool) {
    if let Ok(mut m) = pools_map().lock() { m.insert(asset.to_lowercase(), pool); }
}

/// Resolve a pool by optional asset name.
///
/// * `Some(asset)` → look up the asset-specific pool.
/// * `None` / empty string → return the primary pool (same as `pool()`).
///
/// Used by API handlers that accept an `?asset=` query parameter.
pub fn pool_for_opt(asset: Option<&str>) -> Option<SqlitePool> {
    match asset.filter(|s| !s.is_empty()) {
        Some(a) => pool_for(a),
        None    => DB_POOL.get().cloned(),
    }
}

/// Like [`pool_for_opt`], but retries briefly when the pool is missing so API
/// handlers that fire during process startup don't error while pool init is
/// still in flight (roadmap bug #7: the API server can bind before all asset
/// pools are initialized — e.g. the `us` pool inits after venue connect).
/// Steady-state cost is zero: the first attempt succeeds once pools exist.
pub async fn pool_for_opt_retry(asset: Option<&str>) -> Option<SqlitePool> {
    const ATTEMPTS: u32 = 6;
    for attempt in 0..ATTEMPTS {
        if let Some(p) = pool_for_opt(asset) {
            return Some(p);
        }
        if attempt + 1 < ATTEMPTS {
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
    }
    None
}

/// Pools to read for an optional asset filter: one when scoped, ALL when not.
///
/// `pool_for_opt(None)` returns the single primary pool, which is right on a
/// venue that shards by underlying (intl: btc/eth/sol, primary btc). It is wrong
/// on a venue that shards by WING. Polymarket US opens `us`, `us-crypto`,
/// `us-politics` and `us-sports`; every squadron writes to a wing shard and
/// nothing writes to `us` — so the unscoped read, which is what the Control
/// Tower main view issues, resolved to an empty database.
///
/// On 2026-08-27 that hid 26 trades and $55 of realised P&L: the portfolio chart
/// aggregates across shards so the cash climbed, while the trade log and stats
/// read `us` and reported nothing. An operator saw money appear with no trades
/// to explain it.
pub fn pools_for_opt(asset: Option<&str>) -> Vec<SqlitePool> {
    match asset {
        Some(a) => pool_for(a).into_iter().collect(),
        None => available_assets().iter().filter_map(|a| pool_for(a)).collect(),
    }
}

/// Return the lowercase asset names for all initialized pools, sorted
/// alphabetically.  Used by `GET /api/assets` to tell the Control Tower
/// which asset views are available.
/// [B126] Whether `asset` reaches its database through an alias (a coin on
/// Kalshi, a class aliased into the primary shard on Polymarket) rather than
/// naming a database of its own. A reader scoping rows by asset narrows only
/// for an alias: the database's own name means all of it.
pub fn is_pool_alias(asset: &str) -> bool {
    let a = asset.to_lowercase();
    let owns_pool = pools_map().lock().map(|m| m.contains_key(&a)).unwrap_or(false);
    !owns_pool && pool_aliases().lock().map(|m| m.contains_key(&a)).unwrap_or(false)
}

pub fn available_assets() -> Vec<String> {
    let guard = pools_map().lock().unwrap();
    let mut v: Vec<String> = guard.keys().cloned().collect();
    v.sort();
    v
}

// ─── Schema ─────────────────────────────────────────────────────────────────

pub(crate) async fn init_schema(pool: &SqlitePool) -> Result<()> {
    // trades: completed round-trips logged by record_trade()
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS trades (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT    NOT NULL,
            strategy    TEXT    NOT NULL,
            market      TEXT    NOT NULL,
            side        TEXT    NOT NULL,
            entry_price TEXT    NOT NULL,
            exit_price  TEXT    NOT NULL,
            shares      TEXT    NOT NULL,
            pnl         TEXT    NOT NULL,
            reason      TEXT    NOT NULL
        )"
    ).execute(pool).await?;

    // entries: fill events logged by record_entry()
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS entries (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT    NOT NULL,
            strategy    TEXT    NOT NULL,
            token_id    TEXT    NOT NULL,
            market      TEXT    NOT NULL,
            side        TEXT    NOT NULL,
            entry_price TEXT    NOT NULL,
            shares      TEXT    NOT NULL,
            session_id  TEXT    NOT NULL DEFAULT ''
        )"
    ).execute(pool).await?;

    // entry_signals: the signal feature-vector captured at the moment of each entry.
    // Persisted so win/loss outcomes (trades table) can be correlated with the entry
    // conditions that produced them — the data foundation for tuning entry criteria.
    // Join to `trades`/`entries` on (session_id, token_id) ordered by ts.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS entry_signals (
            id                  INTEGER PRIMARY KEY AUTOINCREMENT,
            ts                  TEXT    NOT NULL,
            session_id          TEXT    NOT NULL DEFAULT '',
            strategy            TEXT    NOT NULL,
            token_id            TEXT    NOT NULL,
            market              TEXT    NOT NULL,
            side                TEXT    NOT NULL,
            entry_price         TEXT    NOT NULL,
            shares              TEXT    NOT NULL,
            oracle_price        TEXT    NOT NULL,
            drift_10m           TEXT    NOT NULL,
            drift_60m           TEXT    NOT NULL,
            obi_yes             TEXT    NOT NULL,
            ask_sum             TEXT    NOT NULL,
            bid_sum             TEXT    NOT NULL,
            funding_rate        TEXT    NOT NULL,
            institutional_pulse TEXT    NOT NULL,
            cvd_ratio           TEXT    NOT NULL,
            oi_delta_pct        TEXT    NOT NULL,
            velocity            TEXT    NOT NULL,
            secs_to_expiry      INTEGER NOT NULL
        )"
    ).execute(pool).await?;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_entry_signals_session_token ON entry_signals(session_id, token_id)")
        .execute(pool).await;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_entry_signals_strategy_ts ON entry_signals(strategy, ts)")
        .execute(pool).await;


    // signals_json: per-viper gate/decision state captured at entry (JSON blob).
    // The generic columns above answer "what did the market look like?"; this column
    // answers "what did the STRATEGY see and decide?" — model probabilities, gate
    // thresholds vs. measured values, mode flags.  Written by each viper via
    // metrics::stash_entry_signals_json just before it returns an Entry signal.
    // NULL for entries recorded before this migration or vipers not yet instrumented.
    let _ = sqlx::query(
        "ALTER TABLE entry_signals ADD COLUMN signals_json TEXT"
    ).execute(pool).await;

    // pnl_snapshots: periodic P&L checkpoints for the Control Tower chart
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS pnl_snapshots (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT    NOT NULL,
            session_pnl TEXT    NOT NULL,
            collateral  TEXT    NOT NULL,
            total_value TEXT
        )"
    ).execute(pool).await?;

    // venue_income: credits the venue pays the wallet outside any trade (maker
    // and taker rebates, rewards). Wallet-level income: never a trade row and
    // never attributed to a viper, since the venue computes it per wallet per
    // epoch and splitting it across strategies would invent attribution. Kept
    // so the ledger can account for collateral that no trade explains ([E57]).
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS venue_income (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            venue       TEXT    NOT NULL,
            kind        TEXT    NOT NULL,
            amount      TEXT    NOT NULL,
            credited_at TEXT    NOT NULL,
            tx_hash     TEXT    NOT NULL,
            recorded_at TEXT    NOT NULL,
            UNIQUE(venue, tx_hash, kind)
        )"
    ).execute(pool).await?;

    // config: key-value store (used by DynamicConfig for JSON blob persistence)
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS config (
            key         TEXT    PRIMARY KEY,
            value       TEXT    NOT NULL,
            updated_at  TEXT    NOT NULL
        )"
    ).execute(pool).await?;

    // open_positions: one row per active (not yet closed) position, across all strategies/modes.
    // Inserted on entry, deleted on exit.  Allows the UI and LLM Advisor to see in-flight
    // positions that have not yet settled as a completed trade.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS open_positions (
            id             INTEGER PRIMARY KEY AUTOINCREMENT,
            ts             TEXT    NOT NULL,
            session_id     TEXT    NOT NULL,
            strategy       TEXT    NOT NULL,
            token_id       TEXT    NOT NULL,
            market         TEXT    NOT NULL,
            side           TEXT    NOT NULL,
            entry_price    TEXT    NOT NULL,
            shares         TEXT    NOT NULL,
            ghost_mode     INTEGER NOT NULL DEFAULT 0,
            chain_adopted  INTEGER NOT NULL DEFAULT 0,
            engine_attributed INTEGER NOT NULL DEFAULT 0,
            baseline_shares TEXT
        )"
    ).execute(pool).await?;

    // Migrations: add columns to existing open_positions tables that pre-date them.
    // ALTER TABLE ADD COLUMN is a no-op-safe operation in SQLite; IF NOT EXISTS is not supported
    // so we suppress the "duplicate column" error silently.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN chain_adopted INTEGER NOT NULL DEFAULT 0"
    ).execute(pool).await;

    // engine_attributed: this row's share count came from the engine's OWN order
    // and fill, not from reading a wallet balance.
    //
    // `chain_adopted` cannot answer that question, which is why this exists.
    // `update_position_from_chain` sets `chain_adopted = 1` and is reached from
    // several ordinary engine paths (a partial FAK exit, a partial paired exit, a
    // maker quote pull, the 60-second drift corrector), so a row that began as an
    // engine fill looks adopted forever after the first correction.
    //
    // The distinction matters because the Data API and `balance_allowance` both
    // report a WALLET total with no notion of which strategy bought what. For a
    // row adopted from chain that is the only cost basis available; for a row the
    // engine wrote from its own fill, taking it overwrites the truth. On
    // 2026-10-03 a Helm position of 190.476 shares at $0.0210 was rewritten to
    // the wallet's 260.227 at a blended $0.0219, and about $1.80 of a $6.09 loss
    // was booked against a conviction that never bought those shares.
    //
    // Existing rows default to 0, so nothing already on the books acquires a new
    // refusal from this migration.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN engine_attributed INTEGER NOT NULL DEFAULT 0"
    ).execute(pool).await;

    // baseline_shares: how much of this token the wallet already held when the
    // entry was placed.
    //
    // The attributed size of a position is `chain - baseline`, and the baseline
    // existed only as a local variable inside a spawned task, so every
    // chain-derived path credited the whole wallet balance to the newest trade.
    // Persisting it lets a correction subtract what was already there, and makes
    // a stray balance diagnosable rather than merely visible.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN baseline_shares TEXT"
    ).execute(pool).await;

    // strategy: records which strategy owns the position (ArbitrageStrategy, GboostStrategy, etc.).
    // Critical for correct restart reconciliation — without this column, lookup_open_position_strategy
    // fails silently, causing the entries-table fallback to return the wrong strategy (cross-strategy
    // interference bug where the arb NO leg gets mis-adopted under GboostStrategy on restart).
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN strategy TEXT NOT NULL DEFAULT ''"
    ).execute(pool).await;

    // status: tracks order lifecycle — 'pending' (Viper Launch) vs 'confirmed' (Mission In-Flight).
    // Prevents showing phantom positions in UI before blockchain confirmation.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN status TEXT NOT NULL DEFAULT 'confirmed'"
    ).execute(pool).await;

    // session_id: ties each row to the session that created it.
    // Needed by adopt_chain_position (INSERT binds session_id) and by session-scoped queries.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN session_id TEXT NOT NULL DEFAULT ''"
    ).execute(pool).await;

    // current_price: live mark-to-market price from Polymarket Data API, updated on every
    // chain-sync cycle.  NULL until first chain sync.  Used by calculate_positions_value()
    // and /api/portfolio to price positions at current market value instead of entry price.
    // squadron_id: which squadron owns the position. Added so two squadrons of
    // the same class can trade the same market without addressing each other's
    // rows — the in-memory PositionKey carries it for the same reason.
    //
    // Existing rows default to '' rather than being guessed at. A blank squadron
    // reads as "written before squadrons were distinguished", which the dedupe
    // below treats as matching any squadron, so an upgrade cannot resurrect a
    // position that is already open.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN squadron_id TEXT NOT NULL DEFAULT ''"
    ).execute(pool).await;

    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN current_price TEXT"
    ).execute(pool).await;

    // When a sale last shrank the row to what it still holds (RFC 3339). A
    // sale booked before it is the part already sold, not this row's sale:
    // the netted-pair pass matches sales from here, so a half-netted leg whose
    // remainder was sold at the size the netted half left is still booked as
    // a pair.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN resized_at TEXT"
    ).execute(pool).await;

    // Polymarket US labeled every `{slug}#short` leg "YES" until 2026-12-15:
    // its side was read from the last dash-separated word, which on a suffixed
    // id is `<word>#short`. The netted-pair pass needs the NO label to find a
    // pair, so rows written before the fix are relabeled from the suffix that
    // decides it now. Idempotent; the suffix is Polymarket US's alone.
    let _ = sqlx::query(
        "UPDATE open_positions SET side = 'NO' WHERE token_id LIKE '%#short' AND side = 'YES'"
    ).execute(pool).await;

    // Share count as it stood before a chain read of ZERO overwrote it.
    //
    // A settled position vanishes from the chain, so the drift corrector writes
    // `shares = 0` — and that erases the one number a settlement booking needs.
    // On 2026-08-31 a real winning FairValue position (4.050628 shares at $0.79,
    // redeemed at $1.00 for +$0.80) was deleted with no ledger row because
    // `purge_stale_open_positions` reached its booking branch after the zero write
    // and failed its own `qty > 0` guard. Preserved here so the booking that runs
    // moments later still knows what settled.
    let _ = sqlx::query(
        "ALTER TABLE open_positions ADD COLUMN settled_shares TEXT"
    ).execute(pool).await;

    // llm_recommendations: LLM Advisor analysis results persisted for the dashboard
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS llm_recommendations (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            ts          TEXT    NOT NULL,
            model       TEXT    NOT NULL,
            trade_count INTEGER NOT NULL,
            session_pnl TEXT    NOT NULL,
            analysis    TEXT    NOT NULL
        )"
    ).execute(pool).await?;

    // llm_actions: LLM-authored config patch proposals — one row per proposed
    // field change, grouped by batch_id (one advisory cycle). Drives the
    // approval flow, autonomy policy engine, AI Actions view, and the few-shot
    // retraining corpus. Status lifecycle:
    //   proposed → approved → applied → (reverted)
    //   proposed → rejected | expired      applied → failed (apply error)
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS llm_actions (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id      TEXT    NOT NULL,
            session_id    TEXT    NOT NULL,
            ts            TEXT    NOT NULL,
            expires_at    TEXT    NOT NULL,
            model         TEXT    NOT NULL,
            tier          INTEGER NOT NULL,
            ghost_mode    INTEGER NOT NULL,
            field         TEXT    NOT NULL,
            from_value    TEXT    NOT NULL,
            to_value      TEXT    NOT NULL,
            clamped       INTEGER NOT NULL DEFAULT 0,
            delta_pct     REAL,
            reason        TEXT    NOT NULL DEFAULT '',
            status        TEXT    NOT NULL DEFAULT 'proposed',
            status_detail TEXT,
            status_ts     TEXT,
            inverse_patch TEXT,
            pnl_at_apply  REAL,
            outcome_score REAL,
            squadron_id   TEXT,
            outcome_detail TEXT
        )"
    ).execute(pool).await?;
    sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_llm_actions_status ON llm_actions (status, expires_at)"
    ).execute(pool).await?;

    // sessions: one row per process start — the anchor for scoping all queries.
    // session_id = RFC-3339 startup timestamp (stable, readable, sortable).
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sessions (
            session_id   TEXT    PRIMARY KEY,
            started_at   TEXT    NOT NULL,
            ended_at     TEXT,
            note         TEXT
        )"
    ).execute(pool).await?;

    // config_history: append-only audit log of every config mutation.
    // Lets developers reconstruct what parameters were active during any trade,
    // correlate config changes with P&L inflection points, and review LLM-suggested
    // changes vs. operator-applied changes over time.
    //
    // changed_by values:
    //   'startup_static'  — compile-time constants from config.rs  (recompile detectable via diff)
    //   'startup_dynamic' — DynamicConfig (runtime-tunable params) loaded at session start
    //   'operator'        — Control Tower PATCH /api/config
    //   'llm_advisor'     — recommendation applied by operator
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS config_history (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            ts           TEXT    NOT NULL,
            session_id   TEXT    NOT NULL,
            changed_by   TEXT    NOT NULL,
            param_name   TEXT    NOT NULL,   -- e.g. 'static_config_snapshot', 'session_start_snapshot', field name
            old_value    TEXT,               -- JSON of previous value (NULL on startup snapshots)
            new_value    TEXT    NOT NULL    -- JSON of new value
        )"
    ).execute(pool).await?;

    // squadron_configs: per-squadron configuration storage.
    // Each squadron gets a full copy of DynamicConfig on deployment, allowing
    // independent tuning of viper parameters per asset/squadron.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS squadron_configs (
            squadron_id  TEXT    PRIMARY KEY,
            config_json  TEXT    NOT NULL,
            created_at   TEXT    NOT NULL,
            updated_at   TEXT    NOT NULL
        )"
    ).execute(pool).await?;

    // ── Market taxonomy: market_class ↔ raptor_kind / viper_kind ──────────────
    // Data-driven classification linking a market's domain (crypto / sports /
    // politics / …) to the raptors (signal sources) and vipers (strategies)
    // that are *meaningful* for it. Squadrons resolve their eligible
    // raptors/vipers by joining through these tables instead of hardcoding a
    // strategy list per venue, so adding a new domain (or wiring a future
    // sports/politics raptor) is a data change, not a recompile.

    // The domain a market belongs to.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS market_class (
            id       TEXT    PRIMARY KEY,   -- 'crypto', 'sports', 'politics', 'unknown'
            display  TEXT    NOT NULL,
            enabled  INTEGER NOT NULL DEFAULT 1
        )"
    ).execute(pool).await?;

    // Signal sources — one row per raptor in src/raptors/ (plus roadmapped ones).
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS raptor_kind (
            id           TEXT    PRIMARY KEY,   -- 'price', 'funding', 'sports', 'politics'
            display      TEXT    NOT NULL,
            implemented  INTEGER NOT NULL DEFAULT 0   -- 0 = roadmapped, not built yet
        )"
    ).execute(pool).await?;

    // Strategies — one row per Strategy impl in orchestrator/registry.rs.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS viper_kind (
            id              TEXT    PRIMARY KEY,   -- 'arbitrage', 'maker', 'momentum', …
            display         TEXT    NOT NULL,
            venue_agnostic  INTEGER NOT NULL DEFAULT 0   -- 1 = pure order-book (arb/maker)
        )"
    ).execute(pool).await?;

    // M:N — which raptors apply to which market class.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS market_class_raptor (
            market_class TEXT NOT NULL REFERENCES market_class(id),
            raptor_kind  TEXT NOT NULL REFERENCES raptor_kind(id),
            PRIMARY KEY (market_class, raptor_kind)
        )"
    ).execute(pool).await?;

    // M:N — which vipers apply to which market class.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS market_class_viper (
            market_class TEXT NOT NULL REFERENCES market_class(id),
            viper_kind   TEXT NOT NULL REFERENCES viper_kind(id),
            PRIMARY KEY (market_class, viper_kind)
        )"
    ).execute(pool).await?;

    // Classification rules consumed by classify_market(). Adding a new mapping
    // (e.g. 'tennis' → sports) is one INSERT — no code change.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS market_class_rule (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            pattern      TEXT    NOT NULL,
            match_kind   TEXT    NOT NULL,   -- 'category' | 'symbol_token' | 'slug'
            market_class TEXT    NOT NULL REFERENCES market_class(id),
            priority     INTEGER NOT NULL DEFAULT 100,   -- lower = checked first
            UNIQUE (pattern, match_kind)
        )"
    ).execute(pool).await?;

    // Deployment queue for Admiral Adama extension — user-requested squadron deployments.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS deployment_queue (
            id           TEXT    PRIMARY KEY,
            market_id    TEXT    NOT NULL,
            market_type  TEXT    NOT NULL,   -- 'crypto' | 'sports' | 'politics'
            raptors      TEXT    NOT NULL,   -- JSON array of raptor kind IDs
            vipers       TEXT    NOT NULL,   -- JSON array of viper kind IDs
            viper_budgets TEXT,              -- JSON object: viper kind → max-exposure USDC
            status       TEXT    NOT NULL DEFAULT 'pending',  -- pending | processing | deployed | failed
            squadron_id  TEXT,               -- populated once deployed
            error        TEXT,               -- populated on failure
            created_at   TEXT    NOT NULL DEFAULT (datetime('now')),
            updated_at   TEXT    NOT NULL DEFAULT (datetime('now'))
        )"
    ).execute(pool).await?;

    // Sports line ledger (Phase 0 of the sports spike): sportsbook consensus
    // against Polymarket prices per matched moneyline outcome, one row per
    // outcome per snapshot, and each market's resolution. Research data only;
    // nothing trades from it. See `raptors::sports_ledger`.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sports_line_ledger (
            id                INTEGER PRIMARY KEY AUTOINCREMENT,
            ts                TEXT    NOT NULL,
            league            TEXT    NOT NULL,
            sport_key         TEXT    NOT NULL,
            odds_event_id     TEXT    NOT NULL,
            pm_slug           TEXT    NOT NULL,
            condition_id      TEXT    NOT NULL,
            token_id          TEXT    NOT NULL,
            outcome_label     TEXT    NOT NULL,
            odds_outcome      TEXT    NOT NULL,
            commence          TEXT    NOT NULL,
            secs_to_start     INTEGER NOT NULL,
            consensus         REAL,
            num_books         INTEGER NOT NULL,
            dispersion        REAL,
            max_book_age_secs INTEGER,
            pm_bid            REAL,
            pm_ask            REAL,
            pm_bid_size       REAL,
            pm_ask_size       REAL,
            credits_remaining INTEGER
        )"
    ).execute(pool).await?;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_sports_line_ledger_market ON sports_line_ledger(condition_id, ts)")
        .execute(pool).await;
    // Bookline's board lane reads one token's asks since a quote time on every
    // tick; the market index above cannot serve that.
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_sports_line_ledger_token ON sports_line_ledger(token_id, ts)")
        .execute(pool).await;
    // The sports board's refresh reads the newest row per token for games
    // starting in a window (`sports_ledger_board_rows`); without this it scans
    // the whole ledger (66 ms at 49,600 rows on production, over 1 s while the
    // box compiles a deploy, and growing about 2,300 rows a day).
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_sports_line_ledger_commence ON sports_line_ledger(commence, token_id, ts)")
        .execute(pool).await;

    // [E63] A snapshot pass is not instantaneous: one paid odds call is followed
    // by a CLOB book read per outcome, so a single `ts` timestamped the book
    // consensus and the Polymarket quote as if they were simultaneous when they
    // can be minutes apart. Any lead/lag statistic read off `ts` alone would be
    // measuring our own fetch order. `odds_at` is when the paid odds response
    // returned, `pm_at` when this outcome's book returned; `ts` stays the pass
    // key that groups a snapshot together.
    //
    // `overround` and `raw_consensus` keep the pre-de-vig figures: `consensus`
    // is proportionally de-vigged, which carries a known favorite-longshot bias,
    // and without the raw per-book prices no other de-vig (Shin, power) can be
    // computed after the fact. These columns plus `sports_line_books` below make
    // the recorded history re-derivable instead of locked to one method.
    //
    // These ALTERs must stay AFTER the CREATE above; see the deployment_queue
    // note further down for what happens when a migration runs ahead of its table.
    for col in [
        "odds_at TEXT",
        "pm_at TEXT",
        "overround REAL",
        "raw_consensus REAL",
    ] {
        let _ = sqlx::query(&format!("ALTER TABLE sports_line_ledger ADD COLUMN {col}"))
            .execute(pool).await;
    }

    // Per-book raw moneyline quotes behind each ledger row, before any vig is
    // removed. One row per book per outcome per snapshot.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sports_line_books (
            ts               TEXT NOT NULL,
            odds_at          TEXT,
            league           TEXT NOT NULL,
            sport_key        TEXT NOT NULL,
            odds_event_id    TEXT NOT NULL,
            condition_id     TEXT NOT NULL,
            token_id         TEXT NOT NULL,
            outcome_label    TEXT NOT NULL,
            book_key         TEXT NOT NULL,
            decimal_odds     REAL NOT NULL,
            raw_implied      REAL NOT NULL,
            overround        REAL NOT NULL,
            book_last_update TEXT,
            PRIMARY KEY (ts, token_id, book_key)
        )"
    ).execute(pool).await?;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_sports_line_books_market ON sports_line_books(condition_id, ts)")
        .execute(pool).await;

    // The day's Odds API spend, so a restart does not hand the ledger a fresh
    // daily allowance. Without it an engine restarted mid-day reads `spent_today`
    // as zero and may spend the day's budget twice, which on a free-tier key is
    // the difference between covering a slate and running dry before kickoff.
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sports_ledger_budget (
            day                 TEXT PRIMARY KEY,
            day_start_remaining INTEGER,
            spent_today         INTEGER NOT NULL,
            updated_at          TEXT    NOT NULL
        )"
    ).execute(pool).await?;

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sports_line_results (
            condition_id   TEXT NOT NULL,
            token_id       TEXT NOT NULL,
            outcome_label  TEXT NOT NULL,
            resolved_price REAL NOT NULL,
            resolved_at    TEXT NOT NULL,
            PRIMARY KEY (condition_id, token_id)
        )"
    ).execute(pool).await?;

    // Operator-chosen squadron name, so a second squadron of a class can be told
    // apart from the first. Blank for every deployment made before naming
    // existed, which keeps their squadron ids exactly as they were.
    //
    // This must sit AFTER the CREATE above. It used to live ~170 lines earlier,
    // among the `open_positions` migrations, so on a brand-new database it ran
    // against a table that did not exist yet, failed, and was swallowed by
    // `let _ =`; the CREATE then built the table without the column. Every
    // auto-deploy failed with "table deployment_queue has no column named name",
    // retried every few seconds forever.
    //
    // It self-healed on the SECOND boot — by then the table existed, so the
    // ALTER landed — which is why it hid for so long: a normal install restarts
    // once during Setup and is on boot two before the seeder first runs. A demo
    // or CI box that starts fresh and never restarts stays broken.
    let _ = sqlx::query(
        "ALTER TABLE deployment_queue ADD COLUMN name TEXT NOT NULL DEFAULT ''"
    ).execute(pool).await;

    // Migration for queues created before per-viper deploy budgets existed
    // (no-op-safe: duplicate-column error is silently suppressed).
    let _ = sqlx::query(
        "ALTER TABLE deployment_queue ADD COLUMN viper_budgets TEXT"
    ).execute(pool).await;

    // Migration for llm_actions tables created before the circuit breaker
    // recorded a P&L baseline at apply time.
    let _ = sqlx::query(
        "ALTER TABLE llm_actions ADD COLUMN pnl_at_apply REAL"
    ).execute(pool).await;
    // Which squadron a proposal targets.
    //
    // The advisor ran one global pass and applied to the global DynamicConfig,
    // which no patrol loop reads — squadrons read a per-squadron handle. Without
    // this column an action cannot say which squadron it moved, so the audit
    // trail, the inverse patch and the circuit breaker's revert would all target
    // the wrong config once more than one squadron is in play.
    //
    // Existing rows keep NULL: they were written against the global record and
    // never reached a strategy, so attributing them to a squadron would be a
    // lie. Readers treat NULL as "global, never applied".
    let _ = sqlx::query(
        "ALTER TABLE llm_actions ADD COLUMN squadron_id TEXT"
    ).execute(pool).await;

    seed_market_taxonomy(pool).await?;

    // Helm intents and the `intent_id` join columns on `open_positions` and
    // `trades`. Lives in its own module; see `helpers::helm`.
    crate::helpers::helm::init_schema(pool).await?;

    Ok(())
}

/// Seed the market-class taxonomy with the built-in domains, kinds, links, and
/// classification rules. Idempotent (`INSERT OR IGNORE`) so it self-heals on
/// every startup and never clobbers operator-added rows.
async fn seed_market_taxonomy(pool: &SqlitePool) -> Result<()> {
    // market_class
    for (id, display) in [
        ("crypto",   "Crypto"),
        ("sports",   "Sports"),
        ("politics", "Politics"),
        ("unknown",  "Unknown"),
        // Not a domain: the class of a squadron the operator deployed to carry
        // one position of their own, managed by `HelmStrategy` alone. It exists
        // so that class resolution, which decides which vipers a squadron runs,
        // has an answer that is exactly one viper. See `vipers::helm_impl`.
        (crate::vipers::helm_impl::KIND, "Helm"),
    ] {
        sqlx::query("INSERT OR IGNORE INTO market_class (id, display) VALUES (?, ?)")
            .bind(id).bind(display).execute(pool).await?;
    }

    // raptor_kind — implemented = 1 for raptors that exist in src/raptors/ today.
    for (id, display, implemented) in [
        ("price",    "Price Raptor (spot + velocity + drift)", 1),
        ("funding",  "Funding Raptor (perp funding rate)",     1),
        ("derivatives", "Derivatives Raptor (open interest + CVD)", 1),
        ("tide",     "Tide Raptor (ETF institutional pulse)",  1),
        ("horizon",  "Horizon Raptor (TradFi velocity / VIX proxy)", 1),
        ("sports",   "Sports Raptor (cross-book consensus board, Polymarket Intl, recording only)", 1),
        ("politics", "Politics Raptor (roadmap)",              0),
    ] {
        sqlx::query("INSERT OR IGNORE INTO raptor_kind (id, display, implemented) VALUES (?, ?, ?)")
            .bind(id).bind(display).bind(implemented).execute(pool).await?;
    }
    // Self-heal DBs seeded before the Sports Raptor was implemented (INSERT OR
    // IGNORE above won't flip an existing row's `implemented` flag / display).
    sqlx::query("UPDATE raptor_kind SET implemented = 1, display = ? WHERE id = 'sports'")
        .bind("Sports Raptor (cross-book consensus board, Polymarket Intl, recording only)")
        .execute(pool).await?;

    // viper_kind — venue_agnostic = 1 for pure order-book strategies.
    for (id, display, agnostic) in VIPER_KINDS {
        sqlx::query("INSERT OR IGNORE INTO viper_kind (id, display, venue_agnostic) VALUES (?, ?, ?)")
            .bind(id).bind(display).bind(agnostic).execute(pool).await?;
    }

    // market_class → raptor_kind. The Sports Raptor is now implemented and links
    // to the sports class (observe-only). politics raptor is still roadmapped, so
    // that class gets no raptor until one is built.
    for (class, raptor) in [
        ("crypto", "price"),
        ("crypto", "funding"),
        ("crypto", "derivatives"),
        ("crypto", "tide"),
        ("crypto", "horizon"),
        ("sports", "sports"),
    ] {
        sqlx::query("INSERT OR IGNORE INTO market_class_raptor (market_class, raptor_kind) VALUES (?, ?)")
            .bind(class).bind(raptor).execute(pool).await?;
    }

    // market_class → viper_kind. crypto gets the full suite; non-crypto (and the
    // 'unknown' fallback) get only the venue-agnostic order-book strategies.
    for (class, viper) in [
        ("crypto", "arbitrage"), ("crypto", "maker"), ("crypto", "momentum"),
        ("crypto", "gboost"),    ("crypto", "basis"), ("crypto", "time_decay"),
        ("crypto", "trendcapture"), ("crypto", "convergence"), ("crypto", "fairvalue"),
        // Anchor prices the hourly from the market's own implied level and the
        // feed's move since; it needs a strike and an oracle, so crypto only.
        // `INSERT OR IGNORE` adds it to an existing instance at its next start.
        ("crypto", "anchor"),
        // [E132] The Closing Sniper trades the 15-minute crypto market; it
        // reads only the book and the close time.
        ("crypto", "sniper"),
        // FairValue prices a moneyline from the sports board's bookmaker
        // consensus (`sports_entry`), which is the only model that can price a
        // game — the crypto one needs a strike, an oracle and a vol estimate.
        // `INSERT OR IGNORE` means an existing instance picks this row up on
        // its next startup. The viper still idles unless `enable_sports_fairvalue`
        // is on and the ledger is producing lines. Politics is deliberately not
        // here: it has no signal source yet (see the roadmap's politics spike).
        // Bookline rests a post-only bid under the bookmaker consensus and holds
        // to fee-free settlement, which is the only shape that can trade these
        // books: a taker needs the consensus to beat mid by ~1.75 points to cover
        // the fee and pre-game it sits within ~0.6. Ships disabled and
        // simulated-only; `bookline_enabled` gates execution and the viper refuses
        // to run outside Simulation Mode regardless.
        ("sports",   "arbitrage"), ("sports",   "maker"), ("sports", "fairvalue"),
        ("sports",   "bookline"),
        ("politics", "arbitrage"), ("politics", "maker"),
        ("unknown",  "arbitrage"), ("unknown",  "maker"),
        // Exactly one. A Helm squadron is the operator's position and nothing
        // else; the other vipers are absent from this class, not disabled in
        // it, so no config row can bring the Maker onto the operator's market.
        // No raptor row either: the exit posture is the whole plan, and a
        // signal nothing consumes would be surface area without a decision.
        (crate::vipers::helm_impl::KIND, crate::vipers::helm_impl::KIND),
    ] {
        sqlx::query("INSERT OR IGNORE INTO market_class_viper (market_class, viper_kind) VALUES (?, ?)")
            .bind(class).bind(viper).execute(pool).await?;
    }

    // Classification rules (lower priority = checked first):
    //   category (highest confidence) → symbol_token → slug keyword.
    let rules: &[(&str, &str, &str, i64)] = &[
        // pattern, match_kind, market_class, priority
        ("crypto",   "category", "crypto",   10),
        ("sports",   "category", "sports",   10),
        ("politics", "category", "politics", 10),
        // The operator's declaration. `Squadron::classification_category` hands
        // this exact string in for a Helm squadron ahead of the venue's own
        // category, so a Bitcoin hourly market the operator takes the helm of
        // resolves here and never reaches the `bitcoin` slug rule below.
        (crate::vipers::helm_impl::KIND, "category", crate::vipers::helm_impl::KIND, 10),
        // sports leagues embedded in instrument symbols (e.g. aec-nfl-lac-ten-…)
        ("nfl",    "symbol_token", "sports", 20),
        ("nba",    "symbol_token", "sports", 20),
        ("mlb",    "symbol_token", "sports", 20),
        ("nhl",    "symbol_token", "sports", 20),
        ("ncaa",   "symbol_token", "sports", 20),
        ("ufc",    "symbol_token", "sports", 20),
        ("soccer", "symbol_token", "sports", 20),
        ("tennis", "symbol_token", "sports", 20),
        // politics keywords
        ("election",  "symbol_token", "politics", 20),
        ("potus",     "symbol_token", "politics", 20),
        ("senate",    "symbol_token", "politics", 20),
        ("president", "slug",         "politics", 30),
    ];
    // [E110] Crypto rules come from the coin table: the ticker as a symbol
    // token, and the name and aliases as title/slug words (Kalshi symbols
    // tokenize as "kxbtcd"/"kxbtc15m" with no bare "btc" token, but titles
    // name the coin: "Bitcoin price on ...", "Ripple price at ...").
    let coin_rules: Vec<(String, &str, &str, i64)> = crate::helpers::coins::COINS
        .iter()
        .flat_map(|c| {
            // A ticker that is also something else ("DOGE") seeds no token rule.
            c.ticker_names_it
                .then(|| (c.slug.to_string(), "symbol_token", "crypto", 20))
                .into_iter()
                .chain(std::iter::once((c.name.to_ascii_lowercase(), "slug", "crypto", 30)))
                .chain(c.aliases.iter().map(|a| (a.to_string(), "slug", "crypto", 30)))
        })
        .collect();
    let rules = rules
        .iter()
        .map(|(p, k, c, n)| (p.to_string(), *k, *c, *n))
        .chain(coin_rules);
    for (pattern, kind, class, prio) in rules {
        sqlx::query(
            "INSERT OR IGNORE INTO market_class_rule (pattern, match_kind, market_class, priority)
             VALUES (?, ?, ?, ?)"
        ).bind(pattern).bind(kind).bind(class).bind(prio).execute(pool).await?;
    }

    Ok(())
}

// ── Bookline shadow lane ─────────────────────────────────────────────────────
//
// Bookline's own books, for the same reason GBoost has its own: a viper that must
// not spend money yet still has to earn its record against the real market, and
// the record has to be gathered on the box where the result means something.
//
// It cannot use the engine's ghost-quote machinery to do that. The patrol runs the
// simulated fill sweep inside `if ghosting`, so on a live instance a registered
// quote would rest forever and never cross, and the `MakerQuote` consumer decides
// real-versus-simulated from the same tick-wide switch — so an order flagged
// simulated on a live box becomes a real order. The lane therefore keeps its own
// state and the viper emits no venue-bound signal at all.
//
// Three states, and the difference between them is the whole point of a maker:
// a row that never filled is not a losing trade, it is a bid that was withdrawn,
// and counting it as either would misstate the strategy.
//
//   resting  filled_at IS NULL AND closed_at IS NULL
//   open     filled_at IS NOT NULL AND closed_at IS NULL
//   pulled   closed_at IS NOT NULL AND filled_at IS NULL   (ret IS NULL: no trade)
//   closed   closed_at IS NOT NULL AND filled_at IS NOT NULL AND ret IS NOT NULL

/// The Bookline lane that runs inside the sports squadron's patrol, against the
/// one market the squadron holds, with the venue book at tick cadence.
pub const BOOKLINE_LANE_SQUADRON: &str = "squadron";
/// The Bookline lane that runs off the sports ledger's snapshots, against every
/// pre-game market the board prices. Its fills resolve at snapshot cadence, so its
/// record is a floor and not like-for-like with the squadron lane's.
pub const BOOKLINE_LANE_BOARD: &str = "board";

/// One simulated Bookline quote, resting or filled.
#[derive(Debug, Clone)]
pub struct BooklineShadow {
    pub id: i64,
    pub lane: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    /// Kick-off, the clock this viper works to. A sports market's close time is a
    /// week after the game on MLB and kick-off itself on football, so the close is
    /// useless as a horizon.
    pub commence: Option<String>,
    pub quote_price: f64,
    pub shares: f64,
    /// The consensus the bid was judged against, for adverse-drift pulls. Durable
    /// here rather than in memory, so a restart does not silently disarm the pull
    /// rule for the rest of a resting quote's life.
    pub consensus_at_quote: f64,
    /// When the bid was placed. The board lane tests fills against ledger snapshots
    /// taken after this, so it is part of the row's meaning and not only a log.
    pub quoted_at: String,
    pub filled_at: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub async fn bookline_shadow_quote(
    pool: &SqlitePool, lane: &str, asset: &str, condition_id: &str, token_id: &str, market: &str, side: &str,
    league: Option<&str>, commence: Option<&str>, quote_price: f64, shares: f64,
    consensus: f64, required_edge: f64, num_books: i64, dispersion: Option<f64>,
) -> bool {
    match sqlx::query(
        "INSERT INTO bookline_shadow
            (lane, asset, condition_id, token_id, market, side, league, commence, quoted_at,
             quote_price, shares, consensus_at_quote, required_edge, num_books, dispersion)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .bind(lane).bind(asset).bind(condition_id).bind(token_id).bind(market).bind(side)
        .bind(league).bind(commence).bind(Utc::now().to_rfc3339())
        .bind(quote_price).bind(shares).bind(consensus).bind(required_edge)
        .bind(num_books).bind(dispersion)
        .execute(pool).await
    {
        Ok(_) => true,
        Err(e) => { error!("❌ DB bookline shadow quote failed: {}", e); false }
    }
}

/// Every simulated quote of one lane still live: resting or filled, not yet closed.
pub async fn bookline_shadow_open(pool: &SqlitePool, lane: &str, asset: &str) -> Vec<BooklineShadow> {
    let rows: Vec<(i64, String, String, String, String, String, Option<String>, f64, f64, f64, String, Option<String>)> =
        sqlx::query_as(
            "SELECT id, lane, condition_id, token_id, market, side, commence, quote_price, shares,
                    consensus_at_quote, quoted_at, filled_at
               FROM bookline_shadow
              WHERE lane = ? AND asset = ? AND closed_at IS NULL
              ORDER BY id")
            .bind(lane).bind(asset)
            .fetch_all(pool).await
            .unwrap_or_else(|e| { error!("❌ DB bookline shadow read failed: {}", e); Vec::new() });
    rows.into_iter().map(|r| BooklineShadow {
        id: r.0, lane: r.1, condition_id: r.2, token_id: r.3, market: r.4, side: r.5, commence: r.6,
        quote_price: r.7, shares: r.8, consensus_at_quote: r.9, quoted_at: r.10, filled_at: r.11,
    }).collect()
}

/// Whether anything of this lane's is already live on this market, either side.
///
/// Not scoped to a token: a resting bid on one outcome and another on the
/// opposite outcome is two-sided market making, which this viper exists not to do.
/// Scoped to a LANE: the board lane quoting the market the squadron holds is not
/// the squadron lane committing, and must not read as it.
pub async fn bookline_shadow_holds(pool: &SqlitePool, lane: &str, asset: &str, condition_id: &str) -> bool {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM bookline_shadow
          WHERE lane = ? AND asset = ? AND condition_id = ? AND closed_at IS NULL")
        .bind(lane).bind(asset).bind(condition_id)
        .fetch_one(pool).await.unwrap_or(0);
    n > 0
}

/// Mark a resting quote filled, now.
pub async fn bookline_shadow_fill(pool: &SqlitePool, id: i64) -> bool {
    bookline_shadow_fill_at(pool, id, &Utc::now().to_rfc3339()).await
}

/// Mark a resting quote filled at `at` (RFC 3339). The board lane learns of a
/// fill from a ledger snapshot that may be minutes old by the time it looks, and
/// the record should carry when the book crossed, not when the lane noticed.
pub async fn bookline_shadow_fill_at(pool: &SqlitePool, id: i64, at: &str) -> bool {
    match sqlx::query(
        "UPDATE bookline_shadow SET filled_at = ? WHERE id = ? AND filled_at IS NULL AND closed_at IS NULL")
        .bind(at).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB bookline shadow fill failed: {}", e); false }
    }
}

/// Withdraw a resting quote. Records NO return: a bid that was pulled before it
/// filled is not a losing trade, and counting it as one would make the strategy
/// look worse than it is exactly where it behaved correctly.
pub async fn bookline_shadow_pull(pool: &SqlitePool, id: i64, reason: &str) -> bool {
    match sqlx::query(
        "UPDATE bookline_shadow SET closed_at = ?, exit_reason = ?
          WHERE id = ? AND filled_at IS NULL AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(format!("pulled: {reason}")).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB bookline shadow pull failed: {}", e); false }
    }
}

/// Close a FILLED simulated position at `exit_price`, recording its net return.
pub async fn bookline_shadow_close(
    pool: &SqlitePool, id: i64, exit_price: f64, reason: &str, ret: f64,
) -> bool {
    match sqlx::query(
        "UPDATE bookline_shadow SET closed_at = ?, exit_price = ?, exit_reason = ?, ret = ?
          WHERE id = ? AND filled_at IS NOT NULL AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(exit_price).bind(reason).bind(ret).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB bookline shadow close failed: {}", e); false }
    }
}

/// The closed record: `(condition_id, return)` per settled simulated trade.
///
/// The condition id travels so the caller can bootstrap by GAME rather than by
/// row — two outcomes of one match are one game's worth of evidence — the same
/// reason the GBoost record carries its hourly window.
pub async fn bookline_shadow_returns(pool: &SqlitePool, lane: &str, asset: &str) -> Vec<(String, f64)> {
    sqlx::query_as(
        "SELECT condition_id, ret FROM bookline_shadow
          WHERE lane = ? AND asset = ? AND closed_at IS NOT NULL AND ret IS NOT NULL
          ORDER BY id")
        .bind(lane).bind(asset)
        .fetch_all(pool).await
        .unwrap_or_else(|e| { error!("❌ DB bookline shadow returns read failed: {}", e); Vec::new() })
}

/// One lane's record, counted rather than listed: what the operator asks first.
///
/// Reported PER LANE and never summed across them. The squadron lane sees the
/// venue book at tick cadence and can fill within seconds of the ask crossing;
/// the board lane sees a snapshot every few minutes and can only fill when a
/// snapshot happens to catch the ask at or under the bid. The second is a floor
/// under the first, not a second sample of the same thing, and a combined mean
/// return would be a number with no referent.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct BooklineLaneSummary {
    pub lane: String,
    pub quoted: i64,
    pub resting: i64,
    pub filled_open: i64,
    pub pulled: i64,
    pub settled: i64,
    pub wins: i64,
    pub mean_ret: Option<f64>,
    pub sum_ret: f64,
}

pub async fn bookline_shadow_lane_summary(pool: &SqlitePool, lane: &str) -> BooklineLaneSummary {
    let row: Option<(i64, i64, i64, i64, i64, i64, Option<f64>, Option<f64>)> = sqlx::query_as(
        "SELECT COUNT(*),
                SUM(CASE WHEN closed_at IS NULL AND filled_at IS NULL THEN 1 ELSE 0 END),
                SUM(CASE WHEN closed_at IS NULL AND filled_at IS NOT NULL THEN 1 ELSE 0 END),
                SUM(CASE WHEN closed_at IS NOT NULL AND filled_at IS NULL THEN 1 ELSE 0 END),
                SUM(CASE WHEN closed_at IS NOT NULL AND ret IS NOT NULL THEN 1 ELSE 0 END),
                SUM(CASE WHEN closed_at IS NOT NULL AND ret > 0 THEN 1 ELSE 0 END),
                AVG(CASE WHEN closed_at IS NOT NULL THEN ret END),
                SUM(CASE WHEN closed_at IS NOT NULL THEN ret END)
           FROM bookline_shadow WHERE lane = ?")
        .bind(lane)
        .fetch_optional(pool).await
        .unwrap_or_else(|e| { error!("❌ DB bookline lane summary failed: {}", e); None });
    let Some(r) = row else { return BooklineLaneSummary { lane: lane.to_string(), ..Default::default() } };
    BooklineLaneSummary {
        lane: lane.to_string(), quoted: r.0, resting: r.1, filled_open: r.2, pulled: r.3,
        settled: r.4, wins: r.5, mean_ret: r.6, sum_ret: r.7.unwrap_or(0.0),
    }
}

/// Every ledger snapshot of `token_id` taken after `since_ts`, oldest first.
///
/// What Bookline's board lane replays a resting quote against: each row is the
/// line and the venue book as they stood at one snapshot, so the lane can ask, in
/// order, "would the bid have been pulled here, or would the ask have crossed it?"
/// Between snapshots the lane is blind, which is the reason its record is a floor.
pub async fn sports_ledger_rows_for_token_since(pool: &SqlitePool, token_id: &str, since_ts: &str) -> Vec<SportsLedgerRow> {
    sqlx::query_as::<_, SportsLedgerRow>(
        "SELECT ts, league, sport_key, odds_event_id, pm_slug, condition_id, token_id, outcome_label,
                odds_outcome, commence, secs_to_start, consensus, num_books, dispersion, max_book_age_secs,
                pm_bid, pm_ask, pm_bid_size, pm_ask_size, credits_remaining,
                odds_at, pm_at, overround, raw_consensus
           FROM sports_line_ledger
          WHERE token_id = ? AND ts > ?
          ORDER BY ts ASC")
        .bind(token_id).bind(since_ts)
        .fetch_all(pool).await
        .unwrap_or_else(|e| { error!("❌ DB sports ledger replay read failed: {}", e); Vec::new() })
}

/// Kick-off for a market the sports ledger has matched, or `None` if it never
/// has. The ledger is the only place the engine knows a game's start: the
/// venue's close time is a week after the game on MLB, and the board drops the
/// line once the game is under way, so a squadron judging whether its game is
/// over has to ask the rows. `MAX` because a rematch of the fixture in the
/// ledger's window should never resolve to an older date.
pub async fn sports_ledger_kick_off(pool: &SqlitePool, condition_id: &str) -> Option<DateTime<Utc>> {
    let s: Option<String> = sqlx::query_scalar::<_, Option<String>>(
        "SELECT MAX(commence) FROM sports_line_ledger WHERE condition_id = ?")
        .bind(condition_id)
        .fetch_one(pool).await
        .unwrap_or_else(|e| { error!("❌ DB sports ledger kick-off read failed: {}", e); None });
    s.as_deref().and_then(crate::raptors::sports_ledger::parse_time)
}

/// [B105] Realized P&L of the trades booked in `[from, to)`, real-money rows
/// (`ghost = false`) or simulated ones (`ghost = true`). Summed in `Decimal`
/// from the stored strings so cents do not drift through a float. `None` on a
/// read error, so the caller can tell "no loss" from "could not tell".
pub async fn realized_pnl_between(pool: &SqlitePool, from: DateTime<Utc>, to: DateTime<Utc>, ghost: bool) -> Option<Decimal> {
    let rows: Vec<Option<String>> = sqlx::query_scalar::<_, Option<String>>(
        "SELECT CAST(pnl AS TEXT) FROM trades WHERE ts >= ? AND ts < ? AND COALESCE(ghost, 0) = ? AND strategy != 'ExternalOrders'")
        .bind(from.to_rfc3339())
        .bind(to.to_rfc3339())
        .bind(ghost as i32)
        .fetch_all(pool).await
        .map_err(|e| error!("❌ DB realized P&L read failed: {}", e))
        .ok()?;
    Some(rows.iter().flatten().filter_map(|s| s.trim().parse::<Decimal>().ok()).sum())
}

/// The venue's own resolution for a token, as the sports ledger recorded it.
///
/// Settlement is the plan for every Bookline position, so this is the primary exit
/// and not a fallback. The ledger already captures results on close for every
/// matched game.
pub async fn sports_resolved_price(pool: &SqlitePool, token_id: &str) -> Option<f64> {
    sqlx::query_scalar("SELECT resolved_price FROM sports_line_results WHERE token_id = ?")
        .bind(token_id)
        .fetch_optional(pool).await.ok().flatten()
}

// ── Anchor ledger ────────────────────────────────────────────────────────────
//
// The Anchor viper's ledger (`vipers::anchor_impl`): one row per fill with the
// model's reading at the signal (fair, anchor, sigma, z, seconds to close,
// depth), which the trade list cannot hold, settled through the venue's
// resolver so the go/no-go statistics in the spike can be read from here. The
// trade itself is on the normal books: the venue sweep writes it for a real
// position, the viper's own sweep for a simulated one.
//
// Two lanes share the table. `entry` rows are the fills; `control` rows are the
// sides the model called EXPENSIVE by the same margin, recorded and settled
// identically but never bought or booked. The spike's go/no-go requires the
// control lane to lose while the entry lane wins, which is what separates a
// model with information from a market that drifts one way.

/// The lane a row belongs to.
pub const ANCHOR_LANE_ENTRY: &str = "entry";
pub const ANCHOR_LANE_CONTROL: &str = "control";
/// [E128] The pre-registered favored-side lane and its complement (the other
/// side of the same moment). Recorded, settled, never taken.
pub const ANCHOR_LANE_FAVORED: &str = "favored";
pub const ANCHOR_LANE_FAVORED_CTRL: &str = "favored_ctrl";
/// [E142] The model's reading once per market, whatever it says: no price, z,
/// edge or vol gate. Always the YES side at the YES mid, never a position.
pub const ANCHOR_LANE_SNAPSHOT: &str = "snapshot";
/// [E149] The entries the viper would have bought while `anchor_record_only` is
/// on: same rule, same ask, no order. Held to settlement, never a position.
pub const ANCHOR_LANE_PAPER: &str = "paper";

/// One Anchor ledger row (a fill or a control) that has not settled yet.
#[derive(Debug, Clone, PartialEq)]
pub struct AnchorShadow {
    pub id: i64,
    pub lane: String,
    /// `gboost_planb::market_key`: the condition id where the venue has one, the
    /// YES token elsewhere. What the one-row-per-side rule keys on.
    pub market_key: String,
    /// The venue's market handle for `resolve_leg`; empty on venues that key the
    /// resolver by token alone.
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    /// Best bid seen on the held side while open; `None` until one is seen.
    pub peak_bid: Option<f64>,
    /// The market's close, which is also its settlement boundary.
    pub close_s: i64,
    pub entry_price: f64,
    pub shares: f64,
    /// Taker fee per share at the entry price.
    pub entry_fee: f64,
    /// [E151] Bought by the favorite rule, which reads no model: such a row is
    /// written with a sigma of zero, which the model's rule cannot produce.
    pub favorite: bool,
    /// The squadron that opened it: the position map is keyed by squadron, and
    /// the sweep may run from another squadron on the same asset.
    pub squadron_id: String,
    /// Whether the fill was simulated. `None` on control rows and on rows from
    /// the shadow-only build, both of which were never positions.
    pub ghost: Option<bool>,
    /// RFC 3339, UTC: the floor for "already booked" lookups in the trade list.
    pub opened_at: String,
}

/// The lane's record on one asset.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AnchorLaneSummary {
    pub open: i64,
    /// Rows settled with a P&L; abandoned rows are not counted.
    pub closed: i64,
    pub wins: i64,
    pub net_usd: f64,
    /// `net_usd` over the contracts in the settled rows.
    pub net_per_contract: f64,
}

/// Open a simulated position. False if the write failed, in which case the
/// caller must not treat the entry as taken.
#[allow(clippy::too_many_arguments)]
pub async fn anchor_shadow_open(
    pool: &SqlitePool, asset: &str, lane: &str, squadron_id: &str, market_key: &str, condition_id: &str, token_id: &str,
    market: &str, side: &str, close_s: i64, entry_price: f64, shares: f64, entry_fee: f64,
    fair: f64, anchor_basis: f64, sigma: f64, z: f64, secs_left: i64, spot: f64, strike: f64, ask_depth: f64,
    // `Some(true)` for a simulated fill, `Some(false)` for a real one, `None` for
    // a row that was never a position (the control lane).
    ghost: Option<bool>,
    // Interquartile range of the basis samples behind the anchor, and the
    // oracle's range over the sample window, both in the oracle's units; `None`
    // when the viper could not measure them.
    basis_spread: Option<f64>,
    spot_range: Option<f64>,
    // [E108] The price raptor's 60- and 10-minute drift of the oracle at the
    // moment of entry, in the oracle's units (positive for a rise); `None` when
    // the raptor had no history yet. Recorded on both lanes so a trend rule can
    // be tested on the ledger instead of joined to exchange candles offline.
    drift_60m: Option<f64>,
    drift_10m: Option<f64>,
) -> bool {
    match sqlx::query(
        "INSERT INTO anchor_shadow
            (asset, lane, squadron_id, market_key, condition_id, token_id, market, side, close_s, opened_at,
             entry_price, shares, entry_fee, fair, anchor_basis, sigma, z, secs_left, spot, strike, ask_depth, ghost,
             basis_spread, spot_range, drift_60m, drift_10m)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .bind(asset).bind(lane).bind(squadron_id).bind(market_key).bind(condition_id).bind(token_id).bind(market).bind(side)
        .bind(close_s).bind(Utc::now().to_rfc3339())
        .bind(entry_price).bind(shares).bind(entry_fee).bind(fair).bind(anchor_basis).bind(sigma).bind(z)
        .bind(secs_left).bind(spot).bind(strike).bind(ask_depth).bind(ghost.map(|g| g as i32))
        .bind(basis_spread).bind(spot_range).bind(drift_60m).bind(drift_10m)
        .execute(pool).await
    {
        Ok(_) => true,
        Err(e) => { error!("❌ DB anchor shadow open failed: {}", e); false }
    }
}

/// [E142] One snapshot row: the model's YES fair beside the market's YES mid.
#[derive(Debug, Clone)]
pub struct AnchorSnapshot {
    pub asset: String,
    pub squadron_id: String,
    pub market_key: String,
    pub condition_id: String,
    pub yes_token: String,
    pub market: String,
    pub close_s: i64,
    pub mid_yes: f64,
    pub yes_ask: f64,
    pub no_ask: f64,
    pub fair_yes: f64,
    pub anchor_basis: f64,
    pub sigma: f64,
    pub z: f64,
    pub secs_left: i64,
    pub spot: f64,
    pub strike: f64,
    pub yes_ask_depth: f64,
    pub basis_spread: f64,
    pub spot_range: Option<f64>,
    pub drift_60m: Option<f64>,
    pub drift_10m: Option<f64>,
}

/// Write a snapshot row: one contract of YES at the mid, no fee, so the settled
/// `pnl` is simply outcome minus mid. The unique index keeps it to one row per
/// market whoever writes, so a repeat is ignored and is not a failure.
pub async fn anchor_snapshot_open(pool: &SqlitePool, s: &AnchorSnapshot) -> bool {
    match sqlx::query(
        "INSERT OR IGNORE INTO anchor_shadow
            (asset, lane, squadron_id, market_key, condition_id, token_id, market, side, close_s, opened_at,
             entry_price, shares, entry_fee, fair, anchor_basis, sigma, z, secs_left, spot, strike, ask_depth,
             basis_spread, spot_range, drift_60m, drift_10m, yes_ask, no_ask)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'YES', ?, ?, ?, 1.0, 0.0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .bind(&s.asset).bind(ANCHOR_LANE_SNAPSHOT).bind(&s.squadron_id).bind(&s.market_key).bind(&s.condition_id)
        .bind(&s.yes_token).bind(&s.market).bind(s.close_s).bind(Utc::now().to_rfc3339())
        .bind(s.mid_yes).bind(s.fair_yes).bind(s.anchor_basis).bind(s.sigma).bind(s.z).bind(s.secs_left)
        .bind(s.spot).bind(s.strike).bind(s.yes_ask_depth).bind(s.basis_spread).bind(s.spot_range)
        .bind(s.drift_60m).bind(s.drift_10m).bind(s.yes_ask).bind(s.no_ask)
        .execute(pool).await
    {
        Ok(_) => true,
        Err(e) => { error!("❌ DB anchor snapshot open failed: {}", e); false }
    }
}

/// Every simulated row still open on this asset, every lane. `None` when the
/// read failed: the caller keeps what it knew rather than treating a failed
/// read as an empty ledger.
pub async fn anchor_shadow_open_rows(pool: &SqlitePool, asset: &str) -> Option<Vec<AnchorShadow>> {
    let rows: Vec<(i64, String, String, String, String, String, String, i64, f64, f64, f64, String, Option<i32>, String, Option<f64>, bool)> = sqlx::query_as(
        "SELECT id, lane, market_key, condition_id, token_id, market, side, close_s, entry_price, shares, entry_fee,
                squadron_id, ghost, opened_at, peak_bid, sigma = 0
           FROM anchor_shadow
          WHERE asset = ? AND closed_at IS NULL
          ORDER BY id")
        .bind(asset)
        .fetch_all(pool).await
        .map_err(|e| error!("❌ DB anchor shadow read failed: {}", e)).ok()?;
    Some(rows.into_iter().map(|r| AnchorShadow {
        id: r.0, lane: r.1, market_key: r.2, condition_id: r.3, token_id: r.4, market: r.5, side: r.6,
        close_s: r.7, entry_price: r.8, shares: r.9, entry_fee: r.10, squadron_id: r.11, ghost: r.12.map(|g| g != 0),
        opened_at: r.13, peak_bid: r.14, favorite: r.15,
    }).collect())
}

/// Has a settlement already been booked to the trade list for this Anchor fill?
/// One buy per side per hourly market is the viper's own rule, so (market, side)
/// identifies the position within an hour; `since` (the ledger row's own
/// `opened_at`) keeps an earlier hour's settlement from answering, because a
/// venue's market name need not carry the hour (Kalshi's carries the date and
/// the strike), and the simulated flag keeps a ghost booking from answering for
/// a real one and vice versa. `Err` when the read failed: the caller defers
/// rather than booking on a guess.
pub async fn anchor_settlement_booked(
    pool: &SqlitePool, strategy: &str, market: &str, side: &str, ghost: bool, since: &str,
) -> Result<bool, sqlx::Error> {
    let found: Option<(i64,)> = sqlx::query_as(
        "SELECT 1 FROM trades
          WHERE strategy = ? AND market = ? AND side = ? AND COALESCE(ghost, 0) = ?
            AND reason LIKE 'Settlement (%' AND ts >= ?
          LIMIT 1")
        .bind(strategy).bind(market).bind(side).bind(ghost as i32).bind(since)
        .fetch_optional(pool).await?;
    Ok(found.is_some())
}

/// Exits booked against an Anchor holding since it opened: every trade on the
/// trade list for this strategy, market and side that is not a settlement (the
/// viper's own take-profit, a Close Now, a stand-down flatten). The trade list
/// carries no token, so a holding is identified as the settlement check
/// identifies it: one buy per side per hour. `None` when nothing was sold.
#[derive(Debug, Clone, PartialEq)]
pub struct AnchorExits {
    pub shares: f64,
    pub pnl: f64,
    /// Share-weighted average exit price.
    pub avg_price: f64,
    pub reason: String,
}

pub async fn anchor_exits_since(
    pool: &SqlitePool, strategy: &str, market: &str, side: &str, since: &str,
) -> Result<Option<AnchorExits>, sqlx::Error> {
    let rows: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT shares, pnl, exit_price, reason FROM trades
          WHERE strategy = ? AND market = ? AND side = ?
            AND reason NOT LIKE 'Settlement%' AND ts >= ?
          ORDER BY id")
        .bind(strategy).bind(market).bind(side).bind(since)
        .fetch_all(pool).await?;
    let p = |s: &str| s.parse::<f64>().unwrap_or(0.0);
    let (mut shares, mut pnl, mut notional, mut reason) = (0.0, 0.0, 0.0, String::new());
    for (s, pl, px, r) in rows {
        shares += p(&s);
        pnl += p(&pl);
        notional += p(&px) * p(&s);
        reason = r;
    }
    if shares <= 0.0 { return Ok(None); }
    Ok(Some(AnchorExits { shares, pnl, avg_price: notional / shares, reason }))
}

/// Raise a held row's best bid. Only ever raises it, so a late or reordered
/// write cannot lower the record.
pub async fn anchor_shadow_peak(pool: &SqlitePool, id: i64, bid: f64, secs_left: i64) -> bool {
    match sqlx::query(
        "UPDATE anchor_shadow SET peak_bid = ?, peak_secs_left = ?
          WHERE id = ? AND closed_at IS NULL AND (peak_bid IS NULL OR peak_bid < ?)")
        .bind(bid).bind(secs_left).bind(id).bind(bid)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB anchor shadow peak failed: {}", e); false }
    }
}

/// Whether `lane` already holds `side` of this market. One row per side per hour
/// per lane is the rule; the other side stays free.
pub async fn anchor_shadow_holds(pool: &SqlitePool, asset: &str, lane: &str, market_key: &str, side: &str) -> bool {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM anchor_shadow
          WHERE asset = ? AND lane = ? AND market_key = ? AND side = ? AND closed_at IS NULL")
        .bind(asset).bind(lane).bind(market_key).bind(side)
        .fetch_one(pool).await.unwrap_or(0);
    n > 0
}

/// Notional the entry lane has at risk on this asset: Σ entry price × shares of
/// its open rows. What the exposure cap is measured against; the control lane
/// is never at risk.
pub async fn anchor_shadow_open_notional(pool: &SqlitePool, asset: &str) -> f64 {
    sqlx::query_scalar::<_, Option<f64>>(
        "SELECT SUM(entry_price * shares) FROM anchor_shadow WHERE asset = ? AND lane = ? AND closed_at IS NULL")
        .bind(asset).bind(ANCHOR_LANE_ENTRY)
        .fetch_one(pool).await.ok().flatten().unwrap_or(0.0)
}

/// Settle a simulated position at the venue's final price, recording the total
/// P&L in dollars (settlement pays no exit fee; the entry fee is netted).
pub async fn anchor_shadow_close(pool: &SqlitePool, id: i64, exit_price: f64, reason: &str, pnl: f64) -> bool {
    match sqlx::query(
        "UPDATE anchor_shadow
            SET closed_at = ?, exit_price = ?, exit_reason = ?, pnl = ?
          WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(exit_price).bind(reason).bind(pnl).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB anchor shadow close failed: {}", e); false }
    }
}

/// Close a simulated position that never resolved, recording NO P&L: a market
/// the venue never settles is a trade with no outcome, not a bad one.
pub async fn anchor_shadow_abandon(pool: &SqlitePool, id: i64, reason: &str) -> bool {
    match sqlx::query(
        "UPDATE anchor_shadow
            SET closed_at = ?, exit_reason = ?
          WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(reason).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB anchor shadow abandon failed: {}", e); false }
    }
}

// ── [E137 S] Convergence shadow ledger ──────────────────────────────────────

/// One would-be Convergence entry, as recorded.
#[derive(Debug, Clone, Serialize)]
pub struct ConvergenceShadowRow {
    pub asset: String,
    pub lane: String,
    pub squadron_id: String,
    pub condition_id: String,
    pub token_id: String,
    pub comp_token_id: String,
    pub market: String,
    pub side: String,
    pub close_s: i64,
    pub secs_left: i64,
    pub entry_ask: f64,
    pub comp_ask: f64,
    pub entry_bid: f64,
    pub contracts: f64,
    pub entry_fee: f64,
    pub comp_fee: f64,
    pub spot: f64,
    pub strike: f64,
    pub signals: String,
}

/// An open ledger row, as the settlement sweep needs it.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ConvergenceShadowOpen {
    pub id: i64,
    pub lane: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub close_s: i64,
    pub entry_ask: f64,
    pub comp_ask: f64,
    pub contracts: f64,
    pub entry_fee: f64,
    pub comp_fee: f64,
}

/// Record a would-be entry. `Ok(true)` when written, `Ok(false)` when this
/// lane already has a row for this close (the unique index), `Err` on a failed
/// write, after which the caller may try again on a later tick.
pub async fn convergence_shadow_open(pool: &SqlitePool, r: &ConvergenceShadowRow) -> Result<bool> {
    let res = sqlx::query(
        "INSERT OR IGNORE INTO convergence_shadow
            (asset, lane, squadron_id, condition_id, token_id, comp_token_id, market, side, close_s, opened_at,
             secs_left, entry_ask, comp_ask, entry_bid, contracts, entry_fee, comp_fee, spot, strike, signals)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .bind(&r.asset).bind(&r.lane).bind(&r.squadron_id).bind(&r.condition_id).bind(&r.token_id)
        .bind(&r.comp_token_id).bind(&r.market).bind(&r.side).bind(r.close_s).bind(Utc::now().to_rfc3339())
        .bind(r.secs_left).bind(r.entry_ask).bind(r.comp_ask).bind(r.entry_bid).bind(r.contracts)
        .bind(r.entry_fee).bind(r.comp_fee).bind(r.spot).bind(r.strike).bind(&r.signals)
        .execute(pool).await?;
    Ok(res.rows_affected() > 0)
}

/// The (lane, close_s) pairs already recorded at or after `since_close_s`, so
/// a restarted engine does not try to write them again. `None` on a failed read.
pub async fn convergence_shadow_recorded(pool: &SqlitePool, asset: &str, since_close_s: i64) -> Option<Vec<(String, i64)>> {
    sqlx::query_as::<_, (String, i64)>(
        "SELECT lane, close_s FROM convergence_shadow WHERE asset = ? AND close_s >= ?")
        .bind(asset).bind(since_close_s)
        .fetch_all(pool).await
        .map_err(|e| warn!("⚠️ DB convergence shadow read failed: {}", e)).ok()
}

/// Rows still unscored whose market has closed. `None` on a failed read.
pub async fn convergence_shadow_due(pool: &SqlitePool, asset: &str, now_s: i64) -> Option<Vec<ConvergenceShadowOpen>> {
    sqlx::query_as::<_, ConvergenceShadowOpen>(
        "SELECT id, lane, condition_id, token_id, market, side, close_s, entry_ask, comp_ask, contracts, entry_fee, comp_fee
           FROM convergence_shadow
          WHERE asset = ? AND closed_at IS NULL AND close_s <= ?
          ORDER BY close_s LIMIT 64")
        .bind(asset).bind(now_s)
        .fetch_all(pool).await
        .map_err(|e| warn!("⚠️ DB convergence shadow due read failed: {}", e)).ok()
}

/// Rows still open whose market has not closed, for bid tracking. `None` on a
/// failed read.
pub async fn convergence_shadow_live(pool: &SqlitePool, asset: &str, now_s: i64) -> Option<Vec<ConvergenceShadowOpen>> {
    sqlx::query_as::<_, ConvergenceShadowOpen>(
        "SELECT id, lane, condition_id, token_id, market, side, close_s, entry_ask, comp_ask, contracts, entry_fee, comp_fee
           FROM convergence_shadow
          WHERE asset = ? AND closed_at IS NULL AND close_s > ?")
        .bind(asset).bind(now_s)
        .fetch_all(pool).await
        .map_err(|e| warn!("⚠️ DB convergence shadow live read failed: {}", e)).ok()
}

/// Score a row at the venue's resolution price. Peak/trough are the extremes of
/// the entry side's bid seen while the row was open (`None` when the engine saw
/// no bid for it, e.g. after a restart or a squadron hop).
#[allow(clippy::too_many_arguments)]
pub async fn convergence_shadow_settle(
    pool: &SqlitePool, id: i64, settle_px: f64, pnl_hold: f64, comp_pnl_hold: f64,
    peak: Option<(f64, String)>, trough: Option<(f64, String)>,
) -> bool {
    let (pk, pk_at) = peak.map_or((None, None), |(p, t)| (Some(p), Some(t)));
    let (tr, tr_at) = trough.map_or((None, None), |(p, t)| (Some(p), Some(t)));
    match sqlx::query(
        "UPDATE convergence_shadow
            SET closed_at = ?, settle_px = ?, pnl_hold = ?, comp_pnl_hold = ?, exit_reason = 'settled',
                peak_bid = ?, peak_at = ?, trough_bid = ?, trough_at = ?
          WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(settle_px).bind(pnl_hold).bind(comp_pnl_hold)
        .bind(pk).bind(pk_at).bind(tr).bind(tr_at).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB convergence shadow settle failed: {}", e); false }
    }
}

/// Close a row the venue never resolved, with no P&L (no outcome, not a loss).
pub async fn convergence_shadow_abandon(pool: &SqlitePool, id: i64, reason: &str) -> bool {
    match sqlx::query(
        "UPDATE convergence_shadow SET closed_at = ?, exit_reason = ? WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(reason).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB convergence shadow abandon failed: {}", e); false }
    }
}

/// One lane/side cell of the shadow ledger's record.
#[derive(Debug, Clone, Serialize, Default)]
pub struct ConvergenceShadowCell {
    pub lane: String,
    pub side: String,
    pub open: i64,
    pub settled: i64,
    pub wins: i64,
    pub contracts: f64,
    pub net_usd: f64,
    pub net_per_contract: f64,
    pub comp_net_usd: f64,
    pub comp_net_per_contract: f64,
    /// Day-clustered standard error of the per-contract net (rows grouped by
    /// the UTC day of the close), 0 with fewer than two days.
    pub se_per_contract: f64,
    pub abandoned: i64,
}

/// The ledger's record on one asset, per lane and side, over closes at or
/// after `since_close_s`.
pub async fn convergence_shadow_summary(pool: &SqlitePool, asset: &str, since_close_s: i64) -> Result<Vec<ConvergenceShadowCell>> {
    let rows: Vec<(String, String, i64, Option<String>, Option<f64>, f64, Option<f64>, Option<f64>, Option<String>)> = sqlx::query_as(
        "SELECT lane, side, close_s, closed_at, settle_px, contracts, pnl_hold, comp_pnl_hold, exit_reason
           FROM convergence_shadow WHERE asset = ? AND close_s >= ?")
        .bind(asset).bind(since_close_s)
        .fetch_all(pool).await?;
    let mut cells: std::collections::BTreeMap<(String, String), (ConvergenceShadowCell, std::collections::BTreeMap<i64, (f64, f64)>)> = Default::default();
    for (lane, side, close_s, closed_at, settle_px, contracts, pnl, comp, reason) in rows {
        for key in [(lane.clone(), side.clone()), (lane.clone(), "all".to_string())] {
            let (c, days) = cells.entry(key.clone()).or_insert_with(|| (ConvergenceShadowCell { lane: key.0.clone(), side: key.1.clone(), ..Default::default() }, Default::default()));
            match (closed_at.as_ref(), pnl) {
                (None, _) => c.open += 1,
                (Some(_), Some(p)) => {
                    c.settled += 1;
                    if settle_px.unwrap_or(0.0) >= 0.999 { c.wins += 1; }
                    c.contracts += contracts;
                    c.net_usd += p;
                    c.comp_net_usd += comp.unwrap_or(0.0);
                    let d = days.entry(close_s.div_euclid(86_400)).or_default();
                    d.0 += p; d.1 += contracts;
                }
                (Some(_), None) => { if reason.is_some() { c.abandoned += 1; } }
            }
        }
    }
    Ok(cells.into_values().map(|(mut c, days)| {
        if c.contracts > 0.0 {
            c.net_per_contract = c.net_usd / c.contracts;
            c.comp_net_per_contract = c.comp_net_usd / c.contracts;
        }
        // Ratio estimator, clustered by day: SE of sum(pnl)/sum(contracts).
        let g = days.len() as f64;
        if g >= 2.0 && c.contracts > 0.0 {
            let m = c.net_per_contract;
            let ss: f64 = days.values().map(|(p, n)| { let e = p - m * n; e * e }).sum();
            c.se_per_contract = (g / (g - 1.0) * ss).sqrt() / c.contracts;
        }
        c
    }).collect())
}

/// One lane's record on one asset, from its settled rows.
pub async fn anchor_shadow_summary(pool: &SqlitePool, asset: &str, lane: &str) -> AnchorLaneSummary {
    anchor_rule_summary(pool, asset, lane, false).await
}

/// [E151] The same for one entry rule: the favorite's rows (`AnchorShadow::favorite`)
/// or the model's, which are every other row.
pub async fn anchor_rule_summary(pool: &SqlitePool, asset: &str, lane: &str, favorite: bool) -> AnchorLaneSummary {
    let row: Option<(i64, i64, i64, Option<f64>, Option<f64>)> = sqlx::query_as(
        "SELECT
            COALESCE(SUM(CASE WHEN closed_at IS NULL THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN pnl IS NOT NULL THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END), 0),
            SUM(CASE WHEN pnl IS NOT NULL THEN pnl END),
            SUM(CASE WHEN pnl IS NOT NULL THEN shares END)
           FROM anchor_shadow WHERE asset = ? AND lane = ? AND (sigma = 0) = ?")
        .bind(asset).bind(lane).bind(favorite)
        .fetch_optional(pool).await
        .unwrap_or_else(|e| { error!("❌ DB anchor lane summary failed: {}", e); None });
    let Some((open, closed, wins, net, shares)) = row else { return AnchorLaneSummary::default() };
    let net_usd = net.unwrap_or(0.0);
    let shares = shares.unwrap_or(0.0);
    AnchorLaneSummary {
        open, closed, wins, net_usd,
        net_per_contract: if shares > 0.0 { net_usd / shares } else { 0.0 },
    }
}

// ── GBoost shadow lane ───────────────────────────────────────────────────────
//
// The shadow lane's own ledger, separate from `trades` on purpose. Every number
// in it comes from the plan's f64 arithmetic and none of it ever reaches a
// venue, so it is stored as REAL rather than the money ledger's TEXT decimals;
// treating simulated research output as money invites it being read as money.
// `trades` still gets a ghost row for each closed shadow trade, which is what
// the operator sees in the trade list — this table is what the promotion
// decision is computed from, and it is scoped to the model version so a retrain
// cannot inherit the previous model's record.

/// One simulated GBoost entry that has not exited yet.
#[derive(Debug, Clone)]
pub struct ShadowTrade {
    pub id: i64,
    /// The model that took this entry. The sweep closes every open row whatever
    /// the serving model is now, but the record stays scoped to one version.
    pub model_version: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    /// Hourly window open, which is also the market's settlement boundary.
    pub window_start: i64,
    pub entry_price: f64,
    pub shares: f64,
    /// Where the plan's take-profit rests, and where its stop triggers.
    pub tp_price: f64,
    pub stop_price: f64,
    /// Entry fee per share, charged at entry the way the plan charges it.
    pub entry_fee: f64,
}

/// One closed shadow row for the record: `(window_start, ret, entry_price, p, mid, side)`;
/// `side` is the stored label ("YES" or "NO" on every venue) the side entry margin reads ([E120]).
pub type ShadowReturnRow = (i64, f64, f64, f64, Option<f64>, String);

/// Open a simulated position. Returns false if the write failed, in which case
/// the caller must not treat the entry as taken.
#[allow(clippy::too_many_arguments)]
pub async fn gboost_shadow_open(
    pool: &SqlitePool, asset: &str, model_version: &str, condition_id: &str, token_id: &str,
    market: &str, side: &str, window_start: i64, entry_price: f64, shares: f64,
    tp_price: f64, stop_price: f64, entry_fee: f64, p: f64, break_even: f64, mid: f64,
) -> bool {
    match sqlx::query(
        "INSERT INTO gboost_shadow_trades
            (asset, model_version, condition_id, token_id, market, side, window_start, opened_at,
             entry_price, shares, tp_price, stop_price, entry_fee, p, break_even, mid)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        .bind(asset).bind(model_version).bind(condition_id).bind(token_id).bind(market).bind(side)
        .bind(window_start).bind(Utc::now().to_rfc3339())
        .bind(entry_price).bind(shares).bind(tp_price).bind(stop_price).bind(entry_fee)
        .bind(p).bind(break_even).bind(mid)
        .execute(pool).await
    {
        Ok(_) => true,
        Err(e) => { error!("❌ DB gboost shadow open failed: {}", e); false }
    }
}

/// Every simulated position still open for this model on this asset.
///
/// Scoped to the serving model version, so a retrain both starts a fresh record
/// AND abandons the previous model's open positions rather than closing them
/// under a model that did not take them.
pub async fn gboost_shadow_open_trades(pool: &SqlitePool, asset: &str) -> Vec<ShadowTrade> {
    let rows: Vec<(i64, String, String, String, String, String, i64, f64, f64, f64, f64, f64)> = sqlx::query_as(
        "SELECT id, model_version, condition_id, token_id, market, side, window_start, entry_price, shares,
                tp_price, stop_price, entry_fee
           FROM gboost_shadow_trades
          WHERE asset = ? AND closed_at IS NULL
          ORDER BY id")
        .bind(asset)
        .fetch_all(pool).await
        .unwrap_or_else(|e| { error!("❌ DB gboost shadow read failed: {}", e); Vec::new() });
    rows.into_iter().map(|r| ShadowTrade {
        id: r.0, model_version: r.1, condition_id: r.2, token_id: r.3, market: r.4, side: r.5,
        window_start: r.6, entry_price: r.7, shares: r.8, tp_price: r.9, stop_price: r.10, entry_fee: r.11,
    }).collect()
}

/// Close a simulated position that never resolved, recording NO return.
///
/// A market the venue never settles is not a trade with a bad outcome, it is a
/// trade with no outcome, and inventing a number for it would put fiction into
/// the evidence that releases real money. The row is closed so the lane stops
/// probing it and the market is free again; `gboost_shadow_returns` skips it,
/// because it requires a return to be present.
pub async fn gboost_shadow_abandon(pool: &SqlitePool, id: i64, reason: &str) -> bool {
    match sqlx::query(
        "UPDATE gboost_shadow_trades
            SET closed_at = ?, exit_reason = ?
          WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(reason).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB gboost shadow abandon failed: {}", e); false }
    }
}

/// Whether a simulated position is already open on this market, on either side.
///
/// The live path asks the position map the same question; the shadow lane is not
/// in the map, so it has to ask here or it would re-enter every minute. NOT
/// scoped to the model version: an open position on this market is an open
/// position whoever took it, and a retrain mid-market must not let the new model
/// stack a second simulated position on top of the old one's.
pub async fn gboost_shadow_holds(pool: &SqlitePool, asset: &str, condition_id: &str) -> bool {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM gboost_shadow_trades
          WHERE asset = ? AND condition_id = ? AND closed_at IS NULL")
        .bind(asset).bind(condition_id)
        .fetch_one(pool).await.unwrap_or(0);
    n > 0
}

/// Close a simulated position at `exit_price`, recording the plan's net return
/// per unit staked.
pub async fn gboost_shadow_close(pool: &SqlitePool, id: i64, exit_price: f64, reason: &str, ret: f64) -> bool {
    match sqlx::query(
        "UPDATE gboost_shadow_trades
            SET closed_at = ?, exit_price = ?, exit_reason = ?, ret = ?
          WHERE id = ? AND closed_at IS NULL")
        .bind(Utc::now().to_rfc3339()).bind(exit_price).bind(reason).bind(ret).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB gboost shadow close failed: {}", e); false }
    }
}

/// The closed shadow record for one model, as `(hourly window, return)` pairs.
///
/// The window is carried because the promotion bar's confidence interval is a
/// MARKET bootstrap: two entries on the same hourly market are one market's
/// worth of evidence, not two, and resampling rows instead of markets would
/// understate the interval exactly where the record is thinnest.
///
/// Each row is `(window_start, ret, entry_price, p, mid, side)`. The ask, the calibrated
/// probability, the scored mid and the side ride along so the viper can re-score the row
/// against the entry rule in force when it reads the record (`rows_under_rule`);
/// `mid` is `None` on rows written before [B108].
pub async fn gboost_shadow_returns(pool: &SqlitePool, asset: &str, model_version: &str) -> Vec<ShadowReturnRow> {
    sqlx::query_as(
        "SELECT window_start, ret, entry_price, p, mid, side FROM gboost_shadow_trades
          WHERE asset = ? AND model_version = ? AND closed_at IS NOT NULL AND ret IS NOT NULL
          ORDER BY id")
        .bind(asset).bind(model_version)
        .fetch_all(pool).await
        .unwrap_or_else(|e| { error!("❌ DB gboost shadow returns read failed: {}", e); Vec::new() })
}

// ─── FairValue stop counterfactual ───────────────────────────────────────────
//
// The question the table answers: for every position FairValue's percentage
// stop closed, what would holding those shares to settlement have returned?
// The live stop keeps running and keeps closing positions; nothing here acts.
//
// A row is opened when a stop FILL is booked (`fairvalue_stop_shadow_open`),
// then followed by the viper's sweep for as long as the market is quoted —
// min and max bid after the stop, whether the bid ever reached the
// catastrophic floor (`floor_hit_*`), whether the viper re-entered the token
// live — and scored once the venue resolves the market:
//
// * `hold_pnl`       — pure hold to settlement, no stop of any kind:
//                      `(settle − entry) × shares − entry_fee`. Settlement
//                      pays no exit fee.
// * `hold_floor_pnl` — hold with the catastrophic floor still armed, which is
//                      the posture the sports lane runs: if the bid reached
//                      the floor after the stop, a taker exit at that bid
//                      (fee charged); else `hold_pnl`. For a live catastrophic
//                      stop this equals `stop_pnl` by construction — the floor
//                      IS what fired.
//
// `status` is `open` while the sweep follows it, `scored` once settlement is
// in, `unresolved` when the venue never priced it inside the deferral bound
// (the row is then closed with no counterfactual, like a GBoost shadow trade
// written off unscored — a guess is worse than a gap).

/// The slice a stop fill booked, as the viper hands it to the ledger.
#[derive(Debug, Clone)]
pub struct FairValueStopShadowOpen {
    pub asset: String,
    pub squadron_id: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub opened_at: DateTime<Utc>,
    pub stopped_at: DateTime<Utc>,
    pub close_time: Option<DateTime<Utc>>,
    pub entry_price: f64,
    pub shares: f64,
    pub entry_fee: f64,
    /// `percentage` or `catastrophic`.
    pub stop_kind: String,
    pub stop_exit_price: f64,
    pub stop_exit_fee: f64,
    pub stop_pnl: f64,
    pub stop_pct: f64,
    pub floor_price: f64,
    pub fair_at_stop: Option<f64>,
    pub bid_marked_at_stop: f64,
}

/// One stop-counterfactual row, every column, for the sweep and the API.
#[derive(Debug, Clone, Serialize)]
pub struct FairValueStopShadowRow {
    pub id: i64,
    pub asset: String,
    pub squadron_id: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub opened_at: String,
    pub stopped_at: String,
    pub close_time: Option<String>,
    pub entry_price: f64,
    pub shares: f64,
    pub entry_fee: f64,
    pub stop_kind: String,
    pub stop_exit_price: f64,
    pub stop_exit_fee: f64,
    pub stop_pnl: f64,
    pub stop_pct: f64,
    pub floor_price: f64,
    pub fair_at_stop: Option<f64>,
    pub bid_marked_at_stop: f64,
    pub min_bid_after: Option<f64>,
    pub max_bid_after: Option<f64>,
    pub last_bid_at: Option<String>,
    pub floor_hit_at: Option<String>,
    pub floor_hit_bid: Option<f64>,
    pub live_reentered: bool,
    pub settle_price: Option<f64>,
    pub settle_source: Option<String>,
    pub hold_pnl: Option<f64>,
    pub hold_floor_pnl: Option<f64>,
    pub status: String,
    pub closed_at: Option<String>,
}

const FAIRVALUE_STOP_SHADOW_COLUMNS: &str =
    "id, asset, squadron_id, condition_id, token_id, market, side, opened_at, stopped_at, close_time,
     entry_price, shares, entry_fee, stop_kind, stop_exit_price, stop_exit_fee, stop_pnl, stop_pct,
     floor_price, fair_at_stop, bid_marked_at_stop, min_bid_after, max_bid_after, last_bid_at,
     floor_hit_at, floor_hit_bid, live_reentered, settle_price, settle_source, hold_pnl,
     hold_floor_pnl, status, closed_at";

fn fairvalue_stop_shadow_row(r: &sqlx::sqlite::SqliteRow) -> FairValueStopShadowRow {
    FairValueStopShadowRow {
        id: r.get("id"), asset: r.get("asset"), squadron_id: r.get("squadron_id"),
        condition_id: r.get("condition_id"), token_id: r.get("token_id"), market: r.get("market"),
        side: r.get("side"), opened_at: r.get("opened_at"), stopped_at: r.get("stopped_at"),
        close_time: r.get("close_time"), entry_price: r.get("entry_price"), shares: r.get("shares"),
        entry_fee: r.get("entry_fee"), stop_kind: r.get("stop_kind"), stop_exit_price: r.get("stop_exit_price"),
        stop_exit_fee: r.get("stop_exit_fee"), stop_pnl: r.get("stop_pnl"), stop_pct: r.get("stop_pct"),
        floor_price: r.get("floor_price"), fair_at_stop: r.get("fair_at_stop"),
        bid_marked_at_stop: r.get("bid_marked_at_stop"), min_bid_after: r.get("min_bid_after"),
        max_bid_after: r.get("max_bid_after"), last_bid_at: r.get("last_bid_at"),
        floor_hit_at: r.get("floor_hit_at"), floor_hit_bid: r.get("floor_hit_bid"),
        live_reentered: r.get::<i64, _>("live_reentered") != 0, settle_price: r.get("settle_price"),
        settle_source: r.get("settle_source"), hold_pnl: r.get("hold_pnl"),
        hold_floor_pnl: r.get("hold_floor_pnl"), status: r.get("status"), closed_at: r.get("closed_at"),
    }
}

/// Open a counterfactual row for one booked stop fill. Returns the row id, or
/// `None` when the write failed — in which case nothing is recorded and the
/// caller has nothing to follow.
pub async fn fairvalue_stop_shadow_open(pool: &SqlitePool, o: &FairValueStopShadowOpen) -> Option<i64> {
    match sqlx::query(
        "INSERT INTO fairvalue_stop_shadow
            (asset, squadron_id, condition_id, token_id, market, side, opened_at, stopped_at, close_time,
             entry_price, shares, entry_fee, stop_kind, stop_exit_price, stop_exit_fee, stop_pnl, stop_pct,
             floor_price, fair_at_stop, bid_marked_at_stop, status)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open')")
        .bind(&o.asset).bind(&o.squadron_id).bind(&o.condition_id).bind(&o.token_id).bind(&o.market).bind(&o.side)
        .bind(o.opened_at.to_rfc3339()).bind(o.stopped_at.to_rfc3339()).bind(o.close_time.map(|t| t.to_rfc3339()))
        .bind(o.entry_price).bind(o.shares).bind(o.entry_fee).bind(&o.stop_kind)
        .bind(o.stop_exit_price).bind(o.stop_exit_fee).bind(o.stop_pnl).bind(o.stop_pct)
        .bind(o.floor_price).bind(o.fair_at_stop).bind(o.bid_marked_at_stop)
        .execute(pool).await
    {
        Ok(r) => Some(r.last_insert_rowid()),
        Err(e) => { error!("❌ DB fairvalue stop shadow open failed: {}", e); None }
    }
}

/// Every row the sweep still has to follow for this asset, oldest first.
pub async fn fairvalue_stop_shadow_open_rows(pool: &SqlitePool, asset: &str) -> Vec<FairValueStopShadowRow> {
    sqlx::query(&format!(
        "SELECT {FAIRVALUE_STOP_SHADOW_COLUMNS} FROM fairvalue_stop_shadow
          WHERE asset = ? AND status = 'open' ORDER BY id"))
        .bind(asset)
        .fetch_all(pool).await
        .map(|rows| rows.iter().map(fairvalue_stop_shadow_row).collect())
        .unwrap_or_else(|e| { error!("❌ DB fairvalue stop shadow read failed: {}", e); Vec::new() })
}

/// Record what the sweep observed of the token's book since the stop. The
/// floor fields are written once, the first time the bid reaches the floor,
/// and never overwritten; the others track the whole observed path.
#[allow(clippy::too_many_arguments)]
pub async fn fairvalue_stop_shadow_path(
    pool: &SqlitePool, id: i64,
    min_bid: Option<f64>, max_bid: Option<f64>, last_bid_at: Option<DateTime<Utc>>,
    floor_hit: Option<(DateTime<Utc>, f64)>, live_reentered: bool,
) -> bool {
    match sqlx::query(
        "UPDATE fairvalue_stop_shadow
            SET min_bid_after = ?, max_bid_after = ?, last_bid_at = ?,
                floor_hit_at  = COALESCE(floor_hit_at, ?),
                floor_hit_bid = COALESCE(floor_hit_bid, ?),
                live_reentered = CASE WHEN ? THEN 1 ELSE live_reentered END
          WHERE id = ? AND status = 'open'")
        .bind(min_bid).bind(max_bid).bind(last_bid_at.map(|t| t.to_rfc3339()))
        .bind(floor_hit.map(|(t, _)| t.to_rfc3339())).bind(floor_hit.map(|(_, b)| b))
        .bind(live_reentered).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB fairvalue stop shadow path update failed: {}", e); false }
    }
}

/// Score a row against the venue's resolution and close it.
pub async fn fairvalue_stop_shadow_score(
    pool: &SqlitePool, id: i64, settle_price: f64, settle_source: &str, hold_pnl: f64, hold_floor_pnl: f64,
) -> bool {
    match sqlx::query(
        "UPDATE fairvalue_stop_shadow
            SET settle_price = ?, settle_source = ?, hold_pnl = ?, hold_floor_pnl = ?,
                status = 'scored', closed_at = ?
          WHERE id = ? AND status = 'open'")
        .bind(settle_price).bind(settle_source).bind(hold_pnl).bind(hold_floor_pnl)
        .bind(Utc::now().to_rfc3339()).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB fairvalue stop shadow score failed: {}", e); false }
    }
}

/// Close a row the venue never resolved, recording no counterfactual.
pub async fn fairvalue_stop_shadow_abandon(pool: &SqlitePool, id: i64) -> bool {
    match sqlx::query(
        "UPDATE fairvalue_stop_shadow
            SET status = 'unresolved', settle_source = 'unresolved', closed_at = ?
          WHERE id = ? AND status = 'open'")
        .bind(Utc::now().to_rfc3339()).bind(id)
        .execute(pool).await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB fairvalue stop shadow abandon failed: {}", e); false }
    }
}

/// The most recent rows for this asset, newest first, for the API.
pub async fn fairvalue_stop_shadow_rows(pool: &SqlitePool, asset: &str, limit: i64) -> Vec<FairValueStopShadowRow> {
    sqlx::query(&format!(
        "SELECT {FAIRVALUE_STOP_SHADOW_COLUMNS} FROM fairvalue_stop_shadow
          WHERE asset = ? ORDER BY id DESC LIMIT ?"))
        .bind(asset).bind(limit)
        .fetch_all(pool).await
        .map(|rows| rows.iter().map(fairvalue_stop_shadow_row).collect())
        .unwrap_or_else(|e| { error!("❌ DB fairvalue stop shadow list failed: {}", e); Vec::new() })
}

/// The record so far, over SCORED rows only — a row that is still open or was
/// never resolved has no counterfactual and must not dilute the sums.
#[derive(Debug, Clone, Default, Serialize)]
pub struct FairValueStopShadowSummary {
    pub asset: String,
    /// Rows in each state.
    pub open: i64,
    pub scored: i64,
    pub unresolved: i64,
    /// Scored rows where the live stop was the catastrophic floor.
    pub scored_catastrophic: i64,
    /// Scored rows whose token settled at $1 / at $0 / at $0.50.
    pub settled_won: i64,
    pub settled_lost: i64,
    pub settled_tied: i64,
    /// Scored rows where the bid reached the catastrophic floor after a percentage stop.
    pub floor_hits: i64,
    /// Scored rows where FairValue re-entered the same token live after the stop.
    pub reentered: i64,
    /// Sums over scored rows, in dollars.
    pub stop_pnl_sum: f64,
    pub hold_pnl_sum: f64,
    pub hold_floor_pnl_sum: f64,
    pub stop_exit_fee_sum: f64,
}

pub async fn fairvalue_stop_shadow_summary(pool: &SqlitePool, asset: &str) -> FairValueStopShadowSummary {
    type Row = (i64, i64, i64, i64, i64, i64, i64, i64, i64, Option<f64>, Option<f64>, Option<f64>, Option<f64>);
    let row: Option<Row> = sqlx::query_as(
        "SELECT COUNT(CASE WHEN status = 'open' THEN 1 END),
                COUNT(CASE WHEN status = 'scored' THEN 1 END),
                COUNT(CASE WHEN status = 'unresolved' THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND stop_kind = 'catastrophic' THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND settle_price > 0.5 THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND settle_price < 0.5 THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND settle_price = 0.5 THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND stop_kind = 'percentage' AND floor_hit_at IS NOT NULL THEN 1 END),
                COUNT(CASE WHEN status = 'scored' AND live_reentered <> 0 THEN 1 END),
                SUM(CASE WHEN status = 'scored' THEN stop_pnl END),
                SUM(CASE WHEN status = 'scored' THEN hold_pnl END),
                SUM(CASE WHEN status = 'scored' THEN hold_floor_pnl END),
                SUM(CASE WHEN status = 'scored' THEN stop_exit_fee END)
           FROM fairvalue_stop_shadow WHERE asset = ?")
        .bind(asset)
        .fetch_optional(pool).await
        .unwrap_or_else(|e| { error!("❌ DB fairvalue stop shadow summary failed: {}", e); None });
    let Some(r) = row else { return FairValueStopShadowSummary { asset: asset.to_string(), ..Default::default() } };
    FairValueStopShadowSummary {
        asset: asset.to_string(),
        open: r.0, scored: r.1, unresolved: r.2, scored_catastrophic: r.3,
        settled_won: r.4, settled_lost: r.5, settled_tied: r.6, floor_hits: r.7, reentered: r.8,
        stop_pnl_sum: r.9.unwrap_or(0.0), hold_pnl_sum: r.10.unwrap_or(0.0),
        hold_floor_pnl_sum: r.11.unwrap_or(0.0), stop_exit_fee_sum: r.12.unwrap_or(0.0),
    }
}

/// Add new columns to existing tables that pre-date the session tracking feature.
/// Uses sqlx error suppression rather than IF NOT EXISTS (SQLite does not support that syntax).
pub(crate) async fn run_migrations(pool: &SqlitePool) {
    // Thin the startup snapshots an earlier build wrote every 5 s (see the
    // function). Here, so a ledger restored from such a build is trimmed on the
    // first start after the upgrade.
    let pruned = prune_startup_snapshots(pool).await;
    if pruned > 0 {
        info!("🧹 config_history: removed {pruned} repeated startup snapshot(s) written by an earlier build; one per session kept");
    }
    // The GBoost shadow lane's ledger. Created here rather than in `init_schema`
    // so an instance upgrading from an earlier build gets it at the next start
    // without a fresh database.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS gboost_shadow_trades (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            asset         TEXT    NOT NULL,
            model_version TEXT    NOT NULL,
            condition_id  TEXT    NOT NULL,
            token_id      TEXT    NOT NULL,
            market        TEXT    NOT NULL,
            side          TEXT    NOT NULL,
            window_start  INTEGER NOT NULL,
            opened_at     TEXT    NOT NULL,
            entry_price   REAL    NOT NULL,
            shares        REAL    NOT NULL,
            tp_price      REAL    NOT NULL,
            stop_price    REAL    NOT NULL,
            entry_fee     REAL    NOT NULL,
            p             REAL    NOT NULL,
            break_even    REAL    NOT NULL,
            closed_at     TEXT,
            exit_price    REAL,
            exit_reason   TEXT,
            ret           REAL,
            mid           REAL
        )"
    ).execute(pool).await;
    // [B108] The scored mid, so the record can drop an entry whose ask was below
    // it. Nullable and added in place: rows written before it carry NULL and no
    // longer count (they were taken under the stale-mid artifact).
    let _ = sqlx::query("ALTER TABLE gboost_shadow_trades ADD COLUMN mid REAL").execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_gboost_shadow_model
             ON gboost_shadow_trades(asset, model_version, closed_at)"
    ).execute(pool).await;

    // Bookline's simulated ledger. See the "Bookline shadow lane" section for why
    // it keeps its own books rather than using the engine's ghost-quote registry.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS bookline_shadow (
            id                 INTEGER PRIMARY KEY AUTOINCREMENT,
            asset              TEXT    NOT NULL,
            condition_id       TEXT    NOT NULL,
            token_id           TEXT    NOT NULL,
            market             TEXT    NOT NULL,
            side               TEXT    NOT NULL,
            league             TEXT,
            commence           TEXT,
            quoted_at          TEXT    NOT NULL,
            quote_price        REAL    NOT NULL,
            shares             REAL    NOT NULL,
            consensus_at_quote REAL    NOT NULL,
            required_edge      REAL    NOT NULL,
            num_books          INTEGER,
            dispersion         REAL,
            filled_at          TEXT,
            closed_at          TEXT,
            exit_price         REAL,
            exit_reason        TEXT,
            ret                REAL
        )"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_bookline_shadow_live
             ON bookline_shadow(asset, closed_at)"
    ).execute(pool).await;
    // Which Bookline lane wrote the row. The squadron lane runs inside the sports
    // squadron's patrol against the one market it holds; the board lane runs off
    // the sports ledger's snapshots against every pre-game market on the board.
    // Both share this table because they are the same rule applied to different
    // coverage, and a reader wanting the whole record should find it in one place.
    // They must never read each other's rows: `bookline_shadow_holds` is what stops
    // the viper quoting both sides of a game, and without this column a board-lane
    // row on the squadron's market would have reported the squadron lane as
    // "already committed". Rows written before the column existed are all the
    // squadron's, which is what the default says. ALTER after CREATE, as always.
    let _ = sqlx::query(
        "ALTER TABLE bookline_shadow ADD COLUMN lane TEXT NOT NULL DEFAULT 'squadron'"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_bookline_shadow_lane
             ON bookline_shadow(lane, asset, closed_at)"
    ).execute(pool).await;

    // [E86] The paper ledger of operator-scripted vipers (`vipers::scripted`).
    // A scripted viper whose own Live switch is off never reaches the order
    // path: its entries fill here at the ask (taker fee charged), its exits at
    // the bid, a resting take-profit when the bid reaches it, and what is still
    // open at the close is scored through the venue's resolver. REAL columns:
    // nothing here is money. `script_hash` names the version of the script that
    // opened (and `close_hash` closed) each row, so an edit is visible in the
    // record.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS script_paper (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            script        TEXT    NOT NULL,
            asset         TEXT    NOT NULL,
            squadron_id   TEXT    NOT NULL,
            condition_id  TEXT    NOT NULL,
            token_id      TEXT    NOT NULL,
            market        TEXT    NOT NULL,
            side          TEXT    NOT NULL,
            opened_at     TEXT    NOT NULL,
            close_time    TEXT,
            entry_price   REAL    NOT NULL,
            shares        REAL    NOT NULL,
            entry_fee     REAL    NOT NULL,
            take_profit   REAL,
            entry_reason  TEXT    NOT NULL,
            script_hash   TEXT    NOT NULL,
            closed_at     TEXT,
            exit_price    REAL,
            exit_fee      REAL,
            exit_reason   TEXT,
            close_hash    TEXT,
            pnl           REAL
        )"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_script_paper_open ON script_paper(asset, closed_at)"
    ).execute(pool).await;
    // [E130 baskets] A basket's legs share `basket_id` and are numbered by
    // `leg_index`; `leg_asset` is the coin of the leg's own market (a basket
    // decided on btc-open can hold an ETH leg) and `leg_book_age_ms` the age
    // of that leg's book when it was entered. NULL on every single buy, so
    // every reader written before baskets sees what it always saw. Errors
    // ignored: the column already exists after the first run.
    for col in ["basket_id TEXT", "leg_index INTEGER", "leg_asset TEXT", "leg_book_age_ms INTEGER"] {
        let _ = sqlx::query(&format!("ALTER TABLE script_paper ADD COLUMN {col}")).execute(pool).await;
    }
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_script_paper_basket ON script_paper(basket_id)"
    ).execute(pool).await;
    // [E130 live baskets] A live basket's legs are ordinary open-positions
    // rows (the venue's sweep settles them, the cap counts them) marked with
    // their basket. NULL on every other row.
    for col in ["basket_id TEXT", "leg_index INTEGER"] {
        let _ = sqlx::query(&format!("ALTER TABLE open_positions ADD COLUMN {col}")).execute(pool).await;
    }
    // [E130 live baskets] Write-ahead record of each leg sent: written as
    // `sending` before its order goes out and moved to what happened after,
    // so a restart mid-basket finds the legs it may have bought. A status
    // table only: positions and P&L stay with open_positions and trades.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS script_basket_legs (
            basket_id   TEXT    NOT NULL,
            leg_index   INTEGER NOT NULL,
            squadron_id TEXT    NOT NULL,
            script      TEXT    NOT NULL,
            token_id    TEXT    NOT NULL,
            market      TEXT    NOT NULL,
            side        TEXT    NOT NULL,
            price       TEXT    NOT NULL,
            shares      TEXT    NOT NULL,
            ghost_mode  INTEGER NOT NULL DEFAULT 0,
            state       TEXT    NOT NULL,
            filled      TEXT,
            note        TEXT,
            ts          TEXT    NOT NULL,
            PRIMARY KEY (basket_id, leg_index)
        )"
    ).execute(pool).await;
    crate::venues::journal::create_table(pool).await;
    crate::external::store::create_tables(pool).await;
    // [E123] Requests each scripted raptor, and each host, has spent per UTC
    // day, so a restart does not hand a raptor a fresh budget. One row per
    // scope (`raptor:<name>` or `host:<host>`) per day; a week is kept.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS raptor_budget (
            scope   TEXT    NOT NULL,
            utc_day TEXT    NOT NULL,
            used    INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (scope, utc_day)
        )"
    ).execute(pool).await;
    // [E86] The take-profit a scripted viper set on a position it holds through
    // the order path. Kalshi and Polymarket US have no resting exit, so the
    // adapter watches the bid itself; the target is kept here so a restart does
    // not silently drop it. A row outlives its position only until the adapter
    // next sees that the viper no longer holds the token.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS script_take_profit (
            squadron_id TEXT NOT NULL,
            script      TEXT NOT NULL,
            token_id    TEXT NOT NULL,
            take_profit REAL NOT NULL,
            set_at      TEXT NOT NULL,
            PRIMARY KEY (squadron_id, script, token_id)
        )"
    ).execute(pool).await;

    // Anchor's simulated ledger (`vipers::anchor_impl`). One row per would-be
    // entry, with the model's reading at the time, settled through the venue's
    // resolver once the market closes. REAL columns throughout, like the GBoost
    // lane: nothing here is money, and the promotion statistics are computed
    // from this table rather than from `trades` (which gets a ghost row).
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS anchor_shadow (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            asset         TEXT    NOT NULL,
            squadron_id   TEXT    NOT NULL,
            condition_id  TEXT    NOT NULL,
            token_id      TEXT    NOT NULL,
            market        TEXT    NOT NULL,
            side          TEXT    NOT NULL,
            lane          TEXT    NOT NULL DEFAULT 'entry',
            market_key    TEXT    NOT NULL,
            close_s       INTEGER NOT NULL,
            opened_at     TEXT    NOT NULL,
            entry_price   REAL    NOT NULL,
            shares        REAL    NOT NULL,
            entry_fee     REAL    NOT NULL,
            fair          REAL    NOT NULL,
            anchor_basis  REAL    NOT NULL,
            sigma         REAL    NOT NULL,
            z             REAL    NOT NULL,
            secs_left     INTEGER NOT NULL,
            spot          REAL    NOT NULL,
            strike        REAL    NOT NULL,
            ask_depth     REAL    NOT NULL,
            closed_at     TEXT,
            exit_price    REAL,
            exit_reason   TEXT,
            pnl           REAL,
            ghost         INTEGER
        )"
    ).execute(pool).await;
    // `ghost`: whether the fill this row records was simulated (1) or real (0),
    // stamped at fill time so settlement is booked by the mode the position was
    // opened in, not the mode at the close. NULL on control rows (never a
    // position) and on rows from the 1.5.0 shadow-only build, which were never
    // positions either and book as simulated. Added after the table shipped;
    // SQLite has no ADD COLUMN IF NOT EXISTS, so the duplicate-column error on
    // an upgraded database is the expected no-op.
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN ghost INTEGER").execute(pool).await;

    // [E137 S] Convergence's observe-only shadow ledger
    // (`vipers::convergence_shadow`). Never a position, never a trade row: one
    // would-be entry per lane per hourly close, with the real ask, the opposite
    // side's ask at the same instant and every gate input, scored at the
    // venue's resolution net of the taker fee. The unique index makes the
    // write idempotent across squadron hops and restarts.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS convergence_shadow (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            asset         TEXT    NOT NULL,
            lane          TEXT    NOT NULL,
            squadron_id   TEXT    NOT NULL,
            condition_id  TEXT    NOT NULL,
            token_id      TEXT    NOT NULL,
            comp_token_id TEXT    NOT NULL,
            market        TEXT    NOT NULL,
            side          TEXT    NOT NULL,
            close_s       INTEGER NOT NULL,
            opened_at     TEXT    NOT NULL,
            secs_left     INTEGER NOT NULL,
            entry_ask     REAL    NOT NULL,
            comp_ask      REAL    NOT NULL,
            entry_bid     REAL    NOT NULL,
            contracts     REAL    NOT NULL,
            entry_fee     REAL    NOT NULL,
            comp_fee      REAL    NOT NULL,
            spot          REAL    NOT NULL,
            strike        REAL    NOT NULL,
            signals       TEXT    NOT NULL,
            peak_bid      REAL,
            trough_bid    REAL,
            peak_at       TEXT,
            trough_at     TEXT,
            closed_at     TEXT,
            settle_px     REAL,
            pnl_hold      REAL,
            comp_pnl_hold REAL,
            exit_reason   TEXT
        )"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS convergence_shadow_lane_close
            ON convergence_shadow (asset, lane, close_s)"
    ).execute(pool).await;
    // `basis_spread`: interquartile range of the basis samples the anchor was
    // read from, in the oracle's units; `spot_range`: how far the oracle moved
    // over the same window. Both describe whether the anchor was a level or a
    // lag (1.5.2, after a $124 offset on a $211 rally was traded as a level).
    // NULL on rows written before the columns existed.
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN basis_spread REAL").execute(pool).await;
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN spot_range REAL").execute(pool).await;
    // `peak_bid`: the best bid seen on the held side while the position was
    // open, and `peak_secs_left` the seconds to close when it was seen. What a
    // take-profit could have taken, recorded whether the exit dial is on or off
    // (1.5.7). NULL on rows written before the columns existed, on control rows,
    // and on fills never seen with a bid.
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN peak_bid REAL").execute(pool).await;
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN peak_secs_left INTEGER").execute(pool).await;
    // [E108] `drift_60m` and `drift_10m`: the oracle's move over the trailing
    // hour and ten minutes at entry, in its units, from the price raptor (1.9.1).
    // The drift gate was calibrated offline against exchange candles; the ledger
    // now carries the measurement so the next rule is tested on rows that were
    // not used to invent it. NULL on rows written before the columns existed.
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN drift_60m REAL").execute(pool).await;
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN drift_10m REAL").execute(pool).await;
    // [E142] Both asks at the moment of a snapshot row, so the cost of acting on
    // the model can be read beside its information. NULL on every other lane.
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN yes_ask REAL").execute(pool).await;
    let _ = sqlx::query("ALTER TABLE anchor_shadow ADD COLUMN no_ask REAL").execute(pool).await;
    // One snapshot per market, across squadrons and canceled ticks. The lane
    // name is `ANCHOR_LANE_SNAPSHOT`, spelled out: an index cannot bind it.
    let _ = sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS anchor_shadow_one_snapshot
             ON anchor_shadow(asset, market_key) WHERE lane = 'snapshot'"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_anchor_shadow_live
             ON anchor_shadow(asset, lane, closed_at)"
    ).execute(pool).await;

    // FairValue's stop counterfactual. One row per stop FILL the live
    // percentage stop booked (a partial fill and its remainder are two rows,
    // each for its own shares, and sum per position by `token_id, opened_at`),
    // carrying what the live stop realized and, once the market resolves, what
    // holding those shares instead would have returned. See the "FairValue stop
    // counterfactual" section for the accessors and the rules behind each
    // column. Its own table rather than a lane in `gboost_shadow_trades` or
    // `bookline_shadow`: those are simulated ENTRIES scored on their own exit
    // rule, while every row here is a REAL exit scored against an alternative,
    // and a reader summing a shadow table must not find real stops in it.
    let _ = sqlx::query(
        "CREATE TABLE IF NOT EXISTS fairvalue_stop_shadow (
            id                  INTEGER PRIMARY KEY AUTOINCREMENT,
            asset               TEXT    NOT NULL,
            squadron_id         TEXT    NOT NULL,
            condition_id        TEXT    NOT NULL,
            token_id            TEXT    NOT NULL,
            market              TEXT    NOT NULL,
            side                TEXT    NOT NULL,
            opened_at           TEXT    NOT NULL,
            stopped_at          TEXT    NOT NULL,
            close_time          TEXT,
            entry_price         REAL    NOT NULL,
            shares              REAL    NOT NULL,
            entry_fee           REAL    NOT NULL,
            stop_kind           TEXT    NOT NULL,
            stop_exit_price     REAL    NOT NULL,
            stop_exit_fee       REAL    NOT NULL,
            stop_pnl            REAL    NOT NULL,
            stop_pct            REAL    NOT NULL,
            floor_price         REAL    NOT NULL,
            fair_at_stop        REAL,
            bid_marked_at_stop  REAL    NOT NULL,
            min_bid_after       REAL,
            max_bid_after       REAL,
            last_bid_at         TEXT,
            floor_hit_at        TEXT,
            floor_hit_bid       REAL,
            live_reentered      INTEGER NOT NULL DEFAULT 0,
            settle_price        REAL,
            settle_source       TEXT,
            hold_pnl            REAL,
            hold_floor_pnl      REAL,
            status              TEXT    NOT NULL DEFAULT 'open',
            closed_at           TEXT
        )"
    ).execute(pool).await;
    let _ = sqlx::query(
        "CREATE INDEX IF NOT EXISTS idx_fairvalue_stop_shadow_open
             ON fairvalue_stop_shadow(asset, status)"
    ).execute(pool).await;

    // Add session_id to trades
    let _ = sqlx::query("ALTER TABLE trades ADD COLUMN session_id TEXT")
        .execute(pool).await;
    // Add session_id to llm_recommendations
    let _ = sqlx::query("ALTER TABLE llm_recommendations ADD COLUMN session_id TEXT")
        .execute(pool).await;

    // Add session_id to entries so lookup_entry_db can prefer current-session rows,
    // preventing cross-session strategy misattribution on restart reconciliation.
    let _ = sqlx::query("ALTER TABLE entries ADD COLUMN session_id TEXT NOT NULL DEFAULT ''")
        .execute(pool).await;

    // [E124] The viper's own reason for the entry, drained from
    // `metrics::stash_entry_reason` when the fill is recorded; NULL on rows
    // written before the column existed and on entries whose viper stashed
    // nothing. Trade rows read it back through `TRADE_ROW_COLUMNS`, which
    // needs the (strategy, token_id) index on a ledger that had none.
    let _ = sqlx::query("ALTER TABLE entries ADD COLUMN reason TEXT")
        .execute(pool).await;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_entries_strategy_token ON entries(strategy, token_id)")
        .execute(pool).await;

    // Index for fast session-scoped queries
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_trades_session ON trades(session_id)")
        .execute(pool).await;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts)")
        .execute(pool).await;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_llm_session ON llm_recommendations(session_id)")
        .execute(pool).await;
    // Migrate open_positions table for existing DBs
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_open_positions_session ON open_positions(session_id)")
        .execute(pool).await;

    // Add total_value to pnl_snapshots (Phase 3f-7: proper portfolio value tracking)
    let _ = sqlx::query("ALTER TABLE pnl_snapshots ADD COLUMN total_value TEXT")
        .execute(pool).await;
    // 1. Composite index for trade execution bubbles (Fixes main chart latency)
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_trades_session_ts ON trades(session_id, ts)")
        .execute(pool).await;

    // 2. Composite index for active entry position bubbles
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_open_positions_session_ts ON open_positions(session_id, ts)")
        .execute(pool).await;

    // 3. Composite index for the historical P&L time-series snapshots
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_pnl_snapshots_session_ts ON pnl_snapshots(session_id, ts)")
        .execute(pool).await;

    // 4. Time-only index for the portfolio chart, whose queries filter and
    //    order on `ts` across every session (`get_pnl_history`'s window
    //    count and read, `first_pnl_snapshot_ts`). The composite index
    //    above leads with `session_id` and serves none of them: on production
    //    2026-11-03 each was a full scan of 146k rows (0.31 s for the
    //    all-history range), growing ~8,700 rows a day. Additive, so an older
    //    engine on the same file simply ignores it.
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_pnl_snapshots_ts ON pnl_snapshots(ts)")
        .execute(pool).await;

    // Market taxonomy: persist the resolved market class alongside each
    // squadron's config so the UI/resolver can read it without re-classifying.
    let _ = sqlx::query("ALTER TABLE squadron_configs ADD COLUMN market_class TEXT NOT NULL DEFAULT 'unknown'")
        .execute(pool).await;

    // Trade filing dimensions. Until now the only discriminator on a trade row
    // was which database file it lived in — the shard key the UI mislabeled as
    // "Asset". That cannot express "a sports market has no underlying", and it
    // could not tell a Kalshi BTC trade from a Kalshi ETH trade at all, since
    // both squadrons share the `kalshi` shard. See `state::TradeScope`.
    //
    // All three are nullable on purpose: `underlying` is genuinely absent for
    // sports/politics, and pre-existing rows have no way to recover a class.
    // `fees`: total dollars paid to the venue for the round trip (entry + exit).
    // `pnl` is stored NET of this; subtracting it back recovers the gross figure.
    let _ = sqlx::query("ALTER TABLE trades ADD COLUMN fees TEXT")
        .execute(pool).await;
    // `ghost`: was this trade simulated? `open_positions` has always carried a
    // `ghost_mode` column, so the Control Tower badged OPEN positions correctly
    // while completed trades had nowhere to record it and the UI hardcoded
    // "real" for every row. Defaults to 0 for pre-existing rows, which is a
    // guess — but every row written before this column existed came from a
    // build where the trade log claimed "real" anyway, so the default preserves
    // exactly what those rows already displayed rather than inventing a new
    // claim about them.
    let _ = sqlx::query("ALTER TABLE trades ADD COLUMN ghost INTEGER NOT NULL DEFAULT 0")
        .execute(pool).await;
    // `token_id`: the venue leg a settlement row closed. [B66] The venue sweep
    // deduplicated settlements on market text, side and share count, and Kalshi
    // hourly markets with the same strike share the exact question text across
    // hours, so a real win (2026-10-22, Anchor YES 0.22 x5, +$3.84) was skipped
    // as "already recorded" against the previous hour's loss on the same text.
    // Nullable: rows written before this column, and writers that do not know
    // the leg, stay NULL and are matched the old way, bounded in time.
    let _ = sqlx::query("ALTER TABLE trades ADD COLUMN token_id TEXT")
        .execute(pool).await;
    // `underlying` is a lower-case symbol everywhere it is written ("btc"), and
    // the Control Tower keys its asset badge on exactly that. GBoost's shadow
    // lane wrote "BTC" until 1.5.1, so its rows wore a generic badge beside
    // every other viper's bitcoin one. Fold the legacy rows; idempotent.
    for table in ["trades", "entries", "open_positions"] {
        let _ = sqlx::query(&format!(
            "UPDATE {table} SET underlying = lower(underlying)
             WHERE underlying IS NOT NULL AND underlying <> lower(underlying)"
        )).execute(pool).await;
    }
    // `price_updated_at`: when `current_price` was last refreshed.
    //
    // That price comes from the 300s chain-sync sweep reading the Polymarket
    // Data API, which is itself indexer-backed and lags. On 2026-08-30 an
    // operator watching the Trade Log to time a manual exit saw $0.82 on a
    // position the live book had at $0.98 — a 16-cent gap on a binary minutes
    // from resolution, which is exactly the moment the number matters most.
    //
    // Recording freshness does not make the price fresher. It stops the display
    // presenting a four-minute-old number as if it were live, which is the part
    // that can cost an operator money.
    let _ = sqlx::query("ALTER TABLE open_positions ADD COLUMN price_updated_at TEXT")
        .execute(pool).await;
    // `entry_fee`: dollars already paid to the venue to OPEN this position.
    // Needed because a position can leave via settlement or off-strategy close
    // rather than the strategy's exit path, and those bookings live here — with
    // no access to the in-memory Position that carries the fee. Without it they
    // booked gross P&L as if entry were free (2026-08-13 trade 356: +$0.7585
    // recorded against +$0.7201 of actual collateral movement).
    let _ = sqlx::query("ALTER TABLE open_positions ADD COLUMN entry_fee TEXT")
        .execute(pool).await;
    // `open_positions` gets the same three columns as `trades` / `entries`. It
    // was missed when they landed there, so the Control Tower's tradelog showed
    // a completed row filed under its venue directly above an in-flight row that
    // could only fall back to the shard — Venue rendered "—" and Subject only
    // resolved when the shard happened to be an underlying symbol (intl). Same
    // NULL semantics: NULL means "recorded before we tracked this", never a
    // guess.
    for table in ["trades", "entries", "open_positions"] {
        for col in ["venue", "market_class", "underlying"] {
            let _ = sqlx::query(&format!("ALTER TABLE {table} ADD COLUMN {col} TEXT"))
                .execute(pool).await;
        }
    }
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_trades_venue_ts ON trades(venue, ts)")
        .execute(pool).await;
    let _ = sqlx::query("CREATE INDEX IF NOT EXISTS idx_trades_class_ts ON trades(market_class, ts)")
        .execute(pool).await;

    // [B177] Reads that scanned a whole table (up to 23 ms on a copy of
    // production's file, 2026-12-26, and growing with it). Additive, so an
    // older engine on the same file is unaffected. Last, because they need
    // columns added above.
    for sql in [
        // Settings history and the advisor's notes, newest first.
        "CREATE INDEX IF NOT EXISTS idx_config_history_ts ON config_history(ts)",
        "CREATE INDEX IF NOT EXISTS idx_llm_recommendations_ts ON llm_recommendations(ts)",
        // The newest line per sport.
        "CREATE INDEX IF NOT EXISTS idx_sports_line_ledger_sport ON sports_line_ledger(sport_key, ts)",
        // One script's open paper rows. Partial: a handful of rows out of tens
        // of thousands, so it costs next to nothing to keep.
        "CREATE INDEX IF NOT EXISTS idx_script_paper_live ON script_paper(squadron_id, script) WHERE closed_at IS NULL",
        // A market's or a contract's own trades and entries (settlement
        // booking, reconciliation, the trade drill-down).
        "CREATE INDEX IF NOT EXISTS idx_trades_market_ts ON trades(market, ts)",
        "CREATE INDEX IF NOT EXISTS idx_trades_token ON trades(token_id)",
        "CREATE INDEX IF NOT EXISTS idx_entries_token_ts ON entries(token_id, ts)",
    ] {
        if let Err(e) = sqlx::query(sql).execute(pool).await {
            warn!("⚠️ DB index not created ({sql}): {e}");
        }
    }
}

/// Stamp the owning venue onto rows written before the `venue` column existed.
///
/// Safe and idempotent: one shard maps to exactly one venue, so every legacy row
/// in this file belongs to `venue` by construction. Only `venue` is backfilled —
/// `market_class` and `underlying` are left NULL rather than guessed, so a NULL
/// reads honestly as "recorded before we tracked this".
async fn backfill_venue(pool: &SqlitePool, venue: &str) {
    for table in ["trades", "entries", "open_positions"] {
        match sqlx::query(&format!("UPDATE {table} SET venue = ? WHERE venue IS NULL"))
            .bind(venue)
            .execute(pool)
            .await
        {
            Ok(r) if r.rows_affected() > 0 => {
                info!("🏷️  Backfilled venue='{}' on {} legacy {} row(s)", venue, r.rows_affected(), table);
            }
            Ok(_) => {}
            Err(e) => warn!("⚠️ venue backfill failed on {table}: {e}"),
        }
    }
}

// ─── Session lifecycle ───────────────────────────────────────────────────────

/// Create a new session row in **all** initialized asset pools and set the
/// process-lifetime session ID.
///
/// Call once immediately after all `init_for_asset()` calls complete so every
/// asset DB gets a session row for the same RFC-3339 startup timestamp.
///
/// Returns the new session_id string.
pub async fn init_session(note: Option<&str>) -> String {
    let session_id = Utc::now().to_rfc3339();
    let _ = CURRENT_SESSION_ID.set(session_id.clone());

    // Collect all initialized pools so we can write a session row to each.
    let all_pools: Vec<SqlitePool> = {
        let guard = pools_map().lock().unwrap();
        guard.values().cloned().collect()
    };

    for pool in &all_pools {
        let ts = session_id.clone();
        if let Err(e) = sqlx::query(
            "INSERT INTO sessions (session_id, started_at, note) VALUES (?, ?, ?)"
        )
        .bind(&session_id)
        .bind(&ts)
        .bind(note.unwrap_or(""))
        .execute(pool)
        .await {
            error!("❌ DB session init failed: {}", e);
        }

        // Also persist to config KV for easy lookup by UI components
        config_set(pool, "current_session_id", &session_id).await;
    }

    if !all_pools.is_empty() {
        info!("📅 Session started: {} ({} asset DB(s))", session_id, all_pools.len());
    }

    session_id
}

/// Mark the current session as ended.  Called on graceful shutdown.
pub async fn close_session() {
    if let (Some(pool), sid) = (pool(), current_session_id()) {
        let ts = Utc::now().to_rfc3339();
        let _ = sqlx::query(
            "UPDATE sessions SET ended_at = ? WHERE session_id = ?"
        )
        .bind(&ts)
        .bind(sid)
        .execute(pool)
        .await;
    }
}

// ─── Trade / Entry writes ────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
pub async fn record_trade_db(
    pool: &SqlitePool,
    scope: &TradeScope,
    fees: Decimal,
    strategy: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    pnl: Decimal,
    reason: &str,
    timestamp: Option<DateTime<Utc>>,
) {
    let ts = timestamp.unwrap_or_else(|| Utc::now()).to_rfc3339();
    let venue = resolved_venue_for(scope, pool);
    let mut conn = match pool.acquire().await {
        Ok(c) => c,
        Err(e) => { error!("❌ DB trade write failed: {}", e); return; }
    };
    if let Err(e) = insert_trade_row(&mut conn, scope, venue, fees, strategy, market, side, entry_price, exit_price, shares, pnl, reason, &ts).await {
        error!("❌ DB trade write failed: {}", e);
    }
}

/// The one `trades` INSERT, on a connection the caller owns: a pool connection
/// for [`record_trade_db`], a transaction for a booking that must land with the
/// row closures it belongs to ([`book_venue_netted_pairs`]). `venue` is already
/// resolved (see `resolved_venue_for`), since that needs the pool.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_trade_row(
    conn: &mut sqlx::SqliteConnection,
    scope: &TradeScope,
    venue: Option<String>,
    fees: Decimal,
    strategy: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    pnl: Decimal,
    reason: &str,
    ts: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, session_id,
                             venue, market_class, underlying, fees, ghost)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(ts)
    .bind(strategy)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(exit_price.to_string())
    .bind(shares.to_string())
    .bind(pnl.to_string())
    .bind(reason)
    .bind(current_session_id())
    .bind(venue)
    .bind(scope.market_class.clone())
    .bind(scope.underlying.clone())
    .bind(fees.to_string())
    .bind(scope.ghost as i32)
    .execute(conn)
    .await
    .map(|_| ())
}

/// What a settlement write actually did.
///
/// `record_settlement_trade_idempotent` collapses two very different outcomes
/// into `false`: the fingerprint already existed (the settlement is booked, the
/// position is finished) and the insert failed (nothing is booked, the trade is
/// lost). A caller that retires a position on the strength of the answer needs
/// to tell those apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementWrite {
    /// A new row was written.
    Inserted,
    /// An earlier pass already wrote this exact settlement; nothing to do.
    Duplicate,
    /// The write failed. Nothing was recorded.
    Failed,
}

/// Idempotently record a *settlement* trade — INSERTs only if no row with the same
/// settlement fingerprint already exists.
///
/// Why this exists: a market resolves (and a given token settles) exactly once, but
/// `auto_settle_closed_positions` can re-submit a redeem for an already-settled
/// condition after a process restart — the in-memory `PERMANENTLY_SETTLED_CONDITIONS`
/// guard is empty on a fresh start, so the same redeemable condition is re-redeemed
/// (a harmless on-chain no-op) and, with the old plain INSERT, re-recorded as a fresh
/// settlement row every session.  That double-counted realized losses (observed:
/// the same SOL single-leg orphan booked 5× across 5 sessions → −$50 shown for a
/// ~−$10 real loss).
///
/// The fingerprint (strategy, market, side, reason, shares, pnl) is stable across
/// restarts for the same settlement, so the `WHERE NOT EXISTS` makes recording
/// idempotent.  Returns which of the three [`SettlementWrite`] outcomes occurred.
///
/// Files the row under `scope` (venue, market class, underlying) exactly as
/// `record_trade_db` does. This writer predates those columns and never wrote
/// them: every settlement row's `venue` came from the startup backfill at the
/// next restart, and `market_class`/`underlying` stayed NULL for good
/// (production btc shard, 2026-09-13: trade 15, a FairValue settlement booked
/// after the last restart, had all three NULL; trades 2, 6, 8 and 12 had a
/// backfilled venue and nothing else). The scope is NOT part of the
/// fingerprint, so a settlement recorded before this change is still
/// recognized and not re-booked.
#[allow(clippy::too_many_arguments)]
pub async fn record_settlement_trade_checked(
    pool: &SqlitePool,
    scope: &TradeScope,
    strategy: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    pnl: Decimal,
    fees: Decimal,
    reason: &str,
    timestamp: Option<DateTime<Utc>>,
) -> SettlementWrite {
    record_settlement_trade_for_token(
        pool, scope, None, strategy, market, side, entry_price, exit_price, shares, pnl, fees,
        reason, timestamp,
    ).await
}

/// [`record_settlement_trade_checked`] with the venue leg the settlement closed
/// and the time the position on it opened.
///
/// The leg is stamped on the row and joins the duplicate fingerprint under the
/// same rule as `settlement_row_covers`: a row that names a DIFFERENT leg is a
/// different position, however exactly its price, size and result match, and
/// a row that names no leg (written before 1.5.2, or by a writer that does not
/// know it) is this position's only when written after the position opened.
/// Two Kalshi hours with the same strike carry the same question text, and a
/// viper that buys the same side at the same price in both would otherwise
/// book the second result as a duplicate of the first, against the earlier
/// hour's keyed row or against its unkeyed pre-1.5.2 row alike. `None` here
/// behaves exactly as the plain writer.
#[allow(clippy::too_many_arguments)]
pub async fn record_settlement_trade_for_token(
    pool: &SqlitePool,
    scope: &TradeScope,
    leg: Option<(&str, DateTime<Utc>)>,
    strategy: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    pnl: Decimal,
    fees: Decimal,
    reason: &str,
    timestamp: Option<DateTime<Utc>>,
) -> SettlementWrite {
    let ts = timestamp.unwrap_or_else(Utc::now).to_rfc3339();
    let sid = current_session_id();
    let venue = resolved_venue_for(scope, pool);
    let token_id = leg.map(|(t, _)| t);
    // Both `ts` columns are `to_rfc3339()` of a UTC time, so the string order
    // is the time order to within the fractional digits, which is far finer
    // than the minutes between an open and its settlement.
    let opened = leg.map(|(_, at)| at.to_rfc3339());
    match sqlx::query(
        "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, session_id, fees,
                             venue, market_class, underlying, ghost, token_id)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         WHERE NOT EXISTS (
             SELECT 1 FROM trades
             WHERE strategy = ? AND market = ? AND side = ? AND reason = ?
               AND shares = ? AND pnl = ?
               AND (? IS NULL OR token_id = ? OR (token_id IS NULL AND ts >= ?))
         )"
    )
    .bind(&ts)
    .bind(strategy)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(exit_price.to_string())
    .bind(shares.to_string())
    .bind(pnl.to_string())
    .bind(reason)
    .bind(sid)
    .bind(fees.to_string())
    .bind(venue)
    .bind(scope.market_class.clone())
    .bind(scope.underlying.clone())
    .bind(scope.ghost as i32)
    .bind(token_id)
    // WHERE NOT EXISTS fingerprint binds:
    .bind(strategy)
    .bind(market)
    .bind(side)
    .bind(reason)
    .bind(shares.to_string())
    .bind(pnl.to_string())
    .bind(token_id)
    .bind(token_id)
    .bind(opened)
    .execute(pool)
    .await {
        Ok(r) if r.rows_affected() > 0 => SettlementWrite::Inserted,
        Ok(_)  => SettlementWrite::Duplicate,
        Err(e) => { error!("❌ DB settlement idempotent write failed: {}", e); SettlementWrite::Failed }
    }
}

/// The bool-returning form the live settlement paths were written against:
/// true when a NEW row was inserted. A caller that must distinguish "already
/// booked" from "the write failed" — the simulated-settlement path does, because
/// it drops the position and closes its row on the strength of this answer —
/// should call [`record_settlement_trade_checked`] instead.
#[allow(clippy::too_many_arguments)]
pub async fn record_settlement_trade_idempotent(
    pool: &SqlitePool,
    scope: &TradeScope,
    strategy: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    exit_price: Decimal,
    shares: Decimal,
    pnl: Decimal,
    fees: Decimal,
    reason: &str,
    timestamp: Option<DateTime<Utc>>,
) -> bool {
    record_settlement_trade_checked(
        pool, scope, strategy, market, side, entry_price, exit_price, shares, pnl, fees,
        reason, timestamp,
    ).await == SettlementWrite::Inserted
}

/// The filing dimensions a settlement or reconciliation booking for `market`
/// should carry, recovered from what the ledger already knows about it.
///
/// The open_positions row being closed is the first source (it was written
/// with the squadron's own scope); when it is already gone, the entries and
/// trades rows for the same market title carry the same three columns. The
/// venue falls back to the pool's own, which is exact (one shard, one venue).
/// Class and underlying stay `None` when nothing recorded them, rather than
/// being guessed from the title.
pub async fn filing_scope_for_market(pool: &SqlitePool, market: &str) -> TradeScope {
    let mut venue: Option<String> = None;
    let mut class: Option<String> = None;
    let mut underlying: Option<String> = None;
    for table in ["open_positions", "entries", "trades"] {
        let row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(&format!(
            "SELECT venue, market_class, underlying FROM {table}
              WHERE market = ? AND (market_class IS NOT NULL OR venue IS NOT NULL)
              ORDER BY id DESC LIMIT 1"
        ))
        .bind(market)
        .fetch_optional(pool)
        .await
        .unwrap_or(None);
        if let Some((v, c, u)) = row {
            if venue.is_none() { venue = v.filter(|s| !s.is_empty()); }
            if class.is_none() {
                class = c;
                underlying = u;
            }
            if venue.is_some() && class.is_some() { break; }
        }
    }
    let venue = venue.unwrap_or_else(|| venue_for_pool(pool));
    TradeScope::new("", venue, class, underlying)
}

#[allow(clippy::too_many_arguments)]
pub async fn record_entry_db(
    pool: &SqlitePool,
    scope: &TradeScope,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
) {
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    let venue = resolved_venue_for(scope, pool);
    // [E124] Whatever the viper said about this entry when it signaled it.
    let reason = crate::helpers::metrics::take_entry_reason(strategy, token_id);
    if let Err(e) = sqlx::query(
        "INSERT INTO entries (ts, strategy, token_id, market, side, entry_price, shares, session_id,
                              venue, market_class, underlying, reason)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(&ts)
    .bind(strategy)
    .bind(token_id)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(shares.to_string())
    .bind(sid)
    .bind(venue)
    .bind(scope.market_class.clone())
    .bind(scope.underlying.clone())
    .bind(reason)
    .execute(pool)
    .await {
        error!("❌ DB entry write failed: {}", e);
    }
}

/// Signal feature-vector captured at entry time, persisted to `entry_signals`.
/// All market features are snapshot-derived; identity fields tie the row back to the
/// resulting position/trade for win-loss correlation.
#[derive(Clone, Debug)]
pub struct EntrySignalRow {
    pub strategy:            String,
    pub token_id:            String,
    pub market:              String,
    pub side:                String,
    pub entry_price:         Decimal,
    pub shares:              Decimal,
    pub oracle_price:        Decimal,
    pub drift_10m:           Decimal,
    pub drift_60m:           Decimal,
    pub obi_yes:             Decimal,
    pub ask_sum:             Decimal,
    pub bid_sum:             Decimal,
    pub funding_rate:        Decimal,
    pub institutional_pulse: Decimal,
    pub cvd_ratio:           Decimal,
    pub oi_delta_pct:        Decimal,
    pub velocity:            Decimal,
    pub secs_to_expiry:      i64,
    /// Per-viper gate/decision state as a JSON blob (None = viper not instrumented).
    pub signals_json:        Option<String>,
}

/// Persist an entry-signal feature-vector row.
pub async fn record_entry_signal_db(pool: &SqlitePool, row: &EntrySignalRow) {
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    if let Err(e) = sqlx::query(
        "INSERT INTO entry_signals
            (ts, session_id, strategy, token_id, market, side, entry_price, shares,
             oracle_price, drift_10m, drift_60m, obi_yes, ask_sum, bid_sum,
             funding_rate, institutional_pulse, cvd_ratio, oi_delta_pct, velocity, secs_to_expiry,
             signals_json)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(&ts)
    .bind(sid)
    .bind(&row.strategy)
    .bind(&row.token_id)
    .bind(&row.market)
    .bind(&row.side)
    .bind(row.entry_price.to_string())
    .bind(row.shares.to_string())
    .bind(row.oracle_price.to_string())
    .bind(row.drift_10m.to_string())
    .bind(row.drift_60m.to_string())
    .bind(row.obi_yes.to_string())
    .bind(row.ask_sum.to_string())
    .bind(row.bid_sum.to_string())
    .bind(row.funding_rate.to_string())
    .bind(row.institutional_pulse.to_string())
    .bind(row.cvd_ratio.to_string())
    .bind(row.oi_delta_pct.to_string())
    .bind(row.velocity.to_string())
    .bind(row.secs_to_expiry)
    .bind(row.signals_json.as_deref())
    .execute(pool)
    .await {
        error!("❌ DB entry_signal write failed: {}", e);
    }
}


/// Look up the most recent entry price for a token_id.
/// Primary path for reconcile_orphaned_positions — faster than CSV scan.
pub async fn lookup_entry_price_db(pool: &SqlitePool, token_id_str: &str) -> Option<Decimal> {
    lookup_entry_db(pool, token_id_str).await.map(|(price, _)| price)
}

/// Like `lookup_entry_price_db` but also returns the originating strategy name.
/// Used by the orphan-adoption reconciler so a restarted bot re-assigns positions
/// to the strategy that originally opened them, not just the first in the registry.
///
/// Prefers entries from the **current session** to avoid cross-session strategy
/// misattribution: if GboostStrategy traded a token in a prior session and
/// ArbitrageStrategy bought the same token in the current session, the current-session
/// entry (ArbitrageStrategy) is returned rather than the stale GboostStrategy row.
pub async fn lookup_entry_db(pool: &SqlitePool, token_id_str: &str) -> Option<(Decimal, String)> {
    let sid = current_session_id();

    // 1. Try current session first — most authoritative, prevents cross-session contamination.
    let row = sqlx::query(
        "SELECT entry_price, strategy FROM entries WHERE token_id = ? AND session_id = ? ORDER BY ts DESC LIMIT 1"
    )
    .bind(token_id_str)
    .bind(sid)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    // 2. Fall back to any session (e.g. restart in the same session window, or entries
    //    written before session_id column was added and have session_id = '').
    let row = if row.is_some() { row } else {
        sqlx::query(
            "SELECT entry_price, strategy FROM entries WHERE token_id = ? ORDER BY ts DESC LIMIT 1"
        )
        .bind(token_id_str)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
    };

    let row = row?;
    let price = row.try_get::<String, _>(0).ok().and_then(|s| s.parse::<Decimal>().ok())?;
    let strategy = row.try_get::<String, _>(1).ok().unwrap_or_default();
    Some((price, strategy))
}

/// Look up the YES/NO outcome side a token was entered as, from the `entries`
/// table. Used to label a flatten/settlement trade with the leg's actual market
/// outcome instead of a bare order direction ("Sell"). Prefers the most recent
/// entry for the token. Returns `None` if the token was never recorded as an entry.
pub async fn lookup_entry_side_db(pool: &SqlitePool, token_id_str: &str) -> Option<String> {
    let row = sqlx::query(
        "SELECT side FROM entries WHERE token_id = ? ORDER BY ts DESC LIMIT 1"
    )
    .bind(token_id_str)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()?;
    row.try_get::<String, _>(0).ok().filter(|s| !s.is_empty())
}

/// Look up the strategy and entry price for a token from the `open_positions` table.
///
/// This is the MOST AUTHORITATIVE source for restart reconciliation:
///   - Written at position entry time with the exact strategy that owns the position.
///   - NOT contaminated by prior-session trades on the same token by a different strategy.
///   - Must be checked BEFORE the `entries` table by its callers to prevent
///     cross-strategy misattribution (e.g. GboostStrategy's newer entry overriding an
///     existing ArbitrageStrategy arb pair's NO leg).
///
/// Returns `None` if no row exists or the strategy field is empty.
pub async fn lookup_open_position_strategy(pool: &SqlitePool, token_id_str: &str) -> Option<(Decimal, String)> {
    let row = sqlx::query(
        "SELECT entry_price, strategy FROM open_positions WHERE token_id = ? ORDER BY ts DESC LIMIT 1"
    )
    .bind(token_id_str)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()?;

    let price = row.try_get::<String, _>(0).ok().and_then(|s| s.parse::<Decimal>().ok())?;
    let strategy = row.try_get::<String, _>(1).ok().unwrap_or_default();
    if strategy.is_empty() { return None; }
    Some((price, strategy))
}

// ─── P&L snapshot ────────────────────────────────────────────────────────────

/// Persist a P&L checkpoint (called by the status ticker in main.rs).
/// Provides the time-series data the Control Tower chart will query.
/// One sports line ledger row: one outcome of one matched game at one snapshot.
#[derive(Debug, Clone)]
#[derive(sqlx::FromRow)]
pub struct SportsLedgerRow {
    pub ts: String,
    pub league: String,
    pub sport_key: String,
    pub odds_event_id: String,
    pub pm_slug: String,
    pub condition_id: String,
    pub token_id: String,
    pub outcome_label: String,
    pub odds_outcome: String,
    pub commence: String,
    pub secs_to_start: i64,
    pub consensus: Option<f64>,
    pub num_books: i64,
    pub dispersion: Option<f64>,
    pub max_book_age_secs: Option<i64>,
    pub pm_bid: Option<f64>,
    pub pm_ask: Option<f64>,
    pub pm_bid_size: Option<f64>,
    pub pm_ask_size: Option<f64>,
    pub credits_remaining: Option<i64>,
    /// When the paid odds response returned, and when this outcome's Polymarket
    /// book returned. Both `None` on rows written before [E63] split them out of
    /// the single pass timestamp.
    pub odds_at: Option<String>,
    pub pm_at: Option<String>,
    /// Mean per-book sum of raw implied probabilities (the vig), and the mean
    /// raw implied probability of this outcome before that vig is removed.
    ///
    /// These are descriptive summaries, NOT a way back to `consensus`:
    /// `consensus` is the mean of the per-book ratios, while dividing these two
    /// gives the ratio of the means, which is a different number. Nor do they
    /// support an alternative de-vig, which needs every outcome's raw price per
    /// book. To re-derive anything, join `sports_line_books`.
    pub overround: Option<f64>,
    pub raw_consensus: Option<f64>,
}

/// One bookmaker's raw moneyline quote for one outcome of one snapshot, kept so
/// a de-vig method other than the proportional one can be applied later.
#[derive(Debug, Clone)]
pub struct SportsLedgerBookRow {
    pub ts: String,
    pub odds_at: Option<String>,
    pub league: String,
    pub sport_key: String,
    pub odds_event_id: String,
    pub condition_id: String,
    pub token_id: String,
    pub outcome_label: String,
    pub book_key: String,
    pub decimal_odds: f64,
    pub raw_implied: f64,
    pub overround: f64,
    pub book_last_update: Option<String>,
}

/// Record a snapshot's ledger rows in one transaction, returning how many
/// landed. All-or-nothing on purpose: a half-written pass would report a book
/// consensus for some outcomes of a game and not others, and nothing downstream
/// could tell that from a game that genuinely had fewer books.
pub async fn record_sports_ledger_rows(pool: &SqlitePool, rows: &[SportsLedgerRow]) -> usize {
    if rows.is_empty() { return 0; }
    let mut tx = match pool.begin().await {
        Ok(t) => t,
        Err(e) => { warn!("❌ DB sports_line_ledger transaction failed to open: {}", e); return 0; }
    };
    let mut written = 0usize;
    for r in rows {
        if let Err(e) = sqlx::query(
            "INSERT INTO sports_line_ledger
                (ts, league, sport_key, odds_event_id, pm_slug, condition_id, token_id, outcome_label,
                 odds_outcome, commence, secs_to_start, consensus, num_books, dispersion, max_book_age_secs,
                 pm_bid, pm_ask, pm_bid_size, pm_ask_size, credits_remaining,
                 odds_at, pm_at, overround, raw_consensus)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        .bind(&r.ts).bind(&r.league).bind(&r.sport_key).bind(&r.odds_event_id).bind(&r.pm_slug)
        .bind(&r.condition_id).bind(&r.token_id).bind(&r.outcome_label).bind(&r.odds_outcome)
        .bind(&r.commence).bind(r.secs_to_start).bind(r.consensus).bind(r.num_books).bind(r.dispersion)
        .bind(r.max_book_age_secs).bind(r.pm_bid).bind(r.pm_ask).bind(r.pm_bid_size).bind(r.pm_ask_size)
        .bind(r.credits_remaining)
        .bind(&r.odds_at).bind(&r.pm_at).bind(r.overround).bind(r.raw_consensus)
        .execute(&mut *tx).await
        {
            warn!("❌ DB sports_line_ledger insert failed after {written} of {} row(s); the whole snapshot is rolled back: {}", rows.len(), e);
            return 0;
        }
        written += 1;
    }
    match tx.commit().await {
        Ok(()) => written,
        Err(e) => { warn!("❌ DB sports_line_ledger commit failed, {written} row(s) discarded: {}", e); 0 }
    }
}

/// Raw per-book quotes behind a snapshot. Duplicates are ignored so a retried
/// pass cannot double-write a book's quote for the same snapshot key.
pub async fn record_sports_ledger_book_rows(pool: &SqlitePool, rows: &[SportsLedgerBookRow]) -> usize {
    if rows.is_empty() { return 0; }
    let mut tx = match pool.begin().await {
        Ok(t) => t,
        Err(e) => { warn!("❌ DB sports_line_books transaction failed to open: {}", e); return 0; }
    };
    let mut written = 0usize;
    for r in rows {
        if let Err(e) = sqlx::query(
            "INSERT OR IGNORE INTO sports_line_books
                (ts, odds_at, league, sport_key, odds_event_id, condition_id, token_id, outcome_label,
                 book_key, decimal_odds, raw_implied, overround, book_last_update)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        .bind(&r.ts).bind(&r.odds_at).bind(&r.league).bind(&r.sport_key).bind(&r.odds_event_id)
        .bind(&r.condition_id).bind(&r.token_id).bind(&r.outcome_label)
        .bind(&r.book_key).bind(r.decimal_odds).bind(r.raw_implied).bind(r.overround)
        .bind(&r.book_last_update)
        .execute(&mut *tx).await
        {
            warn!("❌ DB sports_line_books insert failed after {written} of {} quote(s); the whole snapshot is rolled back: {}", rows.len(), e);
            return 0;
        }
        written += 1;
    }
    match tx.commit().await {
        Ok(()) => written,
        Err(e) => { warn!("❌ DB sports_line_books commit failed, {written} quote(s) discarded: {}", e); 0 }
    }
}

/// The recorded Odds API spend for `day` (as `YYYY-MM-DD`): what the quota read
/// at the day's first call, and how many credits have been spent since.
pub async fn sports_ledger_budget(pool: &SqlitePool, day: &str) -> Option<(Option<i64>, i64)> {
    sqlx::query_as::<_, (Option<i64>, i64)>(
        "SELECT day_start_remaining, spent_today FROM sports_ledger_budget WHERE day = ?"
    )
    .bind(day)
    .fetch_optional(pool).await
    .unwrap_or_default()
}

/// Record the day's spend so a restart resumes the same daily allowance.
pub async fn record_sports_ledger_budget(pool: &SqlitePool, day: &str, day_start_remaining: Option<i64>, spent_today: i64, updated_at: &str) {
    if let Err(e) = sqlx::query(
        "INSERT INTO sports_ledger_budget (day, day_start_remaining, spent_today, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(day) DO UPDATE SET
            day_start_remaining = MAX(COALESCE(sports_ledger_budget.day_start_remaining, excluded.day_start_remaining),
                                      COALESCE(excluded.day_start_remaining, sports_ledger_budget.day_start_remaining)),
            spent_today         = excluded.spent_today,
            updated_at          = excluded.updated_at"
    )
    .bind(day).bind(day_start_remaining).bind(spent_today).bind(updated_at)
    .execute(pool).await
    {
        warn!("❌ DB sports_ledger_budget write failed: {}", e);
    }
}

/// Ledger outcomes whose game started between `started_after` and
/// `started_before` (RFC 3339, as the ledger writes them) and have no recorded
/// resolution, oldest game first: (condition_id, token_id, outcome_label).
pub async fn sports_ledger_pending_results(pool: &SqlitePool, started_after: &str, started_before: &str) -> Vec<(String, String, String)> {
    sqlx::query_as::<_, (String, String, String, String)>(
        "SELECT l.condition_id, l.token_id, l.outcome_label, MIN(l.commence) AS c
           FROM sports_line_ledger l
           LEFT JOIN sports_line_results r ON r.condition_id = l.condition_id AND r.token_id = l.token_id
          WHERE r.condition_id IS NULL AND l.commence >= ? AND l.commence <= ?
          GROUP BY l.condition_id, l.token_id, l.outcome_label
          ORDER BY c ASC"
    )
    .bind(started_after)
    .bind(started_before)
    .fetch_all(pool).await
    .unwrap_or_default()
    .into_iter()
    .map(|(cid, token, label, _)| (cid, token, label))
    .collect()
}

/// The latest snapshot time per sport key in the ledger: (sport_key, RFC 3339 ts).
pub async fn sports_ledger_last_snapshots(pool: &SqlitePool) -> Vec<(String, String)> {
    sqlx::query_as::<_, (String, String)>(
        "SELECT sport_key, MAX(ts) FROM sports_line_ledger GROUP BY sport_key"
    )
    .fetch_all(pool).await
    .unwrap_or_default()
}

/// The newest ledger row per outcome token whose game is in `[from, to]` and whose
/// books quoted a consensus: what the sports board holds, so a restart serves the
/// slate it already paid for instead of waiting for the next snapshot ([E63]).
///
/// SQLite picks the row of the `MAX(ts)` for each group, which is what the bare
/// columns here rely on.
pub async fn sports_ledger_board_rows(pool: &SqlitePool, from: &str, to: &str) -> Vec<SportsLedgerRow> {
    sqlx::query_as::<_, SportsLedgerRow>(
        "SELECT ts, league, sport_key, odds_event_id, pm_slug, condition_id, token_id, outcome_label,
                odds_outcome, commence, secs_to_start, consensus, num_books, dispersion, max_book_age_secs,
                pm_bid, pm_ask, pm_bid_size, pm_ask_size, credits_remaining,
                odds_at, pm_at, overround, raw_consensus
           FROM sports_line_ledger
          WHERE consensus IS NOT NULL AND commence BETWEEN ? AND ?
          GROUP BY token_id
         HAVING ts = MAX(ts)"
    )
    .bind(from).bind(to)
    .fetch_all(pool).await
    .unwrap_or_else(|e| { warn!("⚠️ sports board seed read failed: {}", e); Vec::new() })
}

pub async fn record_sports_line_result(pool: &SqlitePool, condition_id: &str, token_id: &str, outcome_label: &str, resolved_price: f64) {
    if let Err(e) = sqlx::query(
        "INSERT OR IGNORE INTO sports_line_results (condition_id, token_id, outcome_label, resolved_price, resolved_at)
         VALUES (?, ?, ?, ?, ?)"
    )
    .bind(condition_id).bind(token_id).bind(outcome_label).bind(resolved_price).bind(Utc::now().to_rfc3339())
    .execute(pool).await
    {
        warn!("❌ DB sports_line_results insert failed: {}", e);
    }
}

/// Realized P&L for the current session, summed from the `trades` ledger.
///
/// The figure the Portfolio chart plots used to come from an in-memory counter
/// (`SessionState::total_pnl`) that every code path booking a trade had to
/// remember to increment. Three paths forgot, each found only after it had
/// already misreported real money:
///
///   * orphan flattens, silently diverging by -$2.25 over 12 trades since July
///     (`helpers/balance.rs`, fixed 2026-09-12);
///   * a TimeDecay trim that sold 6 YES at $0.47 and never reached the ledger
///     (`squadron/patrol_tasks.rs`, fixed 2026-09-12);
///   * settlement and reconciliation bookings, which reach the database through
///     `record_settlement_trade_idempotent` and touch no counter at all. On
///     2026-09-16/17 that froze the chart at -$0.697 for fifteen hours across a
///     +$2.16 settlement win, so a profitable night displayed as a loss.
///
/// Each of those was fixed by teaching one more writer to increment the counter,
/// which leaves the next writer free to forget again. Summing the ledger ends the
/// class instead: a trade that is in `trades` is counted, whoever wrote it and
/// however it got there, and a path that books no row was never P&L to begin with.
///
/// Scoped to `session_id` and to the current ghost flag, so a simulated session
/// reports simulated P&L and a live one reports live. Indexed by
/// `idx_trades_session` and `idx_trades_session_ts`.
pub async fn session_realized_pnl(pool: &SqlitePool, ghost: bool) -> Decimal {
    session_pnl_of(pool, ghost, "").await
}

/// The same without the operator's own software [E148]: what the vipers' daily
/// loss limit reads. The caller's losses are added there once.
pub async fn vipers_session_pnl(pool: &SqlitePool, ghost: bool) -> Decimal {
    session_pnl_of(pool, ghost, "AND strategy != 'ExternalOrders'").await
}

async fn session_pnl_of(pool: &SqlitePool, ghost: bool, which: &str) -> Decimal {
    // Summed in Rust over the stored text, not by SQLite.
    //
    // `pnl` is a TEXT column holding a Decimal. `SUM(CAST(pnl AS REAL))` would
    // hand back a float, losing exactness on money, and the first version of this
    // function then decoded that REAL into a String, which fails — and the
    // `unwrap_or` swallowed the failure into a silent $0.00. A P&L figure that
    // reads zero while looking healthy is the same class of bug this function
    // exists to end, so the rows are fetched and parsed instead.
    //
    // A row whose text will not parse contributes zero rather than poisoning the
    // whole figure, and says so, because one bad row must not blank the chart.
    // A failed READ is not zero P&L. Defaulting the whole query to an empty Vec
    // would republish $0.00 as though the session had booked nothing, which is
    // the same "reads zero while looking healthy" failure this function exists to
    // end — the per-row fallback below is honest because it logs; this one was not.
    let rows: Vec<(String,)> = match sqlx::query_as(
        &format!("SELECT pnl FROM trades WHERE session_id = ? AND ghost = ? {which}")
    )
    .bind(current_session_id())
    .bind(ghost as i32)
    .fetch_all(pool)
    .await {
        Ok(r) => r,
        Err(e) => {
            error!("❌ session P&L: could not read the trades ledger ({e}) — reporting $0.00 for this \
                    snapshot, which is NOT a statement that the session is flat");
            return Decimal::ZERO;
        }
    };
    let mut total = Decimal::ZERO;
    for (raw,) in rows {
        match raw.parse::<Decimal>() {
            Ok(v)  => total += v,
            Err(_) => warn!("⚠️ session P&L: unparseable pnl {:?} in trades — counted as zero", raw),
        }
    }
    total
}

/// One credit the venue paid the wallet outside any trade.
#[derive(Debug, Clone, PartialEq)]
pub struct VenueCredit {
    /// The venue's own activity type, e.g. `MAKER_REBATE`.
    pub kind: String,
    pub amount: Decimal,
    pub credited_at: DateTime<Utc>,
    pub tx_hash: String,
}

/// A recorded venue credit as the API serves it.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct VenueIncomeRow {
    pub kind: String,
    pub amount: String,
    pub credited_at: String,
    pub tx_hash: String,
}

/// Record a venue credit once. Returns true when the row is new; the same
/// `(venue, tx_hash, kind)` seen again on a later poll is ignored.
pub async fn record_venue_credit(pool: &SqlitePool, venue: &str, c: &VenueCredit) -> anyhow::Result<bool> {
    let res = sqlx::query(
        "INSERT OR IGNORE INTO venue_income (venue, kind, amount, credited_at, tx_hash, recorded_at)
         VALUES (?, ?, ?, ?, ?, ?)"
    )
    .bind(venue)
    .bind(&c.kind)
    .bind(c.amount.to_string())
    .bind(c.credited_at.to_rfc3339())
    .bind(&c.tx_hash)
    .bind(Utc::now().to_rfc3339())
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Every recorded venue credit, newest first.
pub async fn venue_income_rows(pool: &SqlitePool) -> Vec<VenueIncomeRow> {
    sqlx::query_as::<_, VenueIncomeRow>(
        "SELECT kind, amount, credited_at, tx_hash FROM venue_income ORDER BY credited_at DESC"
    )
    .fetch_all(pool)
    .await
    .unwrap_or_else(|e| {
        warn!("⚠️ venue_income read failed: {}", e);
        Vec::new()
    })
}

/// How long a repeated snapshot is dropped for. Every squadron loop records
/// the whole account on its own 30 s dashboard sync, so an instance flying
/// five squadrons wrote five identical rows per sync (602 rows an hour on
/// production against 363 with one coin, B116). A figure the chart already
/// holds is not a new fact; one that changed is, whichever loop saw it first.
/// Shorter than the sync so a flat account still lands one row per sync: the
/// same sync's duplicates arrive within a second of each other.
pub const SNAPSHOT_REPEAT_SECS: u64 = 20;

/// The last snapshot written to each database file: when, and the three
/// figures as stored. Process-wide so the loops dedupe against each other,
/// keyed by file because Polymarket International keeps one database per
/// asset and two flat squadrons would otherwise write identical figures into
/// different tables, with the second shard's chart left empty.
type LastSnapshot = Option<(std::time::Instant, [String; 3])>;
/// What the writer remembers per database file: the last row written, and
/// since when a stepped reading has been waiting for a second reading. [B130]
#[derive(Default)]
struct SnapshotMemo {
    written: LastSnapshot,
    /// When a stepped reading was first held, and what it read.
    held: Option<(std::time::Instant, Decimal)>,
}
static LAST_SNAPSHOT: std::sync::Mutex<Option<std::collections::HashMap<std::path::PathBuf, SnapshotMemo>>> = std::sync::Mutex::new(None);

/// [B130] A reading whose total is further than this from the last written
/// snapshot is held until a reading [`SNAPSHOT_HOLD_SECS`] later still says
/// so. A venue's balance and positions endpoints are not one consistent
/// read: at a fill the holding shows before the debit, at a settlement the
/// payout shows before the holding leaves, and a sweep that lands in that
/// window reads cash plus holdings one stake too high. On production the
/// closing sniper's $20 stake drew four such spikes on the Portfolio
/// Overview chart in 48 hours (2026-11-27/28), each gone by the next
/// reading. A fee is cents and a 15-minute settlement about 30c, so those
/// land at once; an hourly settlement of a few dollars lands a reading late.
pub const SNAPSHOT_STEP_HOLD_USD: Decimal = Decimal::ONE;
/// How long a stepped reading waits for a confirming one. Longer than the
/// venue's inconsistency (a second or so, seen up to 3 s) and shorter than a
/// loop's sync beat, so a step is confirmed by the next beat, not the next
/// loop that happens to read inside the same gap.
pub const SNAPSHOT_HOLD_SECS: u64 = 15;

/// What to do with a reading of `total` given the last written total and
/// when a step was first seen. Pure. [B130]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StepVerdict {
    /// Write the row.
    Write,
    /// A step seen for the first time, or inside the hold: write nothing yet.
    Hold,
}
pub(crate) fn step_verdict(
    last_written_total: Option<Decimal>,
    held_since: Option<std::time::Instant>,
    total: Decimal,
    now: std::time::Instant,
    hold: std::time::Duration,
) -> StepVerdict {
    let Some(prev) = last_written_total else { return StepVerdict::Write };
    if (total - prev).abs() <= SNAPSHOT_STEP_HOLD_USD {
        return StepVerdict::Write;
    }
    match held_since {
        Some(at) if now.duration_since(at) >= hold => StepVerdict::Write,
        _ => StepVerdict::Hold,
    }
}

/// True when `values` repeat the last written snapshot inside the window, in
/// which case the row is not written. Pure: the caller notes a write with
/// [`note_snapshot`] once the row has landed, so a failed insert does not
/// silence the figure for a window.
pub(crate) fn snapshot_is_repeat(
    last: &LastSnapshot,
    values: &[String; 3],
    now: std::time::Instant,
    window: std::time::Duration,
) -> bool {
    matches!(last, Some((at, prev)) if prev == values && now.duration_since(*at) < window)
}

/// Record that `values` were written at `now`.
pub(crate) fn note_snapshot(last: &mut LastSnapshot, values: &[String; 3], now: std::time::Instant) {
    *last = Some((now, values.clone()));
}

fn with_snapshot_memo<R>(pool: &SqlitePool, f: impl FnOnce(&mut SnapshotMemo) -> R) -> R {
    let key = pool.connect_options().get_filename().to_path_buf();
    let mut guard = LAST_SNAPSHOT.lock().unwrap_or_else(|e| e.into_inner());
    f(guard.get_or_insert_with(Default::default).entry(key).or_default())
}

pub async fn record_pnl_snapshot(pool: &SqlitePool, session_pnl: Decimal, collateral: Decimal, total_value: Decimal) {
    let values = [session_pnl.to_string(), collateral.to_string(), total_value.to_string()];
    let window = std::time::Duration::from_secs(SNAPSHOT_REPEAT_SECS);
    let hold = std::time::Duration::from_secs(SNAPSHOT_HOLD_SECS);
    let now = std::time::Instant::now();
    // [B131] The row is noted in the memo HERE, before the insert, not after
    // it lands: the loops of six squadrons sync on one beat and all reached
    // the insert before any had noted its row, so three identical rows landed
    // in one second (2026-11-28 19:38:40, 8 us apart). Noting first makes the
    // check and the note one step under the lock, and a failed insert puts
    // the memo back so the figure is not silenced (see below).
    let mut reserved: Option<LastSnapshot> = None;
    let write = with_snapshot_memo(pool, |m| {
        if snapshot_is_repeat(&m.written, &values, now, window) {
            // Back at the written figure: whatever was held has reverted.
            m.held = None;
            return false;
        }
        let prev = m.written.as_ref().and_then(|(_, v)| v[2].parse::<Decimal>().ok());
        // Debug, not info: on Polymarket International two writers (the
        // status task, which values ghost rows, and the chain-sync task,
        // which does not) disagree by the ghost book every five minutes, so
        // the lines would say "held" and "not recorded" all day there.
        match step_verdict(prev, m.held.map(|(at, _)| at), total_value, now, hold) {
            StepVerdict::Write => {
                if let Some((at, held_total)) = m.held.take() {
                    let secs = now.duration_since(at).as_secs();
                    if (total_value - prev.unwrap_or(total_value)).abs() <= SNAPSHOT_STEP_HOLD_USD {
                        debug!("📈 P&L snapshot: a reading ${held_total:.2} held {secs}s ago is not recorded; this reading is back at ${total_value:.2}");
                    } else {
                        debug!("📈 P&L snapshot: the step to ${held_total:.2} held {secs}s ago stands; recording ${total_value:.2}");
                    }
                }
                reserved = Some(m.written.clone());
                note_snapshot(&mut m.written, &values, now);
                true
            }
            StepVerdict::Hold => {
                if m.held.is_none() {
                    m.held = Some((now, total_value));
                    debug!("📈 P&L snapshot held: total ${total_value:.2} steps from the last written ${:.2}; recorded once a reading {}s later still shows it",
                           prev.unwrap_or_default(), SNAPSHOT_HOLD_SECS);
                }
                false
            }
        }
    });
    if !write {
        return;
    }
    let ts = Utc::now().to_rfc3339();
    if let Err(e) = sqlx::query(
        "INSERT INTO pnl_snapshots (ts, session_pnl, collateral, total_value) VALUES (?, ?, ?, ?)"
    )
    .bind(&ts)
    .bind(&values[0])
    .bind(&values[1])
    .bind(&values[2])
    .execute(pool)
    .await {
        error!("❌ DB pnl_snapshot write failed: {}", e);
        // The row did not land: give the memo back its previous row, unless a
        // later reading has already been noted over ours.
        with_snapshot_memo(pool, |m| {
            if matches!(&m.written, Some((at, v)) if *at == now && *v == values) {
                m.written = reserved.take().flatten();
            }
        });
    }
}

#[cfg(test)]
mod snapshot_step_tests {
    use super::{step_verdict, StepVerdict::*, SNAPSHOT_HOLD_SECS};
    use rust_decimal_macros::dec;
    use std::time::{Duration, Instant};

    const HOLD: Duration = Duration::from_secs(SNAPSHOT_HOLD_SECS);

    /// The production spike of 2026-11-28 05:55Z: $172.96 written, a post-fill
    /// reading of $192.66, then $172.93 eighty seconds on.
    #[test]
    fn a_one_reading_step_is_held_and_the_revert_is_written() {
        let t0 = Instant::now();
        assert_eq!(step_verdict(None, None, dec!(172.96), t0, HOLD), Write, "first reading");
        assert_eq!(step_verdict(Some(dec!(172.96)), None, dec!(192.66), t0 + Duration::from_secs(30), HOLD), Hold);
        // Another loop reads inside the venue's gap: still held, not confirmed.
        assert_eq!(step_verdict(Some(dec!(172.96)), Some(t0 + Duration::from_secs(30)), dec!(192.66), t0 + Duration::from_secs(33), HOLD), Hold);
        // The revert, a fee away from the written figure, is written.
        assert_eq!(step_verdict(Some(dec!(172.96)), Some(t0 + Duration::from_secs(30)), dec!(172.93), t0 + Duration::from_secs(110), HOLD), Write);
    }

    /// An Anchor settlement of +$3.30 is a real step: held once, written by the
    /// next beat.
    #[test]
    fn a_step_that_lasts_is_written_after_the_hold() {
        let t0 = Instant::now();
        assert_eq!(step_verdict(Some(dec!(170.00)), None, dec!(173.30), t0, HOLD), Hold);
        assert_eq!(step_verdict(Some(dec!(170.00)), Some(t0), dec!(173.30), t0 + HOLD - Duration::from_secs(1), HOLD), Hold);
        assert_eq!(step_verdict(Some(dec!(170.00)), Some(t0), dec!(173.30), t0 + HOLD, HOLD), Write);
        // A step that kept moving is written too: the hold tests "reverted", not "unchanged".
        assert_eq!(step_verdict(Some(dec!(170.00)), Some(t0), dec!(175.10), t0 + HOLD, HOLD), Write);
    }

    /// Fees and a 15-minute settlement are under the tolerance and land at once.
    #[test]
    fn small_moves_are_written_at_once() {
        let t0 = Instant::now();
        assert_eq!(step_verdict(Some(dec!(170.00)), None, dec!(169.98), t0, HOLD), Write);
        assert_eq!(step_verdict(Some(dec!(170.00)), None, dec!(170.30), t0, HOLD), Write);
        assert_eq!(step_verdict(Some(dec!(170.00)), None, dec!(171.00), t0, HOLD), Write, "exactly the tolerance is not a step");
        assert_eq!(step_verdict(Some(dec!(170.00)), None, dec!(171.01), t0, HOLD), Hold);
    }

    /// Through the writer: the production spike never reaches the table and
    /// the revert does. Every in-memory pool has its own file name, so its
    /// memo is its own. Figures no other test writes.
    #[tokio::test]
    async fn the_spike_is_not_written_and_the_revert_is() {
        let pool = super::memory_pool_for_tests().await;
        let s = dec!(12.5501);
        super::record_pnl_snapshot(&pool, s, dec!(172.96), dec!(172.96)).await;
        super::record_pnl_snapshot(&pool, s + dec!(19.70), dec!(172.96), dec!(192.66)).await;
        super::record_pnl_snapshot(&pool, s - dec!(0.03), dec!(153.23), dec!(172.93)).await;
        let totals: Vec<String> = sqlx::query_scalar("SELECT total_value FROM pnl_snapshots WHERE session_pnl LIKE '12.5%' OR session_pnl LIKE '32.2%' ORDER BY id")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(totals, vec!["172.96".to_string(), "172.93".to_string()], "the $192.66 reading is held and then dropped");
    }

    /// [B131] Six loops syncing on one beat reach the writer together; the
    /// row is noted before the insert, so the second and third callers see a
    /// repeat even though the first insert has not landed yet.
    #[tokio::test]
    async fn concurrent_identical_readings_land_once() {
        let pool = super::memory_pool_for_tests().await;
        let s = dec!(61.0701);
        let v = dec!(731.5);
        tokio::join!(
            super::record_pnl_snapshot(&pool, s, v, v),
            super::record_pnl_snapshot(&pool, s, v, v),
            super::record_pnl_snapshot(&pool, s, v, v),
        );
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pnl_snapshots WHERE session_pnl = '61.0701'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
    }

    /// A held reading followed by the written figure again, inside the repeat
    /// window: the repeat is dropped as before and the hold is cleared with it.
    #[tokio::test]
    async fn a_repeat_of_the_written_row_clears_the_hold() {
        let pool = super::memory_pool_for_tests().await;
        let s = dec!(44.3301);
        super::record_pnl_snapshot(&pool, s, dec!(500.00), dec!(500.00)).await;
        super::record_pnl_snapshot(&pool, s + dec!(20), dec!(500.00), dec!(520.00)).await;
        super::record_pnl_snapshot(&pool, s, dec!(500.00), dec!(500.00)).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pnl_snapshots WHERE session_pnl LIKE '44.33%' OR session_pnl LIKE '64.33%'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
        super::with_snapshot_memo(&pool, |m| assert!(m.held.is_none(), "the repeat cleared the hold"));
    }
}
#[cfg(test)]
mod snapshot_repeat_tests {
    use super::{note_snapshot, snapshot_is_repeat, LastSnapshot};
    use std::time::{Duration, Instant};

    fn v(a: &str, b: &str, c: &str) -> [String; 3] { [a.into(), b.into(), c.into()] }

    /// The write path: check, and note the write when the row would land.
    fn write(last: &mut LastSnapshot, values: &[String; 3], now: Instant, w: Duration) -> bool {
        let repeat = snapshot_is_repeat(last, values, now, w);
        if !repeat { note_snapshot(last, values, now); }
        repeat
    }

    #[test]
    fn first_write_and_changed_figures_are_kept() {
        let mut last = None;
        let t0 = Instant::now();
        let w = Duration::from_secs(30);
        assert!(!write(&mut last, &v("1", "100", "101"), t0, w), "first snapshot is written");
        assert!(!write(&mut last, &v("1", "100", "102"), t0 + Duration::from_secs(1), w), "a changed total is a new fact");
        assert!(!write(&mut last, &v("2", "100", "102"), t0 + Duration::from_secs(2), w), "a changed session P&L too");
    }

    #[test]
    fn same_figures_inside_the_window_are_dropped_then_kept_after_it() {
        let mut last = None;
        let t0 = Instant::now();
        let w = Duration::from_secs(30);
        let same = v("2.8351", "114.6628", "114.6628");
        assert!(!write(&mut last, &same, t0, w));
        assert!(write(&mut last, &same, t0 + Duration::from_secs(2), w), "second squadron's identical row is dropped");
        assert!(write(&mut last, &same, t0 + Duration::from_secs(29), w), "fifth squadron's too");
        assert!(!write(&mut last, &same, t0 + Duration::from_secs(30), w), "the next sync writes the flat figure again");
        assert!(write(&mut last, &same, t0 + Duration::from_secs(31), w), "and its repeats are dropped from that write, not the first");
    }

    #[test]
    fn a_change_resets_the_window() {
        let mut last = None;
        let t0 = Instant::now();
        let w = Duration::from_secs(30);
        assert!(!write(&mut last, &v("1", "1", "1"), t0, w));
        assert!(!write(&mut last, &v("1", "1", "2"), t0 + Duration::from_secs(10), w));
        assert!(write(&mut last, &v("1", "1", "2"), t0 + Duration::from_secs(39), w), "window counts from the changed write");
        assert!(!write(&mut last, &v("1", "1", "1"), t0 + Duration::from_secs(12), w), "going back to an earlier figure is still a change");
    }

    #[test]
    fn a_failed_write_does_not_silence_the_figure() {
        let mut last = None;
        let t0 = Instant::now();
        let w = Duration::from_secs(20);
        let same = v("1", "1", "1");
        // The check passes but the insert fails, so nothing is noted...
        assert!(!snapshot_is_repeat(&last, &same, t0, w));
        // ...and the next loop's identical figure is still written.
        assert!(!snapshot_is_repeat(&last, &same, t0 + Duration::from_secs(1), w));
    }

    #[tokio::test]
    async fn shards_dedupe_separately() {
        // Two databases, the same flat figures: both charts get their row.
        let a = super::memory_pool_for_tests().await;
        let b = super::memory_pool_for_tests().await;
        let x = rust_decimal_macros::dec!(0.0);
        let y = rust_decimal_macros::dec!(5_513.2201);
        super::record_pnl_snapshot(&a, x, y, y).await;
        super::record_pnl_snapshot(&b, x, y, y).await;
        for p in [&a, &b] {
            let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pnl_snapshots WHERE collateral = '5513.2201'")
                .fetch_one(p).await.unwrap();
            assert_eq!(n, 1);
        }
    }

    #[tokio::test]
    async fn identical_rows_from_several_loops_land_once() {
        let pool = super::memory_pool_for_tests().await;
        // Figures no other test writes, so the process-wide memory cannot
        // mistake them for a repeat of someone else's row.
        let a = rust_decimal_macros::dec!(7.7701);
        let b = rust_decimal_macros::dec!(9_301.4477);
        for _ in 0..5 { super::record_pnl_snapshot(&pool, a, b, b).await; }
        super::record_pnl_snapshot(&pool, a, b, b + rust_decimal_macros::dec!(0.01)).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pnl_snapshots WHERE session_pnl = '7.7701'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "five identical syncs write one row; the changed total writes the second");
    }
}

// ─── Config KV store ─────────────────────────────────────────────────────────

/// Read a config value by key. Returns None if not present.
pub async fn config_get(pool: &SqlitePool, key: &str) -> Option<String> {
    let row = sqlx::query("SELECT value FROM config WHERE key = ?")
        .bind(key)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()?;

    row.try_get::<String, _>(0).ok()
}

/// Upsert a config key-value pair with the current timestamp.
pub async fn config_set(pool: &SqlitePool, key: &str, value: &str) {
    let ts = Utc::now().to_rfc3339();
    if let Err(e) = sqlx::query(
        "INSERT INTO config (key, value, updated_at) VALUES (?, ?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at"
    )
    .bind(key)
    .bind(value)
    .bind(&ts)
    .execute(pool)
    .await {
        error!("❌ DB config_set failed [{}]: {}", key, e);
    }
}

// ─── Squadron config helpers ─────────────────────────────────────────────────

/// Squadrons that have a config row, with the market class each was classified
/// as — the set the LLM advisor runs a pass over.
///
/// Reads the DB rather than the CAG registry so the advisor needs no handle on
/// the running fleet, and so a squadron that has rotated markets but kept its
/// config is still advised.
pub async fn list_squadron_configs(pool: &SqlitePool) -> Vec<(String, String)> {
    sqlx::query("SELECT squadron_id, market_class FROM squadron_configs ORDER BY squadron_id")
        .fetch_all(pool).await.ok()
        .map(|rows| rows.into_iter().filter_map(|r| {
            Some((r.try_get::<String, _>(0).ok()?, r.try_get::<String, _>(1).unwrap_or_else(|_| "unknown".into())))
        }).collect())
        .unwrap_or_default()
}

/// Load a squadron's config from the `squadron_configs` table.
/// Returns None if the squadron has no stored config yet.
pub async fn squadron_config_get(pool: &SqlitePool, squadron_id: &str) -> Option<String> {
    let row = sqlx::query("SELECT config_json FROM squadron_configs WHERE squadron_id = ?")
        .bind(squadron_id)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()?;

    row.try_get::<String, _>(0).ok()
}

/// Save or update a squadron's config in the `squadron_configs` table.
pub async fn squadron_config_set(pool: &SqlitePool, squadron_id: &str, config_json: &str) {
    let ts = Utc::now().to_rfc3339();
    if let Err(e) = sqlx::query(
        "INSERT INTO squadron_configs (squadron_id, config_json, created_at, updated_at)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(squadron_id) DO UPDATE SET
            config_json = excluded.config_json,
            updated_at = excluded.updated_at"
    )
    .bind(squadron_id)
    .bind(config_json)
    .bind(&ts)
    .bind(&ts)
    .execute(pool)
    .await {
        error!("❌ DB squadron_config_set failed [{}]: {}", squadron_id, e);
    }
}

/// [E102a] Squadron ids whose config rows were created before `cutoff`
/// (RFC 3339, as `created_at` is stored).
pub async fn squadron_configs_created_before(pool: &SqlitePool, cutoff: &str) -> Vec<String> {
    sqlx::query_scalar::<_, String>("SELECT squadron_id FROM squadron_configs WHERE created_at < ? ORDER BY squadron_id")
        .bind(cutoff)
        .fetch_all(pool).await
        .unwrap_or_default()
}

/// List all squadron IDs that have stored configs.
pub async fn squadron_config_list(pool: &SqlitePool) -> Vec<String> {
    sqlx::query("SELECT squadron_id FROM squadron_configs ORDER BY created_at DESC")
        .fetch_all(pool)
        .await
        .ok()
        .map(|rows| {
            rows.into_iter()
                .filter_map(|row| row.try_get::<String, _>(0).ok())
                .collect()
        })
        .unwrap_or_default()
}

// ─── Market taxonomy queries ─────────────────────────────────────────────────

/// Resolve the **implemented** raptor kinds linked to a market class.
/// Roadmapped raptors (`implemented = 0`) are excluded so callers only see
/// signal sources that actually exist today.
pub async fn raptors_for_class(pool: &SqlitePool, class: &str) -> Vec<String> {
    sqlx::query(
        "SELECT r.id FROM market_class_raptor m
         JOIN raptor_kind r ON r.id = m.raptor_kind
         WHERE m.market_class = ? AND r.implemented = 1
         ORDER BY r.id"
    )
    .bind(class)
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect())
    .unwrap_or_default()
}

/// Resolve the viper kinds linked to a market class.
pub async fn vipers_for_class(pool: &SqlitePool, class: &str) -> Vec<String> {
    let mut kinds: Vec<String> = sqlx::query(
        "SELECT viper_kind FROM market_class_viper WHERE market_class = ? ORDER BY viper_kind"
    )
    .bind(class)
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect())
    .unwrap_or_default();
    // [E86] Operator scripts that declare this class, from the loaded set
    // rather than taxonomy rows: a script is a file on the data volume, and a
    // row would outlive its deletion. Never on a Helm squadron.
    kinds.extend(
        crate::vipers::scripted::store::names_for_class(class)
            .iter().map(|n| crate::vipers::scripted::store::kind_of(n).to_string()),
    );
    kinds
}

/// Resolve the raptor kinds linked to a market class with full info.
/// Returns (id, display, implemented) tuples.
pub async fn raptors_for_class_full(pool: &SqlitePool, class: &str) -> Vec<(String, String, bool)> {
    sqlx::query(
        "SELECT r.id, r.display, r.implemented FROM market_class_raptor m
         JOIN raptor_kind r ON r.id = m.raptor_kind
         WHERE m.market_class = ?
         ORDER BY r.id"
    )
    .bind(class)
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| {
        let id = r.try_get::<String, _>(0).ok()?;
        let display = r.try_get::<String, _>(1).ok()?;
        let implemented = r.try_get::<i32, _>(2).ok()? == 1;
        Some((id, display, implemented))
    }).collect())
    .unwrap_or_default()
}

/// Resolve the viper kinds linked to a market class with full info.
/// Returns (id, display, venue_agnostic) tuples.
pub async fn vipers_for_class_full(pool: &SqlitePool, class: &str) -> Vec<(String, String, bool)> {
    sqlx::query(
        "SELECT v.id, v.display, v.venue_agnostic FROM market_class_viper m
         JOIN viper_kind v ON v.id = m.viper_kind
         WHERE m.market_class = ?
         ORDER BY v.id"
    )
    .bind(class)
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| {
        let id = r.try_get::<String, _>(0).ok()?;
        let display = r.try_get::<String, _>(1).ok()?;
        let venue_agnostic = r.try_get::<i32, _>(2).ok()? == 1;
        Some((id, display, venue_agnostic))
    }).collect())
    .unwrap_or_default()
}

// ─── Deployment Queue (Admiral Adama extension) ──────────────────────────────

/// Queue a user-requested squadron deployment.
///
/// The CAG will periodically poll the `deployment_queue` table and spawn
/// squadrons for pending requests.
pub async fn queue_deployment(
    deployment_id: &str,
    market_id: &str,
    market_type: &str,
    // Operator-chosen name; "" when they did not supply one.
    name: &str,
    raptors: &[String],
    vipers: &[String],
    viper_budgets: &std::collections::HashMap<String, f64>,
) -> Result<()> {
    let Some(pool) = pool() else {
        return Err(anyhow::anyhow!("DB pool not initialized"));
    };
    
    let raptors_json = serde_json::to_string(raptors)?;
    let vipers_json = serde_json::to_string(vipers)?;
    let budgets_json = if viper_budgets.is_empty() {
        None
    } else {
        Some(serde_json::to_string(viper_budgets)?)
    };
    
    sqlx::query(
        "INSERT INTO deployment_queue (id, market_id, market_type, raptors, vipers, viper_budgets, status, name)
         VALUES (?, ?, ?, ?, ?, ?, 'pending', ?)"
    )
    .bind(deployment_id)
    .bind(market_id)
    .bind(market_type)
    .bind(&raptors_json)
    .bind(&vipers_json)
    .bind(&budgets_json)
    .bind(name)
    .execute(pool).await?;
    
    info!(deployment_id, market_id, market_type, "📋 Deployment request queued");
    Ok(())
}

/// One pending squadron-deployment request from the `deployment_queue` table.
#[derive(Debug, Clone)]
pub struct PendingDeployment {
    pub id: String,
    pub market_id: String,
    pub market_type: String,
    pub raptors: Vec<String>,
    pub vipers: Vec<String>,
    /// Per-viper capital budgets (viper kind → max-exposure USDC) set at deploy time.
    pub viper_budgets: std::collections::HashMap<String, f64>,
    /// Operator-chosen name; empty when they did not supply one.
    pub name: String,
}

/// Return interrupted deployments to the queue so they are picked up again.
///
/// A deployment is marked 'active' while a task trades it. That task dies with
/// the process, but the row does not — and `fetch_pending_deployments` only
/// returns 'pending', so after any restart the squadron simply never came back.
/// The Control Tower restarts the engine for ordinary config changes, so an
/// operator would have lost every deployed squadron without being told.
///
/// Called once at processor startup, when no deployment task can be running by
/// definition. Rows already 'completed' or 'failed' are left alone.
pub async fn requeue_interrupted_deployments() -> u64 {
    let Some(pool) = pool() else { return 0 };
    match sqlx::query(
        "UPDATE deployment_queue SET status = 'pending'
         WHERE status IN ('active', 'processing')"
    ).execute(pool).await {
        Ok(r) => r.rows_affected(),
        Err(e) => {
            warn!("Could not requeue interrupted deployments: {e}");
            0
        }
    }
}

/// Every viper kind, as seeded into `viper_kind`.
///
/// Public because adding a viper means touching more than this table: the deploy
/// budget router in `cag::adama` needs a matching arm, and a kind seeded without
/// one has its operator-chosen budget silently dropped in favor of the
/// compile-time default while the deploy UI reports success. FairValue shipped
/// exactly that way. A test in `cag::adama` pins the two lists together.
pub const VIPER_KINDS: &[(&str, &str, i32)] = &[
    ("arbitrage",    "Arbitrage",     1),
    ("maker",        "Maker",         1),
    ("momentum",     "Momentum",      0),
    ("gboost",       "GBoost",        0),
    ("basis",        "Basis",         0),
    ("time_decay",   "TimeDecay",     0),
    ("trendcapture", "TrendReversal", 0),
    ("convergence",  "Convergence",   0),
    ("fairvalue",    "FairValue",     0),
    // Sports-only, and not venue-agnostic: it prices from the bookmaker
    // consensus board, which exists for Polymarket International moneylines.
    ("bookline",     "Bookline",      0),
    // Market-anchored gamma on hourly crypto markets; needs a strike, an
    // oracle and a vol estimate, so crypto only.
    ("anchor",       "Anchor",        0),
    // [E132] The favorite in the last minutes of a 15-minute crypto market,
    // held to settlement; crypto only.
    ("sniper",       "Closing Sniper", 0),
    // The operator's own position, managed from the book alone, on any venue.
    // Carried by the `helm` class and by nothing else; see `vipers::helm_impl`.
    (crate::vipers::helm_impl::KIND, "Helm", 1),
];


/// Deployments that currently have a squadron: `(squadron_id, market_id, market_type)`.
/// The Markets page joins these onto the venue's live list so a market the
/// engine is flying carries its squadron, and a flown market the venue list
/// omitted (under the liquidity floor, or past the expiry window) still appears.
pub async fn active_deployments(pool: &SqlitePool) -> Vec<(String, String, String)> {
    sqlx::query(
        "SELECT squadron_id, market_id, LOWER(market_type) FROM deployment_queue
         WHERE status IN ('active', 'deployed', 'processing')
           AND squadron_id IS NOT NULL AND squadron_id <> ''
         ORDER BY created_at DESC"
    )
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| Some((
        r.try_get::<String, _>(0).ok()?,
        r.try_get::<String, _>(1).ok()?,
        r.try_get::<String, _>(2).ok()?,
    ))).collect())
    .unwrap_or_default()
}

/// One fill event on a market, from the `entries` log.
#[derive(Debug, Clone, Serialize)]
pub struct MarketEntryRow {
    pub ts: String,
    pub strategy: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub entry_price: String,
    pub shares: String,
}

/// What DRADIS did on one market: fills, round trips and what it still holds.
///
/// `trades` rows carry only the market NAME (the table predates token ids), so
/// they match by name; entries and open positions match by name or by either
/// token id. A market renamed by the venue loses its older trades here, which
/// the page says in its caption rather than hiding.
#[derive(Debug, Default, Serialize)]
pub struct MarketActivity {
    pub entries: Vec<MarketEntryRow>,
    pub trades: Vec<TradeRow>,
    pub open_positions: Vec<OpenPositionRow>,
}

impl MarketActivity {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.trades.is_empty() && self.open_positions.is_empty()
    }
}

/// The activity on one market in one shard. Callers run it over `all_pools()`
/// and concatenate, since sports and politics squadrons write to their own.
pub async fn market_activity(pool: &SqlitePool, market_name: &str, tokens: &[&str]) -> MarketActivity {
    let tok = |i: usize| tokens.get(i).copied().unwrap_or("").to_string();
    let (t0, t1) = (tok(0), tok(1));
    let entries = sqlx::query(
        "SELECT ts, strategy, token_id, market, side, entry_price, shares FROM entries
         WHERE market = ? OR token_id IN (?, ?) ORDER BY ts DESC LIMIT 50"
    )
    .bind(market_name).bind(&t0).bind(&t1)
    .fetch_all(pool).await
    .map(|rows| rows.into_iter().filter_map(|r| Some(MarketEntryRow {
        ts: r.try_get::<String, _>(0).ok()?,
        strategy: r.try_get::<String, _>(1).ok()?,
        token_id: r.try_get::<String, _>(2).ok()?,
        market: r.try_get::<String, _>(3).ok()?,
        side: r.try_get::<String, _>(4).ok()?,
        entry_price: r.try_get::<String, _>(5).ok()?,
        shares: r.try_get::<String, _>(6).ok()?,
    })).collect())
    .unwrap_or_default();
    let trades = match sqlx::query(&format!(
        "SELECT {TRADE_ROW_COLUMNS}
         FROM trades WHERE market = ? ORDER BY ts DESC LIMIT 50"
    ))
    .bind(market_name)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB market_activity trades failed: {}", e); vec![] }
    };
    let open_positions = get_open_positions(pool).await.into_iter()
        .filter(|p| p.market == market_name || (!t0.is_empty() && p.token_id == t0) || (!t1.is_empty() && p.token_id == t1))
        .collect();
    MarketActivity { entries, trades, open_positions }
}

/// Fetch pending deployment requests from the queue.
/// Market classes that already have a deployment the engine has not finished with.
///
/// Covers every non-terminal status, not just `pending`. The auto-deploy seeder
/// needs this rather than `fetch_pending_deployments`: a row is 'processing'
/// from the moment the processor claims it until its squadron is registered
/// with the CAG, and during that window the class appears in neither the
/// pending queue nor the squadron list. Deduping on pending alone would seed a
/// second squadron for a class that is already starting one.
/// Market ids that already have a deployment the engine has not finished with.
///
/// The squadron registry records a market's *question*, never its id, so a
/// "is this market already deployed" check cannot be answered from the registry
/// — comparing a question against a ticker silently never matches. The queue is
/// the only place the id is recorded, so the check belongs here.
pub async fn deployment_markets_in_flight(pool: &SqlitePool) -> Vec<String> {
    sqlx::query(
        "SELECT DISTINCT market_id FROM deployment_queue
         WHERE status IN ('pending', 'processing', 'active')"
    )
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect())
    .unwrap_or_default()
}

pub async fn deployment_classes_in_flight(pool: &SqlitePool) -> Vec<String> {
    sqlx::query(
        "SELECT DISTINCT LOWER(market_type) FROM deployment_queue
         WHERE status IN ('pending', 'processing', 'active')"
    )
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect())
    .unwrap_or_default()
}

pub async fn fetch_pending_deployments() -> Vec<PendingDeployment> {
    let Some(pool) = pool() else {
        return Vec::new();
    };
    
    sqlx::query(
        "SELECT id, market_id, market_type, raptors, vipers, viper_budgets, name FROM deployment_queue
         WHERE status = 'pending' ORDER BY created_at ASC LIMIT 10"
    )
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| {
        let id = r.try_get::<String, _>(0).ok()?;
        let market_id = r.try_get::<String, _>(1).ok()?;
        let market_type = r.try_get::<String, _>(2).ok()?;
        let raptors_json = r.try_get::<String, _>(3).ok()?;
        let vipers_json = r.try_get::<String, _>(4).ok()?;
        let budgets_json = r.try_get::<Option<String>, _>(5).ok().flatten();
        let raptors: Vec<String> = serde_json::from_str(&raptors_json).ok()?;
        let vipers: Vec<String> = serde_json::from_str(&vipers_json).ok()?;
        let viper_budgets = budgets_json
            .and_then(|j| serde_json::from_str(&j).ok())
            .unwrap_or_default();
        let name = r.try_get::<String, _>(6).unwrap_or_default();
        Some(PendingDeployment { id, market_id, market_type, raptors, vipers, viper_budgets, name })
    }).collect())
    .unwrap_or_default()
}

/// Update deployment status in the queue.
///
/// `squadron_id` is set when given and **kept** when `None`. It used to be
/// overwritten with whatever was passed, and every caller passed `None`, so
/// the column was null on all 39 rows production had ever written — including
/// deployments that had reached `completed` — while the Take-the-Helm modal
/// polled it and hung. The runner that spawns the squadron records the id
/// (`set_deployment_squadron`); the processor's own status writes must not
/// erase it. `error` keeps its old semantics: each status write replaces it.
pub async fn update_deployment_status(
    deployment_id: &str,
    status: &str,
    squadron_id: Option<&str>,
    error: Option<&str>,
) -> Result<()> {
    let Some(pool) = pool() else {
        return Err(anyhow::anyhow!("DB pool not initialized"));
    };
    update_deployment_status_in(pool, deployment_id, status, squadron_id, error).await
}

/// `update_deployment_status` against an explicit pool, for tests.
pub async fn update_deployment_status_in(
    pool: &SqlitePool,
    deployment_id: &str,
    status: &str,
    squadron_id: Option<&str>,
    error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE deployment_queue
         SET status = ?, squadron_id = COALESCE(?, squadron_id), error = ?, updated_at = datetime('now')
         WHERE id = ?"
    )
    .bind(status)
    .bind(squadron_id)
    .bind(error)
    .bind(deployment_id)
    .execute(pool).await?;

    info!(deployment_id, status, "📋 Deployment status updated");
    Ok(())
}

/// Record which squadron a deployment produced, the moment the runner knows
/// its id. Every `DeploymentRunner` calls this at spawn (a test in
/// `venues::deployment` pins that), so `/api/deployments` can answer "which
/// squadron is mine?" — the question the Take-the-Helm modal polls on — and
/// so anything keyed by squadron id (the Helm intent's market id lookup) finds
/// its row.
pub async fn set_deployment_squadron(deployment_id: &str, squadron_id: &str) {
    let Some(pool) = pool() else {
        warn!("📋 Deployment {deployment_id}: no DB pool, squadron id {squadron_id} not recorded");
        return;
    };
    if let Err(e) = set_deployment_squadron_in(pool, deployment_id, squadron_id).await {
        warn!("📋 Deployment {deployment_id}: could not record squadron id {squadron_id}: {e}");
    }
}

/// `set_deployment_squadron` against an explicit pool, for tests.
pub async fn set_deployment_squadron_in(pool: &SqlitePool, deployment_id: &str, squadron_id: &str) -> Result<()> {
    sqlx::query("UPDATE deployment_queue SET squadron_id = ?, updated_at = datetime('now') WHERE id = ?")
        .bind(squadron_id)
        .bind(deployment_id)
        .execute(pool).await?;
    info!(deployment_id, squadron_id, "📋 Deployment produced squadron");
    Ok(())
}

/// `deployment_squadron_in` against the global pool.
pub async fn deployment_squadron(deployment_id: &str) -> Option<String> {
    let pool = pool()?;
    deployment_squadron_in(pool, deployment_id).await
}

/// The squadron a deployment produced, if the runner has recorded it yet.
pub async fn deployment_squadron_in(pool: &SqlitePool, deployment_id: &str) -> Option<String> {
    sqlx::query_scalar::<_, Option<String>>("SELECT squadron_id FROM deployment_queue WHERE id = ?")
        .bind(deployment_id)
        .fetch_optional(pool).await.ok().flatten().flatten()
        .filter(|s| !s.is_empty())
}

/// Fetch all deployments from the queue (for status endpoint).
/// Returns: (id, market_id, market_type, raptors, vipers, status, squadron_id, error, created_at)
pub async fn fetch_all_deployments() -> Vec<(String, String, String, Vec<String>, Vec<String>, String, Option<String>, Option<String>, String)> {
    let Some(pool) = pool() else {
        return Vec::new();
    };
    
    sqlx::query(
        "SELECT id, market_id, market_type, raptors, vipers, status, squadron_id, error, created_at 
         FROM deployment_queue ORDER BY created_at DESC LIMIT 50"
    )
    .fetch_all(pool).await.ok()
    .map(|rows| rows.into_iter().filter_map(|r| {
        let id = r.try_get::<String, _>(0).ok()?;
        let market_id = r.try_get::<String, _>(1).ok()?;
        let market_type = r.try_get::<String, _>(2).ok()?;
        let raptors_json = r.try_get::<String, _>(3).ok()?;
        let vipers_json = r.try_get::<String, _>(4).ok()?;
        let status = r.try_get::<String, _>(5).ok()?;
        let squadron_id = r.try_get::<Option<String>, _>(6).ok()?;
        let error = r.try_get::<Option<String>, _>(7).ok()?;
        let created_at = r.try_get::<String, _>(8).ok()?;
        let raptors: Vec<String> = serde_json::from_str(&raptors_json).ok()?;
        let vipers: Vec<String> = serde_json::from_str(&vipers_json).ok()?;
        Some((id, market_id, market_type, raptors, vipers, status, squadron_id, error, created_at))
    }).collect())
    .unwrap_or_default()
}

/// Classify a market into a `market_class` id using the seeded rule table.
///
/// Resolution order (highest-confidence first, by ascending `priority`):
///   1. `category`     — exact case-insensitive match on the venue's category.
///   2. `symbol_token` — the pattern appears as a `-`/`_` delimited token in
///                       any leg symbol (e.g. `nfl` in `aec-nfl-lac-ten-…`).
///   3. `slug`         — the pattern appears anywhere in the slug.
///
/// Falls back to `"unknown"`, which maps only to the venue-agnostic vipers —
/// so a misclassified or brand-new market still trades safely (arbitrage/maker)
/// and can never enable a domain strategy that doesn't fit it.
pub async fn classify_market(
    pool: &SqlitePool,
    category: &str,
    symbols: &[&str],
    slug: &str,
) -> String {
    let rows = sqlx::query(
        "SELECT pattern, match_kind, market_class FROM market_class_rule
         ORDER BY priority ASC, id ASC"
    ).fetch_all(pool).await.unwrap_or_default();

    let cat = category.to_ascii_lowercase();
    let slug_l = slug.to_ascii_lowercase();
    // Tokenise every leg symbol on '-' and '_' for symbol_token matching.
    let tokens: std::collections::HashSet<String> = symbols.iter()
        .flat_map(|s| s.to_ascii_lowercase()
            .split(['-', '_'])
            .map(|t| t.to_string())
            .collect::<Vec<_>>())
        .collect();

    for row in rows {
        let pattern = row.try_get::<String, _>(0).unwrap_or_default().to_ascii_lowercase();
        let kind    = row.try_get::<String, _>(1).unwrap_or_default();
        let class   = row.try_get::<String, _>(2).unwrap_or_default();
        let hit = match kind.as_str() {
            "category"     => !cat.is_empty() && cat == pattern,
            "symbol_token" => tokens.contains(&pattern),
            "slug"         => !slug_l.is_empty() && slug_l.contains(&pattern),
            _ => false,
        };
        if hit {
            return class;
        }
    }
    "unknown".to_string()
}

/// Persist the resolved market class onto a squadron's `squadron_configs` row.
/// No-op if the row does not exist yet (seed the config first).
pub async fn set_squadron_market_class(pool: &SqlitePool, squadron_id: &str, class: &str) {
    if let Err(e) = sqlx::query("UPDATE squadron_configs SET market_class = ? WHERE squadron_id = ?")
        .bind(class)
        .bind(squadron_id)
        .execute(pool)
        .await
    {
        error!("❌ DB set_squadron_market_class failed [{}]: {}", squadron_id, e);
    }
}

/// Read the resolved market class for a squadron from its `squadron_configs`
/// row. Returns `None` if the squadron has no row (or no class persisted yet).
pub async fn get_squadron_market_class(pool: &SqlitePool, squadron_id: &str) -> Option<String> {
    sqlx::query("SELECT market_class FROM squadron_configs WHERE squadron_id = ?")
        .bind(squadron_id)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .and_then(|row| row.try_get::<String, _>(0).ok())
        .filter(|c| !c.is_empty())
}

// ─── Config history (audit log) ──────────────────────────────────────────────

/// Record a config change to the append-only audit log.
///
/// `changed_by` should be one of:
///   - `"operator"`        — human changed via Control Tower PATCH /api/config
///   - `"llm_advisor"`     — LLM recommendation applied manually by operator
///   - `"startup_default"` — first write of compile-time defaults at startup
///
/// Both `old_value` and `new_value` are full JSON snapshots of `DynamicConfig`,
/// so the entire parameter set is recoverable at any point in time.
pub async fn record_config_change(
    pool: &SqlitePool,
    changed_by: &str,
    param_name: &str,
    old_value: Option<&str>,
    new_value: &str,
) {
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    if let Err(e) = sqlx::query(
        "INSERT INTO config_history (ts, session_id, changed_by, param_name, old_value, new_value)
         VALUES (?, ?, ?, ?, ?, ?)"
    )
    .bind(&ts)
    .bind(sid)
    .bind(changed_by)
    .bind(param_name)
    .bind(old_value)
    .bind(new_value)
    .execute(pool)
    .await {
        error!("❌ DB config_history write failed: {}", e);
    }
}

/// Thin the five-second `session_start_snapshot` rows an earlier build wrote.
///
/// Until 1.5.3 `DynamicConfig::load_or_default` recorded a 12 KB startup snapshot
/// on every call, and the auto-deploy seeder called it every 5 s while a class
/// had nothing to seed, so an idle sports slot wrote 17,000 rows a day. A
/// customer's 8-day-old ledger was 1.1 GB with 67 trades; its backup was 125 MB
/// and its restore slow. Keeps the newest snapshot of each session (the rows an
/// old build wrote every 5 s all carry that process's session id), which is
/// exactly the one row per session the record was meant to be, and leaves every
/// other row (operator changes, static snapshots, squadron configs) alone. Runs
/// at every start and is a no-op once the history is thin: a build that writes
/// one row per session has nothing for it to remove. The freed pages stay in the
/// file until the next `VACUUM`; a backup already compacts (`VACUUM INTO`), so
/// backups shrink immediately.
///
/// Returns the number of rows removed.
pub async fn prune_startup_snapshots(pool: &SqlitePool) -> u64 {
    match sqlx::query(
        "DELETE FROM config_history
          WHERE changed_by = 'startup_dynamic' AND param_name = 'session_start_snapshot'
            AND id NOT IN (
                SELECT MAX(id) FROM config_history
                 WHERE changed_by = 'startup_dynamic' AND param_name = 'session_start_snapshot'
                 GROUP BY session_id)"
    )
    .execute(pool)
    .await
    {
        Ok(r) => r.rows_affected(),
        Err(e) => {
            warn!("⚠️  config_history: could not prune startup snapshots: {e}");
            0
        }
    }
}

// ─── Static config snapshot ──────────────────────────────────────────────────

/// Serializable snapshot of the compile-time constants in `config.rs`.
///
/// All fields are `String` (for Decimal) or primitive types so the struct is
/// trivially serializable without bringing extra dependencies into `db.rs`.
/// Stored as a JSON blob in `config_history` so operators can diff consecutive
/// sessions to see exactly what changed between two compiles.
#[derive(Serialize)]
struct StaticConfigSnapshot<'a> {
    // Global
    ghost_mode:                        bool,
    enable_momentum_trading:           bool,
    enable_arbitrage_trading:          bool,
    enable_maker_trading:              bool,
    enable_telegram:                   bool,
    enable_x:                          bool,
    // Risk / exposure
    max_exposure_per_token_usdc:       String,
    min_hourly_market_vol24h:          f64,
    momentum_max_exposure_usdc:        String,
    maker_max_exposure_usdc:           String,
    arbitrage_max_exposure_usdc:       String,
    time_decay_max_exposure_usdc:      String,
    // Momentum signals
    btc_momentum_threshold:            String,
    eth_momentum_threshold:            String,
    sol_momentum_threshold:            String,
    momentum_window_secs:              u64,
    momentum_short_window_secs:        u64,
    momentum_short_window_fraction:    String,
    momentum_confirmation_ticks:       u32,
    momentum_kelly_max_multiplier:     String,
    momentum_min_trade_size_usdc:      String,
    momentum_max_trade_size_usdc:      String,
    max_momentum_entry_price:          String,
    max_momentum_crossing_entry_price: String,
    momentum_obi_adverse_block:        String,
    momentum_target_profit_pct:        String,
    momentum_stop_loss_pct:            String,
    momentum_reversal_ratio:           String,
    momentum_min_hold_secs_before_reversal: i64,
    momentum_window_bearish_block:     String,
    momentum_window_bullish_block:     String,
    momentum_max_entry_ask_sum:        String,
    momentum_take_profit_ceiling:      String,
    momentum_acceleration_bypass_multiplier: String,
    momentum_decay_exit_fraction:      String,
    btc_strike_buffer:                 String,
    eth_strike_buffer:                 String,
    sol_strike_buffer:                 String,
    // Maker
    maker_max_entry_price:             String,
    maker_min_spread:                  String,
    maker_bid_buffer:                  String,
    maker_min_secs_to_expiry:          i64,
    maker_velocity_bias_threshold:     String,
    // Arbitrage
    arbitrage_profit_threshold:        String,
    max_sum_price_for_entry:           String,
    arbitrage_position_size_usdc:      String,
    early_exit_combined_bid_threshold: String,
    // Order execution
    min_order_shares:                  String,
    min_order_usdc:                    String,
    min_liquidity_fill_ratio:          String,
    buy_price_offset:                  String,
    sell_price_offset:                 String,
    max_buy_limit_price:               String,
    // LLM Advisor
    enable_llm_advisor:                bool,
    llm_advisor_interval_secs:         u64,
    llm_advisor_trades_lookback:       i64,
    llm_ollama_url:                    &'a str,
    llm_ollama_model:                  &'a str,
}

/// Snapshot the compile-time constants from `config.rs` into `config_history`.
///
/// Called once per process start (right after `init_session`) so there is always
/// a complete record of the compiled trading parameters that were active during
/// every session.  Unlike `DynamicConfig`, these values can _only_ change when the
/// developer edits `config.rs` and recompiles — so diffing consecutive
/// `startup_static` rows across sessions immediately reveals what was changed.
///
/// The row is tagged `changed_by = "startup_static"`,
/// `param_name = "static_config_snapshot"`, and carries the full JSON in `new_value`.
/// `old_value` is always NULL — the audit trail lets callers read the previous
/// session's row to build a diff if they need one.
pub async fn record_static_config_snapshot(pool: &SqlitePool) {
    let snap = StaticConfigSnapshot {
        ghost_mode:                        config::GHOST_MODE,
        enable_momentum_trading:           config::ENABLE_MOMENTUM_TRADING,
        enable_arbitrage_trading:          config::ENABLE_ARBITRAGE_TRADING,
        enable_maker_trading:              config::ENABLE_MAKER_TRADING,
        enable_telegram:                   config::ENABLE_TELEGRAM,
        enable_x:                          config::ENABLE_X,
        max_exposure_per_token_usdc:       config::MAX_EXPOSURE_PER_TOKEN_USDC.to_string(),
        min_hourly_market_vol24h:          config::MIN_HOURLY_MARKET_VOL24H,
        momentum_max_exposure_usdc:        config::MOMENTUM_MAX_EXPOSURE_USDC.to_string(),
        maker_max_exposure_usdc:           config::MAKER_MAX_EXPOSURE_USDC.to_string(),
        arbitrage_max_exposure_usdc:       config::ARBITRAGE_MAX_EXPOSURE_USDC.to_string(),
        time_decay_max_exposure_usdc:      config::TIME_DECAY_MAX_EXPOSURE_USDC.to_string(),
        btc_momentum_threshold:            config::BTC_MOMENTUM_THRESHOLD.to_string(),
        eth_momentum_threshold:            (config::MOMENTUM_THRESHOLD_PCT * rust_decimal_macros::dec!(3500)).to_string(),
        sol_momentum_threshold:            (config::MOMENTUM_THRESHOLD_PCT * rust_decimal_macros::dec!(160)).to_string(),
        momentum_window_secs:              config::MOMENTUM_WINDOW_SECS,
        momentum_short_window_secs:        config::MOMENTUM_SHORT_WINDOW_SECS,
        momentum_short_window_fraction:    config::MOMENTUM_SHORT_WINDOW_FRACTION.to_string(),
        momentum_confirmation_ticks:       config::MOMENTUM_CONFIRMATION_TICKS,
        momentum_kelly_max_multiplier:     config::MOMENTUM_KELLY_MAX_MULTIPLIER.to_string(),
        momentum_min_trade_size_usdc:      config::MOMENTUM_MIN_TRADE_SIZE_USDC.to_string(),
        momentum_max_trade_size_usdc:      config::MOMENTUM_MAX_TRADE_SIZE_USDC.to_string(),
        max_momentum_entry_price:          config::MAX_MOMENTUM_ENTRY_PRICE.to_string(),
        max_momentum_crossing_entry_price: config::MAX_MOMENTUM_CROSSING_ENTRY_PRICE.to_string(),
        momentum_obi_adverse_block:        config::MOMENTUM_OBI_ADVERSE_BLOCK.to_string(),
        momentum_target_profit_pct:        config::MOMENTUM_TARGET_PROFIT_PERCENT.to_string(),
        momentum_stop_loss_pct:            config::MOMENTUM_STOP_LOSS_PERCENT.to_string(),
        momentum_reversal_ratio:           config::MOMENTUM_REVERSAL_RATIO.to_string(),
        momentum_min_hold_secs_before_reversal: config::MOMENTUM_MIN_HOLD_SECS_BEFORE_REVERSAL,
        momentum_window_bearish_block:     config::MOMENTUM_WINDOW_BEARISH_BLOCK.to_string(),
        momentum_window_bullish_block:     config::MOMENTUM_WINDOW_BULLISH_BLOCK.to_string(),
        momentum_max_entry_ask_sum:        config::MOMENTUM_MAX_ENTRY_ASK_SUM.to_string(),
        momentum_take_profit_ceiling:      config::MOMENTUM_TAKE_PROFIT_CEILING.to_string(),
        momentum_acceleration_bypass_multiplier: config::MOMENTUM_ACCELERATION_BYPASS_MULTIPLIER.to_string(),
        momentum_decay_exit_fraction:      config::MOMENTUM_DECAY_EXIT_FRACTION.to_string(),
        btc_strike_buffer:                 (config::STRIKE_BUFFER_PCT * rust_decimal_macros::dec!(100000)).to_string(),
        eth_strike_buffer:                 (config::STRIKE_BUFFER_PCT * rust_decimal_macros::dec!(3500)).to_string(),
        sol_strike_buffer:                 (config::STRIKE_BUFFER_PCT * rust_decimal_macros::dec!(160)).to_string(),
        maker_max_entry_price:             config::MAKER_MAX_ENTRY_PRICE.to_string(),
        maker_min_spread:                  config::MAKER_MIN_SPREAD.to_string(),
        maker_bid_buffer:                  config::MAKER_BID_BUFFER.to_string(),
        maker_min_secs_to_expiry:          config::MAKER_MIN_SECS_TO_EXPIRY,
        maker_velocity_bias_threshold:     config::MAKER_VELOCITY_BIAS_THRESHOLD.to_string(),
        arbitrage_profit_threshold:        config::ARBITRAGE_PROFIT_THRESHOLD.to_string(),
        max_sum_price_for_entry:           config::MAX_SUM_PRICE_FOR_ENTRY.to_string(),
        arbitrage_position_size_usdc:      config::ARBITRAGE_POSITION_SIZE_USDC.to_string(),
        early_exit_combined_bid_threshold: config::EARLY_EXIT_COMBINED_BID_THRESHOLD.to_string(),
        min_order_shares:                  config::MIN_ORDER_SHARES.to_string(),
        min_order_usdc:                    config::MIN_ORDER_USDC.to_string(),
        min_liquidity_fill_ratio:          config::MIN_LIQUIDITY_FILL_RATIO.to_string(),
        buy_price_offset:                  config::BUY_PRICE_OFFSET.to_string(),
        sell_price_offset:                 config::SELL_PRICE_OFFSET.to_string(),
        max_buy_limit_price:               config::MAX_BUY_LIMIT_PRICE.to_string(),
        enable_llm_advisor:                config::ENABLE_LLM_ADVISOR,
        llm_advisor_interval_secs:         config::LLM_ADVISOR_INTERVAL_SECS,
        llm_advisor_trades_lookback:       config::LLM_ADVISOR_TRADES_LOOKBACK,
        llm_ollama_url:                    config::LLM_OLLAMA_URL,
        llm_ollama_model:                  config::LLM_OLLAMA_MODEL,
    };

    match serde_json::to_string(&snap) {
        Ok(json) => {
            record_config_change(
                pool,
                "startup_static",
                "static_config_snapshot",
                None,   // no old_value — diff consecutive sessions in config_history to find changes
                &json,
            ).await;
            info!("📸 Static config snapshot recorded for session {}", current_session_id());
        }
        Err(e) => {
            error!("❌ DB static_config_snapshot serialize failed: {}", e);
        }
    }
}

// ─── Open positions ──────────────────────────────────────────────────────────

/// Insert a row into `open_positions` when a new position is entered.
/// Called for every entry — both ghost mode and live — so the UI and LLM Advisor
/// can see in-flight positions that have not yet appeared as completed trades.
/// Stamp the venue fee already paid to open this position.
///
/// Separate from `record_open_position` because the fee is only known after the
/// fill comes back, while the row is written earlier (and by fifteen call sites
/// across three venues). Settlement and off-strategy bookings read it back to
/// net the entry leg out of recorded P&L.
pub async fn set_open_position_entry_fee(pool: &SqlitePool, token_id: &str, entry_fee: Decimal) {
    if let Err(e) = sqlx::query("UPDATE open_positions SET entry_fee = ? WHERE token_id = ?")
        .bind(entry_fee.to_string())
        .bind(token_id)
        .execute(pool)
        .await
    {
        error!("❌ DB set_open_position_entry_fee failed for {}: {}", token_id, e);
    }
}

/// [`set_open_position_entry_fee`] for one viper's row on the token.
///
/// The plain writer stamps every row holding the token, which is right on
/// Polymarket International where the caller has just confirmed that one viper
/// owns it. The Kalshi and Polymarket US entry paths write a row per
/// (squadron, viper, token), two vipers can hold the same contract, and each
/// paid its own fee, so the stamp follows the same key the row was inserted
/// under. A top-up on a held token replaces the earlier fee, as the in-memory
/// guard replaces the position.
pub async fn set_open_position_entry_fee_scoped(
    pool: &SqlitePool,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    entry_fee: Decimal,
) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET entry_fee = ?
          WHERE token_id = ? AND strategy = ? AND (squadron_id = ? OR squadron_id = '')"
    )
        .bind(entry_fee.to_string())
        .bind(token_id)
        .bind(strategy)
        .bind(squadron_id)
        .execute(pool)
        .await
    {
        error!("❌ DB set_open_position_entry_fee_scoped failed for {} {}: {}", strategy, token_id, e);
    }
}

/// Overwrite an open position's cost basis with a fill's real price.
///
/// `record_open_position` never touches an existing row, so a leg whose row was
/// written at its resting quote keeps that quote as its cost when a taker fill
/// later completes it — the orphan arbiter's re-hedge is that case.
pub async fn set_open_position_entry_price(pool: &SqlitePool, token_id: &str, entry_price: Decimal) {
    if entry_price <= Decimal::ZERO { return; }
    if let Err(e) = sqlx::query("UPDATE open_positions SET entry_price = ? WHERE token_id = ?")
        .bind(entry_price.to_string())
        .bind(token_id)
        .execute(pool)
        .await
    {
        error!("❌ DB set_open_position_entry_price failed for {}: {}", token_id, e);
    }
}

/// An in-memory database carrying the full schema, for tests outside this module.
#[cfg(test)]
pub(crate) async fn memory_pool_for_tests() -> SqlitePool {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    init_schema(&pool).await.unwrap();
    pool
}

/// Make `pool_for(asset)` answer with `pool`, for tests outside this module that
/// drive a code path resolving its database from a `StrategyContext`'s shard.
/// Tests must pick an asset name of their own so they cannot see each other's
/// tables; the registry is process-wide.
#[cfg(test)]
pub(crate) fn register_pool_for_tests(asset: &str, pool: &SqlitePool) {
    pools_map().lock().unwrap().insert(asset.to_lowercase(), pool.clone());
}

/// Read back the entry fee recorded for an open position, if any.
///
/// The orphan arbiter needs this before it purges the row: `close_open_position`
/// DELETEs, and the `entries` ledger carries no fee column, so once the row is
/// gone the fee paid to open that leg is unrecoverable and the round trip books
/// gross. Returns `None` when the row is absent or the column was never set —
/// callers treat that as zero, which is the correct reading for a maker fill.
pub async fn get_open_position_entry_fee(pool: &SqlitePool, token_id: &str) -> Option<Decimal> {
    let row: Option<(Option<String>,)> =
        sqlx::query_as("SELECT entry_fee FROM open_positions WHERE token_id = ? LIMIT 1")
            .bind(token_id)
            .fetch_optional(pool)
            .await
            .unwrap_or(None);
    row.and_then(|(f,)| f).and_then(|s| s.parse::<Decimal>().ok())
}

#[allow(clippy::too_many_arguments)]
pub async fn record_open_position(
    pool: &SqlitePool,
    // Filing dimensions (venue / market class / underlying), same as
    // `record_trade_db`. Reconciliation callers that only know the book pass
    // `TradeScope::shard_only` and the class/underlying columns stay NULL.
    scope: &TradeScope,
    // Squadron that owns the position; '' for callers that predate squadrons.
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
    ghost_mode: bool,
) {
    record_open_position_with_status(pool, scope, squadron_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, "confirmed").await;
}

/// Record an open position with explicit status.
/// status: "pending" = Viper Launch (order placed, waiting chain confirmation)
///         "confirmed" = Mission In-Flight (on-chain confirmed)
///
/// `ghost_mode` stays an explicit parameter rather than reading `scope.ghost`:
/// several callers write a live row from a scope whose ghost flag tracks the
/// squadron's *current* mode, and the two can disagree mid-flip. The order
/// path's own flag is the truth for this row.
#[allow(clippy::too_many_arguments)]
/// The one INSERT both the fill path and the adoption path go through.
///
/// `engine_attributed` is a parameter rather than a literal so the two callers
/// cannot drift: the whole value of that column is that it distinguishes a share
/// count the engine filled from one it read off a wallet, and a second copy of
/// this statement would eventually disagree with the first.
#[allow(clippy::too_many_arguments)]
async fn insert_open_position(
    pool: &SqlitePool,
    // Filing dimensions — see `record_open_position`.
    scope: &TradeScope,
    // Squadron that owns the position; '' for callers that predate squadrons.
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
    ghost_mode: bool,
    status: &str,
    engine_attributed: bool,
) {
    // A row written straight in as `confirmed` (an immediate fill, or a holding
    // the venue reported) is a confirmation the Data API may not have indexed
    // yet, exactly like a later `confirm_position_status`. Noted even when the
    // `WHERE NOT EXISTS` below skips the write: the fill is fresh either way.
    if status == "confirmed" && !ghost_mode {
        note_confirmation(token_id);
    }
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    let venue = resolved_venue(scope);
    // Use INSERT WHERE NOT EXISTS to prevent duplicate rows for the same token_id.
    // Without a UNIQUE constraint on token_id, `INSERT OR REPLACE` would always INSERT
    // a new row (never replacing), causing duplicate open_positions rows when the
    // strategy top-ups an existing position or when chain-sync has already adopted it.
    // If a row for this token already exists (chain-adopted or from a prior cycle),
    // we skip the insert — chain-sync will keep the shares count accurate via UPDATE.
    match sqlx::query(
        // `engine_attributed = 1`: this row's share count comes from the engine's
        // own order, so a later wallet-level read must not overwrite it. Set here
        // and never by `update_position_from_chain`, which is why `chain_adopted`
        // could not serve as this flag.
        "INSERT INTO open_positions
         (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, status, squadron_id,
          venue, market_class, underlying, engine_attributed)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
         WHERE NOT EXISTS (
             SELECT 1 FROM open_positions
             WHERE token_id = ? AND strategy = ?
               AND (squadron_id = ? OR squadron_id = '')
         )"
    )
    .bind(&ts)
    .bind(sid)
    .bind(strategy)
    .bind(token_id)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(shares.to_string())
    .bind(ghost_mode as i32)
    .bind(status)
    .bind(squadron_id)
    .bind(venue)
    .bind(scope.market_class.clone())
    .bind(scope.underlying.clone())
    .bind(engine_attributed as i32)
    .bind(token_id)
    .bind(strategy)
    .bind(squadron_id)
    .execute(pool)
    .await {
        Ok(_)  => {}
        Err(e) => { error!("❌ DB record_open_position failed: {}", e); }
    }
}

/// Record a position the engine filled through its own order.
///
/// Carries `engine_attributed = 1`: the share count comes from this engine's
/// fill, so a later wallet-level read must not overwrite it. See
/// `record_adopted_position` for the other case.
#[allow(clippy::too_many_arguments)]
pub async fn record_open_position_with_status(
    pool: &SqlitePool,
    scope: &TradeScope,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
    ghost_mode: bool,
    status: &str,
) {
    insert_open_position(
        pool, scope, squadron_id, strategy, token_id, market, side,
        entry_price, shares, ghost_mode, status, true,
    ).await;
}

/// Record a venue-reported holding as an open position, NOT attributed to a fill.
///
/// The adoption twin of `record_open_position`: same filing columns, same
/// `INSERT ... WHERE NOT EXISTS`, status `confirmed`, but `engine_attributed = 0`
/// because the share count came from a wallet or portfolio reading rather than
/// from the engine's own order. A row that claimed the stamp would be allowed to
/// override a later wallet read, which is exactly backwards for a row that IS a
/// wallet read.
///
/// No `ghost_mode` parameter: a venue never reports a simulated holding.
///
/// Exists because `engine_attributed` is only worth anything if it cannot be
/// forged, and every caller of `record_open_position` was stamping it — including
/// the US and Kalshi dashboard paths that adopt a venue-reported size. A named
/// function is harder to misuse than a trailing bool.
#[allow(clippy::too_many_arguments)]
pub async fn record_adopted_position(
    pool: &SqlitePool,
    scope: &TradeScope,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
) {
    insert_open_position(
        pool, scope, squadron_id, strategy, token_id, market, side,
        entry_price, shares, false, "confirmed", false,
    ).await;
}

/// How many shares of a token are provably NOT this strategy's: another's own
/// fills, and holdings adopted from the wallet as the operator's [B186].
///
/// The wallet holds everything at once, so a path that can only read a wallet
/// balance cannot tell its own fill from someone else's position. What it CAN do
/// is subtract the part another strategy has already claimed through its own
/// fill, which is what this returns. Ghost rows are excluded: they hold no real
/// shares.
///
/// This is the general form of the 2026-10-03 lesson — a wallet total is not a
/// position, and the difference belongs to whoever filled it.
pub async fn shares_not_this_vipers(
    pool: &SqlitePool,
    token_id: &str,
    excluding_strategy: &str,
) -> Decimal {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT shares FROM open_positions
          WHERE token_id = ? AND strategy != ? AND ghost_mode = 0"
    )
    .bind(token_id)
    .bind(excluding_strategy)
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    rows.iter()
        .filter_map(|(s,)| s.parse::<Decimal>().ok())
        .sum()
}

/// [B186] What the engine's own records say it still holds of a token.
#[derive(Debug, Clone, PartialEq)]
pub struct EngineHolding {
    pub squadron_id: String,
    pub strategy: String,
    pub entry_price: Decimal,
    pub shares: Decimal,
    /// The row is a quote whose fill was never confirmed.
    pub pending: bool,
}

/// [B186] The engine's own live rows on a token, latest first, from every
/// database. A row's size is a fill's only when it is not `pending`.
pub async fn engine_rows(token_id: &str) -> Result<Vec<EngineHolding>, sqlx::Error> {
    let mut out = Vec::new();
    for pool in all_pools() { out.extend(engine_rows_in(&pool, token_id).await?); }
    Ok(out)
}

async fn engine_rows_in(pool: &SqlitePool, token_id: &str) -> Result<Vec<EngineHolding>, sqlx::Error> {
    let rows: Vec<(String, String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT COALESCE(squadron_id, ''), strategy, entry_price, shares, status FROM open_positions
          WHERE token_id = ? AND engine_attributed = 1 AND ghost_mode = 0 AND strategy != '' ORDER BY ts DESC"
    ).bind(token_id).fetch_all(pool).await?;
    Ok(rows.into_iter().map(|(squadron_id, strategy, entry, shares, status)| EngineHolding {
        squadron_id, strategy,
        entry_price: entry.parse().unwrap_or(Decimal::ZERO),
        shares: shares.parse().unwrap_or(Decimal::ZERO),
        pending: status.as_deref() == Some("pending"),
    }).collect())
}

/// [B186] What the engine holds of a token: its confirmed rows, then what its
/// orders bought beyond them. A pending row takes its own viper's count.
pub fn merge_holdings(rows: Vec<EngineHolding>, bought: Vec<crate::venues::ownership::Bought>) -> Vec<EngineHolding> {
    let same = |h: &EngineHolding, b: &crate::venues::ownership::Bought| h.strategy == b.strategy && (h.squadron_id == b.squadron || h.squadron_id.is_empty());
    let (pending, mut out): (Vec<_>, Vec<_>) = rows.into_iter().partition(|h| h.pending);
    for b in bought.into_iter().filter(|b| b.shares >= config::MIN_ORDER_SHARES) {
        if out.iter().any(|h| same(h, &b)) { continue; }
        out.push(match pending.iter().find(|h| same(h, &b)) {
            Some(h) => EngineHolding { shares: b.shares, ..h.clone() },
            None => EngineHolding { squadron_id: b.squadron, strategy: b.strategy, entry_price: b.price, shares: b.shares, pending: false },
        });
    }
    out
}

/// [B186] Its order's count confirms a pending row the engine wrote.
pub async fn confirm_engine_row(squadron_id: &str, strategy: &str, token_id: &str, shares: Decimal) {
    for pool in all_pools() { confirm_engine_row_in(&pool, squadron_id, strategy, token_id, shares).await; }
}

async fn confirm_engine_row_in(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str, shares: Decimal) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET status = 'confirmed', shares = ?
          WHERE COALESCE(squadron_id, '') = ? AND strategy = ? AND token_id = ? AND ghost_mode = 0 AND engine_attributed = 1 AND status = 'pending'"
    ).bind(shares.to_string()).bind(squadron_id).bind(strategy).bind(token_id).execute(pool).await {
        error!("❌ DB confirm_engine_row failed for {token_id}: {e}");
    }
}

#[cfg(feature = "intl_clob")]
/// What is left of a wallet balance once the engine's own confirmed rows are
/// taken out: the size of a row adopted from the wallet.
async fn wallet_less_engine(pool: &SqlitePool, token_id: &str, wallet: Decimal) -> Result<Decimal, sqlx::Error> {
    let own: Vec<String> = sqlx::query_scalar(
        "SELECT shares FROM open_positions
          WHERE token_id = ? AND engine_attributed = 1 AND ghost_mode = 0 AND COALESCE(status, 'confirmed') != 'pending'"
    ).bind(token_id).fetch_all(pool).await?;
    Ok((wallet - own.iter().filter_map(|s| s.parse::<Decimal>().ok()).sum::<Decimal>()).max(Decimal::ZERO))
}

#[cfg(feature = "intl_clob")]
/// What one wallet reading did to the rows on a token.
#[derive(Debug, Default, PartialEq)]
pub struct WalletSync {
    pub corrected: usize,
    /// An engine row is smaller than the wallet and nothing else claims the rest.
    pub unclaimed: Decimal,
}

#[cfg(feature = "intl_clob")]
/// [B186] Bring the rows on a token in line with the wallet, each by its own
/// rule: a pending quote is left to its order, a row the engine filled only
/// shrinks, and a row adopted from the wallet takes what the engine's leave.
/// A wallet price is a mark for them all, but no evidence of a fill.
pub async fn sync_rows_with_wallet(
    pool: &SqlitePool, token_id: &str, wallet: Decimal, avg_price: Decimal, mark: Option<Decimal>, tolerance: Decimal,
) -> Result<WalletSync, sqlx::Error> {
    use crate::tasks::cleanup::{chain_correction_for, ChainCorrection as C};
    let rows: Vec<(i64, String, String, String, i64, Option<String>)> = sqlx::query_as(
        "SELECT id, strategy, shares, entry_price, engine_attributed, status FROM open_positions WHERE token_id = ? AND ghost_mode = 0"
    ).bind(token_id).fetch_all(pool).await?;
    let mut out = WalletSync::default();
    let adopted = rows.iter().any(|r| r.4 != 1);
    let quoting = rows.iter().any(|r| r.4 == 1 && r.5.as_deref() == Some("pending"));
    let rest = wallet_less_engine(pool, token_id, wallet).await?;
    for (id, strategy, shares, entry, engine, status) in rows {
        let engine = engine == 1;
        if engine && status.as_deref() == Some("pending") { continue; }
        let held: Decimal = shares.parse().unwrap_or(Decimal::ZERO);
        let target = if engine { wallet } else { rest };
        if !engine && target < config::MIN_ORDER_SHARES && wallet >= config::MIN_ORDER_SHARES {
            // Every share left is the engine's own.
            sqlx::query("DELETE FROM open_positions WHERE id = ?").bind(id).execute(pool).await?;
            out.corrected += 1;
            continue;
        }
        // More shares while a quote is unconfirmed may be that quote's fill.
        if !engine && quoting && target > held { continue; }
        match chain_correction_for(engine, held, target, tolerance) {
            C::Leave => {}
            C::RefuseUpward => { if !adopted { out.unclaimed = rest; } }
            decision => {
                let recorded = entry.parse::<Decimal>().ok().filter(|p| *p > Decimal::ZERO);
                let price = if decision == C::SharesAndPrice { avg_price } else { recorded.unwrap_or(avg_price) };
                update_position_from_chain(pool, &strategy, token_id, target, price, mark).await;
                out.corrected += 1;
            }
        }
    }
    if let Some(px) = mark {
        sqlx::query("UPDATE open_positions SET current_price = ?, price_updated_at = ? WHERE token_id = ? AND ghost_mode = 0")
            .bind(px.to_string()).bind(Utc::now().to_rfc3339()).bind(token_id).execute(pool).await?;
        // A row written before `engine_attributed` has no order to confirm it.
        sqlx::query("UPDATE open_positions SET status = 'confirmed' WHERE token_id = ? AND ghost_mode = 0 AND engine_attributed = 0 AND status = 'pending'")
            .bind(token_id).execute(pool).await?;
    }
    Ok(out)
}

/// Write the share count the engine attributed to this strategy's own fill, and
/// the wallet holding that predated it.
///
/// Scoped by `(strategy, token_id)` because two vipers can hold the same token
/// independently — that is the core position-keying invariant — and every
/// chain-derived writer is scoped by `token_id` alone.
///
/// `sync_position_balance` computes `chain - baseline` and, before this existed,
/// assigned it only to the in-memory `Position`. The row kept the REQUESTED
/// size, and the one thing that ever updated the row was the whole-wallet
/// corrector. So the engine's own best answer never reached the database, and
/// settlement (which reads the row) could not use it. On 2026-10-03 that is how
/// a Helm conviction of 190.476 shares came to settle on the wallet's 260.227.
/// `entry_fee` travels with the share count, because it is a dollar figure for a
/// specific fill size rather than a rate. The sync has already rescaled its
/// in-memory copy by `actual / expected`, so this writes that value instead of
/// re-deriving it: a partial FAK (say 114 of 190 shares accepted after 120s)
/// would otherwise keep the fee for 190 shares against a position of 114 and
/// over-charge it in every later P&L calculation. Before the attributed size
/// reached the row, the chain corrector happened to rescale the fee on its way
/// past; now it sees agreement and never runs.
pub async fn set_open_position_attribution(
    pool: &SqlitePool,
    strategy: &str,
    token_id: &str,
    attributed_shares: Decimal,
    baseline_shares: Decimal,
    entry_fee: Decimal,
) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions
            SET shares = ?, baseline_shares = ?, entry_fee = ?
          WHERE strategy = ? AND token_id = ? AND engine_attributed = 1"
    )
    .bind(attributed_shares.to_string())
    .bind(baseline_shares.to_string())
    .bind(entry_fee.to_string())
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB set_open_position_attribution failed: {}", e);
    }
}

/// Update a pending position to confirmed status after blockchain confirmation.
pub async fn confirm_position_status(
    pool: &SqlitePool,
    strategy: &str,
    token_id: &str,
) {
    // The sweep must not book this row before the Data API has indexed it.
    note_confirmation(token_id);
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET status = 'confirmed' WHERE strategy = ? AND token_id = ?"
    )
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB confirm_position_status failed: {}", e);
    }
}

/// Close simulated rows left behind by an earlier session.
///
/// The restart half of the ghost-row leak. A simulated position holds nothing on
/// chain, so it is excluded from the chain reconciler and from
/// `purge_stale_open_positions` by design — and nothing rehydrates ghost rows into
/// the in-memory map after a restart, so a paper position open when the process
/// died is never exited, never closed, and stays open forever.
///
/// Ghost state is meaningless across a process boundary: the map that owned those
/// positions is gone, so no viper can act on them. Anything simulated that does not
/// belong to the running session is therefore dead by definition.
///
/// Deliberately keyed on session rather than age. A clock threshold has to guess how
/// long a paper position may legitimately live; session identity does not guess.
pub async fn close_stale_ghost_positions(pool: &SqlitePool, current_session_id: &str) -> u64 {
    adopt_settlement_ghost_holds(pool, current_session_id, Utc::now()).await;
    match sqlx::query(
        "DELETE FROM open_positions
         WHERE ghost_mode = 1 AND COALESCE(session_id, '') <> ?"
    )
    .bind(current_session_id)
    .execute(pool)
    .await
    {
        Ok(r) => {
            let n = r.rows_affected();
            if n > 0 {
                info!("👻 Startup: closed {} simulated position row(s) left by an earlier session", n);
            }
            n
        }
        Err(e) => {
            error!("❌ DB close_stale_ghost_positions failed: {}", e);
            0
        }
    }
}

/// [E132] Simulated holds that need no manager across a restart: a viper that
/// holds to settlement only waits for its market to resolve, so its row is
/// scored by the closed-hold sweep (`ghost_settlement::settle_closed_ghost_holds`)
/// rather than dropped. Anchor is not here: it books its own settlements from
/// its ledger and the sweep skips it. The Closing Sniper's optional cross exit
/// does not watch such a row: it is not in the running session's positions.
pub const RESTART_SETTLED_GHOST_STRATEGIES: &[&str] = &[crate::vipers::sniper_impl::STRATEGY_NAME];
/// A hold older than this at startup is not adopted: a 15-minute market has long
/// resolved by then, and a row that old is more likely a leak than a hold.
pub const RESTART_ADOPT_MAX_AGE_SECS: i64 = 6 * 3600;
/// [E130] The same bound for a simulated basket leg. A basket is held to
/// settlement and a leg may sit on a daily market, so the bound is a day and
/// a margin rather than the sniper's six hours.
pub const RESTART_ADOPT_BASKET_MAX_AGE_SECS: i64 = 26 * 3600;

/// Re-stamp an earlier session's simulated holds by the strategies in
/// `RESTART_SETTLED_GHOST_STRATEGIES` with the running session, so the closed-hold
/// sweep (which reads only this session's rows) books them won or lost instead of
/// `close_stale_ghost_positions` deleting them unscored. Only confirmed rows with
/// shares, younger than `RESTART_ADOPT_MAX_AGE_SECS`. Returns the rows adopted.
///
/// [E130] Simulated basket legs (rows with a `basket_id`) are kept the same way,
/// whatever the viper: a basket is held to settlement, and the viper's
/// "already holds basket" check reads these rows, so dropping them would both
/// lose the basket's score and let the viper send a second basket at once.
/// A basket with a leg still `sending` (the process died mid-basket) is not
/// kept: its rows would score as a one-sided hold of a basket that never
/// finished, and `basket_exec::recover` marks those legs unfilled.
pub async fn adopt_settlement_ghost_holds(pool: &SqlitePool, current_session_id: &str, now: DateTime<Utc>) -> u64 {
    let mut adopted = 0u64;
    let sniper_rows = RESTART_SETTLED_GHOST_STRATEGIES.iter().map(|s| (Some(*s), RESTART_ADOPT_MAX_AGE_SECS));
    let basket_rows = std::iter::once((None, RESTART_ADOPT_BASKET_MAX_AGE_SECS));
    for (strategy, max_age) in sniper_rows.chain(basket_rows) {
        let read = match strategy {
            Some(strategy) => sqlx::query_as::<_, (i64, String, String)>(
                "SELECT id, ts, shares FROM open_positions
                  WHERE ghost_mode = 1 AND strategy = ? AND COALESCE(session_id, '') <> ?
                    AND COALESCE(status,'confirmed') = 'confirmed'"
            )
            .bind(strategy).bind(current_session_id)
            .fetch_all(pool).await,
            None => sqlx::query_as::<_, (i64, String, String)>(
                "SELECT id, ts, shares FROM open_positions
                  WHERE ghost_mode = 1 AND basket_id IS NOT NULL AND COALESCE(session_id, '') <> ?
                    AND COALESCE(status,'confirmed') = 'confirmed'
                    AND basket_id NOT IN (SELECT basket_id FROM script_basket_legs WHERE state = 'sending')"
            )
            .bind(current_session_id)
            .fetch_all(pool).await,
        };
        let rows = match read {
            Ok(r) => r,
            Err(e) => { error!("❌ DB adopt_settlement_ghost_holds read failed: {}", e); continue; }
        };
        for (id, ts, shares) in rows {
            let young = (now - opened_at_or_dawn(&ts)).num_seconds() <= max_age;
            let held = shares.parse::<Decimal>().is_ok_and(|s| s > Decimal::ZERO);
            if !(young && held) { continue; }
            match sqlx::query("UPDATE open_positions SET session_id = ? WHERE id = ?")
                .bind(current_session_id).bind(id).execute(pool).await {
                Ok(r) => adopted += r.rows_affected(),
                Err(e) => error!("❌ DB adopt_settlement_ghost_holds update failed: {}", e),
            }
        }
    }
    if adopted > 0 {
        info!("👻 Startup: kept {} simulated hold(s) from an earlier session to be scored at settlement", adopted);
    }
    adopted
}

/// Close SIMULATED open rows for a token, whatever strategy holds them.
///
/// Deliberately scoped to `ghost_mode = 1`. A real row is reconciled against the
/// chain and swept by `purge_stale_open_positions`; a ghost row is excluded from
/// both, by design, because the chain has no opinion about a simulation. That
/// leaves market expiry as the only moment a still-held ghost position can be
/// closed, and nothing was doing it — the row stayed open, kept contributing to
/// portfolio value at its last mark, and outlived the market resolving.
///
/// Keyed by token rather than (strategy, token) because the caller is dropping
/// every position on an expiring market, not one viper's.
pub async fn close_ghost_open_position(pool: &SqlitePool, token_id: &str) {
    match sqlx::query("DELETE FROM open_positions WHERE token_id = ? AND ghost_mode = 1")
        .bind(token_id)
        .execute(pool)
        .await
    {
        Ok(r) if r.rows_affected() > 0 => info!(
            "👻 Closed {} simulated position row(s) for expired token {}",
            r.rows_affected(), token_id,
        ),
        Ok(_) => {}
        Err(e) => error!("❌ DB close_ghost_open_position failed for {}: {}", token_id, e),
    }
}

/// Remove a row from `open_positions` when a position is closed (any exit reason).
/// Keyed by (strategy, token_id) — unique across all sessions.
/// How long after an engine exit chain-sync may not re-adopt the token.
///
/// The Data API indexes fills seconds behind the order book, so for a short
/// while after a sale it still lists the full holding. 600 seconds covers that
/// lag plus a full drift tick. A correctness bound against venue lag, not a
/// strategy setting.
pub const CHAIN_ADOPT_EXIT_GRACE_SECS: u64 = 600;

/// Tokens the engine closed, and when. Process-local on purpose: it guards a
/// race measured in seconds, and a restart clears the in-memory positions this
/// protects anyway.
fn recent_exits() -> &'static std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Mark `token_id` closed by the engine now, so chain-sync does not adopt
/// the venue's lagging pre-sale balance ([`CHAIN_ADOPT_EXIT_GRACE_SECS`]).
pub fn note_recent_exit(token_id: &str) {
    if let Ok(mut reg) = recent_exits().lock() {
        let grace = std::time::Duration::from_secs(CHAIN_ADOPT_EXIT_GRACE_SECS);
        reg.retain(|_, at| at.elapsed() < grace);
        reg.insert(token_id.to_string(), std::time::Instant::now());
    }
}

/// How long after a fill is confirmed the sweep may not book its row as an
/// off-strategy exit.
///
/// The engine confirms a fill from the CLOB balance, which is immediate; the
/// sweep decides a position is gone from the Data API, which indexes fills
/// seconds to minutes behind. A row confirmed moments ago and not yet in the
/// Data API's list is a fill the indexer has not seen, not a position someone
/// sold. Covers that lag plus one 300-second cleanup pass. A correctness bound
/// against venue lag, not a strategy setting.
pub const CONFIRMED_ROW_SWEEP_GRACE_SECS: u64 = 600;

/// Tokens whose rows were confirmed, and when. Process-local for the same
/// reason as `recent_exits`: it guards a race measured in seconds.
fn recent_confirmations() -> &'static std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn note_confirmation(token_id: &str) {
    if let Ok(mut reg) = recent_confirmations().lock() {
        let grace = std::time::Duration::from_secs(CONFIRMED_ROW_SWEEP_GRACE_SECS);
        reg.retain(|_, at| at.elapsed() < grace);
        reg.insert(token_id.to_string(), std::time::Instant::now());
    }
}

/// When this token's row was last confirmed, if the registry still holds it.
pub fn recently_confirmed_at(token_id: &str) -> Option<std::time::Instant> {
    recent_confirmations().lock().ok()?.get(token_id).copied()
}

/// Test-only: treat a token's confirmation as long past.
///
/// For tests whose subject is what a sweep BOOKS for an established position
/// that left the wallet, not how fresh the fill is. Without it, a position a
/// test has just written looks like a fill the indexer has not seen yet, and
/// the sweep correctly waits instead of booking.
#[cfg(test)]
pub(crate) fn forget_confirmation(token_id: &str) {
    if let Ok(mut reg) = recent_confirmations().lock() {
        reg.remove(token_id);
    }
}

/// Whether the sweep must leave a confirmed row alone this pass.
///
/// Yes for `grace` after confirmation. A race the 2026-09-17 post-mortem
/// exposed, NOT the cause of 2026-09-17: that incident was title routing (a
/// tennis token the sweep could not assign to any asset, fixed in `bb56bc4`; see
/// `sync_open_positions_with_chain`). This is the neighbouring hole. `live_ids`
/// come only from the Data API, which indexes fills seconds behind the CLOB
/// balance that confirms them (seconds of lag observed on 2026-10-06, trade
/// 156), so a confirmed row the indexer has not seen reads exactly like a
/// position someone sold. No instance of this race has been logged. A row the
/// indexer has not caught up with is waited on, never booked.
pub fn confirmed_row_protected(confirmed_at: Option<std::time::Instant>, now: std::time::Instant, grace: std::time::Duration) -> bool {
    match confirmed_at {
        Some(at) => now.saturating_duration_since(at) < grace,
        None => false,
    }
}

/// [B119] How a venue treats a YES holding and a NO holding of one market.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PairNetting {
    /// Netted into cash as soon as both are held: the pair leaves no position
    /// behind and is booked by [`book_venue_netted_pairs`] as one row.
    Nets,
    /// Each leg is its own asset; a pair is held to resolution, redeemed or
    /// merged by an explicit call, and its legs are booked leg by leg.
    Separate,
    /// Not observed either way. Treated as `Separate`, and the netting
    /// signature (both legs of one strategy's pair leaving the account in one
    /// sweep) is logged so the table can be settled from evidence.
    Unobserved,
}

/// [B119] The per-venue table behind [`PairNetting`].
///
/// | venue           | pairs      | basis |
/// |-----------------|------------|-------|
/// | kalshi          | Nets       | 2026-11-17: two Time Decay pairs (YES, then NO, 5.15 contracts each) left the account flat and paid the $0.03 spread in cash within 9 s of the second fill |
/// | polymarket-intl | Separate   | each leg is its own token; a pair is held to resolution or merged by an explicit on-chain call |
/// | polymarket-us   | Nets       | 2026-12-15: 1 YES at 0.255 then 1 NO at 0.746 on one market; the market left the positions list and buying power moved by the spread less fees (-$0.021) within 3 s of the second fill. The gateway keeps one signed quantity per market |
pub fn venue_pair_netting(venue: &str) -> PairNetting {
    match venue {
        crate::state::KALSHI_VENUE | crate::state::US_VENUE => PairNetting::Nets,
        crate::state::INTL_VENUE => PairNetting::Separate,
        _ => PairNetting::Unobserved,
    }
}

/// How long after the later leg's confirmation the sweep may treat a pair the
/// venue no longer lists as netted. Both legs were confirmed by the venue's own
/// fill feed by order id, and the positions list dropped the market 9 s after
/// the second fill on 2026-11-17, so a minute covers the list's lag. Not the
/// 600 s single-leg grace: for those ten minutes the pair's guards stay in the
/// viper's hands, and an expiry exit on a pair the account no longer holds
/// would sell one leg and open the other.
pub const NETTED_PAIR_GRACE_SECS: u64 = 60;

/// Ledger reason for a pair the venue netted into cash.
pub const NETTED_PAIR_REASON: &str = "Settlement (YES+NO → $1.00, netted by the venue)";

/// When the engine last closed this token, if within the grace window.
pub fn recently_exited_at(token_id: &str) -> Option<std::time::Instant> {
    recent_exits().lock().ok()?.get(token_id).copied()
}

/// Whether chain-sync may adopt a token, given when the engine last exited it.
///
/// No for `grace` after an exit. On 2026-10-06 a FairValue stop sold its
/// position and five seconds later chain-sync re-adopted it from a Data API
/// still listing the pre-sale balance; the sweep then booked that ghost as a
/// second exit. Refusing the adoption stops the ghost from existing, which is
/// the root of the race; `recent_exit_covers` is the second line, for any path
/// that creates the row anyway.
pub fn adoption_allowed(exited_at: Option<std::time::Instant>, now: std::time::Instant, grace: std::time::Duration) -> bool {
    match exited_at {
        Some(at) => now.saturating_duration_since(at) >= grace,
        None => true,
    }
}

pub async fn close_open_position(
    pool: &SqlitePool,
    strategy: &str,
    token_id: &str,
) {
    // Every engine exit funnels through here, so this is where the tombstone
    // that keeps chain-sync from re-adopting a just-sold token is written.
    note_recent_exit(token_id);
    if let Err(e) = sqlx::query(
        "DELETE FROM open_positions WHERE strategy = ? AND token_id = ?"
    )
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB close_open_position failed: {}", e);
    }
}

/// Does a live (non-simulated) row exist for this squadron's strategy on
/// `token_id`? `None` when the read failed, so a caller never takes a failed
/// read for "no row".
pub async fn live_open_position_exists(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str) -> Option<bool> {
    sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM open_positions WHERE (squadron_id = ? OR squadron_id = '') AND strategy = ? AND token_id = ? AND ghost_mode = 0"
    )
    .bind(squadron_id).bind(strategy).bind(token_id)
    .fetch_one(pool).await
    .ok()
    .map(|n| n > 0)
}

/// [`close_open_position`] for one squadron's row only. Two squadrons can
/// run the same viper on the same leg; closing by strategy and token alone
/// deleted the other squadron's row too, whose holding was then re-adopted at
/// the wallet's size.
pub async fn close_open_position_for(
    pool: &SqlitePool,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
) {
    note_recent_exit(token_id);
    if let Err(e) = sqlx::query(
        // A row from before the squadron column holds '' and is this one's.
        "DELETE FROM open_positions WHERE (squadron_id = ? OR squadron_id = '') AND strategy = ? AND token_id = ?"
    )
    .bind(squadron_id)
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB close_open_position_for failed: {}", e);
    }
}

/// Clear all live (non-ghost) open_positions rows in one shot.
///
/// Called at startup in LIVE mode (`GHOST_MODE = false`) to wipe every row written
/// by prior sessions before the chain-sync re-adopts the true on-chain state.
/// This ensures the UI and LLM Advisor see zero stale rows from crashed sessions,
/// avoided-fill orders, or orphan accumulation cycles — even if a prior session's
/// `close_open_position` never ran.
///
/// Ghost-mode rows (`ghost_mode = 1`) are intentionally preserved so simulated
/// trade history remains coherent across live/ghost restarts.
///
/// Returns the number of rows deleted.
pub async fn purge_all_live_open_positions(pool: &SqlitePool) -> usize {
    match sqlx::query("DELETE FROM open_positions WHERE ghost_mode = 0")
        .execute(pool)
        .await
    {
        Ok(r)  => r.rows_affected() as usize,
        Err(e) => { error!("❌ DB purge_all_live_open_positions failed: {}", e); 0 }
    }
}

/// Returns true if a `trades` row already exists for `market` whose share count
/// matches `shares` within a small dust tolerance.
///
/// Used by `purge_stale_open_positions` to decide whether a stale (vanished-from-
/// wallet) position was ALREADY booked to the ledger — either by the strategy's own
/// close path or by the idempotent settlement path (`record_settlement_trade_idempotent`).
/// Matching on market+shares (rather than market+side) intentionally covers the
/// arbitrage case where a resolved YES+NO pair is booked as a single YES-side
/// settlement row: the NO leg shares equal the pair size, so it still matches and is
/// correctly NOT re-booked. If a match exists we must NOT fabricate a second row.
/// How far back a just-made exit can cover a later reconcile booking.
///
/// Long enough to span the Data API's indexing lag, a 60-second drift tick and
/// the 300-second cleanup loop, which is the whole chain that produced the
/// 2026-10-06 phantom. Short enough that a separate later position on the same
/// market is not mistaken for the earlier one. A correctness bound against
/// venue lag, not a strategy setting.
const RECENT_EXIT_COVER_SECS: i64 = 900;

/// Whether a real exit this strategy just booked already accounts for `qty`.
///
/// `market_has_matching_trade` matches sizes to 0.001, which an exact match
/// needs. An engine exit is not exact: it sells a two-decimal order size and
/// leaves sub-minimum dust in the wallet, so the size a later sweep preserves
/// (the full holding) differs from the size the exit booked by that dust. On
/// 2026-10-06 the stop booked 5.06 and the sweep found 5.0684 to book; 0.0084
/// exceeded the tolerance and the same sale was booked twice.
///
/// Scoped to the same strategy, market and side, within
/// `RECENT_EXIT_COVER_SECS`, and to a residue of under one hundredth of a share
/// ABOVE the booked size. That is the exact mechanism: buys produce four-decimal
/// share counts and sells floor to two decimals, so the residue is always below
/// 0.01, and the re-adopted ghost carries the pre-sale holding, so it is never
/// smaller than what was sold.
///
/// The tolerance must not be wider. A first version used `MIN_ORDER_SHARES`
/// (1.0) on the theory that anything larger would have been sold, which is
/// false: the venue minimum is 5 shares and FairValue holds a smaller
/// remainder to settlement. A stop that sold 3.00 of 5.06 leaves 2.06 held; if
/// the operator then sells that by hand, |3.00 - 2.06| = 0.94 would have read
/// as dust and a real sale would have left the ledger. The 2026-09-13 case is
/// untouched by design: there the engine had booked nothing to cover it.
///
/// An adopted row is nobody's, so any viper's exit covers it: a wallet listing
/// that lags the sale is adopted that way [B186].
pub async fn recent_exit_covers(pool: &SqlitePool, strategy: &str, market: &str, side: &str, qty: Decimal) -> bool {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT shares FROM trades
          WHERE (strategy = ?1 OR ?1 = 'ChainAdopted') AND market = ?2 AND side = ?3 AND ghost = 0
            AND julianday(replace(substr(ts, 1, 19), 'T', ' ')) >= julianday('now', ?4)"
    )
    .bind(strategy).bind(market).bind(side)
    .bind(format!("-{RECENT_EXIT_COVER_SECS} seconds"))
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    rows.iter().any(|s| {
        s.parse::<Decimal>()
            .map(|booked| {
                let residue = qty - booked;
                residue >= Decimal::ZERO && residue < EXIT_DUST_SHARES
            })
            .unwrap_or(false)
    })
}

/// The most an engine exit leaves behind: sells floor to two decimals.
const EXIT_DUST_SHARES: Decimal = Decimal::from_parts(1, 0, 0, false, 2); // 0.01

pub async fn market_has_matching_trade(pool: &SqlitePool, market: &str, side: &str, shares: Decimal, since: Option<&str>) -> bool {
    let share_dust = Decimal::new(1, 3); // 0.001
    // Simulated rows (GBoost's and Anchor's shadow lanes) carry the real market
    // name at the real size; without the filter a real settlement booked a
    // moment later would read as already recorded and never reach the ledger.
    // [B119] The side too: a strategy's YES and NO legs on one market are the
    // same size, and matched on market and size alone the second leg to reach
    // the sweep read as the first leg's booking and was dropped unbooked
    // (production trades 546 and 562, 2026-11-17). And `since`, the position's
    // own open time when the caller has it: Kalshi hourly markets repeat the
    // same question text hour after hour and Time Decay the same size, so a
    // booking written before this position opened cannot be its booking. A row
    // adopted from a lagging positions list AFTER the strategy's exit booked
    // the sale is the one case this narrows; `adoption_allowed` holds such a
    // re-adoption off for `CHAIN_ADOPT_EXIT_GRACE_SECS` first.
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT shares FROM trades WHERE market = ? AND side = ? AND COALESCE(ghost, 0) = 0 AND ts >= ? AND reason <> ?",
    )
        .bind(market)
        .bind(side)
        .bind(since.unwrap_or(""))
        // A netted pair's own row is filed "YES" at the pair size: it is not a
        // sale of either leg. A leg kept after a pair booking at that same size
        // read it as its own sale and the next pair went unbooked (release
        // review D1). Pair rows are matched by `netted_pair_booked_since`.
        .bind(NETTED_PAIR_REASON)
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    rows.iter().any(|s| {
        s.parse::<Decimal>()
            .map(|v| (v - shares).abs() <= share_dust)
            .unwrap_or(false)
    })
}

/// Has a settled arb PAIR already been booked for this market at this size?
///
/// TWO paths book a resolved YES+NO pair as ONE row (side "YES", shares = pairs),
/// and both must be recognized here:
///
///   * `record_settled_arb_trade` — `Settlement (YES+NO → $1.00)`
///   * `detect_orphaned_arb_settlements` — `Settlement (auto-redeemed by Polymarket)`
///
/// Either way both legs are covered by that single row and the pair's economics are
/// already netted in it. Missing the second reason leaves the same double-book alive
/// through a sibling path — and that path's own row cleanup is a `let _ = DELETE`,
/// so a busy database silently leaves the leg rows behind for this sweep to find.
///
/// Side-scoped settlement dedup therefore cannot see it from the NO leg: a leftover
/// NO row whose market has resolved finds no side="NO" settlement and books a
/// spurious extra loss of `entry × qty` on top of the netted pair. Leftover legs are
/// reachable in ordinary operation — a crash between the redeem transaction and
/// `purge_settled_legs`, a failed purge, or the operator redeeming in the Polymarket
/// UI rather than in-app.
///
/// Matched on the exact combined reason rather than by widening the side-scoped
/// check, because the legitimate two-leg "pending redemption" accrual books one row
/// PER side and must not suppress its own second leg.
pub async fn market_has_settled_arb_pair(
    pool: &SqlitePool,
    market: &str,
    shares: Decimal,
) -> bool {
    let share_dust = Decimal::new(1, 3); // 0.001
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT shares FROM trades
          WHERE market = ?
            AND reason IN ('Settlement (YES+NO → $1.00)',
                           'Settlement (auto-redeemed by Polymarket)')"
    )
        .bind(market)
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    rows.iter().any(|s| {
        s.parse::<Decimal>()
            .map(|booked| (booked - shares).abs() <= share_dust)
            .unwrap_or(false)
    })
}

/// How long a stale `open_positions` row may be deferred awaiting a settlement
/// answer before the sweep stops deferring and lets it fall back to the
/// pre-existing mark-priced reconciliation.
///
/// Bounded by AGE rather than by attempts — attempt counts do not survive a
/// restart, and an unbounded defer would replace a permanent silent delete with
/// a permanent phantom row, which is the same bug wearing the opposite sign.
/// Shared by every venue's settlement sweep so the policy cannot drift apart.
pub const SETTLEMENT_DEFER_MAX_SECS: i64 = 24 * 3600;

/// Non-ghost, venue-confirmed `open_positions` rows as `(token_id, ts)` —
/// the candidate set every venue's settlement sweep starts from.
///
/// `pending` rows are excluded on purpose: a pending row may be an order that
/// never filled, and asking a venue what a never-held position settled at can
/// only fabricate a booking. Ghost rows hold nothing at any venue by
/// definition, so a settlement lookup for one is meaningless (and booking one
/// would corrupt the simulated ledger — see the ghost exclusion on
/// `purge_stale_open_positions`).
/// The asset shard that already holds an `open_positions` row for `token_id`, if any.
///
/// Chain-sync must decide which shard owns a live wallet position. It used to decide
/// that by string-matching the market title against "bitcoin", "ethereum" and
/// "solana" (`infer_asset_from_title`), which is a guess at information the engine
/// already has: every row this engine writes records its `squadron_id`,
/// `market_class` and `underlying` at entry. A market outside those three words —
/// a sports moneyline, say — matched nothing and routed nowhere, and on 2026-09-17
/// that caused the purge to delete a row for shares the wallet still held and book
/// a fabricated exit, four times over, on one tennis market.
///
/// Asking the databases which one owns the token answers the question exactly for
/// every position DRADIS opened, whatever its market is called. The title guess
/// remains as the fallback for a token no shard has a row for, which is the genuine
/// "bought outside DRADIS" case.
///
/// GHOST ROWS ARE NOT OWNERS. Ghost mode simulates against real market data and
/// real token ids, so a simulated row can carry the same `token_id` as a position
/// the wallet genuinely holds. `purge_stale_open_positions` excludes them for this
/// reason and says why at length; the same exclusion belongs here, because the
/// caller uses this answer to write real chain shares and prices onto the row it
/// points at. Without the filter, an operator evaluating in ghost mode against a
/// wallet holding real positions would watch chain data overwrite their paper
/// ledger.
///
/// Read-only. There is no index on `token_id`, so this is a scan per shard, but
/// `open_positions` holds only currently-open rows (tens at most) and this runs
/// once per live wallet position per 300 s sweep.
pub async fn asset_owning_token(token_id: &str) -> Option<String> {
    let mut owners: Vec<String> = Vec::new();
    for asset in available_assets() {
        let Some(pool) = pool_for(&asset) else { continue };
        let found: Option<(String,)> = sqlx::query_as(
            "SELECT token_id FROM open_positions WHERE token_id = ? AND ghost_mode = 0 LIMIT 1"
        )
        .bind(token_id)
        .fetch_optional(&pool)
        .await
        .unwrap_or(None);
        if found.is_some() {
            owners.push(asset);
        }
    }
    // More than one shard claiming the same token is the cross-asset leak this
    // file's own comments record as previously observed. Picking the first
    // alphabetically would hide it, and the wrong shard may be the unmanaged one,
    // so say so and take the first deterministically.
    if owners.len() > 1 {
        warn!("⚠️ Chain-sync: token {} has an open_positions row in MORE THAN ONE shard ({}). \
               Routing to '{}'. This is cross-asset row leakage and the other shard's row is stale.",
              &token_id[..token_id.len().min(14)], owners.join(", "), owners[0]);
    }
    owners.into_iter().next()
}

/// Does ANY open-positions row already claim `token_id`?
///
/// A venue's `positions()` answers for the whole account, while each squadron's
/// dashboard sweep attributes holdings from its own guard map alone, and that
/// map is created fresh on every market rotation and every restart. So a
/// holding the account genuinely owns through a viper looked unowned to any
/// sweep whose map did not hold it: another squadron's (three Kalshi squadrons
/// shared one account from 2026-10-18, and each adopted the others' fills as
/// "ChainAdopted" rows of its own), or the owning squadron's own first sweep
/// after a rotation while the leg was still held. The duplicate rows went
/// stale when the viper sold, were booked ten minutes later as $0 off-strategy
/// exits with a "correct by hand" warning, and, had the position settled on
/// the exchange instead, would have booked the settlement again (the dedupe
/// matches on the market NAME, and an adopted row carries the ticker).
///
/// The rule is therefore: a holding is an orphan only when NO row in any
/// database claims the token, whatever its squadron or strategy. Rows with an
/// empty `squadron_id` predate squadrons and still claim. Ghost rows do not: a
/// simulated position holds nothing on the venue.
///
/// `Err` is "could not tell", which the caller must treat as "do not adopt":
/// a missed adoption is retried on the next sweep thirty seconds later, a
/// duplicate is a wrong ledger row.
pub async fn open_row_claims_token_in(pool: &SqlitePool, token_id: &str) -> Result<bool, sqlx::Error> {
    let found: Option<(i64,)> = sqlx::query_as(
        "SELECT 1 FROM open_positions WHERE token_id = ? AND ghost_mode = 0 LIMIT 1",
    )
    .bind(token_id)
    .fetch_optional(pool)
    .await?;
    if found.is_some() { return Ok(true); }
    // [E130] A live basket leg still being sent owns what it buys: its row
    // is written when the basket ends, which a slow repair can put past the
    // adoption grace.
    let sending: Option<(i64,)> = sqlx::query_as(
        "SELECT 1 FROM script_basket_legs WHERE token_id = ? AND ghost_mode = 0 AND state = 'sending' LIMIT 1",
    )
    .bind(token_id)
    .fetch_optional(pool)
    .await
    .unwrap_or(None);
    Ok(sending.is_some())
}

/// [E130] Whether a live basket holds, or is sending, either of `tokens`: a
/// single buy there would share the basket leg's row (one row, two
/// holdings) or, on a venue that nets, fold into it.
pub async fn basket_claims_tokens(tokens: &[&str]) -> Result<bool, sqlx::Error> {
    basket_claims_in(&all_pools(), tokens).await
}

pub(crate) async fn basket_claims_in(pools: &[SqlitePool], tokens: &[&str]) -> Result<bool, sqlx::Error> {
    for pool in pools {
        for t in tokens {
            let row: Option<(i64,)> = sqlx::query_as(
                "SELECT 1 FROM open_positions WHERE token_id = ? AND basket_id IS NOT NULL LIMIT 1"
            ).bind(t).fetch_optional(pool).await?;
            if row.is_some() { return Ok(true); }
            let row: Option<(i64,)> = sqlx::query_as(
                "SELECT 1 FROM script_basket_legs WHERE token_id = ? AND state = 'sending' LIMIT 1"
            ).bind(t).fetch_optional(pool).await.unwrap_or(None);
            if row.is_some() { return Ok(true); }
        }
    }
    Ok(false)
}

/// [E130] The live basket legs `strategy` holds on `squadron_id`:
/// (token, market, side, entry price, shares, entry fee, opened at,
/// basket id, leg index).
#[allow(clippy::type_complexity)]
pub async fn live_basket_rows(strategy: &str, squadron_id: &str)
    -> Vec<(String, String, String, String, String, Option<String>, String, String, i64)> {
    let mut out = Vec::new();
    for pool in all_pools() {
        let rows: Vec<(String, String, String, String, String, Option<String>, String, String, i64)> = sqlx::query_as(
            "SELECT token_id, market, side, entry_price, shares, entry_fee, ts, basket_id, COALESCE(leg_index, 0)
               FROM open_positions WHERE strategy = ? AND squadron_id = ? AND basket_id IS NOT NULL"
        ).bind(strategy).bind(squadron_id).fetch_all(&pool).await.unwrap_or_default();
        out.extend(rows);
    }
    out
}

/// [E130] Mark an open-positions row as a live basket's leg.
pub async fn set_open_position_basket(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str, basket_id: &str, leg_index: usize) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET basket_id = ?, leg_index = ? WHERE squadron_id = ? AND strategy = ? AND token_id = ?"
    ).bind(basket_id).bind(leg_index as i64).bind(squadron_id).bind(strategy).bind(token_id).execute(pool).await {
        error!("❌ DB basket mark failed for {token_id}: {e}");
    }
}

/// [E130] Whether any open-positions row, of any viper and either mode, or a
/// live basket leg still being sent, is on one of `tokens`: a basket leg is
/// refused there, as a venue that nets would fold it into that position.
pub async fn tokens_in_use(tokens: &[&str]) -> Result<bool, sqlx::Error> {
    for pool in all_pools() {
        for t in tokens {
            let row: Option<(i64,)> = sqlx::query_as("SELECT 1 FROM open_positions WHERE token_id = ? LIMIT 1")
                .bind(t).fetch_optional(&pool).await?;
            if row.is_some() { return Ok(true); }
            let row: Option<(i64,)> = sqlx::query_as("SELECT 1 FROM script_basket_legs WHERE token_id = ? AND state = 'sending' LIMIT 1")
                .bind(t).fetch_optional(&pool).await?;
            if row.is_some() { return Ok(true); }
        }
    }
    Ok(false)
}

/// [E130] The live basket `strategy` holds on `squadron_id`, if any.
pub async fn open_basket_for(strategy: &str, squadron_id: &str) -> Result<Option<String>, sqlx::Error> {
    for pool in all_pools() {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT basket_id FROM open_positions WHERE strategy = ? AND squadron_id = ? AND basket_id IS NOT NULL LIMIT 1"
        ).bind(strategy).bind(squadron_id).fetch_optional(&pool).await?;
        if let Some((id,)) = row { return Ok(Some(id)); }
    }
    Ok(None)
}

/// [E130] One leg of a live basket as the write-ahead table holds it.
#[derive(Debug, Clone)]
pub struct BasketLegRecord {
    pub basket_id: String,
    pub leg_index: usize,
    pub squadron_id: String,
    pub script: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub price: Decimal,
    pub shares: Decimal,
    pub ghost: bool,
}

/// [E130] Write a leg as `sending`, before its order goes out. `false` when
/// the write failed: the leg is then not sent.
pub async fn basket_leg_sending(pool: &SqlitePool, l: &BasketLegRecord) -> bool {
    match sqlx::query(
        "INSERT OR REPLACE INTO script_basket_legs
         (basket_id, leg_index, squadron_id, script, token_id, market, side, price, shares, ghost_mode, state, ts)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'sending', ?)"
    )
    .bind(&l.basket_id).bind(l.leg_index as i64).bind(&l.squadron_id).bind(&l.script).bind(&l.token_id)
    .bind(&l.market).bind(&l.side).bind(l.price.to_string()).bind(l.shares.to_string()).bind(l.ghost as i32)
    .bind(Utc::now().to_rfc3339())
    .execute(pool).await {
        Ok(_) => true,
        Err(e) => { error!("❌ DB basket leg write failed for {}#{}: {e}", l.basket_id, l.leg_index); false }
    }
}

/// [E130] What became of a leg: `filled`, `sold`, `naked`, `unfilled`,
/// `unsent`, `interrupted`.
pub async fn basket_leg_done(pool: &SqlitePool, basket_id: &str, leg_index: usize, state: &str, filled: Decimal, note: &str) {
    if let Err(e) = sqlx::query(
        "UPDATE script_basket_legs SET state = ?, filled = ?, note = ?, ts = ? WHERE basket_id = ? AND leg_index = ?"
    ).bind(state).bind(filled.to_string()).bind(note).bind(Utc::now().to_rfc3339()).bind(basket_id).bind(leg_index as i64)
    .execute(pool).await {
        error!("❌ DB basket leg update failed for {basket_id}#{leg_index}: {e}");
    }
}

/// [E130] Legs still `sending` that were written before `before` (this
/// process's start): a restart found their basket mid-send.
pub async fn basket_legs_sending(pool: &SqlitePool, before: DateTime<Utc>) -> Vec<BasketLegRecord> {
    let rows: Vec<(String, i64, String, String, String, String, String, String, String, i64)> = sqlx::query_as(
        "SELECT basket_id, leg_index, squadron_id, script, token_id, market, side, price, shares, ghost_mode
           FROM script_basket_legs WHERE state = 'sending' AND ts < ?"
    ).bind(before.to_rfc3339()).fetch_all(pool).await.unwrap_or_default();
    rows.into_iter().map(|(b, i, sq, sc, t, m, sd, p, n, g)| BasketLegRecord {
        basket_id: b, leg_index: i.max(0) as usize, squadron_id: sq, script: sc, token_id: t, market: m, side: sd,
        price: p.parse().unwrap_or_default(), shares: n.parse().unwrap_or_default(), ghost: g != 0,
    }).collect()
}

/// [`open_row_claims_token_in`] across every registered pool: the squadrons
/// sharing an account may file to different database files.
pub async fn open_row_claims_token(token_id: &str) -> Result<bool, sqlx::Error> {
    for pool in all_pools() {
        if open_row_claims_token_in(&pool, token_id).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// [B183] Has the account sweep filed contracts on this token as its own row?
pub async fn adopted_row_on_token(token_id: &str) -> Result<bool, sqlx::Error> {
    for pool in all_pools() {
        let found: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND strategy = 'ChainAdopted' LIMIT 1",
        ).bind(token_id).fetch_optional(&pool).await?;
        if found.is_some() { return Ok(true); }
    }
    Ok(false)
}

/// How long a holding must stay unclaimed before a sweep adopts it.
///
/// The owner writes its open-positions row AFTER the fill returns (guard,
/// lifecycle, entry ledger, then the row), and another squadron's sweep whose
/// `positions()` call lands inside that window sees an unclaimed holding. A
/// genuine orphan (prior session, manual trade) is still there a minute later;
/// a fresh fill has its row by then.
pub const UNCLAIMED_ADOPT_GRACE_SECS: u64 = 60;

static UNCLAIMED_SINCE: OnceLock<std::sync::Mutex<std::collections::HashMap<(String, String), std::time::Instant>>> =
    OnceLock::new();

fn unclaimed_since() -> &'static std::sync::Mutex<std::collections::HashMap<(String, String), std::time::Instant>> {
    UNCLAIMED_SINCE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Pure rule behind [`unclaimed_holding_adoptable`]: the holding is adoptable
/// once it has been unclaimed for `grace`; returns the moment to remember.
pub fn adoption_due(first_seen: Option<std::time::Instant>, now: std::time::Instant, grace: std::time::Duration) -> (bool, std::time::Instant) {
    match first_seen {
        Some(t) => (now.saturating_duration_since(t) >= grace, t),
        None => (false, now),
    }
}

/// Note that `squadron_id`'s sweep found `token_id` unclaimed now; true once
/// it has been unclaimed for [`UNCLAIMED_ADOPT_GRACE_SECS`].
pub fn unclaimed_holding_adoptable(squadron_id: &str, token_id: &str) -> bool {
    unclaimed_holding_adoptable_after(squadron_id, token_id, UNCLAIMED_ADOPT_GRACE_SECS)
}

/// [`unclaimed_holding_adoptable`] with its own grace, for the longer wait an
/// out-of-scope adoption takes ([B112]).
pub fn unclaimed_holding_adoptable_after(squadron_id: &str, token_id: &str, grace_secs: u64) -> bool {
    let now = std::time::Instant::now();
    let mut map = match unclaimed_since().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    let key = (squadron_id.to_string(), token_id.to_string());
    let (due, since) = adoption_due(map.get(&key).copied(), now, std::time::Duration::from_secs(grace_secs));
    map.insert(key, since);
    due
}

// ─── [B112] Which squadron may adopt an unclaimed holding ───────────────────
//
// Every squadron on a shared account (Kalshi, Polymarket US) sweeps the whole
// account's holdings, and before B112 the first to pass the grace adopted any
// unclaimed one: a `KXETH` orphan could be filed under `btc-open` or the sports
// squadron, its P&L and settlement booked to a squadron that never flies it.
// A holding now goes to the squadron whose kind fits it; one that fits no
// running squadron is still filed (by anyone, after a longer wait) so it is
// never left unrecorded.

/// What a squadron flies, or what a holding is, for adoption purposes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdoptionKind {
    /// A crypto market; `Some(underlying)` when known (`btc`, `eth`, ...),
    /// `None` for a squadron that flies every crypto underlying.
    Crypto(Option<String>),
    /// Any non-crypto market (sports, politics, ...). One bucket on purpose:
    /// a sports squadron may file a politics orphan when nothing else fits,
    /// which is only a filing label (no viper manages a `ChainAdopted` row).
    Other,
    /// Cannot tell. Fits everything, which is the pre-B112 behavior.
    Unknown,
}

impl AdoptionKind {
    /// A squadron's kind from its id (`{asset}-open[-name]`): a crypto asset
    /// slug is that underlying; `helm` is Unknown (the operator's market can be
    /// anything); every other asset is a non-crypto class.
    pub fn of_squadron(squadron_id: &str) -> Self {
        let asset = squadron_id.split("-open").next().unwrap_or(squadron_id);
        match asset {
            // [E110] Any coin the table knows is that underlying.
            a if crate::helpers::coins::is_slug(a) => Self::Crypto(Some(a.to_string())),
            // An operator-deployed crypto market (`crypto-open[-name]`) or a
            // Polymarket US wing over every coin.
            "crypto" | "us-crypto" => Self::Crypto(None),
            "" | "helm" => Self::Unknown,
            a if a.starts_with("helm") => Self::Unknown,
            _ => Self::Other,
        }
    }

    /// Whether a squadron of kind `self` is the right owner for a holding of
    /// kind `holding`.
    pub fn fits(&self, holding: &AdoptionKind) -> bool {
        match (self, holding) {
            (Self::Unknown, _) | (_, Self::Unknown) => true,
            (Self::Other, Self::Other) => true,
            (Self::Crypto(a), Self::Crypto(b)) => match (a, b) {
                (Some(a), Some(b)) => a == b,
                _ => true,
            },
            _ => false,
        }
    }
}

/// How long an out-of-scope holding waits before a squadron that does not fit
/// it files it anyway: long enough for the fitting squadron, if one runs, to
/// have swept (dashboard syncs are every 30 s) many times over.
pub const OUT_OF_SCOPE_ADOPT_GRACE_SECS: u64 = 600;
/// A squadron counts as running for [`fitting_squadron_running`] while it has
/// swept within this window.
const ADOPTION_SCOPE_FRESH_SECS: u64 = 300;

static ADOPTION_SCOPES: OnceLock<std::sync::Mutex<std::collections::HashMap<String, (AdoptionKind, std::time::Instant)>>> =
    OnceLock::new();

fn adoption_scopes() -> &'static std::sync::Mutex<std::collections::HashMap<String, (AdoptionKind, std::time::Instant)>> {
    ADOPTION_SCOPES.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

static ADOPTION_KINDS: OnceLock<std::sync::Mutex<std::collections::HashMap<String, AdoptionKind>>> = OnceLock::new();

fn adoption_kinds() -> &'static std::sync::Mutex<std::collections::HashMap<String, AdoptionKind>> {
    ADOPTION_KINDS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Record what a squadron flies, from what its registration knows (the
/// market's underlying), so the id never has to be parsed for it: an XRP
/// rotation registers as `btc-open` and an operator's crypto deployment as
/// `crypto-open`, neither of which the id says correctly.
pub fn set_adoption_kind(squadron_id: &str, kind: AdoptionKind) {
    let mut map = match adoption_kinds().lock() { Ok(g) => g, Err(p) => p.into_inner() };
    map.insert(squadron_id.to_string(), kind);
}

/// A squadron's kind: the registered one, else read from its id.
pub fn adoption_kind_of(squadron_id: &str) -> AdoptionKind {
    let map = match adoption_kinds().lock() { Ok(g) => g, Err(p) => p.into_inner() };
    map.get(squadron_id).cloned().unwrap_or_else(|| AdoptionKind::of_squadron(squadron_id))
}

/// Record that `squadron_id` swept the account successfully just now. Called
/// only once the venue's positions have been read, so a squadron whose reads
/// keep failing does not hold other squadrons back as the "running" owner.
pub fn note_adoption_scope(squadron_id: &str) {
    let kind = adoption_kind_of(squadron_id);
    let mut map = match adoption_scopes().lock() { Ok(g) => g, Err(p) => p.into_inner() };
    map.insert(squadron_id.to_string(), (kind, std::time::Instant::now()));
}

/// Pure rule behind [`fitting_squadron_running`].
pub fn fitting_squadron_among<'a>(
    others: impl IntoIterator<Item = (&'a str, &'a AdoptionKind, std::time::Duration)>,
    me: &str,
    holding: &AdoptionKind,
    fresh: std::time::Duration,
) -> bool {
    // An Unknown squadron fits everything, so it is not counted as the owner
    // that others wait for: it would absorb every out-of-scope holding.
    others.into_iter().any(|(id, kind, age)| {
        id != me && age <= fresh && *kind != AdoptionKind::Unknown && kind.fits(holding)
    })
}

/// Whether some other squadron that has swept recently fits `holding`.
pub fn fitting_squadron_running(me: &str, holding: &AdoptionKind) -> bool {
    let map = match adoption_scopes().lock() { Ok(g) => g, Err(p) => p.into_inner() };
    let now = std::time::Instant::now();
    fitting_squadron_among(
        map.iter().map(|(id, (k, at))| (id.as_str(), k, now.saturating_duration_since(*at))),
        me, holding, std::time::Duration::from_secs(ADOPTION_SCOPE_FRESH_SECS),
    )
}

/// The adoption decision for one unclaimed holding on one sweep [B112].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdoptionVerdict {
    /// This squadron fits: adopt after the normal grace.
    Mine,
    /// Another running squadron fits: leave it to that one.
    Theirs,
    /// Nobody running fits: adopt after [`OUT_OF_SCOPE_ADOPT_GRACE_SECS`].
    Fallback,
}

/// Decide who adopts `holding` from `squadron_id`'s sweep.
pub fn adoption_verdict(squadron_id: &str, holding: &AdoptionKind) -> AdoptionVerdict {
    let mine = adoption_kind_of(squadron_id);
    verdict_for(&mine, holding, || fitting_squadron_running(squadron_id, holding))
}

/// Pure rule behind [`adoption_verdict`].
pub fn verdict_for(mine: &AdoptionKind, holding: &AdoptionKind, other_fits: impl FnOnce() -> bool) -> AdoptionVerdict {
    if mine.fits(holding) {
        AdoptionVerdict::Mine
    } else if other_fits() {
        AdoptionVerdict::Theirs
    } else {
        AdoptionVerdict::Fallback
    }
}

/// Whether `squadron_id` may adopt the unclaimed `token_id` (of kind `holding`)
/// on this sweep: the grace has passed for its verdict. Logs the out-of-scope
/// cases once per decision.
pub fn may_adopt_unclaimed(squadron_id: &str, token_id: &str, holding: &AdoptionKind) -> bool {
    match adoption_verdict(squadron_id, holding) {
        AdoptionVerdict::Mine => unclaimed_holding_adoptable(squadron_id, token_id),
        AdoptionVerdict::Theirs => {
            forget_unclaimed_holding(squadron_id, token_id);
            debug!("[{squadron_id}] {token_id} ({holding:?}) belongs to another running squadron — not adopting [B112]");
            false
        }
        AdoptionVerdict::Fallback => {
            let due = unclaimed_holding_adoptable_after(squadron_id, token_id, OUT_OF_SCOPE_ADOPT_GRACE_SECS);
            if due {
                warn!("🧾 [{squadron_id}] {token_id} ({holding:?}) is unclaimed and no running squadron flies it; filing it here so it is not left unrecorded [B112]");
            }
            due
        }
    }
}

/// Forget an unclaimed sighting: the holding is now claimed, adopted, or gone.
pub fn forget_unclaimed_holding(squadron_id: &str, token_id: &str) {
    if let Ok(mut map) = unclaimed_since().lock() {
        map.remove(&(squadron_id.to_string(), token_id.to_string()));
    }
}

/// Process-wide gate around adopting an unclaimed holding.
///
/// Each squadron's dashboard sweep checks "does any row claim this token?" and
/// then inserts; two sweeps that both passed the grace window in the same pass
/// both saw it unclaimed and both wrote (2026-10-29 08:12 ET: sports-open and
/// politics-open adopted the same 56.16 Kalshi contracts 0.4 ms apart). The
/// check and the insert now run under one lock, and the insert itself refuses
/// when ANY non-ghost row claims the token, whatever its strategy or squadron.
static ADOPTION_GATE: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

fn adoption_gate() -> &'static tokio::sync::Mutex<()> {
    ADOPTION_GATE.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Adopt a holding no open-positions row claims, once across every squadron
/// and database file. Returns whether THIS call wrote the row.
///
/// `claim_pools` is every pool a claiming row could live in (the squadrons
/// sharing an account may file to different files); the row is written to
/// `pool`. The row is wallet-sized (`engine_attributed = 0`), so a later sweep
/// may resize it to the account through [`follow_account_holding`].
pub async fn adopt_unclaimed_holding_in(
    claim_pools: &[SqlitePool],
    pool: &SqlitePool,
    scope: &TradeScope,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
) -> bool {
    let _gate = adoption_gate().lock().await;
    for p in claim_pools {
        match open_row_claims_token_in(p, token_id).await {
            Ok(false) => {}
            Ok(true) => return false,
            Err(e) => {
                warn!("Adoption of {token_id} skipped this pass — open-row lookup failed: {e}");
                return false;
            }
        }
    }
    note_confirmation(token_id);
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    let venue = resolved_venue(scope);
    match sqlx::query(
        "INSERT INTO open_positions
         (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, status, squadron_id,
          venue, market_class, underlying, engine_attributed)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, 0, 'confirmed', ?, ?, ?, ?, 0
         WHERE NOT EXISTS (
             SELECT 1 FROM open_positions WHERE token_id = ? AND ghost_mode = 0
         )"
    )
    .bind(&ts)
    .bind(sid)
    .bind(strategy)
    .bind(token_id)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(shares.to_string())
    .bind(squadron_id)
    .bind(venue)
    .bind(scope.market_class.clone())
    .bind(scope.underlying.clone())
    .bind(token_id)
    .execute(pool)
    .await {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB adopt_unclaimed_holding failed: {}", e); false }
    }
}

/// [`adopt_unclaimed_holding_in`] with every registered pool as the claim scan.
pub async fn adopt_unclaimed_holding(
    pool: &SqlitePool,
    scope: &TradeScope,
    squadron_id: &str,
    strategy: &str,
    token_id: &str,
    market: &str,
    side: &str,
    entry_price: Decimal,
    shares: Decimal,
) -> bool {
    let pools = all_pools();
    adopt_unclaimed_holding_in(&pools, pool, scope, squadron_id, strategy, token_id, market, side, entry_price, shares).await
}

/// Below this, a row and the account holding are the same size.
pub const ADOPTED_RESIZE_TOLERANCE: Decimal = Decimal::from_parts(5, 0, 0, false, 3);

/// How long a changed account holding must persist before an adopted row
/// follows it. A viper's taker entry lands on the account before its row is
/// written and its exit leaves the account before its row is deleted, and
/// another squadron's sweep can read the account inside either gap; a change
/// still there a minute later is real. Same shape as [`UNCLAIMED_ADOPT_GRACE_SECS`].
pub const RESIZE_GRACE_SECS: u64 = 60;

/// A sighting older than this is forgotten: the token left `positions()` or a
/// pass ended early, and a fresh change must stand its own grace rather than
/// inherit a clock from an unrelated earlier one (three sweep intervals).
pub const RESIZE_SIGHTING_STALE_SECS: u64 = 90;

/// A sighting of a target size for an adopted row: when this target was first
/// seen and when it was last seen.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sighting { pub target: Decimal, pub since: std::time::Instant, pub last: std::time::Instant }

/// Pure rule behind [`resize_due`]: given the previous sighting, is `target`
/// due now, and what sighting should be remembered? Due is true once the same
/// target has stood for `grace`; a different target, or a previous sighting
/// older than `stale`, starts a new clock.
pub fn sighting_due(prev: Option<Sighting>, now: std::time::Instant, target: Decimal, grace: std::time::Duration, stale: std::time::Duration) -> (bool, Sighting) {
    let since = match prev {
        Some(p) if p.target == target && now.saturating_duration_since(p.last) <= stale => p.since,
        _ => now,
    };
    (now.saturating_duration_since(since) >= grace, Sighting { target, since, last: now })
}

static RESIZE_SEEN: OnceLock<std::sync::Mutex<std::collections::HashMap<String, Sighting>>> = OnceLock::new();

fn resize_seen() -> &'static std::sync::Mutex<std::collections::HashMap<String, Sighting>> {
    RESIZE_SEEN.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Note that `token_id`'s adopted row should read `target`; true once the same
/// target has been observed for `grace`. A due sighting is consumed under the
/// same lock, so two sweeps cannot both find the same change due.
fn resize_due(token_id: &str, target: Decimal, grace: std::time::Duration) -> bool {
    let now = std::time::Instant::now();
    let mut map = match resize_seen().lock() { Ok(g) => g, Err(p) => p.into_inner() };
    let (due, next) = sighting_due(map.get(token_id).copied(), now, target, grace, std::time::Duration::from_secs(RESIZE_SIGHTING_STALE_SECS));
    if due { map.remove(token_id); } else { map.insert(token_id.to_string(), next); }
    due
}

fn forget_resize(token_id: &str) {
    if let Ok(mut map) = resize_seen().lock() { map.remove(token_id); }
}

/// A standing anomaly is warned about once per token per this interval, then
/// at debug: three squadrons sweeping every thirty seconds would otherwise
/// print the same line six times a minute until someone fixes the row by hand.
const ANOMALY_WARN_EVERY_SECS: u64 = 600;

static ANOMALY_WARNED: OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> = OnceLock::new();

fn anomaly_warn_due(key: &str) -> bool {
    let map = ANOMALY_WARNED.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let mut map = match map.lock() { Ok(g) => g, Err(p) => p.into_inner() };
    let now = std::time::Instant::now();
    let due = map.get(key).is_none_or(|t| now.saturating_duration_since(*t) >= std::time::Duration::from_secs(ANOMALY_WARN_EVERY_SECS));
    if due { map.insert(key.to_string(), now); }
    due
}

/// One row [`follow_account_holding`] brought into line with the account.
/// `after` is zero when the row was closed because the account's remaining
/// contracts are all the engine's own; `booked` is the size booked off-strategy
/// (the decrement, or the whole row), zero when the row only grew.
#[derive(Debug, Clone, PartialEq)]
pub struct AdoptedResize {
    pub squadron_id: String,
    pub strategy: String,
    pub before: Decimal,
    pub after: Decimal,
    pub price: Decimal,
    pub booked: Decimal,
}

/// Where a booking made for an adopted row is filed: as the row was, with the
/// market's other ledger rows asked when the row carries no venue (same rule
/// as the purge).
async fn adopted_row_scope(pool: &SqlitePool, market: &str, venue: &Option<String>, market_class: &Option<String>, underlying: &Option<String>) -> TradeScope {
    match (venue, market_class) {
        (Some(v), Some(_)) if !v.is_empty() => TradeScope::new("", v.clone(), market_class.clone(), underlying.clone()),
        _ => {
            let looked_up = filing_scope_for_market(pool, market).await;
            TradeScope::new(
                "",
                venue.clone().filter(|v| !v.is_empty()).unwrap_or(looked_up.venue),
                market_class.clone().or(looked_up.market_class),
                underlying.clone().or(looked_up.underlying),
            )
        }
    }
}

/// Book `qty` adopted contracts that left the account, at the row's last mark
/// (at entry, labelled, with none), net of `fee`. Mirrors the purge's
/// off-strategy booking; the purge itself never reaches a live token.
async fn book_adopted_exit(pool: &SqlitePool, scope: &TradeScope, strategy: &str, market: &str, side: &str, entry: Decimal, qty: Decimal, fee: Decimal, mark: Option<Decimal>) -> (Decimal, Decimal) {
    let (exit_px, reason) = match mark {
        Some(px) => (px, format!("ChainReconcile: adopted holding left the account (est. @ ${px:.4} last mark)")),
        None => (entry, "ChainReconcile: adopted holding left the account (exit price unknown: no mark; booked at entry)".to_string()),
    };
    let pnl = (exit_px - entry) * qty - fee;
    record_trade_db(pool, scope, fee, strategy, market, side, entry, exit_px, qty, pnl, &reason, None).await;
    (exit_px, pnl)
}

/// Bring the wallet-sized row claiming `token_id` into line with what the
/// account holds now.
///
/// A row adopted from the venue is sized to the account at the moment of
/// adoption and then, until now, never again: the sweep refused to touch a
/// token that already had a row (the duplicate-adoption guard), so a holding
/// that GREW afterwards stayed at its first size. On 2026-10-29 the engine
/// carried 56.16 adopted contracts while the account held 116.56: three more
/// untracked bids had filled, collateral fell by $16, and nothing on the board
/// said why. The intl chain corrector has always resized adopted rows to the
/// wallet (`ChainCorrection::SharesAndPrice`); this is the same rule for the
/// venues whose sweep reads the account directly.
///
/// Rules, in order:
/// 1. Duplicate `ChainAdopted` rows for the token (the race this release also
///    closes) collapse to the oldest; the others are deleted unbooked, because
///    a duplicate row records nothing the venue holds.
/// 2. Any failed or unparsable read is "could not tell": nothing is written
///    this pass, as on the adoption path. A `pending` engine row on the token
///    (a resting quote, [B74]) also stops the pass: its true filled count is
///    unknown, so the remainder cannot be computed.
/// 3. Contracts a CONFIRMED engine-attributed row claims are the viper's and
///    are never moved; the adopted row gets the remainder, and its price is the
///    remainder's own cost (the account's total cost less the vipers' rows),
///    never the blended account average, kept inside (0, 1].
/// 4. Exactly one wallet-sized row must remain for the token. Two or more
///    cannot be attributed from a wallet total, so they are left alone (warned)
///    and the caller is told nothing changed. Engine rows that together claim
///    MORE than the account holds (Kalshi nets a viper's NO fill against the
///    YES leg, and the viper's YES row still stands) are the same kind of
///    unanswerable: warned and left, never booked out.
/// 5. A change within [`ADOPTED_RESIZE_TOLERANCE`] is not written; a larger
///    one is written once it has persisted for `grace` ([`RESIZE_GRACE_SECS`]).
/// 6. A shrink is money that moved: the contracts that left are booked
///    off-strategy at the row's last mark (at entry, labelled, with none), net
///    of their share of the entry fee, exactly as the purge books a vanished
///    holding. A remainder of zero while a viper still holds the leg (an
///    operator sale of the adopted lot) books the whole row and removes it; the
///    purge cannot reach it itself, because the token is still live. The row
///    is removed BEFORE the booking, and the booking only follows a delete
///    that removed it, so a repeated pass or a racing purge cannot book twice.
///
/// Returns what was done, if anything. Ghost rows are never touched.
/// Legs on which a squadron's guard stands above its rows [B79]: (squadron,
/// token) → (first seen, last seen). Process-wide, so every sweep holds the
/// leg off, not only the squadron that can see the gap; each squadron notes
/// and clears only its own entry, since another squadron's agreement with its
/// own rows says nothing about this one's; an entry not refreshed for
/// [`GUARD_GAP_STANDING_SECS`] (the owner stood down) no longer counts.
type GapKey = (String, String);
fn guard_gaps() -> &'static std::sync::Mutex<std::collections::HashMap<GapKey, (std::time::Instant, std::time::Instant)>> {
    static GAPS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<GapKey, (std::time::Instant, std::time::Instant)>>> = std::sync::OnceLock::new();
    GAPS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// How long a guard gap keeps a leg held off after its owner last saw it.
pub const GUARD_GAP_STANDING_SECS: u64 = 600;

/// Record that `squadron_id`'s guard stands above its rows on `token_id`;
/// returns how long this squadron's gap has stood.
fn note_guard_gap(squadron_id: &str, token_id: &str) -> std::time::Duration {
    let now = std::time::Instant::now();
    match guard_gaps().lock() {
        Ok(mut m) => {
            let e = m.entry((squadron_id.to_string(), token_id.to_string())).or_insert((now, now));
            e.1 = now;
            e.0.elapsed()
        }
        Err(_) => std::time::Duration::ZERO,
    }
}

/// `squadron_id`'s guards agree with its rows on `token_id` again (or it no
/// longer guards the leg): its own entry goes, nobody else's.
fn clear_guard_gap(squadron_id: &str, token_id: &str) {
    if let Ok(mut m) = guard_gaps().lock() { m.remove(&(squadron_id.to_string(), token_id.to_string())); }
}

/// Does a guard gap ANY squadron saw on `token_id` still stand?
fn guard_gap_standing(token_id: &str) -> bool {
    let fresh = std::time::Duration::from_secs(GUARD_GAP_STANDING_SECS);
    guard_gaps().lock().ok()
        .map(|m| m.iter().any(|((_, t), (_, last))| t == token_id && last.elapsed() < fresh))
        .unwrap_or(false)
}

/// What the sweeping squadron knows about a leg beyond the account's figure
/// [B77]: its own in-memory guards for the token, and whether any order of this
/// engine's still works on the leg.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepView<'a> {
    /// The squadron running the sweep.
    pub squadron_id: &'a str,
    /// What this squadron's guards hold on the token, per strategy: empty when
    /// the squadron guards nothing on it, `None` when the caller has no guard
    /// map at all (the US idle snapshot task). Each guard is compared with the
    /// squadron's own rows for that strategy: a guard above its rows is a fill
    /// the rows do not carry (a second entry on a held leg after a restart,
    /// [B79]), and nothing on the leg is reconciled, by any caller, until they
    /// agree. Rows above guards are the ordinary state after a restart and
    /// block nothing. Only a caller with a guard on the leg adopts above the
    /// engine's claim.
    pub guards: Option<Vec<(String, Decimal)>>,
    /// An order of this engine's, any squadron's, is still tracked on the leg
    /// (`lifecycle::any_lifecycle_tracks_leg`), so its filled count is the fill
    /// feed's to say: nothing on the leg is written this pass.
    pub order_working: bool,
}

impl SweepView<'static> {
    /// A caller with no guards and no orders of its own: only the adopted-row
    /// path runs, the excess-above-claim adoption never does.
    pub fn detached() -> Self {
        SweepView { squadron_id: "", guards: None, order_working: false }
    }
}

/// [B77] With NO wallet-sized row on the token and the engine's confirmed rows
/// claiming less than the account holds, the excess is adopted: a new
/// `ChainAdopted` row filed with the claiming viper's squadron, sized to the
/// excess at its own cost, written once across squadrons under the adoption
/// gate after the excess has stood for the grace. The caller's [`SweepView`]
/// holds every write off while an order works on the leg or the caller's own
/// guards disagree with its rows, as an unconfirmed row does: in both, what the
/// engine itself holds on the leg is not yet known.
pub async fn follow_account_holding_in(
    pools: &[SqlitePool],
    token_id: &str,
    held: Decimal,
    avg_price: Decimal,
    grace: std::time::Duration,
    view: SweepView<'_>,
) -> Option<AdoptedResize> {
    if view.order_working {
        // An order still working on the leg: how much of it traded is not known here.
        forget_resize(token_id);
        return None;
    }
    // [B79] The caller's guards against its own rows, strategy by strategy
    // (every status and flag, ghost rows too: a ghost guard writes a ghost row,
    // and the owners arm writes a viper's missing row wallet-sized). A guard
    // ABOVE its rows is a fill the ledger never got: the loops start with an
    // empty guard map while rows survive a restart, and a second entry on a
    // leg whose row already exists is dropped by `insert_open_position`. Then
    // neither the account nor the rows say what the engine holds on the leg,
    // and nothing is reconciled, by this caller or any other, until they
    // agree. Rows with no guard (the first lot after a restart) block nothing.
    if let Some(guards) = &view.guards {
        let mut gap_found = false;
        for (strategy, guarded) in guards {
            let mut claimed = Decimal::ZERO;
            for p in pools {
                let rows: Vec<(String,)> = match sqlx::query_as(
                    "SELECT shares FROM open_positions WHERE token_id = ? AND squadron_id = ? AND strategy = ?"
                ).bind(token_id).bind(view.squadron_id).bind(strategy).fetch_all(p).await {
                    Ok(r) => r,
                    Err(e) => { debug!("follow_account_holding: guard check read failed for {token_id} — nothing written this pass: {e}"); return None; }
                };
                for (sh,) in rows {
                    let Ok(sh) = sh.parse::<Decimal>() else { return None; };
                    claimed += sh;
                }
            }
            if *guarded > claimed + ADOPTED_RESIZE_TOLERANCE {
                gap_found = true;
                let standing = note_guard_gap(view.squadron_id, token_id);
                // A gap that has stood for the grace is a fill the rows never
                // got; one seen once is a row and a guard written a moment apart.
                if standing >= grace && anomaly_warn_due(&format!("guardgap:{}:{strategy}:{token_id}", view.squadron_id)) {
                    warn!("🧾 [{}/{strategy}] the guard holds {guarded} sh of {token_id} but its rows carry {claimed} — a fill the ledger never recorded (a second entry on a held leg after a restart?); nothing on the leg is reconciled from the account until they agree. Correct the row by hand.", view.squadron_id);
                } else {
                    debug!("follow_account_holding: [{}/{strategy}] guard {guarded} vs rows {claimed} on {token_id} — waiting", view.squadron_id);
                }
            }
        }
        if gap_found {
            forget_resize(token_id);
            return None;
        }
        clear_guard_gap(view.squadron_id, token_id);
    }
    // Some squadron's sweep found its guards above its rows on this leg and
    // the gap still stands: nothing on the leg is written from here either.
    if guard_gap_standing(token_id) {
        forget_resize(token_id);
        return None;
    }
    // 1. Collapse duplicate adopted rows (oldest by ts, then id, survives).
    let mut adopted: Vec<(usize, i64, String)> = Vec::new();
    for (i, p) in pools.iter().enumerate() {
        let rows: Vec<(i64, String)> = match sqlx::query_as(
            "SELECT id, ts FROM open_positions
              WHERE token_id = ? AND ghost_mode = 0 AND engine_attributed = 0 AND strategy = 'ChainAdopted'"
        ).bind(token_id).fetch_all(p).await {
            Ok(r) => r,
            Err(e) => { debug!("follow_account_holding: read failed for {token_id} — nothing written this pass: {e}"); return None; }
        };
        adopted.extend(rows.into_iter().map(|(id, ts)| (i, id, ts)));
    }
    if adopted.len() > 1 {
        adopted.sort_by(|a, b| a.2.cmp(&b.2).then(a.1.cmp(&b.1)));
        for (i, id, _) in adopted.iter().skip(1) {
            match sqlx::query("DELETE FROM open_positions WHERE id = ? AND strategy = 'ChainAdopted' AND engine_attributed = 0")
                .bind(id).execute(&pools[*i]).await
            {
                Ok(_) => warn!("🧾 Duplicate adopted row removed: {token_id} id {id} — the same holding was adopted more than once; the oldest row stands"),
                Err(e) => { error!("❌ DB could not remove duplicate adopted row {id} for {token_id}: {e}"); return None; }
            }
        }
    }

    // 2./3. The engine's confirmed fills, and the wallet-sized rows.
    type Row = (i64, String, String, String, String, i64, Option<String>, String, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, String);
    let mut attributed = Decimal::ZERO;
    let mut attributed_cost = Decimal::ZERO;
    let mut wallet_rows: Vec<(usize, Row)> = Vec::new();
    let mut engine_rows: Vec<(usize, Row)> = Vec::new();
    for (i, p) in pools.iter().enumerate() {
        let rows: Vec<Row> = match sqlx::query_as(
            "SELECT id, squadron_id, strategy, shares, entry_price, engine_attributed, status, market, side,
                    current_price, entry_fee, venue, market_class, underlying, ts
               FROM open_positions WHERE token_id = ? AND ghost_mode = 0 ORDER BY ts, id"
        ).bind(token_id).fetch_all(p).await {
            Ok(r) => r,
            Err(e) => { debug!("follow_account_holding: read failed for {token_id} — nothing written this pass: {e}"); return None; }
        };
        for row in rows {
            let (Ok(sh), Ok(px)) = (row.3.parse::<Decimal>(), row.4.parse::<Decimal>()) else {
                debug!("follow_account_holding: row {} on {token_id} has an unparsable size or price — nothing written this pass", row.0);
                return None;
            };
            if row.5 == 1 {
                if row.6.as_deref() != Some("confirmed") {
                    // A quote resting on the leg: how much of it traded is not known here.
                    forget_resize(token_id);
                    return None;
                }
                attributed += sh;
                attributed_cost += sh * px;
                engine_rows.push((i, row));
            } else {
                wallet_rows.push((i, row));
            }
        }
    }
    // 4. At most one wallet-sized row, and engine rows that fit inside the account.
    if wallet_rows.len() > 1 {
        let who = wallet_rows.iter().map(|(_, r)| format!("{}/{}", r.1, r.2)).collect::<Vec<_>>().join(", ");
        if anomaly_warn_due(&format!("ambiguous:{token_id}")) {
            warn!("🧾 {} wallet-sized rows claim {token_id} ({who}) — the account's {held} sh cannot be attributed between them; none resized. Correct by hand.", wallet_rows.len());
        } else {
            debug!("follow_account_holding: {} wallet-sized rows claim {token_id} ({who}) — none resized", wallet_rows.len());
        }
        forget_resize(token_id);
        return None;
    }
    let remainder = held - attributed;
    if remainder < -ADOPTED_RESIZE_TOLERANCE {
        // A viper's own sell reaches the account before its row is deleted
        // (the post-fill sync runs first), so a leg that just exited reads as
        // an over-claim for one pass: not an anomaly, not worth an operator line.
        let just_exited = recently_exited_at(token_id)
            .is_some_and(|t| t.elapsed() < std::time::Duration::from_secs(RESIZE_GRACE_SECS));
        if !just_exited && anomaly_warn_due(&format!("overclaim:{token_id}")) {
            warn!("🧾 Engine rows claim {attributed} sh of {token_id} but the account holds {held} — a wallet reading cannot say whose contracts left (a netted opposite-leg fill?); the adopted row is left as it is. Correct by hand.");
        } else {
            debug!("follow_account_holding: engine rows claim {attributed} sh of {token_id} against {held} held — nothing written");
        }
        forget_resize(token_id);
        return None;
    }
    // [B77] Contracts above what the engine's own rows claim, with no wallet-
    // sized row to carry them. This case used to return with nothing written,
    // so a leg a viper held through its own fill could carry any number of
    // untracked contracts (an operator buy, a fill from a quote the engine had
    // lost) with collateral the only sign. The viper's row is not touched; the
    // excess becomes a ChainAdopted row filed with the viper's squadron, sized
    // and priced as a growth of an adopted row is, once it has stood for the
    // grace, and once across squadrons under the adoption gate.
    if wallet_rows.is_empty() {
        if attributed <= Decimal::ZERO || remainder <= ADOPTED_RESIZE_TOLERANCE {
            forget_resize(token_id);
            return None;
        }
        // The caller must hold a guard on the leg for this: with none (another
        // squadron, the US idle snapshot task) the excess cannot be told from
        // a fill the rows lack.
        if !view.guards.as_ref().is_some_and(|g| !g.is_empty()) {
            forget_resize(token_id);
            return None;
        }
        // The excess at its own cost, inside (0, 1]; else the account's average.
        // With neither, the row would be written at a price of zero, which a
        // settlement would later score as a full dollar of profit: better to
        // wait for an average and say so.
        let one = Decimal::ONE;
        let price = if avg_price > Decimal::ZERO {
            let remainder_cost = ((held * avg_price - attributed_cost) / remainder).round_dp(6);
            if remainder_cost > Decimal::ZERO && remainder_cost <= one { Some(remainder_cost) }
            else if avg_price <= one { Some(avg_price) }
            else { None }
        } else {
            None
        };
        let Some(price) = price else {
            if anomaly_warn_due(&format!("noprice:{token_id}")) {
                warn!("🧾 The account holds {held} sh of {token_id} against {attributed} the engine's rows claim, but reports no usable average price (${avg_price}) — the excess is not adopted until it does");
            }
            forget_resize(token_id);
            return None;
        };
        if !resize_due(token_id, remainder, grace) {
            return None;
        }
        let claimants = engine_rows.iter().map(|(_, r)| format!("{} {}", r.2, r.3)).collect::<Vec<_>>().join(", ");
        // The oldest engine row across every pool files the new row.
        engine_rows.sort_by(|a, b| a.1.14.cmp(&b.1.14).then(a.1.0.cmp(&b.1.0)));
        let (i, row) = engine_rows.into_iter().next()?;
        let (_, squadron_id, _, _, _, _, _, market, side, _, _, venue, market_class, underlying, _) = row;
        let pool = &pools[i];
        let scope = adopted_row_scope(pool, &market, &venue, &market_class, &underlying).await;
        let _gate = adoption_gate().lock().await;
        // Under the gate, look again: another squadron's sweep may have written
        // a wallet-sized row for the leg since the scan above.
        for p in pools {
            match sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND engine_attributed = 0")
                .bind(token_id).fetch_one(p).await
            {
                Ok(0) => {}
                Ok(_) => { debug!("follow_account_holding: a wallet-sized row for {token_id} appeared under the gate — nothing written"); return None; }
                Err(e) => { debug!("follow_account_holding: re-read failed for {token_id} — nothing written this pass: {e}"); return None; }
            }
        }
        let ts = Utc::now().to_rfc3339();
        let sid = current_session_id();
        let venue_s = resolved_venue(&scope);
        let written = match sqlx::query(
            "INSERT INTO open_positions
             (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, status, squadron_id,
              venue, market_class, underlying, engine_attributed, chain_adopted)
             SELECT ?, ?, 'ChainAdopted', ?, ?, ?, ?, ?, 0, 'confirmed', ?, ?, ?, ?, 0, 1
             WHERE NOT EXISTS (
                 SELECT 1 FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND engine_attributed = 0
             )"
        )
        .bind(&ts).bind(sid).bind(token_id).bind(&market).bind(&side).bind(price.to_string()).bind(remainder.to_string())
        .bind(&squadron_id).bind(venue_s).bind(scope.market_class.clone()).bind(scope.underlying.clone()).bind(token_id)
        .execute(pool).await
        {
            Ok(r) => r.rows_affected() == 1,
            Err(e) => { error!("❌ DB could not adopt the {remainder} sh above the engine's claim on {token_id}: {e}"); false }
        };
        if !written {
            return None;
        }
        note_confirmation(token_id);
        warn!("🧾 Adopted {remainder} sh above the engine's claim on {token_id} [{squadron_id}]: the account holds {held} sh, the engine's own rows {attributed} ({claimants}); the rest came from no order this engine tracked (an operator buy, or a quote it lost) and is filed as ChainAdopted @ ${price}");
        return Some(AdoptedResize { squadron_id, strategy: "ChainAdopted".to_string(), before: Decimal::ZERO, after: remainder, price, booked: Decimal::ZERO });
    }
    let (i, row) = wallet_rows.remove(0);
    let (id, squadron_id, strategy, shares_s, price_s, _, _, market, side, current_price, entry_fee, venue, market_class, underlying, _) = row;
    let before: Decimal = shares_s.parse().ok()?;
    let row_price: Decimal = price_s.parse().ok()?;
    let target = remainder.max(Decimal::ZERO);
    // 5. Dust, then the grace (a due sighting is consumed inside `resize_due`).
    if (target - before).abs() <= ADOPTED_RESIZE_TOLERANCE {
        forget_resize(token_id);
        return None;
    }
    if !resize_due(token_id, target, grace) {
        return None;
    }
    let pool = &pools[i];
    let fee = entry_fee.as_deref().and_then(|f| f.parse::<Decimal>().ok()).unwrap_or(Decimal::ZERO);
    let mark = current_price.as_deref().and_then(|s| s.parse::<Decimal>().ok()).filter(|px| *px > Decimal::ZERO);

    // 6a. The adopted contracts are gone; the engine's own rows hold the rest.
    if target <= ADOPTED_RESIZE_TOLERANCE {
        let removed = match sqlx::query("DELETE FROM open_positions WHERE id = ? AND engine_attributed = 0 AND shares = ?").bind(id).bind(&shares_s).execute(pool).await {
            Ok(r) => r.rows_affected() == 1,
            Err(e) => { error!("❌ DB could not remove adopted row {id} for {token_id}: {e}"); return None; }
        };
        if !removed {
            debug!("follow_account_holding: adopted row {id} for {token_id} was already gone or changed under this pass — nothing booked");
            return None;
        }
        if row_price > Decimal::ZERO && before > Decimal::ZERO {
            if recent_exit_covers(pool, &strategy, &market, &side, before).await {
                info!("🧾 Adopted holding left the account [{squadron_id}/{strategy}] {token_id}: {before} sh already booked by a recent exit on this market and side — row removed, nothing booked twice");
                return Some(AdoptedResize { squadron_id, strategy, before, after: Decimal::ZERO, price: row_price, booked: Decimal::ZERO });
            }
            let scope = adopted_row_scope(pool, &market, &venue, &market_class, &underlying).await;
            let (exit_px, pnl) = book_adopted_exit(pool, &scope, &strategy, &market, &side, row_price, before, fee, mark).await;
            warn!("🧾 Adopted holding left the account [{squadron_id}/{strategy}] {token_id}: {before} sh booked off-strategy at ${exit_px:.4} (pnl ${pnl:.4}; {attributed} sh on the leg are the engine's own) — correct by hand from the account's cash move if the mark is stale");
        } else {
            warn!("🧾 Adopted holding left the account [{squadron_id}/{strategy}] {token_id}: {before} sh with no cost basis — row removed, nothing booked");
        }
        return Some(AdoptedResize { squadron_id, strategy, before, after: Decimal::ZERO, price: row_price, booked: before });
    }

    // 3. On growth, the remainder's own cost, inside (0, 1]. On a shrink the
    // row KEEPS its price: the contracts that left are booked at it below, and
    // re-pricing the survivors from the account's post-sale average would
    // move cost between the booking and the row, so the lot's total P&L would
    // no longer add up to what the account made.
    let one = Decimal::ONE;
    let price = if target < before {
        row_price
    } else if avg_price > Decimal::ZERO {
        let remainder_cost = ((held * avg_price - attributed_cost) / target).round_dp(6);
        if remainder_cost > Decimal::ZERO && remainder_cost <= one { remainder_cost }
        else if avg_price <= one { avg_price }
        else { row_price }
    } else {
        row_price
    };
    let price_written = if price > Decimal::ZERO && price <= one { price } else { row_price };

    // 6b. A shrink books the contracts that left; the row keeps its share of the fee.
    let left = (before - target).max(Decimal::ZERO);
    let fee_kept = if left > Decimal::ZERO && before > Decimal::ZERO { (fee * target / before).round_dp(6) } else { fee };
    match sqlx::query("UPDATE open_positions SET shares = ?, entry_price = ?, entry_fee = ?, chain_adopted = 1 WHERE id = ? AND engine_attributed = 0 AND shares = ?")
        .bind(target.to_string()).bind(price_written.to_string()).bind(fee_kept.to_string()).bind(id).bind(&shares_s).execute(pool).await
    {
        Ok(r) if r.rows_affected() == 1 => {}
        Ok(_) => { debug!("follow_account_holding: adopted row {id} for {token_id} changed under this pass — nothing written"); return None; }
        Err(e) => { error!("❌ DB follow_account_holding failed for {token_id}: {e}"); return None; }
    }
    if left > Decimal::ZERO && row_price > Decimal::ZERO {
        let scope = adopted_row_scope(pool, &market, &venue, &market_class, &underlying).await;
        let (exit_px, pnl) = book_adopted_exit(pool, &scope, &strategy, &market, &side, row_price, left, fee - fee_kept, mark).await;
        warn!("🧾 Adopted holding shrank [{squadron_id}/{strategy}] {token_id}: {before} → {target} sh; the {left} sh that left are booked off-strategy at ${exit_px:.4} (pnl ${pnl:.4}) — correct by hand from the account's cash move if the mark is stale");
    } else {
        info!("🧾 Adopted holding resized [{squadron_id}/{strategy}] {token_id}: {before} → {target} sh @ ${price_written} — the account holds {held} sh, {attributed} sh are the engine's own");
    }
    Some(AdoptedResize { squadron_id, strategy, before, after: target, price: price_written, booked: left })
}

/// [`follow_account_holding_in`] across every registered pool with the
/// production grace.
pub async fn follow_account_holding(token_id: &str, held: Decimal, avg_price: Decimal, view: SweepView<'_>) -> Option<AdoptedResize> {
    let pools = all_pools();
    follow_account_holding_in(&pools, token_id, held, avg_price, std::time::Duration::from_secs(RESIZE_GRACE_SECS), view).await
}

/// [B78] Size a viper's own row down to what is still held after a sell the
/// venue filled in part, keeping the entry fee's share of the remainder. The
/// row is matched by squadron, strategy and token whatever its attribution
/// flag: the owners arm writes a viper's missing row wallet-sized, and a
/// shrink that skipped it would leave a row the adopted-row path then books out
/// a second time.
pub async fn shrink_engine_position(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str, shares: Decimal, entry_fee: Decimal) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET shares = ?, entry_fee = ?, resized_at = ? WHERE squadron_id = ? AND strategy = ? AND token_id = ? AND strategy <> 'ChainAdopted'"
    ).bind(shares.to_string()).bind(entry_fee.to_string()).bind(Utc::now().to_rfc3339()).bind(squadron_id).bind(strategy).bind(token_id).execute(pool).await {
        error!("❌ DB shrink_engine_position failed for {token_id}: {e}");
    }
}

/// A simulated hold as its `open_positions` row remembers it, for the closed-hold
/// sweep (`ghost_settlement::settle_closed_ghost_holds`, [B65]): on Kalshi and
/// Polymarket US the row is the only record that outlives the market loop.
#[derive(Debug, Clone, PartialEq)]
pub struct GhostHoldRow {
    pub strategy: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub entry_price: Decimal,
    pub shares: Decimal,
    /// The fee stamped at fill ([B67]); `None` on a row written before the stamp.
    pub entry_fee: Option<Decimal>,
    pub opened_at: DateTime<Utc>,
}

/// This squadron's confirmed simulated rows from this session. A row with no
/// squadron (a writer that predates squadrons) belongs to no sweep and is left
/// alone, an earlier session's rows are the startup sweep's, and a row whose
/// price or size does not parse is skipped rather than booked from a guess.
pub async fn ghost_open_rows(pool: &SqlitePool, squadron_id: &str) -> Result<Vec<GhostHoldRow>, sqlx::Error> {
    let rows = sqlx::query_as::<_, (String, String, String, String, String, String, Option<String>, String)>(
        "SELECT strategy, token_id, market, side, entry_price, shares, entry_fee, ts FROM open_positions
          WHERE ghost_mode = 1 AND squadron_id = ? AND session_id = ?
            AND COALESCE(status,'confirmed') = 'confirmed'
          ORDER BY id"
    )
    .bind(squadron_id)
    .bind(current_session_id())
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().filter_map(|(strategy, token_id, market, side, entry, shares, fee, ts)| {
        Some(GhostHoldRow {
            strategy, token_id, market, side,
            entry_price: entry.parse::<Decimal>().ok()?,
            shares: shares.parse::<Decimal>().ok()?,
            entry_fee: fee.and_then(|f| f.parse::<Decimal>().ok()),
            opened_at: opened_at_or_dawn(&ts),
        })
    }).collect())
}

/// Close ONE squadron's simulated row for a strategy's token, for the closed-hold
/// sweep: `close_open_position` would take every squadron's row on the token, and
/// `close_ghost_open_position` every strategy's.
pub async fn close_ghost_open_position_for(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str) {
    if let Err(e) = sqlx::query(
        "DELETE FROM open_positions WHERE ghost_mode = 1 AND squadron_id = ? AND strategy = ? AND token_id = ?"
    )
    .bind(squadron_id)
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await
    {
        error!("❌ DB close_ghost_open_position_for failed: {}", e);
    }
}

/// A live row the engine's own fill wrote, as the in-memory guard is rebuilt
/// from it after a restart ([B79], `venues::restore`).
#[derive(Debug, Clone)]
pub struct RestorableRow {
    pub strategy: String,
    pub market: String,
    pub entry_price: Decimal,
    pub shares: Decimal,
    pub entry_fee: Decimal,
    pub opened_at: DateTime<Utc>,
    /// Placed but not confirmed when it was last written.
    pub pending: bool,
}

/// [B79] `squadron_id`'s own live rows on `token_id`. Left out: simulated rows
/// (the startup sweep closes those), rows sized from the wallet rather than a
/// fill, basket legs (a basket manages its own), and rows whose size or price
/// does not parse to something held. An error is returned, never an empty
/// answer, because the caller would trade on it.
pub async fn rows_to_restore(pool: &SqlitePool, squadron_id: &str, token_id: &str) -> Result<Vec<RestorableRow>, sqlx::Error> {
    let rows: Vec<(String, String, String, String, Option<String>, String, String)> = sqlx::query_as(
        "SELECT strategy, market, entry_price, shares, entry_fee, ts, COALESCE(status,'confirmed') FROM open_positions
          WHERE squadron_id = ? AND token_id = ? AND ghost_mode = 0 AND engine_attributed = 1
            AND basket_id IS NULL AND strategy != 'ChainAdopted'
          ORDER BY id"
    )
    .bind(squadron_id)
    .bind(token_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().filter_map(|(strategy, market, entry, shares, fee, ts, status)| {
        let (Ok(entry_price), Ok(shares)) = (entry.parse::<Decimal>(), shares.parse::<Decimal>()) else {
            error!("❌ [{squadron_id}] {strategy} row on {token_id} has an unreadable size or price ({shares} @ {entry}); its position is not restored");
            return None;
        };
        if shares <= Decimal::ZERO || entry_price <= Decimal::ZERO { return None; }
        let opened_at = match opened_at_or_dawn(&ts) { t if t == DateTime::<Utc>::MIN_UTC => Utc::now(), t => t };
        Some(RestorableRow {
            strategy, market, entry_price, shares,
            entry_fee: fee.and_then(|f| f.parse::<Decimal>().ok()).unwrap_or_default(),
            opened_at, pending: status == "pending",
        })
    }).collect())
}

/// [B79] Contracts on `token_id` that confirmed live rows claim, over every
/// squadron and shard: what a pending row on the leg cannot also claim.
pub async fn confirmed_shares_on(token_id: &str) -> Result<Decimal, sqlx::Error> {
    let mut total = Decimal::ZERO;
    for pool in all_pools() {
        let rows: Vec<(String,)> = match sqlx::query_as(
            "SELECT shares FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND COALESCE(status,'confirmed') = 'confirmed'"
        ).bind(token_id).fetch_all(&pool).await {
            Ok(r) => r,
            // A shard with no positions table claims nothing; any other error is
            // an unknown, not a zero.
            Err(sqlx::Error::Database(e)) if e.message().contains("no such table") => continue,
            Err(e) => return Err(e),
        };
        total += rows.iter().filter_map(|(s,)| s.parse::<Decimal>().ok()).sum::<Decimal>();
    }
    Ok(total)
}

/// [B79] The legs of `squadron_id`'s own confirmed live rows, each with its stake (price
/// × size). Baskets left out, as in [`rows_to_restore`].
pub async fn held_legs(pool: &SqlitePool, squadron_id: &str) -> Result<Vec<(String, Decimal)>, sqlx::Error> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT token_id, entry_price, shares FROM open_positions
          WHERE squadron_id = ? AND ghost_mode = 0 AND engine_attributed = 1 AND basket_id IS NULL
            AND strategy != 'ChainAdopted' AND COALESCE(status,'confirmed') = 'confirmed'
          ORDER BY id"
    ).bind(squadron_id).fetch_all(pool).await?;
    Ok(rows.into_iter().filter_map(|(t, p, s)| {
        let stake = p.parse::<Decimal>().ok()? * s.parse::<Decimal>().ok()?;
        (stake > Decimal::ZERO).then_some((t, stake))
    }).collect())
}

pub async fn confirmed_open_positions(pool: &SqlitePool) -> Vec<(String, String)> {
    sqlx::query_as::<_, (String, String)>(
        "SELECT token_id, ts FROM open_positions
          WHERE ghost_mode = 0 AND COALESCE(status,'confirmed') = 'confirmed'"
    )
    .fetch_all(pool)
    .await
    .unwrap_or_default()
}

/// The id of a SETTLEMENT trade row that already books the position
/// `token_id` opened at `opened_at` on `market` + `side` with `shares` (within
/// dust tolerance), or `None` when the settlement is still owed.
///
/// Settlement-scoped variant of `market_has_matching_trade`. The generic market+shares
/// match is too weak for resolution-time booking: an earlier same-session round-trip on
/// the same market with the same share count (e.g. a 15-share orphan flatten in the
/// morning, then a fresh 15-share arb pair at noon) false-matches and silently drops
/// the settlement row (observed 2026-07-15: the winning YES leg's +$1.50 was never
/// booked because the 09:23 "Orphan flatten" row matched on market+shares).
///
/// Only real rows are consulted: this sweep settles real positions, and a
/// simulated viper's settlement on the same contract (same text, side and
/// size, by construction) is not a booking of the real one.
///
/// [B66] Market text alone is not a position either. Kalshi hourly markets with
/// the same strike share the exact question text across hours, so on 2026-10-22
/// Anchor's 8 PM win (YES 0.22 x5, +$3.84) matched its 7 PM loss (YES 0.40 x5)
/// on text, side and share count and was never booked. A row that names its
/// leg counts only when it is THIS leg; a row with no leg (written before the
/// column existed, or by a writer that does not know the leg) counts only when
/// it was written after this position opened, which is when a re-booking of
/// this position could have happened and before which only another position
/// on the same text could have settled. See `settlement_row_covers`.
///
/// [B169] A leg is not a position either when two vipers hold it. On
/// 2026-12-21 Sniper and my_closing_sniper each bought 10 NO on the same Kalshi
/// 15-minute ETH market; Sniper's settlement (trade #2736, keyed to the leg)
/// matched the script's on text, side, size and leg, and the script's win was
/// never booked. A row keyed to this leg therefore covers it only when the same
/// viper wrote it, or when either side is a `ChainAdopted` row (adoption does
/// not know the owner, so it may be the same lot under another name). An
/// unkeyed row stays viper-blind: its legacy writers file under fallback
/// labels such as `ArbitrageStrategy`, and the old behavior is the safe one.
pub async fn market_has_settlement_trade(
    pool: &SqlitePool,
    market: &str,
    side: &str,
    shares: Decimal,
    token_id: &str,
    opened_at: &str,
    strategy: &str,
) -> Option<i64> {
    let share_dust = Decimal::new(1, 3); // 0.001
    let rows: Vec<(i64, String, Option<String>, String, String)> = sqlx::query_as(
        "SELECT id, shares, token_id, ts, strategy FROM trades
          WHERE market = ? AND side = ? AND reason LIKE 'Settlement%'
            AND COALESCE(ghost, 0) = 0
          ORDER BY id"
    )
        .bind(market)
        .bind(side)
        .fetch_all(pool)
        .await
        .unwrap_or_default();
    // An open row with no readable timestamp is treated as older than every
    // settlement row, which is the pre-1.5.2 behavior: every unkeyed row on the
    // text counts.
    let opened = opened_at_or_dawn(opened_at);
    rows.iter()
        .find(|(_, s, row_token, row_ts, row_strategy)| {
            let size_matches = s.parse::<Decimal>()
                .map(|v| (v - shares).abs() <= share_dust)
                .unwrap_or(false);
            size_matches
                && settlement_row_covers(row_token.as_deref(), row_ts, token_id, opened)
                && settlement_row_same_owner(row_token.as_deref(), row_strategy, strategy)
        })
        .map(|(id, ..)| *id)
}

/// An `open_positions.ts` as a time, or the dawn of time when it cannot be
/// read, which makes every unkeyed settlement row count: the pre-1.5.2
/// behavior for a malformed record.
pub fn opened_at_or_dawn(opened_at: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(opened_at)
        .map(|t| t.with_timezone(&Utc))
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// Whether a settlement row on the same market text, side and size books the
/// position `token_id` that opened at `opened`.
///
/// A row that names a leg books this position only if it names THIS leg. A row
/// that names none is the pre-1.5.2 record, or a writer that does not know the
/// leg; it is taken to book this position when it was written after the
/// position opened, since a settlement written before the open can only belong
/// to an earlier position on the same text. A row whose timestamp cannot be
/// read is counted, which keeps the old behavior for a malformed record rather
/// than booking a second time on the strength of it.
pub fn settlement_row_covers(
    row_token: Option<&str>,
    row_ts: &str,
    token_id: &str,
    opened: DateTime<Utc>,
) -> bool {
    match row_token {
        Some(t) => t == token_id,
        None => DateTime::parse_from_rfc3339(row_ts)
            .map(|t| t.with_timezone(&Utc) >= opened)
            .unwrap_or(true),
    }
}

/// [B169] Whether a settlement row that covers this leg was written for the
/// same holder. A keyed row from another named viper is that viper's own
/// position on the same leg; an unkeyed row, or a `ChainAdopted` row on either
/// side, keeps the viper-blind rule. See `market_has_settlement_trade`.
pub fn settlement_row_same_owner(row_token: Option<&str>, row_strategy: &str, strategy: &str) -> bool {
    const ADOPTED: &str = "ChainAdopted";
    row_token.is_none() || row_strategy == strategy || row_strategy == ADOPTED || strategy == ADOPTED
}

/// Returns true if any resolution-time settlement row ("pending redemption") already
/// exists for `market`. Used by auto_settle to avoid double-booking P&L that chain-sync
/// already recognized at resolution — the later on-chain redemption is then a cash-only
/// event.
pub async fn market_has_pending_redemption_settlement(pool: &SqlitePool, market: &str) -> bool {
    sqlx::query_scalar::<_, i64>(
        "SELECT 1 FROM trades WHERE market = ? AND reason LIKE '%pending redemption%' LIMIT 1"
    )
        .bind(market)
        .fetch_optional(pool)
        .await
        .unwrap_or(None)
        .is_some()
}

/// Tokens whose `open_positions` row the chain sweep has just booked and
/// deleted, waiting for the venue loop that owns the in-memory position map
/// to release the matching entry.
///
/// The sweep is DB-only by design and has no handle on the session's position
/// map, so until now nothing released a settle-held position from memory:
/// `cleanup_expired_positions` only ever looks at the CURRENT market's tokens,
/// `auto_settle` never touches the map, and a rotated-away token matches
/// nothing. Observed 2026-09-01: a FairValue leg the sweep had booked was
/// still being evaluated 29 minutes later, and its $4.76 counted against a
/// $12 exposure cap for the rest of the session. Process-global for the same
/// reason as the venue registries above; a restart empties both the set and
/// the map it feeds, so nothing can go stale across one.
///
/// Read, not drained [B99]: every squadron loop on the instance polls it, and a
/// drain handed each token to whichever loop ticked first. On Kalshi that was
/// usually a sports or politics squadron holding nothing, so the btc-open loop
/// that held a settled 15-minute leg never heard of it and kept counting it
/// until its hourly session ended (2026-11-08, `my_closing_sniper`). Each loop
/// now drops its own entries opened at or before the release, and an entry
/// ages out after [`RELEASED_POSITION_TTL_SECS`].
fn released_positions() -> &'static std::sync::Mutex<std::collections::HashMap<String, DateTime<Utc>>> {
    static REG: OnceLock<std::sync::Mutex<std::collections::HashMap<String, DateTime<Utc>>>> = OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Long enough for every loop's dashboard tick to see a release many times
/// over; short enough that the registry stays small.
pub const RELEASED_POSITION_TTL_SECS: i64 = 3600;

fn note_position_released(token_id: &str) {
    if let Ok(mut reg) = released_positions().lock() {
        let now = Utc::now();
        reg.retain(|_, t| (now - *t).num_seconds() < RELEASED_POSITION_TTL_SECS);
        reg.insert(token_id.to_string(), now);
    }
}

/// Tokens the sweep has closed in the last hour, with when. Every venue loop
/// reads this on its own cadence and drops the matching entries it holds that
/// were opened at or before the release (see [`release_swept_from_map`]).
pub fn released_positions_snapshot() -> std::collections::HashMap<String, DateTime<Utc>> {
    match released_positions().lock() {
        Ok(mut reg) => {
            let now = Utc::now();
            reg.retain(|_, t| (now - *t).num_seconds() < RELEASED_POSITION_TTL_SECS);
            reg.clone()
        }
        Err(_) => std::collections::HashMap::new(),
    }
}

/// Drop from one loop's position map every entry on a token the sweep has
/// closed, unless it was opened after the release (a fresh position on the
/// same token is not the row that was booked). Returns the keys dropped.
pub fn release_swept_from_map(map: &mut crate::state::PositionMap) -> Vec<crate::state::PositionKey> {
    let released = released_positions_snapshot();
    if released.is_empty() { return Vec::new(); }
    let dead: Vec<crate::state::PositionKey> = map.iter()
        .filter(|(k, p)| released.get(k.market.as_str()).is_some_and(|t| p.opened_at <= *t))
        .map(|(k, _)| k.clone())
        .collect();
    for k in &dead { map.remove(k); }
    dead
}

/// A netted pair booked part of a leg the account still holds the rest of
/// (`Leg::Keep` in [`book_venue_netted_pairs`]): the row now holds the rest,
/// and the in-memory guard must too, or an exit sized from it would sell the
/// netted contracts again. Keyed by (squadron, strategy, token) with the row's
/// new size and fee and when; a blank squadron (a row from before squadrons
/// were recorded) matches any. Drained as applied: only the owning loop holds
/// the key. Unapplied entries age out with [`RELEASED_POSITION_TTL_SECS`].
#[allow(clippy::type_complexity)]
fn netted_guard_resizes() -> &'static std::sync::Mutex<std::collections::HashMap<(String, String, String), (Decimal, Decimal, DateTime<Utc>)>> {
    static REG: OnceLock<std::sync::Mutex<std::collections::HashMap<(String, String, String), (Decimal, Decimal, DateTime<Utc>)>>> = OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn note_netted_guard_resize(squadron: &str, strategy: &str, token: &str, shares: Decimal, fee: Decimal) {
    if let Ok(mut reg) = netted_guard_resizes().lock() {
        let now = Utc::now();
        reg.retain(|_, (_, _, t)| (now - *t).num_seconds() < RELEASED_POSITION_TTL_SECS);
        reg.insert((squadron.to_string(), strategy.to_string(), token.to_string()), (shares, fee, now));
    }
}

/// Shrink this loop's guards to what a netted-pair booking left on their
/// rows, for guards opened at or before the booking. Returns the keys
/// resized, with their new size.
pub fn apply_netted_guard_resizes(map: &mut crate::state::PositionMap) -> Vec<(crate::state::PositionKey, Decimal)> {
    let Ok(mut reg) = netted_guard_resizes().lock() else { return Vec::new() };
    if reg.is_empty() { return Vec::new(); }
    let mut done = Vec::new();
    let mut applied = Vec::new();
    for ((squadron, strategy, token), (shares, fee, at)) in reg.iter() {
        for (k, p) in map.iter_mut() {
            if (squadron.is_empty() || k.squadron == *squadron)
                && k.strategy == *strategy && k.market.as_str() == token && p.opened_at <= *at
            {
                if *shares < p.shares {
                    p.shares = *shares;
                    p.entry_fee = (*fee).min(p.entry_fee).max(Decimal::ZERO);
                    applied.push((k.clone(), *shares));
                }
                done.push((squadron.clone(), strategy.clone(), token.clone()));
            }
        }
    }
    for key in done { reg.remove(&key); }
    applied
}

/// Consecutive exits on a token that found the account holding none while a
/// row still records it. Usually a netted pair awaiting its booking, cleared
/// within a sweep; a count that keeps climbing is a wrong positions list or a
/// row nothing will book, and is raised to a warning.
fn held_zero_counts() -> &'static std::sync::Mutex<std::collections::HashMap<String, u32>> {
    static REG: OnceLock<std::sync::Mutex<std::collections::HashMap<String, u32>>> = OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Count one more held-zero exit on `token`; returns the new count.
pub fn note_held_zero_exit(token: &str) -> u32 {
    let Ok(mut reg) = held_zero_counts().lock() else { return 0 };
    let n = reg.entry(token.to_string()).or_insert(0);
    *n = n.saturating_add(1);
    *n
}

/// The account holds `token` again, or its guard is gone: reset the count.
pub fn clear_held_zero_exit(token: &str) {
    if let Ok(mut reg) = held_zero_counts().lock() { reg.remove(token); }
}

/// How many held-zero exits in a row before it is a warning, and how often after.
pub const HELD_ZERO_WARN_AFTER: u32 = 12;

/// Tokens with an exit in flight right now, by whoever is selling: a trading
/// loop's own exit arm or the Trade Log's Close Now (`api::server::manual_exit`).
///
/// One sale per token at a time. Without it a stop firing while the operator's
/// order was in flight, or the other way round, sold the same contracts twice;
/// on a venue that nets a sale against a holding (Kalshi; Polymarket US is
/// believed to behave the same) the second sale opens the opposite leg rather
/// than bouncing. Process-global like the registries above; a claim
/// is released by [`ExitClaim`]'s Drop on every path out ([B73]).
fn exit_claims() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static REG: OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
}

fn begin_exit_claim(token_id: &str) -> bool {
    match exit_claims().lock() {
        Ok(mut reg) => reg.insert(token_id.to_string()),
        Err(_) => false,
    }
}

fn end_exit_claim(token_id: &str) {
    if let Ok(mut reg) = exit_claims().lock() {
        reg.remove(token_id);
    }
}

/// Whether some exit on `token_id` is in flight right now.
pub fn exit_claimed(token_id: &str) -> bool {
    exit_claims().lock().map(|reg| reg.contains(token_id)).unwrap_or(false)
}

/// The claim one exit holds on a token while it runs; released by Drop on every
/// return path, so no error leaves the token locked.
pub struct ExitClaim(String);

impl ExitClaim {
    /// Claim `token_id` for an exit. `None` when another exit holds it.
    pub fn take(token_id: &str) -> Option<Self> {
        begin_exit_claim(token_id).then(|| Self(token_id.to_string()))
    }
}

impl Drop for ExitClaim {
    fn drop(&mut self) { end_exit_claim(&self.0); }
}

/// Positions the operator closed by hand (`POST /api/positions/manual-exit`),
/// by strategy and token, waiting for the trading loop that holds the guard to
/// drop it.
///
/// Distinct from [`released_positions_snapshot`] on purpose: that set is read
/// by every loop and clears every strategy's entry for the token, which is
/// right for a settlement (every holder is done) and wrong for
/// an operator closing ONE strategy's position while another still holds the
/// same token. A loop consumes only the entries whose key it holds, so a sibling
/// squadron's tick cannot take them. Entries nobody consumes (the loop ended)
/// are pruned after an hour ([B73]).
fn operator_releases() -> &'static std::sync::Mutex<std::collections::HashMap<(String, String), DateTime<Utc>>> {
    static REG: OnceLock<std::sync::Mutex<std::collections::HashMap<(String, String), DateTime<Utc>>>> = OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

const OPERATOR_RELEASE_TTL_SECS: i64 = 3600;

/// Record that the operator closed `strategy`'s position on `token_id` now.
pub fn note_operator_release(strategy: &str, token_id: &str) {
    note_operator_release_at(strategy, token_id, Utc::now());
}

fn note_operator_release_at(strategy: &str, token_id: &str, at: DateTime<Utc>) {
    if let Ok(mut reg) = operator_releases().lock() {
        reg.retain(|_, t| (at - *t).num_seconds() < OPERATOR_RELEASE_TTL_SECS);
        reg.insert((strategy.to_string(), token_id.to_string()), at);
    }
}

/// Consume the operator's close of `strategy`'s position on `token_id`, if the
/// guard the caller holds was opened BEFORE the operator closed it. `true` means
/// that guard is for a position that no longer exists and must be dropped rather
/// than acted on.
///
/// The time check is what keeps a leftover release from eating a new position:
/// a loop that held no guard when the operator closed (after a restart, a
/// rotation, or on a market it had left) consumes nothing, and when the same
/// strategy re-enters the token later, its new guard is younger than the release
/// and is left alone; the stale entry then ages out.
pub fn take_operator_release(strategy: &str, token_id: &str, guard_opened_at: DateTime<Utc>) -> bool {
    let key = (strategy.to_string(), token_id.to_string());
    match operator_releases().lock() {
        Ok(mut reg) => {
            let applies = reg.get(&key).is_some_and(|released_at| guard_opened_at <= *released_at);
            if applies { reg.remove(&key); }
            applies
        }
        Err(_) => false,
    }
}

/// Delete ONE strategy's LIVE `pending` row for `token_id`: its resting order
/// was cancelled (rotation, stand-down, the viper's pull, an exit on a quote,
/// or the lifecycle's stale backstop) before it filled, so the row describes an
/// order that no longer exists. Scoped to the squadron and the strategy because
/// two vipers can rest on the same leg and two squadrons can fly the same daily
/// maker market; the whole-token form below is the intl rotation sweep's.
/// Ghost rows have their own path [B74].
pub async fn close_pending_open_position_for(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str) {
    match sqlx::query(
        "DELETE FROM open_positions WHERE squadron_id = ? AND strategy = ? AND token_id = ? AND status = 'pending' AND ghost_mode = 0"
    )
        .bind(squadron_id)
        .bind(strategy)
        .bind(token_id)
        .execute(pool)
        .await
    {
        Ok(r) if r.rows_affected() > 0 => info!(
            "🧹 [{strategy}] closed the pending row for {token_id} — its resting order was cancelled unfilled"
        ),
        Ok(_) => {}
        Err(e) => error!("❌ DB close_pending_open_position_for failed: {e}"),
    }
}

/// Mark ONE squadron's live row for a strategy's leg confirmed: the lifecycle
/// saw the order trade. The unscoped `confirm_position_status` is the dashboard
/// sync's, which only ever reaches rows the venue's holdings vouch for; a
/// lifecycle confirmation is for the order's own row and must not promote the
/// pending quote another squadron rests on the same leg [B74].
pub async fn confirm_position_status_for(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str) {
    note_confirmation(token_id);
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET status = 'confirmed' WHERE squadron_id = ? AND strategy = ? AND token_id = ? AND ghost_mode = 0"
    )
    .bind(squadron_id)
    .bind(strategy)
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB confirm_position_status_for failed: {e}");
    }
}

/// Size a strategy's row to what the venue's fill feed says traded on its
/// resting order, and the price it traded at. The row was written at placement
/// with the size and limit asked for; a quote that is lifted in part holds
/// fewer contracts than that, and the settlement sweep books from the row's
/// count. Only an engine-attributed, live row; a wallet-sized or simulated row
/// is not this engine's fill to resize [B74].
pub async fn set_open_position_fill(pool: &SqlitePool, squadron_id: &str, strategy: &str, token_id: &str, shares: Decimal, price: Decimal) {
    let sql = if price > Decimal::ZERO {
        "UPDATE open_positions SET shares = ?, entry_price = ? WHERE squadron_id = ? AND strategy = ? AND token_id = ? AND ghost_mode = 0 AND engine_attributed = 1"
    } else {
        "UPDATE open_positions SET shares = ?, entry_price = entry_price WHERE squadron_id = ? AND strategy = ? AND token_id = ? AND ghost_mode = 0 AND engine_attributed = 1"
    };
    let mut q = sqlx::query(sql).bind(shares.to_string());
    if price > Decimal::ZERO { q = q.bind(price.to_string()); }
    if let Err(e) = q.bind(squadron_id).bind(strategy).bind(token_id).execute(pool).await {
        error!("❌ DB set_open_position_fill failed: {e}");
    }
}

/// Delete a LIVE `pending` row for `token_id` — an order that was placed and
/// never filled.
///
/// The rotation half of the pending-row leak (the live twin of the ghost-row
/// fix). At rotation the venue confirms every resting order cancelled, so a
/// `pending` row for the market being left behind describes an order that no
/// longer exists. Nothing else closed it for an hour: the purge protects
/// pending rows through `STALE_PENDING_GRACE_SECS` (60 min), so the Control
/// Tower showed a "Launch" for a dead quote until then. Observed 2026-09-02:
/// `MakerStrategy YES 0.48 pending` still open a minute after the rotation
/// cancel. Ghost rows are untouched — they have their own path.
pub async fn close_pending_open_position(pool: &SqlitePool, token_id: &str) {
    match sqlx::query(
        "DELETE FROM open_positions WHERE token_id = ? AND status = 'pending' AND ghost_mode = 0"
    )
        .bind(token_id)
        .execute(pool)
        .await
    {
        Ok(r) if r.rows_affected() > 0 => info!(
            "🧹 Closed {} pending row(s) for {} — its resting order was cancelled at rotation",
            r.rows_affected(), token_id,
        ),
        Ok(_) => {}
        Err(e) => error!("❌ DB close_pending_open_position failed for {}: {}", token_id, e),
    }
}

/// Delete every `open_positions` row whose token_id is NOT in `live_token_ids`.
///
/// Called by the chain-sync task after it fetches the wallet's actual live positions
/// from the Polymarket Data API.  Any row left in the table after that is stale
/// (settled, sold, or from a crashed session that never called close_open_position).
///
/// Ledger reconciliation: a `confirmed` position that vanished from the wallet moved
/// real cash but — if it closed OUTSIDE the strategy's own exit path (e.g. a resting
/// maker order filled during an hourly market rotation that reset loop state) — left
/// NO row in the `trades` ledger. That makes the balance graph dip with no explaining
/// tradelog event. Before deleting such a row we book a best-effort "ChainReconcile"
/// trade (exit priced at the position's last mark-to-market) so every cash move is
/// auditable. Settlements/normal closes are skipped via `market_has_matching_trade`
/// (they are already booked), and `pending` rows are never booked (they may be
/// never-filled orders — booking them would fabricate P&L).
///
/// Resolution-time settlement recognition (2026-07-15, accrual accounting): tokens in
/// `redeemable_marks` belong to RESOLVED markets — the wallet still holds them but
/// their value is final ($1.00 winner / $0.00 loser). Waiting for on-chain redemption
/// to book the winner (while the loser's row is reconciled immediately) makes net P&L
/// dip negative for minutes-to-hours on every settled arb pair. Instead, book both
/// legs HERE at their resolved value with reason "Settlement (won/lost — pending
/// redemption)"; auto_settle's later redemption becomes a cash-only event.
///
/// **Caller contract — `live_token_ids` must come from a SUCCESSFUL positions
/// fetch.** An empty set is legitimate input (an account that genuinely holds
/// nothing still needs its stale rows cleaned, and the per-asset intl sweep
/// passes empty sets routinely), so no guard HERE can tell "asked and got none"
/// from "could not ask" — that distinction exists only at the fetch site. A
/// caller that substitutes an empty set on a fetch error turns a transient
/// timeout into the book-and-delete of every confirmed row in the table; the
/// Kalshi and Polymarket US dashboard syncs did exactly that via
/// `unwrap_or_default()` until v1.1.0. On any fetch failure, skip the sweep for
/// that pass — the intl chain-sync's long-standing rule.
pub async fn purge_stale_open_positions(
    pool: &SqlitePool,
    live_token_ids: &std::collections::HashSet<String>,
    redeemable_marks: &std::collections::HashMap<String, (Decimal, Decimal)>,
    defer_tokens: &std::collections::HashSet<String>,
) -> usize {
    purge_stale_open_positions_with_holdings(
        pool, live_token_ids, &std::collections::HashMap::new(), &std::collections::HashSet::new(), redeemable_marks, defer_tokens,
    ).await
}

/// [`purge_stale_open_positions`] with the account's size per held token, which
/// lets [`book_venue_netted_pairs`] recognize a pair netted against PART of a
/// leg the account still holds, and the tokens with an order still working,
/// which it waits on. The Kalshi and Polymarket US sweeps have both and pass
/// them; the intl chain-sync and the tests use the wrapper.
pub async fn purge_stale_open_positions_with_holdings(
    pool: &SqlitePool,
    live_token_ids: &std::collections::HashSet<String>,
    // token_id → contracts the account holds, for every live token the caller knows
    held_sizes: &std::collections::HashMap<String, Decimal>,
    // tokens on which a tracked order is still working (a quote filling in parts)
    working_orders: &std::collections::HashSet<String>,
    // token_id → (resolved cur_price, on-chain size) for redeemable positions
    redeemable_marks: &std::collections::HashMap<String, (Decimal, Decimal)>,
    // Tokens whose resolution could not be determined THIS sweep. Left entirely
    // alone — not booked, not deleted — so the next pass can try again.
    //
    // The alternative is the silent-purge arm, which deletes a row that moved real
    // cash and books nothing. On 2026-08-31 that lost a winning $0.80 settlement
    // from the ledger while the wallet was correct. Retaining a row costs nothing
    // but a few minutes of a stale dashboard entry; deleting one costs the record
    // permanently.
    defer_tokens: &std::collections::HashSet<String>,
) -> usize {
    // A row may legitimately sit `status='pending'` for a SHORT time between the
    // strategy's INSERT and the Polymarket Data API indexing the resulting fill.
    // Purging inside that window causes a purge→re-adopt cycle that duplicates the
    // row, so pending rows are protected — but only transiently.
    //
    // Beyond the grace window a `pending` row whose token the Data API no longer
    // reports is an ORPHAN, not an in-flight order. The canonical case: an arb leg
    // that settled on-chain and was redeemed off-app via the Polymarket "Redeem"
    // button. After redemption the wallet holds 0 of the token, so it appears in
    // neither the live nor the redeemable on-chain sets, and the old pending-skip
    // made it immune to every purge path forever — inflating the portfolio value
    // by its phantom mark-to-market (observed: +$14.85 of redeemed ETH arb legs).
    // Tokens whose row this pass deleted; published below [B99].
    let mut released_here: Vec<String> = Vec::new();
    const STALE_PENDING_GRACE_SECS: i64 = 3600; // 60 min ≫ indexer lag, ≪ orphan lifetime

    // Ghost rows are excluded at the query.
    //
    // This whole function reconciles the DB against the CHAIN: a row whose token
    // the wallet does not hold is treated as closed off-strategy and booked or
    // deleted. A simulated position holds nothing on-chain by definition, so
    // every ghost row looks exactly like an orphan — the sweep would book them as
    // real "ChainReconcile" trades at last mark, or delete them outright.
    //
    // That corrupts the very thing a customer evaluating DRADIS is looking at:
    // the simulated P&L they are using to decide whether to fund it. Worse in
    // combination with the ghost-mode incident (see `GLOBAL_SEMANTICS_KEYS`) —
    // a customer stuck in simulation would have watched their paper positions
    // silently convert into real-looking booked trades.
    //
    // `clear_live_open_positions` already preserves ghost rows for the same
    // reason; this path simply never got the same treatment.

    // [B119] A strategy's YES+NO pair the venue netted into cash is booked as
    // one row and its rows closed BEFORE the per-row loop, which would book the
    // first leg at entry and drop the second as a duplicate. Runs first so a
    // leg written down to a remainder is read below at its new size.
    let (netted, pair_wait) = book_venue_netted_pairs(pool, live_token_ids, held_sizes, working_orders, redeemable_marks, defer_tokens).await;

    #[allow(clippy::type_complexity)]
    let rows: Vec<(i64, String, Option<String>, String, String, String, String, String, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, String)> = match sqlx::query_as(
        "SELECT id, token_id, status, ts, strategy, market, side, entry_price, shares, current_price, entry_fee, settled_shares,
                venue, market_class, underlying, COALESCE(resized_at, ts)
           FROM open_positions WHERE ghost_mode = 0"
    )
    .fetch_all(pool)
    .await {
        Ok(r)  => r,
        Err(e) => { error!("❌ DB purge_stale_open_positions fetch failed: {}", e); return netted; }
    };

    let now = Utc::now();
    let mut purged = netted;
    // [B161] What our confirmed rows claim on each leg as the pass begins. The
    // netting test reads this, not the table: rows are booked and deleted as
    // the loop goes, and a leg read after its partner was reconciled would no
    // longer look netted.
    let mut claimed_at_start: std::collections::HashMap<String, Decimal> = std::collections::HashMap::new();
    for r in &rows {
        if r.2.as_deref().unwrap_or("confirmed") == "confirmed" {
            *claimed_at_start.entry(r.1.clone()).or_default() += r.8.parse::<Decimal>().unwrap_or(Decimal::ZERO);
        }
    }
    for (id, token_id, status, ts, strategy, market, side, entry_price, shares, current_price, entry_fee, settled_shares, row_venue, row_class, row_underlying, sales_since) in rows {
        // File the booking as the position was filed. The row carries the
        // squadron's own scope; a chain-adopted row may not, in which case the
        // market's other ledger rows are asked before settling for the shard's venue.
        let scope = match (&row_venue, &row_class) {
            (Some(v), Some(_)) if !v.is_empty() => TradeScope::new("", v.clone(), row_class.clone(), row_underlying.clone()),
            _ => {
                let looked_up = filing_scope_for_market(pool, &market).await;
                TradeScope::new(
                    "",
                    row_venue.clone().filter(|v| !v.is_empty()).unwrap_or(looked_up.venue),
                    row_class.clone().or(looked_up.market_class),
                    row_underlying.clone().or(looked_up.underlying),
                )
            }
        };
        // The size that actually settled or sold, when the chain has already
        // written the row down to zero or to dust.
        //
        // `shares` is what the position holds NOW; for a settled position that is
        // zero, for a lifted one it is the fractional remainder (0.0028 shares on
        // 2026-09-13), and every booking branch below guards on a positive
        // quantity or would book the dust. The drift corrector preserves the
        // pre-transition count in `settled_shares` for exactly this read.
        let shares = {
            let live = shares.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            if live >= config::MIN_ORDER_SHARES {
                shares
            } else {
                settled_shares.clone().unwrap_or(shares)
            }
        };
        // Dollars already paid to open this leg. Absent on rows written before
        // the column existed, and on venues that do not report a fee — both
        // degrade to the old gross-only behavior rather than inventing a cost.
        let entry_fee = entry_fee
            .as_deref()
            .and_then(|f| f.parse::<Decimal>().ok())
            .unwrap_or(Decimal::ZERO);
        // Still held on-chain (size > 0, not redeemable) — keep.
        if live_token_ids.contains(&token_id) {
            continue;
        }

        // Resolution unknown this pass — leave it entirely alone and retry later.
        if defer_tokens.contains(&token_id) {
            continue;
        }
        // [B119] Half of a pair the venue netted whose other leg was confirmed
        // moments ago: the pair pass books both together once the later leg's
        // grace is up. Booked alone here it would be the 2026-11-17 row again
        // (the YES leg's 600 s ran out a minute before the NO leg's).
        if pair_wait.contains(&token_id) {
            continue;
        }

        let status_str = status.as_deref().unwrap_or("confirmed");
        let is_pending = status_str == "pending";

        // ── Resolution-time settlement booking (redeemable tokens) ──────────────
        // The wallet still HOLDS this token but the market has resolved: its value
        // is final. Book the leg at exactly $1.00 (winner) or $0.00 (loser) now, so
        // net P&L is correct the moment the market resolves instead of after the
        // on-chain redemption lands. Applies to `pending` rows too — a redeemable
        // wallet holding proves the fill happened.
        if let Some((resolved_mark, chain_size)) = redeemable_marks.get(&token_id) {
            let entry = entry_price.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            let row_qty = shares.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            // `chain_size` is a WALLET total, so preferring it books every share
            // of this token against whichever strategy's row settles first.
            //
            // It is still preferred in two cases, both deliberate:
            //   - a row not attributed to an engine fill has nothing better;
            //   - a `pending` row's share count is not trustworthy, and a
            //     redeemable wallet holding proves the fill happened.
            //
            // For a confirmed, engine-attributed row the row is the better answer.
            // That is only true because `set_open_position_attribution` now writes
            // the synced `chain - baseline` to it: before that the row held the
            // REQUESTED size, and capping here would have under-booked every
            // legitimate over-fill. Capped by the wallet so a manual sale cannot
            // book more than is held.
            //
            // On 2026-10-03 a Helm row of 190.476 shares settled against the
            // wallet's 260.227: about $1.80 of a $6.09 loss belonged to shares the
            // conviction never bought. This is a SECOND whole-wallet path, so
            // fixing the chain-sync corrector alone would still have booked it.
            let row_is_engine: bool = sqlx::query_scalar::<_, i64>(
                "SELECT COALESCE(engine_attributed, 0) FROM open_positions WHERE id = ?"
            )
            .bind(id)
            .fetch_optional(pool)
            .await
            .unwrap_or(Some(0))
            .unwrap_or(0)
                == 1;

            // A `pending` row may only claim the wallet when it is the ONLY row
            // for this token.
            //
            // Preferring `chain_size` for a pending row is deliberate: its share
            // count is not trustworthy, and a redeemable wallet holding proves a
            // fill happened. But when a second viper also holds the token, the
            // pending row books the whole wallet at ITS price — and because
            // `market_has_settlement_trade` dedups on quantity, the true owner's
            // row is then skipped as already recorded. Row order is by rowid, so
            // whichever viper quoted first wins a booking that is not its own.
            // Maker is the realistic case: it rests `pending` for up to 600s with
            // a zero baseline and no orphan guard, so it can be mid-quote on a
            // token Helm or TimeDecay holds when the market resolves.
            let token_row_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM open_positions WHERE token_id = ? AND ghost_mode = 0"
            )
            .bind(&token_id)
            .fetch_optional(pool)
            .await
            .unwrap_or(Some(1))
            .unwrap_or(1);
            let pending_may_claim_wallet = is_pending && token_row_count <= 1;

            let qty = if !row_is_engine || pending_may_claim_wallet {
                if *chain_size > Decimal::ZERO { *chain_size } else { row_qty }
            } else if *chain_size > Decimal::ZERO {
                row_qty.min(*chain_size)
            } else {
                row_qty
            };
            if is_pending && !pending_may_claim_wallet {
                warn!(
                    "⚠️ Settlement [{}]: a pending row for token {} shares it with {} other row(s), so it \
                     books its own {:.4} share(s) rather than the wallet's {:.4}. A pending row that claimed \
                     the wallet here would book another viper's position under its own name and dedup the \
                     real owner's booking away.",
                    strategy, &token_id[..token_id.len().min(20)], token_row_count - 1, qty, chain_size,
                );
            }
            // Settlement pays exactly $1.00 or $0.00; cur_price on a redeemable
            // position is ~0.9995/~0.0005 — snap to the true payout.
            let resolved_px = if *resolved_mark >= Decimal::new(5, 1) { Decimal::ONE } else { Decimal::ZERO };
            let won = resolved_px == Decimal::ONE;

            if entry > Decimal::ZERO && qty > Decimal::ZERO {
                // Only an ArbitrageStrategy row can be a leftover pair leg, and the
                // check is side- and strategy-blind: without this gate a separate
                // single-leg position on the same market with a coincidentally equal
                // share count would be suppressed, silently dropping exactly the kind
                // of record this whole path exists to preserve.
                if strategy == "ArbitrageStrategy"
                    && market_has_settled_arb_pair(pool, &market, qty).await
                {
                    debug!(
                        "🧾 Resolution booking: {} {} {} sh already covered by a settled arb pair — skipping",
                        market, side, qty
                    );
                } else if let Some(prior) = market_has_settlement_trade(pool, &market, &side, qty, &token_id, &ts, &strategy).await {
                    // Info, not debug: a skipped booking is a ledger decision
                    // the operator should be able to find, and the one that hid
                    // [B66] was logged where nobody looked.
                    info!(
                        "🧾 Resolution booking: {} {} {} | {} sh already booked as trade #{} — skipping",
                        strategy, market, side, qty, prior
                    );
                } else {
                    // Settlement pays out with NO exit fee — verified against
                    // collateral on 2026-08-13 (3.04 shares in the money paid
                    // exactly $3.0400). So the round trip owes the entry leg only.
                    let pnl = (resolved_px - entry) * qty - entry_fee;
                    // Wording follows the mechanics, keyed off `chain_size`:
                    // a positive size means the account still HOLDS the resolved
                    // token and its cash arrives with a later redemption (the
                    // intl accrual path). Size zero means the position is
                    // already gone — the venue settled it and the cash has
                    // landed (Kalshi pays winners straight to the balance,
                    // Polymarket US cash-settles custodially, Polymarket
                    // auto-redeems on-chain) — so "pending redemption" would
                    // describe an event that already happened. Both spellings
                    // stay under the `Settlement%` prefix the dedup checks key
                    // on.
                    let reason = format!(
                        "Settlement ({} — {})",
                        if won { "won" } else { "lost" },
                        if *chain_size > Decimal::ZERO { "pending redemption" } else { "cash settled" }
                    );
                    match record_settlement_trade_for_token(
                        pool, &scope, Some((&token_id, opened_at_or_dawn(&ts))), &strategy, &market, &side,
                        entry, resolved_px, qty, pnl, entry_fee, &reason, None,
                    ).await {
                        SettlementWrite::Inserted => info!(
                            "🧾 Resolution booking: {} {} {} | {} sh entry=${:.4} → resolved ${:.2} → pnl=${:.4} (redemption pending)",
                            strategy, market, side, qty, entry, resolved_px, pnl
                        ),
                        // The row is released below either way; a booking that
                        // did not happen must say so where the operator reads.
                        SettlementWrite::Duplicate => info!(
                            "🧾 Resolution booking: {} {} {} | {} sh pnl=${:.4} already on the books with this exact \
                             result — not booked twice",
                            strategy, market, side, qty, pnl
                        ),
                        SettlementWrite::Failed => error!(
                            "❌ Resolution booking: {} {} {} | {} sh pnl=${:.4} NOT recorded (write failed); the row is \
                             released and no later pass will book it",
                            strategy, market, side, qty, pnl
                        ),
                    }
                }
            } else {
                warn!(
                    "🧾 Resolution booking: {} \"{}\" resolved but cost basis unknown \
                     (entry={} qty={}) — trade row omitted; redemption cash lands in collateral",
                    strategy, market, entry_price, shares
                );
            }

            // Row is resolved — always delete (never re-adopt a settled token).
            if let Err(e) = sqlx::query("DELETE FROM open_positions WHERE id = ?")
                .bind(id)
                .execute(pool)
                .await
            {
                error!("❌ DB purge_stale_open_positions delete failed for id {}: {}", id, e);
            } else {
                purged += 1;
            released_here.push(token_id.clone());
            forget_netted_hold(&token_id);
            }
            continue;
        }

        // [B161] A leg the venue netted against ANOTHER strategy's opposite leg
        // on the same market. Kalshi and Polymarket US net a YES and a NO
        // holding into $1 of cash the moment both are held, whoever opened
        // them, so the leg leaves the account without anyone selling it. The
        // pair pass above books only one strategy's own pair; across two
        // strategies the leg used to fall through to the reconcile below and be
        // booked as an outside sale at its last mark (or, a row still pending,
        // deleted unbooked: production 2026-12-17, my_closing_sniper's YES
        // netted against my_momentum_fill's NO, the win never booked).
        //
        // Held until the market resolves, then booked from the result by the
        // branch above: each leg at its own $1.00 or $0.00, which sums to the
        // dollar the netting paid and charges each strategy for its own side.
        // Bounded by the same age as an unanswered settlement, so a market that
        // never answers still reaches the reconcile path.
        if !is_pending {
            let venue = if scope.venue.is_empty() { venue_for_pool(pool) } else { scope.venue.clone() };
            let age_secs = DateTime::parse_from_rfc3339(&ts)
                .map(|t| (now - t.with_timezone(&Utc)).num_seconds())
                .unwrap_or(i64::MAX);
            let qty = shares.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            // The bound runs from the row's open time, not from when the leg
            // left: a position opened more than a day ago (a multi-day market)
            // and netted now is reconciled at its mark as before. The 15-minute,
            // hourly and daily crypto markets this was written for resolve well
            // inside it.
            if venue_pair_netting(&venue) == PairNetting::Nets
                && age_secs < SETTLEMENT_DEFER_MAX_SECS
                && qty > Decimal::ZERO
                && other_leg_shortfall(&token_id, &claimed_at_start, live_token_ids, held_sizes)
                    .is_some_and(|short| qty <= short + NETTING_DUST)
                && !market_has_matching_trade(pool, &market, &side, qty, Some(&sales_since)).await
            {
                if note_netted_hold(&token_id) {
                    info!(
                        "🧾 Ledger reconcile: {} {} {} | {} sh left the account and the other leg of this market \
                         is short too — netted by the venue, held for the market's result",
                        strategy, market, side, shares,
                    );
                }
                continue;
            }
        }

        // A confirmed row the Data API has not indexed yet is a fresh fill, not
        // a position someone sold. Wait for the indexer rather than book it as
        // an off-strategy exit and drop shares no viper would then manage.
        if !is_pending && confirmed_row_protected(
            recently_confirmed_at(&token_id),
            std::time::Instant::now(),
            std::time::Duration::from_secs(CONFIRMED_ROW_SWEEP_GRACE_SECS),
        ) {
            info!(
                "🧾 Ledger reconcile: waiting on {} {} | {} sh — confirmed within {}s and not yet \
                 indexed by the Data API; not booking it as an off-strategy exit",
                strategy, market, shares, CONFIRMED_ROW_SWEEP_GRACE_SECS,
            );
            continue;
        }

        if is_pending {
            // Keep only if still inside the in-flight grace window. An unparseable
            // timestamp is treated as old (purge) so malformed rows can't leak forever.
            let age_secs = DateTime::parse_from_rfc3339(&ts)
                .map(|t| (now - t.with_timezone(&Utc)).num_seconds())
                .unwrap_or(i64::MAX);
            if age_secs < STALE_PENDING_GRACE_SECS {
                continue; // genuinely in-flight; leave alone
            }
        }

        // ── Ledger reconciliation for off-strategy exits ─────────────────────────
        // A `confirmed` position that vanished from the wallet with NO matching
        // ledger row closed outside the strategy's exit path. Book a best-effort
        // "ChainReconcile" trade (exit = last mark) so the balance move is auditable.
        // `pending` rows are skipped (possibly never-filled orders → would fabricate).
        if !is_pending {
            let entry = entry_price.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            let qty   = shares.parse::<Decimal>().unwrap_or(Decimal::ZERO);
            let exit  = current_price.as_deref().and_then(|s| s.parse::<Decimal>().ok());
            if entry > Decimal::ZERO && qty > Decimal::ZERO {
                // Sales since the row's last resize: one booked before it was
                // the part already sold, not the rest that left now.
                if market_has_matching_trade(pool, &market, &side, qty, Some(&sales_since)).await {
                    // Already booked (strategy close or settlement) — don't double-count.
                } else if strategy == "ArbitrageStrategy" && market_has_settled_arb_pair(pool, &market, qty).await {
                    // A leftover leg of a pair booked as one row (see the
                    // resolution branch above): covered, never a second sale.
                } else if netted_pair_booked_since(pool, &strategy, &market, qty, &ts).await {
                    // [B119] A leftover leg of a pair the venue netted and the
                    // pair pass booked as one row (its delete failed): covered.
                } else if recent_exit_covers(pool, &strategy, &market, &side, qty).await {
                    // The exit this strategy just made already booked this sale;
                    // the size differs only by the dust the exit left behind.
                    warn!(
                        "🧾 Ledger reconcile: NOT booking {} {} {} | {} sh — a {} exit on this market \
                         and side within {}s already booked it (the difference is exit dust). This is a \
                         re-adopted row from a lagging Data API, not a second sale.",
                        strategy, market, side, qty, strategy, RECENT_EXIT_COVER_SECS,
                    );
                } else {
                    // Position is a long outcome token: P&L = (exit − entry) × shares
                    // for either YES or NO side (both were bought at `entry`).
                    // Net of the entry leg's fee. The exit leg is unknown on
                    // this path by construction — the position left outside
                    // the strategy's exit, so there is no fill to price — and
                    // the reason string already marks the mark as estimated.
                    //
                    // Without a usable mark the row is STILL booked, at its
                    // entry and labeled as such, rather than deleted. Deleting
                    // it was the last of five misses on 2026-09-13: the row for
                    // a real +$0.59 GBoost round trip reached here with no mark
                    // and left the ledger with nothing at all, which no later
                    // pass can repair. A row that says "exit price unknown" can
                    // be corrected by hand; a missing row cannot.
                    let (exit_px, reason) = match exit {
                        Some(px) if px > Decimal::ZERO => (
                            px,
                            format!("ChainReconcile: closed off-strategy (est. @ ${:.4} last mark)", px),
                        ),
                        _ => (
                            entry,
                            "ChainReconcile: closed off-strategy (exit price unknown: no mark; booked at entry)".to_string(),
                        ),
                    };
                    let pnl = (exit_px - entry) * qty - entry_fee;
                    // Filed as the position was (see `scope` above): trade 7 on
                    // the production btc shard was a ChainReconcile row with
                    // class and underlying NULL beside strategy exits that had both.
                    record_trade_db(pool, &scope, entry_fee, &strategy, &market, &side, entry, exit_px, qty, pnl, &reason, None).await;
                    if exit.is_some_and(|px| px > Decimal::ZERO) {
                        info!(
                            "🧾 Ledger reconcile: booked off-strategy exit — {} {} {} | {} sh entry=${:.4} exit=${:.4} → pnl=${:.4}",
                            strategy, market, side, qty, entry, exit_px, pnl
                        );
                    } else {
                        warn!(
                            "🧾 Ledger reconcile: booked off-strategy exit WITHOUT a mark: {} {} {} | {} sh entry=${:.4}, exit unknown (booked at entry, pnl=${:.4} = -entry fee); correct the row by hand from the wallet's cash move",
                            strategy, market, side, qty, entry, pnl
                        );
                    }
                }
            } else {
                // No cost basis at all (entry or size unparseable/zero): there is
                // nothing to book, and nothing lost by the delete.
                debug!(
                    "🧾 Ledger reconcile: skipped {} \"{}\" (no cost basis: entry={} shares={} cur={:?})",
                    strategy, market, entry_price, shares, current_price
                );
            }
        }

        // Delete this specific stale row by id (avoids touching a fresh pending row
        // that may share the same token_id).
        if let Err(e) = sqlx::query("DELETE FROM open_positions WHERE id = ?")
            .bind(id)
            .execute(pool)
            .await
        {
            error!("❌ DB purge_stale_open_positions delete failed for id {}: {}", id, e);
        } else {
            purged += 1;
            released_here.push(token_id.clone());
        }
    }
    // [B99] Publish a release only when no live row for the token survives.
    // The release is token-wide and every loop now reads it, so a stale row
    // deleted beside a fresh one on the same token (a re-entry the indexer
    // has not reported yet) must not take the fresh position out of a map.
    released_here.sort();
    released_here.dedup();
    for tok in released_here {
        release_if_no_live_row(pool, &tok).await;
    }
    purged
}

/// Publish `token_id`'s release to the venue loops when no live row for it
/// survives (see the [B99] note in `purge_stale_open_positions`).
async fn release_if_no_live_row(pool: &SqlitePool, token_id: &str) {
    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM open_positions WHERE token_id = ? AND ghost_mode = 0",
    )
    .bind(token_id)
    .fetch_one(pool)
    .await
    .unwrap_or(0);
    if left == 0 {
        note_position_released(token_id);
    } else {
        info!("🧾 {} still has {} live row(s) after this sweep — not releasing it from memory", token_id, left);
    }
}

/// [B161] Rounding dust in a netting comparison: Polymarket US fills in
/// fractions, Kalshi in whole contracts.
const NETTING_DUST: Decimal = Decimal::from_parts(1, 0, 0, false, 3);

/// [B161] The other leg of a leg id: `TICKER#yes` and `TICKER#no` on Kalshi,
/// `slug#long` and `slug#short` on Polymarket US. Matched on the id, not the
/// question text: an adopted row carries its id as its market, and a Kalshi
/// hourly's question repeats from one hour to the next.
pub(crate) fn other_leg(token: &str) -> Option<String> {
    let (base, leg) = token.rsplit_once('#')?;
    let other = match leg {
        "yes" => "no",
        "no" => "yes",
        "long" => "short",
        "short" => "long",
        _ => return None,
    };
    Some(format!("{base}#{other}"))
}

/// [B161] How far the account is short of what our confirmed rows claim on the
/// other leg of `token`'s market, or `None` when it is not short. Netting takes
/// the same count from both legs, so a leg that left the account was netted
/// only if the other leg is short by at least as much; a leg gone while the
/// other is held in full was sold [B119 `a_pair_with_one_leg_still_held_is_not_netted`].
/// `claimed` is the confirmed rows' shares per leg as the pass began: a pending
/// row (a resting quote that may never have filled) nets nothing and is not
/// counted. A live leg with no size reported is taken as held in full.
fn other_leg_shortfall(
    token: &str,
    claimed: &std::collections::HashMap<String, Decimal>,
    live_token_ids: &std::collections::HashSet<String>,
    held_sizes: &std::collections::HashMap<String, Decimal>,
) -> Option<Decimal> {
    let other = other_leg(token)?;
    let claimed = claimed.get(&other).copied().unwrap_or(Decimal::ZERO);
    let held = if live_token_ids.contains(&other) { *held_sizes.get(&other)? } else { Decimal::ZERO };
    let short = claimed - held;
    (short > NETTING_DUST).then_some(short)
}

/// [B161] Netted legs held for their market's result, by leg id, with when the
/// venue was last asked about each. The settlement probes ask about a held leg
/// at most once a [`NETTED_HOLD_PROBE_SECS`] rather than on every squadron's
/// sweep (seven Kalshi squadrons share one shard: about fourteen lookups a
/// minute per held leg otherwise). Process memory: a restart only costs one
/// immediate probe per held leg.
type NettedHolds = std::collections::HashMap<String, (std::time::Instant, Option<std::time::Instant>)>;
static NETTED_HOLDS: std::sync::LazyLock<std::sync::Mutex<NettedHolds>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// How often a netted, held leg's market is asked for its result.
pub const NETTED_HOLD_PROBE_SECS: u64 = 60;

/// Record that the purge is holding `token`; true the first time (to log it once).
fn note_netted_hold(token: &str) -> bool {
    let now = std::time::Instant::now();
    let mut m = NETTED_HOLDS.lock().unwrap_or_else(|p| p.into_inner());
    m.retain(|_, (since, _)| now.duration_since(*since).as_secs() < SETTLEMENT_DEFER_MAX_SECS as u64);
    if m.contains_key(token) { return false; }
    m.insert(token.to_string(), (now, None));
    true
}

/// Forget a held leg once its row has left the table.
fn forget_netted_hold(token: &str) {
    NETTED_HOLDS.lock().unwrap_or_else(|p| p.into_inner()).remove(token);
}

/// For the settlement probes: `None` when `token` is not a held netted leg
/// (probe as usual); otherwise whether its once-a-minute probe is due, which
/// is stamped when it is. A skipped probe leaves the row to the purge, which
/// holds it again while the netting signature stands.
pub fn netted_hold_probe_due(token: &str) -> Option<bool> {
    let now = std::time::Instant::now();
    let mut m = NETTED_HOLDS.lock().unwrap_or_else(|p| p.into_inner());
    let (_, last) = m.get_mut(token)?;
    let due = last.is_none_or(|t| now.duration_since(t).as_secs() >= NETTED_HOLD_PROBE_SECS);
    if due { *last = Some(now); }
    Some(due)
}

/// [B119] Has a pair of this strategy on this market been booked as netted at
/// this size since `since` (RFC 3339, the later leg's open time)? Kalshi hourly
/// markets repeat the same question text hour after hour and Time Decay the
/// same size, so a row older than the legs cannot be this pair's.
async fn netted_pair_booked_since(pool: &SqlitePool, strategy: &str, market: &str, pairs: Decimal, since: &str) -> bool {
    let share_dust = Decimal::new(1, 3); // 0.001
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT shares FROM trades WHERE strategy = ? AND market = ? AND side = 'YES' AND reason = ? AND ts >= ?",
    )
    .bind(strategy)
    .bind(market)
    .bind(NETTED_PAIR_REASON)
    .bind(since)
    .fetch_all(pool)
    .await
    .unwrap_or_default();
    rows.iter().any(|b| b.parse::<Decimal>().map(|b| (b - pairs).abs() <= share_dust).unwrap_or(false))
}

/// The part of a leg's entry fee that belongs to `part` of its `qty` contracts.
fn fee_share(fee: Decimal, part: Decimal, qty: Decimal) -> Decimal {
    if qty <= Decimal::ZERO || part >= qty { fee } else { (fee * part / qty).round_dp(6) }
}

/// [B123] Serializes [`book_venue_netted_pairs`] across the squadrons' sweeps
/// so a pair's duplicate check and its booking cannot interleave.
static NETTED_PAIR_SWEEP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// [B119] Book every strategy pair the venue netted into cash: a YES row and a
/// NO row of one strategy, squadron and market, both confirmed by the fill
/// feed, on a venue that nets ([`venue_pair_netting`]), where at least one leg
/// is gone from the account, no order is still working on either leg, and both
/// are past [`NETTED_PAIR_GRACE_SECS`] since their confirmation.
///
/// One row covers the pair, as the intl arb settlement books one: side "YES",
/// shares = pairs, entry = the two legs' combined cost, exit = $1.00, P&L the
/// spread times the pairs net of the pair's share of both legs' entry fees. The
/// booking and the row changes land in one transaction, so a busy database
/// leaves either the whole pair or nothing; both legs are then released to the
/// loops. While a leg is inside the grace or its order still works (a quote
/// filling in parts, each part netted as it lands), both legs are kept from the
/// per-row loop: booking the first part and releasing the leg would leave the
/// rest of the quote filling with no guard and no row. Until 1.8.7 such a pair
/// reached the per-row loop as two stale confirmed rows: the first was booked
/// "closed off-strategy ... booked at entry" with P&L 0 and the second was
/// dropped as already booked, because the duplicate check matched on market
/// and size without the side (production trades 546 and 562, 2026-11-17:
/// +$0.1545 each in cash, $0 in the ledger).
///
/// Sizes. Both legs gone: pairs = the smaller count, and a larger leg's
/// remainder is booked here as an off-strategy exit at its mark (at entry
/// without one), the per-row loop's own form; a remainder below the minimum
/// order is dust whose fee folds into the pair row. One leg still held: the
/// venue netted the absent leg against part of it, so pairs = the smaller of
/// the absent leg and what every engine row on the held token claims beyond the
/// account's size, and the held row is written down by the pairs with its fee
/// prorated. A held token whose rows claim no more than the account holds is
/// not a netted pair and is left to the per-row loop, as is a pair whose held
/// size the caller did not pass, and a pair whose legs' own exits are already
/// booked.
///
/// A pair is one strategy in one squadron: the same strategy holding YES in
/// one squadron and NO in another is two lone legs. Pending rows (quotes not
/// yet filled) and rows the account sized (not engine-attributed) are not
/// pairs; a confirmed leg whose partner is still pending is logged, since the
/// fill feed is the only thing that can promote a netted partner's row.
/// Returns the rows closed and the tokens of pairs waited on.
///
/// [B123] One sweep at a time. Every squadron runs its own settlement sweep
/// against the shared database, and the "already booked" check reads the
/// ledger before the booking transaction opens, so two sweeps reaching the
/// same pair in the same second both saw nothing and both inserted (production
/// trades 632 and 633, 2026-11-21: one $0.1545 pair booked twice, 0.7 ms
/// apart). The sweep now holds [`NETTED_PAIR_SWEEP`] from the check through
/// the commit, so the second sweep reads the first's row and logs "already
/// booked".
async fn book_venue_netted_pairs(
    pool: &SqlitePool,
    live_token_ids: &std::collections::HashSet<String>,
    held_sizes: &std::collections::HashMap<String, Decimal>,
    working_orders: &std::collections::HashSet<String>,
    redeemable_marks: &std::collections::HashMap<String, (Decimal, Decimal)>,
    defer_tokens: &std::collections::HashSet<String>,
) -> (usize, std::collections::HashSet<String>) {
    use std::collections::{BTreeMap, HashMap, HashSet};
    let _one_sweep = NETTED_PAIR_SWEEP.lock().await;
    let mut waiting: HashSet<String> = HashSet::new();
    // id, squadron, strategy, market, side, token, entry, shares, entry_fee, venue, class, underlying, status, ts, current_price,
    // sales_since (the row's last resize, else its open time)
    type Row = (i64, Option<String>, String, String, String, String, String, String, Option<String>, Option<String>, Option<String>, Option<String>, Option<String>, String, Option<String>, String);
    let rows: Vec<Row> = match sqlx::query_as(
        "SELECT id, squadron_id, strategy, market, side, token_id, entry_price, shares, entry_fee, venue, market_class, underlying,
                status, ts, current_price, COALESCE(resized_at, ts)
           FROM open_positions
          WHERE ghost_mode = 0 AND COALESCE(engine_attributed, 0) = 1
          ORDER BY id"
    )
    .fetch_all(pool)
    .await {
        Ok(r) => r,
        Err(e) => { error!("❌ DB book_venue_netted_pairs fetch failed: {}", e); return (0, waiting); }
    };
    let dec = |s: &str| s.parse::<Decimal>().unwrap_or(Decimal::ZERO);
    let fee_of = |r: &Row| r.8.as_deref().map(dec).unwrap_or(Decimal::ZERO);
    let is_confirmed = |r: &Row| r.12.as_deref().unwrap_or("confirmed") == "confirmed";
    let absent = |r: &Row| !live_token_ids.contains(&r.5) && !defer_tokens.contains(&r.5);

    // What every engine row claims on each token, for the held-leg arithmetic.
    let mut claimed: HashMap<&str, Decimal> = HashMap::new();
    for r in &rows {
        if is_confirmed(r) { *claimed.entry(r.5.as_str()).or_default() += dec(&r.7); }
    }
    let mut groups: BTreeMap<(String, String, String), Vec<&Row>> = BTreeMap::new();
    for r in &rows {
        groups.entry((r.1.clone().unwrap_or_default(), r.2.clone(), r.3.clone())).or_default().push(r);
    }
    let now = std::time::Instant::now();
    let grace = std::time::Duration::from_secs(NETTED_PAIR_GRACE_SECS);
    let mut closed = 0usize;
    for ((_, strategy, market), legs) in groups {
        // The legs' venue: a legacy row may carry none, so the first that does,
        // else the shard's.
        let venue = legs.iter().find_map(|r| r.9.clone().filter(|v| !v.is_empty())).unwrap_or_else(|| venue_for_pool(pool));
        let yes = legs.iter().copied().find(|r| r.4 == "YES" && is_confirmed(r));
        let no = legs.iter().copied().find(|r| r.4 == "NO" && is_confirmed(r));
        let warn_key = format!("netted-pair:{strategy}:{market}");
        match venue_pair_netting(&venue) {
            PairNetting::Separate => continue,
            PairNetting::Unobserved => {
                // The netting signature: both legs left the account in one sweep
                // with neither resolved (both would be absent at settlement too)
                // and neither sale booked by its own exit.
                if let (Some(y), Some(n)) = (yes, no) {
                    if absent(y) && absent(n)
                        && !redeemable_marks.contains_key(&y.5) && !redeemable_marks.contains_key(&n.5)
                        && !market_has_matching_trade(pool, &market, "YES", dec(&y.7), Some(&y.15)).await
                        && !market_has_matching_trade(pool, &market, "NO", dec(&n.7), Some(&n.15)).await
                        && anomaly_warn_due(&warn_key)
                    {
                        warn!(
                            "🧾 {} \"{}\" on {}: both legs of a {} pair left the account in one sweep, the signature of a venue \
                             that nets YES against NO; booked leg by leg because this venue is not in the netting table \
                             (`venue_pair_netting`). If the account shows one cash credit of the pair's spread, add the venue.",
                            strategy, market, venue, strategy
                        );
                    }
                }
                continue;
            }
            PairNetting::Nets => {}
        }
        let pending_partner = |side: &str| legs.iter().any(|r| r.4 == side && !is_confirmed(r));
        match (yes, no) {
            (Some(y), None) if absent(y) && pending_partner("NO") => {
                if anomaly_warn_due(&warn_key) {
                    warn!("🧾 Netted pair? {} \"{}\": the YES leg left the account while the NO leg's row is still pending — \
                           if the NO quote filled, only the fill feed can confirm it; the YES leg waits its grace and is booked alone",
                          strategy, market);
                }
                continue;
            }
            (None, Some(n)) if absent(n) && pending_partner("YES") => {
                if anomaly_warn_due(&warn_key) {
                    warn!("🧾 Netted pair? {} \"{}\": the NO leg left the account while the YES leg's row is still pending — \
                           if the YES quote filled, only the fill feed can confirm it; the NO leg waits its grace and is booked alone",
                          strategy, market);
                }
                continue;
            }
            _ => {}
        }
        let (Some(yes), Some(no)) = (yes, no) else { continue };
        let (yes_absent, no_absent) = (absent(yes), absent(no));
        if !yes_absent && !no_absent { continue; }
        if working_orders.contains(&yes.5) || working_orders.contains(&no.5) {
            if anomaly_warn_due(&warn_key) {
                info!("🧾 Netted pair: waiting on {} \"{}\" — an order still works on a leg; the pair is booked once it is done or pulled",
                      strategy, market);
            }
            waiting.insert(yes.5.clone());
            waiting.insert(no.5.clone());
            continue;
        }
        if [yes, no].iter().any(|r| confirmed_row_protected(recently_confirmed_at(&r.5), now, grace)) {
            info!("🧾 Netted pair: waiting on {} \"{}\" — a leg was confirmed within {}s; neither leg is booked this pass",
                  strategy, market, NETTED_PAIR_GRACE_SECS);
            waiting.insert(yes.5.clone());
            waiting.insert(no.5.clone());
            continue;
        }
        let (yes_entry, no_entry) = (dec(&yes.6), dec(&no.6));
        let (yes_qty, no_qty) = (dec(&yes.7), dec(&no.7));
        // Legs whose own exits are booked are stale rows, not a netted pair.
        // Since the row's last resize: a sale that shrank a leg to what it
        // still holds was booked before it, at the size it left, and is not
        // this row's sale (a half-netted leg's remainder sold, the other half
        // still the pair's).
        if market_has_matching_trade(pool, &market, "YES", yes_qty, Some(&yes.15)).await
            || market_has_matching_trade(pool, &market, "NO", no_qty, Some(&no.15)).await
        {
            debug!("🧾 Netted pair: {} \"{}\" — a leg's sale is already booked; left to the per-row sweep", strategy, market);
            continue;
        }
        // What the venue netted. A held token's rows claim more than the account
        // holds by exactly the contracts netted away.
        let over_claim = |token: &str| -> Option<Decimal> {
            let held = held_sizes.get(token)?;
            Some(claimed.get(token).copied().unwrap_or_default() - held)
        };
        let pairs = match (yes_absent, no_absent) {
            (true, true) => yes_qty.min(no_qty),
            (true, false) => match over_claim(&no.5) {
                Some(over) if over >= crate::venues::sellable_floor(config::MIN_ORDER_SHARES) => yes_qty.min(over),
                over => { debug!("🧾 Netted pair: {} \"{}\" — the held NO leg claims {:?} beyond the account; not a netted pair", strategy, market, over); continue; }
            },
            (false, true) => match over_claim(&yes.5) {
                Some(over) if over >= crate::venues::sellable_floor(config::MIN_ORDER_SHARES) => no_qty.min(over),
                over => { debug!("🧾 Netted pair: {} \"{}\" — the held YES leg claims {:?} beyond the account; not a netted pair", strategy, market, over); continue; }
            },
            (false, false) => unreachable!("one leg is absent"),
        };
        // A pair as small as the venue trades is a pair: Polymarket US fills
        // and nets fractions (`venues::sellable_floor`).
        if pairs < crate::venues::sellable_floor(config::MIN_ORDER_SHARES) || yes_entry <= Decimal::ZERO || no_entry <= Decimal::ZERO {
            warn!("🧾 Netted pair: {} \"{}\" cannot be booked as a pair (pairs={} yes={} @ {} no={} @ {}) — its legs go to the per-row sweep",
                  strategy, market, pairs, yes_qty, yes_entry, no_qty, no_entry);
            continue;
        }
        // What becomes of each leg's row beyond the pair.
        enum Leg { Delete, Keep(Decimal, Decimal), BookRest(Decimal, Decimal) }
        let mut fees = Decimal::ZERO;
        let mut plan: Vec<(&Row, Leg)> = Vec::new();
        for (row, qty, leg_absent) in [(yes, yes_qty, yes_absent), (no, no_qty, no_absent)] {
            let fee = fee_of(row);
            let pair_fee = fee_share(fee, pairs, qty);
            let rest = qty - pairs;
            let rest_fee = fee - pair_fee;
            fees += pair_fee;
            plan.push((row, if !leg_absent && rest > Decimal::ZERO {
                Leg::Keep(rest, rest_fee)
            } else if leg_absent && rest >= crate::venues::sellable_floor(config::MIN_ORDER_SHARES) {
                Leg::BookRest(rest, rest_fee)
            } else {
                // Gone, with at most dust beyond the pair: its fee rides the pair row.
                fees += rest_fee;
                Leg::Delete
            }));
        }
        let cost = yes_entry + no_entry;
        let pnl = (Decimal::ONE - cost) * pairs - fees;
        // Filed as the YES leg was filed; both legs carry the same scope.
        let scope = TradeScope::new("", venue.clone(), yes.10.clone(), yes.11.clone());
        let filed_venue = resolved_venue_for(&scope, pool);
        let since = if yes.13 >= no.13 { yes.13.as_str() } else { no.13.as_str() };
        let already = netted_pair_booked_since(pool, &strategy, &market, pairs, since).await;
        let now_ts = Utc::now().to_rfc3339();

        let mut tx = match pool.begin().await {
            Ok(t) => t,
            Err(e) => { error!("❌ DB book_venue_netted_pairs could not open a transaction: {}", e); continue; }
        };
        let mut deleted: Vec<String> = Vec::new();
        let mut kept_legs: Vec<(String, String, String, Decimal, Decimal)> = Vec::new();
        let mut notes: Vec<String> = Vec::new();
        let outcome: Result<(), sqlx::Error> = async {
            if !already {
                insert_trade_row(&mut tx, &scope, filed_venue.clone(), fees, &strategy, &market, "YES", cost, Decimal::ONE, pairs, pnl, NETTED_PAIR_REASON, &now_ts).await?;
            }
            for (row, leg) in &plan {
                match leg {
                    Leg::Keep(rest, rest_fee) => {
                        // The account still holds this much: the row follows it.
                        sqlx::query("UPDATE open_positions SET shares = ?, entry_fee = ?, resized_at = ? WHERE id = ?")
                            .bind(rest.to_string())
                            .bind((*rest_fee > Decimal::ZERO).then(|| rest_fee.to_string()))
                            .bind(&now_ts)
                            .bind(row.0)
                            .execute(&mut *tx).await?;
                        notes.push(format!("{} keeps {} held contracts", row.5, rest));
                        kept_legs.push((row.1.clone().unwrap_or_default(), row.2.clone(), row.5.clone(), *rest, *rest_fee));
                    }
                    Leg::BookRest(rest, rest_fee) => {
                        // Gone beyond the pair: an off-strategy exit of the rest, in
                        // the per-row loop's own form, at the row's mark when it has one.
                        let entry = dec(&row.6);
                        let mark = row.14.as_deref().map(dec).filter(|m| *m > Decimal::ZERO);
                        let (exit, reason) = match mark {
                            Some(m) => (m, format!("ChainReconcile: closed off-strategy beyond the netted pair (est. @ ${:.4} last mark)", m)),
                            None => (entry, "ChainReconcile: closed off-strategy beyond the netted pair (exit price unknown: no mark; booked at entry)".to_string()),
                        };
                        let rest_pnl = (exit - entry) * rest - rest_fee;
                        let leg_scope = TradeScope::new("", venue.clone(), row.10.clone(), row.11.clone());
                        insert_trade_row(&mut tx, &leg_scope, filed_venue.clone(), *rest_fee, &strategy, &market, &row.4, entry, exit, *rest, rest_pnl, &reason, &now_ts).await?;
                        sqlx::query("DELETE FROM open_positions WHERE id = ?").bind(row.0).execute(&mut *tx).await?;
                        deleted.push(row.5.clone());
                        notes.push(format!("{} had {} beyond the pair, booked at ${:.4}", row.5, rest, exit));
                    }
                    Leg::Delete => {
                        sqlx::query("DELETE FROM open_positions WHERE id = ?").bind(row.0).execute(&mut *tx).await?;
                        deleted.push(row.5.clone());
                    }
                }
            }
            tx.commit().await
        }.await;
        match outcome {
            Ok(()) => {
                closed += deleted.len();
                for tok in &deleted {
                    release_if_no_live_row(pool, tok).await;
                }
                for (squadron, strat, tok, rest, rest_fee) in &kept_legs {
                    note_netted_guard_resize(squadron, strat, tok, *rest, *rest_fee);
                }
                info!(
                    "🧾 Netted pair: {} \"{}\" — the venue netted {} YES @ {:.4} against {} NO @ {:.4} into cash: {} {} pair(s) at $1.00, pnl ${:.4} (fees ${:.4}){}{}",
                    strategy, market, yes_qty, yes_entry, no_qty, no_entry,
                    if already { "already booked" } else { "booked" }, pairs, pnl, fees,
                    if notes.is_empty() { "" } else { "; " }, notes.join("; "),
                );
            }
            Err(e) => error!("❌ DB book_venue_netted_pairs: {} \"{}\" not booked, rows unchanged: {}", strategy, market, e),
        }
    }
    (closed, waiting)
}

/// Update an existing open position's share count and avg_price from on-chain data.
///
/// Called by `sync_open_positions_with_chain` whenever the Polymarket Data API
/// reports a different share count than what is stored in the DB (e.g. after a
/// partial fill later completes, or when the initial adoption recorded a stale value).
/// Also stamps `chain_adopted = 1` so the UI shows the chain badge.
pub async fn update_position_from_chain(
    pool: &SqlitePool,
    // Whose row: another viper's on the same token is not touched.
    strategy: &str,
    token_id: &str,
    shares: rust_decimal::Decimal,
    avg_price: rust_decimal::Decimal,
    cur_price: Option<rust_decimal::Decimal>,
) {
    let cur_price_str = cur_price.map(|p| p.to_string());
    // The Polymarket Data API frequently reports avg_price = 0 for a position whose
    // cost basis it has not indexed yet (common in the seconds right after entry).
    // Never let a zero/negative chain avg_price clobber the real strategy entry price:
    // doing so destroys the cost basis and fabricates phantom unrealized P&L (e.g. a
    // genuine $0.55 entry overwritten to $0.00 then mark-to-markets as +100% "profit").
    // When avg_price is non-positive, correct shares + current_price ONLY and keep the
    // existing entry_price.
    // A chain read of ZERO is a SETTLEMENT, not a correction to nothing, and a
    // read below the order minimum is a SALE that left dust, not a position of
    // that size.
    //
    // The scaling expression below multiplies `entry_fee` by `new/old`, which for
    // a zero read is a multiply by zero — so the fee is destroyed alongside the
    // share count, and any later attempt to book the settlement has neither the
    // quantity nor the cost to book. Capture both before the write. The same
    // holds a hair above zero: on 2026-09-13 a 7.142858-share GBoost position
    // whose ask had been lifted read 0.0028 on-chain, the corrector wrote that
    // over the row and scaled the fee to nothing, and the sweep an hour later
    // had a dust row to book instead of the trade. So anything below
    // `MIN_ORDER_SHARES` is the settled transition: the size that was actually
    // held is preserved, and the fee stays whole. A preserved size is never
    // overwritten by a smaller one — the dust row's own later transition to
    // zero (the market resolving) must not replace 7.14 with 0.0028.
    let is_dust = shares < config::MIN_ORDER_SHARES;
    if is_dust {
        if let Err(e) = sqlx::query(
            "UPDATE open_positions
                SET settled_shares = CASE
                    WHEN settled_shares IS NULL OR CAST(shares AS REAL) >= ? THEN shares
                    ELSE settled_shares END
              WHERE token_id = ? AND strategy = ? AND ghost_mode = 0 AND CAST(shares AS REAL) > 0"
        )
        .bind(config::MIN_ORDER_SHARES.to_string())
        .bind(token_id)
        .bind(strategy)
        .execute(pool)
        .await
        {
            // Do NOT proceed to zero the row. Zeroing without a captured size
            // recreates the exact incident state (shares=0, settled_shares NULL) and
            // the settlement booking is lost permanently. The corrector retries on
            // the next sweep; a row that is briefly one pass stale costs nothing.
            error!("❌ DB settled_shares capture failed for {} — skipping the zero write this pass: {}",
                   token_id, e);
            return;
        }
    }

    // The fee scales with the size only for a correction that leaves a
    // sale-sized position; a write to dust or zero keeps it whole for the booking.
    let result = if avg_price > rust_decimal::Decimal::ZERO {
        sqlx::query(
            "UPDATE open_positions SET entry_fee = CASE WHEN CAST(? AS REAL) < ? THEN entry_fee ELSE CAST(COALESCE(entry_fee,'0') AS REAL) * (CAST(? AS REAL) / NULLIF(CAST(shares AS REAL),0)) END, shares = ?, entry_price = ?, chain_adopted = 1, current_price = COALESCE(?, current_price), price_updated_at = CASE WHEN ? IS NULL THEN price_updated_at ELSE ? END WHERE token_id = ? AND strategy = ? AND ghost_mode = 0"
        )
        .bind(shares.to_string())
        .bind(config::MIN_ORDER_SHARES.to_string())
        .bind(shares.to_string())
        .bind(shares.to_string())
        .bind(avg_price.to_string())
        .bind(&cur_price_str)
        // Stamp the refresh time only when a price actually came through, so a
        // shares-only correction cannot claim a freshness it did not deliver.
        .bind(&cur_price_str)
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(token_id)
        .bind(strategy)
        .execute(pool)
        .await
    } else {
        sqlx::query(
            "UPDATE open_positions SET entry_fee = CASE WHEN CAST(? AS REAL) < ? THEN entry_fee ELSE CAST(COALESCE(entry_fee,'0') AS REAL) * (CAST(? AS REAL) / NULLIF(CAST(shares AS REAL),0)) END, shares = ?, chain_adopted = 1, current_price = COALESCE(?, current_price), price_updated_at = CASE WHEN ? IS NULL THEN price_updated_at ELSE ? END WHERE token_id = ? AND strategy = ? AND ghost_mode = 0"
        )
        .bind(shares.to_string())
        .bind(config::MIN_ORDER_SHARES.to_string())
        .bind(shares.to_string())
        .bind(shares.to_string())
        .bind(&cur_price_str)
        .bind(&cur_price_str)
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(token_id)
        .bind(strategy)
        .execute(pool)
        .await
    };
    if let Err(e) = result {
        error!("❌ DB update_position_from_chain failed for {}: {}", token_id, e);
    }
}

/// Refresh a position's mark price WITHOUT asserting anything about its status.
///
/// A mark is no evidence of a fill. The live-quote endpoint knows only that the venue
/// publishes a book for the token, which is true of every unfilled order ever
/// placed. It once went through a variant that also confirmed the row, which flipped freshly inserted
/// `pending` rows to `confirmed` within one 4-second dashboard poll, defeating
/// the 3600s grace window `purge_stale_open_positions` gives pending rows
/// precisely because the Data API indexer lags fills. A confirmed row the
/// indexer has not caught up to yet is booked as "closed off-strategy" at its
/// mark and deleted — a fabricated exit for a position DRADIS still holds,
/// followed by a re-adoption from chain. Ordinary conditions trigger it: a new
/// position, the Trade Log open, and normal indexer lag.
///
/// So this touches only the mark, and only on rows already confirmed.
/// The COALESCE matters — rows predating the status column are NULL, not
/// 'confirmed'.
pub async fn refresh_position_mark(
    pool: &SqlitePool,
    token_id: &str,
    cur_price: rust_decimal::Decimal,
) {
    if let Err(e) = sqlx::query(
        "UPDATE open_positions SET current_price = ?, price_updated_at = ? \
         WHERE token_id = ? AND COALESCE(status, 'confirmed') = 'confirmed'"
    )
    .bind(cur_price.to_string())
    .bind(chrono::Utc::now().to_rfc3339())
    .bind(token_id)
    .execute(pool)
    .await {
        error!("❌ DB refresh_position_mark failed for {}: {}", token_id, e);
    }
}

/// Re-adopt a single on-chain position that is missing from `open_positions`.
///
/// Uses `INSERT ... WHERE NOT EXISTS` so it is safe to call repeatedly — it is a
/// no-op if a row for `token_id` already exists.  Returns `true` if a row was
/// inserted.
pub async fn adopt_chain_position(
    pool: &SqlitePool,
    token_id: &str,
    market: &str,
    side: &str,
    avg_price: rust_decimal::Decimal,
    shares: rust_decimal::Decimal,
    cur_price: Option<rust_decimal::Decimal>,
    engine: Option<&EngineHolding>,
) -> bool {
    let ts  = Utc::now().to_rfc3339();
    let sid = current_session_id();
    // Patch any existing row that still has the legacy '?' placeholder side value.
    // This handles rows written by older builds before the side bind was fixed.
    // Also mark the row as chain_adopted so the UI can display accordingly.
    let _ = sqlx::query(
        "UPDATE open_positions SET side = ?, chain_adopted = 1 WHERE token_id = ? AND side = '?'"
    )
    .bind(side)
    .bind(token_id)
    .execute(pool)
    .await;

    let cur_price_str = cur_price.map(|p| p.to_string());
    // A fresh adoption has no prior entry_price to preserve, but the Data API still
    // frequently reports avg_price = 0 (cost basis not yet indexed). Recording a 0
    // entry would fabricate phantom mark-to-market P&L, so fall back to the current
    // price (the best available cost-basis estimate) when avg_price is non-positive.
    let entry_price = if avg_price > rust_decimal::Decimal::ZERO {
        avg_price
    } else {
        cur_price.unwrap_or(avg_price)
    };
    // [B186] A holding the engine's orders bought goes back to the viper that
    // bought it, at that size. Anything else is the operator's: listed as
    // ChainAdopted, which no viper manages, as on Kalshi and Polymarket US.
    let (strategy, entry_price, shares, engine) = match engine {
        Some(h) if h.shares < shares && h.entry_price > Decimal::ZERO => (h.strategy.as_str(), h.entry_price, h.shares, 1),
        Some(h) => (h.strategy.as_str(), entry_price, shares.min(h.shares), 1),
        None => ("ChainAdopted", entry_price, shares, 0),
    };
    match sqlx::query(
        "INSERT INTO open_positions
             (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, engine_attributed, current_price)
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, ?, ?
         WHERE NOT EXISTS (SELECT 1 FROM open_positions WHERE token_id = ?)"
    )
    .bind(&ts)
    .bind(sid)
    .bind(strategy)
    .bind(token_id)
    .bind(market)
    .bind(side)
    .bind(entry_price.to_string())
    .bind(shares.to_string())
    .bind(engine)
    .bind(&cur_price_str)
    .bind(token_id)
    .execute(pool)
    .await {
        Ok(r)  => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB adopt_chain_position failed for {}: {}", token_id, e); false }
    }
}

// ─── API read models ─────────────────────────────────────────────────────────

#[derive(Debug, Serialize)]
pub struct PnlSnapshotRow {
    pub ts: String,
    pub session_pnl: String,
    pub collateral: String,
    pub total_value: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TradeRow {
    pub ts: String,
    pub strategy: String,
    pub market: String,
    pub side: String,
    pub entry_price: String,
    pub exit_price: String,
    pub shares: String,
    pub pnl: String,
    pub reason: String,
    /// Exchange that executed the trade. `None` on rows written before the
    /// column existed and whose shard had no registered venue.
    pub venue: Option<String>,
    /// `crypto` | `sports` | `politics` | `unknown`; `None` on legacy rows.
    pub market_class: Option<String>,
    /// Underlying symbol. `None` is meaningful — sports and politics markets
    /// have no underlying instrument.
    pub underlying: Option<String>,
    /// Was this a simulated fill? `false` on rows written before the column
    /// existed — see the migration note.
    pub ghost: bool,
    /// Total venue fees for the round trip. `pnl` is already net of this;
    /// `pnl + fees` recovers the gross figure. `None` on pre-fee rows.
    pub fees: Option<String>,
    /// [E124] The viper's own reason for entering, read off the `entries` row
    /// the fill wrote (`entries.reason`), so a closed trade keeps both ends of
    /// its story: `reason` says how it left, this says why it was opened. For
    /// a scripted viper it is the script's `reason` string at the order.
    /// `None` on rows whose entry predates the column, whose viper gave no
    /// reason, or whose entry row cannot be matched (no token on the trade
    /// and no entry on the same market and side before it).
    pub entry_reason: Option<String>,
    /// The Helm intent this trade belongs to, for the Tradelog's link into the
    /// Helm view. `None` for every other viper: the log says what executed,
    /// and only a Helm trade has a recorded reason for being entered at all.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub intent_id: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct OpenPositionRow {
    pub ts:             String,
    pub strategy:       String,
    pub token_id:       String,
    pub market:         String,
    pub side:           String,
    pub entry_price:    String,
    pub shares:         String,
    pub ghost_mode:     bool,
    pub chain_adopted:  bool,
    pub status:         String,
    /// Live mark-to-market price from Polymarket Data API; None until first chain-sync.
    pub current_price:  Option<String>,
    /// When `current_price` was last refreshed (RFC3339). `None` on rows written
    /// before the column existed, and on a brand-new position that has not yet
    /// been through a chain-sync sweep. The UI must show this: the price can be
    /// minutes old, and an operator timing a manual exit needs to know that.
    pub price_updated_at: Option<String>,
    /// Exchange that holds the position. `None` only on rows written before the
    /// column existed *and* before the shard's backfill ran — the tradelog falls
    /// back to the shard for those.
    pub venue: Option<String>,
    /// `crypto` | `sports` | `politics` | `unknown`; `None` on legacy rows and
    /// on reconciliation writes (chain adoption, orphan re-hedge) that know the
    /// book but not the market's class.
    pub market_class: Option<String>,
    /// Underlying symbol. `None` is meaningful — sports and politics markets
    /// have no underlying instrument.
    pub underlying: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ConfigHistoryRow {
    pub id: i64,
    pub ts: String,
    pub session_id: String,
    pub changed_by: String,
    pub param_name: String,
    pub old_value: Option<String>,
    pub new_value: String,
}

/// Longest history window the chart may ask for, in hours (one year).
pub const PNL_HISTORY_MAX_HOURS: i64 = 24 * 366;

/// Return up to `limit` P&L snapshots from the last `hours` hours, newest
/// first, spread evenly across the window (see below). `hours` is clamped to
/// `1..=PNL_HISTORY_MAX_HOURS`; the chart's range control picks it, 24 by
/// default.
pub async fn get_pnl_history(pool: &SqlitePool, limit: i64, hours: i64) -> Vec<PnlSnapshotRow> {
    let hours = hours.clamp(1, PNL_HISTORY_MAX_HOURS);
    let cutoff = Utc::now() - chrono::Duration::hours(hours);
    let cutoff_str = cutoff.to_rfc3339();

    // Spread `limit` points across the whole window rather than returning the
    // newest `limit` rows.
    //
    // Snapshots land every few seconds, so a day is tens of thousands of rows.
    // Taking the newest 1000 covered under three hours of a 24-hour chart — and
    // silently, because the response looked like a complete history. The
    // portfolio chart also plots a marker only for trades falling BETWEEN its
    // oldest and newest snapshot, so every trade older than that window vanished
    // from the graph with no indication it had happened. On 2026-08-26 an
    // overnight AMI run showed a flat line and neither of its two trades: both
    // were three to six hours old against a window 2h40m wide.
    //
    // The stride is computed from the actual row count, so the window stays a
    // full day whatever the snapshot cadence happens to be.
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pnl_snapshots WHERE ts >= ?")
        .bind(&cutoff_str)
        .fetch_one(pool)
        .await
        .unwrap_or(0);
    let stride = if total > limit && limit > 0 { (total + limit - 1) / limit } else { 1 };

    match sqlx::query(
        // `rn = 1` keeps the newest point whatever the stride, so the chart's
        // right-hand edge is always the live value rather than up to one stride
        // stale.
        "WITH windowed AS ( \
             SELECT ts, session_pnl, collateral, total_value, \
                    ROW_NUMBER() OVER (ORDER BY ts DESC) AS rn \
             FROM pnl_snapshots WHERE ts >= ? \
         ) \
         SELECT ts, session_pnl, collateral, total_value FROM windowed \
         WHERE rn = 1 OR rn % ? = 0 \
         ORDER BY ts DESC LIMIT ?"
    )
    .bind(&cutoff_str)
    .bind(stride)
    .bind(limit)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| Some(PnlSnapshotRow {
            ts:          r.try_get::<String, _>(0).ok()?,
            session_pnl: r.try_get::<String, _>(1).ok()?,
            collateral:  r.try_get::<String, _>(2).ok()?,
            total_value: r.try_get::<String, _>(3).ok(),
        })).collect(),
        Err(e) => { error!("❌ DB get_pnl_history failed: {}", e); vec![] }
    }
}

/// Timestamp of the oldest P&L snapshot in this shard, `None` when there is
/// none. The chart's range control greys out the windows the instance has not
/// been running long enough to fill, so this is the honest bound for them.
pub async fn first_pnl_snapshot_ts(pool: &SqlitePool) -> Option<String> {
    match sqlx::query_scalar::<_, Option<String>>("SELECT MIN(ts) FROM pnl_snapshots")
        .fetch_one(pool)
        .await
    {
        Ok(ts) => ts,
        Err(e) => { error!("❌ DB first_pnl_snapshot_ts failed: {}", e); None }
    }
}

/// Return true if a TrendReversal/TrendCapture stop-loss (or catastrophic) exit
/// was recorded on `market`+`side` within the last `within_secs` seconds.
///
/// Backs TrendReversal's PERSISTENT cascade guard. The strategy's in-memory
/// post-exit cooldown map is wiped on every redeploy/restart, which let a losing
/// fade re-fire repeatedly across restarts (2026-07-02 cascade). This DB-backed
/// check survives restarts. `reason` for SL exits contains "SL:"; catastrophic
/// exits contain "Catastrophic"; profit/reversal exits match neither.
pub async fn recent_stop_loss_exists(
    pool: &SqlitePool,
    market: &str,
    side: &str,
    within_secs: i64,
) -> bool {
    match sqlx::query(
        "SELECT COUNT(*) FROM trades
         WHERE strategy IN ('TrendReversalStrategy','TrendCaptureStrategy')
           AND market = ?
           AND side = ?
           AND (reason LIKE '%SL:%' OR reason LIKE '%Catastrophic%')
           AND (julianday('now') - julianday(ts)) * 86400.0 <= ?"
    )
    .bind(market)
    .bind(side)
    .bind(within_secs as f64)
    .fetch_one(pool)
    .await {
        Ok(row) => row.try_get::<i64, _>(0).map(|n| n > 0).unwrap_or(false),
        Err(e) => { error!("❌ DB recent_stop_loss_exists failed: {}", e); false }
    }
}

/// Return the most recent `limit` completed trades, newest first.
/// Lifetime aggregates over the whole `trades` table for one shard.
///
/// The dashboard's summary cards want totals over all history, but the trade
/// *list* they were computed from is a bounded recent window (`get_recent_trades`).
/// Deriving a "total" from that window silently truncates it: on 2026-08-15 the
/// squadron page summed 60 rows and the trade log 200, against 368 rows on the
/// btc shard, and the API clamps any limit to 500 regardless — so no client-side
/// number could have been made correct by raising it.
///
/// Aggregating in SQL keeps the card exact and O(1) in payload no matter how
/// long the history grows. `wins + losses` deliberately need not equal `count`:
/// exactly-zero P&L trades are neither, and collapsing them into one bucket or
/// the other would skew the win rate.
#[derive(Debug, Serialize)]
pub struct TradeStatsRow {
    pub count: i64,
    pub wins: i64,
    pub losses: i64,
    /// Summed as f64: `pnl` is stored as a decimal string, and dollar amounts at
    /// four decimal places stay far inside f64's ~15 significant digits even over
    /// a very long history.
    pub realized_pnl: f64,
    pub fees: f64,
    pub first_ts: Option<String>,
    pub last_ts: Option<String>,
}

/// Lifetime trade statistics for one shard, for the given posture.
///
/// Scoped by `ghost` for the same reason `session_realized_pnl` is: a simulated
/// trade is not realized P&L and must never be added to a live instance's
/// totals. This was unscoped while nothing simulated could occur during a live
/// session; the GBoost shadow lane books simulated rows on a live instance by
/// design, so the dashboard's lifetime count, win/loss and realized P&L would
/// otherwise silently absorb them.
pub async fn get_trade_stats_for(pool: &SqlitePool, ghost: bool) -> TradeStatsRow {
    get_trade_stats_since(pool, ghost, None).await
}

/// [E88] Trade statistics for trades booked at or after `since` (an RFC 3339
/// UTC timestamp, the form every `trades.ts` is written in), or over the whole
/// history when `None`. Backs the dashboard's realized P&L over the portfolio
/// chart's window, so the card and the chart read the same clock.
pub async fn get_trade_stats_since(pool: &SqlitePool, ghost: bool, since: Option<&str>) -> TradeStatsRow {
    get_trade_stats_filtered(pool, ghost, since, None, None).await
}

/// [E105] The same statistics narrowed to one strategy (the ledger's exact
/// `strategy` string, e.g. `Script:my_closing_sniper`) and/or one side
/// (`YES`/`NO`, case-insensitive), each optional. Backs the Trade Log's
/// lifetime figure for a filtered view: the log loads a bounded window of
/// recent rows, and a sum over that window read -$0.69 for a viper whose
/// 282 trades stood at +$0.72, because the window held its last 189 trades
/// and all four of its losses.
pub async fn get_trade_stats_filtered(
    pool: &SqlitePool,
    ghost: bool,
    since: Option<&str>,
    strategy: Option<&str>,
    side: Option<&str>,
) -> TradeStatsRow {
    let empty = TradeStatsRow {
        count: 0, wins: 0, losses: 0, realized_pnl: 0.0, fees: 0.0,
        first_ts: None, last_ts: None,
    };
    let side_upper = side.map(|x| x.to_ascii_uppercase());
    match sqlx::query(
        "SELECT COUNT(*),
                COALESCE(SUM(CASE WHEN CAST(pnl AS REAL) > 0 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN CAST(pnl AS REAL) < 0 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CAST(pnl AS REAL)), 0.0),
                COALESCE(SUM(CAST(COALESCE(fees, '0') AS REAL)), 0.0),
                MIN(ts), MAX(ts)
         FROM trades WHERE COALESCE(ghost, 0) = ? AND (? IS NULL OR ts >= ?)
           AND (? IS NULL OR strategy = ?)
           AND (? IS NULL OR UPPER(side) = ?)"
    )
    .bind(ghost as i32)
    .bind(since)
    .bind(since)
    .bind(strategy)
    .bind(strategy)
    .bind(side_upper.as_deref())
    .bind(side_upper.as_deref())
    .fetch_one(pool)
    .await {
        Ok(r) => TradeStatsRow {
            count:        r.try_get::<i64, _>(0).unwrap_or(0),
            wins:         r.try_get::<i64, _>(1).unwrap_or(0),
            losses:       r.try_get::<i64, _>(2).unwrap_or(0),
            realized_pnl: r.try_get::<f64, _>(3).unwrap_or(0.0),
            fees:         r.try_get::<f64, _>(4).unwrap_or(0.0),
            first_ts:     r.try_get::<Option<String>, _>(5).ok().flatten(),
            last_ts:      r.try_get::<Option<String>, _>(6).ok().flatten(),
        },
        Err(e) => {
            error!("❌ DB get_trade_stats failed: {}", e);
            empty
        }
    }
}

/// The columns every trade-list read selects, in the order [`trade_row_from`] expects.
// [E124] `entry_reason` is the latest `entries.reason` the same viper wrote
// on this trade's token before the trade was booked, or, for a trade row
// without a token (the exit paths that funnel through `record_trade_db`), on
// the same market and side. Two subqueries under COALESCE rather than one
// with an OR: the OR kept SQLite from using the token column of
// `idx_entries_strategy_token`, so every trade row scanned and sorted its
// whole strategy's entries; split, the token match is an index seek and the
// unindexed market+side scan runs only for the token-less minority. Known
// limits: `entries` has no squadron or ghost column, so one strategy holding
// one token from two squadrons, or in a ghost and a live lane at once, shares
// the latest reason; a token-less exit on a market whose question text the
// venue reuses (Kalshi hourlies) takes the latest same-name entry; a position
// adopted or relabeled after the fact has no entry of its own and reads NULL.
// Every reader selects `FROM trades` unaliased.
const TRADE_ROW_COLUMNS: &str = "ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, \
                                venue, market_class, underlying, fees, ghost, intent_id, \
                                COALESCE( \
                                  (SELECT e.reason FROM entries e \
                                    WHERE e.strategy = trades.strategy AND e.token_id = trades.token_id \
                                      AND e.reason IS NOT NULL AND e.ts <= trades.ts \
                                    ORDER BY e.id DESC LIMIT 1), \
                                  (SELECT e.reason FROM entries e \
                                    WHERE trades.token_id IS NULL \
                                      AND e.strategy = trades.strategy AND e.market = trades.market AND e.side = trades.side \
                                      AND e.reason IS NOT NULL AND e.ts <= trades.ts \
                                    ORDER BY e.id DESC LIMIT 1)) AS entry_reason";

/// One `trades` row selected with [`TRADE_ROW_COLUMNS`]; `None` when a required
/// column is missing or malformed, which the list readers skip rather than fail.
fn trade_row_from(r: &sqlx::sqlite::SqliteRow) -> Option<TradeRow> {
    Some(TradeRow {
        ts:          r.try_get::<String, _>(0).ok()?,
        strategy:    r.try_get::<String, _>(1).ok()?,
        market:      r.try_get::<String, _>(2).ok()?,
        side:        r.try_get::<String, _>(3).ok()?,
        entry_price: r.try_get::<String, _>(4).ok()?,
        exit_price:  r.try_get::<String, _>(5).ok()?,
        shares:      r.try_get::<String, _>(6).ok()?,
        pnl:         r.try_get::<String, _>(7).ok()?,
        reason:      r.try_get::<String, _>(8).ok()?,
        venue:        r.try_get::<Option<String>, _>(9).ok().flatten(),
        market_class: r.try_get::<Option<String>, _>(10).ok().flatten(),
        underlying:   r.try_get::<Option<String>, _>(11).ok().flatten(),
        fees:         r.try_get::<Option<String>, _>(12).ok().flatten(),
        ghost:        r.try_get::<i64, _>(13).map(|v| v != 0).unwrap_or(false),
        intent_id:    r.try_get::<Option<i64>, _>(14).ok().flatten(),
        entry_reason: r.try_get::<Option<String>, _>(15).ok().flatten(),
    })
}

pub async fn get_recent_trades(pool: &SqlitePool, limit: i64) -> Vec<TradeRow> {
    match sqlx::query(&format!("SELECT {TRADE_ROW_COLUMNS} FROM trades ORDER BY ts DESC LIMIT ?"))
    .bind(limit)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB get_recent_trades failed: {}", e); vec![] }
    }
}

/// [E112] What the Trade Log's windowed read narrows the `trades` table to.
/// Every field optional; `None` means no narrowing on that axis.
#[derive(Debug, Default, Clone)]
pub struct TradeWindowFilter<'a> {
    /// Rows at or after this RFC 3339 instant (the window's left edge).
    pub since: Option<&'a str>,
    /// One underlying, for a coin aliased into a shared database (Kalshi).
    pub underlying: Option<&'a str>,
    /// Exact ledger strategy names; an empty list matches nothing.
    pub strategies: Option<&'a [String]>,
    /// `yes` or `no`, any case.
    pub side: Option<&'a str>,
}

/// A bound value for a dynamically built query.
pub(crate) enum SqlBind { S(String), I(i64) }

impl TradeWindowFilter<'_> {
    /// The `WHERE` clause (always present, `1=1` when nothing narrows) and its
    /// binds, in order.
    pub(crate) fn clause(&self) -> (String, Vec<SqlBind>) {
        let mut sql = vec!["1=1".to_string()];
        let mut binds = Vec::new();
        if let Some(since) = self.since { sql.push("ts >= ?".into()); binds.push(SqlBind::S(since.into())); }
        if let Some(u) = self.underlying { sql.push("underlying = ?".into()); binds.push(SqlBind::S(u.into())); }
        if let Some(names) = self.strategies {
            if names.is_empty() { sql.push("0".into()); }
            else {
                sql.push(format!("strategy IN ({})", vec!["?"; names.len()].join(",")));
                binds.extend(names.iter().map(|n| SqlBind::S(n.clone())));
            }
        }
        if let Some(side) = self.side { sql.push("UPPER(side) = ?".into()); binds.push(SqlBind::S(side.to_ascii_uppercase())); }
        (sql.join(" AND "), binds)
    }
}

pub(crate) fn bind_all<'q>(mut q: sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>>, binds: &'q [SqlBind])
    -> sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>> {
    for b in binds {
        q = match b { SqlBind::S(s) => q.bind(s.as_str()), SqlBind::I(i) => q.bind(*i) };
    }
    q
}

/// [E112] One page of completed trades inside the window, newest first:
/// `limit` rows with `ts` strictly before `before` (the previous page's last
/// `ts`), or the newest `limit` rows when there is no cursor. The page is cut
/// on the stored `ts` string, the same key `ORDER BY ts DESC` sorts on.
pub async fn trades_window_page(pool: &SqlitePool, f: &TradeWindowFilter<'_>, before: Option<&str>, limit: i64) -> Vec<TradeRow> {
    let (mut where_sql, mut binds) = f.clause();
    if let Some(b) = before { where_sql.push_str(" AND ts < ?"); binds.push(SqlBind::S(b.into())); }
    binds.push(SqlBind::I(limit.max(1)));
    let sql = format!("SELECT {TRADE_ROW_COLUMNS} FROM trades WHERE {where_sql} ORDER BY ts DESC, id DESC LIMIT ?");
    match bind_all(sqlx::query(&sql), &binds).fetch_all(pool).await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB trades_window_page failed: {}", e); vec![] }
    }
}

/// [E112] Totals over every trade in the window of one posture (real or
/// ghost), so the Trade Log's footer describes the whole window and not the
/// page on screen.
#[derive(Debug, Default, Clone, Copy, Serialize, PartialEq)]
pub struct TradeWindowTotals {
    pub count: i64,
    pub wins: i64,
    pub losses: i64,
    pub realized: f64,
    pub fees: f64,
}

impl TradeWindowTotals {
    pub fn add(&mut self, o: &TradeWindowTotals) {
        self.count += o.count; self.wins += o.wins; self.losses += o.losses;
        self.realized += o.realized; self.fees += o.fees;
    }
}

pub async fn trades_window_totals(pool: &SqlitePool, f: &TradeWindowFilter<'_>, ghost: bool) -> TradeWindowTotals {
    let (where_sql, mut binds) = f.clause();
    binds.push(SqlBind::I(ghost as i64));
    let sql = format!(
        "SELECT COUNT(*),
                COALESCE(SUM(CASE WHEN CAST(pnl AS REAL) > 0 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CASE WHEN CAST(pnl AS REAL) < 0 THEN 1 ELSE 0 END), 0),
                COALESCE(SUM(CAST(pnl AS REAL)), 0.0),
                COALESCE(SUM(CAST(COALESCE(fees, '0') AS REAL)), 0.0)
           FROM trades WHERE {where_sql} AND COALESCE(ghost, 0) = ?");
    match bind_all(sqlx::query(&sql), &binds).fetch_one(pool).await {
        Ok(r) => TradeWindowTotals {
            count: r.try_get::<i64, _>(0).unwrap_or(0),
            wins: r.try_get::<i64, _>(1).unwrap_or(0),
            losses: r.try_get::<i64, _>(2).unwrap_or(0),
            realized: r.try_get::<f64, _>(3).unwrap_or(0.0),
            fees: r.try_get::<f64, _>(4).unwrap_or(0.0),
        },
        Err(e) => { error!("❌ DB trades_window_totals failed: {}", e); TradeWindowTotals::default() }
    }
}

/// [E112] The distinct strategy names with a trade in the window, for the
/// Trade Log's strategy pills (which otherwise would list only the page).
/// `real_only` leaves ghost rows out, for a log with Simulated hidden: a
/// strategy whose only rows are simulated must not offer a pill there.
pub async fn trades_window_strategies(pool: &SqlitePool, f: &TradeWindowFilter<'_>, real_only: bool) -> Vec<String> {
    let (where_sql, binds) = f.clause();
    let ghost_sql = if real_only { " AND COALESCE(ghost, 0) = 0" } else { "" };
    let sql = format!("SELECT DISTINCT strategy FROM trades WHERE {where_sql}{ghost_sql}");
    match bind_all(sqlx::query(&sql), &binds).fetch_all(pool).await {
        Ok(rows) => rows.iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect(),
        Err(e) => { error!("❌ DB trades_window_strategies failed: {}", e); vec![] }
    }
}

/// Lifetime statistics for the posture the instance is actually running in.
///
/// Deliberately the instance's current posture rather than a hard `false`: the
/// shipped AMI default is ghost mode, where every row is simulated, and scoping
/// these cards to real trades there would report a dashboard of zeroes to an
/// operator whose bot is working. A live instance gets its real trades only,
/// which is what excludes the GBoost shadow lane's simulated rows from the
/// totals.
pub async fn get_trade_stats(pool: &SqlitePool) -> TradeStatsRow {
    get_trade_stats_for(pool, crate::helpers::dynamic_config::ghosting_now()).await
}

/// [E88] The current posture's trade statistics over the last `hours` hours
/// (clamped like the P&L chart's window), or lifetime when `hours` is `None`.
pub async fn get_trade_stats_window(pool: &SqlitePool, hours: Option<i64>) -> TradeStatsRow {
    get_trade_stats_window_filtered(pool, hours, None, None).await
}

/// `get_trade_stats_window` narrowed to a strategy and/or side ([E105]).
pub async fn get_trade_stats_window_filtered(
    pool: &SqlitePool,
    hours: Option<i64>,
    strategy: Option<&str>,
    side: Option<&str>,
) -> TradeStatsRow {
    let since = hours.map(|h| (Utc::now() - chrono::Duration::hours(h.clamp(1, PNL_HISTORY_MAX_HOURS))).to_rfc3339());
    get_trade_stats_filtered(pool, crate::helpers::dynamic_config::ghosting_now(), since.as_deref(), strategy, side).await
}

/// Every completed trade, oldest first — backs the tradelog CSV export
/// (tax reporting / offline review). No LIMIT: this table grows by a few
/// hundred rows a day at most, so a full scan stays trivially cheap.
pub async fn get_all_trades(pool: &SqlitePool) -> Vec<TradeRow> {
    match sqlx::query(&format!(
        "SELECT {TRADE_ROW_COLUMNS}
         FROM trades ORDER BY ts ASC"
    ))
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB get_all_trades failed: {}", e); vec![] }
    }
}

/// Return all open positions across all sessions (inserted on entry, deleted on exit).
/// Rows are explicitly deleted when a position is closed, so every surviving row is
/// a live open position — even if a restart created a new session_id since entry.
/// Used by the API (/api/positions) and the LLM Advisor prompt.
pub async fn get_open_positions(pool: &SqlitePool) -> Vec<OpenPositionRow> {
    match sqlx::query(
        // Deduplicate by token_id: if multiple rows exist for the same token (due to a
        // chain-sync re-adoption race or a top-up INSERT that bypassed the NOT EXISTS guard),
        // keep only the most recent row (MAX(id)) so the UI and portfolio calculations see
        // exactly one entry per token — preventing phantom double-counting of positions.
        "SELECT ts, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted,
         COALESCE(status, 'confirmed') as status, current_price, price_updated_at,
         venue, market_class, underlying
         FROM open_positions
         WHERE id IN (SELECT MAX(id) FROM open_positions GROUP BY token_id)
         ORDER BY ts ASC"
    )
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| Some(OpenPositionRow {
            ts:             r.try_get::<String, _>(0).ok()?,
            strategy:       r.try_get::<String, _>(1).ok()?,
            token_id:       r.try_get::<String, _>(2).ok()?,
            market:         r.try_get::<String, _>(3).ok()?,
            side:           r.try_get::<String, _>(4).ok()?,
            entry_price:    r.try_get::<String, _>(5).ok()?,
            shares:         r.try_get::<String, _>(6).ok()?,
            ghost_mode:     r.try_get::<i64, _>(7).ok()? != 0,
            chain_adopted:  r.try_get::<i64, _>(8).ok()? != 0,
            status:         r.try_get::<String, _>(9).ok()?,
            current_price:  r.try_get::<Option<String>, _>(10).ok().flatten(),
            price_updated_at: r.try_get::<Option<String>, _>(11).ok().flatten(),
            venue:          r.try_get::<Option<String>, _>(12).ok().flatten(),
            market_class:   r.try_get::<Option<String>, _>(13).ok().flatten(),
            underlying:     r.try_get::<Option<String>, _>(14).ok().flatten(),
        })).collect(),
        Err(e) => { error!("❌ DB get_open_positions failed: {}", e); vec![] }
    }
}

/// Return only pending positions (Viper Launches) - orders placed but not yet confirmed on-chain.
pub async fn get_pending_positions(pool: &SqlitePool) -> Vec<OpenPositionRow> {
    match sqlx::query(
        "SELECT ts, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price, price_updated_at,
         venue, market_class, underlying
         FROM open_positions WHERE status = 'pending' ORDER BY ts ASC"
    )
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| Some(OpenPositionRow {
            ts:             r.try_get::<String, _>(0).ok()?,
            strategy:       r.try_get::<String, _>(1).ok()?,
            token_id:       r.try_get::<String, _>(2).ok()?,
            market:         r.try_get::<String, _>(3).ok()?,
            side:           r.try_get::<String, _>(4).ok()?,
            entry_price:    r.try_get::<String, _>(5).ok()?,
            shares:         r.try_get::<String, _>(6).ok()?,
            ghost_mode:     r.try_get::<i64, _>(7).ok()? != 0,
            chain_adopted:  r.try_get::<i64, _>(8).ok()? != 0,
            status:         r.try_get::<String, _>(9).ok()?,
            current_price:  r.try_get::<Option<String>, _>(10).ok().flatten(),
            price_updated_at: r.try_get::<Option<String>, _>(11).ok().flatten(),
            venue:          r.try_get::<Option<String>, _>(12).ok().flatten(),
            market_class:   r.try_get::<Option<String>, _>(13).ok().flatten(),
            underlying:     r.try_get::<Option<String>, _>(14).ok().flatten(),
        })).collect(),
        Err(e) => { error!("❌ DB get_pending_positions failed: {}", e); vec![] }
    }
}

/// Return only confirmed positions (Viper Missions In-Flight) - verified on-chain.
pub async fn get_confirmed_positions(pool: &SqlitePool) -> Vec<OpenPositionRow> {
    match sqlx::query(
        "SELECT ts, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted,
         COALESCE(status, 'confirmed') as status, current_price, price_updated_at,
         venue, market_class, underlying
         FROM open_positions WHERE COALESCE(status, 'confirmed') = 'confirmed' ORDER BY ts ASC"
    )
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| Some(OpenPositionRow {
            ts:             r.try_get::<String, _>(0).ok()?,
            strategy:       r.try_get::<String, _>(1).ok()?,
            token_id:       r.try_get::<String, _>(2).ok()?,
            market:         r.try_get::<String, _>(3).ok()?,
            side:           r.try_get::<String, _>(4).ok()?,
            entry_price:    r.try_get::<String, _>(5).ok()?,
            shares:         r.try_get::<String, _>(6).ok()?,
            ghost_mode:     r.try_get::<i64, _>(7).ok()? != 0,
            chain_adopted:  r.try_get::<i64, _>(8).ok()? != 0,
            status:         r.try_get::<String, _>(9).ok()?,
            current_price:  r.try_get::<Option<String>, _>(10).ok().flatten(),
            price_updated_at: r.try_get::<Option<String>, _>(11).ok().flatten(),
            venue:          r.try_get::<Option<String>, _>(12).ok().flatten(),
            market_class:   r.try_get::<Option<String>, _>(13).ok().flatten(),
            underlying:     r.try_get::<Option<String>, _>(14).ok().flatten(),
        })).collect(),
        Err(e) => { error!("❌ DB get_confirmed_positions failed: {}", e); vec![] }
    }
}


/// Return all completed trades for the current session, newest first.
///
/// This is the primary query used by the LLM Advisor during a session:
/// analysis stays contextually coherent because all trades share the same
/// market conditions, config snapshot, and starting collateral.
pub async fn get_session_trades(pool: &SqlitePool) -> Vec<TradeRow> {
    let sid = current_session_id();
    match sqlx::query(&format!(
        "SELECT {TRADE_ROW_COLUMNS}
         FROM trades WHERE session_id = ? ORDER BY ts DESC"
    ))
    .bind(sid)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB get_session_trades failed: {}", e); vec![] }
    }
}

/// Return trades from the previous session (by trades.session_id, not current one),
/// newest first, up to `limit` rows.  Used as supplemental context when the current
/// session has too few trades for meaningful LLM analysis.
///
/// Includes trades with `session_id IS NULL` — these are rows written before the
/// session-tracking migration was applied.  They are definitionally not the current
/// session so it is safe to treat them as prior-session context.
/// The newest trades from earlier sessions in one market class (the LLM
/// advisor's thin-data supplement for one squadron [B100]).
pub async fn get_previous_session_trades(pool: &SqlitePool, market_class: &str, limit: i64) -> Vec<TradeRow> {
    let sid = current_session_id();
    match sqlx::query(&format!(
        "SELECT {TRADE_ROW_COLUMNS}
         FROM trades
         WHERE (session_id IS NULL OR session_id != ?) AND market_class = ?
         ORDER BY ts DESC LIMIT ?"
    ))
    .bind(sid)
    .bind(market_class)
    .bind(limit)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.iter().filter_map(trade_row_from).collect(),
        Err(e) => { error!("❌ DB get_previous_session_trades failed: {}", e); vec![] }
    }
}

/// Return recent config history entries, newest first.
pub async fn get_config_history(pool: &SqlitePool, limit: i64) -> Vec<ConfigHistoryRow> {
    match sqlx::query(
        "SELECT id, ts, session_id, changed_by, param_name, old_value, new_value
         FROM config_history ORDER BY ts DESC LIMIT ?"
    )
    .bind(limit)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| Some(ConfigHistoryRow {
            id:          r.try_get::<i64,    _>(0).ok()?,
            ts:          r.try_get::<String, _>(1).ok()?,
            session_id:  r.try_get::<String, _>(2).ok()?,
            changed_by:  r.try_get::<String, _>(3).ok()?,
            param_name:  r.try_get::<String, _>(4).ok()?,
            old_value:   r.try_get::<Option<String>, _>(5).ok()?,
            new_value:   r.try_get::<String, _>(6).ok()?,
        })).collect(),
        Err(e) => { error!("❌ DB get_config_history failed: {}", e); vec![] }
    }
}

// ─── LLM Recommendations ─────────────────────────────────────────────────────

#[derive(Debug, Serialize)]
pub struct LlmRecommendationRow {
    pub id:          i64,
    pub ts:          String,
    pub session_id:  String,
    pub model:       String,
    pub trade_count: i64,
    pub session_pnl: String,
    pub analysis:    String,
    /// True if this recommendation was generated during the current process session.
    pub is_current_session: bool,
}

/// Persist a completed LLM Advisor analysis, tagged with the current session.
pub async fn record_llm_recommendation(
    pool: &SqlitePool,
    model: &str,
    trade_count: i64,
    session_pnl: Decimal,
    analysis: &str,
) {
    let ts = Utc::now().to_rfc3339();
    let sid = current_session_id();
    if let Err(e) = sqlx::query(
        "INSERT INTO llm_recommendations (ts, model, trade_count, session_pnl, analysis, session_id)
         VALUES (?, ?, ?, ?, ?, ?)"
    )
    .bind(&ts)
    .bind(model)
    .bind(trade_count)
    .bind(session_pnl.to_string())
    .bind(analysis)
    .bind(sid)
    .execute(pool)
    .await {
        error!("❌ DB llm_recommendation write failed: {}", e);
    }
}

/// Return the most recent `limit` LLM recommendations, newest first.
/// The `is_current_session` field is populated by comparing each row's session_id
/// to `db::current_session_id()`, so callers can render staleness indicators.
pub async fn get_recent_llm_recommendations(pool: &SqlitePool, limit: i64) -> Vec<LlmRecommendationRow> {
    let current_sid = current_session_id().to_string();
    match sqlx::query(
        "SELECT id, ts, COALESCE(session_id, 'legacy'), model, trade_count, session_pnl, analysis
         FROM llm_recommendations ORDER BY ts DESC LIMIT ?"
    )
    .bind(limit)
    .fetch_all(pool)
    .await {
        Ok(rows) => rows.into_iter().filter_map(|r| {
            let sid: String = r.try_get::<String, _>(2).ok()?;
            Some(LlmRecommendationRow {
                id:                  r.try_get::<i64,    _>(0).ok()?,
                ts:                  r.try_get::<String, _>(1).ok()?,
                session_id:          sid.clone(),
                model:               r.try_get::<String, _>(3).ok()?,
                trade_count:         r.try_get::<i64,    _>(4).ok()?,
                session_pnl:         r.try_get::<String, _>(5).ok()?,
                analysis:            r.try_get::<String, _>(6).ok()?,
                is_current_session:  sid == current_sid,
            })
        }).collect(),
        Err(e) => { error!("❌ DB get_recent_llm_recommendations failed: {}", e); vec![] }
    }
}

// ── llm_actions: LLM-authored config patch audit trail (Epic S2) ─────────────

/// One row of the `llm_actions` audit trail — a single proposed field change.
#[derive(Debug, Clone, Serialize)]
pub struct LlmActionRow {
    pub id: i64,
    pub batch_id: String,
    pub session_id: String,
    pub ts: String,
    pub expires_at: String,
    pub model: String,
    /// Autonomy tier active when proposed (1 = approval, 2 = limited, 3 = autonomous).
    pub tier: i64,
    pub ghost_mode: bool,
    pub field: String,
    pub from_value: String,
    pub to_value: String,
    pub clamped: bool,
    pub delta_pct: Option<f64>,
    pub reason: String,
    /// proposed | approved | applied | rejected | expired | reverted | failed
    pub status: String,
    pub status_detail: Option<String>,
    pub status_ts: Option<String>,
    /// Squadron this action targets. `None` for rows written before the
    /// advisor became squadron-scoped: those were applied to the global config,
    /// which no patrol loop reads, so they never moved a live parameter.
    pub squadron_id: Option<String>,
    /// JSON merge-patch restoring the pre-apply value (set when applied).
    pub inverse_patch: Option<String>,
    /// Session P&L (USDC) at apply time — circuit-breaker drawdown baseline.
    pub pnl_at_apply: Option<f64>,
    pub outcome_score: Option<f64>,
    pub outcome_detail: Option<String>,
}

/// Persist one advisory cycle's proposal batch: every accepted change lands as
/// `proposed`, every validation reject as `rejected` (with the reason) so the
/// few-shot corpus sees both. Returns the ids of the `proposed` rows.
pub async fn record_llm_action_batch(
    pool: &SqlitePool,
    batch_id: &str,
    model: &str,
    tier: i64,
    ghost_mode: bool,
    ttl_secs: i64,
    batch: &crate::helpers::llm_patch::ProposalBatch,
    // `squadron_id` is the squadron this batch was reasoned about and will be
    // applied to. The advisor runs one pass per squadron, so every row belongs
    // to exactly one.
    squadron_id: &str,
) -> Vec<i64> {
    let ts = Utc::now();
    let expires_at = (ts + chrono::Duration::seconds(ttl_secs)).to_rfc3339();
    let ts = ts.to_rfc3339();
    let sid = current_session_id();
    let mut ids = Vec::new();

    for c in &batch.accepted {
        match sqlx::query(
            "INSERT INTO llm_actions
               (batch_id, session_id, ts, expires_at, model, tier, ghost_mode,
                field, from_value, to_value, clamped, delta_pct, reason, status,
                squadron_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'proposed', ?)"
        )
        .bind(batch_id).bind(sid).bind(&ts).bind(&expires_at).bind(model)
        .bind(tier).bind(ghost_mode)
        .bind(&c.key)
        .bind(c.from.to_string())
        .bind(c.to.to_string())
        .bind(c.clamped)
        .bind(c.delta_pct)
        .bind(&c.reason)
        .bind(squadron_id)
        .execute(pool)
        .await {
            Ok(r) => ids.push(r.last_insert_rowid()),
            Err(e) => error!("❌ DB llm_actions insert failed for {}: {}", c.key, e),
        }
    }

    for r in &batch.rejected {
        if let Err(e) = sqlx::query(
            "INSERT INTO llm_actions
               (batch_id, session_id, ts, expires_at, model, tier, ghost_mode,
                field, from_value, to_value, reason, status, status_detail, status_ts,
                squadron_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, '', 'rejected', ?, ?, ?)"
        )
        .bind(batch_id).bind(sid).bind(&ts).bind(&expires_at).bind(model)
        .bind(tier).bind(ghost_mode)
        .bind(&r.field)
        .bind(r.to.to_string())
        .bind(&r.why)
        .bind(&ts)
        .bind(squadron_id)
        .execute(pool)
        .await {
            error!("❌ DB llm_actions reject-insert failed for {}: {}", r.field, e);
        }
    }

    ids
}

fn llm_action_from_row(r: &sqlx::sqlite::SqliteRow) -> Option<LlmActionRow> {
    Some(LlmActionRow {
        id:            r.try_get("id").ok()?,
        batch_id:      r.try_get("batch_id").ok()?,
        squadron_id:   r.try_get("squadron_id").ok().flatten(),
        session_id:    r.try_get("session_id").ok()?,
        ts:            r.try_get("ts").ok()?,
        expires_at:    r.try_get("expires_at").ok()?,
        model:         r.try_get("model").ok()?,
        tier:          r.try_get("tier").ok()?,
        ghost_mode:    r.try_get::<i64, _>("ghost_mode").ok()? != 0,
        field:         r.try_get("field").ok()?,
        from_value:    r.try_get("from_value").ok()?,
        to_value:      r.try_get("to_value").ok()?,
        clamped:       r.try_get::<i64, _>("clamped").ok()? != 0,
        delta_pct:     r.try_get("delta_pct").ok(),
        reason:        r.try_get("reason").ok()?,
        status:        r.try_get("status").ok()?,
        status_detail: r.try_get("status_detail").ok(),
        status_ts:     r.try_get("status_ts").ok(),
        inverse_patch: r.try_get("inverse_patch").ok(),
        pnl_at_apply:  r.try_get("pnl_at_apply").ok(),
        outcome_score: r.try_get("outcome_score").ok(),
        outcome_detail: r.try_get("outcome_detail").ok(),
    })
}

/// Single action by rowid — the approval endpoints' lookup.
pub async fn fetch_llm_action_by_id(pool: &SqlitePool, id: i64) -> Option<LlmActionRow> {
    match sqlx::query("SELECT * FROM llm_actions WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
    {
        Ok(row) => row.as_ref().and_then(llm_action_from_row),
        Err(e) => { error!("❌ DB fetch_llm_action_by_id({id}) failed: {e}"); None }
    }
}

/// Most recent actions, newest first — feeds the AI Actions view.
pub async fn fetch_llm_actions(pool: &SqlitePool, limit: i64) -> Vec<LlmActionRow> {
    match sqlx::query("SELECT * FROM llm_actions ORDER BY id DESC LIMIT ?")
        .bind(limit)
        .fetch_all(pool)
        .await
    {
        Ok(rows) => rows.iter().filter_map(llm_action_from_row).collect(),
        Err(e) => { error!("❌ DB fetch_llm_actions failed: {}", e); vec![] }
    }
}

/// Actions awaiting a decision (tier-1 approval queue): `proposed` and unexpired.
pub async fn fetch_pending_llm_actions(pool: &SqlitePool) -> Vec<LlmActionRow> {
    let now = Utc::now().to_rfc3339();
    match sqlx::query(
        "SELECT * FROM llm_actions WHERE status = 'proposed' AND expires_at > ? ORDER BY id"
    )
    .bind(&now)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows.iter().filter_map(llm_action_from_row).collect(),
        Err(e) => { error!("❌ DB fetch_pending_llm_actions failed: {}", e); vec![] }
    }
}

/// Advance an action's status (stamps status_ts; optional detail and inverse
/// patch — the inverse is recorded when the change is actually applied).
/// Returns true when a row was updated.
pub async fn update_llm_action_status(
    pool: &SqlitePool,
    id: i64,
    status: &str,
    detail: Option<&str>,
    inverse_patch: Option<&str>,
) -> bool {
    match sqlx::query(
        "UPDATE llm_actions
         SET status = ?, status_detail = ?, status_ts = ?,
             inverse_patch = COALESCE(?, inverse_patch)
         WHERE id = ?"
    )
    .bind(status)
    .bind(detail)
    .bind(Utc::now().to_rfc3339())
    .bind(inverse_patch)
    .bind(id)
    .execute(pool)
    .await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB update_llm_action_status({id}→{status}) failed: {e}"); false }
    }
}

/// Expire stale `proposed` actions (market context has moved on). Returns the
/// number of rows expired. Called before serving the approval queue and at the
/// start of each advisory cycle.
pub async fn expire_stale_llm_actions(pool: &SqlitePool) -> i64 {
    let now = Utc::now().to_rfc3339();
    match sqlx::query(
        "UPDATE llm_actions
         SET status = 'expired', status_detail = 'TTL elapsed before approval', status_ts = ?
         WHERE status = 'proposed' AND expires_at <= ?"
    )
    .bind(&now)
    .bind(&now)
    .execute(pool)
    .await
    {
        Ok(r) => r.rows_affected() as i64,
        Err(e) => { error!("❌ DB expire_stale_llm_actions failed: {}", e); 0 }
    }
}

/// Mark an action applied: stamps status/inverse and the session-P&L baseline
/// used by the autonomy circuit breaker to measure post-apply drawdown.
pub async fn mark_llm_action_applied(
    pool: &SqlitePool,
    id: i64,
    detail: &str,
    inverse_patch: &str,
    pnl_at_apply: f64,
) -> bool {
    match sqlx::query(
        "UPDATE llm_actions
         SET status = 'applied', status_detail = ?, status_ts = ?,
             inverse_patch = ?, pnl_at_apply = ?
         WHERE id = ?"
    )
    .bind(detail)
    .bind(Utc::now().to_rfc3339())
    .bind(inverse_patch)
    .bind(pnl_at_apply)
    .bind(id)
    .execute(pool)
    .await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB mark_llm_action_applied({id}) failed: {e}"); false }
    }
}

/// Number of distinct proposal batches applied since `since` (RFC 3339).
/// Backs the tier-2 rate limit (default: 1 batch per hour).
pub async fn count_llm_batches_applied_since(pool: &SqlitePool, since: &str) -> i64 {
    match sqlx::query(
        "SELECT COUNT(DISTINCT batch_id) AS n FROM llm_actions
         WHERE status = 'applied' AND status_ts >= ?"
    )
    .bind(since)
    .fetch_one(pool)
    .await
    {
        Ok(r) => r.try_get::<i64, _>("n").unwrap_or(0),
        Err(e) => { error!("❌ DB count_llm_batches_applied_since failed: {}", e); 0 }
    }
}

/// All actions still in `applied` status whose apply timestamp is at or after
/// `since` (RFC 3339), newest first — the circuit breaker's revert set.
pub async fn fetch_llm_actions_applied_since(pool: &SqlitePool, since: &str) -> Vec<LlmActionRow> {
    match sqlx::query(
        "SELECT * FROM llm_actions
         WHERE status = 'applied' AND status_ts >= ?
         ORDER BY id DESC"
    )
    .bind(since)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows.iter().filter_map(llm_action_from_row).collect(),
        Err(e) => { error!("❌ DB fetch_llm_actions_applied_since failed: {}", e); vec![] }
    }
}

/// Applied/reverted actions that are due for outcome scoring: they carry a
/// P&L baseline, have no score yet, and their apply/revert happened at or
/// before `before_ts` (the scoring horizon has elapsed).
pub async fn fetch_llm_actions_needing_outcome(pool: &SqlitePool, before_ts: &str) -> Vec<LlmActionRow> {
    match sqlx::query(
        "SELECT * FROM llm_actions
         WHERE status IN ('applied', 'reverted')
           AND pnl_at_apply IS NOT NULL
           AND outcome_score IS NULL
           AND status_ts <= ?
         ORDER BY id"
    )
    .bind(before_ts)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows.iter().filter_map(llm_action_from_row).collect(),
        Err(e) => { error!("❌ DB fetch_llm_actions_needing_outcome failed: {}", e); vec![] }
    }
}

/// Recent actions with a learnable outcome — operator rejections, breaker
/// reverts, and scored applies — newest first. Feeds the few-shot section of
/// the advisor prompt so the model learns from its own track record.
pub async fn fetch_llm_fewshot_examples(pool: &SqlitePool, limit: i64) -> Vec<LlmActionRow> {
    match sqlx::query(
        "SELECT * FROM llm_actions
         WHERE status IN ('rejected', 'reverted')
            OR outcome_score IS NOT NULL
         ORDER BY id DESC LIMIT ?"
    )
    .bind(limit)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows.iter().filter_map(llm_action_from_row).collect(),
        Err(e) => { error!("❌ DB fetch_llm_fewshot_examples failed: {}", e); vec![] }
    }
}

/// Record the measured outcome of an applied action (few-shot corpus, S7).
pub async fn set_llm_action_outcome(
    pool: &SqlitePool,
    id: i64,
    score: f64,
    detail: &str,
) -> bool {
    match sqlx::query("UPDATE llm_actions SET outcome_score = ?, outcome_detail = ? WHERE id = ?")
        .bind(score)
        .bind(detail)
        .bind(id)
        .execute(pool)
        .await
    {
        Ok(r) => r.rows_affected() > 0,
        Err(e) => { error!("❌ DB set_llm_action_outcome failed: {}", e); false }
    }
}


#[cfg(test)]
mod reconcile_tests {
    use super::*;
    use rust_decimal_macros::dec;
    use std::collections::{HashMap, HashSet};

    /// 2026-10-24: a customer's ledger held 93,833 twelve-kilobyte startup
    /// snapshots written every 5 s by the auto-deploy seeder. The prune keeps the
    /// newest per session, so two restarts on one day keep two records, and
    /// nothing else goes.
    #[tokio::test]
    async fn repeated_startup_snapshots_thin_to_one_per_session_and_touch_nothing_else() {
        let pool = memory_pool_for_tests().await;
        let put = |ts: &str, sid: &str, by: &str, name: &str| {
            let (ts, sid, by, name) = (ts.to_string(), sid.to_string(), by.to_string(), name.to_string());
            let pool = pool.clone();
            async move {
                sqlx::query("INSERT INTO config_history (ts, session_id, changed_by, param_name, old_value, new_value) VALUES (?, ?, ?, ?, NULL, '{}')")
                    .bind(ts).bind(sid).bind(by).bind(name).execute(&pool).await.unwrap();
            }
        };
        for sec in 0..12 { put(&format!("2026-10-23T10:00:{sec:02}+00:00"), "session-a", "startup_dynamic", "session_start_snapshot").await; }
        for sec in 0..5  { put(&format!("2026-10-23T11:00:{sec:02}+00:00"), "session-b", "startup_dynamic", "session_start_snapshot").await; }
        put("2026-10-23T11:00:03+00:00", "session-b", "operator", "squadron:btc-open").await;
        put("2026-10-23T11:00:04+00:00", "session-b", "startup_static", "static_config_snapshot").await;
        put("2026-10-23T11:00:05+00:00", "session-b", "startup_dynamic", "full_snapshot").await;

        assert_eq!(prune_startup_snapshots(&pool).await, 15, "eleven of the first session and four of the second go");
        let kept: Vec<(String, String)> = sqlx::query_as::<_, (String, String)>(
            "SELECT session_id, ts FROM config_history WHERE param_name = 'session_start_snapshot' ORDER BY ts")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(kept.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>(),
                   vec!["2026-10-23T10:00:11+00:00", "2026-10-23T11:00:04+00:00"], "the newest of each session survives, both on the same day");
        let others: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM config_history WHERE param_name <> 'session_start_snapshot'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(others, 3, "operator, static and full snapshots are untouched");
        assert_eq!(prune_startup_snapshots(&pool).await, 0, "a thin history is left alone");
    }

    /// A brand-new database must be able to queue a deployment.
    ///
    /// `deployment_queue` gained a `name` column via ALTER, but that ALTER sits
    /// ~170 lines ABOVE the table's own CREATE inside `init_schema`. On a fresh
    /// database the ALTER runs against a table that does not exist yet, fails,
    /// is swallowed by `let _ =`, and then CREATE builds the table without the
    /// column. Every auto-deploy then fails forever with "table
    /// deployment_queue has no column named name", retried every few seconds.
    ///
    /// Asserting the INSERT rather than the column list, because the INSERT is
    /// what actually breaks and it fails the same way whichever mechanism is
    /// meant to supply the column.
    /// Chain-sync must route a live wallet position by the shard that already holds
    /// a row for it, not by string-matching its market title.
    ///
    /// The title guess (`infer_asset_from_title`) only knows bitcoin, ethereum and
    /// solana. On 2026-09-17 a Maker position on "Valencia: Guiomar Maristany vs
    /// Marina Bassols Ribera" matched none of them, routed nowhere, and the purge
    /// read that as "the wallet no longer holds this": it deleted the row and booked
    /// a fabricated exit at the last mark, four times, while $15.14 of real
    /// collateral sat in shares the engine had forgotten. Every row this engine
    /// writes records what the position is, so the ownership question is answerable
    /// exactly and the guess is only a fallback for positions opened elsewhere.
    #[tokio::test]
    async fn a_token_routes_by_the_shard_that_owns_it_whatever_the_title_says() {
        let pool = memory_pool_for_tests().await;
        // `market_class`, `underlying` and `venue` are migration-added columns, and
        // the point of this test is that a REAL sports row routes by ownership, so
        // the row must carry what a real one carries.
        run_migrations(&pool).await;
        pools_map().lock().unwrap().insert("ownertest".into(), pool.clone());

        // A sports position, whose title names no asset at all.
        let tennis = "114286303372136578654707647172517537065594957593718919039773485288226325468599";
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, \
             shares, squadron_id, market_class, underlying) \
             VALUES ('2026-09-17T07:53:06Z','2026-09-17T07:44:13Z','MakerStrategy',?, \
             'Valencia: Guiomar Maristany vs Marina Bassols Ribera','YES','0.47','17.02', \
             'sports-open','sports','sports')"
        )
        .bind(tennis)
        .execute(&pool)
        .await
        .expect("the row inserts");

        assert_eq!(asset_owning_token(tennis).await.as_deref(), Some("ownertest"),
                   "a shard holding the row owns the token, whatever the market is called");

        // A token no shard has a row for: ownership answers None, so the caller
        // falls back to the title guess. That is the position-bought-elsewhere case.
        assert_eq!(asset_owning_token("999999999999999999").await, None,
                   "a token with no row is owned by no shard");

        pools_map().lock().unwrap().remove("ownertest");
    }

    /// A ghost row must never be treated as owning a token.
    ///
    /// Ghost mode simulates against real market data and real token ids, so a
    /// paper position can carry the same `token_id` the wallet genuinely holds.
    /// `purge_stale_open_positions` excludes ghost rows for exactly this reason.
    /// Chain-sync uses the ownership answer to write real chain shares and prices
    /// onto the row it names, so if a ghost row could answer "mine", an operator
    /// evaluating in ghost mode against a funded wallet would watch real chain
    /// data overwrite their simulated ledger.
    #[tokio::test]
    async fn a_ghost_row_is_not_an_owner() {
        let pool = memory_pool_for_tests().await;
        run_migrations(&pool).await;
        pools_map().lock().unwrap().insert("ghosttest".into(), pool.clone());

        let token = "5981679391209254450212162599561647944275928677097438514337583415909";
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, \
             shares, ghost_mode) \
             VALUES ('2026-09-17T07:53:06Z','2026-09-17T07:44:13Z','MakerStrategy',?, \
             'Bitcoin Up or Down - September 17, 7AM ET','YES','0.63','6.18',1)"
        )
        .bind(token)
        .execute(&pool)
        .await
        .expect("the ghost row inserts");

        assert_eq!(asset_owning_token(token).await, None,
                   "a ghost row must not claim ownership: chain data would overwrite a simulated position");

        // The same token as a REAL row is owned, so the filter excludes ghosts
        // rather than breaking ownership altogether.
        sqlx::query("UPDATE open_positions SET ghost_mode = 0 WHERE token_id = ?")
            .bind(token)
            .execute(&pool)
            .await
            .expect("the update applies");
        assert_eq!(asset_owning_token(token).await.as_deref(), Some("ghosttest"),
                   "a real row for the same token is owned");

        pools_map().lock().unwrap().remove("ghosttest");
    }

    /// The chart's session figure must count a settlement booking.
    ///
    /// This is the 2026-09-16/17 failure exactly: trade 45 (a viper exit) moved
    /// the counter to -$0.697 and trade 50 (+$2.16, booked at resolution through
    /// `record_settlement_trade_idempotent`) did not, because that path touches no
    /// counter. The figure sat frozen for fifteen hours and a profitable night
    /// displayed as a loss. Summing the ledger counts whoever wrote the row.
    #[tokio::test]
    async fn a_settlement_booking_reaches_the_session_figure() {
        let pool = memory_pool_for_tests().await;
        run_migrations(&pool).await;
        let scope = crate::state::TradeScope::crypto("btc", "polymarket-intl", "btc");

        // A viper exit, the kind that always counted.
        record_trade_db(&pool, &scope, dec!(0.21), "GboostStrategy", "Bitcoin Up or Down - 5PM ET",
                        "NO", dec!(0.60), dec!(0.52), dec!(6.1), dec!(-0.697),
                        "GBoostPlanBSL: bid=$0.5200", None).await;
        assert_eq!(session_realized_pnl(&pool, false).await, dec!(-0.697));

        // The settlement booking that used to vanish from the figure.
        let booked = record_settlement_trade_idempotent(
            &pool, &scope, "GboostStrategy", "Bitcoin Up or Down - 4AM ET", "YES",
            dec!(0.6299), dec!(1), dec!(6.0952), dec!(2.156), dec!(0.099),
            "Settlement (won — pending redemption)", None,
        ).await;
        assert!(booked, "the settlement row inserts");
        assert_eq!(session_realized_pnl(&pool, false).await, dec!(1.459),
                   "a settlement booking must move the session figure");

        // Ghost rows belong to a simulated session, never to the live one.
        let mut ghost_scope = scope.clone();
        ghost_scope.ghost = true;
        record_trade_db(&pool, &ghost_scope, dec!(0), "MakerStrategy", "Simulated",
                        "YES", dec!(0.50), dec!(0.90), dec!(10), dec!(4.0),
                        "ghost fill", None).await;
        assert_eq!(session_realized_pnl(&pool, false).await, dec!(1.459),
                   "a ghost row must not reach the live figure");
        assert_eq!(session_realized_pnl(&pool, true).await, dec!(4.0),
                   "and the ghost session sees only its own");

        // A different session's rows are not this session's P&L.
        sqlx::query("UPDATE trades SET session_id = 'an-older-session' WHERE pnl = '2.156'")
            .execute(&pool).await.expect("the update applies");
        assert_eq!(session_realized_pnl(&pool, false).await, dec!(-0.697),
                   "only this session counts");
    }

    #[tokio::test]
    async fn a_fresh_database_can_queue_a_deployment() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;

        sqlx::query(
            "INSERT INTO deployment_queue (id, market_id, market_type, raptors, vipers, name) \
             VALUES ('t','0xabc','politics','[]','[]','')"
        )
        .execute(&pool)
        .await
        .expect("a fresh schema must accept a deployment row, name column included");
    }

    /// A database created before the filing columns existed must gain them, and
    /// its legacy rows must be stamped with the shard's venue while keeping
    /// `market_class` / `underlying` NULL rather than guessed.
    #[tokio::test]
    async fn legacy_db_gains_filing_columns_and_backfills_venue() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        // Pre-migration shape: no venue / market_class / underlying.
        sqlx::query(
            "CREATE TABLE trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, strategy TEXT NOT NULL,
                market TEXT NOT NULL, side TEXT NOT NULL, entry_price TEXT NOT NULL,
                exit_price TEXT NOT NULL, shares TEXT NOT NULL, pnl TEXT NOT NULL,
                reason TEXT NOT NULL)"
        ).execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
             VALUES ('2026-08-10T00:00:00Z','FairValueStrategy','BTC $65k','NO','0.33','0.27','8.93','-0.54','SL')"
        ).execute(&pool).await.unwrap();

        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        backfill_venue(&pool, "kalshi").await;

        let row = sqlx::query("SELECT venue, market_class, underlying FROM trades")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(row.try_get::<Option<String>, _>(0).unwrap(), Some("kalshi".to_string()));
        assert_eq!(row.try_get::<Option<String>, _>(1).unwrap(), None, "class must not be guessed");
        assert_eq!(row.try_get::<Option<String>, _>(2).unwrap(), None, "underlying must not be guessed");
    }

    /// A market with no underlying instrument (sports) records NULL, not a
    /// placeholder symbol — the case the old single "asset" field could not express.
    #[tokio::test]
    async fn sports_trade_records_null_underlying() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("us", "polymarket-us", Some("sports".into()), None);
        record_trade_db(&pool, &scope, Decimal::ZERO, "MakerStrategy", "Chiefs vs Bills", "YES",
            dec_of("0.50"), dec_of("0.60"), dec_of("10"), dec_of("1.0"), "TP", None).await;

        let row = sqlx::query("SELECT venue, market_class, underlying FROM trades")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(row.try_get::<Option<String>, _>(0).unwrap(), Some("polymarket-us".to_string()));
        assert_eq!(row.try_get::<Option<String>, _>(1).unwrap(), Some("sports".to_string()));
        assert_eq!(row.try_get::<Option<String>, _>(2).unwrap(), None);
    }

    /// A writer that names its shard by asset on a venue whose shard is the
    /// venue itself (GBoost's shadow lane on Kalshi: scope shard "btc", registry
    /// key "kalshi") still files its trade and entry rows under the pool's
    /// venue, instead of leaving the column NULL until a restart backfills it.
    #[tokio::test]
    async fn a_mismatched_shard_still_takes_the_pools_venue() {
        let path = std::env::temp_dir().join(format!("dradis-venue-fallback-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        init_shard("venue-fallback-shard", path.to_str().unwrap(), "kalshi").await.expect("file shard");
        let pool = pool_for_opt(Some("venue-fallback-shard")).expect("shard registered");
        let scope = TradeScope::new("btc", "", Some("crypto".into()), Some("btc".into()));
        record_trade_db(&pool, &scope, Decimal::ZERO, "GboostStrategy", "BTC hourly", "YES",
            dec_of("0.63"), dec_of("0"), dec_of("6"), dec_of("-3.99"), "Shadow settlement — simulated", None).await;
        record_entry_db(&pool, &scope, "GboostStrategy", "tok-g", "BTC hourly", "YES", dec_of("0.63"), dec_of("6")).await;

        let t: Option<String> = sqlx::query_scalar("SELECT venue FROM trades").fetch_one(&pool).await.unwrap();
        let e: Option<String> = sqlx::query_scalar("SELECT venue FROM entries").fetch_one(&pool).await.unwrap();
        assert_eq!(t.as_deref(), Some("kalshi"), "trade row takes the pool's venue");
        assert_eq!(e.as_deref(), Some("kalshi"), "entry row takes the pool's venue");
        let _ = std::fs::remove_file(&path);
    }

    /// [E124] The reason a viper stashed for its entry lands on the entries row
    /// and is read back on the trade that closes it: by token when the trade
    /// row carries one, by market and side when it does not, and never from a
    /// later entry or another viper's.
    #[tokio::test]
    async fn an_entry_reason_survives_to_the_closed_trade() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "sol");
        crate::helpers::metrics::stash_entry_reason("Script:s", "KXSOL-1#no", "no favorite at 0.984, 282s to close, cushion 25bp");
        record_entry_db(&pool, &scope, "Script:s", "KXSOL-1#no", "SOL up?", "NO", dec_of("0.984"), dec_of("13")).await;
        // The same viper on another market, with nothing stashed: no reason.
        record_entry_db(&pool, &scope, "Script:s", "KXSOL-2#yes", "SOL up later?", "YES", dec_of("0.98"), dec_of("13")).await;
        let stored: Vec<Option<String>> = sqlx::query_scalar("SELECT reason FROM entries ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(stored[0].as_deref(), Some("no favorite at 0.984, 282s to close, cushion 25bp"));
        assert_eq!(stored[1], None, "nothing stashed, nothing invented");
        assert!(crate::helpers::metrics::take_entry_reason("Script:s", "KXSOL-1#no").is_none(), "drained once");

        // A settlement row carries the token.
        sqlx::query("INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, token_id)
                     VALUES (?, 'Script:s', 'SOL up?', 'NO', '0.984', '0', '13', '-12.81', 'Settlement (lost)', 'KXSOL-1#no')")
            .bind(Utc::now().to_rfc3339()).execute(&pool).await.unwrap();
        // A stop exit through record_trade_db carries none: matched by market and side.
        record_trade_db(&pool, &scope, Decimal::ZERO, "Script:s", "SOL up?", "NO", dec_of("0.984"), dec_of("0.64"), dec_of("13"), dec_of("-4.5"), "stop", None).await;
        // Another viper on the same market: its own (absent) entry, not ours.
        record_trade_db(&pool, &scope, Decimal::ZERO, "Script:t", "SOL up?", "NO", dec_of("0.98"), dec_of("1"), dec_of("1"), dec_of("0.02"), "Settlement (won)", None).await;
        let rows = get_recent_trades(&pool, 10).await;
        let by = |s: &str, r: &str| rows.iter().find(|t| t.strategy == s && t.reason == r).unwrap().entry_reason.clone();
        assert_eq!(by("Script:s", "Settlement (lost)").as_deref(), Some("no favorite at 0.984, 282s to close, cushion 25bp"), "by token");
        assert_eq!(by("Script:s", "stop").as_deref(), Some("no favorite at 0.984, 282s to close, cushion 25bp"), "by market and side");
        assert_eq!(by("Script:t", "Settlement (won)"), None, "another viper's trade does not borrow it");
    }

    /// [E124] A viper that leaves a market on a take-profit and re-enters it:
    /// the take-profit row (no token) reads the first entry, the settlement row
    /// (with the token) the second, each the latest entry before its own time.
    #[tokio::test]
    async fn a_re_entered_market_gives_each_exit_its_own_entry() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        crate::helpers::metrics::stash_entry_reason("Script:s", "KXBTC-1#yes", "first: edge 0.03");
        record_entry_db(&pool, &scope, "Script:s", "KXBTC-1#yes", "BTC up?", "YES", dec_of("0.40"), dec_of("5")).await;
        record_trade_db(&pool, &scope, Decimal::ZERO, "Script:s", "BTC up?", "YES", dec_of("0.40"), dec_of("0.50"), dec_of("5"), dec_of("0.50"), "take-profit", None).await;
        crate::helpers::metrics::stash_entry_reason("Script:s", "KXBTC-1#yes", "second: edge 0.02");
        record_entry_db(&pool, &scope, "Script:s", "KXBTC-1#yes", "BTC up?", "YES", dec_of("0.45"), dec_of("5")).await;
        sqlx::query("INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, token_id)
                     VALUES (?, 'Script:s', 'BTC up?', 'YES', '0.45', '1', '5', '2.75', 'Settlement (won)', 'KXBTC-1#yes')")
            .bind(Utc::now().to_rfc3339()).execute(&pool).await.unwrap();
        let rows = get_recent_trades(&pool, 10).await;
        let by = |r: &str| rows.iter().find(|t| t.reason == r).unwrap().entry_reason.clone();
        assert_eq!(by("take-profit").as_deref(), Some("first: edge 0.03"));
        assert_eq!(by("Settlement (won)").as_deref(), Some("second: edge 0.02"));
    }

    /// [E124] The entries migration is idempotent: a database that already has
    /// the column and the index opens again without error and keeps its data.
    #[tokio::test]
    async fn the_entries_reason_migration_runs_twice() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        crate::helpers::metrics::stash_entry_reason("Script:m", "tok-m", "kept");
        record_entry_db(&pool, &scope, "Script:m", "tok-m", "M?", "YES", dec_of("0.5"), dec_of("1")).await;
        init_schema(&pool).await.expect("second init on a migrated database");
        let r: Option<String> = sqlx::query_scalar("SELECT reason FROM entries WHERE token_id = 'tok-m'").fetch_one(&pool).await.unwrap();
        assert_eq!(r.as_deref(), Some("kept"));
        let idx: i64 = sqlx::query_scalar("SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_entries_strategy_token'").fetch_one(&pool).await.unwrap();
        assert_eq!(idx, 1);
    }

    /// An upper-case underlying left by an older GBoost shadow row is folded to
    /// the lower-case convention every other writer uses, so one asset is one
    /// badge in the trade log.
    #[tokio::test]
    async fn migration_folds_underlying_to_lower_case() {
        let pool = mem_pool().await;
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, underlying)
             VALUES ('2026-10-21T23:11:51Z','GboostStrategy','BTC hourly','YES','0.63','0','6','-3.99','Shadow settlement','BTC')"
        ).execute(&pool).await.unwrap();
        run_migrations(&pool).await;
        let u: Option<String> = sqlx::query_scalar("SELECT underlying FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(u.as_deref(), Some("btc"));
    }

    /// Two underlyings sharing one shard stay distinguishable — the Kalshi case
    /// where btc-open and eth-open both write to the `kalshi` database.
    #[tokio::test]
    async fn shared_shard_keeps_underlyings_distinct() {
        let pool = mem_pool().await;
        for u in ["btc", "eth"] {
            let scope = TradeScope::crypto("kalshi", "kalshi", u);
            record_trade_db(&pool, &scope, Decimal::ZERO, "FairValueStrategy", &format!("{u} market"), "NO",
                dec_of("0.33"), dec_of("0.40"), dec_of("5"), dec_of("0.35"), "TP", None).await;
        }
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT underlying FROM trades ORDER BY underlying"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows, vec!["btc".to_string(), "eth".to_string()]);
    }

    /// An in-flight row must file under the same dimensions as the completed
    /// trade it will become. `open_positions` was missed when the filing
    /// columns landed on `trades` / `entries`, so the tradelog showed a
    /// completed row with a venue directly above an open row rendering "—" —
    /// two rows for the same strategy on the same market, filed differently.
    /// Asserted through `get_open_positions` because that reader is exactly
    /// what the API hands the Control Tower.
    #[tokio::test]
    async fn open_position_rows_carry_the_same_filing_columns_as_trades() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        record_open_position_with_status(&pool, &scope, "btc-open", "FairValueStrategy",
            "KXBTCD-XYZ", "BTC above $64k", "YES", dec_of("0.42"), dec_of("10"), false, "pending").await;

        let rows = get_open_positions(&pool).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].venue.as_deref(), Some("kalshi"));
        assert_eq!(rows[0].market_class.as_deref(), Some("crypto"));
        assert_eq!(rows[0].underlying.as_deref(), Some("btc"));
    }

    /// Reconciliation paths (chain adoption, orphan re-hedge) know which
    /// venue's book they are reading but not the market's class or underlying.
    /// They must file the venue — that is the column the tradelog renders as
    /// "—" today — while leaving the other two honestly NULL, never guessed.
    #[tokio::test]
    async fn adoption_writes_file_the_venue_without_guessing_class_or_underlying() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "polymarket-us", None, None);
        record_open_position(&pool, &scope, "us-open", "ChainAdopted",
            "tok-adopted", "tok-adopted", "YES", dec_of("0.61"), dec_of("5"), false).await;

        let rows = get_open_positions(&pool).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].venue.as_deref(), Some("polymarket-us"));
        assert_eq!(rows[0].market_class, None, "class must not be guessed");
        assert_eq!(rows[0].underlying, None, "underlying must not be guessed");
    }

    /// [B74] Releasing one viper's cancelled quote closes its pending row and no
    /// other: another viper's pending quote on the same leg and a confirmed
    /// position stay.
    #[tokio::test]
    async fn releasing_a_quote_closes_only_that_strategys_pending_row() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#yes";
        record_open_position_with_status(&pool, &scope, "btc-open", "MakerStrategy", LEG, "Bitcoin price on Oct 29, 2026?", "YES", dec_of("0.30"), dec_of("26.67"), false, "pending").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", LEG, "Bitcoin price on Oct 29, 2026?", "YES", dec_of("0.28"), dec_of("10"), false, "pending").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "FairValueStrategy", LEG, "Bitcoin price on Oct 29, 2026?", "YES", dec_of("0.31"), dec_of("5"), false, "confirmed").await;

        record_open_position_with_status(&pool, &scope, "eth-open", "MakerStrategy", LEG, "the same daily, another squadron", "YES", dec_of("0.30"), dec_of("8"), false, "pending").await;

        close_pending_open_position_for(&pool, "btc-open", "MakerStrategy", LEG).await;

        let left: Vec<(String, String, String)> = sqlx::query_as("SELECT squadron_id, strategy, status FROM open_positions ORDER BY squadron_id, strategy").fetch_all(&pool).await.unwrap();
        assert_eq!(left, vec![
            ("btc-open".to_string(), "FairValueStrategy".to_string(), "confirmed".to_string()),
            ("btc-open".to_string(), "TimeDecayStrategy".to_string(), "pending".to_string()),
            ("eth-open".to_string(), "MakerStrategy".to_string(), "pending".to_string()),
        ], "another squadron's quote on the same leg is not this squadron's to close");

        // A confirmed row is a position, not a quote: releasing never touches it.
        close_pending_open_position_for(&pool, "btc-open", "FairValueStrategy", LEG).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE strategy = 'FairValueStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
    }

    /// [B74] The fill feed's count and price replace the size and limit the row
    /// was written with at placement; a wallet-sized (adopted) row is not this
    /// engine's fill to resize, and a zero price keeps the limit.
    #[tokio::test]
    async fn a_confirmed_fill_resizes_the_engines_own_row_only() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#yes";
        record_open_position_with_status(&pool, &scope, "btc-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.30"), dec_of("26.67"), false, "pending").await;
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", "adopted#yes", "adopted#yes", "YES", dec_of("0.30"), dec_of("26.67")).await;

        set_open_position_fill(&pool, "btc-open", "MakerStrategy", LEG, dec_of("10"), dec_of("0.29")).await;
        set_open_position_fill(&pool, "politics-open", "ChainAdopted", "adopted#yes", dec_of("1"), dec_of("0.99")).await;

        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT strategy, shares, entry_price FROM open_positions ORDER BY strategy").fetch_all(&pool).await.unwrap();
        assert_eq!(rows[0], ("ChainAdopted".to_string(), "26.67".to_string(), "0.30".to_string()), "a wallet-sized row is left alone");
        assert_eq!(rows[1].0, "MakerStrategy");
        assert_eq!(dec_of(&rows[1].1), dec_of("10"));
        assert_eq!(dec_of(&rows[1].2), dec_of("0.29"));

        set_open_position_fill(&pool, "btc-open", "MakerStrategy", LEG, dec_of("12"), Decimal::ZERO).await;
        let (sh, px): (String, String) = sqlx::query_as("SELECT shares, entry_price FROM open_positions WHERE strategy = 'MakerStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("12"));
        assert_eq!(dec_of(&px), dec_of("0.29"), "no reported price keeps the one on the row");

        // Confirming is squadron-scoped too: another squadron's pending quote
        // on the same leg stays pending.
        record_open_position_with_status(&pool, &scope, "eth-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.30"), dec_of("8"), false, "pending").await;
        confirm_position_status_for(&pool, "btc-open", "MakerStrategy", LEG).await;
        let st: Vec<(String, String)> = sqlx::query_as("SELECT squadron_id, status FROM open_positions WHERE strategy = 'MakerStrategy' ORDER BY squadron_id").fetch_all(&pool).await.unwrap();
        assert_eq!(st, vec![("btc-open".to_string(), "confirmed".to_string()), ("eth-open".to_string(), "pending".to_string())]);
    }


    /// [B76] Two squadrons' sweeps that both saw a holding unclaimed write ONE
    /// row between them, and a holding any row claims is never adopted again.
    #[tokio::test]
    async fn an_unclaimed_holding_is_adopted_once_across_squadrons() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#yes";
        let pools = vec![pool.clone()];
        let (a, b) = tokio::join!(
            adopt_unclaimed_holding_in(&pools, &pool, &scope, "sports-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")),
            adopt_unclaimed_holding_in(&pools, &pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")),
        );
        assert!(a ^ b, "exactly one sweep writes the row");
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
        // A third pass, with the row in place, adopts nothing.
        assert!(!adopt_unclaimed_holding_in(&pools, &pool, &scope, "btc-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.27"), dec_of("116.56")).await);
        // A viper's own row on the leg also claims it.
        const OTHER: &str = "KXBTCD-26OCT2917-T79999.99#yes";
        record_open_position(&pool, &scope, "btc-open", "MakerStrategy", OTHER, "m", "YES", dec_of("0.30"), dec_of("5"), false).await;
        assert!(!adopt_unclaimed_holding_in(&pools, &pool, &scope, "sports-open", "ChainAdopted", OTHER, OTHER, "YES", dec_of("0.30"), dec_of("5")).await);
        // A ghost row claims nothing on the venue.
        const GHOST: &str = "KXETHD-26OCT2917-T2389.99#yes";
        record_open_position_with_status(&pool, &scope, "btc-open", "AnchorStrategy", GHOST, "g", "YES", dec_of("0.40"), dec_of("5"), true, "confirmed").await;
        assert!(adopt_unclaimed_holding_in(&pools, &pool, &scope, "sports-open", "ChainAdopted", GHOST, GHOST, "YES", dec_of("0.40"), dec_of("5")).await);
    }

    /// [B75] An adopted row follows the account: it grows and shrinks with the
    /// holding, contracts a confirmed engine row claims are subtracted at
    /// their own cost, the engine's own row is never moved, a resting quote on
    /// the leg stops the pass, a change within tolerance is not written, and a
    /// remainder of zero books the adopted contracts out and removes the row.
    #[tokio::test]
    async fn an_adopted_row_follows_the_account_holding() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#yes";
        let pools = vec![pool.clone()];
        let now = std::time::Duration::ZERO;
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")).await;

        // 08:33 and 08:55 ET: two more untracked bids fill; the account now holds 116.56.
        let r = follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), now, SweepView::detached()).await.expect("resized");
        assert_eq!((r.before, r.after, r.price), (dec_of("56.16"), dec_of("116.56"), dec_of("0.2745")));
        let (sh, px, ca): (String, String, i64) = sqlx::query_as("SELECT shares, entry_price, chain_adopted FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&sh), dec_of(&px), ca), (dec_of("116.56"), dec_of("0.2745"), 1));

        // Same holding again: nothing to write.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), now, SweepView::detached()).await.is_none());
        assert!(follow_account_holding_in(&pools, LEG, dec_of("116.564"), dec_of("0.2745"), now, SweepView::detached()).await.is_none(), "dust is not a resize");

        // The operator sells part by hand: the row shrinks with the account, a zero price keeps the one on
        // the row, and the 56.56 sh that left are booked off-strategy (no mark here, so at entry, labelled).
        let r = follow_account_holding_in(&pools, LEG, dec_of("60"), Decimal::ZERO, now, SweepView::detached()).await.expect("shrunk");
        assert_eq!((r.after, r.booked), (dec_of("60"), dec_of("56.56")));
        let (sh, px): (String, String) = sqlx::query_as("SELECT shares, entry_price FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&sh), dec_of(&px)), (dec_of("60"), dec_of("0.2745")));
        let booked: (String, String, String) = sqlx::query_as("SELECT shares, exit_price, reason FROM trades ORDER BY id DESC LIMIT 1").fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&booked.0), dec_of(&booked.1)), (dec_of("56.56"), dec_of("0.2745")));
        assert!(booked.2.contains("exit price unknown"), "{}", booked.2);

        // Maker rests a 10-contract bid on the leg [B74]: a pending engine row. Nothing is known
        // about how much of it traded, so the pass stops, whatever the account says.
        record_open_position_with_status(&pool, &scope, "btc-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.31"), dec_of("10"), false, "pending").await;
        assert!(follow_account_holding_in(&pools, LEG, dec_of("60"), dec_of("0.28"), now, SweepView::detached()).await.is_none(), "a resting quote is not a fill to subtract");
        assert!(follow_account_holding_in(&pools, LEG, dec_of("70"), dec_of("0.28"), now, SweepView::detached()).await.is_none());
        let sh: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE strategy = 'ChainAdopted'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("60"));

        // The bid fills: the row is confirmed at 10 @ 0.31 and the account holds 70. The adopted row stays at 60.
        set_open_position_fill(&pool, "btc-open", "MakerStrategy", LEG, dec_of("10"), dec_of("0.31")).await;
        confirm_position_status_for(&pool, "btc-open", "MakerStrategy", LEG).await;
        assert!(follow_account_holding_in(&pools, LEG, dec_of("70"), dec_of("0.28"), now, SweepView::detached()).await.is_none());
        // The account grows to 80 with no new engine fill: the adopted row takes the extra 10 at the
        // remainder's own cost, (80 × 0.28 − 10 × 0.31) / 70, not the blended average; the viper's row does not move.
        let r = follow_account_holding_in(&pools, LEG, dec_of("80"), dec_of("0.28"), now, SweepView::detached()).await.expect("resized");
        assert_eq!((r.strategy.as_str(), r.after), ("ChainAdopted", dec_of("70")));
        assert_eq!(r.price.round_dp(4), dec_of("0.2757"));
        let maker: (String, String) = sqlx::query_as("SELECT shares, entry_price FROM open_positions WHERE strategy = 'MakerStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&maker.0), dec_of(&maker.1)), (dec_of("10"), dec_of("0.31")), "the engine's own row is never resized from a wallet reading");

        // The operator sells 10 of the adopted 70 by hand: the account reports 70 at a new average, the
        // 10 that left are booked at the ROW's price and the surviving 60 keep it (the lot's cost is conserved;
        // re-pricing the survivors from the post-sale average would move cost between booking and row).
        sqlx::query("UPDATE open_positions SET current_price = '0.30' WHERE strategy = 'ChainAdopted'").execute(&pool).await.unwrap();
        let r = follow_account_holding_in(&pools, LEG, dec_of("70"), dec_of("0.279"), now, SweepView::detached()).await.expect("shrunk");
        assert_eq!((r.before, r.after, r.booked), (dec_of("70"), dec_of("60"), dec_of("10")));
        assert_eq!(r.price.round_dp(4), dec_of("0.2757"), "a shrink keeps the row's price");
        let booked: (String, String, String) = sqlx::query_as("SELECT shares, entry_price, exit_price FROM trades ORDER BY id DESC LIMIT 1").fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&booked.0), dec_of(&booked.1).round_dp(4), dec_of(&booked.2)), (dec_of("10"), dec_of("0.2757"), dec_of("0.30")));

        // The operator sells the rest; the account holds the Maker's 10 and the token stays live, so the
        // purge cannot see it. The adopted row is booked out at its last mark and removed.
        let r = follow_account_holding_in(&pools, LEG, dec_of("10"), dec_of("0.31"), now, SweepView::detached()).await.expect("closed");
        assert_eq!((r.before, r.after), (dec_of("60"), Decimal::ZERO));
        let left: Vec<(String,)> = sqlx::query_as("SELECT strategy FROM open_positions WHERE token_id = ?").bind(LEG).fetch_all(&pool).await.unwrap();
        assert_eq!(left, vec![("MakerStrategy".to_string(),)]);
        let booked: (String, String, String, String) = sqlx::query_as("SELECT strategy, shares, exit_price, reason FROM trades ORDER BY id DESC LIMIT 1").fetch_one(&pool).await.unwrap();
        assert_eq!((booked.0.as_str(), dec_of(&booked.1), dec_of(&booked.2)), ("ChainAdopted", dec_of("60"), dec_of("0.30")));
        assert!(booked.3.contains("left the account"), "{}", booked.3);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 3, "one booking per shrink, one for the close");

        // [B77] Nothing wallet-sized is left and the account comes to hold 25 against the Maker's 10: the 15
        // above the engine's claim are adopted at their own cost ((25 × 0.31 − 10 × 0.31) / 15); the Maker's
        // own row is still never touched.
        let btc = SweepView { squadron_id: "btc-open", guards: Some(vec![("MakerStrategy".to_string(), dec_of("10"))]), order_working: false };
        assert!(follow_account_holding_in(&pools, LEG, dec_of("25"), dec_of("0.31"), now, SweepView::detached()).await.is_none(), "a caller with no guard view never adopts above a claim");
        let r = follow_account_holding_in(&pools, LEG, dec_of("25"), dec_of("0.31"), now, btc).await.expect("adopted above the claim");
        assert_eq!((r.strategy.as_str(), r.before, r.after, r.price), ("ChainAdopted", Decimal::ZERO, dec_of("15"), dec_of("0.31")));
        let maker: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE strategy = 'MakerStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&maker), dec_of("10"));
    }

    /// [B77] Contracts the account holds above a viper's own confirmed claim, with
    /// no wallet-sized row on the leg, are adopted: once the excess has stood for
    /// the grace, once across concurrent sweeps, filed with the viper's squadron at
    /// the excess's own cost, with the viper's row never moved. An unconfirmed row
    /// or an order still working on the leg holds the adoption off, a token with no
    /// engine row is not this helper's business, and the adopted row then follows
    /// the account like any other.
    #[tokio::test]
    async fn contracts_above_a_vipers_claim_are_adopted_once() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT3015-T77499.99#yes";
        let pools = vec![pool.clone()];
        let now = std::time::Duration::ZERO;
        let grace = std::time::Duration::from_secs(60);
        let btc = || SweepView { squadron_id: "btc-open", guards: Some(vec![("MakerStrategy".to_string(), dec_of("10"))]), order_working: false };
        // No row at all on the leg: the orphan arm adopts, not this helper.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, SweepView { squadron_id: "btc-open", guards: Some(vec![]), order_working: false }).await.is_none());
        record_open_position_with_status(&pool, &scope, "btc-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.31"), dec_of("10"), false, "pending").await;
        // The Maker's row is still pending (its quote rests): the filled count is not known here.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, btc()).await.is_none());
        confirm_position_status_for(&pool, "btc-open", "MakerStrategy", LEG).await;
        // An order of this engine's still working on the leg holds everything off.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, SweepView { squadron_id: "btc-open", guards: Some(vec![("MakerStrategy".to_string(), dec_of("10"))]), order_working: true }).await.is_none());
        // Within tolerance of the claim, and a claim that fits the account exactly: nothing.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("10.004"), dec_of("0.31"), now, btc()).await.is_none());
        assert!(follow_account_holding_in(&pools, LEG, dec_of("10"), dec_of("0.31"), now, btc()).await.is_none());
        // Above the claim, but not yet for the grace: nothing this pass.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), grace, btc()).await.is_none());
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "the Maker's row alone, so far");
        // [B79] The caller's guards disagree with its rows (15 guarded, 10 on the row): a fill the ledger
        // never got, so nothing on the leg is reconciled and the excess is not adopted.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, SweepView { squadron_id: "btc-open", guards: Some(vec![("MakerStrategy".to_string(), dec_of("15"))]), order_working: false }).await.is_none());
        // No usable average from the account: the excess waits rather than taking a price of zero.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), Decimal::ZERO, now, btc()).await.is_none());
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "still the Maker's row alone");
        // Two sweeps that both find the excess due write ONE row between them.
        let (a, b) = tokio::join!(
            follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, btc()),
            follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, btc()),
        );
        assert!(a.is_none() || b.is_none(), "exactly one sweep adopts");
        let r = a.or(b).expect("one adoption");
        // (30 × 0.29 − 10 × 0.31) / 20 = 0.28: the excess at its own cost, not the account's blend.
        assert_eq!((r.squadron_id.as_str(), r.strategy.as_str(), r.before, r.after, r.price), ("btc-open", "ChainAdopted", Decimal::ZERO, dec_of("20"), dec_of("0.28")));
        let rows: Vec<(String, String, String, i64, i64)> = sqlx::query_as(
            "SELECT strategy, shares, entry_price, engine_attributed, chain_adopted FROM open_positions WHERE token_id = ? ORDER BY strategy"
        ).bind(LEG).fetch_all(&pool).await.unwrap();
        assert_eq!(rows, vec![
            ("ChainAdopted".to_string(), "20".to_string(), "0.28".to_string(), 0, 1),
            ("MakerStrategy".to_string(), "10".to_string(), "0.31".to_string(), 1, 0),
        ]);
        // Same holding again: nothing. Then the adopted row follows the account as any adopted row does.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.29"), now, btc()).await.is_none());
        let r = follow_account_holding_in(&pools, LEG, dec_of("35"), dec_of("0.29"), now, btc()).await.expect("resized");
        assert_eq!((r.strategy.as_str(), r.before, r.after), ("ChainAdopted", dec_of("20"), dec_of("25")));
        let maker: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE strategy = 'MakerStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&maker), dec_of("10"), "the engine's own row is never resized from a wallet reading");
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "an adoption books nothing");
        // A row with no guard (another strategy's lot carried across a restart) is not a gap: it only
        // adds to the engine's claim. Account 45 = Maker 10 + Anchor 5 + 30 above the claim.
        record_open_position(&pool, &scope, "btc-open", "AnchorStrategy", LEG, "m", "YES", dec_of("0.40"), dec_of("5"), false).await;
        let r = follow_account_holding_in(&pools, LEG, dec_of("45"), dec_of("0.29"), now, btc()).await.expect("rows above guards block nothing");
        assert_eq!((r.strategy.as_str(), r.before, r.after), ("ChainAdopted", dec_of("25"), dec_of("30")));
    }

    /// [B79] A guard above its rows holds the leg off for every caller until the
    /// rows catch up; a viper's row the owners arm wrote wallet-sized counts as
    /// its row, and a partial-exit shrink reaches that row too [B78].
    #[tokio::test]
    async fn a_guard_above_its_rows_holds_the_leg_off_for_every_sweep() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT3017-T78499.99#yes";
        let pools = vec![pool.clone()];
        let now = std::time::Duration::ZERO;
        let maker = |g: &str| SweepView { squadron_id: "btc-open", guards: Some(vec![("MakerStrategy".to_string(), dec_of(g))]), order_working: false };
        // Another squadron's adopted row on the leg, which the B75 path would otherwise follow.
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.30"), dec_of("20")).await;
        // btc-open guards 10 for the Maker with no Maker row: a fill the ledger never got.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.30"), now, maker("10")).await.is_none());
        assert!(guard_gap_standing(LEG));
        // The gap stands process-wide: a sweep with no view of those guards writes nothing either.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("30"), dec_of("0.30"), now, SweepView::detached()).await.is_none());
        // Another squadron whose guards agree with its rows clears only ITS entry: btc-open's gap stands.
        record_open_position(&pool, &scope, "sports-open", "AnchorStrategy", LEG, "m", "YES", dec_of("0.40"), dec_of("5"), false).await;
        let sports = SweepView { squadron_id: "sports-open", guards: Some(vec![("AnchorStrategy".to_string(), dec_of("5"))]), order_working: false };
        assert!(follow_account_holding_in(&pools, LEG, dec_of("35"), dec_of("0.30"), now, sports.clone()).await.is_none());
        assert!(guard_gap_standing(LEG), "a second squadron's clean check does not clear the first's gap");
        // A squadron with a guard map but no guard on the leg clears only its own (absent) entry, and never adopts.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("35"), dec_of("0.30"), now, SweepView { squadron_id: "politics-open", guards: Some(vec![]), order_working: false }).await.is_none());
        assert!(guard_gap_standing(LEG));
        let sh: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE strategy = 'ChainAdopted'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("20"), "nothing resized while the gap stands");
        // The Maker's row arrives (as the owners arm would write it, or the entry recorded late): the gap clears,
        // and the detached sweep follows the adopted row again: 35 held − (10 Maker + 5 Anchor) = 20, no change.
        record_open_position(&pool, &scope, "btc-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.31"), dec_of("10"), false).await;
        assert!(follow_account_holding_in(&pools, LEG, dec_of("35"), dec_of("0.30"), now, maker("10")).await.is_none());
        assert!(!guard_gap_standing(LEG), "the owner's rows caught up");
        let r = follow_account_holding_in(&pools, LEG, dec_of("40"), dec_of("0.30"), now, SweepView::detached()).await.expect("the leg is reconciled again");
        assert_eq!((r.strategy.as_str(), r.before, r.after), ("ChainAdopted", dec_of("20"), dec_of("25")));
        // [B78] A partial exit shrinks the viper's own row, engine-attributed or wallet-sized, never an adopted one.
        shrink_engine_position(&pool, "btc-open", "MakerStrategy", LEG, dec_of("6"), dec_of("0.1")).await;
        let (sh, fee): (String, String) = sqlx::query_as("SELECT shares, entry_fee FROM open_positions WHERE strategy = 'MakerStrategy'").fetch_one(&pool).await.unwrap();
        assert_eq!((dec_of(&sh), dec_of(&fee)), (dec_of("6"), dec_of("0.1")));
        const LEG2: &str = "KXBTCD-26OCT3017-T78499.99#no";
        record_adopted_position(&pool, &scope, "btc-open", "MakerStrategy", LEG2, LEG2, "NO", dec_of("0.70"), dec_of("10")).await;
        // The owners-arm row counts as the Maker's row: guard 10 against it is no gap.
        assert!(follow_account_holding_in(&pools, LEG2, dec_of("10"), dec_of("0.70"), now, maker("10")).await.is_none());
        assert!(!guard_gap_standing(LEG2));
        shrink_engine_position(&pool, "btc-open", "MakerStrategy", LEG2, dec_of("4"), Decimal::ZERO).await;
        let sh: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE token_id = ?").bind(LEG2).fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("4"), "a wallet-sized row under the viper's name shrinks too");
        shrink_engine_position(&pool, "politics-open", "ChainAdopted", LEG, dec_of("1"), Decimal::ZERO).await;
        let sh: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE strategy = 'ChainAdopted'").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("25"), "an adopted row is never touched by a shrink");
    }

    /// [B75] Engine rows that claim more than the account holds (Kalshi nets a
    /// viper's NO fill against the YES leg while the viper's YES row stands) are
    /// unanswerable from a wallet total: the adopted row is left, never booked out.
    #[tokio::test]
    async fn an_overclaimed_leg_leaves_the_adopted_row_alone() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#net";
        let pools = vec![pool.clone()];
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.28"), dec_of("5")).await;
        record_open_position(&pool, &scope, "btc-open", "MakerStrategy", LEG, "m", "YES", dec_of("0.31"), dec_of("10"), false).await;
        confirm_position_status_for(&pool, "btc-open", "MakerStrategy", LEG).await;
        // The account nets to 5 YES after Maker's NO fills: the engine rows claim 10 of 5.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("5"), dec_of("0.28"), std::time::Duration::ZERO, SweepView::detached()).await.is_none());
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT strategy, shares FROM open_positions WHERE token_id = ? ORDER BY strategy").bind(LEG).fetch_all(&pool).await.unwrap();
        assert_eq!(rows, vec![("ChainAdopted".to_string(), "5".to_string()), ("MakerStrategy".to_string(), "10".to_string())]);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "nothing is booked from a reading that cannot be attributed");
    }

    /// [B75] The pure sighting rule: a target is due once it has stood for the
    /// grace, a different target restarts the clock, and a sighting older than
    /// the stale bound does not lend its clock to a new change.
    #[test]
    fn a_target_is_due_after_the_grace_and_a_stale_sighting_restarts() {
        let grace = std::time::Duration::from_secs(60);
        let stale = std::time::Duration::from_secs(90);
        let t0 = std::time::Instant::now();
        let (due, s1) = sighting_due(None, t0, dec_of("116.56"), grace, stale);
        assert!(!due); assert_eq!(s1.since, t0);
        let t1 = t0 + std::time::Duration::from_secs(30);
        let (due, s2) = sighting_due(Some(s1), t1, dec_of("116.56"), grace, stale);
        assert!(!due); assert_eq!(s2.since, t0);
        let t2 = t0 + grace;
        let (due, _) = sighting_due(Some(s2), t2, dec_of("116.56"), grace, stale);
        assert!(due);
        // A different target restarts.
        let (due, s3) = sighting_due(Some(s2), t2, dec_of("60"), grace, stale);
        assert!(!due); assert_eq!(s3.since, t2);
        // A sighting last seen longer than the stale bound ago restarts even for the same target.
        let t3 = t2 + stale + std::time::Duration::from_secs(1);
        let (due, s4) = sighting_due(Some(s3), t3, dec_of("60"), grace, stale);
        assert!(!due); assert_eq!(s4.since, t3);
    }

    /// [B75] A changed holding is written only once it has persisted for the
    /// grace: the first sighting inside a viper's write gap changes nothing.
    #[tokio::test]
    async fn a_changed_holding_follows_only_after_the_grace() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#grace";
        let pools = vec![pool.clone()];
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")).await;
        let grace = std::time::Duration::from_secs(60);
        assert!(follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), grace, SweepView::detached()).await.is_none());
        assert!(follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), grace, SweepView::detached()).await.is_none());
        let sh: String = sqlx::query_scalar("SELECT shares FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&sh), dec_of("56.16"), "a sighting younger than the grace writes nothing");
        // A holding that went back to the row's size forgets the sighting.
        assert!(follow_account_holding_in(&pools, LEG, dec_of("56.16"), dec_of("0.2849"), grace, SweepView::detached()).await.is_none());
        // With the grace elapsed (zero here) the same target is written.
        let r = follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), std::time::Duration::ZERO, SweepView::detached()).await.expect("resized");
        assert_eq!(r.after, dec_of("116.56"));
    }

    /// [B76] Rows a past race already duplicated collapse to the oldest when
    /// the sweep next follows the holding; a second wallet-sized row under a
    /// viper's name is not a duplicate and blocks the resize instead.
    #[tokio::test]
    async fn duplicate_adopted_rows_collapse_to_the_oldest() {
        let pool = mem_pool().await;
        let scope = TradeScope::new("", "kalshi", None, None);
        const LEG: &str = "KXBTCD-26OCT2917-T80499.99#dup";
        let pools = vec![pool.clone()];
        let now = std::time::Duration::ZERO;
        // The pre-fix insert keyed on (token, strategy, squadron), so two squadrons could each write one.
        record_adopted_position(&pool, &scope, "sports-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")).await;
        record_adopted_position(&pool, &scope, "politics-open", "ChainAdopted", LEG, LEG, "YES", dec_of("0.2849"), dec_of("56.16")).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "the old insert wrote both");

        let r = follow_account_holding_in(&pools, LEG, dec_of("116.56"), dec_of("0.2745"), now, SweepView::detached()).await.expect("collapsed and resized");
        assert_eq!(r.squadron_id, "sports-open", "the oldest row survives");
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT squadron_id, shares FROM open_positions WHERE token_id = ?").bind(LEG).fetch_all(&pool).await.unwrap();
        assert_eq!(rows, vec![("sports-open".to_string(), "116.56".to_string())]);

        // A wallet-sized row under a viper's name beside it is ambiguous: nothing is resized, nothing deleted.
        record_adopted_position(&pool, &scope, "btc-open", "MakerStrategy", LEG, LEG, "YES", dec_of("0.30"), dec_of("5")).await;
        assert!(follow_account_holding_in(&pools, LEG, dec_of("200"), dec_of("0.29"), now, SweepView::detached()).await.is_none());
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(LEG).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2);
    }

    /// A database created before the filing columns reached `open_positions`
    /// must gain them and have its surviving open rows stamped with the shard's
    /// venue — same contract `legacy_db_gains_filing_columns_and_backfills_venue`
    /// pins for `trades`. Open rows outlive deploys (they are deleted on exit,
    /// not superseded), so a legacy row really can still be alive when the
    /// migrated build first reads it.
    #[tokio::test]
    async fn legacy_open_positions_gain_filing_columns_and_backfill_venue() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        // Pre-migration shape: no venue / market_class / underlying.
        sqlx::query(
            "CREATE TABLE open_positions (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, session_id TEXT NOT NULL,
                strategy TEXT NOT NULL, token_id TEXT NOT NULL, market TEXT NOT NULL,
                side TEXT NOT NULL, entry_price TEXT NOT NULL, shares TEXT NOT NULL,
                ghost_mode INTEGER NOT NULL DEFAULT 0, chain_adopted INTEGER NOT NULL DEFAULT 0)"
        ).execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares)
             VALUES ('2026-08-09T00:00:00Z','s1','MakerStrategy','tok-legacy','BTC hourly','YES','0.40','12')"
        ).execute(&pool).await.unwrap();

        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        backfill_venue(&pool, "polymarket-intl").await;

        let rows = get_open_positions(&pool).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].venue.as_deref(), Some("polymarket-intl"));
        assert_eq!(rows[0].market_class, None, "class must not be guessed");
        assert_eq!(rows[0].underlying, None, "underlying must not be guessed");
    }

    /// The sports ledger's two read paths against a real schema. Pending results
    /// come back oldest game first, skip markets already resolved (a 0.5 tie or
    /// [E63] A restart must not hand the ledger a fresh daily allowance: the
    /// day's spend is recorded, and the day's opening quota is kept as first
    /// written so a later write cannot overwrite it with a lower reading.
    #[tokio::test]
    async fn sports_ledger_budget_survives_a_restart() {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();

        assert_eq!(sports_ledger_budget(&pool, "2026-09-20").await, None, "no spend recorded yet");

        record_sports_ledger_budget(&pool, "2026-09-20", Some(99_900), 3, "2026-09-20T13:00:00+00:00").await;
        assert_eq!(sports_ledger_budget(&pool, "2026-09-20").await, Some((Some(99_900), 3)));

        // A second call the same day: spend accumulates, the opening quota stays
        // put. Were it overwritten, every restart would reset the day's budget to
        // whatever the quota happened to read at that moment.
        record_sports_ledger_budget(&pool, "2026-09-20", Some(99_000), 9, "2026-09-20T14:00:00+00:00").await;
        assert_eq!(sports_ledger_budget(&pool, "2026-09-20").await, Some((Some(99_900), 9)));

        // A quota that GREW must raise the day's opening reading. This is the
        // plan upgrade of 2026-09-18: the day opened on a nearly exhausted free
        // tier, so the allowance was ~0. Keeping the first reading forever would
        // hold the ledger at zero spend until 00:00 UTC with no way out from the
        // engine, which is worse than the double-spend the persistence prevents.
        record_sports_ledger_budget(&pool, "2026-09-20", Some(100_000), 9, "2026-09-20T15:00:00+00:00").await;
        assert_eq!(sports_ledger_budget(&pool, "2026-09-20").await, Some((Some(100_000), 9)));

        // A different day is a clean slate.
        assert_eq!(sports_ledger_budget(&pool, "2026-09-21").await, None);
    }

    /// [E63] A snapshot is recorded whole or not at all. A half-written pass
    /// would show a book consensus for some outcomes of a game and not others,
    /// and nothing downstream could tell that from a game that genuinely had
    /// fewer books quoting it.
    #[tokio::test]
    async fn a_failed_book_insert_rolls_back_the_whole_snapshot() {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();

        let book = |key: &str, odds: f64| SportsLedgerBookRow {
            ts: "2026-09-20T13:00:00+00:00".into(), odds_at: None,
            league: "nfl".into(), sport_key: "americanfootball_nfl".into(),
            odds_event_id: "e1".into(), condition_id: "0xabc".into(), token_id: "tok-a".into(),
            outcome_label: "Texans".into(), book_key: key.into(),
            decimal_odds: odds, raw_implied: 1.0 / odds, overround: 1.045, book_last_update: None,
        };
        // Force a failure on the third row, after two good ones have been
        // inserted. Any mid-batch error does the same thing; SQLITE_BUSY from a
        // concurrent writer on this shard is the one that will actually happen,
        // since the engine trades against the same database while a pass runs.
        sqlx::query(
            "CREATE TRIGGER fail_on_broken BEFORE INSERT ON sports_line_books
             WHEN NEW.book_key = 'broken' BEGIN SELECT RAISE(ABORT, 'forced'); END"
        ).execute(&pool).await.unwrap();

        let written = record_sports_ledger_book_rows(&pool, &[
            book("draftkings", 1.74),
            book("fanduel", 1.72),
            book("broken", 1.90),
        ]).await;

        assert_eq!(written, 0, "a failed batch reports nothing written");
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sports_line_books").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "the two good rows must not survive the failure");

        // The same batch without the row that trips the trigger lands whole.
        let written = record_sports_ledger_book_rows(&pool, &[book("draftkings", 1.74), book("fanduel", 1.72)]).await;
        assert_eq!(written, 2);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sports_line_books").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2);
    }

    /// [E63] The raw per-book quotes behind a snapshot are recorded, and a
    /// repeated pass cannot double-write the same book's quote.
    #[tokio::test]
    async fn sports_ledger_book_rows_record_once_per_book_and_snapshot() {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();

        let book = |key: &str, odds: f64| SportsLedgerBookRow {
            ts: "2026-09-20T13:00:00+00:00".into(),
            odds_at: Some("2026-09-20T13:00:02+00:00".into()),
            league: "nfl".into(), sport_key: "americanfootball_nfl".into(),
            odds_event_id: "e1".into(), condition_id: "0xabc".into(), token_id: "tok-a".into(),
            outcome_label: "Texans".into(), book_key: key.into(),
            decimal_odds: odds, raw_implied: 1.0 / odds, overround: 1.045,
            book_last_update: Some("2026-09-20T12:59:00+00:00".into()),
        };
        record_sports_ledger_book_rows(&pool, &[book("draftkings", 1.74), book("fanduel", 1.72)]).await;
        // The same pass recorded again: the primary key absorbs it.
        record_sports_ledger_book_rows(&pool, &[book("draftkings", 1.74)]).await;

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM sports_line_books").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "one row per book per outcome per snapshot");

        let (odds, raw, over): (f64, f64, f64) = sqlx::query_as(
            "SELECT decimal_odds, raw_implied, overround FROM sports_line_books WHERE book_key = 'fanduel'"
        ).fetch_one(&pool).await.unwrap();
        assert!((odds - 1.72).abs() < 1e-12);
        assert!((raw - 1.0 / 1.72).abs() < 1e-12, "raw implied is kept before the vig is removed");
        // What the raw parts are for: the de-vig can be redone from them.
        assert!((raw / over - 0.5563).abs() < 1e-3, "proportional de-vig re-derives from the stored parts");
    }

    /// cancellation included) and games outside the look-back window; the last
    /// snapshot per sport is what a restarted ledger seeds from so it does not
    /// buy a snapshot it already has.
    #[tokio::test]
    async fn sports_ledger_pending_results_and_last_snapshots() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        init_schema(&pool).await.unwrap();
        let row = |ts: &str, sport: &str, cid: &str, token: &str, commence: &str| SportsLedgerRow {
            ts: ts.into(), league: "x".into(), sport_key: sport.into(), odds_event_id: format!("e-{cid}"),
            pm_slug: cid.into(), condition_id: cid.into(), token_id: token.into(), outcome_label: token.into(),
            odds_outcome: token.into(), commence: commence.into(), secs_to_start: 0, consensus: Some(0.5),
            num_books: 3, dispersion: Some(0.01), max_book_age_secs: Some(10), pm_bid: Some(0.49), pm_ask: Some(0.5),
            pm_bid_size: Some(10.0), pm_ask_size: Some(10.0), credits_remaining: Some(250),
            odds_at: Some(ts.into()), pm_at: Some(ts.into()), overround: Some(1.05), raw_consensus: Some(0.525),
        };
        record_sports_ledger_rows(&pool, &[
            row("2026-09-11T20:00:00+00:00", "baseball_mlb", "c-late", "late-a", "2026-09-11T19:00:00+00:00"),
            row("2026-09-11T21:02:43+00:00", "baseball_mlb", "c-late", "late-a", "2026-09-11T19:00:00+00:00"),
            row("2026-09-11T21:02:34+00:00", "americanfootball_ncaaf", "c-early", "early-a", "2026-09-11T15:00:00+00:00"),
            row("2026-09-11T21:02:34+00:00", "americanfootball_ncaaf", "c-tie", "tie-a", "2026-09-11T16:00:00+00:00"),
            row("2026-08-01T12:00:00+00:00", "baseball_mlb", "c-ancient", "ancient-a", "2026-08-01T12:00:00+00:00"),
            row("2026-09-11T21:02:43+00:00", "baseball_mlb", "c-future", "future-a", "2026-09-12T23:00:00+00:00"),
        ]).await;
        record_sports_line_result(&pool, "c-tie", "tie-a", "tie-a", 0.5).await;

        let pending = sports_ledger_pending_results(&pool, "2026-08-28T00:00:00+00:00", "2026-09-11T20:00:00+00:00").await;
        let cids: Vec<&str> = pending.iter().map(|(c, _, _)| c.as_str()).collect();
        assert_eq!(cids, ["c-early", "c-late"], "oldest first; resolved, too-old and not-yet-started games excluded");

        let mut last = sports_ledger_last_snapshots(&pool).await;
        last.sort();
        assert_eq!(last, [
            ("americanfootball_ncaaf".to_string(), "2026-09-11T21:02:34+00:00".to_string()),
            ("baseball_mlb".to_string(), "2026-09-11T21:02:43+00:00".to_string()),
        ]);
    }

    /// Recorded P&L must be net of fees, with the gross figure recoverable.
    ///
    /// Reproduces the 2026-08-10 Kalshi round trip that exposed the gap: YES
    /// @ $0.36 → $0.28 on 8.19 contracts, $0.1318 entry fee + $0.1154 exit fee.
    /// Booked gross it reads −$0.6552; the collateral actually moved −$0.9024.
    #[tokio::test]
    async fn recorded_pnl_is_net_of_fees() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let shares = dec_of("8.19");
        let fees = dec_of("0.1318") + dec_of("0.1154");
        let gross = (dec_of("0.28") - dec_of("0.36")) * shares;
        record_trade_db(&pool, &scope, fees, "FairValueStrategy", "BTC $63.9k", "YES",
            dec_of("0.36"), dec_of("0.28"), shares, gross - fees, "CatastrophicSL", None).await;

        let row = sqlx::query("SELECT pnl, fees FROM trades").fetch_one(&pool).await.unwrap();
        let pnl: Decimal = row.try_get::<String, _>(0).unwrap().parse().unwrap();
        let booked_fees: Decimal = row.try_get::<String, _>(1).unwrap().parse().unwrap();

        assert_eq!(booked_fees, fees);
        assert_eq!(pnl, dec_of("-0.9024"), "net P&L must match the real collateral move");
        assert_eq!(pnl + booked_fees, gross, "gross must be recoverable from pnl + fees");
        assert!(pnl < gross, "fees must make the loss larger, never smaller");
    }

    /// A position that leaves via settlement must still owe its entry fee.
    ///
    /// Reproduces 2026-08-13 trade 356: FairValue bought 3.04 shares at $0.75
    /// and the market settled in the money. Collateral moved 65.573144 →
    /// 63.253244 → 66.293244, i.e. −$2.3199 out (2.28 notional + $0.0399 taker
    /// fee) and exactly +$3.0400 back — settlement pays $1.00/share and charges
    /// nothing. True profit +$0.7201. It booked +$0.7585, because the
    /// settlement path had no way to see the entry fee.
    #[tokio::test]
    async fn settlement_booking_is_net_of_the_entry_fee() {
        let pool = mem_pool().await;
        let shares = dec_of("3.04");
        let entry = dec_of("0.75");
        let entry_fee = dec_of("0.0399"); // 0.07 · p · (1−p) · shares
        let gross = (Decimal::ONE - entry) * shares;

        record_open_position(&pool, &TradeScope::shard_only("test"), "test-squadron", "FairValueStrategy", "tok-356",
            "Bitcoin Up or Down - August 13, 2PM ET", "YES", entry, shares, false).await;
        set_open_position_entry_fee(&pool, "tok-356", entry_fee).await;

        let stored: Option<String> = sqlx::query_scalar(
            "SELECT entry_fee FROM open_positions WHERE token_id = ?"
        ).bind("tok-356").fetch_one(&pool).await.unwrap();
        let stored: Decimal = stored.expect("entry_fee stored").parse().unwrap();
        assert_eq!(stored, entry_fee);

        // What the settlement path books once it can read the fee back.
        let pnl = gross - stored;
        assert_eq!(pnl, dec_of("0.7201"), "must match the real collateral move");
        assert!(pnl < gross, "the entry leg was not free");
        assert_eq!(gross - pnl, entry_fee, "gross must stay recoverable");
    }

    /// The stored entry fee is denominated in dollars for a specific fill size,
    /// so a chain-sync share correction has to carry it along. Trade 356 filled
    /// 3.04 of the 3.6363 shares requested; leaving the fee unscaled would
    /// describe a fill that never happened.
    /// [B54] A pending row may claim the wallet only when it is alone on a token.
    ///
    /// Preferring the chain size for a pending row is deliberate: its share count
    /// is untrustworthy and a redeemable holding proves a fill happened. But when
    /// a second viper holds the token, the pending row books the whole wallet at
    /// ITS price, and `market_has_settlement_trade` then dedups the true owner's
    /// booking away on matching quantity. Maker is the realistic case: it rests
    /// pending for up to 600s with no orphan guard.
    #[tokio::test]
    async fn a_pending_row_counts_its_company_before_claiming_the_wallet() {
        let pool = mem_pool().await;
        // Helm holds the token through its own fill.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "HelmStrategy", "tok-b54",
            "BTC up or down", "YES", dec_of("0.0210"), dec_of("190.476"), false, "confirmed",
        ).await;
        let alone: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-b54' AND ghost_mode = 0"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(alone, 1, "one row: a pending row here would be the only claimant");

        // Maker rests a quote on the same token.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "MakerStrategy", "tok-b54",
            "BTC up or down", "YES", dec_of("0.42"), dec_of("7"), false, "pending",
        ).await;
        let shared: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-b54' AND ghost_mode = 0"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(shared, 2, "two rows: the pending row must book its own size, not the wallet");

        // Ghost rows are excluded from the count, so a simulated position cannot
        // stop a real pending row from settling normally.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "GboostStrategy", "tok-b54",
            "BTC up or down", "YES", dec_of("0.50"), dec_of("3"), true, "pending",
        ).await;
        let still_two: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-b54' AND ghost_mode = 0"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(still_two, 2, "a ghost row is not company");
    }

    /// [B56] The attribution stamp cannot be acquired by an adoption.
    ///
    /// `engine_attributed` is only worth something if it cannot be forged, and
    /// every caller of `record_open_position` was stamping it — including the US
    /// and Kalshi dashboard paths that adopt a venue-reported WALLET size. Such a
    /// row would then be allowed to override a later wallet read, which is
    /// backwards for a row that IS a wallet read.
    #[tokio::test]
    async fn an_adopted_position_does_not_carry_the_attribution_stamp() {
        let pool = mem_pool().await;
        record_adopted_position(
            &pool, &TradeScope::shard_only("test"), "sq-1", "MakerStrategy", "tok-b56",
            "Chiefs vs Bills", "YES", dec_of("0.55"), dec_of("18"),
        ).await;
        let (flag, status): (i64, String) = sqlx::query_as(
            "SELECT engine_attributed, status FROM open_positions WHERE token_id = 'tok-b56'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(flag, 0, "a venue-reported holding is not an engine fill");
        assert_eq!(status, "confirmed", "an adopted holding is already filled");

        // The engine path on the same shape still stamps it, so the two are
        // genuinely distinguished rather than both being 0.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "MakerStrategy", "tok-b56-filled",
            "Chiefs vs Bills", "YES", dec_of("0.55"), dec_of("18"), false, "pending",
        ).await;
        let filled: i64 = sqlx::query_scalar(
            "SELECT engine_attributed FROM open_positions WHERE token_id = 'tok-b56-filled'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(filled, 1, "an engine fill keeps its stamp");

        // And an adopted row cannot be promoted by the attribution writer, which
        // is scoped to engine rows.
        set_open_position_attribution(
            &pool, "MakerStrategy", "tok-b56", dec_of("999"), dec_of("0"), dec_of("1"),
        ).await;
        let (after, sh): (i64, String) = sqlx::query_as(
            "SELECT engine_attributed, shares FROM open_positions WHERE token_id = 'tok-b56'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(after, 0, "the stamp cannot be acquired after the fact");
        assert_eq!(sh.parse::<Decimal>().unwrap(), dec_of("18"), "and the row is untouched");
    }

    /// A wallet total is not a position: the rest may be someone else's.
    ///
    /// [B55] The maker quote-pull path can only read a wallet balance when its
    /// order has left the book, and it adopted the whole figure as its own fill.
    /// If another viper held part of it, that claimed their shares — and an exit
    /// sells the adopted size.
    #[tokio::test]
    async fn shares_held_by_other_strategies_are_not_claimable() {
        let pool = mem_pool().await;
        // Helm filled 190.476 of this token through its own order.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "HelmStrategy", "tok-shared-b55",
            "BTC up or down", "YES", dec_of("0.0210"), dec_of("190.476"), false, "pending",
        ).await;
        set_open_position_attribution(
            &pool, "HelmStrategy", "tok-shared-b55", dec_of("190.476"), dec_of("0"), dec_of("0.27"),
        ).await;

        // Maker, pulling a quote on the same token, must not count Helm's shares.
        let others = shares_not_this_vipers(&pool, "tok-shared-b55", "MakerStrategy").await;
        assert_eq!(others, dec_of("190.476"), "Helm's fill belongs to Helm");

        // And Helm must not count its own against itself.
        let own = shares_not_this_vipers(&pool, "tok-shared-b55", "HelmStrategy").await;
        assert_eq!(own, Decimal::ZERO, "a strategy does not exclude itself from its own fill");

        // A ghost row holds no real shares, so it cannot reserve any.
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "GboostStrategy", "tok-shared-b55",
            "BTC up or down", "YES", dec_of("0.50"), dec_of("50"), true, "pending",
        ).await;
        let after_ghost = shares_not_this_vipers(&pool, "tok-shared-b55", "MakerStrategy").await;
        assert_eq!(after_ghost, dec_of("190.476"), "a ghost row reserves nothing");
    }

    /// [B53] Restart rehydration caps at the attributed size, and only caps.
    ///
    /// The lookup searches every shard because the reconciliation path does not
    /// know which asset owns a token. `None` is the honest answer for a position
    /// adopted from chain, which has no engine fill to report.
    #[tokio::test]
    async fn the_attributed_lookup_reports_only_engine_fills() {
        let pool = mem_pool().await;
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "HelmStrategy", "tok-b53",
            "BTC up or down", "YES", dec_of("0.0210"), dec_of("190.476"), false, "pending",
        ).await;
        set_open_position_attribution(
            &pool, "HelmStrategy", "tok-b53", dec_of("190.476"), dec_of("69.751"), dec_of("0.27"),
        ).await;
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT shares, baseline_shares FROM open_positions
              WHERE strategy = 'HelmStrategy' AND token_id = 'tok-b53' AND engine_attributed = 1"
        ).fetch_optional(&pool).await.unwrap();
        let (sh, base) = row.expect("an engine row must be found");
        assert_eq!(sh.parse::<Decimal>().unwrap(), dec_of("190.476"));
        assert_eq!(base.unwrap().parse::<Decimal>().unwrap(), dec_of("69.751"));

        // A chain-adopted row must report nothing, so rehydration falls back to
        // the wallet — which is the case that function exists for.
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, engine_attributed)
             VALUES ('2026-10-04T00:00:00Z','s1','MakerStrategy','tok-b53-adopted','BTC hourly','YES','0.40','9', 0)"
        ).execute(&pool).await.unwrap();
        let adopted: Option<(String,)> = sqlx::query_as(
            "SELECT shares FROM open_positions
              WHERE strategy = 'MakerStrategy' AND token_id = 'tok-b53-adopted' AND engine_attributed = 1"
        ).fetch_optional(&pool).await.unwrap();
        assert!(adopted.is_none(), "an adopted row has no engine attribution to report");
    }

    /// An engine row carries the attributed fill, not the requested size.
    ///
    /// This is the foundation the whole [B49] fix stands on. Before it, the row
    /// held `params.shares` (the REQUESTED size) and `sync_position_balance`
    /// corrected only the in-memory position, so the engine's own answer never
    /// reached the database and every chain-derived path overwrote it with a
    /// wallet total.
    #[tokio::test]
    async fn an_engine_row_records_the_attributed_fill_and_its_baseline() {
        let pool = mem_pool().await;
        let requested = dec_of("190.476");
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "HelmStrategy", "tok-attr",
            "BTC up or down", "YES", dec_of("0.0210"), requested, false, "pending",
        ).await;

        // The engine stamp must be set by the insert, because no corrector sets it.
        let flag: i64 = sqlx::query_scalar(
            "SELECT engine_attributed FROM open_positions WHERE token_id = 'tok-attr'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(flag, 1, "an engine-written row must be marked as such");

        // A FAK that over-fills: 190.476 requested, 191.2 actually attributed.
        // Capping settlement at the row would have UNDER-booked this before the
        // attributed size was persisted.
        set_open_position_attribution(&pool, "HelmStrategy", "tok-attr", dec_of("191.2"), dec_of("0"), dec_of("0.28")).await;
        let (sh, base): (String, Option<String>) = sqlx::query_as(
            "SELECT shares, baseline_shares FROM open_positions WHERE token_id = 'tok-attr'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(sh.parse::<Decimal>().unwrap(), dec_of("191.2"), "the over-fill must reach the row");
        assert_eq!(base.unwrap().parse::<Decimal>().unwrap(), Decimal::ZERO);

        // And the wallet holding that predated the entry is kept, so a stray
        // balance is diagnosable rather than merely visible.
        set_open_position_attribution(&pool, "HelmStrategy", "tok-attr", dec_of("190.476"), dec_of("69.751"), dec_of("0.27")).await;
        let base2: Option<String> = sqlx::query_scalar(
            "SELECT baseline_shares FROM open_positions WHERE token_id = 'tok-attr'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(base2.unwrap().parse::<Decimal>().unwrap(), dec_of("69.751"));

        // The fee travels with the share count. `entry_fee` is a dollar figure
        // for a specific fill size, so a partial FAK that leaves `shares` at the
        // filled amount while `entry_fee` still describes the requested amount
        // over-charges the position in every later P&L calculation. Before the
        // attributed size reached the row, the chain corrector happened to rescale
        // the fee on its way past; now it sees agreement and never runs.
        set_open_position_attribution(&pool, "HelmStrategy", "tok-attr", dec_of("114"), dec_of("0"), dec_of("0.162")).await;
        let (sh3, fee3): (String, Option<String>) = sqlx::query_as(
            "SELECT shares, entry_fee FROM open_positions WHERE token_id = 'tok-attr'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(sh3.parse::<Decimal>().unwrap(), dec_of("114"), "the partial fill must reach the row");
        assert_eq!(
            fee3.unwrap().parse::<Decimal>().unwrap(), dec_of("0.162"),
            "the fee must describe the shares actually held, not the shares requested",
        );
    }

    /// The attribution write is scoped, and refuses rows it does not own.
    ///
    /// Every chain-derived writer is scoped by `token_id` alone, while two vipers
    /// can hold the same token independently — that is the core position-keying
    /// invariant. A write that ignored the strategy would be the same class of bug
    /// this fix exists to close.
    #[tokio::test]
    async fn the_attribution_write_is_scoped_to_one_strategy_and_engine_rows() {
        let pool = mem_pool().await;
        record_open_position_with_status(
            &pool, &TradeScope::shard_only("test"), "sq-1", "MakerStrategy", "tok-shared",
            "BTC hourly", "YES", dec_of("0.40"), dec_of("10"), false, "pending",
        ).await;
        // A second viper on the SAME token, which must be untouched.
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, engine_attributed)
             VALUES ('2026-10-04T00:00:00Z','s1','TimeDecayStrategy','tok-shared','BTC hourly','YES','0.42','7', 1)"
        ).execute(&pool).await.unwrap();

        set_open_position_attribution(&pool, "MakerStrategy", "tok-shared", dec_of("12"), dec_of("0"), dec_of("0.1")).await;

        let maker: String = sqlx::query_scalar(
            "SELECT shares FROM open_positions WHERE token_id='tok-shared' AND strategy='MakerStrategy'"
        ).fetch_one(&pool).await.unwrap();
        let decay: String = sqlx::query_scalar(
            "SELECT shares FROM open_positions WHERE token_id='tok-shared' AND strategy='TimeDecayStrategy'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(maker.parse::<Decimal>().unwrap(), dec_of("12"));
        assert_eq!(decay.parse::<Decimal>().unwrap(), dec_of("7"), "the other viper's row must not move");

        // A chain-adopted row (engine_attributed = 0) is not an engine fill, so
        // the attribution write must not claim it.
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, engine_attributed)
             VALUES ('2026-10-04T00:00:00Z','s1','HelmStrategy','tok-adopted','BTC hourly','YES','0.30','5', 0)"
        ).execute(&pool).await.unwrap();
        set_open_position_attribution(&pool, "HelmStrategy", "tok-adopted", dec_of("99"), dec_of("0"), dec_of("0.5")).await;
        let adopted: String = sqlx::query_scalar(
            "SELECT shares FROM open_positions WHERE token_id='tok-adopted'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(adopted.parse::<Decimal>().unwrap(), dec_of("5"), "an adopted row is not engine-attributed");
    }

    #[tokio::test]
    async fn entry_fee_follows_a_chain_sync_share_correction() {
        let pool = mem_pool().await;
        let requested = dec_of("3.6363636363636363636363636364");
        let filled = dec_of("3.04");
        let fee_at_request = dec_of("0.07") * dec_of("0.75") * dec_of("0.25") * requested;

        record_open_position(&pool, &TradeScope::shard_only("test"), "test-squadron", "FairValueStrategy", "tok-sync", "mkt", "YES",
            dec_of("0.75"), requested, false).await;
        set_open_position_entry_fee(&pool, "tok-sync", fee_at_request).await;

        update_position_from_chain(&pool, "FairValueStrategy", "tok-sync", filled, Decimal::ZERO, None).await;

        let (shares, fee): (String, Option<String>) = sqlx::query_as(
            "SELECT shares, entry_fee FROM open_positions WHERE token_id = ?"
        ).bind("tok-sync").fetch_one(&pool).await.unwrap();
        assert_eq!(shares.parse::<Decimal>().unwrap(), filled);

        let fee: f64 = fee.expect("entry_fee retained").parse().unwrap();
        let expected = 0.07 * 0.75 * 0.25 * 3.04;
        assert!((fee - expected).abs() < 1e-6,
            "fee should rescale to the filled size: got {fee}, expected {expected}");
    }

    /// 2026-09-13 08:37:28 ET: the drift corrector saw "DB says 7.1428 shares,
    /// chain says 0.0028" after GBoost's $0.59 ask was lifted, wrote the dust
    /// over the row and scaled the $0.12495 entry fee to nothing. The sweep
    /// then had a 0.0028-share row and no cost to book. A write below the
    /// order minimum is the sold transition: the sold size and its fee must
    /// survive it, and a later zero write (the dust settling) must not replace
    /// the preserved size with the dust.
    #[tokio::test]
    async fn a_lift_that_leaves_dust_preserves_the_sold_size_and_its_fee() {
        let pool = mem_pool().await;
        let sold = dec_of("7.142858");
        let fee = dec_of("0.12495");
        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "GboostStrategy", "tok-dust", "mkt", "NO",
            dec_of("0.4899"), sold, false).await;
        set_open_position_entry_fee(&pool, "tok-dust", fee).await;

        update_position_from_chain(&pool, "GboostStrategy", "tok-dust", dec_of("0.0028"), dec_of("0.4899"), None).await;

        let (shares, settled, fee_now): (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT shares, settled_shares, entry_fee FROM open_positions WHERE token_id = 'tok-dust'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(shares.parse::<Decimal>().unwrap(), dec_of("0.0028"), "the row reflects the wallet");
        assert_eq!(settled.as_deref().map(|s| s.parse::<Decimal>().unwrap()), Some(sold), "the sold size is preserved");
        let fee_now: f64 = fee_now.expect("fee retained").parse().unwrap();
        assert!((fee_now - 0.12495).abs() < 1e-9, "the fee stays whole for the booking: {fee_now}");

        // The dust later settles to nothing: still 7.142858, not 0.0028.
        update_position_from_chain(&pool, "GboostStrategy", "tok-dust", Decimal::ZERO, Decimal::ZERO, None).await;
        let settled: Option<String> = sqlx::query_scalar(
            "SELECT settled_shares FROM open_positions WHERE token_id = 'tok-dust'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(settled.as_deref().map(|s| s.parse::<Decimal>().unwrap()), Some(sold));

        // A correction that leaves a sale-sized position still scales the fee,
        // as trade 356's partial fill needs.
        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "GboostStrategy", "tok-partial", "mkt", "NO",
            dec_of("0.50"), dec_of("10"), false).await;
        set_open_position_entry_fee(&pool, "tok-partial", dec_of("0.20")).await;
        update_position_from_chain(&pool, "GboostStrategy", "tok-partial", dec_of("5"), Decimal::ZERO, None).await;
        let (settled, fee_now): (Option<String>, Option<String>) = sqlx::query_as(
            "SELECT settled_shares, entry_fee FROM open_positions WHERE token_id = 'tok-partial'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(settled, None, "a sale-sized remainder is not a settled transition");
        assert!((fee_now.unwrap().parse::<f64>().unwrap() - 0.10).abs() < 1e-9);
    }

    /// A remainder sold by hand is a real sale, even right after a partial exit.
    ///
    /// A stop that sells 3.00 of 5.06 leaves 2.06, below the venue's 5-share
    /// minimum, which FairValue holds rather than sells. If the operator sells
    /// it by hand minutes later, the sweep must book it. A first version of the
    /// dust tolerance (1.0 share) would have read |3.00 - 2.06| = 0.94 as exit
    /// dust and dropped the sale from the ledger.
    #[tokio::test]
    async fn a_hand_sold_remainder_after_a_partial_exit_is_still_booked() {
        let pool = mem_pool().await;
        let (tok, mkt) = ("tok-remainder", "Bitcoin Up or Down - October 7, 2PM ET");
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, session_id, fees, ghost)
             VALUES (?, 'FairValueStrategy', ?, 'YES', '0.70', '0.61', '3.00', '-0.30',
                     'FairValueSL: partial', ?, '0.05', 0)"
        )
        .bind(Utc::now().to_rfc3339()).bind(mkt).bind(current_session_id())
        .execute(&pool).await.unwrap();
        insert_open(&pool, "FairValueStrategy", tok, mkt, "YES", "0.70", "2.06", Some("0.64"), "confirmed").await;

        assert!(!recent_exit_covers(&pool, "FairValueStrategy", mkt, "YES", dec_of("2.06")).await,
            "2.06 held after a 3.00 exit is a position, not dust");
        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let booked: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(booked, 1, "the hand sale of the remainder must be booked");
    }

    /// The tolerance covers exactly the floor-to-two-decimals residue.
    #[tokio::test]
    async fn exit_dust_is_under_a_hundredth_of_a_share_above_the_sale() {
        let pool = mem_pool().await;
        let mkt = "Bitcoin Up or Down - October 7, 3PM ET";
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, session_id, fees, ghost)
             VALUES (?, 'FairValueStrategy', ?, 'NO', '0.73', '0.61', '5.06', '-0.76', 'FairValueSL', ?, '0.15', 0)"
        )
        .bind(Utc::now().to_rfc3339()).bind(mkt).bind(current_session_id())
        .execute(&pool).await.unwrap();
        let covers = |q: &'static str| { let pool = pool.clone(); async move {
            recent_exit_covers(&pool, "FairValueStrategy", mkt, "NO", dec_of(q)).await } };
        assert!(covers("5.0684").await, "the 2026-10-06 ghost: 0.0084 above the sale");
        assert!(covers("5.06").await, "an exact match");
        assert!(!covers("5.07").await, "0.01 above is no longer floor residue");
        assert!(!covers("5.05").await, "a ghost is never SMALLER than the sale");
        assert!(!covers("4.06").await, "a separate smaller position");
        // Other strategies and sides never cover.
        assert!(!recent_exit_covers(&pool, "GboostStrategy", mkt, "NO", dec_of("5.0684")).await);
        assert!(!recent_exit_covers(&pool, "FairValueStrategy", mkt, "YES", dec_of("5.0684")).await);
    }

    /// The sweep waits on a freshly confirmed row instead of booking it.
    #[test]
    fn a_confirmed_row_is_protected_only_inside_the_grace() {
        use std::time::{Duration, Instant};
        let grace = Duration::from_secs(CONFIRMED_ROW_SWEEP_GRACE_SECS);
        let at = Instant::now();
        assert!(confirmed_row_protected(Some(at), at, grace), "the moment it is confirmed");
        assert!(confirmed_row_protected(Some(at), at + Duration::from_secs(300), grace),
            "a full cleanup pass later, still inside the grace");
        assert!(!confirmed_row_protected(Some(at), at + grace + Duration::from_secs(1), grace),
            "after the grace a genuine outside sale must still be booked");
        assert!(!confirmed_row_protected(None, at, grace), "a row nobody confirmed recently is not protected");
    }

    /// An immediate fill the Data API has not indexed yet.
    ///
    /// The fill is confirmed from the CLOB balance; if the next sweep runs before
    /// the Data API lists the token, the row would be booked as "closed
    /// off-strategy" at the mark and the shares dropped from management. The row
    /// must survive the pass and nothing may be booked. (The market name is the
    /// 2026-09-17 tennis match for realism only; that incident's cause was title
    /// routing, not this race.)
    #[tokio::test]
    async fn a_fresh_fill_the_indexer_has_not_seen_is_not_booked_as_sold() {
        let pool = mem_pool().await;
        let tok = "tok-fresh-fill-0917-unique";
        record_open_position(&pool, &TradeScope::shard_only("test"), "sports-open", "MakerStrategy", tok,
            "Valencia: Guiomar Maristany vs Marina Bassols Ribera", "YES", dec_of("0.47"), dec_of("17.02"), false).await;
        sqlx::query("UPDATE open_positions SET current_price = '0.56' WHERE token_id = ?")
            .bind(tok).execute(&pool).await.unwrap();

        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;

        let booked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(booked, 0, "a fill the indexer has not seen is not a sale");
        let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?")
            .bind(tok).fetch_one(&pool).await.unwrap();
        assert_eq!(kept, 1, "and the position stays under management");
    }

    /// A resting quote confirmed later is protected too.
    ///
    /// Maker's row is written when the quote is placed and confirmed only when
    /// it fills, possibly hours later, so the row's own timestamp says nothing
    /// about how fresh the fill is. The confirmation is what counts.
    #[tokio::test]
    async fn a_resting_quote_confirmed_late_is_protected_from_its_confirmation() {
        let pool = mem_pool().await;
        let tok = "tok-late-confirm-unique";
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price)
             VALUES ('2026-10-07T08:00:00+00:00', 's1', 'MakerStrategy', ?, 'Some event', 'YES', '0.31', '25', 0, 0, 'pending', '0.35')"
        ).bind(tok).execute(&pool).await.unwrap();
        confirm_position_status(&pool, "MakerStrategy", tok).await;

        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;

        let booked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(booked, 0, "hours-old quote, seconds-old fill: still a fresh fill");
    }

    /// Without a recent confirmation, a vanished confirmed row is still booked.
    ///
    /// The guard must not swallow genuine outside sales: those are exactly
    /// what the off-strategy booking exists to record.
    #[tokio::test]
    async fn an_old_confirmed_row_that_vanished_is_still_booked() {
        let pool = mem_pool().await;
        insert_open(&pool, "MakerStrategy", "tok-old-confirmed-unique", "Some event", "YES",
                    "0.31", "25", Some("0.35"), "confirmed").await;
        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let booked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(booked, 1, "an outside sale of an established position is still recorded");
    }

    /// Chain-sync may not re-adopt a token inside the grace window after an exit.
    #[test]
    fn adoption_waits_out_the_grace_window_after_an_exit() {
        use std::time::{Duration, Instant};
        let grace = Duration::from_secs(CHAIN_ADOPT_EXIT_GRACE_SECS);
        let exited = Instant::now();
        assert!(!adoption_allowed(Some(exited), exited, grace), "the moment of the exit");
        assert!(!adoption_allowed(Some(exited), exited + Duration::from_secs(5), grace),
            "five seconds later, which is when 2026-10-06 re-adopted");
        assert!(!adoption_allowed(Some(exited), exited + grace - Duration::from_secs(1), grace));
        assert!(adoption_allowed(Some(exited), exited + grace + Duration::from_secs(1), grace),
            "after the window a real orphan must still be adopted");
        assert!(adoption_allowed(None, exited, grace), "a token never exited adopts normally");
    }

    /// `close_open_position` writes the tombstone. Every sale path funnels
    /// through it (verified by review across intl, US, Kalshi and the API).
    #[tokio::test]
    async fn the_exit_funnel_leaves_a_tombstone() {
        let pool = mem_pool().await;
        let tok = "tok-tombstone-unique-7f3a";
        assert!(recently_exited_at(tok).is_none());
        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "FairValueStrategy", tok,
            "mkt", "NO", dec_of("0.73"), dec_of("5.06"), false).await;
        close_open_position(&pool, "FairValueStrategy", tok).await;
        assert!(recently_exited_at(tok).is_some(), "close_open_position must record the exit");
        assert!(!adoption_allowed(recently_exited_at(tok), std::time::Instant::now(),
            std::time::Duration::from_secs(CHAIN_ADOPT_EXIT_GRACE_SECS)),
            "and that exit must block re-adoption");
    }

    /// 2026-10-06 9AM ET, replayed: a position the engine had already sold and
    /// booked was re-adopted from a lagging Data API and booked a second time.
    ///
    /// The stop sold 5.06 of 5.0684 shares at $0.61 and recorded trade 155.
    /// Five seconds later chain-sync still saw 5.0684 shares (indexer lag), found
    /// no row, and re-adopted it. The drift corrector then read the true balance
    /// of 0.0084 and preserved 5.0684 as the size to book, and the sweep booked
    /// that at a two-minute-stale Gamma mark of $0.725 as trade 156. The dedup
    /// guard missed it because the 0.0084 dust exceeds its 0.001 tolerance.
    ///
    /// One position, two exits. Here the phantom was −$0.025 only because the
    /// stale mark sat near the entry; on a 190-share position it is dollars.
    #[tokio::test]
    async fn a_position_already_booked_is_not_booked_again_after_re_adoption() {
        let pool = mem_pool().await;
        let (tok, mkt) = ("tok-oct6", "Bitcoin Up or Down - October 6, 9AM ET");
        sqlx::query(
            "INSERT INTO entries (ts, strategy, token_id, market, side, entry_price, shares, session_id)
             VALUES (?, 'FairValueStrategy', ?, ?, 'NO', '0.7299', '5.0684', ?)"
        )
        .bind(Utc::now().to_rfc3339()).bind(tok).bind(mkt).bind(current_session_id())
        .execute(&pool).await.unwrap();
        // The stop's own booking, trade 155.
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, session_id, fees, ghost)
             VALUES (?, 'FairValueStrategy', ?, 'NO', '0.73', '0.61', '5.06', '-0.7613',
                     'FairValueSL: bid=$0.6100, loss=-16.43%', ?, '0.1541', 0)"
        )
        .bind(Utc::now().to_rfc3339()).bind(mkt).bind(current_session_id())
        .execute(&pool).await.unwrap();

        // Re-adoption from the lagging Data API, then the drift corrector.
        assert!(adopt_chain_position(&pool, tok, mkt, "NO", dec_of("0.7299"), dec_of("5.0684"), Some(dec_of("0.62")), None).await);
        update_position_from_chain(&pool, "ChainAdopted", tok, dec_of("0.0084"), dec_of("0.7299"), None).await;
        sqlx::query("UPDATE open_positions SET current_price = '0.725' WHERE token_id = ?")
            .bind(tok).execute(&pool).await.unwrap();

        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;

        let phantoms: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM trades WHERE reason LIKE 'ChainReconcile%'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(phantoms, 0, "the sale was already booked as trade 155; booking it again invents a trade");
        let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(total, 1, "exactly the one real exit");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?")
            .bind(tok).fetch_one(&pool).await.unwrap();
        assert_eq!(left, 0, "the re-adopted ghost row must still be cleared, just not booked");
    }

    async fn rows_on(pool: &SqlitePool, tok: &str) -> Vec<(String, String, i64, String)> {
        sqlx::query_as("SELECT strategy, shares, engine_attributed, COALESCE(status, 'confirmed') FROM open_positions WHERE token_id = ? ORDER BY strategy").bind(tok).fetch_all(pool).await.unwrap()
    }
    #[cfg(feature = "intl_clob")]
    async fn engine_row(pool: &SqlitePool, tok: &str, shares: &str, status: &str) {
        record_open_position_with_status(pool, &TradeScope::shard_only("intl"), "btc-open", "MakerStrategy", tok, "M", "YES", dec_of("0.40"), dec_of(shares), false, status).await;
    }
    fn is(strategy: &str, shares: &str, engine: i64, status: &str) -> (String, String, i64, String) { (strategy.into(), shares.into(), engine, status.into()) }

    #[test]
    fn each_viper_is_credited_with_its_own_orders() {
        let h = |s: &str, n: &str, pending| EngineHolding { squadron_id: "sq".into(), strategy: s.into(), entry_price: dec_of("0.4"), shares: dec_of(n), pending };
        let b = |s: &str, n: &str| crate::venues::ownership::Bought { squadron: "sq".into(), strategy: s.into(), price: dec_of("0.3"), shares: dec_of(n) };
        let got = merge_holdings(vec![h("Maker", "20", true), h("Helm", "10", false), h("Anchor", "9", true)], vec![b("Helm", "12"), b("Maker", "7"), b("Late", "5")]);
        assert_eq!(got, [h("Helm", "10", false), h("Maker", "7", true), EngineHolding { entry_price: dec_of("0.3"), ..h("Late", "5", false) }]);
    }

    /// [B186] Shares no order of the engine's bought are the operator's.
    #[tokio::test]
    async fn a_hand_bought_holding_is_listed_but_no_vipers() {
        let pool = mem_pool().await;
        assert!(adopt_chain_position(&pool, "hand", "M", "YES", dec_of("0.40"), dec_of("25"), None, None).await);
        assert_eq!(rows_on(&pool, "hand").await, [is("ChainAdopted", "25", 0, "confirmed")]);
        assert_eq!(engine_rows_in(&pool, "hand").await.unwrap(), []);
    }

    #[cfg(feature = "intl_clob")]
    #[tokio::test]
    async fn a_holding_our_orders_bought_comes_back_at_that_size_and_price() {
        let pool = mem_pool().await;
        let h = EngineHolding { squadron_id: "btc-open".into(), strategy: "MakerStrategy".into(), entry_price: dec_of("0.40"), shares: dec_of("6"), pending: false };
        assert!(adopt_chain_position(&pool, "part", "M", "YES", dec_of("0.45"), dec_of("31"), None, Some(&h)).await);
        let got = engine_rows_in(&pool, "part").await.unwrap().remove(0);
        assert_eq!((got.strategy.as_str(), got.shares, got.entry_price), ("MakerStrategy", dec_of("6"), dec_of("0.40")));
        let s = sync_rows_with_wallet(&pool, "part", dec_of("31"), dec_of("0.45"), Some(dec_of("0.5")), dec_of("0.001")).await.unwrap();
        assert_eq!((s.corrected, s.unclaimed), (0, dec_of("25")));
        assert_eq!(rows_on(&pool, "part").await, [is("MakerStrategy", "6", 1, "confirmed")]);
    }

    /// The operator holds 20, the Maker buys 10: neither row takes the wallet's 30.
    #[cfg(feature = "intl_clob")]
    #[tokio::test]
    async fn a_wallet_reading_gives_no_viper_the_operators_shares() {
        let pool = mem_pool().await;
        adopt_chain_position(&pool, "both", "M", "YES", dec_of("0.40"), dec_of("20"), None, None).await;
        engine_row(&pool, "both", "10", "confirmed").await;
        let sync = |w: &'static str| sync_rows_with_wallet(&pool, "both", dec_of(w), dec_of("0.41"), Some(dec_of("0.5")), dec_of("0.001"));
        assert_eq!(sync("30").await.unwrap(), WalletSync::default());
        assert_eq!(rows_on(&pool, "both").await, [is("ChainAdopted", "20", 0, "confirmed"), is("MakerStrategy", "10", 1, "confirmed")]);
        // The operator sells 8 of theirs, then the rest.
        assert_eq!(sync("22").await.unwrap().corrected, 1);
        assert_eq!(rows_on(&pool, "both").await[0].1, "12");
        sync("10").await.unwrap();
        assert_eq!(rows_on(&pool, "both").await, [is("MakerStrategy", "10", 1, "confirmed")]);
    }

    /// Hand-held shares are no evidence that a quote filled, nor its size.
    #[cfg(feature = "intl_clob")]
    #[tokio::test]
    async fn a_wallet_reading_does_not_confirm_or_resize_a_resting_quote() {
        let pool = mem_pool().await;
        engine_row(&pool, "quote", "10", "pending").await;
        for w in ["5", "10", "20"] {
            sync_rows_with_wallet(&pool, "quote", dec_of(w), dec_of("0.41"), Some(dec_of("0.5")), dec_of("0.001")).await.unwrap();
            assert_eq!(rows_on(&pool, "quote").await, [is("MakerStrategy", "10", 1, "pending")]);
        }
        // The operator's own row does not take the quote's fill for theirs.
        sqlx::query("INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode) VALUES ('t', 's', 'ChainAdopted', 'quote', 'M', 'YES', '0.4', '20', 0)").execute(&pool).await.unwrap();
        sync_rows_with_wallet(&pool, "quote", dec_of("27"), dec_of("0.41"), Some(dec_of("0.5")), dec_of("0.001")).await.unwrap();
        assert_eq!(rows_on(&pool, "quote").await[0], is("ChainAdopted", "20", 0, "confirmed"));
        sqlx::query("DELETE FROM open_positions WHERE strategy = 'ChainAdopted'").execute(&pool).await.unwrap();
        confirm_engine_row_in(&pool, "btc-open", "MakerStrategy", "quote", dec_of("7")).await;
        assert_eq!(rows_on(&pool, "quote").await, [is("MakerStrategy", "7", 1, "confirmed")]);
    }

    /// The row the 2026-09-13 sweep actually found: 0.0028 shares of dust with
    /// the 7.142858 sold size preserved, the wallet no longer listing the
    /// token, the market still open, and a mark on the row. It must book the
    /// sold size at the mark, not the dust, and net the whole entry fee.
    #[tokio::test]
    async fn a_dust_row_the_wallet_no_longer_lists_books_the_sold_size_not_the_dust() {
        let pool = mem_pool().await;
        insert_open(&pool, "GboostStrategy", "tok-lifted", "Bitcoin Up or Down - September 13, 8AM ET",
                    "NO", "0.4899", "7.142858", Some("0.60"), "confirmed").await;
        set_open_position_entry_fee(&pool, "tok-lifted", dec_of("0.12495")).await;
        update_position_from_chain(&pool, "GboostStrategy", "tok-lifted", dec_of("0.0028"), dec_of("0.4899"), None).await;

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        assert_eq!(purged, 1);

        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT shares, exit_price, pnl, reason FROM trades WHERE strategy = 'GboostStrategy'"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "one booking for the sold size");
        assert_eq!(rows[0].0.parse::<Decimal>().unwrap(), dec_of("7.142858"));
        assert_eq!(rows[0].1.parse::<Decimal>().unwrap(), dec_of("0.60"));
        // (0.60 − 0.4899) × 7.142858 − 0.12495 = 0.66163…
        let pnl: f64 = rows[0].2.parse().unwrap();
        assert!((pnl - 0.6616).abs() < 0.001, "pnl {pnl}");
        assert!(rows[0].3.starts_with("ChainReconcile"), "{}", rows[0].3);
    }

    /// The same row with NO mark on it (a position that never lived through a
    /// chain-sync pass has none). The old arm deleted it silently, which is
    /// what finally lost the 2026-09-13 trade. It must still be booked, at the
    /// entry and labeled unknown, so the record exists to be corrected.
    #[tokio::test]
    async fn a_costed_row_with_no_mark_is_booked_at_entry_not_deleted_silently() {
        let pool = mem_pool().await;
        insert_open(&pool, "GboostStrategy", "tok-nomark", "Bitcoin Up or Down - September 13, 8AM ET",
                    "NO", "0.4899", "7.142858", None, "confirmed").await;
        set_open_position_entry_fee(&pool, "tok-nomark", dec_of("0.12495")).await;

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        assert_eq!(purged, 1, "the row is booked and then removed");

        let rows: Vec<(String, String, String, String, String)> = sqlx::query_as(
            "SELECT shares, entry_price, exit_price, pnl, reason FROM trades WHERE strategy = 'GboostStrategy'"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "a costed row must leave a trade row behind");
        assert_eq!(rows[0].0.parse::<Decimal>().unwrap(), dec_of("7.142858"));
        assert_eq!(rows[0].2, rows[0].1, "booked at entry");
        assert!((rows[0].3.parse::<f64>().unwrap() + 0.12495).abs() < 1e-6, "pnl is minus the entry fee: {}", rows[0].3);
        assert!(rows[0].4.contains("exit price unknown"), "{}", rows[0].4);

        // A row with no cost basis at all has nothing to book and is dropped.
        insert_open(&pool, "GboostStrategy", "tok-nocost", "mkt-nocost", "NO", "0", "7", None, "confirmed").await;
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 1);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE market = 'mkt-nocost'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0);
    }

    /// Production btc shard, 2026-09-13: trade 15, a FairValue "Settlement
    /// (won — cash settled)" booked after the last restart, carried venue,
    /// market_class and underlying all NULL; trades 2, 6, 8 and 12 had a
    /// venue only because the startup backfill stamped it; trade 7, a
    /// ChainReconcile row, had class and underlying NULL. Every strategy exit
    /// beside them read polymarket-intl / crypto / btc. Both bookings must
    /// file the row as the position was filed, and the settlement fingerprint
    /// must still recognize the row on the next sweep.
    #[tokio::test]
    async fn settlement_and_reconcile_bookings_carry_the_positions_filing_dimensions() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("test", "polymarket-intl", "btc");
        let filed = |venue: &Option<String>, class: &Option<String>, und: &Option<String>| {
            (venue.as_deref(), class.as_deref(), und.as_deref()) == (Some("polymarket-intl"), Some("crypto"), Some("btc"))
        };

        // A settled winner, still held (redeemable).
        record_open_position(&pool, &scope, "btc-open", "FairValueStrategy", "tok-won",
            "Bitcoin Up or Down - September 13, 7AM ET", "YES", dec_of("0.79"), dec_of("4.05"), false).await;
        sqlx::query("UPDATE open_positions SET status = 'confirmed' WHERE token_id = 'tok-won'").execute(&pool).await.unwrap();
        let mut marks = HashMap::new();
        marks.insert("tok-won".to_string(), (Decimal::ONE, dec_of("4.05")));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);

        // A position that left the wallet by a trade, with a mark on its row.
        record_open_position(&pool, &scope, "btc-open", "GboostStrategy", "tok-sold",
            "Bitcoin Up or Down - September 13, 8AM ET", "NO", dec_of("0.4899"), dec_of("7.142858"), false).await;
        sqlx::query("UPDATE open_positions SET status = 'confirmed', current_price = '0.60' WHERE token_id = 'tok-sold'").execute(&pool).await.unwrap();
        // An established position, not a fill seconds old: a fresh confirmation
        // is waited on rather than booked (see `confirmed_row_protected`), and
        // this test is about what the booking carries, not about timing. The
        // fresh-fill case is covered by
        // `a_fresh_fill_the_indexer_has_not_seen_is_not_booked_as_sold`.
        forget_confirmation("tok-sold");
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 1);

        let rows: Vec<(String, Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT reason, venue, market_class, underlying FROM trades ORDER BY id"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows[0].0.starts_with("Settlement"), "{}", rows[0].0);
        assert!(filed(&rows[0].1, &rows[0].2, &rows[0].3), "settlement row filed as {:?}", rows[0]);
        assert!(rows[1].0.starts_with("ChainReconcile"), "{}", rows[1].0);
        assert!(filed(&rows[1].1, &rows[1].2, &rows[1].3), "reconcile row filed as {:?}", rows[1]);

        // The fingerprint is unchanged: the same settlement, re-booked by the
        // auto-settle path with a scope recovered from the ledger, is a no-op.
        let recovered = filing_scope_for_market(&pool, "Bitcoin Up or Down - September 13, 7AM ET").await;
        assert_eq!((recovered.venue.as_str(), recovered.market_class.as_deref(), recovered.underlying.as_deref()),
                   ("polymarket-intl", Some("crypto"), Some("btc")));
        let pnl = (Decimal::ONE - dec_of("0.79")) * dec_of("4.05");
        let again = record_settlement_trade_idempotent(
            &pool, &recovered, "FairValueStrategy", "Bitcoin Up or Down - September 13, 7AM ET", "YES",
            dec_of("0.79"), Decimal::ONE, dec_of("4.05"), pnl, Decimal::ZERO, "Settlement (won — pending redemption)", None,
        ).await;
        assert!(!again, "the fingerprint must still match a row written with filing columns");
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2);

        // [B145] An open_positions row alone recovers the filing: the leg a
        // Close Now booking reads first, while the position is still open.
        record_open_position(&pool, &TradeScope::crypto("test", "polymarket-intl", "btc"), "btc-open", "AnchorStrategy",
            "tok-a", "Bitcoin price on Dec 12, 2026? - $90,000 or above", "NO", dec_of("0.34"), dec_of("5"), false).await;
        let from_open = filing_scope_for_market(&pool, "Bitcoin price on Dec 12, 2026? - $90,000 or above").await;
        assert_eq!((from_open.venue.as_str(), from_open.market_class.as_deref(), from_open.underlying.as_deref()),
                   ("polymarket-intl", Some("crypto"), Some("btc")));

        // A market with no ledger rows at all: the venue is the shard's, and
        // class/underlying are honestly unknown rather than guessed.
        let unknown = filing_scope_for_market(&pool, "Devils vs. Flames").await;
        assert_eq!((unknown.market_class, unknown.underlying), (None, None));
        // ...while an entries row alone is enough to recover the filing.
        record_entry_db(&pool, &TradeScope::crypto("test", "polymarket-intl", "eth"), "ArbitrageStrategy", "tok-e",
            "Ethereum Up or Down - September 13, 9AM ET", "YES", dec_of("0.50"), dec_of("10")).await;
        let from_entry = filing_scope_for_market(&pool, "Ethereum Up or Down - September 13, 9AM ET").await;
        assert_eq!((from_entry.venue.as_str(), from_entry.market_class.as_deref(), from_entry.underlying.as_deref()),
                   ("polymarket-intl", Some("crypto"), Some("eth")));
    }

    /// [B119] Production 2026-11-17, trades 546 and 562: Time Decay's YES leg
    /// filled, its NO leg filled a minute later, and Kalshi netted the pair into
    /// cash at once (+$0.1545 each). The sweep booked the YES row at entry with
    /// P&L 0 and dropped the NO row as a duplicate. A netted pair is one row at
    /// $1.00 on the combined cost, both rows closed and released.
    #[tokio::test]
    async fn a_pair_the_venue_netted_is_booked_once_at_a_dollar_and_both_rows_close() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1713-T63699.99#yes", "KXBTCD-26NOV1713-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(5.15), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        assert_eq!(purged, 2, "both rows close");

        let rows: Vec<(String, String, String, String, String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT strategy, side, entry_price, exit_price, shares, pnl, reason, venue FROM trades"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "one row for the pair: {rows:?}");
        let r = &rows[0];
        assert_eq!((r.0.as_str(), r.1.as_str(), r.6.as_str(), r.7.as_deref()), ("TimeDecayStrategy", "YES", NETTED_PAIR_REASON, Some("kalshi")));
        assert_eq!(dec_of(&r.2), dec!(0.97), "entry is the pair's combined cost");
        assert_eq!(dec_of(&r.3), Decimal::ONE);
        assert_eq!(dec_of(&r.4), dec!(5.15));
        assert_eq!(dec_of(&r.5), dec!(0.1545), "the $0.03 spread on 5.15 pairs");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 0);
        let released = released_positions_snapshot();
        assert!(released.contains_key(yes) && released.contains_key(no), "both legs released to the loops");

        // A second sweep has nothing to book or close.
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 0);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
    }

    /// [B161] Production 2026-12-17: my_closing_sniper bought YES 1 @ 0.985 on
    /// the ETH 15:15 market while my_momentum_fill held NO 1 @ 0.52 there, and
    /// Kalshi netted the two into cash. Across two strategies the legs are held
    /// while the market is open, then each is booked from the result: the
    /// sniper's win and the momentum loss, summing to the dollar the netting paid.
    #[tokio::test]
    async fn legs_two_strategies_had_netted_are_held_then_booked_from_the_result() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "eth");
        let market = "ETH price up in next 15 mins? — Target Price: $1,487.43";
        let (yes, no) = ("KXETH15M-26DEC171515-15#yes", "KXETH15M-26DEC171515-15#no");
        record_open_position_with_status(&pool, &scope, "eth-open", "Script:my_momentum_fill", no, market, "NO", dec!(0.52), dec!(1), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "eth-open", "Script:my_closing_sniper", yes, market, "YES", dec!(0.985), dec!(1), false, "confirmed").await;
        set_open_position_entry_fee_scoped(&pool, "eth-open", "Script:my_momentum_fill", no, dec!(0.0175)).await;
        set_open_position_entry_fee_scoped(&pool, "eth-open", "Script:my_closing_sniper", yes, dec!(0.0011)).await;
        forget_confirmation(yes);
        forget_confirmation(no);

        // Netted, market still open: neither leg is an outside sale.
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 0);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "nothing booked while the market is open");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 2, "both legs held for the result");

        // Resolved YES: each leg at its own result.
        let marks: HashMap<String, (Decimal, Decimal)> =
            [(yes.to_string(), (Decimal::ONE, Decimal::ZERO)), (no.to_string(), (Decimal::ZERO, Decimal::ZERO))].into_iter().collect();
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 2);
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT strategy, exit_price, pnl FROM trades ORDER BY strategy")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!((rows[0].0.as_str(), dec_of(&rows[0].1), dec_of(&rows[0].2)), ("Script:my_closing_sniper", Decimal::ONE, dec!(0.0139)));
        assert_eq!((rows[1].0.as_str(), dec_of(&rows[1].1), dec_of(&rows[1].2)), ("Script:my_momentum_fill", Decimal::ZERO, dec!(-0.5375)));
    }

    /// [B161] Netted against part of a larger leg: the sniper's 20 YES, of which
    /// the account now shows 19, and another viper's 1 NO, gone. The YES side
    /// is short by the one contract the venue took, so the NO is held for the
    /// result; the YES row, still held, is untouched.
    #[tokio::test]
    async fn a_leg_netted_against_part_of_a_larger_opposite_leg_is_held() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "BTC price up in next 15 mins? — Target Price: $46,000.00";
        let (yes, no) = ("KXBTC15M-26DEC171600-00#yes", "KXBTC15M-26DEC171600-00#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:my_closing_sniper", yes, market, "YES", dec!(0.98), dec!(20), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:my_momentum_fill", no, market, "NO", dec!(0.40), dec!(1), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        let live: HashSet<String> = [yes.to_string()].into_iter().collect();
        let held: HashMap<String, Decimal> = [(yes.to_string(), dec!(19))].into_iter().collect();
        assert_eq!(purge_stale_open_positions_with_holdings(&pool, &live, &held, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 0);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "the netted NO is not booked as a sale");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 2);

        // Had the account still shown all 20 YES, the NO left by a sale.
        let held_all: HashMap<String, Decimal> = [(yes.to_string(), dec!(20))].into_iter().collect();
        sqlx::query("UPDATE open_positions SET current_price = '0.30' WHERE token_id = ?").bind(no).execute(&pool).await.unwrap();
        assert_eq!(purge_stale_open_positions_with_holdings(&pool, &live, &held_all, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 1);
        let reason: String = sqlx::query_scalar("SELECT reason FROM trades").fetch_one(&pool).await.unwrap();
        assert!(reason.starts_with("ChainReconcile"), "{reason}");
    }

    /// [B161] Size-bound (Fable): A's 20 YES, of which the venue netted 1 against
    /// B's 1 NO, and the operator then sold the other 19 in the venue's app. The
    /// NO side is short by only 1, so A's 20 cannot all be netted: reconciled as
    /// a sale, while B's 1 NO (the YES side is short by 20) is held.
    #[tokio::test]
    async fn a_leg_larger_than_the_other_sides_shortfall_is_a_sale_not_a_netting() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "BTC price up in next 15 mins? — Target Price: $46,100.00";
        let (yes, no) = ("KXBTC15M-26DEC171615-15#yes", "KXBTC15M-26DEC171615-15#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:a", yes, market, "YES", dec!(0.90), dec!(20), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:b", no, market, "NO", dec!(0.15), dec!(1), false, "confirmed").await;
        sqlx::query("UPDATE open_positions SET current_price = '0.93' WHERE token_id = ?").bind(yes).execute(&pool).await.unwrap();
        forget_confirmation(yes);
        forget_confirmation(no);
        purge_stale_open_positions_with_holdings(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let booked: Vec<(String, String)> = sqlx::query_as("SELECT strategy, reason FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(booked.len(), 1, "{booked:?}");
        assert_eq!(booked[0].0, "Script:a");
        assert!(booked[0].1.starts_with("ChainReconcile"), "{}", booked[0].1);
        let left: Vec<String> = sqlx::query_scalar("SELECT token_id FROM open_positions").fetch_all(&pool).await.unwrap();
        assert_eq!(left, vec![no.to_string()], "B's netted NO is held for the result");
    }

    /// [B161] The other leg is found by its id, so an adopted row (which
    /// carries its id as its market text) counts as the opposite side.
    #[tokio::test]
    async fn a_leg_netted_against_an_adopted_holding_is_held() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "eth");
        let market = "ETH price up in next 15 mins? — Target Price: $1,490.00";
        let (yes, no) = ("KXETH15M-26DEC171645-45#yes", "KXETH15M-26DEC171645-45#no");
        record_open_position_with_status(&pool, &scope, "eth-open", "Script:my_closing_sniper", yes, market, "YES", dec!(0.98), dec!(1), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "eth-open", "ChainAdopted", no, no, "NO", dec!(0.30), dec!(1), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 0);
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 2, "both legs held although their market texts differ");
    }

    /// [B161] A held leg is probed once a minute, not on every sweep; a leg
    /// never held probes as usual.
    #[test]
    fn a_held_netted_leg_is_probed_once_a_minute() {
        let t = "KXTEST-PROBE-ONCE#yes";
        assert_eq!(netted_hold_probe_due(t), None, "not held: probe as usual");
        assert!(note_netted_hold(t), "first hold is new");
        assert!(!note_netted_hold(t), "second hold is not");
        assert_eq!(netted_hold_probe_due(t), Some(true), "first probe is due at once");
        assert_eq!(netted_hold_probe_due(t), Some(false), "then not again inside the minute");
        forget_netted_hold(t);
        assert_eq!(netted_hold_probe_due(t), None);
        assert_eq!(other_leg("KXA-1#yes").as_deref(), Some("KXA-1#no"));
        assert_eq!(other_leg("aec-nba-x#short").as_deref(), Some("aec-nba-x#long"));
        assert_eq!(other_leg("12345"), None);
    }

    /// [B161] The hold needs a confirmed opposite leg: a resting quote (pending)
    /// on the other side nets nothing, so a leg that left the account beside one
    /// is an outside sale, reconciled as before.
    #[tokio::test]
    async fn a_pending_quote_on_the_other_side_does_not_hold_a_vanished_leg() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "eth");
        let market = "ETH price up in next 15 mins? — Target Price: $1,500.00";
        let (yes, no) = ("KXETH15M-26DEC171530-30#yes", "KXETH15M-26DEC171530-30#no");
        record_open_position_with_status(&pool, &scope, "eth-open", "Script:a", yes, market, "YES", dec!(0.60), dec!(2), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "eth-open", "MakerStrategy", no, market, "NO", dec!(0.30), dec!(2), false, "pending").await;
        forget_confirmation(yes);
        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let yes_left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(yes).fetch_one(&pool).await.unwrap();
        assert_eq!(yes_left, 0, "the vanished confirmed leg is reconciled, not held");
        let no_left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = ?").bind(no).fetch_one(&pool).await.unwrap();
        assert_eq!(no_left, 1, "the young pending quote keeps its own grace");
    }

    /// [B161] Polymarket International holds each leg as its own token and
    /// never nets: two strategies on opposite sides are not held for a result.
    #[tokio::test]
    async fn opposite_legs_on_a_venue_that_does_not_net_are_not_held() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("btc", crate::state::INTL_VENUE, "btc");
        let market = "Bitcoin Up or Down - December 17, 3:00PM-3:15PM ET";
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:a", "111", market, "YES", dec!(0.60), dec!(2), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "Script:b", "222", market, "NO", dec!(0.35), dec!(2), false, "confirmed").await;
        forget_confirmation("111");
        forget_confirmation("222");
        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 0, "both reconciled as before");
    }

    /// [B119] Both legs' entry fees come off the pair's P&L and land in `fees`.
    #[tokio::test]
    async fn a_netted_pair_is_booked_net_of_both_legs_fees() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $64,900 or above";
        let (yes, no) = ("KXBTCD-26NOV1701-T64899.99#yes", "KXBTCD-26NOV1701-T64899.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.49), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.48), dec!(5.15), false, "confirmed").await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "TimeDecayStrategy", yes, dec!(0.02)).await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "TimeDecayStrategy", no, dec!(0.01)).await;
        forget_confirmation(yes);
        forget_confirmation(no);
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let (pnl, fees): (String, Option<String>) = sqlx::query_as("SELECT pnl, fees FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(dec_of(&pnl), dec!(0.1245), "0.1545 less $0.03 of fees");
        assert_eq!(fees.as_deref().map(dec_of), Some(dec!(0.03)));
    }

    /// [B119] A leg confirmed moments ago is a fill the positions list may not
    /// show yet: the pair waits (one minute, not the single-leg ten) and the
    /// per-row loop's own grace keeps both rows.
    #[tokio::test]
    async fn a_freshly_confirmed_pair_is_waited_on_not_booked() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1702-T63699.99#yes", "KXBTCD-26NOV1702-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(5.15), false, "confirmed").await;
        forget_confirmation(yes);
        confirm_position_status_for(&pool, "btc-open", "TimeDecayStrategy", no).await; // the NO leg just filled
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 0);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "nothing booked while a leg is fresh");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 2, "the YES leg waits for its partner instead of being booked alone at entry");

        // The NO leg's grace is up: the pair books as one.
        forget_confirmation(no);
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT pnl, reason FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!((dec_of(&rows[0].0), rows[0].1.as_str()), (dec!(0.1545), NETTED_PAIR_REASON));
    }

    /// [B123] Five squadron sweeps reach the same netted pair in the same pass:
    /// the pair is booked once, not once per sweep (production 632/633).
    #[tokio::test]
    async fn concurrent_sweeps_book_a_netted_pair_once() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 21, 2026? — $60,200 or above";
        let (yes, no) = ("KXBTCD-26NOV2115-T60199.99#yes", "KXBTCD-26NOV2115-T60199.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.49), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.48), dec!(5.15), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        let (none, no_sizes) = (HashSet::new(), HashMap::new());
        let sweep = || purge_stale_open_positions(&pool, &none, &no_sizes, &none);
        let closed = tokio::join!(sweep(), sweep(), sweep(), sweep(), sweep());
        assert_eq!(closed.0 + closed.1 + closed.2 + closed.3 + closed.4, 2, "{closed:?}");
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT pnl, reason FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "one row for the pair, however many sweeps saw it: {rows:?}");
        assert_eq!((dec_of(&rows[0].0), rows[0].1.as_str()), (dec!(0.1545), NETTED_PAIR_REASON));
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 0);
    }

    /// [B119] A leg the account still holds is not half of a netted pair: the
    /// absent leg is a sale and is booked as before, the held one stays.
    #[tokio::test]
    async fn a_pair_with_one_leg_still_held_is_not_netted() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1703-T63699.99#yes", "KXBTCD-26NOV1703-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(5.15), false, "confirmed").await;
        sqlx::query("UPDATE open_positions SET current_price = '0.55' WHERE token_id = ?").bind(no).execute(&pool).await.unwrap();
        forget_confirmation(yes);
        forget_confirmation(no);
        let live: HashSet<String> = [yes.to_string()].into_iter().collect();
        assert_eq!(purge_stale_open_positions(&pool, &live, &HashMap::new(), &HashSet::new()).await, 1);
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT side, shares, reason FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].0, "NO");
        assert!(rows[0].2.starts_with("ChainReconcile"), "{}", rows[0].2);
        let held: Vec<String> = sqlx::query_scalar("SELECT token_id FROM open_positions").fetch_all(&pool).await.unwrap();
        assert_eq!(held, vec![yes.to_string()]);
    }

    /// [B119] On a venue that keeps each leg as its own token (intl) a pair that
    /// left the wallet is two sales, booked leg by leg; the side-aware duplicate
    /// check no longer drops the second leg because it matches the first's size.
    #[tokio::test]
    async fn a_pair_on_a_venue_that_does_not_net_is_booked_leg_by_leg() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("btc", "polymarket-intl", "btc");
        let market = "Bitcoin Up or Down - November 17, 1PM ET";
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", "tok-yes", market, "YES", dec!(0.47), dec!(10), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", "tok-no", market, "NO", dec!(0.50), dec!(10), false, "confirmed").await;
        sqlx::query("UPDATE open_positions SET current_price = '0.60'").execute(&pool).await.unwrap();
        forget_confirmation("tok-yes");
        forget_confirmation("tok-no");
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT side, reason FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows.iter().all(|(_, r)| r.starts_with("ChainReconcile")), "{rows:?}");
        assert_eq!((rows[0].0.as_str(), rows[1].0.as_str()), ("YES", "NO"));
    }

    /// [B119] Legs of unequal size: the pair is booked at the smaller count and
    /// the larger leg's remainder goes to the per-row loop in the same pass.
    #[tokio::test]
    async fn a_netted_pair_with_a_larger_leg_books_the_pair_and_leaves_the_rest_to_the_sweep() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1708-T63699.99#yes", "KXBTCD-26NOV1708-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(3), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT side, shares, reason FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!((rows[0].0.as_str(), dec_of(&rows[0].1), rows[0].2.as_str()), ("YES", dec!(3), NETTED_PAIR_REASON));
        assert_eq!((rows[1].0.as_str(), dec_of(&rows[1].1)), ("YES", dec!(2.15)), "the remainder is booked by the per-row loop");
        assert!(rows[1].2.starts_with("ChainReconcile"), "{}", rows[1].2);
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 0);
    }

    /// [B119] The duplicate check reads the side: a YES booking does not cover a
    /// NO leg of the same size on the same market.
    #[tokio::test]
    async fn a_matching_trade_must_match_the_side() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        record_trade_db(&pool, &scope, Decimal::ZERO, "TimeDecayStrategy", market, "YES", dec!(0.47), dec!(0.47), dec!(5.15), Decimal::ZERO, "ChainReconcile: test", None).await;
        assert!(market_has_matching_trade(&pool, market, "YES", dec!(5.15), None).await);
        assert!(!market_has_matching_trade(&pool, market, "NO", dec!(5.15), None).await);
        assert!(!market_has_matching_trade(&pool, market, "YES", dec!(5), None).await);
        // A booking older than the position cannot be its booking.
        let later = Utc::now().to_rfc3339();
        assert!(!market_has_matching_trade(&pool, market, "YES", dec!(5.15), Some(&later)).await);
    }

    /// [B119] Kalshi repeats a market's question text hour after hour and Time
    /// Decay repeats its size, so the pair dedupe is scoped to rows written at
    /// or after the later leg opened: two pairs an hour apart are two rows.
    #[tokio::test]
    async fn two_netted_pairs_on_the_same_text_and_size_are_two_rows() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1715-T63699.99#yes", "KXBTCD-26NOV1715-T63699.99#no");
        for (y, n) in [(yes, no), ("KXBTCD-26NOV1716-T63699.99#yes", "KXBTCD-26NOV1716-T63699.99#no")] {
            record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", y, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
            record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", n, market, "NO", dec!(0.50), dec!(5.15), false, "confirmed").await;
            forget_confirmation(y);
            forget_confirmation(n);
            assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        }
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT reason, pnl FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows.iter().all(|(r, p)| r == NETTED_PAIR_REASON && dec_of(p) == dec!(0.1545)), "{rows:?}");
    }

    /// [B119] The NO quote filled 3 of 5.15 and the venue netted those 3 against
    /// the YES holding: the YES row claims 5.15 while the account holds 2.15.
    /// The pair is booked at 3, the YES row follows the account with its fee
    /// prorated, and the NO row closes.
    #[tokio::test]
    async fn a_pair_netted_against_part_of_a_held_leg_books_the_pair_and_shrinks_the_held_row() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1706-T63699.99#yes", "KXBTCD-26NOV1706-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(3), false, "confirmed").await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "TimeDecayStrategy", yes, dec!(0.0515)).await;
        forget_confirmation(yes);
        forget_confirmation(no);
        let live: HashSet<String> = [yes.to_string()].into_iter().collect();
        let held: HashMap<String, Decimal> = [(yes.to_string(), dec!(2.15))].into_iter().collect();
        assert_eq!(purge_stale_open_positions_with_holdings(&pool, &live, &held, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 1);

        let rows: Vec<(String, String, String, String, Option<String>)> = sqlx::query_as("SELECT side, shares, pnl, reason, fees FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        let r = &rows[0];
        assert_eq!((r.0.as_str(), dec_of(&r.1), r.3.as_str()), ("YES", dec!(3), NETTED_PAIR_REASON));
        // (1 − 0.97) × 3 = 0.09, less the YES fee on 3 of 5.15 contracts (0.03).
        assert_eq!(dec_of(&r.2), dec!(0.06));
        assert_eq!(r.4.as_deref().map(dec_of), Some(dec!(0.03)));
        let left: Vec<(String, String, Option<String>)> = sqlx::query_as("SELECT token_id, shares, entry_fee FROM open_positions").fetch_all(&pool).await.unwrap();
        assert_eq!(left.len(), 1, "{left:?}");
        assert_eq!((left[0].0.as_str(), dec_of(&left[0].1), left[0].2.as_deref().map(dec_of)), (yes, dec!(2.15), Some(dec!(0.0215))));
        assert!(released_positions_snapshot().contains_key(no), "the NO leg is released; the YES leg is still held");
    }

    /// A pair of 2 whose NO leg filled 1: the account held 1 YES, the
    /// remainder was sold (booked "YES 1") and the YES row shrunk to the 1 the
    /// venue netted. That sale is the remainder's, not this row's: the pair is
    /// still booked as a pair at $1.00, not the YES row dropped as sold and the
    /// NO row booked alone.
    #[tokio::test]
    async fn a_half_netted_leg_whose_remainder_was_sold_still_books_the_pair() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Dec 14, 2026? — $90,000 or above";
        let (yes, no) = ("KXBTCD-26DEC1410-T89999.99#yes", "KXBTCD-26DEC1410-T89999.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "ArbitrageStrategy", yes, market, "YES", dec!(0.45), dec!(2), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "ArbitrageStrategy", no, market, "NO", dec!(0.50), dec!(1), false, "confirmed").await;
        // The remainder's sale, then the shrink, in the order the loops write them.
        record_trade_db(&pool, &scope, Decimal::ZERO, "ArbitrageStrategy", market, "YES", dec!(0.45), dec!(0.40), dec!(1), dec!(-0.05), "Flattened naked leg", None).await;
        shrink_engine_position(&pool, "btc-open", "ArbitrageStrategy", yes, dec!(1), Decimal::ZERO).await;
        forget_confirmation(yes);
        forget_confirmation(no);

        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT shares, pnl, reason FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "the sale and the pair: {rows:?}");
        assert_eq!((dec_of(&rows[1].0), dec_of(&rows[1].1), rows[1].2.as_str()), (dec!(1), dec!(0.05), NETTED_PAIR_REASON));
    }

    /// Release review D1: YES 2 / NO 1 nets 1 and the YES row is kept at 1;
    /// the kept YES is re-paired and nets again. The first pair's row ("YES 1")
    /// is not the kept leg's sale: the second pair is booked too.
    #[tokio::test]
    async fn a_kept_leg_re_paired_books_its_second_pair() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Dec 14, 2026? — $91,000 or above";
        let (yes, no) = ("KXBTCD-26DEC1411-T90999.99#yes", "KXBTCD-26DEC1411-T90999.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.45), dec!(2), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(1), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        let live: HashSet<String> = [yes.to_string()].into_iter().collect();
        let held: HashMap<String, Decimal> = [(yes.to_string(), dec!(1))].into_iter().collect();
        purge_stale_open_positions_with_holdings(&pool, &live, &held, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        // The NO bid fills the second contract; the venue nets it with the kept YES.
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(1), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await;
        let rows: Vec<(String, String, String)> = sqlx::query_as("SELECT shares, pnl, reason FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        for r in &rows {
            assert_eq!((dec_of(&r.0), dec_of(&r.1), r.2.as_str()), (dec!(1), dec!(0.05), NETTED_PAIR_REASON), "{rows:?}");
        }
    }

    /// [B119] The NO quote filled 2 of 5 and still works for the rest; the venue
    /// netted those 2. Booking now would release the NO leg while its order
    /// keeps filling, so nothing is booked and both legs are waited on, and the
    /// per-row loop leaves them alone too.
    #[tokio::test]
    async fn a_pair_whose_leg_still_has_an_order_working_is_waited_on() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1710-T63699.99#yes", "KXBTCD-26NOV1710-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(2), false, "confirmed").await;
        forget_confirmation(yes);
        forget_confirmation(no);
        let live: HashSet<String> = [yes.to_string()].into_iter().collect();
        let held: HashMap<String, Decimal> = [(yes.to_string(), dec!(3))].into_iter().collect();
        let working: HashSet<String> = [no.to_string()].into_iter().collect();
        assert_eq!(purge_stale_open_positions_with_holdings(&pool, &live, &held, &working, &HashMap::new(), &HashSet::new()).await, 0);
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0, "nothing booked while the quote works");
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!(left, 2);

        // The quote is done: the pair books at the 2 that filled and the YES row follows the account.
        assert_eq!(purge_stale_open_positions_with_holdings(&pool, &live, &held, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 1);
        let rows: Vec<(String, String)> = sqlx::query_as("SELECT shares, reason FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!((dec_of(&rows[0].0), rows[0].1.as_str()), (dec!(2), NETTED_PAIR_REASON));
        let kept: (String, String) = sqlx::query_as("SELECT token_id, shares FROM open_positions").fetch_one(&pool).await.unwrap();
        assert_eq!((kept.0.as_str(), dec_of(&kept.1)), (yes, dec!(3)));
    }

    /// [B119] Both legs gone at unequal sizes: the pair's share of each fee goes
    /// on the pair row, the rest on the remainder's own booking; nothing twice.
    #[tokio::test]
    async fn fees_are_split_between_the_pair_and_the_remainder() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let market = "Bitcoin price on Nov 17, 2026? — $63,700 or above";
        let (yes, no) = ("KXBTCD-26NOV1707-T63699.99#yes", "KXBTCD-26NOV1707-T63699.99#no");
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", yes, market, "YES", dec!(0.47), dec!(5.15), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "TimeDecayStrategy", no, market, "NO", dec!(0.50), dec!(3), false, "confirmed").await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "TimeDecayStrategy", yes, dec!(0.0515)).await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "TimeDecayStrategy", no, dec!(0.03)).await;
        sqlx::query("UPDATE open_positions SET current_price = '0.60' WHERE token_id = ?").bind(yes).execute(&pool).await.unwrap();
        forget_confirmation(yes);
        forget_confirmation(no);
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &HashMap::new(), &HashSet::new()).await, 2);
        let rows: Vec<(String, String, String, Option<String>, String)> = sqlx::query_as("SELECT shares, exit_price, pnl, fees, reason FROM trades ORDER BY id").fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "{rows:?}");
        // Pair: 0.09 gross, fees 0.03 (YES) + 0.03 (NO).
        assert_eq!((dec_of(&rows[0].0), dec_of(&rows[0].2), rows[0].3.as_deref().map(dec_of)), (dec!(3), dec!(0.03), Some(dec!(0.06))));
        // Remainder: 2.15 YES sold at the 0.60 mark, fee 0.0215: (0.60 − 0.47) × 2.15 − 0.0215.
        assert_eq!((dec_of(&rows[1].0), dec_of(&rows[1].1), dec_of(&rows[1].2), rows[1].3.as_deref().map(dec_of)), (dec!(2.15), dec!(0.60), dec!(0.258), Some(dec!(0.0215))));
        assert!(rows[1].4.contains("beyond the netted pair"), "{}", rows[1].4);
        let total_fees: Decimal = rows.iter().map(|r| r.3.as_deref().map(dec_of).unwrap_or_default()).sum();
        assert_eq!(total_fees, dec!(0.0815), "every cent of fee booked once");
    }

    fn dec_of(s: &str) -> Decimal { s.parse().unwrap() }

    /// The 2026-10-18 duplicate: btc-open's FairValue holds a Kalshi leg. Any
    /// sweep (another squadron's, or btc-open's own after a rotation emptied
    /// its guard map) must see the leg as claimed; the other leg, and a token
    /// only a ghost row holds, are unclaimed; a pre-squadron row still claims.
    #[tokio::test]
    async fn a_leg_any_open_row_holds_is_not_an_orphan() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("kalshi", "kalshi", "btc");
        let leg = "KXBTCD-26OCT1813-T80999.99#yes";
        record_open_position_with_status(&pool, &scope, "btc-open", "FairValueStrategy", leg,
            "Bitcoin price on Oct 18, 2026? — $81,000 or above", "YES", dec_of("0.4145"), dec_of("9.15"), false, "confirmed").await;
        assert!(open_row_claims_token_in(&pool, leg).await.unwrap(), "sports-open's sweep must leave btc-open's leg alone");
        assert!(!open_row_claims_token_in(&pool, "KXBTCD-26OCT1813-T80999.99#no").await.unwrap(), "the other leg is unclaimed");

        record_open_position_with_status(&pool, &scope, "", "MakerStrategy", "legacy#yes", "legacy", "YES",
            dec_of("0.50"), dec_of("1"), false, "confirmed").await;
        assert!(open_row_claims_token_in(&pool, "legacy#yes").await.unwrap(), "a pre-squadron row still claims");
        record_open_position_with_status(&pool, &scope, "eth-open", "MakerStrategy", "ghost#yes", "ghost", "YES",
            dec_of("0.50"), dec_of("1"), true, "confirmed").await;
        assert!(!open_row_claims_token_in(&pool, "ghost#yes").await.unwrap(), "a ghost row holds nothing on the venue");
    }

    /// The process-wide sighting map: the first call for a holding is never
    /// adoptable, a forgotten holding starts over, and keys are per squadron
    /// and token.
    #[test]
    fn the_unclaimed_sighting_map_starts_every_holding_on_a_fresh_grace() {
        let (sq, tok) = ("test-sq-grace", "KX-GRACE#yes");
        forget_unclaimed_holding(sq, tok);
        assert!(!unclaimed_holding_adoptable(sq, tok), "first sighting");
        assert!(!unclaimed_holding_adoptable(sq, tok), "still inside the grace");
        assert!(!unclaimed_holding_adoptable("another-sq", tok), "another squadron's own clock");
        forget_unclaimed_holding(sq, tok);
        forget_unclaimed_holding("another-sq", tok);
        assert!(!unclaimed_holding_adoptable(sq, tok), "forgotten: a fresh first sighting");
        forget_unclaimed_holding(sq, tok);
    }

    /// A holding first seen unclaimed is adopted only once it has stayed so
    /// for the grace period; the first sighting is remembered, not reset.
    #[test]
    fn an_unclaimed_holding_is_adopted_only_after_the_grace() {
        let now = std::time::Instant::now();
        let grace = std::time::Duration::from_secs(UNCLAIMED_ADOPT_GRACE_SECS);
        let (due, since) = adoption_due(None, now, grace);
        assert!(!due); assert_eq!(since, now);
        let later = now + std::time::Duration::from_secs(UNCLAIMED_ADOPT_GRACE_SECS - 1);
        let (due, since) = adoption_due(Some(now), later, grace);
        assert!(!due); assert_eq!(since, now);
        let later = now + grace;
        let (due, _) = adoption_due(Some(now), later, grace);
        assert!(due);
    }

    /// [B112] A squadron's kind comes from its id, and only a fitting one
    /// owns a holding: the coin's squadron for a crypto holding, a non-crypto
    /// squadron for anything else; Unknown on either side fits (old rule).
    #[test]
    fn b112_only_the_squadron_that_flies_a_holding_fits_it() {
        use AdoptionKind::*;
        let eth = Crypto(Some("eth".into()));
        let btc = Crypto(Some("btc".into()));
        assert_eq!(AdoptionKind::of_squadron("btc-open"), btc);
        assert_eq!(AdoptionKind::of_squadron("eth-open-fast"), eth);
        assert_eq!(AdoptionKind::of_squadron("sports-open"), Other);
        assert_eq!(AdoptionKind::of_squadron("politics-open"), Other);
        assert_eq!(AdoptionKind::of_squadron("us-crypto-open"), Crypto(None));
        assert_eq!(AdoptionKind::of_squadron("us-open"), Other);
        assert_eq!(AdoptionKind::of_squadron("helm-open-x"), Unknown);

        assert!(btc.fits(&btc));
        assert!(!btc.fits(&eth), "btc-open must not adopt an ETH holding");
        assert!(!Other.fits(&eth), "the sports squadron must not adopt an ETH holding");
        assert!(!btc.fits(&Other), "btc-open must not adopt a sports holding");
        assert!(Other.fits(&Other));
        assert!(Crypto(None).fits(&eth), "a wing over every coin fits any coin");
        assert!(btc.fits(&Unknown) && Unknown.fits(&eth), "Unknown keeps the old rule");
    }

    /// [B112] An out-of-scope squadron leaves a holding to a fitting squadron
    /// that has swept recently, and only falls back when none has.
    #[test]
    fn b112_a_holding_waits_for_a_running_fitting_squadron() {
        use AdoptionKind::*;
        let eth = Crypto(Some("eth".into()));
        let fresh = std::time::Duration::from_secs(300);
        let recent = std::time::Duration::from_secs(10);
        let stale = std::time::Duration::from_secs(301);
        let btc_k = Crypto(Some("btc".into()));
        let eth_k = Crypto(Some("eth".into()));
        // Only btc-open and sports-open run: nobody fits an ETH holding.
        let running = [("btc-open", &btc_k, recent), ("sports-open", &Other, recent)];
        assert!(!fitting_squadron_among(running, "btc-open", &eth, fresh));
        // eth-open runs: btc-open leaves it alone.
        let running = [("btc-open", &btc_k, recent), ("eth-open", &eth_k, recent)];
        assert!(fitting_squadron_among(running, "btc-open", &eth, fresh));
        // eth-open stopped sweeping: no longer counted.
        let running = [("btc-open", &btc_k, recent), ("eth-open", &eth_k, stale)];
        assert!(!fitting_squadron_among(running, "btc-open", &eth, fresh));
        // A squadron never counts itself.
        let running = [("eth-open", &eth_k, recent)];
        assert!(!fitting_squadron_among(running, "eth-open", &eth, fresh));
        assert!(OUT_OF_SCOPE_ADOPT_GRACE_SECS > UNCLAIMED_ADOPT_GRACE_SECS);
    }

    /// [B112] The verdict: own kind adopts, another running owner is left to
    /// it, and nobody running falls back. Pure, so no shared registry.
    #[test]
    fn b112_adoption_verdict() {
        use AdoptionKind::*;
        let sol = Crypto(Some("sol".into()));
        let btc = Crypto(Some("btc".into()));
        assert_eq!(verdict_for(&sol, &sol, || true), AdoptionVerdict::Mine);
        assert_eq!(verdict_for(&btc, &sol, || true), AdoptionVerdict::Theirs);
        assert_eq!(verdict_for(&btc, &sol, || false), AdoptionVerdict::Fallback);
        assert_eq!(verdict_for(&Other, &sol, || false), AdoptionVerdict::Fallback);
    }

    /// [B112 review] An operator's crypto deployment fits crypto, and a
    /// registered kind wins over the id (an XRP rotation is `btc-open`).
    #[test]
    fn b112_registered_kind_beats_the_id() {
        use AdoptionKind::*;
        assert_eq!(AdoptionKind::of_squadron("crypto-open"), Crypto(None));
        assert_eq!(AdoptionKind::of_squadron("crypto-open-fast"), Crypto(None));
        let id = "b112t-btc-open";
        assert_eq!(adoption_kind_of(id), Other, "unregistered: read from the id");
        set_adoption_kind(id, Crypto(Some("xrp".into())));
        assert_eq!(adoption_kind_of(id), Crypto(Some("xrp".into())));
        adoption_kinds().lock().unwrap().remove(id);
    }

    /// [B112 review] A running Unknown squadron (e.g. an unregistered helm) is
    /// not the owner others wait for, or it would absorb every orphan.
    #[test]
    fn b112_an_unknown_squadron_is_not_a_fitting_owner() {
        use AdoptionKind::*;
        let eth = Crypto(Some("eth".into()));
        let fresh = std::time::Duration::from_secs(300);
        let recent = std::time::Duration::from_secs(10);
        let running = [("helm-open-x", &Unknown, recent)];
        assert!(!fitting_squadron_among(running, "btc-open", &eth, fresh));
    }

    async fn mem_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("init schema");
        run_migrations(&pool).await;
        pool
    }

    /// A settled position whose row the chain corrector already zeroed must still
    /// book, using the size preserved in `settled_shares`.
    ///
    /// Replays the v1.0.9 production incident of 2026-08-31. FairValue bought
    /// 4.050628 shares at $0.79; the market resolved in its favor and the shares
    /// auto-redeemed at $1.00 for +$0.80, which the wallet showed and the ledger did
    /// not. The drift corrector ran first and wrote `shares = 0`, so the booking
    /// branch failed its own `qty > 0` guard and the row was deleted silently.
    #[tokio::test]
    async fn a_settled_position_books_from_the_preserved_share_count() {
        let pool = mem_pool().await;
        insert_open(&pool, "FairValueStrategy", "tok-settled", "Bitcoin Up or Down - 9PM",
                    "YES", "0.79", "4.050628", Some("0.99"), "confirmed").await;
        // What the drift corrector does when the chain reports the position gone.
        sqlx::query("UPDATE open_positions SET settled_shares = shares, shares = '0' WHERE token_id = 'tok-settled'")
            .execute(&pool).await.unwrap();

        // Gamma priced the market at $1.00; size 0 makes the branch use the row qty.
        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-settled".to_string(), (Decimal::ONE, Decimal::ZERO));

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;
        assert_eq!(purged, 1, "the row is booked and then removed");

        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT side, reason, pnl FROM trades WHERE market = 'Bitcoin Up or Down - 9PM'"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "the settlement must be booked, not silently purged");
        assert!(rows[0].1.starts_with("Settlement"), "reason was {:?}", rows[0].1);
        // (1.00 − 0.79) × 4.050628 = 0.85063…, before the entry fee.
        let pnl: f64 = rows[0].2.parse().unwrap();
        assert!((0.80..0.86).contains(&pnl), "pnl {pnl} should be the real +$0.80-ish win");
    }

    /// A leftover arb leg must not book a second time against the combined pair row.
    ///
    /// `record_settled_arb_trade` books a resolved YES+NO pair as ONE row (side YES,
    /// shares = pairs), and the pair's economics are already netted in it. The
    /// side-scoped settlement dedup cannot see that row from the NO leg, so routing a
    /// leftover leg through the settlement branch would fabricate an extra loss of
    /// `entry × qty`. Leftover legs are reachable in ordinary operation: a crash
    /// between the redeem transaction and `purge_settled_legs`, or the operator
    /// redeeming in the Polymarket UI.
    #[tokio::test]
    async fn a_leftover_arb_leg_does_not_double_book_against_the_pair_row() {
        let pool = mem_pool().await;
        // The combined pair row, as record_settled_arb_trade writes it.
        record_trade_db(
            &pool, &TradeScope::new("", "polymarket-intl", None, None), Decimal::ZERO,
            "ArbitrageStrategy", "MarketArb", "YES",
            Decimal::new(99, 2), Decimal::ONE, Decimal::new(10, 0),
            Decimal::new(10, 2), "Settlement (YES+NO → $1.00)", None,
        ).await;
        // The NO leg that purge_settled_legs never got to.
        insert_open(&pool, "ArbitrageStrategy", "tok-no-leg", "MarketArb", "NO",
                    "0.09", "10", Some("0.00"), "confirmed").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-no-leg".to_string(), (Decimal::ZERO, Decimal::ZERO));

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;
        assert_eq!(purged, 1, "the leftover row is still cleaned up");

        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = 'MarketArb'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "only the original combined pair row may exist — no fabricated second loss");
    }

    /// The OTHER combined-pair writer must dedup too.
    ///
    /// `detect_orphaned_arb_settlements` books a redeemed pair as one row with reason
    /// `Settlement (auto-redeemed by Polymarket)`, and its own row cleanup is a
    /// `let _ = DELETE` — so a busy database leaves the leg rows behind for this
    /// sweep to find. Matching only the other reason left the NO-leg double-book
    /// alive through that path.
    #[tokio::test]
    async fn an_auto_redeemed_pair_also_suppresses_the_leftover_leg() {
        let pool = mem_pool().await;
        record_trade_db(
            &pool, &TradeScope::new("", "polymarket-intl", None, None), Decimal::ZERO,
            "ArbitrageStrategy", "MarketAuto", "YES",
            Decimal::new(98, 2), Decimal::ONE, Decimal::new(12, 0),
            Decimal::new(24, 2), "Settlement (auto-redeemed by Polymarket)", None,
        ).await;
        insert_open(&pool, "ArbitrageStrategy", "tok-auto-no", "MarketAuto", "NO",
                    "0.10", "12", Some("0.00"), "confirmed").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-auto-no".to_string(), (Decimal::ZERO, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);

        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = 'MarketAuto'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "no fabricated second loss against the auto-redeemed pair row");
    }

    /// The pair check must not suppress a NON-arb position that merely shares a
    /// market and a share count. Dropping that record is the very failure this
    /// patch exists to prevent.
    #[tokio::test]
    async fn a_non_arb_position_still_books_beside_a_settled_pair() {
        let pool = mem_pool().await;
        record_trade_db(
            &pool, &TradeScope::new("", "polymarket-intl", None, None), Decimal::ZERO,
            "ArbitrageStrategy", "MarketBoth", "YES",
            Decimal::new(97, 2), Decimal::ONE, Decimal::new(8, 0),
            Decimal::new(24, 2), "Settlement (YES+NO → $1.00)", None,
        ).await;
        // Same market and size, different strategy and side — a genuinely separate
        // position. The side differs deliberately: the side-scoped dedup
        // (`market_has_settlement_trade`) is viper-blind for an UNKEYED row like
        // this pair's (only a keyed row is viper-scoped, [B169]). Using the other
        // side isolates the behavior actually under test — that the side-blind PAIR
        // check no longer suppresses a non-arb row.
        insert_open(&pool, "FairValueStrategy", "tok-fv", "MarketBoth", "NO",
                    "0.55", "8", Some("0.01"), "confirmed").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-fv".to_string(), (Decimal::ZERO, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);

        let n: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM trades WHERE market = 'MarketBoth' AND strategy = 'FairValueStrategy'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "the FairValue settlement must be booked, not swallowed by the arb dedup");
    }

    /// A token whose resolution could not be determined is left completely alone —
    /// not booked, not deleted — so the next sweep can try again.
    ///
    /// Deleting it is what lost the record in the first place. Retaining a row costs
    /// a stale dashboard entry for a few minutes; deleting one costs it permanently.
    #[tokio::test]
    async fn a_deferred_token_is_neither_booked_nor_deleted() {
        let pool = mem_pool().await;
        insert_open(&pool, "FairValueStrategy", "tok-unknown", "MarketU", "YES",
                    "0.50", "10", Some("0.50"), "confirmed").await;

        let mut defer = HashSet::new();
        defer.insert("tok-unknown".to_string());

        let purged = purge_stale_open_positions(
            &pool, &HashSet::new(), &std::collections::HashMap::new(), &defer,
        ).await;
        assert_eq!(purged, 0, "a deferred row must survive the sweep");

        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM open_positions WHERE token_id = 'tok-unknown'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "the row is still there for the next pass");
        let t: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = 'MarketU'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(t, 0, "and nothing was invented for it");
    }

    /// A losing settlement books too, at exactly $0.00.
    #[tokio::test]
    async fn a_losing_settlement_books_at_zero() {
        let pool = mem_pool().await;
        insert_open(&pool, "FairValueStrategy", "tok-lost", "MarketL", "NO",
                    "0.60", "5", Some("0.01"), "confirmed").await;
        sqlx::query("UPDATE open_positions SET settled_shares = shares, shares = '0' WHERE token_id = 'tok-lost'")
            .execute(&pool).await.unwrap();

        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-lost".to_string(), (Decimal::ZERO, Decimal::ZERO));

        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);
        let pnl: String = sqlx::query_scalar("SELECT pnl FROM trades WHERE market = 'MarketL'")
            .fetch_one(&pool).await.unwrap();
        // (0.00 − 0.60) × 5 = −3.00
        assert!(pnl.starts_with('-'), "a lost settlement must book a loss, got {pnl}");
    }

    /// Insert a SIMULATED position belonging to a named session.
    async fn insert_ghost_open(pool: &SqlitePool, session: &str, token: &str) {
        sqlx::query(
            "INSERT INTO open_positions
             (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price)
             VALUES (?, ?, 'FairValueStrategy', ?, 'Bitcoin Up or Down', 'YES', '0.32', '11.36', 1, 0, 'confirmed', NULL)"
        )
        .bind(Utc::now().to_rfc3339())
        .bind(session).bind(token)
        .execute(pool).await.expect("insert ghost open_position");
    }

    async fn open_tokens(pool: &SqlitePool) -> Vec<String> {
        sqlx::query_scalar::<_, String>("SELECT token_id FROM open_positions ORDER BY token_id")
            .fetch_all(pool).await.expect("select")
    }

    /// A simulated position left by an earlier session must not survive a restart.
    ///
    /// Replays the v1.0.9 production row of 2026-08-31: a paper FairValue position
    /// opened at 02:41 was still an open row nine hours and five rotations later,
    /// because nothing rehydrates ghost rows into the in-memory map after a restart
    /// and every other sweep excludes them by design. It had no viper that could
    /// ever exit it.
    #[tokio::test]
    async fn a_ghost_row_from_a_previous_session_is_closed_at_startup() {
        let pool = mem_pool().await;
        insert_ghost_open(&pool, "session-A", "tok-old").await;
        insert_ghost_open(&pool, "session-B", "tok-current").await;

        let closed = close_stale_ghost_positions(&pool, "session-B").await;
        assert_eq!(closed, 1, "exactly the foreign-session row should go");
        assert_eq!(open_tokens(&pool).await, vec!["tok-current".to_string()],
                   "the running session's own paper position must survive");
    }

    /// The sweep is scoped to simulation. A REAL position from an earlier session
    /// is a real holding on chain and must never be deleted by this path.
    #[tokio::test]
    async fn the_startup_sweep_never_touches_a_real_position() {
        let pool = mem_pool().await;
        // A real row, deliberately stamped with a foreign session.
        insert_open(&pool, "MakerStrategy", "tok-real", "MarketR", "NO",
                    "0.30", "26.66", Some("0.31"), "pending").await;
        insert_ghost_open(&pool, "session-old", "tok-ghost").await;

        let closed = close_stale_ghost_positions(&pool, "session-new").await;
        assert_eq!(closed, 1, "only the ghost row is in scope");
        assert_eq!(open_tokens(&pool).await, vec!["tok-real".to_string()]);
    }

    /// A row with no usable session is orphaned by definition and is swept.
    ///
    /// `session_id` is NOT NULL in the schema, so the reachable shape is the empty
    /// string — what a legacy row or a failed session init leaves behind. It can
    /// never match a running session, so it can never be exited.
    #[tokio::test]
    async fn a_ghost_row_with_an_empty_session_is_closed() {
        let pool = mem_pool().await;
        insert_ghost_open(&pool, "", "tok-nosess").await;
        assert_eq!(close_stale_ghost_positions(&pool, "session-new").await, 1);
        assert!(open_tokens(&pool).await.is_empty());
    }

    /// [E132] A Closing Sniper hold open across a restart is kept for the
    /// closed-hold sweep to score; any other viper's earlier-session row still
    /// goes, as does a sniper row too old to be a live hold or one with no shares.
    #[tokio::test]
    async fn a_settlement_hold_survives_a_restart_to_be_scored() {
        let pool = mem_pool().await;
        let sniper = crate::vipers::sniper_impl::STRATEGY_NAME;
        let ins = |strategy: &'static str, token: &'static str, ts: String, shares: &'static str| {
            let pool = pool.clone();
            async move {
                sqlx::query(
                    "INSERT INTO open_positions
                     (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price)
                     VALUES (?, 'session-old', ?, ?, 'BTC 15 min', 'YES', '0.97', ?, 1, 0, 'confirmed', NULL)"
                ).bind(ts).bind(strategy).bind(token).bind(shares).execute(&pool).await.expect("insert");
            }
        };
        ins(sniper, "tok-sniper", Utc::now().to_rfc3339(), "5").await;
        ins(sniper, "tok-sniper-ancient", (Utc::now() - chrono::Duration::hours(30)).to_rfc3339(), "5").await;
        ins(sniper, "tok-sniper-empty", Utc::now().to_rfc3339(), "0").await;
        ins("FairValueStrategy", "tok-fv", Utc::now().to_rfc3339(), "5").await;

        let closed = close_stale_ghost_positions(&pool, "session-new").await;
        assert_eq!(closed, 3, "every row but the live sniper hold goes");
        assert_eq!(open_tokens(&pool).await, vec!["tok-sniper".to_string()]);
        let session: String = sqlx::query_scalar("SELECT session_id FROM open_positions WHERE token_id = 'tok-sniper'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(session, "session-new", "re-stamped so this session's sweep reads it");
    }

    /// [E130] A simulated basket open across a restart is kept for the
    /// closed-hold sweep to score, and the viper still sees that it holds it;
    /// a basket leg past a day old, or with no shares, still goes.
    #[tokio::test]
    async fn a_simulated_basket_survives_a_restart_to_be_scored() {
        let pool = mem_pool().await;
        let ins = |token: &'static str, ts: String, shares: &'static str, basket: Option<&'static str>| {
            let pool = pool.clone();
            async move {
                sqlx::query(
                    "INSERT INTO open_positions
                     (ts, session_id, squadron_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price, basket_id, leg_index)
                     VALUES (?, 'session-old', 'btc-open', 'script:bx', ?, 'BTC ladder', 'YES', '0.42', ?, 1, 0, 'confirmed', NULL, ?, 0)"
                ).bind(ts).bind(token).bind(shares).bind(basket).execute(&pool).await.expect("insert");
            }
        };
        // A daily leg opened twenty hours ago is still a live hold.
        ins("tok-leg-a", Utc::now().to_rfc3339(), "5", Some("b-1")).await;
        ins("tok-leg-b", (Utc::now() - chrono::Duration::hours(20)).to_rfc3339(), "5", Some("b-1")).await;
        ins("tok-leg-old", (Utc::now() - chrono::Duration::hours(30)).to_rfc3339(), "5", Some("b-0")).await;
        ins("tok-leg-empty", Utc::now().to_rfc3339(), "0", Some("b-2")).await;
        ins("tok-single", Utc::now().to_rfc3339(), "5", None).await;
        // A basket the process died sending: one leg booked, one still sending.
        ins("tok-half", Utc::now().to_rfc3339(), "5", Some("b-half")).await;
        sqlx::query(
            "INSERT INTO script_basket_legs (basket_id, leg_index, squadron_id, script, token_id, market, side, price, shares, ghost_mode, state, ts)
             VALUES ('b-half', 1, 'btc-open', 'bx', 'tok-half-2', 'BTC 15 min', 'NO', '0.42', '5', 1, 'sending', ?)"
        ).bind(Utc::now().to_rfc3339()).execute(&pool).await.expect("insert leg");

        let closed = close_stale_ghost_positions(&pool, "session-new").await;
        assert_eq!(closed, 4, "the stale leg, the empty leg, the half-sent basket and the plain paper row go");
        let mut left = open_tokens(&pool).await;
        left.sort();
        assert_eq!(left, vec!["tok-leg-a".to_string(), "tok-leg-b".to_string()]);
        let sessions: Vec<String> = sqlx::query_scalar("SELECT DISTINCT session_id FROM open_positions")
            .fetch_all(&pool).await.unwrap();
        assert_eq!(sessions, vec!["session-new".to_string()], "re-stamped so this session's sweep reads them");
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_open(
        pool: &SqlitePool, strategy: &str, token: &str, market: &str, side: &str,
        entry: &str, shares: &str, cur: Option<&str>, status: &str,
    ) {
        sqlx::query(
            "INSERT INTO open_positions
             (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, chain_adopted, status, current_price)
             VALUES (?, 'test-sess', ?, ?, ?, ?, ?, ?, 0, 0, ?, ?)"
        )
        .bind(Utc::now().to_rfc3339())
        .bind(strategy).bind(token).bind(market).bind(side)
        .bind(entry).bind(shares).bind(status).bind(cur)
        .execute(pool).await.expect("insert open_position");
    }

    /// [B66] Two positions on markets with the same question text each get
    /// their own settlement row.
    ///
    /// Replays 2026-10-22 on production: Anchor lost the 7 PM ET hour (YES 0.40
    /// x5) and won the 8 PM hour (YES 0.22 x5) on two Kalshi markets with the
    /// same strike and so the same text. The 8 PM win matched the 7 PM loss on
    /// text, side and share count and was never booked; the balance was right
    /// and the trade log was not.
    #[tokio::test]
    async fn a_second_position_on_the_same_question_text_books_its_own_settlement() {
        let pool = mem_pool().await;
        let text = "Bitcoin price above $81,299.99?";
        insert_open(&pool, "AnchorStrategy", "KXBTCD-26OCT2219-T81299.99#yes", text, "YES",
                    "0.40", "5", Some("0.0005"), "confirmed").await;
        let mut marks = std::collections::HashMap::new();
        marks.insert("KXBTCD-26OCT2219-T81299.99#yes".to_string(), (Decimal::ZERO, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);

        insert_open(&pool, "AnchorStrategy", "KXBTCD-26OCT2220-T81299.99#yes", text, "YES",
                    "0.22", "5", Some("0.9995"), "confirmed").await;
        let mut marks = std::collections::HashMap::new();
        marks.insert("KXBTCD-26OCT2220-T81299.99#yes".to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);

        let rows: Vec<(Option<String>, String, String)> = sqlx::query_as(
            "SELECT token_id, reason, pnl FROM trades WHERE market = ? ORDER BY id"
        ).bind(text).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "both hours settle; the win must not be deduped against the loss");
        assert_eq!(rows[0].0.as_deref(), Some("KXBTCD-26OCT2219-T81299.99#yes"), "the row names its leg");
        assert!(rows[0].1.starts_with("Settlement (lost"), "7 PM: {:?}", rows[0].1);
        assert_eq!(rows[0].2.parse::<Decimal>().unwrap(), dec_of("-2.00"));
        assert_eq!(rows[1].0.as_deref(), Some("KXBTCD-26OCT2220-T81299.99#yes"));
        assert!(rows[1].1.starts_with("Settlement (won"), "8 PM: {:?}", rows[1].1);
        assert_eq!(rows[1].2.parse::<Decimal>().unwrap(), dec_of("3.90"));
    }

    /// [B66] The same position is still booked once.
    ///
    /// A row the sweep already wrote for THIS leg, and an unkeyed row another
    /// writer booked for it after it opened, both count. The dedup is keyed
    /// tighter, not removed.
    #[tokio::test]
    async fn a_settlement_already_booked_for_the_same_leg_is_not_booked_twice() {
        let pool = mem_pool().await;
        let text = "Bitcoin price above $81,299.99?";
        // The sweep's own earlier booking of this leg, re-adopted since.
        insert_open(&pool, "AnchorStrategy", "tok-same-leg", text, "YES", "0.40", "5", Some("0.9995"), "confirmed").await;
        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-same-leg".to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);
        insert_open(&pool, "AnchorStrategy", "tok-same-leg", text, "YES", "0.40", "5", Some("0.9995"), "confirmed").await;
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1,
                   "the re-adopted row is released");
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = ?")
            .bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "one settlement for one leg");

        // An unkeyed row written AFTER the position opened (another writer booked
        // this very position) still covers it.
        insert_open(&pool, "FairValueStrategy", "tok-unkeyed", text, "NO", "0.55", "8", Some("0.9995"), "confirmed").await;
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
             VALUES (?, 'FairValueStrategy', ?, 'NO', '0.55', '1', '8', '3.6', 'Settlement (won — cash settled)')"
        ).bind((Utc::now() + chrono::Duration::seconds(5)).to_rfc3339()).bind(text)
         .execute(&pool).await.unwrap();
        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-unkeyed".to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = ? AND side = 'NO'")
            .bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "the unkeyed later row already books this position");
    }

    /// [B66] An unkeyed settlement row written BEFORE the position opened is an
    /// earlier position on the same text, not this one: the pre-1.5.2 record of
    /// the previous hour must not swallow the next hour's result.
    #[tokio::test]
    async fn an_unkeyed_settlement_older_than_the_position_does_not_cover_it() {
        let pool = mem_pool().await;
        let text = "Bitcoin price above $81,299.99?";
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
             VALUES (?, 'AnchorStrategy', ?, 'YES', '0.40', '0', '5', '-2', 'Settlement (lost — cash settled)')"
        ).bind((Utc::now() - chrono::Duration::hours(1)).to_rfc3339()).bind(text)
         .execute(&pool).await.unwrap();
        insert_open(&pool, "AnchorStrategy", "tok-next-hour", text, "YES", "0.22", "5", Some("0.9995"), "confirmed").await;
        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-next-hour".to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);
        let pnls: Vec<String> = sqlx::query_scalar("SELECT pnl FROM trades WHERE market = ? ORDER BY id")
            .bind(text).fetch_all(&pool).await.unwrap();
        assert_eq!(pnls.len(), 2, "the legacy loss row and this hour's win");
        assert_eq!(pnls[1].parse::<Decimal>().unwrap(), dec_of("3.90"));
    }

    /// [B66] The leg, not the timestamp, decides once a row names one.
    #[test]
    fn a_settlement_row_covers_only_its_own_leg_or_an_unkeyed_later_booking() {
        let opened = Utc::now();
        let before = (opened - chrono::Duration::minutes(10)).to_rfc3339();
        let after = (opened + chrono::Duration::minutes(10)).to_rfc3339();
        assert!(settlement_row_covers(Some("leg-a"), &before, "leg-a", opened), "same leg, whenever written");
        assert!(!settlement_row_covers(Some("leg-b"), &after, "leg-a", opened), "another leg, whenever written");
        assert!(!settlement_row_covers(None, &before, "leg-a", opened), "unkeyed and older: a previous position");
        assert!(settlement_row_covers(None, &after, "leg-a", opened), "unkeyed and later: a booking of this one");
        assert!(settlement_row_covers(None, "not a time", "leg-a", opened), "unreadable: the old behavior");
    }

    /// [B169] Which holder a covering settlement row may stand for.
    #[test]
    fn a_keyed_settlement_row_covers_only_its_own_viper_or_an_adopted_lot() {
        assert!(settlement_row_same_owner(Some("leg"), "SniperStrategy", "SniperStrategy"), "same viper");
        assert!(!settlement_row_same_owner(Some("leg"), "SniperStrategy", "Script:my_closing_sniper"), "another viper's own position");
        assert!(settlement_row_same_owner(Some("leg"), "ChainAdopted", "SniperStrategy"), "adopted lot booked first");
        assert!(settlement_row_same_owner(Some("leg"), "SniperStrategy", "ChainAdopted"), "adopted lot booked second");
        assert!(settlement_row_same_owner(None, "ArbitrageStrategy", "FairValueStrategy"), "unkeyed: the old viper-blind rule");
    }

    /// [B169] Two vipers holding the same leg in the same size each book their
    /// settlement. Replays 2026-12-21 15:15 ET on production: Sniper and
    /// my_closing_sniper each held 10 NO on the same ETH 15-minute market;
    /// Sniper's row was booked and the script's was skipped as its duplicate.
    #[tokio::test]
    async fn two_vipers_on_the_same_leg_and_size_each_book_their_settlement() {
        let pool = mem_pool().await;
        let text = "ETH price up in next 15 mins? — Target Price: $1,477.45";
        let leg = "KXETH15M-26DEC211515-15#no";
        insert_open(&pool, "SniperStrategy", leg, text, "NO", "0.983", "10", Some("0.9995"), "confirmed").await;
        insert_open(&pool, "Script:my_closing_sniper", leg, text, "NO", "0.983", "10", Some("0.9995"), "confirmed").await;
        let mut marks = std::collections::HashMap::new();
        marks.insert(leg.to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 2);
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT strategy, token_id FROM trades WHERE market = ? ORDER BY id"
        ).bind(text).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "one settlement per viper: {rows:?}");
        let mut owners: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
        owners.sort();
        assert_eq!(owners, vec!["Script:my_closing_sniper", "SniperStrategy"]);
        assert!(rows.iter().all(|r| r.1.as_deref() == Some(leg)), "both rows name the leg");

        // Each viper's own row is still booked once: a second sweep over a
        // re-adopted copy of the script's position books nothing new.
        insert_open(&pool, "Script:my_closing_sniper", leg, text, "NO", "0.983", "10", Some("0.9995"), "confirmed").await;
        purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = ?")
            .bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "the script's settlement is not booked twice");
    }

    /// [B66] Two legs with identical price, size and result are two rows; the
    /// same leg twice is one.
    #[tokio::test]
    async fn the_settlement_fingerprint_tells_legs_apart_but_not_unkeyed_rows() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        let text = "Bitcoin price above $81,299.99?";
        let opened = Utc::now() - chrono::Duration::minutes(20);
        let write = |leg: Option<(&'static str, DateTime<Utc>)>| {
            let pool = pool.clone();
            let scope = scope.clone();
            async move {
                record_settlement_trade_for_token(
                    &pool, &scope, leg, "AnchorStrategy", text, "YES",
                    dec_of("0.28"), Decimal::ONE, dec_of("5"), dec_of("3.60"), Decimal::ZERO,
                    "Settlement (won — cash settled)", None,
                ).await
            }
        };
        assert_eq!(write(Some(("leg-9pm", opened))).await, SettlementWrite::Inserted);
        assert_eq!(write(Some(("leg-9pm", opened))).await, SettlementWrite::Duplicate, "same leg again");
        assert_eq!(write(Some(("leg-10pm", opened))).await, SettlementWrite::Inserted, "an identical win on the next hour's leg");
        assert_eq!(write(None).await, SettlementWrite::Duplicate, "an unkeyed writer matches the old way");
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = ?")
            .bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2);
    }

    /// [B66] A keyed write against the pre-1.5.2 record: an unkeyed row with
    /// the identical result is a duplicate only when it was written after this
    /// position opened. The review case: the 7 PM hour booked unkeyed before
    /// the upgrade, the 8 PM hour losing the same way after it.
    #[tokio::test]
    async fn a_keyed_write_is_not_a_duplicate_of_an_unkeyed_row_older_than_its_open() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        let text = "Bitcoin price on Oct 22, 2026? — $81,300 or above";
        let legacy_ts = Utc::now() - chrono::Duration::hours(1);
        sqlx::query(
            "INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
             VALUES (?, 'AnchorStrategy', ?, 'YES', '0.40', '0', '5', '-2.00', 'Settlement (lost — cash settled)')"
        ).bind(legacy_ts.to_rfc3339()).bind(text).execute(&pool).await.unwrap();

        let write = |opened: DateTime<Utc>| {
            let pool = pool.clone();
            let scope = scope.clone();
            async move {
                record_settlement_trade_for_token(
                    &pool, &scope, Some(("leg-8pm", opened)), "AnchorStrategy", text, "YES",
                    dec_of("0.40"), Decimal::ZERO, dec_of("5"), dec_of("-2.00"), Decimal::ZERO,
                    "Settlement (lost — cash settled)", None,
                ).await
            }
        };
        // Opened after the legacy row was written: a new position, booked.
        assert_eq!(write(legacy_ts + chrono::Duration::minutes(30)).await, SettlementWrite::Inserted);
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM trades WHERE market = ?")
            .bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "the next hour's identical loss is its own row");

        // A position opened BEFORE the legacy row was written is the one that
        // row booked (the pre-upgrade sweep wrote it unkeyed): still a duplicate.
        sqlx::query("DELETE FROM trades WHERE token_id = 'leg-8pm'").execute(&pool).await.unwrap();
        assert_eq!(write(legacy_ts - chrono::Duration::minutes(30)).await, SettlementWrite::Duplicate);
    }

    /// [B66] A simulated settlement on the same contract is not a booking of
    /// the real one. The sweep settles real rows only, and a ghost viper on the
    /// same leg writes a row with the same text, side and size by construction.
    #[tokio::test]
    async fn a_simulated_settlement_does_not_cover_a_real_position_on_the_same_leg() {
        let pool = mem_pool().await;
        let text = "Bitcoin price on Oct 22, 2026? — $81,300 or above";
        let mut ghost = TradeScope::shard_only("test");
        ghost.ghost = true;
        let opened = Utc::now() - chrono::Duration::minutes(20);
        insert_open(&pool, "AnchorStrategy", "tok-shared", text, "YES", "0.28", "5", Some("0.9995"), "confirmed").await;
        assert_eq!(record_settlement_trade_for_token(
            &pool, &ghost, Some(("tok-shared", opened)), "FairValueStrategy", text, "YES",
            dec_of("0.30"), Decimal::ONE, dec_of("5"), dec_of("3.50"), Decimal::ZERO,
            "Settlement (won — simulated)", None,
        ).await, SettlementWrite::Inserted);

        let mut marks = std::collections::HashMap::new();
        marks.insert("tok-shared".to_string(), (Decimal::ONE, Decimal::ZERO));
        assert_eq!(purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await, 1);
        let real: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM trades WHERE market = ? AND ghost = 0 AND strategy = 'AnchorStrategy'"
        ).bind(text).fetch_one(&pool).await.unwrap();
        assert_eq!(real, 1, "the real settlement is booked beside the simulated one");
    }

    /// [B67] The scoped fee stamp reaches one viper's row and no other.
    #[tokio::test]
    async fn the_scoped_entry_fee_stamp_lands_on_one_vipers_row() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        record_open_position_with_status(&pool, &scope, "btc-open", "AnchorStrategy", "tok-fee",
            "Bitcoin price above $81,299.99?", "YES", dec_of("0.28"), dec_of("5"), false, "pending").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "FairValueStrategy", "tok-fee",
            "Bitcoin price above $81,299.99?", "YES", dec_of("0.30"), dec_of("4"), false, "pending").await;
        set_open_position_entry_fee_scoped(&pool, "btc-open", "AnchorStrategy", "tok-fee", dec_of("0.0635")).await;
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT strategy, entry_fee FROM open_positions WHERE token_id = 'tok-fee' ORDER BY strategy"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows, vec![
            ("AnchorStrategy".to_string(), Some("0.0635".to_string())),
            ("FairValueStrategy".to_string(), None),
        ]);
    }

    /// The settlement-sweep candidate set carries only rows a venue actually
    /// confirmed holding: `pending` rows may be orders that never filled, and
    /// ghost rows hold nothing anywhere — asking a venue what either settled at
    /// can only fabricate a booking.
    #[tokio::test]
    async fn settlement_candidates_exclude_pending_and_ghost_rows() {
        let pool = mem_pool().await;
        insert_open(&pool, "MakerStrategy", "tok-confirmed", "M1", "YES", "0.40", "10", None, "confirmed").await;
        insert_open(&pool, "MakerStrategy", "tok-pending", "M2", "YES", "0.40", "10", None, "pending").await;
        insert_ghost_open(&pool, "ghost-sess", "tok-ghost").await;

        let tokens: std::collections::HashSet<String> = confirmed_open_positions(&pool)
            .await
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(tokens, std::collections::HashSet::from(["tok-confirmed".to_string()]),
            "only the venue-confirmed real row is a settlement candidate");
    }

    // An off-strategy exit (position vanished from wallet, no matching trade) is
    // booked to the ledger with an estimated P&L from the last mark.
    #[tokio::test]
    async fn off_strategy_sell_books_reconcile_trade() {
        let pool = mem_pool().await;
        insert_open(&pool, "MakerStrategy", "tok1", "MarketA", "YES", "0.33", "11.44", Some("0.40"), "confirmed").await;

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &std::collections::HashMap::new(), &std::collections::HashSet::new()).await;
        assert_eq!(purged, 1);

        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT reason, pnl FROM trades WHERE market = 'MarketA'")
                .fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1, "expected exactly one reconcile trade");
        assert!(rows[0].0.contains("ChainReconcile"), "reason was: {}", rows[0].0);
        // pnl = (0.40 - 0.33) * 11.44 = 0.8008
        let pnl: Decimal = rows[0].1.parse().unwrap();
        assert!((pnl - Decimal::new(8008, 4)).abs() < Decimal::new(1, 4), "pnl was: {}", pnl);
    }

    /// The dashboard's summary cards read `get_trade_stats`, not a reduce over
    /// `get_recent_trades`. This pins the difference that motivated the split:
    /// against the production btc shard on 2026-08-15, lifetime was 337 trades /
    /// −$74.48 while the squadron page (newest 60) showed −$15.91 and the trade
    /// log (newest 200) showed −$38.25.
    #[tokio::test]
    async fn trade_stats_cover_the_whole_history_not_just_the_recent_window() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        // Three −$10 losses in the distant past, then twelve +$1 wins. Explicit
        // timestamps because the recent-window query orders by `ts`, and rows
        // written in the same millisecond would order arbitrarily.
        //
        // The shape is the point: the newest 12 rows are all wins, so a card that
        // sums that window reports a profit while the account is down $18.
        let base = chrono::DateTime::parse_from_rfc3339("2026-08-01T00:00:00Z")
            .unwrap().with_timezone(&Utc);
        for i in 0..3 {
            record_trade_db(&pool, &scope, Decimal::new(5, 2), "S", &format!("Loss{i}"), "YES",
                Decimal::new(50, 2), Decimal::new(40, 2), Decimal::ONE,
                Decimal::new(-10, 0), "SL", Some(base + chrono::Duration::minutes(i))).await;
        }
        for i in 0..12 {
            record_trade_db(&pool, &scope, Decimal::new(5, 2), "S", &format!("Win{i}"), "YES",
                Decimal::new(50, 2), Decimal::new(60, 2), Decimal::ONE,
                Decimal::ONE, "TP", Some(base + chrono::Duration::hours(1) + chrono::Duration::minutes(i))).await;
        }

        let stats = get_trade_stats_for(&pool, false).await;
        assert_eq!(stats.count, 15);
        assert_eq!(stats.wins, 12);
        assert_eq!(stats.losses, 3);
        assert!((stats.realized_pnl - (-18.0)).abs() < 1e-9, "got {}", stats.realized_pnl);
        assert!((stats.fees - 0.75).abs() < 1e-9, "got {}", stats.fees);

        // The newest-N window the cards used to sum reports the opposite sign
        // once N excludes the losses.
        let window: f64 = get_recent_trades(&pool, 12).await.iter()
            .filter_map(|t| t.pnl.parse::<f64>().ok()).sum();
        assert!(window > 0.0, "the truncated window should look profitable: {window}");
        assert!(stats.realized_pnl < 0.0, "while the true lifetime figure is a loss");
    }

    /// [E88] With a window, only the trades booked inside it count; without
    /// one, the whole history. The boundary trade is in.
    #[tokio::test]
    async fn trade_stats_over_a_window_count_only_its_trades() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        let now = Utc::now();
        // A −$10 loss 30 hours ago, a +$2 win 5 hours ago.
        for (age_h, pnl) in [(30, Decimal::new(-10, 0)), (5, Decimal::new(2, 0))] {
            record_trade_db(&pool, &scope, Decimal::ZERO, "S", &format!("M{age_h}"), "YES",
                Decimal::new(50, 2), Decimal::new(60, 2), Decimal::ONE,
                pnl, "TP", Some(now - chrono::Duration::hours(age_h))).await;
        }
        let day = get_trade_stats_since(&pool, false, Some(&(now - chrono::Duration::hours(24)).to_rfc3339())).await;
        assert_eq!((day.count, day.wins, day.losses), (1, 1, 0));
        assert!((day.realized_pnl - 2.0).abs() < 1e-9, "got {}", day.realized_pnl);

        let all = get_trade_stats_since(&pool, false, None).await;
        assert_eq!(all.count, 2);
        assert!((all.realized_pnl + 8.0).abs() < 1e-9, "got {}", all.realized_pnl);

        let edge = (now - chrono::Duration::hours(5)).to_rfc3339();
        let from_edge = get_trade_stats_since(&pool, false, Some(&edge)).await;
        assert_eq!(from_edge.count, 1, "a trade booked exactly at the window start is inside it");
    }

    /// [E105] A strategy or side filter narrows the lifetime figures to that
    /// slice of the ledger: the viper's lifetime, not the loaded window's.
    #[tokio::test]
    async fn trade_stats_can_be_narrowed_to_a_strategy_and_a_side() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        let now = Utc::now();
        // Sniper: three YES wins and one NO loss; another viper: one YES win.
        let rows = [
            ("Script:my_closing_sniper", "YES", Decimal::new(15, 2)),
            ("Script:my_closing_sniper", "YES", Decimal::new(15, 2)),
            ("Script:my_closing_sniper", "yes", Decimal::new(15, 2)),
            ("Script:my_closing_sniper", "NO", Decimal::new(-988, 2)),
            ("AnchorStrategy", "YES", Decimal::new(330, 2)),
        ];
        for (i, (strategy, side, pnl)) in rows.iter().enumerate() {
            record_trade_db(&pool, &scope, Decimal::ZERO, strategy, &format!("M{i}"), side,
                Decimal::new(98, 2), Decimal::ONE, Decimal::new(10, 0),
                *pnl, "Settlement", Some(now - chrono::Duration::minutes(i as i64))).await;
        }
        let sniper = get_trade_stats_filtered(&pool, false, None, Some("Script:my_closing_sniper"), None).await;
        assert_eq!((sniper.count, sniper.wins, sniper.losses), (4, 3, 1));
        assert!((sniper.realized_pnl - (0.45 - 9.88)).abs() < 1e-9, "got {}", sniper.realized_pnl);

        let sniper_yes = get_trade_stats_filtered(&pool, false, None, Some("Script:my_closing_sniper"), Some("yes")).await;
        assert_eq!(sniper_yes.count, 3, "side matches case-insensitively on both ends");
        assert!((sniper_yes.realized_pnl - 0.45).abs() < 1e-9, "got {}", sniper_yes.realized_pnl);

        let any_no = get_trade_stats_filtered(&pool, false, None, None, Some("NO")).await;
        assert_eq!((any_no.count, any_no.losses), (1, 1));

        let all = get_trade_stats_filtered(&pool, false, None, None, None).await;
        assert_eq!(all.count, 5, "no filter is the whole ledger");
        let unknown = get_trade_stats_filtered(&pool, false, None, Some("NoSuchStrategy"), None).await;
        assert_eq!(unknown.count, 0);
    }

    /// Exactly-flat trades are neither wins nor losses. Folding them into either
    /// bucket would skew the win rate the squadron page displays.
    #[tokio::test]
    async fn flat_trades_are_excluded_from_both_win_and_loss_counts() {
        let pool = mem_pool().await;
        let scope = TradeScope::shard_only("test");
        for (market, pnl) in [("W", Decimal::ONE), ("L", Decimal::NEGATIVE_ONE), ("F", Decimal::ZERO)] {
            record_trade_db(&pool, &scope, Decimal::ZERO, "S", market, "YES",
                Decimal::new(50, 2), Decimal::new(50, 2), Decimal::ONE, pnl, "r", None).await;
        }
        let stats = get_trade_stats_for(&pool, false).await;
        assert_eq!((stats.count, stats.wins, stats.losses), (3, 1, 1));
    }

    // A position already booked (settlement or normal close) with matching shares is
    // NOT re-booked — protects against double-counting realized P&L.
    #[tokio::test]
    async fn already_booked_is_not_double_counted() {
        let pool = mem_pool().await;
        record_trade_db(&pool, &TradeScope::shard_only("test"), Decimal::ZERO, "MakerStrategy", "MarketB", "YES",
            Decimal::new(33, 2), Decimal::ONE, Decimal::new(1144, 2),
            Decimal::new(10, 2), "Settlement (auto-redeemed by Polymarket)", None).await;
        insert_open(&pool, "MakerStrategy", "tok2", "MarketB", "YES", "0.33", "11.44", Some("0.40"), "confirmed").await;

        purge_stale_open_positions(&pool, &HashSet::new(), &std::collections::HashMap::new(), &std::collections::HashSet::new()).await;

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE market = 'MarketB'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "must not add a second row for an already-booked position");
    }

    // A `pending` row still inside the in-flight grace window is neither purged nor
    // booked (it may be a never-filled resting order — booking would fabricate P&L).
    #[tokio::test]
    async fn pending_within_grace_is_untouched() {
        let pool = mem_pool().await;
        insert_open(&pool, "MakerStrategy", "tok3", "MarketC", "YES", "0.33", "11.44", Some("0.40"), "pending").await;

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &std::collections::HashMap::new(), &std::collections::HashSet::new()).await;
        assert_eq!(purged, 0);

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE market = 'MarketC'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0);
    }

    // A stale position with no usable mark (missing current_price) is still
    // purged, and still booked: no P&L is invented (the exit is the entry, so
    // the row nets to minus the entry fee) but the record of 11.44 shares that
    // left the wallet exists to be corrected. This pinned the opposite until
    // 2026-09-13, when the silent delete was the last of five misses on a
    // real GBoost round trip.
    #[tokio::test]
    async fn missing_mark_purges_with_a_booking_labeled_unknown() {
        let pool = mem_pool().await;
        insert_open(&pool, "MakerStrategy", "tok4", "MarketD", "YES", "0.33", "11.44", None, "confirmed").await;

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &std::collections::HashMap::new(), &std::collections::HashSet::new()).await;
        assert_eq!(purged, 1);

        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            "SELECT shares, exit_price, pnl, reason FROM trades WHERE market = 'MarketD'"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "11.44");
        assert_eq!(rows[0].1.parse::<Decimal>().unwrap(), Decimal::new(33, 2), "no price is invented: the exit is the entry");
        assert_eq!(rows[0].2.parse::<Decimal>().unwrap(), Decimal::ZERO, "a Maker fill paid no fee, so the row nets to nothing");
        assert!(rows[0].3.contains("exit price unknown"), "{}", rows[0].3);
    }

    // Resolution-time booking: both legs of a resolved arb pair are booked at their
    // settlement value ($1.00 winner / $0.00 loser) the moment chain-sync sees them
    // redeemable — so net P&L never dips while the winner awaits redemption.
    #[tokio::test]
    async fn redeemable_pair_books_both_legs_at_resolution() {
        let pool = mem_pool().await;
        insert_open(&pool, "ArbitrageStrategy", "tokY", "MarketE", "YES", "0.90", "15.003", Some("0.90"), "confirmed").await;
        insert_open(&pool, "ArbitrageStrategy", "tokN", "MarketE", "NO",  "0.09", "15",     Some("0.09"), "confirmed").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tokY".to_string(), (Decimal::new(9995, 4), Decimal::new(15003, 3))); // winner ~1.00
        marks.insert("tokN".to_string(), (Decimal::new(5, 4),    Decimal::new(15, 0)));    // loser ~0.00

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;
        assert_eq!(purged, 2);

        let rows: Vec<(String, String, String)> =
            sqlx::query_as("SELECT side, reason, pnl FROM trades WHERE market = 'MarketE' ORDER BY side DESC")
                .fetch_all(&pool).await.unwrap();
        assert_eq!(rows.len(), 2, "both legs must be booked");
        // YES: won → pnl = (1.00 − 0.90) × 15.003 = +1.5003
        assert!(rows[0].1.contains("won") && rows[0].1.contains("pending redemption"), "reason: {}", rows[0].1);
        assert_eq!(rows[0].2.parse::<Decimal>().unwrap(), Decimal::new(15003, 4));
        // NO: lost → pnl = (0.00 − 0.09) × 15 = −1.35
        assert!(rows[1].1.contains("lost") && rows[1].1.contains("pending redemption"), "reason: {}", rows[1].1);
        assert_eq!(rows[1].2.parse::<Decimal>().unwrap(), Decimal::new(-135, 2));
    }

    // The settlement-scoped dedup must NOT false-match an earlier same-market,
    // same-shares round-trip (e.g. a morning orphan flatten) — the 2026-07-15 bug
    // where the winning leg's +$1.50 settlement was silently dropped.
    #[tokio::test]
    async fn resolution_booking_ignores_prior_non_settlement_trades() {
        let pool = mem_pool().await;
        // Morning flatten: same market, same side, same 15 shares, reason ≠ Settlement.
        record_trade_db(&pool, &TradeScope::shard_only("test"), Decimal::ZERO, "ArbitrageStrategy", "MarketF", "YES",
            Decimal::new(90, 2), Decimal::new(89, 2), Decimal::new(15, 0),
            Decimal::new(-15, 2), "Orphan flatten (bid exit)", None).await;
        insert_open(&pool, "ArbitrageStrategy", "tokY2", "MarketF", "YES", "0.90", "15", Some("0.90"), "confirmed").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tokY2".to_string(), (Decimal::new(9995, 4), Decimal::new(15, 0)));

        purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;

        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM trades WHERE market = 'MarketF' AND reason LIKE 'Settlement%'"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "settlement must be booked despite the earlier flatten row");
    }

    // A redeemable row is booked and purged even while status='pending' — a
    // redeemable wallet holding proves the fill happened.
    #[tokio::test]
    async fn redeemable_pending_row_is_booked_and_purged() {
        let pool = mem_pool().await;
        insert_open(&pool, "ArbitrageStrategy", "tokP", "MarketG", "NO", "0.09", "15", Some("0.09"), "pending").await;

        let mut marks = std::collections::HashMap::new();
        marks.insert("tokP".to_string(), (Decimal::new(5, 4), Decimal::new(15, 0)));

        let purged = purge_stale_open_positions(&pool, &HashSet::new(), &marks, &HashSet::new()).await;
        assert_eq!(purged, 1);

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE market = 'MarketG'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
    }

    // ── FairValue stop counterfactual ────────────────────────────────────────

    fn stop_shadow_open(asset: &str, token: &str, kind: &str) -> FairValueStopShadowOpen {
        let stopped = Utc::now() - chrono::Duration::minutes(3);
        FairValueStopShadowOpen {
            asset: asset.into(), squadron_id: "btc-open".into(), condition_id: "cid-cf".into(),
            token_id: token.into(), market: "Bitcoin Up or Down - October 2, 3PM ET".into(), side: "YES".into(),
            opened_at: stopped - chrono::Duration::minutes(12), stopped_at: stopped,
            close_time: Some(stopped + chrono::Duration::minutes(40)),
            entry_price: 0.78, shares: 5.0, entry_fee: 0.06, stop_kind: kind.into(),
            stop_exit_price: 0.69, stop_exit_fee: 0.07, stop_pnl: -0.58, stop_pct: 0.12,
            floor_price: 0.5928, fair_at_stop: Some(0.81), bid_marked_at_stop: 0.68,
        }
    }

    /// The whole life of a counterfactual row: opened on a stop fill, followed
    /// (path flushed, floor latched once), scored at the resolution, and read
    /// back by the summary over scored rows only. A second row the venue never
    /// resolves is written off and counted, not summed; the summary of an asset
    /// with no rows reads zeros rather than failing to decode a NULL.
    #[tokio::test]
    async fn the_fairvalue_stop_counterfactual_round_trips() {
        let pool = mem_pool().await;
        let empty = fairvalue_stop_shadow_summary(&pool, "btc").await;
        assert_eq!((empty.open, empty.scored, empty.unresolved), (0, 0, 0));
        assert_eq!(empty.stop_pnl_sum, 0.0);

        let id = fairvalue_stop_shadow_open(&pool, &stop_shadow_open("btc", "tok-a", "percentage")).await
            .expect("the row is written");
        let open = fairvalue_stop_shadow_open_rows(&pool, "btc").await;
        assert_eq!(open.len(), 1);
        assert_eq!((open[0].id, open[0].status.as_str(), open[0].stop_kind.as_str()), (id, "open", "percentage"));
        assert!(open[0].floor_hit_at.is_none() && open[0].settle_price.is_none());
        assert!(fairvalue_stop_shadow_open_rows(&pool, "eth").await.is_empty(), "scoped to the asset");

        // Two flushes: the floor latches on the first and is not moved by the second.
        let t1 = Utc::now();
        assert!(fairvalue_stop_shadow_path(&pool, id, Some(0.59), Some(0.75), Some(t1), Some((t1, 0.59)), false).await);
        let t2 = t1 + chrono::Duration::seconds(5);
        assert!(fairvalue_stop_shadow_path(&pool, id, Some(0.40), Some(0.75), Some(t2), Some((t2, 0.40)), true).await);
        let r = &fairvalue_stop_shadow_open_rows(&pool, "btc").await[0];
        assert_eq!((r.min_bid_after, r.max_bid_after), (Some(0.40), Some(0.75)));
        assert_eq!(r.floor_hit_bid, Some(0.59), "first touch stays");
        assert_eq!(r.floor_hit_at.as_deref(), Some(t1.to_rfc3339().as_str()));
        assert!(r.live_reentered, "once flagged, stays flagged");
        assert!(!fairvalue_stop_shadow_path(&pool, id, None, None, None, None, false).await || r.live_reentered,
            "a later flush with the flag off does not clear it");

        assert!(fairvalue_stop_shadow_score(&pool, id, 1.0, "resolved", 1.04, -1.37).await);
        assert!(!fairvalue_stop_shadow_score(&pool, id, 1.0, "resolved", 1.04, -1.37).await, "scored once");
        assert!(fairvalue_stop_shadow_open_rows(&pool, "btc").await.is_empty());

        let id2 = fairvalue_stop_shadow_open(&pool, &stop_shadow_open("btc", "tok-b", "catastrophic")).await.unwrap();
        assert!(fairvalue_stop_shadow_abandon(&pool, id2).await);
        assert!(!fairvalue_stop_shadow_abandon(&pool, id2).await, "written off once");

        let s = fairvalue_stop_shadow_summary(&pool, "btc").await;
        assert_eq!((s.open, s.scored, s.unresolved), (0, 1, 1));
        assert_eq!((s.settled_won, s.settled_lost, s.settled_tied), (1, 0, 0));
        assert_eq!((s.floor_hits, s.reentered, s.scored_catastrophic), (1, 1, 0));
        assert!((s.stop_pnl_sum - -0.58).abs() < 1e-9, "scored rows only: {}", s.stop_pnl_sum);
        assert!((s.hold_pnl_sum - 1.04).abs() < 1e-9);
        assert!((s.hold_floor_pnl_sum - -1.37).abs() < 1e-9);
        assert!((s.stop_exit_fee_sum - 0.07).abs() < 1e-9, "the written-off row's fee is not summed");

        let rows = fairvalue_stop_shadow_rows(&pool, "btc", 10).await;
        assert_eq!(rows.iter().map(|r| r.id).collect::<Vec<_>>(), vec![id2, id], "newest first");
        assert_eq!(rows[0].status, "unresolved");
        assert_eq!(rows[0].settle_source.as_deref(), Some("unresolved"));
        assert_eq!(rows[1].status, "scored");
        assert_eq!(rows[1].settle_source.as_deref(), Some("resolved"));
        assert_eq!(rows[1].hold_pnl, Some(1.04));
    }
}

#[cfg(test)]
mod llm_squadron_scope_tests {
    use super::*;

    /// Every proposal must record which squadron it was reasoned about. Without
    /// it the audit trail, the inverse patch and the circuit breaker's revert
    /// all target the wrong config the moment two squadrons are tuned
    /// differently — and the advisor's applies were landing on a global record
    /// no patrol loop reads.
    #[tokio::test]
    async fn a_recorded_action_remembers_its_squadron() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("schema");

        sqlx::query(
            "INSERT INTO llm_actions
               (batch_id, session_id, ts, expires_at, model, tier, ghost_mode,
                field, from_value, to_value, clamped, reason, status, squadron_id)
             VALUES ('b','s',datetime('now'),datetime('now'),'m',2,1,
                     'maker_min_spread','0.04','0.05',0,'why','proposed','politics-open')"
        ).execute(&pool).await.expect("insert");

        let rows = fetch_llm_actions(&pool, 10).await;
        let row = rows.first().expect("row read back");
        assert_eq!(row.squadron_id.as_deref(), Some("politics-open"));
    }

    /// Rows written before the advisor became squadron-scoped keep NULL. They
    /// were applied to the global config and never reached a strategy, so
    /// attributing them to a squadron would be a fabrication — readers must be
    /// able to tell the two apart.
    #[tokio::test]
    async fn a_legacy_action_has_no_squadron() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("schema");

        sqlx::query(
            "INSERT INTO llm_actions
               (batch_id, session_id, ts, expires_at, model, tier, ghost_mode,
                field, from_value, to_value, clamped, reason, status)
             VALUES ('b','s',datetime('now'),datetime('now'),'m',1,1,
                     'maker_min_spread','0.04','0.05',0,'why','proposed')"
        ).execute(&pool).await.expect("insert");

        let rows = fetch_llm_actions(&pool, 10).await;
        assert_eq!(rows.first().expect("row").squadron_id, None);
    }
}

#[cfg(test)]
mod deployment_requeue_tests {
    use super::*;

    async fn pool_with_queue() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("schema");
        pool
    }

    async fn insert(pool: &SqlitePool, id: &str, status: &str) {
        sqlx::query(
            "INSERT INTO deployment_queue
             (id, market_id, market_type, raptors, vipers, viper_budgets, status, created_at)
             VALUES (?, 'KX-1', 'politics', '[]', '[]', '{}', ?, datetime('now'))"
        ).bind(id).bind(status).execute(pool).await.expect("insert");
    }

    async fn status_of(pool: &SqlitePool, id: &str) -> String {
        sqlx::query("SELECT status FROM deployment_queue WHERE id = ?")
            .bind(id).fetch_one(pool).await.expect("row")
            .try_get::<String, _>(0).expect("status")
    }

    /// A deployment task dies with the process but its row does not, and only
    /// 'pending' rows are ever picked up again. Without requeueing, an engine
    /// restart — which the Control Tower does for ordinary config changes —
    /// silently dropped every squadron the operator had deployed.
    #[tokio::test]
    async fn an_interrupted_deployment_returns_to_the_queue() {
        let pool = pool_with_queue().await;
        pools_map().lock().unwrap().insert("requeuetest".into(), pool.clone());
        let _ = DB_POOL.set(pool.clone());

        insert(&pool, "d-active", "active").await;
        insert(&pool, "d-processing", "processing").await;
        insert(&pool, "d-completed", "completed").await;
        insert(&pool, "d-failed", "failed").await;

        // The helper reads the primary pool; skip if another test claimed it.
        if DB_POOL.get().map(|p| std::ptr::eq(p, &pool)).unwrap_or(false) {
            requeue_interrupted_deployments().await;
        } else {
            sqlx::query("UPDATE deployment_queue SET status = 'pending' WHERE status IN ('active','processing')")
                .execute(&pool).await.expect("requeue");
        }

        assert_eq!(status_of(&pool, "d-active").await, "pending");
        assert_eq!(status_of(&pool, "d-processing").await, "pending");
        // Terminal states must not resurrect — a completed deployment coming
        // back would redeploy a market the operator already finished with.
        assert_eq!(status_of(&pool, "d-completed").await, "completed");
        assert_eq!(status_of(&pool, "d-failed").await, "failed");
    }

    /// A completed deployment carries the id of the squadron it produced.
    ///
    /// The runner records the id at spawn; the processor then writes `active`
    /// and, when the patrol ends, `completed`, both with no squadron id of
    /// their own. Those writes used to null the column — every row production
    /// ever wrote had `squadron_id IS NULL` — so the modal polling for it hung
    /// on a squadron that was up the whole time.
    #[tokio::test]
    async fn a_completed_deployment_keeps_the_squadron_it_produced() {
        let pool = pool_with_queue().await;
        insert(&pool, "d-helm", "pending").await;
        update_deployment_status_in(&pool, "d-helm", "processing", None, None).await.unwrap();
        assert_eq!(deployment_squadron_in(&pool, "d-helm").await, None, "not spawned yet");

        set_deployment_squadron_in(&pool, "d-helm", "helm-open-accept1").await.unwrap();
        update_deployment_status_in(&pool, "d-helm", "active", None, None).await.unwrap();
        assert_eq!(deployment_squadron_in(&pool, "d-helm").await.as_deref(), Some("helm-open-accept1"));

        update_deployment_status_in(&pool, "d-helm", "completed", None, None).await.unwrap();
        assert_eq!(status_of(&pool, "d-helm").await, "completed");
        assert_eq!(deployment_squadron_in(&pool, "d-helm").await.as_deref(), Some("helm-open-accept1"),
            "the completed write must not erase the id");

        // An explicit id on a status write still lands.
        update_deployment_status_in(&pool, "d-helm", "completed", Some("helm-open-renamed"), None).await.unwrap();
        assert_eq!(deployment_squadron_in(&pool, "d-helm").await.as_deref(), Some("helm-open-renamed"));
    }
}

#[cfg(test)]
mod venue_category_tests {
    use super::*;

    async fn seeded() -> SqlitePool {
        let pool = SqlitePoolOptions::new().max_connections(1)
            .connect("sqlite::memory:").await.expect("sqlite");
        init_schema(&pool).await.expect("schema");
        seed_market_taxonomy(&pool).await.expect("taxonomy");
        pool
    }

    /// A live Polymarket US football market. Its symbol is `atc-lal-…` — La
    /// Liga — which matches none of the symbol-token rules (nfl, nba, mlb, nhl,
    /// ncaa, ufc, soccer, tennis). Without the venue's own category it
    /// classified as `unknown`, so it lost the Sports Raptor and displayed as
    /// "US Retail Squadron" rather than "US Sports Squadron".
    #[tokio::test]
    async fn the_venue_category_rescues_an_unrecognized_sports_symbol() {
        let pool = seeded().await;
        let symbols = ["atc-lal-elc-fcb-2026-08-23-fcb#long", "atc-lal-elc-fcb-2026-08-23-fcb#short"];
        let title = "Will FC Barcelona win against Elche CF in the La Liga match scheduled for Aug 23, 2026?";

        // What the squadron asset gave us before: "US" matches no rule.
        assert_eq!(classify_market(&pool, "US", &symbols, title).await, "unknown");

        // What the venue itself reports.
        assert_eq!(classify_market(&pool, "sports", &symbols, title).await, "sports");
    }

    /// Sports markets carry a raptor that `unknown` does not, so this was a
    /// capability loss and not only a naming one.
    #[tokio::test]
    async fn sports_links_a_raptor_that_unknown_does_not() {
        let pool = seeded().await;
        let sports = raptors_for_class(&pool, "sports").await;
        let unknown = raptors_for_class(&pool, "unknown").await;
        assert!(sports.iter().any(|r| r == "sports"), "sports lost its raptor: {sports:?}");
        assert!(unknown.is_empty(), "unknown unexpectedly links raptors: {unknown:?}");
    }
}

#[cfg(test)]
mod helm_class_tests {
    use super::*;
    use crate::vipers::helm_impl::KIND as HELM;

    async fn seeded() -> SqlitePool {
        let pool = SqlitePoolOptions::new().max_connections(1)
            .connect("sqlite::memory:").await.expect("sqlite");
        init_schema(&pool).await.expect("schema");
        seed_market_taxonomy(&pool).await.expect("taxonomy");
        pool
    }

    /// The market an operator is most likely to take the helm of, and the one
    /// whose misclassification would be loudest in money and quietest in the
    /// log: a Bitcoin hourly. Its title matches the `bitcoin` slug rule, so left
    /// to the rules it is `crypto` and the squadron runs nine vipers.
    #[tokio::test]
    async fn a_helm_declaration_beats_a_crypto_market_s_own_rules() {
        let pool = seeded().await;
        // Intl token ids are decimal U256 strings: nothing for a symbol rule.
        let symbols = ["1125…hex", "7781…hex"];
        let title = "Bitcoin Up or Down - October 2, 3PM ET";

        // Premise: without a declaration this is crypto, by title.
        assert_eq!(classify_market(&pool, "", &symbols, title).await, "crypto");
        // And a venue that files it under Crypto says the same.
        assert_eq!(classify_market(&pool, "crypto", &symbols, title).await, "crypto");

        // The declaration resolves first, by category priority, before any
        // slug rule is consulted.
        assert_eq!(classify_market(&pool, HELM, &symbols, title).await, HELM);
    }

    /// Same for a market whose symbol a sports rule recognizes: the declared
    /// class, not the league token, decides.
    #[tokio::test]
    async fn a_helm_declaration_beats_a_sports_symbol_token() {
        let pool = seeded().await;
        let symbols = ["aec-nfl-lac-ten-2026#yes", "aec-nfl-lac-ten-2026#no"];
        assert_eq!(classify_market(&pool, "", &symbols, "Chargers at Titans").await, "sports");
        assert_eq!(classify_market(&pool, HELM, &symbols, "Chargers at Titans").await, HELM);
    }

    /// The whole point of the class: it carries exactly one viper and no
    /// raptor. A second viper here is the failure increment 1 exists to make
    /// impossible — a strategy with its own gates trading the operator's market.
    #[tokio::test]
    async fn the_helm_class_carries_exactly_one_viper_and_no_raptor() {
        let pool = seeded().await;
        assert_eq!(vipers_for_class(&pool, HELM).await, vec![HELM.to_string()]);
        assert!(raptors_for_class(&pool, HELM).await.is_empty());
        assert!(raptors_for_class_full(&pool, HELM).await.is_empty(), "not even a roadmapped raptor");
    }

    /// And no other class carries Helm: an operator deploying a sports or
    /// crypto squadron must not find an operator-intent viper on it.
    #[tokio::test]
    async fn no_other_class_carries_helm() {
        let pool = seeded().await;
        for class in ["crypto", "sports", "politics", "unknown"] {
            let vipers = vipers_for_class(&pool, class).await;
            assert!(!vipers.iter().any(|v| v == HELM), "{class} carries helm: {vipers:?}");
        }
    }

    /// `viper_kind` is the list the Setup view and the deploy budget router
    /// read; Helm must be in it or the class row above points at nothing.
    #[test]
    fn helm_is_a_seeded_viper_kind() {
        assert!(VIPER_KINDS.iter().any(|(id, _, _)| *id == HELM));
    }
}

#[cfg(test)]
mod deployed_class_tests {
    use super::*;

    async fn seeded_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("schema");
        seed_market_taxonomy(&pool).await.expect("taxonomy");
        pool
    }

    /// A Kalshi politics ticker carries nothing the symbol or slug rules
    /// recognize — "KXCITRINI-28JUL01" is not "election" or "senate". Without
    /// the operator's declared class such a market classified as "unknown",
    /// which is how a squadron someone deliberately deployed as politics ends up
    /// filed as something else.
    #[tokio::test]
    async fn a_declared_class_wins_over_an_unrecognizable_ticker() {
        let pool = seeded_pool().await;
        let symbols = ["KXCITRINI-28JUL01#yes", "KXCITRINI-28JUL01#no"];
        let title = "Who will win the Citrini Prize?";

        // Undeclared: nothing in the ticker or the title matches a rule.
        let derived = classify_market(&pool, "", &symbols, title).await;
        assert_ne!(derived, "politics", "test premise broken — this title is recognizable");

        // Declared: the category rule matches exactly, at the highest priority.
        let declared = classify_market(&pool, "politics", &symbols, title).await;
        assert_eq!(declared, "politics");
    }

    /// Declaring a class must not let an arbitrary asset name invent one. US
    /// wings pass "us" / "us-crypto" as their Custom asset name and must keep
    /// falling through to the symbol and slug rules exactly as before.
    #[tokio::test]
    async fn an_unrecognized_category_still_falls_through() {
        let pool = seeded_pool().await;
        let sports = ["aec-nfl-lac-ten-2026#yes", "aec-nfl-lac-ten-2026#no"];

        // "us" matches no category rule, so the nfl symbol token decides.
        assert_eq!(classify_market(&pool, "us", &sports, "Chargers at Titans").await, "sports");
        assert_eq!(
            classify_market(&pool, "us", &sports, "Chargers at Titans").await,
            classify_market(&pool, "", &sports, "Chargers at Titans").await,
            "declaring an unrecognized category changed the outcome",
        );
    }

    /// The classes an operator can deploy on Kalshi must have vipers, or the
    /// squadron registers and then does nothing — which looks identical to the
    /// deployment having been dropped.
    #[tokio::test]
    async fn every_deployable_class_has_runnable_vipers() {
        let pool = seeded_pool().await;
        for class in ["politics", "sports", "crypto", "unknown"] {
            let vipers = vipers_for_class(&pool, class).await;
            assert!(!vipers.is_empty(), "class '{class}' has no vipers");
            // Arbitrage and Maker are the venue-agnostic pair every class gets.
            for expected in ["arbitrage", "maker"] {
                assert!(
                    vipers.iter().any(|v| v == expected),
                    "class '{class}' is missing '{expected}' (has {vipers:?})",
                );
            }
        }
    }
}

#[cfg(test)]
mod pool_alias_tests {
    use super::*;

    /// A venue whose DB scope differs from its squadron's asset name must still
    /// resolve: the Control Tower queries by squadron asset, the pool is keyed by
    /// venue. Without the alias every such request returned "pool not available".
    #[tokio::test]
    async fn alias_resolves_to_the_target_pool() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        pools_map().lock().unwrap().insert("aliastest-venue".into(), pool);

        assert!(pool_for("aliastest-venue").is_some());
        assert!(pool_for("aliastest-underlying").is_none());

        alias_pool("aliastest-underlying", "aliastest-venue");
        assert!(pool_for("aliastest-underlying").is_some());
        assert!(pool_for("ALIASTEST-UNDERLYING").is_some(), "lookup is case-insensitive");

        // Aliases must not masquerade as separate databases in the asset picker.
        assert!(!available_assets().iter().any(|a| a == "aliastest-underlying"));

        // A dangling alias resolves to nothing rather than to the primary pool.
        alias_pool("aliastest-dangling", "aliastest-missing");
        assert!(pool_for("aliastest-dangling").is_none());
    }
}

#[cfg(test)]
mod llm_actions_tests {
    use super::*;
    use crate::helpers::llm_patch::{ProposalBatch, RejectedProposal, ValidatedChange};

    async fn mem_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        init_schema(&pool).await.expect("init schema");
        pool
    }

    fn sample_batch() -> ProposalBatch {
        ProposalBatch {
            accepted: vec![ValidatedChange {
                key: "arbitrage_profit_threshold".into(),
                from: serde_json::json!("0.01"),
                to: serde_json::json!("0.02"),
                clamped: false,
                delta_pct: Some(1.0),
                reason: "wider edge required".into(),
            }],
            rejected: vec![RejectedProposal {
                field: "not_a_field".into(),
                to: serde_json::json!(1),
                why: "unknown field (not in config schema)".into(),
            }],
        }
    }

    #[tokio::test]
    async fn batch_persists_proposed_and_rejected() {
        let pool = mem_pool().await;
        let ids = record_llm_action_batch(&pool, "b1", "test-model", 1, true, 1800, &sample_batch(), "btc-open").await;
        assert_eq!(ids.len(), 1);

        let all = fetch_llm_actions(&pool, 10).await;
        assert_eq!(all.len(), 2);
        assert!(all.iter().any(|a| a.status == "proposed" && a.field == "arbitrage_profit_threshold"));
        assert!(all.iter().any(|a| a.status == "rejected" && a.field == "not_a_field"));

        let pending = fetch_pending_llm_actions(&pool).await;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, ids[0]);
        assert!(pending[0].ghost_mode);
        assert_eq!(pending[0].tier, 1);
    }

    #[tokio::test]
    async fn status_lifecycle_and_inverse_patch() {
        let pool = mem_pool().await;
        let ids = record_llm_action_batch(&pool, "b2", "m", 2, false, 1800, &sample_batch(), "btc-open").await;
        let id = ids[0];

        assert!(update_llm_action_status(&pool, id, "approved", None, None).await);
        assert!(fetch_pending_llm_actions(&pool).await.is_empty());

        let inverse = r#"{"arbitrage_profit_threshold":"0.01"}"#;
        assert!(update_llm_action_status(&pool, id, "applied", Some("tier2 auto"), Some(inverse)).await);
        let row = fetch_llm_actions(&pool, 10).await.into_iter().find(|a| a.id == id).unwrap();
        assert_eq!(row.status, "applied");
        assert_eq!(row.inverse_patch.as_deref(), Some(inverse));

        // A later status change must not erase the stored inverse (COALESCE).
        assert!(update_llm_action_status(&pool, id, "reverted", Some("operator"), None).await);
        let row = fetch_llm_actions(&pool, 10).await.into_iter().find(|a| a.id == id).unwrap();
        assert_eq!(row.status, "reverted");
        assert_eq!(row.inverse_patch.as_deref(), Some(inverse));
    }

    #[tokio::test]
    async fn ttl_expiry_sweeps_only_stale_proposed() {
        let pool = mem_pool().await;
        // Already expired (negative TTL) + still fresh.
        record_llm_action_batch(&pool, "b3", "m", 1, true, -5, &sample_batch(), "btc-open").await;
        let fresh = record_llm_action_batch(&pool, "b4", "m", 1, true, 1800, &sample_batch(), "btc-open").await;

        assert_eq!(expire_stale_llm_actions(&pool).await, 1);
        let pending = fetch_pending_llm_actions(&pool).await;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, fresh[0]);

        let expired = fetch_llm_actions(&pool, 10).await
            .into_iter().find(|a| a.status == "expired").unwrap();
        assert_eq!(expired.status_detail.as_deref(), Some("TTL elapsed before approval"));
    }

    #[tokio::test]
    async fn outcome_recorded() {
        let pool = mem_pool().await;
        let ids = record_llm_action_batch(&pool, "b5", "m", 3, false, 1800, &sample_batch(), "btc-open").await;
        assert!(set_llm_action_outcome(&pool, ids[0], -0.42, "strategy PnL -$0.42 over 4h window").await);
        let row = fetch_llm_actions(&pool, 10).await.into_iter().find(|a| a.id == ids[0]).unwrap();
        assert_eq!(row.outcome_score, Some(-0.42));
    }

    #[tokio::test]
    async fn outcome_scoring_and_fewshot_queries() {
        let pool = mem_pool().await;
        let ids = record_llm_action_batch(&pool, "b6", "m", 2, false, 1800, &sample_batch(), "btc-open").await;
        let id = ids[0];

        // Applied with a P&L baseline → shows up as due once past the horizon.
        assert!(mark_llm_action_applied(&pool, id, "tier2 auto", r#"{"arbitrage_profit_threshold":"0.01"}"#, 10.0).await);
        let row = fetch_llm_action_by_id(&pool, id).await.unwrap();
        assert_eq!(row.pnl_at_apply, Some(10.0));

        // Horizon in the future → due now.
        let future = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        let due = fetch_llm_actions_needing_outcome(&pool, &future).await;
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id, id);
        // Horizon in the past → not yet due.
        let past = (Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
        assert!(fetch_llm_actions_needing_outcome(&pool, &past).await.is_empty());

        // Once scored it drops out of the due set and joins the few-shot corpus
        // (which also carries the validation-reject from the sample batch).
        assert!(set_llm_action_outcome(&pool, id, 2.5, "P&L +$2.50").await);
        assert!(fetch_llm_actions_needing_outcome(&pool, &future).await.is_empty());
        let fewshot = fetch_llm_fewshot_examples(&pool, 10).await;
        assert_eq!(fewshot.len(), 2);
        assert!(fewshot.iter().any(|a| a.id == id && a.outcome_score == Some(2.5)));
        assert!(fewshot.iter().any(|a| a.status == "rejected"));

        // Rate-limit counter sees the applied batch.
        let hour_ago = (Utc::now() - chrono::Duration::hours(1)).to_rfc3339();
        assert_eq!(count_llm_batches_applied_since(&pool, &hour_ago).await, 1);
    }
}

#[cfg(test)]
mod auto_deploy_dedupe_tests {
    use super::*;

    async fn queue_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE deployment_queue (
                id TEXT PRIMARY KEY, market_id TEXT NOT NULL, market_type TEXT NOT NULL,
                raptors TEXT NOT NULL, vipers TEXT NOT NULL, viper_budgets TEXT,
                status TEXT NOT NULL, name TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        ).execute(&pool).await.unwrap();
        pool
    }

    async fn row(pool: &SqlitePool, id: &str, class: &str, status: &str) {
        sqlx::query(
            "INSERT INTO deployment_queue (id, market_id, market_type, raptors, vipers, status)
             VALUES (?, 'MKT', ?, '[]', '[]', ?)"
        ).bind(id).bind(class).bind(status).execute(pool).await.unwrap();
    }

    /// The race this query exists for. Between the processor claiming a row and
    /// registering its squadron the class is in neither the pending queue nor
    /// the CAG, so deduping on 'pending' alone would seed a second squadron for
    /// a class that is already starting one.
    #[tokio::test]
    async fn a_claimed_deployment_still_counts_as_in_flight() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "processing").await;
        assert_eq!(deployment_classes_in_flight(&pool).await, vec!["politics"]);
    }

    #[tokio::test]
    async fn pending_and_active_both_count() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "pending").await;
        row(&pool, "d2", "sports", "active").await;
        let mut got = deployment_classes_in_flight(&pool).await;
        got.sort();
        assert_eq!(got, vec!["politics", "sports"]);
    }

    /// Terminal rows must NOT hold a class open, or the seeder would never
    /// replace a squadron whose market closed — which is the mechanism that
    /// keeps a class populated over time.
    #[tokio::test]
    async fn finished_and_failed_deployments_release_the_class() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "completed").await;
        row(&pool, "d2", "sports", "failed").await;
        assert!(deployment_classes_in_flight(&pool).await.is_empty());
    }

    /// A class is reported once however many rows it has accumulated, so the
    /// caller can compare against it directly.
    #[tokio::test]
    async fn a_class_is_reported_once_regardless_of_history() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "completed").await;
        row(&pool, "d2", "politics", "pending").await;
        row(&pool, "d3", "politics", "active").await;
        assert_eq!(deployment_classes_in_flight(&pool).await, vec!["politics"]);
    }

    /// A dismissed row must release its class and its market. Dismissing is an
    /// acknowledgement, not a pause: if it still counted as in-flight the
    /// operator would clear a failure and find the class silently barred from
    /// redeploying, with nothing on screen explaining why.
    #[tokio::test]
    async fn a_dismissed_deployment_releases_its_class_and_market() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "dismissed").await;
        assert!(deployment_classes_in_flight(&pool).await.is_empty());
        assert!(deployment_markets_in_flight(&pool).await.is_empty());
    }

    /// Retry puts a row back to 'pending', which is exactly what the processor
    /// collects — so a retried deployment needs no special handling anywhere.
    #[tokio::test]
    async fn a_retried_deployment_is_collectable_again() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "pending").await;
        assert_eq!(deployment_classes_in_flight(&pool).await, vec!["politics"]);
    }

    /// The operator's squadron name must survive the round trip through the
    /// queue. It is what gives a second squadron of a class its own id, config
    /// and positions, so losing it silently downgrades a named deploy into a
    /// collision with the squadron already running.
    #[tokio::test]
    async fn a_squadron_name_survives_the_queue() {
        let pool = queue_pool().await;
        sqlx::query(
            "INSERT INTO deployment_queue (id, market_id, market_type, raptors, vipers, status, name)
             VALUES ('d1', 'MKT', 'sports', '[]', '[]', 'pending', 'Scottie Scalper')"
        ).execute(&pool).await.unwrap();

        let name: String = sqlx::query_scalar("SELECT name FROM deployment_queue WHERE id = 'd1'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(name, "Scottie Scalper");
    }

    /// An unnamed deploy stores an empty name rather than NULL, so the reader
    /// does not have to distinguish "no name" from a missing column on a
    /// database that predates naming.
    #[tokio::test]
    async fn an_unnamed_deploy_stores_an_empty_name() {
        let pool = queue_pool().await;
        row(&pool, "d1", "sports", "pending").await;
        let name: String = sqlx::query_scalar("SELECT COALESCE(name, '') FROM deployment_queue WHERE id = 'd1'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(name, "");
    }

    /// A market with a live deployment must be reported, so a second squadron
    /// cannot be put on the same book to compete with the first.
    #[tokio::test]
    async fn a_live_deployment_holds_its_market() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "active").await;
        assert_eq!(deployment_markets_in_flight(&pool).await, vec!["MKT"]);
    }

    /// Once a deployment finishes the market is free again — otherwise standing
    /// a squadron down would permanently bar its market from being redeployed.
    #[tokio::test]
    async fn a_finished_deployment_releases_its_market() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "completed").await;
        row(&pool, "d2", "sports", "failed").await;
        assert!(deployment_markets_in_flight(&pool).await.is_empty());
    }

    /// The registry records a market's question and never its id, so this query
    /// is the only thing that can answer "is this market already deployed".
    /// Comparing a question against a ticker silently never matches.
    #[tokio::test]
    async fn markets_are_reported_by_id_not_question() {
        let pool = queue_pool().await;
        row(&pool, "d1", "politics", "active").await;
        let found = deployment_markets_in_flight(&pool).await;
        assert!(found.iter().any(|m| m == "MKT"));
        assert!(!found.iter().any(|m| m.contains(' ')), "ids, not questions");
    }

    /// Compared case-insensitively against squadron assets and market types,
    /// which reach the queue in whatever case the caller used.
    #[tokio::test]
    async fn classes_come_back_lowercased() {
        let pool = queue_pool().await;
        row(&pool, "d1", "Politics", "pending").await;
        assert_eq!(deployment_classes_in_flight(&pool).await, vec!["politics"]);
    }
}

#[cfg(test)]
mod squadron_column_migration_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// A database written before positions carried a squadron must gain the
    /// column and keep its rows. Losing them would strand real open positions:
    /// the engine would stop tracking a holding that still exists on-chain.
    #[tokio::test]
    async fn legacy_open_positions_survive_the_squadron_column() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        // Pre-migration shape: no squadron_id.
        sqlx::query(
            "CREATE TABLE open_positions (
                id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, session_id TEXT NOT NULL,
                strategy TEXT NOT NULL, token_id TEXT NOT NULL, market TEXT NOT NULL,
                side TEXT NOT NULL, entry_price TEXT NOT NULL, shares TEXT NOT NULL,
                ghost_mode INTEGER NOT NULL DEFAULT 0, chain_adopted INTEGER NOT NULL DEFAULT 0)"
        ).execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares)
             VALUES ('2026-08-23T00:00:00Z','s1','MakerStrategy','tok-1','BTC','YES','0.42','10')"
        ).execute(&pool).await.unwrap();

        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;

        let (squadron, shares): (String, String) = sqlx::query_as(
            "SELECT squadron_id, shares FROM open_positions WHERE token_id = 'tok-1'"
        ).fetch_one(&pool).await.unwrap();

        assert_eq!(shares, "10", "the legacy position was lost in migration");
        assert_eq!(squadron, "", "a legacy row must not be assigned to a guessed squadron");
    }

    /// A blank squadron means "written before squadrons were distinguished", so
    /// the insert guard treats it as matching. Otherwise the first write after
    /// an upgrade would add a SECOND row for a position already open, and the
    /// engine would double-count a holding it has not actually doubled.
    #[tokio::test]
    async fn a_legacy_row_still_blocks_a_duplicate_insert() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        sqlx::query(
            "INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, squadron_id)
             VALUES ('2026-08-23T00:00:00Z','s1','MakerStrategy','tok-1','BTC','YES','0.42','10','')"
        ).execute(&pool).await.unwrap();

        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "MakerStrategy", "tok-1", "BTC", "YES", dec!(0.42), dec!(10), false).await;

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-1'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1, "a legacy row was duplicated instead of matched");
    }

    /// Two squadrons holding the same token each get their own row — the
    /// persistence half of what PositionKey does in memory.
    #[tokio::test]
    async fn two_squadrons_each_get_a_row_for_the_same_token() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;

        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "MakerStrategy", "tok-1", "BTC", "YES", dec!(0.42), dec!(10), false).await;
        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-15m",  "MakerStrategy", "tok-1", "BTC", "YES", dec!(0.44), dec!(25), false).await;

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-1'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 2, "the second squadron's position was suppressed as a duplicate");
    }

    /// The same squadron topping up must NOT create a second row — the
    /// behavior the original dedupe existed for, which the squadron column
    /// must not weaken.
    #[tokio::test]
    async fn one_squadron_topping_up_does_not_duplicate() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;

        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "MakerStrategy", "tok-1", "BTC", "YES", dec!(0.42), dec!(10), false).await;
        record_open_position(&pool, &TradeScope::shard_only("test"), "btc-open", "MakerStrategy", "tok-1", "BTC", "YES", dec!(0.43), dec!(15), false).await;

        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM open_positions WHERE token_id = 'tok-1'")
            .fetch_one(&pool).await.unwrap();
        assert_eq!(n, 1);
    }
}

#[cfg(test)]
mod pnl_history_window_tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    /// The chart must see a full day, whatever the snapshot cadence.
    ///
    /// `get_pnl_history` used to return the newest `limit` rows inside a 24-hour
    /// cutoff. Snapshots land every few seconds, so 1000 rows covered under
    /// three hours — and the portfolio chart plots a trade marker only for
    /// trades between its oldest and newest snapshot, so anything older simply
    /// vanished. An overnight AMI run on 2026-08-26 showed neither of its two
    /// trades for exactly this reason.
    #[tokio::test]
    async fn history_spans_the_whole_day_not_just_the_newest_rows() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE pnl_snapshots (
                 id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
                 session_pnl TEXT NOT NULL, collateral TEXT NOT NULL, total_value TEXT)",
        ).execute(&pool).await.unwrap();

        // 20 hours of snapshots at a 6-second cadence — the observed rate.
        let start = Utc::now() - chrono::Duration::hours(20);
        for i in 0..12_000i64 {
            let ts = (start + chrono::Duration::seconds(i * 6)).to_rfc3339();
            sqlx::query("INSERT INTO pnl_snapshots (ts, session_pnl, collateral, total_value) VALUES (?,?,?,?)")
                .bind(&ts).bind("0").bind("100").bind("100")
                .execute(&pool).await.unwrap();
        }

        let rows = get_pnl_history(&pool, 1000, 24).await;
        assert!(!rows.is_empty(), "history must not be empty");
        assert!(rows.len() <= 1000, "must respect the point budget, got {}", rows.len());

        let oldest = rows.iter().map(|r| r.ts.clone()).min().unwrap();
        let newest = rows.iter().map(|r| r.ts.clone()).max().unwrap();
        let span = chrono::DateTime::parse_from_rfc3339(&newest).unwrap()
            - chrono::DateTime::parse_from_rfc3339(&oldest).unwrap();
        assert!(
            span.num_hours() >= 19,
            "history spans only {}h — a trade older than that would not be plottable",
            span.num_hours(),
        );
    }

    /// The window follows the hours the chart asked for, and the first
    /// snapshot's timestamp is what bounds the range control.
    ///
    /// The chart used to be fixed at 24 hours. An operator wanting the week
    /// or the month asks with `hours`, and the control greys out the windows
    /// the instance has not run long enough to fill, so both the window and
    /// the oldest timestamp have to be exact, not approximate.
    #[tokio::test]
    async fn history_window_follows_the_requested_hours() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE pnl_snapshots (
                 id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
                 session_pnl TEXT NOT NULL, collateral TEXT NOT NULL, total_value TEXT)",
        ).execute(&pool).await.unwrap();

        assert_eq!(first_pnl_snapshot_ts(&pool).await, None, "an empty shard has no first snapshot");

        let now = Utc::now();
        let old = (now - chrono::Duration::hours(50)).to_rfc3339();
        let mid = (now - chrono::Duration::hours(30)).to_rfc3339();
        let young = (now - chrono::Duration::hours(2)).to_rfc3339();
        for (ts, coll) in [(&old, "90"), (&mid, "95"), (&young, "100")] {
            sqlx::query("INSERT INTO pnl_snapshots (ts, session_pnl, collateral, total_value) VALUES (?,?,?,?)")
                .bind(ts).bind("0").bind(coll).bind(coll)
                .execute(&pool).await.unwrap();
        }

        let day = get_pnl_history(&pool, 1000, 24).await;
        assert_eq!(day.iter().map(|r| r.collateral.as_str()).collect::<Vec<_>>(), vec!["100"], "24 h shows only the young row");

        let two_days = get_pnl_history(&pool, 1000, 48).await;
        assert_eq!(two_days.iter().map(|r| r.collateral.as_str()).collect::<Vec<_>>(), vec!["100", "95"], "48 h adds the 30 h row, newest first");

        let week = get_pnl_history(&pool, 1000, 24 * 7).await;
        assert_eq!(week.len(), 3, "a week shows all three");

        // Out-of-range requests are clamped, never rejected: a zero or negative
        // window reads as one hour, an absurd one as the yearly cap.
        assert_eq!(get_pnl_history(&pool, 1000, 0).await.len(), 0, "one hour holds none of the rows");
        assert_eq!(get_pnl_history(&pool, 1000, i64::MAX).await.len(), 3, "the cap still covers everything");

        assert_eq!(first_pnl_snapshot_ts(&pool).await.as_deref(), Some(old.as_str()), "the first snapshot is the 50 h row");
    }
}

#[cfg(test)]
mod shard_scoping_tests {
    use super::*;

    /// An unscoped read must span every shard, not just the primary.
    ///
    /// `pool_for_opt(None)` returns the single primary pool. That is right on a
    /// venue sharded by underlying (intl: btc/eth/sol, primary btc) and wrong on
    /// one sharded by WING: Polymarket US opens us, us-crypto, us-politics and
    /// us-sports, every squadron writes to a wing, and nothing writes to `us`.
    ///
    /// On 2026-08-27 that hid 26 trades and $55 of realised P&L behind an empty
    /// trade log — the portfolio chart aggregates, so cash climbed on the
    /// dashboard with nothing to explain it.
    #[tokio::test]
    async fn an_unscoped_read_sees_every_shard() {
        for name in ["scopetest-us", "scopetest-us-sports", "scopetest-us-politics"] {
            init_shard(name, ":memory:", "test").await.ok();
        }
        let all = pools_for_opt(None);
        let mine = available_assets().iter().filter(|a| a.starts_with("scopetest-")).count();
        assert!(mine >= 3, "expected the test shards to register, saw {mine}");
        assert!(
            all.len() >= mine,
            "unscoped read returned {} pools but {mine} shards exist — a wing-sharded \
             venue would report an empty trade log",
            all.len(),
        );
    }

    /// A scoped read still returns exactly one shard, so per-asset views and the
    /// asset selector keep working.
    #[tokio::test]
    async fn a_scoped_read_returns_one_shard() {
        init_shard("scopetest-single", ":memory:", "test").await.ok();
        assert_eq!(pools_for_opt(Some("scopetest-single")).len(), 1);
    }

    /// An unknown asset yields nothing rather than silently falling back to the
    /// primary — a typo must not quietly return another squadron's trades.
    #[tokio::test]
    async fn an_unknown_asset_returns_no_pool() {
        assert!(pools_for_opt(Some("scopetest-does-not-exist")).is_empty());
    }
}

#[cfg(test)]
mod released_position_tests {
    use super::*;
    use crate::state::TradeScope;
    use rust_decimal_macros::dec;

    async fn mem_pool() -> SqlitePool {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        pool
    }

    /// The 2026-09-01 FairValue leg: the sweep booked and deleted its row, but
    /// nothing told the session map, so the $4.76 position kept counting
    /// against a $12 exposure cap for 29 minutes. A row the sweep deletes must
    /// be published so the map's owner can release it.
    #[tokio::test]
    async fn a_row_the_sweep_deletes_is_published_for_the_map_to_release() {
        let pool = mem_pool().await;
        let tok = "tok-b27-4798783897131821";
        record_open_position(&pool, &TradeScope::crypto("btc", "polymarket-intl", "btc"), "btc-open",
            "FairValueStrategy", tok, "Bitcoin Up or Down - September 1, 8PM ET", "NO",
            dec!(0.934), dec!(5.093297), false).await;
        let live = std::collections::HashSet::new();
        let mut resolved = std::collections::HashMap::new();
        resolved.insert(tok.to_string(), (dec!(1.0), Decimal::ZERO));
        let purged = purge_stale_open_positions(&pool, &live, &resolved, &std::collections::HashSet::new()).await;
        assert_eq!(purged, 1, "the settled row must be booked and deleted");
        assert!(released_positions_snapshot().contains_key(tok), "the deleted row's token must be published");
        assert!(released_positions_snapshot().contains_key(tok), "reading does not consume it [B99]");
    }

    /// [B99] 2026-11-08: the sniper's settled 15-minute leg stayed in the
    /// btc-open map for 45 minutes because a sibling squadron's tick drained
    /// the release first. Every loop must see it, and a position opened after
    /// the release on the same token is not the one that was booked.
    #[test]
    fn every_loop_releases_its_own_settled_entry_and_keeps_a_fresh_one() {
        use crate::state::{PositionKey, PositionMap};
        use crate::venues::core::MarketId;
        let tok = "KXBTC15M-B99TEST-15#no";
        let pos = |opened_at| crate::state::Position {
            shares: dec!(5), avg_entry: dec!(0.978), opened_at, close_time: None,
            market_name: String::new(), pair_token_id: MarketId::new(tok),
            fill_confirmed_at: None, paired_leg_token_id: None, entry_fee: Decimal::ZERO,
        };
        let held = pos(Utc::now() - chrono::Duration::seconds(120));
        let mut sibling: PositionMap = PositionMap::new();
        let mut owner: PositionMap = PositionMap::new();
        owner.insert(PositionKey::new("btc-open", "Script:my_closing_sniper", MarketId::new(tok)), held.clone());
        note_position_released(tok);
        assert!(release_swept_from_map(&mut sibling).is_empty(), "a loop holding nothing drops nothing");
        let dead = release_swept_from_map(&mut owner);
        assert_eq!(dead.len(), 1, "the owner still sees the release after a sibling read it");
        assert!(owner.is_empty());
        let fresh = pos(Utc::now() + chrono::Duration::seconds(5));
        owner.insert(PositionKey::new("btc-open", "Script:my_closing_sniper", MarketId::new(tok)), fresh);
        assert!(release_swept_from_map(&mut owner).is_empty(), "a position opened after the release stays");
    }

    /// Only the live pending row goes: a confirmed live row is a real holding
    /// the chain reconciles, and a ghost row has its own rotation path.
    #[tokio::test]
    async fn rotation_closes_only_the_live_pending_row_for_a_token() {
        let pool = mem_pool().await;
        let scope = TradeScope::crypto("btc", "polymarket-intl", "btc");
        record_open_position_with_status(&pool, &scope, "btc-open", "MakerStrategy", "tok-b31", "Bitcoin Up or Down - September 2, 12:00PM-4:00PM ET", "YES", dec!(0.48), dec!(16.67), false, "pending").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "FairValueStrategy", "tok-b31", "same market", "YES", dec!(0.50), dec!(10), false, "confirmed").await;
        record_open_position_with_status(&pool, &scope, "btc-open", "ArbitrageStrategy", "tok-b31", "same market", "YES", dec!(0.47), dec!(5), true, "pending").await;
        close_pending_open_position(&pool, "tok-b31").await;
        let left: Vec<(String, String, i64)> = sqlx::query_as(
            "SELECT strategy, COALESCE(status,'confirmed'), ghost_mode FROM open_positions WHERE token_id = 'tok-b31' ORDER BY strategy"
        ).fetch_all(&pool).await.unwrap();
        assert_eq!(left, vec![
            ("ArbitrageStrategy".to_string(), "pending".to_string(), 1),
            ("FairValueStrategy".to_string(), "confirmed".to_string(), 0),
        ]);
    }
}

#[cfg(test)]
mod exit_claim_and_operator_release_tests {
    use super::*;

    /// One exit per token: the second claim fails while the first is held, the
    /// claim is visible to others, and dropping it frees the token without
    /// touching another. Names are unique to this test because the set is
    /// process-wide.
    #[test]
    fn an_exit_claim_is_held_once_and_released_on_drop() {
        let (tok, other) = ("exit-claim-test-token", "exit-claim-test-other");
        assert!(!exit_claimed(tok), "nothing is claimed before the take");
        let first = ExitClaim::take(tok).expect("the first claim succeeds");
        assert!(ExitClaim::take(tok).is_none(), "a second claim on the same token fails");
        assert!(exit_claimed(tok), "the claim is visible");
        assert!(!exit_claimed(other), "another token is unaffected");
        drop(first);
        assert!(!exit_claimed(tok), "drop releases it");
        let again = ExitClaim::take(tok).expect("and the token can be claimed again");
        drop(again);
    }

    /// An operator release is keyed by strategy and token: the owning strategy
    /// consumes it exactly once, another strategy on the same token never sees
    /// it, and nothing is left behind.
    #[test]
    fn an_operator_release_is_consumed_once_by_its_own_strategy() {
        let (tok, a, b) = ("operator-release-test-token", "OperatorReleaseTestA", "OperatorReleaseTestB");
        let opened = Utc::now() - chrono::Duration::seconds(60);
        assert!(!take_operator_release(a, tok, opened), "nothing to consume before the note");
        note_operator_release(a, tok);
        assert!(!take_operator_release(b, tok, opened), "another strategy's guard on the same token is not released");
        assert!(take_operator_release(a, tok, opened), "the owning strategy consumes it");
        assert!(!take_operator_release(a, tok, opened), "exactly once");
    }

    /// A release only drops a guard opened before the operator closed: a
    /// position the same strategy opened on the token afterwards keeps its
    /// guard, and the stale entry ages out after the TTL.
    #[test]
    fn a_release_never_drops_a_guard_opened_after_it() {
        let (tok, a) = ("operator-release-age-test-token", "OperatorReleaseAgeTest");
        let released_at = Utc::now() - chrono::Duration::seconds(600);
        note_operator_release_at(a, tok, released_at);
        let newer = released_at + chrono::Duration::seconds(1);
        assert!(!take_operator_release(a, tok, newer), "a guard opened after the close is a new position");
        let older = released_at - chrono::Duration::seconds(1);
        assert!(take_operator_release(a, tok, older), "a guard opened before the close is the closed one");
        // Expired entries are pruned when the next release is noted.
        note_operator_release_at(a, tok, Utc::now() - chrono::Duration::seconds(OPERATOR_RELEASE_TTL_SECS + 1));
        note_operator_release("OperatorReleaseAgeTestOther", "operator-release-age-test-other");
        assert!(!take_operator_release(a, tok, older), "an entry older than the TTL is gone");
        assert!(take_operator_release("OperatorReleaseAgeTestOther", "operator-release-age-test-other", older));
    }
}

#[cfg(test)]
mod pnl_snapshot_index_tests {
    use super::*;

    /// The chart's queries seek on `idx_pnl_snapshots_ts` instead of scanning
    /// the table (146k rows on production 2026-11-03, growing ~8,700 a day).
    #[tokio::test]
    async fn the_chart_queries_use_the_ts_index() {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        let plan = |sql: &'static str| {
            let pool = pool.clone();
            async move {
                let q = format!("EXPLAIN QUERY PLAN {sql}");
                sqlx::query(&q)
                    .fetch_all(&pool).await.unwrap()
                    .iter().map(|r| r.get::<String, _>(3)).collect::<Vec<_>>().join(" / ")
            }
        };
        for sql in [
            "SELECT COUNT(*) FROM pnl_snapshots WHERE ts >= '2026-11-01'",
            "SELECT ts FROM pnl_snapshots WHERE ts >= '2026-11-01' ORDER BY ts DESC",
            "SELECT MIN(ts) FROM pnl_snapshots",
        ] {
            let p = plan(sql).await;
            assert!(p.contains("idx_pnl_snapshots_ts"), "{sql}: {p}");
            assert!(!p.contains("SCAN pnl_snapshots") || p.contains("USING"), "{sql}: {p}");
        }
    }

    /// [B177] Each lookup that used to scan its table uses its index.
    #[tokio::test]
    async fn the_lookups_that_scanned_use_their_index() {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        for (sql, index) in [
            ("SELECT * FROM config_history ORDER BY ts DESC LIMIT 50", "idx_config_history_ts"),
            ("SELECT * FROM llm_recommendations ORDER BY ts DESC LIMIT 10", "idx_llm_recommendations_ts"),
            ("SELECT sport_key, MAX(ts) FROM sports_line_ledger GROUP BY sport_key", "idx_sports_line_ledger_sport"),
            ("SELECT * FROM script_paper WHERE closed_at IS NULL AND squadron_id = 'a' AND script = 'b' ORDER BY id", "idx_script_paper_live"),
            ("SELECT * FROM trades WHERE market = 'a' ORDER BY ts DESC LIMIT 50", "idx_trades_market_ts"),
            ("SELECT 1 FROM trades WHERE token_id = 'a'", "idx_trades_token"),
            ("SELECT side FROM entries WHERE token_id = 'a' ORDER BY ts DESC LIMIT 1", "idx_entries_token_ts"),
        ] {
            let plan = sqlx::query(&format!("EXPLAIN QUERY PLAN {sql}")).fetch_all(&pool).await.unwrap()
                .iter().map(|r| r.get::<String, _>(3)).collect::<Vec<_>>().join(" / ");
            assert!(plan.contains(index), "{sql}: {plan}");
        }
    }
}

/// [B177] The engine's own files are in write-ahead-log mode.
#[cfg(test)]
mod wal_tests {
    use super::*;

    fn temp_db(name: &str) -> (std::path::PathBuf, String) {
        let dir = std::env::temp_dir().join(format!("dradis-wal-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("wal-dradis.db").to_str().unwrap().to_string();
        (dir, path)
    }

    /// A read left open (the chart's download, a backup) no longer holds up a
    /// commit, which is what the old mode did until the busy timeout; commits
    /// are still synced to disk.
    #[tokio::test]
    async fn an_open_read_does_not_hold_up_a_write() {
        let (dir, path) = temp_db("read");
        let pool = open_shard_pool(&path).await.unwrap();
        init_schema(&pool).await.unwrap();
        run_migrations(&pool).await;
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode").fetch_one(&pool).await.unwrap();
        let sync: i64 = sqlx::query_scalar("PRAGMA synchronous").fetch_one(&pool).await.unwrap();
        assert_eq!((mode.as_str(), sync), ("wal", 2));

        let mut reader = pool.acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *reader).await.unwrap();
        let _: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM config").fetch_one(&mut *reader).await.unwrap();
        let write = sqlx::query("INSERT INTO config (key, value, updated_at) VALUES ('wal-test', '1', 'now')").execute(&pool);
        tokio::time::timeout(std::time::Duration::from_secs(2), write).await
            .expect("the write waited for the read").expect("the write failed");
        sqlx::query("COMMIT").execute(&mut *reader).await.unwrap();
        drop(reader);
        pool.close().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A file from an older engine is switched in place with its rows, and a
    /// reader that opens it read-only (the config seeder, the deploy check)
    /// still can after the engine has closed it.
    #[tokio::test]
    async fn an_old_file_is_switched_in_place_and_stays_readable() {
        let (dir, path) = temp_db("old");
        let old = SqlitePoolOptions::new().max_connections(1).connect(&format!("sqlite://{path}?mode=rwc")).await.unwrap();
        init_schema(&old).await.unwrap();
        sqlx::query("INSERT INTO config (key, value, updated_at) VALUES ('kept', '1', 'now')").execute(&old).await.unwrap();
        let before: String = sqlx::query_scalar("PRAGMA journal_mode").fetch_one(&old).await.unwrap();
        assert_eq!(before, "delete");
        old.close().await;

        open_shard_pool(&path).await.unwrap().close().await;
        let ro = SqlitePoolOptions::new().max_connections(1).connect(&format!("sqlite://{path}?mode=ro")).await.unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode").fetch_one(&ro).await.unwrap();
        let kept: String = sqlx::query_scalar("SELECT value FROM config WHERE key = 'kept'").fetch_one(&ro).await.unwrap();
        assert_eq!((mode.as_str(), kept.as_str()), ("wal", "1"));
        ro.close().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The engine exits without closing its pools. What it committed is still
    /// there at the next start, which folds the log back into the file.
    #[tokio::test]
    async fn commits_survive_an_exit_without_a_close() {
        let (dir, path) = temp_db("crash");
        let pool = open_shard_pool(&path).await.unwrap();
        init_schema(&pool).await.unwrap();
        sqlx::query("INSERT INTO config (key, value, updated_at) VALUES ('kept', '1', 'now')").execute(&pool).await.unwrap();
        // The files as a killed process leaves them.
        let after = dir.join("after-dradis.db").to_str().unwrap().to_string();
        std::fs::copy(&path, &after).unwrap();
        std::fs::copy(format!("{path}-wal"), format!("{after}-wal")).unwrap();
        assert!(std::fs::metadata(format!("{after}-wal")).unwrap().len() > 0, "the commit was still in the log");

        let next = open_shard_pool(&after).await.unwrap();
        assert_eq!(std::fs::metadata(format!("{after}-wal")).unwrap().len(), 0, "the start folds the log in");
        let kept: String = sqlx::query_scalar("SELECT value FROM config WHERE key = 'kept'").fetch_one(&next).await.unwrap();
        assert_eq!(kept, "1");
        next.close().await;
        pool.close().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Another process holding the file keeps the old mode for this start; it
    /// must not stop the engine from opening its database.
    #[tokio::test]
    async fn a_held_file_still_opens() {
        let (dir, path) = temp_db("held");
        let other = SqlitePoolOptions::new().max_connections(1).connect(&format!("sqlite://{path}?mode=rwc")).await.unwrap();
        init_schema(&other).await.unwrap();
        let mut held = other.acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *held).await.unwrap();
        let _: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM config").fetch_one(&mut *held).await.unwrap();
        let pool = open_shard_pool(&path).await.expect("opens in its old mode");
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM config").fetch_one(&pool).await.unwrap();
        assert_eq!(n, 0);
        sqlx::query("COMMIT").execute(&mut *held).await.unwrap();
        drop(held);
        pool.close().await;
        other.close().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[cfg(test)]
mod pair_netting_table_tests {
    use super::*;

    /// Both one-signed-holding venues net a bought pair into cash; observed
    /// live on Kalshi 2026-11-17 and on Polymarket US 2026-12-15.
    #[test]
    fn netting_venues_are_marked_as_netting() {
        assert!(matches!(venue_pair_netting(crate::state::KALSHI_VENUE), PairNetting::Nets));
        assert!(matches!(venue_pair_netting(crate::state::US_VENUE), PairNetting::Nets));
        assert!(matches!(venue_pair_netting(crate::state::INTL_VENUE), PairNetting::Separate));
        assert!(matches!(venue_pair_netting("some-new-venue"), PairNetting::Unobserved));
    }
}

#[cfg(test)]
mod netted_guard_resize_tests {
    use super::*;
    use crate::state::{Position, PositionKey, PositionMap};
    use crate::venues::core::MarketId;
    use rust_decimal_macros::dec;

    fn guard(map: &mut PositionMap, squadron: &str, token: &str, shares: Decimal) {
        map.insert(PositionKey::new(squadron, "ArbitrageStrategy", MarketId::new(token)), Position {
            shares, avg_entry: dec!(0.40), opened_at: Utc::now() - chrono::Duration::seconds(5), close_time: None,
            market_name: "m".into(), pair_token_id: MarketId::new(token), fill_confirmed_at: Some(Utc::now()),
            paired_leg_token_id: None, entry_fee: dec!(0.10),
        });
    }

    /// A partly netted leg's guard shrinks to its row, in its own squadron
    /// only, once; a guard opened after the booking is a new position.
    #[test]
    fn a_partly_netted_leg_shrinks_its_guard_once() {
        let tok = "resize-test-M#yes";
        let mut mine = PositionMap::new();
        let mut other = PositionMap::new();
        guard(&mut mine, "sq-a", tok, dec!(10));
        guard(&mut other, "sq-b", tok, dec!(10));
        note_netted_guard_resize("sq-a", "ArbitrageStrategy", tok, dec!(6), dec!(0.06));
        assert!(apply_netted_guard_resizes(&mut other).is_empty(), "another squadron's guard is untouched");
        let done = apply_netted_guard_resizes(&mut mine);
        assert_eq!(done.len(), 1);
        let g = mine.get(&PositionKey::new("sq-a", "ArbitrageStrategy", MarketId::new(tok))).unwrap();
        assert_eq!((g.shares, g.entry_fee), (dec!(6), dec!(0.06)));
        assert!(apply_netted_guard_resizes(&mut mine).is_empty(), "applied once");
    }
}
