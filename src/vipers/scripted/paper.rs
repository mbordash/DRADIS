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

//! The paper ledger: where a scripted viper trades while its Live switch is off.
//!
//! Nothing here reaches the order path, the position map or the `trades`
//! table, so paper results can never be mixed into real ones, on any venue,
//! whether the instance is live or simulated. That is why it exists: the
//! dispatcher has no notion of one viper simulating while the instance trades
//! real money.
//!
//! The fills are a taker's: an entry fills at the ask, up to the size shown
//! there, and pays the venue's taker fee; an exit fills at the bid and pays it
//! again; a take-profit is watched and sold as a taker once the bid reaches
//! it. A position still open after its market closes is scored at the venue's
//! own resolution (no fee), through the resolver every venue installs.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use chrono::{DateTime, Utc};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::{Row, SqlitePool};

/// First resolution probe this long after the stated close.
pub const SETTLE_GRACE_SECS: i64 = 60;
/// One probe per token this often while unresolved.
pub const PROBE_SECS: u64 = 60;
/// Past this, an unresolved row is closed unscored.
pub const GIVE_UP_SECS: i64 = 24 * 3600;

#[derive(Debug, Clone, Serialize)]
pub struct PaperRow {
    pub id: i64,
    pub script: String,
    pub squadron_id: String,
    pub condition_id: String,
    pub token_id: String,
    pub market: String,
    pub side: String,
    pub opened_at: DateTime<Utc>,
    pub close_time: Option<DateTime<Utc>>,
    pub entry_price: Decimal,
    pub shares: Decimal,
    pub entry_fee: Decimal,
    pub take_profit: Option<Decimal>,
    pub entry_reason: String,
    pub script_hash: String,
    pub closed_at: Option<DateTime<Utc>>,
    pub exit_price: Option<Decimal>,
    pub exit_fee: Option<Decimal>,
    pub exit_reason: Option<String>,
    pub close_hash: Option<String>,
    pub pnl: Option<Decimal>,
    /// [E130] The basket this row is a leg of, and its place in it; `None`
    /// on a single buy.
    pub basket_id: Option<String>,
    pub leg_index: Option<i64>,
    /// [E130] The coin of the leg's own market, when it differs from the
    /// squadron's (an ETH leg of a basket decided on btc-open).
    pub leg_asset: Option<String>,
    pub leg_book_age_ms: Option<i64>,
}

impl PaperRow {
    pub fn cost(&self) -> Decimal { self.entry_price * self.shares + self.entry_fee }
}

fn f(d: Decimal) -> f64 { d.to_f64().unwrap_or(0.0) }
fn dec(x: f64) -> Decimal { Decimal::from_f64(x).unwrap_or_default().round_dp(6) }
fn ts(s: Option<String>) -> Option<DateTime<Utc>> {
    s.and_then(|s| DateTime::parse_from_rfc3339(&s).ok()).map(|t| t.with_timezone(&Utc))
}

fn row(r: &sqlx::sqlite::SqliteRow) -> PaperRow {
    PaperRow {
        id: r.get("id"),
        script: r.get("script"),
        squadron_id: r.get("squadron_id"),
        condition_id: r.get("condition_id"),
        token_id: r.get("token_id"),
        market: r.get("market"),
        side: r.get("side"),
        opened_at: ts(r.get("opened_at")).unwrap_or_else(Utc::now),
        close_time: ts(r.get("close_time")),
        entry_price: dec(r.get("entry_price")),
        shares: dec(r.get("shares")),
        entry_fee: dec(r.get("entry_fee")),
        take_profit: r.get::<Option<f64>, _>("take_profit").map(dec),
        entry_reason: r.get("entry_reason"),
        script_hash: r.get("script_hash"),
        closed_at: ts(r.get("closed_at")),
        exit_price: r.get::<Option<f64>, _>("exit_price").map(dec),
        exit_fee: r.get::<Option<f64>, _>("exit_fee").map(dec),
        exit_reason: r.get("exit_reason"),
        close_hash: r.get("close_hash"),
        pnl: r.get::<Option<f64>, _>("pnl").map(dec),
        basket_id: r.try_get("basket_id").ok().flatten(),
        leg_index: r.try_get("leg_index").ok().flatten(),
        leg_asset: r.try_get("leg_asset").ok().flatten(),
        leg_book_age_ms: r.try_get("leg_book_age_ms").ok().flatten(),
    }
}

pub async fn insert(pool: &SqlitePool, asset: &str, r: &PaperRow) -> Option<i64> {
    sqlx::query(
        "INSERT INTO script_paper (script, asset, squadron_id, condition_id, token_id, market, side,
            opened_at, close_time, entry_price, shares, entry_fee, take_profit, entry_reason, script_hash)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    .bind(&r.script).bind(asset.to_lowercase()).bind(&r.squadron_id).bind(&r.condition_id)
    .bind(&r.token_id).bind(&r.market).bind(&r.side).bind(r.opened_at.to_rfc3339())
    .bind(r.close_time.map(|t| t.to_rfc3339())).bind(f(r.entry_price)).bind(f(r.shares))
    .bind(f(r.entry_fee)).bind(r.take_profit.map(f)).bind(&r.entry_reason).bind(&r.script_hash)
    .execute(pool).await.ok().map(|x| x.last_insert_rowid())
}

/// [E130] Write every leg of a basket, or none: one transaction. Returns the
/// row ids in leg order.
pub async fn insert_basket(pool: &SqlitePool, asset: &str, legs: &[PaperRow]) -> Option<Vec<i64>> {
    let mut tx = pool.begin().await.ok()?;
    let mut ids = Vec::with_capacity(legs.len());
    for r in legs {
        let id = sqlx::query(
            "INSERT INTO script_paper (script, asset, squadron_id, condition_id, token_id, market, side,
                opened_at, close_time, entry_price, shares, entry_fee, take_profit, entry_reason, script_hash,
                basket_id, leg_index, leg_asset, leg_book_age_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        .bind(&r.script).bind(asset.to_lowercase()).bind(&r.squadron_id).bind(&r.condition_id)
        .bind(&r.token_id).bind(&r.market).bind(&r.side).bind(r.opened_at.to_rfc3339())
        .bind(r.close_time.map(|t| t.to_rfc3339())).bind(f(r.entry_price)).bind(f(r.shares))
        .bind(f(r.entry_fee)).bind(r.take_profit.map(f)).bind(&r.entry_reason).bind(&r.script_hash)
        .bind(&r.basket_id).bind(r.leg_index).bind(&r.leg_asset).bind(r.leg_book_age_ms)
        .execute(&mut *tx).await.ok()?.last_insert_rowid();
        ids.push(id);
    }
    tx.commit().await.ok()?;
    Some(ids)
}

pub async fn close(pool: &SqlitePool, id: i64, exit_price: Decimal, exit_fee: Decimal,
                   reason: &str, close_hash: &str, pnl: Option<Decimal>) -> bool {
    sqlx::query(
        "UPDATE script_paper SET closed_at = ?, exit_price = ?, exit_fee = ?, exit_reason = ?,
            close_hash = ?, pnl = ? WHERE id = ? AND closed_at IS NULL"
    )
    .bind(Utc::now().to_rfc3339()).bind(f(exit_price)).bind(f(exit_fee)).bind(reason)
    .bind(close_hash).bind(pnl.map(f)).bind(id)
    .execute(pool).await.is_ok_and(|x| x.rows_affected() == 1)
}

pub async fn set_take_profit(pool: &SqlitePool, id: i64, tp: Decimal) -> bool {
    sqlx::query("UPDATE script_paper SET take_profit = ? WHERE id = ? AND closed_at IS NULL")
        .bind(f(tp)).bind(id).execute(pool).await.is_ok()
}

pub async fn open_rows(pool: &SqlitePool, squadron: &str, script: &str) -> Vec<PaperRow> {
    sqlx::query("SELECT * FROM script_paper WHERE closed_at IS NULL AND squadron_id = ? AND script = ? ORDER BY id")
        .bind(squadron).bind(script)
        .fetch_all(pool).await.unwrap_or_default().iter().map(row).collect()
}

/// [E130] Add the legs a row limit cut off from any basket among `rows`
/// (newest first by id, so only the oldest basket can be cut).
async fn complete_baskets(pool: &SqlitePool, mut rows: Vec<PaperRow>) -> Vec<PaperRow> {
    let Some(b) = rows.last().and_then(|r| r.basket_id.clone()) else { return rows };
    let have: Vec<i64> = rows.iter().map(|r| r.id).collect();
    let rest = sqlx::query("SELECT * FROM script_paper WHERE basket_id = ? ORDER BY id DESC")
        .bind(&b).fetch_all(pool).await.unwrap_or_default();
    rows.extend(rest.iter().map(row).filter(|r| !have.contains(&r.id)));
    rows
}

/// The most recent rows of one script, newest first, for the page.
pub async fn recent(pool: &SqlitePool, script: &str, limit: i64) -> Vec<PaperRow> {
    let rows = sqlx::query("SELECT * FROM script_paper WHERE script = ? ORDER BY id DESC LIMIT ?")
        .bind(script).bind(limit.clamp(1, 1000))
        .fetch_all(pool).await.unwrap_or_default().iter().map(row).collect();
    complete_baskets(pool, rows).await
}

/// The most recent rows of every script, deleted ones included, newest first,
/// for the Trade Log. Open rows come first in time order like the rest.
pub async fn recent_all(pool: &SqlitePool, limit: i64) -> Vec<PaperRow> {
    recent_where(pool, None, None, limit).await
}

/// [B126] The newest `per_window` rows OF EACH SCRIPT ON EACH ASSET, newest
/// first, narrowed in SQL to one script and/or one asset (the ledger's own
/// `asset` column: the coin or class the squadron flew). The window is per
/// script and coin because the Trade Log used to take the newest N rows of
/// the whole ledger: three busy scripts writing ~150 rows a day pushed a quiet
/// one out of view within a day, and it looked as if a deploy had lost its
/// paper trades. Nothing was lost; the ledger keeps every row.
pub async fn recent_where(pool: &SqlitePool, script: Option<&str>, asset: Option<&str>, per_window: i64) -> Vec<PaperRow> {
    // [E130] Plus every leg of a basket the window cut, so a basket is never
    // served in part.
    sqlx::query(
        "WITH picked AS (
            SELECT id, basket_id FROM (
                SELECT id, basket_id, ROW_NUMBER() OVER (PARTITION BY script, asset ORDER BY id DESC) AS rn
                  FROM script_paper
                 WHERE (?1 IS NULL OR script = ?1) AND (?2 IS NULL OR asset = ?2)
             ) WHERE rn <= ?3
         )
         SELECT * FROM script_paper
          WHERE id IN (SELECT id FROM picked)
             OR basket_id IN (SELECT basket_id FROM picked WHERE basket_id IS NOT NULL)
          ORDER BY id DESC"
    )
        .bind(script).bind(asset).bind(per_window.clamp(1, 1000))
        .fetch_all(pool).await.unwrap_or_default().iter().map(row).collect()
}

/// [B177] One paper trade as the Portfolio chart draws it: a closed, scored row
/// at its close, or an open row at its open. Only what the marker and its
/// tooltip show. The chart used to load `recent_where`'s full rows (14.7 MB
/// every half minute on production 2026-12-26) and drop most of each.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Marker {
    pub id: i64,
    pub ts: String,
    pub open: bool,
    pub script: String,
    pub market: String,
    pub side: String,
    pub entry_price: f64,
    pub shares: f64,
    pub pnl: Option<f64>,
    pub reason: Option<String>,
}

/// [B177] The chart's markers since `since` (an RFC 3339 UTC instant), newest
/// first, at most `per_window` per script per coin like the Trade Log's window
/// (B126). The second value is true when some script had more than that inside
/// the window, so the chart can say older ones have no marker. A row closed
/// unscored has nothing to draw and does not use up the window. An error is
/// returned, not read as "no paper trades".
pub async fn markers(pool: &SqlitePool, since: &str, per_window: i64) -> Result<(Vec<Marker>, bool), sqlx::Error> {
    let limit = per_window.clamp(1, 1000);
    let rows = sqlx::query(
        "WITH picked AS (
            SELECT id, rn FROM (
                SELECT id, ROW_NUMBER() OVER (PARTITION BY script, asset ORDER BY id DESC) AS rn
                  FROM script_paper
                 WHERE COALESCE(closed_at, opened_at) >= ?1 AND (closed_at IS NULL OR pnl IS NOT NULL)
             ) WHERE rn <= ?2 + 1
         )
         SELECT p.id, COALESCE(p.closed_at, p.opened_at) AS ts, p.closed_at IS NULL AS open, p.script, p.market, p.side,
                ROUND(p.entry_price, 4) AS entry_price, ROUND(p.shares, 4) AS shares, ROUND(p.pnl, 4) AS pnl,
                p.exit_reason AS reason, picked.rn AS rn
           FROM picked JOIN script_paper p ON p.id = picked.id
          ORDER BY p.id DESC"
    )
        .bind(since).bind(limit)
        .fetch_all(pool).await?;
    let mut truncated = false;
    let mut out = Vec::with_capacity(rows.len());
    for r in &rows {
        if r.try_get::<i64, _>("rn")? > limit { truncated = true; continue; }
        out.push(<Marker as sqlx::FromRow<_>>::from_row(r)?);
    }
    Ok((out, truncated))
}

/// [E125] Every closed paper row, oldest first, for the Trade Log's CSV export.
/// Not windowed: the export is the whole record, the way the real-trade export
/// is, so a quiet script's rows are never pushed out by a busy one (B126 is
/// about the live page, not the file). `asset` narrows to one coin of a shared
/// database exactly as `recent_where` does; None is every row in the file.
/// Each row comes with the ledger's `asset` column, the coin it is filed under.
pub async fn closed_all(pool: &SqlitePool, asset: Option<&str>) -> Vec<(String, PaperRow)> {
    sqlx::query(
        "SELECT * FROM script_paper WHERE closed_at IS NOT NULL AND (?1 IS NULL OR asset = ?1)
          ORDER BY closed_at ASC, id ASC"
    )
        .bind(asset)
        .fetch_all(pool).await.unwrap_or_default()
        .iter().map(|r| (r.get::<String, _>("asset"), row(r))).collect()
}

/// [E112] What the Trade Log's windowed read narrows the paper ledger to. A
/// row's instant is when it closed, or when it opened while it is still open,
/// the same instant the Trade Log files it under.
#[derive(Debug, Default, Clone)]
pub struct PaperWindowFilter<'a> {
    pub since: Option<&'a str>,
    /// The ledger's `asset` column, for a coin aliased into a shared database.
    pub asset: Option<&'a str>,
    /// Script names (without the `Script:` prefix); an empty list matches nothing.
    pub scripts: Option<&'a [String]>,
    pub side: Option<&'a str>,
}

/// A row's instant. [E130] A basket's legs all file under the basket's open,
/// so a basket whose legs close at different times stays on one page.
const PAPER_SORT_TS: &str = "CASE WHEN basket_id IS NOT NULL THEN opened_at ELSE COALESCE(closed_at, opened_at) END";

/// [E130] The ledger with each basket folded into one position: open while
/// any leg is open, its P&L the sum of its legs once every leg is closed and
/// scored (NULL while any leg is open or unscored), its fees the legs' fees.
/// A single buy is its own position, exactly as before.
const POSITIONS: &str = "SELECT MAX(closed_at IS NULL) AS is_open,
        CASE WHEN SUM(closed_at IS NULL) = 0 AND SUM(pnl IS NULL) = 0 THEN SUM(pnl) END AS pnl,
        SUM(entry_fee + COALESCE(exit_fee, 0.0)) AS fees
   FROM script_paper WHERE {where} GROUP BY COALESCE(basket_id, 'row-' || id)";

impl PaperWindowFilter<'_> {
    fn clause(&self) -> (String, Vec<crate::helpers::db::SqlBind>) {
        use crate::helpers::db::SqlBind;
        let mut sql = vec!["1=1".to_string()];
        let mut binds = Vec::new();
        if let Some(since) = self.since { sql.push(format!("{PAPER_SORT_TS} >= ?")); binds.push(SqlBind::S(since.into())); }
        if let Some(a) = self.asset { sql.push("asset = ?".into()); binds.push(SqlBind::S(a.into())); }
        if let Some(names) = self.scripts {
            if names.is_empty() { sql.push("0".into()); }
            else {
                sql.push(format!("script IN ({})", vec!["?"; names.len()].join(",")));
                binds.extend(names.iter().map(|n| SqlBind::S(n.clone())));
            }
        }
        // [E130] A basket has no one side: filtered by side, its legs would
        // score a YES+NO basket on one leg. A side filter leaves baskets out.
        if let Some(side) = self.side {
            sql.push("UPPER(side) = ? AND basket_id IS NULL".into());
            binds.push(SqlBind::S(side.to_ascii_uppercase()));
        }
        (sql.join(" AND "), binds)
    }
}

/// [E112] One page of paper rows inside the window, newest first by the row's
/// instant, each with that instant as the database spells it (the page
/// cursor). Open rows are in the page too: they are the scripts' live book.
pub async fn window_page(pool: &SqlitePool, f: &PaperWindowFilter<'_>, before: Option<&str>, limit: i64) -> Vec<(String, PaperRow)> {
    use crate::helpers::db::{bind_all, SqlBind};
    let (mut where_sql, mut binds) = f.clause();
    if let Some(b) = before { where_sql.push_str(&format!(" AND {PAPER_SORT_TS} < ?")); binds.push(SqlBind::S(b.into())); }
    binds.push(SqlBind::I(limit.max(1)));
    let sql = format!("SELECT *, {PAPER_SORT_TS} AS sort_ts FROM script_paper WHERE {where_sql} ORDER BY sort_ts DESC, id DESC LIMIT ?");
    let mut page: Vec<(String, PaperRow)> = bind_all(sqlx::query(&sql), &binds).fetch_all(pool).await.unwrap_or_default()
        .iter().map(|r| (r.get::<String, _>("sort_ts"), row(r))).collect();
    // [E130] The next page starts strictly before the last instant, so a
    // basket cut by the limit would lose its other legs: finish it here.
    if let Some(b) = page.last().and_then(|(_, r)| r.basket_id.clone()) {
        let have: Vec<i64> = page.iter().map(|(_, r)| r.id).collect();
        let rest = sqlx::query(&format!("SELECT *, {PAPER_SORT_TS} AS sort_ts FROM script_paper WHERE basket_id = ? ORDER BY id DESC"))
            .bind(&b).fetch_all(pool).await.unwrap_or_default();
        page.extend(rest.iter().map(|r| (r.get::<String, _>("sort_ts"), row(r))).filter(|(_, r)| !have.contains(&r.id)));
    }
    page
}

/// [E112] Totals over every paper row in the window.
#[derive(Debug, Default, Clone, Copy, Serialize, PartialEq)]
pub struct PaperWindowTotals {
    /// Closed rows, scored or not (a deleted script's rows close unscored).
    pub closed: i64,
    pub wins: i64,
    pub losses: i64,
    pub realized: f64,
    /// Rows still open.
    pub open: i64,
}

impl PaperWindowTotals {
    pub fn add(&mut self, o: &PaperWindowTotals) {
        self.closed += o.closed; self.wins += o.wins; self.losses += o.losses;
        self.realized += o.realized; self.open += o.open;
    }
}

pub async fn window_totals(pool: &SqlitePool, f: &PaperWindowFilter<'_>) -> PaperWindowTotals {
    use crate::helpers::db::bind_all;
    let (where_sql, binds) = f.clause();
    let positions = POSITIONS.replace("{where}", &where_sql);
    let sql = format!(
        "SELECT COALESCE(SUM(is_open = 0), 0),
                COALESCE(SUM(pnl > 0), 0), COALESCE(SUM(pnl < 0), 0),
                COALESCE(SUM(pnl), 0.0), COALESCE(SUM(is_open), 0)
           FROM ({positions})");
    match bind_all(sqlx::query(&sql), &binds).fetch_one(pool).await {
        Ok(r) => PaperWindowTotals {
            closed: r.try_get::<i64, _>(0).unwrap_or(0),
            wins: r.try_get::<i64, _>(1).unwrap_or(0),
            losses: r.try_get::<i64, _>(2).unwrap_or(0),
            realized: r.try_get::<f64, _>(3).unwrap_or(0.0),
            open: r.try_get::<i64, _>(4).unwrap_or(0),
        },
        Err(e) => { tracing::error!("❌ DB paper window_totals failed: {}", e); PaperWindowTotals::default() }
    }
}

/// [E112] The distinct scripts with a paper row in the window.
pub async fn window_scripts(pool: &SqlitePool, f: &PaperWindowFilter<'_>) -> Vec<String> {
    use crate::helpers::db::bind_all;
    let (where_sql, binds) = f.clause();
    let sql = format!("SELECT DISTINCT script FROM script_paper WHERE {where_sql}");
    bind_all(sqlx::query(&sql), &binds).fetch_all(pool).await.unwrap_or_default()
        .iter().filter_map(|r| r.try_get::<String, _>(0).ok()).collect()
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Summary {
    pub open: i64,
    pub closed: i64,
    pub scored: i64,
    pub wins: i64,
    pub pnl: Decimal,
    pub fees: Decimal,
}

pub async fn summary(pool: &SqlitePool, script: &str) -> Summary {
    let positions = POSITIONS.replace("{where}", "script = ?");
    let r = sqlx::query(&format!(
        "SELECT SUM(is_open), SUM(is_open = 0), SUM(pnl IS NOT NULL),
                SUM(pnl > 0), COALESCE(SUM(pnl), 0.0), COALESCE(SUM(CASE WHEN pnl IS NOT NULL THEN fees END), 0.0)
           FROM ({positions})"
    )).bind(script).fetch_one(pool).await;
    match r {
        Ok(r) => Summary {
            open: r.get::<Option<i64>, _>(0).unwrap_or(0),
            closed: r.get::<Option<i64>, _>(1).unwrap_or(0),
            scored: r.get::<Option<i64>, _>(2).unwrap_or(0),
            wins: r.get::<Option<i64>, _>(3).unwrap_or(0),
            pnl: dec(r.get::<f64, _>(4)),
            fees: dec(r.get::<f64, _>(5)),
        },
        Err(_) => Summary::default(),
    }
}

/// P&L of a paper exit at `price` paying `exit_fee`.
pub fn pnl_at(r: &PaperRow, price: Decimal, exit_fee: Decimal) -> Decimal {
    (price - r.entry_price) * r.shares - r.entry_fee - exit_fee
}

// ── In-memory view, so a tick costs no database read ─────────────────────────

type Key = (String, String); // (squadron, script)

#[derive(Default)]
struct Book {
    loaded: bool,
    rows: Vec<PaperRow>,
}

fn books() -> &'static Mutex<HashMap<Key, Book>> {
    static B: OnceLock<Mutex<HashMap<Key, Book>>> = OnceLock::new();
    B.get_or_init(Default::default)
}

fn lock() -> std::sync::MutexGuard<'static, HashMap<Key, Book>> {
    books().lock().unwrap_or_else(|p| p.into_inner())
}

/// The open paper rows of this script on this squadron, read from the database
/// the first time and kept in memory after that.
pub async fn cached_open(pool: &SqlitePool, squadron: &str, script: &str) -> Vec<PaperRow> {
    let key = (squadron.to_string(), script.to_string());
    if let Some(b) = lock().get(&key).filter(|b| b.loaded) {
        return b.rows.clone();
    }
    let rows = open_rows(pool, squadron, script).await;
    let mut m = lock();
    let b = m.entry(key).or_default();
    if !b.loaded {
        b.rows = rows;
        b.loaded = true;
    }
    b.rows.clone()
}

/// Every open row of this script the process has loaded, on any squadron.
/// The exposure cap is the viper's, not one squadron's.
pub fn cached_all(script: &str) -> Vec<PaperRow> {
    lock().iter().filter(|((_, s), _)| s == script).flat_map(|(_, b)| b.rows.clone()).collect()
}

/// [B103] Does any script hold an open paper position on this squadron whose
/// market has not closed yet? The rotation asks before leaving a market: a
/// paper row is only managed (take-profit, stop, script exit) while its market
/// is one the squadron watches, so moving away mid-hour left it to ride to
/// settlement, unmanaged and scored as if the script had held it.
///
/// A row past its close no longer needs the book (it settles from the
/// venue's resolution), so it does not hold the squadron. Read from the cache,
/// which each script's exit pass loads on its first tick.
pub fn holds_open(squadron: &str, now: DateTime<Utc>) -> bool {
    lock().iter()
        .filter(|((sq, _), _)| sq == squadron)
        .flat_map(|(_, b)| b.rows.iter())
        // [E130] A basket leg has no exit to manage before its close, and
        // its market may close an hour after this squadron's: it settles on
        // the squadron's later ticks (the id outlives a rotation) instead.
        .filter(|r| r.basket_id.is_none())
        .any(|r| r.closed_at.is_none() && r.close_time.unwrap_or(r.opened_at + chrono::Duration::hours(24)) > now)
}

/// The open rows of one squadron as last loaded, without touching the database
/// (for the dry run, which is synchronous).
pub fn cached_for(squadron: &str, script: &str) -> Vec<PaperRow> {
    lock().get(&(squadron.to_string(), script.to_string())).map(|b| b.rows.clone()).unwrap_or_default()
}

/// Close every open row of a script without scoring it: the script is being
/// deleted, and a row no viper follows would sit open forever. Paper rows are
/// not money; the record says why they stopped.
pub async fn close_all_unscored(pool: &SqlitePool, script: &str, reason: &str) -> u64 {
    let n = sqlx::query(
        "UPDATE script_paper SET closed_at = ?, exit_reason = ?, pnl = NULL WHERE script = ? AND closed_at IS NULL"
    ).bind(Utc::now().to_rfc3339()).bind(reason).bind(script)
        .execute(pool).await.map(|x| x.rows_affected()).unwrap_or(0);
    lock().retain(|(_, s), _| s != script);
    n
}

pub fn cache_add(squadron: &str, script: &str, r: PaperRow) {
    lock().entry((squadron.to_string(), script.to_string())).or_default().rows.push(r);
}

pub fn cache_remove(squadron: &str, script: &str, id: i64) {
    if let Some(b) = lock().get_mut(&(squadron.to_string(), script.to_string())) {
        b.rows.retain(|r| r.id != id);
    }
}

pub fn cache_set_tp(squadron: &str, script: &str, id: i64, tp: Decimal) {
    if let Some(b) = lock().get_mut(&(squadron.to_string(), script.to_string())) {
        if let Some(r) = b.rows.iter_mut().find(|r| r.id == id) { r.take_profit = Some(tp); }
    }
}

// ── Settlement probes ────────────────────────────────────────────────────────

fn probes() -> &'static Mutex<(HashMap<String, Instant>, HashMap<String, Decimal>)> {
    static P: OnceLock<Mutex<(HashMap<String, Instant>, HashMap<String, Decimal>)>> = OnceLock::new();
    P.get_or_init(Default::default)
}

/// The venue's final price for `token` if a probe has brought one back;
/// otherwise start a probe (at most one per token per `PROBE_SECS`) and return
/// `None`. Spawned, because a venue call can outlast the per-strategy timeout.
pub fn resolution(condition_id: &str, token: &str) -> Option<Decimal> {
    let mut p = probes().lock().unwrap_or_else(|x| x.into_inner());
    if let Some(px) = p.1.get(token) { return Some(*px); }
    let due = p.0.get(token).is_none_or(|t| t.elapsed().as_secs() >= PROBE_SECS);
    if due {
        p.0.insert(token.to_string(), Instant::now());
        p.0.retain(|_, t| t.elapsed().as_secs() < 2 * GIVE_UP_SECS as u64);
        let (cid, tok) = (condition_id.to_string(), token.to_string());
        tokio::spawn(async move {
            let got = crate::venues::core::resolve_leg(&cid, &crate::venues::core::MarketId::new(tok.as_str())).await;
            if let Some(crate::venues::core::TokenResolution::Resolved(px)) = got {
                let mut p = probes().lock().unwrap_or_else(|x| x.into_inner());
                if p.1.len() > 512 { p.1.clear(); }
                p.1.insert(tok, px);
            }
        });
    }
    None
}

/// Forget a token's resolution once its rows are booked.
pub fn forget_resolution(token: &str) {
    probes().lock().unwrap_or_else(|x| x.into_inner()).1.remove(token);
}

#[cfg(test)]
pub fn set_resolution_for_test(token: &str, px: Decimal) {
    probes().lock().unwrap_or_else(|x| x.into_inner()).1.insert(token.to_string(), px);
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn row(id: i64, squadron: &str, close_in_secs: Option<i64>, now: DateTime<Utc>) -> PaperRow {
        PaperRow {
            id, script: "holdtest".into(), squadron_id: squadron.into(),
            condition_id: "KX-T1".into(), token_id: "KX-T1#no".into(), market: "m".into(), side: "NO".into(),
            opened_at: now - chrono::Duration::minutes(5),
            close_time: close_in_secs.map(|s| now + chrono::Duration::seconds(s)),
            entry_price: dec!(0.55), shares: dec!(5), entry_fee: dec!(0.08), take_profit: Some(dec!(0.65)),
            entry_reason: String::new(), script_hash: "h".into(), closed_at: None, exit_price: None,
            exit_fee: None, exit_reason: None, close_hash: None, pnl: None, basket_id: None, leg_index: None, leg_asset: None, leg_book_age_ms: None,
        }
    }

    /// [B103] Squadron names unique to this test: the cache is process-wide.
    #[test]
    fn an_open_paper_row_holds_its_squadron_until_its_market_closes() {
        let now = Utc::now();
        assert!(!holds_open("b103-a", now), "nothing cached, nothing held");
        cache_add("b103-a", "holdtest", row(1, "b103-a", Some(3600), now));
        assert!(holds_open("b103-a", now), "an open row on a live market holds the squadron");
        assert!(!holds_open("b103-b", now), "only its own squadron");
        assert!(!holds_open("b103-a", now + chrono::Duration::seconds(3601)), "past the close it settles from the venue and frees the squadron");
        cache_remove("b103-a", "holdtest", 1);
        assert!(!holds_open("b103-a", now), "a closed row holds nothing");
    }

    #[test]
    fn a_row_without_a_close_time_holds_for_a_day_at_most() {
        let now = Utc::now();
        cache_add("b103-c", "holdtest", row(2, "b103-c", None, now));
        assert!(holds_open("b103-c", now));
        assert!(!holds_open("b103-c", now + chrono::Duration::hours(24)));
        cache_remove("b103-c", "holdtest", 2);
    }

    /// [E125] The export reader returns every closed row, oldest first, with
    /// the coin it is filed under, and leaves open rows and other coins out.
    #[tokio::test]
    async fn the_export_reader_returns_every_closed_row_oldest_first() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        crate::helpers::db::init_schema(&pool).await.expect("schema");
        crate::helpers::db::run_migrations(&pool).await; // script_paper is a migration, not base schema
        let now = Utc::now();
        let mut a = row(0, "btc-open", Some(600), now); a.script = "exp".into(); a.market = "first".into();
        let mut b = row(0, "btc-open", Some(600), now); b.script = "exp".into(); b.market = "second".into();
        let mut c = row(0, "eth-open", Some(600), now); c.script = "exp".into(); c.market = "other coin".into();
        let mut o = row(0, "btc-open", Some(600), now); o.script = "exp".into(); o.market = "still open".into();
        let ida = insert(&pool, "btc", &a).await.unwrap();
        let idb = insert(&pool, "btc", &b).await.unwrap();
        let idc = insert(&pool, "eth", &c).await.unwrap();
        insert(&pool, "btc", &o).await.unwrap();
        // b closes before a: the file is in closing order, not insertion order.
        assert!(close(&pool, idb, dec!(1), dec!(0), "settled", "h", Some(dec!(2.17))).await);
        assert!(close(&pool, ida, dec!(0), dec!(0), "settled", "h", Some(dec!(-2.83))).await);
        assert!(close(&pool, idc, dec!(1), dec!(0), "settled", "h", Some(dec!(2.17))).await);
        let all = closed_all(&pool, None).await;
        assert_eq!(all.iter().map(|(_, r)| r.market.as_str()).collect::<Vec<_>>(), ["second", "first", "other coin"]);
        assert_eq!(all.iter().map(|(a, _)| a.as_str()).collect::<Vec<_>>(), ["btc", "btc", "eth"]);
        let btc = closed_all(&pool, Some("btc")).await;
        assert_eq!(btc.len(), 2, "one coin of the shared file");
        assert!(btc.iter().all(|(_, r)| r.closed_at.is_some()), "open rows are not exported");
    }

    /// [B177] The chart's markers: closed scored rows at their close, open rows
    /// at their open, nothing before the window, nothing unscored, and the cut
    /// reported only when rows inside the window were left out.
    #[tokio::test]
    async fn chart_markers_cover_the_window_and_say_when_cut() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        crate::helpers::db::init_schema(&pool).await.expect("schema");
        crate::helpers::db::run_migrations(&pool).await;
        let now = Utc::now();
        let ago = |h: i64| (now - chrono::Duration::hours(h)).to_rfc3339();
        let mut ids = Vec::new();
        for (script, asset) in [("m", "btc"), ("m", "btc"), ("m", "btc"), ("m", "btc"), ("m", "eth"), ("m", "btc")] {
            let mut r = row(0, "btc-open", Some(600), now - chrono::Duration::hours(30));
            r.script = script.into();
            ids.push(insert(&pool, asset, &r).await.unwrap());
        }
        // Three closed in the window, one before it, one unscored, one opened in it.
        for (i, (closed, pnl)) in [(2, Some(1.0)), (3, Some(-1.0)), (40, Some(2.0)), (1, None), (4, Some(0.5))].into_iter().enumerate() {
            sqlx::query("UPDATE script_paper SET closed_at = ?, exit_reason = 'settled', pnl = ? WHERE id = ?")
                .bind(ago(closed)).bind(pnl).bind(ids[i]).execute(&pool).await.unwrap();
        }
        sqlx::query("UPDATE script_paper SET opened_at = ? WHERE id = ?").bind(ago(5)).bind(ids[5]).execute(&pool).await.unwrap();

        let (all, cut) = markers(&pool, &ago(24), 3).await.unwrap();
        assert_eq!(all.iter().map(|m| m.id).collect::<Vec<_>>(), [ids[5], ids[4], ids[1], ids[0]]);
        assert!(!cut, "exactly a full window lost nothing");
        assert!(all[0].open && all[0].ts == ago(5) && all[0].pnl.is_none());
        assert!(!all[3].open && all[3].ts == ago(2) && all[3].pnl == Some(1.0) && all[3].reason.as_deref() == Some("settled"));

        let (some, cut) = markers(&pool, &ago(24), 2).await.unwrap();
        assert_eq!(some.iter().map(|m| m.id).collect::<Vec<_>>(), [ids[5], ids[4], ids[1]], "the limit is per script and coin");
        assert!(cut);

        sqlx::query("DROP TABLE script_paper").execute(&pool).await.unwrap();
        assert!(markers(&pool, &ago(24), 2).await.is_err(), "a failed read is not an empty chart");
    }
}
