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

//! [E148] The caller's orders and positions on disk, in the engine's first
//! database. Orders are never pruned: they keep a caller's id from being used
//! twice.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

use crate::state::TradeScope;

/// Where new rows go.
pub fn pool() -> Option<SqlitePool> { crate::venues::journal::pools().into_iter().next() }

/// Order states nothing follows.
const FINAL: &str = "('filled', 'partial', 'unfilled', 'refused')";

pub async fn create_tables(pool: &SqlitePool) {
    for q in [
        "CREATE TABLE IF NOT EXISTS external_orders (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            client_order_id TEXT    NOT NULL UNIQUE,
            created_ms      INTEGER NOT NULL,
            updated_ms      INTEGER NOT NULL,
            ghost           INTEGER NOT NULL,
            token_id        TEXT    NOT NULL,
            other_leg       TEXT    NOT NULL,
            market          TEXT    NOT NULL,
            condition_id    TEXT    NOT NULL,
            outcome         TEXT    NOT NULL,
            source          TEXT    NOT NULL,
            side            TEXT    NOT NULL,
            price           TEXT    NOT NULL,
            shares          TEXT    NOT NULL,
            tif             TEXT    NOT NULL,
            held_before     TEXT    NOT NULL,
            sent_ms         INTEGER,
            state           TEXT    NOT NULL,
            reason          TEXT,
            detail          TEXT,
            order_id        TEXT,
            filled          TEXT,
            avg_price       TEXT,
            fee             TEXT
        )",
        "CREATE INDEX IF NOT EXISTS idx_external_orders_state ON external_orders(state)",
        // A simulated and a real holding of one leg are two rows.
        "CREATE TABLE IF NOT EXISTS external_positions (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            ghost        INTEGER NOT NULL,
            token_id     TEXT    NOT NULL,
            other_leg    TEXT    NOT NULL,
            market       TEXT    NOT NULL,
            condition_id TEXT    NOT NULL,
            outcome      TEXT    NOT NULL,
            shares       TEXT    NOT NULL,
            avg_price    TEXT    NOT NULL,
            entry_fee    TEXT    NOT NULL,
            opened_ms    INTEGER NOT NULL,
            UNIQUE(token_id, ghost)
        )",
        // The caller's key, as a hash: one row at most.
        "CREATE TABLE IF NOT EXISTS external_key (
            id         INTEGER PRIMARY KEY CHECK (id = 1),
            hash       TEXT    NOT NULL,
            created_ms INTEGER NOT NULL
        )",
    ] {
        if let Err(e) = sqlx::query(q).execute(pool).await {
            tracing::warn!("⚠️ external orders: table could not be prepared: {e}");
        }
    }
}

/// Every market the caller holds or awaits an order in: a leg, the other leg,
/// whether it is simulated, and whether anything of the caller's was sent there.
pub(super) async fn claimed_markets(pool: &SqlitePool) -> Result<Vec<(String, String, bool, bool)>, sqlx::Error> {
    sqlx::query_as(&format!(
        "SELECT token_id, other_leg, ghost, 1 FROM external_positions
         UNION ALL SELECT token_id, other_leg, ghost, state != 'accepted' FROM external_orders WHERE state NOT IN {FINAL}"
    )).fetch_all(pool).await
}

pub(super) async fn is_idle(pool: &SqlitePool, leg: &str, other: &str, ghost: bool) -> Result<bool, sqlx::Error> {
    let n: i64 = sqlx::query_scalar(&format!(
        "SELECT (SELECT COUNT(*) FROM external_positions WHERE ghost = ?1 AND token_id IN (?2, ?3))
              + (SELECT COUNT(*) FROM external_orders WHERE ghost = ?1 AND token_id IN (?2, ?3) AND state NOT IN {FINAL})"
    )).bind(ghost).bind(leg).bind(other).fetch_one(pool).await?;
    Ok(n == 0)
}

/// One order, as stored.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct OrderRow {
    pub id: i64,
    pub client_order_id: String,
    pub created_ms: i64,
    pub updated_ms: i64,
    pub ghost: bool,
    pub token_id: String,
    pub other_leg: String,
    pub market: String,
    pub condition_id: String,
    pub outcome: String,
    /// `api`, or `close_now` for one the operator sent from the Control Tower.
    pub source: String,
    pub side: String,
    pub price: String,
    pub shares: String,
    pub tif: String,
    /// What the account held of the leg just before the order went out.
    pub held_before: String,
    pub sent_ms: Option<i64>,
    pub state: String,
    pub reason: Option<String>,
    pub detail: Option<String>,
    pub order_id: Option<String>,
    pub filled: Option<String>,
    pub avg_price: Option<String>,
    pub fee: Option<String>,
}

impl OrderRow {
    pub fn is_buy(&self) -> bool { self.side == "buy" }
    pub fn is_final(&self) -> bool { matches!(self.state.as_str(), "filled" | "partial" | "unfilled" | "refused") }
    pub fn price(&self) -> Decimal { dec(&self.price) }
    pub fn shares(&self) -> Decimal { dec(&self.shares) }
    pub fn held_before(&self) -> Decimal { dec(&self.held_before) }
}

/// One open position.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct PositionRow {
    pub ghost: bool,
    pub token_id: String,
    pub other_leg: String,
    pub market: String,
    pub condition_id: String,
    pub outcome: String,
    pub shares: String,
    pub avg_price: String,
    pub entry_fee: String,
    pub opened_ms: i64,
}

impl PositionRow {
    pub fn shares(&self) -> Decimal { dec(&self.shares) }
    pub fn avg_price(&self) -> Decimal { dec(&self.avg_price) }
    pub fn entry_fee(&self) -> Decimal { dec(&self.entry_fee) }
    pub fn cost(&self) -> Decimal { self.shares() * self.avg_price() }
}

fn dec(s: &str) -> Decimal { s.parse().unwrap_or_default() }
fn now_ms() -> i64 { Utc::now().timestamp_millis() }

/// Less than this left of a position is nothing: no venue sells it.
const DUST: Decimal = Decimal::from_parts(5, 0, 0, false, 3);

/// Write a new order: its row id, or `None` when its caller's id was used before.
pub async fn insert_order(pool: &SqlitePool, o: &OrderRow) -> Result<Option<i64>, sqlx::Error> {
    let r = sqlx::query(
        "INSERT INTO external_orders (client_order_id, created_ms, updated_ms, ghost, token_id, other_leg, market, condition_id, outcome,
             source, side, price, shares, tif, held_before, state, reason, detail)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(client_order_id) DO NOTHING",
    )
    .bind(&o.client_order_id).bind(o.created_ms).bind(o.updated_ms).bind(o.ghost).bind(&o.token_id).bind(&o.other_leg).bind(&o.market)
    .bind(&o.condition_id).bind(&o.outcome).bind(&o.source).bind(&o.side).bind(&o.price).bind(&o.shares).bind(&o.tif).bind(&o.held_before)
    .bind(&o.state).bind(&o.reason).bind(&o.detail)
    .execute(pool).await?;
    Ok((r.rows_affected() == 1).then(|| r.last_insert_rowid()))
}

pub async fn order(pool: &SqlitePool, client_order_id: &str) -> Result<Option<OrderRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM external_orders WHERE client_order_id = ?").bind(client_order_id).fetch_optional(pool).await
}

/// Orders without a final state, oldest first.
pub async fn open_orders(pool: &SqlitePool) -> Result<Vec<OrderRow>, sqlx::Error> {
    sqlx::query_as(&format!("SELECT * FROM external_orders WHERE state NOT IN {FINAL} ORDER BY id")).fetch_all(pool).await
}

pub async fn recent_orders(pool: &SqlitePool, limit: i64) -> Result<Vec<OrderRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM external_orders ORDER BY id DESC LIMIT ?").bind(limit).fetch_all(pool).await
}

pub async fn positions(pool: &SqlitePool) -> Result<Vec<PositionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM external_positions ORDER BY id").fetch_all(pool).await
}

pub async fn position(pool: &SqlitePool, leg: &str, ghost: bool) -> Result<Option<PositionRow>, sqlx::Error> {
    sqlx::query_as("SELECT * FROM external_positions WHERE token_id = ? AND ghost = ?").bind(leg).bind(ghost).fetch_optional(pool).await
}

/// The order leaves now. Must be on disk before it does.
pub async fn mark_sent(pool: &SqlitePool, id: i64, held_before: Decimal) -> Result<bool, sqlx::Error> {
    let r = sqlx::query("UPDATE external_orders SET state = 'sent', sent_ms = ?1, updated_ms = ?1, held_before = ?2 WHERE id = ?3 AND state = 'accepted'")
        .bind(now_ms()).bind(held_before.to_string()).bind(id).execute(pool).await?;
    Ok(r.rows_affected() == 1)
}

/// The order's answer was lost, or its fill is not in the account yet.
pub async fn mark_unknown(pool: &SqlitePool, id: i64, detail: &str) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE external_orders SET state = 'unknown', detail = ?, updated_ms = ? WHERE id = ? AND state = 'sent'")
        .bind(detail).bind(now_ms()).bind(id).execute(pool).await.map(|_| ())
}

/// The order ended with nothing traded.
pub async fn close_order(pool: &SqlitePool, id: i64, state: &str, reason: Option<&str>, detail: Option<&str>) -> Result<(), sqlx::Error> {
    sqlx::query(&format!("UPDATE external_orders SET state = ?, reason = ?, detail = ?, filled = '0', updated_ms = ? WHERE id = ? AND state NOT IN {FINAL}"))
        .bind(state).bind(reason).bind(detail).bind(now_ms()).bind(id).execute(pool).await.map(|_| ())
}

/// What an order traded.
#[derive(Debug, Clone, PartialEq)]
pub struct Traded {
    pub shares: Decimal,
    pub price: Decimal,
    pub fee: Decimal,
    pub order_id: String,
}

/// Book what order `o` traded: its final state, the position, and for a sale
/// the trade, together or not at all. `None` when it was booked before; else
/// what the caller made on it (zero for a buy).
pub async fn book(pool: &SqlitePool, o: &OrderRow, t: &Traded) -> Result<Option<Decimal>, sqlx::Error> {
    let now = Utc::now();
    let scope = scope(pool, o.ghost);
    let state = if t.shares >= o.shares() - DUST { "filled" } else { "partial" };
    let mut tx = pool.begin().await?;
    let r = sqlx::query(&format!(
        "UPDATE external_orders SET state = ?, detail = NULL, order_id = ?, filled = ?, avg_price = ?, fee = ?, updated_ms = ? WHERE id = ? AND state NOT IN {FINAL}"))
        .bind(state).bind(&t.order_id).bind(t.shares.normalize().to_string()).bind(t.price.normalize().to_string())
        .bind(t.fee.normalize().to_string()).bind(now.timestamp_millis()).bind(o.id).execute(&mut *tx).await?;
    if r.rows_affected() == 0 { return Ok(None); }
    let held: Option<PositionRow> = sqlx::query_as("SELECT * FROM external_positions WHERE token_id = ? AND ghost = ?")
        .bind(&o.token_id).bind(o.ghost).fetch_optional(&mut *tx).await?;
    let mut pnl = Decimal::ZERO;
    if o.is_buy() {
        let (had, cost, fee) = held.map_or_else(Default::default, |p| (p.shares(), p.cost(), p.entry_fee()));
        let shares = had + t.shares;
        sqlx::query(
            "INSERT INTO external_positions (ghost, token_id, other_leg, market, condition_id, outcome, shares, avg_price, entry_fee, opened_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(token_id, ghost) DO UPDATE SET shares = excluded.shares, avg_price = excluded.avg_price, entry_fee = excluded.entry_fee",
        )
        .bind(o.ghost).bind(&o.token_id).bind(&o.other_leg).bind(&o.market).bind(&o.condition_id).bind(&o.outcome)
        .bind(shares.normalize().to_string()).bind(((cost + t.shares * t.price) / shares).normalize().to_string())
        .bind((fee + t.fee).normalize().to_string()).bind(now.timestamp_millis())
        .execute(&mut *tx).await?;
    } else if let Some(p) = held {
        let reason = if o.source == "close_now" { "Closed by the operator" } else { "Sold through the API" };
        pnl = close_part(&mut tx, &scope, &p, t.shares.min(p.shares()), t.price, t.fee, reason, now).await?;
    } else {
        tracing::error!("external orders: sale {} of {} filled but no position is on record", o.client_order_id, o.token_id);
    }
    tx.commit().await?;
    Ok(Some(pnl))
}

/// Book the result of a settled market; `by` ends the trade's reason. `None`
/// when the position is gone.
pub async fn settle(pool: &SqlitePool, leg: &str, ghost: bool, pays: Decimal, by: &str) -> Result<Option<Decimal>, sqlx::Error> {
    let scope = scope(pool, ghost);
    let mut tx = pool.begin().await?;
    // A write first, so the row cannot change under this transaction.
    sqlx::query("UPDATE external_positions SET ghost = ghost WHERE token_id = ? AND ghost = ?").bind(leg).bind(ghost).execute(&mut *tx).await?;
    let p: Option<PositionRow> = sqlx::query_as("SELECT * FROM external_positions WHERE token_id = ? AND ghost = ?")
        .bind(leg).bind(ghost).fetch_optional(&mut *tx).await?;
    let Some(p) = p else { return Ok(None) };
    let reason = format!("Settlement at ${}{by}", pays.normalize());
    let pnl = close_part(&mut tx, &scope, &p, p.shares(), pays, Decimal::ZERO, &reason, Utc::now()).await?;
    tx.commit().await?;
    Ok(Some(pnl))
}

/// Close `shares` of `p` at `price`: one trade, and what is left of the row.
#[allow(clippy::too_many_arguments)]
async fn close_part(tx: &mut sqlx::SqliteConnection, scope: &TradeScope, p: &PositionRow, shares: Decimal, price: Decimal, exit_fee: Decimal,
                    reason: &str, at: DateTime<Utc>) -> Result<Decimal, sqlx::Error> {
    let left = p.shares() - shares;
    let gone = left < DUST;
    let entry_fee = if gone { p.entry_fee() } else { p.entry_fee() * shares / p.shares() };
    let pnl = shares * (price - p.avg_price()) - entry_fee - exit_fee;
    crate::helpers::db::insert_trade_row(&mut *tx, scope, Some(scope.venue.clone()), entry_fee + exit_fee, super::STRATEGY, &p.market, &p.outcome,
        p.avg_price(), price, shares, pnl, reason, &at.to_rfc3339()).await?;
    if gone {
        sqlx::query("DELETE FROM external_positions WHERE token_id = ? AND ghost = ?").bind(&p.token_id).bind(p.ghost).execute(&mut *tx).await?;
    } else {
        sqlx::query("UPDATE external_positions SET shares = ?, entry_fee = ? WHERE token_id = ? AND ghost = ?")
            .bind(left.normalize().to_string()).bind((p.entry_fee() - entry_fee).normalize().to_string()).bind(&p.token_id).bind(p.ghost)
            .execute(&mut *tx).await?;
    }
    Ok(pnl)
}

/// How the caller's trades are filed. No market class: the auto-scaler sizes
/// vipers by classified trades, and these are not a viper's.
fn scope(pool: &SqlitePool, ghost: bool) -> TradeScope {
    let mut s = TradeScope::new("", crate::helpers::db::venue_for_pool(pool), None, None);
    if s.venue.is_empty() { s.venue = crate::venues::ledger_venue().to_string(); }
    s.ghost = ghost;
    s
}

/// What the caller made from `since` on, live or simulated.
pub(super) async fn realized_since(pool: &SqlitePool, since: DateTime<Utc>, ghost: bool) -> Result<Decimal, sqlx::Error> {
    let rows: Vec<String> = sqlx::query_scalar("SELECT CAST(pnl AS TEXT) FROM trades WHERE strategy = ? AND ts >= ? AND COALESCE(ghost, 0) = ?")
        .bind(super::STRATEGY).bind(since.to_rfc3339()).bind(ghost).fetch_all(pool).await?;
    Ok(rows.iter().map(|s| dec(s)).sum())
}

/// Whether `asking` is the database that holds the caller's records.
fn is_ours(asking: &SqlitePool) -> bool {
    let file = |p: &SqlitePool| p.connect_options().get_filename().to_path_buf();
    pool().is_some_and(|p| file(&p) == file(asking))
}

/// The caller's positions as the Control Tower lists open positions, if
/// `asking` is the database that records them.
pub async fn as_open_positions(asking: &SqlitePool) -> Vec<crate::helpers::db::OpenPositionRow> {
    if !is_ours(asking) { return Vec::new(); }
    let venue = scope(asking, false).venue;
    positions(asking).await.unwrap_or_default().into_iter().map(|p| {
        let mark = super::settle::mark(&p.token_id);
        crate::helpers::db::OpenPositionRow {
            ts: DateTime::from_timestamp_millis(p.opened_ms).unwrap_or_default().to_rfc3339(),
            strategy: super::STRATEGY.into(), token_id: p.token_id, market: p.market, side: p.outcome, entry_price: p.avg_price, shares: p.shares,
            ghost_mode: p.ghost, chain_adopted: false, status: "confirmed".into(),
            current_price: mark.map(|m| m.to_string()), price_updated_at: None,
            venue: Some(venue.clone()), market_class: None, underlying: None,
        }
    }).collect()
}

/// What the caller's real positions are worth, if `pool` is the database that
/// records them: at the last bid read, else at cost.
pub async fn value_in(asking: &SqlitePool) -> Decimal {
    if !is_ours(asking) { return Decimal::ZERO; }
    positions(asking).await.unwrap_or_default().iter().filter(|p| !p.ghost)
        .map(|p| p.shares() * super::settle::mark(&p.token_id).unwrap_or_else(|| p.avg_price())).sum()
}

/// Whether the caller ever traded this leg or its other side.
pub async fn ever_traded(pool: &SqlitePool, leg: &str) -> Result<bool, sqlx::Error> {
    let n: Option<i64> = sqlx::query_scalar("SELECT 1 FROM external_orders WHERE ghost = 0 AND (token_id = ?1 OR other_leg = ?1) AND state NOT IN ('refused', 'unfilled') LIMIT 1")
        .bind(leg).fetch_optional(pool).await?;
    Ok(n.is_some())
}

pub async fn key_hash(pool: &SqlitePool) -> Result<Option<(String, i64)>, sqlx::Error> {
    sqlx::query_as("SELECT hash, created_ms FROM external_key WHERE id = 1").fetch_optional(pool).await
}

pub async fn set_key_hash(pool: &SqlitePool, hash: Option<&str>) -> Result<(), sqlx::Error> {
    match hash {
        Some(h) => sqlx::query("INSERT INTO external_key (id, hash, created_ms) VALUES (1, ?1, ?2) ON CONFLICT(id) DO UPDATE SET hash = ?1, created_ms = ?2")
            .bind(h).bind(now_ms()).execute(pool).await,
        None => sqlx::query("DELETE FROM external_key").execute(pool).await,
    }.map(|_| ())
}

#[cfg(test)]
pub(super) async fn test_db() -> SqlitePool {
    let p = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
    crate::helpers::db::init_schema(&p).await.unwrap();
    crate::helpers::db::run_migrations(&p).await;
    create_tables(&p).await;
    p
}

#[cfg(test)]
pub(super) async fn test_order(p: &SqlitePool, id: &str, market: &str, state: &str, ghost: bool) {
    sqlx::query("INSERT INTO external_orders (client_order_id, created_ms, updated_ms, ghost, token_id, other_leg, market, condition_id, outcome, source, side, price, shares, tif, held_before, state)
                 VALUES (?, 1, 1, ?, ? || '#yes', ? || '#no', 'M', 'c', 'YES', 'api', 'buy', '0.5', '10', 'ioc', '0', ?)")
        .bind(id).bind(ghost).bind(market).bind(market).bind(state).execute(p).await.unwrap();
}

#[cfg(test)]
pub(super) async fn test_position(p: &SqlitePool, market: &str, ghost: bool) {
    sqlx::query("INSERT INTO external_positions (ghost, token_id, other_leg, market, condition_id, outcome, shares, avg_price, entry_fee, opened_ms)
                 VALUES (?, ? || '#yes', ? || '#no', 'M', 'c', 'YES', '10', '0.5', '0', 1)").bind(ghost).bind(market).bind(market).execute(p).await.unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_callers_id_is_used_once() {
        let p = test_db().await;
        test_order(&p, "a", "M1", "filled", false).await;
        let again = sqlx::query("INSERT INTO external_orders (client_order_id, created_ms, updated_ms, ghost, token_id, other_leg, market, condition_id, outcome, source, side, price, shares, tif, held_before, state)
                                 SELECT client_order_id, 2, 2, ghost, 'other', 'leg', market, condition_id, outcome, source, side, price, shares, tif, held_before, state FROM external_orders").execute(&p).await;
        assert!(again.is_err());
    }
}
