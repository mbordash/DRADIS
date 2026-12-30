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

//! [E147] Which of the account's resting orders DRADIS placed.
//!
//! The operator, or another program, may trade the same account. DRADIS cancels
//! an order only when it can show the order is its own: the id was noted when
//! the order was placed in this run, or the order journal has it. An order whose
//! answer was lost has no id on record and is matched by what was sent and when.
//!
//! One exception, at startup only: versions before the journal left no record of
//! their orders. When the journal holds nothing from an earlier run, a resting
//! buy on a leg with a pending position row, or a resting sell on a leg the
//! engine holds, is taken for the old version's.

use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sqlx::SqlitePool;
use tracing::{error, info, warn};

use crate::venues::core::{Execution, MarketId, OpenOrder, OrderId, Side};
use crate::venues::journal;

/// A lost order was created this long before the journal's own time at most
/// (clock skew), or this long after it (a slow send).
const CREATED_BEFORE_MS: i64 = 5_000;
const CREATED_AFTER_MS: i64 = 30_000;

/// Order ids and client ids of this run, whatever the database says.
static PLACED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);

/// Remember an order, or the client id one is about to be sent under.
pub(crate) fn note(id: &str) {
    if !id.is_empty() { PLACED.lock().unwrap_or_else(|p| p.into_inner()).insert(id.to_string()); }
}

fn noted(id: &str) -> bool {
    PLACED.lock().unwrap_or_else(|p| p.into_inner()).contains(id)
}

#[derive(Debug, Default)]
pub struct Split {
    pub ours: Vec<OpenOrder>,
    pub others: Vec<OpenOrder>,
    /// The journal was read. When it could not be, `ours` holds only this
    /// run's orders and `others` may still include some of ours.
    pub checked: bool,
}

/// Separate DRADIS's orders from the rest of the account's.
pub async fn split(orders: Vec<OpenOrder>) -> Split {
    split_in(&journal::pools(), orders, false).await
}

async fn split_in(pools: &[SqlitePool], orders: Vec<OpenOrder>, startup: bool) -> Split {
    let mut out = Split { checked: !pools.is_empty(), ..Default::default() };
    let old_version = startup && match any_earlier_run(pools).await {
        Ok(any) => !any,
        Err(e) => { warn!("order ownership: the order journal could not be read: {e}"); out.checked = false; false }
    };
    for o in orders {
        match ours(pools, &o, old_version).await {
            Ok(true) => out.ours.push(o),
            Ok(false) => out.others.push(o),
            Err(e) => {
                if out.checked { warn!("order ownership: the order journal could not be read: {e}"); }
                out.checked = false;
                out.others.push(o);
            }
        }
    }
    out
}

async fn ours(pools: &[SqlitePool], o: &OpenOrder, old_version: bool) -> Result<bool, sqlx::Error> {
    let client = o.client_ref.as_deref().unwrap_or("");
    if noted(&o.order_id.0) || (!client.is_empty() && noted(client)) { return Ok(true); }
    for pool in pools {
        if in_journal(pool, &o.order_id.0, client).await? { return Ok(true); }
    }
    if o.own_key == Some(false) { return Ok(false); }
    // A venue that echoes our client id has answered already.
    if o.client_ref.is_none() {
        if let Some(created) = o.created_at {
            for pool in pools {
                if let Some(row) = lost_row(pool, o, created).await? {
                    // One row is one order: from here on it is known by its id.
                    note(&o.order_id.0);
                    sqlx::query("UPDATE order_journal SET order_id = ? WHERE id = ? AND order_id IS NULL").bind(&o.order_id.0).bind(row).execute(pool).await?;
                    return Ok(true);
                }
            }
        }
    }
    if old_version {
        for pool in pools {
            for (leg, side) in crate::venues::order_readings(&o.market, o.side) {
                if row_explains(pool, &leg, side).await? { return Ok(true); }
            }
        }
    }
    Ok(false)
}

async fn in_journal(pool: &SqlitePool, id: &str, client: &str) -> Result<bool, sqlx::Error> {
    let hit: Option<i64> = sqlx::query_scalar("SELECT id FROM order_journal WHERE order_id = ? LIMIT 1").bind(id).fetch_optional(pool).await?;
    if hit.is_some() || client.is_empty() { return Ok(hit.is_some()); }
    let hit: Option<i64> = sqlx::query_scalar("SELECT id FROM order_journal WHERE reference = ? LIMIT 1").bind(client).fetch_optional(pool).await?;
    Ok(hit.is_some())
}

/// The journal row of a resting order, without an order id, this one fits: same leg and side,
/// about the same price and size (venues round both), created as it was sent.
async fn lost_row(pool: &SqlitePool, o: &OpenOrder, created: DateTime<Utc>) -> Result<Option<i64>, sqlx::Error> {
    let ms = created.timestamp_millis();
    let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(
        "SELECT id, sent_ms, price, shares FROM order_journal
         WHERE token_id = ? AND side = ? AND order_id IS NULL AND tif IN ('gtc', 'gtd') AND state NOT IN ('refused', 'unsent') AND sent_ms BETWEEN ? AND ?",
    )
    .bind(o.market.as_str()).bind(match o.side { Side::Buy => "buy", Side::Sell => "sell" })
    .bind(ms - CREATED_AFTER_MS).bind(ms + CREATED_BEFORE_MS)
    .fetch_all(pool).await?;
    Ok(rows.into_iter()
        .filter(|(_, _, price, shares)| {
            let (Ok(p), Ok(s)) = (price.parse::<Decimal>(), shares.parse::<Decimal>()) else { return false };
            (p - o.price).abs() <= dec!(0.01) && o.original_qty > s - Decimal::ONE && o.original_qty <= s + dec!(0.01)
        })
        .min_by_key(|(_, sent, ..)| (sent - ms).abs())
        .map(|(id, ..)| id))
}

async fn any_earlier_run(pools: &[SqlitePool]) -> Result<bool, sqlx::Error> {
    for pool in pools {
        let row: Option<i64> = sqlx::query_scalar("SELECT id FROM order_journal WHERE run != ? LIMIT 1").bind(journal::run()).fetch_optional(pool).await?;
        if row.is_some() { return Ok(true); }
    }
    Ok(false)
}

async fn row_explains(pool: &SqlitePool, leg: &MarketId, side: Side) -> Result<bool, sqlx::Error> {
    let sql = match side {
        Side::Buy => "SELECT id FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND status = 'pending' LIMIT 1",
        Side::Sell => "SELECT id FROM open_positions WHERE token_id = ? AND ghost_mode = 0 AND engine_attributed = 1 AND COALESCE(status, 'confirmed') != 'pending' LIMIT 1",
    };
    let row: Option<i64> = sqlx::query_scalar(sql).bind(leg.as_str()).fetch_optional(pool).await?;
    Ok(row.is_some())
}

// ─── What DRADIS's orders hold ───────────────────────────────────────────────

/// Shares DRADIS bought, and the viper that bought them.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(not(feature = "intl_clob"), allow(dead_code))]
pub struct Bought {
    pub squadron: String,
    pub strategy: String,
    pub price: Decimal,
    pub shares: Decimal,
}

/// The orders on `leg` whose fills only the venue can state: those that can
/// rest, until their final count is recorded.
#[cfg_attr(not(feature = "intl_clob"), allow(dead_code))]
pub(crate) async fn resting_ids(leg: &str) -> anyhow::Result<Vec<String>> {
    let mut out = Vec::new();
    for pool in journal::pools() {
        out.extend(sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT order_id FROM order_journal WHERE token_id = ? AND order_id IS NOT NULL AND tif IN ('gtc', 'gtd') AND state != 'counted'",
        ).bind(leg).fetch_all(&pool).await?);
    }
    Ok(out)
}

/// [B186] What each viper's orders on `leg` bought less what they sold, latest
/// buyer first. `fills` is the venue's count per order id. What cannot be known
/// is taken against us, a buy as unfilled and a sale as filled: better a
/// position no viper manages than the operator's shares sold. An error when a
/// buy's answer is still awaited.
#[cfg_attr(not(feature = "intl_clob"), allow(dead_code))]
pub(crate) async fn net_bought(leg: &str, fills: &HashMap<String, Decimal>) -> anyhow::Result<Vec<Bought>> {
    let pools = journal::pools();
    if pools.is_empty() { anyhow::bail!("no database is open"); }
    net_in(&pools, leg, fills).await
}

#[allow(clippy::type_complexity)]
async fn net_in(pools: &[SqlitePool], leg: &str, fills: &HashMap<String, Decimal>) -> anyhow::Result<Vec<Bought>> {
    let mut rows: Vec<(i64, String, String, String, String, String, Option<String>, Option<String>, String, String)> = Vec::new();
    for pool in pools {
        rows.extend(sqlx::query_as::<_, (i64, String, String, String, String, String, Option<String>, Option<String>, String, String)>(
            "SELECT sent_ms, squadron_id, strategy, side, price, shares, order_id, filled, tif, state FROM order_journal
             WHERE token_id = ? AND state NOT IN ('refused', 'unsent')",
        ).bind(leg).fetch_all(pool).await?);
    }
    rows.sort_by_key(|r| std::cmp::Reverse(r.0));
    let mut held: Vec<Bought> = Vec::new();
    let mut sold: Vec<(String, String, Decimal)> = Vec::new();
    for (_, squadron, strategy, side, price, asked, id, recorded, tif, state) in rows {
        // Final in the row itself: an immediate order's answer, or a recorded count.
        let own = recorded.filter(|_| matches!(tif.as_str(), "fak" | "fok") || state == "counted").and_then(|f| f.parse().ok());
        let filled: Decimal = match id.as_ref().and_then(|id| own.or_else(|| fills.get(id).copied())) {
            Some(n) => n,
            None if side != "buy" => asked.parse().unwrap_or(Decimal::ZERO),
            None if id.is_none() && matches!(state.as_str(), "sending" | "unknown") => anyhow::bail!("a buy on it is not accounted for"),
            None => continue,
        };
        if filled <= Decimal::ZERO { continue; }
        if side != "buy" { sold.push((squadron, strategy, filled)); continue; }
        match held.iter_mut().find(|b| b.squadron == squadron && b.strategy == strategy) {
            Some(b) => b.shares += filled,
            None => held.push(Bought { squadron, strategy, price: price.parse().unwrap_or(Decimal::ZERO), shares: filled }),
        }
    }
    for (squadron, strategy, mut n) in sold {
        // Its seller's own first; a sale made in another name comes off the rest.
        held.sort_by_key(|b| !(b.squadron == squadron && b.strategy == strategy));
        for b in held.iter_mut() {
            let take = n.min(b.shares);
            b.shares -= take;
            n -= take;
        }
    }
    held.retain(|b| b.shares > Decimal::ZERO);
    Ok(held)
}

// ─── The startup sweep ───────────────────────────────────────────────────────

/// Resting orders the last startup left alone, for `/api/status`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct OtherOrders {
    pub count: usize,
    /// The markets they rest on, at most ten.
    pub markets: Vec<String>,
    /// When they were seen. They are not watched afterwards.
    pub at: DateTime<Utc>,
    /// `false`: the order journal could not be read, so some may be DRADIS's.
    pub checked: bool,
}

static OTHERS: Mutex<Option<OtherOrders>> = Mutex::new(None);

pub fn other_orders() -> Option<OtherOrders> {
    OTHERS.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

fn leave_alone(others: &[OpenOrder], checked: bool) -> Option<OtherOrders> {
    let mut markets: Vec<String> = Vec::new();
    for o in others {
        if !markets.iter().any(|m| m == o.market.as_str()) { markets.push(o.market.as_str().to_string()); }
    }
    markets.truncate(10);
    if !others.is_empty() {
        let why = if checked { "not placed by DRADIS" } else { "the order journal could not be read, so DRADIS cannot tell whose they are" };
        warn!("🤝 Startup: {} resting order(s) on this account LEFT ALONE ({why}), on: {}", others.len(), markets.join(", "));
    }
    (!others.is_empty()).then(|| OtherOrders { count: others.len(), markets, at: Utc::now(), checked })
}

/// How often a startup tries to list the orders and read the journal.
const STARTUP_TRIES: u32 = 4;
#[cfg(not(test))]
const STARTUP_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);
#[cfg(test)]
const STARTUP_PAUSE: std::time::Duration = std::time::Duration::ZERO;
const LIST_LIMIT: std::time::Duration = std::time::Duration::from_secs(30);
const CANCEL_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Cancel what an earlier run left resting, and nothing else.
pub(crate) async fn sweep_at_startup<V: Execution + ?Sized>(venue: &V) {
    let others = sweep_in(&journal::pools(), venue).await;
    *OTHERS.lock().unwrap_or_else(|p| p.into_inner()) = others;
}

async fn sweep_in<V: Execution + ?Sized>(pools: &[SqlitePool], venue: &V) -> Option<OtherOrders> {
    let mut done: HashSet<OrderId> = HashSet::new();
    for attempt in 1..=STARTUP_TRIES {
        if attempt > 1 { tokio::time::sleep(STARTUP_PAUSE * (1 << (attempt - 2))).await; }
        let last = attempt == STARTUP_TRIES;
        let listed = tokio::time::timeout(LIST_LIMIT, venue.account_orders()).await.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out")));
        let open = match listed {
            Ok(o) => o,
            Err(e) if last => {
                // "Unchecked", never "clean".
                error!("❌ Startup cancel: could not list open orders ({e:#}). Any order an earlier run left may still be live and unmanaged until its market is next traded.");
                return None;
            }
            Err(e) => { warn!("⚠️ Startup cancel: could not list open orders (try {attempt}/{STARTUP_TRIES}): {e:#}"); continue; }
        };
        let found = split_in(pools, open, true).await;
        let mut failed = 0usize;
        for o in &found.ours {
            match tokio::time::timeout(CANCEL_LIMIT, venue.cancel(o.order_id.clone())).await.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out"))) {
                Ok(()) => { done.insert(o.order_id.clone()); }
                Err(e) => { failed += 1; warn!("⚠️ Startup cancel failed for {} ({}): {e:#}", o.order_id, o.market); }
            }
        }
        // Listed again after a cancel: not every venue says when one was refused.
        if (!found.ours.is_empty() || !found.checked) && !last { continue; }
        if failed > 0 {
            error!("❌ Startup cancel: {failed} order(s) of DRADIS's could not be canceled — they are still working on the venue");
        } else {
            info!("✅ Startup cancel: {} leftover order(s) from an earlier run canceled", done.len());
        }
        return leave_alone(&found.others, found.checked);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::{Fill, MarketFacts, OrderIntent, Position, TimeInForce};
    use sqlx::sqlite::SqlitePoolOptions;

    async fn db() -> SqlitePool {
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        crate::helpers::db::init_schema(&p).await.unwrap();
        crate::helpers::db::run_migrations(&p).await;
        p
    }
    fn order(id: &str, leg: &str, side: Side) -> OpenOrder {
        OpenOrder { order_id: OrderId(id.into()), market: MarketId::new(leg), side, price: dec!(0.42), original_qty: dec!(10), filled_qty: dec!(0),
                    tif: TimeInForce::Gtc, pair_market: None, client_ref: None, created_at: Some(Utc::now()), own_key: None }
    }
    async fn row(p: &SqlitePool, run: &str, leg: &str, state: &str, id: Option<&str>, reference: &str) {
        sqlx::query("INSERT INTO order_journal (run, sent_ms, reference, squadron_id, strategy, kind, token_id, market, condition_id, side, price, shares, tif, post_only, is_neg_risk, fee_bps, baseline, state, order_id)
                     VALUES (?, ?, ?, 'sq', 'MakerStrategy', 'single', ?, 'm', 'c', 'buy', '0.42', '10', 'gtc', 1, 0, 0, '0', ?, ?)")
            .bind(run).bind(Utc::now().timestamp_millis()).bind(reference).bind(leg).bind(state).bind(id).execute(p).await.unwrap();
    }
    async fn position(p: &SqlitePool, leg: &str, status: &str, attributed: i64, ghost: i64) {
        sqlx::query("INSERT INTO open_positions (ts, session_id, strategy, token_id, market, side, entry_price, shares, ghost_mode, status, squadron_id, engine_attributed)
                     VALUES ('t', 's', 'MakerStrategy', ?, 'm', 'YES', '0.42', '10', ?, ?, 'sq', ?)")
            .bind(leg).bind(ghost).bind(status).bind(attributed).execute(p).await.unwrap();
    }
    fn ids(v: &[OpenOrder]) -> Vec<&str> { v.iter().map(|o| o.order_id.0.as_str()).collect() }

    #[tokio::test]
    async fn an_order_is_ours_by_its_id_or_client_id_and_the_rest_are_not() {
        let p = db().await;
        row(&p, "old", "A", "answered", Some("own-1"), "").await;
        row(&p, "old", "A", "settled", None, "own-ref-2").await;
        note("own-3");
        let mut by_ref = order("x-2", "A", Side::Buy);
        by_ref.client_ref = Some("own-ref-2".into());
        let mut hand = order("hand", "A", Side::Buy);
        hand.client_ref = Some(String::new());
        let s = split_in(&[p], vec![order("own-1", "A", Side::Buy), by_ref, order("own-3", "A", Side::Sell), hand], true).await;
        assert!(s.checked);
        assert_eq!(ids(&s.ours), ["own-1", "x-2", "own-3"]);
        assert_eq!(ids(&s.others), ["hand"]);
    }

    /// The answer was lost, so no id is on record. One row is one order: the
    /// operator's identical order next to it stays.
    #[tokio::test]
    async fn a_lost_order_is_matched_once_by_what_was_sent_and_when() {
        let p = db().await;
        row(&p, "old", "L", "unknown", None, "").await;
        let near = order("near", "L", Side::Buy);
        let mut twin = order("twin", "L", Side::Buy);
        twin.created_at = near.created_at.map(|t| t + chrono::Duration::seconds(3));
        let mut early = order("early", "L", Side::Buy);
        early.created_at = near.created_at.map(|t| t - chrono::Duration::seconds(60));
        let mut price = order("price", "L", Side::Buy);
        price.price = dec!(0.45);
        let mut size = order("size", "L", Side::Buy);
        size.original_qty = dec!(25);
        let mut no_time = order("no-time", "L", Side::Buy);
        no_time.created_at = None;
        let mut other_key = order("other-key", "L", Side::Buy);
        other_key.own_key = Some(false);
        let s = split_in(&[p], vec![early, price, size, no_time, other_key, order("sell", "L", Side::Sell), near, twin], false).await;
        assert_eq!(ids(&s.ours), ["near"]);
    }

    /// Nor does an order that could never rest.
    #[tokio::test]
    async fn a_refused_or_immediate_order_explains_nothing() {
        let p = db().await;
        row(&p, "old", "R", "refused", None, "").await;
        row(&p, "old", "I", "unknown", None, "").await;
        sqlx::query("UPDATE order_journal SET tif = 'fak' WHERE token_id = 'I'").execute(&p).await.unwrap();
        assert!(split_in(&[p], vec![order("r-1", "R", Side::Buy), order("i-1", "I", Side::Buy)], false).await.ours.is_empty());
    }

    #[tokio::test]
    async fn a_lost_order_once_matched_claims_no_second_one_later() {
        let p = db().await;
        row(&p, "old", "L2", "unknown", None, "").await;
        assert_eq!(split_in(&[p.clone()], vec![order("l2-ours", "L2", Side::Buy)], false).await.ours.len(), 1);
        assert_eq!(ids(&split_in(&[p], vec![order("l2-hand", "L2", Side::Buy)], false).await.others), ["l2-hand"]);
    }

    #[tokio::test]
    async fn only_what_our_orders_bought_and_did_not_sell_is_held() {
        let p = db().await;
        let pools = [p.clone()];
        assert_eq!(net_in(&pools, "W", &HashMap::new()).await.unwrap(), []);
        row(&p, "old", "W", "answered", Some("w-1"), "").await;
        row(&p, "old", "W", "answered", Some("w-2"), "").await;
        // Recorded fills of an order that can rest are not its final count.
        sqlx::query("UPDATE order_journal SET filled = '10' WHERE order_id = 'w-1'").execute(&p).await.unwrap();
        assert_eq!(net_in(&pools, "W", &HashMap::new()).await.unwrap(), [], "quotes that never traded");
        let fills = HashMap::from([("w-1".to_string(), dec!(4)), ("w-2".to_string(), dec!(6)), ("by-hand".to_string(), dec!(50))]);
        let b = net_in(&pools, "W", &fills).await.unwrap().remove(0);
        assert_eq!((b.squadron.as_str(), b.strategy.as_str(), b.shares, b.price), ("sq", "MakerStrategy", dec!(10), dec!(0.42)));
        row(&p, "old", "W", "answered", Some("w-3"), "").await;
        sqlx::query("UPDATE order_journal SET side = 'sell', tif = 'fak', filled = '7' WHERE order_id = 'w-3'").execute(&p).await.unwrap();
        assert_eq!(net_in(&pools, "W", &fills).await.unwrap()[0].shares, dec!(3));
        row(&p, "old", "W", "unknown", None, "").await;
        assert!(net_in(&pools, "W", &fills).await.is_err(), "one is still unaccounted for");
    }

    /// The operator's shares are not the price of not knowing who sold.
    #[tokio::test]
    async fn two_vipers_on_a_leg_are_counted_apart() {
        let p = db().await;
        for (id, strategy, side) in [("t-1", "MakerStrategy", "buy"), ("t-2", "HelmStrategy", "buy"), ("t-3", "HelmStrategy", "sell")] {
            row(&p, "old", "T2", "answered", Some(id), "").await;
            sqlx::query("UPDATE order_journal SET strategy = ?, side = ? WHERE order_id = ?").bind(strategy).bind(side).bind(id).execute(&p).await.unwrap();
        }
        let fills = HashMap::from([("t-1".to_string(), dec!(10)), ("t-2".to_string(), dec!(6)), ("t-3".to_string(), dec!(2))]);
        let of = |v: Vec<Bought>, s: &str| v.into_iter().find(|b| b.strategy == s).map(|b| b.shares);
        let got = net_in(&[p.clone()], "T2", &fills).await.unwrap();
        assert_eq!((of(got.clone(), "MakerStrategy"), of(got, "HelmStrategy")), (Some(dec!(10)), Some(dec!(4))));
        // A count recorded once the order was over needs no venue, which may
        // have forgotten it; without one, a sale is taken as made in full.
        let less = HashMap::from([("t-1".to_string(), dec!(10)), ("t-2".to_string(), dec!(6))]);
        let helm = |v: Vec<Bought>| of(v, "HelmStrategy");
        assert_eq!(helm(net_in(&[p.clone()], "T2", &less).await.unwrap()), None);
        journal::with_store(&p, journal::record_count("t-3", dec!(1))).await;
        assert_eq!(helm(net_in(&[p.clone()], "T2", &less).await.unwrap()), Some(dec!(5)));
        assert_eq!(journal::with_store(&p, resting_ids("T2")).await.unwrap(), ["t-1", "t-2"]);
        // Helm's next sale went out with no answer on record: all it asked for.
        row(&p, "old", "T2", "noted", None, "").await;
        sqlx::query("UPDATE order_journal SET strategy = 'HelmStrategy', side = 'sell', shares = '5' WHERE order_id IS NULL").execute(&p).await.unwrap();
        let got = net_in(&[p], "T2", &fills).await.unwrap();
        assert_eq!((of(got.clone(), "MakerStrategy"), of(got, "HelmStrategy")), (Some(dec!(10)), None));
    }

    /// 2.2.2 and earlier kept no journal. Its quotes are known by their rows,
    /// and only until this version has a run on record.
    #[tokio::test]
    async fn an_older_versions_orders_are_known_by_its_position_rows_once() {
        let p = db().await;
        position(&p, "Q#long", "pending", 1, 0).await;
        position(&p, "H#long", "confirmed", 1, 0).await;
        position(&p, "C#long", "confirmed", 0, 0).await;
        position(&p, "G#long", "pending", 1, 1).await;
        let all = || vec![order("quote", "Q#long", Side::Buy), order("tp", "H#long", Side::Sell), order("buy-on-held", "H#long", Side::Buy),
                          order("adopted", "C#long", Side::Sell), order("ghost", "G#long", Side::Buy), order("none", "N#long", Side::Buy)];
        assert_eq!(ids(&split_in(&[p.clone()], all(), true).await.ours), ["quote", "tp"]);
        assert!(split_in(&[p.clone()], all(), false).await.ours.is_empty(), "at startup only");
        row(&p, "old", "Z", "answered", Some("z"), "").await;
        assert!(split_in(&[p], all(), true).await.ours.is_empty(), "the journal has an earlier run");
    }

    /// Kalshi lists a resting NO buy as a sell on the YES leg.
    #[cfg(feature = "kalshi")]
    #[tokio::test]
    async fn kalshis_yes_book_listing_of_a_no_quote_is_read_back() {
        let p = db().await;
        position(&p, "T#no", "pending", 1, 0).await;
        assert_eq!(ids(&split_in(&[p], vec![order("no-quote", "T#yes", Side::Sell), order("yes-buy", "T#yes", Side::Buy)], true).await.ours), ["no-quote"]);
    }

    #[tokio::test]
    async fn an_unreadable_journal_claims_only_this_runs_orders() {
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        note("own-unread");
        for pools in [vec![], vec![p]] {
            let s = split_in(&pools, vec![order("own-unread", "U", Side::Buy), order("who", "U", Side::Buy)], true).await;
            assert!(!s.checked);
            assert_eq!((ids(&s.ours), ids(&s.others)), (vec!["own-unread"], vec!["who"]));
        }
    }

    struct Book { open: Mutex<Vec<OpenOrder>>, list_fails: Mutex<u32>, canceled: Mutex<Vec<String>> }
    #[async_trait::async_trait]
    impl Execution for Book {
        async fn place_order(&self, _: OrderIntent) -> anyhow::Result<Fill> { unreachable!() }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, id: OrderId) -> anyhow::Result<()> {
            self.open.lock().unwrap().retain(|o| o.order_id != id);
            self.canceled.lock().unwrap().push(id.0);
            Ok(())
        }
        async fn collateral(&self) -> anyhow::Result<Decimal> { unreachable!() }
        async fn positions(&self) -> anyhow::Result<Vec<Position>> { unreachable!() }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(None) }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<MarketFacts>> { Ok(None) }
        async fn open_orders(&self) -> anyhow::Result<Vec<OpenOrder>> {
            let mut f = self.list_fails.lock().unwrap();
            if *f > 0 { *f -= 1; anyhow::bail!("listing down"); }
            Ok(self.open.lock().unwrap().clone())
        }
    }

    #[tokio::test]
    async fn a_live_start_cancels_our_leftovers_and_leaves_the_operators_orders() {
        let p = db().await;
        row(&p, "old", "S", "answered", Some("left-1"), "").await;
        let v = Book { open: Mutex::new(vec![order("left-1", "S", Side::Buy), order("by-hand", "S", Side::Sell)]), list_fails: Mutex::new(1), canceled: Default::default() };
        let left = sweep_in(&[p], &v).await.unwrap();
        assert_eq!(*v.canceled.lock().unwrap(), ["left-1"]);
        assert_eq!((left.count, left.checked), (1, true));
    }

    #[tokio::test]
    async fn a_start_that_cannot_read_anything_cancels_nothing() {
        let v = Book { open: Mutex::new(vec![order("q", "S", Side::Buy)]), list_fails: Mutex::new(99), canceled: Default::default() };
        assert!(sweep_in(&[db().await], &v).await.is_none());
        v.list_fails.lock().map(|mut f| *f = 0).unwrap();
        assert!(!sweep_in(&[], &v).await.unwrap().checked);
        assert!(v.canceled.lock().unwrap().is_empty());
    }
}
