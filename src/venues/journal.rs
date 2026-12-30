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

//! [B184] The order journal: every order is on disk before it is sent.
//!
//! [`unknown`](super::unknown) holds a viper's buys while an order's fate is
//! unknown, but in memory: a restart in that window forgot it, and the viper
//! could buy the same contracts again. So each venue writes a row here before
//! an order leaves (`sending`) and moves it when the outcome is known. Rows a
//! previous run left open are read back at startup, before a viper trades, and
//! become holds again; the venue is then asked about them like any other.
//!
//! The venues do this at the point of sending, so no caller can skip it. Who
//! is sending travels in a task-local [`Owner`], set with [`owned`].
//!
//! A buy that cannot be recorded is refused. A sell never is: a database
//! problem must not trap a position.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::{Row, SqlitePool};
use tracing::{error, info, warn};

use crate::state::OrderParams;
use crate::venues::core::{Fill, MarketId, OrderIntent, Side, TimeInForce};
use crate::venues::unknown::{self, UnknownOutcome};

/// Longest a buy waits for its row; then it is refused.
const BUY_WRITE_LIMIT: Duration = Duration::from_secs(1);
/// Longest a sell waits for its row; then it goes without one.
const SELL_WRITE_LIMIT: Duration = Duration::from_millis(250);
/// After a failed write, buys are refused at once for this long, so exits do
/// not wait behind a failing database on every tick.
const RETRY_AFTER: Duration = Duration::from_secs(5);
/// A write slower than this is logged: it delays the order.
const SLOW_WRITE: Duration = Duration::from_millis(100);
/// An open row older than this is not held again: its market is gone.
const EXPIRE_MS: i64 = 48 * 3600 * 1000;
/// Finished rows are kept this long.
const KEEP_MS: i64 = 30 * 24 * 3600 * 1000;
/// Those of orders that can rest are kept longer: the row is what shows a
/// resting order is DRADIS's.
const KEEP_RESTING_MS: i64 = 180 * 24 * 3600 * 1000;
/// Old rows are removed at startup and every this many orders.
const PRUNE_EVERY: i64 = 1_000;

/// What kind of order a row is, which decides what a restart does with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Kind {
    /// Nobody said: recorded, never held.
    #[default]
    Other,
    Single,
    /// One leg of a pair, or a repair of one: held, never booked alone.
    Pair,
    /// A basket leg: `basket_exec::recover` settles it from its own table.
    Basket,
    /// The caller's own [E148]: `external::orders::recover` settles it.
    External,
}

impl Kind {
    fn text(self) -> &'static str {
        match self { Kind::Other => "other", Kind::Single => "single", Kind::Pair => "pair", Kind::Basket => "basket", Kind::External => "external" }
    }
}

/// Who is sending an order.
#[derive(Debug, Clone, Default)]
pub struct Owner {
    pub squadron: String,
    pub strategy: String,
    pub market_name: String,
    pub condition_id: String,
    pub kind: Kind,
    /// What the account held of the leg before the order, where it was read.
    pub baseline: Decimal,
}

impl Owner {
    pub fn new(squadron: &str, strategy: &str, market_name: &str, kind: Kind) -> Self {
        Self { squadron: squadron.into(), strategy: strategy.into(), market_name: market_name.into(), kind, ..Default::default() }
    }
    pub fn of(squadron: &str, strategy: &str, params: &OrderParams, kind: Kind) -> Self {
        Self { condition_id: params.condition_id.clone(), ..Self::new(squadron, strategy, &params.market_name, kind) }
    }
    pub fn holding(mut self, baseline: Decimal) -> Self {
        self.baseline = baseline;
        self
    }
}

tokio::task_local! { static OWNER: Owner; }

/// Run `send`, an order placement, as `owner`'s.
pub async fn owned<F: std::future::Future>(owner: Owner, send: F) -> F::Output {
    OWNER.scope(owner, Box::pin(send)).await
}

/// The owner of the order being sent, if it named one.
pub fn owner() -> Owner {
    OWNER.try_with(Clone::clone).unwrap_or_default()
}

/// An order refused because it could not be recorded first. Nothing was sent.
#[derive(Debug)]
pub struct NotRecorded(String);

/// A viper's buy refused because the caller of External Orders has the market
/// [E148]. Nothing was sent.
#[derive(Debug)]
pub struct CallersMarket;

impl std::fmt::Display for CallersMarket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "order not sent: your own software holds or is trading this market through External Orders")
    }
}
impl std::error::Error for CallersMarket {}

/// A buy refused because the operator's wallet has not granted the venue's
/// contracts what the market needs [B188]. Nothing was sent.
#[derive(Debug)]
pub struct NotApproved {
    /// Read, and missing; else the chain has not answered yet.
    pub read: bool,
}

impl NotApproved {
    fn reason(&self) -> &'static str {
        if self.read { "buys on this market wait for your wallet's permission: Setup, Venue, Wallet Permissions" }
        else { "buys on this market wait until your wallet's permissions can be read from Polygon: check the RPC" }
    }
}

impl std::fmt::Display for NotApproved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "order not sent: {}", self.reason()) }
}
impl std::error::Error for NotApproved {}

impl std::fmt::Display for NotRecorded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "order not sent: {}", self.0)
    }
}
impl std::error::Error for NotRecorded {}

/// A buy refused before it was sent, for no fault of the viper's.
pub fn held_back(e: &anyhow::Error) -> bool {
    e.downcast_ref::<NotRecorded>().is_some() || e.downcast_ref::<CallersMarket>().is_some() || e.downcast_ref::<NotApproved>().is_some()
}

/// The line a viper's card shows for a buy refused here.
pub fn card_reason(e: &anyhow::Error) -> &'static str {
    if e.downcast_ref::<CallersMarket>().is_some() {
        crate::external::STAYS_OUT
    } else if let Some(n) = e.downcast_ref::<NotApproved>() {
        n.reason()
    } else {
        "buys wait: the engine could not record the order in its database first"
    }
}

#[derive(Default)]
struct State {
    /// Rows a previous run left open have been read back.
    loaded: AtomicBool,
    loading: tokio::sync::Mutex<()>,
    retry_at: Mutex<Option<Instant>>,
}

struct Store {
    /// New rows go to the first; open rows are read from all.
    pools: Vec<SqlitePool>,
    state: Arc<State>,
}

#[cfg(test)]
tokio::task_local! { static TEST_STORE: (SqlitePool, Arc<State>); }

/// `None` only in a test that set no database.
#[cfg(test)]
fn store() -> Option<Store> {
    TEST_STORE.try_with(|(p, s)| Store { pools: vec![p.clone()], state: s.clone() }).ok()
}

#[cfg(not(test))]
fn store() -> Option<Store> {
    static S: OnceLock<Arc<State>> = OnceLock::new();
    let mut pools: Vec<SqlitePool> = crate::helpers::db::pool().cloned().into_iter().collect();
    let first = pools.first().map(|p| p.connect_options().get_filename().to_path_buf());
    pools.extend(crate::helpers::db::all_pools().into_iter().filter(|p| Some(p.connect_options().get_filename().to_path_buf()) != first));
    Some(Store { pools, state: S.get_or_init(Default::default).clone() })
}

/// Every database a journal row may be in.
pub(crate) fn pools() -> Vec<SqlitePool> {
    store().map(|s| s.pools).unwrap_or_default()
}

/// This process, so its own rows are never taken for a previous run's.
pub(crate) fn run() -> &'static str {
    static R: OnceLock<String> = OnceLock::new();
    R.get_or_init(|| format!("{}-{}", Utc::now().timestamp_micros(), std::process::id()))
}

pub(crate) async fn create_table(pool: &SqlitePool) {
    for sql in [
        "CREATE TABLE IF NOT EXISTS order_journal (
            id           INTEGER PRIMARY KEY AUTOINCREMENT,
            run          TEXT    NOT NULL,
            sent_ms      INTEGER NOT NULL,
            reference    TEXT    NOT NULL,
            squadron_id  TEXT    NOT NULL,
            strategy     TEXT    NOT NULL,
            kind         TEXT    NOT NULL,
            token_id     TEXT    NOT NULL,
            market       TEXT    NOT NULL,
            condition_id TEXT    NOT NULL,
            side         TEXT    NOT NULL,
            price        TEXT    NOT NULL,
            shares       TEXT    NOT NULL,
            tif          TEXT    NOT NULL,
            post_only    INTEGER NOT NULL,
            is_neg_risk  INTEGER NOT NULL,
            fee_bps      INTEGER NOT NULL,
            baseline     TEXT    NOT NULL,
            state        TEXT    NOT NULL,
            order_id     TEXT,
            filled       TEXT,
            note         TEXT,
            done_ms      INTEGER
        )",
        "CREATE INDEX IF NOT EXISTS idx_order_journal_order ON order_journal(order_id)",
        "CREATE INDEX IF NOT EXISTS idx_order_journal_reference ON order_journal(reference)",
        "CREATE INDEX IF NOT EXISTS idx_order_journal_token ON order_journal(token_id, sent_ms)",
        "CREATE INDEX IF NOT EXISTS idx_order_journal_open ON order_journal(state) WHERE state IN ('sending', 'unknown')",
    ] {
        if let Err(e) = sqlx::query(sql).execute(pool).await {
            warn!("⚠️ order journal: table could not be prepared: {e}");
        }
    }
}

fn tif_text(t: TimeInForce) -> &'static str {
    match t { TimeInForce::Gtc => "gtc", TimeInForce::Gtd => "gtd", TimeInForce::Fak => "fak", TimeInForce::Fok => "fok" }
}

fn tif_of(s: &str) -> TimeInForce {
    match s { "gtc" => TimeInForce::Gtc, "gtd" => TimeInForce::Gtd, "fok" => TimeInForce::Fok, _ => TimeInForce::Fak }
}

fn side_text(s: Side) -> &'static str {
    match s { Side::Buy => "buy", Side::Sell => "sell" }
}

/// One order's row. Dropped unfinished (its sender was canceled mid-send), the
/// order is held in this run too; if the process dies, the next one holds it.
#[derive(Debug)]
#[must_use]
pub struct Entry(Option<Sent>);

#[derive(Debug)]
struct Sent {
    pool: SqlitePool,
    id: i64,
    intent: OrderIntent,
    reference: String,
    owner: Owner,
    at: DateTime<Utc>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let Some(s) = self.0.take() else { return };
        let (o, leg) = (&s.owner, &s.intent.market);
        if matches!(s.intent.side, Side::Sell) { return unknown::note_lost_sell(&o.squadron, &o.strategy, leg); }
        if !matches!(o.kind, Kind::Single | Kind::Pair) { return; }
        warn!("[{}] {}: a buy of {leg} was cut off before its answer — held until the venue says what became of it", o.squadron, o.strategy);
        let params = OrderParams {
            token_id: leg.clone(), price: s.intent.price, shares: s.intent.quantity, fee_bps: s.intent.fee_bps, is_neg_risk: s.intent.is_neg_risk,
            market_name: o.market_name.clone(), condition_id: o.condition_id.clone(), order_type: s.intent.tif, post_only: s.intent.post_only, ghost_mode: false,
        };
        let u = UnknownOutcome { reference: s.reference.clone(), sent_at: s.at, leg: leg.clone() };
        unknown::hold(&o.squadron, &o.strategy, &params, &u, o.kind == Kind::Pair, o.baseline);
    }
}

/// Record an order about to be sent. For a buy an error means it must not be;
/// a sell always gets an entry.
pub async fn begin(intent: &OrderIntent, reference: &str) -> anyhow::Result<Entry> {
    crate::venues::ownership::note(reference);
    let Some(st) = store() else { return Ok(Entry(None)) };
    let buy = matches!(intent.side, Side::Buy);
    let owner = owner();
    let Some(pool) = st.pools.first() else {
        return refuse(&st, buy, intent, "no database is open");
    };
    if buy {
        if st.state.retry_at.lock().unwrap_or_else(|p| p.into_inner()).is_some_and(|at| Instant::now() < at) {
            return Err(NotRecorded("the last write to the order journal failed".into()).into());
        }
        if !st.state.loaded.load(Ordering::Acquire) {
            if !matches!(tokio::time::timeout(BUY_WRITE_LIMIT, load_from(&st)).await, Ok(true)) {
                return refuse(&st, buy, intent, "orders from before the restart could not be read");
            }
            // The caller asked for a hold before there was one to find.
            if unknown::is_held(&owner.squadron, &owner.strategy, &intent.market) {
                return Err(NotRecorded("an order from before the restart is not accounted for".into()).into());
            }
        }
    }
    if buy && unknown::restored_leg(&owner.squadron, &owner.strategy, &intent.market) {
        return Err(NotRecorded("an order from before the restart is not accounted for".into()).into());
    }
    let vipers = buy && owner.strategy != crate::external::STRATEGY;
    if vipers {
        if let Err(e) = crate::external::ensure_loaded().await {
            return refuse(&st, buy, intent, &format!("the markets External Orders holds could not be read ({e:#})"));
        }
        if crate::external::claimed(intent.market.as_str(), false) { return Err(CallersMarket.into()); }
    }
    let started = Instant::now();
    let limit = if buy { BUY_WRITE_LIMIT } else { SELL_WRITE_LIMIT };
    let written = tokio::time::timeout(limit, insert(pool, intent, reference, &owner)).await;
    let took = started.elapsed();
    if took > SLOW_WRITE { warn!("⏱️ order journal: the write before a {} took {} ms", side_text(intent.side), took.as_millis()); }
    match written {
        Ok(Ok(id)) => {
            if id % PRUNE_EVERY == 0 { tokio::spawn(prune(pool.clone())); }
            let entry = Entry(Some(Sent { pool: pool.clone(), id, intent: intent.clone(), reference: reference.to_string(), owner, at: Utc::now() }));
            // Again now that the row is there. The caller claims first and then
            // looks for rows, so of two buys at once one sees the other.
            if vipers && crate::external::claimed(intent.market.as_str(), false) {
                entry.unsent().await;
                return Err(CallersMarket.into());
            }
            Ok(entry)
        }
        Ok(Err(e)) => refuse(&st, buy, intent, &format!("the order journal could not be written ({e})")),
        Err(_) => refuse(&st, buy, intent, &format!("the order journal did not answer in {} ms", limit.as_millis())),
    }
}

fn refuse(st: &Store, buy: bool, intent: &OrderIntent, why: &str) -> anyhow::Result<Entry> {
    if !buy {
        warn!("order journal: {why} — selling {} without a record of it", intent.market);
        return Ok(Entry(None));
    }
    error!("🛑 order journal: {why} — buys are refused, exits still go out");
    *st.state.retry_at.lock().unwrap_or_else(|p| p.into_inner()) = Some(Instant::now() + RETRY_AFTER);
    Err(NotRecorded(why.to_string()).into())
}

async fn insert(pool: &SqlitePool, i: &OrderIntent, reference: &str, o: &Owner) -> Result<i64, sqlx::Error> {
    sqlx::query(
        "INSERT INTO order_journal (run, sent_ms, reference, squadron_id, strategy, kind, token_id, market, condition_id,
             side, price, shares, tif, post_only, is_neg_risk, fee_bps, baseline, state)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'sending')",
    )
    .bind(run()).bind(Utc::now().timestamp_millis()).bind(reference).bind(&o.squadron).bind(&o.strategy).bind(o.kind.text())
    .bind(i.market.as_str()).bind(&o.market_name).bind(&o.condition_id)
    .bind(side_text(i.side)).bind(i.price.to_string()).bind(i.quantity.to_string()).bind(tif_text(i.tif))
    .bind(i.post_only).bind(i.is_neg_risk).bind(i64::from(i.fee_bps)).bind(o.baseline.to_string())
    .execute(pool).await.map(|r| r.last_insert_rowid())
}

impl Entry {
    /// The order ended as `result` says; `lost` whether its error leaves the
    /// outcome unknown.
    pub async fn finish(self, result: &anyhow::Result<Fill>, lost: bool) {
        if let Ok(f) = result { crate::venues::ownership::note(&f.order_id.0); }
        match result {
            Ok(f) => self.write("answered", Some((f.order_id.0.clone(), f.filled)), String::new()).await,
            Err(e) => self.write(if lost { "unknown" } else { "refused" }, None, format!("{e:#}")).await,
        }
    }

    /// Recorded, but never sent.
    pub async fn unsent(self) {
        self.write("unsent", None, String::new()).await;
    }

    /// The write goes on by itself if it is slow: the answer it records is
    /// waiting to be booked, and a row left open only asks the venue again.
    async fn write(mut self, state: &'static str, order: Option<(String, Decimal)>, note: String) {
        let Some(Sent { pool, id, .. }) = self.0.take() else { return };
        let job = tokio::spawn(async move {
            let (oid, filled) = order.map(|(o, f)| (Some(o), Some(f.to_string()))).unwrap_or_default();
            let note: String = note.chars().take(300).collect();
            for attempt in 0..3 {
                if attempt > 0 { tokio::time::sleep(Duration::from_secs(1)).await; }
                match sqlx::query("UPDATE order_journal SET state = ?, order_id = ?, filled = ?, note = ?, done_ms = ? WHERE id = ? AND state = 'sending'")
                    .bind(state).bind(&oid).bind(&filled).bind(&note).bind(Utc::now().timestamp_millis()).bind(id).execute(&pool).await
                {
                    Ok(_) => return,
                    Err(e) => warn!("order journal: outcome of order row {id} not written: {e}"),
                }
            }
        });
        let _ = tokio::time::timeout(SELL_WRITE_LIMIT, job).await;
    }
}

/// A held order is accounted for: close its rows, and nothing sent after it.
pub(crate) fn settled(squadron: &str, strategy: &str, leg: &MarketId, sent_at: DateTime<Utc>) {
    let Some(st) = store() else { return };
    let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
    let (sq, s, k) = (squadron.to_string(), strategy.to_string(), leg.as_str().to_string());
    rt.spawn(async move {
        for pool in &st.pools {
            for attempt in 0..3 {
                if attempt > 0 { tokio::time::sleep(Duration::from_secs(1)).await; }
                match sqlx::query(
                    "UPDATE order_journal SET state = 'settled', done_ms = ?
                     WHERE state IN ('sending', 'unknown') AND side = 'buy' AND squadron_id = ? AND strategy = ? AND token_id = ? AND sent_ms <= ?",
                ).bind(Utc::now().timestamp_millis()).bind(&sq).bind(&s).bind(&k).bind(sent_at.timestamp_millis()).execute(pool).await {
                    Ok(_) => break,
                    Err(e) => warn!("order journal: settled order on {k} not written: {e}"),
                }
            }
        }
    });
}

/// At startup, before anything trades: orders a previous run left open are
/// held again. Failing here is not fatal: buys are refused until it succeeds.
pub async fn load() {
    let Some(st) = store() else { return };
    if !load_from(&st).await {
        error!("🛑 order journal: orders from before the restart could not be read — buys are refused until they can be");
    }
    // [E148] And which markets are the caller's, for the gates that do not wait.
    if let Err(e) = crate::external::ensure_loaded().await { error!("🛑 external orders: not readable yet: {e:#}"); }
}

/// The venue's id for this viper's latest buy of `leg`, or its latest sale if
/// that was at `sale_at`. `None` too when that order's id is not known: an
/// older order's says nothing about it.
pub(crate) async fn last_order_id(squadron: &str, strategy: &str, leg: &str, sale_at: Option<Decimal>) -> Option<String> {
    let mut latest: Option<(i64, Option<String>, String)> = None;
    for pool in pools() {
        let row: Option<(i64, Option<String>, String)> = sqlx::query_as(
            "SELECT sent_ms, order_id, price FROM order_journal WHERE token_id = ? AND side = ? AND squadron_id = ? AND strategy = ?
              AND state NOT IN ('refused', 'unsent') ORDER BY sent_ms DESC, id DESC LIMIT 1",
        ).bind(leg).bind(if sale_at.is_some() { "sell" } else { "buy" }).bind(squadron).bind(strategy).fetch_optional(&pool).await.ok()?;
        if row.as_ref().map(|r| r.0) > latest.as_ref().map(|r| r.0) { latest = row; }
    }
    let (_, id, price) = latest?;
    let same = |p: Decimal| price.parse::<Decimal>().is_ok_and(|q| (p - q).abs() < Decimal::new(1, 2));
    id.filter(|_| sale_at.is_none_or(same))
}

/// What an order that is over filled in all. Its row then answers for it.
#[cfg_attr(not(feature = "intl_clob"), allow(dead_code))]
pub(crate) async fn record_count(order_id: &str, filled: Decimal) {
    for pool in pools() {
        if let Err(e) = sqlx::query("UPDATE order_journal SET state = 'counted', filled = ? WHERE order_id = ? AND state NOT IN ('sending', 'unknown', 'counted')")
            .bind(filled.to_string()).bind(order_id).execute(&pool).await
        {
            warn!("order journal: count of order {order_id} not written: {e}");
        }
    }
}

/// What the journal says of one order of the caller's.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct Noted {
    pub id: i64,
    pub sent_ms: i64,
    pub reference: String,
    pub state: String,
    pub order_id: Option<String>,
    pub filled: Option<String>,
    pub note: Option<String>,
    pub is_neg_risk: bool,
}

/// The caller's order on `leg` sent at or after `since_ms`. One at a time goes
/// out per market, so the first one is it.
pub(crate) async fn externals_order(pool: &SqlitePool, leg: &str, side: &str, since_ms: i64) -> Result<Option<Noted>, sqlx::Error> {
    sqlx::query_as("SELECT id, sent_ms, reference, state, order_id, filled, note, is_neg_risk FROM order_journal
                     WHERE token_id = ? AND side = ? AND kind = 'external' AND sent_ms >= ? ORDER BY id LIMIT 1")
        .bind(leg).bind(side).bind(since_ms).fetch_optional(pool).await
}

/// That order is accounted for.
pub(crate) async fn external_settled(pool: &SqlitePool, id: i64) {
    if let Err(e) = sqlx::query("UPDATE order_journal SET state = 'settled', done_ms = ? WHERE id = ? AND state IN ('sending', 'unknown')")
        .bind(Utc::now().timestamp_millis()).bind(id).execute(pool).await
    {
        warn!("order journal: settled row {id} not written: {e}");
    }
}

/// Has a viper an order in either leg whose fate is open, or one sent since
/// `since_ms` that may still be on its way into the records?
pub(crate) async fn viper_order_on(pools: &[SqlitePool], legs: [&str; 2], since_ms: i64) -> Result<bool, sqlx::Error> {
    for pool in pools {
        let n: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM order_journal WHERE token_id IN (?, ?) AND kind != 'external'
                AND (state IN ('sending', 'unknown') OR (sent_ms >= ? AND state NOT IN ('refused', 'unsent'))) LIMIT 1",
        ).bind(legs[0]).bind(legs[1]).bind(since_ms).fetch_optional(pool).await?;
        if n.is_some() { return Ok(true); }
    }
    Ok(false)
}

async fn prune(pool: SqlitePool) {
    let now = Utc::now().timestamp_millis();
    if let Err(e) = sqlx::query("DELETE FROM order_journal WHERE state NOT IN ('sending', 'unknown') AND sent_ms < CASE WHEN tif IN ('gtc', 'gtd') THEN ? ELSE ? END")
        .bind(now - KEEP_RESTING_MS).bind(now - KEEP_MS).execute(&pool).await
    {
        warn!("order journal: old rows not removed: {e}");
    }
}

async fn load_from(st: &Store) -> bool {
    let _one = st.state.loading.lock().await;
    if st.state.loaded.load(Ordering::Acquire) { return true; }
    if st.pools.is_empty() { return false; }
    let now = Utc::now().timestamp_millis();
    // Every database read before any row is acted on.
    let mut open = Vec::new();
    for pool in &st.pools {
        // Newest first: of a viper's orders on one market the last one held is
        // asked about first, and the oldest is the one sure to have been sent.
        match sqlx::query("SELECT * FROM order_journal WHERE state IN ('sending', 'unknown') AND run != ? ORDER BY id DESC").bind(run()).fetch_all(pool).await {
            Ok(rows) => open.extend(rows.into_iter().map(|r| (pool, r))),
            Err(e) => { warn!("order journal: open orders could not be read: {e}"); return false; }
        }
    }
    let mut held = 0usize;
    for (pool, r) in &open {
        let (id, sent_ms): (i64, i64) = (r.get("id"), r.get("sent_ms"));
        let (squadron, strategy, kind, side): (String, String, String, String) = (r.get("squadron_id"), r.get("strategy"), r.get("kind"), r.get("side"));
        let dec = |c: &str| r.get::<String, _>(c).parse::<Decimal>().unwrap_or_default();
        let token = MarketId::new(r.get::<String, _>("token_id"));
        let sent_at = DateTime::from_timestamp_millis(sent_ms).unwrap_or_else(Utc::now);
        if kind == "external" { continue; }
        let close_as = if now - sent_ms > EXPIRE_MS {
            Some("expired")
        } else if side == "sell" {
            unknown::note_lost_sell(&squadron, &strategy, &token);
            Some("noted")
        } else if kind == "basket" {
            Some("basket")
        } else if kind == "other" || strategy.is_empty() {
            warn!("🛑 order journal: a buy of {} {token} sent {sent_at} by no viper was never accounted for — check the account", dec("shares"));
            Some("noted")
        } else {
            None
        };
        if let Some(state) = close_as {
            if let Err(e) = sqlx::query("UPDATE order_journal SET state = ?, done_ms = ? WHERE id = ?").bind(state).bind(now).bind(id).execute(*pool).await {
                warn!("order journal: row {id} not closed: {e}");
            }
            continue;
        }
        let params = OrderParams {
            token_id: token.clone(), price: dec("price"), shares: dec("shares"), fee_bps: u16::try_from(r.get::<i64, _>("fee_bps")).unwrap_or(0),
            is_neg_risk: r.get("is_neg_risk"), market_name: r.get("market"), condition_id: r.get("condition_id"),
            order_type: tif_of(&r.get::<String, _>("tif")), post_only: r.get("post_only"), ghost_mode: false,
        };
        warn!("📌 [{squadron}] {strategy}: a buy of {} {token} @ {} sent {sent_at}, before the restart, was never accounted for — held until the venue says what became of it",
              params.shares, params.price);
        unknown::hold_again(&squadron, &strategy, &params, &UnknownOutcome { reference: r.get("reference"), sent_at, leg: token }, kind == "pair", dec("baseline"));
        held += 1;
    }
    for pool in &st.pools { prune(pool.clone()).await; }
    info!("📓 Order journal ready: {held} order(s) from before the restart held");
    st.state.loaded.store(true, Ordering::Release);
    true
}

/// Run `f` with a database that has no journal table.
/// Run `f` with `p` as the only database.
#[cfg(test)]
pub(crate) async fn with_store<F: std::future::Future>(p: &SqlitePool, f: F) -> F::Output {
    TEST_STORE.scope((p.clone(), Default::default()), f).await
}

#[cfg(test)]
pub(crate) async fn with_broken_store<F: std::future::Future>(f: F) -> F::Output {
    let p = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
    TEST_STORE.scope((p, Default::default()), f).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_last_order_is_never_an_older_one() {
        let p = db().await;
        let put = |ms: i64, side: &'static str, price: &'static str, state: &'static str, id: Option<&'static str>| sqlx::query(
            "INSERT INTO order_journal (run, sent_ms, reference, squadron_id, strategy, kind, token_id, market, condition_id, side, price, shares, tif, post_only, is_neg_risk, fee_bps, baseline, state, order_id)
             VALUES ('r', ?, '', 'sq', 'M', 'single', 'T', 'm', 'c', ?, ?, '10', 'gtc', 1, 0, 0, '0', ?, ?)").bind(ms).bind(side).bind(price).bind(state).bind(id).execute(&p);
        let last = |sale: Option<Decimal>| { let p = &p; async move { within(p, last_order_id("sq", "M", "T", sale)).await } };
        put(1, "buy", "0.4", "answered", Some("b1")).await.unwrap();
        put(2, "buy", "0.4", "refused", None).await.unwrap();
        put(2, "sell", "0.60", "answered", Some("s1")).await.unwrap();
        assert_eq!(last(None).await.as_deref(), Some("b1"), "a refused order never was one");
        assert_eq!((last(Some(dec!(0.6))).await.as_deref(), last(Some(dec!(0.65))).await), (Some("s1"), None));
        put(3, "buy", "0.4", "unknown", None).await.unwrap();
        assert_eq!(last(None).await, None, "the latest one's id is not known");
    }
    use crate::venues::core::OrderId;
    use rust_decimal_macros::dec;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn db() -> SqlitePool {
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        create_table(&p).await;
        p
    }
    async fn within<F: std::future::Future>(p: &SqlitePool, f: F) -> F::Output {
        TEST_STORE.scope((p.clone(), Default::default()), f).await
    }
    fn intent(leg: &str, side: Side) -> OrderIntent {
        OrderIntent { market: MarketId::new(leg), side, quantity: dec!(20), price: dec!(0.98), tif: TimeInForce::Gtc,
            post_only: true, expiration_secs: 0, is_neg_risk: true, fee_bps: 7 }
    }
    /// [E148] The caller's own buy goes; a viper's does not, on either leg.
    /// Its sells always do.
    #[tokio::test]
    async fn no_viper_buys_in_the_callers_market() {
        let p = db().await;
        crate::external::claim("CM1#yes", "CM1#no", false);
        crate::external::claim("CM2#yes", "CM2#no", true);
        within(&p, async {
            for leg in ["CM1#yes", "CM1#no"] {
                let e = begin(&intent(leg, Side::Buy), "").await.unwrap_err();
                assert!(held_back(&e) && card_reason(&e).starts_with("stays out"), "{e:#}");
            }
            assert!(states(&p).await.is_empty());
            begin(&intent("CM1#yes", Side::Sell), "").await.unwrap().unsent().await;
            begin(&intent("CM2#yes", Side::Buy), "").await.unwrap().unsent().await;
            let own = Owner::new(crate::external::SQUADRON, crate::external::STRATEGY, "m", Kind::Other);
            owned(own, begin(&intent("CM1#yes", Side::Buy), "")).await.unwrap().unsent().await;
        }).await;
    }

    async fn states(p: &SqlitePool) -> Vec<String> {
        sqlx::query_scalar("SELECT state FROM order_journal ORDER BY id").fetch_all(p).await.unwrap()
    }
    /// As if the process had died and another had started.
    async fn restart(p: &SqlitePool) {
        sqlx::query("UPDATE order_journal SET run = 'earlier'").execute(p).await.unwrap();
    }
    fn who(sq: &str, kind: Kind) -> Owner { Owner::new(sq, "S", "m", kind).holding(dec!(3)) }

    #[tokio::test]
    async fn an_order_is_recorded_before_it_is_sent_and_moved_when_answered() {
        let p = db().await;
        within(&p, async {
            let e = owned(who("jr-1", Kind::Single), begin(&intent("J1#yes", Side::Buy), "cid")).await.unwrap();
            assert_eq!(states(&p).await, ["sending"]);
            e.finish(&Ok(Fill { order_id: OrderId("o1".into()), market: MarketId::new("J1#yes"), filled: dec!(20), price: dec!(0.98), fee: dec!(0) }), false).await;
            let r = sqlx::query("SELECT * FROM order_journal").fetch_one(&p).await.unwrap();
            assert_eq!((r.get::<String, _>("state").as_str(), r.get::<String, _>("order_id").as_str(), r.get::<String, _>("filled").as_str(),
                r.get::<String, _>("squadron_id").as_str(), r.get::<String, _>("reference").as_str()), ("answered", "o1", "20", "jr-1", "cid"));
            begin(&intent("J1#yes", Side::Buy), "").await.unwrap().finish(&Err(anyhow::anyhow!("400")), false).await;
            begin(&intent("J1#yes", Side::Buy), "").await.unwrap().finish(&Err(anyhow::anyhow!("503")), true).await;
            assert_eq!(states(&p).await, ["answered", "refused", "unknown"]);
        }).await;
    }

    #[tokio::test]
    async fn an_order_open_at_a_restart_is_held_again_until_settled() {
        let p = db().await;
        let leg = MarketId::new("J2#yes");
        within(&p, async {
            std::mem::forget(owned(who("jr-2", Kind::Single), begin(&intent("J2#yes", Side::Buy), "cid-2")).await.unwrap());
            load().await;
            assert!(!unknown::is_held("jr-2", "S", &leg), "this run's own order is not a leftover");
        }).await;
        restart(&p).await;
        within(&p, async {
            load().await;
            let h = unknown::held_order("jr-2", "S", &leg).expect("held");
            assert_eq!((h.reference.as_str(), h.baseline, h.params.price, h.params.shares, h.params.order_type, h.params.is_neg_risk, h.params.fee_bps, h.pair),
                ("cid-2", dec!(3), dec!(0.98), dec!(20), TimeInForce::Gtc, true, 7, false));
            assert_eq!(states(&p).await, ["sending"], "still open: a second restart holds it too");
            unknown::release("jr-2", "S", &leg);
            for _ in 0..50 {
                if states(&p).await == ["settled"] { return; }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("not settled: {:?}", states(&p).await);
        }).await;
    }

    #[tokio::test]
    async fn a_restart_holds_only_what_a_viper_can_settle() {
        let p = db().await;
        within(&p, async {
            for (leg, kind, side) in [("J3a#yes", Kind::Basket, Side::Buy), ("J3b#yes", Kind::Other, Side::Buy), ("J3c#yes", Kind::Single, Side::Sell),
                                      ("J3d#yes", Kind::Single, Side::Buy), ("J3e#yes", Kind::Pair, Side::Buy), ("J3e#no", Kind::Pair, Side::Buy)] {
                std::mem::forget(owned(who("jr-3", kind), begin(&intent(leg, side), "")).await.unwrap());
            }
        }).await;
        restart(&p).await;
        sqlx::query("UPDATE order_journal SET sent_ms = sent_ms - ? WHERE token_id = 'J3d#yes'").bind(EXPIRE_MS + 1).execute(&p).await.unwrap();
        within(&p, load()).await;
        assert_eq!(states(&p).await, ["basket", "noted", "noted", "expired", "sending", "sending"]);
        assert!(unknown::sell_answer_lost_recently("jr-3", "S", &MarketId::new("J3c#yes")));
        let h = unknown::held_order("jr-3", "S", &MarketId::new("J3e#yes")).unwrap();
        assert!(h.pair && h.params.token_id.as_str() == "J3e#yes", "the leg sent first");
        within(&p, async { unknown::release("jr-3", "S", &MarketId::new("J3e#yes")); }).await;
        let h = unknown::held_order("jr-3", "S", &MarketId::new("J3e#yes")).expect("then the other");
        assert_eq!(h.params.token_id.as_str(), "J3e#no");
        for l in ["J3a#yes", "J3b#yes", "J3c#yes", "J3d#yes"] { assert!(!unknown::is_held("jr-3", "S", &MarketId::new(l)), "{l}"); }
    }

    #[tokio::test]
    async fn a_send_cut_off_mid_way_is_held_in_this_run() {
        let p = db().await;
        within(&p, async {
            let send = owned(who("jr-7", Kind::Single), async {
                let _e = begin(&intent("J7#yes", Side::Buy), "cid-7").await.unwrap();
                std::future::pending::<()>().await;
            });
            assert!(tokio::time::timeout(Duration::from_millis(100), send).await.is_err());
        }).await;
        let h = unknown::held_order("jr-7", "S", &MarketId::new("J7#yes")).expect("held");
        assert_eq!(h.reference, "cid-7");
        assert_eq!(states(&p).await, ["sending"], "and still open for a restart");
    }

    #[tokio::test]
    async fn a_failing_database_refuses_buys_and_never_a_sell() {
        let p = db().await;
        within(&p, async {
            load().await;
            sqlx::query("DROP TABLE order_journal").execute(&p).await.unwrap();
            let e = begin(&intent("J4#yes", Side::Buy), "").await.unwrap_err();
            assert!(held_back(&e), "{e:#}");
            assert!(begin(&intent("J4#yes", Side::Sell), "").await.is_ok());
            create_table(&p).await;
            assert!(begin(&intent("J4#yes", Side::Buy), "").await.is_err(), "refused at once for a few seconds, without a write");
        }).await;
    }

    #[tokio::test]
    async fn open_orders_that_cannot_be_read_refuse_buys() {
        with_broken_store(async {
            load().await;
            assert!(held_back(&begin(&intent("J6#yes", Side::Buy), "").await.unwrap_err()));
        }).await;
    }

    #[tokio::test]
    async fn a_buy_waits_until_the_last_runs_orders_are_read() {
        let p = db().await;
        within(&p, async { std::mem::forget(owned(who("jr-5", Kind::Single), begin(&intent("J5#yes", Side::Buy), "")).await.unwrap()); }).await;
        restart(&p).await;
        within(&p, async {
            // load() never ran: the buy itself reads them, and finds its own.
            let e = owned(who("jr-5", Kind::Single), begin(&intent("J5#yes", Side::Buy), "")).await.unwrap_err();
            assert!(held_back(&e), "{e:#}");
            assert!(owned(who("jr-5", Kind::Single), begin(&intent("J5-other#yes", Side::Buy), "")).await.is_ok());
        }).await;
    }

    /// Not a check: how long the write before an order takes on this disk.
    #[tokio::test]
    #[ignore]
    async fn measure_the_write() {
        let path = std::env::temp_dir().join(format!("journal-{}.db", std::process::id()));
        let p = crate::helpers::db::open_shard_pool(path.to_str().unwrap()).await.unwrap();
        create_table(&p).await;
        within(&p, async {
            load().await;
            let mut t = Vec::new();
            for _ in 0..500 {
                let s = Instant::now();
                let e = begin(&intent("JM#yes", Side::Buy), "").await.unwrap();
                t.push(s.elapsed());
                e.unsent().await;
            }
            t.sort();
            println!("write before an order: median {:?}, p99 {:?}, max {:?}", t[250], t[495], t[499]);
        }).await;
        for x in ["", "-wal", "-shm"] { let _ = std::fs::remove_file(format!("{}{x}", path.display())); }
    }
}
