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
//! [E148] The caller's orders, from the request to the booked result.
//!
//! An order is admitted (checked against the caller's own limits and holdings,
//! and written down), then carried out in a task of its own, so a caller that
//! hangs up strands nothing. What a restart or a lost answer leaves open,
//! [`recover`] settles. An order is never sent twice.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use sqlx::SqlitePool;
use tracing::{info, warn};

use super::store::{self, OrderRow, Traded};
use crate::helpers::db::ExitClaim;
use crate::venues::core::{Execution, MarketFacts, MarketId, OrderIntent, Side, TimeInForce};
use crate::venues::journal;
use crate::venues::unknown::{Seen, RELEASE_AFTER_SECS};

/// The caller's own brakes. The vipers' daily loss limit is not one of them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    pub enabled: bool,
    pub max_order: Decimal,
    pub max_open: Decimal,
    pub per_min: u32,
}

/// What a caller asks for. Numbers are strings, so no float rounds them.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub client_order_id: String,
    pub market: String,
    pub side: String,
    pub shares: String,
    pub limit_price: String,
    #[serde(default)]
    pub tif: Option<String>,
}

/// A request that became no order: nothing is on record and its id is unused.
#[derive(Debug, Clone, PartialEq)]
pub enum Rejected {
    Invalid(String),
    Disabled,
    RateLimited(u32),
    /// The id belongs to a different order.
    IdUsed,
    NotRecorded(String),
    /// The venue or the engine cannot answer now.
    Unavailable(String),
}

struct Order {
    id: String,
    leg: String,
    side: Side,
    shares: Decimal,
    price: Decimal,
}

const VENUE_LIMIT: Duration = Duration::from_secs(10);
/// A viper's order this recent may not be in its records yet.
const VIPER_SETTLES_MS: i64 = 120_000;
/// Shares a fill may differ by from what the account shows, for rounding.
const TOLERANCE: Decimal = Decimal::from_parts(1, 0, 0, false, 2);
/// Where a fill reaches the account late, an order the account does not show
/// is given up on only after this long.
const LATE_CHAIN_SECS: i64 = 600;

fn parse(r: &Request) -> Result<Order, Rejected> {
    let bad = |m: &str| Err(Rejected::Invalid(m.to_string()));
    let id = r.client_order_id.as_str();
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b)) {
        return bad("client_order_id must be 1 to 64 letters, digits, or - _ . :");
    }
    if r.market.is_empty() || r.market.len() > 200 { return bad("market is missing"); }
    let side = match r.side.as_str() { "buy" => Side::Buy, "sell" => Side::Sell, _ => return bad("side must be \"buy\" or \"sell\"") };
    if !matches!(r.tif.as_deref(), None | Some("ioc")) { return bad("tif must be \"ioc\""); }
    let Ok(shares) = r.shares.parse::<Decimal>() else { return bad("shares is not a number") };
    let Ok(price) = r.limit_price.parse::<Decimal>() else { return bad("limit_price is not a number") };
    if shares <= Decimal::ZERO || shares > Decimal::from(1_000_000) || shares.normalize().scale() > if side == Side::Buy { 0 } else { 6 } { return bad("shares must be above 0: whole for a buy, at most 6 decimals for a sell"); }
    if price <= Decimal::ZERO || price >= Decimal::ONE { return bad("limit_price must be between 0 and 1"); }
    if price.normalize().scale() > crate::venues::price_decimals() {
        return Err(Rejected::Invalid(format!("limit_price has more than {} decimals", crate::venues::price_decimals())));
    }
    if side == Side::Buy {
        if shares < crate::venues::min_order_shares() { return Err(Rejected::Invalid(format!("the venue's smallest order is {} shares", crate::venues::min_order_shares()))); }
    }
    Ok(Order { id: id.to_string(), leg: r.market.clone(), side, shares: shares.normalize(), price: price.normalize() })
}

fn side_text(s: Side) -> &'static str { match s { Side::Buy => "buy", Side::Sell => "sell" } }

/// The order already on record under this id, if it is the same one.
async fn earlier(pool: &SqlitePool, o: &Order) -> Result<Option<OrderRow>, Rejected> {
    match store::order(pool, &o.id).await {
        Ok(None) => Ok(None),
        Ok(Some(r)) if r.source == "api" && r.token_id == o.leg && r.side == side_text(o.side) && r.shares() == o.shares && r.price() == o.price => Ok(Some(r)),
        Ok(Some(_)) => Err(Rejected::IdUsed),
        Err(e) => Err(Rejected::Unavailable(format!("the engine's database did not answer: {e}"))),
    }
}

/// One minute of requests. Sells have an allowance of their own, so buys can
/// never use up the way out.
fn within_rate(side: Side, per_min: u32) -> bool {
    static SEEN: Mutex<(VecDeque<Instant>, VecDeque<Instant>)> = Mutex::new((VecDeque::new(), VecDeque::new()));
    let mut s = SEEN.lock().unwrap_or_else(|p| p.into_inner());
    admit_in(if side == Side::Buy { &mut s.0 } else { &mut s.1 }, per_min, Instant::now())
}

fn admit_in(q: &mut VecDeque<Instant>, per_min: u32, now: Instant) -> bool {
    while q.front().is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60)) { q.pop_front(); }
    if q.len() >= per_min as usize { return false; }
    q.push_back(now);
    true
}

// ─── Orders this process is carrying out ─────────────────────────────────────

static ACTIVE: Mutex<Option<HashSet<i64>>> = Mutex::new(None);

/// An order being carried out: [`recover`] leaves it alone until this drops.
pub struct Active(i64);

impl Active {
    fn new(id: i64) -> Self {
        ACTIVE.lock().unwrap_or_else(|p| p.into_inner()).get_or_insert_with(HashSet::new).insert(id);
        Self(id)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        if let Some(s) = ACTIVE.lock().unwrap_or_else(|p| p.into_inner()).as_mut() { s.remove(&self.0); }
    }
}

fn is_active(id: i64) -> bool {
    ACTIVE.lock().unwrap_or_else(|p| p.into_inner()).as_ref().is_some_and(|s| s.contains(&id))
}

/// Checks of the caller's limits and holdings, and the write that makes them
/// count, one order at a time.
pub(super) static ADMIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// An order admitted, and what its sender holds while it runs.
pub struct Admitted {
    pub row: OrderRow,
    active: Active,
    exit: Option<ExitClaim>,
}

/// Either a new order to carry out, or one with nothing left to do.
pub enum Admission {
    Go(Box<Admitted>),
    Done(Box<OrderRow>),
}

/// Take an order from the caller and wait for its result, at most `wait`: the
/// order goes on by itself, and the caller asks again.
pub async fn submit(venue: Arc<dyn Execution>, pool: SqlitePool, limits: Limits, ghost: bool, req: Request, wait: Duration) -> Result<OrderRow, Rejected> {
    match admit(venue.as_ref(), &pool, limits, ghost, &req).await? {
        Admission::Done(r) => Ok(*r),
        Admission::Go(a) => run(venue, pool, *a, wait).await,
    }
}

async fn run(venue: Arc<dyn Execution>, pool: SqlitePool, a: Admitted, wait: Duration) -> Result<OrderRow, Rejected> {
    let row = a.row.clone();
    let task = tokio::spawn({
        let pool = pool.clone();
        async move { carry_out(venue.as_ref(), &pool, a).await }
    });
    let _ = tokio::time::timeout(wait, task).await;
    Ok(store::order(&pool, &row.client_order_id).await.ok().flatten().unwrap_or(row))
}

pub async fn admit(venue: &dyn Execution, pool: &SqlitePool, limits: Limits, ghost: bool, req: &Request) -> Result<Admission, Rejected> {
    let o = parse(req)?;
    if let Some(r) = earlier(pool, &o).await? { return Ok(Admission::Done(Box::new(r))); }
    if o.side == Side::Buy && !limits.enabled { return Err(Rejected::Disabled); }
    if !within_rate(o.side, limits.per_min) { return Err(Rejected::RateLimited(limits.per_min)); }
    // A sale's market is on its position; only a buy needs the venue's word.
    let facts = match o.side { Side::Buy => Some(facts_of(venue, &o.leg).await?), Side::Sell => None };
    place_on_record(pool, limits, ghost, &o, facts, "api").await
}

async fn facts_of(venue: &dyn Execution, leg: &str) -> Result<MarketFacts, Rejected> {
    let id = MarketId::new(leg);
    match tokio::time::timeout(VENUE_LIMIT, venue.leg_facts(&id)).await {
        Ok(Ok(Some(f))) if f.yes_token == id || f.no_token == id => Ok(f),
        Ok(Ok(_)) => Err(Rejected::Invalid("market is not one side of a market this venue has open. Use the id /api/positions reports for it".into())),
        // Kalshi answers an unknown ticker this way.
        Ok(Err(e)) if format!("{e:#}").contains("HTTP 404") => Err(Rejected::Invalid("the venue does not know this market".into())),
        Ok(Err(e)) => Err(Rejected::Unavailable(format!("the venue could not be asked about the market: {e:#}"))),
        Err(_) => Err(Rejected::Unavailable("the venue did not answer in time".into())),
    }
}

/// Refuse an order: a fixed code and a sentence.
type Refusal = (&'static str, String);

async fn place_on_record(pool: &SqlitePool, limits: Limits, ghost: bool, o: &Order, facts: Option<MarketFacts>, source: &str) -> Result<Admission, Rejected> {
    let failed = |e: sqlx::Error| Rejected::NotRecorded(format!("the engine's database did not answer: {e}"));
    let _one = ADMIT.lock().await;
    let held = store::positions(pool).await.map_err(failed)?;
    let open = store::open_orders(pool).await.map_err(failed)?;
    let mine = held.iter().find(|p| p.ghost == ghost && p.token_id == o.leg);
    let other = match (&facts, mine) {
        (Some(f), _) => if f.yes_token.as_str() == o.leg { f.no_token.as_str().to_string() } else { f.yes_token.as_str().to_string() },
        (None, Some(p)) => p.other_leg.clone(),
        (None, None) => String::new(),
    };
    let (market, condition_id, outcome) = match (&facts, mine) {
        (Some(f), _) => (f.question.clone(), f.market_id.as_str().to_string(), f.side_name(&MarketId::new(o.leg.clone()))),
        (None, Some(p)) => (p.market.clone(), p.condition_id.clone(), p.outcome.clone()),
        (None, None) => Default::default(),
    };
    let mut exit = None;
    let refused: Option<Refusal> = 'check: {
        if open.iter().any(|x| x.ghost == ghost && (x.token_id == o.leg || x.other_leg == o.leg)) {
            break 'check Some(("unresolved_order", "an earlier order of yours in this market has no result yet".into()));
        }
        if o.side == Side::Sell {
            let has = mine.map(|p| p.shares()).unwrap_or_default();
            if has < o.shares {
                let elsewhere = if ghost && held.iter().any(|p| !p.ghost && p.token_id == o.leg) { "; a real position cannot be sold here while DRADIS is simulating" } else { "" };
                break 'check Some(("not_held", format!("your software holds {has} here{elsewhere}")));
            }
            if o.shares != has && !o.shares.fract().is_zero() {
                break 'check Some(("invalid_tick_or_size", "sell whole shares, or everything you hold".into()));
            }
            exit = ExitClaim::take(&o.leg);
            if exit.is_none() { break 'check Some(("unresolved_order", "another sale of this position is in progress".into())); }
            break 'check None;
        }
        if mine.is_some() { break 'check Some(("already_held", "your software already holds this side; sell it before buying again".into())); }
        if held.iter().any(|p| p.ghost == ghost && p.token_id == other) {
            break 'check Some(("own_opposite_position", "your software holds the other side of this market; sell that instead".into()));
        }
        if facts.as_ref().is_some_and(|f| f.accepting_orders == Some(false)) { break 'check Some(("market_closed", "the market is not taking orders".into())); }
        let cost = o.shares * o.price;
        if cost > limits.max_order { break 'check Some(("over_order_limit", format!("the order costs ${} and the limit is ${}", cost.normalize(), limits.max_order.normalize()))); }
        let used = in_use(&held, &open, ghost);
        if used + cost > limits.max_open {
            break 'check Some(("over_open_limit", format!("${} is open, this order adds ${}, and the limit is ${}", used.round_dp(2).normalize(), cost.normalize(), limits.max_open.normalize())));
        }
        None
    };
    let now = chrono::Utc::now().timestamp_millis();
    let (state, reason, detail) = match refused { Some((c, m)) => ("refused", Some(c.to_string()), Some(m)), None => ("accepted", None, None) };
    let mut row = OrderRow {
        id: 0, client_order_id: o.id.clone(), created_ms: now, updated_ms: now, ghost, token_id: o.leg.clone(), other_leg: other, market, condition_id, outcome,
        source: source.into(), side: side_text(o.side).into(), price: o.price.to_string(), shares: o.shares.to_string(), tif: "ioc".into(), held_before: "0".into(),
        sent_ms: None, state: state.into(), reason, detail, order_id: None, filled: None, avg_price: None, fee: None,
    };
    let go = row.state == "accepted";
    // Before the row, so no viper can enter between the two.
    if go { super::claim(&row.token_id, &row.other_leg, ghost); }
    match store::insert_order(pool, &row).await {
        Ok(Some(id)) => row.id = id,
        // The same id came in twice at once: the other one is the order.
        Ok(None) => {
            if go { super::release_if_idle(pool, &row.token_id, &row.other_leg, ghost).await; }
            return match earlier(pool, o).await? { Some(r) => Ok(Admission::Done(Box::new(r))), None => Err(Rejected::IdUsed) };
        }
        Err(e) => {
            if go { super::release_if_idle(pool, &row.token_id, &row.other_leg, ghost).await; }
            return Err(failed(e));
        }
    }
    if !go { return Ok(Admission::Done(Box::new(row))); }
    let active = Active::new(row.id);
    Ok(Admission::Go(Box::new(Admitted { row, active, exit })))
}

/// Dollars the caller has at work: positions at cost, and buys without a result.
pub fn in_use(held: &[store::PositionRow], open: &[OrderRow], ghost: bool) -> Decimal {
    held.iter().filter(|p| p.ghost == ghost).map(|p| p.cost()).sum::<Decimal>()
        + open.iter().filter(|x| x.ghost == ghost && x.is_buy()).map(|x| x.shares() * x.price()).sum::<Decimal>()
}

/// Sell a position for the operator (Close Now), real or simulated as it is,
/// whatever the switch and the mode say.
pub async fn close_now(venue: Arc<dyn Execution>, pool: SqlitePool, leg: &str, ghost: bool, wait: Duration) -> Result<OrderRow, Rejected> {
    let unavailable = |m: String| Rejected::Unavailable(m);
    let p = store::position(&pool, leg, ghost).await.map_err(|e| unavailable(e.to_string()))?.ok_or_else(|| Rejected::Invalid("no such position".into()))?;
    let id = MarketId::new(leg);
    let bid = match tokio::time::timeout(VENUE_LIMIT, venue.best_bid(&id)).await {
        Ok(Ok(Some(b))) if b > Decimal::ZERO => b,
        Ok(Ok(_)) => return Err(unavailable("No live bid to sell into. The position cannot be sold until a bid appears or the market settles.".into())),
        Ok(Err(e)) => return Err(unavailable(format!("Could not read the live bid: {e:#}"))),
        Err(_) => return Err(unavailable("Bid lookup timed out".into())),
    };
    let price = crate::helpers::price::round_to_tick_size((bid - crate::config::SELL_PRICE_OFFSET).max(crate::config::MIN_SELL_LIMIT_PRICE));
    let o = Order { id: format!("close-now-{}", chrono::Utc::now().timestamp_micros()), leg: leg.to_string(), side: Side::Sell, shares: p.shares(), price };
    let none = Limits { enabled: false, max_order: Decimal::ZERO, max_open: Decimal::ZERO, per_min: 0 };
    match place_on_record(&pool, none, ghost, &o, None, "close_now").await? {
        Admission::Done(r) => Ok(*r),
        Admission::Go(a) => run(venue, pool, *a, wait).await,
    }
}

// ─── Carrying an order out ───────────────────────────────────────────────────

/// What became of an order.
#[derive(Debug, PartialEq)]
enum Outcome {
    Traded(Traded),
    Nothing,
    Refused(&'static str, String),
    Unknown(String),
    /// Over, and nobody can say how it ended.
    Untold,
}

pub async fn carry_out(venue: &dyn Execution, pool: &SqlitePool, a: Admitted) {
    let Admitted { row: o, active, exit } = a;
    let mut result = match attempt(venue, pool, &o).await {
        Ok(r) => r,
        Err((code, why)) => Outcome::Refused(code, why),
    };
    if let Outcome::Unknown(why) = &result {
        // The row as it is on disk, with the time it was sent.
        let now = match store::order(pool, &o.client_order_id).await { Ok(Some(o)) => found(pool, venue, &o).await, _ => None };
        match now {
            Some(Outcome::Refused(code, _)) => result = Outcome::Refused(code, why.clone()),
            Some(r) => result = r,
            None => {}
        }
    }
    finish(pool, &o, result).await;
    drop(active);
    drop(exit);
}

async fn attempt(venue: &dyn Execution, pool: &SqlitePool, o: &OrderRow) -> Result<Outcome, Refusal> {
    let mut held = Decimal::ZERO;
    let mut neg_risk = false;
    if o.is_buy() {
        if let Some(r) = taken(venue, &journal::pools(), o).await { return Err(r); }
        super::hold(&o.token_id, &o.other_leg, o.ghost);
    }
    if !o.ghost {
        crate::helpers::migration::refuse_if_retired().map_err(|e| ("engine_retired", format!("{e:#}")))?;
        if o.is_buy() { can_pay(venue, o).await?; }
        held = holding(venue, &o.token_id).await.map_err(|e| ("venue_unavailable", format!("the account could not be read: {e}")))?;
        // Selling past the holding would open the other side on a venue that nets.
        if !o.is_buy() && held + TOLERANCE < o.shares() {
            return Err(("not_held", format!("the account holds only {} of these", held.normalize())));
        }
        neg_risk = match tokio::time::timeout(VENUE_LIMIT, venue.neg_risk(&MarketId::new(o.token_id.clone()))).await {
            Ok(Ok(n)) => n,
            _ => return Err(("venue_unavailable", "the venue did not say which exchange the market trades on".into())),
        };
    }
    match store::mark_sent(pool, o.id, held).await {
        Ok(true) => {}
        Ok(false) => return Err(("not_recorded", "the order was no longer open".into())),
        Err(e) => return Err(("not_recorded", format!("the engine's database did not answer: {e}"))),
    }
    if o.ghost { return simulate(venue, o).await; }
    let shares = if o.is_buy() { o.shares() } else { o.shares().min(held) };
    Ok(send(venue, o, shares, held, neg_risk).await)
}

/// Is a viper, or anything the caller did not buy, in this market? Asked with
/// the caller's claim in place, so no viper can enter while it is.
async fn taken(venue: &dyn Execution, pools: &[SqlitePool], o: &OrderRow) -> Option<Refusal> {
    let legs = [o.token_id.as_str(), o.other_leg.as_str()];
    let unread = |e: String| Some(("venue_unavailable", format!("could not check that the market is free: {e}")));
    for pool in pools {
        let rows: Result<Vec<(String, String)>, _> = sqlx::query_as(
            "SELECT strategy, COALESCE(status, 'confirmed') FROM open_positions WHERE token_id IN (?, ?) AND (? OR COALESCE(ghost_mode, 0) = 0)")
            .bind(legs[0]).bind(legs[1]).bind(o.ghost).fetch_all(pool).await;
        match rows {
            Err(e) => return unread(e.to_string()),
            Ok(r) if r.iter().any(|(s, _)| s == "ChainAdopted") => return Some(("account_holds_market", "the account holds a position here that your software did not open".into())),
            Ok(r) => match r.first() {
                Some((s, status)) if status != "pending" => return Some(("viper_position_open", format!("{s} holds a position in this market"))),
                Some((s, _)) => return Some(("market_in_use", format!("{s} is working an order in this market"))),
                None => {}
            },
        }
    }
    match crate::helpers::db::basket_claims_in(pools, &legs).await {
        Ok(true) => return Some(("market_in_use", "a viper's basket is trading this market".into())),
        Ok(false) => {}
        Err(e) => return unread(e.to_string()),
    }
    match journal::viper_order_on(pools, legs, chrono::Utc::now().timestamp_millis() - VIPER_SETTLES_MS).await {
        Ok(true) => return Some(("market_in_use", "a viper traded this market in the last two minutes, or has an order here without a result".into())),
        Ok(false) => {}
        Err(e) => return unread(e.to_string()),
    }
    if o.ghost { return None; }
    let (a, b, orders) = tokio::join!(holding(venue, legs[0]), holding(venue, legs[1]), tokio::time::timeout(VENUE_LIMIT, venue.account_orders()));
    match (a, b) {
        (Ok(a), Ok(b)) if a <= TOLERANCE && b <= TOLERANCE => {}
        (Ok(_), Ok(_)) => return Some(("account_holds_market", "the account holds a position here that your software did not open".into())),
        (Err(e), _) | (_, Err(e)) => return unread(e),
    }
    match orders {
        Ok(Ok(l)) if l.iter().any(|x| legs.contains(&x.market.as_str())) => Some(("market_in_use", "an order is resting on this market".into())),
        Ok(Ok(_)) => None,
        Ok(Err(e)) => unread(format!("{e:#}")),
        Err(_) => unread("the open orders did not arrive in time".into()),
    }
}

async fn holding(venue: &dyn Execution, leg: &str) -> Result<Decimal, String> {
    match tokio::time::timeout(VENUE_LIMIT, venue.token_balance(&MarketId::new(leg))).await {
        Ok(Ok(n)) => Ok(n),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(_) => Err("no answer in time".into()),
    }
}

async fn can_pay(venue: &dyn Execution, o: &OrderRow) -> Result<(), Refusal> {
    let need = o.shares() * (o.price() + crate::venues::taker_fee_per_share(o.price()));
    let read = async {
        Ok::<_, anyhow::Error>(match venue.collateral_pool_for(&MarketId::new(o.token_id.clone())).await? {
            Some(p) => (p.balance, format!(" on {}", p.label)),
            None => (venue.collateral().await?, String::new()),
        })
    };
    match tokio::time::timeout(VENUE_LIMIT, read).await {
        Ok(Ok((has, _))) if has >= need => Ok(()),
        Ok(Ok((has, on))) => Err(("insufficient_balance", format!("the order needs ${} with fees and ${} is available{on}", need.round_dp(2), has.round_dp(2)))),
        Ok(Err(e)) => Err(("venue_unavailable", format!("the balance could not be read: {e:#}"))),
        Err(_) => Err(("venue_unavailable", "the balance did not arrive in time".into())),
    }
}

/// Fill against the book as it stands, at the prices and sizes it shows.
async fn simulate(venue: &dyn Execution, o: &OrderRow) -> Result<Outcome, Refusal> {
    let book = match tokio::time::timeout(VENUE_LIMIT, venue.order_book(&MarketId::new(o.token_id.clone()))).await {
        Ok(Ok(Some(b))) => b,
        _ => return Err(("venue_unavailable", "the order book could not be read".into())),
    };
    let levels = if o.is_buy() { book.asks } else { book.bids };
    let (mut shares, mut paid, mut fee) = (Decimal::ZERO, Decimal::ZERO, Decimal::ZERO);
    for l in levels.iter().filter(|l| if o.is_buy() { l.price <= o.price() } else { l.price >= o.price() }) {
        let n = l.size.min(o.shares() - shares);
        if n <= Decimal::ZERO { break; }
        shares += n;
        paid += n * l.price;
        fee += n * crate::venues::taker_fee_per_share(l.price);
    }
    // Real buys fill in whole shares.
    if o.is_buy() && !shares.fract().is_zero() {
        let whole = shares.trunc();
        (paid, fee) = (paid * whole / shares, fee * whole / shares);
        shares = whole;
    }
    if shares <= Decimal::ZERO { return Ok(Outcome::Nothing); }
    Ok(Outcome::Traded(Traded { shares, price: paid / shares, fee, order_id: "simulated".into() }))
}

fn intent(o: &OrderRow, shares: Decimal, neg_risk: bool) -> OrderIntent {
    OrderIntent {
        market: MarketId::new(o.token_id.clone()), side: if o.is_buy() { Side::Buy } else { Side::Sell }, quantity: shares, price: o.price(),
        tif: TimeInForce::Fak, post_only: false, expiration_secs: 0, is_neg_risk: neg_risk, fee_bps: 0,
    }
}

/// How far the account moved the way the order trades.
fn moved(o: &OrderRow, before: Decimal, now: Decimal) -> Decimal {
    (if o.is_buy() { now - before } else { before - now }).max(Decimal::ZERO)
}

/// The order's own limit stands in where the venue's price is not known: never
/// better than what was really paid.
fn at_limit(o: &OrderRow, shares: Decimal, order_id: &str) -> Traded {
    Traded { shares, price: o.price(), fee: crate::venues::taker_fee_per_share(o.price()) * shares, order_id: order_id.to_string() }
}

fn short(e: &anyhow::Error) -> String { format!("{e:#}").chars().take(300).collect() }

async fn send(venue: &dyn Execution, o: &OrderRow, shares: Decimal, held: Decimal, neg_risk: bool) -> Outcome {
    let mut who = journal::Owner::new(super::SQUADRON, super::STRATEGY, &o.market, journal::Kind::External).holding(held);
    who.condition_id = o.condition_id.clone();
    match journal::owned(who, venue.place_order(intent(o, shares, neg_risk))).await {
        Ok(f) if f.filled > Decimal::ZERO => {
            let t = Traded { shares: f.filled, price: f.price, fee: f.fee, order_id: f.order_id.0 };
            let Some((window, every)) = crate::venues::fill_confirm() else { return Outcome::Traded(t) };
            // Reported before the chain has it: a match the chain rejects is no fill.
            let start = tokio::time::Instant::now();
            loop {
                tokio::time::sleep(every).await;
                if holding(venue, &o.token_id).await.is_ok_and(|now| moved(o, held, now) >= t.shares - TOLERANCE) { return Outcome::Traded(t); }
                if start.elapsed() >= window { return Outcome::Unknown(format!("the venue reported {} filled, but the account does not show it yet", t.shares)); }
            }
        }
        // A venue that could not state a fill answers zero too. Asked twice:
        // the account may be a moment behind.
        Ok(f) => {
            for wait in [Duration::ZERO, Duration::from_secs(2)] {
                tokio::time::sleep(wait).await;
                match holding(venue, &o.token_id).await {
                    Ok(now) if moved(o, held, now) > TOLERANCE => return Outcome::Traded(at_limit(o, moved(o, held, now).min(shares), &f.order_id.0)),
                    Ok(_) => {}
                    Err(e) => return Outcome::Unknown(format!("the venue reported no fill, and the account could not be read to confirm it: {e}")),
                }
            }
            Outcome::Nothing
        }
        Err(e) if crate::venues::order_unmatched(&e) => Outcome::Nothing,
        Err(e) if e.downcast_ref::<journal::NotApproved>().is_some() => Outcome::Refused("not_approved", format!("{e:#}")),
        Err(e) if journal::held_back(&e) => Outcome::Refused("not_recorded", format!("{e:#}")),
        Err(e) if crate::venues::order_refused(&e) => Outcome::Refused("venue_refused", short(&e)),
        // Whether it was refused or lost, the journal knows: `carry_out` asks.
        Err(e) => Outcome::Unknown(short(&e)),
    }
}

async fn finish(pool: &SqlitePool, o: &OrderRow, result: Outcome) {
    let tag = if o.ghost { "👻 " } else { "" };
    let what = format!("{} {} × {} @ {}", o.side, o.shares, o.market, o.price);
    let written = match &result {
        Outcome::Traded(t) => match store::book(pool, o, t).await {
            Ok(pnl) => {
                if let Some(p) = pnl.filter(|_| !o.is_buy()) { super::day::booked(p, o.ghost); }
                info!("📨 {tag}[{}] {what}: {} filled at ${}", super::STRATEGY, t.shares, t.price.round_dp(4));
                Ok(())
            }
            Err(e) => Err(e),
        },
        Outcome::Nothing => {
            info!("📨 {tag}[{}] {what}: nothing filled", super::STRATEGY);
            store::close_order(pool, o.id, "unfilled", None, None).await
        }
        Outcome::Refused(code, why) => {
            info!("📨 {tag}[{}] {what}: refused, {code} ({why})", super::STRATEGY);
            store::close_order(pool, o.id, "refused", Some(code), Some(why)).await
        }
        Outcome::Untold => {
            warn!("🛑 [{}] {what}: what became of it cannot be told, its market settled first. Check your account at the venue", super::STRATEGY);
            let why = "could not be confirmed: the market settled before the venue's answer. Check your account at the venue";
            store::close_order(pool, o.id, "unfilled", None, Some(why)).await
        }
        Outcome::Unknown(why) => {
            warn!("📨 [{}] {what}: {why}", super::STRATEGY);
            store::mark_unknown(pool, o.id, why).await
        }
    };
    // Left open, `recover` settles it from the journal and the account.
    if let Err(e) = written { warn!("external orders: result of {} not written, tried again shortly: {e}", o.client_order_id); }
    // The wallet's listing lags a sale: it must not be taken for a new holding.
    if !o.ghost && !o.is_buy() && matches!(result, Outcome::Traded(_)) { crate::helpers::db::note_recent_exit(&o.token_id); }
    super::release(pool, &o.token_id, &o.other_leg, o.ghost).await;
}

// ─── Orders left open by a lost answer or a restart ──────────────────────────

/// Settle every order without a result that nothing is carrying out.
pub async fn recover(pool: &SqlitePool, venue: &dyn Execution) {
    let open = match store::open_orders(pool).await {
        Ok(o) => o,
        Err(e) => return warn!("external orders: open orders could not be read: {e}"),
    };
    for o in open {
        if is_active(o.id) { continue; }
        // A sale here may still be under way: the position stays locked for it.
        let exit = if o.is_buy() { None } else {
            match ExitClaim::take(&o.token_id) { Some(c) => Some(c), None => continue }
        };
        // It may have been sent, or have ended, since the list was read.
        let o = match store::order(pool, &o.client_order_id).await { Ok(Some(now)) if !now.is_final() => now, _ => continue };
        if let Some(result) = found(pool, venue, &o).await { finish(pool, &o, result).await; }
        drop(exit);
    }
}

/// What became of `o`, or `None` while nobody can say.
async fn found(pool: &SqlitePool, venue: &dyn Execution, o: &OrderRow) -> Option<Outcome> {
    let never = || Some(Outcome::Refused("not_sent", "the engine stopped before the order was sent".into()));
    let Some(sent_ms) = o.sent_ms.filter(|_| o.state != "accepted" && !o.ghost) else { return never() };
    let age = (chrono::Utc::now().timestamp_millis() - sent_ms) / 1000;
    let noted = journal::externals_order(pool, &o.token_id, &o.side, sent_ms).await.ok()?;
    // A buy is journaled before it is sent, or not sent.
    if noted.is_none() && o.is_buy() && age < 86_400 && !journal::pools().is_empty() { return never(); }
    let mut order_id = String::new();
    // What the venue itself says it filled.
    let mut said: Option<Traded> = None;
    if let Some(j) = &noted {
        match j.state.as_str() {
            "refused" => return Some(Outcome::Refused("venue_refused", j.note.clone().unwrap_or_default())),
            "unsent" => return never(),
            _ => {}
        }
        order_id = j.order_id.clone().unwrap_or_default();
        let at = chrono::DateTime::from_timestamp_millis(j.sent_ms)?;
        let answer = tokio::time::timeout(VENUE_LIMIT, venue.find_lost_order(&intent(o, o.shares(), j.is_neg_risk), &j.reference, at)).await;
        match answer {
            Ok(Ok(Seen::Placed(f))) if f.filled > Decimal::ZERO => said = Some(Traded { shares: f.filled, price: f.price, fee: f.fee, order_id: f.order_id.0 }),
            Ok(Ok(Seen::EndedUnfilled)) => { journal::external_settled(pool, j.id).await; return Some(Outcome::Nothing); }
            Ok(Ok(_)) => {}
            // One it could not answer about is not one it does not list.
            _ if j.state != "answered" => return None,
            _ => {}
        }
        if said.is_none() && j.state == "answered" {
            let n: Decimal = j.filled.as_deref().and_then(|f| f.parse().ok()).unwrap_or_default();
            if n > Decimal::ZERO { said = Some(at_limit(o, n, &order_id)); }
        }
    }
    let late = crate::venues::fill_confirm().is_some();
    let done = |t: Outcome| async { if let Some(j) = &noted { journal::external_settled(pool, j.id).await; } Some(t) };
    if !late { if let Some(t) = said { return done(Outcome::Traded(t)).await; } }
    // The account decides.
    let shown = moved(o, o.held_before(), holding(venue, &o.token_id).await.ok()?).min(o.shares());
    let patience = if late { LATE_CHAIN_SECS } else { RELEASE_AFTER_SECS as i64 };
    if let Some(t) = said.filter(|t| shown >= t.shares - TOLERANCE) { return done(Outcome::Traded(t)).await; }
    if age < patience { return None; }
    let over = match tokio::time::timeout(VENUE_LIMIT, venue.resolution(&MarketId::new(o.token_id.clone()))).await {
        Ok(Ok(crate::venues::core::TokenResolution::NotClosed)) => false,
        // A read that failed looks like this on some venues: ask again.
        Ok(Ok(crate::venues::core::TokenResolution::Unknown)) if !o.is_buy() && shown > TOLERANCE => return None,
        Ok(Ok(r)) => matches!(r, crate::venues::core::TokenResolution::Resolved(_)),
        _ => return None,
    };
    // A holding a settled market paid out is gone like one that was sold.
    if shown > TOLERANCE && (o.is_buy() || !over) { return done(Outcome::Traded(at_limit(o, shown, &order_id))).await; }
    // Nor does an unmoved one say anything of an order in a market that is over.
    if over { return done(Outcome::Untold).await; }
    done(Outcome::Nothing).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::{Fill, LegBook, OpenOrder, OrderId, Payout, Position, TokenResolution};
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    #[derive(Clone, Copy, PartialEq)]
    enum Answer { Fills, FillsButSaysZero, Nothing, Lost, LostButFilled }

    struct Venue {
        held: Mutex<HashMap<String, Decimal>>,
        answer: Answer,
        cash: Decimal,
        asks: Vec<(Decimal, Decimal)>,
        bids: Vec<(Decimal, Decimal)>,
        resolution: Option<Decimal>,
        /// What the venue says of the payout, where it is not `resolution`'s;
        /// an `Err` is a venue that cannot be read.
        payout: Option<Result<Payout, ()>>,
        resting: Vec<String>,
        sent: Mutex<Vec<(Side, Decimal, Decimal)>>,
    }

    impl Venue {
        fn new(answer: Answer) -> Self {
            Self { held: Default::default(), answer, cash: dec!(1000), asks: vec![(dec!(0.40), dec!(6)), (dec!(0.42), dec!(100))], bids: vec![(dec!(0.38), dec!(100))],
                   resolution: None, payout: None, resting: vec![], sent: Default::default() }
        }
        fn hold(self, leg: &str, n: Decimal) -> Self { self.held.lock().unwrap().insert(leg.into(), n); self }
        fn sent(&self) -> usize { self.sent.lock().unwrap().len() }
    }

    #[async_trait::async_trait]
    impl Execution for Venue {
        async fn place_order(&self, i: OrderIntent) -> anyhow::Result<Fill> {
            assert_eq!(i.tif, TimeInForce::Fak);
            self.sent.lock().unwrap().push((i.side, i.quantity, i.price));
            if matches!(self.answer, Answer::Fills | Answer::FillsButSaysZero | Answer::LostButFilled) {
                let mut h = self.held.lock().unwrap();
                *h.entry(i.market.as_str().into()).or_default() += if i.side == Side::Buy { i.quantity } else { -i.quantity };
            }
            if matches!(self.answer, Answer::Lost | Answer::LostButFilled) { anyhow::bail!("timed out"); }
            let filled = if self.answer == Answer::Fills { i.quantity } else { Decimal::ZERO };
            Ok(Fill { order_id: OrderId("v1".into()), market: i.market, filled, price: i.price, fee: dec!(0.10) })
        }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { unreachable!() }
        async fn collateral(&self) -> anyhow::Result<Decimal> { Ok(self.cash) }
        async fn positions(&self) -> anyhow::Result<Vec<Position>> {
            Ok(self.held.lock().unwrap().iter().map(|(m, n)| Position { market: MarketId::new(m.clone()), shares: *n, avg_price: dec!(0.4) }).collect())
        }
        async fn open_orders(&self) -> anyhow::Result<Vec<OpenOrder>> {
            Ok(self.resting.iter().map(|m| OpenOrder {
                order_id: OrderId("r".into()), market: MarketId::new(m.clone()), side: Side::Buy, price: dec!(0.1), original_qty: dec!(5), filled_qty: dec!(0),
                tif: TimeInForce::Gtc, pair_market: None, client_ref: None, created_at: None, own_key: None,
            }).collect())
        }
        async fn best_ask(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(self.asks.first().map(|l| l.0)) }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(self.bids.first().map(|l| l.0)) }
        async fn order_book(&self, _: &MarketId) -> anyhow::Result<Option<LegBook>> { Ok(Some(LegBook::from_levels(self.bids.clone(), self.asks.clone()))) }
        async fn resolution(&self, _: &MarketId) -> anyhow::Result<TokenResolution> { Ok(self.resolution.map_or(TokenResolution::NotClosed, TokenResolution::Resolved)) }
        async fn payout(&self, _: &MarketId) -> anyhow::Result<Payout> {
            self.payout.unwrap_or(Ok(self.resolution.map_or(Payout::Open, Payout::Paid))).map_err(|()| anyhow::anyhow!("HTTP 503"))
        }
        async fn market_facts(&self, leg: &MarketId) -> anyhow::Result<Option<MarketFacts>> {
            let m = leg.as_str().split('#').next().unwrap().to_string();
            Ok(Some(MarketFacts {
                market_id: MarketId::new(m.clone()), question: format!("Will {m}?"), criteria: String::new(), yes_token: MarketId::new(format!("{m}#yes")),
                no_token: MarketId::new(format!("{m}#no")), leg_labels: None, close_time: None, accepting_orders: Some(true),
            }))
        }
    }

    /// Row ids start at 1 in every test's own database, and orders under way
    /// are known by theirs: one test at a time.
    static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    const L: Limits = Limits { enabled: true, max_order: dec!(10), max_open: dec!(12), per_min: 10_000 };

    fn req(id: &str, leg: &str, side: &str, shares: &str, price: &str) -> Request {
        Request { client_order_id: id.into(), market: leg.into(), side: side.into(), shares: shares.into(), limit_price: price.into(), tif: None }
    }

    async fn go(v: &Venue, p: &SqlitePool, l: Limits, ghost: bool, r: Request) -> Result<OrderRow, Rejected> {
        match admit(v, p, l, ghost, &r).await? {
            Admission::Done(r) => Ok(*r),
            Admission::Go(a) => {
                carry_out(v, p, *a).await;
                Ok(store::order(p, &r.client_order_id).await.unwrap().unwrap())
            }
        }
    }

    fn reason(r: Result<OrderRow, Rejected>) -> String { let r = r.unwrap(); assert_eq!(r.state, "refused", "{r:?}"); r.reason.unwrap() }

    /// Moves an order's send back in time, as if it had been waiting.
    async fn age(p: &SqlitePool, secs: i64) {
        sqlx::query("UPDATE external_orders SET sent_ms = sent_ms - ?").bind(secs * 1000).execute(p).await.unwrap();
    }

    #[tokio::test]
    async fn a_buy_then_a_sale_are_booked_and_the_market_is_given_back() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        let b = go(&v, &p, L, false, req("b", "XO1#yes", "buy", "10", "0.40")).await.unwrap();
        assert_eq!((b.state.as_str(), b.filled.as_deref()), ("filled", Some("10")));
        let held = store::position(&p, "XO1#yes", false).await.unwrap().unwrap();
        assert_eq!((held.shares(), held.avg_price(), held.entry_fee(), held.outcome.as_str()), (dec!(10), dec!(0.40), dec!(0.10), "YES"));
        assert!(super::super::claimed("XO1#yes", false) && super::super::claimed("XO1#no", false));

        let s = go(&v, &p, L, false, req("s", "XO1#yes", "sell", "10", "0.50")).await.unwrap();
        assert_eq!(s.state, "filled");
        assert!(store::positions(&p).await.unwrap().is_empty());
        assert!(!super::super::claimed("XO1#yes", false));
        let (strategy, pnl): (String, String) = sqlx::query_as("SELECT strategy, CAST(pnl AS TEXT) FROM trades").fetch_one(&p).await.unwrap();
        assert_eq!((strategy.as_str(), pnl.parse::<Decimal>().unwrap()), ("ExternalOrders", dec!(0.80)), "both fees");
    }

    #[tokio::test]
    async fn the_same_order_again_is_the_first_one_and_a_changed_one_is_an_error() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        go(&v, &p, L, false, req("a", "XO2#yes", "buy", "10", "0.40")).await.unwrap();
        assert_eq!(go(&v, &p, L, false, req("a", "XO2#yes", "buy", "10.0", "0.4")).await.unwrap().state, "filled");
        assert_eq!(go(&v, &p, L, false, req("a", "XO2#yes", "buy", "11", "0.4")).await.unwrap_err(), Rejected::IdUsed);
        // Still the first one with the switch off.
        assert!(go(&v, &p, Limits { enabled: false, ..L }, false, req("a", "XO2#yes", "buy", "10", "0.4")).await.is_ok());
        assert_eq!(v.sent(), 1);
    }

    #[tokio::test]
    async fn limits_and_own_holdings_refuse_a_buy_and_the_switch_never_a_sale() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        assert_eq!(reason(go(&v, &p, L, false, req("1", "XO3#yes", "buy", "30", "0.40")).await), "over_order_limit");
        go(&v, &p, L, false, req("2", "XO3#yes", "buy", "20", "0.40")).await.unwrap();
        assert_eq!(reason(go(&v, &p, L, false, req("3", "XO3#yes", "buy", "5", "0.40")).await), "already_held");
        assert_eq!(reason(go(&v, &p, L, false, req("4", "XO3#no", "buy", "5", "0.40")).await), "own_opposite_position");
        assert_eq!(reason(go(&v, &p, L, false, req("5", "XO4#yes", "buy", "11", "0.40")).await), "over_open_limit");
        assert_eq!(reason(go(&v, &p, L, false, req("6", "XO3#yes", "sell", "21", "0.30")).await), "not_held");
        let off = Limits { enabled: false, ..L };
        assert_eq!(go(&v, &p, off, false, req("7", "XO4#yes", "buy", "5", "0.40")).await.unwrap_err(), Rejected::Disabled);
        assert_eq!(go(&v, &p, off, false, req("8", "XO3#yes", "sell", "20", "0.30")).await.unwrap().state, "filled");
        assert_eq!(v.sent(), 2);
    }

    #[tokio::test]
    async fn a_holding_or_order_the_caller_did_not_place_keeps_it_out() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        for (id, leg) in [("y", "XO5#yes"), ("n", "XO5#no")] {
            let v = Venue::new(Answer::Fills).hold(leg, dec!(3));
            assert_eq!(reason(go(&v, &p, L, false, req(id, "XO5#yes", "buy", "5", "0.40")).await), "account_holds_market");
            assert_eq!(v.sent(), 0);
        }
        let v = Venue { resting: vec!["XO5#no".into()], ..Venue::new(Answer::Fills) };
        assert_eq!(reason(go(&v, &p, L, false, req("r", "XO5#yes", "buy", "5", "0.40")).await), "market_in_use");
        let v = Venue { cash: dec!(1), ..Venue::new(Answer::Fills) };
        assert_eq!(reason(go(&v, &p, L, false, req("c", "XO5#yes", "buy", "5", "0.40")).await), "insufficient_balance");
        assert!(!super::super::claimed("XO5#yes", false), "a refused order keeps no market");
    }

    #[tokio::test]
    async fn a_vipers_position_or_recent_order_on_either_leg_keeps_the_caller_out() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        let Admission::Go(a) = admit(&v, &p, L, false, &req("a", "XO6#yes", "buy", "5", "0.40")).await.unwrap() else { panic!() };
        let pools = [p.clone()];
        assert_eq!(taken(&v, &pools, &a.row).await, None);
        let put = |leg: &'static str, strategy: &'static str, status: &'static str, ghost: bool| {
            let p = p.clone();
            async move {
                sqlx::query("DELETE FROM open_positions").execute(&p).await.unwrap();
                sqlx::query("INSERT INTO open_positions (session_id, ts, strategy, token_id, market, side, entry_price, shares, ghost_mode, status) VALUES ('s', 't', ?, ?, 'M', 'NO', '0.5', '5', ?, ?)")
                    .bind(strategy).bind(leg).bind(ghost).bind(status).execute(&p).await.unwrap();
            }
        };
        for (leg, strategy, status, want) in [("XO6#no", "SniperStrategy", "confirmed", "viper_position_open"), ("XO6#yes", "MakerStrategy", "pending", "market_in_use"),
                                              ("XO6#yes", "ChainAdopted", "confirmed", "account_holds_market")] {
            put(leg, strategy, status, false).await;
            assert_eq!(taken(&v, &pools, &a.row).await.unwrap().0, want);
        }
        put("XO6#yes", "SniperStrategy", "confirmed", true).await;
        assert_eq!(taken(&v, &pools, &a.row).await, None, "a simulated viper is not in the real market");
        assert_eq!(taken(&v, &pools, &OrderRow { ghost: true, ..a.row.clone() }).await.unwrap().0, "viper_position_open");
        sqlx::query("DELETE FROM open_positions").execute(&p).await.unwrap();

        journal::create_table(&p).await;
        let now = chrono::Utc::now().timestamp_millis();
        for (kind, state, sent, blocks) in [("entry", "unknown", now - 9_000_000, true), ("entry", "answered", now, true), ("entry", "answered", now - 300_000, false),
                                            ("entry", "refused", now, false), ("external", "sending", now, false)] {
            sqlx::query("DELETE FROM order_journal").execute(&p).await.unwrap();
            sqlx::query("INSERT INTO order_journal (run, sent_ms, reference, squadron_id, strategy, kind, token_id, market, condition_id, side, price, shares, tif, post_only, is_neg_risk, fee_bps, baseline, state)
                         VALUES ('r', ?, '', 's', 'x', ?, 'XO6#no', 'M', 'c', 'buy', '0.5', '5', 'fak', 0, 0, 0, '0', ?)").bind(sent).bind(kind).bind(state).execute(&p).await.unwrap();
            assert_eq!(taken(&v, &pools, &a.row).await.is_some(), blocks, "{kind} {state}");
        }
    }

    #[tokio::test]
    async fn a_lost_answer_is_settled_from_the_account_and_never_sent_again() {
        let _one = ONE.lock().await;
        for (answer, state, leg) in [(Answer::LostButFilled, "filled", "XO7#yes"), (Answer::Lost, "unfilled", "XO8#yes")] {
            let (p, v) = (store::test_db().await, Venue::new(answer));
            assert_eq!(go(&v, &p, L, false, req("a", leg, "buy", "10", "0.40")).await.unwrap().state, "unknown");
            assert_eq!(reason(go(&v, &p, L, false, req("b", leg, "buy", "5", "0.40")).await), "unresolved_order");
            recover(&p, &v).await;
            assert_eq!(store::order(&p, "a").await.unwrap().unwrap().state, "unknown", "too soon to say");
            age(&p, LATE_CHAIN_SECS + 1).await;
            recover(&p, &v).await;
            assert_eq!(store::order(&p, "a").await.unwrap().unwrap().state, state);
            assert_eq!(super::super::claimed(leg, false), state == "filled");
            assert_eq!((v.sent(), store::positions(&p).await.unwrap().len()), (1, usize::from(state == "filled")));
        }
    }

    #[tokio::test]
    async fn a_zero_answer_is_checked_against_the_account() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::FillsButSaysZero));
        assert_eq!(go(&v, &p, L, false, req("a", "XO9#yes", "buy", "10", "0.40")).await.unwrap().state, "filled");
        let v = Venue::new(Answer::Nothing);
        assert_eq!(go(&v, &p, Limits { max_open: dec!(50), ..L }, false, req("b", "XO10#yes", "buy", "10", "0.40")).await.unwrap().state, "unfilled");
    }

    #[tokio::test]
    async fn an_order_the_restart_caught_before_sending_was_not_sent() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        let Admission::Go(a) = admit(&v, &p, L, false, &req("a", "XO11#yes", "buy", "5", "0.40")).await.unwrap() else { panic!() };
        recover(&p, &v).await;
        assert_eq!(store::order(&p, "a").await.unwrap().unwrap().state, "accepted", "being carried out");
        drop(a);
        recover(&p, &v).await;
        let o = store::order(&p, "a").await.unwrap().unwrap();
        assert_eq!((o.state.as_str(), o.reason.as_deref(), v.sent()), ("refused", Some("not_sent"), 0));
    }

    #[tokio::test]
    async fn a_simulated_order_fills_what_the_book_shows_and_sends_nothing() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills));
        let o = go(&v, &p, L, true, req("a", "XO12#yes", "buy", "10", "0.42")).await.unwrap();
        assert_eq!((o.state.as_str(), o.avg_price.unwrap().parse::<Decimal>().unwrap()), ("filled", dec!(0.408)), "6 at 0.40 and 4 at 0.42");
        assert_eq!(go(&v, &p, L, true, req("b", "XO13#yes", "buy", "10", "0.40")).await.unwrap().state, "partial");
        assert_eq!(go(&v, &p, L, true, req("c", "XO14#yes", "buy", "5", "0.30")).await.unwrap().state, "unfilled");
        assert_eq!(v.sent(), 0);
        assert_eq!(reason(go(&v, &p, L, false, req("d", "XO12#yes", "sell", "10", "0.30")).await), "not_held", "a simulated holding is no real one");
    }

    #[tokio::test]
    async fn close_now_sells_at_the_bid_whatever_the_switch_says() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO15", false).await;
        let v = Arc::new(Venue::new(Answer::Fills).hold("XO15#yes", dec!(10)));
        let o = close_now(v.clone(), p.clone(), "XO15#yes", false, Duration::from_secs(20)).await.unwrap();
        assert_eq!((o.state.as_str(), o.source.as_str()), ("filled", "close_now"));
        assert!(v.sent.lock().unwrap()[0].2 <= dec!(0.38));
        assert!(store::positions(&p).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_settled_market_is_booked_once_and_stays_reserved() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO16", false).await;
        super::super::claim("XO16#yes", "XO16#no", false);
        let mut v = Venue::new(Answer::Fills);
        super::super::settle::settle_all(&p, &v).await;
        assert_eq!((store::positions(&p).await.unwrap().len(), super::super::settle::mark("XO16#yes")), (1, Some(dec!(0.38))));
        v.resolution = Some(dec!(1));
        for _ in 0..2 { super::super::settle::settle_all(&p, &v).await; }
        let pnl: Vec<String> = sqlx::query_scalar("SELECT CAST(pnl AS TEXT) FROM trades").fetch_all(&p).await.unwrap();
        assert_eq!(pnl.iter().map(|x| x.parse::<Decimal>().unwrap()).collect::<Vec<_>>(), [dec!(5)]);
        assert!(super::super::claimed("XO16#yes", false));
    }

    /// A tie or a canceled game pays something between $0 and $1.
    #[tokio::test]
    async fn a_market_that_pays_part_of_a_dollar_is_booked_at_it() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO21", false).await;
        let mut v = Venue { payout: Some(Ok(Payout::Over)), ..Venue::new(Answer::Fills) };
        super::super::settle::settle_all(&p, &v).await;
        assert_eq!(store::positions(&p).await.unwrap().len(), 1, "over, but no figure yet");
        v.payout = Some(Err(()));
        super::super::settle::settle_all(&p, &v).await;
        assert_eq!(store::positions(&p).await.unwrap().len(), 1, "a venue that cannot be read settles nothing");
        v.payout = Some(Ok(Payout::Paid(dec!(0.64))));
        super::super::settle::settle_all(&p, &v).await;
        let t: Vec<(String, String)> = sqlx::query_as("SELECT CAST(exit_price AS TEXT), reason FROM trades").fetch_all(&p).await.unwrap();
        assert_eq!((t.len(), t[0].0.parse::<Decimal>().unwrap(), t[0].1.as_str()), (1, dec!(0.64), "Settlement at $0.64"));
    }

    #[tokio::test]
    async fn the_operator_settles_only_what_the_venue_leaves_open() {
        use super::super::settle::by_operator;
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO23", false).await;
        let leg = "XO23#yes";
        let mut v = Venue::new(Answer::Fills);
        assert!(by_operator(&p, &v, leg, false, dec!(0.5)).await.unwrap_err().contains("still open"));
        v.payout = Some(Err(()));
        assert!(by_operator(&p, &v, leg, false, dec!(0.5)).await.unwrap_err().contains("could not be asked"));
        v.payout = Some(Ok(Payout::Over));
        assert!(by_operator(&p, &v, leg, false, dec!(1.5)).await.is_err() && by_operator(&p, &v, leg, false, dec!(-0.1)).await.is_err());
        assert!(by_operator(&p, &v, leg, true, dec!(0.5)).await.is_err(), "no simulated position here");
        v.payout = Some(Ok(Payout::Paid(dec!(0.4))));
        assert!(by_operator(&p, &v, leg, false, dec!(0.5)).await.unwrap_err().contains("$0.4"));
        v.payout = Some(Ok(Payout::Over));
        assert_eq!(store::positions(&p).await.unwrap().len(), 1);
        if crate::venues::fill_confirm().is_none() {
            let paying = Venue { payout: Some(Ok(Payout::Over)), ..Venue::new(Answer::Fills) }.hold(leg, dec!(10));
            assert!(by_operator(&p, &paying, leg, false, dec!(0.5)).await.unwrap_err().contains("still holds"));
        }
        by_operator(&p, &v, leg, false, dec!(0.5)).await.unwrap();
        assert!(store::positions(&p).await.unwrap().is_empty());
        let why: String = sqlx::query_scalar("SELECT reason FROM trades").fetch_one(&p).await.unwrap();
        assert_eq!(why, "Settlement at $0.5 (entered by the operator)");
        assert!(by_operator(&p, &v, leg, false, dec!(0.5)).await.is_err(), "once");
    }

    /// Until the check for vipers has passed, a viper's holding stays in sight.
    #[tokio::test]
    async fn a_market_asked_for_hides_nothing_until_it_is_the_callers() {
        let _one = ONE.lock().await;
        let (p, v) = (store::test_db().await, Venue::new(Answer::Fills).hold("XO17#yes", dec!(5)));
        let Admission::Go(a) = admit(&v, &p, L, false, &req("a", "XO17#no", "buy", "5", "0.40")).await.unwrap() else { panic!() };
        assert!(super::super::claimed("XO17#yes", false) && !super::super::holds("XO17#yes"));
        carry_out(&v, &p, *a).await;
        assert!(!super::super::claimed("XO17#yes", false));
        go(&Venue::new(Answer::Fills), &p, L, false, req("b", "XO18#yes", "buy", "5", "0.40")).await.unwrap();
        assert!(super::super::holds("XO18#yes") && super::super::holds("XO18#no"));
    }

    #[tokio::test]
    async fn a_lost_sale_in_a_settled_market_is_left_to_the_settlement() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO19", false).await;
        let mut v = Venue::new(Answer::LostButFilled).hold("XO19#yes", dec!(10));
        assert_eq!(go(&v, &p, L, false, req("s", "XO19#yes", "sell", "10", "0.30")).await.unwrap().state, "unknown");
        v.resolution = Some(dec!(1));
        age(&p, LATE_CHAIN_SECS + 1).await;
        recover(&p, &v).await;
        let o = store::order(&p, "s").await.unwrap().unwrap();
        assert_eq!((o.state.as_str(), o.detail.is_some(), store::positions(&p).await.unwrap().len()), ("unfilled", true, 1));
        super::super::settle::settle_all(&p, &v).await;
        assert!(store::positions(&p).await.unwrap().is_empty());
    }

    /// Where the account is netted, a result is booked when it is paid.
    #[tokio::test]
    async fn a_settlement_waits_for_the_venue_to_pay() {
        let _one = ONE.lock().await;
        let p = store::test_db().await;
        store::test_position(&p, "XO20", false).await;
        let v = Venue { resolution: Some(dec!(1)), ..Venue::new(Answer::Fills) }.hold("XO20#yes", dec!(10));
        super::super::settle::settle_all(&p, &v).await;
        assert_eq!(store::positions(&p).await.unwrap().len(), usize::from(crate::venues::fill_confirm().is_none()));
        v.held.lock().unwrap().clear();
        super::super::settle::settle_all(&p, &v).await;
        assert!(store::positions(&p).await.unwrap().is_empty());
    }

    #[test]
    fn malformed_requests_are_turned_away() {
        let ok = |id: &str, side: &str, shares: &str, price: &str| parse(&req(id, "M#yes", side, shares, price)).is_ok();
        assert!(ok("a-1_b.c:d", "buy", "5", "0.42") && ok("a", "sell", "4.37", "0.42"));
        for (id, side, shares, price) in [("", "buy", "5", "0.4"), ("a b", "buy", "5", "0.4"), ("a", "BUY", "5", "0.4"), ("a", "buy", "5.5", "0.4"), ("a", "buy", "0", "0.4"),
                                          ("a", "buy", "-5", "0.4"), ("a", "sell", "1.2345678", "0.4"), ("a", "buy", "5", "1"), ("a", "buy", "5", "0"), ("a", "buy", "5", "0.42345"), ("a", "buy", "x", "0.4")] {
            assert!(!ok(id, side, shares, price), "{id} {side} {shares} {price}");
        }
        assert!(parse(&Request { tif: Some("fok".into()), ..req("a", "M#yes", "buy", "5", "0.4") }).is_err());
    }

    #[test]
    fn a_minute_admits_its_allowance() {
        let (mut q, t) = (VecDeque::new(), Instant::now());
        assert!(admit_in(&mut q, 2, t) && admit_in(&mut q, 2, t) && !admit_in(&mut q, 2, t));
        assert!(admit_in(&mut q, 2, t + Duration::from_secs(60)));
    }
}
