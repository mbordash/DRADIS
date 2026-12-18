// DRADIS — Copyright (C) 2026 Michael Bordash
// SPDX-License-Identifier: AGPL-3.0-or-later

//! [E130] Live baskets against a venue: the bridge between a loop and the
//! venue-neutral planner in [`super::basket_live`].
//!
//! A loop that receives [`StrategySignal::Basket`](crate::state::StrategySignal)
//! applies its own entry gates, then spawns [`run`]: the legs go out one at a
//! time off the loop's tick, so no other viper's exits wait on them.
//!
//! Ownership is rows only. Each leg that holds contracts after the basket is an
//! `open_positions` row filed under the deciding squadron and the viper
//! (`Script:<name>`), marked with its basket. The venue's own account sweep
//! settles it, the cap counts it, adoption leaves it alone (a row claims the
//! token), and no position map holds it, so no exit, rotation or stand-down
//! sells one leg of a basket. A leg sold back by a repair is booked as a
//! round trip in `trades`.
//!
//! A leg is written `sending` before its order goes out. A restart that finds
//! one still `sending` asks the venue what the account holds there: held and
//! claimed by no row, it is filed under the viper, flagged; otherwise the leg
//! is marked unfilled.

use std::sync::Arc;

use async_trait::async_trait;
use rust_decimal::Decimal;
use sqlx::SqlitePool;
use tracing::{error, info, warn};

use super::basket::PricedLeg;
use super::basket_live::{self, BasketVenue, Executed, Outcome};
use crate::helpers::db;
use crate::state::{BasketOrder, TradeScope};
use crate::venues::core::{Execution, Fill, MarketId, OrderId, OrderIntent, Side as VSide, TimeInForce};

// ─── One basket in flight per script ────────────────────────────────────────

/// script -> (basket id, squadron, reserved cost, claimed at, started).
type Flights = std::collections::HashMap<String, (String, String, Decimal, std::time::Instant, bool)>;

/// A claimed slot whose basket never started sending (a loop dropped the
/// signal on a path that did not release it) lapses after this long.
const UNSTARTED_SLOT_SECS: u64 = 10;

fn live_slot(f: &mut Flights, script: &str) -> Option<(String, String, Decimal)> {
    if f.get(script).is_some_and(|(_, _, _, at, started)| !*started && at.elapsed().as_secs() >= UNSTARTED_SLOT_SECS) {
        f.remove(script);
    }
    f.get(script).map(|(b, q, c, _, _)| (b.clone(), q.clone(), *c))
}

fn flights() -> &'static std::sync::Mutex<Flights> {
    static F: std::sync::OnceLock<std::sync::Mutex<Flights>> = std::sync::OnceLock::new();
    F.get_or_init(Default::default)
}

/// Claim the script's one in-flight slot for basket `id` of `squadron`,
/// reserving `cost` against its cap until [`end`]. `false` when another
/// basket of the script is still being sent, on any squadron.
pub fn begin(script: &str, id: &str, squadron: &str, cost: Decimal) -> bool {
    let mut f = flights().lock().unwrap_or_else(|p| p.into_inner());
    if live_slot(&mut f, script).is_some() { return false; }
    f.insert(script.to_string(), (id.to_string(), squadron.to_string(), cost, std::time::Instant::now(), false));
    true
}

/// The loop handed basket `id` to [`run`]: its slot no longer lapses.
/// `false` when the slot already lapsed (or another basket holds it): the
/// basket is then not sent.
fn started(script: &str, id: &str) -> bool {
    let mut f = flights().lock().unwrap_or_else(|p| p.into_inner());
    match f.get_mut(script).filter(|e| e.0 == id) {
        Some(e) => { e.4 = true; true }
        None => false,
    }
}

/// Release the script's in-flight slot, if `id` holds it.
pub fn end(script: &str, id: &str) {
    let mut f = flights().lock().unwrap_or_else(|p| p.into_inner());
    if f.get(script).is_some_and(|e| e.0 == id) { f.remove(script); }
}

/// The basket of `script` being sent now: (id, squadron, reserved cost).
pub fn in_flight(script: &str) -> Option<(String, String, Decimal)> {
    live_slot(&mut flights().lock().unwrap_or_else(|p| p.into_inner()), script)
}

// ─── The venue under the planner ─────────────────────────────────────────────

/// A real venue. A leg whose order answered with an error is looked up by
/// what the account holds of its token before and after: no venue here can
/// be asked by client id for an immediate order that has already ended.
pub struct LiveVenue {
    pub venue: Arc<dyn Execution>,
}

/// In a failed leg's reason when nobody can say whether its order traded:
/// the leg is filed `unknown` and alerted.
const UNKNOWN_OUTCOME: &str = "the account could not be read to see whether it traded";

/// Reads a moment apart when an order's answer was lost: a fill just made
/// may lag the positions list.
const LOST_ANSWER_READS: usize = 3;
const LOST_ANSWER_WAIT_MS: u64 = 750;

impl LiveVenue {
    async fn held(&self, token: &MarketId) -> Option<Decimal> {
        match self.venue.positions().await {
            Ok(ps) => Some(ps.iter().filter(|p| &p.market == token).map(|p| p.shares).sum()),
            Err(e) => { warn!("📜 basket: positions read failed: {e}"); None }
        }
    }

    /// After an order that answered with an error: how far the holding moved
    /// from `before` (positive bought, negative sold), if it can be read.
    async fn moved(&self, token: &MarketId, before: Option<Decimal>) -> Option<Decimal> {
        let before = before?;
        let mut last = None;
        for i in 0..LOST_ANSWER_READS {
            if i > 0 { tokio::time::sleep(std::time::Duration::from_millis(LOST_ANSWER_WAIT_MS)).await; }
            if let Some(now) = self.held(token).await {
                last = Some(now - before);
                if now != before { break; }
            }
        }
        last
    }

    async fn send(&self, leg: &PricedLeg, side: VSide, shares: Decimal, limit: Decimal, tif: TimeInForce) -> anyhow::Result<Fill> {
        let token = &leg.quote.token;
        let before = self.held(token).await;
        let intent = OrderIntent {
            market: token.clone(), side, quantity: shares, price: limit, tif,
            post_only: false, expiration_secs: 0, is_neg_risk: leg.quote.is_neg_risk,
            fee_bps: u16::try_from(leg.quote.fee_bps).unwrap_or(u16::MAX),
        };
        match self.venue.place_order(intent).await {
            Ok(f) if f.filled > Decimal::ZERO => Ok(f),
            // A venue that could not state a fill answers zero too: one read
            // of the account says whether it traded.
            Ok(f) => {
                let now = self.held(token).await;
                let traded = match (before, now) {
                    (Some(b), Some(n)) => match side { VSide::Buy => n - b, VSide::Sell => b - n },
                    _ => Decimal::ZERO,
                };
                if traded > Decimal::ZERO {
                    warn!("📜 basket: {side:?} {} answered with no fill but the account moved {traded}: booked at the limit {limit}", leg.quote.market_name);
                    let n = traded.min(shares);
                    return Ok(Fill { filled: n, price: limit, fee: crate::venues::taker_fee_per_share(limit) * n, ..f });
                }
                Ok(f)
            }
            Err(e) if crate::venues::order_refused(&e) => Err(e),
            Err(e) => {
                let moved = self.moved(token, before).await;
                let traded = match side { VSide::Buy => moved.filter(|d| *d > Decimal::ZERO), VSide::Sell => moved.filter(|d| *d < Decimal::ZERO).map(|d| -d) };
                match traded {
                    Some(n) => {
                        warn!("📜 basket: {side:?} {} answered with an error ({e:#}) but the account moved {n}: booked at the limit {limit}", leg.quote.market_name);
                        Ok(Fill { order_id: OrderId(String::new()), market: token.clone(), filled: n.min(shares), price: limit,
                                  fee: crate::venues::taker_fee_per_share(limit) * n.min(shares) })
                    }
                    None if moved.is_none() => Err(anyhow::anyhow!("{e:#}; {UNKNOWN_OUTCOME}")),
                    None => Err(e),
                }
            }
        }
    }
}

#[async_trait]
impl BasketVenue for LiveVenue {
    async fn buy(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal, whole: bool) -> anyhow::Result<Fill> {
        self.send(leg, VSide::Buy, shares, limit, if whole { TimeInForce::Fok } else { TimeInForce::Fak }).await
    }
    async fn sell(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal) -> anyhow::Result<Fill> {
        self.send(leg, VSide::Sell, shares, limit, TimeInForce::Fak).await
    }
    async fn bid(&self, token: &MarketId) -> Option<Decimal> {
        self.venue.best_bid(token).await.ok().flatten()
    }
    async fn holding(&self, token: &MarketId) -> Option<Decimal> {
        self.held(token).await
    }
}

/// Ghost mode: the same planner against the books, nothing sent. A buy fills
/// what the ask showed when priced, at most, at the ask (fill-or-kill fills
/// nothing short of the whole); a sell fills at the live bid, or not at all
/// without one. Taker fees as a real order pays them.
pub struct GhostVenue {
    pub venue: Arc<dyn Execution>,
    held: std::sync::Mutex<std::collections::HashMap<String, Decimal>>,
}

impl GhostVenue {
    pub fn new(venue: Arc<dyn Execution>) -> Self { Self { venue, held: Default::default() } }
}

#[async_trait]
impl BasketVenue for GhostVenue {
    async fn buy(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal, whole: bool) -> anyhow::Result<Fill> {
        let ask = self.venue.best_ask(&leg.quote.token).await.ok().flatten().unwrap_or(leg.quote.ask);
        let mut filled = if ask > limit { Decimal::ZERO } else { shares.min(leg.quote.ask_depth.max(Decimal::ZERO)) };
        if whole && filled < shares { filled = Decimal::ZERO; }
        let price = ask.min(limit);
        *self.held.lock().unwrap_or_else(|p| p.into_inner()).entry(leg.quote.token.as_str().to_string()).or_default() += filled;
        Ok(Fill { order_id: OrderId(String::new()), market: leg.quote.token.clone(), filled, price,
                  fee: crate::venues::taker_fee_per_share(price) * filled })
    }
    async fn sell(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal) -> anyhow::Result<Fill> {
        let bid = self.venue.best_bid(&leg.quote.token).await.ok().flatten();
        let filled = if bid.is_some_and(|b| b >= limit) { shares } else { Decimal::ZERO };
        let price = bid.unwrap_or(limit);
        if let Some(h) = self.held.lock().unwrap_or_else(|p| p.into_inner()).get_mut(leg.quote.token.as_str()) { *h -= filled; }
        Ok(Fill { order_id: OrderId(String::new()), market: leg.quote.token.clone(), filled, price,
                  fee: crate::venues::taker_fee_per_share(price) * filled })
    }
    async fn bid(&self, token: &MarketId) -> Option<Decimal> {
        self.venue.best_bid(token).await.ok().flatten()
    }
    async fn holding(&self, token: &MarketId) -> Option<Decimal> {
        Some(self.held.lock().unwrap_or_else(|p| p.into_inner()).get(token.as_str()).copied().unwrap_or_default())
    }
}

// ─── Funding ────────────────────────────────────────────────────────────────

/// Every leg's cost summed per collateral pool, checked against the pool's
/// balance before the first leg goes out: a venue that funds markets from
/// separate pools (Kalshi's exchange shards) must not fail leg three for
/// money after legs one and two bought.
async fn funding_refusal(venue: &dyn Execution, legs: &[PricedLeg]) -> Option<String> {
    let mut need: std::collections::HashMap<String, (String, Decimal, Decimal)> = Default::default();
    for l in legs {
        let pool = match venue.collateral_pool_for(&l.quote.token).await {
            Ok(Some(p)) => p,
            // A venue with one pool for everything: the cap and collateral
            // checks already covered it.
            Ok(None) => continue,
            Err(e) => return Some(format!("venue funding: could not read the pool for {} ({e:#})", l.quote.market_name)),
        };
        let e = need.entry(pool.id.clone()).or_insert((pool.label.clone(), pool.balance, Decimal::ZERO));
        e.2 += l.buy.price * l.buy.shares + l.buy.fee;
    }
    need.into_values().find(|(_, bal, cost)| bal < cost)
        .map(|(label, bal, cost)| format!("venue funding: the basket needs ${cost:.2} on the {label} pool, which holds ${bal:.2}; move funds to it"))
}

// ─── Run ────────────────────────────────────────────────────────────────────

fn notify(message: String) {
    let token = std::env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default();
    let chat = std::env::var("TELEGRAM_CHAT_ID").unwrap_or_default();
    if token.is_empty() || chat.is_empty() { return; }
    tokio::spawn(async move {
        let _ = crate::helpers::notifications::send_notification(&token, &chat, &message).await;
    });
}

fn side_label(l: &PricedLeg) -> String { l.spec.side.as_str().to_uppercase() }

/// Send one basket and book what happened. Spawned by a loop; returns when
/// every leg is filed and the script's in-flight slot is free.
pub async fn run(venue: Arc<dyn Execution>, order: BasketOrder, pool: Option<SqlitePool>, scope: TradeScope) {
    if !started(&order.script, &order.id) {
        warn!("📜 [{}{}] basket {} not sent: its in-flight slot lapsed before the loop sent it", super::store::NAME_PREFIX, order.script, order.id);
        return;
    }
    // A panic below must not hold the slot and its reserved cost until restart.
    struct Slot<'a>(&'a str, &'a str);
    impl Drop for Slot<'_> { fn drop(&mut self) { end(self.0, self.1); } }
    let _slot = Slot(&order.script, &order.id);
    let strategy = format!("{}{}", super::store::NAME_PREFIX, order.script);
    let tag = if order.ghost { "👻 GHOST " } else { "" };
    let status_scope = scope.underlying.clone().unwrap_or_default().to_uppercase();
    let done = |why: &str| {
        crate::helpers::viper_status::report_buy_refused(&status_scope, &strategy, why);
        end(&order.script, &order.id);
    };
    let Some(pool) = pool else { done("basket not sent: no database to record it"); return; };
    if !order.ghost {
        if let Some(r) = funding_refusal(venue.as_ref(), &order.legs).await {
            warn!("📜 [{strategy}] basket {} not sent: {r}", order.id);
            done(&format!("basket refused: {r}"));
            return;
        }
    }
    // Write-ahead: every leg `sending` before any order goes out.
    for (i, l) in order.legs.iter().enumerate() {
        let rec = db::BasketLegRecord {
            basket_id: order.id.clone(), leg_index: i, squadron_id: order.squadron_id.clone(), script: order.script.clone(),
            token_id: l.quote.token.as_str().to_string(), market: l.quote.market_name.clone(), side: side_label(l),
            price: l.buy.price, shares: l.buy.shares, ghost: order.ghost,
        };
        if !db::basket_leg_sending(&pool, &rec).await {
            for j in 0..i { db::basket_leg_done(&pool, &order.id, j, "unsent", Decimal::ZERO, "write-ahead failed").await; }
            done("basket not sent: its legs could not be recorded first");
            return;
        }
    }
    let (whole, first_fok) = crate::venues::basket_sizing();
    let min = crate::venues::min_order_shares();
    info!("📜 [{strategy}] {tag}BASKET {} sending {} legs, thinnest ask first — {}", order.id, order.legs.len(), order.reason);
    let executed = if order.ghost {
        basket_live::execute(&GhostVenue::new(Arc::clone(&venue)), &order.legs, order.repair, whole, first_fok, min, order.slippage).await
    } else {
        basket_live::execute(&LiveVenue { venue: Arc::clone(&venue) }, &order.legs, order.repair, whole, first_fok, min, order.slippage).await
    };
    book(&pool, &scope, &strategy, &order, &executed).await;
    // The rows are in: what the reservation held, the ledger now counts. A
    // short-lived reservation bridges the exposure cache's two seconds.
    super::adapter::hold_after_basket(&order.script, &order.squadron_id, &order.id, order.reserved);
    end(&order.script, &order.id);
}

/// File each leg: rows for what is held, round trips for what a repair sold,
/// the write-ahead table for all of it.
async fn book(pool: &SqlitePool, scope: &TradeScope, strategy: &str, order: &BasketOrder, x: &Executed) {
    let (failed, why, naked) = match &x.outcome {
        Outcome::Complete { .. } => (None, String::new(), Vec::new()),
        Outcome::Repaired { failed_leg, reason, naked } => (Some(*failed_leg), reason.clone(), naked.clone()),
    };
    for (i, l) in order.legs.iter().enumerate() {
        let r = &x.legs[i];
        let token = l.quote.token.as_str();
        let side = side_label(l);
        let mut leg_scope = scope.clone();
        leg_scope.underlying = Some(l.quote.asset.to_lowercase());
        if r.bought <= Decimal::ZERO {
            let unknown = failed == Some(i) && why.contains(UNKNOWN_OUTCOME);
            let state = if unknown { "unknown" } else if failed == Some(i) { "unfilled" } else { "unsent" };
            db::basket_leg_done(pool, &order.id, i, state, Decimal::ZERO, &why).await;
            if unknown {
                error!("🛑 [{strategy}] basket {} leg {i} ({}): {why} — if it did, the account sweep adopts the holding", order.id, l.quote.market_name);
                if !order.ghost {
                    notify(format!("🛑 DRADIS {strategy}: basket {} leg {i} ({}) may have traded: {why}. Check the account; a holding is adopted by the next sweep.", order.id, l.quote.market_name));
                }
            }
            continue;
        }
        crate::helpers::metrics::stash_entry_reason(strategy, token, &format!("basket {} leg {i}: {}", order.id, order.reason));
        crate::helpers::metrics::record_entry(&leg_scope, strategy.to_string(), token.to_string(), l.quote.market_name.clone(),
            side.clone(), r.buy_price, r.bought).await;
        let held = r.held();
        if r.sold > Decimal::ZERO {
            let entry_fee = r.buy_fee * r.sold / r.bought;
            let fees = entry_fee + r.sell_fee;
            let pnl = (r.sell_price - r.buy_price) * r.sold - fees;
            // Through metrics, so the loss reaches the drawdown limit's figure too.
            crate::helpers::metrics::record_trade(&leg_scope, fees, strategy.to_string(), l.quote.market_name.clone(), side.clone(),
                r.buy_price, r.sell_price, r.sold, pnl, format!("basket {} repair: {why}", order.id)).await;
        }
        if held > Decimal::ZERO {
            db::record_open_position_with_status(pool, &leg_scope, &order.squadron_id, strategy, token, &l.quote.market_name,
                &side, r.buy_price, held, order.ghost, "confirmed").await;
            let fee = r.buy_fee * held / r.bought;
            if !fee.is_zero() {
                db::set_open_position_entry_fee_scoped(pool, &order.squadron_id, strategy, token, fee).await;
            }
            db::set_open_position_basket(pool, &order.squadron_id, strategy, token, &order.id, i).await;
        }
        let state = if naked.contains(&i) { "naked" } else if held > Decimal::ZERO { "filled" } else { "sold" };
        db::basket_leg_done(pool, &order.id, i, state, held, &why).await;
    }
    let tag = if order.ghost { "👻 GHOST " } else { "" };
    match &x.outcome {
        Outcome::Complete { fraction } => info!("✅ [{strategy}] {tag}BASKET {} complete ({} of the size asked)", order.id, fraction),
        Outcome::Repaired { failed_leg, reason, naked } if naked.is_empty() => {
            warn!("📜 [{strategy}] {tag}BASKET {} failed on leg {failed_leg} ({reason}); filled legs {}", order.id,
                  if order.repair == basket_live::Repair::Flatten { "sold back" } else { "none" });
            crate::helpers::viper_status::report_buy_refused(&scope.underlying.clone().unwrap_or_default().to_uppercase(), strategy,
                &format!("basket {} failed on leg {failed_leg}: {reason}", order.id));
        }
        Outcome::Repaired { failed_leg, reason, naked } => {
            let names: Vec<String> = naked.iter().map(|i| format!("{} {}", side_label(&order.legs[*i]), order.legs[*i].quote.market_name)).collect();
            error!("🛑 [{strategy}] {tag}BASKET {} failed on leg {failed_leg} ({reason}) and holds a one-sided leg: {} — held to settlement under the viper",
                   order.id, names.join(", "));
            crate::helpers::viper_status::report_buy_refused(&scope.underlying.clone().unwrap_or_default().to_uppercase(), strategy,
                &format!("basket {} holds a one-sided leg: {}", order.id, names.join(", ")));
            if !order.ghost {
                notify(format!("🛑 DRADIS {strategy}: basket {} failed on leg {failed_leg} ({reason}) and holds a one-sided leg: {}. It is held to settlement; Close Now on the Positions page sells it.",
                    order.id, names.join(", ")));
            }
        }
    }
}

fn process_start() -> chrono::DateTime<chrono::Utc> {
    static S: std::sync::OnceLock<chrono::DateTime<chrono::Utc>> = std::sync::OnceLock::new();
    *S.get_or_init(chrono::Utc::now)
}

/// Whether this database (`shard`) still needs its startup recovery: `true`
/// once per process per shard.
fn recovered() -> &'static std::sync::Mutex<std::collections::HashSet<String>> {
    static DONE: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = std::sync::OnceLock::new();
    DONE.get_or_init(Default::default)
}

pub fn recovery_due(shard: &str) -> bool {
    process_start();
    recovered().lock().unwrap_or_else(|p| p.into_inner()).insert(shard.to_string())
}

/// Whether any row claims `token`: this database's answer decides when it
/// cannot be read (claimed, so nothing is written twice); another database
/// that cannot be read is skipped.
async fn claimed_anywhere(pool: &SqlitePool, token: &str) -> bool {
    match db::open_row_claims_token_in(pool, token).await {
        Ok(true) | Err(_) => return true,
        Ok(false) => {}
    }
    for p in db::all_pools() {
        match db::open_row_claims_token_in(&p, token).await {
            Ok(true) => return true,
            Ok(false) => {}
            Err(e) => warn!("📜 basket recovery: open-row check for {token} failed on one database: {e}"),
        }
    }
    false
}

/// At startup: legs a restart found still `sending`. Held by the account and
/// claimed by no row, the holding is filed under the viper and flagged;
/// otherwise the leg is marked unfilled. Only legs written before this
/// process started: a basket this process is sending is its own.
pub async fn recover(venue: Arc<dyn Execution>, pool: &SqlitePool, scope: &TradeScope) {
    let legs = db::basket_legs_sending(pool, process_start()).await;
    if legs.is_empty() { return; }
    let held = match venue.positions().await {
        Ok(p) => p,
        Err(e) => {
            warn!("📜 basket recovery: positions read failed, {} leg(s) left as sending; retried next tick: {e}", legs.len());
            recovered().lock().unwrap_or_else(|p| p.into_inner()).remove(&scope.shard);
            return;
        }
    };
    for l in legs {
        let strategy = format!("{}{}", super::store::NAME_PREFIX, l.script);
        let have: Decimal = held.iter().filter(|p| p.market.as_str() == l.token_id).map(|p| p.shares).sum();
        // Out of `sending` first: a sending leg claims its own token.
        db::basket_leg_done(pool, &l.basket_id, l.leg_index, "recovering", Decimal::ZERO, "restart mid-basket").await;
        let claimed = claimed_anywhere(pool, &l.token_id).await;
        if !l.ghost && have > Decimal::ZERO && !claimed {
            db::record_open_position_with_status(pool, scope, &l.squadron_id, &strategy, &l.token_id, &l.market,
                &l.side, l.price, have.min(l.shares), false, "confirmed").await;
            db::set_open_position_basket(pool, &l.squadron_id, &strategy, &l.token_id, &l.basket_id, l.leg_index).await;
            db::basket_leg_done(pool, &l.basket_id, l.leg_index, "interrupted", have.min(l.shares), "restart mid-basket; holding filed at the limit price").await;
            error!("🛑 [{strategy}] basket {} leg {} was being sent when the engine stopped; the account holds {have} of {} — filed under the viper at the limit ${}, held to settlement",
                   l.basket_id, l.leg_index, l.market, l.price);
            notify(format!("🛑 DRADIS {strategy}: a restart interrupted basket {}; leg {} ({}) holds {have}. Filed under the viper and held to settlement; check the basket's other legs on the Positions page.",
                l.basket_id, l.leg_index, l.market));
        } else {
            db::basket_leg_done(pool, &l.basket_id, l.leg_index, "unfilled", Decimal::ZERO, "restart mid-basket; nothing held").await;
        }
    }
}

#[cfg(test)]
mod slot_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn one_basket_in_flight_per_script() {
        assert!(begin("bx_slot", "b1", "sq", dec!(1)));
        assert!(!begin("bx_slot", "b2", "sq2", dec!(1)), "the script's slot is taken");
        assert_eq!(in_flight("bx_slot").map(|f| f.2), Some(dec!(1)));
        end("bx_slot", "b2");
        assert!(in_flight("bx_slot").is_some(), "only the holder frees it");
        end("bx_slot", "b1");
        assert!(begin("bx_slot", "b3", "sq", dec!(1)));
        end("bx_slot", "b3");
    }
}

/// The runner on the venues that send live baskets (whole-contract sizing).
#[cfg(all(test, any(feature = "kalshi", feature = "us_retail")))]
mod tests {
    use super::*;
    use crate::venues::core::{MarketFacts, Position as Held};
    use crate::vipers::scripted::adapter::CheckedBuy;
    use crate::vipers::scripted::basket::{LegQuote, LegRef, LegSpec};
    use crate::vipers::scripted::basket_live::Repair;
    use crate::vipers::scripted::runtime::Side;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;

    /// How the fake venue answers a buy on a token.
    #[derive(Clone, Copy)]
    enum Buy { Fills, Nothing, LostAnswer }

    struct Venue { buys: HashMap<String, Buy>, held: StdMutex<HashMap<String, Decimal>>, sent: StdMutex<Vec<String>> }

    impl Venue {
        fn new(buys: &[(&str, Buy)]) -> Self {
            Self { buys: buys.iter().map(|(t, b)| (t.to_string(), *b)).collect(), held: Default::default(), sent: Default::default() }
        }
        fn holds(&self, t: &str) -> Decimal { self.held.lock().unwrap().get(t).copied().unwrap_or_default() }
    }

    #[async_trait]
    impl Execution for Venue {
        async fn place_order(&self, i: OrderIntent) -> anyhow::Result<Fill> {
            let t = i.market.as_str().to_string();
            self.sent.lock().unwrap().push(format!("{:?} {t} {} {:?}", i.side, i.quantity, i.tif));
            let mut h = self.held.lock().unwrap();
            if i.side == VSide::Sell {
                *h.entry(t).or_default() -= i.quantity;
                return Ok(Fill { order_id: OrderId("s".into()), market: i.market, filled: i.quantity, price: i.price, fee: dec!(0.01) });
            }
            match self.buys.get(&t).copied().unwrap_or(Buy::Fills) {
                Buy::Fills => { *h.entry(t).or_default() += i.quantity;
                    Ok(Fill { order_id: OrderId("b".into()), market: i.market, filled: i.quantity, price: i.price, fee: dec!(0.02) }) }
                Buy::Nothing => Ok(Fill { order_id: OrderId("b".into()), market: i.market, filled: Decimal::ZERO, price: i.price, fee: Decimal::ZERO }),
                Buy::LostAnswer => { *h.entry(t).or_default() += i.quantity; anyhow::bail!("connection reset") }
            }
        }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { Ok(()) }
        async fn collateral(&self) -> anyhow::Result<Decimal> { Ok(dec!(1000)) }
        async fn positions(&self) -> anyhow::Result<Vec<Held>> {
            Ok(self.held.lock().unwrap().iter().filter(|(_, n)| **n > Decimal::ZERO)
                .map(|(t, n)| Held { market: MarketId::new(t.clone()), shares: *n, avg_price: dec!(0.5) }).collect())
        }
        async fn best_ask(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(Some(dec!(0.5))) }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(Some(dec!(0.45))) }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<MarketFacts>> { Ok(None) }
    }

    fn leg(token: &str, depth: Decimal) -> PricedLeg {
        PricedLeg {
            spec: LegSpec { market: LegRef::Own, label: token.into(), side: Side::Yes, price: dec!(0.5), shares: dec!(4) },
            quote: LegQuote {
                asset: "eth".into(), market_name: format!("{token} market"), condition_id: token.into(), token: MarketId::new(token),
                other_token: MarketId::new(format!("{token}-no")), fee_bps: 0, is_neg_risk: false, market_key: token.into(),
                close: None, ask: dec!(0.5), ask_depth: depth, book_age_ms: None,
            },
            buy: CheckedBuy { side: Side::Yes, price: dec!(0.5), shares: dec!(4), fee: dec!(0.02), take_profit: None },
        }
    }

    fn order(script: &str, legs: Vec<PricedLeg>, repair: Repair, ghost: bool) -> BasketOrder {
        let id = format!("b-{script}");
        assert!(begin(script, &id, "sq-basket", dec!(5)));
        BasketOrder { id, script: script.into(), squadron_id: "sq-basket".into(), legs, repair, slippage: dec!(0.02),
                      ghost, reason: "test".into(), reserved: dec!(5) }
    }

    async fn setup(shard: &str) -> (SqlitePool, TradeScope) {
        let pool = db::memory_pool_for_tests().await;
        db::run_migrations(&pool).await;
        db::register_pool_for_tests(shard, &pool);
        (pool.clone(), TradeScope::new(shard, "kalshi", Some("crypto".into()), Some("btc".into())))
    }

    async fn rows(pool: &SqlitePool) -> Vec<(String, String, Option<String>, Option<i64>)> {
        sqlx::query_as("SELECT token_id, shares, basket_id, leg_index FROM open_positions ORDER BY token_id").fetch_all(pool).await.unwrap()
    }

    async fn states(pool: &SqlitePool) -> Vec<(i64, String)> {
        sqlx::query_as("SELECT leg_index, state FROM script_basket_legs ORDER BY leg_index").fetch_all(pool).await.unwrap()
    }

    #[tokio::test]
    async fn a_complete_basket_files_one_row_per_leg_and_frees_its_slot() {
        let (pool, scope) = setup("bx-complete").await;
        let v = Arc::new(Venue::new(&[]));
        run(v.clone(), order("bx_complete", vec![leg("A1", dec!(50)), leg("B1", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope).await;
        let r = rows(&pool).await;
        assert_eq!(r.len(), 2);
        assert!(r.iter().all(|(_, n, b, _)| n == "4" && b.as_deref() == Some("b-bx_complete")), "{r:?}");
        assert_eq!(states(&pool).await, vec![(0, "filled".into()), (1, "filled".into())]);
        assert_eq!(v.sent.lock().unwrap()[0], "Buy B1 4 Fak", "thinnest first, fill-and-kill");
        assert_eq!(v.sent.lock().unwrap()[1], "Buy A1 4 Fok", "later legs fill-or-kill");
        assert!(in_flight("bx_complete").is_none(), "the slot is free once the rows are in");
    }

    #[tokio::test]
    async fn a_leg_whose_answer_was_lost_is_found_in_the_account() {
        let (pool, scope) = setup("bx-lost").await;
        let v = Arc::new(Venue::new(&[("B2", Buy::LostAnswer)]));
        run(v, order("bx_lost", vec![leg("A2", dec!(50)), leg("B2", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope).await;
        assert_eq!(rows(&pool).await.len(), 2, "the leg that answered with an error but traded is a row");
    }

    #[tokio::test]
    async fn a_failed_leg_flattens_the_others_and_books_the_round_trip() {
        let (pool, scope) = setup("bx-flat").await;
        let v = Arc::new(Venue::new(&[("A3", Buy::Nothing)]));
        run(v.clone(), order("bx_flat", vec![leg("A3", dec!(50)), leg("B3", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope).await;
        assert!(rows(&pool).await.is_empty(), "nothing held");
        assert_eq!(v.holds("B3"), Decimal::ZERO);
        assert_eq!(states(&pool).await, vec![(0, "unfilled".into()), (1, "sold".into())]);
        let t: Vec<(String, String)> = sqlx::query_as("SELECT strategy, pnl FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].0, "Script:bx_flat");
        // 4 bought at 0.50, sold at 0.43 (bid 0.45 less 0.02): -0.28, less 0.02 + 0.01 fees.
        assert_eq!(t[0].1.parse::<Decimal>().unwrap(), dec!(-0.31));
    }

    #[tokio::test]
    async fn hold_keeps_a_naked_leg_as_a_flagged_row() {
        let (pool, scope) = setup("bx-hold").await;
        let v = Arc::new(Venue::new(&[("A4", Buy::Nothing)]));
        run(v, order("bx_hold", vec![leg("A4", dec!(50)), leg("B4", dec!(9))], Repair::Hold, false), Some(pool.clone()), scope).await;
        let r = rows(&pool).await;
        assert_eq!(r.len(), 1);
        assert_eq!((r[0].0.as_str(), r[0].3), ("B4", Some(1)));
        assert_eq!(states(&pool).await, vec![(0, "unfilled".into()), (1, "naked".into())]);
    }

    #[tokio::test]
    async fn ghost_sends_nothing_and_files_ghost_rows() {
        let (pool, scope) = setup("bx-ghost").await;
        let v = Arc::new(Venue::new(&[]));
        run(v.clone(), order("bx_ghost", vec![leg("A5", dec!(50)), leg("B5", dec!(9))], Repair::Flatten, true), Some(pool.clone()), scope).await;
        assert!(v.sent.lock().unwrap().is_empty(), "nothing reaches the venue");
        let g: Vec<(i64,)> = sqlx::query_as("SELECT ghost_mode FROM open_positions").fetch_all(&pool).await.unwrap();
        assert_eq!(g, vec![(1,), (1,)]);
    }

    #[tokio::test]
    async fn ghost_fills_no_more_than_the_book_showed() {
        let (pool, scope) = setup("bx-ghost-thin").await;
        let v = Arc::new(Venue::new(&[]));
        // Thin first leg shows 3 of 4: the basket is sized to 3 on every leg.
        run(v, order("bx_ghost_thin", vec![leg("A6", dec!(50)), leg("B6", dec!(3))], Repair::Flatten, true), Some(pool.clone()), scope).await;
        let r = rows(&pool).await;
        assert!(r.iter().all(|(_, n, _, _)| n == "3"), "{r:?}");
    }

    #[tokio::test]
    async fn a_restart_files_a_leg_left_sending_that_the_account_holds() {
        let (pool, scope) = setup("bx-recover").await;
        process_start();
        let rec = |i: usize, t: &str| db::BasketLegRecord {
            basket_id: "b-old".into(), leg_index: i, squadron_id: "sq-basket".into(), script: "bx_recover".into(),
            token_id: t.into(), market: format!("{t} market"), side: "YES".into(), price: dec!(0.5), shares: dec!(4), ghost: false,
        };
        assert!(db::basket_leg_sending(&pool, &rec(0, "BXREC-R1")).await);
        assert!(db::basket_leg_sending(&pool, &rec(1, "BXREC-R2")).await);
        sqlx::query("UPDATE script_basket_legs SET ts = '2000-01-01T00:00:00+00:00'").execute(&pool).await.unwrap();
        let v = Arc::new(Venue::new(&[]));
        v.held.lock().unwrap().insert("BXREC-R1".into(), dec!(4));
        recover(v, &pool, &scope).await;
        let r = rows(&pool).await;
        assert_eq!(r.len(), 1);
        assert_eq!((r[0].0.as_str(), r[0].2.as_deref()), ("BXREC-R1", Some("b-old")));
        assert_eq!(states(&pool).await, vec![(0, "interrupted".into()), (1, "unfilled".into())]);
    }
}
