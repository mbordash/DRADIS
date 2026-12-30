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

/// After a leg whose reported fill the account never showed (a phantom on
/// Polymarket International), the script sends no basket for this long: the
/// same book would likely do it again.
const PHANTOM_COOLDOWN_SECS: u64 = 300;

fn phantoms() -> &'static std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>> {
    static P: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> = std::sync::OnceLock::new();
    P.get_or_init(Default::default)
}

fn phantom_seen(script: &str) {
    phantoms().lock().unwrap_or_else(|p| p.into_inner()).insert(script.to_string(), std::time::Instant::now());
}

/// Seconds left before `script` may send a basket again after a phantom leg.
pub fn cooling(script: &str) -> Option<u64> {
    let mut p = phantoms().lock().unwrap_or_else(|p| p.into_inner());
    let left = p.get(script).map(|at| PHANTOM_COOLDOWN_SECS.saturating_sub(at.elapsed().as_secs()));
    match left {
        Some(0) => { p.remove(script); None }
        l => l,
    }
}

// ─── The venue under the planner ─────────────────────────────────────────────

/// A real venue. A leg whose order answered with an error is looked up by
/// what the account holds of its token before and after: no venue here can
/// be asked by client id for an immediate order that has already ended.
pub struct LiveVenue {
    pub venue: Arc<dyn Execution>,
    /// The viper sending, for the cooldown a phantom leg starts.
    pub script: String,
    /// How long and how often to read the account for a reported fill
    /// ([`crate::venues::fill_confirm`]).
    pub confirm: Option<(std::time::Duration, std::time::Duration)>,
}

/// Shares a confirmed fill may fall short of what the venue reported, for
/// the venue's rounding of fractional amounts.
const CONFIRM_TOLERANCE: Decimal = Decimal::from_parts(1, 0, 0, false, 2);

/// In a failed leg's reason when nobody can say whether its order traded:
/// the leg is filed `unknown` and alerted.
const UNKNOWN_OUTCOME: &str = "the account could not be read to see whether it traded";

/// In a failed leg's reason when the venue reported a fill the account never
/// showed: the chain may still land it, so the leg is filed `unknown`.
const PHANTOM_FILL: &str = "the venue reported a fill the account never showed";

/// Reads a moment apart when an order's answer was lost: a fill just made
/// may lag the positions list.
const LOST_ANSWER_READS: usize = 3;
const LOST_ANSWER_WAIT_MS: u64 = 750;

impl LiveVenue {
    pub fn new(venue: Arc<dyn Execution>, script: &str) -> Self {
        Self { venue, script: script.to_string(), confirm: crate::venues::fill_confirm() }
    }

    async fn held(&self, token: &MarketId) -> Option<Decimal> {
        match self.venue.token_balance(token).await {
            Ok(n) => Some(n),
            Err(e) => { warn!("📜 basket: holding read for {token} failed: {e:#}"); None }
        }
    }

    /// After an order that answered with an error: how far the holding moved
    /// from `before` (positive bought, negative sold), if it can be read. A
    /// venue whose fills reach the account late is read for as long as it
    /// confirms a reported fill.
    async fn moved(&self, token: &MarketId, before: Option<Decimal>) -> Option<Decimal> {
        let before = before?;
        let (reads, every) = match self.confirm {
            Some((window, every)) => ((window.as_millis() / every.as_millis().max(1)).max(1) as usize, every),
            None => (LOST_ANSWER_READS, std::time::Duration::from_millis(LOST_ANSWER_WAIT_MS)),
        };
        let mut last = None;
        for i in 0..reads {
            if i > 0 { tokio::time::sleep(every).await; }
            if let Some(now) = self.held(token).await {
                last = Some(now - before);
                if now != before { break; }
            }
        }
        last
    }

    /// Polymarket International reports a match before the chain settles it.
    /// The next leg (or a sale of this one) waits until the account shows the
    /// fill; what it never shows was a phantom and is not counted. Nothing
    /// readable in the whole window is a fill of unknown outcome.
    async fn confirm(&self, leg: &PricedLeg, side: VSide, before: Decimal, f: Fill,
                     window: std::time::Duration, every: std::time::Duration) -> anyhow::Result<Fill> {
        let token = &leg.quote.token;
        let start = std::time::Instant::now();
        let mut seen: Option<Decimal> = None;
        loop {
            tokio::time::sleep(every).await;
            if let Some(now) = self.held(token).await {
                let t = match side { VSide::Buy => now - before, VSide::Sell => before - now }.max(Decimal::ZERO);
                seen = Some(t);
                if t >= f.filled - CONFIRM_TOLERANCE { return Ok(f); }
            }
            if start.elapsed() >= window { break; }
        }
        let Some(t) = seen else {
            return Err(anyhow::anyhow!("{side:?} {} reported {} filled; {UNKNOWN_OUTCOME}", leg.quote.market_name, f.filled));
        };
        let n = t.min(f.filled);
        phantom_seen(&self.script);
        warn!("📜 basket: {side:?} {} reported {} filled but the account shows {n} after {}s: counted as {n}; this viper's baskets pause {PHANTOM_COOLDOWN_SECS}s",
              leg.quote.market_name, f.filled, window.as_secs());
        if n <= Decimal::ZERO {
            // A buy is filed `unknown` and alerted when the basket is booked;
            // a repair sale's leg is kept as one-sided, so say here that the
            // sale may still land.
            if side == VSide::Sell {
                notify(format!("🛑 DRADIS {}{}: a basket repair sale of {} {} reported filled but the account still holds it after {}s. The leg is kept as one-sided; the sale may still land. Check the account before closing it.",
                    super::store::NAME_PREFIX, self.script, f.filled, leg.quote.market_name, window.as_secs()));
            }
            return Err(anyhow::anyhow!("{side:?} {} reported {} filled; {PHANTOM_FILL}", leg.quote.market_name, f.filled));
        }
        notify(format!("🛑 DRADIS {}{}: a basket {side:?} on {} reported {} filled but the account shows {n} after {}s. If the chain lands the rest later, the account sweep adopts it; check the account.",
            super::store::NAME_PREFIX, self.script, leg.quote.market_name, f.filled, window.as_secs()));
        Ok(Fill { filled: n, fee: if f.filled > Decimal::ZERO { f.fee * n / f.filled } else { Decimal::ZERO }, ..f })
    }

    async fn send(&self, leg: &PricedLeg, side: VSide, shares: Decimal, limit: Decimal, tif: TimeInForce) -> anyhow::Result<Fill> {
        let token = &leg.quote.token;
        let before = self.held(token).await;
        let confirm = self.confirm;
        // Where a fill is confirmed by the account, an order whose starting
        // holding is unknown could not be confirmed: not sent.
        let (Some(start), Some((window, every))) = (before, confirm) else {
            if confirm.is_some() {
                return Err(anyhow::anyhow!("{side:?} {} not sent: the holding could not be read first", leg.quote.market_name));
            }
            return self.place(leg, side, shares, limit, tif, before).await;
        };
        match self.place(leg, side, shares, limit, tif, before).await {
            Ok(f) if f.filled > Decimal::ZERO => self.confirm(leg, side, start, f, window, every).await,
            other => other,
        }
    }

    async fn place(&self, leg: &PricedLeg, side: VSide, shares: Decimal, limit: Decimal, tif: TimeInForce,
                   before: Option<Decimal>) -> anyhow::Result<Fill> {
        let token = &leg.quote.token;
        // The exchange a leg's order is signed for (Polymarket International);
        // the quote's flag when the venue cannot say.
        let is_neg_risk = match tokio::time::timeout(std::time::Duration::from_secs(5), self.venue.neg_risk(token)).await {
            Ok(Ok(n)) => n,
            _ => leg.quote.is_neg_risk,
        };
        let intent = OrderIntent {
            market: token.clone(), side, quantity: shares, price: limit, tif,
            post_only: false, expiration_secs: 0, is_neg_risk,
            fee_bps: u16::try_from(leg.quote.fee_bps).unwrap_or(u16::MAX),
        };
        let owner = crate::venues::journal::Owner::new("", &format!("{}{}", super::store::NAME_PREFIX, self.script), &leg.quote.market_name, crate::venues::journal::Kind::Basket);
        match crate::venues::journal::owned(owner, self.venue.place_order(intent)).await {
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
            // Nothing matched, for certain: a zero fill, which a repair may
            // try again (Polymarket International answers it with a 400).
            Err(e) if crate::venues::order_unmatched(&e) => Ok(Fill {
                order_id: OrderId(String::new()), market: token.clone(), filled: Decimal::ZERO, price: limit, fee: Decimal::ZERO,
            }),
            Err(e) if crate::venues::order_refused(&e) || crate::venues::journal::held_back(&e) => Err(e),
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
/// `session_pnl`: the loop's own running P&L where it keeps one in memory
/// (Polymarket International), so a repair's loss reaches the drawdown
/// limit; the other loops read theirs from the account.
pub async fn run(venue: Arc<dyn Execution>, order: BasketOrder, pool: Option<SqlitePool>, scope: TradeScope,
                 session_pnl: Option<Arc<tokio::sync::Mutex<Decimal>>>) {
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
    if crate::external::keeps_out(order.legs.iter().map(|l| l.quote.token.as_str()), order.ghost) {
        done(crate::external::STAYS_OUT);
        return;
    }
    if !order.ghost {
        // [B188] All legs before the first: a refusal halfway leaves one bought.
        if let Some(e) = order.legs.iter().find_map(|l| venue.may_buy(&l.quote.token).err()) {
            warn!("📜 [{strategy}] basket {} not sent: {e:#}", order.id);
            done(crate::venues::journal::card_reason(&e));
            return;
        }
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
        basket_live::execute(&LiveVenue::new(Arc::clone(&venue), &order.script), &order.legs, order.repair, whole, first_fok, min, order.slippage).await
    };
    let repair_pnl = book(&pool, &scope, &strategy, &order, &executed).await;
    if let Some(total) = session_pnl {
        if !repair_pnl.is_zero() { *total.lock().await += repair_pnl; }
    }
    // The rows are in: what the reservation held, the ledger now counts. A
    // short-lived reservation bridges the exposure cache's two seconds.
    super::adapter::hold_after_basket(&order.script, &order.squadron_id, &order.id, order.reserved);
    end(&order.script, &order.id);
}

/// File each leg: rows for what is held, round trips for what a repair sold,
/// the write-ahead table for all of it.
/// Returns the P&L the repair's sales booked.
async fn book(pool: &SqlitePool, scope: &TradeScope, strategy: &str, order: &BasketOrder, x: &Executed) -> Decimal {
    let mut repair_pnl = Decimal::ZERO;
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
            let unknown = failed == Some(i) && (why.contains(UNKNOWN_OUTCOME) || why.contains(PHANTOM_FILL));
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
            if !order.ghost { db::note_recent_exit(token); }
            let entry_fee = r.buy_fee * r.sold / r.bought;
            let fees = entry_fee + r.sell_fee;
            let pnl = (r.sell_price - r.buy_price) * r.sold - fees;
            repair_pnl += pnl;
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
    repair_pnl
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

/// A recovery whose account read failed waits this long before the next
/// try: it runs on the loop's tick, ahead of every exit.
const RECOVERY_RETRY_SECS: u64 = 30;

fn recovery_retry_at() -> &'static std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>> {
    static R: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>> = std::sync::OnceLock::new();
    R.get_or_init(Default::default)
}

pub fn recovery_due(shard: &str) -> bool {
    process_start();
    if recovery_retry_at().lock().unwrap_or_else(|p| p.into_inner()).get(shard).is_some_and(|at| std::time::Instant::now() < *at) {
        return false;
    }
    recovered().lock().unwrap_or_else(|p| p.into_inner()).insert(shard.to_string())
}

fn recovery_failed(shard: &str) {
    recovered().lock().unwrap_or_else(|p| p.into_inner()).remove(shard);
    recovery_retry_at().lock().unwrap_or_else(|p| p.into_inner())
        .insert(shard.to_string(), std::time::Instant::now() + std::time::Duration::from_secs(RECOVERY_RETRY_SECS));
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
    // Every leg's holding read before any is decided: one that cannot be
    // read leaves them all `sending` for the next tick.
    let mut have_by_leg = Vec::with_capacity(legs.len());
    for l in &legs {
        match venue.token_balance(&MarketId::new(l.token_id.clone())).await {
            Ok(n) => have_by_leg.push(n),
            Err(e) => {
                warn!("📜 basket recovery: holding read for {} failed, {} leg(s) left as sending; retried in {RECOVERY_RETRY_SECS}s: {e:#}", l.market, legs.len());
                recovery_failed(&scope.shard);
                return;
            }
        }
    }
    for (l, have) in legs.into_iter().zip(have_by_leg) {
        let strategy = format!("{}{}", super::store::NAME_PREFIX, l.script);
        // Out of `sending` first: a sending leg claims its own token.
        db::basket_leg_done(pool, &l.basket_id, l.leg_index, "recovering", Decimal::ZERO, "restart mid-basket").await;
        let claimed = claimed_anywhere(pool, &l.token_id).await;
        // Dust a repair could not sell is not a leg.
        if !l.ghost && have >= crate::venues::min_order_shares().min(Decimal::ONE) && !claimed {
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
        fn may_buy(&self, t: &MarketId) -> anyhow::Result<()> {
            if t.as_str().starts_with("LOCKED") { return Err(crate::venues::journal::NotApproved { read: true }.into()); }
            Ok(())
        }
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
        run(v.clone(), order("bx_complete", vec![leg("A1", dec!(50)), leg("B1", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope, None).await;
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
        run(v, order("bx_lost", vec![leg("A2", dec!(50)), leg("B2", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope, None).await;
        assert_eq!(rows(&pool).await.len(), 2, "the leg that answered with an error but traded is a row");
    }

    #[tokio::test]
    async fn a_failed_leg_flattens_the_others_and_books_the_round_trip() {
        let (pool, scope) = setup("bx-flat").await;
        let v = Arc::new(Venue::new(&[("A3", Buy::Nothing)]));
        let session = Arc::new(tokio::sync::Mutex::new(Decimal::ZERO));
        run(v.clone(), order("bx_flat", vec![leg("A3", dec!(50)), leg("B3", dec!(9))], Repair::Flatten, false), Some(pool.clone()), scope, Some(session.clone())).await;
        assert!(rows(&pool).await.is_empty(), "nothing held");
        assert_eq!(v.holds("B3"), Decimal::ZERO);
        assert_eq!(states(&pool).await, vec![(0, "unfilled".into()), (1, "sold".into())]);
        let t: Vec<(String, String)> = sqlx::query_as("SELECT strategy, pnl FROM trades").fetch_all(&pool).await.unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!(t[0].0, "Script:bx_flat");
        // 4 bought at 0.50, sold at 0.43 (bid 0.45 less 0.02): -0.28, less 0.02 + 0.01 fees.
        assert_eq!(t[0].1.parse::<Decimal>().unwrap(), dec!(-0.31));
        assert_eq!(*session.lock().await, dec!(-0.31), "the repair's loss reaches the loop's session figure");
    }

    #[tokio::test]
    async fn hold_keeps_a_naked_leg_as_a_flagged_row() {
        let (pool, scope) = setup("bx-hold").await;
        let v = Arc::new(Venue::new(&[("A4", Buy::Nothing)]));
        run(v, order("bx_hold", vec![leg("A4", dec!(50)), leg("B4", dec!(9))], Repair::Hold, false), Some(pool.clone()), scope, None).await;
        let r = rows(&pool).await;
        assert_eq!(r.len(), 1);
        assert_eq!((r[0].0.as_str(), r[0].3), ("B4", Some(1)));
        assert_eq!(states(&pool).await, vec![(0, "unfilled".into()), (1, "naked".into())]);
    }

    #[tokio::test]
    async fn a_leg_the_wallet_does_not_permit_stops_the_basket_before_the_first() {
        let (pool, scope) = setup("bx-locked").await;
        let v = Arc::new(Venue::new(&[]));
        let legs = || vec![leg("LOCKED", dec!(50)), leg("B6", dec!(9))];
        run(v.clone(), order("bx_locked", legs(), Repair::Flatten, false), Some(pool.clone()), scope.clone(), None).await;
        assert!(v.sent.lock().unwrap().is_empty() && rows(&pool).await.is_empty(), "the thinner leg would have gone first");
        assert!(in_flight("bx_locked").is_none());
        run(v, order("bx_locked", legs(), Repair::Flatten, true), Some(pool.clone()), scope, None).await;
        assert_eq!(rows(&pool).await.len(), 2, "ghost mode needs no permission");
    }

    #[tokio::test]
    async fn ghost_sends_nothing_and_files_ghost_rows() {
        let (pool, scope) = setup("bx-ghost").await;
        let v = Arc::new(Venue::new(&[]));
        run(v.clone(), order("bx_ghost", vec![leg("A5", dec!(50)), leg("B5", dec!(9))], Repair::Flatten, true), Some(pool.clone()), scope, None).await;
        assert!(v.sent.lock().unwrap().is_empty(), "nothing reaches the venue");
        let g: Vec<(i64,)> = sqlx::query_as("SELECT ghost_mode FROM open_positions").fetch_all(&pool).await.unwrap();
        assert_eq!(g, vec![(1,), (1,)]);
    }

    #[tokio::test]
    async fn ghost_fills_no_more_than_the_book_showed() {
        let (pool, scope) = setup("bx-ghost-thin").await;
        let v = Arc::new(Venue::new(&[]));
        // Thin first leg shows 3 of 4: the basket is sized to 3 on every leg.
        run(v, order("bx_ghost_thin", vec![leg("A6", dec!(50)), leg("B6", dec!(3))], Repair::Flatten, true), Some(pool.clone()), scope, None).await;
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

/// Fills confirmed by the account (Polymarket International's path), on any
/// build: the confirm window is the test's, not the venue's.
#[cfg(test)]
mod confirm_tests {
    use super::*;
    use crate::venues::core::{MarketFacts, Position as Held};
    use crate::vipers::scripted::adapter::CheckedBuy;
    use crate::vipers::scripted::basket::{LegQuote, LegRef, LegSpec};
    use crate::vipers::scripted::basket_live::Repair;
    use crate::vipers::scripted::runtime::Side;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;
    use std::time::Duration;

    /// How the account answers after a buy on a token.
    #[derive(Clone, Copy)]
    enum Chain { Settles(usize), Phantom, Unreadable, Overfills(Decimal) }

    struct Venue {
        chain: HashMap<String, Chain>,
        held: StdMutex<HashMap<String, Decimal>>,
        /// token -> (shares still to land, reads before they do).
        landing: StdMutex<HashMap<String, (Decimal, usize)>>,
        sent: StdMutex<Vec<String>>,
        /// Sells that answer "nothing matched" before one fills.
        sell_misses: StdMutex<usize>,
    }

    impl Venue {
        fn new(chain: &[(&str, Chain)]) -> Self {
            Self { chain: chain.iter().map(|(t, c)| (t.to_string(), *c)).collect(), held: Default::default(),
                   landing: Default::default(), sent: Default::default(), sell_misses: Default::default() }
        }
        fn holds(&self, t: &str) -> Decimal { self.held.lock().unwrap().get(t).copied().unwrap_or_default() }
    }

    #[async_trait]
    impl Execution for Venue {
        async fn place_order(&self, i: OrderIntent) -> anyhow::Result<Fill> {
            let t = i.market.as_str().to_string();
            self.sent.lock().unwrap().push(format!("{:?} {t} {} {:?} neg_risk={}", i.side, i.quantity, i.tif, i.is_neg_risk));
            let mut filled = i.quantity;
            if i.side == VSide::Sell {
                let mut misses = self.sell_misses.lock().unwrap();
                if *misses > 0 {
                    *misses -= 1;
                    anyhow::bail!("Order placement failed: Status: error(400 Bad Request) making POST call to /order with {{\"error\":\"no orders found to match with FAK order\"}}");
                }
                *self.held.lock().unwrap().entry(t).or_default() -= i.quantity;
            } else {
                match self.chain.get(&t).copied().unwrap_or(Chain::Settles(0)) {
                    Chain::Settles(n) => { self.landing.lock().unwrap().insert(t, (i.quantity, n)); }
                    Chain::Overfills(x) => { filled += x; self.landing.lock().unwrap().insert(t, (filled, 0)); }
                    Chain::Phantom | Chain::Unreadable => {}
                }
            }
            Ok(Fill { order_id: OrderId("o".into()), market: i.market, filled, price: i.price, fee: dec!(0.02) })
        }
        async fn token_balance(&self, m: &MarketId) -> anyhow::Result<Decimal> {
            let t = m.as_str().to_string();
            if matches!(self.chain.get(&t), Some(Chain::Unreadable)) { anyhow::bail!("timeout") }
            let mut landing = self.landing.lock().unwrap();
            if let Some((n, reads)) = landing.get_mut(&t) {
                if *reads == 0 {
                    *self.held.lock().unwrap().entry(t.clone()).or_default() += *n;
                    landing.remove(&t);
                } else {
                    *reads -= 1;
                }
            }
            Ok(self.holds(&t))
        }
        async fn neg_risk(&self, m: &MarketId) -> anyhow::Result<bool> { Ok(m.as_str().starts_with("NR")) }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { Ok(()) }
        async fn collateral(&self) -> anyhow::Result<Decimal> { Ok(dec!(1000)) }
        async fn positions(&self) -> anyhow::Result<Vec<Held>> { Ok(Vec::new()) }
        async fn best_ask(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(Some(dec!(0.5))) }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(Some(dec!(0.45))) }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<MarketFacts>> { Ok(None) }
    }

    fn leg(token: &str, depth: Decimal) -> PricedLeg {
        PricedLeg {
            spec: LegSpec { market: LegRef::Own, label: token.into(), side: Side::Yes, price: dec!(0.5), shares: dec!(6) },
            quote: LegQuote {
                asset: "btc".into(), market_name: format!("{token} market"), condition_id: token.into(), token: MarketId::new(token),
                other_token: MarketId::new(format!("{token}-no")), fee_bps: 0, is_neg_risk: false, market_key: token.into(),
                close: None, ask: dec!(0.5), ask_depth: depth, book_age_ms: None,
            },
            buy: CheckedBuy { side: Side::Yes, price: dec!(0.5), shares: dec!(6), fee: dec!(0.02), take_profit: None },
        }
    }

    fn live(v: &Arc<Venue>, script: &str) -> LiveVenue {
        LiveVenue { venue: v.clone(), script: script.into(), confirm: Some((Duration::from_millis(60), Duration::from_millis(5))) }
    }

    /// Polymarket International's sizing: fractional, every leg fill-or-kill, 5-share minimum.
    async fn send(v: &Arc<Venue>, script: &str, legs: &[PricedLeg]) -> Executed {
        basket_live::execute(&live(v, script), legs, Repair::Flatten, false, true, dec!(5), dec!(0.02)).await
    }

    #[tokio::test]
    async fn the_next_leg_waits_for_the_account_to_show_the_fill() {
        let v = Arc::new(Venue::new(&[("CF-A", Chain::Settles(3)), ("CF-B", Chain::Settles(2))]));
        let x = send(&v, "cf_ok", &[leg("CF-A", dec!(50)), leg("CF-B", dec!(9))]).await;
        assert_eq!(x.outcome, Outcome::Complete { fraction: Decimal::ONE });
        assert_eq!((v.holds("CF-A"), v.holds("CF-B")), (dec!(6), dec!(6)));
        assert!(v.sent.lock().unwrap().iter().all(|s| s.contains("Fok")), "every leg fill-or-kill: {:?}", v.sent.lock().unwrap());
        assert!(cooling("cf_ok").is_none());
    }

    #[tokio::test]
    async fn a_phantom_leg_is_not_counted_and_the_others_are_sold_back() {
        let v = Arc::new(Venue::new(&[("PH-A", Chain::Phantom)]));
        let x = send(&v, "cf_phantom", &[leg("PH-A", dec!(50)), leg("PH-B", dec!(9))]).await;
        // PH-B (thinner) went first and settled; PH-A matched but never reached the account.
        assert!(matches!(x.outcome, Outcome::Repaired { failed_leg: 0, ref naked, .. } if naked.is_empty()), "{:?}", x.outcome);
        assert_eq!(x.legs[0].bought, Decimal::ZERO, "a fill the account never showed is no fill");
        assert_eq!(x.legs[1].sold, dec!(6), "the leg that did settle is sold back");
        assert_eq!(v.holds("PH-B"), Decimal::ZERO);
        assert!(cooling("cf_phantom").is_some(), "the viper's baskets pause after a phantom");
    }

    #[tokio::test]
    async fn a_leg_whose_holding_cannot_be_read_is_not_sent() {
        let v = Arc::new(Venue::new(&[("UR-A", Chain::Unreadable)]));
        let x = send(&v, "cf_unread", &[leg("UR-A", dec!(50)), leg("UR-B", dec!(9))]).await;
        assert!(matches!(x.outcome, Outcome::Repaired { failed_leg: 0, .. }), "{:?}", x.outcome);
        assert!(!v.sent.lock().unwrap().iter().any(|s| s.contains("Buy UR-A")), "no order without a starting holding to confirm against");
        assert_eq!(v.holds("UR-B"), Decimal::ZERO, "the first leg is sold back");
    }

    #[tokio::test]
    async fn each_leg_is_signed_for_its_own_exchange() {
        let v = Arc::new(Venue::new(&[]));
        send(&v, "cf_nr", &[leg("NR-A", dec!(50)), leg("PL-B", dec!(9))]).await;
        let sent = v.sent.lock().unwrap().clone();
        assert!(sent.iter().any(|s| s.starts_with("Buy NR-A") && s.ends_with("neg_risk=true")), "{sent:?}");
        assert!(sent.iter().any(|s| s.starts_with("Buy PL-B") && s.ends_with("neg_risk=false")), "{sent:?}");
    }

    #[tokio::test]
    async fn dust_left_by_a_repair_sale_is_not_a_held_leg() {
        let v = Arc::new(Venue::new(&[("DU-B", Chain::Overfills(dec!(0.0684))), ("DU-A", Chain::Phantom)]));
        let x = send(&v, "cf_dust", &[leg("DU-A", dec!(50)), leg("DU-B", dec!(9))]).await;
        assert!(matches!(x.outcome, Outcome::Repaired { ref naked, .. } if naked.is_empty()), "{:?}", x.outcome);
        assert_eq!(x.legs[1].sold, dec!(6.06), "sold to two decimals");
        assert_eq!(x.legs[1].held(), Decimal::ZERO, "0.0084 left is dust, not a leg");
        assert_eq!(v.sent.lock().unwrap().iter().filter(|s| s.starts_with("Sell")).count(), 1, "no sale of the dust");
    }

    #[cfg(feature = "intl_clob")]
    #[tokio::test]
    async fn a_sale_that_matched_nothing_is_tried_again() {
        let v = Arc::new(Venue::new(&[("SM-A", Chain::Phantom)]));
        *v.sell_misses.lock().unwrap() = 1;
        let x = send(&v, "cf_sellmiss", &[leg("SM-A", dec!(50)), leg("SM-B", dec!(9))]).await;
        assert_eq!(x.legs[1].sold, dec!(6), "the second try sells the leg");
        assert_eq!(v.holds("SM-B"), Decimal::ZERO);
    }
}
