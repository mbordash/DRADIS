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

//! [B183] Orders whose answer was lost.
//!
//! An order POST that times out, or is answered with a server error or an
//! unreadable body, may still have placed the order. The venue is asked at once
//! (inside its own `place_order`); when it cannot say, the error it returns
//! carries [`UnknownOutcome`] and the trade loop puts a [`Hold`] on that viper
//! and market here. Until the hold is settled the viper buys nothing more on
//! that market. Before this the loop logged "order failed" and the viper, which
//! saw itself flat, could buy the same contracts again on the next tick.
//!
//! A hold is settled by the venue, never by the clock alone: the order is found
//! and booked, or it ended with nothing filled, or it is still not listed after
//! [`RELEASE_AFTER_SECS`] and the account holds none of the leg.
//!
//! The holds are in memory; [`journal`](super::journal) has every order on
//! disk, so a restart holds the unsettled ones again.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;

use crate::state::OrderParams;
use crate::venues::core::{Execution, Fill, MarketId, OrderIntent, Side};

/// An order not listed by the venue is taken as never placed only this long
/// after it was sent: the venue's list lags its book, and a request the client
/// gave up on can still land.
pub const RELEASE_AFTER_SECS: u64 = 60;
/// Seconds between two questions to the venue about one held order.
pub const RECHECK_SECS: u64 = 10;
/// A hold nobody has asked about for this long is dropped: its market is gone.
const FORGET_AFTER_SECS: u64 = 48 * 3600;

/// Attached (as `anyhow` context) to the error of an order whose fate the venue
/// could not state.
#[derive(Debug, Clone)]
pub struct UnknownOutcome {
    /// What the venue lists the order under, where it takes one (Kalshi's
    /// client order id); empty elsewhere.
    pub reference: String,
    pub sent_at: DateTime<Utc>,
    /// The leg the lost order was for: of a pair, either one.
    pub leg: MarketId,
}

impl std::fmt::Display for UnknownOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the answer was lost and the venue does not yet say whether the order was placed")
    }
}

/// What the venue says about an order whose answer was lost.
#[derive(Debug, Clone)]
pub enum Seen {
    /// It was placed: what it has filled so far, zero for one that rests.
    Placed(Fill),
    /// It was placed and is over, with nothing filled.
    EndedUnfilled,
    /// Not listed, or listed without saying what became of it.
    NotYet,
}

/// What to do with a hold after asking the venue.
#[derive(Debug)]
pub enum Verdict {
    Book(Fill),
    Release,
    Wait,
}

/// `held` is what the account holds of the leg, `None` when it could not be
/// read; `baseline` what it held before the order.
pub fn verdict(seen: Seen, held: Option<Decimal>, baseline: Decimal, age: Duration) -> Verdict {
    match seen {
        Seen::Placed(f) => Verdict::Book(f),
        Seen::EndedUnfilled => Verdict::Release,
        Seen::NotYet if age >= Duration::from_secs(RELEASE_AFTER_SECS) && held.is_some_and(|h| h <= baseline) => Verdict::Release,
        Seen::NotYet => Verdict::Wait,
    }
}

/// One buy whose outcome is not known.
#[derive(Debug, Clone)]
pub struct Hold {
    pub params: OrderParams,
    pub reference: String,
    pub sent_at: DateTime<Utc>,
    pub since: Instant,
    /// One leg of a pair: never booked from here, since its partner is not.
    pub pair: bool,
    /// What the account held of the leg before the order.
    pub baseline: Decimal,
    checked: Instant,
    /// This engine has canceled what was left of it.
    canceled: bool,
    /// The account sweep had filed its contracts when it was found.
    swept: bool,
    /// Read back after a restart. What it bought may have been booked, and even
    /// closed, before: only what the account still shows is taken from it.
    restored: bool,
    /// Other unsettled orders of the viper on this market, held next in turn
    /// (both legs of a pair a restart cut short).
    then: Vec<Hold>,
}

type Key = (String, String, String);

fn holds() -> &'static Mutex<HashMap<Key, Hold>> {
    static H: OnceLock<Mutex<HashMap<Key, Hold>>> = OnceLock::new();
    H.get_or_init(Default::default)
}

/// A market's two legs share one hold where the venue names them
/// `{ticker}#yes` / `{ticker}#no`; Polymarket International's token ids carry
/// no market, so there a hold covers the one token.
fn key(squadron: &str, strategy: &str, token: &MarketId) -> Key {
    (squadron.to_string(), strategy.to_string(), market_key(token).to_string())
}

pub(crate) fn market_key(token: &MarketId) -> &str {
    token.as_str().split('#').next().unwrap_or_default()
}

/// Hold `strategy`'s buys on this market until the order is accounted for.
pub fn hold(squadron: &str, strategy: &str, params: &OrderParams, unknown: &UnknownOutcome, pair: bool, baseline: Decimal) {
    let now = Instant::now();
    let mut m = holds().lock().unwrap_or_else(|p| p.into_inner());
    m.retain(|_, h| h.checked.elapsed() < Duration::from_secs(FORGET_AFTER_SECS));
    let k = key(squadron, strategy, &params.token_id);
    // The same order reported twice is one hold; another order waits its turn.
    let mut then = Vec::new();
    if let Some(mut old) = m.remove(&k) {
        then.append(&mut old.then);
        let same = old.params.token_id == params.token_id && old.reference == unknown.reference
            && (!old.reference.is_empty() || (old.sent_at - unknown.sent_at).num_seconds().abs() < 5);
        if !same { then.insert(0, old); }
    }
    m.insert(k, Hold {
        params: params.clone(), reference: unknown.reference.clone(), sent_at: unknown.sent_at,
        since: now, pair, baseline, checked: now, canceled: false, swept: false, restored: false, then,
    });
}

/// [`hold`] for an order a previous run left unsettled. Asked about on the
/// first buy, and aged from when it was sent.
pub(crate) fn hold_again(squadron: &str, strategy: &str, params: &OrderParams, unknown: &UnknownOutcome, pair: bool, baseline: Decimal) {
    hold(squadron, strategy, params, unknown, pair, baseline);
    let sent = (Utc::now() - unknown.sent_at).to_std().unwrap_or_default();
    mark(squadron, strategy, &params.token_id, |h| {
        h.restored = true;
        // `None`: the host itself started later than that.
        h.since = h.since.checked_sub(sent).unwrap_or(h.since);
        h.checked = h.checked.checked_sub(Duration::from_secs(RECHECK_SECS)).unwrap_or(h.checked);
    });
}

pub(crate) fn is_held(squadron: &str, strategy: &str, token: &MarketId) -> bool {
    holds().lock().unwrap_or_else(|p| p.into_inner()).contains_key(&key(squadron, strategy, token))
}

/// Is an order for exactly this leg, from before a restart, unsettled?
pub(crate) fn restored_leg(squadron: &str, strategy: &str, leg: &MarketId) -> bool {
    holds().lock().unwrap_or_else(|p| p.into_inner()).get(&key(squadron, strategy, leg))
        .is_some_and(|h| std::iter::once(h).chain(&h.then).any(|h| h.restored && &h.params.token_id == leg))
}

/// After a release: clear, unless another order waits its turn.
fn after_release(squadron: &str, strategy: &str, token: &MarketId) -> Settled {
    if is_held(squadron, strategy, token) { Settled::Waiting } else { Settled::Clear }
}

#[cfg(test)]
pub(crate) fn held_order(squadron: &str, strategy: &str, token: &MarketId) -> Option<Hold> {
    holds().lock().unwrap_or_else(|p| p.into_inner()).get(&key(squadron, strategy, token)).cloned()
}

/// Hold the leg of a pair whose answer was lost.
pub fn hold_pair_leg(squadron: &str, strategy: &str, legs: [&OrderParams; 2], unknown: &UnknownOutcome) {
    let leg = if legs[1].token_id == unknown.leg { legs[1] } else { legs[0] };
    hold(squadron, strategy, leg, unknown, true, Decimal::ZERO);
}

/// Hold a buy the lifecycle sent itself (a re-hedge).
pub fn hold_repair(squadron: &str, strategy: &str, intent: &OrderIntent, market_name: &str, unknown: &UnknownOutcome) {
    let params = OrderParams {
        token_id: intent.market.clone(), price: intent.price, shares: intent.quantity, fee_bps: intent.fee_bps, is_neg_risk: intent.is_neg_risk,
        market_name: market_name.to_string(), condition_id: String::new(), order_type: intent.tif, post_only: intent.post_only, ghost_mode: false,
    };
    hold(squadron, strategy, &params, unknown, true, Decimal::ZERO);
}

/// Is a buy held here, and is it time to ask the venue again?
pub enum Gate {
    Clear,
    Waiting,
    /// Ask now. The next question waits [`RECHECK_SECS`] from this one.
    Ask(Box<Hold>),
}

pub fn gate(squadron: &str, strategy: &str, token: &MarketId) -> Gate {
    let mut m = holds().lock().unwrap_or_else(|p| p.into_inner());
    match m.get_mut(&key(squadron, strategy, token)) {
        None => Gate::Clear,
        Some(h) if h.checked.elapsed() < Duration::from_secs(RECHECK_SECS) => Gate::Waiting,
        Some(h) => {
            h.checked = Instant::now();
            Gate::Ask(Box::new(h.clone()))
        }
    }
}

pub fn release(squadron: &str, strategy: &str, token: &MarketId) {
    let gone = {
        let mut m = holds().lock().unwrap_or_else(|p| p.into_inner());
        let k = key(squadron, strategy, token);
        let gone = m.remove(&k);
        if let Some(mut h) = gone.clone().filter(|h| !h.then.is_empty()) {
            let mut next = h.then.remove(0);
            next.then = h.then;
            m.insert(k, next);
        }
        gone
    };
    if let Some(h) = gone { crate::venues::journal::settled(squadron, strategy, &h.params.token_id, h.sent_at); }
}

/// Where a viper's buy on a market stands.
#[derive(Debug)]
pub enum Settled {
    /// Nothing is outstanding: the buy may go.
    Clear,
    /// An earlier order is not accounted for: the buy is refused.
    Waiting,
    /// The earlier order was found. It is booked with its own parameters, in
    /// place of the buy that was about to go.
    Late(Box<(OrderParams, Fill)>),
}

/// How long one read of the venue may take here: it runs inside the tick.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// What the account holds of the market: both legs where one market names
/// them (`leg_only`: just this one), else the one token. `None` when it could
/// not be read.
async fn held_on<V: Execution + ?Sized>(venue: &V, token: &MarketId, leg_only: bool) -> Option<Decimal> {
    let read = async {
        match token.as_str().split_once('#') {
            Some((market, _)) => Ok(venue.positions().await?.iter()
                .filter(|p| if leg_only { &p.market == token } else { p.market.as_str().split('#').next() == Some(market) }).map(|p| p.shares.abs()).sum()),
            None => venue.token_balance(token).await,
        }
    };
    let read: Result<anyhow::Result<Decimal>, _> = tokio::time::timeout(READ_TIMEOUT, read).await;
    read.ok()?.ok()
}

/// Before a buy: settle what is outstanding on this viper's market. `adopted`
/// says whether an open row already claims a token (the account sweep may have
/// filed the order's contracts first, and booking them again would count them
/// twice); it is asked only when the order is found filled.
pub async fn settle<V, F, Fut>(venue: &V, squadron: &str, strategy: &str, token: &MarketId, adopted: F) -> Settled
where
    V: Execution + ?Sized,
    F: FnOnce(MarketId) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    settle_as(venue, squadron, strategy, token, adopted, true).await
}

/// Ask the venue about a held order: what it says, and whether it answered.
async fn ask<V: Execution + ?Sized>(venue: &V, strategy: &str, h: &Hold) -> (Seen, bool) {
    let leg = &h.params.token_id;
    let intent = OrderIntent {
        market: leg.clone(), side: Side::Buy, quantity: h.params.shares, price: h.params.price, tif: h.params.order_type,
        post_only: h.params.post_only, expiration_secs: 0, is_neg_risk: h.params.is_neg_risk, fee_bps: h.params.fee_bps,
    };
    match tokio::time::timeout(READ_TIMEOUT, venue.find_lost_order(&intent, &h.reference, h.sent_at)).await {
        Ok(Ok(s)) => (s, true),
        Ok(Err(e)) => { tracing::warn!("[{strategy}] lost order on {leg}: not settled by the venue ({e:#})"); (Seen::NotYet, false) }
        Err(_) => { tracing::warn!("[{strategy}] lost order on {leg}: the lookup timed out"); (Seen::NotYet, false) }
    }
}

/// Cancel a lost order nothing tracks. Whether the venue confirmed it.
async fn cancel_lost<V: Execution + ?Sized>(venue: &V, strategy: &str, id: &crate::venues::core::OrderId) -> bool {
    match tokio::time::timeout(READ_TIMEOUT, venue.cancel(id.clone())).await {
        Ok(Ok(())) => { tracing::warn!("[{strategy}] lost order {id} canceled: nothing tracks it"); true }
        Ok(Err(e)) => { tracing::debug!("[{strategy}] lost order {id}: cancel answered {e:#}"); false }
        Err(_) => { tracing::warn!("[{strategy}] lost order {id}: cancel timed out"); false }
    }
}

fn may_rest(h: &Hold, f: &Fill) -> bool {
    use crate::venues::core::TimeInForce::{Gtc, Gtd};
    f.filled < h.params.shares && !f.order_id.0.is_empty() && matches!(h.params.order_type, Gtc | Gtd)
}

/// `can_book`: whether the caller books a [`Settled::Late`]. One that cannot
/// leaves a found order held for the caller that can.
async fn settle_as<V, F, Fut>(venue: &V, squadron: &str, strategy: &str, token: &MarketId, adopted: F, can_book: bool) -> Settled
where
    V: Execution + ?Sized,
    F: FnOnce(MarketId) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let h = match gate(squadron, strategy, token) {
        Gate::Clear => return Settled::Clear,
        Gate::Waiting => return Settled::Waiting,
        Gate::Ask(h) => h,
    };
    let leg = h.params.token_id.clone();
    let age = h.since.elapsed();
    let old = age >= Duration::from_secs(RELEASE_AFTER_SECS);
    // Together, so a slow venue costs the tick one timeout and not two.
    let ((seen, answered), held) = tokio::join!(ask(venue, strategy, &h), async { if old { held_on(venue, &leg, h.restored).await } else { None } });
    // The pace runs from the answer: a slow venue must not be asked every tick,
    // since exits wait behind the question.
    restamp(squadron, strategy, token);
    // A lookup that failed is not an order that is not listed.
    let empty = held.is_some_and(|x| x <= h.baseline);
    match verdict(seen, if answered { held } else { None }, h.baseline, age) {
        Verdict::Wait => Settled::Waiting,
        Verdict::Release => {
            tracing::info!("[{strategy}] lost order on {leg}: not placed, or ended unfilled — buys resume");
            release(squadron, strategy, token);
            after_release(squadron, strategy, token)
        }
        // Filed by the sweep (or one leg of a pair), and gone from the account
        // since. A fill the sweep never filed is still booked below: on a venue
        // that nets, the account can be empty because another viper's opposite
        // leg took it, and its cost belongs on this viper's record.
        Verdict::Book(f) if f.filled > Decimal::ZERO && empty && (h.swept || h.pair || h.restored) => {
            tracing::warn!("[{strategy}] lost order {} on {leg} had filled {} and the account no longer holds it — not booked to the viper, buys resume", f.order_id, f.filled);
            release(squadron, strategy, token);
            after_release(squadron, strategy, token)
        }
        // Unread, the account cannot say whether it was booked and closed before.
        Verdict::Book(f) if f.filled > Decimal::ZERO && h.restored && held.is_none() => Settled::Waiting,
        Verdict::Book(f) if can_book && !h.pair && ((f.filled <= Decimal::ZERO && !h.restored) || !adopted(leg.clone()).await) => {
            tracing::warn!("[{strategy}] lost order on {leg} found as order {} ({} filled) — booked now", f.order_id, f.filled);
            release(squadron, strategy, token);
            let f = match held.filter(|x| h.restored && *x < f.filled) {
                Some(x) => Fill { fee: f.fee * x / f.filled, filled: x, ..f },
                None => f,
            };
            Settled::Late(Box::new((h.params, f)))
        }
        // One leg of a pair, contracts the account sweep already filed, or a
        // caller that cannot book it.
        Verdict::Book(f) => {
            if can_book && !h.pair { mark(squadron, strategy, token, |h| h.swept = true); }
            if h.pair && may_rest(&h, &f) && cancel_lost(venue, strategy, &f.order_id).await {
                mark(squadron, strategy, token, |h| h.canceled = true);
            }
            Settled::Waiting
        }
    }
}

/// Where the missing partner of a naked leg stands.
#[derive(Debug)]
pub enum Partner {
    /// No order for it is outstanding: the leg may be repaired.
    Missing,
    /// An order for it is not accounted for: neither buy it again nor sell the
    /// leg it may complete.
    Wait,
    /// The lost order had bought this much of it. `restored`: a run before this
    /// one sent it, and may have booked it.
    Filled { fill: Fill, restored: bool },
}

/// A naked leg waits at most this long for its partner's lost order. Past it,
/// a partial fill is taken as final and an unanswered lookup no longer blocks
/// the repair, which goes by what the account holds.
const REPAIR_WAIT_MAX_SECS: u64 = 300;

/// Is there a lost order for exactly this leg? One waiting its turn behind
/// another is moved to the front, so it is the one asked about.
fn lost_leg(squadron: &str, strategy: &str, leg: &MarketId) -> Option<Hold> {
    let mut m = holds().lock().unwrap_or_else(|p| p.into_inner());
    let first = m.get_mut(&key(squadron, strategy, leg))?;
    if &first.params.token_id != leg {
        let i = first.then.iter().position(|h| &h.params.token_id == leg)?;
        let mut wanted = first.then.remove(i);
        let mut rest = std::mem::take(&mut first.then);
        std::mem::swap(first, &mut wanted);
        rest.insert(0, wanted);
        first.then = rest;
    }
    Some(first.clone())
}

/// Before a naked leg is repaired: what became of a lost order for its partner.
/// Not paced here: the lifecycle asks on its own, slower beat.
pub async fn partner<V: Execution + ?Sized>(venue: &V, squadron: &str, strategy: &str, leg: &MarketId) -> Partner {
    let Some(h) = lost_leg(squadron, strategy, leg) else { return Partner::Missing };
    let (seen, answered) = ask(venue, strategy, &h).await;
    let age = h.since.elapsed();
    match seen {
        Seen::Placed(f) => {
            if may_rest(&h, &f) && !h.canceled && age < Duration::from_secs(REPAIR_WAIT_MAX_SECS) {
                if cancel_lost(venue, strategy, &f.order_id).await { mark(squadron, strategy, leg, |h| h.canceled = true); }
                return Partner::Wait;
            }
            if f.filled <= Decimal::ZERO { return Partner::Wait; }
            release(squadron, strategy, leg);
            Partner::Filled { fill: f, restored: h.restored }
        }
        Seen::EndedUnfilled => { release(squadron, strategy, leg); Partner::Missing }
        Seen::NotYet if answered && age >= Duration::from_secs(RELEASE_AFTER_SECS) => { release(squadron, strategy, leg); Partner::Missing }
        Seen::NotYet if age >= Duration::from_secs(REPAIR_WAIT_MAX_SECS) => {
            tracing::warn!("[{strategy}] lost order on {leg}: no answer in {REPAIR_WAIT_MAX_SECS} s — its naked partner is repaired from the account's holdings");
            release(squadron, strategy, leg);
            Partner::Missing
        }
        Seen::NotYet => Partner::Wait,
    }
}

fn restamp(squadron: &str, strategy: &str, token: &MarketId) {
    if let Some(h) = holds().lock().unwrap_or_else(|p| p.into_inner()).get_mut(&key(squadron, strategy, token)) { h.checked = Instant::now(); }
}

fn mark(squadron: &str, strategy: &str, token: &MarketId, set: impl FnOnce(&mut Hold)) {
    if let Some(h) = holds().lock().unwrap_or_else(|p| p.into_inner()).get_mut(&key(squadron, strategy, token)) { set(h); }
}

/// [`settle`] for a caller that cannot book a found order (a pair entry, and
/// every buy on Polymarket International): the hold stays until a caller that
/// can books it, or the account shows it gone. Never [`Settled::Late`].
pub async fn gate_pair<V: Execution + ?Sized>(venue: &V, squadron: &str, strategy: &str, token: &MarketId) -> Settled {
    settle_as(venue, squadron, strategy, token, |_| async { true }, false).await
}

/// The line the viper's card shows while a buy is held.
pub fn reason() -> String {
    "an earlier order on this market got no answer: waiting for the venue to say whether it was placed".to_string()
}

fn lost_sells() -> &'static Mutex<HashMap<Key, Instant>> {
    static S: OnceLock<Mutex<HashMap<Key, Instant>>> = OnceLock::new();
    S.get_or_init(Default::default)
}

/// A sell's answer was lost. Exits are never held; this only stops a retry
/// from selling blind when the account cannot be read either.
pub fn note_lost_sell(squadron: &str, strategy: &str, token: &MarketId) {
    let mut m = lost_sells().lock().unwrap_or_else(|p| p.into_inner());
    m.retain(|_, at| at.elapsed() < Duration::from_secs(RELEASE_AFTER_SECS));
    m.insert((squadron.to_string(), strategy.to_string(), token.as_str().to_string()), Instant::now());
}

pub fn sell_answer_lost_recently(squadron: &str, strategy: &str, token: &MarketId) -> bool {
    lost_sells().lock().unwrap_or_else(|p| p.into_inner())
        .get(&(squadron.to_string(), strategy.to_string(), token.as_str().to_string()))
        .is_some_and(|at| at.elapsed() < Duration::from_secs(RELEASE_AFTER_SECS))
}

/// Attach [`UnknownOutcome`] to an order's error.
pub fn unknown(e: anyhow::Error, leg: &MarketId, reference: &str, sent_at: DateTime<Utc>) -> anyhow::Error {
    e.context(UnknownOutcome { reference: reference.to_string(), sent_at, leg: leg.clone() })
}

/// The [`UnknownOutcome`] of a failed order, for either side.
pub fn outcome_of(e: &anyhow::Error) -> Option<&UnknownOutcome> {
    e.downcast_ref::<UnknownOutcome>()
}

/// Record a lost answer for `side`: a buy is held, a sell noted. Returns
/// whether the answer was lost.
pub fn record(e: &anyhow::Error, squadron: &str, strategy: &str, params: &OrderParams, side: Side) -> bool {
    let Some(u) = outcome_of(e) else { return false };
    match side {
        Side::Buy => hold(squadron, strategy, params, u, false, Decimal::ZERO),
        Side::Sell => note_lost_sell(squadron, strategy, &params.token_id),
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::{OrderId, TimeInForce};
    use rust_decimal_macros::dec;

    fn params(token: &str) -> OrderParams {
        OrderParams {
            token_id: MarketId::new(token), price: dec!(0.98), shares: dec!(20), fee_bps: 0, is_neg_risk: false,
            market_name: "m".into(), condition_id: String::new(), order_type: TimeInForce::Fak, post_only: false, ghost_mode: false,
        }
    }
    fn fill() -> Fill {
        Fill { order_id: OrderId("o1".into()), market: MarketId::new("T#yes"), filled: dec!(20), price: dec!(0.98), fee: Decimal::ZERO }
    }
    const LATE: Duration = Duration::from_secs(RELEASE_AFTER_SECS);

    #[test]
    fn only_the_venue_settles_a_hold() {
        assert!(matches!(verdict(Seen::Placed(fill()), None, Decimal::ZERO, Duration::ZERO), Verdict::Book(_)));
        assert!(matches!(verdict(Seen::EndedUnfilled, None, Decimal::ZERO, Duration::ZERO), Verdict::Release));
        assert!(matches!(verdict(Seen::NotYet, Some(Decimal::ZERO), Decimal::ZERO, Duration::from_secs(59)), Verdict::Wait), "the list lags the book");
        assert!(matches!(verdict(Seen::NotYet, Some(Decimal::ZERO), Decimal::ZERO, LATE), Verdict::Release));
        assert!(matches!(verdict(Seen::NotYet, None, Decimal::ZERO, LATE * 100), Verdict::Wait), "an unread account proves nothing");
        assert!(matches!(verdict(Seen::NotYet, Some(dec!(20)), Decimal::ZERO, LATE * 100), Verdict::Wait), "the account holds the leg: it traded");
        assert!(matches!(verdict(Seen::NotYet, Some(dec!(3)), dec!(3), LATE), Verdict::Release), "what was held before does not count");
    }

    #[test]
    fn a_hold_covers_both_legs_for_that_viper_alone() {
        let (sq, yes, no) = ("unk-sq", MarketId::new("UNK-1#yes"), MarketId::new("UNK-1#no"));
        let e = unknown(anyhow::anyhow!("timed out"), &yes, "cid", Utc::now());
        assert!(record(&e, sq, "Sniper", &params("UNK-1#yes"), Side::Buy));
        assert!(matches!(gate(sq, "Sniper", &yes), Gate::Waiting), "not asked again within the pace");
        assert!(matches!(gate(sq, "Sniper", &no), Gate::Waiting));
        assert!(matches!(gate(sq, "Anchor", &yes), Gate::Clear));
        assert!(matches!(gate("other-sq", "Sniper", &yes), Gate::Clear));
        assert!(matches!(gate(sq, "Sniper", &MarketId::new("UNK-2#yes")), Gate::Clear));
        release(sq, "Sniper", &no);
        assert!(matches!(gate(sq, "Sniper", &yes), Gate::Clear));
    }

    #[test]
    fn a_refusal_holds_nothing_and_a_lost_sell_never_blocks_a_buy() {
        let (sq, t) = ("unk-sell-sq", MarketId::new("UNK-3#yes"));
        assert!(!record(&anyhow::anyhow!("400 bad price"), sq, "S", &params("UNK-3#yes"), Side::Buy));
        assert!(matches!(gate(sq, "S", &t), Gate::Clear));
        assert!(!sell_answer_lost_recently(sq, "S", &t));
        let e = unknown(anyhow::anyhow!("503"), &t, "", Utc::now()).context("wrapped");
        assert!(record(&e, sq, "S", &params("UNK-3#yes"), Side::Sell), "seen through context");
        assert!(sell_answer_lost_recently(sq, "S", &t));
        assert!(matches!(gate(sq, "S", &t), Gate::Clear));
    }

    /// A venue that says `seen` of the lost order and holds `held` contracts.
    struct Fake { seen: Option<Seen>, held: Decimal, canceled: Mutex<u32>, leg: &'static str }
    #[async_trait::async_trait]
    impl Execution for Fake {
        async fn place_order(&self, _: OrderIntent) -> anyhow::Result<Fill> { unreachable!("settling never places an order") }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!("settling never places an order") }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { *self.canceled.lock().unwrap() += 1; Ok(()) }
        async fn collateral(&self) -> anyhow::Result<Decimal> { Ok(Decimal::ZERO) }
        async fn positions(&self) -> anyhow::Result<Vec<crate::venues::core::Position>> {
            Ok(vec![crate::venues::core::Position { market: MarketId::new(self.leg), shares: self.held, avg_price: Decimal::ZERO }])
        }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { Ok(None) }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<crate::venues::core::MarketFacts>> { Ok(None) }
        async fn find_lost_order(&self, _: &OrderIntent, _: &str, _: DateTime<Utc>) -> anyhow::Result<Seen> { self.seen.clone().ok_or_else(|| anyhow::anyhow!("unreadable")) }
    }

    /// Settle a hold `age` seconds old that is due a question.
    async fn run(sq: &str, seen: Seen, held: Decimal, age: u64, pair: bool, adopted: bool, tif: TimeInForce) -> (Settled, u32, bool) {
        let (t, v) = (MarketId::new("SET#yes"), Fake { seen: Some(seen), held, canceled: Mutex::new(0), leg: "SET#no" });
        let mut p = params("SET#yes");
        p.order_type = tif;
        hold(sq, "S", &p, &UnknownOutcome { reference: "c".into(), sent_at: Utc::now(), leg: t.clone() }, pair, Decimal::ZERO);
        {
            let mut m = holds().lock().unwrap();
            let h = m.get_mut(&key(sq, "S", &t)).unwrap();
            h.since = Instant::now() - Duration::from_secs(age);
            h.checked = Instant::now() - Duration::from_secs(RECHECK_SECS);
        }
        let out = settle(&v, sq, "S", &t, |_| async move { adopted }).await;
        let still = holds().lock().unwrap().contains_key(&key(sq, "S", &t));
        let n = *v.canceled.lock().unwrap();
        (out, n, still)
    }

    #[tokio::test]
    async fn a_found_order_is_booked_once_unless_the_sweep_has_it() {
        let placed = || Seen::Placed(fill());
        let (s, _, still) = run("set-1", placed(), dec!(20), 6, false, false, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Late(b) if b.1.filled == dec!(20)) && !still);
        let (s, _, still) = run("set-2", placed(), dec!(20), 90, false, true, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Waiting) && still, "adopted already: not booked twice, not bought again");
        let (s, _, still) = run("set-3", placed(), Decimal::ZERO, 90, false, true, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Waiting) && still, "first seen: noted as the sweep's");
        let v = Fake { seen: Some(placed()), held: Decimal::ZERO, canceled: Mutex::new(0), leg: "SET#no" };
        let t = MarketId::new("SET#yes");
        holds().lock().unwrap().get_mut(&key("set-3", "S", &t)).unwrap().checked = Instant::now() - Duration::from_secs(RECHECK_SECS);
        assert!(matches!(settle(&v, "set-3", "S", &t, |_| async { false }).await, Settled::Clear), "filed by the sweep and gone since: not booked again");
        let (s, _, still) = run("set-12", placed(), Decimal::ZERO, 90, false, false, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Late(_)) && !still, "netted before anything filed it: its cost is still this viper's");
    }

    #[tokio::test]
    async fn an_order_never_listed_is_released_only_when_nothing_is_held() {
        let (s, _, still) = run("set-4", Seen::NotYet, Decimal::ZERO, 30, false, false, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Waiting) && still);
        let (s, _, still) = run("set-5", Seen::NotYet, dec!(20), 90, false, false, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Waiting) && still, "either leg of the market held keeps it");
        let (s, _, still) = run("set-6", Seen::NotYet, Decimal::ZERO, 90, false, false, TimeInForce::Fak).await;
        assert!(matches!(s, Settled::Clear) && !still);
    }

    #[tokio::test]
    async fn a_lost_pair_leg_found_resting_is_canceled_never_booked() {
        let (s, canceled, still) = run("set-7", Seen::Placed(Fill { filled: Decimal::ZERO, ..fill() }), Decimal::ZERO, 6, true, false, TimeInForce::Gtc).await;
        assert!(matches!(s, Settled::Waiting) && still);
        assert_eq!(canceled, 1);
    }

    fn aged(sq: &str, leg: &str, age: u64, tif: TimeInForce) -> MarketId {
        let t = MarketId::new(leg);
        let mut p = params(leg);
        p.order_type = tif;
        hold(sq, "S", &p, &UnknownOutcome { reference: "c".into(), sent_at: Utc::now(), leg: t.clone() }, tif == TimeInForce::Fok, Decimal::ZERO);
        let mut m = holds().lock().unwrap();
        let h = m.get_mut(&key(sq, "S", &t)).unwrap();
        h.since = Instant::now() - Duration::from_secs(age);
        h.checked = Instant::now() - Duration::from_secs(RECHECK_SECS);
        t
    }

    #[tokio::test]
    async fn a_failed_lookup_never_releases_and_is_paced_from_the_answer() {
        let v = Fake { seen: None, held: Decimal::ZERO, canceled: Mutex::new(0), leg: "SET#no" };
        let t = aged("set-8", "SET#yes", 900, TimeInForce::Gtc);
        assert!(matches!(settle(&v, "set-8", "S", &t, |_| async { false }).await, Settled::Waiting));
        assert!(matches!(gate("set-8", "S", &t), Gate::Waiting), "still held, and not asked again at once");
    }

    #[tokio::test]
    async fn a_caller_that_cannot_book_leaves_the_order_to_one_that_can() {
        let resting = Fill { filled: Decimal::ZERO, ..fill() };
        let v = Fake { seen: Some(Seen::Placed(resting)), held: Decimal::ZERO, canceled: Mutex::new(0), leg: "SET#no" };
        let t = aged("set-9", "SET#yes", 90, TimeInForce::Gtc);
        assert!(matches!(gate_pair(&v, "set-9", "S", &t).await, Settled::Waiting));
        assert_eq!(*v.canceled.lock().unwrap(), 0, "not the pair's to cancel");
        aged("set-9", "SET#yes", 90, TimeInForce::Gtc);
        assert!(matches!(settle(&v, "set-9", "S", &t, |_| async { true }).await, Settled::Late(_)));
    }

    #[tokio::test]
    async fn a_naked_leg_waits_for_its_lost_partner() {
        let with = |seen| Fake { seen, held: Decimal::ZERO, canceled: Mutex::new(0), leg: "SET#no" };
        let leg = aged("set-10", "SET#no", 5, TimeInForce::Gtc);
        assert!(matches!(partner(&with(Some(Seen::NotYet)), "set-10", "S", &MarketId::new("SET#yes")).await, Partner::Missing), "another leg's order");
        assert!(matches!(partner(&with(Some(Seen::NotYet)), "set-10", "S", &leg).await, Partner::Wait));
        assert!(matches!(partner(&with(None), "set-10", "S", &leg).await, Partner::Wait));
        let resting = with(Some(Seen::Placed(Fill { filled: dec!(5), ..fill() })));
        assert!(matches!(partner(&resting, "set-10", "S", &leg).await, Partner::Wait), "canceled first, its fill read after");
        assert_eq!(*resting.canceled.lock().unwrap(), 1);
        assert!(matches!(partner(&resting, "set-10", "S", &leg).await, Partner::Filled { fill, restored: false } if fill.filled == dec!(5)));
        assert!(matches!(partner(&resting, "set-10", "S", &leg).await, Partner::Missing), "counted once");
        let leg = aged("set-11", "SET#no", 61, TimeInForce::Gtc);
        assert!(matches!(partner(&with(None), "set-11", "S", &leg).await, Partner::Wait), "a failed lookup is not an answer");
        assert!(matches!(partner(&with(Some(Seen::NotYet)), "set-11", "S", &leg).await, Partner::Missing));
        let leg = aged("set-13", "SET#no", REPAIR_WAIT_MAX_SECS, TimeInForce::Gtc);
        assert!(matches!(partner(&with(None), "set-13", "S", &leg).await, Partner::Missing), "never naked for good");
    }

    #[tokio::test]
    async fn an_order_from_before_a_restart_books_only_what_the_account_shows() {
        let again = |sq: &str| {
            let t = MarketId::new("SET#yes");
            hold_again(sq, "S", &params("SET#yes"), &UnknownOutcome { reference: "c".into(), sent_at: Utc::now() - chrono::Duration::seconds(90), leg: t.clone() }, false, Decimal::ZERO);
            t
        };
        let with = |held| Fake { seen: Some(Seen::Placed(fill())), held, canceled: Mutex::new(0), leg: "SET#yes" };
        let t = again("rst-1");
        assert!(matches!(settle(&with(Decimal::ZERO), "rst-1", "S", &t, |_| async { false }).await, Settled::Clear), "booked and closed before the restart");
        let t = again("rst-2");
        assert!(matches!(settle(&with(dec!(5)), "rst-2", "S", &t, |_| async { false }).await, Settled::Late(b) if b.1.filled == dec!(5)));
        let t = again("rst-3");
        assert!(matches!(settle(&with(dec!(20)), "rst-3", "S", &t, |_| async { true }).await, Settled::Waiting), "a row has it already");
        assert!(is_held("rst-3", "S", &t));
        let t = again("rst-4");
        let other = Fake { leg: "SET#no", ..with(dec!(20)) };
        assert!(matches!(settle(&other, "rst-4", "S", &t, |_| async { false }).await, Settled::Clear), "another viper's opposite leg is not this order's fill");
    }

    #[tokio::test]
    async fn a_lost_partner_queued_behind_another_order_is_still_found() {
        let v = Fake { seen: Some(Seen::NotYet), held: Decimal::ZERO, canceled: Mutex::new(0), leg: "SET#no" };
        let (yes, no) = (MarketId::new("SET#yes"), MarketId::new("SET#no"));
        for leg in [&no, &yes] {
            hold("queue-1", "S", &params(leg.as_str()), &UnknownOutcome { reference: leg.to_string(), sent_at: Utc::now(), leg: leg.clone() }, true, Decimal::ZERO);
        }
        assert_eq!(held_order("queue-1", "S", &no).unwrap().params.token_id, yes, "the partner waits its turn");
        assert!(matches!(partner(&v, "queue-1", "S", &no).await, Partner::Wait));
        release("queue-1", "S", &no);
        assert_eq!(held_order("queue-1", "S", &yes).expect("the other is kept").params.token_id, yes);
        release("queue-1", "S", &yes);
        assert!(!is_held("queue-1", "S", &yes));
    }
}
