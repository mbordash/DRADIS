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

//! [E132] Closing Sniper: in the last minutes of a squadron's 15-minute crypto
//! market, buy the side the market already calls a near-certainty and hold it
//! to settlement.
//!
//! The rule, in order:
//! 1. The favorite is the side with the higher bid (the higher real ask when
//!    neither side has a bid).
//! 2. Its bid must have held at or above `sniper_hold_floor` for
//!    `sniper_hold_secs` without a break, so a one-tick spike does not count.
//! 3. Only in the last `sniper_window_secs` before the close (the venue loop's
//!    own entry cutoff still stops entries in the final minute).
//! 4. Only while the favorite's ask is inside `sniper_min_ask`..=`sniper_max_ask`,
//!    and the ask shows enough contracts for the order.
//! 5. One position per market, inside the squadron's exposure cap; taker at the
//!    ask; no exit order: the position is held to settlement.
//!
//! The payoff is lopsided by construction: a win earns the few cents between
//! the ask and $1 less the taker fee, a loss costs the whole stake. The market
//! prices these favorites close to fairly, so this viper is shipped for what it
//! shows (a steady, explainable stream of decisions on a fresh install in ghost
//! mode), not for a promised edge. The defaults are conservative on purpose.
//!
//! Venue agnostic: it trades the squadron's ultra-short market wherever the
//! venue's loop flies one (Kalshi, Polymarket International) and idles with the
//! reason where none is listed (Polymarket US). It needs no oracle or strike,
//! only the market's own book and close time.

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use crate::orchestrator::strategy::{MarketRole, Strategy, StrategyContext};
use crate::state::{OrderParams, PositionKey, StrategySignal, StrategyStatus};
use crate::venues::core::TimeInForce;

pub const STRATEGY_NAME: &str = "SniperStrategy";
/// Taxonomy kind id (`viper_kind.id`), the Control Tower card's `statusKey`.
pub const KIND: &str = "sniper";

/// A book older than this is not traded against.
const MAX_SNAPSHOT_AGE_SECS: i64 = 10;
/// Evaluations further apart than this break a hold run: the bid was not being
/// watched, so it cannot be said to have held. Loose enough for a slow tick
/// (Kalshi's dashboard pass runs inline) not to cost a run; the loops tick every
/// 50 ms, so even the 30 s Polymarket International hold is watched hundreds of
/// times, not two or three.
const HOLD_GAP_SECS: i64 = 15;
/// The venue loops' default last-minute entry cutoff on a 15-minute market.
const ULTRA_ENTRY_CUTOFF_SECS: i64 = 60;
/// Runs not touched for this long are dropped (markets rotate every 15 minutes).
const RUN_PRUNE_SECS: i64 = 3600;

/// Which side the market favors on a tick, by the higher bid, else the higher
/// real ask (see [`favorite`]). Ties go to YES, which is as arbitrary as any
/// choice and only matters on a 50/50 book the hold floor rejects anyway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fav { Yes, No }

impl Fav {
    fn label(self) -> &'static str { match self { Fav::Yes => "yes", Fav::No => "no" } }
}

/// An ask that is really there: the loops fill an empty side with 1.00 and no
/// depth, which would otherwise read as the strongest favorite of all.
fn real_ask(ask: Decimal, depth: Decimal) -> Option<Decimal> {
    (ask > Decimal::ZERO && ask < Decimal::ONE && depth > Decimal::ZERO).then_some(ask)
}

/// A bid that is really there: an empty bid side reads 0.
fn real_bid(bid: Decimal) -> Option<Decimal> {
    (bid > Decimal::ZERO && bid < Decimal::ONE).then_some(bid)
}

/// The favorite: the side with the higher bid, or, with no bid on either side,
/// the higher ask that is really there; `None` with neither.
///
/// The bid decides first because it is what the hold run tracks, and because
/// late in a window the winning side's ask is often gone (nobody sells below
/// $1) while the losing side still offers at a cent or two. Choosing by asks
/// alone named the loser the favorite on those ticks, read its empty bid, and
/// restarted the run, so on Polymarket International's books the 120 s hold
/// was never reached (0 entries in the first ~35 demo windows, 2026-12-17).
pub fn favorite(yes_bid: Decimal, yes_ask: Decimal, yes_depth: Decimal,
                no_bid: Decimal, no_ask: Decimal, no_depth: Decimal) -> Option<Fav> {
    match (real_bid(yes_bid), real_bid(no_bid)) {
        (Some(y), Some(n)) if y != n => return Some(if y > n { Fav::Yes } else { Fav::No }),
        (Some(_), None) => return Some(Fav::Yes),
        (None, Some(_)) => return Some(Fav::No),
        _ => {}
    }
    match (real_ask(yes_ask, yes_depth), real_ask(no_ask, no_depth)) {
        (Some(y), Some(n)) => Some(if y >= n { Fav::Yes } else { Fav::No }),
        (Some(_), None) => Some(Fav::Yes),
        (None, Some(_)) => Some(Fav::No),
        (None, None) => None,
    }
}

/// A run of evaluations during which one side's bid stayed at or above the
/// floor: when it began, and when it was last seen.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Run { side: Fav, since: DateTime<Utc>, last: DateTime<Utc> }

fn runs() -> &'static Mutex<HashMap<String, Run>> {
    static R: OnceLock<Mutex<HashMap<String, Run>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Per squadron and market: two squadrons on one market (or one squadron on
/// consecutive markets) never share a run.
fn run_key(squadron: &str, market_yes_token: &str) -> String {
    format!("{squadron}|{market_yes_token}")
}

/// Record this tick's observation and return how long the favorite's bid has
/// held above the floor (0 when it does not hold now). A side change, a bid
/// under the floor, or a gap in evaluations longer than `HOLD_GAP_SECS` starts
/// the run again.
fn observe(key: &str, side: Fav, bid_holds: bool, now: DateTime<Utc>) -> i64 {
    let mut m = runs().lock().unwrap_or_else(|p| p.into_inner());
    if m.len() > 256 {
        m.retain(|_, r| (now - r.last).num_seconds() <= RUN_PRUNE_SECS);
    }
    if !bid_holds {
        m.remove(key);
        return 0;
    }
    let r = m.entry(key.to_string()).or_insert(Run { side, since: now, last: now });
    if r.side != side || (now - r.last).num_seconds() > HOLD_GAP_SECS {
        *r = Run { side, since: now, last: now };
    }
    r.last = now;
    (now - r.since).num_seconds().max(0)
}

/// The order size: whole contracts outside Polymarket International (Kalshi and
/// Polymarket US buy whole), and never below the venue's minimum.
pub fn order_shares(contracts: Decimal, whole: bool, min_shares: Decimal) -> Option<Decimal> {
    let s = if whole { contracts.floor() } else { contracts };
    (s > Decimal::ZERO && s >= min_shares).then_some(s)
}

/// Why the squadron has no 15-minute market to trade, in the operator's words.
fn no_market_reason() -> &'static str {
    if crate::venues::venue_name() == "us_retail" {
        "no 15-minute markets on this venue"
    } else if !crate::helpers::dynamic_config::ultra_short_market_enabled() {
        "the 15-minute market is off (Setup: Ultra-short Market)"
    } else {
        "waiting for this squadron's 15-minute market"
    }
}

pub struct SniperStrategy;

impl SniperStrategy {
    pub fn new() -> Self { Self }
}

impl Default for SniperStrategy {
    fn default() -> Self { Self::new() }
}

#[async_trait]
impl Strategy for SniperStrategy {
    async fn evaluate_entry(&self, full: &StrategyContext) -> Result<StrategySignal> {
        let dc = &full.dynamic_config;
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&full.crypto_filter, STRATEGY_NAME, r);
        if !dc.sniper_enabled {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }
        if full.sports.is_some() || full.market_class.as_deref().is_some_and(|c| c != "crypto") {
            idle("not a crypto market");
            return Ok(StrategySignal::NoSignal);
        }
        let Some(ctx) = full.view(MarketRole::UltraShort) else {
            idle(no_market_reason());
            return Ok(StrategySignal::NoSignal);
        };
        let (market, snap) = (&ctx.market, &ctx.snapshot);
        let now = Utc::now();
        // Standing lines (not refusals) go to the card's detail, so the refusal
        // ledger the advisor reads counts only what actually stopped a buy.
        let note = |d: String| {
            crate::helpers::viper_status::report_detail(&full.crypto_filter, STRATEGY_NAME, Some(d));
        };

        // One position per market, whichever side it was taken on; said first,
        // so the card reads "holding" while it holds rather than a band check.
        let exposure = {
            let pos = ctx.positions.lock().await;
            for tok in [&market.yes_token, &market.no_token] {
                if pos.get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, tok.clone()))
                    .is_some_and(|p| p.shares > Decimal::ZERO)
                {
                    note(format!("holding {} to settlement", market.market_name));
                    idle("holding this market to settlement");
                    return Ok(StrategySignal::NoSignal);
                }
            }
            pos.iter()
                .filter(|(k, _)| k.strategy == STRATEGY_NAME && k.squadron == ctx.squadron_id)
                .filter(|(_, p)| p.counts_toward_exposure(now))
                .map(|(_, p)| p.shares * p.avg_entry)
                .sum::<Decimal>()
        };

        let Some(close) = market.market_close_time else {
            idle("market has no close time");
            return Ok(StrategySignal::NoSignal);
        };
        let t = (close - now).num_seconds();

        // The run is tracked on every tick, inside the window or not, so a
        // favorite that settled early is ready the moment the window opens. A
        // quiet book (an old snapshot) does not break it: nothing has changed.
        let Some(side) = favorite(snap.yes_bid, snap.yes_ask, snap.yes_ask_depth, snap.no_bid, snap.no_ask, snap.no_ask_depth) else {
            idle("no clear favorite (no bid leads and no ask on either side)");
            return Ok(StrategySignal::NoSignal);
        };
        let (token, bid, ask, ask_depth, fee_bps) = match side {
            Fav::Yes => (market.yes_token.clone(), snap.yes_bid, snap.yes_ask, snap.yes_ask_depth, market.yes_fee_bps),
            Fav::No => (market.no_token.clone(), snap.no_bid, snap.no_ask, snap.no_ask_depth, market.no_fee_bps),
        };
        let key = run_key(&ctx.squadron_id, market.yes_token.as_str());
        let held = observe(&key, side, bid > Decimal::ZERO && bid >= dc.sniper_hold_floor, now);

        if t <= 0 {
            idle("market closed");
            return Ok(StrategySignal::NoSignal);
        }
        if t > dc.sniper_window_secs {
            note(format!("watching {}: {}s to close, enters in the last {}s", market.market_name, t, dc.sniper_window_secs));
            idle(&format!("outside the last {}s", dc.sniper_window_secs));
            return Ok(StrategySignal::NoSignal);
        }
        if held < dc.sniper_hold_secs {
            if bid > Decimal::ZERO {
                idle(&format!("{} bid {} has held at or above {} for {}s of {}s",
                    side.label(), bid, dc.sniper_hold_floor, held, dc.sniper_hold_secs));
            } else {
                idle(&format!("{} has no bid yet (needs one at or above {} for {}s)",
                    side.label(), dc.sniper_hold_floor, dc.sniper_hold_secs));
            }
            return Ok(StrategySignal::NoSignal);
        }
        if ask < dc.sniper_min_ask || ask > dc.sniper_max_ask {
            idle(&format!("{} ask {} outside {}-{}", side.label(), ask, dc.sniper_min_ask, dc.sniper_max_ask));
            return Ok(StrategySignal::NoSignal);
        }
        if (now - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS {
            idle("order book is stale");
            return Ok(StrategySignal::NoSignal);
        }
        // The loop would drop the entry in these cases; say so here instead of
        // emitting a buy every tick that never goes out.
        let cutoff = dc.entry_cutoff_secs_or(ULTRA_ENTRY_CUTOFF_SECS);
        if t < cutoff {
            idle(&crate::helpers::viper_status::entry_cutoff_reason(cutoff));
            return Ok(StrategySignal::NoSignal);
        }
        if dc.squadron_held {
            idle(crate::helpers::viper_status::SQUADRON_HELD);
            return Ok(StrategySignal::NoSignal);
        }
        if crate::helpers::venue_status::paused() {
            idle(crate::helpers::venue_status::PAUSED_REASON);
            return Ok(StrategySignal::NoSignal);
        }

        let whole = crate::venues::venue_name() != "intl_clob";
        let Some(shares) = order_shares(dc.sniper_contracts, whole, crate::venues::min_order_shares()) else {
            idle(&format!("{} contracts is below this venue's minimum order of {}",
                dc.sniper_contracts, crate::venues::min_order_shares()));
            return Ok(StrategySignal::NoSignal);
        };
        if ask_depth < shares {
            idle(&format!("only {} contracts offered at {}, wants {}", ask_depth, ask, shares));
            return Ok(StrategySignal::NoSignal);
        }
        let cost = ask * shares;
        if exposure + cost > dc.sniper_max_exposure_usdc {
            crate::helpers::viper_status::report_buy_refused(&full.crypto_filter, STRATEGY_NAME, &format!(
                "exposure cap: ${:.2} open + ${:.2} for this order is over ${}", exposure, cost, dc.sniper_max_exposure_usdc));
            return Ok(StrategySignal::NoSignal);
        }
        if !dc.ghost_mode && crate::vipers::drawdown_limit_hit(full) {
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }

        let why = format!("{} favorite at {}, bid held at or above {} for {}s, {}s to close",
            side.label(), ask, dc.sniper_hold_floor, held, t);
        // Debug only: the dispatcher logs the fill, and the loop may still
        // drop the signal (its action cooldown), which would repeat this line.
        tracing::debug!("🎯 [Closing Sniper] {} {} @ ${} on {} — {}{}", side.label().to_uppercase(), shares, ask,
            market.market_name, why, if dc.ghost_mode { " (simulated)" } else { "" });
        crate::helpers::metrics::stash_entry_reason(STRATEGY_NAME, token.as_str(), &why);
        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id: token,
                price: ask,
                shares,
                fee_bps: fee_bps as u16,
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market.condition_id.clone(),
                order_type: TimeInForce::Fak,
                post_only: false,
                ghost_mode: dc.ghost_mode,
            },
            pair_params: None,
        })
    }

    /// Held to settlement: no exit order. At these prices a stop would mostly
    /// sell noise (a replay of the scripted sniper's paper stops cost more than
    /// they saved), and the venue settles the position.
    async fn evaluate_exit(&self, _ctx: &StrategyContext) -> Result<StrategySignal> {
        Ok(StrategySignal::NoSignal)
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { STRATEGY_NAME.to_string() }
    fn venue(&self) -> &'static str { "Ultra-short" }
    fn market_role(&self) -> MarketRole { MarketRole::UltraShort }
    fn max_exposure(&self) -> Decimal { crate::config::SNIPER_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Hold to settlement (whole stake at risk)" }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn at(s: i64) -> DateTime<Utc> { DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap() }

    #[test]
    fn with_no_bids_the_favorite_is_the_higher_ask_that_is_really_there() {
        // No bids: the asks decide.
        let z = Decimal::ZERO;
        assert_eq!(favorite(z, dec!(0.98), dec!(10), z, dec!(0.03), dec!(10)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(0.02), dec!(10), z, dec!(0.975), dec!(10)), Some(Fav::No));
        // An empty side reads 1.00 with no depth: not the favorite.
        assert_eq!(favorite(z, dec!(0.98), dec!(10), z, dec!(1), dec!(0)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(1), dec!(0), z, dec!(0.03), dec!(4)), Some(Fav::No));
        assert_eq!(favorite(z, dec!(1), dec!(0), z, dec!(1), dec!(0)), None);
    }

    #[test]
    fn the_favorite_with_no_ask_left_is_still_the_favorite() {
        // Late in a window: YES bid 0.998, nobody selling YES; NO offered at
        // 0.01 with no bid. The ask-only rule named NO and reset the run.
        let z = Decimal::ZERO;
        assert_eq!(favorite(dec!(0.998), dec!(1), z, z, dec!(0.01), dec!(50)), Some(Fav::Yes));
        assert_eq!(favorite(z, dec!(0.01), dec!(50), dec!(0.97), dec!(1), z), Some(Fav::No));
        // Both bids: the higher one; equal bids fall through to the asks.
        assert_eq!(favorite(dec!(0.02), dec!(0.98), dec!(5), dec!(0.96), dec!(0.97), dec!(5)), Some(Fav::No));
        assert_eq!(favorite(dec!(0.5), dec!(0.52), dec!(5), dec!(0.5), dec!(0.51), dec!(5)), Some(Fav::Yes));
    }

    #[test]
    fn a_run_counts_only_while_the_same_side_holds_without_a_gap() {
        let k = "sq|run-test-1";
        assert_eq!(observe(k, Fav::Yes, true, at(0)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(4)), 4);
        assert_eq!(observe(k, Fav::Yes, true, at(8)), 8);
        // A bid under the floor ends it.
        assert_eq!(observe(k, Fav::Yes, false, at(9)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(10)), 0);
        assert_eq!(observe(k, Fav::Yes, true, at(13)), 3);
        // The other side taking over starts again.
        assert_eq!(observe(k, Fav::No, true, at(14)), 0);
        assert_eq!(observe(k, Fav::No, true, at(18)), 4);
        // A slow tick does not; a real gap in evaluations does.
        assert_eq!(observe(k, Fav::No, true, at(30)), 16);
        assert_eq!(observe(k, Fav::No, true, at(50)), 0);
    }

    #[test]
    fn runs_are_per_squadron_and_market() {
        assert_eq!(observe("a|m-run-2", Fav::Yes, true, at(0)), 0);
        assert_eq!(observe("b|m-run-2", Fav::Yes, true, at(3)), 0);
        assert_eq!(observe("a|m-run-2", Fav::Yes, true, at(5)), 5);
    }

    #[test]
    fn shares_are_whole_where_the_venue_needs_it_and_never_under_its_minimum() {
        assert_eq!(order_shares(dec!(5), true, dec!(1)), Some(dec!(5)));
        assert_eq!(order_shares(dec!(5.7), true, dec!(1)), Some(dec!(5)));
        assert_eq!(order_shares(dec!(5.7), false, dec!(5)), Some(dec!(5.7)));
        assert_eq!(order_shares(dec!(3), false, dec!(5)), None);
        assert_eq!(order_shares(dec!(0.5), true, dec!(1)), None);
    }

    #[test]
    fn it_trades_the_ultra_short_market() {
        assert_eq!(SniperStrategy::new().market_role(), MarketRole::UltraShort);
    }
}
