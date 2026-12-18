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

//! [E130] Live baskets: the legs of a priced basket sent to the venue one at
//! a time, and repaired when one fails.
//!
//! Venue neutral: everything here goes through [`BasketVenue`], which each
//! venue loop implements over its own `Execution` and order bookkeeping, and
//! which a ghost instance implements with simulated fills. The plan:
//!
//! 1. Send the legs thinnest ask first: the leg most likely to fail goes out
//!    before the others create exposure.
//! 2. The first leg is a fill-and-kill buy at its checked limit (fill-or-kill
//!    where the venue's fills are fractional, Polymarket International); what
//!    it fills sets the basket's size: every later leg asks the same fraction
//!    of its own shares.
//! 3. Every later leg is fill-or-kill at that size: it fills whole or not at
//!    all, so the legs stay matched without trimming.
//! 4. A leg that fills nothing, or errors, ends the basket: the legs already
//!    filled are repaired by the viper's policy, `flatten` (sold at the bid
//!    less the viper's sell-slippage cap, never more than the venue says is
//!    held, so a sell cannot open the other side) or `hold` (kept, flagged).
//!
//! Sequential with automatic leg repair, never "atomic": no venue offers an
//! all-or-none order across markets.

use async_trait::async_trait;
use rust_decimal::Decimal;

use super::basket::PricedLeg;
use crate::venues::core::{Fill, MarketId};

/// What the executor needs from a venue loop.
#[async_trait]
pub trait BasketVenue: Send + Sync {
    /// A taker buy of `shares` of `leg` at most at `limit`: fill-or-kill when
    /// `whole`, else fill-and-kill. `Ok` with `filled` 0 when nothing traded.
    /// The venue resolves "error, but the order may have been placed" itself
    /// (by its client id) before answering.
    async fn buy(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal, whole: bool) -> anyhow::Result<Fill>;
    /// A fill-and-kill sell of `shares` of `leg` at least at `limit`.
    async fn sell(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal) -> anyhow::Result<Fill>;
    /// The best bid on `token`, if the venue shows one.
    async fn bid(&self, token: &MarketId) -> Option<Decimal>;
    /// What the venue says this account holds of `token`; `None` when it
    /// cannot say. A repair sell never asks for more.
    async fn holding(&self, token: &MarketId) -> Option<Decimal>;
}

/// What to do with the filled legs when a later leg fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Repair {
    #[default]
    Flatten,
    Hold,
}

/// One leg as it ended.
#[derive(Debug, Clone, PartialEq)]
pub struct LegResult {
    /// The leg's place in the script's basket.
    pub index: usize,
    /// Shares bought, and their average price and total fee.
    pub bought: Decimal,
    pub buy_price: Decimal,
    pub buy_fee: Decimal,
    /// Shares sold back in repair (or to match a short leg), at what average
    /// price, with what fee.
    pub sold: Decimal,
    pub sell_price: Decimal,
    pub sell_fee: Decimal,
}

impl LegResult {
    /// Shares still held. A remainder under [`DUST`] (what a fill at a better
    /// price leaves after a two-decimal sale) is no holding: no venue sells
    /// it, and filing it would hold the viper's basket open for nothing.
    pub fn held(&self) -> Decimal {
        let h = self.bought - self.sold;
        if h < DUST { Decimal::ZERO } else { h }
    }
}

/// The smallest amount a sale can carry: Polymarket International signs
/// sells to two decimals.
pub const DUST: Decimal = Decimal::from_parts(1, 0, 0, false, 2);

impl LegResult {
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    /// Every leg held at the same fraction (1 when all filled in full).
    Complete { fraction: Decimal },
    /// A leg failed; the filled legs were repaired. `naked` lists legs that
    /// still hold shares (no bid to sell into, or `hold`).
    Repaired { failed_leg: usize, reason: String, naked: Vec<usize> },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Executed {
    pub legs: Vec<LegResult>,
    pub outcome: Outcome,
}

/// The order the legs go out in: thinnest ask first, then the script's order.
pub fn send_order(legs: &[PricedLeg]) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..legs.len()).collect();
    idx.sort_by(|a, b| legs[*a].quote.ask_depth.cmp(&legs[*b].quote.ask_depth).then(a.cmp(b)));
    idx
}

fn size(x: Decimal, whole: bool) -> Decimal {
    if whole { x.floor() } else { (x * Decimal::from(100)).floor() / Decimal::from(100) }
}

/// The sell limit for a repair: the bid less the slippage cap, never under a
/// cent, rounded up onto the venue's price grid (a sale limit never falls
/// under what was asked).
fn repair_limit(bid: Decimal, slippage: Decimal) -> Decimal {
    let raw = (bid - slippage).max(Decimal::new(1, 2));
    let step = crate::venues::taker_price_step(raw);
    ((raw / step).ceil() * step).min(bid)
}

/// How long a repair waits before reading a holding of zero again: a fill
/// just made may not be on the positions list yet.
const HOLDING_RECHECK_MS: u64 = 750;

/// Send a priced basket. `whole` is whether the venue trades whole contracts;
/// `first_fok` whether even the first leg must fill whole (fractional-fill
/// venues); `min_shares` the venue minimum; `slippage` the viper's
/// sell-slippage cap.
pub async fn execute(venue: &dyn BasketVenue, legs: &[PricedLeg], repair: Repair,
                     whole: bool, first_fok: bool, min_shares: Decimal, slippage: Decimal) -> Executed {
    let mut results: Vec<LegResult> = (0..legs.len()).map(|i| LegResult {
        index: i, bought: Decimal::ZERO, buy_price: Decimal::ZERO, buy_fee: Decimal::ZERO,
        sold: Decimal::ZERO, sell_price: Decimal::ZERO, sell_fee: Decimal::ZERO,
    }).collect();
    let mut fraction = Decimal::ONE;
    let mut sent: Vec<usize> = Vec::new();
    let mut failure: Option<(usize, String)> = None;
    for (n, i) in send_order(legs).into_iter().enumerate() {
        let want = size(legs[i].buy.shares * fraction, whole);
        if want < min_shares || want <= Decimal::ZERO {
            failure = Some((i, format!("the basket shrank to {want} shares on leg {i}, under the venue minimum {min_shares}")));
            break;
        }
        let fok = n > 0 || first_fok;
        match venue.buy(&legs[i], want, legs[i].buy.price, fok).await {
            Ok(f) if f.filled > Decimal::ZERO => {
                let r = &mut results[i];
                r.bought = f.filled;
                r.buy_price = f.price;
                r.buy_fee = f.fee;
                sent.push(i);
                if n == 0 && f.filled < want {
                    // The first leg's part fill sets the size for every leg.
                    fraction = f.filled / legs[i].buy.shares;
                } else if fok && f.filled < want * Decimal::new(99, 2) {
                    // A fill-or-kill that reports a part fill: the legs no
                    // longer match. Repair rather than guess.
                    failure = Some((i, format!("leg {i} filled {} of {want} on a fill-or-kill order", f.filled)));
                    break;
                }
            }
            Ok(_) => { failure = Some((i, format!("leg {i} filled nothing at {}", legs[i].buy.price))); break; }
            Err(e) => { failure = Some((i, format!("leg {i} order failed: {e}"))); break; }
        }
    }
    match failure {
        None => Executed { legs: results, outcome: Outcome::Complete { fraction } },
        Some((failed_leg, reason)) => {
            if repair == Repair::Flatten {
                for &i in &sent {
                    let held = results[i].held();
                    sell_back(venue, &legs[i], &mut results[i], held, slippage).await;
                }
            }
            let naked = sent.iter().copied().filter(|i| results[*i].held() > Decimal::ZERO).collect();
            Executed { legs: results, outcome: Outcome::Repaired { failed_leg, reason, naked } }
        }
    }
}

/// Sell `shares` of a leg back at the bid less the slippage cap, as a taker,
/// in up to three tries (a part fill leaves the rest for the next).
async fn sell_back(venue: &dyn BasketVenue, leg: &PricedLeg, r: &mut LegResult, shares: Decimal, slippage: Decimal) {
    let mut left = shares;
    for _ in 0..3 {
        if left <= Decimal::ZERO { break; }
        let Some(bid) = venue.bid(&leg.quote.token).await.filter(|b| *b > Decimal::ZERO) else { break };
        // Never more than the venue says is held: on Kalshi a sell beyond the
        // holding is an order on the other side (a new position, not a close).
        let Some(mut have) = venue.holding(&leg.quote.token).await else { break };
        if have <= Decimal::ZERO {
            tokio::time::sleep(std::time::Duration::from_millis(HOLDING_RECHECK_MS)).await;
            let Some(again) = venue.holding(&leg.quote.token).await else { break };
            have = again;
        }
        let ask = (left.min(have) * Decimal::from(100)).floor() / Decimal::from(100);
        if ask < DUST { break; }
        match venue.sell(leg, ask, repair_limit(bid, slippage)).await {
            Ok(f) if f.filled > Decimal::ZERO => {
                let got = f.filled.min(left);
                let total = r.sold + got;
                r.sell_price = (r.sell_price * r.sold + f.price * got) / total;
                r.sell_fee += f.fee;
                r.sold = total;
                left -= got;
            }
            // Nothing traded, for certain: the next try may.
            Ok(_) => {}
            // The sell may have traded with its answer lost. Another sell
            // could then open the other side (Kalshi), so stop: what is left
            // stays a flagged leg.
            Err(_) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vipers::scripted::adapter::CheckedBuy;
    use crate::vipers::scripted::basket::{LegQuote, LegRef, LegSpec};
    use crate::vipers::scripted::runtime::Side;
    use rust_decimal_macros::dec;
    use std::sync::Mutex;

    fn leg(name: &str, depth: Decimal, shares: Decimal) -> PricedLeg {
        PricedLeg {
            spec: LegSpec { market: LegRef::Own, label: name.into(), side: Side::Yes, price: dec!(0.5), shares },
            quote: LegQuote {
                asset: "btc".into(), market_name: name.into(), condition_id: name.into(), token: MarketId::new(name), other_token: MarketId::new(format!("{name}#other")),
                fee_bps: 0, is_neg_risk: false, market_key: name.into(), close: None, ask: dec!(0.5), ask_depth: depth,
                book_age_ms: None,
            },
            buy: CheckedBuy { side: Side::Yes, price: dec!(0.5), shares, fee: Decimal::ZERO, take_profit: None },
        }
    }

    /// A venue that answers each leg's buy from a script: how much fills.
    struct Fake { fills: Vec<(String, Result<Decimal, String>)>, bid: Option<Decimal>, held: Mutex<Option<Decimal>>, log: Mutex<Vec<String>> }

    #[async_trait]
    impl BasketVenue for Fake {
        async fn buy(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal, whole: bool) -> anyhow::Result<Fill> {
            self.log.lock().unwrap().push(format!("buy{} {} {shares} @{limit}", if whole { " fok" } else { "" }, leg.quote.market_name));
            let got = self.fills.iter().find(|(n, _)| *n == leg.quote.market_name).map(|(_, f)| f.clone()).unwrap_or(Ok(shares));
            let mut filled = got.map_err(anyhow::Error::msg)?.min(shares);
            if whole && filled < shares { filled = Decimal::ZERO; }
            Ok(Fill { order_id: crate::venues::core::OrderId("o".into()), market: leg.quote.token.clone(), filled, price: limit, fee: dec!(0.01) })
        }
        async fn sell(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal) -> anyhow::Result<Fill> {
            self.log.lock().unwrap().push(format!("sell {} {shares} @{limit}", leg.quote.market_name));
            if let Some(h) = self.held.lock().unwrap().as_mut() { *h -= shares; }
            Ok(Fill { order_id: crate::venues::core::OrderId("s".into()), market: leg.quote.token.clone(), filled: shares, price: limit, fee: dec!(0.01) })
        }
        async fn bid(&self, _t: &MarketId) -> Option<Decimal> { self.bid }
        async fn holding(&self, _t: &MarketId) -> Option<Decimal> { *self.held.lock().unwrap() }
    }

    fn fake(fills: Vec<(&str, Result<Decimal, &str>)>, bid: Option<Decimal>) -> Fake {
        Fake { fills: fills.into_iter().map(|(n, f)| (n.to_string(), f.map_err(str::to_string))).collect(), bid,
               held: Mutex::new(Some(dec!(1000))), log: Mutex::new(Vec::new()) }
    }

    async fn run(v: &Fake, legs: &[PricedLeg], repair: Repair, min: Decimal) -> Executed {
        execute(v, legs, repair, true, false, min, dec!(0.02)).await
    }

    #[tokio::test]
    async fn every_leg_fills_thinnest_first_and_later_legs_are_fill_or_kill() {
        let legs = vec![leg("deep", dec!(100), dec!(5)), leg("thin", dec!(6), dec!(5))];
        let v = fake(vec![], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert_eq!(x.outcome, Outcome::Complete { fraction: dec!(1) });
        assert_eq!(*v.log.lock().unwrap(), vec!["buy thin 5 @0.5", "buy fok deep 5 @0.5"]);
        assert!(x.legs.iter().all(|l| l.held() == dec!(5)));
    }

    #[tokio::test]
    async fn a_failed_second_leg_flattens_the_first_at_the_bid_less_slippage() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let v = fake(vec![("b", Ok(dec!(0)))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert!(matches!(&x.outcome, Outcome::Repaired { failed_leg: 1, naked, .. } if naked.is_empty()), "{:?}", x.outcome);
        assert_eq!(*v.log.lock().unwrap(), vec!["buy a 5 @0.5", "buy fok b 5 @0.5", "sell a 5 @0.43"]);
        assert_eq!(x.legs[0].held(), dec!(0));
    }

    #[tokio::test]
    async fn a_short_later_leg_is_killed_whole_and_repaired() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let v = fake(vec![("b", Ok(dec!(3)))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert!(matches!(&x.outcome, Outcome::Repaired { failed_leg: 1, .. }), "fill-or-kill: 3 of 5 is nothing");
        assert_eq!(x.legs[0].held(), dec!(0));
    }

    #[tokio::test]
    async fn an_error_on_a_leg_repairs_like_no_fill_and_hold_keeps_the_legs() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let v = fake(vec![("b", Err("timeout"))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Hold, dec!(1)).await;
        match &x.outcome {
            Outcome::Repaired { failed_leg, reason, naked } => {
                assert_eq!((*failed_leg, naked.clone()), (1, vec![0]));
                assert!(reason.contains("timeout"));
            }
            o => panic!("{o:?}"),
        }
        assert!(!v.log.lock().unwrap().iter().any(|l| l.starts_with("sell")), "hold sells nothing");
    }

    #[tokio::test]
    async fn the_first_legs_part_fill_sizes_the_rest() {
        let legs = vec![leg("deep", dec!(100), dec!(5)), leg("thin", dec!(6), dec!(5))];
        let v = fake(vec![("thin", Ok(dec!(3)))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert_eq!(x.outcome, Outcome::Complete { fraction: dec!(0.6) });
        assert_eq!(*v.log.lock().unwrap(), vec!["buy thin 5 @0.5", "buy fok deep 3 @0.5"]);
    }

    #[tokio::test]
    async fn a_repair_never_sells_more_than_the_venue_says_is_held() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        // The venue holds only 2 of the 5 bought (3 already gone): sell 2, no more.
        let v = fake(vec![("b", Ok(dec!(0)))], Some(dec!(0.45)));
        *v.held.lock().unwrap() = Some(dec!(2));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        let sells: Vec<String> = v.log.lock().unwrap().iter().filter(|l| l.starts_with("sell")).cloned().collect();
        assert_eq!(sells, vec!["sell a 2 @0.43"]);
        let v = fake(vec![("b", Ok(dec!(0)))], Some(dec!(0.45)));
        *v.held.lock().unwrap() = None;
        let x2 = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert!(matches!(&x2.outcome, Outcome::Repaired { naked, .. } if naked == &vec![0]), "unknown holding: no sell, flagged");
        let _ = x;
    }

    #[test]
    fn a_repair_limit_sits_on_the_grid_and_never_above_the_bid() {
        let l = repair_limit(dec!(0.455), dec!(0.015));
        assert_eq!(l % crate::venues::taker_price_step(l), Decimal::ZERO, "{l}");
        assert!(l <= dec!(0.455) && l >= dec!(0.44));
        assert_eq!(repair_limit(dec!(0.01), dec!(0.02)), dec!(0.01));
    }

    #[tokio::test]
    async fn a_sell_whose_answer_was_lost_is_never_retried() {
        struct Lost(Mutex<u32>);
        #[async_trait]
        impl BasketVenue for Lost {
            async fn buy(&self, leg: &PricedLeg, shares: Decimal, limit: Decimal, _w: bool) -> anyhow::Result<Fill> {
                let filled = if leg.quote.market_name == "b" { Decimal::ZERO } else { shares };
                Ok(Fill { order_id: crate::venues::core::OrderId("o".into()), market: leg.quote.token.clone(), filled, price: limit, fee: Decimal::ZERO })
            }
            async fn sell(&self, _l: &PricedLeg, _s: Decimal, _p: Decimal) -> anyhow::Result<Fill> {
                *self.0.lock().unwrap() += 1;
                anyhow::bail!("timeout")
            }
            async fn bid(&self, _t: &MarketId) -> Option<Decimal> { Some(dec!(0.45)) }
            async fn holding(&self, _t: &MarketId) -> Option<Decimal> { Some(dec!(5)) }
        }
        let v = Lost(Mutex::new(0));
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let x = execute(&v, &legs, Repair::Flatten, true, false, dec!(1), dec!(0.02)).await;
        assert_eq!(*v.0.lock().unwrap(), 1, "one sell, no retry after an unknown outcome");
        assert!(matches!(&x.outcome, Outcome::Repaired { naked, .. } if naked == &vec![0]));
    }

    #[tokio::test]
    async fn no_bid_leaves_a_naked_leg_flagged() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let v = fake(vec![("b", Ok(dec!(0)))], None);
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert!(matches!(&x.outcome, Outcome::Repaired { naked, .. } if naked == &vec![0]));
    }

    #[tokio::test]
    async fn a_fraction_under_the_venue_minimum_stops_and_repairs() {
        let legs = vec![leg("thin", dec!(1), dec!(2)), leg("deep", dec!(100), dec!(2))];
        let v = fake(vec![("thin", Ok(dec!(1)))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(1)).await;
        assert_eq!(x.outcome, Outcome::Complete { fraction: dec!(0.5) });
        let v = fake(vec![("thin", Ok(dec!(1)))], Some(dec!(0.45)));
        let x = run(&v, &legs, Repair::Flatten, dec!(2)).await;
        assert!(matches!(&x.outcome, Outcome::Repaired { failed_leg: 1, .. }), "{:?}", x.outcome);
        assert_eq!(x.legs[0].held(), dec!(0));
    }

    #[tokio::test]
    async fn a_fractional_venue_sends_even_the_first_leg_fill_or_kill() {
        let legs = vec![leg("a", dec!(10), dec!(5)), leg("b", dec!(20), dec!(5))];
        let v = fake(vec![("a", Ok(dec!(3)))], Some(dec!(0.45)));
        let x = execute(&v, &legs, Repair::Flatten, false, true, dec!(5), dec!(0.02)).await;
        assert!(matches!(&x.outcome, Outcome::Repaired { failed_leg: 0, naked, .. } if naked.is_empty()), "{:?}", x.outcome);
        assert_eq!(*v.log.lock().unwrap(), vec!["buy fok a 5 @0.5"]);
    }
}
