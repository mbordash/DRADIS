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

//! Venue abstraction — compile-time selection of exactly one trading venue.
//!
//! See `docs/VENUE_ABSTRACTION.md`. One venue per binary, chosen by Cargo
//! feature, dispatched statically (no `dyn`) via the [`ActiveVenue`] alias.

pub mod core;

use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;

/// Round-trip taker cost, expressed as a fraction of the entry notional.
///
/// Both quadratic-fee venues (Polymarket intl, Kalshi) charge `rate × p × (1 − p)`
/// per share on **each** leg of a round trip. Approximating the exit price by the
/// entry price — which is where it sits at the moment a profit target is being
/// set — the round trip costs `2 × rate × p × (1 − p)` per share against an entry
/// notional of `p` per share, i.e. **`2 × rate × (1 − p)`** of notional.
///
/// The price dependence is the point: at `p = $0.20` the round trip eats 11.2% of
/// notional, at `p = $0.80` only 2.8%. Any strategy holding a *flat* percentage
/// take-profit target is therefore below break-even across part of its permitted
/// entry range, and silently so — the trade closes "at target" and still loses
/// money. Callers should floor their target against this.
///
/// Polymarket US charges the same quadratic schedule at the account's own tier
/// (`us_taker_fee_rate`, 0.0695 to 0.095 since 2026-11-06), so the floor binds
/// there too. It was carried as zero until 2026-09-09, which
/// made every floor and gate built on this function inert on that venue.
pub fn round_trip_fee_pct(entry_price: Decimal) -> Decimal {
    if entry_price <= Decimal::ZERO || entry_price >= Decimal::ONE { return Decimal::ZERO; }
    dec!(2) * taker_fee_rate() * (Decimal::ONE - entry_price)
}

/// Single-leg taker cost, as a fraction of the entry notional.
///
/// The sibling of [`round_trip_fee_pct`] for strategies that only pay a fee on
/// ONE leg. A post-only maker quote is never charged a taker fee by the CLOB —
/// only the FAK that closes it is — so charging Maker the round-trip figure
/// would overstate its cost by exactly 2× and push its take-profit target to
/// roughly double what the trade actually has to clear.
///
/// Same approximation as the round trip: the exit price is taken at the entry
/// price, which is where it sits when a profit target is being set, giving
/// `rate × (1 − p)` of notional.
pub fn exit_only_fee_pct(entry_price: Decimal) -> Decimal {
    if entry_price <= Decimal::ZERO || entry_price >= Decimal::ONE { return Decimal::ZERO; }
    taker_fee_rate() * (Decimal::ONE - entry_price)
}

/// The taker fee on ONE leg that crossed the spread to open a position, as a
/// fraction of the entry notional.
///
/// Numerically the same figure as [`exit_only_fee_pct`] — the schedule is
/// symmetric and both are evaluated at the entry price — but named for the leg
/// it describes. A taker entry that leaves by a resting post-only ask pays this
/// and nothing else: the lift is free, so the only toll a resting take-profit
/// has to clear is the one already paid to get in. Flooring that target against
/// the round trip would put the ask a full leg higher than the trade needs.
pub fn entry_only_fee_pct(entry_price: Decimal) -> Decimal {
    exit_only_fee_pct(entry_price)
}

/// The taker fee charged per share for one fill at `price`, in dollars.
///
/// `rate × p × (1 − p)` on the quadratic venues, zero where no taker fee is
/// charged, and zero outside the open interval — a contract at $0 or $1 has
/// resolved and no fee applies. For an exit that is the toll a FAK at the bid
/// actually pays, which is what an exit rule must net out before it can call
/// a sale a profit.
pub fn taker_fee_per_share(price: Decimal) -> Decimal {
    if price <= Decimal::ZERO || price >= Decimal::ONE { return Decimal::ZERO; }
    taker_fee_rate() * price * (Decimal::ONE - price)
}

/// Single-leg taker cost as a fraction of ENTRY notional, when the exit happens
/// at a given gain above the entry price.
///
/// [`exit_only_fee_pct`] approximates the exit price by the entry price, which is
/// where it sits when a target is first being set. That approximation is not
/// neutral: the fee is actually charged at the exit, and on a quadratic schedule
/// a higher exit price costs MORE on any contract below ~$0.50. The error is
/// `rate · g · (1 − p(2 + g))`, positive across the whole of Maker's $0.10–$0.48
/// entry band — so a target floored on the entry-price figure alone can still
/// book a small net loss at the bottom of the band.
///
/// Returns zero for a gain that would carry the exit to $1.00 or beyond, where
/// the contract has resolved and no taker fee is charged.
pub fn exit_fee_pct_at_gain(entry_price: Decimal, gain: Decimal) -> Decimal {
    if entry_price <= Decimal::ZERO || entry_price >= Decimal::ONE { return Decimal::ZERO; }
    let exit_price = entry_price * (Decimal::ONE + gain);
    if exit_price <= Decimal::ZERO || exit_price >= Decimal::ONE { return Decimal::ZERO; }
    // rate · p_exit · (1 − p_exit) per share, over an entry notional of p_entry.
    taker_fee_rate() * exit_price * (Decimal::ONE - exit_price) / entry_price
}

/// The most a taker can be charged per share under a quadratic schedule, in
/// basis points of $1.
///
/// `rate × p × (1 − p)` peaks at `p = 0.5`, so the ceiling is `rate / 4`. This is
/// the unit `MarketConfig::{yes,no}_fee_bps` carries wherever it is built from a
/// published schedule rather than the CLOB's legacy `/fee-rate` figure: Kalshi's
/// 0.07 is the 1.75¢ (175 bps) per-contract ceiling its trader has always used,
/// and Polymarket International's published sports rate of 0.05 becomes 125 bps.
///
/// A flat per-share bound is what the Arbitrage early-exit gate needs. It has to
/// know the MOST a FAK exit can cost before it can prefer that exit to settling
/// at $1.00 for free, and the ceiling is the only flat figure that is never an
/// underestimate. Zero for a zero or negative rate: a venue that charges nothing
/// has a ceiling of nothing, and a negative "fee" is not a schedule.
pub fn taker_fee_ceiling_bps(rate: Decimal) -> u32 {
    if rate <= Decimal::ZERO { return 0; }
    (rate / dec!(4) * dec!(10000)).round().to_u32().unwrap_or(0)
}

/// The per-share fee ceiling a market's `MarketConfig` carries, in basis points,
/// from the market's own published schedule or the venue-wide rate.
///
/// A published rate is used as it stands, including a published zero. Anything
/// else falls back to the venue-wide taker rate — the same knob every other
/// fee-aware gate on the squadron (Maker's floor, Momentum's and Convergence's
/// fee-dominance check) already reads — so the two fee channels on a squadron
/// agree rather than a third number appearing. That fallback overstates the fee
/// on a market the venue does not charge for, which only makes the Arbitrage
/// early exit less eager and settlement the preferred close; it never
/// understates it. Defaulting to zero was the defect this replaces on the
/// Polymarket International event-market path (Gamma's `feeSchedule`), and a
/// zero the venue did not actually publish must not come back through a
/// renamed field or a dropped one. Polymarket US used this too until its
/// per-account tiers (2026-11-06); it now caps the published figure at the
/// account's own rate (`venues::us::trader::us_market_fee`).
///
/// Returns the ceiling (see [`taker_fee_ceiling_bps`]) and `true` when the
/// market's own schedule supplied it.
pub fn published_or_venue_fee_bps(published: Option<Decimal>, venue_wide_rate: Decimal) -> (u32, bool) {
    match published {
        Some(rate) => (taker_fee_ceiling_bps(rate), true),
        None => (taker_fee_ceiling_bps(venue_wide_rate), false),
    }
}

/// The market's own taker coefficient, recovered from the ceiling its
/// `MarketConfig` carries.
///
/// The inverse of [`taker_fee_ceiling_bps`], which stores a rate as the fee it
/// would charge at $0.50 (`rate / 4`). Needed because a market's published rate
/// is not the venue-wide one: Polymarket International charges 0.05 on sports
/// and 0.04 on politics against the 0.07 crypto coefficient, and a gate reading
/// the global knob on an event market is asking the wrong venue's price.
pub fn fee_rate_from_ceiling_bps(fee_bps: u32) -> Decimal {
    if fee_bps == 0 { return Decimal::ZERO; }
    Decimal::from(fee_bps) / dec!(10000) * dec!(4)
}

/// The taker fee on ONE leg at an explicit coefficient, as a fraction of the
/// entry notional.
///
/// The sibling of [`exit_only_fee_pct`] for callers holding a market's own rate
/// rather than the venue-wide one. Same quadratic, same evaluation at the entry
/// price; only the coefficient differs.
/// The fee rate a market actually charges, from its stored `*_fee_bps` field.
///
/// The field carries two different units depending on how the market arrived.
/// The event path (`cag::adama`) stores the market's published rate in the
/// ceiling convention: 125 for sports (0.05), 100 for politics (0.04). The
/// crypto hourly and daily path (`cag::run`) stores what the CLOB's
/// `fee-rate-bps` endpoint returns, 1000, which is the ceiling an order
/// AUTHORIZES and not a charged rate (`venues::intl::taker_fee`). Converted the
/// same way, 1000 reads as 0.40 rather than the 0.07 actually charged.
///
/// No market charges more than the venue's own taker coefficient, so a
/// converted rate above it can only be that authorization ceiling, and the
/// venue rate is the honest answer. Callers: Maker's refusal message (which
/// told the operator a 1c BTC book was "unquotable at any min_spread" when its
/// real one-leg floor at $0.12 is 0.74c), and the entry-size fee reserve of
/// FairValue and Basis via [`taker_fee_headroom`]. Arbitrage still reads the
/// raw field, in a branch its own comment documents as unreachable.
///
/// The cap is the live `intl_taker_fee_rate` knob, so an operator who sets it
/// below a market's published rate (0.05 sports, 0.04 politics) would see that
/// market's label clipped to the knob. Label only; no quote depends on it.
pub fn charged_fee_rate(fee_bps: u32) -> Decimal {
    crate::venues::fee_rate_from_ceiling_bps(fee_bps).min(taker_fee_rate())
}

/// The multiplier a taker BUY at `ask` must reserve for its fee, so that
/// `shares * ask * headroom` covers the order and the fee charged on it.
///
/// The venue charges `rate * p * (1 - p)` per share, so as a share of the money
/// spent the fee is `rate * (1 - p)`: about 3.5% at $0.50, 5.6% at $0.20, and
/// only 1.75% at $0.75. FairValue and Basis previously reserved
/// `1 + fee_bps / 10000`, which on the crypto path read the CLOB's 1000-bps
/// authorization ceiling as a flat 10% and sized every crypto entry several
/// percent below the configured trade size. A flat 1.75% would have been the
/// opposite error, under-reserving every contract below $0.75 and reopening the
/// "not enough balance" rejections the reserve exists to prevent.
pub fn taker_fee_headroom(ask: Decimal, fee_bps: u32) -> Decimal {
    Decimal::ONE + taker_leg_fee_pct_at(ask, charged_fee_rate(fee_bps))
}

pub fn taker_leg_fee_pct_at(entry_price: Decimal, rate: Decimal) -> Decimal {
    if entry_price <= Decimal::ZERO || entry_price >= Decimal::ONE { return Decimal::ZERO; }
    if rate <= Decimal::ZERO { return Decimal::ZERO; }
    rate * (Decimal::ONE - entry_price)
}

/// The venue's quadratic taker-fee coefficient.
#[cfg(feature = "intl_clob")]
pub fn taker_fee_rate() -> Decimal { crate::venues::intl::live_taker_fee_rate() }

/// Kalshi quotes the same quadratic schedule as a per-contract ceiling of 1.75¢ at
/// P=0.5 (`KALSHI_FEE_BPS`), which is exactly `rate/4` — so the coefficient is 0.07.
#[cfg(feature = "kalshi")]
pub fn taker_fee_rate() -> Decimal { dec!(0.07) }

/// Polymarket US charges the same quadratic schedule, per fill
/// (docs.polymarket.us/fees). Since 2026-11-06 the taker Θ is set per account by
/// 30-day taker volume (0.095 / 0.085 / 0.075 / 0.0695); the gateway's
/// per-market `feeCoefficient` is the Tier 1 figure. This is the operator's own
/// rate, read from the `us_taker_fee_rate` knob (default Tier 1), and the
/// trader prices each market at the lower of the two.
///
/// Returned ZERO until 2026-09-09 on the belief that the venue charged no taker
/// fee, which switched off every fee-aware gate and floor on that build.
#[cfg(feature = "us_retail")]
pub fn taker_fee_rate() -> Decimal { crate::venues::us::live_taker_fee_rate() }
/// [E139] The drift canary's probes of the venue this binary was compiled for
/// (see [`crate::canary`]).
#[cfg(feature = "intl_clob")]
pub async fn canary_checks(http: &reqwest::Client, now: chrono::DateTime<chrono::Utc>) -> Vec<crate::canary::Check> {
    intl::canary::checks(http, now).await
}
#[cfg(feature = "us_retail")]
pub async fn canary_checks(http: &reqwest::Client, now: chrono::DateTime<chrono::Utc>) -> Vec<crate::canary::Check> {
    us::canary::checks(http, now).await
}
#[cfg(feature = "kalshi")]
pub async fn canary_checks(http: &reqwest::Client, now: chrono::DateTime<chrono::Utc>) -> Vec<crate::canary::Check> {
    kalshi::canary::checks(http, now).await
}

/// The venue this binary was compiled for, as a stable string.
///
/// Recorded on rows that outlive a process and may be read on an instance built
/// for a different venue — a Helm intent carries it so the operator's record
/// says where the conviction was taken. Lives here because this module is the
/// only one permitted `#[cfg]` arms; callers that needed this were growing their
/// own copies of the same three-way match.
#[cfg(feature = "intl_clob")]
pub fn venue_name() -> &'static str { "intl_clob" }
#[cfg(feature = "us_retail")]
pub fn venue_name() -> &'static str { "us_retail" }
#[cfg(feature = "kalshi")]
pub fn venue_name() -> &'static str { "kalshi" }

/// The venue's name as an operator reads it, for banners and log lines.
#[cfg(feature = "intl_clob")]
pub fn venue_display_name() -> &'static str { "Polymarket International" }
#[cfg(feature = "us_retail")]
pub fn venue_display_name() -> &'static str { "Polymarket US" }
#[cfg(feature = "kalshi")]
pub fn venue_display_name() -> &'static str { "Kalshi" }

/// [E109] Whether the venue publishes a trading-active flag the engine can
/// read ([`fetch_trading_status`]). Kalshi does; the Polymarket venues do not,
/// and the probe that would read it is not started on their builds.
#[cfg(feature = "kalshi")]
pub fn publishes_trading_status() -> bool { true }
#[cfg(not(feature = "kalshi"))]
pub fn publishes_trading_status() -> bool { false }

/// [E109] The venue's trading state as of `now`, from its public status route.
#[cfg(feature = "kalshi")]
pub async fn fetch_trading_status(now: chrono::DateTime<chrono::Utc>) -> Result<core::VenueTrading, String> {
    kalshi::status::fetch(now).await
}
#[cfg(not(feature = "kalshi"))]
pub async fn fetch_trading_status(_now: chrono::DateTime<chrono::Utc>) -> Result<core::VenueTrading, String> {
    Ok(core::VenueTrading::open())
}

/// [B105] Is a squadron's live session P&L the whole account's? On Kalshi and
/// Polymarket US it is portfolio value against the starting value, one account
/// whatever the squadron; on Polymarket International each coin runs its own
/// session. The daily drawdown carry reads the trade databases to match.
#[cfg(feature = "intl_clob")]
pub const SESSION_PNL_ACCOUNT_WIDE: bool = false;
#[cfg(any(feature = "us_retail", feature = "kalshi"))]
pub const SESSION_PNL_ACCOUNT_WIDE: bool = true;

/// The venue label this build's trades are filed under, and the one a trained
/// model's `venue` stamp is compared against (`gboost_planb::venue_blocks_live`).
#[cfg(feature = "intl_clob")]
pub fn ledger_venue() -> &'static str { crate::venues::intl::INTL_VENUE }
#[cfg(feature = "us_retail")]
pub fn ledger_venue() -> &'static str { "polymarket-us" }
#[cfg(feature = "kalshi")]
pub fn ledger_venue() -> &'static str { "kalshi" }

/// The currency this venue's crypto markets settle in, which is the currency
/// every spot level and bar the engine compares against a strike must be in.
///
/// Binance quotes in USDT, and USDT is not a dollar (it traded at $0.9987 on
/// 2026-10-18, about $100 of BTC). Kalshi's crypto series resolve on CF
/// Benchmarks' real-time indices, quoted in dollars. [B171] Polymarket
/// International's "Up or Down" markets resolved on the Binance BTC/USDT candle
/// until 2026-11-17; every market since (15-minute, hourly, four-hour, daily)
/// resolves on Chainlink's 60-second BTC/USD TWAP, also dollars. Polymarket
/// US's settlement index has not been confirmed from the venue's rules; it
/// keeps the quote asset until it is, rather than guess. Consumers: the price
/// raptor (the oracle level), GBoost's live bars and its kline store
/// (`gboost_planb_train`).
#[cfg(feature = "intl_clob")]
pub fn settlement_denomination() -> crate::raptors::price::MarkDenomination { crate::raptors::price::MarkDenomination::Usd }
/// [B171] Whether this venue's "Up or Down" strikes are Chainlink reference
/// prices that Polymarket publishes (`eventMetadata.priceToBeat`), rather than
/// a Binance one-minute open: Polymarket International since 2026-11-17.
#[cfg(feature = "intl_clob")]
pub fn settles_on_chainlink() -> bool { true }
#[cfg(not(feature = "intl_clob"))]
pub fn settles_on_chainlink() -> bool { false }

#[cfg(feature = "us_retail")]
pub fn settlement_denomination() -> crate::raptors::price::MarkDenomination { crate::raptors::price::MarkDenomination::QuoteAsset }
#[cfg(feature = "kalshi")]
pub fn settlement_denomination() -> crate::raptors::price::MarkDenomination { crate::raptors::price::MarkDenomination::Usd }

/// How this build's loop carries a Helm take-profit to the book. See
/// `helpers::helm::TakeProfitLeg` for what each answer costs.
///
/// The intl patrol loop implements `StrategySignal::MakerRestingExit` and rests
/// a post-only ask at the target. The Polymarket US and Kalshi loops ignore
/// that signal (`venues/{us,kalshi}/trader.rs`, with the reason), so on those
/// builds the take-profit is a FAK at the bid once the bid reaches the target.
/// One arm per venue and no fallback: a venue added without an arm fails to
/// compile instead of being quoted the intl fee. Any venue that later
/// implements the resting exit flips its arm here and nothing else.
#[cfg(feature = "intl_clob")]
pub fn helm_take_profit_leg() -> crate::helpers::helm::TakeProfitLeg { crate::helpers::helm::TakeProfitLeg::Resting }
#[cfg(feature = "us_retail")]
pub fn helm_take_profit_leg() -> crate::helpers::helm::TakeProfitLeg { crate::helpers::helm::TakeProfitLeg::Taker }
#[cfg(feature = "kalshi")]
pub fn helm_take_profit_leg() -> crate::helpers::helm::TakeProfitLeg { crate::helpers::helm::TakeProfitLeg::Taker }


/// The smallest order the venue accepts, in shares or contracts. Sizing that
/// falls below it is an order the venue refuses, however sound the signal.
///
/// Polymarket International publishes `orderMinSize` per market; it is 5 on the
/// BTC hourly and daily "Up or Down" markets the crypto vipers trade (Gamma,
/// 2026-09-14: the 3PM ET hourly and the September 15 daily). GBoost plan B
/// carries the same figure as its own `VENUE_MIN_SHARES`.
#[cfg(feature = "intl_clob")]
pub fn min_order_shares() -> Decimal { dec!(5) }

/// Kalshi trades whole contracts; one is the smallest order.
#[cfg(feature = "kalshi")]
pub fn min_order_shares() -> Decimal { dec!(1) }

/// Polymarket US buys go out in whole contracts (`map_quantity` rounds them
/// and refuses one that rounds to zero); one is the smallest order DRADIS
/// sizes. The venue itself fills and holds fractions, and a fractional sell
/// is sent as is.
#[cfg(feature = "us_retail")]
pub fn min_order_shares() -> Decimal { dec!(1) }

/// [E130] Whether live baskets may be sent on this venue. Every venue: Polymarket International confirms each leg by the account's
/// balance before the next goes out ([`fill_confirm`]).
pub fn live_baskets_supported() -> bool { true }

/// [E130] How long a live basket waits for the account to show a fill the
/// venue reported, and how often it reads: `None` where the venue's answer
/// is the account (Kalshi, Polymarket US). Polymarket International reports
/// a match before the chain settles it, and a match the chain then rejects
/// is a phantom: the next leg must not go out on one.
#[cfg(feature = "intl_clob")]
pub fn fill_confirm() -> Option<(std::time::Duration, std::time::Duration)> {
    Some((std::time::Duration::from_secs(60), std::time::Duration::from_secs(2)))
}
#[cfg(any(feature = "kalshi", feature = "us_retail"))]
pub fn fill_confirm() -> Option<(std::time::Duration, std::time::Duration)> { None }

/// [E130] Did a failed order certainly place nothing? Kalshi says so with a
/// 4xx answer; elsewhere an error is treated as of unknown outcome.
#[cfg(feature = "kalshi")]
pub fn order_refused(e: &anyhow::Error) -> bool { kalshi::post_refused(e) }
/// Polymarket International answers a definite no with a 400 whose body
/// says so: no balance to sell, or (see [`order_unmatched`]) nothing to match.
#[cfg(feature = "intl_clob")]
pub fn order_refused(e: &anyhow::Error) -> bool {
    order_unmatched(e) || e.to_string().to_lowercase().contains("not enough balance")
}
#[cfg(feature = "us_retail")]
pub fn order_refused(_e: &anyhow::Error) -> bool { false }

/// [E130] Did an immediate order fail only because nothing matched it? An
/// answer of "filled nothing", which a basket may try again. Polymarket
/// International reports a fill-and-kill or fill-or-kill that matched
/// nothing as an HTTP 400; the other venues answer with a zero fill.
#[cfg(feature = "intl_clob")]
pub fn order_unmatched(e: &anyhow::Error) -> bool {
    let es = e.to_string().to_lowercase();
    es.contains("no orders found to match") || es.contains("fully filled or killed") || es.contains("couldn't be fully filled")
}
#[cfg(not(feature = "intl_clob"))]
pub fn order_unmatched(_e: &anyhow::Error) -> bool { false }

/// [E130] How a live basket sizes its legs here: (whole contracts, first leg
/// fill-or-kill too). Kalshi and Polymarket US fill whole contracts, so the
/// first leg may fill part and set the size. Polymarket International signs a
/// buy for whole shares (its amounts are whole cents at a whole-cent price)
/// and fills fractions, so every leg is whole shares and fill-or-kill.
#[cfg(feature = "intl_clob")]
pub fn basket_sizing() -> (bool, bool) { (true, true) }
#[cfg(any(feature = "kalshi", feature = "us_retail"))]
pub fn basket_sizing() -> (bool, bool) { (true, false) }

/// The smallest holding an exit can sell, given the caller's own minimum
/// `floor`. Polymarket US markets publish a `minimumTradeQty` of 0.01 or 1
/// (68 and 132 of 200 active markets on 2026-12-15). On a 0.01 market a
/// 1-contract buy has filled as 0.1 + 0.9 and a 0.1 sell was accepted, so a
/// fractional holding is sellable there and is not dust; a 1 market trades
/// whole contracts, so it holds none. Hence 0.01 on this venue. On the other
/// venues the caller's floor stands.
#[cfg(feature = "us_retail")]
pub fn sellable_floor(_floor: Decimal) -> Decimal { dec!(0.01) }

/// See the `us_retail` variant: elsewhere the caller's floor stands.
#[cfg(not(feature = "us_retail"))]
pub fn sellable_floor(floor: Decimal) -> Decimal { floor }

/// The venue's own sports catalog for the line ledger.
///
/// The one place that knows which venue's game markets, order book and settlement
/// record the ledger should read. `raptors::sports_ledger` holds the trait and every
/// venue-neutral part of the pipeline — the Odds API polling, the de-vig, the game
/// matcher, the credit budget, the board — and stays free of `cfg` guards, which is
/// where the architecture puts them.
///
/// One implementation is live per process: the engine builds a separate binary per
/// venue feature, so a running ledger only ever holds one venue's identifiers. That
/// is why the board needs no venue column and no partitioning.
#[cfg(feature = "intl_clob")]
pub fn sports_catalog() -> std::sync::Arc<dyn crate::raptors::sports_ledger::SportsCatalog> {
    std::sync::Arc::new(crate::raptors::sports_ledger::IntlSportsCatalog)
}

/// Kalshi's game series, order book and settlement record.
///
/// Builds its own client from the environment rather than borrowing the trading
/// venue, because the ledger starts before the trading venue is connected. Without
/// credentials there is no catalog and the ledger reports zero coverage, which is
/// the honest state rather than a silent absence.
#[cfg(feature = "kalshi")]
pub fn sports_catalog() -> std::sync::Arc<dyn crate::raptors::sports_ledger::SportsCatalog> {
    match crate::venues::kalshi::KalshiVenue::from_env() {
        Ok(v) => std::sync::Arc::new(crate::venues::kalshi::sports::KalshiSportsCatalog {
            venue: std::sync::Arc::new(v),
        }),
        Err(e) => {
            tracing::warn!("🏈 Kalshi sports catalog unavailable ({e:#}) — the ledger will record nothing");
            std::sync::Arc::new(crate::raptors::sports_ledger::NoSportsCatalog)
        }
    }
}

/// Polymarket US has no catalog adapter yet, so its ledger records nothing and
/// every sports consumer idles with "no bookmaker line".
///
/// Deliberately an empty catalog rather than a missing one: the ledger runs, the
/// telemetry reports zero coverage, and the gap is visible instead of the raptor
/// simply not existing on this venue. Its discovery and settlement both need the
/// SIGNED gateway client, and one detail is still unverified — which leg of a
/// moneyline is `long`, and whether the market record names the team — which is why
/// it is not guessed at here.
#[cfg(feature = "us_retail")]
pub fn sports_catalog() -> std::sync::Arc<dyn crate::raptors::sports_ledger::SportsCatalog> {
    // Connects lazily: the ledger spawns before the trading venue exists, and this
    // selector is sync while `UsRetailVenue::connect` is not. Without credentials or
    // a reachable gateway the catalog answers nothing, which shows as zero coverage
    // in the telemetry rather than failing at boot.
    std::sync::Arc::new(crate::venues::us::sports::UsSportsCatalog::new(
        std::sync::Arc::new(reqwest::Client::new()),
    ))
}

/// [B106] Whether a taker order may be priced at a tenth of a cent near the
/// extremes (above $0.90, below $0.10). Kalshi's crypto markets quote a
/// `tapered_deci_cent` ladder there and its order path sends four decimals.
/// Polymarket International's order path rounds every price to a whole cent
/// (`intl/orders.rs`), and Polymarket US is treated as cents until a market
/// record says otherwise, so a 0.995 limit would go out as $1.00 or $0.99.
#[cfg(feature = "kalshi")]
pub const SUB_CENT_TAKER_PRICES: bool = true;
#[cfg(not(feature = "kalshi"))]
pub const SUB_CENT_TAKER_PRICES: bool = false;

/// [E132] The Closing Sniper's default entry window: entries only in this many
/// seconds before a 15-minute market closes. Polymarket International prices a
/// settled favorite at 0.99 or better, often with no ask at all, well before the
/// last five minutes, so its 0.97-0.98 band is only reachable earlier; the demo
/// box saw no in-band ask in the last 300 s across its first ~40 windows
/// (2026-12-17). Kalshi's books sit in the band late, and there a longer window
/// only adds time for a reversal.
#[cfg(feature = "intl_clob")]
pub const SNIPER_WINDOW_SECS: i64 = 600;
#[cfg(not(feature = "intl_clob"))]
pub const SNIPER_WINDOW_SECS: i64 = 300;

/// [E132] The Closing Sniper's default hold: how long the favorite's bid must
/// have held at or above the hold floor before it buys. A replay of two hours of
/// Polymarket International BTC 15-minute books (2026-12-17, 7 windows) found the
/// favorite crosses 0.97-0.98 in under a minute and then sits at 0.99 or better
/// with no ask: a 120 s hold bought in 0 of 7 windows, 30 s in 4 of 7, at the
/// same band. Kalshi keeps the longer hold its live record was earned under.
#[cfg(feature = "intl_clob")]
pub const SNIPER_HOLD_SECS: i64 = 30;
#[cfg(not(feature = "intl_clob"))]
pub const SNIPER_HOLD_SECS: i64 = 120;

/// Whether this venue publishes the hourly crypto markets' history (settled
/// results and per-minute quotes) that GBoost plan B's training store can be
/// backfilled from through [`fetch_hourly_history`]. Kalshi does (public
/// candlesticks, `kalshi::history`). Polymarket International's history comes
/// through the trainer's own Gamma and CLOB fetch, which predates this and is
/// not routed here; Polymarket US publishes none, so its store is written live
/// by the venue loop's recorder.
#[cfg(feature = "kalshi")]
pub fn publishes_hourly_history() -> bool { true }
#[cfg(not(feature = "kalshi"))]
pub fn publishes_hourly_history() -> bool { false }

/// The hourly market of `underlying` that opened at `window_start` (unix
/// seconds), from the venue's public history, as of `now`. `spot_at_open` is
/// the underlying's price at the open where the caller has it: the market is
/// then the strike nearest it, the at-the-money market the squadron flies
/// ([B114]); without it, the hour's most-traded strike.
#[cfg(feature = "kalshi")]
pub async fn fetch_hourly_history(underlying: &str, window_start: i64, now: i64, spot_at_open: Option<f64>) -> Result<core::HistoryFetch, String> {
    kalshi::history::fetch_hourly_history(underlying, window_start, now, spot_at_open).await
}
#[cfg(not(feature = "kalshi"))]
pub async fn fetch_hourly_history(_underlying: &str, _window_start: i64, _now: i64, _spot_at_open: Option<f64>) -> Result<core::HistoryFetch, String> {
    Ok(core::HistoryFetch::NoMarket)
}

/// The per-minute quotes of one known market (`market_ref` is the venue's own
/// name for it, the record's slug) over the hour from `window_start`, so a record
/// written live before asks were recorded can be given them.
#[cfg(feature = "kalshi")]
pub async fn fetch_hourly_quotes(underlying: &str, market_ref: &str, window_start: i64) -> Result<Vec<core::HistoryQuote>, String> {
    kalshi::history::fetch_quotes(underlying, market_ref, window_start).await
}
#[cfg(not(feature = "kalshi"))]
pub async fn fetch_hourly_quotes(_underlying: &str, _market_ref: &str, _window_start: i64) -> Result<Vec<core::HistoryQuote>, String> {
    Ok(Vec::new())
}

/// The price grid a taker order on a crypto market is accepted on around
/// `price`, and so the finest limit the order path can send there.
///
/// Kalshi's crypto markets quote the `tapered_deci_cent` ladder: the
/// `price_ranges` record on KXBTC15M-26NOV250830-30 (read 2026-11-25) is step
/// 0.0010 from 0 to 0.10, 0.0100 from 0.10 to 0.90 and 0.0010 from 0.90 to 1.
/// A limit rounded past the venue's step fills whatever arrives up to it: the
/// closing sniper's buys at 0.980-0.985 went out at the next whole cent, 0.99,
/// and 9 of 145 fills landed at 0.9853-0.9872, above the script's cap
/// (2026-11-20..25). Polymarket International and Polymarket US price orders
/// in whole cents everywhere (see `SUB_CENT_TAKER_PRICES`).
pub fn taker_price_step(price: Decimal) -> Decimal {
    if SUB_CENT_TAKER_PRICES && (price < dec!(0.10) || price > dec!(0.90)) { dec!(0.001) } else { dec!(0.01) }
}

/// The price grid the venue's sports game markets quote on.
///
/// Distinct from `helpers::price`'s hard-coded cent grid, which is the crypto
/// markets' tick. It matters for a post-only order: a price off the grid is
/// rejected ("Price breaks minimum tick size rule"), and rounding to the wrong
/// grid either crosses the book or gives away ticks.
///
/// Polymarket International's sports moneylines quote a thousandth (measured on
/// MLB books carrying $250k-$560k, 2026-09-09). Kalshi quotes whole cents —
/// `price_ranges` on a live `KXMLBGAME` market reports `step 0.0100`, which is
/// why a thousandth-grid ask would be refused there.
#[cfg(feature = "intl_clob")]
pub fn sports_tick_size() -> Decimal { dec!(0.001) }

/// Kalshi's grid is a whole cent.
#[cfg(feature = "kalshi")]
pub fn sports_tick_size() -> Decimal { dec!(0.01) }

/// Polymarket US quotes on the gateway's own price scale; a cent until a market
/// record is captured that says otherwise.
#[cfg(feature = "us_retail")]
pub fn sports_tick_size() -> Decimal { dec!(0.01) }

/// What a RESTING maker order costs on this venue's sports game markets, as a
/// coefficient on the same quadratic the taker schedule uses. Negative is a rebate.
///
/// Bookline's entire thesis is that a resting maker pays nothing and settlement is
/// free, which flips its break-even from a taker's +1.75 points to -0.69. That is
/// true on Polymarket International and better than true on Polymarket US, and it
/// is FALSE on Kalshi: every game series in the shipped list reports
/// `fee_type: "quadratic_with_maker_fees"` (checked live 2026-09-26 against
/// `KXNFLGAME`, `KXNBAGAME`, `KXMLBGAME`, `KXNHLGAME`, `KXEPLGAME`, `KXATPMATCH`),
/// so a maker is charged a quarter of the taker coefficient. Kalshi still has a
/// thesis because its cent grid forces 2c spreads, but a thin one, and on a 1c
/// Kalshi book it is close to a coin flip.
///
/// Any simulated record that treats the maker leg as free would therefore be
/// inflated on Kalshi, which is why this is a venue fact and not a constant.
#[cfg(feature = "intl_clob")]
pub fn sports_maker_fee_rate() -> Decimal { Decimal::ZERO }

/// Kalshi charges makers a quarter of the taker coefficient on its game series.
/// `fee_multiplier` scales it per series (MLB ships 0.5); this is the unscaled
/// figure, and the Kalshi adapter applies the multiplier when it has the series
/// record in hand.
#[cfg(feature = "kalshi")]
pub fn sports_maker_fee_rate() -> Decimal { dec!(0.0175) }

/// Polymarket US neither charges nor pays a maker below $10M of 30-day maker
/// volume. Its maker rebate (-0.0035 to -0.0104) is tiered from there
/// (docs.polymarket.us/fees, 2026-11-06); before that every maker was paid
/// -0.0125, which DRADIS assumed until 1.8.0. Zero, the Tier 1 figure, is what
/// an operator of this engine pays: a gate counting a rebate the account never
/// receives would price resting bids too generously.
#[cfg(feature = "us_retail")]
pub fn sports_maker_fee_rate() -> Decimal { Decimal::ZERO }

/// Cancel every resting order the VENUE reports, before trading begins.
///
/// A crashed or restarted session leaves its GTC orders working. Polymarket
/// International has swept them at startup since the beginning (`main.rs`), but
/// Kalshi and Polymarket US relied on `OrderLifecycle::cancel_all`, which drains
/// an in-memory tracked list — and that list is empty in a fresh process. So a
/// previous session's resting order survived the restart, could fill with nothing
/// watching it, and arrived later as a chain-adopted position with no entry of its
/// own: real money in a position no strategy had decided to hold.
///
/// Asks the venue what is actually open rather than trusting local state, which is
/// the whole point — local state is what was lost. A venue with no open-orders
/// surface returns an empty list and this is a no-op.
///
/// Failures are logged and never fatal. Refusing to start because a cancel failed
/// would leave the same orders working with no engine at all, which is strictly
/// worse than starting and reconciling.
/// `simulating` is passed by the caller (from `dynamic_config::ghosting_now()`)
/// rather than read from process globals in here, so the gate below — a shipped
/// v1.0.9 promise — is pinned by tests instead of depending on global state no
/// test can safely mutate.
pub async fn cancel_leftover_orders_at_startup<V: core::Execution + ?Sized>(
    venue: &V,
    simulating: bool,
) {
    // NEVER cancel while simulating.
    //
    // The sweep cannot tell its own leftovers from the account's other orders —
    // Kalshi lists the whole account with no filter by series, ticker or client
    // order id. A Kalshi or Polymarket US account is a RETAIL account that a
    // human also uses. (This comment used to add that the self-custody intl
    // wallet was fine "because nothing else trades it" — disproved in production
    // on 2026-09-01, when a ghost-mode restart ran the intl legacy sweep against
    // a wallet the operator also trades by hand. The intl paths now carry the
    // same gate: `squadron::cancel_all_orders_unless_simulating`.)
    //
    // So consider the AMI's default first-run posture: a customer connects their
    // personal account to evaluate DRADIS, ghost mode is on, the engine will never
    // place a real order — and the first thing it does is cancel every order they
    // placed by hand. Worse, it repeats on every watchdog restart. Simulating is a
    // promise not to touch the account, and cancelling is touching it.
    //
    // The cost of this gate is real and accepted: a leftover from a previous LIVE
    // session is not swept if the operator restarts into ghost. It is reported
    // instead, so the operator can act, and it is swept the moment they run live.
    if simulating {
        match venue.open_orders().await {
            Ok(open) if !open.is_empty() => tracing::warn!(
                "👻 Startup cancel skipped in ghost mode — {} resting order(s) on this account were LEFT ALONE. \
                 If any belong to a previous live DRADIS session, run live once to sweep them, or cancel them on the venue.",
                open.len(),
            ),
            _ => tracing::info!("👻 Startup cancel skipped — simulating, so the account is not touched"),
        }
        return;
    }

    let open = match venue.open_orders().await {
        Ok(o) => o,
        Err(e) => {
            // Says "unchecked", never "clean". A venue that cannot list its open
            // orders has not told us there are none.
            tracing::warn!("⚠️ Startup cancel SKIPPED — could not list open orders ({e}). \
                            Any order left working by a previous session is still live and \
                            unmanaged until its market is next traded.");
            return;
        }
    };
    if open.is_empty() {
        tracing::info!("✅ Startup cancel: no leftover orders from a previous session");
        return;
    }
    tracing::info!("🧹 Startup cancel: {} leftover order(s) from a previous session", open.len());
    let mut failed = 0usize;
    for ord in &open {
        if let Err(e) = venue.cancel(ord.order_id.clone()).await {
            failed += 1;
            tracing::warn!("⚠️ Startup cancel failed for {} ({}): {e}", ord.order_id, ord.market);
        }
    }
    if failed == 0 {
        tracing::info!("✅ Startup cancel complete ({} order(s))", open.len());
    } else {
        tracing::error!(
            "❌ Startup cancel: {}/{} order(s) could not be cancelled — they are still working on the venue",
            failed, open.len(),
        );
    }
}

/// Venue-neutral order lifecycle engine (Option C). Compiled for every venue;
/// US drives it today, intl migrates onto it next.
pub mod lifecycle;

/// [B166] The per-viper pause after an order, for the same two loops.
#[cfg_attr(feature = "intl_clob", allow(dead_code))]
pub mod pause;

/// [B183] Orders whose answer was lost, and the hold on buying more until the
/// venue says what became of them. Used by all three trade loops; Polymarket
/// International has no lookup by order, so part of it is unused there.
#[cfg_attr(feature = "intl_clob", allow(dead_code))]
pub mod journal;
pub mod unknown;

/// [B79] Rebuilds a squadron's in-memory positions from its open rows. Used by
/// the Kalshi and Polymarket US loops; Polymarket International rebuilds its own
/// from the wallet.
#[cfg_attr(feature = "intl_clob", allow(dead_code))]
pub mod restore;

/// Venue-neutral deployment-queue consumer, shared by every venue that accepts
/// operator-deployed squadrons.
pub mod deployment;

// ── [E130] Strike ladders for `ctx.watch` ────────────────────────────────────
//
// Each venue lists the hourly "above" ladder its own way (Kalshi's `KX…D`
// series, Polymarket International's hourly above-event, Polymarket US's crypto
// listing) and streams it on its own feed. These two functions are the whole
// venue surface; `vipers::scripted::watch` does the rest.

#[cfg(any(feature = "kalshi", feature = "us_retail"))]
type WatchVenue = std::sync::Arc<ActiveVenue>;

#[cfg(any(feature = "kalshi", feature = "us_retail"))]
static WATCH_VENUE: std::sync::OnceLock<WatchVenue> = std::sync::OnceLock::new();

/// Hand `ctx.watch` the trading venue's client (Kalshi and Polymarket US need
/// the signed client to list and stream; International reads public data).
#[cfg(any(feature = "kalshi", feature = "us_retail"))]
pub fn register_watch_venue(venue: WatchVenue) {
    let _ = WATCH_VENUE.set(venue);
}

/// Does the venue's book feed subscribe one market at a time? Then a watched
/// ladder's window moves rung by rung (a market re-subscribed while still held
/// gets no fresh book); otherwise one connection carries the whole window and
/// is replaced when it moves.
#[cfg(feature = "kalshi")]
pub const LADDER_FEED_PER_RUNG: bool = false;
#[cfg(not(feature = "kalshi"))]
pub const LADDER_FEED_PER_RUNG: bool = true;

/// The hourly "above" ladder for `asset` closing at `close`. Empty when the
/// venue lists none for that coin and hour.
pub async fn hourly_ladder(asset: &str, close: chrono::DateTime<chrono::Utc>) -> anyhow::Result<Vec<core::LadderListing>> {
    #[cfg(feature = "intl_clob")]
    { intl::watch::hourly_ladder(asset, close).await }
    #[cfg(feature = "kalshi")]
    {
        let Some(v) = WATCH_VENUE.get() else { anyhow::bail!("the Kalshi venue is not connected yet") };
        kalshi::watch::hourly_ladder(v, asset, close).await
    }
    #[cfg(feature = "us_retail")]
    {
        let Some(v) = WATCH_VENUE.get() else { anyhow::bail!("the Polymarket US venue is not connected yet") };
        us::watch::hourly_ladder(v, asset, close).await
    }
}

/// Stream `rungs`' books until `cancel`; updates land in `book_clock`.
pub fn spawn_ladder_feed(rungs: &[core::LadderListing], cancel: tokio_util::sync::CancellationToken) -> anyhow::Result<()> {
    #[cfg(feature = "intl_clob")]
    { intl::watch::spawn_feed(rungs, cancel); Ok(()) }
    #[cfg(feature = "kalshi")]
    {
        let Some(v) = WATCH_VENUE.get() else { anyhow::bail!("the Kalshi venue is not connected yet") };
        kalshi::watch::spawn_feed(v, rungs, cancel);
        Ok(())
    }
    #[cfg(feature = "us_retail")]
    {
        let Some(v) = WATCH_VENUE.get() else { anyhow::bail!("the Polymarket US venue is not connected yet") };
        us::watch::spawn_feed(v, rungs, cancel);
        Ok(())
    }
}

#[cfg(feature = "intl_clob")]
pub mod intl;

#[cfg(feature = "us_retail")]
pub mod us;

#[cfg(feature = "kalshi")]
pub mod kalshi;

// ── Compile-time venue selection (D3) ────────────────────────────────────────

/// The concrete venue this binary was compiled for. Resolves to a single type
/// so all call sites monomorphise to static dispatch with zero vtable cost.
#[cfg(feature = "intl_clob")]
pub type ActiveVenue = crate::venues::intl::IntlClobVenue;

#[cfg(feature = "us_retail")]
pub type ActiveVenue = crate::venues::us::UsRetailVenue;

#[cfg(feature = "kalshi")]
pub type ActiveVenue = crate::venues::kalshi::KalshiVenue;

#[cfg(any(
    all(feature = "intl_clob", feature = "us_retail"),
    all(feature = "intl_clob", feature = "kalshi"),
    all(feature = "us_retail", feature = "kalshi"),
))]
compile_error!("Pick exactly one venue: intl_clob OR us_retail OR kalshi");

#[cfg(not(any(feature = "intl_clob", feature = "us_retail", feature = "kalshi")))]
compile_error!("Pick a venue: --features intl_clob | us_retail | kalshi");


#[cfg(test)]
mod fee_ceiling_tests {
    use super::taker_fee_ceiling_bps;
    use rust_decimal_macros::dec;

    /// Kalshi's trader has always carried its 0.07 schedule as a 175 bps
    /// per-contract ceiling (`KALSHI_FEE_BPS`). The shared derivation must land
    /// on the same figure, or the two venues would describe the same schedule
    /// in two units.
    #[test]
    fn the_kalshi_ceiling_is_reproduced_from_its_rate() {
        assert_eq!(taker_fee_ceiling_bps(dec!(0.07)), 175);
    }

    /// Polymarket International's published sports rate (`feeSchedule.rate`
    /// 0.05 on every `sports_fees_v3` market, checked live 2026-09-09) becomes a
    /// 125 bps ceiling: 1.25¢ per share at the $0.50 peak.
    #[test]
    fn the_published_sports_rate_becomes_its_per_share_ceiling() {
        assert_eq!(taker_fee_ceiling_bps(dec!(0.05)), 125);
        assert_eq!(taker_fee_ceiling_bps(dec!(0.04)), 100);
    }

    /// No schedule, no ceiling — and a negative rate is not a schedule.
    #[test]
    fn a_free_market_has_a_zero_ceiling() {
        assert_eq!(taker_fee_ceiling_bps(dec!(0)), 0);
        assert_eq!(taker_fee_ceiling_bps(dec!(-0.05)), 0);
    }

    /// Polymarket US publishes its Tier 1 rate, 0.095, on every market
    /// (`feeCoefficient`, checked live 2026-11-09): a 237 bps ceiling. Before
    /// 2026-11-06 it was 0.06, a 150 bps ceiling. A market that
    /// publishes nothing takes the venue-wide rate and says so; a published
    /// zero is a free market and stays zero rather than being "corrected".
    #[test]
    fn a_published_coefficient_wins_and_a_missing_one_falls_back_to_the_venue() {
        use super::published_or_venue_fee_bps;
        assert_eq!(published_or_venue_fee_bps(Some(dec!(0.06)), dec!(0.07)), (150, true));
        assert_eq!(published_or_venue_fee_bps(None, dec!(0.06)), (150, false));
        assert_eq!(published_or_venue_fee_bps(Some(dec!(0)), dec!(0.06)), (0, true));
    }
}

#[cfg(test)]
mod startup_sweep_gate_tests {
    use super::core::{Execution, Fill, OpenOrder, OrderId, OrderIntent, Position, Side, TimeInForce};
    use crate::venues::core::MarketId;
    use anyhow::Result;
    use async_trait::async_trait;
    use rust_decimal_macros::dec;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Venue double for the startup sweep: serves a fixed open-orders list and
    /// counts cancels. Everything the sweep must never touch panics, so a
    /// regression that starts placing or flattening from this path fails loudly
    /// rather than passing by accident.
    struct CountingVenue {
        open: Vec<OpenOrder>,
        cancels: AtomicUsize,
    }

    #[async_trait]
    impl Execution for CountingVenue {
        // Explicit rather than inherited: the trait has no defaults for these, so
        // a venue (or a mock) that cannot answer has to say so in code. That is
        // what stops a real venue silently falling through to "book unknown" and
        // refusing every Helm intent at runtime.
        async fn best_bid(&self, _market: &MarketId) -> Result<Option<rust_decimal::Decimal>> {
            Ok(None)
        }
        async fn market_facts(&self, _market: &MarketId) -> Result<Option<crate::venues::core::MarketFacts>> {
            Ok(None)
        }

        async fn place_order(&self, _: OrderIntent) -> Result<Fill> {
            unreachable!("the startup sweep must never place an order")
        }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> Result<[Fill; 2]> {
            unreachable!("the startup sweep must never place an order")
        }
        async fn cancel(&self, _: OrderId) -> Result<()> {
            self.cancels.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        async fn collateral(&self) -> Result<rust_decimal::Decimal> {
            unreachable!("the startup sweep does not read collateral")
        }
        async fn positions(&self) -> Result<Vec<Position>> {
            unreachable!("the startup sweep does not read positions")
        }
        async fn open_orders(&self) -> Result<Vec<OpenOrder>> {
            Ok(self.open.clone())
        }
    }

    fn resting_order(id: &str) -> OpenOrder {
        OpenOrder {
            order_id: OrderId(id.to_string()),
            market: MarketId::new("mkt-1"),
            side: Side::Buy,
            price: dec!(0.42),
            original_qty: dec!(10),
            filled_qty: dec!(0),
            tif: TimeInForce::Gtc,
            pair_market: None,
        }
    }

    /// The v1.0.9 release-note promise, pinned: "Neither of those runs while
    /// simulating now." On 2026-09-01 at 21:52 a production ghost-mode restart
    /// issued a real account-wide cancel through the intl legacy path this
    /// sweep's gate never covered — the gate itself must stay exactly this
    /// strict: a simulating startup lists the account (reporting is allowed)
    /// but cancels NOTHING, however many orders are resting.
    #[tokio::test]
    async fn a_simulating_startup_reports_leftover_orders_but_cancels_none() {
        let venue = CountingVenue {
            open: vec![resting_order("ord-1"), resting_order("ord-2")],
            cancels: AtomicUsize::new(0),
        };
        super::cancel_leftover_orders_at_startup(&venue, true).await;
        assert_eq!(venue.cancels.load(Ordering::SeqCst), 0,
            "simulating is a promise not to touch the account");
    }

    /// The other half of the v1.0.9 decision must survive too: a LIVE startup
    /// still asks the venue what is open and sweeps every leftover, because a
    /// crashed session's GTC orders are exactly what local state cannot know.
    #[tokio::test]
    async fn a_live_startup_still_sweeps_every_leftover_order() {
        let venue = CountingVenue {
            open: vec![resting_order("ord-1"), resting_order("ord-2")],
            cancels: AtomicUsize::new(0),
        };
        super::cancel_leftover_orders_at_startup(&venue, false).await;
        assert_eq!(venue.cancels.load(Ordering::SeqCst), 2,
            "a live startup must sweep all leftovers the venue reports");
    }
}


#[cfg(test)]
mod taker_fee_headroom_tests {
    use super::{taker_fee_headroom, taker_fee_rate};
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    /// The reserve is the fee as a share of spend: `rate * (1 - ask)`.
    #[test]
    fn the_reserve_is_the_fee_share_of_spend_at_this_ask() {
        assert_eq!(taker_fee_headroom(dec!(0.50), 1000), Decimal::ONE + taker_fee_rate() * dec!(0.50),
            "crypto: the venue's own rate, not the 1000-bps ceiling");
        assert_eq!(taker_fee_headroom(dec!(0.50), 125), dec!(1.025), "sports 0.05 at $0.50");
        assert_eq!(taker_fee_headroom(dec!(0.50), 100), dec!(1.02),  "politics 0.04 at $0.50");
        assert_eq!(taker_fee_headroom(dec!(0.50), 0), Decimal::ONE,  "a free market reserves nothing");
        assert_eq!(taker_fee_headroom(Decimal::ZERO, 1000), Decimal::ONE, "no usable ask, no reserve");
        assert_eq!(taker_fee_headroom(Decimal::ONE, 1000), Decimal::ONE);
    }

    /// The property the reserve exists for: order plus the fee actually
    /// charged never exceeds the trade size, at any price. Basis documents the
    /// failure if it does: a "not enough balance" rejection from the venue.
    #[test]
    fn order_plus_charged_fee_never_exceeds_the_trade_size() {
        let trade = dec!(4);
        for bps in [1000u32, 125, 100] {
            let rate = super::charged_fee_rate(bps);
            for cents in 2..=98 {
                let ask = Decimal::new(cents, 2);
                let shares = trade / taker_fee_headroom(ask, bps) / ask;
                let cost = shares * ask + rate * ask * (Decimal::ONE - ask) * shares;
                assert!(cost <= trade + dec!(0.0000001), "bps {bps} ask {ask}: cost {cost} > {trade}");
            }
        }
    }

    /// Both alternatives were wrong, in opposite directions.
    ///
    /// The old reserve read the crypto path's 1000 bps as a flat 10%, spending
    /// several percent less than the configured size. A flat 1.75% (the 175-bps
    /// ceiling of the real coefficient) is the fee share only at $0.75, so it
    /// under-reserves every cheaper contract and the order plus its fee would
    /// exceed the trade size.
    #[test]
    fn neither_a_flat_ten_percent_nor_a_flat_one_point_seven_five_is_right() {
        let (trade, ask) = (dec!(4), dec!(0.65));
        let old = trade / dec!(1.10) / ask;
        let new = trade / taker_fee_headroom(ask, 1000) / ask;
        assert!(new > old, "the real fee sizes up from the old flat 10%");

        let cheap = dec!(0.20);
        let rate = super::charged_fee_rate(1000);
        let flat = trade / dec!(1.0175) / cheap;
        let cost_flat = flat * cheap + rate * cheap * (Decimal::ONE - cheap) * flat;
        assert!(cost_flat > trade, "a flat 1.75% overspends at $0.20: {cost_flat}");
    }
}

#[cfg(test)]
mod b171_settlement_basis_tests {
    /// [B171] Each venue's settlement currency and strike source, pinned: dollars
    /// on Kalshi (CF Benchmarks) and Polymarket International (Chainlink), the
    /// quote asset on Polymarket US until its rules say otherwise.
    #[test]
    fn each_venue_settles_in_its_index_currency() {
        use crate::raptors::price::MarkDenomination;
        let (d, chainlink) = (super::settlement_denomination(), super::settles_on_chainlink());
        #[cfg(feature = "intl_clob")]
        assert_eq!((d, chainlink), (MarkDenomination::Usd, true));
        #[cfg(feature = "kalshi")]
        assert_eq!((d, chainlink), (MarkDenomination::Usd, false));
        #[cfg(feature = "us_retail")]
        assert_eq!((d, chainlink), (MarkDenomination::QuoteAsset, false));
    }
}
