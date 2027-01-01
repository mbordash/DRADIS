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

//! Anchor: a market-anchored gamma viper for hourly crypto markets.
//!
//! # Thesis
//!
//! An hourly binary settles on an index the engine never sees (CF Benchmarks on
//! Kalshi, Chainlink on Polymarket), and late in the hour a $15 error in the
//! level is a quarter of the remaining sigma, so a model that prices the market
//! from an external feed plus a fixed basis is noise exactly where the gamma is.
//! Measured on 75 recorded Kalshi hours (337,549 prints), such a model called
//! prints cheap that then won 38% against a 47% price. The market's own price is
//! the better estimate of the level.
//!
//! What the market is slow at is the MOVE. So this viper takes the level from the
//! market and the move from the feed: it reads the index level the market's own
//! mid implies (`implied_basis`), keeps a rolling median of those readings from
//! one to ten minutes ago as the anchor, and prices the contract from the feed's
//! move since then through the contract's own gamma. Prints that model called
//! four cents cheap, bought and held to settlement, returned +2.8c per contract
//! against −3.4c for the prints it called expensive; the edge sat in minutes 30
//! to 45, within one sigma of the strike, on the 0.20 to 0.60 side. A resting
//! take-profit erased it, so the default exit is settlement and nothing else;
//! the exit dial below is the operator's override, tested live.
//!
//! # Venue neutrality
//!
//! Every input is in `StrategyContext`: the oracle spot (already in the venue's
//! settlement denomination, `venues::settlement_denomination`), the market's
//! strike (`MarketConfig::strike_price`, filled by every venue's trader), the
//! book, the close time, and the taker fee through `venues::taker_fee_per_share`.
//! The anchor absorbs whatever offset sits between the feed and the venue's
//! index, which is what makes the same code honest on all three venues. Nothing
//! here names a venue; `vipers::venue_agnostic_guard` enforces that.
//!
//! # Order management
//!
//! The entry is a taker buy of the cheap side at the ask, sent to the squadron's
//! dispatcher as `StrategySignal::Entry` with a fill-and-kill order, exactly as
//! GBoost and FairValue send theirs. The dispatcher decides what that means: in
//! ghost mode it records a simulated fill, otherwise it places the venue order.
//! Nothing here knows the difference. With the exit dial off (the default) the
//! position rides to settlement, where the venue's own settlement sweep books
//! the result at $1.00 or $0.00 against this strategy.
//!
//! # The exit dial
//!
//! `anchor_exit_enabled` turns on a taker sale at the bid, sent as
//! `StrategySignal::Exit`, when the sale is a profit net of both fees and either
//! the gain reaches `anchor_take_profit_pct` or the bid net of the exit fee beats
//! the model's live fair value by `anchor_exit_fair_edge` (`exit_decision`). A
//! position never in profit still rides to settlement. Added in 1.5.7 after a
//! live hold ran to +140% and settled at zero. Whether the dial is on or off,
//! each fill's best bid while held is written to its ledger row (`peak_bid`),
//! so the two postures can be compared on the same trades. A holding sold
//! before its close, by this dial or by the operator, is scored on the ledger
//! from the trade list and never booked again at settlement.
//!
//! # The ledger
//!
//! Every fill is also written to the `anchor_shadow` ledger with the model's
//! reading at the moment of the signal (fair, anchor, sigma, z, seconds to
//! close, depth), which the trade list cannot hold and the go/no-go in
//! `docs/spikes/sideways-regime-spike.md` section 5 is computed from. Beside it
//! runs the control lane: the side the model calls EXPENSIVE by the entry
//! margin, recorded on every tick inside the gates and settled the same way,
//! never bought. If the control lane does not lose, the entry lane's gains are
//! the market drifting, not the model knowing.
//!
//! # Simulated settlements
//!
//! A simulated position held through an hourly close has no settlement path in
//! the loops: the Polymarket International patrol clears an expiring market's
//! simulated rows at rotation unscored, and the Kalshi and Polymarket US loops
//! leave them in place. So in ghost mode this viper books its own: the sweep
//! asks the venue's installed resolver (`venues::core::resolve_leg`) what each
//! filled entry settled at and books it through the shared simulated-settlement
//! path (`helpers::ghost_settlement`), or from the ledger when the loop has
//! already dropped the position. A real position is never touched by that path;
//! the venue sweep owns it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use tracing::{debug, info, warn};

use crate::config;
use crate::helpers::db::{ANCHOR_LANE_CONTROL, ANCHOR_LANE_ENTRY, ANCHOR_LANE_FAVORED, ANCHOR_LANE_FAVORED_CTRL, ANCHOR_LANE_PAPER, ANCHOR_LANE_SNAPSHOT};
use crate::helpers::dynamic_config::DynamicConfig;
use crate::helpers::volatility::norm_cdf;
use crate::orchestrator::strategy::{Strategy, StrategyContext};
use crate::state::{OrderParams, PositionKey, StrategySignal, StrategyStatus};
use crate::venues::core::{MarketId, TimeInForce};

pub const STRATEGY_NAME: &str = "AnchorStrategy";
/// Taxonomy kind id (`viper_kind.id`), the Control Tower card's `statusKey`.
pub const KIND: &str = "anchor";

/// Oracle samples feeding the realized-vol estimate are taken this often. The
/// spike's backtest used five-second Binance returns over the trailing hour.
const SIGMA_SAMPLE_SECS: i64 = 5;
/// Length of the realized-vol window.
const SIGMA_WINDOW_SECS: i64 = 3600;
/// Fewest returns the vol estimate is read from; below this the viper is warming
/// up. 200 five-second returns is about seventeen minutes after process start.
const SIGMA_MIN_RETURNS: usize = 200;
/// Implied-basis samples are taken from the book this often.
const ANCHOR_SAMPLE_SECS: i64 = 5;
/// A basis sample is only taken from a mid in this band: outside it the inverse
/// normal is steep and a one-tick spread moves the implied level by hundreds of
/// dollars. The backtest sampled 0.15 to 0.85 and nothing else.
const ANCHOR_SAMPLE_MID_LO: f64 = 0.15;
const ANCHOR_SAMPLE_MID_HI: f64 = 0.85;
/// Widest YES spread a basis sample is read through. A torn book has no mid.
const ANCHOR_SAMPLE_MAX_SPREAD: f64 = 0.06;
/// A snapshot older than this is not a book.
const MAX_SNAPSHOT_AGE_SECS: i64 = 15;
/// The ledger sweep runs this often; the patrol ticks far faster than a
/// settlement arrives.
const SWEEP_SECS: u64 = 10;
/// How long an entry signal waits for its fill to show in the position map
/// before it is forgotten, and how long the same side is not asked for again.
/// A fill-and-kill order that did not fill leaves no position and arms no
/// cooldown in the loop, so without this gate the viper would resend on every
/// 50 ms tick while the snapshot showed depth.
const PENDING_FILL_SECS: u64 = 30;
/// A position still provisional this long after its order is treated as filled
/// for the ledger: a phantom is removed within seconds, and a fill whose venue
/// confirmation arrived before the position was recorded never confirms at all.
const PROVISIONAL_LEDGER_SECS: u64 = 60;
/// How often one closed market is asked for its resolution.
const SHADOW_PROBE_SECS: u64 = 60;
/// A row still unresolved this long after its close is written off unscored.
const SHADOW_GIVE_UP_SECS: i64 = 86_400;
/// Throttle on the gate lines this viper writes to the log.
const GATE_LOG_INTERVAL_SECS: u64 = 300;
/// How often the lane summary on the viper card is refreshed from the ledger.
const SUMMARY_REFRESH_SECS: u64 = 60;
/// √(seconds in a year): per-√second sigma times this is the annualized figure.
const ANNUALIZE: f64 = 5_615.692_3;

// ─── Model ───────────────────────────────────────────────────────────────────

/// Inverse of the standard normal CDF (Acklam's rational approximation,
/// relative error below 1.2e-9). Clamped away from 0 and 1, where the mid band
/// above keeps every caller anyway.
pub fn norm_ppf(p: f64) -> f64 {
    const A: [f64; 6] = [-3.969683028665376e+01, 2.209460984245205e+02, -2.759285104469687e+02,
        1.383577518672690e+02, -3.066479806614716e+01, 2.506628277459239e+00];
    const B: [f64; 5] = [-5.447609879822406e+01, 1.615858368580409e+02, -1.556989798598866e+02,
        6.680131188771972e+01, -1.328068155288572e+01];
    const C: [f64; 6] = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e+00,
        -2.549732539343734e+00, 4.374664141464968e+00, 2.938163982698783e+00];
    const D: [f64; 4] = [7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e+00,
        3.754408661907416e+00];
    let p = p.clamp(1e-9, 1.0 - 1e-9);
    let p_low = 0.02425;
    if p < p_low {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p > 1.0 - p_low {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    }
}

/// Realized vol per √second from an irregularly spaced oracle series:
/// √(Σ r² / Σ Δt), the per-second variance of log returns. `None` with fewer
/// than `min_returns` returns.
pub fn sigma_from_samples(samples: &VecDeque<(i64, f64)>, min_returns: usize) -> Option<f64> {
    if samples.len() < min_returns.max(2) + 1 { return None; }
    let (mut sum_sq, mut sum_dt) = (0.0_f64, 0.0_f64);
    for w in samples.iter().zip(samples.iter().skip(1)) {
        let ((t0, p0), (t1, p1)) = (*w.0, *w.1);
        if p0 > 0.0 && p1 > 0.0 && t1 > t0 {
            let r = (p1 / p0).ln();
            sum_sq += r * r;
            sum_dt += (t1 - t0) as f64;
        }
    }
    if sum_dt <= 0.0 { return None; }
    let sigma = (sum_sq / sum_dt).sqrt();
    (sigma > 0.0).then_some(sigma)
}

/// The feed level minus the level the market's YES mid implies under the normal
/// model: `S − K·exp(Φ⁻¹(mid)·σ·√T)`. Positive when the market prices the index
/// below the feed. One sample of the anchor.
pub fn implied_basis(spot: f64, strike: f64, mid_yes: f64, sigma: f64, secs_left: f64) -> Option<f64> {
    if spot <= 0.0 || strike <= 0.0 || sigma <= 0.0 || secs_left <= 0.0 { return None; }
    if !(ANCHOR_SAMPLE_MID_LO < mid_yes && mid_yes < ANCHOR_SAMPLE_MID_HI) { return None; }
    let implied = strike * (norm_ppf(mid_yes) * sigma * secs_left.sqrt()).exp();
    Some(spot - implied)
}

/// The anchor as read at `now_s`, and what it is made of.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AnchorRead {
    /// Median implied basis over the eligible samples, in the oracle's units.
    pub basis: f64,
    pub samples: usize,
    /// Seconds between the oldest and newest eligible sample.
    pub span_secs: i64,
    /// Interquartile range of the eligible samples, in the oracle's units. A
    /// level reads tight; a feed that moved inside the window while the market
    /// lagged reads wide, because the early samples carry a different offset
    /// from the late ones. Recorded on every ledger row for review.
    pub spread: f64,
}

/// Median of the basis samples aged between `min_age` and `max_age` seconds,
/// when there are at least `min_samples` of them spanning at least
/// `min_span_secs`. A reading from fewer samples or a shorter span is not an
/// anchor, it is a guess, and the viper holds instead.
pub fn anchor_from(
    samples: &VecDeque<(i64, f64)>, now_s: i64,
    min_age_secs: i64, max_age_secs: i64, min_samples: usize, min_span_secs: i64,
) -> Option<AnchorRead> {
    let mut v: Vec<f64> = Vec::new();
    let (mut t_lo, mut t_hi) = (i64::MAX, i64::MIN);
    for &(t, b) in samples {
        let age = now_s - t;
        if age < min_age_secs || age > max_age_secs { continue; }
        v.push(b);
        t_lo = t_lo.min(t);
        t_hi = t_hi.max(t);
    }
    if v.len() < min_samples.max(1) { return None; }
    let span = t_hi - t_lo;
    if span < min_span_secs { return None; }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = v.len();
    let median = if n % 2 == 1 { v[n / 2] } else { 0.5 * (v[n / 2 - 1] + v[n / 2]) };
    // Quartiles want a few points per quarter; below that the full range is the
    // honest spread.
    let spread = if n >= 8 { v[(3 * n) / 4] - v[n / 4] } else { v[n - 1] - v[0] };
    Some(AnchorRead { basis: median, samples: n, span_secs: span, spread })
}

/// How far the oracle moved over the anchor's sample window: the range of the
/// spot samples aged between `min_age` and `max_age` seconds, in the oracle's
/// units. `None` with fewer than two samples in the window. Recorded beside
/// each ledger row so a large offset can be read against the move that made it.
pub fn spot_range_from(samples: &VecDeque<(i64, f64)>, now_s: i64, min_age_secs: i64, max_age_secs: i64) -> Option<f64> {
    let (mut lo, mut hi, mut n) = (f64::INFINITY, f64::NEG_INFINITY, 0usize);
    for &(t, p) in samples {
        let age = now_s - t;
        if age < min_age_secs || age > max_age_secs { continue; }
        lo = lo.min(p);
        hi = hi.max(p);
        n += 1;
    }
    (n >= 2).then_some(hi - lo)
}

/// The model's reading of one market: fair P(YES) from the anchored level, and
/// the distance of that level from the strike in sigmas.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Reading {
    pub fair_yes: f64,
    pub z: f64,
    /// The anchor's offset from the feed in sigmas of the anchor's own sample
    /// window, `|b| / (σ √W · S)` with W the window length. The level the
    /// market implies normally sits within tens of dollars of the feed, under
    /// half a window sigma; an offset of a window sigma or more means the feed
    /// moved inside the sample window and the market lagged it, so the anchor
    /// is the lag and not the level. Scaled by the window the samples span and
    /// not by the time to close, so the same offset reads the same at every
    /// point in the hour.
    pub basis_sigmas: f64,
    /// [E108] The feed's trailing-hour move as a fraction of spot (the price
    /// raptor's 60-minute drift over the oracle price), positive for a rise.
    /// Not part of the model: `reading` leaves it at zero and the caller sets
    /// it, so the drift gate reads the tape and not the anchor.
    pub drift_frac: f64,
}

/// `Φ(ln((S − b)/K) / (σ√T))`, `|ln((S − b)/K)| / (σ√T)` and `|b| / (σ√W·S)`,
/// `W` being the anchor's sample window in seconds.
pub fn reading(spot: f64, strike: f64, basis: f64, sigma: f64, secs_left: f64, window_secs: f64) -> Option<Reading> {
    let level = spot - basis;
    if level <= 0.0 || strike <= 0.0 || sigma <= 0.0 || secs_left <= 0.0 || window_secs <= 0.0 { return None; }
    let d = (level / strike).ln() / (sigma * secs_left.sqrt());
    if !d.is_finite() { return None; }
    Some(Reading { fair_yes: norm_cdf(d), z: d.abs(), basis_sigmas: basis.abs() / (sigma * window_secs.sqrt() * spot), drift_frac: 0.0 })
}

// ─── Gates ───────────────────────────────────────────────────────────────────

/// One side of the book as the gate reads it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SideQuote {
    /// `None` when the venue publishes no ask on this side.
    pub ask: Option<f64>,
    pub ask_depth: f64,
    /// Order-book imbalance on this side, `[-1, 1]`; -1 is an all-offer book.
    pub obi: f64,
}

/// The entry rule's parameters, read from the knobs once per evaluation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Gates {
    pub min_edge: f64,
    pub max_z: f64,
    /// Nearest to the strike the model will trade; zero disables the gate.
    pub min_z: f64,
    /// Largest anchor offset, in sigmas of the anchor's sample window, the
    /// model will trade on; zero disables the gate.
    pub max_basis_sigmas: f64,
    pub min_price: f64,
    pub max_price: f64,
    pub min_secs_to_close: i64,
    pub max_secs_to_close: i64,
    pub contracts: f64,
    pub max_exposure: f64,
    pub obi_adverse_block: f64,
    /// [E108] The trailing-hour drift of the feed, as a fraction of spot,
    /// beyond which a side the drift ran AGAINST is not bought (YES after a
    /// fall, NO after a rise); zero disables the gate. See
    /// `config::ANCHOR_MAX_ADVERSE_DRIFT_PCT`.
    pub max_adverse_drift: f64,
}

impl Gates {
    pub fn from_config(dc: &DynamicConfig) -> Self {
        let f = |d: Decimal| d.to_f64().unwrap_or(0.0);
        Self {
            min_edge: f(dc.anchor_min_edge),
            max_z: f(dc.anchor_max_z),
            min_z: f(dc.anchor_min_z),
            max_basis_sigmas: f(dc.anchor_max_basis_sigmas),
            min_price: f(dc.anchor_min_entry_price),
            max_price: f(dc.anchor_max_entry_price),
            min_secs_to_close: dc.anchor_min_secs_to_close,
            max_secs_to_close: dc.anchor_max_secs_to_close,
            contracts: f(dc.anchor_contracts),
            max_exposure: f(dc.anchor_max_exposure_usdc),
            obi_adverse_block: f(dc.anchor_obi_adverse_block),
            max_adverse_drift: f(dc.anchor_max_adverse_drift_pct),
        }
    }
}

/// [E108] Whether buying this side fades the hour's drift: the feed's
/// trailing-hour move as a fraction of spot (`Reading::drift_frac`, from the
/// price raptor's 60-minute drift) ran against the side by more than
/// `max_adverse_drift`. YES after a fall and NO after a rise are the fades. A
/// cap of zero or an unreadable drift disables the gate.
///
/// Calibrated on the production ledger 2026-10-21 to 2026-11-20 (110 entries,
/// 136 control samples, Binance 1-minute closes): entries WITH the drift made
/// +12.2c per contract (57% won) and entries against it -3.2c (39%); the
/// control lane, drawn from the same moments, split the same way (+11.5c vs
/// -7.5c). A symmetric cap on |drift| was tried first and rejected: the
/// largest-drift buckets were the entry lane's best, so what loses is fading
/// the move, not the move itself.
pub fn fades_drift(is_yes: bool, drift_frac: f64, max_adverse_drift: f64) -> bool {
    if max_adverse_drift <= 0.0 || !drift_frac.is_finite() { return false; }
    let adverse = if is_yes { -drift_frac } else { drift_frac };
    adverse > max_adverse_drift
}

// ─── Entry dwell [E126] ──────────────────────────────────────────────────────

/// A run of clear ticks is continuous only while they keep arriving: a gap
/// longer than this (a tick skipped on the per-strategy timeout, a venue pause)
/// restarts it, or the first clear tick after the gap would buy with no dwell at
/// all, which is the one-clear-tick case the dwell exists for. Ticks are 500 ms
/// on Kalshi and Polymarket US and 50 ms on Polymarket International.
pub const DWELL_GAP_SECS: i64 = 5;

/// `(market key, side)` → `(run began, last clear tick)`, unix seconds.
pub type DwellRuns = HashMap<(String, String), (i64, i64)>;

/// The entry rule picked `side` on this tick: returns when its run of clear
/// ticks began (`now_s` if this is the first, or the last one was more than
/// [`DWELL_GAP_SECS`] ago). The other side's run on the same market is
/// forgotten, since the pick flipped; runs not seen for three hours are pruned
/// on the way (a market lives one).
pub fn dwell_clear_since(runs: &mut DwellRuns, market_key: &str, side: &str, now_s: i64) -> i64 {
    runs.retain(|(mk, s), (_, last)| now_s - *last <= 3 * 3600 && !(mk == market_key && s != side));
    let run = runs.entry((market_key.to_string(), side.to_string())).or_insert((now_s, now_s));
    if now_s - run.1 > DWELL_GAP_SECS { *run = (now_s, now_s); } else { run.1 = now_s; }
    run.0
}

/// No side qualified on this tick: every run on this market starts over.
/// Returns when the earliest broken run began, if there was one, so the caller
/// can say what broke it (the one line that tells an operator whether the
/// dwell is reachable on this book at all).
pub fn dwell_reset(runs: &mut DwellRuns, market_key: &str) -> Option<i64> {
    let mut since: Option<i64> = None;
    runs.retain(|(mk, _), (began, _)| {
        if mk == market_key { since = Some(since.map_or(*began, |s| s.min(*began))); false } else { true }
    });
    since
}

/// Has the run that began at `since_s` lasted `dwell_secs`? Zero or less is
/// off: the first clear tick buys, the posture the record was built on.
pub fn dwell_satisfied(since_s: i64, now_s: i64, dwell_secs: i64) -> bool {
    dwell_secs <= 0 || now_s - since_s >= dwell_secs
}

/// The side the rule would buy, and the reading it would buy it on.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Pick {
    pub is_yes: bool,
    pub ask: f64,
    pub fair: f64,
    /// `fair − ask − fee(ask)`.
    pub edge: f64,
    pub fee: f64,
}

/// Why no side qualified this tick. The label is what the Control Tower shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    OutsideWindow,
    TooFarFromStrike,
    TooCloseToStrike,
    AnchorAdrift,
    NoAsk,
    AskOutsideBand,
    EdgeBelowBar,
    AskTooThin,
    ObiAdverse,
    ExposureCap,
    /// [E108] The cheap side is the one the hour's drift ran against.
    FadesDrift,
}

impl Refusal {
    pub fn label(self) -> &'static str {
        match self {
            Self::OutsideWindow    => "outside the entry window",
            Self::TooFarFromStrike => "level too far from the strike",
            Self::TooCloseToStrike => "level at the strike: the model has no opinion there",
            Self::AnchorAdrift     => "anchor adrift: the feed moved inside the sample window",
            Self::NoAsk            => "no ask on either side",
            Self::AskOutsideBand   => "ask outside the entry price band",
            Self::FadesDrift       => "fades the hour's drift: the feed ran against the cheap side",
            Self::EdgeBelowBar     => "edge below the bar",
            Self::AskTooThin       => "ask too thin for the size",
            Self::ObiAdverse       => "OBI adverse: no bid support on the cheap side",
            Self::ExposureCap      => "exposure cap reached",
        }
    }
}

/// Apply the entry rule to one tick. Both sides are scored against the same
/// reading (fair NO is `1 − fair YES`); of the sides that clear every gate the
/// larger edge wins. Only the first gate a side fails is reported, from the side
/// that got furthest, so the operator reads the binding constraint and not the
/// first one in the list.
///
/// `fee` is the venue's taker fee per share at a price; `open_notional` is what
/// the lane already has at risk.
pub fn choose_side(
    r: Reading, secs_left: i64, yes: SideQuote, no: SideQuote,
    g: &Gates, open_notional: f64, fee: impl Fn(f64) -> f64,
) -> Result<Pick, Refusal> {
    if secs_left < g.min_secs_to_close || secs_left > g.max_secs_to_close {
        return Err(Refusal::OutsideWindow);
    }
    if r.z > g.max_z {
        return Err(Refusal::TooFarFromStrike);
    }
    // An offset of a window sigma or more is a move the market lagged, not a
    // level; trading on it fades the move (2026-10-23: $124 offset, $211 rally,
    // lost). Checked before the strike gate because a lagged level often lands
    // on the strike too, and this is the more specific cause.
    if anchor_adrift(r.basis_sigmas, g.max_basis_sigmas) {
        return Err(Refusal::AnchorAdrift);
    }
    // At the strike the model prices both sides at 0.50 whatever the anchor
    // reads, so a discount there is the market's directional view and not the
    // model's. The first three live entries under z 0.07 all lost.
    if r.z < g.min_z {
        return Err(Refusal::TooCloseToStrike);
    }
    let mut best: Option<Pick> = None;
    // The furthest any side got, by gate order.
    let mut furthest: Option<(u8, Refusal)> = None;
    let mut note = |rank: u8, why: Refusal| {
        if furthest.is_none_or(|(r, _)| rank > r) { furthest = Some((rank, why)); }
    };
    for (is_yes, q, fair) in [(true, yes, r.fair_yes), (false, no, 1.0 - r.fair_yes)] {
        let Some(ask) = q.ask else { note(0, Refusal::NoAsk); continue };
        if ask < g.min_price || ask >= g.max_price { note(1, Refusal::AskOutsideBand); continue; }
        // [E108] A cheap side the hour ran against is cheap because the market
        // expects the move to carry; the record says it mostly does.
        if fades_drift(is_yes, r.drift_frac, g.max_adverse_drift) { note(2, Refusal::FadesDrift); continue; }
        let fee_at = fee(ask);
        let edge = fair - ask - fee_at;
        if edge < g.min_edge { note(3, Refusal::EdgeBelowBar); continue; }
        if q.ask_depth < g.contracts { note(4, Refusal::AskTooThin); continue; }
        if q.obi < g.obi_adverse_block { note(5, Refusal::ObiAdverse); continue; }
        if open_notional + ask * g.contracts > g.max_exposure { note(6, Refusal::ExposureCap); continue; }
        let pick = Pick { is_yes, ask, fair, edge, fee: fee_at };
        if best.is_none_or(|b| pick.edge > b.edge) { best = Some(pick); }
    }
    best.ok_or_else(|| furthest.map(|(_, why)| why).unwrap_or(Refusal::NoAsk))
}

/// Whether the anchor's offset exceeds the bound; a bound of zero disables the
/// gate, as a zero minimum strike distance does.
pub fn anchor_adrift(basis_sigmas: f64, max_basis_sigmas: f64) -> bool {
    max_basis_sigmas > 0.0 && basis_sigmas > max_basis_sigmas
}

/// The control lane's candidate: a side inside the same price band and window
/// that the model calls EXPENSIVE by the entry margin (`ask − fair ≥ min_edge`,
/// no fee term, the backtest's own control definition). Recorded and settled
/// like an entry, never booked. If the control lane does not lose, the entry
/// lane's gains are the market drifting, not the model knowing.
pub fn control_side(r: Reading, secs_left: i64, yes: SideQuote, no: SideQuote, g: &Gates) -> Option<Pick> {
    // The same structural gates as the entry rule, so the two lanes are drawn
    // from the same moments and stay comparable.
    if secs_left < g.min_secs_to_close || secs_left > g.max_secs_to_close { return None; }
    if r.z > g.max_z || r.z < g.min_z || anchor_adrift(r.basis_sigmas, g.max_basis_sigmas) { return None; }
    let mut best: Option<Pick> = None;
    for (is_yes, q, fair) in [(true, yes, r.fair_yes), (false, no, 1.0 - r.fair_yes)] {
        let Some(ask) = q.ask else { continue };
        if ask < g.min_price || ask >= g.max_price || q.ask_depth < g.contracts { continue; }
        // [E108] The control is the OTHER side of the same moment, so it stands
        // aside exactly when the entry rule would refuse the side opposite it:
        // gating each lane on its own side would make them mutually exclusive
        // in every drifting hour and turn the control into a momentum lane.
        if fades_drift(!is_yes, r.drift_frac, g.max_adverse_drift) { continue; }
        let edge = fair - ask;
        if edge > -g.min_edge { continue; }
        let pick = Pick { is_yes, ask, fair, edge, fee: 0.0 };
        if best.is_none_or(|b| pick.edge < b.edge) { best = Some(pick); }
    }
    best
}

/// [E128] The favored-side lane, pre-registered 2026-12-13 from the review of
/// the real-book replay (spike section 8: one week of Kalshi tick books, the
/// anchored model's cheap-band edge zero once per hour, and the one slice that
/// survived ~15 cuts was the FAVORED side at 0.60-0.80 with z between 1 and 2,
/// +13.6c +-3.9 over 44 hours in an up-drift week). The rule is fixed here so
/// the live record can confirm or refuse it without another cut: minutes 30 to
/// 55 of the hour (300 to 1800 s left), the side whose ask is in [0.60, 0.80),
/// z in [1, 2], `fair − ask − fee ≥ 0.04`, once per market, held to
/// settlement. Its complement is the other side of the same moment at its own
/// ask, so the lane is scored as lane minus complement, and the decision is
/// read at 100 settled favored rows: the expected result is fair pricing.
///
/// No knob, and the squadron's entry window and vol cap do not bind it: the
/// block runs before those refusals. What does filter it, the same way it
/// filters the entry and control lanes: the viper enabled on the squadron, an
/// hourly market with a strike, the vol sampler warm (200 returns after a
/// restart), and an anchor readable (20 samples within 600 s from a YES mid
/// inside 0.15-0.85 with the spread at most 6c). It never trades.
pub const FAVORED_MIN_PRICE: f64 = 0.60;
pub const FAVORED_MAX_PRICE: f64 = 0.80;
pub const FAVORED_MIN_Z: f64 = 1.0;
pub const FAVORED_MAX_Z: f64 = 2.0;
pub const FAVORED_MIN_EDGE: f64 = 0.04;
pub const FAVORED_MIN_SECS_TO_CLOSE: i64 = 300;
pub const FAVORED_MAX_SECS_TO_CLOSE: i64 = 1800;

/// Whether `secs_left` is inside the favored lane's own window.
pub fn favored_window(secs_left: i64) -> bool {
    (FAVORED_MIN_SECS_TO_CLOSE..=FAVORED_MAX_SECS_TO_CLOSE).contains(&secs_left)
}

/// [E142] The snapshot lane's window, fixed for the test it was registered for
/// and separate from the squadron's entry window. It sits inside the favored
/// window, so the early "outside the entry window" refusal never hides it.
pub const SNAPSHOT_MIN_SECS_TO_CLOSE: i64 = 1200;
pub const SNAPSHOT_MAX_SECS_TO_CLOSE: i64 = 1800;

/// Whether `secs_left` is inside the snapshot lane's window.
pub fn snapshot_window(secs_left: i64) -> bool {
    (SNAPSHOT_MIN_SECS_TO_CLOSE..=SNAPSHOT_MAX_SECS_TO_CLOSE).contains(&secs_left)
}

/// The favored lane's candidate and its complement: `(favored, other)`, the
/// other side priced at its own ask (`None` when that side has no ask). The
/// complement's `edge` is its own `fair − ask − fee`; the ledger keeps fair,
/// price and fee, from which it is derivable, not the edge itself.
pub fn favored_side(r: Reading, secs_left: i64, yes: SideQuote, no: SideQuote, fee: impl Fn(f64) -> f64) -> Option<(Pick, Option<Pick>)> {
    if !favored_window(secs_left) { return None; }
    if r.z < FAVORED_MIN_Z || r.z > FAVORED_MAX_Z { return None; }
    let pick = |is_yes: bool, q: SideQuote, fair: f64| -> Option<Pick> {
        let ask = q.ask?;
        if ask <= 0.0 || ask >= 1.0 { return None; }
        let f = fee(ask);
        Some(Pick { is_yes, ask, fair, edge: fair - ask - f, fee: f })
    };
    for (is_yes, q, other_q, fair) in [(true, yes, no, r.fair_yes), (false, no, yes, 1.0 - r.fair_yes)] {
        let Some(p) = pick(is_yes, q, fair) else { continue };
        if p.ask < FAVORED_MIN_PRICE || p.ask >= FAVORED_MAX_PRICE || p.edge < FAVORED_MIN_EDGE { continue; }
        return Some((p, pick(!is_yes, other_q, 1.0 - fair)));
    }
    None
}

/// [E151] The favorite entry, which replaces the model's entry while
/// `anchor_favorite_mode` is on: with `anchor_favorite_minutes_left` to go (15),
/// buy the side whose ask is in [`anchor_favorite_min_price`,
/// `anchor_favorite_max_price`) (0.80 to 0.95) and hold it to settlement. No
/// model, no volatility cap. The defaults are what was tested: one look at
/// 4,061 Kalshi BTC hours from 2026-04 to 2026-09 paid +1.4c (se 0.5) a
/// contract after fees on one-minute candles, choosing among the three strikes
/// nearest the price (docs: VIPERS.md). The squadron flies one strike, so it
/// takes fewer of them. Half a minute of window, for a tick that is late.
pub const FAVORITE_LATE_SECS: i64 = 30;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FavoriteRule {
    pub min_price: f64,
    pub max_price: f64,
    pub minutes_left: i64,
}

impl FavoriteRule {
    pub fn from_config(dc: &DynamicConfig) -> Self {
        Self {
            min_price: dc.anchor_favorite_min_price.to_f64().unwrap_or(1.0),
            max_price: dc.anchor_favorite_max_price.to_f64().unwrap_or(0.0),
            minutes_left: dc.anchor_favorite_minutes_left,
        }
    }
}

/// The favorite's side and ask, or why there is none this tick. `mid_yes` is
/// `None` on a one-sided book or a spread over 6c.
pub fn favorite_side(rule: &FavoriteRule, secs_left: i64, mid_yes: Option<f64>, yes: SideQuote, no: SideQuote, contracts: f64) -> Result<(bool, f64), String> {
    let entry_secs = rule.minutes_left * 60;
    if rule.min_price >= rule.max_price {
        return Err("favorite: Min Price is not below Max Price, so nothing can be bought".into());
    }
    if secs_left > entry_secs {
        return Err(format!("favorite: waiting for {} minutes left", rule.minutes_left));
    }
    if secs_left <= entry_secs - FAVORITE_LATE_SECS {
        return Err("favorite: this hour's entry moment has passed".into());
    }
    if mid_yes.is_none() {
        return Err("favorite: the book is one-sided or its spread is over 6 cents".into());
    }
    // The dearer side is the favorite; the other is never bought, also where a
    // band set near 0.50 would take both.
    let (is_yes, q) = if yes.ask.unwrap_or(0.0) >= no.ask.unwrap_or(0.0) { (true, yes) } else { (false, no) };
    let hit = q.ask.filter(|a| (rule.min_price..rule.max_price).contains(a)).map(|a| (is_yes, a, q.ask_depth));
    match hit {
        None => Err(format!("favorite: neither side's ask is between ${:.2} and ${:.2}", rule.min_price, rule.max_price)),
        Some((_, _, depth)) if depth < contracts => Err("favorite: ask too thin for the size".into()),
        Some((is_yes, ask, _)) => Ok((is_yes, ask)),
    }
}

// ─── Exit ────────────────────────────────────────────────────────────────────

/// The exit dial's parameters, read from the knobs once per evaluation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExitRule {
    /// Net gain on cost that sells; zero turns the trigger off.
    pub take_profit_pct: f64,
    /// Margin of the net bid over fair value that sells.
    pub fair_edge: f64,
}

impl ExitRule {
    pub fn from_config(dc: &DynamicConfig) -> Option<Self> {
        dc.anchor_exit_enabled.then(|| Self {
            take_profit_pct: dc.anchor_take_profit_pct.to_f64().unwrap_or(0.0),
            fair_edge: dc.anchor_exit_fair_edge.to_f64().unwrap_or(0.0),
        })
    }
}

/// Why a held position is sold.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ExitWhy {
    /// The net gain reached the take-profit; carries the gain.
    TakeProfit(f64),
    /// The net bid beat the model's fair value by the margin; carries the fair.
    OverFair(f64),
}

/// Whether to sell a held position at `bid` now. Profit-only: a sale that does
/// not clear the cost (entry plus entry fee per share) after the exit fee is
/// never made, whatever the model says; a loser rides to settlement as before.
/// `fair` is the model's value of the held side, `None` when no anchor has
/// been readable on this market. Take-profit is checked first: it is the
/// operator's number and needs no model.
pub fn exit_decision(entry: f64, entry_fee: f64, bid: f64, exit_fee: f64, fair: Option<f64>, rule: &ExitRule) -> Option<ExitWhy> {
    let cost = entry + entry_fee;
    let net = bid - exit_fee;
    if bid <= 0.0 || cost <= 0.0 || net <= cost { return None; }
    let gain = (net - cost) / cost;
    if rule.take_profit_pct > 0.0 && gain >= rule.take_profit_pct {
        return Some(ExitWhy::TakeProfit(gain));
    }
    match fair {
        Some(f) if net >= f + rule.fair_edge => Some(ExitWhy::OverFair(f)),
        _ => None,
    }
}

/// The model's reading at the moment an entry was sent, held until the fill
/// shows in the position map so the ledger row carries the price and size that
/// filled rather than the ask that was asked for.
#[derive(Debug, Clone)]
struct PendingEntry {
    squadron_id: String,
    market_key: String,
    condition_id: String,
    market_name: String,
    side: &'static str,
    close_s: i64,
    fair: f64,
    anchor_basis: f64,
    sigma: f64,
    z: f64,
    secs_left: i64,
    spot: f64,
    strike: f64,
    ask_depth: f64,
    /// Spread of the anchor's samples and the feed's range over the sample
    /// window at the moment of entry, for the ledger row.
    basis_spread: f64,
    spot_range: Option<f64>,
    /// [E108] The raptor's 60- and 10-minute drift at entry, for the ledger row.
    drift_60m: Option<f64>,
    drift_10m: Option<f64>,
    /// The mode the order was sent in (`OrderParams::ghost_mode`), stamped on
    /// the ledger row so a switch flipped before the fill is ledgered cannot
    /// change who books the settlement.
    ghost: bool,
    sent_at: Instant,
}

/// This viper's notional in `positions` for `squadron` that the ledger does not
/// yet know: provisional fills and fills whose row is not written yet. Added to
/// the ledger's own open notional, this is everything the viper has bought and
/// not yet settled, which is what the exposure cap bounds. A position the
/// ledger already holds is counted there and skipped here.
pub fn unledgered_notional(positions: &crate::state::PositionMap, squadron: &str, ledgered: &HashSet<String>) -> f64 {
    positions.iter()
        .filter(|(k, _)| k.squadron == squadron && k.strategy == STRATEGY_NAME && !ledgered.contains(k.market.as_str()))
        .map(|(_, p)| (p.shares * p.avg_entry).to_f64().unwrap_or(0.0))
        .sum()
}

/// Who booked a filled entry's settlement. See `AnchorStrategy::book_settlement`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Booked {
    /// A real position whose settlement the venue's sweep has written to the
    /// trade list.
    Venue,
    /// A real position the venue has decided but not paid out yet: its row is
    /// still open and no settlement trade exists. Kalshi runs a 30-minute
    /// settlement timer after an hourly market is determined, and the trade
    /// list books only when the payout lands. The ledger waits for it. [B128]
    Pending,
    /// A real position whose row is gone without a settlement trade: the venue
    /// closed it some other way, and the ledger scores the resolution alone.
    VenueUnrecorded,
    /// A simulated position still in the map, booked through the shared path.
    Simulated,
    /// A simulated position the loop had already dropped, booked from the ledger.
    Ledger,
    /// Could not tell yet; the row stays open for the next sweep.
    Deferred,
}

// ─── Per-asset state ─────────────────────────────────────────────────────────

struct AnchorState {
    samples: VecDeque<(i64, f64)>,
    last_sample_at: i64,
    touched_at: i64,
    /// The anchor as last computed, and when. Recomputed when a sample lands or
    /// every `ANCHOR_SAMPLE_SECS` as the samples age, not on every 50 ms tick.
    last_read: Option<AnchorRead>,
    last_read_at: i64,
    /// Logged once when the anchor first becomes readable on this market.
    announced: bool,
    /// The basis of the last readable anchor. Deep in or out of the money the
    /// book stops yielding samples and the anchor ages out; the exit rule still
    /// needs a level there, and the offset moves far slower than the price.
    last_good_basis: Option<f64>,
}

#[derive(Default)]
struct Globals {
    /// `(unix secs, oracle spot)`, one per `SIGMA_SAMPLE_SECS`, trailing hour.
    sigma: Mutex<VecDeque<(i64, f64)>>,
    /// Sigma as last computed from the series above, with the return count.
    sigma_cache: Mutex<(Option<f64>, usize)>,
    /// Keyed by the market (`gboost_planb::market_key`): a rotation starts a
    /// fresh anchor.
    anchors: Mutex<HashMap<String, AnchorState>>,
    /// `(lane, market key, side)` of every open ledger row, so the entry path
    /// asks memory and not the database on every tick. Filled on open and
    /// rebuilt from the ledger by each sweep.
    held: Mutex<HashSet<(String, String, String)>>,
    /// Tokens of the entry lane's open rows, rebuilt by each sweep: a fill in
    /// the ledger is counted once, from the ledger, by the exposure rule.
    ledgered: Mutex<HashSet<String>>,
    /// Σ price × size of the entry lane's open rows (unsettled fills, on open
    /// markets and closed ones alike), rebuilt by each sweep and bumped when a
    /// row is written. The venue-neutral exposure figure: the position map is
    /// per market on some venues and does not survive the close.
    open_notional: Mutex<f64>,
    /// [E151] Token → close time of every favorite bought, rebuilt from the
    /// ledger by each sweep: held to settlement whatever the switches say later.
    favorites: Mutex<HashMap<String, i64>>,
    /// Entries sent and not yet seen filled, by token: the reading that goes
    /// into the ledger row once the fill shows in the position map.
    pending: Mutex<HashMap<String, PendingEntry>>,
    /// `(market key, side)` → close time of every side filled this session, so
    /// a side is bought once per hour even after settlement has released the
    /// position from the map. Pruned a day after the close.
    attempted: Mutex<HashMap<(String, String), i64>>,
    shadow_resolved: Mutex<HashMap<String, f64>>,
    shadow_probed: Mutex<HashMap<String, Instant>>,
    /// Tokens whose venue payout is pending and has been logged once, so the
    /// ten-second sweep does not repeat the line for the half hour it waits.
    payout_pending_logged: Mutex<HashSet<String>>,
    last_sweep: Mutex<Option<Instant>>,
    summary: Mutex<(Option<Instant>, String)>,
    /// When the card last got a model reading; past `SUMMARY_REFRESH_SECS` the
    /// card shows the results alone instead of an old reading.
    reading_at: Mutex<Option<Instant>>,
    /// Token → (ledger row id, best bid written to it) for the entry lane's
    /// open rows, rebuilt by each sweep, so the peak is written only when it
    /// rises.
    peaks: Mutex<HashMap<String, (i64, f64)>>,
    /// [E126] `(market key, side)` → `(run began, last clear tick)` in unix
    /// seconds, for the entry dwell. Process-global like the rest, since the
    /// strategy object is rebuilt on every rotation; a restart costs one dwell.
    dwell: Mutex<DwellRuns>,
    /// Token → when its exit was last logged; the dispatcher backs off a
    /// failed sale, and the log should too.
    exit_logged: Mutex<HashMap<String, Instant>>,
}

fn registry() -> &'static Mutex<HashMap<String, &'static Globals>> {
    static R: OnceLock<Mutex<HashMap<String, &'static Globals>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

fn globals(asset: &str) -> &'static Globals {
    let mut map = lock(registry());
    if let Some(g) = map.get(asset) { return g; }
    let g: &'static Globals = Box::leak(Box::default());
    map.insert(asset.to_string(), g);
    g
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Feed the vol sampler and read sigma. Called before any structural gate, so
/// warmup runs while the market is between hours; the caller has already
/// checked the snapshot is fresh, so a frozen oracle adds no zero returns.
/// Sigma is recomputed only when a sample lands.
fn update_and_read_sigma(g: &Globals, now_s: i64, spot: f64) -> (Option<f64>, usize) {
    let mut s = lock(&g.sigma);
    if s.back().is_some_and(|(t, _)| now_s - t < SIGMA_SAMPLE_SECS) {
        return *lock(&g.sigma_cache);
    }
    s.push_back((now_s, spot));
    while s.front().is_some_and(|(t, _)| now_s - t > SIGMA_WINDOW_SECS) {
        s.pop_front();
    }
    let out = (sigma_from_samples(&s, SIGMA_MIN_RETURNS), s.len().saturating_sub(1));
    *lock(&g.sigma_cache) = out;
    out
}

/// Take a basis sample from the book if one is due, then read the anchor.
#[allow(clippy::too_many_arguments)]
fn sample_and_read_anchor(
    g: &Globals, market_key: &str, now_s: i64, dc: &DynamicConfig,
    spot: f64, strike: f64, mid_yes: Option<f64>, sigma: f64, secs_left: f64,
) -> (Option<AnchorRead>, usize) {
    let mut map = lock(&g.anchors);
    // A market the squadron left more than two hours ago has no anchor to keep.
    map.retain(|_, st| now_s - st.touched_at < 7200);
    let st = map.entry(market_key.to_string()).or_insert_with(|| AnchorState {
        samples: VecDeque::new(), last_sample_at: 0, touched_at: now_s,
        last_read: None, last_read_at: 0, announced: false, last_good_basis: None,
    });
    st.touched_at = now_s;
    let mut landed = false;
    if now_s - st.last_sample_at >= ANCHOR_SAMPLE_SECS {
        if let Some(b) = mid_yes.and_then(|m| implied_basis(spot, strike, m, sigma, secs_left)) {
            st.samples.push_back((now_s, b));
            st.last_sample_at = now_s;
            landed = true;
        }
    }
    if landed || now_s - st.last_read_at >= ANCHOR_SAMPLE_SECS {
        let max_age = dc.anchor_max_age_secs;
        while st.samples.front().is_some_and(|(t, _)| now_s - t > max_age) {
            st.samples.pop_front();
        }
        st.last_read = anchor_from(
            &st.samples, now_s, dc.anchor_min_age_secs, max_age,
            dc.anchor_min_samples.max(1) as usize, dc.anchor_min_span_secs,
        );
        st.last_read_at = now_s;
        if let Some(a) = st.last_read {
            st.last_good_basis = Some(a.basis);
            if !st.announced {
                st.announced = true;
                info!(
                    "⚓ Anchor ready on {}: market level sits {:+.0} from the feed ({} samples over {}s)",
                    market_key, -a.basis, a.samples, a.span_secs,
                );
            }
        }
    }
    (st.last_read, st.samples.len())
}

/// The basis the exit rule prices from: the live anchor, else the last one
/// this market had.
fn exit_basis(g: &Globals, market_key: &str) -> Option<f64> {
    lock(&g.anchors).get(market_key).and_then(|st| st.last_read.map(|a| a.basis).or(st.last_good_basis))
}

fn held_key(lane: &str, market_key: &str, side: &str) -> (String, String, String) {
    (lane.to_string(), market_key.to_string(), side.to_string())
}

// ─── The viper ───────────────────────────────────────────────────────────────

pub struct AnchorStrategy;

impl Default for AnchorStrategy {
    fn default() -> Self { Self::new() }
}

impl AnchorStrategy {
    pub fn new() -> Self { Self }

    /// Mid of the YES book when both sides are quoted and the spread is a price.
    fn yes_mid(snap: &crate::state::MarketSnapshot) -> Option<f64> {
        if !snap.yes_has_ask() || snap.yes_bid <= Decimal::ZERO { return None; }
        let (bid, ask) = (snap.yes_bid.to_f64()?, snap.yes_ask.to_f64()?);
        if ask <= bid || ask - bid > ANCHOR_SAMPLE_MAX_SPREAD { return None; }
        Some(0.5 * (bid + ask))
    }

    fn side_quote(snap: &crate::state::MarketSnapshot, is_yes: bool) -> SideQuote {
        if is_yes {
            SideQuote {
                ask: snap.yes_has_ask().then(|| snap.yes_ask.to_f64()).flatten(),
                ask_depth: snap.yes_ask_depth.to_f64().unwrap_or(0.0),
                obi: snap.yes_obi(false).to_f64().unwrap_or(-1.0),
            }
        } else {
            SideQuote {
                ask: snap.no_has_ask().then(|| snap.no_ask.to_f64()).flatten(),
                ask_depth: snap.no_ask_depth.to_f64().unwrap_or(0.0),
                obi: snap.no_obi(false).to_f64().unwrap_or(-1.0),
            }
        }
    }

    /// Write the ledger row for every sent entry whose fill has shown in the
    /// position map, at the price and size that filled, and forget signals whose
    /// order never filled. Runs on every exit tick, unthrottled, because a fill
    /// that settled before its row was written would be a trade with no reading.
    async fn ledger_fills(&self, ctx: &StrategyContext) {
        let asset = ctx.crypto_filter.to_lowercase();
        let g = globals(&asset);
        if lock(&g.pending).is_empty() { return; }
        let ghost = ctx.dynamic_config.ghost_mode;
        let filled: Vec<(String, PendingEntry, f64, f64)> = {
            let positions = ctx.positions.lock().await;
            let mut pending = lock(&g.pending);
            let mut out = Vec::new();
            pending.retain(|token, pe| {
                let key = PositionKey::new(&pe.squadron_id, STRATEGY_NAME, MarketId::new(token));
                match positions.get(&key) {
                    // A confirmed fill owns the shares the row claims. A position
                    // still provisional a minute on is one whose confirmation
                    // the venue will not echo (a phantom would have been removed
                    // by now), so it is ledgered rather than lost.
                    Some(p) if p.fill_effective_at(ghost).is_some()
                        || pe.sent_at.elapsed().as_secs() >= PROVISIONAL_LEDGER_SECS =>
                    {
                        out.push((token.clone(), pe.clone(), p.avg_entry.to_f64().unwrap_or(0.0), p.shares.to_f64().unwrap_or(0.0)));
                        false
                    }
                    Some(_) => true,
                    None if pe.sent_at.elapsed().as_secs() >= PENDING_FILL_SECS => {
                        debug!("⚓ Anchor {} entry on {} never filled; forgotten", pe.side, pe.market_name);
                        false
                    }
                    None => true,
                }
            });
            out
        };
        if filled.is_empty() { return; }
        let Some(pool) = crate::helpers::db::pool_for(&asset) else { return };
        for (token, pe, price, shares) in filled {
            // The side is spent the moment it fills, whatever the ledger says.
            lock(&g.attempted).insert((pe.market_key.clone(), pe.side.to_string()), pe.close_s);
            if pe.sigma == 0.0 { lock(&g.favorites).insert(token.clone(), pe.close_s); }
            let key = held_key(ANCHOR_LANE_ENTRY, &pe.market_key, pe.side);
            if lock(&g.held).contains(&key) { continue; }
            // The model's fee at the fill price, the same schedule the edge was
            // measured against; the venue's actual fee is on the trade row.
            let fee = crate::venues::taker_fee_per_share(Decimal::try_from(price).unwrap_or(Decimal::ZERO)).to_f64().unwrap_or(0.0);
            let ok = crate::helpers::db::anchor_shadow_open(
                &pool, &asset, ANCHOR_LANE_ENTRY, &pe.squadron_id, &pe.market_key, &pe.condition_id, &token,
                &pe.market_name, pe.side, pe.close_s, price, shares, fee, pe.fair, pe.anchor_basis,
                pe.sigma, pe.z, pe.secs_left, pe.spot, pe.strike, pe.ask_depth, Some(pe.ghost),
                Some(pe.basis_spread), pe.spot_range, pe.drift_60m, pe.drift_10m,
            ).await;
            if ok {
                lock(&g.held).insert(key);
                lock(&g.ledgered).insert(token.clone());
                *lock(&g.open_notional) += price * shares;
                info!(
                    "⚓ Anchor {} filled on {}: {} contracts at ${:.3} (fair {:.3}, z {:.2}, T {}s){}; holding to settlement",
                    pe.side, pe.market_name, shares, price, pe.fair, pe.z, pe.secs_left,
                    if pe.ghost { ", simulated" } else { "" },
                );
            } else {
                warn!("⚓ Anchor ledger write failed for the {} fill on {}; the position is managed, the reading is lost", pe.side, pe.market_name);
            }
        }
    }

    /// Book the settlement of one filled entry, by the mode the fill was made in
    /// (`row.ghost`, stamped at fill time), never by the mode at the close: an
    /// operator who flips the ghost switch mid-hold must not get a position
    /// booked twice or not at all.
    ///
    /// * A real fill is the venue sweep's to book from the exchange's own
    ///   result; nothing here writes a trade for it. So is any token a real
    ///   `open_positions` row still claims, whatever the ledger says.
    /// * A simulated fill still in the position map (the Polymarket
    ///   International patrol keeps it as a zombie after rotation) is booked
    ///   through the shared simulated-settlement path, which writes the trade,
    ///   closes the position's row and releases it from the map.
    /// * A simulated fill the loop has already dropped (the Kalshi and Polymarket
    ///   US maps are per market and die at the close) is booked from the ledger,
    ///   the only record left, and its leaked simulated row is closed.
    ///
    /// Both simulated paths are idempotent: one buy per side per hour means
    /// (market, side) identifies the position, and a settlement already on the
    /// trade list for it is not written again. "Could not tell" defers: the
    /// ledger row stays open and the next sweep asks again.
    async fn book_settlement(
        positions: &std::sync::Arc<tokio::sync::Mutex<crate::state::PositionMap>>,
        pool: &sqlx::SqlitePool,
        asset: &str,
        market_class: Option<&str>,
        row: &crate::helpers::db::AnchorShadow,
        px: f64,
        pnl: f64,
    ) -> Booked {
        use crate::helpers::db;
        // A real position: the venue's own settlement sweep writes the trade
        // and closes the position's row, in that order, when the payout lands.
        // The ledger follows the trade list rather than leading it: booked
        // once the trade is there, waiting while the row is still open (the
        // venue has decided the market and not paid it out yet), scored on
        // its own only when both are gone. Until 1.9.3 a real position was
        // labeled "booked by the venue sweep" the moment the market was
        // determined, half an hour before the sweep booked anything. [B128]
        let real = match row.ghost {
            Some(false) => true,
            _ => match db::open_row_claims_token_in(pool, &row.token_id).await {
                Ok(claims) => claims,
                Err(e) => {
                    warn!("⚓ Anchor could not tell whether {} is a real position ({e}); settlement deferred", row.token_id);
                    return Booked::Deferred;
                }
            },
        };
        if real {
            match db::anchor_settlement_booked(pool, STRATEGY_NAME, &row.market, &row.side, false, &row.opened_at).await {
                Ok(true) => return Booked::Venue,
                Ok(false) => {}
                Err(e) => {
                    warn!("⚓ Anchor could not read the trade list for {} {} ({e}); settlement deferred", row.market, row.side);
                    return Booked::Deferred;
                }
            }
            return match db::open_row_claims_token_in(pool, &row.token_id).await {
                Ok(true) => Booked::Pending,
                Ok(false) => Booked::VenueUnrecorded,
                Err(e) => {
                    warn!("⚓ Anchor could not read the position row for {} ({e}); settlement deferred", row.token_id);
                    Booked::Deferred
                }
            };
        }
        match db::anchor_settlement_booked(pool, STRATEGY_NAME, &row.market, &row.side, true, &row.opened_at).await {
            // Written by an earlier pass whose ledger close did not land.
            Ok(true) => return Booked::Ledger,
            Ok(false) => {}
            Err(e) => {
                warn!("⚓ Anchor could not read the trade list for {} {} ({e}); settlement deferred", row.market, row.side);
                return Booked::Deferred;
            }
        }
        let d = |x: f64| Decimal::try_from(x).unwrap_or(Decimal::ZERO);
        let token = MarketId::new(&row.token_id);
        let key = PositionKey::new(&row.squadron_id, STRATEGY_NAME, token.clone());
        let candidate = positions.lock().await.get(&key).filter(|p| p.shares > Decimal::ZERO).map(|p| (key.clone(), p.clone()));
        if let Some(candidate) = candidate {
            let source = if px == 0.5 { crate::helpers::ghost_settlement::PriceSource::Tie } else { crate::helpers::ghost_settlement::PriceSource::Resolved };
            let prices = HashMap::from([(row.token_id.clone(), (d(px), source))]);
            // The shared path labels the side by comparing the token to the YES
            // leg and never reads the NO leg; the ledger knows only this token.
            let blank = MarketId::new("");
            let (yes_leg, no_leg) = if row.side == "YES" { (token.clone(), blank) } else { (blank, token.clone()) };
            let n = crate::helpers::ghost_settlement::book_ghost_settlements(
                positions, pool, asset, market_class, &yes_leg, &no_leg, &prices, vec![candidate],
            ).await;
            return if n > 0 { Booked::Simulated } else { Booked::Deferred };
        }
        let outcome = if px == 0.5 { "tied or canceled" } else if px > 0.5 { "won" } else { "lost" };
        let mut scope = crate::state::TradeScope::crypto(asset, "", asset);
        scope.ghost = true;
        let wrote = db::record_settlement_trade_for_token(
            pool, &scope, Some((&row.token_id, db::opened_at_or_dawn(&row.opened_at))), STRATEGY_NAME, &row.market, &row.side,
            d(row.entry_price), d(px), d(row.shares), d(pnl), d(row.entry_fee * row.shares),
            &format!("Settlement ({outcome} — simulated)"), None,
        ).await;
        if wrote == db::SettlementWrite::Failed {
            return Booked::Deferred;
        }
        // The simulated row the loop left behind, if any. No real row claims
        // this token (checked above), so only a simulated one can match.
        db::close_open_position(pool, STRATEGY_NAME, &row.token_id).await;
        Booked::Ledger
    }

    /// [E151] The favorite entry: one buy per market at the fixed moment, or
    /// one `paper` row with Record Only on. An order that misses is not sent
    /// again: the hour is skipped. Needs no anchor or volatility
    /// reading (the model cannot read a book priced past 0.85 at all), so the
    /// ledger row carries zeros for them and the side's own mid as its fair.
    async fn favorite_entry(&self, ctx: &StrategyContext, g: &Globals, asset: &str, now_s: i64, secs_left: i64, spot: f64, strike: f64) -> Result<StrategySignal, String> {
        let dc = &ctx.dynamic_config;
        let market = &ctx.market;
        let mid_yes = Self::yes_mid(&ctx.snapshot);
        let (yes, no) = (Self::side_quote(&ctx.snapshot, true), Self::side_quote(&ctx.snapshot, false));
        let contracts = dc.anchor_contracts.to_f64().unwrap_or(0.0);
        let market_key = crate::vipers::gboost_planb::market_key(market);
        let open_notional = {
            let positions = ctx.positions.lock().await;
            // Any viper's: on a venue that nets, a buy here would close part of
            // a holding on the other side instead of opening this one.
            if positions.keys().any(|k| k.market == market.yes_token || k.market == market.no_token) {
                return Err("favorite: a position is already open on this market".into());
            }
            *lock(&g.open_notional) + unledgered_notional(&positions, &ctx.squadron_id, &lock(&g.ledgered))
        };
        let (is_yes, ask) = favorite_side(&FavoriteRule::from_config(dc), secs_left, mid_yes, yes, no, contracts)?;
        // One per market, either side, filled this session or on the ledger.
        let done = ["YES", "NO"].iter().any(|s| {
            lock(&g.attempted).contains_key(&(market_key.clone(), s.to_string()))
                || [ANCHOR_LANE_ENTRY, ANCHOR_LANE_PAPER].iter().any(|l| lock(&g.held).contains(&held_key(l, &market_key, s)))
        });
        if done { return Err("favorite: already entered this hour".into()); }
        if [&market.yes_token, &market.no_token].iter()
            .any(|t| lock(&g.pending).get(t.as_str()).is_some_and(|pe| pe.sent_at.elapsed().as_secs() < PENDING_FILL_SECS))
        {
            return Err("entry sent, awaiting the fill".into());
        }
        if crate::helpers::venue_status::paused() { return Err(crate::helpers::venue_status::PAUSED_REASON.into()); }
        let (side, token, ask_dec, fee_bps, depth): (&'static str, _, _, _, _) = if is_yes {
            ("YES", market.yes_token.clone(), ctx.snapshot.yes_ask, market.yes_fee_bps, yes.ask_depth)
        } else {
            ("NO", market.no_token.clone(), ctx.snapshot.no_ask, market.no_fee_bps, no.ask_depth)
        };
        let fee = crate::venues::taker_fee_per_share(ask_dec).to_f64().unwrap_or(0.0);
        let fair = mid_yes.map_or(ask, |m| if is_yes { m } else { 1.0 - m });
        let close_s = now_s + secs_left;
        let drift = |d: Decimal| d.to_f64().filter(|d| *d != 0.0);
        let (drift_60m, drift_10m) = (drift(ctx.snapshot.oracle_drift_60m), drift(ctx.snapshot.oracle_drift_10m));
        if dc.anchor_record_only {
            let Some(pool) = crate::helpers::db::pool_for(asset) else { return Err("no database for the ledger".into()) };
            // Marked before the write, as the model's record-only entry is.
            let key = held_key(ANCHOR_LANE_PAPER, &market_key, side);
            lock(&g.held).insert(key.clone());
            if crate::helpers::db::anchor_shadow_open(
                &pool, asset, ANCHOR_LANE_PAPER, &ctx.squadron_id, &market_key, &market.condition_id,
                token.as_str(), &market.market_name, side, close_s, ask, contracts, fee, fair,
                0.0, 0.0, 0.0, secs_left, spot, strike, depth, None, None, None, drift_60m, drift_10m,
            ).await {
                info!("⚓ Anchor favorite, record only on {}: would buy {side} at ${ask:.3}, T {secs_left}s; no order sent", market.market_name);
            } else {
                lock(&g.held).remove(&key);
            }
            return Err("record only: no order sent".into());
        }
        if crate::vipers::drawdown_limit_hit(ctx) { return Err("daily drawdown limit hit".into()); }
        if open_notional + ask * contracts > dc.anchor_max_exposure_usdc.to_f64().unwrap_or(0.0) {
            return Err(Refusal::ExposureCap.label().into());
        }
        lock(&g.pending).insert(token.as_str().to_string(), PendingEntry {
            squadron_id: ctx.squadron_id.clone(), market_key: market_key.clone(), condition_id: market.condition_id.clone(),
            market_name: market.market_name.clone(), side, close_s, fair, anchor_basis: 0.0, sigma: 0.0, z: 0.0,
            secs_left, spot, strike, ask_depth: depth, basis_spread: 0.0, spot_range: None, drift_60m, drift_10m,
            ghost: dc.ghost_mode, sent_at: Instant::now(),
        });
        crate::helpers::metrics::stash_entry_signals_json_for(STRATEGY_NAME, token.as_str(), serde_json::json!({
            "viper": "Anchor", "rule": "favorite", "side": side, "ask": ask, "mid": fair, "fee_per_share": fee,
            "secs_to_close": secs_left, "spot": spot, "strike": strike, "ask_depth": depth, "exit": "settlement",
        }));
        info!("⚓ Anchor {side} FAVORITE ENTRY on {}: ask ${ask:.3}, T {secs_left}s, K ${strike:.2}, spot ${spot:.2} | {} contracts, held to settlement{}",
              market.market_name, dc.anchor_contracts, if dc.ghost_mode { " (simulated)" } else { "" });
        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id: token, price: ask_dec, shares: dc.anchor_contracts, fee_bps: fee_bps as u16,
                is_neg_risk: market.is_neg_risk, market_name: market.market_name.clone(), condition_id: market_key,
                order_type: TimeInForce::Fak, post_only: false, ghost_mode: dc.ghost_mode,
            },
            pair_params: None,
        })
    }

    /// Record the best bid on each held side (whether the exit dial is on or
    /// off), then, with the dial on, sell a holding at the bid when
    /// `exit_decision` says so. One signal per tick; the dispatcher backs off a
    /// sale that did not fill and the next tick asks again.
    async fn manage_exit(&self, ctx: &StrategyContext) -> Option<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let market = &ctx.market;
        let asset = ctx.crypto_filter.to_lowercase();
        let g = globals(&asset);
        let now = Utc::now();
        if (now - ctx.snapshot.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS { return None; }
        let secs_left = market.secs_to_close(now)?;
        if secs_left <= 0 { return None; }
        // This viper's confirmed holdings on the squadron's market: only a
        // confirmed fill owns shares that can back a sale.
        let held: Vec<(MarketId, bool, Decimal, Decimal)> = {
            let positions = ctx.positions.lock().await;
            [(&market.yes_token, true), (&market.no_token, false)].into_iter().filter_map(|(tok, is_yes)| {
                let p = positions.get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, tok.clone()))?;
                (p.shares > Decimal::ZERO && p.fill_effective_at(dc.ghost_mode).is_some())
                    .then(|| (tok.clone(), is_yes, p.avg_entry, p.shares))
            }).collect()
        };
        if held.is_empty() { return None; }
        let pool = crate::helpers::db::pool_for(&asset);
        let rule = ExitRule::from_config(dc);
        let fee = |p: f64| crate::venues::taker_fee_per_share(Decimal::try_from(p).unwrap_or(Decimal::ZERO))
            .to_f64().unwrap_or(0.0);
        let market_key = crate::vipers::gboost_planb::market_key(market);
        // Fair YES from the model the entry priced with, when it can be read.
        let fair_yes = (|| {
            let spot = ctx.snapshot.oracle_price.to_f64().filter(|s| *s > 0.0)?;
            let strike = market.strike_price.and_then(|k| k.to_f64()).filter(|k| *k > 0.0)?;
            let sigma = lock(&g.sigma_cache).0?;
            let basis = exit_basis(g, &market_key)?;
            reading(spot, strike, basis, sigma, secs_left as f64, dc.anchor_max_age_secs as f64).map(|r| r.fair_yes)
        })();
        for (token, is_yes, avg_entry, shares) in held {
            let bid_dec = if is_yes { ctx.snapshot.yes_bid } else { ctx.snapshot.no_bid };
            let Some(bid) = bid_dec.to_f64().filter(|b| *b > 0.0) else { continue };
            if let Some(pool) = &pool {
                let mut peaks = lock(&g.peaks);
                if let Some((id, peak)) = peaks.get_mut(token.as_str()) {
                    if bid > *peak + 1e-9 {
                        *peak = bid;
                        let (pool, id) = (pool.clone(), *id);
                        tokio::spawn(async move { crate::helpers::db::anchor_shadow_peak(&pool, id, bid, secs_left).await; });
                    }
                }
            }
            let Some(rule) = rule else { continue };
            let entry = avg_entry.to_f64().unwrap_or(0.0);
            // [E151] A favorite is held to settlement, as it was tested, also
            // once the switch is off again.
            if lock(&g.favorites).contains_key(token.as_str()) { continue; }
            let fair = fair_yes.map(|f| if is_yes { f } else { 1.0 - f });
            let Some(why) = exit_decision(entry, fee(entry), bid, fee(bid), fair, &rule) else { continue };
            let side = if is_yes { "YES" } else { "NO" };
            let reason = match why {
                ExitWhy::TakeProfit(gain) => format!(
                    "AnchorTP: bid=${bid:.3} entry=${entry:.3}, {:+.0}% net of fees (target {:+.0}%)",
                    gain * 100.0, rule.take_profit_pct * 100.0,
                ),
                ExitWhy::OverFair(f) => format!(
                    "AnchorFairExit: bid=${bid:.3} over fair ${f:.3} by {:+.3} net of the exit fee, entry=${entry:.3}",
                    bid - fee(bid) - f,
                ),
            };
            let log_due = {
                let mut logged = lock(&g.exit_logged);
                logged.retain(|_, at| at.elapsed().as_secs() < 3600);
                let due = logged.get(token.as_str()).is_none_or(|at| at.elapsed().as_secs() >= 30);
                if due { logged.insert(token.as_str().to_string(), Instant::now()); }
                due
            };
            if log_due {
                info!("⚓ Anchor {side} EXIT on {}: {reason} | {} contracts, T {secs_left}s{}",
                      market.market_name, shares, if dc.ghost_mode { " (simulated)" } else { "" });
            }
            return Some(StrategySignal::Exit {
                params: OrderParams {
                    token_id: token,
                    price: bid_dec,
                    shares,
                    fee_bps: (if is_yes { market.yes_fee_bps } else { market.no_fee_bps }) as u16,
                    is_neg_risk: market.is_neg_risk,
                    market_name: market.market_name.clone(),
                    condition_id: market_key,
                    order_type: TimeInForce::Fak,
                    post_only: false,
                    ghost_mode: dc.ghost_mode,
                },
                reason,
                exit_pair: false,
            });
        }
        None
    }

    /// Settle the ledger's open rows through the venue's resolver, rebuild the
    /// in-memory holds from the ledger, and refresh the card's summary line.
    /// Runs whether or not the viper is enabled: a row opened while it was on
    /// is owed its settlement.
    async fn sweep_ledger(&self, ctx: &StrategyContext) {
        let asset = ctx.crypto_filter.to_lowercase();
        let g = globals(&asset);
        {
            let mut last = lock(&g.last_sweep);
            if last.is_some_and(|t| t.elapsed().as_secs() < SWEEP_SECS) { return; }
            *last = Some(Instant::now());
        }
        let Some(pool) = crate::helpers::db::pool_for(&asset) else { return };
        let now_s = Utc::now().timestamp();
        lock(&g.attempted).retain(|_, close_s| now_s < *close_s + SHADOW_GIVE_UP_SECS);
        // A failed read keeps the previous holds rather than clearing them,
        // which would let a fill be ledgered twice.
        if let Some(rows) = crate::helpers::db::anchor_shadow_open_rows(&pool, &asset).await {
            *lock(&g.held) = rows.iter().map(|r| held_key(&r.lane, &r.market_key, &r.side)).collect();
            let entries = rows.iter().filter(|r| r.lane == ANCHOR_LANE_ENTRY);
            *lock(&g.ledgered) = entries.clone().map(|r| r.token_id.clone()).collect();
            {
                let mut favorites = lock(&g.favorites);
                favorites.retain(|_, close_s| now_s < *close_s);
                favorites.extend(entries.clone().filter(|r| r.favorite).map(|r| (r.token_id.clone(), r.close_s)));
            }
            {
                // A row that left the ledger another way (an exit, an abandon)
                // takes its payout-pending mark with it.
                let ledgered = lock(&g.ledgered);
                lock(&g.payout_pending_logged).retain(|t| ledgered.contains(t));
            }
            *lock(&g.open_notional) = entries.clone().map(|r| r.entry_price * r.shares).sum();
            {
                // Keep a higher peak the database has not caught up with.
                let mut peaks = lock(&g.peaks);
                let rebuilt: HashMap<String, (i64, f64)> = entries.map(|r| {
                    let mem = peaks.get(&r.token_id).filter(|(id, _)| *id == r.id).map_or(0.0, |(_, p)| *p);
                    (r.token_id.clone(), (r.id, r.peak_bid.unwrap_or(0.0).max(mem)))
                }).collect();
                *peaks = rebuilt;
            }
            // Lanes can hold rows on the same token, and one answer settles them
            // all: read the resolutions once for the pass, and forget each at
            // its first use (a payout still pending puts its own back).
            let resolutions = lock(&g.shadow_resolved).clone();
            let mut consumed: HashSet<String> = HashSet::new();
            for row in rows {
                // A holding sold before its close (this viper's exit, a Close
                // Now, a stand-down flatten) is scored from the trade list and
                // not booked again at settlement. A partial sale leaves the rest
                // to settle, booked and scored for the remainder only.
                let mut sold: Option<crate::helpers::db::AnchorExits> = None;
                if row.lane == ANCHOR_LANE_ENTRY {
                    match crate::helpers::db::anchor_exits_since(&pool, STRATEGY_NAME, &row.market, &row.side, &row.opened_at).await {
                        Ok(Some(x)) if x.shares + 1e-9 >= row.shares => {
                            let reason = format!("exit: {}", x.reason);
                            if crate::helpers::db::anchor_shadow_close(&pool, row.id, x.avg_price, &reason, x.pnl).await {
                                lock(&g.peaks).remove(&row.token_id);
                                info!(
                                    "⚓ Anchor exited [{}] {} bought at ${:.3}, sold at ${:.3} before the close: {:+.2} USD ({})",
                                    row.market, row.side, row.entry_price, x.avg_price, x.pnl, x.reason,
                                );
                            }
                            continue;
                        }
                        Ok(x) => sold = x,
                        Err(e) => {
                            warn!("⚓ Anchor could not read exits for {} {} ({e}); its settlement waits", row.market, row.side);
                            continue;
                        }
                    }
                }
                if now_s < row.close_s { continue; }
                let resolved = resolutions.get(&row.token_id).copied();
                let Some(px) = resolved else {
                    // Through the venue's installed resolver, spawned: a venue
                    // call may take seconds and the patrol tick is waiting.
                    let due = {
                        let mut probed = lock(&g.shadow_probed);
                        probed.retain(|_, at| at.elapsed().as_secs() < 7200);
                        let due = probed.get(&row.token_id).is_none_or(|at| at.elapsed().as_secs() >= SHADOW_PROBE_SECS);
                        if due { probed.insert(row.token_id.clone(), Instant::now()); }
                        due
                    };
                    if due {
                        let (asset_c, cid, token) = (asset.clone(), row.condition_id.clone(), row.token_id.clone());
                        tokio::spawn(async move {
                            let got = crate::venues::core::resolve_leg(&cid, &MarketId::new(&token)).await;
                            if let Some(crate::venues::core::TokenResolution::Resolved(px)) = got {
                                if let Some(px) = px.to_f64() {
                                    let mut out = lock(&globals(&asset_c).shadow_resolved);
                                    out.insert(token, px);
                                    if out.len() > 512 { out.clear(); }
                                }
                            }
                        });
                    }
                    if now_s >= row.close_s + SHADOW_GIVE_UP_SECS
                        && crate::helpers::db::anchor_shadow_abandon(&pool, row.id, "unresolved").await
                    {
                        warn!(
                            "⚓ Anchor ledger row written off unscored [{}] {}: the venue never resolved it \
                             {}h after close, so it counts as no trade rather than as a guess",
                            row.market, row.side, (now_s - row.close_s) / 3600,
                        );
                    }
                    continue;
                };
                if consumed.insert(row.token_id.clone()) {
                    lock(&g.shadow_resolved).remove(&row.token_id);
                }
                // Book and close in one spawned task, so the 500 ms strategy
                // timeout cannot drop the ledger row between the two writes.
                let (pool_c, asset_c, positions_c, class_c) = (pool.clone(), asset.clone(), ctx.positions.clone(), ctx.market_class.clone());
                tokio::spawn(async move {
                    // Settlement pays no exit fee; the entry fee was charged at the ask.
                    let per_contract = px - row.entry_price - row.entry_fee;
                    // What a partial sale left is what settles.
                    let mut row = row;
                    let sold_pnl = match &sold {
                        Some(x) => { row.shares = (row.shares - x.shares).max(0.0); x.pnl }
                        None => 0.0,
                    };
                    let pnl = per_contract * row.shares;
                    if row.lane != ANCHOR_LANE_ENTRY {
                        // A snapshot is outcome minus mid, not a return: no result line.
                        if crate::helpers::db::anchor_shadow_close(&pool_c, row.id, px, "settlement", pnl).await
                            && row.lane != ANCHOR_LANE_SNAPSHOT
                        {
                            info!("⚓ Anchor {} lane settled [{}] {} at ${:.3}, resolved ${:.2}: {:+.2}c per contract (never taken)",
                                  row.lane, row.market, row.side, row.entry_price, px, per_contract * 100.0);
                        }
                        return;
                    }
                    let booked = Self::book_settlement(&positions_c, &pool_c, &asset_c, class_c.as_deref(), &row, px, pnl).await;
                    let pnl = pnl + sold_pnl;
                    let suffix = if sold.is_some() { ", after a partial exit" } else { "" };
                    let reason = match booked {
                        Booked::Deferred => {
                            // Resolved but not booked: the next sweep asks the
                            // resolver again and lands here with the answer.
                            return;
                        }
                        Booked::Pending => {
                            // Decided at the venue, payout not booked yet. The
                            // row stays open (its collateral is still held, so
                            // it still counts against the exposure figure), the
                            // resolution is kept so the next sweep does not ask
                            // the venue again, and the trade list books first.
                            let g = globals(&asset_c);
                            lock(&g.shadow_resolved).insert(row.token_id.clone(), px);
                            if Utc::now().timestamp() >= row.close_s + SHADOW_GIVE_UP_SECS {
                                // A payout the venue has not shown in a day is
                                // scored from the resolution rather than left
                                // pinning the exposure figure for good.
                                let reason = format!("settlement (venue payout not booked within 24h){suffix}");
                                if crate::helpers::db::anchor_shadow_close(&pool_c, row.id, px, &reason, pnl).await {
                                    lock(&g.payout_pending_logged).remove(&row.token_id);
                                    warn!(
                                        "⚓ Anchor settled [{}] {} bought at ${:.3}, resolved ${:.2}: {:+.2} USD ({})",
                                        row.market, row.side, row.entry_price, px, pnl, reason,
                                    );
                                }
                                return;
                            }
                            if lock(&g.payout_pending_logged).insert(row.token_id.clone()) {
                                info!(
                                    "⚓ Anchor resolved at the venue [{}] {} bought at ${:.3}, resolved ${:.2}: {:+.2} USD, payout pending; the ledger books it when the venue does",
                                    row.market, row.side, row.entry_price, px, pnl,
                                );
                            }
                            return;
                        }
                        Booked::Venue => "settlement (booked by the venue sweep)",
                        Booked::VenueUnrecorded => "settlement (venue closed the position, no trade on the list)",
                        Booked::Simulated => "settlement (simulated)",
                        Booked::Ledger => "settlement (simulated, booked from the ledger)",
                    };
                    lock(&globals(&asset_c).payout_pending_logged).remove(&row.token_id);
                    let reason = format!("{reason}{suffix}");
                    let reason = reason.as_str();
                    if !crate::helpers::db::anchor_shadow_close(&pool_c, row.id, px, reason, pnl).await {
                        return;
                    }
                    info!(
                        "⚓ Anchor settled [{}] {} bought at ${:.3}, resolved ${:.2}: {:+.2}c per contract, {:+.2} USD ({})",
                        row.market, row.side, row.entry_price, px, per_contract * 100.0, pnl, reason,
                    );
                });
            }
        }
        let refresh = lock(&g.summary).0.is_none_or(|t| t.elapsed().as_secs() >= SUMMARY_REFRESH_SECS);
        if refresh {
            let s = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_ENTRY).await;
            let c = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_CONTROL).await;
            let f = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_FAVORED).await;
            let fc = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_FAVORED_CTRL).await;
            let control = if c.closed == 0 { String::new() } else {
                format!(" | control: {} settled, {:+.1}c per contract", c.closed, 100.0 * c.net_per_contract)
            };
            // [E128] The favored lane reads as lane minus complement.
            let control = if f.closed == 0 { control } else {
                format!("{control} | favored: {} settled, {:+.1}c vs complement ({}) {:+.1}c", f.closed, 100.0 * f.net_per_contract, fc.closed, 100.0 * fc.net_per_contract)
            };
            // [E142] A count and no result: the lane is read once, at its size.
            let n = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_SNAPSHOT).await.closed;
            let control = if n == 0 { control } else { format!("{control} | snapshots: {n} settled") };
            // [E149] The entries recorded while no order was sent, kept apart
            // from the fills.
            let w = crate::helpers::db::anchor_shadow_summary(&pool, &asset, ANCHOR_LANE_PAPER).await;
            let control = if w.closed + w.open == 0 { control } else {
                format!("{control} | record only: {} settled, {:+.1}c per contract, {} open", w.closed, 100.0 * w.net_per_contract, w.open)
            };
            // [E151] The favorite rule's results, apart from the model's.
            let mut control = control;
            for (lane, label) in [(ANCHOR_LANE_ENTRY, "favorite"), (ANCHOR_LANE_PAPER, "favorite, record only")] {
                let w = crate::helpers::db::anchor_rule_summary(&pool, &asset, lane, true).await;
                if w.closed + w.open > 0 {
                    control += &format!(" | {label}: {} settled, {} won, {:+.1}c per contract, {} open", w.closed, w.wins, 100.0 * w.net_per_contract, w.open);
                }
            }
            let mode = if ctx.dynamic_config.ghost_mode { "simulated" } else { "live" };
            let line = if s.closed == 0 {
                format!("{mode}: {} open, none settled yet{control}", s.open)
            } else {
                format!(
                    "{mode}: {} settled, {:.0}% won, {:+.1}c per contract, {:+.2} USD, {} open{control}",
                    s.closed, 100.0 * s.wins as f64 / s.closed as f64,
                    100.0 * s.net_per_contract, s.net_usd, s.open,
                )
            };
            *lock(&g.summary) = (Some(Instant::now()), line);
        }
    }
}

#[async_trait]
impl Strategy for AnchorStrategy {
    async fn evaluate_entry(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&ctx.crypto_filter, STRATEGY_NAME, r);
        if !dc.anchor_enabled {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }
        // A sports or politics squadron never instantiates this kind; the guard
        // is for a context built without a classified squadron.
        if ctx.sports.is_some() || ctx.market_class.as_deref().is_some_and(|c| c != "crypto") {
            idle("not a crypto market");
            return Ok(StrategySignal::NoSignal);
        }
        if !ctx.has_price_feed {
            idle("no price feed for this squadron");
            return Ok(StrategySignal::NoSignal);
        }
        let asset = ctx.crypto_filter.to_lowercase();
        let g = globals(&asset);
        // The results come with the model's reading, and the favorite rule needs
        // none: without a recent one they go to the card on their own.
        if lock(&g.reading_at).is_none_or(|t| t.elapsed().as_secs() >= SUMMARY_REFRESH_SECS) {
            let results = lock(&g.summary).1.clone();
            if !results.is_empty() {
                crate::helpers::viper_status::report_detail(&ctx.crypto_filter, STRATEGY_NAME, Some(results));
            }
        }
        let now = Utc::now();
        let now_s = now.timestamp();
        if (now - ctx.snapshot.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS {
            idle("snapshot stale");
            return Ok(StrategySignal::NoSignal);
        }

        // Vol sampler before the structural gates, so warmup runs between hours.
        let spot = match ctx.snapshot.oracle_price.to_f64() {
            Some(s) if s > 0.0 => s,
            _ => { idle("no oracle price"); return Ok(StrategySignal::NoSignal) },
        };
        let (sigma, returns) = update_and_read_sigma(g, now_s, spot);

        let market = &ctx.market;
        // An unknown window is unknown, not hourly (B43).
        if market.window_secs != Some(3600) {
            idle(if market.window_secs.is_none() { "market window length unknown" } else { "not an hourly market" });
            return Ok(StrategySignal::NoSignal);
        }
        let strike = match market.strike_price.and_then(|k| k.to_f64()) {
            Some(k) if k > 0.0 => k,
            _ => {
                let pre_open = market.market_close_time.is_some_and(|c| (c - now).num_seconds() > 3600);
                idle(if pre_open { "window not open yet, no strike until the open" } else { "market has no strike price" });
                return Ok(StrategySignal::NoSignal);
            }
        };
        let Some(secs_left) = market.secs_to_close(now) else {
            idle("market has no close time");
            return Ok(StrategySignal::NoSignal);
        };
        if secs_left <= 0 {
            idle("market closed");
            return Ok(StrategySignal::NoSignal);
        }
        // [E151] The favorite rule replaces the model's entry. Everything below
        // still runs, for the lanes that only record, but may not buy or speak
        // over the favorite's own reason on the card.
        let favorite = dc.anchor_favorite_mode;
        if favorite {
            match self.favorite_entry(ctx, g, &asset, now_s, secs_left, spot, strike).await {
                Ok(signal) => return Ok(signal),
                Err(why) => idle(&why),
            }
        }
        let idle = |r: &str| if !favorite { idle(r) };
        let Some(sigma) = sigma else {
            idle(&format!("vol warmup {returns}/{SIGMA_MIN_RETURNS} returns"));
            return Ok(StrategySignal::NoSignal);
        };

        // The regime gate. A fast tape is repriced by the market faster than a
        // one-to-ten-minute anchor can follow, and the model inverts; neither
        // lane records anything there, so the record measures the regime it is
        // meant for. The anchor is still fed, so a tape that calms mid-hour
        // finds an anchor waiting.
        let vol_ann = sigma * ANNUALIZE;
        let vol_cap = dc.anchor_max_vol_annualized.to_f64().unwrap_or(f64::MAX);
        // The anchor is fed on every tick inside the hour so it is readable by
        // the time the entry window opens.
        let market_key = crate::vipers::gboost_planb::market_key(market);
        let (anchor, n_samples) = sample_and_read_anchor(
            g, &market_key, now_s, dc, spot, strike,
            Self::yes_mid(&ctx.snapshot), sigma, secs_left as f64,
        );
        let gates = Gates::from_config(dc);
        // [E128] The entry window and the regime cap refuse the entry and
        // control lanes, but the favored lane registers its own window and no
        // vol cap, so those two refusals are held here and applied after its
        // block has had this tick. Outside both windows nothing has a look.
        let outside_window = secs_left > gates.max_secs_to_close || secs_left < gates.min_secs_to_close;
        let over_vol_cap = vol_ann > vol_cap;
        if outside_window && !favored_window(secs_left) {
            idle("outside the entry window");
            return Ok(StrategySignal::NoSignal);
        }
        let Some(anchor) = anchor else {
            dwell_reset(&mut lock(&g.dwell), &market_key);
            // Say why there is nothing to read when the book itself is the
            // reason: a market deep in or out of the money has no two-sided mid
            // inside the sampling band, so "warming" would never end.
            let mid = Self::yes_mid(&ctx.snapshot);
            idle(&match mid {
                None if n_samples == 0 => "no anchor: the YES book has no readable two-sided mid".to_string(),
                Some(m) if n_samples == 0 && !(ANCHOR_SAMPLE_MID_LO..=ANCHOR_SAMPLE_MID_HI).contains(&m) =>
                    format!("no anchor: YES mid {m:.2} is too far from the strike to read"),
                _ => format!("anchor warming: {n_samples} samples"),
            });
            return Ok(StrategySignal::NoSignal);
        };
        let Some(mut r) = reading(spot, strike, anchor.basis, sigma, secs_left as f64, dc.anchor_max_age_secs as f64) else {
            dwell_reset(&mut lock(&g.dwell), &market_key);
            idle("fair value not computable");
            return Ok(StrategySignal::NoSignal);
        };
        // [E108] The hour's drift, read from the price raptor (zero until it has
        // an hour of history, which leaves the gate open rather than shut).
        let drift_60m = ctx.snapshot.oracle_drift_60m.to_f64().filter(|d| *d != 0.0);
        let drift_10m = ctx.snapshot.oracle_drift_10m.to_f64().filter(|d| *d != 0.0);
        r.drift_frac = drift_60m.unwrap_or(0.0) / spot;
        // The feed's own range over the anchor's sample window, from the vol
        // sampler's spot series: the context a large offset is read against.
        let spot_range = spot_range_from(&lock(&g.sigma), now_s, dc.anchor_min_age_secs, dc.anchor_max_age_secs);
        let yes = Self::side_quote(&ctx.snapshot, true);
        let no = Self::side_quote(&ctx.snapshot, false);
        *lock(&g.reading_at) = Some(Instant::now());
        crate::helpers::viper_status::report_detail(&ctx.crypto_filter, STRATEGY_NAME, Some(format!(
            "anchor {:+.0} ({} samples, spread {:.0}, {:.2} window σ) | feed range {} | fair YES {:.3} vs ask {} | z {:.2} | vol {:.0}% | drift {:+.2}% | T {}s | {}",
            -anchor.basis, anchor.samples, anchor.spread, r.basis_sigmas,
            spot_range.map_or("n/a".to_string(), |x| format!("{x:.0}")),
            r.fair_yes,
            yes.ask.map_or("n/a".to_string(), |a| format!("{a:.3}")),
            r.z, vol_ann * 100.0, r.drift_frac * 100.0, secs_left, lock(&g.summary).1,
        )));

        let Some(pool) = crate::helpers::db::pool_for(&asset) else {
            idle("no database for the ledger");
            return Ok(StrategySignal::NoSignal);
        };
        // The venue's taker fee at a price. Per-market fee bps
        // (`MarketConfig::{yes,no}_fee_bps`) and a venue's per-order rounding are
        // not applied; on the quadratic venues the two agree to within a tenth
        // of a cent per contract at ten contracts.
        let fee = |p: f64| crate::venues::taker_fee_per_share(Decimal::try_from(p).unwrap_or(Decimal::ZERO))
            .to_f64().unwrap_or(0.0);
        let close_s = now_s + secs_left;

        // [E128] The favored lane: once per market, with its complement, both
        // recorded and never taken. Sampled on every tick the anchor is readable,
        // before the entry window, the vol cap and the open-position check, so an
        // hour the entry lane filled still records its favored row.
        if let Some((f, other)) = favored_side(r, secs_left, yes, no, &fee) {
            let taken = |s: &str| lock(&g.held).contains(&held_key(ANCHOR_LANE_FAVORED, &market_key, s));
            if !taken("YES") && !taken("NO") {
                let rows = std::iter::once((ANCHOR_LANE_FAVORED, f)).chain(other.map(|o| (ANCHOR_LANE_FAVORED_CTRL, o)));
                for (lane, p) in rows {
                    let side = if p.is_yes { "YES" } else { "NO" };
                    let token = if p.is_yes { &market.yes_token } else { &market.no_token };
                    let depth = if p.is_yes { yes.ask_depth } else { no.ask_depth };
                    if crate::helpers::db::anchor_shadow_open(
                        &pool, &asset, lane, &ctx.squadron_id, &market_key, &market.condition_id,
                        token.as_str(), &market.market_name, side, close_s, p.ask, gates.contracts, p.fee, p.fair,
                        anchor.basis, sigma, r.z, secs_left, spot, strike, depth, None, Some(anchor.spread), spot_range,
                        drift_60m, drift_10m,
                    ).await {
                        lock(&g.held).insert(held_key(lane, &market_key, side));
                        if lane == ANCHOR_LANE_FAVORED {
                            info!("⚓ Anchor favored lane on {}: {} at ${:.3}, fair {:.3}, z {:.2}; recorded, never taken",
                                  market.market_name, side, p.ask, p.fair, r.z);
                        }
                    }
                }
            }
        }

        // [E142] The snapshot lane: the model's reading once per market, at the
        // first tick in its window with a readable anchor and a two-sided book,
        // whatever it says. The other lanes record only what passes their gates,
        // so none of them can answer whether fair adds anything to the mid.
        // Before the vol cap and the entry window, and it never trades.
        // Marked held first and written off the tick: a slow or failing database
        // never holds up an entry or an exit, and the sweep, which rebuilds
        // `held` from the ledger, lets a write that failed be tried again.
        if snapshot_window(secs_left) {
            if let (Some(mid_yes), Some(yes_ask), Some(no_ask)) = (Self::yes_mid(&ctx.snapshot), yes.ask, no.ask) {
                if lock(&g.held).insert(held_key(ANCHOR_LANE_SNAPSHOT, &market_key, "YES")) {
                    let row = crate::helpers::db::AnchorSnapshot {
                        asset: asset.clone(), squadron_id: ctx.squadron_id.clone(), market_key: market_key.clone(),
                        condition_id: market.condition_id.clone(), yes_token: market.yes_token.as_str().to_string(),
                        market: market.market_name.clone(), close_s, mid_yes, yes_ask, no_ask,
                        fair_yes: r.fair_yes, anchor_basis: anchor.basis, sigma, z: r.z, secs_left, spot, strike,
                        yes_ask_depth: yes.ask_depth, basis_spread: anchor.spread, spot_range, drift_60m, drift_10m,
                    };
                    let pool_c = pool.clone();
                    tokio::spawn(async move { crate::helpers::db::anchor_snapshot_open(&pool_c, &row).await });
                }
            }
        }

        if outside_window {
            idle("outside the entry window");
            return Ok(StrategySignal::NoSignal);
        }
        if over_vol_cap {
            dwell_reset(&mut lock(&g.dwell), &market_key);
            idle(&format!("realized vol {:.0}% above the {:.0}% regime cap", vol_ann * 100.0, vol_cap * 100.0));
            return Ok(StrategySignal::NoSignal);
        }

        // What this viper already holds: one position per market, from the map
        // the dispatcher fills; and the cap over every unsettled fill, from the
        // ledger (which outlives the map) plus anything the ledger has not seen.
        let open_notional = {
            let positions = ctx.positions.lock().await;
            let mine = |tok: &MarketId| positions.get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, tok.clone()));
            let held = [(mine(&market.yes_token), "YES"), (mine(&market.no_token), "NO")];
            if held.iter().any(|(p, _)| p.is_some()) {
                // Only a confirmed fill spends the side: a provisional position
                // can still be removed as a phantom, and that entry should stay
                // retryable.
                let confirmed = held.iter().filter(|(p, _)| p.is_some_and(|p| p.fill_effective_at(dc.ghost_mode).is_some()));
                for (_, side) in confirmed {
                    lock(&g.attempted).insert((market_key.clone(), side.to_string()), close_s);
                }
                idle("position already open on this market");
                return Ok(StrategySignal::NoSignal);
            }
            *lock(&g.open_notional) + unledgered_notional(&positions, &ctx.squadron_id, &lock(&g.ledgered))
        };
        let pick = choose_side(r, secs_left, yes, no, &gates, open_notional, fee);

        // The control lane is sampled on EVERY tick inside the gates, whatever
        // the entry rule decided, so it is drawn from the same population of
        // moments as the entries it is meant to falsify.
        if let Some(c) = control_side(r, secs_left, yes, no, &gates) {
            let side = if c.is_yes { "YES" } else { "NO" };
            let key = held_key(ANCHOR_LANE_CONTROL, &market_key, side);
            if !lock(&g.held).contains(&key) {
                let token = if c.is_yes { &market.yes_token } else { &market.no_token };
                let depth = if c.is_yes { yes.ask_depth } else { no.ask_depth };
                let fee_at = fee(c.ask);
                if crate::helpers::db::anchor_shadow_open(
                    &pool, &asset, ANCHOR_LANE_CONTROL, &ctx.squadron_id, &market_key, &market.condition_id,
                    token.as_str(), &market.market_name, side, close_s, c.ask, gates.contracts, fee_at, c.fair,
                    anchor.basis, sigma, r.z, secs_left, spot, strike, depth, None, Some(anchor.spread), spot_range,
                    drift_60m, drift_10m,
                ).await {
                    lock(&g.held).insert(key);
                    info!("⚓ Anchor control on {}: {} at ${:.3} is {:.3} over fair {:.3}; recorded, never taken",
                          market.market_name, side, c.ask, -c.edge, c.fair);
                }
            }
        }

        if favorite { return Ok(StrategySignal::NoSignal); }

        let pick = match pick {
            Ok(p) => p,
            Err(why) => {
                // [E126] Any refusal restarts this market's entry dwell; a run
                // that had lasted a second or more is worth a line, since a
                // dwell that never completes looks like no edge in the status.
                if let Some(since) = dwell_reset(&mut lock(&g.dwell), &market_key) {
                    if dc.anchor_entry_dwell_secs > 0 && now_s - since >= 1 {
                        info!("⏳ Anchor dwell reset at {}s by: {}", now_s - since, why.label());
                    }
                }
                idle(why.label());
                if matches!(why, Refusal::AskTooThin | Refusal::ObiAdverse | Refusal::ExposureCap | Refusal::AnchorAdrift | Refusal::TooCloseToStrike | Refusal::FadesDrift)
                    && crate::vipers::gate_log_permitted(STRATEGY_NAME, &asset, why.label(), GATE_LOG_INTERVAL_SECS)
                {
                    info!("⚓ Anchor hold on {}: {} (fair YES {:.3}, z {:.2}, T {}s)",
                          market.market_name, why.label(), r.fair_yes, r.z, secs_left);
                }
                return Ok(StrategySignal::NoSignal);
            }
        };
        // [B91] The daily drawdown limit binds Anchor as it binds every other
        // viper. Until 1.6.0 Anchor never asked: on 2026-11-04 it produced the
        // whole $3.65 loss that paused the rest, and was still free to buy.
        // Checked after the control lane, which records and never trades; a
        // record-only entry risks nothing either, so the limit does not stop it.
        if !dc.anchor_record_only && crate::vipers::drawdown_limit_hit(ctx) {
            dwell_reset(&mut lock(&g.dwell), &market_key);
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }
        let side: &'static str = if pick.is_yes { "YES" } else { "NO" };
        // [E126] The entry dwell: the pick must hold on consecutive ticks for
        // `anchor_entry_dwell_secs` before it is bought. Counted after the gates
        // and the drawdown limit (either resets or stops the run) and before the
        // once-per-hour and pending checks, which are about this side's past
        // orders and not about this tick's edge.
        let dwell_secs = dc.anchor_entry_dwell_secs;
        let since_s = dwell_clear_since(&mut lock(&g.dwell), &market_key, side, now_s);
        if !dwell_satisfied(since_s, now_s, dwell_secs) {
            idle(&format!("entry dwell: {side} has cleared every gate for {} s of {dwell_secs} s", now_s - since_s));
            return Ok(StrategySignal::NoSignal);
        }
        // One buy per side per hour, whether the position is still in the map,
        // already settled out of it, or on the ledger from an earlier session.
        if lock(&g.attempted).contains_key(&(market_key.clone(), side.to_string()))
            || lock(&g.held).contains(&held_key(ANCHOR_LANE_ENTRY, &market_key, side))
        {
            idle("already bought this side this hour");
            return Ok(StrategySignal::NoSignal);
        }
        let token = if pick.is_yes { market.yes_token.clone() } else { market.no_token.clone() };
        // [E149] Record only: the entry goes to the ledger at the ask and no
        // order is sent. One per market, as a position held to settlement would
        // allow. Nothing below this block runs, so nothing is pending, held or
        // counted as exposure.
        if dc.anchor_record_only {
            let recorded = ["YES", "NO"].iter().any(|s| lock(&g.held).contains(&held_key(ANCHOR_LANE_PAPER, &market_key, s)));
            if recorded {
                idle("record only: this hour's entry is recorded");
                return Ok(StrategySignal::NoSignal);
            }
            if crate::helpers::venue_status::paused() {
                idle(crate::helpers::venue_status::PAUSED_REASON);
                return Ok(StrategySignal::NoSignal);
            }
            let depth = if pick.is_yes { yes.ask_depth } else { no.ask_depth };
            // Marked before the write: a tick canceled by the strategy timeout
            // may still land its row, and the next tick must not add another.
            // The sweep rebuilds the marks, so a row that never landed is retried.
            let key = held_key(ANCHOR_LANE_PAPER, &market_key, side);
            lock(&g.held).insert(key.clone());
            if crate::helpers::db::anchor_shadow_open(
                &pool, &asset, ANCHOR_LANE_PAPER, &ctx.squadron_id, &market_key, &market.condition_id,
                token.as_str(), &market.market_name, side, close_s, pick.ask, gates.contracts, pick.fee, pick.fair,
                anchor.basis, sigma, r.z, secs_left, spot, strike, depth, None, Some(anchor.spread), spot_range,
                drift_60m, drift_10m,
            ).await {
                info!("⚓ Anchor record only on {}: would buy {} at ${:.3}, fair {:.3}, edge {:+.3} net of fee; no order sent",
                      market.market_name, side, pick.ask, pick.fair, pick.edge);
            } else {
                lock(&g.held).remove(&key);
            }
            idle("record only: no order sent");
            return Ok(StrategySignal::NoSignal);
        }
        // An order already out for this side waits for its fill or its forgetting
        // (`PENDING_FILL_SECS`) before the side is asked for again.
        if lock(&g.pending).get(token.as_str()).is_some_and(|pe| pe.sent_at.elapsed().as_secs() < PENDING_FILL_SECS) {
            idle("entry sent, awaiting the fill");
            return Ok(StrategySignal::NoSignal);
        }
        // [E109] The venue is not taking orders; the executor would hold the
        // entry, and the pending stash and ENTRY line must not pretend otherwise.
        if crate::helpers::venue_status::paused() {
            idle(crate::helpers::venue_status::PAUSED_REASON);
            return Ok(StrategySignal::NoSignal);
        }
        // The venue's own quote, not the f64 the rule priced from.
        let ask_dec = if pick.is_yes { ctx.snapshot.yes_ask } else { ctx.snapshot.no_ask };
        let fee_bps = (if pick.is_yes { market.yes_fee_bps } else { market.no_fee_bps }) as u16;
        let depth = if pick.is_yes { yes.ask_depth } else { no.ask_depth };
        lock(&g.pending).insert(token.as_str().to_string(), PendingEntry {
            squadron_id: ctx.squadron_id.clone(),
            market_key: market_key.clone(),
            condition_id: market.condition_id.clone(),
            market_name: market.market_name.clone(),
            side,
            close_s,
            fair: pick.fair,
            anchor_basis: anchor.basis,
            sigma,
            z: r.z,
            secs_left,
            spot,
            strike,
            ask_depth: depth,
            basis_spread: anchor.spread,
            spot_range,
            drift_60m,
            drift_10m,
            ghost: dc.ghost_mode,
            sent_at: Instant::now(),
        });
        crate::helpers::metrics::stash_entry_signals_json_for(STRATEGY_NAME, token.as_str(), serde_json::json!({
            "viper": "Anchor",
            "side": side,
            "ask": pick.ask,
            "fair": pick.fair,
            "edge_net_of_fee": pick.edge,
            "fee_per_share": pick.fee,
            "anchor_basis": anchor.basis,
            "anchor_samples": anchor.samples,
            "anchor_basis_spread": anchor.spread,
            "anchor_basis_sigmas": r.basis_sigmas,
            "spot_range_over_window": spot_range,
            "sigma_per_sqrt_sec": sigma,
            "vol_annualized": vol_ann,
            "z": r.z,
            "secs_to_close": secs_left,
            "spot": spot,
            "strike": strike,
            "ask_depth": depth,
            "exit": "settlement",
            "entry_dwell_secs": dwell_secs,
            "dwell_held_secs": now_s - since_s,
        }));
        info!(
            "⚓ Anchor {} ENTRY on {}: fair {:.3} vs ask ${:.3}, edge {:+.3} net of fee | anchor {:+.0} over {} samples \
             (spread {:.0}, {:.2} window σ; feed range {} over the window), sigma {:.2e}/√s ({:.0}% ann.), z {:.2}, T {}s, K ${:.2} | {} contracts{}",
            side, market.market_name, pick.fair, pick.ask, pick.edge, -anchor.basis, anchor.samples,
            anchor.spread, r.basis_sigmas, spot_range.map_or("n/a".to_string(), |x| format!("{x:.0}")),
            sigma, vol_ann * 100.0, r.z, secs_left, strike, dc.anchor_contracts,
            if dc.ghost_mode { " (simulated)" } else { "" },
        );
        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id: token,
                price: ask_dec,
                shares: dc.anchor_contracts,
                fee_bps,
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market_key,
                order_type: TimeInForce::Fak,
                post_only: false,
                ghost_mode: dc.ghost_mode,
            },
            pair_params: None,
        })
    }

    /// The bookkeeping (ledger rows for new fills, settlements for closed ones),
    /// then the exit dial: with it off the position rides to settlement, which
    /// the venue's own sweep books (or, for a simulated position, this viper's).
    async fn evaluate_exit(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        if ctx.market_class.as_deref().is_some_and(|c| c != "crypto") {
            return Ok(StrategySignal::NoSignal);
        }
        self.ledger_fills(ctx).await;
        self.sweep_ledger(ctx).await;
        Ok(self.manage_exit(ctx).await.unwrap_or(StrategySignal::NoSignal))
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { STRATEGY_NAME.to_string() }
    fn venue(&self) -> &'static str { "Hourly" }
    fn max_exposure(&self) -> Decimal { config::ANCHOR_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Taker at the ask; hold to settlement, or take profit at the bid when the exit dial is on" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fee(p: f64) -> f64 { 0.07 * p * (1.0 - p) }

    /// The inverse must undo the CDF across the band the sampler reads.
    #[test]
    fn the_inverse_normal_undoes_the_cdf() {
        for p in [0.15, 0.2, 0.3, 0.5, 0.7, 0.8, 0.85] {
            let back = norm_cdf(norm_ppf(p));
            assert!((back - p).abs() < 1e-6, "p={p} round-tripped to {back}");
        }
        assert!((norm_ppf(0.5)).abs() < 1e-9);
        assert!(norm_ppf(0.975) > 1.959 && norm_ppf(0.975) < 1.961);
    }

    /// A mid that is exactly the model's fair at a known offset gives that
    /// offset back as the basis, and the reading from that basis gives the mid
    /// back as fair.
    #[test]
    fn the_implied_basis_inverts_the_model() {
        let (spot, strike, sigma, t): (f64, f64, f64, f64) = (83_200.0, 83_100.0, 4.0e-5, 1800.0);
        let basis = 93.0;
        let fair = norm_cdf(((spot - basis) / strike).ln() / (sigma * t.sqrt()));
        let b = implied_basis(spot, strike, fair, sigma, t).expect("in band");
        assert!((b - basis).abs() < 0.5, "basis {b} vs {basis}");
        let r = reading(spot, strike, b, sigma, t, 600.0).unwrap();
        assert!((r.fair_yes - fair).abs() < 1e-6);
        assert!(implied_basis(spot, strike, 0.95, sigma, t).is_none(), "outside the sample band");
        assert!(implied_basis(spot, strike, 0.5, 0.0, t).is_none(), "no sigma, no sample");
    }

    /// The anchor needs enough samples, old enough, spread far enough apart,
    /// and reads the median of exactly those.
    #[test]
    fn the_anchor_is_the_median_of_the_aged_samples_or_nothing() {
        let now = 10_000;
        let mut s = VecDeque::new();
        for i in 0..40 {
            // 40 samples 10 s apart, ages 60..450; the odd ones carry an outlier
            s.push_back((now - 60 - i * 10, if i % 2 == 1 { 500.0 } else { 90.0 + i as f64 }));
        }
        let a = anchor_from(&s, now, 60, 600, 20, 300).expect("ready");
        assert_eq!(a.samples, 40);
        assert_eq!(a.span_secs, 390);
        assert!(a.basis > 90.0 && a.basis < 500.0, "median {}", a.basis);
        // Half the samples sit near 100 and half at 500: the interquartile range spans the gap.
        assert!(a.spread > 350.0 && a.spread < 420.0, "spread {}", a.spread);
        let tight: VecDeque<_> = (0..40).map(|i| (now - 60 - i * 10, 90.0 + (i % 3) as f64)).collect();
        assert!(anchor_from(&tight, now, 60, 600, 20, 300).unwrap().spread <= 2.0, "a steady level reads tight");
        // With fewer than eight samples the spread is the full range, not a quartile guess.
        let few: VecDeque<_> = [10.0, 50.0, 20.0, 40.0, 30.0].iter().enumerate()
            .map(|(i, b)| (now - 60 - i as i64 * 100, *b)).collect();
        let a = anchor_from(&few, now, 60, 600, 5, 300).unwrap();
        assert!((a.spread - 40.0).abs() < 1e-9, "range of five samples, got {}", a.spread);
        assert!(anchor_from(&s, now, 60, 600, 41, 300).is_none(), "too few");
        assert!(anchor_from(&s, now, 60, 600, 20, 400).is_none(), "span too short");
        // Everything younger than the minimum age is excluded.
        let young: VecDeque<_> = (0..40).map(|i| (now - i, 1.0)).collect();
        assert!(anchor_from(&young, now, 60, 600, 20, 300).is_none());
    }

    /// Sigma from a series with a constant 5 s log step is that step per √5.
    #[test]
    fn sigma_is_the_per_second_variance_of_log_returns() {
        let mut s = VecDeque::new();
        let (mut p, step) = (80_000.0_f64, 1.0e-4_f64);
        for i in 0..=300 {
            s.push_back((i * 5, p));
            p *= if i % 2 == 0 { (step).exp() } else { (-step).exp() };
        }
        let sigma = sigma_from_samples(&s, 200).unwrap();
        assert!((sigma - step / 5.0_f64.sqrt()).abs() < 1e-9, "sigma {sigma}");
        assert!(sigma_from_samples(&s, 400).is_none(), "below the return floor");
    }

    fn gates() -> Gates {
        Gates {
            min_edge: 0.04, max_z: 1.0, min_z: 0.10, max_basis_sigmas: 1.0, min_price: 0.20, max_price: 0.60,
            min_secs_to_close: 300, max_secs_to_close: 1800, contracts: 10.0, max_exposure: 12.0,
            obi_adverse_block: -0.60, max_adverse_drift: 0.0,
        }
    }
    fn q(ask: f64, depth: f64) -> SideQuote { SideQuote { ask: Some(ask), ask_depth: depth, obi: 0.0 } }

    /// [E126] The entry dwell: a run of clear ticks admits the side only once it
    /// has lasted the dwell; a refusal, a gap in the ticks, or the pick flipping
    /// to the other side starts the count over; a dwell of zero is off.
    #[test]
    fn the_entry_dwell_counts_consecutive_clear_ticks_only() {
        let mut runs = DwellRuns::new();
        assert!(dwell_satisfied(dwell_clear_since(&mut runs, "m", "NO", 1000), 1000, 0), "zero is off: the first clear tick buys");
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", 1000), 1000);
        for t in 1001..1020 { assert_eq!(dwell_clear_since(&mut runs, "m", "NO", t), 1000); }
        assert!(!dwell_satisfied(1000, 1019, 20), "19 s of 20");
        assert!(dwell_satisfied(dwell_clear_since(&mut runs, "m", "NO", 1020), 1020, 20), "20 s of 20");
        // A refusal restarts the count, and says when the broken run began.
        assert_eq!(dwell_reset(&mut runs, "m"), Some(1000));
        assert_eq!(dwell_reset(&mut runs, "m"), None, "nothing left to break");
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", 1021), 1021);
        // So does a gap longer than DWELL_GAP_SECS between clear ticks.
        let t = 1021 + DWELL_GAP_SECS + 1;
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", t), t);
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", t + DWELL_GAP_SECS), t, "a gap of exactly the allowance continues the run");
        // The pick flipping sides restarts it, and the old side's run is gone.
        let t2 = t + DWELL_GAP_SECS + 1;
        assert_eq!(dwell_clear_since(&mut runs, "m", "YES", t2), t2);
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", t2 + 1), t2 + 1);
        // Another market's run is independent, and a refusal there leaves this one alone.
        assert_eq!(dwell_clear_since(&mut runs, "other", "NO", t2 + 1), t2 + 1);
        assert_eq!(dwell_reset(&mut runs, "other"), Some(t2 + 1));
        assert_eq!(dwell_clear_since(&mut runs, "m", "NO", t2 + 2), t2 + 1);
    }

    /// [E108] The drift gate refuses the side the hour ran against, by more than
    /// the cap, and only that side; a zero cap disables it.
    #[test]
    fn the_drift_gate_refuses_only_the_side_the_hour_ran_against() {
        assert!(fades_drift(true, -0.004, 0.003), "YES after a 0.4% fall");
        assert!(!fades_drift(true, 0.004, 0.003), "YES after a rise rides the drift");
        assert!(fades_drift(false, 0.004, 0.003), "NO after a 0.4% rise");
        assert!(!fades_drift(false, -0.004, 0.003));
        assert!(!fades_drift(true, -0.002, 0.003), "inside the cap is not a trend");
        assert!(!fades_drift(true, -0.004, 0.0), "zero cap disables");
        assert!(!fades_drift(true, f64::NAN, 0.003), "unreadable drift leaves the gate open");
    }

    /// [E108] Through the entry rule: a cheap YES after a fall is refused with
    /// its own reason, the same book after a rise is bought, and a NO the drift
    /// favors is bought while the YES it ran against is skipped. The control
    /// lane applies the same gate.
    #[test]
    fn choose_side_sits_out_a_fade_of_the_hours_drift() {
        let fee = |_: f64| 0.01;
        let g = Gates { max_adverse_drift: 0.003, ..gates() };
        let fell = Reading { fair_yes: 0.40, z: 0.3, basis_sigmas: 0.1, drift_frac: -0.005 };
        assert_eq!(choose_side(fell, 1200, q(0.30, 50.0), q(0.75, 50.0), &g, 0.0, fee), Err(Refusal::FadesDrift));
        let rose = Reading { drift_frac: 0.005, ..fell };
        assert!(matches!(choose_side(rose, 1200, q(0.30, 50.0), q(0.75, 50.0), &g, 0.0, fee), Ok(Pick { is_yes: true, .. })));
        // Both sides cheap against the reading: the one the drift favors wins.
        let both = Reading { fair_yes: 0.50, z: 0.3, basis_sigmas: 0.1, drift_frac: -0.005 };
        assert!(matches!(choose_side(both, 1200, q(0.40, 50.0), q(0.40, 50.0), &g, 0.0, fee), Ok(Pick { is_yes: false, .. })));
        // The same gates with the cap off buy the YES after the fall as before.
        assert!(matches!(choose_side(fell, 1200, q(0.30, 50.0), q(0.75, 50.0), &gates(), 0.0, fee), Ok(Pick { is_yes: true, .. })));
        // Control: the expensive side is NO here (fair NO 0.50 vs ask 0.55), the
        // other side of a cheap YES. After a fall the entry rule refuses that YES,
        // so the control stands aside with it; after a rise the YES trades and
        // the control records, the two lanes drawn from the same moments.
        let control_fell = Reading { fair_yes: 0.50, z: 0.3, basis_sigmas: 0.1, drift_frac: -0.005 };
        assert!(control_side(control_fell, 1200, q(0.30, 50.0), q(0.55, 50.0), &g).is_none());
        let control_rose = Reading { drift_frac: 0.005, ..control_fell };
        assert!(control_side(control_rose, 1200, q(0.30, 50.0), q(0.55, 50.0), &g).is_some_and(|p| !p.is_yes));
    }

    /// A fill the ledger already holds is counted from the ledger, not twice;
    /// a provisional or not-yet-ledgered position is counted here; another
    /// viper's or another squadron's position is not this viper's exposure.
    #[test]
    fn unledgered_notional_counts_only_this_vipers_unknown_fills() {
        use crate::state::{Position, PositionKey, PositionMap};
        let now = Utc::now();
        let pos = |shares: i64, entry: &str, confirmed: bool| Position {
            shares: Decimal::from(shares),
            avg_entry: entry.parse().unwrap(),
            opened_at: now,
            close_time: None,
            market_name: "Bitcoin price at 3PM".into(),
            pair_token_id: MarketId::new("tok"),
            fill_confirmed_at: confirmed.then_some(now),
            paired_leg_token_id: None,
            entry_fee: Decimal::ZERO,
        };
        let mut map = PositionMap::new();
        map.insert(PositionKey::new("btc-open", STRATEGY_NAME, MarketId::new("ledgered")), pos(10, "0.44", true));
        map.insert(PositionKey::new("btc-open", STRATEGY_NAME, MarketId::new("provisional")), pos(5, "0.30", false));
        map.insert(PositionKey::new("btc-open", STRATEGY_NAME, MarketId::new("fresh")), pos(2, "0.50", true));
        map.insert(PositionKey::new("btc-open", "FairValueStrategy", MarketId::new("fv")), pos(10, "0.60", true));
        map.insert(PositionKey::new("eth-open", STRATEGY_NAME, MarketId::new("eth")), pos(10, "0.60", true));
        let ledgered: HashSet<String> = ["ledgered".to_string()].into_iter().collect();
        let got = unledgered_notional(&map, "btc-open", &ledgered);
        assert!((got - (1.5 + 1.0)).abs() < 1e-9, "got {got}: the provisional and the fresh fill, not the ledgered one");
        assert_eq!(unledgered_notional(&map, "sol-open", &ledgered), 0.0);
    }

    /// The cheap side is bought: fair YES 0.52 against a 0.44 ask clears four
    /// cents net of fee, while NO at 0.58 against 0.48 fair does not.
    #[test]
    fn the_rule_buys_the_cheap_side_and_only_inside_its_gates() {
        let r = Reading { fair_yes: 0.52, z: 0.3, basis_sigmas: 0.1, drift_frac: 0.0 };
        let p = choose_side(r, 1200, q(0.44, 50.0), q(0.58, 50.0), &gates(), 0.0, fee).unwrap();
        assert!(p.is_yes);
        assert!((p.edge - (0.52 - 0.44 - fee(0.44))).abs() < 1e-12);
        // The same book one minute from the close, or far from the strike, is refused before pricing.
        assert_eq!(choose_side(r, 60, q(0.44, 50.0), q(0.58, 50.0), &gates(), 0.0, fee), Err(Refusal::OutsideWindow));
        assert_eq!(choose_side(Reading { fair_yes: 0.52, z: 1.5, basis_sigmas: 0.1, drift_frac: 0.0 }, 1200, q(0.44, 50.0), q(0.58, 50.0), &gates(), 0.0, fee),
                   Err(Refusal::TooFarFromStrike));
        // A thin ask, an all-offer book, and a full lane each stop the side that otherwise qualified.
        assert_eq!(choose_side(r, 1200, q(0.44, 4.0), q(0.58, 50.0), &gates(), 0.0, fee), Err(Refusal::AskTooThin));
        let toxic = SideQuote { ask: Some(0.44), ask_depth: 50.0, obi: -0.9 };
        assert_eq!(choose_side(r, 1200, toxic, q(0.58, 50.0), &gates(), 0.0, fee), Err(Refusal::ObiAdverse));
        assert_eq!(choose_side(r, 1200, q(0.44, 50.0), q(0.58, 50.0), &gates(), 9.0, fee), Err(Refusal::ExposureCap));
        // Outside the price band the edge is never computed.
        assert_eq!(choose_side(Reading { fair_yes: 0.80, z: 0.8, basis_sigmas: 0.1, drift_frac: 0.0 }, 1200, q(0.70, 50.0), q(0.32, 50.0), &gates(), 0.0, fee),
                   Err(Refusal::EdgeBelowBar), "NO at 0.32 against fair 0.20 is dear; YES at 0.70 is outside the band");
        // No ask at all on either side.
        let none = SideQuote { ask: None, ask_depth: 0.0, obi: -1.0 };
        assert_eq!(choose_side(r, 1200, none, none, &gates(), 0.0, fee), Err(Refusal::NoAsk));
    }

    /// The reported refusal is the gate the best side reached, not the first in the list.
    #[test]
    fn the_refusal_names_the_binding_gate() {
        let r = Reading { fair_yes: 0.52, z: 0.3, basis_sigmas: 0.1, drift_frac: 0.0 };
        // YES has the edge but no depth; NO fails earlier on price. The answer is depth.
        assert_eq!(choose_side(r, 1200, q(0.44, 1.0), q(0.70, 50.0), &gates(), 0.0, fee), Err(Refusal::AskTooThin));
    }

    /// At the strike the model has no opinion: a cheap side there is the
    /// market's view, and both lanes stand aside. Zero disables the gate.
    #[test]
    fn the_rule_stands_aside_at_the_strike_on_both_lanes() {
        let at_strike = Reading { fair_yes: 0.47, z: 0.05, basis_sigmas: 0.1, drift_frac: 0.0 };
        assert_eq!(choose_side(at_strike, 1796, q(0.40, 400.0), q(0.62, 400.0), &gates(), 0.0, fee),
                   Err(Refusal::TooCloseToStrike), "YES at 0.40 against 0.47 is the 2026-10-22 7 PM loss");
        assert!(control_side(at_strike, 1796, q(0.40, 400.0), q(0.62, 400.0), &gates()).is_none(),
                "the control lane is drawn from the same moments");
        let mut open = gates();
        open.min_z = 0.0;
        assert!(choose_side(at_strike, 1796, q(0.40, 400.0), q(0.62, 400.0), &open, 0.0, fee).is_ok(), "zero disables the gate");
        // Just past the bound the rule prices as before.
        let near = Reading { fair_yes: 0.549, z: 0.12, basis_sigmas: 0.1, drift_frac: 0.0 };
        assert!(choose_side(near, 1226, q(0.46, 60.0), q(0.56, 60.0), &gates(), 0.0, fee).unwrap().is_yes,
                "the 2026-10-22 6 AM win at z 0.12 still trades");
    }

    /// An anchor offset of a window sigma or more is a lagged move, not a level:
    /// the reading reports it in sigmas of the sample window and both lanes
    /// refuse it, whatever the time to close.
    #[test]
    fn an_anchor_adrift_by_a_window_sigma_is_refused_on_both_lanes() {
        // 2026-10-23 09:30 ET: spot 81,614.67, strike 81,499.99, offset $123.66,
        // sigma 4.06e-5/√s, 1,800 s left, 600 s sample window: σ√W·S is about $81.
        let r = reading(81_614.67, 81_499.99, 123.66, 4.06e-5, 1800.0, 600.0).unwrap();
        assert!(r.basis_sigmas > 1.45 && r.basis_sigmas < 1.6, "offset in window sigmas {}", r.basis_sigmas);
        assert!(r.z < 0.1, "the lagged level sat at the strike, z {}", r.z);
        // Both gates trip; the adrift one is reported, being the more specific cause.
        assert_eq!(choose_side(r, 1800, q(0.63, 100.0), q(0.37, 18.0), &gates(), 0.0, fee), Err(Refusal::AnchorAdrift),
                   "NO at 0.37 against the lagged 0.53 fair is the trade that lost");
        assert!(control_side(r, 1800, q(0.63, 100.0), q(0.37, 18.0), &gates()).is_none());
        // Zero disables the gate and the strike gate then answers.
        let mut g = gates();
        g.max_basis_sigmas = 0.0;
        assert_eq!(choose_side(r, 1800, q(0.63, 100.0), q(0.37, 18.0), &g, 0.0, fee), Err(Refusal::TooCloseToStrike));
        // The same offset reads the same with five minutes left as with thirty:
        // the scale is the sample window, not the time to close.
        let late = reading(81_614.67, 81_499.99, 123.66, 4.06e-5, 300.0, 600.0).unwrap();
        assert!((late.basis_sigmas - r.basis_sigmas).abs() < 1e-9);
        // The largest honest offset in the ledger, $24 on a $61 window sigma,
        // clears the offset gate early and late in the hour alike; the fair it
        // prices moves with T (and so does the edge), but the offset reading
        // does not.
        for t in [1464.0, 320.0] {
            let steady = reading(81_575.23, 81_499.99, 24.27, 3.054e-5, t, 600.0).unwrap();
            assert!(steady.basis_sigmas > 0.35 && steady.basis_sigmas < 0.45, "T {t}: {}", steady.basis_sigmas);
            assert!(!anchor_adrift(steady.basis_sigmas, gates().max_basis_sigmas), "T {t}: an honest offset is not adrift");
        }
        let steady = reading(81_575.23, 81_499.99, 24.27, 3.054e-5, 1464.0, 600.0).unwrap();
        assert!(choose_side(steady, 1464, q(0.77, 100.0), q(0.24, 400.0), &gates(), 0.0, fee).is_ok(),
                "the 2026-10-23 1 AM win still trades");
    }

    /// The feed's range over the sample window is read from the spot series
    /// the vol sampler already keeps, over the same ages as the anchor.
    #[test]
    fn the_spot_range_covers_only_the_anchor_window() {
        let now = 10_000;
        let mut s = VecDeque::new();
        for i in 0..200 {
            // Five-second spot samples: flat at 81,400, with a $211 rally only
            // inside the last twelve minutes (ages 0 to 720).
            let age = i * 5;
            let p = if age <= 720 { 81_400.0 + 211.0 * (1.0 - age as f64 / 720.0) } else { 81_400.0 };
            s.push_back((now - age, p));
        }
        let over_window = spot_range_from(&s, now, 60, 600).unwrap();
        assert!(over_window > 150.0 && over_window < 165.0, "{over_window}: the part of the rally inside ages 60 to 600");
        assert_eq!(spot_range_from(&s, now, 900, 1000), Some(0.0), "flat before the rally");
        assert_eq!(spot_range_from(&s, now, 5000, 6000), None, "no samples that old");
    }

    /// The ledger round trip: open, hold, settle, summarize.
    #[tokio::test]
    async fn the_shadow_ledger_opens_holds_and_settles() {
        use sqlx::sqlite::SqlitePoolOptions;
        use crate::helpers::db;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        let close_s = Utc::now().timestamp() + 900;
        assert!(db::anchor_shadow_open(
            &p, "btc", db::ANCHOR_LANE_ENTRY, "btc-open", "cid-1", "cid-1", "tok-yes", "Bitcoin price at 3PM", "YES", close_s,
            0.44, 10.0, fee(0.44), 0.52, 93.0, 4.0e-5, 0.3, 900, 83_200.0, 83_100.0, 50.0, Some(true), Some(12.0), Some(40.0), None, None,
        ).await);
        assert!(db::anchor_shadow_holds(&p, "btc", db::ANCHOR_LANE_ENTRY, "cid-1", "YES").await);
        assert!(!db::anchor_shadow_holds(&p, "btc", db::ANCHOR_LANE_ENTRY, "cid-1", "NO").await, "the other side is still free");
        assert!(!db::anchor_shadow_holds(&p, "btc", db::ANCHOR_LANE_CONTROL, "cid-1", "YES").await, "the control lane is a different ledger");
        assert!(!db::anchor_shadow_holds(&p, "btc", db::ANCHOR_LANE_ENTRY, "cid-2", "YES").await);
        assert!((db::anchor_shadow_open_notional(&p, "btc").await - 4.4).abs() < 1e-9);
        let (spread, range): (Option<f64>, Option<f64>) = sqlx::query_as(
            "SELECT basis_spread, spot_range FROM anchor_shadow WHERE token_id = 'tok-yes'"
        ).fetch_one(&p).await.unwrap();
        assert_eq!((spread, range), (Some(12.0), Some(40.0)), "the window readings are on the row");
        let open = db::anchor_shadow_open_rows(&p, "btc").await.expect("a readable ledger");
        assert_eq!(open.len(), 1);
        assert_eq!((open[0].lane.as_str(), open[0].market_key.as_str()), ("entry", "cid-1"));
        assert_eq!((open[0].squadron_id.as_str(), open[0].ghost), ("btc-open", Some(true)));
        assert_eq!(open[0].close_s, close_s);
        let pnl = (1.0 - 0.44 - fee(0.44)) * 10.0;
        assert!(db::anchor_shadow_close(&p, open[0].id, 1.0, "settlement", pnl).await);
        assert!(!db::anchor_shadow_close(&p, open[0].id, 1.0, "settlement", pnl).await, "closed once");
        assert!(db::anchor_shadow_open_rows(&p, "btc").await.unwrap().is_empty());
        let s = db::anchor_shadow_summary(&p, "btc", db::ANCHOR_LANE_ENTRY).await;
        assert_eq!((s.closed, s.wins, s.open), (1, 1, 0));
        assert!((s.net_usd - pnl).abs() < 1e-9);
        assert!((s.net_per_contract - pnl / 10.0).abs() < 1e-9);
    }

    fn rule(tp: f64, edge: f64) -> ExitRule { ExitRule { take_profit_pct: tp, fair_edge: edge } }

    /// The 2026-11-02 case: bought at 0.34, the bid ran to about 0.82 (+140%
    /// gross) and the hold went to zero. At +100% the dial sells it.
    #[test]
    fn the_take_profit_sells_a_doubled_holding() {
        let (entry, bid) = (0.34, 0.82);
        let why = exit_decision(entry, fee(entry), bid, fee(bid), None, &rule(1.0, 0.02));
        let Some(ExitWhy::TakeProfit(gain)) = why else { panic!("expected a take-profit, got {why:?}") };
        let cost = entry + fee(entry);
        assert!((gain - (bid - fee(bid) - cost) / cost).abs() < 1e-12, "gain is net of both fees");
        assert!(gain > 1.0 && gain < 1.4);
        // Short of the target, and with no model reading, it holds.
        assert_eq!(exit_decision(entry, fee(entry), 0.60, fee(0.60), None, &rule(1.0, 0.02)), None);
        // Zero turns the trigger off.
        assert_eq!(exit_decision(entry, fee(entry), bid, fee(bid), None, &rule(0.0, 0.02)), None);
    }

    /// The fair-value trigger sells when the market pays more than the model's
    /// value by the margin, and not otherwise.
    #[test]
    fn the_fair_value_trigger_sells_when_the_market_overpays() {
        let (entry, bid) = (0.40, 0.70);
        let net = bid - fee(bid);
        let r = rule(0.0, 0.02);
        assert_eq!(exit_decision(entry, fee(entry), bid, fee(bid), Some(net - 0.03), &r), Some(ExitWhy::OverFair(net - 0.03)));
        assert_eq!(exit_decision(entry, fee(entry), bid, fee(bid), Some(net - 0.01), &r), None, "inside the margin it holds");
        assert_eq!(exit_decision(entry, fee(entry), bid, fee(bid), Some(0.90), &r), None, "the model says it is worth more");
    }

    /// Profit-only: the model calling a loser overpriced does not sell it, and
    /// neither does a bid that only covers the fees.
    #[test]
    fn the_exit_never_sells_at_a_loss() {
        let entry = 0.40;
        let r = rule(0.01, -0.10);
        assert_eq!(exit_decision(entry, fee(entry), 0.30, fee(0.30), Some(0.10), &r), None);
        let breakeven_gross = entry + fee(entry) + 0.001;
        assert_eq!(exit_decision(entry, fee(entry), breakeven_gross, fee(breakeven_gross), Some(0.0), &r), None,
                   "the exit fee takes it under cost");
        assert_eq!(exit_decision(entry, fee(entry), 0.0, 0.0, Some(0.0), &r), None, "no bid, no sale");
    }

    /// The peak only rises, and a holding sold before its close is found on
    /// the trade list by market, side and time, settlements excluded.
    #[tokio::test]
    async fn the_ledger_keeps_the_peak_and_finds_the_exit() {
        use sqlx::sqlite::SqlitePoolOptions;
        use crate::helpers::db;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        let close_s = Utc::now().timestamp() + 900;
        assert!(db::anchor_shadow_open(
            &p, "btc", db::ANCHOR_LANE_ENTRY, "btc-open", "cid-1", "cid-1", "tok-no", "Bitcoin price at 3PM", "NO", close_s,
            0.34, 5.0, fee(0.34), 0.42, 20.0, 4.0e-5, 0.3, 1200, 83_200.0, 83_100.0, 50.0, Some(false), None, None, None, None,
        ).await);
        let row = db::anchor_shadow_open_rows(&p, "btc").await.unwrap().remove(0);
        assert_eq!(row.peak_bid, None);
        assert!(db::anchor_shadow_peak(&p, row.id, 0.82, 700).await);
        assert!(!db::anchor_shadow_peak(&p, row.id, 0.60, 300).await, "a lower bid does not lower the peak");
        let row = db::anchor_shadow_open_rows(&p, "btc").await.unwrap().remove(0);
        assert_eq!(row.peak_bid, Some(0.82));

        let since = row.opened_at.clone();
        assert_eq!(db::anchor_exits_since(&p, STRATEGY_NAME, &row.market, "NO", &since).await.unwrap(), None);
        let ins = |strategy: &'static str, side: &'static str, px: &'static str, shares: &'static str, pnl: &'static str, reason: &'static str| {
            let p = p.clone();
            async move {
                sqlx::query("INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
                             VALUES (?, ?, 'Bitcoin price at 3PM', ?, '0.34', ?, ?, ?, ?)")
                    .bind(Utc::now().to_rfc3339()).bind(strategy).bind(side).bind(px).bind(shares).bind(pnl).bind(reason)
                    .execute(&p).await.unwrap();
            }
        };
        ins(STRATEGY_NAME, "NO", "1.00", "5", "3.20", "Settlement (won — simulated)").await;
        ins(STRATEGY_NAME, "YES", "0.80", "5", "2.00", "AnchorTP: other side").await;
        ins("FairValueStrategy", "NO", "0.80", "5", "2.00", "FairValueTP").await;
        assert_eq!(db::anchor_exits_since(&p, STRATEGY_NAME, &row.market, "NO", &since).await.unwrap(), None,
                   "settlements, the other side and other vipers are not this holding's exit");
        ins(STRATEGY_NAME, "NO", "0.80", "2", "0.85", "AnchorTP: first").await;
        ins(STRATEGY_NAME, "NO", "0.78", "3", "1.20", "AnchorTP: rest").await;
        let x = db::anchor_exits_since(&p, STRATEGY_NAME, &row.market, "NO", &since).await.unwrap().unwrap();
        assert!((x.shares - 5.0).abs() < 1e-12);
        assert!((x.pnl - 2.05).abs() < 1e-12);
        assert!((x.avg_price - (0.80 * 2.0 + 0.78 * 3.0) / 5.0).abs() < 1e-12);
        assert_eq!(x.reason, "AnchorTP: rest");
    }

    /// A real position's settlement is the venue's to book. The ledger waits
    /// while the position row is open with no settlement trade (the venue has
    /// decided the market and not paid it out yet), follows the trade list
    /// once the sweep has written the trade, and scores the resolution alone
    /// only when the row is gone with no trade behind it. [B128]
    #[tokio::test]
    async fn a_real_settlement_waits_for_the_venue_to_book_it() {
        use crate::helpers::db;
        use sqlx::sqlite::SqlitePoolOptions;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        let close_s = Utc::now().timestamp() - 60;
        let (token, market) = ("KXXRPD-T1#yes", "Ripple price at 6am");
        assert!(db::anchor_shadow_open(
            &p, "xrp", db::ANCHOR_LANE_ENTRY, "xrp-open", "KXXRPD-T1", "KXXRPD-T1", token, market, "YES", close_s,
            0.40, 5.0, fee(0.40), 0.46, 0.0, 5.0e-5, 0.1, 958, 0.9395, 0.9399, 542.0, Some(false), None, None, None, None,
        ).await);
        let row = db::anchor_shadow_open_rows(&p, "xrp").await.unwrap().remove(0);
        let positions = std::sync::Arc::new(tokio::sync::Mutex::new(crate::state::PositionMap::new()));
        let scope = crate::state::TradeScope::crypto("xrp", "", "xrp");
        db::record_open_position(&p, &scope, "xrp-open", STRATEGY_NAME, token, market, "YES",
                                 Decimal::new(40, 2), Decimal::from(5), false).await;
        let pnl = (0.0 - 0.40 - fee(0.40)) * 5.0;
        let book = |p: sqlx::SqlitePool, positions: std::sync::Arc<tokio::sync::Mutex<crate::state::PositionMap>>, row: db::AnchorShadow| async move {
            AnchorStrategy::book_settlement(&positions, &p, "xrp", Some("crypto"), &row, 0.0, pnl).await
        };
        assert_eq!(book(p.clone(), positions.clone(), row.clone()).await, Booked::Pending,
                   "decided at the venue, not paid out: the row is open and no trade exists");
        sqlx::query("INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason)
                     VALUES (?, ?, ?, 'YES', '0.40', '0', '5', '-2.084', 'Settlement (lost — cash settled)')")
            .bind(Utc::now().to_rfc3339()).bind(STRATEGY_NAME).bind(market).execute(&p).await.unwrap();
        assert_eq!(book(p.clone(), positions.clone(), row.clone()).await, Booked::Venue, "the venue sweep wrote the trade");
        sqlx::query("DELETE FROM trades").execute(&p).await.unwrap();
        db::close_open_position(&p, STRATEGY_NAME, token).await;
        assert_eq!(book(p.clone(), positions.clone(), row.clone()).await, Booked::VenueUnrecorded,
                   "row gone, no trade: scored from the resolution alone");
    }

    /// The control lane takes the side the model calls dear by the entry margin,
    /// inside the same band and window, and nothing else.
    #[test]
    fn the_control_lane_records_the_expensive_side_only() {
        let r = Reading { fair_yes: 0.40, z: 0.3, basis_sigmas: 0.1, drift_frac: 0.0 };
        // YES at 0.46 is six cents dear; NO at 0.56 against fair 0.60 is cheap, not a control.
        let c = control_side(r, 1200, q(0.46, 50.0), q(0.56, 50.0), &gates()).expect("a control");
        assert!(c.is_yes);
        assert!((c.edge - (0.40 - 0.46)).abs() < 1e-12);
        assert!(control_side(r, 1200, q(0.42, 50.0), q(0.56, 50.0), &gates()).is_none(), "two cents dear is inside the margin");
        assert!(control_side(r, 100, q(0.46, 50.0), q(0.56, 50.0), &gates()).is_none(), "outside the window");
        assert!(control_side(r, 1200, q(0.46, 2.0), q(0.56, 50.0), &gates()).is_none(), "a thin ask is not a print we could have hit");
        assert!(control_side(r, 1200, q(0.70, 50.0), q(0.32, 50.0), &gates()).is_none(), "outside the band on both sides");
    }

    /// [E128] The favored lane takes the dear side only inside its fixed rule,
    /// with the other side of the same moment as its complement.
    #[test]
    fn the_favored_lane_is_the_pre_registered_rule_and_carries_its_complement() {
        let fee = |p: f64| 0.07 * p * (1.0 - p);
        // Fair YES 0.78, z 1.3: YES at 0.70 is eight cents cheap before the ~1.5c fee.
        let r = Reading { fair_yes: 0.78, z: 1.3, basis_sigmas: 0.1, drift_frac: 0.0 };
        let (f, other) = favored_side(r, 900, q(0.70, 50.0), q(0.31, 50.0), fee).expect("a favored pick");
        assert!(f.is_yes && (f.ask - 0.70).abs() < 1e-12);
        assert!((f.edge - (0.78 - 0.70 - fee(0.70))).abs() < 1e-12);
        let o = other.expect("the complement");
        assert!(!o.is_yes && (o.ask - 0.31).abs() < 1e-12 && (o.fair - 0.22).abs() < 1e-12);
        // The NO side works the same way.
        let rn = Reading { fair_yes: 0.22, z: 1.3, basis_sigmas: 0.1, drift_frac: 0.0 };
        let (f, _) = favored_side(rn, 900, q(0.31, 50.0), q(0.70, 50.0), fee).expect("a favored NO");
        assert!(!f.is_yes);
        // Refusals: edge inside the margin, ask outside 0.60-0.80, z outside 1-2, outside minutes 30-55.
        let thin = Reading { fair_yes: 0.73, ..r };
        assert!(favored_side(thin, 900, q(0.70, 50.0), q(0.31, 50.0), fee).is_none(), "three cents before fee is inside the margin");
        assert!(favored_side(r, 900, q(0.58, 50.0), q(0.43, 50.0), fee).is_none(), "below the band");
        assert!(favored_side(r, 900, q(0.80, 50.0), q(0.21, 50.0), fee).is_none(), "0.80 is outside the half-open band");
        assert!(favored_side(Reading { z: 0.9, ..r }, 900, q(0.70, 50.0), q(0.31, 50.0), fee).is_none(), "z under 1");
        assert!(favored_side(Reading { z: 2.1, ..r }, 900, q(0.70, 50.0), q(0.31, 50.0), fee).is_none(), "z over 2");
        assert!(favored_side(r, 299, q(0.70, 50.0), q(0.31, 50.0), fee).is_none(), "inside the last five minutes");
        assert!(favored_side(r, 1801, q(0.70, 50.0), q(0.31, 50.0), fee).is_none(), "before minute 30");
        assert!(favored_window(300) && favored_window(1800) && !favored_window(299) && !favored_window(1801));
        // The lane's window is wider than the default entry window (1200-1800 s),
        // so the evaluate_entry path must not refuse on the entry window before
        // the favored block: minutes 40 to 55 belong to the lane alone.
        assert!(favored_window(900) && 900 < crate::config::ANCHOR_MIN_SECS_TO_CLOSE);
        // No ask on the other side: the lane still records, without a complement.
        let none = SideQuote { ask: None, ask_depth: 0.0, obi: -1.0 };
        let (_, other) = favored_side(r, 900, q(0.70, 50.0), none, fee).expect("favored without a complement");
        assert!(other.is_none());
    }

    /// The snapshot window is inside the favored one, which is what lets it past
    /// the early entry-window refusal on any operator setting.
    #[test]
    fn the_snapshot_window_is_inside_the_favored_window() {
        assert!(snapshot_window(1200) && snapshot_window(1800) && !snapshot_window(1199) && !snapshot_window(1801));
        assert!(favored_window(SNAPSHOT_MIN_SECS_TO_CLOSE) && favored_window(SNAPSHOT_MAX_SECS_TO_CLOSE));
    }

    /// A snapshot row stores the reading as taken, settles to outcome minus mid,
    /// and never counts as money at risk or in the entry lane's record.
    #[tokio::test]
    async fn a_snapshot_row_is_a_reading_and_never_a_position() {
        use sqlx::sqlite::SqlitePoolOptions;
        use crate::helpers::db;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        let s = db::AnchorSnapshot {
            asset: "btc".into(), squadron_id: "btc-open".into(), market_key: "mk".into(), condition_id: "cid".into(), yes_token: "tok-yes".into(),
            market: "m".into(), close_s: 99, mid_yes: 0.45, yes_ask: 0.46, no_ask: 0.56, fair_yes: 0.52,
            anchor_basis: -4.0, sigma: 4.0e-5, z: 0.05, secs_left: 1790, spot: 49_000.0, strike: 49_010.0,
            yes_ask_depth: 120.0, basis_spread: 3.0, spot_range: None, drift_60m: Some(-31.0), drift_10m: Some(1.5),
        };
        assert!(db::anchor_snapshot_open(&p, &s).await);
        // A second squadron, or a tick canceled after its write, adds nothing.
        assert!(db::anchor_snapshot_open(&p, &db::AnchorSnapshot { squadron_id: "btc-2".into(), mid_yes: 0.9, ..s.clone() }).await);
        let rows = db::anchor_shadow_open_rows(&p, "btc").await.unwrap();
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!((r.lane.as_str(), r.market_key.as_str(), r.condition_id.as_str(), r.token_id.as_str(), r.market.as_str(), r.side.as_str()),
                   (db::ANCHOR_LANE_SNAPSHOT, "mk", "cid", "tok-yes", "m", "YES"));
        assert_eq!((r.close_s, r.entry_price, r.shares, r.entry_fee, r.ghost), (99, 0.45, 1.0, 0.0, None));
        // Every bound column, so a transposed pair of binds cannot pass.
        let got: (f64, f64, f64, f64, i64, f64, f64, f64, f64) = sqlx::query_as(
            "SELECT fair, anchor_basis, sigma, z, secs_left, spot, strike, ask_depth, basis_spread FROM anchor_shadow")
            .fetch_one(&p).await.unwrap();
        assert_eq!(got, (0.52, -4.0, 4.0e-5, 0.05, 1790, 49_000.0, 49_010.0, 120.0, 3.0));
        let got: (Option<f64>, Option<f64>, Option<f64>, f64, f64) = sqlx::query_as(
            "SELECT spot_range, drift_60m, drift_10m, yes_ask, no_ask FROM anchor_shadow").fetch_one(&p).await.unwrap();
        assert_eq!(got, (None, Some(-31.0), Some(1.5), 0.46, 0.56));
        assert_eq!(db::anchor_shadow_open_notional(&p, "btc").await, 0.0, "not at risk");
        assert!(db::anchor_shadow_close(&p, r.id, 1.0, "settlement", 1.0 - r.entry_price - r.entry_fee).await);
        assert_eq!(db::anchor_shadow_summary(&p, "btc", db::ANCHOR_LANE_ENTRY).await, db::AnchorLaneSummary::default());
        let n = db::anchor_shadow_summary(&p, "btc", db::ANCHOR_LANE_SNAPSHOT).await;
        assert_eq!((n.closed, n.open), (1, 0));
        assert!((n.net_usd - 0.55).abs() < 1e-12);
    }

    /// A context on an hourly market 1500 s from its close, with a warm vol
    /// sampler and a readable anchor for `asset`.
    fn ready_ctx(asset: &str, secs: i64, no_ask: Decimal) -> StrategyContext {
        use crate::state::{MarketConfig, MarketSnapshot, PositionMap};
        use rust_decimal_macros::dec;
        use std::sync::Arc;
        let now = Utc::now();
        let now_s = now.timestamp();
        let g = globals(asset);
        *lock(&g.sigma) = (0..=300).map(|i| (now_s - (300 - i) * 5, if i % 2 == 0 { 50_000.0 } else { 50_010.0 })).collect();
        let sigma = sigma_from_samples(&lock(&g.sigma), SIGMA_MIN_RETURNS);
        assert!(sigma.unwrap() * ANNUALIZE > 0.35, "a tape above the default regime cap");
        *lock(&g.sigma_cache) = (sigma, 300);
        let market = MarketConfig {
            yes_token: MarketId::new(format!("{asset}-y")), no_token: MarketId::new(format!("{asset}-n")),
            market_name: asset.into(), strike_price: Some(dec!(50000)), window_secs: Some(3600),
            market_close_time: Some(now + chrono::Duration::seconds(secs)),
            is_neg_risk: false, condition_id: format!("{asset}-cid"), yes_fee_bps: 0, no_fee_bps: 0,
        };
        let samples: VecDeque<_> = (0..60).rev().map(|i| (now_s - 60 - i * 5, 0.0)).collect();
        let read = anchor_from(&samples, now_s, 60, 600, 20, 200);
        assert!(read.is_some());
        lock(&g.anchors).insert(crate::vipers::gboost_planb::market_key(&market), AnchorState {
            samples, last_sample_at: now_s + 60, touched_at: now_s, last_read: read, last_read_at: now_s + 60,
            announced: true, last_good_basis: Some(0.0),
        });
        let zero = Decimal::ZERO;
        let snapshot = MarketSnapshot {
            yes_bid: dec!(0.48), yes_bid_depth: dec!(100), yes_ask: dec!(0.50), yes_ask_depth: dec!(100),
            no_bid: dec!(0.50), no_bid_depth: dec!(100), no_ask, no_ask_depth: dec!(100),
            yes_bid_depth_total: dec!(100), yes_ask_depth_total: dec!(100),
            no_bid_depth_total: dec!(100), no_ask_depth_total: dec!(100),
            oracle_price: dec!(50005),
            velocity: zero, velocity_1s: zero, acceleration: zero, funding_rate: zero,
            oracle_drift_60m: zero, oracle_drift_10m: zero, hist_vol: zero,
            institutional_pulse: zero, tide_coherence: zero, tradfi_velocity: zero, macro_coherence: zero,
            vix_proxy: zero, vix_velocity: zero, oi_delta_pct: zero, cvd_ratio: zero,
            secs_to_expiry: secs, timestamp: now,
        };
        let mut dc = DynamicConfig::default();
        dc.ghost_mode = true;
        dc.anchor_enabled = true;
        dc.anchor_max_vol_annualized = dec!(0.35);
        // An operator window that shuts out the whole lane.
        dc.anchor_max_secs_to_close = 400;
        dc.anchor_min_secs_to_close = 300;
        StrategyContext {
            market_class: Some("crypto".into()), has_price_feed: true, squadron_id: format!("{asset}-open"),
            market, snapshot, positions: Arc::new(tokio::sync::Mutex::new(PositionMap::new())),
            session_pnl: zero, starting_collateral: dec!(100), available_collateral: dec!(100),
            crypto_filter: asset.into(), market_started_at: now, maker_market: None, maker_snapshot: None,
            ultra_market: None, ultra_snapshot: None, dynamic_config: Arc::new(dc), arb_market_lockouts: None, sports: None,
        }
    }

    async fn ledger_pool(asset: &str) -> sqlx::SqlitePool {
        let p = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        crate::helpers::db::init_schema(&p).await.unwrap();
        crate::helpers::db::run_migrations(&p).await;
        crate::helpers::db::install_test_pool(asset, p.clone());
        p
    }

    /// `(lane, closed)` of every ledger row, once `done` accepts them or two
    /// seconds have passed: the writes are spawned.
    async fn lanes_when(p: &sqlx::SqlitePool, done: impl Fn(&[(String, bool)]) -> bool) -> Vec<(String, bool)> {
        let mut rows = Vec::new();
        for _ in 0..100 {
            rows = sqlx::query_as("SELECT lane, closed_at IS NOT NULL FROM anchor_shadow ORDER BY id").fetch_all(p).await.unwrap();
            if done(&rows) { break; }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        rows
    }

    /// Through `evaluate_entry`: one row per market over the regime cap and
    /// outside the operator's entry window, still one after the sweep rebuilds
    /// `held`, and none without a NO ask or outside the lane's window.
    #[tokio::test]
    async fn the_snapshot_lane_records_once_whatever_the_gates_say() {
        use rust_decimal_macros::dec;
        let v = AnchorStrategy::new();
        let p = ledger_pool("snapa").await;
        let c = ready_ctx("snapa", 1500, dec!(0.52));
        for _ in 0..3 {
            assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal));
        }
        assert_eq!(lanes_when(&p, |r| !r.is_empty()).await, vec![("snapshot".to_string(), false)]);
        lock(&globals("snapa").held).clear();
        v.sweep_ledger(&c).await;
        let key = held_key(ANCHOR_LANE_SNAPSHOT, &crate::vipers::gboost_planb::market_key(&c.market), "YES");
        assert!(lock(&globals("snapa").held).contains(&key), "the sweep restores the mark");
        assert_eq!(*lock(&globals("snapa").open_notional), 0.0);

        for (asset, secs, no_ask) in [("snapb", 1500, dec!(1)), ("snapc", 1100, dec!(0.52)), ("snapd", 1900, dec!(0.52))] {
            let p = ledger_pool(asset).await;
            v.evaluate_entry(&ready_ctx(asset, secs, no_ask)).await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            assert!(lanes_when(&p, |_| true).await.iter().all(|(l, _)| l != "snapshot"), "{asset}");
        }
    }

    /// [E149] Through `evaluate_entry`: the same tick that buys with the switch
    /// off writes one ledger row and sends nothing with it on, still one after
    /// the sweep rebuilds `held`; it settles without a trade.
    #[tokio::test]
    async fn record_only_writes_the_entry_and_sends_no_order() {
        use rust_decimal_macros::dec;
        let v = AnchorStrategy::new();
        let armed = |asset: &str, record_only: bool| {
            let mut c = ready_ctx(asset, 1500, dec!(0.52));
            // Fair YES sits near 0.55 here; an ask of 0.40 is a clear entry.
            c.snapshot.yes_bid = dec!(0.38);
            c.snapshot.yes_ask = dec!(0.40);
            let dc = std::sync::Arc::make_mut(&mut c.dynamic_config);
            dc.anchor_max_vol_annualized = dec!(2);
            dc.anchor_max_secs_to_close = 1800;
            dc.anchor_min_z = dec!(0);
            dc.anchor_min_entry_price = dec!(0.20);
            dc.anchor_max_entry_price = dec!(0.60);
            dc.anchor_contracts = dec!(1);
            dc.anchor_max_exposure_usdc = dec!(10);
            dc.anchor_record_only = record_only;
            c
        };
        let _live = ledger_pool("paperoff").await;
        let sent = v.evaluate_entry(&armed("paperoff", false)).await.unwrap();
        assert!(matches!(sent, StrategySignal::Entry { .. }), "the switch off still buys");

        let p = ledger_pool("paperon").await;
        let c = armed("paperon", true);
        let paper = |r: &[(String, bool)]| r.iter().filter(|(l, _)| l == ANCHOR_LANE_PAPER).count();
        for _ in 0..3 {
            assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal));
        }
        assert_eq!(paper(&lanes_when(&p, |_| true).await), 1);
        let g = globals("paperon");
        // A canceled tick leaves the mark and no row: nothing is added until the
        // sweep rebuilds the marks, and then the entry is recorded after all.
        sqlx::query("DELETE FROM anchor_shadow WHERE lane = 'paper'").execute(&p).await.unwrap();
        v.evaluate_entry(&c).await.unwrap();
        assert_eq!(paper(&lanes_when(&p, |_| true).await), 0);
        *lock(&g.last_sweep) = None;
        v.sweep_ledger(&c).await;
        v.evaluate_entry(&c).await.unwrap();
        assert_eq!(paper(&lanes_when(&p, |_| true).await), 1);
        assert!(lock(&g.pending).is_empty(), "no order is waiting for a fill");
        lock(&g.held).clear();
        *lock(&g.last_sweep) = None;
        v.sweep_ledger(&c).await;
        assert_eq!(*lock(&g.open_notional), 0.0, "nothing at risk");
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal));
        assert_eq!(paper(&lanes_when(&p, |_| true).await), 1, "the sweep restores the mark");
        let (ask, shares, side): (f64, f64, String) = sqlx::query_as("SELECT entry_price, shares, side FROM anchor_shadow WHERE lane = 'paper'")
            .fetch_one(&p).await.unwrap();
        assert_eq!((ask, shares, side.as_str()), (0.40, 1.0, "YES"));

        sqlx::query("UPDATE anchor_shadow SET close_s = 1").execute(&p).await.unwrap();
        lock(&g.shadow_resolved).insert("paperon-y".into(), 1.0);
        *lock(&g.last_sweep) = None;
        v.sweep_ledger(&c).await;
        lanes_when(&p, |r| r.iter().any(|(l, closed)| l == ANCHOR_LANE_PAPER && *closed)).await;
        let s = crate::helpers::db::anchor_shadow_summary(&p, "paperon", ANCHOR_LANE_PAPER).await;
        assert_eq!((s.closed, s.wins, s.open), (1, 1, 0));
        let booked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades").fetch_one(&p).await.unwrap();
        assert_eq!(booked, 0, "never on the trade list");
    }

    #[test]
    fn the_favorite_is_bought_only_at_its_moment_and_in_its_band() {
        let (m, cheap) = (Some(0.86), q(0.15, 100.0));
        let tested = FavoriteRule::from_config(&DynamicConfig::default());
        assert_eq!(tested, FavoriteRule { min_price: 0.80, max_price: 0.95, minutes_left: 15 }, "the tested rule is the default");
        // The settings move the band and the moment, and only the dearer side is bought.
        let wide = FavoriteRule { min_price: 0.40, max_price: 0.70, minutes_left: 10 };
        assert_eq!(favorite_side(&wide, 600, Some(0.45), q(0.46, 5.0), q(0.56, 5.0), 1.0), Ok((false, 0.56)));
        assert!(favorite_side(&wide, 900, Some(0.45), q(0.46, 5.0), q(0.56, 5.0), 1.0).is_err());
        assert!(favorite_side(&FavoriteRule { min_price: 0.95, ..tested }, 900, m, q(0.95, 5.0), cheap, 1.0).unwrap_err().contains("Min Price"));
        let favorite_side = |secs, mid, yes, no, n| favorite_side(&tested, secs, mid, yes, no, n);
        assert_eq!(favorite_side(900, m, q(0.87, 5.0), cheap, 1.0), Ok((true, 0.87)));
        assert_eq!(favorite_side(871, m, cheap, q(0.80, 5.0), 1.0), Ok((false, 0.80)));
        for (secs, mid, ask, n) in [(901, m, 0.87, 1.0), (870, m, 0.87, 1.0), (900, None, 0.87, 1.0),
                                    (900, m, 0.95, 1.0), (900, m, 0.799, 1.0), (900, m, 0.87, 6.0)] {
            assert!(favorite_side(secs, mid, q(ask, 5.0), cheap, n).is_err(), "{secs} {mid:?} {ask} {n}");
        }
    }

    /// [E151] Through `evaluate_entry`, with no volatility or anchor reading: one
    /// order, or one ledger row with Record Only on; nothing on a market any
    /// viper holds or over the cap; and the model's own entry never fires.
    #[tokio::test]
    async fn the_favorite_replaces_the_models_entry() {
        use rust_decimal_macros::dec;
        let v = AnchorStrategy::new();
        let armed = |asset: &str, secs: i64| {
            let mut c = ready_ctx(asset, secs, dec!(0.13));
            (c.snapshot.yes_bid, c.snapshot.yes_ask, c.snapshot.no_bid) = (dec!(0.87), dec!(0.88), dec!(0.12));
            let g = globals(asset);
            lock(&g.sigma).clear();
            *lock(&g.sigma_cache) = (None, 0);
            lock(&g.anchors).clear();
            let dc = std::sync::Arc::make_mut(&mut c.dynamic_config);
            dc.anchor_favorite_mode = true;
            dc.anchor_contracts = dec!(1);
            dc.anchor_max_exposure_usdc = dec!(6);
            c
        };
        let _p = ledger_pool("fava").await;
        let c = armed("fava", 890);
        match v.evaluate_entry(&c).await.unwrap() {
            StrategySignal::Entry { params, .. } => assert_eq!((params.token_id.as_str(), params.price, params.shares), ("fava-y", dec!(0.88), dec!(1))),
            _ => panic!("no entry"),
        }
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal), "one order while it is out");

        let p = ledger_pool("favb").await;
        let mut c = armed("favb", 890);
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_record_only = true;
        for _ in 0..3 { assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal)); }
        assert_eq!(lanes_when(&p, |r| !r.is_empty()).await, vec![("paper".to_string(), false)]);

        let _p = ledger_pool("favc").await;
        let mut c = armed("favc", 890);
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_max_exposure_usdc = dec!(0.5);
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal), "over the cap");

        // Another viper holds the other side.
        let position = |token: &MarketId, entry: Decimal| crate::state::Position {
            shares: dec!(1), avg_entry: entry, opened_at: Utc::now(), close_time: None, market_name: "m".into(),
            pair_token_id: token.clone(), fill_confirmed_at: Some(Utc::now()), paired_leg_token_id: None, entry_fee: dec!(0),
        };
        let _p = ledger_pool("fave").await;
        let c = armed("fave", 890);
        c.positions.lock().await.insert(PositionKey::new("fave-open", "TimeDecayStrategy", c.market.no_token.clone()), position(&c.market.no_token, dec!(0.5)));
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal), "the market is held");

        // Filled: ledgered as a favorite, not bought again, and never sold, also
        // after a restart and with the switch turned off. The same holding
        // under the model's rule is sold at this bid.
        let p = ledger_pool("favf").await;
        let mut c = armed("favf", 890);
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::Entry { .. }));
        let key = PositionKey::new("favf-open", STRATEGY_NAME, c.market.yes_token.clone());
        c.positions.lock().await.insert(key.clone(), position(&c.market.yes_token, dec!(0.80)));
        let dc = std::sync::Arc::make_mut(&mut c.dynamic_config);
        dc.anchor_exit_enabled = true;
        dc.anchor_take_profit_pct = dec!(0.10);
        c.snapshot.yes_bid = dec!(0.98);
        let g = globals("favf");
        assert!(matches!(v.evaluate_exit(&c).await.unwrap(), StrategySignal::NoSignal));
        assert!(crate::helpers::db::anchor_shadow_open_rows(&p, "favf").await.unwrap()[0].favorite);
        assert_eq!(crate::helpers::db::anchor_rule_summary(&p, "favf", ANCHOR_LANE_ENTRY, true).await.open, 1);
        assert_eq!(crate::helpers::db::anchor_shadow_summary(&p, "favf", ANCHOR_LANE_ENTRY).await.open, 0);
        lock(&g.favorites).clear();
        *lock(&g.last_sweep) = None;
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_favorite_mode = false;
        assert!(matches!(v.evaluate_exit(&c).await.unwrap(), StrategySignal::NoSignal), "held after a restart, switch off");
        let held = c.positions.lock().await.remove(&key).unwrap();
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_favorite_mode = true;
        c.snapshot.yes_bid = dec!(0.87);
        lock(&g.pending).clear();
        lock(&g.attempted).clear();
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal), "one a market, from the ledger alone");
        c.snapshot.yes_bid = dec!(0.98);
        c.positions.lock().await.insert(key, held);
        sqlx::query("UPDATE anchor_shadow SET sigma = 0.00004").execute(&p).await.unwrap();
        lock(&g.favorites).clear();
        *lock(&g.last_sweep) = None;
        assert!(matches!(v.evaluate_exit(&c).await.unwrap(), StrategySignal::Exit { .. }), "the model's holding sells");

        // The tick the model buys on in `record_only_writes_...`: not in this mode.
        let _p = ledger_pool("favd").await;
        let mut c = ready_ctx("favd", 1500, dec!(0.52));
        (c.snapshot.yes_bid, c.snapshot.yes_ask) = (dec!(0.38), dec!(0.40));
        let dc = std::sync::Arc::make_mut(&mut c.dynamic_config);
        dc.anchor_max_vol_annualized = dec!(2);
        dc.anchor_max_secs_to_close = 1800;
        dc.anchor_min_z = dec!(0);
        dc.anchor_min_entry_price = dec!(0.20);
        dc.anchor_max_entry_price = dec!(0.60);
        dc.anchor_contracts = dec!(1);
        dc.anchor_max_exposure_usdc = dec!(10);
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::Entry { .. }), "the model buys here");
        lock(&globals("favd").pending).clear();
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_favorite_mode = true;
        assert!(matches!(v.evaluate_entry(&c).await.unwrap(), StrategySignal::NoSignal));
    }

    /// The card's results keep up when the model has no reading: shown with none
    /// yet, left beside a recent reading, and replacing an old one.
    #[tokio::test]
    async fn the_card_shows_results_without_a_model_reading() {
        use rust_decimal_macros::dec;
        let detail = || crate::helpers::viper_status::snapshot(Some("cardres")).into_iter()
            .find(|s| s.strategy == STRATEGY_NAME).and_then(|s| s.detail);
        let _p = ledger_pool("cardres").await;
        let v = AnchorStrategy::new();
        let mut c = ready_ctx("cardres", 1500, dec!(0.13));
        std::sync::Arc::make_mut(&mut c.dynamic_config).anchor_favorite_mode = true;
        let g = globals("cardres");
        lock(&g.sigma).clear();
        *lock(&g.sigma_cache) = (None, 0);
        v.sweep_ledger(&c).await;
        v.evaluate_entry(&c).await.unwrap();
        assert!(detail().is_some_and(|d| d.contains("none settled yet")), "results with no reading");

        lock(&g.summary).1 = "favorite: 1 settled".into();
        *lock(&g.reading_at) = Some(Instant::now());
        v.evaluate_entry(&c).await.unwrap();
        assert!(detail().is_some_and(|d| d.contains("none settled yet")), "a recent reading stays");

        *lock(&g.reading_at) = Instant::now().checked_sub(std::time::Duration::from_secs(SUMMARY_REFRESH_SECS));
        v.evaluate_entry(&c).await.unwrap();
        assert_eq!(detail().as_deref(), Some("favorite: 1 settled"));
    }

    /// One answer settles every lane's row on a token in the same sweep, with
    /// the entry booked once, so a snapshot never makes an entry wait.
    #[tokio::test]
    async fn one_resolution_settles_every_lane_on_the_token() {
        use crate::helpers::db;
        use rust_decimal_macros::dec;
        let p = ledger_pool("snape").await;
        let c = ready_ctx("snape", 1500, dec!(0.52));
        assert!(db::anchor_snapshot_open(&p, &db::AnchorSnapshot {
            asset: "snape".into(), squadron_id: "snape-open".into(), market_key: "old".into(), condition_id: "old".into(),
            yes_token: "old-y".into(), market: "old".into(), close_s: Utc::now().timestamp() - 5, mid_yes: 0.45, yes_ask: 0.46, no_ask: 0.56,
            fair_yes: 0.5, anchor_basis: 0.0, sigma: 4.0e-5, z: 0.0, secs_left: 1500, spot: 1.0, strike: 1.0,
            yes_ask_depth: 1.0, basis_spread: 0.0, spot_range: None, drift_60m: None, drift_10m: None,
        }).await);
        for (lane, ghost) in [(ANCHOR_LANE_CONTROL, None), (ANCHOR_LANE_ENTRY, Some(true))] {
            assert!(db::anchor_shadow_open(
                &p, "snape", lane, "snape-open", "old", "old", "old-y", "old", "YES", Utc::now().timestamp() - 5, 0.30, 5.0, fee(0.30),
                0.36, 0.0, 4.0e-5, 0.5, 1500, 1.0, 1.0, 20.0, ghost, None, None, None, None,
            ).await);
        }
        lock(&globals("snape").shadow_resolved).insert("old-y".into(), 1.0);
        AnchorStrategy::new().sweep_ledger(&c).await;
        let rows = lanes_when(&p, |r| r.iter().all(|(_, closed)| *closed)).await;
        assert_eq!(rows, ["snapshot", "control", "entry"].map(|l| (l.to_string(), true)).to_vec());
        let booked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM trades WHERE strategy = ?").bind(STRATEGY_NAME).fetch_one(&p).await.unwrap();
        assert_eq!(booked, 1);
        assert!(lock(&globals("snape").shadow_resolved).is_empty(), "forgotten once used");
    }

    /// An empty lane summarizes to zeros without an error: SUM over no rows is
    /// NULL in SQLite, and the sweep asks for both lanes every minute on every
    /// instance from upgrade onward, most of which will never hold a control row.
    #[tokio::test]
    async fn an_empty_lane_summarizes_to_zeros() {
        use sqlx::sqlite::SqlitePoolOptions;
        use crate::helpers::db;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        assert_eq!(db::anchor_shadow_summary(&p, "btc", db::ANCHOR_LANE_CONTROL).await, db::AnchorLaneSummary::default());
        assert_eq!(db::anchor_shadow_open_rows(&p, "btc").await, Some(Vec::new()));
    }

    /// A row the venue never resolves is closed without a return and leaves the
    /// summary untouched.
    #[tokio::test]
    async fn an_unresolved_row_is_abandoned_not_scored() {
        use sqlx::sqlite::SqlitePoolOptions;
        use crate::helpers::db;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;
        assert!(db::anchor_shadow_open(
            &p, "btc", db::ANCHOR_LANE_ENTRY, "btc-open", "cid-9", "cid-9", "tok-no", "m", "NO", 1, 0.30, 10.0, fee(0.30), 0.36, -20.0, 4.0e-5, 0.5, 600,
            1.0, 1.0, 20.0, None, None, None, None, None,
        ).await);
        let id = db::anchor_shadow_open_rows(&p, "btc").await.unwrap()[0].id;
        assert!(db::anchor_shadow_abandon(&p, id, "unresolved").await);
        let s = db::anchor_shadow_summary(&p, "btc", db::ANCHOR_LANE_ENTRY).await;
        assert_eq!((s.closed, s.open), (0, 0), "an abandoned row is neither settled nor open");
    }
}
