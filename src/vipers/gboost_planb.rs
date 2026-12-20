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

//! GBoost plan B: a calibrated gradient-boosted model, scored here, trained by the
//! engine (2026-09-13).
//!
//! The `GboostStrategy` viper. It succeeded a self-retraining classifier that
//! learned "is BTC higher in three minutes" from order-book snapshots and never
//! showed a tradeable edge; that code is gone. This model is a perpetual booster
//! with Platt calibration that predicts whether a trade entered at the ask reaches a
//! 20% resting take-profit before an 11% stop. The first production model was fit
//! offline on June 1 to September 10 2026 BTC hourly markets and validated on a
//! walk-forward holdout of markets the fit never saw, where the configuration
//! returned +3.4% per trade. Since then the engine trains its own: the pipeline in
//! `gboost_planb_train` backfills the same public data on every instance, fits,
//! calibrates and validates a candidate on a held-out fold, and writes it into the
//! serving file only when it passes the gate and does no worse than the model
//! already there. This file only scores: it loads whatever model file is in place,
//! and the exporter parity test below pins the scoring to the offline exporter's own.
//!
//! # Parity with the harness
//!
//! The model is only valid on inputs built exactly the way its training rows were
//! (`build_holdout.py`, and now `gboost_planb_train::build_market_rows`, which calls
//! the `build_features` below). So the features come from 1-minute Binance klines
//! fetched at each decision minute, not from the price raptor's ticker; realized
//! volatility uses the harness's own 4.2e-5 floor, not FairValue's knob; the funding
//! rate is the last SETTLED rate from Binance's history endpoint, not the funding
//! raptor's value (which can silently fall back to OKX); and columns the model's
//! training rows never had a value for (`zeroed_features` in its stamp: always the
//! four futures features, and funding on an instance no funding source answers) are
//! fed as zeros, as the evaluator fed them. `build_features` is tested against rows
//! the harness produced.
//!
//! # What a model file must say about itself
//!
//! Beyond the layout, input names and calibration, the loader reads the venue the
//! model was trained for: another venue's model serves the shadow lane only
//! (`venue_blocks_live`), so a model earns real money on a venue exactly as it does
//! on its own, through this instance's record. The viper itself names no venue: it
//! scores any market whose window is the one-hour shape it was trained on
//! (`shape_gate`, from `MarketConfig::window_secs`) and takes the strike from the
//! market when the venue publishes one (`MarketConfig::strike_price`), else from
//! the window's opening bar as an Up or Down market defines it; the plan its labels were built
//! with (`plan_tp`, `plan_sl`, `plan_min_ask`, `plan_max_ask`, or the first model's
//! `label=B_aggr20`), which the viper compares with the configured plan and idles on
//! a mismatch until the pipeline retrains; and its provenance, shown on the card.
//!
//! # Trading rule
//!
//! At minutes 5 to 45 of each hourly window, once the minute's bar has closed, both
//! sides are scored. A side qualifies when its ask is inside the trained band and its
//! calibrated win probability clears the plan's break-even win rate plus the margin.
//! The first qualifying minute enters, once per market and side, as a taker, sized by
//! the trade-size knob and never below the venue's 5-share minimum. Exits: a resting
//! take-profit at +20% (capped at the ceiling), a taker stop when the bid falls 11%
//! below entry, a taker flatten just before the engine rotates to the next hour's
//! market (after which it can no longer see this book), and otherwise settlement.
//! GBoost does not consult any other viper.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use async_trait::async_trait;
use chrono::{Datelike, TimeZone, Utc};
use perpetual::booster::config::BoosterIO;
use perpetual::{Matrix, PerpetualBooster};
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};
use rust_decimal_macros::dec;
use tracing::{debug, info, warn};

use crate::config;
use crate::helpers::price::ceil_to_tick_size;
use crate::helpers::volatility::norm_cdf;
use crate::orchestrator::{Strategy, StrategyContext};
use crate::state::{OrderParams, PositionKey, StrategySignal, StrategyStatus};
use crate::venues::core::TimeInForce;
use crate::state::MarketConfig;

pub const STRATEGY_NAME: &str = "GboostStrategy";

/// The venue the plan-B trainer stamps into every model it writes: Polymarket
/// International's hourly
/// markets, prices, prints and fees are what the rows describe; a model stamped for
/// another venue serves the shadow lane only (`venue_blocks_live`), and an
/// unstamped one (the first production model) is taken to be this venue's, which
/// it was.
pub const TRAINED_VENUE: &str = "polymarket-intl";

/// Column index of `funding`, the one input whose availability differs by instance.
/// Column of the market mid for the scored side (`mid_s`): the price the model is
/// measured against and, under [`ModelForm::ResidualMid`], the base it predicts a
/// deviation from.
pub const MID_COLUMN: usize = 3;

/// How the booster's output becomes the raw probability.
///
/// `Logit` is the original form: a log-loss booster predicting the outcome from the
/// features alone, with the market price one feature among 29. On the 2026-10-11
/// production holdout that form knew less than the price it traded against
/// (log-loss 0.623 against the mid's 0.619 and the ask's 0.611): on the 489 rows
/// where its calibrated probability cleared the ask by the margin it claimed 9.3
/// points of edge and realized 0.1, because Platt shrinks a probability toward 0.5
/// rather than toward the price, which makes the cheap side look mispriced at
/// every minute. `ResidualMid` makes the market the starting point: a squared-loss
/// booster predicts `y - mid`, and the probability is the mid plus that deviation.
/// A model with nothing to add returns the price and never clears the margin, and
/// the trainer's gate measures skill over the mid rather than over the base rate.
///
/// `ResidualBase` keeps the residual form but starts from a debiased price: the
/// mid recalibrated per side ([`MidBase`], a logistic fit of the outcome on
/// logit(mid), one for YES and one for NO, on the fit slice). On Kalshi BTC
/// hourlies the YES mid at the money overstated the outcome by 3 to 8 points
/// (2026-12-05 study), and a residual over the raw mid had to relearn that bias
/// from 29 inputs on every retrain. The holdout still scores the result against
/// the raw mid, so the correction has to earn its place out of sample.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelForm {
    Logit,
    ResidualMid,
    ResidualBase,
}

/// Column of the scored side (`side`): 0 for YES, 1 for NO.
pub const SIDE_COLUMN: usize = 0;

/// The debiased market price a `ResidualBase` model predicts a deviation from:
/// `calibrate(mid, a, b)` with `(a, b)` fitted per side. `(1, 0)` is the mid.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MidBase {
    pub yes: (f64, f64),
    pub no: (f64, f64),
}

impl MidBase {
    /// The base probability for one row: its side's recalibration of its mid.
    pub fn apply(&self, row: &[f64; N_FEATURES]) -> f64 {
        let (a, b) = if row[SIDE_COLUMN] >= 0.5 { self.no } else { self.yes };
        let mid = row[MID_COLUMN];
        if !mid.is_finite() { return mid; }
        calibrate(mid, a, b)
    }
}

/// The price a residual model's deviation is added to: the raw mid, or under
/// `ResidualBase` the side-debiased mid.
pub fn residual_base_of(form: ModelForm, base: Option<&MidBase>, row: &[f64; N_FEATURES]) -> f64 {
    match (form, base) {
        (ModelForm::ResidualBase, Some(m)) => m.apply(row),
        _ => row[MID_COLUMN],
    }
}

impl ModelForm {
    /// The word stamped on a model file as `model_form` and compared by `plan_mismatch`.
    pub fn stamp(self) -> &'static str {
        match self { ModelForm::Logit => "logit", ModelForm::ResidualMid => "residual_mid", ModelForm::ResidualBase => "residual_base" }
    }
    /// A stamp read back. A model without one predates the stamp and is `Logit`.
    pub fn from_stamp(stamp: Option<&str>) -> Option<Self> {
        match stamp {
            None | Some("") | Some("logit") => Some(ModelForm::Logit),
            Some("residual_mid") => Some(ModelForm::ResidualMid),
            Some("residual_base") => Some(ModelForm::ResidualBase),
            Some(_) => None,
        }
    }
    /// What the form predicts, for log lines and refusals.
    pub fn describe(self) -> &'static str {
        match self {
            ModelForm::Logit => "the outcome directly from its features",
            ModelForm::ResidualMid => "the outcome's deviation from the market mid",
            ModelForm::ResidualBase => "the outcome's deviation from the side-debiased market mid",
        }
    }
}

/// The form this build trains and trades.
pub const TRAINED_FORM: ModelForm = ModelForm::ResidualBase;

/// The raw probability of a residual model: the mid plus the predicted deviation,
/// kept inside the open interval `calibrate` works on.
pub fn residual_probability(mid: f64, deviation: f64) -> f64 {
    (mid + deviation).clamp(1e-4, 1.0 - 1e-4)
}

const FUNDING_COLUMN: usize = 22;
/// `oi_d5`, `oi_d30`, `tlsr`, `tlsr15` in `FEATURE_NAMES`.
pub const DERIV_COLUMNS: [usize; 4] = [23, 24, 25, 26];
/// The first production model's `label` stamp and the plan it was built with.
const REFERENCE_LABEL: &str = "B_aggr20";
const REFERENCE_PLAN: [f64; 4] = [0.20, 0.11, 0.43, 0.75];
/// How often the pipeline's status line is refreshed on the card.
const DETAIL_REFRESH_SECS: u64 = 2;
/// How often one holding reason is written to the log (the card refreshes live).
const GATE_LOG_INTERVAL_SECS: u64 = 300;

/// Fewest trees a loaded model file may have. A calibrated export of a real fit
/// has dozens; a file with fewer is a nothing-fit or a broken export, and is
/// refused at load rather than scored. Mechanism, not risk appetite, so it is
/// not a profile constant.
const STRUCTURAL_MIN_TREES: usize = 5;

/// Oldest order-book snapshot a decision may be scored, sized and priced on.
const MAX_SNAPSHOT_AGE_SECS: i64 = 10;

/// Seconds after a minute boundary before that minute is scored.
///
/// The history point a decision uses is the last sample at or before the minute,
/// and samples land a few seconds into a minute (mode :03 to :06, tail to :19), so
/// the point is around a minute old and publication lag (2 to 7 s) almost never
/// decides which point is chosen: 0.027% of samples fall in a minute's last 7 s
/// (measured over 360k samples in the production store). Waiting longer only
/// let the ask drift away from the price the model scored ([B48]), so the decision
/// is taken as soon as the closed bar is available, as it was before [B46].
const HISTORY_SETTLE_SECS: i64 = BAR_SETTLE_SECS;
/// History fetched per decision: enough before the minute for the 5-minute mid
/// and its staleness limit.
const HISTORY_LOOKBACK_SECS: i64 = 900;

/// Number of model inputs.
pub const N_FEATURES: usize = 29;

/// Model inputs, in the column order the model was trained on. The loader refuses a
/// model file whose stamped `feature_names` differ.
pub const FEATURE_NAMES: [&str; N_FEATURES] = [
    "side", "tau", "ask", "mid_s", "ask_sum", "mid_d1", "mid_d5", "sret1", "sret5", "sret15", "sret30", "sret60",
    "rv60", "rv15", "range30", "sdist", "z_side", "abs_z", "fair_side", "fv_edge", "mkt_vs_fair", "frac_above_side",
    "funding", "oi_d5", "oi_d30", "tlsr", "tlsr15", "hour_utc", "dow",
];

/// Realized-vol floor the training rows used for `fair_side` and `z_side`. A parity
/// constant: changing it would feed the model inputs it was never trained on.
const TRAINING_SIGMA_FLOOR: f64 = 4.2e-5;
/// Closed 1-minute bars needed before a decision: 60 returns plus the bar before.
const HISTORY_BARS: i64 = 61;
/// Bars requested per fetch (covers the history plus the window's strike bar).
const KLINES_LIMIT: u32 = 75;
/// Seconds after a minute boundary before its bar is treated as closed.
const BAR_SETTLE_SECS: i64 = 2;
/// A decision minute not scored within this many seconds is skipped, not scored late.
const DECISION_STALE_SECS: i64 = 45;
/// How often the settled funding rate is re-read.
const FUNDING_REFRESH_SECS: u64 = 120;
/// How often the model file is checked for a newer version.
const MODEL_CHECK_SECS: u64 = 60;
const HTTP_TIMEOUT_SECS: u64 = 5;
const WARN_THROTTLE_SECS: u64 = 600;
/// Polymarket's `orderMinSize` on BTC hourly markets. The engine-wide `MIN_ORDER_SHARES`
/// is lower, but a resting ask below this is rejected, so plan B never buys less and
/// never tries to exit a remainder below it.
const VENUE_MIN_SHARES: Decimal = dec!(5);
/// How long before the engine's market rotation (`FINAL_EXPIRY_WINDOW_SECS` before close)
/// a held position is flattened. After the rotation the old book is gone, resting orders
/// are pulled and neither the stop nor the take-profit can act, so the position would
/// ride to settlement with no stop.
const ROTATION_FLATTEN_LEAD_SECS: i64 = 30;
/// A new entry needs at least this long before that flatten, or it would only pay two
/// taker fees.
const MIN_HOLD_BEFORE_FLATTEN_SECS: i64 = 120;

// ── Pure model inputs and rules ──────────────────────────────────────────────

/// One closed 1-minute Binance bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bar {
    pub open_s: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
}

/// What the shadow lane has recorded for the model currently in service.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct ShadowStats {
    pub trades: usize,
    pub mean_ret: f64,
    /// Lower bound of the 90% market-bootstrap interval on mean return.
    pub lower_bound: f64,
    pub win: f64,
}

/// Which exit the plan takes for an open shadow trade right now, if any.
///
/// Pure, and deliberately the labeler's rule (`gboost_planb_train`, the
/// `ExitKind` loop) rather than a second opinion about how the plan behaves: the
/// shadow record is only evidence about the plan if it simulates the same plan
/// the holdout measured. Two differences from the labeler, both because live
/// prices are better than reconstructed ones:
///
/// * the sale price is the real best bid, where the labeler had to approximate a
///   sale from a mid by subtracting half a spread;
/// * the stop sells at that bid rather than at the mid that triggered it.
///
/// The stop is checked before the take-profit, as the labeler checks it, so a
/// tick that crosses both is scored the conservative way.
///
/// Three divergences remain, named here rather than discovered later:
///
/// * the lane samples the book every `SHADOW_SWEEP_SECS` where the labeler read
///   every print and every history mid, so a brief touch of either level is
///   missed — in both directions, so roughly symmetric;
/// * a squadron rotates ten minutes before its market closes, after which the
///   lane has no book for the old tokens and a position can only end at
///   settlement, where the labeler scored stops and take-profits through to the
///   close;
/// * the record therefore measures the PLAN the holdout measured, which is the
///   point. Since the posture joined the plan ([B46], second half) that
///   includes the exit: `hold` is the settlement posture, under which the lane
///   ignores the book and every simulated position ends at settlement, as the
///   labels do. At `ExitPosture::Gates` the live viper still flattens at the
///   bid before rotation where the lane waits for settlement, so a promotion
///   licenses the plan on this instance's evidence, not every detail of the
///   live exit.
pub fn shadow_exit(
    entry: f64, tp_price: f64, stop_price: f64, bid: Option<f64>, resolved: Option<f64>, hold: bool,
) -> Option<(f64, &'static str)> {
    if hold {
        return resolved.map(|r| (r, "settlement"));
    }
    // A bid of zero is not a price, it is the absence of one: an empty bid side
    // is published as $0.00 so that a dark feed reads as a market nobody is
    // bidding on rather than as an error (`state.rs`, `snapshot_has_book`).
    // Without this guard a websocket resync, or a thin losing side with no bids,
    // books a shadow trade at $0.00 — a total loss the live viper would never
    // take, because `exit_action` requires `bid > 0` before it will stop. One
    // such row drags the bootstrap lower bound down for the rest of a 40-trade
    // record, so it would corrupt the very evidence the promotion rests on.
    if let Some(b) = bid.filter(|b| *b > 0.0) {
        if b <= stop_price {
            return Some((b, "stop"));
        }
        // A take-profit above a dollar can never fill, and one at or below the
        // entry is not a profit; the labeler calls this `tp_possible`.
        if tp_price < 1.0 && tp_price > entry && b >= tp_price {
            return Some((tp_price, "take-profit"));
        }
    }
    resolved.map(|r| (r, "settlement"))
}

/// What one closed shadow trade returned, per unit staked.
///
/// The plan's arithmetic: the entry fee was paid on the way in, an exit fee is
/// paid only when the stop sells into the book, and a take-profit that rests is
/// a maker sale that pays none. A settlement pays no exit fee either, because
/// nothing is sold — the position redeems.
pub fn shadow_ret(entry: f64, entry_fee: f64, exit_price: f64, reason: &str, fee_rate: f64) -> f64 {
    let exit_fee = if reason == "stop" {
        crate::vipers::gboost_planb_train::fee_per_share(fee_rate, exit_price)
    } else {
        0.0
    };
    if entry <= 0.0 { return 0.0; }
    (exit_price - entry - entry_fee - exit_fee) / entry
}

/// Where the plan's take-profit and stop sit for an entry at `ask`.
pub fn shadow_levels(ask: f64, tp: f64, sl: f64, tp_ceiling: f64) -> (f64, f64) {
    (
        crate::vipers::gboost_planb_train::ceil_tick(ask * (1.0 + tp)).min(tp_ceiling),
        ask * (1.0 - sl),
    )
}

/// The shadow lane's record for one model, from its closed simulated trades.
///
/// `returns` is `(hourly window, net return per unit staked)`, one entry per
/// closed shadow trade. The interval is a MARKET bootstrap, resampling hourly
/// markets rather than rows, because the pre-registration's bar is stated that
/// way and for the reason it is stated that way: two entries on the same hourly
/// market are one market's worth of evidence. Resampling rows would report a
/// tighter interval than the evidence supports and promote the lane early,
/// which is the one error this gate exists to prevent.
///
/// The estimator is deliberately the same one `rule_stats` uses for the holdout
/// gate — same resample count, same deterministic generator, same percentile —
/// so "lower bound above zero" means the identical thing in the gate and in the
/// promotion, rather than two bars that merely share a name.
pub fn shadow_stats(returns: &[(i64, f64)]) -> ShadowStats {
    use crate::vipers::gboost_planb_train::{percentile, SplitMix, BOOTSTRAP_RESAMPLES};
    if returns.is_empty() {
        return ShadowStats::default();
    }
    let rets: Vec<f64> = returns.iter().map(|(_, r)| *r).collect();
    let mut by_market: std::collections::BTreeMap<i64, Vec<f64>> = std::collections::BTreeMap::new();
    for (w, r) in returns { by_market.entry(*w).or_default().push(*r); }
    let markets: Vec<&Vec<f64>> = by_market.values().collect();
    let mut rng = SplitMix(0);
    let mut boots: Vec<f64> = Vec::with_capacity(BOOTSTRAP_RESAMPLES);
    for _ in 0..BOOTSTRAP_RESAMPLES {
        let (mut sum, mut n) = (0.0, 0usize);
        for _ in 0..markets.len() {
            let m = markets[rng.below(markets.len())];
            sum += m.iter().sum::<f64>();
            n += m.len();
        }
        boots.push(sum / n as f64);
    }
    boots.sort_by(|a, b| a.total_cmp(b));
    ShadowStats {
        trades: rets.len(),
        mean_ret: rets.iter().sum::<f64>() / rets.len() as f64,
        lower_bound: percentile(&boots, 5.0),
        win: rets.iter().filter(|r| **r > 0.0).count() as f64 / rets.len() as f64,
    }
}

/// [E136] The daily drawdown limit refuses a real-money entry; a shadow-lane
/// entry (`lane_block` set) is simulated and goes on recording through a halt.
/// `halted` is asked only for a real-money entry, so the guard's
/// "Risk Reject" line is logged only when it refuses one.
fn drawdown_blocks_entry(lane_block: &Option<String>, halted: impl FnOnce() -> bool) -> bool {
    lane_block.is_none() && halted()
}

/// Why this instance is not yet spending real money on GBoost, or `None` when
/// it has earned the right to.
///
/// Both conditions must hold: the model cleared the holdout gate when it was
/// trained, and the shadow lane's own out-of-sample record on THIS instance
/// cleared the bar the pre-registration set for a live trial. The gate speaks
/// for the model, the record speaks for the instance, and neither alone is
/// evidence that this operator's box should be buying.
///
/// The bar: at least `min_trades` entries, mean return above zero, and a win
/// rate at or above `min_win`. Until 2026-09-29 it also required the 90%
/// market-bootstrap lower bound above zero, which at 40 trades of the plan's
/// roughly 16% per-trade spread needs about +3% a trade: a slight edge, the kind
/// this viper exists to find, would have sat simulated for hundreds of trades.
/// That test now decides the stake instead (`live_stake`): a record that has
/// cleared only this bar trades real money at the probation size. Returning the
/// reason rather than a bool is deliberate — the card and the log have to be
/// able to say which number is missing, or an operator cannot tell a viper that
/// is working from one that is stuck.
/// Why a model trained on another venue may not trade real money here, or `None`.
///
/// `trained` is the model's `venue` stamp (`None` for the unstamped first
/// production model, which was `TRAINED_VENUE`'s); `here` is this build's ledger
/// venue. The model still scores and the shadow lane still records, so the
/// instance builds the record a venue-stamped successor is judged by; what it
/// may not do is buy on evidence gathered on a different fee schedule and book.
pub fn venue_blocks_live(trained: Option<&str>, here: &str) -> Option<String> {
    let trained = trained.unwrap_or(TRAINED_VENUE);
    (trained != here).then(|| format!(
        "the model is validated on {trained}; this venue is {here}, so it trades the shadow lane only until a model stamped for {here} passes the holdout"
    ))
}

/// Why a model trained on bars in another currency may not trade real money
/// here, or `None`. `trained` is the model's `denomination` stamp (`None` for
/// a model from before the stamp, whose rows were Binance USDT bars); `here`
/// is the currency this venue's bars are in (`gboost_planb_train::expected_kline_denomination`).
/// A USDT-trained model served dollar bars would see every distance-to-strike
/// feature shifted by the USDT basis (13 bp on 2026-10-18, about 0.7σ of `z`);
/// it still scores and records, in the shadow lane, until a model trained on
/// this venue's own restated store takes over.
pub fn denomination_blocks_live(trained: Option<&str>, here: &str) -> Option<String> {
    let trained = trained.unwrap_or("usdt");
    (trained != here).then(|| format!(
        "the model was trained on {trained} bars; this venue's bars are in {here}, so it trades the shadow lane only until a model trained on them passes the holdout"
    ))
}

pub fn shadow_blocks_live(
    gate_passed: bool,
    rec: &ShadowStats,
    min_trades: usize,
    min_win: f64,
) -> Option<String> {
    if !gate_passed {
        return Some("the model has not cleared the holdout gate".to_string());
    }
    if rec.trades < min_trades {
        return Some(format!("shadow record {} of {} trades", rec.trades, min_trades));
    }
    if !(rec.mean_ret > 0.0) {
        return Some(format!("shadow mean return {:+.2}% is not above zero", rec.mean_ret * 100.0));
    }
    if rec.win < min_win {
        return Some(format!("shadow win rate {:.3} is below the {min_win:.2} bar", rec.win));
    }
    None
}

/// The stake a promoted model trades at, and its name for the card and the log.
///
/// The pre-registration's stricter bar, the record's 90% market-bootstrap lower
/// bound above zero, is the line between the probation stake and the full one.
/// A record that shows a positive mean but whose interval still touches zero
/// buys at `probation`, never more than `full`; one that has cleared the
/// interval buys at `full`. The record freezes when the lane goes live (no
/// simulated entries are opened alongside real ones), so a model promoted on
/// probation stays there until the operator raises the probation size in the
/// Control Tower.
pub fn live_stake(rec: &ShadowStats, full: Decimal, probation: Decimal) -> (Decimal, &'static str) {
    if rec.lower_bound > 0.0 { (full, "full") } else { (probation.min(full), "probation") }
}

/// The closed shadow rows the CONFIGURED entry rule would have taken, as
/// `(window_start, ret)` for `shadow_stats`.
///
/// A row is `(window_start, ret, entry ask, calibrated p, scored mid, side)`. The record is
/// evidence about the rule that would trade, so it is re-scored against that
/// rule on every read rather than against the rule that opened the row: when
/// the rule changes (the 2026-09-29 `break_even` correction, or an operator
/// moving the margin or the band) rows the current rule would refuse stop
/// counting, and rows it would still take keep counting, because the model and
/// the outcome are unchanged and only the selection differed. Nothing is
/// deleted, and no row is added: a row the old rule refused was never opened.
/// [B108] A row whose ask was below its scored mid is refused like any other;
/// a row with no stored mid (written before [B108]) is refused too, since the
/// rule that took it could not tell, and with the production shrink nearly all
/// of them were taken on that gap. [E120] The stored side carries the side entry
/// margin; the row keeps the model's own calibrated `p`, so moving that knob
/// re-scores the record the way moving the margin does.
pub fn rows_under_rule(rows: &[crate::helpers::db::ShadowReturnRow], plan: &crate::vipers::gboost_planb_train::Plan) -> Vec<(i64, f64)> {
    rows.iter()
        .filter(|(_, _, ask, p, mid, side)| {
            let Some(mid) = mid else { return false };
            let extra = side_margin(side_index(side), plan.side_margin);
            refuse_stale_mid(
                decide_side(*ask, *p, plan.fee, plan.tp, plan.sl, plan.tp_ceiling, plan.margin + extra, plan.lo, plan.hi, plan.hold),
                *ask, *mid,
            ).qualifies
        })
        .map(|(w, ret, _, _, _, _)| (*w, *ret))
        .collect()
}

/// The side index a shadow row's stored label names: the lane writes "YES" and
/// "NO" on every venue (an Up or Down market's Up is its YES). Anything else is
/// `None`, which carries no side margin.
pub fn side_index(label: &str) -> Option<usize> {
    match label {
        "YES" => Some(0),
        "NO" => Some(1),
        _ => None,
    }
}

/// Everything one decision minute needs.
pub struct DecisionInputs<'a> {
    /// Hourly window start. On an Up or Down market the strike is this minute's
    /// bar open; a venue that publishes the strike supplies it in `strike`.
    pub w: i64,
    /// The market's own strike, when the venue publishes one (Kalshi, and the
    /// intl squadron once it has fetched the window open). `None` falls back to
    /// the bar opening at `w`, the Up or Down definition the model was trained on.
    pub strike: Option<f64>,
    /// Decision time: a minute boundary inside the window.
    pub t: i64,
    /// Closed bars, any order; must include the 61 ending with the one opening at `t - 60`.
    pub bars: &'a [Bar],
    /// Mid of each side (0 = YES/Up, 1 = NO/Down) at `t`, `t - 60` and `t - 300`.
    pub mid_now: [Option<f64>; 2],
    pub mid_m1: [Option<f64>; 2],
    pub mid_m5: [Option<f64>; 2],
    /// Ask each side would be bought at.
    pub ask: [f64; 2],
    /// Last settled funding rate at or before `t`; `None` is a missing input.
    pub funding: Option<f64>,
    /// The four derivatives columns at `t`, from [`deriv_features_at`]; `None` is a
    /// missing input, as for funding.
    pub oi_d5: Option<f64>,
    pub oi_d30: Option<f64>,
    pub tlsr: Option<f64>,
    pub tlsr15: Option<f64>,
}

/// Binance futures-data series in the live API's stamp convention, oldest first:
/// `(timestamp_secs, value)`. One shape for open interest (`sumOpenInterest`) and
/// the taker buy/sell volume ratio (`buySellRatio`).
pub type DerivSeries = Vec<(i64, f64)>;

/// A `takerlongshortRatio` row stamped `T` aggregates the flow of `[T, T + 5m)`, so
/// the last bucket a decision at `t` may read is the one stamped at or before
/// `t - TLSR_BUCKET_SECS`: the last bucket COMPLETED by `t`.
///
/// This is the lookahead leak the research found on 2026-09-10 and corrected on
/// 09-12 (`build_holdout.py:142`): reading the bucket stamped at or before `t` let
/// the feature see taker aggression up to four minutes after the decision, and
/// Spearman(side-signed log tlsr, label) fell from +0.320 to +0.035 once the
/// completed bucket was used. The rule lives here, in the one function both the
/// trainer and the viper call, so neither can drift from it.
pub const TLSR_BUCKET_SECS: i64 = 300;

/// The archive's `create_time` for open interest is the live API's stamp minus this:
/// check 3 of the 2026-09-12 pre-registration matched `sum_open_interest` to the
/// API on 8,352 of 8,352 overlapping buckets with the archive stamp shifted +300 s.
/// The taker ratio's archive stamp already matches the API (offset 0).
pub const OI_ARCHIVE_STAMP_SHIFT_SECS: i64 = 300;

/// The four derivatives columns at decision time `t`, computed exactly as the
/// research harness computes them (`gboost-phase1-2026-09-10/gb/build_dataset.py`
/// lines 139-143, with the 09-12 `tlsr` correction from `build_holdout.py:142`):
///
/// * `oi_d5  = ln(oi_now / oi[io - 1])`, `oi_d30 = ln(oi_now / oi[io - 6])`: log
///   ratios one and six BUCKETS back from the newest open-interest sample at or
///   before `t` (index-based, as the harness; a gap in the series widens the
///   lookback rather than shifting it).
/// * `tlsr = buySellRatio` of the last bucket completed by `t` (stamp at or before
///   `t - TLSR_BUCKET_SECS`).
/// * `tlsr15 = mean of that bucket and the two before it` (`np.mean(tl_v[it-2:it+1])`),
///   NOT the value fifteen minutes ago (`DESIGN_NOTES.md:36`).
///
/// Every column is `None` when the series does not reach: a missing input, never a
/// zero, so `dead_columns` can see it.
pub fn deriv_features_at(oi: &[(i64, f64)], tlsr: &[(i64, f64)], t: i64) -> DerivFeatures {
    fn last_at(series: &[(i64, f64)], t: i64) -> Option<usize> {
        let i = series.partition_point(|(ts, _)| *ts <= t);
        (i > 0).then(|| i - 1)
    }
    let log_ratio = |now: f64, then: f64| (now > 0.0 && then > 0.0).then(|| (now / then).ln());
    let (mut oi_d5, mut oi_d30) = (None, None);
    if let Some(io) = last_at(oi, t) {
        let now = oi[io].1;
        if io >= 1 { oi_d5 = log_ratio(now, oi[io - 1].1); }
        if io >= 6 { oi_d30 = log_ratio(now, oi[io - 6].1); }
    }
    let (mut tl_now, mut tl_15) = (None, None);
    if let Some(it) = last_at(tlsr, t - TLSR_BUCKET_SECS) {
        tl_now = Some(tlsr[it].1);
        if it >= 2 {
            tl_15 = Some((tlsr[it - 2].1 + tlsr[it - 1].1 + tlsr[it].1) / 3.0);
        }
    }
    DerivFeatures { oi_d5, oi_d30, tlsr: tl_now, tlsr15: tl_15 }
}

/// The four derivatives columns, or the ones the series could not supply.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct DerivFeatures {
    pub oi_d5: Option<f64>,
    pub oi_d30: Option<f64>,
    pub tlsr: Option<f64>,
    pub tlsr15: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeatureGap {
    MissingBars,
    MissingStrikeBar,
    MissingMid,
    BadPrice,
}

fn pstd(x: &[f64]) -> f64 {
    let n = x.len() as f64;
    let mean = x.iter().sum::<f64>() / n;
    (x.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n).sqrt()
}

/// The 29 model inputs for both sides, exactly as `build_holdout.py` computes them.
pub fn build_features(inp: &DecisionInputs) -> std::result::Result<[[f64; N_FEATURES]; 2], FeatureGap> {
    let by_open: HashMap<i64, &Bar> = inp.bars.iter().map(|b| (b.open_s, b)).collect();
    let first_open = inp.t - HISTORY_BARS * 60;
    let mut hist: Vec<&Bar> = Vec::with_capacity(HISTORY_BARS as usize);
    for i in 0..HISTORY_BARS {
        match by_open.get(&(first_open + 60 * i)) {
            Some(b) => hist.push(b),
            None => return Err(FeatureGap::MissingBars),
        }
    }
    let strike = match inp.strike {
        Some(k) => k,
        None => by_open.get(&inp.w).ok_or(FeatureGap::MissingStrikeBar)?.open,
    };
    let (mid_up, mid_dn) = match (inp.mid_now[0], inp.mid_now[1]) {
        (Some(a), Some(b)) => (a, b),
        _ => return Err(FeatureGap::MissingMid),
    };
    if strike <= 0.0 || hist.iter().any(|b| b.close <= 0.0) {
        return Err(FeatureGap::BadPrice);
    }

    // hist[60] is the bar that closed at t (the harness's `ik`).
    let logc: Vec<f64> = hist.iter().map(|b| b.close.ln()).collect();
    let rets: Vec<f64> = (1..HISTORY_BARS as usize).map(|i| logc[i] - logc[i - 1]).collect();
    let sig_min = pstd(&rets);
    let rv15 = pstd(&rets[rets.len() - 15..]);
    let s_now = hist[60].close;
    let tau = (inp.w + 3600 - inp.t) as f64;
    let sig_sec_f = (sig_min / 60f64.sqrt()).max(TRAINING_SIGMA_FLOOR);
    let dist = (s_now / strike).ln();
    let z = dist / (sig_sec_f * tau.sqrt());
    let fair_up = norm_cdf(z);
    let ret = |n: usize| logc[60] - logc[60 - n];
    let hi30 = hist[31..].iter().map(|b| b.high).fold(f64::MIN, f64::max);
    let lo30 = hist[31..].iter().map(|b| b.low).fold(f64::MAX, f64::min);
    let range30 = (hi30 - lo30) / s_now;
    let ln_k = strike.ln();
    let path: Vec<f64> = hist.iter().filter(|b| b.open_s >= inp.w).map(|b| b.close.ln() - ln_k).collect();
    let frac_above = path.iter().filter(|x| **x > 0.0).count() as f64 / path.len() as f64;
    let hour_utc = (inp.t.div_euclid(3600) % 24) as f64;
    let dow = Utc
        .timestamp_opt(inp.t, 0)
        .single()
        .map_or(f64::NAN, |d| d.weekday().num_days_from_monday() as f64);

    let mut out = [[0.0f64; N_FEATURES]; 2];
    for side in 0..2 {
        let sgn = if side == 0 { 1.0 } else { -1.0 };
        let (mid_s, mid_o) = if side == 0 { (mid_up, mid_dn) } else { (mid_dn, mid_up) };
        let ask = inp.ask[side];
        let fair_side = if side == 0 { fair_up } else { 1.0 - fair_up };
        let drift = |then: Option<f64>| then.map_or(f64::NAN, |v| mid_s - v);
        let frac = if side == 0 { frac_above } else { 1.0 - frac_above };
        out[side] = [
            side as f64, tau, ask, mid_s, mid_s + mid_o - 1.0 + 0.02,
            drift(inp.mid_m1[side]), drift(inp.mid_m5[side]),
            sgn * ret(1), sgn * ret(5), sgn * ret(15), sgn * ret(30), sgn * ret(60),
            sig_min, rv15, range30,
            sgn * dist, sgn * z, z.abs(), fair_side, fair_side - ask, mid_s - fair_side, frac,
            inp.funding.unwrap_or(f64::NAN),
            // oi_d5, oi_d30, tlsr, tlsr15: from `deriv_features_at`, `NaN` when the
            // series did not reach. Until 2026-09-22 the engine could not compute
            // them and every model stamped them zeroed; a model now keeps them live
            // only when the training rows carried them end to end (`partial_columns`).
            inp.oi_d5.unwrap_or(f64::NAN), inp.oi_d30.unwrap_or(f64::NAN),
            inp.tlsr.unwrap_or(f64::NAN), inp.tlsr15.unwrap_or(f64::NAN),
            hour_utc, dow,
        ];
    }
    Ok(out)
}

/// The take-profit price the plan can actually reach from an entry at `ask`: the
/// +`tp` target rounded up to the tick and capped at `ceiling`. This is the price
/// the labeler builds rows with (`gboost_planb_train`, `a_tp`) and the price
/// `take_profit_target` rests the live ask at.
pub fn effective_target(ask: f64, tp: f64, ceiling: f64) -> f64 {
    crate::vipers::gboost_planb_train::ceil_tick(ask * (1.0 + tp)).min(ceiling)
}

/// Break-even win rate of the plan bought at `ask`: entry fee, taker stop fee, the
/// stop, and the target the plan can actually reach.
///
/// The gain leg is `effective_target`, not the nominal `tp`. Until 2026-09-29 it
/// was the nominal figure, and above $0.75 the $0.90 ceiling caps the target, so
/// a +20% plan pays +12.5% at $0.80 and +5.9% at $0.85 while the rule priced it
/// at +20%: with the 0.05 margin it demanded 0.48 at $0.80 where the corrected
/// rule demands 0.61, and it was most lenient exactly where the payoff is worst. Production's first 40 shadow
/// trades were selected by that rule: take-profits of +13.8% (entries near $0.79
/// hitting the ceiling), 50% won, -1.13% a trade. The labels and the holdout
/// returns always used the capped target, so this changes which rows the rule
/// takes and not what the model was trained to predict.
///
/// An entry with no reachable target returns 1.0: no win rate breaks even on a
/// trade that can only stop or settle.
pub fn break_even(ask: f64, tp: f64, sl: f64, fee_rate: f64, ceiling: f64) -> f64 {
    let target = effective_target(ask, tp, ceiling);
    if !(target > ask) {
        return 1.0;
    }
    let fe = fee_rate * ask * (1.0 - ask) / ask;
    let stop = ask * (1.0 - sl);
    let fx = fee_rate * stop * (1.0 - stop) / ask;
    let gain = (target - ask) / ask - fe;
    let loss = sl + fe + fx;
    loss / (gain + loss)
}

/// Break-even win rate of an entry at `ask` held to settlement: the payout is a
/// dollar or nothing and nothing is sold, so the only cost beyond the ask is the
/// entry fee. Per dollar of payout, `p × 1 ≥ ask + fee` ([B46], second half).
pub fn settlement_break_even(ask: f64, fee_rate: f64) -> f64 {
    ask + fee_rate * ask * (1.0 - ask)
}

/// Platt calibration of a raw model probability, clipped as the evaluator clipped it.
pub fn calibrate(raw: f64, a: f64, b: f64) -> f64 {
    let r = raw.clamp(1e-4, 1.0 - 1e-4);
    let x = (r / (1.0 - r)).ln();
    (1.0 / (1.0 + (-(a * x + b)).exp())).clamp(1e-4, 1.0 - 1e-4)
}

/// Why one side did or did not qualify at a decision minute.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SideDecision {
    pub qualifies: bool,
    pub break_even: f64,
    pub required: f64,
    pub reason: &'static str,
}

/// `hold` is the plan's exit posture: held to settlement the bar is
/// `settlement_break_even` and there is no take-profit to reach, so the ceiling
/// test does not apply; otherwise the gates arithmetic of `break_even`.
pub fn decide_side(ask: f64, p: f64, fee_rate: f64, tp: f64, sl: f64, ceiling: f64, margin: f64, min_ask: f64, max_ask: f64, hold: bool) -> SideDecision {
    if !(ask > 0.0 && ask < 1.0) {
        return SideDecision { qualifies: false, break_even: f64::NAN, required: f64::NAN, reason: "no usable ask" };
    }
    let be = if hold { settlement_break_even(ask, fee_rate) } else { break_even(ask, tp, sl, fee_rate, ceiling) };
    let required = be + margin;
    if ask < min_ask || ask > max_ask {
        return SideDecision { qualifies: false, break_even: be, required, reason: "ask outside the trained band" };
    }
    // Named rather than left to the arithmetic (a break-even of 1.0 fails every
    // p) so the log says why a $0.90 ask never qualifies under a $0.90 ceiling.
    if !hold && !(effective_target(ask, tp, ceiling) > ask) {
        return SideDecision { qualifies: false, break_even: be, required, reason: "no take-profit above the entry under the ceiling" };
    }
    if p >= required {
        SideDecision { qualifies: true, break_even: be, required, reason: "clears break-even plus margin" }
    } else {
        SideDecision { qualifies: false, break_even: be, required, reason: "below break-even plus margin" }
    }
}

/// [E120] The extra entry margin one side carries. `knob` is the operator's
/// `gboost_planb_side_margin`: positive, the YES side (0) must clear break-even
/// plus the margin plus this; negative, the NO side (1) must clear |knob| more.
/// The other side is never given a bonus, and a side the record cannot name
/// (`None`) carries nothing, so a stored label this code does not know reads as
/// today's rule.
///
/// Why a side carries its own margin: on production 2026-12-05, 220 settled
/// shadow trades across six retrains lost $122 of their $127 on YES (120
/// trades, 42.5% won at a mean ask of 0.51) while NO was flat (100 trades,
/// 54% at 0.53, -$5), and 1,750 recorded Kalshi "or above" hourlies showed the YES
/// mid in the 0.40-0.70 band overstating the YES outcome by 3 to 8 points at
/// every decision minute. The model is a residual over that mid, so a YES entry
/// inherits the premium. Across the whole band the knob also refuses the model's
/// own low-ask YES entries, which lose on their own, so it is a margin, not a
/// calibration: the proper fix for those is a side-aware baseline in the trainer.
pub fn side_margin(side: Option<usize>, knob: f64) -> f64 {
    match side {
        Some(0) if knob > 0.0 => knob,
        Some(1) if knob < 0.0 => -knob,
        _ => 0.0,
    }
}

/// The refusal reason a side gets when it clears break-even plus the margin
/// but not its own extra margin ([`side_margin`]); also the card's idle reason
/// when it is why no side qualified.
pub const SIDE_MARGIN_REASON: &str = "below break-even plus margin after the side entry margin";

/// [`decide_side`] for a named side under the side entry margin. `required`
/// is the whole bar the side had to clear, so a logged `p` below `need` reads
/// as refused; when the side would have qualified without its extra margin the
/// reason says so.
#[allow(clippy::too_many_arguments)]
pub fn decide_side_for(side: usize, side_margin_knob: f64, ask: f64, p: f64, fee_rate: f64, tp: f64, sl: f64, ceiling: f64, margin: f64, min_ask: f64, max_ask: f64, hold: bool) -> SideDecision {
    let extra = side_margin(Some(side), side_margin_knob);
    let d = decide_side(ask, p, fee_rate, tp, sl, ceiling, margin + extra, min_ask, max_ask, hold);
    if extra > 0.0 && !d.qualifies && d.reason == "below break-even plus margin" && p >= d.break_even + margin {
        SideDecision { reason: SIDE_MARGIN_REASON, ..d }
    } else {
        d
    }
}

/// [B108] Whether a side's ask sits below the market mid its features were built
/// from. A real book's ask is never below its own mid, so this means the mid is
/// older than the ask: the market fell between the minute's price sample and the
/// ask. Live, the mid is a history sample up to `MID_STALE_SECS` before the
/// minute (on Kalshi and Polymarket US the instance's own `(bid + ask) / 2`
/// samples) and the ask is the book now; in the training rows the ask is a
/// taker print up to `ENTRY_PRINT_SECS` after the minute or the next sample (up
/// to `ENTRY_LATEST_SECS`) plus half a spread. If Polymarket International's
/// price history is a last-trade price rather than a book mid, a consistent
/// wide book could also show an ask below it; the guard then refuses, which is
/// the conservative side. Under `ResidualMid` the probability IS that mid
/// plus a small deviation, so the gap reads as edge: on production 2026-10-15 to
/// 11-13 the shadow lane's 206 entries claimed ~9 points over the ask on average
/// and realized below it (−18% a trade), buying whichever side had just dropped.
/// Such a side is not scored for entry, live or in the trainer's rule.
pub fn ask_below_scored_mid(ask: f64, mid: f64) -> bool {
    // The epsilon keeps an ask equal to the mid (a locked book, or a training
    // sample exactly half a spread below) kept whatever the float rounding.
    mid.is_finite() && ask < mid - 1e-9
}

/// The refusal reason [`refuse_stale_mid`] gives; also the card's idle reason
/// when it is why no side qualified.
pub const STALE_MID_REASON: &str = "ask below the minute's market price: the market moved since, not an edge";

/// `decision` refused when the ask is below the scored mid ([`ask_below_scored_mid`]).
pub fn refuse_stale_mid(decision: SideDecision, ask: f64, mid: f64) -> SideDecision {
    if decision.qualifies && ask_below_scored_mid(ask, mid) {
        SideDecision { qualifies: false, reason: STALE_MID_REASON, ..decision }
    } else {
        decision
    }
}

/// The take-profit price for a position entered at `entry`.
pub fn take_profit_target(entry: Decimal, tp: Decimal, ceiling: Decimal) -> Decimal {
    let target = ceil_to_tick_size(entry * (Decimal::ONE + tp));
    if ceiling > Decimal::ZERO { target.min(ceiling) } else { target }
}

/// Shares to buy for a `trade_size` entry at `ask`: as many as the size buys with the taker
/// fee (`fee_rate × p × (1 − p)` per share) included, raised to the venue minimum when it
/// falls short, and refused when that many shares with the fee would not fit in the
/// exposure `room` left. The fee comes from the rate, not the market's `fee_bps`, which
/// the intl venue leaves at 0.
pub fn entry_shares(trade_size: Decimal, room: Decimal, ask: Decimal, fee_rate: Decimal) -> std::result::Result<Decimal, &'static str> {
    if ask <= Decimal::ZERO || ask >= Decimal::ONE {
        return Err("no usable ask");
    }
    let cost_per_share = ask * (Decimal::ONE + fee_rate * (Decimal::ONE - ask));
    let shares = (trade_size / cost_per_share)
        .round_dp_with_strategy(2, RoundingStrategy::ToZero)
        .max(VENUE_MIN_SHARES);
    let cost = shares * cost_per_share;
    if cost > room {
        return Err("Max Exposure has no room for the venue's 5-share minimum");
    }
    Ok(shares)
}

/// When a position on a market closing at `close_s` is flattened ahead of the rotation.
pub fn rotation_flatten_at(close_s: i64) -> i64 {
    close_s - config::FINAL_EXPIRY_WINDOW_SECS - ROTATION_FLATTEN_LEAD_SECS
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ExitAction {
    Stop,
    TakeProfit,
    Rest(Decimal),
    Hold,
}

/// What a held position should do at this bid.
///
/// With `resting` on, the take-profit IS the resting ask: the plan this model
/// was trained on exits as a maker at the target, and no taker take-profit
/// ever fires. A bid at or through the target does not change that. Either
/// the ask has already been lifted (the venue crossed it on the way up, and
/// the engine's fill sweep books the lift at the exact resting price), or it
/// never rested; in both cases a taker sell here would pull a filled ask and
/// send a sell for shares that are gone. 2026-09-13 08:37 ET, real money: the
/// $0.59 ask filled as the book gapped to $0.60, the taker exit fired on the
/// same tick, the venue rejected it, and the ledger lost the trade. So above
/// the target the ask simply re-posts one tick over the bid, where a post-only
/// order can rest; the engine leaves an existing ask alone within its reprice
/// deadband and pulls-and-books it otherwise.
pub fn exit_action(entry: Decimal, bid: Decimal, tp: Decimal, sl: Decimal, ceiling: Decimal, resting: bool) -> ExitAction {
    if entry <= Decimal::ZERO {
        return ExitAction::Hold;
    }
    if bid > Decimal::ZERO && bid <= entry * (Decimal::ONE - sl) {
        return ExitAction::Stop;
    }
    let target = take_profit_target(entry, tp, ceiling);
    let tp_possible = target < Decimal::ONE && target > entry;
    if !tp_possible {
        return ExitAction::Hold;
    }
    if resting {
        let ask = if bid >= target { bid + TICK } else { target };
        return if ask < Decimal::ONE { ExitAction::Rest(ask) } else { ExitAction::Hold };
    }
    if bid >= target {
        return ExitAction::TakeProfit;
    }
    ExitAction::Hold
}

/// One price tick on the venue; a post-only ask must sit at least this far
/// above the bid.
const TICK: Decimal = dec!(0.01);

/// How a held plan-B position is managed, chosen by the operator in the Control
/// Tower (`gboost_planb_exit_posture`).
///
/// The plan the model is trained on is `Gates`: a resting take-profit at +20% and
/// a taker stop at 11%. `Settlement` is the experimental posture the exit
/// comparison study (`~/dradis-research/gboost-exit-comparison-2026-09-15`) exists
/// to test: hold every entry to the market's resolution instead. On the study's
/// 608 spent entries a hold returned +6.11% per trade against the gates' +3.24%,
/// and did so with a maximum drawdown of $40.83 against $11.01 at $4 stakes, with
/// 36.3% of trades losing the whole stake against 0.8%. That is a different risk
/// profile, not a free improvement, which is why the operator selects it and why
/// the default is unchanged behavior.
///
/// `Split` runs both, assigning each position by `settlement_arm`. Both arms then
/// see identical market conditions, which is what makes the comparison worth
/// anything: the alternative is comparing periods, where the market moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitPosture {
    /// Resting take-profit, taker stop, flatten before the rotation. The default.
    Gates,
    /// No stop, no take-profit, and no rotation flatten: the position resolves
    /// on chain at $1.00 or $0.00.
    Settlement,
    /// Per-position, deterministically: half `Gates`, half `Settlement`.
    Split,
}

impl ExitPosture {
    /// Anything outside the three known values is `Gates`.
    ///
    /// The fallback is deliberate and one-directional. An unrecognized number can
    /// only ever mean the conservative posture, never the experimental one, so a
    /// bad write, a hand-edited config row or a future value from a newer build
    /// cannot silently put real money on the hold plan.
    pub fn from_i64(v: i64) -> Self {
        match v {
            1 => ExitPosture::Settlement,
            2 => ExitPosture::Split,
            _ => ExitPosture::Gates,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            ExitPosture::Gates => "gates",
            ExitPosture::Settlement => "settlement",
            ExitPosture::Split => "split",
        }
    }
}

/// Which arm a position takes under `ExitPosture::Split`: true = hold to settlement.
///
/// Derived from the token id alone, so it is stable for the life of the position.
/// `evaluate_exit` runs every tick and must reach the same answer every time: a
/// position that changed arms between ticks could take a stop and then be held, or
/// be held past the flatten and then stopped, which would be neither arm and would
/// corrupt the comparison it exists to serve. Deriving it from durable identity
/// rather than storing it also keeps the schema unchanged.
///
/// FNV-1a over the token id's bytes, low bit. The hash is only a coin: it needs an
/// even split across unrelated ids, not cryptographic strength.
pub fn settlement_arm(token_id: &str) -> bool {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in token_id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h & 1 == 1
}

/// Whether this position is held to settlement under `posture`.
pub fn holds_to_settlement(posture: ExitPosture, token_id: &str) -> bool {
    match posture {
        ExitPosture::Gates => false,
        ExitPosture::Settlement => true,
        ExitPosture::Split => settlement_arm(token_id),
    }
}


// ── Model ────────────────────────────────────────────────────────────────────

pub struct PlanBModel {
    booster: PerpetualBooster,
    pub platt_a: f64,
    pub platt_b: f64,
    pub version: String,
    pub trees: usize,
    /// Columns the model's training rows never had a value for, fed as zeros.
    pub zeroed: Vec<usize>,
    /// How the booster's output becomes a probability (`model_form` stamp).
    pub form: ModelForm,
    /// Under `ResidualMid`, how much of the predicted deviation to believe
    /// (`residual_shrink` stamp, fitted out of sample by the trainer; 1 when
    /// absent). Unused by the log-loss form.
    pub residual_shrink: f64,
    /// The per-side recalibration of the mid a `ResidualBase` model adds its
    /// deviation to (`None` for the other forms).
    pub mid_base: Option<MidBase>,
    /// `[tp, sl, min_ask, max_ask]` the labels were built with, when stamped.
    pub plan: Option<[f64; 4]>,
    /// The exit the labels assumed (`plan_posture`: "gates" or "settlement").
    /// `None` is a model from before the posture joined the plan, whose labels
    /// were the gates plan; `plan_mismatch` reads it as "gates".
    pub posture: Option<String>,
    /// Which price the labels bought at (`entry_rule` stamp). `None` on a model
    /// written before the stamp existed, which means the old rule ([B47]).
    pub entry_rule: Option<String>,
    pub trained_by: Option<String>,
    pub created_at: Option<String>,
    /// End of the calibration slice: the newest market the model has seen.
    pub calibrated_through: Option<String>,
    pub holdout_summary: Option<String>,
    /// Did this model clear the holdout gate when it was trained?
    ///
    /// A model is now written to the serving path whether or not it passed, so
    /// the viper always has something to score with and is never idle waiting
    /// for one. `false` means it trades the shadow lane only: simulated entries
    /// at the configured size, booked as simulated rows, until the instance's
    /// own record earns real money.
    ///
    /// A model written before the stamp existed has its verdict re-derived in
    /// `load_model` from the holdout numbers it did record. Treating the missing
    /// stamp as a failure would be permanent rather than safe: `shadow_blocks_live`
    /// refuses on a failed gate before it ever looks at the record, so such a
    /// model could never be promoted by its own evidence, however good. One that
    /// recorded no holdout either stays in the shadow lane.
    pub gate_passed: bool,
    /// The venue the model's rows, labels and fees describe (`venue` stamp).
    /// `None` on the first production model, which predates the stamp and was
    /// Polymarket International's. Compared with this build's ledger venue by
    /// `venue_blocks_live`: a mismatch keeps the model in the shadow lane.
    pub trained_venue: Option<String>,
    /// The `denomination` stamp: currency of the bars the rows were built from
    /// (`None` before 2026-10-18 = USDT). Loading does not enforce it; the lane
    /// decision does: a mismatch keeps the model in the shadow lane
    /// (`denomination_blocks_live`).
    pub trained_denomination: Option<String>,
}

/// The gate's verdict on a model that was written before the verdict was stamped,
/// re-derived from the holdout numbers it did record.
///
/// Reading a missing stamp as "failed" would be permanent, not merely cautious:
/// `shadow_blocks_live` refuses on a failed gate BEFORE it looks at the record,
/// so an unstamped model could never be promoted by its own evidence however
/// good, and the only escape would be the pipeline training a passing
/// replacement — which on an instance whose candidates keep failing never comes.
///
/// Every input the gate weighs was already stamped by the trainer that wrote the
/// file, so this reads the model's own holdout result rather than assuming
/// anything about it. A file that recorded no holdout has produced no evidence
/// and does not pass: `gate` refuses a NaN skill, a zero trade count and a NaN
/// win rate on their own terms.
///
/// The bar is the compile-time one, because this runs in a loader with no
/// DynamicConfig in reach. That only ever applies to pre-stamp files; anything
/// this build trains carries the verdict the operator's own knobs produced.
pub fn gate_from_stamp(
    trees: usize, skill: Option<f64>, market_skill: Option<f64>, trades: Option<usize>, mean_ret: Option<f64>, win: Option<f64>,
) -> bool {
    use crate::vipers::gboost_planb_train::{gate, FoldStats, RuleStats};
    let stats = FoldStats {
        skill: skill.unwrap_or(f64::NAN),
        // A file that never measured itself against the market has not shown it
        // beats the price, which is the gate's question.
        market_skill: market_skill.unwrap_or(f64::NAN),
        rule: RuleStats {
            trades: trades.unwrap_or(0),
            mean_ret: mean_ret.unwrap_or(f64::NAN),
            win: win.unwrap_or(f64::NAN),
            ..Default::default()
        },
        ..Default::default()
    };
    gate(
        trees, &stats,
        crate::config::GBOOST_PLANB_GATE_MIN_TRADES.max(0) as usize,
        crate::config::GBOOST_PLANB_GATE_MIN_WIN_RATE.to_f64().unwrap_or(0.53),
        None,
        // Only files from before the gate stamp reach here, and those are all logit.
        false,
    ).passed
}

/// Load and validate a model file: its layout, its input names, its calibration, its
/// venue and its size must all be what this code feeds it.
pub fn load_model(path: &std::path::Path) -> std::result::Result<PlanBModel, String> {
    let json = std::fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    // Parse the booster straight into its own type. The library's `from_json` first
    // builds a generic JSON value tree and then converts it, which at peak costs about
    // 9.5 times the file (1.4 GB for the 148 MB production model, measured 2026-10-15),
    // and this load runs inside the engine at every squadron start and in every
    // training cycle. The value tree exists only to rewrite one legacy categorical
    // split encoding that this build never wrote, so it stays as the fallback for a
    // file the direct parse rejects.
    let booster = match serde_json::from_str::<PerpetualBooster>(&json) {
        Ok(b) => b,
        Err(direct) => PerpetualBooster::from_json(&json)
            .map_err(|e| format!("cannot parse {}: {e:?} (direct parse: {direct})", path.display()))?,
    };
    let meta = |key: &str| booster.get_metadata(&key.to_string());
    if meta("feature_layout").as_deref() != Some("column_major") {
        return Err("model is not stamped feature_layout=column_major".to_string());
    }
    if meta("feature_names").as_deref() != Some(FEATURE_NAMES.join(",").as_str()) {
        return Err("model's feature_names do not match this build's inputs".to_string());
    }
    // The venue stamp is read, not enforced: a model from another venue loads and
    // scores, and `venue_blocks_live` keeps it in the shadow lane until a model
    // stamped for this venue earns the live lane.
    let trained_venue = meta("venue");
    let trained_denomination = meta("denomination");
    let num = |key: &str| meta(key).and_then(|s| s.parse::<f64>().ok()).filter(|v| v.is_finite());
    let platt_a = num("platt_a").ok_or("model has no usable platt_a")?;
    let platt_b = num("platt_b").ok_or("model has no usable platt_b")?;
    let trees = booster.get_prediction_trees().len();
    if trees < STRUCTURAL_MIN_TREES {
        return Err(format!("model has {trees} trees, below the structural minimum {}", STRUCTURAL_MIN_TREES));
    }
    let version = meta("model_version").unwrap_or_else(|| "unversioned".to_string());
    let form = ModelForm::from_stamp(meta("model_form").as_deref())
        .ok_or_else(|| format!("model has an unknown form '{}'", meta("model_form").unwrap_or_default()))?;
    let residual_shrink = num("residual_shrink").unwrap_or(1.0);
    // A debiased-base model is meaningless without its base: refused rather than
    // silently scored against the raw mid.
    let mid_base = match form {
        ModelForm::ResidualBase => match (num("base_yes_a"), num("base_yes_b"), num("base_no_a"), num("base_no_b")) {
            (Some(ya), Some(yb), Some(na), Some(nb)) => Some(MidBase { yes: (ya, yb), no: (na, nb) }),
            _ => return Err("residual_base model has no usable base_yes_a/b and base_no_a/b".to_string()),
        },
        _ => None,
    };
    // The four futures columns are zeroed whatever the stamp says: no engine has ever
    // computed them. Any other zeroed column must be a known input.
    let mut zeroed: Vec<usize> = vec![23, 24, 25, 26];
    for name in meta("zeroed_features").unwrap_or_default().split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let j = FEATURE_NAMES.iter().position(|n| *n == name).ok_or_else(|| format!("model zeroes unknown input '{name}'"))?;
        if !zeroed.contains(&j) { zeroed.push(j); }
    }
    zeroed.sort_unstable();
    let plan = match (num("plan_tp"), num("plan_sl"), num("plan_min_ask"), num("plan_max_ask")) {
        (Some(tp), Some(sl), Some(lo), Some(hi)) => Some([tp, sl, lo, hi]),
        _ if meta("label").as_deref() == Some(REFERENCE_LABEL) => Some(REFERENCE_PLAN),
        _ => None,
    };
    let holdout_summary = match (meta("holdout_trades"), num("holdout_mean_ret"), num("holdout_win")) {
        (Some(n), Some(r), Some(w)) => Some(format!("holdout {n} trades at {:+.2}% per trade, win {w:.3}", r * 100.0)),
        _ => None,
    };
    // Which price the labels bought at. A model without the stamp predates [B47]
    // and was labeled on an entry the book never showed, so it is named as `e1`
    // rather than trusted: `plan_mismatch` refuses whatever does not match the
    // configured rule.
    let entry_rule = Some(meta("entry_rule").unwrap_or_else(|| "e1".to_string()));
    let posture = meta("plan_posture");
    let trained_by = meta("trained_by");
    let created_at = meta("created_at");
    let calibrated_through = meta("calibrated_through");
    // Whether this model is licensed for real money.
    //
    // Normally the trainer's own verdict, stamped into the file. A model written
    // before this build carries no stamp, and reading that absence as "failed"
    // would strand it in the shadow lane permanently: `shadow_blocks_live`
    // refuses on a failed gate BEFORE it looks at the record, so no amount of
    // good evidence on this instance could ever release it. The only escape
    // would be the pipeline training a passing replacement, which on a box whose
    // candidates keep failing never comes.
    //
    // So an unstamped file is judged on the evidence it DID record. Every input
    // the gate weighs — trees, log-loss skill, holdout trades, mean return, win
    // rate — was already stamped by the trainer that wrote it, and re-deriving
    // the verdict from those numbers is reading the model's own holdout result,
    // not assuming anything about it. A file with no holdout stamp either (an
    // externally provided model) has recorded no evidence at all and stays in
    // the shadow lane, which is the right answer for a model nobody can check.
    //
    // Since the gate began asking for skill over the market (`holdout_market_skill`),
    // no file old enough to lack `gate_passed` can clear this fallback: it never
    // measured itself against the price, and that absence is read as no evidence
    // of beating it. That is deliberate, and in practice moot, because such a
    // file is of the `logit` form and `plan_mismatch` refuses it before any lane
    // is chosen. The fallback stays so the verdict is still derived rather than
    // assumed, and so the rule is one place.
    //
    // The bar used here is the compile-time one rather than the operator's
    // current knob, because this runs in a loader that has no DynamicConfig. It
    // applies only to pre-stamp files; anything this build trains carries the
    // verdict the operator's own knobs produced.
    let gate_passed = match meta("gate_passed").as_deref() {
        Some(v) => v == "true",
        None => gate_from_stamp(
            trees,
            num("holdout_skill"),
            num("holdout_market_skill"),
            meta("holdout_trades").and_then(|s| s.parse::<usize>().ok()),
            num("holdout_mean_ret"),
            num("holdout_win"),
        ),
    };
    Ok(PlanBModel { booster, platt_a, platt_b, version, trees, zeroed, form, residual_shrink, mid_base, plan, posture, entry_rule, trained_by, created_at, calibrated_through, holdout_summary, gate_passed, trained_venue, trained_denomination })
}

impl PlanBModel {
    /// Whether a decision needs the settled funding rate, or the model zeroes it.
    pub fn needs_funding(&self) -> bool { !self.zeroed.contains(&FUNDING_COLUMN) }

    /// Whether a decision needs the derivatives series (open interest and the taker
    /// ratio), or the model zeroes all four of their columns.
    pub fn needs_derivs(&self) -> bool { DERIV_COLUMNS.iter().any(|c| !self.zeroed.contains(c)) }

    /// The plan the model was built for differs from the configured one.
    ///
    /// The entry rule is part of the plan: a model labeled on the old entry price
    /// answers a different question from the one the engine now trades, and serving
    /// it would keep the [B47] artifact alive. An unstamped model is `e1`.
    ///
    /// The posture is part of the plan too: a model labeled for the gates exit
    /// predicts "does the take-profit fill before the stop", which is not the
    /// question a settlement instance asks ([B46], second half). An unstamped
    /// model is gates.
    ///
    /// The form (`ModelForm`) is checked first: a model that predicts the outcome
    /// directly is not one this build can score as a residual over the mid, and
    /// the other way round. An unstamped model is `logit`.
    pub fn plan_mismatch(&self, tp: f64, sl: f64, lo: f64, hi: f64, entry_rule: &str, posture: &str, form: ModelForm) -> Option<String> {
        if self.form != form {
            return Some(format!(
                "model {} predicts {}, and this engine trades a model that predicts {}; a model of the configured form is needed",
                self.version, self.form.describe(), form.describe(),
            ));
        }
        if self.entry_rule.as_deref().unwrap_or("e1") != entry_rule {
            return Some(format!(
                "model {} was labeled with entry rule {}, and the engine trades {}; a model for the configured rule is needed",
                self.version, self.entry_rule.as_deref().unwrap_or("e1"), entry_rule,
            ));
        }
        if self.posture.as_deref().unwrap_or("gates") != posture {
            return Some(format!(
                "model {} was labeled for the {} exit, and the engine's posture is {} (the gboost_planb_exit_posture knob); a model for the configured posture is needed, which the in-engine pipeline trains on its next pass when training is enabled",
                self.version, self.posture.as_deref().unwrap_or("gates"), posture,
            ));
        }
        let p = self.plan?;
        let same = |a: f64, b: f64| (a - b).abs() < 1e-9;
        if same(p[0], tp) && same(p[1], sl) && same(p[2], lo) && same(p[3], hi) {
            None
        } else {
            Some(format!(
                "model {} was labeled for TP {:.0}%, SL {:.0}%, asks ${:.2} to ${:.2}; the configured plan is TP {:.0}%, SL {:.0}%, asks ${:.2} to ${:.2}",
                self.version, p[0] * 100.0, p[1] * 100.0, p[2], p[3], tp * 100.0, sl * 100.0, lo, hi,
            ))
        }
    }

    /// `(raw, calibrated)` for each row, with the model's zeroed columns applied.
    pub fn predict(&self, rows: &[[f64; N_FEATURES]]) -> Vec<(f64, f64)> {
        let n = rows.len();
        let mut data = vec![0.0f64; n * N_FEATURES];
        for (i, row) in rows.iter().enumerate() {
            for (j, v) in row.iter().enumerate() {
                data[j * n + i] = if self.zeroed.contains(&j) { 0.0 } else { *v };
            }
        }
        let matrix = Matrix::new(&data, n, N_FEATURES);
        let raw: Vec<f64> = match self.form {
            ModelForm::Logit => self.booster.predict_proba(&matrix, false, false),
            ModelForm::ResidualMid | ModelForm::ResidualBase => self.booster.predict(&matrix, false).into_iter().zip(rows)
                .map(|(deviation, row)| residual_probability(residual_base_of(self.form, self.mid_base.as_ref(), row), self.residual_shrink * deviation))
                .collect(),
        };
        raw.into_iter()
            .map(|raw| (raw, calibrate(raw, self.platt_a, self.platt_b)))
            .collect()
    }
}

// ── Shared state (outlives strategy objects, which are rebuilt on rotation) ───

#[derive(Default)]
struct ModelSlot {
    model: Option<Arc<PlanBModel>>,
    mtime: Option<SystemTime>,
    loading: bool,
    last_check: Option<Instant>,
    last_warn: Option<Instant>,
}

#[derive(Default)]
struct MinuteData {
    bars_t: Option<i64>,
    bars: Vec<Bar>,
    fetching_t: Option<i64>,
    funding: Option<(f64, i64)>,
    funding_fetched: Option<Instant>,
    funding_fetching: bool,
    /// The newest open-interest and taker-ratio buckets, in the API's stamp
    /// convention, refreshed on the funding cadence from the same host.
    derivs: Option<(DerivSeries, DerivSeries)>,
    derivs_fetched: Option<Instant>,
    derivs_fetching: bool,
    last_warn: Option<Instant>,
}

/// The CLOB price history of both tokens for one (market, decision minute).
#[derive(Default)]
struct HistorySlot {
    /// `(condition id, decision minute)` the series were fetched for.
    for_key: Option<(String, i64)>,
    series: [Vec<(i64, f64)>; 2],
    fetching: Option<(String, i64)>,
}

/// The market's own mids as this instance saw them, one sample per minute from the
/// book it streams: the price history for a venue that publishes none.
///
/// Sampled by the same rule the recorder uses for the training rows (the first
/// tick of each minute, both legs two-sided, never a zero), so on such a venue the
/// live features and the training features read the same series by construction,
/// which is what [B46] asks of the Polymarket history on the venue that has one.
#[derive(Default)]
struct LiveMids {
    series: [Vec<(i64, f64)>; 2],
    last_minute: Option<i64>,
}

#[derive(Default)]
struct PlanBGlobals {
    model: StdMutex<ModelSlot>,
    data: StdMutex<MinuteData>,
    history: StdMutex<HistorySlot>,
    /// Per market (`market_key`), on venues without public history.
    live_mids: StdMutex<HashMap<String, LiveMids>>,
    decided: StdMutex<HashSet<(String, i64)>>,
    attempted: StdMutex<HashSet<(String, usize)>>,
    below_minimum_noted: StdMutex<HashSet<String>>,
    detail_refreshed: StdMutex<Option<Instant>>,
    /// Last time the shadow lane's open trades were swept for exits.
    shadow_swept: StdMutex<Option<Instant>>,
    /// Last resolution probe per condition, so a shadow position waiting on a
    /// settlement does not ask the venue on every sweep.
    shadow_probed: StdMutex<HashMap<String, Instant>>,
    /// Resolutions the spawned probes have brought back, by token, waiting to be
    /// applied by a later sweep.
    shadow_resolved: StdMutex<HashMap<String, f64>>,
    /// The promotion record for the serving model, and when it was read. Cached
    /// because it changes only when a shadow trade closes, and the entry path
    /// consults it every decision minute.
    shadow_record: StdMutex<Option<(String, ShadowStats, Instant)>>,
    /// Model versions whose lane state has been announced, so the promotion and
    /// demotion lines are logged once each rather than every tick.
    shadow_announced: StdMutex<HashSet<String>>,
}

fn lock<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn globals(asset: &str) -> &'static PlanBGlobals {
    static G: OnceLock<StdMutex<HashMap<String, &'static PlanBGlobals>>> = OnceLock::new();
    let map = G.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut guard = lock(map);
    *guard
        .entry(asset.to_ascii_uppercase())
        .or_insert_with(|| Box::leak(Box::new(PlanBGlobals::default())))
}

/// The serving model file: what the viper loads and what the pipeline adopts into.
pub fn model_path(asset: &str) -> PathBuf {
    PathBuf::from(format!("logs/{}-{}", asset.to_ascii_lowercase(), config::GBOOST_PLANB_MODEL_FILENAME))
}

/// The card's detail line: which model is serving and where it came from, then what
/// the training pipeline is doing.
/// How the card names the lane the viper is in, and what is still missing.
///
/// An operator looking at a GBoost card has exactly one question — is this
/// spending my money, and if not, why not — so the line answers it with the
/// numbers rather than a status word. A viper that is working towards a
/// promotion and one that is stuck look identical without them.
pub fn lane_line(trained_venue: Option<&str>, trained_denomination: Option<&str>, gate_passed: bool, rec: &ShadowStats, min_trades: usize, min_win: f64, full: Decimal, probation: Decimal) -> String {
    let numbers = format!(
        "record {} trades, {:+.2}% per trade, 90% lower bound {:+.2}%, win {:.3}",
        rec.trades, rec.mean_ret * 100.0, rec.lower_bound * 100.0, rec.win,
    );
    match venue_blocks_live(trained_venue, crate::venues::ledger_venue())
        .or_else(|| denomination_blocks_live(trained_denomination, crate::vipers::gboost_planb_train::expected_kline_denomination()))
        .or_else(|| shadow_blocks_live(gate_passed, rec, min_trades, min_win))
    {
        Some(why) => format!("SHADOW — trading simulated, not real money: {why} ({numbers})"),
        None => match live_stake(rec, full, probation) {
            (stake, "probation") => format!(
                "LIVE at the probation stake ${stake:.2} — the gate passed and this instance's own record earned it, \
                 but its 90% lower bound is not yet above zero ({numbers})"
            ),
            (stake, _) => format!("LIVE at the full stake ${stake:.2} — the gate passed and this instance's own record earned it ({numbers})"),
        },
    }
}

fn detail_line(model: Option<&PlanBModel>, asset: &str, lane: Option<String>) -> String {
    let serving = match model {
        Some(m) => {
            let by = match m.trained_by.as_deref() {
                Some("dradis-engine") => "trained by this engine",
                Some(other) => other,
                None => "provided model",
            };
            let when = m.created_at.as_deref().map(fmt_et).map(|s| format!(", {s}")).unwrap_or_default();
            let holdout = m.holdout_summary.as_deref().map(|h| format!("; {h}")).unwrap_or_default();
            format!("serving {} ({} trees, {by}{when}{holdout})", m.version, m.trees)
        }
        None => "no model in service".to_string(),
    };
    let serving = match lane {
        Some(l) => format!("{l} | {serving}"),
        None => serving,
    };
    match crate::vipers::gboost_planb_train::status_line(asset) {
        Some(p) => format!("{serving} | {p}"),
        None => serving,
    }
}

fn fmt_et(rfc: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(rfc)
        .map(|d| d.with_timezone(&chrono_tz::America::New_York).format("%Y-%m-%d %H:%M ET").to_string())
        .unwrap_or_else(|_| rfc.to_string())
}

fn warn_due(last: &mut Option<Instant>) -> bool {
    let due = last.is_none_or(|t| t.elapsed() >= Duration::from_secs(WARN_THROTTLE_SECS));
    if due { *last = Some(Instant::now()); }
    due
}

/// The loaded model, loading it (or a newer file) in the background when needed.
fn ensure_model(g: &'static PlanBGlobals, asset: &str) -> Option<Arc<PlanBModel>> {
    let path = model_path(asset);
    let mut slot = lock(&g.model);
    let due = slot.last_check.is_none_or(|t| t.elapsed() >= Duration::from_secs(MODEL_CHECK_SECS));
    if due && !slot.loading {
        slot.last_check = Some(Instant::now());
        let mtime = std::fs::metadata(&path).and_then(|m| m.modified()).ok();
        match mtime {
            None => {
                if warn_due(&mut slot.last_warn) {
                    warn!("GBoost plan-B: model file {} not found; the viper stays idle until the training pipeline adopts one", path.display());
                }
            }
            Some(m) if Some(m) != slot.mtime => {
                slot.loading = true;
                tokio::task::spawn_blocking(move || {
                    let result = load_model(&path);
                    let mut slot = lock(&g.model);
                    slot.loading = false;
                    slot.mtime = Some(m); // a file that fails is not retried until it changes
                    match result {
                        Ok(model) => {
                            info!(
                                "GBoost plan-B: loaded model {} from {} ({} trees, form {} shrink {:.3}, Platt a={:.6} b={:.6}, zeroed {:?}, trained by {}, plan {:?})",
                                model.version, path.display(), model.trees, model.form.stamp(), model.residual_shrink, model.platt_a, model.platt_b,
                                model.zeroed.iter().map(|&j| FEATURE_NAMES[j]).collect::<Vec<_>>(),
                                model.trained_by.as_deref().unwrap_or("unknown"), model.plan,
                            );
                            slot.model = Some(Arc::new(model));
                        }
                        Err(e) => warn!("GBoost plan-B: rejected model file {}: {e}", path.display()),
                    }
                });
            }
            Some(_) => {}
        }
    }
    slot.model.clone()
}

fn http() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .build()
            .unwrap_or_default()
    })
}

/// Parse a Binance `/api/v3/klines` response.
pub fn parse_klines(v: &serde_json::Value) -> std::result::Result<Vec<Bar>, String> {
    let rows = v.as_array().ok_or("klines response is not an array")?;
    let num = |x: &serde_json::Value| x.as_str().and_then(|s| s.parse::<f64>().ok());
    rows.iter()
        .map(|r| {
            let r = r.as_array().ok_or("kline is not an array")?;
            if r.len() < 5 { return Err("kline has fewer than 5 fields".to_string()); }
            Ok(Bar {
                open_s: r[0].as_i64().ok_or("kline open time is not an integer")? / 1000,
                open: num(&r[1]).ok_or("bad open")?,
                high: num(&r[2]).ok_or("bad high")?,
                low: num(&r[3]).ok_or("bad low")?,
                close: num(&r[4]).ok_or("bad close")?,
            })
        })
        .collect()
}

/// Parse a Binance `/fapi/v1/fundingRate?limit=1` response into (rate, funding time in seconds).
pub fn parse_funding(v: &serde_json::Value) -> std::result::Result<(f64, i64), String> {
    let row = v.as_array().and_then(|a| a.last()).ok_or("funding response has no rows")?;
    let rate = row.get("fundingRate").and_then(|x| x.as_str()).and_then(|s| s.parse::<f64>().ok()).ok_or("bad fundingRate")?;
    let time_ms = row.get("fundingTime").and_then(|x| x.as_i64()).ok_or("bad fundingTime")?;
    Ok((rate, time_ms / 1000))
}

async fn get_json(url: &str) -> std::result::Result<serde_json::Value, String> {
    let resp = http().get(url).send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    if !status.is_success() { return Err(format!("HTTP {status}")); }
    resp.json::<serde_json::Value>().await.map_err(|e| e.to_string())
}

/// The USDC/USDT closes a bar's conversion factor is the median of: the last
/// this many factor bars at or before the bar's minute (fifteen minutes when
/// Binance published every minute; across a gap in the factor series the
/// window reaches further back, the newest bar still within
/// [`BAR_FACTOR_MAX_GAP_SECS`]). USDC/USDT ticks in 1 bp steps, against about
/// 3 bp of BTC one-minute return σ at the floor; dividing each bar by its own
/// minute's print would add that tick noise to every volatility feature
/// (`rv15`, `sig_min`, the σ profile). The median follows a real move within
/// minutes and ignores a print.
pub const BAR_FACTOR_MEDIAN_BARS: usize = 15;

/// Longest a BTC minute may sit after the newest USDC/USDT bar available to it
/// and still be converted. USDT's dollar price moves in basis points per hour.
pub const BAR_FACTOR_MAX_GAP_SECS: i64 = 900;

/// Restate Binance BTC/USDT bars in dollars, USDC standing for the dollar:
/// each bar's prices divided by the median USDC/USDT close of the
/// [`BAR_FACTOR_MEDIAN_BARS`] factor bars at or before its minute, the newest
/// of them within [`BAR_FACTOR_MAX_GAP_SECS`].
///
/// Why: on a venue that settles on a dollar index (Kalshi, CF Benchmarks) the
/// strike is in dollars, and the model's distance-to-strike features (`sdist`,
/// `z_side`, `frac_above_side`) compared USDT bars with it. On 2026-10-18 USDT
/// traded at $0.9987, a 13 bp basis, about 0.7σ of `z` at the σ floor over
/// thirty minutes: the same bias that cost FairValue a trade that morning, in
/// the model's inputs and in every Kalshi training row. The trainer converts
/// its kline store with this same function, so live and training rows agree.
///
/// A bar with no usable factor is LEFT OUT (the count is returned), never
/// published in the wrong currency and never a reason to drop the bars that
/// do have one: the row builder already skips minutes across a bar gap, and
/// the viper already waits for the decision minute's own bar.
pub fn bars_to_usd(bars: &[Bar], factors: &[Bar]) -> (Vec<Bar>, usize) {
    let mut f: Vec<(i64, f64)> = factors.iter().filter(|b| b.close > 0.0).map(|b| (b.open_s, b.close)).collect();
    f.sort_by_key(|x| x.0);
    let mut out = Vec::with_capacity(bars.len());
    let mut skipped = 0usize;
    for b in bars {
        let Some(factor) = bar_factor(&f, b.open_s) else { skipped += 1; continue };
        out.push(Bar { open_s: b.open_s, open: b.open / factor, high: b.high / factor, low: b.low / factor, close: b.close / factor });
    }
    (out, skipped)
}

/// The conversion factor for the minute opening at `open_s` from sorted
/// `(open_s, close)` factor bars, or `None` when the newest bar at or before
/// it is missing or older than [`BAR_FACTOR_MAX_GAP_SECS`].
fn bar_factor(sorted: &[(i64, f64)], open_s: i64) -> Option<f64> {
    let end = sorted.partition_point(|x| x.0 <= open_s);
    let &(newest_at, _) = end.checked_sub(1).and_then(|i| sorted.get(i))?;
    if open_s - newest_at > BAR_FACTOR_MAX_GAP_SECS { return None; }
    let start = end.saturating_sub(BAR_FACTOR_MEDIAN_BARS);
    let mut window: Vec<f64> = sorted[start..end].iter().map(|x| x.1).collect();
    window.sort_by(|a, b| a.total_cmp(b));
    let n = window.len();
    Some(if n % 2 == 1 { window[n / 2] } else { (window[n / 2 - 1] + window[n / 2]) / 2.0 })
}

async fn fetch_symbol_bars(symbol: &str, limit: usize) -> std::result::Result<Vec<Bar>, String> {
    // The data mirror is Binance's official public market-data host; it serves the same
    // klines and answers where the main host is blocked (HTTP 451 from the US).
    let mut last = String::new();
    for host in ["https://api.binance.com", "https://data-api.binance.vision"] {
        match get_json(&format!("{host}/api/v3/klines?symbol={symbol}&interval=1m&limit={limit}")).await {
            Ok(v) => return parse_klines(&v),
            Err(e) => last = format!("{host}: {e}"),
        }
    }
    Err(last)
}

/// The bars the model scores on, in the venue's settlement currency
/// (`venues::settlement_denomination`; see [`bars_to_usd`]). The factor fetch
/// reaches [`BAR_FACTOR_MEDIAN_BARS`] further back so the oldest BTC bar has
/// its full median window, as the trainer's stored days do.
async fn fetch_bars() -> std::result::Result<Vec<Bar>, String> {
    let bars = fetch_symbol_bars("BTCUSDT", KLINES_LIMIT as usize).await?;
    match crate::venues::settlement_denomination() {
        crate::raptors::price::MarkDenomination::QuoteAsset => Ok(bars),
        crate::raptors::price::MarkDenomination::Usd => {
            let factors = fetch_symbol_bars("USDCUSDT", KLINES_LIMIT as usize + BAR_FACTOR_MEDIAN_BARS)
                .await.map_err(|e| format!("USDC/USDT bars: {e}"))?;
            let (usd, skipped) = bars_to_usd(&bars, &factors);
            if skipped > 0 {
                debug!("GBoost plan-B: {skipped} BTC bar(s) had no USDC/USDT factor and were left out");
            }
            Ok(usd)
        }
    }
}

async fn fetch_funding() -> std::result::Result<(f64, i64), String> {
    // fapi is the only official source of the settled rate and answers 451 from the US.
    // There is no fallback by design: where it does not answer, the training pipeline
    // sees no funding either, trains a model that zeroes the column, and this viper
    // serves that model without waiting for a rate (`PlanBModel::needs_funding`).
    parse_funding(&get_json("https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&limit=1").await?)
}

/// One page of a Binance futures-data series, oldest first, in the API's stamps.
pub fn parse_deriv_series(v: &serde_json::Value, field: &str) -> DerivSeries {
    let mut out: DerivSeries = v.as_array().map(|rows| rows.iter().filter_map(|r| {
        let t = r["timestamp"].as_i64()?;
        let x = r[field].as_f64().or_else(|| r[field].as_str().and_then(|s| s.parse().ok()))?;
        Some((t / 1000, x))
    }).collect()).unwrap_or_default();
    out.sort_by_key(|x| x.0);
    out.dedup_by_key(|x| x.0);
    out
}

/// The newest buckets of open interest and the taker buy/sell volume ratio.
///
/// `deriv_features_at` looks back six open-interest buckets and three completed
/// taker buckets, so thirty 5-minute rows of each is ample. Same host as funding
/// and no mirror, because these endpoints exist only on `fapi`; an instance it
/// refuses (HTTP 451 from US addresses) gets `Err`, and the model it serves has
/// these columns zeroed anyway, because its training rows' newest day could only
/// have come from the same host (`partial_columns`).
async fn fetch_derivs() -> std::result::Result<(DerivSeries, DerivSeries), String> {
    let base = "https://fapi.binance.com/futures/data";
    let oi = parse_deriv_series(
        &get_json(&format!("{base}/openInterestHist?symbol=BTCUSDT&period=5m&limit=30")).await?, "sumOpenInterest");
    let tl = parse_deriv_series(
        &get_json(&format!("{base}/takerlongshortRatio?symbol=BTCUSDT&period=5m&limit=30")).await?, "buySellRatio");
    if oi.is_empty() || tl.is_empty() {
        return Err("empty open interest or taker ratio page".to_string());
    }
    Ok((oi, tl))
}

async fn fetch_price_history(tokens: &[String; 2], t: i64) -> std::result::Result<[Vec<(i64, f64)>; 2], String> {
    let url = |tok: &str| format!(
        "https://clob.polymarket.com/prices-history?market={tok}&startTs={}&endTs={}&fidelity=1",
        t - HISTORY_LOOKBACK_SECS, t + 60,
    );
    // Both tokens at once: a slow endpoint must not spend the decision window twice.
    let (up_url, down_url) = (url(&tokens[0]), url(&tokens[1]));
    let (up, down) = tokio::join!(get_json(&up_url), get_json(&down_url));
    let parse = crate::vipers::gboost_planb_train::parse_price_history;
    Ok([parse(&up?), parse(&down?)])
}

/// Both tokens' price history for decision minute `t` of market `cid`, fetched in
/// the background (a tick has 500 ms) and cached for that minute. `None` until it
/// arrives.
fn ensure_price_history(g: &'static PlanBGlobals, cid: &str, tokens: [String; 2], t: i64) -> Option<[Vec<(i64, f64)>; 2]> {
    let key = (cid.to_string(), t);
    let mut h = lock(&g.history);
    if h.for_key.as_ref() == Some(&key) {
        return Some(h.series.clone());
    }
    if h.fetching.as_ref() != Some(&key) {
        h.fetching = Some(key.clone());
        tokio::spawn(async move {
            // Two attempts: with both tokens fetched together and a 5 s HTTP timeout,
            // the worst case is about 12 s, inside the window between
            // HISTORY_SETTLE_SECS and DECISION_STALE_SECS.
            for _ in 0..2 {
                match fetch_price_history(&tokens, t).await {
                    Ok(series) => {
                        let mut h = lock(&g.history);
                        // Only the fetch still being waited for may fill the slot, so a
                        // late result for an earlier minute cannot replace a newer one.
                        if h.fetching.as_ref() == Some(&key) {
                            h.series = series;
                            h.for_key = Some(key.clone());
                            h.fetching = None;
                        }
                        return;
                    }
                    Err(e) => {
                        let mut d = lock(&g.data);
                        if warn_due(&mut d.last_warn) {
                            warn!("GBoost plan-B: Polymarket price history unavailable ({e})");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(1500)).await;
            }
            let mut h = lock(&g.history);
            if h.fetching.as_ref() == Some(&key) { h.fetching = None; }
        });
    }
    None
}

/// Closed bars through `t` and the settled funding rate, fetching in the background
/// until both are in hand. A model that zeroes funding does not wait for it.
/// The bars, funding rate and derivatives columns a decision at `t` needs, or `None`
/// while any input the model depends on is still on its way. `need_funding` and
/// `need_derivs` are the model's own stamps: a model that zeroes a column never
/// waits for it.
fn ensure_minute_data(
    g: &'static PlanBGlobals,
    t: i64,
    need_funding: bool,
    need_derivs: bool,
) -> Option<(Vec<Bar>, Option<f64>, DerivFeatures)> {
    let mut d = lock(&g.data);
    let derivs_due = need_derivs
        && !d.derivs_fetching
        && d.derivs_fetched.is_none_or(|x| x.elapsed() >= Duration::from_secs(FUNDING_REFRESH_SECS));
    if derivs_due {
        d.derivs_fetching = true;
        tokio::spawn(async move {
            let result = fetch_derivs().await;
            let mut d = lock(&g.data);
            d.derivs_fetching = false;
            match result {
                Ok(series) => {
                    d.derivs = Some(series);
                    d.derivs_fetched = Some(Instant::now());
                }
                Err(e) => {
                    d.derivs_fetched = Instant::now().checked_sub(Duration::from_secs(FUNDING_REFRESH_SECS - 30));
                    if warn_due(&mut d.last_warn) {
                        warn!("GBoost plan-B: open interest and taker ratio unavailable ({e}); decisions wait for them");
                    }
                }
            }
        });
    }
    let funding_due = need_funding
        && !d.funding_fetching
        && d.funding_fetched.is_none_or(|x| x.elapsed() >= Duration::from_secs(FUNDING_REFRESH_SECS));
    if funding_due {
        d.funding_fetching = true;
        tokio::spawn(async move {
            let result = fetch_funding().await;
            let mut d = lock(&g.data);
            d.funding_fetching = false;
            match result {
                Ok(f) => {
                    d.funding = Some(f);
                    d.funding_fetched = Some(Instant::now());
                }
                Err(e) => {
                    // Retry in 30 s rather than waiting a full refresh period.
                    d.funding_fetched = Instant::now().checked_sub(Duration::from_secs(FUNDING_REFRESH_SECS - 30));
                    if warn_due(&mut d.last_warn) {
                        warn!("GBoost plan-B: settled funding rate unavailable ({e}); decisions wait for it");
                    }
                }
            }
        });
    }
    if d.bars_t != Some(t) && d.fetching_t != Some(t) {
        d.fetching_t = Some(t);
        tokio::spawn(async move {
            for _ in 0..3 {
                match fetch_bars().await {
                    Ok(mut bars) => {
                        bars.retain(|b| b.open_s <= t - 60);
                        if bars.last().map(|b| b.open_s) == Some(t - 60) {
                            let mut d = lock(&g.data);
                            d.bars = bars;
                            d.bars_t = Some(t);
                            d.fetching_t = None;
                            return;
                        }
                    }
                    Err(e) => {
                        let mut d = lock(&g.data);
                        if warn_due(&mut d.last_warn) {
                            warn!("GBoost plan-B: Binance klines unavailable ({e})");
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(1500)).await;
            }
            let mut d = lock(&g.data);
            if d.fetching_t == Some(t) { d.fetching_t = None; }
        });
    }
    let funding = d.funding.filter(|(_, settled)| *settled <= t).map(|(rate, _)| rate);
    if need_funding && funding.is_none() {
        return None;
    }
    // Same function the trainer scores rows with, on the same shape of series.
    let derivs = d.derivs.as_ref()
        .map(|(oi, tl)| deriv_features_at(oi, tl, t))
        .unwrap_or_default();
    if need_derivs && (derivs.oi_d5.is_none() || derivs.oi_d30.is_none() || derivs.tlsr.is_none() || derivs.tlsr15.is_none()) {
        return None;
    }
    (d.bars_t == Some(t)).then(|| (d.bars.clone(), funding, derivs))
}

/// Why plan B does not score this market, or `None` for the shape it was trained on.
///
/// The model's rows describe one-hour windows: its time-to-close, its minute index
/// and its path-since-open features all assume `w = close − 3600`. A market with
/// another window (Kalshi's 15-minute and daily series, Polymarket's daily Up or
/// Down) would be scored on inputs the model never saw, so it is refused by shape,
/// with the number; one whose venue does not say how long its window is (B43:
/// `window_secs` is `None`) is refused as unknown rather than assumed hourly.
/// This replaced a `#[cfg]` on the venue (removed 2026-10-17): the viper names
/// markets, never venues, and a Kalshi hourly market would pass.
pub fn shape_gate(market: &MarketConfig) -> Option<String> {
    match market.window_secs {
        Some(3600) => None,
        Some(secs) => Some(format!("the model is trained on one-hour windows; this market's window is {secs} s")),
        None => Some("the market's window length is unknown; the model is trained on one-hour windows".to_string()),
    }
}

/// The asset plan B keys its model file, data store, globals and shadow record on:
/// the market's underlying, read from its title, else the squadron's registry name.
///
/// Those were one string until 2026-10-17, which held on Polymarket International
/// and Kalshi (both register the BTC squadron as `btc`) and failed silently on
/// Polymarket US, whose crypto wing registers as `us-crypto`: the viper looked for
/// a `us-crypto` model nobody would ever train. The registry name stays what the
/// Viper card and the gate log are keyed by (`ctx.crypto_filter`); this is the
/// model's name for the same market.
pub fn planb_asset(ctx: &StrategyContext) -> String {
    crate::helpers::market_title::infer_asset_from_title(&ctx.market.market_name)
        .map(str::to_string)
        .unwrap_or_else(|| ctx.crypto_filter.to_ascii_lowercase())
}

/// The key plan B files a market under: its condition id where the venue has one
/// (Polymarket International), else its YES leg id, which Kalshi and Polymarket US
/// make unique per market. An empty condition id used to key every market of
/// those venues as one, so one shadow trade would have blocked all the rest.
pub fn market_key(market: &MarketConfig) -> String {
    if market.condition_id.is_empty() { market.yes_token.as_str().to_string() } else { market.condition_id.clone() }
}

/// Record both legs' mids for the minute containing `now_s`, once per minute.
/// `yes` and `no` are each leg's (bid, ask); a one-sided leg contributes nothing.
fn sample_live_mids(g: &'static PlanBGlobals, key: &str, now_s: i64, yes: (Decimal, Decimal), no: (Decimal, Decimal)) {
    let mid = |(bid, ask): (Decimal, Decimal)| (bid > Decimal::ZERO && ask > Decimal::ZERO).then(|| ((bid + ask) / dec!(2)).to_f64()).flatten();
    let (Some(y), Some(n)) = (mid(yes), mid(no)) else { return };
    if !(y > 0.0 && y < 1.0 && n > 0.0 && n < 1.0) { return; }
    let minute = now_s.div_euclid(60) * 60;
    let mut all = lock(&g.live_mids);
    let m = all.entry(key.to_string()).or_default();
    if m.last_minute == Some(minute) {
        // The minute's sample is its latest tick (as the recorder keeps it and as
        // a venue's candle closing at the minute holds it), so the series read at
        // a decision minute is the book an instant before it, not a minute old.
        if let Some(a) = m.series[0].last_mut() { *a = (now_s, y); }
        if let Some(b) = m.series[1].last_mut() { *b = (now_s, n); }
        return;
    }
    m.series[0].push((now_s, y));
    m.series[1].push((now_s, n));
    m.last_minute = Some(minute);
    // Bounded: the window plus the lookback is all a decision ever reads.
    for side in &mut m.series {
        if side.len() > 180 { side.drain(..side.len() - 180); }
    }
    if all.len() > 64 {
        // Markets this instance has moved on from; keep the newest few.
        let stale: Vec<String> = all.iter().filter(|(k, _)| *k != key).map(|(k, _)| k.clone()).take(all.len() - 32).collect();
        for k in stale { all.remove(&k); }
    }
}

/// The sampled series for `key`, in the shape the CLOB history takes.
fn live_history(g: &'static PlanBGlobals, key: &str) -> [Vec<(i64, f64)>; 2] {
    lock(&g.live_mids).get(key).map(|m| m.series.clone()).unwrap_or_default()
}

fn fmt_features(v: &[f64; N_FEATURES]) -> String {
    let parts: Vec<String> = v.iter().map(|x| if x.is_nan() { "nan".to_string() } else { format!("{x}") }).collect();
    format!("[{}]", parts.join(","))
}

// ── Strategy ─────────────────────────────────────────────────────────────────

/// The venue's taker fee rate as the plan's f64 arithmetic wants it.
fn plan_fee_rate() -> f64 { crate::venues::taker_fee_rate().to_f64().unwrap_or(0.0) }

/// How often the shadow lane sweeps its open trades for exits.
///
/// Not every 50ms tick: the sweep reads the database, and a research lane whose
/// exits are scored to the second would still be scored against a book sampled
/// once a tick. Five seconds is finer than the labeler's own event granularity
/// and costs one small query.
const SHADOW_SWEEP_SECS: u64 = 5;
/// How often a shadow position past its market's close asks the venue whether it
/// has resolved. One request per condition per minute, the same restraint the
/// simulated event settlement uses.
const SHADOW_PROBE_SECS: u64 = 60;
/// How long the cached promotion record is trusted before it is re-read.
const SHADOW_RECORD_TTL_SECS: u64 = 30;
/// How long after its market closed a simulated position waits for a resolution
/// before it is written off unscored.
///
/// A market the venue never settles — voided, or one Gamma simply never flips —
/// would otherwise be probed once a minute forever and hold its market against
/// re-entry for the life of the instance. Written off rather than guessed: a
/// trade with no outcome is not a trade with a bad one, and the promotion
/// evidence must not contain a number nobody observed.
const SHADOW_GIVE_UP_SECS: i64 = 24 * 3600;

/// The promotion record for `version` on `asset`, cached briefly.
///
/// Version-scoped: a retrain starts a fresh record, so a new model can never
/// inherit the evidence an older one earned. That is the point of the scoping
/// and not an incidental detail — without it the first retrain after promotion
/// would hand its successor a real-money license it never tested.
async fn shadow_record_for(asset: &str, version: &str, plan: &crate::vipers::gboost_planb_train::Plan) -> ShadowStats {
    let g = globals(asset);
    {
        let cached = lock(&g.shadow_record);
        if let Some((v, rec, at)) = cached.as_ref() {
            if v == version && at.elapsed().as_secs() < SHADOW_RECORD_TTL_SECS {
                return *rec;
            }
        }
    }
    let Some(pool) = crate::helpers::db::pool_for(asset) else { return ShadowStats::default() };
    let rows = crate::helpers::db::gboost_shadow_returns(&pool, asset, version).await;
    let rec = shadow_stats(&rows_under_rule(&rows, plan));
    *lock(&g.shadow_record) = Some((version.to_string(), rec, Instant::now()));
    rec
}

/// Drop the cached record, so the next read sees a trade that has just closed.
fn invalidate_shadow_record(asset: &str) {
    *lock(&globals(asset).shadow_record) = None;
}

/// Close out any simulated positions whose plan says they are done.
///
/// This is the shadow lane's exit engine. It exists inside the viper rather than
/// as a `ghost_mode` order because the intl patrol computes ONE `ghosting` value
/// per tick from the global switch and honors a per-order `ghost_mode` flag at
/// exactly one site, the resting-exit arm (`patrol_impl.rs`). An Entry signal
/// flagged simulated on a live instance would therefore place a real order —
/// which is the whole reason the lane books its own trades and emits no signal.
async fn sweep_shadow_exits(ctx: &StrategyContext, fee_rate: f64) {
    let asset = &planb_asset(ctx);
    let g = globals(asset);
    {
        let mut swept = lock(&g.shadow_swept);
        if swept.is_some_and(|t| t.elapsed().as_secs() < SHADOW_SWEEP_SECS) { return; }
        *swept = Some(Instant::now());
    }
    let Some(pool) = crate::helpers::db::pool_for(asset) else { return };
    // Every open row for the asset, not just the serving model's. The exit rule
    // reads only the levels stored on the row, so a position a replaced model
    // opened can still be finished properly — and left unswept it would sit with
    // `closed_at` NULL forever, holding its market against re-entry and giving
    // that model a record with a hole in it.
    let open = crate::helpers::db::gboost_shadow_open_trades(&pool, asset).await;
    if open.is_empty() { return; }
    let now = Utc::now().timestamp();

    for t in open {
        let token = crate::venues::core::MarketId::new(&t.token_id);
        // The best bid is what a sale would actually get. A market that has
        // rotated out of the squadron has no book here, which is not an error:
        // the position then waits for its settlement below.
        let bid = crate::vipers::venue_for_token(ctx, &token).and_then(|(market, snap)| {
            let b = if token == market.yes_token { snap.yes_bid } else { snap.no_bid };
            if (Utc::now() - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS { None } else { b.to_f64() }
        });

        // Past its market's close, ask the venue what it resolved to.
        //
        // Spawned rather than awaited here. `evaluate_exit` runs inside the
        // orchestrator's 500ms per-strategy timeout, and a venue call is allowed
        // five seconds; awaiting it inline would drop BOTH this viper's futures
        // for that tick, and if the tick were a decision minute the minute is
        // already marked decided, so it would be consumed with neither a live nor
        // a simulated entry. The rest of this viper fetches the same way
        // (`ensure_minute_data`, `ensure_price_history`) for exactly this reason.
        let resolved = lock(&g.shadow_resolved).get(&t.token_id).copied();
        if resolved.is_none() && now >= t.window_start + 3600 {
            let due = {
                let mut probed = lock(&g.shadow_probed);
                let due = probed.get(&t.condition_id).is_none_or(|at| at.elapsed().as_secs() >= SHADOW_PROBE_SECS);
                if due { probed.insert(t.condition_id.clone(), Instant::now()); }
                probed.retain(|_, at| at.elapsed().as_secs() < 7200);
                due
            };
            if due {
                let (asset_c, cid, token) = (asset.clone(), t.condition_id.clone(), t.token_id.clone());
                tokio::spawn(async move {
                    // Through the venue's installed resolver (`venues::core::resolve_leg`),
                    // so this lane settles the same way on every venue; `cid` is the
                    // market handle Polymarket International's resolver keys on and the
                    // others ignore. Anything but a final price is "not yet".
                    let got = crate::venues::core::resolve_leg(&cid, &crate::venues::core::MarketId::new(&token)).await;
                    if let Some(crate::venues::core::TokenResolution::Resolved(px)) = got {
                        if let Some(px) = px.to_f64() {
                            let mut out = lock(&globals(&asset_c).shadow_resolved);
                            out.insert(token, px);
                            // Bounded: one entry per token that has ever resolved.
                            if out.len() > 512 { out.clear(); }
                        }
                    }
                });
            }
            // Nothing to apply this pass; a later sweep picks the answer up.
            if now >= t.window_start + 3600 + SHADOW_GIVE_UP_SECS {
                if crate::helpers::db::gboost_shadow_abandon(&pool, t.id, "unresolved").await {
                    warn!(
                        "👻 GBoost shadow trade written off unscored [{}] {}: the venue never resolved it \
                         {}h after close, so it counts as no trade rather than as a guess",
                        t.market, t.side, (now - t.window_start - 3600) / 3600,
                    );
                }
                continue;
            }
        }

        // The configured posture, not the one the row was opened under: a row
        // carries its levels but not its posture, and a posture change retrains
        // the model, so rows of the replaced version no longer count toward any
        // record this lane is building.
        let hold = ExitPosture::from_i64(ctx.dynamic_config.gboost_planb_exit_posture) == ExitPosture::Settlement;
        let Some((exit_price, reason)) = shadow_exit(t.entry_price, t.tp_price, t.stop_price, bid, resolved, hold) else {
            continue;
        };
        let ret = shadow_ret(t.entry_price, t.entry_fee, exit_price, reason, fee_rate);
        if !crate::helpers::db::gboost_shadow_close(&pool, t.id, exit_price, reason, ret).await {
            // Another sweep took it, or the write failed. Either way this sweep
            // must not also book a trade row for it.
            continue;
        }
        invalidate_shadow_record(asset);

        // The operator's trade list gets a ghost row, which is how a simulated
        // trade has always been shown. The row the promotion is computed from is
        // the shadow ledger's, not this one.
        let pnl = ret * t.entry_price * t.shares;
        // The fees the plan actually charged this trade, so the row's fee column
        // agrees with its P&L instead of reading zero against a net number.
        let exit_fee = if reason == "stop" {
            crate::vipers::gboost_planb_train::fee_per_share(fee_rate, exit_price)
        } else { 0.0 };
        let fees = (t.entry_fee + exit_fee) * t.shares;
        // Lower-case underlying, the convention every other writer follows and
        // the one the trade log keys its asset badge on.
        let mut scope = crate::state::TradeScope::new(asset, "", Some("crypto".to_string()), Some(asset.to_lowercase()));
        scope.ghost = true;
        crate::helpers::db::record_trade_db(
            &pool, &scope, Decimal::from_f64_retain(fees).unwrap_or_default(),
            STRATEGY_NAME, &t.market, &t.side,
            Decimal::from_f64_retain(t.entry_price).unwrap_or_default(),
            Decimal::from_f64_retain(exit_price).unwrap_or_default(),
            Decimal::from_f64_retain(t.shares).unwrap_or_default(),
            Decimal::from_f64_retain(pnl).unwrap_or_default(),
            &format!("Shadow {reason} — simulated ({})", t.model_version),
            None,
        ).await;
        info!(
            "👻 GBoost shadow {} [{}] {} | entry ${:.3} → ${:.3}, {:+.2}% (model {})",
            reason, t.market, t.side, t.entry_price, exit_price, ret * 100.0, t.model_version,
        );
    }
}

#[derive(Default)]
pub struct GboostPlanBStrategy;

impl GboostPlanBStrategy {
    pub fn new() -> Self { Self }
}

#[async_trait]
impl Strategy for GboostPlanBStrategy {
    async fn evaluate_entry(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        // "Why no trades?" registry feed plus a throttled info line, so a hold
        // is recoverable from the log afterwards. Before 2026-09-21 this path
        // reported only to the registry: a disabled GBoost wrote nothing for
        // three hours across a +2.5% BTC move, and the startup banner's budget
        // line was the only trace of it, read as evidence it was live.
        let idle = |r: &str| {
            crate::helpers::viper_status::report_reason(&ctx.crypto_filter, STRATEGY_NAME, r);
            if crate::vipers::gate_log_permitted(STRATEGY_NAME, &ctx.crypto_filter, r, GATE_LOG_INTERVAL_SECS) {
                info!("🔒 GBoost gate: {}", r);
            }
        };
        if !dc.enable_gboost {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }
        // [E136] The daily drawdown limit is enforced once the lane is known
        // (below, at `drawdown_blocks_entry`): it holds real-money entries only.
        // The shadow lane spends nothing, and stopping it with the halt left
        // holes in the record a promotion is judged on (2026-12-19: production
        // halted from 18:30 ET to midnight).
        if let Some(why) = shape_gate(&ctx.market) {
            idle(&why);
            return Ok(StrategySignal::NoSignal);
        }
        let asset = planb_asset(ctx);
        if !asset.eq_ignore_ascii_case("btc") {
            idle("the plan-B model is trained on BTC hourly markets only");
            return Ok(StrategySignal::NoSignal);
        }
        if dc.gboost_planb_first_minute > dc.gboost_planb_last_minute || dc.gboost_planb_min_ask > dc.gboost_planb_max_ask {
            idle("misconfigured: first decision minute after the last, or min ask above max ask");
            return Ok(StrategySignal::NoSignal);
        }
        let g = globals(&asset);
        // On a venue without public price history the market's own mids are what
        // this instance sees: sampled on every tick the viper runs, whatever gate
        // holds it afterwards, so the series is there when a decision minute comes.
        if !crate::vipers::gboost_planb_train::has_public_history() {
            sample_live_mids(
                g, &market_key(&ctx.market), Utc::now().timestamp(),
                (ctx.snapshot.yes_bid, ctx.snapshot.yes_ask), (ctx.snapshot.no_bid, ctx.snapshot.no_ask),
            );
        }
        // Checked on every tick, so a fresh start has the model loaded by its first decision minute.
        let model = ensure_model(g, &asset);
        let f = |d: Decimal| d.to_f64().unwrap_or(0.0);
        {
            // The card's detail line: which lane, the serving model, and the
            // pipeline's state.
            let due = {
                let mut last = lock(&g.detail_refreshed);
                let due = last.is_none_or(|t| t.elapsed() >= Duration::from_secs(DETAIL_REFRESH_SECS));
                if due { *last = Some(Instant::now()); }
                due
            };
            if due {
                let lane = match model.as_deref() {
                    Some(m) => {
                        let plan_now = crate::vipers::gboost_planb_train::Plan::from_config(dc, plan_fee_rate());
                        let rec = shadow_record_for(&asset, &m.version, &plan_now).await;
                        Some(lane_line(
                            m.trained_venue.as_deref(), m.trained_denomination.as_deref(), m.gate_passed, &rec, dc.gboost_planb_shadow_min_trades.max(0) as usize, f(dc.gboost_planb_shadow_min_win_rate),
                            dc.gboost_planb_trade_size_usdc, dc.gboost_planb_probation_trade_size_usdc,
                        ))
                    }
                    None => None,
                };
                crate::helpers::viper_status::report_detail(&ctx.crypto_filter, STRATEGY_NAME, Some(detail_line(model.as_deref(), &asset, lane)));
            }
        }
        if let Some(m) = &model {
            let plan = crate::vipers::gboost_planb_train::Plan::from_config(dc, f(crate::venues::taker_fee_rate()));
            if let Some(why) = m.plan_mismatch(f(dc.gboost_planb_take_profit_pct), f(dc.gboost_planb_stop_loss_pct), f(dc.gboost_planb_min_ask), f(dc.gboost_planb_max_ask), plan.entry.stamp(), plan.posture_stamp(), TRAINED_FORM) {
                idle(&format!("{why}; waiting for the pipeline to train a model this engine can trade"));
                return Ok(StrategySignal::NoSignal);
            }
        }
        let market = &ctx.market;
        let snap = &ctx.snapshot;
        let Some(close) = market.market_close_time else {
            idle("market has no close time");
            return Ok(StrategySignal::NoSignal);
        };
        let w_end = close.timestamp();
        let w = w_end - 3600;
        let now = Utc::now();
        let now_s = now.timestamp();
        if now_s < w || now_s >= w_end {
            idle("outside the hourly window");
            return Ok(StrategySignal::NoSignal);
        }
        let cid = market_key(market);
        let minute_start = w + (now_s - w) / 60 * 60;

        let k = (now_s - w) / 60;
        let t = minute_start;
        if k < dc.gboost_planb_first_minute || k > dc.gboost_planb_last_minute {
            idle("outside the model's decision minutes");
            return Ok(StrategySignal::NoSignal);
        }
        if now_s + MIN_HOLD_BEFORE_FLATTEN_SECS > rotation_flatten_at(w_end) {
            idle("too close to the market rotation to manage a new position");
            return Ok(StrategySignal::NoSignal);
        }
        if now_s < t + BAR_SETTLE_SECS.max(HISTORY_SETTLE_SECS) || lock(&g.decided).contains(&(cid.clone(), t)) {
            return Ok(StrategySignal::NoSignal);
        }
        if now_s > t + DECISION_STALE_SECS {
            lock(&g.decided).insert((cid.clone(), t));
            idle("decision minute passed before its data arrived");
            return Ok(StrategySignal::NoSignal);
        }
        let Some(model) = model else {
            // The pipeline's status line belongs on the card's detail line
            // (`detail_line`, refreshed above), not in the refusal reason: it
            // carries timestamps and counts, so every change minted a new ledger
            // key that `normalize_reason` printed as `last cycle # #:# ET`
            // (customer ticket, 2026-10-26).
            idle(if crate::vipers::gboost_planb_train::status_line(&asset).is_some() {
                "no model in service; the training pipeline's status is on the detail line"
            } else {
                "no model in service and the training pipeline is not running on this build"
            });
            return Ok(StrategySignal::NoSignal);
        };
        // Both fetches are kicked off in the same tick: serialized, a slow Binance
        // host could spend the whole decision window before the history is asked for.
        let minute_data = ensure_minute_data(g, t, model.needs_funding(), model.needs_derivs());
        // The market's own price, from the same history and the same rule the training
        // rows use ([B46]), never from the order book: the CLOB price history on the
        // venue that publishes one, this instance's own minute samples on a venue
        // that does not, which is also where that venue's training rows come from.
        let history = if crate::vipers::gboost_planb_train::has_public_history() {
            let tokens = [market.yes_token.as_str().to_string(), market.no_token.as_str().to_string()];
            ensure_price_history(g, &cid, tokens, t)
        } else {
            Some(live_history(g, &cid))
        };
        let Some((bars, funding, derivs)) = minute_data else {
            idle(match (model.needs_funding(), model.needs_derivs()) {
                (true, true) => "waiting for Binance bars, the settled funding rate, open interest and taker flow",
                (true, false) => "waiting for Binance bars and the settled funding rate",
                (false, true) => "waiting for Binance bars, open interest and taker flow",
                (false, false) => "waiting for Binance bars",
            });
            return Ok(StrategySignal::NoSignal);
        };
        let Some(hist) = history else {
            idle("waiting for the Polymarket price history");
            return Ok(StrategySignal::NoSignal);
        };
        let at = |side: usize, x: i64| crate::vipers::gboost_planb_train::history_mid_at(&hist[side], x);
        let (mid_now, mid_m1, mid_m5) = ([at(0, t), at(1, t)], [at(0, t - 60), at(1, t - 60)], [at(0, t - 300), at(1, t - 300)]);
        // A book old enough to be another market's is not this decision's price: the
        // removed per-minute recording was the only place the snapshot's age was
        // checked, and the ask below is scored, sized and paid on ([B48] review).
        if (now - snap.timestamp).num_seconds() > MAX_SNAPSHOT_AGE_SECS {
            idle("waiting for a fresh order book");
            return Ok(StrategySignal::NoSignal);
        }
        // ONE ask: what the model is asked about, what the gate judges, what is paid
        // ([B48]). Scoring an earlier ask than the order uses bought 3 to 5 ¢ above the
        // scored price on both 2026-09-19 trades, and the bias has a mechanism: the
        // model's strongest signal is a market lagging Binance, whose ask is rising.
        let ask = [snap.yes_ask.to_f64().unwrap_or(0.0), snap.no_ask.to_f64().unwrap_or(0.0)];
        {
            let mut decided = lock(&g.decided);
            decided.insert((cid.clone(), t));
            decided.retain(|(_, dt)| now_s - dt < 7200);
        }
        let inputs = DecisionInputs {
            w, t, bars: &bars, mid_now, mid_m1, mid_m5, ask, funding,
            strike: market.strike_price.and_then(|k| k.to_f64()).filter(|k| *k > 0.0),
            oi_d5: derivs.oi_d5, oi_d30: derivs.oi_d30, tlsr: derivs.tlsr, tlsr15: derivs.tlsr15,
        };
        let features = match build_features(&inputs) {
            Ok(f) => f,
            Err(gap) => {
                info!("GBoost plan-B [{}] minute {}: no decision, inputs incomplete ({:?})", market.market_name, k, gap);
                idle("inputs incomplete for this minute");
                return Ok(StrategySignal::NoSignal);
            }
        };
        let preds = model.predict(&features);
        let side_margin_knob = f(dc.gboost_planb_side_margin);
        let decisions: Vec<SideDecision> = (0..2)
            .map(|side| refuse_stale_mid(decide_side_for(
                side, side_margin_knob,
                ask[side], preds[side].1, f(crate::venues::taker_fee_rate()), f(dc.gboost_planb_take_profit_pct),
                f(dc.gboost_planb_stop_loss_pct), f(dc.gboost_planb_tp_ceiling), f(dc.gboost_planb_margin),
                f(dc.gboost_planb_min_ask), f(dc.gboost_planb_max_ask),
                ExitPosture::from_i64(dc.gboost_planb_exit_posture) == ExitPosture::Settlement,
            ), ask[side], features[side][MID_COLUMN]))
            .collect();
        let label = ["YES", "NO"];
        // [E120] `need` already carries the side's extra margin; name it so the line
        // explains why one side's bar is higher than the other's.
        let side_note = if side_margin_knob > 0.0 {
            format!(" | side margin +{:.2} on YES", side_margin_knob)
        } else if side_margin_knob < 0.0 {
            format!(" | side margin +{:.2} on NO", -side_margin_knob)
        } else {
            String::new()
        };
        info!(
            "GBoost plan-B [{}] t={} k={} model={} | YES ask={:.3} raw={:.4} p={:.4} need={:.4} ({}) | NO ask={:.3} raw={:.4} p={:.4} need={:.4} ({}){} | features YES={} NO={}",
            market.market_name, t, k, model.version,
            ask[0], preds[0].0, preds[0].1, decisions[0].required, decisions[0].reason,
            ask[1], preds[1].0, preds[1].1, decisions[1].required, decisions[1].reason,
            side_note,
            fmt_features(&features[0]), fmt_features(&features[1]),
        );

        let best = {
            let attempted = lock(&g.attempted);
            (0..2)
                .filter(|&s| decisions[s].qualifies && !attempted.contains(&(cid.clone(), s)))
                .max_by(|&a, &b| (preds[a].1 - decisions[a].required).total_cmp(&(preds[b].1 - decisions[b].required)))
        };
        let Some(side) = best else {
            // Stale-mid keeps precedence: it is the minute's data, and a side the
            // market moved under is not scored at all; the side margin is named
            // next, since an operator who set it will look for it on the card.
            idle(if decisions.iter().any(|d| d.reason == STALE_MID_REASON) {
                STALE_MID_REASON
            } else if decisions.iter().any(|d| d.reason == SIDE_MARGIN_REASON) {
                SIDE_MARGIN_REASON
            } else {
                "no side clears break-even plus margin"
            });
            return Ok(StrategySignal::NoSignal);
        };

        let token_id = if side == 0 { market.yes_token.clone() } else { market.no_token.clone() };
        let ask_dec = if side == 0 { snap.yes_ask } else { snap.no_ask };
        let fee_bps = if side == 0 { market.yes_fee_bps as u16 } else { market.no_fee_bps as u16 };
        let room = {
            let positions = ctx.positions.lock().await;
            let mine = |tok: &crate::venues::core::MarketId| positions.get(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, tok.clone()));
            let held = [mine(&market.yes_token), mine(&market.no_token)];
            if held.iter().any(Option::is_some) {
                // Only a confirmed fill spends the side: a provisional position can still be
                // removed as a phantom, and that entry should stay retryable.
                let mut attempted = lock(&g.attempted);
                for s in (0..2).filter(|&s| held[s].is_some_and(|p| p.fill_effective_at(dc.ghost_mode).is_some())) {
                    attempted.insert((cid.clone(), s));
                }
                idle("position already open on this market");
                return Ok(StrategySignal::NoSignal);
            }
            // A position whose market has closed waits on redemption, not risk.
            let exposure: Decimal = positions.iter()
                .filter(|(key, _)| key.strategy == STRATEGY_NAME && key.squadron == ctx.squadron_id)
                .filter(|(_, p)| p.counts_toward_exposure(now))
                .map(|(_, p)| p.shares * p.avg_entry)
                .sum();
            // A hold deliberately outlives its market, so it leaves the population above
            // the moment the market closes while still holding real shares on chain.
            // Without its own ceiling the next hour would see a full cap and open again,
            // hour after hour, with nothing bounding the total. This counts exactly the
            // population the cap above excludes.
            let held: Decimal = positions.iter()
                .filter(|(key, _)| key.strategy == STRATEGY_NAME && key.squadron == ctx.squadron_id)
                .filter(|(_, p)| !p.counts_toward_exposure(now))
                .map(|(_, p)| p.shares * p.avg_entry)
                .sum();
            if held >= dc.gboost_planb_held_exposure_usdc {
                info!(
                    "GBoost plan-B [{}] not entering: ${:.2} already held awaiting settlement, cap ${:.2}",
                    market.market_name, held, dc.gboost_planb_held_exposure_usdc,
                );
                idle("held exposure cap reached");
                return Ok(StrategySignal::NoSignal);
            }
            dc.gboost_max_exposure_usdc - exposure
        };
        // ── The shadow lane ──────────────────────────────────────────────────
        //
        // Real money needs two things, and this is the only place that decides
        // it: the model cleared the holdout gate when it was trained, and this
        // instance's own out-of-sample record cleared the promotion bar. The
        // gate speaks for the model, the record speaks for the box, and neither
        // alone is evidence that this operator should be buying.
        //
        // Until both hold, the entry is taken simulated and NO signal is emitted.
        // It must be done this way rather than by flagging the order simulated:
        // the intl patrol derives one `ghosting` value per tick from the global
        // switch and consults a per-order flag at exactly one site, so an Entry
        // marked simulated on a live instance would place a real order.
        //
        // Decided before sizing, because the lane sets the stake: a simulated
        // entry is sized at the full Trade Size so the record describes the plan
        // the operator configured, and a live one at the stake the record has
        // earned (`live_stake`).
        let plan_now = crate::vipers::gboost_planb_train::Plan::from_config(dc, plan_fee_rate());
        let record = shadow_record_for(&asset, &model.version, &plan_now).await;
        let min_trades = dc.gboost_planb_shadow_min_trades.max(0) as usize;
        let min_win = f(dc.gboost_planb_shadow_min_win_rate);
        let lane_block = venue_blocks_live(model.trained_venue.as_deref(), crate::venues::ledger_venue())
            .or_else(|| denomination_blocks_live(model.trained_denomination.as_deref(), crate::vipers::gboost_planb_train::expected_kline_denomination()))
            .or_else(|| shadow_blocks_live(model.gate_passed, &record, min_trades, min_win));
        // The only drawdown barrier on this viper's real-money path: keep it
        // above sizing, the promotion announcement and the Entry below.
        if drawdown_blocks_entry(&lane_block, || crate::vipers::drawdown_limit_hit(ctx)) {
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }
        let (stake, tier) = match &lane_block {
            Some(_) => (dc.gboost_planb_trade_size_usdc, "simulated"),
            None => live_stake(&record, dc.gboost_planb_trade_size_usdc, dc.gboost_planb_probation_trade_size_usdc),
        };
        let shares = match entry_shares(stake, room, ask_dec, crate::venues::taker_fee_rate()) {
            Ok(s) => s,
            Err(why) => {
                info!("GBoost plan-B [{}] {} qualifies but is not entered: {why} (room ${:.2})", market.market_name, label[side], room);
                idle(why);
                return Ok(StrategySignal::NoSignal);
            }
        };
        if ctx.available_collateral < shares * ask_dec {
            idle("insufficient collateral");
            return Ok(StrategySignal::NoSignal);
        }
        if let Some(why) = lane_block {
            let Some(pool) = crate::helpers::db::pool_for(&asset) else {
                idle("the shadow lane has no database to record into");
                return Ok(StrategySignal::NoSignal);
            };
            // The live path asks the position map whether this market is already
            // held; the shadow lane is not in that map, so it has to ask its own
            // ledger or it would open a fresh simulated position every minute.
            if crate::helpers::db::gboost_shadow_holds(&pool, &asset, &cid).await {
                idle("a simulated position is already open on this market");
                return Ok(StrategySignal::NoSignal);
            }
            let (tp_price, stop_price) = shadow_levels(
                ask[side], f(dc.gboost_planb_take_profit_pct), f(dc.gboost_planb_stop_loss_pct),
                f(dc.gboost_planb_tp_ceiling),
            );
            let entry_fee = crate::vipers::gboost_planb_train::fee_per_share(
                f(crate::venues::taker_fee_rate()), ask[side],
            );
            let opened = crate::helpers::db::gboost_shadow_open(
                &pool, &asset, &model.version, &cid, token_id.as_str(),
                &market.market_name, label[side], w, ask[side], f(shares),
                tp_price, stop_price, entry_fee, preds[side].1, decisions[side].break_even,
                features[side][MID_COLUMN],
            ).await;
            if opened {
                // Marked attempted exactly as a confirmed live fill is, so the
                // lane takes one entry per side per market and the record counts
                // the same population the live rule would have traded.
                lock(&g.attempted).insert((cid.clone(), side));
                invalidate_shadow_record(&asset);
                let exit_plan = if plan_now.hold {
                    "held to settlement".to_string()
                } else {
                    format!("take-profit ${tp_price:.3}, stop ${stop_price:.3}")
                };
                info!(
                    "👻 GBoost shadow ENTRY [{}] {} at ${:.3} x {:.2} (p={:.4} need={:.4}, model {}) | \
                     {} | not spending real money: {}",
                    market.market_name, label[side], ask[side], shares, preds[side].1,
                    decisions[side].required, model.version, exit_plan, why,
                );
            }
            idle(&format!("trading simulated — {why}"));
            return Ok(StrategySignal::NoSignal);
        }
        // Promoted. Said once per model, because an instance crossing from
        // simulated to real money is the single most consequential thing this
        // viper does and it must be legible in the log afterwards.
        if lock(&g.shadow_announced).insert(model.version.clone()) {
            info!(
                "💰 GBoost is now trading REAL MONEY on model {} at the {tier} stake ${stake:.2}: it cleared the holdout gate, and this \
                 instance's shadow record is {} trades at {:+.2}% per trade, 90% lower bound {:+.2}%, win {:.3}",
                model.version, record.trades, record.mean_ret * 100.0, record.lower_bound * 100.0, record.win,
            );
        }

        // A live side is marked attempted once its position is seen (above, or in the exit
        // pass), not here: an entry the patrol drops (a cooldown, a pending order) or the book
        // kills unfilled stays eligible at the next decision minute.
        info!(
            "GBoost plan-B [{}] ENTRY {} at ${:.3} x {:.2} at the {tier} stake ${stake:.2} (p={:.4} break-even={:.4} need={:.4}, model {})",
            market.market_name, label[side], ask[side], shares, preds[side].1, decisions[side].break_even, decisions[side].required, model.version,
        );
        crate::helpers::metrics::stash_entry_signals_json_for(STRATEGY_NAME, token_id.as_str(), serde_json::json!({
            "viper": "GBoostPlanB",
            "model_version": model.version,
            "side": label[side],
            "t": t,
            "minute": k,
            "ask": ask[side],
            "raw_p": preds[side].0,
            "p": preds[side].1,
            "break_even": decisions[side].break_even,
            "required": decisions[side].required,
            // The posture IN FORCE AT ENTRY, and this position's arm under it.
            //
            // `evaluate_exit` reads the posture fresh every tick, so an operator who
            // moves the knob changes how already-open positions are managed. Stamping
            // it here records what the position was opened under, which is both what
            // the exit study needs to score arms and the only way to detect that drift
            // after the fact (entry posture against the exit reason's posture).
            //
            // It is also the only durable record for a held position: a hold emits no
            // exit signal, so its trade row is written by the generic settlement path,
            // which knows nothing of GBoost or postures and is indistinguishable from
            // a below-minimum dust ride.
            "exit_posture": ExitPosture::from_i64(dc.gboost_planb_exit_posture).label(),
            "settlement_arm": holds_to_settlement(ExitPosture::from_i64(dc.gboost_planb_exit_posture), token_id.as_str()),
            "feature_names": FEATURE_NAMES,
            "features": features[side].iter().map(|x| if x.is_nan() { serde_json::Value::Null } else { serde_json::json!(x) }).collect::<Vec<_>>(),
        }));
        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id,
                price: ask_dec,
                shares,
                fee_bps,
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market_key(market),
                order_type: TimeInForce::Fak,
                post_only: false,
                ghost_mode: dc.ghost_mode,
            },
            pair_params: None,
        })
    }

    async fn evaluate_exit(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let asset = planb_asset(ctx);
        let g = globals(&asset);
        let now_s = Utc::now().timestamp();
        // The shadow lane manages its own positions: they are not in the position
        // map, so nothing below this line would ever see them. Swept before the
        // map is locked, because the sweep awaits a database read and, for a
        // market that has closed, the venue — neither of which should be done
        // while the patrol tick is waiting on the lock.
        // Gated exactly as the entry path is. Without the shape and asset checks
        // `ensure_model` would look for a model on every ETH and SOL squadron and
        // on every market of another window length, and warn every ten minutes
        // that a file the BTC-only pipeline was never going to write is missing.
        if dc.enable_gboost && shape_gate(&ctx.market).is_none() && asset.eq_ignore_ascii_case("btc") {
            sweep_shadow_exits(ctx, plan_fee_rate()).await;
        }
        let positions = ctx.positions.lock().await;
        let mut resting: Vec<StrategySignal> = Vec::new();

        for (key, position) in positions.iter() {
            if key.squadron != ctx.squadron_id || key.strategy != STRATEGY_NAME {
                continue;
            }
            let token_id = &key.market;
            let Some((market, snap)) = crate::vipers::venue_for_token(ctx, token_id) else {
                crate::vipers::note_position_without_venue(STRATEGY_NAME, token_id);
                continue;
            };
            // Only a confirmed fill owns shares that can back a sell.
            if position.fill_effective_at(dc.ghost_mode).is_none() {
                continue;
            }
            let token_is_yes = token_id == &market.yes_token;
            lock(&g.attempted).insert((market_key(market), if token_is_yes { 0 } else { 1 }));
            if position.shares < VENUE_MIN_SHARES {
                // Nothing below the venue minimum can be rested, and a sell that the venue
                // rejects would only loop through fault cooldowns, so the remainder settles.
                if lock(&g.below_minimum_noted).insert(token_id.to_string()) {
                    info!(
                        "GBoost plan-B [{}] holding {:.2} shares to settlement: below the venue's {}-share minimum, no exit order can be placed",
                        market.market_name, position.shares, VENUE_MIN_SHARES,
                    );
                }
                continue;
            }
            let bid = if token_is_yes { snap.yes_bid } else { snap.no_bid };
            let entry = position.avg_entry;
            let params = |price: Decimal, order_type: TimeInForce, post_only: bool| OrderParams {
                token_id: token_id.clone(),
                price,
                shares: position.shares,
                fee_bps: if token_is_yes { market.yes_fee_bps as u16 } else { market.no_fee_bps as u16 },
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market_key(market),
                order_type,
                post_only,
                ghost_mode: dc.ghost_mode,
            };
            // The operator's posture for this position. A held position skips the
            // stop, both take-profits AND the rotation flatten: a flattened hold is
            // neither plan, and the study's hold arm is unflattened, so flattening
            // here would measure something nobody chose. What closes it instead is
            // the settlement path in `tasks::cleanup`, which asks the market what it
            // resolved to and books it at exactly $1.00 or $0.00 against this
            // strategy, idempotently. That path is already load-bearing: the
            // below-minimum branch above rides to settlement the same way.
            let posture = ExitPosture::from_i64(dc.gboost_planb_exit_posture);
            let held = holds_to_settlement(posture, token_id.as_str());
            if held {
                if lock(&g.below_minimum_noted).insert(format!("posture-hold:{token_id}")) {
                    info!(
                        "GBoost plan-B [{}] holding to settlement ({} posture{}): no stop, no take-profit, no rotation flatten",
                        market.market_name, posture.label(),
                        if posture == ExitPosture::Split { ", settlement arm" } else { "" },
                    );
                }
                continue;
            }
            if market.market_close_time.is_some_and(|c| now_s >= rotation_flatten_at(c.timestamp())) && bid > Decimal::ZERO {
                return Ok(StrategySignal::Exit {
                    params: params(bid, TimeInForce::Fak, false),
                    reason: format!("GBoostPlanBRotation: bid=${:.4} entry=${:.4}, flattened before the market rotation ends exit management | posture={}", bid, entry, posture.label()),
                    exit_pair: false,
                });
            }
            match exit_action(entry, bid, dc.gboost_planb_take_profit_pct, dc.gboost_planb_stop_loss_pct, dc.gboost_planb_tp_ceiling, dc.gboost_resting_tp_enabled) {
                ExitAction::Stop => {
                    return Ok(StrategySignal::Exit {
                        params: params(bid, TimeInForce::Fak, false),
                        reason: format!("GBoostPlanBSL: bid=${:.4} stop=${:.4} entry=${:.4} | posture={}", bid, entry * (Decimal::ONE - dc.gboost_planb_stop_loss_pct), entry, posture.label()),
                        exit_pair: false,
                    });
                }
                ExitAction::TakeProfit => {
                    return Ok(StrategySignal::Exit {
                        params: params(bid, TimeInForce::Fak, false),
                        reason: format!("GBoostPlanBTP: bid=${:.4} entry=${:.4} | posture={}", bid, entry, posture.label()),
                        exit_pair: false,
                    });
                }
                ExitAction::Rest(ask) => {
                    let target = take_profit_target(entry, dc.gboost_planb_take_profit_pct, dc.gboost_planb_tp_ceiling);
                    resting.push(StrategySignal::MakerRestingExit {
                        params: params(ask, TimeInForce::Gtc, true),
                        reason: format!(
                            "GBoostPlanBRestingTP: ask=${:.4} entry=${:.4} target={:+.2}%{}",
                            ask, entry, (ask - entry) / entry * dec!(100),
                            if ask > target { " (bid through the target: ask a tick over it)" } else { "" },
                        ),
                    });
                }
                ExitAction::Hold => {}
            }
        }

        // One signal leaves per tick; rotate so every healthy position's ask is placed.
        if !resting.is_empty() {
            static ROTATION: AtomicUsize = AtomicUsize::new(0);
            let i = ROTATION.fetch_add(1, Ordering::Relaxed) % resting.len();
            return Ok(resting.swap_remove(i));
        }
        Ok(StrategySignal::NoSignal)
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { STRATEGY_NAME.to_string() }
    fn venue(&self) -> &'static str { "Hourly" }
    fn max_exposure(&self) -> Decimal { config::GBOOST_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Plan B: resting take-profit, taker stop, settle" }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_drawdown_halt_holds_real_money_and_lets_the_shadow_lane_record() {
        let shadow = Some("the model did not clear the holdout gate".to_string());
        assert!(drawdown_blocks_entry(&None, || true), "a promoted model buys nothing during a halt");
        assert!(!drawdown_blocks_entry(&None, || false));
        // The shadow lane keeps recording, and never asks the guard (no reject line).
        assert!(!drawdown_blocks_entry(&shadow, || panic!("the guard is asked only for real money")));
    }

    /// An unrecognized posture is always the conservative one. The fallback is
    /// one-directional on purpose: a bad write, a hand-edited config row or a
    /// value from a newer build must never put real money on the hold plan by
    /// accident, and 36.3% of held trades lose the whole stake.
    #[test]
    fn the_exit_posture_falls_back_to_gates() {
        assert_eq!(ExitPosture::from_i64(0), ExitPosture::Gates);
        assert_eq!(ExitPosture::from_i64(1), ExitPosture::Settlement);
        assert_eq!(ExitPosture::from_i64(2), ExitPosture::Split);
        for unknown in [-9_i64, -1, 3, 7, 99, i64::MAX, i64::MIN] {
            assert_eq!(ExitPosture::from_i64(unknown), ExitPosture::Gates, "{unknown} must read as gates");
        }
    }

    /// `evaluate_exit` runs every tick, so a split position must reach the same
    /// arm every time. One that changed arms could take a stop and then be held,
    /// or be held past the flatten and then stopped, which is neither arm and
    /// would corrupt the comparison the posture exists to serve.
    #[test]
    fn a_split_position_keeps_its_arm() {
        let token = "99366542591070685238863007489473194324758699764861491299517243361573997343945";
        let first = settlement_arm(token);
        for _ in 0..100 {
            assert_eq!(settlement_arm(token), first, "the arm must not move between ticks");
        }
        // Different tokens are assigned independently, and the split is roughly even
        // across many ids: a coin that always answered the same way would put every
        // position in one arm and measure nothing.
        let arms: Vec<bool> = (0..400).map(|i| settlement_arm(&format!("{i}{}", token))).collect();
        let held = arms.iter().filter(|a| **a).count();
        assert!((120..=280).contains(&held), "expected a roughly even split, got {held} of 400");
    }

    /// The held-exposure cap counts exactly the population the main cap drops.
    ///
    /// `GBOOST_MAX_EXPOSURE_USDC` stops counting a position the moment its market
    /// closes, which was safe while nothing outlived its market. A hold posture
    /// makes that the normal case, so without this cap each hour's entry would see
    /// a full allowance while the previous hour's hold still held real shares, and
    /// holds would stack with nothing bounding the total.
    #[test]
    fn the_held_exposure_cap_counts_what_the_main_cap_drops() {
        let now = chrono::Utc::now();
        let open = |close: Option<chrono::DateTime<chrono::Utc>>| crate::state::Position {
            shares: dec!(5.06), avg_entry: dec!(0.79), opened_at: now,
            close_time: close, market_name: "Bitcoin Up or Down - September 16, 10AM ET".into(),
            pair_token_id: crate::venues::core::MarketId::new("t"), fill_confirmed_at: Some(now),
            paired_leg_token_id: None, entry_fee: Decimal::ZERO,
        };
        // A position whose market is still open is live risk: the main cap sees it,
        // the held cap does not.
        let live = open(Some(now + chrono::Duration::minutes(20)));
        assert!(live.counts_toward_exposure(now), "an open market is live risk");
        // Once the market closes the main cap drops it, which is exactly when the
        // held cap must pick it up. These two predicates must stay complementary:
        // if both ever excluded a position, its capital would be invisible to both.
        let held = open(Some(now - chrono::Duration::minutes(5)));
        assert!(!held.counts_toward_exposure(now), "a closed market leaves the main cap");
        assert!(live.counts_toward_exposure(now) != held.counts_toward_exposure(now),
                "every position must fall under exactly one of the two caps");
        // The gate refuses entry once the held total is at or over the cap, which is
        // what bounds accumulation. At the $4 trade size the $8 default admits two
        // concurrent holds and refuses the third, so a hold posture can trade while
        // the population stays bounded instead of growing hourly.
        let stake = held.shares * held.avg_entry;      // 5.06 x $0.79 = $3.9974
        let cap = dec!(8.0);
        assert!(stake < cap, "one hold must fit, or a hold posture could never trade");
        assert!(stake * dec!(2) < cap, "two holds must fit at the default");
        assert!(stake * dec!(3) >= cap, "three holds must be refused: {stake} each against {cap}");
    }

    /// The gates posture never holds, settlement always holds, and split defers
    /// to the token's own arm.
    #[test]
    fn holds_to_settlement_follows_the_posture() {
        let token = "12345678901234567890";
        assert!(!holds_to_settlement(ExitPosture::Gates, token), "gates never holds");
        assert!(holds_to_settlement(ExitPosture::Settlement, token), "settlement always holds");
        assert_eq!(holds_to_settlement(ExitPosture::Split, token), settlement_arm(token));
        assert_eq!(ExitPosture::Gates.label(), "gates");
        assert_eq!(ExitPosture::Settlement.label(), "settlement");
        assert_eq!(ExitPosture::Split.label(), "split");
    }

    fn opt(v: &serde_json::Value) -> Option<f64> { v.as_f64() }

    /// Eight rows the research harness built from real Phase 1 markets
    /// (`gen_feature_fixtures.py`): the live builder, fed the same bars, mids, asks
    /// and funding, must reproduce every input the model was trained on.
    #[test]
    fn the_builder_reproduces_the_harness_rows() {
        let fx: serde_json::Value = serde_json::from_str(include_str!("testdata/gboost_planb_features.json")).unwrap();
        let names: Vec<&str> = fx["feature_names"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(names, FEATURE_NAMES.to_vec(), "fixture column order must match the model's");
        let fixtures = fx["fixtures"].as_array().unwrap();
        assert!(fixtures.len() >= 6, "expected the committed fixture set");
        for fixture in fixtures {
            let bars: Vec<Bar> = fixture["bars"].as_array().unwrap().iter().map(|b| {
                let b = b.as_array().unwrap();
                Bar { open_s: b[0].as_i64().unwrap(), open: b[1].as_f64().unwrap(), high: b[2].as_f64().unwrap(), low: b[3].as_f64().unwrap(), close: b[4].as_f64().unwrap() }
            }).collect();
            let pair = |k: &str| [opt(&fixture["mids"][k][0]), opt(&fixture["mids"][k][1])];
            let inputs = DecisionInputs {
                strike: None,
                w: fixture["W"].as_i64().unwrap(),
                t: fixture["t"].as_i64().unwrap(),
                bars: &bars,
                mid_now: pair("now"),
                mid_m1: pair("m1"),
                mid_m5: pair("m5"),
                ask: [fixture["ask"][0].as_f64().unwrap(), fixture["ask"][1].as_f64().unwrap()],
                funding: Some(fixture["funding"].as_f64().unwrap()),
                oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
            };
            let got = build_features(&inputs).expect("fixture inputs are complete");
            for side in 0..2 {
                let expected = fixture["expected"][side].as_array().unwrap();
                for (j, name) in FEATURE_NAMES.iter().enumerate() {
                    // The builder leaves the four futures columns missing; the fixture carries
                    // them as the evaluator's zeros, which is what `predict` feeds the model.
                    if (23..=26).contains(&j) {
                        assert!(got[side][j].is_nan(), "t={} side {side} {name}: the builder never computes this", inputs.t);
                        assert_eq!(expected[j].as_f64(), Some(0.0));
                        continue;
                    }
                    match expected[j].as_f64() {
                        None => assert!(got[side][j].is_nan(), "t={} side {side} {name}: expected missing, got {}", inputs.t, got[side][j]),
                        // norm_cdf is a 1.5e-7 approximation of the harness's erf; everything else is exact arithmetic.
                        Some(e) => assert!((got[side][j] - e).abs() < 1e-6, "t={} side {side} {name}: got {} expected {e}", inputs.t, got[side][j]),
                    }
                }
            }
        }
    }

    /// A missing funding input is a missing value, not a zero, so a model that was
    /// trained with funding never sees a fabricated rate; a model that zeroes funding
    /// does not wait for one.
    #[test]
    fn missing_funding_is_missing_until_a_model_zeroes_it() {
        let bars: Vec<Bar> = (0..61).map(|i| Bar { open_s: 3600 + 60 * i, open: 1.0, high: 1.0, low: 1.0, close: 1.0 }).collect();
        let f = build_features(&DecisionInputs {
            strike: None, w: 3600 + 30 * 60, t: 3600 + 61 * 60, bars: &bars, mid_now: [Some(0.5), Some(0.5)], mid_m1: [None; 2], mid_m5: [None; 2], ask: [0.5, 0.5], funding: None, oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
        }).unwrap();
        assert!(f[0][22].is_nan() && f[1][22].is_nan());
        assert!((23..=26).all(|j| f[0][j].is_nan()));
    }

    /// The serving model's defect decides whether it is an incumbent at all, and
    /// which kind: a plan the viper refuses bypasses Auto Adopt, a venue stamp
    /// that strands it does not, and a model stamped for this venue and plan is
    /// a real incumbent.
    #[test]
    fn a_refused_or_stranded_serving_model_is_not_an_incumbent() {
        use crate::vipers::gboost_planb_train::{expected_kline_denomination, incumbent_defect, EntryRule, IncumbentDefect, Plan};
                let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let model = |entry_rule: &str, venue: Option<&str>, denomination: Option<&str>| {
            // A booster is needed only to construct the struct; the smallest fit will do.
            let data = vec![0.0, 1.0, 0.0, 1.0, 1.0, 0.0, 1.0, 0.0];
            let matrix = Matrix::new(&data, 4, 2);
            let mut b = PerpetualBooster::default().set_iteration_limit(Some(1)).set_num_threads(Some(1));
            b.fit(&matrix, &[0.0, 1.0, 0.0, 1.0], None, None).unwrap();
            PlanBModel { booster: b, platt_a: 1.0, platt_b: 0.0, version: "t".into(), trees: 1, zeroed: vec![23, 24, 25, 26], form: TRAINED_FORM, residual_shrink: 1.0, mid_base: None, plan: Some([0.20, 0.11, 0.43, 0.75]), posture: Some(plan.posture_stamp().to_string()), entry_rule: Some(entry_rule.to_string()), trained_by: None, created_at: None, calibrated_through: None, holdout_summary: None, gate_passed: true, trained_venue: venue.map(str::to_string), trained_denomination: denomination.map(str::to_string) }
        };
        let here = crate::venues::ledger_venue();
        let denom = expected_kline_denomination();
        assert_eq!(incumbent_defect(&model("e2", Some(here), Some(denom)), &plan), None, "stamped for this venue and plan: a real incumbent");
        assert_eq!(incumbent_defect(&model("e1", Some(here), Some(denom)), &plan), Some(IncumbentDefect::Refused), "the production e1 case: refused on every tick");
        match incumbent_defect(&model("e2", Some("another-venue"), Some(denom)), &plan) {
            Some(IncumbentDefect::Stranded(why)) => assert!(why.contains("another-venue"), "{why}"),
            other => panic!("another venue's model is stranded, got {other:?}"),
        }
        assert_eq!(incumbent_defect(&model("e1", Some("another-venue"), Some(denom)), &plan), Some(IncumbentDefect::Refused),
                   "a refusal comes first: the viper never scores it, so where it was trained is moot");
    }

    /// The plan a model was labeled for is compared with the configured plan; the first
    /// production model carries it as `label=B_aggr20`.
    #[test]
    fn the_plan_stamp_is_compared_with_the_configured_plan() {
        let json = include_str!("testdata/gboost_planb_features.json"); // any file: the model is built below
        let _ = json;
        // Exercise the comparison on the struct directly; loading is covered by the
        // trainer's stamped-model test.
        let m_with = |plan: Option<[f64; 4]>, entry_rule: Option<String>| {
            // A booster is needed only to construct the struct; the smallest fit will do.
            let data = vec![0.0, 1.0, 0.0, 1.0, 1.0, 0.0, 1.0, 0.0];
            let matrix = Matrix::new(&data, 4, 2);
            let mut b = PerpetualBooster::default().set_iteration_limit(Some(1)).set_num_threads(Some(1));
            b.fit(&matrix, &[0.0, 1.0, 0.0, 1.0], None, None).unwrap();
            PlanBModel { booster: b, platt_a: 1.0, platt_b: 0.0, version: "t".into(), trees: 1, zeroed: vec![23, 24, 25, 26], form: TRAINED_FORM, residual_shrink: 1.0, mid_base: None, plan, posture: Some("gates".to_string()), entry_rule, trained_by: None, created_at: None, calibrated_through: None, holdout_summary: None, gate_passed: true, trained_venue: None, trained_denomination: None }
        };
        let m = |plan: Option<[f64; 4]>| m_with(plan, Some("e2".to_string()));
        assert!(m(Some(REFERENCE_PLAN)).plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_none());
        // The posture is part of the plan: a gates model is refused on a settlement
        // instance, and one from before the stamp existed reads as gates.
        let why = m(Some(REFERENCE_PLAN)).plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "settlement", TRAINED_FORM).expect("a gates model is refused for a settlement posture");
        assert!(why.contains("labeled for the gates exit") && why.contains("posture is settlement"), "{why}");
        assert!(why.contains("gboost_planb_exit_posture"), "the reason names the knob that set the posture: {why}");
        let mut held = m(Some(REFERENCE_PLAN));
        held.posture = Some("settlement".to_string());
        assert!(held.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "settlement", TRAINED_FORM).is_none());
        assert!(held.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_some());
        let mut prestamp = m(Some(REFERENCE_PLAN));
        prestamp.posture = None;
        assert!(prestamp.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_none(), "an unstamped model is gates");
        assert!(prestamp.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "settlement", TRAINED_FORM).is_some());
        assert!(m(Some(REFERENCE_PLAN)).plan_mismatch(0.15, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_some());
        assert!(m(None).plan_mismatch(0.15, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_none(), "an unstamped plan cannot be compared");
        // The entry rule is refused on its own, and a model with no stamp is the old
        // rule, whatever its numbers say ([B47]).
        let why = m(Some(REFERENCE_PLAN)).plan_mismatch(0.20, 0.11, 0.43, 0.75, "e1", "gates", TRAINED_FORM).expect("an e2 model is refused for an e1 plan");
        assert!(why.contains("entry rule"), "{why}");
        let unstamped = m_with(Some(REFERENCE_PLAN), None);
        assert!(unstamped.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "gates", TRAINED_FORM).is_some(), "a model from before the stamp is e1 and must be refused");
        assert!(unstamped.plan_mismatch(0.20, 0.11, 0.43, 0.75, "e1", "gates", TRAINED_FORM).is_none());
        assert!(m(Some(REFERENCE_PLAN)).needs_funding());
        let mut z = m(Some(REFERENCE_PLAN));
        z.zeroed.push(FUNDING_COLUMN);
        assert!(!z.needs_funding());

        // The trainer decides whether to keep the serving model by asking this
        // same question, and it has to pass the same arguments in the same
        // order. When the two disagreed, production kept an e1-labeled model the
        // viper refused on every tick, and GBoost sat idle behind it with no way
        // out: a failing e2 candidate could not displace a model whose stamped
        // holdout read as a pass.
        use crate::vipers::gboost_planb_train::{incumbent_usable, EntryRule, Plan};
        let plan = Plan {
            entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90,
            lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0,
        };
        assert!(incumbent_usable(&m(Some(REFERENCE_PLAN)), &plan),
                "a model stamped for the configured plan is worth keeping");
        assert!(!incumbent_usable(&m_with(Some(REFERENCE_PLAN), Some("e1".to_string())), &plan),
                "the production case: right plan, wrong entry rule, refused on every tick");
        for shifted in [Plan { tp: 0.25, ..plan }, Plan { sl: 0.15, ..plan },
                        Plan { lo: 0.50, ..plan }, Plan { hi: 0.80, ..plan }] {
            assert!(!incumbent_usable(&m(Some(REFERENCE_PLAN)), &shifted),
                    "an operator moving a plan knob makes the stamped model unusable");
        }

        // The form is part of the stamp: a model of the other form is refused, by name.
        let why = m(Some(REFERENCE_PLAN)).plan_mismatch(0.20, 0.11, 0.43, 0.75, "e2", "gates", ModelForm::Logit).expect("a residual model is refused by a logit build");
        assert!(why.contains("the outcome directly from its features") && why.contains(TRAINED_FORM.describe()), "{why}");
        assert_eq!(ModelForm::from_stamp(None), Some(ModelForm::Logit), "an unstamped model is the original form");
        assert_eq!(ModelForm::from_stamp(Some("residual_mid")), Some(ModelForm::ResidualMid));
        assert_eq!(ModelForm::from_stamp(Some("something_else")), None);
        assert_eq!(ModelForm::ResidualMid.stamp(), "residual_mid");
        assert_eq!(ModelForm::from_stamp(Some("residual_base")), Some(ModelForm::ResidualBase));
        assert_eq!(ModelForm::ResidualBase.stamp(), "residual_base");
    }

    /// The debiased base is the side's recalibration of its own mid: `(1, 0)` is
    /// the mid, each side uses its own pair, and a missing mid stays missing.
    #[test]
    fn the_mid_base_recalibrates_each_side_from_its_own_pair() {
        let row = |side: f64, mid: f64| { let mut r = [0.0f64; N_FEATURES]; r[SIDE_COLUMN] = side; r[MID_COLUMN] = mid; r };
        let identity = MidBase { yes: (1.0, 0.0), no: (1.0, 0.0) };
        assert!((identity.apply(&row(0.0, 0.55)) - 0.55).abs() < 1e-12);
        assert!((identity.apply(&row(1.0, 0.45)) - 0.45).abs() < 1e-12);
        // YES shifted down by a negative intercept, NO left at the mid.
        let shifted = MidBase { yes: (1.0, -0.25), no: (1.0, 0.0) };
        assert!(shifted.apply(&row(0.0, 0.55)) < 0.50, "YES is lowered");
        assert!((shifted.apply(&row(1.0, 0.55)) - 0.55).abs() < 1e-12, "NO keeps its mid");
        assert!(shifted.apply(&row(0.0, f64::NAN)).is_nan());
        assert!((residual_base_of(ModelForm::ResidualMid, Some(&shifted), &row(0.0, 0.55)) - 0.55).abs() < 1e-12, "only the base form uses it");
        assert!(residual_base_of(ModelForm::ResidualBase, Some(&shifted), &row(0.0, 0.55)) < 0.50);
    }

    #[test]
    fn missing_history_or_mids_are_reported_not_guessed() {
        let bars: Vec<Bar> = (0..61).map(|i| Bar { open_s: 3600 + 60 * i, open: 1.0, high: 1.0, low: 1.0, close: 1.0 }).collect();
        let base = |bars: &[Bar]| build_features(&DecisionInputs {
            strike: None, w: 7200, t: 3600 + 61 * 60, bars, mid_now: [Some(0.5), Some(0.5)], mid_m1: [None; 2], mid_m5: [None; 2], ask: [0.5, 0.5], funding: Some(0.0), oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
        });
        assert_eq!(base(&bars[1..]).unwrap_err(), FeatureGap::MissingBars);
        let mut with_strike = bars.clone();
        with_strike.retain(|b| b.open_s != 7200);
        assert_eq!(base(&with_strike).unwrap_err(), FeatureGap::MissingBars);
        let ok = build_features(&DecisionInputs {
            strike: None, w: 3600 + 30 * 60, t: 3600 + 61 * 60, bars: &bars, mid_now: [Some(0.5), None], mid_m1: [None; 2], mid_m5: [None; 2], ask: [0.5, 0.5], funding: Some(0.0), oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
        });
        assert_eq!(ok.unwrap_err(), FeatureGap::MissingMid);
    }

    /// The harness's `break_even` at a $0.50 ask, 20% target, 11% stop, 7% fee rate.
    #[test]
    fn break_even_matches_the_harness_formula() {
        let be = break_even(0.50, 0.20, 0.11, 0.07, 0.90);
        assert!((be - 0.521151).abs() < 1e-5, "break-even {be}");
        // The fee is rate × p × (1 − p) per share, a larger share of a cheaper contract, so the bottom
        // of the band needs the higher win rate: about 0.53 at $0.43 against about 0.45 at $0.75.
        // ($0.43 × 1.2 = $0.516 rests at the $0.52 tick, a 20.9% target, which is what the labeler
        // pays; the harness's nominal 20% gave 0.5406.)
        assert!((break_even(0.43, 0.20, 0.11, 0.07, 0.90) - 0.5265).abs() < 1e-3);
        assert!((break_even(0.75, 0.20, 0.11, 0.07, 0.90) - 0.4481).abs() < 1e-3);
    }

    /// Above $0.75 the ceiling caps the target, and the rule must price what the
    /// plan can actually earn there. Until 2026-09-29 it priced the nominal +20%,
    /// a break-even of 0.43 at $0.80 against a true 0.56, and let the shadow lane
    /// buy $0.79 favorites at a 50% win rate with +11% / -14% geometry.
    #[test]
    fn break_even_prices_the_ceiling_capped_target_above_the_knee() {
        let be = |ask| break_even(ask, 0.20, 0.11, 0.07, 0.90);
        // $0.80: target $0.90, +12.5% gross, +11.1% net of the entry fee.
        assert!((be(0.80) - 0.5612).abs() < 1e-3, "{}", be(0.80));
        // $0.85: target $0.90, +5.9% gross, +4.8% net; the loss leg is nearly three times the gain.
        assert!((be(0.85) - 0.7374).abs() < 1e-3, "{}", be(0.85));
        // $0.90: no target above the entry, so no win rate breaks even.
        assert_eq!(be(0.90), 1.0);
        // Monotone through the knee: the rule gets stricter, never looser, as the ask rises past $0.75.
        assert!(be(0.75) < be(0.80) && be(0.80) < be(0.85) && be(0.85) < be(0.88) && be(0.88) < be(0.90));
        // Below the knee the ceiling is inert: the same number with or without it.
        assert_eq!(be(0.60), break_even(0.60, 0.20, 0.11, 0.07, 1.0));
        assert_eq!(effective_target(0.80, 0.20, 0.90), 0.90);
        assert!((effective_target(0.43, 0.20, 0.90) - 0.52).abs() < 1e-9);
    }

    /// [E120] The side entry margin is one more margin on the named side only: no
    /// bonus for the other side, nothing for an unnamed side, and the refusal
    /// reason says when the extra margin alone made the difference.
    #[test]
    fn the_side_entry_margin_raises_one_sides_bar() {
        use super::{decide_side_for, side_margin, SIDE_MARGIN_REASON};
        assert_eq!(side_margin(Some(0), 0.05), 0.05);
        assert_eq!(side_margin(Some(1), 0.05), 0.0);
        assert_eq!(side_margin(Some(0), -0.05), 0.0);
        assert_eq!(side_margin(Some(1), -0.05), 0.05);
        assert_eq!(side_margin(None, 0.05), 0.0);
        assert_eq!(side_margin(Some(0), 0.0), 0.0);
        let d = |side: usize, knob: f64, p: f64| decide_side_for(side, knob, 0.50, p, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, true);
        let be = super::settlement_break_even(0.50, 0.07);
        // Off: both sides need be + 0.05.
        assert!(d(0, 0.0, be + 0.06).qualifies);
        assert!((d(0, 0.0, be + 0.06).required - (be + 0.05)).abs() < 1e-12);
        // +0.05 on YES: YES needs be + 0.10 and says why; NO is untouched.
        let y = d(0, 0.05, be + 0.06);
        assert!(!y.qualifies);
        assert_eq!(y.reason, SIDE_MARGIN_REASON);
        assert!((y.required - (be + 0.10)).abs() < 1e-12, "need carries the side margin: {}", y.required);
        assert!(d(0, 0.05, be + 0.11).qualifies);
        assert!(d(1, 0.05, be + 0.06).qualifies);
        // A p below the plain bar is refused for the plain reason, not the side margin.
        assert_eq!(d(0, 0.05, be + 0.04).reason, "below break-even plus margin");
        // The band and the ceiling still speak first.
        assert_eq!(decide_side_for(0, 0.05, 0.20, 0.99, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, true).reason, "ask outside the trained band");
        // Negative: the NO side carries it.
        let n = d(1, -0.05, be + 0.06);
        assert!(!n.qualifies);
        assert_eq!(n.reason, SIDE_MARGIN_REASON);
        assert!(d(0, -0.05, be + 0.06).qualifies);
    }

    /// The same rule, asked through `decide_side` with the production band, at
    /// the asks the shadow lane actually bought.
    #[test]
    fn a_favorite_the_ceiling_leaves_little_on_needs_the_probability_to_show_it() {
        let d = |ask: f64, p: f64| decide_side(ask, p, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, false);
        // The old rule's requirement at $0.79 was about 0.49; a calibrated 0.55 cleared it.
        // The corrected rule needs about 0.585 there (break-even 0.535 plus the margin).
        assert!(!d(0.79, 0.55).qualifies, "0.55 is below the corrected {:.3}", d(0.79, 0.55).required);
        assert!(d(0.79, 0.62).qualifies);
        assert!(d(0.79, 0.62).required > 0.58 && d(0.79, 0.62).required < 0.59, "{}", d(0.79, 0.62).required);
        assert_eq!(d(0.90, 0.99).reason, "no take-profit above the entry under the ceiling");
        assert!(!d(0.90, 0.99).qualifies);
        assert_eq!(d(0.89, 0.9999).reason, "below break-even plus margin");
    }

    #[test]
    fn calibration_is_identity_at_unit_slope_and_clips() {
        assert!((calibrate(0.3, 1.0, 0.0) - 0.3).abs() < 1e-12);
        assert_eq!(calibrate(0.0, 1.0, 0.0), 1e-4);
        assert_eq!(calibrate(1.0, 1.0, 0.0), 1.0 - 1e-4);
    }

    /// [B108] An ask below the mid the features were built from is a stale mid,
    /// not edge: the production 2026-11-13 07:25:30 minute (ask 0.81, mid 0.885,
    /// p 0.885) qualified on that gap alone and is refused now.
    #[test]
    fn an_ask_below_the_scored_mid_never_qualifies() {
        let d = decide_side(0.81, 0.885, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, true);
        assert!(d.qualifies, "the arithmetic alone clears it: {d:?}");
        let r = refuse_stale_mid(d, 0.81, 0.885);
        assert!(!r.qualifies);
        assert_eq!(r.required, d.required, "the bar is still reported");
        assert!(r.reason.contains("market moved"), "{}", r.reason);
        // An ask at or above the mid is untouched, and a refusal stays a refusal.
        assert_eq!(refuse_stale_mid(d, 0.81, 0.80), d);
        assert_eq!(refuse_stale_mid(d, 0.81, 0.81), d);
        let below = decide_side(0.81, 0.82, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, true);
        assert_eq!(refuse_stale_mid(below, 0.81, 0.885), below);
        // No mid to compare with is not a stale one.
        assert!(!ask_below_scored_mid(0.81, f64::NAN));
        // The NO leg is judged on its own mid: the features' NO row carries the
        // NO mid in MID_COLUMN, which is what the serving call passes.
        let bars: Vec<Bar> = (0..75).map(|i| Bar { open_s: 3600 + 60 * i, open: 100.0, high: 100.0, low: 100.0, close: 100.0 }).collect();
        let f = build_features(&DecisionInputs {
            strike: None, w: 3600 + 30 * 60, t: 3600 + 61 * 60, bars: &bars, mid_now: [Some(0.30), Some(0.72)],
            mid_m1: [None; 2], mid_m5: [None; 2], ask: [0.31, 0.65], funding: Some(0.0), oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
        }).unwrap();
        assert_eq!((f[0][MID_COLUMN], f[1][MID_COLUMN]), (0.30, 0.72));
        assert!(!ask_below_scored_mid(f[0][2], f[0][MID_COLUMN]), "YES ask 0.31 over its 0.30 mid");
        assert!(ask_below_scored_mid(f[1][2], f[1][MID_COLUMN]), "NO ask 0.65 under its 0.72 mid");
    }

    #[test]
    fn a_side_qualifies_only_inside_the_band_and_above_break_even_plus_margin() {
        let d = |ask: f64, p: f64| decide_side(ask, p, 0.07, 0.20, 0.11, 0.90, 0.10, 0.43, 0.75, false);
        let need = break_even(0.50, 0.20, 0.11, 0.07, 0.90) + 0.10;
        assert!(d(0.50, need + 0.001).qualifies);
        assert!(!d(0.50, need - 0.001).qualifies);
        assert_eq!(d(0.42, 0.99).reason, "ask outside the trained band");
        assert_eq!(d(0.76, 0.99).reason, "ask outside the trained band");
        assert_eq!(d(0.0, 0.99).reason, "no usable ask");
    }

    #[test]
    fn exits_stop_take_profit_rest_or_hold() {
        let act = |entry, bid, resting| exit_action(entry, bid, dec!(0.20), dec!(0.11), dec!(0.90), resting);
        // $0.50 entry: stop at $0.445, target $0.60.
        assert_eq!(act(dec!(0.50), dec!(0.44), true), ExitAction::Stop);
        assert_eq!(act(dec!(0.50), dec!(0.445), true), ExitAction::Stop);
        assert_eq!(act(dec!(0.50), dec!(0.61), false), ExitAction::TakeProfit);
        assert_eq!(act(dec!(0.50), dec!(0.52), true), ExitAction::Rest(dec!(0.60)));
        assert_eq!(act(dec!(0.50), dec!(0.52), false), ExitAction::Hold);
        // No bid is not a stop.
        assert_eq!(act(dec!(0.50), dec!(0), false), ExitAction::Hold);
        // A rested position with the bid through the target is not a taker sale.
        assert_eq!(act(dec!(0.50), dec!(0.61), true), ExitAction::Rest(dec!(0.62)));
        assert_eq!(act(dec!(0.50), dec!(0.60), true), ExitAction::Rest(dec!(0.61)));
        // ...and a bid at $0.99 leaves nowhere for a post-only ask to sit.
        assert_eq!(act(dec!(0.80), dec!(0.99), true), ExitAction::Hold);
        // $0.75 entry: 20% would be $0.90, capped at the ceiling.
        assert_eq!(take_profit_target(dec!(0.75), dec!(0.20), dec!(0.90)), dec!(0.90));
        assert_eq!(take_profit_target(dec!(0.43), dec!(0.20), dec!(0.90)), dec!(0.52));
    }

    /// 2026-09-13 08:37:18 ET, real money. NO entered at $0.4899, the $0.59
    /// ask resting, and the book gapped to a $0.60 bid: the ask filled as a
    /// maker and the same tick fired a taker `TakeProfit`, which pulled the
    /// filled ask and sent a sell the venue rejected. With the ask resting the
    /// take-profit must never be a taker sale, at any bid.
    #[test]
    fn the_resting_take_profit_is_never_doubled_by_a_taker_sale() {
        let at = |bid| exit_action(dec!(0.4899), bid, dec!(0.20), dec!(0.11), dec!(0.90), true);
        assert_eq!(take_profit_target(dec!(0.4899), dec!(0.20), dec!(0.90)), dec!(0.59));
        assert_eq!(at(dec!(0.55)), ExitAction::Rest(dec!(0.59)));
        for bid in [dec!(0.59), dec!(0.60), dec!(0.67), dec!(0.90), dec!(0.98)] {
            match at(bid) {
                ExitAction::Rest(ask) => assert!(ask > bid && ask < Decimal::ONE, "bid {bid}: ask {ask}"),
                other => panic!("bid {bid}: {other:?} is a taker exit or a hold, not the resting plan"),
            }
        }
        // The stop still outranks the ask.
        assert_eq!(at(dec!(0.43)), ExitAction::Stop);
    }

    #[test]
    fn entry_size_is_raised_to_the_venue_minimum_and_refused_past_the_cap() {
        // The shipped defaults: $4 per trade inside a $4 cap buys at every ask in the trained band.
        // $0.75: $0.763 a share with the fee, 5.24 shares. $0.43: $0.447 a share, 8.94 shares.
        assert_eq!(entry_shares(dec!(4), dec!(4), dec!(0.75), dec!(0.07)), Ok(dec!(5.24)));
        assert_eq!(entry_shares(dec!(4), dec!(4), dec!(0.43), dec!(0.07)), Ok(dec!(8.94)));
        for cents in 43..=75 {
            assert!(entry_shares(dec!(4), dec!(4), Decimal::new(cents, 2), dec!(0.07)).is_ok(), "ask {cents}");
        }
        // $3 buys 3.93 shares at $0.75: raised to the 5-share minimum, about $3.82 with the fee.
        assert_eq!(entry_shares(dec!(3), dec!(4), dec!(0.75), dec!(0.07)), Ok(dec!(5)));
        assert!(entry_shares(dec!(3), dec!(3.5), dec!(0.75), dec!(0.07)).is_err());
        assert!(entry_shares(dec!(4), dec!(4), dec!(0), dec!(0.07)).is_err());
    }

    #[test]
    fn positions_are_flattened_before_the_engine_rotates_markets() {
        let close = 10_000_000;
        let at = rotation_flatten_at(close);
        assert!(at < close - config::FINAL_EXPIRY_WINDOW_SECS, "the flatten must come before the market switch");
        // The last trained decision minute still leaves room to hold before it.
        let w = close - 3600;
        assert!(w + 45 * 60 + BAR_SETTLE_SECS.max(HISTORY_SETTLE_SECS) + MIN_HOLD_BEFORE_FLATTEN_SECS <= at);
    }

    /// The live mid is the training rule applied to the CLOB history: the last
    /// point at or before the minute, missing when older than the staleness limit.
    #[test]
    fn a_mid_older_than_the_staleness_limit_is_missing() {
        use crate::vipers::gboost_planb_train::history_mid_at;
        let s = [(940, 0.38), (1000, 0.40)];
        assert_eq!(history_mid_at(&s, 1000), Some(0.40));
        assert_eq!(history_mid_at(&s, 1059), Some(0.40), "a point up to a minute old is that minute's mid");
        assert_eq!(history_mid_at(&s, 1000 + 180), Some(0.40));
        assert_eq!(history_mid_at(&s, 1000 + 181), None);
        assert_eq!(history_mid_at(&s, 939), None);
        assert_eq!(history_mid_at(&[], 1000), None);
    }

    /// Live and training parse a `prices-history` response into the same series.
    #[test]
    fn price_history_parses_sorted() {
        let v = serde_json::json!({"history": [{"t": 1060, "p": 0.305}, {"t": 1000, "p": 0.29}, {"t": "x", "p": 0.1}]});
        assert_eq!(crate::vipers::gboost_planb_train::parse_price_history(&v), vec![(1000, 0.29), (1060, 0.305)]);
    }

    #[test]
    fn binance_responses_parse() {
        let k: serde_json::Value = serde_json::from_str(
            r#"[[1789041600000,"77268.09","77300.00","77200.01","77250.50","12.3",1789041659999,"1","2","3","4","0"]]"#,
        ).unwrap();
        assert_eq!(parse_klines(&k).unwrap(), vec![Bar { open_s: 1789041600, open: 77268.09, high: 77300.0, low: 77200.01, close: 77250.50 }]);
        let f: serde_json::Value = serde_json::from_str(
            r#"[{"symbol":"BTCUSDT","fundingTime":1789056000002,"fundingRate":"0.00007199","markPrice":"77218.5"}]"#,
        ).unwrap();
        assert_eq!(parse_funding(&f).unwrap(), (0.00007199, 1789056000));
    }

    /// The engine must score the trained model exactly as the offline exporter does.
    /// Run with `GBOOST_PLANB_TEST_MODEL` (the stamped model file) and
    /// `GBOOST_PLANB_TEST_GOLDEN` (its golden_predictions.json) set.
    #[test]
    #[ignore = "needs the trained model file and its golden predictions"]
    fn the_engine_scores_the_trained_model_exactly_as_the_exporter() {
        let model = load_model(std::path::Path::new(&std::env::var("GBOOST_PLANB_TEST_MODEL").unwrap())).expect("model loads");
        let golden: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(std::env::var("GBOOST_PLANB_TEST_GOLDEN").unwrap()).unwrap()).unwrap();
        let rows: Vec<[f64; N_FEATURES]> = golden["rows"].as_array().unwrap().iter().map(|r| {
            let mut v = [0.0; N_FEATURES];
            for (j, x) in r["features"].as_array().unwrap().iter().enumerate() { v[j] = x.as_f64().unwrap_or(f64::NAN); }
            v
        }).collect();
        let preds = model.predict(&rows);
        for (i, r) in golden["rows"].as_array().unwrap().iter().enumerate() {
            assert_eq!(preds[i].0, r["raw"].as_f64().unwrap(), "row {i}: raw probability must match exactly");
            assert!((preds[i].1 - r["calibrated"].as_f64().unwrap()).abs() < 1e-12, "row {i}: calibrated probability");
        }
        assert!((model.platt_a - golden["platt_a"].as_f64().unwrap()).abs() < 1e-15);
        println!("{} rows matched; model {} with {} trees", rows.len(), model.version, model.trees);
    }
}

#[cfg(test)]
mod deriv_feature_tests {
    use super::{deriv_features_at, DerivFeatures, TLSR_BUCKET_SECS};

    /// 5-minute buckets given as `(minutes before t, value)`, returned oldest first.
    fn series(t: i64, samples: &[(i64, f64)]) -> Vec<(i64, f64)> {
        let mut v: Vec<(i64, f64)> = samples.iter().map(|(m, x)| (t - m * 60, *x)).collect();
        v.sort_by_key(|x| x.0);
        v
    }

    /// The harness's arithmetic, longhand: `oi_d5 = ln(oi_now / oi[io-1])`,
    /// `oi_d30 = ln(oi_now / oi[io-6])`; `tlsr` is the last bucket completed by `t`
    /// (stamped `t - 300` here, not the one stamped `t`), and `tlsr15` is the mean
    /// of that bucket and the two before it.
    #[test]
    fn the_four_columns_match_build_dataset_py() {
        let t = 1_700_000_000;
        let oi = series(t, &[(30, 100.0), (25, 101.0), (20, 102.0), (15, 103.0), (10, 104.0), (5, 105.0), (0, 110.0)]);
        // Buckets stamped t-15, t-10, t-5 are complete by t; the one stamped t is not.
        let tl = series(t, &[(15, 0.90), (10, 1.00), (5, 1.10), (0, 5.00)]);
        let f = deriv_features_at(&oi, &tl, t);
        assert!((f.oi_d5.unwrap() - (110.0f64 / 105.0).ln()).abs() < 1e-12);
        assert!((f.oi_d30.unwrap() - (110.0f64 / 100.0).ln()).abs() < 1e-12);
        assert_eq!(f.tlsr, Some(1.10), "the bucket stamped at t is still open and must not be read");
        assert!((f.tlsr15.unwrap() - (0.90 + 1.00 + 1.10) / 3.0).abs() < 1e-12, "a three-bucket mean, not a difference");
    }

    /// The completed-bucket rule is the 2026-09-12 leak correction: a bucket stamped
    /// inside the last `TLSR_BUCKET_SECS` before `t` is not yet complete, and with
    /// only two completed buckets there is no three-bucket mean.
    #[test]
    fn a_bucket_still_open_at_t_is_not_read() {
        let t = 1_700_000_000;
        let tl = series(t, &[(15, 0.9), (10, 1.0), (4, 7.0), (1, 9.0)]);
        let f = deriv_features_at(&[], &tl, t);
        assert_eq!(f.tlsr, Some(1.0));
        assert_eq!(f.tlsr15, None);
        let tl = series(t, &[(15, 0.9), (10, 1.0), (5, 1.1)]);
        assert_eq!(deriv_features_at(&[], &tl, t + TLSR_BUCKET_SECS - 1).tlsr, Some(1.1));
        assert_eq!(deriv_features_at(&[], &tl, t - 1).tlsr, Some(1.0), "at t-1 the bucket stamped t-5 is not complete");
    }

    /// A series that does not reach yields a missing input, never a zero or the
    /// oldest sample; lookbacks are by bucket, so a gap widens them as in the harness;
    /// only samples at or before `t` count.
    #[test]
    fn missing_history_is_none_and_lookbacks_are_by_bucket() {
        let t = 1_700_000_000;
        assert_eq!(deriv_features_at(&[], &[], t), DerivFeatures::default());
        let oi = series(t, &[(5, 100.0), (0, 110.0)]);
        let f = deriv_features_at(&oi, &[], t);
        assert!(f.oi_d5.is_some() && f.oi_d30.is_none(), "one bucket back exists, six do not");
        let oi = series(t, &[(20, 100.0), (0, 110.0)]);
        assert!((deriv_features_at(&oi, &[], t).oi_d5.unwrap() - (110.0f64 / 100.0).ln()).abs() < 1e-12);
        let oi = series(t, &[(5, 100.0), (0, 110.0), (-5, 999.0)]);
        assert!((deriv_features_at(&oi, &[], t).oi_d5.unwrap() - (110.0f64 / 100.0).ln()).abs() < 1e-12);
    }
}

#[cfg(test)]
mod shadow_promotion_tests {
    use super::{decide_side, lane_line, live_stake, rows_under_rule, settlement_break_even, shadow_blocks_live, shadow_exit, shadow_levels, shadow_ret, shadow_stats, ShadowStats};
    use rust_decimal_macros::dec;

    fn passing() -> ShadowStats {
        ShadowStats { trades: 44, mean_ret: 0.026, lower_bound: 0.004, win: 0.57 }
    }

    /// Both halves must hold: the gate speaks for the model, the record speaks
    /// for this instance. Neither alone licenses spending an operator's money.
    #[test]
    fn a_passing_gate_and_a_passing_record_together_release_real_money() {
        assert!(shadow_blocks_live(true, &passing(), 40, 0.53).is_none());
        assert_eq!(shadow_blocks_live(false, &passing(), 40, 0.53).as_deref(),
            Some("the model has not cleared the holdout gate"));
    }

    /// Each unmet condition names itself, because a card that cannot say which
    /// number is missing leaves an operator unable to tell a viper that is
    /// working from one that is stuck.
    #[test]
    fn every_unmet_condition_names_itself() {
        let cases = [
            (ShadowStats { trades: 12, ..passing() }, "shadow record 12 of 40 trades"),
            (ShadowStats { mean_ret: -0.004, ..passing() }, "shadow mean return -0.40% is not above zero"),
            (ShadowStats { win: 0.48, ..passing() }, "shadow win rate 0.480 is below the 0.53 bar"),
        ];
        for (rec, expected) in cases {
            assert_eq!(shadow_blocks_live(true, &rec, 40, 0.53).as_deref(), Some(expected));
        }
    }

    /// A record that only just clears the bar clears it, and a zero mean does
    /// not: "above zero" is strict. The lower bound no longer blocks promotion
    /// (2026-09-29); it sets the stake instead.
    #[test]
    fn the_bar_is_a_positive_mean_and_zero_is_not_above_zero() {
        let edge = ShadowStats { trades: 40, mean_ret: 0.0001, lower_bound: -0.02, win: 0.53 };
        assert!(shadow_blocks_live(true, &edge, 40, 0.53).is_none(), "a positive mean with an interval touching zero promotes");
        let zero_mean = ShadowStats { mean_ret: 0.0, ..edge };
        assert!(shadow_blocks_live(true, &zero_mean, 40, 0.53).is_some(), "a zero mean is not above zero");
    }

    /// The lower bound decides the stake: probation until the interval clears
    /// zero, the full size after, and never more than the full size.
    #[test]
    fn the_lower_bound_sets_the_stake() {
        let touching = ShadowStats { trades: 40, mean_ret: 0.01, lower_bound: -0.02, win: 0.55 };
        assert_eq!(live_stake(&touching, dec!(4.0), dec!(1.0)), (dec!(1.0), "probation"));
        assert_eq!(live_stake(&ShadowStats { lower_bound: 0.0, ..touching }, dec!(4.0), dec!(1.0)), (dec!(1.0), "probation"));
        assert_eq!(live_stake(&passing(), dec!(4.0), dec!(1.0)), (dec!(4.0), "full"));
        assert_eq!(live_stake(&touching, dec!(4.0), dec!(9.0)), (dec!(4.0), "probation"), "probation never exceeds the full size");
    }

    /// The record is evidence about the rule that would trade, so rows are
    /// re-scored against the configured rule on every read: a row the current
    /// rule would refuse stops counting, a row it would still take keeps
    /// counting, and nothing is deleted.
    #[test]
    fn the_record_counts_only_the_rows_the_configured_rule_would_take() {
        use crate::vipers::gboost_planb_train::{EntryRule, Plan};
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let rows = vec![
            (0, 0.14, 0.50, 0.60, Some(0.0), "YES".into()),      // $0.50 at p 0.60: below the knee, qualifies under both rules
            (3600, -0.15, 0.79, 0.55, Some(0.0), "YES".into()),  // $0.79 at p 0.55: the old rule took it at need 0.49; the corrected rule needs 0.61
            (7200, 0.13, 0.79, 0.65, Some(0.0), "YES".into()),   // $0.79 at p 0.65: qualifies under both
            (10800, -0.16, 0.90, 0.70, Some(0.0), "YES".into()), // $0.90: no target under the ceiling, refused
        ];
        let kept = rows_under_rule(&rows, &plan);
        assert_eq!(kept, vec![(0, 0.14), (7200, 0.13)]);
        // Held, the bar is the ask plus the fee plus the margin: $0.79 at p 0.65 no
        // longer counts, and $0.90 at p 0.70 is refused by the price, not the ceiling.
        let held = Plan { hold: true, ..plan };
        assert_eq!(rows_under_rule(&rows, &held), vec![(0, 0.14)]);
        // A wider margin re-scores the same rows without touching them.
        let strict = Plan { margin: 0.20, ..plan };
        assert_eq!(rows_under_rule(&rows, &strict), vec![]);
        assert_eq!(rows_under_rule(&[], &plan), vec![]);
        // [B108] The same qualifying row is refused when its ask was below the
        // scored mid, and when no mid was stored (a row written before [B108]).
        assert_eq!(rows_under_rule(&[(0, 0.14, 0.50, 0.60, Some(0.56), "YES".into())], &plan), vec![]);
        assert_eq!(rows_under_rule(&[(0, 0.14, 0.50, 0.60, None, "YES".into())], &plan), vec![]);
        assert_eq!(rows_under_rule(&[(0, 0.14, 0.50, 0.60, Some(0.50), "YES".into())], &plan), vec![(0, 0.14)], "an ask equal to the mid is kept");
    }

    /// [E120] The side entry margin re-scores the record like the margin does: a
    /// YES row that cleared the bar by less than the knob stops counting, its NO
    /// twin keeps counting, a negative knob turns that around, and a row whose
    /// stored side this code cannot name carries no extra margin.
    #[test]
    fn the_record_applies_the_side_entry_margin_to_the_named_side() {
        use crate::vipers::gboost_planb_train::{EntryRule, Plan};
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: true, side_margin: 0.0 };
        // Held at $0.50: need = 0.50 + 0.0175 + 0.05 = 0.5675; p 0.60 clears it by 0.0325.
        let yes = (0, 0.96, 0.50, 0.60, Some(0.50), "YES".to_string());
        let no = (0, 0.96, 0.50, 0.60, Some(0.50), "NO".to_string());
        let odd = (0, 0.96, 0.50, 0.60, Some(0.50), "UP".to_string());
        assert_eq!(rows_under_rule(&[yes.clone(), no.clone(), odd.clone()], &plan).len(), 3);
        let yes_margin = Plan { side_margin: 0.05, ..plan };
        assert_eq!(rows_under_rule(&[yes.clone(), no.clone(), odd.clone()], &yes_margin).len(), 2, "the YES row needs 0.6175 now");
        assert_eq!(rows_under_rule(&[yes.clone()], &yes_margin), vec![]);
        assert_eq!(rows_under_rule(&[no.clone()], &yes_margin), vec![(0, 0.96)]);
        let no_margin = Plan { side_margin: -0.05, ..plan };
        assert_eq!(rows_under_rule(&[yes.clone()], &no_margin), vec![(0, 0.96)]);
        assert_eq!(rows_under_rule(&[no], &no_margin), vec![]);
        assert_eq!(rows_under_rule(&[odd], &no_margin), vec![(0, 0.96)], "an unknown label carries no side margin");
        let small = Plan { side_margin: 0.03, ..plan };
        assert_eq!(rows_under_rule(&[yes], &small), vec![(0, 0.96)], "p 0.60 still clears 0.5975");
    }

    /// The plan's exit rule, which the shadow record is only evidence about if
    /// it is the same rule the holdout measured.
    #[test]
    fn a_held_shadow_position_ignores_the_book() {
        let (entry, tp, stop) = (0.60, 0.72, 0.51);
        // Levels the gates plan would act on are not exits under the settlement posture.
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.49), None, true), None, "a bid through the stop is not a stop");
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.80), None, true), None, "a bid through the target is not a take-profit");
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.49), Some(1.0), true), Some((1.0, "settlement")));
        assert_eq!(shadow_exit(entry, tp, stop, None, Some(0.0), true), Some((0.0, "settlement")));
    }

    /// Held to settlement, the decision's bar is the ask plus the entry fee, and an
    /// ask with no take-profit under the ceiling is still a trade: there is no
    /// take-profit to reach.
    #[test]
    fn a_held_decision_needs_the_outcome_probability_not_the_path() {
        let gates = |ask: f64, p: f64| decide_side(ask, p, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, false);
        let held = |ask: f64, p: f64| decide_side(ask, p, 0.07, 0.20, 0.11, 0.90, 0.05, 0.25, 0.90, true);
        assert!((held(0.50, 0.60).break_even - settlement_break_even(0.50, 0.07)).abs() < 1e-12);
        assert!((held(0.50, 0.60).required - (settlement_break_even(0.50, 0.07) + 0.05)).abs() < 1e-12);
        // 0.62 at $0.79 cleared the gates bar; held, it needs about 0.85.
        assert!(gates(0.79, 0.62).qualifies);
        assert!(!held(0.79, 0.62).qualifies, "{}", held(0.79, 0.62).reason);
        assert!(held(0.79, 0.86).qualifies);
        // $0.90 has no target under the $0.90 ceiling, which only matters with a target.
        assert_eq!(gates(0.90, 0.99).reason, "no take-profit above the entry under the ceiling");
        assert!(held(0.90, 0.99).qualifies);
        assert_eq!(held(0.20, 0.99).reason, "ask outside the trained band");
    }

    #[test]
    fn the_shadow_exit_is_the_plans_own_rule() {
        let (entry, tp, stop) = (0.60, 0.72, 0.51);

        // Nothing while the bid sits between the levels and the market is open.
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.65), None, false), None);

        // The stop sells into the book at the bid, not at the level.
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.49), None, false), Some((0.49, "stop")));
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.51), None, false), Some((0.51, "stop")),
                   "at the level is a stop, as the labeler has it");

        // A resting take-profit fills at its own price, not at the bid that
        // reached it: that is what resting means.
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.80), None, false), Some((0.72, "take-profit")));

        // A tick that satisfies both is scored the conservative way. It takes a
        // degenerate plan to overlap the levels (the stop above the target), but
        // the knobs are the operator's and the precedence must be defined.
        assert_eq!(shadow_exit(entry, 0.61, 0.65, Some(0.63), None, false), Some((0.63, "stop")),
                   "the stop is checked first, as the labeler checks it");

        // A take-profit that cannot fill is not an exit.
        assert_eq!(shadow_exit(entry, 1.00, stop, Some(0.99), None, false), None,
                   "a dollar take-profit can never fill");
        assert_eq!(shadow_exit(entry, 0.55, stop, Some(0.99), None, false), None,
                   "a take-profit at or below the entry is not a profit");

        // An empty bid side is published as $0.00, which is the absence of a
        // price and not a price of zero. Booking it would record a total loss
        // the live viper would never take — `exit_action` refuses to stop on a
        // zero bid — and one such row would poison a 40-trade record.
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.0), None, false), None,
                   "a websocket resync must not book a shadow trade as a total loss");
        assert_eq!(shadow_exit(entry, tp, stop, Some(0.0), Some(1.0), false), Some((1.0, "settlement")),
                   "and it must not stop the real resolution from closing the trade");

        // With no book — the market rotated away — only a resolution closes it.
        assert_eq!(shadow_exit(entry, tp, stop, None, None, false), None);
        assert_eq!(shadow_exit(entry, tp, stop, None, Some(1.0), false), Some((1.0, "settlement")));
        assert_eq!(shadow_exit(entry, tp, stop, None, Some(0.0), false), Some((0.0, "settlement")));
    }

    /// Fees land where the plan puts them: on the way in always, on the way out
    /// only when the stop sells into the book.
    #[test]
    fn only_a_stop_pays_an_exit_fee() {
        let fee = 0.07;
        let entry_fee = crate::vipers::gboost_planb_train::fee_per_share(fee, 0.60);
        let tp = shadow_ret(0.60, entry_fee, 0.72, "take-profit", fee);
        let settle = shadow_ret(0.60, entry_fee, 1.0, "settlement", fee);
        let stop = shadow_ret(0.60, entry_fee, 0.51, "stop", fee);

        assert!((tp - (0.72 - 0.60 - entry_fee) / 0.60).abs() < 1e-12, "a resting sale pays no exit fee");
        assert!((settle - (1.0 - 0.60 - entry_fee) / 0.60).abs() < 1e-12, "a redemption sells nothing");
        let stop_fee = crate::vipers::gboost_planb_train::fee_per_share(fee, 0.51);
        assert!(stop_fee > 0.0);
        assert!((stop - (0.51 - 0.60 - entry_fee - stop_fee) / 0.60).abs() < 1e-12);
        assert!(stop < 0.0 && tp > 0.0);
    }

    /// The take-profit is ticked up and capped; the stop is entry-relative.
    #[test]
    fn the_levels_follow_the_plan_knobs() {
        let (tp, sl) = shadow_levels(0.60, 0.20, 0.15, 0.95);
        assert!((tp - 0.72).abs() < 1e-9);
        assert!((sl - 0.51).abs() < 1e-9);
        // The ceiling binds before a dollar.
        let (tp, _) = shadow_levels(0.90, 0.20, 0.15, 0.95);
        assert!((tp - 0.95).abs() < 1e-9, "the tp ceiling caps the target");
    }

    /// The record's interval resamples MARKETS, not rows: two entries on the
    /// same hourly market are one market's worth of evidence, and resampling
    /// rows would report a tighter bound than the evidence supports and promote
    /// the lane early.
    #[test]
    fn the_record_bootstraps_by_market() {
        assert_eq!(shadow_stats(&[]).trades, 0, "no record is not a passing record");

        let flat: Vec<(i64, f64)> = (0..40).map(|i| (i as i64 * 3600, 0.05)).collect();
        let r = shadow_stats(&flat);
        assert_eq!(r.trades, 40);
        assert!((r.mean_ret - 0.05).abs() < 1e-12);
        assert!((r.win - 1.0).abs() < 1e-12);
        assert!(r.lower_bound > 0.0, "40 identical winners have a lower bound above zero");

        // The same 40 returns from ONE market are one market of evidence.
        let same: Vec<(i64, f64)> = (0..40).map(|_| (0i64, 0.05)).collect();
        let one = shadow_stats(&same);
        assert_eq!(one.trades, 40);
        assert!((one.mean_ret - 0.05).abs() < 1e-12);

        let mixed: Vec<(i64, f64)> = (0..40)
            .map(|i| (i as i64 * 3600, if i % 2 == 0 { 0.30 } else { -0.28 }))
            .collect();
        let m = shadow_stats(&mixed);
        assert!((m.win - 0.5).abs() < 1e-12);
        assert!(m.lower_bound < m.mean_ret, "a noisy record's lower bound sits below its mean");
    }

    /// The card answers the operator's only question, with the numbers.
    #[test]
    fn the_card_names_the_lane_and_what_is_missing() {
        // A model stamped for this build's own venue, so the lane is decided by
        // the record on every venue build.
        let here = crate::venues::ledger_venue();
        let thin = ShadowStats { trades: 12, mean_ret: 0.008, lower_bound: -0.021, win: 0.58 };
        let line = lane_line(Some(here), Some(crate::vipers::gboost_planb_train::expected_kline_denomination()), true, &thin, 40, 0.53, dec!(4.0), dec!(1.0));
        assert!(line.starts_with("SHADOW"), "{line}");
        assert!(line.contains("shadow record 12 of 40 trades"), "it must name the missing number: {line}");

        let earned = ShadowStats { trades: 44, mean_ret: 0.026, lower_bound: 0.004, win: 0.57 };
        let line = lane_line(Some(here), Some(crate::vipers::gboost_planb_train::expected_kline_denomination()), true, &earned, 40, 0.53, dec!(4.0), dec!(1.0));
        assert!(line.starts_with("LIVE at the full stake $4.00"), "{line}");
        assert!(line.contains("+2.60%"), "{line}");

        // Promoted on a positive mean alone: live, at the probation stake, and the card says why.
        let probation = ShadowStats { trades: 44, mean_ret: 0.008, lower_bound: -0.012, win: 0.55 };
        let line = lane_line(Some(here), Some(crate::vipers::gboost_planb_train::expected_kline_denomination()), true, &probation, 40, 0.53, dec!(4.0), dec!(1.0));
        assert!(line.starts_with("LIVE at the probation stake $1.00"), "{line}");
        assert!(line.contains("lower bound is not yet above zero"), "{line}");

        // A model that never cleared the gate says so, however good the record.
        let line = lane_line(Some(here), Some(crate::vipers::gboost_planb_train::expected_kline_denomination()), false, &earned, 40, 0.53, dec!(4.0), dec!(1.0));
        assert!(line.starts_with("SHADOW") && line.contains("holdout gate"), "{line}");
    }


    /// The shadow ledger end to end against a real database: open, refuse to
    /// double-open, close, and have the closed trade appear in the record that
    /// decides promotion.
    ///
    /// Written against a real pool rather than mocked because the last time a
    /// DRADIS ledger path was covered only by pure-function tests, the schema
    /// was wrong and the writer silently returned false.
    #[tokio::test]
    async fn the_shadow_ledger_opens_closes_and_feeds_the_record() {
        use crate::helpers::db;
        use sqlx::sqlite::SqlitePoolOptions;
        let p = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        db::init_schema(&p).await.unwrap();
        db::run_migrations(&p).await;

        const V: &str = "engine-btc-20260923T1200Z";
        assert!(!db::gboost_shadow_holds(&p, "btc", "cond-1").await);

        let opened = db::gboost_shadow_open(
            &p, "btc", V, "cond-1", "tok-yes", "Bitcoin Up or Down - September 23, 12PM ET",
            "YES", 1_758_600_000, 0.60, 6.0, 0.72, 0.51, 0.0168, 0.71, 0.55, 0.595,
        ).await;
        assert!(opened, "the shadow ledger must accept an entry, or the lane records nothing");
        assert!(db::gboost_shadow_holds(&p, "btc", "cond-1").await,
                "an open simulated position must be visible, or the lane re-enters every minute");

        let open = db::gboost_shadow_open_trades(&p, "btc").await;
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].side, "YES");
        assert!((open[0].tp_price - 0.72).abs() < 1e-9);
        assert!((open[0].entry_fee - 0.0168).abs() < 1e-9);

        assert_eq!(open[0].model_version, V, "the row carries the model that took it");
        // The RECORD is version-scoped, so a retrain cannot inherit the evidence
        // an older model earned — while the open position itself is still swept
        // and still blocks a second entry on the same market.
        assert!(db::gboost_shadow_returns(&p, "btc", "engine-btc-OTHER").await.is_empty());
        assert!(db::gboost_shadow_holds(&p, "btc", "cond-1").await,
                "a retrain mid-market must not let a new model stack a second position");

        // Nothing counts toward the record until it closes.
        assert!(db::gboost_shadow_returns(&p, "btc", V).await.is_empty());

        let ret = shadow_ret(0.60, 0.0168, 0.72, "take-profit", 0.07);
        assert!(db::gboost_shadow_close(&p, open[0].id, 0.72, "take-profit", ret).await);
        assert!(!db::gboost_shadow_close(&p, open[0].id, 0.72, "take-profit", ret).await,
                "a second sweep must not close the same trade twice");

        assert!(!db::gboost_shadow_holds(&p, "btc", "cond-1").await);
        assert!(db::gboost_shadow_open_trades(&p, "btc").await.is_empty());

        let rows = db::gboost_shadow_returns(&p, "btc", V).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, 1_758_600_000, "the hourly window is carried for the market bootstrap");
        assert!((rows[0].1 - ret).abs() < 1e-12);
        assert!((rows[0].2 - 0.60).abs() < 1e-12, "the ask rides along so the row can be re-scored");
        assert_eq!(rows[0].4, Some(0.595), "and so does the scored mid ([B108])");
        assert_eq!(rows[0].5, "YES", "the stored side rides along so the row can carry the side entry margin ([E120])");

        let rec = shadow_stats(&rows.iter().map(|r| (r.0, r.1)).collect::<Vec<_>>());
        assert_eq!(rec.trades, 1);
        assert!(rec.mean_ret > 0.0);
        // One trade is nowhere near the bar, and the card must say which number.
        let why = shadow_blocks_live(true, &rec, 40, 0.53).expect("one trade cannot release real money");
        assert!(why.contains("1 of 40 trades"), "{why}");
    }


    /// A residual model's raw probability is the mid plus the booster's deviation, so
    /// a booster with nothing to add returns the market price exactly; the clamp keeps
    /// the result inside the interval the calibrator works on.
    #[test]
    fn a_residual_model_adds_its_deviation_to_the_mid() {
        use super::{residual_probability, ModelForm, PlanBModel, MID_COLUMN, N_FEATURES};
        use perpetual::objective::Objective;
        use perpetual::{Matrix, PerpetualBooster};
        // A squared-loss booster fitted to a constant deviation of 0.2 everywhere.
        let data = vec![0.0, 1.0, 0.0, 1.0, 1.0, 0.0, 1.0, 0.0];
        let matrix = Matrix::new(&data, 4, 2);
        let mut b = PerpetualBooster::default().set_objective(Objective::SquaredLoss).set_iteration_limit(Some(1)).set_num_threads(Some(1));
        b.fit(&matrix, &[0.2, 0.2, 0.2, 0.2], None, None).unwrap();
        let model = |b: PerpetualBooster, shrink: f64| PlanBModel { booster: b, platt_a: 1.0, platt_b: 0.0, version: "r".into(), trees: 1, zeroed: vec![23, 24, 25, 26], form: ModelForm::ResidualMid, residual_shrink: shrink, mid_base: None, plan: None, posture: Some("settlement".into()), entry_rule: Some("e2".into()), trained_by: None, created_at: None, calibrated_through: None, holdout_summary: None, gate_passed: false, trained_venue: None, trained_denomination: None };
        let mut row = [0.0f64; N_FEATURES];
        row[MID_COLUMN] = 0.37;
        let (raw, p) = model(b.clone(), 1.0).predict(&[row])[0];
        assert!((raw - 0.57).abs() < 1e-9, "raw {raw} should be the mid plus the deviation");
        assert!((p - 0.57).abs() < 1e-6, "an identity Platt leaves it there: {p}");
        let (raw, _) = model(b.clone(), 0.5).predict(&[row])[0];
        assert!((raw - 0.47).abs() < 1e-9, "the shrink scales the deviation, not the mid: {raw}");
        let (raw, _) = model(b, 0.0).predict(&[row])[0];
        assert!((raw - 0.37).abs() < 1e-9, "a deviation believed at zero returns the price: {raw}");
        assert_eq!(residual_probability(0.98, 0.1), 1.0 - 1e-4);
        assert_eq!(residual_probability(0.02, -0.1), 1e-4);
        assert!((residual_probability(0.40, 0.05) - 0.45).abs() < 1e-12);
    }

    /// A model written before the gate verdict was stamped is judged on the
    /// holdout it did record, not stranded in the shadow lane forever. (Since the
    /// market-skill condition joined the gate, a real pre-stamp file cannot clear
    /// this fallback, because it never measured itself against the price; the
    /// combinations below exercise the rule, not a file that exists.)
    ///
    /// This matters because `shadow_blocks_live` refuses on a failed gate BEFORE
    /// it looks at the record: a model read as failed can never be promoted by
    /// its own evidence, so "absent means failed" would be permanent rather than
    /// cautious, and every model in service anywhere when this shipped predates
    /// the stamp.
    #[test]
    fn an_unstamped_model_is_judged_on_the_holdout_it_recorded() {
        use super::gate_from_stamp;
        let trees = crate::vipers::gboost_planb::STRUCTURAL_MIN_TREES;
        let min_trades = crate::config::GBOOST_PLANB_GATE_MIN_TRADES as usize;

        // A model that recorded a passing holdout passes.
        assert!(gate_from_stamp(trees, Some(0.05), Some(0.02), Some(min_trades), Some(0.03), Some(0.60)));

        // Each gate condition still bites on the recorded numbers.
        assert!(!gate_from_stamp(trees, Some(-0.003), Some(0.02), Some(min_trades), Some(0.03), Some(0.60)),
                "skill at or below the base rate fails");
        assert!(!gate_from_stamp(trees, Some(0.05), Some(0.02), Some(1), Some(0.03), Some(0.60)),
                "one holdout trade is not a holdout");
        assert!(!gate_from_stamp(trees, Some(0.05), Some(0.02), Some(min_trades), Some(-0.39), Some(0.60)),
                "a negative mean return fails");
        assert!(!gate_from_stamp(trees, Some(0.05), Some(0.02), Some(min_trades), Some(0.03), Some(0.10)),
                "a win rate below the bar fails");
        assert!(!gate_from_stamp(1, Some(0.05), Some(0.02), Some(min_trades), Some(0.03), Some(0.60)),
                "the structural tree minimum still applies");

        // A file with no holdout stamp at all has recorded no evidence, so it
        // stays simulated — the right answer for a model nobody can check.
        assert!(!gate_from_stamp(trees, None, None, None, None, None),
                "no recorded evidence must never read as a passing gate");

        // The production shape at the time this shipped: skill -0.0034, one
        // holdout trade, -39.32% mean return. It must not be licensed.
        assert!(!gate_from_stamp(trees, Some(-0.0034), Some(0.02), Some(1), Some(-0.3932), Some(0.0)));

        // Skill over the market is a gate condition of its own: a file that never
        // measured itself against the price, or measured worse than it, is not licensed.
        assert!(!gate_from_stamp(trees, Some(0.05), None, Some(min_trades), Some(0.03), Some(0.60)),
                "no market-skill stamp is no evidence of beating the price");
        assert!(!gate_from_stamp(trees, Some(0.083), Some(-0.006), Some(min_trades), Some(0.03), Some(0.60)),
                "positive skill over the base rate with negative skill over the market fails");
    }

}

#[cfg(test)]
mod venue_neutral_tests {
    use super::{build_features, denomination_blocks_live, shape_gate, venue_blocks_live, Bar, DecisionInputs, TRAINED_VENUE};
    use crate::state::MarketConfig;
    use crate::venues::core::MarketId;

    fn market(window_secs: Option<i64>) -> MarketConfig {
        MarketConfig {
            yes_token: MarketId::new("y"), no_token: MarketId::new("n"), market_name: "m".into(),
            market_close_time: None, strike_price: None, window_secs, is_neg_risk: false,
            condition_id: String::new(), yes_fee_bps: 0, no_fee_bps: 0,
        }
    }

    /// The gate names the market's shape, never the venue: an hourly market passes
    /// wherever it trades, a 15-minute or daily one is refused with its length, and
    /// a market whose venue does not say is refused as unknown, not assumed hourly.
    #[test]
    fn the_shape_gate_reads_the_window_not_the_venue() {
        assert_eq!(shape_gate(&market(Some(3600))), None);
        assert_eq!(shape_gate(&market(Some(900))).as_deref(), Some("the model is trained on one-hour windows; this market's window is 900 s"));
        assert!(shape_gate(&market(Some(86_400))).unwrap().contains("86400 s"));
        assert!(shape_gate(&market(None)).unwrap().contains("unknown"));
    }

    /// A venue that publishes the strike supplies it; the features move with it.
    /// Without one, the strike is the window's opening bar, as an Up or Down market
    /// defines it, and the two agree when the published strike is that open.
    #[test]
    fn a_published_strike_replaces_the_window_open() {
        let bars: Vec<Bar> = (0..61).map(|i| Bar { open_s: 3600 + 60 * i, open: 100.0, high: 101.0, low: 99.0, close: 100.5 }).collect();
        let inputs = |strike: Option<f64>| DecisionInputs {
            strike, w: 3600 + 30 * 60, t: 3600 + 61 * 60, bars: &bars, mid_now: [Some(0.5), Some(0.5)],
            mid_m1: [None; 2], mid_m5: [None; 2], ask: [0.5, 0.5], funding: Some(0.0),
            oi_d5: None, oi_d30: None, tlsr: None, tlsr15: None,
        };
        let from_open = build_features(&inputs(None)).unwrap();
        let same = build_features(&inputs(Some(100.0))).unwrap();
        let higher = build_features(&inputs(Some(120.0))).unwrap();
        // NaN-aware: the funding and derivatives columns are NaN here, and NaN != NaN.
        let same_reading = |a: &[[f64; super::N_FEATURES]; 2], b: &[[f64; super::N_FEATURES]; 2]| a.iter().flatten().zip(b.iter().flatten()).all(|(x, y)| x == y || (x.is_nan() && y.is_nan()));
        assert!(same_reading(&from_open, &same), "a published strike equal to the window open is the same reading");
        assert!(!same_reading(&from_open, &higher), "a strike above the open changes the reading");
    }

    /// The venue stamp is a lane rule, not a refusal: the model on its own venue
    /// may go live, an unstamped model is the trained venue's, and a model from
    /// another venue stays in the shadow lane with both venues named.
    #[test]
    fn another_venues_model_trades_the_shadow_lane_only() {
        assert_eq!(venue_blocks_live(Some(TRAINED_VENUE), TRAINED_VENUE), None);
        assert_eq!(venue_blocks_live(None, TRAINED_VENUE), None);
        let why = venue_blocks_live(Some(TRAINED_VENUE), "kalshi").expect("blocked");
        assert!(why.contains("polymarket-intl") && why.contains("kalshi") && why.contains("shadow lane"), "{why}");
        assert!(venue_blocks_live(None, "kalshi").is_some(), "an unstamped model is the trained venue's, not every venue's");
        // The currency stamp works the same way: unstamped means USDT bars.
        assert_eq!(denomination_blocks_live(Some("usdt"), "usdt"), None);
        assert_eq!(denomination_blocks_live(None, "usdt"), None);
        assert_eq!(denomination_blocks_live(Some("usd"), "usd"), None);
        assert!(denomination_blocks_live(None, "usd").expect("blocked").contains("trained on usdt bars"));
        assert!(denomination_blocks_live(Some("usd"), "usdt").is_some());
    }
}

#[cfg(test)]
mod live_mids_tests {
    use super::*;
    use crate::venues::core::MarketId;

    fn q(bid: &str, ask: &str) -> (Decimal, Decimal) { (bid.parse().unwrap(), ask.parse().unwrap()) }

    /// A venue with no condition id files each market under its YES leg, so two
    /// markets never share a key; Polymarket International keeps the condition id.
    #[test]
    fn markets_without_a_condition_id_are_keyed_by_their_yes_leg() {
        let mut m = MarketConfig {
            yes_token: MarketId::new("KXBTCD-26OCT1721-T81299.99#yes"), no_token: MarketId::new("KXBTCD-26OCT1721-T81299.99#no"),
            market_name: "m".into(), market_close_time: None, strike_price: None, window_secs: Some(3600),
            is_neg_risk: false, condition_id: String::new(), yes_fee_bps: 0, no_fee_bps: 0,
        };
        assert_eq!(market_key(&m), "KXBTCD-26OCT1721-T81299.99#yes");
        m.condition_id = "0xabc".into();
        assert_eq!(market_key(&m), "0xabc");
    }

    /// The live series is sampled by the recorder's rule and read by the training
    /// rows' rule, so a decision at minute t sees what a row built from a recorded
    /// hour would see: the sample taken just after the previous minute boundary.
    #[test]
    fn live_mids_sample_once_a_minute_and_read_like_a_recorded_history() {
        let g = globals("test-live-mids");
        let key = "k#yes";
        sample_live_mids(g, key, 3601, q("0.44", "0.46"), q("0.54", "0.56"));
        sample_live_mids(g, key, 3630, q("0.47", "0.49"), q("0.51", "0.53")); // same minute: the later tick is the sample
        sample_live_mids(g, key, 3661, q("0", "0.49"), q("0.51", "0.53"));    // one-sided: no sample
        sample_live_mids(g, key, 3662, q("0.48", "0.50"), q("0.50", "0.52"));
        let h = live_history(g, key);
        assert_eq!(h[0], vec![(3630, 0.48), (3662, 0.49)]);
        assert_eq!(h[1], vec![(3630, 0.52), (3662, 0.51)]);
        let at = |side: usize, t: i64| crate::vipers::gboost_planb_train::history_mid_at(&h[side], t);
        assert_eq!(at(0, 3720), Some(0.49), "the minute's decision reads the last sample at or before it");
        assert_eq!(at(0, 3660), Some(0.48), "the book an instant before the minute, as a candle closing at it holds");
        assert_eq!(at(1, 3600), None, "nothing before the first sample");
        assert!(live_history(g, "other").iter().all(|s| s.is_empty()));
    }
}

#[cfg(test)]
mod bars_to_usd_tests {
    use super::*;

    fn bar(open_s: i64, px: f64) -> Bar { Bar { open_s, open: px, high: px + 10.0, low: px - 10.0, close: px } }

    /// 2026-10-18 16:48Z: BTC/USDT closed 81,083.53 while USDC/USDT was 1.0013;
    /// the dollar close sits below the $80,999.99 strike that the USDT close
    /// was $83 above. Every price of the bar is divided by the same factor.
    #[test]
    fn bars_are_restated_in_dollars_by_the_same_minute_factor() {
        let bars = vec![bar(1_792_000_080, 81_083.53)];
        let factors = vec![Bar { open_s: 1_792_000_080, open: 1.0013, high: 1.0014, low: 1.0012, close: 1.0013 }];
        let (usd, skipped) = bars_to_usd(&bars, &factors);
        assert_eq!(skipped, 0);
        assert!((usd[0].close - 80_978.26).abs() < 0.01, "{}", usd[0].close);
        assert!(usd[0].close < 80_999.99);
        assert!((usd[0].high - (81_093.53 / 1.0013)).abs() < 0.01);
        assert!((usd[0].low - (81_073.53 / 1.0013)).abs() < 0.01);
        // At par the bars are unchanged.
        let (par, _) = bars_to_usd(&bars, &[bar(1_792_000_080, 1.0)]);
        assert_eq!(par[0].close, 81_083.53);
    }

    /// The factor is the median of the last fifteen factor closes, so one
    /// 1 bp tick in USDC/USDT does not move the converted bar, while a level
    /// that has genuinely shifted for most of the window does.
    #[test]
    fn the_factor_is_a_fifteen_minute_median_that_ignores_one_tick() {
        let mut factors: Vec<Bar> = (0..20).map(|i| bar(i * 60, 1.0013)).collect();
        factors[19].close = 1.0014; // the newest minute ticks up 1 bp
        let (usd, _) = bars_to_usd(&[bar(19 * 60, 81_083.53)], &factors);
        assert!((usd[0].close - 81_083.53 / 1.0013).abs() < 0.01, "one tick is ignored: {}", usd[0].close);
        for b in factors.iter_mut().skip(10) { b.close = 1.0040; } // ten of the fifteen now sit at the new level
        let (usd, _) = bars_to_usd(&[bar(19 * 60, 81_083.53)], &factors);
        assert!((usd[0].close - 81_083.53 / 1.0040).abs() < 0.01, "a sustained shift is followed: {}", usd[0].close);
        // With fewer than fifteen bars available the median is over what there is.
        let (usd, _) = bars_to_usd(&[bar(60, 81_000.0)], &[bar(0, 1.0), bar(60, 1.0)]);
        assert_eq!(usd[0].close, 81_000.0);
    }

    /// A minute with no factor bar of its own takes the nearest earlier one,
    /// within the gap limit; a bar beyond it, or with none before, is left out
    /// and counted, and the bars that do have a factor are still returned.
    #[test]
    fn a_bar_without_a_factor_is_left_out_not_guessed_and_not_fatal() {
        let bars = vec![bar(600, 81_000.0), bar(660, 81_000.0)];
        let factors = vec![bar(600, 1.0), bar(0, 1.0)];
        let (usd, skipped) = bars_to_usd(&bars, &factors);
        assert_eq!((usd.len(), skipped), (2, 0));
        assert_eq!(usd[1].close, 81_000.0, "660 reuses the bar at 600");
        let far = bar(600 + BAR_FACTOR_MAX_GAP_SECS + 60, 81_000.0);
        let (usd, skipped) = bars_to_usd(&[bars[0], far], &factors);
        assert_eq!((usd.len(), skipped), (1, 1), "the far bar is dropped, the near one kept");
        assert_eq!(usd[0].open_s, 600);
        let (usd, skipped) = bars_to_usd(&[bar(0, 81_000.0)], &[bar(60, 1.0)]);
        assert_eq!((usd.len(), skipped), (0, 1), "no factor at or before the bar");
        let (usd, skipped) = bars_to_usd(&bars, &[]);
        assert_eq!((usd.len(), skipped), (0, 2));
    }
}
