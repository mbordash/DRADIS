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

/// FairValue Strategy — analytic binary-option pricing (2026-08-05)
///
/// # Thesis
///
/// A Polymarket up/down market is a cash-or-nothing binary option. Its fair
/// value has a closed form (drift ≈ 0 over intraday horizons):
///
///   P(S_T > K) = Φ( ln(S/K) / (σ·√T) )
///
/// where S = oracle spot, K = strike, σ = realized vol of oracle log-returns
/// (per √second, self-sampled), T = seconds to expiry. Retail flow prices
/// these markets by vibes; this viper prices them by math and buys whichever
/// side trades at a discount to model fair value.
///
/// # Two regimes, one model
///
/// * **Mid-session**: vol-estimate error is material → demand a wide edge
///   (FAIRVALUE_BASE_EDGE, default 8¢ net of fees).
/// * **Endgame ("settlement snipe")**: √T collapses, the model approaches a
///   step function, and Polymarket's fee (rate·p·(1−p)) collapses with it.
///   The edge requirement tapers to FAIRVALUE_MIN_EDGE, naturally producing
///   entries like "ask $0.96 for a side the model prices at 0.999".
///   A pin-risk guard refuses endgame entries when the spot is within
///   FAIRVALUE_PIN_MIN_SIGMA σ-distances of the strike — the coin-flip zone
///   where one loss at $0.97 erases ~30 wins.
///
/// # Exits
///
/// 1. TP at FAIRVALUE_TARGET_PROFIT_PERCENT — except inside the settlement
///    window with the model still ≥ SETTLE_HOLD_MIN_PROB, where holding to
///    settlement pays $1.00 with zero exit fee (strictly dominates a taker TP).
/// 2. SL at FAIRVALUE_STOP_LOSS_PERCENT (min-hold gated, catastrophic bypass).
/// 3. Model reversal: our side's fair probability has decayed by
///    `fairvalue_model_reversal_decay_pct` from where it stood at entry — the
///    thesis is gone, exit without waiting for the SL. The trigger is
///    **entry-relative**, not an absolute floor: this viper's whole job is to
///    buy a side the model prices above its ask, and on a cheap tail that fair
///    value is legitimately low (0.30 against a 0.18 ask). An absolute floor
///    of 0.40 made every such entry exit-eligible the moment it filled, so the
///    position was closed by the 60s min-hold rather than by any change of
///    thesis (observed 2026-08-12: three round trips, all exited at exactly
///    t+60s, the one "winner" saved only by TP firing at t+10s).
/// 4. Endgame bail-out: final BAIL_SECS with fair probability < BAIL_PROB.
///
/// # Settlement-snipe posture (`fairvalue_settle_snipe_hold`)
///
/// Rule 1 is unreachable once entry × (1 + TP) ≥ $1.00 — $0.8333 at the
/// shipped 20% — because no such price exists on a binary contract. Above
/// that line the position's only profit path is settlement, and rule 2 is the
/// wrong instrument: a price that is also a probability touches a 15% stop
/// from $0.92 with probability (1 − 0.92)/(1 − 0.78) ≈ 36% under the market's
/// own pricing, against an 8% chance of actually settling at $0. Observed
/// 2026-09-06: NO at $0.92 stopped at $0.78 for −$0.79 with the model still at
/// 0.846; the market recovered within a minute and settled at $1.00.
///
/// So for those entries the percentage stop stands down and the position is
/// managed on the model's own EV test instead: sell only when the bid, net of
/// the taker fee, is worth at least what the model says settlement is worth.
/// That single rule is both the stop (thesis broken: model below market) and
/// the take-profit (market overpaying versus the model), and its failure mode
/// is cheap — a spurious fire sells at roughly fair value and costs one fee.
/// The catastrophic stop (2× the width) is kept as insurance against a stale
/// or broken model, which the EV test cannot see because it trusts the model;
/// a position with no model reading falls back to the price stop for the same
/// reason a model that cannot price does not get to veto one.
///
/// # Resting take-profit (`fairvalue_resting_tp_enabled`)
///
/// Rule 1 used to cross to the bid with a FAK and pay the taker fee a second
/// time. Across the first five live trades (2026-09-06) direction was a coin
/// flip and the entire net loss was transaction cost. The exit half of that
/// toll can rest: a post-only ask at entry × (1 + TP) is lifted only when the
/// market runs through the price rule 1 would have sold at anyway, so being
/// filled carries none of the adverse selection a resting BID does. Once the
/// fill is confirmed the viper emits [`StrategySignal::MakerRestingExit`] at
/// that price every tick, deferred behind every hard exit so a stop on any
/// position still wins the tick. The patrol owns the order: it places it once,
/// leaves it alone while the price is unchanged, pulls it before any FAK exit
/// needs the shares, and books the lift at the resting price net of the
/// entry fee. Rule 1 is unchanged and still fires if the bid reaches the target
/// while no ask rests (or before a lift has been confirmed on-chain).

use async_trait::async_trait;
use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use chrono::{DateTime, Utc};
use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex as StdMutex, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use crate::orchestrator::{Strategy, StrategyContext};
use crate::state::{StrategySignal, StrategyStatus, OrderParams, MarketConfig, MarketSnapshot, PositionKey};
use crate::config;
use crate::helpers::volatility::{fair_yes_probability, sigma_per_sqrt_sec};
use crate::helpers::price::ceil_to_tick_size;
use crate::venues::core::TimeInForce;

/// All FairValue state outlives the strategy object, which is recreated on
/// every market rotation (`create_all_strategies()` in patrol_impl) and would
/// otherwise wipe the vol sampler mid-warmup every ~25-35 min and reset
/// persistence streaks / exit cooldowns. Same pattern as the Maker baselines.
///
/// State is keyed **per asset**, not per process. The CAG runs a squadron per
/// asset (btc-open, eth-open, …) concurrently, and every one of them evaluates
/// this strategy against its own oracle. A single shared `vol_samples` deque
/// therefore interleaved BTC (~$65,000) and ETH (~$1,918) prices, and each
/// crossover contributed a log-return of ±3.5 to the realized-vol estimate.
/// That inflated σ by roughly three orders of magnitude (observed 8.32e-2/√s
/// against a 5.0e-5 floor), which drove `d` to zero and pinned fair value at
/// exactly 0.500 on every evaluation — turning the model into "buy whichever
/// leg trades below 50¢" and producing systematic negative-edge entries into
/// the cheap tail (observed 2026-08-10). `signal_streak` is a single slot and
/// was likewise clobbered between assets.
struct FairValueGlobals {
    /// Self-sampled oracle price history: (sample time, price). One sample per
    /// FAIRVALUE_VOL_SAMPLE_SECS, pruned past FAIRVALUE_VOL_WINDOW_SECS.
    vol_samples: StdMutex<VecDeque<(Instant, f64)>>,
    /// The hour-of-day σ profile (`helpers::sigma_profile`), rebuilt from the
    /// kline store about once a day on a blocking thread. `None` until the first
    /// build lands; the multiplier falls back to the point-event rule meanwhile.
    sigma_profile: StdMutex<Option<std::sync::Arc<crate::helpers::sigma_profile::SigmaProfile>>>,
    sigma_profile_building: AtomicBool,
    /// Entry-edge persistence streak: (condition_id, is_yes, first_seen, last_seen).
    signal_streak: StdMutex<Option<(String, bool, Instant, Instant)>>,
    /// Per-token post-exit re-entry cooldowns (armed when an Exit is emitted).
    exit_cooldowns: StdMutex<HashMap<String, Instant>>,
    /// Throttle for the periodic fair-vs-market diagnostic log.
    last_diag_log_at: StdMutex<Option<Instant>>,
    /// Throttle for the entry-signal info log (signal can re-fire every tick).
    last_entry_log_at: StdMutex<Option<Instant>>,
    /// Throttle for the OBI veto log. A one-sided book persists for minutes and
    /// the gate re-evaluates on the 50ms patrol tick, so an unthrottled line
    /// emits thousands of identical entries and buries everything else — the
    /// same failure the entry log above already guards against.
    last_obi_veto_log_at: StdMutex<Option<Instant>>,
    /// Stop-loss circuit breaker: SL exits per condition_id this process life.
    sl_counts: StdMutex<HashMap<String, u32>>,
    /// Model fair probability of the bought side at the moment the entry signal
    /// was emitted, keyed by token_id. The model-reversal exit measures decay
    /// against this rather than against an absolute floor. Cleared on exit.
    entry_fair: StdMutex<HashMap<String, f64>>,
    /// Per-market model fair-value history: condition_id → (sample time,
    /// fair_yes), one sample per FAIRVALUE_VOL_SAMPLE_SECS, pruned past
    /// FAIRVALUE_EDGE_NOISE_WINDOW_SECS. Feeds the edge-vs-noise gate.
    ///
    /// Keyed per market rather than held in a single slot because the viper
    /// alternates between the hourly and Window/Daily venues from tick to tick,
    /// and those price two different contracts: a single slot would read every
    /// venue flip as a fair-value jump and report noise that is really just the
    /// switch. Stale keys are pruned once their newest sample ages out.
    fair_history: StdMutex<HashMap<String, VecDeque<(Instant, f64)>>>,
    /// Positions already counted toward `sl_counts`, keyed token_id →
    /// `Position::opened_at`.
    ///
    /// A stop-loss exit is re-emitted on every patrol tick until it actually
    /// fills, and an exit does not always fill first try. Counting on emission
    /// therefore counted evaluation ticks rather than stop-outs: on 2026-08-13
    /// a single catastrophic stop whose FAK missed at $0.33 drove the counter
    /// from 1 to 101 in five seconds — the exact span of
    /// `EXIT_RETRY_COOLDOWN_SECS`, during which dispatch was throttled while
    /// `evaluate_exit` kept firing ~20×/s. `opened_at` distinguishes a genuine
    /// second stop-out on a re-entered token from the same stop-out re-emitted,
    /// so a re-entry still counts while a retry does not.
    sl_counted: StdMutex<HashMap<String, DateTime<Utc>>>,

    /// Positions whose stop-loss veto has been withdrawn, keyed token_id →
    /// `Position::opened_at`.
    ///
    /// Once the model is judged to be retreating, that verdict must STICK for
    /// the life of the position. Without the latch the withdrawal is undone by
    /// its own success: `arm_cooldown` clears the `entry_fair` anchor on every
    /// exit EMISSION, but an emission is not a close — a stop FAK into a
    /// collapsing bid can miss, and the collapsing book is exactly the one this
    /// guard fires on. On the next tick `reversal_baseline` would fall back to
    /// `avg_entry`, which entry rules guarantee is BELOW the true entry fair, so
    /// the withdrawal threshold drops and the veto re-engages on the position
    /// the strategy just decided to dump.
    ///
    /// Replaying incident A with one missed fill: the anchor 0.723 is cleared,
    /// the baseline falls back to the $0.58 entry, the threshold collapses from
    /// 0.687 to 0.551, and fair 0.677 re-arms the veto — restoring the exact
    /// unbounded ride to the catastrophic stop that the guard exists to end.
    ///
    /// Keyed the same way as `sl_counted`: same token AND same open instant is
    /// the same position, so a genuine re-entry starts clean.
    veto_withdrawn: StdMutex<HashMap<String, DateTime<Utc>>>,
    /// Positions whose resting take-profit has been raised to the $0.99
    /// settlement-hold price, keyed token_id -> `Position::opened_at`.
    ///
    /// The hold is decided from fair value against
    /// `FAIRVALUE_SETTLE_HOLD_MIN_PROB`, and near expiry fair value hovers
    /// around that line. Recomputed per tick, the ask price flipped between the
    /// target and $0.99, and every flip was a cancel-and-replace wherever the
    /// reprice deadband is a cent (the aggressive profile): five within 13s on
    /// 2026-09-11 at 01:52 ET, the last of them racing the lift it cancelled.
    /// Once raised, the resting ask stays at $0.99 for the life of the position.
    /// Only the ask PRICE is latched: rule 5 runs after every hard exit has
    /// declined, so it cannot disarm one. Rule 1's taker take-profit keeps
    /// re-deciding each tick, because its hold `continue`s past the reversal,
    /// bail, snipe and stop rules, and latching it would leave a position whose
    /// model collapsed with nothing armed.
    settle_hold_latched: StdMutex<HashMap<String, DateTime<Utc>>>,
    /// Tokens whose position this viper opened on the sports model.
    ///
    /// Latched at entry rather than re-derived from the board, because the
    /// board drops a line six hours after kick-off: a position still open then
    /// would silently revert to the crypto rules — price stop re-armed, no
    /// model veto, and the taker take-profit selling a winner at a $0.99 bid
    /// instead of settling at $1.00. The posture a position was opened under
    /// is a property of the position, not of what the board happens to hold now.
    sports_opened: StdMutex<std::collections::HashSet<String>>,
    /// When each (condition_id, side) book last became — and has since stayed —
    /// clear of `fairvalue_obi_adverse_block`. Feeds the OBI clear dwell.
    obi_clear_since: StdMutex<HashMap<(String, bool), Instant>>,
    /// The stop counterfactual recorder's state: the stop each token's position
    /// was last emitted with (so the fill hook can price the floor the live
    /// rule used), and the open rows the sweep follows. See
    /// [`stop_counterfactual`].
    stop_shadow: StdMutex<stop_counterfactual::State>,
}

/// Record this tick's OBI verdict for one (market, side): a clear book keeps
/// its first-clear instant, a breached one forgets it. Pure so the dwell rule
/// is pinned by tests with explicit clocks.
fn obi_dwell_update(
    since: &mut HashMap<(String, bool), Instant>,
    condition_id: &str,
    want_yes: bool,
    clear: bool,
    now: Instant,
) {
    let key = (condition_id.to_string(), want_yes);
    if clear {
        since.entry(key).or_insert(now);
    } else {
        since.remove(&key);
    }
}

/// Has this (market, side) been continuously clear for at least `dwell_secs`?
/// A dwell of zero restores the instantaneous gate exactly.
fn obi_dwell_satisfied(
    since: &HashMap<(String, bool), Instant>,
    condition_id: &str,
    want_yes: bool,
    now: Instant,
    dwell_secs: u64,
) -> bool {
    if dwell_secs == 0 { return true; }
    since.get(&(condition_id.to_string(), want_yes))
        .is_some_and(|first| now.duration_since(*first).as_secs() >= dwell_secs)
}

/// The market FairValue prices and gates on this tick: the hourly book
/// when preferred and viable, otherwise the Window/Daily maker venue.
///
/// ONE binding for both the pricing and the liquidity veto. The veto used
/// to read `ctx.snapshot` on its own, which is the hourly book whatever
/// this returns — so on the maker venue it measured a market the entry was
/// not buying. Pinned by `the_obi_veto_reads_the_book_the_entry_prices_from`.
fn entry_book<'a>(ctx: &'a StrategyContext, prefer_hourly: bool) -> (&'a MarketConfig, &'a MarketSnapshot) {
    let hourly_viable = ctx.market.strike_price.is_some_and(|s| s > dec!(0))
        && ctx.market.market_close_time
            .is_some_and(|ct| (ct - Utc::now()).num_seconds() >= config::FAIRVALUE_MIN_SECS_TO_EXPIRY);
    match (&ctx.maker_market, &ctx.maker_snapshot) {
        (Some(mk_mkt), Some(mk_snap)) => {
            if prefer_hourly && hourly_viable { (&ctx.market, &ctx.snapshot) } else { (mk_mkt, mk_snap) }
        }
        _ => (&ctx.market, &ctx.snapshot),
    }
}

/// Order-book imbalance on the side being bought, from the given book.
/// No depth at all reads as maximally adverse rather than neutral: an
/// empty book is the case the gate most needs to reject, and a 0/0 ratio
/// would otherwise sail through as 0.0.
fn side_obi_of(snap: &MarketSnapshot, want_yes: bool, whole_book: bool) -> Decimal {
    let (bid_depth, ask_depth) = if want_yes { snap.yes_depths(whole_book) } else { snap.no_depths(whole_book) };
    let total_depth = bid_depth + ask_depth;
    if total_depth > dec!(0) { (bid_depth - ask_depth) / total_depth } else { dec!(-1) }
}

impl FairValueGlobals {
    fn new() -> Self {
        Self {
            vol_samples:      StdMutex::new(VecDeque::new()),
            signal_streak:    StdMutex::new(None),
            exit_cooldowns:   StdMutex::new(HashMap::new()),
            last_diag_log_at: StdMutex::new(None),
            last_entry_log_at: StdMutex::new(None),
            last_obi_veto_log_at: StdMutex::new(None),
            sl_counts:        StdMutex::new(HashMap::new()),
            entry_fair:       StdMutex::new(HashMap::new()),
            fair_history:     StdMutex::new(HashMap::new()),
            sl_counted:       StdMutex::new(HashMap::new()),
            veto_withdrawn:   StdMutex::new(HashMap::new()),
            sigma_profile:    StdMutex::new(None),
            sigma_profile_building: AtomicBool::new(false),
            settle_hold_latched: StdMutex::new(HashMap::new()),
            sports_opened: StdMutex::new(std::collections::HashSet::new()),
            obi_clear_since:  StdMutex::new(HashMap::new()),
            stop_shadow:      StdMutex::new(stop_counterfactual::State::default()),
        }
    }
}

/// Per-asset state, created on first sight of an asset and never dropped.
/// Leaked deliberately so callers keep the `&'static` borrow the old global
/// gave them — there are at most a handful of assets per process.
// The event-time parser and the weekday event enumerator live in
// `helpers::time` since Momentum's release blackout started sharing them.
pub(crate) use crate::helpers::time::{parse_event_times_et, weekday_events_between};

/// Whether a scheduled weekday event falls inside `(now, close]`.
///
/// Strictly after `now`; an event at or before `now` is handled by
/// [`post_event_multiplier`] instead. Inclusive of `close`, because a market
/// that settles at the event still carries its risk.
pub(crate) fn event_in_horizon(now: DateTime<Utc>, close: DateTime<Utc>, events: &[(u32, u32)]) -> bool {
    !weekday_events_between(now, close, events).is_empty()
}

/// The σ multiplier still owed after an event, while the trailing window
/// catches up with it.
///
/// FairValue's σ is measured over a trailing window. At the event none of
/// that window has seen it; a window later all of it has. If a fraction `f`
/// of the window is post-event and the event runs at `m` times the prior
/// volatility, the trailing estimate reads `sqrt(1 - f + f*m^2)` (in units of
/// the prior σ) while what lies ahead is about `m`. The multiplier that closes
/// the gap is therefore `m / sqrt(1 - f + f*m^2)`: the full `m` at the event,
/// falling smoothly to 1 as the window fills.
///
/// This is not a refinement. Half the real 9AM entries came after 09:30
/// (09:30 to 09:35), and they carried $2.83 of the hour's $3.58 loss. Treating
/// the open as finished the moment it passed would have left most of the loss
/// in place, because at 09:33 the trailing hour is still 95% pre-open.
#[cfg(test)] // the entry path inlines this curve; the tests check them against each other
pub(crate) fn post_event_multiplier(m: f64, secs_since_event: f64, window_secs: f64) -> f64 {
    post_event_multiplier_toward(m, m, secs_since_event, window_secs)
}

/// [`post_event_multiplier`] when what lies ahead is not the event's own `m`.
///
/// The trailing estimate still reads `sqrt(1 - f + f*m_event^2)` of the prior
/// σ, because that is what the window has seen; but on a horizon much longer
/// than the elevated regime what lies ahead is the horizon-weighted
/// `m_ahead` (see [`horizon_weighted_multiplier`]), so the multiplier that
/// closes the gap is `m_ahead / sqrt(1 - f + f*m_event^2)`. Floored at 1: once
/// the window is mostly post-event the honest ratio dips below 1 for a long
/// horizon, and this multiplier only ever removes edge, never adds it.
///
/// `window_secs` is the span the estimate was MEASURED over, not necessarily
/// the configured window: after a restart the sampler is younger than the
/// window, and most of what it holds is post-event. A restart at 09:25 read
/// at 09:40 holds 15 minutes, 10 of them after the open; treating that as a
/// 60-minute window one sixth post-open priced the open twice (x1.37 on an
/// estimate that already ran x1.35), where the 15-minute truth is x1.11.
pub(crate) fn post_event_multiplier_toward(m_event: f64, m_ahead: f64, secs_since_event: f64, window_secs: f64) -> f64 {
    if !(m_event > 1.0) || !(window_secs > 0.0) {
        return 1.0;
    }
    let f = (secs_since_event / window_secs).clamp(0.0, 1.0);
    (m_ahead / (1.0 - f + f * m_event * m_event).sqrt()).max(1.0)
}

/// The point multiplier spread over a horizon longer than the regime it
/// describes.
///
/// `m` is the volatility ratio DURING an event's elevated regime, which the
/// post-event rule treats as lasting about one vol window (`elevated_secs`).
/// On a horizon no longer than that the whole horizon runs elevated and the
/// answer is `m`, unchanged: every hourly market is left exactly as it was.
/// On a longer horizon only the fraction `elevated_secs / horizon_secs` of the
/// variance runs elevated, so the σ ratio over the horizon is
/// `sqrt(1 + (m^2 - 1) * min(1, E/T))`: a daily market with ten hours left and
/// the 09:30 open inside them carries x1.06 for `m` = 1.5, not x1.5. Only
/// matters if daily entries are re-enabled; the σ profile applies to hourly
/// horizons alone and dailies keep this point rule.
pub(crate) fn horizon_weighted_multiplier(m: f64, elevated_secs: f64, horizon_secs: f64) -> f64 {
    if !(m > 1.0) {
        return 1.0;
    }
    if !(elevated_secs > 0.0) || horizon_secs <= elevated_secs {
        return m;
    }
    (1.0 + (m * m - 1.0) * (elevated_secs / horizon_secs)).sqrt()
}

/// The most recent scheduled event in `(now - lookback, now]`, if any.
pub(crate) fn last_event_within(now: DateTime<Utc>, lookback_secs: i64, events: &[(u32, u32)]) -> Option<DateTime<Utc>> {
    weekday_events_between(now - chrono::Duration::seconds(lookback_secs), now, events)
        .into_iter()
        .max()
}

fn globals(asset: &str) -> &'static FairValueGlobals {
    static G: OnceLock<StdMutex<HashMap<String, &'static FairValueGlobals>>> = OnceLock::new();
    let map = G.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut guard = match map.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    *guard
        .entry(asset.to_ascii_uppercase())
        .or_insert_with(|| Box::leak(Box::new(FairValueGlobals::new())))
}

/// Edge value for a leg that cannot be priced (no ask, or an ask outside
/// `(0, 1)` — an empty or crossed book).
///
/// Deliberately **not** `Decimal::MIN`. `rust_decimal` renders into a fixed
/// 32-char `ArrayString`, and `Decimal::MIN` is 29 digits at scale 0, so the
/// diagnostic log's `{:+.3}` needs 1 sign + 29 digits + 1 point + 3 padding
/// zeros = 34 chars and panics with `CapacityError` inside `to_str_internal`.
/// That took the whole process down the first time a Kalshi leg quoted no ask
/// (2026-08-10). Any value below −1 sorts under every real edge, since a real
/// edge is a probability minus a price and cannot leave [−1, 1].
const NO_EDGE: Decimal = dec!(-100);

pub struct FairValueStrategyImpl;

impl Default for FairValueStrategyImpl {
    fn default() -> Self {
        Self::new()
    }
}


/// One side's edge against the bookmaker consensus, or why it does not qualify.
///
/// The line-quality rules live here rather than inline because they are the
/// board's own caveats turned into code: a line is a snapshot taken on a
/// schedule, not a feed, so a consumer judges staleness itself; a consensus
/// across two books is one book's opinion plus a de-vig artifact, since books
/// quoting identical odds de-vig differently when their overrounds differ; and
/// a line stays on the board for hours after kick-off, so "has a line" does not
/// mean "is a pre-game market".

pub(crate) struct SportsEdgeRules {
    pub min_edge: Decimal,
    /// Favorite floor. The pre-registered hypothesis is favorite-side only.
    pub min_consensus: Decimal,
    pub max_dispersion: Decimal,
    pub max_age_secs: i64,
    pub min_books: i64,
}

pub(crate) fn sports_side_edge(
    l: &crate::raptors::sports_ledger::SportsLine,
    ask: Decimal,
    r: &SportsEdgeRules,
    now: chrono::DateTime<Utc>,
) -> std::result::Result<(Decimal, Decimal), &'static str> {
    if l.secs_to_start(now) <= 0 { return Err("game already started"); }
    if l.age_secs(now) > r.max_age_secs { return Err("line too old"); }
    if l.num_books < r.min_books { return Err("too few books behind the consensus"); }
    if ask <= dec!(0) || ask >= dec!(1) { return Err("no usable ask"); }
    let fair = Decimal::from_f64_retain(l.consensus)
        .map(|d| d.round_dp(6)).ok_or("consensus not representable")?;
    // Favorite floor before the edge, because a longshot's "edge" is the de-vig
    // artifact the pre-registration declares as its negative control: consensus
    // sits above the venue mid in 98% of rows under $0.10 and 2% above $0.90.
    if fair < r.min_consensus { return Err("longshot side (below the favorite floor)"); }
    match l.dispersion.and_then(|d| Decimal::from_f64_retain(d).map(|x| x.round_dp(6))) {
        Some(d) if d > r.max_dispersion => return Err("books disagree (dispersion above max)"),
        _ => {}
    }
    let edge = fair - ask;
    if edge < r.min_edge { return Err("edge below required"); }
    Ok((edge, fair))
}

impl FairValueStrategyImpl {
    pub fn new() -> Self {
        Self
    }

    /// σ floor for a given forecast horizon.
    ///
    /// `full` is the full-strength floor, the `fairvalue_min_sigma_per_sqrt_sec`
    /// knob. Zero-strength (absolute backstop only) at or below `horizon_secs`,
    /// ramping linearly to the full floor at twice that. Rationale in
    /// `config::FAIRVALUE_SIGMA_FLOOR_HORIZON_SECS`: inside the measurement
    /// window the realized-vol estimate is in-sample and should be trusted;
    /// beyond it, forecast error compounds and the floor earns its keep.
    fn sigma_floor(full: f64, horizon_secs: i64, secs_left: i64) -> f64 {
        let abs = config::FAIRVALUE_ABSOLUTE_MIN_SIGMA_PER_SQRT_SEC;
        // The knob is operator-editable and PATCH does no range check, so a zero
        // or negative value still leaves the degenerate-input backstop in place.
        let full = full.max(abs);
        if horizon_secs <= 0 {
            // Knob disabled — restore the unconditional floor.
            return full;
        }
        let ramp = ((secs_left - horizon_secs) as f64 / horizon_secs as f64).clamp(0.0, 1.0);
        abs + (full - abs) * ramp
    }

    /// Each side's fair value, priced against volatility error on that side's
    /// own terms: `(fair_yes, fair_no)`, each the LOWER of the side's value at
    /// the realized σ and at the floored σ.
    ///
    /// The floor exists because realized σ can understate what is coming, and
    /// for the favorite it does the conservative thing: a larger σ pulls the
    /// favorite's value down toward 0.5. For the longshot the same σ pushes its
    /// value UP toward 0.5, so on a quiet hour a flat `max(realized, floor)`
    /// manufactures edge on cheap contracts. Real money, both times: 2026-09-10
    /// 5PM ET, YES at $0.20 priced 0.280 at the 5.0e-5 floor against 0.113 at
    /// the realized 2.41e-5 (−$1.45); 2026-09-12 4PM ET, NO at $0.21 priced
    /// 0.300 at the 3.5e-5 floor against 0.136 at the realized 1.67e-5
    /// (−$1.61). Lowering the floor between the two only moved the failure to
    /// a quieter hour.
    ///
    /// Taking the lower value per side leaves the favorite exactly as it was
    /// and prices the longshot at the vol actually measured. That also keeps
    /// the floor's time taper from moving a longshot: on 2026-09-12 the taper
    /// alone took that NO from 0.300 to 0.260 in two minutes with spot
    /// unchanged, which withdrew the stop veto. The realized σ keeps the
    /// absolute backstop.
    #[cfg(test)] // exercised by the tests against the inlined entry-side math
    fn conservative_side_fairs(
        spot: f64,
        strike: f64,
        sigma_realized: f64,
        floor: f64,
        secs_left: f64,
    ) -> Option<(f64, f64)> {
        Self::conservative_side_fairs_ev(spot, strike, sigma_realized, floor, secs_left, 1.0)
    }

    /// `conservative_side_fairs` (now test-only), also priced
    /// against a scheduled volatility event inside the horizon.
    ///
    /// `event_mult` above 1.0 adds a third σ, the floored σ scaled up, and keeps
    /// the lower value per side exactly as the floor does. That is the point:
    /// a larger σ pulls the favorite toward 0.5 and pushes the longshot away
    /// from it, so applying it flat would manufacture longshot edge at the very
    /// hour the market is hardest to read. Taking the minimum means the event
    /// can only lower a side's fair value, so it can only remove an entry.
    ///
    /// 2026-10-06 9AM ET, real money: NO bought at $0.73 on fair 0.846 at
    /// σ 4.38e-5; the hour then realized 8.15e-5, at which fair was 0.708,
    /// below the ask. All ten real 9AM entries had negative edge at the σ the
    /// hour actually produced. `event_mult` of 1.0 is today's pricing exactly.
    fn conservative_side_fairs_ev(
        spot: f64,
        strike: f64,
        sigma_realized: f64,
        floor: f64,
        secs_left: f64,
        event_mult: f64,
    ) -> Option<(f64, f64)> {
        let raw = sigma_realized.max(config::FAIRVALUE_ABSOLUTE_MIN_SIGMA_PER_SQRT_SEC);
        let floored = sigma_realized.max(floor);
        let yes_raw = fair_yes_probability(spot, strike, raw, secs_left)?;
        let yes_floored = fair_yes_probability(spot, strike, floored, secs_left)?;
        let mut fair_yes = yes_raw.min(yes_floored);
        let mut fair_no = (1.0 - yes_raw).min(1.0 - yes_floored);
        if event_mult > 1.0 {
            let yes_event = fair_yes_probability(spot, strike, floored * event_mult, secs_left)?;
            fair_yes = fair_yes.min(yes_event);
            fair_no = fair_no.min(1.0 - yes_event);
        }
        Some((fair_yes, fair_no))
    }

    /// The σ multiplier for a position that closes at `close`, from the knobs.
    ///
    /// 1.0 unless a configured event falls inside `(now, close]`. Values at or
    /// below 1.0 disable it: the knob exists to inflate σ ahead of an event the
    /// trailing window cannot see, never to deflate it.
    fn event_sigma_mult(asset: &str, dc: &crate::helpers::dynamic_config::DynamicConfig, now: DateTime<Utc>, close: Option<DateTime<Utc>>) -> f64 {
        Self::event_sigma_mult_with_span(asset, dc, now, close, Self::sampler_span_secs(asset))
    }

    /// How much history the vol sampler actually holds, first to last sample,
    /// or `None` with fewer than two samples. The post-event rule divides by
    /// this rather than the configured window, because it is the span the σ
    /// estimate was measured over. In steady state that is within two sample
    /// intervals of the window (pruning runs on the front only as samples age
    /// past it), so a long-running instance moves by about a thousandth; the
    /// restart case is where it matters. Measured to the last sample, not to
    /// now: a frozen oracle leaves `f` slightly overstated, and `sampler_sigma`
    /// already refuses a stale sampler for the Markets page reading.
    fn sampler_span_secs(asset: &str) -> Option<f64> {
        let samples = match globals(asset).vol_samples.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        match (samples.front(), samples.back()) {
            (Some((f, _)), Some((b, _))) if b > f => Some(b.duration_since(*f).as_secs_f64()),
            _ => None,
        }
    }

    /// [`event_sigma_mult`](Self::event_sigma_mult) with the sampler span
    /// passed in, so the restart case can be pinned in a test without a
    /// sampler. `None` (no sampler yet) falls back to the configured window,
    /// which is also what a sampler that has run a full window reports.
    fn event_sigma_mult_with_span(asset: &str, dc: &crate::helpers::dynamic_config::DynamicConfig, now: DateTime<Utc>, close: Option<DateTime<Utc>>, sampler_span_secs: Option<f64>) -> f64 {
        let Some(close) = close else { return 1.0 };
        // The hour-of-day profile, where it has a trustworthy cell, on an hourly
        // horizon. Its cells are forward-over-remaining-HOUR ratios, which is
        // the right quantity only for a market that closes at the top of the
        // hour; a daily market keeps the point-event rule below. Clamped at 1.0:
        // a calm-hour cell below 1 would RAISE a favorite's fair value, which is
        // admitting trades on a model reading and a separate decision from this
        // one. The clamp keeps the invariant that this multiplier only removes.
        if dc.fairvalue_sigma_profile_enabled {
            let horizon = (close - now).num_seconds();
            if horizon > 0 && horizon <= 3660 {
                if let Some(profile) = Self::sigma_profile(asset) {
                    if let Some(f) = profile.factor(now, dc.fairvalue_sigma_profile_min_cell_n.max(1) as usize) {
                        return f.max(1.0);
                    }
                }
            }
        }
        let mult = dc.fairvalue_event_sigma_multiplier.to_f64().unwrap_or(1.0);
        if !(mult > 1.0) {
            return 1.0;
        }
        let events = parse_event_times_et(&dc.fairvalue_event_times_et);
        // The regime the point multiplier describes lasts about one vol window;
        // on a longer horizon (a daily market) only that fraction of the
        // variance runs elevated. Hourly horizons get `mult` unchanged.
        let window = config::FAIRVALUE_VOL_WINDOW_SECS as f64;
        let ahead = horizon_weighted_multiplier(mult, window, (close - now).num_seconds() as f64);
        if event_in_horizon(now, close, &events) {
            return ahead;
        }
        // The event has passed but the trailing estimate has not caught up.
        // Divide by the span the estimate was measured over: a sampler younger
        // than the window (after a restart) is mostly post-event already, and
        // the full-window formula would price the event a second time.
        let span = sampler_span_secs.filter(|s| *s > 0.0).map_or(window, |s| s.min(window));
        match last_event_within(now, window as i64, &events) {
            Some(at) => post_event_multiplier_toward(mult, ahead, (now - at).num_seconds() as f64, span),
            None => 1.0,
        }
    }

    /// The cached hour-of-day σ profile for an asset, if one has been built.
    fn sigma_profile(asset: &str) -> Option<std::sync::Arc<crate::helpers::sigma_profile::SigmaProfile>> {
        globals(asset).sigma_profile.lock().ok()?.clone()
    }

    /// Rebuild the profile when it is missing or a day old, off the tick.
    ///
    /// Reads the GBoost pipeline's kline store for the asset
    /// (`logs/gboost_planb/<asset>/klines`), fits on a blocking thread, and
    /// swaps the result in. An asset with no store (anything but BTC today)
    /// builds an empty profile, whose `factor` is always `None`, so the
    /// multiplier falls back to the point-event rule exactly as before. Called
    /// once per entry evaluation; the common path is one lock and one compare.
    fn ensure_sigma_profile(asset: &str, dc: &crate::helpers::dynamic_config::DynamicConfig) {
        const REFRESH_SECS: i64 = 24 * 3600;
        if !dc.fairvalue_sigma_profile_enabled {
            return;
        }
        let g = globals(asset);
        let fresh = g.sigma_profile.lock().ok()
            .and_then(|p| p.as_ref().map(|p| (Utc::now() - p.built_at).num_seconds() < REFRESH_SECS))
            .unwrap_or(false);
        if fresh || g.sigma_profile_building.swap(true, Ordering::AcqRel) {
            return;
        }
        // Tests and tools may evaluate outside a runtime; do nothing rather than panic.
        if tokio::runtime::Handle::try_current().is_err() {
            g.sigma_profile_building.store(false, Ordering::Release);
            return;
        }
        let asset_owned = asset.to_string();
        let lookback = dc.fairvalue_sigma_profile_lookback_days.max(1);
        tokio::task::spawn_blocking(move || {
            let dir = crate::vipers::gboost_planb_train::DataDir::new(&asset_owned);
            let closes = crate::vipers::gboost_planb_train::read_kline_closes(&dir);
            let profile = crate::helpers::sigma_profile::SigmaProfile::build(&closes, Utc::now(), lookback);
            let show = |h: u32, mb: u32| profile.cell(h, mb).map_or("-".to_string(), |c| format!("{:.2}", c.factor));
            tracing::info!(
                " FairValue σ profile [{}]: {} cells from {} one-minute closes | 8:00 ET x{} | 9:00 x{} | 9:30 x{} | 16:00 x{} | 20:00 x{}",
                asset_owned, profile.len(), profile.bars, show(8, 0), show(9, 0), show(9, 30), show(16, 0), show(20, 0),
            );
            let g = globals(&asset_owned);
            if let Ok(mut slot) = g.sigma_profile.lock() {
                *slot = Some(std::sync::Arc::new(profile));
            }
            g.sigma_profile_building.store(false, Ordering::Release);
        });
    }

    #[cfg(test)]
    pub(crate) fn set_sigma_profile_for_test(asset: &str, profile: crate::helpers::sigma_profile::SigmaProfile) {
        if let Ok(mut slot) = globals(asset).sigma_profile.lock() {
            *slot = Some(std::sync::Arc::new(profile));
        }
    }

    /// Edge of buying a side at `ask` against the side's fair value, net of
    /// the round trip's taker fees. `NO_EDGE` when there is no usable ask.
    fn side_edge(fair: Decimal, ask: Decimal) -> Decimal {
        if ask > dec!(0) && ask < dec!(1) {
            fair - ask - Self::fee_frac(ask) - Self::fee_frac(fair)
        } else {
            NO_EDGE
        }
    }

    /// Feed the vol sampler and return the **raw** σ per √second, or None
    /// during warmup / frozen oracle.
    ///
    /// Unfloored on purpose: the sampler is fed before the venue (and therefore
    /// the forecast horizon) is known, and the floor is horizon-dependent.
    /// Callers apply [`sigma_floor`](Self::sigma_floor) once `secs_left` is in
    /// hand.
    fn update_and_read_sigma(&self, asset: &str, oracle_price: f64) -> Option<f64> {
        let mut samples = match globals(asset).vol_samples.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let now = Instant::now();
        let due = samples
            .back()
            .map_or(true, |(t, _)| now.duration_since(*t).as_secs() >= config::FAIRVALUE_VOL_SAMPLE_SECS);
        if due && oracle_price > 0.0 {
            samples.push_back((now, oracle_price));
        }
        while let Some((t, _)) = samples.front() {
            if now.duration_since(*t).as_secs() > config::FAIRVALUE_VOL_WINDOW_SECS {
                samples.pop_front();
            } else {
                break;
            }
        }
        let span_secs = match (samples.front(), samples.back()) {
            (Some((f, _)), Some((b, _))) => b.duration_since(*f).as_secs_f64(),
            _ => return None,
        };
        let prices: Vec<f64> = samples.iter().map(|(_, p)| *p).collect();
        sigma_per_sqrt_sec(&prices, span_secs, config::FAIRVALUE_MIN_VOL_SAMPLES)
    }

    /// Feed the per-market fair-value history and return the model's own
    /// short-horizon noise: the standard deviation of successive Δfair, rescaled
    /// from the sample cadence to `FAIRVALUE_EDGE_NOISE_HORIZON_SECS` by √t.
    ///
    /// This is the yardstick the claimed edge has to beat. Edge is a difference
    /// between the model's fair value and the book; if the model's own output
    /// wanders further than that difference over the horizon the position is
    /// held, the difference carries no information and the entry is a coin flip
    /// paying two taker fees. Measured in prod on 2026-08-13/14: 24% of ~2min
    /// ticks moved the fair value more than the entire 0.08 base edge.
    ///
    /// `None` during warmup — deliberately blocking rather than permissive, see
    /// `FAIRVALUE_EDGE_NOISE_MIN_SAMPLES`.
    fn update_and_read_fair_noise(&self, asset: &str, condition_id: &str, fair_yes: f64) -> Option<f64> {
        let mut hist = match globals(asset).fair_history.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let now = Instant::now();
        let window = config::FAIRVALUE_EDGE_NOISE_WINDOW_SECS;

        let samples = hist.entry(condition_id.to_string()).or_default();
        let due = samples
            .back()
            .map_or(true, |(t, _)| now.duration_since(*t).as_secs() >= config::FAIRVALUE_VOL_SAMPLE_SECS);
        if due {
            samples.push_back((now, fair_yes));
        }
        while let Some((t, _)) = samples.front() {
            if now.duration_since(*t).as_secs() > window {
                samples.pop_front();
            } else {
                break;
            }
        }

        let series: Vec<f64> = samples.iter().map(|(_, f)| *f).collect();

        // Drop markets that have rotated out, so the map does not grow for the
        // life of the process. Done here rather than on a timer because this is
        // the only place the map is held.
        hist.retain(|_, v| v.back().is_some_and(|(t, _)| now.duration_since(*t).as_secs() <= window));

        Self::fair_noise_from(&series, config::FAIRVALUE_EDGE_NOISE_MIN_SAMPLES)
    }

    /// Statistics half of [`update_and_read_fair_noise`], split out because the
    /// sampler half is cadence-gated on `Instant` and cannot be driven from a
    /// test without sleeping through a real 15s window per sample.
    fn fair_noise_from(series: &[f64], min_samples: usize) -> Option<f64> {
        if series.len() < min_samples.max(3) {
            return None;
        }
        let diffs: Vec<f64> = series.windows(2).map(|w| w[1] - w[0]).collect();
        if diffs.len() < 2 {
            return None;
        }
        let mean = diffs.iter().sum::<f64>() / diffs.len() as f64;
        let var = diffs.iter().map(|d| (d - mean).powi(2)).sum::<f64>() / diffs.len() as f64;
        // √t rescale from one sample interval to the reference horizon.
        let scale =
            (config::FAIRVALUE_EDGE_NOISE_HORIZON_SECS as f64 / config::FAIRVALUE_VOL_SAMPLE_SECS as f64).sqrt();
        Some(var.sqrt() * scale)
    }

    /// Whether the late-window rule admits an entry with `secs_left` to the
    /// close. `window_secs` of 0 (or less) means no restriction; otherwise the
    /// entry must fall strictly inside the window, the replay's `T < 900`.
    ///
    /// Why a window at all: the E80 replays over Sep 14 to Oct 8 2026 (600
    /// hourly markets, tape fills) found the balanced profile's net came
    /// entirely from entries inside the last 15 minutes (+$7.51 on 5) while
    /// its earlier entries lost (−$2.97 on 16), and the same split held for
    /// the aggressive profile in every period. The trailing one-hour realized
    /// σ describes the remaining horizon only when little of the hour is left;
    /// earlier in the hour it is a forecast the market prices better than the
    /// model does. Exits are not gated; a position opened late is managed by
    /// the same rules as before.
    pub fn entry_window_open(window_secs: i64, secs_left: i64) -> bool {
        window_secs <= 0 || secs_left < window_secs
    }

    /// Time-scaled edge requirement: linear taper MIN_EDGE→BASE_EDGE inside the
    /// taper horizon, then √(T/taper) growth beyond it (capped) — the further
    /// out settlement is, the less the 1-hour realized-vol window can be
    /// trusted, so mid-session entries on daily markets need a much larger
    /// discount than endgame entries.
    fn required_edge(dc: &crate::helpers::dynamic_config::DynamicConfig, secs_left: i64) -> Decimal {
        let base = dc.fairvalue_base_edge;
        let min = dc.fairvalue_min_edge;
        if secs_left >= config::FAIRVALUE_EDGE_TAPER_SECS {
            let scale = (secs_left as f64 / config::FAIRVALUE_EDGE_TAPER_SECS as f64).sqrt();
            let scaled = base * Decimal::from_f64_retain(scale).map(|d| d.round_dp(10)).unwrap_or(dec!(1));
            return scaled.min(config::FAIRVALUE_EDGE_HORIZON_CAP).max(base);
        }
        let frac = Decimal::from(secs_left.max(0)) / Decimal::from(config::FAIRVALUE_EDGE_TAPER_SECS);
        min + (base - min) * frac
    }

    /// The venue's taker fee fraction at price p: rate · p · (1−p).
    ///
    /// Reads the same rate the venue books P&L with (`venues::taker_fee_rate`:
    /// the live `intl_taker_fee_rate` or `us_taker_fee_rate` knob, 0.07 on
    /// Kalshi). It used to read a separate `CRYPTO_FEE_RATE = 0.072`, so the
    /// entry gate and the accounting disagreed on every venue, by 20% on
    /// Polymarket US, and editing the rate in the Control Tower moved only the
    /// accounting.
    fn fee_frac(price: Decimal) -> Decimal {
        crate::venues::taker_fee_per_share(price)
    }

    /// Shares to buy for an entry at `ask`: the trade size net of the fee
    /// headroom, raised to the venue's minimum order (`venue_min`) when it falls
    /// short, and refused when that many shares with the headroom would not fit
    /// in the exposure `room` left.
    ///
    /// Polymarket International's BTC markets carry `orderMinSize` 5 and reject
    /// anything smaller. Sized as `trade_size / headroom / ask` alone, the
    /// balanced profile's $4 buys fewer than 5 shares at any ask above $0.727:
    /// every settlement-snipe entry, and 26 of the 80 entries a four-month
    /// replay of the balanced settings took (2026-05-16 to 2026-09-13,
    /// `fairvalue-replay-2026-09-14`). Those were orders the venue would refuse.
    /// Mirrors GBoost plan B's `entry_shares`, including its rounding to two
    /// decimals toward zero before the floor. The unfloored size always fits:
    /// the exposure gate has already required `trade_size <= room`. The room
    /// check is conservative by the headroom on the new order alone, since open
    /// positions count toward exposure at `shares × avg_entry` without it.
    fn entry_shares(
        trade_size: Decimal,
        fee_headroom: Decimal,
        ask: Decimal,
        venue_min: Decimal,
        room: Decimal,
    ) -> std::result::Result<Decimal, &'static str> {
        if ask <= dec!(0) || ask >= dec!(1) || fee_headroom <= dec!(0) {
            return Err("no usable ask");
        }
        let shares = (trade_size / fee_headroom / ask)
            .round_dp_with_strategy(2, rust_decimal::RoundingStrategy::ToZero)
            .max(venue_min);
        if shares * ask * fee_headroom > room {
            return Err("exposure cap has no room for the venue's minimum order");
        }
        Ok(shares)
    }

    /// Is the model still standing where it was at entry, so the stop-loss veto
    /// may be considered at all?
    ///
    /// Split out from `evaluate_exit` because it is the half of the veto that is
    /// worth asserting on: the arithmetic half widens as a position loses, so
    /// this is what actually distinguishes "the market is coming to us" from
    /// "we were wrong". `decay_limit <= 0` disables the guard, restoring the
    /// previous behavior where the veto only ever ended at the catastrophic stop.
    ///
    /// A model that cannot price at all (`None`) does not get to veto a stop.
    fn veto_allowed_by_model_direction(
        fair_side: Option<f64>,
        baseline: f64,
        decay_limit: f64,
    ) -> bool {
        if decay_limit <= 0.0 {
            return true;
        }
        fair_side.map_or(false, |p| p >= baseline * (1.0 - decay_limit))
    }

    /// Latch the veto-withdrawal verdict for the life of a position.
    ///
    /// Returns `(withdrawn, newly_withdrawn)`. `withdrawn` is true either because
    /// the model is retreating right now or because it already was on an earlier
    /// tick for this same position; `newly_withdrawn` is true only on the
    /// transition. See `FairValueGlobals::veto_withdrawn` for why the verdict has
    /// to stick rather than being recomputed each tick.
    ///
    /// The caller logs on the transition alone: `evaluate_exit` runs ~20×/s and
    /// the stop can stay breached for minutes on a vaporized bid, so logging the
    /// standing state would bury the log in the one condition an operator most
    /// needs to read.
    fn veto_withdrawn_for_position(
        &self,
        asset: &str,
        token_id: &str,
        opened_at: DateTime<Utc>,
        retreating_now: bool,
    ) -> (bool, bool) {
        let mut latched = match globals(asset).veto_withdrawn.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if latched.get(token_id) == Some(&opened_at) {
            return (true, false);
        }
        if retreating_now {
            latched.insert(token_id.to_string(), opened_at);
            return (true, true);
        }
        (false, false)
    }

    /// Latch the settlement-hold price for the life of a position.
    ///
    /// True when the hold applies now or already applied on an earlier tick for
    /// this same position. See `FairValueGlobals::settle_hold_latched`.
    fn settle_hold_for_position(
        &self,
        asset: &str,
        token_id: &str,
        opened_at: DateTime<Utc>,
        settle_hold_now: bool,
    ) -> bool {
        let mut latched = match globals(asset).settle_hold_latched.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if latched.get(token_id) == Some(&opened_at) {
            return true;
        }
        if settle_hold_now {
            // Entries outlive their positions otherwise. Two days clears every
            // hourly and daily market this viper trades.
            let horizon = Utc::now() - chrono::Duration::days(2);
            latched.retain(|_, opened| *opened > horizon);
            latched.insert(token_id.to_string(), opened_at);
        }
        settle_hold_now
    }

    /// Does the model still justify holding a position that has hit its stop?
    ///
    /// Returns the live edge when the stop should be vetoed, `None` when it
    /// should fire. Deliberately recomputes the *entry* test — same round-trip
    /// fee treatment, same horizon-scaled requirement — so the two can never
    /// drift apart: what it takes to open a position is what it takes to keep it.
    ///
    /// `confirm` scales the bar: 0 disables the veto entirely, 1.0 demands full
    /// entry-grade edge, above 1.0 is stricter than entry.
    fn stop_vetoed_by_model(
        fair: Option<f64>,
        ask: Decimal,
        req_edge: Decimal,
        confirm: Decimal,
    ) -> Option<Decimal> {
        if confirm <= dec!(0) {
            return None;
        }
        let live_edge = Self::model_live_edge(fair, ask)?;
        (live_edge >= req_edge * confirm).then_some(live_edge)
    }

    /// The arithmetic half of the veto on its own: the model's edge at the
    /// live ASK, net of the round trip — the entry test re-run at the price
    /// it would cost to buy the position back. `None` when there is nothing
    /// to measure: no model reading, or an unquoted ask.
    ///
    /// Note what this is not: it is not fair-versus-entry, and it is not
    /// fair-versus-bid. A position can sit above its entry price on the
    /// model and still show NO edge here, because the ask has moved away.
    fn model_live_edge(fair: Option<f64>, ask: Decimal) -> Option<Decimal> {
        if ask <= dec!(0) || ask >= dec!(1) {
            return None;
        }
        let fair_dec = Decimal::from_f64_retain(fair?).map(|d| d.round_dp(10))?;
        Some(fair_dec - ask - Self::fee_frac(ask) - Self::fee_frac(fair_dec))
    }

    /// Is the configured take-profit literally unreachable from this entry?
    ///
    /// A binary contract never trades above $1.00, so `entry × (1 + tp)` is a
    /// price that does not exist once the entry is above `1 / (1 + tp)` —
    /// $0.8333 at the shipped 20%. Above that line the exit ladder has no
    /// upside rung at all: the profit path is settlement, and the rules have
    /// to be built for that (see `settle_snipe_exit`).
    fn tp_unreachable(avg_entry: Decimal, tp_pct: Decimal) -> bool {
        avg_entry * (dec!(1) + tp_pct) >= dec!(1)
    }

    /// The exit test for a settlement-snipe position: sell only when the
    /// market's bid, net of the taker fee, is worth at least what the model
    /// says settlement is worth (fair × $1.00, fee-free).
    ///
    /// Returns the net proceeds per share when the position should be sold,
    /// `None` when it should be held. No model reading is `None` too: the
    /// caller then falls back to the price stop, because a model that cannot
    /// price does not get to hold a position past its stop any more than it
    /// gets to veto one.
    fn settle_snipe_exit(fair_side: Option<f64>, bid: Decimal) -> Option<Decimal> {
        if bid <= dec!(0) {
            return None;
        }
        let fair = Decimal::from_f64_retain(fair_side?).map(|d| d.round_dp(10))?;
        let net = bid - Self::fee_frac(bid);
        (net >= fair).then_some(net)
    }

    /// Price of the resting post-only take-profit ask, or `None` when no ask
    /// can rest.
    ///
    /// The ask sits at `entry × (1 + tp)` rounded UP to the tick — the price
    /// rule 1 would sell at, held fixed for the life of the position so it
    /// never chases the book and never gives up its place in the queue. It is
    /// `None` when that price does not exist (`tp_unreachable`: the
    /// settlement-snipe posture, which is managed to settlement instead), when
    /// rounding carries it to $1.00, or when the bid is already at or through
    /// it — a post-only sell there crosses the book and is rejected, and rule 1
    /// takes that case with a FAK.
    ///
    /// Inside the settlement hold (`settle_hold`: the model reads at least
    /// `FAIRVALUE_SETTLE_HOLD_MIN_PROB` in the final `FAIRVALUE_SETTLE_HOLD_SECS`)
    /// the ask is raised to $0.99. Rule 1 declines a taker take-profit there
    /// because the fee-free $1.00 settlement is worth more; a resting ask must
    /// not undercut that by selling the same position at the target, so it is
    /// moved to the top of the book, where it only catches a runaway.
    fn resting_tp_price(avg_entry: Decimal, tp_pct: Decimal, bid: Decimal, settle_hold: bool) -> Option<Decimal> {
        if avg_entry <= dec!(0) || Self::tp_unreachable(avg_entry, tp_pct) {
            return None;
        }
        let mut price = ceil_to_tick_size(avg_entry * (dec!(1) + tp_pct));
        if settle_hold {
            price = price.max(dec!(0.99));
        }
        if price <= bid || price >= dec!(1) {
            return None;
        }
        Some(price)
    }

    /// Restart the post-exit cooldown clock for a token whose exit is
    /// resting on the book.
    ///
    /// A resting ask is lifted silently: the viper learns of it only when the
    /// position vanishes from the map, so there is no exit emission to arm
    /// the cooldown from. Touching the clock on every tick the ask rests
    /// makes it run from the last tick the position was held, which is within
    /// seconds of the lift. Unlike `arm_cooldown` this leaves the entry-fair
    /// anchor alone — the position is still open and rule 2 still measures
    /// decay from it.
    fn touch_cooldown(&self, asset: &str, token_id: &str) {
        let mut reg = match globals(asset).exit_cooldowns.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        reg.insert(token_id.to_string(), Instant::now());
    }

    /// Why the model-confirmation veto did not hold a stop that is about to
    /// fire, for the ledger reason.
    ///
    /// 2026-09-05, intl, real money: a NO stop at −22.66% was booked with
    /// `ask=$0.83 fair=0.776` in its reason, and the question "the model was
    /// above the entry price, so why did the veto not hold it?" had to be
    /// answered by reverse-engineering this file. The answer — the veto is
    /// measured against the ask, and 0.776 sits BELOW an $0.83 ask — is
    /// three numbers the stop already had in hand. Record them.
    ///
    /// Exactly one branch is reachable per stop, in the order the exit path
    /// consults them; the note is only built for a stop that fires, so an
    /// `edge` note always carries an edge below the requirement.
    fn stop_veto_note(
        catastrophic: bool,
        withdrawn: bool,
        confirm: Decimal,
        fair: Option<f64>,
        ask: Decimal,
        req_edge: Decimal,
        baseline: f64,
        decay_limit: f64,
    ) -> String {
        if catastrophic {
            return "veto=n/a(catastrophic)".to_string();
        }
        if withdrawn {
            return match fair {
                Some(p) => format!(
                    "veto=withdrawn(fair {:.3} < {:.3})", p, baseline * (1.0 - decay_limit)
                ),
                None => "veto=withdrawn(no model)".to_string(),
            };
        }
        if confirm <= dec!(0) {
            return "veto=off".to_string();
        }
        match Self::model_live_edge(fair, ask) {
            Some(edge) => format!("veto=edge{:+.3}<{:.3}", edge, req_edge * confirm),
            None if fair.is_none() => "veto=n/a(no model)".to_string(),
            None => "veto=n/a(no ask)".to_string(),
        }
    }

    fn cooldown_active(&self, asset: &str, token_id: &str, cooldown_secs: i64) -> bool {
        let mut reg = match globals(asset).exit_cooldowns.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(t) = reg.get(token_id) {
            if (t.elapsed().as_secs() as i64) < cooldown_secs {
                return true;
            }
            reg.remove(token_id);
        }
        false
    }

    fn arm_cooldown(&self, asset: &str, token_id: &str) {
        let mut reg = match globals(asset).exit_cooldowns.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        reg.insert(token_id.to_string(), Instant::now());
        // Every call site is an exit emission, so this is also where the
        // position's entry-fair anchor stops being meaningful. Clearing here
        // keeps the map from leaking across market rotations without needing a
        // matching call on all four exit paths.
        self.clear_entry_fair(asset, token_id);
    }

    /// Count one stop-out toward the market's breaker, exactly once per
    /// position however many times the exit is re-emitted before it fills.
    ///
    /// Returns the new count when this stop-out had not been counted yet, and
    /// `None` when it is a re-emission of one already counted — which the
    /// caller uses to suppress a duplicate breaker warning as well as the
    /// duplicate increment.
    fn count_stop_loss_once(
        &self,
        asset: &str,
        token_id: &str,
        opened_at: DateTime<Utc>,
        condition_id: &str,
    ) -> Option<u32> {
        let g = globals(asset);
        {
            let mut seen = match g.sl_counted.lock() {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            // Same token AND same open instant → this is the same stop-out
            // being retried, not a new one.
            if seen.get(token_id) == Some(&opened_at) {
                return None;
            }
            seen.insert(token_id.to_string(), opened_at);
        }
        let mut counts = match g.sl_counts.lock() {
            Ok(x) => x,
            Err(p) => p.into_inner(),
        };
        let n = counts.entry(condition_id.to_string()).or_insert(0);
        *n += 1;
        Some(*n)
    }

    /// Remember the model fair probability of the side we are buying, so the
    /// model-reversal exit can measure decay from the entry thesis instead of
    /// from a fixed floor. Re-firing entry signals overwrite the same key,
    /// which is correct: the position's basis is the most recent fill.
    fn record_entry_fair(&self, asset: &str, token_id: &str, fair: f64) {
        let mut reg = match globals(asset).entry_fair.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        reg.insert(token_id.to_string(), fair);
    }

    /// Baseline the model-reversal exit measures decay against.
    ///
    /// Falls back to the position's entry price when no entry fair is on record
    /// — a chain-adopted position, or one carried across a process restart.
    /// That fallback is conservative and always available: entry required
    /// `fair > ask`, so the recorded average entry price is a lower bound on
    /// what the fair value was when the position was opened. Using it can only
    /// make the exit *later* than the true thesis would, never instant.
    fn reversal_baseline(&self, asset: &str, token_id: &str, avg_entry: Decimal) -> f64 {
        let reg = match globals(asset).entry_fair.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        reg.get(token_id)
            .copied()
            .or_else(|| avg_entry.to_f64())
            .unwrap_or(0.0)
    }

    /// Drop the entry-fair record once a position is closed.
    /// Remember that this position was opened on the sports model.
    fn latch_sports_position(&self, asset: &str, token_id: &str) {
        let mut reg = match globals(asset).sports_opened.lock() {
            Ok(g) => g, Err(p) => p.into_inner(),
        };
        reg.insert(token_id.to_string());
    }

    /// Is this a sports position, for exit-posture purposes?
    ///
    /// The squadron's market class first, because it is stateless and survives
    /// everything: a restart, and the board dropping the line six hours after
    /// kick-off. The entry latch and the board are kept behind it as
    /// belt-and-braces for a context built without a classified squadron — a
    /// manually deployed market, or a venue path that does not carry the class.
    ///
    /// **The invariant that makes class-first safe**, and which a later change
    /// must not break: the only way a FairValue position opens on a
    /// sports-class market is `sports_entry`, which is unreachable without a
    /// board line. So every FairValue position on a sports market has a
    /// consensus behind it, and answering `true` on the class alone can never
    /// apply the settlement hold to a position that has none. This is why the
    /// venue constraint belongs at the entry and not here: on Kalshi and
    /// Polymarket US the board is keyed by Polymarket International token ids,
    /// so `ctx.sports` is always `None`, `sports_entry` is unreachable, and no
    /// position exists to be mis-postured — while a Kalshi board, if one is
    /// ever built, should get exactly this hold without a rule change.
    fn sports_position(
        &self,
        asset: &str,
        token_id: &str,
        market_class: Option<&str>,
        board_has_line: bool,
    ) -> bool {
        if market_class == Some("sports") {
            return true;
        }
        let reg = match globals(asset).sports_opened.lock() {
            Ok(g) => g, Err(p) => p.into_inner(),
        };
        reg.contains(token_id) || board_has_line
    }

    fn clear_entry_fair(&self, asset: &str, token_id: &str) {
        if let Ok(mut reg) = globals(asset).sports_opened.lock() { reg.remove(token_id); }
        let mut reg = match globals(asset).entry_fair.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        reg.remove(token_id);
    }

    /// Recompute the model's current fair probability for a held token's side.
    /// The full-strength σ floor from the runtime knob, falling back to the
    /// compile-time default only if the Decimal cannot be represented as f64.
    fn min_sigma(dc: &crate::helpers::dynamic_config::DynamicConfig) -> f64 {
        dc.fairvalue_min_sigma_per_sqrt_sec
            .to_f64()
            .unwrap_or(config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC)
    }


    /// Price a sports moneyline from the bookmaker consensus.
    ///
    /// The crypto model cannot price a game: `fair_prob_for_side` needs a
    /// strike, an oracle spot and a realized-vol estimate, none of which a
    /// moneyline has, so `evaluate_entry` would idle at "no oracle price"
    /// before it ever reached the strike check. When the board holds a line for
    /// this market the vig-free consensus IS the fair value, and the decision
    /// is that number against the ask.
    ///
    /// Off by default (`enable_sports_fairvalue`): the favorite-side hypothesis
    /// is pre-registered and still gathering its sample, and a pass there
    /// licenses a sized trial rather than consensus-as-fair on every sports
    /// market. The gates below are the line-quality ones the board's own docs
    /// insist a consumer applies for itself — a line is a snapshot, not a feed.
    ///
    /// **Exit posture.** `evaluate_exit` reads the same board: the side's
    /// current consensus is its fair value, falling back to the entry
    /// consensus once the line goes stale, so the model-reversal and bail
    /// rules apply to a game as they do to an hourly. A sports position also
    /// takes the settlement-hold posture outright rather than only when the
    /// take-profit is unreachable (`sports_fairvalue_settle_hold`), because the
    /// thesis it is entered on pays at settlement — a percentage stop would be
    /// measuring a different strategy from the one the evidence is for. The
    /// catastrophic floor stays armed either way.
    async fn sports_entry(
        &self,
        ctx: &StrategyContext,
        board_line: &crate::raptors::sports_ledger::SportsMarketLine,
    ) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&ctx.crypto_filter, &self.name(), r);
        if !dc.enable_sports_fairvalue {
            idle("sports FairValue switched off");
            return Ok(StrategySignal::NoSignal);
        }
        let (market, snap) = (&ctx.market, &ctx.snapshot);
        // The same staleness refusal and dwell bookkeeping the crypto path
        // runs, and for the same reason: `finalize_entry` gates on a registry
        // that only this writes.
        if !self.book_live_and_dwell_recorded(ctx, market, snap) {
            idle("snapshot stale");
            return Ok(StrategySignal::NoSignal);
        }
        let now = Utc::now();

        // Per side: the line has to be current, deep enough to be a consensus,
        // and about a game that has not started. Reasons are collected so the
        // card names the binding one rather than a generic "no signal".
        let mut reason = "no line on either side";
        let candidate = |is_yes: bool, reason: &mut &'static str| {
            let l = board_line.side(if is_yes { 0 } else { 1 })?;
            let ask = if is_yes { snap.yes_ask } else { snap.no_ask };
            let rules = SportsEdgeRules {
                min_edge: dc.sports_fairvalue_min_edge,
                min_consensus: dc.sports_fairvalue_min_consensus,
                max_dispersion: dc.sports_fairvalue_max_dispersion,
                max_age_secs: dc.sports_line_max_age_secs,
                min_books: dc.sports_line_min_books,
            };
            let (edge, fair) = match sports_side_edge(l, ask, &rules, now) {
                Ok(v) => v,
                Err(r) => { *reason = r; return None; }
            };
            Some((edge, fair, ask,
                  if is_yes { market.yes_token.clone() } else { market.no_token.clone() },
                  if is_yes { market.yes_fee_bps as u16 } else { market.no_fee_bps as u16 },
                  l.clone()))
        };
        let yes = candidate(true, &mut reason);
        let no  = candidate(false, &mut reason);
        let Some((edge, fair, ask, token_id, fee_bps, line)) = (match (yes, no) {
            (Some(y), Some(n)) => if y.0 >= n.0 { Some(y) } else { Some(n) },
            (Some(y), None) => Some(y),
            (None, Some(n)) => Some(n),
            (None, None) => None,
        }) else {
            idle(reason);
            return Ok(StrategySignal::NoSignal);
        };
        let want_yes = token_id == market.yes_token;

        // Every remaining gate is the crypto path's, by calling it: exposure,
        // no-pyramiding, sizing, collateral, the spread guard, the entry
        // liquidity gate, the post-exit cooldown, the stop-loss circuit
        // breaker, the edge persistence debounce and the OBI dwell. This used
        // to be a parallel copy that had the first four and skipped the rest,
        // which with a price stop and no cooldown meant a stopped-out position
        // re-entered at once on a better ask and an unchanged consensus, and
        // stopped again.
        self.finalize_entry(
            ctx, market, snap, want_yes, edge, dc.sports_fairvalue_min_edge, ask, token_id, fee_bps,
            fair.to_f64().unwrap_or_default(),
            EntryLog::Sports {
                league: line.league.clone(),
                outcome_label: line.outcome_label.clone(),
                num_books: line.num_books,
                dispersion: line.dispersion,
                line_age_secs: line.age_secs(now),
                secs_to_start: line.secs_to_start(now),
            },
        ).await
    }

    /// None when the model can't price (no strike/vol/time).
    fn fair_prob_for_side(
        &self,
        asset: &str,
        market: &MarketConfig,
        snapshot: &MarketSnapshot,
        token_is_yes: bool,
        min_sigma_per_sqrt_sec: f64,
        sigma_floor_horizon_secs: i64,
        // From `event_sigma_mult` at the moment of the call. Passed in rather
        // than read from the clock here so tests stay deterministic. It is NOT
        // the multiplier the entry saw: it decays as the trailing window absorbs
        // the event, so a position's exit rules see σ as it stands now. 1.0 is
        // today's pricing.
        event_mult: f64,
    ) -> Option<f64> {
        let strike = market.strike_price?.to_f64()?;
        // [B96] An oracle of 0 is no price, not a spot below every strike.
        let spot = snapshot.oracle_price.to_f64().filter(|s| *s > 0.0)?;
        let secs_left = market
            .market_close_time
            .map(|ct| (ct - Utc::now()).num_seconds())?;
        if secs_left <= 0 {
            // Expired: outcome is the sign of S−K.
            let yes_won = spot > strike;
            return Some(if yes_won == token_is_yes { 1.0 } else { 0.0 });
        }
        // Read σ without feeding a new sample (entry path owns the sampler cadence).
        let samples = match globals(asset).vol_samples.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let span_secs = match (samples.front(), samples.back()) {
            (Some((f, _)), Some((b, _))) => b.duration_since(*f).as_secs_f64(),
            _ => return None,
        };
        let prices: Vec<f64> = samples.iter().map(|(_, p)| *p).collect();
        drop(samples);
        let sigma_realized = sigma_per_sqrt_sec(&prices, span_secs, config::FAIRVALUE_MIN_VOL_SAMPLES)?;
        let floor = Self::sigma_floor(min_sigma_per_sqrt_sec, sigma_floor_horizon_secs, secs_left);
        let (fair_yes, fair_no) = Self::conservative_side_fairs_ev(
            spot, strike, sigma_realized, floor, secs_left as f64, event_mult,
        )?;
        Some(if token_is_yes { fair_yes } else { fair_no })
    }
}


/// What an entry logs. The only thing that differs between the crypto model and
/// the sports board once a side has been chosen, so it is the only thing the
/// shared gate path is parameterized on.
pub(crate) enum EntryLog {
    Crypto { fair_yes: f64, d_sigma: f64, sigma: f64, sigma_realized: f64, strike: f64, secs_left: i64, event_mult: f64 },
    Sports { league: String, outcome_label: String, num_books: i64, dispersion: Option<f64>, line_age_secs: i64, secs_to_start: i64 },
}

impl FairValueStrategyImpl {

    /// Refuse a dark book, and record this tick's OBI dwell for both sides.
    ///
    /// Shared because `finalize_entry`'s OBI dwell gate reads a registry only
    /// this writes. When the sports branch returned before this bookkeeping,
    /// the dwell had no record for a game's market, `obi_dwell_satisfied`
    /// answered false for a non-zero dwell, and every sports entry idled on
    /// "OBI clear dwell — bid support too recent to trust" forever. The tests
    /// could not see it: nothing drives `sports_entry` end to end. A gate whose
    /// precondition is established somewhere else has to travel with it.
    ///
    /// Returns false when the snapshot is too old to price from, in which case
    /// no dwell is recorded either — a dark book's OBI is not evidence.
    fn book_live_and_dwell_recorded(
        &self,
        ctx: &StrategyContext,
        market: &MarketConfig,
        snap: &MarketSnapshot,
    ) -> bool {
        let dc = &ctx.dynamic_config;
        let snap_age = (Utc::now() - snap.timestamp).num_seconds();
        if snap_age > config::FAIRVALUE_MAX_SNAPSHOT_AGE_SECS {
            return false;
        }
        // Both sides, every tick this book is live — so by the time the edge has
        // persisted its 45s the book's own history is already known, and a clean
        // book costs no extra wait.
        let now = Instant::now();
        let mut since = globals(&ctx.crypto_filter).obi_clear_since.lock().unwrap();
        for want_yes in [true, false] {
            let clear = side_obi_of(snap, want_yes, dc.obi_use_whole_book) >= dc.fairvalue_obi_adverse_block;
            obi_dwell_update(&mut since, &market.condition_id, want_yes, clear, now);
        }
        // Keys for markets this squadron no longer prices are dead weight.
        let live: Vec<String> = std::iter::once(ctx.market.condition_id.clone())
            .chain(ctx.maker_market.as_ref().map(|m| m.condition_id.clone()))
            .collect();
        since.retain(|(cid, _), _| live.contains(cid));
        true
    }

    /// Every gate that stands between a chosen side and a live order.
    ///
    /// Shared by both models deliberately. The sports entry first ran as a
    /// parallel path that reimplemented exposure, sizing and collateral and
    /// silently skipped the rest: the spread guard, the entry liquidity gate,
    /// the post-exit cooldown, the stop-loss circuit breaker, the edge
    /// persistence debounce and the OBI dwell. Each of those carries a dated
    /// incident in its comment, and without the cooldown and the circuit
    /// breaker a stopped-out position re-enters immediately — the ask is lower,
    /// the model has not moved, so the edge is larger — and stops again. One
    /// path means a gate earned by one model protects the other by default.
    #[allow(clippy::too_many_arguments)]
    async fn finalize_entry(
        &self,
        ctx: &StrategyContext,
        market: &MarketConfig,
        snap: &MarketSnapshot,
        want_yes: bool,
        edge: Decimal,
        req_edge: Decimal,
        ask: Decimal,
        token_id: crate::venues::core::MarketId,
        fee_bps: u16,
        entry_fair: f64,
        log: EntryLog,
    ) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&ctx.crypto_filter, &self.name(), r);
        // ── Spread guard: never buy into a position that is born stopped out ──
        // Entry crosses the spread at the ask, but every exit rule below marks
        // against the bid, so a wide book prices the position under water the
        // instant it fills. On a thin venue book (Kalshi hourly, 2026-08-10:
        // bought YES at $0.43 with a $0.28 bid) that showed as −34.9% one tick
        // after entry — past 2× the stop — so the catastrophic branch dumped it
        // 30s later and the round-trip realised the spread plus both fees, with
        // the thesis never given a chance to play out. Refuse any entry whose
        // immediate mark-to-bid already sits at or below the stop loss.
        let entry_bid = if want_yes { snap.yes_bid } else { snap.no_bid };
        if entry_bid <= dec!(0) {
            idle("no bid — position would have no exit liquidity");
            return Ok(StrategySignal::NoSignal);
        }
        let instant_mark = (entry_bid - ask) / ask;
        if instant_mark <= -dc.fairvalue_stop_loss_pct {
            idle("spread too wide (entry would mark below the stop loss)");
            return Ok(StrategySignal::NoSignal);
        }
        if self.cooldown_active(&ctx.crypto_filter, token_id.as_str(), dc.fairvalue_post_exit_cooldown_secs) {
            idle("post-exit cooldown active");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Stop-loss circuit breaker: model is miscalibrated for this market ─
        {
            let counts = match globals(&ctx.crypto_filter).sl_counts.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if counts.get(&market.condition_id).copied().unwrap_or(0)
                >= dc.fairvalue_max_stop_losses_per_market
            {
                idle("stop-loss circuit breaker tripped");
                return Ok(StrategySignal::NoSignal);
            }
        }

        // ── No pyramiding: one position per market ───────────────────────────
        // ── Exposure cap ──────────────────────────────────────────────────────
        let current_exposure: Decimal = {
            let pos_map = ctx.positions.lock().await;
            if pos_map.contains_key(&PositionKey::new(&ctx.squadron_id, "FairValueStrategy", market.yes_token.clone()))
                || pos_map.contains_key(&PositionKey::new(&ctx.squadron_id, "FairValueStrategy", market.no_token.clone()))
            {
                idle("position already open (no pyramiding)");
                return Ok(StrategySignal::NoSignal);
            }
            let current_exposure: Decimal = pos_map.iter()
                .filter(|(k, _)| (k.strategy == "FairValueStrategy") && k.squadron == ctx.squadron_id)
                .filter(|(_, p)| p.counts_toward_exposure(chrono::Utc::now()))
                .map(|(_, p)| p.shares * p.avg_entry)
                .sum();
            if current_exposure + dc.fairvalue_trade_size_usdc > dc.fairvalue_max_exposure_usdc {
                idle("exposure cap reached");
                return Ok(StrategySignal::NoSignal);
            }
            current_exposure
        };

        // ── Size: the trade size, raised to the venue's minimum order ────────
        // At the fee the venue actually charges at this ask (see
        // `venues::taker_fee_headroom`). The raw field read the crypto path's
        // 1000-bps authorization ceiling as a flat 10%.
        let fee_headroom = crate::venues::taker_fee_headroom(ask, u32::from(fee_bps));
        let shares = match Self::entry_shares(
            dc.fairvalue_trade_size_usdc,
            fee_headroom,
            ask,
            crate::venues::min_order_shares(),
            dc.fairvalue_max_exposure_usdc - current_exposure,
        ) {
            Ok(s) => s,
            Err(reason) => {
                idle(reason);
                return Ok(StrategySignal::NoSignal);
            }
        };

        // ── Balance gate (fee headroom, mirrors Basis) ───────────────────────
        if ctx.available_collateral < dc.fairvalue_trade_size_usdc.max(shares * ask * fee_headroom) {
            idle("insufficient collateral");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Edge persistence debounce (anti ask-flicker) ─────────────────────
        let persisted = {
            let now = Instant::now();
            let mut streak = globals(&ctx.crypto_filter).signal_streak.lock().unwrap();
            match streak.as_mut() {
                Some((cid, dir, first_seen, last_seen))
                    if *cid == market.condition_id
                        && *dir == want_yes
                        && last_seen.elapsed().as_secs() <= config::FAIRVALUE_SIGNAL_CONTINUITY_GAP_SECS =>
                {
                    *last_seen = now;
                    first_seen.elapsed().as_secs() >= config::FAIRVALUE_ENTRY_PERSISTENCE_SECS
                }
                _ => {
                    *streak = Some((market.condition_id.clone(), want_yes, now, now));
                    false
                }
            }
        };
        if !persisted {
            idle("edge persistence debounce");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Order-book imbalance veto ────────────────────────────────────────
        // FairValue's thesis is that the model prices the token better than the
        // market does. That is a claim about VALUE and says nothing about
        // whether the position can be exited: buying a side whose depth is
        // nearly all offers means crossing a wide spread on the way in and
        // having nothing to hit on the way out, so a stop realises far more
        // than its nominal width.
        //
        // This is the last gate before emitting an entry, deliberately — it is
        // a liquidity check on the side actually being bought, not part of the
        // edge calculation, so it stays independent of the model.
        //
        // 2026-08-16 1PM BTC market: entered YES at $0.50 with YES OBI = −0.999
        // and the catastrophic stop filled at −30% against a nominal 12% stop.
        // Across 25 trades, entries into an adverse book carried −3.04 of
        // FairValue's −5.71 cumulative P&L.
        // Measured on `snap` — the book the entry is priced from — not on
        // `ctx.snapshot`, which is always the HOURLY book. Until 2026-09-02
        // this read `ctx.snapshot` unconditionally, so whenever FairValue was
        // trading the Window/Daily venue the liquidity check was run against
        // a different market from the one being bought.
        let side_obi = side_obi_of(snap, want_yes, dc.obi_use_whole_book);
        if side_obi < dc.fairvalue_obi_adverse_block {
            // Throttled: an offer-heavy book persists for minutes while this
            // gate re-evaluates every 50ms tick. The idle() reason below is
            // unthrottled, so the Control Tower still shows the live cause.
            {
                let mut last = globals(&ctx.crypto_filter).last_obi_veto_log_at.lock().unwrap();
                let due = last.map_or(true, |t| {
                    t.elapsed().as_secs() >= config::FAIRVALUE_ENTRY_LOG_THROTTLE_SECS
                });
                if due {
                    *last = Some(Instant::now());
                    tracing::info!(
                        " FairValue OBI veto [{}]: {} OBI={:.3} < block {:.3} — book is offer-heavy, \
                         an exit would give back more than the stop width",
                        market.market_name, if want_yes { "YES" } else { "NO" },
                        side_obi, dc.fairvalue_obi_adverse_block,
                    );
                }
            }
            idle("OBI adverse — no bid support on the entry side");
            return Ok(StrategySignal::NoSignal);
        }
        // ── OBI clear dwell ─────────────────────────────────────────────────
        // The block above is a single 50ms sample of a figure that, at the
        // touch, is one or two resting orders wide. 2026-09-02 17:44: YES OBI
        // read −0.987 (all offers) at 17:44:36 and the entry fired at 17:44:39
        // on the first tick the touch flickered clear — while the whole book
        // moved only +0.14 → −0.32 across the surrounding three minutes. The
        // 2026-08-16 loss recorded above has the same shape. The edge has to
        // persist 45s before it may act; the book's support now has to persist
        // too. A book that genuinely clears stays clear for seconds; one order
        // arriving at the touch does not.
        {
            let now = Instant::now();
            let since = globals(&ctx.crypto_filter).obi_clear_since.lock().unwrap();
            if !obi_dwell_satisfied(&since, &market.condition_id, want_yes, now, dc.fairvalue_obi_clear_secs) {
                idle("OBI clear dwell — bid support too recent to trust");
                return Ok(StrategySignal::NoSignal);
            }
        }

        let side = if want_yes { "YES" } else { "NO" };
        // Anchor the model-reversal exit to the thesis we are entering on.
        self.record_entry_fair(&ctx.crypto_filter, token_id.as_str(), entry_fair);
        if matches!(log, EntryLog::Sports { .. }) {
            self.latch_sports_position(&ctx.crypto_filter, token_id.as_str());
        }
        {
            // Throttled: a passed persistence gate re-fires every tick.
            let mut last = globals(&ctx.crypto_filter).last_entry_log_at.lock().unwrap();
            let due = last.map_or(true, |t| t.elapsed().as_secs() >= config::FAIRVALUE_ENTRY_LOG_THROTTLE_SECS);
            if due {
                *last = Some(Instant::now());
                match &log {
                    EntryLog::Crypto { fair_yes, d_sigma, sigma, sigma_realized, strike, secs_left, event_mult } => {
                        tracing::info!(
                            " FairValue {} entry: fair={:.3} ask=${:.2} edge={:+.3} (req {:.3}) | d={:+.2}σ T={}s K=${:.2} event_σ×{:.2} | shares={:.2}",
                            side, entry_fair, ask, edge, req_edge, d_sigma, secs_left, strike, event_mult, shares,
                        );
                        crate::helpers::metrics::stash_entry_signals_json(token_id.as_str(), serde_json::json!({
                            "viper": "FairValue", "model": "lognormal", "side": side,
                            "fair_yes": fair_yes, "fair_side": entry_fair,
                            "d_sigma": d_sigma, "sigma_per_sqrt_sec": sigma,
                            "sigma_realized_per_sqrt_sec": sigma_realized,
                            "event_sigma_mult": event_mult,
                            "strike": strike, "secs_left": secs_left,
                            "ask": ask.to_string(), "edge": edge.to_string(),
                            "required_edge": req_edge.to_string(),
                        }));
                    }
                    EntryLog::Sports { league, outcome_label, num_books, dispersion, line_age_secs, secs_to_start } => {
                        // "gross" is deliberate: the edge is consensus minus ask
                        // with no fee netted, which is the pre-registration's own
                        // edge definition. The return is netted at settlement.
                        tracing::info!(
                            " FairValue {} sports entry: consensus={:.3} ask=${:.2} gross edge={:+.3} (req {:.3}) | {} {} | {} books, dispersion {} | line {}s old, kick-off in {}s | shares={:.2}",
                            side, entry_fair, ask, edge, req_edge, league, outcome_label, num_books,
                            dispersion.map_or("n/a".to_string(), |d| format!("{d:.4}")),
                            line_age_secs, secs_to_start, shares,
                        );
                        crate::helpers::metrics::stash_entry_signals_json(token_id.as_str(), serde_json::json!({
                            "viper": "FairValue", "model": "sports_consensus", "side": side,
                            "consensus": entry_fair, "num_books": num_books,
                            "dispersion": dispersion, "league": league,
                            "outcome_label": outcome_label,
                            "line_age_secs": line_age_secs, "secs_to_start": secs_to_start,
                            "ask": ask.to_string(), "gross_edge": edge.to_string(),
                            "required_edge": req_edge.to_string(),
                        }));
                    }
                }
            }
        }

        Ok(StrategySignal::Entry {
            params: OrderParams {
                token_id,
                price: ask,
                shares,
                fee_bps,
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
}

#[async_trait]
impl Strategy for FairValueStrategyImpl {
    async fn evaluate_entry(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        // "Why no trades?" registry feed (GET /api/vipers/status).
        let idle = |r: &str| crate::helpers::viper_status::report_reason(&ctx.crypto_filter, &self.name(), r);
        if !dc.enable_fairvalue {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }
        if crate::vipers::drawdown_limit_hit(ctx) {
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Sports: the bookmaker consensus is the model ─────────────────────
        // Before the vol sampler, because a game has no oracle price: the read
        // below would idle at "no oracle price" and a sports squadron's
        // FairValue would never say anything more useful than that.
        if let Some(line) = ctx.sports.as_ref() {
            return self.sports_entry(ctx, line).await;
        }

        // ── Vol sampler feed (BEFORE structural gates) ───────────────────────
        // Warmup must progress even while the venue/strike is temporarily
        // unavailable, otherwise structural hiccups also stall the sampler.
        let spot = match ctx.snapshot.oracle_price.to_f64() {
            Some(s) if s > 0.0 => s,
            _ => { idle("no oracle price"); return Ok(StrategySignal::NoSignal) },
        };
        let sigma_opt = self.update_and_read_sigma(&ctx.crypto_filter, spot);

        // ── Venue selection ──────────────────────────────────────────────────
        // The required edge is horizon-scaled: base × √(T/TAPER), capped at
        // FAIRVALUE_EDGE_HORIZON_CAP. On the Window/Daily venue T is ~6-20 hours,
        // which pins the requirement at the 0.25 cap — a 25% mispricing. Prod
        // telemetry (2026-08-12, 478 evaluations over 16.5h): the best edge ever
        // observed was 0.113 and the median was NEGATIVE, so daily-venue entries
        // are not merely rare, they are arithmetically unreachable.
        //
        // The hourly venue's T taper resolves to roughly 0.03-0.10, which the
        // observed edge distribution does reach. So prefer the hourly whenever it
        // is structurally usable, and fall back to the daily only when it is not.
        // `fairvalue_prefer_hourly` restores the old daily-first order if needed.
        let (market, snap) = entry_book(ctx, dc.fairvalue_prefer_hourly);

        // ── Structural requirements ──────────────────────────────────────────
        let strike = match market.strike_price.and_then(|s| s.to_f64()) {
            Some(s) if s > 0.0 => s,
            _ => {
                // An "Up or Down" market has no strike until its window opens
                // (its strike IS the window's opening print), and the squadron
                // is on it minutes before that. Say so, rather than reporting
                // a market that merely lacks a strike: the two look identical
                // from the registry and only one of them resolves itself.
                let pre_open = market.market_close_time.is_some_and(|ct| {
                    crate::helpers::time::window_open_time(ct, market.window_secs, Utc::now()).is_none()
                });
                idle(if pre_open { "window not open yet — no strike exists until the open" } else { "market has no strike price" });
                return Ok(StrategySignal::NoSignal)
            }
        };
        let secs_left = match market.market_close_time {
            Some(ct) => (ct - Utc::now()).num_seconds(),
            None => { idle("market has no close time"); return Ok(StrategySignal::NoSignal) },
        };
        if secs_left < config::FAIRVALUE_MIN_SECS_TO_EXPIRY {
            idle("too close to expiry");
            return Ok(StrategySignal::NoSignal);
        }
        if !self.book_live_and_dwell_recorded(ctx, market, snap) {
            idle("snapshot stale");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Model inputs: self-sampled realized vol (sampled above) ──────────
        // The floor is applied here, not in the sampler, because its strength
        // depends on how far out we are forecasting.
        let floor = Self::sigma_floor(Self::min_sigma(dc), dc.fairvalue_sigma_floor_horizon_secs, secs_left);
        let (sigma_realized, sigma) = match sigma_opt {
            // warmup complete, oracle alive
            Some(s) => (s, s.max(floor)),
            None => {
                // Warmup visibility: without this the viper is totally silent
                // for the first FAIRVALUE_MIN_VOL_SAMPLES × SAMPLE_SECS.
                let mut last = globals(&ctx.crypto_filter).last_diag_log_at.lock().unwrap();
                let due = last.map_or(true, |t| t.elapsed().as_secs() >= config::DIAGNOSTIC_LOG_INTERVAL_SECS);
                if due {
                    *last = Some(Instant::now());
                    let n = globals(&ctx.crypto_filter).vol_samples.lock().map(|s| s.len()).unwrap_or(0);
                    tracing::info!(
                        " FairValue: vol warmup {}/{} samples ({}s cadence)",
                        n, config::FAIRVALUE_MIN_VOL_SAMPLES, config::FAIRVALUE_VOL_SAMPLE_SECS,
                    );
                }
                idle("vol warmup in progress");
                return Ok(StrategySignal::NoSignal);
            }
        };

        // ── Fair value ────────────────────────────────────────────────────────
        // `fair_yes` at the floored σ is the market-level model reading: it
        // feeds the noise gate, the pin guards and the diagnostic exactly as
        // before. Each side's EDGE is priced from `conservative_side_fairs`,
        // the same pricing every exit rule reads.
        let fair_yes = match fair_yes_probability(spot, strike, sigma, secs_left as f64) {
            Some(p) => p,
            None => { idle("fair value not computable"); return Ok(StrategySignal::NoSignal) },
        };
        // A scheduled event inside the horizon (the 09:30 ET open, by default)
        // is volatility the trailing window has not seen yet. Priced as an
        // extra σ per side, keeping the lower fair, so it only removes entries.
        Self::ensure_sigma_profile(&ctx.crypto_filter, dc);
        let event_mult = Self::event_sigma_mult(&ctx.crypto_filter, dc, Utc::now(), market.market_close_time);
        let (fair_yes_side, fair_no_side) =
            match Self::conservative_side_fairs_ev(spot, strike, sigma_realized, floor, secs_left as f64, event_mult) {
                Some(f) => f,
                None => { idle("fair value not computable"); return Ok(StrategySignal::NoSignal) },
            };
        let d_sigma = (spot / strike).ln() / (sigma * (secs_left as f64).sqrt());

        // Fed before the guards below, for the same reason the vol sampler is:
        // a gate that refuses entries must not also starve the measurement it
        // will later be judged against.
        //
        // Deliberately fed the FLOORED fair value, not the per-side prices. For
        // a favorite that is exactly the priced value. For a longshot the
        // realized-vol price moves more with spot, so this understates its
        // noise; that is accepted because `conservative_side_fairs` already
        // leaves floor-priced longshots without edge, and feeding the per-side
        // price would make the gate's yardstick jump whenever spot crosses the
        // strike.
        let fair_noise = self.update_and_read_fair_noise(&ctx.crypto_filter, &market.condition_id, fair_yes);

        // ── Pin-risk guard (endgame coin-flip zone) ──────────────────────────
        // Two separate refusals, both guarding the same hazard — buying a coin
        // flip — but on different axes:
        //   * endgame pin: near expiry a strike-hugging spot is unresolvable
        //   * coin-flip floor: |d| below the threshold is noise at ANY horizon
        let endgame_pin = secs_left < config::FAIRVALUE_PIN_GUARD_SECS
            && d_sigma.abs() < config::FAIRVALUE_PIN_MIN_SIGMA;
        let coin_flip = d_sigma.abs() < config::FAIRVALUE_MIN_ABS_SIGMA;
        let pin_blocked = endgame_pin || coin_flip;

        // ── Edge on each side (net of taker entry fee) ───────────────────────
        let req_edge = Self::required_edge(dc, secs_left);
        let to_dec = |p: f64| Decimal::from_f64_retain(p).map(|d| d.round_dp(10)).unwrap_or(dec!(0.5));
        let fair_yes_dec = to_dec(fair_yes_side);
        // Edge must clear the ROUND TRIP, not just the entry.
        //
        // Charging only the entry fee understated the true hurdle by roughly
        // half. Measured over five Kalshi round trips on 2026-08-10: gross P&L
        // −$0.07, fees −$1.05 — the fees were the entire loss. The exit fee is
        // estimated at the model's own fair value, because that is where the
        // contract trades if the thesis plays out. Holding to settlement pays
        // no exit fee at all, so this errs conservative on purpose.
        let fair_no_dec = to_dec(fair_no_side);
        let yes_edge = Self::side_edge(fair_yes_dec, snap.yes_ask);
        let no_edge = Self::side_edge(fair_no_dec, snap.no_ask);

        // ── Periodic diagnostic (calibration visibility, throttled) ──────────
        {
            let mut last = globals(&ctx.crypto_filter).last_diag_log_at.lock().unwrap();
            let due = last.map_or(true, |t| t.elapsed().as_secs() >= config::DIAGNOSTIC_LOG_INTERVAL_SECS);
            if due {
                *last = Some(Instant::now());
                tracing::info!(
                    " FairValue: fair(YES)={:.3} (d={:+.2}σ, σ/√s={:.2e} realized {:.2e}, event_σ×{:.2}, T={}s, K=${:.2}) | yes_ask=${:.2} fair={:.3} edge={:+.3} | no_ask=${:.2} fair={:.3} edge={:+.3} | req={:.3} | noise{}={}{}",
                    fair_yes, d_sigma, sigma, sigma_realized, event_mult, secs_left, strike,
                    snap.yes_ask, fair_yes_side, yes_edge, snap.no_ask, fair_no_side, no_edge, req_edge,
                    config::FAIRVALUE_EDGE_NOISE_HORIZON_SECS,
                    fair_noise.map_or_else(|| "warmup".to_string(), |n| format!("{:.3}", n)),
                    match (endgame_pin, coin_flip) {
                        (true, _) => " [PIN-GUARD]",
                        (_, true) => " [COIN-FLIP]",
                        _         => "",
                    },
                );
            }
        }

        // ── Late-window entry rule (E80) ─────────────────────────────────────
        // After the diagnostic and the noise feed on purpose: the model keeps
        // reading and logging all hour, it only declines to act early. See
        // `entry_window_open`.
        if !Self::entry_window_open(dc.fairvalue_entry_window_secs, secs_left) {
            idle("outside the entry window (late-window rule)");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Pick the better side, if any qualifies ───────────────────────────
        let (want_yes, edge, ask, token_id, fee_bps) = if yes_edge >= no_edge {
            (true, yes_edge, snap.yes_ask, market.yes_token.clone(), market.yes_fee_bps as u16)
        } else {
            (false, no_edge, snap.no_ask, market.no_token.clone(), market.no_fee_bps as u16)
        };
        if edge < req_edge || pin_blocked {
            idle(match (endgame_pin, coin_flip) {
                (true, _) => "pin-risk guard (endgame coin-flip)",
                (_, true) => "coin-flip guard (|d| below floor)",
                _         => "edge below required",
            });
            return Ok(StrategySignal::NoSignal);
        }
        if ask < dc.fairvalue_min_entry_price || ask > dc.fairvalue_max_entry_price {
            idle("ask outside entry price band");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Edge vs the model's own noise ────────────────────────────────────
        // `req_edge` scales with the forecast horizon but knows nothing about
        // how steady the model has actually been on THIS market. Both matter:
        // an 8¢ edge is meaningful when fair value has been drifting 2¢ per
        // tick and meaningless when it has been swinging 18¢. On the 1AM ET
        // market of 2026-08-14 fair(YES) travelled 0.118 → 0.808 in six minutes
        // while the viper took two entries against a ~10¢ edge; both stopped
        // out and the contract settled against the side it had bought.
        if dc.fairvalue_edge_noise_multiple > dec!(0) {
            match fair_noise {
                Some(noise) => {
                    let noise_dec = Decimal::from_f64_retain(noise).map(|d| d.round_dp(10)).unwrap_or(dec!(0));
                    let required = dc.fairvalue_edge_noise_multiple * noise_dec;
                    if edge < required {
                        idle("edge below model noise");
                        return Ok(StrategySignal::NoSignal);
                    }
                }
                None => {
                    idle("fair-value noise warmup");
                    return Ok(StrategySignal::NoSignal);
                }
            }
        }

        let entry_fair = if want_yes { fair_yes_side } else { fair_no_side };
        self.finalize_entry(
            ctx, market, snap, want_yes, edge, req_edge, ask, token_id, fee_bps, entry_fair,
            EntryLog::Crypto { fair_yes, d_sigma, sigma, sigma_realized, strike, secs_left, event_mult },
        ).await
    }

    async fn evaluate_exit(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        // The stop counterfactual's sweep follows the book for positions the
        // stop has ALREADY closed, so it has no position to act on and emits
        // nothing. Run before the map is locked: it awaits the database, and
        // the patrol tick waits on that lock.
        stop_counterfactual::sweep(ctx).await;
        let positions = ctx.positions.lock().await;

        // The two settlement probabilities are operator knobs stored as Decimal;
        // the model reads as f64. Converted once here rather than per position.
        // A failed conversion falls back to the compiled default, never to 0.0:
        // a zero hold threshold would hold every position to settlement, and a
        // zero bail threshold would disarm the endgame bail-out entirely.
        let settle_hold_min_prob = dc.fairvalue_settle_hold_min_prob
            .to_f64().unwrap_or(config::FAIRVALUE_SETTLE_HOLD_MIN_PROB);
        let bail_prob = dc.fairvalue_bail_prob
            .to_f64().unwrap_or(config::FAIRVALUE_BAIL_PROB);

        // Resting take-profit asks, deferred until every position has had its
        // hard exits evaluated: a healthy position's ask must never preempt a
        // stop still pending on another, since one signal leaves per tick.
        let mut resting_tps: Vec<StrategySignal> = Vec::new();

        for (key, position) in positions.iter() {
            if key.squadron != ctx.squadron_id { continue; }
            let (strategy_name, token_id) = (&key.strategy, &key.market);
            if strategy_name != "FairValueStrategy" {
                continue;
            }

            // The venue that actually quotes this token, or nothing.
            //
            // This used to fall through to the hourly market whenever the token
            // did not match the maker market, without checking it matched the
            // hourly one either. See `vipers::venue_for_token` for the
            // production incident that came out of that.
            let Some((market, snap)) = crate::vipers::venue_for_token(ctx, token_id) else {
                crate::vipers::note_position_without_venue(strategy_name, token_id);
                continue;
            };

            let token_is_yes = token_id == &market.yes_token;
            let bid = if token_is_yes { snap.yes_bid } else { snap.no_bid };
            let avg_entry = position.avg_entry;
            if avg_entry <= dec!(0) {
                continue;
            }
            // Below the venue's minimum order nothing can be sold: the venue
            // refuses the order and the patrol re-emits a refused exit every few
            // seconds for the rest of the hour. A short fill on a thin touch
            // leaves exactly this (a 5-share order into four resting shares).
            // Hold to settlement, as GBoost plan B holds its own remainders.
            let venue_min = crate::venues::min_order_shares();
            if position.shares < venue_min {
                crate::vipers::note_position_below_venue_minimum(
                    strategy_name, token_id, &market.market_name, position.shares, venue_min,
                );
                continue;
            }
            let profit_margin = (bid - avg_entry) / avg_entry;
            let secs_held = (Utc::now() - position.opened_at).num_seconds();
            let secs_left = market
                .market_close_time
                .map(|ct| (ct - Utc::now()).num_seconds())
                .unwrap_or(i64::MAX);
            // ── Sports: the board is the model on exit too ───────────────────
            // `fair_prob_for_side` returns None for a game — it needs a strike —
            // which left every model rule inert and the position managed by the
            // crypto price stops alone. That is the wrong instrument for a
            // thesis defined as hold-to-settlement, not merely a blunt one. The
            // current consensus is the fair value; when the line has gone stale
            // the entry consensus stands, which is exactly what
            // `reversal_baseline` already supplies for a restarted process.
            let sports_side = ctx.sports.as_ref()
                .and_then(|sl| sl.side(if token_is_yes { 0 } else { 1 }));
            let fair_side = match sports_side {
                Some(l) if l.age_secs(Utc::now()) <= dc.sports_line_max_age_secs
                        && l.num_books >= dc.sports_line_min_books => Some(l.consensus),
                Some(_) => Some(self.reversal_baseline(&ctx.crypto_filter, token_id.as_str(), avg_entry)),
                None => self.fair_prob_for_side(
                    &ctx.crypto_filter, market, snap, token_is_yes,
                    Self::min_sigma(dc), dc.fairvalue_sigma_floor_horizon_secs,
                    Self::event_sigma_mult(&ctx.crypto_filter, dc, Utc::now(), market.market_close_time),
                ),
            };

            // ── Settlement-snipe posture ─────────────────────────────────────
            // Entry × (1 + TP) at or above $1.00 is a take-profit that cannot
            // fill, so rule 1 below is dead for this position and settlement is
            // its only upside. Rule 4's percentage stop is then replaced by the
            // model's EV test (rule 3b); only the catastrophic floor survives.
            // Requires a model reading — without one the price stop stays armed.
            // A sports position takes the settlement-hold posture outright, not
            // only when the take-profit is unreachable: the thesis it was
            // entered on pays at settlement, so the percentage stop would be
            // measuring something else. The catastrophic floor survives either
            // way (`price_stop_armed = !settle_snipe || catastrophic`).
            // ── Sports posture: pre-game the board is the model; in play, hold ─
            // The thesis a sports position is opened on pays at settlement, so
            // every rule that realizes something else is measuring a different
            // strategy. Three did: the taker take-profit (rule 1), the endgame
            // bail (rule 3) and the snipe exit (rule 3b).
            //
            // Rule 3 was the worst of them, and its damage depended on an
            // accident: a sports market's close time is kick-off itself on
            // football and soccer but a week later on MLB, so at `secs_left <
            // bail_secs` every football favorite under the bail probability was
            // dumped two minutes before kick-off and stayed dumpable all game,
            // while the same position on MLB was never touched. A posture that
            // varies by how the venue dates the market is not a posture.
            //
            // So: hold. Rule 2 (model reversal) survives only while the line is
            // pre-game and credible, because a consensus that collapses before
            // kick-off means the trade the hypothesis describes no longer
            // exists. Once the game is under way there is no live model — the
            // ledger's in-play snapshots are an hour apart — and the entry
            // consensus describes a game state that has gone, so nothing reads
            // it. The catastrophic floor is the single armed exit, and even
            // that is a knob because the pre-registered return has no stop.
            let is_sports = self.sports_position(&ctx.crypto_filter, token_id.as_str(),
                ctx.market_class.as_deref(), sports_side.is_some());
            let sports_hold = dc.sports_fairvalue_settle_hold && is_sports;
            let settle_snipe = fair_side.is_some()
                && ((sports_side.is_some() && dc.sports_fairvalue_settle_hold)
                    || (dc.fairvalue_settle_snipe_hold
                        && Self::tp_unreachable(avg_entry, dc.fairvalue_target_profit_pct)));

            let exit_params = |price: Decimal| OrderParams {
                token_id: token_id.clone(),
                price,
                shares: position.shares,
                fee_bps: if token_is_yes { market.yes_fee_bps as u16 } else { market.no_fee_bps as u16 },
                is_neg_risk: market.is_neg_risk,
                market_name: market.market_name.clone(),
                condition_id: market.condition_id.clone(),
                order_type: TimeInForce::Fak,
                post_only: false,
                ghost_mode: dc.ghost_mode,
            };

            // ── 1. Take profit — unless the settlement hold dominates ────────
            if profit_margin >= dc.fairvalue_target_profit_pct {
                // Deliberately NOT latched, unlike rule 5's resting price. The
                // `continue` below skips every hard exit for this position, so a
                // latched hold would leave a position whose model has collapsed
                // with nothing armed for as long as the bid stays above the target.
                // Re-deciding each tick lets a collapse fall through to this taker
                // take-profit, as it always has.
                let settle_hold = sports_hold
                    || (secs_left < dc.fairvalue_settle_hold_secs
                        && fair_side.map_or(false, |p| p >= settle_hold_min_prob));
                if !settle_hold {
                    self.arm_cooldown(&ctx.crypto_filter, token_id.as_str());
                    return Ok(StrategySignal::Exit {
                        params: exit_params(bid),
                        reason: format!("FairValueTP: bid=${:.4}, profit={:.2}%", bid, profit_margin * dec!(100)),
                        exit_pair: false,
                    });
                }
                // Settlement hold: $1.00 payout with zero exit fee beats a taker TP.
                continue;
            }

            // ── 2. Model-reversal exit — thesis gone, don't ride to the SL ───
            // Entry-relative, not an absolute floor: a legitimate cheap-tail
            // entry (fair 0.30 vs a 0.18 ask) must not be born exit-eligible.
            let baseline = self.reversal_baseline(&ctx.crypto_filter, token_id.as_str(), avg_entry);
            let decay_pct = dc.fairvalue_model_reversal_decay_pct.to_f64().unwrap_or(0.0);
            let reversal_floor = baseline * (1.0 - decay_pct);
            // Rule 2 is off for a sports position: the pre-registered return is
            // settlement and "every filter is listed", so an exit it does not
            // define makes the trade unscorable against the pass bar. The
            // protection it bought was nearly empty anyway — entry lands at the
            // -10m snapshot, rule 2 needs 60s held and a fresh line, so it could
            // only ever act on a 35% consensus collapse inside a few minutes
            // before kick-off. A scratch-news exit is a dated amendment, not a
            // default.
            if secs_held >= 60
                && !sports_hold
                && bid >= dc.fairvalue_min_exit_bid
                && fair_side.map_or(false, |p| p < reversal_floor)
            {
                self.arm_cooldown(&ctx.crypto_filter, token_id.as_str());
                return Ok(StrategySignal::Exit {
                    params: exit_params(bid),
                    reason: format!(
                        "FairValueReversal: fair={:.3} < {:.3} (entry fair {:.3} −{:.0}%), bid=${:.4} ({:+.2}%)",
                        fair_side.unwrap_or(0.0), reversal_floor, baseline, decay_pct * 100.0,
                        bid, profit_margin * dec!(100)
                    ),
                    exit_pair: false,
                });
            }

            // ── 3. Endgame bail-out — don't gamble a fading side on settlement ─
            // Keyed to `is_sports`, not to the hold: switching the hold off is a
            // choice to manage a sports position on price, which rules 1, 4 and
            // 5 can honor, but "endgame" has no meaning for a game market. The
            // stated close is kick-off on football and soccer and a week later
            // on MLB, so leaving this armed in the off state brings back the
            // same asymmetry the hold exists to remove — every sub-bail-prob
            // favorite dumped two minutes before kick-off, on football only.
            if !is_sports
                && secs_left < dc.fairvalue_bail_secs
                && bid >= dc.fairvalue_min_exit_bid
                && fair_side.map_or(false, |p| p < bail_prob)
            {
                self.arm_cooldown(&ctx.crypto_filter, token_id.as_str());
                return Ok(StrategySignal::Exit {
                    params: exit_params(bid),
                    reason: format!(
                        "FairValueBail: {}s left, fair={:.3} < {:.2}, bid=${:.4}",
                        secs_left, fair_side.unwrap_or(0.0), bail_prob, bid
                    ),
                    exit_pair: false,
                });
            }

            // ── 3b. Settlement-snipe exit — the model's own EV test ──────────
            // Sell when the fee-net bid is worth at least the model's settlement
            // value. Below that, every dollar of drawdown is the market moving
            // away from a model that still says hold, and selling realizes a
            // loss on a position the entry test would open again. Counts as a
            // stop-out for the circuit breaker when it books a loss: the model
            // turned, which is the miscalibration the breaker exists to notice.
            if settle_snipe
                && !sports_hold
                && secs_held >= config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS
                && bid >= dc.fairvalue_min_exit_bid
            {
                if let Some(net) = Self::settle_snipe_exit(fair_side, bid) {
                    self.arm_cooldown(&ctx.crypto_filter, token_id.as_str());
                    if profit_margin < dec!(0) {
                        if let Some(n) = self.count_stop_loss_once(
                            &ctx.crypto_filter, token_id.as_str(), position.opened_at, &market.condition_id,
                        ) {
                            if n >= dc.fairvalue_max_stop_losses_per_market {
                                tracing::warn!(
                                    " FairValue circuit breaker: {} SL exits on \"{}\" — no further entries this market",
                                    n, market.market_name
                                );
                            }
                        }
                    }
                    return Ok(StrategySignal::Exit {
                        params: exit_params(bid),
                        reason: format!(
                            "FairValueSnipeExit: bid=${:.4} net=${:.4} >= fair={:.3} ({:+.2}%), held={}s",
                            bid, net, fair_side.unwrap_or(0.0), profit_margin * dec!(100), secs_held
                        ),
                        exit_pair: false,
                    });
                }
            }

            // ── 4. Stop loss (min-hold gated, catastrophic bypass) ───────────
            // The catastrophic branch bypasses the min-hold so a genuine crash
            // isn't ridden down, but it still needs a floor: on a wide book the
            // very first mark after entry is already 2× the stop purely from the
            // spread we crossed, and a bid that flickers away for one tick reads
            // identically. Below the floor, hold and let the normal min-hold
            // gate decide once the book has had a chance to quote back.
            let catastrophic = profit_margin <= -(dc.fairvalue_stop_loss_pct * dec!(2))
                && secs_held >= config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS / 2
                && (!sports_hold || dc.sports_fairvalue_catastrophic_armed);
            // In the settlement-snipe posture only the catastrophic floor is
            // armed; the percentage stop has been replaced by rule 3b.
            //
            // `sports_hold` is checked separately rather than through
            // `settle_snipe`, whose sports arm reads the board (`sports_side`)
            // and not the latch. A latched position whose line has left the
            // board — six hours after kick-off, or a restart past that — has
            // `sports_side: None` and `fair_side: None`, so `settle_snipe` is
            // false and the percentage stop would re-arm on a position the
            // hold is supposed to carry to settlement. The latch protected the
            // other five rules and this one was reachable by the other path.
            // [B79] The same hole on crypto: with no model value yet (the ten
            // minutes of prices after a start) `settle_snipe` is false for a
            // position bought to be held to settlement, and the plain stop
            // would sell it on a dip its posture sits through.
            let settle_unread = fair_side.is_none() && !is_sports
                && dc.fairvalue_settle_snipe_hold
                && Self::tp_unreachable(avg_entry, dc.fairvalue_target_profit_pct);
            let price_stop_armed = (!settle_snipe && !sports_hold && !settle_unread) || catastrophic;
            if price_stop_armed
                && profit_margin <= -dc.fairvalue_stop_loss_pct
                && (catastrophic || secs_held >= config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS)
            {
                // ── Model-confirmation veto ──────────────────────────────────
                // The stop is a price rule in a strategy whose entire thesis is
                // "model > price". If the model STILL sees entry-grade edge at
                // the live ask, the drawdown is the market moving toward us, not
                // away — selling there realises a loss on a position we would
                // buy again at that very price.
                //
                // Deliberately re-uses the entry test verbatim (same edge
                // formula, same horizon-scaled requirement) so entry and exit
                // cannot drift apart: whatever it takes to open is what it takes
                // to keep holding. Catastrophic stops are never vetoed, so the
                // veto only ever spans one to two stop widths.
                //
                // ── Model-DIRECTION guard on the veto ────────────────────────
                // The edge above is arithmetic: `fair − ask − fees`. Fair value
                // barely moves tick to tick while the ask collapses, so a losing
                // position MECHANICALLY widens its own edge and strengthens the
                // very veto that is holding it open. The veto is therefore
                // anti-correlated with risk — loudest when the stop matters most.
                //
                // Raising `fairvalue_stop_model_confirm_frac` cannot fix this:
                // the inflated edge clears any multiple of the requirement. What
                // separates "the market is coming to us" from "we were wrong" is
                // not the size of the gap but whether the MODEL still stands
                // where it did at entry.
                //
                // 2026-08-30, intl, real money: NO at $0.58 against fair 0.723,
                // vetoed at −13.8%/−19.0%/−20.7% on an edge widening +0.166 →
                // +0.196, while fair itself retreated 0.723 → 0.666. The thesis
                // was draining the entire way down and the veto never noticed.
                // Reuses `baseline` from the model-reversal exit above, so the
                // two read the same entry-relative record.
                let veto_decay_limit = dc.fairvalue_stop_veto_max_model_decay_pct
                    .to_f64().unwrap_or(0.0);
                // Latched per position: a withdrawal survives a stop FAK that
                // misses, which is precisely when the anchor it was computed
                // from has already been cleared by `arm_cooldown`.
                let model_retreating_now = !Self::veto_allowed_by_model_direction(
                    fair_side, baseline, veto_decay_limit,
                );
                let (veto_withdrawn, veto_newly_withdrawn) = self.veto_withdrawn_for_position(
                    &ctx.crypto_filter, token_id.as_str(), position.opened_at,
                    model_retreating_now,
                );
                let model_holding = !veto_withdrawn;

                let confirm = dc.fairvalue_stop_model_confirm_frac;
                let req = Self::required_edge(dc, secs_left);
                if !catastrophic && model_holding {
                    let ask = if token_is_yes { snap.yes_ask } else { snap.no_ask };
                    if let Some(live_edge) =
                        Self::stop_vetoed_by_model(fair_side, ask, req, confirm)
                    {
                        tracing::info!(
                            " FairValue stop vetoed [{}]: model still confirms — edge {:+.3} >= {:.3} ({:.2}x req {:.3}) | bid=${:.4} ({:.2}%) fair={:.3} ask=${:.4} held={}s",
                            market.market_name, live_edge, req * confirm, confirm, req,
                            bid, profit_margin * dec!(100), fair_side.unwrap_or(0.0), ask, secs_held,
                        );
                        continue;
                    }
                } else if !catastrophic && veto_newly_withdrawn {
                    tracing::info!(
                        " FairValue stop veto withdrawn [{}]: model retreating — fair {:.3} < {:.3} ({:.1}% below entry fair {:.3}) | bid=${:.4} ({:.2}%) held={}s",
                        market.market_name, fair_side.unwrap_or(0.0),
                        baseline * (1.0 - veto_decay_limit), veto_decay_limit * 100.0,
                        baseline, bid, profit_margin * dec!(100), secs_held,
                    );
                }

                if bid < dc.fairvalue_min_exit_bid {
                    // Unfillable — an FAK into a vaporised bid just floods logs.
                    continue;
                }
                self.arm_cooldown(&ctx.crypto_filter, token_id.as_str());
                // Counted once per position, not once per emission — a retried
                // exit is the same stop-out, not another one.
                if let Some(n) = self.count_stop_loss_once(
                    &ctx.crypto_filter, token_id.as_str(), position.opened_at, &market.condition_id,
                ) {
                    if n >= dc.fairvalue_max_stop_losses_per_market {
                        tracing::warn!(
                            " FairValue circuit breaker: {} SL exits on \"{}\" — no further entries this market",
                            n, market.market_name
                        );
                    }
                }
                // The book the stop was read from rides along in the reason.
                // 2026-09-03: three catastrophic stops were reconstructed from
                // heartbeats 45s either side of the exit, which is the wrong
                // instrument — the heartbeat and this stop read the same watch
                // channel, and that channel only moves on a `book` event. The
                // ask, the spread it implies and the size at the touch say at
                // once whether the mark was a thin bid under a standing ask or
                // a repriced market.
                //
                // 2026-09-05: the next stop with those fields read `bid=$0.58
                // ask=$0.83 fair=0.776` and then FILLED at $0.67 — nine cents
                // above the bid it was marked at, which would not have
                // breached the stop. Two more figures decide that case and
                // neither was recorded: how old the snapshot was (the intl
                // feed only moves on a `book` event, so a quiet market can
                // sit on one reading for minutes), and what the veto actually
                // measured. Both ride along now.
                let (ask, bid_depth) = if token_is_yes {
                    (snap.yes_ask, snap.yes_bid_depth)
                } else {
                    (snap.no_ask, snap.no_bid_depth)
                };
                let snap_age_secs = (Utc::now() - snap.timestamp).num_seconds().max(0);
                let veto_note = Self::stop_veto_note(
                    catastrophic, veto_withdrawn, confirm, fair_side, ask, req,
                    baseline, veto_decay_limit,
                );
                let book = format!(
                    " | ask=${:.4} spread=${:.2} bid_depth={:.0} fair={} age={}s {}{}",
                    ask, ask - bid, bid_depth,
                    fair_side.map_or_else(|| "n/a".to_string(), |p| format!("{:.3}", p)),
                    snap_age_secs, veto_note,
                    if settle_snipe { " posture=settle-snipe" } else { "" },
                );
                // Stop counterfactual recorder: remember the stop this emission
                // was priced on, so the fill hook can open its row with the
                // floor the live rule used. A memory write and nothing more —
                // the signal below is exactly what it was before this existed.
                if dc.fairvalue_stop_counterfactual_record {
                    stop_counterfactual::note_emission(
                        &ctx.crypto_filter, token_id.as_str(),
                        stop_counterfactual::Emission {
                            opened_at: position.opened_at,
                            stop_pct: dc.fairvalue_stop_loss_pct,
                            floor_price: stop_counterfactual::floor_price(avg_entry, dc.fairvalue_stop_loss_pct),
                            fair_at_stop: fair_side,
                            bid_marked: bid,
                            close_time: market.market_close_time,
                            condition_id: market.condition_id.clone(),
                            market_name: market.market_name.clone(),
                        },
                    );
                }
                return Ok(StrategySignal::Exit {
                    params: exit_params(bid),
                    reason: if catastrophic {
                        format!("FairValueCatastrophicSL: bid=${:.4}, loss={:.2}% (min-hold bypassed @ {}s){}", bid, profit_margin * dec!(100), secs_held, book)
                    } else {
                        format!("FairValueSL: bid=${:.4}, loss={:.2}%{}", bid, profit_margin * dec!(100), book)
                    },
                    exit_pair: false,
                });
            }

            // ── 5. Resting take-profit — the healthy position's way out ──────
            // Every hard exit above declined, so let the position leave by
            // being LIFTED at the target rather than crossing back to the bid
            // for a second taker fee. Only a confirmed fill owns shares that
            // can back a sell order. In the settlement-snipe posture the target
            // price does not exist and `resting_tp_price` returns nothing —
            // that position is managed to settlement by rule 3b. The consumer
            // is idempotent, so re-emitting every tick is the contract.
            //
            // A sports position rests nothing. That reasoning about the snipe
            // posture does not carry: for sports `settle_snipe` is true by knob
            // rather than because the target is unreachable, so a 0.70 entry
            // still has a reachable 0.84 target and `resting_tp_price` would
            // return it. The ask would then sit on the book and be lifted the
            // first time the favorite ran in play — a sale before settlement,
            // and a silent one, since the viper learns of it only when the
            // position disappears.
            if !sports_hold
                && dc.fairvalue_resting_tp_enabled
                && position.fill_effective_at(dc.ghost_mode).is_some()
                && position.shares >= crate::venues::sellable_floor(crate::venues::min_order_shares())
            {
                let settle_hold = self.settle_hold_for_position(
                    &ctx.crypto_filter, token_id.as_str(), position.opened_at,
                    secs_left < dc.fairvalue_settle_hold_secs
                        && fair_side.map_or(false, |p| p >= settle_hold_min_prob),
                );
                if let Some(price) = Self::resting_tp_price(
                    avg_entry, dc.fairvalue_target_profit_pct, bid, settle_hold,
                ) {
                    self.touch_cooldown(&ctx.crypto_filter, token_id.as_str());
                    resting_tps.push(StrategySignal::MakerRestingExit {
                        params: OrderParams {
                            token_id: token_id.clone(),
                            price,
                            shares: position.shares,
                            fee_bps: if token_is_yes { market.yes_fee_bps as u16 } else { market.no_fee_bps as u16 },
                            is_neg_risk: market.is_neg_risk,
                            market_name: market.market_name.clone(),
                            condition_id: market.condition_id.clone(),
                            order_type: TimeInForce::Gtc,
                            post_only: true,
                            ghost_mode: dc.ghost_mode,
                        },
                        reason: format!(
                            "FairValueRestingTP: ask=${:.4} entry=${:.4} target={:+.2}%{}",
                            price, avg_entry, (price - avg_entry) / avg_entry * dec!(100),
                            if settle_hold { " (settle-hold: raised to $0.99)" } else { "" },
                        ),
                    });
                }
            }
        }

        // One signal leaves per tick, so with several healthy positions the
        // ask for each is emitted in turn. The consumer no-ops on the ones it
        // already has resting, so rotation costs nothing and guarantees every
        // position gets its ask placed within a few ticks.
        if !resting_tps.is_empty() {
            static ROTATION: AtomicUsize = AtomicUsize::new(0);
            let i = ROTATION.fetch_add(1, Ordering::Relaxed) % resting_tps.len();
            return Ok(resting_tps.swap_remove(i));
        }

        Ok(StrategySignal::NoSignal)
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }

    /// A booked stop fill opens its counterfactual row; every other exit is
    /// ignored. Observation only, after the trade row exists.
    fn on_exit_filled(&self, fill: &crate::state::ExitFill) {
        stop_counterfactual::on_exit_filled(fill);
    }

    fn name(&self) -> String { "FairValueStrategy".to_string() }
    fn venue(&self) -> &'static str { "Window/Daily" }
    fn max_exposure(&self) -> Decimal { config::FAIRVALUE_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Gross one-sided" }
}

// ─── Stop counterfactual recorder ────────────────────────────────────────────
/// Records, for every position the percentage stop closes, what holding those
/// shares to settlement would have returned instead. Observe-only: the live
/// stop keeps firing and nothing here emits a signal or places an order.
///
/// # Why this exists
///
/// On production (Polymarket International, 30 real FairValue round trips) every
/// dollar of net loss sat in the 14 stop exits (−$14.54, 78% of the viper's fee
/// spend), while the 8 holds to settlement made +$7.83. That split is
/// survivorship-biased by construction — the stop selects the bad paths and
/// settlement the good ones — so it cannot say whether the stop is saving money
/// or spending it. The sports lane already runs the other posture
/// (`SPORTS_FAIRVALUE_SETTLE_HOLD`: hold, catastrophic floor armed) on the
/// argument that a percentage stop "measures a different strategy". This
/// recorder measures that strategy on the crypto positions the stop actually
/// closed, against the venue's own resolution, so the decision can be made on
/// the stopped paths rather than on the survivors.
///
/// # What is recorded, and from where
///
/// * **The row opens on a booked stop FILL**, not on the stop signal: a stop
///   FAK can miss and re-fire for minutes, and the counterfactual must start
///   from the price the venue actually paid, net of the fees it actually
///   charged. The patrol reports every booked exit slice through
///   [`crate::orchestrator::Strategy::on_exit_filled`]; only reasons that begin
///   `FairValueSL:` or `FairValueCatastrophicSL:` open a row. The floor the
///   live rule priced on rides along from the stop's own emission
///   (`note_emission`, rule 4), so the counterfactual uses the same
///   `entry × (1 − 2 × stop)` the live floor would have.
/// * **The resolution comes from the venue**, through the resolver each venue
///   installs (`venues::core::resolve_leg`), as GBoost's and Anchor's shadow
///   lanes do: only a final $0 or $1 scores a row. Not from the oracle:
///   the model's strike and Binance print are an approximation of the venue's
///   resolution source, and a measurement meant to settle a real-money
///   question should not inherit the model's own errors. The probe starts
///   `SETTLE_GRACE_SECS` after the stated close and gives up after
///   `GIVE_UP_SECS`, leaving the row `unresolved` with no number.
/// * **The path after the stop is followed from the book the stop read**, at
///   tick cadence, for as long as the squadron quotes the market: lowest and
///   highest bid, when the bid was last seen, and the first instant the bid
///   reached the catastrophic floor. The hourly squadron rotates at the close,
///   so coverage runs to the close in the ordinary case; `last_bid_at` says
///   how far it actually ran for each row.
///
/// # Two counterfactuals, not one
///
/// `hold_pnl` is the pure hold: settlement value less entry, less the entry
/// fee already paid; settlement pays no exit fee. `hold_floor_pnl` keeps the
/// catastrophic floor armed, as the sports posture does: if the bid reached
/// `floor_price` after the stop (and was sellable — above `Min Exit Bid`), the
/// counterfactual sells there as a taker, fee charged; otherwise it is the pure
/// hold. For a live catastrophic stop the floor-armed counterfactual IS the
/// live trade, so `hold_floor_pnl == stop_pnl` there and only `hold_pnl` adds
/// information. The faithful comparison for "turn the percentage stop off,
/// keep the floor" is `hold_floor_pnl − stop_pnl` summed over scored rows; the
/// pure hold answers the stricter "no stop at all" the sports comment
/// describes. The floor is modeled from the book at tick cadence, which is
/// how the live floor reads it; a flicker shorter than one tick is invisible
/// to both.
///
/// # Re-entry
///
/// On the shipped profiles a stop trips the market's circuit breaker
/// (`FAIRVALUE_MAX_STOP_LOSSES_PER_MARKET = 1`), so FairValue does not re-enter
/// a market it was stopped on and the counterfactual's capital is never
/// double-counted. The breaker is a knob, so the sweep also flags a row whose
/// token FairValue re-entered live after the stop (`live_reentered`); those
/// rows are a different experiment (the hold would have occupied the capital
/// the re-entry used) and the summary counts them so they can be set aside.
///
/// # What the record will not say
///
/// It scores the exact shares the stop sold, at the venue's resolution, with
/// the fees the venue charges. It does not model what the hold would have done
/// to the REST of the book: capital held to settlement is capital the viper
/// could not deploy on the next entry under `Max Exposure`, and that
/// portfolio effect is outside a per-position record. It also does not model
/// the live rules that would still have been armed under a hold — the model
/// reversal exit, the endgame bail, the resting take-profit — so the two
/// columns bracket the hold posture rather than reproduce the sports lane
/// rule for rule. And the sample is the stops the live rule fired, under the
/// live rule's entry filters; a decision to change the stop also changes
/// which positions exist to be stopped.
pub(crate) mod stop_counterfactual {
    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;
    use std::time::Instant;

    use chrono::{DateTime, Utc};
    use rust_decimal::Decimal;
    use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
    use rust_decimal_macros::dec;
    use tracing::{info, warn};

    use crate::helpers::db::{self, FairValueStopShadowOpen, FairValueStopShadowRow};
    use crate::orchestrator::StrategyContext;
    use crate::state::{ExitFill, PositionKey};
    use crate::venues::core::MarketId;

    /// How often the sweep flushes observations and re-reads the open rows.
    pub(crate) const REFRESH_SECS: u64 = 5;
    /// How long after the stated close the first resolution probe is sent.
    pub(crate) const SETTLE_GRACE_SECS: i64 = 60;
    /// How often one market's resolution is asked for while undecided.
    pub(crate) const PROBE_SECS: u64 = 60;
    /// Past this, an undecided row is closed unscored — the same bound the
    /// live settlement sweep and the GBoost shadow lane use.
    pub(crate) const GIVE_UP_SECS: i64 = 24 * 3600;
    /// Emissions older than this are forgotten; a stop that has not filled in
    /// two hours belongs to a market that has rotated away.
    const EMISSION_TTL_SECS: i64 = 2 * 3600;

    pub(crate) const STOP_KIND_PERCENTAGE: &str = "percentage";
    pub(crate) const STOP_KIND_CATASTROPHIC: &str = "catastrophic";

    /// What rule 4 knew when it emitted a stop on this token's position.
    #[derive(Debug, Clone)]
    pub(crate) struct Emission {
        pub opened_at: DateTime<Utc>,
        pub stop_pct: Decimal,
        pub floor_price: Decimal,
        pub fair_at_stop: Option<f64>,
        pub bid_marked: Decimal,
        pub close_time: Option<DateTime<Utc>>,
        pub condition_id: String,
        pub market_name: String,
    }

    /// One open row as the sweep follows it between flushes.
    #[derive(Debug, Clone)]
    pub(crate) struct Followed {
        pub id: i64,
        pub token_id: String,
        pub condition_id: String,
        pub market: String,
        pub side: String,
        pub stopped_at: DateTime<Utc>,
        pub close_time: Option<DateTime<Utc>>,
        pub entry: Decimal,
        pub shares: Decimal,
        pub entry_fee: Decimal,
        pub stop_pnl: Decimal,
        pub live_catastrophic: bool,
        pub floor_price: Decimal,
        pub min_bid: Option<Decimal>,
        pub max_bid: Option<Decimal>,
        pub last_bid_at: Option<DateTime<Utc>>,
        pub floor_hit: Option<(DateTime<Utc>, Decimal)>,
        pub live_reentered: bool,
        dirty: bool,
    }

    impl Followed {
        pub(crate) fn from_row(r: &FairValueStopShadowRow) -> Option<Self> {
            let d = |x: f64| Decimal::from_f64(x).unwrap_or_default();
            let stopped_at = parse_ts(&r.stopped_at)?;
            let live_catastrophic = r.stop_kind == STOP_KIND_CATASTROPHIC;
            let mut floor_hit = match (r.floor_hit_at.as_deref().and_then(parse_ts), r.floor_hit_bid) {
                (Some(t), Some(b)) => Some((t, d(b))),
                _ => None,
            };
            // The live catastrophic stop IS the floor firing: the row carries
            // that as its floor hit from the start, so the floor-armed
            // counterfactual reads the same way whichever branch produced it.
            let mut dirty = false;
            if live_catastrophic && floor_hit.is_none() {
                floor_hit = Some((stopped_at, d(r.stop_exit_price)));
                dirty = true;
            }
            Some(Self {
                id: r.id, token_id: r.token_id.clone(), condition_id: r.condition_id.clone(),
                market: r.market.clone(), side: r.side.clone(), stopped_at,
                close_time: r.close_time.as_deref().and_then(parse_ts),
                entry: d(r.entry_price), shares: d(r.shares), entry_fee: d(r.entry_fee),
                stop_pnl: d(r.stop_pnl), live_catastrophic,
                floor_price: d(r.floor_price),
                min_bid: r.min_bid_after.map(d), max_bid: r.max_bid_after.map(d),
                last_bid_at: r.last_bid_at.as_deref().and_then(parse_ts),
                floor_hit, live_reentered: r.live_reentered, dirty,
            })
        }

        /// One reading of the token's best bid after the stop.
        pub(crate) fn observe(&mut self, bid: Decimal, now: DateTime<Utc>, min_exit_bid: Decimal) {
            if bid <= Decimal::ZERO { return; }
            self.min_bid = Some(self.min_bid.map_or(bid, |m| m.min(bid)));
            self.max_bid = Some(self.max_bid.map_or(bid, |m| m.max(bid)));
            self.last_bid_at = Some(now);
            if self.floor_hit.is_none() && floor_would_fire(bid, self.floor_price, min_exit_bid) {
                self.floor_hit = Some((now, bid));
            }
            self.dirty = true;
        }
    }

    #[derive(Default)]
    pub(crate) struct State {
        /// token → the stop last emitted on its position.
        emissions: HashMap<String, Emission>,
        followed: Vec<Followed>,
        refreshed_at: Option<Instant>,
        /// condition_id → when its resolution was last asked for.
        probed: HashMap<String, Instant>,
        /// token → settled price the venue reported.
        resolved: HashMap<String, f64>,
    }

    fn lock(m: &StdMutex<State>) -> std::sync::MutexGuard<'_, State> {
        match m.lock() { Ok(g) => g, Err(p) => p.into_inner() }
    }

    fn state(asset: &str) -> &'static StdMutex<State> {
        &super::globals(asset).stop_shadow
    }

    fn parse_ts(s: &str) -> Option<DateTime<Utc>> {
        DateTime::parse_from_rfc3339(s).ok().map(|t| t.with_timezone(&Utc))
    }

    // ── Pure rules ───────────────────────────────────────────────────────────

    /// Where the catastrophic floor sits for an entry: two stop widths down,
    /// exactly as rule 4 prices it (`profit_margin <= −2 × stop`).
    pub(crate) fn floor_price(entry: Decimal, stop_pct: Decimal) -> Decimal {
        entry * (Decimal::ONE - dec!(2) * stop_pct)
    }

    /// Would the live catastrophic floor have fired on this bid? It needs the
    /// bid at or under the floor AND sellable: rule 4 declines to FAK into a
    /// bid under `Min Exit Bid`, and that position rides to settlement.
    pub(crate) fn floor_would_fire(bid: Decimal, floor: Decimal, min_exit_bid: Decimal) -> bool {
        bid <= floor && bid >= min_exit_bid
    }

    /// Which stop a booked exit's reason names, if it names one.
    pub(crate) fn stop_kind_of(reason: &str) -> Option<&'static str> {
        if reason.starts_with("FairValueCatastrophicSL:") { Some(STOP_KIND_CATASTROPHIC) }
        else if reason.starts_with("FairValueSL:") { Some(STOP_KIND_PERCENTAGE) }
        else { None }
    }

    /// `(hold_pnl, hold_floor_pnl)` for one row at the venue's resolution.
    ///
    /// * pure hold: `(settle − entry) × shares − entry_fee` — settlement pays
    ///   no exit fee;
    /// * floor armed: the live trade itself when the live stop was the floor;
    ///   a taker sale at the first bid that reached the floor, fee at that
    ///   price, when the percentage stop fired first and the floor was reached
    ///   later; the pure hold otherwise.
    pub(crate) fn counterfactual_pnls(
        entry: Decimal, shares: Decimal, entry_fee: Decimal, settle: Decimal,
        floor_hit_bid: Option<Decimal>, live_catastrophic: bool, stop_pnl: Decimal,
    ) -> (Decimal, Decimal) {
        let hold = (settle - entry) * shares - entry_fee;
        let hold_floor = if live_catastrophic {
            stop_pnl
        } else if let Some(b) = floor_hit_bid {
            (b - entry) * shares - entry_fee - crate::venues::taker_fee_per_share(b) * shares
        } else {
            hold
        };
        (hold, hold_floor)
    }

    /// The row to open for a booked exit, or nothing when the exit was not a
    /// stop. Pure so the mapping from fill + emission to row can be checked.
    pub(crate) fn open_for(fill: &ExitFill, e: &Emission) -> Option<FairValueStopShadowOpen> {
        let kind = stop_kind_of(&fill.reason)?;
        let f = |d: Decimal| d.to_f64().unwrap_or(0.0);
        Some(FairValueStopShadowOpen {
            asset: fill.asset.to_lowercase(),
            squadron_id: fill.squadron_id.clone(),
            condition_id: if fill.condition_id.is_empty() { e.condition_id.clone() } else { fill.condition_id.clone() },
            token_id: fill.token_id.to_string(),
            market: if fill.market_name.is_empty() { e.market_name.clone() } else { fill.market_name.clone() },
            side: fill.side.clone(),
            opened_at: fill.opened_at,
            stopped_at: Utc::now(),
            // The emission read the close from the market the token was priced
            // on (`venue_for_token`); the fill's is the patrol's view of the
            // same thing and stands in only when the emission had none.
            close_time: e.close_time.or(fill.market_close_time),
            entry_price: f(fill.avg_entry),
            shares: f(fill.shares),
            entry_fee: f(fill.entry_fee_booked),
            stop_kind: kind.to_string(),
            stop_exit_price: f(fill.exit_price),
            stop_exit_fee: f(fill.exit_fee),
            stop_pnl: f(fill.pnl),
            stop_pct: f(e.stop_pct),
            floor_price: f(e.floor_price),
            fair_at_stop: e.fair_at_stop,
            bid_marked_at_stop: f(e.bid_marked),
        })
    }

    // ── Emission bookkeeping (rule 4 → fill hook) ────────────────────────────

    /// Remember the stop just emitted on `token`'s position. Re-emissions of
    /// the same stop overwrite, which is right: the fill books against the
    /// latest book the stop was priced on.
    pub(crate) fn note_emission(asset: &str, token: &str, e: Emission) {
        let mut st = lock(state(asset));
        let now = Utc::now();
        st.emissions.retain(|_, x| (now - x.opened_at).num_seconds() < EMISSION_TTL_SECS);
        st.emissions.insert(token.to_string(), e);
    }

    /// The stop emission for this exact position, if rule 4 noted one.
    pub(crate) fn emission_for(asset: &str, token: &str, opened_at: DateTime<Utc>) -> Option<Emission> {
        let st = lock(state(asset));
        st.emissions.get(token).filter(|e| e.opened_at == opened_at).cloned()
    }

    /// The fill hook: a booked stop opens its row; anything else is ignored.
    /// The database write is spawned so the patrol tick never waits on it.
    pub(crate) fn on_exit_filled(fill: &ExitFill) {
        if stop_kind_of(&fill.reason).is_none() { return; }
        let Some(e) = emission_for(&fill.asset, fill.token_id.as_str(), fill.opened_at) else {
            // Recording is off (rule 4 notes nothing), or the stop was priced
            // by a process that has since restarted. Either way there is no
            // floor to measure against, and a row without one would be a guess.
            //
            // Said out loud, because this used to return silently: the three
            // Kalshi stops of 2026-10-18 opened no row and left nothing in the
            // log to say why. With recording on, a miss here is worth a line.
            if lock(state(&fill.asset)).emissions.is_empty() {
                info!("🔭 FairValue stop counterfactual: stop on {} {} not recorded — no stop emission noted (recorder off, or the engine restarted since)",
                      fill.market_name, fill.side);
            } else {
                warn!("🔭 FairValue stop counterfactual: stop on {} {} not recorded — no emission matches token {} opened {}",
                      fill.market_name, fill.side, fill.token_id.as_str(), fill.opened_at.to_rfc3339());
            }
            return;
        };
        let Some(open) = open_for(fill, &e) else { return };
        let Some(pool) = db::pool_for(&fill.asset) else {
            warn!("🔭 FairValue stop counterfactual: no database for asset {} — stop on {} not recorded",
                  fill.asset, fill.market_name);
            return;
        };
        tokio::spawn(async move {
            match db::fairvalue_stop_shadow_open(&pool, &open).await {
                Some(id) => info!(
                    "🔭 FairValue stop counterfactual opened #{} [{}] {} {}: {:.4} sh entry=${:.4} → {} stop @ ${:.4} (marked ${:.4}) pnl=${:.4} fee=${:.4} | floor=${:.4} fair_at_stop={} | following the book to settlement",
                    id, open.asset, open.market, open.side, open.shares, open.entry_price, open.stop_kind,
                    open.stop_exit_price, open.bid_marked_at_stop, open.stop_pnl, open.stop_exit_fee, open.floor_price,
                    open.fair_at_stop.map_or_else(|| "n/a".to_string(), |p| format!("{p:.3}")),
                ),
                None => warn!("🔭 FairValue stop counterfactual: row for {} {} NOT recorded", open.market, open.side),
            }
        });
    }

    // ── The sweep ────────────────────────────────────────────────────────────

    /// Follow every open row: read the book each tick, flush and re-read every
    /// `REFRESH_SECS`, and once a market is past its close ask the venue what
    /// it resolved to, scoring the row when it answers.
    pub(crate) async fn sweep(ctx: &StrategyContext) {
        let asset = ctx.crypto_filter.clone();
        let dc = &ctx.dynamic_config;
        let now = Utc::now();

        // Every tick, no I/O: the book for each followed token.
        let refresh_due = {
            let mut st = lock(state(&asset));
            for row in st.followed.iter_mut() {
                let token = MarketId::new(row.token_id.as_str());
                if let Some((market, snap)) = crate::vipers::venue_for_token(ctx, &token) {
                    let bid = if token == market.yes_token { snap.yes_bid } else { snap.no_bid };
                    row.observe(bid, now, dc.fairvalue_min_exit_bid);
                }
            }
            st.refreshed_at.is_none_or(|t| t.elapsed().as_secs() >= REFRESH_SECS)
        };
        if !refresh_due { return; }

        // Every refresh: has the viper re-entered any followed token live?
        {
            let map = ctx.positions.lock().await;
            let mut st = lock(state(&asset));
            for row in st.followed.iter_mut().filter(|r| !r.live_reentered) {
                let key = PositionKey::new(ctx.squadron_id.clone(), "FairValueStrategy", MarketId::new(row.token_id.as_str()));
                if map.get(&key).is_some_and(|p| p.opened_at > row.stopped_at) {
                    row.live_reentered = true;
                    row.dirty = true;
                }
            }
        }

        let Some(pool) = db::pool_for(&asset) else {
            lock(state(&asset)).refreshed_at = Some(Instant::now());
            return;
        };

        // Flush what the ticks observed.
        let dirty: Vec<Followed> = {
            let mut st = lock(state(&asset));
            let out = st.followed.iter().filter(|r| r.dirty).cloned().collect();
            for r in st.followed.iter_mut() { r.dirty = false; }
            out
        };
        for r in &dirty {
            db::fairvalue_stop_shadow_path(
                &pool, r.id, r.min_bid.and_then(|d| d.to_f64()), r.max_bid.and_then(|d| d.to_f64()),
                r.last_bid_at, r.floor_hit.map(|(t, b)| (t, b.to_f64().unwrap_or(0.0))), r.live_reentered,
            ).await;
        }

        // Re-read: rows another path opened appear, rows no longer open leave.
        let open_rows = db::fairvalue_stop_shadow_open_rows(&pool, &asset).await;
        {
            let mut st = lock(state(&asset));
            st.followed.retain(|r| open_rows.iter().any(|o| o.id == r.id));
            for o in &open_rows {
                if st.followed.iter().any(|r| r.id == o.id) { continue; }
                if let Some(f) = Followed::from_row(o) { st.followed.push(f); }
            }
            st.refreshed_at = Some(Instant::now());
        }

        // Past the close: probe, score or write off.
        let (probes, scores, abandons) = {
            let mut st = lock(state(&asset));
            let mut probes: Vec<(String, String)> = Vec::new();
            let mut scores: Vec<(Followed, f64)> = Vec::new();
            let mut abandons: Vec<Followed> = Vec::new();
            let State { followed, probed, resolved, .. } = &mut *st;
            for row in followed.iter() {
                // A row with no stated close is judged from the stop itself.
                let since_close = (now - row.close_time.unwrap_or(row.stopped_at)).num_seconds();
                if since_close < SETTLE_GRACE_SECS { continue; }
                if let Some(px) = resolved.get(&row.token_id) {
                    scores.push((row.clone(), *px));
                } else if since_close >= GIVE_UP_SECS {
                    abandons.push(row.clone());
                } else {
                    let due = probed.get(&row.condition_id).is_none_or(|t| t.elapsed().as_secs() >= PROBE_SECS);
                    if due {
                        probed.insert(row.condition_id.clone(), Instant::now());
                        probes.push((row.condition_id.clone(), row.token_id.clone()));
                    }
                }
            }
            probed.retain(|_, t| t.elapsed().as_secs() < 2 * GIVE_UP_SECS as u64);
            (probes, scores, abandons)
        };

        // Spawned, never awaited here: a venue call can take seconds and
        // `evaluate_exit` runs inside the orchestrator's per-strategy timeout.
        //
        // Through the venue's installed resolver (`venues::core::resolve_leg`),
        // as the GBoost and Anchor shadow lanes do. This probe used to ask
        // Polymarket's Gamma directly by condition id, so on Kalshi and US no
        // row could ever be scored: each would have been written off after a
        // day. `cid` is the handle Polymarket International's resolver keys
        // on; the other venues ignore it. Anything but a final price is "not
        // yet".
        for (cid, token) in probes {
            let asset_c = asset.clone();
            tokio::spawn(async move {
                let got = crate::venues::core::resolve_leg(&cid, &MarketId::new(token.as_str())).await;
                if let Some(crate::venues::core::TokenResolution::Resolved(px)) = got {
                    if let Some(px) = px.to_f64() {
                        let mut st = lock(state(&asset_c));
                        st.resolved.insert(token, px);
                        if st.resolved.len() > 512 { st.resolved.clear(); }
                    }
                }
            });
        }

        for (row, px) in scores {
            let settle = Decimal::from_f64(px).unwrap_or_default();
            let source = if (px - 0.5).abs() < 1e-9 { "tie" } else { "resolved" };
            let (hold, hold_floor) = counterfactual_pnls(
                row.entry, row.shares, row.entry_fee, settle,
                row.floor_hit.map(|(_, b)| b), row.live_catastrophic, row.stop_pnl,
            );
            let ok = db::fairvalue_stop_shadow_score(
                &pool, row.id, px, source, hold.to_f64().unwrap_or(0.0), hold_floor.to_f64().unwrap_or(0.0),
            ).await;
            if !ok { continue; }
            {
                let mut st = lock(state(&asset));
                st.followed.retain(|r| r.id != row.id);
                st.resolved.remove(&row.token_id);
            }
            info!(
                "🔭 FairValue stop counterfactual scored #{} [{}] {} {}: live {} stop pnl ${:+.4} | hold to settlement (${:.2}) ${:+.4} | hold with floor armed ${:+.4}{} | delta vs live ${:+.4} | bid after stop min={} max={}{}",
                row.id, asset, row.market, row.side, if row.live_catastrophic { "catastrophic" } else { "percentage" },
                row.stop_pnl, settle, hold, hold_floor,
                match row.floor_hit {
                    Some((t, b)) if !row.live_catastrophic => format!(" (floor ${:.4} reached at {} @ ${:.4})", row.floor_price, t.format("%H:%M:%S"), b),
                    _ => String::new(),
                },
                hold_floor - row.stop_pnl,
                row.min_bid.map_or_else(|| "n/a".to_string(), |b| format!("${b:.4}")),
                row.max_bid.map_or_else(|| "n/a".to_string(), |b| format!("${b:.4}")),
                if row.live_reentered { " | re-entered live after the stop" } else { "" },
            );
        }

        for row in abandons {
            if db::fairvalue_stop_shadow_abandon(&pool, row.id).await {
                lock(state(&asset)).followed.retain(|r| r.id != row.id);
                warn!(
                    "🔭 FairValue stop counterfactual #{} [{}] {} {} written off unscored: the venue never resolved it {}h after close",
                    row.id, asset, row.market, row.side, GIVE_UP_SECS / 3600,
                );
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn followed_for_test(asset: &str) -> Vec<Followed> {
        lock(state(asset)).followed.clone()
    }

    /// Make the next sweep refresh (flush, re-read, probe/score) regardless of
    /// the cadence, so a test does not have to wait `REFRESH_SECS`.
    #[cfg(test)]
    pub(crate) fn force_refresh_for_test(asset: &str) {
        lock(state(asset)).refreshed_at = None;
    }

    /// Stand in for the venue's answer to a resolution probe.
    #[cfg(test)]
    pub(crate) fn set_resolved_for_test(asset: &str, token: &str, px: f64) {
        lock(state(asset)).resolved.insert(token.to_string(), px);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every entry FairValue has taken with real money (production
    /// `entry_signals`, 2026-09-09 to 2026-09-12). σ used is solved from each
    /// logged d. Where the floor was binding (#5, #11) the realized σ is
    /// recomputed from Binance 1-second closes the way the sampler does;
    /// elsewhere the engine's realized σ was the σ used. The eight favorites
    /// must price exactly as they did, including on a quieter hour where the
    /// floor would bind; the two longshots must lose their edge.
    #[test]
    fn floor_priced_longshots_lose_their_edge_and_every_live_favorite_is_unchanged() {
        // (label, buys YES, ask, spot, strike, secs left, σ used, realized σ)
        let rows: [(&str, bool, f64, f64, f64, f64, f64, f64); 10] = [
            ("#2 Sep 9 7PM", true, 0.95, 78229.99, 77924.00, 908.0, 3.10e-5, 3.10e-5),
            ("#3 Sep 10 5AM", false, 0.88, 77990.33, 78110.00, 756.0, 3.71e-5, 3.71e-5),
            ("#4 Sep 10 8AM", false, 0.79, 77492.25, 77840.64, 1613.0, 7.98e-5, 7.98e-5),
            ("#5 Sep 10 5PM", true, 0.20, 77189.37, 77268.08, 1219.0, 5.01e-5, 2.41e-5),
            ("#6 Sep 10 5PM", false, 0.87, 77182.56, 77268.08, 652.0, 2.52e-5, 2.52e-5),
            ("#7 Sep 11 1AM", true, 0.81, 77180.01, 77114.01, 806.0, 2.67e-5, 2.67e-5),
            ("#8 Sep 11 8PM", true, 0.84, 77288.76, 77225.71, 793.0, 1.98e-5, 1.98e-5),
            ("#9 Sep 12 12AM", false, 0.68, 77236.01, 77268.09, 712.0, 1.65e-5, 1.65e-5),
            ("#10 Sep 12 3PM", false, 0.77, 77072.00, 77131.00, 869.0, 2.34e-5, 2.34e-5),
            ("#11 Sep 12 4PM", false, 0.21, 77164.01, 77115.00, 1195.0, 3.51e-5, 1.67e-5),
        ];
        let dec = |p: f64| Decimal::from_f64_retain(p).unwrap().round_dp(10);
        for (label, buys_yes, ask, spot, strike, t, used, realized) in rows {
            let side = |fair_yes: f64| if buys_yes { fair_yes } else { 1.0 - fair_yes };
            let before = side(fair_yes_probability(spot, strike, used, t).unwrap());
            let favorite = buys_yes == (spot > strike);
            if favorite {
                // A quieter hour than the one traded must not change a favorite either.
                for quieter in [realized, realized * 0.5] {
                    let (yes, no) = FairValueStrategyImpl::conservative_side_fairs(spot, strike, quieter, used, t).unwrap();
                    let after = if buys_yes { yes } else { no };
                    assert_eq!(after, before, "{label}: a favorite must keep the floored price (realized {quieter:e})");
                }
            } else {
                let (yes, no) = FairValueStrategyImpl::conservative_side_fairs(spot, strike, realized, used, t).unwrap();
                let after = if buys_yes { yes } else { no };
                assert!(FairValueStrategyImpl::side_edge(dec(before), dec(ask)) > dec!(0.045),
                    "{label}: at the floor the longshot showed an entry-grade edge");
                assert!(FairValueStrategyImpl::side_edge(dec(after), dec(ask)) < dec!(0),
                    "{label}: at the realized σ the longshot must have no edge (fair {after:.3} vs ask {ask})");
            }
        }
    }

    /// 2026-09-12 4PM ET: spot sat at $77,164 from entry (1,195 s left) to the
    /// stop two minutes later, but the floor tapered from 3.48e-5 to 2.98e-5,
    /// and the NO's floored price fell 0.299 to 0.258, past the 8% veto decay
    /// line with no price move at all. Priced at the realized σ the taper
    /// cannot touch the longshot: at both instants it is exactly the
    /// realized-vol price, and the favorite is exactly the floored price.
    #[test]
    fn the_floor_taper_does_not_move_a_longshot() {
        let (spot, strike, realized, full, horizon) = (77164.01, 77115.00, 1.67e-5, 3.5e-5, 600);
        let mut floored_no = Vec::new();
        for secs_left in [1195_i64, 1075] {
            let t = secs_left as f64;
            let floor = FairValueStrategyImpl::sigma_floor(full, horizon, secs_left);
            let at = |sigma: f64| fair_yes_probability(spot, strike, sigma, t).unwrap();
            let (yes, no) = FairValueStrategyImpl::conservative_side_fairs(spot, strike, realized, floor, t).unwrap();
            assert_eq!(no, 1.0 - at(realized), "at {secs_left}s the longshot is the realized-vol price");
            assert_eq!(yes, at(floor), "at {secs_left}s the favorite is the floored price");
            floored_no.push(1.0 - at(floor));
        }
        let taper_decay = 1.0 - floored_no[1] / floored_no[0];
        assert!(taper_decay > 0.08, "the old pricing decayed {taper_decay:.3} from the taper alone");
    }

    /// `Decimal::MIN` cannot be rendered with a precision specifier.
    ///
    /// `rust_decimal` formats into a fixed 32-char `ArrayString`. `Decimal::MIN`
    /// is 29 digits at scale 0, so `{:+.3}` needs 1 sign + 29 digits + 1 point +
    /// 3 padding zeros = 34 chars and panics with `CapacityError` inside
    /// `to_str_internal`. The FairValue diagnostic log formats both edges with
    /// `{:+.3}`, so a market with no ask on one leg crashed the process
    /// (observed 2026-08-10 on the Kalshi build).
    /// The model-reversal exit must not be satisfied the instant a position
    /// fills.
    ///
    /// This was the shape of the 2026-08-12 BTC session: the exit floor was an
    /// absolute 0.40, but the entry gate takes cheap-tail positions whose fair
    /// value is legitimately 0.30-0.34, so all three round trips were closed by
    /// the 60s min-hold rather than by any change in the model. Anchoring the
    /// floor to the entry thesis is what makes the two gates consistent.
    #[test]
    fn reversal_floor_is_below_every_admissible_entry_fair() {
        let decay = config::FAIRVALUE_MODEL_REVERSAL_DECAY_PCT
            .to_f64().expect("decay is a small decimal");
        // The three entries actually taken that session, plus the extremes of
        // the entry price band — an entry is only legal when fair > ask.
        for entry_fair in [0.303_f64, 0.306, 0.340, 0.11, 0.99] {
            let floor = entry_fair * (1.0 - decay);
            assert!(
                floor < entry_fair,
                "entry fair {entry_fair} would be exit-eligible on arrival (floor {floor})"
            );
        }
    }

    /// The fallback baseline, used when no entry fair is on record (a
    /// chain-adopted position, or one carried over a restart), must also never
    /// be instantly triggered. Entry requires `fair > ask`, so the recorded
    /// average entry price is a valid lower bound on the entry thesis.
    #[test]
    fn entry_price_fallback_baseline_is_never_instantly_triggered() {
        let strat = FairValueStrategyImpl::new();
        let decay = config::FAIRVALUE_MODEL_REVERSAL_DECAY_PCT
            .to_f64().expect("decay is a small decimal");
        // Nothing recorded for this token → falls back to avg_entry.
        let baseline = strat.reversal_baseline("TEST-FALLBACK-ASSET", "no-such-token", dec!(0.18));
        assert!((baseline - 0.18).abs() < 1e-9, "expected avg_entry fallback, got {baseline}");
        // A position that entered at 0.18 had fair > 0.18, so the floor sits
        // strictly under the thesis it was opened on.
        assert!(baseline * (1.0 - decay) < 0.18);
    }

    /// A recorded entry fair takes precedence over the price fallback.
    #[test]
    fn recorded_entry_fair_anchors_the_reversal_floor() {
        let strat = FairValueStrategyImpl::new();
        strat.record_entry_fair("TEST-ANCHOR-ASSET", "tok-1", 0.34);
        let baseline = strat.reversal_baseline("TEST-ANCHOR-ASSET", "tok-1", dec!(0.18));
        assert!((baseline - 0.34).abs() < 1e-9, "expected recorded entry fair, got {baseline}");
        // Arming the cooldown on exit clears it, so the next position on the
        // same token starts from its own thesis rather than inheriting one.
        strat.arm_cooldown("TEST-ANCHOR-ASSET", "tok-1");
        let after = strat.reversal_baseline("TEST-ANCHOR-ASSET", "tok-1", dec!(0.18));
        assert!((after - 0.18).abs() < 1e-9, "entry fair should be cleared on exit, got {after}");
    }

    /// The σ floor must not override an in-sample measurement.
    ///
    /// On 2026-08-13 σ sat pinned at exactly the floor (4.20e-5) for all 152
    /// samples of a quiet overnight session while realized vol implied ~2.85e-5.
    /// That inflated the fair value of cheap tails by 5-10¢ and manufactured all
    /// three entries, which closed gross-flat and lost $0.97 to fees.
    ///
    /// SUPERSEDED as a default (2026-08-14), kept as a test of the ramp itself.
    /// The taper rests on the premise that an in-sample realized-vol measurement
    /// can be trusted; prod refuted it. Over 48 hourly evaluations on
    /// 2026-08-13/14 the unfloored estimate ran 1.9-2.6e-5/√s — 0.70% daily,
    /// ~13% annualized BTC — against a book implying 1.76× that, and the model's
    /// resulting over-confident fair values manufactured 15 trades for −$3.79.
    /// A horizon of 3600 also meant the floor never bound on an hourly market at
    /// all, since any `secs_left ≤ 3600` clamps the ramp to zero. The shipped
    /// default is now 0 in every profile; this test pins an explicit horizon so
    /// it still covers the ramp for anyone who turns it back on.
    #[test]
    fn sigma_floor_does_not_bind_inside_the_measurement_window() {
        let h = 3600_i64;
        let abs = config::FAIRVALUE_ABSOLUTE_MIN_SIGMA_PER_SQRT_SEC;
        let full = config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC;
        // The three entries of that session, by seconds to expiry.
        for secs_left in [932_i64, 1206, 2371] {
            let f = FairValueStrategyImpl::sigma_floor(full, h, secs_left);
            assert!(
                (f - abs).abs() < 1e-12,
                "T={secs_left}s is inside the vol window; floor should be the absolute backstop, got {f:e}"
            );
            // The measured σ of that night must survive unclamped.
            assert!(2.85e-5_f64.max(f) < full, "realized σ must not be floored up to {full:e}");
        }
    }

    /// Long horizons keep the protection the floor was written for: a 1-hour vol
    /// window is a poor forecast for a settlement many hours out.
    #[test]
    fn sigma_floor_reaches_full_strength_beyond_twice_the_window() {
        let h = 3600_i64;
        let full = config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC;
        for secs_left in [2 * h, 6 * h, 20 * h] {
            let f = FairValueStrategyImpl::sigma_floor(full, h, secs_left);
            assert!((f - full).abs() < 1e-12, "T={secs_left}s should get the full floor, got {f:e}");
        }
        // Monotone ramp between the window and twice it — no discontinuity that
        // would reprice a market as it crosses the threshold.
        let mid = FairValueStrategyImpl::sigma_floor(full, h, h + h / 2);
        assert!(mid > FairValueStrategyImpl::sigma_floor(full, h, h));
        assert!(mid < full);
    }

    /// The stop-loss veto must lapse when the model itself is retreating.
    ///
    /// Replays intl trade 1 (2026-08-30, real money). NO bought at $0.58 against
    /// a fair value of 0.723; over the next 164s the bid fell to $0.44 while fair
    /// walked 0.723 → 0.710 → 0.677 → 0.666. The arithmetic edge WIDENED the
    /// whole way (+0.166 → +0.196) because the ask was collapsing, so the veto
    /// fired at −13.8%, −19.0% and −20.7% and the position was only closed by the
    /// 2× catastrophic stop at −24.1%, for −$1.06.
    #[test]
    fn stop_veto_lapses_once_the_model_starts_retreating() {
        let baseline = 0.723_f64;
        let limit = crate::config::FAIRVALUE_STOP_VETO_MAX_MODEL_DECAY_PCT
            .to_f64()
            .unwrap();

        // Fair as it actually printed, in order, with the veto verdict we want.
        let walk = [
            (0.723, true,  "at entry — nothing has happened yet"),
            (0.710, true,  "1.8% back: inside noise, veto still legitimate"),
            (0.677, false, "6.4% back: thesis draining, stop must be allowed"),
            (0.666, false, "7.9% back: the reading that closed the real trade"),
        ];
        for (fair, expected, why) in walk {
            assert_eq!(
                FairValueStrategyImpl::veto_allowed_by_model_direction(
                    Some(fair), baseline, limit,
                ),
                expected,
                "fair {fair:.3} vs baseline {baseline:.3} ({why})",
            );
        }
    }

    /// A withdrawn veto must survive the stop FAK that misses.
    ///
    /// `arm_cooldown` clears the entry-fair anchor on every exit EMISSION, but an
    /// emission is not a close: a stop into a collapsing bid can fail to fill,
    /// and that is exactly the book this guard fires on. Without the latch the
    /// next tick falls back to `avg_entry` as the baseline — always below the
    /// true entry fair, because entry requires fair > ask — and the veto
    /// re-engages on the position the strategy just decided to dump.
    /// 2026-09-11 01:50-01:52 ET: fair value near the settle-hold line moved
    /// FairValue's resting take-profit between $0.98 and $0.99 five times in
    /// 13s. Once raised, the hold must stay raised for that position, and a
    /// re-entry on the same token must start from the ordinary target.
    #[test]
    fn the_settle_hold_price_latches_for_the_life_of_a_position() {
        let strat = FairValueStrategyImpl::default();
        let asset = "btc-settle-hold-latch";
        let token = "tok-settle-hold-latch";
        let opened = Utc::now();

        assert!(!strat.settle_hold_for_position(asset, token, opened, false), "no hold before it ever applies");
        assert!(strat.settle_hold_for_position(asset, token, opened, true), "fair crosses the line: raise to $0.99");
        assert!(
            strat.settle_hold_for_position(asset, token, opened, false),
            "fair dipping back under the line must not pull the ask back to the target",
        );
        let reopened = opened + chrono::Duration::seconds(1);
        assert!(!strat.settle_hold_for_position(asset, token, reopened, false), "a new position starts clean");
    }

    #[test]
    fn a_withdrawn_veto_stays_withdrawn_after_a_missed_stop_fill() {
        let strat = FairValueStrategyImpl::default();
        let asset = "btc-veto-latch";
        let token = "tok-veto-latch";
        let opened = Utc::now();

        // Tick 1: fair 0.677 against the 0.723 anchor — retreating, so withdrawn.
        assert_eq!(
            strat.veto_withdrawn_for_position(asset, token, opened, true),
            (true, true),
            "a retreating model must withdraw the veto, and say so once",
        );

        // The stop is emitted, `arm_cooldown` wipes the anchor, the FAK misses.
        // `reversal_baseline` now falls back to avg_entry 0.58, so fair 0.677
        // reads as "holding" and `retreating_now` is false. The latch must not
        // care.
        assert_eq!(
            strat.veto_withdrawn_for_position(asset, token, opened, false),
            (true, false),
            "the withdrawal must survive the anchor being cleared mid-stop-out, \
             and must not re-log on every one of the ~20 ticks per second",
        );

        // A genuine RE-ENTRY on the same token is a new position and starts clean.
        let reopened = opened + chrono::Duration::seconds(1);
        assert_eq!(
            strat.veto_withdrawn_for_position(asset, token, reopened, false),
            (false, false),
            "a new position must not inherit the previous one's withdrawal",
        );
    }

    /// A model that cannot price must not be able to veto a risk control, and an
    /// explicit 0 must restore the old always-veto behavior for anyone who wants
    /// it back.
    #[test]
    fn veto_direction_guard_handles_its_edges() {
        assert!(
            !FairValueStrategyImpl::veto_allowed_by_model_direction(None, 0.72, 0.05),
            "an unpriceable model must not veto a stop",
        );
        assert!(
            FairValueStrategyImpl::veto_allowed_by_model_direction(None, 0.72, 0.0),
            "decay_limit 0 disables the guard entirely, even with no model",
        );
        assert!(
            FairValueStrategyImpl::veto_allowed_by_model_direction(Some(0.40), 0.72, 0.0),
            "decay_limit 0 must not start blocking vetoes it used to allow",
        );
        // A model moving the RIGHT way is the case the veto exists for.
        assert!(
            FairValueStrategyImpl::veto_allowed_by_model_direction(Some(0.80), 0.72, 0.05),
            "a model that has strengthened must still be able to hold the position",
        );
    }

    /// A steady model leaves the base edge in charge; a thrashing one does not.
    ///
    /// Both series below are real shapes from 2026-08-13/14. The quiet one is
    /// the 12AM ET market that the viper held to a +20% take profit; the violent
    /// one is the 1AM ET market where fair(YES) travelled 0.118 → 0.808 in six
    /// minutes and both entries stopped out against a ~10¢ claimed edge.
    #[test]
    fn noise_gate_separates_a_steady_model_from_a_thrashing_one() {
        let min = config::FAIRVALUE_EDGE_NOISE_MIN_SAMPLES;
        let base = config::FAIRVALUE_BASE_EDGE.to_f64().unwrap();

        // Drifting ~0.005 per 15s sample — the whole point of a fair-value model.
        let quiet: Vec<f64> = (0..min + 5).map(|i| 0.85 + i as f64 * 0.005).collect();
        let quiet_noise = FairValueStrategyImpl::fair_noise_from(&quiet, min).unwrap();
        assert!(
            quiet_noise < base,
            "a steadily drifting model must not veto its own base edge (noise {quiet_noise:.3} vs edge {base:.3})"
        );

        // Alternating ±0.15 — the model has no idea, and any "edge" read off it
        // is a coin flip paying two taker fees.
        let violent: Vec<f64> = (0..min + 5).map(|i| if i % 2 == 0 { 0.15 } else { 0.65 }).collect();
        let violent_noise = FairValueStrategyImpl::fair_noise_from(&violent, min).unwrap();
        assert!(
            violent_noise > base,
            "a thrashing model must veto the base edge (noise {violent_noise:.3} vs edge {base:.3})"
        );
    }

    /// The gate blocks rather than waves through while it has too little
    /// history: a freshly rotated market is exactly when the model is least
    /// stable, so an unmeasured edge there is the one least worth taking.
    #[test]
    fn noise_gate_is_closed_during_warmup() {
        let min = config::FAIRVALUE_EDGE_NOISE_MIN_SAMPLES;
        assert!(min >= 3, "a std-dev of successive diffs needs at least three samples");
        let short: Vec<f64> = (0..min - 1).map(|i| 0.5 + i as f64 * 0.001).collect();
        assert_eq!(FairValueStrategyImpl::fair_noise_from(&short, min), None);
        let just_enough: Vec<f64> = (0..min).map(|i| 0.5 + i as f64 * 0.001).collect();
        assert!(FairValueStrategyImpl::fair_noise_from(&just_enough, min).is_some());
    }

    /// Trade 368 (2026-08-15), the trade that motivated the veto, replayed from
    /// the recorded log line at the instant the stop fired:
    ///
    /// ```text
    /// 04:00:28  fair(YES)=0.380 ... no_ask=$0.44 edge=+0.145 | req=0.140
    /// ```
    ///
    /// Entered NO at $0.50, stopped out at $0.44 (−12%) after 206s with 3,800s
    /// still to run — then settled at $1.00. The model read entry-grade edge at
    /// the very moment the price rule was selling, which is exactly the state
    /// the veto exists to catch.
    // Polymarket International replay: the figures are that venue's logged
    // values, so the test prices fees at its rate and runs on its build only.
    #[cfg(feature = "intl_clob")]
    #[test]
    fn model_confirmation_vetoes_the_stop_that_sold_a_winner() {
        let fair_no = 1.0 - 0.380;
        let no_ask = dec!(0.44);
        let req = dec!(0.140);

        let edge = FairValueStrategyImpl::stop_vetoed_by_model(Some(fair_no), no_ask, req, dec!(1.0))
            .expect("model still showed entry-grade edge — the stop must be vetoed");
        // The viper logged +0.145 at 04:00:28, priced at the old 0.072 fee rate;
        // at the rate the venue actually books (0.07) the same state is +0.146.
        assert_eq!(edge.round_dp(3), dec!(0.146));

        // A conservative profile demands 1.5x entry-grade edge and would still
        // have taken this stop — the knob genuinely spans both behaviors.
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(Some(fair_no), no_ask, req, dec!(1.5))
                .is_none()
        );
    }

    /// 2026-09-05, intl, real money. The stop that sold "Bitcoin Up or Down -
    /// September 5, 6AM ET" NO at −22.66% booked `ask=$0.8300 fair=0.776`
    /// against a $0.75 entry, and the market resolved NO. The natural reading
    /// is "fair above entry, thesis intact, the veto should have held". The
    /// veto does not measure fair against entry: it measures the edge at the
    /// ASK, and 0.776 is below 0.83 before fees are even counted. The edge is
    /// −0.077 against a +0.036 requirement (488s left on the balanced taper).
    /// No setting of `fairvalue_stop_model_confirm_frac` can flip a negative
    /// edge, so the knob was not the cause either.
    // Polymarket International replay: the figures are that venue's logged
    // values, so the test prices fees at its rate and runs on its build only.
    #[cfg(feature = "intl_clob")]
    #[test]
    fn the_2026_09_05_stop_could_not_be_vetoed_at_any_confirm() {
        let fair_no = Some(0.776);
        let no_ask = dec!(0.83);
        let req = dec!(0.0363);

        let edge = FairValueStrategyImpl::model_live_edge(fair_no, no_ask)
            .expect("both a model reading and a quoted ask were present");
        // −0.077 as booked at the old 0.072 fee rate; −0.076 at the booked 0.07.
        assert_eq!(edge.round_dp(3), dec!(-0.076));
        assert!(edge < dec!(0), "the veto's edge was negative: fair sat below the ask");

        for confirm in [dec!(0.01), dec!(0.5), dec!(1.0), dec!(1.5)] {
            assert!(
                FairValueStrategyImpl::stop_vetoed_by_model(fair_no, no_ask, req, confirm).is_none(),
                "confirm {confirm} cannot rescue a negative edge",
            );
        }

        // And the ledger now says so in the stop's own reason. (`Decimal`'s
        // precision formatter truncates: −0.0767 prints as −0.076, the same
        // way the production row printed an exact −22.666% as −22.66%.)
        let note = FairValueStrategyImpl::stop_veto_note(
            false, false, dec!(1.0), fair_no, no_ask, req, 0.85, 0.05,
        );
        assert_eq!(note, "veto=edge-0.076<0.036");
    }

    /// The other half of the 2026-09-05 reading. "fair 0.776 > entry 0.75"
    /// is not "the thesis is intact": entry requires fair to clear the ask
    /// PLUS round-trip fees PLUS the horizon-scaled edge, so the smallest fair
    /// that could have opened a NO at $0.75 was about 0.80. At 0.776 the
    /// net edge at the entry's own ask is already below zero — the position
    /// would not have been opened at 0.776, whatever the model-direction
    /// guard made of the decay from the (unrecorded) entry fair.
    // Polymarket International replay: the figures are that venue's logged
    // values, so the test prices fees at its rate and runs on its build only.
    #[cfg(feature = "intl_clob")]
    #[test]
    fn a_fair_above_entry_price_is_not_an_intact_thesis() {
        // At the old 0.072 fee rate this net edge read slightly negative; at the
        // 0.07 the venue actually charges it is +0.0007 — positive, but a
        // twentieth of the smallest edge any profile will enter on.
        let edge_at_entry_ask = FairValueStrategyImpl::model_live_edge(Some(0.776), dec!(0.75))
            .expect("quoted");
        assert!(
            edge_at_entry_ask < dec!(0.015),
            "net of fees, fair 0.776 has no admissible edge at the $0.75 it was bought at: {edge_at_entry_ask}",
        );
        // The floor of every profile's `fairvalue_min_edge` is 0.015; the
        // entry needed at least that on top of fees. Solve for the fair that
        // just clears it: 0.790 at the booked 0.07 fee rate, above the exit
        // reading.
        let smallest_admissible = (776..=820)
            .map(|m| m as f64 / 1000.0)
            .find(|f| {
                FairValueStrategyImpl::model_live_edge(Some(*f), dec!(0.75))
                    .is_some_and(|e| e >= dec!(0.015))
            })
            .expect("some fair below 0.82 admits the entry");
        assert!(smallest_admissible >= 0.79, "was {smallest_admissible}");
    }

    /// Every way the veto can fail to hold gets its own note, so the ledger
    /// never again needs this file to explain a stop.
    #[test]
    fn veto_note_names_each_way_the_veto_can_fail() {
        let n = |cat, wd, confirm, fair, ask| {
            FairValueStrategyImpl::stop_veto_note(cat, wd, confirm, fair, ask, dec!(0.05), 0.80, 0.05)
        };
        assert_eq!(n(true, false, dec!(1), Some(0.9), dec!(0.5)), "veto=n/a(catastrophic)");
        assert_eq!(n(false, true, dec!(1), Some(0.70), dec!(0.5)), "veto=withdrawn(fair 0.700 < 0.760)");
        assert_eq!(n(false, true, dec!(1), None, dec!(0.5)), "veto=withdrawn(no model)");
        assert_eq!(n(false, false, dec!(0), Some(0.9), dec!(0.5)), "veto=off");
        assert_eq!(n(false, false, dec!(1), None, dec!(0.5)), "veto=n/a(no model)");
        assert_eq!(n(false, false, dec!(1), Some(0.9), dec!(1)), "veto=n/a(no ask)");
        // The 2026-08-30 case: the ask-based edge widened as the bid fell,
        // the direction guard withdrew the veto, and the note says which.
        assert_eq!(n(false, true, dec!(1), Some(0.666), dec!(0.50)), "veto=withdrawn(fair 0.666 < 0.760)");
    }

    /// Zero is the escape hatch: the veto disappears and the stop is price-only
    /// again, revertible from Control Tower without a redeploy.
    #[test]
    fn zero_confirm_restores_the_price_only_stop() {
        // An overwhelming edge that would certainly veto at any positive setting.
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(Some(0.95), dec!(0.10), dec!(0.05), dec!(1.0))
                .is_some()
        );
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(Some(0.95), dec!(0.10), dec!(0.05), dec!(0))
                .is_none()
        );
    }

    /// The veto must not fire on a thesis that has actually broken, nor on a
    /// missing model reading or an unquoted book — those all fall through to the
    /// stop, which is the safe direction.
    #[test]
    fn a_broken_thesis_still_stops_out() {
        let req = dec!(0.10);
        // Model has collapsed below the ask: no edge left, take the stop.
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(Some(0.40), dec!(0.55), req, dec!(1.0))
                .is_none()
        );
        // Edge exists but is thinner than entry would require.
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(Some(0.60), dec!(0.55), req, dec!(1.0))
                .is_none()
        );
        // No model reading at all (vol warmup) — never veto on absent evidence.
        assert!(
            FairValueStrategyImpl::stop_vetoed_by_model(None, dec!(0.44), req, dec!(1.0)).is_none()
        );
        // Vaporised / unquoted book.
        for ask in [dec!(0), dec!(1)] {
            assert!(
                FairValueStrategyImpl::stop_vetoed_by_model(Some(0.95), ask, req, dec!(1.0))
                    .is_none()
            );
        }
    }

    /// The floor level is a runtime knob because the profiles disagree on it
    /// (5.0e-5 / 4.2e-5 / 3.5e-5) and an image bakes only one profile's
    /// constants. Whatever the knob says is the full-strength floor, and a value
    /// typed below the absolute backstop still gets the backstop.
    #[test]
    fn floor_level_follows_the_knob_and_never_drops_below_the_backstop() {
        let abs = config::FAIRVALUE_ABSOLUTE_MIN_SIGMA_PER_SQRT_SEC;
        assert_eq!(FairValueStrategyImpl::sigma_floor(3.5e-5, 0, 1224), 3.5e-5);
        assert_eq!(FairValueStrategyImpl::sigma_floor(5.0e-5, 600, 1224), 5.0e-5);
        assert_eq!(FairValueStrategyImpl::sigma_floor(0.0, 0, 1224), abs);
        assert_eq!(FairValueStrategyImpl::sigma_floor(-1.0, 600, 5000), abs);
    }

    /// Setting the knob to zero restores the old unconditional floor, so the
    /// change can be reverted live without a redeploy.
    #[test]
    fn zero_horizon_restores_the_unconditional_floor() {
        let full = config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC;
        for secs_left in [60_i64, 932, 100_000] {
            assert_eq!(FairValueStrategyImpl::sigma_floor(full, 0, secs_left), full);
        }
    }

    /// Side-adjusted OBI, matching the gate in `evaluate_entry`: an empty book
    /// must read as maximally adverse rather than neutral.
    fn side_obi(bid_depth: Decimal, ask_depth: Decimal) -> Decimal {
        let total = bid_depth + ask_depth;
        if total > dec!(0) { (bid_depth - ask_depth) / total } else { dec!(-1) }
    }

    /// The 2026-08-16 1PM BTC loss: bought YES at $0.50 into a book that was
    /// essentially all offers (OBI −0.999), then the catastrophic stop filled at
    /// −30% against a nominal 12% stop, because there was nothing to sell into.
    /// The block must reject exactly that entry.
    #[test]
    fn obi_block_rejects_the_all_offer_book_that_caused_the_2026_08_16_loss() {
        let block = config::FAIRVALUE_OBI_ADVERSE_BLOCK;

        // Reconstructed from entry_signals: obi_yes = -0.9991 on the YES side.
        let observed = dec!(-0.9991);
        assert!(observed < block, "the incident's book must be rejected: {observed} !< {block}");

        // A book with no depth on either side is the worst case, not a neutral one.
        assert_eq!(side_obi(dec!(0), dec!(0)), dec!(-1));
        assert!(side_obi(dec!(0), dec!(0)) < block);

        // A balanced book passes; a mildly offer-heavy one still passes, so the
        // gate does not quietly become a "only trade bid-heavy books" filter.
        assert!(side_obi(dec!(100), dec!(100)) >= block, "balanced book must pass");
        assert!(side_obi(dec!(40), dec!(60)) >= block, "mildly offer-heavy book must pass");

        // The threshold itself must stay in the meaningful range: OBI is bounded
        // to [-1, 1], so a block outside it is either inert or blocks everything.
        assert!(block > dec!(-1) && block < dec!(0), "block {block} must be a real veto");
    }

    /// Percentage stops need to span more than a tick to mean anything, and the
    /// round-trip fee is `14·(1−p)%` of entry price — both argue against the
    /// cheap tail. Trade 355 entered at 11¢, where a 12% stop is 1.3 ticks.
    #[test]
    fn min_entry_price_keeps_the_stop_clear_of_tick_noise() {
        let min_entry = config::FAIRVALUE_MIN_ENTRY_PRICE.to_f64().unwrap();
        let stop = config::FAIRVALUE_STOP_LOSS_PERCENT.to_f64().unwrap();
        let tick = 0.01_f64;
        let ticks = min_entry * stop / tick;
        assert!(ticks >= 2.5, "stop is only {ticks:.1} ticks wide at the minimum entry price");
        // And the round-trip toll must stay under the take-profit target.
        let toll = 2.0 * crate::venues::taker_fee_rate().to_f64().unwrap() * (1.0 - min_entry);
        let tp = config::FAIRVALUE_TARGET_PROFIT_PERCENT.to_f64().unwrap();
        assert!(toll < tp, "round-trip toll {toll:.3} must leave something under a {tp:.2} TP");
    }

    /// A stop-out that is re-emitted while its exit retries must count once.
    ///
    /// Reproduces 2026-08-13 on the 4PM BTC market: the catastrophic stop's FAK
    /// missed at $0.33 with no buyers, so the position correctly stayed in the
    /// map. Dispatch was then throttled for `EXIT_RETRY_COOLDOWN_SECS` (5s)
    /// while `evaluate_exit` kept firing at the 50ms patrol tick, driving
    /// `sl_counts` from 1 to 101 and emitting 100 breaker WARNs in five seconds
    /// — against a configured limit of 2.
    #[test]
    fn a_retried_stop_out_counts_once_not_once_per_tick() {
        let strat = FairValueStrategyImpl::new();
        let asset = "TEST-SL-RETRY";
        let (token, condition) = ("tok-4pm", "cond-4pm");
        let opened_at = Utc::now();

        // First emission counts.
        assert_eq!(
            strat.count_stop_loss_once(asset, token, opened_at, condition),
            Some(1),
        );
        // 100 re-emissions over the retry window must all be suppressed.
        for _ in 0..100 {
            assert_eq!(
                strat.count_stop_loss_once(asset, token, opened_at, condition),
                None,
                "a retried exit is the same stop-out"
            );
        }
        // The dedupe must have counted exactly one stop-out, whatever the
        // profile's breaker limit happens to be.
        assert_eq!(
            strat.count_stop_loss_once(asset, token, opened_at + chrono::Duration::seconds(1), condition),
            Some(2),
            "only the first emission was deduped"
        );
    }

    /// A genuine second stop-out on the same token must still count — the
    /// dedupe keys on the position's open instant, not the token alone, so
    /// re-entering a market and stopping again trips the breaker as designed.
    #[test]
    fn a_re_entered_position_counts_again() {
        let strat = FairValueStrategyImpl::new();
        let asset = "TEST-SL-REENTRY";
        let (token, condition) = ("tok-5pm", "cond-5pm");

        let first = Utc::now();
        let second = first + chrono::Duration::seconds(600); // re-entry later
        assert_eq!(strat.count_stop_loss_once(asset, token, first, condition), Some(1));
        assert_eq!(strat.count_stop_loss_once(asset, token, first, condition), None);
        assert_eq!(
            strat.count_stop_loss_once(asset, token, second, condition),
            Some(2),
            "a new position on the same token is a new stop-out"
        );
        assert!(
            2 >= crate::helpers::dynamic_config::DynamicConfig::default().fairvalue_max_stop_losses_per_market,
            "breaker trips no later than the second stop-out"
        );
    }

    /// The breaker is per market: stop-outs on one condition_id must not bleed
    /// into another's count.
    #[test]
    fn stop_loss_counts_are_scoped_per_market() {
        let strat = FairValueStrategyImpl::new();
        let asset = "TEST-SL-SCOPE";
        let now = Utc::now();
        assert_eq!(strat.count_stop_loss_once(asset, "tok-a", now, "cond-a"), Some(1));
        assert_eq!(strat.count_stop_loss_once(asset, "tok-b", now, "cond-b"), Some(1));
    }

    #[test]
    fn unavailable_edge_sentinel_is_formattable() {
        let s = format!("{:+.3}", NO_EDGE);
        assert!(!s.is_empty());
        // Must still sort below every real edge, which lives in [-1.0, 1.0].
        assert!(NO_EDGE < dec!(-1));
    }

    /// The coin-flip floor must reject the two entries that actually lost money
    /// on 2026-08-10, and must not depend on time to expiry.
    #[test]
    fn coin_flip_floor_rejects_the_real_losing_entries() {
        // (d_sigma, secs_left) as logged at entry. Both were >25 min from expiry,
        // so the endgame pin guard (600s) could not see either one.
        for (d_sigma, secs_left) in [(0.20_f64, 1578_i64), (0.07, 2477)] {
            let endgame_pin = secs_left < config::FAIRVALUE_PIN_GUARD_SECS
                && d_sigma.abs() < config::FAIRVALUE_PIN_MIN_SIGMA;
            let coin_flip = d_sigma.abs() < config::FAIRVALUE_MIN_ABS_SIGMA;
            assert!(!endgame_pin, "endgame guard should not fire at T={secs_left}s");
            assert!(coin_flip, "coin-flip floor must reject d={d_sigma}σ");
        }
    }

    /// A settlement snipe — the strategy's whole reason for a wide price band —
    /// must survive the new floor.
    #[test]
    fn coin_flip_floor_admits_high_conviction_entries() {
        let d_sigma = 2.5_f64;
        assert!(d_sigma.abs() >= config::FAIRVALUE_MIN_ABS_SIGMA);
    }

    #[test]
    fn entry_size_is_raised_to_the_venue_minimum_and_refused_past_the_cap() {
        let size = |trade: Decimal, ask: Decimal, min: Decimal, room: Decimal| {
            FairValueStrategyImpl::entry_shares(trade, dec!(1.10), ask, min, room)
        };
        // Trade 25 (aggressive $6 at $0.86) bought 6.34 shares: already above the minimum.
        assert_eq!(size(dec!(6), dec!(0.86), dec!(5), dec!(12)), Ok(dec!(6.34)));
        // Balanced $4 at $0.60 is 6.06 shares, and at $0.72 still 5.05: unchanged.
        assert_eq!(size(dec!(4), dec!(0.60), dec!(5), dec!(8)), Ok(dec!(6.06)));
        assert_eq!(size(dec!(4), dec!(0.72), dec!(5), dec!(8)), Ok(dec!(5.05)));
        // $0.727 is the last cent-rounded ask above the line: 5.001 shares, rounded to exactly 5.
        assert_eq!(size(dec!(4), dec!(0.727), dec!(5), dec!(8)), Ok(dec!(5)));
        // Balanced $4 at trade 25's $0.86 is 4.23 shares, which the venue refuses: raised to 5.
        assert_eq!(size(dec!(4), dec!(0.86), dec!(5), dec!(8)), Ok(dec!(5)));
        // Every ask from $0.73 to $0.98 is placeable at the balanced $4 inside its $8 cap.
        for cents in 73..=98 {
            assert_eq!(size(dec!(4), Decimal::new(cents, 2), dec!(5), dec!(8)), Ok(dec!(5)), "ask {cents}");
        }
        // Refused when the floored order does not fit: 5 x $0.86 x 1.10 = $4.73 against $4 of room.
        assert!(size(dec!(4), dec!(0.86), dec!(5), dec!(4)).is_err());
        // A venue whose minimum is one contract (Kalshi, Polymarket US) sizes as before.
        assert_eq!(size(dec!(4), dec!(0.86), dec!(1), dec!(8)), Ok(dec!(4.22)));
        // No usable ask.
        assert!(size(dec!(4), dec!(0), dec!(5), dec!(8)).is_err());
        assert!(size(dec!(4), dec!(1), dec!(5), dec!(8)).is_err());
    }

    /// Edge must be charged both legs' fees, so the hurdle is strictly higher
    /// than the old entry-only calculation.
    #[test]
    fn edge_is_net_of_round_trip_fees() {
        // Trade #6: fair(YES)=0.581, ask $0.36.
        let fair = dec!(0.581);
        let ask = dec!(0.36);
        let entry_only = fair - ask - FairValueStrategyImpl::fee_frac(ask);
        let round_trip = entry_only - FairValueStrategyImpl::fee_frac(fair);
        assert!(round_trip < entry_only, "round-trip hurdle must exceed entry-only");
        // The exit fee is material, not a rounding artifact.
        assert!(entry_only - round_trip > dec!(0.01));
    }

    /// The entry gate must charge the fee the venue actually books. FairValue
    /// once priced fees at its own 0.072 while every venue booked P&L at another
    /// rate (0.07 on Polymarket International and Kalshi, 0.06 on Polymarket
    /// US), so the gate and the ledger disagreed about every trade.
    #[test]
    fn fee_frac_matches_the_rate_the_venue_books() {
        let rate = crate::venues::taker_fee_rate();
        #[cfg(feature = "intl_clob")]
        assert_eq!(rate, config::INTL_TAKER_FEE_RATE);
        #[cfg(feature = "us_retail")]
        assert_eq!(rate, config::US_TAKER_FEE_RATE);
        #[cfg(feature = "kalshi")]
        assert_eq!(rate, dec!(0.07));
        for p in [dec!(0.05), dec!(0.36), dec!(0.50), dec!(0.78), dec!(0.95)] {
            assert_eq!(FairValueStrategyImpl::fee_frac(p), rate * p * (dec!(1) - p), "at ${p}");
        }
        // Resolved prices carry no fee.
        assert_eq!(FairValueStrategyImpl::fee_frac(dec!(0)), dec!(0));
        assert_eq!(FairValueStrategyImpl::fee_frac(dec!(1)), dec!(0));
    }

    /// Guards the whole diagnostic line, not just the constant — this is the
    /// exact format string and argument shape that panicked.
    #[test]
    fn diagnostic_line_renders_with_both_edges_unavailable() {
        let line = format!(
            " FairValue: fair(YES)={:.3} (d={:+.2}σ, σ/√s={:.2e}, T={}s) | yes_ask=${:.2} edge={:+.3} | no_ask=${:.2} edge={:+.3} | req={:.3}{}",
            0.5_f64, 0.0_f64, 5.0e-5_f64, 2598_i64,
            dec!(0), NO_EDGE, dec!(0), NO_EDGE, dec!(0.12), "",
        );
        assert!(line.contains("FairValue"));
    }
}

#[cfg(test)]
mod entry_book_tests {
    use super::*;
    use crate::state::PositionMap;
    use crate::helpers::dynamic_config::DynamicConfig;
    use crate::venues::core::MarketId;
    use chrono::Utc;
    use rust_decimal_macros::dec;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    fn market(yes: &str, no: &str, name: &str, cid: &str) -> MarketConfig {
        MarketConfig {
            yes_token: MarketId::new(yes), no_token: MarketId::new(no),
            market_name: name.to_string(),
            market_close_time: Some(Utc::now() + chrono::Duration::hours(1)),
            strike_price: Some(dec!(65000)), window_secs: Some(3600), is_neg_risk: false,
            condition_id: cid.to_string(), yes_fee_bps: 0, no_fee_bps: 0,
        }
    }

    /// A book with the given YES depths (touch AND whole-book set alike, so the
    /// source knob cannot mask the test).
    fn book(yes_bid_depth: Decimal, yes_ask_depth: Decimal) -> MarketSnapshot {
        MarketSnapshot {
            yes_bid: dec!(0.59), yes_bid_depth,
            yes_ask: dec!(0.61), yes_ask_depth,
            no_bid: dec!(0.39), no_bid_depth: dec!(100),
            no_ask: dec!(0.41), no_ask_depth: dec!(100),
            yes_bid_depth_total: yes_bid_depth, yes_ask_depth_total: yes_ask_depth,
            no_bid_depth_total: dec!(100), no_ask_depth_total: dec!(100),
            oracle_price: dec!(65000),
            velocity: dec!(0), velocity_1s: dec!(0), acceleration: dec!(0),
            funding_rate: dec!(0), oracle_drift_60m: dec!(0),
            oracle_drift_10m: dec!(0), hist_vol: dec!(0.003),
            institutional_pulse: dec!(0), tide_coherence: dec!(0),
            tradfi_velocity: dec!(0), macro_coherence: dec!(0),
            vix_proxy: dec!(0), vix_velocity: dec!(0),
            oi_delta_pct: dec!(0), cvd_ratio: dec!(1),
            secs_to_expiry: 3600, timestamp: Utc::now(),
        }
    }

    fn ctx(hourly: MarketSnapshot, maker: MarketSnapshot) -> StrategyContext {
        StrategyContext {
            market_class: None,
            has_price_feed: true,
            squadron_id: "btc-open".to_string(),
            market: market("h-yes", "h-no", "Bitcoin Up or Down - September 2, 5PM ET", "cid-hourly"),
            snapshot: hourly,
            positions: Arc::new(Mutex::new(PositionMap::new())),
            session_pnl: dec!(0), starting_collateral: dec!(100),
            available_collateral: dec!(100),
            crypto_filter: "btc".to_string(),
            market_started_at: Utc::now(),
            maker_snapshot: Some(maker),
            maker_market: Some(market("m-yes", "m-no", "Bitcoin Up or Down - September 2, 12:00PM-4:00PM ET", "cid-maker")),
            ultra_market: None, ultra_snapshot: None,
            dynamic_config: Arc::new(DynamicConfig::default()),
            arb_market_lockouts: None,
            sports: None,
        }
    }

    /// The veto must measure the book the entry is priced from. Here the
    /// hourly book is bid-supported (YES OBI +0.14 — the whole-book reading
    /// from the 2026-09-02 heartbeat) while the maker book is all offers
    /// (OBI −1). With the maker venue selected, the veto must see −1 and
    /// block; reading `ctx.snapshot` would have seen +0.14 and admitted a buy
    /// into a market with no bid at all.
    #[test]
    fn the_obi_veto_reads_the_book_the_entry_prices_from() {
        let c = ctx(book(dec!(200), dec!(150)), book(dec!(0), dec!(150)));
        let block = DynamicConfig::default().fairvalue_obi_adverse_block;

        let (m, snap) = entry_book(&c, false);
        assert_eq!(m.condition_id, "cid-maker", "prefer_hourly=false selects the maker venue");
        let gated = side_obi_of(snap, true, false);
        assert_eq!(gated, dec!(-1), "the maker book has no YES bid");
        assert!(gated < block, "the veto must block on the book being bought");

        let hourly_obi = side_obi_of(&c.snapshot, true, false);
        assert!(hourly_obi > block, "the hourly book would have admitted it — that was the bug");

        let (m, _) = entry_book(&c, true);
        assert_eq!(m.condition_id, "cid-hourly", "prefer_hourly=true with a viable hourly selects the hourly");
    }

    /// The 2026-09-05 stop, driven through the real exit path: NO bought at
    /// $0.75, the hourly book reading bid $0.58 / ask $0.83 with 304 at the
    /// touch, snapshot four minutes old. The stop fires (no model reading here
    /// means no veto, which is the safe direction), and the reason must now
    /// carry the snapshot's age and the veto's verdict alongside the book —
    /// the two figures the incident could not be settled without.
    #[tokio::test]
    async fn a_stop_reason_records_the_snapshot_age_and_the_veto_verdict() {
        use crate::state::Position;

        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.58); hourly.no_bid_depth = dec!(304);
        hourly.no_ask = dec!(0.83); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.17); hourly.yes_ask = dec!(0.42);
        hourly.timestamp = Utc::now() - chrono::Duration::seconds(240);

        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        // Globals are keyed by asset: a private key keeps this run's stop
        // count and cooldown out of every other test's.
        c.crypto_filter = "btc-0905-stop-reason".to_string();
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_stop_loss_pct = dec!(0.12);
        dc.fairvalue_stop_model_confirm_frac = dec!(1.0);
        dc.fairvalue_stop_veto_max_model_decay_pct = dec!(0.05);
        c.dynamic_config = Arc::new(dc);

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(600);
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
            Position {
                shares: dec!(7.09), avg_entry: dec!(0.75), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.yes_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.0957),
            },
        );

        let strat = FairValueStrategyImpl::default();
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { params, reason, .. } = sig else {
            panic!("a −22.66% mark past the min hold must stop out, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.58), "the stop sells at the bid it was marked against");
        assert!(reason.starts_with("FairValueSL: bid=$0.5800, loss=-22.6"), "{reason}");
        assert!(reason.contains("ask=$0.8300 spread=$0.25 bid_depth=304 fair=n/a"), "{reason}");
        // Age is read at evaluation time; allow the test its own few seconds.
        let age: i64 = reason
            .split(" age=").nth(1).and_then(|s| s.split('s').next()).and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("no age field in {reason}"));
        assert!((240..245).contains(&age), "age={age} in {reason}");
        assert!(reason.ends_with(" veto=withdrawn(no model)"), "{reason}");
    }

    /// The line above which the take-profit is a price that does not exist:
    /// 1/(1 + TP), $0.8333 at 20%. Both live entries in the zone (#2 at $0.93,
    /// #4 at $0.92) are in; the cheap-tail entries are out.
    #[test]
    fn the_take_profit_is_unreachable_above_one_over_one_plus_tp() {
        let tp = dec!(0.20);
        assert!(FairValueStrategyImpl::tp_unreachable(dec!(0.92), tp));
        assert!(FairValueStrategyImpl::tp_unreachable(dec!(0.93), tp));
        assert!(FairValueStrategyImpl::tp_unreachable(dec!(0.8334), tp));
        assert!(!FairValueStrategyImpl::tp_unreachable(dec!(0.83), tp));
        assert!(!FairValueStrategyImpl::tp_unreachable(dec!(0.75), tp));
        assert!(!FairValueStrategyImpl::tp_unreachable(dec!(0.20), tp));
        // The boundary moves with the knob that creates it.
        assert!(FairValueStrategyImpl::tp_unreachable(dec!(0.95), dec!(0.06)));
        assert!(!FairValueStrategyImpl::tp_unreachable(dec!(0.92), dec!(0.06)));
    }

    /// The EV test at the moment trade #4 stopped out: bid $0.78, model 0.846.
    /// Net proceeds $0.768 are below what the model says settlement is worth,
    /// so hold. Once the model has given up more than the market has, sell.
    /// No model reading is no opinion.
    #[test]
    fn the_snipe_exit_holds_while_the_model_is_worth_more_than_the_bid() {
        assert_eq!(FairValueStrategyImpl::settle_snipe_exit(Some(0.846), dec!(0.78)), None);
        // Endgame: model 0.999 against a $0.99 bid — hold for the fee-free $1.00.
        assert_eq!(FairValueStrategyImpl::settle_snipe_exit(Some(0.999), dec!(0.99)), None);
        // Thesis gone: model 0.60 against a $0.78 bid — the market overpays, sell.
        let net = FairValueStrategyImpl::settle_snipe_exit(Some(0.60), dec!(0.78))
            .expect("a model below the fee-net bid must sell");
        assert_eq!(net, dec!(0.78) - FairValueStrategyImpl::fee_frac(dec!(0.78)));
        // The same rule is the take-profit: a $0.99 bid against a 0.95 model.
        assert!(FairValueStrategyImpl::settle_snipe_exit(Some(0.95), dec!(0.99)).is_some());
        assert_eq!(FairValueStrategyImpl::settle_snipe_exit(None, dec!(0.78)), None);
        assert_eq!(FairValueStrategyImpl::settle_snipe_exit(Some(0.10), dec!(0)), None);
    }

    /// Seed the per-asset vol sampler so `fair_prob_for_side` can price: the
    /// samples are flat enough that the σ floor binds, which makes the fair
    /// value a pure function of spot, strike and time.
    fn seed_flat_vol(asset: &str) {
        let mut samples = globals(asset).vol_samples.lock().unwrap();
        samples.clear();
        let now = Instant::now();
        let n = config::FAIRVALUE_MIN_VOL_SAMPLES + 5;
        for i in 0..n {
            let age = std::time::Duration::from_secs((config::FAIRVALUE_VOL_SAMPLE_SECS * (n - i) as u64).max(1));
            let px = 65000.0 + if i % 2 == 0 { 0.01 } else { -0.01 };
            samples.push_back((now.checked_sub(age).unwrap_or(now), px));
        }
    }

    /// Seed the per-asset vol sampler with a series whose realized σ is exactly
    /// `sigma` per √s: log returns alternating ±σ·√(sample spacing) around
    /// `spot` have that standard deviation and a zero mean.
    fn seed_vol(asset: &str, spot: f64, sigma: f64) {
        let mut samples = globals(asset).vol_samples.lock().unwrap();
        samples.clear();
        let now = Instant::now();
        let n = config::FAIRVALUE_MIN_VOL_SAMPLES + 5 - (config::FAIRVALUE_MIN_VOL_SAMPLES + 5) % 2 + 1;
        let step = sigma * (config::FAIRVALUE_VOL_SAMPLE_SECS as f64).sqrt();
        for i in 0..n {
            let age = std::time::Duration::from_secs(config::FAIRVALUE_VOL_SAMPLE_SECS * (n - i) as u64);
            let px = spot * if i % 2 == 0 { 1.0 } else { step.exp() };
            samples.push_back((now.checked_sub(age).unwrap_or(now), px));
        }
    }

    /// Real-money trade of 2026-09-10, 5PM ET: YES bought at $0.20 on a fair value
    /// of 0.280, 1224s to expiry, spot $78.71 under the strike, σ priced at the
    /// compile-time 5.0e-5 floor while realized vol ran about 2.4e-5. It stopped
    /// out for -$1.45. Lowering the `fairvalue_min_sigma_per_sqrt_sec` knob to
    /// 3.5e-5 left the same failure in place for a quieter hour (2026-09-12,
    /// 4PM ET), so the longshot is now priced at the realized σ whatever the
    /// knob says. The knob still has to reach the pricing path, and it does on
    /// the favorite's side, which is where the floor is conservative.
    #[test]
    fn the_2026_09_10_tail_entry_is_priced_at_realized_vol_and_the_knob_prices_the_favorite() {
        let asset = "btc-floor-knob-2026-09-10";
        seed_vol(asset, 77189.37, 2.41e-5);
        let mut hourly = book(dec!(200), dec!(150));
        hourly.oracle_price = dec!(77189.37);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        c.market.strike_price = Some(dec!(77268.08));
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(1224));

        let strat = FairValueStrategyImpl::default();
        let fair = |yes: bool, floor: f64| strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, yes, floor, 0, 1.0)
            .expect("the seeded sampler must let the model price");
        for floor in [5.0e-5, 3.5e-5] {
            let yes = fair(true, floor);
            assert!((yes - 0.113).abs() < 0.005,
                "fair(YES)={yes} at floor {floor}: the longshot must be the realized-vol 0.113, not the floor's 0.280 or 0.203");
        }
        let at_baked_floor = fair(false, 5.0e-5);
        assert!((at_baked_floor - 0.720).abs() < 0.005, "fair(NO)={at_baked_floor}: the favorite keeps the floored price");
        let at_aggressive_floor = fair(false, 3.5e-5);
        assert!((at_aggressive_floor - 0.797).abs() < 0.005, "fair(NO)={at_aggressive_floor}: the knob must still move the favorite");
    }

    /// Real-money trade of 2026-09-12, 4PM ET, through the real pricing path:
    /// NO bought at $0.21 with spot $49 over the strike, 1,195 s left, the
    /// floor at 3.48e-5 and realized σ 1.67e-5. The floor priced the NO at
    /// 0.300 and the entry saw a +0.063 edge; at the realized σ it is 0.136,
    /// under the ask.
    #[test]
    fn the_2026_09_12_longshot_no_is_priced_at_realized_vol() {
        let asset = "btc-longshot-2026-09-12";
        seed_vol(asset, 77164.01, 1.67e-5);
        let mut hourly = book(dec!(200), dec!(150));
        hourly.oracle_price = dec!(77164.01);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        c.market.strike_price = Some(dec!(77115.00));
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(1195));

        let strat = FairValueStrategyImpl::default();
        let fair = |yes: bool| strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, yes, 3.5e-5, 600, 1.0)
            .expect("the seeded sampler must let the model price");
        let no = fair(false);
        assert!((no - 0.136).abs() < 0.005, "fair(NO)={no}: the floor priced it 0.300");
        let yes = fair(true);
        assert!((yes - 0.701).abs() < 0.005, "fair(YES)={yes}: the favorite keeps the floored price");
    }

    /// E05: the settlement-hold thresholds are operator knobs, not constants, so
    /// changing them must change what the viper does. Same position, same book,
    /// same model reading — only the `DynamicConfig` values move. Compiling
    /// against `dc` proves nothing on its own; this drives the real exit path and
    /// watches the decision flip.
    #[tokio::test]
    async fn the_settlement_hold_knobs_change_the_exit_decision() {
        use crate::state::Position;

        fn position(c: &StrategyContext, opened: DateTime<Utc>) -> Position {
            Position {
                shares: dec!(5), avg_entry: dec!(0.80), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.no_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.02),
            }
        }
        // Each case runs under its own asset. The settle-hold latch lives in a
        // per-asset global keyed by token, not in the strategy instance, so
        // sharing one asset would carry the first case's raised $0.99 into the
        // next and every assertion would pass without the knob doing anything.
        //
        // Bid $0.94 on a $0.80 entry is +17.5%: under the 20% target, so rule 1
        // stays quiet and the position rests an ask. Held, the ask is $0.99;
        // not held, it is the ordinary target $0.96. That gap is the observable.
        async fn resting_ask(asset: &str, tweak: impl FnOnce(&mut DynamicConfig)) -> Option<Decimal> {
            seed_flat_vol(asset);
            let mut hourly = book(dec!(200), dec!(150));
            hourly.yes_bid = dec!(0.94); hourly.yes_bid_depth = dec!(50);
            hourly.yes_ask = dec!(0.95);
            hourly.no_bid = dec!(0.05); hourly.no_ask = dec!(0.06);
            let mut c = ctx(hourly, book(dec!(100), dec!(100)));
            c.crypto_filter = asset.to_string();
            c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(300));
            c.snapshot.oracle_price = dec!(65110);

            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_resting_tp_enabled = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.15);
            dc.fairvalue_settle_snipe_hold = true;
            dc.fairvalue_sigma_floor_horizon_secs = 0;
            dc.fairvalue_min_sigma_per_sqrt_sec = dec!(0.000042);
            dc.fairvalue_model_reversal_decay_pct = dec!(0.90);
            tweak(&mut dc);
            c.dynamic_config = Arc::new(dc);

            let key = PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", c.market.yes_token.clone());
            let held = Utc::now() - chrono::Duration::seconds(100);
            c.positions.lock().await.insert(key, position(&c, held));

            let strat = FairValueStrategyImpl::default();
            match strat.evaluate_exit(&c).await.expect("exit evaluation runs") {
                StrategySignal::MakerRestingExit { params, .. } => Some(params.price),
                _ => None,
            }
        }

        // Defaults: 300s left is inside the 600s window and the model clears
        // 0.90, so the position holds for settlement and rests at $0.99.
        assert_eq!(
            resting_ask("btc-settle-knob-default", |_| {}).await, Some(dec!(0.99)),
            "default knobs should hold for settlement",
        );

        // Demand near-certainty instead. Nothing else moves, and the same model
        // reading no longer earns the hold, so the ask drops to the target.
        assert_eq!(
            resting_ask("btc-settle-knob-prob", |dc| dc.fairvalue_settle_hold_min_prob = dec!(0.999)).await,
            Some(dec!(0.96)),
            "raising Settlement Hold Confidence must end the hold",
        );

        // Same again through the window rather than the probability: with 60s of
        // hold window and 300s left, the position is outside it.
        assert_eq!(
            resting_ask("btc-settle-knob-window", |dc| dc.fairvalue_settle_hold_secs = 60).await,
            Some(dec!(0.96)),
            "narrowing Settlement Hold Window must end the hold",
        );
    }

    /// E05: the endgame bail-out reads its window and its confidence from the
    /// operator knobs. At 300s left the default 120s window keeps the bail-out
    /// out of the way; widening it past the time remaining arms it.
    #[tokio::test]
    async fn the_endgame_bail_knobs_arm_and_disarm_the_bail_out() {
        use crate::state::Position;

        let asset = "btc-endgame-bail-knobs";
        seed_flat_vol(asset);

        // Bid $0.40 on a $0.80 entry: deep underwater, and the model is weak, so
        // the bail-out fires the moment its window covers the time remaining.
        let mut hourly = book(dec!(200), dec!(150));
        hourly.yes_bid = dec!(0.40); hourly.yes_bid_depth = dec!(50);
        hourly.yes_ask = dec!(0.42);
        hourly.no_bid = dec!(0.58); hourly.no_ask = dec!(0.60);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(300));
        c.snapshot.oracle_price = dec!(64900);

        let base = || {
            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.90);   // keep rule 4 out of the way
            dc.fairvalue_settle_snipe_hold = false;
            dc.fairvalue_resting_tp_enabled = false;
            dc.fairvalue_sigma_floor_horizon_secs = 0;
            dc.fairvalue_min_sigma_per_sqrt_sec = dec!(0.000042);
            dc.fairvalue_model_reversal_decay_pct = dec!(0.99);
            dc
        };

        let strat = FairValueStrategyImpl::default();
        let key = PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", c.market.yes_token.clone());
        // Held 30s, deliberately under the 60s that rule 2 (model reversal)
        // requires. On this book the model has collapsed, so rule 2 would exit
        // first and the bail-out under test would never be reached.
        let opened = Utc::now() - chrono::Duration::seconds(30);
        c.positions.lock().await.insert(key.clone(), Position {
            shares: dec!(5), avg_entry: dec!(0.80), opened_at: opened,
            close_time: c.market.market_close_time,
            market_name: c.market.market_name.clone(),
            pair_token_id: c.market.no_token.clone(),
            fill_confirmed_at: Some(opened), paired_leg_token_id: None,
            entry_fee: dec!(0.02),
        });

        // 300s left against the default 120s window: the bail-out cannot fire.
        c.dynamic_config = Arc::new(base());
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        if let StrategySignal::Exit { reason, .. } = &sig {
            assert!(!reason.starts_with("FairValueBail"), "bail fired outside its window: {reason}");
        }

        // Widen the window past the time remaining and it arms.
        let mut dc = base();
        dc.fairvalue_bail_secs = 600;
        c.dynamic_config = Arc::new(dc);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { reason, .. } = sig else {
            panic!("widening Endgame Bail Window must arm the bail-out, got {sig:?}");
        };
        assert!(reason.starts_with("FairValueBail"), "{reason}");

        // Inside that same window, a bail confidence of zero disarms it again:
        // no model reading can fall below zero.
        let mut dc = base();
        dc.fairvalue_bail_secs = 600;
        dc.fairvalue_bail_prob = dec!(0);
        c.dynamic_config = Arc::new(dc);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        if let StrategySignal::Exit { reason, .. } = &sig {
            assert!(!reason.starts_with("FairValueBail"), "bail fired at zero confidence: {reason}");
        }
    }

    /// 2026-09-11 01:50-01:52 ET, driven through the real exit path. Fair value
    /// hovering at the settle-hold line moved FairValue's resting take-profit
    /// between the target and $0.99, and every move was a cancel-and-replace.
    /// Once raised, the resting ask must stay at $0.99 for that position. The
    /// latch must NOT reach rule 1: a held position whose bid clears the target
    /// while its model collapses still takes the taker take-profit, because rule
    /// 1's hold skips every hard exit and latching it would leave nothing armed.
    #[tokio::test]
    async fn the_settle_hold_ask_latches_without_disarming_the_taker_take_profit() {
        use crate::state::Position;

        fn position(c: &StrategyContext, opened: DateTime<Utc>) -> Position {
            Position {
                shares: dec!(5), avg_entry: dec!(0.80), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.no_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.02),
            }
        }
        fn resting_price(sig: &StrategySignal) -> Option<Decimal> {
            match sig {
                StrategySignal::MakerRestingExit { params, .. } => Some(params.price),
                _ => None,
            }
        }

        let asset = "btc-settle-hold-latch-exit-path";
        seed_flat_vol(asset);

        // Bid $0.94 against a $0.80 entry is +17.5%: under the 20% target, so
        // rule 1 stays quiet and the position rests an ask (target $0.96).
        let mut hourly = book(dec!(200), dec!(150));
        hourly.yes_bid = dec!(0.94); hourly.yes_bid_depth = dec!(50);
        hourly.yes_ask = dec!(0.95);
        hourly.no_bid = dec!(0.05); hourly.no_ask = dec!(0.06);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        // Five minutes left: inside the settle-hold window, outside the endgame bail.
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(300));
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_resting_tp_enabled = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_settle_snipe_hold = true;
        dc.fairvalue_sigma_floor_horizon_secs = 0;
        dc.fairvalue_min_sigma_per_sqrt_sec = dec!(0.000042);
        // Wide enough that the entry-relative reversal (rule 2) stays out of the way.
        dc.fairvalue_model_reversal_decay_pct = dec!(0.90);
        c.dynamic_config = Arc::new(dc);

        let strat = FairValueStrategyImpl::default();
        let key = PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", c.market.yes_token.clone());
        let fair_yes = |c: &StrategyContext| strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, true, 4.2e-5, 0, 1.0)
            .expect("the seeded sampler must let the model price");

        // Fair clears the line: the resting ask is raised to $0.99.
        let held = Utc::now() - chrono::Duration::seconds(100);
        c.positions.lock().await.insert(key.clone(), position(&c, held));
        c.snapshot.oracle_price = dec!(65110);
        assert!(fair_yes(&c) >= config::FAIRVALUE_SETTLE_HOLD_MIN_PROB, "fair={}", fair_yes(&c));
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert_eq!(resting_price(&sig), Some(dec!(0.99)), "{sig:?}");

        // Fair flickers back under the line: the ask stays where it is.
        c.snapshot.oracle_price = dec!(65040);
        assert!(fair_yes(&c) < config::FAIRVALUE_SETTLE_HOLD_MIN_PROB, "fair={}", fair_yes(&c));
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert_eq!(resting_price(&sig), Some(dec!(0.99)), "a flicker must not pull the ask back to the target: {sig:?}");

        // A position that never qualified rests at the ordinary target.
        let never_held = Utc::now() - chrono::Duration::seconds(200);
        c.positions.lock().await.insert(key.clone(), position(&c, never_held));
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert_eq!(resting_price(&sig), Some(dec!(0.96)), "{sig:?}");

        // Rule 1 stays armed for the held position: the bid clears the target
        // (+21.25%) while fair sits under the line, so it sells at the bid.
        c.positions.lock().await.insert(key.clone(), position(&c, held));
        c.snapshot.yes_bid = dec!(0.97);
        c.snapshot.yes_ask = dec!(0.98);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { reason, .. } = sig else {
            panic!("the settle-hold latch must not disarm rule 1's taker take-profit, got {sig:?}");
        };
        assert!(reason.starts_with("FairValueTP"), "{reason}");
    }

    /// Trade #4 of 2026-09-06, driven through the real exit path: NO bought at
    /// $0.92 (TP $1.104 — no such price), the book at bid $0.78 / ask $0.81,
    /// held 391s, the model still reading ~0.85 for NO. Production stopped it
    /// out for −$0.79; the market recovered within the minute and settled at
    /// $1.00. In the settlement-snipe posture the percentage stop stands down
    /// and the EV test holds, because $0.768 net is worth less than a 0.85
    /// chance at $1.00. With the knob off the old stop fires, and the reason
    /// carries no posture marker.
    #[tokio::test]
    async fn trade_4_is_held_in_the_settlement_snipe_posture() {
        use crate::state::Position;

        let asset = "btc-b40-trade-4";
        seed_flat_vol(asset);

        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.78); hourly.no_bid_depth = dec!(5);
        hourly.no_ask = dec!(0.81); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.19); hourly.yes_ask = dec!(0.22);
        // Spot just under the strike: with the σ floor binding and 1h left,
        // fair(NO) lands near 0.85 — the reading production logged at the stop.
        hourly.oracle_price = dec!(64830);

        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_settle_snipe_hold = true;
        dc.fairvalue_sigma_floor_horizon_secs = 0;
        // The exit path reads the event multiplier off the wall clock. Run
        // between 08:30 and 09:30 ET on a weekday, the 09:30 event sat inside
        // the horizon, σ went x1.5, fair(NO) fell to 0.756 and the hold became
        // a sale (2026-10-14). Pin it to the 1.0 the direct call below uses.
        dc.fairvalue_event_sigma_multiplier = dec!(1.0);
        dc.fairvalue_sigma_profile_enabled = false;
        c.dynamic_config = Arc::new(dc);

        let strat = FairValueStrategyImpl::default();
        let fair_no = strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, false, config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC, 0, 1.0)
            .expect("the seeded sampler must let the model price");
        assert!((0.80..0.90).contains(&fair_no), "fair(NO)={fair_no} should sit near the logged 0.846");

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(391);
        let position = Position {
            shares: dec!(5.05), avg_entry: dec!(0.92), opened_at: opened,
            close_time: c.market.market_close_time,
            market_name: c.market.market_name.clone(),
            pair_token_id: c.market.yes_token.clone(),
            fill_confirmed_at: Some(opened), paired_leg_token_id: None,
            entry_fee: dec!(0.026),
        };
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
            position.clone(),
        );

        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert!(matches!(sig, StrategySignal::NoSignal), "a −15.2% mark with the model at {fair_no:.3} must be held, got {sig:?}");

        // Knob off: the 2026-09-06 stop fires exactly as it did in production.
        let mut dc = (*c.dynamic_config).clone();
        dc.fairvalue_settle_snipe_hold = false;
        c.dynamic_config = Arc::new(dc);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { params, reason, .. } = sig else {
            panic!("with the posture off the percentage stop must fire, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.78));
        assert!(reason.starts_with("FairValueSL: bid=$0.7800, loss=-15.2"), "{reason}");
        assert!(!reason.contains("posture="), "{reason}");
    }

    /// [B79] Back from a restart the model has no prices yet. A position bought
    /// to be held to settlement sits through a one-stop dip, as it did before
    /// the restart; the catastrophic floor, and the plain stop on a position
    /// that has a take-profit, still fire.
    #[tokio::test]
    async fn a_warming_model_does_not_stop_out_a_hold_to_settlement_position() {
        async fn sells(entry: Decimal, bid: Decimal) -> bool {
            let mut hourly = book(dec!(200), dec!(150));
            hourly.no_bid = bid; hourly.no_bid_depth = dec!(50);
            hourly.no_ask = bid + dec!(0.02); hourly.no_ask_depth = dec!(50);
            hourly.yes_bid = dec!(0.98) - bid; hourly.yes_ask = dec!(1) - bid;
            let mut c = ctx(hourly, book(dec!(100), dec!(100)));
            c.crypto_filter = format!("btc-b79-warming-{entry}-{bid}"); // no samples seeded
            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.15);
            dc.fairvalue_settle_snipe_hold = true;
            c.dynamic_config = Arc::new(dc);
            let opened = Utc::now() - chrono::Duration::seconds(3000);
            c.positions.lock().await.insert(
                PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", c.market.no_token.clone()),
                crate::state::Position {
                    shares: dec!(5), avg_entry: entry, opened_at: opened, close_time: None,
                    market_name: c.market.market_name.clone(), pair_token_id: c.market.no_token.clone(),
                    fill_confirmed_at: Some(opened), paired_leg_token_id: None, entry_fee: dec!(0),
                },
            );
            matches!(FairValueStrategyImpl::default().evaluate_exit(&c).await.unwrap(), StrategySignal::Exit { .. })
        }
        assert!(!sells(dec!(0.92), dec!(0.74)).await, "a one-stop dip is held");
        assert!(sells(dec!(0.92), dec!(0.60)).await, "the catastrophic floor still fires");
        assert!(sells(dec!(0.60), dec!(0.48)).await, "a position with a take-profit keeps its stop");
    }

    /// The two exits that remain armed in the posture. A model that has given
    /// up more than the market (spot through the strike, fair(NO) ≈ 0.42
    /// against a $0.78 bid) sells on the EV test and counts as a stop-out; a
    /// bid two stop widths down fires the catastrophic floor regardless of what
    /// the model says, and the reason records the posture.
    #[tokio::test]
    async fn the_posture_keeps_the_ev_exit_and_the_catastrophic_floor() {
        use crate::state::Position;

        let asset = "btc-b40-posture-exits";
        seed_flat_vol(asset);

        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.78); hourly.no_bid_depth = dec!(5);
        hourly.no_ask = dec!(0.81); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.19); hourly.yes_ask = dec!(0.22);
        // Spot above the strike: the NO thesis is gone.
        hourly.oracle_price = dec!(65033);

        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_settle_snipe_hold = true;
        dc.fairvalue_sigma_floor_horizon_secs = 0;
        // Wide enough that the entry-relative reversal (rule 2) stays out of the way.
        dc.fairvalue_model_reversal_decay_pct = dec!(0.90);
        dc.fairvalue_max_stop_losses_per_market = 1;
        c.dynamic_config = Arc::new(dc);

        let strat = FairValueStrategyImpl::default();
        let fair_no = strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, false, config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC, 0, 1.0)
            .expect("the seeded sampler must let the model price");
        assert!(fair_no < 0.76, "fair(NO)={fair_no} must sit below the fee-net bid for the EV exit");

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(391);
        let position = Position {
            shares: dec!(5.05), avg_entry: dec!(0.92), opened_at: opened,
            close_time: c.market.market_close_time,
            market_name: c.market.market_name.clone(),
            pair_token_id: c.market.yes_token.clone(),
            fill_confirmed_at: Some(opened), paired_leg_token_id: None,
            entry_fee: dec!(0.026),
        };
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
            position.clone(),
        );

        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { params, reason, .. } = sig else {
            panic!("a model below the fee-net bid must sell, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.78));
        let net = dec!(0.78) - FairValueStrategyImpl::fee_frac(dec!(0.78));
        assert!(reason.starts_with(&format!("FairValueSnipeExit: bid=$0.7800 net=${net:.4} >= fair=0.")), "{reason}");
        assert!(reason.contains("(-15.21%), held=391s"), "{reason}");
        // Booked at a loss, so it counted toward the breaker.
        let counts = globals(asset).sl_counts.lock().unwrap();
        assert_eq!(counts.get(&c.market.condition_id).copied(), Some(1));
        drop(counts);

        // Catastrophic floor, model back in NO's favor so only the floor can fire.
        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.60); hourly.no_bid_depth = dec!(5);
        hourly.no_ask = dec!(0.63); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.37); hourly.yes_ask = dec!(0.40);
        hourly.oracle_price = dec!(64830);
        let asset2 = "btc-b40-posture-catastrophic";
        seed_flat_vol(asset2);
        let mut c2 = ctx(hourly, book(dec!(100), dec!(100)));
        c2.crypto_filter = asset2.to_string();
        c2.dynamic_config = c.dynamic_config.clone();
        let fair_no = strat
            .fair_prob_for_side(asset2, &c2.market, &c2.snapshot, false, config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC, 0, 1.0)
            .expect("the seeded sampler must let the model price");
        assert!(fair_no > 0.60 - 0.02, "fair(NO)={fair_no}: the EV test must NOT be what fires here");
        c2.positions.lock().await.insert(
            PositionKey::new(c2.squadron_id.clone(), "FairValueStrategy", c2.market.no_token.clone()),
            position.clone(),
        );
        let sig = strat.evaluate_exit(&c2).await.expect("exit evaluation runs");
        let StrategySignal::Exit { params, reason, .. } = sig else {
            panic!("a −34.8% mark must hit the catastrophic floor, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.60));
        assert!(reason.starts_with("FairValueCatastrophicSL: bid=$0.6000, loss=-34.7"), "{reason}");
        assert!(reason.ends_with(" veto=n/a(catastrophic) posture=settle-snipe"), "{reason}");
    }

    /// The call site itself, pinned against the source: the production half of
    /// this file must never again read the hourly book's depths directly.
    #[test]
    fn the_veto_never_reads_the_hourly_snapshot_directly() {
        let src = include_str!("fairvalue_impl.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap_or(src);
        for needle in ["ctx.snapshot.yes_depths", "ctx.snapshot.no_depths"] {
            assert!(!prod.contains(needle), "{needle} is back — the veto is measuring the wrong market again");
        }
    }
    // ── Resting take-profit (E60) ───────────────────────────────────────────

    /// The ask rests at entry × (1 + TP), rounded up to the tick. It does not
    /// exist for a settlement-snipe entry, cannot sit at or under the bid, and
    /// cannot reach $1.00; inside the settlement hold it moves to $0.99.
    #[test]
    fn the_resting_ask_sits_at_the_target_or_nowhere() {
        let tp = dec!(0.20);
        // Trade #3: NO at $0.20, bid $0.21 — ask at $0.24.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.20), tp, dec!(0.21), false), Some(dec!(0.24)));
        // Rounds UP to the tick, never down: 0.2075 × 1.2 = 0.249 → $0.25.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.2075), tp, dec!(0.21), false), Some(dec!(0.25)));
        // Settlement-snipe posture (#2 at 0.93, #4 at 0.92): no such price.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.92), tp, dec!(0.78), false), None);
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.8334), tp, dec!(0.80), false), None);
        // Just inside the reachable zone but rounding carries it to $1.00.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.83), tp, dec!(0.80), false), None);
        // The bid has reached the target: rule 1's FAK owns that case.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.20), tp, dec!(0.24), false), None);
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.20), tp, dec!(0.30), false), None);
        // Settlement hold: raised to the top of the book.
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.75), tp, dec!(0.85), true), Some(dec!(0.99)));
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0.75), tp, dec!(0.99), true), None);
        assert_eq!(FairValueStrategyImpl::resting_tp_price(dec!(0), tp, dec!(0.21), false), None);
    }

    /// A confirmed, healthy FairValue position emits the resting ask every
    /// tick: post-only GTC at the target, for the whole position. The knob
    /// turns it off, an unconfirmed fill owns no shares to sell, and the
    /// cooldown clock is touched so a silent lift still locks the token out.
    #[tokio::test]
    async fn a_healthy_position_rests_its_take_profit() {
        use crate::state::Position;

        let asset = "btc-e60-healthy";
        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.21); hourly.no_bid_depth = dec!(50);
        hourly.no_ask = dec!(0.23); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.77); hourly.yes_ask = dec!(0.79);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_resting_tp_enabled = true;
        dc.fairvalue_post_exit_cooldown_secs = 900;
        // Live, not ghost: a ghost fill counts as owned before confirmation
        // (see `Position::fill_effective_at`), which the last check below
        // relies on NOT being the case.
        dc.ghost_mode = false;
        c.dynamic_config = Arc::new(dc);

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(30);
        let position = Position {
            shares: dec!(28), avg_entry: dec!(0.20), opened_at: opened,
            close_time: c.market.market_close_time,
            market_name: c.market.market_name.clone(),
            pair_token_id: c.market.yes_token.clone(),
            fill_confirmed_at: Some(opened), paired_leg_token_id: None,
            entry_fee: dec!(0.3136),
        };
        let key = PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone());
        c.positions.lock().await.insert(key.clone(), position.clone());

        let strat = FairValueStrategyImpl::default();
        assert!(!strat.cooldown_active(asset, no_token.as_str(), 900), "fresh token must not start in cooldown");

        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::MakerRestingExit { params, reason } = sig else {
            panic!("a healthy confirmed position must rest its take-profit, got {sig:?}");
        };
        assert_eq!(params.token_id, no_token);
        assert_eq!(params.price, dec!(0.24));
        assert_eq!(params.shares, dec!(28));
        assert!(params.post_only, "the ask must be post-only or it pays the taker fee it exists to avoid");
        assert_eq!(params.order_type, TimeInForce::Gtc);
        assert!(!params.ghost_mode);
        assert!(reason.starts_with("FairValueRestingTP: ask=$0.2400 entry=$0.2000 target=+20.00%"), "{reason}");
        assert!(!reason.contains("settle-hold"), "{reason}");
        assert!(strat.cooldown_active(asset, no_token.as_str(), 900), "the resting ask must keep the post-exit cooldown armed");

        // Re-emitted every tick: the consumer is idempotent.
        let again = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert!(matches!(again, StrategySignal::MakerRestingExit { .. }), "{again:?}");

        // Knob off: back to the taker take-profit — nothing rests, and at +5%
        // rule 1 has nothing to do either.
        let mut dc = (*c.dynamic_config).clone();
        dc.fairvalue_resting_tp_enabled = false;
        c.dynamic_config = Arc::new(dc);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert!(matches!(sig, StrategySignal::NoSignal), "knob off must rest nothing, got {sig:?}");

        // Knob on, fill not yet confirmed: no shares to back a sell order.
        let mut dc = (*c.dynamic_config).clone();
        dc.fairvalue_resting_tp_enabled = true;
        c.dynamic_config = Arc::new(dc);
        let mut pending = position.clone();
        pending.fill_confirmed_at = None;
        c.positions.lock().await.insert(key.clone(), pending);
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        assert!(matches!(sig, StrategySignal::NoSignal), "an unconfirmed fill must rest nothing, got {sig:?}");
    }

    /// A stop always outranks the resting ask, and the patrol pulls the ask
    /// before the FAK needs the shares. Here the same position is 20% under
    /// water past the min-hold with no model reading to veto: rule 4 fires
    /// and no resting signal is offered.
    #[tokio::test]
    async fn a_stop_wins_the_tick_over_the_resting_ask() {
        use crate::state::Position;

        let asset = "btc-e60-stop";
        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.16); hourly.no_bid_depth = dec!(50);
        hourly.no_ask = dec!(0.18); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.82); hourly.yes_ask = dec!(0.84);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_resting_tp_enabled = true;
        c.dynamic_config = Arc::new(dc);

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS + 30);
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
            Position {
                shares: dec!(28), avg_entry: dec!(0.20), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.yes_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.3136),
            },
        );

        let strat = FairValueStrategyImpl::default();
        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::Exit { params, reason, .. } = sig else {
            panic!("a −20% mark past the min-hold must stop out, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.16));
        assert!(!params.post_only && params.order_type == TimeInForce::Fak, "a stop crosses");
        assert!(reason.starts_with("FairValueSL: bid=$0.1600, loss=-20.00%"), "{reason}");
    }

    // ── Stop counterfactual recorder ─────────────────────────────────────────

    /// The same stop as above, with the recorder on (the shipped default):
    /// rule 4 must leave behind the floor it priced on — two stop widths under
    /// the entry — keyed to this exact position, so the fill hook can open the
    /// row against the live rule's own floor rather than recomputing one. With
    /// the knob off, nothing is noted and the fill hook has nothing to open.
    #[tokio::test]
    async fn a_stop_emission_leaves_the_floor_the_live_rule_priced_on() {
        use crate::state::Position;
        use super::stop_counterfactual as sc;

        for (asset, record) in [("btc-cf-emit-on", true), ("btc-cf-emit-off", false)] {
            let mut hourly = book(dec!(200), dec!(150));
            hourly.no_bid = dec!(0.16); hourly.no_bid_depth = dec!(50);
            hourly.no_ask = dec!(0.18); hourly.no_ask_depth = dec!(50);
            hourly.yes_bid = dec!(0.82); hourly.yes_ask = dec!(0.84);
            let mut c = ctx(hourly, book(dec!(100), dec!(100)));
            c.crypto_filter = asset.to_string();
            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.15);
            dc.fairvalue_stop_counterfactual_record = record;
            c.dynamic_config = Arc::new(dc);

            let no_token = c.market.no_token.clone();
            let opened = Utc::now() - chrono::Duration::seconds(config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS + 30);
            c.positions.lock().await.insert(
                PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
                Position {
                    shares: dec!(28), avg_entry: dec!(0.20), opened_at: opened,
                    close_time: c.market.market_close_time,
                    market_name: c.market.market_name.clone(),
                    pair_token_id: c.market.yes_token.clone(),
                    fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                    entry_fee: dec!(0.3136),
                },
            );

            let strat = FairValueStrategyImpl::default();
            let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
            assert!(matches!(sig, StrategySignal::Exit { .. }), "the stop itself is unchanged by the recorder, got {sig:?}");

            let noted = sc::emission_for(asset, no_token.as_str(), opened);
            if !record {
                assert!(noted.is_none(), "recording off must note nothing");
                continue;
            }
            let e = noted.expect("the stop emission is noted for the fill hook");
            assert_eq!(e.stop_pct, dec!(0.15));
            assert_eq!(e.floor_price, dec!(0.14), "two stop widths under a $0.20 entry");
            assert_eq!(e.bid_marked, dec!(0.16));
            assert_eq!(e.condition_id, "cid-hourly");
            assert!(e.fair_at_stop.is_none(), "no oracle in this harness, so no model reading");
            assert!(sc::emission_for(asset, no_token.as_str(), opened + chrono::Duration::seconds(1)).is_none(),
                "a different position on the same token is not this emission");
        }
    }

    /// The fill hook opens a row for a booked stop and for nothing else. The
    /// row carries what the venue charged (price, fee, net P&L from the fill)
    /// and what the rule priced on (stop width, floor) from the emission.
    #[test]
    fn the_fill_hook_maps_a_stop_fill_to_its_row_and_ignores_every_other_exit() {
        use super::stop_counterfactual as sc;
        use crate::state::ExitFill;

        let opened = Utc::now() - chrono::Duration::minutes(10);
        let e = sc::Emission {
            opened_at: opened, stop_pct: dec!(0.12), floor_price: sc::floor_price(dec!(0.78), dec!(0.12)),
            fair_at_stop: Some(0.81), bid_marked: dec!(0.68), close_time: None,
            condition_id: "cid-emit".into(), market_name: "Bitcoin Up or Down - October 2, 3PM ET".into(),
        };
        let fill = |reason: &str| ExitFill {
            squadron_id: "btc-open".into(), asset: "BTC".into(), token_id: MarketId::new("h-yes"),
            market_name: "Bitcoin Up or Down - October 2, 3PM ET".into(), condition_id: "cid-emit".into(),
            market_close_time: Some(Utc::now() + chrono::Duration::minutes(20)), side: "YES".into(),
            opened_at: opened, avg_entry: dec!(0.78), entry_fee_booked: dec!(0.06), shares: dec!(5),
            exit_price: dec!(0.69), exit_fee: dec!(0.07), pnl: dec!(-0.58), reason: reason.into(),
        };

        let row = sc::open_for(&fill("FairValueSL: bid=$0.6800, loss=-12.82% | ask=$0.80"), &e)
            .expect("a percentage stop opens a row");
        assert_eq!(row.stop_kind, sc::STOP_KIND_PERCENTAGE);
        assert_eq!(row.asset, "btc", "filed under the lowercase shard");
        assert_eq!((row.entry_price, row.shares, row.entry_fee), (0.78, 5.0, 0.06));
        assert_eq!((row.stop_exit_price, row.stop_exit_fee, row.stop_pnl), (0.69, 0.07, -0.58));
        assert_eq!(row.stop_pct, 0.12);
        assert!((row.floor_price - 0.5928).abs() < 1e-9, "floor = 0.78 × (1 − 0.24), got {}", row.floor_price);
        assert_eq!(row.fair_at_stop, Some(0.81));
        assert_eq!(row.bid_marked_at_stop, 0.68);
        assert!(row.close_time.is_some(), "with no close on the emission, the fill's stands in");
        let e_closed = sc::Emission { close_time: Some(opened + chrono::Duration::hours(1)), ..e.clone() };
        let row2 = sc::open_for(&fill("FairValueSL: bid=$0.6800"), &e_closed).unwrap();
        assert_eq!(row2.close_time, e_closed.close_time, "the emission's close (the token's own market) wins");

        let cat = sc::open_for(&fill("FairValueCatastrophicSL: bid=$0.5000, loss=-35.90% (min-hold bypassed @ 70s)"), &e)
            .expect("a catastrophic stop opens a row");
        assert_eq!(cat.stop_kind, sc::STOP_KIND_CATASTROPHIC);

        for other in [
            "FairValueTP: bid=$0.9400, profit=20.51%",
            "FairValueReversal: fair=0.400 < 0.507",
            "FairValueBail: 90s left, fair=0.600 < 0.75, bid=$0.7000",
            "FairValueSnipeExit: bid=$0.9500 net=$0.9467 >= fair=0.940",
            "FairValueRestingTP: ask=$0.9360 entry=$0.7800 target=+20.00%",
            "Settlement (won)",
        ] {
            assert!(sc::open_for(&fill(other), &e).is_none(), "{other:?} is not a stop and must open nothing");
        }
    }

    /// The two counterfactual columns, worked by hand. Settlement pays no exit
    /// fee; the floor-armed variant sells as a taker at the first bid that
    /// reached the floor; a live catastrophic stop is its own floor variant.
    #[test]
    fn the_counterfactual_columns_follow_the_stated_rules() {
        use super::stop_counterfactual as sc;
        let (entry, shares, fee) = (dec!(0.78), dec!(5), dec!(0.06));
        let stop_pnl = dec!(-0.58);

        // Settled in the position's favor, floor never reached: both columns are the pure hold.
        let (hold, hold_floor) = sc::counterfactual_pnls(entry, shares, fee, dec!(1), None, false, stop_pnl);
        assert_eq!(hold, dec!(1.04), "(1 − 0.78) × 5 − 0.06");
        assert_eq!(hold_floor, hold);

        // Settled against it: the whole stake plus the entry fee, no exit fee to add.
        let (hold, hold_floor) = sc::counterfactual_pnls(entry, shares, fee, dec!(0), None, false, stop_pnl);
        assert_eq!(hold, dec!(-3.96), "(0 − 0.78) × 5 − 0.06");
        assert_eq!(hold_floor, hold);

        // Floor reached after the percentage stop, then settled in favor: the
        // floor-armed variant sold at $0.55 as a taker and never saw the $1.
        let floor_bid = dec!(0.55);
        let (hold, hold_floor) = sc::counterfactual_pnls(entry, shares, fee, dec!(1), Some(floor_bid), false, stop_pnl);
        assert_eq!(hold, dec!(1.04));
        let expected = (floor_bid - entry) * shares - fee - crate::venues::taker_fee_per_share(floor_bid) * shares;
        assert_eq!(hold_floor, expected);
        assert!(hold_floor < stop_pnl, "selling two widths down is worse than the stop that fired at one");

        // The live stop WAS the floor: the floor-armed variant is the live trade, whatever settled.
        let (hold, hold_floor) = sc::counterfactual_pnls(entry, shares, fee, dec!(1), Some(dec!(0.50)), true, stop_pnl);
        assert_eq!(hold, dec!(1.04));
        assert_eq!(hold_floor, stop_pnl);

        // A tie settles at $0.50.
        let (hold, _) = sc::counterfactual_pnls(entry, shares, fee, dec!(0.5), None, false, stop_pnl);
        assert_eq!(hold, dec!(-1.46), "(0.5 − 0.78) × 5 − 0.06");
    }

    /// The floor fires on a bid at or under two stop widths, and only when the
    /// live rule could have sold there: under Min Exit Bid rule 4 holds.
    #[test]
    fn the_modeled_floor_needs_a_sellable_bid_at_or_under_two_widths() {
        use super::stop_counterfactual as sc;
        let floor = sc::floor_price(dec!(0.78), dec!(0.12));
        assert_eq!(floor, dec!(0.5928));
        let min_exit = dec!(0.05);
        assert!(sc::floor_would_fire(dec!(0.5928), floor, min_exit), "at the floor");
        assert!(sc::floor_would_fire(dec!(0.40), floor, min_exit), "under it");
        assert!(!sc::floor_would_fire(dec!(0.60), floor, min_exit), "one tick above holds");
        assert!(!sc::floor_would_fire(dec!(0.03), floor, min_exit), "a vaporized bid is unexitable and rides to settlement");
        assert!(sc::floor_would_fire(dec!(0.05), floor, min_exit), "exactly Min Exit Bid is sellable");
        assert_eq!(sc::stop_kind_of("FairValueSL: bid=$0.68"), Some(sc::STOP_KIND_PERCENTAGE));
        assert_eq!(sc::stop_kind_of("FairValueCatastrophicSL: bid=$0.50"), Some(sc::STOP_KIND_CATASTROPHIC));
        assert_eq!(sc::stop_kind_of("FairValueSLx"), None, "prefix match stops at the colon");
    }

    /// Following a row tick by tick: min and max track the path, the floor
    /// latches on the FIRST touch and is never moved by a deeper one, and a
    /// row opened from a live catastrophic stop starts with its floor already
    /// hit at the stop's own fill.
    #[test]
    fn observing_the_book_after_the_stop_tracks_the_path_and_latches_the_first_floor_touch() {
        use super::stop_counterfactual as sc;
        use crate::helpers::db::FairValueStopShadowRow;

        let stopped = Utc::now() - chrono::Duration::minutes(5);
        let row = |kind: &str| FairValueStopShadowRow {
            id: 7, asset: "btc".into(), squadron_id: "btc-open".into(), condition_id: "cid".into(),
            token_id: "h-yes".into(), market: "m".into(), side: "YES".into(),
            opened_at: (stopped - chrono::Duration::minutes(10)).to_rfc3339(), stopped_at: stopped.to_rfc3339(),
            close_time: Some((stopped + chrono::Duration::minutes(30)).to_rfc3339()),
            entry_price: 0.78, shares: 5.0, entry_fee: 0.06, stop_kind: kind.into(),
            stop_exit_price: if kind == sc::STOP_KIND_CATASTROPHIC { 0.50 } else { 0.69 },
            stop_exit_fee: 0.07, stop_pnl: -0.58, stop_pct: 0.12, floor_price: 0.5928, fair_at_stop: Some(0.81),
            bid_marked_at_stop: 0.68, min_bid_after: None, max_bid_after: None, last_bid_at: None,
            floor_hit_at: None, floor_hit_bid: None, live_reentered: false, settle_price: None,
            settle_source: None, hold_pnl: None, hold_floor_pnl: None, status: "open".into(), closed_at: None,
        };

        let mut f = sc::Followed::from_row(&row(sc::STOP_KIND_PERCENTAGE)).expect("a well-formed row is followed");
        assert!(f.floor_hit.is_none() && f.min_bid.is_none());
        let t0 = Utc::now();
        f.observe(dec!(0.70), t0, dec!(0.05));
        f.observe(dec!(0.75), t0 + chrono::Duration::seconds(1), dec!(0.05));
        f.observe(dec!(0.59), t0 + chrono::Duration::seconds(2), dec!(0.05));
        f.observe(dec!(0.40), t0 + chrono::Duration::seconds(3), dec!(0.05));
        f.observe(dec!(0), t0 + chrono::Duration::seconds(4), dec!(0.05));
        assert_eq!((f.min_bid, f.max_bid), (Some(dec!(0.40)), Some(dec!(0.75))));
        assert_eq!(f.last_bid_at, Some(t0 + chrono::Duration::seconds(3)), "an empty bid is not an observation");
        assert_eq!(f.floor_hit, Some((t0 + chrono::Duration::seconds(2), dec!(0.59))), "first touch, not the deepest");

        let c = sc::Followed::from_row(&row(sc::STOP_KIND_CATASTROPHIC)).expect("followed");
        assert!(c.live_catastrophic);
        assert_eq!(c.floor_hit, Some((stopped, dec!(0.50))), "the live catastrophic fill is the floor hit");
    }

    /// The sweep end to end against a registered in-memory shard: a row opened
    /// by the fill hook is picked up, the book is read each tick (the YES bid
    /// here sits under the floor, so the floor latches), a live re-entry on the
    /// token is flagged, and when the venue's resolution is in hand the row is
    /// scored with both columns and leaves the follow list. Nothing the sweep
    /// does touches the position map or produces a signal.
    #[tokio::test]
    async fn the_sweep_follows_a_stopped_token_to_its_resolution() {
        use crate::state::Position;
        use crate::helpers::db::{self, FairValueStopShadowOpen};
        use super::stop_counterfactual as sc;

        let asset = "cfsweep-btc";
        db::init_shard(asset, ":memory:", "test").await.expect("in-memory shard");
        let pool = db::pool_for(asset).expect("registered");

        let stopped = Utc::now() - chrono::Duration::minutes(3);
        let close = stopped + chrono::Duration::minutes(1); // already past close + grace
        let id = db::fairvalue_stop_shadow_open(&pool, &FairValueStopShadowOpen {
            asset: asset.into(), squadron_id: "btc-open".into(), condition_id: "cid-hourly".into(),
            token_id: "h-yes".into(), market: "Bitcoin Up or Down - September 2, 5PM ET".into(), side: "YES".into(),
            opened_at: stopped - chrono::Duration::minutes(12), stopped_at: stopped, close_time: Some(close),
            entry_price: 0.78, shares: 5.0, entry_fee: 0.06, stop_kind: sc::STOP_KIND_PERCENTAGE.into(),
            stop_exit_price: 0.69, stop_exit_fee: 0.07, stop_pnl: -0.58, stop_pct: 0.12,
            floor_price: 0.5928, fair_at_stop: Some(0.81), bid_marked_at_stop: 0.68,
        }).await.expect("row opened");

        // The hourly YES bid reads $0.55: under the floor, above Min Exit Bid.
        let mut hourly = book(dec!(200), dec!(150));
        hourly.yes_bid = dec!(0.55); hourly.yes_ask = dec!(0.60);
        hourly.no_bid = dec!(0.40); hourly.no_ask = dec!(0.45);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        c.market.market_close_time = Some(close);

        // Sweep 1: nothing followed yet, so the refresh loads the row.
        sc::sweep(&c).await;
        let f = sc::followed_for_test(asset);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].id, id);
        assert!(f[0].floor_hit.is_none(), "the row is loaded before any tick has read the book");

        // Sweep 2 (within the cadence): the book is read, the floor latches in memory.
        sc::sweep(&c).await;
        let f = sc::followed_for_test(asset);
        assert_eq!(f[0].floor_hit.map(|(_, b)| b), Some(dec!(0.55)));
        assert_eq!((f[0].min_bid, f[0].max_bid), (Some(dec!(0.55)), Some(dec!(0.55))));
        let still_open = db::fairvalue_stop_shadow_open_rows(&pool, asset).await;
        assert!(still_open[0].floor_hit_at.is_none(), "not flushed until the cadence allows");

        // A live re-entry on the token, then the venue resolves YES at $1.
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", c.market.yes_token.clone()),
            Position {
                shares: dec!(5), avg_entry: dec!(0.60), opened_at: Utc::now(),
                close_time: Some(close), market_name: c.market.market_name.clone(),
                pair_token_id: c.market.no_token.clone(), fill_confirmed_at: Some(Utc::now()),
                paired_leg_token_id: None, entry_fee: dec!(0.05),
            },
        );
        sc::set_resolved_for_test(asset, "h-yes", 1.0);
        sc::force_refresh_for_test(asset);

        // Sweep 3: flush the path, then score at the resolution.
        sc::sweep(&c).await;
        assert!(sc::followed_for_test(asset).is_empty(), "a scored row leaves the follow list");
        assert!(db::fairvalue_stop_shadow_open_rows(&pool, asset).await.is_empty());
        let rows = db::fairvalue_stop_shadow_rows(&pool, asset, 5).await;
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(r.status, "scored");
        assert_eq!((r.settle_price, r.settle_source.as_deref()), (Some(1.0), Some("resolved")));
        assert_eq!(r.floor_hit_bid, Some(0.55));
        assert!(r.live_reentered, "the re-entry after the stop is flagged");
        assert_eq!(r.min_bid_after, Some(0.55));
        assert!((r.hold_pnl.unwrap() - 1.04).abs() < 1e-9, "(1 − 0.78) × 5 − 0.06, got {:?}", r.hold_pnl);
        let expected_floor = (dec!(0.55) - dec!(0.78)) * dec!(5) - dec!(0.06)
            - crate::venues::taker_fee_per_share(dec!(0.55)) * dec!(5);
        assert!((r.hold_floor_pnl.unwrap() - expected_floor.to_f64().unwrap()).abs() < 1e-9,
            "floor-armed hold sold at $0.55 as a taker, got {:?}", r.hold_floor_pnl);
        assert_eq!(c.positions.lock().await.len(), 1, "the sweep moves no position");
    }

    /// A position below the venue's minimum order cannot be sold: the venue
    /// refuses the order and the patrol would re-emit the refused exit every few
    /// seconds for the rest of the hour. It is held to settlement with nothing
    /// resting, while the same mark at the minimum still stops out. Venue-agnostic:
    /// the minimum is 5 on Polymarket International and 1 on the other venues.
    #[tokio::test]
    async fn a_position_below_the_venue_minimum_is_held_to_settlement() {
        use crate::state::Position;

        let min = crate::venues::min_order_shares();
        for (asset, shares, expect_exit) in [("btc-minsize-below", min - dec!(0.5), false), ("btc-minsize-at", min, true)] {
            let mut hourly = book(dec!(200), dec!(150));
            hourly.no_bid = dec!(0.16); hourly.no_bid_depth = dec!(50);
            hourly.no_ask = dec!(0.18); hourly.no_ask_depth = dec!(50);
            hourly.yes_bid = dec!(0.82); hourly.yes_ask = dec!(0.84);
            let mut c = ctx(hourly, book(dec!(100), dec!(100)));
            c.crypto_filter = asset.to_string();
            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.15);
            dc.fairvalue_resting_tp_enabled = true;
            c.dynamic_config = Arc::new(dc);

            let no_token = c.market.no_token.clone();
            let opened = Utc::now() - chrono::Duration::seconds(config::FAIRVALUE_MIN_HOLD_SECS_BEFORE_STOP_LOSS + 30);
            c.positions.lock().await.insert(
                PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
                Position {
                    shares, avg_entry: dec!(0.20), opened_at: opened,
                    close_time: c.market.market_close_time,
                    market_name: c.market.market_name.clone(),
                    pair_token_id: c.market.yes_token.clone(),
                    fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                    entry_fee: dec!(0.05),
                },
            );

            let sig = FairValueStrategyImpl::default().evaluate_exit(&c).await.expect("exit evaluation runs");
            if expect_exit {
                assert!(matches!(sig, StrategySignal::Exit { .. }), "{shares} shares at -20% past the min-hold must stop out, got {sig:?}");
            } else {
                assert!(matches!(sig, StrategySignal::NoSignal), "{shares} shares are below the venue minimum and must be held, got {sig:?}");
            }
        }
    }

    /// B40 composition: an entry above 1/(1 + TP) has no target price, so it
    /// rests nothing — with the snipe posture on (managed to settlement by the
    /// EV test) and with it off (managed by the percentage stop). Trade #2's
    /// YES at $0.93, marked at $0.90, held 30s.
    #[tokio::test]
    async fn a_settlement_snipe_entry_rests_nothing() {
        use crate::state::Position;

        let asset = "btc-e60-snipe";
        let mut hourly = book(dec!(200), dec!(150));
        hourly.yes_bid = dec!(0.90); hourly.yes_bid_depth = dec!(50);
        hourly.yes_ask = dec!(0.92); hourly.yes_ask_depth = dec!(50);
        hourly.no_bid = dec!(0.08); hourly.no_ask = dec!(0.10);
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        let yes_token = c.market.yes_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(30);
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", yes_token.clone()),
            Position {
                shares: dec!(5.4), avg_entry: dec!(0.93), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.no_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.0246),
            },
        );
        let strat = FairValueStrategyImpl::default();

        for snipe in [true, false] {
            let mut dc = DynamicConfig::default();
            dc.enable_fairvalue = true;
            dc.fairvalue_target_profit_pct = dec!(0.20);
            dc.fairvalue_stop_loss_pct = dec!(0.15);
            dc.fairvalue_resting_tp_enabled = true;
            dc.fairvalue_settle_snipe_hold = snipe;
            c.dynamic_config = Arc::new(dc);
            let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
            assert!(
                matches!(sig, StrategySignal::NoSignal),
                "an entry whose target is $1.116 must rest nothing (snipe posture {snipe}), got {sig:?}"
            );
        }
    }

    /// Inside the settlement hold — the model at or above SETTLE_HOLD_MIN_PROB
    /// with under SETTLE_HOLD_SECS to close — rule 1 declines a taker
    /// take-profit in favor of the fee-free $1.00. The resting ask honors the
    /// same call: it is raised to $0.99 rather than left to sell the position
    /// at the target. NO at $0.75 (target $0.90), bid $0.85, spot under the
    /// strike with 500s left so fair(NO) clears the hold threshold.
    #[tokio::test]
    async fn inside_the_settlement_hold_the_ask_is_raised_to_the_top_of_the_book() {
        use crate::state::Position;

        let asset = "btc-e60-settle-hold";
        seed_flat_vol(asset);

        let mut hourly = book(dec!(200), dec!(150));
        hourly.no_bid = dec!(0.85); hourly.no_bid_depth = dec!(50);
        hourly.no_ask = dec!(0.88); hourly.no_ask_depth = dec!(50);
        hourly.yes_bid = dec!(0.12); hourly.yes_ask = dec!(0.15);
        hourly.oracle_price = dec!(64700);
        hourly.secs_to_expiry = 500;
        let mut c = ctx(hourly, book(dec!(100), dec!(100)));
        c.crypto_filter = asset.to_string();
        c.market.market_close_time = Some(Utc::now() + chrono::Duration::seconds(500));
        let mut dc = DynamicConfig::default();
        dc.enable_fairvalue = true;
        dc.fairvalue_target_profit_pct = dec!(0.20);
        dc.fairvalue_stop_loss_pct = dec!(0.15);
        dc.fairvalue_resting_tp_enabled = true;
        dc.fairvalue_sigma_floor_horizon_secs = 0;
        c.dynamic_config = Arc::new(dc);

        let strat = FairValueStrategyImpl::default();
        let fair_no = strat
            .fair_prob_for_side(asset, &c.market, &c.snapshot, false, config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC, 0, 1.0)
            .expect("the seeded sampler must let the model price");
        assert!(
            fair_no >= config::FAIRVALUE_SETTLE_HOLD_MIN_PROB,
            "the fixture must sit inside the settlement hold: fair(NO)={fair_no}"
        );

        let no_token = c.market.no_token.clone();
        let opened = Utc::now() - chrono::Duration::seconds(600);
        c.positions.lock().await.insert(
            PositionKey::new(c.squadron_id.clone(), "FairValueStrategy", no_token.clone()),
            Position {
                shares: dec!(7), avg_entry: dec!(0.75), opened_at: opened,
                close_time: c.market.market_close_time,
                market_name: c.market.market_name.clone(),
                pair_token_id: c.market.yes_token.clone(),
                fill_confirmed_at: Some(opened), paired_leg_token_id: None,
                entry_fee: dec!(0.0919),
            },
        );

        let sig = strat.evaluate_exit(&c).await.expect("exit evaluation runs");
        let StrategySignal::MakerRestingExit { params, reason } = sig else {
            panic!("inside the settlement hold the ask must be raised, not withdrawn, got {sig:?}");
        };
        assert_eq!(params.price, dec!(0.99));
        assert!(reason.contains("(settle-hold: raised to $0.99)"), "{reason}");
    }

}

#[cfg(test)]
mod obi_dwell_tests {
    use super::{obi_dwell_satisfied, obi_dwell_update};
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    const CID: &str = "cid-5pm";
    const DWELL: u64 = 15;

    /// 2026-09-02 17:44: the YES book read −0.987 at 17:44:36 and the entry
    /// fired at 17:44:39 on the first clear tick. With the dwell, the first
    /// clear tick starts a clock and admits nothing; only a book still clear
    /// fifteen seconds later may be bought.
    #[test]
    fn a_book_that_clears_for_one_tick_is_not_admitted() {
        let t0 = Instant::now();
        let mut since = HashMap::new();
        obi_dwell_update(&mut since, CID, true, false, t0);                 // 17:44:36 — all offers
        obi_dwell_update(&mut since, CID, true, true, t0 + Duration::from_secs(3)); // 17:44:39 — flickers clear
        assert!(!obi_dwell_satisfied(&since, CID, true, t0 + Duration::from_secs(3), DWELL),
            "the first clear tick must not admit");
        assert!(!obi_dwell_satisfied(&since, CID, true, t0 + Duration::from_secs(17), DWELL),
            "fourteen seconds clear is not fifteen");
        assert!(obi_dwell_satisfied(&since, CID, true, t0 + Duration::from_secs(18), DWELL),
            "fifteen continuous seconds clear admits");
    }

    /// A single breach — the touch flickering back — restarts the clock.
    #[test]
    fn a_breach_restarts_the_dwell() {
        let t0 = Instant::now();
        let mut since = HashMap::new();
        obi_dwell_update(&mut since, CID, true, true, t0);
        obi_dwell_update(&mut since, CID, true, false, t0 + Duration::from_secs(10));
        obi_dwell_update(&mut since, CID, true, true, t0 + Duration::from_secs(11));
        assert!(!obi_dwell_satisfied(&since, CID, true, t0 + Duration::from_secs(20), DWELL));
        assert!(obi_dwell_satisfied(&since, CID, true, t0 + Duration::from_secs(26), DWELL));
    }

    /// The YES and NO books, and different markets, dwell independently: a
    /// clear NO book says nothing about YES, and the maker venue's book says
    /// nothing about the hourly's.
    #[test]
    fn sides_and_markets_dwell_independently() {
        let t0 = Instant::now();
        let mut since = HashMap::new();
        obi_dwell_update(&mut since, CID, false, true, t0);
        obi_dwell_update(&mut since, "cid-maker", true, true, t0);
        let later = t0 + Duration::from_secs(30);
        assert!(!obi_dwell_satisfied(&since, CID, true, later, DWELL), "YES never cleared on this market");
        assert!(obi_dwell_satisfied(&since, CID, false, later, DWELL));
        assert!(obi_dwell_satisfied(&since, "cid-maker", true, later, DWELL));
    }

    /// Zero is the instantaneous gate exactly — the pre-dwell behavior, for an
    /// operator who wants it back.
    #[test]
    fn a_zero_dwell_restores_the_instantaneous_gate() {
        let t0 = Instant::now();
        let mut since = HashMap::new();
        obi_dwell_update(&mut since, CID, true, true, t0);
        assert!(obi_dwell_satisfied(&since, CID, true, t0, 0));
    }
}

#[cfg(test)]
mod sports_consensus_tests {
    use super::{sports_side_edge, SportsEdgeRules};
    use crate::raptors::sports_ledger::SportsLine;
    use chrono::{Duration, Utc};
    use rust_decimal_macros::dec;

    fn rules() -> SportsEdgeRules {
        SportsEdgeRules {
            min_edge: dec!(0.03), min_consensus: dec!(0.55),
            max_dispersion: dec!(0.06), max_age_secs: 300, min_books: 5,
        }
    }

    fn line(consensus: f64, books: i64, age_secs: i64, starts_in_secs: i64, dispersion: Option<f64>) -> SportsLine {
        let now = Utc::now();
        SportsLine {
            league: "nfl".into(), sport_key: "americanfootball_nfl".into(),
            odds_event_id: "e1".into(),
            commence: now + Duration::seconds(starts_in_secs),
            outcome_label: "Rams".into(),
            consensus, num_books: books, dispersion,
            max_book_age_secs: Some(30),
            odds_at: now - Duration::seconds(age_secs), drift: None, drift_secs: None,
        }
    }

    /// The favorite side, fresh, deep and pre-game, priced below consensus.
    #[test]
    fn a_fresh_deep_pre_game_favorite_prices_the_side() {
        let l = line(0.726, 10, 30, 1800, Some(0.01));
        let (edge, fair) = sports_side_edge(&l, dec!(0.68), &rules(), Utc::now()).expect("qualifies");
        assert_eq!(fair, dec!(0.726));
        assert_eq!(edge, dec!(0.046));
    }

    /// The longshot side is refused however large its apparent edge, because
    /// that edge is the de-vig artifact the pre-registration treats as its
    /// negative control. A 0.30 consensus against a 0.20 ask is a 10c "edge"
    /// and exactly the trade the evidence says loses.
    #[test]
    fn the_longshot_side_is_refused_however_large_the_edge() {
        let l = line(0.30, 12, 30, 1800, Some(0.01));
        assert_eq!(sports_side_edge(&l, dec!(0.20), &rules(), Utc::now()).unwrap_err(),
            "longshot side (below the favorite floor)");
    }

    /// Each remaining rule, named. A line outliving its game is the one that
    /// bites in practice: the board keeps lines for six hours after kick-off.
    #[test]
    fn each_rule_names_itself() {
        let now = Utc::now();
        let cases: [(SportsLine, &str); 5] = [
            (line(0.726, 10,  30,  -60, Some(0.01)), "game already started"),
            (line(0.726, 10, 600, 1800, Some(0.01)), "line too old"),
            (line(0.726,  2,  30, 1800, Some(0.01)), "too few books behind the consensus"),
            (line(0.726, 10,  30, 1800, Some(0.20)), "books disagree (dispersion above max)"),
            (line(0.700, 10,  30, 1800, Some(0.01)), "edge below required"),
        ];
        for (l, expected) in cases {
            assert_eq!(sports_side_edge(&l, dec!(0.68), &rules(), now).unwrap_err(), expected);
        }
    }

    /// A line with no dispersion recorded is not refused on that ground: the
    /// gate binds on evidence of disagreement, not on its absence.
    #[test]
    fn a_missing_dispersion_does_not_refuse_the_side() {
        let l = line(0.726, 10, 30, 1800, None);
        assert!(sports_side_edge(&l, dec!(0.68), &rules(), Utc::now()).is_ok());
    }

    /// An ask at or past the payout bound is not a price to buy at.
    #[test]
    fn an_unusable_ask_is_refused_before_the_edge_is_computed() {
        let l = line(0.99, 10, 30, 1800, Some(0.01));
        for ask in [dec!(0), dec!(1)] {
            assert_eq!(sports_side_edge(&l, ask, &rules(), Utc::now()).unwrap_err(), "no usable ask");
        }
    }
}


#[cfg(test)]
mod event_sigma_tests {
    use super::{event_in_horizon, parse_event_times_et, FairValueStrategyImpl as Fv};
    use chrono::{DateTime, TimeZone, Utc};
    use chrono_tz::America::New_York as Et;
    use rust_decimal::prelude::FromPrimitive;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn et(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> DateTime<Utc> {
        Et.with_ymd_and_hms(y, mo, d, h, mi, 0).unwrap().with_timezone(&Utc)
    }

    /// The 2026-10-06 9AM ET trade, replayed. Real money, −$0.76.
    ///
    /// NO bought at $0.73: strike $86,214, d = −1.02σ at σ 4.378e-5, 2,441s
    /// left, required edge 0.093. At today's pricing the edge was 0.0932 and the
    /// entry cleared by a hair. The hour then realized σ 8.15e-5. At 1.5x the
    /// edge is negative, so the trade is refused outright rather than narrowly.
    #[test]
    fn the_oct_6_entry_is_refused_with_the_event_multiplier() {
        let (strike, sigma, t) = (86214.0_f64, 4.378005091909438e-5_f64, 2441.0_f64);
        let spot = strike * (-1.02_f64 * sigma * t.sqrt()).exp();
        let req = dec!(0.093);
        let edge_at = |mult: f64| {
            let (_, no) = Fv::conservative_side_fairs_ev(spot, strike, sigma, 4.2e-5, t, mult).unwrap();
            Fv::side_edge(Decimal::from_f64(no).unwrap(), dec!(0.73))
        };
        // A Kalshi trade at its 0.07 rate; a dearer venue (Polymarket US Tier 1)
        // already refuses it unscaled.
        if crate::venues::taker_fee_rate() <= dec!(0.07) {
            assert!(edge_at(1.0) >= req, "today's pricing took this trade: edge {}", edge_at(1.0));
        }
        assert!(edge_at(1.5) < req, "the event multiplier must refuse it: edge {}", edge_at(1.5));
        assert!(edge_at(1.5) < Decimal::ZERO, "and not narrowly: the edge is gone entirely");
    }

    /// Every real 9AM ET FairValue entry, replayed from production inputs.
    ///
    /// Ten trades, 2026-09-16 to 2026-10-06, −$3.58 net. Each row is the
    /// entry's own logged strike, d, σ, horizon, ask and required edge, and the
    /// seconds from the 09:30 open (negative = before it). Two things are pinned:
    ///
    /// - The replay at multiplier 1.0 reproduces the edge production logged, to
    ///   within 0.002, so this is the model that traded, not a reconstruction
    ///   of one.
    /// - At the multiplier the knob now produces at each entry's moment, every
    ///   one is refused. Five came AFTER 09:30 (09:30:03 to 09:35:06) and carried
    ///   $2.83 of the loss; treating the open as finished once it passed priced
    ///   all five at 1.0 and let them through.
    #[test]
    fn every_real_9am_entry_is_refused() {
        use super::post_event_multiplier;
        let rows: &[(&str, &str, f64, f64, f64, f64, f64, &str, &str, &str, i64)] = &[
        ("2026-09-16", "NO", 75967.98, -1.3832481497268825, 6.313939637979894e-05, 6.313939637979894e-05, 1616.0, "0.81", "0.0738666666666666666666666667", "0.09012707992884098304800", 189),
        ("2026-09-17", "NO", 76736.59, -1.3210673739839396, 6.393917101966764e-05, 6.393917101966764e-05, 1691.0, "0.78", "0.0763666666666666666666666667", "0.10831797804747507160200", 113),
        ("2026-09-18", "YES", 78043.12, 0.9242592904995711, 4.2637694395202145e-05, 4.2637694395202145e-05, 1837.0, "0.65", "0.080818039792", "0.14542464880250336397312", -33),
        ("2026-09-21", "NO", 85323.0, -1.271042773036409, 9.04422491546886e-05, 9.04422491546886e-05, 1702.0, "0.79", "0.0767333333333333333333333333", "0.0901264764811115407607", 103),
        ("2026-09-22", "NO", 86024.01, -1.1515124924656879, 6.866445972401373e-05, 6.866445972401373e-05, 1801.0, "0.76", "0.080022219136", "0.0948275263196202497472", 3),
        ("2026-09-24", "YES", 83604.26, 1.0611760009758933, 5.476188558506805e-05, 5.476188558506805e-05, 2428.0, "0.74", "0.092913340744", "0.0935833315055540724367", -624),
        ("2026-09-25", "NO", 84471.79, -1.6126983818977039, 7.942385597448673e-05, 7.942385597448673e-05, 1498.0, "0.86", "0.0699333333333333333333333333", "0.0746282733124897635727", 306),
        ("2026-10-01", "NO", 83736.02, -1.2454346376423728, 5.645216357520584e-05, 5.645216357520584e-05, 1956.0, "0.76", "0.083394644112", "0.1140856420451613609788", -152),
        ("2026-10-05", "YES", 85904.0, 1.0751934902284057, 4.2e-05, 3.973325575310889e-05, 3002.0, "0.72", "0.103313976680", "0.1162583380195992087772", -1197),
        ("2026-10-06", "NO", 86214.0, -1.0199870240429811, 4.378005091909438e-05, 4.378005091909438e-05, 2441.0, "0.73", "0.093161747040", "0.0932222231140317512007", -637),
        ];
        // These are Polymarket International trades, so they are priced at the
        // intl taker rate on every build: a US build's 0.06 would describe fees
        // these trades never paid. Where the build's own rate is the same 0.07
        // (intl, Kalshi), the explicit formula is checked against `side_edge`
        // so the two cannot drift apart.
        let intl_rate = dec!(0.07);
        let fee = |p: Decimal| intl_rate * p * (Decimal::ONE - p);
        for &(day, side, strike, d, sigma, realized, t, ask, req, logged, since) in rows {
            let spot = strike * (d * sigma * t.sqrt()).exp();
            let ask_d = Decimal::from_str_exact(ask).unwrap();
            let edge = |m: f64| {
                let (y, n) = Fv::conservative_side_fairs_ev(spot, strike, realized, sigma, t, m).unwrap();
                let fair = Decimal::from_f64(if side == "YES" { y } else { n }).unwrap();
                let explicit = fair - ask_d - fee(ask_d) - fee(fair);
                if crate::venues::taker_fee_rate() == intl_rate {
                    assert_eq!(explicit, Fv::side_edge(fair, ask_d), "{day}: explicit fee formula drifted from side_edge");
                }
                explicit
            };
            let req = Decimal::from_str_exact(req).unwrap();
            let logged = Decimal::from_str_exact(logged).unwrap();
            assert!((edge(1.0) - logged).abs() < dec!(0.002),
                "{day}: replay {} does not reproduce the logged edge {logged}", edge(1.0));
            assert!(edge(1.0) >= req, "{day}: today's pricing took this trade");
            let mult = if since < 0 { 1.5 } else { post_event_multiplier(1.5, since as f64, 3600.0) };
            assert!(edge(mult) < req, "{day} ({since}s from the open): still enters at x{mult:.3}, edge {}", edge(mult));
        }
    }

    /// A multiplier of 1.0 is today's pricing exactly, so shipping the knob
    /// at 1.0 changes nothing.
    #[test]
    fn a_multiplier_of_one_is_todays_pricing() {
        let (spot, strike, t) = (86024.0, 86214.0, 2441.0);
        for (sigma, floor) in [(4.378e-5, 4.2e-5), (2.4e-5, 5.0e-5), (9.0e-5, 4.2e-5)] {
            assert_eq!(
                Fv::conservative_side_fairs_ev(spot, strike, sigma, floor, t, 1.0),
                Fv::conservative_side_fairs(spot, strike, sigma, floor, t),
            );
        }
    }

    /// The multiplier can only lower a side's fair value, never raise it.
    ///
    /// A larger σ pushes a longshot's value UP toward 0.5. Applied flat, that
    /// would manufacture longshot edge at the hardest hour of the day, the
    /// exact failure the vol floor's per-side minimum was written to stop
    /// (2026-09-10 and 09-12, −$3.06 on two longshots). Both sides, both
    /// directions of the strike.
    #[test]
    fn the_multiplier_never_raises_a_fair_value() {
        let strike = 86214.0;
        for spot in [85600.0, 86000.0, 86214.0, 86400.0, 86800.0] {
            for mult in [1.25, 1.5, 2.0, 3.0] {
                let (y1, n1) = Fv::conservative_side_fairs_ev(spot, strike, 4.4e-5, 4.2e-5, 2400.0, 1.0).unwrap();
                let (ym, nm) = Fv::conservative_side_fairs_ev(spot, strike, 4.4e-5, 4.2e-5, 2400.0, mult).unwrap();
                assert!(ym <= y1 + 1e-12, "YES rose at spot {spot} mult {mult}: {y1} -> {ym}");
                assert!(nm <= n1 + 1e-12, "NO rose at spot {spot} mult {mult}: {n1} -> {nm}");
            }
        }
    }

    /// The post-event multiplier is the full value at the event and decays to
    /// 1 as the trailing window fills with post-event data.
    #[test]
    fn the_post_event_multiplier_decays_as_the_window_fills() {
        use super::post_event_multiplier as pem;
        assert!((pem(1.5, 0.0, 3600.0) - 1.5).abs() < 1e-12, "at the event: the full multiplier");
        assert!((pem(1.5, 3600.0, 3600.0) - 1.0).abs() < 1e-12, "a window later: nothing owed");
        assert!((pem(1.5, 99999.0, 3600.0) - 1.0).abs() < 1e-12, "and never below 1");
        // 09:33, 5% of the hour post-open: still almost the whole adjustment.
        assert!(pem(1.5, 180.0, 3600.0) > 1.45);
        let mut prev = f64::INFINITY;
        for secs in (0..=3600).step_by(60) {
            let m = pem(1.5, secs as f64, 3600.0);
            assert!(m <= prev + 1e-12, "monotone non-increasing at {secs}s");
            assert!((1.0..=1.5).contains(&m));
            prev = m;
        }
        assert_eq!(pem(1.0, 0.0, 3600.0), 1.0, "a disabled multiplier stays disabled");
        assert_eq!(pem(0.5, 0.0, 3600.0), 1.0, "and cannot deflate");
    }

    /// The knob carries the open through the rest of the 9AM market.
    #[test]
    fn the_open_still_counts_after_it_has_passed() {
        let mut dc = crate::helpers::dynamic_config::DynamicConfig::default();
        dc.fairvalue_event_sigma_multiplier = dec!(1.5);
        let close = et(2026, 10, 6, 10, 0);
        let at = |h: u32, m: u32| Fv::event_sigma_mult("test-no-profile", &dc, et(2026, 10, 6, h, m), Some(close));
        assert_eq!(at(9, 19), 1.5, "before the open: the full multiplier");
        assert!(at(9, 33) > 1.45, "three minutes after: nearly all of it (was 1.0 before this fix)");
        // 09:55: 25 of 60 minutes post-open, f = 0.417, so 1.5 / sqrt(1.521) = 1.216.
        assert!((at(9, 55) - 1.216).abs() < 0.001, "late in the hour the window is still mostly pre-open: {}", at(9, 55));
        // The 10AM market at 10:40: 70 minutes after the open, window full.
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, et(2026, 10, 6, 10, 40), Some(et(2026, 10, 6, 11, 0))), 1.0);
    }

    /// The 9AM market at the typical entry time contains the 09:30 open.
    #[test]
    fn the_open_is_inside_a_9am_position() {
        let ev = parse_event_times_et("09:30");
        // Tuesday 2026-10-06, entered 09:19, closes 10:00 ET.
        assert!(event_in_horizon(et(2026, 10, 6, 9, 19), et(2026, 10, 6, 10, 0), &ev));
    }

    /// `event_in_horizon` is about events AHEAD. A just-passed event is not in
    /// the horizon; the multiplier it is still owed comes from
    /// `post_event_multiplier` instead.
    #[test]
    fn an_event_that_has_happened_does_not_count() {
        let ev = parse_event_times_et("09:30");
        assert!(!event_in_horizon(et(2026, 10, 6, 9, 40), et(2026, 10, 6, 10, 0), &ev));
        assert!(!event_in_horizon(et(2026, 10, 6, 9, 30), et(2026, 10, 6, 10, 0), &ev),
            "exactly at the event is no longer ahead of it");
    }

    /// A market that closes before the event never sees it.
    #[test]
    fn a_market_closing_before_the_event_is_untouched() {
        let ev = parse_event_times_et("09:30");
        assert!(!event_in_horizon(et(2026, 10, 6, 8, 19), et(2026, 10, 6, 9, 0), &ev));
        // Closing exactly at the event still carries its risk.
        assert!(event_in_horizon(et(2026, 10, 6, 9, 0), et(2026, 10, 6, 9, 30), &ev));
    }

    /// There is no US cash open on a weekend.
    #[test]
    fn weekends_never_match() {
        let ev = parse_event_times_et("09:30");
        // Saturday 2026-10-03 and Sunday 2026-10-04.
        assert!(!event_in_horizon(et(2026, 10, 3, 9, 19), et(2026, 10, 3, 10, 0), &ev));
        assert!(!event_in_horizon(et(2026, 10, 4, 9, 19), et(2026, 10, 4, 10, 0), &ev));
    }

    /// The event moves with Eastern time across daylight saving.
    ///
    /// 09:30 ET is 13:30 UTC in October and 14:30 UTC in December. A fixed UTC
    /// offset would put the multiplier on the wrong hour for half the year.
    #[test]
    fn the_event_follows_daylight_saving() {
        let ev = parse_event_times_et("09:30");
        let dec_entry = Utc.with_ymd_and_hms(2026, 12, 8, 14, 19, 0).unwrap();
        let dec_close = Utc.with_ymd_and_hms(2026, 12, 8, 15, 0, 0).unwrap();
        assert!(event_in_horizon(dec_entry, dec_close, &ev), "Tuesday 09:19 to 10:00 EST");
        let wrong = Utc.with_ymd_and_hms(2026, 12, 8, 13, 19, 0).unwrap();
        let wrong_close = Utc.with_ymd_and_hms(2026, 12, 8, 14, 0, 0).unwrap();
        assert!(!event_in_horizon(wrong, wrong_close, &ev), "08:19 to 09:00 EST is before the open");
    }

    /// A daily market spanning the event's day still sees it.
    #[test]
    fn a_long_horizon_sees_an_event_hours_away() {
        let ev = parse_event_times_et("09:30");
        // Monday 22:00 ET to Tuesday 12:00 ET.
        assert!(event_in_horizon(et(2026, 10, 5, 22, 0), et(2026, 10, 6, 12, 0), &ev));
        // Friday 22:00 ET to Saturday 12:00 ET: the next open is Monday.
        assert!(!event_in_horizon(et(2026, 10, 2, 22, 0), et(2026, 10, 3, 12, 0), &ev));
    }

    /// The knob is operator-typed, so a typo costs one event, not trading.
    #[test]
    fn event_times_parse_leniently() {
        assert_eq!(parse_event_times_et("09:30"), vec![(9, 30)]);
        assert_eq!(parse_event_times_et(" 09:30 , 14:00 "), vec![(9, 30), (14, 0)]);
        assert_eq!(parse_event_times_et("09:30,banana,25:00,14:61,14:00"), vec![(9, 30), (14, 0)]);
        assert!(parse_event_times_et("").is_empty());
        assert!(!event_in_horizon(et(2026, 10, 6, 9, 19), et(2026, 10, 6, 10, 0), &[]),
            "no events configured means no adjustment");
    }

    /// Values at or below 1.0 disable the knob; it exists only to inflate σ.
    #[test]
    fn the_knob_cannot_deflate_volatility() {
        let mut dc = crate::helpers::dynamic_config::DynamicConfig::default();
        let (now, close) = (et(2026, 10, 6, 9, 19), et(2026, 10, 6, 10, 0));
        dc.fairvalue_event_sigma_multiplier = dec!(1.5);
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, now, Some(close)), 1.5);
        dc.fairvalue_event_sigma_multiplier = dec!(0.5);
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, now, Some(close)), 1.0);
        dc.fairvalue_event_sigma_multiplier = dec!(1.0);
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, now, Some(close)), 1.0);
        dc.fairvalue_event_sigma_multiplier = dec!(1.5);
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, now, None), 1.0, "no close time, no adjustment");
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, et(2026, 10, 6, 13, 19), Some(et(2026, 10, 6, 14, 0))), 1.0,
            "an afternoon market is untouched");
    }
    use crate::helpers::sigma_profile::SigmaProfile;
    use std::collections::HashMap;

    /// Closes with returns that alternate ±amp, and ±hot·amp from 9:30 to 11:00
    /// ET on weekdays, over enough days to fill every cell past the minimum.
    fn profile_with_open(hot: f64) -> SigmaProfile {
        use chrono::{Datelike as _, Weekday};
        let mut closes = HashMap::new();
        let mut px = 85_000.0f64;
        let first = chrono::NaiveDate::from_ymd_opt(2026, 8, 3).unwrap();
        let mut last = 0i64;
        for d in 0..40 {
            let day = first + chrono::Duration::days(d);
            let midnight = Et.from_local_datetime(&day.and_hms_opt(0, 0, 0).unwrap()).earliest().unwrap().timestamp();
            let weekend = matches!(day.weekday(), Weekday::Sat | Weekday::Sun);
            for m in 0..1440i64 {
                let (h, mi) = ((m / 60) as u32, (m % 60) as u32);
                let a = if !weekend && ((h == 9 && mi >= 30) || h == 10) { hot * 1e-4 } else { 1e-4 };
                px *= if m % 2 == 0 { a.exp() } else { (-a).exp() };
                last = midnight + 60 * m;
                closes.insert(last, px);
            }
        }
        SigmaProfile::build(&closes, Utc.timestamp_opt(last + 60, 0).unwrap(), 60)
    }

    fn dc_with_profile() -> crate::helpers::dynamic_config::DynamicConfig {
        let mut dc = crate::helpers::dynamic_config::DynamicConfig::default();
        dc.fairvalue_event_sigma_multiplier = dec!(1.5);
        dc.fairvalue_sigma_profile_enabled = true;
        dc.fairvalue_sigma_profile_min_cell_n = 15;
        dc
    }

    /// Where the profile has a cell, it replaces the point event's flat 1.5.
    #[test]
    fn a_profile_cell_supersedes_the_point_event() {
        Fv::set_sigma_profile_for_test("test-prof-a", profile_with_open(2.0));
        let dc = dc_with_profile();
        // Tuesday 2026-10-06, 9:35 ET, hourly close 10:00: the 9:30 cell, forward
        // entirely hot over a calm trailing hour, is exactly 2.0.
        // Close-to-close windows: 9:31..10:00 all hot over 8:31..9:30 with one hot return.
        let exp_930 = (30.0f64 * 4.0 / 30.0).sqrt() / ((59.0f64 + 4.0) / 60.0).sqrt();
        let m = Fv::event_sigma_mult("test-prof-a", &dc, et(2026, 10, 6, 9, 35), Some(et(2026, 10, 6, 10, 0)));
        assert!((m - exp_930).abs() < 1e-3, "{m} vs {exp_930}");
        assert!((m - 1.5).abs() > 0.1, "and it is not the event's flat 1.5");
        // 9:05: the 9:00 cell, 29 calm + 31 hot returns over a calm hour.
        let exp_900 = ((29.0f64 + 31.0 * 4.0) / 60.0).sqrt();
        let m = Fv::event_sigma_mult("test-prof-a", &dc, et(2026, 10, 6, 9, 5), Some(et(2026, 10, 6, 10, 0)));
        assert!((m - exp_900).abs() < 1e-3, "{m} vs {exp_900}");
    }

    /// A calm-hour cell below 1 is clamped: the multiplier only ever removes.
    #[test]
    fn a_calm_cell_never_deflates_sigma() {
        Fv::set_sigma_profile_for_test("test-prof-b", profile_with_open(2.0));
        let dc = dc_with_profile();
        // 11:05 ET: forward calm over a hot trailing hour, cell 0.5.
        let m = Fv::event_sigma_mult("test-prof-b", &dc, et(2026, 10, 6, 11, 5), Some(et(2026, 10, 6, 12, 0)));
        assert_eq!(m, 1.0, "a 0.5 cell would admit trades; that is a separate decision");
    }

    /// No cell (the :50 bucket, a weekend, or no profile at all): the point
    /// event rule applies exactly as it did before the profile existed.
    #[test]
    fn without_a_usable_cell_the_point_event_rule_applies() {
        Fv::set_sigma_profile_for_test("test-prof-c", profile_with_open(2.0));
        let dc = dc_with_profile();
        // 9:55 ET has no cell (forward window under 15 minutes); the open has
        // passed, so the event rule's decay applies: 1.5/sqrt(1-f+f*2.25), f=25/60.
        let m = Fv::event_sigma_mult("test-prof-c", &dc, et(2026, 10, 6, 9, 55), Some(et(2026, 10, 6, 10, 0)));
        assert!((m - 1.216).abs() < 0.002, "{m}");
        // Saturday: the profile is weekday-only and the event rule is too.
        assert_eq!(Fv::event_sigma_mult("test-prof-c", &dc, et(2026, 10, 3, 9, 19), Some(et(2026, 10, 3, 10, 0))), 1.0);
        // An asset with no profile built: the flat event multiplier.
        assert_eq!(Fv::event_sigma_mult("test-prof-none", &dc, et(2026, 10, 6, 9, 19), Some(et(2026, 10, 6, 10, 0))), 1.5);
    }

    /// The profile's cells are remaining-hour ratios, so a daily market keeps
    /// the point-event rule even where a cell exists.
    #[test]
    fn a_daily_horizon_keeps_the_point_event_rule() {
        Fv::set_sigma_profile_for_test("test-prof-d", profile_with_open(2.0));
        let dc = dc_with_profile();
        // 9:35 ET with a close at noon the next day: 2.0 cell exists, but the horizon is 26.4h.
        let m = Fv::event_sigma_mult("test-prof-d", &dc, et(2026, 10, 6, 9, 35), Some(et(2026, 10, 7, 12, 0)));
        // The next day's 9:30 is in the horizon, so the event rule applies: the
        // point 1.5 weighted over 26.4 h with one elevated hour inside it,
        // sqrt(1 + 1.25 * 3600 / 95100) = 1.023, and not the profile's 2.0.
        let exp = (1.0 + 1.25 * 3600.0 / 95_100.0f64).sqrt();
        assert!((m - exp).abs() < 1e-9, "{m} vs {exp}");
        assert!((m - 2.0).abs() > 0.9, "and not the profile's cell");
    }

    /// E76: the point multiplier describes one elevated hour. An hourly market
    /// gets all of it; a daily market gets the variance-weighted share.
    #[test]
    fn the_horizon_weight_leaves_hourly_markets_alone() {
        use super::horizon_weighted_multiplier as hw;
        assert_eq!(hw(1.5, 3600.0, 3600.0), 1.5, "a full hour left: the point multiplier");
        assert_eq!(hw(1.5, 3600.0, 1800.0), 1.5, "half an hour left: still all of it");
        assert_eq!(hw(1.5, 3600.0, 0.0), 1.5, "an expired horizon is not divided by");
        let ten_hours = hw(1.5, 3600.0, 36_000.0);
        assert!((ten_hours - (1.0 + 1.25 * 0.1f64).sqrt()).abs() < 1e-12, "{ten_hours}");
        assert!(ten_hours > 1.0 && ten_hours < 1.07);
        let mut prev = 1.5;
        for hours in 1..=30 {
            let m = hw(1.5, 3600.0, hours as f64 * 3600.0);
            assert!(m <= prev + 1e-12, "non-increasing in the horizon at {hours}h");
            assert!(m >= 1.0);
            prev = m;
        }
        assert_eq!(hw(1.0, 3600.0, 36_000.0), 1.0, "a disabled multiplier stays disabled");
        assert_eq!(hw(0.5, 3600.0, 36_000.0), 1.0, "and cannot deflate");
    }

    /// E76: after a restart the sampler is younger than the configured window,
    /// and most of what it holds is already post-event. Dividing by the full
    /// window priced the open twice.
    #[test]
    fn a_young_sampler_is_not_treated_as_a_full_window() {
        let mut dc = crate::helpers::dynamic_config::DynamicConfig::default();
        dc.fairvalue_event_sigma_multiplier = dec!(1.5);
        let close = et(2026, 10, 6, 10, 0);
        let at = |span: Option<f64>| Fv::event_sigma_mult_with_span("test-no-profile", &dc, et(2026, 10, 6, 9, 40), Some(close), span);
        // A sampler that has run all hour: the full-window reading, f = 10/60.
        let full = 1.5 / (1.0 - 10.0 / 60.0 + 2.25 * 10.0 / 60.0f64).sqrt();
        assert!((at(None) - full).abs() < 1e-9, "no sampler yet falls back to the window: {}", at(None));
        assert!((at(Some(3600.0)) - full).abs() < 1e-9, "a full sampler reads the same");
        assert!((at(Some(4000.0)) - full).abs() < 1e-9, "a sampler a little over the window (pruning lag) is capped at it");
        // Restarted at 09:25: 15 minutes held, 10 of them post-open, f = 2/3.
        let young = 1.5 / (1.0 - 2.0 / 3.0 + 2.25 * 2.0 / 3.0f64).sqrt();
        assert!((at(Some(900.0)) - young).abs() < 1e-9, "{} vs {young}", at(Some(900.0)));
        assert!(young < 1.12 && full > 1.36, "the two readings differ materially: {young} vs {full}");
        // Restarted after the open: everything the sampler holds is post-open.
        assert_eq!(at(Some(300.0)), 1.0, "nothing left to owe");
        // The live entry point reads the same sampler-free asset the same way.
        assert_eq!(Fv::event_sigma_mult("test-no-profile", &dc, et(2026, 10, 6, 9, 40), Some(close)), at(None));
    }

    /// E76: on a long horizon the owed multiplier is measured toward the
    /// horizon-weighted ahead value, floored at 1.
    #[test]
    fn the_post_event_multiplier_toward_a_long_horizon_never_deflates() {
        use super::post_event_multiplier_toward as toward;
        // Same as the plain rule when ahead == event.
        assert!((toward(1.5, 1.5, 600.0, 3600.0) - super::post_event_multiplier(1.5, 600.0, 3600.0)).abs() < 1e-12);
        // A daily horizon just after the open: the trailing window has seen
        // almost none of it, so nearly the whole (small) ahead value is owed.
        let ahead = (1.0 + 1.25 * 0.1f64).sqrt();
        assert!((toward(1.5, ahead, 0.0, 3600.0) - ahead).abs() < 1e-12);
        // Once the window has caught up the honest ratio is ahead / 1.5 < 1: floored.
        assert_eq!(toward(1.5, ahead, 3600.0, 3600.0), 1.0);
        assert_eq!(toward(1.0, ahead, 0.0, 3600.0), 1.0, "a disabled multiplier stays disabled");
    }

    /// The knob off: the profile is ignored even when it has a cell.
    #[test]
    fn the_profile_knob_off_restores_the_event_rule() {
        Fv::set_sigma_profile_for_test("test-prof-e", profile_with_open(2.0));
        let mut dc = dc_with_profile();
        dc.fairvalue_sigma_profile_enabled = false;
        // 9:35: the event rule, five minutes into its post-open decay, 1.5/sqrt(1-f+2.25f) at f=5/60.
        let m = Fv::event_sigma_mult("test-prof-e", &dc, et(2026, 10, 6, 9, 35), Some(et(2026, 10, 6, 10, 0)));
        let exp = 1.5 / (1.0 - 5.0 / 60.0 + 2.25 * 5.0 / 60.0f64).sqrt();
        assert!((m - exp).abs() < 1e-9, "{m} vs {exp}");
        assert!((m - 2.0).abs() > 0.4, "and not the profile's cell");
    }

    /// The 2026-10-06 trade under the real profile's 9:10 cell (1.47 from the
    /// production corpus): refused, with its edge gone, as under the event rule.
    #[test]
    fn the_oct_6_entry_is_refused_under_the_profile_factor_too() {
        let (strike, sigma, t) = (86214.0_f64, 4.378005091909438e-5_f64, 2441.0_f64);
        let spot = strike * (-1.02_f64 * sigma * t.sqrt()).exp();
        let (_, no) = Fv::conservative_side_fairs_ev(spot, strike, sigma, 4.2e-5, t, 1.47).unwrap();
        let edge = Fv::side_edge(Decimal::from_f64(no).unwrap(), dec!(0.73));
        assert!(edge < dec!(0.093), "required edge was 0.093; at the 9:10 cell it is {edge}");
        assert!(edge < dec!(0.01), "and not narrowly");
    }

}

// ── The model reading, for the Markets page ──────────────────────────────────

/// What FairValue would make of a market right now, with the viper's own math:
/// the floored and event-adjusted σ, the conservative per-side fairs, the edge
/// taper and the fee-aware edges. A reading, not a decision: it runs none of
/// the gates after the edge (coin-flip, pin, price band, persistence, OBI).
#[derive(Clone, Debug, serde::Serialize)]
pub struct ModelReading {
    /// The late-window rule's knob as read (`fairvalue_entry_window_secs`);
    /// 0 means no restriction.
    pub entry_window_secs: i64,
    /// Whether the rule admits an entry at `secs_left`; see `entry_window_open`.
    /// A positive edge with the window closed is a reading, not a trade.
    pub entry_window_open: bool,
    pub spot: f64,
    pub strike: f64,
    pub secs_left: i64,
    pub sigma_realized: f64,
    pub sigma_floor: f64,
    /// `max(realized, floor) * event_mult`, the σ the fair is priced with.
    pub sigma_used: f64,
    pub event_mult: f64,
    pub fair_yes: f64,
    pub fair_no: f64,
    pub required_edge: Decimal,
    /// Fee-aware edge against the live ask; `None` without an ask.
    pub edge_yes: Option<Decimal>,
    pub edge_no: Option<Decimal>,
    /// σ samples the sampler holds; the viper needs `FAIRVALUE_MIN_VOL_SAMPLES`.
    pub samples: usize,
}

/// Why no reading exists, in words the page can print.
#[derive(Clone, Debug, PartialEq)]
pub enum ModelUnavailable {
    /// The σ sampler for this asset holds too few samples. It is fed only by a
    /// running FairValue viper on a squadron for the asset.
    NoSamples { have: usize, need: usize },
    /// The sampler has samples but nothing recent: the viper that fed it has
    /// stopped, so its σ describes a tape that ended `age_secs` ago.
    Stale { age_secs: u64 },
    /// The market has closed.
    Expired,
    /// A spot, strike or σ that cannot be priced.
    Degenerate,
}

/// Newest sample older than this and the sampler is a record, not a reading.
/// The viper samples every `FAIRVALUE_VOL_SAMPLE_SECS`; four misses is stopped.
const SAMPLER_STALE_SECS: u64 = config::FAIRVALUE_VOL_SAMPLE_SECS * 4;

impl std::fmt::Display for ModelUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSamples { have, need } => write!(
                f,
                "sigma sampler warming: {have} of {need} samples (it is fed by a running FairValue viper for this asset)"
            ),
            Self::Stale { age_secs } => write!(
                f,
                "sigma sampler stale: its newest sample is {age_secs}s old (no FairValue viper is feeding it)"
            ),
            Self::Expired => write!(f, "the market has closed"),
            Self::Degenerate => write!(f, "spot, strike or sigma cannot be priced"),
        }
    }
}

impl FairValueStrategyImpl {
    /// Read the sampler without feeding it: the running viper owns the samples
    /// and the σ profile; this only looks.
    fn sampler_sigma(asset: &str) -> Result<(f64, usize), ModelUnavailable> {
        let samples = match globals(asset).vol_samples.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let have = samples.len();
        let need = config::FAIRVALUE_MIN_VOL_SAMPLES;
        if have < need {
            return Err(ModelUnavailable::NoSamples { have, need });
        }
        let (span_secs, age_secs) = match (samples.front(), samples.back()) {
            (Some((f, _)), Some((b, _))) => (b.duration_since(*f).as_secs_f64(), Instant::now().duration_since(*b).as_secs()),
            _ => return Err(ModelUnavailable::NoSamples { have, need }),
        };
        if age_secs > SAMPLER_STALE_SECS {
            return Err(ModelUnavailable::Stale { age_secs });
        }
        let prices: Vec<f64> = samples.iter().map(|(_, p)| *p).collect();
        drop(samples);
        sigma_per_sqrt_sec(&prices, span_secs, need)
            .map(|s| (s, have))
            .ok_or(ModelUnavailable::Degenerate)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn model_reading(
        asset: &str,
        dc: &crate::helpers::dynamic_config::DynamicConfig,
        spot: f64,
        strike: f64,
        now: DateTime<Utc>,
        close: DateTime<Utc>,
        yes_ask: Option<Decimal>,
        no_ask: Option<Decimal>,
    ) -> Result<ModelReading, ModelUnavailable> {
        let secs_left = (close - now).num_seconds();
        if secs_left <= 0 {
            return Err(ModelUnavailable::Expired);
        }
        if !(spot > 0.0) || !(strike > 0.0) {
            return Err(ModelUnavailable::Degenerate);
        }
        let (sigma_realized, samples) = Self::sampler_sigma(asset)?;
        let floor = Self::sigma_floor(Self::min_sigma(dc), dc.fairvalue_sigma_floor_horizon_secs, secs_left);
        let event_mult = Self::event_sigma_mult(asset, dc, now, Some(close));
        let (fair_yes, fair_no) =
            Self::conservative_side_fairs_ev(spot, strike, sigma_realized, floor, secs_left as f64, event_mult)
                .ok_or(ModelUnavailable::Degenerate)?;
        let to_dec = |p: f64| Decimal::from_f64_retain(p).map(|d| d.round_dp(10)).unwrap_or(dec!(0.5));
        let edge_for = |fair: f64, ask: Option<Decimal>| -> Option<Decimal> {
            let e = Self::side_edge(to_dec(fair), ask?);
            (e != NO_EDGE).then_some(e)
        };
        Ok(ModelReading {
            entry_window_secs: dc.fairvalue_entry_window_secs,
            entry_window_open: Self::entry_window_open(dc.fairvalue_entry_window_secs, secs_left),
            spot,
            strike,
            secs_left,
            sigma_realized,
            sigma_floor: floor,
            sigma_used: sigma_realized.max(floor) * event_mult,
            event_mult,
            fair_yes,
            fair_no,
            required_edge: Self::required_edge(dc, secs_left),
            edge_yes: edge_for(fair_yes, yes_ask),
            edge_no: edge_for(fair_no, no_ask),
            samples,
        })
    }
}

#[cfg(test)]
mod model_reading_tests {
    use super::*;
    use crate::helpers::dynamic_config::DynamicConfig;
    use std::time::Duration;

    /// Fill an asset's sampler with `n` alternating prices, 15 s apart, as the
    /// running viper would have over the last minutes.
    fn seed(asset: &str, n: usize) {
        seed_ending(asset, n, 0);
    }

    /// Like `seed`, with the newest sample `ended_secs_ago` in the past.
    fn seed_ending(asset: &str, n: usize, ended_secs_ago: u64) {
        let mut g = globals(asset).vol_samples.lock().unwrap();
        g.clear();
        let now = Instant::now() - Duration::from_secs(ended_secs_ago);
        for i in 0..n {
            let t = now - Duration::from_secs(15 * (n - i) as u64);
            let p = if i % 2 == 0 { 81_000.0 } else { 81_040.0 };
            g.push_back((t, p));
        }
    }

    fn dc() -> DynamicConfig {
        let mut d = DynamicConfig::default();
        d.fairvalue_sigma_profile_enabled = false;
        d.fairvalue_event_sigma_multiplier = dec!(1.0);
        d
    }

    /// The reading is the viper's own arithmetic: the two sides' fairs are each
    /// the conservative one, so together they never exceed a dollar, and with
    /// no ask there is no edge to report.
    #[test]
    fn a_warm_sampler_prices_both_sides_conservatively() {
        seed("MODEL-TEST-A", 48);
        let now = Utc::now();
        let r = FairValueStrategyImpl::model_reading(
            "MODEL-TEST-A", &dc(), 81_100.0, 81_000.0, now, now + chrono::Duration::seconds(1800), None, None,
        ).unwrap();
        assert!(r.fair_yes > 0.5, "spot above strike favors YES: {}", r.fair_yes);
        assert!(r.fair_yes + r.fair_no <= 1.0 + 1e-9);
        assert!(r.edge_yes.is_none() && r.edge_no.is_none());
        assert!(r.sigma_used >= r.sigma_realized);
        assert_eq!(r.samples, 48);
        assert_eq!(r.secs_left, 1800);
        let with_ask = FairValueStrategyImpl::model_reading(
            "MODEL-TEST-A", &dc(), 81_100.0, 81_000.0, now, now + chrono::Duration::seconds(1800), Some(dec!(0.60)), Some(dec!(0.42)),
        ).unwrap();
        assert!(with_ask.edge_yes.is_some() && with_ask.edge_no.is_some());
    }

    /// Until a running viper has fed forty samples there is no σ, and the
    /// reading says how many it has rather than inventing one.
    #[test]
    fn a_cold_sampler_says_how_many_samples_it_has() {
        seed("MODEL-TEST-B", 10);
        let now = Utc::now();
        let e = FairValueStrategyImpl::model_reading(
            "MODEL-TEST-B", &dc(), 81_100.0, 81_000.0, now, now + chrono::Duration::seconds(1800), None, None,
        ).unwrap_err();
        assert_eq!(e, ModelUnavailable::NoSamples { have: 10, need: config::FAIRVALUE_MIN_VOL_SAMPLES });
        assert!(e.to_string().contains("10 of"));
    }

    /// A squadron that stood down leaves its last hour of samples behind. They
    /// are a record of a tape that ended, not a σ for now.
    #[test]
    fn a_sampler_nobody_feeds_is_stale_not_current() {
        seed_ending("MODEL-TEST-D", 48, 600);
        let now = Utc::now();
        let e = FairValueStrategyImpl::model_reading(
            "MODEL-TEST-D", &dc(), 81_100.0, 81_000.0, now, now + chrono::Duration::seconds(1800), None, None,
        ).unwrap_err();
        assert!(matches!(e, ModelUnavailable::Stale { age_secs } if age_secs >= 600), "{e:?}");
    }

    #[test]
    fn a_closed_market_has_no_reading() {
        seed("MODEL-TEST-C", 48);
        let now = Utc::now();
        let e = FairValueStrategyImpl::model_reading(
            "MODEL-TEST-C", &dc(), 81_100.0, 81_000.0, now, now - chrono::Duration::seconds(1), None, None,
        ).unwrap_err();
        assert_eq!(e, ModelUnavailable::Expired);
    }
}

#[cfg(test)]
mod entry_window_tests {
    use super::FairValueStrategyImpl as FV;

    /// Zero (and anything below) means the rule is off: every horizon admits.
    #[test]
    fn zero_disables_the_window() {
        assert!(FV::entry_window_open(0, 3500));
        assert!(FV::entry_window_open(0, 30));
        assert!(FV::entry_window_open(-1, 3500));
    }

    /// Inside the last 15 minutes the entry is admitted.
    #[test]
    fn inside_the_window_admits() {
        assert!(FV::entry_window_open(900, 899));
        assert!(FV::entry_window_open(900, 120));
    }

    /// Earlier in the hour the entry is declined, and the boundary is
    /// exclusive, matching the replay's `T < 900`.
    #[test]
    fn outside_or_on_the_boundary_declines() {
        assert!(!FV::entry_window_open(900, 900));
        assert!(!FV::entry_window_open(900, 901));
        assert!(!FV::entry_window_open(900, 3500));
    }
}
