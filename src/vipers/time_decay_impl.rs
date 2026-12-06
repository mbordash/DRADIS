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

/// Time Decay (Theta) Strategy
///
/// Exploits YES+NO price convergence toward $1.00 as hourly markets approach expiry.
///
/// ── Maker Entry (0% Fee) ────────────────────────────────────────────────────
/// Polymarket charges 0% on GTC maker fills.  This strategy posts resting GTC
/// bids for BOTH YES and NO tokens simultaneously during the theta window
/// (TIME_DECAY_MIN_SECS_TO_EXPIRY ↔ TIME_DECAY_MAX_SECS_TO_EXPIRY).
///
///   Entry cost  = YES_bid + NO_bid  (0% fee — maker fills)
///   Settlement  = $1.00             (0% fee — automatic at expiry)
///   Net profit  = 1.00 − YES_bid − NO_bid
///
/// Typical hourly market in final 30 min: combined_bid ≈ $0.97 → +$0.03/share.
/// At a $15 position per leg, that's ~$0.45 per round-trip, with zero fee drag.
///
/// Previously used FAK (taker) entries at ask prices, which were structurally
/// unprofitable: taker fee alone (1000 bps × $1.00) = $0.10, wiping all theta.
///
/// ── Exit Paths ──────────────────────────────────────────────────────────────
///   1. Settlement (preferred): hold both legs to market close; receive $1.00
///      automatically from Polymarket — no exit order needed, no exit fee.
///   2. Convergence exit: if combined_bid reaches TIME_DECAY_CONVERGENCE_EXIT_BID
///      ($0.998) before expiry, sell early via FAK to bank the profit sooner.
///      (FAK exit incurs taker fee, but profit is realized immediately.)
///   3. Stop-loss exit: if combined_bid diverges badly (IV spike), exit via FAK.
///   4. Expiry forced exit: sell before MARKET_EXPIRY_SAFETY_BUFFER_SECS to
///      avoid settlement edge cases.
///
/// ── One-sided fills (the normal first half) ──────────────────────────────────
///   Two resting bids fill at different times, so a lone leg is expected, not an
///   orphan. The engine's lone-leg policy for this viper is `HoldAndManage`
///   (`state::lone_leg_policy`): the partner bid keeps resting until the expiry
///   buffer (its sync task cancels it then), and the held leg is managed here:
///   5. Lone-leg stop: sell the leg (FAK) when its bid falls
///      TIME_DECAY_LONE_LEG_STOP_LOSS_PERCENT below its own entry (never less
///      than LONE_LEG_STOP_FLOOR, and never inside the leg's own displayed
///      spread times TIME_DECAY_LONE_LEG_STOP_SPREAD_MULT [E119]), on any tick:
///      the min hold does not apply to a lone leg [B139]. The partner's resting bid is pulled with it on every venue
///      (Polymarket International before the sale, Kalshi and Polymarket US
///      once the sale confirms [B138]): with the held leg gone there is no
///      pair left for it to complete. The market then takes no new pair until
///      its close [B140]: the book just moved through a stop, and with the
///      stop and the pull both done inside seconds the next tick would
///      otherwise re-bid it (2026-12-04: three lone legs in 4.5 minutes).
///      A pair stop-loss (path 3) arms the same lock. While either leg is
///      still held the entry side refuses a second pair outright.
///   6. Otherwise the leg is held to settlement (zero exit fee, EV about zero at
///      a near-fair fill). Worst case is the leg's notional, bounded first by
///      the stop and then by TIME_DECAY_POSITION_SIZE_USDC per leg.
///   On 2026-10-01 the Arbitrage rule sold such a leg 8s after it filled, as a
///   taker, for a loss that was 63% fee on a one-cent move.
///
/// ── Book-Settled Gate ────────────────────────────────────────────────────────
///   The two bids must come from one settled two-sided book. An hourly book's
///   bids sum to about 0.99 with a cent or two of spread per leg, so the implied
///   theta `1 − (yes_bid + no_bid)` is a few cents at most. Entry is refused when
///   it exceeds TIME_DECAY_MAX_NET_THETA, or when either leg's own spread does
///   (`book_settled`). A bigger gap is not theta: the quotes were caught mid flip
///   or torn from different book states. 2026-10-17 00:44:59 ET: spot sat on the
///   strike, the book flipped 15 cents a minute, one tick read 0.42 / 0.44 (14
///   cents of "theta"), the YES leg filled as the book swung through it, the NO
///   bid never could, and the lone-leg stop sold at 0.37.
///
/// ── Entry Dwell [E119] ───────────────────────────────────────────────────────
///   Every gate below is read on one tick. In a volatile minute they fail on
///   different ticks, and the first tick on which they all happen to pass is
///   what admits the pair; that tick tends to be a strike cross. 2026-12-06
///   00:43 ET on production: the four gates tripped on nearly every tick for
///   three minutes, one tick at 00:43:50 passed them all as BTC crossed the
///   strike, the NO leg filled at 00:43:55 and was stopped at 00:43:56 with the
///   velocity gate tripping again. So a pair is placed only once every market
///   gate (oracle, staleness, OBI, band, book-settled, convergence, theta,
///   exposure) has passed on every evaluation for `time_decay_gate_dwell_secs`
///   in a row on this market; any gate failure restarts the count. 0 is off.
///
/// ── Oracle Volatility Gate ───────────────────────────────────────────────────
///   Blocks entry when oracle signals active repricing or sustained trend:
///   - |velocity_5s| > TIME_DECAY_MAX_FAST_VELOCITY_* (active move in progress)
///   - |oracle_drift_60m| > TIME_DECAY_MAX_SLOW_DRIFT_* (sustained hourly trend)
///
///   For open positions, the stop-loss distance is halved when fast velocity is
///   elevated — exiting before a vol spike diverges the combined bid.

use async_trait::async_trait;
use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use chrono::{DateTime, Utc};

use crate::orchestrator::{Strategy, StrategyContext};
use crate::state::{StrategySignal, StrategyStatus, OrderParams, PositionKey};
use crate::venues::core::MarketId;
use crate::config;
use crate::venues::core::TimeInForce;

const STRATEGY_NAME: &str = "TimeDecayStrategy";

/// Which legs of a TimeDecay pair are in hand, from each leg's presence and
/// fill confirmation. `None` means no position on that side at all; `Some(c)`
/// means a position exists and `c` says whether its fill is confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PairState {
    /// Nothing on either side.
    Empty,
    /// Both legs present with the same confirmation state: a hedged pair, or a
    /// pair whose fills have not yet been synced (first seconds, ghost mode).
    Pair,
    /// Only the YES leg is held. `partner_resting` is true while the NO bid's
    /// pending position is still tracked (its GTC is on the book).
    LoneYes { partner_resting: bool },
    /// Only the NO leg is held; see `LoneYes`.
    LoneNo { partner_resting: bool },
}

pub fn pair_state(yes: Option<bool>, no: Option<bool>) -> PairState {
    match (yes, no) {
        (None, None) => PairState::Empty,
        (Some(true), Some(false)) => PairState::LoneYes { partner_resting: true },
        (Some(false), Some(true)) => PairState::LoneNo { partner_resting: true },
        (Some(_), Some(_)) => PairState::Pair,
        (Some(_), None) => PairState::LoneYes { partner_resting: false },
        (None, Some(_)) => PairState::LoneNo { partner_resting: false },
    }
}

/// What to do with a lone leg this tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoneLegDecision {
    /// Keep the leg: toward settlement, with the partner bid resting.
    Hold,
    /// The leg's bid has fallen through its stop: sell it (FAK).
    Stop,
}

/// The least a lone-leg stop may sit below its entry, whatever the percentage
/// and the velocity tightening say. On the conservative profile 8% x 0.35 of a
/// 0.49 entry is 1.4c, a stop that a one-cent wobble would fire and pay the
/// taker fee on; the floor is what the min hold used to protect against [B139].
pub const LONE_LEG_STOP_FLOOR: Decimal = dec!(0.02);

/// The lone-leg stop, pure. `stop_pct` is a fraction of the leg's own entry
/// (`time_decay_lone_leg_stop_pct`), tightened by `tighten_mult` while oracle
/// velocity is elevated, exactly as the pair stop is, and never closer than
/// [`LONE_LEG_STOP_FLOOR`]. Not held back by `time_decay_min_hold_secs`: that
/// hold keeps the PAIR stop from paying the spread on a one-cent wobble, but a
/// lone leg is a naked at-the-money binary with minutes left, and the hold is
/// what decided both December 2026 losses on production (eth-open 12-03 and
/// xrp-open 12-04: the leg was 3 to 6c down inside 40 s, the stop fired at
/// exactly +120 s, 13 to 17c down) [B139]. Was: suppressed inside the min
/// hold. A non-positive bid is an empty book, not a crash: there is nothing to
/// sell into, and an exit priced at zero would be booked as a wipeout.
pub fn lone_leg_decision(
    entry: Decimal,
    bid: Decimal,
    stop_pct: Decimal,
    iv_elevated: bool,
    tighten_mult: Decimal,
) -> LoneLegDecision {
    lone_leg_decision_on_book(entry, bid, Decimal::ZERO, stop_pct, iv_elevated, tighten_mult, Decimal::ZERO)
}

/// [E119] The lone-leg stop read against the leg's own book: `lone_leg_decision`
/// with the stop also floored at `spread_mult` times the displayed spread
/// (`ask - bid` on the leg's side, this tick). A passive fill is adverse by
/// construction: the price moved through the bid to fill it, so the first tick
/// after a fill usually shows the bid a spread under the entry, and a stop
/// inside the spread sells into that tick and pays the taker fee for a move the
/// book has not made. Five of the twelve lone-leg stops on production between
/// 2026-12-04 and 2026-12-06 closed 3 to 4 cents down, a spread's width, each
/// about a third fee.
///
/// Because the spread is read from the current bid, the floor is a reference
/// price: `bid < entry - mult * (ask - bid)` is `(1 - mult) * bid + mult * ask
/// < entry`. So the stop fires when the bid is through the percentage stop AND
/// that reference price is under the entry: at 0 the bid alone (as before), at
/// 0.5 the mid, at 1.0 the ask. A bid swept away under a standing ask (the
/// Maker's 2026-12-05 book, B141) is then not a stop; a book that has moved
/// down is. On Kalshi a side's ask is the complement of the other side's best
/// bid, so at 1.0 the stop asks the opposite side to bid through the complement
/// of the entry: the better sensor on a one-sided book, where no resting ask
/// exists to go stale. An ask of 0 or 1.00 is not a quote (every venue fills an
/// empty ask side with 1.00; B43), so the floor is simply not applied on that
/// tick and the stop reads the bid alone. A ghost quote fills only once the ask
/// has crossed its bid, so in ghost mode the floor is already satisfied on the
/// fill tick and ghost stop counts understate what the floor does live.
/// `spread_mult` 0 turns the floor off.
pub fn lone_leg_decision_on_book(
    entry: Decimal,
    bid: Decimal,
    ask: Decimal,
    stop_pct: Decimal,
    iv_elevated: bool,
    tighten_mult: Decimal,
    spread_mult: Decimal,
) -> LoneLegDecision {
    if bid <= Decimal::ZERO {
        return LoneLegDecision::Hold;
    }
    let ask_quoted = ask > Decimal::ZERO && ask < Decimal::ONE;
    let distance = lone_leg_stop_distance(entry, ask - bid, stop_pct, iv_elevated, tighten_mult, spread_mult, ask_quoted);
    if bid < entry - distance {
        LoneLegDecision::Stop
    } else {
        LoneLegDecision::Hold
    }
}

/// [E119] How far under its entry a lone leg's stop sits: the percentage stop
/// (tightened while velocity is elevated), never under [`LONE_LEG_STOP_FLOOR`],
/// and never under `spread * spread_mult` while the leg's ask is quoted.
pub fn lone_leg_stop_distance(
    entry: Decimal,
    spread: Decimal,
    stop_pct: Decimal,
    iv_elevated: bool,
    tighten_mult: Decimal,
    spread_mult: Decimal,
    ask_quoted: bool,
) -> Decimal {
    let pct = if iv_elevated { stop_pct * tighten_mult } else { stop_pct };
    let mut distance = (entry * pct).max(LONE_LEG_STOP_FLOOR);
    if ask_quoted && spread > Decimal::ZERO && spread_mult > Decimal::ZERO {
        distance = distance.max(spread * spread_mult);
    }
    distance
}

/// Throttle for the gate-rejection log line: `asset → (last reason, logged at)`.
///
/// Process-global rather than a field on the strategy for the same reason as the
/// maker's trackers — patrol rebuilds every strategy object on each market
/// rotation, which would reset per-instance state every hour and turn a throttled
/// line into an hourly repeat.
/// Is the snapshot one settled two-sided book, or two legs caught mid flip?
///
/// `Err` names the gate reason. Rejects when the implied theta
/// `1 − (yes_bid + no_bid)` exceeds `max_net_theta`, or when either leg's own
/// spread does. A leg with no ask on record (`0`) is not spread-checked: zero
/// means "not quoted", never "free" (B43).
pub fn book_settled(
    yes_bid: Decimal, no_bid: Decimal, yes_ask: Decimal, no_ask: Decimal, max_net_theta: Decimal,
) -> Result<(), &'static str> {
    if dec!(1) - (yes_bid + no_bid) > max_net_theta {
        return Err("book in transition (implied theta above cap)");
    }
    for (bid, ask) in [(yes_bid, yes_ask), (no_bid, no_ask)] {
        if ask > Decimal::ZERO && ask - bid > max_net_theta {
            return Err("book in transition (leg spread above cap)");
        }
    }
    Ok(())
}

fn time_decay_gate_log_state()
    -> &'static std::sync::Mutex<std::collections::HashMap<String, (String, std::time::Instant)>>
{
    static REG: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, (String, std::time::Instant)>>
    > = std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// True when this gate rejection should be logged: the blocking reason CHANGED,
/// or the interval elapsed since the last emit for the same reason.
///
/// TimeDecay previously reported gate reasons ONLY to the in-memory
/// `viper_status` registry, which is a live snapshot with no history. That made
/// its idleness unexplainable after the fact: the strategy is the only
/// consistently profitable viper yet has entered 3 times ever, and nothing on
/// disk said which of its five conjunctive gates was doing the blocking. Logging
/// on change keeps the volume near zero on a steady book while still recording
/// every transition — which is what makes a widening experiment measurable.
fn time_decay_gate_log_permitted(asset: &str, reason: &str) -> bool {
    let reg = time_decay_gate_log_state();
    let mut reg = match reg.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    match reg.get(asset) {
        Some((prev, at))
            if prev == reason
                && at.elapsed().as_secs() < config::TIME_DECAY_GATE_LOG_INTERVAL_SECS =>
        {
            false
        }
        _ => {
            reg.insert(asset.to_string(), (reason.to_string(), std::time::Instant::now()));
            true
        }
    }
}

/// [B140] Markets where a Time Decay lone leg was stopped, each locked against a
/// fresh pair until its close: YES token id -> locked until. Process-global like
/// Maker's toxic cooldown, because patrol rebuilds the strategy objects on every
/// market rotation and a per-instance set would not outlive the stop.
///
/// Why a lock at all: a stopped leg means this book is moving against whichever
/// side fills, and the stop (B139) plus the partner pull (B138) leave the market
/// clear within seconds, so without memory the next tick re-bids the same book.
/// On 2026-12-04 that was three lone legs in 4.5 minutes on one ETH hourly.
/// Keyed on the YES token: both legs belong to one market, and a new market has
/// a new token, so a lock can never carry over to the next expiry. Deliberately
/// not scoped to the squadron: two squadrons on one market share the lock,
/// because the evidence is about the book, not about who held the leg. An
/// engine restart clears the registry.
fn time_decay_stop_locks() -> &'static std::sync::Mutex<std::collections::HashMap<String, DateTime<Utc>>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, DateTime<Utc>>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Lock `yes_token`'s market against a new Time Decay pair until `until`. A later
/// arm never shortens a lock already held (the stop signal re-fires every tick
/// while the exit retries).
fn arm_time_decay_stop_lock(yes_token: &str, until: DateTime<Utc>) {
    let mut reg = time_decay_stop_locks().lock().unwrap_or_else(|p| p.into_inner());
    let slot = reg.entry(yes_token.to_string()).or_insert(until);
    if until > *slot { *slot = until; }
}

/// True while `yes_token`'s market is locked at `now`. Expired locks are pruned
/// on read, so the registry holds at most one entry per market still open.
fn time_decay_stop_locked(yes_token: &str, now: DateTime<Utc>) -> bool {
    let mut reg = time_decay_stop_locks().lock().unwrap_or_else(|p| p.into_inner());
    reg.retain(|_, until| *until > now);
    reg.contains_key(yes_token)
}

/// [E119] Entry dwell: `squadron|yes_token -> when this market's gates were
/// first seen all clear, on this squadron, with no failure since`. Process-global
/// like the stop locks, because the strategy object is rebuilt on every
/// rotation. Keyed per squadron because the gates read each squadron's own
/// settings (band, cap, thresholds), so one squadron's failure says nothing
/// about another's book. An engine restart clears it, costing one dwell.
fn time_decay_dwell_registry() -> &'static std::sync::Mutex<std::collections::HashMap<String, (DateTime<Utc>, DateTime<Utc>)>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, (DateTime<Utc>, DateTime<Utc>)>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// A run of clear evaluations is continuous only while they keep arriving: a
/// gap longer than this (a tick skipped on the per-strategy timeout, a loop
/// that `continue`d on a not-ready book, a venue pause) restarts it, or the
/// first clear tick after the gap would place the pair with no dwell at all,
/// which is the one-clear-tick case the dwell exists for. Ticks are 500 ms on
/// Kalshi and Polymarket US and 50 ms on Polymarket International.
const DWELL_GAP_SECS: i64 = 5;

fn time_decay_dwell_key(squadron_id: &str, yes_token: &str) -> String {
    format!("{squadron_id}|{yes_token}")
}

/// A gate failed on this evaluation: the dwell count starts over. Returns when
/// the broken run began, if there was one, so the caller can say what broke it.
fn time_decay_dwell_reset(key: &str) -> Option<DateTime<Utc>> {
    let mut reg = time_decay_dwell_registry().lock().unwrap_or_else(|p| p.into_inner());
    reg.remove(key).map(|(since, _)| since)
}

/// Every gate passed on this evaluation: returns when the run of clear
/// evaluations began (`now` if this is its first, or if the last clear
/// evaluation was more than [`DWELL_GAP_SECS`] ago). Entries not seen for
/// three hours are pruned on the way; a market lives one.
fn time_decay_dwell_clear_since(key: &str, now: DateTime<Utc>) -> DateTime<Utc> {
    let mut reg = time_decay_dwell_registry().lock().unwrap_or_else(|p| p.into_inner());
    let horizon = now - chrono::Duration::hours(3);
    reg.retain(|_, (_, last_seen)| *last_seen > horizon);
    let run = reg.entry(key.to_string()).or_insert((now, now));
    if (now - run.1).num_seconds() > DWELL_GAP_SECS {
        *run = (now, now);
    } else {
        run.1 = now;
    }
    run.0
}

/// [E119] Has the run of clear evaluations that began at `since` lasted
/// `dwell_secs`? A dwell of 0 or less is off: the first clear tick places the pair.
pub fn dwell_satisfied(since: DateTime<Utc>, now: DateTime<Utc>, dwell_secs: i64) -> bool {
    dwell_secs <= 0 || (now - since).num_seconds() >= dwell_secs
}

pub struct TimeDecayStrategyImpl;

#[async_trait]
impl Strategy for TimeDecayStrategyImpl {
    async fn evaluate_entry(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config; // hot-reloadable snapshot for this tick

        // "Why no trades?" registry feed (GET /api/vipers/status) plus a throttled
        // log line so the blocking gate is recoverable from history, not just from
        // a live snapshot — see `time_decay_gate_log_permitted`.
        let report = |r: &str| {
            crate::helpers::viper_status::report_reason(&ctx.crypto_filter, &self.name(), r);
            if time_decay_gate_log_permitted(&ctx.crypto_filter, r) {
                tracing::info!("🔒 TimeDecay gate: {}", r);
            }
        };
        // [E119] Any refusal on this market restarts its entry dwell; only the
        // dwell's own wait (reported through `report` directly) does not.
        let dwell_key = time_decay_dwell_key(&ctx.squadron_id, ctx.market.yes_token.as_str());
        let idle = |r: &str| {
            // A broken run is logged with its length and what broke it, so the
            // log says whether the dwell is reachable on this book at all.
            if let Some(since) = time_decay_dwell_reset(&dwell_key) {
                let secs = (Utc::now() - since).num_seconds();
                if secs >= 1 {
                    tracing::info!("⏳ TimeDecay dwell reset at {}s by: {}", secs, r);
                }
            }
            report(r);
        };
        if !dc.enable_time_decay {
            idle("disabled in config");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Global Risk Check ────────────────────────────────────────────────
        if crate::vipers::drawdown_limit_hit(ctx) {
            idle("daily drawdown limit hit");
            return Ok(StrategySignal::NoSignal);
        }

        let (market, snap) = (&ctx.market, &ctx.snapshot);

        let seconds_to_expiry = match market.market_close_time {
            Some(close_time) => (close_time - Utc::now()).num_seconds(),
            None => { idle("market has no close time"); return Ok(StrategySignal::NoSignal) },
        };

        // ── Theta window gate (uses dynamic min/max secs) ────────────────────
        if seconds_to_expiry < dc.time_decay_min_secs_to_expiry
            || seconds_to_expiry > dc.time_decay_max_secs_to_expiry
        {
            idle("outside theta window (expiry timing)");
            return Ok(StrategySignal::NoSignal);
        }

        // ── [B140] One pair per market after a lone-leg stop ──────────────────
        if time_decay_stop_locked(market.yes_token.as_str(), Utc::now()) {
            idle("a lone leg was stopped on this market this expiry: no new pair");
            return Ok(StrategySignal::NoSignal);
        }

        // ── [B140] No second pair while either leg is held ───────────────────
        // The Kalshi and US loops evaluate the entry before the exit on a tick
        // and their pair-entry arm would record a new guard over a held leg's;
        // the exposure cap alone does not refuse ($5 held + $5 new is not above
        // a $10 cap). Refuse here, on every venue, so the lock above is a
        // second line and not the only one.
        {
            let pos_map = ctx.positions.lock().await;
            if pos_map.contains_key(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, market.yes_token.clone()))
                || pos_map.contains_key(&PositionKey::new(&ctx.squadron_id, STRATEGY_NAME, market.no_token.clone()))
            {
                idle("pair already on this market");
                return Ok(StrategySignal::NoSignal);
            }
        }

        // ── Oracle Volatility Gate ────────────────────────────────────────────
        // On a crypto market an oracle of 0 is "unknown" (the raptor publishes
        // 0 for the level AND the rates when it has no level to give, see
        // `raptors::price::publish_level`), not a quiet underlying: with the
        // thresholds below scaled by the oracle, zeros would pass both tests
        // and the bid would rest with no volatility check at all. A squadron
        // with no price feed at all (`has_price_feed`) is not held: its oracle
        // has always been 0 and this gate is not what protects it.
        if ctx.has_price_feed && ctx.market_class.as_deref() == Some("crypto") && ctx.snapshot.oracle_price <= Decimal::ZERO {
            idle("oracle price unknown (price raptor not connected)");
            return Ok(StrategySignal::NoSignal);
        }
        let (max_fast_vel, max_slow_drift) = TimeDecayStrategy::iv_thresholds(ctx.snapshot.oracle_price, dc.time_decay_max_fast_velocity_pct, dc.time_decay_max_slow_drift_pct);
        if ctx.snapshot.velocity.abs() > max_fast_vel {
            idle("underlying moving too fast");
            return Ok(StrategySignal::NoSignal);
        }
        if ctx.snapshot.oracle_drift_60m.abs() > max_slow_drift {
            idle("60m drift too large");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Snapshot staleness gate ───────────────────────────────────────────
        // The snapshot is updated via WebSocket events.  Between events the snapshot
        // retains stale depth values — a book that appears neutral can actually be
        // adverse when the WebSocket hasn't fired recently.
        // 2026-05-07 T3: entered with entry_hb_age_sec=34, stale OBI slipped the gate.
        let snapshot_age_secs = (Utc::now() - snap.timestamp).num_seconds();
        if snapshot_age_secs > config::TIME_DECAY_MAX_SNAPSHOT_AGE_SECS {
            tracing::debug!(
                "🚫 TimeDecay entry blocked: snapshot too stale ({}s > max {}s)",
                snapshot_age_secs, config::TIME_DECAY_MAX_SNAPSHOT_AGE_SECS
            );
            idle("snapshot stale");
            return Ok(StrategySignal::NoSignal);
        }

        // ── OBI gate ─────────────────────────────────────────────────────────
        let yes_bid = snap.yes_bid;
        let no_bid  = snap.no_bid;
        // Source selected by `obi_use_whole_book`; -1 when there is no depth at
        // all, which blocks entry. "Ghost OBI" trades (zero depth at evaluation
        // but adverse heartbeat OBI) caused losses in the 2026-05-07 afternoon
        // session, where the tick snapshot had missing depth while the heartbeat
        // showed -0.76 to -0.96.
        let whole_book = dc.obi_use_whole_book;
        let yes_obi = snap.yes_obi(whole_book);
        let no_obi  = snap.no_obi(whole_book);
        // Use the stricter of the dynamic config value or the compile-time constant.
        // This prevents a stale DB value (written before the constant was tightened)
        // from silently bypassing the gate.  The config constant is the hard floor.
        let obi_block = dc.time_decay_obi_adverse_block.max(config::TIME_DECAY_OBI_ADVERSE_BLOCK);
        if yes_obi < obi_block || no_obi < obi_block {
            idle("adverse book imbalance (OBI)");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Price bounds gate ─────────────────────────────────────────────────
        // Use the stricter of the dynamic config value or the compile-time constant.
        // This prevents a stale DB value (e.g. 0.65 left from an earlier session)
        // from letting skewed entries (yes_bid=0.59, 0.63) through.
        // 2026-05-08 session: DB had max_entry_price=0.65; compile-time is 0.50.
        // TimeDecay only makes sense in the symmetric zone where BOTH legs are near 0.50.
        // Bounded by the build CEILING, not the compiled profile's default: the
        // default is a risk posture that moves with the baked template, the
        // ceiling is the most any build vouches for. With the default here, a
        // conservative AMI silently held every runtime profile to its own value
        // (the 2026-10-01 finding), and the 2026-08-29 approval of 0.50 could
        // never take effect. Same constant `apply_build_caps` enforces.
        let max_entry = dc.time_decay_max_entry_price.min(config::TIME_DECAY_MAX_ENTRY_PRICE_CEILING);
        if yes_bid > max_entry || yes_bid < dc.time_decay_min_entry_price {
            idle("market skewed (YES leg outside symmetric band)");
            return Ok(StrategySignal::NoSignal);
        }
        if no_bid > max_entry || no_bid < dc.time_decay_min_entry_price {
            idle("market skewed (NO leg outside symmetric band)");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Book-settled gate ─────────────────────────────────────────────────
        // Both bids are in the band; now they must be from one settled book,
        // not two legs caught mid flip (the 2026-10-17 entry, see the header).
        if let Err(reason) = book_settled(yes_bid, no_bid, snap.yes_ask, snap.no_ask, dc.time_decay_max_net_theta) {
            idle(reason);
            return Ok(StrategySignal::NoSignal);
        }

        // ── Pre-entry convergence check ───────────────────────────────────────
        if yes_bid + no_bid >= dc.time_decay_convergence_exit_bid {
            idle("already converged (no theta left)");
            return Ok(StrategySignal::NoSignal);
        }

        // ── Theta opportunity check (inline with dynamic thresholds) ──────────
        let combined_bid = yes_bid + no_bid;
        let net = dec!(1.0) - combined_bid;
        if net >= dc.min_time_decay_net_profit {
            let trade_size = dc.time_decay_position_size_usdc;

            // ── Strategy Exposure Check ──────────────────────────────────────
            let current_exposure = {
                let pos_map = ctx.positions.lock().await;
                pos_map.iter()
                    .filter(|(k, _)| (k.strategy == STRATEGY_NAME) && k.squadron == ctx.squadron_id)
                    .filter(|(_, p)| p.counts_toward_exposure(chrono::Utc::now()))
                    .map(|(_, p)| p.shares * p.avg_entry)
                    .sum::<Decimal>()
            };
            if current_exposure + trade_size > dc.time_decay_max_exposure_usdc {
                idle("exposure cap reached");
                return Ok(StrategySignal::NoSignal);
            }

            // ── [E119] Entry dwell ───────────────────────────────────────────
            // Every gate above passed on this tick. The pair goes out only once
            // they have passed on every tick for the dwell; see the header.
            let now = Utc::now();
            let since = time_decay_dwell_clear_since(&dwell_key, now);
            if !dwell_satisfied(since, now, dc.time_decay_gate_dwell_secs) {
                report(&format!("gates clear: waiting out the entry dwell ({} s)", dc.time_decay_gate_dwell_secs));
                return Ok(StrategySignal::NoSignal);
            }

            let pair_shares = trade_size / combined_bid;

            // Viper Backtrace: persist the gate/decision state for this entry
            // (keyed by the YES leg, the primary leg that record_entry_signal records).
            crate::helpers::metrics::stash_entry_signals_json(market.yes_token.as_str(), serde_json::json!({
                "viper": "TimeDecay",
                "yes_bid": yes_bid.to_string(),
                "no_bid": no_bid.to_string(),
                "yes_ask": snap.yes_ask.to_string(),
                "no_ask": snap.no_ask.to_string(),
                "combined_bid": combined_bid.to_string(),
                "max_net_theta": dc.time_decay_max_net_theta.to_string(),
                "net_theta": net.to_string(),
                "pair_shares": pair_shares.to_string(),
                "trade_size": trade_size.to_string(),
                "gate_dwell_secs": dc.time_decay_gate_dwell_secs,
                "gates_clear_since": since.to_rfc3339(),
            }));

            return Ok(StrategySignal::Entry {
                params: OrderParams {
                    token_id:    market.yes_token.clone(),
                    price:       yes_bid,
                    shares:      pair_shares,
                    fee_bps:     0,
                    is_neg_risk: market.is_neg_risk,
                    market_name: market.market_name.clone(),
                    condition_id: market.condition_id.clone(),
                    order_type: TimeInForce::Gtc,
                    post_only:  true,
                    ghost_mode: dc.ghost_mode,
                },
                pair_params: Some(OrderParams {
                    token_id:    market.no_token.clone(),
                    price:       no_bid,
                    shares:      pair_shares,
                    fee_bps:     0,
                    is_neg_risk: market.is_neg_risk,
                    market_name: market.market_name.clone(),
                    condition_id: market.condition_id.clone(),
                    order_type: TimeInForce::Gtc,
                    post_only:  true,
                    ghost_mode: dc.ghost_mode,
                }),
            });
        }
        idle("theta below minimum net profit");
        Ok(StrategySignal::NoSignal)
    }

    async fn evaluate_exit(&self, ctx: &StrategyContext) -> Result<StrategySignal> {
        let dc = &ctx.dynamic_config;
        let pos_map = ctx.positions.lock().await;

        let (market, snap) = (&ctx.market, &ctx.snapshot);

        let yes_key = PositionKey::new(&ctx.squadron_id, "TimeDecayStrategy", market.yes_token.clone());
        let no_key  = PositionKey::new(&ctx.squadron_id, "TimeDecayStrategy", market.no_token.clone());

        // One-sided fills are the normal first half of this trade (two resting
        // bids fill apart), so sort the legs before any pair arithmetic runs: the
        // pair branch below used to run on a pending partner as if it were held,
        // and a lone leg had no exit at all.
        let ghost = dc.ghost_mode;
        let (yes_pos, no_pos) = (pos_map.get(&yes_key), pos_map.get(&no_key));
        let state = pair_state(
            yes_pos.map(|p| p.fill_effective_at(ghost).is_some()),
            no_pos.map(|p| p.fill_effective_at(ghost).is_some()),
        );
        match state {
            PairState::Empty => return Ok(StrategySignal::NoSignal),
            PairState::Pair => {}
            PairState::LoneYes { partner_resting } | PairState::LoneNo { partner_resting } => {
                let lone_yes = matches!(state, PairState::LoneYes { .. });
                let (leg, token, bid, ask, fee_bps, side) = if lone_yes {
                    (yes_pos.expect("lone YES leg is present"), market.yes_token.clone(), snap.yes_bid, snap.yes_ask, market.yes_fee_bps as u16, "YES")
                } else {
                    (no_pos.expect("lone NO leg is present"), market.no_token.clone(), snap.no_bid, snap.no_ask, market.no_fee_bps as u16, "NO")
                };
                let (max_fast_vel, _) = TimeDecayStrategy::iv_thresholds(snap.oracle_price, dc.time_decay_max_fast_velocity_pct, dc.time_decay_max_slow_drift_pct);
                let iv_elevated = snap.oracle_price > dec!(0) && snap.velocity.abs() > max_fast_vel; // [B96] no price, no IV read
                let held_secs = (Utc::now() - leg.fill_effective_at(ghost).unwrap_or(leg.opened_at)).num_seconds();
                // [B139] No min hold here: see `lone_leg_decision`. [E119] The
                // stop never sits inside the leg's own displayed spread.
                let decision = lone_leg_decision_on_book(
                    leg.avg_entry, bid, ask, dc.time_decay_lone_leg_stop_pct, iv_elevated,
                    dc.time_decay_iv_stop_tighten_multiplier, dc.time_decay_lone_leg_stop_spread_mult,
                );
                let partner = if partner_resting { "partner bid resting" } else { "partner bid gone" };
                if matches!(decision, LoneLegDecision::Stop) {
                    // [B140] This book is done for the expiry, whether or not the
                    // sale below fills on this tick (a killed FAK retries next tick
                    // and re-arms the same lock).
                    let until = market.market_close_time
                        .unwrap_or_else(|| Utc::now() + chrono::Duration::seconds(dc.time_decay_max_secs_to_expiry));
                    arm_time_decay_stop_lock(market.yes_token.as_str(), until);
                }
                return Ok(match decision {
                    LoneLegDecision::Stop => StrategySignal::Exit {
                        params: OrderParams {
                            token_id: token, price: bid, shares: leg.shares, fee_bps,
                            is_neg_risk: market.is_neg_risk, market_name: market.market_name.clone(),
                            condition_id: market.condition_id.clone(), order_type: TimeInForce::Fak,
                            post_only: false, ghost_mode: dc.ghost_mode,
                        },
                        reason: format!(
                            "Time Decay lone-leg SL{}: {} bid=${:.4} entry=${:.4} ({})",
                            if iv_elevated { " (IV-tightened)" } else { "" }, side, bid, leg.avg_entry, partner,
                        ),
                        exit_pair: false,
                    },
                    LoneLegDecision::Hold => {
                        tracing::debug!(
                            "⏳ TimeDecay lone {} leg held: bid=${:.4} ask=${:.4} entry=${:.4} held={}s ({}) — toward settlement",
                            side, bid, ask, leg.avg_entry, held_secs, partner,
                        );
                        StrategySignal::NoSignal
                    }
                });
            }
        }

        if let (Some(yp), Some(np)) = (yes_pos, no_pos) {
            let yes_bid = snap.yes_bid;
            let no_bid  = snap.no_bid;

            // ── Convergence exit ──────────────────────────────────────────────
            if yes_bid + no_bid >= dc.time_decay_convergence_exit_bid {
                return Ok(StrategySignal::Exit {
                    params: OrderParams { token_id: market.yes_token.clone(), price: yes_bid, shares: yp.shares, fee_bps: market.yes_fee_bps as u16, is_neg_risk: market.is_neg_risk, market_name: market.market_name.clone(), condition_id: market.condition_id.clone(), order_type: TimeInForce::Fak, post_only: false, ghost_mode: dc.ghost_mode },
                    reason: "Time Decay convergence".to_string(),
                    exit_pair: true,
                });
            }

            // ── Dynamic stop: tighten when vol is elevated ────────────────────
            let (max_fast_vel, _) = TimeDecayStrategy::iv_thresholds(ctx.snapshot.oracle_price, dc.time_decay_max_fast_velocity_pct, dc.time_decay_max_slow_drift_pct);
            let iv_elevated = snap.oracle_price > dec!(0) && snap.velocity.abs() > max_fast_vel; // [B96] no price, no IV read
            let effective_stop_pct = if iv_elevated {
                let tight = dc.time_decay_stop_loss_pct * dc.time_decay_iv_stop_tighten_multiplier;
                tracing::debug!("⚡ TimeDecay IV elevated (|vel|={:.2}): stop tightened to {:.1}%", snap.velocity, tight * dec!(100));
                tight
            } else {
                dc.time_decay_stop_loss_pct
            };

            // ── Min-hold guard ────────────────────────────────────────────────
            let hold_secs = (Utc::now() - yp.opened_at).num_seconds();
            if hold_secs < dc.time_decay_min_hold_secs {
                tracing::debug!("⏳ TimeDecay SL suppressed: hold={}s < min={}s", hold_secs, dc.time_decay_min_hold_secs);
            } else {
                let combined_bid = yes_bid + no_bid;
                // ── Entry-relative stop-loss ──────────────────────────────────────
                // Previous formula used convergence_exit_bid (0.998) as the SL reference,
                // which caused the threshold (0.998 × 0.95 = 0.9481) to be ABOVE typical
                // entry combined bids (0.73–0.97) — either firing immediately or allowing
                // huge losses.  Now anchored to actual entry cost so 5% means 5% of
                // what we paid, regardless of how skewed the entry was.
                let entry_combined = yp.avg_entry + np.avg_entry;
                let sl_threshold = entry_combined * (dec!(1) - effective_stop_pct);
                if combined_bid < sl_threshold {
                    // [B140] A torn pair is the same evidence against this book
                    // as a stopped lone leg: no new pair here until the close.
                    let until = market.market_close_time
                        .unwrap_or_else(|| Utc::now() + chrono::Duration::seconds(dc.time_decay_max_secs_to_expiry));
                    arm_time_decay_stop_lock(market.yes_token.as_str(), until);
                    return Ok(StrategySignal::Exit {
                        params: OrderParams { token_id: market.yes_token.clone(), price: yes_bid, shares: yp.shares, fee_bps: market.yes_fee_bps as u16, is_neg_risk: market.is_neg_risk, market_name: market.market_name.clone(), condition_id: market.condition_id.clone(), order_type: TimeInForce::Fak, post_only: false, ghost_mode: dc.ghost_mode },
                        reason: format!("Time Decay SL{}", if iv_elevated { " (IV-tightened)" } else { "" }),
                        exit_pair: true,
                    });
                }
            }

            // ── Forced expiry exit ────────────────────────────────────────────
            if let Some(close_time) = market.market_close_time {
                if (close_time - Utc::now()).num_seconds() < config::MARKET_EXPIRY_SAFETY_BUFFER_SECS as i64 {
                    return Ok(StrategySignal::Exit {
                        params: OrderParams { token_id: market.yes_token.clone(), price: yes_bid, shares: yp.shares, fee_bps: market.yes_fee_bps as u16, is_neg_risk: market.is_neg_risk, market_name: market.market_name.clone(), condition_id: market.condition_id.clone(), order_type: TimeInForce::Fak, post_only: false, ghost_mode: dc.ghost_mode },
                        reason: "Time Decay Expiry".to_string(),
                        exit_pair: true,
                    });
                }
            }
        }
        Ok(StrategySignal::NoSignal)
    }

    fn status(&self) -> StrategyStatus { StrategyStatus::Active }
    fn name(&self) -> String { "TimeDecayStrategy".to_string() }
    fn venue(&self) -> &'static str { "Hourly" }
    fn max_exposure(&self) -> rust_decimal::Decimal { crate::config::TIME_DECAY_MAX_EXPOSURE_USDC }
    fn risk_model(&self) -> &'static str { "Gross hedged (per leg)" }
}

pub struct TimeDecayStrategy;

impl TimeDecayStrategy {
    /// Return (max_fast_velocity, max_slow_drift) scaled to the current oracle price.
    pub fn iv_thresholds(oracle_price: Decimal, max_fast_velocity_pct: Decimal, max_slow_drift_pct: Decimal) -> (Decimal, Decimal) {
        (
            config::oracle_threshold(max_fast_velocity_pct, oracle_price),
            config::oracle_threshold(max_slow_drift_pct, oracle_price),
        )
    }

    /// Check whether the combined bid gap is wide enough to cover the
    /// MIN_TIME_DECAY_NET_PROFIT threshold.
    ///
    /// Now takes **bid prices** (not ask prices) and assumes **0% maker fee**:
    ///   net = 1.00 − yes_bid − no_bid
    ///
    /// The old signature took ask prices and deducted up to 10% taker fees,
    /// making it structurally impossible to fire.  Maker entry eliminates that.
    pub fn calculate_theta_opportunity(yes_bid: Decimal, no_bid: Decimal, secs: i64) -> Option<ThetaSignal> {
        if !TimeDecayStrategy::is_in_theta_window(secs) { return None; }
        let combined_bid = yes_bid + no_bid;
        let net = dec!(1.0) - combined_bid;    // 0% entry fee + 0% settlement exit
        if net >= config::MIN_TIME_DECAY_NET_PROFIT {
            return Some(ThetaSignal {
                mode: ThetaMode::Settlement,
                combined_ask: combined_bid,    // field reused for combined_bid in maker mode
                net_profit_per_share: net,
                total_fees: dec!(0),
            });
        }
        None
    }

    pub fn is_in_theta_window(secs: i64) -> bool {
        secs >= config::TIME_DECAY_MIN_SECS_TO_EXPIRY && secs <= config::TIME_DECAY_MAX_SECS_TO_EXPIRY
    }
    pub fn should_convergence_exit(yb: Decimal, nb: Decimal) -> bool {
        yb + nb >= config::TIME_DECAY_CONVERGENCE_EXIT_BID
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ThetaMode { Settlement, Convergence }

pub struct ThetaSignal { pub mode: ThetaMode, pub combined_ask: Decimal, pub net_profit_per_share: Decimal, pub total_fees: Decimal }

pub struct TimeDecayPosition { pub yes_token_id: MarketId, pub no_token_id: MarketId, pub entry_time: DateTime<Utc>, pub expiry_time: DateTime<Utc>, pub yes_entry_price: Decimal, pub no_entry_price: Decimal, pub position_size: Decimal, pub total_invested: Decimal, pub mode: ThetaMode }

impl TimeDecayPosition {
    pub fn time_to_expiry(&self) -> i64 { (self.expiry_time - Utc::now()).num_seconds() }
    pub fn is_expired(&self) -> bool { self.time_to_expiry() <= 0 }
}

#[cfg(test)]
mod gate_log_throttle_tests {
    use super::time_decay_gate_log_permitted;

    #[test]
    fn first_rejection_for_an_asset_logs() {
        assert!(time_decay_gate_log_permitted("tdtest_first", "outside theta window"));
    }

    #[test]
    fn same_reason_repeats_are_suppressed() {
        let a = "tdtest_repeat";
        assert!(time_decay_gate_log_permitted(a, "snapshot stale"));
        assert!(!time_decay_gate_log_permitted(a, "snapshot stale"));
        assert!(!time_decay_gate_log_permitted(a, "snapshot stale"));
    }

    #[test]
    fn a_changed_reason_always_logs_immediately() {
        // The transition is the whole signal — it is what says which gate took
        // over as the binding constraint, so it must never be throttled away.
        let a = "tdtest_change";
        assert!(time_decay_gate_log_permitted(a, "outside theta window"));
        assert!(!time_decay_gate_log_permitted(a, "outside theta window"));
        assert!(time_decay_gate_log_permitted(a, "underlying moving too fast"));
        assert!(!time_decay_gate_log_permitted(a, "underlying moving too fast"));
        assert!(time_decay_gate_log_permitted(a, "outside theta window"));
    }

    #[test]
    fn assets_throttle_independently() {
        assert!(time_decay_gate_log_permitted("tdtest_btc", "exposure cap reached"));
        assert!(time_decay_gate_log_permitted("tdtest_eth", "exposure cap reached"));
    }
}

#[cfg(test)]
mod lone_leg_tests {
    use super::{lone_leg_decision, lone_leg_decision_on_book, lone_leg_stop_distance, pair_state, LoneLegDecision, PairState};
    use rust_decimal_macros::dec;

    /// Production, 2026-10-01 06:37 ET: YES filled and confirmed at 17s, the NO bid
    /// still pending on the book. That is a lone YES with its partner resting —
    /// the viper's to manage, not a pair and not nothing.
    #[test]
    fn a_confirmed_leg_beside_a_pending_partner_is_a_lone_leg() {
        assert_eq!(pair_state(Some(true), Some(false)), PairState::LoneYes { partner_resting: true });
        assert_eq!(pair_state(Some(false), Some(true)), PairState::LoneNo { partner_resting: true });
    }

    /// After the partner bid is cancelled (sync window closed, or pulled by the
    /// stop path) the leg stands alone with no bid to pair against.
    #[test]
    fn a_leg_with_no_partner_position_is_a_lone_leg_with_the_bid_gone() {
        assert_eq!(pair_state(Some(true), None), PairState::LoneYes { partner_resting: false });
        assert_eq!(pair_state(None, Some(true)), PairState::LoneNo { partner_resting: false });
        assert_eq!(pair_state(Some(false), None), PairState::LoneYes { partner_resting: false }, "a chain-adopted leg is still ours");
    }

    /// Both confirmed is the hedge; both unconfirmed is the first seconds after
    /// placement (or ghost mode) and keeps the pair arithmetic it always had.
    #[test]
    fn matching_confirmation_is_a_pair_and_nothing_is_empty() {
        assert_eq!(pair_state(Some(true), Some(true)), PairState::Pair);
        assert_eq!(pair_state(Some(false), Some(false)), PairState::Pair);
        assert_eq!(pair_state(None, None), PairState::Empty);
    }

    /// The production leg: entry 0.45, bid 0.44 when it was sold. A one-cent move
    /// is inside a 10% stop, so the leg is held — the fee-dominated flatten does
    /// not happen. At 0.40 (−11%) the stop fires.
    #[test]
    fn the_production_leg_is_held_and_a_real_drop_is_stopped() {
        let hold = lone_leg_decision(dec!(0.45), dec!(0.44), dec!(0.10), false, dec!(0.5));
        assert_eq!(hold, LoneLegDecision::Hold);
        let stop = lone_leg_decision(dec!(0.45), dec!(0.40), dec!(0.10), false, dec!(0.5));
        assert_eq!(stop, LoneLegDecision::Stop);
        // Exactly at the threshold is not through it.
        assert_eq!(lone_leg_decision(dec!(0.45), dec!(0.405), dec!(0.10), false, dec!(0.5)), LoneLegDecision::Hold);
    }

    /// Elevated oracle velocity halves the stop, as it does for the pair.
    #[test]
    fn elevated_velocity_tightens_the_stop() {
        assert_eq!(lone_leg_decision(dec!(0.45), dec!(0.42), dec!(0.10), false, dec!(0.5)), LoneLegDecision::Hold);
        assert_eq!(lone_leg_decision(dec!(0.45), dec!(0.42), dec!(0.10), true, dec!(0.5)), LoneLegDecision::Stop);
    }

    /// An empty book (bid 0) is never a stop: there is nothing to sell into and
    /// a zero-priced exit would book a wipeout that did not happen.
    #[test]
    fn an_empty_book_holds() {
        assert_eq!(lone_leg_decision(dec!(0.45), dec!(0), dec!(0.10), false, dec!(0.5)), LoneLegDecision::Hold);
    }

    /// [B139] The two December 2026 production losses, from the books. ETH
    /// 12-03: entry 0.49, bid 0.45 at +41 s. XRP 12-04: entry 0.46, bid 0.40 at
    /// +2 s. Both stop at once under an 8% distance (3.9c / 3.7c); the old min
    /// hold held them to +120 s, 13c and 17c down.
    #[test]
    fn the_december_lone_legs_stop_inside_the_first_minute() {
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.46), dec!(0.08), false, dec!(0.35)), LoneLegDecision::Hold, "ETH at +11 s: 3c down, inside 3.9c");
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.45), dec!(0.08), false, dec!(0.35)), LoneLegDecision::Stop, "ETH at +41 s");
        assert_eq!(lone_leg_decision(dec!(0.46), dec!(0.40), dec!(0.08), false, dec!(0.35)), LoneLegDecision::Stop, "XRP at +2 s");
    }

    /// [B139] The tightened distance never goes under the floor: the
    /// conservative profile's 8% x 0.35 of 0.49 is 1.4c, so a one-cent wobble to
    /// 0.48 or 0.47 holds, and only a bid under 0.47 (2c down) stops. A wide
    /// percentage is not floored down.
    /// Production 2026-12-06 00:43:56 ET: NO filled at 0.46, one second later
    /// the bid read 0.43 and the IV-tightened stop (2.3c) sold. With the ask
    /// still at 0.48 the stop never sits inside the 5c spread, so the leg is
    /// held: at 1.0 the stop also needs the ask under the entry, so a bid swept
    /// away under a standing ask is not a stop and a book that has moved down
    /// is. At 0.5 it is the mid that must be under the entry. With the floor
    /// off, or with no ask on record, the stop reads exactly as before.
    #[test]
    fn the_stop_never_sits_inside_the_displayed_spread() {
        let td = |bid, ask, mult| lone_leg_decision_on_book(dec!(0.46), bid, ask, dec!(0.10), true, dec!(0.5), mult);
        assert_eq!(td(dec!(0.43), dec!(0.48), dec!(1.0)), LoneLegDecision::Hold, "3c down inside a 5c spread");
        assert_eq!(td(dec!(0.40), dec!(0.48), dec!(1.0)), LoneLegDecision::Hold, "the bid swept to 0.40 under a standing 0.48 ask: not a repricing");
        assert_eq!(td(dec!(0.40), dec!(0.46), dec!(1.0)), LoneLegDecision::Hold, "the ask exactly at the entry is not under it");
        assert_eq!(td(dec!(0.40), dec!(0.45), dec!(1.0)), LoneLegDecision::Stop, "the book moved down: ask under the entry, bid through the stop");
        assert_eq!(td(dec!(0.43), dec!(0.45), dec!(1.0)), LoneLegDecision::Stop, "a 2c spread does not widen a 2.3c stop");
        assert_eq!(td(dec!(0.45), dec!(0.45), dec!(1.0)), LoneLegDecision::Hold, "ask under the entry but the bid is inside the percentage stop");
        assert_eq!(td(dec!(0.43), dec!(0.48), dec!(0.5)), LoneLegDecision::Stop, "at 0.5 the mid (0.455) is under the entry: the production tick stops");
        assert_eq!(td(dec!(0.43), dec!(0.50), dec!(0.5)), LoneLegDecision::Hold, "at 0.5 a mid of 0.465 holds");
        assert_eq!(td(dec!(0.43), dec!(0.48), dec!(0)), LoneLegDecision::Stop, "floor off: the 2.3c stop fires");
        assert_eq!(td(dec!(0.43), dec!(0), dec!(1.0)), LoneLegDecision::Stop, "no ask on record: not spread-checked");
        assert_eq!(td(dec!(0.43), dec!(1), dec!(1.0)), LoneLegDecision::Stop, "empty ask side (every venue fills it with 1.00): not spread-checked");
        assert_eq!(td(dec!(0.43), dec!(0.99), dec!(1.0)), LoneLegDecision::Hold, "a quoted 0.99 ask is a quote");
        assert_eq!(td(dec!(0.36), dec!(0.40), dec!(1.0)), LoneLegDecision::Stop, "the Dec 4 ETH leg, 13c down with the ask at 0.40");
        assert_eq!(td(dec!(0), dec!(0.48), dec!(1.0)), LoneLegDecision::Hold, "an empty book still holds");
    }

    /// The pure distance: the widest of the percentage stop, the 2c floor and
    /// the spread floor; an inverted or absent ask contributes nothing.
    #[test]
    fn the_stop_distance_is_the_widest_of_its_three_floors() {
        let d = |spread, mult, quoted| lone_leg_stop_distance(dec!(0.46), spread, dec!(0.10), true, dec!(0.5), mult, quoted);
        assert_eq!(d(dec!(0.05), dec!(1.0), true), dec!(0.05));
        assert_eq!(d(dec!(0.02), dec!(1.0), true), dec!(0.023), "the percentage stop when it is the widest");
        assert_eq!(d(dec!(0.01), dec!(1.0), true), dec!(0.023));
        assert_eq!(d(dec!(0.05), dec!(0), true), dec!(0.023), "mult 0 is off");
        assert_eq!(d(dec!(0.05), dec!(1.0), false), dec!(0.023), "ask not quoted");
        assert_eq!(d(dec!(-0.02), dec!(1.0), true), dec!(0.023), "an inverted book is not a spread");
        assert_eq!(lone_leg_stop_distance(dec!(0.30), dec!(0.01), dec!(0.05), true, dec!(0.5), dec!(1.0), true), dec!(0.02), "the 2c floor");
    }

    /// `lone_leg_decision` is the book-blind reading, floor off.
    #[test]
    fn the_book_blind_reading_is_unchanged() {
        for (bid, iv) in [(dec!(0.44), false), (dec!(0.40), false), (dec!(0.42), true), (dec!(0), false)] {
            assert_eq!(
                lone_leg_decision(dec!(0.45), bid, dec!(0.10), iv, dec!(0.5)),
                lone_leg_decision_on_book(dec!(0.45), bid, dec!(0.99), dec!(0.10), iv, dec!(0.5), dec!(0)),
            );
        }
    }

    #[test]
    fn the_stop_distance_is_floored_at_two_cents() {
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.48), dec!(0.08), true, dec!(0.35)), LoneLegDecision::Hold);
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.47), dec!(0.08), true, dec!(0.35)), LoneLegDecision::Hold, "exactly at the floor is not through it");
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.469), dec!(0.08), true, dec!(0.35)), LoneLegDecision::Stop);
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.44), dec!(0.12), false, dec!(0.5)), LoneLegDecision::Hold, "12% of 0.49 is 5.9c; 0.44 is 5c down, inside: the floor never narrows a wide stop");
        // On a cent-tick book "not through at exactly 2c" means the first bid
        // that stops is 3c down: the realized floor stop is 3c + the taker fee.
        assert_eq!(lone_leg_decision(dec!(0.49), dec!(0.46), dec!(0.08), true, dec!(0.35)), LoneLegDecision::Stop);
        // The band floor with the schema's smallest percentage: 0.35 x 5% is
        // 1.75c, floored to 2c, so 0.33 holds and 0.329 stops.
        assert_eq!(lone_leg_decision(dec!(0.35), dec!(0.33), dec!(0.05), false, dec!(0.5)), LoneLegDecision::Hold);
        assert_eq!(lone_leg_decision(dec!(0.35), dec!(0.329), dec!(0.05), false, dec!(0.5)), LoneLegDecision::Stop);
    }
}

#[cfg(test)]
mod dwell_tests {
    //! The invariant that the dwell wait does not reset itself is structural:
    //! `evaluate_entry` reports the wait through `report`, and only `idle`
    //! calls `time_decay_dwell_reset`. Keep it that way; it has no unit test.
    use super::{dwell_satisfied, time_decay_dwell_clear_since, time_decay_dwell_key, time_decay_dwell_reset, DWELL_GAP_SECS};
    use chrono::{Duration, Utc};

    /// Production 2026-12-06 00:43 ET: gates tripping for three minutes, one
    /// clear tick at 00:43:50 placed the pair, the leg filled at 00:43:55 and
    /// was stopped at 00:43:56. Under a 20 s dwell that tick waits; the pair
    /// goes out only once the gates have held for the whole dwell; 0 is off.
    #[test]
    fn one_clear_tick_waits_out_the_dwell_and_zero_is_off() {
        let since = Utc::now();
        assert!(!dwell_satisfied(since, since, 20), "the first clear tick places nothing");
        assert!(!dwell_satisfied(since, since + Duration::seconds(19), 20));
        assert!(dwell_satisfied(since, since + Duration::seconds(20), 20), "the dwell is inclusive");
        assert!(dwell_satisfied(since, since, 0), "0 is off: the first clear tick places the pair");
        assert!(dwell_satisfied(since, since, -5));
    }

    /// The registry remembers when the clear run began, a gate failure
    /// restarts it, and squadrons and markets do not share a run.
    #[test]
    fn a_gate_failure_restarts_the_run_and_runs_are_per_squadron_and_market() {
        let now = Utc::now();
        let a = time_decay_dwell_key("e119-sq-a", "KXBTCD-E119-A#yes");
        let b = time_decay_dwell_key("e119-sq-b", "KXBTCD-E119-A#yes");
        let c = time_decay_dwell_key("e119-sq-a", "KXBTCD-E119-C#yes");
        assert_eq!(time_decay_dwell_clear_since(&a, now), now, "the first clear tick starts the run");
        let later = now + Duration::seconds(3);
        assert_eq!(time_decay_dwell_clear_since(&a, later), now, "a later clear tick keeps the start");
        assert_eq!(time_decay_dwell_clear_since(&b, later), later, "another squadron on the same market has its own run");
        assert_eq!(time_decay_dwell_clear_since(&c, later), later, "another market on the same squadron has its own run");
        assert_eq!(time_decay_dwell_reset(&a), Some(now), "the reset reports the broken run's start");
        let again = now + Duration::seconds(5);
        assert_eq!(time_decay_dwell_clear_since(&a, again), again, "a gate failure restarted the run");
        assert_eq!(time_decay_dwell_clear_since(&b, again), later, "the reset touched one key");
        assert_eq!(time_decay_dwell_reset(&a), Some(again));
        assert_eq!(time_decay_dwell_reset(&a), None, "nothing to break");
        time_decay_dwell_reset(&b); time_decay_dwell_reset(&c);
    }

    /// Clear ticks that stop arriving are not a run: a gap longer than
    /// `DWELL_GAP_SECS` (a skipped tick, a paused loop) restarts the count, so
    /// the first clear tick after the gap does not place the pair on its own.
    #[test]
    fn a_gap_in_evaluations_restarts_the_run() {
        let now = Utc::now();
        let k = time_decay_dwell_key("e119-sq-gap", "KXBTCD-E119-G#yes");
        assert_eq!(time_decay_dwell_clear_since(&k, now), now);
        let t1 = now + Duration::seconds(DWELL_GAP_SECS);
        assert_eq!(time_decay_dwell_clear_since(&k, t1), now, "a gap exactly at the limit continues the run");
        let t2 = t1 + Duration::seconds(DWELL_GAP_SECS + 1);
        assert_eq!(time_decay_dwell_clear_since(&k, t2), t2, "a longer gap restarts it");
        let t3 = t2 + Duration::seconds(1);
        assert_eq!(time_decay_dwell_clear_since(&k, t3), t2, "and the new run continues from the restart");
        time_decay_dwell_reset(&k);
    }

    /// A run older than the prune horizon is dropped and simply restarts.
    #[test]
    fn a_stale_run_is_pruned() {
        let old = Utc::now() - Duration::hours(4);
        let k = time_decay_dwell_key("e119-sq-prune", "KXBTCD-E119-P#yes");
        assert_eq!(time_decay_dwell_clear_since(&k, old), old);
        let now = Utc::now();
        assert_eq!(time_decay_dwell_clear_since(&k, now), now, "a four-hour-old run is pruned, not continued");
        time_decay_dwell_reset(&k);
    }
}

#[cfg(test)]
mod stop_lock_tests {
    use super::{arm_time_decay_stop_lock, time_decay_stop_locked};
    use chrono::{Duration, Utc};

    /// The registry is process-global and a read prunes every expired key with
    /// the caller's `now`, so two tests passing future instants would prune
    /// each other's locks: they run one at a time.
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Production 2026-12-04 13:30-13:35 ET: a lone leg stopped on the ETH 2pm
    /// market and the viper re-bid the same book twice more inside the window.
    /// Once a stop is armed, that market is locked until its close; another
    /// market is not; the lock lifts at the close and is pruned.
    #[test]
    fn a_stopped_market_takes_no_new_pair_until_its_close() {
        let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let now = Utc::now();
        let close = now + Duration::minutes(25);
        assert!(!time_decay_stop_locked("KXETHD-TEST-A#yes", now));
        arm_time_decay_stop_lock("KXETHD-TEST-A#yes", close);
        assert!(time_decay_stop_locked("KXETHD-TEST-A#yes", now));
        assert!(time_decay_stop_locked("KXETHD-TEST-A#yes", close - Duration::seconds(1)));
        assert!(!time_decay_stop_locked("KXETHD-TEST-B#yes", now), "another market is not locked");
        assert!(!time_decay_stop_locked("KXETHD-TEST-A#yes", close), "the lock lifts at the close");
        assert!(!time_decay_stop_locked("KXETHD-TEST-A#yes", now), "an expired lock is pruned, not revived");
    }

    /// The stop signal re-fires every tick while a killed FAK retries; re-arming
    /// with an earlier instant must not shorten the lock already held.
    #[test]
    fn re_arming_never_shortens_a_lock() {
        let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let now = Utc::now();
        arm_time_decay_stop_lock("KXETHD-TEST-C#yes", now + Duration::minutes(20));
        arm_time_decay_stop_lock("KXETHD-TEST-C#yes", now + Duration::minutes(5));
        assert!(time_decay_stop_locked("KXETHD-TEST-C#yes", now + Duration::minutes(10)));
        arm_time_decay_stop_lock("KXETHD-TEST-C#yes", now + Duration::minutes(30));
        assert!(time_decay_stop_locked("KXETHD-TEST-C#yes", now + Duration::minutes(25)), "a later close extends it");
    }
}

#[cfg(test)]
mod book_settled_tests {
    use super::book_settled;
    use rust_decimal_macros::dec;

    const CAP: rust_decimal::Decimal = dec!(0.05);

    /// The 2026-10-17 00:44:59 ET tick: both bids inside the band, 14 cents of
    /// "theta" because the two legs were read mid flip. The gate that was missing.
    #[test]
    fn the_production_tick_is_a_book_in_transition() {
        assert_eq!(
            book_settled(dec!(0.42), dec!(0.44), dec!(0.43), dec!(0.58), CAP),
            Err("book in transition (implied theta above cap)"),
        );
    }

    /// A balanced hourly book one cent wide on each leg is the trade the header
    /// describes: one cent of theta, both legs quoted.
    #[test]
    fn a_settled_balanced_book_passes() {
        assert_eq!(book_settled(dec!(0.49), dec!(0.50), dec!(0.50), dec!(0.51), CAP), Ok(()));
    }

    /// Theta exactly at the cap is believed; one tick more is not.
    #[test]
    fn the_cap_is_inclusive() {
        assert_eq!(book_settled(dec!(0.47), dec!(0.48), dec!(0.48), dec!(0.49), CAP), Ok(()));
        assert!(book_settled(dec!(0.47), dec!(0.47), dec!(0.48), dec!(0.48), CAP).is_err());
    }

    /// Bids that sum sensibly can still hide a torn leg: a YES ask ten cents
    /// above its bid is not a resting two-sided quote.
    #[test]
    fn a_wide_leg_spread_is_rejected_even_when_the_bid_sum_looks_fine() {
        assert_eq!(
            book_settled(dec!(0.48), dec!(0.49), dec!(0.58), dec!(0.50), CAP),
            Err("book in transition (leg spread above cap)"),
        );
    }

    /// No ask on record is "not quoted", not a zero-width spread and not an
    /// infinite one; only the bid sum is judged.
    #[test]
    fn a_missing_ask_is_not_spread_checked() {
        assert_eq!(book_settled(dec!(0.49), dec!(0.50), dec!(0), dec!(0), CAP), Ok(()));
    }
}
