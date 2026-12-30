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

//! Venue-neutral execution contract.
//!
//! This module is the single call surface every venue implements. It contains
//! **no** venue-specific types — no signers, nonces, EIP-712 domains, `U256`
//! token IDs, or HMAC state. Each concrete venue (`intl`, `us`, future `kalshi`)
//! holds its own security/identity machinery privately and maps it onto these
//! neutral types at its boundary.
//!
//! See `docs/VENUE_ABSTRACTION.md` (decisions D3–D5) for the rationale.

use anyhow::Result;
use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

// ─── Venue-neutral identifier (D5) ──────────────────────────────────────────

/// Venue-neutral market identifier.
///
/// Intl encodes an on-chain ERC-1155 token ID as its decimal-`U256` string;
/// US uses a custodial UUID/slug. A newtype string erases venue identity so the
/// rest of DRADIS never learns whether the underlying scheme is on-chain or web2.
/// `U256` knowledge stays private to `venues::intl`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MarketId(String);

impl MarketId {
    /// Wrap a venue-native identifier string.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Borrow the raw identifier string (decimal-`U256` for intl, UUID/slug for US).
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for MarketId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<String> for MarketId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

/// Venue-neutral order handle returned by a venue and used to cancel.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OrderId(pub String);

impl std::fmt::Display for OrderId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

// ─── Neutral order primitives ───────────────────────────────────────────────

/// Order direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Side {
    Buy,
    Sell,
}

/// Time-in-force / resting semantics, venue-neutral.
///
/// `Gtc`/`Gtd` rest on the book (batchable); `Fak`/`Fok` are immediate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeInForce {
    /// Good-til-cancelled (resting maker).
    Gtc,
    /// Good-til-date (resting maker with expiry).
    Gtd,
    /// Fill-and-kill (immediate, partial allowed).
    Fak,
    /// Fill-or-kill (immediate, all-or-nothing).
    Fok,
}

/// A venue-neutral order request.
///
/// Carries only what every venue can act on. Venue-specific concerns
/// (verifying contract, signature type, neg-risk exchange routing) are derived
/// internally by each venue from `market`/`is_neg_risk` — never surfaced here.
#[derive(Clone, Debug)]
pub struct OrderIntent {
    pub market: MarketId,
    pub side: Side,
    pub quantity: Decimal,
    pub price: Decimal,
    pub tif: TimeInForce,
    /// Reject (rather than cross) if the order would take liquidity.
    pub post_only: bool,
    /// Expiry horizon in seconds for `Gtd`; `0` for non-expiring orders.
    pub expiration_secs: u64,
    /// Whether the market uses negative-risk pricing (intl exchange routing hint).
    pub is_neg_risk: bool,
    /// Fee rate in basis points (echoed for venues that require it).
    pub fee_bps: u16,
}

/// The outcome of a placed order.
#[derive(Clone, Debug)]
pub struct Fill {
    pub order_id: OrderId,
    pub market: MarketId,
    /// Quantity acknowledged by the venue.
    pub filled: Decimal,
    /// Price at which the order was placed/filled.
    pub price: Decimal,
    /// Total fee charged for this fill, in dollars (not per contract).
    ///
    /// `Decimal::ZERO` when the venue does not report one. Kalshi's quadratic
    /// taker fee is material — ~7% of notional per round trip on a mid-priced
    /// contract — so it has to reach recorded P&L rather than being absorbed
    /// silently into the collateral balance.
    pub fee: Decimal,
}

/// A venue-neutral open position snapshot.
#[derive(Clone, Debug)]
pub struct Position {
    pub market: MarketId,
    pub shares: Decimal,
    pub avg_price: Decimal,
}

/// What a venue says about a market whose position has left the account.
///
/// Every venue's settlement sweep answers the same question — "did this leg
/// settle, and at what final value?" — from its own authority: Polymarket
/// International asks Gamma for resolved outcome prices, Kalshi asks the
/// exchange's market `result`, Polymarket US asks the gateway's market status.
/// Three states, and collapsing any two of them misbooks real money:
///
///   * Resolved  + NotClosed collapsed → an off-strategy SALE booked at $1.00
///     or $0.00 instead of its actual sale price, and the row then deleted so
///     nothing can correct it.
///   * Resolved  + Unknown collapsed → a guess booked as a settlement.
///   * NotClosed + Unknown collapsed → an ordinary sale deferred forever, or a
///     transient outage treated as proof the market is still open.
#[derive(Debug, Clone, PartialEq)]
pub enum TokenResolution {
    /// The market resolved and the price is FINAL: $1.00 or $0.00.
    Resolved(Decimal),
    /// The market is verifiably still open. A position cannot have settled,
    /// because settlement only exists after resolution — so it left the account
    /// by a trade, and belongs on the mark-priced reconciliation path, not the
    /// settlement one.
    NotClosed,
    /// No answer: unreachable, unparseable, or closed but not yet carrying a
    /// final price. Never assume anything from this — defer and ask again.
    Unknown,
}

// ─── Settlement probe backoff (every venue's settlement sweeps) ─────────────

/// Base retry delay after a token's first [`TokenResolution::Unknown`] answer.
///
/// Equal to the dashboard sweep cadence on both venues that use this gate, so
/// the FIRST retry is not delayed at all relative to the old behavior — a
/// market that determines within a sweep or two of closing (the normal Kalshi
/// crypto-hourly case) is still booked within a minute of resolution.
const PROBE_BASE_DELAY_SECS: u64 = 30;

/// Ceiling on the per-token retry delay, however many misses accumulate.
///
/// Reached after five consecutive `Unknown`s (~13 minutes of no answer), which
/// on a 15-minute Kalshi market means determination is genuinely delayed —
/// exchange review, a voided market — not merely in flight. Ten minutes keeps
/// a stuck row at ~144 venue calls/day instead of 2,880, while still booking
/// an eventually-resolved market within ten minutes of the answer appearing.
/// The 24h [`crate::helpers::db::SETTLEMENT_DEFER_MAX_SECS`] age bound is
/// stretched by at most this much, which it can absorb.
const PROBE_MAX_DELAY_SECS: u64 = 600;

struct ProbeState {
    /// Earliest instant at which the venue may be asked about this token again.
    next_probe: std::time::Instant,
    /// Consecutive `Unknown` answers so far; drives the exponential delay.
    misses: u32,
    /// Last time any sweep consulted this entry — the prune clock.
    last_touch: std::time::Instant,
}

/// Per-token rate limiter for settlement lookups that keep answering
/// [`TokenResolution::Unknown`].
///
/// Why this exists: `sync_dashboard` on Kalshi and Polymarket US runs every 30
/// seconds AND after every entry and every dispatched fill, and each run makes
/// one live venue API call per stale confirmed row. A row the venue cannot
/// answer for — a Kalshi market closed but not yet determined, a voided
/// market, a transient REST failure — therefore burned ~2,880 calls over its
/// 24h defer window, multiplied by the stale-row population (Kalshi runs seven
/// squadrons against one shard, each sweeping the same pool-wide row set) and
/// by the fill-driven extra sweeps. All of that sits in the trading loop, so a
/// slow venue turned settlement lookups into tick delay. The same per-row loop
/// was fine on the intl chain-sync path because that sweep runs every 300s in
/// a background task; the cost model does not carry to a 30s in-loop tick.
///
/// Mechanism: exponential per-token backoff on consecutive `Unknown` answers
/// (30s, 60s, 120s, … capped at [`PROBE_MAX_DELAY_SECS`]). A token inside its
/// backoff window is DEFERRED without a venue call — exactly the treatment a
/// fresh `Unknown` gets, so nothing is booked or deleted on a skipped probe. A
/// decisive answer (`Resolved`/`NotClosed`) clears the entry, and a token
/// never seen before probes immediately, so the first lookup after a position
/// vanishes — the one that books the normal settlement — is never delayed.
///
/// Deliberately in-memory and NOT the correctness bound: this state dies on
/// restart, which only means one immediate re-probe per deferred token and a
/// rebuilt backoff — more calls, never a missed settlement. The durable bound
/// remains the row-age check against `SETTLEMENT_DEFER_MAX_SECS` in the
/// sweeps, precisely because attempt counters that die on restart were
/// rejected as a bound when the age check was designed.
///
/// Process-wide by design: the seven Kalshi squadrons share one SQLite shard,
/// so each sweeps the same stale rows. A shared gate means the first squadron
/// to probe a token backs the other six off too.
pub struct SettlementProbeGate {
    inner: std::sync::Mutex<std::collections::HashMap<String, ProbeState>>,
}

impl Default for SettlementProbeGate {
    fn default() -> Self {
        Self::new()
    }
}

impl SettlementProbeGate {
    pub fn new() -> Self {
        Self { inner: std::sync::Mutex::new(std::collections::HashMap::new()) }
    }

    /// May the venue be asked about `token` right now?
    ///
    /// `true` for a token with no recorded miss (first sight probes
    /// immediately) or whose backoff has expired. `false` means: treat the
    /// token exactly as a fresh `Unknown` — defer it, book nothing, delete
    /// nothing — and ask again on a later sweep.
    pub fn should_probe(&self, token: &str) -> bool {
        self.should_probe_at(token, std::time::Instant::now())
    }

    fn should_probe_at(&self, token: &str, now: std::time::Instant) -> bool {
        let mut map = self.inner.lock().unwrap();
        match map.get_mut(token) {
            Some(st) if now < st.next_probe => {
                st.last_touch = now;
                false
            }
            // Expired or absent — probe. The entry (and its miss count) is kept
            // so a chronically unanswerable token continues its long delays
            // instead of restarting from 30s on every successful skip cycle.
            _ => true,
        }
    }

    /// The venue answered `Unknown` for `token`: extend its backoff.
    pub fn record_unknown(&self, token: &str) {
        self.record_unknown_at(token, std::time::Instant::now());
    }

    fn record_unknown_at(&self, token: &str, now: std::time::Instant) {
        let mut map = self.inner.lock().unwrap();
        // Opportunistic prune, piggybacked here because misses are the only
        // path that grows the map. Entries can outlive their row — the row
        // ages out at SETTLEMENT_DEFER_MAX_SECS and is reconciled away, or the
        // token goes live again — so anything untouched for the full defer
        // bound is dead weight. The map is tiny (bounded by the deferred-row
        // population) so a linear scan costs nothing.
        let idle_bound =
            std::time::Duration::from_secs(crate::helpers::db::SETTLEMENT_DEFER_MAX_SECS as u64);
        map.retain(|_, st| now.duration_since(st.last_touch) < idle_bound);

        let st = map.entry(token.to_string()).or_insert(ProbeState {
            next_probe: now,
            misses: 0,
            last_touch: now,
        });
        st.misses = st.misses.saturating_add(1);
        // 30s · 2^(misses−1), capped. checked_shl saturates a huge shift to the
        // cap rather than wrapping to a tiny delay.
        let delay = PROBE_BASE_DELAY_SECS
            .checked_shl(st.misses - 1)
            .unwrap_or(u64::MAX)
            .min(PROBE_MAX_DELAY_SECS);
        st.next_probe = now + std::time::Duration::from_secs(delay);
        st.last_touch = now;
    }

    /// The venue gave a decisive answer (`Resolved`/`NotClosed`) for `token`,
    /// or the token is live at the venue again: forget its backoff, so a later
    /// stale spell starts from an immediate probe.
    pub fn record_decisive(&self, token: &str) {
        self.inner.lock().unwrap().remove(token);
    }
}

#[cfg(test)]
mod probe_gate_tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn a_token_never_probed_before_is_probed_immediately() {
        let gate = SettlementProbeGate::new();
        assert!(gate.should_probe_at("tok", Instant::now()));
    }

    #[test]
    fn an_unknown_answer_blocks_reprobing_until_the_backoff_expires() {
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        gate.record_unknown_at("tok", t0);
        assert!(!gate.should_probe_at("tok", t0 + Duration::from_secs(1)));
        assert!(!gate.should_probe_at("tok", t0 + Duration::from_secs(PROBE_BASE_DELAY_SECS - 1)));
        assert!(gate.should_probe_at("tok", t0 + Duration::from_secs(PROBE_BASE_DELAY_SECS)));
    }

    #[test]
    fn consecutive_unknowns_double_the_backoff_up_to_the_cap() {
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        // Miss n leaves a delay of 30·2^(n−1)s, saturating at the cap.
        let mut now = t0;
        let mut expected = PROBE_BASE_DELAY_SECS;
        for _ in 0..8 {
            gate.record_unknown_at("tok", now);
            assert!(!gate.should_probe_at("tok", now + Duration::from_secs(expected - 1)));
            assert!(gate.should_probe_at("tok", now + Duration::from_secs(expected)));
            now += Duration::from_secs(expected);
            expected = (expected * 2).min(PROBE_MAX_DELAY_SECS);
        }
        // Well past saturation the delay must still be exactly the cap.
        gate.record_unknown_at("tok", now);
        assert!(!gate.should_probe_at("tok", now + Duration::from_secs(PROBE_MAX_DELAY_SECS - 1)));
        assert!(gate.should_probe_at("tok", now + Duration::from_secs(PROBE_MAX_DELAY_SECS)));
    }

    #[test]
    fn a_huge_miss_count_saturates_instead_of_wrapping_to_a_tiny_delay() {
        // 30 << 63 would overflow; the shift must saturate to the cap, because a
        // wrapped delay of ~0s would silently restore the very polling storm
        // this gate exists to prevent.
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        {
            let mut map = gate.inner.lock().unwrap();
            map.insert("tok".into(), ProbeState { next_probe: t0, misses: u32::MAX - 1, last_touch: t0 });
        }
        gate.record_unknown_at("tok", t0);
        assert!(!gate.should_probe_at("tok", t0 + Duration::from_secs(PROBE_MAX_DELAY_SECS - 1)));
        assert!(gate.should_probe_at("tok", t0 + Duration::from_secs(PROBE_MAX_DELAY_SECS)));
    }

    #[test]
    fn a_decisive_answer_clears_the_backoff_entirely() {
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        gate.record_unknown_at("tok", t0);
        gate.record_unknown_at("tok", t0);
        gate.record_decisive("tok");
        // Immediately probeable again, and the miss count restarted: one new
        // miss yields the BASE delay, not a continuation of the doubling.
        assert!(gate.should_probe_at("tok", t0));
        gate.record_unknown_at("tok", t0);
        assert!(gate.should_probe_at("tok", t0 + Duration::from_secs(PROBE_BASE_DELAY_SECS)));
    }

    #[test]
    fn entries_idle_past_the_defer_bound_are_pruned() {
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        gate.record_unknown_at("stale-row-token", t0);
        // A different token missing a day later triggers the piggybacked prune.
        let later = t0 + Duration::from_secs(
            crate::helpers::db::SETTLEMENT_DEFER_MAX_SECS as u64 + 1,
        );
        gate.record_unknown_at("other", later);
        assert!(!gate.inner.lock().unwrap().contains_key("stale-row-token"));
        assert!(gate.inner.lock().unwrap().contains_key("other"));
    }

    #[test]
    fn one_tokens_backoff_never_delays_a_different_token() {
        let gate = SettlementProbeGate::new();
        let t0 = Instant::now();
        gate.record_unknown_at("stuck", t0);
        assert!(gate.should_probe_at("fresh", t0));
    }
}

// ─── Order-lifecycle primitives (Option C foundation) ───────────────────────


/// One pool of spendable collateral; see [`Execution::collateral_pools`].
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct CollateralPool {
    /// Venue-stable identifier (`"wallet"`, or a Kalshi shard index as text).
    pub id: String,
    /// Operator-facing name, e.g. `"crypto and commodities (shard 2)"`.
    pub label: String,
    pub balance: Decimal,
}

/// One line of a rebalancing target: the share of sweepable collateral a pool
/// should hold. See [`Execution::collateral_allocation`].
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AllocationTarget {
    pub pool_id: String,
    pub percent: u8,
}

/// A venue-neutral snapshot of a resting/working order, as reported by the venue.
///
/// This is the input the shared `OrderLifecycle` manager consumes (alongside
/// [`Position`]) to confirm fills, cancel stale legs, and re-hedge/flatten naked
/// legs — uniformly across venues. Intl sources it from the CLOB user feed /
/// open-orders query; US from its private order stream (`/v1/ws/private`). The manager never learns
/// which scheme produced it.
/// What a venue states about one of this engine's own orders when asked by id.
/// Every field is what the venue SAID; nothing here is derived.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderState {
    /// Contracts traded so far, when the venue states a count.
    pub filled: Option<Decimal>,
    /// Whether the order still works on the book: `Some(false)` once executed,
    /// cancelled or expired, `None` when the venue's status is not understood.
    pub resting: Option<bool>,
}

#[derive(Clone, Debug)]
pub struct OpenOrder {
    pub order_id: OrderId,
    pub market: MarketId,
    pub side: Side,
    pub price: Decimal,
    /// Quantity originally requested when the order was placed.
    pub original_qty: Decimal,
    /// Quantity filled so far (cumulative). `original_qty - filled_qty` still rests.
    pub filled_qty: Decimal,
    pub tif: TimeInForce,
    /// The hedge-partner market for a paired arb leg, when the venue/tracker knows it.
    pub pair_market: Option<MarketId>,
    /// The client id the venue echoes, empty when it was placed without one.
    /// `None` on a venue that has no client ids.
    pub client_ref: Option<String>,
    /// When the venue says it was created.
    pub created_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Was it placed with this engine's API key? `None` when the venue does not say.
    pub own_key: Option<bool>,
}

impl OpenOrder {
    /// Quantity still resting on the book (never negative).
    pub fn remaining_qty(&self) -> Decimal {
        (self.original_qty - self.filled_qty).max(Decimal::ZERO)
    }

    /// Whether this order rests on the book (maker) rather than being immediate.
    pub fn is_resting(&self) -> bool {
        matches!(self.tif, TimeInForce::Gtc | TimeInForce::Gtd)
    }
}

/// A venue-neutral fill notification pushed by a venue's event feed.
///
/// Lets the shared lifecycle react to fills **event-precisely** instead of at
/// positions-poll granularity. Sourced from intl's chain/user WS or US's
/// `/v1/ws/private`. Venues without an event feed return `None` from
/// [`Execution::subscribe_fills`] and the lifecycle falls back to polling.
#[derive(Clone, Debug)]
pub struct FillEvent {
    pub order_id: OrderId,
    pub market: MarketId,
    pub side: Side,
    /// Cumulative quantity filled for this order at the time of the event.
    pub filled: Decimal,
    pub price: Decimal,
    /// `true` once the order is fully filled or otherwise closed by the venue.
    pub complete: bool,
}

/// The error [`Execution::place_atomic`] returns when, on a venue that places
/// the two legs one after the other, the first leg traded and the second was
/// refused. `first` is what the first leg filled, as the venue states it after
/// its cancel. The caller guards that leg paired to the missing one, so the
/// lifecycle's naked-leg pass re-hedges or flattens it; any other error from
/// `place_atomic` means neither leg holds anything.
#[derive(Debug, Clone)]
pub struct FirstLegOnly {
    pub first: Fill,
    pub second_error: String,
    /// The first leg's cancel failed or its fill could not be read, so the
    /// order may still be working and `first.filled` is only a lower bound.
    /// The caller tracks it as a working quote at the size placed, and the
    /// lifecycle sizes it by order id as the venue reports it.
    pub may_still_work: bool,
    /// [B183] The second leg's answer was lost, so it may stand after all. The
    /// caller holds it, and the repair asks the venue before it buys the leg
    /// again or sells the first.
    pub second_unknown: Option<crate::venues::unknown::UnknownOutcome>,
}

impl std::fmt::Display for FirstLegOnly {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "second leg refused ({}) after first leg {} traded {} on {}",
            self.second_error, self.first.order_id.0, self.first.filled, self.first.market)
    }
}

impl std::error::Error for FirstLegOnly {}

/// Receiver half of a venue's fan-out fill-event feed.
///
/// A `broadcast` channel so multiple lifecycle consumers can observe the same
/// stream; the venue owns the `Sender` and pumps it from its internal WS task.
pub type FillStream = tokio::sync::broadcast::Receiver<FillEvent>;

// ─── The contract (D4: no signer/nonce/EIP-712 in any signature) ────────────

/// Compile-time execution contract every venue implements.
///
/// Selected at build time via `ActiveVenue` (static dispatch, no `dyn`), so the
/// unused venue's dependencies are stripped from the binary.
#[async_trait]
pub trait Execution: Send + Sync {
    /// Place a single order, returning its fill acknowledgement.
    async fn place_order(&self, intent: OrderIntent) -> Result<Fill>;

    /// Place two legs in a single round-trip (network-atomic, not engine-atomic).
    /// A venue that places them one after the other cancels the first when the
    /// second is refused, and returns [`FirstLegOnly`] if it had already traded.
    async fn place_atomic(&self, legs: [OrderIntent; 2]) -> Result<[Fill; 2]>;

    /// [B183] What became of an order whose answer was lost. `reference` and
    /// `sent_at` are what the failed `place_order` returned in its
    /// [`UnknownOutcome`](crate::venues::unknown::UnknownOutcome). A venue that
    /// cannot look an order up says `NotYet`, and the account decides.
    async fn find_lost_order(&self, _intent: &OrderIntent, _reference: &str, _sent_at: chrono::DateTime<chrono::Utc>) -> Result<crate::venues::unknown::Seen> {
        Ok(crate::venues::unknown::Seen::NotYet)
    }

    /// Cancel a resting order by id.
    async fn cancel(&self, id: OrderId) -> Result<()>;

    /// Available collateral (settlement currency) in venue units.
    async fn collateral(&self) -> Result<Decimal>;

    /// The venue's collateral, pool by pool.
    ///
    /// Most venues hold one wallet and report one pool. Kalshi runs several
    /// matching engines ("exchange shards") and keeps a separate balance on each;
    /// an order can only spend the balance of the shard its market lives on,
    /// and the API does not move money between them. The default reports the
    /// whole wallet as one pool, so callers can render every venue the same way.
    async fn collateral_pools(&self) -> Result<Vec<CollateralPool>> {
        Ok(vec![CollateralPool {
            id: "wallet".into(),
            label: "wallet".into(),
            balance: self.collateral().await?,
        }])
    }

    /// The pool an order on `market` would spend from, when the venue keeps
    /// more than one. `None` means the whole wallet applies (single-pool venues)
    /// or the venue did not say which pool the market belongs to.
    async fn collateral_pool_for(&self, _market: &MarketId) -> Result<Option<CollateralPool>> {
        Ok(None)
    }

    /// Move `amount` of collateral from one pool to another, an operator
    /// action from the Control Tower. `idempotency_key` is a UUID the venue may
    /// use to refuse a repeat, so a retried request cannot move the money
    /// twice. Returns the venue's transfer id. Single-pool venues have nothing
    /// to move between and say so.
    async fn move_collateral(&self, _from: &str, _to: &str, _amount: Decimal, _idempotency_key: &str) -> Result<String> {
        anyhow::bail!("this venue keeps one wallet; there are no pools to move collateral between")
    }

    /// The venue's standing target for how collateral is spread across pools,
    /// when the venue rebalances automatically. `Ok(None)` when the venue has
    /// no such feature; an empty list when it does but nothing is set.
    async fn collateral_allocation(&self) -> Result<Option<Vec<AllocationTarget>>> {
        Ok(None)
    }

    /// Replace the venue's rebalancing target. Percentages total 100; an empty
    /// list turns automatic rebalancing off.
    async fn set_collateral_allocation(&self, _targets: &[AllocationTarget]) -> Result<()> {
        anyhow::bail!("this venue keeps one wallet and does not rebalance between pools")
    }

    /// Currently held positions, as reported by the venue, without those in
    /// markets External Orders has [E148]: no viper or sweep may act on them.
    async fn positions(&self) -> Result<Vec<Position>>;

    /// Every holding of the account, the caller's included.
    async fn account_positions(&self) -> Result<Vec<Position>> { self.positions().await }

    /// [E130] What the account holds of one token now, read from the venue
    /// whether or not a loop watches its market, with no minimum applied.
    /// A live basket sizes its repair and confirms its fills by this.
    /// Defaults to [`account_positions`](Self::account_positions), which on
    /// Kalshi and Polymarket US is the whole account.
    async fn token_balance(&self, market: &MarketId) -> Result<Decimal> {
        Ok(self.account_positions().await?.iter().filter(|p| &p.market == market).map(|p| p.shares).sum())
    }

    /// Currently resting/working orders, as reported by the venue.
    ///
    /// Foundation for the shared `OrderLifecycle` (Option C). The default is an
    /// ERROR, not an empty list, and the distinction is load-bearing: "this venue
    /// holds no resting orders" and "this venue cannot tell you" are different
    /// answers, and only one of them is safe to act on.
    ///
    /// The default used to be `Ok(vec![])`. Every reconciliation caller unwraps to
    /// default and so degrades identically either way — but the startup order
    /// sweep reads the result as fact, and on Polymarket US (which has never
    /// implemented this) it logged "no leftover orders from a previous session"
    /// having checked nothing at all. A sweep that cannot see is worse than no
    /// sweep, because it reports success.
    async fn open_orders(&self) -> Result<Vec<OpenOrder>> {
        anyhow::bail!("this venue does not implement open_orders()")
    }

    /// [E147] Every resting order on the account, whoever placed it, for the
    /// startup sweep. [`Self::open_orders`] unless that covers less.
    async fn account_orders(&self) -> Result<Vec<OpenOrder>> {
        self.open_orders().await
    }

    /// What the venue says about ONE of this engine's own orders, by id, or
    /// `Ok(None)` when the venue does not report single orders. The lifecycle
    /// asks after a cancel (did part of the quote trade before the cancel
    /// landed? did the cancel land at all?) and when a tracked quote is no
    /// longer among the open orders (filled, expired, pulled by the venue, or
    /// just not on the page that was read?), because the leg's holdings cannot
    /// answer either: another viper or squadron may hold the same leg.
    /// Default: not reported [B74].
    async fn order_state(&self, _id: &OrderId) -> Result<Option<OrderState>> {
        Ok(None)
    }

    /// Subscribe to the venue's fill-event feed, if it has one.
    ///
    /// Returning `Some(stream)` lets the shared lifecycle confirm fills
    /// event-precisely; `None` (the default) signals no event feed, so the
    /// lifecycle falls back to polling [`open_orders`](Self::open_orders) /
    /// [`positions`](Self::positions).
    fn subscribe_fills(&self) -> Option<FillStream> {
        None
    }

    /// Best ask price currently resting on `market`'s book, if the venue can
    /// report it cheaply.
    ///
    /// Consulted by the shared lifecycle's naked-leg handler to decide whether
    /// an economical re-hedge (buy the missing partner leg) beats a forced
    /// flatten. The default `None` means "book unknown" — the lifecycle then
    /// falls straight through to the flatten path, so venues without a quote
    /// surface keep today's behavior.
    async fn best_ask(&self, _market: &MarketId) -> Result<Option<Decimal>> {
        Ok(None)
    }

    /// Best bid currently resting on `market`'s book, if the venue can report it
    /// cheaply. The sibling of [`Execution::best_ask`].
    ///
    /// Helm needs both ends to validate a posture before the operator commits:
    /// a stop is checked against the bid it would sell into, and an entry
    /// against the ask it would lift. `None` means "book unknown", which Helm
    /// treats as a refusal rather than a zero — a zero bid reads as a real price
    /// to anything pricing an exit.
    /// No default, deliberately: a venue that cannot answer this must say so in
    /// code rather than inherit a silent `None`. `market_facts` is the same.
    /// A source-scanning test used to guard this and was worthless — it passed on
    /// a comment, and it passed on Polymarket US while a Helm squadron could not
    /// be deployed there at all. The compiler is the right guard.
    ///
    /// `best_ask` keeps its default on purpose: see `quote_both`.
    async fn best_bid(&self, market: &MarketId) -> Result<Option<Decimal>>;

    /// Both ends of `market`'s book, for a validator rather than a trader.
    ///
    /// Distinct from `best_bid` + `best_ask` because `best_ask` is load-bearing
    /// elsewhere: `venues::lifecycle` gates a FAK BUY of a missing partner leg on
    /// it returning `Some`, so a venue that already re-hedges by another route
    /// must keep `best_ask`'s `None` default or arm a second one. Polymarket
    /// International is exactly that venue. A validator that only reads prices
    /// has no business being coupled to that decision, so it asks here.
    ///
    /// The default composes the two, which is correct for any venue where
    /// `best_ask` is safe to implement. Override it to fetch both in one round
    /// trip, or to supply an ask where the trait's `best_ask` deliberately does
    /// not.
    async fn quote_both(&self, market: &MarketId) -> Result<(Option<Decimal>, Option<Decimal>)> {
        let (bid, ask) = (self.best_bid(market).await?, self.best_ask(market).await?);
        Ok((bid, ask))
    }

    /// The YES and NO tokens of `market`, its question, and when it resolves.
    ///
    /// Venue-neutral because every venue identifies a market its own way — an
    /// on-chain condition id, a slug, a series ticker — and Helm must validate a
    /// posture against the close time without knowing which. `None` means the
    /// venue could not resolve it, which is a refusal: an intent whose market
    /// cannot be read is one whose posture cannot be checked.
    async fn market_facts(&self, market: &MarketId) -> Result<Option<MarketFacts>>;

    /// [`market_facts`](Self::market_facts) of the market `leg` is one side of.
    /// The default holds where a leg's id names its market.
    async fn leg_facts(&self, leg: &MarketId) -> Result<Option<MarketFacts>> {
        self.market_facts(leg).await
    }

    /// Whether `leg` trades on the venue's negative-risk exchange.
    ///
    /// An order-routing hint only Polymarket International has
    /// (`OrderIntent::is_neg_risk` picks the exchange a FAK is signed for);
    /// every other venue answers `false`. Here so an operator action that sells
    /// through `place_order` without knowing which venue it is talking to (the
    /// Trade Log's Close Now, [B73]) can fill the intent on any build.
    async fn neg_risk(&self, _leg: &MarketId) -> Result<bool> {
        Ok(false)
    }

    // ── Operator read surfaces ─────────────────────────────────────────────
    //
    // The Markets page shows a market the way the venue's own UI would. These
    // are read surfaces for a human and nothing in the trading lifecycle
    // consults them, so the `best_ask` warning above does not apply: a venue
    // that publishes none of this returns `Ok(None)`, which the page renders as
    // "not published by this venue", and a failed read is an `Err`, which is a
    // different fact (the venue publishes it and we could not get it).

    /// Resting depth for one leg, bids best-first and asks best-first.
    async fn order_book(&self, _leg: &MarketId) -> Result<Option<LegBook>> {
        Ok(None)
    }

    /// The last `limit` prints on the MARKET, both legs, newest first.
    async fn recent_prints(&self, _market: &MarketId, _limit: usize) -> Result<Option<Vec<TapePrint>>> {
        Ok(None)
    }

    /// One leg's price series since `since`, at the venue's finest public cadence.
    async fn price_history(
        &self,
        _leg: &MarketId,
        _since: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Vec<PricePoint>>> {
        Ok(None)
    }

    /// How one leg resolved, where the venue says. `Unknown` is the honest
    /// default and the page shows "awaiting resolution" for it.
    async fn resolution(&self, _leg: &MarketId) -> Result<TokenResolution> {
        Ok(TokenResolution::Unknown)
    }

    /// Permissions the venue's contracts need from the operator's own wallet.
    /// `None` where the venue holds the money itself.
    async fn approvals(&self) -> Result<Option<WalletApprovals>> {
        Ok(None)
    }

    /// `Err` where a buy of `leg` would be refused for want of one, so an
    /// order of several legs can ask for all of them before the first.
    fn may_buy(&self, _leg: &MarketId) -> Result<()> { Ok(()) }

    /// Grant the missing ones, on the operator's word. Answers once under way.
    async fn grant_approvals(&self) -> Result<()> {
        anyhow::bail!("this venue needs no wallet permissions")
    }

    /// Whether `leg`'s market is over, and what a share of it paid: any price
    /// from $0 to $1, since a tie or a canceled game settles in between. A
    /// venue that cannot be read is an error, never "over". Apart from
    /// [`resolution`](Self::resolution), whose readers take `Resolved` for a
    /// win or a loss.
    async fn payout(&self, _leg: &MarketId) -> Result<Payout> {
        anyhow::bail!("this venue does not state payouts")
    }
}

/// One resting level of a leg's book.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct BookLevel {
    pub price: Decimal,
    pub size: Decimal,
}

/// One leg's resting depth. Bids are sorted best (highest) first, asks best
/// (lowest) first, whatever order the venue sent them in.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct LegBook {
    pub bids: Vec<BookLevel>,
    pub asks: Vec<BookLevel>,
}

impl LegBook {
    /// Build from raw `(price, size)` pairs, sorting each side best-first and
    /// dropping empty or non-positive levels.
    pub fn from_levels(bids: Vec<(Decimal, Decimal)>, asks: Vec<(Decimal, Decimal)>) -> Self {
        let clean = |v: Vec<(Decimal, Decimal)>| -> Vec<BookLevel> {
            v.into_iter()
                .filter(|(p, q)| *p > Decimal::ZERO && *p < Decimal::ONE && *q > Decimal::ZERO)
                .map(|(price, size)| BookLevel { price, size })
                .collect()
        };
        let mut bids = clean(bids);
        let mut asks = clean(asks);
        bids.sort_by(|a, b| b.price.cmp(&a.price));
        asks.sort_by(|a, b| a.price.cmp(&b.price));
        Self { bids, asks }
    }

    /// The other leg's book seen through this one: a bid for YES at p is an
    /// ask for NO at 1 - p, and the reverse. Binary venues that publish one
    /// side's book (Polymarket US, Kalshi's yes/no levels) derive the other
    /// leg this way.
    pub fn mirrored(&self) -> Self {
        let flip = |v: &[BookLevel]| -> Vec<(Decimal, Decimal)> {
            v.iter().map(|l| (Decimal::ONE - l.price, l.size)).collect()
        };
        Self::from_levels(flip(&self.asks), flip(&self.bids))
    }
}

/// One print from the venue's public tape.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct TapePrint {
    pub at: chrono::DateTime<chrono::Utc>,
    /// The taker's side: `Buy` lifted an ask, `Sell` hit a bid.
    pub taker_side: Side,
    /// Which leg printed; the price is that leg's.
    pub leg_is_yes: bool,
    pub price: Decimal,
    pub size: Decimal,
}

/// One point of a leg's public price series.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PricePoint {
    pub at: chrono::DateTime<chrono::Utc>,
    pub price: Decimal,
}

/// One minute of an hourly market's public quote history: the YES bid and ask at
/// the minute's close, in dollars. The NO leg is the complement.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryQuote {
    pub t: i64,
    pub yes_bid: f64,
    pub yes_ask: f64,
}

/// One settled hourly market as a venue's public history tells it, in terms no
/// venue owns: GBoost plan B's training store is backfilled from these where the
/// venue publishes them (`crate::venues::fetch_hourly_history`).
#[derive(Clone, Debug, PartialEq)]
pub struct HourlyHistory {
    /// The venue's own name for the market, kept as the record's slug.
    pub ticker: String,
    pub yes_token: String,
    pub no_token: String,
    /// The strike, where the venue publishes one.
    pub strike: Option<f64>,
    /// `Some(true)` when YES won; `None` while unsettled.
    pub up_won: Option<bool>,
    /// Two-sided minutes only, sorted by time.
    pub quotes: Vec<HistoryQuote>,
}

/// What a venue's history says about one hour.
#[derive(Clone, Debug, PartialEq)]
pub enum HistoryFetch {
    Market(HourlyHistory),
    /// Closed, but the venue has not published a result yet; ask again later.
    NotResolved,
    /// The venue ran no hourly market that hour (or publishes none for this underlying).
    NoMarket,
}

/// [E109] Whether the venue is taking orders, from a venue that says so.
///
/// Kalshi publishes a trading-active flag and its closing hours (Thursday
/// 03:00 to 05:00 ET every week) and can pause trading at any time; while it
/// is paused, resting orders leave the public books and nothing new opens.
/// The Polymarket venues publish no such flag and read as always open.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VenueTrading {
    /// Orders are being accepted.
    pub active: bool,
    /// Why not, in the venue's terms, for the operator ("the exchange's
    /// scheduled closing hours"). Empty while active.
    pub detail: String,
    /// When trading is expected back (unix seconds), when the venue or its
    /// schedule says.
    pub resumes_at: Option<i64>,
}

impl VenueTrading {
    pub fn open() -> Self {
        VenueTrading { active: true, detail: String::new(), resumes_at: None }
    }
}

/// See [`Execution::approvals`].
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WalletApprovals {
    pub items: Vec<Approval>,
    /// A grant is under way.
    pub granting: bool,
    /// Why the last grant failed.
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Approval {
    pub what: String,
    /// `None` until it has been read.
    pub granted: Option<bool>,
}

/// See [`Execution::payout`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Payout {
    Open,
    /// Trading is over and the venue gives no final figure (yet).
    Over,
    /// What one share paid, final.
    Paid(Decimal),
}

/// A leg's payout from what the YES (long) leg pays; `None` for a figure that
/// is no share's price.
pub fn leg_payout(yes_pays: Decimal, is_yes: bool) -> Option<Decimal> {
    (yes_pays >= Decimal::ZERO && yes_pays <= Decimal::ONE).then(|| if is_yes { yes_pays } else { Decimal::ONE - yes_pays })
}

/// What a venue can say about one market, in terms no venue owns.
///
/// Deliberately the minimum Helm's posture validator needs rather than a general
/// market record: the two tokens it may hold, a name to show the operator, and
/// the close time a time limit has to sit inside.
#[derive(Clone, Debug)]
pub struct MarketFacts {
    /// The venue's own id for this market, echoed back.
    ///
    /// Carried so a caller can prove the facts describe the market it asked
    /// about. Squadron ids are deliberately timestamp-free and reused across
    /// redeploys (`squadron/mod.rs`), so anything that caches or passes these
    /// facts around must compare this against the market it meant, or a
    /// redeployed squadron silently validates against its predecessor's book.
    pub market_id: MarketId,
    /// The question as the venue words it, for the operator's own record.
    pub question: String,
    /// The venue's own resolution criteria, verbatim, or empty where it publishes
    /// none.
    ///
    /// A question is often not enough to form a conviction on: "Bitcoin Up or Down
    /// on October 3?" names no reference price, because the market compares two
    /// timestamps rather than quoting a strike. The criteria say which candle, on
    /// which exchange, at which two times — which is the difference between an
    /// informed conviction and a guess about what the question means.
    pub criteria: String,
    /// The two tokens, in the venue's own ordering.
    pub yes_token: MarketId,
    pub no_token: MarketId,
    /// What the venue calls each side, when "YES" and "NO" would mislead.
    ///
    /// On Kalshi a binary market really is a yes/no question. On Polymarket
    /// International many are, but others name two teams, or Up and Down. On Polymarket US the two legs of one book are `#long` and `#short`, which
    /// for a game market are the two TEAMS — so an operator told they are buying
    /// "NO" has been told something false. `None` means yes/no is accurate.
    pub leg_labels: Option<(String, String)>,
    /// When the market resolves, taken as the EARLIEST credible close the venue
    /// publishes.
    ///
    /// `None` where the venue does not publish one it can be held to, which
    /// forbids a hold-to-settlement posture rather than guessing a date. That is
    /// deliberate: a `Some` that is too late makes "the time limit sits inside
    /// the close" pass when it should fail, and the position is then held past a
    /// market that has already resolved.
    pub close_time: Option<chrono::DateTime<chrono::Utc>>,
    /// Whether the venue currently accepts orders on this market, where it says.
    ///
    /// `close_time` is the EARLIEST credible close, and on a sports market that
    /// is kick-off: Polymarket's `endDate` for "Will Arsenal FC win on
    /// 2026-10-10?" is the start of the match, and the book trades on through
    /// the game. A reader judging "live" from `close_time` alone therefore shows
    /// a match in play as closed. This is the venue's own answer
    /// (`acceptingOrders` and `closed` on Polymarket International, `status` on
    /// Kalshi, `active` and `closed` on Polymarket US); `None` where the venue
    /// publishes nothing, in which case `close_time` is all there is.
    pub accepting_orders: Option<bool>,
}

impl MarketFacts {
    /// What to call `leg`: the venue's own name for the side, else YES or NO.
    pub fn side_name(&self, leg: &MarketId) -> String {
        let yes = self.yes_token == *leg;
        let name = self.leg_labels.as_ref().filter(|(a, b)| a != b).map(|(a, b)| if yes { a } else { b }.trim());
        match name {
            Some(n) if !n.is_empty() && !n.eq_ignore_ascii_case("yes") && !n.eq_ignore_ascii_case("no") => n.to_string(),
            // A venue may list "No" first.
            Some(n) if !n.is_empty() => n.to_uppercase(),
            _ => if yes { "YES" } else { "NO" }.to_string(),
        }
    }
}


/// Read the session's starting collateral, retrying until the venue answers.
///
/// A wing that cannot read its balance cannot compute session P&L or its
/// drawdown limit, so treating a failed read as "starting from zero" is the one
/// answer that is certainly wrong. It was also the previous behavior
/// (`collateral().await.unwrap_or(Decimal::ZERO)`), and it poisons the whole
/// session rather than one tick: `session_pnl = total - starting` then reports
/// the entire balance as profit, for the lifetime of the process.
///
/// That is not hypothetical. Several engine restarts in quick succession trip
/// the Polymarket US rate limiter on this exact probe; every snapshot afterwards
/// recorded a $120 balance as $120 of session profit, which the portfolio chart
/// summed across three wings and the LLM advisor read as a winning session.
///
/// Retries with a fixed delay rather than failing: the venue being briefly
/// unreachable at startup is ordinary, and waiting is strictly better than
/// trading against a baseline known to be false. Returns `None` only if
/// cancelled, in which case the caller is shutting down anyway.
///
/// The baseline is a fact about the SESSION (the process), not about the
/// caller. On Kalshi and Polymarket US every squadron runs its own loop, and
/// that loop is re-entered for every market it rotates onto, so until 1.5.1
/// each squadron took a fresh reading here every market, usually every hour.
/// Two things followed. The session P&L each loop wrote to `pnl_snapshots`
/// restarted from zero at every rotation, and the three squadrons disagreed
/// with each other whenever one had rotated since the last settlement: on
/// 2026-10-22 two were writing +$1.45 and one 0.00 into the same table, the
/// dashboard header, the P&L chart and the LLM advisor read the newest row,
/// and the figure flipped between the two with every sync. The first reading
/// of the process is therefore remembered and every later caller gets it
/// back, which is what Polymarket International's `SessionState` has always
/// done. The session drawdown guard (`is_drawdown_limit_hit`) reads the same
/// baseline, so on these venues it now measures the whole process, as it
/// does on Polymarket International, instead of clearing at the next rotation.
///
/// The baseline is cash plus the cost of the positions already held, because
/// that is the `total` both dashboard syncs compare it against. A reading of
/// cash alone made the session start in profit by the cost of whatever was
/// open at the time (an Anchor hold through a deploy is the ordinary case),
/// and with one baseline per process that error would never have washed out.
/// Deposits and withdrawals during the session still move the figure; the
/// baseline cannot tell them from trading.
pub async fn starting_collateral<V: Execution + ?Sized>(
    venue: &V,
    cancel: &tokio_util::sync::CancellationToken,
    retry_secs: u64,
) -> Option<Decimal> {
    if let Some(c) = SESSION_STARTING_COLLATERAL.get() {
        return Some(*c);
    }
    let mut attempt: u32 = 0;
    loop {
        if cancel.is_cancelled() {
            return None;
        }
        let read = async {
            let cash = venue.collateral().await?;
            // The caller's holdings too [E148]: `total` counts them.
            let held = venue.account_positions().await?;
            Ok::<_, anyhow::Error>((cash, held))
        };
        match read.await {
            Ok((cash, held)) => {
                let baseline = cash + positions_at_cost(&held);
                if attempt > 0 {
                    tracing::info!("💰 Starting collateral resolved after {attempt} retries: ${baseline:.2}");
                }
                if !held.is_empty() {
                    tracing::info!(
                        "💰 Session baseline ${baseline:.2} = ${cash:.2} cash + {} position(s) at cost",
                        held.len()
                    );
                }
                return Some(session_baseline(&SESSION_STARTING_COLLATERAL, baseline));
            }
            Err(e) => {
                attempt += 1;
                // Warn once, then stay quiet — a venue outage should not fill
                // the log with one line per retry for as long as it lasts.
                if attempt == 1 {
                    tracing::warn!(
                        "💰 Starting collateral unavailable ({e}) — retrying every {retry_secs}s. \
                         Trading is held until the baseline is known; a wrong baseline would \
                         misreport session P&L and the drawdown limit for the whole session."
                    );
                }
                tokio::select! {
                    _ = cancel.cancelled() => return None,
                    _ = tokio::time::sleep(std::time::Duration::from_secs(retry_secs)) => {}
                }
            }
        }
    }
}

/// The available collateral a loop should carry after a balance read failed.
///
/// [B69] The last reading, when there is one. A failed read is "unknown", not
/// "zero": the Kalshi dashboard sync used to return zero on any failure, and
/// every viper that gates entries on `available_collateral` (Arbitrage,
/// FairValue, Basis, GBoost, Helm) then believed the account was empty until
/// the next successful sync, 30 seconds later. With three squadron loops
/// started in the same second and Kalshi allowing one `/portfolio/balance`
/// call per second, two of the three syncs failed every cycle, so on two
/// squadrons those vipers sat on a phantom empty account two thirds of the
/// time (production, 2026-10-22 and 2026-10-23). `None` is the first sync of
/// a loop, where the starting reading is the only figure there is.
/// How a sell that the venue filled in part is booked [B78].
///
/// `sold` is what left the account and is booked as the round trip, never more
/// than the guard held; `fee_sold` is the entry fee's share of it, so the
/// remainder keeps the rest of the fee for its own exit; `remaining` is what the
/// guard and its row keep (dust below half a cent is treated as gone). With no
/// guard to compare against, everything the venue reports filled is booked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitSplit {
    pub sold: Decimal,
    pub fee_sold: Decimal,
    pub remaining: Decimal,
}

/// Split a sell's booking between what filled and what is still held. `held`
/// is the guard's (shares, entry fee), `filled` what the venue reported sold.
pub fn split_partial_exit(held: Option<(Decimal, Decimal)>, filled: Decimal) -> ExitSplit {
    let filled = filled.max(Decimal::ZERO);
    let Some((shares, entry_fee)) = held else {
        return ExitSplit { sold: filled, fee_sold: Decimal::ZERO, remaining: Decimal::ZERO };
    };
    let shares = shares.max(Decimal::ZERO);
    let sold = filled.min(shares);
    let mut remaining = shares - sold;
    if remaining < Decimal::new(5, 3) { remaining = Decimal::ZERO; }
    let fee_sold = if shares > Decimal::ZERO && remaining > Decimal::ZERO {
        (entry_fee * sold / shares).round_dp(6)
    } else {
        entry_fee
    };
    ExitSplit { sold, fee_sold, remaining }
}

#[cfg(test)]
mod exit_split_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// [B78] A FAK sell the venue filled in part books what filled, with the
    /// entry fee's share of it, and leaves the rest held; a full fill books the
    /// whole guard and fee; a fill above the guard books only the guard; dust
    /// left behind is treated as sold; with no guard the fill is booked as is.
    #[test]
    fn a_partial_sell_books_what_filled_and_keeps_the_rest() {
        let s = split_partial_exit(Some((dec!(10), dec!(0.20))), dec!(4));
        assert_eq!(s, ExitSplit { sold: dec!(4), fee_sold: dec!(0.08), remaining: dec!(6) });
        let s = split_partial_exit(Some((dec!(10), dec!(0.20))), dec!(10));
        assert_eq!(s, ExitSplit { sold: dec!(10), fee_sold: dec!(0.20), remaining: Decimal::ZERO });
        let s = split_partial_exit(Some((dec!(10), dec!(0.20))), dec!(12));
        assert_eq!(s, ExitSplit { sold: dec!(10), fee_sold: dec!(0.20), remaining: Decimal::ZERO });
        let s = split_partial_exit(Some((dec!(10), dec!(0.20))), dec!(9.998));
        assert_eq!((s.sold, s.remaining, s.fee_sold), (dec!(9.998), Decimal::ZERO, dec!(0.20)));
        let s = split_partial_exit(None, dec!(3));
        assert_eq!(s, ExitSplit { sold: dec!(3), fee_sold: Decimal::ZERO, remaining: Decimal::ZERO });
        let s = split_partial_exit(Some((dec!(10), dec!(0.20))), dec!(-1));
        assert_eq!((s.sold, s.remaining), (Decimal::ZERO, dec!(10)));
    }
}

/// Why a venue loop is running its dashboard sync. [B130]
///
/// A sync right after a fill confirms the fill: the venue's positions list
/// already shows the new holding while its balance can lag the debit by a
/// second or more (Kalshi, 2026-11-28, twice), so cash plus holdings read
/// one stake too high. A P&L snapshot is a figure for the chart, the session
/// P&L and the LLM advisor, and a figure taken while the venue's own books
/// disagree is not one, so a post-fill sync records none; the next scheduled
/// sync does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DashboardSync {
    /// The loop's regular beat (and its first sync): records a P&L snapshot.
    Scheduled,
    /// Right after a fill, to confirm it: records no P&L snapshot.
    PostFill,
}

pub fn collateral_after_failed_read(last: Option<Decimal>, starting: Decimal) -> Decimal {
    last.unwrap_or(starting)
}

/// The session's starting collateral, set by the first `starting_collateral`
/// reading of the process. See that function for why there is exactly one.
static SESSION_STARTING_COLLATERAL: std::sync::OnceLock<Decimal> = std::sync::OnceLock::new();

/// Cost basis of the positions a venue reports: shares times average entry
/// price, which is how both dashboard syncs value a holding in their `total`.
fn positions_at_cost(held: &[Position]) -> Decimal {
    held.iter().map(|p| p.shares * p.avg_price).sum()
}

/// Settle `fresh` into `cell` and return the session baseline: the value
/// already there when another squadron got there first, `fresh` otherwise.
/// A function over the cell rather than the static so the rule is testable.
fn session_baseline(cell: &std::sync::OnceLock<Decimal>, fresh: Decimal) -> Decimal {
    let settled = *cell.get_or_init(|| fresh);
    if settled != fresh {
        tracing::info!(
            "💰 Starting collateral ${fresh:.2} read after the session baselined at ${settled:.2}: \
             keeping the session baseline so every squadron reports the same P&L"
        );
    }
    settled
}

#[cfg(test)]
mod session_baseline_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// The first squadron to read its balance sets the session baseline.
    #[test]
    fn the_first_reading_sets_the_baseline() {
        let cell = std::sync::OnceLock::new();
        assert_eq!(session_baseline(&cell, dec!(41.99)), dec!(41.99));
        assert_eq!(cell.get(), Some(&dec!(41.99)));
    }

    /// A position held through the restart is part of the account the session
    /// starts with; counting it at cost is what makes the first P&L reading
    /// 0.00 rather than the position's cost in profit.
    #[test]
    fn open_positions_count_toward_the_baseline_at_cost() {
        let held = vec![
            Position { market: MarketId::new("KXBTCD-26OCT2207-T82099.99#yes"), shares: dec!(5), avg_price: dec!(0.22) },
            Position { market: MarketId::new("KXBTCD-26OCT2207-T82099.99#no"), shares: dec!(0), avg_price: dec!(0.78) },
        ];
        assert_eq!(positions_at_cost(&held), dec!(1.10));
        assert_eq!(positions_at_cost(&[]), Decimal::ZERO);
    }

    /// A squadron that starts after a settlement has moved the balance gets
    /// the session's baseline back, not the balance it read, so its
    /// `total - starting` agrees with every other squadron's.
    #[test]
    fn a_later_squadron_inherits_the_session_baseline() {
        let cell = std::sync::OnceLock::new();
        assert_eq!(session_baseline(&cell, dec!(41.99)), dec!(41.99));
        assert_eq!(session_baseline(&cell, dec!(43.44)), dec!(41.99));
        assert_eq!(cell.get(), Some(&dec!(41.99)));
    }
}

#[cfg(test)]
mod leg_book_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// Venues send levels in their own order; the page relies on best-first.
    #[test]
    fn levels_are_sorted_best_first_and_junk_is_dropped() {
        let b = LegBook::from_levels(
            vec![(dec!(0.50), dec!(10)), (dec!(0.55), dec!(5)), (dec!(0), dec!(9)), (dec!(0.52), dec!(0))],
            vec![(dec!(0.60), dec!(1)), (dec!(0.57), dec!(2)), (dec!(1), dec!(3))],
        );
        assert_eq!(b.bids.iter().map(|l| l.price).collect::<Vec<_>>(), vec![dec!(0.55), dec!(0.50)]);
        assert_eq!(b.asks.iter().map(|l| l.price).collect::<Vec<_>>(), vec![dec!(0.57), dec!(0.60)]);
    }

    /// A YES bid at 0.55 is a NO ask at 0.45, and a YES ask at 0.57 a NO bid at 0.43.
    #[test]
    fn the_no_leg_book_is_the_yes_book_mirrored_through_one() {
        let yes = LegBook::from_levels(vec![(dec!(0.55), dec!(5)), (dec!(0.50), dec!(10))], vec![(dec!(0.57), dec!(2))]);
        let no = yes.mirrored();
        assert_eq!(no.bids, vec![BookLevel { price: dec!(0.43), size: dec!(2) }]);
        assert_eq!(no.asks, vec![BookLevel { price: dec!(0.45), size: dec!(5) }, BookLevel { price: dec!(0.50), size: dec!(10) }]);
        assert_eq!(no.mirrored(), yes, "mirroring twice is the identity");
    }
}

// ── Resolution hook ───────────────────────────────────────────────────────────
//
// A viper that simulates trades (GBoost's shadow lane) needs the venue's own
// settlement for a leg once its market has closed, and vipers never hold a venue
// handle: the orchestrator is venue-neutral by construction. Each venue's runner
// installs one resolver at startup and the viper asks through it. Until
// 2026-10-17 the shadow lane asked Polymarket's Gamma directly, keyed by a
// condition id that only that venue has, so on Kalshi every simulated trade sat
// unresolved and was written off unscored after a day.

/// The venue's answer for one leg: `market_ref` is the venue's market handle as
/// the viper recorded it (the condition id on Polymarket International, unused
/// elsewhere), `leg` the token.
pub type ResolverFuture = std::pin::Pin<Box<dyn std::future::Future<Output = TokenResolution> + Send>>;
pub type Resolver = std::sync::Arc<dyn Fn(String, MarketId) -> ResolverFuture + Send + Sync>;

static RESOLVER: std::sync::OnceLock<Resolver> = std::sync::OnceLock::new();

/// Install this build's resolver. The first installer wins; a later call is a
/// no-op, so a venue runner that restarts does not replace a working hook.
pub fn install_resolver(resolver: Resolver) {
    let _ = RESOLVER.set(resolver);
}

/// Ask the venue what `leg` settled at. `None` when no resolver is installed:
/// the caller treats that as "not resolved yet", which is the honest reading of
/// an unanswered question (B43), never as a price.
pub async fn resolve_leg(market_ref: &str, leg: &MarketId) -> Option<TokenResolution> {
    let r = RESOLVER.get()?.clone();
    Some(r(market_ref.to_string(), leg.clone()).await)
}

#[cfg(test)]
mod resolver_tests {
    use super::*;

    /// With no resolver installed the answer is `None`, not a price. (The
    /// registry is process-wide, so this test must not install one.)
    #[tokio::test]
    async fn no_resolver_means_no_answer() {
        // Another test in this process may have installed one; only assert the
        // shape of the answer when none has.
        if RESOLVER.get().is_none() {
            assert!(resolve_leg("cid", &MarketId::new("t")).await.is_none());
        }
    }
}

#[cfg(test)]
mod failed_collateral_read_tests {
    use super::collateral_after_failed_read;
    use rust_decimal_macros::dec;

    /// [B69] A failed balance read is unknown, not zero: the loop keeps the
    /// figure it had, and the starting reading on a first sync.
    #[test]
    fn a_failed_read_keeps_the_last_figure_and_never_zeroes_it() {
        assert_eq!(collateral_after_failed_read(Some(dec!(51.86)), dec!(52.86)), dec!(51.86));
        assert_eq!(collateral_after_failed_read(None, dec!(52.86)), dec!(52.86));
        assert_ne!(collateral_after_failed_read(Some(dec!(51.86)), dec!(52.86)), dec!(0));
    }
}


/// [E130] One rung of a strike ladder as a venue lists it: a market that pays
/// YES when the underlying settles above `strike` at the ladder's close.
/// `book_key` is how the venue's book feed names the YES side (the Kalshi
/// ticker, the Polymarket US slug, the Polymarket International YES token),
/// which is also the `book_clock` key.
#[derive(Debug, Clone, PartialEq)]
pub struct LadderListing {
    pub strike: Decimal,
    pub yes_token: MarketId,
    pub no_token: MarketId,
    pub book_key: String,
    /// The listing's own YES mid, when it quoted one; used to center the
    /// subscription when the oracle is not available.
    pub yes_mid: Option<f64>,
    pub volume: f64,
    /// [E130 baskets] What a position on this rung is settled and ordered by:
    /// the venue's `condition_id` convention (the Kalshi ticker, the
    /// Polymarket International condition id, empty on Polymarket US, which
    /// resolves by token), the market's name for the ledger, and whether it
    /// is a neg-risk market (Polymarket International order signing).
    pub condition_id: String,
    pub market_name: String,
    pub is_neg_risk: bool,
}

#[cfg(test)]
mod side_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_side_has_the_venues_name() {
        let f = |l: Option<(&str, &str)>| {
            let f = MarketFacts {
                market_id: MarketId::new("m"), question: String::new(), criteria: String::new(), yes_token: MarketId::new("a"), no_token: MarketId::new("b"),
                leg_labels: l.map(|(a, b)| (a.to_string(), b.to_string())), close_time: None, accepting_orders: None,
            };
            [f.side_name(&f.yes_token), f.side_name(&f.no_token)]
        };
        assert_eq!(f(None), ["YES", "NO"]);
        assert_eq!(f(Some(("Ravens", "Steelers"))), ["Ravens", "Steelers"]);
        assert_eq!(f(Some(("No", "Yes"))), ["NO", "YES"]);
        assert_eq!(f(Some(("Ravens", "Ravens"))), ["YES", "NO"], "one name for both tells nothing");
        assert_eq!(f(Some(("Ravens", " "))), ["Ravens", "NO"]);
    }

    #[test]
    fn a_payout_is_a_share_of_a_dollar() {
        assert_eq!((leg_payout(dec!(0.64), true), leg_payout(dec!(0.64), false)), (Some(dec!(0.64)), Some(dec!(0.36))));
        assert_eq!((leg_payout(dec!(73800), true), leg_payout(dec!(-1), true)), (None, None));
    }
}
