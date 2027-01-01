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

//! Control Tower config schema registry.
//!
//! Single source of truth describing every editable `DynamicConfig` field, so the
//! Control Tower can render the Basic panels **and** a dynamic "Advanced" modal from
//! one place — with no hand-maintained frontend field list to drift out of sync.
//!
//! Roadmap: "Schema-driven Advanced modal (Option B)". Served at
//! `GET /api/config/schema`. The frontend groups by `group`, shows `advanced=false`
//! fields in the Basic panel (as today) and `advanced=true` fields in the modal,
//! using `value_type` + `min`/`max`/`step` for input rendering and clamping.
//!
//! NOTE: `key` MUST match the serde field name in `DynamicConfig` (snake_case) —
//! that is exactly what `PATCH /api/squadrons/{id}/config` merges. Keep this registry
//! in lock-step with `helpers::dynamic_config::DynamicConfig`; a future improvement is
//! to derive it via a proc-macro so it can never drift.

use serde::Serialize;
use rust_decimal::prelude::ToPrimitive;

/// Which configuration row a field actually lives in.
///
/// DRADIS has two config scopes that look identical in the schema and behave
/// completely differently: the global `dynamic_config` row, and each deployed
/// squadron's `squadron_configs` row. Nothing recorded which one a field
/// belonged to, so a field could be RENDERED at one scope and READ at the other
/// and no part of the system would notice.
///
/// It went unnoticed three times. `arb_settle_grace_secs` rendered in the
/// Arbitrage card (per-squadron) and was read from the global row, so editing
/// "Orphan Settle Grace" wrote a row nobody read. `llm_max_output_tokens`
/// rendered in the Deployment panel and was never read at all — every provider
/// call used the compile-time constant, while its help text told operators to
/// raise it. `intl_taker_fee_rate` was read at BOTH scopes, so one round trip could
/// book at two different fee rates; every reader now takes the global row.
///
/// Declared per GROUP rather than per field because the group already decides
/// where the UI renders a field, and the two must agree by construction: the
/// Control Tower renders `Deployment` in Setup, and `Order Book` plus
/// `Exit Accounting` plus the viper-named groups on a squadron page.
#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum ConfigScope {
    /// Lives in the global row. Read via `global_config_tx()` or `load_or_default`.
    Global,
    /// Lives in each squadron's row. Read from the per-tick config snapshot.
    Squadron,
}

/// The scope every group belongs to. Exhaustive on purpose: a new group with no
/// entry here fails `every_group_declares_a_scope` rather than defaulting to a
/// guess, because guessing is what produced the three defects above.
pub fn scope_for_group(group: &str) -> Option<ConfigScope> {
    Some(match group {
        // Instance-wide: rendered in Setup, read from the global row.
        "Global" | "Deployment" | "GBoost Training" => ConfigScope::Global,
        // Bookline's board lane: one task per instance off the sports ledger,
        // reading the global row. Its own group rather than a corner of the Sports
        // Raptor card, because it now carries Bookline's full quoting rule.
        "Bookline Board Lane" => ConfigScope::Global,
        // A Raptor's own feed settings: one Raptor serves the whole instance and reads
        // them off the global watch rather than a squadron snapshot. Rendered on that
        // Raptor's card in Setup, via `settings_group` in `RAPTOR_SOURCES`.
        "Sports Raptor" => ConfigScope::Global,
        // Per-squadron: rendered on a squadron page, read from its own row.
        "Order Book" | "Exit Accounting" => ConfigScope::Squadron,
        // Line-quality gates BOTH sports consumers read (FairValue and Maker), so
        // they belong to neither card alone. Squadron, because the vipers read them
        // from the per-tick squadron snapshot.
        "Sports Lines" => ConfigScope::Squadron,
        "Anchor" | "Arbitrage" | "Basis" | "Bookline" | "Closing Sniper" | "Convergence" | "FairValue" | "GBoost"
        | "Maker" | "Momentum" | "Time Decay" | "TrendReversal" => ConfigScope::Squadron,
        // Helm's posture knobs: read from the squadron snapshot like every
        // viper, overridable per position on the squadron page.
        "Helm" => ConfigScope::Squadron,
        // Helm's switches and the open-intent cap describe the INSTANCE: the
        // kill switch, whether real orders may be placed at all, how many
        // convictions may be open at once. They are in `GLOBAL_SEMANTICS_KEYS`,
        // so every squadron row follows the global row and Setup is where they
        // are set. Before 2026-10-08 they sat in the squadron-scoped group: "Take
        // the Helm" deploys a new squadron per market, each seeded from a global
        // row that Setup could not reach, so a live operator had to find the new
        // squadron's card and arm Live Orders again for every conviction, told
        // only by a log line that the entry was refused.
        "Helm Instance" => ConfigScope::Global,
        // [E91] The CAG-level sizing policy: one set of limits for every
        // squadron, read off the global row by `helpers::autoscale`.
        "Capital Auto-Scaler" => ConfigScope::Global,
        "External Orders" => ConfigScope::Global,
        _ => return None,
    })
}

/// Metadata for one editable config field.
#[derive(Debug, Clone, Serialize)]
pub struct ConfigFieldSchema {
    /// Serde key in the `DynamicConfig` JSON (snake_case) — what PATCH expects.
    pub key: &'static str,
    /// Display group: a viper name or "Global".
    pub group: &'static str,
    /// The viper enable flag this field belongs to (`None` for global fields).
    pub enable_key: Option<&'static str>,
    /// Human label for the input.
    pub label: &'static str,
    /// Render/validation hint: `usd` | `price` | `pct` | `decimal` | `secs` | `bool`.
    #[serde(rename = "type")]
    pub value_type: &'static str,
    /// Optional unit suffix for display (e.g. "s", "USDC").
    pub unit: Option<&'static str>,
    /// Optional inclusive lower clamp for numeric inputs.
    pub min: Option<f64>,
    /// Optional inclusive upper clamp for numeric inputs.
    pub max: Option<f64>,
    /// Optional input step.
    pub step: Option<f64>,
    /// Where an out-of-range entry lands, for fields where clamping to the nearest
    /// bound would be unsafe.
    ///
    /// The Control Tower clamps a number to `[min, max]` before sending it. For most
    /// fields that is right: a value past a bound means "as far as allowed". For a
    /// field whose values are modes rather than magnitudes it is wrong, because the
    /// nearest bound is not the nearest meaning. `gboost_planb_exit_posture` is the
    /// case this exists for: 0 is the safe default and 2 is the experimental posture,
    /// so clamping a fat-fingered 3 to 2 would enable the experiment the engine's own
    /// `from_i64` fallback is written to prevent.
    pub clamp_fallback: Option<f64>,
    /// `false` → Basic panel (shown today); `true` → Advanced modal.
    pub advanced: bool,
    /// Short tooltip describing what the field does.
    pub description: &'static str,
    /// Which config row this field lives in — see [`ConfigScope`]. Filled in by
    /// the post-pass at the end of `config_schema()` from the field's group, so
    /// a field cannot declare a scope that contradicts where it renders.
    pub scope: ConfigScope,
    /// The market classes this field means anything on, or `None` for every
    /// class. A viper card on a squadron of another class leaves the field out:
    /// FairValue's sports lane has no meaning on a crypto squadron, and showing
    /// it there (production, 2026-10-17) reads as a switch the operator should
    /// understand when it is one they can safely ignore.
    pub market_classes: Option<&'static [&'static str]>,
    /// The venue builds this field means anything on (`venues::venue_name()`
    /// values), or `None` for every venue. `GET /api/config/schema` leaves out
    /// a field the running build ignores: until 1.6.1 a Kalshi instance's
    /// Setup › Risk & Engine showed an Engine card of nothing but Polymarket
    /// settings (fee rates, the book feed, the USDC.e sweep), told apart only
    /// by a line in each tooltip. The engine still accepts every key, so a
    /// config bundle moves between venues unchanged.
    pub venues: Option<&'static [&'static str]>,
}

/// Venue tags for [`ConfigFieldSchema::venues`].
pub const VENUE_INTL: &[&str] = &["intl_clob"];
pub const VENUE_US: &[&str] = &["us_retail"];
pub const VENUE_KALSHI: &[&str] = &["kalshi"];

impl ConfigFieldSchema {
    /// Does this field mean anything on the `venue` build?
    pub fn applies_to_venue(&self, venue: &str) -> bool {
        self.venues.is_none_or(|v| v.contains(&venue))
    }
}

/// The schema as the running build shows it: [`config_schema`] without the
/// fields this venue ignores. What the Control Tower renders and the LLM
/// Advisor is offered; validation keeps the full schema.
pub fn config_schema_for_venue(venue: &str) -> Vec<ConfigFieldSchema> {
    config_schema().into_iter().filter(|f| f.applies_to_venue(venue)).collect()
}

impl ConfigFieldSchema {
    fn new(
        group: &'static str,
        enable_key: Option<&'static str>,
        key: &'static str,
        label: &'static str,
        value_type: &'static str,
        advanced: bool,
        description: &'static str,
    ) -> Self {
        Self {
            key, group, enable_key, label, value_type,
            unit: None, min: None, max: None, step: None, clamp_fallback: None,
            advanced, description,
            // Placeholder; the post-pass at the end of `config_schema()` resolves
            // it from the group so the two can never disagree.
            scope: ConfigScope::Squadron,
            market_classes: None,
            venues: None,
        }
    }
    fn venues(mut self, venues: &'static [&'static str]) -> Self { self.venues = Some(venues); self }
    fn classes(mut self, classes: &'static [&'static str]) -> Self { self.market_classes = Some(classes); self }
    fn range(mut self, min: f64, max: f64) -> Self { self.min = Some(min); self.max = Some(max); self }
    fn min(mut self, min: f64) -> Self { self.min = Some(min); self }
    fn step(mut self, step: f64) -> Self { self.step = Some(step); self }
    fn unit(mut self, unit: &'static str) -> Self { self.unit = Some(unit); self }
    fn clamp_fallback(mut self, v: f64) -> Self { self.clamp_fallback = Some(v); self }
}

/// Build the full editable-config schema.
///
/// Ordering is UI-friendly: Global first, then each viper with its Basic fields
/// before its Advanced fields.
pub fn config_schema() -> Vec<ConfigFieldSchema> {
    use ConfigFieldSchema as F;
    let mut v: Vec<ConfigFieldSchema> = Vec::new();

    // ── Global ────────────────────────────────────────────────────────────────
    v.push(F::new("Global", None, "ghost_mode", "Ghost Mode", "bool", false,
        "Simulate all orders — no real CLOB calls (validation framework)."));
    v.push(F::new("Global", None, "intl_taker_fee_rate", "Taker Fee Rate", "pct", true,
        "Polymarket's taker fee coefficient: fee = rate × price × (1 − price) × shares, charged on BOTH \
         legs of a round trip; makers pay nothing. Recorded P&L is net of it. 0.07 is the rate measured \
         from actual collateral movement — the venue's fee-rate endpoint advertises 1000 bps, but that is \
         the ceiling an order authorizes, not what is charged. Only change this if Polymarket's schedule \
         changes; setting it wrong silently skews every recorded trade.").range(0.0, 0.5).step(0.005)
        .venues(VENUE_INTL));
    v.push(F::new("Global", None, "us_taker_fee_rate", "Polymarket US Taker Fee Tier", "pct", true,
        "Polymarket US only. Your account's taker fee coefficient: fee = rate × price × (1 − price) × shares on \
         every fill that crosses the spread, entry and exit alike; a resting post-only order pays nothing. \
         Since 2026-11-06 Polymarket US sets it per account by your taker volume over the last 30 days \
         (docs.polymarket.us/fees): 0.095 below $10,000, 0.085 to $50,000, 0.075 to $250,000, 0.0695 above, \
         and 0.0695 for a new account's first 7 days. The default, 0.095, is the top rate: set yours to your \
         current tier. Every fee floor and fee gate on this venue reads this figure, recorded P&L is net of it, \
         and each market is priced at the lower of this and the rate the market publishes. Values between 0 \
         and 0.0695 match no tier and are refused; 0 switches off every fee gate on the venue.")
        .range(0.0, 0.5).step(0.0005).venues(VENUE_US));
    v.push(F::new("Global", None, "max_daily_drawdown_usdc", "Daily Drawdown Limit", "usd", false,
        "Stop every viper's real-money entries for the rest of the day once the day's realized loss \
         reaches this many dollars. The day runs from midnight ET and the limit clears then; exits, \
         settlements and paper vipers are never stopped. It counts every viper together, so a few \
         small losses in one can stop all the others: set it above the largest single loss any live \
         viper can take, plus room for an ordinary bad run. On Kalshi and Polymarket US the day's loss \
         is the whole account's; on Polymarket International each coin (BTC, ETH, SOL) counts its own \
         loss against the full limit. 0 keeps the risk profile's built-in limit \
         (conservative, which the AMI ships: $3 or 0.75% of starting collateral, whichever is larger; \
         balanced: $4 or 1%; aggressive: $15 or 6%). Instance-wide: every squadron reads this value. \
         Takes effect on the next tick, no restart.")
        .range(0.0, 1_000_000.0).step(1.0).unit("USDC"));
    v.push(F::new("Global", None, "book_tape_enabled", "Record Book Tape", "bool", false,
        "Record every change at the top of each market's order book, and the oracle price, to \
         logs/tape/ as one compressed CSV file per day (UTC days). Each row is stamped when the venue's \
         message arrived, to the millisecond, so the tape shows which book moved first: research data \
         for timing questions such as whether one coin's market leads another's. Nothing trades on it. \
         Disk use is shown under this switch (and in /api/status); the folder is capped at 2 GB, and recording pauses \
         there until old days are deleted. Off by default. Instance-wide: the feeds read the global \
         setting. Takes effect on the next book change, no restart."));
    v.push(F::new("Global", None, "book_tape_retention_days", "Book Tape Days Kept", "int", false,
        "How many days of book tape stay on disk; older day files are deleted when the engine \
         starts and when a new UTC day begins. 0 keeps every day, up to the 2 GB cap. Instance-wide.")
        .range(0.0, 365.0).step(1.0).unit("days"));
    v.push(F::new("Global", None, "book_apply_price_changes", "Apply Price Changes", "bool", false,
        "Polymarket International only. Keep the order book current between trades by folding the \
         venue's price_change messages (order placements and cancellations) into the book. Off, the \
         book is refreshed only when a trade prints, so between trades every strategy reads the book \
         as the last trade left it — on 2026-09-05 a stop marked a $0.58 bid that had refilled to \
         $0.67 and sold a winning position at a loss. Leave this on. It is a kill switch: turn it off \
         only if the log shows repeated 'Book feed inconsistent' warnings, which means the venue's \
         message shape has changed and the feed is already protecting itself by falling back to the \
         last full snapshot. Instance-wide, like Ghost Mode — the feed reads the global setting.")
        .venues(VENUE_INTL));
    v.push(F::new("Global", None, "collateral_sweep_enabled", "Collateral Sweep", "bool", false,
        "Polymarket International only. Wrap settlement proceeds that arrive in your Safe as USDC.e \
         back into pUSD, the collateral the exchange trades. Polymarket still mints its crypto hourly \
         markets with USDC.e, so when DRADIS redeems a won position the payout lands beside your pUSD \
         and the exchange does not count it: the trade books a profit while Cash appears to drop by the \
         whole stake, and the money cannot be traded until it is wrapped. On, DRADIS approves \
         Polymarket's CollateralOnramp for the exact stranded amount and wraps it, as two transactions \
         from your Safe paid for by your signer's gas, and logs both hashes. Off, the stranded amount \
         is still shown on the main page and in the log so nothing is hidden. Off by default because \
         it moves funds on-chain; turn it on once you have seen the stranded figure and want it back \
         in play.").venues(VENUE_INTL));
    v.push(F::new("Global", None, "collateral_sweep_min_usdc", "Sweep Minimum", "usd", true,
        "Polymarket International only. Smallest stranded USDC.e balance worth a sweep, in dollars. Each sweep costs one or two Polygon \
         transactions of gas, so dust below this is left in the Safe; anything at or above it is wrapped \
         in full.").range(0.01, 1000.0).step(0.5).unit("USDC").venues(VENUE_INTL));

    // ── Arbitrage ───────────────────────────────────────────────────────────────
    {
        let g = "Arbitrage"; let e = Some("enable_arbitrage");
        v.push(F::new(g, e, "enable_arbitrage", "Enabled", "bool", false,
            "Hedged maker bids on YES+NO — captures mispriced spread at 0% fee."));
        v.push(F::new(g, e, "arbitrage_position_size_usdc", "Position Size", "usd", false,
            "USDC deployed per arb pair (each leg).").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "arbitrage_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total arb capital at risk.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "arbitrage_profit_threshold", "Min Profit/Share", "price", false,
            "Minimum (1.00 − yes_bid − no_bid) edge required to enter.").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "arb_fak_rehedge_buffer", "Re-hedge Buffer", "price", false,
            "Breakeven cushion when FAK re-hedging a naked leg (taker fee + slippage).").range(0.0, 0.2).step(0.005));
        v.push(F::new(g, e, "arb_max_rescue_cost", "Max Rescue Cost", "price", false,
            "Block entry if a single-leg orphan can't be rescued below this cost.").range(1.0, 1.2).step(0.01));
        v.push(F::new(g, e, "arb_settle_grace_secs", "Orphan Settle Grace", "secs", true,
            "Seconds the orphan arbiter waits after canceling the missing leg's GTC before re-reading its \
             on-chain balance and committing to a repair. Guards against flattening a leg whose fill was still \
             settling; every second is also a second of naked directional exposure. The post-flatten late-fill \
             watcher catches a leg that fills after we commit, so cutting this short costs at most two spreads. \
             Was hardcoded at 10s — the largest discretionary slice of the 26s entry→flatten latency measured \
             on 2026-08-15.").range(0.0, 30.0).step(1.0).unit("s"));
        // Advanced
        v.push(F::new(g, e, "arbitrage_max_fill_gap", "Max Fill Gap", "price", true,
            "Skip if (ask − safe_bid) on either leg exceeds this — prevents one-sided fills.").range(0.0, 0.2).step(0.005));
        v.push(F::new(g, e, "arbitrage_max_leg_price", "Max Leg Price (legacy)", "price", true,
            "Legacy hard price cap per leg; used only when orderbook depth is unavailable.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "arbitrage_max_leg_obi", "Max Leg OBI", "decimal", true,
            "Max order-book imbalance on either leg before skipping (fill-asymmetry guard).").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "arbitrage_max_obi_asymmetry", "Max OBI Asymmetry", "decimal", true,
            "Max |YES_OBI − NO_OBI| before skipping — blocks lopsided books that orphan a leg.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "arbitrage_min_leg_conviction", "Min Leg Conviction", "price", false,
            "Dominant leg bid must be ≥ this to enter — restricts arb to deep near-settlement markets and rejects ≈0.50 coin-flips (core orphan guard).").range(0.5, 1.0).step(0.01));
    }

    // ── Time Decay ────────────────────────────────────────────────────────────
    {
        let g = "Time Decay"; let e = Some("enable_time_decay");
        v.push(F::new(g, e, "enable_time_decay", "Enabled", "bool", false,
            "Targets gamma/theta as hourly markets approach expiry."));
        v.push(F::new(g, e, "time_decay_position_size_usdc", "Position Size", "usd", false,
            "USDC per time-decay position.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "time_decay_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total time-decay capital at risk.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "time_decay_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.05 = 5%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "time_decay_lone_leg_stop_pct", "Lone Leg Stop", "pct", false,
            "When a leg whose partner bid has not filled is sold: exit when its bid is this far below its own entry (0.10 = 10%, never less than 2 cents, and not delayed by Min Hold Secs); otherwise it is held toward settlement while the partner bid keeps resting. This does not cap the loss: a lone leg can lose its full notional at any setting, so this chooses when a partial loss is realized (each stop pays a taker fee), not how large it can get. Floor 0.05 is about one taker fee at a 0.45 entry; below it the stop fires on noise.").range(0.05, 0.25).step(0.01));
        v.push(F::new(g, e, "time_decay_lone_leg_stop_spread_mult", "Lone Leg Stop Spread Floor", "decimal", false,
            "Multiple of the lone leg's own spread (ask minus bid) the stop must also clear under the entry, besides the \
             bid being through Lone Leg Stop; read as which price of the leg's book must be under its entry: 0 the bid \
             alone, 0.5 the mid, 1.0 the ask (from 1.0 the stop never sits inside the displayed spread; 1.5 is half a \
             spread past the ask). A resting bid fills because the price moved through it, so the first tick after a \
             fill usually shows the bid a spread under the entry; a stop read off the bid alone sells into that tick \
             and pays the taker fee for a move the book has not made (five of twelve production lone-leg stops, \
             2026-12-04 to 12-06, closed 3 to 4 cents down, a third of it fee; on 12-06 the bid was back at the entry \
             20 seconds later). At 1.0 a bid swept away under a standing ask is not a stop and a book that has moved \
             down is. On Kalshi a side's ask is the complement of the other side's best bid, so 1.0 asks the opposite \
             side to bid through the complement of the entry. A leg whose ask is not quoted is read off the bid alone."
        ).range(0.0, 1.5).step(0.1));
        v.push(F::new(g, e, "time_decay_gate_dwell_secs", "Entry Dwell", "secs", false,
            "Seconds every entry gate (velocity, drift, book age, OBI, price band, settled book, convergence, theta, \
             exposure) must hold clear on a market, on every evaluation, before a pair is placed there; any refusal, \
             or a gap of more than 5 seconds between evaluations, restarts the count; 0 is off. The gates are read one tick at a time, and in a volatile minute the first tick on \
             which they all happen to pass is what admits the pair, which tends to be a strike cross (2026-12-06 \
             00:43 ET: one clear tick in three minutes of tripping gates, the leg filled five seconds later and was \
             stopped one second after that). The viper card reads 'gates clear: waiting out the entry dwell' while \
             the count runs."
        ).range(0.0, 300.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "time_decay_max_entry_price", "Max Entry", "price", false,
            "Highest price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "time_decay_max_net_theta", "Max Implied Theta", "price", false,
            "Highest implied theta, 1 − (YES bid + NO bid), an entry will believe; also the widest spread either leg may show. A settled hourly book sums to about 0.99 with a cent or two of spread per leg. A bigger gap is not theta: the two quotes were caught mid flip or torn from different book states, which is how the 2026-10-17 lone-leg loss was entered (0.42 / 0.44, 14 cents of \"theta\"). Lower is stricter.").range(0.0, 0.5).step(0.005));
        // Advanced
        v.push(F::new(g, e, "time_decay_min_entry_price", "Min Entry", "price", true,
            "Lowest price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "time_decay_obi_adverse_block", "OBI Adverse Block", "decimal", true,
            "Block entry when order-book imbalance is adverse beyond this.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "time_decay_convergence_exit_bid", "Convergence Exit Bid", "price", true,
            "Exit when the bid converges to/above this level.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "time_decay_min_secs_to_expiry", "Min Secs to Expiry", "secs", true,
            "Don't enter with fewer than this many seconds left.").min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "time_decay_max_secs_to_expiry", "Max Secs to Expiry", "secs", true,
            "Don't enter with more than this many seconds left.").min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "min_time_decay_net_profit", "Min Net Profit", "price", true,
            "Minimum net edge (after fees) required to enter.").range(0.0, 1.0).step(0.005));
        v.push(F::new(g, e, "time_decay_max_fast_velocity_pct", "Max Fast Velocity", "decimal", true,
            "Block entry when short-window oracle velocity exceeds this fraction.").range(0.0, 0.01).step(0.00005));
        v.push(F::new(g, e, "time_decay_max_slow_drift_pct", "Max Slow Drift", "decimal", true,
            "Block entry when slow oracle drift exceeds this fraction.").range(0.0, 0.1).step(0.0005));
        v.push(F::new(g, e, "time_decay_iv_stop_tighten_multiplier", "IV Stop Tighten Mult", "decimal", true,
            "Multiplier that tightens the stop-loss as implied vol rises.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "time_decay_min_hold_secs", "Min Hold Secs", "secs", true,
            "Minimum hold time before the pair stop-loss can trigger. The lone-leg stop is not held back by it.").min(0.0).step(1.0).unit("s"));
    }

    // ── Momentum ────────────────────────────────────────────────────────────────
    {
        let g = "Momentum"; let e = Some("enable_momentum");
        v.push(F::new(g, e, "enable_momentum", "Enabled", "bool", false,
            "Rides Binance oracle velocity bursts."));
        v.push(F::new(g, e, "momentum_min_trade_size_usdc", "Min Size", "usd", false,
            "Trade size when Scaled Sizing is off, and the lower bound when it is on.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "momentum_max_trade_size_usdc", "Max Size", "usd", false,
            "Upper bound on trade size when Scaled Sizing is on; unused when it is off.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "momentum_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.05 = 5%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit (0.20 = 20%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total momentum capital at risk.").min(0.0).step(0.5).unit("USDC"));
        // Advanced
        v.push(F::new(g, e, "momentum_max_entry_price", "Max Entry", "price", true,
            "Highest price the strategy will pay to enter. The fee gate can bind first: above $0.70 the take-profit target is a flat 5%, so with the default 40% fee share cap no entry between $0.70 and $0.85 is admitted. The Momentum card shows the band that is actually reachable.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_min_entry_price", "Min Entry", "price", true,
            "Lowest price the strategy will pay to enter. Below this the round-trip fee dominates the take-profit target; the fee share cap refuses those entries on its own.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_crossing_max_entry_price", "Crossing Max Entry", "price", true,
            "Highest price for the strike-crossing entry: the oracle is past the strike but still inside the strike buffer. 0 turns that branch off. The branch is inert when this is below Min Entry or fee-dominated at every price it admits; the gate line and the Momentum card say so.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_threshold_pct", "Velocity Threshold", "decimal", true,
            "Minimum oracle velocity (fractional) required to trigger entry.").range(0.0, 0.1).step(0.0005));
        v.push(F::new(g, e, "momentum_max_entry_ask_sum", "Max Entry Ask Sum", "decimal", true,
            "Skip entry when YES_ask + NO_ask exceeds this (fee/slippage guard).").range(1.0, 1.2).step(0.005));
        v.push(F::new(g, e, "momentum_obi_adverse_block", "OBI Adverse Block", "decimal", true,
            "Block entry when order-book imbalance is adverse beyond this (negative).").range(-1.0, 1.0).step(0.05));
        v.push(F::new(g, e, "momentum_obi_exhaustion_block", "OBI Exhaustion Block", "decimal", true,
            "Block entry when order-book imbalance signals exhaustion above this.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "momentum_take_profit_ceiling", "Take-Profit Ceiling", "price", true,
            "Cap the take-profit target token price at this level.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_catastrophic_sl_pct", "Catastrophic Stop", "pct", true,
            "Hard emergency stop-loss overriding the min-hold window.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_min_secs_to_expiry_for_entry", "Min Secs to Expiry", "secs", true,
            "Don't enter with fewer than this many seconds left.").min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "momentum_window_open_warmup_secs", "Window Open Warmup", "secs", true,
            "How long after an hourly market's window OPENS before Momentum may enter it. Separate from the \
             market warmup, which counts from the squadron rotating onto the market — on an hourly contract that \
             happens about ten minutes before the PREVIOUS window closes, so it has expired by the time the new \
             window opens and the first seconds were unguarded. Those first seconds are where a spike is most \
             likely to be the open's own noise rather than a move: on 2026-09-24 Momentum bought six seconds \
             into a window and gave back 23% in under a minute. 0 restores the old behavior."
        ).min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "momentum_event_times_et", "Event Times (ET)", "string", true,
            "Weekday Eastern times of scheduled releases, \"HH:MM\" comma-separated, around which Momentum takes no \
             new entry: 08:30 (CPI, PPI, jobless claims, retail sales), 09:30 (US cash open), 10:00 (ISM, consumer \
             sentiment), 14:00 (FOMC). Momentum trades the 1 s and 5 s oracle velocity, and a release moves BTC half \
             a percent in four seconds and half of that back in the next ten: on 2026-10-15 the 08:30 release had \
             Momentum buy NO at $0.70 on the second leg down and marked at $0.51 five seconds later. Weekends never \
             match. Malformed entries are ignored; an empty list turns the blackout off."));
        v.push(F::new(g, e, "momentum_event_blackout_before_secs", "Event Blackout Before", "secs", true,
            "How long before each Event Time the entry blackout starts. Positions already held are not touched; \
             every exit rule keeps running through the event.").range(0.0, 900.0).step(10.0).unit("s"));
        v.push(F::new(g, e, "momentum_event_blackout_after_secs", "Event Blackout After", "secs", true,
            "How long after each Event Time the entry blackout lasts. The release lands in the first four seconds; \
             the whipsaw that follows runs a minute or two. 0 here and 0 before turns the blackout off."
            ).range(0.0, 1800.0).step(10.0).unit("s"));
        v.push(F::new(g, e, "momentum_deriv_gate_enabled", "Deriv Gate Enforce", "bool", true,
            "Derivatives-Raptor confirmation gate: block entries the perp book contradicts (counter CVD flow or hard \
             OI unwind). Inert when OI/CVD report no data. Observe-first: the verdict (pass, would veto, no data) is \
             computed on every entry whatever this says and written to the entry's log line and its Viper Backtrace \
             record, so what the gate would have refused can be read against outcomes for a few days before it is \
             switched on. On = refuse the contradicted direction."));
        v.push(F::new(g, e, "momentum_deriv_cvd_confirm_margin", "Deriv CVD Margin", "decimal", true,
            "Distance from neutral CVD ratio 1.0 that blocks the contradicted direction (0.15 ⇒ ≤0.85 blocks bulls, ≥1.15 blocks bears).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_deriv_oi_unwind_block", "Deriv OI Unwind Block", "decimal", true,
            "OI delta at/below which hard de-leveraging blocks BOTH directions (−0.05 = −5% per poll).").range(-1.0, 0.0).step(0.01));
        v.push(F::new(g, e, "momentum_obi_exhaust_min_hold_secs", "OBI Exhaust Min Hold", "secs", true,
            "Minimum hold before the in-position OBI-exhaustion exit may fire. A fresh fill is underwater by the bid/ask spread alone, so exiting on tick one books the spread as a loss — this is the floor that prevents it.").min(0.0).step(5.0).unit("s"));
        v.push(F::new(g, e, "momentum_obi_exhaust_persist_secs", "OBI Exhaust Persistence", "secs", true,
            "How long the book must read exhausted, continuously, before the OBI exit fires. Single-sample OBI on the hourly book swings across the threshold constantly, so a momentary spike must not arm the exit; any normal reading resets the clock. Seconds rather than ticks because the patrol loop runs at 75ms.").range(0.0, 120.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "momentum_obi_exhaust_max_adverse_pct", "OBI Exhaust Max Adverse", "pct", true,
            "Deepest drawdown at which the OBI-exhaustion exit may still fire (negative). Past this the position is already wrecked and the stop-loss owns it. Keep it beyond the stop loss or the early exit can never fire.").range(-1.0, 0.0).step(0.01));
        v.push(F::new(g, e, "momentum_tp_fee_margin_mult", "TP Fee Margin", "decimal", true,
            "Multiple of the round-trip taker fee the take-profit must clear. Venue fees scale with entry price (2 × rate × (1 − entry) of notional), so a flat percentage target sits below break-even on cheap entries; the effective target is lifted to this multiple of the fee whenever it would not clear.").range(1.0, 3.0).step(0.05));
        v.push(F::new(g, e, "momentum_max_fee_to_target_ratio", "Max Fee Share of Target", "decimal", true,
            "Refuse an entry when the round-trip taker fee at the ask would consume more than this fraction of the \
             take-profit target. Momentum has no fair-value model, so the plan (target vs stop) is its whole edge and \
             the fee is a fixed toll on it: 2 × rate × (1 − ask) of notional, 6.6% at $0.53 and 11.9% at $0.15. The \
             first live aggressive trade (2026-09-09) entered at $0.53 with a 15% target — the fee was 44% of the plan \
             and 116% of the gross loss. 0.40 lets the fee take at most 40% of the target; on Polymarket International \
             with the aggressive profile that admits entries at roughly $0.58–$0.69 and nothing else, and with the \
             balanced profile (10% target, $0.60 max entry) it admits nothing. On Polymarket US (0.06) the same \
             $0.53 entry is 38% of a 15% plan and passes; the balanced profile still admits nothing there. This bounds \
             what the fee costs, not what the plan then needs: see Break-Even Cap for the win rate the plan requires.")
            .range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "momentum_max_break_even_win_rate", "Break-Even Cap", "decimal", true,
            "Highest fee-adjusted break-even win rate the plan may need at an entry price before the break-even gate \
             refuses it. Computed from the take-profit and stop the exit will actually use (tick-rounded, floored \
             against their fees, capped at the Take-Profit Ceiling), with the winning leg paying one taker fee when \
             the Resting Take Profit is in force and two otherwise, and the losing leg always paying two. A 15% \
             target against a 10% stop reads as a 40% break-even; net of Polymarket International's 7% fee it is 55% \
             at a $0.65 entry, 51% at $0.69, and 78% at $0.80 where the flat 5% target applies. The card shows the \
             range across the reachable band. 0.50 means the plan must be profitable at a coin flip; enforcing that \
             at 15%/10% refuses the whole $0.58–$0.69 band, so set the cap and the plan together. Only refuses when \
             Break-Even Gate Enforce is on.").range(0.3, 1.0).step(0.01));
        v.push(F::new(g, e, "momentum_break_even_gate_enforce", "Break-Even Gate Enforce", "bool", true,
            "Off = observe: the break-even verdict is computed on every entry and every held spike and recorded on \
             the entry's log line and its Viper Backtrace record (\"would veto\"), and nothing is refused. On = refuse \
             a side whose plan needs a win rate above the Break-Even Cap. Start in observe and compare the verdicts \
             with the trades that followed before enforcing."));
        v.push(F::new(g, e, "momentum_reversal_ratio", "Reversal Ratio", "decimal", true,
            "Fraction of the entry velocity threshold that, read against the position, counts as a reversal for the \
             in-position reversal exit. 0.75 means a 5s oracle move three-quarters the size of the one that triggered \
             entry, in the opposite direction, is a reversal. Lower fires sooner on smaller moves.").range(0.1, 2.0).step(0.05));
        v.push(F::new(g, e, "momentum_reversal_min_hold_secs", "Reversal Min Hold", "secs", true,
            "Minimum hold before the reversal exit may fire. The stop-loss and catastrophic stop are not gated by this.")
            .min(0.0).step(5.0).unit("s"));
        v.push(F::new(g, e, "momentum_reversal_persist_secs", "Reversal Persistence", "secs", true,
            "How long the oracle must read reversed, continuously, before the reversal exit fires. Velocity is a 5s \
             window, so a single opposing tick reads as a reversal for up to five seconds by itself; a value above 5 \
             requires a second, independent reading to agree. Any non-reversed reading resets the clock. The \
             2026-09-09 11:01 ET exit fired on one reading 62s after entry, paid the second taker fee, and turned a \
             −5.7% mark into a −12.3% realized loss. The stop-loss is unaffected.").range(0.0, 120.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "momentum_catastrophic_persist_secs", "Catastrophic Persistence", "secs", true,
            "How long the bid must stay past the Catastrophic Stop, continuously, before that last-resort exit fires. \
             The catastrophic stop acts at any hold time, inside the stop-loss's minimum hold, so this keeps a single \
             thin top-of-book reading from selling into a book that reposts a second later. Any reading back above \
             the floor resets the clock. 0 fires on the first reading.").range(0.0, 30.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "momentum_catastrophic_grace_secs", "Catastrophic Grace", "secs", true,
            "For this many seconds after a fill the Catastrophic Stop fires only when the oracle has crossed the strike \
             against the position. A binary token inside 0.2% of its strike moves twenty cents on a $150 BTC wiggle, \
             so in the seconds after a fill the floor can be breached by a bounce that never touched the thesis: on \
             2026-10-15 08:30 ET the NO bid went $0.70 to $0.51 in five seconds while BTC stayed below the strike by \
             $17, the floor sold at $0.52, and the window settled Down. Once the oracle is through the strike the \
             floor fires at any age, as before; after the grace it fires on the mark alone, as before. Positions \
             without a strike get no grace. 0 restores the old behavior.").range(0.0, 120.0).step(5.0).unit("s"));
        v.push(F::new(g, e, "momentum_scaled_sizing_enabled", "Scaled Sizing", "bool", true,
            "On: scale each trade between Min Size and Max Size by the strength of the oracle move that triggered it. \
             Off: every trade uses Min Size. The strongest moves are often the most exhausted, so flat sizing is the \
             cautious default."));
        v.push(F::new(g, e, "momentum_decay_exit_fraction", "Decay Fade Fraction", "decimal", true,
            "The decay exit's \"move is spent\" test: the 5 s oracle velocity in the position's direction has fallen \
             below this fraction of the entry threshold, read on the same 5 s window the entry trigger uses. Until \
             2026-09-16 it was compared with the 1 s velocity, which reads zero on about half of all seconds at \
             Binance's 1 Hz ticker, so the test held almost always and the exit sold on the first tick a fee above \
             entry. Lower is stricter (the move must have faded further)."
        ).range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "momentum_decay_fee_margin_mult", "Decay Fee Margin", "decimal", true,
            "How much of the entry-leg fee the decay exit must have cleared, net of the exit fee it pays, before it \
             may preempt the resting take-profit. 1.0 means the round trip is at least break-even when it sells. 0 \
             restores the old bar, any net gain after the exit fee alone, which booked losses of the entry fee on \
             positions that were ahead: in the 2026-09-15 BTC replay this exit took 30 of 42 exits, banked +5.4% of \
             stake gross on average and paid 92% of it in fees."
        ).range(0.0, 3.0).step(0.05));
        v.push(F::new(g, e, "momentum_resting_tp_enabled", "Resting Take Profit", "bool", true,
            "Take profit with a resting post-only ask at entry × (1 + Take Profit) instead of a taker FAK at the \
             bid. Momentum crosses the spread to get in and used to cross it again to get out, paying the taker fee \
             twice; a maker lift pays nothing and earns the venue's maker rebate. The ask is lifted only when the \
             market runs through the price the take-profit would have sold at anyway, so being filled is not \
             evidence the thesis has turned. It sits at a fixed price for the life of the position (no chasing, no \
             lost queue position), is floored against the entry fee alone rather than the round trip, and is \
             capped at the Take-Profit Ceiling. Every stop and the reversal, decay, OBI-exhaustion and near-expiry \
             exits still cross with a FAK, and the patrol pulls the ask before any of them needs the shares. Only \
             the winning leg goes fee-free — a stop still pays both legs — so the edge the signal must supply above \
             a coin flip falls by about a quarter, not by half. Polymarket International only: Kalshi and Polymarket \
             US ignore the signal and keep the taker take-profit. Off restores the taker take-profit everywhere.")
            .venues(VENUE_INTL));
    }

    // ── Maker ─────────────────────────────────────────────────────────────────
    {
        let g = "Maker"; let e = Some("enable_maker");
        v.push(F::new(g, e, "enable_maker", "Enabled", "bool", false,
            "Two-sided resting bids — captures spread + rebates."));
        v.push(F::new(g, e, "maker_max_entry_price", "Max Entry", "price", false,
            "Highest price a resting bid will sit at.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.05 = 5%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_thin_book_stop_grace_secs", "Thin-Book Stop Grace", "secs", true,
            "Hold a stop (Stop Loss or the catastrophic floor) for up to this long while the best bid holds fewer contracts than the position AND the oracle shows no adverse move. A bid that vanished with the oracle flat is a liquidity hole, not information, and a market sale into it pays the whole gap (2026-12-05: a one-contract bid left, the next was 14c lower, SOL had not moved). The stop fires the moment the oracle confirms the move, or when the grace runs out. 0 = off. Crypto markets with a price feed only, and it needs Oracle Drift Exit above 0; a position adopted from the venue, or held across an engine restart, has no oracle baseline and is never held. The near-expiry flatten is never held.").min(0.0).step(10.0).unit("s"));
        v.push(F::new(g, e, "maker_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_tp_fee_margin_mult", "TP Fee Margin", "decimal", true,
            "Multiple of the EXIT taker fee the take-profit must clear. A Maker quote is post-only and pays no \
             fee to open; only the order that closes it is charged, so this floors against one leg (rate × \
             (1 − entry) of notional), not the round trip. Without it the flat target sits below break-even on \
             cheap entries — at a $0.18 entry the exit alone costs 5.7%, so a 5.55% \"take-profit\" books a loss. \
             Raising this makes Maker hold out for a wider move and take fewer profits. The minimum is 1.1, not \
             1.0: the fee is charged at the EXIT price, which at a take-profit is above the entry price this \
             floor is computed from, so a bare 1.0 still books a small net loss on cheap entries.")
            .range(1.1, 3.0).step(0.05));
        v.push(F::new(g, e, "maker_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total maker capital at risk.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "maker_quote_size_usdc", "Quote Size", "usd", false,
            "USDC notional per resting quote. Clamped to Max Exposure; keep at or below it (ideally ≤ half) so the maker can post without tripping the exposure cap.").min(0.0).step(0.5).unit("USDC"));
        // Advanced
        v.push(F::new(g, e, "maker_min_entry_price", "Min Entry", "price", true,
            "Lowest price a resting bid will sit at.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_min_spread", "Min Spread", "price", true,
            "Minimum book spread required before quoting (in price units).").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "maker_bid_buffer", "Bid Buffer", "price", true,
            "Distance below best ask to place the resting bid.").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "maker_cross_buffer", "Cross Buffer", "price", true,
            "Anti-cross safety buffer to avoid taking the book.").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "maker_improve_bid_only", "Improve The Bid", "bool", false,
            "Cap the maker's bid at one tick above the best bid, instead of pricing it purely \
             back from the ask. On a tight book the two agree — ask $0.52, bid $0.50, quote \
             $0.50 — but on a wide one the ask-anchored price crosses most of the spread: with \
             a $0.35 bid against a $0.53 ask it quotes $0.51, sixteen cents above anything \
             anyone is bidding, and the position marks to the bid the moment it fills. That is \
             a loss taken at entry, not a market move. Leave this on unless resting bids on \
             your venue simply never get lifted and you would rather pay the spread for a fill.")
            );
        v.push(F::new(g, e, "maker_max_combined_bid", "Max Combined Bid", "price", true,
            "Skip when YES_bid + NO_bid exceeds this (overpriced pair guard).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_max_complementary_price", "Max Complementary Price", "price", true,
            "Max allowed price on the complementary leg before skipping.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "maker_max_book_imbalance_ratio", "Max Book Imbalance", "decimal", true,
            "Skip when bid/ask depth ratio exceeds this (toxic imbalance).").range(1.0, 10.0).step(0.5));
        v.push(F::new(g, e, "maker_min_bid_depth_mult", "Min Bid Depth (x our size)", "decimal", true,
            "Quote a side only when at least this many times the contracts our own quote would add already rest at its best bid (0 = off; 1.0 = our size or more). The best price is often a single resting order; a stop sells into that depth, so when it leaves the next bid can be far lower. On 2026-12-05 the Maker quoted 17 contracts above a one-contract bid and lost $2.62 when it left.").range(0.0, 5.0).step(0.25));
        v.push(F::new(g, e, "maker_min_secs_to_expiry", "Min Secs to Expiry", "secs", true,
            "Don't quote with fewer than this many seconds left.").min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "maker_min_market_age_secs", "Market Maturation", "secs", true,
            "Observe a market for this long before quoting into it, so the book has settled. \
             Capped by Maturation Cap below, which keeps the wait sane on short-lived markets.")
            .min(0.0).step(30.0).unit("s"));
        v.push(F::new(g, e, "maker_maturation_max_fraction", "Maturation Cap", "decimal", true,
            "Ceiling on the maturation wait as a fraction of the market's own lifetime. \
             At 0.25 a 15-minute market matures in under 4 minutes while a daily market still \
             serves the full wait above. Set to 0 to always use the full wait — on short markets \
             that can consume the whole tradeable window.")
            .range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "maker_toxic_flow_exit_obi", "Toxic Flow Exit OBI", "decimal", true,
            "Exit a resting position when OBI turns adverse beyond this (negative).").range(-1.0, 0.0).step(0.05));
        v.push(F::new(g, e, "maker_toxic_reentry_cooldown_secs", "Toxic Re-entry Lockout", "secs", true,
            "After a quote pull, a ToxicFill exit or a stop, block re-quoting that same token for this long. Pulls that keep coming double it each time (2x, 4x, 8x, then capped), so a book that hovers at the toxic line is not re-quoted every three minutes; a quiet spell twice the last lockout long starts over at 1x.").min(0.0).step(30.0).unit("s"));
        // ToxicFill confirmation gates. These apply only once a quote has FILLED —
        // an unfilled quote is still pulled the instant OBI breaches. Raising them
        // makes the maker sit through more book noise to let the spread convert;
        // lowering them returns toward the old exit-on-any-adverse-book behavior.
        v.push(F::new(g, e, "maker_toxic_min_hold_secs", "Toxic Min Hold", "secs", true,
            "Minimum seconds a filled position is held before ToxicFill may fire. Covers the window where OBI is dominated by our own quote being lifted.").min(0.0).step(5.0).unit("s"));
        v.push(F::new(g, e, "maker_toxic_min_adverse_pct", "Toxic Min Adverse Move", "pct", true,
            "ToxicFill also requires the bid to be this far below entry (0.02 = 2%). A hostile-looking book that hasn't moved price is noise.").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "maker_toxic_obi_confirm_ticks", "Toxic OBI Confirm Ticks", "decimal", true,
            "Consecutive OBI breaches required before ToxicFill fires. A healthy tick resets the count.").range(1.0, 20.0).step(1.0));
        // Oracle-drift thresholds. The oracle (Binance) leads the Polymarket book by
        // minutes, so these fire before OBI can confirm. Two separate knobs because the
        // two actions have different costs: canceling an unfilled quote is free, while
        // exiting a filled position pays the spread to realize a loss.
        v.push(F::new(g, e, "maker_oracle_drift_pull_frac", "Oracle Drift Quote Pull", "pct", true,
            "Cancel an UNFILLED resting quote once the oracle moves this far against it (0.0003 = 0.03%). Canceling costs nothing, so keep this tight.").range(0.0, 0.05).step(0.0001));
        v.push(F::new(g, e, "maker_oracle_drift_exit_frac", "Oracle Drift Exit", "pct", true,
            "Exit a FILLED position once the oracle moves this far against it since the quote was placed (0.0015 = 0.15%). Fires ahead of the OBI path, which lags by minutes. Set 0 to disable and rely on OBI alone.").range(0.0, 0.05).step(0.0005));
        // Resting maker exit — the spread-capture exit path.
        v.push(F::new(g, e, "maker_resting_exit_enabled", "Resting Exit", "bool", true,
            "Exit filled positions with a resting post-only ask (captures the spread) instead of only crossing back to the bid. Stops and the near-expiry flatten still cross. Polymarket International only: on Kalshi and Polymarket US the take-profit sells at the bid once it reaches the target.").venues(VENUE_INTL));
        v.push(F::new(g, e, "maker_resting_exit_min_edge_pct", "Resting Exit Min Edge", "pct", true,
            "Price floor for the resting ask, over avg entry (0.04 = 4%). Stops a collapsing spread from dragging the exit down to a scratch.").range(0.0, 0.5).step(0.005).venues(VENUE_INTL));
        v.push(F::new(g, e, "maker_resting_exit_ask_improvement_ticks", "Resting Exit Ask Improvement", "decimal", true,
            "Ticks to undercut the best ask by. 1 = take queue priority; 0 = join the ask and earn the extra tick.").range(0.0, 5.0).step(1.0).venues(VENUE_INTL));
        v.push(F::new(g, e, "maker_resting_exit_reprice_threshold", "Resting Exit Reprice Deadband", "price", true,
            "Minimum price move before the resting ask is canceled and re-posted. Repricing surrenders queue priority, so keep this wider than normal book flicker.").range(0.0, 0.2).step(0.005).venues(VENUE_INTL));
    }

    // ── Basis ─────────────────────────────────────────────────────────────────
    {
        let g = "Basis"; let e = Some("enable_basis");
        v.push(F::new(g, e, "enable_basis", "Enabled", "bool", false,
            "Fades retail-skewed YES/NO implied probabilities."));
        v.push(F::new(g, e, "basis_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.05 = 5%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total basis capital at risk.").min(0.0).step(0.5).unit("USDC"));
        // Advanced
        v.push(F::new(g, e, "basis_max_entry_price", "Max Entry", "price", true,
            "Highest token price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_min_trade_size_usdc", "Min Size", "usd", true,
            "Lower bound on Kelly-sized trade.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "basis_max_trade_size_usdc", "Max Size", "usd", true,
            "Upper bound on Kelly-sized trade.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "basis_entry_skew_threshold", "Entry Skew Threshold", "decimal", true,
            "Minimum YES/NO implied-prob skew required to fade for entry.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_skew_collapse_threshold", "Skew Collapse Exit", "decimal", true,
            "Exit when the skew collapses to/below this level (thesis realised).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_catastrophic_sl_pct", "Catastrophic Stop", "pct", true,
            "Hard emergency stop-loss overriding the min-hold window.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_min_secs_to_expiry", "Min Secs to Expiry", "secs", true,
            "Don't enter with fewer than this many seconds left.").min(0.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "basis_max_spread_pct", "Max Entry Spread", "pct", true,
            "Skip entries when the entry-side book spread exceeds this fraction of mid — wide books birth positions straight into the catastrophic stop.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "basis_loss_lockout_count", "Loss Lockout Count", "int", true,
            "Stop-loss exits on one token before re-entry locks out (0 = disabled). Prevents grinding a trend day one stop at a time.").min(0.0).step(1.0));
        v.push(F::new(g, e, "basis_loss_lockout_secs", "Loss Lockout Duration", "secs", true,
            "How long a token stays locked out after hitting the loss-lockout count.").min(0.0).step(60.0).unit("s"));
        v.push(F::new(g, e, "basis_extreme_skew_bypass", "Extreme Skew Bypass", "bool", true,
            "Allow entries without funding confirmation at 2× skew threshold. Off by default — extreme skew on daily markets is usually the trend, not mispricing."));
    }

    // ── GBoost ────────────────────────────────────────────────────────────────
    {
        let g = "GBoost"; let e = Some("enable_gboost");
        v.push(F::new(g, e, "enable_gboost", "Enabled", "bool", false,
            "Offline-trained, calibrated gradient-boosted model on BTC hourly markets (plan B). Once a minute it scores \
             both sides and buys one as a taker when its win probability clears break-even plus the Entry Margin. Exits \
             by a resting take-profit, a taker stop, a flatten just before the hourly market rotates, or settlement. \
             Idle until logs/btc-gboost_planb_v1.json exists."));
        v.push(F::new(g, e, "gboost_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on GBoost capital at risk, counting open positions whose market has not yet closed. An \
             entry that would breach it is skipped and logged. With the default sizes this allows one trade at a time.").min(0.0).step(0.5).unit("USDC"));
        // Plan-B model (2026-09-13). These, with Enabled and Max Exposure, are the settings the
        // offline-trained model reads. Enabled is the off switch; there is no observe-only mode.
        v.push(F::new(g, e, "gboost_planb_trade_size_usdc", "Trade Size", "usd", false,
            "USDC per entry, before fee headroom. Polymarket's minimum order on these markets is 5 shares, so a \
             size that buys fewer is raised to 5 shares (about $3.82 at a $0.75 ask) when Max Exposure has room, \
             and skipped when it does not.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "gboost_planb_margin", "Entry Margin", "decimal", false,
            "How far the calibrated win probability must clear the plan's break-even win rate to enter \
             (0.10 = 10 points). Break-even is priced on the take-profit the plan can actually reach: about 0.45 \
             at a $0.75 ask and 0.53 at $0.43, and above $0.75 the Take-Profit Ceiling caps the target so it \
             rises steeply (0.56 at $0.80, 0.74 at $0.85). An ask the ceiling leaves no profit on never \
             qualifies.").range(0.0, 0.5).step(0.01));
        v.push(F::new(g, e, "gboost_planb_side_margin", "Side Entry Margin", "decimal", false,
            "Extra points one side must clear on top of Entry Margin (0.05 = 5 points): positive applies to YES, \
             negative to NO (by its size), 0 is off. For a market whose YES price runs rich at the money: on production Kalshi \
             the YES mid between 0.40 and 0.70 overstated the YES outcome by 3 to 8 points over 1,750 hours, and \
             the model, a residual over that mid, inherited it ($122 of the $127 the shadow lane lost was YES). \
             The viper card reads 'below break-even plus margin after the side entry margin' when this margin \
             is what kept a side out. Setting it retrains at once, like Entry Margin; a candidate adopted from that cycle starts a \
             fresh shadow record. The existing record is re-scored under the new bar on every read, and that \
             re-scored record is in-sample for this setting: judge the knob on rows opened after it was set, and \
             check that the re-score alone did not carry the record over the promotion bar."
        ).range(-0.2, 0.2).step(0.01));
        v.push(F::new(g, e, "gboost_planb_take_profit_pct", "Plan Take Profit", "pct", true,
            "Take-profit target, entry-relative. The model's labels were built with 20%, so a different \
             target changes what its probabilities mean, which is why this is operator-only.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_planb_shadow_min_trades", "Shadow Record Size", "int", true,
            "How many simulated trades this instance's shadow lane must record before GBoost is allowed to \
             spend real money. GBoost always runs: until it is promoted it trades simulated, and it is promoted \
             only when its model has cleared the training holdout gate AND this record shows a mean return above \
             zero and the win rate below. The record counts the simulated trades the CURRENT entry rule would \
             have taken, so changing the margin, the band or the plan re-scores it. The viper's card names \
             whichever number is still missing. Lowering this promotes on thinner evidence."
        ).range(5.0, 500.0).step(1.0));
        v.push(F::new(g, e, "gboost_planb_shadow_min_win_rate", "Shadow Win Rate Bar", "pct", true,
            "Win rate the shadow record must reach before GBoost trades real money. Break-even at plan-B \
             prices is about 0.49, so the default asks for a real edge rather than a coin flip."
        ).range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_planb_probation_trade_size_usdc", "Probation Trade Size", "usd", false,
            "USDC per entry while a promoted model is on probation: its shadow record has a positive mean over \
             the Shadow Record Size but its 90% bootstrap lower bound is not yet above zero. Once the lower \
             bound clears, entries use the full Trade Size. Never more than Trade Size. The venue's 5-share \
             minimum still applies, so at a $0.80 ask this buys about $4 of shares whatever the figure. The \
             record freezes when GBoost goes live, so a model promoted on probation stays at this size until \
             you raise it here.").range(0.0, 50.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "gboost_planb_held_exposure_usdc", "Held Exposure Cap", "usd", true,
            "Most this viper may have tied up in positions whose market has already closed and which are \
             waiting to settle. Only the hold postures create these; at Exit Posture 0 nothing is ever held \
             and this has no effect. It exists because the main Max Exposure cap stops counting a position \
             the moment its market closes, which is correct when nothing outlives its market and unsafe once \
             something does: without this, each hour's entry would see a full cap while the previous hour's \
             held position still held real shares. At a $4 trade size the default allows two concurrent holds."
        ).min(0.0).step(1.0).unit("USDC"));
        v.push(F::new(g, e, "gboost_planb_exit_posture", "Exit Posture", "int", true,
            "How a held position is managed. 0 = start and stop gates: the resting take-profit and taker stop \
             this model was trained on, plus the flatten before the hourly rotation. 1 = ride to settlement \
             (EXPERIMENTAL): no stop, no take-profit and no flatten, so every entry resolves at $1.00 or $0.00. \
             2 = split: each position takes one arm or the other, fixed by its token, so both arms run on the \
             same markets and can be compared directly. Any other value reads as 0. \
             WARNING: posture 1 is a different risk profile, not a free improvement. On 608 replayed entries a \
             hold returned +6.11% per trade against +3.24% for the gates, but its maximum drawdown was $40.83 \
             against $11.01 at $4 stakes, and 36.3% of trades lost the whole stake against 0.8%. A held position \
             also locks its capital until the market resolves and cannot be managed after the rotation. \
             The posture is part of the model's plan: switching between gates and settlement retrains the model \
             on labels for that exit (settlement labels are the outcome alone, with the entry bar at the ask plus \
             the fee), the holdout gate and the shadow lane judge it under that exit, and until the new model is \
             in service the viper stands aside. Split trains and is judged as gates."
        ).range(0.0, 2.0).step(1.0).clamp_fallback(0.0));
        v.push(F::new(g, e, "gboost_planb_stop_loss_pct", "Plan Stop Loss", "pct", true,
            "Taker stop marked against the bid, entry-relative. The model's labels were built with 11%, so a \
             different stop changes what its probabilities mean, which is why this is operator-only.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_resting_tp_enabled", "Resting Take Profit", "bool", false,
            "Rest the take-profit as a post-only ask, paying no taker fee, instead of selling at the bid."));
        v.push(F::new(g, e, "gboost_planb_min_ask", "Plan Min Ask", "price", true,
            "Lowest ask the model may buy. It was trained on asks from $0.43 to $0.75.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_planb_max_ask", "Plan Max Ask", "price", true,
            "Highest ask the model may buy. It was trained on asks from $0.43 to $0.75.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_planb_tp_ceiling", "Take Profit Ceiling", "price", true,
            "Highest price the take-profit is set to, whatever the target percentage gives.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "gboost_planb_first_minute", "First Decision Minute", "int", true,
            "Earliest minute of each hourly window at which the model decides. It was trained on minutes 5 to 45.").range(0.0, 59.0).step(1.0));
        v.push(F::new(g, e, "gboost_planb_last_minute", "Last Decision Minute", "int", true,
            "Latest minute of each hourly window at which the model decides. Entries also stop two minutes \
             before the flatten that precedes the market rotation, so a setting past 47 adds nothing.").range(0.0, 59.0).step(1.0));
    }

    // ── GBoost Training (instance-wide, rendered in Setup) ──────────────────────
    // The in-engine pipeline that trains, validates and adopts the plan-B model. It is
    // not a viper, so it is not a squadron group: one pipeline serves the BTC asset and
    // reads these from the global row. The plan its labels are built for (take-profit,
    // stop, ask band, margin) is the BTC squadron's GBoost settings above.
    {
        let g = "GBoost Training";
        v.push(F::new(g, None, "gboost_planb_training_enabled", "Train In Engine", "bool", false,
            "Train the GBoost plan-B model on this instance: backfill public BTC hourly-market history, add each \
             hour's market as it resolves, and retrain on the schedule below. Off, GBoost serves whatever model \
             file is in logs/ and a fresh instance stays idle. Turning it off also stops a running backfill. \
             A fit needs 2 GB of free memory beside the engine (a t3.medium has it, a t3.small does not); \
             without it the fit is refused and the GBoost card says why."));
        v.push(F::new(g, None, "gboost_planb_auto_adopt", "Auto Adopt", "bool", false,
            "Put a candidate into service on its own. A candidate that passes the holdout gate and does at least \
             as well as the serving model is adopted and licensed for real money; one that fails the gate is still \
             served, but only in the shadow lane, where it trades simulated until this instance's own shadow record \
             earns the promotion. Off, a candidate is written to logs/gboost_planb/btc/candidate.json with its \
             report and the serving model is not replaced — except when nothing is in service at all, where a first \
             model is put into service anyway, because honoring the switch there would leave the viper with nothing \
             to score and no way to ever earn anything."));
        v.push(F::new(g, None, "gboost_planb_train_window_days", "Training Window", "int", false,
            "Days of hourly markets the pipeline keeps and trains on. The first backfill fetches about 24 markets \
             a day at one public API request a second (four to six requests a market), so 120 days takes four to \
             five hours; Polymarket's history reaches back to March 2026.").range(30.0, 200.0).step(1.0).unit("d"));
        v.push(F::new(g, None, "gboost_planb_holdout_days", "Holdout Days", "int", false,
            "Newest days held out to validate each candidate; never trained on. At roughly four rule trades a \
             day, 14 days gives the gate about 50 trades to judge.").range(3.0, 60.0).step(1.0).unit("d"));
        v.push(F::new(g, None, "gboost_planb_retrain_hours", "Retrain Every", "int", false,
            "Hours between training cycles once the backfill is complete. A change to the plan knobs \
             (take-profit, stop, ask band) retrains at once regardless.").range(1.0, 168.0).step(1.0).unit("h"));
        v.push(F::new(g, None, "gboost_planb_gate_min_trades", "Gate Min Trades", "int", true,
            "Fewest holdout trades a candidate must take before it can be adopted; fewer is not enough evidence \
             either way.").range(5.0, 500.0).step(1.0));
        v.push(F::new(g, None, "gboost_planb_gate_min_win_rate", "Gate Min Win Rate", "decimal", true,
            "Holdout win rate a candidate must reach. Break-even at plan-B prices is about 0.49; 0.53 is \
             winning clearly more often than break-even requires, on top of a positive mean return.").range(0.40, 0.90).step(0.01));
        v.push(F::new(g, None, "gboost_planb_budget", "Training Budget", "decimal", true,
            "perpetual's budget: how hard the booster fits. 2.0 was chosen by the pre-registered sweep (AUC rose \
             with every step up to it). Higher fits longer and larger; the fit stops at 30 minutes regardless.").range(0.1, 5.0).step(0.1));
    }

    // ── TrendReversal ─────────────────────────────────────────────────────────────
    {
        let g = "TrendReversal"; let e = Some("enable_trendcapture");
        v.push(F::new(g, e, "enable_trendcapture", "Enabled", "bool", false,
            "Fades priced-in oracle drift (TrendReversal): buys the opposite token to a strong, confirmed move and rides the mean-reversion."));
        v.push(F::new(g, e, "trendcapture_min_trade_size_usdc", "Min Size", "usd", false,
            "Lower bound on Kelly-sized trade.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "trendcapture_max_trade_size_usdc", "Max Size", "usd", false,
            "Upper bound on Kelly-sized trade.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "trendcapture_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total TrendCapture capital at risk.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "trendcapture_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.12 = 12%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit (0.20 = 20%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_max_entry_price", "Max Entry", "price", false,
            "Highest price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        // Advanced
        v.push(F::new(g, e, "trendcapture_min_entry_price", "Min Entry", "price", true,
            "Lowest price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_max_entry_ask_sum", "Max Entry Ask Sum", "decimal", true,
            "Skip entry when YES_ask + NO_ask exceeds this (fee/slippage guard).").range(1.0, 1.2).step(0.005));
        v.push(F::new(g, e, "trendcapture_obi_adverse_block", "OBI Adverse Block", "decimal", true,
            "Block entry when order-book imbalance is adverse beyond this (negative).").range(-1.0, 1.0).step(0.05));
        v.push(F::new(g, e, "trendcapture_obi_exhaustion_block", "OBI Exhaustion Block", "decimal", true,
            "Block entry when order-book imbalance signals exhaustion above this.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "trendcapture_max_token_spread_pct", "Max Token Spread", "pct", true,
            "Skip entry when the token bid/ask spread exceeds this fraction.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_reversal_drift_pct", "Reversal Drift", "decimal", true,
            "Adverse drift fraction that signals the fade thesis is breaking (exit).").range(0.0, 0.1).step(0.0005));
        v.push(F::new(g, e, "trendcapture_strike_gap_pct", "Strike Gap", "decimal", true,
            "Minimum oracle-vs-strike gap (fraction) required to enter.").range(0.0, 0.1).step(0.0005));
        v.push(F::new(g, e, "trendcapture_deriv_gate_enabled", "Deriv Gate", "bool", true,
            "Derivatives-Raptor confirmation gate: block entries the perp book contradicts (counter CVD flow or hard OI unwind). Inert when OI/CVD report no data."));
        v.push(F::new(g, e, "trendcapture_deriv_cvd_confirm_margin", "Deriv CVD Margin", "decimal", true,
            "Distance from neutral CVD ratio 1.0 that blocks the contradicted direction (0.15 ⇒ ≤0.85 blocks bulls, ≥1.15 blocks bears).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_deriv_oi_unwind_block", "Deriv OI Unwind Block", "decimal", true,
            "OI delta at/below which hard de-leveraging blocks BOTH directions (−0.05 = −5% per poll).").range(-1.0, 0.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_take_profit_ceiling", "Take-Profit Ceiling", "price", true,
            "Cap the take-profit target token price at this level.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendcapture_catastrophic_sl_pct", "Catastrophic Stop", "pct", true,
            "Hard emergency stop-loss overriding the min-hold window.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "trendreversal_mode", "Fade Mode", "bool", true,
            "ON = fade the 10m spike in a flat 60m macro (mean-reversion). OFF = legacy trend-following (buy with the confirmed drift)."));
    }

    // ── Convergence ───────────────────────────────────────────────────────────
    {
        let g = "Convergence"; let e = Some("enable_convergence");
        v.push(F::new(g, e, "enable_convergence", "Enabled", "bool", false,
            "Macro-conviction directional Viper (BTC-only): enters on aligned institutional pulse + CVD/OI."));
        v.push(F::new(g, e, "convergence_position_size_usdc", "Size", "usd", false,
            "Fixed entry size per position.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "convergence_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total Convergence capital at risk.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "convergence_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.10 = 10%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit (0.15 = 15%).").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_max_entry_price", "Max Entry", "price", false,
            "Highest token ask the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        // Advanced
        v.push(F::new(g, e, "convergence_min_entry_price", "Min Entry", "price", true,
            "Lowest token price the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_pulse_threshold", "Pulse Threshold", "decimal", true,
            "Minimum institutional-pulse magnitude required to enter.").range(0.0, 5.0).step(0.1));
        v.push(F::new(g, e, "convergence_coherence_min", "Min Coherence", "decimal", true,
            "Minimum tide coherence required to trust the pulse signal.").range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "convergence_cvd_confirm_margin", "CVD Confirm Margin", "decimal", true,
            "Minimum CVD confirmation margin required to align with the pulse.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_max_token_spread_pct", "Max Token Spread", "pct", true,
            "Skip entry when the token bid/ask spread exceeds this fraction.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_obi_adverse_block", "OBI Adverse Block", "decimal", true,
            "Block entry when order-book imbalance is adverse beyond this.").range(-1.0, 1.0).step(0.05));
        v.push(F::new(g, e, "convergence_skip_band_low", "Skip Band Low", "price", true,
            "Lower edge of the ~0.50 coin-flip band where entries are skipped.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_skip_band_high", "Skip Band High", "price", true,
            "Upper edge of the ~0.50 coin-flip band where entries are skipped.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "convergence_drift_coherence_deadband_pct", "Drift Coherence Deadband", "pct", true,
            "Fraction of oracle price below which a 10m/60m drift leg counts as neutral. \
             Entry is vetoed when BOTH legs clear this and point opposite ways (counter-trend bounce). \
             Lower = stricter.").range(0.0, 0.01).step(0.0001));
        v.push(F::new(g, e, "convergence_velocity_opposition_pct", "Velocity Opposition Deadband", "pct", true,
            "Fraction of oracle price the 5s velocity must run AGAINST the intended side to veto entry. \
             Zero velocity never vetoes. Lower = stricter.").range(0.0, 0.005).step(0.00001));
        v.push(F::new(g, e, "convergence_max_fee_to_target_ratio", "Max Fee Share of Target", "decimal", true,
            "Refuse an entry when the round-trip taker fee at the ask would consume more than this fraction of \
             the take-profit target. Both Convergence legs cross the spread, so the round trip is \
             2 × rate × (1 − ask) of notional: 9.1% at the $0.35 floor, 4.9% at the $0.65 cap. Against a 7–10% \
             target that is 49–130% of the plan, and with the 10% stop at or above the target the break-even hit \
             rate is (stop + fee) / (target + stop): 87% at $0.65 on a 7% target, over 100% below $0.47, where a \
             trade that reached its target exactly still lost money. At 0.40 the fee may take at most 40% of the \
             target, which admits nothing in the shipped band on Polymarket International or Kalshi at any \
             profile — the arithmetic's honest answer, and the refusal says so. Polymarket US charges 0.06 \
             rather than 0.07 and the answer is the same: the whole band is refused at every profile. To \
             trade this band on a fee venue, retune the target and stop (a 15% target against an 8% stop \
             clears at $0.60 and above), not this ratio.")
            .range(0.0, 1.0).step(0.05));
        v.push(F::new(g, e, "convergence_tp_fee_margin_mult", "TP Fee Margin", "decimal", true,
            "Multiple of the taker fee the take-profit must clear: the round trip for the FAK take-profit, the \
             entry leg alone for the resting ask. Venue fees scale with entry price, so a flat percentage target \
             sits below break-even on cheap entries (an 8% target grosses 2.8¢ a share at $0.35 against 3.2¢ of \
             fees); the effective target is lifted to this multiple of the fee whenever it would not clear. \
             Convergence had no floor before 2026-09-09.").range(1.0, 3.0).step(0.05));
        v.push(F::new(g, e, "convergence_resting_tp_enabled", "Resting Take Profit", "bool", true,
            "Take profit with a resting post-only ask at entry × (1 + Take Profit) instead of a taker FAK at the \
             bid. Convergence crosses the spread to get in and used to cross it again to get out; a maker lift \
             pays nothing and earns the venue's maker rebate. The target is a price level, so an ask resting \
             there is lifted by the same print that would have triggered the FAK. It sits at a fixed price for \
             the life of the position (no chasing), is floored against the entry fee alone, and is held back \
             during the soft-exit cooldown. Every stop and the Decay exit — the time-sensitive one — still cross \
             with a FAK, and the patrol pulls the ask before any of them needs the shares. Only the winning leg \
             goes fee-free: at $0.65 on a 7% target the break-even hit rate falls from 87% to 77%, which is a \
             cheaper trade, not a tradeable one. Polymarket International only: Kalshi and Polymarket US ignore \
             the signal and keep the taker take-profit.").venues(VENUE_INTL));
        v.push(F::new(g, None, "convergence_shadow_enabled", "Shadow Ledger", "bool", true,
            "Record Convergence's observe-only research ledger (E137): on BTC hourly markets, 10:00–15:30 ET, the \
             first qualifying minute per hour in four lanes (the full gate stack; the stack without the ETF pulse, \
             direction from CVD; a fade of persistent BTC drift; a fixed-side control), at the real ask, with the \
             opposite side's ask at the same instant, scored at settlement net of the taker fee. Never places an \
             order and runs whether or not Convergence is enabled. Read the record at GET /api/convergence/shadow."));
    }

    // ── FairValue ─────────────────────────────────────────────────────────────
    {
        let g = "FairValue"; let e = Some("enable_fairvalue");
        v.push(F::new(g, e, "enable_fairvalue", "Enabled", "bool", false,
            "Analytic binary pricing Φ(ln(S/K)/σ√T): buys sides trading at a discount to model fair value; snipes settlements."));
        v.push(F::new(g, e, "fairvalue_trade_size_usdc", "Size", "usd", false,
            "Entry size per position. When the size buys fewer shares than the venue's minimum order (5 on Polymarket International), the order is raised to that minimum, within Max Exposure.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "fairvalue_max_exposure_usdc", "Max Exposure", "usd", false,
            "Hard cap on total FairValue capital at risk. It also bounds the raise to the venue's minimum order: an entry that would not fit is skipped.").min(0.0).step(0.5).unit("USDC"));
        v.push(F::new(g, e, "fairvalue_stop_loss_pct", "Stop Loss", "pct", false,
            "Entry-relative stop loss (0.12 = 12%). Catastrophic bypass at 2× this.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_obi_adverse_block", "OBI Adverse Block", "decimal", true,
            "Reject entries when the book on the side being bought is this offer-heavy. OBI = (bid_depth − ask_depth)/total; −1.0 is an all-offer book with no bid support, which cannot be exited without giving back far more than the stop width.").range(-1.0, 0.0).step(0.05));
        v.push(F::new(g, e, "fairvalue_obi_clear_secs", "OBI Clear Dwell", "secs", true,
            "How long the book on the side being bought must stay clear of the OBI block before an entry is allowed. The block reads a single sample, and at the best price that is often one or two orders — it can flip from all-offers to clear and back within seconds. Requiring the book to stay clear for this long keeps a momentary flicker from admitting a buy into a market with no bid support. 0 restores the instant check.").min(0.0).step(5.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_target_profit_pct", "Take Profit", "pct", false,
            "Entry-relative take profit (0.20 = 20%). Skipped in favor of fee-free settlement when the model is ≥0.90 near expiry.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_base_edge", "Base Edge", "price", false,
            "Required (fair − ask − fee) edge mid-session; tapers to Min Edge inside the final 30 min.").range(0.0, 0.5).step(0.005));
        // Advanced
        v.push(F::new(g, e, "fairvalue_stop_veto_max_model_decay_pct", "Stop Veto Decay Limit", "pct", true,
            "How far fair value may retreat from its level AT ENTRY before the stop-loss veto is withdrawn. \
             The veto holds a position through its stop while the model still sees entry-grade edge — but fair \
             value barely moves as the ask collapses, so a losing position widens its own edge and strengthens \
             the veto keeping it open. This reads the model's DIRECTION instead: once fair has given back this \
             fraction of its entry level, the thesis is judged to be draining and the stop is allowed to fire. \
             Deliberately far tighter than Reversal Decay, which closes a position outright — a veto overrides \
             a risk control, so it should lapse early. Set to 0 to disable and let the veto run to the \
             catastrophic stop as before.").range(0.0, 0.5).step(0.01));
        v.push(F::new(g, e, "fairvalue_model_reversal_decay_pct", "Reversal Decay", "pct", true,
            "Exit once the model's probability for the held side has lost this fraction of its value AT ENTRY \
             (0.35 = an entry at fair 0.30 exits below 0.195). Entry-relative on purpose: cheap-tail entries are \
             taken at a fair value of 0.30-0.34, so an absolute floor closed them on the 60s min-hold rather than \
             on any real change of thesis. Lower = cuts a decaying thesis sooner.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_sigma_floor_horizon_secs", "Vol Floor Horizon", "secs", true,
            "Forecast horizon at or below which the realized-vol floor stops binding, ramping to full \
             strength at twice this. The floor guards against trusting a 1-hour vol window for a settlement \
             many hours out. Set to 0 to restore an unconditional floor — recommended. RAISING this makes the \
             model assume LESS volatility, which pushes fair value toward 0/1 and manufactures edge against the \
             favorite. At 3600 the floor never bound on an hourly market at all (any secs_left ≤ 3600 collapses \
             it to the absolute backstop): prod on 2026-08-13/14 ran hourly σ at 1.9-2.6e-5/√s = 13% annualized \
             BTC vol, roughly half what the book implied, and FairValue lost $3.79 over 15 trades.")
            .min(0.0).step(300.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_min_sigma_per_sqrt_sec", "Vol Floor", "decimal", true,
            "Full-strength floor on the realized-vol input, per root second (5.0e-5 is about 28% annualized BTC \
             vol). The model prices with max(realized vol, floor), so on a quiet hour this number, not the \
             market, sets fair value. RAISING it pushes fair toward 0.5 and makes cheap tails look underpriced: \
             on 2026-09-10 a YES tail was bought at $0.20 on fair 0.280 priced at the 5.0e-5 floor while \
             realized vol (2.6e-5) put fair near 0.13, and it stopped out for -$1.45. LOWERING it pushes fair \
             toward 0/1 and manufactures edge against the favorite: on 2026-08-13/14 realized vol ran about \
             half of what the book implied and FairValue lost $3.79 over 15 trades. Values below the absolute \
             backstop (1.0e-5) are raised to it.")
            .range(0.00001, 0.0002).step(0.000005));
        v.push(F::new(g, e, "fairvalue_event_sigma_multiplier", "Event Vol Multiplier", "decimal", true,
            "Multiplies the realized-vol input when a position's horizon contains a scheduled volatility event \
             (Event Times). Realized vol is measured over the trailing hour, so it cannot see the 09:30 ET US \
             open coming: across every 9AM ET window from July to October 2026, the vol that followed ran a \
             median 1.49x what the trailing hour said, and no other hour exceeded 1.14x. All ten real 9AM \
             entries had negative edge at the vol that actually happened. The adjusted value is applied per \
             side and the lower fair value kept, so this can only REMOVE an entry, never create one. 1.0 \
             turns it off.")
            .range(1.0, 3.0).step(0.05));
        v.push(F::new(g, e, "fairvalue_event_times_et", "Event Times (ET)", "string", true,
            "Weekday Eastern times of scheduled volatility events, \"HH:MM\" comma-separated, e.g. \"09:30\" \
             for the US cash open or \"09:30,14:00\" to add an FOMC release. A position whose remaining life \
             contains one of these has its vol input raised by Event Vol Multiplier. Weekends never match. \
             Malformed entries are ignored."));
        v.push(F::new(g, e, "fairvalue_sigma_profile_enabled", "Vol Profile", "bool", true,
            "Scale the realized-vol input by an hour-of-day profile fitted from the stored 1-minute closes: the \
             coming hour's volatility over the trailing hour's, by Eastern hour and 10-minute bucket, weekdays, \
             from data before the moment it is applied. Measured over 3,501 hours it runs 1.33x at 9AM ET, 1.22x \
             at 8AM, 1.24x at 8PM (the 00:00 UTC daily close) and 0.83x to 0.89x through the afternoon. Where the \
             profile has a cell it replaces the Event Vol Multiplier; where it does not, the event rule applies. \
             Like the event rule it can only lower a fair value, so it only ever removes an entry. Hourly markets \
             only; a longer horizon keeps the event rule."));
        v.push(F::new(g, e, "fairvalue_sigma_profile_min_cell_n", "Vol Profile Min Samples", "int", true,
            "Fewest weekday observations a profile cell needs before it is read. A thinner cell falls back to the \
             event rule. The store holds about 120 days, so a full cell has roughly 85 observations.")
            .range(5.0, 200.0).step(1.0));
        v.push(F::new(g, e, "fairvalue_sigma_profile_lookback_days", "Vol Profile Lookback", "int", true,
            "Days of 1-minute closes the profile is fitted on. The kline store is kept for the GBoost training \
             window, 120 days, so asking for more does not see more.")
            .range(14.0, 365.0).step(1.0).unit("d"));
        v.push(F::new(g, e, "fairvalue_edge_noise_multiple", "Edge vs Noise", "decimal", true,
            "Multiple of the model's own recent fair-value noise the edge must clear, on top of Base Edge. \
             Noise is the std-dev of successive fair-value moves over the last 15 min, rescaled to a 2-minute \
             horizon. Guards the case where an 8¢ edge is read off a model that is itself swinging 18¢ per tick \
             — measured at 24% of hourly ticks on 2026-08-13/14. 0 disables the gate; higher = only trade when \
             the model has been steady.").range(0.0, 5.0).step(0.1));
        v.push(F::new(g, e, "fairvalue_stop_model_confirm_frac", "Stop Model Confirm", "decimal", true,
            "Multiple of the entry edge requirement the model must still show, at the live ask, for a losing \
             position to veto its own stop loss. The stop is a price rule inside a model-vs-price strategy: if \
             the model still sees entry-grade edge, the drawdown is the market coming toward us. Higher = \
             stricter = the stop fires more readily; 0 restores a price-only stop. Catastrophic stops (2× the \
             stop width) are never vetoed, so this can only extend a hold between one and two stop widths. \
             On 2026-08-15 a NO entered at $0.50 stopped out at $0.44 — 1.4× the model's own 120s noise, with \
             3,800s left — while the model read edge +0.145 vs req 0.140; it settled at $1.00.")
            .range(0.0, 5.0).step(0.1));
        v.push(F::new(g, e, "fairvalue_settle_snipe_hold", "Settlement-Snipe Posture", "bool", true,
            "Manage an entry whose Take Profit is unreachable (entry × (1 + TP) ≥ $1.00, i.e. above $0.8333 at \
             20%) as a settlement snipe. Such a position has no upside rung on its exit ladder — its profit is \
             the $1.00 settlement, which beats any reachable target and pays no exit fee — so the percentage \
             stop is the wrong instrument: a price that is also a probability touches a 15% stop from $0.92 \
             about 4.6× as often as the contract actually settles against it. On, the percentage stop stands \
             down for these entries and the position sells only when the bid net of the taker fee is worth at \
             least the model's settlement value (the model's own EV test — its stop and its take-profit). The \
             catastrophic stop (2× Stop Loss) is kept as insurance against a stale model, and the endgame \
             bail-out still applies. 2026-09-06: NO at $0.92 stopped at $0.78 for −$0.79 with the model still \
             at 0.846; it settled at $1.00. Off restores the percentage stop for every entry."));
        v.push(F::new(g, e, "fairvalue_resting_tp_enabled", "Resting Take Profit", "bool", true,
            "Take profit with a resting post-only ask at entry × (1 + Take Profit) instead of a taker FAK at \
             the bid. Makers pay no fee, and an ask at the take-profit price is lifted only when the market runs \
             through the price the viper would have sold at anyway — so unlike a resting bid, being filled is \
             not evidence the thesis has turned. The ask sits at a fixed price for the life of the position (no \
             chasing, no lost queue position); stops, the model-reversal exit and the endgame bail-out still \
             cross with a FAK and pull the ask first; inside the settlement hold it is raised to $0.99; an entry \
             in the settlement-snipe posture rests nothing because its target price does not exist. Replay of \
             the first four live entries (2026-09-06): lifted in two, saving $0.362 — 40% of all fees paid \
             across the first three trades. Off restores the taker take-profit."));
        v.push(F::new(g, e, "fairvalue_settle_hold_secs", "Settlement Hold Window", "secs", true,
            "How long before expiry a confident position may decline its Take Profit and ride to settlement \
             instead, collecting $1.00 with no exit fee. Inside this window a position whose model still reads \
             at least the Settlement Hold Confidence skips the taker take-profit; outside it, the take-profit \
             behaves normally. Widening this holds more positions to settlement, which trades a booked profit \
             now for a larger fee-free one that depends on the contract actually settling in your favor.")
            .min(0.0).step(60.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_settle_hold_min_prob", "Settlement Hold Confidence", "decimal", true,
            "Model probability required before a position inside the Settlement Hold Window gives up a bankable \
             take-profit for the $1.00 settlement. Lowering it means less certainty is demanded before passing \
             on real profit, so more holds end at $0.00 instead of $1.00.")
            .range(0.5, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_bail_secs", "Endgame Bail Window", "secs", true,
            "How long before expiry a fading side is sold rather than gambled on settlement. Inside this window \
             a position whose model has dropped below the Endgame Bail Confidence is exited even at a loss, on \
             the reasoning that a losing binary near expiry is far more likely to settle at $0.00 than recover.")
            .min(0.0).step(30.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_bail_prob", "Endgame Bail Confidence", "decimal", true,
            "Model probability below which the endgame bail-out fires inside its window. Raising it bails out \
             of more positions earlier, taking more small certain losses to avoid fewer total ones.")
            .range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_min_exit_bid", "Min Exit Bid", "price", true,
            "Bid below which a position is treated as unexitable and no sell is attempted, because an order into \
             a vaporised bid cannot fill. Read this as a hold decision, not just an exit-eligibility floor: \
             raising it widens the band in which a collapsed position stops being sellable at all and therefore \
             rides to settlement by default, which is the opposite of what a higher floor sounds like it does.")
            .range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "fairvalue_stop_counterfactual_record", "Stop Counterfactual Recorder", "bool", true,
            "Record, for every position the percentage stop closes, what holding those shares to settlement would \
             have returned instead. Observe-only, like Momentum's break-even gate: the live stop keeps firing and \
             nothing is refused or held. A row opens when a stop FILL is booked (price and fees the venue actually \
             charged), the book is followed until the market closes (lowest bid, and whether it reached the \
             catastrophic floor), and the row is scored at the venue's own resolution: pure hold to settlement, \
             and hold with the catastrophic floor still armed, the sports lane's posture. Production evidence \
             behind it: every dollar of FairValue's net loss sat in its stop exits while its holds to settlement \
             were all profitable — a split the stop produces by selecting the bad paths, which only scoring those \
             paths at settlement can settle. Read the record at GET /api/fairvalue/stop-counterfactual?asset=btc. \
             Every venue: the row is scored at the venue's own settlement."));
        v.push(F::new(g, e, "fairvalue_post_exit_cooldown_secs", "Post-Exit Cooldown", "secs", true,
            "Seconds a token is locked out after any FairValue exit. Second entries into a market the viper had \
             just left went 0-for-4 for −$1.88 gross on 2026-08-13/14 while first entries were flat, and the \
             300s setting let one of them back in 365s after the stop.").min(0.0).step(60.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_entry_window_secs", "Entry Window", "secs", true,
            "Seconds before the market closes inside which FairValue may open a position; 0 removes the \
             restriction. Replays over Sep 14 to Oct 8 2026 (600 hourly markets, tape fills) found that the \
             balanced profile's whole net came from its entries inside the last 15 minutes (+$7.51 on 5) while \
             its earlier entries lost (−$2.97 on 16); entering only inside the last 900 s kept +$3.69 of +$4.54 \
             on 9 trades and cut the aggressive profile's loss from −$15.83 to −$4.89. The trailing one-hour σ \
             describes the remaining horizon only when little of the hour is left. Exits are unaffected.")
            .min(0.0).step(60.0).unit("s"));
        v.push(F::new(g, e, "fairvalue_max_stop_losses_per_market", "Max Stops / Market", "int", true,
            "Stop-outs allowed on one market before the breaker bars further entries there. Counts genuine \
             stop-outs, not exit retries. At 2 the breaker only fires after both losses are booked.")
            .min(1.0).step(1.0));
        v.push(F::new(g, e, "fairvalue_min_edge", "Min Edge", "price", true,
            "Edge floor at expiry — the settlement-snipe requirement.").range(0.0, 0.5).step(0.005));
        v.push(F::new(g, e, "fairvalue_max_entry_price", "Max Entry", "price", true,
            "Highest token ask the strategy will pay (0.985 admits settlement snipes).").range(0.0, 1.0).step(0.005));
        v.push(F::new(g, e, "fairvalue_min_entry_price", "Min Entry", "price", true,
            "Lowest token ask the strategy will pay to enter.").range(0.0, 1.0).step(0.01));
        v.push(F::new(g, e, "fairvalue_prefer_hourly", "Prefer Hourly Market", "bool", true,
            "Trade the hourly market rather than the Window/Daily venue. The required edge scales with time to expiry and is capped, so on the daily venue it pins at the cap (25%) — an edge that does not occur on a liquid book. Off restores daily-first ordering."));
    }

    // ── Raptor polling ────────────────────────────────────────────────────────
    // Cadence for the two credentialed Raptors. The defaults are sized for each
    // provider's FREE tier; an operator on a paid plan raises the rate here
    // instead of recompiling.
    //
    // The minimums are deliberate and are about the provider, not about DRADIS:
    // these values set an outbound request rate against a third-party API, and
    // the LLM autonomy tiers can move config, so an unclamped field risks
    // getting the operator's key rate-limited or banned. The Odds API is billed
    // per request on every tier, so its floor is high.
    // Exit accounting — venue-neutral, applies to every viper, so it is not
    // filed under a strategy card.
    {
        let g = "Exit Accounting"; let e: Option<&'static str> = None;
        v.push(F::new(g, e, "exit_reconcile_max_deviation", "Exit Reconcile Band", "decimal", true,
            "When the exchange rejects a sell because the shares are already gone, the profit or loss is taken from how much your collateral actually moved across the round trip. Trust it only if the exit price that implies lands within this distance of the bid showing at the time — a wider gap means something else moved collateral and the figure cannot be relied on, so the trade is booked with zero P&L rather than a guess. Raise it if genuine exits are being left unreconciled; lower it to be stricter.")
            .range(0.0, 0.50).step(0.01));
        // Filed here rather than under Global: an operator tuning how an exit
        // behaves looks at the exit card, and this applies to every viper's
        // exit, not to one strategy. The 1s minimum is also enforced in code
        // (`DynamicConfig::exit_retry_cooldown_secs_floored`), because the PATCH
        // path does not validate against this schema.
        v.push(F::new(g, e, "exit_retry_cooldown_secs", "Exit Retry Pace", "secs", true,
            "Seconds between one strategy's exit attempts. When a sell finds no liquidity the engine retries at the fresh bid after this pause. Lower it so a position on a collapsing book is retried sooner (each second of waiting on a fast-falling bid costs price); raise it if exits are hammering a thin book. Cannot go below 1s: below that the engine would resubmit against the same order-book snapshot many times a second.")
            .min(1.0).step(1.0).unit("s"));
        // [E113] Filed with the exit knob for the same reason: it is about how
        // close to a market's end the squadron still acts, on every viper.
        // 0 is the venue default; the 15 s minimum is enforced in code
        // (`DynamicConfig::entry_cutoff_secs_or`) because the PATCH path does
        // not validate against this schema.
        v.push(F::new(g, e, "entry_cutoff_secs", "Entry Cutoff", "secs", true,
            "Seconds before a market closes at which this squadron stops opening new positions on it. Exits, cancels and take-profits keep flowing right up to the close. 0 uses the venue's default: 60 seconds on Kalshi and on Polymarket International's 15-minute markets, 120 on Polymarket US, and the profile's entry floor (5 minutes on balanced) on Polymarket International's hourly markets. A script with its own minimum time to close still obeys this window, and a viper held by it shows the reason on its card. Cannot go below 15 seconds: the settlement index lags the order book by a few seconds and a stop cannot be expected to fill in a market's last moments, so a buy inside that window would have no exit.")
            .min(0.0).step(5.0).unit("s"));
    }

    {
        let g = "Order Book"; let e: Option<&'static str> = None;
        v.push(F::new(g, e, "obi_use_whole_book", "Use Whole-Book Depth", "bool", false,
            "Measure order-book imbalance across every price level instead of only the best bid and ask, in the entry gates and in the Maker's filled-position toxic check alike. The best price alone is often one or two contracts, so a ratio built from it swings wildly on trades that move nothing real: measured on Kalshi, the two readings disagreed about which way the book leaned 41% of the time, and roughly three in four crypto entry vetoes fired on a top-of-book reading the rest of the book contradicted. Turning this on makes the gates steadier but noticeably less likely to veto, so treat it as loosening a safety check — try it on one squadron and compare before applying it everywhere. The GBoost model is not affected; it keeps using best-price depth, which is what it was trained on.")
            );
    }

    {
        let g = "Deployment"; let e: Option<&'static str> = None;
        v.push(F::new(g, e, "deploy_max_days_to_close", "Max Days To Resolution", "secs", false,
            "Furthest-out market a Quick deploy will choose, in days. Browsing is not affected — the market list still shows everything, and you can always deploy a longer-dated market by picking it by hand. This only bounds the automatic choice. It matters because Kalshi structures politics and sports as multi-year futures, and the strategies available to those classes do not suit that horizon: Arbitrage locks your collateral until the market resolves, so a 2028 market ties it up for years to earn a few percent, and Maker rests quotes expecting them to fill and mean-revert within a session. Raise it if you want Quick deploy to consider longer-dated markets.")
            .range(1.0, 3650.0).step(1.0).unit("d"));
        v.push(F::new(g, e, "squadron_retire_linger_secs", "Retired Squadron Linger", "int", true,
            "How long a squadron the engine retired — its market closed, its Helm intents all resolved, its game \
             ended — stays in the squadron list before it is removed. Long enough to read why it ended; short \
             enough that a day of hourly retirements never piles up. A squadron you stand down yourself is \
             removed at once and does not wait on this.")
            .range(0.0, 86_400.0).step(60.0).unit("s"));
        v.push(F::new(g, e, "ultra_short_market_enabled", "Ultra-short Market", "bool", false,
            "Each crypto squadron also flies the venue's 15-minute market on its underlying, beside its hourly and \
             window markets, replacing it at every 15-minute close. Only vipers that declare the ultra-short market \
             trade it (today: script vipers set to Ultra-short); every built-in viper keeps its own market. Off: no \
             15-minute market is selected and no extra book is streamed. A venue that lists no 15-minute market for \
             the underlying leaves it empty, and those vipers say so on their cards."));
        v.push(F::new(g, e, "auto_deploy_politics", "Auto-Deploy Politics", "bool", false,
            "Keep a politics squadron running without waiting for you to deploy one. DRADIS picks \
             the highest-volume politics market inside the resolution horizon above, and replaces \
             it with a fresh one when that market closes. The squadron behaves exactly like one you \
             deployed by hand — same one-per-class rule, same entry in the deployment list. Turn \
             this off to decide for yourself when capital goes to work on the class; a squadron \
             already trading is left alone and runs to its market's close.\n\n\
             There is deliberately no equivalent switch for crypto: this venue's own rotation \
             loop already keeps a crypto squadron running and replaces its market every hour, so \
             seeding one here would produce a second crypto squadron competing with the first for \
             the same capital. Politics and sports have no such loop, which is why they need one.")
            );
        v.push(F::new(g, e, "auto_deploy_sports", "Auto-Deploy Sports", "bool", false,
            "Keep a sports squadron running without waiting for you to deploy one — see Auto-Deploy \
             Politics for how the selection and replacement work. This does not need an Odds API \
             key: the class trades Arbitrage and Maker off the venue's own book, and the Sports \
             Raptor is an additive signal that idles harmlessly when no key is set.")
            );
        v.push(F::new(g, e, "kalshi_sports_game_series", "Kalshi Sports Game Series", "string", true,
            "Kalshi only. The series the sports class looks in for a market, comma-separated — one \
             per league, each holding that league's game-winner markets (KXNFLGAME, KXMLBGAME, \
             KXATPMATCH). The sports slot on this venue is defined by this list: a market outside \
             it is never auto-deployed as sports, and when none of these series has an open game \
             the slot stays empty until one does. Only game series are accepted — every Kalshi game \
             series ends in GAME, MATCH or FIGHT — and anything else you enter is ignored with a \
             warning in the log, so the list cannot put a coaching or awards market in the slot. \
             The full catalog is at kalshi.com under each sport; the series ticker is in the URL.")
            .venues(VENUE_KALSHI));
        v.push(F::new(g, e, "event_market_retire_grace_secs", "Event Market Retire Delay", "secs", false,
            "How long a politics or sports squadron waits after its market closes before standing \
             itself down, in seconds. Standing down is what frees the class: DRADIS runs one \
             squadron per class and the auto-deploy seeder skips a class while a squadron for it \
             is still live, so a squadron that lingers on a resolved market blocks every fresh \
             market behind it.\n\n\
             \"Closes\" means either of two things, and the venue's word wins. The market's stated \
             close time is one; the venue no longer accepting orders on it is the other, and \
             DRADIS asks the venue every minute. That second check is what actually retires a \
             sports squadron: Polymarket dates a match market a week after the game, so the \
             book is gone days before the stated close. A stated close that has passed on a \
             market the venue still accepts orders on does not retire anything. The delay exists \
             because a closure can be a pause — a delayed game, a brief hold — and a market can \
             still print a late trade around its close.\n\n\
             A squadron still holding a position ignores this entirely — it keeps patrolling so \
             its exits keep evaluating, and retires once it is flat. Crypto squadrons never reach \
             this path; this venue's own loop rotates them onto the next market instead.")
            .range(0.0, 86_400.0).step(30.0).unit("s"));
        v.push(F::new(g, e, "sports_game_over_after_secs", "Sports Game Over After", "secs", true,
            "Seconds after kick-off before a sports squadron may judge its game OVER and stand down on that \
             alone, freeing the sports slot. The venue's open flag is not enough: Polymarket keeps a game \
             market open until formal resolution, hours or days after the final, and dates its close a week \
             out, so a finished game would otherwise hold the slot through the next slate (observed 2026-09-29: \
             a baseball game 3h40m past first pitch, book at 0.999/0.001, venue still open). Past this many \
             seconds, and only when the bookmaker board no longer carries a line for the game, the squadron \
             retires once the book has been absent, or priced as decided (see Sports Game Over Bid), for the \
             Event Market Retire Delay, or as soon as the Sports Raptor has recorded the venue's resolution. \
             The clock is only a floor and the book is the judge past it: a live game with a two-sided book is \
             never retired, whatever the clock says, so this sits near the length of an ordinary game rather \
             than past the longest one.").min(0.0).step(600.0).unit("s"));
        v.push(F::new(g, e, "sports_game_over_decided_bid", "Sports Game Over Bid", "price", true,
            "Best bid on either side at or above which a sports book reads as decided once the game is past \
             Sports Game Over After. A finished game leaves a residual bid on the winner near a dollar; a live \
             game, even late, trades inside it. Raise toward 1.00 to wait for the book to go fully one-sided.")
            .range(0.5, 1.0).step(0.005));
        v.push(F::new(g, e, "deploy_min_liquidity_usd", "Auto-Deploy Volume Floor", "usd", false,
            "Smallest 24-hour trading volume, in dollars, that an auto-deployed squadron may be \
             placed on. The seeder picks the busiest open market in its class; below this floor it \
             picks nothing and tries again on the next pass. That is deliberate: on a thin slate — \
             sports in the small hours, a quiet politics week — the busiest market can be one with \
             almost no book, and a squadron parked there quotes into nothing while looking busy. An \
             empty class slot is honest and refills on its own; a squadron on a dead market holds \
             the slot against every live market behind it.\n\n\
             The default matches the floor the Deploy browser applies, so the seeder chooses from \
             the same list you see. Raise it to make the seeder pickier and idle more often; lower \
             it if a class you care about is routinely left empty. Markets you deploy by hand are \
             not affected. On Polymarket US, which reports no volume, this has no effect.")
            .range(0.0, 1_000_000.0).step(100.0).unit("USD"));
        v.push(F::new(g, e, "position_quote_ttl_secs", "Position Quote Freshness", "secs", true,
            "How long a live price quote for an open position is reused before the venue is asked \
             again. This is what the Trade Log shows you when you are deciding whether to close a \
             position by hand, so it is a trade between freshness and how often DRADIS calls the \
             venue: a second request for the same position inside the window is answered from \
             memory rather than re-asked. It is not request pooling, so two people watching at \
             once can still both trigger a fetch, and at the default the dashboard's own poll \
             usually outruns the window on purpose, because a fresh price is the point. Raise it \
             if you are running many positions and do not need second-by-second prices.")
            .range(1.0, 300.0).step(1.0).unit("s"));
        v.push(F::new(g, e, "llm_max_output_tokens", "AI Reply Budget", "secs", true,
            "Token ceiling for one AI Advisor reply. It covers the whole response — the written \
             analysis and the structured recommendations the engine parses — and the \
             recommendations come last, so a budget that is too small does not shorten them, it \
             removes them: you get readable analysis and nothing to approve. If the advisor keeps \
             reporting analysis with no recommendations, raise this.")
            .range(500.0, 8000.0).step(100.0).unit("tok"));
    }

    {
        // No shared "Raptor Polling" group: a Raptor's knobs belong to that Raptor,
        // because the Setup panel now renders them on its card via `settings_group`
        // in `RAPTOR_SOURCES`. One pooled group could only be rendered under some
        // heading belonging to no Raptor at all, which is how the sports ledger's
        // settings ended up filed as engine-wide switches.
        let sports = "Sports Raptor";
        let e: Option<&'static str> = None;

        // Free-text provider identifiers. These have no min/max because the
        // valid set belongs to the upstream API, not to DRADIS — the value is
        // passed through to the provider verbatim. A wrong one does not error
        // loudly: an unknown region yields no bookmakers, and an unknown tour
        // filter returns an empty match list that reads as a healthy quiet
        // period. The descriptions carry that warning, since it is the only
        // guard rail these fields have.
        v.push(F::new(sports, e, "sports_odds_regions", "Sports Regions", "string", true,
            "Comma-separated bookmaker regions for the odds query: us, us2, uk, eu, au. ⚠️ Not validated — an unrecognized region returns no bookmakers."));
        // The ledger's fields sit in the "Sports Raptor" group, which Setup renders
        // on The Odds API card: this switch and any other basic field on the card
        // face, the advanced ones behind a collapsed link (`RaptorSettings`).
        v.push(F::new(sports, None, "sports_ledger_enabled", "Enabled", "bool", false,
            "Record the sportsbook consensus against the venue's prices for every matched sports moneyline, and each market's resolution. This fills the bookmaker board every sports Viper reads, and the sports squadron is only deployed onto a game the board can price: with this off there is no sports squadron. While on, it owns The Odds API budget. Enable it on ONE DRADIS instance per Odds API key: each instance budgets as if it had the whole quota."));
        v.push(F::new("FairValue", None, "enable_sports_fairvalue", "Sports Lane", "bool", false,
            "Let FairValue price a sports moneyline from the bookmaker consensus instead of its crypto model, which needs a strike, an oracle and a volatility estimate a game does not have. Needs the Sports Line Ledger on and an Odds API key: without a line the viper simply idles. Off by default because the favorite-side hypothesis is still gathering its sample.").classes(&["sports"]));
        v.push(F::new("FairValue", Some("enable_sports_fairvalue"), "sports_fairvalue_min_edge", "Sports Min Edge", "price", true,
            "Smallest consensus-minus-ask gap FairValue will enter a sports market on. Polymarket sits AT consensus pre-game on average (mean gap under a cent), so a small number here does not mean more trades, it means acting on noise.").classes(&["sports"]));
        v.push(F::new("Sports Lines", None, "sports_line_max_age_secs", "Max Line Age", "int", true,
            "A board line older than this is not acted on by any consumer. The odds are read on a snapshot schedule, not continuously, so a line minutes old describes a different game state."));
        v.push(F::new("Sports Lines", None, "sports_line_min_books", "Min Books", "int", true,
            "Fewest bookmakers behind a consensus a consumer will act on. A two-book consensus is one book's opinion plus a de-vig artifact: books quoting identical odds de-vig differently because their overrounds differ."));
        v.push(F::new("Maker", Some("enable_maker"), "sports_maker_max_dispersion", "Sports Max Dispersion", "price", true,
            "Maker will not quote a game whose books disagree by more than this (highest minus lowest book probability). A wide line is a soft line: the books themselves do not know the price, so a passive quote is likelier to be picked off than filled.").classes(&["sports"]));
        v.push(F::new("FairValue", Some("enable_sports_fairvalue"), "sports_fairvalue_min_consensus", "Sports Favorite Floor", "price", true,
            "Smallest bookmaker consensus a sports FairValue entry will buy. The pre-registered hypothesis is favorite-side only (0.55 and above); the longshot side is its declared negative control, and the de-vig method inflates consensus exactly there, so cheap outcomes show an 'edge' that is an artifact. Setting this below 0.55 trades outside the hypothesis the evidence is being gathered for.").classes(&["sports"]));
        // ── Anchor (hourly crypto, market-anchored gamma) ────────────────────
        // MUST equal the Control Tower card name in `VIPER_DEFS` (see Bookline).
        {
            let g = "Anchor"; let e = Some("anchor_enabled");
            v.push(F::new(g, e, "anchor_enabled", "Enabled", "bool", false,
                "Run the Anchor viper. It takes the index level from the market's own price (a rolling median of the \
                 level the YES mid implies, one to ten minutes back) and the move from the oracle feed since then, \
                 prices the hourly contract through its gamma, and buys the cheap side at the ask when that fair \
                 clears it by the Min Edge net of fee, holding to settlement with no exit order. Trades the way every \
                 viper does: simulated while the instance is in ghost mode, real orders otherwise. Each fill's model \
                 reading goes to the Anchor ledger as well, which is the record the strategy is judged on. Ships off.").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_record_only", "Record Only", "bool", false,
                "Send no buy orders. Anchor keeps running and writes each entry it would have made to its own ledger, at \
                 the ask it saw, scored as held to settlement; the card shows the running result. Its other records \
                 continue. A position already open is still managed: its take-profit, if on, can sell it. A recorded \
                 entry assumes the order would have filled, ignores the take-profit, and is written even when the \
                 exposure cap or the daily loss limit would have stopped a trade. Set it on each squadron: a new \
                 squadron starts from the instance's own settings. The other vipers are not touched.").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_favorite_mode", "Buy the Favorite", "bool", false,
                "Replace Anchor's entry rule. Late in the hour it buys the favorite and holds it to settlement: \
                 by default the side priced from $0.80 to just under $0.95 with 15 minutes left. Contracts, Max Exposure, Record Only and the daily loss \
                 limit still apply; Anchor's other price band, edge, strike distance, volatility, dwell and exit settings do not. \
                 A win earns 5 to 20 cents a contract and a loss costs 80 to 95. Tested on Kalshi Bitcoin prices only, \
                 without real fills. Set it on each squadron.").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_favorite_min_price", "Favorite: Min Price", "price", false,
                "Lowest price Buy the Favorite pays. 0.80 is the tested value; 0.60 to 0.80 narrowly failed the same \
                 test.").range(0.50, 0.99).step(0.01).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_favorite_max_price", "Favorite: Max Price", "price", false,
                "Buy the Favorite refuses prices at or above this. 0.95 is the tested value. The higher the price, the \
                 less a win pays and the more wins one loss takes back.").range(0.50, 0.99).step(0.01).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_favorite_minutes_left", "Favorite: Minutes Left", "int", false,
                "How many minutes before the hour closes Buy the Favorite buys. It tries for half a minute from then. 15 \
                 is the tested value.").range(3.0, 55.0).step(1.0).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_contracts", "Contracts", "decimal", false,
                "Contracts per entry. The research measured ten per signal minute; the ask must show at least this \
                 much size or the entry is refused.").min(1.0).step(1.0).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_exposure_usdc", "Max Exposure", "usd", false,
                "Ceiling on the viper's unsettled notional: every fill counts from the moment it is bought until its \
                 market settles, so a hold from the previous hour still occupies the cap in the next.").min(0.0).step(1.0).unit("USDC").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_edge", "Min Edge", "price", false,
                "Required fair minus ask minus the taker fee at that ask, in probability points. Four cents is where \
                 the backtest's buy candidates turned positive while the prints it called expensive lost.").range(0.0, 0.5).step(0.005).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_z", "Max Strike Distance", "decimal", true,
                "Furthest the anchored level may sit from the strike, in sigmas of the remaining window. Inside half a \
                 sigma the record was strongest; beyond one it went negative, because a far-from-strike contract has \
                 little gamma left for the feed's move to act on.").range(0.1, 3.0).step(0.1).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_z", "Min Strike Distance", "decimal", true,
                "Nearest the anchored level may sit to the strike, in sigmas of the remaining window. At the strike the \
                 model says 0.50 for both sides whatever the anchor reads, so any discount there is the market's \
                 directional view, not the model's; the first three live entries under 0.07 all lost. Zero disables \
                 the gate.").range(0.0, 1.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_basis_sigmas", "Max Anchor Offset", "decimal", true,
                "Largest offset between the market's implied level and the feed the model will trade on, in sigmas of \
                 the anchor's own sample window (about $80 on a 23% tape). The offset is normally tens of dollars; a \
                 window sigma or more means the feed moved inside the sample window and the market lagged, so the anchor \
                 is the lag and the model would fade the move (the 2026-10-23 $124 offset, 1.5 window sigmas, after a \
                 $211 rally). Each ledger row records the offset, the samples' spread and the feed's range over the \
                 window for review. Zero disables the gate.").range(0.0, 3.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_entry_price", "Min Entry Price", "price", true,
                "Lowest ask the lane will buy. Below 0.20 the fee is a large share of the price and the inverse-normal \
                 reading behind the anchor is at its noisiest.").range(0.01, 0.99).step(0.01).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_entry_price", "Max Entry Price", "price", true,
                "Asks at or above this are refused. The edge lived on the cheap side: 0.20 to 0.40 was best, 0.40 to 0.60 \
                 positive, above 0.60 flat to negative.").range(0.01, 0.99).step(0.01).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_secs_to_close", "Min Time To Close", "secs", true,
                "No entry inside this many seconds of the close. Default 1200 (minute 40) since 1.8.6, 300 (minute 55) \
                 before: the research put the edge in minutes 30 to 45, and on 109 live Kalshi BTC trades the entries \
                 with under 1200 s left made -$4.68 over 31 trades against +$29.05 over 78 for the earlier ones.").min(0.0).step(30.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_secs_to_close", "Max Time To Close", "secs", true,
                "No entry earlier than this many seconds before the close. Before minute 30 the anchor is young and \
                 the record was negative; minutes 30 to 45 carried most of the edge.").min(60.0).step(60.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_age_secs", "Anchor Min Sample Age", "secs", true,
                "A basis sample younger than this is not yet part of the anchor: the whole point is to compare the \
                 feed's move against where the market priced the level a little while ago.").min(0.0).step(10.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_age_secs", "Anchor Max Sample Age", "secs", true,
                "A basis sample older than this drops out of the anchor; it describes a different state of the \
                 hour.").min(60.0).step(30.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_samples", "Anchor Min Samples", "int", true,
                "Fewest basis samples in the age band before the anchor is readable. A median of a handful of \
                 samples is a guess, and the viper holds instead.").min(1.0).step(1.0).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_min_span_secs", "Anchor Min Span", "secs", true,
                "The samples behind the anchor must stretch over at least this long, so one burst of prints cannot \
                 set the level by itself.").min(0.0).step(30.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_obi_adverse_block", "OBI Adverse Block", "decimal", true,
                "Refuse the entry when the book on the side being bought is this offer-heavy. OBI = (bid depth − ask \
                 depth) / total; −1.0 is an all-offer book with no bid support.").range(-1.0, 0.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_vol_annualized", "Max Realized Vol", "decimal", false,
                "The regime gate. Trailing-hour realized volatility of the oracle, annualized (0.35 = 35%), above which \
                 the viper holds. Below this the anchored model's buys won and its control lost on both venues studied; \
                 above it the model was noise on Polymarket International and inverted on Kalshi, because a fast tape is \
                 repriced by the market faster than a one-to-ten-minute anchor can follow. This is the number that makes \
                 Anchor a sideways-regime viper.").range(0.05, 2.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_max_adverse_drift_pct", "Max Adverse Drift", "decimal", false,
                "A drift gate, off by default (0). The oracle's move over the trailing hour as a fraction of its price \
                 (0.0030 = 0.30%), beyond which the viper does not buy the side that move ran against: no YES after a \
                 fall of more than this, no NO after a rise. On the production record the rule paid in October and lost \
                 in November, so it ships as a dial with the drift written to every ledger row for a later test. The \
                 drift reads zero for the first ten minutes after an engine start, which leaves the gate open.").range(0.0, 0.05).step(0.0005).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_entry_dwell_secs", "Entry Dwell", "secs", false,
                "Off by default (0). The side the entry rule picks must clear every gate on consecutive ticks for this \
                 many seconds before it is bought; any refusal, a gap in the ticks or the pick switching sides starts the \
                 count over. The gates read one tick: on 2026-12-12 the edge that admitted a losing entry was gone 13 \
                 seconds after the fill. Time Decay's Entry Dwell is the same discipline.").min(0.0).step(5.0).unit("s").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_exit_enabled", "Take Profit Exit", "bool", false,
                "Off: every fill is held to settlement, the posture the research chose (a resting take-profit erased \
                 the backtest's edge). On: a held position is sold at the bid, as a taker, when either trigger below \
                 fires and the sale is a profit net of both fees. A position that is never in profit still rides to \
                 settlement. Each ledger row records the best bid seen while held either way, so the two postures can \
                 be compared.").classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_take_profit_pct", "Take Profit At", "pct", false,
                "Sell once the gain on the cost (entry plus entry fee), net of the exit fee, reaches this: 0.50 is \
                 +50%, a 0.30 entry sold at about 0.49; 1.00 is +100%, sold at about 0.62. Zero turns this trigger \
                 off and leaves only the fair-value trigger. Entered as a percentage in the Control Tower: 50 is +50%.").range(0.0, 5.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "anchor_exit_fair_edge", "Exit Over Fair Value", "price", true,
                "The fair-value trigger: sell when the bid, net of the exit fee, is at least the model's live fair \
                 value for the held side plus this margin, i.e. the market pays more than the model thinks the \
                 contract will settle at. Needs a readable anchor; late in the hour, deep in the money, the last \
                 readable anchor is used. 1.00 (the default since 1.8.6) switches this trigger off, since a bid can never \
                 pay a full dollar over the model's value, and the dial sells on the take-profit alone; 0.02 sold \
                 range-week holds well below what settlement paid.").range(-0.10, 1.00).step(0.005).classes(&["crypto"]));
        }
        // ── [E132] Closing Sniper (15-minute crypto, hold to settlement) ─────
        // MUST equal the Control Tower card name in `VIPER_DEFS` (see Bookline).
        {
            let g = "Closing Sniper"; let e = Some("sniper_enabled");
            v.push(F::new(g, e, "sniper_enabled", "Enabled", "bool", false,
                "Run the Closing Sniper on each crypto squadron's 15-minute market. In the last few minutes it buys the \
                 side the market already prices near certain, once that side's bid has held high for a while, and holds \
                 it to settlement (Sell On Strike Cross can sell earlier). A win earns the few cents between the price and $1, less the fee; \
                 a loss costs the whole stake, so one loss can undo dozens of wins. The market prices these favorites \
                 close to fairly: treat it as a way to watch a viper work, not as an edge. Trades the way every viper \
                 does: simulated while the instance is in ghost mode, real orders otherwise. Needs Ultra-short Market \
                 on (Polymarket US lists no 15-minute markets, so it idles there).").classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_contracts", "Contracts", "decimal", false,
                "Contracts per entry: whole contracts on Kalshi and Polymarket US, at least 5 shares on Polymarket \
                 International. The ask must show at least this many or the entry waits. A loss costs about this many \
                 dollars.").range(1.0, 1000.0).step(1.0).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_max_exposure_usdc", "Max Exposure", "usd", false,
                "Ceiling on this squadron's open sniper cost until settlement. Contracts times the price is one \
                 position; the default allows one at a time.").min(0.0).step(1.0).unit("USDC").classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_min_ask", "Min Price", "price", false,
                "Lowest ask the favorite is bought at. Cheaper favorites lose more often: the price is the market's own \
                 estimate of the chance it wins.").range(0.50, 0.99).step(0.005).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_max_ask", "Max Price", "price", false,
                "Highest ask the favorite is bought at. Above it a win pays too little to cover the fee and the \
                 occasional loss.").range(0.50, 0.99).step(0.005).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_hold_floor", "Hold Floor", "price", true,
                "The favorite's bid must stay at or above this, without a break, for the Hold Time before a buy, so \
                 a brief spike to the band does not count.").range(0.50, 0.99).step(0.01).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_hold_secs", "Hold Time", "secs", true,
                "How long the favorite's bid must have held at or above the Hold Floor (default 30 s on Polymarket \
                 International, where a favorite crosses the band in under a minute; 120 s elsewhere). 0 buys the \
                 first tick in the band.").range(0.0, 900.0).step(5.0).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_window_secs", "Entry Window", "secs", false,
                "Entries only in this many seconds before the 15-minute market closes (default 600 s on Polymarket \
                 International, where a settled favorite is priced past the band early; 300 s elsewhere). The \
                 instance's entry cutoff (60 s by default) still stops entries in the final minute.").range(30.0, 900.0).step(10.0).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_min_z", "Min Strike Distance", "decimal", false,
                "Skip a buy unless the price is at least this many expected moves past the strike on the favorite's \
                 side. An expected move is how far the price typically travels in the time left. 0 (the default) \
                 turns this off. 2.25 is the level under test; it refuses most buys, and has not been shown to improve \
                 results. It makes a loss rarer, not smaller: a position held to settlement still loses its whole cost. Needs about 40 minutes of prices after an engine restart: until then \
                 a floor above 0 refuses every buy.").range(0.0, 6.0).step(0.05).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_z_recent_vol", "Count Recent Swings", "bool", false,
                "For Min Strike Distance: size the expected move by the last ten minutes when they were choppier than \
                 the last hour, which makes the floor stricter in a sudden swing. Off uses the last hour alone. Does \
                 nothing while Min Strike Distance is 0.").classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_z_hold_secs", "Strike Distance Hold", "secs", false,
                "For Min Strike Distance: how long the distance must have stayed at or above the minimum, without a \
                 break, before a buy, so a momentary price tick does not count (default 10 s). A longer hold refuses \
                 more buys. 0 buys the first moment it clears. Does nothing while Min Strike Distance is 0.")
                .range(0.0, 120.0).step(1.0).classes(&["crypto"]));
            v.push(F::new(g, e, "sniper_exit_on_cross", "Sell On Strike Cross", "bool", false,
                "Sell a held position when the price crosses the strike against it while its bid is between 0.50 and \
                 0.90, instead of holding to settlement. It can cut a full loss to roughly half, but it also sells \
                 some positions that would have won, and in testing the two about canceled out: treat it as \
                 insurance. A fast move can pass 0.50 before the sale, and then the position is held. A market sold this way is not bought again. Off (the default) holds every position to settlement.").classes(&["crypto"]));
        }
        // ── Bookline (sports, maker-first, ghost-only) ────────────────────────
        // MUST equal the Control Tower card name in `VIPER_DEFS`: both ViperCard and
        // the advanced modal filter on `group === viper.name`, so "Bookline Viper"
        // matched neither and every Bookline knob rendered nowhere at all.
        let bl = "Bookline";
        v.push(F::new(bl, None, "bookline_enabled", "Enabled", "bool", true,
            "Run Bookline. It rests a post-only bid under the bookmaker consensus on one side of a sports \
             moneyline and holds to fee-free settlement, which is the only way these books can be traded: a \
             taker at mid needs the true probability to beat mid by about 1.75 points just to cover the fee, \
             and pre-game the consensus sits within about 0.6 points of mid. A maker resting at the bid needs \
             -0.69 points, because it collects the half-spread and the venue's rebate. Ships off, and simulated \
             only: real money is gated on the simulated record."));
        v.push(F::new(bl, None, "bookline_base_edge", "Base Edge", "price", true,
            "How far under the consensus the bid must sit when the game is far away, in probability points. \
             Relaxes toward the Min Edge as kick-off approaches, because there is less time for the line to \
             move against a resting bid before it fills."));
        v.push(F::new(bl, None, "bookline_min_edge", "Min Edge", "price", true,
            "Floor on the required edge however close kick-off is. Below this the trade is not worth the \
             adverse-selection risk of leaving a bid on the book."));
        v.push(F::new(bl, None, "bookline_edge_taper_secs", "Edge Taper", "secs", true,
            "Seconds to kick-off at which the full Base Edge is demanded; inside this window the requirement \
             tapers toward Min Edge.").min(60.0).step(60.0).unit("s"));
        v.push(F::new(bl, None, "bookline_drift_mult", "Drift Penalty", "decimal", true,
            "Extra edge demanded per point-per-hour of consensus movement. A line that is travelling keeps \
             travelling, and a bid resting under a moving line is picked off from the direction of travel. \
             0 ignores line velocity."));
        v.push(F::new(bl, None, "bookline_min_consensus", "Favorite Floor", "price", true,
            "Smallest consensus Bookline will buy. Proportional de-vig inflates consensus on longshots — \
             measured at about +1.55 points under $0.10 against -1.69 points above $0.90 — so a rule that \
             buys wherever consensus beats the bid fires almost only on cheap outcomes and its record measures \
             the de-vig rather than the bookmakers' information. Lowering this below the FairValue floor trades \
             outside the pre-registered hypothesis."));
        v.push(F::new(bl, None, "bookline_min_books", "Min Books", "int", true,
            "Fewest bookmakers behind a consensus worth quoting against. A one-to-three book consensus is one \
             bookmaker's opinion.").min(1.0).step(1.0));
        v.push(F::new(bl, None, "bookline_max_dispersion", "Max Dispersion", "price", true,
            "Widest book disagreement Bookline will quote into. Wide dispersion is news in flight, and a \
             resting bid is the wrong side of news."));
        v.push(F::new(bl, None, "bookline_max_feed_age_secs", "Max Feed Age To Quote", "secs", true,
            "Oldest consensus Bookline will PLACE a bid against. This governs entry only; what withdraws a bid \
             already resting is Max Feed Age To Hold, which is deliberately looser.").min(30.0).step(30.0).unit("s"));
        v.push(F::new(bl, None, "bookline_pull_feed_age_secs", "Max Feed Age To Hold", "secs", true,
            "Oldest consensus that still leaves an already-resting bid in the book. Committing new capital \
             demands a current line, but a bid resting at a price that WAS current when placed is not made \
             wrong by the feed going quiet, and sharing one threshold with entry capped a quote's life at the \
             entry bar -- far too short for a passive maker to be crossed, which turned the pre-game window \
             into a sequence of pulls. Keep this comfortably above the widest gap in the sports ledger's \
             snapshot schedule. Setting it below Max Feed Age To Quote has no effect: that value is the \
             floor, since quoting and pulling on the same tick would only churn the book.")
            .min(30.0).step(60.0).unit("s"));
        v.push(F::new(bl, None, "bookline_pull_on_adverse_drift", "Pull On Adverse Drift", "price", true,
            "How far the consensus may move AGAINST a resting bid before it is pulled, in probability points. \
             A cancel is free, so this is deliberately trigger-happy: the asymmetry between an unfilled pull \
             and an adversely-selected fill is the whole reason this viper can work."));
        v.push(F::new(bl, None, "bookline_pull_before_start_secs", "Pull Before Kick-off", "secs", true,
            "Stop quoting and pull any resting bid this many seconds before kick-off. The bookmaker feed goes \
             stale the moment a game starts, and in-play is a different instrument.").min(0.0).step(60.0).unit("s"));
        v.push(F::new(bl, None, "bookline_trade_size_usdc", "Trade Size", "usd", true,
            "Notional per market.").min(0.0).step(1.0).unit("USDC"));
        v.push(F::new(bl, None, "bookline_max_exposure_usdc", "Max Exposure", "usd", true,
            "Ceiling on total Bookline notional across every sports market.").min(0.0).step(1.0).unit("USDC"));
        v.push(F::new(bl, None, "bookline_max_open_markets", "Max Open Markets", "int", true,
            "Most markets Bookline may hold at once. This is the cap that matters: sports positions correlate \
             only by sport and each resolves as a coin flip at whatever probability was paid, so a dozen small \
             bets is a different risk from one large one.").min(1.0).step(1.0));
        v.push(F::new(bl, None, "bookline_resting_tp_edge", "Take Profit Edge", "price", true,
            "Edge above consensus for the resting take-profit ask. Settlement is the plan and it is fee-free; \
             this is the bonus when the market will pay the consensus plus an edge before the game starts."));

        // Helm: the operator's own position, entered from an acknowledged intent
        // and exited by the posture the intent states. No entry gates of its own
        // beyond these risk controls, which is the point.
        let hi = "Helm Instance";
        v.push(F::new(hi, None, "helm_enabled", "Enabled", "bool", false,
            "Kill switch for the one path that spends on the operator's say-so. Instance-wide: off freezes every \
             Helm squadron at \"intent acknowledged\", no entry is placed and no intent is touched. Exits on a \
             position already held keep running — a switch that stranded a position would be worse than one that \
             did nothing."));
        v.push(F::new(hi, Some("helm_enabled"), "helm_live_enabled", "Live Orders", "bool", false,
            "May Helm place real orders? Ships off. Instance-wide: one switch arms every Helm squadron, present \
             and future. A squadron in Simulation Mode enters and exits on paper regardless; with the instance live \
             and this off, every Helm entry is refused with \"live orders off\" and the intent waits. Turn it on \
             deliberately, here, before taking the helm."));
        v.push(F::new(hi, Some("helm_enabled"), "helm_max_open_intents", "Max Open Intents", "int", false,
            "Most intents that may be open (not closed or superseded) across every Helm squadron at once. \
             Enforced when an intent is created. Two is a conviction; ten is a habit.")
            .min(1.0).step(1.0));

        // [E148] External Orders. The key and the use of the limits are on its
        // own panel in Setup, which renders these fields too.
        let xo = "External Orders";
        v.push(F::new(xo, None, "external_orders_enabled", "Enabled", "bool", false,
            "Let your own software send orders through DRADIS. It needs a key first. Your software decides what to \
             trade and when to get out: DRADIS never sells a position it opened, except when you use Close Now. \
             A market is either a viper's or your software's, never both: your order is refused while a viper is in \
             the market, and no viper enters a market your software is in. Your software's losses count toward the \
             vipers' daily loss limit, but that limit never stops your software. Turning this off refuses new buys \
             at once; sells still work."));
        v.push(F::new(xo, Some("external_orders_enabled"), "external_max_order_usdc", "Largest Order", "usd", false,
            "The most one order from your software may cost, before fees.").range(0.0, 1_000_000.0).step(1.0).unit("USDC"));
        v.push(F::new(xo, Some("external_orders_enabled"), "external_max_open_usdc", "Most Open At Once", "usd", false,
            "The most your software's positions and unfinished buys may cost together. The daily loss limit does not \
             stop your software, so this and the account's balance are what bound it.").range(0.0, 10_000_000.0).step(1.0).unit("USDC"));
        v.push(F::new(xo, Some("external_orders_enabled"), "external_max_orders_per_min", "Orders Per Minute", "int", false,
            "How many buys your software may send in a minute. Sells have the same allowance of their own. The venue's \
             request limits are shared with your vipers.").range(1.0, 300.0).step(1.0));

        // [E91] Capital auto-scaler.
        let ca = "Capital Auto-Scaler";
        let ce = Some("autoscale_enabled");
        v.push(F::new(ca, None, "autoscale_enabled", "Enabled", "bool", false,
            "Scale each viper's entry size by its own return on capital in its own squadron: larger while it \
             makes money on what it risks, smaller while it loses. Exits are never scaled. Instance-wide; ships off."));
        v.push(F::new(ca, ce, "autoscale_max_multiplier", "Max Multiplier", "decimal", false,
            "Largest factor an entry can be scaled up by, reached at the Full-Scale Return. 1 turns scaling up off.")
            .range(1.0, 5.0).step(0.1));
        v.push(F::new(ca, ce, "autoscale_min_multiplier", "Min Multiplier", "decimal", false,
            "Smallest factor an entry can be scaled down to, reached at the Full-Scale Return negative. 1 turns \
             scaling down off. Never below the venue's minimum order size.")
            .range(0.0, 1.0).step(0.05));
        v.push(F::new(ca, ce, "autoscale_max_order_usdc", "Max Scaled Order", "usd", false,
            "Global limit: a scaled-up entry never costs more than this (both legs of a pair together); 0 means no \
             entry is ever scaled up. It never shrinks a viper's own order; it only stops growth. Each viper's own \
             Max Exposure (its runtime setting, counting what it already holds) also applies.")
            .min(0.0).step(1.0).unit("USDC"));
        v.push(F::new(ca, ce, "autoscale_full_scale_return", "Full-Scale Return", "pct", true,
            "Return on capital (realized P&L ÷ dollars risked over the lookback) at which the multiplier reaches \
             its max (or, negative, its min). Linear between. 0.10 = +10%.")
            .range(0.01, 1.0).step(0.01));
        v.push(F::new(ca, ce, "autoscale_min_trades", "Min Trades", "int", true,
            "Closed trades a viper needs in a squadron before its size moves at all. Below this it trades at 1×.")
            .min(1.0).step(1.0));
        v.push(F::new(ca, ce, "autoscale_lookback_trades", "Lookback Trades", "int", true,
            "How many of the viper's most recent closed trades in the squadron the return is measured over.")
            .min(1.0).step(1.0));

        let hm = "Helm";
        v.push(F::new(hm, Some("helm_enabled"), "helm_max_exposure_usdc", "Max Exposure", "usd", false,
            "Ceiling on total Helm notional (entry price × shares) across EVERY Helm squadron on this instance. \
             Helm squadrons share one session and one position map, so this is the sum over all of them, and \
             it composes with the wallet's collateral gate, which every entry also passes.")
            .min(0.0).step(1.0).unit("USDC"));
        v.push(F::new(hm, Some("helm_enabled"), "helm_fee_verdict_enforce", "Fee Verdict Blocks", "bool", false,
            "Does a fee-dominated verdict REFUSE the entry, or only record itself? Ships on. Through phase 1 \
             the verdict recorded and nothing acted on it: a time-limit intent entered at $0.1500 and exited \
             flat at $0.1500, and the whole loss was the venue fee. Turning this off returns to recording \
             only, which is worth doing to study a rule, not to get an entry past it."));
        v.push(F::new(hm, Some("helm_fee_verdict_enforce"), "helm_fee_max_ratio", "Max Fee Share of Target", "pct", true,
            "Most of a stated profit target that fees may eat. Applies where a target exists — a take-profit, \
             or the distance to $1.00 when holding to settlement. At 40% a trade must keep three fifths of \
             what it aims for.")
            .min(0.0).step(1.0));
        v.push(F::new(hm, Some("helm_fee_verdict_enforce"), "helm_fee_max_notional_pct", "Max Fee of Notional, No Target", "pct", true,
            "Most of notional the round trip may cost when the posture names NO price target — a stop or a \
             time limit alone. There is no target to take a ratio of, so the round trip IS the hurdle the \
             conviction must clear. A taker leg costs rate × (1 − price), so this binds on cheap longshots: \
             at the 0.07 intl rate a taker round trip is 11.9% of notional at $0.15 against 1.5% at $0.89. \
             At 5% a targetless taker entry below about $0.64 is refused ($0.58 on US at 0.06). A resting \
             entry pays one leg, not two, so it is refused below about $0.29. The answer is to name a \
             take-profit or hold to settlement, not to raise this.")
            .min(0.0).step(0.5));
        v.push(F::new(hm, Some("helm_enabled"), "helm_entry_window_secs", "Entry Window", "int", true,
            "How long a working entry may go unfilled before the intent is closed as missed and the operator \
             is told. A taker that misses re-fires inside the window, paced by the venue sync; a resting bid \
             is pulled at its end.")
            .min(10.0).step(10.0).unit("s"));
        v.push(F::new(hm, Some("helm_enabled"), "helm_min_secs_to_close", "Min Secs To Close", "int", true,
            "No entry inside this many seconds of the market's close. A position opened at the bell can be \
             managed by nothing but settlement.")
            .min(0.0).step(10.0).unit("s"));
        v.push(F::new(hm, Some("helm_enabled"), "helm_critique_timeout_secs", "Critique Timeout", "int", true,
            "How long the LLM critique of a new intent may take. Past this the intent records the critique as \
             unavailable and acknowledgement proceeds: the critique advises, it never blocks and never delays. \
             It is given the thesis, the probability, the horizon, the falsification condition, the market's name \
             and the current price — no Raptor state — so it reads the reasoning rather than the market.")
            .min(3.0).step(1.0).unit("s"));
        v.push(F::new(hm, Some("helm_enabled"), "helm_calibration_min_resolved", "Calibration Min Resolved", "int", true,
            "How many intents must have resolved (closed after holding a position) before any calibration figure \
             is shown. Below it everything is recorded and nothing is displayed: a handful of probabilities invites \
             a claim the sample cannot support. Thirty is defensible; ten is not.")
            .min(1.0).step(1.0));
        v.push(F::new("FairValue", Some("enable_sports_fairvalue"), "sports_fairvalue_max_dispersion", "Sports Max Dispersion", "price", true,
            "Widest book disagreement (highest minus lowest book probability) a sports FairValue entry will accept. A wide line is a soft line: if the books do not agree what the game is worth, neither does the consensus derived from them.").classes(&["sports"]));
        v.push(F::new("FairValue", Some("enable_sports_fairvalue"), "sports_fairvalue_settle_hold", "Sports Hold To Settlement", "bool", true,
            "Hold a sports position to settlement rather than stopping it out on price. The evidence being gathered is for a hold-to-settlement thesis, so a percentage stop measures a different strategy: a 0.70 favorite dipping to 0.60 on one bad drive is a 14% mark against a position the thesis says to hold. The catastrophic floor stays armed as insurance against a stale line.").classes(&["sports"]));
        v.push(F::new("FairValue", Some("enable_sports_fairvalue"), "sports_fairvalue_catastrophic_armed", "Sports Catastrophic Floor", "bool", true,
            "Keep the catastrophic floor armed on a sports position. The hypothesis being measured is hold-to-settlement with no stop at all, so a run that means to reproduce it exactly can disarm even this. Left on by default: a line that goes stale mid-game is the case the floor exists for.").classes(&["sports"]));
        v.push(F::new(sports, None, "sports_ledger_leagues", "Leagues", "string", true,
            "Comma-separated code=sport_key pairs mapping Polymarket's league code (Gamma /sports, e.g. mlb, fl1) to The Odds API sport key (e.g. baseball_mlb). Discovery is free; only snapshots cost credits. ⚠️ Not validated — an unknown code or key simply matches no games."));
        v.push(F::new(sports, None, "sports_ledger_snapshot_offsets_mins", "Snapshot Offsets", "string", true,
            "Snapshot times in minutes relative to each game's start, comma-separated (negative = before kickoff). One Odds API call covers every game of a sport, so games starting close together share a snapshot. Each added offset costs roughly one more credit per active sport-day. \
             \
             The spacing here IS the cadence: the snapshot and coalesce windows are derived from the tightest gap in this list, so two adjacent offsets can no longer be swallowed by a fixed 30-minute window as they once were. Keep the pre-game gaps at or under Bookline's Max Feed Age To Quote (default 10 minutes) or that viper will read the line as stale and refuse for most of the window — a schedule with 45- and 60-minute pre-game holes leaves it able to quote only a few minutes in every hour. Positive offsets snapshot after kick-off, which is research data only: no viper trades in play."));
        v.push(F::new(sports, None, "sports_ledger_credit_reserve", "Credit Reserve", "int", true,
            "Odds API credits the ledger never spends into. The rest of the month's credits are spread evenly over the days until the quota resets.")
            .min(0.0).step(5.0));
        v.push(F::new(sports, None, "sports_ledger_quota_reset_day", "Quota Reset Day", "int", true,
            "Day of the month (UTC) your Odds API quota resets, shown on your account page. Days after the 28th are treated as the 28th.")
            .range(1.0, 28.0).step(1.0));
        // ── Bookline board lane (instance-wide, simulated) ────────────────────
        //
        // Global, not on the Bookline card: `scope_for_group("Bookline")` is
        // Squadron, so that card patches the squadron row and says so ("Changes
        // here only affect this squadron"), while this lane reads the global row.
        // Deployed with only its switch and cap exposed, the lane sat on
        // compile-time defaults with no way to move them: an operator lowering
        // Base Edge on the Bookline card changed the squadron lane and nothing
        // else. Every parameter that decides a board-lane quote, pull or fill is
        // mirrored here under its own key. Trade size is not: the lane holds no
        // capital and its return is per share, so shares are bookkeeping.
        let bb = "Bookline Board Lane";
        v.push(F::new(bb, None, "bookline_board_lane_enabled", "Enabled", "bool", false,
            "Run Bookline's quoting rule, simulated, against EVERY pre-game market on the bookmaker board using the ledger's own snapshots, not only the one market the sports squadron holds. Writes to the same simulated ledger under a separate lane and never places a venue order. Fills resolve at snapshot cadence (minutes apart), so its record is a conservative floor and is not like-for-like with the squadron lane. Needs the Sports Raptor on."));
        v.push(F::new(bb, None, "bookline_board_max_open_markets", "Max Open Markets", "int", true,
            "Most markets the board lane may hold simulated positions on at once. A sanity bound, not a risk control: nothing here is capital, and the Bookline card's own Max Open Markets would defeat the point of measuring the whole board.").min(1.0).step(1.0));
        v.push(F::new(bb, None, "bookline_board_base_edge", "Base Edge", "price", true,
            "Edge under the consensus the board lane demands when a bid has the full taper window left to rest. Starts equal to the Bookline card's Base Edge; move it here to try a different demand across the whole board. Measured on production: the best gap the market offered all evening was 0.0093 against a cheapest demand of 0.0113.").min(0.0).step(0.001));
        v.push(F::new(bb, None, "bookline_board_min_edge", "Min Edge", "price", true,
            "Floor on the board lane's required edge, reached exactly when the bid would be pulled and binding over the final stretch before it.").min(0.0).step(0.001));
        v.push(F::new(bb, None, "bookline_board_edge_taper_secs", "Edge Taper", "secs", true,
            "Seconds to kick-off at which the full Base Edge is demanded. Between here and Pull Before Kick-off the demand relaxes toward Min Edge as the square root of the time the bid has left to rest.").min(0.0).step(60.0).unit("s"));
        v.push(F::new(bb, None, "bookline_board_drift_mult", "Drift Penalty", "decimal", true,
            "Extra edge per point-per-hour of consensus velocity. A moving line is picked off from the direction of travel.").min(0.0).step(0.05));
        v.push(F::new(bb, None, "bookline_board_min_consensus", "Favorite Floor", "price", true,
            "Smallest consensus the board lane will buy. Proportional de-vig inflates consensus on longshots, so a lane that buys wherever consensus beats the bid measures the de-vig, not the book. Below 0.55 is outside the hypothesis the record is being gathered for.").range(0.0, 1.0).step(0.01));
        v.push(F::new(bb, None, "bookline_board_min_books", "Min Books", "int", true,
            "Fewest bookmakers behind a consensus the board lane will quote against.").min(1.0).step(1.0));
        v.push(F::new(bb, None, "bookline_board_max_dispersion", "Max Dispersion", "price", true,
            "Widest book disagreement (highest minus lowest book probability) the board lane will quote into. Wide dispersion is news in flight.").min(0.0).step(0.005));
        v.push(F::new(bb, None, "bookline_board_max_feed_age_secs", "Max Feed Age To Quote", "secs", true,
            "Oldest consensus, and oldest book snapshot, the board lane will PLACE a bid against. Entry only; what withdraws a bid is Max Feed Age To Hold. Keep this at or above the gap between the ledger's pre-game snapshot offsets or the lane can quote only in the minutes after each snapshot.").min(0.0).step(30.0).unit("s"));
        v.push(F::new(bb, None, "bookline_board_pull_feed_age_secs", "Max Feed Age To Hold", "secs", true,
            "Oldest consensus that still leaves a resting board-lane bid in the book. Never applied tighter than Max Feed Age To Quote.").min(0.0).step(60.0).unit("s"));
        v.push(F::new(bb, None, "bookline_board_pull_on_adverse_drift", "Pull On Adverse Drift", "price", true,
            "Consensus movement against a resting board-lane bid, in points from the consensus it was placed against, that pulls it.").min(0.0).step(0.005));
        v.push(F::new(bb, None, "bookline_board_pull_before_start_secs", "Pull Before Kick-off", "secs", true,
            "Seconds before kick-off at which the board lane stops quoting and pulls what rests. The free feed goes stale at kick-off and in-play is out of scope. This is also where the edge taper bottoms out at Min Edge.").min(0.0).step(60.0).unit("s"));
    }

    // ── Build caps narrow the declared range ─────────────────────────────────
    //
    // Three fields are re-clamped to a compile-time constant on every config
    // read, so a value above that constant is written but never honored. The
    // hand-written ranges above are the STRATEGY's bounds and are wider: the
    // schema said `time_decay_max_entry_price` accepted 0.0 to 1.0 while the
    // build capped it at 0.46, which is how an operator came to save 0.5, be
    // told it applied, and watch it read back 0.46 forever.
    //
    // Applied here rather than at each `.range(...)` call so a new cap reaches
    // the UI automatically, and so the strategy's own bound and the build's stay
    // separately readable. Narrowing only — a cap never widens a range, and a
    // field with no declared max gains one.
    // Resolve each field's scope from its group. Unknown groups are left as the
    // constructor default and caught by `every_group_declares_a_scope`, which is
    // louder than silently filing a new field under the wrong config row.
    for f in &mut v {
        if let Some(scope) = scope_for_group(f.group) {
            f.scope = scope;
        }
    }

    for f in &mut v {
        if let Some(cap) = crate::helpers::dynamic_config::build_cap_for(f.key) {
            if let Some(cap) = cap.to_f64() {
                f.max = Some(f.max.map_or(cap, |m: f64| m.min(cap)));
            }
        }
    }

    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_serializes_and_keys_are_unique() {
        let schema = config_schema();
        assert!(!schema.is_empty(), "schema must not be empty");

        // Serializes cleanly and renames value_type → "type".
        let json = serde_json::to_string(&schema).expect("schema serializes");
        assert!(json.contains("\"type\":"), "value_type must serialize as `type`");

        // Keys are unique (a duplicate would make PATCH/render ambiguous).
        let mut keys: Vec<&str> = schema.iter().map(|f| f.key).collect();
        keys.sort_unstable();
        let before = keys.len();
        keys.dedup();
        assert_eq!(before, keys.len(), "duplicate field keys in schema");

        // Every numeric field with both bounds has min <= max.
        for f in &schema {
            if let (Some(min), Some(max)) = (f.min, f.max) {
                assert!(min <= max, "{}: min {} > max {}", f.key, min, max);
            }
        }
    }

    /// Knobs that exist only in Rust are invisible to the operator, which is the
    /// failure this registry exists to prevent: the engine reads them, the
    /// Control Tower cannot show or change them, and the only way to move one is
    /// a recompile. Pinning the newest additions here means adding a
    /// `DynamicConfig` field without registering it fails the build rather than
    /// shipping a knob nobody can reach.
    #[test]
    fn operator_facing_knobs_are_registered() {
        let keys: Vec<&str> = config_schema().iter().map(|f| f.key).collect();
        for key in [
            "maker_min_market_age_secs",
            "maker_maturation_max_fraction",
            "auto_deploy_politics",
            "auto_deploy_sports",
            "deploy_min_liquidity_usd",
        ] {
            assert!(keys.contains(&key), "`{key}` is not exposed in the Control Tower");
        }
    }

    /// The two auto-deploy switches decide whether DRADIS commits capital to a
    /// market class on its own, so they belong on the Basic panel where an
    /// operator will see them, not behind the Advanced modal.
    /// Every group renders somewhere. The counterpart to the viper-card check.
    ///
    /// A group is rendered by exactly one of three allow-lists, none of which the Rust
    /// side can see: `GLOBAL_CONFIG_GROUPS` in `SetupPage.tsx`, `SQUADRON_GROUPS` in
    /// `SquadronDetailView.tsx`, or a Raptor's `settings_group` in `RAPTOR_SOURCES`.
    /// A group in none of them is registered, valid, correctly scoped, and rendered on
    /// no page at all — the failure that hid all sixteen Bookline knobs, where nothing
    /// anywhere reported a problem. So the schema asserts against the front end rather
    /// than trusting that someone updated both sides.
    ///
    /// Skipped when the sources are absent, so an engine-only build still passes.
    #[test]
    fn every_group_renders_somewhere() {
        let read = |p: &str| std::fs::read_to_string(p).ok();
        let (Some(setup_tsx), Some(squadron_tsx), Some(setup_rs)) = (
            read("control-tower/src/components/SetupPage.tsx"),
            read("control-tower/src/components/SquadronDetailView.tsx"),
            read("src/api/setup.rs"),
        ) else {
            eprintln!("front-end sources not present — skipping render check");
            return;
        };
        let viper_cards = read("control-tower/src/lib/api.ts").unwrap_or_default();

        // A group counts as rendered if its name appears in the list that renders it.
        // Substring matching is deliberate: these are quoted string literals in the
        // respective files, and a group name is distinctive enough not to collide.
        // Matched against the DECLARATION, not any mention. A Raptor's display `name`
        // is often the same string as its settings group, so a loose search would
        // report a group as rendered because the Raptor exists at all — passing for
        // the wrong reason is worse than not testing.
        let rendered = |g: &str| {
            setup_tsx.contains(&format!("group: '{g}'"))
                || squadron_tsx.contains(&format!("'{g}'"))
                || setup_rs.contains(&format!("settings_group: Some(\"{g}\")"))
                || viper_cards.contains(&format!("name: '{g}'"))
        };

        let mut orphans: Vec<&str> = config_schema()
            .iter()
            .map(|f| f.group)
            .filter(|g| !rendered(g))
            .collect();
        orphans.sort_unstable();
        orphans.dedup();
        assert!(
            orphans.is_empty(),
            "these groups are in no render list, so their knobs appear on no page: \
             {orphans:?} — add each to GLOBAL_CONFIG_GROUPS (SetupPage.tsx), \
             SQUADRON_GROUPS (SquadronDetailView.tsx), VIPER_DEFS (api.ts), or a \
             Raptor's settings_group (src/api/setup.rs)",
        );
    }

    #[test]
    fn auto_deploy_switches_are_not_hidden_behind_advanced() {
        for f in config_schema() {
            if f.key.starts_with("auto_deploy_") {
                assert_eq!(f.value_type, "bool", "{} should render as a switch", f.key);
                assert!(!f.advanced, "{} must not be hidden in the Advanced modal", f.key);
                assert_eq!(f.group, "Deployment", "{} must render in a group the UI shows", f.key);
            }
        }
    }

    /// A capped field's slider must stop at the cap, not at the strategy's own
    /// wider bound. `time_decay_max_entry_price` declared 0.0 to 1.0 while the
    /// build honored at most 0.46, so the UI invited operators to save a value
    /// that could never take effect — which one did, on the live Marketplace
    /// instance on 2026-08-29.
    /// Every group must declare a scope. A new group with no entry in
    /// `scope_for_group` silently inherits the constructor default, which is the
    /// "guess and hope" this whole mechanism exists to end.
    /// Every viper group must name a card that actually exists in the Control Tower.
    ///
    /// `ViperCard` and the advanced modal both select a viper's fields with
    /// `group === viper.name`, an exact string match against `VIPER_DEFS`. Bookline's
    /// group was `"Bookline Viper"` against a card named `"Bookline"`, so all sixteen
    /// of its knobs — including the two staleness thresholds its behavior now turns
    /// on — were registered here and rendered on no page at all. Nothing failed: the
    /// schema was valid, the keys existed, the scope was right, and the controls were
    /// simply absent. That is the failure this test exists to make loud.
    ///
    /// Reads the frontend source because that is where the card names live. Skipped
    /// rather than failed when the file is absent, so a build without the Control
    /// Tower checkout (a container that compiles only the engine) still passes.
    /// Every non-advanced knob must have somewhere to be edited.
    ///
    /// A viper card renders its group's `advanced: false` fields, and the
    /// Advanced modal renders the `advanced: true` ones. Bools used to be
    /// filtered out of the card (`ViperCard.tsx`, `f.type !== 'bool'`) while
    /// being excluded from the modal for not being advanced, so an
    /// `advanced: false` bool rendered NOWHERE: `helm_live_enabled`, the switch
    /// that arms real Helm orders, could only be set by a hand-written PATCH, and
    /// so could `helm_fee_verdict_enforce`, a safety gate. The card now renders
    /// bools, and this fails if that filter comes back.
    #[test]
    fn a_non_advanced_bool_is_editable_on_its_card() {
        let Ok(card) = std::fs::read_to_string("control-tower/src/components/ViperCard.tsx") else {
            eprintln!("control-tower source not present — skipping");
            return;
        };
        assert!(
            card.contains("basicBools"),
            "ViperCard renders no bools, so every `advanced: false` bool in a viper group \
             is unreachable in the UI (`helm_fee_verdict_enforce`, a safety gate, is one)",
        );
        assert!(
            !card.contains("f.type !== 'bool'") || card.contains("f.type === 'bool'"),
            "bools are filtered out of the card and nothing puts them back",
        );
        // `helm_live_enabled` was the motivating case and has since moved to the
        // Global-scoped `Helm Instance` group, which Setup renders. It must stay
        // a non-advanced bool so Setup's panel shows it as a switch rather than
        // hiding it behind the Advanced editor.
        let live = config_schema()
            .into_iter()
            .find(|f| f.key == "helm_live_enabled")
            .expect("helm_live_enabled is in the schema");
        assert_eq!(live.value_type, "bool");
        assert_eq!(live.scope, ConfigScope::Global);
        assert!(!live.advanced, "if this becomes advanced, Setup hides it and this test should change");
    }

    /// The two registries that make a key instance-wide must agree. A key the
    /// engine forces to the global value (`GLOBAL_SEMANTICS_KEYS`) rendered on a
    /// squadron card would offer an edit that is overridden on the next read;
    /// a Global-scoped switch missing from the registry would be set in Setup
    /// and never reach a squadron row already deployed. E75 was the second case
    /// in effect: the Helm switches sat in a squadron group and Setup could not
    /// arm them.
    #[test]
    fn every_global_semantics_key_is_global_scoped() {
        use crate::helpers::dynamic_config::GLOBAL_SEMANTICS_KEYS;
        let schema = config_schema();
        for key in GLOBAL_SEMANTICS_KEYS {
            let f = schema.iter().find(|f| f.key == *key)
                .unwrap_or_else(|| panic!("{key} is in GLOBAL_SEMANTICS_KEYS but not in the schema"));
            assert_eq!(f.scope, ConfigScope::Global, "{key} follows the global row but renders on a squadron card");
        }
    }

    /// And the Helm switches specifically: all three in the registry, so a
    /// Setup change reaches every Helm squadron, present and future.
    #[test]
    fn the_helm_instance_switches_follow_the_global_row() {
        use crate::helpers::dynamic_config::GLOBAL_SEMANTICS_KEYS;
        for key in ["helm_enabled", "helm_live_enabled", "helm_max_open_intents"] {
            assert!(GLOBAL_SEMANTICS_KEYS.contains(&key), "{key} is not instance-wide");
        }
        let instance: Vec<&str> = config_schema().iter()
            .filter(|f| f.group == "Helm Instance").map(|f| f.key).collect();
        assert_eq!(instance, vec!["helm_enabled", "helm_live_enabled", "helm_max_open_intents"]);
    }

    #[test]
    fn every_viper_group_names_a_control_tower_card() {
        let Ok(defs) = std::fs::read_to_string("control-tower/src/lib/api.ts") else {
            eprintln!("control-tower source not present — skipping card-name check");
            return;
        };
        // `name: 'Arbitrage',` -> Arbitrage
        let cards: Vec<String> = defs
            .split("name: '")
            .skip(1)
            .filter_map(|rest| rest.split('\'').next().map(str::to_string))
            .collect();
        assert!(!cards.is_empty(), "found no VIPER_DEFS card names to check against");

        // Squadron-scoped groups that are deliberately NOT viper cards: they render
        // on the squadron page through its own allow-list instead.
        const NON_VIPER: &[&str] = &["Order Book", "Exit Accounting", "Sports Lines"];

        let mut orphans: Vec<&str> = config_schema()
            .iter()
            .filter(|f| scope_for_group(f.group) == Some(ConfigScope::Squadron))
            .map(|f| f.group)
            .filter(|g| !NON_VIPER.contains(g) && !cards.iter().any(|c| c == g))
            .collect();
        orphans.sort_unstable();
        orphans.dedup();
        assert!(
            orphans.is_empty(),
            "these groups match no Control Tower card, so their knobs render nowhere: \
             {orphans:?} — the cards are {cards:?}",
        );
    }

    /// A description that says a field works on one venue must carry the tag,
    /// so the Control Tower hides it elsewhere; the prose alone is how a Kalshi
    /// Setup page came to show a card of Polymarket settings.
    #[test]
    fn a_field_described_as_one_venue_only_is_tagged_for_it() {
        let cases: &[(&str, &[&str])] = &[
            ("Polymarket International only", VENUE_INTL),
            ("Polymarket US only", VENUE_US),
            ("Kalshi only", VENUE_KALSHI),
        ];
        let mut wrong = Vec::new();
        for f in config_schema() {
            for (phrase, venues) in cases {
                if f.description.contains(phrase) && f.venues != Some(*venues) {
                    wrong.push(format!("{} says '{phrase}' but is tagged {:?}", f.key, f.venues));
                }
            }
            // "Taker Fee Rate" is International's; its prose names Polymarket, not the build.
            if f.key == "intl_taker_fee_rate" && f.venues != Some(VENUE_INTL) {
                wrong.push("intl_taker_fee_rate must be tagged International".into());
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn venue_tags_name_real_builds() {
        for f in config_schema() {
            for v in f.venues.unwrap_or(&[]) {
                assert!(["intl_clob", "us_retail", "kalshi"].contains(v), "{}: unknown venue {v}", f.key);
            }
        }
    }

    /// On Kalshi the Engine card (the Global group less Ghost Mode, which the
    /// header owns) holds only the venue-neutral settings; on International all
    /// of its settings stay.
    #[test]
    fn kalshi_shows_no_polymarket_engine_settings() {
        let engine = |venue: &str| -> Vec<&'static str> {
            config_schema_for_venue(venue).into_iter()
                .filter(|f| f.group == "Global" && f.key != "ghost_mode")
                .map(|f| f.key).collect()
        };
        // [E130] The book tape is venue-neutral, so it is on every venue's card.
        assert_eq!(engine("kalshi"), vec!["max_daily_drawdown_usdc", "book_tape_enabled", "book_tape_retention_days"]);
        assert_eq!(engine("us_retail"), vec!["us_taker_fee_rate", "max_daily_drawdown_usdc", "book_tape_enabled", "book_tape_retention_days"]);
        assert!(engine("intl_clob").contains(&"book_tape_enabled"));
        assert!(engine("intl_clob").contains(&"max_daily_drawdown_usdc"));
        assert!(engine("intl_clob").contains(&"collateral_sweep_enabled"));
        assert!(!engine("intl_clob").contains(&"us_taker_fee_rate"));
        // Kalshi's own setting appears there and nowhere else.
        let has = |venue: &str| config_schema_for_venue(venue).iter().any(|f| f.key == "kalshi_sports_game_series");
        assert!(has("kalshi") && !has("intl_clob") && !has("us_retail"));
        // The full schema, which validation reads, keeps every field.
        assert!(config_schema().iter().any(|f| f.key == "book_apply_price_changes"));
    }

    #[test]
    fn every_group_declares_a_scope() {
        let mut missing: Vec<&str> = config_schema()
            .iter()
            .filter(|f| scope_for_group(f.group).is_none())
            .map(|f| f.group)
            .collect();
        missing.sort_unstable();
        missing.dedup();
        assert!(
            missing.is_empty(),
            "these groups have no declared scope — add them to scope_for_group: {missing:?}",
        );
    }

    /// The load-bearing test: a field that lives in a SQUADRON row must never be
    /// read from the global one.
    ///
    /// `global_config_tx()` is the global read. Any squadron-scoped key reached
    /// through it is a field the UI writes per-squadron and the engine reads
    /// instance-wide, so operator edits land in a row nobody reads. That is
    /// exactly what `arb_settle_grace_secs` did, and this scan is what would have
    /// caught it — the same source-scanning approach `config_profiles_complete`
    /// already uses for constants.
    #[test]
    fn no_squadron_scoped_field_is_read_from_the_global_row() {
        let squadron_keys: Vec<&str> = config_schema()
            .iter()
            .filter(|f| f.scope == ConfigScope::Squadron)
            .map(|f| f.key)
            .collect();

        let mut offenders: Vec<String> = Vec::new();
        for entry in walk_rs_files("src") {
            let Ok(src) = std::fs::read_to_string(&entry) else { continue };
            // Skip this file: it NAMES every key, it does not read them.
            if entry.ends_with("config_schema.rs") {
                continue;
            }
            for (idx, _) in src.match_indices("global_config_tx()") {
                // The read normally reads `...borrow().some_field` within a short
                // window of the call. Widen only as far as the statement plausibly
                // runs, to avoid matching an unrelated field further down.
                let window = &src[idx..src.len().min(idx + 200)];
                for key in &squadron_keys {
                    if window.contains(&format!(".{key}")) {
                        offenders.push(format!("{}: {key}", entry));
                    }
                }
            }
        }
        offenders.sort();
        offenders.dedup();
        assert!(
            offenders.is_empty(),
            "squadron-scoped field(s) read from the global row — the UI writes these \
             per-squadron, so these edits go to a row nobody reads:\n  {}",
            offenders.join("\n  "),
        );
    }

    /// Recursively collect `.rs` files under `dir`, skipping build output.
    fn walk_rs_files(dir: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut stack = vec![std::path::PathBuf::from(dir)];
        while let Some(p) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&p) else { continue };
            for e in entries.flatten() {
                let path = e.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().is_some_and(|x| x == "rs") {
                    out.push(path.to_string_lossy().into_owned());
                }
            }
        }
        out
    }

    #[test]
    fn build_caps_narrow_the_rendered_range() {
        use crate::helpers::dynamic_config::{build_cap_for, BUILD_CAPPED_KEYS};
        use rust_decimal::prelude::ToPrimitive;
        let schema = config_schema();
        for key in BUILD_CAPPED_KEYS {
            let cap = build_cap_for(key).expect("declared").to_f64().expect("finite");
            let f = schema.iter().find(|f| &f.key == key)
                .unwrap_or_else(|| panic!("{key} is capped but absent from the schema"));
            let max = f.max.unwrap_or_else(|| panic!("{key} renders with no upper bound"));
            assert!(max <= cap, "{key} renders a max of {max}, above its {cap} build cap");
        }
    }

    /// Narrowing only. A cap must never widen a range the strategy declared
    /// tighter than the build's own limit.
    #[test]
    fn a_cap_never_widens_a_declared_range() {
        use crate::helpers::dynamic_config::build_cap_for;
        for f in config_schema() {
            if let Some(cap) = build_cap_for(f.key) {
                use rust_decimal::prelude::ToPrimitive;
                if let (Some(max), Some(cap)) = (f.max, cap.to_f64()) {
                    assert!(max <= cap, "{}: max {max} exceeds cap {cap}", f.key);
                }
            }
        }
    }

    #[test]
    fn every_schema_key_exists_in_dynamic_config() {
        use crate::helpers::dynamic_config::DynamicConfig;
        // Serialize factory defaults; each schema `key` MUST be a real serde field
        // so PATCH/render can never target a phantom knob (drift guard).
        let json = serde_json::to_value(DynamicConfig::default())
            .expect("DynamicConfig serializes");
        let obj = json.as_object().expect("DynamicConfig is a JSON object");
        for f in config_schema() {
            assert!(
                obj.contains_key(f.key),
                "schema key `{}` (group {}) is not a DynamicConfig field",
                f.key, f.group,
            );
        }
    }
}

#[cfg(test)]
mod market_class_tests {
    use super::*;

    /// A sports-only field on a viper card is scoped to sports squadrons, so a
    /// crypto squadron's card does not offer it. Instance-level sports settings
    /// (the Deployment group, the Sports Raptor card) are not viper-card fields
    /// and stay unscoped.
    #[test]
    fn sports_only_viper_fields_are_scoped_to_sports_squadrons() {
        let viper_groups = ["FairValue", "Maker", "Arbitrage", "Momentum", "Time Decay", "Basis", "GBoost", "TrendReversal", "Convergence", "Bookline"];
        for f in config_schema() {
            let sportsy = f.key.starts_with("sports_") || f.key == "enable_sports_fairvalue";
            if sportsy && viper_groups.contains(&f.group) {
                assert_eq!(f.market_classes, Some(&["sports"][..]), "{} in group {} should be sports-only", f.key, f.group);
            }
        }
        let lane = config_schema().into_iter().find(|f| f.key == "enable_sports_fairvalue").unwrap();
        assert_eq!(lane.market_classes, Some(&["sports"][..]));
        let crypto = config_schema().into_iter().find(|f| f.key == "fairvalue_entry_window_secs").unwrap();
        assert_eq!(crypto.market_classes, None, "a field with no class list renders everywhere");
    }
}

