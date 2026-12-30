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

/// Control Tower REST API
///
/// Endpoints
/// ─────────────────────────────────────────────────────────────────────────────
///   GET    /api/health                — liveness check
///   GET    /api/assets                — list of initialized asset pools (Phase 3f-7)
///   GET    /api/config                — current DynamicConfig as JSON
///   PATCH  /api/config               — JSON merge-patch; hot-reloads strategies
///   GET    /api/config/schema         — editable-config field schema (drives Advanced UI)
///   GET    /api/pnl/history           — recent P&L snapshots  (?limit=200&asset=btc)
///   GET    /api/trades                — recent completed trades (?limit=100&asset=btc)
///   GET    /api/tradelog              — one page of a time window of trades + paper rows, with totals [E112] (api/tradelog.rs)
///   GET    /api/positions             — current open positions (?asset=btc)
///   DELETE /api/positions/{token_id}  — purge a specific stale row from open_positions
///   POST   /api/positions/sync        — trigger immediate chain-sync against Polymarket wallet
///   POST   /api/positions/manual-exit — manual "Return to Base" exit (FAK market sell)
///   GET    /api/llm/recommendations   — recent LLM Advisor analyzes (?limit=10&asset=btc)
///   GET    /api/squadrons             — list all active squadrons (Phase 3d)
///   GET    /api/squadrons/{id}        — get one squadron by id    (Phase 3d)
///
/// All data endpoints accept an optional `?asset=btc` query param (Phase 3f-7).
/// When absent, the primary (first initialized) asset pool is used.
///
/// The server binds to 0.0.0.0:$API_PORT (default 9000).
/// CORS is open so the Next.js Control Tower on any port can reach it.

use axum::{
    Router,
    routing::{get, delete},
    extract::{State, Query, Path, Path as AxumPath, Request},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
    http::{StatusCode, Method, header},
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::sync::watch;
use tower_http::cors::CorsLayer;
use tracing::{debug, error, info, warn};
#[cfg(feature = "intl_clob")]
use alloy::primitives::Address;
use rust_decimal::Decimal;
use rust_decimal::prelude::FromStr;

use crate::helpers::dynamic_config::DynamicConfig;
use crate::helpers::db;
use crate::helpers::price::round_to_tick_size;
use crate::helpers::metrics;
use crate::venues::core::{Execution, MarketId, OrderIntent, Side, TimeInForce};
#[cfg(feature = "intl_clob")]
use crate::tasks::cleanup::sync_open_positions_with_chain;
use crate::cag::Cag;

// ─── Raptor health types ──────────────────────────────────────────────────────

/// A market whose order-book feed has stopped arriving.
#[derive(Debug, Clone, Serialize)]
pub struct DarkFeed {
    /// The asset whose feed is dark ("btc").
    pub market: String,
    /// The specific market it was following, when known.
    ///
    /// Without this the banner could only say "btc", which reads as a broken
    /// connection even when every other market on that asset is trading fine.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub market_name: String,
    pub dark_for_secs: u64,
}

/// Connection health for a single asset's pair of Binance Raptors.
///
/// `price_connected`   — true when the Price Raptor WebSocket is live and
///                       delivering ticker messages from Binance Spot.
/// `funding_connected` — true when the Funding Raptor last polled
///                       Binance FAPI successfully.
///
/// The remaining fields carry the **latest signal values** broadcast by each
/// Raptor, so the Control Tower Telemetry view can graph them without a
/// separate persistence layer (the frontend builds its own rolling buffer).
/// All default to `0` until the first tick arrives.
#[derive(Serialize, Clone, Default, Debug)]
pub struct AssetRaptorHealth {
    pub price_connected:   bool,
    pub funding_connected: bool,
    pub deriv_connected:   bool,

    // ── Live Price Raptor signal snapshot (Binance Spot WS) ────────────────
    /// Current spot price (oracle).
    pub oracle_price:  Decimal,
    /// 5-second price velocity (Δprice over the 5s window).
    pub velocity_5s:   Decimal,
    /// 1-second price velocity (short window). Zero when no prior sample sat
    /// close enough to one second ago to measure it (`velocity_1s_anchor_ms`).
    pub velocity_1s:   Decimal,
    /// Age, in ms, of the prior sample nearest one second ago on the last tick;
    /// 0 with no prior sample. Outside the raptor's accepted band the 1s
    /// velocity above is 0 (unconfirmed), not a flat second — so a gap in the
    /// feed can be told apart from a quiet one here.
    pub velocity_1s_anchor_ms: u128,
    /// Acceleration — rate of change of 5s velocity.
    pub acceleration:  Decimal,
    /// 60-minute drift (Δprice over the trailing hour).
    pub drift_60m:     Decimal,
    /// 10-minute drift (fills the 5s–60m temporal gap).
    pub drift_10m:     Decimal,

    // ── Live Funding Raptor signal snapshot (Binance FAPI) ─────────────────
    /// Perpetual funding rate (fraction; ×100 for percent).
    pub funding_rate:  Decimal,

    // ── Live Derivatives Raptor signal snapshot (Binance FAPI) ─────────────
    /// Open interest (base contracts) — raw perp positioning size.
    pub open_interest: Decimal,
    /// Fractional change in open interest since the previous poll (×100 = %).
    pub oi_delta_pct:  Decimal,
    /// Taker buy÷sell volume ratio (CVD proxy); >1 buy aggression, 0 = no data.
    pub cvd_ratio:     Decimal,

    // ── Live Tide Raptor signal snapshot (synthetic iNAV vs IEX ETF prints) ──
    /// Tide Raptor has at least one fresh, in-session ETF premium this tick.
    pub tide_connected:      bool,
    /// True during the US cash session (09:30–16:00 ET); false ⇒ pulse held 0.
    pub tide_market_open:    bool,
    /// Volume-weighted, vol-normalized aggregate premium z-score (signed).
    pub institutional_pulse: Decimal,
    /// Agreement of the Big Three premium signs (0..1); high = conviction.
    pub tide_coherence:      Decimal,
    /// Per-ETF premium vs synthetic iNAV, basis points.
    pub ibit_premium_bps:    Decimal,
    pub fbtc_premium_bps:    Decimal,
    pub arkb_premium_bps:    Decimal,

    // ── Live Horizon Raptor signal snapshot (TradFi velocity / VIX proxy) ─────
    /// Horizon Raptor has at least one fresh SPY/QQQ/UVXY print this tick.
    pub horizon_connected:   bool,
    /// Volume-weighted 5-second velocity of SPY+QQQ (USD Δprice).
    pub tradfi_velocity:     Decimal,
    /// 10-minute rolling Pearson correlation of QQQ velocity vs BTC velocity.
    pub macro_coherence:     Decimal,
    /// UVXY last trade price (VIX futures ETF proxy).
    pub vix_proxy:           Decimal,
    /// 5-second rate of change of UVXY (VIX velocity).
    pub vix_velocity:        Decimal,

    // ── Live Sports Raptor signal snapshot (The Odds API cross-book consensus) ──
    /// Sports Raptor has a fresh cross-book consensus this poll (observe-only).
    pub sports_connected:     bool,
    /// Whether the operator switched the sports feed on, and whether its API key
    /// is present. Without these an idle panel cannot say WHY it is idle, and the
    /// Control Tower rendered "Idle (no key)" at an operator who had set the key
    /// and simply left the feed off ([B43]).
    #[serde(default)]
    pub sports_enabled:       bool,
    #[serde(default)]
    pub sports_has_key:       bool,
    /// Vig-free consensus implied prob of the tracked event's reference outcome (0..1).
    pub sports_consensus_prob: Decimal,
    /// Δ consensus_prob since the previous poll for the same event (signed line drift).
    pub sports_line_drift:     Decimal,
    /// Spread of per-book implied probs (0..1); high = soft/disagreeing line.
    pub sports_book_dispersion: Decimal,
    /// Number of bookmakers in the sample (0 = no data).
    pub sports_num_books:      Decimal,
    /// Tracked event label, e.g. "Colorado Rockies vs Los Angeles Dodgers".
    #[serde(default)]
    pub sports_event:          String,
    /// The outcome the consensus/drift refer to (first-listed h2h outcome).
    #[serde(default)]
    pub sports_reference:      String,
    /// Sport title from the feed, e.g. "MLB" ("upcoming" mixes sports).
    #[serde(default)]
    pub sports_sport:          String,
    /// ISO-8601 UTC kickoff time of the tracked event.
    #[serde(default)]
    pub sports_commence:       String,
    /// Comma-separated bookmaker titles in the consensus (e.g. "DraftKings, FanDuel").
    #[serde(default)]
    pub sports_books:          String,

}

// ─── Telemetry ring buffer ────────────────────────────────────────────────────

/// One timestamped snapshot of every Raptor signal for a single asset.
///
/// Stored in the server-side ring buffer (`TelemetryHistory`) and served by
/// `GET /api/telemetry/history`, giving the Control Tower Telemetry view durable,
/// scrubable history that survives browser reloads (the live snapshot in
/// `AssetRaptorHealth` only ever holds the latest tick).
#[derive(Serialize, Clone, Debug)]
pub struct TelemetrySample {
    /// Sample time — epoch milliseconds (UTC).
    pub t:             i64,
    pub oracle_price:  Decimal,
    pub velocity_5s:   Decimal,
    pub velocity_1s:   Decimal,
    pub acceleration:  Decimal,
    pub drift_60m:     Decimal,
    pub drift_10m:     Decimal,
    pub funding_rate:  Decimal,
    pub open_interest: Decimal,
    pub oi_delta_pct:  Decimal,
    pub cvd_ratio:     Decimal,
    pub price_connected:   bool,
    pub funding_connected: bool,
    pub deriv_connected:   bool,

    // ── Tide Raptor (Institutional Pulse) ──
    pub tide_connected:      bool,
    pub tide_market_open:    bool,
    pub institutional_pulse: Decimal,
    pub tide_coherence:      Decimal,
    pub ibit_premium_bps:    Decimal,
    pub fbtc_premium_bps:    Decimal,
    pub arkb_premium_bps:    Decimal,

    // ── Sports Raptor (cross-book consensus board) ──
    pub sports_connected:      bool,
    #[serde(default)]
    pub sports_enabled:        bool,
    #[serde(default)]
    pub sports_has_key:        bool,
    pub sports_consensus_prob: Decimal,
    pub sports_line_drift:     Decimal,
    pub sports_book_dispersion: Decimal,
    pub sports_num_books:      Decimal,
    #[serde(default)]
    pub sports_event:          String,
    #[serde(default)]
    pub sports_reference:      String,
    #[serde(default)]
    pub sports_sport:          String,
    #[serde(default)]
    pub sports_commence:       String,
    #[serde(default)]
    pub sports_books:          String,

    // ── Horizon Raptor (TradFi velocity / VIX proxy) ──
    pub horizon_connected:   bool,
    pub horizon_market_open: bool,
    pub tradfi_velocity:     Decimal,
    pub macro_coherence:     Decimal,
    pub vix_proxy:           Decimal,
    pub vix_velocity:        Decimal,
}

/// Per-asset rolling history of telemetry samples.
/// Bounded to `TELEMETRY_HISTORY_CAP` entries per asset by the sampler task.
pub type TelemetryHistory = Arc<Mutex<HashMap<String, VecDeque<TelemetrySample>>>>;

/// Sampler cadence — how often the background task snapshots the live signals.
const TELEMETRY_SAMPLE_SECS: u64 = 2;
/// Retention cap per asset (samples). 1800 × 2s = 1 hour of scrubable history.
const TELEMETRY_HISTORY_CAP: usize = 1800;
/// The sports board changes only when a snapshot is taken (at fixed offsets
/// before each kick-off, hours apart), so sampling it at
/// the 2s crypto cadence would store thousands of identical points and flatline its
/// chart. Its samples are de-duplicated (stored only on a value change, or once per
/// heartbeat), so a much larger cap spans many days for a trivial memory cost.
const SPORTS_HISTORY_CAP: usize = 1440;
/// Force a sports sample at least this often even when the signal is unchanged, so the
/// series keeps advancing in time and the most-recent point stays reasonably fresh.
/// 1440 points × 30 min ≈ 30 days of retained, readable movement.
const SPORTS_TELEMETRY_HEARTBEAT_SECS: i64 = 1800;

/// Background task — every `TELEMETRY_SAMPLE_SECS`, snapshot the current Raptor
/// signal values into the per-asset ring buffer. Spawned once by
/// `run_api_server`; runs for the life of the process.
async fn run_telemetry_sampler(
    raptor_health_rx: watch::Receiver<HashMap<String, AssetRaptorHealth>>,
    history: TelemetryHistory,
) {
    let mut ticker = tokio::time::interval(std::time::Duration::from_secs(TELEMETRY_SAMPLE_SECS));
    loop {
        ticker.tick().await;
        let now = chrono::Utc::now().timestamp_millis();
        let snapshot = raptor_health_rx.borrow().clone();
        if snapshot.is_empty() { continue; }
        let mut hist = match history.lock() {
            Ok(h) => h,
            Err(poisoned) => poisoned.into_inner(),
        };
        for (asset, h) in snapshot.iter() {
            let buf = hist.entry(asset.clone()).or_default();

            // De-duplicate the slow Sports feed: it snapshots hours apart, so storing it at
            // the 2s crypto cadence would fill the buffer with identical points and
            // render a flat line. Keep a point only when a signal actually changes, or
            // once per heartbeat so the series still advances in time.
            if asset == "sports" {
                let changed = match buf.back() {
                    Some(last) => {
                        last.sports_consensus_prob  != h.sports_consensus_prob
                            || last.sports_line_drift      != h.sports_line_drift
                            || last.sports_book_dispersion != h.sports_book_dispersion
                            || last.sports_num_books       != h.sports_num_books
                            || last.sports_event           != h.sports_event
                            || last.sports_connected       != h.sports_connected
                            || last.sports_enabled         != h.sports_enabled
                            || last.sports_has_key         != h.sports_has_key
                    }
                    None => true,
                };
                let heartbeat_due = buf.back()
                    .map(|last| now - last.t >= SPORTS_TELEMETRY_HEARTBEAT_SECS * 1000)
                    .unwrap_or(true);
                if !changed && !heartbeat_due {
                    continue;
                }
            }

            buf.push_back(TelemetrySample {
                t: now,
                oracle_price: h.oracle_price,
                velocity_5s:  h.velocity_5s,
                velocity_1s:  h.velocity_1s,
                acceleration: h.acceleration,
                drift_60m:    h.drift_60m,
                drift_10m:    h.drift_10m,
                funding_rate: h.funding_rate,
                open_interest: h.open_interest,
                oi_delta_pct:  h.oi_delta_pct,
                cvd_ratio:     h.cvd_ratio,
                price_connected:   h.price_connected,
                funding_connected: h.funding_connected,
                deriv_connected:   h.deriv_connected,
                tide_connected:      h.tide_connected,
                tide_market_open:    h.tide_market_open,
                institutional_pulse: h.institutional_pulse,
                tide_coherence:      h.tide_coherence,
                ibit_premium_bps:    h.ibit_premium_bps,
                fbtc_premium_bps:    h.fbtc_premium_bps,
                arkb_premium_bps:    h.arkb_premium_bps,
                sports_connected:      h.sports_connected,
                sports_enabled:        h.sports_enabled,
                sports_has_key:        h.sports_has_key,
                sports_consensus_prob: h.sports_consensus_prob,
                sports_line_drift:     h.sports_line_drift,
                sports_book_dispersion: h.sports_book_dispersion,
                sports_num_books:      h.sports_num_books,
                sports_event:          h.sports_event.clone(),
                sports_reference:      h.sports_reference.clone(),
                sports_sport:          h.sports_sport.clone(),
                sports_commence:       h.sports_commence.clone(),
                sports_books:          h.sports_books.clone(),
                horizon_connected:   h.horizon_connected,
                horizon_market_open: h.tradfi_velocity != Decimal::ZERO || h.vix_proxy != Decimal::ZERO,
                tradfi_velocity:     h.tradfi_velocity,
                macro_coherence:     h.macro_coherence,
                vix_proxy:           h.vix_proxy,
                vix_velocity:        h.vix_velocity,
            });
            let len = buf.len();
            let cap = match asset.as_str() {
                "sports" => SPORTS_HISTORY_CAP,
                _ => TELEMETRY_HISTORY_CAP,
            };
            if len > cap {
                buf.drain(0..len - cap);
            }
        }
    }
}

// ─── Shared state ────────────────────────────────────────────────────────────

/// Cloneable handle passed to every axum handler via `State<ApiState>`.
#[derive(Clone)]
pub struct ApiState {
    /// Broadcast sender — PATCH handler calls `.send()` to hot-reload strategies.
    pub config_tx: Arc<watch::Sender<Arc<DynamicConfig>>>,
    /// Receiver — GET handler reads the latest snapshot without blocking.
    pub config_rx: watch::Receiver<Arc<DynamicConfig>>,
    /// Receiver — maps strategy key ("time_decay", "momentum", …) to current market name.
    pub markets_rx: watch::Receiver<HashMap<String, String>>,
    /// Receiver — maps asset symbol (e.g. "btc") to its pair of Raptor health flags.
    /// Updated by the Price and Funding Raptors in real-time.
    pub raptor_health_rx: watch::Receiver<HashMap<String, AssetRaptorHealth>>,
    /// Optional API key read from `DRADIS_API_KEY` env var at startup.
    /// When `Some`, every request must include `X-API-Key: <value>`.
    /// When `None`, no authentication is required (default for local dev).
    pub api_key: Option<String>,
    /// When true (`DRADIS_READ_ONLY=true`), every mutating request (any method
    /// other than GET/HEAD) is rejected with 403. Powers the public read-only
    /// demo at demo.dradis.live — the live raptor telemetry streams, but no visitor
    /// can patch config, toggle vipers, or exit positions.
    pub read_only: bool,
    /// Gnosis Safe wallet address — used by POST /api/positions/sync to fetch live
    /// on-chain holdings and purge stale open_positions rows without a restart.
    /// Intl-only: the US custodial venue has no self-custody wallet address.
    #[cfg(feature = "intl_clob")]
    pub safe_address: Address,
    /// CAG (Carrier Air Group) — squadron registry.
    /// Phase 3d: exposes GET /api/squadrons and GET /api/squadrons/{id}.
    /// Phase 3f: will also handle POST/DELETE once patrol() is fully wired.
    pub cag: Cag,
    /// Server-side ring buffer of Raptor signal samples (per asset).
    /// Populated by the telemetry sampler task; served by
    /// GET /api/telemetry/history so the UI survives reloads and can scrub.
    pub telemetry_history: TelemetryHistory,
}

// ─── API-key middleware ──────────────────────────────────────────────────────

/// Optional `X-API-Key` authentication gate.
///
/// When `DRADIS_API_KEY` is set in the environment, every request must carry a
/// matching `X-API-Key` header — including requests from OpenClaw or any other
/// external tool.  When the env var is absent the middleware is a no-op, keeping
/// local-dev workflow unchanged.
///
/// CORS pre-flight (`OPTIONS`) requests bypass this check because they are handled
/// by `CorsLayer` (the outer layer) before this middleware is reached.
async fn require_api_key(
    State(s): State<ApiState>,
    req: Request,
    next: Next,
) -> Response {
    if let Some(ref expected) = s.api_key {
        let provided = req
            .headers()
            .get("x-api-key")
            .and_then(|v| v.to_str().ok());
        if provided != Some(expected.as_str()) {
            warn!(" API key rejected — invalid or missing X-API-Key header");
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        }
    }
    next.run(req).await
}

/// Read-only demo gate.
///
/// When `DRADIS_READ_ONLY=true`, any state-mutating request (any HTTP method
/// other than the safe `GET`/`HEAD`) is rejected with `403 Forbidden` and a
/// small JSON body. This is the single server-side chokepoint that makes the
/// public demo safe: even if a visitor bypasses the UI and hits the API
/// directly, no write (config patch, viper toggle, position exit, chain sync)
/// can land. A no-op when the env var is unset/false, so normal deployments are
/// unchanged.
///
/// CORS pre-flight (`OPTIONS`) is handled by the outer `CorsLayer` and never
/// reaches this middleware.
async fn enforce_read_only(
    State(s): State<ApiState>,
    req: Request,
    next: Next,
) -> Response {
    if s.read_only && !matches!(*req.method(), Method::GET | Method::HEAD) {
        warn!(
            " Read-only demo: rejected {} {}",
            req.method(),
            req.uri().path()
        );
        return (
            StatusCode::FORBIDDEN,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":"read-only demo — deploy your own at github.com/mbordash/DRADIS"}"#,
        )
            .into_response();
    }
    next.run(req).await
}


/// Query params for asset-scoped endpoints.
#[derive(Deserialize)]
struct AssetQuery {
    asset: Option<String>,
    limit: Option<i64>,
    /// [E105] `/api/trades/stats` only: narrow the aggregates to one strategy
    /// (the ledger's exact `strategy` string, e.g. `Script:my_closing_sniper`)
    /// and/or one side (`yes`/`no`). The Trade Log's filtered view asks for
    /// the lifetime figure this way, since the rows it loads are a window.
    strategy: Option<String>,
    side: Option<String>,
    /// History window in hours for `/api/pnl/history` (default 24, clamped to
    /// `db::PNL_HISTORY_MAX_HOURS`). The portfolio chart's range control sets
    /// it; `limit` points are spread across whatever window is asked for.
    hours: Option<i64>,
    /// `?fresh=1` bypasses the quote cache for this request.
    ///
    /// Only the intl-gated quotes endpoint reads it, so it is dead on the other
    /// venue builds by construction rather than by oversight.
    #[cfg_attr(not(feature = "intl_clob"), allow(dead_code))]
    ///
    /// Only `/api/positions/quotes` reads it. The operator-facing case is the
    /// Trade Log's manual refresh control: someone about to close a position by
    /// hand wants the book as it is now, not as it was up to
    /// `position_quote_ttl_secs` ago. Every other endpoint deserializing this
    /// struct simply ignores the field.
    fresh: Option<u8>,
}

/// How an operator-initiated close ended, for the ledger reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorExit { Full, Partial, Simulated }

/// The ledger reason for a position the operator closed from the Control
/// Tower.
///
/// Plain and mechanical, like its neighbors (`FairValueSL: bid=$0.5400`,
/// `Maker resting exit: lifted @ $0.6300`): who acted, and at what price. It
/// replaced `Manual RTB (Return to Base)`, the one piece of themed jargon in
/// a customer-facing financial record — and one that collided with RTB's real
/// meaning, the squadron's wind-down state. Theme lives on the console; the
/// ledger stays plain. Historical `Manual RTB` rows are not rewritten.
///
/// Two matchers read reason text and must never match these: the patrol's
/// `reason_lc.contains("sl" | "stop" | "toxic" | "skewcollapse" | "expir")`
/// and `recent_stop_loss_exists`' `%SL:%` / `%Catastrophic%`. A reason
/// containing `SL:` would silently count toward TrendReversal's revenge-trade
/// guard. Pinned by `operator_exit_reasons_never_read_as_a_stop_loss`.
pub fn operator_exit_reason(kind: OperatorExit, price: Decimal, sold: Decimal, of: Decimal) -> String {
    match kind {
        OperatorExit::Full      => format!("Operator exit: bid=${:.4}", price),
        OperatorExit::Partial   => format!("Operator exit (partial fill): bid=${:.4}, sold {:.2}/{:.2}", price, sold, of),
        OperatorExit::Simulated => format!("Operator exit (simulated): bid=${:.4}", price),
    }
}

/// [B145] The filing scope for a Close Now booking: the shard the request
/// names, with the market class and underlying recovered from the ledger (the
/// open_positions row being closed first, then this market's entries and
/// trades rows; see `db::filing_scope_for_market`). Before 2.0.0 the row was
/// filed under the shard alone with class and underlying NULL, so the E91
/// auto-scaler, which reads only classified rows, never saw an operator exit:
/// on production nine Anchor wins closed by hand were missing from its record
/// and from every per-underlying figure (2026-12-12).
async fn close_now_scope(pool: &sqlx::SqlitePool, req: &ManualExitRequest) -> crate::state::TradeScope {
    let mut scope = db::filing_scope_for_market(pool, &req.market).await;
    scope.shard = req.asset.clone();
    scope
}

/// Request body for manual "Return to Base" exit.
///
/// Close Now on a position the operator's own software opened [E148]: a sale
/// through the same path as that software's own, whatever the switch says.
async fn close_external(session: &crate::cag::SessionState, req: &ManualExitRequest) -> Response {
    use crate::external::{orders, store};
    let Some(pool) = store::pool() else { return (StatusCode::SERVICE_UNAVAILABLE, "DB unavailable").into_response() };
    let held = match store::positions(&pool).await {
        Ok(p) => p,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, format!("Database error: {e}")).into_response(),
    };
    let of: Vec<_> = held.iter().filter(|p| p.token_id == req.token_id && req.ghost.is_none_or(|g| g == p.ghost)).collect();
    let p = match of.as_slice() {
        [] => return (StatusCode::NOT_FOUND, "Position not found").into_response(),
        [p] => *p,
        _ => return (StatusCode::CONFLICT, "Both a real and a simulated position are open here: say which with \"ghost\"").into_response(),
    };
    let o = match orders::close_now(session.venue.clone(), pool, &p.token_id, p.ghost, std::time::Duration::from_secs(25)).await {
        Ok(o) => o,
        Err(orders::Rejected::Unavailable(m) | orders::Rejected::NotRecorded(m) | orders::Rejected::Invalid(m)) => return (StatusCode::CONFLICT, m).into_response(),
        Err(e) => return (StatusCode::CONFLICT, format!("{e:?}")).into_response(),
    };
    let num = |v: &Option<String>| v.as_deref().and_then(|v| Decimal::from_str(v).ok()).unwrap_or_default();
    let (sold, price, fee) = (num(&o.filled), num(&o.avg_price), num(&o.fee));
    match o.state.as_str() {
        "filled" | "partial" => {
            let entry_fee = if p.shares() > Decimal::ZERO { p.entry_fee() * sold.min(p.shares()) / p.shares() } else { Decimal::ZERO };
            let left = (p.shares() - sold).max(Decimal::ZERO);
            Json(ExitResponse {
                success: true, status: if o.state == "filled" { "closed" } else { "partial" }, ghost: p.ghost,
                order_id: o.order_id.clone().unwrap_or_default(), exit_price: price.to_string(), filled_shares: sold.to_string(),
                remaining_shares: left.to_string(), pnl: (sold * (price - p.avg_price()) - entry_fee - fee).to_string(), fees: (entry_fee + fee).to_string(),
            }).into_response()
        }
        "unfilled" => (StatusCode::CONFLICT, "Nothing was filled at the current bid. The position is unchanged; try again.").into_response(),
        "refused" => (StatusCode::CONFLICT, o.detail.unwrap_or_else(|| "The sale was refused".into())).into_response(),
        _ => (StatusCode::GATEWAY_TIMEOUT, "The sale was sent but its result is not known yet. DRADIS is finding out; the position updates by itself.").into_response(),
    }
}

/// POST /api/positions/manual-exit
///
/// Executes an immediate FAK (Fill-And-Kill) market sell order for the
/// specified position, records the trade with actual exit price and P&L,
/// and closes the position in the database.
#[derive(Deserialize)]
struct ManualExitRequest {
    /// The leg as `/api/positions` reports it: a decimal token id on Polymarket
    /// International, `TICKER#yes` or `TICKER#no` on Kalshi, a slug with its leg
    /// suffix on Polymarket US. Handed to the venue as a `MarketId`, never parsed.
    token_id: String,
    /// Asset symbol (e.g. "btc") for DB pool selection
    asset: String,
    /// Strategy name for position lookup
    strategy: String,
    /// Market name for trade recording
    market: String,
    /// Side (YES/NO) for trade recording
    side: String,
    /// Current bid supplied by the client. IGNORED server-side — the live best bid
    /// is read from the venue (the client value was a hardcoded "0.5" placeholder).
    /// Retained for wire compatibility with existing Control Tower builds.
    #[allow(dead_code)]
    current_bid: String,
    /// Verifying contract address supplied by the client. IGNORED server-side —
    /// the venue derives its exchange from `Execution::neg_risk` (see handler).
    /// Retained for wire compatibility with existing Control Tower builds.
    #[allow(dead_code)]
    verifying_contract: String,
    /// [E148] Which row, for an External Orders position: a simulated and a
    /// real one of the same leg can both be open.
    #[serde(default)]
    ghost: Option<bool>,
}

// ─── Handlers ────────────────────────────────────────────────────────────────

/// GET /api/health
async fn health() -> &'static str {
    debug!("Received GET /api/health request");
    "ok"
}

/// GET /api/assets
///
/// Returns the list of asset symbols for which a SQLite pool has been
/// initialized, sorted alphabetically.  The Control Tower uses this to
/// populate the asset selector tabs.
///
/// Response: `["btc", "eth", "sol"]`
async fn get_assets() -> Response {
    debug!("Received GET /api/assets request");
    Json(db::available_assets()).into_response()
}

/// [B109] `?squadron=<id>` on `/api/config`, which used to be ignored: a
/// read returned the GLOBAL row as if it were that squadron's (production
/// 2026-11-13: Anchor read as off on btc-open while its own row had it on),
/// and a PATCH wrote the global row. A blank value counts as absent.
#[derive(Deserialize, Default)]
struct ConfigSquadronQuery {
    #[serde(default)]
    squadron: Option<String>,
}

fn squadron_param(v: &Option<String>) -> Option<String> {
    v.as_deref().map(str::trim).filter(|v| !v.is_empty()).map(str::to_string)
}

/// GET /api/config
///
/// Returns the full DynamicConfig as a flat JSON object.
/// Field names match the struct fields (snake_case).
/// With `?squadron=<id>` it is the same as `GET /api/squadrons/{id}/config`.
async fn get_config(State(s): State<ApiState>, Query(q): Query<ConfigSquadronQuery>) -> Response {
    let global = s.config_rx.borrow().clone();
    config_response(global, q).await
}

/// The body of `GET /api/config`, apart from the state it reads.
async fn config_response(global: Arc<DynamicConfig>, q: ConfigSquadronQuery) -> Response {
    if let Some(id) = squadron_param(&q.squadron) {
        return get_squadron_config(Path(id)).await;
    }
    debug!("Received GET /api/config request");
    let cfg = global;
    match serde_json::to_value(cfg.as_ref()) {
        Ok(val) => {
            debug!("Successfully processed GET /api/config");
            (StatusCode::OK, Json(val)).into_response()
        },
        Err(e)  => {
            error!("Error processing GET /api/config: {}", e);
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        },
    }
}

/// PATCH /api/config
///
/// Body: a partial JSON object with only the fields to change, e.g.
///   `{"ghost_mode": false, "basis_stop_loss_pct": "0.08"}`
///
/// Uses JSON merge-patch semantics: unknown keys are ignored.
/// On success, broadcasts the new config on the watch channel so all
/// in-flight strategy tick contexts pick it up within 50 ms.
/// Does a global PATCH also reach the squadrons that are already deployed?
///
/// Global config seeds a squadron at deploy time and is read by nothing
/// afterwards: a deployed squadron reads its OWN `squadron_configs` row via
/// `load_or_init_for_squadron`, and nothing in the CAG subscribes to the global
/// broadcast. So a global-only write is invisible to every running patrol loop.
///
/// That cost real trust on 2026-08-29. An operator used the Control Tower's
/// GHOST/LIVE header button to go live on the production Marketplace instance.
/// The button calls this endpoint, the global row genuinely flipped, the API
/// returned 200 and every surface rendered LIVE — while all three deployed
/// squadrons kept their own `ghost_mode: true` and went on simulating fills for
/// a day. The operator believed they were trading real money and were not.
///
/// The same defect had already been diagnosed on 2026-08-11 and fixed for the
/// profile-apply endpoint alone (`setup.rs`, `ProfileScope`), leaving the other
/// callers of this endpoint broken. So the default here matches that one: reach
/// the deployed squadrons unless explicitly told not to.
///
/// A merge patch only touches the fields it names, so fanning out sets exactly
/// the fields the operator edited and leaves every other per-squadron value
/// alone. `?scope=global_only` restores the old seed-only behavior for a caller
/// that genuinely wants to change future deployments without disturbing what is
/// running.
#[derive(Deserialize, Default, PartialEq, Eq, Clone, Copy, Debug)]
#[serde(rename_all = "snake_case")]
enum PatchScope {
    /// Global row only. Seeds squadrons deployed LATER; changes nothing running.
    GlobalOnly,
    /// Global row plus every currently-deployed squadron (default).
    #[default]
    GlobalAndDeployed,
}

#[derive(Deserialize, Default)]
struct PatchConfigQuery {
    #[serde(default)]
    scope: PatchScope,
    /// [B109] With a squadron the patch goes to that squadron's row only,
    /// as `PATCH /api/squadrons/{id}/config`; `scope` does not apply.
    #[serde(default)]
    squadron: Option<String>,
}

/// Apply a config patch to the global row, broadcast it, and (with `fan_out`)
/// write it to every deployed or persisted squadron row: the body of
/// `PATCH /api/config`, shared with the viper import, which writes its "off"
/// switches the same way.
pub(crate) async fn apply_global_patch(s: &ApiState, body: &str, fan_out: bool) -> anyhow::Result<std::sync::Arc<DynamicConfig>> {
    let current = s.config_rx.borrow().clone();
    if !current.external_orders_enabled {
        crate::api::external::refuse_enabling_without_key(body).await?;
    }
    let new_cfg = DynamicConfig::apply_patch(&current, body).await?;
    // Broadcast to all strategy tick loops.
    let _ = s.config_tx.send(new_cfg.clone());

    // Fan out to what is actually running. See `PatchScope`.
    if fan_out {
        // Target set = registered live handles UNION persisted squadron
        // rows.
        //
        // The handle registry alone is not enough, and relying on it
        // silently broke two of the three venues. Only the intl paths
        // call `register_squadron_config_handle` (cag/run.rs and
        // cag/adama.rs); the Kalshi and Polymarket US traders never do,
        // so the registry is permanently EMPTY on those builds. That is
        // why the 2026-08-11 profile fan-out has never worked there
        // either: it reported success over zero squadrons while the
        // Setup dialog told the operator "no squadrons are currently
        // deployed" with PATROLLING squadrons listed beside it.
        //
        // Those traders hold a plain `Arc<DynamicConfig>` that they
        // reload from the DB roughly every 30s, so writing the row is
        // what reaches them. `apply_squadron_patch_as` writes the row and
        // additionally pushes into the live handle when one is
        // registered, so intl still applies on the next tick.
        //
        // Rows for stood-down squadrons are included deliberately: they
        // are not running, so the write is harmless, and it means a
        // squadron redeployed later starts from the operator's current
        // settings rather than resurrecting stale ones.
        let mut ids = crate::helpers::dynamic_config::registered_squadron_ids();
        if let Some(pool) = crate::helpers::db::pool() {
            for id in crate::helpers::db::squadron_config_list(pool).await {
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
        }
        let mut reached = 0usize;
        for id in &ids {
            match DynamicConfig::apply_squadron_patch_as(id, body, "operator").await {
                Ok(_) => reached += 1,
                // Reported, never fatal: the global write already
                // succeeded, and failing the request would leave the
                // caller unsure whether ANY of it landed.
                Err(e) => warn!("⚙️  Global patch did not reach squadron {id}: {e}"),
            }
        }
        if !ids.is_empty() {
            info!("⚙️  Global patch applied to {reached}/{} deployed squadron(s)", ids.len());
        }
    }
    Ok(new_cfg)
}

async fn patch_config(
    State(s): State<ApiState>,
    Query(q): Query<PatchConfigQuery>,
    body: String,
) -> Response {
    if let Some(id) = squadron_param(&q.squadron) {
        return patch_squadron_config(Path(id), body).await;
    }
    info!("📥 Received PATCH /api/config (global) with body: {}", body);
    match apply_global_patch(&s, &body, q.scope == PatchScope::GlobalAndDeployed).await {
        Ok(new_cfg) => {
            match serde_json::to_value(new_cfg.as_ref()) {
                Ok(val) => {
                    debug!("Successfully processed PATCH /api/config");
                    (StatusCode::OK, Json(val)).into_response()
                },
                Err(e)  => {
                    error!("Error serializing new config after PATCH /api/config: {}", e);
                    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                },
            }
        }
        Err(e) => {
            error!("Error applying patch for PATCH /api/config: {}", e);
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        },
    }
}

/// GET /api/logs?tail=500
///
/// Recent engine log lines (oldest first) from the in-memory ring buffer —
/// the Control Tower Console view. No Docker socket or file access involved;
/// see helpers::logbuf.
async fn get_logs(Query(q): Query<LogsQuery>) -> Response {
    let tail = q.tail.unwrap_or(500).clamp(1, 2000);
    let lines = crate::helpers::logbuf::tail(tail);
    Json(serde_json::json!({ "count": lines.len(), "lines": lines })).into_response()
}

#[derive(Deserialize)]
struct LogsQuery {
    tail: Option<usize>,
}

/// GET /api/latency
///
/// Rolling round-trip latency from the engine host to the trading venue
/// (CLOB on intl builds, US venue API on US builds) — the Control Tower
/// footer meter. Measured server-side; see helpers::latency.
async fn get_latency() -> Response {
    Json(crate::helpers::latency::snapshot()).into_response()
}

/// GET /api/load
///
/// [E111] The machine's CPU, load average and memory, with the engine's own
/// share, sampled from the kernel's counters every few seconds; the Control
/// Tower footer meter beside the venue latency. See helpers::machine.
async fn get_load() -> Response {
    Json(crate::helpers::machine::snapshot()).into_response()
}

/// GET /api/vipers/status?asset=btc
///
/// Per-viper "why aren't we trading?" registry, keyed by (squadron asset,
/// strategy): last evaluation time/outcome plus the most recent named veto
/// reason from instrumented vipers. Omit `asset` for all squadrons (CAG
/// rollup); pass it for one squadron's detail view.
async fn get_vipers_status(Query(q): Query<AssetQuery>) -> Response {
    Json(crate::helpers::viper_status::snapshot(q.asset.as_deref())).into_response()
}

/// GET /api/venue/collateral-pools
///
/// The venue's collateral, pool by pool. One pool on a single-wallet venue;
/// one per exchange shard on Kalshi, where an order can only spend the balance
/// of the shard its market trades on and an empty shard rejects every order
/// for its markets. `pools` is `null` while no venue session exists yet (the
/// engine is still starting), never an empty list that would read as "no money".
#[derive(Debug, Serialize)]
pub struct CollateralPoolRow {
    #[serde(flatten)]
    pub pool: crate::venues::core::CollateralPool,
    /// A deployed squadron's market spends from this pool, so an empty one is
    /// a problem now rather than a shard the operator never trades.
    pub in_use: bool,
}

#[derive(Debug, Serialize)]
pub struct CollateralPoolsResponse {
    pub pools: Option<Vec<CollateralPoolRow>>,
    /// True when the venue keeps more than one pool, so the Control Tower
    /// shows the table; a single wallet has nothing to break down.
    pub split: bool,
    /// Why `pools` is null, when it is.
    pub unavailable: Option<String>,
    pub as_of: chrono::DateTime<chrono::Utc>,
}

async fn get_collateral_pools(State(s): State<ApiState>) -> Response {
    let now = chrono::Utc::now();
    let Some(session) = s.cag.session() else {
        return Json(CollateralPoolsResponse {
            pools: None, split: false,
            unavailable: Some("no venue session is registered yet; the engine is still starting".into()),
            as_of: now,
        }).into_response();
    };
    match tokio::time::timeout(std::time::Duration::from_secs(10), crate::venues::core::Execution::collateral_pools(session.venue.as_ref())).await {
        Ok(Ok(pools)) => {
            let split = pools.len() > 1;
            // Pools a deployed squadron spends from, by the market each flies.
            let mut in_use = std::collections::HashSet::new();
            if split {
                for sq in s.cag.list_squadrons() {
                    let Some(m) = sq.market_id.as_deref() else { continue };
                    let market = crate::venues::core::MarketId::new(m);
                    if let Ok(Ok(Some(p))) = tokio::time::timeout(
                        std::time::Duration::from_secs(3),
                        crate::venues::core::Execution::collateral_pool_for(session.venue.as_ref(), &market),
                    ).await {
                        in_use.insert(p.id);
                    }
                }
            }
            let rows = pools.into_iter().map(|pool| CollateralPoolRow { in_use: in_use.contains(&pool.id), pool }).collect();
            Json(CollateralPoolsResponse { pools: Some(rows), split, unavailable: None, as_of: now }).into_response()
        }
        Ok(Err(e)) => Json(CollateralPoolsResponse {
            pools: None, split: false, unavailable: Some(format!("balance query failed: {e}")), as_of: now,
        }).into_response(),
        Err(_) => Json(CollateralPoolsResponse {
            pools: None, split: false, unavailable: Some("balance query timed out".into()), as_of: now,
        }).into_response(),
    }
}

/// GET /api/bookline/record
///
/// Bookline's simulated record, one summary PER LANE and never summed. The
/// squadron lane sees the venue book at tick cadence on the one market its
/// squadron holds; the board lane sees a ledger snapshot every few minutes on
/// every pre-game market the board prices. The second is a floor under the
/// first, not a second sample of it, so a combined figure would mean nothing.
async fn get_bookline_record() -> Response {
    let Some(primary) = crate::helpers::db::pool() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "database not ready").into_response();
    };
    // The board lane writes where the ledger does: the primary pool. The squadron
    // lane writes to its squadron's shard, which every venue aliases under its
    // sports scope ("sports" on Polymarket International and Kalshi; Polymarket US
    // keeps its sports wing on its own "us-sports" shard). Fall back to the
    // primary pool when no such alias exists, which is where the intl squadron
    // lands anyway.
    let squadron_pool = ["sports", "us-sports"].iter()
        .find_map(|a| crate::helpers::db::pool_for(a))
        .unwrap_or_else(|| primary.clone());
    let lanes = vec![
        crate::helpers::db::bookline_shadow_lane_summary(&squadron_pool, crate::helpers::db::BOOKLINE_LANE_SQUADRON).await,
        crate::helpers::db::bookline_shadow_lane_summary(primary, crate::helpers::db::BOOKLINE_LANE_BOARD).await,
    ];
    Json(serde_json::json!({ "lanes": lanes })).into_response()
}

/// GET /api/fairvalue/stop-counterfactual?asset=btc&limit=200
///
/// FairValue's stop counterfactual record for one asset: the summary over scored
/// rows (what the live stops realized against what holding to settlement would
/// have, with and without the catastrophic floor armed) and the most recent
/// rows. See `vipers::fairvalue_impl::stop_counterfactual` for what each column
/// means and what the record does and does not prove. Summary sums cover scored
/// rows only; open and unresolved rows are counted but carry no number.
async fn get_fairvalue_stop_counterfactual(Query(q): Query<AssetQuery>) -> Response {
    let asset = q.asset.clone().unwrap_or_else(|| "btc".to_string()).to_lowercase();
    let Some(pool) = db::pool_for_opt_retry(Some(&asset)).await else {
        return (StatusCode::SERVICE_UNAVAILABLE, format!("no database for asset '{asset}'")).into_response();
    };
    let limit = q.limit.unwrap_or(200).clamp(1, 2000);
    let summary = db::fairvalue_stop_shadow_summary(&pool, &asset).await;
    let rows = db::fairvalue_stop_shadow_rows(&pool, &asset, limit).await;
    Json(serde_json::json!({ "summary": summary, "rows": rows })).into_response()
}

/// GET /api/convergence/shadow?asset=btc&limit=DAYS
///
/// [E137 S] Convergence's observe-only shadow ledger: per lane and side (plus
/// an `all` row per lane), open and settled rows, wins, net P&L per contract
/// held to settlement after the taker fee, the opposite side's net at the same
/// instants, and the day-clustered standard error. `limit` is the look-back in
/// days (default 60, max 365).
async fn get_convergence_shadow(Query(q): Query<AssetQuery>) -> Response {
    let asset = q.asset.clone().unwrap_or_else(|| "btc".to_string()).to_lowercase();
    let Some(pool) = db::pool_for_opt_retry(Some(&asset)).await else {
        return (StatusCode::SERVICE_UNAVAILABLE, format!("no database for asset '{asset}'")).into_response();
    };
    let days = q.limit.unwrap_or(60).clamp(1, 365);
    let since = chrono::Utc::now().timestamp() - days * 86_400;
    match db::convergence_shadow_summary(&pool, &asset, since).await {
        Ok(cells) => Json(serde_json::json!({ "asset": asset, "days": days, "lanes": cells })).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("convergence shadow read failed: {e}")).into_response(),
    }
}

/// GET /api/gboost/planb/status?asset=btc
///
/// The GBoost plan-B training pipeline's full state for one asset: backfill
/// progress, data window, funding source, the last training cycle's report (fold
/// statistics for the candidate and the incumbent, the gate's reasons, the
/// decision) and when the next cycle is due. The GBoost card shows a one-line
/// summary of the same; this is the detail behind it. 404 when no pipeline runs
/// for the asset (every venue but Polymarket International, or a non-BTC asset).
async fn get_gboost_planb_status(Query(q): Query<AssetQuery>) -> Response {
    let asset = q.asset.as_deref().unwrap_or("btc");
    match crate::vipers::gboost_planb_train::snapshot(asset) {
        Some(st) => Json(st).into_response(),
        None => (StatusCode::NOT_FOUND, format!("no GBoost plan-B pipeline for asset '{asset}'")).into_response(),
    }
}

/// GET /api/trades/export?asset=btc
///
#[derive(Deserialize)]
struct ExportQuery {
    asset: Option<String>,
    /// [E125] `1`/`true` adds the script vipers' closed paper rows, labeled
    /// `paper` in the `simulated` column. Off, the file is the trade ledger
    /// alone, as it always was.
    #[serde(default, deserialize_with = "flag")]
    simulated: Option<bool>,
}

/// A query flag written as `1`, `true`, `0`, `false` or left out.
fn flag<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<bool>, D::Error> {
    let s: Option<String> = Option::deserialize(d)?;
    Ok(s.map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")))
}

/// [E125] The export file: the trade ledger's rows (real and ghost, oldest
/// first) then the paper rows (oldest first), one header, `simulated` last so
/// a reader who knew the old columns finds them where they were.
fn tradelog_csv(trades: &[db::TradeRow], paper: &[(String, crate::vipers::scripted::paper::PaperRow)]) -> String {
    // Minimal CSV escaping: quote any field containing a comma or a quote.
    // A line break inside a field is folded to a space first: a script's
    // reason string is the author's to write and nothing sanitizes it, and the
    // Control Tower prefixes every LINE of the file with an asset column, which
    // would split a quoted multi-line field in two.
    fn esc(s: &str) -> String {
        let s = s.replace("\r\n", " ").replace(['\r', '\n'], " ");
        if s.contains([',', '"']) {
            format!("\"{}\"", s.replace('"', "\"\""))
        } else {
            s
        }
    }
    let mut csv = String::with_capacity((trades.len() + paper.len()) * 112 + 128);
    csv.push_str("timestamp,strategy,market,side,entry_price,exit_price,shares,pnl_usdc,exit_reason,entry_reason,simulated,basket,leg_asset\n");
    for t in trades {
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},,\n",
            esc(&t.ts), esc(&t.strategy), esc(&t.market), esc(&t.side),
            esc(&t.entry_price), esc(&t.exit_price), esc(&t.shares),
            esc(&t.pnl), esc(&t.reason), esc(t.entry_reason.as_deref().unwrap_or("")),
            if t.ghost { "ghost" } else { "" },
        ));
    }
    for (_, r) in paper {
        let Some(closed) = r.closed_at else { continue };
        csv.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},paper,{},{}\n",
            esc(&closed.to_rfc3339()), esc(&format!("{}{}", crate::vipers::scripted::store::NAME_PREFIX, r.script)),
            esc(&r.market), esc(&r.side), r.entry_price,
            r.exit_price.map(|p| p.to_string()).unwrap_or_default(), r.shares,
            r.pnl.map(|p| p.to_string()).unwrap_or_default(),
            esc(r.exit_reason.as_deref().unwrap_or("")), esc(&r.entry_reason),
            // [E130] A basket leg: the basket and the leg's place in it.
            r.basket_id.as_deref().map(|b| esc(&format!("{b}#{}", r.leg_index.unwrap_or(0)))).unwrap_or_default(),
            // The coin of the leg's own market, when it is not the file's.
            r.leg_asset.as_deref().map(esc).unwrap_or_default(),
        ));
    }
    csv
}

/// Full tradelog as a CSV download (oldest first) for tax reporting or
/// offline review. Same per-asset DB selection as /api/trades.
///
/// [E125] The last column, `simulated`, says what each row is: empty for a
/// real trade, `ghost` for a ghost-mode or shadow-lane row of the trade ledger
/// (always exported, as before, now labeled), `paper` for a script viper's
/// paper trade. Paper rows come only with `?simulated=1`, the Trade Log's own
/// Simulated choice, so a file pulled for tax prep without it holds no paper
/// rows and the ledgers never mix unasked. A paper row's timestamp is when it
/// closed, its strategy the script's ledger name (`Script:<name>`), and its
/// reasons are the script's own, whole: a customer's long loss reason that the
/// page truncates is why the column exists.
async fn export_trades(Query(q): Query<ExportQuery>) -> Response {
    let Some(pool) = db::pool_for_opt_retry(q.asset.as_deref()).await else {
        log_pool_unavailable("GET /api/trades/export", q.asset.as_deref());
        return (StatusCode::SERVICE_UNAVAILABLE, "database not ready").into_response();
    };
    let trades = db::get_all_trades(&pool).await;
    let paper = if q.simulated.unwrap_or(false) {
        // A coin aliased into a shared database (Kalshi, US) narrows to its own
        // rows; a database named directly exports every script's rows in it.
        let scope = q.asset.as_deref().map(|a| a.trim().to_ascii_lowercase()).filter(|a| db::is_pool_alias(a));
        crate::vipers::scripted::paper::closed_all(&pool, scope.as_deref()).await
    } else {
        Vec::new()
    };

    let csv = tradelog_csv(&trades, &paper);
    let filename = format!(
        "dradis-tradelog-{}{}.csv",
        q.asset.as_deref().map(|a| format!("{a}-")).unwrap_or_default(),
        chrono::Utc::now().format("%Y%m%d"),
    );
    info!("📄 Tradelog export: {} trades + {} paper rows → {}", trades.len(), paper.len(), filename);
    (
        [
            ("content-type", "text/csv; charset=utf-8".to_string()),
            ("content-disposition", format!("attachment; filename=\"{filename}\"")),
        ],
        csv,
    ).into_response()
}

/// Snapshot closest in time to `target_time`, within `window_secs`.
///
/// Split out of [`get_pnl_history`] so the timestamp join can be regression
/// tested without a database or an axum router. Note that callers pass
/// newest-first slices, so any "first match" strategy here silently biases
/// toward the future — see the comment at the call site.
fn nearest_snapshot(
    snaps: &[db::PnlSnapshotRow],
    target_time: i64,
    window_secs: i64,
) -> Option<&db::PnlSnapshotRow> {
    snaps
        .iter()
        .filter_map(|s| {
            chrono::DateTime::parse_from_rfc3339(&s.ts)
                .ok()
                .map(|dt| ((dt.timestamp() - target_time).abs(), s))
        })
        .filter(|(delta, _)| *delta <= window_secs)
        .min_by_key(|(delta, _)| *delta)
        .map(|(_, s)| s)
}

/// GET /api/pnl/history?limit=200&asset=btc&hours=24
///
/// Returns up to `limit` P&L snapshots from the last `hours` hours (default
/// 24), newest first, spread evenly across the window.
/// Each row: { ts, session_pnl, collateral, total_value }
///
/// When `asset` query param is omitted, returns aggregated global P&L history
/// (collateral + sum of all assets' positions_value per timestamp).
async fn get_pnl_history(Query(q): Query<AssetQuery>) -> Response {
    debug!("Received GET /api/pnl/history request with limit: {:?}, asset: {:?}", q.limit, q.asset);
    // 2000, not 1000: the dashboard asks for 1440 and was silently cut to 1000.
    // The number is now a POINT COUNT spread across 24 hours rather than a row
    // count off the end of the table, so honouring the request costs nothing —
    // the server downsamples to fit (see db::get_pnl_history).
    let limit = q.limit.unwrap_or(200).clamp(1, 2000);
    let hours = q.hours.unwrap_or(24).clamp(1, db::PNL_HISTORY_MAX_HOURS);

    // If asset is specified, return single-asset history (legacy behavior)
    if let Some(asset_name) = q.asset.as_deref() {
        match db::pool_for_opt_retry(Some(asset_name)).await {
            Some(pool) => {
                let history = db::get_pnl_history(&pool, limit, hours).await;
                debug!("Successfully retrieved PNL history for asset: {}", asset_name);
                return Json(history).into_response();
            },
            None => {
                log_pool_unavailable(&format!("asset: {asset_name}"), Some(asset_name));
                return Json(Vec::<db::PnlSnapshotRow>::new()).into_response();
            },
        }
    }

    // No asset specified → return aggregated global P&L history
    use rust_decimal::Decimal;
    use std::str::FromStr;

    let assets = db::available_assets();
    if assets.is_empty() {
        warn!("GET /api/pnl/history (global): no assets available");
        return Json(Vec::<db::PnlSnapshotRow>::new()).into_response();
    }

    // Fetch snapshots from all assets
    let mut all_snapshots: Vec<(String, Vec<db::PnlSnapshotRow>)> = vec![];
    for asset in &assets {
        if let Some(pool) = db::pool_for(asset) {
            let snaps = db::get_pnl_history(&pool, limit, hours).await;
            all_snapshots.push((asset.clone(), snaps));
        }
    }

    // Base the timeline on the asset with the freshest snapshot — NOT simply
    // assets[0]. On the US build both "btc" (primary DB, never written) and
    // "us" pools exist; "btc" sorts first with zero rows in the 24h window,
    // which returned an empty global history while the us pool had data
    // (2026-08-08: empty balance card next to a live $120 portfolio value).
    all_snapshots.sort_by(|a, b| {
        let latest = |s: &Vec<db::PnlSnapshotRow>| s.first().map(|r| r.ts.clone());
        latest(&b.1).cmp(&latest(&a.1))
    });

    if all_snapshots.is_empty() {
        warn!("GET /api/pnl/history (global): no snapshots from any asset");
        return Json(Vec::<db::PnlSnapshotRow>::new()).into_response();
    }

    // Use primary asset's timestamps as the base timeline
    let (primary_asset, primary_snaps) = &all_snapshots[0];

    // For each primary timestamp, aggregate positions_value from all assets
    let aggregated: Vec<db::PnlSnapshotRow> = primary_snaps.iter().map(|primary| {
        let ts = &primary.ts;
        let collateral = &primary.collateral;

        // Match each asset to this timestamp by NEAREST snapshot, not by the
        // first one inside the window.
        //
        // `get_pnl_history` returns rows newest-first, so an `Iterator::find`
        // over a ±120s window yielded the *newest* row in that window rather
        // than the closest one. Every point then took its collateral from its
        // own row but its positions_value from a row up to two minutes in the
        // future, putting a phantom spike in front of every entry and a phantom
        // dip in front of every exit. Observed 2026-08-14: the 19:36 buy marked
        // the 19:34 and 19:35 points at $66.78 — pre-trade cash $64.06 plus a
        // position that did not exist yet — against a true $64.06, then dropped
        // the 19:41 point to $61.71 by pairing mid-trade cash with post-exit
        // positions. The snapshots themselves were correct throughout
        // (19:36:15 recorded 61.71 + 2.73 = 64.43); only this join was wrong.
        // Nearest-match keeps cash and positions on the same clock.
        //
        // The window scales with the sample stride. Each shard is downsampled
        // to `limit` points across `hours` independently, so on a 30-day chart
        // the shards' points sit up to half an hour apart; a fixed 120 s window
        // would then find no match and silently drop every other asset's
        // positions from the total. Half a stride either side is the tightest
        // window that always holds the neighbouring sample.
        let window_secs: i64 = (hours * 3600 / limit.max(1)).max(120);
        let primary_time = chrono::DateTime::parse_from_rfc3339(ts)
            .map(|dt| dt.timestamp())
            .unwrap_or(0);

        let mut total_positions_value = Decimal::ZERO;
        let mut total_session_pnl = Decimal::ZERO;

        for (asset, snaps) in &all_snapshots {
            // The primary asset contributes the very row that defines this
            // point, so there is nothing to search for — and searching would
            // reintroduce the skew whenever two snapshots share a timestamp.
            let nearest = if asset == primary_asset {
                Some(primary)
            } else {
                nearest_snapshot(snaps, primary_time, window_secs)
            };
            if let Some(snap) = nearest {
                // Extract positions_value = total_value - collateral
                if let (Some(tv_str), Ok(coll)) = (
                    snap.total_value.as_ref(),
                    Decimal::from_str(&snap.collateral),
                ) {
                    if let Ok(tv) = Decimal::from_str(tv_str) {
                        let pos_val = (tv - coll).max(Decimal::ZERO);
                        total_positions_value += pos_val;
                        debug!("[{}] @ {} positions_value={}", asset, ts, pos_val);
                    }
                }

                // Sum session P&L from each asset
                if let Ok(pnl) = Decimal::from_str(&snap.session_pnl) {
                    total_session_pnl += pnl;
                }
            }
        }

        // Global total = collateral + sum(positions across all assets)
        let coll_dec = Decimal::from_str(collateral).unwrap_or(Decimal::ZERO);
        let global_total = coll_dec + total_positions_value;

        db::PnlSnapshotRow {
            ts: ts.clone(),
            session_pnl: total_session_pnl.to_string(),
            collateral: collateral.clone(),
            total_value: Some(global_total.to_string()),
        }
    }).collect();

    debug!("Successfully retrieved global aggregated PNL history ({} points)", aggregated.len());
    Json(aggregated).into_response()
}

/// GET /api/pnl/span
///
/// `{ "first_ts": "<RFC3339>" | null }`: the oldest P&L snapshot on any shard,
/// so the portfolio chart's range control can grey out the windows this
/// instance has not been running long enough to fill. `null` when no snapshot
/// has been written yet (B43: unknown is null, not a guess).
async fn get_pnl_span() -> Response {
    let mut first: Option<String> = None;
    for asset in db::available_assets() {
        if let Some(pool) = db::pool_for(&asset) {
            if let Some(ts) = db::first_pnl_snapshot_ts(&pool).await {
                // RFC3339 UTC strings from `Utc::now().to_rfc3339()` compare
                // correctly as text; the DB query already relies on that.
                if first.as_deref().is_none_or(|f| ts.as_str() < f) {
                    first = Some(ts);
                }
            }
        }
    }
    Json(serde_json::json!({ "first_ts": first })).into_response()
}

/// GET /api/status
///
/// Returns the current market name each strategy is attached to, the session
/// start timestamp (RFC-3339), and per-asset Raptor connection health.
///
/// Response:
/// ```json
/// {
///   "strategy_markets": { "time_decay": "Will BTC…", … },
///   "session_started_at": "2026-06-02T14:32:01Z",
///   "raptors": {
///     "btc": { "price_connected": true, "funding_connected": true }
///   }
/// }
/// ```
#[derive(Serialize)]
struct StatusResponse {
    strategy_markets: HashMap<String, String>,
    /// [E102] Seconds since each rotation loop last ticked (`kalshi:btc`,
    /// `intl:eth`, ...). The process watchdog counts any loop's tick, so a
    /// single stuck loop shows only here and in the stall warning.
    rotation_loops: std::collections::BTreeMap<String, u64>,
    /// Whether the LLM Advisor is switched on (env override or compile default).
    llm_advisor_enabled: bool,
    /// What the advisor is doing now: disabled, misconfigured, waiting, ok,
    /// failing or standing down, with the reason and the times that matter.
    llm_advisor: crate::helpers::llm_advisor::AdvisorHealth,
    /// RFC-3339 timestamp of the current session start (= process startup).
    session_started_at: String,
    /// Per-asset Binance Raptor connection health.
    raptors: HashMap<String, AssetRaptorHealth>,
    /// Markets whose order-book feed has gone dark, with seconds since the last
    /// real book. Empty is the healthy case.
    ///
    /// Reported because nothing else does. The Raptor health above covers the
    /// SIGNAL feeds; when the venue's own book stopped arriving, health stayed
    /// 200, the squadron stayed PATROLLING and the Maker went on logging
    /// "✅ Maker quoting" — every gate correctly declined to trade an empty
    /// book, and declining quietly is indistinguishable from a quiet market.
    dark_market_feeds: Vec<DarkFeed>,
    /// [E130] The book tape's switch, counters and disk use.
    book_tape: crate::helpers::book_tape::TapeStats,
    /// [E109] The venue's own pause, when it publishes one and it holds:
    /// Kalshi's Thursday closing hours or an exchange halt. While it holds the
    /// engine evaluates no entries, and a dark book is the pause, not a fault.
    /// `None` is the open case, and the only case on a venue without a flag.
    #[serde(skip_serializing_if = "Option::is_none")]
    venue_trading_paused: Option<crate::helpers::venue_status::Pause>,
    /// The bookmaker feed (The Odds API): last success, failing since, the last
    /// error. A box whose key was cancelled sat for five days with an idle
    /// sports slot and no other sign (2026-10-18 to 10-23).
    odds_feed: crate::raptors::sports_ledger::OddsFeedHealth,
    /// [E136] Entries the engine itself is holding, with the reason: today
    /// the daily drawdown limit, one row per guard scope it last found
    /// tripped. Empty is the trading case.
    trading_halts: Vec<crate::vipers::DrawdownHalt>,
    /// [E147] Resting orders the last start found on the account that DRADIS
    /// did not place, and left alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    other_orders: Option<crate::venues::ownership::OtherOrders>,
}


/// Report a missing database pool at a severity that matches the situation.
///
/// Before the operator finishes Setup the engine is parked and has no pool, but
/// the Control Tower dashboard polls regardless — a fresh AMI logged 32 ERROR
/// lines in its first minute for a state that is expected, self-resolving, and
/// the direct consequence of parking on purpose. That undercuts the calm the
/// park fix was meant to create: a buyer watching the log during setup sees a
/// wall of red.
///
/// Once the trading loop has started, a missing pool IS an error and still says
/// so.
fn log_pool_unavailable(what: &str, asset: Option<&str>) {
    if crate::helpers::watchdog::is_parked_for_setup() {
        debug!("Database pool not available for {what} — engine parked awaiting setup");
        return;
    }
    // An asset this instance does not trade has no pool BY DESIGN, so a request
    // for one is an expected condition rather than a fault. The Control Tower
    // asks per-asset regardless of what is configured, so on 2026-08-28 a
    // BTC-only instance logged six ERROR lines the moment the dashboard was
    // opened: three endpoints times eth and sol. A customer who has done nothing
    // wrong should not see red on first load.
    //
    // An EMPTY pool set is different, and stays an error: that means nothing is
    // initialized at all, which is a real fault rather than an unconfigured asset.
    if let Some(a) = asset {
        let known = db::available_assets();
        if !known.is_empty() && !known.iter().any(|k| k.eq_ignore_ascii_case(a)) {
            debug!(
                "Database pool not available for {what} — asset '{a}' is not traded \
                 on this instance (configured: {})",
                known.join(", "),
            );
            return;
        }
    }
    error!("Database pool not available for {what}");
}

async fn get_status(State(s): State<ApiState>) -> Response {
    debug!("Received GET /api/status request");
    let markets = s.markets_rx.borrow().clone();
    let raptors = s.raptor_health_rx.borrow().clone();
    let session_started_at = db::current_session_id().to_string();
    let dark_market_feeds: Vec<DarkFeed> = crate::state::price_state::book_feed::dark_markets()
        .into_iter()
        .map(|(market, market_name, secs)| DarkFeed { market, market_name, dark_for_secs: secs })
        .collect();
    debug!("Successfully retrieved status");
    Json(StatusResponse {
        strategy_markets: markets,
        rotation_loops: crate::helpers::rotation::loop_ages(),
        llm_advisor_enabled: crate::helpers::llm_advisor::advisor_enabled_setting(),
        llm_advisor: crate::helpers::llm_advisor::advisor_health(),
        session_started_at, raptors, dark_market_feeds,
        book_tape: crate::helpers::book_tape::stats(),
        venue_trading_paused: crate::helpers::venue_status::snapshot(),
        odds_feed: crate::raptors::sports_ledger::odds_feed_health(),
        trading_halts: crate::vipers::drawdown_halts(),
        other_orders: crate::venues::ownership::other_orders(),
    }).into_response()
}

/// GET /api/telemetry
///
/// Returns the live signal snapshot for every asset's Raptors — the same
/// `AssetRaptorHealth` map exposed under `/api/status.raptors`, but on a
/// dedicated lightweight endpoint the Control Tower Telemetry view can poll at
/// a high cadence (every ~2 s) to build rolling signal graphs.
///
/// Response (keyed by asset symbol):
/// ```json
/// {
///   "btc": {
///     "price_connected": true, "funding_connected": true,
///     "oracle_price": 64210.5, "velocity_5s": 12.3, "velocity_1s": 4.1,
///     "acceleration": 1.2, "drift_60m": 305.0, "drift_10m": 88.0,
///     "funding_rate": 0.00012
///   }
/// }
/// ```
async fn get_telemetry(State(s): State<ApiState>) -> Response {
    debug!("Received GET /api/telemetry request");
    let raptors = s.raptor_health_rx.borrow().clone();
    Json(raptors).into_response()
}

/// Query params for telemetry history.
#[derive(Deserialize)]
struct TelemetryHistoryQuery {
    asset: Option<String>,
    limit: Option<usize>,
}

/// GET /api/telemetry/history?asset=btc&limit=900
///
/// Returns up to `limit` most-recent telemetry samples (oldest→newest) for the
/// given asset from the server-side ring buffer. Defaults to the primary asset
/// and the full retained window (1 hour). This durable history lets the Control
/// Tower Telemetry view survive reloads and scrub back over past signal windows.
async fn get_telemetry_history(
    State(s): State<ApiState>,
    Query(q): Query<TelemetryHistoryQuery>,
) -> Response {
    debug!("Received GET /api/telemetry/history request");
    let limit = q.limit.unwrap_or(TELEMETRY_HISTORY_CAP).clamp(1, TELEMETRY_HISTORY_CAP);
    let hist = match s.telemetry_history.lock() {
        Ok(h) => h,
        Err(poisoned) => poisoned.into_inner(),
    };
    // Resolve asset: explicit param (lowercased), else the first (primary) key.
    let key = q.asset
        .map(|a| a.to_lowercase())
        .or_else(|| hist.keys().next().cloned());
    let samples: Vec<TelemetrySample> = match key.as_deref().and_then(|k| hist.get(k)) {
        Some(buf) => {
            let start = buf.len().saturating_sub(limit);
            buf.iter().skip(start).cloned().collect()
        }
        None => Vec::new(),
    };
    Json(samples).into_response()
}

/// GET /api/telemetry/assets
///
/// Returns the list of asset keys that have raptor telemetry data (i.e. keys
/// present in the telemetry history ring buffer). This is the set of crypto
/// underlyings actively monitored by raptors — distinct from the full DB
/// pool list returned by `/api/assets`, which also includes venue-only
/// databases (e.g. "kalshi") that have no raptor signal data.
async fn get_telemetry_assets(State(s): State<ApiState>) -> Response {
    let hist = match s.telemetry_history.lock() {
        Ok(h) => h,
        Err(poisoned) => poisoned.into_inner(),
    };
    let mut assets: Vec<String> = hist.keys()
        .filter(|k| !k.is_empty())
        .cloned()
        .collect();
    assets.sort();
    Json(assets).into_response()
}

/// GET /api/trades?limit=100&asset=btc
///
/// Returns up to `limit` completed trades, newest first.
/// Each row: { ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason }
async fn get_trades(Query(q): Query<AssetQuery>) -> Response {
    debug!("Received GET /api/trades request with limit: {:?}", q.limit);
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    // Unscoped reads span EVERY shard — see db::pools_for_opt. A venue that
    // shards by wing (Polymarket US) writes nothing to its primary pool, so the
    // single-pool read the dashboard issues returned an empty log while trades
    // were landing.
    if q.asset.is_none() {
        let mut all: Vec<db::TradeRow> = Vec::new();
        for pool in db::pools_for_opt(None) {
            all.extend(db::get_recent_trades(&pool, limit).await);
        }
        all.sort_by(|a, b| b.ts.cmp(&a.ts));
        all.truncate(limit as usize);
        return Json(all).into_response();
    }
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => {
            let trades = db::get_recent_trades(&pool, limit).await;
            debug!("Successfully retrieved trades");
            Json(trades).into_response()
        },
        None       => {
            log_pool_unavailable(&format!("GET /api/trades (asset={:?})", q.asset), q.asset.as_deref());
            Json(Vec::<db::TradeRow>::new()).into_response()
        },
    }
}

/// GET /api/trades/stats?asset=btc[&hours=168][&strategy=Script:x][&side=yes]
///
/// Lifetime aggregates over the shard's entire trade history — count, wins,
/// losses, realized P&L, fees — or, with `hours`, over the trades booked in
/// that many trailing hours ([E88]: the portfolio chart's window, clamped like
/// `/api/pnl/history`'s). A non-numeric `hours` is a 400 from the extractor. Separate from `/api/trades` on purpose: that
/// endpoint is a bounded recent window for the trade *list*, and summing it
/// client-side silently truncated every "total" card on the dashboard.
async fn get_trade_stats(Query(q): Query<AssetQuery>) -> Response {
    // Summed across every shard when unscoped. These are the dashboard's "total"
    // cards, so reading one shard on a wing-sharded venue reported zero trades
    // and zero P&L while both were accumulating elsewhere.
    if q.asset.is_none() {
        let mut agg = db::TradeStatsRow {
            count: 0, wins: 0, losses: 0, realized_pnl: 0.0, fees: 0.0,
            first_ts: None, last_ts: None,
        };
        for pool in db::pools_for_opt(None) {
            let s = db::get_trade_stats_window_filtered(&pool, q.hours, q.strategy.as_deref(), q.side.as_deref()).await;
            agg.count += s.count;
            agg.wins += s.wins;
            agg.losses += s.losses;
            agg.realized_pnl += s.realized_pnl;
            agg.fees += s.fees;
            // Earliest first_ts and latest last_ts across the whole venue.
            agg.first_ts = match (agg.first_ts.take(), s.first_ts) {
                (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
                (a, b) => a.or(b),
            };
            agg.last_ts = match (agg.last_ts.take(), s.last_ts) {
                (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
                (a, b) => a.or(b),
            };
        }
        return Json(agg).into_response();
    }
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => Json(db::get_trade_stats_window_filtered(&pool, q.hours, q.strategy.as_deref(), q.side.as_deref()).await).into_response(),
        None => {
            log_pool_unavailable(&format!("GET /api/trades/stats (asset={:?})", q.asset), q.asset.as_deref());
            Json(db::TradeStatsRow {
                count: 0, wins: 0, losses: 0, realized_pnl: 0.0, fees: 0.0,
                first_ts: None, last_ts: None,
            }).into_response()
        }
    }
}

/// Venue income ([E57]): rebates and rewards the venue paid the wallet outside
/// any trade.
///
/// `supported` is false on venues whose income DRADIS does not read, and
/// `last_polled_at` is null until the first read completes; the totals are
/// null in both cases, because "no income" and "not read" are different facts
/// and the dashboard must not render the second as $0.00 ([B43]).
#[derive(Serialize)]
struct VenueIncomeResponse {
    supported: bool,
    last_polled_at: Option<String>,
    /// All recorded credits.
    total: Option<String>,
    /// Credits dated at or after the current session's start.
    session: Option<String>,
    by_kind: std::collections::BTreeMap<String, String>,
    count: usize,
    rows: Vec<db::VenueIncomeRow>,
}

/// Sum the ledger's rows: total, those credited at or after `session_start`
/// (an RFC 3339 timestamp), and per kind.
fn summarize_venue_income(
    rows: &[db::VenueIncomeRow],
    session_start: &str,
) -> (Decimal, Decimal, std::collections::BTreeMap<String, Decimal>) {
    let session_start = chrono::DateTime::parse_from_rfc3339(session_start).ok();
    let mut total = Decimal::ZERO;
    let mut session = Decimal::ZERO;
    let mut by_kind = std::collections::BTreeMap::new();
    for r in rows {
        let Ok(amount) = Decimal::from_str_exact(&r.amount) else { continue };
        total += amount;
        *by_kind.entry(r.kind.clone()).or_insert(Decimal::ZERO) += amount;
        let credited = chrono::DateTime::parse_from_rfc3339(&r.credited_at).ok();
        if let (Some(c), Some(s)) = (credited, session_start) {
            if c >= s { session += amount; }
        }
    }
    (total, session, by_kind)
}

/// GET /api/venue-income
async fn get_venue_income() -> Response {
    #[cfg(feature = "intl_clob")]
    let last_polled = crate::tasks::venue_income::last_polled_at();
    #[cfg(not(feature = "intl_clob"))]
    let last_polled: Option<chrono::DateTime<chrono::Utc>> = None;
    let supported = cfg!(feature = "intl_clob");

    // Written to the primary shard, but read from every shard: the ledger is
    // wallet-level, and if the primary ever changes (a multi-asset instance
    // restored with a different asset order) the next poll re-backfills the
    // whole history into the new primary. Deduplicating on the venue's own key
    // keeps both copies from being counted, and keeps the old one visible.
    let mut rows = Vec::new();
    if supported {
        let mut seen = std::collections::HashSet::new();
        for pool in db::all_pools() {
            for r in db::venue_income_rows(&pool).await {
                if seen.insert((r.tx_hash.clone(), r.kind.clone())) {
                    rows.push(r);
                }
            }
        }
        rows.sort_by(|a, b| b.credited_at.cmp(&a.credited_at));
    }
    let known = supported && last_polled.is_some();
    let (total, session, by_kind) = summarize_venue_income(&rows, db::current_session_id());
    Json(VenueIncomeResponse {
        supported,
        last_polled_at: last_polled.map(|t| t.to_rfc3339()),
        total: known.then(|| total.to_string()),
        session: known.then(|| session.to_string()),
        by_kind: by_kind.into_iter().map(|(k, v)| (k, v.to_string())).collect(),
        count: rows.len(),
        rows,
    })
    .into_response()
}

/// GET /api/positions?asset=btc
///
/// Returns all currently open positions for this session (inserted on entry, removed on exit).
/// Covers all strategies and both ghost/live modes so the UI always has a complete picture
/// of in-flight positions even before they appear as completed trades.
/// GET /api/positions/quotes?asset=btc
///
/// Live bid/ask/mid for every open position, straight from the venue.
///
/// The Trade Log's mark price is refreshed by a 300s chain-sync sweep reading
/// the indexer-backed Data API. That is fine for a dashboard glance and useless
/// for the thing an operator actually does with it: deciding whether to close a
/// position by hand right now. On 2026-08-30 an operator watched $0.82 on a
/// position the book had at $0.98, sixteen cents adrift on a binary minutes from
/// resolution.
///
/// The BID is the number that matters here and it is returned first. A manual
/// exit sells into the bid, so the mid flatters the decision on a wide book; the
/// mid is returned too because that is what a portfolio is conventionally marked
/// at, but the two are labeled rather than silently interchanged.
///
/// Results are cached for `position_quote_ttl_secs`. That bounds repeat asks
/// within the window; it is NOT single-flight, so concurrent viewers who both
/// miss will both fetch. At the default TTL the dashboard's poll deliberately
/// outruns the window — freshness is the whole point of this endpoint.
///
/// `?fresh=1` skips the cache read and refetches every open position from the
/// venue. It is the Trade Log's manual refresh control: the automatic poll is
/// paced for a dashboard left open all day, and an operator deciding whether to
/// close a position by hand needs the book as of now. The refetch still writes
/// through to the cache, so the press benefits every other viewer too.
///
/// Venue-neutral since 1.5.1: the quotes come through the `Execution` trait,
/// the way Helm's validator reads the book. Until then this handler was built
/// for Polymarket International only and the route did not exist on the other
/// builds, so on Kalshi and Polymarket US an open position never got a mark:
/// no loop refreshes `current_price` there, the Trade Log's live-quote poll
/// got a 405, and every in-flight row showed no unrealized P&L at all. The
/// first real Anchor fill on a Kalshi instance (2026-10-21) sat that way.
async fn get_position_quotes(State(s): State<ApiState>, Query(q): Query<AssetQuery>) -> Response {
    use std::collections::HashMap as StdHashMap;
    use std::sync::{Mutex as StdMutex, OnceLock};
    use std::time::Instant;

    #[derive(Clone, Serialize)]
    struct Quote {
        token_id: String,
        /// What a sale would execute against right now. `null` when the venue
        /// has no bid, which is itself the answer: the position cannot be sold.
        bid: Option<String>,
        ask: Option<String>,
        mid: Option<String>,
        /// Age of this quote in seconds. Zero means it was just fetched.
        age_secs: u64,
        /// The venue answered. False when the read failed or timed out, in
        /// which case the empty sides mean "unknown", not "no bid".
        fetched: bool,
        /// What the venue has resolved this leg at, when its market has
        /// closed and been determined but the payout has not been booked yet
        /// (Kalshi runs a 30-minute settlement timer after an hourly market
        /// is determined). Asked only when the venue answered with an empty
        /// book, which is the one case the operator cannot read: an open
        /// market nobody is quoting looks the same as a closed one. `null`
        /// when the market is open, the venue could not say, or no resolver
        /// is installed. [B128]
        settled: Option<String>,
    }

    static CACHE: OnceLock<StdMutex<StdHashMap<String, (Quote, Instant)>>> = OnceLock::new();
    let cache = CACHE.get_or_init(|| StdMutex::new(StdHashMap::new()));
    // A venue's resolution is final, so it is asked for once per token: the
    // quote cache is 2 s by default against a 4 s poll, and a settled hourly
    // position would otherwise cost a market read every poll for the half
    // hour its payout takes. Pruned to the open positions on every pass.
    static SETTLED: OnceLock<StdMutex<StdHashMap<String, String>>> = OnceLock::new();
    let settled_memo = SETTLED.get_or_init(|| StdMutex::new(StdHashMap::new()));

    let Some(asset) = q.asset.clone() else {
        return (StatusCode::BAD_REQUEST, "asset query parameter is required").into_response();
    };
    // `asset` is the Trade Log's shard selector. On Polymarket International
    // that is a squadron asset with a session of its own; on Kalshi and
    // Polymarket US the shard is the venue ("kalshi", "us") and no session
    // carries that name. A build serves exactly one venue, so every session
    // holds the same venue handle and the primary's quotes the same book.
    let Some(session) = s.cag.session_for_asset(&asset).or_else(|| s.cag.session()) else {
        return (StatusCode::BAD_REQUEST, "Asset not found").into_response();
    };
    let Some(pool) = db::pool_for_opt_retry(Some(&asset)).await else {
        return (StatusCode::SERVICE_UNAVAILABLE, "database not ready").into_response();
    };

    let ttl = std::time::Duration::from_secs(
        s.config_rx.borrow().position_quote_ttl_secs.max(1),
    );

    // An explicit refresh skips the cache READ but still writes through below,
    // so one operator pressing refresh also re-primes the entry every polling
    // viewer is served from. Bypassing the write instead would leave the stale
    // entry in place and make the button a no-op for everyone else.
    //
    // Two limits, because this parameter is an amplifier: each bypassed position
    // costs two sequential venue REST calls, made with the SAME credentials the
    // engine trades on, so an unthrottled caller does not merely slow the
    // dashboard — it can get the trading path rate-limited.
    //
    //  * Read-only deployments (the public demo) never honor it. Nobody there is
    //    about to close a position by hand, which is the only thing it is for.
    //  * Otherwise a floor of `FRESH_BYPASS_MIN_INTERVAL` between bypasses, which
    //    is far below a human refresh cadence and far above a loop's. The button
    //    disables itself while in flight; this bounds every other caller,
    //    including one with no API key on an exposed :9000.
    const FRESH_BYPASS_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);
    static LAST_BYPASS: OnceLock<StdMutex<Option<Instant>>> = OnceLock::new();
    let bypass_cache = q.fresh.unwrap_or(0) != 0
        && !s.read_only
        && {
            let cell = LAST_BYPASS.get_or_init(|| StdMutex::new(None));
            match cell.lock() {
                Ok(mut last) => {
                    let ok = last.map_or(true, |t| t.elapsed() >= FRESH_BYPASS_MIN_INTERVAL);
                    if ok { *last = Some(Instant::now()); }
                    ok
                }
                // A poisoned lock must not become a way to bypass the throttle.
                Err(_) => false,
            }
        };

    let mut out: Vec<Quote> = Vec::new();
    let mut open = db::get_open_positions(&pool).await;
    open.extend(crate::external::store::as_open_positions(&pool).await);
    for pos in open {
        // Serve from cache when it is young enough. The lock is a std Mutex held
        // only for the lookup — never across the awaits below.
        if !bypass_cache {
            if let Ok(guard) = cache.lock() {
                if let Some((q, at)) = guard.get(&pos.token_id) {
                    if at.elapsed() < ttl {
                        let mut q = q.clone();
                        q.age_secs = at.elapsed().as_secs();
                        out.push(q);
                        continue;
                    }
                }
            }
        }

        // Through the `Execution` trait, so every venue answers in its own
        // terms: Kalshi and Polymarket US derive the NO leg from their one
        // YES-side book. A zero is not a price: a venue reports it for an
        // empty side, and passing it through would paint a $0.0000 row wearing
        // the green "bid" badge, with unrealized P&L of the entire position.
        // Missing stays missing: the caller is an operator deciding whether to
        // sell, and an invented number is worse than a blank.
        use crate::venues::core::Execution as _;
        let leg = crate::venues::core::MarketId::new(pos.token_id.as_str());
        let (bid, ask, fetched) = match tokio::time::timeout(
            std::time::Duration::from_secs(5),
            session.venue.quote_both(&leg),
        ).await {
            Ok(Ok((b, a))) => (b.filter(|p| *p > Decimal::ZERO), a.filter(|p| *p > Decimal::ZERO), true),
            Ok(Err(e)) => { debug!("quote: fetch failed for {}: {e}", pos.token_id); (None, None, false) }
            Err(_)     => { debug!("quote: fetch timed out for {}", pos.token_id); (None, None, false) }
        };
        let mid = match (bid, ask) {
            (Some(b), Some(a)) => Some((b + a) / Decimal::TWO),
            _ => None,
        };
        // An empty book the venue vouched for: ask the settlement resolver
        // whether the market is over. Kalshi and Polymarket US resolve from
        // the leg alone; Polymarket International needs the condition id,
        // which the position row does not carry, and answers Unknown, so its
        // caption stays as before. Bounded like the quote, cached with it.
        let known = settled_memo.lock().ok().and_then(|m| m.get(&pos.token_id).cloned());
        let settled = if known.is_some() {
            known
        } else if fetched && bid.is_none() && ask.is_none() {
            match tokio::time::timeout(
                std::time::Duration::from_secs(5),
                crate::venues::core::resolve_leg("", &leg),
            ).await {
                Ok(Some(crate::venues::core::TokenResolution::Resolved(px))) => {
                    let px = px.to_string();
                    if let Ok(mut m) = settled_memo.lock() { m.insert(pos.token_id.clone(), px.clone()); }
                    Some(px)
                }
                _ => None,
            }
        } else {
            None
        };

        // Write the mid through so every DB-derived consumer inherits the
        // freshness instead of waiting for the next 300s sweep.
        //
        // `refresh_position_mark`, which does not confirm the row: the
        // latter also confirms the row, and a book existing is not evidence a
        // fill happened. See that function's doc for the fabricated-trade chain
        // that caused. Skipped entirely in read-only mode, where a GET must not
        // write.
        if let Some(m) = mid {
            if !s.read_only {
                db::refresh_position_mark(&pool, &pos.token_id, m).await;
            }
        }

        let quote = Quote {
            token_id: pos.token_id.clone(),
            bid: bid.map(|d| d.to_string()),
            ask: ask.map(|d| d.to_string()),
            mid: mid.map(|d| d.to_string()),
            age_secs: 0,
            fetched,
            settled,
        };
        if let Ok(mut guard) = cache.lock() {
            guard.insert(pos.token_id.clone(), (quote.clone(), Instant::now()));
            // Drop tokens that are no longer open so a long session's rotations
            // cannot grow this without bound.
            guard.retain(|_, (_, at)| at.elapsed().as_secs() < 3600);
        }
        out.push(quote);
    }
    if let Ok(mut m) = settled_memo.lock() {
        m.retain(|t, _| out.iter().any(|q| q.token_id == *t));
    }

    Json(out).into_response()
}

async fn get_open_positions(Query(q): Query<AssetQuery>) -> Response {
    debug!("Received GET /api/positions request");
    if q.asset.is_none() {
        let mut all: Vec<db::OpenPositionRow> = Vec::new();
        for pool in db::pools_for_opt(None) {
            all.extend(db::get_open_positions(&pool).await);
            all.extend(crate::external::store::as_open_positions(&pool).await);
        }
        return Json(all).into_response();
    }
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => {
            let mut positions = db::get_open_positions(&pool).await;
            positions.extend(crate::external::store::as_open_positions(&pool).await);
            Json(positions).into_response()
        },
        None => {
            log_pool_unavailable(&format!("GET /api/positions (asset={:?})", q.asset), q.asset.as_deref());
            Json(Vec::<db::OpenPositionRow>::new()).into_response()
        },
    }
}

/// GET /api/positions/pending?asset=btc
///
/// Returns only pending positions (Viper Launches) - orders placed but not yet confirmed on-chain.
async fn get_pending_positions(Query(q): Query<AssetQuery>) -> Response {
    debug!("Received GET /api/positions/pending request");
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => {
            let positions = db::get_pending_positions(&pool).await;
            Json(positions).into_response()
        },
        None => {
            log_pool_unavailable(&format!("GET /api/positions/pending (asset={:?})", q.asset), q.asset.as_deref());
            Json(Vec::<db::OpenPositionRow>::new()).into_response()
        },
    }
}

/// GET /api/positions/confirmed?asset=btc
///
/// Returns only confirmed positions (Viper Missions In-Flight) - verified on-chain.
async fn get_confirmed_positions(Query(q): Query<AssetQuery>) -> Response {
    debug!("Received GET /api/positions/confirmed request");
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => {
            let mut positions = db::get_confirmed_positions(&pool).await;
            positions.extend(crate::external::store::as_open_positions(&pool).await);
            Json(positions).into_response()
        },
        None => {
            log_pool_unavailable(&format!("GET /api/positions/confirmed (asset={:?})", q.asset), q.asset.as_deref());
            Json(Vec::<db::OpenPositionRow>::new()).into_response()
        },
    }
}

/// DELETE /api/positions/{token_id}?asset=btc
///
/// Purges a specific row from `open_positions` by token_id (decimal U256 string).
async fn delete_open_position(Path(token_id): Path<String>, Query(q): Query<AssetQuery>) -> Response {
    debug!("Received DELETE /api/positions/{}", token_id);
    let pool = match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(p) => p,
        None => {
            log_pool_unavailable(&format!("DELETE /api/positions (asset={:?})", q.asset), q.asset.as_deref());
            return (StatusCode::SERVICE_UNAVAILABLE, "DB unavailable").into_response();
        }
    };
    match sqlx::query("DELETE FROM open_positions WHERE token_id = ?")
        .bind(&token_id)
        .execute(&pool)
        .await
    {
        Ok(r) if r.rows_affected() > 0 => {
            info!("️ Purged stale open_position row for token {}", &token_id[..token_id.len().min(20)]);
            (StatusCode::OK, format!("Deleted {} row(s)", r.rows_affected())).into_response()
        }
        Ok(_) => {
            warn!("DELETE /api/positions/{}: token_id not found in open_positions", token_id);
            (StatusCode::NOT_FOUND, "token_id not found").into_response()
        }
        Err(e) => {
            error!("DELETE /api/positions/{} DB error: {}", token_id, e);
            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
        }
    }
}

/// POST /api/positions/sync
///
/// Triggers an immediate two-way reconciliation of the `open_positions` DB table
/// against the wallet's live on-chain holdings via the Polymarket Data API:
///
///   PURGE  — removes rows for tokens no longer held on-chain (settled, expired,
///            redeemed, or sold externally on the Polymarket UI).
///   ADOPT  — re-inserts on-chain positions that have no DB row.
///
/// Normally runs automatically at startup and every 300 s.  Call this endpoint
/// after manually "clearing" settled losses in the Polymarket UI to immediately
/// reflect the cleared state in DRADIS without waiting for a bot restart.
///
/// Returns: `{ "message": "Chain sync complete" }`
#[cfg(feature = "intl_clob")]
async fn sync_positions(State(s): State<ApiState>) -> Response {
    info!(" Manual chain-sync triggered via POST /api/positions/sync");
    sync_open_positions_with_chain(s.safe_address).await;
    (StatusCode::OK, Json(serde_json::json!({ "message": "Chain sync complete" }))).into_response()
}

/// POST /api/positions/manual-exit
///
/// The Trade Log's Close Now: sell one open position at the live bid, on any
/// venue, and book what actually happened.
///
/// Venue-neutral by construction. Until 1.5.4 this handler was on-chain code (a
/// `U256` token, a CLOB price lookup, an EIP-712 exchange address) compiled only
/// into the Polymarket International build. On Kalshi and Polymarket US the
/// route did not exist, the Control Tower showed the button anyway, and pressing
/// it fell through to `/api/positions/{token_id}` for a 405 with an empty body:
/// "Close Now failed: " and nothing after the colon. Found on production
/// 2026-10-26 with a real Anchor position open ([B73]). Everything venue-specific
/// now sits behind the `Execution` trait: `best_bid` for the price, `neg_risk`
/// for the intl exchange hint, `place_order` with a fill-or-kill intent for the
/// sale, and the fee the venue charged comes back on the `Fill`.
///
/// Fill-or-kill, not fill-and-kill, on purpose. The Kalshi and US trading loops
/// keep their own position maps, which this handler cannot reach; a partial
/// fill would leave the loop guarding shares that were sold, and a later stop
/// would sell them again (on a netting venue that opens the opposite leg). All
/// or nothing keeps the loop's picture true: a full close is handed to it by
/// strategy and token through the operator-release registry, and a killed
/// order changes nothing.
/// The partial branch below stays for a venue that rounds the size, and is
/// reachable only on intl, whose loop shares `session.positions`.
///
/// Flow:
///  1. Claim the token (`db::ExitClaim`, shared with the loops' own exit arms)
///     so a stop in flight refuses this request, a stop that would fire
///     meanwhile stands aside, and a double-click is a 409. Then look the row
///     up: entry price, shares, ghost flag, entry fee.
///  2. Read the live best bid through the venue. No bid is a refusal (409):
///     a zero would price the sale at nothing.
///  3. Ghost row: book a simulated exit at the bid, with the taker fee a real
///     one would pay, and never touch the venue.
///  4. Real row: FOK sell one tick under the bid. Nothing filled is 409 and
///     touches nothing (booking an unfilled exit is what once left a real
///     position closed in the ledger and unmanaged in memory).
///  5. Record the round trip net of both legs' fees, credit the session, close
///     the row, hand the token to the loop, release the token claim so a
///     strategy can re-enter the market, and close Anchor's own ledger row so
///     its settlement sweep does not book the trade a second time.
async fn manual_exit(
    State(s): State<ApiState>,
    Json(req): Json<ManualExitRequest>,
) -> Response {
    info!(" Close Now: manual exit requested for {} [{}] on shard {}", req.token_id, req.strategy, req.asset);

    // ── Step 1: the session and the row ───────────────────────────────────────
    // The shard's own session, else the primary one: Polymarket US registers a
    // single session (`us-sports`) while its rows live in three shards, so a
    // crypto or politics row there has a pool but no session of its own. The
    // venue is one object either way; only the session P&L credit is approximate.
    let session = match s.cag.session_for_asset(&req.asset).or_else(|| {
        warn!("Close Now: shard '{}' has no session of its own; using the primary session's venue", req.asset);
        s.cag.session()
    }) {
        Some(sess) => sess,
        None => {
            warn!("Close Now: no session registered at all");
            return (StatusCode::BAD_REQUEST, format!("No session for shard '{}'", req.asset)).into_response();
        }
    };
    let pool = match db::pool_for(&req.asset) {
        Some(p) => p,
        None => {
            log_pool_unavailable(&format!("Close Now: shard {}", req.asset), Some(req.asset.as_str()));
            return (StatusCode::SERVICE_UNAVAILABLE, "DB unavailable").into_response();
        }
    };

    // [E148] A position the operator's own software opened has its own records.
    if req.strategy == crate::external::STRATEGY { return close_external(&session, &req).await; }

    // One sale per token at a time: the trading loops take the same claim for
    // their own exits, so a stop already in flight refuses this request, and a
    // stop that would fire while this runs stands aside. Released when this
    // function returns, by Drop. Taken BEFORE the row is read, so a loop exit that
    // books and closes the row cannot slip in between the read and the sale.
    let Some(_exit_claim) = db::ExitClaim::take(&req.token_id) else {
        warn!("Close Now: an exit for {} is already in flight", req.token_id);
        return (
            StatusCode::CONFLICT,
            "An exit for this position is already in flight (the engine's own stop, or another Close Now). Try again in a moment.",
        ).into_response();
    };

    #[derive(sqlx::FromRow)]
    struct PositionRow {
        entry_price: String,
        shares: String,
        /// Simulated rows hold nothing at the venue. The first version of this
        /// handler had no ghost gate and fired a REAL sell for shares the wallet
        /// did not hold; the order normally bounced, but a completed exit was
        /// booked either way.
        ghost_mode: i64,
        /// Dollars already paid to open the position. The automated exit books
        /// `entry_fee + exit_fee`; a manual close that booked neither overstated
        /// P&L by the entry fee and then deleted the row that carried it.
        entry_fee: Option<String>,
    }

    let pos_result = sqlx::query_as::<_, PositionRow>(
        "SELECT entry_price, shares, ghost_mode, entry_fee FROM open_positions WHERE token_id = ? AND strategy = ?"
    )
    .bind(&req.token_id)
    .bind(&req.strategy)
    .fetch_one(&pool)
    .await;

    let (entry_price, shares, position_is_ghost, entry_fee) = match pos_result {
        Ok(row) => {
            let entry = match Decimal::from_str(&row.entry_price) {
                Ok(p) => p,
                Err(e) => {
                    error!("Close Now: invalid entry_price in DB: {}", e);
                    return (StatusCode::INTERNAL_SERVER_ERROR, "Invalid entry price").into_response();
                }
            };
            let shares = match Decimal::from_str(&row.shares) {
                Ok(s) => s,
                Err(e) => {
                    error!("Close Now: invalid shares in DB: {}", e);
                    return (StatusCode::INTERNAL_SERVER_ERROR, "Invalid shares").into_response();
                }
            };
            let entry_fee = row.entry_fee.as_deref()
                .and_then(|f| Decimal::from_str(f).ok())
                .unwrap_or(Decimal::ZERO);
            (entry, shares, row.ghost_mode != 0, entry_fee)
        }
        Err(sqlx::Error::RowNotFound) => {
            warn!("Close Now: position not found (token={}, strategy={})", req.token_id, req.strategy);
            return (StatusCode::NOT_FOUND, "Position not found").into_response();
        }
        Err(e) => {
            error!("Close Now: database error: {}", e);
            return (StatusCode::INTERNAL_SERVER_ERROR, "Database error").into_response();
        }
    };
    if shares <= Decimal::ZERO {
        warn!("Close Now: row for {} [{}] holds {} shares — nothing to sell", req.token_id, req.strategy, shares);
        return (StatusCode::CONFLICT, "The position holds no shares").into_response();
    }

    // The venue's own identifier for the leg, exactly as the row stores it and
    // as `/api/positions` reported it to the operator. Never parsed here.
    let market = MarketId::new(req.token_id.clone());
    let venue = session.venue.clone();
    let ten = std::time::Duration::from_secs(10);

    // ── Step 2: the live bid, from the venue ───────────────────────────────────
    // The client's `current_bid` is a placeholder and is ignored: pricing a FAK
    // at 0.5 regardless of the book left every underwater position unsellable.
    // The bid is on the leg's own book: Kalshi and US quote the NO leg as the
    // complement of the YES ask, intl has a book per token.
    let bid = match tokio::time::timeout(ten, venue.best_bid(&market)).await {
        Ok(Ok(Some(b))) if b > Decimal::ZERO => b,
        Ok(Ok(_)) => {
            warn!("Close Now: no live bid on {} — cannot place a sell", market);
            return (
                StatusCode::CONFLICT,
                "No live bid to sell into. The position cannot be sold until a bid appears or the market settles.",
            ).into_response();
        }
        Ok(Err(e)) => {
            error!("Close Now: could not read the live bid for {}: {}", market, e);
            return (StatusCode::BAD_GATEWAY, format!("Could not read the live bid: {e}")).into_response();
        }
        Err(_) => {
            error!("Close Now: bid lookup for {} timed out (10s)", market);
            return (StatusCode::GATEWAY_TIMEOUT, "Bid lookup timed out").into_response();
        }
    };
    info!("Close Now: live best bid ${:.4} on {}", bid, market);

    // ── Step 3: ghost gate ─────────────────────────────────────────────────────
    // A simulated position holds nothing at the venue. Selling it for real is
    // both wrong and, when the venue happens to accept it, a real trade the
    // operator never asked for. Book the simulated exit at the live bid, with
    // the taker fee a real sale would pay (the simulated entry paid its fee the
    // same way), and stop here.
    if position_is_ghost {
        let sim_exit_fee = crate::venues::taker_fee_per_share(bid) * shares;
        let booking = book_exit(entry_price, shares, entry_fee, shares, bid, sim_exit_fee, crate::config::MIN_ORDER_SHARES);
        info!("👻 Close Now (ghost): {} shares | entry ${:.4} → bid ${:.4} | simulated P&L ${:.4} (net of ${:.4} fees)",
              shares, entry_price, bid, booking.pnl, booking.fees);

        let mut scope = close_now_scope(&pool, &req).await;
        scope.ghost = true;
        metrics::record_trade(
            &scope, booking.fees, req.strategy.clone(), req.market.clone(), req.side.clone(),
            entry_price, bid, booking.booked_shares, booking.pnl,
            operator_exit_reason(OperatorExit::Simulated, bid, shares, shares),
        ).await;
        *session.total_pnl.lock().await += booking.pnl;
        forget_position(&session, &pool, &req.strategy, &market).await;
        if req.strategy == crate::vipers::anchor_impl::STRATEGY_NAME {
            close_anchor_ledger_row(&pool, &req.asset, &req.token_id, bid, sim_exit_fee).await;
        }

        return Json(ExitResponse {
            success: true, status: "closed", ghost: true,
            order_id: String::new(),
            exit_price: bid.to_string(),
            filled_shares: shares.to_string(),
            remaining_shares: Decimal::ZERO.to_string(),
            pnl: booking.pnl.to_string(),
            fees: booking.fees.to_string(),
        }).into_response();
    }

    // ── Step 4: the sale ───────────────────────────────────────────────────────
    // The intl venue signs an order for one of two exchanges by the market's
    // neg-risk flag; the client once sent a stale, hardcoded address and got
    // "invalid POLY_GNOSIS_SAFE signature". Asked of the venue instead; the
    // others answer `false` and ignore the hint.
    let is_neg_risk = match tokio::time::timeout(ten, venue.neg_risk(&market)).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            error!("Close Now: neg_risk lookup failed for {}: {}", market, e);
            return (StatusCode::BAD_GATEWAY, format!("Could not resolve the market's exchange: {e}")).into_response();
        }
        Err(_) => {
            error!("Close Now: neg_risk lookup for {} timed out (10s)", market);
            return (StatusCode::GATEWAY_TIMEOUT, "Exchange lookup timed out").into_response();
        }
    };
    // [NET] On a venue that nets YES against NO (Kalshi, Polymarket US) a row
    // can outlive its holding: a pair the venue netted into cash waits for its
    // booking. Selling past the holding opens the opposite leg, so a sale the
    // account cannot cover in full is refused (the sale is all or nothing, see
    // above). An unread account sells as before.
    if db::venue_pair_netting(&db::venue_for_shard(&req.asset)) == db::PairNetting::Nets {
        match tokio::time::timeout(ten, venue.positions()).await {
            Ok(Ok(ps)) => {
                let held = ps.iter().find(|p| p.market == market).map(|p| p.shares).unwrap_or_default();
                if held < shares {
                    warn!("Close Now: {} holds {} of the row's {} — netted against the other leg or already sold; refused", market, held, shares);
                    return (
                        StatusCode::CONFLICT,
                        format!("The account holds {held} of this position's {shares} contracts: the rest was netted against the other leg and is booked as a pair by the settlement sweep. Nothing sold."),
                    ).into_response();
                }
            }
            Ok(Err(e)) => warn!("Close Now: positions read failed for {market} ({e}); selling the row's size"),
            Err(_) => warn!("Close Now: positions read for {market} timed out; selling the row's size"),
        }
    }
    // One tick under the live bid, floored, so the FAK is marketable and clears
    // against the resting bid: the convention every automated exit path uses.
    let sell_price = round_to_tick_size(
        (bid - crate::config::SELL_PRICE_OFFSET).max(crate::config::MIN_SELL_LIMIT_PRICE)
    );
    info!(" Close Now: FOK sell {} × {:.2} @ ${:.4} (live bid ${:.4})", market, shares, sell_price, bid);
    let intent = OrderIntent {
        market: market.clone(),
        side: Side::Sell,
        quantity: shares,
        price: sell_price,
        // All or nothing: see the handler doc. Every venue maps this to its
        // fill-or-kill (`fill_or_kill` on Kalshi, FillOrKill on US, FOK on intl).
        tif: TimeInForce::Fok,
        post_only: false,
        expiration_secs: 0,
        is_neg_risk,
        fee_bps: 0,
    };
    let fill = match tokio::time::timeout(std::time::Duration::from_secs(30), venue.place_order(intent)).await {
        Ok(Ok(f)) => f,
        Ok(Err(e)) => {
            error!("Close Now: order placement failed on {}: {}", market, e);
            return (StatusCode::INTERNAL_SERVER_ERROR, format!("Order failed: {e}")).into_response();
        }
        Err(_) => {
            // The venue may or may not have the order; a retry could sell twice.
            error!("Close Now: order placement on {} timed out (30s) — check the venue before retrying", market);
            return (
                StatusCode::GATEWAY_TIMEOUT,
                "Order placement timed out. Check the position at the venue before trying again.",
            ).into_response();
        }
    };

    // Nothing matched. The position is untouched, so touch nothing: a 2xx is
    // not a fill (Kalshi answers 200 with `fill_count: 0` for an order that
    // crossed nothing, and every venue now reports an immediate order's real
    // matched size, zero included).
    if fill.filled <= Decimal::ZERO {
        warn!("Close Now: FOK killed on {} — no fill, position left intact (order {})", market, fill.order_id);
        return (
            StatusCode::CONFLICT,
            "The order was killed — nothing filled, position unchanged. The bid may not have had the depth; try again.",
        ).into_response();
    }
    info!("✅ Close Now: FOK filled {:.2} of {:.2} @ ${:.4} on {} (order {}, fee ${:.4})",
          fill.filled, shares, fill.price, market, fill.order_id, fill.fee);

    // ── Step 5: book what filled, net of both legs' fees ──────────────────────
    // A remainder the venue can still sell is a partial, not dust.
    let booking = book_exit(entry_price, shares, entry_fee, fill.filled, fill.price, fill.fee, crate::venues::sellable_floor(crate::config::MIN_ORDER_SHARES));
    let partial = booking.partial();
    info!(" Close Now: {} — {:.2} of {:.2} shares | entry ${:.4} → exit ${:.4} | P&L ${:.4} (net of ${:.4} fees)",
          if partial { "PARTIAL" } else { "closed" },
          fill.filled, shares, entry_price, fill.price, booking.pnl, booking.fees);

    // [B145] Filed with the class and underlying the ledger already holds for
    // this market, so the auto-scaler and the per-underlying figures see it.
    metrics::record_trade(
        &close_now_scope(&pool, &req).await,
        booking.fees,
        req.strategy.clone(),
        req.market.clone(),
        req.side.clone(),
        entry_price,
        fill.price,
        booking.booked_shares,
        booking.pnl,
        operator_exit_reason(
            if partial { OperatorExit::Partial } else { OperatorExit::Full },
            fill.price, booking.booked_shares, shares,
        ),
    ).await;
    // Every automated exit credits the session; a manual one that did not left
    // the drawdown guard working from an incomplete figure.
    *session.total_pnl.lock().await += booking.pnl;

    if partial {
        // The rest is still on the book and still ours. Booking a full close
        // here is what left real shares with no strategy managing them. The
        // surviving entry fee goes with the surviving shares, as the
        // chain-adoption path rewrites it; the full fee on a reduced row would
        // be charged a second time by whatever closes the remainder.
        if let Err(e) = sqlx::query(
            // `resized_at`: the sale just booked is the part sold, not the
            // rest's own (the netted-pair and per-row sweeps match from it).
            "UPDATE open_positions SET shares = ?, entry_fee = ?, resized_at = ? WHERE token_id = ? AND strategy = ?"
        )
        .bind(booking.remaining.to_string())
        .bind(booking.remaining_entry_fee.to_string())
        .bind(chrono::Utc::now().to_rfc3339())
        .bind(&req.token_id)
        .bind(&req.strategy)
        .execute(&pool)
        .await {
            error!("Close Now: could not reduce the row after a partial fill: {e}");
        }
        let mut pos_map = session.positions.lock().await;
        for (k, p) in pos_map.iter_mut() {
            if k.strategy == req.strategy && k.market == market {
                // The automated exit computes fees from the in-memory Position,
                // so it has to scale with the row.
                if p.shares > Decimal::ZERO {
                    p.entry_fee = p.entry_fee * (booking.remaining / p.shares);
                }
                p.shares = booking.remaining;
            }
        }
        warn!("Close Now: partial fill — {:.2} shares remain open and still managed", booking.remaining);
    } else {
        forget_position(&session, &pool, &req.strategy, &market).await;
        if req.strategy == crate::vipers::anchor_impl::STRATEGY_NAME {
            close_anchor_ledger_row(&pool, &req.asset, &req.token_id, fill.price, fill.fee).await;
        }
        // [B138] A HoldAndManage lone leg sold in full: its partner's bid has
        // no pair left to complete. A partial close keeps the leg, so the
        // partner keeps resting for it.
        if crate::state::lone_leg_policy(&req.strategy) == crate::state::LoneLegPolicy::HoldAndManage {
            pull_partner_bid_after_close_now(&session, &pool, venue.as_ref(), &req.strategy, &req.market, &market).await;
        }
    }

    info!("✅ Close Now: manual exit complete — order {}", fill.order_id);
    Json(ExitResponse {
        success: true,
        status: if partial { "partial" } else { "closed" },
        ghost: false,
        order_id: fill.order_id.to_string(),
        exit_price: fill.price.to_string(),
        filled_shares: fill.filled.to_string(),
        remaining_shares: booking.remaining.to_string(),
        pnl: booking.pnl.to_string(),
        fees: booking.fees.to_string(),
    }).into_response()
}

/// What `manual_exit` answers: what happened, not what was requested.
///
/// An earlier version echoed the requested share count and the shaved limit
/// price, so a partial fill and a full one were indistinguishable to the UI
/// and the operator was shown a price they did not get.
#[derive(Serialize)]
struct ExitResponse {
    success: bool,
    /// "closed" or "partial".
    status: &'static str,
    /// The row was simulated; nothing reached the venue.
    ghost: bool,
    /// Empty for a simulated exit.
    order_id: String,
    /// Average fill price the venue reported (the live bid for a simulated exit).
    exit_price: String,
    /// Shares actually sold.
    filled_shares: String,
    /// Shares still open and still managed. "0" on a full close.
    remaining_shares: String,
    /// Net of both legs' fees.
    pnl: String,
    fees: String,
}

/// [B138] Close Now sold a `HoldAndManage` (Time Decay) lone leg in full: the
/// partner's bid still rests, and with the held leg gone there is no pair left
/// for it to complete; a fill now would be a fresh one-sided position nobody
/// chose. The partner is the strategy's other pending row on the same market.
///
/// Whose order it is decides who pulls it. The Polymarket International loop
/// shares `session.positions` with this handler, so the partner's unconfirmed
/// guard is here, and the bid is pulled through the venue trait and settled
/// here as that loop's own exit path does (pending row closed, guard and token
/// claim dropped). The Kalshi and Polymarket US loops keep their own position
/// maps and their lifecycle tracks the bid by strategy and squadron: no guard
/// here, nothing is sent from here. Those loops learn of this close through the
/// operator-release registry (`forget_position`) and pull the partner on their
/// next tick, at most one dashboard cycle later. Canceling from here by market
/// and side instead would hit orders this handler cannot tell apart (another
/// strategy's bid on the leg, a sibling squadron's; on Kalshi every order is
/// reported on the YES book, so a NO bid is a YES ask and would not even match).
async fn pull_partner_bid_after_close_now<V: Execution + ?Sized>(
    session: &crate::cag::session::SessionState,
    pool: &sqlx::SqlitePool,
    venue: &V,
    strategy: &str,
    market_name: &str,
    sold: &MarketId,
) {
    let partners: Vec<String> = match sqlx::query_scalar::<_, String>(
        "SELECT token_id FROM open_positions WHERE strategy = ? AND market = ? AND token_id != ? AND status = 'pending' AND ghost_mode = 0"
    ).bind(strategy).bind(market_name).bind(sold.as_str()).fetch_all(pool).await {
        Ok(p) => p,
        Err(e) => {
            warn!("Close Now: could not look up {strategy}'s partner leg on {market_name}: {e} — a resting partner bid is left to its loop");
            return;
        }
    };
    let ten = std::time::Duration::from_secs(10);
    for partner in partners {
        let partner_id = MarketId::new(partner.clone());
        let guard_here = session.positions.lock().await.iter()
            .any(|(k, p)| k.strategy == strategy && k.market == partner_id && p.fill_confirmed_at.is_none());
        if !guard_here {
            info!("Close Now: {strategy}'s partner bid on {partner} is its trading loop's order — the loop pulls it on its next tick, now that the lone leg's close is noted");
            continue;
        }
        let orders = match tokio::time::timeout(ten, venue.open_orders()).await {
            Ok(Ok(o)) => crate::venues::ownership::split(o).await.ours,
            Ok(Err(e)) => {
                warn!("Close Now: could not read the open orders to pull {strategy}'s partner bid on {partner}: {e} — it stays on the book");
                continue;
            }
            Err(_) => {
                warn!("Close Now: the open-orders read timed out (10s) — {strategy}'s partner bid on {partner} stays on the book");
                continue;
            }
        };
        let bids: Vec<_> = orders.iter().filter(|o| o.market == partner_id && o.side == Side::Buy).collect();
        if bids.is_empty() {
            info!("Close Now: partner leg {partner} had no resting bid to pull — its pending row is left for its sync task to resolve");
            continue;
        }
        let mut pulled = 0usize;
        for o in bids {
            match tokio::time::timeout(ten, venue.cancel(o.order_id.clone())).await {
                Ok(Ok(())) => {
                    pulled += 1;
                    info!("🧹 Close Now: pulled {strategy}'s partner bid {} on {partner} — the held leg was sold, no pair left to complete", o.order_id);
                }
                Ok(Err(e)) => warn!("Close Now: cancel of {strategy}'s partner bid {} on {partner} refused: {e} — if it filled, its sync task confirms it", o.order_id),
                Err(_) => warn!("Close Now: cancel of {strategy}'s partner bid {} on {partner} timed out (10s) — check the venue", o.order_id),
            }
        }
        if pulled > 0 {
            db::close_pending_open_position(pool, &partner).await;
            session.positions.lock().await.retain(|k, p| !(k.strategy == strategy && k.market == partner_id && p.fill_confirmed_at.is_none()));
            session.token_ownership.lock().await.remove(&partner_id);
        }
    }
}

/// Close the row, hand the token to the trading loop, drop every squadron's
/// in-memory entry for the pair and release the token claim.
///
/// The Kalshi and US loops keep their own position maps that this handler
/// cannot reach, so the close is recorded by strategy and token in the
/// operator-release registry: the owning loop drops its guard the moment it
/// would next act on it (its exit arm checks the registry before selling) and
/// on its dashboard tick otherwise. Not the settlement sweep's registry, which
/// any loop drains whole and which clears every strategy's entry for the token.
/// On intl the loop shares `session.positions`, which is cleared here directly
/// as well. The operator names a strategy and a token,
/// not a squadron, so every squadron's entry for that pair goes; with one
/// squadron per shard that is exactly one. Without the ownership release the
/// token stayed claimed for the rest of the session and no strategy could
/// re-enter it, which is invisible until an operator wonders why nothing trades
/// a market they exited hours ago.
async fn forget_position(
    session: &crate::cag::session::SessionState,
    pool: &sqlx::SqlitePool,
    strategy: &str,
    market: &MarketId,
) {
    db::close_open_position(pool, strategy, market.as_str()).await;
    db::note_operator_release(strategy, market.as_str());
    {
        let mut pos_map = session.positions.lock().await;
        let before = pos_map.len();
        pos_map.retain(|k, _| !(k.strategy == strategy && &k.market == market));
        if before - pos_map.len() > 1 {
            warn!("Close Now: removed {} squadrons' entries for {}/{}", before - pos_map.len(), strategy, market);
        }
    }
    session.token_ownership.lock().await.remove(market);
}

/// Close the Anchor ledger's entry-lane row for a position the operator sold.
///
/// Anchor keeps its own ledger (`anchor_shadow`) and books its own settlements
/// from it. A row whose position was sold by hand would otherwise stay open,
/// and at the close `book_settlement` would find no `open_positions` row
/// claiming the token and write a second, simulated settlement for a trade the
/// trade log already shows as an operator exit. The lane record keeps the trade
/// at the price it actually ended at, net of both fees; the control lane's row
/// for the same market is untouched and settles on its own.
async fn close_anchor_ledger_row(pool: &sqlx::SqlitePool, asset: &str, token_id: &str, exit_price: Decimal, exit_fee: Decimal) {
    use rust_decimal::prelude::ToPrimitive;
    let Some(rows) = db::anchor_shadow_open_rows(pool, asset).await else {
        warn!("Close Now: could not read the Anchor ledger for {asset}; its row for {token_id} stays open");
        return;
    };
    let px = exit_price.to_f64().unwrap_or(0.0);
    let exit_fee = exit_fee.to_f64().unwrap_or(0.0);
    for row in rows.into_iter().filter(|r| r.token_id == token_id && r.lane == db::ANCHOR_LANE_ENTRY) {
        let pnl = (px - row.entry_price) * row.shares - row.entry_fee * row.shares - exit_fee;
        if db::anchor_shadow_close(pool, row.id, px, "operator exit", pnl).await {
            info!("⚓ Close Now: Anchor ledger row {} closed at ${px:.4} (P&L ${pnl:.4})", row.id);
        }
    }
}

/// The ledger consequences of one exit fill against one open row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExitBooking {
    /// Shares still open after this fill; zero on a full close.
    pub remaining: Decimal,
    /// Shares written to the ledger: the fill, or the whole row when what is
    /// left is dust.
    pub booked_shares: Decimal,
    /// Entry fee attributed to the booked shares.
    pub entry_fee_booked: Decimal,
    /// Entry fee left on the reduced row; zero on a full close.
    pub remaining_entry_fee: Decimal,
    /// Both legs: the booked share of the entry fee plus the exit fee.
    pub fees: Decimal,
    /// `(fill − entry) × booked − fees`.
    pub pnl: Decimal,
}

impl ExitBooking {
    pub fn partial(&self) -> bool { self.remaining > Decimal::ZERO }
}

/// Book an exit fill of `filled` shares at `fill_price` against a row of
/// `shares` bought at `entry_price` for `entry_fee`, where the venue charged
/// `exit_fee` for the sale.
///
/// A remainder below `min_order_shares` cannot be traded, so it is not a
/// partial fill: it is a full close with dust, booked at the fill price. A
/// tighter threshold would manufacture sub-minimum positions that no exit path
/// could ever close, which is the one failure mode a manual exit must not
/// create. On a real partial the entry fee is prorated to the booked shares and
/// the rest stays on the row for whatever closes the remainder.
pub fn book_exit(
    entry_price: Decimal,
    shares: Decimal,
    entry_fee: Decimal,
    filled: Decimal,
    fill_price: Decimal,
    exit_fee: Decimal,
    min_order_shares: Decimal,
) -> ExitBooking {
    let remaining_raw = (shares - filled).max(Decimal::ZERO);
    let partial = remaining_raw >= min_order_shares;
    let remaining = if partial { remaining_raw } else { Decimal::ZERO };
    let booked_shares = if partial { filled } else { shares };
    let entry_fee_booked = if partial && shares > Decimal::ZERO {
        entry_fee * (booked_shares / shares)
    } else {
        entry_fee
    };
    let remaining_entry_fee = (entry_fee - entry_fee_booked).max(Decimal::ZERO);
    let fees = entry_fee_booked + exit_fee;
    let pnl = (fill_price - entry_price) * booked_shares - fees;
    ExitBooking { remaining, booked_shares, entry_fee_booked, remaining_entry_fee, fees, pnl }
}

#[cfg(test)]
mod manual_exit_booking_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// A fill of the whole row closes it: every share booked, the whole entry
    /// fee plus the exit fee netted, nothing left on the row.
    #[test]
    fn a_full_fill_books_every_share_net_of_both_fees() {
        let b = book_exit(dec!(0.38), dec!(5), dec!(0.07), dec!(5), dec!(0.55), dec!(0.09), dec!(1));
        assert!(!b.partial());
        assert_eq!(b.booked_shares, dec!(5));
        assert_eq!(b.remaining, dec!(0));
        assert_eq!(b.fees, dec!(0.16));
        assert_eq!(b.remaining_entry_fee, dec!(0));
        // (0.55 − 0.38) × 5 − 0.16
        assert_eq!(b.pnl, dec!(0.69));
    }

    /// A partial fill above the minimum order size books only what sold, with
    /// the entry fee split pro rata, and leaves the rest open with its share.
    #[test]
    fn a_partial_fill_prorates_the_entry_fee_and_leaves_the_rest_open() {
        let b = book_exit(dec!(0.40), dec!(10), dec!(0.20), dec!(4), dec!(0.50), dec!(0.05), dec!(1));
        assert!(b.partial());
        assert_eq!(b.booked_shares, dec!(4));
        assert_eq!(b.remaining, dec!(6));
        assert_eq!(b.entry_fee_booked, dec!(0.08));
        assert_eq!(b.remaining_entry_fee, dec!(0.12));
        assert_eq!(b.fees, dec!(0.13));
        // (0.50 − 0.40) × 4 − 0.13
        assert_eq!(b.pnl, dec!(0.27));
    }

    /// A remainder under the minimum order size is dust, not a position: the
    /// row closes in full at the fill price rather than leaving shares nothing
    /// can ever sell.
    #[test]
    fn dust_below_the_minimum_order_closes_the_row() {
        let b = book_exit(dec!(0.40), dec!(5), dec!(0.10), dec!(4.5), dec!(0.50), dec!(0.05), dec!(1));
        assert!(!b.partial());
        assert_eq!(b.remaining, dec!(0));
        assert_eq!(b.booked_shares, dec!(5));
        assert_eq!(b.entry_fee_booked, dec!(0.10));
        assert_eq!(b.remaining_entry_fee, dec!(0));
        // The whole entry fee plus the exit fee the venue charged for 4.5.
        assert_eq!(b.fees, dec!(0.15));
        // (0.50 − 0.40) × 5 − 0.15: the dust is valued at the fill price.
        assert_eq!(b.pnl, dec!(0.35));
    }

    /// A sale under the entry books a negative P&L with the fees on top of the
    /// loss, never netted against it.
    #[test]
    fn a_losing_exit_books_a_negative_pnl() {
        let b = book_exit(dec!(0.38), dec!(5), dec!(0), dec!(5), dec!(0.20), dec!(0.056), dec!(1));
        assert_eq!(b.pnl, dec!(-0.956));
        assert_eq!(b.fees, dec!(0.056));
    }
}

/// GET /api/llm/recommendations?limit=10&asset=btc
///
/// Returns up to `limit` LLM Advisor analyzes, newest first.
/// Each row: { id, ts, model, trade_count, session_pnl, analysis }
async fn get_llm_recommendations(Query(q): Query<AssetQuery>) -> Response {    debug!("Received GET /api/llm/recommendations request with limit: {:?}", q.limit);
    let limit = q.limit.unwrap_or(10).clamp(1, 50);
    match db::pool_for_opt_retry(q.asset.as_deref()).await {
        Some(pool) => {
            let recs = db::get_recent_llm_recommendations(&pool, limit).await;
            debug!("Successfully retrieved {} LLM recommendations", recs.len());
            Json(recs).into_response()
        },
        None => {
            log_pool_unavailable("GET /api/llm/recommendations", q.asset.as_deref());
            Json(Vec::<db::LlmRecommendationRow>::new()).into_response()
        },
    }
}

// ─── LLM autonomy: action queue + approval flow (Epic S4) ────────────────────

/// GET /api/llm/actions?limit=100
///
/// The AI action audit trail, newest first (proposed/applied/rejected/
/// expired/reverted/failed). Sweeps TTL-expired proposals first so the
/// approval queue never shows stale rows.
async fn get_llm_actions(Query(q): Query<AssetQuery>) -> Response {
    let limit = q.limit.unwrap_or(100).clamp(1, 500);
    match db::pool() {
        Some(pool) => {
            db::expire_stale_llm_actions(&pool).await;
            Json(db::fetch_llm_actions(&pool, limit).await).into_response()
        }
        None => Json(Vec::<db::LlmActionRow>::new()).into_response(),
    }
}

/// POST /api/llm/actions/{id}/approve
///
/// Human approval for a `proposed` change (tier 1, or a tier-2/3 hold).
/// The stored value is REVALIDATED against the *current* config and schema —
/// market conditions and config may have moved since the LLM proposed it —
/// then applied via the same hot-patch path as PATCH /api/config.
async fn approve_llm_action(
    AxumPath(id): AxumPath<i64>,
) -> Response {
    use crate::helpers::llm_patch::{self, RawProposal};
    info!("📥 Received POST /api/llm/actions/{id}/approve");
    let Some(pool) = db::pool() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "database unavailable").into_response();
    };
    db::expire_stale_llm_actions(&pool).await;
    let Some(row) = db::fetch_llm_action_by_id(&pool, id).await else {
        return (StatusCode::NOT_FOUND, "no such action").into_response();
    };
    if row.status != "proposed" {
        return (
            StatusCode::CONFLICT,
            format!("action is '{}', only 'proposed' actions can be approved", row.status),
        ).into_response();
    }

    // Approve against the SQUADRON the proposal was reasoned about.
    //
    // This used to revalidate against, and apply to, the global config — which no
    // patrol loop reads. The endpoint returned 200 and the row was stamped
    // `applied` while no live parameter moved: the operator was told their
    // approval had taken effect when it had not.
    //
    // A row with no squadron_id predates the squadron-scoped advisor. It cannot
    // be applied anywhere meaningful, so say so rather than repeating the lie.
    let Some(squadron_id) = row.squadron_id.clone().filter(|v| !v.is_empty()) else {
        let detail = "this proposal predates squadron-scoped advice and targets a config no strategy reads - reject it and let the advisor re-propose".to_string();
        db::update_llm_action_status(&pool, id, "rejected", Some(&detail), None).await;
        return (StatusCode::CONFLICT, detail).into_response();
    };

    // Re-validate against the squadron's live config (apply-time revalidation).
    let current = DynamicConfig::load_for_squadron(&squadron_id).await;
    let to: serde_json::Value = serde_json::from_str(&row.to_value)
        .unwrap_or(serde_json::Value::String(row.to_value.clone()));
    let raw = RawProposal { field: row.field.clone(), to, reason: row.reason.clone(), unblocks: String::new() };
    let batch = llm_patch::validate_proposals(vec![raw], &current);
    let Some(change) = batch.accepted.first() else {
        let why = batch.rejected.first()
            .map(|r| r.why.clone())
            .unwrap_or_else(|| "no longer valid against current config".into());
        let detail = format!("approval failed revalidation: {why}");
        db::update_llm_action_status(&pool, id, "rejected", Some(&detail), None).await;
        return (StatusCode::CONFLICT, detail).into_response();
    };

    let patch = serde_json::json!({ change.key.clone(): change.to.clone() }).to_string();
    // apply_squadron_patch_as persists, records the diff for revert, and pushes
    // into the running squadron's live handle so the next patrol tick sees it.
    match DynamicConfig::apply_squadron_patch_as(&squadron_id, &patch, "llm_approved").await {
        Ok(_) => {
            let inverse = serde_json::json!({ change.key.clone(): change.from.clone() }).to_string();
            let pnl = db::get_pnl_history(&pool, 1, 24).await.first()
                .and_then(|p| p.session_pnl.parse::<f64>().ok())
                .unwrap_or(0.0);
            let detail = format!(
                "approved by operator{}",
                if change.clamped { " (re-clamped to schema bounds)" } else { "" },
            );
            db::mark_llm_action_applied(&pool, id, &detail, &inverse, pnl).await;
            info!("✅ LLM action {id} approved & applied to {squadron_id}: {} -> {}", change.key, change.to);
            match db::fetch_llm_action_by_id(&pool, id).await {
                Some(updated) => Json(updated).into_response(),
                None => StatusCode::OK.into_response(),
            }
        }
        Err(e) => {
            let detail = format!("apply error: {e}");
            db::update_llm_action_status(&pool, id, "failed", Some(&detail), None).await;
            error!("❌ LLM action {id} approve failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, detail).into_response()
        }
    }
}

/// POST /api/llm/actions/{id}/reject
///
/// Human rejection of a `proposed` change. Rejected rows feed the few-shot
/// retraining corpus (S7) as negative examples.
async fn reject_llm_action(AxumPath(id): AxumPath<i64>) -> Response {
    info!("📥 Received POST /api/llm/actions/{id}/reject");
    let Some(pool) = db::pool() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "database unavailable").into_response();
    };
    let Some(row) = db::fetch_llm_action_by_id(&pool, id).await else {
        return (StatusCode::NOT_FOUND, "no such action").into_response();
    };
    if row.status != "proposed" {
        return (
            StatusCode::CONFLICT,
            format!("action is '{}', only 'proposed' actions can be rejected", row.status),
        ).into_response();
    }
    db::update_llm_action_status(&pool, id, "rejected", Some("rejected by operator"), None).await;
    match db::fetch_llm_action_by_id(&pool, id).await {
        Some(updated) => Json(updated).into_response(),
        None => StatusCode::OK.into_response(),
    }
}

/// GET /api/portfolio
///
/// Returns aggregated portfolio value across all assets:
/// - collateral: total pUSD cash, or `null` until the first balance reading
/// - positions_value: sum of (shares × current_mid_price) for all open positions
/// - total_value: collateral + positions_value, or `null` while collateral is unknown
/// - unrealized_pnl: sum of (shares × (current_mid - entry_price))
/// - position_count: total number of open positions
/// - prices_live: false only when a mark exists but is stale
/// - unpriced_positions: positions that have never been marked
///
/// This endpoint aggregates data from all asset pools (BTC, ETH, SOL, etc.)
///
/// Honest-state rule ([B43]): where a figure is not yet known this endpoint
/// says so (`null`, a source of `none`) rather than coercing it to zero, and
/// no single flag stands in for two situations. Zero, empty and stale are all
/// legitimate values; none of them is the encoding for "we have not looked".
#[derive(Serialize)]
struct PortfolioValue {
    /// Cash on deposit. `None` until a balance reading exists. On a fresh
    /// instance both sources are empty for the first seconds — the CAG session
    /// that answers a live balance query does not exist yet, and `pnl_snapshots`
    /// is an empty table — and reporting `0` there told the operator their wallet
    /// was empty when nobody had looked. Zero is a real balance (an unfunded
    /// wallet, or working keys on an empty account), which is exactly why it
    /// must not double as "unknown". [B42]
    collateral: Option<String>,
    /// Where `collateral` came from: a live venue query, the newest
    /// `pnl_snapshots` row, or nowhere yet.
    collateral_source: CollateralSource,
    /// Age of the snapshot behind `collateral` when `collateral_source` is
    /// `snapshot`; `None` for a live reading or no reading. Lets the banner say
    /// how old the cash figure is instead of calling it "cached".
    collateral_age_secs: Option<i64>,
    /// USDC.e settlement proceeds sitting in the Safe that are not yet wrapped
    /// into pUSD: real cash the exchange cannot see. Reported beside
    /// `collateral`, never added to `total_value`, so the figure stays one
    /// source of truth with `pnl_snapshots`. Zero on venues without a Safe.
    stranded_collateral: String,
    positions_value: String,
    /// `None` while `collateral` is unknown: a total that silently omits cash
    /// is a wrong number, not a partial one.
    total_value: Option<String>,
    unrealized_pnl: String,
    position_count: usize,
    /// False only when some open position's mark is older than the freshness
    /// threshold. It used to also flip false for "no live balance" and for "no
    /// positions at all", so an empty portfolio on a fresh instance wore a
    /// "cached prices" badge with nothing cached. Those cases now have their
    /// own fields (`collateral_source`, `unpriced_positions`).
    prices_live: bool,
    /// Open positions with no mark yet (a brand-new position before its first
    /// chain-sync sweep). Valued from the last snapshot or at cost until the
    /// first mark, which is "pending", not "stale".
    unpriced_positions: usize,
}

/// Where the `collateral` figure in `/api/portfolio` came from.
#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
enum CollateralSource {
    /// Answered by the venue just now.
    Live,
    /// The newest `pnl_snapshots` row (written by the 60s status task).
    Snapshot,
    /// No reading exists yet.
    None,
}

/// Resolve the cash figure from its two sources in preference order, keeping
/// "no reading" distinct from "zero".
///
/// `snapshot` is `(rfc3339 ts, collateral)` from the newest `pnl_snapshots`
/// row. The age is measured against `now` and never clamped below zero.
fn resolve_collateral(
    live: Option<rust_decimal::Decimal>,
    snapshot: Option<(String, rust_decimal::Decimal)>,
    now: chrono::DateTime<chrono::Utc>,
) -> (Option<rust_decimal::Decimal>, CollateralSource, Option<i64>) {
    if let Some(bal) = live {
        return (Some(bal), CollateralSource::Live, None);
    }
    match snapshot {
        Some((ts, c)) => {
            let age = chrono::DateTime::parse_from_rfc3339(&ts)
                .ok()
                .map(|dt| (now - dt.with_timezone(&chrono::Utc)).num_seconds().max(0));
            (Some(c), CollateralSource::Snapshot, age)
        }
        None => (None, CollateralSource::None, None),
    }
}

async fn get_portfolio_value(State(s): State<ApiState>) -> Response {
    debug!("Received GET /api/portfolio request");
    // `s` is only consulted for the intl on-chain balance probe below.
    #[cfg(not(feature = "intl_clob"))]
    let _ = &s;

    use rust_decimal::Decimal;
    use std::str::FromStr;
    use chrono::{Utc, Duration};

    let assets = db::available_assets();

    // Fetch live wallet collateral as ground truth (10s timeout)
    // US custodial venue exposes no on-chain wallet balance here yet (Step 3b);
    // fall back to the DB-tracked collateral snapshot below. (Same for Kalshi
    // until its Execution::collateral is threaded into this endpoint.)
    #[cfg(not(feature = "intl_clob"))]
    let live_collateral: Option<Decimal> = None;
    #[cfg(feature = "intl_clob")]
    let live_collateral = {
        use polymarket_client_sdk_v2::clob::types::request::BalanceAllowanceRequest;
        use polymarket_client_sdk_v2::clob::types::AssetType;

        // Get first available session to access trading_client
        let session = assets.iter().find_map(|a| s.cag.session_for_asset(a));

        if let Some(sess) = session {
            let mut req = BalanceAllowanceRequest::default();
            req.asset_type = AssetType::Collateral;

            match tokio::time::timeout(
                std::time::Duration::from_secs(10),
                sess.venue.trading_client().balance_allowance(req),
            ).await {
                Ok(Ok(resp)) => {
                    // A balance we cannot parse is "no reading", not a live
                    // zero: reporting $0.00 as a fresh venue answer is the
                    // one thing worse than reporting nothing.
                    match Decimal::from_str(&resp.balance.to_string()) {
                        Ok(raw) => {
                            let balance = raw / Decimal::from_str("1000000").unwrap();
                            debug!(" Live wallet collateral from CLOB: ${:.4}", balance);
                            Some(balance)
                        }
                        Err(e) => {
                            warn!("⚠️ CLOB balance '{}' did not parse in /api/portfolio: {}", resp.balance, e);
                            None
                        }
                    }
                }
                Ok(Err(e)) => {
                    warn!("⚠️ CLOB balance fetch failed in /api/portfolio: {}", e);
                    None
                }
                Err(_) => {
                    warn!("⚠️ CLOB balance fetch timed out (10s) in /api/portfolio");
                    None
                }
            }
        } else {
            None
        }
    };

    let mut latest_collateral: Option<(String, Decimal)> = None;
    let mut total_positions_value = Decimal::ZERO;
    let mut total_unrealized_pnl = Decimal::ZERO;
    let mut total_position_count = 0;
    let mut all_prices_live = true;
    let mut unpriced_positions = 0usize;

    // Freshness threshold: snapshots and marks older than this are stale
    let now = Utc::now();
    let freshness_threshold = now - Duration::minutes(5);
    let is_fresh = |ts: &str| {
        chrono::DateTime::parse_from_rfc3339(ts)
            .ok()
            .map(|dt| dt.with_timezone(&Utc) > freshness_threshold)
            .unwrap_or(false)
    };

    // Aggregate across all asset pools
    for asset in &assets {
        let pool = match db::pool_for(asset) {
            Some(p) => p,
            None => continue,
        };

        // Collateral is wallet-global, not asset-scoped. Each asset DB stores the
        // same wallet cash snapshot, so we keep only the freshest one (but we'll
        // prefer live_collateral from CLOB if available).
        let pnl_snapshots = db::get_pnl_history(&pool, 1, 24).await;
        if let Some(snap) = pnl_snapshots.first() {
            if let Ok(collateral) = Decimal::from_str(&snap.collateral) {
                match &latest_collateral {
                    Some((ts, _)) if ts >= &snap.ts => {}
                    _ => latest_collateral = Some((snap.ts.clone(), collateral)),
                }
            }
        }

        // Build a deduped view of positions by token_id for count/fallback valuation.
        // The on-chain wallet holds ONE balance per token, so rows that share a
        // token_id (e.g. an Arbitrage leg and a TrendCapture leg on the same outcome)
        // must be valued ONCE — never summed (double-count) nor arbitrarily dropped.
        //
        // Prefer the CHAIN-ADOPTED row: chain-sync stamps it to the wallet's real
        // on-chain size (and purges it when the token is no longer held), so it is the
        // authoritative reflection of holdings. A non-adopted strategy row may be a
        // phantom that never settled on-chain (e.g. a same-token leg that overlaps an
        // existing position). Among rows with equal adoption status, prefer larger
        // shares. The genuinely-additive case self-heals on the next chain-sync, which
        // stamps every row for the token to the full on-chain size.
        let mut deduped_positions: std::collections::HashMap<String, db::OpenPositionRow> =
            std::collections::HashMap::new();
        for pos in db::get_open_positions(&pool).await {
            // Skip UNCONFIRMED phantoms: still `status='pending'` AND not chain-adopted
            // means the order was placed but never confirmed on-chain (never filled or
            // rejected). Valuing it inflates the portfolio with non-existent profit until
            // the 60-min purge grace elapses.
            //
            // This endpoint deliberately does NOT read the chain itself: the dashboard
            // polls it continuously, and a balance call per open position per poll would
            // hammer the venue. It relies instead on the 60s status task, which reconciles
            // every open position against on-chain holdings and writes the correction back
            // to this very row (`calculate_positions_value` in patrol_tasks.rs). That is
            // what keeps the banner and the snapshots one source of truth — and it is why
            // the row's `shares` and `chain_adopted` can be trusted here.
            //
            // The consequence worth knowing: this endpoint can be up to one status-task
            // cycle behind the chain. It cannot DIVERGE from the snapshot any more, but it
            // can lag it.
            if pos.status == "pending" && !pos.chain_adopted {
                continue;
            }
            match deduped_positions.get(&pos.token_id) {
                None => {
                    deduped_positions.insert(pos.token_id.clone(), pos);
                }
                Some(existing) => {
                    let existing_shares = Decimal::from_str(&existing.shares).unwrap_or(Decimal::ZERO);
                    let candidate_shares = Decimal::from_str(&pos.shares).unwrap_or(Decimal::ZERO);
                    let replace = (!existing.chain_adopted && pos.chain_adopted)
                        || (existing.chain_adopted == pos.chain_adopted && candidate_shares > existing_shares);
                    if replace {
                        deduped_positions.insert(pos.token_id.clone(), pos);
                    }
                }
            }
        }
        total_position_count += deduped_positions.len();

        // Check snapshot freshness before trusting mark-to-market valuation
        let snapshot_is_fresh = pnl_snapshots.first()
            .map(|snap| is_fresh(&snap.ts))
            .unwrap_or(false);

        // Compute positions value and unrealized P&L from deduped positions.
        // Prefer current_price (live mark-to-market from chain-sync) when available.
        // Fall back to fresh pnl_snapshot total_value - collateral, then to cost basis.
        let mut asset_positions_value = Decimal::ZERO;
        let mut asset_unrealized_pnl = Decimal::ZERO;
        let mut has_live_prices = false;
        let mut from_snapshot = false;

        for (_, pos) in &deduped_positions {
            if let (Ok(shares), Ok(entry_price)) = (
                Decimal::from_str(&pos.shares),
                Decimal::from_str(&pos.entry_price),
            ) {
                let cost_basis = shares * entry_price;
                // A SIMULATED position contributes only what it has MADE.
                //
                // Opening a real position debits collateral by roughly its cost, so
                // crediting the full mark leaves the total steady on entry and then
                // tracking the position. A paper entry debits nothing, so crediting
                // the full mark adds the whole notional the moment it opens and
                // takes it back on exit: the banner jumps $8 for an $8 paper
                // position that has made nothing, and every entry reads as a gain on
                // the very chart an operator uses to judge the system.
                //
                // Kept in step with `calculate_positions_value`, which books the
                // same `shares × (mark − entry)` into pnl_snapshots. The two are
                // meant to be one source of truth and briefly were not.
                let ghost = pos.ghost_mode;
                if let Some(ref cp_str) = pos.current_price {
                    if let Ok(cur_price) = Decimal::from_str(cp_str) {
                        if cur_price > Decimal::ZERO {
                            let market_value = shares * cur_price;
                            asset_positions_value += if ghost {
                                market_value - cost_basis
                            } else {
                                market_value
                            };
                            asset_unrealized_pnl += market_value - cost_basis;
                            has_live_prices = true;
                            // A mark that chain-sync has not refreshed in five
                            // minutes is the one case "stale" is the honest
                            // word. A row with no timestamp predates the
                            // column; treat it as current rather than invent
                            // an age for it.
                            if pos.price_updated_at.as_deref().map(|t| !is_fresh(t)).unwrap_or(false) {
                                all_prices_live = false;
                            }
                            debug!(" [{}] token {} {} shares × cur=${:.4} = ${:.4} (entry=${:.4} pnl={:+.4})",
                                   asset.to_uppercase(), &pos.token_id[..pos.token_id.len().min(12)],
                                   shares, cur_price, market_value, entry_price,
                                   market_value - cost_basis);
                            continue;
                        }
                    }
                }
                // No current_price — fall through to snapshot or cost basis below
                // (tracked separately so we can mix per-position accuracy).
                // A simulated position with no mark has made nothing yet, so it
                // contributes nothing rather than its cost.
                //
                // This is a position awaiting its first mark, not a stale one:
                // counted in `unpriced_positions` so the banner can say
                // "awaiting first mark" instead of "cached prices".
                unpriced_positions += 1;
                if !ghost {
                    asset_positions_value += cost_basis;
                }
            }
        }

        if !has_live_prices && deduped_positions.is_empty() {
            // No positions — nothing to value
        } else if !has_live_prices {
            // No current_price on any position — try snapshot, then cost basis
            if snapshot_is_fresh {
                if let Some(snap) = pnl_snapshots.first() {
                    if let (Some(tv), Ok(collateral)) = (
                        snap.total_value.as_ref().and_then(|v| Decimal::from_str(v).ok()),
                        Decimal::from_str(&snap.collateral),
                    ) {
                        asset_positions_value = (tv - collateral).max(Decimal::ZERO);
                        from_snapshot = true;
                        debug!("✅ [{}] Fresh snapshot (no cur_price): positions_value = ${:.4}",
                               asset.to_uppercase(), asset_positions_value);
                    }
                }
            } else {
                // The positions are already counted as unpriced above; this
                // is the fallback the count is explaining, not a second fault.
                debug!("[{}] No current_price and stale/missing snapshot — using cost basis",
                       asset.to_uppercase());
            }
        }

        // [E148] The caller's, valued the same way: a simulated one only by what
        // it has made. A snapshot above holds the real ones already.
        for p in crate::external::store::as_open_positions(&pool).await {
            let (Ok(shares), Ok(entry)) = (Decimal::from_str(&p.shares), Decimal::from_str(&p.entry_price)) else { continue };
            let mark = p.current_price.as_deref().and_then(|m| Decimal::from_str(m).ok());
            if mark.is_none() { unpriced_positions += 1; }
            let made = shares * (mark.unwrap_or(entry) - entry);
            total_position_count += 1;
            asset_unrealized_pnl += made;
            asset_positions_value += if p.ghost_mode { made } else if from_snapshot { Decimal::ZERO } else { made + shares * entry };
        }

        total_positions_value += asset_positions_value;
        total_unrealized_pnl  += asset_unrealized_pnl;
        debug!(" [{}] positions=${:.4} unrealized_pnl={:+.4}",
               asset.to_uppercase(), asset_positions_value, asset_unrealized_pnl);
    }

    // Live venue balance first, then the newest snapshot, then — honestly —
    // nothing. The snapshot fallback used to flip `prices_live` off as well,
    // which put a "cached prices" badge on every venue without a live balance
    // probe (Polymarket US, Kalshi) and on every fresh instance.
    let (total_collateral, collateral_source, collateral_age_secs) =
        resolve_collateral(live_collateral, latest_collateral, now);

    let total_value = total_collateral.map(|c| c + total_positions_value);

    debug!(" Portfolio summary: collateral={:?} ({:?}) positions=${:.4} total={:?} count={} live={} unpriced={}",
           total_collateral, collateral_source, total_positions_value, total_value,
           total_position_count, all_prices_live, unpriced_positions);

    #[cfg(feature = "intl_clob")]
    let stranded_collateral = crate::tasks::collateral_sweep::stranded_usdce().unwrap_or(Decimal::ZERO);
    #[cfg(not(feature = "intl_clob"))]
    let stranded_collateral = Decimal::ZERO;

    Json(PortfolioValue {
        collateral: total_collateral.map(|c| c.to_string()),
        collateral_source,
        collateral_age_secs,
        stranded_collateral: stranded_collateral.to_string(),
        positions_value: total_positions_value.to_string(),
        total_value: total_value.map(|v| v.to_string()),
        unrealized_pnl: total_unrealized_pnl.to_string(),
        position_count: total_position_count,
        prices_live: all_prices_live,
        unpriced_positions,
    }).into_response()
}

// ─── Squadron handlers (Phase 3d) ────────────────────────────────────────────

/// GET /api/squadrons
///
/// Returns a JSON array of all currently registered squadrons, sorted by
/// deployment time (oldest first).  Each entry is a `SquadronSummary`:
///
/// ```json
/// [
///   {
///     "id":          "btc-hourly-2026-05-29T14:00:00Z",
///     "asset":       "BTC",
///     "name":        "Full Wing — Will BTC …",
///     "state":       "PATROLLING",
///     "market_name": "Will BTC exceed $70,000 at 3 PM ET?",
///     "deployed_at": "2026-05-29T14:00:01Z"
///   }
/// ]
/// ```
async fn get_squadrons(State(s): State<ApiState>) -> Response {
    debug!("Received GET /api/squadrons");
    let mut list = s.cag.list_squadrons();
    for summary in &mut list {
        enrich_taxonomy(summary).await;
    }
    Json(list).into_response()
}

/// GET /api/squadrons/{id}
///
/// Returns the `SquadronSummary` for a single squadron, or 404 if unknown.
async fn get_squadron_by_id(
    State(s): State<ApiState>,
    Path(id): Path<String>,
) -> Response {
    debug!("Received GET /api/squadrons/{}", id);
    match s.cag.get_squadron(&id) {
        Some(mut summary) => {
            enrich_taxonomy(&mut summary).await;
            Json(summary).into_response()
        }
        None => {
            warn!("GET /api/squadrons/{}: not found", id);
            (StatusCode::NOT_FOUND, format!("squadron '{}' not found", id)).into_response()
        }
    }
}

/// Response for POST /api/squadrons/{id}/stand-down.
#[derive(Serialize)]
struct StandDownResponse {
    success: bool,
    squadron_id: String,
    /// Set when the class's auto-deploy switch was turned off as part of this.
    auto_deploy_disabled: Option<String>,
    message: String,
}

/// POST /api/squadrons/{id}/stand-down
///
/// Stop a squadron. The engine keeps running; this squadron's trade loop exits,
/// its resting orders are cancelled, and any position it holds is flattened or
/// left to settle by the venue's normal stand-down path.
///
/// There was no way to do this at all before — `Cag::stand_down` existed but no
/// route reached it, so the deploy endpoint's own error message ("stand it down
/// before deploying another") named a control the product did not have.
///
/// If the squadron belongs to a class DRADIS auto-deploys, the corresponding
/// switch is turned off in the same operation. Otherwise the seeder would notice
/// the class was empty and start a replacement within seconds, and the operator
/// would be left fighting a loop they cannot see. Turning the switch back on is
/// how they resume it.
async fn stand_down_squadron(
    State(s): State<ApiState>,
    Path(id): Path<String>,
) -> Response {
    info!("📥 POST /api/squadrons/{}/stand-down", id);

    let Some(mut summary) = s.cag.get_squadron(&id) else {
        warn!("stand-down: squadron '{}' not found", id);
        return (StatusCode::NOT_FOUND, format!("squadron '{}' not found", id)).into_response();
    };
    // A registry copy carries an EMPTY market_class — it is resolved from the
    // taxonomy at request time, which is why every other handler that reads the
    // field calls this first. Without it the match below fell through to `None`,
    // no auto-deploy switch was turned off, and the seeder replaced the squadron
    // roughly ten seconds after the operator stood it down.
    enrich_taxonomy(&mut summary).await;

    // Turn the switch off BEFORE cancelling, so the seeder cannot win the race
    // between the squadron leaving the registry and the config being written.
    let class = summary.market_class.to_lowercase();
    let mut disabled = None;
    let patch = match class.as_str() {
        "politics" => Some(("auto_deploy_politics", serde_json::json!(false))),
        "sports"   => Some(("auto_deploy_sports",   serde_json::json!(false))),
        _ => None,
    };
    if let Some((field, value)) = patch {
        let current = s.config_rx.borrow().clone();
        let still_on = match field {
            "auto_deploy_politics" => current.auto_deploy_politics,
            _ => current.auto_deploy_sports,
        };
        if still_on {
            let body = serde_json::json!({ field: value }).to_string();
            match DynamicConfig::apply_patch_as(&current, &body, "operator (stand-down)").await {
                Ok(updated) => {
                    let _ = s.config_tx.send(updated);
                    disabled = Some(field.to_string());
                    info!("🛬 stand-down: {field} switched off so the squadron is not re-seeded");
                }
                Err(e) => warn!("🛬 stand-down: could not switch off {field}: {e}"),
            }
        }
    }

    if !s.cag.stand_down(&id) {
        return (StatusCode::NOT_FOUND, format!("squadron '{}' not found", id)).into_response();
    }
    // The operator removed it, so it leaves the list now. It used to be
    // marked STOOD_DOWN and kept, and nothing ever reaped it: the list grew
    // until restart and a squadron the operator had just stopped sat in the
    // drawer indefinitely. Engine retirements take the other path
    // (`Cag::retire`) and linger with their reason before being reaped. The
    // patrol task, which observes the cancel token on its own schedule, finds
    // no entry to update and finishes quietly.
    s.cag.remove(&id);

    // A Helm squadron's open intents go with it.
    //
    // Nothing closed them on this path. The engine's own retirement closes them
    // (`patrol_impl`, the `RetireReason` arm), but an operator stand-down
    // cancels the patrol token and removes the registry entry, so that arm never
    // runs. The intents stayed open forever against a squadron that no longer
    // exists, and `helm_max_open_intents` counts them: two hand-stood-down Helm
    // squadrons would have blocked every future intent on the instance with
    // nothing to clear them but a manual cancel.
    //
    // A held position is deliberately NOT closed here, only its intent record.
    // Standing a squadron down does not sell anything, and the position is
    // reconciled by the chain-sync path like any other orphan.
    // Same shard the squadron's own patrol writes to: `summary.asset` is
    // `CryptoAsset::symbol()`, which for a Helm squadron is `helm`.
    let mut helm_warning: Option<String> = None;
    // `pool_for("helm")` with a fallback: the shard is aliased to `helm` on every
    // venue that can deploy one, but falling back to the primary means a missing
    // alias degrades to "looked in the wrong place" rather than "silently did
    // nothing".
    let helm_pool = crate::helpers::db::pool_for(&summary.asset.to_lowercase())
        .or_else(|| crate::helpers::db::pool_for(crate::vipers::helm_impl::KIND));
    if let Some(pool) = helm_pool {
        // Say so if a position is still held. Standing a squadron down cancels
        // its patrol, so nothing evaluates the exit posture afterwards: the stop,
        // the take-profit and the time limit stop being enforced the moment this
        // returns. Chain-sync re-adopts and labels an orphan, it does not enforce
        // an operator's stop. The operator who set that stop needs telling, which
        // is the difference between a known risk and a silent one.
        let held = crate::helpers::helm::held_shares_for_squadron(&pool, &id).await;
        let n = crate::helpers::helm::close_open_for_squadron(
            &pool, &id, "squadron stood down by the operator",
        ).await;
        if n > 0 {
            info!("🧭 Squadron [{id}] closed {n} open Helm intent(s): stood down by the operator");
        }
        if held > rust_decimal::Decimal::ZERO {
            let msg = format!(
                "{held} shares are still held and their exit posture is NO LONGER \
                 ENFORCED: nothing evaluates the stop, take-profit or time limit \
                 once the patrol stops. Exit it manually, or redeploy to resume \
                 management."
            );
            warn!("🧭 Squadron [{id}] stood down holding {held} shares — posture no longer enforced");
            helm_warning = Some(msg);
        }
    } else {
        warn!("🧭 Squadron [{id}]: no pool resolved — open Helm intents were NOT closed");
    }

    let mut message = match &disabled {
        Some(f) => format!("Squadron {id} standing down. {f} switched off so it is not redeployed automatically."),
        None => format!("Squadron {id} standing down."),
    };
    if let Some(w) = helm_warning {
        message.push(' ');
        message.push_str(&w);
    }
    Json(StandDownResponse {
        success: true,
        squadron_id: id,
        auto_deploy_disabled: disabled,
        message,
    }).into_response()
}

/// Populate a squadron summary's market taxonomy (`market_class` + the
/// `raptors`/`vipers` meaningful for it) from the DB at request time.
///
/// The class is resolved once at registration by `Squadron::classify_and_link`
/// and persisted on the `squadron_configs` row; here we read it back and expand
/// it through the join tables so the UI can render data-driven cards instead of
/// a hardcoded set.
///
/// In read-only demo mode (or when the DB row doesn't exist), infers the class
/// from the asset symbol instead of relying on the missing squadron_configs row.
async fn enrich_taxonomy(summary: &mut crate::cag::SquadronSummary) {
    let Some(pool) = db::pool() else { return };

    // Try to read the persisted market_class first.
    let class = match db::get_squadron_market_class(pool, &summary.id).await {
        Some(c) if !c.is_empty() && c != "unknown" => c,
        _ => {
            // No DB row (read-only mode) or empty/unknown class — infer from asset.
            // BTC/ETH/SOL are always crypto; custom assets fall back to classification.
            let asset_lower = summary.asset.to_ascii_lowercase();
            if crate::helpers::coins::is_slug(&asset_lower) {
                "crypto".to_string()
            } else {
                // For custom assets, attempt classification from the market name.
                let symbols: [&str; 0] = [];
                db::classify_market(pool, "", &symbols, &summary.market_name).await
            }
        }
    };

    summary.raptors = db::raptors_for_class(pool, &class).await;
    summary.vipers = db::vipers_for_class(pool, &class).await;
    summary.market_class = class;
    // The registry knows the condition id for a squadron it built from a
    // `MarketConfig` (the hourly crypto rotation); the queue is the record for
    // everything Helm or the seeder deployed.
    if summary.market_id.is_none() {
        summary.market_id = crate::helpers::helm::market_id_for_squadron(pool, &summary.id).await;
    }
}

/// GET /api/config/schema
///
/// Returns the editable-config field schema — the single source of truth describing
/// every `DynamicConfig` field (group, label, type, unit, min/max, advanced flag).
/// The Control Tower renders Basic panels + the Advanced modal from this, so new
/// Rust config fields surface automatically without a hand-maintained frontend list.
/// GET /api/autoscale [E91]
///
/// The capital auto-scaler as it stands: the global settings, each viper's
/// record per squadron scope (market class, underlying, ghost or real ledger)
/// with the multiplier it earns, and the factor last applied to an entry per
/// squadron and viper.
async fn get_autoscale() -> Response {
    use crate::helpers::autoscale as a;
    let settings = a::Settings::current();
    let records: Vec<serde_json::Value> = a::all_records().into_iter().map(|(k, r)| {
        let mult = settings.as_ref().map(|s| a::multiplier(&r, s));
        serde_json::json!({
            "strategy": k.strategy,
            "market_class": k.market_class,
            "underlying": k.underlying,
            "ghost": k.ghost,
            "trades": r.trades,
            "pnl": r.pnl.round_dp(2).to_string(),
            "risked": r.risked.round_dp(2).to_string(),
            "return_on_capital": r.return_on_capital().map(|x| x.round_dp(4).to_string()),
            "multiplier": mult.map(|m| m.round_dp(2).to_string()),
        })
    }).collect();
    // Only while the scaler is on: a factor applied before it was switched off
    // is history, not what entries are sized by now.
    let enabled = settings.as_ref().map(|s| s.enabled).unwrap_or(false);
    let applied: Vec<serde_json::Value> = if !enabled { Vec::new() } else {
        a::last_applied().into_iter().map(|(sq, st, ap)| serde_json::json!({
            "squadron": sq, "strategy": st, "factor": ap.factor.round_dp(2).to_string(),
            "market_class": ap.key.market_class, "underlying": ap.key.underlying, "ghost": ap.key.ghost,
        })).collect()
    };
    Json(serde_json::json!({
        "enabled": enabled,
        // Which ledger the scaler reads right now: the order paths' own test.
        "ghost": crate::config::GHOST_MODE
            || crate::helpers::dynamic_config::global_config_tx().map(|tx| tx.borrow().ghost_mode).unwrap_or(true),
        "min_trades": settings.as_ref().map(|s| s.min_trades),
        "lookback": settings.as_ref().map(|s| s.lookback),
        "records": records,
        "applied": applied,
    })).into_response()
}

async fn get_config_schema() -> Response {
    debug!("Received GET /api/config/schema");
    // Only the fields this build reads; see `ConfigFieldSchema::venues`.
    Json(crate::api::config_schema::config_schema_for_venue(crate::venues::venue_name())).into_response()
}

/// GET /api/squadrons/{id}/config
///
/// Returns the squadron's DynamicConfig as JSON.
/// In read-only demo mode (or if no DB row exists yet), returns compile-time defaults.
async fn get_squadron_config(
    Path(id): Path<String>,
) -> Response {
    debug!("Received GET /api/squadrons/{}/config", id);

    // In read-only demo mode, squadron configs are never persisted to DB, so
    // we return compile-time defaults directly rather than 404.
    if crate::helpers::dynamic_config::read_only_mode() {
        debug!("READ-ONLY mode: returning compile-time defaults for squadron {}", id);
        match serde_json::to_value(crate::helpers::dynamic_config::read_only_defaults(false)) {
            Ok(val) => return (StatusCode::OK, Json(val)).into_response(),
            Err(e) => {
                error!("Error serializing default config for {}: {}", id, e);
                return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
            }
        }
    }

    // Retry-aware: this endpoint is polled by the dashboard immediately at boot,
    // before the primary pool may have initialized (roadmap bug #7).
    match db::pool_for_opt_retry(None).await {
        Some(pool) => {
            if db::squadron_config_get(&pool, &id).await.is_some() {
                // Served through `load_for_squadron`, not raw from the row.
                //
                // That function applies the build caps and reconciles the
                // instance-level fields, so the raw row can differ from what the
                // engine actually uses — a `time_decay_max_entry_price` above its
                // build cap, or a stale `ghost_mode`. Returning the raw row made
                // the squadron page display values already overridden underneath
                // it, which is the exact "surface shows state it does not govern"
                // pattern behind today's incidents, on the page whose entire job
                // is showing operative config.
                let cfg = DynamicConfig::load_for_squadron(&id).await;
                match Ok::<_, serde_json::Error>(cfg) {
                    Ok(cfg) => match serde_json::to_value(cfg.as_ref()) {
                        Ok(val) => {
                            debug!("Successfully retrieved squadron config for {}", id);
                            (StatusCode::OK, Json(val)).into_response()
                        },
                        Err(e) => {
                            error!("Error serializing squadron config for {}: {}", id, e);
                            (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                        },
                    },
                    Err(e) => {
                        error!("Error parsing squadron config for {}: {}", id, e);
                        (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                    },
                }
            } else {
                warn!("GET /api/squadrons/{}/config: not found", id);
                (StatusCode::NOT_FOUND, format!("squadron '{}' config not found", id)).into_response()
            }
        },
        None => {
            log_pool_unavailable(&format!("GET /api/squadrons/{id}/config"), None);
            (StatusCode::INTERNAL_SERVER_ERROR, "database unavailable").into_response()
        },
    }
}

/// PATCH /api/squadrons/{id}/config
///
/// Body: a partial JSON object with only the fields to change, e.g.
///   `{"time_decay_position_size_usdc": "8.0"}`
///
/// Applies squadron-specific config changes.
async fn patch_squadron_config(
    Path(id): Path<String>,
    body: String,
) -> Response {
    info!("📥 Received PATCH /api/squadrons/{}/config with body: {}", id, body);
    match DynamicConfig::apply_squadron_patch(&id, &body).await {
        Ok(new_cfg) => {
            match serde_json::to_value(new_cfg.as_ref()) {
                Ok(val) => {
                    debug!("Successfully patched squadron config for {}", id);
                    (StatusCode::OK, Json(val)).into_response()
                },
                Err(e) => {
                    error!("Error serializing new squadron config for {}: {}", id, e);
                    (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response()
                },
            }
        },
        Err(e) => {
            error!("Error applying patch for squadron {}: {}", id, e);
            (StatusCode::BAD_REQUEST, e.to_string()).into_response()
        },
    }
}

#[cfg(test)]
mod export_csv_tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn trade(reason: &str, ghost: bool) -> db::TradeRow {
        db::TradeRow {
            ts: "2026-12-10T06:45:15+00:00".into(), strategy: "Script:my_closing_sniper".into(),
            market: "BTC price up in next 15 mins? — Target Price: $48,689.35".into(), side: "NO".into(),
            entry_price: "0.9810".into(), exit_price: "0".into(), shares: "11.00".into(), pnl: "-10.805300".into(),
            reason: reason.into(), venue: Some("kalshi".into()), market_class: Some("crypto".into()),
            underlying: Some("btc".into()), ghost, fees: Some("0.0143".into()),
            intent_id: None, entry_reason: Some("no favorite at 0.9810, bid held above 0.94 for 147s, 127s to close".into()),
        }
    }

    fn paper(exit_reason: &str, closed: bool) -> (String, crate::vipers::scripted::paper::PaperRow) {
        let now = chrono::Utc::now();
        ("btc".into(), crate::vipers::scripted::paper::PaperRow {
            id: 7, script: "sniper_stop_oracle".into(), squadron_id: "btc-open".into(), condition_id: "KX".into(),
            token_id: "KX#no".into(), market: "BTC price up in next 15 mins? — Target Price: $48,689.35".into(), side: "NO".into(),
            opened_at: now, close_time: Some(now), entry_price: dec!(0.981), shares: dec!(5), entry_fee: dec!(0.0065),
            take_profit: None, entry_reason: "no favorite at 0.9810, bid held above 0.94 for 147s, 127s to close".into(),
            script_hash: "543f581c".into(), closed_at: closed.then_some(now), exit_price: Some(dec!(0)), exit_fee: Some(dec!(0)),
            exit_reason: Some(exit_reason.into()), close_hash: Some("543f581c".into()), pnl: Some(dec!(-4.91152365)), basket_id: None, leg_index: None, leg_asset: None, leg_book_age_ms: None,
        })
    }

    /// [E125] One header, the old columns where they were, `simulated` last;
    /// a real row leaves it empty, a ghost row says so, a paper row is labeled
    /// and carries the script's whole reason, quoted when it holds a comma.
    #[test]
    fn the_file_labels_each_row_and_keeps_long_reasons_whole() {
        let long = "stop: bid 0.5000 depth 656.35 oracle-strike -0.005943 vel 0.01000000 158s left, held 127s, \"quoted\" and long enough that the page would have cut it";
        let csv = tradelog_csv(&[trade("Settlement (lost — cash settled)", false), trade("Settlement (lost — cash settled)", true)], &[paper(long, true), paper("never written", false)]);
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines[0], "timestamp,strategy,market,side,entry_price,exit_price,shares,pnl_usdc,exit_reason,entry_reason,simulated,basket,leg_asset");
        assert_eq!(lines.len(), 4, "two ledger rows and one closed paper row; the open paper row is not a trade yet");
        // The entry reason holds commas, so it is quoted; the real row's last column is empty after it.
        assert!(lines[1].ends_with("127s to close\",,,"), "real row: simulated and basket columns empty\n{}", lines[1]);
        assert!(lines[2].ends_with(",ghost,,"), "ghost row labeled\n{}", lines[2]);
        assert!(lines[3].starts_with("20") && lines[3].contains(",Script:sniper_stop_oracle,"), "paper row at its close time under the ledger name\n{}", lines[3]);
        assert!(lines[3].ends_with(",paper,,"), "a single paper buy has no basket");
        // The quoted reason survives whole: a comma and quotes inside, doubled quotes outside.
        let expect = format!("\"{}\"", long.replace('"', "\"\""));
        assert!(lines[3].contains(&expect), "{}", lines[3]);
    }

    /// [E125] A reason with a line break stays on one line of the file: the
    /// Control Tower prefixes every line with an asset column, so a quoted
    /// multi-line field would come apart there.
    #[test]
    fn a_line_break_in_a_reason_does_not_break_the_row() {
        let csv = tradelog_csv(&[trade("stop\nsecond line\r\nthird", false)], &[paper("exit\nwith a break", true)]);
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 3, "header, one ledger row, one paper row\n{csv}");
        assert!(lines[1].contains(",stop second line third,"), "{}", lines[1]);
        assert!(lines[2].contains(",exit with a break,"), "{}", lines[2]);
    }

    /// [E125] Without paper rows the file is the old one plus the label column
    /// ([E130] and the two basket columns, empty on a trade).
    #[test]
    fn without_paper_rows_every_row_has_the_thirteen_columns() {
        let csv = tradelog_csv(&[trade("Settlement (won — cash settled)", false)], &[]);
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 2);
        // The reason fields are quoted (commas inside), so count columns outside quotes.
        let cols = |l: &str| { let mut n = 1; let mut q = false; for c in l.chars() { match c { '"' => q = !q, ',' if !q => n += 1, _ => {} } } n };
        assert_eq!(cols(lines[0]), 13);
        assert_eq!(cols(lines[1]), 13, "{}", lines[1]);
    }

    #[test]
    fn the_simulated_flag_reads_the_usual_spellings() {
        for (q, want) in [("simulated=1", Some(true)), ("simulated=true", Some(true)), ("simulated=0", Some(false)), ("simulated=no", Some(false)), ("", None), ("asset=btc", None)] {
            let uri: axum::http::Uri = format!("http://x/api/trades/export?{q}").parse().unwrap();
            let p: axum::extract::Query<ExportQuery> = axum::extract::Query::try_from_uri(&uri).unwrap();
            assert_eq!(p.simulated, want, "{q}");
        }
    }
}

#[cfg(test)]
mod patch_scope_tests {
    use super::*;

    /// The default is the whole point. If `PatchScope` ever defaults back to
    /// `GlobalOnly`, the GHOST/LIVE button silently stops reaching the running
    /// squadrons again and every surface goes on claiming it worked — which is
    /// exactly what happened on the production Marketplace instance on
    /// 2026-08-29, for a day, with the operator believing they were live.
    #[test]
    fn a_patch_reaches_deployed_squadrons_by_default() {
        assert_eq!(PatchScope::default(), PatchScope::GlobalAndDeployed);
    }

    /// An absent `scope` must mean the default, not a deserialization failure.
    #[test]
    fn an_omitted_scope_defaults_to_reaching_deployed_squadrons() {
        let q: PatchConfigQuery = serde_json::from_str("{}").expect("empty query deserializes");
        assert_eq!(q.scope, PatchScope::GlobalAndDeployed);
    }

    /// [B109] `?squadron=` is read off the real query string on both the
    /// GET and the PATCH, and a blank value is no squadron (the global row).
    #[test]
    fn the_squadron_param_is_read_and_a_blank_one_is_global() {
        use axum::extract::Query;
        let uri = |q: &str| format!("http://x/api/config?{q}").parse::<axum::http::Uri>().unwrap();
        let g: Query<ConfigSquadronQuery> = Query::try_from_uri(&uri("squadron=btc-open")).unwrap();
        assert_eq!(squadron_param(&g.squadron).as_deref(), Some("btc-open"));
        let p: Query<PatchConfigQuery> = Query::try_from_uri(&uri("squadron=btc-open&scope=global_only")).unwrap();
        assert_eq!(squadron_param(&p.squadron).as_deref(), Some("btc-open"));
        for q in ["", "squadron=", "squadron=%20", "scope=global_only"] {
            let p: Query<PatchConfigQuery> = Query::try_from_uri(&uri(q)).unwrap();
            assert_eq!(squadron_param(&p.squadron), None, "{q:?}");
            let g: Query<ConfigSquadronQuery> = Query::try_from_uri(&uri(q)).unwrap();
            assert_eq!(squadron_param(&g.squadron), None, "{q:?}");
        }
    }

    /// [B109] The handler itself, not just the parse: a squadron that has no
    /// row is never answered with the global row (404, or 500 with no
    /// database), and no squadron still is.
    #[tokio::test]
    async fn a_squadron_read_never_returns_the_global_row() {
        if crate::helpers::dynamic_config::read_only_mode() { return; }
        let global = Arc::new(DynamicConfig::default());
        let r = config_response(Arc::clone(&global), ConfigSquadronQuery { squadron: Some("b109-no-such-squadron".into()) }).await;
        assert_ne!(r.status(), StatusCode::OK, "an unknown squadron was answered with the global row");
        let r = config_response(global, ConfigSquadronQuery { squadron: Some(" ".into()) }).await;
        assert_eq!(r.status(), StatusCode::OK);
    }

    /// The escape hatch still exists for a caller that means "seed only".
    #[test]
    fn global_only_can_be_requested_explicitly() {
        let q: PatchConfigQuery =
            serde_json::from_str(r#"{"scope":"global_only"}"#).expect("deserializes");
        assert_eq!(q.scope, PatchScope::GlobalOnly);
    }

    /// The wire spelling the Control Tower would send, kept in step with the
    /// profile endpoint's `ProfileScope` so the two cannot drift apart.
    #[test]
    fn scope_spellings_match_the_profile_endpoint() {
        let q: PatchConfigQuery =
            serde_json::from_str(r#"{"scope":"global_and_deployed"}"#).expect("deserializes");
        assert_eq!(q.scope, PatchScope::GlobalAndDeployed);
    }
}

// ─── Deployment Region & Taxonomy Endpoints ──────────────────────────────────

/// Response for GET /api/deployment/region.
#[derive(Serialize)]
struct DeploymentRegionResponse {
    region: String,
    available_types: Vec<String>,
}

/// GET /api/deployment/region
///
/// Returns the deployment region and available market types based on feature flags.
/// US deployment: politics, sports only (crypto wing is auto-managed)
/// Kalshi deployment: crypto only
/// INTL deployment (intl_clob feature): politics, sports, crypto
async fn get_deployment_region() -> Response {
    debug!("Received GET /api/deployment/region");
    
    #[cfg(feature = "intl_clob")]
    let (region, types) = ("intl", vec!["politics", "sports", "crypto"]);

    // Kalshi carries far more politics and sports than crypto — 4,626 and 815
    // open markets respectively against a handful of crypto series. Listing only
    // crypto hid the venue's entire brand from its own customers, and DRADIS has
    // supported two vipers on those classes all along.
    #[cfg(all(not(feature = "intl_clob"), feature = "kalshi"))]
    let (region, types) = ("kalshi", vec!["politics", "sports", "crypto"]);

    // Crypto belongs here as much as on the other venues: the crypto wing is
    // live and trading (`us-crypto-open`), and "the wing manages it" is no more
    // a reason to hide the class than Kalshi's rotation loop is for its crypto.
    // The list predates that wing existing.
    #[cfg(all(not(feature = "intl_clob"), not(feature = "kalshi")))]
    let (region, types) = ("us", vec!["politics", "sports", "crypto"]);
    
    Json(DeploymentRegionResponse {
        region: region.to_string(),
        available_types: types.into_iter().map(String::from).collect(),
    }).into_response()
}

/// Raptor kind info for taxonomy endpoints.
#[derive(Serialize)]
struct RaptorKindResponse {
    id: String,
    display: String,
    implemented: bool,
}

/// Viper kind info for taxonomy endpoints.
#[derive(Serialize)]
struct ViperKindResponse {
    id: String,
    display: String,
    venue_agnostic: bool,
}

/// Query params for taxonomy endpoints.
#[derive(Deserialize)]
struct TaxonomyQuery {
    market_class: String,
}

/// GET /api/taxonomy/raptors?market_class=crypto
///
/// Returns the raptor kinds available for a given market class.
async fn get_taxonomy_raptors(Query(q): Query<TaxonomyQuery>) -> Response {
    debug!("Received GET /api/taxonomy/raptors for class {}", q.market_class);
    
    let Some(pool) = db::pool() else {
        return Json(Vec::<RaptorKindResponse>::new()).into_response();
    };
    
    let raptors = db::raptors_for_class_full(pool, &q.market_class).await;
    Json(raptors.into_iter().map(|(id, display, implemented)| RaptorKindResponse {
        id,
        display,
        implemented,
    }).collect::<Vec<_>>()).into_response()
}

/// GET /api/taxonomy/vipers?market_class=crypto
///
/// Returns the viper kinds available for a given market class.
async fn get_taxonomy_vipers(Query(q): Query<TaxonomyQuery>) -> Response {
    debug!("Received GET /api/taxonomy/vipers for class {}", q.market_class);
    
    let Some(pool) = db::pool() else {
        return Json(Vec::<ViperKindResponse>::new()).into_response();
    };
    
    let vipers = db::vipers_for_class_full(pool, &q.market_class).await;
    Json(vipers.into_iter().map(|(id, display, venue_agnostic)| ViperKindResponse {
        id,
        display,
        venue_agnostic,
    }).collect::<Vec<_>>()).into_response()
}

// ─── Available Markets Endpoint ──────────────────────────────────────────────

/// Query params for GET /api/markets/available.
#[derive(Deserialize)]
struct AvailableMarketsQuery {
    market_type: String,           // "crypto" | "sports" | "politics"
    expiry_window: Option<String>, // "1h" | "4h" | "24h" | "7d"
    min_liquidity: Option<f64>,
}

/// A market available for squadron deployment.
#[derive(Serialize)]
pub(crate) struct AvailableMarket {
    pub(crate) condition_id: String,
    pub(crate) question: String,
    /// The venue's resolution criteria, verbatim, or empty where it publishes none.
    ///
    /// The question is frequently not enough to choose a market on: "Bitcoin Up or
    /// Down on October 3?" names no reference price, because the market compares
    /// two timestamps rather than quoting a strike. The criteria say which candle,
    /// on which exchange, at which two times. This was already being fetched and
    /// thrown away (bound as `_desc`), so an operator picking a market to take the
    /// helm on could not see what they were actually betting on.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) criteria: String,
    pub(crate) market_class: String,
    pub(crate) end_date: Option<String>,
    pub(crate) liquidity: f64,
    pub(crate) tokens: AvailableMarketTokens,
}

#[derive(Serialize)]
pub(crate) struct AvailableMarketTokens {
    pub(crate) yes_id: String,
    pub(crate) no_id: String,
}

#[derive(Serialize)]
struct AvailableMarketsResponse {
    markets: Vec<AvailableMarket>,
}

/// Does this build run a deployment-queue consumer?
///
/// Every venue now drains the queue with the one consumer,
/// `venues::deployment::run_deployment_processor`, through its own
/// `DeploymentRunner`: `KalshiDeploymentRunner`, `UsDeploymentRunner` and
/// `cag::adama::IntlDeploymentRunner`. Intl had a second consumer of its own
/// (`run_adama_processor`) until it was folded in — while it existed, intl
/// silently lacked restart requeue, auto-deploy seeding and any cancellation
/// path, because those were fixed once in the shared consumer and never
/// back-ported. Kept rather than deleted because the coupling is
/// worth being able to grep from both ends: if a future venue ships without a
/// consumer, this is where it says so, and the deploy endpoint refuses cleanly
/// instead of writing a row nothing will ever collect.
const DEPLOY_QUEUE_HAS_CONSUMER: bool = true;


/// A lazily-connected venue handle for market discovery.
///
/// Caches a SUCCESSFUL connection for the process lifetime and a FAILED one for
/// [`Self::RETRY_AFTER`]. Both halves matter and pull in opposite directions:
///
/// * Caching the failure permanently — which `OnceCell<Option<_>>` does — let a
///   single transient error disable market discovery for the whole process. The
///   operator saw an empty market list from then on, with the cause a lone
///   warning that had scrolled away.
/// * Not caching it at all makes every browse re-attempt the connect. Against a
///   venue that rate-limits (Cloudflare 1015, which several restarts in quick
///   succession will trigger), that keeps the limiter tripped and turns a brief
///   outage into a standing one.
///
/// So: retry, but not on every keystroke.
// The intl CLOB discovers through the Gamma API rather than a venue handle, so
// this is unused on that build.
#[cfg_attr(feature = "intl_clob", allow(dead_code))]
struct VenueSlot<V> {
    connected: Option<std::sync::Arc<V>>,
    last_failure: Option<std::time::Instant>,
}

#[cfg_attr(feature = "intl_clob", allow(dead_code))]
impl<V> VenueSlot<V> {
    /// How long to wait before re-attempting after a failed connect.
    const RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(30);

    const fn new() -> Self {
        Self { connected: None, last_failure: None }
    }

    /// The cached handle, connecting if there is none and the cooldown has passed.
    async fn get_or_connect<F, Fut, E>(&mut self, connect: F) -> Option<std::sync::Arc<V>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<V, E>>,
        E: std::fmt::Display,
    {
        if let Some(v) = self.connected.as_ref() {
            return Some(std::sync::Arc::clone(v));
        }
        if let Some(at) = self.last_failure {
            if at.elapsed() < Self::RETRY_AFTER {
                debug!("venue connect on cooldown, {}s remaining",
                       (Self::RETRY_AFTER - at.elapsed()).as_secs());
                return None;
            }
        }
        match connect().await {
            Ok(v) => {
                let v = std::sync::Arc::new(v);
                self.connected = Some(std::sync::Arc::clone(&v));
                self.last_failure = None;
                Some(v)
            }
            Err(e) => {
                warn!("Venue connect failed for market discovery: {e}");
                self.last_failure = Some(std::time::Instant::now());
                None
            }
        }
    }
}

/// Default max-time-to-close for a market class, in seconds.
///
/// The sensible value depends on the VENUE as much as the class, because the
/// venues structure the same category completely differently.
///
/// Polymarket sports are game-day markets, so 24h is right there. Kalshi sports
/// are season futures — measured 2026-08-22, its 5,715 open sports markets had a
/// median 6,896 hours to close and NOT ONE closed within seven days ("Will
/// Philadelphia win the 2027 Pro Basketball Final" closes in 25,748h). Applying
/// the Polymarket default to Kalshi filtered the entire category to nothing,
/// which reads as "no markets available" rather than as a filter doing its job.
///
/// Shared by the browse list and Quick deploy: when Quick had its own hardcoded
/// 7-day window, it found nothing for classes the browse list happily showed.
pub(crate) fn default_expiry_secs(market_type: &str) -> i64 {
    #[cfg(all(not(feature = "intl_clob"), feature = "kalshi"))]
    match market_type.to_lowercase().as_str() {
        "sports" => 63_072_000,   // 2y — championship futures
        "politics" => 63_072_000, // 2y — election cycles run long
        "crypto" => 2_592_000,    // 30d
        _ => 604_800,
    }
    // Polymarket US structures crypto as year-scale price targets ("Will Bitcoin
    // be above $200,000 in 2026?"), not the 15-minute and daily strikes the
    // other venues list. A 30-day horizon excluded every crypto market it has —
    // including the one its own crypto wing was trading — so browsing crypto
    // returned nothing on a venue that demonstrably had crypto markets.
    #[cfg(all(not(feature = "intl_clob"), not(feature = "kalshi")))]
    match market_type.to_lowercase().as_str() {
        "sports" => 86_400,      // 24h — game-day markets
        "crypto" => 63_072_000,  // 2y — year-scale price targets
        "politics" => 31_536_000,// 1y — election cycles
        _ => 604_800,            // 7d fallback
    }
    #[cfg(feature = "intl_clob")]
    match market_type.to_lowercase().as_str() {
        "sports" => 86_400,     // 24h — game-day markets
        "crypto" => 2_592_000,  // 30d — price targets have longer horizons
        "politics" => 7_776_000,// 90d — longer horizons
        _ => 604_800,           // 7d fallback
    }
}

#[cfg(test)]
mod deploy_horizon_tests {
    use super::default_expiry_secs;

    /// Quick deploy bounds its choice by min(discovery window, horizon). The two
    /// answer different questions: discovery reaches years out because Kalshi
    /// structures politics and sports as multi-year futures, while selection has
    /// to hand the vipers something they can actually trade.
    fn selectable_secs(class: &str, horizon_days: i64) -> i64 {
        default_expiry_secs(class).min(horizon_days * 86_400)
    }

    /// The concrete case from QA: Quick deploy chose KXCITRINI-28JUL01, closing
    /// in July 2028, for a squadron whose only vipers are Arbitrage and Maker.
    #[test]
    fn a_multi_year_market_is_out_of_reach_at_the_default_horizon() {
        let two_years = 730 * 86_400;
        for class in ["politics", "sports"] {
            let limit = selectable_secs(class, crate::config::DEPLOY_MAX_DAYS_TO_CLOSE as i64);
            assert!(
                limit < two_years,
                "{class}: a 2028 market is still selectable ({limit}s)",
            );
        }
    }

    /// The horizon must bound selection, never widen it beyond what discovery
    /// would return — otherwise raising the knob silently changes the class
    /// filter as well.
    #[test]
    fn the_horizon_can_only_narrow_the_window() {
        for class in ["politics", "sports", "crypto", "weather"] {
            for days in [1_i64, 30, 90, 100_000] {
                assert!(
                    selectable_secs(class, days) <= default_expiry_secs(class),
                    "{class} at {days}d exceeded the discovery window",
                );
            }
        }
    }

    /// A tight horizon must still leave something selectable for crypto, which
    /// is where the venue's own rotation operates on 15-minute and daily markets.
    #[test]
    fn a_tight_horizon_still_admits_short_dated_crypto() {
        assert!(selectable_secs("crypto", 1) >= 86_400, "a one-day horizon excluded daily crypto");
    }
}

#[cfg(test)]
mod discovery_window_tests {
    use super::default_expiry_secs;

    /// Quick deploy used a hardcoded 7-day window while the browse list used
    /// this function. On Kalshi that combination reported "No politics markets
    /// available for deployment" for a category the browse list could list,
    /// because no Kalshi politics or sports market closes within a week.
    #[test]
    fn every_class_admits_more_than_a_week_where_the_venue_needs_it() {
        const WEEK: i64 = 7 * 24 * 3600;
        for class in ["politics", "sports", "crypto"] {
            let secs = default_expiry_secs(class);
            assert!(secs > 0, "{class} has no window");
            #[cfg(all(not(feature = "intl_clob"), feature = "kalshi"))]
            assert!(
                secs > WEEK,
                "{class}: Kalshi structures this as a long-dated future; {secs}s hides the whole category",
            );
            #[cfg(not(all(not(feature = "intl_clob"), feature = "kalshi")))]
            let _ = WEEK;
        }
    }

    /// Case must not decide whether a category is visible.
    #[test]
    fn the_window_is_case_insensitive() {
        for class in ["politics", "sports", "crypto"] {
            assert_eq!(
                default_expiry_secs(class),
                default_expiry_secs(&class.to_uppercase()),
                "{class} changed window with case",
            );
        }
    }

    /// An unknown class must still be usable rather than resolving to zero.
    #[test]
    fn an_unknown_class_falls_back_to_a_week() {
        assert_eq!(default_expiry_secs("weather"), 604_800);
    }
}

/// Liquidity floor for market discovery. Quick deploy sorts by liquidity and
/// takes the best, so it uses the same floor as the browse list rather than a
/// stricter one — otherwise Quick refuses to deploy a market the operator can
/// see listed, with an error that says none exist.
pub(crate) const DISCOVERY_MIN_LIQUIDITY: f64 = 500.0;

/// GET /api/markets/available?market_type=crypto&expiry_window=4h&min_liquidity=1000
///
/// Returns available markets for squadron deployment, filtered by type.
/// Uses the Gamma API (INTL) or retail venue (US) depending on build features.
async fn get_available_markets(Query(q): Query<AvailableMarketsQuery>) -> Response {
    debug!("Received GET /api/markets/available for type {}", q.market_type);
    
    let market_type = q.market_type.to_lowercase();
    let min_liquidity = q.min_liquidity.unwrap_or(DISCOVERY_MIN_LIQUIDITY);
    
    // Parse expiry window to seconds. The sensible default depends on the VENUE
    // as much as the class, because the venues structure the same category
    // completely differently.
    //
    // Polymarket sports are game-day markets, so 24h is right there. Kalshi
    // sports are season futures — measured 2026-08-22, its 5,715 open sports
    // markets had a median 6,896 hours to close and NOT ONE closed within seven
    // days ("Will Philadelphia win the 2027 Pro Basketball Final" closes in
    // 25,748h). Applying the Polymarket default to Kalshi filtered the entire
    // category to nothing, which read as "no markets available" rather than as
    // a filter doing its job.
    let default_expiry = default_expiry_secs(&q.market_type);
    
    let max_expiry_secs: i64 = crate::api::markets::expiry_window_secs(q.expiry_window.as_deref(), default_expiry);
    
    let http = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .unwrap_or_default();
    
    let markets = fetch_markets_by_type(&http, &market_type, max_expiry_secs, min_liquidity).await;
    
    Json(AvailableMarketsResponse { markets }).into_response()
}

/// Fetch markets from Gamma API filtered by market type.
/// Uses existing helpers: fetch_simplified_crypto_candidates for crypto,
/// tag-based filtering for sports, regex for politics.
#[cfg(feature = "intl_clob")]
pub(crate) async fn fetch_markets_by_type(
    http: &reqwest::Client,
    market_type: &str,
    _max_expiry_secs: i64,
    min_liquidity: f64,
) -> Vec<AvailableMarket> {
    // For sports, use tag-based filtering from /sports endpoint
    if market_type == "sports" {
        return fetch_sports_markets_by_tags(http, _max_expiry_secs, min_liquidity).await;
    }
    
    // For crypto, the same sources the squadron's own discovery uses: the
    // current and next hourly "Up or Down" markets by slug (the volume scan
    // cannot reach them; see `fetch_hourly_candidates_by_slug`), then the
    // volume scan for strike, window and daily markets.
    if market_type == "crypto" {
        let (by_slug, by_volume) = tokio::join!(
            crate::helpers::market::fetch_hourly_candidates_by_slug(http, "all", chrono::Utc::now()),
            crate::helpers::market::fetch_simplified_crypto_candidates(http, "all"),
        );
        let candidates = crate::helpers::market::merge_candidates(vec![by_slug, by_volume]);
        let mut out: Vec<AvailableMarket> = candidates
            .into_iter()
            .filter(|(_, _, _, vol, _, _, _, _)| *vol >= min_liquidity)
            .map(|(tokens, question, _slug, liquidity, _priority, end_date, desc, condition_id)| {
                AvailableMarket {
                    condition_id,
                    question,
                    criteria: desc,
                    market_class: "crypto".to_string(),
                    end_date: end_date.map(|dt| dt.to_rfc3339()),
                    liquidity,
                    tokens: AvailableMarketTokens {
                        yes_id: crate::venues::intl::market_id_from_u256(tokens[0]).to_string(),
                        no_id: crate::venues::intl::market_id_from_u256(tokens[1]).to_string(),
                    },
                }
            })
            .collect();
        
        out.sort_by(|a, b| b.liquidity.partial_cmp(&a.liquidity).unwrap_or(std::cmp::Ordering::Equal));
        out.truncate(50);
        info!("📊 fetch_markets_by_type: found {} crypto markets", out.len());
        return out;
    }
    
    // For politics, use regex filtering (no clean umbrella tags exist)
    let mut out = Vec::new();
    let now = chrono::Utc::now();
    
    let filter_patterns: Vec<regex::Regex> = vec![
        regex::Regex::new(r"(?i)\belection\b").ok(),
        regex::Regex::new(r"(?i)\bpresident\b").ok(),
        regex::Regex::new(r"(?i)\bsenate\b").ok(),
        regex::Regex::new(r"(?i)\bcongress\b").ok(),
        regex::Regex::new(r"(?i)\bvote\b").ok(),
        regex::Regex::new(r"(?i)\bprime minister\b").ok(),
        regex::Regex::new(r"(?i)\bgovernment\b").ok(),
        regex::Regex::new(r"(?i)\btrump\b").ok(),
        regex::Regex::new(r"(?i)\bbiden\b").ok(),
    ].into_iter().flatten().collect();
    
    // Fetch top markets by volume, then filter locally
    let url = "https://gamma-api.polymarket.com/markets?active=true&closed=false&limit=200&order=volume24hrClob&ascending=false";
    
    let resp = match http.get(url).send().await {
        Ok(r) => r,
        Err(e) => {
            warn!("Market fetch failed: {}", e);
            return out;
        }
    };
    
    let data: serde_json::Value = match resp.json().await {
        Ok(d) => d,
        Err(_) => return out,
    };
    
    let markets_arr = data.as_array()
        .or_else(|| data.get("data").and_then(|v| v.as_array()));
    
    if let Some(arr) = markets_arr {
        for m in arr {
            let question = m.get("question")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            
            // Filter by market type using regex patterns
            let matches_type = filter_patterns.iter().any(|re| re.is_match(&question));
            if !matches_type {
                continue;
            }
            
            // Skip if already seen (dedup by condition_id)
            let condition_id = m.get("conditionId")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string();
            if condition_id.is_empty() || out.iter().any(|e: &AvailableMarket| e.condition_id == condition_id) {
                continue;
            }
            
            // Check liquidity
            let volume = m.get("volume24hrClob")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            if volume < min_liquidity {
                continue;
            }

            // Same rule as the sports list: untradeable is unlistable.
            if !gamma_accepting_orders(m) {
                continue;
            }

            // Check expiry
            let end_date_str = m.get("endDate")
                .or_else(|| m.get("event").and_then(|e| e.get("endDate")))
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            
            let close_time = chrono::DateTime::parse_from_rfc3339(end_date_str)
                .ok()
                .map(|dt| dt.with_timezone(&chrono::Utc));
            
            if let Some(ct) = close_time {
                let secs_left = (ct - now).num_seconds();
                if secs_left < 300 || secs_left > _max_expiry_secs {
                    continue; // Too close to expiry or too far out
                }
            }
            
            // Extract token IDs
            let tokens = crate::helpers::json::extract_token_ids_u256(m);
            if tokens.len() < 2 {
                continue;
            }
            
            out.push(AvailableMarket {
                condition_id,
                question,
                // Straight from the same record the question came from.
                criteria: m.get("description").and_then(|d| d.as_str()).unwrap_or_default().to_string(),
                market_class: "politics".to_string(),
                end_date: close_time.map(|ct| ct.to_rfc3339()),
                liquidity: volume,
                tokens: AvailableMarketTokens {
                    yes_id: crate::venues::intl::market_id_from_u256(tokens[0]).to_string(),
                    no_id: crate::venues::intl::market_id_from_u256(tokens[1]).to_string(),
                },
            });
        }
    }
    
    info!("📊 fetch_markets_by_type: found {} politics markets", out.len());
    
    // Sort by liquidity descending
    out.sort_by(|a, b| b.liquidity.partial_cmp(&a.liquidity).unwrap_or(std::cmp::Ordering::Equal));
    
    // Limit to top 50
    out.truncate(50);
    out
}

/// Does this Gamma market record say the venue still takes orders on it?
///
/// An absent field is read as "yes": Gamma has always sent `acceptingOrders`,
/// and dropping every market on the day it stops would empty the deploy list
/// for a schema change rather than a closure. Only an explicit `false` excludes.
#[cfg(feature = "intl_clob")]
pub(crate) fn gamma_accepting_orders(m: &serde_json::Value) -> bool {
    m.get("acceptingOrders").and_then(|v| v.as_bool()) != Some(false)
}

/// Is this Gamma sports record a game moneyline — the one shape the sports
/// class trades?
///
/// The sports tags admit everything Polymarket files under a sport: on the
/// live umbrella tag (2026-09-09, top 100 by volume) 42 were moneylines, 30
/// were season futures ("Will Liverpool win the Champions League?"), and the
/// rest spreads, totals, esports map handicaps and per-map `child_moneyline`
/// legs. The sports squadron prices none of those: its vipers work a single
/// game's YES/NO book to its result, and a future ties collateral up for a
/// season while a spread or total is a different bet with the same team
/// names on it. Gamma labels the shape in `sportsMarketType`, so the class is
/// defined by that field — a market without it, or with any other value, is
/// not offered. An empty list is the honest answer to a slate with no games;
/// a squadron on a season future would hold the class slot for months.
#[cfg(feature = "intl_clob")]
pub(crate) fn gamma_is_game_moneyline(m: &serde_json::Value) -> bool {
    m.get("sportsMarketType")
        .and_then(|v| v.as_str())
        .is_some_and(|t| t.eq_ignore_ascii_case("moneyline"))
}

/// Fetch sports markets using tag IDs from the /sports endpoint.
/// This is the official Polymarket approach per their API docs.
///
/// Only game moneylines are returned — see [`gamma_is_game_moneyline`].
#[cfg(feature = "intl_clob")]
async fn fetch_sports_markets_by_tags(
    http: &reqwest::Client,
    max_expiry_secs: i64,
    min_liquidity: f64,
) -> Vec<AvailableMarket> {
    let mut out = Vec::new();
    let now = chrono::Utc::now();
    // Sports-tagged markets that were not game moneylines, for the summary line.
    let mut not_moneyline = 0usize;
    
    // Step 1: Fetch all sports and collect their tag IDs
    let sports_url = "https://gamma-api.polymarket.com/sports";
    let sports_resp = match http.get(sports_url).send().await {
        Ok(r) => r,
        Err(e) => {
            warn!("Sports endpoint fetch failed: {}", e);
            return out;
        }
    };
    
    let sports_data: serde_json::Value = match sports_resp.json().await {
        Ok(d) => d,
        Err(_) => return out,
    };
    
    // Collect unique tag IDs from all sports
    let mut tag_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
    if let Some(arr) = sports_data.as_array() {
        for sport in arr {
            if let Some(tags_str) = sport.get("tags").and_then(|v| v.as_str()) {
                for tag in tags_str.split(',') {
                    let tag = tag.trim();
                    if !tag.is_empty() {
                        tag_ids.insert(tag.to_string());
                    }
                }
            }
        }
    }
    
    // Step 2: Fetch markets for each tag (parallelize with first few high-volume tags)
    // Use tag_id=1 which appears in all sports as an umbrella
    let primary_tags: Vec<&str> = vec!["1", "450", "100381"]; // Sports umbrella, NFL, MLB
    
    for tag_id in primary_tags.iter().take(3) {
        let url = format!(
            "https://gamma-api.polymarket.com/markets?tag_id={}&active=true&closed=false&limit=100&order=volume24hrClob&ascending=false",
            tag_id
        );
        
        let resp = match http.get(&url).send().await {
            Ok(r) => r,
            Err(_) => continue,
        };
        
        let data: serde_json::Value = match resp.json().await {
            Ok(d) => d,
            Err(_) => continue,
        };
        
        let markets_arr = data.as_array()
            .or_else(|| data.get("data").and_then(|v| v.as_array()));
        
        if let Some(arr) = markets_arr {
            for m in arr {
                let question = m.get("question")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                
                let condition_id = m.get("conditionId")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                
                // Skip duplicates
                if condition_id.is_empty() || out.iter().any(|e: &AvailableMarket| e.condition_id == condition_id) {
                    continue;
                }

                // The sports class is game moneylines. Futures, spreads,
                // totals and per-map legs share the tags and must not fill
                // the slot — see `gamma_is_game_moneyline`.
                if !gamma_is_game_moneyline(m) {
                    not_moneyline += 1;
                    continue;
                }
                
                // Check liquidity
                let volume = m.get("volume24hrClob")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0);
                if volume < min_liquidity {
                    continue;
                }

                // The listing is `active=true&closed=false`, but a market
                // stops accepting orders before either flag flips — a match
                // that just ended, a market on hold — and such a market cannot
                // be traded. Nothing that cannot be traded belongs in a list
                // whose only purpose is choosing what to trade.
                if !gamma_accepting_orders(m) {
                    continue;
                }

                // Check expiry
                let end_date_str = m.get("endDate")
                    .or_else(|| m.get("event").and_then(|e| e.get("endDate")))
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();

                let close_time = chrono::DateTime::parse_from_rfc3339(end_date_str)
                    .ok()
                    .map(|dt| dt.with_timezone(&chrono::Utc));

                if let Some(ct) = close_time {
                    let secs_left = (ct - now).num_seconds();
                    if secs_left < 300 || secs_left > max_expiry_secs {
                        continue;
                    }
                }

                // Extract token IDs
                let tokens = crate::helpers::json::extract_token_ids_u256(m);
                if tokens.len() < 2 {
                    continue;
                }
                
                out.push(AvailableMarket {
                    condition_id,
                    question,
                    criteria: m.get("description").and_then(|d| d.as_str()).unwrap_or_default().to_string(),
                    market_class: "sports".to_string(),
                    end_date: close_time.map(|ct| ct.to_rfc3339()),
                    liquidity: volume,
                    tokens: AvailableMarketTokens {
                        yes_id: crate::venues::intl::market_id_from_u256(tokens[0]).to_string(),
                        no_id: crate::venues::intl::market_id_from_u256(tokens[1]).to_string(),
                    },
                });
            }
        }
    }
    
    // Sort by liquidity and limit
    out.sort_by(|a, b| b.liquidity.partial_cmp(&a.liquidity).unwrap_or(std::cmp::Ordering::Equal));
    out.truncate(50);
    info!(
        "📊 fetch_markets_by_type: found {} sports moneylines ({} sports-tagged markets were futures, spreads, totals or map legs and were not offered)",
        out.len(), not_moneyline,
    );
    out
}

#[cfg(all(test, feature = "intl_clob"))]
mod sports_class_tests {
    use super::gamma_is_game_moneyline;
    use serde_json::json;

    /// The shapes Gamma files under the sports tags, as served live on
    /// 2026-09-09. Only the game moneyline is the sports class; everything
    /// else is a bet the squadron cannot price, and a season future would
    /// hold the class slot for months while looking deployed.
    #[test]
    fn only_a_game_moneyline_is_the_sports_class() {
        assert!(gamma_is_game_moneyline(&json!({ "question": "Patriots vs. Seahawks", "sportsMarketType": "moneyline" })));
        for (q, kind) in [
            ("Spread: Seahawks (-3.5)", "spreads"),
            ("Patriots vs. Seahawks: O/U 44.5", "totals"),
            ("Dota 2: MOUZ vs Klim Sani4 - Game 2 Winner", "child_moneyline"),
            ("CS: 9z vs G2 - Map 1 Handicap", "map_handicap"),
        ] {
            assert!(!gamma_is_game_moneyline(&json!({ "question": q, "sportsMarketType": kind })), "{q} admitted as a moneyline");
        }
        // Season futures carry the sports tags and no `sportsMarketType` at all.
        assert!(!gamma_is_game_moneyline(&json!({ "question": "Will Liverpool win the 2026-27 UEFA Champions League?" })));
        assert!(!gamma_is_game_moneyline(&json!({ "question": "x", "sportsMarketType": null })));
    }
}

/// Fetch markets for the US retail venue via `UsRetailVenue::discover_binary_markets`.
///
/// The venue handle is connected on first use and cached, but only on SUCCESS —
/// a failed connect is retried on the next request rather than remembered.
///
/// `OnceCell<Option<_>>` cached the failure too, so one transient error disabled
/// market discovery for the rest of the process: the operator saw an empty
/// market list from then on, with the cause a single warning that had scrolled
/// away minutes earlier. Restarts are the common trigger — several in quick
/// succession trip the venue's rate limiter (Cloudflare 1015) on the auth probe,
/// and by the time the limit clears the empty cache is what the browser sees.
///
/// Markets missing a close time degrade to "always open" (venue convention) and
/// pass the expiry filter.
#[cfg(all(not(feature = "intl_clob"), feature = "us_retail"))]
pub(crate) async fn fetch_markets_by_type(
    http: &reqwest::Client,
    market_type: &str,
    max_expiry_secs: i64,
    min_liquidity: f64,
) -> Vec<AvailableMarket> {
    use crate::venues::us::UsRetailVenue;
    static US_VENUE: tokio::sync::Mutex<VenueSlot<UsRetailVenue>> =
        tokio::sync::Mutex::const_new(VenueSlot::new());

    let venue = {
        let mut slot = US_VENUE.lock().await;
        match slot.get_or_connect(|| {
            let http = std::sync::Arc::new(http.clone());
            async move { UsRetailVenue::connect(http).await }
        }).await {
            Some(v) => v,
            None => return Vec::new(),
        }
    };

    // Every class discovers differently on this venue — `/v1/markets` is
    // sports-dominated, so politics and crypto go through `/v1/search` instead.
    // Browsing used `/v1/markets` for all three, which is why politics and
    // crypto came back empty while both of those wings were trading. Routing
    // through the same helper the wings use means the browser can only show
    // markets the deploy runner will also find.
    let pairs = match crate::venues::us::trader::discover_for_class(&venue, market_type).await {
        Ok(p) => p,
        Err(e) => {
            warn!("US venue {market_type} discovery failed: {e:#}");
            return Vec::new();
        }
    };

    let now = chrono::Utc::now();
    let mut out: Vec<AvailableMarket> = Vec::new();
    for p in pairs {
        // Class membership comes from the venue's own wing definition, so a
        // market listed here is one the deploy runner will actually find. The
        // browser used to apply no class filter and stamp every market with the
        // requested class, which listed football under politics and produced
        // deploys that failed at run time.
        if !crate::venues::us::trader::pair_matches_class(&p, market_type).await {
            continue;
        }
        // The Polymarket US gateway returns no volume field, so every pair
        // reports 0 and a liquidity floor removes the entire venue. Treat 0 as
        // "not reported" rather than "no interest": filtering on a number the
        // venue never sends is how this list came back empty for all three
        // classes while three wings were trading happily.
        if p.volume > 0.0 && p.volume < min_liquidity {
            continue;
        }
        if let Some(ct) = p.close_time {
            let secs_left = (ct - now).num_seconds();
            if secs_left < 300 || secs_left > max_expiry_secs {
                continue;
            }
        }
        out.push(AvailableMarket {
            condition_id: p.slug,
            question: p.question,
            // The venue's own description of what settles this market.
            criteria: p.description.clone(),
            market_class: market_type.to_string(),
            end_date: p.close_time.map(|ct| ct.to_rfc3339()),
            liquidity: p.volume,
            tokens: AvailableMarketTokens {
                yes_id: p.long.to_string(),
                no_id: p.short.to_string(),
            },
        });
    }

    // Soonest close first. Ranking by volume is meaningless here — every market
    // reports 0 — so it produced an arbitrary order that merely looked ranked.
    out.sort_by_key(|m| m.end_date.clone().unwrap_or_else(|| "9999".to_string()));
    out.truncate(50);
    info!("📊 fetch_markets_by_type: found {} US markets for type '{}'", out.len(), market_type);
    out
}

/// Fetch markets for the Kalshi venue across its configured crypto series.
///
/// Public endpoints (no credentials needed for discovery). Only crypto-class
/// markets exist in the hunted series, so non-crypto requests return empty.
#[cfg(all(not(feature = "intl_clob"), not(feature = "us_retail"), feature = "kalshi"))]
pub(crate) async fn fetch_markets_by_type(
    _http: &reqwest::Client,
    market_type: &str,
    max_expiry_secs: i64,
    min_liquidity: f64,
) -> Vec<AvailableMarket> {
    use crate::venues::kalshi::KalshiVenue;
    // Cached on success only — a failed init is retried next request rather
    // than remembered. See the note on the US venue handle: caching the failure
    // disabled market discovery for the whole process from one transient error.
    static KALSHI_VENUE: tokio::sync::Mutex<VenueSlot<KalshiVenue>> =
        tokio::sync::Mutex::const_new(VenueSlot::new());
    let venue = {
        let mut slot = KALSHI_VENUE.lock().await;
        match slot.get_or_connect(|| async { KalshiVenue::from_env() }).await {
            Some(v) => v,
            None => return Vec::new(),
        }
    };

    let now = chrono::Utc::now();
    let mut out: Vec<AvailableMarket> = Vec::new();

    // Politics comes from Kalshi's own category taxonomy rather than from
    // series tickers: there are thousands of series (2,226 under Politics
    // alone), so `/events?with_nested_markets=true` is the only viable sweep.
    // Sports does NOT: that sweep never reaches the games, so the class is the
    // configured game series — the same discovery the auto-deploy seeder uses,
    // so the browser only offers what the seeder would choose. See
    // `venues::kalshi::trader::open_sports_game_markets`.
    if market_type == "politics" || market_type == "sports" {
        let found: anyhow::Result<Vec<crate::venues::kalshi::types::KalshiMarket>> = if market_type == "sports" {
            Ok(crate::venues::kalshi::trader::open_sports_game_markets(&venue).await)
        } else {
            let cats: Vec<&str> = crate::config::KALSHI_POLITICS_CATEGORIES
                .split(',').map(str::trim).filter(|c| !c.is_empty()).collect();
            venue.open_markets_for_categories(&cats).await
                .map(|f| f.into_iter().map(|(_cat, m)| m).collect())
        };
        match found {
            Ok(found) => {
                for m in found {
                    let close = m.close_time_utc();
                    let volume = crate::venues::kalshi::types::fp(&m.volume_fp)
                        .and_then(|d| f64::try_from(d).ok())
                        .unwrap_or(0.0);
                    if volume < min_liquidity { continue; }
                    if let Some(ct) = close {
                        let secs_left = (ct - now).num_seconds();
                        if secs_left < 300 || secs_left > max_expiry_secs { continue; }
                    }
                    let question = if m.yes_sub_title.is_empty() {
                        m.title.clone()
                    } else {
                        format!("{} — {}", m.title, m.yes_sub_title)
                    };
                    out.push(AvailableMarket {
                        condition_id: m.ticker.clone(),
                        question,
                        // Kalshi states the question in the title; it publishes no
                        // separate criteria field, so this is deliberately empty rather
                        // than a duplicate of the question.
                        criteria: String::new(),
                        market_class: market_type.to_string(),
                        end_date: close.map(|ct| ct.to_rfc3339()),
                        liquidity: volume,
                        tokens: AvailableMarketTokens {
                            yes_id: crate::venues::kalshi::leg_id(&m.ticker, true),
                            no_id: crate::venues::kalshi::leg_id(&m.ticker, false),
                        },
                    });
                }
            }
            Err(e) => warn!("Kalshi {market_type} discovery failed: {e:#}"),
        }
        out.sort_by(|a, b| b.liquidity.partial_cmp(&a.liquidity).unwrap_or(std::cmp::Ordering::Equal));
        out.truncate(50);
        info!("📊 fetch_markets_by_type: found {} Kalshi markets for type '{}'", out.len(), market_type);
        return out;
    }

    for series in ["KXBTC15M", "KXBTCD", "KXETH15M", "KXETHD"] {
        let markets = match venue.markets_for_series(series).await {
            Ok(m) => m,
            Err(e) => {
                warn!("Kalshi market discovery failed for {series}: {e:#}");
                continue;
            }
        };
        for m in markets {
            let close = m.close_time_utc();
            let volume = crate::venues::kalshi::types::fp(&m.volume_fp)
                .and_then(|d| f64::try_from(d).ok())
                .unwrap_or(0.0);
            if volume < min_liquidity {
                continue;
            }
            if let Some(ct) = close {
                let secs_left = (ct - now).num_seconds();
                if secs_left < 300 || secs_left > max_expiry_secs {
                    continue;
                }
            }
            let question = if m.yes_sub_title.is_empty() {
                m.title.clone()
            } else {
                format!("{} — {}", m.title, m.yes_sub_title)
            };
            out.push(AvailableMarket {
                condition_id: m.ticker.clone(),
                question,
                // Kalshi states the question in the title; it publishes no
                // separate criteria field, so this is deliberately empty rather
                // than a duplicate of the question.
                criteria: String::new(),
                market_class: market_type.to_string(),
                end_date: close.map(|ct| ct.to_rfc3339()),
                liquidity: volume,
                tokens: AvailableMarketTokens {
                    yes_id: crate::venues::kalshi::leg_id(&m.ticker, true),
                    no_id: crate::venues::kalshi::leg_id(&m.ticker, false),
                },
            });
        }
    }
    out.sort_by(|a, b| b.liquidity.partial_cmp(&a.liquidity).unwrap_or(std::cmp::Ordering::Equal));
    out.truncate(50);
    info!("📊 fetch_markets_by_type: found {} Kalshi markets for type '{}'", out.len(), market_type);
    out
}

/// No venue features compiled in — market discovery unavailable.
#[cfg(not(any(feature = "intl_clob", feature = "us_retail", feature = "kalshi")))]
pub(crate) async fn fetch_markets_by_type(
    _http: &reqwest::Client,
    market_type: &str,
    _max_expiry_secs: i64,
    _min_liquidity: f64,
) -> Vec<AvailableMarket> {
    warn!("Market discovery unavailable for type '{}' — no venue feature compiled in", market_type);
    Vec::new()
}

// ─── Squadron Deployment Endpoints ───────────────────────────────────────────

/// Request body for POST /api/squadrons/deploy.
#[derive(Debug, Deserialize)]
struct DeploySquadronRequest {
    mode: String,         // "quick" or "manual"
    market_type: String,  // "crypto", "sports", "politics"
    #[serde(default)]
    #[allow(dead_code)]
    auto_config: bool,
    market_id: Option<String>,
    #[serde(default)]
    raptors: Vec<String>,
    #[serde(default)]
    vipers: Vec<String>,
    /// Per-viper capital budgets: viper kind id → max-exposure USDC.
    /// Applied to the squadron's `DynamicConfig` `*_max_exposure_usdc` fields at spawn.
    #[serde(default)]
    viper_budgets: std::collections::HashMap<String, f64>,
    /// Operator-chosen name, used to tell two squadrons of the same class apart
    /// in the Control Tower and to give each its own config and positions.
    ///
    /// Squadron ids are deliberately stable across restarts and market
    /// rotations — they are the persistence key for a squadron's config, and a
    /// generated id would orphan an operator's tuning on every restart. A name
    /// is stable in the same way while still being unique, which a derived
    /// `{asset}-{cadence}` id is not.
    #[serde(default)]
    name: Option<String>,
}

/// Response for POST /api/squadrons/deploy.
#[derive(Serialize)]
struct DeploySquadronResponse {
    success: bool,
    squadron_id: Option<String>,
    error: Option<String>,
}

/// POST /api/squadrons/deploy
///
/// Deploy a new squadron to a market.
/// - Quick mode: DRADIS auto-selects the best market for the given type
/// - Manual mode: User specifies market_id, raptors, and vipers
async fn deploy_squadron(
    State(_s): State<ApiState>,
    Json(req): Json<DeploySquadronRequest>,
) -> Response {
    info!("📥 POST /api/squadrons/deploy: mode={}, type={}", req.mode, req.market_type);

    // Refuse rather than queue a request nothing will ever pick up.
    //
    // A deploy request is written to the deployment_queue table and consumed by
    // run_adama_processor, which is generic over the on-chain wallet Provider
    // and therefore spawned only on the intl CLOB build. On Kalshi and US the
    // row was written, the API answered "queued", and the squadron never
    // appeared — no error anywhere, in the log or the UI. That is the worst
    // possible failure: the operator is told it worked.
    //
    // These venues run their own market selection, so nothing is lost today by
    // saying so plainly. Operator-chosen squadrons here need a venue-side queue
    // consumer, which is real work: the Kalshi loop trades one market at a time
    // and derives its Raptor stack from a crypto underlying that a politics or
    // sports market does not have.
    if !DEPLOY_QUEUE_HAS_CONSUMER {
        warn!(
            "📋 Deployment refused ({} / {}): no queue processor on this venue build",
            req.mode, req.market_type,
        );
        return Json(DeploySquadronResponse {
            success: false,
            squadron_id: None,
            error: Some(
                "This venue selects and manages its own markets automatically — \
                 operator-deployed squadrons are not available on this build yet. \
                 The squadron it is trading appears on the Main view; use the viper \
                 controls on its squadron page to tune it."
                    .to_string(),
            ),
        }).into_response();
    }
    
    // Validate market type against deployment region.
    // Every venue now accepts all three classes: politics and sports are the
    // bulk of Kalshi and Polymarket US, and the two venue-agnostic vipers
    // (Arbitrage, Maker) have always been mapped to those classes. Crypto is
    // deployable everywhere too — a venue's own rotation loop or wing owning a
    // class is not a reason the operator cannot add a squadron to it.
    // `helm` is a deployment kind rather than a market class: the operator names
    // the market and Helm carries no view about what kind it should be. Omitting
    // it here left everything wired in `kalshi/trader.rs` unreachable through the
    // API, which answered "Unknown market type 'helm'" — the same shape as the
    // Polymarket US routing gap, found the same way.
    #[cfg(all(not(feature = "intl_clob"), feature = "kalshi"))]
    if !matches!(
        req.market_type.as_str(),
        "crypto" | "politics" | "sports" | crate::vipers::helm_impl::KIND
    ) {
        return Json(DeploySquadronResponse {
            success: false,
            squadron_id: None,
            error: Some(format!(
                "Unknown market type '{}' — Kalshi supports crypto, politics, sports and helm",
                req.market_type
            )),
        }).into_response();
    }

    
    // ── Duplicate-squadron guard ─────────────────────────────────────────────
    // The engine's identity model is one squadron per asset/market-class:
    // session state, SQLite pools, dynamic config, and the viper status
    // registry are all keyed by asset (crypto_filter). A second squadron for
    // the same class would silently interleave state with the first. Reject
    // until squadron identity is first-class (see roadmap: A/B experiments).
    {
        let mut summaries = _s.cag.list_squadrons();
        for sq in &mut summaries {
            // Registry copies carry an empty market_class; resolve it so a
            // "crypto" deploy also matches boot-time BTC/ETH squadrons.
            enrich_taxonomy(sq).await;
        }
        // A name is what tells two squadrons of one class apart, so a second one
        // must carry a distinct one rather than silently colliding.
        if let Some(name) = req.name.as_deref().map(str::trim).filter(|n| !n.is_empty()) {
            if summaries.iter().any(|sq| sq.name.eq_ignore_ascii_case(name) && sq.state != "STOOD_DOWN") {
                return Json(DeploySquadronResponse {
                    success: false,
                    squadron_id: None,
                    error: Some(format!("A squadron named \"{name}\" is already running — choose another name.")),
                }).into_response();
            }
        }
    }

    // For Quick mode, auto-select a market
    let market_id = if req.mode == "quick" {
        // Fetch available markets and pick the best one (highest liquidity)
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .unwrap_or_default();
        
        // Quick deploy picks a market to trade, so it is bounded by the
        // deployment horizon rather than by the discovery window. Those are
        // different questions: discovery reaches years out because that is how
        // Kalshi structures politics and sports, but Arbitrage locks collateral
        // until resolution and Maker quotes on a session scale, so pointing
        // either at a 2028 market is a poor use of both. The browse list is
        // unaffected — a longer-dated market can still be deployed by hand.
        let horizon_days = _s.config_rx.borrow().deploy_max_days_to_close as i64;
        let max_secs = default_expiry_secs(&req.market_type).min(horizon_days * 86_400);
        let markets = fetch_markets_by_type(
            &http,
            &req.market_type,
            max_secs,
            DISCOVERY_MIN_LIQUIDITY,
        ).await;
        
        if markets.is_empty() {
            return Json(DeploySquadronResponse {
                success: false,
                squadron_id: None,
                error: Some(format!("No {} markets available for deployment", req.market_type)),
            }).into_response();
        }
        
        // Return the best market (first one, already sorted by liquidity)
        markets[0].condition_id.clone()
    } else {
        // Manual mode: user must provide market_id
        match req.market_id {
            Some(id) => id,
            None => {
                return Json(DeploySquadronResponse {
                    success: false,
                    squadron_id: None,
                    error: Some("Manual mode requires market_id".to_string()),
                }).into_response();
            }
        }
    };

    // ── One squadron per MARKET ──────────────────────────────────────────────
    // Two squadrons of a class are now safe — positions, config and budgets are
    // all keyed by squadron — so the only thing left to prevent is two squadrons
    // quoting the same book against each other, which is self-competition rather
    // than diversification.
    //
    // Checked HERE, after the market is resolved, rather than up with the class
    // checks: in quick mode `req.market_id` is None until the selection above
    // runs, so a check placed earlier saw an empty string and passed every time.
    // The registry cannot answer this either — a squadron records its market's
    // question, never its id — so the queue is the source of truth.
    if let Some(pool) = crate::helpers::db::pool() {
        if crate::helpers::db::deployment_markets_in_flight(pool).await
            .iter()
            .any(|m| m == &market_id)
        {
            warn!("📋 Deployment refused: a squadron is already on market {market_id}");
            return Json(DeploySquadronResponse {
                success: false,
                squadron_id: None,
                error: Some(
                    "A squadron is already running on that market — two squadrons quoting the \
                     same book compete with each other rather than diversifying. Pick a different \
                     market, or stand the existing squadron down first."
                        .to_string(),
                ),
            }).into_response();
        }
    }

    // Validate raptors and vipers (if manual mode)
    let raptors = if req.mode == "manual" && !req.raptors.is_empty() {
        req.raptors.clone()
    } else {
        // Auto-select default raptors for this market class
        default_raptors_for_class(&req.market_type).await
    };
    
    let vipers = if req.mode == "manual" && !req.vipers.is_empty() {
        req.vipers.clone()
    } else {
        // Auto-select default vipers for this market class
        default_vipers_for_class(&req.market_type).await
    };
    
    // Queue the deployment request for the CAG to process
    // NOTE: Full Admiral Adama extension will spawn actual squadron tasks.
    // For now, we record the intent and return success.
    let squadron_name = req.name.as_deref().map(str::trim).unwrap_or("");
    let deployment_id = format!("deploy-{}-{}", req.market_type, chrono::Utc::now().timestamp());
    
    info!(
        deployment_id = %deployment_id,
        market_id = %market_id,
        raptors = ?raptors,
        vipers = ?vipers,
        "🚀 Squadron deployment queued"
    );
    
    // Store deployment request in the database for CAG to pick up
    if let Err(e) = crate::helpers::db::queue_deployment(&deployment_id, &market_id, &req.market_type, squadron_name, &raptors, &vipers, &req.viper_budgets).await {
        error!("Failed to queue deployment: {}", e);
        return Json(DeploySquadronResponse {
            success: false,
            squadron_id: None,
            error: Some(format!("Failed to queue deployment: {}", e)),
        }).into_response();
    }
    
    Json(DeploySquadronResponse {
        success: true,
        squadron_id: Some(deployment_id),
        error: None,
    }).into_response()
}

/// The raptors a market class actually links to, from the taxonomy.
///
/// This used to return a hardcoded list naming things that do not exist —
/// "market_maker" and "reversal" are not raptor kinds — so a deploy request was
/// recorded, and reported back to the operator, advertising a stack the engine
/// would never run. The engine reads `market_class_raptor`; so does this now,
/// and the two cannot drift.
async fn default_raptors_for_class(market_class: &str) -> Vec<String> {
    match crate::helpers::db::pool() {
        Some(p) => crate::helpers::db::raptors_for_class(p, market_class).await,
        None => Vec::new(),
    }
}

/// The vipers a market class actually links to, from the taxonomy.
///
/// Same defect as the raptors above: "trailing_stop" is not a viper kind. A
/// politics deployment reported `["trailing_stop", "time_decay"]` while the
/// engine ran Arbitrage and Maker — the operator was shown neither what they
/// were getting nor anything that exists.
async fn default_vipers_for_class(market_class: &str) -> Vec<String> {
    match crate::helpers::db::pool() {
        Some(p) => crate::helpers::db::vipers_for_class(p, market_class).await,
        None => Vec::new(),
    }
}

/// Response for the deployment-row actions.
#[derive(Serialize)]
struct DeploymentActionResponse {
    success: bool,
    deployment_id: String,
    status: String,
    message: String,
}

/// POST /api/deployments/{id}/dismiss
///
/// Acknowledge a failed deployment so it stops being shown.
///
/// A failed row has no squadron behind it — the deployment never produced one —
/// so "stand down" is the wrong verb and there was nothing for the operator to
/// act on at all: the row simply sat there until a ten-minute timer retired it.
/// Dismissing marks it terminal rather than deleting it, so the failure and its
/// reason stay in the queue for anyone looking later.
async fn dismiss_deployment(Path(id): Path<String>) -> Response {
    info!("📥 POST /api/deployments/{}/dismiss", id);
    match crate::helpers::db::update_deployment_status(&id, "dismissed", None, None).await {
        Ok(()) => Json(DeploymentActionResponse {
            success: true,
            deployment_id: id,
            status: "dismissed".to_string(),
            message: "Deployment dismissed.".to_string(),
        }).into_response(),
        Err(e) => {
            warn!("dismiss {id} failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, format!("could not dismiss: {e}")).into_response()
        }
    }
}

/// POST /api/deployments/{id}/retry
///
/// Put a failed deployment back in the queue.
///
/// Worth having because failures are not all alike. "Market is no longer listed"
/// will fail again and should be dismissed; a venue rate-limit or a transient
/// connect error is exactly the case where the same request succeeds moments
/// later, and re-entering it by hand means re-picking the market from a list
/// that has since moved on.
async fn retry_deployment(Path(id): Path<String>) -> Response {
    info!("📥 POST /api/deployments/{}/retry", id);
    // Back to 'pending' with the error cleared — the processor's own poll picks
    // it up, so this needs no venue-specific knowledge.
    match crate::helpers::db::update_deployment_status(&id, "pending", None, None).await {
        Ok(()) => Json(DeploymentActionResponse {
            success: true,
            deployment_id: id,
            status: "pending".to_string(),
            message: "Deployment re-queued — the engine collects it within a few seconds.".to_string(),
        }).into_response(),
        Err(e) => {
            warn!("retry {id} failed: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, format!("could not retry: {e}")).into_response()
        }
    }
}

/// Response for GET /api/deployments.
#[derive(Serialize)]
struct DeploymentStatusResponse {
    id: String,
    market_id: String,
    market_type: String,
    raptors: Vec<String>,
    vipers: Vec<String>,
    status: String,
    squadron_id: Option<String>,
    error: Option<String>,
    created_at: String,
}

/// GET /api/deployments
///
/// Returns all deployment requests from the queue with their status.
async fn get_deployments() -> Response {
    debug!("Received GET /api/deployments");
    
    let deployments = crate::helpers::db::fetch_all_deployments().await;
    
    let response: Vec<DeploymentStatusResponse> = deployments.into_iter().map(|d| {
        DeploymentStatusResponse {
            id: d.0,
            market_id: d.1,
            market_type: d.2,
            raptors: d.3,
            vipers: d.4,
            status: d.5,
            squadron_id: d.6,
            error: d.7,
            created_at: d.8,
        }
    }).collect();
    
    Json(response).into_response()
}

// ─── Server startup ──────────────────────────────────────────────────────────

/// Spawn the Control Tower axum server.
///
/// Call once from `main()` via `tokio::spawn(run_api_server(...))`.
/// The function runs forever; errors are logged but do not crash the process.
pub async fn run_api_server(
    config_tx: Arc<watch::Sender<Arc<DynamicConfig>>>,
    config_rx: watch::Receiver<Arc<DynamicConfig>>,
    markets_rx: watch::Receiver<HashMap<String, String>>,
    raptor_health_rx: watch::Receiver<HashMap<String, AssetRaptorHealth>>,
    #[cfg(feature = "intl_clob")] safe_address: Address,
    cag: Cag,
) {
    let port = std::env::var("API_PORT")
        .ok()
        .and_then(|p| p.parse::<u16>().ok())
        .unwrap_or(9000);

    // Expose the config broadcast to routes outside ApiState (Setup profile picker).
    //
    // Idempotent: `main` registers the same sender at the moment it creates the
    // channel, so anything reading the global config during startup sees it. This
    // call remains for callers that start an API server without going through
    // `main`, and re-registering the same Arc is a no-op.
    crate::helpers::dynamic_config::register_global_config_tx(Arc::clone(&config_tx));

    let api_key = std::env::var("DRADIS_API_KEY").ok();
    if api_key.is_some() {
        tracing::info!(" API key authentication enabled (DRADIS_API_KEY is set)");
    } else {
        tracing::info!(" API key authentication disabled (set DRADIS_API_KEY to enable)");
    }

    let read_only = std::env::var("DRADIS_READ_ONLY")
        .ok()
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    if read_only {
        tracing::info!(" READ-ONLY demo mode ENABLED — all mutating requests will be rejected (403)");
    }

    // Server-side ring buffer for Raptor signal telemetry (durable across reloads).
    let telemetry_history: TelemetryHistory = Arc::new(Mutex::new(HashMap::new()));

    let state = ApiState { config_tx, config_rx, markets_rx, raptor_health_rx: raptor_health_rx.clone(), api_key, read_only, #[cfg(feature = "intl_clob")] safe_address, cag, telemetry_history: telemetry_history.clone() };

    // Spawn the telemetry sampler — snapshots live Raptor signals into the ring
    // buffer every TELEMETRY_SAMPLE_SECS so the Control Tower has durable,
    // scrubable history that survives browser reloads.
    tokio::spawn(run_telemetry_sampler(raptor_health_rx, telemetry_history));

    // Venue latency probe — feeds GET /api/latency (Control Tower footer meter).
    tokio::spawn(crate::helpers::latency::run_latency_probe());

    // [E111] Machine load sampler — feeds GET /api/load (footer meter).
    tokio::spawn(crate::helpers::machine::run_load_sampler());

    // [E109] Venue trading flag — holds entries and names the pause in
    // GET /api/status while the venue says it is closed. Returns at once on a
    // venue that publishes no flag.
    tokio::spawn(crate::helpers::venue_status::run_venue_status_probe());

    // /api/health is intentionally public — no API key required.
    // Docker HEALTHCHECK, load balancers, and uptime monitors all probe this
    // endpoint without credentials; gating it would mark every container unhealthy.
    // /api/assets is also public — it contains no sensitive data and is queried
    // by the Control Tower before authentication is established.
    let public_routes = Router::new()
        .route("/api/health", get(health))
        .route("/api/assets", get(get_assets));

    // All other routes require X-API-Key when DRADIS_API_KEY is set.
    let protected_routes = Router::new()
        .route("/api/config",                get(get_config).patch(patch_config))
        .route("/api/config/schema",         get(get_config_schema))
        .route("/api/autoscale",             get(get_autoscale))
        .route("/api/pnl/history",           get(get_pnl_history))
        .route("/api/pnl/span",              get(get_pnl_span))
        .route("/api/trades",                get(get_trades))
        .route("/api/trades/stats",          get(get_trade_stats))
        .route("/api/venue-income",          get(get_venue_income))
        .route("/api/venue/collateral-pools", get(get_collateral_pools))
        .route("/api/trades/export",         get(export_trades))
        .route("/api/logs",                  get(get_logs))
        .route("/api/latency",               get(get_latency))
        .route("/api/load",                  get(get_load))
        .route("/api/vipers/status",         get(get_vipers_status))
        .route("/api/convergence/shadow",    get(get_convergence_shadow))
        .route("/api/bookline/record",       get(get_bookline_record))
        .route("/api/gboost/planb/status",   get(get_gboost_planb_status))
        .route("/api/fairvalue/stop-counterfactual", get(get_fairvalue_stop_counterfactual))
        .route("/api/positions",             get(get_open_positions))
        .route("/api/positions/pending",     get(get_pending_positions))
        .route("/api/positions/confirmed",   get(get_confirmed_positions))
        .route("/api/positions/{token_id}",  delete(delete_open_position))
        .route("/api/status",                get(get_status))
        .route("/api/telemetry",             get(get_telemetry))
        .route("/api/telemetry/history",     get(get_telemetry_history))
        .route("/api/telemetry/assets",      get(get_telemetry_assets))
        .route("/api/portfolio",             get(get_portfolio_value))
        .route("/api/llm/recommendations",   get(get_llm_recommendations))
        .route("/api/llm/actions",           get(get_llm_actions))
        .route("/api/llm/actions/{id}/approve", axum::routing::post(approve_llm_action))
        .route("/api/llm/actions/{id}/reject",  axum::routing::post(reject_llm_action))
        // ── Phase 3d: Squadron registry endpoints ──────────────────────────
        .route("/api/squadrons",             get(get_squadrons))
        .route("/api/squadrons/{id}",        get(get_squadron_by_id))
        .route("/api/squadrons/{id}/config", get(get_squadron_config).patch(patch_squadron_config))
        .route("/api/squadrons/deploy",      axum::routing::post(deploy_squadron))
        .route("/api/squadrons/{id}/stand-down", axum::routing::post(stand_down_squadron))
        // ── Squadron Deployment & Taxonomy (Admiral Adama extension) ───────
        .route("/api/deployment/region",     get(get_deployment_region))
        .route("/api/deployments",           get(get_deployments))
        .route("/api/deployments/{id}/dismiss", axum::routing::post(dismiss_deployment))
        .route("/api/deployments/{id}/retry",   axum::routing::post(retry_deployment))
        .route("/api/taxonomy/raptors",      get(get_taxonomy_raptors))
        .route("/api/taxonomy/vipers",       get(get_taxonomy_vipers))
        .route("/api/markets/available",     get(get_available_markets))
        // Live bid/ask/mid for open positions, through the venue trait. Every
        // build serves it: it is how the Trade Log marks an in-flight row.
        .route("/api/positions/quotes",      get(get_position_quotes));

    // The Trade Log's Close Now, on every venue through the `Execution` trait.
    // Registered here and not in the intl-only block below: until 1.5.4 it lived
    // there, and the Kalshi and US builds answered the button with 405 [B73].
    let protected_routes = protected_routes
        .route("/api/positions/manual-exit", axum::routing::post(manual_exit));

    // Intl-only endpoint: self-custody chain-sync against the Safe's holdings.
    #[cfg(feature = "intl_clob")]
    let protected_routes = protected_routes
        .route("/api/positions/sync",        axum::routing::post(sync_positions));

    // Helm intents: the operator's conviction record. Mounted here so the
    // API-key and read-only gates below apply to its writes like any other.
    let protected_routes = protected_routes.merge(crate::api::helm::routes());
    // [E86] Build a Viper: the operator's scripted vipers.
    let protected_routes = protected_routes.merge(crate::api::scripts::routes());
    // [E123] Build a Raptor: the operator's scripted raptors.
    let protected_routes = protected_routes.merge(crate::api::raptors::routes());
    let protected_routes = protected_routes.merge(crate::api::tradelog::routes());
    // The Markets page: live markets, each with the venue's picture and the engine's own view.
    let protected_routes = protected_routes.merge(crate::api::markets::routes());

    let protected_routes = protected_routes
        // API-key check applied to all matched routes (inner layer — runs after CORS).
        // No-op when DRADIS_API_KEY is unset so local-dev workflow is unchanged.
        .layer(axum::middleware::from_fn_with_state(state.clone(), require_api_key))
        // Read-only demo gate — rejects all mutating methods when DRADIS_READ_ONLY=true.
        // No-op otherwise. All mutating endpoints live in protected_routes.
        .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only))
        .with_state(state.clone());

    // Setup & credentials management (prosumer onboarding). Admin-token gate
    // lives inside setup::admin_routes(); the X-API-Key and read-only layers
    // stack on top so existing deployment gates keep applying.
    let setup_routes = crate::api::setup::admin_routes()
        .merge(crate::api::setup::public_routes())
        .layer(axum::middleware::from_fn_with_state(state.clone(), require_api_key))
        .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only));

    // Instance migration (E64): admin-gated like Setup and under the same
    // X-API-Key and read-only layers. Unlike Setup's routes these need the CAG,
    // so they carry the state.
    let migration_routes = crate::api::migration::admin_routes()
        .layer(axum::middleware::from_fn_with_state(state.clone(), require_api_key))
        .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only))
        .with_state(state.clone());

    // Operator funding actions (moving collateral between a venue's pools):
    // admin-gated like Setup, and they need the venue, so they carry the state.
    let funding_routes = crate::api::funding::admin_routes()
        .layer(axum::middleware::from_fn_with_state(state.clone(), require_api_key))
        .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only))
        .with_state(state.clone());

    // [E148] External Orders: the operator's own software comes in with its own
    // key, not the X-API-Key; the Control Tower's side is admin-gated like Setup.
    let external_routes = crate::api::external::caller_routes()
        .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only))
        .merge(crate::api::external::admin_routes()
            .layer(axum::middleware::from_fn_with_state(state.clone(), require_api_key))
            .layer(axum::middleware::from_fn_with_state(state.clone(), enforce_read_only)))
        .with_state(state.clone());
    if !read_only { tokio::spawn(crate::external::settle::run(state.cag.clone())); }

    let app = public_routes
        .merge(external_routes)
        .merge(protected_routes)
        .merge(setup_routes)
        .merge(migration_routes)
        .merge(funding_routes)
        // Permissive CORS (outer layer — runs first, handles OPTIONS pre-flight
        // before the API-key middleware is reached).
        .layer(CorsLayer::permissive());

    // Admiral Adama deployment processor runs in main.rs where it has
    // access to full trading infrastructure (wallet_provider, etc.)

    let addr = format!("0.0.0.0:{}", port);
    let listener = match tokio::net::TcpListener::bind(&addr).await {
        Ok(l)  => l,
        Err(e) => {
            tracing::error!(" Control Tower API: failed to bind on {}: {}", addr, e);
            return;
        }
    };

    tracing::info!(" Control Tower API listening on port {}", port);

    if let Err(e) = axum::serve(listener, app.into_make_service()).await {
        tracing::error!(" Control Tower API error: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use std::str::FromStr;

    fn snap(ts: &str, collateral: &str, total: &str) -> db::PnlSnapshotRow {
        db::PnlSnapshotRow {
            ts: ts.to_string(),
            session_pnl: "0".to_string(),
            collateral: collateral.to_string(),
            total_value: Some(total.to_string()),
        }
    }

    fn secs(ts: &str) -> i64 {
        chrono::DateTime::parse_from_rfc3339(ts).unwrap().timestamp()
    }

    // ── /api/portfolio collateral resolution ([B42] / [B43]) ──────────────

    fn dec(s: &str) -> Decimal { Decimal::from_str(s).unwrap() }

    /// The fresh-instance case that read as broken keys: no CAG session to
    /// ask and an empty `pnl_snapshots` table. The answer is "unknown", never
    /// `0` — zero is what an unfunded wallet reports, and the operator cannot
    /// tell the two apart from a dollar figure.
    #[test]
    fn a_fresh_instance_reports_no_collateral_rather_than_zero() {
        let now = chrono::Utc::now();
        let (c, src, age) = resolve_collateral(None, None, now);
        assert_eq!(c, None);
        assert_eq!(src, CollateralSource::None);
        assert_eq!(age, None);
    }

    /// Zero is a legitimate live reading and must survive as a value.
    #[test]
    fn a_live_zero_balance_is_reported_as_zero_from_the_venue() {
        let now = chrono::Utc::now();
        let stale_snap = Some(("2026-01-01T00:00:00+00:00".to_string(), dec("55.51")));
        let (c, src, age) = resolve_collateral(Some(Decimal::ZERO), stale_snap, now);
        assert_eq!(c, Some(Decimal::ZERO));
        assert_eq!(src, CollateralSource::Live);
        assert_eq!(age, None, "a live reading has no snapshot age");
    }

    /// Without a live probe (every venue but Polymarket International, and the
    /// first seconds on that one) the newest snapshot is the figure, and its
    /// age travels with it so the banner can say how old the cash figure is
    /// instead of calling it "cached".
    #[test]
    fn a_snapshot_reading_carries_its_source_and_age() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-09-08T12:10:00+00:00").unwrap().with_timezone(&chrono::Utc);
        let snap = Some(("2026-09-08T12:00:00+00:00".to_string(), dec("55.51")));
        let (c, src, age) = resolve_collateral(None, snap, now);
        assert_eq!(c, Some(dec("55.51")));
        assert_eq!(src, CollateralSource::Snapshot);
        assert_eq!(age, Some(600));
    }

    /// A snapshot timestamp that does not parse still yields the figure; only
    /// the age is unknown. A clock skew that puts the snapshot in the future
    /// reads as age zero, not negative.
    #[test]
    fn snapshot_age_is_unknown_when_unparseable_and_never_negative() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-09-08T12:00:00+00:00").unwrap().with_timezone(&chrono::Utc);
        let (c, _, age) = resolve_collateral(None, Some(("garbage".to_string(), dec("1"))), now);
        assert_eq!(c, Some(dec("1")));
        assert_eq!(age, None);
        let (_, _, age) = resolve_collateral(None, Some(("2026-09-08T12:05:00+00:00".to_string(), dec("1"))), now);
        assert_eq!(age, Some(0));
    }

    /// The wire shape the Control Tower relies on: `null`, not `"0"`, for an
    /// unknown figure, and the source spelled in snake_case.
    #[test]
    fn portfolio_json_encodes_unknown_collateral_as_null() {
        let v = PortfolioValue {
            collateral: None,
            collateral_source: CollateralSource::None,
            collateral_age_secs: None,
            stranded_collateral: "0".into(),
            positions_value: "0".into(),
            total_value: None,
            unrealized_pnl: "0".into(),
            position_count: 0,
            prices_live: true,
            unpriced_positions: 0,
        };
        let j = serde_json::to_value(&v).unwrap();
        assert!(j["collateral"].is_null());
        assert!(j["total_value"].is_null());
        assert_eq!(j["collateral_source"], "none");
        assert_eq!(j["prices_live"], true, "an empty portfolio has nothing stale about it");
    }

    /// The exact production series that produced the phantom spike.
    ///
    /// On 2026-08-14 a FairValue buy filled at 19:36 and closed at 19:41 for
    /// +$0.44. The portfolio chart showed $64.06 → $66.78 → $64.50. The
    /// snapshots were correct all along; the join was picking each point's
    /// positions_value out of the future.
    fn production_series() -> Vec<db::PnlSnapshotRow> {
        // Newest first, exactly as `get_pnl_history` returns them.
        vec![
            snap("2026-08-14T19:42:15+00:00", "64.50", "64.50"),
            snap("2026-08-14T19:41:15+00:00", "61.71", "63.40"),
            snap("2026-08-14T19:37:15+00:00", "61.71", "63.40"),
            snap("2026-08-14T19:36:15+00:00", "61.71", "64.43"),
            snap("2026-08-14T19:35:15+00:00", "64.06", "64.06"),
            snap("2026-08-14T19:34:15+00:00", "64.06", "64.06"),
        ]
    }

    /// A newest-first slice must not resolve to a later row just because it
    /// came first. This is the whole bug: `find` over a ±120s window returned
    /// the newest match, so 19:34 paired with 19:36 and inherited a position
    /// that had not been bought yet.
    #[test]
    fn nearest_snapshot_does_not_drift_into_the_future() {
        let snaps = production_series();
        let hit = nearest_snapshot(&snaps, secs("2026-08-14T19:34:15+00:00"), 120).unwrap();
        assert_eq!(hit.ts, "2026-08-14T19:34:15+00:00", "must match itself, not 19:36");

        let hit = nearest_snapshot(&snaps, secs("2026-08-14T19:35:15+00:00"), 120).unwrap();
        assert_eq!(hit.ts, "2026-08-14T19:35:15+00:00");
    }

    /// The same skew ran the other way on the exit: 19:41 (mid-trade cash) was
    /// pairing with 19:42 (post-exit, no positions) and dropping the position
    /// from the chart entirely.
    #[test]
    fn nearest_snapshot_does_not_drop_a_live_position_at_the_exit() {
        let snaps = production_series();
        let hit = nearest_snapshot(&snaps, secs("2026-08-14T19:41:15+00:00"), 120).unwrap();
        assert_eq!(hit.ts, "2026-08-14T19:41:15+00:00");
        assert_eq!(hit.total_value.as_deref(), Some("63.40"), "position must still be counted");
    }

    /// Reconstruct the plotted series the way the handler does for a
    /// single-asset deployment and check it against the recorded truth.
    #[test]
    fn plotted_series_matches_the_recorded_snapshots() {
        let snaps = production_series();
        for primary in &snaps {
            let t = secs(&primary.ts);
            let collateral: f64 = primary.collateral.parse().unwrap();
            // The primary asset contributes its own row; every other asset is
            // matched by nearest. With one asset the two must agree.
            let matched = nearest_snapshot(&snaps, t, 120).unwrap();
            let pos = matched.total_value.as_ref().unwrap().parse::<f64>().unwrap()
                - matched.collateral.parse::<f64>().unwrap();
            let plotted = collateral + pos.max(0.0);
            let truth: f64 = primary.total_value.as_ref().unwrap().parse().unwrap();
            assert!(
                (plotted - truth).abs() < 0.005,
                "at {} plotted {plotted:.2} but the snapshot recorded {truth:.2}",
                primary.ts
            );
        }
    }

    /// Beyond the window there is no match at all, rather than a far-away row.
    #[test]
    fn nearest_snapshot_respects_the_window() {
        let snaps = production_series();
        assert!(nearest_snapshot(&snaps, secs("2026-08-14T18:00:00+00:00"), 120).is_none());
        // 19:37 is 240s from 19:41 — outside a 120s window, inside a 300s one.
        assert!(nearest_snapshot(&snaps[2..3], secs("2026-08-14T19:41:15+00:00"), 120).is_none());
        assert!(nearest_snapshot(&snaps[2..3], secs("2026-08-14T19:41:15+00:00"), 300).is_some());
    }
}

#[cfg(test)]
mod pool_logging_tests {
    /// Every `log_pool_unavailable` call must pass an asset when one is in scope,
    /// or the severity check below it can never fire.
    ///
    /// The failure this guards against is silent: a call site that passes `None`
    /// while a `q.asset` sits right there still compiles, still logs, and still
    /// produces the ERROR wall for an unconfigured asset. Only the endpoints with
    /// genuinely no asset in scope are exempt, and they are named here so adding
    /// one is a deliberate act.
    #[test]
    fn pool_unavailable_call_sites_pass_their_asset() {
        let src = include_str!("server.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap_or(src);
        const EXEMPT: &[&str] = &["squadrons"];
        let offenders: Vec<String> = prod
            .lines()
            .enumerate()
            .filter(|(_, l)| l.contains("log_pool_unavailable(") && l.trim().ends_with("None);"))
            .filter(|(_, l)| !EXEMPT.iter().any(|e| l.contains(e)))
            .map(|(i, l)| format!("{}: {}", i + 1, l.trim()))
            .collect();
        assert!(
            offenders.is_empty(),
            "these call sites pass None but are not exempt, so an unconfigured asset \
             would log at ERROR:\n{}",
            offenders.join("\n"),
        );
    }

    /// A missing DB pool must not be logged at ERROR unconditionally.
    ///
    /// Before Setup completes the engine parks on purpose and has no pool, while
    /// the dashboard polls anyway. A fresh AMI logged 32 ERROR lines in its first
    /// minute for that expected state — a wall of red for a buyer who has done
    /// nothing wrong, right after the watchdog fix stopped the engine
    /// crash-looping in the same window.
    ///
    /// `log_pool_unavailable` picks the severity from
    /// `watchdog::is_parked_for_setup()`. This asserts against the source because
    /// a new endpoint copying the old `error!` line is the likely regression, and
    /// nothing at the call site hints that severity is conditional.
    #[test]
    fn pool_unavailable_goes_through_the_severity_aware_helper() {
        let src = include_str!("server.rs");
        let prod = src.split("#[cfg(test)]").next().unwrap_or(src);
        let offenders: Vec<String> = prod
            .lines()
            .enumerate()
            .filter(|(_, l)| {
                let l = l.trim();
                l.starts_with("error!(") && l.contains("Database pool not available")
            })
            .map(|(i, l)| format!("{}: {}", i + 1, l.trim()))
            .collect();

        // Exactly one is expected: the helper's own else-branch.
        assert_eq!(
            offenders.len(), 1,
            "endpoints must call log_pool_unavailable() rather than error! directly, \
             so a parked engine does not report expected idleness as failure: {offenders:#?}",
        );
    }
}

#[cfg(test)]
mod operator_exit_reason_tests {
    use super::{operator_exit_reason, OperatorExit};
    use rust_decimal_macros::dec;

    /// The three shipped strings, byte-exact, in the house style.
    #[test]
    fn the_ledger_reasons_name_the_operator_and_the_price() {
        assert_eq!(operator_exit_reason(OperatorExit::Full, dec!(0.64), dec!(32), dec!(32)),
                   "Operator exit: bid=$0.6400");
        assert_eq!(operator_exit_reason(OperatorExit::Partial, dec!(0.64), dec!(13.53), dec!(32)),
                   "Operator exit (partial fill): bid=$0.6400, sold 13.53/32.00");
        assert_eq!(operator_exit_reason(OperatorExit::Simulated, dec!(0.64), dec!(32), dec!(32)),
                   "Operator exit (simulated): bid=$0.6400");
    }

    /// The live trap: two matchers key on reason text. The patrol's stop-loss
    /// streak matcher is a bare lowercase `contains("sl")`, and TrendReversal's
    /// revenge-trade guard matches `%SL:%` / `%Catastrophic%`. An operator
    /// closing a position by hand is neither a stop nor a toxic exit, and must
    /// never be counted as one — so no variant may contain any of these.
    #[test]
    fn operator_exit_reasons_never_read_as_a_stop_loss() {
        for kind in [OperatorExit::Full, OperatorExit::Partial, OperatorExit::Simulated] {
            let r = operator_exit_reason(kind, dec!(0.64), dec!(13.53), dec!(32));
            let lc = r.to_lowercase();
            for needle in ["sl", "stop", "toxic", "skewcollapse", "expir"] {
                assert!(!lc.contains(needle), "{r:?} contains {needle:?} — the patrol would count it as a stop");
            }
            assert!(!r.contains("SL:") && !r.contains("Catastrophic"),
                    "{r:?} would match recent_stop_loss_exists");
            assert!(!r.contains("RTB") && !r.contains("Return to Base"), "{r:?} still carries the jargon");
        }
    }
}

#[cfg(test)]
mod venue_income_summary_tests {
    use super::*;

    fn row(kind: &str, amount: &str, at: &str) -> db::VenueIncomeRow {
        db::VenueIncomeRow { kind: kind.into(), amount: amount.into(), credited_at: at.into(), tx_hash: "0x".into() }
    }

    /// Totals are exact decimal sums; the session figure counts only credits at
    /// or after the session's start.
    #[test]
    fn sums_total_session_and_kind() {
        let rows = [
            row("MAKER_REBATE", "1.2592", "2026-09-03T00:45:06+00:00"),
            row("TAKER_REBATE", "10", "2026-07-09T21:43:32+00:00"),
            row("MAKER_REBATE", "1.6335", "2026-04-27T01:00:28+00:00"),
        ];
        let (total, session, by_kind) = summarize_venue_income(&rows, "2026-09-01T00:00:00+00:00");
        assert_eq!(total.to_string(), "12.8927");
        assert_eq!(session.to_string(), "1.2592");
        assert_eq!(by_kind["MAKER_REBATE"].to_string(), "2.8927");
        assert_eq!(by_kind["TAKER_REBATE"].to_string(), "10");
    }
}
