// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS Control Tower — operator dashboard for the DRADIS trading engine.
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

import type { PaperTradeRow, DynamicConfig, ConfigFieldSchema, PnlSnapshotRow, PnlSpan, TradeRow, TradeStats, OpenPositionRow, LlmRecommendationRow, LlmActionRow, ViperDef, StatusResponse, PortfolioValue, CollateralPoolsResponse, VenueIncome, PositionQuote, SquadronSummary, TelemetrySnapshot, TelemetrySample, TradelogPage } from './types';

// In development, NEXT_PUBLIC_API_URL=http://localhost:9000 (set in .env.local)
// hits the DRADIS API directly.
//
// In Docker, NEXT_PUBLIC_API_URL is NOT set → BASE = '' → fetch('/api/config')
// → browser calls same-origin /api/* → Next.js rewrite proxy forwards to
//   DRADIS_API_URL (http://dradis-btc:9000) inside the Docker network.
const BASE = process.env.NEXT_PUBLIC_API_URL ?? '';

// API key for authenticated requests (server-side only)
const API_KEY = process.env.DRADIS_API_KEY;

// ── Helpers ───────────────────────────────────────────────────────────────────

/** Append ?asset=<a> to a URL if `asset` is non-empty. */
function withAsset(url: string, asset?: string): string {
  if (!asset) return url;
  const sep = url.includes('?') ? '&' : '?';
  return `${url}${sep}asset=${encodeURIComponent(asset.toLowerCase())}`;
}

/** Build headers with optional API key (when server-side). */
function buildHeaders(): HeadersInit {
  const headers: HeadersInit = {};
  if (API_KEY) {
    headers['X-API-Key'] = API_KEY;
  }
  return headers;
}

// ── Fetchers (used as SWR keys + fetch functions) ────────────────────────────

export async function getAssets(): Promise<string[]> {
  const res = await fetch(`${BASE}/api/assets`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/assets → ${res.status}`);
  return res.json();
}

export async function getTelemetryAssets(): Promise<string[]> {
  const res = await fetch(`${BASE}/api/telemetry/assets`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/telemetry/assets → ${res.status}`);
  return res.json();
}

export async function getConfig(): Promise<DynamicConfig> {
  const res = await fetch(`${BASE}/api/config`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/config → ${res.status}`);
  return res.json();
}

/** Editable-config field schema — drives the dynamic Advanced modal. */
/** GET /api/autoscale [E91]. */
export async function getAutoscale(): Promise<import('./types').AutoscaleStatus> {
  const res = await fetch(`${BASE}/api/autoscale`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/autoscale → ${res.status}`);
  return res.json();
}

export async function getConfigSchema(): Promise<ConfigFieldSchema[]> {
  const res = await fetch(`${BASE}/api/config/schema`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/config/schema → ${res.status}`);
  return res.json();
}

export async function patchConfig(patch: Partial<DynamicConfig>): Promise<DynamicConfig> {
  const res = await fetch(`${BASE}/api/config`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(patch),
    cache: 'no-store',
  });
  if (!res.ok) throw new Error(`PATCH /api/config → ${res.status}: ${await res.text()}`);
  return res.json();
}

/** `limit` points spread across the last `hours` hours (default a day; the server caps at a year). */
export async function getPnlHistory(limit = 200, asset?: string, hours = 24): Promise<PnlSnapshotRow[]> {
  const url = withAsset(`${BASE}/api/pnl/history?limit=${limit}&hours=${Math.max(1, Math.round(hours))}`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/pnl/history → ${res.status}`);
  return res.json();
}

/** Oldest P&L snapshot on the instance, for the chart's range control. */
export async function getPnlSpan(): Promise<PnlSpan> {
  const res = await fetch(`${BASE}/api/pnl/span`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/pnl/span → ${res.status}`);
  return res.json();
}

/** A shard's script paper trades, newest first. Its own route: never part of
 *  `/api/trades`, which feeds the money totals. [B126] `limit` is a window per
 *  script, so a quiet script is not pushed out by the busy ones; `script`
 *  narrows the answer to one script. */
export async function getPaperTrades(limit = 200, asset?: string, script?: string): Promise<PaperTradeRow[]> {
  const q = script ? `&script=${encodeURIComponent(script)}` : '';
  const url = withAsset(`${BASE}/api/vipers/paper-trades?limit=${limit}${q}`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/vipers/paper-trades → ${res.status}`);
  return res.json();
}

/** One page of the Trade Log's window: real trades and paper rows newest
 *  first, with the window's totals. `hours` absent means everything recorded;
 *  `before` is the previous page's `next_before`. [E112] */
export async function getTradelogPage(opts: {
  hours?: number | null; asset?: string; strategies?: string[]; side?: string; paper?: boolean; limit?: number; before?: string | null;
}): Promise<TradelogPage> {
  const q = new URLSearchParams();
  if (opts.hours != null) q.set('hours', String(Math.max(1, Math.round(opts.hours))));
  if (opts.strategies && opts.strategies.length > 0) q.set('strategy', opts.strategies.join(','));
  if (opts.side) q.set('side', opts.side);
  if (opts.paper === false) q.set('paper', 'false');
  if (opts.limit) q.set('limit', String(opts.limit));
  if (opts.before) q.set('before', opts.before);
  const url = withAsset(`${BASE}/api/tradelog?${q.toString()}`, opts.asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/tradelog → ${res.status}`);
  return res.json();
}

export async function getTrades(limit = 60, asset?: string): Promise<TradeRow[]> {
  const url = withAsset(`${BASE}/api/trades?limit=${limit}`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/trades → ${res.status}`);
  return res.json();
}

/**
 * Lifetime trade aggregates for a shard, computed server-side in SQL.
 *
 * Use this for any "total" the UI displays. `getTrades` is a bounded recent
 * window for the list view; reducing over it truncates the totals silently.
 */
export async function getTradeStats(
  asset?: string,
  hours?: number,
  filter?: { strategy?: string; side?: string },
): Promise<TradeStats> {
  // [E88] `hours` narrows the aggregates to the trades booked in that many
  // trailing hours (the portfolio chart's window); omitted, lifetime.
  // [E105] `filter` narrows them to one strategy (the ledger's exact string)
  // and/or one side, for the Trade Log's filtered lifetime figure.
  const params = new URLSearchParams();
  if (hours) params.set('hours', String(Math.trunc(hours)));
  if (filter?.strategy) params.set('strategy', filter.strategy);
  if (filter?.side) params.set('side', filter.side);
  const qs = params.toString();
  const url = withAsset(qs ? `${BASE}/api/trades/stats?${qs}` : `${BASE}/api/trades/stats`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/trades/stats → ${res.status}`);
  return res.json();
}

/** Recent engine log lines (oldest first) from the in-memory ring buffer. */
export async function getLogs(tail = 500): Promise<{ count: number; lines: string[] }> {
  const res = await fetch(`${BASE}/api/logs?tail=${tail}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/logs → ${res.status}`);
  return res.json();
}

export interface LatencySnapshot {
  venue: string;
  ok: boolean;
  probed: boolean;
  last_ms: number | null;
  p50_ms: number | null;
  samples: number;
}

/** Rolling engine→venue round-trip latency (footer meter). */
export async function getLatency(): Promise<LatencySnapshot> {
  const res = await fetch(`${BASE}/api/latency`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/latency → ${res.status}`);
  return res.json();
}

/** [E111] The machine the engine runs on, sampled server-side from the kernel's counters. */
export interface LoadSnapshot {
  probed: boolean;
  cores: number;
  /** CPU in use across all cores together, percent (100 = every core busy). */
  machine_cpu_pct: number | null;
  /** The engine's own share, same scale. */
  engine_cpu_pct: number | null;
  load_1m: number | null;
  engine_rss_mb: number | null;
  mem_total_mb: number | null;
  mem_available_mb: number | null;
  interval_secs: number;
}

/** Machine load (footer meter). */
export async function getLoad(): Promise<LoadSnapshot> {
  const res = await fetch(`${BASE}/api/load`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/load → ${res.status}`);
  return res.json();
}

export interface ViperStatusRow {
  asset: string;
  strategy: string;
  last_eval_at: string;
  last_eval_secs_ago: number;
  /** `idle`: the squadron ticked but holds no market to evaluate against.
   *  Liveness is real (the row stays fresh); it is the waiting state, not a
   *  fault. See `EvalOutcome::Idle` in the engine. */
  last_outcome: 'signal' | 'no_signal' | 'error' | 'timeout' | 'idle';
  last_reason: string | null;
  last_reason_secs_ago: number | null;
  last_signal_at: string | null;
  last_signal_secs_ago: number | null;
  /** A standing context line the viper keeps current beside the reason of the
   *  moment. GBoost reports which model is serving, where it came from, and
   *  what its in-engine training pipeline is doing (backfill progress, training,
   *  the last cycle's decision). Null for vipers that keep none. */
  detail: string | null;
  /** [B107] The last buy the viper decided on that a later engine check
   *  refused (exposure cap, collateral, order sanity), pinned whatever its
   *  rank in the ledger. Absent on engines before 1.8.2. */
  last_buy_refused?: string | null;
  last_buy_refused_secs_ago?: number | null;
  /** Refusal ledger: how many ticks each named gate vetoed this viper since
   *  startup, most frequent first (top 5). `reason` has live numbers folded
   *  to `#`; `last_detail` is the latest verbatim line. This is the same
   *  ledger the LLM Advisor is shown, so what it reasons from is on screen. */
  refusals: ViperRefusalTally[];
  /** [E130] A script viper's reads beyond its own market on its last
   *  evaluation. Absent for vipers that read none, and on older engines. */
  reads?: ScriptReads;
}

/** [E130] What a script saw in `ctx.peers` and `ctx.watch`. */
export interface ScriptReads {
  peers?: {
    squadrons: {
      squadron_id: string;
      asset: string | null;
      age_ms: number | null;
      roles: {
        role: 'hourly' | 'window' | 'ultra';
        market_name: string | null;
        secs_to_close: number | null;
        book_age_ms: number | null;
        yes_bid: number | null;
        yes_ask: number | null;
      }[];
    }[];
    total: number;
  };
  watch?: {
    name: string;
    kind: string;
    /** "ready", or why `ctx.watch.<name>` is (). */
    status: string;
    close_secs?: number | null;
    listed?: number | null;
    streamed?: number;
    quoted?: number;
    oldest_book_ms?: number | null;
    low_strike?: number | null;
    high_strike?: number | null;
    fit?: { center: number | null; sigma: number | null; n: number | null; max_resid_z: number | null } | null;
  }[];
}

export interface ViperRefusalTally {
  reason: string;
  count: number;
  count_since_report: number;
  last_detail: string;
}

/** Per-viper "why aren't we trading?" registry. Omit `asset` for all squadrons. */
export async function getVipersStatus(asset?: string): Promise<ViperStatusRow[]> {
  const url = withAsset(`${BASE}/api/vipers/status`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/vipers/status → ${res.status}`);
  return res.json();
}

/**
 * Download the full tradelog as one CSV. Multi-asset deployments keep one
 * DB per asset, so fetch each asset's export and merge them client-side
 * with a leading `asset` column (prepending to each line is quote-safe).
 */
/** [E125] `simulated` adds the script vipers' closed paper rows (the engine
 *  labels every row in its `simulated` column: empty, `ghost` or `paper`;
 *  [E130] a paper basket leg names its basket and leg in the last column). */
export async function downloadTradelogCsv(assets: string[], simulated = false): Promise<void> {
  const list = assets.length > 0 ? assets : ['btc'];
  const merged: string[] = [];
  for (const asset of list) {
    const base = withAsset(`${BASE}/api/trades/export`, asset);
    const url = simulated ? `${base}${base.includes('?') ? '&' : '?'}simulated=1` : base;
    const res = await fetch(url, { cache: 'no-store' });
    if (!res.ok) throw new Error(`GET /api/trades/export (${asset}) → ${res.status}`);
    const lines = (await res.text()).split('\n').filter(l => l.length > 0);
    if (merged.length === 0 && lines.length > 0) merged.push(`asset,${lines[0]}`);
    for (const line of lines.slice(1)) merged.push(`${asset},${line}`);
  }
  const blob = new Blob([merged.join('\n') + '\n'], { type: 'text/csv;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `dradis-tradelog-${new Date().toISOString().slice(0, 10)}${simulated ? '-with-simulated' : ''}.csv`;
  a.click();
  URL.revokeObjectURL(url);
}

export async function getOpenPositions(asset?: string): Promise<OpenPositionRow[]> {
  const url = withAsset(`${BASE}/api/positions`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/positions → ${res.status}`);
  return res.json();
}

export async function getPendingPositions(asset?: string): Promise<OpenPositionRow[]> {
  const url = withAsset(`${BASE}/api/positions/pending`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/positions/pending → ${res.status}`);
  return res.json();
}

export async function getConfirmedPositions(asset?: string): Promise<OpenPositionRow[]> {
  const url = withAsset(`${BASE}/api/positions/confirmed`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/positions/confirmed → ${res.status}`);
  return res.json();
}

export async function getHealth(): Promise<string> {
  const res = await fetch(`${BASE}/api/health`, { cache: 'no-store' });
  return res.ok ? 'ok' : 'error';
}

export async function getStatus(): Promise<StatusResponse> {
  const res = await fetch(`${BASE}/api/status`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/status → ${res.status}`);
  return res.json();
}

/** Live Raptor signal snapshot (oracle/velocity/drift/funding) keyed by asset. */
export async function getTelemetry(): Promise<TelemetrySnapshot> {
  const res = await fetch(`${BASE}/api/telemetry`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/telemetry → ${res.status}`);
  return res.json();
}

/** Durable Raptor signal history from the server ring buffer (oldest→newest). */
export async function getTelemetryHistory(asset: string, limit = 1800): Promise<TelemetrySample[]> {
  const url = withAsset(`${BASE}/api/telemetry/history?limit=${limit}`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/telemetry/history → ${res.status}`);
  return res.json();
}

export async function getLlmRecommendations(limit = 10, asset?: string): Promise<LlmRecommendationRow[]> {
  const url = withAsset(`${BASE}/api/llm/recommendations?limit=${limit}`, asset);
  const res = await fetch(url, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/llm/recommendations → ${res.status}`);
  return res.json();
}

/** AI action audit trail, newest first (proposed/applied/rejected/…). */
export async function getLlmActions(limit = 100): Promise<LlmActionRow[]> {
  const res = await fetch(`${BASE}/api/llm/actions?limit=${limit}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/llm/actions → ${res.status}`);
  return res.json();
}

/** Approve a proposed AI config change — revalidated server-side, then applied. */
export async function approveLlmAction(id: number): Promise<LlmActionRow> {
  const res = await fetch(`${BASE}/api/llm/actions/${id}/approve`, { method: 'POST', cache: 'no-store' });
  if (!res.ok) throw new Error(`POST /api/llm/actions/${id}/approve → ${res.status}: ${await res.text()}`);
  return res.json();
}

/** Reject a proposed AI config change. */
export async function rejectLlmAction(id: number): Promise<LlmActionRow> {
  const res = await fetch(`${BASE}/api/llm/actions/${id}/reject`, { method: 'POST', cache: 'no-store' });
  if (!res.ok) throw new Error(`POST /api/llm/actions/${id}/reject → ${res.status}: ${await res.text()}`);
  return res.json();
}

/**
 * Live bid/ask/mid for open positions, straight from the venue.
 *
 * The position rows carry a mark price refreshed by a 300s sweep; this is the
 * number to show when the operator is deciding whether to sell right now. Bid,
 * not mid: a manual exit executes against the bid.
 */
// `fresh` bypasses the server's quote cache. The automatic poll leaves it off so
// a dashboard left open all day does not hammer the venue; the Trade Log's manual
// refresh sets it, because someone about to close a position by hand needs the
// book as of now rather than as of up to `position_quote_ttl_secs` ago.
export async function getPositionQuotes(asset: string, fresh = false): Promise<PositionQuote[]> {
  const q = `asset=${encodeURIComponent(asset)}${fresh ? '&fresh=1' : ''}`;
  const res = await fetch(`${BASE}/api/positions/quotes?${q}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/positions/quotes → ${res.status}`);
  return res.json();
}

/** Venue rebates and rewards paid outside any trade ([E57]). */
export async function getVenueIncome(): Promise<VenueIncome> {
  const res = await fetch(`${BASE}/api/venue-income`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/venue-income → ${res.status}`);
  return res.json();
}

export async function getPortfolioValue(): Promise<PortfolioValue> {
  const res = await fetch(`${BASE}/api/portfolio`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/portfolio → ${res.status}`);
  return res.json();
}

export async function getCollateralPools(): Promise<CollateralPoolsResponse> {
  const res = await fetch(`${BASE}/api/venue/collateral-pools`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/venue/collateral-pools → ${res.status}`);
  return res.json();
}

export async function getSquadrons(): Promise<SquadronSummary[]> {
  const res = await fetch(`${BASE}/api/squadrons`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/squadrons → ${res.status}`);
  return res.json();
}

export async function getSquadronConfig(squadronId: string): Promise<DynamicConfig> {
  const res = await fetch(`${BASE}/api/squadrons/${encodeURIComponent(squadronId)}/config`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/squadrons/${squadronId}/config → ${res.status}`);
  return res.json();
}

export async function patchSquadronConfig(squadronId: string, patch: Partial<DynamicConfig>): Promise<DynamicConfig> {
  const res = await fetch(`${BASE}/api/squadrons/${encodeURIComponent(squadronId)}/config`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(patch),
    cache: 'no-store',
  });
  if (!res.ok) throw new Error(`PATCH /api/squadrons/${squadronId}/config → ${res.status}: ${await res.text()}`);
  return res.json();
}

// ── Viper metadata ────────────────────────────────────────────────────────────
//
// Presentation-only metadata for each viper card. The editable parameter list is
// NOT defined here anymore — ViperCard derives its Basic params (and the Advanced
// modal its extra params) from the Rust schema registry served at
// GET /api/config/schema. This list only supplies accent color, blurb and the
// /api/status strategy key, none of which the schema models.

// ── Deployment API ────────────────────────────────────────────────────────────

import type { DeploymentRegionInfo, AvailableMarketsResponse, MarketType, DeploySquadronRequest, DeploySquadronResponse, RaptorKind, ViperKindInfo, LiveMarketsResponse, MarketDetail, MarketBook, MarketPrints, MarketHistory, Published } from './types';

/** Get deployment region and available market types. */
export async function getDeploymentRegion(): Promise<DeploymentRegionInfo> {
  const res = await fetch(`${BASE}/api/deployment/region`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/deployment/region → ${res.status}`);
  return res.json();
}

/** Get available markets for deployment, filtered by type. */
export async function getAvailableMarkets(
  marketType: MarketType,
  options?: { expiryWindow?: string; minLiquidity?: number }
): Promise<AvailableMarketsResponse> {
  const params = new URLSearchParams({ market_type: marketType });
  if (options?.expiryWindow) params.set('expiry_window', options.expiryWindow);
  if (options?.minLiquidity) params.set('min_liquidity', String(options.minLiquidity));
  
  const res = await fetch(`${BASE}/api/markets/available?${params}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/available → ${res.status}`);
  return res.json();
}

// ── Markets page ──────────────────────────────────────────────────────────────

/** Live markets of one class on this instance's venue, with the squadron flying each. */
export async function getLiveMarkets(
  marketType: MarketType,
  options?: { expiryWindow?: string; minLiquidity?: number },
): Promise<LiveMarketsResponse> {
  const params = new URLSearchParams({ market_type: marketType });
  if (options?.expiryWindow) params.set('expiry_window', options.expiryWindow);
  if (options?.minLiquidity) params.set('min_liquidity', String(options.minLiquidity));
  const res = await fetch(`${BASE}/api/markets/live?${params}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/live → ${res.status}`);
  return res.json();
}

/** One market: facts, quotes, what DRADIS did on it, and the engine's view. */
export async function getMarketDetail(marketId: string): Promise<MarketDetail> {
  const res = await fetch(`${BASE}/api/markets/${encodeURIComponent(marketId)}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/{id} → ${res.status}`);
  return res.json();
}

export async function getMarketBook(marketId: string): Promise<Published<MarketBook>> {
  const res = await fetch(`${BASE}/api/markets/${encodeURIComponent(marketId)}/book`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/{id}/book → ${res.status}`);
  return res.json();
}

export async function getMarketPrints(marketId: string, limit = 50): Promise<Published<MarketPrints>> {
  const res = await fetch(`${BASE}/api/markets/${encodeURIComponent(marketId)}/prints?limit=${limit}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/{id}/prints → ${res.status}`);
  return res.json();
}

export async function getMarketHistory(marketId: string, hours = 2): Promise<Published<MarketHistory>> {
  const res = await fetch(`${BASE}/api/markets/${encodeURIComponent(marketId)}/history?hours=${hours}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/markets/{id}/history → ${res.status}`);
  return res.json();
}

/** Get raptors available for a market class. */
export async function getRaptorsForClass(marketClass: MarketType): Promise<RaptorKind[]> {
  const res = await fetch(`${BASE}/api/taxonomy/raptors?market_class=${marketClass}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/taxonomy/raptors → ${res.status}`);
  return res.json();
}

/** Get vipers available for a market class. */
export async function getVipersForClass(marketClass: MarketType): Promise<ViperKindInfo[]> {
  const res = await fetch(`${BASE}/api/taxonomy/vipers?market_class=${marketClass}`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/taxonomy/vipers → ${res.status}`);
  return res.json();
}

/** Deploy a new squadron. */
export async function deploySquadron(request: DeploySquadronRequest): Promise<DeploySquadronResponse> {
  const res = await fetch(`${BASE}/api/squadrons/deploy`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(request),
    cache: 'no-store',
  });
  if (!res.ok) {
    const errorText = await res.text();
    return { success: false, error: errorText };
  }
  return res.json();
}

import type { DeploymentStatus, StandDownResult } from './types';
import type {
  HelmIntent, HelmIntentDetail, HelmIntentContent, HelmSummary, CreateHelmIntentRequest,
} from './types';

// ── Helm: the operator's own position ───────────────────────────────────────

/**
 * A refusal from the Helm API, with every failing rule when the server named
 * them (`violations`) and how long to wait when the critique is still pending
 * (`retryAfterSecs`). The form shows the list, not the first line.
 */
export class HelmApiError extends Error {
  status: number;
  violations: string[];
  retryAfterSecs?: number;
  constructor(status: number, message: string, violations: string[] = [], retryAfterSecs?: number) {
    super(message);
    this.status = status;
    this.violations = violations;
    this.retryAfterSecs = retryAfterSecs;
  }
}

async function helmRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
    cache: 'no-store',
  });
  if (!res.ok) {
    let message = `${init?.method ?? 'GET'} ${path} → ${res.status}`;
    let violations: string[] = [];
    let retryAfterSecs: number | undefined;
    try {
      const body = await res.json() as { error?: string; violations?: string[]; retry_after_secs?: number };
      if (body.error) message = body.error;
      if (Array.isArray(body.violations)) violations = body.violations;
      if (typeof body.retry_after_secs === 'number') retryAfterSecs = body.retry_after_secs;
    } catch {
      // A non-JSON body keeps the status line as the message.
    }
    throw new HelmApiError(res.status, message, violations, retryAfterSecs);
  }
  return res.json() as Promise<T>;
}

export async function createHelmIntent(req: CreateHelmIntentRequest): Promise<HelmIntent> {
  return helmRequest<HelmIntent>('/api/helm/intents', { method: 'POST', body: JSON.stringify(req) });
}

export async function getHelmIntent(id: number): Promise<HelmIntentDetail> {
  return helmRequest<HelmIntentDetail>(`/api/helm/intents/${id}`);
}

export async function listHelmIntents(squadronId?: string, includeTerminal = false): Promise<HelmIntent[]> {
  const params = new URLSearchParams();
  if (squadronId) params.set('squadron_id', squadronId);
  if (includeTerminal) params.set('include_terminal', 'true');
  const q = params.toString();
  return helmRequest<HelmIntent[]>(`/api/helm/intents${q ? `?${q}` : ''}`);
}

/** The operator confirms having read the critique (or its unavailability). */
export async function acknowledgeHelmIntent(id: number): Promise<HelmIntentDetail> {
  return helmRequest<HelmIntentDetail>(`/api/helm/intents/${id}/acknowledge`, {
    method: 'POST', body: JSON.stringify({ read_critique: true }),
  });
}

export async function cancelHelmIntent(id: number, reason?: string): Promise<HelmIntentDetail> {
  return helmRequest<HelmIntentDetail>(`/api/helm/intents/${id}/cancel`, {
    method: 'POST', body: JSON.stringify({ reason: reason ?? null }),
  });
}

export async function reviseHelmIntent(id: number, reason: string, content: HelmIntentContent): Promise<HelmIntentDetail> {
  return helmRequest<HelmIntentDetail>(`/api/helm/intents/${id}/revise`, {
    method: 'POST', body: JSON.stringify({ reason, ...content }),
  });
}

export async function scoreHelmCritique(id: number, outcome: 'named_it' | 'missed_it' | 'no_critique'): Promise<HelmIntentDetail> {
  return helmRequest<HelmIntentDetail>(`/api/helm/intents/${id}/critique-outcome`, {
    method: 'POST', body: JSON.stringify({ outcome }),
  });
}

export async function getHelmSummary(): Promise<HelmSummary> {
  return helmRequest<HelmSummary>('/api/helm/summary');
}

/// Stop one squadron without stopping the engine.
///
/// The deploy endpoint's one-per-class error has always told operators to
/// "stand it down before deploying another", but nothing exposed the CAG's
/// stand-down until this route existed. If the squadron belongs to a class
/// DRADIS auto-deploys, the backend also switches that off — otherwise the
/// seeder would start a replacement within seconds.
export async function standDownSquadron(squadronId: string): Promise<StandDownResult> {
  const res = await fetch(`${BASE}/api/squadrons/${encodeURIComponent(squadronId)}/stand-down`, {
    method: 'POST',
    cache: 'no-store',
  });
  if (!res.ok) throw new Error(await res.text() || `stand-down → ${res.status}`);
  return res.json();
}

/// Acknowledge a failed deployment so it stops being listed.
///
/// The row is marked terminal, not deleted — the failure and its reason stay in
/// the queue for anyone looking later.
export async function dismissDeployment(deploymentId: string): Promise<void> {
  const res = await fetch(`${BASE}/api/deployments/${encodeURIComponent(deploymentId)}/dismiss`, {
    method: 'POST', cache: 'no-store',
  });
  if (!res.ok) throw new Error(await res.text() || `dismiss → ${res.status}`);
}

/// Put a failed deployment back in the queue for the engine to collect again.
export async function retryDeployment(deploymentId: string): Promise<void> {
  const res = await fetch(`${BASE}/api/deployments/${encodeURIComponent(deploymentId)}/retry`, {
    method: 'POST', cache: 'no-store',
  });
  if (!res.ok) throw new Error(await res.text() || `retry → ${res.status}`);
}

/** Get all deployment requests with their status. */
export async function getDeployments(): Promise<DeploymentStatus[]> {
  const res = await fetch(`${BASE}/api/deployments`, { cache: 'no-store' });
  if (!res.ok) throw new Error(`GET /api/deployments → ${res.status}`);
  return res.json();
}

// ── Viper metadata ────────────────────────────────────────────────────────────

export const VIPER_DEFS: ViperDef[] = [
  {
    name: 'Arbitrage',
    enableKey: 'enable_arbitrage',
    accentColor: 'teal',
    statusKey: 'arbitrage',
    strategyName: 'ArbitrageStrategy',
    description: 'Hedged maker bids on YES+NO — captures mispriced spread at 0% fee',
  },
  {
    name: 'Time Decay',
    enableKey: 'enable_time_decay',
    accentColor: 'indigo',
    statusKey: 'time_decay',
    strategyName: 'TimeDecayStrategy',
    description: 'Targets gamma as hourly markets approach expiry',
  },
  {
    name: 'Momentum',
    enableKey: 'enable_momentum',
    accentColor: 'blue',
    statusKey: 'momentum',
    strategyName: 'MomentumStrategy',
    description: 'Rides Binance oracle velocity bursts',
  },
  {
    name: 'Maker',
    enableKey: 'enable_maker',
    accentColor: 'emerald',
    statusKey: 'maker',
    strategyName: 'MakerStrategy',
    description: 'Two-sided resting bids — captures spread + rebates',
  },
  {
    name: 'Basis',
    enableKey: 'enable_basis',
    accentColor: 'orange',
    statusKey: 'basis',
    strategyName: 'BasisStrategy',
    description: 'Fades retail-skewed YES/NO implied probabilities',
  },
  {
    name: 'GBoost',
    enableKey: 'enable_gboost',
    accentColor: 'purple',
    statusKey: 'gboost',
    strategyName: 'GboostStrategy',
    description: 'Calibrated gradient-boosted model on BTC hourly markets, trained and validated in the engine',
  },
  {
    name: 'TrendReversal',
    enableKey: 'enable_trendcapture',
    accentColor: 'rose',
    statusKey: 'trendcapture',
    strategyName: 'TrendReversalStrategy',
    description: 'Fades priced-in multi-minute oracle drift on Window/Daily markets (mean-reversion)',
  },
  {
    name: 'Convergence',
    enableKey: 'enable_convergence',
    accentColor: 'cyan',
    statusKey: 'convergence',
    strategyName: 'ConvergenceStrategy',
    description: 'Macro-conviction directional (BTC-only): enters on aligned Institutional Pulse + CVD/OI during US hours',
  },
  {
    name: 'FairValue',
    enableKey: 'enable_fairvalue',
    accentColor: 'amber',
    statusKey: 'fairvalue',
    strategyName: 'FairValueStrategy',
    description: 'Analytic binary pricing Φ(ln(S/K)/σ√T) — buys sides trading at a discount to model fair value; snipes settlements',
  },
  {
    name: 'Bookline',
    enableKey: 'bookline_enabled',
    accentColor: 'violet',
    statusKey: 'bookline',
    strategyName: 'BooklineStrategy',
    description: 'Sports moneylines, maker-first: rests a bid under the bookmaker consensus and holds to fee-free settlement. Simulated lane — it keeps its own books and places no venue order',
  },
  {
    name: 'Anchor',
    enableKey: 'anchor_enabled',
    accentColor: 'sky',
    statusKey: 'anchor',
    strategyName: 'AnchorStrategy',
    description: 'Hourly crypto, market-anchored gamma: takes the index level from the market\'s own price and the move from the oracle feed, buys the cheap side as a taker when the anchored fair clears the ask, holds to settlement with no exit order. Simulated in ghost mode, real orders otherwise; every fill\'s model reading also goes to its own ledger',
  },
  {
    name: 'Closing Sniper',
    enableKey: 'sniper_enabled',
    accentColor: 'orange',
    statusKey: 'sniper',
    strategyName: 'SniperStrategy',
    description: '15-minute crypto: in the last few minutes, buys the side the market already prices near certain once its bid has held high, and holds it to settlement (Sell On Strike Cross, off by default, can sell earlier). Small wins, rare whole-stake losses; prices are close to fair, so watch it rather than expect an edge. Needs Ultra-short Market on; simulated in ghost mode, real orders otherwise',
  },
  {
    name: 'Helm',
    enableKey: 'helm_enabled',
    instanceSwitch: 'Helm',
    accentColor: 'teal',
    statusKey: 'helm',
    strategyName: 'HelmStrategy',
    description: 'The operator\'s own position: an acknowledged intent is entered and its stated exit posture (stop, take-profit, time limit, hold-to-settlement, catastrophic floor) is enforced by the engine. Real orders are gated separately by Live Orders',
  },
];

/**
 * The text to show when a request the operator made was refused. A failed save
 * must say so where it happened; a field that silently snaps back reads as a
 * control that does nothing ([B43]).
 */
export function refusalText(err: unknown): string {
  const msg = err instanceof Error ? err.message : String(err);
  return `not saved: ${msg}`;
}

// ── [E86] Build a Viper ─────────────────────────────────────────────────────

/** The engine's problems for a failed script call, or the HTTP error. */
async function scriptError(res: Response, what: string): Promise<Error> {
  const text = await res.text();
  try {
    const j = JSON.parse(text);
    if (Array.isArray(j?.problems)) {
      const e = new Error(j.problems.join('\n'));
      (e as Error & { problems?: string[] }).problems = j.problems;
      return e;
    }
  } catch { /* not JSON */ }
  return new Error(`${what} → ${res.status}: ${text}`);
}

export async function listScripts(): Promise<import('./types').ScriptList> {
  const res = await fetch(`${BASE}/api/vipers/scripts`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/vipers/scripts');
  return res.json();
}

export async function getScript(name: string): Promise<import('./types').ScriptDetail> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(name)}?limit=100`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/vipers/scripts/${name}`);
  return res.json();
}

export async function getScriptTemplates(): Promise<import('./types').ScriptTemplate[]> {
  const res = await fetch(`${BASE}/api/vipers/scripts/templates`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/vipers/scripts/templates');
  return res.json();
}

/** `problems` is empty when the manifest and script are both good. */
export async function validateScript(manifest: import('./types').ScriptManifest, source: string): Promise<string[]> {
  const res = await fetch(`${BASE}/api/vipers/scripts/validate`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ manifest, source }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/vipers/scripts/validate');
  const j = await res.json();
  return j.problems ?? [];
}

/** `create`: the page is making a new viper, so a taken name is refused rather
 *  than that viper's code replaced. */
export async function saveScript(manifest: import('./types').ScriptManifest, source: string, create = false): Promise<{ version: string; note: string }> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(manifest.name)}${create ? '?create=true' : ''}`, {
    method: 'PUT', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ manifest, source }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, `PUT /api/vipers/scripts/${manifest.name}`);
  return res.json();
}

export async function deleteScript(name: string): Promise<void> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(name)}`, { method: 'DELETE', cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `DELETE /api/vipers/scripts/${name}`);
}

/** `manifest`: the draft's, so an unsaved viper's test run reads its own parameters. */
export async function dryRunScript(name: string, squadron: string, source?: string, manifest?: import('./types').ScriptManifest): Promise<import('./types').ScriptDryRun> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(name)}/dry-run`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ squadron, source, manifest }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, `POST /api/vipers/scripts/${name}/dry-run`);
  return res.json();
}

/** [E96] A saved viper as a bundle, to download. */
export async function exportScript(name: string): Promise<import('./types').ViperBundle> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(name)}/export`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/vipers/scripts/${name}/export`);
  return res.json();
}

/** [E96] What importing this bundle under `name` would do. Changes nothing. */
export async function checkImport(bundle: import('./types').ViperBundle, name?: string): Promise<import('./types').ImportCheck> {
  const res = await fetch(`${BASE}/api/vipers/import/check`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, cache: 'no-store',
    body: JSON.stringify({ bundle, name }),
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/vipers/import/check');
  return res.json();
}

/** [E96] Import a bundle. A new viper arrives off and on paper. */
export async function importBundle(bundle: import('./types').ViperBundle, name: string, replace: boolean): Promise<{ name: string; version: string; note: string }> {
  const res = await fetch(`${BASE}/api/vipers/import`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, cache: 'no-store',
    body: JSON.stringify({ bundle, name, replace }),
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/vipers/import');
  return res.json();
}

/** [E96] The community registry's index. The engine fetches it from its
 *  compiled-in registry and checks the signature; only on this call. */
export async function fetchRegistry(): Promise<import('./types').RegistryListing> {
  const res = await fetch(`${BASE}/api/vipers/registry`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/vipers/registry');
  return res.json();
}

/** [E97] Imported vipers with a newer or withdrawn version, from the last
 *  registry index the engine read. Reads no network on the engine's side. */
export async function fetchCommunityUpdates(): Promise<import('./types').CommunityUpdates> {
  const res = await fetch(`${BASE}/api/vipers/updates`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/vipers/updates');
  return res.json();
}

/** [E96] One published version, signature and index checked by the engine.
 *  Read-only: importing it is `importBundle`. */
export async function fetchRegistryBundle(publisher: string, name: string, version: string): Promise<{ bundle: import('./types').ViperBundle; signed: import('./types').RegistrySigned }> {
  const path = [publisher, name, version].map(encodeURIComponent).join('/');
  const res = await fetch(`${BASE}/api/vipers/registry/${path}`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/vipers/registry/${path}`);
  return res.json();
}

export async function resetScriptState(name: string): Promise<void> {
  const res = await fetch(`${BASE}/api/vipers/scripts/${encodeURIComponent(name)}/reset-state`, { method: 'POST', cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `POST /api/vipers/scripts/${name}/reset-state`);
}

// ── [E123] Build a Raptor ───────────────────────────────────────────────────
//
// The raptor routes mirror the viper ones under `/api/raptors/`; the two are
// typed apart because their manifests, health rows and test runs differ.

export async function listRaptors(): Promise<import('./types').RaptorList> {
  const res = await fetch(`${BASE}/api/raptors/scripts`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/raptors/scripts');
  return res.json();
}

export async function getRaptor(name: string): Promise<import('./types').RaptorDetail> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/raptors/scripts/${name}`);
  return res.json();
}

export async function getRaptorTemplates(): Promise<import('./types').RaptorTemplate[]> {
  const res = await fetch(`${BASE}/api/raptors/scripts/templates`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/raptors/scripts/templates');
  return res.json();
}

export async function validateRaptor(manifest: import('./types').RaptorManifest, source: string): Promise<string[]> {
  const res = await fetch(`${BASE}/api/raptors/scripts/validate`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ manifest, source }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/raptors/scripts/validate');
  const j = await res.json();
  return j.problems ?? [];
}

export async function saveRaptor(manifest: import('./types').RaptorManifest, source: string, create = false): Promise<{ version: string; note: string }> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(manifest.name)}${create ? '?create=true' : ''}`, {
    method: 'PUT', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ manifest, source }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, `PUT /api/raptors/scripts/${manifest.name}`);
  return res.json();
}

export async function deleteRaptor(name: string): Promise<{ note: string; consumers: import('./types').RaptorConsumer[] }> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}`, { method: 'DELETE', cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `DELETE /api/raptors/scripts/${name}`);
  return res.json();
}

/** One real request through every rule, against a copy of the raptor's state,
 *  published to no one. It counts against the day's cap. */
export async function fetchOnceRaptor(name: string, source?: string, manifest?: import('./types').RaptorManifest): Promise<import('./types').RaptorFetchOnce> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}/fetch-once`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ source, manifest }), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, `POST /api/raptors/scripts/${name}/fetch-once`);
  return res.json();
}

/** [E127] The operator's settings for one raptor, what they put in force and the manifest's bounds. */
export async function getRaptorSettings(name: string): Promise<import('./types').RaptorSettingsView> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}/settings`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/raptors/scripts/${name}/settings`);
  return res.json();
}

/** [E127] Lay a patch over the saved settings. Fields left out keep their
 *  value, null clears an override, params merge key by key. The engine checks
 *  every value against the manifest and refuses the whole patch on a problem. */
export async function patchRaptorSettings(name: string, patch: import('./types').RaptorSettingsPatch): Promise<import('./types').RaptorSettingsView> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}/settings`, {
    method: 'PATCH', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(patch), cache: 'no-store',
  });
  if (!res.ok) throw await scriptError(res, `PATCH /api/raptors/scripts/${name}/settings`);
  return res.json();
}

export async function resetRaptorState(name: string): Promise<void> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}/reset-state`, { method: 'POST', cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `POST /api/raptors/scripts/${name}/reset-state`);
}

export async function exportRaptor(name: string): Promise<import('./types').RaptorBundle> {
  const res = await fetch(`${BASE}/api/raptors/scripts/${encodeURIComponent(name)}/export`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/raptors/scripts/${name}/export`);
  return res.json();
}

export async function checkRaptorImport(bundle: import('./types').RaptorBundle, name?: string): Promise<import('./types').RaptorImportCheck> {
  const res = await fetch(`${BASE}/api/raptors/import/check`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, cache: 'no-store',
    body: JSON.stringify({ bundle, name }),
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/raptors/import/check');
  return res.json();
}

export async function importRaptorBundle(bundle: import('./types').RaptorBundle, name: string, replace: boolean): Promise<{ name: string; version: string; note: string }> {
  const res = await fetch(`${BASE}/api/raptors/import`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, cache: 'no-store',
    body: JSON.stringify({ bundle, name, replace }),
  });
  if (!res.ok) throw await scriptError(res, 'POST /api/raptors/import');
  return res.json();
}

/** [E123] The community raptor registry's index. The engine fetches it from
 *  its compiled-in raptor registry and checks the signature; only on this call. */
export async function fetchRaptorRegistry(): Promise<import('./types').RaptorRegistryListing> {
  const res = await fetch(`${BASE}/api/raptors/registry`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, 'GET /api/raptors/registry');
  return res.json();
}

/** [E123] One published raptor version, signature and index checked by the
 *  engine. Read-only: importing it is `importRaptorBundle`. */
export async function fetchRaptorRegistryBundle(publisher: string, name: string, version: string): Promise<{ bundle: import('./types').RaptorBundle; signed: import('./types').RegistrySigned }> {
  const path = [publisher, name, version].map(encodeURIComponent).join('/');
  const res = await fetch(`${BASE}/api/raptors/registry/${path}`, { cache: 'no-store' });
  if (!res.ok) throw await scriptError(res, `GET /api/raptors/registry/${path}`);
  return res.json();
}
