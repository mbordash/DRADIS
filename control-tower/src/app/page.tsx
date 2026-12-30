'use client';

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

import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import useSWR, { useSWRConfig } from 'swr';
import dynamic from 'next/dynamic';
import ChunkBoundary from '@/components/ChunkBoundary';

import ViperCard       from '@/components/ViperCard';
import LlmAdvisorCard  from '@/components/LlmAdvisorCard';
import OpenPositionsCard from '@/components/OpenPositionsCard';
import SquadronsPanel  from '@/components/SquadronsPanel';
import SquadronDetailView from '@/components/SquadronDetailView';
import TradelogPage    from '@/components/TradelogPage';
import HelmPage        from '@/components/HelmPage';
import BuildViperPage  from '@/components/BuildViperPage';
import BuildRaptorPage from '@/components/BuildRaptorPage';
import TakeTheHelmModal from '@/components/TakeTheHelmModal';
import SetupPage       from '@/components/SetupPage';
import AiActionsPage   from '@/components/AiActionsPage';
import ConsolePage     from '@/components/ConsolePage';
import AlphaGate       from '@/components/AlphaGate';
import VenueGate       from '@/components/VenueGate';
import SeededConfigNotice from '@/components/SeededConfigNotice';
import ErrorBoundary   from '@/components/ErrorBoundary';
import Footer          from '@/components/Footer';
import { CommunityUpdatesBanner } from '@/components/CommunityUpdatesBanner';
import { ViperHealthStrip } from '@/components/ViperHealthStrip';
import { paperToChartEvents } from '@/lib/paperMarkers';
import { fetchCommunityUpdates, getAssets, getConfig, getPnlHistory, getPnlSpan, getTrades, getTradeStats, getOpenPositions, getPaperMarkers, getHealth, patchConfig, VIPER_DEFS, getStatus, getLlmRecommendations, getLlmActions, getPortfolioValue, getVenueIncome, getSquadrons, refusalText } from '@/lib/api';
import {
  type PnlRange, PNL_HISTORY_POINTS, PNL_RANGE_STORE_KEY, isPnlRange, availableHours, hoursForRange,
  rangeEnabled, tradeLimitForHours, windowLabel,
} from '@/lib/pnlRange';
import { DEMO_MODE } from '@/lib/demo';
import { getSetupStatus } from '@/lib/setupApi';
import type { DynamicConfig, SquadronSummary, PortfolioValue, VenueIncome, AvailableMarket, OddsFeedHealth, VenueTradingPause, DrawdownHalt, OtherOrders } from '@/lib/types';

// Recharts must be loaded client-side only
// Loading states are explicit: without one these render nothing at all while
// their chunk is in flight, which on a slow connection is indistinguishable
// from a broken page.
const PnlChart = dynamic(() => import('@/components/PnlChart'), {
  ssr: false,
  loading: () => (
    <div className="card p-6 flex items-center justify-center h-64 text-gray-600 text-sm">
      Loading portfolio history…
    </div>
  ),
});
// Recharts rides along with the history chart, so the page is split off like Telemetry.
const MarketsPage = dynamic(() => import('@/components/MarketsPage'), {
  ssr: false,
  loading: () => <div className="card p-4 text-xs font-mono text-gray-500">Loading Markets…</div>,
});

const TelemetryPage = dynamic(() => import('@/components/TelemetryPage'), {
  ssr: false,
  loading: () => (
    <div className="card p-6 flex items-center justify-center h-64 text-gray-600 text-sm">
      Loading telemetry…
    </div>
  ),
});

// ── Helpers ───────────────────────────────────────────────────────────────────

function fmt$(n: number) {
  return n.toLocaleString('en-US', { style: 'currency', currency: 'USD', minimumFractionDigits: 2 });
}

function fmtPct(n: number) {
  const sign = n >= 0 ? '+' : '';
  return `${sign}${(n * 100).toFixed(2)}%`;
}

/** "45s", "12m", "3h" — for saying how old a figure is. */
function fmtAge(secs: number) {
  if (secs < 60) return `${Math.round(secs)}s`;
  if (secs < 3600) return `${Math.round(secs / 60)}m`;
  return `${(secs / 3600).toFixed(1)}h`;
}

// ── Session time helpers ──────────────────────────────────────────────────────

/** Format an ISO-8601 session start as a short "HH:MM" local-time string. */
function fmtSessionTime(iso: string): string {
  try {
    return new Date(iso).toLocaleTimeString(undefined, {
      hour: '2-digit',
      minute: '2-digit',
    });
  } catch {
    return '—';
  }
}

/** Return a human-readable "Xh Ym" uptime string from an ISO-8601 start. */
function fmtUptime(iso: string): string {
  try {
    const secs = Math.floor((Date.now() - new Date(iso).getTime()) / 1000);
    if (secs < 60) return `${secs}s`;
    const mins = Math.floor(secs / 60);
    if (mins < 60) return `${mins}m`;
    const h = Math.floor(mins / 60);
    const m = mins % 60;
    return m > 0 ? `${h}h ${m}m` : `${h}h`;
  } catch {
    return '—';
  }
}

// ── Engine status badge ───────────────────────────────────────────────────────

/// Reachability of the engine's API, which is a different question from whether
/// the engine is trading real money — that is the GHOST/LIVE control beside it.
/// Both badges used to render the word "LIVE" whenever the engine was reachable
/// and not simulating, so the header read "LIVE LIVE" and neither word explained
/// which axis it described.
///
/// Three states, not two: SWR's `data` is `undefined` until the first poll
/// resolves, and treating that as `health !== 'ok'` painted a red OFFLINE on
/// every first render — an alarming way to say "not asked yet".
function EngineStatus({ health }: { health?: string }) {
  const state =
    health === undefined ? 'pending' : health === 'ok' ? 'up' : 'down';

  const { label, dot, text, pulse, title } = {
    up:      { label: 'UP',      dot: 'bg-green-400',  text: 'text-green-400',  pulse: true,
               title: 'Engine API reachable' },
    down:    { label: 'DOWN',    dot: 'bg-red-500',    text: 'text-red-400',    pulse: false,
               title: 'Engine API unreachable' },
    pending: { label: 'PENDING', dot: 'bg-amber-400',  text: 'text-amber-400',  pulse: true,
               title: 'Contacting the engine API' },
  }[state];

  return (
    <div className="flex items-center gap-1.5 cursor-default" title={title}>
      <span className={`h-2 w-2 rounded-full ${dot} ${pulse ? 'animate-pulse' : ''}`} />
      <span className={`text-xs font-mono ${text}`}>{label}</span>
    </div>
  );
}

// ── Session badge ─────────────────────────────────────────────────────────────

function SessionBadge({ startedAt }: { startedAt?: string }) {
  // Re-render every minute so the uptime counter stays current.
  const [, setTick] = useState(0);
  useEffect(() => {
    const id = setInterval(() => setTick(t => t + 1), 60_000);
    return () => clearInterval(id);
  }, []);

  if (!startedAt) return null;
  const uptime = fmtUptime(startedAt);
  const startTime = fmtSessionTime(startedAt);
  return (
    <div
      className="hidden sm:flex items-center gap-1.5 text-xs font-mono text-gray-500 cursor-default"
      title={`Session started: ${startedAt}`}
    >
      <span className="text-gray-600">⏱</span>
      <span>
        <span className="text-gray-500">Session</span>
        <span className="text-gray-400 ml-1">{startTime}</span>
        <span className="text-gray-600 ml-1">({uptime})</span>
      </span>
    </div>
  );
}

// ── Stat card ─────────────────────────────────────────────────────────────────

function StatCard({ label, value, sub, valueClass = '' }: {
  label: string; value: string; sub?: string; valueClass?: string;
}) {
  return (
    <div className="card px-4 py-3 flex flex-col gap-1">
      <span className="label-muted">{label}</span>
      <span className={`stat-value ${valueClass}`}>{value}</span>
      {sub && <span className="text-xs text-gray-500">{sub}</span>}
    </div>
  );
}

/** One line for venue rebates and rewards; see [E57]. */
function VenueIncomeLine({ income }: { income: VenueIncome }) {
  const known = income.total !== null && income.session !== null;
  return (
    <p className="text-xs text-gray-500 font-mono px-1 -mt-1">
      <span className="label-muted mr-2">Venue rebates</span>
      {known ? (
        <>
          <span className="text-gray-300">{fmt$(parseFloat(income.total!))}</span> all-time
          {' · '}
          <span className="text-gray-300">{fmt$(parseFloat(income.session!))}</span> this session
          <span className="text-gray-600">
            {' '}· paid by the venue per wallet, not attributed to any viper
          </span>
        </>
      ) : (
        <span className="text-gray-600">not read from the venue yet</span>
      )}
    </p>
  );
}

// ── Ghost mode banner ─────────────────────────────────────────────────────────

/// Order-book feeds that have stopped arriving.
///
/// Nothing else on this dashboard reports it. When the venue's book stops, the
/// API still answers 200, the squadron still reads PATROLLING and the Maker
/// still logs that it is quoting — every gate correctly declines an empty book,
/// and declining quietly looks exactly like a quiet market. An operator whose
/// connection drops would otherwise see a healthy engine that has silently
/// stopped being able to trade.
/** [E102] A rotation loop (one per underlying) that has stopped ticking. The
 *  process watchdog counts any loop's tick, so one stuck loop shows only here. */
function StalledLoopBanner({ loops }: { loops?: Record<string, number> }) {
  const stalled = Object.entries(loops ?? {}).filter(([, age]) => age > 180);
  if (stalled.length === 0) return null;
  return (
    <div className="card px-4 py-3 border border-amber-500/30 bg-amber-500/10">
      <p className="text-sm font-mono text-amber-300">
        {stalled.length === 1 ? 'A market loop has' : `${stalled.length} market loops have`} stopped ticking
      </p>
      <p className="text-[11px] text-gray-400 mt-1">
        The other loops keep trading. A loop silent this long is stuck; restarting the engine restarts it.
      </p>
      <ul className="mt-2 space-y-0.5">
        {stalled.map(([name, age]) => (
          <li key={name} className="text-[11px] font-mono text-amber-200">{name.replace(':', ' · ').toUpperCase()} — silent {Math.floor(age / 60)}m {age % 60}s</li>
        ))}
      </ul>
    </div>
  );
}

/** [E147] Resting orders the engine found at startup, did not place, and left alone. */
function OtherOrdersNote({ orders }: { orders?: OtherOrders }) {
  if (!orders || orders.count === 0) return null;
  const at = new Date(orders.at);
  const when = Number.isNaN(at.getTime()) ? '' : ` at ${at.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
  return (
    <div className={`card px-4 py-3 border ${orders.checked ? 'border-gray-700' : 'border-amber-500/40 bg-amber-500/10'}`} role="status">
      <p className="text-sm font-mono text-gray-200">
        {orders.count} resting order{orders.count === 1 ? '' : 's'} on this account left alone at startup
      </p>
      <p className="text-[11px] text-gray-400 mt-1 leading-relaxed">
        {orders.checked
          ? 'DRADIS did not place them, so it does not cancel or manage them.'
          : 'DRADIS could not read its order records, so it cannot tell whether it placed them. Check them on the venue.'}
        {' '}Seen when the engine started{when}; not watched since.
      </p>
      <p className="text-[11px] font-mono text-gray-500 mt-1 break-all">{orders.markets.join(', ')}</p>
    </div>
  );
}

/**
 * [E109] The venue is not taking orders and has said so: Kalshi's Thursday
 * 03:00 to 05:00 ET closing hours, or a halt. The engine holds entries for as
 * long as it lasts and evaluates exits as before. Shown in place of the
 * dark-feed warning, which this condition produced on 2026-11-26 for a closure
 * the venue had published.
 */
/** [E136] The engine's own entry hold: the day's loss reached the daily
 *  drawdown limit. On Kalshi and Polymarket US identical readings (every scope
 *  reads the account) fold into one line; on Polymarket International each
 *  coin has its own day, so the coin is always named. */
function DrawdownHaltBanner({ halts, ghost }: { halts?: DrawdownHalt[]; ghost?: boolean }) {
  if (!halts || halts.length === 0) return null;
  const money = (v: number | string) => `$${Number(v).toFixed(2)}`;
  const perCoin = halts.some(h => h.account_wide === false);
  const groups = new Map<string, { loss: string; limit: string; scopes: string[] }>();
  for (const h of halts) {
    const key = `${money(h.day_loss_usdc)}|${money(h.limit_usdc)}`;
    const g = groups.get(key) ?? { loss: money(h.day_loss_usdc), limit: money(h.limit_usdc), scopes: [] };
    g.scopes.push(h.scope.toUpperCase());
    groups.set(key, g);
  }
  const rows = [...groups.values()];
  const named = perCoin || rows.length > 1;
  const coins = halts.map(h => h.scope.toUpperCase()).join(', ');
  const secs = Math.min(...halts.map(h => h.clears_in_secs));
  const at = new Date(halts[0].clears_at);
  const atText = Number.isNaN(at.getTime())
    ? 'midnight ET'
    : `${at.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })} (midnight ET)`;
  return (
    <div className="card px-4 py-3 border border-red-500/50 bg-red-500/15" role="alert">
      <div className="flex items-start gap-3">
        <span className="text-lg leading-none">🛑</span>
        <div className="min-w-0">
          <p className="text-sm font-mono font-semibold text-red-300">
            Trading halted{perCoin ? ` on ${coins}` : ''}: daily drawdown limit reached{ghost ? ' (simulated losses)' : ''}
          </p>
          {rows.map(g => (
            <p key={`${g.loss}|${g.limit}`} className="text-[12px] font-mono text-red-200/90 mt-1">
              {named ? `${g.scopes.join(', ')}: ` : ''}lost {g.loss} today against a {g.limit} limit
            </p>
          ))}
          <p className="text-[11px] text-gray-400 mt-1 leading-relaxed">
            {perCoin ? `Vipers on ${coins} hold` : 'Every viper holds'} new entries until midnight ET, or sooner if open
            positions recover the loss to under the limit or you raise the limit
            {ghost ? ' (the built-in Closing Sniper does not stop in ghost mode)' : ''}. Open positions keep their
            exits. Paper scripts, Anchor&apos;s control lane and the GBoost shadow lane keep recording. The limit is the Daily Drawdown Limit, in the Engine section of the Setup page.
          </p>
          <p className="text-[11px] font-mono text-red-200/90 mt-2">
            day resets {atText}, in {Math.floor(secs / 3600)}h {Math.floor((secs % 3600) / 60)}m
          </p>
        </div>
      </div>
    </div>
  );
}

function VenueHaltBanner({ pause }: { pause?: VenueTradingPause }) {
  if (!pause) return null;
  const mins = Math.floor(pause.paused_for_secs / 60);
  const back = pause.resumes_at ? new Date(pause.resumes_at) : null;
  const backText = back && !Number.isNaN(back.getTime())
    ? `${back.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })} (${back.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit', timeZone: 'America/New_York' })} ET)`
    : null;
  return (
    <div className="card px-4 py-3 border border-amber-500/30 bg-amber-500/10">
      <div className="flex items-start gap-3">
        <span className="text-lg leading-none">⏸️</span>
        <div className="min-w-0">
          <p className="text-sm font-mono text-amber-300">
            {pause.venue} trading is paused — {pause.detail}
          </p>
          <p className="text-[11px] text-gray-400 mt-1 leading-relaxed">
            The venue is not taking orders, so the engine holds every entry until it reopens and keeps
            evaluating exits. Resting orders leave the books while a pause holds, and no new markets open,
            so empty order books during this time are the pause, not a fault.
          </p>
          <p className="text-[11px] font-mono text-amber-200/90 mt-2">
            paused for {mins}m {pause.paused_for_secs % 60}s
            {backText ? ` — expected back ${backText}` : ' — no end announced'}
          </p>
        </div>
      </div>
    </div>
  );
}

function DarkFeedBanner({ feeds, paused }: { feeds?: { market: string; market_name?: string; dark_for_secs: number }[]; paused?: boolean }) {
  // While the venue says it is paused, a dark book is the pause (the halt
  // banner above says so); the warning would only contradict it.
  if (paused || !feeds || feeds.length === 0) return null;
  return (
    <div className="card px-4 py-3 border border-red-500/30 bg-red-500/10">
      <div className="flex items-start gap-3">
        <span className="text-lg leading-none">📡</span>
        <div className="min-w-0">
          <p className="text-sm font-mono text-red-300">
            Market data has stopped for {feeds.length} market{feeds.length === 1 ? '' : 's'}
          </p>
          <p className="text-[11px] text-gray-400 mt-1 leading-relaxed">
            The engine is still running and your positions are untouched, but with no order book
            it cannot evaluate entries or exits. If other markets are still trading, this market
            simply has no book — a freshly rotated or untraded market often does. If every market
            is listed here, check network access to the venue.
          </p>
          <ul className="mt-2 space-y-0.5">
            {feeds.map(f => (
              <li key={f.market} className="text-[11px] font-mono text-red-400/90 truncate">
                {/* Name the market, not just the asset: "btc" alone reads as a broken
                    connection even when every other btc market is trading fine. */}
                {f.market_name ? `${f.market} — "${f.market_name}"` : f.market}
                {' '}— no book for {Math.floor(f.dark_for_secs / 60)}m {f.dark_for_secs % 60}s
              </li>
            ))}
          </ul>
        </div>
      </div>
    </div>
  );
}

/**
 * The bookmaker feed has been failing. Shown only after a second consecutive
 * failure so one timed-out poll does not flash a banner; the engine keeps the
 * sports slot idle for as long as this lasts, and until 1.5.3 it said so only at
 * debug level, so a canceled key went five days unnoticed.
 */
function OddsFeedBanner({ feed }: { feed?: OddsFeedHealth }) {
  if (!feed?.failing_since || feed.consecutive_failures < 2) return null;
  const since = new Date(feed.failing_since);
  const mins = Math.max(0, Math.round((Date.now() - since.getTime()) / 60000));
  const ago = mins >= 120 ? `${Math.round(mins / 60)}h` : `${mins}m`;
  return (
    <div className="card px-4 py-3 border border-amber-500/30 bg-amber-500/10">
      <div className="flex items-start gap-3">
        <span className="text-lg leading-none">🏈</span>
        <div className="min-w-0">
          <p className="text-sm font-mono text-amber-300">
            Bookmaker feed failing for {ago} ({feed.consecutive_failures} calls in a row)
          </p>
          <p className="text-[11px] text-gray-400 mt-1 leading-relaxed">
            The Odds API is not answering, so no sports market can be seeded or priced until it
            recovers; crypto and politics squadrons are unaffected. A key that was canceled or
            ran out of credits answers HTTP 401 or 429: check the Odds API key on the Setup page.
          </p>
          {feed.last_error && (
            <p className="mt-2 text-[11px] font-mono text-amber-400/90 break-words">
              {feed.last_sport ? `${feed.last_sport}: ` : ''}{feed.last_error}
            </p>
          )}
        </div>
      </div>
    </div>
  );
}

function GhostBanner({ ghost }: { ghost: boolean }) {
  return ghost ? (
    <div className="bg-amber-500/10 border border-amber-500/30 rounded-lg px-4 py-2 text-amber-300 text-xs font-mono flex items-center gap-2">
      <span className="text-base"></span>
      <span><strong>GHOST MODE ACTIVE</strong> — orders are simulated, no real CLOB calls.</span>
    </div>
  ) : null;
}

// ── Asset selector tabs ───────────────────────────────────────────────────────

const ASSET_EMOJI: Record<string, string> = {
  btc: '₿',
  eth: 'Ξ',
  sol: '◎',
  xrp: '✕',
  doge: 'Ð',
};

function AssetTabs({
  assets,
  selected,
  onChange,
}: {
  assets: string[];
  selected: string;
  onChange: (a: string) => void;
}) {
  if (assets.length <= 1) return null;
  return (
    <div className="flex items-center gap-1">
      {assets.map((a) => {
        const active = a === selected;
        return (
          <button
            key={a}
            onClick={() => onChange(a)}
            className={[
              'flex items-center gap-1.5 text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors',
              active
                ? 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300'
                : 'bg-[#13131f] border-[#1e1e32] text-gray-500 hover:border-gray-600 hover:text-gray-300',
            ].join(' ')}
          >
            <span>{ASSET_EMOJI[a] ?? '◈'}</span>
            <span>{a.toUpperCase()}</span>
          </button>
        );
      })}
    </div>
  );
}

// ── Portfolio value banner ────────────────────────────────────────────────────

/**
 * Honest-state rule ([B43]): this banner never coerces a figure it does not
 * have. Three situations used to collapse into "$0.00 · ⚡ cached prices":
 * the engine has not taken a balance reading yet, the engine is unreachable,
 * and a mark really is stale. The first is what a Marketplace customer sees in
 * the seconds after importing their keys, and it read as the keys being wrong
 * ([B42]). Each now has its own words, and the dollar figure only appears when
 * there is one.
 */
function PortfolioValueBanner({
  portfolio, sessionPnl, windowStart, ghostMode, isLoading, unreachable,
}: {
  portfolio?: PortfolioValue;
  /** Realized session P&L, or `null` while it is not known yet. */
  sessionPnl: number | null;
  /**
   * Portfolio value at the first point of the chart window and how to name
   * the horizon ("over the last 7d", "since Oct 17"); `null` with no
   * snapshot. On a live account the delta is measured from here, so the
   * banner and the chart answer the same question over the same range.
   */
  windowStart: { value: number; label: string } | null;
  ghostMode?: boolean;
  isLoading: boolean;
  /** The last poll failed. With `portfolio` set the figures are the previous reading. */
  unreachable: boolean;
}) {
  const collateral     = portfolio?.collateral != null ? parseFloat(portfolio.collateral) : null;
  const totalValue     = portfolio?.total_value != null ? parseFloat(portfolio.total_value) : null;
  const positionsValue = portfolio ? parseFloat(portfolio.positions_value) : null;
  const unrealizedPnl  = portfolio ? parseFloat(portfolio.unrealized_pnl) : null;
  const stranded       = portfolio ? parseFloat(portfolio.stranded_collateral) : 0;
  const positionCount  = portfolio?.position_count ?? 0;
  const unpriced       = portfolio?.unpriced_positions ?? 0;
  const snapshotAge    = portfolio?.collateral_source === 'snapshot' ? portfolio.collateral_age_secs : null;
  // Stale is a statement about a reading that exists; absent a reading it is
  // neither true nor false, so it is never defaulted in either direction.
  const pricesStale    = portfolio ? !portfolio.prices_live : false;
  const cashStale      = snapshotAge != null && snapshotAge > 300;

  // The engine answered and has not read the balance yet: a real, benign state
  // on a fresh instance, named rather than rendered as an empty wallet.
  const awaitingBalance = !isLoading && !!portfolio && collateral === null;

  // Live account: the delta is the change in portfolio value over the chart
  // window, from the first snapshot in view to the live total. It used to be
  // "vs session start", the engine's own session P&L, which on this venue is
  // the same subtraction measured from the moment the process started; a
  // deploy or a watchdog restart reset it to $0.00 while the week stood at
  // +$60 (five restarts in the week to 2026-11-01), and the customer never
  // sees the restart that changed its meaning. Measured from the window it
  // moves with the chart's range control and says which range it means.
  // Transfers count: a deposit reads as a gain, which the tooltip says.
  //
  // Ghost mode keeps the session form: the account's value never moves on
  // simulated fills, so a window delta of it would read 0.00 forever. There
  // the delta is realized P&L + unrealized P&L, which does not assume the
  // starting portfolio was just cash (it derives the start as total - delta
  // rather than reading the raw collateral snapshot, which omits the cost
  // basis of carried positions). Either form needs every input; with any of
  // them unknown there is no delta.
  let delta: number | null = null;
  let startingPortfolioVal: number | null = null;
  let deltaLabel = 'vs session start';
  let deltaTitle = 'Realized plus unrealized P&L since this engine run started.';
  if (ghostMode) {
    delta = totalValue !== null && unrealizedPnl !== null && sessionPnl !== null
      ? sessionPnl + unrealizedPnl
      : null;
    startingPortfolioVal = delta !== null && totalValue !== null ? totalValue - delta : null;
  } else if (windowStart && totalValue !== null) {
    delta = totalValue - windowStart.value;
    startingPortfolioVal = windowStart.value;
    deltaLabel = windowStart.label;
    deltaTitle = `Change in portfolio value ${windowStart.label}: from the first snapshot in the chart window (${fmt$(windowStart.value)}) to the live value. Deposits and withdrawals count.`;
  }
  const deltaPct = delta !== null && startingPortfolioVal !== null && startingPortfolioVal > 0
    ? delta / startingPortfolioVal : 0;
  const isPositive = (delta ?? 0) >= 0;

  const badge = (cls: string, text: string, title: string) => (
    <span className={`text-[10px] font-mono rounded px-1.5 py-0.5 border ${cls}`} title={title}>{text}</span>
  );

  return (
    <div className="card px-5 py-4 flex flex-col sm:flex-row sm:items-center gap-3 border border-indigo-500/20 bg-[#0d0d1a]">
      {/* Main figure */}
      <div className="flex flex-col flex-1 min-w-0">
        <div className="flex items-center gap-2 mb-0.5 flex-wrap">
          <span className="label-muted text-xs">Portfolio Value</span>
          {unreachable && badge(
            'bg-red-500/10 text-red-400 border-red-500/20',
            portfolio ? '⚠ engine unreachable — last reading' : '⚠ engine unreachable',
            'The last /api/portfolio poll failed. Figures shown are from the previous successful reading.',
          )}
          {pricesStale && badge(
            'bg-yellow-500/10 text-yellow-400 border-yellow-500/20',
            '⚡ stale marks',
            'At least one open position has not been marked to market in over five minutes. Its value is the last mark.',
          )}
          {cashStale && snapshotAge != null && badge(
            'bg-yellow-500/10 text-yellow-400 border-yellow-500/20',
            `cash from a snapshot ${fmtAge(snapshotAge)} old`,
            'No live balance query is available on this venue right now; Cash is the newest P&L snapshot.',
          )}
          {unpriced > 0 && badge(
            'bg-gray-500/10 text-gray-400 border-gray-500/20',
            `${unpriced} awaiting first mark`,
            'New positions are valued at cost (or from the last snapshot) until the first mark-to-market sweep, about a minute.',
          )}
          {ghostMode && badge('bg-amber-500/10 text-amber-400 border-amber-500/20', '👻 ghost', 'Ghost mode: simulated fills, no real orders.')}
        </div>
        <span className={`text-3xl font-mono font-bold tracking-tight ${isLoading || totalValue === null ? 'text-gray-600' : 'text-white'}`}>
          {isLoading ? '——' : totalValue === null ? '—' : fmt$(totalValue)}
        </span>
        {awaitingBalance && (
          <span className="text-sm font-mono mt-0.5 text-gray-500">
            waiting for the first balance read — the engine has not queried the wallet yet
          </span>
        )}
        {!isLoading && delta !== null && startingPortfolioVal !== null && startingPortfolioVal > 0 && (
          <span className={`text-sm font-mono mt-0.5 ${isPositive ? 'text-green-400' : 'text-red-400'}`} title={deltaTitle}>
            {/* [B113] The percent keeps its sign: Math.abs here printed a loss as "▼ $4.03 (+12.23%)". */}
            {isPositive ? '▲' : '▼'} {fmt$(Math.abs(delta))} ({fmtPct(deltaPct)}) {deltaLabel}
          </span>
        )}
      </div>

      {/* Breakdown */}
      <div className="flex gap-4 sm:gap-6 text-xs font-mono flex-wrap">
        <div className="flex flex-col gap-0.5">
          <span className="text-gray-500">Cash</span>
          <span
            className={collateral === null ? 'text-gray-600' : 'text-gray-300'}
            title={collateral === null ? 'No balance reading yet' : undefined}
          >
            {collateral === null ? '—' : fmt$(collateral)}
          </span>
          {/* Settlement proceeds paid as USDC.e sit in the Safe until wrapped into
              pUSD; the exchange cannot see them, so they are shown here rather than
              folded into Cash. Not counted in Portfolio Value. */}
          {stranded > 0 && (
            <span
              className="text-amber-400"
              title="USDC.e settlement proceeds in your Safe, not yet wrapped into pUSD. Real cash, not tradeable, not counted above. Enable Collateral Sweep in Setup to wrap it."
            >
              + {fmt$(stranded)} unwrapped
            </span>
          )}
        </div>
        <div className="flex flex-col gap-0.5">
          <span className="text-gray-500">Positions</span>
          <span className={positionsValue === null ? 'text-gray-600' : 'text-gray-300'}>
            {positionsValue === null ? '—' : fmt$(positionsValue)}
          </span>
          {positionCount > 0 && <span className="text-gray-600">{positionCount} open</span>}
        </div>
        <div className="flex flex-col gap-0.5">
          <span className="text-gray-500">Unrealized P&L</span>
          <span className={unrealizedPnl === null ? 'text-gray-600' : unrealizedPnl >= 0 ? 'text-green-400' : 'text-red-400'}>
            {unrealizedPnl === null ? '—' : (unrealizedPnl >= 0 ? '+' : '') + fmt$(unrealizedPnl)}
          </span>
        </div>
      </div>
    </div>
  );
}

// ── Main page ─────────────────────────────────────────────────────────────────

// ── Top-level nav ─────────────────────────────────────────────────────────────

type AppView = 'main' | 'telemetry' | 'markets' | 'tradelog' | 'helm' | 'vipers' | 'raptors' | 'ai' | 'console' | 'setup';

/**
 * The app's location, encoded in the URL hash.
 *
 * Navigation was state-only, so the browser had no record of it: Back from a
 * squadron detail left DRADIS entirely rather than returning to the CAG, which
 * is a good way to lose your place mid-investigation. The hash keeps view and
 * focused squadron, so Back and Forward walk the trail, a reload lands where you
 * were, and a squadron page can be linked to directly.
 *
 * Hash rather than real paths because the Control Tower is served as a static
 * export with no server-side routing.
 */
function encodeRoute(view: AppView, squadronId: string | null, marketId: string | null = null): string {
  if (squadronId) return `#${view}/squadron/${encodeURIComponent(squadronId)}`;
  if (marketId) return `#${view}/market/${encodeURIComponent(marketId)}`;
  return `#${view}`;
}

function decodeRoute(hash: string): { view: AppView; squadronId: string | null; marketId: string | null } {
  const [view, kind, id] = hash.replace(/^#/, '').split('/');
  // An unknown view means a hand-edited or stale URL; fall back rather than
  // rendering nothing.
  const known = VIEW_DEFS.some(v => v.id === view);
  return {
    view: known ? (view as AppView) : 'main',
    squadronId: kind === 'squadron' && id ? decodeURIComponent(id) : null,
    marketId: kind === 'market' && id ? decodeURIComponent(id) : null,
  };
}

const VIEW_DEFS: { id: AppView; label: string; icon: string }[] = [
  { id: 'main',      label: 'Main',       icon: '🗺️' },
  { id: 'telemetry', label: 'Telemetry',  icon: '📡' },
  // Live markets with the venue's picture and the engine's view of each; the
  // hunt that ends in Take the Helm.
  { id: 'markets',   label: 'Markets',    icon: '📈' },
  { id: 'tradelog',  label: 'Tradelog',   icon: '📋' },
  // Beside the Tradelog because they answer adjacent questions: the log says
  // what executed, Helm says why it was entered. Its own view because an intent
  // carries a thesis, a stated probability, a falsification condition and a
  // critique — none of which fit a trade row, and all of which are the point.
  { id: 'helm',      label: 'Helm',       icon: '🧭' },
  // [E86] The operator's own strategies, written as scripts.
  { id: 'vipers',    label: 'Build a Viper', icon: '🛠️' },
  // [E123] The operator's own signal sources, written as scripts.
  { id: 'raptors',   label: 'Build a Raptor', icon: '📡' },
  { id: 'ai',        label: 'AI Actions', icon: '🤖' },
  { id: 'console',   label: 'Console',    icon: '🖥️' },
  { id: 'setup',     label: 'Setup',      icon: '⚙️' },
];

/** Compact main-menu dropdown — replaces the row of nav tabs so the header
 *  stays narrow as views are added. */
function NavMenu({
  active,
  onChange,
  badges,
}: {
  active: AppView;
  onChange: (v: AppView) => void;
  /** [E97] A count beside a view, and a dot on the menu button. */
  badges?: Partial<Record<AppView, number>>;
}) {
  const [open, setOpen] = useState(false);
  const ref = useRef<HTMLDivElement>(null);

  // Close on outside click / Escape.
  useEffect(() => {
    if (!open) return;
    const onClick = (e: MouseEvent) => {
      if (ref.current && !ref.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') setOpen(false); };
    document.addEventListener('mousedown', onClick);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('mousedown', onClick);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  const current = VIEW_DEFS.find(v => v.id === active) ?? VIEW_DEFS[0];

  return (
    <div className="relative" ref={ref}>
      <button
        onClick={() => setOpen(v => !v)}
        className="flex items-center gap-1.5 text-xs font-mono px-3 py-1.5 rounded-lg border bg-indigo-500/20 border-indigo-500/40 text-indigo-300 hover:bg-indigo-500/30 transition-colors"
        aria-haspopup="menu"
        aria-expanded={open}
      >
        <span>{current.icon}</span>
        <span>{current.label}</span>
        {badges && Object.values(badges).some((n) => (n ?? 0) > 0) && (
          <span className="h-1.5 w-1.5 rounded-full bg-teal-400" aria-label="Updates available" />
        )}
        <span className={`text-[9px] transition-transform ${open ? 'rotate-180' : ''}`}>▼</span>
      </button>
      {open && (
        <div
          role="menu"
          className="absolute left-0 top-full mt-1 min-w-[11rem] rounded-lg border border-[#1e1e32] bg-[#0d0d16] shadow-xl shadow-black/50 py-1 z-50"
        >
          {VIEW_DEFS.map(t => (
            <button
              key={t.id}
              role="menuitem"
              onClick={() => { onChange(t.id); setOpen(false); }}
              className={[
                'w-full flex items-center gap-2 text-left text-xs font-mono px-3 py-2 transition-colors',
                active === t.id
                  ? 'bg-indigo-500/15 text-indigo-300'
                  : 'text-gray-400 hover:bg-[#13131f] hover:text-gray-200',
              ].join(' ')}
            >
              <span>{t.icon}</span>
              <span>{t.label}</span>
              {(badges?.[t.id] ?? 0) > 0 && (
                <span className="ml-1 rounded-full bg-teal-500/20 px-1.5 text-[9px] text-teal-300">{badges?.[t.id]}</span>
              )}
              {active === t.id && <span className="ml-auto text-[9px]">✓</span>}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

export default function DashboardPage() {
  // ── Top-level view (Main vs Tradelog) ───────────────────────────────────────
  const [activeView, setActiveView] = useState<AppView>('main');

  // ── Squadron drill-down state ────────────────────────────────────────────────
  const [focusedSquadronId, setFocusedSquadronId] = useState<string | null>(null);

  // ── Markets page state: the market open in the detail panel, in the hash so a
  // reload or a shared link lands on it, and the market pinned for Take the Helm.
  const [focusedMarketId, setFocusedMarketId] = useState<string | null>(null);
  const [helmMarket, setHelmMarket] = useState<Pick<AvailableMarket, 'condition_id' | 'question' | 'market_class' | 'end_date' | 'criteria'> | null>(null);

  /** Move to a view (optionally a squadron) and record it in browser history. */
  const navigate = useCallback((view: AppView, squadronId: string | null = null) => {
    setActiveView(view);
    setFocusedSquadronId(squadronId);
    setFocusedMarketId(null);
    const next = encodeRoute(view, squadronId);
    if (typeof window !== 'undefined' && window.location.hash !== next) {
      window.history.pushState({ view, squadronId }, '', next);
    }
  }, []);

  /** Open (or clear) a market on the Markets page, recorded in history like a squadron. */
  const selectMarket = useCallback((marketId: string | null) => {
    setActiveView('markets');
    setFocusedSquadronId(null);
    setFocusedMarketId(marketId);
    const next = encodeRoute('markets', null, marketId);
    if (typeof window !== 'undefined' && window.location.hash !== next) {
      window.history.pushState({ view: 'markets', marketId }, '', next);
    }
  }, []);

  // Adopt the URL on first paint, and follow Back/Forward thereafter. Deliberately
  // does not push: this reacts to history rather than adding to it.
  useEffect(() => {
    const apply = () => {
      const { view, squadronId, marketId } = decodeRoute(window.location.hash);
      setActiveView(view);
      setFocusedSquadronId(squadronId);
      setFocusedMarketId(marketId);
    };
    apply();
    window.addEventListener('popstate', apply);
    return () => window.removeEventListener('popstate', apply);
  }, []);

  // ── Asset selector — populated from GET /api/assets on first load ───────────
  const { data: availableAssets = [] } = useSWR('assets', getAssets, {
    refreshInterval: 0,
    revalidateOnFocus: false,
    // Seed a sensible default while the request is in-flight
    fallbackData: [],
  });

  // Active asset: default to first available or 'btc'.
  const [selectedAsset, setSelectedAsset] = useState<string>('');
  // Resolve the effective asset for API calls (empty string → primary pool).
  const asset = selectedAsset || availableAssets[0] || '';

  const { data: config, mutate: refreshConfig, isLoading: configLoading } =
    useSWR('config', getConfig, { refreshInterval: 0, revalidateOnFocus: false });
  // [E97] Imported community vipers with a new or withdrawn version. The engine
  // answers from its last registry check, so polling this costs no network.
  const { data: communityUpdates } =
    useSWR('community-updates', fetchCommunityUpdates, { refreshInterval: 300_000 });
  const navBadges = { vipers: communityUpdates?.notices.length ?? 0 };

  // Portfolio chart window. The page owns it because the history fetch key
  // depends on it; the chart renders the control. Remembered per browser as
  // a convenience only (B43: the data itself never comes from storage).
  const [pnlRange, setPnlRange] = useState<PnlRange>('24h');
  useEffect(() => {
    try {
      const saved = localStorage.getItem(PNL_RANGE_STORE_KEY);
      if (isPnlRange(saved)) setPnlRange(saved);
    } catch { /* storage unavailable: keep the default */ }
  }, []);
  const changePnlRange = useCallback((r: PnlRange) => {
    setPnlRange(r);
    try { localStorage.setItem(PNL_RANGE_STORE_KEY, r); } catch { /* ignore */ }
  }, []);
  const { data: pnlSpan } =
    useSWR('pnl-span', getPnlSpan, { refreshInterval: 300_000 });
  const pnlAvail = availableHours(pnlSpan?.first_ts);
  // A remembered window the instance cannot fill (a fresh box, or a restored
  // backup with less history) falls back to the day rather than showing a
  // "30d" chart of two days.
  useEffect(() => {
    if (pnlSpan && !rangeEnabled(pnlRange, pnlAvail)) setPnlRange('24h');
  }, [pnlSpan, pnlRange, pnlAvail]);
  const pnlHours = hoursForRange(pnlRange, pnlAvail);

  // CAG-level P&L history: fetch global aggregated history (all assets) for main dashboard.
  // `keepPreviousData`: switching the window redraws from the old series to
  // the new one instead of flashing the loading card.
  const { data: pnl, isLoading: pnlLoading, error: pnlError } =
    useSWR(['pnl-global', pnlHours], () => getPnlHistory(PNL_HISTORY_POINTS, undefined, pnlHours), { refreshInterval: 60_000, keepPreviousData: true });

  const { data: trades, isLoading: tradesLoading } =
    useSWR(['trades', asset], () => getTrades(60, asset), { refreshInterval: 15_000 });

  // [E88] Realized P&L over the chart's window, across every shard, so the
  // card beside the banner reads the same clock as the banner and the chart.
  const { data: windowStats, error: windowStatsError } =
    useSWR(['trade-stats-window', pnlHours], () => getTradeStats(undefined, pnlHours), { refreshInterval: 60_000, keepPreviousData: true });

  // Open positions polled every 15s — same cadence as trades so the activity log stays fresh.
  const { data: openPositions, isLoading: positionsLoading } =
    useSWR(['positions', asset], () => getOpenPositions(asset), { refreshInterval: 15_000 });

  // For chart markers: fetch ALL trades/positions across all assets (not filtered by selected asset).
  // The asset list is part of the SWR key: a static key would cache the initial []
  // result (assets not loaded yet) and markers wouldn't render until the 15s refresh.
  // The per-asset limit follows the chart window (sixty for a day, the API's
  // cap beyond), and `truncated` records when a shard returned a full page,
  // so the chart can say that older exits in the window have no marker.
  const chartTradeLimit = tradeLimitForHours(pnlHours);
  const { data: allTrades } =
    useSWR(availableAssets.length > 0 ? ['trades-all', chartTradeLimit, pnlHours, ...availableAssets] : null, async () => {
      const results = await Promise.all(availableAssets.map(a => getTrades(chartTradeLimit, a)));
      // A full page whose oldest row is older than the chart's start lost
      // nothing the chart shows; only a full page inside the window did.
      const start = Date.now() - pnlHours * 3_600_000;
      const lost = (r: { ts: string }[]) =>
        r.length >= chartTradeLimit && Math.min(...r.map(t => Date.parse(t.ts))) > start;
      return { rows: results.flat(), truncated: results.some(lost) };
    }, { refreshInterval: 15_000, keepPreviousData: true });

  const { data: allOpenPositions } =
    useSWR(availableAssets.length > 0 ? ['positions-all', ...availableAssets] : null, async () => {
      const results = await Promise.all(availableAssets.map(a => getOpenPositions(a)));
      return results.flat();
    }, { refreshInterval: 15_000 });

  // Script vipers' paper trades, as simulated markers beside the ledger's
  // ghost rows: the Simulated choice is shared with the Trade Log, which shows
  // them, so the chart must have them too. Every database, the limit applying
  // per script per coin. Past a day the chart's points are minutes apart, so
  // asking every two minutes loses nothing it could draw.
  const { data: chartPaper } =
    useSWR(['paper-chart', chartTradeLimit, pnlHours], async () => {
      const { rows, truncated } = await getPaperMarkers(pnlHours, chartTradeLimit);
      return { ...paperToChartEvents(rows), truncated };
    }, { refreshInterval: pnlHours <= 24 ? 30_000 : 120_000, keepPreviousData: true });
  const chartTrades = useMemo(
    () => [...(allTrades?.rows ?? []), ...(chartPaper?.trades ?? [])],
    [allTrades, chartPaper],
  );
  const chartPositions = useMemo(
    () => [...(allOpenPositions ?? []), ...(chartPaper?.positions ?? [])],
    [allOpenPositions, chartPaper],
  );

  const { data: health } =
    useSWR('health', getHealth, { refreshInterval: 10_000 });

  const { data: status } =
    useSWR('status', getStatus, { refreshInterval: 30_000 });

  // Refresh EVERY server-backed card the moment the engine restarts.
  //
  // This used to revalidate only `pnl-global` — the chart — because that was the
  // card the complaint named. It was the wrong scope. The number an operator
  // actually stares at after entering their venue credentials is the wallet
  // balance on the `portfolio` key, which polls on its own unsynchronized 30s
  // interval, and `config` does not poll at all (`refreshInterval: 0`). So the
  // balance card kept showing the pre-restart value while the chart beside it had
  // already caught up, which reads as the key not having worked. On a fresh
  // Ireland box the log showed "Starting portfolio value: $59.49" within the same
  // second while the card was still empty.
  //
  // A restart invalidates all server state at once, so revalidate all of it at
  // once rather than curating a list that the next new card will fall off.
  //
  // `session_started_at` changes on every engine restart, so this refetches once
  // and then every key goes back to its own cadence. Note this is the BACKSTOP:
  // `status` itself polls at 30s, so a restart can go unnoticed here for that
  // long. The Setup view, which knows precisely when the engine went down and
  // polls at 3s for its return, does the same revalidation immediately.
  const { mutate: mutateKey } = useSWRConfig();
  const sessionStartedAt = status?.session_started_at;
  useEffect(() => {
    if (!sessionStartedAt) return;
    mutateKey(() => true);
  }, [sessionStartedAt, mutateKey]);

  // Poll every 5 minutes — recommendations only arrive every 30 min at most.
  // Global LLM Advisor reads ALL asset databases and writes to primary pool,
  // so we fetch without an asset filter (always reads from primary).
  const { data: llmRecs, isLoading: llmLoading, error: llmError } =
    useSWR('llmRecs', () => getLlmRecommendations(10), { refreshInterval: 300_000 });

  // AI config proposals awaiting approval — poll faster (30 s): they're
  // TTL-bound; the Main strip shows a count, the AI Actions view the detail.
  const { data: llmActions } =
    useSWR('llmActions', () => getLlmActions(100), { refreshInterval: 30_000 });
  const pendingLlmCount = (llmActions ?? []).filter(a => a.status === 'proposed').length;

  // Portfolio value: collateral + live mark-to-market on open positions.
  // Refresh every 30 s so the number stays fresh without hammering Polymarket CLOB.
  // `error` is kept so the banner can say the engine is unreachable instead of
  // showing a wallet that appears to have emptied itself ([B43]).
  const { data: portfolio, isLoading: portfolioLoading, error: portfolioError } =
    useSWR('portfolio', getPortfolioValue, { refreshInterval: 30_000 });

  // Venue rebates and rewards ([E57]). Read hourly by the engine, so a slow
  // refresh is plenty.
  const { data: venueIncome } =
    useSWR('venue-income', getVenueIncome, { refreshInterval: 300_000 });

  // CAG squadron registry — refresh every 10 s to catch state transitions quickly.
  const { data: squadrons, isLoading: squadronsLoading, error: squadronsError } =
    useSWR('squadrons', getSquadrons, { refreshInterval: 10_000 });
  // No list, loading or failed: the counts are unknown, not zero ([B43]).
  const squadronsUnknown = squadronsLoading || (!squadrons && !!squadronsError);

  // Setup state — drives the "engine idle, complete Setup" first-run banner.
  //
  // Polled at the same cadence as trades and positions rather than the 60s it
  // used to use. This value's whole job is to make a warning disappear the
  // moment setup is complete, so a stale minute of "ENGINE IDLE — venue
  // credentials not configured" on a correctly configured instance is the
  // worst-case cost of the slower interval, and it lands on a first-run or
  // post-migration operator with no way to tell whether their import worked.
  // Explicit revalidation on import and on restart is the fast path; this is
  // the ceiling on how wrong the banner can be if either is missed.
  const { data: setupStatus, mutate: mutateSetupStatus } =
    useSWR(!DEMO_MODE ? 'setupStatus' : null, getSetupStatus, { refreshInterval: 15_000 });

  // ── First-run overlays, in order ──────────────────────────────────────────
  //
  // Venue BEFORE jurisdiction, and the order is load-bearing. The risk gate
  // records an acknowledgment stamped with the running venue, and that record is
  // write-once. Shown first, it made a US buyer accept International terms — for
  // a venue the same screen tells them they may not use — and filed that
  // permanently before they ever reached the venue switcher.
  const multiVenue = (setupStatus?.venues_available?.length ?? 0) > 1;

  // Set when the operator backs out of the acknowledgment to pick again. The
  // venue file on disk stays as it is — reopening the chooser is a UI decision,
  // and the choice is only rewritten if they actually confirm a different one.
  const [reselectVenue, setReselectVenue] = useState(false);

  const needsVenue =
    !!setupStatus &&
    multiVenue &&
    (!setupStatus.venue_selected || reselectVenue);

  const venueGate = needsVenue ? (
    <VenueGate
      available={setupStatus!.venues_available!}
      onChosen={() => { setReselectVenue(false); mutateSetupStatus(); }}
    />
  ) : null;

  // Only once a venue is settled — either chosen here, or the sole one this
  // image carries — does the jurisdiction gate have a venue worth naming.
  const alphaGate = setupStatus && !needsVenue && !setupStatus.alpha_ack ? (
    <AlphaGate
      venue={setupStatus.venue}
      appVersion={setupStatus.app_version}
      edition={setupStatus.edition}
      onAcknowledged={() => mutateSetupStatus()}
      onBack={multiVenue ? () => setReselectVenue(true) : undefined}
    />
  ) : null;

  // ── Stats derived from P&L history ──────────────────────────────────────────
  const latestSnap  = pnl?.[0];
  // No snapshot yet: Session P&L is unknown, and renders as a dash, not $0.00.
  const sessionKnown = !!latestSnap;
  const oldestSnap  = pnl?.[pnl.length - 1];
  const startingBal = oldestSnap  ? parseFloat(oldestSnap.collateral)  : 0;
  const sessionPnl  = latestSnap  ? parseFloat(latestSnap.session_pnl) : 0;
  // Portfolio value at the first point of the chart window, for the banner's
  // delta. Rows older than the total_value column fall back to collateral,
  // as the chart does for the same rows.
  const windowStart = oldestSnap
    ? {
        value: parseFloat(oldestSnap.total_value ?? oldestSnap.collateral),
        label: windowLabel(pnlRange, pnlHours, oldestSnap.ts),
      }
    : null;
  // When this engine run started, for the Session P&L card's caption: the
  // figure is the engine's own session accounting, which a restart resets,
  // and the caption has to say so now that the chart can show a month.
  const sessionStartedLabel = status?.session_started_at
    ? new Date(status.session_started_at).toLocaleString('en-US', { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false })
    : null;
  // In ghost mode, the on-chain pUSD balance never changes (no real orders are placed),
  // so we derive the virtual current balance as startingBal + accumulated session P&L.
  // In live mode, use the actual on-chain collateral from the latest snapshot.
  const currentBal  = config?.ghost_mode
    ? startingBal + sessionPnl
    : (latestSnap ? parseFloat(latestSnap.collateral) : 0);

  // ── Patch handler ────────────────────────────────────────────────────────────
  const handlePatch = useCallback(async (patch: Partial<DynamicConfig>) => {
    if (DEMO_MODE) return;
    await patchConfig(patch);
    await refreshConfig();
  }, [refreshConfig]);

  // The GHOST/LIVE switch is the most consequential control on the page; a
  // refused switch must say so rather than leave the button as it was ([B43]).
  const [ghostErr, setGhostErr] = useState<string | null>(null);
  const toggleGhost = useCallback(async () => {
    if (!config) return;
    setGhostErr(null);
    try {
      await handlePatch({ ghost_mode: !config.ghost_mode });
    } catch (e) {
      setGhostErr(refusalText(e));
    }
  }, [config, handlePatch]);


  // ── Squadron navigation ────────────────────────────────────────────────────
  const handleSquadronClick = useCallback((sq: SquadronSummary) => {
    navigate('main', sq.id);
  }, [navigate]);

  const handleBackToCag = useCallback(() => {
    navigate('main', null);
  }, [navigate]);

  const focusedSquadron = squadrons?.find((s) => s.id === focusedSquadronId);

  // ── Render squadron detail view if one is selected ─────────────────────────
  if (focusedSquadron) {
    return (
      <div className="min-h-screen bg-[#0a0a12]">
        {venueGate}
        {alphaGate}
        <SeededConfigNotice origin={setupStatus?.config_origin} onReview={() => navigate('setup')} />
        <header className="sticky top-0 z-10 border-b border-[#1e1e32] bg-[#0a0a12]/90 backdrop-blur-sm px-6 py-3">
          <div className="max-w-7xl mx-auto relative flex items-center justify-between gap-4">
            {/* Logo + nav */}
            <div className="flex items-center gap-3">
              <div className="flex items-center gap-1.5">
                <span className="font-mono font-bold text-lg tracking-wide text-indigo-400">DRADIS</span>
                <span className="text-gray-600 text-lg">|</span>
              </div>
              <NavMenu active={activeView} onChange={(v) => navigate(v)} badges={navBadges} />
            </div>

            {/* Center — BSG motto */}
            <div className="absolute left-1/2 -translate-x-1/2 hidden md:block pointer-events-none select-none">
              <span className="font-serif italic text-gray-300 text-base tracking-wide">Good Hunting</span>
            </div>

            {/* Right cluster */}
            <div className="flex items-center gap-3">
              <SessionBadge startedAt={status?.session_started_at} />
              <EngineStatus health={health} />
              {ghostErr && <span className="text-[10px] font-mono text-red-400 max-w-[16rem]">{ghostErr}</span>}
              {config && !DEMO_MODE && (
                <button
                  onClick={toggleGhost}
                  className={[
                    'flex items-center gap-2 text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors',
                    config.ghost_mode
                      ? 'bg-amber-500/10 border-amber-500/30 text-amber-300 hover:bg-amber-500/20'
                      : 'bg-indigo-500/15 border-indigo-400/50 text-indigo-200 hover:bg-indigo-500/25 hover:border-indigo-300 shadow-[0_0_10px_-2px_rgba(99,102,241,0.5)]',
                  ].join(' ')}
                >
                  <span>{config.ghost_mode ? '' : '⚡'}</span>
                  <span>{config.ghost_mode ? 'GHOST' : 'LIVE'}</span>
                </button>
              )}
            </div>
          </div>
        </header>

        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <SquadronDetailView squadron={focusedSquadron} onBack={handleBackToCag} onOpenMarket={selectMarket} />
          <div className="mt-12"><Footer /></div>
        </main>
      </div>
    );
  }

  // ── Render CAG overview (default) ──────────────────────────────────────────

  return (
    <div className="min-h-screen bg-[#0a0a12]">
      {venueGate}
        {alphaGate}
      <SeededConfigNotice origin={setupStatus?.config_origin} onReview={() => navigate('setup')} />
      {/* ── Header ─────────────────────────────────────────────────────────── */}
      <header className="sticky top-0 z-10 border-b border-[#1e1e32] bg-[#0a0a12]/90 backdrop-blur-sm px-6 py-3">
        <div className="max-w-7xl mx-auto relative flex items-center justify-between gap-4">
          {/* Logo + nav tabs */}
          <div className="flex items-center gap-3">
            <div className="flex items-center gap-1.5">
              <span className="font-mono font-bold text-lg tracking-wide text-indigo-400">DRADIS</span>
              <span className="text-gray-600 text-lg">|</span>
            </div>
            <NavMenu active={activeView} onChange={(v) => navigate(v)} badges={navBadges} />
          </div>

          {/* Center — BSG motto */}
          <div className="absolute left-1/2 -translate-x-1/2 hidden md:block pointer-events-none select-none">
            <span className="font-serif italic text-gray-300 text-base tracking-wide">Good Hunting</span>
          </div>

          {/* Right cluster */}
          <div className="flex items-center gap-3">
            <SessionBadge startedAt={status?.session_started_at} />
            <EngineStatus health={health} />
              {ghostErr && <span className="text-[10px] font-mono text-red-400 max-w-[16rem]">{ghostErr}</span>}
            {config && !DEMO_MODE && (
              <button
                onClick={toggleGhost}
                className={[
                  'flex items-center gap-2 text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors',
                  config.ghost_mode
                    ? 'bg-amber-500/10 border-amber-500/30 text-amber-300 hover:bg-amber-500/20'
                    : 'bg-indigo-500/15 border-indigo-400/50 text-indigo-200 hover:bg-indigo-500/25 hover:border-indigo-300 shadow-[0_0_10px_-2px_rgba(99,102,241,0.5)]',
                ].join(' ')}
              >
                <span>{config.ghost_mode ? '' : '⚡'}</span>
                <span>{config.ghost_mode ? 'GHOST' : 'LIVE'}</span>
              </button>
            )}
          </div>
        </div>
      </header>

      {/* ── First-run: venue credentials missing — engine is idle ─────────── */}
      {setupStatus && !setupStatus.venue_configured && activeView !== 'setup' && (
        <div className="max-w-7xl mx-auto px-4 sm:px-6 pt-4">
          <button
            onClick={() => navigate('setup')}
            className="w-full text-left bg-amber-500/10 border border-amber-500/30 rounded-xl px-4 py-3 text-xs font-mono text-amber-300 hover:bg-amber-500/20 transition-colors"
          >
            ⚠️ ENGINE IDLE — venue credentials not configured. DRADIS is running but cannot
            trade. Click here to open Setup, enter your credentials, and restart the engine.
          </button>
        </div>
      )}

      {/* ── Tradelog view ──────────────────────────────────────────────────── */}
      {activeView === 'tradelog' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <TradelogPage availableAssets={availableAssets} />
          <Footer />
        </main>
      )}

      {/* ── Build a Viper view ──────────────────────────────────────────────── */}
      {activeView === 'vipers' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <ErrorBoundary label="Build a Viper">
            <BuildViperPage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Build a Raptor view ─────────────────────────────────────────────── */}
      {activeView === 'raptors' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          <ErrorBoundary label="Build a Raptor">
            <BuildRaptorPage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Helm view ──────────────────────────────────────────────────────── */}
      {activeView === 'helm' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <ErrorBoundary label="Helm">
            <HelmPage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Telemetry view ─────────────────────────────────────────────────── */}
      {activeView === 'telemetry' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <ErrorBoundary label="Telemetry">
            <ChunkBoundary name="Telemetry">
              <TelemetryPage availableAssets={availableAssets} venue={setupStatus?.venue} />
            </ChunkBoundary>
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Markets view ───────────────────────────────────────────────────── */}
      {activeView === 'markets' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <ErrorBoundary label="Markets">
            <ChunkBoundary name="Markets">
              <MarketsPage
                selectedId={focusedMarketId}
                onSelect={selectMarket}
                onOpenSquadron={(id) => navigate('main', id)}
                onTakeHelm={(m) => setHelmMarket(m)}
              />
            </ChunkBoundary>
          </ErrorBoundary>
          <TakeTheHelmModal
            isOpen={helmMarket !== null}
            initialMarket={helmMarket ?? undefined}
            onClose={() => setHelmMarket(null)}
            onDone={(squadronId) => { setHelmMarket(null); navigate('main', squadronId); }}
          />
          <Footer />
        </main>
      )}

      {/* ── AI Actions view ────────────────────────────────────────────────── */}
      {activeView === 'ai' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          {config?.ghost_mode && <GhostBanner ghost />}
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />
          <ErrorBoundary label="AI Actions">
            <AiActionsPage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Console view ───────────────────────────────────────────────────── */}
      {activeView === 'console' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          <ErrorBoundary label="Console">
            <ConsolePage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Setup view ─────────────────────────────────────────────────────── */}
      {activeView === 'setup' && (
        <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">
          <ErrorBoundary label="Setup">
            <SetupPage />
          </ErrorBoundary>
          <Footer />
        </main>
      )}

      {/* ── Main view ──────────────────────────────────────────────────────── */}
      {activeView === 'main' && (
      <main className="max-w-7xl mx-auto px-4 sm:px-6 py-6 space-y-6">

        {/* Ghost mode banner */}
        {config?.ghost_mode && <GhostBanner ghost />}
          <CommunityUpdatesBanner notices={communityUpdates?.notices} engine={communityUpdates?.engine} onOpen={() => navigate('vipers')} />
          <DrawdownHaltBanner halts={status?.trading_halts} ghost={config?.ghost_mode} />
          <VenueHaltBanner pause={status?.venue_trading_paused} />
          <DarkFeedBanner feeds={status?.dark_market_feeds} paused={!!status?.venue_trading_paused} />
          <StalledLoopBanner loops={status?.rotation_loops} />
          <OddsFeedBanner feed={status?.odds_feed} />
          <OtherOrdersNote orders={status?.other_orders} />

        {/* ── Portfolio Value Banner ─────────────────────────────────── */}
        <PortfolioValueBanner
          portfolio={portfolio}
          sessionPnl={pnlLoading || !latestSnap ? null : sessionPnl}
          windowStart={pnlLoading ? null : windowStart}
          ghostMode={config?.ghost_mode}
          isLoading={portfolioLoading}
          unreachable={!!portfolioError}
        />

        {/* ── Portfolio History Chart (CAG-level) ───────────────────────── */}
        {pnlLoading ? (
          <div className="card p-6 flex items-center justify-center h-64 text-gray-600 text-sm">
            Loading portfolio history…
          </div>
        ) : (
          <ChunkBoundary name="Portfolio history">
            <PnlChart
              data={pnl ?? []}
              loadError={!pnl && pnlError ? (pnlError instanceof Error ? pnlError.message : String(pnlError)) : undefined}
              startingBalance={startingBal}
              ghostMode={config?.ghost_mode}
              currentPortfolio={portfolio}
              trades={chartTrades}
              tradesTruncated={(allTrades?.truncated ?? false) || (chartPaper?.truncated ?? false)}
              openPositions={chartPositions}
              range={pnlRange}
              onRangeChange={changePnlRange}
              rangeHours={pnlHours}
              historyStart={pnlSpan?.first_ts ?? null}
            />
          </ChunkBoundary>
        )}

        {/* ── CAG-level stats ───────────────────────────────────────────── */}
        {/* Three cards, not four: an "Active Assets" card used to sit here
            showing `availableAssets.length`, which is the number of open SQLite
            shards. On Polymarket International those shards are BTC/ETH/SOL so
            it read as assets, but on Polymarket US and Kalshi they are market
            wings plus the venue's own default shard — so it reported 4 for a
            venue with three wings and no multi-asset ops at all. */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
          <StatCard
            label="Active Squadrons"
            value={squadronsUnknown || !squadrons ? '—' : String(squadrons.filter(s => s.state === 'PATROLLING' || s.state === 'DEPLOYED').length)}
            sub={squadronsError && !squadrons ? "couldn't load" : 'deployed + patrolling'}
          />
          {/* The engine's session figure: what this engine run has made since it
              started, which a deploy or watchdog restart resets to zero. The old
              caption was a percentage of the chart window's first collateral,
              a different clock from the numerator once the window can be a
              month, so the caption now names the clock instead. */}
          <StatCard
            label="Session P&L"
            value={sessionKnown ? fmt$(sessionPnl) : '—'}
            sub={!sessionKnown ? 'no snapshot yet' : sessionStartedLabel ? `since engine start ${sessionStartedLabel}` : 'since engine start'}
            valueClass={!sessionKnown ? '' : sessionPnl >= 0 ? 'text-green-400' : 'text-red-400'}
          />
          {/* [E88] Realized P&L over the chart window: booked trades only (open
              positions and transfers are the banner's), so it no longer resets
              on a restart the way Session P&L does. */}
          <StatCard
            label="Realized P&L"
            value={windowStats ? fmt$(windowStats.realized_pnl) : '—'}
            sub={!windowStats
              ? (windowStatsError ? "couldn't load" : 'loading')
              : `${windowStats.count} trade${windowStats.count === 1 ? '' : 's'} ${windowStart?.label ?? windowLabel(pnlRange, pnlHours, null)}`}
            valueClass={!windowStats ? '' : windowStats.realized_pnl >= 0 ? 'text-green-400' : 'text-red-400'}
          />
          <StatCard
            label="Total Squadrons"
            value={squadronsUnknown || !squadrons ? '—' : String(squadrons.length)}
            sub={squadronsError && !squadrons ? "couldn't load" : 'all states'}
          />
        </div>

        {/* Venue income ([E57]): paid by the venue per wallet, outside any
            trade, so it sits beside the cards rather than inside Session P&L
            or any viper's figures. Hidden on venues whose income is not read;
            "not read yet" rather than $0.00 before the first read ([B43]). */}
        {venueIncome?.supported && (
          <VenueIncomeLine income={venueIncome} />
        )}

        {/* ── LLM Advisor (summary strip — detail lives in AI Actions) ──── */}
        <LlmAdvisorCard
          recommendations={llmRecs ?? []}
          isLoading={llmLoading}
          loadError={!llmRecs && llmError ? (llmError instanceof Error ? llmError.message : String(llmError)) : undefined}
          advisorEnabled={status?.llm_advisor_enabled ?? true}
          health={status?.llm_advisor}
          pendingCount={pendingLlmCount}
          onGoToActions={() => navigate('ai')}
        />

        {/* ── CAG Squadron Registry ─────────────────────────────────────── */}
        <section>
          <div className="flex items-center justify-between mb-3">
            <p className="label-muted">Squadron Registry</p>
            <span className="text-xs text-gray-600 font-mono">
              Click a squadron to view details, raptors, vipers, and trades
            </span>
          </div>
          {squadronsError && !squadrons ? (
            <div className="card p-4 text-sm text-red-400">
              Couldn&apos;t load the squadron registry: {squadronsError instanceof Error ? squadronsError.message : String(squadronsError)}
            </div>
          ) : (
            <SquadronsPanel
              squadrons={squadrons ?? []}
              isLoading={squadronsLoading}
              onSquadronClick={handleSquadronClick}
            />
          )}
        </section>

        {/* ── Viper health rollup (per-squadron detail lives in drill-down) ── */}
        <ViperHealthStrip />

        {/* Footer */}
        <Footer />
      </main>
      )}
    </div>
  );
}
