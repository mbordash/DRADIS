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

import { useState, useMemo, useEffect, useCallback } from 'react';
import useSWR from 'swr';
import type { TradeRow, OpenPositionRow, TradeStats, PositionQuote, PaperTradeRow, TradelogWindow } from '@/lib/types';
import { getTradelogPage, getTradeStats, getOpenPositions, getPositionQuotes, downloadTradelogCsv } from '@/lib/api';
import { DEMO_MODE } from '@/lib/demo';
import { type PnlRange, PNL_RANGES, PNL_RANGE_STORE_KEY, isPnlRange } from '@/lib/pnlRange';
import { useShowSimulated } from '@/lib/simulated';
import RangeControl from './RangeControl';

// ── Types ─────────────────────────────────────────────────────────────────────

type LogStatus = 'launch' | 'inflight' | 'completed';

interface LogEntry {
  key:       string;
  ts:        Date;
  /**
   * Which database the row came from. A *storage* location, not a market
   * attribute — it holds an underlying symbol on the intl CLOB but a venue name
   * on Kalshi and US. Displayed as "Book", never as the asset. The real
   * attributes are `venue` / `marketClass` / `underlying` below.
   */
  shard:     string;
  venue:       string | null;
  marketClass: string | null;
  /** Null for markets with no underlying instrument (sports, politics). */
  underlying:  string | null;
  /** Round-trip venue fees. `pnl` is already net of these. Null if uncaptured. */
  fees:        number | null;
  status:    LogStatus;
  strategy:  string;
  market:    string;
  side:      string;
  entry:     number;
  curOrExit: number | null; // current_price for open; exit_price for completed
  priceAgeSecs: number | null; // seconds since the shown price was fetched (open rows only)
  priceIsLiveBid: boolean;    // true when the price is a live venue bid, not the stored mark
  /** The venue answered the live-quote poll for this position with its book (open rows only). */
  quoteSeen: boolean;
  /** Live best ask when the venue has one, for the "no bid" caption. */
  liveAsk: number | null;
  /** The venue has resolved this position's market at this price and has not
   *  paid it out yet. Nothing can be sold; Close Now is not offered. Null while
   *  the market is open or the venue has not said. */
  settledAt: number | null;
  shares:    number;
  pnl:       number | null; // realized for completed; unrealized for open
  reason:    string;
  /** A ghost row: instance ghost mode or a viper's shadow lane (GBoost,
   *  Anchor, Bookline). Simulated, not money, kept out of every money total. */
  ghost:     boolean;
  /** A script viper's paper trade: its own ledger, never an order. Simulated
   *  like a ghost row and shown as one ([E115]); the two differ only in
   *  which ledger recorded them, which the row's tooltip says. */
  paper:     boolean;
  /** [E130] A paper basket: one row for its legs, which it lists. `entry` is
   *  then the basket's whole cost and `shares` 1, so the P&L percent reads
   *  against what the basket cost. */
  basket?: { id: string; cost: number; legs: BasketLeg[] };
  /** Set only on Helm trades; links the row to the conviction behind it. */
  intentId?: number | null;
  /** Why the viper entered, in its own words at the order; null when it gave none. */
  entryReason?: string | null;
  chainAdopted: boolean;
  tokenId?:  string;        // for RTB on open positions
  rawPosition?: OpenPositionRow; // kept for RTB modal
}

/** [E130] One leg of a paper basket, as its expanded row lists it. */
interface BasketLeg {
  market: string;
  side: string;
  shares: number;
  entry: number;
  exit: number | null;
  pnl: number | null;
  closed: boolean;
  underlying: string | null;
}

// ── Helpers ───────────────────────────────────────────────────────────────────

const ASSET_COLOR: Record<string, string> = {
  btc: 'bg-orange-500/10 text-orange-300 border-orange-500/20',
  eth: 'bg-blue-500/10 text-blue-300 border-blue-500/20',
  sol: 'bg-purple-500/10 text-purple-300 border-purple-500/20',
  xrp: 'bg-slate-500/10 text-slate-300 border-slate-500/20',
  doge: 'bg-yellow-500/10 text-yellow-300 border-yellow-500/20',
};

const ASSET_EMOJI: Record<string, string> = { btc: '₿', eth: 'Ξ', sol: '◎', xrp: '✕', doge: 'Ð' };

const VENUE_LABEL: Record<string, string> = {
  'kalshi':          'Kalshi',
  'polymarket-us':   'Poly US',
  'polymarket-intl': 'Poly Intl',
};

const CLASS_EMOJI: Record<string, string> = {
  crypto: '₿', sports: '🏈', politics: '🏛', unknown: '◈',
};

/**
 * What to show for the market's subject. Crypto markets have an underlying
 * symbol; sports and politics genuinely do not, so they show their class
 * instead of an invented ticker.
 */
function subjectBadge(e: LogEntry): string {
  if (e.underlying)  return `${ASSET_EMOJI[e.underlying.toLowerCase()] ?? '◈'} ${e.underlying.toUpperCase()}`;
  if (e.marketClass) return `${CLASS_EMOJI[e.marketClass] ?? '◈'} ${e.marketClass.toUpperCase()}`;
  return '—';
}

const STATUS_META: Record<LogStatus, { icon: string; label: string; color: string }> = {
  launch:    { icon: '🚀', label: 'Launch',    color: 'text-blue-400' },
  inflight:  { icon: '✈️',  label: 'In-Flight', color: 'text-amber-400' },
  completed: { icon: '🎯', label: 'Completed', color: 'text-green-400' },
};

// A script keeps its own name: `Script:my_strategy` must not lose "Strategy".
function shortStrategy(s: string) { return s.startsWith('Script:') ? s : s.replace('Strategy', ''); }

function fmtTime(d: Date) {
  const date = d.toLocaleDateString('en-US', { month: '2-digit', day: '2-digit' });
  const time = d.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  return `${date} ${time}`;
}

function fmtPnl(n: number | null, prefix = true) {
  if (n === null) return <span className="text-gray-600">—</span>;
  // [B113] A loss keeps its minus: with '' for negatives and Math.abs, a
  // loss printed as "$0.1234" with only the color to mark it.
  const sign = n >= 0 ? '+' : '-';
  const cls  = n > 0 ? 'text-green-400' : n < 0 ? 'text-red-400' : 'text-gray-400';
  return <span className={cls}>{prefix ? `${sign}$${Math.abs(n).toFixed(4)}` : `${n >= 0 ? '+' : ''}$${n.toFixed(4)}`}</span>;
}

/** P&L as a percent of the capital put in at entry (entry price × shares). */
function fmtPnlPct(pnl: number | null, entry: number, shares: number) {
  const cost = entry * shares;
  if (pnl === null || !Number.isFinite(cost) || cost <= 0) return null;
  const pct = (pnl / cost) * 100;
  const cls = pct > 0 ? 'text-green-400' : pct < 0 ? 'text-red-400' : 'text-gray-400';
  return (
    <span
      className={`ml-1 text-[11px] font-normal ${cls}`}
      title={`P&L as a percent of the entry cost ($${cost.toFixed(4)} = ${entry.toFixed(4)} × ${shares.toFixed(2)} shares).`}
    >
      ({pct >= 0 ? '+' : ''}{pct.toFixed(1)}%)
    </span>
  );
}

function fmtUnrealized(entry: number, cur: number | null, shares: number) {
  if (cur === null) return null;
  return (cur - entry) * shares;
}

function truncate(s: string, n: number) {
  return s.length > n ? s.slice(0, n) + '…' : s;
}

/** A cell that shows the start of a long text and the whole of it on hover.
 *
 *  [E125] One click copies the whole text. The tooltip cannot be selected (it
 *  would flicker under the pointer), so a customer whose script writes a long
 *  loss reason had no way to lift it off the page: a copy of the cell gave the
 *  truncated start and nothing more. The cell says "copied" for a moment so the
 *  click is seen to have done something. */
/** Put `text` on the clipboard; true when something took it. The async
 *  clipboard needs a secure context (the AMI serves https; a LAN box on plain
 *  http has no `navigator.clipboard`), so a hidden textarea and the legacy
 *  copy command stand in before giving up. */
async function copyText(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard?.writeText) { await navigator.clipboard.writeText(text); return true; }
  } catch { /* fall through to the legacy path */ }
  try {
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand('copy');
    document.body.removeChild(ta);
    return ok;
  } catch {
    return false;
  }
}

function TipCell({ full, maxChars, className = '' }: { full: string; maxChars: number; className?: string }) {
  const [copied, setCopied] = useState(false);
  if (full.length <= maxChars) return <span className={className}>{full}</span>;
  const [failed, setFailed] = useState(false);
  const flash = (set: (v: boolean) => void) => { set(true); setTimeout(() => set(false), 1200); };
  const copy = async () => {
    if (await copyText(full)) flash(setCopied); else flash(setFailed);
  };
  return (
    <span className="relative group inline-block">
      <button
        type="button"
        onClick={copy}
        aria-label={`Copy: ${full}`}
        className={`border-b border-dotted border-gray-600 cursor-copy text-left ${className}`}
      >
        {copied ? <span className="text-teal-300">copied</span>
          : failed ? <span className="text-amber-400">copy unavailable</span>
          : truncate(full, maxChars)}
      </button>
      <span className="pointer-events-none select-none absolute z-50 bottom-full left-0 mb-1.5 w-max max-w-xs rounded-md px-2.5 py-1.5 bg-[#1e1e35] border border-[#2e2e4e] text-gray-200 text-[11px] font-mono leading-snug shadow-lg shadow-black/60 opacity-0 group-hover:opacity-100 transition-opacity duration-100 whitespace-pre-wrap break-words">
        {full}
        <span className="block mt-1 text-[10px] text-gray-500">click the cell to copy</span>
      </span>
    </span>
  );
}

// Convert API data → LogEntry array for one asset
function assetToEntries(
  shard: string,
  trades: TradeRow[],
  positions: OpenPositionRow[],
  /** Live venue quotes by token id. Empty until the first poll returns. */
  quoteByToken: Record<string, PositionQuote>,
): LogEntry[] {
  const entries: LogEntry[] = [];

  for (const t of trades) {
    entries.push({
      // Strategy and side too: two vipers' rows on one market can share an
      // instant (a hand-booked settlement stamped with its partner's time did
      // on 2026-12-17), and a repeated key let React show one in the other's
      // place once a strategy filter re-rendered the list.
      key:        `${shard}-completed-${t.ts}-${t.strategy}-${t.side}-${t.market}`,
      ts:         new Date(t.ts),
      shard,
      venue:       t.venue ?? null,
      marketClass: t.market_class ?? null,
      underlying:  t.underlying ?? null,
      fees:        t.fees != null ? parseFloat(t.fees) : null,
      status:     'completed',
      strategy:   t.strategy,
      market:     t.market,
      side:       t.side,
      entry:      parseFloat(t.entry_price),
      curOrExit:  parseFloat(t.exit_price),
      priceAgeSecs: null, // a completed trade's exit price is final, not a mark
      priceIsLiveBid: false,
      quoteSeen:  false,
      liveAsk:    null,
      settledAt:  null,
      shares:     parseFloat(t.shares),
      pnl:        parseFloat(t.pnl),
      reason:     t.reason,
      // Was hardcoded false, which told every viewer that every completed trade
      // was real money. Open positions were badged correctly from
      // `open_positions.ghost_mode` all along, so a customer stuck in simulation
      // saw ghost badges disappear the moment a trade closed — and a P&L ledger
      // that looked entirely real. Rows written before the column existed report
      // false, which is what they already displayed.
      ghost:      t.ghost ?? false,
      paper:      false,
      intentId:   t.intent_id ?? null,
      entryReason: t.entry_reason ?? null,
      chainAdopted: false,
    });
  }

  for (const p of positions) {
    const status: LogStatus = p.status === 'pending' ? 'launch' : 'inflight';
    const entry = parseFloat(p.entry_price);
    // Prefer the live bid: it is both fresher and the price a manual exit would
    // actually get. Fall back to the stored mark, which the age badge labels.
    const liveQuote = quoteByToken[p.token_id];
    const liveBid   = liveQuote?.bid ? parseFloat(liveQuote.bid) : null;
    const liveAsk   = liveQuote?.ask ? parseFloat(liveQuote.ask) : null;
    const cur   = liveBid ?? (p.current_price ? parseFloat(p.current_price) : null);
    const shares = parseFloat(p.shares);
    const unrealized = fmtUnrealized(entry, cur, shares);
    entries.push({
      key:         `${shard}-${status}-${p.ts}-${p.strategy}-${p.token_id}`,
      ts:          new Date(p.ts),
      shard,
      venue:       p.venue ?? null,
      marketClass: p.market_class ?? null,
      // Legacy rows and chain adoptions predating the filing columns keep the
      // old shard heuristic (the shard IS the underlying on the intl venue),
      // so their Subject does not regress to "—" after the upgrade. A row
      // that carries the column always wins — the heuristic mislabels every
      // non-intl shard.
      underlying:  p.underlying ?? (ASSET_EMOJI[shard] ? shard : null),
      fees:        null,
      status,
      strategy:    p.strategy,
      market:      p.market,
      side:        p.side,
      entry,
      curOrExit:   cur,
      priceIsLiveBid: liveBid !== null,
      // Only a venue answer counts: a failed or timed-out read also comes back
      // with empty sides, and that is "unknown", not "no bid".
      quoteSeen: liveQuote?.fetched === true,
      liveAsk,
      settledAt: liveQuote?.settled != null ? parseFloat(liveQuote.settled) : null,
      priceAgeSecs: liveBid !== null
        ? (liveQuote?.age_secs ?? null)
        : p.price_updated_at
          ? Math.max(0, Math.round((Date.now() - new Date(p.price_updated_at).getTime()) / 1000))
          : null,
      shares,
      pnl:         unrealized,
      reason:      '',
      ghost:       p.ghost_mode,
      paper:       false,
      chainAdopted: p.chain_adopted,
      tokenId:     p.token_id,
      rawPosition: p,
    });
  }

  return entries;
}

/** A shard's paper trades as log rows. An open one has no mark (the ledger
 *  keeps none), so its P&L reads as a dash rather than an invented figure. */
function paperToEntries(shard: string, rows: PaperTradeRow[]): LogEntry[] {
  const num = (x: string | null) => (x == null ? null : parseFloat(x));
  // [E130] A basket's legs become one row; single buys are their own rows.
  const baskets = new Map<string, PaperTradeRow[]>();
  const singles: PaperTradeRow[] = [];
  for (const r of rows) {
    if (r.basket_id) {
      const legs = baskets.get(r.basket_id) ?? [];
      legs.push(r);
      baskets.set(r.basket_id, legs);
    } else singles.push(r);
  }
  const basketEntries: LogEntry[] = [...baskets.entries()].map(([id, legRows]) => {
    legRows.sort((a, b) => (a.leg_index ?? 0) - (b.leg_index ?? 0));
    const legs: BasketLeg[] = legRows.map((r) => ({
      market: r.market, side: r.side, shares: parseFloat(r.shares), entry: parseFloat(r.entry_price),
      exit: num(r.exit_price), pnl: num(r.pnl), closed: r.closed_at != null, underlying: r.underlying ?? null,
    }));
    const closed = legs.every((l) => l.closed);
    const scored = closed && legs.every((l) => l.pnl != null);
    const cost = legRows.reduce((a, r) => a + parseFloat(r.entry_price) * parseFloat(r.shares) + parseFloat(r.entry_fee), 0);
    const fees = legRows.reduce((a, r) => a + parseFloat(r.entry_fee) + (num(r.exit_fee) ?? 0), 0);
    const first = legRows[0];
    return {
      key:         `${shard}-basket-${id}`,
      // Filed under its open, as the server pages it.
      ts:          new Date(first.opened_at),
      shard,
      venue:       first.venue ?? null,
      marketClass: first.market_class ?? null,
      underlying:  first.underlying ?? null,
      fees:        scored ? fees : null,
      status:      closed ? 'completed' : 'inflight',
      strategy:    `Script:${first.script}`,
      market:      legs.map((l) => `${l.side} ${l.market}`).join(' + '),
      side:        'BASKET',
      entry:       cost,
      curOrExit:   null,
      priceAgeSecs: null,
      priceIsLiveBid: false,
      quoteSeen:   false,
      liveAsk:     null,
      settledAt:   null,
      shares:      1,
      pnl:         scored ? legs.reduce((a, l) => a + (l.pnl ?? 0), 0) : null,
      reason:      closed ? (scored ? 'all legs settled' : 'a leg closed unscored') : '',
      ghost:       false,
      paper:       true,
      entryReason: first.entry_reason ?? null,
      chainAdopted: false,
      basket:      { id, cost, legs },
    } satisfies LogEntry;
  });
  return [...basketEntries, ...singles.map((r) => {
    const closed = r.closed_at != null;
    const fees = (num(r.entry_fee) ?? 0) + (num(r.exit_fee) ?? 0);
    return {
      key:         `${shard}-paper-${r.id}`,
      ts:          new Date(closed ? r.closed_at! : r.opened_at),
      shard,
      venue:       r.venue ?? null,
      marketClass: r.market_class ?? null,
      underlying:  r.underlying ?? null,
      // Only on a scored row: under an unscored row's dash, a fee line would
      // print a "gross" figure that never existed.
      fees:        closed && r.pnl != null ? fees : null,
      status:      closed ? 'completed' : 'inflight',
      strategy:    `Script:${r.script}`,
      market:      r.market,
      side:        r.side,
      entry:       parseFloat(r.entry_price),
      curOrExit:   closed ? num(r.exit_price) : null,
      priceAgeSecs: null,
      priceIsLiveBid: false,
      quoteSeen:   false,
      liveAsk:     null,
      settledAt:   null,
      shares:      parseFloat(r.shares),
      pnl:         closed ? num(r.pnl) : null,
      reason:      closed ? (r.exit_reason ?? '') : '',
      ghost:       false,
      paper:       true,
      entryReason: r.entry_reason ?? null,
      chainAdopted: false,
    } satisfies LogEntry;
  })];
}

// ── Sub-components ────────────────────────────────────────────────────────────

function FilterPill({
  label, active, onClick,
}: { label: string; active: boolean; onClick: () => void }) {
  return (
    <button
      onClick={onClick}
      className={[
        'text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors whitespace-nowrap',
        active
          ? 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300'
          : 'bg-[#13131f] border-[#1e1e32] text-gray-500 hover:border-gray-600 hover:text-gray-300',
      ].join(' ')}
    >
      {label}
    </button>
  );
}

/**
 * Top-of-page totals.
 *
 * `entries` is one page of a time window [E112], so completed-mission counts
 * and realized P&L come from `stats` — lifetime aggregates computed
 * server-side in SQL — rather than a reduce over what happens to be loaded.
 * Launches, in-flight, and unrealized P&L still come from `entries`: those
 * describe currently-open positions, which are never windowed or paged.
 */
/**
 * `unknown` carries why the figures are not known yet ("loading…" or a load
 * error). The cards then show dashes: a list that has not arrived is not an
 * empty ledger, and must not render as 0 missions and +$0.0000 ([B43]).
 */
function SummaryBar({ entries, stats, unknown }: {
  entries: LogEntry[]; stats: (TradeStats & { asset: string })[]; unknown: string | null;
}) {
  // Paper rows are a script's own ledger, not missions the account flew.
  const launches   = entries.filter(e => e.status === 'launch' && !e.paper).length;
  const inflight   = entries.filter(e => e.status === 'inflight' && !e.paper).length;
  const completedCount = stats.reduce((s, t) => s + t.count, 0);
  const realizedPnl    = stats.reduce((s, t) => s + t.realized_pnl, 0);
  // `stats` is already scoped to real rows server-side; keep the open side on
  // the same footing, so a simulated open position never pads the headline.
  const unrealized = entries
    .filter(e => e.status !== 'completed' && e.pnl !== null && !e.ghost && !e.paper)
    .reduce((s, e) => s + (e.pnl ?? 0), 0);

  const pnlTotal = realizedPnl + unrealized;
  const pnlColor = pnlTotal >= 0 ? 'text-green-400' : 'text-red-400';

  if (unknown) {
    const card = (label: string) => (
      <div key={label} className="card px-4 py-3 flex flex-col gap-1">
        <span className="label-muted">{label}</span>
        <span className="stat-value text-gray-500">—</span>
        <span className={`text-xs ${unknown === 'loading…' ? 'text-gray-500' : 'text-red-400'}`}>{unknown}</span>
      </div>
    );
    return (
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
        {['🚀 Viper Launches', '✈️ Missions In-Flight', '🎯 Completed Missions', 'Net P&L'].map(card)}
      </div>
    );
  }

  return (
    <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
      <div className="card px-4 py-3 flex flex-col gap-1">
        <span className="label-muted">🚀 Viper Launches</span>
        <span className="stat-value text-blue-400">{launches}</span>
        <span className="text-xs text-gray-500">pending fills</span>
      </div>
      <div className="card px-4 py-3 flex flex-col gap-1">
        <span className="label-muted">✈️ Missions In-Flight</span>
        <span className="stat-value text-amber-400">{inflight}</span>
        <span className="text-xs text-gray-500">confirmed open</span>
      </div>
      <div className="card px-4 py-3 flex flex-col gap-1">
        <span className="label-muted">🎯 Completed Missions</span>
        <span className="stat-value text-gray-200">{completedCount}</span>
        <span className={`text-xs ${realizedPnl >= 0 ? 'text-green-400' : 'text-red-400'}`}>
          {realizedPnl >= 0 ? '+' : ''}${realizedPnl.toFixed(4)} realized
        </span>
      </div>
      <div className="card px-4 py-3 flex flex-col gap-1">
        <span className="label-muted">Net P&L</span>
        <span className={`stat-value ${pnlColor}`}>
          {pnlTotal >= 0 ? '+' : ''}${pnlTotal.toFixed(4)}
        </span>
        <span className="text-xs text-gray-500">realized + unrealized</span>
      </div>
    </div>
  );
}

// ── RTB Modal ────────────────────────────────────────────────────────────────

function RtbModal({
  entry,
  onClose,
  onConfirm,
  loading,
}: {
  entry: LogEntry;
  onClose: () => void;
  onConfirm: () => void;
  loading: boolean;
}) {
  function isLong(side: string) {
    const s = side.toUpperCase();
    return s === 'YES' || s === 'UP' || s === 'BUY';
  }
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 backdrop-blur-sm">
      <div className="bg-[#13131f] border border-amber-500/30 rounded-lg shadow-2xl p-6 max-w-md w-full mx-4">
        <h3 className="text-lg font-semibold text-amber-400 mb-3 flex items-center gap-2">
          🎯 Close Now
        </h3>
        <div className="space-y-2 text-sm text-gray-300 mb-5">
          <p><strong className="text-white">Venue:</strong> {entry.venue ? (VENUE_LABEL[entry.venue] ?? entry.venue) : entry.shard.toUpperCase()}</p>
          <p><strong className="text-white">Subject:</strong> {subjectBadge(entry)}</p>
          <p><strong className="text-white">Market:</strong> {truncate(entry.market, 60)}</p>
          <p>
            <strong className="text-white">Side:</strong>{' '}
            <span className={isLong(entry.side) ? 'text-green-400' : 'text-red-400'}>{entry.side}</span>
          </p>
          <p><strong className="text-white">Shares:</strong> {entry.shares.toFixed(2)}</p>
          <div className="bg-orange-500/10 border border-orange-500/30 rounded p-3 mt-3">
            <p className="text-orange-300 font-semibold mb-1">⚠️ What this does:</p>
            <ul className="text-xs text-gray-400 space-y-1 list-disc list-inside">
              <li>Sells the <strong>whole position immediately</strong> at the live bid with a fill-or-kill market order (FAK)</li>
              <li>Venue taker fees apply</li>
              <li>The squadron keeps patrolling — this closes one position, it does not stand anything down</li>
              <li>Alternative: let the position settle naturally (no fees)</li>
            </ul>
          </div>
        </div>
        <div className="flex gap-3">
          <button
            onClick={onClose}
            disabled={loading}
            className="flex-1 px-4 py-2 rounded bg-gray-700 hover:bg-gray-600 text-white transition-colors disabled:opacity-50"
          >
            Cancel
          </button>
          <button
            onClick={onConfirm}
            disabled={loading}
            className="flex-1 px-4 py-2 rounded bg-orange-500 hover:bg-orange-600 text-white font-semibold transition-colors disabled:opacity-50"
          >
            {loading ? 'Closing…' : '🎯 Close Now'}
          </button>
        </div>
      </div>
    </div>
  );
}

// ── Main component ────────────────────────────────────────────────────────────

interface Props {
  availableAssets: string[];
}

/** Download the complete trade history (all assets) as one CSV — tax
 *  reporting / offline review. A trade record, not a tax document.
 *
 *  [E125] The file follows the Simulated choice: shown, the script vipers'
 *  closed paper rows ride along, labeled `paper` in the last column with their
 *  whole entry and exit reasons; hidden, the file is the trade ledger alone,
 *  as before. Ghost rows were always in the file and are now labeled. */
function ExportCsvButton({ assets, simulated }: { assets: string[]; simulated: boolean }) {
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState(false);

  const run = async () => {
    setBusy(true);
    setErr(false);
    try { await downloadTradelogCsv(assets, simulated); }
    catch { setErr(true); }
    finally { setBusy(false); }
  };

  return (
    <button
      onClick={run}
      disabled={busy}
      title={simulated
        ? "Download the complete trade history (all assets, all filters ignored) as CSV, with every script's closed paper rows labeled 'paper' in the last column and their whole reasons. Hide Simulated to export the money ledger alone. Not a tax document; cost-basis treatment is your accountant's call."
        : "Download the complete trade history (all assets, all filters ignored) as CSV: the money ledger, ghost rows labeled. Show Simulated to add the script vipers' paper rows. A trade record for tax prep or review — not a tax document; cost-basis treatment is your accountant's call."}
      className="px-2.5 py-1 rounded-lg text-xs font-mono border border-[#1e1e32] text-gray-500 hover:text-gray-300 hover:border-indigo-500/40 transition-colors disabled:opacity-40"
    >
      {busy ? 'Exporting…' : err ? '⚠ Export failed — retry' : simulated ? '⬇ Export CSV (+ simulated)' : '⬇ Export CSV'}
    </button>
  );
}

/** The filtered rows' money summary. Shown above the table and again below
 *  it, so the operator sees their cash performance without scrolling to the
 *  bottom of a long log. */
/** Lifetime realized figures for the active strategy/side filter, from the
 *  server ([E105]); null while no such filter is set or the read is pending. */
type FilterLifetime = { count: number; wins: number; losses: number; realized: number } | null;

function FilteredPnl({ open, window: w, windowLabel, edge, lifetime, showSim }: {
  /** The open rows in view (positions, and open paper rows): unrealized is theirs. */
  open: LogEntry[];
  /** Whether simulated rows are shown. Hidden, the server leaves paper out of
   *  the window's totals while ghost is still counted, so the one Simulated
   *  line would print a real ghost total beside a suppressed paper zero;
   *  hidden rows need no total, so the line goes with them. */
  showSim: boolean;
  /** The window's totals from the server, over every row in it under the same filters. */
  window: TradelogWindow;
  /** "over the last 24h" or "over everything recorded". */
  windowLabel: string;
  edge: 'border-t' | 'border-b'; lifetime: FilterLifetime;
}) {
  // Simulated rows (instance ghost mode, the GBoost and Anchor shadow
  // lanes, script vipers' paper trades) stay out of the money figures,
  // matching the lifetime cards above, which the server already scopes to
  // real rows. A live operator must never read a simulated loss as money
  // lost; a customer in ghost mode still gets their simulated running total
  // on its own line, labeled as such. [E112] Realized and the simulated
  // totals are the window's, computed on the server over every row in it,
  // so they do not change as the pages are turned; only Unrealized is read
  // from the rows in view, since the open book is never paged. [E115] Ghost
  // and paper are one Simulated line: both are "not money", and the split
  // by ledger is in its tooltip.
  const sum  = (xs: LogEntry[]) => xs.reduce((s, e) => s + (e.pnl ?? 0), 0);
  const realized   = w.real.realized;
  const unrealized = sum(open.filter(e => !e.ghost && !e.paper && e.pnl !== null));
  const net = realized + unrealized;
  const simulated = w.ghost.realized + w.paper.realized;
  const simRows = w.ghost.count + w.paper.closed;
  const signed = (x: number) => `${x >= 0 ? '+' : ''}$${x.toFixed(4)}`;
  return (
    <div className={`px-4 py-3 ${edge} border-[#1e1e32] flex flex-wrap gap-6 text-xs font-mono`}>
      <span className="text-gray-500" title={`Every real completed trade in the window ${windowLabel}, under the current filters: ${w.real.count} trades, ${w.real.wins}W/${w.real.losses}L, fees $${w.real.fees.toFixed(4)}. Not only the rows on this page.`}>
        Realized {windowLabel}: <span className={realized >= 0 ? 'text-green-400' : 'text-red-400'}>
          {realized >= 0 ? '+' : ''}${realized.toFixed(4)}
        </span>
        <span className="text-gray-600"> ({w.real.count} trades, {w.real.wins}W/{w.real.losses}L)</span>
      </span>
      <span className="text-gray-500">
        Unrealized: <span className={unrealized >= 0 ? 'text-green-400' : 'text-red-400'}>
          {unrealized >= 0 ? '+' : ''}${unrealized.toFixed(4)}
        </span>
      </span>
      <span className="text-gray-500">
        Net: <span className={`font-semibold ${net >= 0 ? 'text-green-400' : 'text-red-400'}`}>
          {net >= 0 ? '+' : ''}${net.toFixed(4)}
        </span>
      </span>
      {showSim && simRows > 0 && (
        <span
          className="text-gray-500"
          title={`Simulated rows closed in the window: no money moved; kept out of Realized, Unrealized and Net. `
            + `Ghost rows (instance ghost mode, a shadow lane): ${w.ghost.count}, ${signed(w.ghost.realized)}. `
            + `Script paper trades: ${w.paper.closed}, ${w.paper.wins}W/${w.paper.losses}L, ${signed(w.paper.realized)}.`}
        >
          Simulated: <span className="text-amber-400 opacity-80">{signed(simulated)}</span>
          <span className="text-gray-600"> ({simRows} {simRows === 1 ? 'row' : 'rows'}, not money)</span>
        </span>
      )}
      {lifetime && (
        <span
          className="text-gray-500"
          title="Every trade this strategy and side ever booked, from the ledger itself, not only the rows loaded here. Rows of the instance's current posture (real, or ghost when ghost mode is on), the same as the cards above; paper rows excluded."
        >
          Lifetime: <span className={`font-semibold ${lifetime.realized >= 0 ? 'text-green-400' : 'text-red-400'}`}>
            {lifetime.realized >= 0 ? '+' : ''}${lifetime.realized.toFixed(4)}
          </span>
          <span className="text-gray-600"> ({lifetime.count} trades, {lifetime.wins}W/{lifetime.losses}L)</span>
        </span>
      )}
    </div>
  );
}

/** Rows per page. The window is cut into pages on the server [E112]; the
 *  footer's totals cover the whole window whatever page is in view. */
const PAGE_ROWS = 100;

/** How the footer names the window: the picker's label for a fixed window,
 *  or everything recorded. */
function windowLabelOf(range: PnlRange): string {
  const def = PNL_RANGES.find(r => r.id === range);
  return def && def.hours !== null ? `over the last ${def.label}` : 'over everything recorded';
}

export default function TradelogPage({ availableAssets }: Props) {
  // ── Filters ──────────────────────────────────────────────────────────────────
  const [assetFilter,    setAssetFilter]    = useState<string>('all');
  const [statusFilter,   setStatusFilter]   = useState<string>('all');
  const [strategyFilter, setStrategyFilter] = useState<string>('all');
  const [sideFilter,     setSideFilter]     = useState<string>('all');
  // [E115] Simulated rows (ghost rows and script paper trades) under one
  // Show/Hide, remembered with the chart's markers: shown here by default,
  // so a viper's first paper trade appears where the operator looks for
  // trades; hidden in one press when a busy paper viper crowds the real ones.
  const [showSim,        setShowSim]        = useShowSimulated(true);
  // [E112] The time window, shared with the Portfolio Overview chart through
  // the same remembered choice (a convenience only; the rows never come from
  // storage). Every window is offered here: a window the ledger cannot fill
  // simply holds fewer rows, and the footer names the window either way.
  const [range, setRange] = useState<PnlRange>('24h');
  useEffect(() => {
    try {
      const saved = localStorage.getItem(PNL_RANGE_STORE_KEY);
      if (isPnlRange(saved)) setRange(saved);
    } catch { /* storage unavailable: keep the default */ }
  }, []);
  const changeRange = useCallback((r: PnlRange) => {
    setRange(r);
    try { localStorage.setItem(PNL_RANGE_STORE_KEY, r); } catch { /* ignore */ }
  }, []);
  const rangeHours = PNL_RANGES.find(r => r.id === range)?.hours ?? null;
  // Pages are cursors into the window: page N reads the rows older than
  // `stack[N-1]`, the last instant of page N-1. The stack is keyed by the
  // window and filters it was turned under, so any change of either reads as
  // an empty stack at once, with no request made against a stale cursor.
  const [cursorState, setCursorState] = useState<{ key: string; stack: string[] }>({ key: '', stack: [] });

  // ── RTB state ───────────────────────────────────────────────────────────────
  const [rtbEntry,   setRtbEntry]   = useState<LogEntry | null>(null);
  const [rtbLoading, setRtbLoading] = useState(false);

  // ── Fetch all assets in parallel ─────────────────────────────────────────────
  const assets = availableAssets.length > 0 ? availableAssets : ['btc', 'eth', 'sol', 'xrp', 'doge'];

  const sideParam = sideFilter === 'all' ? undefined : sideFilter.toLowerCase();
  const assetParam = assetFilter === 'all' ? undefined : assetFilter;
  // [E112] The strategy pill shows a short name; the server needs the exact
  // ledger strings. The window's facet list is the authority: every name in
  // it that shortens to the pill is sent (the server computes the facets
  // without the strategy filter, so the list does not depend on this choice).
  // Before the first answer, or for a name the window no longer holds, invert
  // the short form: the raw name for scripts, the raw name plus "Strategy"
  // for built-ins. An adopted holding is labeled `ChainAdopted` with no
  // suffix, which is why the facets come first.
  const [facets, setFacets] = useState<string[]>([]);
  const filterStrategies = useMemo(() => {
    if (strategyFilter === 'all') return [] as string[];
    const fromFacets = facets.filter(n => shortStrategy(n) === strategyFilter).sort();
    if (fromFacets.length > 0) return fromFacets;
    return [strategyFilter.startsWith('Script:') ? strategyFilter : `${strategyFilter}Strategy`];
  }, [facets, strategyFilter]);
  const filterKey = [range, assetFilter, filterStrategies.join(','), sideFilter, showSim ? 's' : '-'].join('|');
  const cursors = cursorState.key === filterKey ? cursorState.stack : [];
  const before = cursors.length > 0 ? cursors[cursors.length - 1] : null;

  const { data: pageData, isLoading: pageLoading, error: pageError } = useSWR(
    ['tradelog-page', filterKey, before ?? ''],
    () => getTradelogPage({ hours: rangeHours, asset: assetParam, strategies: filterStrategies, side: sideParam, paper: showSim, limit: PAGE_ROWS, before }),
    { refreshInterval: 15_000, keepPreviousData: true },
  );
  useEffect(() => { if (pageData) setFacets(pageData.strategies); }, [pageData]);
  const pageRows = pageData?.rows ?? [];
  const windowTotals: TradelogWindow | null = pageData?.window ?? null;

  // [E105] Lifetime figures for the active strategy/side filter, from the
  // ledger, beside the window's own.
  const lifetimeStrategies = filterStrategies;
  const lifetimeWanted = strategyFilter !== 'all' || sideFilter !== 'all';
  const lifetimeAssets = assetFilter === 'all' ? assets : assets.filter(a => a === assetFilter);
  const { data: lifetimeData } = useSWR(
    lifetimeWanted ? ['tradelog-filter-lifetime', lifetimeAssets.join(','), lifetimeStrategies.join('|'), sideFilter] : null,
    async () => {
      const side = sideFilter === 'all' ? undefined : sideFilter.toLowerCase();
      // Side-only filter: one unfiltered-by-strategy read per coin.
      const strategies = strategyFilter === 'all' ? [undefined] : lifetimeStrategies;
      const reads = await Promise.all(lifetimeAssets.flatMap(a =>
        strategies.map(st => getTradeStats(a, undefined, { strategy: st, side }))));
      return reads.reduce<NonNullable<FilterLifetime>>(
        (acc, t) => ({ count: acc.count + t.count, wins: acc.wins + t.wins, losses: acc.losses + t.losses, realized: acc.realized + t.realized_pnl }),
        { count: 0, wins: 0, losses: 0, realized: 0 },
      );
    },
    { refreshInterval: 15_000 },
  );
  const filterLifetime: FilterLifetime = lifetimeWanted ? (lifetimeData ?? null) : null;


  // Lifetime totals per asset for the summary cards. Kept separate from the
  // trade list above, which stays a bounded window for display.
  const { data: statsData, isLoading: statsLoading, error: statsError } = useSWR(
    ['tradelog-stats', assets.join(',')],
    async () => Promise.all(assets.map(a => getTradeStats(a).then(t => ({ asset: a, ...t })))),
    { refreshInterval: 15_000 },
  );

  const { data: positionsData, isLoading: positionsLoading, error: positionsError } = useSWR(
    ['tradelog-positions', assets.join(',')],
    async () => {
      const results = await Promise.all(assets.map(a => getOpenPositions(a).then(rows => rows.map(r => ({ asset: a, ...r })))));
      return results.flat();
    },
    { refreshInterval: 15_000 },
  );

  const allStats = statsData ?? [];
  const allPositions = positionsData ?? [];

  // Why the summary's figures are not known, or null when they are. A failed
  // refresh with the last good data still cached is not "unknown": SWR keeps
  // that data, and the list below keeps showing it, so only a read that has
  // never succeeded blanks the cards.
  const loadErr = (!pageData && pageError) || (!statsData && statsError) || (!positionsData && positionsError);
  // A page turn or a filter change keeps the previous page while the next
  // loads, so the cards blank only until the first page has ever arrived.
  const summaryUnknown: string | null =
    (pageLoading && !pageData) || statsLoading || positionsLoading ? 'loading…'
      : loadErr ? `couldn't load: ${loadErr instanceof Error ? loadErr.message : String(loadErr)}`
      : null;

  // Live venue quotes for open positions, polled far faster than the rows.
  //
  // The row's own `current_price` is refreshed by a 300s chain-sync sweep, which
  // is fine for a glance and useless for deciding whether to close a position by
  // hand. This asks the venue directly and shows the BID, because that is what a
  // manual exit sells into. Only polls while positions are actually open.
  //
  // `fresh` is threaded through the fetcher rather than captured from state so a
  // press cannot race the poll into serving a cached read: the flag travels with
  // the request that the press initiated.
  const { data: quotes = [], mutate: mutateQuotes } = useSWR(
    allPositions.length > 0 ? ['tradelog-quotes', assets.join(',')] : null,
    async () => {
      const results = await Promise.allSettled(assets.map(a => getPositionQuotes(a)));
      return results.flatMap(r => (r.status === 'fulfilled' ? r.value : []));
    },
    { refreshInterval: 4_000 },
  );

  // Manual refresh: bypass the server's quote cache and repaint from the venue.
  //
  // The 4s poll is paced for a dashboard left open; an operator deciding whether
  // to call RTB on a position wants the book as of the moment they ask. Disabled
  // with nothing open, because there would be no quote to fetch.
  const [refreshing, setRefreshing] = useState(false);
  const quotesRefreshable = allPositions.length > 0;
  async function refreshQuotes() {
    if (refreshing || !quotesRefreshable) return;
    setRefreshing(true);
    try {
      await mutateQuotes(async () => {
        const results = await Promise.allSettled(assets.map(a => getPositionQuotes(a, true)));
        return results.flatMap(r => (r.status === 'fulfilled' ? r.value : []));
      }, { revalidate: false });
    } finally {
      setRefreshing(false);
    }
  }

  const quoteByToken = useMemo(() => {
    const m: Record<string, PositionQuote> = {};
    for (const q of quotes) m[q.token_id] = q;
    return m;
  }, [quotes]);

  const isLoading = (pageLoading && !pageData) || positionsLoading;

  // ── Build unified log ────────────────────────────────────────────────────────
  // [E112] One page of the window's completed rows (real trades and paper
  // rows, as the server merged them), plus every open position, which is the
  // live book and never paged.
  const allEntries = useMemo((): LogEntry[] => {
    const byAsset: Record<string, { trades: TradeRow[]; positions: OpenPositionRow[]; paper: PaperTradeRow[] }> = {};
    const bucket = (a: string) => (byAsset[a] ??= { trades: [], positions: [], paper: [] });
    for (const a of assets) bucket(a);
    for (const r of pageRows) {
      if (r.kind === 'trade') { const { kind: _k, asset, sort_ts: _s, ...row } = r; bucket(asset).trades.push(row); }
      else { const { kind: _k, asset, sort_ts: _s, ...row } = r; bucket(asset).paper.push(row); }
    }
    for (const p of allPositions as (OpenPositionRow & { asset: string })[]) {
      const { asset, ...row } = p;
      bucket(asset).positions.push(row);
    }
    const entries: LogEntry[] = [];
    for (const [a, b] of Object.entries(byAsset)) {
      entries.push(...assetToEntries(a, b.trades, b.positions, quoteByToken));
      entries.push(...paperToEntries(a, b.paper));
    }
    entries.sort((a, b) => b.ts.getTime() - a.ts.getTime());
    return entries;
  }, [pageRows, allPositions, assets, quoteByToken]);

  // ── Derived filter options ──────────────────────────────────────────────────
  // [E112] Every strategy with a row in the window, from the server, plus
  // the open positions' own; not only the page in view.
  const strategies = useMemo(() => {
    const set = new Set<string>();
    for (const name of pageData?.strategies ?? []) set.add(shortStrategy(name));
    // Hidden, a simulated row (ghost trade, shadow-lane or ghost open
    // position, paper row) offers no pill: it could only filter to nothing.
    for (const e of allEntries) if (showSim || !(e.ghost || e.paper)) set.add(shortStrategy(e.strategy));
    return ['all', ...Array.from(set).sort()];
  }, [pageData, allEntries, showSim]);
  // A selected strategy whose pill went away (Simulated hidden while it was
  // picked, its only rows simulated) would filter the log to nothing with no
  // pill lit: fall back to All once the page for the current choice is in.
  useEffect(() => {
    if (strategyFilter !== 'all' && pageData && !pageLoading && !strategies.includes(strategyFilter)) {
      setStrategyFilter('all');
    }
  }, [strategyFilter, strategies, pageData, pageLoading]);

  // ── Apply filters ────────────────────────────────────────────────────────────
  const filtered = useMemo(() => {
    return allEntries.filter(e => {
      if (assetFilter    !== 'all' && e.shard                        !== assetFilter)    return false;
      if (statusFilter   !== 'all' && e.status                       !== statusFilter)   return false;
      if (strategyFilter !== 'all' && shortStrategy(e.strategy)      !== strategyFilter) return false;
      if (sideFilter     !== 'all' && e.side.toUpperCase()           !== sideFilter)     return false;
      // Paper rows are left out server-side (`paper=false`); ghost rows come
      // with the real ones and are dropped here, so a page may run a few
      // rows short while hidden. Ghost rows are rare enough for that.
      if (!showSim && (e.paper || e.ghost)) return false;
      return true;
    });
  }, [allEntries, assetFilter, statusFilter, strategyFilter, sideFilter, showSim]);
  // Simulated rows in the window (ghost rows, and paper rows closed and open),
  // from the server's totals, for the pill's count. The pill itself is
  // offered whenever any script has a paper row in the window (the facets say
  // so, whatever the other filters and whether paper is shown) or a ghost row
  // is in it, so it never vanishes under a filter.
  const simCount = windowTotals ? windowTotals.ghost.count + windowTotals.paper.closed + windowTotals.paper.open : 0;
  const simKnown = facets.some(n => n.startsWith('Script:')) || (windowTotals?.ghost.count ?? 0) > 0;
  const openEntries = useMemo(() => filtered.filter(e => e.status !== 'completed'), [filtered]);
  const windowLabel = windowLabelOf(range);
  const windowRows = windowTotals
    ? windowTotals.real.count + windowTotals.ghost.count + windowTotals.paper.closed + windowTotals.paper.open
    : null;
  const pageIndex = cursors.length + 1;
  const hasOlder = !!pageData?.next_before;

  // ── RTB handler ──────────────────────────────────────────────────────────────
  const handleRtbConfirm = async () => {
    if (DEMO_MODE) return;
    if (!rtbEntry?.rawPosition) return;
    setRtbLoading(true);
    try {
      const res = await fetch('/api/positions/manual-exit', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          token_id:          rtbEntry.rawPosition.token_id,
          // The API's `asset` field is the shard/pool selector, not a market
          // attribute — keep sending the shard under its wire name.
          asset:             rtbEntry.shard,
          strategy:          rtbEntry.rawPosition.strategy,
          market:            rtbEntry.rawPosition.market,
          side:              rtbEntry.rawPosition.side,
          current_bid:       '0.5',
          verifying_contract: '0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E',
        }),
      });
      if (!res.ok) {
        // Carry the status: a route that does not exist answers 405 with an
        // empty body, and "Close Now failed: " with nothing after the colon is
        // what the operator saw for a week on Kalshi [B73].
        const text = (await res.text()).trim();
        alert(`Close Now failed (HTTP ${res.status}): ${text || 'the engine gave no detail'}`);
      } else {
        // The engine answers with what happened, not what was asked: a partial
        // fill (possible only where the venue rounds the size) leaves shares
        // open and managed, and the operator should hear that.
        const body = await res.json().catch(() => null);
        alert(body?.status === 'partial'
          ? `Partially closed: ${body.filled_shares} sold, ${body.remaining_shares} still open and managed. Refreshing…`
          : 'Position closed! Refreshing…');
        window.location.reload();
      }
    } catch (err) {
      alert(`Close Now error: ${err}`);
    } finally {
      setRtbLoading(false);
      setRtbEntry(null);
    }
  };

  // ── Render ────────────────────────────────────────────────────────────────────
  return (
    <div className="space-y-5">

      {/* ── Summary stats ────────────────────────────────────────────────────── */}
      <SummaryBar
        entries={assetFilter === 'all' ? allEntries : allEntries.filter(e => e.shard === assetFilter)}
        stats={assetFilter === 'all' ? allStats : allStats.filter(s => s.asset === assetFilter)}
        unknown={summaryUnknown}
      />

      {/* ── Filters ──────────────────────────────────────────────────────────── */}
      <div className="card px-4 py-3 space-y-3">
        <div className="flex flex-wrap items-center gap-2">
          {/* Window [E112]: the same control and the same remembered choice as the Portfolio Overview chart */}
          <span
            className="text-xs text-gray-500 font-mono mr-1 cursor-help"
            title="Completed trades and paper rows from this long ago to now, newest first, a page at a time. The footer's totals cover the whole window. Open positions are always shown; a script's open paper row shows while it opened inside the window. Shared with the Portfolio Overview chart."
          >Window:</span>
          <RangeControl range={range} onChange={changeRange} ariaLabel="Trade Log window" />
          <span className="text-xs text-gray-500 font-mono ml-4 mr-1" />
          {/* Asset */}
          <span
            className="text-xs text-gray-500 font-mono mr-1 cursor-help"
            title="Which database the rows come from. On the intl venue this is the underlying asset; on Kalshi and US it is the venue."
          >Book:</span>
          <FilterPill label="All"         active={assetFilter === 'all'} onClick={() => setAssetFilter('all')} />
          {assets.map(a => (
            <FilterPill
              key={a}
              label={`${ASSET_EMOJI[a] ?? '◈'} ${a.toUpperCase()}`}
              active={assetFilter === a}
              onClick={() => setAssetFilter(a)}
            />
          ))}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {/* Status */}
          <span className="text-xs text-gray-500 font-mono mr-1">Status:</span>
          {[
            { v: 'all',       label: 'All' },
            { v: 'launch',    label: '🚀 Launches' },
            { v: 'inflight',  label: '✈️ In-Flight' },
            { v: 'completed', label: '🎯 Completed' },
          ].map(({ v, label }) => (
            <FilterPill key={v} label={label} active={statusFilter === v} onClick={() => setStatusFilter(v)} />
          ))}

          {/* Side */}
          <span className="text-xs text-gray-500 font-mono ml-4 mr-1">Side:</span>
          {['all', 'YES', 'NO'].map(s => (
            <FilterPill key={s} label={s === 'all' ? 'All' : s} active={sideFilter === s} onClick={() => setSideFilter(s)} />
          ))}

          {/* Simulated rows: only when there are any in the window. The same
              choice hides their markers on the Portfolio Overview chart. */}
          {simKnown && (
            <>
              <span className="text-xs text-gray-500 font-mono ml-4 mr-1"
                    title="Ghost rows (instance ghost mode, or a viper's shadow lane) and script vipers' paper trades. Not money. One choice for this log and the chart's markers.">Simulated:</span>
              {/* The count only while shown: hidden, the server's window total
                  leaves paper out, so the number would be the ghost rows alone. */}
              <FilterPill label={showSim && simCount > 0 ? `Show (${simCount})` : 'Show'} active={showSim} onClick={() => setShowSim(true)} />
              <FilterPill label="Hide" active={!showSim} onClick={() => setShowSim(false)} />
            </>
          )}
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {/* Strategy */}
          <span className="text-xs text-gray-500 font-mono mr-1">Strategy:</span>
          {strategies.map(s => (
            <FilterPill
              key={s}
              label={s === 'all' ? 'All' : s}
              active={strategyFilter === s}
              onClick={() => setStrategyFilter(s)}
            />
          ))}
        </div>
      </div>

      {/* ── Table ────────────────────────────────────────────────────────────── */}
      <div className="card overflow-hidden">
        <div className="px-4 pt-3 pb-2 flex items-center justify-between">
          <div className="flex items-center gap-2">
            <span className="text-indigo-400 text-base">📋</span>
            <p className="label-muted">Mission Tradelog</p>
          </div>
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={refreshQuotes}
              disabled={refreshing || !quotesRefreshable}
              title={
                quotesRefreshable
                  ? 'Refresh live bid/ask for open positions, bypassing the server quote cache'
                  : 'No open positions to refresh'
              }
              aria-label="Refresh live quotes"
              className="text-xs font-mono text-gray-500 hover:text-indigo-400 disabled:opacity-40 disabled:hover:text-gray-500 transition-colors"
            >
              <span className={refreshing ? 'inline-block animate-spin' : 'inline-block'}>⟳</span>
              <span className="ml-1">{refreshing ? 'Refreshing…' : 'Refresh quotes'}</span>
            </button>
            <ExportCsvButton assets={assets} simulated={showSim} />
            <span className="text-xs font-mono text-gray-600" title="Rows on this page: one page of the window's completed rows, plus every open position.">
              {isLoading ? 'Loading…' : `${filtered.length} rows on page ${pageIndex}`}
              {windowRows !== null && !isLoading && ` · ${windowRows} in the window`}
            </span>
          </div>
        </div>

        {/* Filtered P&L header: the footer's summary, so it is visible without scrolling */}
        {!isLoading && windowTotals && <FilteredPnl open={openEntries} window={windowTotals} windowLabel={windowLabel} edge="border-b" lifetime={filterLifetime} showSim={showSim} />}

        {isLoading ? (
          <div className="flex items-center justify-center h-40 text-gray-600 text-sm">
            Loading tradelog across all assets…
          </div>
        ) : filtered.length === 0 ? (
          <div className="flex items-center justify-center h-40 text-gray-600 text-sm">
            {pageIndex > 1 ? 'No rows on this page.' : `No rows ${windowLabel} match the current filters.`}
          </div>
        ) : (
          // `isolate`: the pinned first and last columns use z-index to stay
          // above the scrolling cells; scoping that to the table keeps them
          // under the page's sticky top header (z-10) when the page scrolls.
          <div className="overflow-x-auto isolate">
            <table className="w-full text-xs font-mono border-separate border-spacing-0 [&_td]:border-b [&_td]:border-[#1e1e32] [&_th]:border-b [&_th]:border-[#1e1e32]">
              <thead>
                <tr>
                  {/* Time is pinned left so a horizontally scrolled row stays
                      identifiable; Actions is pinned right because RTB closes a
                      live position and must never be scrolled out of reach. */}
                  <th className="sticky left-0 z-20 bg-[#13131f] px-3 py-2 text-left text-gray-500 font-normal whitespace-nowrap">
                    Time
                  </th>
                  {['Venue', 'Status', 'Strategy', 'Market', 'Size @ Entry → Exit', 'P&L', 'Reason / Mode'].map(h => (
                    <th key={h} className="px-3 py-2 text-left text-gray-500 font-normal whitespace-nowrap">
                      {h}
                    </th>
                  ))}
                  <th className="sticky right-0 z-20 bg-[#13131f] border-l border-[#1e1e32] px-3 py-2 text-left text-gray-500 font-normal whitespace-nowrap">
                    Actions
                  </th>
                </tr>
              </thead>
              <tbody>
                {filtered.map(e => {
                  const isLong   = ['YES', 'UP', 'BUY'].includes(e.side.toUpperCase());
                  const sm       = STATUS_META[e.status];
                  const assetCls = ASSET_COLOR[(e.underlying ?? '').toLowerCase()] ?? 'bg-gray-500/10 text-gray-300 border-gray-500/20';
                  const isOpen   = e.status !== 'completed';

                  return (
                    <tr
                      key={e.key}
                      className={[
                        'group hover:bg-[#1a1a2e] transition-colors',
                        e.status === 'launch'   ? 'opacity-70' : '',
                      ].join(' ')}
                    >
                      {/* Time — pinned left */}
                      <td className="sticky left-0 z-10 bg-[#13131f] group-hover:bg-[#1a1a2e] transition-colors px-3 py-2 text-gray-400 whitespace-nowrap">
                        {e.chainAdopted
                          ? <span className="text-amber-500/80 cursor-help" title="Re-adopted from on-chain wallet">⛓ adopted</span>
                          : fmtTime(e.ts)
                        }
                      </td>

                      {/* Venue */}
                      <td className="px-3 py-2 whitespace-nowrap">
                        <span className="inline-block px-1.5 py-0.5 text-[10px] font-bold rounded border bg-slate-500/10 text-slate-300 border-slate-500/20">
                          {e.venue ? (VENUE_LABEL[e.venue] ?? e.venue) : '—'}
                        </span>
                      </td>

                      {/* Status */}
                      <td className={`px-3 py-2 whitespace-nowrap ${sm.color}`}>
                        {sm.icon} {sm.label}
                      </td>

                      {/* Strategy */}
                      <td className="px-3 py-2 text-gray-300 whitespace-nowrap">
                        {shortStrategy(e.strategy)}
                      </td>

                      {/* Market, prefixed with the asset. The Subject column was
                          folded in here rather than dropped: it duplicates the
                          asset filter pills only while a filter is applied, and
                          on "All" it is the sole thing identifying the row. */}
                      <td className="px-3 py-2 text-gray-400 max-w-[190px]">
                        <span
                          className={`mr-1.5 inline-block px-1 py-0.5 text-[9px] font-bold rounded border align-middle ${assetCls}`}
                          title="Subject"
                        >
                          {subjectBadge(e)}
                        </span>
                        <TipCell full={e.market} maxChars={24} />
                      </td>

                      {/* Entry → Exit. Side rides along as a LABEL plus color,
                          never color alone, so it survives a mono display. */}
                      <td className="px-3 py-2 whitespace-nowrap">
                        {e.basket ? (
                          /* [E130] A paper basket: its cost, and its legs folded. */
                          <details>
                            <summary className="cursor-pointer list-none">
                              <span className="mr-1.5 text-[10px] font-bold text-sky-300"
                                    title="A paper basket: several legs on different markets, bought together and held to settlement as one position. Paper fills every leg at once at the touch; a live basket is sent leg by leg and can leave a leg unfilled.">
                                BASKET
                              </span>
                              <span className="text-gray-500">{e.basket.legs.length} legs</span>
                              <span className="mx-1 text-gray-600">·</span>
                              <span className="text-gray-300" title="What the basket cost: every leg's price times shares, plus its fee.">${e.basket.cost.toFixed(2)}</span>
                              <span className="ml-1 text-[10px] text-gray-600">▾</span>
                            </summary>
                            <ul className="mt-1 space-y-0.5 text-[10px] text-gray-400">
                              {e.basket.legs.map((l, i) => (
                                <li key={i}>
                                  <span className={['YES', 'UP'].includes(l.side.toUpperCase()) ? 'text-green-400' : 'text-red-400'}>{l.side}</span>
                                  {' '}{l.shares} @ {l.entry.toFixed(4)}
                                  {' → '}{l.exit != null ? l.exit.toFixed(4) : l.closed ? 'unscored' : 'open'}
                                  {l.pnl != null && <span className={l.pnl >= 0 ? 'text-green-400' : 'text-red-400'}> {l.pnl >= 0 ? '+' : ''}{l.pnl.toFixed(4)}</span>}
                                  <span className="text-gray-600"> {l.underlying ? `${l.underlying.toUpperCase()} · ` : ''}{l.market}</span>
                                </li>
                              ))}
                            </ul>
                          </details>
                        ) : <>
                        <span className={`mr-1.5 text-[10px] font-bold ${isLong ? 'text-green-400' : 'text-red-400'}`}>
                          {e.side}
                        </span>
                        {/* Size rides with the price it was filled at — one
                            execution, one cell. Kept muted so the price journey
                            stays the thing the eye lands on. */}
                        <span className="text-gray-500" title={`${e.shares} shares`}>
                          {e.shares.toFixed(2)}
                        </span>
                        <span className="mx-1 text-gray-600">@</span>
                        <span className="text-gray-300">{e.entry.toFixed(4)}</span>
                        <span className="mx-1 text-gray-600">→</span>
                        {isOpen && e.settledAt !== null ? (
                          /* The market is over and the venue has decided it, but the
                             payout has not landed: Kalshi holds an hourly market for 30
                             minutes after it is determined, and the position stays on
                             the books until then. Ahead of the stored mark, which a row
                             marked before the close still carries. "no bid, no ask" here
                             read as an unfilled order (2026-11-28, an Anchor hold). */
                          <span
                            className="text-amber-400/80 text-[10px]"
                            title="The venue has resolved this market and will pay the position out shortly; the trade is booked when the payout lands. Nothing can be sold and nothing is stuck."
                          >
                            {`settled at ${e.settledAt.toFixed(2)} · payout pending`}
                          </span>
                        ) : e.curOrExit !== null ? (() => {
                          const delta = e.curOrExit - e.entry;
                          const color = delta > 0 ? 'text-green-400' : delta < 0 ? 'text-red-400' : 'text-gray-300';
                          return (
                            <span
                              className={color}
                              title={
                                !isOpen
                                  ? 'Exit price'
                                  : e.priceIsLiveBid
                                    ? `Live best bid from the venue (${e.priceAgeSecs === null ? "age unknown" : `${e.priceAgeSecs}s old`}). This is what a manual exit would sell into.`
                                    : e.priceAgeSecs === null
                                      ? 'Stored mark price; refresh time unknown'
                                      : `Stored mark price, ${e.priceAgeSecs}s old. Refreshed on a 300s sweep, so it can lag the live book.`
                              }
                            >
                              {e.curOrExit.toFixed(4)}
                              {isOpen && delta !== 0 && (
                                <span className="ml-1 opacity-60 text-[10px]">
                                  {delta > 0 ? '▲' : '▼'}
                                </span>
                              )}
                              {/* Age of the mark, shown whenever it is old enough
                                  to matter. A stale price that LOOKS live is what
                                  makes an operator mistime a manual exit. */}
                              {/* A live bid is the number a manual exit gets, so
                                  say so. Anything else is a stored mark that can
                                  be minutes behind the book, and the operator
                                  needs to see which one they are looking at. */}
                              {isOpen && e.priceIsLiveBid && (
                                <span className="ml-1 text-[10px] text-emerald-400/70">
                                  {/* Age inline, not just in the tooltip. The
                                      quote TTL is operator-tunable up to 300s,
                                      so "bid" alone could label a five-minute-old
                                      number — the same trap the amber mark badge
                                      exists to avoid. */}
                                  {(e.priceAgeSecs ?? 0) > 0 ? `bid ${e.priceAgeSecs}s` : 'bid'}
                                </span>
                              )}
                              {isOpen && !e.priceIsLiveBid && e.priceAgeSecs !== null && e.priceAgeSecs >= 45 && (
                                <span className="ml-1 text-[10px] text-amber-400/80">
                                  {e.priceAgeSecs >= 90
                                    ? `mark ${Math.round(e.priceAgeSecs / 60)}m old`
                                    : `mark ${e.priceAgeSecs}s old`}
                                </span>
                              )}
                              {isOpen && !e.priceIsLiveBid && e.priceAgeSecs === null && (
                                <span className="ml-1 text-[10px] text-amber-400/80">mark, age unknown</span>
                              )}
                            </span>
                          );
                        })() : isOpen && e.quoteSeen ? (
                          /* The venue answered and has no bid: the position cannot be
                             sold right now and settles at close. A dash here read as a
                             stuck trade (2026-10-23, a losing Anchor hold whose YES side
                             had no bidders for its last eleven minutes). */
                          <span
                            className="text-amber-400/80 text-[10px]"
                            title="The venue's book has no bid for this position, so there is no price a sale could execute at. The position settles at the market close. Nothing is stuck."
                          >
                            {e.liveAsk !== null ? `no bid · ask ${e.liveAsk.toFixed(4)}` : 'no bid, no ask'}
                          </span>
                        ) : <span className="text-gray-600">—</span>}
                        </>}
                      </td>

                      {/* P&L, with fees folded in beneath it. The two belong
                          together: the headline figure is already NET of the
                          fee, so showing them apart invites double-counting. */}
                      <td className="px-3 py-2 font-semibold whitespace-nowrap">
                        <div>
                          {isOpen && e.curOrExit === null
                            ? (e.quoteSeen
                                ? <span className="text-amber-400/80 text-[10px]" title="Unrealized P&L needs a bid to mark against; the book has none. The position settles at close.">no bid</span>
                                : <span className="text-gray-600">—</span>)
                            : <>{fmtPnl(e.pnl)}{fmtPnlPct(e.pnl, e.entry, e.shares)}</>
                          }
                          {isOpen && e.pnl !== null && (
                            <span className="ml-1 text-[10px] font-normal text-gray-600">(unrlzd)</span>
                          )}
                        </div>
                        {e.fees != null && e.fees > 0 && (
                          <div
                            className="text-[10px] font-normal text-gray-600 cursor-help"
                            title={`P&L is net of venue fees. Gross was ${(
                              (e.pnl ?? 0) + e.fees
                            ).toFixed(4)}.`}
                          >
                            net · ${e.fees.toFixed(4)} fees
                          </div>
                        )}
                      </td>

                      {/* Reason / Mode */}
                      <td className="px-3 py-2 text-gray-500 max-w-[180px]">
                        {/* [E115] One badge for every simulated row; the ledger
                            that recorded it is in the tooltip. */}
                        {(e.paper || e.ghost) && (
                          <span
                            className="block text-amber-300/80 text-[10px]"
                            title={e.paper
                              ? "Simulated: a script viper's paper trade, in its own ledger at the venue's touch and fee. No order was sent. Not money: kept out of every total."
                              : "Simulated: a ghost row, from instance ghost mode or a viper's shadow lane. No order was sent. Not money: kept out of every total."}
                          >
                            simulated
                          </span>
                        )}
                        {e.status === 'completed' && e.reason ? (
                          <TipCell full={e.reason} maxChars={28} />
                        ) : (e.paper || e.ghost) ? null : (
                          <span className="text-green-400 opacity-70">⚡ live</span>
                        )}
                        {/* [E124] The entry's own account of itself, kept from
                            the fill; the line above says how the trade left. */}
                        {e.entryReason && (
                          <div className="text-[10px] text-slate-400/80">
                            <TipCell full={`entered: ${e.entryReason}`} maxChars={34} />
                          </div>
                        )}
                        {/* The log says what executed; the intent says why it was
                            entered. Only Helm records that, so only Helm rows link. */}
                        {e.intentId != null && (
                          <a
                            href="#helm"
                            title={`Helm intent #${e.intentId} — the thesis, the critique and how it resolved`}
                            className="block text-[10px] font-mono text-teal-400/80 hover:text-teal-300 mt-0.5"
                          >
                            🧭 intent #{e.intentId} →
                          </a>
                        )}
                      </td>

                      {/* Actions — pinned right */}
                      <td className="sticky right-0 z-10 bg-[#13131f] group-hover:bg-[#1a1a2e] transition-colors border-l border-[#1e1e32] px-3 py-2">
                        {e.status === 'inflight' && e.rawPosition && !DEMO_MODE && e.settledAt === null && (
                          <button
                            onClick={() => setRtbEntry(e)}
                            className="px-2 py-0.5 text-[10px] rounded bg-orange-500/10 text-orange-300 border border-orange-500/30 hover:bg-orange-500/20 transition-colors"
                            title="Close Now: sell this position at the live bid immediately"
                          >
                            🎯 Close Now
                          </button>
                        )}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}

        {/* Pages [E112]: cursors into the window, newest page first */}
        {!isLoading && (pageIndex > 1 || hasOlder) && (
          <div className="px-4 py-2 border-t border-[#1e1e32] flex items-center justify-between text-xs font-mono">
            <button
              type="button"
              disabled={pageIndex === 1}
              onClick={() => setCursorState({ key: filterKey, stack: cursors.slice(0, -1) })}
              className="px-2 py-0.5 rounded text-gray-400 hover:text-gray-200 hover:bg-[#15152a] disabled:text-gray-700 disabled:hover:bg-transparent disabled:cursor-not-allowed transition-colors"
              title="The next newer page"
            >← Newer</button>
            <span className="text-gray-600">page {pageIndex}{pageLoading ? ' · loading…' : ''}</span>
            <button
              type="button"
              disabled={!hasOlder || pageLoading}
              onClick={() => { const nb = pageData?.next_before; if (nb) setCursorState({ key: filterKey, stack: [...cursors, nb] }); }}
              className="px-2 py-0.5 rounded text-gray-400 hover:text-gray-200 hover:bg-[#15152a] disabled:text-gray-700 disabled:hover:bg-transparent disabled:cursor-not-allowed transition-colors"
              title={hasOlder ? 'The next older page' : 'The window ends here'}
            >Older →</button>
          </div>
        )}

        {/* Filtered P&L footer (the same summary sits above the table) */}
        {!isLoading && windowTotals && <FilteredPnl open={openEntries} window={windowTotals} windowLabel={windowLabel} edge="border-t" lifetime={filterLifetime} showSim={showSim} />}
      </div>

      {/* RTB Modal */}
      {rtbEntry && (
        <RtbModal
          entry={rtbEntry}
          onClose={() => setRtbEntry(null)}
          onConfirm={handleRtbConfirm}
          loading={rtbLoading}
        />
      )}
    </div>
  );
}

