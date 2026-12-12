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

import { Fragment, useEffect, useMemo, useState } from 'react';
import useSWR from 'swr';
import {
  LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer,
  ReferenceLine, Brush,
} from 'recharts';
import { getTelemetryHistory, getTelemetryAssets, listRaptors } from '@/lib/api';
import type { TelemetrySample } from '@/lib/types';
import { raptorBadge } from '@/lib/raptorBadge';
import type { VenueId } from '@/lib/setupApi';

const POLL_MS = 2000;            // server samples at 2s — match it while live
const SAMPLES_PER_MIN = 30;      // 60s / 2s

const ASSET_EMOJI: Record<string, string> = { btc: '₿', eth: 'Ξ', sol: '◎', xrp: '✕', doge: 'Ð' };

const WINDOWS: { mins: number; label: string }[] = [
  { mins: 5,  label: '5m' },
  { mins: 15, label: '15m' },
  { mins: 30, label: '30m' },
  { mins: 60, label: '1h' },
];

// ── Chart-ready row derived from a server TelemetrySample ─────────────────────
interface Row {
  t: number;
  time: string;
  oracle: number;
  // The chart's oracle line: a gap while the price feed reports no price (0).
  oracleLine: number | null;
  v5: number;
  v1: number;
  accel: number;
  d60: number;
  d10: number;
  funding: number;   // percent
  oi: number;        // open interest (base contracts)
  oiDelta: number;   // percent change vs previous poll
  cvd: number;       // taker buy/sell ratio (1.0 = balanced)
  pulse: number;     // institutional pulse (signed z-score)
  coherence: number; // 0..1 agreement
  ibitBps: number;   // per-ETF premium (bps)
  fbtcBps: number;
  arkbBps: number;
  tideOpen: boolean; // US cash session live
  // Horizon Raptor
  tradfiVel: number;   // SPY+QQQ 5s velocity
  macroCoh: number;    // BTC/QQQ correlation
  vix: number;         // UVXY price
  vixVel: number;      // UVXY 5s velocity
  horizonOpen: boolean; // US cash session
}

function fmtClock(ms: number): string {
  return new Date(ms).toLocaleTimeString('en-US', {
    hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
  });
}

// Sports telemetry now spans days (de-duplicated ~2h polls), so a seconds-level
// clock is ambiguous. Label these points with month/day + HH:MM instead.
function fmtDayClock(ms: number): string {
  return new Date(ms).toLocaleString('en-US', {
    month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', hour12: false,
  });
}

// Render an ISO-8601 kickoff time as a compact local "Sat 8:10 PM" label.
function fmtKickoff(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString('en-US', {
    weekday: 'short', hour: 'numeric', minute: '2-digit', hour12: true,
  });
}

// rust_decimal::Decimal serializes to JSON as a *string* ("64000.5"), so every
// numeric signal arrives here as a string despite the TelemetrySample type. Coerce
// at the boundary — otherwise chart/stat formatters call .toFixed() on a string and
// crash the whole page.
const num = (v: unknown): number => {
  const n = typeof v === 'number' ? v : parseFloat(v as string);
  return Number.isFinite(n) ? n : 0;
};

function toRow(s: TelemetrySample): Row {
  return {
    t: Number(s.t),
    time: fmtClock(Number(s.t)),
    oracle: num(s.oracle_price),
    oracleLine: num(s.oracle_price) > 0 ? num(s.oracle_price) : null,
    v5: num(s.velocity_5s),
    v1: num(s.velocity_1s),
    accel: num(s.acceleration),
    d60: num(s.drift_60m),
    d10: num(s.drift_10m),
    funding: num(s.funding_rate) * 100,
    oi: num(s.open_interest),
    oiDelta: num(s.oi_delta_pct) * 100,
    cvd: num(s.cvd_ratio),
    pulse: num(s.institutional_pulse),
    coherence: num(s.tide_coherence),
    ibitBps: num(s.ibit_premium_bps),
    fbtcBps: num(s.fbtc_premium_bps),
    arkbBps: num(s.arkb_premium_bps),
    tideOpen: !!s.tide_market_open,
    // Horizon Raptor
    tradfiVel: num(s.tradfi_velocity),
    macroCoh: num(s.macro_coherence),
    vix: num(s.vix_proxy),
    vixVel: num(s.vix_velocity),
    horizonOpen: !!s.horizon_market_open,
  };
}

// The Sports Raptor snapshots each game at fixed offsets before kick-off rather than
// on a clock, so its telemetry is sparse and de-duplicated server-side; it gets its own
// multi-day chart row type independent of the crypto asset samples.
interface SportsRow {
  t: number;
  time: string;
  consensus: number;   // vig-free consensus implied prob (0..1)
  drift: number;       // Δ consensus vs previous poll (signed)
  dispersion: number;  // spread of per-book implied probs (0..1)
  numBooks: number;    // bookmakers in the sample
}

function toSportsRow(s: TelemetrySample): SportsRow {
  return {
    t: Number(s.t),
    time: fmtDayClock(Number(s.t)),
    consensus: num(s.sports_consensus_prob),
    drift: num(s.sports_line_drift),
    dispersion: num(s.sports_book_dispersion),
    numBooks: num(s.sports_num_books),
  };
}

// ── Signal-graph card ─────────────────────────────────────────────────────────

interface SeriesDef<R> { key: keyof R; label: string; color: string }

function SignalChart<R extends { time: string }>({
  title, subtitle, data, series, fmtY, zeroLine = false, refY, refLabel,
  lineType = 'monotone',
}: {
  title: string;
  subtitle: string;
  data: R[];
  series: SeriesDef<R>[];
  fmtY: (v: number) => string;
  zeroLine?: boolean;
  /** Optional horizontal baseline (e.g. 1.0 for a balanced CVD ratio). */
  refY?: number;
  refLabel?: string;
  /**
   * Interpolation between samples. Continuous measures curve ('monotone');
   * counts that only ever change by whole steps — games, sets — must use
   * 'stepAfter', or the curve draws values the score never held (3.5 games)
   * and implies the change happened gradually between polls.
   */
  lineType?: 'monotone' | 'stepAfter';
}) {
  const latest = data[data.length - 1];
  return (
    <div className="card p-4">
      <div className="flex items-start justify-between mb-2">
        <div>
          <p className="label-muted text-[10px]">{title}</p>
          <p className="text-[10px] text-gray-600 font-mono">{subtitle}</p>
        </div>
        <div className="flex items-center gap-3 text-[10px] font-mono">
          {series.map(s => (
            <div key={String(s.key)} className="flex items-center gap-1.5">
              <span className="w-3 h-0.5 inline-block" style={{ background: s.color }} />
              <span className="text-gray-500">{s.label}</span>
              {latest && <span className="text-gray-300">{fmtY(latest[s.key] as number)}</span>}
            </div>
          ))}
        </div>
      </div>
      <div style={{ height: 200 }}>
        {data.length < 2 ? (
          <div className="h-full flex items-center justify-center text-gray-600 text-xs">
            Collecting samples…
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={data} syncId="telemetry" margin={{ top: 6, right: 12, bottom: 0, left: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e1e32" vertical={false} />
              <XAxis
                dataKey="time"
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={{ stroke: '#1e1e32' }}
                interval="preserveStartEnd"
                minTickGap={40}
              />
              <YAxis
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={false}
                tickFormatter={fmtY}
                width={60}
                domain={['auto', 'auto']}
              />
              <Tooltip
                contentStyle={{
                  background: '#0d0d1a', border: '1px solid #1e1e32',
                  borderRadius: 8, fontSize: 11, fontFamily: 'monospace',
                }}
                labelStyle={{ color: '#9ca3af' }}
                formatter={(v, name) => [fmtY(Number(v)), String(name)]}
              />
              {zeroLine && <ReferenceLine y={0} stroke="#374151" strokeDasharray="4 4" />}
              {typeof refY === 'number' && (
                <ReferenceLine
                  y={refY}
                  stroke="#4b5563"
                  strokeDasharray="4 4"
                  label={refLabel ? { value: refLabel, position: 'insideTopLeft', fill: '#6b7280', fontSize: 9 } : undefined}
                />
              )}
              {series.map(s => (
                <Line
                  key={String(s.key)}
                  type={lineType}
                  dataKey={s.key as string}
                  name={s.label}
                  stroke={s.color}
                  strokeWidth={1.8}
                  dot={false}
                  isAnimationActive={false}
                />
              ))}
            </LineChart>
          </ResponsiveContainer>
        )}
      </div>
    </div>
  );
}

// ── Overview scrubber (only shown when paused) ────────────────────────────────

function Scrubber({
  data, range, onChange,
}: {
  data: Row[];
  range: { startIndex: number; endIndex: number };
  onChange: (r: { startIndex: number; endIndex: number }) => void;
}) {
  return (
    <div className="card p-3">
      <p className="label-muted text-[10px] mb-1">Scrub window — drag the handles to inspect a past interval</p>
      <div style={{ height: 70 }}>
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ top: 4, right: 12, bottom: 0, left: 0 }}>
            <YAxis hide domain={['auto', 'auto']} />
            <Line type="monotone" dataKey="oracleLine" stroke="#10b981" strokeWidth={1.2} dot={false} isAnimationActive={false} />
            <Brush
              dataKey="time"
              height={22}
              travellerWidth={8}
              stroke="#6366f1"
              fill="#13131f"
              startIndex={range.startIndex}
              endIndex={range.endIndex}
              // eslint-disable-next-line @typescript-eslint/no-explicit-any
              onChange={(r: any) => {
                if (typeof r?.startIndex === 'number' && typeof r?.endIndex === 'number') {
                  onChange({ startIndex: r.startIndex, endIndex: r.endIndex });
                }
              }}
              tickFormatter={() => ''}
            />
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  );
}

// ── Small UI bits ─────────────────────────────────────────────────────────────

function AssetSelector({
  assets, selected, onChange,
}: { assets: string[]; selected: string; onChange: (a: string) => void }) {
  if (assets.length <= 1) return null;
  return (
    <div className="flex items-center gap-1">
      {assets.map(a => {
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

/** `live` is undefined before the first sample: unknown renders grey, not as a red "down" ([B43]). */
function ConnPill({ label, live }: { label: string; live: boolean | undefined }) {
  const dot  = live === undefined ? 'bg-gray-600' : live ? 'bg-green-400 animate-pulse' : 'bg-red-500';
  const text = live === undefined ? 'text-gray-500' : live ? 'text-green-400' : 'text-red-400';
  return (
    <div className="flex items-center gap-1.5 text-[10px] font-mono" title={live === undefined ? 'no reading yet' : undefined}>
      <span className={`h-2 w-2 rounded-full ${dot}`} />
      <span className={text}>{label}</span>
    </div>
  );
}

function StatCard({ label, value, valueClass = '' }: { label: string; value: string; valueClass?: string }) {
  return (
    <div className="card px-4 py-3 flex flex-col gap-1">
      <span className="label-muted">{label}</span>
      <span className={`stat-value ${valueClass}`}>{value}</span>
    </div>
  );
}

function fmtSigned(n: number): string {
  const sign = n > 0 ? '+' : '';
  return `${sign}${n.toFixed(2)}`;
}

// Compact large magnitudes (open interest) → "12.3K", "1.2M".
function fmtCompact(n: number): string {
  const abs = Math.abs(n);
  if (abs >= 1e9) return `${(n / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `${(n / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `${(n / 1e3).toFixed(2)}K`;
  return n.toFixed(2);
}

// ── Tide Raptor — Institutional Pulse card (BTC-only) ─────────────────────────

function fmtBps(n: number): string {
  return `${n >= 0 ? '+' : ''}${n.toFixed(1)} bps`;
}

function TideCard({ data, latest }: { data: Row[]; latest: Row }) {
  const open = latest.tideOpen;
  const pulse = latest.pulse;
  const coherence = latest.coherence;

  // Greyed/idle styling when the US cash session is closed: premiums are stale
  // and the pulse is intentionally held at 0.
  const dim = open ? '' : 'opacity-50';
  const pulseClass = !open
    ? 'text-gray-500'
    : pulse > 0 ? 'text-green-400' : pulse < 0 ? 'text-red-400' : 'text-gray-400';

  // Coherence drives conviction: high agreement = trust the pulse.
  const cohClass = !open
    ? 'text-gray-500'
    : coherence >= 0.66 ? 'text-green-400' : coherence >= 0.34 ? 'text-amber-400' : 'text-gray-400';

  const etf = (label: string, bps: number) => (
    <div className="card px-3 py-2 flex flex-col gap-0.5">
      <span className="label-muted text-[10px]">{label}</span>
      <span className={`font-mono text-sm ${!open ? 'text-gray-500' : bps > 0 ? 'text-green-400' : bps < 0 ? 'text-red-400' : 'text-gray-400'}`}>
        {open ? fmtBps(bps) : '—'}
      </span>
    </div>
  );

  return (
    <div className="card p-4 border border-indigo-500/20">
      <div className="flex items-start justify-between mb-3">
        <div>
          <p className="label-muted text-[10px]">🌊 Institutional Pulse · Tide Raptor</p>
          <p className="text-[10px] text-gray-600 font-mono">
            Spot-BTC-ETF premium vs synthetic iNAV — IBIT / FBTC / ARKB · live: Convergence · GBoost · Basis
          </p>
        </div>
        <div className="flex items-center gap-1.5 text-[10px] font-mono">
          <span className={`h-2 w-2 rounded-full ${open ? 'bg-green-400 animate-pulse' : 'bg-gray-600'}`} />
          <span className={open ? 'text-green-400' : 'text-gray-500'}>
            {open ? 'US SESSION OPEN' : 'MARKET CLOSED'}
          </span>
        </div>
      </div>

      <div className={`grid grid-cols-2 sm:grid-cols-5 gap-3 ${dim}`}>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">Pulse (Iₚ)</span>
          <span className={`font-mono text-lg ${pulseClass}`}>
            {open ? `${pulse >= 0 ? '+' : ''}${pulse.toFixed(2)}σ` : '—'}
          </span>
        </div>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">Coherence (C)</span>
          <span className={`font-mono text-lg ${cohClass}`}>
            {open ? coherence.toFixed(2) : '—'}
          </span>
        </div>
        {etf('IBIT', latest.ibitBps)}
        {etf('FBTC', latest.fbtcBps)}
        {etf('ARKB', latest.arkbBps)}
      </div>

      <div className="mt-3" style={{ height: 160 }}>
        {data.length < 2 ? (
          <div className="h-full flex items-center justify-center text-gray-600 text-xs">
            {open ? 'Collecting samples…' : 'Pulse resumes at the US cash open (09:30 ET)'}
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={data} syncId="telemetry" margin={{ top: 6, right: 12, bottom: 0, left: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e1e32" vertical={false} />
              <XAxis
                dataKey="time"
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={{ stroke: '#1e1e32' }}
                interval="preserveStartEnd"
                minTickGap={40}
              />
              <YAxis
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={false}
                tickFormatter={(v: number) => v.toFixed(1)}
                width={44}
                domain={['auto', 'auto']}
              />
              <Tooltip
                contentStyle={{ background: '#0d0d1a', border: '1px solid #1e1e32', borderRadius: 8, fontSize: 11, fontFamily: 'monospace' }}
                labelStyle={{ color: '#9ca3af' }}
              />
              <ReferenceLine y={0} stroke="#374151" strokeDasharray="4 4" />
              <Line type="monotone" dataKey="pulse" name="pulse σ" stroke="#818cf8" strokeWidth={1.8} dot={false} isAnimationActive={false} />
              <Line type="monotone" dataKey="coherence" name="coherence" stroke="#22d3ee" strokeWidth={1.2} dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        )}
      </div>
    </div>
  );
}

// ── Horizon Raptor — TradFi Velocity / VIX Proxy card (BTC-only) ──────────────

function HorizonCard({ data, latest }: { data: Row[]; latest: Row }) {
  const open = latest.horizonOpen;
  const tradfiVel = latest.tradfiVel;
  const macroCoh = latest.macroCoh;
  const vix = latest.vix;
  const vixVel = latest.vixVel;

  const dim = open ? '' : 'opacity-50';
  const velClass = !open
    ? 'text-gray-500'
    : tradfiVel > 0 ? 'text-green-400' : tradfiVel < 0 ? 'text-red-400' : 'text-gray-400';

  // Macro coherence: high positive = BTC tracking tech, low = decoupled
  const cohClass = !open
    ? 'text-gray-500'
    : macroCoh >= 0.5 ? 'text-green-400' : macroCoh >= 0 ? 'text-amber-400' : 'text-red-400';

  // VIX velocity: spikes indicate panic
  const vixVelClass = !open
    ? 'text-gray-500'
    : vixVel > 0.5 ? 'text-red-400' : vixVel < -0.5 ? 'text-green-400' : 'text-gray-400';

  return (
    <div className="card p-4 border border-amber-500/20">
      <div className="flex items-start justify-between mb-3">
        <div>
          <p className="label-muted text-[10px]">🌅 TradFi Velocity · Horizon Raptor</p>
          <p className="text-[10px] text-gray-600 font-mono">
            SPY + QQQ momentum · BTC/QQQ correlation · UVXY VIX proxy · live: Maker · TrendReversal gates
          </p>
        </div>
        <div className="flex items-center gap-1.5 text-[10px] font-mono">
          <span className={`h-2 w-2 rounded-full ${open ? 'bg-green-400 animate-pulse' : 'bg-gray-600'}`} />
          <span className={open ? 'text-green-400' : 'text-gray-500'}>
            {open ? 'US SESSION OPEN' : 'MARKET CLOSED'}
          </span>
        </div>
      </div>

      <div className={`grid grid-cols-2 sm:grid-cols-4 gap-3 ${dim}`}>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">TradFi Vel</span>
          <span className={`font-mono text-lg ${velClass}`}>
            {open ? `${tradfiVel >= 0 ? '+' : ''}${tradfiVel.toFixed(3)}` : '—'}
          </span>
        </div>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">Macro Cₘ</span>
          <span className={`font-mono text-lg ${cohClass}`}>
            {open ? macroCoh.toFixed(2) : '—'}
          </span>
        </div>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">VIX (UVXY)</span>
          <span className="font-mono text-lg text-amber-400">
            {open && vix > 0 ? `$${vix.toFixed(2)}` : '—'}
          </span>
        </div>
        <div className="card px-3 py-2 flex flex-col gap-0.5">
          <span className="label-muted text-[10px]">VIX Vel</span>
          <span className={`font-mono text-lg ${vixVelClass}`}>
            {open ? `${vixVel >= 0 ? '+' : ''}${vixVel.toFixed(3)}` : '—'}
          </span>
        </div>
      </div>

      <div className="mt-3" style={{ height: 160 }}>
        {data.length < 2 ? (
          <div className="h-full flex items-center justify-center text-gray-600 text-xs">
            {open ? 'Collecting samples…' : 'TradFi velocity resumes at the US cash open (09:30 ET)'}
          </div>
        ) : (
          <ResponsiveContainer width="100%" height="100%">
            <LineChart data={data} syncId="telemetry" margin={{ top: 6, right: 12, bottom: 0, left: 0 }}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e1e32" vertical={false} />
              <XAxis
                dataKey="time"
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={{ stroke: '#1e1e32' }}
                interval="preserveStartEnd"
                minTickGap={40}
              />
              <YAxis
                tick={{ fill: '#6b7280', fontSize: 10, fontFamily: 'monospace' }}
                tickLine={false}
                axisLine={false}
                tickFormatter={(v: number) => v.toFixed(2)}
                width={44}
                domain={['auto', 'auto']}
              />
              <Tooltip
                contentStyle={{ background: '#0d0d1a', border: '1px solid #1e1e32', borderRadius: 8, fontSize: 11, fontFamily: 'monospace' }}
                labelStyle={{ color: '#9ca3af' }}
              />
              <ReferenceLine y={0} stroke="#374151" strokeDasharray="4 4" />
              <Line type="monotone" dataKey="tradfiVel" name="TradFi vel" stroke="#f59e0b" strokeWidth={1.8} dot={false} isAnimationActive={false} />
              <Line type="monotone" dataKey="macroCoh" name="macro Cₘ" stroke="#22d3ee" strokeWidth={1.2} dot={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        )}
      </div>
    </div>
  );
}

// ── Main telemetry page ───────────────────────────────────────────────────────

// ── Asset-class sub-navigation ────────────────────────────────────────────────

type TelemetryClass = 'crypto' | 'sports' | 'politics';

const TELEMETRY_CLASSES: { id: TelemetryClass; label: string; icon: string; ready: boolean }[] = [
  { id: 'crypto',   label: 'Crypto',   icon: '₿',  ready: true },
  { id: 'sports',   label: 'Sports',   icon: '🏟️', ready: true },
  { id: 'politics', label: 'Politics', icon: '🗳️', ready: false },
];

function ClassNav({
  active, onChange, classes,
}: {
  active: TelemetryClass;
  onChange: (c: TelemetryClass) => void;
  classes: typeof TELEMETRY_CLASSES;
}) {
  return (
    <div className="flex items-center gap-1.5">
      {classes.map(c => {
        const isActive = c.id === active;
        return (
          <button
            key={c.id}
            disabled={!c.ready}
            onClick={() => c.ready && onChange(c.id)}
            title={c.ready ? undefined : 'Coming soon'}
            className={[
              'flex items-center gap-1.5 text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors',
              isActive
                ? 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300'
                : c.ready
                  ? 'bg-[#13131f] border-[#1e1e32] text-gray-500 hover:border-gray-600 hover:text-gray-300'
                  : 'bg-[#13131f] border-[#1e1e32] text-gray-700 cursor-not-allowed opacity-60',
            ].join(' ')}
          >
            <span>{c.icon}</span>
            <span>{c.label}</span>
            {!c.ready && <span className="text-[9px] text-gray-600">soon</span>}
          </button>
        );
      })}
    </div>
  );
}

export default function TelemetryPage({ availableAssets, venue }: { availableAssets: string[]; venue?: VenueId }) {
  // US builds run a crypto wing (Polymarket US lists crypto markets), so the
  // Crypto tab stays visible — but Sports remains the default landing tab.
  //
  // Deliberately `=== 'us'` and not "any non-intl venue": Kalshi's default
  // series (KALSHI_SERIES) are crypto contracts, so a Kalshi instance should
  // land on Crypto like an intl one does.
  const isUs = venue === 'us';
  const classes = TELEMETRY_CLASSES;
  // Use raptor-specific asset list (crypto underlyings only) rather than the
  // full DB pool list which may include venue-only entries (e.g. "kalshi").
  const { data: telemetryAssets } = useSWR('telemetry-assets', getTelemetryAssets, { refreshInterval: 30_000 });
  const assets = telemetryAssets?.length ? telemetryAssets : (availableAssets.length ? availableAssets : ['btc']);
  const [selectedAsset, setSelectedAsset] = useState<string>('');
  const asset = selectedAsset || assets[0];

  const [windowMins, setWindowMins] = useState(15);
  const [live, setLive] = useState(true);
  // Tide and Horizon both read the US cash session. Outside it the ETF premiums
  // are stale and both signals are deliberately held at zero, so their panels
  // are two large cards of dashes. They collapse to one line until the open,
  // with a toggle for when the operator does want to look.
  const [showClosedRaptors, setShowClosedRaptors] = useState(false);
  const [range, setRange] = useState<{ startIndex: number; endIndex: number } | null>(null);
  const [assetClass, setAssetClass] = useState<TelemetryClass>(isUs ? 'sports' : 'crypto');
  // setupStatus loads async — if the venue resolves to US after mount, move the
  // initial crypto default over to the US landing tab (Sports) once.
  const [usDefaultApplied, setUsDefaultApplied] = useState(false);
  useEffect(() => {
    if (isUs && !usDefaultApplied) {
      setUsDefaultApplied(true);
      if (assetClass === 'crypto') setAssetClass('sports');
    }
  }, [isUs, usDefaultApplied, assetClass]);

  const limit = windowMins * SAMPLES_PER_MIN;

  const { data: samples, error } = useSWR(
    ['telemetry-history', asset, limit],
    () => getTelemetryHistory(asset, limit),
    { refreshInterval: live ? POLL_MS : 0, revalidateOnFocus: false, keepPreviousData: true },
  );

  // The Sports Raptor publishes under a fixed "sports" key, independent of the selected
  // crypto asset. It snapshots at fixed offsets before kick-off and its telemetry is
  // de-duplicated server-side (one point per change/heartbeat), so a modest fixed
  // request spans many days of readable movement regardless of the crypto window.
  const { data: sportsSamples } = useSWR(
    ['telemetry-history', 'sports', 288],
    () => getTelemetryHistory('sports', 288),
    { refreshInterval: live ? POLL_MS : 0, revalidateOnFocus: false, keepPreviousData: true },
  );
  const sportsLast = sportsSamples && sportsSamples.length > 0
    ? sportsSamples[sportsSamples.length - 1]
    : undefined;
  const sportsRows = useMemo<SportsRow[]>(
    () => (sportsSamples ?? []).map(toSportsRow),
    [sportsSamples],
  );

  const rows = useMemo<Row[]>(() => (samples ?? []).map(toRow), [samples]);

  // When pausing, seed the scrub range to the full loaded window; clear on resume.
  useEffect(() => {
    if (!live && rows.length > 1 && range === null) {
      setRange({ startIndex: 0, endIndex: rows.length - 1 });
    }
    if (live && range !== null) setRange(null);
  }, [live, rows.length, range]);

  // Detail charts show the scrubbed slice when paused, else the full window.
  const viewRows = useMemo<Row[]>(() => {
    if (!live && range) {
      const end = Math.min(range.endIndex, rows.length - 1);
      const start = Math.max(0, Math.min(range.startIndex, end));
      return rows.slice(start, end + 1);
    }
    return rows;
  }, [rows, live, range]);

  const latest = rows[rows.length - 1];
  const lastSample = samples && samples.length > 0 ? samples[samples.length - 1] : undefined;
  const spanSecs = rows.length >= 2 ? Math.round((rows[rows.length - 1].t - rows[0].t) / 1000) : 0;

  return (
    <div className="space-y-5">
      {/* Asset-class sub-navigation */}
      <div className="flex items-center gap-3 flex-wrap">
        <p className="label-muted text-xs">📡 Telemetry</p>
        <ClassNav active={assetClass} onChange={setAssetClass} classes={classes} />
      </div>

      {assetClass === 'crypto' && (
      <div className="space-y-5">
      {/* Header / intro + controls */}
      <div className="card px-5 py-4 border border-indigo-500/20 bg-[#0d0d1a]">
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
          <div>
            <p className="label-muted text-xs">📡 Raptor Signal Telemetry</p>
            <p className="text-sm text-gray-400 mt-0.5">
              Live signal collectors -- watch the data streams to understand what your vipers see —
              <span className="text-gray-500"> from spot micro-structure up to perp macro pressure.</span>
            </p>
          </div>
          <AssetSelector assets={assets} selected={asset} onChange={setSelectedAsset} />
        </div>

        <div className="flex flex-wrap items-center gap-3 mt-3 pt-3 border-t border-[#1e1e32]">
          <ConnPill label="Price Raptor" live={lastSample ? !!lastSample.price_connected : undefined} />
          <ConnPill label="Funding Raptor" live={lastSample ? !!lastSample.funding_connected : undefined} />
          <ConnPill label="Derivatives Raptor" live={lastSample ? !!lastSample.deriv_connected : undefined} />
          {asset === 'btc' && (
            <ConnPill label="Tide Raptor" live={lastSample ? !!lastSample.tide_connected : undefined} />
          )}
          {asset === 'btc' && (
            <ConnPill label="Horizon Raptor" live={lastSample ? !!lastSample.horizon_connected : undefined} />
          )}

          {/* Window selector */}
          <div className="flex items-center gap-1 ml-2">
            {WINDOWS.map(w => {
              const active = w.mins === windowMins;
              return (
                <button
                  key={w.mins}
                  onClick={() => setWindowMins(w.mins)}
                  className={[
                    'text-[11px] font-mono px-2.5 py-1 rounded border transition-colors',
                    active
                      ? 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300'
                      : 'bg-[#13131f] border-[#1e1e32] text-gray-500 hover:border-gray-600 hover:text-gray-300',
                  ].join(' ')}
                >
                  {w.label}
                </button>
              );
            })}
          </div>

          {/* Live / Pause toggle */}
          <button
            onClick={() => setLive(v => !v)}
            className={[
              'flex items-center gap-1.5 text-[11px] font-mono px-3 py-1 rounded-lg border transition-colors',
              live
                ? 'bg-green-500/10 border-green-500/30 text-green-300 hover:bg-green-500/20'
                : 'bg-amber-500/10 border-amber-500/30 text-amber-300 hover:bg-amber-500/20',
            ].join(' ')}
          >
            <span className={`h-2 w-2 rounded-full ${live ? 'bg-green-400 animate-pulse' : 'bg-amber-400'}`} />
            <span>{live ? 'LIVE' : 'PAUSED'}</span>
          </button>

          <span className="text-[10px] text-gray-600 font-mono ml-auto">
            {rows.length} samples · {spanSecs}s loaded · {POLL_MS / 1000}s cadence
          </span>
        </div>
      </div>

      {error && (
        <div className="card px-4 py-3 border border-red-500/30 bg-red-500/5 text-red-300 text-xs font-mono">
          Failed to reach /api/telemetry/history — is the engine running?
        </div>
      )}

      {/* Current-value stat strip */}
      {latest && (
        <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-6 gap-3">
          {/* A disconnected feed's last fields are zeros, not readings: dash them
              rather than print "$0.00" or "+0.0000%" as live values ([B43]). */}
          {(() => {
            const priceUp   = !!lastSample?.price_connected;
            const fundingUp = !!lastSample?.funding_connected;
            const derivUp   = !!lastSample?.deriv_connected;
            const off = 'text-gray-500';
            return (
              <>
                <StatCard label="Oracle Price" value={priceUp ? `$${latest.oracle.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}` : '—'} valueClass={priceUp ? '' : off} />
                <StatCard label="Velocity (5s)" value={priceUp ? fmtSigned(latest.v5) : '—'} valueClass={!priceUp ? off : latest.v5 >= 0 ? 'text-green-400' : 'text-red-400'} />
                <StatCard label="Drift (10m)" value={priceUp ? fmtSigned(latest.d10) : '—'} valueClass={!priceUp ? off : latest.d10 >= 0 ? 'text-green-400' : 'text-red-400'} />
                <StatCard label="Funding Rate" value={fundingUp ? `${latest.funding >= 0 ? '+' : ''}${latest.funding.toFixed(4)}%` : '—'} valueClass={!fundingUp ? off : latest.funding >= 0 ? 'text-green-400' : 'text-red-400'} />
                <StatCard label="Open Interest Δ" value={derivUp ? `${latest.oiDelta >= 0 ? '+' : ''}${latest.oiDelta.toFixed(3)}%` : '—'} valueClass={!derivUp ? off : latest.oiDelta >= 0 ? 'text-green-400' : 'text-red-400'} />
              </>
            );
          })()}
          <StatCard
            label="Taker CVD"
            value={latest.cvd > 0 ? latest.cvd.toFixed(3) : '—'}
            valueClass={latest.cvd === 0 ? 'text-gray-500' : latest.cvd >= 1 ? 'text-green-400' : 'text-red-400'}
          />
        </div>
      )}

      {/* Scrubber — only when paused */}
      {!live && range && rows.length > 1 && (
        <Scrubber data={rows} range={range} onChange={setRange} />
      )}

      {/* Tide and Horizon are BTC-only and both follow the US cash session.
          Out of hours they collapse into a single line rather than two idle
          cards, which is the difference between a page that says "closed" and a
          page that looks broken. */}
      {asset === 'btc' && latest && !latest.tideOpen && !latest.horizonOpen && !showClosedRaptors && (
        <div className="card p-3 border border-indigo-500/20 flex items-center justify-between gap-3">
          <div>
            <p className="label-muted text-[10px]">🌊 Tide Raptor · 🌅 Horizon Raptor</p>
            <p className="text-[10px] text-gray-600 font-mono">
              US cash session closed — ETF premiums are stale and both signals are held at zero until the open.
            </p>
          </div>
          <button
            onClick={() => setShowClosedRaptors(true)}
            className="shrink-0 text-[11px] font-mono px-3 py-1 rounded-lg border bg-indigo-500/10 border-indigo-500/30 text-indigo-300 hover:bg-indigo-500/20 transition-colors"
          >
            Show anyway
          </button>
        </div>
      )}

      {/* Institutional Pulse — Tide Raptor (BTC-only, consumed by Convergence/GBoost/Basis) */}
      {asset === 'btc' && latest && (latest.tideOpen || showClosedRaptors) && (
        <TideCard data={viewRows} latest={latest} />
      )}

      {/* TradFi Velocity — Horizon Raptor (BTC-only, consumed by Maker/TrendReversal gates) */}
      {asset === 'btc' && latest && (latest.horizonOpen || showClosedRaptors) && (
        <HorizonCard data={viewRows} latest={latest} />
      )}

      {/* Once revealed, let the operator put them away again without waiting for
          the close. Only offered while the session is actually shut. */}
      {asset === 'btc' && latest && !latest.tideOpen && !latest.horizonOpen && showClosedRaptors && (
        <button
          onClick={() => setShowClosedRaptors(false)}
          className="self-start text-[11px] font-mono px-3 py-1 rounded-lg border bg-gray-500/10 border-gray-500/30 text-gray-400 hover:bg-gray-500/20 transition-colors"
        >
          Hide closed-session raptors
        </button>
      )}

      {/* Signal charts */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <SignalChart
          title="Oracle Price"
          subtitle="Binance Spot WS — current mark"
          data={viewRows}
          series={[{ key: 'oracleLine', label: 'price', color: '#10b981' }]}
          fmtY={v => `$${Math.round(v).toLocaleString('en-US')}`}
        />
        <SignalChart
          title="Velocity & Acceleration"
          subtitle="Δprice over 5s / 1s windows + accel"
          data={viewRows}
          zeroLine
          series={[
            { key: 'v5', label: '5s', color: '#6366f1' },
            { key: 'v1', label: '1s', color: '#22d3ee' },
            { key: 'accel', label: 'accel', color: '#f59e0b' },
          ]}
          fmtY={v => fmtSigned(v)}
        />
        <SignalChart
          title="Drift"
          subtitle="Δprice over 60m / 10m — medium-term trend"
          data={viewRows}
          zeroLine
          series={[
            { key: 'd60', label: '60m', color: '#a855f7' },
            { key: 'd10', label: '10m', color: '#ec4899' },
          ]}
          fmtY={v => fmtSigned(v)}
        />
        <SignalChart
          title="Funding Rate"
          subtitle="Binance perpetual — smart-money lean"
          data={viewRows}
          zeroLine
          series={[{ key: 'funding', label: 'rate', color: '#14b8a6' }]}
          fmtY={v => `${v.toFixed(4)}%`}
        />
        <SignalChart
          title="Open Interest Δ"
          subtitle="Binance perp OI change — 10m regime pressure"
          data={viewRows}
          zeroLine
          series={[{ key: 'oiDelta', label: 'ΔOI', color: '#f97316' }]}
          fmtY={v => `${v >= 0 ? '+' : ''}${v.toFixed(3)}%`}
        />
        <SignalChart
          title="Taker CVD Ratio"
          subtitle="Perp buy÷sell aggression — >1 buyers lifting, <1 sellers hitting"
          data={viewRows}
          refY={1}
          refLabel="balanced"
          series={[{ key: 'cvd', label: 'ratio', color: '#eab308' }]}
          fmtY={v => v.toFixed(3)}
        />
      </div>

      {/* Footer note */}
      <p className="text-[10px] font-mono text-gray-600">
        History is served from the engine ring buffer (<span className="text-gray-500">/api/telemetry/history</span>),
        so it survives page reloads. Pick a window, then <span className="text-gray-500">Pause</span> to scrub a past
        interval. Positive velocity/drift = price rising; funding &gt; 0 = longs paying shorts (bullish lean).
        The macro Derivatives Raptor adds perp context: rising <span className="text-gray-500">Open Interest Δ</span>
        {' '}with price = fresh positioning, while <span className="text-gray-500">Taker CVD</span> &gt; 1 marks buy-side
        aggression — your vipers fuse these slow macro reads with the fast spot micro signals.
      </p>
      </div>
      )}

      {assetClass === 'sports' && (
      <div className="space-y-5">
        <div className="card px-5 py-4 border border-emerald-500/20 bg-[#0d0d1a]">
          <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2 mb-3">
            <div>
              <p className="label-muted text-xs">🏟️ Sports Raptor — Cross-Book Consensus Board</p>
              <p className="text-[11px] text-gray-500 mt-0.5">
                Recording feed (The Odds API) against Polymarket International. Every matched
                moneyline is kept as a line keyed to its own outcome token, so a squadron reads its
                own game. The reading below is the next game to start.
              </p>
            </div>
            <div className="flex items-center gap-3 text-[10px] font-mono shrink-0">
              <ConnPill label="Sports Raptor" live={sportsLast ? !!sportsLast.sports_connected : undefined} />
              <span className="text-gray-500">
                books <span className="text-gray-300">{num(sportsLast?.sports_num_books).toFixed(0)}</span>
              </span>
            </div>
          </div>

          {/* Which event / outcome / books the numbers describe */}
          {!sportsLast?.sports_connected && sportsLast && !sportsLast.sports_enabled ? (
            <p className="text-[11px] font-mono text-gray-500">
              Switched off. Turn on <span className="text-gray-400">Sports Line Ledger</span> under
              Setup → Engine to start recording.
            </p>
          ) : !sportsLast?.sports_connected && sportsLast && !sportsLast.sports_has_key ? (
            <p className="text-[11px] font-mono text-gray-500">
              No <span className="text-gray-400">ODDS_API_KEY</span> set — the feed is on but has
              nothing to read.
            </p>
          ) : null}
          {sportsLast?.sports_connected && sportsLast?.sports_event ? (
            <div className="mb-4 rounded-lg border border-[#1e1e32] bg-[#0a0a14] px-4 py-3">
              <div className="flex flex-wrap items-baseline gap-x-2 gap-y-1">
                {sportsLast.sports_sport && (
                  <span className="text-[10px] font-mono px-1.5 py-0.5 rounded bg-emerald-500/15 text-emerald-300 border border-emerald-500/25">
                    {sportsLast.sports_sport}
                  </span>
                )}
                <span className="text-sm text-gray-200 font-medium">{sportsLast.sports_event}</span>
                {sportsLast.sports_commence && (
                  <span className="text-[11px] font-mono text-gray-500">
                    · {fmtKickoff(sportsLast.sports_commence)}
                  </span>
                )}
              </div>
              <p className="text-[11px] text-gray-500 mt-1.5">
                Consensus is the vig-free implied probability that{' '}
                <span className="text-emerald-300 font-mono">
                  {sportsLast.sports_reference || 'the reference outcome'}
                </span>{' '}
                wins — currently{' '}
                <span className="text-gray-200 font-mono">
                  {(num(sportsLast.sports_consensus_prob) * 100).toFixed(1)}%
                </span>.
              </p>
              {sportsLast.sports_books && (
                <p className="text-[10px] font-mono text-gray-600 mt-1">
                  <span className="text-gray-500">{num(sportsLast.sports_num_books).toFixed(0)} books:</span>{' '}
                  {sportsLast.sports_books}
                </p>
              )}
            </div>
          ) : (
            <div className="mb-4 rounded-lg border border-[#1e1e32] bg-[#0a0a14] px-4 py-3 text-[11px] font-mono text-gray-600">
              No matched game on the board yet — the raptor snapshots each game at fixed offsets before kick-off, so a line appears as its game approaches.</div>
          )}

          <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
            <SignalChart<SportsRow>
              title="Consensus Probability"
              subtitle="Vig-free implied prob of reference outcome (0–1)"
              data={sportsRows}
              series={[{ key: 'consensus', label: 'consensus', color: '#34d399' }]}
              fmtY={v => v.toFixed(3)}
            />
            <SignalChart<SportsRow>
              title="Line Drift & Book Dispersion"
              subtitle="Δconsensus vs that game's prior snapshot (signed) + cross-book spread"
              data={sportsRows}
              zeroLine
              series={[
                { key: 'drift', label: 'drift', color: '#f59e0b' },
                { key: 'dispersion', label: 'dispersion', color: '#38bdf8' },
              ]}
              fmtY={v => fmtSigned(v)}
            />
          </div>
        </div>

        <p className="text-[10px] font-mono text-gray-600">
          The Sports Raptor records only — no Viper trades on it yet. It snapshots each matched
          game at fixed offsets before kick-off and budgets spend against the key's own quota, so it
          runs on the free tier (~500 requests/month) as well as a paid plan.{' '}
          <span className="text-gray-500">Consensus</span> is the vig-free cross-book implied
          probability of the outcome shown; <span className="text-gray-500">drift</span> is its move
          since that game's previous snapshot; <span className="text-gray-500">dispersion</span> is
          how much the books disagree — a proxy for soft, potentially mispriced lines.
        </p>

      </div>
      )}

      <ScriptedRaptorsPanel />
    </div>
  );
}

// ── [E123] Scripted raptors: one health row each ──────────────────────────────

/** The operator's own raptors (Build a Raptor), one row each: state, host,
 *  feed age, requests used today, last status and last error. Hidden when
 *  there are none, so an instance that never saved one sees nothing new. */
function ScriptedRaptorsPanel() {
  const { data } = useSWR('raptors', listRaptors, { refreshInterval: 5_000 });
  const rows = data?.raptors ?? [];
  const broken = data?.broken ?? [];
  if (rows.length === 0 && broken.length === 0) return null;
  const age = (s: number | null | undefined) =>
    s == null ? '—' : s < 60 ? `${s}s` : s < 3600 ? `${Math.floor(s / 60)}m` : `${Math.floor(s / 3600)}h`;
  return (
    <div className="card px-5 py-4 border border-teal-500/20 bg-[#0d0d1a]">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2 mb-3">
        <div>
          <p className="label-muted text-xs">📡 Scripted Raptors — your signal sources</p>
          <p className="text-[11px] text-gray-500 mt-0.5">
            Each polls one host on its own interval under a daily cap and publishes its fields to script vipers as
            ctx.signals.&lt;name&gt;. Edit them on Build a Raptor.
          </p>
        </div>
        <a href="#raptors" className="text-[11px] font-mono text-teal-300 hover:text-teal-200 shrink-0">Open Build a Raptor →</a>
      </div>
      <div className="overflow-x-auto">
        <table className="w-full text-[11px] font-mono">
          <thead className="text-gray-500 text-left">
            <tr>
              <th className="py-1 pr-3">Raptor</th><th className="pr-3">State</th><th className="pr-3">Host</th>
              <th className="pr-3">Feed age</th><th className="pr-3">Today</th><th className="pr-3">Status</th><th className="pr-3">Last error</th>
            </tr>
          </thead>
          <tbody className="text-gray-300">
            {rows.map((r) => {
              const b = raptorBadge(r.status);
              const s = r.status;
              return (
                <tr key={r.name} className="border-t border-[#1e1e32] align-top">
                  <td className="py-1 pr-3 whitespace-nowrap">{r.manifest.display_name} <span className="text-gray-600">{r.name}</span></td>
                  <td className="pr-3"><span className={`text-[9px] uppercase border rounded px-1 ${b.cls}`}>{b.label}</span></td>
                  <td className="pr-3">{r.manifest.host}</td>
                  <td className="pr-3">{age(s?.feed_age_secs)}</td>
                  <td className="pr-3">{s ? `${s.used_today}/${s.cap}` : '—'}</td>
                  <td className="pr-3">{s?.last_status ?? '—'}</td>
                  <td className="pr-3 text-red-300/80 break-all">{s?.last_error ?? ''}</td>
                </tr>
              );
            })}
            {broken.map((b) => (
              <tr key={b.name} className="border-t border-[#1e1e32] align-top text-red-300">
                <td className="py-1 pr-3">{b.name}</td><td className="pr-3"><span className="text-[9px] uppercase border rounded px-1 border-red-500/40">did not load</span></td>
                <td className="pr-3" colSpan={5}>{b.error}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

