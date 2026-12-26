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

/**
 * [E86] Build a Viper: the operator writes a strategy as a script, saves it,
 * and it flies, without a rebuild.
 *
 * A new viper paper-trades. It reaches the order path only when its own Live
 * switch is on, and it trades real money only while the instance is live as
 * well. The engine's adapter, not the script, enforces the cap, the daily
 * drawdown limit and every price and size check, so this page can afford to be
 * an editor rather than a gatekeeper.
 */

import ScriptHealthLine, { peakText } from '@/components/ScriptHealthLine';
import { useEffect, useMemo, useRef, useState } from 'react';
import useSWR from 'swr';
import {
  deleteScript, dryRunScript, exportScript, getConfig, getScript, getScriptTemplates, listScripts,
  patchConfig, resetScriptState, saveScript, validateScript,
  fetchCommunityUpdates,
} from '@/lib/api';
import type {
  CustomViperConfig, ScriptDryRun, ScriptList, ScriptListItem, ScriptManifest, ScriptParam, ScriptParamType, ScriptTemplate,
  ViperBundle, ScheduleWindow,
} from '@/lib/types';
import { useConfirm } from './ConfirmDialog';
import { toast } from './Toast';
import { ImportPanel, readBundleFile } from './ViperImport';
import { CommunityCard } from './ViperCommunity';

const inputCls = 'w-full bg-[#0a0a14] border border-[#1e1e32] rounded px-2 py-1.5 text-xs font-mono text-gray-200 focus:outline-none focus:border-teal-500/50 disabled:opacity-50';
const labelCls = 'block text-[10px] font-mono uppercase tracking-wide text-gray-500 mb-1';
const btn = 'px-3 py-1.5 rounded border text-xs font-mono transition-colors disabled:opacity-40 disabled:cursor-not-allowed';
const btnPrimary = `${btn} border-teal-500/50 bg-teal-500/10 text-teal-200 hover:bg-teal-500/20`;
const btnPlain = `${btn} border-[#1e1e32] text-gray-300 hover:bg-white/[0.03]`;
const btnDanger = `${btn} border-red-500/40 text-red-300 hover:bg-red-500/10`;

const CLASSES = ['crypto', 'sports', 'politics', 'unknown'];
/** Labels shown on the checkboxes. The stored value stays `unknown` (the
 *  engine's class for a market no class rule matches), so manifests and
 *  community exports are unchanged; only the wording is friendlier. */
const CLASS_LABELS: Record<string, { label: string; hint?: string }> = {
  unknown: {
    label: 'other (unclassified)',
    hint: 'Markets that match no class rule, e.g. a category the engine has no rule for yet. Tick it only for a script that does not depend on the market type.',
  },
};
const EMPTY_CFG: CustomViperConfig = {};
// [E113] Mirrors manifest.rs DEFAULT_SELL_SLIPPAGE / MIN_SELL_SLIPPAGE / MAX_SELL_SLIPPAGE_CEILING.
const SELL_SLIPPAGE_DEFAULT = 0.02;
const SELL_SLIPPAGE_MIN = 0.01;
const SELL_SLIPPAGE_MAX = 0.10;
const VENUES: { id: string; label: string }[] = [
  { id: 'kalshi', label: 'Kalshi' },
  { id: 'intl_clob', label: 'Polymarket International' },
  { id: 'us_retail', label: 'Polymarket US' },
];

type Tab = 'script' | 'settings' | 'test' | 'paper' | 'reference';

/** One parameter row. The id is stable, so renaming a parameter edits the row
 *  in place instead of remounting it (and losing focus) on every keystroke. */
interface ParamEntry { id: number; name: string; p: ScriptParam }

interface Draft {
  manifest: ScriptManifest;
  /** The editable parameters; `manifest.params` is rebuilt from these. */
  params: ParamEntry[];
  source: string;
  /** Not saved yet: the name may still change. */
  isNew: boolean;
}

let nextParamId = 1;
function toEntries(m: ScriptManifest): ParamEntry[] {
  return Object.entries(m.params ?? {}).map(([name, p]) => ({ id: nextParamId++, name, p }));
}
/** [E104] A free name for a copy: `<name>_copy`, then `_copy2`, `_copy3`...,
 *  trimmed so the result stays inside the engine's `[a-z0-9_]{3,32}` rule. */
function copyName(name: string, taken: Set<string>): string {
  // A copy of a copy is `foo_copy2`, not `foo_copy_copy`.
  const stripped = name.replace(/_copy\d*$/, '');
  const stem = stripped.length >= 3 ? stripped : name;
  for (let i = 1; i < 1000; i++) {
    const suffix = i === 1 ? '_copy' : `_copy${i}`;
    const candidate = `${stem.slice(0, 32 - suffix.length)}${suffix}`;
    if (!taken.has(candidate)) return candidate;
  }
  return `${stem.slice(0, 27)}_copy`;
}
function draftOf(manifest: ScriptManifest, source: string, isNew: boolean): Draft {
  return { manifest, params: toEntries(manifest), source, isNew };
}

function num(v: unknown): string {
  if (v === null || v === undefined) return '';
  return String(v);
}

function money(v: string | number | null | undefined): string {
  const n = Number(v ?? 0);
  return `${n >= 0 ? '+' : '−'}$${Math.abs(n).toFixed(2)}`;
}

function problemsOf(e: unknown): string[] {
  const p = (e as { problems?: string[] })?.problems;
  if (Array.isArray(p) && p.length) return p;
  return [e instanceof Error ? e.message : String(e)];
}

// ── Code editor: a textarea with a line-number gutter ─────────────────────────

/** Shared with Build a Raptor ([E123]). */
export function CodeEditor({ value, onChange, disabled }: { value: string; onChange: (v: string) => void; disabled?: boolean }) {
  const gutter = useRef<HTMLDivElement>(null);
  const lines = value.split('\n').length;
  return (
    <div className="flex rounded border border-[#1e1e32] bg-[#07070f] overflow-hidden h-[460px]">
      <div
        ref={gutter}
        aria-hidden
        className="select-none text-right pr-2 pl-2 py-2 text-[11px] leading-[18px] font-mono text-gray-600 bg-[#0a0a14] border-r border-[#1e1e32] overflow-hidden"
      >
        {Array.from({ length: lines }, (_, i) => <div key={i}>{i + 1}</div>)}
      </div>
      <textarea
        value={value}
        disabled={disabled}
        spellCheck={false}
        aria-label="Script source"
        onChange={(e) => onChange(e.target.value)}
        onScroll={(e) => { if (gutter.current) gutter.current.scrollTop = e.currentTarget.scrollTop; }}
        onKeyDown={(e) => {
          // Tab indents instead of leaving the editor.
          if (e.key === 'Tab' && !e.shiftKey) {
            e.preventDefault();
            const t = e.currentTarget;
            const { selectionStart: a, selectionEnd: b } = t;
            const next = value.slice(0, a) + '    ' + value.slice(b);
            onChange(next);
            requestAnimationFrame(() => { t.selectionStart = t.selectionEnd = a + 4; });
          }
        }}
        className="flex-1 resize-none bg-transparent px-3 py-2 text-[12px] leading-[18px] font-mono text-gray-200 focus:outline-none whitespace-pre overflow-auto"
      />
    </div>
  );
}

// ── Manifest form ─────────────────────────────────────────────────────────────

function ParamRow({ name, p, onName, onChange, onRemove, disabled }: {
  name: string; p: ScriptParam; onName: (n: string) => void; onChange: (p: ScriptParam) => void;
  onRemove: () => void; disabled?: boolean;
}) {
  return (
    <div className="grid grid-cols-12 gap-2 items-start">
      <input className={`${inputCls} col-span-2`} value={name} disabled={disabled} placeholder="name"
             onChange={(e) => onName(e.target.value)} aria-label="Parameter name" />
      <select className={`${inputCls} col-span-2`} value={p.type} disabled={disabled} aria-label="Parameter type"
              onChange={(e) => {
                const type = e.target.value as ScriptParamType;
                onChange({ ...p, type, default: type === 'bool' ? false : 0 });
              }}>
        <option value="decimal">decimal</option>
        <option value="int">int</option>
        <option value="bool">bool</option>
      </select>
      {p.type === 'bool' ? (
        <select className={`${inputCls} col-span-2`} value={String(p.default)} disabled={disabled} aria-label="Default"
                onChange={(e) => onChange({ ...p, default: e.target.value === 'true' })}>
          <option value="true">true</option>
          <option value="false">false</option>
        </select>
      ) : (
        <input className={`${inputCls} col-span-2`} value={num(p.default)} disabled={disabled} placeholder="default"
               aria-label="Default" onChange={(e) => onChange({ ...p, default: e.target.value })} />
      )}
      <input className={`${inputCls} col-span-1`} value={num(p.min)} disabled={disabled || p.type === 'bool'} placeholder="min"
             aria-label="Minimum" onChange={(e) => onChange({ ...p, min: e.target.value === '' ? null : e.target.value })} />
      <input className={`${inputCls} col-span-1`} value={num(p.max)} disabled={disabled || p.type === 'bool'} placeholder="max"
             aria-label="Maximum" onChange={(e) => onChange({ ...p, max: e.target.value === '' ? null : e.target.value })} />
      <input className={`${inputCls} col-span-3`} value={p.description ?? ''} disabled={disabled} placeholder="what it does"
             aria-label="Description" onChange={(e) => onChange({ ...p, description: e.target.value })} />
      <button type="button" className={`${btnPlain} col-span-1`} disabled={disabled} onClick={onRemove} aria-label={`Remove ${name}`}>✕</button>
    </div>
  );
}

function ManifestForm({ draft, setDraft, disabled }: { draft: Draft; setDraft: (d: Draft) => void; disabled?: boolean }) {
  const m = draft.manifest;
  const set = (patch: Partial<ScriptManifest>) => setDraft({ ...draft, manifest: { ...m, ...patch } });
  const toggle = (list: string[], v: string) => (list.includes(v) ? list.filter((x) => x !== v) : [...list, v]);
  const setParams = (params: ParamEntry[]) => setDraft({ ...draft, params });
  const update = (id: number, patch: Partial<ParamEntry>) =>
    setParams(draft.params.map((e) => (e.id === id ? { ...e, ...patch } : e)));

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-1 sm:grid-cols-4 gap-3">
        <div>
          <label className={labelCls} htmlFor="viper-name">Name {draft.isNew ? '' : '(fixed once saved)'}</label>
          <input id="viper-name" className={inputCls} value={m.name} disabled={disabled || !draft.isNew}
                 onChange={(e) => set({ name: e.target.value.toLowerCase() })} placeholder="fade_spikes" />
        </div>
        <div>
          <label className={labelCls} htmlFor="viper-display">Display name</label>
          <input id="viper-display" className={inputCls} value={m.display_name} disabled={disabled}
                 onChange={(e) => set({ display_name: e.target.value })} />
        </div>
        <div>
          <label className={labelCls} htmlFor="viper-cap">Max exposure (USD)</label>
          <input id="viper-cap" className={inputCls} value={num(m.max_exposure_usdc)} disabled={disabled}
                 onChange={(e) => set({ max_exposure_usdc: e.target.value })} />
        </div>
        <div>
          <label className={labelCls} htmlFor="viper-sell-slip">Max sell slippage</label>
          <input id="viper-sell-slip" className={inputCls} value={num(m.max_sell_slippage ?? '')} disabled={disabled}
                 placeholder={`${SELL_SLIPPAGE_DEFAULT} (default)`}
                 onChange={(e) => set({ max_sell_slippage: e.target.value })}
                 title={`A sale the script prices lower than this far under the bid is raised to this distance, and the exit's reason says so. ${SELL_SLIPPAGE_MIN} to ${SELL_SLIPPAGE_MAX}; empty keeps the default ${SELL_SLIPPAGE_DEFAULT}. Raise it for a stop on a thin 15-minute book that keeps filling in part. Only scripts that sell before settlement use it.`} />
        </div>
      </div>
      <div>
        <label className={labelCls} htmlFor="viper-desc">Description</label>
        <input id="viper-desc" className={inputCls} value={m.description ?? ''} disabled={disabled}
               onChange={(e) => set({ description: e.target.value })} />
        {/* [E114] The manifest's api_version, read-only: the engine stamps level 2 on
            save when the viper needs it (E130), so there is nothing to choose; the
            line exists so the field is visible here and not only in the manifest
            file or the import panel. */}
        <p className="mt-1 text-[10px] font-mono text-gray-500"
           title="The script API level this viper's manifest declares (api_version). Level 2 adds watched markets, baskets and ctx.peers, ctx.asset and ctx.squadron_id; it is set when you save a viper that uses them. A viper that needs a higher level than the engine provides is refused at import, with both levels named.">
          Script API level {m.api_version ?? 1}
        </p>
      </div>
      <div>
        {/* [E123] Which scripted raptors the script reads, for the viper card's
            "needs" line. Display only: the script reads () for a missing one. */}
        <label className={labelCls} htmlFor="viper-signals">Signals it reads (scripted raptors, comma-separated: raptor_name or raptor_name.field)</label>
        <input id="viper-signals" className={inputCls} value={(m.requires_signals ?? []).join(', ')} disabled={disabled} placeholder="my_raptor.value"
               onChange={(e) => set({ requires_signals: e.target.value.split(',').map((s) => s.trim().toLowerCase()).filter(Boolean) })}
               title="Read in the script as ctx.signals.<raptor>.<field>, or () while that raptor has no fresh sample. Listing them here lets the viper card say which are provided on this instance." />
      </div>
      <div>
        {/* [E130] Markets the engine streams for this script beyond its own
            squadron's: today the hourly "above" strike ladder for the
            squadron's coin, read as ctx.watch.<name>. */}
        <label className={labelCls}>Markets it watches (read as ctx.watch.&lt;name&gt;, at most 2)</label>
        {(m.watch ?? []).map((w, i) => (
          <div key={i} className="flex flex-wrap items-center gap-2 mb-1">
            <input aria-label="Watch name" className={`${inputCls} w-32`} value={w.name} disabled={disabled}
                   onChange={(e) => set({ watch: (m.watch ?? []).map((x, j) => j === i ? { ...x, name: e.target.value.trim().toLowerCase() } : x) })} />
            <span className="text-xs text-gray-400" title="The hourly &quot;above $X&quot; ladder for the squadron's coin that closes at the top of the coming hour, with an engine probit fit (center, sigma). Polymarket International lists Bitcoin and Ethereum; Kalshi lists its hourly series; elsewhere ctx.watch_status says why it is ().">strike ladder</span>
            <label className="text-xs text-gray-400" htmlFor={`watch-n-${i}`}>strikes</label>
            <input id={`watch-n-${i}`} type="number" min={2} max={30} step={1} className={`${inputCls} w-20`} value={w.near_money ?? 12} disabled={disabled}
                   title="How many strikes nearest the price to stream (2-30)."
                   onChange={(e) => set({ watch: (m.watch ?? []).map((x, j) => j === i ? { ...x, near_money: Number(e.target.value) } : x) })} />
            <button type="button" className="text-xs text-red-400 hover:text-red-300" disabled={disabled}
                    onClick={() => set({ watch: (m.watch ?? []).filter((_, j) => j !== i) })}>Remove</button>
          </div>
        ))}
        {(m.watch ?? []).length < 2 && (
          <button type="button" className="text-xs text-blue-400 hover:text-blue-300" disabled={disabled}
                  onClick={() => {
                    const taken = new Set((m.watch ?? []).map((w) => w.name));
                    const name = ['ladder', 'ladder2', 'ladder3'].find((n) => !taken.has(n)) ?? 'ladder';
                    set({ watch: [...(m.watch ?? []), { name, kind: 'strike_ladder', near_money: 12 }] });
                  }}>
            + Watch the hourly strike ladder
          </button>
        )}
      </div>
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <div>
          <label className={labelCls}>Market classes it flies</label>
          <div className="flex flex-wrap gap-3">
            {CLASSES.map((c) => (
              <label key={c} className="flex items-center gap-1.5 text-xs font-mono text-gray-300"
                     title={CLASS_LABELS[c]?.hint}>
                <input type="checkbox" checked={m.classes.includes(c)} disabled={disabled}
                       onChange={() => set({ classes: toggle(m.classes, c) })} />
                {CLASS_LABELS[c]?.label ?? c}
              </label>
            ))}
          </div>
        </div>
        <div>
          <label className={labelCls} htmlFor="viper-market">Market it trades</label>
          <select id="viper-market" className={inputCls} value={m.market ?? 'hourly'} disabled={disabled}
                  onChange={(e) => set({ market: e.target.value as ScriptManifest['market'] })}
                  title="Each squadron flies an hourly market, a window/daily market and, where the venue lists one and it is switched on, an ultra-short (15-minute) market. The script runs against the one chosen here; without it on a squadron, it holds and says why.">
            <option value="hourly">Hourly (the squadron&apos;s primary)</option>
            <option value="window">Window / daily</option>
            <option value="ultra_short">Ultra-short (15-minute)</option>
          </select>
        </div>
        <div>
          <label className={labelCls}>Venues (none ticked: every venue)</label>
          <div className="flex flex-wrap gap-3">
            {VENUES.map((v) => (
              <label key={v.id} className="flex items-center gap-1.5 text-xs font-mono text-gray-300">
                <input type="checkbox" checked={m.venues.includes(v.id)} disabled={disabled}
                       onChange={() => set({ venues: toggle(m.venues, v.id) })} />
                {v.label}
              </label>
            ))}
          </div>
        </div>
      </div>
      <div className="space-y-2">
        <div className="flex items-center justify-between">
          <label className={labelCls}>Parameters (read as ctx.params.&lt;name&gt;; edited on the Settings tab)</label>
          <button type="button" className={btnPlain} disabled={disabled}
                  onClick={() => {
                    let i = draft.params.length + 1;
                    while (draft.params.some((e) => e.name === `param_${i}`)) i++;
                    setParams([...draft.params, { id: nextParamId++, name: `param_${i}`, p: { type: 'decimal', default: 0, description: '' } }]);
                  }}>
            + Parameter
          </button>
        </div>
        {draft.params.length === 0 && <p className="text-[10px] font-mono text-gray-600">No parameters.</p>}
        {draft.params.length > 0 && (
          // Column headers: the inputs' placeholders vanish once a value is in,
          // leaving a row of bare numbers. Spans mirror ParamRow's grid.
          <div className="grid grid-cols-12 gap-2 text-[10px] font-mono uppercase tracking-wider text-gray-500" aria-hidden>
            <span className="col-span-2">Name</span>
            <span className="col-span-2">Type</span>
            <span className="col-span-2">Default</span>
            <span className="col-span-1">Min</span>
            <span className="col-span-1">Max</span>
            <span className="col-span-3">Description</span>
          </div>
        )}
        {draft.params.map((e) => (
          <ParamRow key={e.id} name={e.name} p={e.p} disabled={disabled}
                    onName={(n) => update(e.id, { name: n.toLowerCase() })}
                    onChange={(np) => update(e.id, { p: np })}
                    onRemove={() => setParams(draft.params.filter((x) => x.id !== e.id))} />
        ))}
      </div>
    </div>
  );
}

const finite = (v: unknown) => v !== '' && v !== null && v !== undefined && Number.isFinite(Number(v));

/** The manifest as the engine expects it (numbers as numbers), or the
 *  problems that would otherwise be sent silently: an unparsable bound would
 *  serialize as null and drop, a duplicate name would drop a parameter. */
function normalized(d: Draft): { manifest: ScriptManifest; problems: string[] } {
  const problems: string[] = [];
  const params: Record<string, ScriptParam> = {};
  for (const { name, p } of d.params) {
    if (!name.trim()) { problems.push('a parameter has no name'); continue; }
    if (params[name]) problems.push(`two parameters are named '${name}'`);
    for (const [label, v] of [['min', p.min], ['max', p.max]] as const) {
      if (v !== '' && v !== null && v !== undefined && !finite(v)) problems.push(`parameter '${name}': ${label} '${v}' is not a number`);
    }
    if (p.type !== 'bool') {
      if (!finite(p.default)) problems.push(`parameter '${name}': default '${num(p.default)}' is not a number`);
      else if (p.type === 'int' && !Number.isInteger(Number(p.default))) problems.push(`parameter '${name}': default ${num(p.default)} is not a whole number`);
    }
    params[name] = {
      ...p,
      default: p.type === 'bool' ? p.default === true || p.default === 'true' : Number(p.default),
      min: finite(p.min) ? Number(p.min) : null,
      max: finite(p.max) ? Number(p.max) : null,
    };
  }
  if (!finite(d.manifest.max_exposure_usdc) || Number(d.manifest.max_exposure_usdc) <= 0) {
    problems.push(`max exposure '${num(d.manifest.max_exposure_usdc)}' must be a number above 0`);
  }
  // [E113] Empty means the engine default and leaves the key out of the saved
  // manifest, so a file at the default stays readable by older builds.
  const slipRaw = d.manifest.max_sell_slippage;
  const slipEmpty = slipRaw === undefined || slipRaw === null || slipRaw === '';
  if (!slipEmpty && (!finite(slipRaw) || Number(slipRaw) < SELL_SLIPPAGE_MIN || Number(slipRaw) > SELL_SLIPPAGE_MAX)) {
    problems.push(`max sell slippage '${num(slipRaw)}' must be a number from ${SELL_SLIPPAGE_MIN} to ${SELL_SLIPPAGE_MAX}`);
  }
  // [E130] The engine checks the same rules; saying so here keeps the save
  // from failing with only the engine's message.
  const watchNames = (d.manifest.watch ?? []).map((w) => w.name);
  for (const n of new Set(watchNames.filter((n, i) => watchNames.indexOf(n) !== i))) problems.push(`watch name '${n}' is used twice`);
  for (const w of d.manifest.watch ?? []) {
    if (!/^[a-z][a-z0-9_]{0,31}$/.test(w.name)) problems.push(`watch name '${w.name}' must be 1-32 characters of a-z, 0-9 and _, starting with a letter`);
    const n = w.near_money ?? 12;
    if (!Number.isInteger(n) || n < 2 || n > 30) problems.push(`watch '${w.name}': strikes must be a whole number from 2 to 30`);
  }
  const { max_sell_slippage: _dropped, requires_signals: _signals, watch: _watch, ...rest } = d.manifest;
  const manifest: ScriptManifest = { ...rest, max_exposure_usdc: Number(d.manifest.max_exposure_usdc), params };
  if (!slipEmpty && Number(slipRaw) !== SELL_SLIPPAGE_DEFAULT) manifest.max_sell_slippage = Number(slipRaw);
  // [E123] Left out when empty, as the engine writes the file, so the saved
  // comparison and the digest see the same manifest.
  if (d.manifest.requires_signals?.length) manifest.requires_signals = d.manifest.requires_signals;
  // [E130] Likewise `watch`.
  if (d.manifest.watch?.length) manifest.watch = d.manifest.watch.map((w) => ({ ...w, near_money: w.near_money ?? 12 }));
  return { manifest, problems };
}

// ── Settings: switches, cap, schedule and parameter values ────────────────────

const DAY_LABELS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];

/** "Mon-Fri 09:30-16:00, Sat 10:00-12:00 ET": the engine's wording for a schedule ([E106]). */
function describeSchedule(windows: ScheduleWindow[]): string {
  const dayRange = (days: number[]) => {
    const d = Array.from(new Set(days.filter((x) => x >= 1 && x <= 7))).sort((a, b) => a - b);
    if (d.length === 7) return 'every day';
    const consecutive = d.length >= 3 && d.every((x, i) => i === 0 || x === d[i - 1] + 1);
    return consecutive ? `${DAY_LABELS[d[0] - 1]}-${DAY_LABELS[d[d.length - 1] - 1]}` : d.map((x) => DAY_LABELS[x - 1]).join(', ');
  };
  const span = (w: ScheduleWindow) => (w.start === '00:00' && (w.end === '00:00' || w.end === '24:00') ? 'all day' : `${w.start}-${w.end}`);
  return `${windows.map((w) => `${dayRange(w.days)} ${span(w)}`).join(', ')} ET`;
}

function SettingsPanel({ name, manifest, cfg, instanceGhost, paperCount, paperPnl, onSaved }: {
  name: string; manifest: ScriptManifest; cfg: CustomViperConfig; instanceGhost: boolean;
  paperCount: number; paperPnl: string; onSaved: () => void;
}) {
  const [confirm, confirmDialog] = useConfirm();
  const [cap, setCap] = useState(num(cfg.max_exposure_usdc));
  const [values, setValues] = useState<Record<string, string>>({});
  // [E106] The schedule being edited; saved with its own button because a
  // half-built window must not be sent along with a parameter change.
  const [windows, setWindows] = useState<ScheduleWindow[]>(cfg.schedule ?? []);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const enabled = cfg.enabled ?? true;
  const live = cfg.live ?? false;
  const basketsLive = cfg.baskets_live ?? false;
  const repair = cfg.basket_repair ?? 'flatten';

  // Keyed on content, not object identity: the list and config refresh in the
  // background, and a new object with the same values must not wipe what the
  // operator is typing.
  const cfgKey = JSON.stringify(cfg);
  const paramsKey = JSON.stringify(manifest.params ?? {});
  useEffect(() => {
    setCap(num(cfg.max_exposure_usdc));
    const v: Record<string, string> = {};
    for (const [k, p] of Object.entries(manifest.params ?? {})) v[k] = num(cfg.params?.[k] ?? p.default);
    setValues(v);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [name, cfgKey, paramsKey]);
  // [E106] The schedule resets only when the saved schedule itself changes:
  // saving Live, the cap or a parameter refreshes the config, and that must
  // not wipe windows still being built.
  const scheduleKey = JSON.stringify(cfg.schedule ?? []);
  useEffect(() => {
    setWindows((cfg.schedule ?? []).map((w) => ({ ...w, days: [...w.days] })));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [name, scheduleKey]);
  // The engine enforces the lower of the manifest's cap and the operator's.
  const manifestCap = Number(manifest.max_exposure_usdc);
  const effectiveCap = cfg.max_exposure_usdc != null && cfg.max_exposure_usdc !== ''
    ? Math.min(Number(cfg.max_exposure_usdc), manifestCap) : manifestCap;
  // [B107] What the values being typed would cap at, and a warning when a full
  // order at the script's own price ceiling cannot fit. Only for scripts that
  // name their size `contracts` or `shares` and their ceiling `max_ask` or
  // `max_price` (the templates do); the engine's refusal covers the rest.
  const typedCap = cap !== '' && Number(cap) > 0 ? Math.min(Number(cap), manifestCap) : manifestCap;
  const sizeKey = ['contracts', 'shares'].find((k) => manifest.params?.[k]);
  const ceilKey = ['max_ask', 'max_price'].find((k) => manifest.params?.[k]);
  const fullOrder = sizeKey && ceilKey ? Number(values[sizeKey]) * Number(values[ceilKey]) : NaN;
  const sizeWarning = Number.isFinite(fullOrder) && fullOrder >= typedCap
    ? `${values[sizeKey!]} ${sizeKey} at ${ceilKey} ${values[ceilKey!]} is $${fullOrder.toFixed(2)} before fees, at or over the cap in force ($${typedCap}); fees come on top. Such a buy will be refused. Raise ${cap !== '' && Number(cap) < manifestCap ? 'your cap' : "Max exposure in the editor above (the script's own cap)"}, or lower ${sizeKey}.`
    : null;
  const capNote = cfg.max_exposure_usdc != null && cfg.max_exposure_usdc !== '' && Number(cfg.max_exposure_usdc) > manifestCap
    ? `Your saved cap $${num(cfg.max_exposure_usdc)} is above the script's own cap $${manifestCap}, so $${manifestCap} applies.`
    : null;

  const patch = async (entry: CustomViperConfig, done: string) => {
    setBusy(true); setError(null);
    try {
      await patchConfig({ custom_vipers: { [name]: entry } });
      onSaved();
      toast.success(done);
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      setError(msg);
      toast.error(`Not saved: ${msg}`);
    } finally {
      setBusy(false);
    }
  };

  const setLive = async (on: boolean) => {
    if (on) {
      const ok = await confirm({
        title: `Put ${manifest.display_name} on live?`,
        tone: 'danger',
        confirmLabel: 'Go live',
        body: (
          <div className="space-y-2 text-xs font-mono text-gray-300">
            <p>
              {instanceGhost
                ? 'The instance is in ghost mode, so its orders are ghost orders (simulated fills) until the instance itself goes live. Then they are real.'
                : 'The instance is live: this viper will place real orders with real money.'}
            </p>
            <p>
              It may hold up to <span className="text-gray-100">${effectiveCap}</span> at
              a time. The engine enforces that cap, the daily drawdown limit, and every price and size check, whatever the script returns.
            </p>
            <p>
              Its paper record so far: {paperCount} scored trade{paperCount === 1 ? '' : 's'}, {money(paperPnl)} net.
              {paperCount < 20 && ' That is too few trades to tell skill from luck.'}
            </p>
            <p>
              Live applies on every armed squadron where it is not set to <span className="text-gray-100">Paper here</span> (a switch on each squadron&apos;s script card). Held squadrons stay paper until you arm them.
            </p>
            <p className="text-gray-500">Taking it off live later stops new entries; what it holds keeps its stop and take-profit until it closes.</p>
          </div>
        ),
      });
      if (!ok) return;
    }
    await patch({ live: on }, !on
      ? `${manifest.display_name} is back on paper. What it holds keeps its exits until it closes.`
      : instanceGhost
        ? `${manifest.display_name} is set to live. The instance is in simulation, so it still paper-trades.`
        : `${manifest.display_name} is live: it sends real orders from the next tick.`);
  };

  // [E130] Live baskets: real multi-leg orders, so their own switch.
  const setBasketsLive = async (on: boolean) => {
    if (on) {
      const ok = await confirm({
        title: `Send ${manifest.display_name}'s baskets live?`,
        tone: 'danger',
        confirmLabel: 'Baskets live',
        body: (
          <div className="space-y-2 text-xs font-mono text-gray-300">
            <p>While the viper is Live, a basket it returns is sent as real orders, <span className="text-gray-100">one leg at a time</span>, thinnest ask first. No venue offers an all-or-none order across markets.</p>
            <p>If a later leg fills nothing, the legs already bought are {repair === 'flatten' ? 'sold back at the bid, within the viper\u2019s sell-slippage cap: a small loss instead of a one-sided position' : 'kept to settlement and flagged on the card: a one-sided position'}. The first leg may fill only part; that sets the size of every later leg, which must then fill in full.</p>
            <p>The basket&apos;s whole cost, plus the fees to sell every leg back, counts against the cap before the first leg goes out.</p>
            <p className="text-gray-500">Paper baskets fill every leg at once; live ones will do worse than the paper record when legs move between orders.</p>
          </div>
        ),
      });
      if (!ok) return;
    }
    await patch({ baskets_live: on }, on
      ? `${manifest.display_name}'s baskets go live while the viper is Live.`
      : `${manifest.display_name}'s baskets are back on paper.`);
  };

  const capChanged = cap !== num(cfg.max_exposure_usdc);
  const saveValues = async () => {
    // Checked here because the engine quietly falls back to the default for a
    // value it cannot use, and the operator would never know.
    const bad: string[] = [];
    const params: Record<string, number | boolean | null> = {};
    for (const [k, p] of Object.entries(manifest.params ?? {})) {
      const v = values[k];
      // [B132] A field the operator cleared is sent as null, which removes the
      // stored override so the manifest default applies again. The engine
      // now merges params key by key, so an omitted key would keep the old
      // override instead of dropping it as the wholesale replace used to.
      if (v === undefined || v === '') { params[k] = null; continue; }
      if (p.type === 'bool') { params[k] = v === 'true'; continue; }
      const n = Number(v);
      if (!Number.isFinite(n)) { bad.push(`${k}: '${v}' is not a number`); continue; }
      if (p.type === 'int' && !Number.isInteger(n)) { bad.push(`${k}: ${v} is not a whole number`); continue; }
      if (p.min != null && p.min !== '' && n < Number(p.min)) { bad.push(`${k}: ${v} is below the minimum ${p.min}`); continue; }
      if (p.max != null && p.max !== '' && n > Number(p.max)) { bad.push(`${k}: ${v} is above the maximum ${p.max}`); continue; }
      params[k] = n;
    }
    if (cap !== '' && (!Number.isFinite(Number(cap)) || Number(cap) <= 0)) bad.push(`your cap '${cap}' must be a number above 0, or blank`);
    // [B107] The engine enforces the lower cap, so one above the manifest's
    // does nothing; it refuses the save, and this says why before it does.
    // Only a cap the operator changed is checked and sent: a stored cap left
    // above a manifest that was lowered later must not block saving a param.
    else if (capChanged && cap !== '' && Number(cap) > manifestCap) bad.push(`your cap $${cap} is above the script's own cap $${manifestCap}, and the lower of the two applies. Raise Max exposure in the editor above first, or set $${manifestCap} or less`);
    if (bad.length) {
      setError(bad.join('\n'));
      toast.error(`Not saved: ${bad.length} value${bad.length === 1 ? '' : 's'} out of range. See the list at the top of Settings.`);
      return;
    }
    const entry: CustomViperConfig = { params };
    if (capChanged) entry.max_exposure_usdc = cap === '' ? null : cap;
    await patch(entry, `Saved ${manifest.display_name}'s values. They apply from the next tick.`);
  };

  // [E106] Schedule editing. The engine validates again and refuses a bad
  // window with its reason; these checks only say it sooner.
  const scheduleChanged = JSON.stringify(windows) !== JSON.stringify(cfg.schedule ?? []);
  const scheduleProblems: string[] = windows.flatMap((w, i) => {
    const out: string[] = [];
    if (w.days.length === 0) out.push(`window ${i + 1}: pick at least one day`);
    if (!/^\d\d:\d\d$/.test(w.start) || !/^\d\d:\d\d$/.test(w.end)) out.push(`window ${i + 1}: start and end need a time`);
    else if (w.start === w.end && w.start !== '00:00') out.push(`window ${i + 1}: start and end are both ${w.start} (00:00 to 00:00 means all day)`);
    return out;
  });
  const saveSchedule = async () => {
    if (scheduleProblems.length) { setError(scheduleProblems.join('\n')); toast.error('Not saved: fix the schedule first.'); return; }
    await patch(
      { schedule: windows.length ? windows : null },
      windows.length ? `Saved ${manifest.display_name}'s schedule: ${describeSchedule(windows)}.` : `${manifest.display_name} now trades at any time.`,
    );
  };
  const updateWindow = (i: number, w: ScheduleWindow) => setWindows(windows.map((x, j) => (j === i ? w : x)));
  const toggleDay = (i: number, d: number) => {
    const w = windows[i];
    const days = w.days.includes(d) ? w.days.filter((x) => x !== d) : [...w.days, d].sort((a, b) => a - b);
    updateWindow(i, { ...w, days });
  };

  return (
    <div className="space-y-4">
      {confirmDialog}
      {error && <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs font-mono text-red-300 whitespace-pre-wrap">{error}</div>}
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div className="card p-3 border border-[#1e1e32] space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-xs font-mono text-gray-200">Enabled</span>
            <button className={enabled ? btnPrimary : btnPlain} disabled={busy} aria-pressed={enabled}
                    onClick={() => patch({ enabled: !enabled }, `${manifest.display_name} switched ${enabled ? 'off' : 'on'}.`)}>{enabled ? 'On' : 'Off'}</button>
          </div>
          <p className="text-[10px] font-mono text-gray-500">
            Off stops new entries. Positions it holds keep their exits until they close or settle. This sets every
            squadron, including any you switched off on a squadron&apos;s own card.
          </p>
        </div>
        <div className={`card p-3 border space-y-2 ${live ? 'border-red-500/40' : 'border-[#1e1e32]'}`}>
          <div className="flex items-center justify-between">
            <span className="text-xs font-mono text-gray-200">Live</span>
            <button className={live ? btnDanger : btnPlain} disabled={busy} aria-pressed={live}
                    onClick={() => setLive(!live)}>{live ? 'Live' : 'Paper'}</button>
          </div>
          <p className="text-[10px] font-mono text-gray-500">
            {live
              ? instanceGhost
                ? 'Live, on an instance in ghost mode: ghost orders (simulated fills) until the instance goes live.'
                : 'Live: real orders with real money.'
              : 'Paper: trades in its own ledger. Nothing reaches the venue.'}
          </p>
        </div>
      </div>

      {/* [E130] Baskets: only for a script that returns `basket:`. */}
      <div className={`card p-3 border space-y-2 ${basketsLive && live ? 'border-red-500/40' : 'border-[#1e1e32]'}`}>
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-mono text-gray-200">Baskets</span>
          <div className="flex items-center gap-2">
            <label className="text-[10px] font-mono text-gray-500" htmlFor="basket-repair"
                   title="What a live basket does with the legs already bought when a later leg fills nothing.">If a leg fails</label>
            <select id="basket-repair" className="bg-[#0f0f1a] border border-[#2a2a40] rounded px-1 py-0.5 text-[11px] font-mono text-gray-200"
                    value={repair} disabled={busy}
                    onChange={(e) => patch({ basket_repair: e.target.value as 'flatten' | 'hold' },
                      e.target.value === 'flatten' ? 'Failed baskets sell their filled legs back.' : 'Failed baskets keep their filled legs to settlement.')}>
              <option value="flatten">sell the filled legs</option>
              <option value="hold">keep the filled legs</option>
            </select>
            <button className={basketsLive ? btnDanger : btnPlain} disabled={busy} aria-pressed={basketsLive}
                    onClick={() => setBasketsLive(!basketsLive)}>{basketsLive ? 'Live' : 'Paper'}</button>
          </div>
        </div>
        <p className="text-[10px] font-mono text-gray-500">
          For a script that returns <code>basket:</code>. {basketsLive
            ? live
              ? 'Baskets are sent as real orders, leg by leg, thinnest ask first.'
              : 'Baskets live, but the viper is on paper: baskets stay on paper until Live is on.'
            : 'Baskets paper-trade, even while the viper is Live on single buys.'}
        </p>
      </div>

      <div className="card p-3 border border-[#1e1e32] space-y-3">
        <div className="flex items-center justify-between">
          <span className="text-xs font-mono text-gray-200">Schedule (Eastern time)</span>
          <span className="text-[11px] font-mono text-gray-500">
            {(cfg.schedule ?? []).length ? `Entries allowed ${describeSchedule(cfg.schedule ?? [])}` : 'No schedule: entries at any time'}
          </span>
        </div>
        <p className="text-[10px] font-mono text-gray-500">
          Outside every window the viper opens nothing and its card says so. Positions it holds keep their exits around the
          clock. An end at or before the start runs overnight into the next day; 00:00 as the end means midnight, and 00:00 to 00:00 is all day. Daylight
          saving is applied. The schedule is instance-wide, like Live.
        </p>
        {windows.map((w, i) => (
          <div key={i} className="flex flex-wrap items-center gap-2 rounded border border-[#1e1e32] px-2 py-2">
            <div className="flex gap-1">
              {DAY_LABELS.map((label, idx) => {
                const d = idx + 1;
                const on = w.days.includes(d);
                return (
                  <button key={d} type="button" aria-pressed={on} disabled={busy}
                          className={`px-1.5 py-0.5 rounded border text-[10px] font-mono ${on ? 'border-teal-500/50 bg-teal-500/10 text-teal-200' : 'border-[#1e1e32] text-gray-500'}`}
                          onClick={() => toggleDay(i, d)}>{label}</button>
                );
              })}
            </div>
            <label className="text-[10px] font-mono text-gray-500">from
              <input type="time" step={60} className={`${inputCls} ml-1 w-28 inline-block`} value={w.start} disabled={busy}
                     onChange={(e) => updateWindow(i, { ...w, start: e.target.value })} />
            </label>
            <label className="text-[10px] font-mono text-gray-500">to
              <input type="time" step={60} className={`${inputCls} ml-1 w-28 inline-block`} value={w.end} disabled={busy}
                     onChange={(e) => updateWindow(i, { ...w, end: e.target.value })} />
            </label>
            <button type="button" className={btnPlain} disabled={busy} onClick={() => setWindows(windows.filter((_, j) => j !== i))}>Remove</button>
          </div>
        ))}
        <div className="flex flex-wrap items-center gap-2">
          <button type="button" className={btnPlain} disabled={busy}
                  onClick={() => setWindows([...windows, { days: [1, 2, 3, 4, 5], start: '09:30', end: '16:00' }])}>Add window</button>
          <button type="button" className={btnPrimary} disabled={busy || !scheduleChanged} onClick={saveSchedule}>
            {windows.length ? 'Save schedule' : (cfg.schedule ?? []).length ? 'Save: trade at any time' : 'Save schedule'}
          </button>
          {scheduleChanged && scheduleProblems.length > 0 && (
            <span className="text-[10px] font-mono text-amber-300">{scheduleProblems[0]}</span>
          )}
        </div>
      </div>

      <div className="card p-3 border border-[#1e1e32] space-y-3">
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
          <div>
            <label className={labelCls}>Your cap (USD; blank: the manifest&apos;s ${num(manifest.max_exposure_usdc)})</label>
            <input className={inputCls} value={cap} onChange={(e) => setCap(e.target.value)} placeholder={num(manifest.max_exposure_usdc)} />
            <p className="text-[10px] font-mono text-gray-600 mt-1">The lower of the two applies: now ${typedCap}.</p>
          </div>
        </div>
        {(capNote || sizeWarning) && (
          <div className="rounded border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-[11px] font-mono text-amber-200 space-y-1">
            {capNote && <p>{capNote}</p>}
            {sizeWarning && <p>{sizeWarning}</p>}
          </div>
        )}
        {Object.keys(manifest.params ?? {}).length > 0 && (
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
            {Object.entries(manifest.params).map(([k, p]) => (
              <div key={k}>
                <label className={labelCls}>
                  {k} <span className="normal-case text-gray-600">({p.type}{p.min != null || p.max != null ? `, ${num(p.min)}–${num(p.max)}` : ''})</span>
                </label>
                {p.type === 'bool' ? (
                  <select className={inputCls} value={values[k] ?? ''} onChange={(e) => setValues({ ...values, [k]: e.target.value })}>
                    <option value="true">true</option>
                    <option value="false">false</option>
                  </select>
                ) : (
                  <input className={inputCls} value={values[k] ?? ''} onChange={(e) => setValues({ ...values, [k]: e.target.value })} />
                )}
                {p.description && <p className="text-[10px] font-mono text-gray-600 mt-1">{p.description}</p>}
              </div>
            ))}
          </div>
        )}
        <div className="flex gap-2">
          <button className={btnPrimary} disabled={busy} onClick={saveValues}>Save values</button>
          <button className={btnPlain} disabled={busy}
                  onClick={async () => {
                    if (!(await confirm({ title: 'Reset the viper’s memory?', body: 'Clears the `this` state the script keeps between ticks, on every squadron. Positions are untouched.' }))) return;
                    try {
                      await resetScriptState(name);
                      setError(null);
                      toast.success(`Cleared ${manifest.display_name}'s memory on every squadron.`);
                    } catch (e) {
                      const msg = e instanceof Error ? e.message : String(e);
                      setError(msg);
                      toast.error(`Memory not reset: ${msg}`);
                    }
                  }}>
            Reset memory
          </button>
        </div>
        <p className="text-[10px] font-mono text-gray-600">
          A value outside the manifest&apos;s range, or of the wrong type, is ignored by the engine and the default applies.
        </p>
      </div>
    </div>
  );
}

// ── Where it runs ─────────────────────────────────────────────────────────────

const ago = (s: number | null | undefined) =>
  s == null ? '' : s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s / 60)}m ago` : `${Math.floor(s / 3600)}h ago`;

/** A status row this old means the squadron stopped ticking the viper. */
const STALE_SECS = 120;

/** Each running squadron of the viper's classes, and what the viper is doing
 *  there: joining, waiting for a market, ticking (with its last decision), or
 *  failing. The engine attaches a saved script on the squadron's next tick. */
function WhereItRuns({ item, squadrons, enabled, venue }: {
  item: ScriptListItem; squadrons: ScriptList['squadrons']; enabled: boolean; venue: string;
}) {
  const classes = item.manifest.classes ?? [];
  // An empty venue list means every venue.
  const venueOk = !item.manifest.venues?.length || item.manifest.venues.includes(venue);
  const venueLabel = VENUES.find((v) => v.id === venue)?.label ?? venue;
  const matching = venueOk ? squadrons.filter((s) => classes.includes(s.class)) : [];
  // Attached where its classes or venues no longer reach (the manifest was
  // narrowed): it stays on that squadron until the squadron moves on, and the
  // engine refuses it new entries there.
  const leftover = item.running_on.filter((a) => !matching.some((m) => m.squadron === a.squadron))
    .filter((a, i, all) => all.findIndex((x) => x.squadron === a.squadron) === i);

  const row = (squadron: string, cls: string, note?: string) => {
    // The newest, should a re-deployed squadron briefly have two loops.
    const a = item.running_on.filter((x) => x.squadron === squadron)
      .sort((x, y) => y.attached_at.localeCompare(x.attached_at))[0];
    const st = a?.status ?? null;
    let badge: { label: string; cls: string };
    let line: string | null = null;
    if (!a) {
      badge = { label: 'joining', cls: 'text-amber-300 border-amber-500/40' };
      line = 'Attaches on this squadron’s next tick.';
    } else if (!st) {
      badge = { label: 'attached', cls: 'text-teal-300 border-teal-500/40' };
      line = 'Waiting for its first tick here.';
    } else if (st.last_eval_secs_ago > STALE_SECS) {
      badge = { label: 'stalled', cls: 'text-red-300 border-red-500/40' };
      line = `No tick for ${ago(st.last_eval_secs_ago).replace(' ago', '')}. The squadron detail shows why.`;
    } else if (st.last_outcome === 'error' || st.last_outcome === 'timeout') {
      badge = { label: st.last_outcome, cls: 'text-red-300 border-red-500/40' };
      line = st.last_reason;
    } else if (st.last_reason === 'disabled in config') {
      badge = { label: 'off', cls: 'text-gray-500 border-gray-600/40' };
      line = 'Switched off on this squadron: no new entries; what it holds keeps its exits.';
    } else if (st.last_outcome === 'idle') {
      badge = { label: 'waiting', cls: 'text-gray-400 border-gray-600/40' };
      line = st.last_reason ?? 'waiting for a tradeable market';
    } else {
      badge = { label: st.last_outcome === 'signal' ? 'signal' : 'running', cls: 'text-teal-300 border-teal-500/40' };
      line = st.last_reason ? `${st.last_outcome === 'signal' ? 'entry' : 'hold'}: ${st.last_reason}` : null;
    }
    // [B173] A script failing on some ticks still ticks: say so over "running".
    if ((a?.health?.errors ?? 0) > 0 && (badge.label === 'running' || badge.label === 'signal')) {
      badge = { label: 'errors', cls: 'text-red-300 border-red-500/40' };
    }
    return (
      <div key={squadron} className="rounded border border-[#1e1e32] px-2 py-1.5 space-y-0.5">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-mono text-gray-200">
            {squadron} <span className="text-gray-600">· {cls}</span>
          </span>
          <span className="flex items-center gap-2">
            {st && <span className="text-[10px] font-mono text-gray-500">ticked {ago(st.last_eval_secs_ago)}</span>}
            <span className={`text-[9px] font-mono uppercase border rounded px-1 ${badge.cls}`}>{badge.label}</span>
          </span>
        </div>
        {line && <div className="text-[10px] font-mono text-gray-400 break-words">{line}</div>}
        <ScriptHealthLine health={a?.health} />
        {st && st.refusals.length > 0 && (
          <div className="text-[10px] font-mono text-gray-500">
            Refused: {st.refusals.slice(0, 3).map((r) => `${r.reason} ×${r.count}`).join(' · ')}
          </div>
        )}
        {note && <div className="text-[10px] font-mono text-amber-300/80">{note}</div>}
      </div>
    );
  };

  return (
    <div className="card p-3 border border-[#1e1e32] space-y-2">
      <p className={labelCls}>Where it runs</p>
      {!enabled && (
        <p className="text-[10px] font-mono text-amber-300">
          Switched off in Settings: it stays attached and manages what it holds, but takes no new entries.
        </p>
      )}
      {!venueOk && (
        <p className="text-[11px] font-mono text-amber-300">
          Its venues leave out {venueLabel}, which this instance trades, so it joins no squadron here. Add {venueLabel} under
          Venues, or leave Venues empty for all of them.
        </p>
      )}
      {venueOk && matching.length === 0 && leftover.length === 0 && (
        <p className="text-[11px] font-mono text-gray-500">
          No {classes.join(' or ')} squadron is running on this instance. It joins one on that squadron&apos;s first tick
          once you deploy it.
        </p>
      )}
      {matching.map((s) => row(s.squadron, s.class))}
      {leftover.map((a) => row(a.squadron, a.class,
        `Its ${venueOk ? `classes no longer include ${a.class}` : `venues no longer include ${venueLabel}`}. It stays on this squadron, with no new entries, until the squadron moves to a new market.`))}
    </div>
  );
}

// ── Test run ──────────────────────────────────────────────────────────────────

function TestRunPanel({ name, squadrons, unsavedSource, isNew, manifest, manifestProblems }: {
  name: string; squadrons: { squadron: string; context_at: string }[]; unsavedSource: string | null; isNew: boolean;
  manifest: ScriptManifest; manifestProblems: string[];
}) {
  const [squadron, setSquadron] = useState(squadrons[0]?.squadron ?? '');
  const [useDraft, setUseDraft] = useState(true);
  const [result, setResult] = useState<ScriptDryRun | null>(null);
  const [error, setError] = useState<string[] | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => { if (!squadron && squadrons[0]) setSquadron(squadrons[0].squadron); }, [squadrons, squadron]);

  const run = async () => {
    if (manifestProblems.length) { setError(manifestProblems); setResult(null); return; }
    setBusy(true); setError(null); setResult(null);
    try {
      const draft = useDraft && unsavedSource !== null;
      setResult(await dryRunScript(name, squadron, draft ? unsavedSource : undefined, draft || isNew ? manifest : undefined));
    } catch (e) {
      setError(problemsOf(e));
    } finally {
      setBusy(false);
    }
  };

  if (squadrons.length === 0) {
    return (
      <p className="text-xs font-mono text-gray-500">
        No squadron has run a script yet, so there is no market to test against.
        {isNew
          ? ' Save this viper (it paper-trades until you put it on live): it joins every running squadron of its classes on that squadron’s next tick, and the test run works from then.'
          : ' It joins a running squadron of its classes on that squadron’s next tick; Where it runs, on the Script tab, shows when.'}
      </p>
    );
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-end gap-3">
        <div className="min-w-[200px]">
          <label className={labelCls}>Squadron</label>
          <select className={inputCls} value={squadron} onChange={(e) => setSquadron(e.target.value)}>
            {squadrons.map((s) => <option key={s.squadron} value={s.squadron}>{s.squadron}</option>)}
          </select>
        </div>
        {unsavedSource !== null && (
          <label className="flex items-center gap-1.5 text-xs font-mono text-gray-300 pb-1.5">
            <input type="checkbox" checked={useDraft} onChange={(e) => setUseDraft(e.target.checked)} />
            Use the editor&apos;s unsaved code
          </label>
        )}
        <button className={btnPrimary} disabled={busy || !squadron || (isNew && unsavedSource === null)} onClick={run}>
          {busy ? 'Running…' : 'Run'}
        </button>
      </div>
      <p className="text-[10px] font-mono text-gray-600">
        Evaluates entry(), and exit() for each paper position on that market, against the squadron&apos;s last market data,
        with this viper&apos;s parameters and a copy of its memory. Nothing is sent and nothing is recorded. ctx.exposure
        here counts paper positions only.
      </p>
      {error && <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs font-mono text-red-300 whitespace-pre-wrap">{error.join('\n')}</div>}
      {result && (
        <div className="space-y-2">
          <div className="text-[11px] font-mono text-gray-400">
            Market data from {new Date(result.context_at).toLocaleTimeString()} · {result.micros} µs
            {result.operations != null && result.max_operations != null
              && ` · ${peakText({ peak_operations: result.operations, max_operations: result.max_operations })}`}
          </div>
          <div className={`rounded border px-3 py-2 text-xs font-mono whitespace-pre-wrap ${result.entry.error ? 'border-red-500/30 bg-red-500/10 text-red-300' : 'border-teal-500/30 bg-teal-500/5 text-teal-200'}`}>
            entry(): {result.entry.error ?? result.entry.ok}
          </div>
          {result.exits.map((x) => (
            <div key={x.paper_row} className={`rounded border px-3 py-2 text-xs font-mono ${x.exit.error ? 'border-red-500/30 text-red-300' : 'border-[#1e1e32] text-gray-300'}`}>
              exit() on paper {x.side} #{x.paper_row}: {x.exit.error ?? x.exit.ok}
            </div>
          ))}
          <p className="text-[10px] font-mono text-gray-600">{result.note}</p>
          <details>
            <summary className="text-[11px] font-mono text-gray-400 cursor-pointer">The ctx the script saw</summary>
            <pre className="mt-2 text-[11px] font-mono text-gray-400 whitespace-pre-wrap max-h-80 overflow-auto">
              {JSON.stringify(result.context, null, 2)}
            </pre>
          </details>
        </div>
      )}
    </div>
  );
}

// ── Paper ledger ──────────────────────────────────────────────────────────────

function PaperPanel({ name }: { name: string }) {
  const { data } = useSWR(['script', name], () => getScript(name), { refreshInterval: 15_000 });
  const rows = data?.paper_rows ?? [];
  const s = data?.paper;
  return (
    <div className="space-y-3">
      {s && (
        <div className="flex flex-wrap gap-4 text-xs font-mono text-gray-300">
          <span>{s.open} open</span>
          <span>{s.closed} closed</span>
          <span>{s.wins} of {s.scored} won</span>
          <span className={Number(s.pnl) >= 0 ? 'text-emerald-300' : 'text-red-300'}>{money(s.pnl)} net</span>
          <span className="text-gray-500">fees ${Number(s.fees).toFixed(2)}</span>
        </div>
      )}
      {rows.length === 0 ? (
        <p className="text-xs font-mono text-gray-500">No paper trades yet.</p>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-[11px] font-mono">
            <thead className="text-gray-500 text-left">
              <tr>
                <th className="py-1 pr-3">Opened</th><th className="pr-3">Market</th><th className="pr-3">Side</th>
                <th className="pr-3">Entry</th><th className="pr-3">Shares</th><th className="pr-3">Exit</th>
                <th className="pr-3">P&amp;L</th><th className="pr-3">Why</th><th className="pr-3">Version</th>
              </tr>
            </thead>
            <tbody className="text-gray-300">
              {rows.map((r) => (
                <tr key={r.id} className="border-t border-[#1e1e32] align-top">
                  <td className="py-1 pr-3 whitespace-nowrap">{new Date(r.opened_at).toLocaleString()}</td>
                  <td className="pr-3">{r.market}</td>
                  <td className="pr-3">
                    {r.side}
                    {/* [E130] A basket leg: the summary above counts the basket once. */}
                    {r.basket_id != null && (
                      <span className="ml-1 text-[10px] text-sky-300" title={`Leg ${(r.leg_index ?? 0) + 1} of basket ${r.basket_id}. The basket is one position: the summary counts it once, and its P&L is the sum of its legs.`}>
                        basket leg {(r.leg_index ?? 0) + 1}
                      </span>
                    )}
                  </td>
                  <td className="pr-3">{Number(r.entry_price).toFixed(2)}</td>
                  <td className="pr-3">{Number(r.shares)}</td>
                  <td className="pr-3">{r.exit_price === null ? (r.closed_at ? '—' : 'open') : Number(r.exit_price).toFixed(2)}</td>
                  <td className={`pr-3 ${r.pnl === null ? 'text-gray-500' : Number(r.pnl) >= 0 ? 'text-emerald-300' : 'text-red-300'}`}>
                    {r.pnl === null ? (r.closed_at ? 'not scored' : '') : money(r.pnl)}
                  </td>
                  <td className="pr-3 text-gray-400">{r.exit_reason ?? r.entry_reason}</td>
                  <td className="pr-3 text-gray-500">{r.script_hash}{r.close_hash && r.close_hash !== r.script_hash ? `→${r.close_hash}` : ''}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

// ── Reference ─────────────────────────────────────────────────────────────────

function ReferencePanel() {
  const row = (k: string, v: string) => (
    <tr key={k} className="border-t border-[#1e1e32] align-top">
      <td className="py-1 pr-4 text-teal-300 whitespace-nowrap">{k}</td><td className="text-gray-400">{v}</td>
    </tr>
  );
  return (
    <div className="space-y-4 text-xs font-mono">
      <p className="text-gray-400">
        Numbers with a decimal point are exact decimals, the type the engine trades in. Whole numbers are integers and mix with
        decimals in arithmetic. A signal whose feed is not running on the squadron reads <span className="text-gray-200">()</span>, not 0.
      </p>
      <section>
        <h4 className="text-gray-300 mb-1">What a script returns</h4>
        <table className="w-full"><tbody>
          {row('entry(ctx) → ()', 'or #{ hold: "why" }: sit out; the reason shows on the viper card')}
          {row('entry(ctx) → #{ buy: … }', '#{ buy: "yes"|"no", price, shares, take_profit?, reason? }: a taker buy, limited to 2¢ over the ask')}
          {row('entry(ctx) → #{ basket: … }', '#{ basket: [ #{ market, side, price, shares }, … ], reason? }: 2 to 4 legs bought as one position and held to settlement (no exit() or take_profit on a leg); market is "self", "peer:<squadron>:<hourly|window|ultra>" or "watch:<name>:<strike>"; every leg is priced on the engine\u2019s own book and the whole basket is refused if one leg cannot be bought as asked (no ask, thin ask, over the cap); paper fills every leg at once, a live basket is sent leg by leg')}
          {row('exit(ctx, pos) → ()', 'hold the position')}
          {row('exit(ctx, pos) → #{ sell: … }', '#{ sell: price, reason? }: a taker sale at or under the bid, never more than 2¢ under it')}
          {row('exit(ctx, pos) → #{ take_profit: p }', 'set or move the take-profit; the engine sells as a taker when the bid reaches it')}
          {row('this', 'the viper’s own memory, kept between ticks per squadron (e.g. this.last_entry = ctx.now_secs)')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">ctx</h4>
        <table className="w-full"><tbody>
          {row('market_name, venue', 'strings')}
          {row('squadron_id, asset', 'strings: this squadron (btc-open) and its asset (btc); a script runs on every squadron of its class, so test ctx.asset')}
          {row('market_class', '"crypto", "sports", "politics" or "unknown" (shown as other); () on a squadron with no class')}
          {row('has_price_feed', 'true when this squadron has a price feed behind oracle and the other signals')}
          {row('strike', 'decimal, or () when the market has none')}
          {row('secs_to_close, market_age_secs, window_secs', 'integers (secs_to_close and window_secs may be ())')}
          {row('now_secs, book_age_secs', 'integers: the tick’s clock (the only one a script has) and the book’s age')}
          {row('et_hour, et_minute, et_weekday', 'integers: the same clock in US/Eastern, daylight saving applied (hour 0-23, weekday 1 = Monday .. 7 = Sunday); check them in entry to fly only certain hours')}
          {row('yes, no', 'each #{ bid, ask, bid_depth, ask_depth, bid_depth_total, ask_depth_total, obi }')}
          {row('oracle', 'the price feed’s level in dollars; () without a feed')}
          {row('velocity, velocity_1s', 'the oracle’s move over 5 s and 1 s, in dollars (divide by ctx.oracle for a fraction)')}
          {row('acceleration', 'change in velocity since the previous tick, in dollars')}
          {row('drift_10m, drift_60m', 'the oracle’s move over 10 and 60 minutes, in dollars')}
          {row('hist_vol', 'a 0-1 flatness index (log-return spread over the hour ÷ 2%, ~0.003 for ordinary BTC), not a move')}
          {row('funding_rate, institutional_pulse, cvd_ratio, oi_delta_pct', 'derivatives and ETF-flow signals')}
          {row('tide_coherence, tradfi_velocity, vix_proxy', 'macro signals (BTC, US hours)')}
          {row('sports', '#{ yes, no } each #{ consensus, num_books, dispersion, odds_age_secs, secs_to_start, league }; () until the sports ledger matches the market')}
          {row('signals', 'one entry per scripted raptor by name (Build a Raptor): its published fields plus feed_age_secs, or () while that raptor has no fresh, healthy, in-budget sample; test ctx.signals.name == () first')}
          {row('basket', 'the basket this viper holds on this squadron: #{ id, cost, opened_secs_ago, legs: [ #{ market_name, side, shares, avg_entry, secs_to_close } ] } (the legs not yet settled), or () when it holds none; built only for scripts that mention basket')}
          {row('peers', 'every squadron’s markets (this one’s included), read only, by squadron id: ctx.peers["eth-open"].ultra.yes.ask; roles hourly, window, ultra, each with secs_to_close and book_age_ms (ms since the venue sent that book); () when the squadron is quiet for 3 s, the role is not flown or has closed, and for a bid or ask nobody is quoting; built only for scripts that mention peers; orders still go only to this squadron’s market')}
          {row('watch, watch_status', 'the markets the manifest watches, by name: a strike_ladder is #{ close_secs, close_ts, listed, rungs: [ #{ strike, book_age_ms, yes: #{ bid, ask, bid_depth, ask_depth } } ], fit: #{ center, sigma, n, max_resid_z } }, or () while it is listed, missing on this venue or failed; watch_status.<name> is "ready" or why')}
          {row('collateral, day_pnl', 'the account')}
          {row('ghost', 'true when this viper’s orders are not real right now')}
          {row('exposure, max_exposure', 'this viper’s open cost basis across every squadron, and its cap')}
          {row('min_shares', 'the venue’s smallest order')}
          {row('params', 'your parameters, by name')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">pos (in exit)</h4>
        <table className="w-full"><tbody>
          {row('side', '"yes" or "no"')}
          {row('shares, avg_entry, entry_fee', 'decimals')}
          {row('held_secs', 'integer')}
          {row('take_profit', 'decimal, or ()')}
          {row('market_name', 'string')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">Helpers</h4>
        <table className="w-full"><tbody>
          {row('taker_fee(price)', 'the venue’s taker fee per contract at that price')}
          {row('round_tick(price)', 'round to the one-cent tick')}
          {row('norm_cdf(z)', 'standard normal CDF, for option-style fair values')}
          {row('clamp(x, lo, hi), min(a, b), max(a, b)', 'on any numbers')}
          {row('to_decimal(n)', 'an integer as a decimal')}
          {row('x.sqrt(), x.exp(), x.ln(), x.abs(), x.round(dp)', 'decimal maths; sqrt, exp and ln can return up to 28 places, and round(dp) takes halves to the even digit (2.25 → 2.2)')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">What the engine enforces, whatever the script returns</h4>
        <ul className="list-disc pl-5 text-gray-400 space-y-1">
          <li>Paper unless the viper is on live; real money only while the instance is live too.</li>
          <li>The cap, across every squadron, fees included. An order that does not fit is refused, not resized.</li>
          <li>The daily drawdown limit, for every entry made while the viper is on live (ghost or real); paper entries are exempt.</li>
          <li>Prices inside (0, 1) on the tick; at least the venue’s minimum size (whole contracts on Kalshi and Polymarket US); one position per market.</li>
          <li>No file, network or clock access; each call is stopped after about half a millisecond of work.</li>
        </ul>
      </section>
    </div>
  );
}

// ── The page ──────────────────────────────────────────────────────────────────

export default function BuildViperPage() {
  // Every 5 s: the Where it runs panel is the operator's view of a save taking
  // effect, and a 15 s lag read as "nothing happened".
  const { data: list, mutate: refreshList, error: listError } = useSWR('scripts', listScripts, { refreshInterval: 5_000 });
  const { data: config, mutate: refreshConfig, error: configError } = useSWR('config', getConfig);
  const { data: templates } = useSWR('script-templates', getScriptTemplates);
  // [E97] Shared with the dashboard's badge, and quick while this page is
  // open so an update or a delete clears the notice at once.
  const { data: communityUpdates, mutate: refreshUpdates } = useSWR('community-updates', fetchCommunityUpdates, { refreshInterval: 10_000 });
  // Auto-open the Community card once per notice per browser session, and
  // not at all when the operator turned the check off.
  const noticeKey = communityUpdates?.enabled
    ? communityUpdates.notices.map((n) => `${n.name}@${n.installed}>${n.available ?? ''}|${n.yanked ?? ''}`).join(',')
    : '';
  const [confirm, confirmDialog] = useConfirm();

  const [selected, setSelected] = useState<string | null>(null);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [saved, setSaved] = useState<{ manifest: string; source: string } | null>(null);
  const [tab, setTab] = useState<Tab>('script');
  const [problems, setProblems] = useState<string[] | null>(null);
  const [busy, setBusy] = useState(false);
  // Which button is working, so it can say so ("Saving…").
  const [pending, setPending] = useState<'check' | 'save' | 'delete' | null>(null);
  const problemsRef = useRef<HTMLDivElement>(null);
  // [E96] A bundle file being reviewed for import; the editor shows the review instead.
  const [importing, setImporting] = useState<{ bundle: ViperBundle; fileName: string; localName?: string } | null>(null);
  const fileRef = useRef<HTMLInputElement>(null);
  // Problems stay inline, where the operator reads them while fixing the
  // script; a toast says they are there and the list scrolls into view.
  const showProblems = (list: string[], what: 'Check' | 'Save' | 'Delete') => {
    setProblems(list);
    const scroll = () => problemsRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' });
    window.requestAnimationFrame(scroll);
    toast.error(
      what === 'Check'
        ? `Check found ${list.length} problem${list.length === 1 ? '' : 's'}.`
        : `${what} failed: ${list.length} problem${list.length === 1 ? '' : 's'}. Nothing was changed.`,
      { action: { label: 'Show', run: scroll } },
    );
  };

  // Compared as the engine would receive it, so reordering nothing or typing
  // and deleting a character does not leave the draft marked unsaved.
  const draftKey = draft ? JSON.stringify(normalized(draft).manifest) : '';
  const dirty = !!draft && (!saved || draftKey !== saved.manifest || draft.source !== saved.source);

  // Leaving the page (reload, close, another site) with unsaved work asks first.
  useEffect(() => {
    if (!dirty) return;
    const warn = (e: BeforeUnloadEvent) => { e.preventDefault(); e.returnValue = ''; };
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [dirty]);

  // Only the latest open() may land: a slow response for one viper must not
  // fill the editor after the operator has moved to another.
  const openSeq = useRef(0);
  const open = async (name: string) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    const seq = ++openSeq.current;
    let d;
    try {
      d = await getScript(name);
    } catch (e) {
      if (seq === openSeq.current) setProblems([`Could not open ${name}: ${problemsOf(e).join('; ')}`]);
      return;
    }
    if (seq !== openSeq.current) return;
    setImporting(null);
    setTab('script');
    setSelected(name);
    if (d.manifest && typeof d.source === 'string') {
      const next = draftOf(d.manifest, d.source, false);
      setDraft(next);
      setSaved({ manifest: JSON.stringify(normalized(next).manifest), source: d.source });
      setProblems(null);
    } else {
      // A script on disk that did not load: show what is there so it can be fixed.
      let manifest: ScriptManifest = { name, display_name: name, classes: ['crypto'], venues: [], max_exposure_usdc: 5, params: {} };
      try { if (d.manifest_raw) manifest = { ...manifest, ...JSON.parse(d.manifest_raw) }; } catch { /* keep the stub */ }
      setDraft(draftOf(manifest, d.source ?? '', false));
      setSaved(null);
      setProblems(d.broken ? [`Did not load: ${d.broken}`] : null);
    }
  };

  const startFrom = async (t: ScriptTemplate) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    ++openSeq.current;
    setImporting(null);
    setSelected(null); setProblems(null); setTab('script');
    setDraft(draftOf(structuredClone(t.manifest), t.source, true));
    setSaved(null);
  };

  const check = async () => {
    if (!draft) return;
    const { manifest, problems: local } = normalized(draft);
    if (local.length) { showProblems(local, 'Check'); return; }
    setBusy(true); setPending('check');
    try {
      const p = await validateScript(manifest, draft.source);
      if (p.length) showProblems(p, 'Check');
      else { setProblems([]); toast.success('Check passed: no problems found.'); }
    } catch (e) {
      showProblems(problemsOf(e), 'Check');
    } finally {
      setBusy(false); setPending(null);
    }
  };

  const save = async () => {
    if (!draft) return;
    const { manifest: m, problems: local } = normalized(draft);
    if (local.length) { showProblems(local, 'Save'); return; }
    // A new viper may not take an existing viper's name: that would replace
    // its code, and it might be live. The engine refuses it too.
    if (draft.isNew && (list?.scripts.some((x) => x.name === m.name) || list?.broken.some((x) => x.name === m.name))) {
      showProblems([`A viper named '${m.name}' already exists. Pick another name, or open it to edit it.`], 'Save');
      return;
    }
    setBusy(true); setPending('save');
    try {
      const r = await saveScript(m, draft.source, draft.isNew);
      setProblems(null);
      toast.success(draft.isNew
        ? `Saved as version ${r.version}, on paper. It joins its squadrons on their next tick: see Where it runs.`
        : `Saved as version ${r.version}. It runs from each squadron’s next tick.`);
      ++openSeq.current;
      setSelected(m.name);
      setDraft({ ...draft, manifest: m, isNew: false });
      setSaved({ manifest: JSON.stringify(m), source: draft.source });
      await refreshList();
      void refreshUpdates();
    } catch (e) {
      showProblems(problemsOf(e), 'Save');
    } finally {
      setBusy(false); setPending(null);
    }
  };

  const remove = async () => {
    if (!selected) return;
    const ok = await confirm({
      title: `Delete ${selected}?`, tone: 'danger', confirmLabel: 'Delete',
      body: 'The script and its manifest are removed. Its open paper positions are closed unscored. A viper that holds a real position cannot be deleted: switch it off and wait until those positions close.',
    });
    if (!ok) return;
    setBusy(true); setPending('delete');
    try {
      await deleteScript(selected);
      setSelected(null); setDraft(null); setSaved(null); setProblems(null);
      toast.success(`Deleted ${selected}.`);
      await refreshList();
      void refreshUpdates();
    } catch (e) {
      showProblems(problemsOf(e), 'Delete');
    } finally {
      setBusy(false); setPending(null);
    }
  };

  // [E104] Make a copy: the saved version opens as a new, unsaved viper under
  // a free name, so the operator can test other parameters on the same script.
  // Nothing is written until Save; the copy then starts on paper with its own
  // settings. Import provenance is not carried over: the copy is the
  // operator's own viper, so the community update check leaves it alone.
  const copyOf = async (name: string) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    const seq = ++openSeq.current;
    let d;
    try {
      d = await getScript(name);
    } catch (e) {
      if (seq === openSeq.current) setProblems([`Could not copy ${name}: ${problemsOf(e).join('; ')}`]);
      return;
    }
    if (seq !== openSeq.current) return;
    if (!d.manifest || typeof d.source !== 'string') {
      setProblems([`${name} did not load, so it cannot be copied. Open it and fix it first.`]);
      return;
    }
    const taken = new Set([...(list?.scripts ?? []).map((x) => x.name), ...(list?.broken ?? []).map((x) => x.name)]);
    const { origin: _origin, ...rest } = d.manifest;
    // The engine caps display names at 64 characters.
    const base = (d.manifest.display_name || name).slice(0, 64 - ' (copy)'.length);
    const manifest: ScriptManifest = {
      ...rest,
      name: copyName(name, taken),
      display_name: `${base} (copy)`,
    };
    setImporting(null);
    setSelected(null); setProblems(null); setTab('script');
    setDraft(draftOf(manifest, d.source, true));
    setSaved(null);
    toast.success(`Copy of ${name} opened as a new viper. Change its name if you like, then Save: it starts on paper with its own settings.`);
  };

  // [E96] Import: the browser reads the file and the engine receives it as a
  // request body. The review panel replaces the editor until it is done.
  const openImport = async (next: { bundle: ViperBundle; fileName: string; localName?: string }) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    ++openSeq.current;
    setSelected(null); setDraft(null); setSaved(null); setProblems(null);
    setImporting(next);
  };

  const pickFile = async (f: File | undefined) => {
    if (fileRef.current) fileRef.current.value = '';
    if (!f) return;
    try {
      const bundle = await readBundleFile(f);
      await openImport({ bundle, fileName: f.name });
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  // [E96] Export the saved version as a bundle file.
  const exportCurrent = async () => {
    if (!selected) return;
    try {
      const b = await exportScript(selected);
      const url = URL.createObjectURL(new Blob([JSON.stringify(b, null, 2)], { type: 'application/json' }));
      const a = document.createElement('a');
      a.href = url; a.download = `${selected}.dradis-viper.json`;
      document.body.appendChild(a); a.click(); a.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 1_000);
      toast.success(dirty ? `Exported the saved version of ${selected}; your unsaved changes are not in it.` : `Exported ${selected}.`);
    } catch (e) {
      toast.error(`Export failed: ${problemsOf(e).join('; ')}`);
    }
  };

  const current = useMemo(() => list?.scripts.find((s) => s.name === selected), [list, selected]);
  const cfg: CustomViperConfig = useMemo(
    () => (selected && config?.custom_vipers?.[selected]) || EMPTY_CFG,
    [selected, config],
  );
  // Until the config has loaded the page does not know whether the instance is
  // live, so it assumes it is: the Live confirm must never say "ghost" by
  // default on a box that trades real money. Settings waits for the config.
  const configLoaded = config !== undefined;
  const instanceGhost = config?.ghost_mode ?? false;

  const status = (name: string) => {
    if (!configLoaded) return { label: '…', cls: 'text-gray-500 border-gray-600/40' };
    const c = config?.custom_vipers?.[name] ?? {};
    if (c.enabled === false) return { label: 'off', cls: 'text-gray-500 border-gray-600/40' };
    if (c.live) return instanceGhost
      ? { label: 'live · ghost', cls: 'text-amber-300 border-amber-500/40' }
      : { label: 'live', cls: 'text-red-300 border-red-500/40' };
    return { label: 'paper', cls: 'text-teal-300 border-teal-500/40' };
  };

  const tabs: { id: Tab; label: string; needsSaved?: boolean }[] = [
    { id: 'script', label: 'Script' },
    { id: 'settings', label: configLoaded ? 'Settings' : 'Settings (loading)', needsSaved: true },
    { id: 'test', label: 'Test run' },
    { id: 'paper', label: 'Paper ledger', needsSaved: true },
    { id: 'reference', label: 'Reference' },
  ];

  return (
    <div className="space-y-6">
      {confirmDialog}
      <div>
        <h2 className="text-sm font-mono uppercase tracking-wide text-teal-300">🛠️ Build a Viper</h2>
        <p className="text-[11px] font-mono text-gray-500 mt-1 max-w-3xl">
          Write your own strategy as a script and save it: it runs from the next tick, with no rebuild. A new viper
          paper-trades in its own ledger; it reaches the venue only when you put it on live, and trades real money only while
          the instance is live too. The engine enforces its cap, the daily drawdown limit and every price and size check,
          whatever the script returns.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-4 gap-4">
        {/* ── Viper list ── */}
        <aside className="space-y-3">
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Your vipers</p>
            {listError && <p className="text-[11px] font-mono text-red-300">Could not load: {String(listError.message ?? listError)}</p>}
            {configError && (
              <p className="text-[11px] font-mono text-red-300">
                Could not load the config, so the live/paper state is unknown and Settings is unavailable: {String(configError.message ?? configError)}
              </p>
            )}
            {list && list.scripts.length === 0 && list.broken.length === 0 && (
              <p className="text-[11px] font-mono text-gray-500">None yet. Start from a template below.</p>
            )}
            {list?.scripts.map((s) => {
              const st = status(s.name);
              const errors = s.running_on.reduce((n, a) => n + (a.health?.errors ?? 0), 0);
              return (
                <button key={s.name} onClick={() => open(s.name)}
                        className={`w-full text-left rounded border px-2 py-1.5 transition-colors ${selected === s.name ? 'border-teal-500/50 bg-teal-500/10' : 'border-[#1e1e32] hover:bg-white/[0.02]'}`}>
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-mono text-gray-200 truncate">{s.manifest.display_name}</span>
                    <span className={`text-[9px] font-mono uppercase border rounded px-1 ${st.cls}`}>{st.label}</span>
                  </div>
                  <div className="text-[10px] font-mono text-gray-500">
                    {s.name} · paper {s.paper.closed} closed, {money(s.paper.pnl)}
                    {errors > 0 && <span className="text-red-300"> · {errors.toLocaleString('en-US')} error{errors === 1 ? '' : 's'}</span>}
                    {s.provenance === 'imported' && <span className="text-indigo-300"> · imported</span>}
                    {s.provenance === 'edited' && <span className="text-indigo-300"> · imported, edited</span>}
                  </div>
                </button>
              );
            })}
            {list?.broken.map((b) => (
              <button key={b.name} onClick={() => open(b.name)}
                      className="w-full text-left rounded border border-red-500/30 bg-red-500/5 px-2 py-1.5">
                <div className="text-xs font-mono text-red-300">{b.name} · did not load</div>
                <div className="text-[10px] font-mono text-red-300/70 truncate" title={b.error}>{b.error}</div>
              </button>
            ))}
          </div>
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Import</p>
            <p className="text-[10px] font-mono text-gray-500">
              A viper exported from another DRADIS (a <span className="text-gray-400">.dradis-viper.json</span> file). You review it before
              anything is saved, and it arrives off and on paper.
            </p>
            <input ref={fileRef} type="file" accept=".json,application/json" className="hidden"
                   onChange={(e) => pickFile(e.target.files?.[0])} />
            <button className={btnPlain} disabled={busy} onClick={() => fileRef.current?.click()}>Import a viper file…</button>
          </div>
          <CommunityCard disabled={busy} autoBrowseKey={noticeKey} updates={communityUpdates}
                         onReview={(bundle, label, localName) => openImport({ bundle, fileName: label, localName })} />
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Templates</p>
            <p className="text-[10px] font-mono text-gray-500">Pick one to start a new viper.</p>
            {templates?.map((t) => (
              <button key={t.id} onClick={() => startFrom(t)} className="w-full text-left rounded border border-[#1e1e32] px-2 py-1.5 hover:bg-white/[0.02]">
                <div className="text-xs font-mono text-gray-200">{t.title}</div>
                <div className="text-[10px] font-mono text-gray-500">{t.summary}</div>
              </button>
            ))}
            <p className="text-[10px] font-mono text-gray-600">
              The built-in vipers are compiled into the engine and cannot be opened as scripts.
            </p>
          </div>
        </aside>

        {/* ── Editor ── */}
        <section className="lg:col-span-3 space-y-3">
          {importing ? (
            <ImportPanel key={`${importing.fileName}:${importing.localName ?? ''}`} bundle={importing.bundle} fileName={importing.fileName} initialName={importing.localName}
                         onCancel={() => setImporting(null)}
                         onDone={async (name) => { setImporting(null); await refreshList(); void refreshUpdates(); await refreshConfig(); await open(name); }} />
          ) : !draft ? (
            <div className="card p-6 border border-[#1e1e32] text-xs font-mono text-gray-500 space-y-3">
              {problems && problems.length > 0 && (
                <div ref={problemsRef} className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-red-300 whitespace-pre-wrap">{problems.join('\n')}</div>
              )}
              <div>Pick a viper, or start one from a template.</div>
            </div>
          ) : (
            <div className="card p-4 border border-[#1e1e32] space-y-4">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <div className="text-sm font-mono text-gray-100">
                    {draft.manifest.display_name || draft.manifest.name}
                    {dirty && <span className="ml-2 text-amber-300 text-[10px]">● unsaved</span>}
                  </div>
                  <div className="text-[10px] font-mono text-gray-500">
                    {draft.isNew ? 'new, not saved' : `Script:${draft.manifest.name}${current ? ` · version ${current.version}` : ''}`}
                  </div>
                  {!draft.isNew && current?.manifest.origin && (
                    <div className="text-[10px] font-mono text-indigo-300">
                      {current.provenance === 'edited' ? 'Imported, then edited here' : 'Imported'}
                      {` from ${current.manifest.origin.source === 'file' ? 'a file' : `${current.manifest.origin.source} (signed)`}`}
                      {current.manifest.origin.name !== current.name ? ` as ${current.manifest.origin.name}` : ''}
                      {current.manifest.origin.publisher ? ` · by ${current.manifest.origin.publisher}` : ''}
                      {current.manifest.origin.version ? ` · version ${current.manifest.origin.version}` : ''}
                    </div>
                  )}
                </div>
                <div className="flex gap-1" role="tablist">
                  {tabs.map((t) => (
                    <button key={t.id} role="tab" aria-selected={tab === t.id}
                            disabled={(t.needsSaved && draft.isNew) || (t.id === 'settings' && !configLoaded)}
                            onClick={() => setTab(t.id)}
                            className={`${btn} ${tab === t.id ? 'border-teal-500/50 bg-teal-500/10 text-teal-200' : 'border-[#1e1e32] text-gray-400 hover:bg-white/[0.03]'}`}>
                      {t.label}
                    </button>
                  ))}
                </div>
              </div>

              {problems && problems.length > 0 && (
                <div ref={problemsRef} className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs font-mono text-red-300 space-y-1">
                  {problems.map((p, i) => <div key={i} className="whitespace-pre-wrap">{p}</div>)}
                </div>
              )}

              {tab === 'script' && (
                <div className="space-y-4">
                  <ManifestForm draft={draft} setDraft={setDraft} disabled={busy} />
                  <CodeEditor value={draft.source} onChange={(source) => setDraft({ ...draft, source })} disabled={busy} />
                  <div className="flex flex-wrap gap-2">
                    <button className={btnPlain} disabled={busy} onClick={check}>{pending === 'check' ? 'Checking…' : 'Check'}</button>
                    <button className={btnPrimary} disabled={busy || !dirty} onClick={save}>{pending === 'save' ? 'Saving…' : draft.isNew ? 'Save (starts on paper)' : 'Save'}</button>
                    {saved && (
                      <button className={btnPlain} disabled={busy || !dirty}
                              onClick={() => setDraft(draftOf(JSON.parse(saved.manifest), saved.source, false))}>
                        Revert
                      </button>
                    )}
                    {!draft.isNew && saved && <button className={btnPlain} disabled={busy} onClick={exportCurrent}
                                                       title="Download the saved version as a bundle file another DRADIS can import">Export</button>}
                    {!draft.isNew && saved && selected && <button className={btnPlain} disabled={busy} onClick={() => copyOf(selected)}
                                                                   title="Open the saved version as a new viper under another name, to try other parameters on the same script">Make a copy</button>}
                    {!draft.isNew && <button className={btnDanger} disabled={busy} onClick={remove}>{pending === 'delete' ? 'Deleting…' : 'Delete'}</button>}
                  </div>
                  <p className="text-[10px] font-mono text-gray-600">
                    Saving checks the manifest and compiles the script first; if anything is wrong nothing is written and the running
                    version keeps running. A saved change applies from the next tick, including to positions the viper already holds.
                  </p>
                  {!draft.isNew && current && list && (
                    <WhereItRuns item={current} squadrons={list.squadrons ?? []} enabled={cfg.enabled ?? true} venue={list.venue} />
                  )}
                </div>
              )}

              {tab === 'settings' && selected && current && configLoaded && (
                <SettingsPanel name={selected} manifest={current.manifest} cfg={cfg} instanceGhost={instanceGhost}
                               paperCount={current.paper.scored} paperPnl={current.paper.pnl}
                               onSaved={() => { refreshConfig(); }} />
              )}

              {tab === 'test' && (
                <TestRunPanel name={draft.manifest.name} squadrons={list?.dry_run_squadrons ?? []}
                              unsavedSource={dirty || draft.isNew ? draft.source : null} isNew={draft.isNew}
                              manifest={normalized(draft).manifest} manifestProblems={normalized(draft).problems} />
              )}

              {tab === 'paper' && selected && <PaperPanel name={selected} />}

              {tab === 'reference' && <ReferencePanel />}
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
