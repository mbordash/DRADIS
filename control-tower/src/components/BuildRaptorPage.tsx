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
 * [E123] Build a Raptor: the operator writes a signal source as a script and
 * saves it; it polls one REST endpoint on one host, under a budget, and
 * publishes the fields its manifest declares to script vipers.
 *
 * The engine owns everything that touches the network (the host, the path
 * allowlist, the address checks, the secret, the budget, the caps), so this
 * page is an editor with a health row and a "Fetch once" test, not a
 * gatekeeper. Every rule the manifest form asks for is checked again by the
 * engine on save, and a third time on every poll.
 */

import { useEffect, useMemo, useRef, useState } from 'react';
import useSWR from 'swr';
import {
  checkRaptorImport, deleteRaptor, exportRaptor, fetchOnceRaptor, getRaptor, getRaptorSettings, getRaptorTemplates,
  importRaptorBundle, listRaptors, patchRaptorSettings, resetRaptorState, saveRaptor, validateRaptor,
} from '@/lib/api';
import type {
  RaptorBundle, RaptorField, RaptorFieldType, RaptorFetchOnce, RaptorImportCheck, RaptorList, RaptorListItem,
  RaptorManifest, RaptorParam, RaptorParamType, RaptorSettingsPatch, RaptorSettingsView, RaptorTemplate,
} from '@/lib/types';
import { putCredentials } from '@/lib/setupApi';
import { raptorBadge } from '@/lib/raptorBadge';
import { useConfirm } from './ConfirmDialog';
import { toast } from './Toast';
import { CodeEditor } from './BuildViperPage';
import { RaptorCommunityCard } from './RaptorCommunity';

const inputCls = 'w-full bg-[#0a0a14] border border-[#1e1e32] rounded px-2 py-1.5 text-xs font-mono text-gray-200 focus:outline-none focus:border-teal-500/50 disabled:opacity-50';
const labelCls = 'block text-[10px] font-mono uppercase tracking-wide text-gray-500 mb-1';
const btn = 'px-3 py-1.5 rounded border text-xs font-mono transition-colors disabled:opacity-40 disabled:cursor-not-allowed';
const btnPrimary = `${btn} border-teal-500/50 bg-teal-500/10 text-teal-200 hover:bg-teal-500/20`;
const btnPlain = `${btn} border-[#1e1e32] text-gray-300 hover:bg-white/[0.03]`;
const btnDanger = `${btn} border-red-500/40 text-red-300 hover:bg-red-500/10`;

// Mirrors src/raptors/scripted/manifest.rs; the engine is the authority.
const MIN_POLL_SECS = 30;
const MAX_DAILY_CAP = 2880;
const DEFAULT_RESPONSE_BYTES = 262_144;
const MAX_RESPONSE_BYTES = 1_048_576;
const MAX_FILE_BYTES = 128 * 1024;

type Tab = 'script' | 'settings' | 'fetch' | 'health' | 'reference';

interface FieldEntry { id: number; name: string; f: RaptorField }
interface ParamEntry { id: number; name: string; p: RaptorParam }

interface Draft {
  manifest: RaptorManifest;
  fields: FieldEntry[];
  params: ParamEntry[];
  /** One path per line; `manifest.paths` is rebuilt from it. */
  paths: string;
  source: string;
  isNew: boolean;
}

let nextId = 1;
function draftOf(manifest: RaptorManifest, source: string, isNew: boolean): Draft {
  return {
    manifest,
    fields: Object.entries(manifest.fields ?? {}).map(([name, f]) => ({ id: nextId++, name, f })),
    params: Object.entries(manifest.params ?? {}).map(([name, p]) => ({ id: nextId++, name, p })),
    paths: (manifest.paths ?? []).join('\n'),
    source,
    isNew,
  };
}

const num = (v: unknown): string => (v === null || v === undefined ? '' : String(v));
const finite = (v: unknown) => v !== '' && v !== null && v !== undefined && Number.isFinite(Number(v));

function problemsOf(e: unknown): string[] {
  const p = (e as { problems?: string[] })?.problems;
  if (Array.isArray(p) && p.length) return p;
  return [e instanceof Error ? e.message : String(e)];
}

const ago = (s: number | null | undefined) =>
  s == null ? '' : s < 60 ? `${s}s ago` : s < 3600 ? `${Math.floor(s / 60)}m ago` : `${Math.floor(s / 3600)}h ago`;

/** The manifest as the engine expects it (numbers as numbers, paths as a
 *  list), or the problems that would otherwise be sent silently. */
function normalized(d: Draft): { manifest: RaptorManifest; problems: string[] } {
  const problems: string[] = [];
  const fields: Record<string, RaptorField> = {};
  for (const { name, f } of d.fields) {
    if (!name.trim()) { problems.push('a field has no name'); continue; }
    if (fields[name]) problems.push(`two fields are named '${name}'`);
    fields[name] = { type: f.type, description: f.description ?? '' };
  }
  const params: Record<string, RaptorParam> = {};
  for (const { name, p } of d.params) {
    if (!name.trim()) { problems.push('a parameter has no name'); continue; }
    if (params[name]) problems.push(`two parameters are named '${name}'`);
    for (const [label, v] of [['min', p.min], ['max', p.max]] as const) {
      if (v !== '' && v !== null && v !== undefined && !finite(v)) problems.push(`parameter '${name}': ${label} '${v}' is not a number`);
    }
    let def: number | string | boolean = p.default;
    if (p.type === 'bool') def = p.default === true || p.default === 'true';
    else if (p.type === 'string') def = String(p.default ?? '');
    else if (!finite(p.default)) problems.push(`parameter '${name}': default '${num(p.default)}' is not a number`);
    else if (p.type === 'int' && !Number.isInteger(Number(p.default))) problems.push(`parameter '${name}': default ${num(p.default)} is not a whole number`);
    else def = Number(p.default);
    params[name] = {
      ...p,
      default: def,
      min: p.type === 'string' || p.type === 'bool' ? null : finite(p.min) ? Number(p.min) : null,
      max: p.type === 'string' || p.type === 'bool' ? null : finite(p.max) ? Number(p.max) : null,
    };
  }
  const paths = d.paths.split('\n').map((s) => s.trim()).filter(Boolean);
  const m = d.manifest;
  const pollDefault = Number(m.poll_secs?.default);
  const pollMin = m.poll_secs?.min === '' || m.poll_secs?.min == null ? 0 : Number(m.poll_secs.min);
  // Whole numbers throughout: the engine's fields are integers, and a
  // fraction would come back as a deserialization error rather than a problem.
  const whole = (v: unknown) => finite(v) && Number.isInteger(Number(v));
  if (!whole(m.poll_secs?.default) || pollDefault < MIN_POLL_SECS) problems.push(`poll interval '${num(m.poll_secs?.default)}' must be a whole number of seconds, at least ${MIN_POLL_SECS}`);
  if (!Number.isInteger(pollMin) || pollMin < 0) problems.push(`poll floor '${num(m.poll_secs?.min)}' must be a whole number of seconds`);
  if (!whole(m.daily_request_cap) || Number(m.daily_request_cap) < 1 || Number(m.daily_request_cap) > MAX_DAILY_CAP) problems.push(`daily request cap '${num(m.daily_request_cap)}' must be a whole number from 1 to ${MAX_DAILY_CAP}`);
  const respRaw = m.max_response_bytes;
  const respEmpty = respRaw === undefined || respRaw === null || respRaw === '';
  if (!respEmpty && (!whole(respRaw) || Number(respRaw) < 1 || Number(respRaw) > MAX_RESPONSE_BYTES)) problems.push(`response cap '${num(respRaw)}' must be a whole number of bytes from 1 to ${MAX_RESPONSE_BYTES}`);
  const secret = m.secret && m.secret.name.trim() ? {
    name: m.secret.name.trim(),
    header: m.secret.header.trim().toLowerCase(),
    ...(m.secret.header.trim().toLowerCase() === 'authorization' ? { scheme: (m.secret.scheme ?? '').trim() || 'Bearer' } : {}),
  } : undefined;
  const { secret: _s, max_response_bytes: _r, ...rest } = m;
  const manifest: RaptorManifest = {
    ...rest,
    scheme: 'https',
    paths,
    poll_secs: { default: Number.isFinite(pollDefault) ? pollDefault : 0, min: Number.isFinite(pollMin) ? pollMin : 0 },
    daily_request_cap: Number(m.daily_request_cap),
    fields,
    params,
  };
  if (secret) manifest.secret = secret;
  if (!respEmpty) manifest.max_response_bytes = Number(respRaw);
  return { manifest, problems };
}

// ── Manifest form ─────────────────────────────────────────────────────────────

function ManifestForm({ draft, setDraft, limits, disabled }: {
  draft: Draft; setDraft: (d: Draft) => void; limits: RaptorList['limits'] | undefined; disabled?: boolean;
}) {
  const m = draft.manifest;
  const set = (patch: Partial<RaptorManifest>) => setDraft({ ...draft, manifest: { ...m, ...patch } });
  const secret = m.secret ?? { name: '', header: 'authorization', scheme: 'Bearer' };
  const setSecret = (patch: Partial<typeof secret>) => set({ secret: { ...secret, ...patch } });
  const setFields = (fields: FieldEntry[]) => setDraft({ ...draft, fields });
  const setParams = (params: ParamEntry[]) => setDraft({ ...draft, params });
  const allowedKeys = limits?.allowed_secret_keys ?? [];

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <div>
          <label className={labelCls} htmlFor="raptor-name">Name {draft.isNew ? '' : '(fixed once saved)'}</label>
          <input id="raptor-name" className={inputCls} value={m.name} disabled={disabled || !draft.isNew}
                 onChange={(e) => set({ name: e.target.value.toLowerCase() })} placeholder="my_raptor" />
          <p className="text-[10px] font-mono text-gray-600 mt-1">Vipers read it as ctx.signals.{m.name || 'name'}</p>
        </div>
        <div>
          <label className={labelCls} htmlFor="raptor-display">Display name</label>
          <input id="raptor-display" className={inputCls} value={m.display_name} disabled={disabled}
                 onChange={(e) => set({ display_name: e.target.value })} />
        </div>
        <div>
          <label className={labelCls} htmlFor="raptor-desc">Description</label>
          <input id="raptor-desc" className={inputCls} value={m.description ?? ''} disabled={disabled}
                 onChange={(e) => set({ description: e.target.value })} />
        </div>
      </div>

      <div className="card p-3 border border-amber-500/20 space-y-3">
        <p className={labelCls}>Network: the one host, the paths, the secret</p>
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
          <div className="sm:col-span-2">
            <label className={labelCls} htmlFor="raptor-host">Host (https only)</label>
            <input id="raptor-host" className={inputCls} value={m.host} disabled={disabled} placeholder="api.example.com"
                   onChange={(e) => set({ host: e.target.value.trim().toLowerCase() })}
                   title="A lowercase DNS name, nothing else: no https://, port or path. The engine resolves it once, refuses private, loopback, link-local and metadata addresses, and pins the connection to the checked addresses." />
          </div>
          <div>
            <label className={labelCls} htmlFor="raptor-resp">Response cap (bytes)</label>
            <input id="raptor-resp" className={inputCls} value={num(m.max_response_bytes ?? '')} disabled={disabled}
                   placeholder={`${DEFAULT_RESPONSE_BYTES} (default)`}
                   onChange={(e) => set({ max_response_bytes: e.target.value })}
                   title={`The most of an answer the engine reads before refusing it. Empty keeps the default ${DEFAULT_RESPONSE_BYTES}; at most ${MAX_RESPONSE_BYTES}.`} />
          </div>
        </div>
        <div>
          <label className={labelCls} htmlFor="raptor-paths">Paths the script may request (one per line; end in /* for a prefix)</label>
          <textarea id="raptor-paths" className={`${inputCls} h-16 resize-y`} value={draft.paths} disabled={disabled} spellCheck={false}
                    placeholder={'/api/v1/matches\n/api/v1/status/*'}
                    onChange={(e) => setDraft({ ...draft, paths: e.target.value })} />
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-4 gap-3">
          <div className="sm:col-span-2">
            <label className={labelCls} htmlFor="raptor-secret">Secret name (blank: none)</label>
            <input id="raptor-secret" className={inputCls} value={secret.name} disabled={disabled} placeholder="RAPTOR_MY_KEY"
                   onChange={(e) => setSecret({ name: e.target.value.trim().toUpperCase() })}
                   title={`RAPTOR_<NAME> (A-Z, 0-9, _)${allowedKeys.length ? `, or one of ${allowedKeys.join(', ')}` : ''}. Set its value in Setup; the engine sends it, the script never sees it. The venue keys are refused by name.`} />
          </div>
          <div>
            <label className={labelCls} htmlFor="raptor-header">Sent as</label>
            <select id="raptor-header" className={inputCls} disabled={disabled}
                    value={secret.header === 'authorization' ? 'authorization' : 'x-header'}
                    onChange={(e) => setSecret(e.target.value === 'authorization' ? { header: 'authorization', scheme: secret.scheme || 'Bearer' } : { header: 'x-api-key', scheme: null })}>
              <option value="authorization">Authorization: &lt;scheme&gt; &lt;secret&gt;</option>
              <option value="x-header">a custom x- header</option>
            </select>
          </div>
          <div>
            {secret.header === 'authorization' ? (
              <>
                <label className={labelCls} htmlFor="raptor-scheme">Scheme</label>
                <input id="raptor-scheme" className={inputCls} value={secret.scheme ?? ''} disabled={disabled} placeholder="Bearer"
                       onChange={(e) => setSecret({ scheme: e.target.value })} />
              </>
            ) : (
              <>
                <label className={labelCls} htmlFor="raptor-xheader">Header name</label>
                <input id="raptor-xheader" className={inputCls} value={secret.header} disabled={disabled} placeholder="x-api-key"
                       onChange={(e) => setSecret({ header: e.target.value.trim().toLowerCase() })} />
              </>
            )}
          </div>
        </div>
        <p className="text-[10px] font-mono text-gray-600">
          GET only, over HTTPS, to this host, on these paths, with this one header. No redirects, no proxy, no query-string
          secrets. Everything else the script might try is refused before it leaves the box.
        </p>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
        <div>
          <label className={labelCls} htmlFor="raptor-poll">Poll every (seconds)</label>
          <input id="raptor-poll" className={inputCls} value={num(m.poll_secs?.default)} disabled={disabled}
                 onChange={(e) => set({ poll_secs: { ...m.poll_secs, default: e.target.value } })}
                 title={`At least ${MIN_POLL_SECS}, and at least the floor beside it.`} />
        </div>
        <div>
          <label className={labelCls} htmlFor="raptor-poll-min">Poll floor (seconds; what is fair to the provider)</label>
          <input id="raptor-poll-min" className={inputCls} value={num(m.poll_secs?.min ?? '')} disabled={disabled} placeholder="0"
                 onChange={(e) => set({ poll_secs: { ...m.poll_secs, min: e.target.value } })} />
        </div>
        <div>
          <label className={labelCls} htmlFor="raptor-cap">Daily request cap (UTC day)</label>
          <input id="raptor-cap" className={inputCls} value={num(m.daily_request_cap)} disabled={disabled}
                 onChange={(e) => set({ daily_request_cap: e.target.value })}
                 title={`1 to ${MAX_DAILY_CAP}. Counted per raptor and per host, kept across restarts. Fetch once counts.`} />
        </div>
      </div>

      <div className="space-y-2">
        <div className="flex items-center justify-between">
          <label className={labelCls}>Fields parse() returns (what vipers read as ctx.signals.{m.name || 'name'}.&lt;field&gt;)</label>
          <button type="button" className={btnPlain} disabled={disabled}
                  onClick={() => {
                    let i = draft.fields.length + 1;
                    while (draft.fields.some((e) => e.name === `field_${i}`)) i++;
                    setFields([...draft.fields, { id: nextId++, name: `field_${i}`, f: { type: 'decimal', description: '' } }]);
                  }}>
            + Field
          </button>
        </div>
        {draft.fields.length === 0 && <p className="text-[10px] font-mono text-amber-300">Declare at least one field.</p>}
        {draft.fields.map((e) => (
          <div key={e.id} className="grid grid-cols-12 gap-2 items-start">
            <input className={`${inputCls} col-span-3`} value={e.name} disabled={disabled} placeholder="name" aria-label="Field name"
                   onChange={(ev) => setFields(draft.fields.map((x) => (x.id === e.id ? { ...x, name: ev.target.value.toLowerCase() } : x)))} />
            <select className={`${inputCls} col-span-2`} value={e.f.type} disabled={disabled} aria-label="Field type"
                    onChange={(ev) => setFields(draft.fields.map((x) => (x.id === e.id ? { ...x, f: { ...x.f, type: ev.target.value as RaptorFieldType } } : x)))}>
              <option value="int">int</option>
              <option value="decimal">decimal</option>
              <option value="bool">bool</option>
              <option value="string">string (64 chars)</option>
            </select>
            <input className={`${inputCls} col-span-6`} value={e.f.description ?? ''} disabled={disabled} placeholder="what it means" aria-label="Field description"
                   onChange={(ev) => setFields(draft.fields.map((x) => (x.id === e.id ? { ...x, f: { ...x.f, description: ev.target.value } } : x)))} />
            <button type="button" className={`${btnPlain} col-span-1`} disabled={disabled} aria-label={`Remove ${e.name}`}
                    onClick={() => setFields(draft.fields.filter((x) => x.id !== e.id))}>✕</button>
          </div>
        ))}
      </div>

      <div className="space-y-2">
        <div className="flex items-center justify-between">
          <label className={labelCls}>Parameters (read as ctx.params.&lt;name&gt;; these are the script&apos;s defaults, the Settings tab sets the values in force)</label>
          <button type="button" className={btnPlain} disabled={disabled}
                  onClick={() => {
                    let i = draft.params.length + 1;
                    while (draft.params.some((e) => e.name === `param_${i}`)) i++;
                    setParams([...draft.params, { id: nextId++, name: `param_${i}`, p: { type: 'string', default: '', description: '' } }]);
                  }}>
            + Parameter
          </button>
        </div>
        {draft.params.length === 0 && <p className="text-[10px] font-mono text-gray-600">No parameters.</p>}
        {draft.params.map((e) => (
          <div key={e.id} className="grid grid-cols-12 gap-2 items-start">
            <input className={`${inputCls} col-span-2`} value={e.name} disabled={disabled} placeholder="name" aria-label="Parameter name"
                   onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, name: ev.target.value.toLowerCase() } : x)))} />
            <select className={`${inputCls} col-span-2`} value={e.p.type} disabled={disabled} aria-label="Parameter type"
                    onChange={(ev) => {
                      const type = ev.target.value as RaptorParamType;
                      setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, type, default: type === 'bool' ? false : type === 'string' ? '' : 0 } } : x)));
                    }}>
              <option value="string">string</option>
              <option value="decimal">decimal</option>
              <option value="int">int</option>
              <option value="bool">bool</option>
            </select>
            {e.p.type === 'bool' ? (
              <select className={`${inputCls} col-span-2`} value={String(e.p.default)} disabled={disabled} aria-label="Default"
                      onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, default: ev.target.value === 'true' } } : x)))}>
                <option value="true">true</option>
                <option value="false">false</option>
              </select>
            ) : (
              <input className={`${inputCls} col-span-2`} value={num(e.p.default)} disabled={disabled} placeholder="default" aria-label="Default"
                     onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, default: ev.target.value } } : x)))} />
            )}
            <input className={`${inputCls} col-span-1`} value={num(e.p.min)} disabled={disabled || e.p.type === 'bool' || e.p.type === 'string'} placeholder="min" aria-label="Minimum"
                   onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, min: ev.target.value === '' ? null : ev.target.value } } : x)))} />
            <input className={`${inputCls} col-span-1`} value={num(e.p.max)} disabled={disabled || e.p.type === 'bool' || e.p.type === 'string'} placeholder="max" aria-label="Maximum"
                   onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, max: ev.target.value === '' ? null : ev.target.value } } : x)))} />
            <input className={`${inputCls} col-span-3`} value={e.p.description ?? ''} disabled={disabled} placeholder="what it does" aria-label="Description"
                   onChange={(ev) => setParams(draft.params.map((x) => (x.id === e.id ? { ...x, p: { ...x.p, description: ev.target.value } } : x)))} />
            <button type="button" className={`${btnPlain} col-span-1`} disabled={disabled} aria-label={`Remove ${e.name}`}
                    onClick={() => setParams(draft.params.filter((x) => x.id !== e.id))}>✕</button>
          </div>
        ))}
      </div>
    </div>
  );
}

// ── Health ────────────────────────────────────────────────────────────────────

/** [E123] Set a `RAPTOR_<NAME>` secret from here: it goes to the same managed
 *  secrets file as the venue keys (admin session required, as on Setup) and
 *  applies at the raptor's next poll. The value is never shown back. */
function SecretSetter({ name, set, onSaved }: { name: string; set: boolean; onSaved: () => void }) {
  const [value, setValue] = useState('');
  const [busy, setBusy] = useState(false);
  const save = async () => {
    if (!value.trim()) return;
    setBusy(true);
    try {
      await putCredentials({ [name]: value.trim() });
      setValue('');
      toast.success(`${name} saved. The next poll sends it.`);
      onSaved();
    } catch (e) {
      toast.error(`Not saved: ${e instanceof Error ? e.message : String(e)}${/401|403|session/i.test(String(e)) ? ' (log in on the Setup page first)' : ''}`);
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="flex flex-wrap items-center gap-2">
      <input type="password" className={`${inputCls} max-w-xs`} value={value} disabled={busy} autoComplete="off"
             placeholder={set ? `replace ${name}` : `value of ${name}`} aria-label={`Value of ${name}`}
             onChange={(e) => setValue(e.target.value)} />
      <button className={btnPrimary} disabled={busy || !value.trim()} onClick={save}>{busy ? 'Saving…' : set ? 'Replace secret' : 'Set secret'}</button>
      <button className={btnPlain} disabled={busy || !set} onClick={async () => {
        setBusy(true);
        try { await putCredentials({ [name]: '' }); toast.success(`${name} cleared.`); onSaved(); }
        catch (e) { toast.error(`Not cleared: ${e instanceof Error ? e.message : String(e)}`); }
        finally { setBusy(false); }
      }}>Clear</button>
    </div>
  );
}

function HealthPanel({ item }: { item: RaptorListItem }) {
  const s = item.status;
  const badge = raptorBadge(s);
  if (!s) return <p className="text-xs font-mono text-gray-500">No health row yet. It appears within a second of saving.</p>;
  const next = Math.max(0, Math.round((new Date(s.next_poll_at).getTime() - Date.now()) / 1000));
  const row = (k: string, v: React.ReactNode) => (
    <tr key={k} className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500 whitespace-nowrap">{k}</td><td className="text-gray-200 break-all">{v}</td></tr>
  );
  return (
    <div className="space-y-3 text-xs font-mono">
      <div className="flex items-center gap-2">
        <span className={`text-[9px] font-mono uppercase border rounded px-1 ${badge.cls}`}>{badge.label}</span>
        <span className="text-gray-400">{s.host}</span>
      </div>
      <table className="w-full text-[11px]"><tbody>
        {row('last sample', s.fetched_at ? `${new Date(s.fetched_at).toLocaleString()} (${ago(s.feed_age_secs)})` : 'none yet')}
        {row('next poll', s.paused ? 'paused on the Settings tab' : next === 0 ? 'now' : `in ${next}s (every ${s.poll_secs}s)`)}
        {row('requests today', `${s.used_today} of ${s.cap} (UTC day)`)}
        {row('last status', s.last_status ?? '—')}
        {row('last answer', s.elapsed_ms != null ? `${s.elapsed_ms} ms` : '—')}
        {row('secret', s.secret_name ? `${s.secret_name}: ${s.secret_set ? 'set' : `NOT SET; requests go without it. Set it on the ${s.secret_name.startsWith('RAPTOR_') ? 'Settings tab' : 'Setup page'}`}` : 'none declared')}
        {row('failures in a row', s.consecutive_failures)}
        {row('polls since start', s.polls)}
        {s.last_error && row('last error', <span className="text-red-300">{s.last_error}{s.last_error_at ? ` (${new Date(s.last_error_at).toLocaleTimeString()})` : ''}</span>)}
      </tbody></table>
      {s.secret_name && !s.secret_set && (
        <p className="text-[10px] text-amber-300">
          {s.secret_name.startsWith('RAPTOR_') ? 'Set the secret on the Settings tab.' : `${s.secret_name} is a Setup raptor key: set it on the Setup page.`}
        </p>
      )}
      <div>
        <p className={labelCls}>Published fields (what vipers read now{s.stale ? ', marked stale so they read ()' : ''})</p>
        {Object.keys(s.fields).length === 0
          ? <p className="text-[11px] text-gray-500">None.</p>
          : <table className="w-full text-[11px]"><tbody>{Object.entries(s.fields).map(([k, v]) => row(k, String(v)))}</tbody></table>}
      </div>
      {item.consumers.length > 0 && (
        <div>
          <p className={labelCls}>Read by</p>
          <ul className="text-[11px] text-gray-300 space-y-0.5">
            {item.consumers.map((c) => <li key={c.viper}>{c.display_name} <span className="text-gray-500">({c.fields.filter(Boolean).join(', ') || 'whole raptor'})</span></li>)}
          </ul>
        </div>
      )}
    </div>
  );
}


// ── Settings ──────────────────────────────────────────────────────────────────

/** [E127] The operator's settings for a saved raptor, the way a scripted
 *  viper has its Settings tab: pause, the secret, the interval and daily cap
 *  in force, and parameter values over the manifest defaults. All of it is
 *  kept apart from the manifest (`<name>.settings.json` beside the script),
 *  so a community update that replaces the script keeps it. The secret goes
 *  to the managed secrets file as before; this is its front door. */
function SettingsPanel({ item, onChanged }: { item: RaptorListItem; onChanged: () => void }) {
  const name = item.name;
  const m = item.manifest;
  const [view, setView] = useState<RaptorSettingsView | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [poll, setPoll] = useState('');
  const [cap, setCap] = useState('');
  const [values, setValues] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState<'save' | 'pause' | null>(null);
  const [problems, setProblems] = useState<string[] | null>(null);

  // What the inputs show: the override where there is one, else the manifest
  // value. Keyed on content so a background list refresh cannot wipe typing.
  const settingsKey = JSON.stringify(item.settings ?? null);
  const seed = (v: RaptorSettingsView) => {
    setPoll(v.settings.poll_secs == null ? '' : String(v.settings.poll_secs));
    setCap(v.settings.daily_request_cap == null ? '' : String(v.settings.daily_request_cap));
    const next: Record<string, string> = {};
    for (const [k, p] of Object.entries(m.params ?? {})) {
      const o = v.settings.params?.[k];
      next[k] = o === undefined || o === null ? num(p.default) : num(o);
    }
    setValues(next);
  };
  useEffect(() => {
    let live = true;
    getRaptorSettings(name)
      .then((v) => { if (!live) return; setView(v); setLoadError(null); seed(v); })
      .catch((e) => { if (live) setLoadError(problemsOf(e).join('; ')); });
    return () => { live = false; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [name, item.version, settingsKey]);

  if (loadError) return <p className="text-xs font-mono text-red-300">Could not load the settings: {loadError}</p>;
  if (!view) return <p className="text-xs font-mono text-gray-500">Loading…</p>;

  const s = view.settings;
  const f = view.in_force;
  const lim = view.limits;
  const paramDefault = (k: string) => num(m.params?.[k]?.default);

  /** The patch the inputs amount to: only what differs from the saved settings. */
  const patch: RaptorSettingsPatch = {};
  const pollTyped = poll.trim();
  if (pollTyped === '' || Number(pollTyped) === lim.poll_default_secs) { if (s.poll_secs != null) patch.poll_secs = null; }
  else if (String(s.poll_secs ?? '') !== pollTyped) patch.poll_secs = pollTyped;
  const capTyped = cap.trim();
  if (capTyped === '' || Number(capTyped) === lim.cap_max) { if (s.daily_request_cap != null) patch.daily_request_cap = null; }
  else if (String(s.daily_request_cap ?? '') !== capTyped) patch.daily_request_cap = capTyped;
  const params: Record<string, unknown | null> = {};
  for (const [k, p] of Object.entries(m.params ?? {})) {
    const typed = (values[k] ?? '').trim();
    const override = s.params?.[k];
    const isDefault = typed === paramDefault(k) || (p.type === 'string' ? false : typed === '');
    if (isDefault) { if (override !== undefined && override !== null) params[k] = null; continue; }
    if (override !== undefined && override !== null && num(override) === typed) continue;
    params[k] = p.type === 'bool' ? typed === 'true' : typed;
  }
  if (Object.keys(params).length) patch.params = params;
  const dirty = Object.keys(patch).length > 0;

  const apply = async (p: RaptorSettingsPatch, what: 'save' | 'pause') => {
    setBusy(what); setProblems(null);
    try {
      const v = await patchRaptorSettings(name, p);
      setView(v); seed(v);
      toast.success(`${m.display_name}: ${v.note ?? 'saved'}.`);
      onChanged();
    } catch (e) {
      const list = problemsOf(e);
      setProblems(list);
      toast.error(`Not saved: ${list.length} problem${list.length === 1 ? '' : 's'}. Nothing changed.`);
    } finally { setBusy(null); }
  };

  const secret = m.secret ?? null;
  const st = item.status;
  const ignored = Object.entries(f.ignored ?? {});

  return (
    <div className="space-y-5 text-xs font-mono">
      {problems && (
        <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-red-300 space-y-1">
          {problems.map((p, i) => <div key={i} className="whitespace-pre-wrap">{p}</div>)}
        </div>
      )}

      <div className="space-y-1.5">
        <p className={labelCls}>Polling</p>
        <div className="flex flex-wrap items-center gap-2">
          <button className={s.paused ? btnPrimary : btnPlain} disabled={busy !== null}
                  title={dirty ? 'Also saves the changes typed below' : undefined}
                  onClick={() => apply({ ...patch, paused: !s.paused }, 'pause')}>
            {busy === 'pause' ? '…' : s.paused ? 'Resume polling' : 'Pause polling'}
          </button>
          <span className="text-gray-500">
            {s.paused
              ? 'Paused: no requests leave the box, and vipers read () for this raptor. The script, its memory and these settings stay.'
              : `Polling every ${f.poll_secs} s, up to ${f.daily_request_cap} requests a day${st ? ` (${st.used_today} so far today)` : ''}.`}
          </span>
        </div>
      </div>

      <div className="space-y-1.5">
        <p className={labelCls}>Secret</p>
        {!secret && <p className="text-gray-500">This raptor declares no secret; its requests carry no key.</p>}
        {secret && !secret.name.startsWith('RAPTOR_') && (
          <p className="text-gray-500">{secret.name} is a Setup raptor key: set it on the Setup page.</p>
        )}
        {secret && secret.name.startsWith('RAPTOR_') && (
          <div className="space-y-1.5">
            <p className="text-gray-400">
              {secret.name} <span className={st?.secret_set ? 'text-teal-300' : 'text-amber-300'}>{st?.secret_set ? '· set' : '· NOT SET; requests go without it'}</span>
              <span className="text-gray-600"> · sent as the {secret.header} header{secret.scheme ? ` (${secret.scheme})` : ''}</span>
            </p>
            <SecretSetter name={secret.name} set={!!st?.secret_set} onSaved={onChanged} />
            <p className="text-[10px] text-gray-600">
              Stored in the managed secrets file with the venue keys (admin session, as on Setup), carried in backups, sent on the next poll.
              The value is never shown back and never reaches the script. Every raptor key is also listed under Setup › Signals › Raptor Secrets.
            </p>
          </div>
        )}
      </div>

      <div className="space-y-2">
        <p className={labelCls}>Cadence</p>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
          <div>
            <label className="block text-[10px] text-gray-500 mb-1">Poll interval (s) · manifest {lim.poll_default_secs} s · at least {lim.poll_floor_secs} s, at most {lim.poll_max_secs} s</label>
            <div className="flex items-center gap-2">
              <input className={`${inputCls} max-w-[10rem]`} inputMode="numeric" value={poll} disabled={busy !== null}
                     placeholder={String(lim.poll_default_secs)} aria-label="Poll interval in seconds" onChange={(e) => setPoll(e.target.value)} />
              <button type="button" className={btnPlain} disabled={busy !== null || poll === ''} onClick={() => setPoll('')}>Use manifest</button>
            </div>
          </div>
          <div>
            <label className="block text-[10px] text-gray-500 mb-1">Daily request cap · manifest {lim.cap_max} · you may only go lower</label>
            <div className="flex items-center gap-2">
              <input className={`${inputCls} max-w-[10rem]`} inputMode="numeric" value={cap} disabled={busy !== null}
                     placeholder={String(lim.cap_max)} aria-label="Daily request cap" onChange={(e) => setCap(e.target.value)} />
              <button type="button" className={btnPlain} disabled={busy !== null || cap === ''} onClick={() => setCap('')}>Use manifest</button>
            </div>
          </div>
        </div>
      </div>

      <div className="space-y-2">
        <p className={labelCls}>Parameters (read as ctx.params.&lt;name&gt;)</p>
        {Object.keys(m.params ?? {}).length === 0 && <p className="text-gray-500">This raptor has no parameters. Add some on the Script tab to tune it without editing the code.</p>}
        {Object.keys(m.params ?? {}).length > 0 && (
          <table className="w-full text-[11px]">
            <thead className="text-[10px] uppercase tracking-wide text-gray-500">
              <tr><th className="text-left py-1 pr-3">Name</th><th className="text-left pr-3">Value in force</th><th className="text-left pr-3">Default</th><th className="text-left">Range</th></tr>
            </thead>
            <tbody>
              {Object.entries(m.params ?? {}).sort(([a], [b]) => a.localeCompare(b)).map(([k, p]) => {
                const overridden = s.params?.[k] !== undefined && s.params?.[k] !== null;
                return (
                  <tr key={k} className="border-t border-[#1e1e32] align-top">
                    <td className="py-1.5 pr-3">
                      <div className="text-gray-200">{k}{overridden && <span className="ml-1 text-[9px] uppercase text-indigo-300">set here</span>}</div>
                      {p.description && <div className="text-[10px] text-gray-500">{p.description}</div>}
                    </td>
                    <td className="py-1.5 pr-3">
                      {p.type === 'bool' ? (
                        <select className={`${inputCls} max-w-[8rem]`} value={values[k] ?? 'false'} disabled={busy !== null} aria-label={`Value of ${k}`}
                                onChange={(e) => setValues((v) => ({ ...v, [k]: e.target.value }))}>
                          <option value="true">true</option><option value="false">false</option>
                        </select>
                      ) : (
                        <input className={`${inputCls} max-w-[12rem]`} value={values[k] ?? ''} disabled={busy !== null} aria-label={`Value of ${k}`}
                               inputMode={p.type === 'string' ? 'text' : 'decimal'} onChange={(e) => setValues((v) => ({ ...v, [k]: e.target.value }))} />
                      )}
                    </td>
                    <td className="py-1.5 pr-3 text-gray-400">
                      {paramDefault(k) === '' ? <span className="text-gray-600">(empty)</span> : paramDefault(k)}
                      {(values[k] ?? '') !== paramDefault(k) && (
                        <button type="button" className="ml-2 text-[10px] text-gray-500 hover:text-gray-300 underline" disabled={busy !== null}
                                onClick={() => setValues((v) => ({ ...v, [k]: paramDefault(k) }))}>use default</button>
                      )}
                    </td>
                    <td className="py-1.5 text-gray-500">{p.type === 'bool' ? 'on / off' : p.type === 'string' ? 'text' : `${num(p.min) || '…'} to ${num(p.max) || '…'}`}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
        {ignored.length > 0 && (
          <div className="rounded border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-amber-300 space-y-0.5">
            <div>Saved here but not in force under this version of the raptor (the default is used instead):</div>
            {ignored.map(([k, why]) => <div key={k}>{k}: {why}</div>)}
            <div className="text-[10px] text-amber-300/70">Save with the value cleared to drop one.</div>
          </div>
        )}
      </div>

      <div className="flex flex-wrap items-center gap-2">
        <button className={btnPrimary} disabled={busy !== null || !dirty} onClick={() => apply(patch, 'save')}>{busy === 'save' ? 'Saving…' : 'Save settings'}</button>
        <button className={btnPlain} disabled={busy !== null || !dirty} onClick={() => seed(view)}>Revert</button>
        <span className="text-[10px] text-gray-600">
          Checked against the manifest before anything changes; in force at the next poll, no restart. The script&apos;s defaults on the Script tab are untouched.
        </span>
      </div>
    </div>
  );
}

// ── Fetch once ────────────────────────────────────────────────────────────────

function FetchOncePanel({ name, draft, isNew, dirty }: { name: string; draft: Draft; isNew: boolean; dirty: boolean }) {
  const [result, setResult] = useState<RaptorFetchOnce | null>(null);
  const [error, setError] = useState<string[] | null>(null);
  const [busy, setBusy] = useState(false);
  const { manifest, problems } = normalized(draft);
  const useDraft = isNew || dirty;

  const run = async () => {
    if (problems.length) { setError(problems); setResult(null); return; }
    setBusy(true); setError(null); setResult(null);
    try {
      setResult(await fetchOnceRaptor(name, useDraft ? draft.source : undefined, useDraft ? manifest : undefined));
    } catch (e) {
      setError(problemsOf(e));
    } finally {
      setBusy(false);
    }
  };

  const o = result?.outcome;
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-3">
        <button className={btnPrimary} disabled={busy} onClick={run}>{busy ? 'Fetching…' : 'Fetch once'}</button>
        <span className="text-[10px] font-mono text-gray-500">
          {useDraft ? 'Runs the editor’s unsaved manifest and code.' : 'Runs the saved version.'} One real request through every rule, against a copy
          of the raptor’s memory; nothing is published to vipers. It counts against the day’s cap.
        </span>
      </div>
      {error && <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs font-mono text-red-300 whitespace-pre-wrap">{error.join('\n')}</div>}
      {result && o && (
        <div className="space-y-2 text-xs font-mono">
          <div className={`rounded border px-3 py-2 ${o.error ? 'border-red-500/30 bg-red-500/10 text-red-300' : 'border-teal-500/30 bg-teal-500/5 text-teal-200'}`}>
            {o.error ? o.error : `OK: ${o.status} in ${o.elapsed_ms} ms, ${o.bytes} bytes`}
          </div>
          <table className="w-full text-[11px]"><tbody>
            {o.request && <tr className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500">request</td><td className="text-gray-200 break-all">GET {o.request.path}{o.request.query.length ? `?${o.request.query.map(([k, v]) => `${k}=${v}`).join('&')}` : ''}</td></tr>}
            {o.url && <tr className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500">url</td><td className="text-gray-200 break-all">{o.url}</td></tr>}
            <tr className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500">secret</td><td className="text-gray-200">{manifest.secret ? (o.secret_set ? `${manifest.secret.name} sent as ${manifest.secret.header}` : `${manifest.secret.name} is NOT set in Setup; sent without it`) : 'none declared'}</td></tr>
            <tr className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500">budget</td><td className="text-gray-200">{result.budget.used_today} of {result.budget.cap} today{o.spent ? '' : ' (this one did not leave the box, so it did not count)'}</td></tr>
            {o.stale && <tr className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-gray-500">stale</td><td className="text-amber-300">parse() said the sample is stale; vipers would read ()</td></tr>}
          </tbody></table>
          {o.fields && (
            <div>
              <p className={labelCls}>Parsed fields</p>
              {Object.keys(o.fields).length === 0
                ? <p className="text-[11px] text-gray-500">parse() returned no fields.</p>
                : <table className="w-full text-[11px]"><tbody>{Object.entries(o.fields).map(([k, v]) => (
                    <tr key={k} className="border-t border-[#1e1e32]"><td className="py-1 pr-4 text-teal-300">{k}</td><td className="text-gray-200 break-all">{String(v)}</td></tr>
                  ))}</tbody></table>}
            </div>
          )}
          <p className="text-[10px] text-gray-600">{result.note}</p>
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
        A raptor script defines two functions. The engine calls them once per poll, on a worker thread, with the raptor&apos;s
        own memory bound as <span className="text-gray-200">this</span>.
      </p>
      <section>
        <h4 className="text-gray-300 mb-1">What a script returns</h4>
        <table className="w-full"><tbody>
          {row('request(ctx) → #{ path, query? }', 'the path to GET on the manifest’s host (must be on its paths list) and an optional map of query values (keys a-z, 0-9, _; values strings, numbers or bools; () left out)')}
          {row('parse(ctx, body) → #{ field: value, … }', 'only the fields the manifest declares, each of its type; a field left out is absent to vipers; anything else is refused and the poll fails')}
          {row('parse(…) → #{ …, stale: true }', 'the sample is too old to act on: vipers read () for this raptor and the health row says stale')}
          {row('this', 'the raptor’s memory, kept between polls (one per raptor, not per squadron); kept across saves, cleared by Reset memory, by an import that replaces the script, and past 64 KB')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">ctx</h4>
        <table className="w-full"><tbody>
          {row('name', 'this raptor’s name')}
          {row('params', 'the manifest’s parameters, by name (string, decimal, int or bool)')}
          {row('now_secs, poll_secs', 'the poll’s clock (Unix seconds) and the interval in force')}
          {row('status, bytes, elapsed_ms', 'in parse(): the answer’s HTTP status, size and round trip')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">body (in parse)</h4>
        <p className="text-gray-400">
          The JSON answer as script values: objects are maps (body.data, body[&quot;key-with-dash&quot;]), arrays are arrays
          (body.items[0], .len()), whole numbers are ints, other numbers decimals, strings strings (cut at 16 KB), null is ().
          At most 20,000 values and 32 levels; a bigger answer fails the poll.
        </p>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">Helpers</h4>
        <table className="w-full"><tbody>
          {row('to_decimal(n), min(a, b), max(a, b), clamp(x, lo, hi)', 'on any numbers')}
          {row('parse_rfc3339(s)', 'a provider’s RFC 3339 timestamp as Unix seconds, or (); ctx.now_secs - parse_rfc3339(body.updated_at) is a sample’s age')}
          {row('x.sqrt(), x.exp(), x.ln(), x.abs(), x.round(dp)', 'decimal maths')}
          {row('s.len(), s.contains("x"), s.to_upper(), s.split(",")', 'strings; `${…}` templates work')}
        </tbody></table>
      </section>
      <section>
        <h4 className="text-gray-300 mb-1">What the engine enforces, whatever the script returns</h4>
        <ul className="list-disc pl-5 text-gray-400 space-y-1">
          <li>One host, over HTTPS, from the manifest; only the paths on its list; GET with no body.</li>
          <li>Public addresses only: private, loopback, link-local, metadata and mapped ranges are refused when the host is resolved, and the connection is pinned to the checked addresses. No redirects, no proxy.</li>
          <li>The secret the manifest names, in the header it names, and nothing else. Its value never appears in the script, a bundle, a log or this page.</li>
          <li>The poll floor (30 s), the daily cap (at most 2,880, per raptor and per host, kept across restarts), one request in flight, doubling backoff on 429 and 5xx.</li>
          <li>The response cap, a 10 s timeout, JSON only, parsed by the engine; a non-2xx answer is never parsed.</li>
          <li>No file, network or clock access from the script; two million operations per call.</li>
        </ul>
      </section>
    </div>
  );
}

// ── Import ────────────────────────────────────────────────────────────────────

async function readRaptorBundleFile(f: File): Promise<RaptorBundle> {
  if (f.size > MAX_FILE_BYTES) throw new Error(`${f.name} is ${Math.round(f.size / 1024)} KB; a raptor bundle is at most ${MAX_FILE_BYTES / 1024} KB.`);
  let j: unknown;
  try { j = JSON.parse(await f.text()); } catch { throw new Error(`${f.name} is not JSON.`); }
  const b = j as Partial<RaptorBundle>;
  if (!b || typeof b !== 'object' || typeof b.source !== 'string' || !b.manifest || typeof b.sha256 !== 'string') {
    throw new Error(`${f.name} is not a DRADIS raptor bundle (no manifest, source or sha256).`);
  }
  return b as RaptorBundle;
}

function ImportPanel({ bundle, fileName, initialName, onDone, onCancel }: {
  bundle: RaptorBundle; fileName: string; initialName?: string; onDone: (name: string) => void; onCancel: () => void;
}) {
  const [name, setName] = useState(initialName ?? bundle.manifest.name);
  const [replace, setReplace] = useState(false);
  const [check, setCheck] = useState<RaptorImportCheck | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const [confirmed, setConfirmed] = useState(false);

  useEffect(() => {
    let live = true;
    const t = window.setTimeout(async () => {
      try {
        const c = await checkRaptorImport(bundle, name);
        if (!live) return;
        // A different bundle under the same file name is a new thing to read:
        // the confirmation does not carry over.
        setCheck((prev) => { if (prev && prev.digest !== c.digest) setConfirmed(false); return c; });
        setError(null);
        if (!c.exists) setReplace(false);
      } catch (e) {
        if (live) { setCheck(null); setError(e instanceof Error ? e.message : String(e)); }
      }
    }, 250);
    return () => { live = false; window.clearTimeout(t); };
  }, [bundle, name]);

  const blocked = !check || !check.ok || (check.exists && !replace) || !confirmed;
  const run = async () => {
    if (!check) return;
    setBusy(true);
    try {
      const r = await importRaptorBundle(bundle, name, replace);
      toast.success(replace ? `Replaced ${r.name}: memory cleared, it polls within a second.` : `Imported ${r.name}: it polls within a second.`);
      onDone(r.name);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
      toast.error('Import failed. Nothing was changed.');
    } finally {
      setBusy(false);
    }
  };

  const m = check?.manifest ?? bundle.manifest;
  const n = check?.network;
  return (
    <div className="card p-4 border border-[#1e1e32] space-y-4">
      <div>
        <div className="text-sm font-mono text-gray-100">Import {m.display_name || m.name}</div>
        <div className="text-[10px] font-mono text-gray-500">
          from {fileName}
          {check?.signed
            ? <span className="text-teal-300"> · signed by the registry: published by {check.signed.publisher}, version {check.signed.version}, key {check.signed.key_id}</span>
            : bundle.publisher ? ` · by ${bundle.publisher} (from the file, not verified)` : ''}
          {!check?.signed && bundle.version ? ` · version ${bundle.version}` : ''} · license {bundle.license ?? 'MIT'}
        </div>
        {check && !check.signed && bundle.registry_signature != null && (
          <div className="text-[10px] font-mono text-red-300">This bundle carries a registry signature that did not verify, so it is refused; the reason is listed below.</div>
        )}
      </div>
      {check && (
        <div className="text-[11px] font-mono text-gray-500">
          digest <span className="text-gray-300">{check.digest.slice(0, 16)}…</span>
          {check.problems.some((p) => p.includes('does not match'))
            ? <span className="text-red-300"> · does not match the bundle&apos;s sha256</span>
            : <span className="text-teal-300">{check.signed ? ' · matches the registry\u2019s signed digest' : ' · matches the file: unchanged since export'}</span>}
        </div>
      )}
      {(error || (check && check.problems.length > 0)) && (
        <div className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs font-mono text-red-300 space-y-1">
          {error && <div className="whitespace-pre-wrap">{error}</div>}
          {check?.problems.map((p, i) => <div key={i} className="whitespace-pre-wrap">{p}</div>)}
        </div>
      )}
      {n && (
        <div className="rounded border border-amber-500/30 bg-amber-500/5 px-3 py-2 text-[11px] font-mono space-y-1">
          <p className="text-amber-200 uppercase text-[10px] tracking-wide">What this raptor will do on the network, from your box, as soon as it is imported</p>
          <div><span className="text-gray-500">host:</span> <span className="text-gray-100">https://{n.host}</span></div>
          <div><span className="text-gray-500">paths:</span> <span className="text-gray-200">{n.paths.join('  ')}</span></div>
          <div><span className="text-gray-500">secret:</span> <span className="text-gray-200">{n.secret ? `${n.secret.name} sent as ${n.secret.header}${n.secret.scheme ? ` (${n.secret.scheme})` : ''}` : 'none'}</span></div>
          <div><span className="text-gray-500">cadence:</span> <span className="text-gray-200">every {n.poll_secs}s, at most {n.daily_request_cap} requests a day, answers up to {Math.round(n.max_response_bytes / 1024)} KB</span></div>
          <label className="flex items-center gap-2 text-gray-300 pt-1">
            <input type="checkbox" checked={confirmed} onChange={(e) => setConfirmed(e.target.checked)} disabled={busy} />
            I have read the script below and accept these requests from my instance.
          </label>
        </div>
      )}
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div>
          <label className={labelCls} htmlFor="raptor-import-name">Name here</label>
          <input id="raptor-import-name" className={inputCls} value={name} disabled={busy} onChange={(e) => setName(e.target.value.toLowerCase())} />
          {check?.exists && (
            <div className="mt-2 space-y-1 text-[11px] font-mono">
              <p className="text-amber-300">You already have a raptor named {name}.</p>
              <label className="flex items-center gap-2 text-gray-300">
                <input type="radio" checked={!replace} onChange={() => { setReplace(false); setName(check.free_name); }} disabled={busy} /> Import as {check.free_name}
              </label>
              <label className="flex items-center gap-2 text-gray-300">
                <input type="radio" checked={replace} onChange={() => setReplace(true)} disabled={busy} /> Replace {name} (clears its memory)
              </label>
            </div>
          )}
        </div>
        <div className="text-[11px] font-mono text-gray-400 space-y-0.5">
          <div><span className="text-gray-500">fields:</span> {Object.keys(m.fields ?? {}).join(', ') || 'none'}</div>
          <div><span className="text-gray-500">params:</span> {Object.entries(m.params ?? {}).map(([k, p]) => `${k} (${p.type}, default ${num(p.default) || '""'})`).join(', ') || 'none'}</div>
          <div><span className="text-gray-500">raptor API level:</span> {m.api_version ?? 1}</div>
        </div>
      </div>
      {bundle.readme && (
        <div>
          <p className={labelCls}>Readme (plain text)</p>
          <pre className="rounded border border-[#1e1e32] bg-[#0a0a14] p-2 text-[11px] font-mono text-gray-300 whitespace-pre-wrap max-h-64 overflow-y-auto">{bundle.readme}</pre>
        </div>
      )}
      <div>
        <p className={labelCls}>Source</p>
        <pre className="rounded border border-[#1e1e32] bg-[#0a0a14] p-2 text-[11px] font-mono text-gray-300 whitespace-pre overflow-x-auto max-h-96 overflow-y-auto">{check?.source ?? bundle.source}</pre>
      </div>
      <div className="flex flex-wrap gap-2">
        <button className={btnPrimary} disabled={busy || blocked} onClick={run}>{busy ? 'Importing…' : replace ? `Replace ${name}` : 'Import (starts polling)'}</button>
        <button className={btnPlain} disabled={busy} onClick={onCancel}>Cancel</button>
      </div>
    </div>
  );
}

// ── The page ──────────────────────────────────────────────────────────────────

export default function BuildRaptorPage() {
  const { data: list, mutate: refreshList, error: listError } = useSWR('raptors', listRaptors, { refreshInterval: 5_000 });
  const { data: templates } = useSWR('raptor-templates', getRaptorTemplates);
  const [confirm, confirmDialog] = useConfirm();

  const [selected, setSelected] = useState<string | null>(null);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [saved, setSaved] = useState<{ manifest: string; source: string } | null>(null);
  const [tab, setTab] = useState<Tab>('script');
  const [problems, setProblems] = useState<string[] | null>(null);
  const [busy, setBusy] = useState(false);
  const [pending, setPending] = useState<'check' | 'save' | 'delete' | null>(null);
  const problemsRef = useRef<HTMLDivElement>(null);
  const [importing, setImporting] = useState<{ bundle: RaptorBundle; fileName: string; localName?: string } | null>(null);
  const fileRef = useRef<HTMLInputElement>(null);

  const showProblems = (list: string[], what: 'Check' | 'Save' | 'Delete') => {
    setProblems(list);
    const scroll = () => problemsRef.current?.scrollIntoView({ behavior: 'smooth', block: 'center' });
    window.requestAnimationFrame(scroll);
    toast.error(what === 'Check' ? `Check found ${list.length} problem${list.length === 1 ? '' : 's'}.` : `${what} failed: ${list.length} problem${list.length === 1 ? '' : 's'}. Nothing was changed.`,
      { action: { label: 'Show', run: scroll } });
  };

  const draftKey = draft ? JSON.stringify(normalized(draft).manifest) : '';
  const dirty = !!draft && (!saved || draftKey !== saved.manifest || draft.source !== saved.source);

  useEffect(() => {
    if (!dirty) return;
    const warn = (e: BeforeUnloadEvent) => { e.preventDefault(); e.returnValue = ''; };
    window.addEventListener('beforeunload', warn);
    return () => window.removeEventListener('beforeunload', warn);
  }, [dirty]);

  const openSeq = useRef(0);
  const open = async (name: string) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    const seq = ++openSeq.current;
    let d;
    try { d = await getRaptor(name); } catch (e) {
      if (seq === openSeq.current) setProblems([`Could not open ${name}: ${problemsOf(e).join('; ')}`]);
      return;
    }
    if (seq !== openSeq.current) return;
    setImporting(null); setTab('script'); setSelected(name);
    if (d.manifest && typeof d.source === 'string') {
      const next = draftOf(d.manifest, d.source, false);
      setDraft(next);
      setSaved({ manifest: JSON.stringify(normalized(next).manifest), source: d.source });
      setProblems(null);
    } else {
      let manifest: RaptorManifest = { name, display_name: name, host: '', paths: [], poll_secs: { default: 900, min: 0 }, daily_request_cap: 96, fields: {}, params: {} };
      try { if (d.manifest_raw) manifest = { ...manifest, ...JSON.parse(d.manifest_raw) }; } catch { /* keep the stub */ }
      setDraft(draftOf(manifest, d.source ?? '', false));
      setSaved(null);
      setProblems(d.broken ? [`Did not load: ${d.broken}`] : null);
    }
  };

  const startFrom = async (t: RaptorTemplate) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    ++openSeq.current;
    setImporting(null); setSelected(null); setProblems(null); setTab('script');
    setDraft(draftOf(structuredClone(t.manifest), t.source, true));
    setSaved(null);
  };

  const check = async () => {
    if (!draft) return;
    const { manifest, problems: local } = normalized(draft);
    if (local.length) { showProblems(local, 'Check'); return; }
    setBusy(true); setPending('check');
    try {
      const p = await validateRaptor(manifest, draft.source);
      if (p.length) showProblems(p, 'Check'); else { setProblems([]); toast.success('Check passed: no problems found.'); }
    } catch (e) { showProblems(problemsOf(e), 'Check'); } finally { setBusy(false); setPending(null); }
  };

  const save = async () => {
    if (!draft) return;
    const { manifest: m, problems: local } = normalized(draft);
    if (local.length) { showProblems(local, 'Save'); return; }
    if (draft.isNew && (list?.raptors.some((x) => x.name === m.name) || list?.broken.some((x) => x.name === m.name))) {
      showProblems([`A raptor named '${m.name}' already exists. Pick another name, or open it to edit it.`], 'Save');
      return;
    }
    if (draft.isNew) {
      const ok = await confirm({
        title: `Save ${m.display_name || m.name} and start polling?`, confirmLabel: 'Save and poll',
        body: (
          <div className="space-y-1 text-xs font-mono text-gray-300">
            <p>From the next second, this instance will GET <span className="text-gray-100">https://{m.host}</span> on {m.paths.length} path{m.paths.length === 1 ? '' : 's'}, every {num(m.poll_secs.default)} s, up to {num(m.daily_request_cap)} times a day{m.secret ? `, sending ${m.secret.name} as ${m.secret.header}` : ', with no secret'}.</p>
            <p className="text-gray-500">Only the manifest&apos;s host and paths; private addresses, redirects and proxies are refused by the engine.</p>
          </div>
        ),
      });
      if (!ok) return;
    }
    setBusy(true); setPending('save');
    try {
      const r = await saveRaptor(m, draft.source, draft.isNew);
      setProblems(null);
      toast.success(`Saved as version ${r.version}. ${r.note}`);
      ++openSeq.current;
      setSelected(m.name);
      setDraft({ ...draft, manifest: m, isNew: false });
      setSaved({ manifest: JSON.stringify(m), source: draft.source });
      await refreshList();
    } catch (e) { showProblems(problemsOf(e), 'Save'); } finally { setBusy(false); setPending(null); }
  };

  const remove = async () => {
    if (!selected) return;
    const readers = list?.raptors.find((r) => r.name === selected)?.consumers ?? [];
    const ok = await confirm({
      title: `Delete ${selected}?`, tone: 'danger', confirmLabel: 'Delete',
      body: `The script and its manifest are removed and its signal disappears.${readers.length ? ` ${readers.length} viper${readers.length === 1 ? '' : 's'} declared it (${readers.map((c) => c.display_name).join(', ')}) and will read () for it.` : ''}`,
    });
    if (!ok) return;
    setBusy(true); setPending('delete');
    try {
      await deleteRaptor(selected);
      setSelected(null); setDraft(null); setSaved(null); setProblems(null);
      toast.success(`Deleted ${selected}.`);
      await refreshList();
    } catch (e) { showProblems(problemsOf(e), 'Delete'); } finally { setBusy(false); setPending(null); }
  };

  const openImport = async (next: { bundle: RaptorBundle; fileName: string; localName?: string }) => {
    if (dirty && !(await confirm({ title: 'Discard unsaved changes?', tone: 'danger', confirmLabel: 'Discard' }))) return;
    ++openSeq.current;
    setSelected(null); setDraft(null); setSaved(null); setProblems(null);
    setImporting(next);
  };

  const pickFile = async (f: File | undefined) => {
    if (fileRef.current) fileRef.current.value = '';
    if (!f) return;
    try {
      const bundle = await readRaptorBundleFile(f);
      await openImport({ bundle, fileName: f.name });
    } catch (e) { toast.error(e instanceof Error ? e.message : String(e)); }
  };

  const exportCurrent = async () => {
    if (!selected) return;
    try {
      const b = await exportRaptor(selected);
      const url = URL.createObjectURL(new Blob([JSON.stringify(b, null, 2)], { type: 'application/json' }));
      const a = document.createElement('a');
      a.href = url; a.download = `${selected}.dradis-raptor.json`;
      document.body.appendChild(a); a.click(); a.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 1_000);
      toast.success(dirty ? `Exported the saved version of ${selected}; your unsaved changes are not in it.` : `Exported ${selected}.`);
    } catch (e) { toast.error(`Export failed: ${problemsOf(e).join('; ')}`); }
  };

  const resetMemory = async () => {
    if (!selected) return;
    if (!(await confirm({ title: 'Reset the raptor’s memory?', body: 'Clears the `this` state the script keeps between polls. The next poll starts fresh.' }))) return;
    try { await resetRaptorState(selected); toast.success(`Cleared ${selected}'s memory.`); }
    catch (e) { toast.error(`Memory not reset: ${problemsOf(e).join('; ')}`); }
  };

  const current = useMemo(() => list?.raptors.find((r) => r.name === selected), [list, selected]);
  const tabs: { id: Tab; label: string; needsSaved?: boolean }[] = [
    { id: 'script', label: 'Script' },
    { id: 'settings', label: 'Settings', needsSaved: true },
    { id: 'fetch', label: 'Fetch once' },
    { id: 'health', label: 'Health', needsSaved: true },
    { id: 'reference', label: 'Reference' },
  ];

  return (
    <div className="space-y-6">
      {confirmDialog}
      <div>
        <h2 className="text-sm font-mono uppercase tracking-wide text-teal-300">📡 Build a Raptor</h2>
        <p className="text-[11px] font-mono text-gray-500 mt-1 max-w-3xl">
          Write a signal source as a script and save it: it polls one REST endpoint on one host, on its own interval under a
          daily cap, and publishes the fields its manifest declares. Your script vipers read them as ctx.signals.&lt;name&gt;.
          The engine owns the network: the host, the paths, the address checks, the secret and the budget. A raptor cannot
          trade; its only effect is a map of numbers a viper may look at.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-4 gap-4">
        <aside className="space-y-3">
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Your raptors</p>
            {listError && <p className="text-[11px] font-mono text-red-300">Could not load: {String(listError.message ?? listError)}</p>}
            {list && list.raptors.length === 0 && list.broken.length === 0 && (
              <p className="text-[11px] font-mono text-gray-500">None yet. Start from a template below.</p>
            )}
            {list?.raptors.map((r) => {
              const b = raptorBadge(r.status);
              return (
                <button key={r.name} onClick={() => open(r.name)}
                        className={`w-full text-left rounded border px-2 py-1.5 transition-colors ${selected === r.name ? 'border-teal-500/50 bg-teal-500/10' : 'border-[#1e1e32] hover:bg-white/[0.02]'}`}>
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-mono text-gray-200 truncate">{r.manifest.display_name}</span>
                    <span className={`text-[9px] font-mono uppercase border rounded px-1 ${b.cls}`}>{b.label}</span>
                  </div>
                  <div className="text-[10px] font-mono text-gray-500">
                    {r.name} · {r.manifest.host}{r.status ? ` · ${r.status.used_today}/${r.status.cap} today` : ''}
                    {r.status?.fetched_at ? ` · ${ago(r.status.feed_age_secs)}` : ''}
                    {r.provenance === 'imported' && <span className="text-indigo-300"> · imported</span>}
                    {r.provenance === 'edited' && <span className="text-indigo-300"> · imported, edited</span>}
                  </div>
                </button>
              );
            })}
            {list?.broken.map((b) => (
              <button key={b.name} onClick={() => open(b.name)} className="w-full text-left rounded border border-red-500/30 bg-red-500/5 px-2 py-1.5">
                <div className="text-xs font-mono text-red-300">{b.name} · did not load</div>
                <div className="text-[10px] font-mono text-red-300/70 truncate" title={b.error}>{b.error}</div>
              </button>
            ))}
          </div>
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Import</p>
            <p className="text-[10px] font-mono text-gray-500">
              A raptor exported from another DRADIS (a <span className="text-gray-400">.dradis-raptor.json</span> file). You see its host,
              paths, secret and cadence, and confirm, before anything is saved.
            </p>
            <input ref={fileRef} type="file" accept=".json,application/json" className="hidden" onChange={(e) => pickFile(e.target.files?.[0])} />
            <button className={btnPlain} disabled={busy} onClick={() => fileRef.current?.click()}>Import a raptor file…</button>
          </div>
          <RaptorCommunityCard disabled={busy} onReview={(bundle, label, localName) => openImport({ bundle, fileName: label, localName })} />
          <div className="card p-3 border border-[#1e1e32] space-y-2">
            <p className={labelCls}>Templates</p>
            {templates?.map((t) => (
              <button key={t.id} onClick={() => startFrom(t)} className="w-full text-left rounded border border-[#1e1e32] px-2 py-1.5 hover:bg-white/[0.02]">
                <div className="text-xs font-mono text-gray-200">{t.title}</div>
                <div className="text-[10px] font-mono text-gray-500">{t.summary}</div>
              </button>
            ))}
            <p className="text-[10px] font-mono text-gray-600">
              Worked examples against real providers are community raptors, above. The built-in raptors (price, funding, derivatives,
              the Alpaca feeds, the sports board) are compiled into the engine.
            </p>
          </div>
        </aside>

        <section className="lg:col-span-3 space-y-3">
          {importing ? (
            <ImportPanel key={`${importing.fileName}:${importing.bundle.sha256}:${importing.localName ?? ''}`} bundle={importing.bundle} fileName={importing.fileName} initialName={importing.localName}
                         onCancel={() => setImporting(null)}
                         onDone={async (name) => { setImporting(null); await refreshList(); await open(name); }} />
          ) : !draft ? (
            <div className="card p-6 border border-[#1e1e32] text-xs font-mono text-gray-500 space-y-3">
              {problems && problems.length > 0 && (
                <div ref={problemsRef} className="rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-red-300 whitespace-pre-wrap">{problems.join('\n')}</div>
              )}
              <div>Pick a raptor, or start one from a template.</div>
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
                    {draft.isNew ? 'new, not saved' : `ctx.signals.${draft.manifest.name}${current ? ` · version ${current.version}` : ''}`}
                  </div>
                  {!draft.isNew && current?.manifest.origin && (
                    <div className="text-[10px] font-mono text-indigo-300">
                      {current.provenance === 'edited' ? 'Imported, then edited here' : 'Imported'} from {current.manifest.origin.source === 'file' ? 'a file' : current.manifest.origin.source}
                      {current.manifest.origin.name !== current.name ? ` as ${current.manifest.origin.name}` : ''}
                      {current.manifest.origin.publisher ? ` · by ${current.manifest.origin.publisher}` : ''}
                      {current.manifest.origin.version ? ` ${current.manifest.origin.version}` : ''}
                    </div>
                  )}
                </div>
                <div className="flex gap-1" role="tablist">
                  {tabs.map((t) => (
                    <button key={t.id} role="tab" aria-selected={tab === t.id} disabled={t.needsSaved && draft.isNew} onClick={() => setTab(t.id)}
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
                  <ManifestForm draft={draft} setDraft={setDraft} limits={list?.limits} disabled={busy} />
                  <CodeEditor value={draft.source} onChange={(source) => setDraft({ ...draft, source })} disabled={busy} />
                  <div className="flex flex-wrap gap-2">
                    <button className={btnPlain} disabled={busy} onClick={check}>{pending === 'check' ? 'Checking…' : 'Check'}</button>
                    <button className={btnPrimary} disabled={busy || !dirty} onClick={save}>{pending === 'save' ? 'Saving…' : draft.isNew ? 'Save (starts polling)' : 'Save'}</button>
                    {saved && <button className={btnPlain} disabled={busy || !dirty} onClick={() => setDraft(draftOf(JSON.parse(saved.manifest), saved.source, false))}>Revert</button>}
                    {!draft.isNew && saved && <button className={btnPlain} disabled={busy} onClick={exportCurrent} title="Download the saved version as a bundle file another DRADIS can import">Export</button>}
                    {!draft.isNew && saved && <button className={btnPlain} disabled={busy} onClick={resetMemory}>Reset memory</button>}
                    {!draft.isNew && <button className={btnDanger} disabled={busy} onClick={remove}>{pending === 'delete' ? 'Deleting…' : 'Delete'}</button>}
                  </div>
                  <p className="text-[10px] font-mono text-gray-600">
                    Saving checks the manifest and compiles the script first; if anything is wrong nothing is written and the running
                    version keeps running. A saved raptor polls within seconds (a new one within one); until that poll lands, vipers read ()
                    for it rather than the previous version&apos;s fields.
                  </p>
                </div>
              )}
              {tab === 'settings' && current && <SettingsPanel key={current.name} item={current} onChanged={() => { void refreshList(); }} />}
              {tab === 'fetch' && <FetchOncePanel name={draft.manifest.name} draft={draft} isNew={draft.isNew} dirty={dirty} />}
              {tab === 'health' && current && <HealthPanel item={current} />}
              {tab === 'reference' && <ReferencePanel />}
            </div>
          )}
        </section>
      </div>
    </div>
  );
}
