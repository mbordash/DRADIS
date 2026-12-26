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
 * [E86] A scripted viper on a squadron's page: what it is doing here, its mode,
 * and a switch for this squadron only. The script itself, its Live switch and
 * its parameters are edited on the Build a Viper page.
 */

import { useEffect, useState } from 'react';
import useSWR from 'swr';
import type { DynamicConfig } from '@/lib/types';
import type { ScriptReads, ViperStatusRow } from '@/lib/api';
import { listRaptors, listScripts } from '@/lib/api';
import { raptorWhy } from '@/lib/raptorBadge';
import { fmtAgo, isTroubled } from '@/components/ViperCard';
import ScriptHealthLine from '@/components/ScriptHealthLine';

/** [E123] "needs: Tennis Live Score ✓" for each scripted raptor the viper's
 *  manifest declares, green when the raptor is providing it now (healthy, not
 *  stale, in budget, and the named field published), amber otherwise. The
 *  lists are shared SWR keys with the Build pages, so a squadron with several
 *  script cards costs two requests, not two per card. */
function NeedsLine({ name }: { name: string }) {
  const { data: scripts } = useSWR('scripts', listScripts, { refreshInterval: 15_000 });
  const wanted = scripts?.scripts.find((s) => s.name === name)?.manifest.requires_signals ?? [];
  // The raptor list is fetched only for a viper that declares a signal.
  const { data: raptors } = useSWR(wanted.length ? 'raptors' : null, listRaptors, { refreshInterval: 15_000 });
  if (wanted.length === 0) return null;
  const items = wanted.map((entry) => {
    const [raptor, field] = entry.split('.');
    const r = raptors?.raptors.find((x) => x.name === raptor);
    const s = r?.status;
    const provided = !!s && !s.paused && s.healthy && !s.stale && !s.over_budget && (!field || field in s.fields);
    const label = r?.manifest.display_name ?? raptor;
    const why = !r ? 'no such raptor on this instance' : raptorWhy(s, field);
    return { entry, label: field ? `${label}.${field}` : label, provided, why };
  });
  return (
    <div className="text-[11px] font-mono text-gray-400 flex flex-wrap gap-x-2 gap-y-0.5" title="Scripted raptors this viper reads (ctx.signals). Amber means the script reads () for it right now.">
      <span className="text-gray-500">needs:</span>
      {items.map((i) => (
        <span key={i.entry} className={i.provided ? 'text-teal-300' : 'text-amber-300'} title={i.why}>{i.label} {i.provided ? '✓' : '○'}</span>
      ))}
    </div>
  );
}

/** [E130] A book older than this reads amber on the card: the script still
 *  sees it, but a quiet book and a dropped feed look the same. */
const STALE_BOOK_MS = 10_000;

const fmtMs = (ms: number | null | undefined) =>
  ms == null ? '—' : ms < 1000 ? `${ms} ms` : ms < 60_000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms / 60_000)} min`;
const fmtPx = (p: number | null | undefined) => (p == null ? '—' : p.toFixed(2));
const fmtStrike = (k: number | null | undefined) =>
  k == null ? '—' : k.toLocaleString('en-US', { maximumFractionDigits: k < 10 ? 4 : 2 });
const fmtLeft = (secs: number | null | undefined) =>
  secs == null ? '' : secs < 60 ? `${secs}s` : `${Math.floor(secs / 60)}m`;

/** [E130] What the script read beyond its own market on its last evaluation:
 *  each watched market (its status, rungs, oldest book, fit) and
 *  the squadrons in ctx.peers with their YES quotes. The engine summarizes the
 *  values the script was handed, so this is what the script saw. */
function ReadsPanel({ reads }: { reads: ScriptReads }) {
  return (
    <div className="text-[11px] font-mono text-gray-400 space-y-1 border-t border-[#1e1e32] pt-2">
      {(reads.watch ?? []).map((w) => {
        const ready = w.status === 'ready';
        const stale = (w.oldest_book_ms ?? 0) > STALE_BOOK_MS;
        return (
          <div key={w.name} title={`ctx.watch.${w.name} (${w.kind.replace('_', ' ')}). ${ready ? 'The script reads it.' : 'The script reads () for it, for the reason shown.'}`}>
            <span className="text-gray-500">watch {w.name}: </span>
            {!ready ? (
              <span className="text-amber-300">{w.status}</span>
            ) : (
              <>
                <span className="text-teal-300">{w.streamed} of {w.listed ?? '—'} strikes</span>
                {' '}({fmtStrike(w.low_strike)}–{fmtStrike(w.high_strike)}) · {w.quoted} quoted ·{' '}
                <span className={stale ? 'text-amber-300' : ''} title="The oldest book among the streamed strikes. A quiet book and a dropped feed look the same.">
                  oldest book {fmtMs(w.oldest_book_ms)}
                </span>
                {w.fit ? (
                  <span title={`Probit fit through ${w.fit.n} strikes; misses its own mids by up to ${w.fit.max_resid_z?.toFixed(2)} z`}>
                    {' '}· fit {fmtStrike(w.fit.center)} ± {fmtStrike(w.fit.sigma)}
                  </span>
                ) : <span className="text-amber-300"> · no fit (too few strikes quoted)</span>}
                {w.close_secs != null && <span className="text-gray-500"> · closes in {fmtLeft(w.close_secs)}</span>}
              </>
            )}
          </div>
        );
      })}
      {reads.peers && (
        <details>
          <summary className="cursor-pointer text-gray-500" title="The squadrons in ctx.peers on the last evaluation, with each market's YES bid/ask and the age of its book.">
            peers: {reads.peers.total} squadron{reads.peers.total === 1 ? '' : 's'}
          </summary>
          <div className="pl-2 space-y-0.5 mt-1">
            {reads.peers.squadrons.map((p) => (
              <div key={p.squadron_id}>
                <span className="text-gray-300">{p.squadron_id}</span>
                {p.roles.length === 0 && <span className="text-gray-600"> · no open market</span>}
                {p.roles.map((r) => (
                  <span key={r.role} className={(r.book_age_ms ?? 0) > STALE_BOOK_MS ? 'text-amber-300' : ''}
                        title={`${r.market_name ?? ''}${r.secs_to_close != null ? `, closes in ${fmtLeft(r.secs_to_close)}` : ''}`}>
                    {' '}· {r.role} {fmtPx(r.yes_bid)}/{fmtPx(r.yes_ask)} ({fmtMs(r.book_age_ms)})
                  </span>
                ))}
              </div>
            ))}
            {reads.peers.total > reads.peers.squadrons.length && (
              <div className="text-gray-600">and {reads.peers.total - reads.peers.squadrons.length} more</div>
            )}
          </div>
        </details>
      )}
    </div>
  );
}

export default function ScriptViperCard({ row, squadronId, config, onPatch }: {
  row: ViperStatusRow;
  squadronId: string;
  config: DynamicConfig;
  onPatch: (patch: Partial<DynamicConfig>) => Promise<void>;
}) {
  const name = row.strategy.replace(/^Script:/, '');
  const cfg = config.custom_vipers?.[name] ?? {};
  const enabled = cfg.enabled ?? true;
  const paperHere = (cfg.paper_here ?? false) || !!config.squadron_held;
  // [E102a] Live on the instance, but paper on a squadron that says so.
  const live = !!cfg.live && !paperHere;
  const mode = !enabled ? 'off' : live ? (config.ghost_mode ? 'live · ghost' : 'live') : (cfg.live ? 'paper here' : 'paper');
  const modeCls = mode === 'live' ? 'text-red-300 border-red-500/40'
    : mode === 'live · ghost' ? 'text-amber-300 border-amber-500/40'
    : mode === 'paper' || mode === 'paper here' ? 'text-teal-300 border-teal-500/40' : 'text-gray-500 border-gray-600/40';
  const { data: scripts } = useSWR('scripts', listScripts, { refreshInterval: 15_000 });
  const health = scripts?.scripts.find((s) => s.name === name)?.running_on.find((a) => a.squadron === squadronId)?.health;
  const bad = isTroubled(row) || (health?.errors ?? 0) > 0;
  // [E102b] This squadron's share of the script's cap; blank = no share,
  // only the script's cap applies.
  const savedHere = cfg.max_exposure_here_usdc == null ? '' : String(cfg.max_exposure_here_usdc);
  const [capHere, setCapHere] = useState(savedHere);
  // Follow the saved value after a save or a config poll.
  useEffect(() => { setCapHere(savedHere); }, [savedHere]);
  const capDirty = capHere.trim() !== savedHere;
  const capValid = capHere.trim() === '' || (Number.isFinite(Number(capHere)) && Number(capHere) > 0);

  return (
    <div className={`card p-4 border ${bad ? 'border-red-500/40' : 'border-indigo-500/20'} space-y-2`}>
      <div className="flex items-center justify-between gap-2">
        <div>
          <div className="text-sm font-mono text-gray-100">🛠️ {name}</div>
          <div className="text-[10px] font-mono text-gray-500">your script · eval {fmtAgo(row.last_eval_secs_ago)}</div>
        </div>
        <span className={`text-[9px] font-mono uppercase border rounded px-1 ${modeCls}`}>{mode}</span>
      </div>
      {row.detail && <div className="text-[11px] font-mono text-gray-300">{row.detail}</div>}
      <ScriptHealthLine health={health} />
      <NeedsLine name={name} />
      {row.reads && <ReadsPanel reads={row.reads} />}
      {row.last_reason && row.last_reason !== row.last_buy_refused && (
        <div className={`text-[11px] font-mono ${bad || row.last_reason.startsWith('script error') ? 'text-red-300' : 'text-gray-400'}`}>
          {row.last_reason}
        </div>
      )}
      {row.last_buy_refused && (
        <div className="text-[11px] font-mono text-amber-300" title="A buy the script decided on, refused by an engine check after the decision">
          buy refused {fmtAgo(row.last_buy_refused_secs_ago ?? null)}: {row.last_buy_refused}
        </div>
      )}
      <div className="flex items-center gap-2 text-[11px] font-mono text-gray-400"
           title="This squadron's share of the script's cap: at most this much open here. The script's own cap still applies across every squadron. Blank: no share.">
        <span>Cap here $</span>
        <input
          className="w-16 bg-[#0d0d1a] border border-[#1e1e32] rounded px-1 py-0.5 text-gray-200"
          value={capHere}
          placeholder="—"
          onChange={(e) => setCapHere(e.target.value)}
        />
        {capDirty && (
          <button
            disabled={!capValid}
            className="px-2 py-0.5 rounded border border-indigo-500/50 text-indigo-200 disabled:opacity-40"
            onClick={() => onPatch({ custom_vipers: { [name]: { max_exposure_here_usdc: capHere.trim() === '' ? null : capHere.trim() } } })}
          >
            Save
          </button>
        )}
      </div>
      <div className="flex items-center justify-between pt-1">
        <button
          className={`px-2 py-1 rounded border text-[11px] font-mono ${enabled ? 'border-teal-500/50 bg-teal-500/10 text-teal-200' : 'border-[#1e1e32] text-gray-400'}`}
          onClick={() => onPatch({ custom_vipers: { [name]: { enabled: !enabled } } })}
          title="This squadron only. Off stops new entries; what it holds keeps its exits."
        >
          {enabled ? 'On here' : 'Off here'}
        </button>
        {/* [E102a] Hidden while the squadron is held: every script is paper there. */}
        {cfg.live && !config.squadron_held && (
          <button
            className={`px-2 py-1 rounded border text-[11px] font-mono ${paperHere ? 'border-teal-500/50 bg-teal-500/10 text-teal-200' : 'border-red-500/40 text-red-200'}`}
            onClick={() => onPatch({ custom_vipers: { [name]: { paper_here: !paperHere } } })}
            title="This squadron only. Paper here keeps the script in its paper ledger on this squadron while it trades live elsewhere."
          >
            {paperHere ? 'Paper here' : 'Live here'}
          </button>
        )}
        <a href="#vipers" className="text-[11px] font-mono text-indigo-300 hover:text-indigo-200">Edit in Build a Viper →</a>
      </div>
    </div>
  );
}
