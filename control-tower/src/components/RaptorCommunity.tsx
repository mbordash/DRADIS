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
 * [E123] The Community card on Build a Raptor: browse the signed raptor
 * registry on dradis.live and open a version in the import review.
 *
 * The engine reaches its compiled-in raptor registry on "Browse" and
 * "Review", and checks every signature itself. The listing shows what each
 * raptor does on the network (host, secret, cadence) before the operator
 * opens it; importing goes through the same review, the same network
 * confirmation and the same route as a file.
 */

import { useState } from 'react';
import { fetchRaptorRegistry, fetchRaptorRegistryBundle } from '@/lib/api';
import type { RaptorBundle, RaptorRegistryListing, RaptorRegistryRaptor } from '@/lib/types';

const labelCls = 'block text-[10px] font-mono uppercase tracking-wide text-gray-500 mb-1';
const btn = 'px-3 py-1.5 rounded border text-xs font-mono transition-colors disabled:opacity-40 disabled:cursor-not-allowed';
const btnPlain = `${btn} border-[#1e1e32] text-gray-300 hover:bg-white/[0.03]`;
const btnSmall = 'px-2 py-0.5 rounded border text-[10px] font-mono transition-colors disabled:opacity-40 border-teal-500/40 text-teal-200 hover:bg-teal-500/10';

/** `1.10.0` sorts after `1.9.0`. */
function newer(a: string, b: string): boolean {
  const pa = a.split('.').map(Number), pb = b.split('.').map(Number);
  for (let i = 0; i < 3; i++) if ((pa[i] ?? 0) !== (pb[i] ?? 0)) return (pa[i] ?? 0) > (pb[i] ?? 0);
  return false;
}

export function RaptorCommunityCard({ disabled, onReview }: {
  disabled?: boolean;
  /** Open a fetched, verified bundle in the import review. `localName` is set
   *  for an update, to the installed copy's name. */
  onReview: (bundle: RaptorBundle, label: string, localName?: string) => void;
}) {
  const [listing, setListing] = useState<RaptorRegistryListing | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState<string | null>(null);

  const browse = async () => {
    setLoading('index'); setError(null);
    try { setListing(await fetchRaptorRegistry()); }
    catch (e) { setError(e instanceof Error ? e.message : String(e)); }
    finally { setLoading(null); }
  };

  const review = async (r: RaptorRegistryRaptor, version: string, localName?: string) => {
    const key = `${r.entry.publisher}/${r.entry.name}`;
    setLoading(key); setError(null);
    try {
      const got = await fetchRaptorRegistryBundle(r.entry.publisher, r.entry.name, version);
      onReview(got.bundle, `dradis.live · ${key} ${version}`, localName);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setLoading(null);
    }
  };

  return (
    <div className="card p-3 border border-[#1e1e32] space-y-2">
      <p className={labelCls}>Community</p>
      <p className="text-[10px] font-mono text-gray-500">
        Raptors published on <span className="text-gray-400">dradis.live</span>, signed by the registry. You see each one&apos;s host,
        secret and cadence here, review its script, and confirm its requests before anything is saved. Community content: not investment advice.
      </p>
      <p className="text-[10px] font-mono text-gray-500">
        Built one worth sharing? Export it and open a pull request on{' '}
        <a href="https://github.com/mbordash/dradis-contrib/blob/main/CONTRIBUTING.md" target="_blank" rel="noreferrer" className="text-sky-400 hover:underline">dradis-contrib</a>.
      </p>
      {!listing && (
        <button className={btnPlain} disabled={disabled || loading !== null} onClick={browse}>
          {loading === 'index' ? 'Loading…' : 'Browse community raptors'}
        </button>
      )}
      {error && <div className="rounded border border-red-500/30 bg-red-500/10 px-2 py-1.5 text-[10px] font-mono text-red-300 whitespace-pre-wrap">{error}</div>}
      {listing && (
        <div className="space-y-1.5">
          {listing.raptors.length === 0 && <p className="text-[10px] font-mono text-gray-500">Nothing published yet.</p>}
          {listing.raptors.map((r) => {
            const key = `${r.entry.publisher}/${r.entry.name}`;
            const copies = r.installed.map((inst) => ({
              inst,
              update: r.available && inst.version && newer(r.available, inst.version) ? r.available : null,
              yanked: r.entry.versions.find((x) => x.version === inst.version)?.yanked,
            }));
            const inst = copies[0]?.inst;
            return (
              <div key={key} className="rounded border border-[#1e1e32] px-2 py-1.5 space-y-1">
                <div className="flex items-start justify-between gap-2">
                  <div className="min-w-0">
                    <div className="text-xs font-mono text-gray-200 truncate">{r.entry.display_name}</div>
                    <div className="text-[10px] font-mono text-gray-500 truncate">
                      {key}{r.available ? ` · ${r.available}` : ''}
                    </div>
                  </div>
                  {r.available && !inst && (
                    <button className={btnSmall} disabled={disabled || loading !== null} onClick={() => review(r, r.available!)}>
                      {loading === key ? '…' : 'Review'}
                    </button>
                  )}
                </div>
                {r.entry.description && <div className="text-[10px] font-mono text-gray-500">{r.entry.description}</div>}
                <div className="text-[10px] font-mono text-gray-400">
                  <span className="text-gray-500">calls</span> https://{r.entry.host}
                  {' · '}<span className="text-gray-500">secret</span> {r.entry.secret ?? 'none'}
                  {' · '}<span className="text-gray-500">every</span> {r.entry.poll_secs} s, {r.entry.daily_request_cap}/day
                </div>
                {r.entry.fields.length > 0 && (
                  <div className="text-[10px] font-mono text-gray-600 truncate" title={r.entry.fields.join(', ')}>
                    fields: {r.entry.fields.join(', ')}
                  </div>
                )}
                {copies.map(({ inst: c, update, yanked }) => (
                  <div key={c.name} className="space-y-0.5">
                    <div className="flex items-center justify-between gap-2 text-[10px] font-mono text-indigo-300">
                      <span>
                        installed as {c.name}{c.version ? ` (${c.version})` : ''}{c.provenance === 'edited' ? ', edited here' : ''}
                        {!update && r.available && c.version === r.available ? ' · up to date' : ''}
                        {c.status && !c.status.secret_set && r.entry.secret ? ' · secret not set' : ''}
                      </span>
                      {update && (
                        <button className={btnSmall} disabled={disabled || loading !== null} onClick={() => review(r, update, c.name)}>
                          {loading === key ? '…' : `Update to ${update}`}
                        </button>
                      )}
                    </div>
                    {update && c.provenance === 'edited' && (
                      <div className="text-[10px] font-mono text-amber-300">Updating replaces your edits to {c.name}. Export it first to keep them.</div>
                    )}
                    {yanked && (
                      <div className="flex items-center justify-between gap-2">
                        <div className="text-[10px] font-mono text-red-300">The registry withdrew this version: {yanked}</div>
                        {!update && r.available && r.available !== c.version && (
                          <button className={btnSmall} disabled={disabled || loading !== null} onClick={() => review(r, r.available!, c.name)}>
                            {loading === key ? '…' : `Replace with ${r.available}`}
                          </button>
                        )}
                      </div>
                    )}
                  </div>
                ))}
                {!r.available && (
                  <div className="text-[10px] font-mono text-amber-300">
                    {r.entry.versions.every((x) => x.yanked) ? 'Withdrawn by the registry.' : `Needs a newer DRADIS (raptor API level above ${listing.api_version}).`}
                  </div>
                )}
              </div>
            );
          })}
          <button className="text-[10px] font-mono text-gray-500 hover:text-gray-300" disabled={loading !== null} onClick={browse}>Refresh</button>
        </div>
      )}
    </div>
  );
}
