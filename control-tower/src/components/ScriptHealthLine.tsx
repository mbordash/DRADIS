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
 * [B173] Errors a script viper has thrown on one squadron since its version was
 * saved or the engine started, and how near its heaviest call came to the
 * operation limit. An error stops only that one call, so a script that fails on
 * a rare branch otherwise looks healthy: it runs, and never trades.
 */

import type { ScriptHealth } from '@/lib/types';
import { fmtAgo } from '@/components/ViperCard';

export const peakText = (h: { peak_operations: number; max_operations: number }) =>
  `peak ${h.peak_operations.toLocaleString('en-US')} / ${h.max_operations.toLocaleString('en-US')} operations`;

export default function ScriptHealthLine({ health }: { health?: ScriptHealth | null }) {
  if (!health) return null;
  const secs = health.last_error_at ? Math.max(0, Math.round((Date.now() - Date.parse(health.last_error_at)) / 1000)) : null;
  return (
    <div className="space-y-0.5 text-[11px] font-mono">
      {health.errors > 0 && (
        <div className="rounded border border-red-500/40 bg-red-500/10 px-2 py-1 text-red-300 whitespace-pre-wrap break-words"
             title="Each error stops that one call: the script does nothing on that tick. Counted since this version was saved or the engine started; saving a changed script or Reset state clears it.">
          {health.errors.toLocaleString('en-US')} script error{health.errors === 1 ? '' : 's'}
          {secs != null && `, last ${fmtAgo(secs)}`}: {health.last_error}
        </div>
      )}
      <div className={health.near_limit ? 'text-amber-300' : 'text-gray-500'}
           title="The most work one call has done, against the limit where the engine stops it. A stopped call does nothing on that tick.">
        {peakText(health)}{health.near_limit && ' · close to the limit'}
      </div>
    </div>
  );
}
