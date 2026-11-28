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

import { PNL_RANGES, type PnlRange } from '@/lib/pnlRange';

/**
 * The time-window picker the Portfolio Overview chart and the Trade Log share
 * (24h, 3d, 7d, 30d, All). One control, so the two pages name the same
 * windows the same way and remember the same choice. [E112]
 */
export default function RangeControl({ range, onChange, enabled, disabledTitle, ariaLabel }: {
  range: PnlRange;
  onChange: (r: PnlRange) => void;
  /** Whether a window can be offered; every window is offered when absent. */
  enabled?: (r: PnlRange) => boolean;
  /** Tooltip on a window that cannot be offered. */
  disabledTitle?: string;
  ariaLabel: string;
}) {
  return (
    <div className="flex items-center gap-0.5 rounded border border-[#1e1e32] bg-[#0d0d1a] p-0.5" role="group" aria-label={ariaLabel}>
      {PNL_RANGES.map(r => {
        const on = enabled ? enabled(r.id) : true;
        const active = r.id === range;
        return (
          <button
            key={r.id}
            type="button"
            disabled={!on}
            aria-pressed={active}
            onClick={() => { if (on && !active) onChange(r.id); }}
            title={on
              ? (r.hours === null ? 'Show everything recorded' : `Show the last ${r.label}`)
              : (disabledTitle ?? 'Not enough history yet')}
            className={`px-2 py-0.5 rounded text-[10px] font-mono transition-colors ${
              active ? 'bg-indigo-500/25 text-indigo-200'
              : on ? 'text-gray-400 hover:text-gray-200 hover:bg-[#15152a]'
              : 'text-gray-700 cursor-not-allowed'
            }`}
          >
            {r.label}
          </button>
        );
      })}
    </div>
  );
}
