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

/** [E123] The one-word state of a scripted raptor for its badge, shared by the
 *  Build a Raptor list, the Telemetry panel and the viper card's needs line.
 *  Health first: a raptor that answers without its key is still providing a
 *  signal, so "no secret" is a warning for the Health tab, not the badge. */

import type { RaptorStatus } from './types';

export function raptorBadge(s: RaptorStatus | null | undefined): { label: string; cls: string } {
  if (!s) return { label: 'new', cls: 'text-gray-500 border-gray-600/40' };
  if (s.paused) return { label: 'paused', cls: 'text-gray-400 border-gray-600/40' };
  if (s.over_budget) return { label: 'over budget', cls: 'text-amber-300 border-amber-500/40' };
  if (s.healthy && s.stale) return { label: 'stale', cls: 'text-amber-300 border-amber-500/40' };
  if (s.healthy) return { label: 'healthy', cls: 'text-teal-300 border-teal-500/40' };
  if (s.secret_name && !s.secret_set) return { label: 'no secret', cls: 'text-amber-300 border-amber-500/40' };
  if (s.consecutive_failures > 0) return { label: 'failing', cls: 'text-red-300 border-red-500/40' };
  return { label: 'waiting', cls: 'text-gray-400 border-gray-600/40' };
}

/** Why a raptor is not providing a signal right now, in the operator's words. */
export function raptorWhy(s: RaptorStatus | null | undefined, field?: string): string {
  if (!s) return 'no such raptor on this instance';
  if (s.paused) return 'paused on its Settings tab';
  if (s.over_budget) return 'over budget';
  if (!s.fetched_at) return s.last_error ? `not yet: ${s.last_error}` : 'no sample yet';
  if (!s.healthy) return s.last_error ?? 'failing';
  if (s.stale) return 'stale';
  if (field && !(field in s.fields)) return `field ${field} not published`;
  return 'providing';
}
