// SPDX-License-Identifier: AGPL-3.0-only

import type { ChartPosition, ChartTrade, PaperMarker } from './types';

/**
 * Script vipers' paper trades as Portfolio Overview chart markers.
 *
 * The chart's markers came from the trade ledger and open positions only, so
 * a script's paper trades (their own ledger) never showed, although the
 * Simulated choice is shared with the Trade Log, which does show them. Each
 * becomes a simulated event, flagged exactly as a ghost row is (`ghost` /
 * `ghost_mode` true): it follows the Simulated choice, carries the amber
 * simulated styling, and never enters the money line. A closed row is an exit
 * marker at its close, an open row an entry marker at its open; a basket's
 * legs are marked one by one, as they settle. The engine leaves out rows
 * closed unscored, which have nothing to mark.
 */
export function paperToChartEvents(rows: PaperMarker[]): { trades: ChartTrade[]; positions: ChartPosition[] } {
  const trades: ChartTrade[] = [];
  const positions: ChartPosition[] = [];
  for (const r of rows) {
    const shared = {
      ts:       r.ts,
      strategy: `Script:${r.script}`,
      market:   r.market,
      side:     r.side,
      shares:   String(r.shares),
    };
    if (r.open) {
      positions.push({ ...shared, token_id: `paper-${r.id}`, entry_price: String(r.entry_price), ghost_mode: true });
    } else {
      trades.push({ ...shared, pnl: String(r.pnl ?? 0), reason: r.reason ?? 'paper', ghost: true });
    }
  }
  return { trades, positions };
}
