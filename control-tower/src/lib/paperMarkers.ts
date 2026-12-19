// SPDX-License-Identifier: AGPL-3.0-only

import type { OpenPositionRow, PaperTradeRow, TradeRow } from './types';

/**
 * Script vipers' paper trades as Portfolio Overview chart markers.
 *
 * The chart's markers came from the trade ledger and open positions only, so
 * a script's paper trades (their own ledger, `/api/vipers/paper-trades`) never
 * showed, although the Simulated choice is shared with the Trade Log, which
 * does show them. Each paper row becomes a simulated event, flagged exactly
 * as a ghost row is (`ghost` / `ghost_mode` true): it follows the Simulated
 * choice, carries the amber simulated styling, and never enters the money
 * line. A closed row is an exit marker at its close, an open row an entry
 * marker at its open; a basket's legs are marked one by one, as they settle.
 * A row closed unscored (no P&L) has nothing to mark and is left out.
 */
export function paperToChartEvents(rows: PaperTradeRow[]): { trades: TradeRow[]; positions: OpenPositionRow[] } {
  const trades: TradeRow[] = [];
  const positions: OpenPositionRow[] = [];
  for (const r of rows) {
    const strategy = `Script:${r.script}`;
    if (r.closed_at != null) {
      if (r.pnl == null) continue;
      const fees = parseFloat(r.entry_fee || '0') + parseFloat(r.exit_fee ?? '0');
      trades.push({
        ts:           r.closed_at,
        strategy,
        market:       r.market,
        side:         r.side,
        entry_price:  r.entry_price,
        exit_price:   r.exit_price ?? '0',
        shares:       r.shares,
        pnl:          r.pnl,
        reason:       r.exit_reason ?? 'paper',
        venue:        r.venue ?? null,
        market_class: r.market_class ?? null,
        underlying:   r.underlying ?? null,
        fees:         Number.isFinite(fees) ? String(fees) : null,
        ghost:        true,
      });
    } else {
      positions.push({
        ts:            r.opened_at,
        strategy,
        token_id:      `paper-${r.id}`,
        market:        r.market,
        side:          r.side,
        entry_price:   r.entry_price,
        shares:        r.shares,
        ghost_mode:    true,
        chain_adopted: false,
        status:        'confirmed',
        venue:         r.venue ?? null,
        market_class:  r.market_class ?? null,
        underlying:    r.underlying ?? null,
      });
    }
  }
  return { trades, positions };
}

/** True when some script's window came back full and its oldest row is still
 *  inside the chart's window, so older paper trades in view may have no
 *  marker (the endpoint's limit is per script per database). A full window
 *  that reaches back past the chart's start lost nothing the chart shows. */
export function paperTruncated(rows: PaperTradeRow[], limit: number, hours: number): boolean {
  const start = Date.now() - hours * 3_600_000;
  const per = new Map<string, { n: number; oldest: number }>();
  for (const r of rows) {
    const t = Date.parse(r.opened_at);
    const p = per.get(r.script) ?? { n: 0, oldest: Infinity };
    per.set(r.script, { n: p.n + 1, oldest: Math.min(p.oldest, t) });
  }
  return [...per.values()].some(p => p.n >= limit && p.oldest > start);
}
