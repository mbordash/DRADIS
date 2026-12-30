// SPDX-License-Identifier: AGPL-3.0-only

const YES = new Set(['YES', 'UP', 'BUY', 'LONG']);
const NO = new Set(['NO', 'DOWN', 'SELL', 'SHORT']);

/** Green for yes, red for no, neither for a side with a name of its own (a team, Over). */
export function sideColor(side: string): string {
  const s = side.toUpperCase();
  return YES.has(s) ? 'text-green-400' : NO.has(s) ? 'text-red-400' : 'text-cyan-300';
}
