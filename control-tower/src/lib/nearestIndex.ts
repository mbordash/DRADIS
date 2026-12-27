// SPDX-License-Identifier: AGPL-3.0-only

/**
 * Index of the value nearest `t` in `times` (ascending), the earlier one on a
 * tie; -1 when empty. A binary search: the chart places every marker on every
 * redraw, and scanning all 1,440 points for each of 14,000 markers took about
 * four seconds.
 */
export function nearestIndex(times: number[], t: number): number {
  let lo = 0;
  let hi = times.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (times[mid] < t) lo = mid + 1; else hi = mid;
  }
  // `lo` is the first point at or after `t`.
  if (lo === times.length) return times.length - 1;
  return lo > 0 && t - times[lo - 1] <= times[lo] - t ? lo - 1 : lo;
}
