/**
 * [E115] One remembered choice for every simulated row the Control Tower shows.
 *
 * The engine keeps two kinds of simulated result: ghost rows in the trade
 * ledger (instance ghost mode, the GBoost and Anchor shadow lanes) and script
 * vipers' paper trades in their own ledger. To an operator they are one thing,
 * "not money", so the Trade Log and the Portfolio Overview chart show or hide
 * them together under one choice, kept in this browser.
 *
 * Each surface has its own default until the operator chooses: the Trade Log
 * shows simulated rows, so a new viper's first paper trade appears where
 * trades are looked for; the chart hides their markers, so the money line is
 * read alone. One press on either surface decides for both.
 */
import { useCallback, useEffect, useState } from 'react';

export const SIMULATED_STORE_KEY = 'dradis.showSimulated';
const SIMULATED_EVENT = 'dradis:showSimulated';

/** The choice made on this page when storage would not take it (private
 *  window, blocked site data), so a press still holds until the page is left. */
let thisPage: boolean | null = null;

/** The remembered choice, or null when the operator has not made one. */
export function readShowSimulated(): boolean | null {
  try {
    const v = localStorage.getItem(SIMULATED_STORE_KEY);
    return v === 'show' ? true : v === 'hide' ? false : thisPage;
  } catch {
    return thisPage;
  }
}

export function writeShowSimulated(show: boolean): void {
  thisPage = show;
  try { localStorage.setItem(SIMULATED_STORE_KEY, show ? 'show' : 'hide'); } catch { /* storage unavailable: `thisPage` keeps the choice */ }
  try { window.dispatchEvent(new Event(SIMULATED_EVENT)); } catch { /* no window: nothing to tell */ }
}

/**
 * The choice as state: `fallback` until the operator has chosen, then the
 * remembered value, kept in step across every mounted surface and across tabs.
 */
export function useShowSimulated(fallback: boolean): [boolean, (show: boolean) => void] {
  const [show, setShow] = useState<boolean>(fallback);
  useEffect(() => {
    const sync = () => setShow(readShowSimulated() ?? fallback);
    sync();
    window.addEventListener(SIMULATED_EVENT, sync);
    window.addEventListener('storage', sync);
    return () => {
      window.removeEventListener(SIMULATED_EVENT, sync);
      window.removeEventListener('storage', sync);
    };
  }, [fallback]);
  const set = useCallback((v: boolean) => { setShow(v); writeShowSimulated(v); }, []);
  return [show, set];
}
