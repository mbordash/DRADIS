// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS — autonomous trading engine for crypto prediction markets.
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

//! [E130] When each market's book last changed, stamped at the feed handler.
//!
//! A viper's own snapshot carries the loop's clock on Kalshi and Polymarket
//! US (the 50 ms tick), which is right for the gates that read it and too
//! coarse for a script comparing two markets' books. The feed handlers note
//! every applied update here, keyed the way they know the market (the Kalshi
//! ticker, the Polymarket US slug, the Polymarket International token id), and
//! `ctx.peers` reads `book_age_ms` from it. The YES side's top of book is
//! kept beside the time, which is how a watched market's book (`ctx.watch`)
//! is read without a squadron of its own.
//!
//! A market whose book has not changed is still current on a push feed: the
//! age says how long since the last change, not that the feed is down.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use chrono::{DateTime, Utc};

use crate::helpers::book_tape::Top;

/// Entries older than this are dropped when the table is swept, so markets
/// that rotated away do not accumulate.
const KEEP_SECS: i64 = 6 * 3600;
/// How many notes between sweeps.
const SWEEP_EVERY: u32 = 50_000;

#[derive(Default)]
struct Clock {
    at: HashMap<String, (DateTime<Utc>, Top)>,
    since_sweep: u32,
}

static CLOCK: OnceLock<Mutex<Clock>> = OnceLock::new();

fn clock() -> std::sync::MutexGuard<'static, Clock> {
    let m = CLOCK.get_or_init(|| Mutex::new(Clock::default()));
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// The book key for a token: the part before a `#leg` suffix (Kalshi
/// `TICKER#yes`, Polymarket US `slug#long`), or the token itself (an
/// International token id, one book per token).
pub fn key_for_token(token: &str) -> &str {
    token.rsplit_once('#').map_or(token, |(base, _)| base)
}

/// The feed applied an update to `market`'s book at `received`, leaving the
/// YES side's (or the token's own) top at `top`.
pub fn note(market: &str, received: DateTime<Utc>, top: Top) {
    let mut c = clock();
    match c.at.get_mut(market) {
        Some(e) => { if received >= e.0 { *e = (received, top); } }
        None => { c.at.insert(market.to_string(), (received, top)); }
    }
    c.since_sweep += 1;
    if c.since_sweep >= SWEEP_EVERY {
        c.since_sweep = 0;
        let cutoff = received - chrono::Duration::seconds(KEEP_SECS);
        c.at.retain(|_, e| e.0 >= cutoff);
    }
}

/// When `market`'s book last changed, if a feed has said.
pub fn last(market: &str) -> Option<DateTime<Utc>> {
    clock().at.get(market).map(|e| e.0)
}

/// `market`'s last top of book and when it arrived.
pub fn top(market: &str) -> Option<(DateTime<Utc>, Top)> {
    clock().at.get(market).copied()
}

/// The later of the two tokens' last changes (International keeps one book
/// per outcome token; Kalshi and Polymarket US resolve both to one key).
pub fn last_for_tokens(yes: &str, no: &str) -> Option<DateTime<Utc>> {
    let a = last(key_for_token(yes));
    let b = if key_for_token(no) == key_for_token(yes) { None } else { last(key_for_token(no)) };
    a.max(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leg_suffixes_resolve_to_the_book_key() {
        assert_eq!(key_for_token("KXBTC15M-26DEC171900-00#yes"), "KXBTC15M-26DEC171900-00");
        assert_eq!(key_for_token("btc-up-dec17#short"), "btc-up-dec17");
        assert_eq!(key_for_token("123456789"), "123456789");
    }

    #[test]
    fn the_latest_change_wins_and_both_tokens_are_read() {
        let t0 = DateTime::parse_from_rfc3339("2026-12-18T01:00:00Z").unwrap().with_timezone(&Utc);
        let t1 = t0 + chrono::Duration::milliseconds(250);
        let top = Top::from_touches(None, None);
        note("clock-test-a", t1, top);
        note("clock-test-a", t0, top); // an older stamp never moves it back
        assert_eq!(last("clock-test-a"), Some(t1));
        note("clock-test-yes-token", t0, top);
        note("clock-test-no-token", t1, top);
        assert_eq!(last_for_tokens("clock-test-yes-token", "clock-test-no-token"), Some(t1));
        assert_eq!(last_for_tokens("clock-test-a#yes", "clock-test-a#no"), Some(t1));
        assert_eq!(last("clock-test-missing"), None);
    }
}
