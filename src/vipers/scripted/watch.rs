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

//! [E130] `ctx.watch`: markets a script viper reads that no squadron flies.
//!
//! The one kind today is `strike_ladder`: the hourly "above $X" ladder for the
//! squadron's coin that closes at the top of the coming hour. A manifest asks
//! for it:
//!
//! ```json
//! "watch": [{ "name": "ladder", "kind": "strike_ladder", "near_money": 12 }]
//! ```
//!
//! and the script reads
//!
//! ```text
//! ctx.watch.ladder = #{ close_secs, listed,
//!     rungs: [ #{ strike, book_age_ms, yes: #{ bid, ask, bid_depth, ask_depth } }, .. ],
//!     fit: #{ center, sigma, n, max_resid_z } }
//! ctx.watch_status.ladder = "ready" | why it is ()
//! ```
//!
//! One process-wide hub owns the subscriptions: every squadron and every
//! script asking for the same coin, hour and width share one ladder, listed
//! once (one REST read per ladder per hour) and streamed on the venue's book
//! feed. The streamed strikes are the `near_money` closest to the oracle (to
//! the ladder's own at-the-money rung without one), re-centered on the same
//! listing when the price walks toward an edge. A ladder nobody has asked for
//! in two minutes, or whose hour has closed, is dropped and its feed canceled.
//!
//! The reading rule is the price feed's: values or `()`. The whole ladder is
//! `()` while it is being listed, when the venue lists none for the coin and
//! hour, or when listing failed (retried); `ctx.watch_status` says which. A
//! rung's `bid` or `ask` is `()` when nobody is quoting it, and `fit` is `()`
//! with fewer than two usable strikes.
//!
//! The fit is the one the cross-tenor research settled on (E130): each rung
//! quoted on both sides, spread at most 0.10, mid strictly between 0.03 and
//! 0.97, gives a point (K, z = Phi^-1(mid)); a least-squares line through them
//! gives the price the ladder centers on (z = 0) and its implied one-sigma
//! move (-1 / slope). `max_resid_z` is how far the line misses the ladder's
//! own mids. Strikes are the venue's (Kalshi's 73,799.99 for "above $73,800").

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Duration as ChronoDuration, DurationRound, Utc};
use rhai::{Array, Dynamic, Map};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::helpers::book_tape::Top;
use crate::venues::core::LadderListing;

/// A ladder nobody has read for this long is dropped and its feed canceled.
const IDLE_DROP: Duration = Duration::from_secs(120);
/// The janitor sweeps the hub this often, so a ladder nobody reads any more
/// (its viper switched off, its squadron stood down) is still dropped.
const SWEEP_EVERY: Duration = Duration::from_secs(30);
/// A listing that has not answered in this long has failed.
const LIST_TIMEOUT: Duration = Duration::from_secs(15);
/// After a failed listing, try again this much later.
const RETRY_AFTER_ERROR: Duration = Duration::from_secs(60);
/// After the venue listed no ladder for the coin and hour, try again this much
/// later; in the first minutes of the hour, when the hour's ladder may only
/// just be opening, much sooner.
const RETRY_AFTER_NONE: Duration = Duration::from_secs(300);
const RETRY_AFTER_NONE_EARLY: Duration = Duration::from_secs(10);
const EARLY_IN_HOUR_SECS: i64 = 180;
/// The streamed strikes are re-centered at most this often.
const RECENTER_EVERY: Duration = Duration::from_secs(30);
/// Fit filters (see the module doc).
const FIT_MAX_SPREAD: f64 = 0.10;
const FIT_MIN_MID: f64 = 0.03;
const FIT_MAX_MID: f64 = 0.97;

/// One ladder per coin and hour, whatever widths its readers ask for: it
/// streams the widest, and each reader sees its own width around the money.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Key {
    asset: String,
    close_ts: i64,
}

/// A rung's strike, its last book and when that arrived, and when the feed
/// now streaming it started (a book older than that is from an earlier
/// subscription and is not trusted).
type RungBook = (Decimal, Option<(DateTime<Utc>, Top)>);

/// The feeds behind a ladder. Kalshi streams a whole ladder on one connection,
/// so moving the window replaces it; Polymarket subscribes per token, so the
/// window moves by difference: rungs that stay keep their feed (a token
/// re-subscribed while still held gets no fresh book), leavers are canceled,
/// entrants are added.
enum Feeds {
    /// `started` per rung index: a rung in both the old and new window keeps
    /// its stamp (its book stays trusted across the reconnect), only entrants
    /// read `()` until their first snapshot.
    Whole { cancel: CancellationToken, started: HashMap<usize, DateTime<Utc>> },
    PerRung(HashMap<usize, (CancellationToken, DateTime<Utc>)>),
}

struct Ladder {
    /// Every rung the venue listed, by strike.
    all: Vec<LadderListing>,
    /// The streamed window, `all[lo..hi]`.
    lo: usize,
    hi: usize,
    feeds: Feeds,
    last_wanted: Instant,
    last_recenter: Instant,
}

impl Ladder {
    fn new(all: Vec<LadderListing>, width: usize, reference: Option<f64>) -> anyhow::Result<Self> {
        let (lo, hi) = window(all.len(), center_of(&all, reference), width);
        let feeds = if crate::venues::LADDER_FEED_PER_RUNG { Feeds::PerRung(HashMap::new()) } else {
            Feeds::Whole { cancel: CancellationToken::new(), started: HashMap::new() }
        };
        let now = Instant::now();
        let mut l = Ladder { all, lo: 0, hi: 0, feeds, last_wanted: now, last_recenter: now };
        l.stream(lo, hi, true)?;
        Ok(l)
    }

    /// Stream `all[lo..hi]`. `fresh` forces a whole-ladder feed to start even
    /// when the window is unchanged (the first call).
    fn stream(&mut self, lo: usize, hi: usize, fresh: bool) -> anyhow::Result<()> {
        if !fresh && (lo, hi) == (self.lo, self.hi) {
            return Ok(());
        }
        match &mut self.feeds {
            Feeds::Whole { cancel, started } => {
                let next = CancellationToken::new();
                crate::venues::spawn_ladder_feed(&self.all[lo..hi], next.clone())?;
                cancel.cancel();
                *cancel = next;
                let now = Utc::now();
                started.retain(|i, _| (lo..hi).contains(i));
                for i in lo..hi {
                    started.entry(i).or_insert(now);
                }
            }
            Feeds::PerRung(map) => {
                map.retain(|i, (c, _)| {
                    let keep = (lo..hi).contains(i);
                    if !keep { c.cancel(); }
                    keep
                });
                for i in lo..hi {
                    if let std::collections::hash_map::Entry::Vacant(slot) = map.entry(i) {
                        let c = CancellationToken::new();
                        crate::venues::spawn_ladder_feed(&self.all[i..i + 1], c.clone())?;
                        slot.insert((c, Utc::now()));
                    }
                }
            }
        }
        (self.lo, self.hi) = (lo, hi);
        Ok(())
    }

    fn started(&self, i: usize) -> Option<DateTime<Utc>> {
        match &self.feeds {
            Feeds::Whole { started, .. } => started.get(&i).copied(),
            Feeds::PerRung(map) => map.get(&i).map(|(_, t)| *t),
        }
    }

    fn cancel_all(&self) {
        match &self.feeds {
            Feeds::Whole { cancel, .. } => cancel.cancel(),
            Feeds::PerRung(map) => map.values().for_each(|(c, _)| c.cancel()),
        }
    }
}

enum Slot {
    Resolving,
    Ready(Ladder),
    Failed { reason: String, retry_at: Instant },
}

static HUB: OnceLock<Mutex<HashMap<Key, Slot>>> = OnceLock::new();

fn hub() -> std::sync::MutexGuard<'static, HashMap<Key, Slot>> {
    let m = HUB.get_or_init(|| Mutex::new(HashMap::new()));
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// The close of the ladder a script reads at `now`: the top of the coming hour.
pub fn next_hour_close(now: DateTime<Utc>) -> DateTime<Utc> {
    now.duration_trunc(ChronoDuration::hours(1)).unwrap_or(now) + ChronoDuration::hours(1)
}

/// The window of `n` strikes around `center` in `len` rungs.
fn window(len: usize, center: usize, n: usize) -> (usize, usize) {
    let n = n.min(len);
    let lo = center.saturating_sub(n / 2).min(len - n);
    (lo, lo + n)
}

/// The rung index nearest `reference`, or the ladder's own at-the-money rung
/// (its listed mids, then volume) without one.
fn center_of(all: &[LadderListing], reference: Option<f64>) -> usize {
    if let Some(r) = reference {
        if let Some((i, _)) = all.iter().enumerate()
            .filter_map(|(i, l)| l.strike.to_f64().map(|k| (i, (k - r).abs())))
            .min_by(|a, b| a.1.total_cmp(&b.1))
        {
            return i;
        }
    }
    let rungs: Vec<crate::helpers::strike_ladder::LadderRung> = all.iter().map(|l| crate::helpers::strike_ladder::LadderRung {
        strike: l.strike.to_f64().unwrap_or_default(), yes_mid: l.yes_mid, volume: l.volume,
    }).collect();
    crate::helpers::strike_ladder::pick_at_the_money(&rungs, None).map_or(all.len() / 2, |(i, _)| i)
}

/// Where the streamed window should move for `reference`, or `None` to stay:
/// it moves when the rung nearest the price is within a quarter of the width
/// (at least one rung) of an end that has listed strikes beyond it, and only
/// if the recentered window differs. Stable at every width: a window centered
/// on the price never asks to move again.
fn recentered(all: &[LadderListing], lo: usize, hi: usize, reference: f64) -> Option<(usize, usize)> {
    let n = hi - lo;
    let c = center_of(all, Some(reference));
    let margin = (n / 4).max(1);
    let near_low = c < lo + margin && lo > 0;
    let near_high = c + margin >= hi && hi < all.len();
    if !(near_low || near_high) {
        return None;
    }
    let next = window(all.len(), c, n);
    (next != (lo, hi)).then_some(next)
}

fn spawn_resolve(key: Key, width: usize, reference: Option<f64>) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        hub().insert(key, Slot::Failed { reason: "no runtime to list the ladder on".into(), retry_at: Instant::now() + RETRY_AFTER_ERROR });
        return;
    };
    rt.spawn(async move {
        let close = DateTime::<Utc>::from_timestamp(key.close_ts, 0).unwrap_or_else(Utc::now);
        let listed = match tokio::time::timeout(LIST_TIMEOUT, crate::venues::hourly_ladder(&key.asset, close)).await {
            Ok(r) => r,
            Err(_) => Err(anyhow::anyhow!("no answer in {} s", LIST_TIMEOUT.as_secs())),
        };
        let slot = match listed {
            Err(e) => {
                warn!("⚠️ Watch: listing the {} ladder closing {close} failed: {e}", key.asset.to_uppercase());
                Slot::Failed { reason: format!("listing the ladder failed: {e}"), retry_at: Instant::now() + RETRY_AFTER_ERROR }
            }
            Ok(mut all) if all.len() >= 2 => {
                all.sort_by_key(|a| a.strike);
                all.dedup_by(|a, b| a.strike == b.strike);
                match Ladder::new(all, width, reference) {
                    Ok(l) => {
                        info!("👁 Watch: {} ladder closing {close}: {} strikes listed, streaming {} ({}-{})",
                            key.asset.to_uppercase(), l.all.len(), l.hi - l.lo, l.all[l.lo].strike, l.all[l.hi - 1].strike);
                        Slot::Ready(l)
                    }
                    Err(e) => Slot::Failed { reason: format!("streaming the ladder failed: {e}"), retry_at: Instant::now() + RETRY_AFTER_ERROR },
                }
            }
            Ok(_) => {
                let into_hour = 3600 - (close - Utc::now()).num_seconds();
                let wait = if into_hour < EARLY_IN_HOUR_SECS { RETRY_AFTER_NONE_EARLY } else { RETRY_AFTER_NONE };
                Slot::Failed {
                    reason: format!("this venue lists no hourly above-ladder for {} closing {}", key.asset.to_uppercase(),
                        close.with_timezone(&chrono_tz::US::Eastern).format("%-I%P ET")),
                    retry_at: Instant::now() + wait,
                }
            }
        };
        let mut h = hub();
        // The slot may have been dropped meanwhile (idle, or the hour closed):
        // then this result is nobody's, and its feed is canceled.
        match h.get_mut(&key) {
            Some(s @ Slot::Resolving) => *s = slot,
            _ => if let Slot::Ready(l) = slot { l.cancel_all(); },
        }
    });
}

/// Drop ladders past their close or nobody reads, canceling their feeds.
fn sweep(h: &mut HashMap<Key, Slot>, now_ts: i64) {
    h.retain(|k, s| {
        let idle = matches!(s, Slot::Ready(l) if l.last_wanted.elapsed() > IDLE_DROP);
        let keep = k.close_ts > now_ts && !idle;
        if !keep {
            if let Slot::Ready(l) = s { l.cancel_all(); }
        }
        keep
    });
}

/// Start the janitor once: reads sweep too, but a ladder its last reader left
/// would otherwise stream until the process ended.
fn ensure_janitor() {
    static STARTED: OnceLock<()> = OnceLock::new();
    let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
    STARTED.get_or_init(|| {
        rt.spawn(async {
            let mut tick = tokio::time::interval(SWEEP_EVERY);
            loop {
                tick.tick().await;
                sweep(&mut hub(), Utc::now().timestamp());
            }
        });
    });
}

/// `ctx.watch.<name>` for a `strike_ladder` watch, or why it is `()`.
pub fn ladder_view(asset: &str, near_money: u32, reference: Option<f64>, now: DateTime<Utc>) -> Result<Dynamic, String> {
    ensure_janitor();
    let close = next_hour_close(now);
    let width = near_money as usize;
    let key = Key { asset: asset.to_string(), close_ts: close.timestamp() };
    let mut h = hub();
    sweep(&mut h, now.timestamp());
    match h.get_mut(&key) {
        None => {
            h.insert(key.clone(), Slot::Resolving);
            drop(h);
            spawn_resolve(key, width, reference);
            Err("listing the ladder".into())
        }
        Some(Slot::Resolving) => Err("listing the ladder".into()),
        Some(Slot::Failed { reason, retry_at }) => {
            let why = reason.clone();
            if Instant::now() >= *retry_at {
                h.insert(key.clone(), Slot::Resolving);
                drop(h);
                spawn_resolve(key, width, reference);
            }
            Err(why)
        }
        Some(Slot::Ready(l)) => {
            l.last_wanted = Instant::now();
            // Moving the window spawns feed tasks: only from the runtime.
            let can_move = tokio::runtime::Handle::try_current().is_ok();
            // A reader wider than the stream widens it, around the money.
            if can_move && width > l.hi - l.lo && l.hi - l.lo < l.all.len() {
                let c = center_of(&l.all, reference.or_else(|| l.all[(l.lo + l.hi) / 2].strike.to_f64()));
                let (lo, hi) = window(l.all.len(), c, width);
                if let Err(e) = l.stream(lo, hi, false) {
                    warn!("⚠️ Watch: widening the {} ladder failed: {e}", asset.to_uppercase());
                }
            }
            if let Some(r) = reference.filter(|_| can_move) {
                if l.last_recenter.elapsed() >= RECENTER_EVERY {
                    if let Some((lo, hi)) = recentered(&l.all, l.lo, l.hi, r) {
                        if let Err(e) = l.stream(lo, hi, false) {
                            warn!("⚠️ Watch: re-centering the {} ladder failed: {e}", asset.to_uppercase());
                        }
                        l.last_recenter = Instant::now();
                    }
                }
            }
            // This reader's width, around the money, inside the stream.
            // Without a price, the middle of the stream: another reader may
            // have centered it on one.
            let c = match reference {
                Some(_) => l.lo + center_of(&l.all[l.lo..l.hi], reference),
                None => (l.lo + l.hi) / 2,
            };
            let (a, b) = {
                let (x, y) = window(l.hi - l.lo, c - l.lo, width);
                (l.lo + x, l.lo + y)
            };
            let rungs: Vec<RungBook> = (a..b).map(|i| {
                let r = &l.all[i];
                let book = crate::helpers::book_clock::top(&r.book_key)
                    .filter(|(at, _)| l.started(i).is_some_and(|s| *at >= s));
                (r.strike, book)
            }).collect();
            let listed = l.all.len();
            drop(h);
            Ok(render(&rungs, listed, close, now))
        }
    }
}

/// [E130 baskets] A basket leg on the rung at `strike` of `asset`'s ladder for
/// the coming hour: the ladder a `strike_ladder` watch reads. Only a rung the
/// ladder streams has a book; a NO leg is priced off the YES book (the ladder
/// streams YES only): its ask is 1 - the YES bid, as deep as that bid.
pub fn rung_quote(asset: &str, strike: Decimal, side: super::runtime::Side, now: DateTime<Utc>)
    -> Result<super::basket::LegQuote, String>
{
    let close = next_hour_close(now);
    let key = Key { asset: asset.to_string(), close_ts: close.timestamp() };
    let h = hub();
    let Some(Slot::Ready(l)) = h.get(&key) else { return Err("the ladder is not ready".into()) };
    let want = strike.normalize();
    let Some(i) = l.all.iter().position(|r| r.strike.normalize() == want) else {
        return Err(format!("no rung at strike {want} on this hour's ladder"));
    };
    if i < l.lo || i >= l.hi {
        return Err(format!("strike {want} is outside the streamed strikes (no book)"));
    }
    let r = &l.all[i];
    let Some((at, top)) = crate::helpers::book_clock::top(&r.book_key)
        .filter(|(at, _)| l.started(i).is_some_and(|s| *at >= s)) else {
        return Err(format!("strike {want} has no book yet"));
    };
    let (bid, ask) = quotes(&top);
    let (token, other_token, px, depth) = match side {
        super::runtime::Side::Yes => (r.yes_token.clone(), r.no_token.clone(), ask, top.ask_sz),
        super::runtime::Side::No => (r.no_token.clone(), r.yes_token.clone(), bid.map(|b| Decimal::ONE - b), top.bid_sz),
    };
    let Some(px) = px.filter(|p| *p > Decimal::ZERO && *p < Decimal::ONE) else {
        return Err(format!("no {} ask at strike {want}", side.as_str().to_uppercase()));
    };
    Ok(super::basket::LegQuote {
        asset: asset.to_string(),
        market_name: r.market_name.clone(),
        condition_id: r.condition_id.clone(),
        token,
        other_token,
        fee_bps: 0,
        is_neg_risk: r.is_neg_risk,
        market_key: r.yes_token.as_str().to_string(),
        close: Some(close),
        ask: px,
        ask_depth: depth,
        book_age_ms: Some((now - at).num_milliseconds().max(0)),
    })
}

/// Test support: a ready ladder for `asset` closing at the coming hour, with
/// no feed behind it (the test notes the books in `book_clock` itself).
#[cfg(test)]
pub(crate) fn insert_ready_for_test(asset: &str, close: DateTime<Utc>, all: Vec<LadderListing>) {
    let key = Key { asset: asset.to_string(), close_ts: close.timestamp() };
    let now = Instant::now();
    let hi = all.len();
    let early = Utc::now() - ChronoDuration::hours(1);
    let feeds = Feeds::Whole { cancel: CancellationToken::new(), started: (0..hi).map(|i| (i, early)).collect() };
    hub().insert(key, Slot::Ready(Ladder { all, lo: 0, hi, feeds, last_wanted: now, last_recenter: now }));
}

fn d(x: Decimal) -> Dynamic { Dynamic::from_decimal(x) }
fn df(x: f64, dp: u32) -> Dynamic {
    Decimal::from_f64(x).map(|v| d(v.round_dp(dp))).unwrap_or(Dynamic::UNIT)
}

/// The quoted bid and ask of a top, `None` for a side nobody quotes.
fn quotes(t: &Top) -> (Option<Decimal>, Option<Decimal>) {
    let bid = (t.bid > Decimal::ZERO || t.bid_sz > Decimal::ZERO).then_some(t.bid);
    let ask = (t.ask < Decimal::ONE || t.ask_sz > Decimal::ZERO).then_some(t.ask);
    (bid, ask)
}

fn render(rungs: &[RungBook], listed: usize, close: DateTime<Utc>, now: DateTime<Utc>) -> Dynamic {
    let mut arr = Array::new();
    let mut points = Vec::new();
    for (strike, book) in rungs {
        let mut r = Map::new();
        r.insert("strike".into(), d(*strike));
        match book {
            Some((at, top)) => {
                let (bid, ask) = quotes(top);
                let mut y = Map::new();
                y.insert("bid".into(), bid.map(d).unwrap_or(Dynamic::UNIT));
                y.insert("ask".into(), ask.map(d).unwrap_or(Dynamic::UNIT));
                y.insert("bid_depth".into(), d(top.bid_sz));
                y.insert("ask_depth".into(), d(top.ask_sz));
                r.insert("yes".into(), Dynamic::from_map(y));
                r.insert("book_age_ms".into(), Dynamic::from_int((now - *at).num_milliseconds().max(0)));
                if let (Some(b), Some(a), Some(k)) = (bid, ask, strike.to_f64()) {
                    if let (Some(b), Some(a)) = (b.to_f64(), a.to_f64()) {
                        points.push((k, b, a));
                    }
                }
            }
            None => {
                r.insert("yes".into(), Dynamic::UNIT);
                r.insert("book_age_ms".into(), Dynamic::UNIT);
            }
        }
        arr.push(Dynamic::from_map(r));
    }
    let mut m = Map::new();
    m.insert("close_secs".into(), Dynamic::from_int((close - now).num_seconds()));
    // The hour this ladder belongs to: at the top of the hour `ctx.watch`
    // moves to the next one, and a script holding a position can tell.
    m.insert("close_ts".into(), Dynamic::from_int(close.timestamp()));
    m.insert("listed".into(), Dynamic::from_int(listed as i64));
    m.insert("rungs".into(), Dynamic::from_array(arr));
    m.insert("fit".into(), match probit_fit(&points) {
        Some(f) => {
            let mut x = Map::new();
            x.insert("center".into(), df(f.center, 2));
            x.insert("sigma".into(), df(f.sigma, 2));
            x.insert("n".into(), Dynamic::from_int(f.n as i64));
            x.insert("max_resid_z".into(), df(f.max_resid_z, 4));
            Dynamic::from_map(x)
        }
        None => Dynamic::UNIT,
    });
    Dynamic::from_map(m)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fit {
    pub center: f64,
    pub sigma: f64,
    pub n: usize,
    pub max_resid_z: f64,
}

/// Acklam's rational approximation to the inverse normal CDF (about 1e-9).
/// The coefficients are his published ones, kept verbatim.
#[allow(clippy::excessive_precision)]
pub fn inv_norm(p: f64) -> f64 {
    const A: [f64; 6] = [-39.69683028665376, 220.9460984245205, -275.9285104469687, 138.3577518672690, -30.66479806614716, 2.506628277459239];
    const B: [f64; 5] = [-54.47609879822406, 161.5858368580409, -155.6989798598866, 66.80131188771972, -13.28068155288572];
    const C: [f64; 6] = [-0.007784894002430293, -0.3223964580411365, -2.400758277161838, -2.549732539343734, 4.374664141464968, 2.938163982698783];
    const D: [f64; 4] = [0.007784695709041462, 0.3224671290700398, 2.445134137142996, 3.754408661907416];
    const PLOW: f64 = 0.02425;
    let tail = |q: f64| (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
        / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0);
    if p < PLOW {
        tail((-2.0 * p.ln()).sqrt())
    } else if p > 1.0 - PLOW {
        -tail((-2.0 * (1.0 - p).ln()).sqrt())
    } else {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    }
}

/// The probit fit over (strike, bid, ask) points, or `None` with fewer than
/// two usable points or a ladder that does not fall with the strike.
pub fn probit_fit(points: &[(f64, f64, f64)]) -> Option<Fit> {
    let pts: Vec<(f64, f64)> = points.iter().filter_map(|&(k, b, a)| {
        if !(b > 0.0 && a < 1.0 && b < a && a - b <= FIT_MAX_SPREAD + 1e-12) {
            return None;
        }
        let mid = (b + a) / 2.0;
        (mid > FIT_MIN_MID && mid < FIT_MAX_MID).then(|| (k, inv_norm(mid)))
    }).collect();
    let n = pts.len();
    if n < 2 {
        return None;
    }
    let mk = pts.iter().map(|p| p.0).sum::<f64>() / n as f64;
    let mz = pts.iter().map(|p| p.1).sum::<f64>() / n as f64;
    let (sxx, sxz) = pts.iter().fold((0.0, 0.0), |(xx, xz), &(k, z)| (xx + (k - mk) * (k - mk), xz + (k - mk) * (z - mz)));
    if sxx <= 0.0 || sxz >= 0.0 {
        return None;
    }
    let b = sxz / sxx;
    let max_resid_z = pts.iter().map(|&(k, z)| (z - (mz + b * (k - mk))).abs()).fold(0.0, f64::max);
    Some(Fit { center: mk - mz / b, sigma: -1.0 / b, n, max_resid_z })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::MarketId;
    use rust_decimal_macros::dec;

    fn norm_cdf(x: f64) -> f64 {
        // Abramowitz-Stegun 7.1.26, plenty for building a test ladder.
        let t = 1.0 / (1.0 + 0.3275911 * x.abs() / std::f64::consts::SQRT_2);
        let y = 1.0 - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t
            * (-(x * x) / 2.0).exp();
        if x >= 0.0 { (1.0 + y) / 2.0 } else { (1.0 - y) / 2.0 }
    }

    #[test]
    fn the_fit_recovers_a_normal_ladders_center_and_sigma() {
        let (center, sigma) = (87_000.0, 300.0);
        let pts: Vec<(f64, f64, f64)> = (0..13).map(|i| {
            let k = 86_400.0 + 100.0 * i as f64;
            let p = 1.0 - norm_cdf((k - center) / sigma); // P(settle > K)
            (k, p - 0.01, p + 0.01)
        }).collect();
        let f = probit_fit(&pts).expect("fit");
        assert!((f.center - center).abs() < 5.0, "{f:?}");
        assert!((f.sigma - sigma).abs() < 5.0, "{f:?}");
        assert!(f.max_resid_z < 0.01, "{f:?}");
    }

    #[test]
    fn the_fit_drops_wide_extreme_and_one_sided_quotes() {
        let pts = [
            (100.0, 0.70, 0.72),  // used
            (200.0, 0.28, 0.30),  // used
            (300.0, 0.01, 0.03),  // mid 0.02: out
            (400.0, 0.40, 0.55),  // spread 0.15: out
            (500.0, 0.00, 0.20),  // no bid: out
        ];
        assert_eq!(probit_fit(&pts).unwrap().n, 2);
        assert!(probit_fit(&pts[..1]).is_none(), "one point is no line");
        assert!(probit_fit(&[(100.0, 0.28, 0.30), (200.0, 0.70, 0.72)]).is_none(), "a rising ladder is not a fit");
    }

    #[test]
    fn inv_norm_matches_known_quantiles() {
        assert!(inv_norm(0.5).abs() < 1e-9);
        assert!((inv_norm(0.975) - 1.959964).abs() < 1e-5);
        assert!((inv_norm(0.01) + 2.326348).abs() < 1e-5);
    }

    fn listing(k: i64) -> LadderListing {
        LadderListing {
            strike: Decimal::from(k), yes_token: MarketId::new(format!("w{k}")), no_token: MarketId::new(format!("w{k}n")),
            book_key: format!("watch-test-{k}"), yes_mid: None, volume: 0.0,
            condition_id: format!("c{k}"), market_name: format!("above {k}"), is_neg_risk: false,
        }
    }

    #[test]
    fn the_window_centers_near_the_price_and_recenters_near_an_edge() {
        let all: Vec<LadderListing> = (0..40).map(|i| listing(86_000 + 100 * i)).collect();
        let c = center_of(&all, Some(87_010.0));
        assert_eq!(all[c].strike, dec!(87000));
        let (lo, hi) = window(all.len(), c, 12);
        assert_eq!((lo, hi), (4, 16));
        assert_eq!(recentered(&all, lo, hi, 87_000.0), None, "centered: stays");
        assert_eq!(recentered(&all, lo, hi, 86_620.0), Some((0, 12)), "within a quarter of the low end");
        assert_eq!(recentered(&all, lo, hi, 87_420.0), Some((8, 20)), "within a quarter of the high end");
        assert_eq!(window(5, 0, 12), (0, 5), "a short listing streams whole");
        assert_eq!(window(40, 39, 12), (28, 40));
        assert_eq!(recentered(&all, 28, 40, 90_000.0), None, "nothing listed beyond the top end");
    }

    /// [E130 review B1] At every width a window centered on the price stays
    /// put, so a narrow watch does not reconnect its feed every 30 s, and a
    /// price walking off the end is still followed.
    #[test]
    fn narrow_windows_follow_the_price_without_churning() {
        let all: Vec<LadderListing> = (0..40).map(|i| listing(86_000 + 100 * i)).collect();
        for n in 2..=6 {
            for price in [86_950.0, 87_000.0, 87_049.0] {
                let (lo, hi) = window(all.len(), center_of(&all, Some(price)), n);
                assert_eq!(recentered(&all, lo, hi, price), None, "n={n} price={price}: centered window moved");
            }
            let (mut lo, mut hi) = window(all.len(), center_of(&all, Some(87_000.0)), n);
            for step in 1..=10 {
                let price = 87_000.0 + 100.0 * step as f64;
                if let Some(next) = recentered(&all, lo, hi, price) { (lo, hi) = next; }
                let c = center_of(&all, Some(price));
                assert!((lo..hi).contains(&c), "n={n}: the money ({c}) left the window {lo}..{hi}");
                assert_eq!(recentered(&all, lo, hi, price), None, "n={n}: moved twice for one price");
            }
        }
    }

    #[test]
    fn the_coming_hour_is_the_ladder_read() {
        let t = DateTime::parse_from_rfc3339("2026-12-18T02:59:59Z").unwrap().with_timezone(&Utc);
        assert_eq!(next_hour_close(t).to_rfc3339(), "2026-12-18T03:00:00+00:00");
        let t = DateTime::parse_from_rfc3339("2026-12-18T03:00:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(next_hour_close(t).to_rfc3339(), "2026-12-18T04:00:00+00:00");
    }

    #[test]
    fn rungs_render_with_unit_for_missing_books_and_unquoted_sides() {
        let now = Utc::now();
        let at = now - ChronoDuration::milliseconds(40);
        let rungs = vec![
            (dec!(87000), Some((at, Top { bid: dec!(0.55), bid_sz: dec!(10), ask: dec!(0.57), ask_sz: dec!(12) }))),
            (dec!(87100), Some((at, Top { bid: dec!(0.45), bid_sz: dec!(10), ask: dec!(1), ask_sz: dec!(0) }))),
            (dec!(87200), None),
            (dec!(87300), Some((at, Top { bid: dec!(0.25), bid_sz: dec!(10), ask: dec!(0.27), ask_sz: dec!(5) }))),
        ];
        let v = render(&rungs, 40, now + ChronoDuration::seconds(600), now).cast::<Map>();
        assert_eq!(v["listed"].as_int().unwrap(), 40);
        let arr = v["rungs"].clone().into_array().unwrap();
        let r1 = arr[1].clone().cast::<Map>()["yes"].clone().cast::<Map>();
        assert!(r1["ask"].is_unit(), "nobody selling: ()");
        assert!(arr[2].clone().cast::<Map>()["yes"].is_unit(), "no book yet: ()");
        assert_eq!(arr[0].clone().cast::<Map>()["book_age_ms"].as_int().unwrap(), 40);
        let fit = v["fit"].clone().cast::<Map>();
        assert_eq!(fit["n"].as_int().unwrap(), 2, "two rungs are quoted on both sides");
    }
}
