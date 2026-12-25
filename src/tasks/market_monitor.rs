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

/// Background task: market switch monitor.
///
/// Polls the Gamma API every 90 seconds and broadcasts a new market tuple
/// via the watch channel whenever the active hourly or maker market changes.
/// `main.rs` breaks its inner trading loop when it sees the channel updated.
use std::sync::Arc;

use alloy::primitives::U256;
use chrono::Utc;
use rust_decimal::Decimal;
use tokio::sync::watch;
use tracing::info;

use crate::config;
use crate::helpers::market::{get_market_pair, MarketCandidate};
use crate::helpers::time::{fetch_historical_strike_price, fetch_strike_price_from_close_time, window_reference_time};
use crate::venues::core::MarketId;
use crate::venues::intl::market_id_from_u256;

/// Hard cap on how long a single `get_market_pair` scan may run.
///
/// `fetch_simplified_crypto_candidates` pages through GAMMA_API_MARKET_SCAN_PAGES (currently 30,
/// capped at the 21 pages Gamma serves) sequentially, each with a 20-second reqwest timeout.
/// In the worst case (every page stalls until timeout) the scan takes over 400 s.  Without an
/// outer cap the market_monitor task can go silent for minutes, missing market switches.
///
/// 90 s = 1 full 90-second monitor interval.  If the scan hasn't finished in 90 s
/// something is badly wrong with the Gamma API; log a warning and retry next tick.
const MARKET_SCAN_TIMEOUT_SECS: u64 = 90;

/// The shared market state tuple broadcast on the watch channel.
pub type MarketState = (
    MarketId,                    // yes_token (venue-neutral)
    MarketId,                    // no_token  (venue-neutral)
    String,                      // market_name
    Option<chrono::DateTime<Utc>>, // market_close_time
    Option<Decimal>,             // strike_price
    String,                      // description
    Option<MarketCandidate>,     // maker_market_candidate
    String,                      // condition_id (NEW)
);

/// Why the maker venue the monitor publishes differs from what the scan found.
#[derive(Debug, PartialEq, Eq)]
enum MakerCarry {
    /// Publish what the scan found, including None when nothing is held either.
    Scan,
    /// The scan found no venue but the held one is still open: keep it.
    Kept,
    /// The scan found no venue and the held one has closed: release it.
    Released,
}

/// The maker venue to publish, given what the scan found and what is held.
///
/// A scan that misses the venue is not evidence that the venue is gone. From
/// noon to midnight ET the direct daily lookup finds nothing (E71), so the
/// venue comes from the paged Gamma volume scan, and a page that fails drops
/// every market on it. Production, 2026-10-13: the 4PM to 8PM window market
/// ($6.4k of 24h volume against a $1.4k scan floor) vanished and returned
/// three times in an hour, and each change restarted the squadron's patrol
/// (B60). A held venue is kept while its close time is known and in the
/// future; a closed one is released, and so is one with no close time, because
/// an unknown close time cannot prove the market is still open. A scan that
/// found a venue always wins, so a real replacement is never held back.
fn carry_held_maker(
    scanned: Option<MarketCandidate>,
    held: Option<&MarketCandidate>,
    now: chrono::DateTime<Utc>,
) -> (Option<MarketCandidate>, MakerCarry) {
    match (scanned, held) {
        (Some(c), _) => (Some(c), MakerCarry::Scan),
        (None, None) => (None, MakerCarry::Scan),
        (None, Some(h)) if h.close_time.is_some_and(|ct| ct > now) => (Some(h.clone()), MakerCarry::Kept),
        (None, Some(_)) => (None, MakerCarry::Released),
    }
}

/// Whether the maker venue the monitor would publish differs from the held one,
/// by market identity (the YES token; the patrol restarts on the same key via
/// `condition_id`, which moves with it). [B121] The no-hourly arm publishes only
/// when this is true or the hourly is being released, so a dry spell with the
/// daily kept, or with nothing held and nothing found, publishes nothing and
/// the patrol is not restarted every 90 s (the churn B60 removed).
fn maker_venue_changed(held: Option<&MarketCandidate>, next: Option<&MarketCandidate>) -> bool {
    held.map(|m| &m.yes_token) != next.map(|m| &m.yes_token)
}

/// Epoch seconds of the last "keeping the held maker venue" line, so a long
/// run of missed scans says so once every ten minutes rather than every 90 s.
static LAST_MAKER_KEPT_LOG: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn log_maker_carry(carry: &MakerCarry, held: Option<&MarketCandidate>, now: chrono::DateTime<Utc>) {
    use std::sync::atomic::Ordering;
    match (carry, held) {
        (MakerCarry::Kept, Some(h)) => {
            let now_secs = now.timestamp() as u64;
            let last = LAST_MAKER_KEPT_LOG.load(Ordering::Relaxed);
            if now_secs.saturating_sub(last) >= 600 {
                LAST_MAKER_KEPT_LOG.store(now_secs, Ordering::Relaxed);
                info!("🏦 Maker venue missing from this scan — keeping \"{}\" until it closes or a scan finds a venue", h.name);
            }
        }
        (MakerCarry::Released, Some(h)) => {
            info!("🏦 Maker venue released: \"{}\" has closed and no replacement was found", h.name);
        }
        _ => {}
    }
}

/// Whether the held hourly market is owed a strike it did not have at rotation.
///
/// An "Up or Down" market's strike is the open of the Binance candle that
/// starts its window, and the squadron rotates onto the next hour's market
/// before that window opens — so the strike legitimately does not exist at
/// rotation time. It exists from the window open onward, and it has to be
/// fetched then: the monitor is the only task that resolves strikes, and its
/// switch path runs once. Due while the market is live, its strike is still
/// unknown, and its window has opened. Never due for a closed market.
fn strike_refresh_due(
    strike: Option<Decimal>,
    close_time: Option<chrono::DateTime<Utc>>,
    name: &str,
    now: chrono::DateTime<Utc>,
) -> bool {
    strike.is_none()
        && close_time.is_some_and(|ct| ct > now && window_reference_time(name, ct, now).is_some())
}

/// Whether a held market should be released when no replacement candidate exists.
///
/// Only *proven* expiry releases. A missing close time means unknown, not dead:
/// releasing on unknown would drop live markets whose close time simply never got
/// populated, which is a worse failure than holding one a little too long.
fn should_release_held_market(
    holding_a_market: bool,
    close_time: Option<chrono::DateTime<Utc>>,
    now: chrono::DateTime<Utc>,
) -> bool {
    holding_a_market && close_time.is_some_and(|ct| (ct - now).num_seconds() <= 0)
}

/// Resolve the maker/daily candidate's strike price before broadcasting it.
///
/// The CAG only resolves the maker strike ONCE at startup; every market-switch
/// broadcast used to send the maker candidate with `strike_price: None`, which
/// silently disabled strike-dependent vipers (FairValue, Basis) on the daily
/// venue after the first hourly rotation. Reuse the previous candidate's strike
/// when the maker market itself hasn't changed (avoids redundant API calls).
async fn resolve_maker_strike(
    http: &reqwest::Client,
    crypto_filter: &str,
    prev: Option<&MarketCandidate>,
    mk: &mut MarketCandidate,
) {
    if mk.strike_price.is_some() {
        return;
    }
    if let Some(s) = prev
        .filter(|p| p.yes_token == mk.yes_token)
        .and_then(|p| p.strike_price)
    {
        mk.strike_price = Some(s);
        return;
    }
    let mut strike = crate::helpers::market::extract_strike_price(&mk.name);
    if strike.is_none() {
        strike = fetch_historical_strike_price(http, crypto_filter, &mk.description).await;
    }
    if strike.is_none() {
        strike = fetch_historical_strike_price(http, crypto_filter, &mk.name).await;
    }
    // [B171] A daily market's text names no time since 2026-11-17; its window
    // length is the handle.
    if strike.is_none() {
        strike = fetch_strike_price_from_close_time(http, crypto_filter, mk.close_time, &mk.name).await;
    }
    mk.strike_price = strike;
    match strike {
        Some(s) => info!("✅ Maker market strike price resolved (monitor): ${}", s),
        None => tracing::warn!("⚠️ Maker market strike price unresolved for \"{}\"", mk.name),
    }
}

/// How often a strike that is owed is chased, independently of the discovery
/// scan's own cadence.
///
/// The strike used to be fetched only inside the 90 s scan, which meant a market
/// could sit through most of a minute and a half of its own window with no
/// reference price. That window is not idle time: Momentum refuses to enter
/// without a strike (`window_entry_block`) and FairValue idles, so every second
/// of it is trading time the operator paid for and did not get. Worse, the phase
/// was an accident of when the process last started, so the blackout was
/// somewhere in [0, 90) seconds with no way to predict it.
const STRIKE_POLL_SECS: u64 = 3;

/// [B176] How long until the held market's strike is due: zero once it is owed,
/// the time to the window's open before that, `None` when none will be (it is
/// known, or the market has closed or names no close). The open has to wake the
/// monitor: a market is usually held before its window opens, and a check made
/// then used to sleep through the open to the next 90 s scan.
fn strike_due_in(
    strike: Option<Decimal>,
    close_time: Option<chrono::DateTime<Utc>>,
    name: &str,
    now: chrono::DateTime<Utc>,
) -> Option<std::time::Duration> {
    if strike_refresh_due(strike, close_time, name, now) {
        return Some(std::time::Duration::ZERO);
    }
    let close = close_time.filter(|ct| strike.is_none() && *ct > now)?;
    // Read as of the close, by which time the window has always opened.
    (window_reference_time(name, close, close)? - now).to_std().ok()
}

/// How long to wait before asking: until the open, and never less than one poll
/// interval, so an owed strike or a wake just short of the open cannot spin.
fn strike_wait(due_in: std::time::Duration) -> std::time::Duration {
    due_in.max(std::time::Duration::from_secs(STRIKE_POLL_SECS))
}

/// What ended a wait between scans.
#[derive(Debug, PartialEq, Eq)]
enum Wake {
    Scan,
    Strike,
}

/// Wait for the next scan tick or, if it comes first, for `strike_in`.
async fn wait_for_scan_or_strike(
    interval: &mut tokio::time::Interval,
    strike_in: Option<std::time::Duration>,
) -> Wake {
    let Some(d) = strike_in else {
        interval.tick().await;
        return Wake::Scan;
    };
    tokio::select! {
        _ = interval.tick() => Wake::Scan,
        _ = tokio::time::sleep(d) => Wake::Strike,
    }
}

/// Fetch and broadcast the held market's strike if it is owed one.
///
/// Re-broadcasts the SAME market with its strike filled in: the patrol treats an
/// unchanged condition id as a no-op rather than a rotation, and reads the strike
/// live from this channel every tick.
async fn resolve_owed_strike(
    http: &reqwest::Client,
    crypto_filter: &str,
    market_tx: &watch::Sender<MarketState>,
) {
    let (cur_strike, cur_close, cur_name) = {
        let ms = market_tx.borrow();
        (ms.4, ms.3, ms.2.clone())
    };
    if !strike_refresh_due(cur_strike, cur_close, &cur_name, Utc::now()) {
        return;
    }
    match fetch_strike_price_from_close_time(http, crypto_filter, cur_close, &cur_name).await {
        Some(strike) => {
            info!("✅ Hourly strike resolved at window open: ${} for \"{}\"", strike, cur_name);
            let (y, n, nm, ct, _, ds, mk, cid) = market_tx.borrow().clone();
            let _ = market_tx.send((y, n, nm, ct, Some(strike), ds, mk, cid));
        }
        None => {
            // The venue publishes it some seconds after the open; only a late one
            // is worth a warning.
            let now = Utc::now();
            let late = cur_close
                .and_then(|ct| window_reference_time(&cur_name, ct, now))
                .is_some_and(|open| (now - open).num_seconds() >= crate::helpers::time::CHAINLINK_STRIKE_GRACE_SECS);
            if late {
                tracing::warn!(
                    "⚠️ Hourly strike still unresolved for \"{}\" after its window opened — retrying shortly",
                    cur_name,
                );
            } else {
                tracing::debug!("Hourly strike not published yet for \"{}\"; asking again shortly", cur_name);
            }
        }
    }
}

/// Wait for the next discovery scan, chasing an owed strike every few seconds in
/// the meantime.
///
/// The discovery scan keeps its own 90 s cadence — it is a multi-request Gamma
/// sweep and must not be run every three seconds. Only the single strike lookup
/// is fast-pathed, and only while one is actually owed, so a market that already
/// has its strike costs nothing extra.
async fn wait_for_scan_chasing_strike(
    interval: &mut tokio::time::Interval,
    http: &reqwest::Client,
    crypto_filter: &str,
    market_tx: &watch::Sender<MarketState>,
) {
    loop {
        let due_in = {
            let ms = market_tx.borrow();
            strike_due_in(ms.4, ms.3, &ms.2, Utc::now())
        };
        match wait_for_scan_or_strike(interval, due_in.map(strike_wait)).await {
            Wake::Scan => return,
            Wake::Strike => resolve_owed_strike(http, crypto_filter, market_tx).await,
        }
    }
}

pub async fn run_market_monitor(
    http: Arc<reqwest::Client>,
    crypto_filter: String,
    market_tx: watch::Sender<MarketState>,
) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(90));
    // A widened (180 s) scan overruns the 90 s tick; don't burst-fire the missed
    // ticks afterwards — just resume the normal cadence.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Escalating backoff for Gamma API stalls (roadmap bug #8).
    // 1st timeout → retry next tick at the normal 90 s cap; 2nd → widen the cap
    // to 180 s (slow-but-alive API); 3rd+ → circuit-break: log ONE warn and skip
    // the next few ticks entirely so a struggling API isn't hammered and the log
    // isn't spammed every 90 s. Any successful scan resets the breaker.
    let mut consecutive_timeouts: u32 = 0;
    let mut skip_ticks: u32 = 0;
    loop {
        wait_for_scan_chasing_strike(&mut interval, &http, &crypto_filter, &market_tx).await;
        if skip_ticks > 0 {
            skip_ticks -= 1;
            continue;
        }
        // Hard cap on market scan — see MARKET_SCAN_TIMEOUT_SECS comment above.
        // Widened to 2× once the API has already shown one consecutive stall.
        let scan_cap_secs = if consecutive_timeouts >= 1 {
            MARKET_SCAN_TIMEOUT_SECS * 2
        } else {
            MARKET_SCAN_TIMEOUT_SECS
        };
        let scan_result = tokio::time::timeout(
            std::time::Duration::from_secs(scan_cap_secs),
            get_market_pair(&http, &crypto_filter),
        ).await;
        let (candidate, maker_candidate) = match scan_result {
            Ok(pair) => {
                if consecutive_timeouts > 0 {
                    info!("✅ Market monitor: Gamma API recovered after {} timed-out scan(s)", consecutive_timeouts);
                }
                consecutive_timeouts = 0;
                pair
            }
            Err(_) => {
                consecutive_timeouts += 1;
                if consecutive_timeouts >= 3 {
                    // Circuit-break: stand down for 3 ticks (~4.5 min) before probing again.
                    skip_ticks = 3;
                    tracing::warn!(
                        "🚨 Market monitor circuit-break: get_market_pair timed out {} consecutive times (cap {}s) — pausing scans for {} ticks",
                        consecutive_timeouts, scan_cap_secs, skip_ticks
                    );
                } else {
                    tracing::warn!(
                        "⚠️ Market monitor: get_market_pair timed out after {}s ({} consecutive) — retrying next poll cycle",
                        scan_cap_secs, consecutive_timeouts
                    );
                }
                continue;
            }
        };
        // No tradeable market this scan. Before skipping, check whether the market we
        // are ALREADY holding has expired — releasing it is the whole point of this arm.
        //
        // This guard used to be a bare `continue`, which sat ABOVE the expiry logic below
        // and therefore made `cur_secs_left <= 0` — the branch whose entire job is
        // releasing a dead market — unreachable whenever no replacement existed. A
        // squadron that could not find a successor clung to its expired market forever.
        //
        // Ireland, 2026-08-27: a squadron sat on a market that had closed 28 minutes
        // earlier, reporting `secs_to_expiry -1684s` and counting down by 30s a tick,
        // with every viper gate correctly refusing to quote it. Nothing was at risk, but
        // nothing could recover either — only a process restart would clear it.
        //
        // Releasing publishes the ZERO sentinel, which is the same state the channel is
        // seeded with at startup before any market is found, so every consumer already
        // handles it.
        //
        // The maker venue has its own lifecycle and gets the same treatment here as on
        // the other two arms (B60's `carry_held_maker`): a scan that found one wins, a
        // held one is kept while open and released once closed. [B121] This arm used
        // to carry the held venue through untouched, so with no tradeable hourly market
        // a closed daily was never released: the demo box sat on "Bitcoin Up or Down on
        // November 18?" for 42 hours after its noon close while the hourly strike
        // markets had no volume, the heartbeat kept reporting that closed book as dark,
        // and a daily that the scan did find could not be adopted until an hourly
        // appeared.
        if candidate.yes_token == market_id_from_u256(U256::ZERO) {
            let (cur_yes, _, cur_name, cur_close_time, _, _, cur_maker, _) =
                market_tx.borrow().clone();
            let now = Utc::now();
            let holding_a_market = cur_yes != market_id_from_u256(U256::ZERO);
            let release_hourly = should_release_held_market(holding_a_market, cur_close_time, now);
            if release_hourly {
                info!(
                    "🛑 Releasing expired market \"{}\" — no replacement available; \
                     squadron waits rather than holding a market that closed",
                    cur_name,
                );
            }
            let (mut maker_candidate, carry) = carry_held_maker(maker_candidate, cur_maker.as_ref(), now);
            log_maker_carry(&carry, cur_maker.as_ref(), now);
            let maker_changed = maker_venue_changed(cur_maker.as_ref(), maker_candidate.as_ref());
            if maker_changed {
                if let Some(ref mut mk) = maker_candidate {
                    info!("🏦 Maker market updated: \"{}\"", mk.name);
                    resolve_maker_strike(&http, &crypto_filter, cur_maker.as_ref(), mk).await;
                }
            }
            if release_hourly || maker_changed {
                let (y, n, nm, ct, sp, ds, _, cid) = if release_hourly {
                    (market_id_from_u256(U256::ZERO), market_id_from_u256(U256::ZERO),
                     String::new(), None, None, String::new(), None, String::new())
                } else {
                    market_tx.borrow().clone()
                };
                let _ = market_tx.send((y, n, nm, ct, sp, ds, maker_candidate, cid));
            }
            continue;
        }

        let (cur_yes, _, cur_name, cur_close_time, _, _, _, _cur_cid) = market_tx.borrow().clone();

        if candidate.yes_token == cur_yes {
            // ── Strike arriving after rotation ───────────────────────────────
            // A strike arriving after rotation is normally picked up by the fast
            // poll in `wait_for_scan_chasing_strike`; this is the belt-and-braces
            // path for the case where the scan itself was what unblocked it.
            resolve_owed_strike(&http, &crypto_filter, &market_tx).await;
            // Hourly market unchanged — still check if maker market changed.
            // A scan that found no venue does not evict a held one that is
            // still open (B60); see `carry_held_maker`.
            let (y, n, nm, ct, sp, ds, prev_mk, cid) = market_tx.borrow().clone();
            let now = Utc::now();
            let (mut maker_candidate, carry) = carry_held_maker(maker_candidate, prev_mk.as_ref(), now);
            log_maker_carry(&carry, prev_mk.as_ref(), now);
            let cur_maker_yes = prev_mk.as_ref().map(|m| m.yes_token.clone());
            let new_maker_yes = maker_candidate.as_ref().map(|m| m.yes_token.clone());
            if cur_maker_yes != new_maker_yes {
                if let Some(ref mk) = maker_candidate {
                    info!("🏦 Maker market updated: \"{}\"", mk.name);
                }
                if let Some(ref mut mk) = maker_candidate {
                    resolve_maker_strike(&http, &crypto_filter, prev_mk.as_ref(), mk).await;
                }
                let _ = market_tx.send((y, n, nm, ct, sp, ds, maker_candidate, cid));
            }
            continue;
        }

        let now_ts = Utc::now();
        let cur_secs_left = cur_close_time.map_or(9999i64, |ct| (ct - now_ts).num_seconds());
        let new_secs_left = candidate.close_time.map_or(9999i64, |ct| (ct - now_ts).num_seconds());

        let candidate_is_binary = candidate.name.to_lowercase().contains("up or down");
        let current_is_binary = cur_name.to_lowercase().contains("up or down");
        let candidate_is_range = config::is_range_market(&candidate.name);

        let time_based_upgrade = new_secs_left > cur_secs_left + 1800
            && !(current_is_binary && !candidate_is_binary);

        // Detect the daily-as-substitute case: we're running on a long-lived daily/window market
        // (used as a fallback during bootstrap when no hourly was published yet) and a real hourly
        // market has now appeared.  Force an upgrade so MomentumStrategy and other hourly-venue
        // strategies can participate.  Without this, the time_based_upgrade check would NEVER fire
        // because the daily's secs_left >> hourly's secs_left, and the bot would stay on the daily
        // for the entire hour even after the 12PM-ET (or any other) hourly market is listed.
        let current_is_daily_sub = config::is_daily_market(&cur_name) || config::is_window_market(&cur_name);
        let candidate_is_hourly = !config::is_daily_market(&candidate.name)
            && !config::is_window_market(&candidate.name)
            && !config::is_ultra_short_window_market(&candidate.name);
        let daily_to_hourly_upgrade = current_is_daily_sub && candidate_is_hourly && new_secs_left > 600;

        let should_switch = cur_secs_left < config::FINAL_EXPIRY_WINDOW_SECS
            || cur_secs_left <= 0
            || time_based_upgrade
            || daily_to_hourly_upgrade
            || (candidate_is_binary && !current_is_binary && !candidate_is_range
                && new_secs_left > 600 && cur_secs_left > 300);

        if !should_switch { continue; }

        info!("🔄 Market Switch Detected: {} -> {}", cur_name, candidate.name);
        let mut strike = crate::helpers::market::extract_strike_price(&candidate.name);
        if strike.is_none() {
            strike = fetch_historical_strike_price(&http, &crypto_filter, &candidate.description).await;
        }
        if strike.is_none() {
            strike = fetch_historical_strike_price(&http, &crypto_filter, &candidate.name).await;
        }
        if strike.is_none() {
            strike = fetch_strike_price_from_close_time(&http, &crypto_filter, candidate.close_time, &candidate.name).await;
        }
        match (strike, candidate.close_time) {
            (Some(s), _) => info!("✅ Hourly strike resolved: ${} for \"{}\"", s, candidate.name),
            // The normal state for a fresh "Up or Down" market: it is picked
            // up before its window opens, and no strike exists until then.
            // Strike-dependent vipers idle on it; the refresh above fills it in.
            (None, Some(ct)) if window_reference_time(&candidate.name, ct, Utc::now()).is_none() => info!(
                "⏳ \"{}\" opens at {} — no strike until then; strike-dependent vipers idle on it until the open",
                candidate.name,
                crate::helpers::time::window_reference_time(&candidate.name, ct, ct)
                    .unwrap_or(ct - chrono::Duration::hours(1))
                    .with_timezone(&chrono_tz::US::Eastern).format("%H:%M ET"),
            ),
            (None, _) => tracing::warn!("⚠️ Hourly strike unresolved for \"{}\"", candidate.name),
        }
        // The hourly rotated; the maker venue rides along, held through a
        // scan that missed it (B60).
        let prev_mk = market_tx.borrow().6.clone();
        let now = Utc::now();
        let (mut maker_candidate, carry) = carry_held_maker(maker_candidate, prev_mk.as_ref(), now);
        log_maker_carry(&carry, prev_mk.as_ref(), now);
        if let Some(ref mut mk) = maker_candidate {
            resolve_maker_strike(&http, &crypto_filter, prev_mk.as_ref(), mk).await;
        }
        let _ = market_tx.send((
            candidate.yes_token, candidate.no_token,
            candidate.name.clone(), candidate.close_time,
            strike, candidate.description.clone(),
            maker_candidate,
            candidate.condition_id.clone(),
        ));
    }
}

#[cfg(test)]
mod strike_refresh_tests {
    use super::{strike_due_in, strike_refresh_due, strike_wait, wait_for_scan_or_strike, Wake};
    use chrono::{Duration, TimeZone, Utc};
    use rust_decimal_macros::dec;

    fn utc(s: &str) -> chrono::DateTime<Utc> {
        Utc.datetime_from_str(s, "%Y-%m-%dT%H:%M:%SZ").unwrap()
    }

    /// The 2026-09-03 6AM ET market (10:00-11:00 UTC), held from before its
    /// open: not due until the window opens, due from then until close, never
    /// due once it has closed or once it has a strike.
    #[test]
    fn a_strike_is_owed_only_while_the_window_is_open_and_the_strike_unknown() {
        let close = Some(utc("2026-09-03T11:00:00Z"));
        assert!(!strike_refresh_due(None, close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T09:55:00Z")), "pre-open: nothing to fetch yet");
        assert!(strike_refresh_due(None, close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T10:00:30Z")), "just opened: owed");
        assert!(strike_refresh_due(None, close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T10:48:00Z")), "mid-hour: still owed");
        assert!(!strike_refresh_due(None, close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T11:00:01Z")), "closed: nothing to price");
        assert!(!strike_refresh_due(Some(dec!(77600)), close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T10:30:00Z")), "already known");

        // The fast poll's guard is this same predicate, so what matters is that
        // it goes false the moment the strike lands: `wait_for_scan_chasing_strike`
        // then stops waking every few seconds and drops back to the scan cadence.
        // Before v1.2.4 the strike was fetched only inside the 90 s scan, so a
        // market could sit most of a minute and a half of its own window with no
        // reference price — time in which Momentum refuses to enter and FairValue
        // idles — and the phase was an accident of when the process last started.
        assert!(strike_refresh_due(None, close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T10:00:03Z")),
                "three seconds into the window the strike is already owed");
        assert!(!strike_refresh_due(Some(dec!(77600)), close, "Bitcoin Up or Down - September 3, 6AM ET", utc("2026-09-03T10:00:03Z")),
                "and the moment it lands the poll must stand down");
    }

    /// [B171] A daily market is owed its strike from the noon ET a day before
    /// its close, not from the open of its last hour; a four-hour range title
    /// from four hours before its close.
    #[test]
    fn a_strike_is_owed_from_the_window_the_title_names() {
        let daily_close = Some(utc("2026-12-22T17:00:00Z")); // noon ET on the 22nd
        let daily = "Bitcoin Up or Down on December 22?";
        assert!(strike_refresh_due(None, daily_close, daily, utc("2026-12-21T17:00:01Z")), "owed from noon ET the day before");
        assert!(!strike_refresh_due(None, daily_close, daily, utc("2026-12-21T16:59:00Z")), "not before the window opens");
        assert_eq!(crate::helpers::time::window_reference_time(daily, utc("2026-12-22T17:00:00Z"), utc("2026-12-22T12:00:00Z")),
                   Some(utc("2026-12-21T17:00:00Z")));
        let four_h = "Bitcoin Up or Down - December 22, 8:00AM-12:00PM ET";
        assert_eq!(crate::helpers::time::window_reference_time(four_h, utc("2026-12-22T17:00:00Z"), utc("2026-12-22T16:00:00Z")),
                   Some(utc("2026-12-22T13:00:00Z")));
        let hourly = "Bitcoin Up or Down - December 22, 2:00PM-3:00PM ET";
        assert_eq!(crate::helpers::time::window_reference_time(hourly, utc("2026-12-22T20:00:00Z"), utc("2026-12-22T19:30:00Z")),
                   Some(utc("2026-12-22T19:00:00Z")));
    }

    /// [B176] Demo, 2026-12-25: held at 08:59:33 for the 9:00 window, checked once,
    /// and the strike was not asked for until the 09:01:03 scan.
    #[test]
    fn a_market_held_before_its_open_is_due_at_the_open() {
        let (close, name) = (Some(utc("2026-12-25T15:00:00Z")), "Bitcoin Up or Down - December 25, 9:00AM-10:00AM ET");
        let due = |strike, now| strike_due_in(strike, close, name, utc(now));
        let secs = |n| Some(std::time::Duration::from_secs(n));
        assert_eq!(due(None, "2026-12-25T13:59:33Z"), secs(27), "wakes at the open, not at the next scan");
        assert_eq!(due(None, "2026-12-25T14:00:00Z"), secs(0));
        assert_eq!(due(None, "2026-12-25T14:20:00Z"), secs(0));
        assert_eq!(due(None, "2026-12-25T15:00:00Z"), None, "closed");
        assert_eq!(due(Some(dec!(49698.97)), "2026-12-25T14:20:00Z"), None, "known");
        assert_eq!(strike_due_in(None, None, name, utc("2026-12-25T14:20:00Z")), None, "no close time");
    }

    #[test]
    fn asks_are_never_closer_than_the_poll_interval() {
        let ms = std::time::Duration::from_millis;
        assert_eq!(strike_wait(ms(0)), ms(3000));
        assert_eq!(strike_wait(ms(1)), ms(3000));
        assert_eq!(strike_wait(ms(27_000)), ms(27_000));
    }

    /// Whichever comes first ends the wait; a strike that is not due never does.
    #[tokio::test]
    async fn the_open_ends_the_wait_for_the_next_scan() {
        let ms = std::time::Duration::from_millis;
        let mut long = tokio::time::interval(ms(60_000));
        long.tick().await; // the first tick is immediate
        assert_eq!(wait_for_scan_or_strike(&mut long, Some(ms(20))).await, Wake::Strike);
        let mut short = tokio::time::interval(ms(20));
        short.tick().await;
        assert_eq!(wait_for_scan_or_strike(&mut short, Some(ms(60_000))).await, Wake::Scan);
        assert_eq!(wait_for_scan_or_strike(&mut short, None).await, Wake::Scan);
    }

    /// The ZERO sentinel (no market held) and a market with no close time can
    /// never owe a strike; the fetch would have nothing to reference.
    #[test]
    fn no_close_time_means_nothing_is_owed() {
        let now = Utc::now();
        assert!(!strike_refresh_due(None, None, "Bitcoin Up or Down - September 3, 6AM ET", now));
        assert!(!strike_refresh_due(None, Some(now + Duration::minutes(30)), "Bitcoin Up or Down - September 3, 6AM ET", now - Duration::hours(2)));
    }
}

#[cfg(test)]
mod release_expired_market_tests {
    use super::should_release_held_market;
    use chrono::{Duration, Utc};

    /// The Ireland case: the held market closed 28 minutes ago and the scan found no
    /// replacement. Before this, the bare `continue` above the expiry logic meant the
    /// squadron held it forever, reporting `secs_to_expiry -1684s` and counting down.
    #[test]
    fn an_expired_market_is_released_when_nothing_replaces_it() {
        let now = Utc::now();
        assert!(should_release_held_market(true, Some(now - Duration::minutes(28)), now));
    }

    /// A live market is kept — this arm must not evict a market that is still trading
    /// just because one scan came back empty.
    #[test]
    fn a_live_market_is_kept() {
        let now = Utc::now();
        assert!(!should_release_held_market(true, Some(now + Duration::minutes(20)), now));
    }

    /// Unknown close time is not evidence of death. Releasing here would drop live
    /// markets whose close time never got populated.
    #[test]
    fn an_unknown_close_time_is_not_treated_as_expired() {
        assert!(!should_release_held_market(true, None, Utc::now()));
    }

    /// Already holding nothing — releasing again would republish the sentinel every
    /// scan and wake every consumer of the channel for no reason.
    #[test]
    fn holding_nothing_releases_nothing() {
        let now = Utc::now();
        assert!(!should_release_held_market(false, Some(now - Duration::hours(1)), now));
    }

    /// Exactly at the close boundary counts as expired, matching `cur_secs_left <= 0`
    /// in the switch logic below so the two paths agree.
    #[test]
    fn the_close_boundary_counts_as_expired() {
        let now = Utc::now();
        assert!(should_release_held_market(true, Some(now), now));
    }
}

#[cfg(test)]
mod maker_carry_tests {
    use super::{carry_held_maker, MakerCarry};
    use crate::helpers::market::MarketCandidate;
    use crate::venues::intl::market_id_from_u256;
    use alloy::primitives::U256;
    use chrono::{Duration, TimeZone, Utc};

    fn venue(id: u64, name: &str, close: Option<chrono::DateTime<Utc>>) -> MarketCandidate {
        MarketCandidate {
            yes_token: market_id_from_u256(U256::from(id)),
            no_token: market_id_from_u256(U256::from(id + 1)),
            name: name.to_string(),
            link: String::new(),
            description: String::new(),
            is_hot: false,
            close_time: close,
            volume: 0.0,
            condition_id: format!("0x{id:064x}"),
            strike_price: None,
        }
    }

    fn now() -> chrono::DateTime<Utc> { Utc.with_ymd_and_hms(2026, 10, 13, 22, 0, 0).unwrap() }

    /// A scan that found a venue always wins, even over a held one still open.
    #[test]
    fn a_scanned_venue_replaces_the_held_one() {
        let held = venue(1, "Bitcoin Up or Down - October 13, 4:00PM-8:00PM ET", Some(now() + Duration::hours(2)));
        let fresh = venue(7, "Bitcoin Up or Down on October 14?", Some(now() + Duration::hours(14)));
        let (out, carry) = carry_held_maker(Some(fresh.clone()), Some(&held), now());
        assert_eq!(carry, MakerCarry::Scan);
        assert_eq!(out.unwrap().yes_token, fresh.yes_token);
    }

    /// Nothing held and nothing found: publish None, the pre-B60 behavior.
    #[test]
    fn nothing_held_and_nothing_scanned_is_none() {
        let (out, carry) = carry_held_maker(None, None, now());
        assert_eq!(carry, MakerCarry::Scan);
        assert!(out.is_none());
    }

    /// The B60 case: the scan missed the window market that is still two hours
    /// from its close. It is kept, identity unchanged, so the channel does not
    /// fire and the patrol does not restart.
    #[test]
    fn a_missed_scan_keeps_the_open_held_venue() {
        let held = venue(1, "Bitcoin Up or Down - October 13, 4:00PM-8:00PM ET", Some(now() + Duration::hours(2)));
        let (out, carry) = carry_held_maker(None, Some(&held), now());
        assert_eq!(carry, MakerCarry::Kept);
        assert_eq!(out.unwrap().yes_token, held.yes_token);
    }

    /// A held venue past its close is released when no scan finds a replacement.
    #[test]
    fn a_closed_held_venue_is_released() {
        let held = venue(1, "Bitcoin Up or Down - October 13, 4:00PM-8:00PM ET", Some(now() - Duration::minutes(1)));
        let (out, carry) = carry_held_maker(None, Some(&held), now());
        assert_eq!(carry, MakerCarry::Released);
        assert!(out.is_none());
    }

    /// No close time cannot prove the venue is open, so it is not held.
    #[test]
    fn a_held_venue_with_no_close_time_is_released() {
        let held = venue(1, "Bitcoin Up or Down on October 13?", None);
        let (out, carry) = carry_held_maker(None, Some(&held), now());
        assert_eq!(carry, MakerCarry::Released);
        assert!(out.is_none());
    }

    /// [B121] The no-hourly arm's publish decision, composed from the carry:
    /// a dry spell that keeps the open daily publishes nothing; the daily
    /// closing with no replacement publishes once (then held and next are both
    /// None and nothing changes); a daily found while nothing is held publishes
    /// once and then stays put while the scan keeps finding the same one.
    #[test]
    fn the_no_hourly_arm_publishes_only_on_a_real_venue_change() {
        use super::maker_venue_changed;
        let held = venue(10, "held", Some(now() + Duration::hours(3)));
        // Dry spell, scan missed the open daily: kept, no change.
        let (next, _) = carry_held_maker(None, Some(&held), now());
        assert!(!maker_venue_changed(Some(&held), next.as_ref()), "a kept venue is not a change");
        // Scan keeps finding the same daily: same identity, no change.
        let same = venue(10, "held", Some(now() + Duration::hours(3)));
        let (next, _) = carry_held_maker(Some(same), Some(&held), now());
        assert!(!maker_venue_changed(Some(&held), next.as_ref()), "the same venue found again is not a change");
        // The daily closed and nothing replaces it: released once.
        let closed = venue(10, "held", Some(now() - Duration::minutes(1)));
        let (next, _) = carry_held_maker(None, Some(&closed), now());
        assert!(maker_venue_changed(Some(&closed), next.as_ref()), "a release is a change");
        assert!(!maker_venue_changed(None, None), "and afterwards nothing held, nothing found, nothing published");
        // A daily found while nothing is held: adopted once.
        let found = venue(20, "found", Some(now() + Duration::hours(20)));
        let (next, _) = carry_held_maker(Some(found.clone()), None, now());
        assert!(maker_venue_changed(None, next.as_ref()), "a found venue is a change");
        assert!(!maker_venue_changed(Some(&found), next.as_ref()), "and the next scan finding it again is not");
    }
}
