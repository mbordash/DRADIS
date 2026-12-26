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

use rust_decimal::Decimal;
use chrono::{DateTime, Utc, TimeZone, Datelike, Timelike};
use chrono_tz::US::Eastern;
use regex::Regex;
use std::str::FromStr as _;
use tracing::debug;

/// Extract a strike price from a market's question text (e.g. "$115,000" /
/// "above 115000" / "[BTC 115,000]"). Venue-neutral: shared by the intl
/// discovery pipeline and the US crypto wing. Requires the value to exceed 100
/// so share prices / percentages never false-match.
pub fn extract_strike_price(market_name: &str) -> Option<Decimal> {
    let lower_name = market_name.to_lowercase();
    let re1 = Regex::new(r"(?:\$|above\s|below\s|at\s)(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{3,}(?:\.\d+)?)").unwrap();
    if let Some(cap) = re1.captures(&lower_name) {
        if let Some(num_str) = cap.get(1) {
            let cleaned = num_str.as_str().replace(",", "");
            if let Ok(price) = Decimal::from_str(&cleaned) {
                if price > Decimal::from(100) { return Some(price); }
            }
        }
    }
    let re2 = Regex::new(r"\[(?:BTC|ETH|SOL)?\s*(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d{3,}(?:\.\d+)?)\]").unwrap();
    if let Some(cap) = re2.captures(&lower_name) {
        if let Some(num_str) = cap.get(1) {
            let cleaned = num_str.as_str().replace(",", "");
            if let Ok(price) = Decimal::from_str(&cleaned) {
                if price > Decimal::from(100) { return Some(price); }
            }
        }
    }
    let re3 = Regex::new(r"\bat\s+(\d+(?:\.\d+)?)(?:\s|$)").unwrap();
    if let Some(cap) = re3.captures(&lower_name) {
        if let Some(num_str) = cap.get(1) {
            if let Ok(price) = Decimal::from_str(num_str.as_str()) {
                if price > Decimal::from(100) { return Some(price); }
            }
        }
    }
    None
}

/// The Binance 1m kline whose OPEN is a market's reference price, for a market
/// whose reference is the start of a fixed window ending at `close_time`.
///
/// `None` while the window has not opened: the reference price does not exist
/// yet, and nothing should stand in for it. Until 2026-09-03 this fell back to
/// "the latest completed minute" for a not-yet-open window, so a squadron that
/// rotated onto the next hour's "Up or Down" market minutes before the hour
/// carried the price at rotation time as that market's strike for the whole
/// hour. Three real-money FairValue losses on 2026-09-02/03 came from that
/// single defect: on the 6AM market the model's strike sat ~$280 (1.2 sigma)
/// above the actual window open, so it priced a coin flip at 0.87 and bought
/// the side that settled at zero.
pub fn hourly_window_reference_time(
    close_time: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let window_start = close_time - chrono::Duration::hours(1);
    (window_start <= now).then_some(window_start)
}

/// The OPEN of a Binance kline row (`[open_time, open, high, low, close, …]`).
///
/// Open, not close. Polymarket's "Up or Down" markets resolve on the open and
/// close of the 1H (or 1D) Binance candle that begins at the named time, and a
/// candle's open is its first trade, so the 1m candle that starts at the same
/// instant opens at exactly the same price. Its CLOSE is one minute of drift
/// later, and that minute was silently folded into every strike this read.
pub fn kline_open_price(kline: &serde_json::Value) -> Option<Decimal> {
    let row = kline.as_array()?;
    let open = row.get(1)?.as_str()?;
    Decimal::from_str(open).ok()
}

/// Binance hosts for the one-minute open at a window start, in the order they
/// are tried. `api.binance.com` answers HTTP 451 from US-hosted instances, so
/// the public data mirror goes first; the GBoost trainer already does this.
const KLINE_HOSTS: [&str; 2] = ["https://data-api.binance.vision", "https://api.binance.com"];

/// The one-minute open of the underlying at `at`: the strike of an "Up or Down"
/// market whose window starts then. `None` when no host answers. Binance
/// answers a request for a minute that has not started with an EMPTY array, so
/// a future `at` falls out as None rather than as some other candle; callers
/// guard the time anyway and this is the backstop.
pub async fn fetch_window_open(
    http: &reqwest::Client,
    filter: &str,
    at: DateTime<Utc>,
) -> Option<Decimal> {
    if crate::venues::settles_on_chainlink() {
        return chainlink_window_open(http, filter, at, Utc::now()).await;
    }
    binance_window_open(http, crate::helpers::coins::by_slug(filter).map_or("BTCUSDT", |c| c.binance_pair), at).await
}

/// [B171] How long after a window opens Polymarket may take to publish its
/// Chainlink reference before the Binance dollar open stands in. Measured
/// 2026-12-22: `priceToBeat` appeared 23 s after a 15-minute window opened.
pub const CHAINLINK_STRIKE_GRACE_SECS: i64 = 120;

/// [B171] The Chainlink reference price at `at`, the strike of every Polymarket
/// International "Up or Down" market that opens then. Since 2026-11-17 those
/// markets resolve on Chainlink's 60-second BTC/USD TWAP at the window's start
/// and end, and Gamma publishes the start value as `eventMetadata.priceToBeat`.
/// The value at an instant is shared by every window that opens at it (the
/// hourly market's `finalPrice` at 15:00 is the 15:00 15-minute market's
/// `priceToBeat`), and a 15-minute market opens every quarter hour, so its event
/// answers for the hourly, four-hour and daily windows as well.
///
/// `None` while Gamma cannot be reached, and while it has not published the
/// value within [`CHAINLINK_STRIKE_GRACE_SECS`]; the caller retries. After the
/// grace, or for an `at` Gamma has no 15-minute market for, the Binance
/// one-minute open of the coin's USDC pair, a dollar price like Chainlink's
/// (see [`chainlink_strike_step`]).
pub async fn chainlink_window_open(
    http: &reqwest::Client,
    filter: &str,
    at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Option<Decimal> {
    let coin = crate::helpers::coins::by_slug(filter);
    let gamma = probe_published_strike(http, filter, at, now).await;
    match chainlink_strike_step(at, now, gamma) {
        StrikeStep::Use(p) => Some(p),
        StrikeStep::Wait => None,
        StrikeStep::Binance => {
            let usdc = usdc_pair(coin.map_or("BTCUSDT", |c| c.binance_pair));
            let open = binance_window_open(http, &usdc, at).await?;
            if at.timestamp() % 900 == 0 && at.timestamp() >= HOURLY_UNIX_SLUG_FROM {
                tracing::warn!(
                    "⚠️ Polymarket answered with no Chainlink reference for {} at {} {}s after it; using the Binance {} open ${} instead",
                    filter, at.format("%H:%M UTC"), (now - at).num_seconds(), usdc, open,
                );
            }
            Some(open)
        }
    }
}

/// Ask Gamma once for the reference of the window that opened at `at`.
async fn probe_published_strike(http: &reqwest::Client, filter: &str, at: DateTime<Utc>, now: DateTime<Utc>) -> GammaStrike {
    if at > now || at.timestamp() % 900 != 0 || at.timestamp() < HOURLY_UNIX_SLUG_FROM {
        return GammaStrike::NotAsked;
    }
    let url = strike_probe_url(&quarter_hour_market_slug(filter, at), now);
    let answer = async {
        let resp = http.get(&url).timeout(std::time::Duration::from_secs(5)).send().await.ok()?.error_for_status().ok()?;
        resp.json::<serde_json::Value>().await.ok()
    }.await;
    match answer {
        Some(v) => GammaStrike::Answered(price_to_beat(&v)),
        None => GammaStrike::Unreachable,
    }
}

/// [B174] The published reference only, never the Binance stand-in: for the
/// 15-minute market, where a few basis points decide how far the price is from
/// the strike and a viper that sees no strike can wait for the real one.
pub async fn published_window_open(http: &reqwest::Client, filter: &str, at: DateTime<Utc>) -> Option<Decimal> {
    match probe_published_strike(http, filter, at, Utc::now()).await {
        GammaStrike::Answered(p) => p,
        GammaStrike::Unreachable | GammaStrike::NotAsked => None,
    }
}

/// [B174] The Gamma request for a window's published reference. Gamma's CDN keeps
/// an answer for five minutes per URL, so the first "not published yet" was
/// served back to every retry until the grace ran out and the Binance stand-in
/// stuck (nearly every hour on the demo box, 2026-12-25). The time in the query
/// makes each retry a new URL; Gamma ignores the parameter.
fn strike_probe_url(slug: &str, now: DateTime<Utc>) -> String {
    gamma_uncached(format!("https://gamma-api.polymarket.com/events?slug={slug}"), now)
}

/// [B175] A Gamma query no earlier answer can be served for: its CDN keeps one
/// for five minutes per URL, and Gamma ignores the parameter. For questions
/// whose answer changes at a moment that matters (has it settled, does it still
/// trade), not for listings. `url` must already carry a query.
pub fn gamma_uncached(url: String, now: DateTime<Utc>) -> String {
    format!("{url}&_={}", now.timestamp_millis())
}

/// [E139] Slug of the 15-minute "Up or Down" market that opens at `at`
/// (`btc-updown-15m-1797879600`), keyed by the window's opening time like the
/// four-hour and hourly markets. Bitcoin's stem for a filter the coin table
/// does not know. Named so the drift canary resolves the same slug the
/// strike lookup asks Gamma for.
pub fn quarter_hour_market_slug(crypto_filter: &str, at: DateTime<Utc>) -> String {
    format!("{}-updown-15m-{}", unix_slug_stem(crypto_filter), at.timestamp())
}

/// [B171] What a Gamma probe for a window's Chainlink reference came back with.
#[derive(Clone, Debug, PartialEq)]
pub enum GammaStrike {
    /// Not asked: the instant is in the future, off the quarter hour, or before
    /// the 2026-11-17 cutover (those windows settled on Binance).
    NotAsked,
    /// No usable answer (transport error, HTTP error, unparsable body).
    Unreachable,
    /// Gamma answered; the reference when it is published.
    Answered(Option<Decimal>),
}

/// [B171] What to do with a strike lookup.
#[derive(Clone, Debug, PartialEq)]
pub enum StrikeStep {
    Use(Decimal),
    /// No strike yet; the caller retries (`strike_refresh_due` chases `None`).
    Wait,
    /// Stand in the Binance USDC one-minute open.
    Binance,
}

/// [B171] The decision, pure: a published reference is used; a failed probe is
/// never a reason to settle on a stand-in, since a stand-in sticks for the
/// window (a daily's whole day), so it waits; Gamma answering without a
/// reference falls back only past [`CHAINLINK_STRIKE_GRACE_SECS`]. An instant
/// Gamma is not asked about takes the Binance open (pre-cutover markets did
/// settle on Binance), and a future one waits.
pub fn chainlink_strike_step(at: DateTime<Utc>, now: DateTime<Utc>, gamma: GammaStrike) -> StrikeStep {
    if at > now {
        return StrikeStep::Wait;
    }
    match gamma {
        GammaStrike::Answered(Some(p)) => StrikeStep::Use(p),
        GammaStrike::Unreachable => StrikeStep::Wait,
        GammaStrike::Answered(None) if (now - at).num_seconds() < CHAINLINK_STRIKE_GRACE_SECS => StrikeStep::Wait,
        GammaStrike::Answered(None) | GammaStrike::NotAsked => StrikeStep::Binance,
    }
}

/// [B171] `eventMetadata.priceToBeat` of a Gamma events response, if published.
pub fn price_to_beat(v: &serde_json::Value) -> Option<Decimal> {
    let p = &v.as_array()?.first()?["eventMetadata"]["priceToBeat"];
    let d = match p {
        serde_json::Value::Number(n) => Decimal::from_str(&n.to_string()).ok()?,
        serde_json::Value::String(s) => Decimal::from_str(s).ok()?,
        _ => return None,
    };
    (d > Decimal::ZERO).then_some(d)
}

/// [B171] The coin's Binance USDC pair (`BTCUSDT` -> `BTCUSDC`).
pub fn usdc_pair(usdt_pair: &str) -> String {
    match usdt_pair.strip_suffix("USDT") {
        Some(base) => format!("{base}USDC"),
        None => usdt_pair.to_string(),
    }
}

/// The Binance one-minute open of `binance_symbol` at `at`.
pub async fn binance_window_open(
    http: &reqwest::Client,
    binance_symbol: &str,
    at: DateTime<Utc>,
) -> Option<Decimal> {
    for host in KLINE_HOSTS {
        let url = format!(
            "{host}/api/v3/klines?symbol={}&interval=1m&startTime={}&limit=1",
            binance_symbol, at.timestamp_millis(),
        );
        let Ok(resp) = http.get(&url).send().await else { continue };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(json) = resp.json::<serde_json::Value>().await else { continue };
        match json.as_array() {
            // A minute that has not started yet comes back as an empty array;
            // the mirror would say the same, so do not ask it.
            Some(rows) if rows.is_empty() => return None,
            Some(rows) => {
                if let Some(price) = rows.first().and_then(kline_open_price) {
                    return Some(price);
                }
            }
            None => {}
        }
    }
    None
}

/// The window start of a daily "Up or Down" market: the same Eastern wall-clock
/// time one calendar day before its close. Not `close - 86400 s`: on the two
/// clock-change days a year that lands an hour off the prior noon, and the
/// venue's daily markets are defined in Eastern time.
pub fn daily_window_reference_time(close_time: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let local = close_time.with_timezone(&Eastern);
    let prev = local.date_naive().pred_opt()?.and_time(local.time());
    Eastern.from_local_datetime(&prev).earliest().map(|t| t.with_timezone(&Utc))
}

/// How long an "Up or Down" market's window is, from its question alone.
///
/// Polymarket's hourly markets name a clock time ("Bitcoin Up or Down - October
/// 8, 12PM ET"); the daily ones name only a date ("Bitcoin Up or Down on
/// October 8?"). The window start, and so the strike, is the close minus this.
/// The window length of a market whose question says what it is, else `None`.
///
/// Polymarket's "Up or Down" markets are the only ones whose text fixes the
/// window (`up_down_window_secs`). A strike market ("Will Bitcoin be above
/// $X on ...") says nothing about when it opened, and this returns `None`
/// rather than a guess: `MarketConfig::window_secs` is read by a model that
/// must not score a window of a length it was never trained on.
pub fn window_secs_from_question(question: &str) -> Option<i64> {
    question.to_ascii_lowercase().contains("up or down").then(|| up_down_window_secs(question))
}

pub fn up_down_window_secs(question: &str) -> i64 {
    // [E95] A clock range ("10:15PM-10:30PM ET", "12:00PM-4:00PM ET") is its own
    // length: a 15-minute market is 900 s and a four-hour window 14,400 s, not
    // the hour a single clock time means.
    if let Some(mins) = crate::helpers::config_helpers::parse_window_duration_minutes(question) {
        if mins > 0 { return i64::from(mins) * 60; }
    }
    static CLOCK: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let clock = CLOCK.get_or_init(|| Regex::new(r"(?i)\b\d{1,2}(:\d{2})?\s?(AM|PM)\b").expect("clock-time regex"));
    if clock.is_match(question) { 3600 } else { 86_400 }
}

/// [B171] When the window of the market named `name`, closing at `close_time`,
/// opened: the close minus the window its question names (15 minutes, an hour,
/// four hours), or the same Eastern time the day before for a daily market.
/// `None` until it has opened. Since 2026-11-17 Polymarket's market texts carry
/// no date to parse, so the window length is the only handle on a daily strike;
/// the one-hour rule this replaces put a daily market's strike at the open of
/// its last hour.
pub fn window_reference_time(name: &str, close_time: DateTime<Utc>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    window_open_time(close_time, window_secs_from_question(name), now)
}

/// When a window of `window_secs` (a market's `MarketConfig::window_secs`;
/// unknown reads as an hour, the rule this replaced) closing at `close_time`
/// opened, or `None` until it has: a daily window opens at the same Eastern time
/// the day before. Momentum's warm-up and FairValue's pre-open line use it, so a
/// 15-minute or four-hour market is not timed as an hour ([B171] review).
pub fn window_open_time(close_time: DateTime<Utc>, window_secs: Option<i64>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let window = window_secs.filter(|w| *w > 0).unwrap_or(3600);
    let start = if window == 86_400 {
        daily_window_reference_time(close_time)?
    } else {
        close_time - chrono::Duration::seconds(window)
    };
    (start <= now).then_some(start)
}

/// Strike for a fixed-window market from its close time and question: the
/// venue's reference price at the window start (`fetch_window_open`). `None`
/// before the window opens.
pub async fn fetch_strike_price_from_close_time(
    http: &reqwest::Client,
    filter: &str,
    close_time: Option<DateTime<Utc>>,
    name: &str,
) -> Option<Decimal> {
    let close_time = close_time?;
    let Some(reference_time) = window_reference_time(name, close_time, Utc::now()) else {
        debug!(
            "Window closing {} has not opened yet — no strike exists for it",
            close_time.with_timezone(&Eastern).format("%H:%M ET"),
        );
        return None;
    };
    let price = fetch_window_open(http, filter, reference_time).await?;
    debug!("✅ Fetched strike price at window open: ${}", price);
    Some(price)
}

/// Fetch historical strike price by parsing market description for date/time
pub async fn fetch_historical_strike_price(
    http: &reqwest::Client,
    filter: &str,
    text_to_scan: &str,
) -> Option<Decimal> {
    let lower_text = text_to_scan.to_lowercase();

    let re1 = Regex::new(r"([a-z]{3})\s+(\d{1,2})\s+'(\d{2})\s+(\d{1,2}):(\d{2})").unwrap();
    let re2 = Regex::new(r"([a-z]+)\s+(\d{1,2}),\s+(\d{1,2})(?::(\d{2}))?\s*(am|pm)").unwrap();

    let (year, month, day, hour, min) = if let Some(cap) = re1.captures(&lower_text) {
        let month_str = cap.get(1).map(|m| m.as_str())?;
        let day: u32 = cap.get(2).map(|m| m.as_str().parse().ok()).flatten()?;
        let year: i32 = 2000 + cap.get(3).map(|m| m.as_str().parse::<i32>().ok()).flatten()?;
        let hour: u32 = cap.get(4).map(|m| m.as_str().parse().ok()).flatten()?;
        let min: u32 = cap.get(5).map(|m| m.as_str().parse().ok()).flatten()?;

        let month = match month_str {
            "jan" => 1, "feb" => 2, "mar" => 3, "apr" => 4, "may" => 5, "jun" => 6,
            "jul" => 7, "aug" => 8, "sep" => 9, "oct" => 10, "nov" => 11, "dec" => 12,
            _ => return None,
        };
        (year, month, day, hour, min)
    } else if let Some(cap) = re2.captures(&lower_text) {
        let month_str = cap.get(1).map(|m| m.as_str())?;
        let day: u32 = cap.get(2).map(|m| m.as_str().parse().ok()).flatten()?;
        let mut hour: u32 = cap.get(3).map(|m| m.as_str().parse().ok()).flatten()?;
        let min: u32 = cap.get(4).map(|m| m.as_str().parse().unwrap_or(0)).unwrap_or(0);
        let ampm = cap.get(5).map(|m| m.as_str())?;

        if ampm == "pm" && hour < 12 { hour += 12; }
        if ampm == "am" && hour == 12 { hour = 0; }

        let month = match &month_str[..3] {
            "jan" => 1, "feb" => 2, "mar" => 3, "apr" => 4, "may" => 5, "jun" => 6,
            "jul" => 7, "aug" => 8, "sep" => 9, "oct" => 10, "nov" => 11, "dec" => 12,
            _ => return None,
        };
        let year = Utc::now().year();
        (year, month, day, hour, min)
    } else {
        return None;
    };

    let et_time = match Eastern.with_ymd_and_hms(year, month, day, hour, min, 0).single() {
        Some(t) => t,
        None => return None,
    };
    let reference_time = et_time.with_timezone(&Utc);
    if reference_time > Utc::now() {
        // The named candle has not opened. There is no reference price yet,
        // and the caller must not be handed a stand-in for one.
        debug!(
            "Reference time {} is in the future — no strike exists for it yet",
            et_time.format("%b %-d %H:%M ET"),
        );
        return None;
    }
    fetch_window_open(http, filter, reference_time).await
}

/// Generate candidate market names for hourly crypto events
/// Returns possible name patterns to search for
pub fn generate_hourly_market_names(crypto_filter: &str, current_time_utc: DateTime<Utc>) -> Vec<String> {
    let mut names = Vec::new();
    let eastern_time = current_time_utc.with_timezone(&Eastern);

    let crypto_name_long = crate::helpers::coins::by_slug(crypto_filter).map_or("Crypto", |c| c.name);
    let crypto_name_short = crypto_filter.to_uppercase();

    // Generate names for current hour and next hour
    for i in 0..=1 {
        let target_time = eastern_time.clone() + chrono::Duration::hours(i);
        let hour = target_time.hour();
        let ampm = if hour >= 12 { "PM" } else { "AM" };
        let display_hour = if hour == 0 { 12 } else if hour > 12 { hour - 12 } else { hour };
        let next_hour = if display_hour == 12 { 1 } else { display_hour + 1 };

        let month_name = target_time.format("%B").to_string();
        let day = target_time.day();

        // Standard: "Bitcoin Up or Down - April 3, 5PM ET"
        names.push(format!("{} Up or Down - {} {}, {}{} ET", crypto_name_long, month_name, day, display_hour, ampm));
        // Range: "Bitcoin Up or Down - April 3, 5-6PM ET"
        names.push(format!("{} Up or Down - {} {}, {}-{}{} ET", crypto_name_long, month_name, day, display_hour, next_hour, ampm));
        // Short name versions
        names.push(format!("{} Up or Down - {} {}, {}{} ET", crypto_name_short, month_name, day, display_hour, ampm));
        names.push(format!("{} Up or Down - {} {}, {}-{}{} ET", crypto_name_short, month_name, day, display_hour, next_hour, ampm));
    }
    names
}

/// The Gamma slug of the hourly "Up or Down" market whose window opens at
/// `window_start_utc`, for one asset.
///
/// Format: `{bitcoin|ethereum|solana}-up-or-down-{month}-{day}-{year}-{h}{am|pm}-et`,
/// e.g. `bitcoin-up-or-down-september-13-2026-4pm-et`. The hour is US/Eastern
/// (DST-aware) because that is how Polymarket names the window. The year is
/// load-bearing: without it Gamma answers with the previous year's market of
/// the same name, or with nothing.
///
/// This is the only deterministic handle on an hourly market. Both listing
/// scans in `helpers::market` are ordered views of a catalogue that has outgrown
/// them (see `fetch_hourly_candidates_by_slug`), and the training pipeline has
/// used this slug for its own market fetches since it was written.
///
/// `None` for a coin Polymarket lists no hourly market on (Dogecoin); a filter
/// the coin table does not know keeps the Bitcoin slug, as before E110.
///
/// [B170] From the window that opened 2026-11-17 19:00 ET (2026-11-18 00:00Z)
/// Polymarket names hourly markets like its 15-minute and four-hour ones,
/// `{coin}-updown-1h-{window start, unix}` (`btc-updown-1h-1797879600`), and
/// the dated slug answers nothing. Earlier windows keep the dated slug, which
/// the training pipeline still needs for its history.
pub fn hourly_market_slug(crypto_filter: &str, window_start_utc: DateTime<Utc>) -> Option<String> {
    let crypto_slug = polymarket_hourly_stem(crypto_filter)?;
    // Floored to the hour, as the dated slug was by naming only the hour: any
    // instant inside a window names that window's market.
    let start = window_start_utc.timestamp().div_euclid(3600) * 3600;
    if start >= HOURLY_UNIX_SLUG_FROM {
        return Some(format!("{}-updown-1h-{}", unix_slug_stem(crypto_filter), start));
    }
    let et = window_start_utc.with_timezone(&Eastern);
    let h = et.hour();
    let ampm = if h < 12 { "am" } else { "pm" };
    let h12 = if h % 12 == 0 { 12 } else { h % 12 };
    Some(format!(
        "{}-up-or-down-{}-{}-{}-{}{}-et",
        crypto_slug,
        et.format("%B").to_string().to_ascii_lowercase(),
        et.day(),
        et.year(),
        h12,
        ampm,
    ))
}

/// [E110] Polymarket's "Up or Down" slug stem for a filter: the coin's own
/// where the table has one, `None` for a coin Polymarket lists no hourly or
/// daily market on, and Bitcoin's for a filter the table does not know (the
/// pre-E110 fallback, kept for `all` and custom filters).
/// [B170] First hourly window (unix, 2026-11-18 00:00Z = 2026-11-17 19:00 ET)
/// Polymarket names `{coin}-updown-1h-{start}`; verified against Gamma
/// 2026-12-22 (18:00 ET on the 17th is the last dated slug).
pub const HOURLY_UNIX_SLUG_FROM: i64 = 1_794_960_000;

/// [B170] First daily market (by the ET date it resolves on, at noon ET)
/// Polymarket names `{coin}-updown-1d-{start}`: the one resolving 2026-11-19.
/// The one resolving 2026-11-18 was the last `{coin}-up-or-down-on-...` slug.
pub fn daily_unix_slug_from() -> chrono::NaiveDate {
    chrono::NaiveDate::from_ymd_opt(2026, 11, 19).expect("valid date")
}

/// [B170] The coin stem of the unix-keyed slugs: the coin's own short slug
/// (`btc`, `eth`), Bitcoin's for a filter the coin table does not know.
fn unix_slug_stem(crypto_filter: &str) -> &'static str {
    crate::helpers::coins::by_slug(crypto_filter).map_or("btc", |c| c.slug)
}

fn polymarket_hourly_stem(crypto_filter: &str) -> Option<&'static str> {
    match crate::helpers::coins::by_slug(crypto_filter) {
        Some(c) => c.polymarket_hourly_slug,
        None => Some("bitcoin"),
    }
}

/// Slugs of the hourly markets the squadron can need right now: the one whose
/// window contains `now`, then the next `lookahead_hours` windows in order.
///
/// Rotation never needs more than the next hour: the monitor moves off the
/// current market when it has less than `MIN_SECONDS_TO_EXPIRY_FOR_ENTRY` left,
/// at which point the next window opens within minutes. Duplicates are
/// dropped, which only matters on the autumn DST fall-back night when two
/// consecutive UTC hours share an Eastern wall-clock hour.
pub fn generate_hourly_market_slugs(
    crypto_filter: &str,
    now: DateTime<Utc>,
    lookahead_hours: i64,
) -> Vec<String> {
    let window_start = now
        .with_minute(0).and_then(|t| t.with_second(0)).and_then(|t| t.with_nanosecond(0))
        .unwrap_or(now);
    let mut slugs: Vec<String> = Vec::new();
    for i in 0..=lookahead_hours.max(0) {
        let Some(slug) = hourly_market_slug(crypto_filter, window_start + chrono::Duration::hours(i)) else { break };
        if !slugs.contains(&slug) {
            slugs.push(slug);
        }
    }
    slugs
}

/// Slug of the four-hour "Up or Down" window market that opens at
/// `window_start_utc`, e.g. `btc-updown-4h-1791979200` for "Bitcoin Up or Down -
/// October 14, 8:00AM-12:00PM ET" (the window that opened 2026-10-14 12:00Z).
///
/// Unlike the hourly markets, which Polymarket names by Eastern wall-clock
/// hour, the window markets are keyed by the window's opening time as a Unix
/// timestamp, so the slug carries no date arithmetic. Verified against Gamma
/// on 2026-10-14 for BTC, ETH and SOL, current and next windows; Polymarket
/// creates each window about a day ahead.
///
/// This is the only deterministic handle on a window market. The volume scan
/// that used to find them stops at Gamma's offset cap (2000), and a live window
/// with $6.4k of 24h volume sat beyond it on 2026-10-13, so the maker venue
/// came and went with the scan and every change restarted the patrol (B60).
pub fn window_market_slug(crypto_filter: &str, window_start_utc: DateTime<Utc>) -> String {
    let asset = crate::helpers::coins::find(crypto_filter).map_or("btc", |c| c.slug);
    format!("{}-updown-4h-{}", asset, window_start_utc.timestamp())
}

/// Opening time of the four-hour window that contains `now`.
///
/// The grid is Eastern wall-clock: windows open at 12AM, 4AM, 8AM, 12PM, 4PM
/// and 8PM ET, so the floor is taken in Eastern time and converted back. DST
/// never lands on a grid hour (the clocks change at 2AM), so the local time is
/// unambiguous; the fallback for a time the zone cannot place is the UTC hour.
pub fn window_market_start(now: DateTime<Utc>) -> DateTime<Utc> {
    let et = now.with_timezone(&Eastern);
    let grid_hour = et.hour() - et.hour() % 4;
    et.date_naive()
        .and_hms_opt(grid_hour, 0, 0)
        .and_then(|naive| Eastern.from_local_datetime(&naive).earliest())
        .map(|t| t.with_timezone(&Utc))
        .unwrap_or_else(|| {
            now.with_minute(0).and_then(|t| t.with_second(0)).and_then(|t| t.with_nanosecond(0)).unwrap_or(now)
        })
}

/// Slugs of the window markets the maker venue can be right now: the window
/// that contains `now`, then the next `lookahead_windows` in order.
///
/// Production uses a lookahead of zero: the maker venue is the live window, a
/// window that has not opened has no reference price, and the monitor carries
/// the held venue through the last half hour (`carry_held_maker`) until the
/// next window is live. Duplicates are dropped, as for the hourly slugs.
pub fn generate_window_market_slugs(
    crypto_filter: &str,
    now: DateTime<Utc>,
    lookahead_windows: i64,
) -> Vec<String> {
    let mut slugs: Vec<String> = Vec::new();
    for i in 0..=lookahead_windows.max(0) {
        let start = window_market_start(now + chrono::Duration::hours(4 * i));
        let slug = window_market_slug(crypto_filter, start);
        if !slugs.contains(&slug) {
            slugs.push(slug);
        }
    }
    slugs
}

/// Generate Polymarket event slugs for the daily "Up or Down on [date]?" event.
///
/// Polymarket's slug format is: `{crypto}-up-or-down-on-{month}-{day}-{year}`
/// e.g. `bitcoin-up-or-down-on-april-29-2026`
///
/// Generates today and tomorrow (ET) so overnight sessions crossing midnight still find the market.
pub fn generate_daily_event_slugs(crypto_filter: &str, current_time_utc: DateTime<Utc>) -> Vec<String> {
    let eastern_time = current_time_utc.with_timezone(&Eastern);

    // [E110] A coin Polymarket lists no daily market on has no slugs: the old
    // Bitcoin fallback would have handed a Dogecoin squadron Bitcoin's market.
    let Some(crypto_slug) = polymarket_hourly_stem(crypto_filter) else { return Vec::new() };

    let mut slugs = Vec::new();
    for day_offset in 0..=1i64 {
        let target = eastern_time + chrono::Duration::days(day_offset);
        // month name in lowercase, no leading-zero day
        // [B170] From the market resolving 2026-11-19 Polymarket keys the
        // daily slug by its window's opening time: noon ET the day before.
        if target.date_naive() >= daily_unix_slug_from() {
            let opens = target.date_naive().pred_opt()
                .and_then(|d| d.and_hms_opt(12, 0, 0))
                .and_then(|naive| Eastern.from_local_datetime(&naive).earliest());
            if let Some(opens) = opens {
                slugs.push(format!("{}-updown-1d-{}", unix_slug_stem(crypto_filter), opens.timestamp()));
            }
            continue;
        }
        let month = target.format("%B").to_string().to_lowercase();
        let day = target.day();
        let year = target.year();
        slugs.push(format!("{}-up-or-down-on-{}-{}-{}", crypto_slug, month, day, year));
    }
    slugs
}

/// Generate candidate market names for daily "Up or Down on [date]?" markets.
/// These are the preferred window/daily venue for non-momentum strategies.
/// Checks today and tomorrow (in ET) to handle overnight sessions crossing midnight.
pub fn generate_daily_market_names(crypto_filter: &str, current_time_utc: DateTime<Utc>) -> Vec<String> {
    let mut names = Vec::new();
    let eastern_time = current_time_utc.with_timezone(&Eastern);

    let crypto_name_long = crate::helpers::coins::by_slug(crypto_filter).map_or("Crypto", |c| c.name);
    let crypto_name_short = crypto_filter.to_uppercase();

    // Today and tomorrow in ET so overnight sessions always find the right market
    for day_offset in 0..=1i64 {
        let target = eastern_time + chrono::Duration::days(day_offset);
        let month_name = target.format("%B").to_string();
        let day = target.day();

        // Polymarket canonical pattern: "Bitcoin Up or Down on April 28?"
        names.push(format!("{} Up or Down on {} {}?", crypto_name_long, month_name, day));
        names.push(format!("{} Up or Down on {} {}?", crypto_name_short, month_name, day));
        // Without the question mark (some listings omit it)
        names.push(format!("{} Up or Down on {} {}", crypto_name_long, month_name, day));
        names.push(format!("{} Up or Down on {} {}", crypto_name_short, month_name, day));
    }
    names
}



#[cfg(test)]
mod strike_reference_tests {
    use super::*;
    use chrono::TimeZone;

    fn utc(s: &str) -> DateTime<Utc> {
        Utc.datetime_from_str(s, "%Y-%m-%dT%H:%M:%SZ").unwrap()
    }

    /// The 2026-09-03 6AM ET incident, replayed against the clock.
    ///
    /// The squadron rotated onto "Bitcoin Up or Down - September 3, 6AM ET"
    /// (window 10:00-11:00 UTC) well before 10:00 UTC. The old fallback answered
    /// "the latest completed minute" for a window that had not opened, and that
    /// price became the strike for the whole hour. Before the window opens there
    /// is no reference price, and the function has to say so.
    #[test]
    fn a_window_that_has_not_opened_has_no_reference_price() {
        let close = utc("2026-09-03T11:00:00Z");
        for now in ["2026-09-03T09:20:00Z", "2026-09-03T09:50:00Z", "2026-09-03T09:59:59Z"] {
            assert_eq!(
                hourly_window_reference_time(close, utc(now)),
                None,
                "at {now} the 10:00 window has not opened; no strike exists",
            );
        }
    }

    /// From the first second of the window onward the reference is the window
    /// open — including after the market has closed, when the same reference
    /// is what the settlement was judged against.
    #[test]
    fn an_open_window_references_its_own_start() {
        let close = utc("2026-09-03T11:00:00Z");
        let open = utc("2026-09-03T10:00:00Z");
        for now in ["2026-09-03T10:00:00Z", "2026-09-03T10:00:05Z", "2026-09-03T10:48:00Z", "2026-09-03T11:30:00Z"] {
            assert_eq!(hourly_window_reference_time(close, utc(now)), Some(open), "at {now}");
        }
    }

    /// Binance kline row: `[open_time, open, high, low, close, volume, ...]`.
    /// The strike is the OPEN. Reading index 4 (the close) folded a minute of
    /// drift into every strike; on a 1.4-sigma-per-minute BTC tape that is not
    /// noise.
    #[test]
    fn strike_is_the_candle_open_not_its_close() {
        let row = serde_json::json!([
            1788091200000_i64, "77600.02000000", "77640.00000000", "77571.00000000",
            "77630.10000000", "12.5", 1788091259999_i64, "0", 100, "0", "0", "0"
        ]);
        assert_eq!(kline_open_price(&row), Some(Decimal::from_str("77600.02").unwrap()));
        // An empty answer (Binance's reply for a minute that has not started)
        // must not be mistaken for a price.
        assert_eq!(kline_open_price(&serde_json::json!([])), None);
        assert_eq!(kline_open_price(&serde_json::json!(null)), None);
    }
}

#[cfg(test)]
mod hourly_slug_tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> { s.parse().unwrap() }

    /// The outage: at 16:03 ET on 2026-09-13 the squadron needed the 4PM
    /// market and, for rotation, the 5PM one. These are the slugs Gamma
    /// answered for that day, for every asset that has hourly markets.
    #[test]
    fn the_outage_hour_maps_to_the_4pm_and_5pm_slugs() {
        let now = utc("2026-09-13T20:03:00Z");
        assert_eq!(generate_hourly_market_slugs("btc", now, 1), vec![
            "bitcoin-up-or-down-september-13-2026-4pm-et",
            "bitcoin-up-or-down-september-13-2026-5pm-et",
        ]);
        assert_eq!(generate_hourly_market_slugs("eth", now, 1)[0], "ethereum-up-or-down-september-13-2026-4pm-et");
        assert_eq!(generate_hourly_market_slugs("sol", now, 1)[0], "solana-up-or-down-september-13-2026-4pm-et");
        assert_eq!(generate_hourly_market_slugs("btc", now, 0), vec!["bitcoin-up-or-down-september-13-2026-4pm-et"]);
    }

    /// The window that contains `now` is the floor of the hour, not the
    /// nearest hour: at 16:59 ET the 4PM market is still the live one.
    #[test]
    fn the_current_window_is_the_floor_of_the_hour() {
        assert_eq!(generate_hourly_market_slugs("btc", utc("2026-09-13T20:59:59Z"), 0)[0], "bitcoin-up-or-down-september-13-2026-4pm-et");
        assert_eq!(generate_hourly_market_slugs("btc", utc("2026-09-13T21:00:00Z"), 0)[0], "bitcoin-up-or-down-september-13-2026-5pm-et");
    }

    /// Midnight and noon are 12am and 12pm, and the date rolls with Eastern
    /// wall-clock time, not UTC: 03:30Z on the 14th is still the 13th in ET.
    #[test]
    fn midnight_and_noon_are_12am_and_12pm_and_the_date_rolls_in_eastern() {
        assert_eq!(generate_hourly_market_slugs("btc", utc("2026-09-14T03:30:00Z"), 1), vec![
            "bitcoin-up-or-down-september-13-2026-11pm-et",
            "bitcoin-up-or-down-september-14-2026-12am-et",
        ]);
        assert_eq!(generate_hourly_market_slugs("btc", utc("2026-09-13T16:10:00Z"), 1), vec![
            "bitcoin-up-or-down-september-13-2026-12pm-et",
            "bitcoin-up-or-down-september-13-2026-1pm-et",
        ]);
    }

    /// Standard time: in January 20:03Z is 3PM ET, not 4PM.
    #[test]
    fn the_hour_follows_eastern_dst() {
        assert_eq!(generate_hourly_market_slugs("btc", utc("2026-01-13T20:03:00Z"), 0)[0], "bitcoin-up-or-down-january-13-2026-3pm-et");
    }

    /// On the fall-back night two consecutive UTC hours share the 1AM ET
    /// wall-clock hour; the repeated slug is not requested twice.
    #[test]
    fn dst_fall_back_dedupes_the_repeated_hour() {
        let slugs = generate_hourly_market_slugs("btc", utc("2026-11-01T05:30:00Z"), 1);
        assert_eq!(slugs, vec!["bitcoin-up-or-down-november-1-2026-1am-et"]);
    }

    /// [E110] A coin Polymarket lists no hourly or daily market on gets no
    /// slug at all, never Bitcoin's; XRP gets its own; an unknown filter keeps
    /// the Bitcoin fallback.
    #[test]
    fn a_coin_without_polymarket_markets_gets_no_slug() {
        let at = utc("2026-11-26T23:30:00Z");
        assert_eq!(hourly_market_slug("doge", at), None);
        assert!(generate_hourly_market_slugs("doge", at, 1).is_empty());
        assert!(generate_daily_event_slugs("doge", at).is_empty());
        // [B170] After the 2026-11-17 cutover: unix-keyed slugs, as Gamma lists them.
        assert_eq!(hourly_market_slug("xrp", at).as_deref(), Some("xrp-updown-1h-1795734000"));
        assert!(generate_daily_event_slugs("xrp", at).iter().all(|s| s.starts_with("xrp-updown-1d-")));
        assert_eq!(hourly_market_slug("btc", at).as_deref(), Some("btc-updown-1h-1795734000"));
        assert!(hourly_market_slug("all", at).unwrap().starts_with("btc-"), "the pre-E110 fallback");
    }
}

#[cfg(test)]
mod window_slug_tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> { s.parse().unwrap() }

    /// [B171] Gamma's published Chainlink reference, as it answered for
    /// btc-updown-1h-1797879600; absent before publication.
    #[test]
    fn price_to_beat_reads_the_published_chainlink_reference() {
        let v: serde_json::Value = serde_json::json!([{"eventMetadata": {"finalPrice": 44790.762486709544, "priceToBeat": 44800.538377450815}}]);
        assert_eq!(price_to_beat(&v), Some(Decimal::from_str("44800.538377450815").unwrap()));
        assert_eq!(price_to_beat(&serde_json::json!([{"eventMetadata": null}])), None);
        assert_eq!(price_to_beat(&serde_json::json!([])), None);
        assert_eq!(price_to_beat(&serde_json::json!([{"eventMetadata": {"priceToBeat": 0}}])), None);
        assert_eq!(usdc_pair("BTCUSDT"), "BTCUSDC");
        assert_eq!(usdc_pair("XRPUSDT"), "XRPUSDC");
    }

    /// [B171] The strike decision: a failed probe waits rather than settling on
    /// a stand-in; a published reference wins; an unpublished one falls back
    /// only past the grace; pre-cutover and future instants.
    #[test]
    fn each_strike_retry_is_a_new_url() {
        let t = Utc::now();
        let u = |ms| strike_probe_url("btc-updown-15m-1", t + chrono::Duration::milliseconds(ms));
        assert!(u(0).contains("slug=btc-updown-15m-1&"));
        assert_ne!(u(0), u(3000), "the CDN would answer the retry with the old answer");
    }

    #[test]
    fn chainlink_strike_step_waits_on_failures_and_falls_back_only_after_grace() {
        let at = Utc.timestamp_opt(1_797_946_200, 0).unwrap();
        let p = Decimal::from_str("45205.11").unwrap();
        let s = |secs: i64, g: GammaStrike| chainlink_strike_step(at, at + chrono::Duration::seconds(secs), g);
        assert_eq!(s(23, GammaStrike::Answered(Some(p))), StrikeStep::Use(p));
        assert_eq!(s(10, GammaStrike::Answered(None)), StrikeStep::Wait);
        assert_eq!(s(CHAINLINK_STRIKE_GRACE_SECS, GammaStrike::Answered(None)), StrikeStep::Binance);
        assert_eq!(s(3_600, GammaStrike::Unreachable), StrikeStep::Wait, "an outage never locks in a stand-in");
        assert_eq!(s(-5, GammaStrike::Answered(Some(p))), StrikeStep::Wait, "a future window has no strike");
        assert_eq!(s(5, GammaStrike::NotAsked), StrikeStep::Binance);
        let v = serde_json::json!([{"eventMetadata": {"priceToBeat": "44800.5"}}]);
        assert_eq!(price_to_beat(&v), Some(Decimal::from_str("44800.5").unwrap()), "a string value parses too");
    }

    /// [B171] Window starts for each title shape, a name that is no "Up or
    /// Down" market (the hour), and the daily across the spring clock change.
    #[test]
    fn window_reference_time_by_title() {
        let u = |x: &str| DateTime::parse_from_rfc3339(x).unwrap().with_timezone(&Utc);
        let fifteen = "Bitcoin Up or Down - December 22, 10:15PM-10:30PM ET";
        assert_eq!(window_reference_time(fifteen, u("2026-12-23T03:30:00Z"), u("2026-12-23T03:20:00Z")), Some(u("2026-12-23T03:15:00Z")));
        assert_eq!(window_reference_time("Will Bitcoin be above $90,000?", u("2026-12-23T03:00:00Z"), u("2026-12-23T02:30:00Z")), Some(u("2026-12-23T02:00:00Z")));
        // The clocks change at 2 AM on 2027-03-14: the window closing at noon EDT
        // that day opened at noon EST on the 13th, 23 hours earlier, not 24.
        assert_eq!(window_reference_time("Bitcoin Up or Down on March 14?", u("2027-03-14T16:00:00Z"), u("2027-03-14T12:00:00Z")), Some(u("2027-03-13T17:00:00Z")));
    }

    /// [B170] Slugs Gamma answered on 2026-12-22. The hourly market switched
    /// to a unix-keyed slug with the window that opened 2026-11-17 19:00 ET;
    /// the window an hour earlier still has the dated slug.
    #[test]
    fn hourly_slugs_switch_to_unix_keys_at_the_polymarket_cutover() {
        assert_eq!(hourly_market_slug("btc", utc("2026-12-21T19:00:00Z")).as_deref(), Some("btc-updown-1h-1797879600"));
        assert_eq!(hourly_market_slug("eth", utc("2026-12-21T19:00:00Z")).as_deref(), Some("eth-updown-1h-1797879600"));
        assert_eq!(hourly_market_slug("bitcoin", utc("2026-12-21T19:00:00Z")).as_deref(), Some("btc-updown-1h-1797879600"));
        assert_eq!(hourly_market_slug("btc", utc("2026-11-18T00:00:00Z")).as_deref(), Some("btc-updown-1h-1794960000"));
        assert_eq!(hourly_market_slug("btc", utc("2026-11-17T23:00:00Z")).as_deref(), Some("bitcoin-up-or-down-november-17-2026-6pm-et"));
        assert_eq!(hourly_market_slug("doge", utc("2026-12-21T19:00:00Z")), None, "Dogecoin stays out of the hourly probes");
    }

    /// [B170] The daily market resolving 2026-12-22 (noon ET) opened at noon ET
    /// on the 21st: `btc-updown-1d-1797872400`. The one resolving 2026-11-18 is
    /// the last dated slug.
    #[test]
    fn daily_slugs_switch_to_unix_keys_at_the_polymarket_cutover() {
        // 09:00 ET on 2026-12-22: today resolves on the 22nd, tomorrow on the 23rd.
        assert_eq!(generate_daily_event_slugs("btc", utc("2026-12-22T14:00:00Z")),
                   vec!["btc-updown-1d-1797872400".to_string(), "btc-updown-1d-1797958800".to_string()]);
        assert_eq!(generate_daily_event_slugs("sol", utc("2026-12-22T14:00:00Z"))[0], "sol-updown-1d-1797872400");
        // 09:00 ET on 2026-11-18: today is the last dated slug, tomorrow the first unix one
        // (opens noon ET 2026-11-18 = 17:00Z = 1795021200).
        assert_eq!(generate_daily_event_slugs("btc", utc("2026-11-18T14:00:00Z")),
                   vec!["bitcoin-up-or-down-on-november-18-2026".to_string(), "btc-updown-1d-1795021200".to_string()]);
    }

    /// The slug Gamma answered on 2026-10-14 for the live window: 09:06 ET sits
    /// in the 8AM to 12PM window, which opened at 12:00Z = 1791979200.
    #[test]
    fn the_live_window_slug_matches_gamma() {
        let now = utc("2026-10-14T13:06:00Z");
        assert_eq!(generate_window_market_slugs("btc", now, 0), vec!["btc-updown-4h-1791979200"]);
        assert_eq!(generate_window_market_slugs("eth", now, 0), vec!["eth-updown-4h-1791979200"]);
        assert_eq!(generate_window_market_slugs("sol", now, 0), vec!["sol-updown-4h-1791979200"]);
        assert_eq!(generate_window_market_slugs("bitcoin", now, 0), vec!["btc-updown-4h-1791979200"]);
    }

    /// The window is the floor of the Eastern four-hour grid: 11:59 ET is still
    /// the 8AM window, 12:00 ET opens the next one (1791993600, as Gamma lists
    /// "October 14, 12:00PM-4:00PM ET"), and the lookahead names it.
    #[test]
    fn the_window_is_the_floor_of_the_eastern_four_hour_grid() {
        assert_eq!(generate_window_market_slugs("btc", utc("2026-10-14T15:59:59Z"), 0)[0], "btc-updown-4h-1791979200");
        assert_eq!(generate_window_market_slugs("btc", utc("2026-10-14T16:00:00Z"), 0)[0], "btc-updown-4h-1791993600");
        assert_eq!(generate_window_market_slugs("btc", utc("2026-10-14T13:06:00Z"), 1), vec![
            "btc-updown-4h-1791979200",
            "btc-updown-4h-1791993600",
        ]);
    }

    /// The grid is Eastern, not UTC: in standard time 13:00Z is 8AM ET and
    /// opens a window; 12:00Z is 7AM ET and belongs to the 4AM window.
    #[test]
    fn the_grid_follows_eastern_standard_time_in_winter() {
        let eight_am_est = utc("2026-01-14T13:00:00Z");
        assert_eq!(window_market_start(eight_am_est), eight_am_est);
        assert_eq!(window_market_start(utc("2026-01-14T12:00:00Z")), utc("2026-01-14T09:00:00Z"));
    }

    /// Midnight ET opens a window, and the date rolls with Eastern time: 03:30Z
    /// on the 15th is 11:30PM ET on the 14th, inside the 8PM window.
    #[test]
    fn midnight_eastern_opens_a_window() {
        assert_eq!(window_market_start(utc("2026-10-15T03:30:00Z")), utc("2026-10-15T00:00:00Z"));
        assert_eq!(window_market_start(utc("2026-10-15T04:00:00Z")), utc("2026-10-15T04:00:00Z"));
    }
}

#[cfg(test)]
mod up_down_window_tests {
    use super::up_down_window_secs;

    /// The two question forms Polymarket uses today.
    #[test]
    fn an_hourly_up_or_down_question_has_a_one_hour_window() {
        assert_eq!(up_down_window_secs("Bitcoin Up or Down - October 8, 12PM ET"), 3600);
        assert_eq!(up_down_window_secs("Ethereum Up or Down - October 8, 3am ET"), 3600);
        assert_eq!(up_down_window_secs("Bitcoin Up or Down - October 8, 12:30PM ET"), 3600);
    }

    /// [E95] A clock range is its own length.
    #[test]
    fn a_clock_range_up_or_down_question_has_that_window() {
        assert_eq!(up_down_window_secs("Bitcoin Up or Down - November 7, 10:15PM-10:30PM ET"), 900);
        assert_eq!(up_down_window_secs("XRP Up or Down - November 7, 11:45PM-12:00AM ET"), 900);
        assert_eq!(up_down_window_secs("Bitcoin Up or Down - September 2, 12:00PM-4:00PM ET"), 14_400);
    }

    #[test]
    fn a_daily_up_or_down_question_has_a_one_day_window() {
        assert_eq!(up_down_window_secs("Bitcoin Up or Down on October 8?"), 86_400);
        assert_eq!(up_down_window_secs("Solana Up or Down on October 9?"), 86_400);
    }
}

#[cfg(test)]
mod daily_reference_tests {
    use super::*;

    /// 2026-11-01 is the autumn clock change. A daily market closing at noon EST
    /// that day (17:00Z) started at noon EDT the day before (16:00Z); 24 hours
    /// of seconds would say 13:00 EDT.
    #[test]
    fn the_daily_reference_is_the_prior_noon_in_eastern_wall_clock_time() {
        let close = Utc.with_ymd_and_hms(2026, 11, 1, 17, 0, 0).unwrap();
        let reference = daily_window_reference_time(close).unwrap();
        assert_eq!(reference, Utc.with_ymd_and_hms(2026, 10, 31, 16, 0, 0).unwrap());
        assert_ne!(reference, close - chrono::Duration::hours(24));
        // An ordinary day is exactly a day.
        let close = Utc.with_ymd_and_hms(2026, 10, 8, 16, 0, 0).unwrap();
        assert_eq!(daily_window_reference_time(close).unwrap(), close - chrono::Duration::hours(24));
    }
}

/// Weekday Eastern event times from an operator knob such as
/// `fairvalue_event_times_et` or `momentum_event_times_et`.
///
/// "09:30" or "08:30,09:30,14:00". A malformed entry is skipped rather than
/// failing the viper: a typo in an operator knob should cost one event, not
/// trading.
pub fn parse_event_times_et(s: &str) -> Vec<(u32, u32)> {
    s.split(',')
        .filter_map(|part| {
            let (h, m) = part.trim().split_once(':')?;
            let (h, m) = (h.trim().parse::<u32>().ok()?, m.trim().parse::<u32>().ok()?);
            (h < 24 && m < 60).then_some((h, m))
        })
        .collect()
}

/// Every scheduled weekday event in `(from, to]`, as UTC instants.
///
/// The one place weekdays and daylight saving are decided, so the "event
/// ahead", "event just passed" and "inside the blackout" questions cannot
/// disagree. Evaluated in America/New_York so the event moves with the clock
/// it is scheduled on. Weekends never match: the events this exists for are
/// the US cash open and the US data releases.
pub fn weekday_events_between(from: DateTime<Utc>, to: DateTime<Utc>, events: &[(u32, u32)]) -> Vec<DateTime<Utc>> {
    use chrono::Weekday;
    use chrono_tz::America::New_York as Et;
    let mut out = Vec::new();
    if to <= from || events.is_empty() {
        return out;
    }
    let mut day = from.with_timezone(&Et).date_naive();
    let last = to.with_timezone(&Et).date_naive();
    // Bounded: hourly and daily markets span at most a couple of dates.
    for _ in 0..8 {
        if day > last {
            break;
        }
        if !matches!(day.weekday(), Weekday::Sat | Weekday::Sun) {
            for &(h, m) in events {
                let at = day
                    .and_hms_opt(h, m, 0)
                    .and_then(|naive| Et.from_local_datetime(&naive).earliest())
                    .map(|t| t.with_timezone(&Utc));
                if let Some(t) = at {
                    if t > from && t <= to {
                        out.push(t);
                    }
                }
            }
        }
        match day.succ_opt() {
            Some(next) => day = next,
            None => break,
        }
    }
    out
}
