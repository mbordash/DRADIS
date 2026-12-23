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

//! [E139] Polymarket International's drift probes: public routes only (Gamma,
//! the CLOB book, Data API v2), through the engine's slug builders and parsers.
//! See [`crate::canary`].

use chrono::{DateTime, Timelike, Utc};
use serde_json::Value;

use crate::canary::{get_json, Check};
use crate::helpers::{clob_public, coins, time};

const GAMMA: &str = "https://gamma-api.polymarket.com";
const CLOB: &str = "https://clob.polymarket.com";

/// A Gamma event's first market, as the engine reads it.
struct GammaMarket {
    condition_id: String,
    yes_token: String,
    end_date: DateTime<Utc>,
}

/// Every intl probe.
pub async fn checks(http: &reqwest::Client, now: DateTime<Utc>) -> Vec<Check> {
    let mut out = Vec::new();
    let mut btc_hourly: Option<GammaMarket> = None;

    // Hourly discovery for every coin Polymarket lists hourly markets on (B170).
    for coin in coins::COINS.iter().filter(|c| c.polymarket_hourly_slug.is_some()) {
        let slugs = time::generate_hourly_market_slugs(coin.slug, now, 0);
        let Some(slug) = slugs.first() else {
            out.push(Check::fail(format!("gamma hourly {}", coin.slug), "hourly_market_slug", "the builder named no slug"));
            continue;
        };
        let r = gamma_event(http, slug, now).await;
        if coin.slug == "btc" {
            if let Ok((m, _)) = &r {
                btc_hourly = Some(GammaMarket { condition_id: m.condition_id.clone(), yes_token: m.yes_token.clone(), end_date: m.end_date });
            }
        }
        out.push(Check::of(format!("gamma hourly {}", coin.slug), format!("gamma /events?slug={slug}"), r.map(|(_, d)| d)));
    }

    // The engine's own discovery: `markets?slug=` through the same validation
    // the selection chain applies (question shape, order book enabled, close
    // and expiry bounds). The `/events` reads above check the fields beside it.
    for coin in coins::COINS.iter().filter(|c| c.polymarket_hourly_slug.is_some()) {
        let found = crate::helpers::market::fetch_hourly_candidates_by_slug(http, coin.slug, now).await;
        out.push(candidates_check(format!("engine hourly discovery {}", coin.slug), &found));
    }
    // In the live window's last `MAKER_MIN_SECS_TO_EXPIRY` the engine refuses
    // it by design and carries the venue it holds, so the window that must
    // validate then is the next one, asked as of its opening.
    let window_end = time::window_market_start(now) + chrono::Duration::hours(4);
    let asked_at = if (window_end - now).num_seconds() < crate::config::MAKER_MIN_SECS_TO_EXPIRY { window_end } else { now };
    let found = crate::helpers::market::fetch_window_candidates_by_slug(http, "btc", asked_at).await;
    out.push(candidates_check("engine 4h discovery btc".to_string(), &found));

    // Daily: the builder names today's market and tomorrow's (by the ET date
    // each resolves on, at noon ET). Before noon today's is the live one, after
    // it tomorrow's, so the one that must answer depends on the time.
    let daily = time::generate_daily_event_slugs("btc", now);
    let live_idx = usize::from(now.with_timezone(&chrono_tz::America::New_York).hour() >= 12);
    let daily_result = match daily.get(live_idx) {
        Some(slug) => gamma_event(http, slug, now).await.map(|(_, d)| format!("{slug}: {d}")),
        None => Err(format!("the builder named no slug for the live day ({daily:?})")),
    };
    out.push(Check::of("gamma daily btc", format!("gamma /events?slug={}", daily.get(live_idx).map_or("?", String::as_str)), daily_result));

    // Four-hour window (B60 made the slug its only handle).
    match time::generate_window_market_slugs("btc", now, 0).first() {
        Some(slug) => {
            let r = gamma_event(http, slug, now).await.map(|(_, d)| d);
            out.push(Check::of("gamma 4h btc", format!("gamma /events?slug={slug}"), r));
        }
        None => out.push(Check::fail("gamma 4h btc", "window_market_slug", "the builder named no slug")),
    }

    // The Chainlink reference of the last 15-minute window old enough to carry
    // it (B171): the strike every intl market settles against. Gamma has been
    // seen to post it minutes late (2026-12-22 19:30 ET: absent at 4 minutes),
    // so a missing reference on the newest window is checked against the one
    // before: the field gone from both is the break, a late one only a note.
    let newest = (now.timestamp() - time::CHAINLINK_STRIKE_GRACE_SECS).div_euclid(900) * 900;
    let mut ptb: Result<String, String> = Err("not asked".into());
    let mut asked = String::new();
    for (i, at) in [newest, newest - 900].into_iter().enumerate() {
        let at = DateTime::from_timestamp(at, 0).unwrap_or(now);
        let slug = time::quarter_hour_market_slug("btc", at);
        if i == 0 {
            asked = slug.clone();
        }
        ptb = get_json(http, &format!("{GAMMA}/events?slug={slug}")).await.and_then(|v| {
            if v.as_array().is_none_or(|a| a.is_empty()) {
                return Err(format!("{slug}: no event for this slug (empty answer)"));
            }
            time::price_to_beat(&v)
                .map(|p| format!("priceToBeat ${p} for the {} UTC window", at.format("%H:%M")))
                .ok_or_else(|| format!("{slug}: no eventMetadata.priceToBeat"))
        });
        match (&ptb, i) {
            (Ok(_), 0) => break,
            (Ok(d), _) => {
                ptb = Ok(format!("{d}; the newer window's was not posted yet (late)"));
                break;
            }
            (Err(_), _) => {}
        }
    }
    out.push(Check::of("gamma 15m priceToBeat btc", format!("gamma /events?slug={asked} (and the window before)"), ptb));

    // The live hourly market's book, tape and history.
    match &btc_hourly {
        Some(m) => {
            out.push(Check::of("clob book btc hourly", format!("{CLOB}/book?token_id=…"), book(http, &m.yes_token).await));
            out.push(Check::of("data trades btc hourly", format!("{}/trades?condition=…", clob_public::DATA_API_V2), trades(http, &m.condition_id, now).await));
            let start = (m.end_date - chrono::Duration::hours(1)).min(now - chrono::Duration::minutes(30));
            out.push(Check::of("data prices-history btc hourly", "data-api /v2/prices-history (1m)", history(http, &m.yes_token, start, now).await));
        }
        None => {
            for name in ["clob book btc hourly", "data trades btc hourly", "data prices-history btc hourly"] {
                out.push(Check::fail(name, "(needs the hourly market)", "skipped: the BTC hourly market did not resolve"));
            }
        }
    }
    out
}

/// Passes when the engine's discovery found at least one validated market.
fn candidates_check(name: String, found: &[crate::helpers::market::GammaCandidate]) -> Check {
    match found.first() {
        Some(c) => Check::ok(name, "gamma /markets?slug= (engine discovery)", format!("{} validated, first {:?}", found.len(), c.1)),
        None => Check::fail(name, "gamma /markets?slug= (engine discovery)", "the engine's slug discovery found no market that validates"),
    }
}

/// Resolve `slug` on Gamma and read its first market.
async fn gamma_event(http: &reqwest::Client, slug: &str, now: DateTime<Utc>) -> Result<(GammaMarket, String), String> {
    let v = get_json(http, &format!("{GAMMA}/events?slug={slug}")).await?;
    let ev = v.as_array().and_then(|a| a.first()).ok_or("no event for this slug (empty answer)")?;
    let m = ev["markets"].as_array().and_then(|a| a.first()).ok_or("event without markets")?;
    let condition_id = m["conditionId"].as_str().filter(|s| !s.is_empty()).ok_or("market without conditionId")?.to_string();
    let tokens = token_ids(&m["clobTokenIds"]).ok_or("market without two clobTokenIds")?;
    let end_date = m["endDate"]
        .as_str()
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&Utc))
        .ok_or("market without a parsable endDate")?;
    if m["closed"].as_bool() == Some(true) {
        return Err(format!("market is closed (endDate {end_date})"));
    }
    if end_date <= now {
        return Err(format!("endDate {end_date} is already past"));
    }
    let source = [&m["resolutionSource"], &ev["resolutionSource"]]
        .into_iter()
        .find_map(|v| v.as_str().filter(|s| !s.is_empty()))
        .ok_or("no resolutionSource on the market or the event")?;
    let detail = format!("ends {}, resolves on {}", end_date.format("%Y-%m-%d %H:%M UTC"), host_of(source));
    Ok((GammaMarket { condition_id, yes_token: tokens.0, end_date }, detail))
}

/// `clobTokenIds`, which Gamma sends as a JSON-encoded string and sometimes as
/// a list.
fn token_ids(v: &Value) -> Option<(String, String)> {
    let list: Vec<String> = match v {
        Value::String(s) => serde_json::from_str(s).ok()?,
        Value::Array(a) => a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect(),
        _ => return None,
    };
    match list.as_slice() {
        [yes, no] if !yes.is_empty() && !no.is_empty() => Some((yes.clone(), no.clone())),
        _ => None,
    }
}

/// The host of a resolution source URL, which is what changed at B171
/// (Binance to Chainlink).
fn host_of(url: &str) -> String {
    url.split("://").nth(1).unwrap_or(url).split('/').next().unwrap_or(url).to_string()
}

async fn book(http: &reqwest::Client, token: &str) -> Result<String, String> {
    let v = get_json(http, &format!("{CLOB}/book?token_id={token}")).await?;
    let (bids, asks) = clob_public::parse_book(&v);
    if bids.is_empty() && asks.is_empty() {
        return Err("the book parsed with no levels on either side".into());
    }
    Ok(format!("{} bid and {} ask levels", bids.len(), asks.len()))
}

async fn trades(http: &reqwest::Client, condition: &str, now: DateTime<Utc>) -> Result<String, String> {
    let v = get_json(http, &format!("{}/trades?condition={condition}&limit=100", clob_public::DATA_API_V2)).await?;
    let prints = clob_public::parse_trades(&v);
    let newest = prints.iter().map(|p| p.ts).max().ok_or("no parsable prints (empty tape or a changed row shape)")?;
    let age = now.timestamp() - newest;
    if age > 3600 {
        return Err(format!("newest print is {} min old", age / 60));
    }
    Ok(format!("{} prints, newest {age} s old", prints.len()))
}

async fn history(http: &reqwest::Client, token: &str, start: DateTime<Utc>, now: DateTime<Utc>) -> Result<String, String> {
    let v = get_json(http, &clob_public::price_history_url(token, start.timestamp(), now.timestamp())).await?;
    let pts = clob_public::parse_price_history(&v);
    let last = pts.last().ok_or("no parsable points (empty history or a changed shape)")?;
    let age = now.timestamp() - last.0;
    if age > 15 * 60 {
        return Err(format!("newest point is {} min old", age / 60));
    }
    Ok(format!("{} points, newest {age} s old", pts.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn token_ids_read_both_spellings() {
        assert_eq!(token_ids(&json!("[\"1\", \"2\"]")), Some(("1".into(), "2".into())));
        assert_eq!(token_ids(&json!(["1", "2"])), Some(("1".into(), "2".into())));
        assert_eq!(token_ids(&json!("[\"1\"]")), None);
        assert_eq!(token_ids(&json!(null)), None);
    }

    #[test]
    fn host_of_a_resolution_source() {
        assert_eq!(host_of("https://data.chain.link/streams/btc-usd"), "data.chain.link");
        assert_eq!(host_of("plain"), "plain");
    }
}
