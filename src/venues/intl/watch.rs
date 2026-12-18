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

//! [E130] Polymarket International strike ladders for `ctx.watch`: the hourly
//! "above" event (`bitcoin-above-on-december-17-2026-10pm-et`, Bitcoin and
//! Ethereum as of 2026-12-17), which settles on the same Binance 1-hour candle
//! as the hourly Up/Down market. Read from the public Gamma API; each rung's
//! YES token is streamed on the shared market-data subscription.

use std::str::FromStr;

use chrono::{DateTime, Datelike, Timelike, Utc};
use chrono_tz::US::Eastern;
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;

use crate::venues::core::{LadderListing, MarketId};

/// The event slug of `asset`'s hourly above-ladder closing at `close`: named
/// by its closing hour in US/Eastern (the Up/Down slug names the opening
/// hour). `None` for a coin with no Polymarket hourly listing.
pub fn ladder_slug(asset: &str, close: DateTime<Utc>) -> Option<String> {
    let stem = crate::helpers::coins::by_slug(asset)?.polymarket_hourly_slug?;
    let et = close.with_timezone(&Eastern);
    let h = et.hour();
    let (h12, ampm) = (if h.is_multiple_of(12) { 12 } else { h % 12 }, if h < 12 { "am" } else { "pm" });
    Some(format!(
        "{stem}-above-on-{}-{}-{}-{h12}{ampm}-et",
        et.format("%B").to_string().to_ascii_lowercase(), et.day(), et.year(),
    ))
}

/// The rungs of one Gamma event: each open market with a strike title
/// ("47,200") and two outcome tokens, YES first.
pub(crate) fn ladder_from_event(event: &serde_json::Value, close: DateTime<Utc>) -> Vec<LadderListing> {
    let Some(markets) = event.get("markets").and_then(|m| m.as_array()) else { return Vec::new() };
    // The event must be the hour asked for: a slug collision (another year's
    // event, a renamed series) would otherwise pass for it.
    let end = event.get("endDate").and_then(|e| e.as_str()).and_then(|e| DateTime::parse_from_rfc3339(e).ok());
    if end.is_some_and(|e| e.with_timezone(&Utc) != close) {
        return Vec::new();
    }
    let num = |v: Option<&serde_json::Value>| v.and_then(|x| x.as_f64().or_else(|| x.as_str().and_then(|s| s.parse().ok())));
    let flag = |m: &serde_json::Value, k: &str, default: bool| m.get(k).and_then(|c| c.as_bool()).unwrap_or(default);
    markets.iter().filter_map(|m| {
        if flag(m, "closed", false) || !flag(m, "active", true) || !flag(m, "acceptingOrders", true) {
            return None;
        }
        let title = m.get("groupItemTitle").and_then(|t| t.as_str())?;
        let strike = Decimal::from_str(&title.replace([',', '$', ' '], "")).ok()?;
        let tokens: Vec<String> = m.get("clobTokenIds").and_then(|t| t.as_str())
            .and_then(|s| serde_json::from_str(s).ok())?;
        if tokens.len() < 2 {
            return None;
        }
        // YES is the token at the "Yes" outcome's index (first, as listed
        // today; read rather than assumed).
        let outcomes: Vec<String> = m.get("outcomes").and_then(|o| o.as_str())
            .and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
        let yes = outcomes.iter().position(|o| o.eq_ignore_ascii_case("yes")).unwrap_or(0);
        let no = if yes == 0 { 1 } else { 0 };
        if yes > 1 {
            return None;
        }
        let yes_mid = crate::helpers::strike_ladder::ladder_yes_mid(num(m.get("bestBid")), num(m.get("bestAsk")));
        Some(LadderListing {
            strike,
            yes_token: MarketId::new(tokens[yes].clone()),
            no_token: MarketId::new(tokens[no].clone()),
            book_key: tokens[yes].clone(),
            yes_mid,
            volume: num(m.get("volume")).unwrap_or(0.0),
            // Settlement asks Gamma by condition id: a rung without one could
            // never be scored, so it is not listed.
            condition_id: m.get("conditionId").and_then(|c| c.as_str()).filter(|c| !c.is_empty())?.to_string(),
            market_name: m.get("question").and_then(|q| q.as_str()).map(str::to_string)
                .unwrap_or_else(|| format!("above {strike}")),
            is_neg_risk: flag(m, "negRisk", false),
        })
    }).collect()
}

fn http() -> &'static reqwest::Client {
    static HTTP: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    HTTP.get_or_init(|| reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().unwrap_or_default())
}

/// The hourly above-ladder for `asset` closing at `close`; empty when the coin
/// or the hour has none.
pub async fn hourly_ladder(asset: &str, close: DateTime<Utc>) -> anyhow::Result<Vec<LadderListing>> {
    let Some(slug) = ladder_slug(asset, close) else { return Ok(Vec::new()) };
    let url = format!("https://gamma-api.polymarket.com/events?slug={slug}");
    let data: serde_json::Value = http().get(&url).send().await?.error_for_status()?.json().await?;
    let event = data.as_array().and_then(|a| a.first()).or_else(|| data.get("data").and_then(|d| d.as_array()).and_then(|a| a.first()));
    Ok(event.map(|e| ladder_from_event(e, close)).unwrap_or_default())
}

/// Stream each rung's YES token on the shared subscription.
pub fn spawn_feed(rungs: &[LadderListing], cancel: CancellationToken) {
    for r in rungs {
        match alloy::primitives::U256::from_str(&r.book_key) {
            Ok(token) => crate::squadron::spawn_watch_token(token, cancel.clone()),
            Err(_) => tracing::warn!("⚠️ Watch: ladder rung {} has an unreadable token id '{}'; it reads ()", r.strike, r.book_key),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_slug_names_the_closing_hour_in_eastern_time() {
        let close = DateTime::parse_from_rfc3339("2026-12-18T03:00:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(ladder_slug("btc", close).as_deref(), Some("bitcoin-above-on-december-17-2026-10pm-et"));
        let noon = DateTime::parse_from_rfc3339("2026-07-04T16:00:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(ladder_slug("eth", noon).as_deref(), Some("ethereum-above-on-july-4-2026-12pm-et"));
        let midnight = DateTime::parse_from_rfc3339("2026-12-18T05:00:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(ladder_slug("btc", midnight).as_deref(), Some("bitcoin-above-on-december-18-2026-12am-et"));
    }

    /// Reads the live public listing; run by hand: `cargo test live_hourly_ladder -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn live_hourly_ladder_lists_bitcoin_rungs() {
        let close = crate::vipers::scripted::watch::next_hour_close(Utc::now());
        let rungs = hourly_ladder("btc", close).await.expect("gamma");
        println!("{} rungs for {:?}: {:?}", rungs.len(), ladder_slug("btc", close),
            rungs.iter().map(|r| (r.strike, r.yes_mid)).collect::<Vec<_>>());
        assert!(rungs.len() >= 2);
    }

    #[test]
    fn rungs_come_from_the_strike_titles_and_token_pairs() {
        let close = DateTime::parse_from_rfc3339("2026-12-18T03:00:00Z").unwrap().with_timezone(&Utc);
        let event = serde_json::json!({ "endDate": "2026-12-18T03:00:00Z", "markets": [
            { "groupItemTitle": "47,200", "clobTokenIds": "[\"111\", \"222\"]", "outcomes": "[\"Yes\", \"No\"]", "bestBid": 0.10, "bestAsk": 0.12, "closed": false, "conditionId": "0xc1", "question": "Bitcoin above 47,200?", "negRisk": true },
            { "groupItemTitle": "47,000", "clobTokenIds": "[\"333\", \"444\"]", "closed": false, "conditionId": "0xc2" },
            { "groupItemTitle": "47,100", "clobTokenIds": "[\"335\", \"446\"]", "closed": false },
            { "groupItemTitle": "46,800", "clobTokenIds": "[\"555\", \"666\"]", "closed": true },
            { "groupItemTitle": "46,600", "clobTokenIds": "[\"999\", \"000\"]", "acceptingOrders": false },
            { "groupItemTitle": "Other", "clobTokenIds": "[\"777\", \"888\"]", "closed": false },
            { "groupItemTitle": "46,400", "clobTokenIds": "[\"121\", \"343\"]", "outcomes": "[\"No\", \"Yes\"]", "conditionId": "0xc3" },
        ]});
        assert!(ladder_from_event(&event, close + chrono::Duration::hours(1)).is_empty(), "another hour's event is refused");
        let rungs = ladder_from_event(&event, close);
        assert_eq!(rungs.len(), 3);
        assert_eq!((rungs[2].book_key.as_str(), rungs[2].no_token.as_str()), ("343", "121"), "YES read from outcomes");
        // [E130 baskets] A rung carries what settles it; one without a
        // condition id (47,100) could never be scored and is left out.
        assert_eq!((rungs[0].condition_id.as_str(), rungs[0].market_name.as_str(), rungs[0].is_neg_risk), ("0xc1", "Bitcoin above 47,200?", true));
        assert_eq!((rungs[1].condition_id.as_str(), rungs[1].is_neg_risk), ("0xc2", false));
        assert_eq!(rungs[0].strike, Decimal::from(47200));
        assert_eq!(rungs[0].book_key, "111");
        assert_eq!(rungs[0].no_token.as_str(), "222");
        assert!(rungs[0].yes_mid.is_some() && rungs[1].yes_mid.is_none());
    }
}
