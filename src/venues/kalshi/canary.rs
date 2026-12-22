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

//! [E139] Kalshi's drift probes: the public market routes through the engine's
//! series table and response types, the series fee type, and one signed account
//! read. See [`crate::canary`].
//!
//! No [`super::KalshiVenue`] is built: it owns the order routes. The one signed
//! call goes through [`signed_get`], which signs GETs on [`SIGNED_READS`] only.

use chrono::{DateTime, Utc};

use super::types::{KalshiMarket, KalshiSeries, MarketsResponse, OrderbookResponse, PositionsResponse, TradesResponse};
use super::KalshiAuth;
use crate::canary::{snippet, Check};
use crate::helpers::coins;

/// The account reads the canary may sign. `/portfolio/balance` is deliberately
/// absent: Kalshi limits it to one call a second per account, and the bucket is
/// shared with any engine trading the account (B69).
const SIGNED_READS: &[&str] = &["/portfolio/positions"];

/// The fee schedule every DRADIS crypto series is priced on: takers pay, makers
/// do not. `quadratic_with_maker_fees` would make every maker quote pay 0.0175.
const EXPECTED_FEE_TYPE: &str = "quadratic";

/// Every Kalshi probe.
///
/// Run it away from the hour and quarter-hour boundaries (the cron runs at
/// :20): a 15-minute market is briefly not listed at its rollover, and the
/// first minute of an hour has no closed candle.
pub async fn checks(http: &reqwest::Client, now: DateTime<Utc>) -> Vec<Check> {
    let base = super::base_url();
    let mut out = Vec::new();

    let status = super::status::fetch(now).await;
    // While trading is paused (every Thursday 03:00-05:00 ET, or at the
    // exchange's word) no hourly or 15-minute market opens and resting orders
    // leave the books, so the market checks would fail on schedule.
    let trading = matches!(&status, Ok(t) if t.active);
    out.push(Check::of(
        "kalshi exchange status",
        "/exchange/status",
        status.map(|t| if t.active { "trading active".to_string() } else { format!("not trading: {}", t.detail) }),
    ));

    // Discovery for the live window of every coin's hourly series and of the
    // BTC 15-minute series, asked by close time as the engine's ladder read
    // does (`watch::hourly_ladder`): the unfiltered listing is not ordered by
    // close or strike, and its first page can hold only tomorrow's markets.
    let next_hour = ceil_to(now, 3600);
    let next_quarter = ceil_to(now, 900);
    let mut windows: Vec<(String, DateTime<Utc>)> = coins::COINS.iter().map(|c| (c.kalshi_hourly.to_string(), next_hour)).collect();
    windows.push((fifteen_min_series("btc"), next_quarter));
    let dependent = ["kalshi orderbook btc hourly", "kalshi trades btc hourly", "kalshi candlesticks btc hourly"];

    if trading {
        let mut btc_hourly: Option<KalshiMarket> = None;
        for (s, close) in &windows {
            let r = live_window(&base, s, *close).await;
            let r = r.map(|(m, n)| {
                let detail = format!(
                    "{n} listed closing {}, nearest the money {} (strike {}, ask {})",
                    close.format("%H:%M UTC"), m.ticker, strike_of(&m).map_or("?".into(), |x| x.to_string()), m.yes_ask_dollars,
                );
                if s == coins::by_slug("btc").map_or("KXBTCD", |c| c.kalshi_hourly) {
                    btc_hourly = Some(m);
                }
                detail
            });
            out.push(Check::of(format!("kalshi markets {s}"), format!("/markets?series_ticker={s}&status=open&min_close_ts&max_close_ts"), r));
        }
        match &btc_hourly {
            Some(m) => {
                let t = &m.ticker;
                out.push(Check::of(dependent[0], "/markets/{ticker}/orderbook", orderbook(&base, t).await));
                out.push(Check::of(dependent[1], "/markets/trades?ticker=", trades(&base, t).await));
                out.push(Check::of(dependent[2], "/series/{s}/markets/{t}/candlesticks", candles(m).await));
            }
            None => {
                for name in dependent {
                    out.push(Check::fail(name, "(needs the hourly market)", "skipped: the live KXBTCD market was not found"));
                }
            }
        }
    } else {
        for (s, _) in &windows {
            out.push(Check::ok(format!("kalshi markets {s}"), "/markets", "skipped: the exchange is not trading"));
        }
        for name in dependent {
            out.push(Check::ok(name, "(needs the hourly market)", "skipped: the exchange is not trading"));
        }
    }

    // Fee type on every series the engine can trade: each coin's hourly and
    // 15-minute series (the closing sniper trades ETH and SOL 15-minute).
    for c in coins::COINS {
        for s in [c.kalshi_hourly.to_string(), fifteen_min_series(c.slug)] {
            out.push(Check::of(format!("kalshi fee type {s}"), format!("/series/{s}"), fee_type(&base, &s).await));
        }
    }

    out.push(Check::of("kalshi signed positions", "GET /portfolio/positions (signed)", positions(http, &base).await));
    out
}

/// The coin's 15-minute series ticker (`KXBTC15M`).
fn fifteen_min_series(slug: &str) -> String {
    format!("{}15M", coins::by_slug(slug).map_or("KXBTC", |c| c.kalshi_prefix))
}

/// The first multiple of `step` seconds after `now`.
fn ceil_to(now: DateTime<Utc>, step: i64) -> DateTime<Utc> {
    let t = (now.timestamp().div_euclid(step) + 1) * step;
    DateTime::from_timestamp(t, 0).unwrap_or(now)
}

/// The markets of `series` closing at `close`, every page, and the one nearest
/// the money. A response without a `markets` list fails: every field of the
/// engine's types defaults, so a renamed list would otherwise read as empty.
async fn live_window(base: &str, series: &str, close: DateTime<Utc>) -> Result<(KalshiMarket, usize), String> {
    let ts = close.timestamp();
    let mut markets = Vec::new();
    let mut cursor = String::new();
    for _page in 0..5 {
        let mut url = format!("{base}/markets?series_ticker={series}&status=open&min_close_ts={}&max_close_ts={}&limit=1000", ts - 1, ts + 1);
        if !cursor.is_empty() {
            url.push_str(&format!("&cursor={}", url_encode(&cursor)));
        }
        let v = super::history::get_json(&url).await?;
        if !v["markets"].is_array() {
            return Err(format!("no markets list in the response: {}", snippet(&v.to_string())));
        }
        let resp: MarketsResponse = serde_json::from_value(v).map_err(|e| format!("response no longer parses as MarketsResponse: {e}"))?;
        let n = resp.markets.len();
        markets.extend(resp.markets);
        if resp.cursor.is_empty() || n == 0 {
            break;
        }
        cursor = resp.cursor;
    }
    let n = markets.len();
    let m = near_money_soonest(&markets, close - chrono::Duration::seconds(2))
        .ok_or_else(|| format!("no open market closing {} with a strike and a parsable ask among {n}", close.format("%H:%M UTC")))?;
    Ok((m.clone(), n))
}

/// A cursor, percent-encoded the way `watch::hourly_ladder` sends it.
fn url_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The engine's reading of a listing's strike: the strike fields, else the
/// threshold the ticker spells (B125: `KXDOGED` lists as `custom` with neither).
fn strike_of(m: &KalshiMarket) -> Option<f64> {
    m.strike().or_else(|| super::types::ticker_threshold(&m.ticker))
}

/// The open market with a strike that closes soonest (the live hour), nearest
/// the money by its YES ask.
fn near_money_soonest(markets: &[KalshiMarket], now: DateTime<Utc>) -> Option<&KalshiMarket> {
    let close = |m: &KalshiMarket| DateTime::parse_from_rfc3339(&m.close_time).ok().map(|d| d.with_timezone(&Utc));
    let live: Vec<(&KalshiMarket, DateTime<Utc>)> = markets
        .iter()
        .filter(|m| strike_of(m).is_some() && !m.ticker.is_empty())
        .filter_map(|m| close(m).filter(|c| *c > now).map(|c| (m, c)))
        .collect();
    let soonest = live.iter().map(|(_, c)| *c).min()?;
    // An ask that does not parse (a renamed field reads as "") disqualifies
    // the listing, so the pick never rests on a field that is gone.
    let ask = |m: &KalshiMarket| m.yes_ask_dollars.parse::<f64>().ok().filter(|a| a.is_finite());
    live.into_iter()
        .filter(|(_, c)| *c == soonest)
        .filter_map(|(m, _)| ask(m).map(|a| (m, (a - 0.5).abs())))
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(m, _)| m)
}

async fn orderbook(base: &str, ticker: &str) -> Result<String, String> {
    let v = super::history::get_json(&format!("{base}/markets/{ticker}/orderbook")).await?;
    if !v["orderbook_fp"].is_object() {
        return Err(format!("{ticker}: no orderbook_fp in the response"));
    }
    let book: OrderbookResponse = serde_json::from_value(v).map_err(|e| format!("response no longer parses as OrderbookResponse: {e}"))?;
    let (yes, no) = (book.orderbook_fp.yes_dollars.len(), book.orderbook_fp.no_dollars.len());
    if yes == 0 && no == 0 {
        return Err(format!("{ticker}: orderbook_fp parsed with no levels on either side"));
    }
    Ok(format!("{ticker}: {yes} YES and {no} NO levels"))
}

async fn trades(base: &str, ticker: &str) -> Result<String, String> {
    let on_ticker = prints(&format!("{base}/markets/trades?ticker={ticker}&limit=100")).await?;
    if on_ticker > 0 {
        return Ok(format!("{ticker}: {on_ticker} prints"));
    }
    // A strike can go a while without a trade; the exchange's whole tape
    // cannot, so it stands in to prove the rows still parse.
    let anywhere = prints(&format!("{base}/markets/trades?limit=20")).await?;
    if anywhere == 0 {
        return Err("no prints on the live strike and none on the exchange's tape".into());
    }
    Ok(format!("{ticker}: 0 prints; the exchange tape parsed {anywhere}"))
}

/// Prints parsed from a trades page; a page without a `trades` list, or a row
/// that does not parse into a print, fails.
async fn prints(url: &str) -> Result<usize, String> {
    let v = super::history::get_json(url).await?;
    if !v["trades"].is_array() {
        return Err(format!("no trades list in the response: {}", snippet(&v.to_string())));
    }
    let resp: TradesResponse = serde_json::from_value(v).map_err(|e| format!("response no longer parses as TradesResponse: {e}"))?;
    let parsed = resp.trades.iter().filter_map(super::types::print_from_trade).count();
    if parsed < resp.trades.len() {
        return Err(format!("{} of {} trades did not parse into prints", resp.trades.len() - parsed, resp.trades.len()));
    }
    Ok(parsed)
}

async fn candles(m: &KalshiMarket) -> Result<String, String> {
    let close = DateTime::parse_from_rfc3339(&m.close_time).map_err(|e| format!("close_time {}: {e}", m.close_time))?;
    let window_start = close.timestamp() - 3600;
    let quotes = super::history::fetch_quotes("btc", &m.ticker, window_start).await?;
    if quotes.is_empty() {
        return Err(format!("{}: no per-minute quotes parsed for the live hour", m.ticker));
    }
    Ok(format!("{}: {} minute quotes", m.ticker, quotes.len()))
}

async fn fee_type(base: &str, series: &str) -> Result<String, String> {
    #[derive(serde::Deserialize)]
    struct SeriesResponse {
        series: KalshiSeries,
    }
    let v = super::history::get_json(&format!("{base}/series/{series}")).await?;
    let s: SeriesResponse = serde_json::from_value(v).map_err(|e| format!("response no longer parses as a series: {e}"))?;
    if s.series.fee_type != EXPECTED_FEE_TYPE {
        return Err(format!("fee_type is {:?}, expected {EXPECTED_FEE_TYPE:?} (makers may now pay)", s.series.fee_type));
    }
    Ok(format!("fee_type {}", s.series.fee_type))
}

async fn positions(http: &reqwest::Client, base: &str) -> Result<String, String> {
    // The error is not shown: a key file path variable holding the PEM itself
    // would be echoed by the loader's context, into the report and the alert.
    let auth = KalshiAuth::from_env()
        .map_err(|_| "the canary's Kalshi key did not load (check KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY in its env file)".to_string())?;
    let v = signed_get(http, &auth, base, "/portfolio/positions?limit=100").await?;
    if !v["market_positions"].is_array() {
        return Err("no market_positions list in the response".into());
    }
    let p: PositionsResponse = serde_json::from_value(v).map_err(|e| format!("response no longer parses as PositionsResponse: {e}"))?;
    Ok(format!("{} key accepted, {} market positions", auth.key_kind(), p.market_positions.len()))
}

/// A signed GET of one of [`SIGNED_READS`]; anything else is refused before a
/// signature is made.
async fn signed_get(http: &reqwest::Client, auth: &KalshiAuth, base: &str, path_qs: &str) -> Result<serde_json::Value, String> {
    let route = path_qs.split('?').next().unwrap_or(path_qs);
    if !SIGNED_READS.contains(&route) {
        return Err(format!("{route} is not a canary read"));
    }
    let sign_path = format!("{}{}", super::api_root_of(base), path_qs);
    let headers = auth.signed_headers("GET", &sign_path);
    let mut req = http.get(format!("{base}{path_qs}"));
    for (k, v) in &headers {
        req = req.header(k, v);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {}", snippet(&text)));
    }
    serde_json::from_str(&text).map_err(|e| format!("JSON parse failed ({e}): {}", snippet(&text)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn market(ticker: &str, close: &str, ask: &str) -> KalshiMarket {
        KalshiMarket { ticker: ticker.into(), close_time: close.into(), yes_ask_dollars: ask.into(), strike_type: "greater".into(), floor_strike: Some(1.0), ..Default::default() }
    }

    #[test]
    fn the_live_hour_nearest_the_money_is_picked() {
        let now = DateTime::parse_from_rfc3339("2026-12-22T15:20:00Z").unwrap().with_timezone(&Utc);
        let ms = vec![
            market("past", "2026-12-22T15:00:00Z", "0.50"),
            market("hour-far", "2026-12-22T16:00:00Z", "0.95"),
            market("hour-near", "2026-12-22T16:00:00Z", "0.48"),
            market("daily", "2026-12-22T21:00:00Z", "0.50"),
        ];
        assert_eq!(near_money_soonest(&ms, now).unwrap().ticker, "hour-near");
        assert!(near_money_soonest(&[], now).is_none());
    }

    /// B125: a `custom` listing with no strike fields still counts, by the
    /// threshold in its ticker.
    #[test]
    fn a_custom_listing_reads_its_strike_from_the_ticker() {
        let now = DateTime::parse_from_rfc3339("2026-12-22T22:20:00Z").unwrap().with_timezone(&Utc);
        let doge = KalshiMarket {
            ticker: "KXDOGED-26DEC2218-T0.1349999".into(),
            strike_type: "custom".into(),
            close_time: "2026-12-22T23:00:00Z".into(),
            yes_ask_dollars: "0.4100".into(),
            ..Default::default()
        };
        assert_eq!(near_money_soonest(std::slice::from_ref(&doge), now).unwrap().ticker, doge.ticker);
    }

    /// M2: a renamed ask field reads as "" through the defaulting types; such a
    /// listing must not be the pick, and none at all is a failure.
    #[test]
    fn a_listing_without_a_parsable_ask_is_never_picked() {
        let now = DateTime::parse_from_rfc3339("2026-12-22T15:20:00Z").unwrap().with_timezone(&Utc);
        let ms = vec![market("blank", "2026-12-22T16:00:00Z", ""), market("priced", "2026-12-22T16:00:00Z", "0.90")];
        assert_eq!(near_money_soonest(&ms, now).unwrap().ticker, "priced");
        assert!(near_money_soonest(&ms[..1], now).is_none());
    }

    #[test]
    fn ceil_to_steps_past_the_boundary() {
        let at = |s: &str| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc);
        assert_eq!(ceil_to(at("2026-12-22T15:20:00Z"), 3600), at("2026-12-22T16:00:00Z"));
        assert_eq!(ceil_to(at("2026-12-22T16:00:00Z"), 3600), at("2026-12-22T17:00:00Z"));
        assert_eq!(ceil_to(at("2026-12-22T15:20:00Z"), 900), at("2026-12-22T15:30:00Z"));
    }

    #[test]
    fn balance_is_never_a_canary_read() {
        assert!(!SIGNED_READS.contains(&"/portfolio/balance"));
    }
}
