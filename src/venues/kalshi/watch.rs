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

//! [E130] Kalshi strike ladders for `ctx.watch`: the hourly "above" series of
//! a coin (`KXBTCD`, `KXETHD`, ...), one event per hour, read once per ladder
//! over the signed REST client and streamed on one WebSocket connection.

use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tokio_util::sync::CancellationToken;

use super::types::{fp, MarketsResponse};
use super::KalshiVenue;
use crate::venues::core::{LadderListing, MarketId};

/// The hourly "above" ladder for `asset` closing at `close`. Empty when the
/// coin has no Kalshi hourly series or the event is not listed.
pub async fn hourly_ladder(venue: &KalshiVenue, asset: &str, close: DateTime<Utc>) -> anyhow::Result<Vec<LadderListing>> {
    let Some(series) = crate::helpers::coins::by_slug(asset).map(|c| c.kalshi_hourly).filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    let ts = close.timestamp();
    let mut out = Vec::new();
    let mut cursor = String::new();
    for _page in 0..5 {
        let mut path = format!(
            "/markets?series_ticker={series}&status=open&min_close_ts={}&max_close_ts={}&limit=1000",
            ts - 1, ts + 1,
        );
        if !cursor.is_empty() {
            let enc: String = cursor.bytes().map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
                _ => format!("%{b:02X}"),
            }).collect();
            path.push_str(&format!("&cursor={enc}"));
        }
        let resp: MarketsResponse = venue.get_json(&path).await?;
        let n = resp.markets.len();
        venue.note_market_shards(&resp.markets);
        for m in &resp.markets {
            // "greater" is the "above $X" listing. Dogecoin's hourly series is
            // listed as "custom" with no strike fields, its threshold only in
            // the ticker (`KXDOGED-26DEC1723-T0.2249999`, "$0.225 or above",
            // B125); a `T` ticker is an above market either way.
            if m.close_time_utc() != Some(close) {
                continue;
            }
            let ticker_strike = m.ticker.rsplit('-').next().and_then(|t| t.strip_prefix('T'))
                .and_then(|t| Decimal::from_str(t).ok()).filter(|k| *k > Decimal::ZERO);
            let strike = match m.strike_type.as_str() {
                "greater" => m.floor_strike.and_then(|s| Decimal::from_str(&format!("{s}")).ok()).or(ticker_strike),
                "custom" => ticker_strike,
                _ => None,
            };
            let Some(strike) = strike else { continue };
            let mid = match (fp(&m.yes_bid_dollars), fp(&m.yes_ask_dollars)) {
                (Some(b), Some(a)) => crate::helpers::strike_ladder::ladder_yes_mid(
                    rust_decimal::prelude::ToPrimitive::to_f64(&b), rust_decimal::prelude::ToPrimitive::to_f64(&a)),
                _ => None,
            };
            out.push(LadderListing {
                strike,
                yes_token: MarketId::new(super::leg_id(&m.ticker, true)),
                no_token: MarketId::new(super::leg_id(&m.ticker, false)),
                book_key: m.ticker.clone(),
                yes_mid: mid,
                volume: fp(&m.volume_fp).and_then(|v| rust_decimal::prelude::ToPrimitive::to_f64(&v)).unwrap_or(0.0),
                condition_id: m.ticker.clone(),
                market_name: format!("{} above {}", asset.to_uppercase(), strike.normalize()),
                is_neg_risk: false,
            });
        }
        if resp.cursor.is_empty() || n == 0 {
            break;
        }
        cursor = resp.cursor;
    }
    Ok(out)
}

/// Stream the books of `rungs` on one authenticated connection. Updates land
/// in `book_clock` (and the tape) through the feed's handler; the hub the
/// feed also fills is this subscription's own and is dropped with it.
pub fn spawn_feed(venue: &Arc<KalshiVenue>, rungs: &[LadderListing], cancel: CancellationToken) {
    let tickers: Vec<String> = rungs.iter().map(|r| r.book_key.clone()).collect();
    super::ws::spawn_orderbook_feed(super::ws_url(), venue.auth.clone(), tickers, super::ws::new_book_hub(), cancel);
}
