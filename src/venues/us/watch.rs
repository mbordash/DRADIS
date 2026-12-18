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

//! [E130] Polymarket US strike ladders for `ctx.watch`. The gateway has no
//! event grouping this engine relies on, so a ladder is read off the crypto
//! listing: the coin's "above $X" markets that close at the ladder's close.
//! Where the venue lists none, the ladder is empty and the script reads `()`.

use std::sync::Arc;

use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::markets::{bare_symbol, UsMarketPair};
use super::UsRetailVenue;
use crate::venues::core::LadderListing;

/// The strike of an "above $X" question: the number after "above", with
/// any `$` and thousands commas (any size: `extract_strike_price` refuses
/// strikes under 100, which a low-priced coin's ladder is made of).
fn above_strike(question: &str) -> Option<Decimal> {
    let q = question.to_ascii_lowercase();
    let rest = &q[q.find("above")? + "above".len()..];
    let num: String = rest.trim_start().trim_start_matches('$')
        .chars().take_while(|c| c.is_ascii_digit() || *c == ',' || *c == '.').filter(|c| *c != ',').collect();
    Decimal::from_str(num.trim_end_matches('.')).ok().filter(|k| *k > Decimal::ZERO)
}

/// The rungs among `pairs` for `asset` closing at `close`.
pub(crate) fn ladder_from_pairs(pairs: &[UsMarketPair], asset: &str, close: DateTime<Utc>) -> Vec<LadderListing> {
    let Some(coin) = crate::helpers::coins::by_slug(asset) else { return Vec::new() };
    pairs.iter()
        .filter(|p| p.close_time == Some(close))
        // Whole-word coin match: a substring test reads "eth" in "whether".
        .filter(|p| crate::helpers::coins::detect_in_title(&p.question) == Some(coin.slug))
        .filter_map(|p| {
            let strike = above_strike(&p.question)?;
            Some(LadderListing {
                strike,
                yes_token: p.long.clone(),
                no_token: p.short.clone(),
                book_key: bare_symbol(p.long.as_str()).to_string(),
                yes_mid: None,
                volume: p.volume,
                condition_id: String::new(),
                market_name: p.question.clone(),
                is_neg_risk: false,
            })
        })
        .collect()
}

/// How long one crypto listing answers every coin's ladder: it is several
/// signed searches, and while the venue lists no ladders it would otherwise
/// be repeated per coin every few minutes.
const LISTING_TTL: std::time::Duration = std::time::Duration::from_secs(600);

/// The hourly "above" ladder for `asset` closing at `close`.
pub async fn hourly_ladder(venue: &UsRetailVenue, asset: &str, close: DateTime<Utc>) -> anyhow::Result<Vec<LadderListing>> {
    type Cached = Option<(std::time::Instant, Arc<Vec<UsMarketPair>>)>;
    static CACHE: tokio::sync::Mutex<Cached> = tokio::sync::Mutex::const_new(None);
    let mut cache = CACHE.lock().await;
    let pairs = match cache.as_ref() {
        Some((at, p)) if at.elapsed() < LISTING_TTL => Arc::clone(p),
        _ => {
            let p = Arc::new(venue.discover_crypto_markets_via_search().await?);
            *cache = Some((std::time::Instant::now(), Arc::clone(&p)));
            p
        }
    };
    drop(cache);
    Ok(ladder_from_pairs(&pairs, asset, close))
}

/// One market-data subscriber per rung (the venue's feed is per symbol).
/// Updates land in `book_clock` and the tape through the feed's handler; the
/// channel each subscriber also fills has no reader.
pub fn spawn_feed(venue: &Arc<UsRetailVenue>, rungs: &[LadderListing], cancel: CancellationToken) {
    for r in rungs {
        let empty: crate::state::PriceState = (
            rust_decimal::Decimal::ZERO, rust_decimal::Decimal::ZERO, rust_decimal::Decimal::ONE,
            rust_decimal::Decimal::ZERO, Utc::now(), rust_decimal::Decimal::ZERO, rust_decimal::Decimal::ZERO,
        );
        let (tx, _rx) = watch::channel(empty);
        super::ws::spawn_market_feed(venue.markets_ws_url(), r.book_key.clone(), venue.ws_auth(), tx, cancel.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::MarketId;

    fn pair(question: &str, close: DateTime<Utc>) -> UsMarketPair {
        UsMarketPair {
            slug: "s".into(), question: question.into(), category: "crypto".into(), market_type: String::new(),
            description: String::new(), long: MarketId::new(format!("{}#long", question.len())),
            short: MarketId::new(format!("{}#short", question.len())), close_time: Some(close), volume: 0.0,
            fee_coefficient: None,
        }
    }

    #[test]
    fn only_the_coins_above_markets_at_the_close_are_rungs() {
        let close = DateTime::parse_from_rfc3339("2026-12-18T03:00:00Z").unwrap().with_timezone(&Utc);
        let pairs = vec![
            pair("Will Bitcoin be above $87,000 at 10PM ET?", close),
            pair("Will Bitcoin be above $88,000 at 10PM ET?", close),
            pair("Bitcoin Up or Down 10PM ET", close),
            pair("Will Ethereum be above $3,000 at 10PM ET?", close),
            pair("Whether Bitcoin closes above $86,000 at 10PM ET", close),
            pair("Will Bitcoin be above $89,000 at 11PM ET?", close + chrono::Duration::hours(1)),
        ];
        let rungs = ladder_from_pairs(&pairs, "btc", close);
        let strikes: Vec<String> = rungs.iter().map(|r| r.strike.to_string()).collect();
        assert_eq!(strikes, vec!["87000", "88000", "86000"]);
        assert!(!rungs[0].book_key.contains('#'));
        let eth = ladder_from_pairs(&pairs, "eth", close);
        assert_eq!(eth.len(), 1, "\"whether\" is not Ethereum");
    }

    #[test]
    fn a_low_priced_coins_strike_is_read() {
        assert_eq!(above_strike("Will Dogecoin be above $0.225 at 10PM ET?"), Some(rust_decimal_macros::dec!(0.225)));
        assert_eq!(above_strike("XRP above 2.15?"), Some(rust_decimal_macros::dec!(2.15)));
        assert_eq!(above_strike("Bitcoin up or down"), None);
    }
}
