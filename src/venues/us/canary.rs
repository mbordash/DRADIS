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

//! [E139] Polymarket US's drift probes: the public health route and crypto
//! search (through the engine's response types and pairing), and one signed
//! account read through the pinned SDK. See [`crate::canary`].
//!
//! No [`super::UsRetailVenue`] is built: `connect` starts the private fill feed
//! and owns the order routes. The SDK client made here is used for
//! `account().balances()` only, the read the engine's own auth probe makes.

use chrono::{DateTime, Utc};
use polymarket_us::PolymarketUsClient;

use super::auth::UsAuth;
use super::{markets, types, DEFAULT_BASE_URL, ENV_BASE_URL, GATEWAY_BASE_URL};
use crate::canary::{get_json, Check};

/// Every US probe.
pub async fn checks(http: &reqwest::Client, _now: DateTime<Utc>) -> Vec<Check> {
    let mut out = Vec::new();
    out.push(Check::of("us crypto search", format!("{GATEWAY_BASE_URL}/v1/search?query=<coin>&status=active"), search(http).await));

    let base = std::env::var(ENV_BASE_URL).unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
    // Public: needs no key, so a key problem does not read as an outage too.
    out.push(Check::of(
        "us health",
        format!("{base}/v1/health"),
        get_json(http, &format!("{base}/v1/health")).await.map(|v| format!("status {}", v["status"].as_str().unwrap_or("?"))),
    ));

    // The signed read the engine authenticates with at connect (balances:
    // the positions service is the flaky one, see `UsRetailVenue::connect`).
    let client = UsAuth::from_env()
        .map_err(|_| "the canary's Polymarket US key did not load (check POLYMARKET_US_KEY_ID and POLYMARKET_US_SECRET_KEY)".to_string())
        .and_then(|auth| {
            PolymarketUsClient::builder()
                .api_base_url(base.clone())
                .gateway_base_url(base.clone())
                .auth(auth)
                .build()
                .map_err(|e| format!("SDK client: {e}"))
        });
    let signed = match client {
        Ok(c) => c.account().balances().await.map(|b| format!("key accepted, {} balance rows", b.balances.len())).map_err(|e| e.to_string()),
        Err(e) => Err(e),
    };
    out.push(Check::of("us signed balances", "GET /v1/account/balances (signed)", signed));
    out
}

/// The crypto search discovery reads: every query answers and parses as the
/// engine's [`types::SearchResponse`], and the markets pair into at least one
/// tradeable pair.
async fn search(http: &reqwest::Client) -> Result<String, String> {
    let mut queries: Vec<String> = crate::helpers::coins::COINS.iter().map(|c| c.name.to_ascii_lowercase()).collect();
    queries.push("crypto".to_string());
    let mut all = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for q in &queries {
        let v = get_json(http, &format!("{GATEWAY_BASE_URL}/v1/search?query={q}&status=active&limit=100"))
            .await
            .map_err(|e| format!("query {q}: {e}"))?;
        let parsed: types::SearchResponse = serde_json::from_value(v).map_err(|e| format!("query {q}: no longer parses as SearchResponse: {e}"))?;
        for ev in parsed.events.into_iter().filter(|e| !e.closed) {
            all.extend(ev.markets.into_iter().filter(|m| !m.slug.is_empty() && seen.insert(m.slug.clone())));
        }
    }
    let raw = all.len();
    let pairs = markets::pair_markets(all);
    if pairs.is_empty() {
        return Err(format!("{} queries gave {raw} markets and no tradeable pair", queries.len()));
    }
    Ok(format!("{raw} markets, {} tradeable pairs", pairs.len()))
}
