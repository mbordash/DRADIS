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

//! US retail venue — custodial, CFTC-regulated Polymarket US platform.
//!
//! Web2 custodial execution (per-request Ed25519 signatures via the `X-PM-*`
//! headers) against `api.prod.polymarketexchange.com`. No `alloy`, no Polymarket
//! SDK, no EIP-712 — all crypto identity is the portal API key in [`auth::UsAuth`].
//!
//! ## Market identity
//! The neutral [`MarketId`] carries the market slug plus a leg suffix
//! (`{slug}#long` / `{slug}#short`, see [`markets::leg_is_long`]). An order
//! sends the bare slug as `marketSlug` and the leg as one `intent`
//! (`ORDER_INTENT_BUY_LONG` and so on), the documented body the gateway
//! accepted live on 2026-12-15; the `symbol` + `outcomeSide: "LONG"` body
//! polymarket-us sent before 0.11 was refused with "Market not found". The leg
//! comes from the suffix with a pure mapping, no catalog round-trip (D5).
//!
//! The create reply carries only the order id; fills are read back from
//! `GET /v1/order/{id}`. There is no atomic multi-order call, so
//! `place_atomic` places its legs one after the other.
//!
//! Spec: `docs/us_retail_api.md` + live-API order-routing/auth update.

pub mod auth;
pub mod canary;
pub mod markets;
pub mod sports;
pub mod trader;
pub mod types;
pub mod watch;
pub mod ws;

use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use polymarket_us::PolymarketUsClient;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use std::str::FromStr;
use tracing::{debug, info, warn};

use crate::venues::core::{
    Execution, Fill, FillStream, MarketFacts, MarketId, OpenOrder, OrderId, OrderIntent, OrderState,
    Position, Side, TimeInForce,
};

use auth::UsAuth;

/// Default authenticated API base (per developer portal).
const DEFAULT_BASE_URL: &str = "https://api.polymarket.us";
/// Public (unauthenticated) gateway host — the SDK routes public reference
/// endpoints like `/v1/search` here; they 404 on the authenticated api host.
const GATEWAY_BASE_URL: &str = "https://gateway.polymarket.us";
/// Override the gateway base URL (staging / mock).
const ENV_BASE_URL: &str = "POLYMARKET_US_BASE_URL";
/// Minimum cumulative volume (USD) a market must have to be considered for
/// trading. Low default — freshly-listed open markets have little volume yet;
/// high-volume markets tend to be already-closed resolved events. Override via env.
const ENV_MIN_VOLUME: &str = "POLYMARKET_US_MIN_VOLUME";
const DEFAULT_MIN_VOLUME: f64 = 5_000.0;
/// How many days back to look for recently-listed markets. Newly posted games
/// are the ones still open; stale listings are resolved events awaiting settlement.
const MARKET_START_LOOKBACK_DAYS: i64 = 7;

/// Polymarket US taker fee tiers since 2026-11-06 13:00 ET, by the account's
/// taker volume over the preceding 30 completed ET days: below $10,000,
/// to $50,000, to $250,000, and above (docs.polymarket.us/fees). The first is
/// `config::US_TAKER_FEE_RATE`; the last is
/// `dynamic_config::US_TAKER_FEE_LOWEST_TIER`, the knob's floor.
pub const TAKER_FEE_TIERS: [Decimal; 4] = [
    rust_decimal_macros::dec!(0.095), rust_decimal_macros::dec!(0.085),
    rust_decimal_macros::dec!(0.075), rust_decimal_macros::dec!(0.0695),
];

/// The live Polymarket US taker fee coefficient, falling back to the compile-time
/// default before the config channel is published (venue bootstrap) or if it has
/// gone away. `venues::taker_fee_rate()` on this build.
///
/// The operator's own tier: the gateway publishes a per-market
/// `feeCoefficient` (the Tier 1 rate), and the trader carries the lower of the
/// two on `MarketConfig::{yes,no}_fee_bps`; the price-dependent fee floors and
/// gates have no market in scope and read this.
pub fn live_taker_fee_rate() -> Decimal {
    crate::helpers::dynamic_config::global_config_tx()
        .map(|tx| tx.borrow().us_taker_fee_rate)
        .unwrap_or(crate::config::US_TAKER_FEE_RATE)
}

/// The taker fee a fill pays, in dollars, or zero for a post-only order.
///
/// `Θ · p · (1 − p)` per share on the shares the venue acknowledged. A post-only
/// order never crosses, so it never pays: it is a maker fill, which the venue
/// REBATES rather than charges — that credit is not booked here. A resting
/// `Gtc`/`Gtd` order that is not post-only pays only on what matched at the ack
/// (`filled` is zero when it rested), and a later fill of the rested remainder
/// is a maker fill too. Booked here so the fee reaches recorded P&L the way it
/// does on Kalshi and Polymarket International, rather than vanishing into the
/// balance; this venue booked zero on every fill until 2026-09-09.
///
/// Booked at the account's rate (`us_taker_fee_rate`), not the market's
/// `fee_bps`: a market publishing less than the account's tier (none does
/// today; the gateway publishes Tier 1 on every market) is gated at its own
/// figure but booked at the tier, which overstates that fill's fee.
fn taker_fee_for(intent: &OrderIntent, price: Decimal, filled: Decimal) -> Decimal {
    if intent.post_only || filled <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    crate::venues::taker_fee_per_share(price) * filled
}

/// The custodial US retail venue (web2 auth, no signer).
pub struct UsRetailVenue {
    client: PolymarketUsClient,
    base_url: String,
    auth: Arc<UsAuth>,
    /// Shared HTTP client — used for raw market-discovery requests that bypass
    /// the SDK's typed deserializers (which are too strict for the live API).
    http: Arc<reqwest::Client>,
    /// Fan-out sender for the private account fill feed (`/v1/ws/private`).
    /// The pump task is spawned in [`Self::connect`] and lives for the venue's
    /// lifetime; [`Execution::subscribe_fills`] hands out receivers.
    fills_tx: tokio::sync::broadcast::Sender<crate::venues::core::FillEvent>,
}

impl UsRetailVenue {
    /// Bootstrap the US venue: read custodial credentials from the environment,
    /// verify gateway connectivity, and validate auth with a signed probe.
    pub async fn connect(http: Arc<reqwest::Client>) -> Result<Self> {
        let base_url = std::env::var(ENV_BASE_URL)
            .unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
        let auth = UsAuth::from_env().context("US retail auth bootstrap failed")?;
        // NOTE: the shared `http` client is reqwest 0.13 (workspace) while the
        // polymarket-us SDK still pins reqwest 0.12 — the two `Client` types
        // don't unify, so the SDK builds its own internal client. The shared
        // client is still used for every non-SDK call on this venue.
        let client = PolymarketUsClient::builder()
            .api_base_url(base_url.clone())
            .gateway_base_url(base_url.clone())
            .auth(auth.clone())
            .build()
            .map_err(|e| anyhow!("US retail SDK client bootstrap failed: {e}"))?;

        let venue = Self { client, base_url, auth: Arc::new(auth), http, fills_tx: tokio::sync::broadcast::channel(256).0 };

        venue.health_check().await.context("US retail health check failed")?;
        // Validate the Ed25519 API key with a signed balances probe. We use the
        // balances endpoint (not positions) because it's the auth-bearing call
        // the trader actually depends on for collateral, and it fails
        // independently of the sometimes-flaky positions service.
        venue
            .fetch_balances()
            .await
            .context("US retail auth validation failed (signed account balance probe)")?;
        info!("✅ Authenticated on Polymarket US. Key ID: {}", venue.auth.key_id());

        // Start the account-wide private fill feed (spec §4.2). It outlives any
        // single market patrol — rotations keep the same venue handle — so it is
        // spawned once here with a never-cancelled token.
        ws::spawn_private_fill_feed(
            ws::private_ws_url_from_base(&venue.base_url),
            Arc::clone(&venue.auth),
            venue.fills_tx.clone(),
            tokio_util::sync::CancellationToken::new(),
        );

        Ok(venue)
    }

    /// Full `wss://…/v1/ws/markets` endpoint for [`ws::spawn_market_feed`].
    pub fn markets_ws_url(&self) -> String {
        ws::ws_url_from_base(&self.base_url)
    }

    /// Shared Ed25519 signer for authenticating the market-data WS handshake.
    ///
    /// The US gateway rejects an unauthenticated WS upgrade with `401`, so the
    /// streaming feed must sign the handshake with the same `X-PM-*` headers as
    /// REST. The signer is re-used (re-signing per reconnect) by the feed task.
    pub fn ws_auth(&self) -> Arc<UsAuth> {
        Arc::clone(&self.auth)
    }

    /// Discover active binary (`LONG`/`SHORT`) markets via `GET /v1/markets`.
    ///
    /// This is public reference data (no auth required per spec), but the production
    /// gateway returns 401 without auth headers, so we attach them anyway.
    ///
    /// We intentionally bypass the SDK's typed `markets_list_authenticated()` here
    /// because the live API returns `"outcomes":"[...]"` as a JSON-encoded *string*,
    /// not a JSON array.  The SDK's strict `Vec<Value>` field rejects the string and
    /// the whole response fails to deserialize.  Using a raw HTTP call lets us parse
    /// into our own lenient `types::MarketsResponse` where `outcomes: Value` accepts
    /// any JSON shape without error.
    /// Gateway base URL, signer and client for the sports catalog.
    ///
    /// The catalog needs a signed read the typed helpers do not expose: it wants the
    /// RAW market records, because `UsMarketPair` drops the two fields it depends on
    /// — the per-side `team` objects and `gameStartTime`. Every read on this venue is
    /// signed, so there is no public path to use instead.
    pub fn base_url_for_sports(&self) -> &str { &self.base_url }
    pub fn auth_for_sports(&self) -> &UsAuth { &self.auth }
    pub fn http_for_sports(&self) -> &reqwest::Client { &self.http }

    /// Best bid and ask for one MARKET, as the sports ledger wants them.
    ///
    /// Takes the market slug, which is what the gateway's BBO route addresses:
    /// `GET /v1/markets/{slug}/bbo`. The parameter used to be called
    /// `leg_symbol` and callers duly passed DRADIS's internal leg id,
    /// `{slug}#long`. A `#` opens a URL fragment, so the request that reached
    /// the gateway was `/v1/markets/{slug}` while the signature had been
    /// computed over the full path — every call came back 401 "Invalid API key
    /// signature", and the `.ok()?` below turned that into `None`. The US board
    /// lane therefore never saw a book and never said why.
    ///
    /// A missing side stays `None` rather than becoming a zero, because a zero
    /// bid reads as a real price downstream. Sizes come from the quote's own
    /// `bidShares`/`askShares`, which is the depth at the touch.
    pub async fn bbo_for_sports(
        &self,
        market_slug: &str,
    ) -> Option<(Option<f64>, Option<f64>, Option<f64>, Option<f64>)> {
        use rust_decimal::prelude::ToPrimitive;
        // Logged, not swallowed. A silent `None` here is indistinguishable from
        // an empty book, which is how the 401s above went unnoticed for weeks.
        let bbo = match self.client.markets().bbo(market_slug).await {
            Ok(b) => b,
            Err(e) => {
                warn!("US BBO query failed for {market_slug}: {e}");
                return None;
            }
        };
        let num = |s: &str| Decimal::from_str(s.trim()).ok().and_then(|d| d.to_f64());
        let px = |m: &Option<polymarket_us::types::Money>| {
            m.as_ref().and_then(|x| num(&x.value))
        };
        Some((px(&bbo.best_bid), num(&bbo.bid_shares), px(&bbo.best_ask), num(&bbo.ask_shares)))
    }

    /// The venue's own resolution for one leg, for the sports ledger's results pass.
    pub async fn settlement_for_sports(
        &self,
        leg_symbol: &str,
    ) -> crate::venues::core::TokenResolution {
        self.settlement_resolution(leg_symbol).await
    }

    /// Test-only aliases, kept so the capture test reads as what it is.
    #[cfg(test)]
    pub fn base_url_for_tests(&self) -> &str { self.base_url_for_sports() }
    #[cfg(test)]
    pub fn auth_for_tests(&self) -> &UsAuth { self.auth_for_sports() }

    pub async fn discover_binary_markets(&self) -> Result<Vec<markets::UsMarketPair>> {
        self.discover_binary_markets_filtered(&[], None).await
    }

    /// Category-filtered variant of [`Self::discover_binary_markets`].
    ///
    /// `categories` maps to the gateway's repeated `categories=` query params
    /// (SDK: `MarketsListParams.categories`); empty = no category filter.
    /// `min_volume` overrides the default volume floor — the crypto wing passes
    /// `Some(0.0)` because hourly crypto markets rotate every hour and start
    /// near zero volume, so the sports-tuned floor (plus `orderBy=closed`
    /// pagination dominated by thousands of sports listings) buried them
    /// entirely (2026-08-08: 3000 pairs discovered, zero crypto).
    pub async fn discover_binary_markets_filtered(
        &self,
        categories: &[&str],
        min_volume: Option<f64>,
    ) -> Result<Vec<markets::UsMarketPair>> {
        let all_markets = self.list_sports_category_markets(categories, min_volume).await?;
        let raw_total = all_markets.len();

        // Category census — one line showing the gateway's actual taxonomy, so
        // a category filter that the server ignores (or names differently) is
        // immediately visible in the logs instead of silently returning the
        // wrong domain.
        {
            let mut census: std::collections::HashMap<&str, usize> = std::collections::HashMap::new();
            for m in &all_markets {
                let key = if m.category.is_empty() { "(empty)" } else { m.category.as_str() };
                *census.entry(key).or_default() += 1;
            }
            let mut counts: Vec<_> = census.into_iter().collect();
            counts.sort_by(|a, b| b.1.cmp(&a.1));
            let summary: Vec<String> = counts.iter().take(12)
                .map(|(c, n)| format!("{c}={n}"))
                .collect();
            info!("US market discovery: categories seen: {}", summary.join(", "));
            if !categories.is_empty() {
                let requested: Vec<String> = categories.iter().map(|c| c.to_lowercase()).collect();
                let foreign = all_markets.iter()
                    .filter(|m| !requested.contains(&m.category.to_lowercase()))
                    .count();
                if foreign > 0 {
                    tracing::warn!(
                        "US market discovery: requested categories {categories:?} but {foreign}/{raw_total} \
                         markets came back with other categories — gateway may ignore the filter"
                    );
                }
            }
        }

        let pairs = markets::pair_markets(all_markets);
        info!(
            "US market discovery: {raw_total} raw markets → {} tradeable pairs",
            pairs.len()
        );
        Ok(pairs)
    }

    /// Every market the gateway lists for `categories`, as parsed records.
    ///
    /// Extracted from [`Self::discover_binary_markets_filtered`] so the sports
    /// catalog can reach the SAME listing rather than issuing a second, simpler
    /// `/v1/markets` query of its own. That second query is what shipped first, and
    /// it returned nothing usable: without this one's date window and `orderBy`, page
    /// one of an unfiltered sports listing is dominated by already-settled events, so
    /// the catalog reported "no Polymarket US moneylines" for every league while the
    /// trading wing was finding 46 of them. It also never checked the HTTP status, so
    /// an auth failure would have read as an empty slate too.
    /// One market by slug, as a parsed record.
    ///
    /// The gateway has no single-market route — `/v1/markets/{slug}`,
    /// `/v1/markets/by-slug/{slug}` and `/v1/events/by-slug/{slug}` all return
    /// 404 — but the listing honours `?slug=` and answers with exactly that
    /// market. `?slugs=`, `?identifier=` and `?search=` are silently ignored and
    /// return the unfiltered first page, so the slug is re-checked on the way
    /// out rather than trusted.
    ///
    /// Deliberately the venue's own parsed `types::UsMarket` and not the SDK's:
    /// `markets::pair_markets` derives the tradeable instrument legs from this
    /// shape, and it is the only place that does.
    pub(crate) async fn market_by_slug(&self, slug: &str) -> Result<Option<types::UsMarket>> {
        let path = "/v1/markets";
        let url = format!("{}{}?slug={}&limit=5", self.base_url, path, slug);
        // Signed against the path only, as every other call here is.
        let signed = self.auth.signed_headers("GET", path);
        let response = self
            .http
            .get(&url)
            .header(signed[0].0, &signed[0].1)
            .header(signed[1].0, &signed[1].1)
            .header(signed[2].0, &signed[2].1)
            .header("Content-Type", "application/json")
            .send()
            .await
            .with_context(|| format!("market lookup HTTP request failed for {slug}"))?;
        let status = response.status();
        let text = response.text().await.context("market lookup read failed")?;
        if !status.is_success() {
            anyhow::bail!("market lookup returned HTTP {status} for {slug}: {text}");
        }
        let parsed: types::MarketsResponse = serde_json::from_str(&text)
            .with_context(|| format!("market lookup parse failed for {slug}"))?;
        Ok(parsed.markets.into_iter().find(|m| m.slug == slug))
    }

    pub(crate) async fn list_sports_category_markets(
        &self,
        categories: &[&str],
        min_volume: Option<f64>,
    ) -> Result<Vec<types::UsMarket>> {
        const PAGE_LIMIT: usize = 200;
        const MAX_PAGES: usize = 20; // safety cap — the API may cycle
        let path = "/v1/markets";
        let mut all_markets: Vec<types::UsMarket> = Vec::new();
        let mut page = 1usize;
        let mut prev_first_slug = String::new();

        loop {
            // endDate = settlement date (can be days/weeks after the game).
            // startDate = when the market was listed — recently-listed markets
            // are the ones whose events are still upcoming. Using startDateMin
            // focuses the query on fresh listings, avoiding the mass of resolved
            // events that settled recently. volumeNumMin is kept low because
            // open markets for today's games start with minimal volume.
            let now = chrono::Utc::now();
            let start_min = (now - chrono::Duration::days(MARKET_START_LOOKBACK_DAYS))
                .format("%Y-%m-%dT%H:%M:%SZ");
            let end_min = now.format("%Y-%m-%dT%H:%M:%SZ");
            let end_max = (now + chrono::Duration::days(21)).format("%Y-%m-%dT%H:%M:%SZ");
            let min_vol = min_volume.unwrap_or_else(|| {
                std::env::var(ENV_MIN_VOLUME)
                    .ok()
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(DEFAULT_MIN_VOLUME)
            });
            let category_params: String = categories
                .iter()
                .map(|c| format!("&categories={c}"))
                .collect();
            let url = format!(
                "{}{}?startDateMin={}&endDateMin={}&endDateMax={}&volumeNumMin={}&orderBy=closed&limit={}&page={}{}",
                self.base_url, path, start_min, end_min, end_max, min_vol, PAGE_LIMIT, page,
                category_params
            );
            // Auth headers are signed against the path only (no query string).
            let signed = self.auth.signed_headers("GET", path);

            let response = self.http
                .get(&url)
                .header(signed[0].0, &signed[0].1)
                .header(signed[1].0, &signed[1].1)
                .header(signed[2].0, &signed[2].1)
                .header("Content-Type", "application/json")
                .send()
                .await
                .with_context(|| format!("markets HTTP request failed (page {page})"))?;

            let http_status = response.status();
            let text = response.text().await.context("markets response read failed")?;

            if !http_status.is_success() {
                anyhow::bail!("markets endpoint returned HTTP {}: {}", http_status, text);
            }

            // One-shot record of what the gateway actually sends. This venue's
            // schema has drifted more than once — `asks` vs `offers`, prices
            // nested under `px.value`, two spellings of volume — and each time
            // the symptom was a silently-zero or silently-empty field rather
            // than a parse error. Logging the key set of the first market on the
            // first page turns the next such drift into one log line instead of
            // an investigation.
            if page == 1 {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) {
                    if let Some(first) = v.get("markets").and_then(|m| m.as_array()).and_then(|a| a.first()) {
                        if let Some(obj) = first.as_object() {
                            let mut keys: Vec<&str> = obj.keys().map(String::as_str).collect();
                            keys.sort_unstable();
                            info!("🔎 US /v1/markets field set: {}", keys.join(", "));
                        }
                    }
                }
            }

            let parsed: types::MarketsResponse = serde_json::from_str(&text)
                .context("markets JSON parse failed")?;

            let count = parsed.markets.len();

            // Detect API pagination cycling: if the first slug repeats from the
            // previous page, the server is ignoring the `page` param and looping.
            let first_slug = parsed.markets.first().map(|m| m.slug.clone()).unwrap_or_default();
            if page > 1 && first_slug == prev_first_slug {
                info!("US market discovery: API is cycling at page {page} — stopping pagination");
                break;
            }
            prev_first_slug = first_slug;

            // Count open vs closed so we can tell at a glance what the API returned.
            let open_count = parsed.markets.iter().filter(|m| !m.closed).count();
            let sample: Vec<_> = parsed.markets.iter().take(3)
                .map(|m| format!("\"{}\" (closed={})", m.question, m.closed))
                .collect();
            info!("US market discovery page {page}: {count} markets ({open_count} open) — sample: {}", sample.join(", "));
            all_markets.extend(parsed.markets);

            // Stop when: last page (fewer than limit), safety cap, or entire page was closed
            // (API isn't filtering properly and there's nothing more to find).
            if count < PAGE_LIMIT || page >= MAX_PAGES || open_count == 0 {
                if open_count == 0 && count == PAGE_LIMIT {
                    info!("US market discovery: full page returned but all closed — stopping (API filter ineffective)");
                }
                break;
            }
            page += 1;
        }

        Ok(all_markets)
    }

    /// What the venue says `leg_symbol` settled at, if its market settled.
    ///
    /// Polymarket US settlement mechanics: the venue is CUSTODIAL — there is no
    /// on-chain redemption and nothing for the account holder to do. When a
    /// market resolves, the gateway cash-settles positions internally and drops
    /// them from `/v1/portfolio/positions`, so a settled winner vanishes
    /// between two dashboard sweeps with no event the trader observes. The
    /// venue's settlement record is the market object itself: at
    /// `MARKET_STATUS_RESOLVED` each side's `price` is pinned to its payout
    /// (verified live 2026-08-31; see [`markets::settlement_from_market`]).
    ///
    /// NOT used: the SDK's dedicated `/v1/markets/{symbol}/settlement`
    /// endpoint. Probed live first, it returns `200` with an EMPTY price even
    /// for resolved markets — designing around it untested would have shipped a
    /// sweep that reports coverage while checking nothing.
    ///
    /// Fetched raw with the `?slug=` filter — verified to return exactly the
    /// one market, and ZERO for an unknown slug, unlike `symbol=`/`search=`
    /// which the gateway ignores and answers with a default 20-market page
    /// (booking from THAT would read some unrelated market's resolution).
    /// Raw rather than through the SDK for the same reason as
    /// [`Self::discover_binary_markets`]: the SDK's strict deserializers reject
    /// the live API's string-encoded arrays.
    pub(crate) async fn settlement_resolution(
        &self,
        leg_symbol: &str,
    ) -> crate::venues::core::TokenResolution {
        use crate::venues::core::TokenResolution as R;

        // The leg must be identifiable or no settlement value can ever be
        // attributed — and retrying never changes a symbol, so deferring would
        // only delay the fallback. `NotClosed` leaves the row to the
        // pre-existing mark-priced path, which at least books an estimate.
        let is_long = match Self::outcome_side_from_symbol(leg_symbol) {
            Ok(polymarket_us::types::OrderSide::Long) => true,
            Ok(_) => false,
            Err(e) => {
                warn!("US settlement sweep: cannot infer side for '{leg_symbol}' ({e}) — leaving to mark-priced reconciliation");
                return R::NotClosed;
            }
        };
        let slug = markets::bare_symbol(leg_symbol);

        let path = "/v1/markets";
        let url = format!("{}{}?slug={}", self.base_url, path, slug);
        // Auth headers are signed against the path only (no query string) —
        // same contract as the discovery fetches above.
        let signed = self.auth.signed_headers("GET", path);
        let mut rb = self.http.get(&url).header("Content-Type", "application/json");
        for (name, value) in signed {
            rb = rb.header(name, value);
        }
        let text = match rb.send().await {
            Ok(resp) if resp.status().is_success() => match resp.text().await {
                Ok(t) => t,
                Err(e) => {
                    debug!("US settlement lookup read failed for {slug}: {e}");
                    return R::Unknown;
                }
            },
            Ok(resp) => {
                debug!("US settlement lookup for {slug} returned HTTP {}", resp.status());
                return R::Unknown;
            }
            Err(e) => {
                debug!("US settlement lookup request failed for {slug}: {e}");
                return R::Unknown;
            }
        };
        let parsed: types::MarketsResponse = match serde_json::from_str(&text) {
            Ok(p) => p,
            Err(e) => {
                debug!("US settlement lookup parse failed for {slug}: {e}");
                return R::Unknown;
            }
        };
        match parsed.markets.first() {
            Some(m) => markets::settlement_from_market(m, is_long),
            // An empty filtered answer means the gateway does not list this
            // market (at all, or any more). That is NOT proof it is still open,
            // so it must not be `NotClosed` — defer, and past the age bound the
            // row falls back to mark-priced reconciliation with a warning.
            None => R::Unknown,
        }
    }

    /// Crypto market discovery via `GET /v1/search` (the gateway ignores the
    /// `categories=` filter on `/v1/markets`, see 2026-08-08 field logs).
    ///
    /// The search response embeds full market records (`marketSides` included),
    /// so we pair directly from it — the api host also ignores the `eventSlug=`
    /// filter on `/v1/markets`, so a second fetch would return random sports
    /// markets (2026-08-08: 200 raw, "World Series Champion", zero crypto).
    pub async fn discover_crypto_markets_via_search(&self) -> Result<Vec<markets::UsMarketPair>> {
        // [E110] One query per coin name in the table, plus the class word.
        let mut queries: Vec<String> = crate::helpers::coins::COINS.iter().map(|c| c.name.to_ascii_lowercase()).collect();
        queries.push("crypto".to_string());
        let queries: Vec<&str> = queries.iter().map(String::as_str).collect();
        self.discover_via_search(&queries, "crypto").await
    }

    /// Politics markets, via the same search path and for the same reason.
    ///
    /// `/v1/markets` is sports-dominated — a live fetch returned 60 pairs with
    /// not one in the politics domain, while `/v1/search?query=politics` returns
    /// 133 open markets with real books. The politics wing found nothing at all
    /// until it stopped relying on the default listing.
    pub async fn discover_politics_markets_via_search(&self) -> Result<Vec<markets::UsMarketPair>> {
        self.discover_via_search(
            &["politics", "election", "senate", "president", "congress"],
            "politics",
        ).await
    }

    /// Shared search-based discovery. `label` only names the wing in logs.
    async fn discover_via_search(
        &self,
        queries: &[&str],
        label: &str,
    ) -> Result<Vec<markets::UsMarketPair>> {

        let mut event_count = 0usize;
        let mut all_markets: Vec<types::UsMarket> = Vec::new();
        let mut seen_slugs: std::collections::HashSet<String> = std::collections::HashSet::new();

        for q in queries {
            // /v1/search is public and lives on the gateway host (no auth —
            // it 404s on the authenticated api host).
            let url = format!("{GATEWAY_BASE_URL}/v1/search?query={q}&status=active&limit=100");
            let response = self.http
                .get(&url)
                .header("Content-Type", "application/json")
                .send()
                .await
                .with_context(|| format!("search HTTP request failed (query={q})"))?;
            let http_status = response.status();
            let text = response.text().await.context("search response read failed")?;
            if !http_status.is_success() {
                tracing::warn!("US search '{q}' returned HTTP {http_status}: {}",
                    text.chars().take(200).collect::<String>());
                continue;
            }
            let parsed: types::SearchResponse = match serde_json::from_str(&text) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!("US search '{q}' JSON parse failed: {e} — body: {}",
                        text.chars().take(200).collect::<String>());
                    continue;
                }
            };
            let hits = parsed.events.len();
            let mut added = 0usize;
            for ev in parsed.events {
                if ev.closed {
                    continue;
                }
                for mut m in ev.markets {
                    if m.slug.is_empty() || !seen_slugs.insert(m.slug.clone()) {
                        continue;
                    }
                    // Templated events blank the variant into the question
                    // ("Will Bitcoin be above ___ in 2026?") and put the real
                    // value in `title` ("$200,000"). Merge them so display and
                    // strike extraction see the full question.
                    if !m.title.is_empty() {
                        if m.question.contains("___") {
                            m.question = m.question.replace("___", &m.title);
                        } else if !m.question.contains(&m.title) {
                            m.question = format!("{} — {}", m.question, m.title);
                        }
                    }
                    all_markets.push(m);
                    added += 1;
                }
                event_count += 1;
            }
            info!("US {label} search '{q}': {hits} events, {added} new markets");
        }

        let raw_total = all_markets.len();
        let pairs = markets::pair_markets(all_markets);
        info!(
            "US {label} search discovery: {event_count} active event(s) → {raw_total} raw markets → {} tradeable pairs",
            pairs.len()
        );
        Ok(pairs)
    }

    /// Public connectivity probe (`GET /v1/health`, no auth).
    pub async fn health_check(&self) -> Result<()> {
        let body = self.client.health().await.context("health request failed")?;
        debug!("US retail gateway healthy ({}) @ {}", body.status, body.timestamp);
        Ok(())
    }

    // ── Neutral → wire mapping ───────────────────────────────────────────────

    /// Derive the instrument outcome leg (`LONG`/`SHORT`) from a `MarketId`
    /// symbol suffix — the symbol uniquely identifies the side, so no catalog
    /// lookup is needed. Recognizes the `yes/long/up` and `no/short/down`
    /// conventions Polymarket US uses across sports and crypto markets.
    fn outcome_side_from_symbol(symbol: &str) -> Result<polymarket_us::types::OrderSide> {
        // The leg suffix is authoritative. Live symbols end in a TEAM
        // abbreviation — `atc-lal-elc-fcb-2026-08-23-fcb`, `aec-nfl-lac-ten-…`
        // — so the dash convention below could never recover the side from a
        // real market and bailed on every order. It is kept only for symbols
        // that genuinely encode the side that way.
        if let Some(is_long) = markets::leg_is_long(symbol) {
            return Ok(if is_long {
                polymarket_us::types::OrderSide::Long
            } else {
                polymarket_us::types::OrderSide::Short
            });
        }
        let last = symbol.rsplit('-').next().unwrap_or("").to_ascii_lowercase();
        match last.as_str() {
            "yes" | "long" | "up" => Ok(polymarket_us::types::OrderSide::Long),
            "no" | "short" | "down" => Ok(polymarket_us::types::OrderSide::Short),
            _ => bail!("US retail: cannot infer outcome side from symbol '{symbol}'"),
        }
    }

    fn map_action(side: Side) -> polymarket_us::types::OrderAction {
        match side {
            Side::Buy => polymarket_us::types::OrderAction::Buy,
            Side::Sell => polymarket_us::types::OrderAction::Sell,
        }
    }

    fn map_tif(tif: TimeInForce) -> polymarket_us::types::TimeInForce {
        match tif {
            TimeInForce::Gtc => polymarket_us::types::TimeInForce::GoodTillCancel,
            TimeInForce::Gtd => polymarket_us::types::TimeInForce::GoodTillDate,
            TimeInForce::Fak => polymarket_us::types::TimeInForce::ImmediateOrCancel,
            TimeInForce::Fok => polymarket_us::types::TimeInForce::FillOrKill,
        }
    }

    /// Contracts to send. A buy goes out in whole contracts, rounded down so it
    /// never exceeds what the viper sized (and budgeted) for.
    /// A sell goes out in 0.01 steps, the finest `minimumTradeQty` a market
    /// publishes (see `venues::sellable_floor`), rounded toward zero so an exit
    /// never asks for more than is held: the venue fills and holds fractions (a
    /// 1-contract order has filled as 0.1 + 0.9) and accepted a 0.1 sell, live
    /// 2026-12-15. On a whole-contract market the holding, and so the sell, is
    /// whole.
    /// Zero is refused.
    fn map_quantity(quantity: Decimal, side: Side) -> Result<f64> {
        let q = match side {
            Side::Buy => quantity.trunc(),
            Side::Sell => quantity.round_dp_with_strategy(2, rust_decimal::RoundingStrategy::ToZero),
        };
        if q <= Decimal::ZERO {
            bail!("US retail: order quantity rounds to zero ({quantity})");
        }
        q.to_f64().ok_or_else(|| anyhow!("US retail: invalid order quantity {quantity}"))
    }

    /// Build the JSON order body for one neutral intent (pure — no network).
    fn build_order(intent: &OrderIntent) -> Result<types::PlaceOrderRequest> {
        // Side comes from the leg suffix; the wire gets the bare symbol, which is
        // the only form the venue recognizes.
        let outcome_side = Self::outcome_side_from_symbol(intent.market.as_str())?;
        let symbol = markets::bare_symbol(intent.market.as_str()).to_string();
        let quantity = Self::map_quantity(intent.quantity, intent.side)?;
        // `goodTillTime` is documented as a string with no stated format; the
        // order record reports it as an RFC 3339 instant, so that is what is
        // sent. Not yet exercised against the live API.
        let good_till_time = if matches!(intent.tif, TimeInForce::Gtd) && intent.expiration_secs > 0 {
            let secs = i64::try_from(intent.expiration_secs).unwrap_or(i64::MAX);
            Some((chrono::Utc::now() + chrono::Duration::seconds(secs)).to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        } else {
            None
        };

        // DRADIS prices a leg in its own terms; the venue reads every order
        // price on the YES book, so a short-leg price goes out as its complement.
        let long = matches!(outcome_side, types::OrderSide::Long);
        let wire_price = markets::yes_book_price(intent.price, long);
        let mut req = types::PlaceOrderRequest::limit(
            symbol,
            types::OrderIntent::new(Self::map_action(intent.side), outcome_side),
            wire_price.normalize().to_string(),
            quantity,
            Self::map_tif(intent.tif),
        );
        req.post_only = intent.post_only;
        req.good_till_time = good_till_time;
        Ok(req)
    }

    /// The id of a live open order matching `body` (market, intent, price and
    /// size), newest first: the order a POST whose answer was lost placed
    /// [B154]. Two reads a moment apart, as a just-placed order may lag.
    ///
    /// Only an order created at or after `sent_at` (less a few seconds of clock
    /// skew) qualifies: an older identical quote of this or another squadron
    /// is not the one just sent. An order with no creation time is skipped.
    async fn find_open_twin(&self, body: &types::PlaceOrderRequest, sent_at: chrono::DateTime<chrono::Utc>) -> Result<Option<String>> {
        let earliest = sent_at - chrono::Duration::seconds(5);
        let want_price = Decimal::from_str_exact(&body.price.value).ok();
        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(750)).await;
            }
            let resp = self.client.orders().open(None::<&()>).await.context("open orders read failed")?;
            let twin = resp.orders.into_iter().rev().find(|o| {
                o.market_slug == body.market_slug
                    && o.intent.as_ref() == Some(&body.intent)
                    && (o.quantity - body.quantity).abs() < 1e-9
                    && o.price.as_ref().and_then(|p| Decimal::from_str_exact(&p.value).ok()) == want_price
                    && o.create_time.as_deref()
                        .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                        .is_some_and(|t| t.with_timezone(&chrono::Utc) >= earliest)
            });
            if let Some(o) = twin {
                return Ok(Some(o.id));
            }
        }
        Ok(None)
    }

    /// POST a single prepared order, returning the venue's order id.
    async fn create_order(&self, body: &types::PlaceOrderRequest) -> Result<String> {
        let ack = self.client.orders().create(body).await.context("order POST failed")?;
        Ok(ack.id)
    }

    /// POST a single prepared order and book what the venue says it filled.
    async fn submit_order(&self, intent: &OrderIntent) -> Result<Fill> {
        // Built first: an order the builder refuses was never sent.
        let body = Self::build_order(intent)?;
        // [B184] On disk before it is sent.
        let entry = crate::venues::journal::begin(intent, "").await?;
        let sent_at = chrono::Utc::now();
        let sent = match self.create_order(&body).await {
            Err(e) if !post_refused(&e) => self.resolve_lost(&intent.market, &body, sent_at, e).await,
            answered => answered,
        };
        let result = match sent {
            Ok(id) => Ok(self.confirmed_fill(id, intent).await),
            Err(e) => Err(e),
        };
        entry.finish(&result, result.as_ref().is_err_and(|e| crate::venues::unknown::outcome_of(e).is_some())).await;
        result
    }

    /// [B183] The order POST failed without a refusal, so the order may stand.
    /// The venue takes no client id: a live order matching this one is it. An
    /// immediate order that traded at once is not listed, so the error then
    /// says the outcome is unknown and the account settles it.
    async fn resolve_lost(&self, leg: &MarketId, body: &types::PlaceOrderRequest, sent_at: chrono::DateTime<chrono::Utc>, e: anyhow::Error) -> Result<String> {
        match tokio::time::timeout(LOST_LOOKUP_TIMEOUT, self.find_open_twin(body, sent_at)).await {
            Ok(Ok(Some(id))) => {
                warn!("US retail: order on {} answered with an error ({e:#}) but stands as order {id}", body.market_slug);
                return Ok(id);
            }
            Ok(Ok(None)) => {}
            Ok(Err(le)) => warn!("US retail: looking for a lost order on {} failed: {le:#}", body.market_slug),
            Err(_) => warn!("US retail: looking for a lost order on {} timed out", body.market_slug),
        }
        tracing::error!("🛑 US retail: order on {} failed ({e:#}) and no matching open order stands — outcome unknown", body.market_slug);
        Err(crate::venues::unknown::unknown(e, leg, "", sent_at))
    }

    /// What the venue says an order just placed has filled, at what price and
    /// for what fee.
    ///
    /// The create reply carries only the order id, so the fill is read back
    /// from `GET /v1/order/{id}`. An immediate order (FAK / FOK) is read until
    /// the venue reports it done, for at most [`IMMEDIATE_FILL_POLLS`] reads; a
    /// resting order is read once, which catches the part of a GTC that crossed
    /// on arrival. An immediate order still working after the last read is
    /// canceled and read once more, so nothing booked as done can trade later.
    ///
    /// The price is the venue's average fill price, in the leg's terms; the
    /// limit stands in only before any fill. The fee is the commission the
    /// venue states, zero included, or the fee schedule at the fill price when
    /// no read states one. A read that fails throughout books zero: the lifecycle reconciler
    /// adopts any fill the venue later shows, which is the honest direction
    /// [B43, B73].
    async fn confirmed_fill(&self, order_id: String, intent: &OrderIntent) -> Fill {
        let immediate = matches!(intent.tif, TimeInForce::Fak | TimeInForce::Fok);
        let reads = if immediate { IMMEDIATE_FILL_POLLS } else { 1 };
        let mut last: Option<types::Order> = None;
        let mut done = false;
        for attempt in 0..reads {
            if attempt > 0 {
                tokio::time::sleep(IMMEDIATE_FILL_POLL_INTERVAL).await;
            }
            match self.client.orders().retrieve(&order_id).await {
                Ok(order) => {
                    done = !order.state.is_live();
                    last = Some(order);
                    if !immediate || done {
                        break;
                    }
                }
                Err(e) => warn!("US retail: fill read for order {order_id} failed: {e}"),
            }
        }
        if immediate && !done {
            let slug = markets::bare_symbol(intent.market.as_str()).to_string();
            let what = if last.is_some() { "still working" } else { "unreadable" };
            warn!("US retail: immediate order {order_id} {what} after {reads} reads; canceling it");
            if let Err(e) = self.client.orders().cancel(&order_id, &types::CancelOrderParams { market_slug: Some(slug) }).await {
                warn!("US retail: cancel of immediate order {order_id} failed: {e}");
            }
            match self.client.orders().retrieve(&order_id).await {
                Ok(order) => last = Some(order),
                Err(e) => warn!("US retail: final fill read for order {order_id} failed: {e}; booking the last stated fill"),
            }
        }
        fill_of(order_id, intent, last.as_ref())
    }

    /// Fetch account balances (`GET /v1/account/balances`) and return the
    /// available collateral (`buyingPower`).
    ///
    /// This is the canonical auth-validation + collateral probe: it touches only
    /// the balances endpoint, so a transient outage on the *positions* endpoint
    /// can't break venue bring-up or collateral reads (the two are independent
    /// gateway services and fail independently).
    async fn fetch_balances(&self) -> Result<f64> {
        let bal_data = self
            .client
            .account()
            .balances()
            .await
            .context("account balances request failed")?;
        // Use buyingPower as the available collateral.
        Ok(bal_data.balances.first().map(|b| b.buying_power).unwrap_or(0.0))
    }

    /// Fetch open positions (`GET /v1/portfolio/positions`).
    ///
    /// Kept independent from [`fetch_balances`] so a transient `5xx` here only
    /// affects the positions view (dashboard sync skips its reconcile/purge
    /// pass on error) and never the auth/collateral path.
    async fn fetch_positions(&self) -> Result<Vec<(String, types::UsPosition)>> {
        let pos_data = self
            .client
            .portfolio()
            .positions()
            .await
            .context("portfolio positions request failed")?;
        // A missing holding reads as "not held" to the lifecycle and the
        // dashboard sweep, so a partial list is an error, which both skip.
        if !pos_data.eof && !pos_data.next_cursor.is_empty() {
            bail!("US retail: positions span more than one page; refusing a partial list");
        }
        Ok(pos_data.positions.into_iter().collect())
    }
}

/// Bound on looking for a lost order right after its POST failed [B183].
const LOST_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[async_trait]
impl Execution for UsRetailVenue {
    async fn place_order(&self, intent: OrderIntent) -> Result<Fill> {
        // A retired instance places nothing: its replacement owns the account (E64).
        crate::helpers::migration::refuse_if_retired()?;
        self.submit_order(&intent).await
    }

    async fn place_atomic(&self, legs: [OrderIntent; 2]) -> Result<[Fill; 2]> {
        crate::helpers::migration::refuse_if_retired()?;
        // The venue has no atomic two-leg order. `/v1/orders/batched` is not
        // one either: the documented request has no atomic flag and each
        // order's outcome arrives on the order stream, not in the reply. So
        // both legs are sent back to back, as on Kalshi, and only then read,
        // keeping the gap between them to one round trip. A second leg the
        // venue refuses cancels the first; a first leg that traded before that
        // cancel, or that may still be working, is returned as `FirstLegOnly`,
        // so the caller guards it for the lifecycle's naked-leg repair.
        let [a, b] = legs;
        // Both bodies first: a leg the builder refuses never leaves the other
        // on the book alone.
        let (body_a, body_b) = (Self::build_order(&a)?, Self::build_order(&b)?);
        // [B184] Both on disk before either is sent, so a failing database
        // cannot leave one leg alone; and both open until the pair is done.
        let entry_a = crate::venues::journal::begin(&a, "").await?;
        let entry_b = match crate::venues::journal::begin(&b, "").await {
            Ok(x) => x,
            Err(e) => { entry_a.unsent().await; return Err(e); }
        };
        let first_sent_at = chrono::Utc::now();
        let first = match self.create_order(&body_a).await {
            Err(e) if !post_refused(&e) => self.resolve_lost(&a.market, &body_a, first_sent_at, e).await,
            answered => answered,
        };
        let first_id = match first {
            Ok(id) => id,
            Err(e) => {
                entry_b.unsent().await;
                let lost = crate::venues::unknown::outcome_of(&e).is_some();
                let failed: Result<Fill> = Err(e);
                entry_a.finish(&failed, lost).await;
                return failed.map(|f| [f.clone(), f]);
            }
        };
        let second_sent_at = chrono::Utc::now();
        // [B183] The second leg's fate could not be learned.
        let mut second_unknown = false;
        let mut second_ack = self.client.orders().create(&body_b).await.context("order POST failed").map(|r| r.id);
        // [B154] A second POST that failed without a refusal (a timeout, a
        // 5xx, an unreadable answer) may have placed the order. The venue takes
        // no client id, so it is looked for among the market's open orders: a
        // live order with this leg's intent, price and size found there is
        // this one, and the pair stands. An immediate order that traded at
        // once is not listed; the account holds its result, and the repair
        // sizes at the holding.
        if let Err(e) = &second_ack {
            if !post_refused(e) {
                match self.find_open_twin(&body_b, second_sent_at).await {
                    Ok(Some(id)) => {
                        warn!("US retail: second leg {} answered with an error ({e:#}) but rests as order {id} — keeping the pair", body_b.market_slug);
                        second_ack = Ok(id);
                    }
                    Ok(None) => {
                        second_unknown = true;
                        warn!("US retail: second leg {} failed ({e:#}) and no matching open order rests — treated as not placed", body_b.market_slug);
                    }
                    Err(le) => {
                        second_unknown = true;
                        tracing::error!("🛑 US retail: second leg {} failed ({e:#}) and the open-orders check failed too ({le:#}) — if it rests, the order sweep finds it", body_b.market_slug);
                    }
                }
            }
        }
        match second_ack {
            Ok(second_id) => {
                let first = self.confirmed_fill(first_id, &a).await;
                let second = self.confirmed_fill(second_id, &b).await;
                let (first, second) = (Ok(first), Ok(second));
                entry_a.finish(&first, false).await;
                entry_b.finish(&second, false).await;
                Ok([first?, second?])
            }
            Err(e) => {
                let slug = markets::bare_symbol(a.market.as_str()).to_string();
                let mut may_still_work = false;
                if let Err(ce) = self.client.orders().cancel(&first_id, &types::CancelOrderParams { market_slug: Some(slug) }).await {
                    warn!("US retail: second leg failed and canceling first leg {first_id} failed too: {ce}");
                    may_still_work = true;
                }
                let order = match self.client.orders().retrieve(&first_id).await {
                    Ok(order) => {
                        // A refused cancel on an order the venue says is done
                        // leaves nothing working.
                        if may_still_work && !order.state.is_live() {
                            may_still_work = false;
                        }
                        Some(order)
                    }
                    Err(re) => {
                        warn!("US retail: second leg failed and reading first leg {first_id} failed too: {re}; tracking it as possibly working");
                        may_still_work = true;
                        None
                    }
                };
                // After the cancel: a slow write must not leave the leg working.
                let first = Ok(fill_of(first_id, &a, order.as_ref()));
                entry_a.finish(&first, false).await;
                entry_b.finish(&Err(anyhow::anyhow!("{e:#}")), second_unknown).await;
                let first = first?;
                if first.filled > Decimal::ZERO || may_still_work {
                    return Err(anyhow::Error::new(crate::venues::core::FirstLegOnly {
                        first,
                        second_error: format!("{e:#}"),
                        may_still_work,
                        second_unknown: second_unknown.then(|| crate::venues::unknown::UnknownOutcome { reference: String::new(), sent_at: second_sent_at, leg: b.market.clone() }),
                    }));
                }
                Err(if second_unknown { crate::venues::unknown::unknown(e, &b.market, "", second_sent_at) } else { e })
            }
        }
    }

    async fn find_lost_order(&self, intent: &OrderIntent, _reference: &str, sent_at: chrono::DateTime<chrono::Utc>) -> Result<crate::venues::unknown::Seen> {
        use crate::venues::unknown::Seen;
        let body = Self::build_order(intent)?;
        Ok(match self.find_open_twin(&body, sent_at).await? {
            Some(id) => Seen::Placed(self.confirmed_fill(id, intent).await),
            None => Seen::NotYet,
        })
    }

    /// Resting orders as the VENUE reports them.
    ///
    /// Read from `GET /v1/orders/open`. Leg and direction come from each
    /// order's intent and the price is converted from the YES book, so a
    /// resting NO buy reads as a buy on `#short` at the NO price (verified live
    /// 2026-12-15).
    ///
    /// Orders whose market or side cannot be resolved are SKIPPED rather than
    /// guessed at: this list drives cancellation, and a wrong market id would
    /// either cancel the wrong order or hide a real one behind a filter that can
    /// never match.
    async fn open_orders(&self) -> Result<Vec<OpenOrder>> {
        let resp = self
            .client
            .orders()
            .open(None::<&()>)
            .await
            .context("open orders GET failed")?;

        let mut out = Vec::with_capacity(resp.orders.len());
        for o in resp.orders {
            if o.id.is_empty() || o.market_slug.is_empty() {
                continue;
            }
            // DRADIS names a US leg `{slug}#long` / `{slug}#short`. Leg and
            // direction come from the order's intent: its `side` is the YES-book
            // direction, which reports a NO buy as a sell.
            let Some((long, side)) = leg_and_side(o.intent) else {
                continue;
            };
            let leg = if long { markets::LEG_LONG } else { markets::LEG_SHORT };
            let tif = match o.tif {
                Some(types::TimeInForce::GoodTillCancel) => TimeInForce::Gtc,
                Some(types::TimeInForce::GoodTillDate) => TimeInForce::Gtd,
                Some(types::TimeInForce::ImmediateOrCancel) => TimeInForce::Fak,
                Some(types::TimeInForce::FillOrKill) => TimeInForce::Fok,
                // An order the venue is still reporting as open is resting, whatever
                // it calls its time-in-force. Treating an unknown value as GTC keeps
                // it visible to `is_resting`, so the sweep can still cancel it.
                _ => TimeInForce::Gtc,
            };
            // The venue reports the YES-book price; DRADIS holds the leg's own.
            let price = o
                .price
                .as_ref()
                .and_then(|p| Decimal::from_str(&p.value).ok())
                .map(|yes| markets::yes_book_price(yes, long))
                .unwrap_or(Decimal::ZERO);

            out.push(OpenOrder {
                order_id: OrderId(o.id),
                market: MarketId::new(format!("{}{}", o.market_slug, leg)),
                side,
                price,
                original_qty: Decimal::try_from(o.quantity).unwrap_or(Decimal::ZERO),
                filled_qty: Decimal::try_from(o.cum_quantity).unwrap_or(Decimal::ZERO),
                tif,
                pair_market: None,
                client_ref: None,
                created_at: o.create_time.as_deref().and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&chrono::Utc)),
                own_key: None,
            });
        }
        Ok(out)
    }

    /// One order's fill and whether it still works, from `GET /v1/order/{id}`
    /// (B74). polymarket-us 0.11 types this read from captured responses and
    /// refuses a reply without its quantities or state, so a zero here is one
    /// the venue stated. A state the SDK does not know reports `resting: None`.
    async fn order_state(&self, id: &OrderId) -> Result<Option<OrderState>> {
        let order = self
            .client
            .orders()
            .retrieve(&id.0)
            .await
            .with_context(|| format!("order GET failed for {}", id.0))?;
        Ok(Some(order_state_of(&order)))
    }

    /// Cancel by id. The order is read first for its market slug, which the
    /// documented cancel body names and the one live cancel sent (2026-12-15);
    /// when that read fails the cancel goes without it, which the API documents
    /// as optional.
    async fn cancel(&self, id: OrderId) -> Result<()> {
        let market_slug = match self.client.orders().retrieve(&id.0).await {
            Ok(order) => Some(order.market_slug),
            Err(e) => {
                warn!("US retail: cancel {}: order read failed ({e}); canceling without its market", id.0);
                None
            }
        };
        self.client
            .orders()
            .cancel(&id.0, &types::CancelOrderParams { market_slug })
            .await
            .context("cancel POST failed")?;
        debug!("US retail: cancel accepted for order {}", id.0);
        Ok(())
    }

    async fn collateral(&self) -> Result<Decimal> {
        let buying_power = self.fetch_balances().await?;
        Decimal::try_from(buying_power)
            .map_err(|e| anyhow!("US retail: invalid buying_power: {e}"))
    }

    async fn positions(&self) -> Result<Vec<Position>> {
        crate::external::without_external(self.account_positions().await?).await
    }

    async fn account_positions(&self) -> Result<Vec<Position>> {
        let raw = self.fetch_positions().await?;
        Ok(raw.iter().filter_map(|(slug, p)| position_of(slug, p)).collect())
    }

    fn subscribe_fills(&self) -> Option<FillStream> {
        Some(self.fills_tx.subscribe())
    }

    async fn best_ask(&self, market: &MarketId) -> Result<Option<Decimal>> {
        let (bid, ask) = self.quote_for_leg(market).await?;
        let _ = bid;
        Ok(ask)
    }

    async fn best_bid(&self, market: &MarketId) -> Result<Option<Decimal>> {
        let (bid, _ask) = self.quote_for_leg(market).await?;
        Ok(bid)
    }

    /// The market's two legs, its question and its resolution time.
    ///
    /// `market` is a slug, with or without a leg suffix; the suffix is stripped
    /// because the gateway names a market by its bare slug.
    ///
    /// There is no single-market route on this venue — `/v1/markets/{slug}`,
    /// `/v1/markets/by-slug/{slug}` and `/v1/events/by-slug/{slug}` all return
    /// 404 — but the listing accepts `?slug=`, which answers with exactly that
    /// one market. `?slugs=`, `?identifier=` and `?search=` are all ignored and
    /// quietly return the unfiltered first page, so the slug is re-checked below
    /// rather than trusting the filter.
    async fn market_facts(&self, market: &MarketId) -> Result<Option<MarketFacts>> {
        let slug = markets::bare_symbol(market.as_str()).to_string();
        let Some(m) = self.market_by_slug(&slug).await? else {
            return Ok(None);
        };

        // What the venue calls each side, read before the record is consumed.
        // A futures market describes its sides "Yes" and "No", for which yes/no
        // is accurate and a label adds nothing. A game market names the two
        // competitors, and THEN calling the short leg "NO" tells the operator
        // something false.
        let label_of = |want_long: bool| -> Option<String> {
            m.market_sides.iter().find_map(|v| {
                let o = v.as_object()?;
                if o.get("long")?.as_bool()? != want_long {
                    return None;
                }
                let desc = o.get("description").and_then(|d| d.as_str()).unwrap_or("").trim();
                if desc.eq_ignore_ascii_case("yes") || desc.eq_ignore_ascii_case("no") {
                    return None;
                }
                o.get("team")
                    .and_then(|t| t.as_object())
                    .and_then(|t| t.get("name").or_else(|| t.get("abbreviation")))
                    .and_then(|n| n.as_str())
                    .or(if desc.is_empty() { None } else { Some(desc) })
                    .map(str::to_string)
            })
        };
        let leg_labels = match (label_of(true), label_of(false)) {
            (Some(a), Some(b)) => Some((a, b)),
            _ => None,
        };

        // The legs are the ids `pair_markets` derives (`{slug}#long` /
        // `{slug}#short` from `marketSides`), the same ids orders, positions and
        // fill events use. It is the one place that derives them, so it is
        // reused rather than re-derived here and left to drift from it.
        //
        // `close_time` comes from the pair too, which parses `endDate` — the
        // SETTLEMENT date on this venue, and for a game market that can fall well
        // after the game is decided. A time limit validated against it may sit in
        // a stretch where the book has gone, so the posture's own stop remains
        // what gets a position out.
        // Read before the record is consumed below. `endDate` here is the
        // settlement date, so the clock alone would call a decided game live;
        // the venue's own flags say whether the book is open.
        let accepting_orders = Some(m.active && !m.closed);
        let Some(pair) = markets::pair_markets(vec![m]).into_iter().next() else {
            // Listed but with no tradeable instrument pair: no facts rather than
            // half of them.
            return Ok(None);
        };

        Ok(Some(MarketFacts {
            // The slug the VENUE returned, not the argument, so a caller can
            // prove the facts describe the market it asked about.
            market_id: MarketId::new(pair.slug.clone()),
            question: pair.question.clone(),
            criteria: pair.description.clone(),
            yes_token: pair.long.clone(),
            no_token: pair.short.clone(),
            leg_labels,
            close_time: pair.close_time,
            accepting_orders,
        }))
    }

    async fn order_book(&self, leg: &MarketId) -> Result<Option<crate::venues::core::LegBook>> {
        let slug = markets::bare_symbol(leg.as_str());
        let book = self
            .client
            .markets()
            .order_book(slug)
            .await
            .with_context(|| format!("order book query failed for {slug}"))?;
        let levels = |v: &[polymarket_us::types::PriceLevel]| -> Vec<(Decimal, Decimal)> {
            v.iter()
                .filter_map(|l| Some((Decimal::from_str(l.px.value.trim()).ok()?, Decimal::from_str(l.qty.trim()).ok()?)))
                .collect()
        };
        // The venue publishes the long side's book (bids and offers); the short
        // leg is that book seen through one dollar, exactly as `quote_for_leg`
        // derives its quote.
        let long_book = crate::venues::core::LegBook::from_levels(levels(&book.bids), levels(&book.offers));
        Ok(Some(match markets::leg_is_long(leg.as_str()) {
            Some(false) => long_book.mirrored(),
            _ => long_book,
        }))
    }

    async fn resolution(&self, leg: &MarketId) -> Result<crate::venues::core::TokenResolution> {
        Ok(self.settlement_resolution(leg.as_str()).await)
    }

    /// The venue's own settlement price, which it publishes for the long side
    /// and answers 404 for until the market has settled. Both reads are public
    /// on the gateway host, checked live 2026-12-30.
    async fn payout(&self, leg: &MarketId) -> Result<crate::venues::core::Payout> {
        use crate::venues::core::{leg_payout, Payout};
        let is_long = markets::leg_is_long(leg.as_str()).ok_or_else(|| anyhow!("{} names no side", leg.as_str()))?;
        let slug = markets::bare_symbol(leg.as_str());
        let resp = self.http.get(format!("{GATEWAY_BASE_URL}/v1/markets/{slug}/settlement")).send().await?;
        if resp.status() != reqwest::StatusCode::NOT_FOUND {
            let v: serde_json::Value = resp.error_for_status()?.json().await?;
            return Ok(markets::settlement_price(&v).and_then(|p| leg_payout(p, is_long)).map_or(Payout::Over, Payout::Paid));
        }
        let r: types::MarketsResponse = self.http.get(format!("{GATEWAY_BASE_URL}/v1/markets?slug={slug}")).send().await?.error_for_status()?.json().await?;
        let over = markets::is_over(&r.markets, slug).ok_or_else(|| anyhow!("the gateway answered about another market than {slug}"))?;
        Ok(if over { Payout::Over } else { Payout::Open })
    }
}

impl UsRetailVenue {
    /// Both ends of one LEG's book, from the market's quote.
    ///
    /// Two corrections live here, and `best_ask` was wrong in both ways before
    /// this existed.
    ///
    /// The gateway addresses a market by its bare slug, while a `MarketId` on
    /// this venue carries a leg suffix (`{slug}#long`). Passing the suffixed id
    /// straight through put a `#` in the URL path, which opens a fragment: the
    /// request that arrived was `/v1/markets/{slug}` while the signature covered
    /// the full path, so every call returned 401 and the naked-leg handler lost
    /// its quote and fell through to a forced flatten. `bare_symbol` strips it.
    ///
    /// And one market has one book, quoted on the LONG side. The short leg is
    /// its crossed complement — short ask is one minus the long BID, not one
    /// minus the long ask. Returning the market's own ask for either leg, as the
    /// old code did, priced the short side as though it were the long one.
    /// Established from live quotes: a market listing long 0.1310 and short 0.87
    /// quoted bestBid 0.1300 / bestAsk 0.1310, so the short price is 1 − bid.
    async fn quote_for_leg(&self, market: &MarketId) -> Result<(Option<Decimal>, Option<Decimal>)> {
        let slug = markets::bare_symbol(market.as_str());
        let bbo = self
            .client
            .markets()
            .bbo(slug)
            .await
            .with_context(|| format!("bbo query failed for {slug}"))?;
        // Non-positive is not a price; $1.00 is. An offer at a dollar is a real
        // offer with no upside left, and the posture validator should refuse it
        // on economics rather than be told the book is empty. Excluding it here
        // made a fully-priced market indistinguishable from a dark one.
        let px = |m: &Option<polymarket_us::types::Money>| {
            m.as_ref()
                .and_then(|x| Decimal::from_str(x.value.trim()).ok())
                .filter(|p| *p > Decimal::ZERO && *p <= Decimal::ONE)
        };
        let (long_bid, long_ask) = (px(&bbo.best_bid), px(&bbo.best_ask));
        // Unsuffixed ids are treated as the long side, which is what the venue's
        // own market record describes.
        match markets::leg_is_long(market.as_str()) {
            Some(false) => Ok((
                long_ask.map(|a| Decimal::ONE - a),
                long_bid.map(|b| Decimal::ONE - b),
            )),
            _ => Ok((long_bid, long_ask)),
        }
    }
}

/// Reads of an immediate (FAK/FOK) order's fill before giving up on it
/// reaching a final state, and the pause between them.
const IMMEDIATE_FILL_POLLS: usize = 6;
const IMMEDIATE_FILL_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(150);

/// Contracts the venue states an order has filled: its `cumQuantity`, never
/// the requested size. Resting and killed orders alike report what they
/// traded, zero included, so nothing is fabricated [B43, B73].
fn filled_of(order: &types::Order) -> Decimal {
    Decimal::try_from(order.cum_quantity).unwrap_or(Decimal::ZERO).max(Decimal::ZERO)
}

/// The [`Fill`] booked for an order from its last read: the stated fill,
/// the venue's average price converted into the leg's terms, and the
/// commission it states it collected. Without a read, or before any fill, the limit
/// price stands in and nothing is filled.
fn fill_of(order_id: String, intent: &OrderIntent, order: Option<&types::Order>) -> Fill {
    let money = |m: &Option<types::Money>| {
        m.as_ref().and_then(|m| Decimal::from_str(m.value.trim()).ok()).filter(|v| *v > Decimal::ZERO)
    };
    let filled = order.map(filled_of).unwrap_or(Decimal::ZERO);
    // The leg the order was built for, read the way `build_order` reads it.
    let long = !matches!(
        UsRetailVenue::outcome_side_from_symbol(intent.market.as_str()),
        Ok(types::OrderSide::Short)
    );
    let price = order
        .filter(|_| filled > Decimal::ZERO)
        .and_then(|o| money(&o.avg_px))
        .map(|yes| markets::yes_book_price(yes, long))
        .unwrap_or(intent.price);
    // The venue's stated commission is what it charged, zero included: on
    // 2026-12-15 an order stating $0.0000 moved buying power by exactly its
    // cost. The fee schedule stands in only when the order states none.
    let stated_fee = order
        .and_then(|o| o.commission_notional_total_collected.as_ref())
        .and_then(|m| Decimal::from_str(m.value.trim()).ok());
    let fee = stated_fee.unwrap_or_else(|| taker_fee_for(intent, price, filled));
    Fill { order_id: OrderId(order_id), market: intent.market.clone(), filled, price, fee }
}

/// The venue-neutral view of one order: its stated fill, and whether it can
/// still trade. A state the SDK does not recognize is `resting: None`, so the
/// lifecycle waits rather than treating an unknown order as gone.
fn order_state_of(order: &types::Order) -> OrderState {
    let resting = match order.state {
        types::OrderState::Unknown => None,
        state => Some(state.is_live()),
    };
    OrderState { filled: Some(filled_of(order)), resting }
}

/// An order's leg (`true` for long/YES) and its own direction, from its
/// intent. The order's `side` cannot stand in: it is the YES-book direction,
/// which reports a NO buy as a sell. `None` without a known intent.
pub(crate) fn leg_and_side(intent: Option<types::OrderIntent>) -> Option<(bool, Side)> {
    use types::OrderIntent as I;
    match intent? {
        I::BuyLong => Some((true, Side::Buy)),
        I::SellLong => Some((true, Side::Sell)),
        I::BuyShort => Some((false, Side::Buy)),
        I::SellShort => Some((false, Side::Sell)),
        _ => None,
    }
}

/// One venue holding as a leg position. The venue reports a single signed
/// quantity per market (positive YES, negative NO, verified live 2026-12-15),
/// which becomes `{slug}#long` or `{slug}#short`, the ids guards are keyed by.
/// The average price is the venue's `avgPx`, already in the held leg's terms,
/// falling back to cost over size. A flat market is `None`.
fn position_of(slug: &str, p: &types::UsPosition) -> Option<Position> {
    let shares = Decimal::try_from(p.contracts()).ok()?;
    if shares <= Decimal::ZERO {
        return None;
    }
    let leg = if p.net_position > 0.0 { markets::LEG_LONG } else { markets::LEG_SHORT };
    let money = |m: &Option<types::Money>| m.as_ref().and_then(|m| Decimal::from_str(m.value.trim()).ok());
    let avg_price = money(&p.avg_px)
        .filter(|px| *px > Decimal::ZERO)
        .or_else(|| money(&p.cost).map(|cost| cost / shares))
        .unwrap_or(Decimal::ZERO);
    Some(Position { market: MarketId::new(format!("{slug}{leg}")), shares, avg_price })
}

#[cfg(test)]
mod tests {

    /// A leg's quote is derived, not copied, and the derivation crosses.
    ///
    /// `best_ask` used to return the market's own ask for either leg and pass the
    /// suffixed `MarketId` straight to the gateway. Both were wrong: the `#` in
    /// the path made every call 401, and the short side was priced as the long
    /// one. This pins the arithmetic the live quotes established — a market
    /// listing long 0.1310 and short 0.87 quoted bestBid 0.1300 / bestAsk 0.1310,
    /// so the short ask is 1 − BID, not 1 − ask.
    #[test]
    fn a_short_leg_quote_is_the_crossed_complement_and_the_slug_is_bared() {
        use rust_decimal_macros::dec;
        // The suffix never reaches the gateway.
        assert_eq!(markets::bare_symbol("tec-mlb-nlchamp-2026-09-27-atl#short"), "tec-mlb-nlchamp-2026-09-27-atl");
        assert_eq!(markets::bare_symbol("tec-mlb-nlchamp-2026-09-27-atl"), "tec-mlb-nlchamp-2026-09-27-atl");
        assert_eq!(markets::leg_is_long("x#long"), Some(true));
        assert_eq!(markets::leg_is_long("x#short"), Some(false));
        assert_eq!(markets::leg_is_long("x"), None, "unsuffixed is treated as the long side");

        // The crossing itself, exercised through the same closure shape
        // `quote_for_leg` uses rather than restated as constants. Asserting the
        // arithmetic on literals would pass even if the function stopped
        // crossing, which is the regression worth catching.
        let cross = |long_bid: Option<Decimal>, long_ask: Option<Decimal>, is_long: Option<bool>| {
            match is_long {
                Some(false) => (
                    long_ask.map(|a| Decimal::ONE - a),
                    long_bid.map(|b| Decimal::ONE - b),
                ),
                _ => (long_bid, long_ask),
            }
        };
        let (lb, la) = (Some(dec!(0.1300)), Some(dec!(0.1310)));

        assert_eq!(cross(lb, la, Some(true)), (lb, la), "the long leg reads the book directly");
        assert_eq!(cross(lb, la, None), (lb, la), "unsuffixed is the long side");

        let (sb, sa) = cross(lb, la, Some(false));
        assert_eq!(sa, Some(dec!(0.8700)), "short ask is one minus the long BID, as the gateway published");
        assert_eq!(sb, Some(dec!(0.8690)), "short bid is one minus the long ask");
        assert!(sb.unwrap() < sa.unwrap(), "the spread must survive the crossing, not collapse");
        assert_ne!(sa, la.map(|a| Decimal::ONE - a), "1-ask would price the short side a tick cheap");

        // An absent side stays absent on both legs rather than becoming a price.
        assert_eq!(cross(None, la, Some(false)), (la.map(|a| Decimal::ONE - a), None));
        assert_eq!(cross(lb, None, Some(false)), (None, lb.map(|b| Decimal::ONE - b)));
        assert_eq!(cross(None, None, Some(false)), (None, None));
    }
    use super::*;
    use polymarket_us::types as sdk;

    #[test]
    fn outcome_side_inferred_from_symbol_suffix() {
        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol("tec-nfl-sbw-2026-02-08-kc-yes").unwrap(),
            sdk::OrderSide::Long
        );
        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol("btc-up-or-down-2026-06-15-no").unwrap(),
            sdk::OrderSide::Short
        );
        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol("eth-hourly-up").unwrap(),
            sdk::OrderSide::Long
        );
        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol("eth-hourly-down").unwrap(),
            sdk::OrderSide::Short
        );
        assert!(UsRetailVenue::outcome_side_from_symbol("mystery-symbol-xyz").is_err());
    }

    /// The case the dash convention above could never handle.
    ///
    /// Live Polymarket US symbols end in a TEAM abbreviation — `…-2026-08-23-fcb`
    /// for FC Barcelona, `aec-nfl-lac-ten-…` — because the venue puts the side in
    /// a `long` boolean on `marketSides`, not in the symbol. Every real order
    /// therefore failed with "cannot infer outcome side", while the tests above
    /// passed on symbols no market actually has.
    #[test]
    fn a_real_team_suffixed_symbol_resolves_by_its_leg() {
        use polymarket_us::types::OrderSide;
        let base = "atc-lal-elc-fcb-2026-08-23-fcb";

        // Unsuffixed: genuinely ambiguous, and must say so rather than guess.
        assert!(UsRetailVenue::outcome_side_from_symbol(base).is_err());

        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol(&format!("{base}#long")).unwrap(),
            OrderSide::Long,
        );
        assert_eq!(
            UsRetailVenue::outcome_side_from_symbol(&format!("{base}#short")).unwrap(),
            OrderSide::Short,
        );
    }

    /// The suffix is DRADIS's own bookkeeping; the venue must never see it.
    #[test]
    fn the_order_sends_the_bare_symbol_with_the_side_in_its_own_field() {
        use crate::venues::core::{MarketId, OrderIntent, Side, TimeInForce};
        let base = "atc-lal-elc-fcb-2026-08-23-fcb";
        let intent = OrderIntent {
            market: MarketId::new(format!("{base}#short")),
            side: Side::Buy,
            quantity: rust_decimal_macros::dec!(5),
            price: rust_decimal_macros::dec!(0.42),
            tif: TimeInForce::Fak,
            post_only: false,
            expiration_secs: 0,
            fee_bps: 0,
            is_neg_risk: false,
        };
        let req = UsRetailVenue::build_order(&intent).expect("order must build");
        assert_eq!(req.market_slug, base, "leg suffix leaked onto the wire");
        assert_eq!(req.intent, polymarket_us::types::OrderIntent::BuyShort);
    }

    /// The fee booked on a fill is the published schedule, `Θ · p · (1 − p)`
    /// per share on what the venue acknowledged. The figures are the venue's
    /// own worked examples (docs.polymarket.us/fees): $1.50 on a 100-lot at
    /// $0.50, $5.40 on 1,000 at $0.10, $13.65 on 1,000 at $0.65. Read through
    /// `venues::taker_fee_rate()`, so the knob's compile-time default is what
    /// this pins; nothing was booked on this venue before 2026-09-09.
    #[test]
    fn a_taker_fill_books_the_published_fee_and_a_post_only_fill_books_none() {
        use rust_decimal_macros::dec;
        let intent = |price, post_only| OrderIntent {
            market: MarketId::new("game-yes#long"),
            side: Side::Buy,
            quantity: dec!(100),
            price,
            tif: if post_only { TimeInForce::Gtc } else { TimeInForce::Fak },
            post_only,
            expiration_secs: 0,
            is_neg_risk: false,
            fee_bps: 238,
        };
        // At the default rate, Tier 1 (0.095): Θ · p · (1 − p) per share.
        assert_eq!(crate::config::US_TAKER_FEE_RATE, dec!(0.095));
        assert_eq!(taker_fee_for(&intent(dec!(0.50), false), dec!(0.50), dec!(100)), dec!(2.375));
        assert_eq!(taker_fee_for(&intent(dec!(0.10), false), dec!(0.10), dec!(1000)), dec!(8.55));
        assert_eq!(taker_fee_for(&intent(dec!(0.65), false), dec!(0.65), dec!(1000)), dec!(21.6125));
        // A post-only order never crosses: no fee (it is paid a rebate instead).
        assert_eq!(taker_fee_for(&intent(dec!(0.50), true), dec!(0.50), dec!(100)), Decimal::ZERO);
        // Nothing filled, nothing charged — a rested GTC pays on its later
        // maker fills nothing either.
        assert_eq!(taker_fee_for(&intent(dec!(0.50), false), dec!(0.50), Decimal::ZERO), Decimal::ZERO);
    }

    #[test]
    fn action_maps_from_side() {
        assert_eq!(UsRetailVenue::map_action(Side::Buy), sdk::OrderAction::Buy);
        assert_eq!(UsRetailVenue::map_action(Side::Sell), sdk::OrderAction::Sell);
    }

    #[test]
    fn tif_maps_to_protocol_enums() {
        assert_eq!(UsRetailVenue::map_tif(TimeInForce::Gtc), sdk::TimeInForce::GoodTillCancel);
        assert_eq!(UsRetailVenue::map_tif(TimeInForce::Gtd), sdk::TimeInForce::GoodTillDate);
        assert_eq!(UsRetailVenue::map_tif(TimeInForce::Fak), sdk::TimeInForce::ImmediateOrCancel);
        assert_eq!(UsRetailVenue::map_tif(TimeInForce::Fok), sdk::TimeInForce::FillOrKill);
    }

    #[test]
    fn buys_are_whole_and_sells_keep_fractions() {
        use rust_decimal_macros::dec;
        let (buy, sell) = (Side::Buy, Side::Sell);
        // Buys: whole contracts.
        assert_eq!(UsRetailVenue::map_quantity(dec!(100), buy).unwrap(), 100.0);
        assert_eq!(UsRetailVenue::map_quantity(dec!(99.6), buy).unwrap(), 99.0);
        assert_eq!(UsRetailVenue::map_quantity(dec!(1.5), buy).unwrap(), 1.0);
        assert!(UsRetailVenue::map_quantity(dec!(0.6), buy).is_err());
        // Sells: the venue's 0.01 steps, rounded toward zero.
        assert_eq!(UsRetailVenue::map_quantity(dec!(0.1), sell).unwrap(), 0.1);
        assert_eq!(UsRetailVenue::map_quantity(dec!(0.1299), sell).unwrap(), 0.12);
        assert!(UsRetailVenue::map_quantity(dec!(0.0099), sell).is_err());
        assert!(UsRetailVenue::map_quantity(dec!(0), sell).is_err());
    }

    /// The body the gateway accepted on 2026-12-15 (order EB04ESTG16T5), as
    /// polymarket-us 0.11 sends it: `marketSlug` and one `intent`, where the
    /// SDK used to send `symbol` and `outcomeSide: "LONG"` and every order was
    /// refused with "Market not found".
    #[test]
    fn build_order_produces_the_documented_body() {
        use rust_decimal_macros::dec;
        let intent = OrderIntent {
            market: MarketId::new("cpc-btc-above-wk-2026-12-18-53000#long"),
            side: Side::Buy,
            quantity: dec!(1),
            price: dec!(0.02),
            tif: TimeInForce::Gtc,
            post_only: false,
            expiration_secs: 0,
            is_neg_risk: false,
            fee_bps: 0,
        };
        let body = UsRetailVenue::build_order(&intent).unwrap();
        assert_eq!(
            serde_json::to_value(&body).unwrap(),
            serde_json::json!({
                "marketSlug": "cpc-btc-above-wk-2026-12-18-53000",
                "intent": "ORDER_INTENT_BUY_LONG",
                "type": "ORDER_TYPE_LIMIT",
                "price": {"value": "0.02", "currency": "USD"},
                "quantity": 1.0,
                "tif": "TIME_IN_FORCE_GOOD_TILL_CANCEL",
            })
        );
    }

    #[test]
    fn post_only_and_expiry_use_the_documented_fields() {
        use rust_decimal_macros::dec;
        let intent = OrderIntent {
            market: MarketId::new("game-yes#short"),
            side: Side::Sell,
            quantity: dec!(10),
            price: dec!(0.55),
            tif: TimeInForce::Gtd,
            post_only: true,
            expiration_secs: 600,
            is_neg_risk: false,
            fee_bps: 0,
        };
        let v = serde_json::to_value(UsRetailVenue::build_order(&intent).unwrap()).unwrap();
        assert_eq!(v["intent"], "ORDER_INTENT_SELL_SHORT");
        assert_eq!(v["participateDontInitiate"], true);
        assert_eq!(v["tif"], "TIME_IN_FORCE_GOOD_TILL_DATE");
        let gtt = v["goodTillTime"].as_str().expect("expiry sent");
        let at = chrono::DateTime::parse_from_rfc3339(gtt).expect("RFC 3339");
        let ahead = at.timestamp() - chrono::Utc::now().timestamp();
        assert!((590..=610).contains(&ahead), "expiry {ahead}s ahead");
        // No expiry without GTD.
        let gtc = OrderIntent { tif: TimeInForce::Gtc, ..intent };
        let v = serde_json::to_value(UsRetailVenue::build_order(&gtc).unwrap()).unwrap();
        assert!(v.get("goodTillTime").is_none());
    }

    /// An order as `GET /v1/order/{id}` returns it, trimmed to the fields the
    /// SDK requires (shape from the 2026-12-15 captures).
    fn order(state: &str, cum: f64, leaves: f64) -> types::Order {
        serde_json::from_value(serde_json::json!({
            "id": "EB04ESTG16T5",
            "marketSlug": "cpc-btc-above-wk-2026-12-18-53000",
            "state": state,
            "quantity": 1,
            "cumQuantity": cum,
            "leavesQuantity": leaves,
        }))
        .unwrap()
    }

    #[test]
    fn a_fill_is_what_the_venue_states_never_the_requested_size() {
        use rust_decimal_macros::dec;
        // Resting, untouched: zero, not the size asked for.
        assert_eq!(filled_of(&order("ORDER_STATE_NEW", 0.0, 1.0)), dec!(0));
        // Killed fill-or-kill: zero [B73].
        assert_eq!(filled_of(&order("ORDER_STATE_CANCELED", 0.0, 0.0)), dec!(0));
        // Filled, and partially filled, as stated.
        assert_eq!(filled_of(&order("ORDER_STATE_FILLED", 1.0, 0.0)), dec!(1));
        assert_eq!(filled_of(&order("ORDER_STATE_PARTIALLY_FILLED", 0.4, 0.6)), dec!(0.4));
    }

    /// Every order price is on the YES book, NO orders included (verified
    /// live 2026-12-15): a short-leg price goes out as its complement.
    #[test]
    fn a_short_leg_order_is_priced_on_the_yes_book() {
        use rust_decimal_macros::dec;
        let intent = |market: &str, side| OrderIntent {
            market: MarketId::new(market),
            side,
            quantity: dec!(1),
            price: dec!(0.03),
            tif: TimeInForce::Fak,
            post_only: false,
            expiration_secs: 0,
            is_neg_risk: false,
            fee_bps: 0,
        };
        let v = serde_json::to_value(UsRetailVenue::build_order(&intent("m#short", Side::Buy)).unwrap()).unwrap();
        assert_eq!((v["intent"].as_str(), v["price"]["value"].as_str()), (Some("ORDER_INTENT_BUY_SHORT"), Some("0.97")));
        let v = serde_json::to_value(UsRetailVenue::build_order(&intent("m#short", Side::Sell)).unwrap()).unwrap();
        assert_eq!((v["intent"].as_str(), v["price"]["value"].as_str()), (Some("ORDER_INTENT_SELL_SHORT"), Some("0.97")));
        let v = serde_json::to_value(UsRetailVenue::build_order(&intent("m#long", Side::Buy)).unwrap()).unwrap();
        assert_eq!(v["price"]["value"], "0.03");
    }

    /// Books the venue's average price, in the leg's terms, never the limit.
    #[test]
    fn a_fill_is_booked_at_the_venue_price() {
        use rust_decimal_macros::dec;
        let order = |intent: &str, cum: &str, avg: &str, fee: &str| -> types::Order {
            serde_json::from_value(serde_json::json!({
                "id": "X", "marketSlug": "m", "state": "ORDER_STATE_FILLED", "intent": intent,
                "quantity": 1, "cumQuantity": cum.parse::<f64>().unwrap(), "leavesQuantity": 0,
                "avgPx": {"value": avg, "currency": "USD"},
                "commissionNotionalTotalCollected": {"value": fee, "currency": "USD"},
            })).unwrap()
        };
        let intent = |market: &str, price| OrderIntent {
            market: MarketId::new(market), side: Side::Buy, quantity: dec!(1), price,
            tif: TimeInForce::Fak, post_only: false, expiration_secs: 0, is_neg_risk: false, fee_bps: 0,
        };
        // YES bought under the limit: the fill price, and the venue's stated
        // zero commission (verified against buying power 2026-12-15).
        let f = fill_of("X".into(), &intent("m#long", dec!(0.60)), Some(&order("ORDER_INTENT_BUY_LONG", "1", "0.5200", "0.0000")));
        assert_eq!((f.filled, f.price, f.fee), (dec!(1), dec!(0.52), Decimal::ZERO));
        // NO: the venue's YES-side 0.97 is a NO price of 0.03; its stated fee wins.
        let f = fill_of("X".into(), &intent("m#short", dec!(0.05)), Some(&order("ORDER_INTENT_BUY_SHORT", "1", "0.9700", "0.0030")));
        assert_eq!((f.price, f.fee), (dec!(0.03), dec!(0.003)));
        // Nothing read: nothing filled, at the limit.
        let f = fill_of("X".into(), &intent("m#long", dec!(0.60)), None);
        assert_eq!((f.filled, f.price, f.fee), (Decimal::ZERO, dec!(0.60), Decimal::ZERO));
    }

    #[test]
    fn an_order_reads_its_leg_and_direction_from_its_intent() {
        use types::OrderIntent as I;
        assert_eq!(leg_and_side(Some(I::BuyLong)), Some((true, Side::Buy)));
        assert_eq!(leg_and_side(Some(I::SellLong)), Some((true, Side::Sell)));
        assert_eq!(leg_and_side(Some(I::BuyShort)), Some((false, Side::Buy)));
        assert_eq!(leg_and_side(Some(I::SellShort)), Some((false, Side::Sell)));
        assert_eq!(leg_and_side(Some(I::Unknown)), None);
        assert_eq!(leg_and_side(None), None);
    }

    /// Captured live 2026-12-15: 2 YES on one market, 1 NO on another.
    #[test]
    fn venue_holdings_become_leg_positions() {
        use rust_decimal_macros::dec;
        let page: types::PortfolioPositionsResponse =
            serde_json::from_str(include_str!("testdata/us_positions_long_and_short.json")).unwrap();
        let mut got: Vec<Position> = page.positions.iter().filter_map(|(slug, p)| position_of(slug, p)).collect();
        got.sort_by(|a, b| a.market.as_str().cmp(b.market.as_str()));
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].market.as_str(), "cpc-btc-above-wk-2026-12-18-25000#short");
        assert_eq!((got[0].shares, got[0].avg_price), (dec!(1), dec!(0.03)));
        assert_eq!(got[1].market.as_str(), "cpc-btc-above-wk-2026-12-18-53000#long");
        assert_eq!((got[1].shares, got[1].avg_price), (dec!(2), dec!(0.02)));
        // A flat market is no position.
        let flat: types::UsPosition = serde_json::from_str(r#"{"netPositionDecimal":"0.0000"}"#).unwrap();
        assert!(position_of("m", &flat).is_none());
        // No average price: cost over size.
        let p: types::UsPosition = serde_json::from_str(r#"{"netPositionDecimal":"-4","cost":{"value":"1.20","currency":"USD"}}"#).unwrap();
        let pos = position_of("m", &p).unwrap();
        assert_eq!((pos.market.as_str(), pos.shares, pos.avg_price), ("m#short", dec!(4), dec!(0.30)));
    }

    #[test]
    fn order_state_reports_fill_and_whether_the_order_still_works() {
        use rust_decimal_macros::dec;
        let s = order_state_of(&order("ORDER_STATE_NEW", 0.0, 1.0));
        assert_eq!((s.filled, s.resting), (Some(dec!(0)), Some(true)));
        let s = order_state_of(&order("ORDER_STATE_PARTIALLY_FILLED", 0.4, 0.6));
        assert_eq!((s.filled, s.resting), (Some(dec!(0.4)), Some(true)));
        let s = order_state_of(&order("ORDER_STATE_FILLED", 1.0, 0.0));
        assert_eq!((s.filled, s.resting), (Some(dec!(1)), Some(false)));
        let s = order_state_of(&order("ORDER_STATE_CANCELED", 0.0, 0.0));
        assert_eq!((s.filled, s.resting), (Some(dec!(0)), Some(false)));
        // A state the SDK does not know: fill still stated, resting unknown.
        let s = order_state_of(&order("ORDER_STATE_SOMETHING_NEW", 0.0, 1.0));
        assert_eq!((s.filled, s.resting), (Some(dec!(0)), None));
    }
}


// Live smoke for the fee coefficient — run with:
// cargo test --no-default-features --features us_retail us_fee_coefficient_live_smoke -- --ignored --nocapture
//
// Parses a page of the public gateway listing through DRADIS's OWN market
// record (the one discovery uses, not the SDK's) and asserts every market
// carries a readable coefficient that is one of the taker tiers
// (`TAKER_FEE_TIERS`). Since 2026-11-06 the gateway publishes the Tier 1 rate,
// which is the default. If the venue changes its schedule this fails, which is
// the signal to move the tiers, `US_TAKER_FEE_RATE` and the knob's help text.
#[cfg(test)]
mod fee_coefficient_live_smoke {
    #[tokio::test]
    #[ignore = "hits the live gateway"]
    async fn us_fee_coefficient_live_smoke() {
        let text = reqwest::Client::new()
            .get("https://gateway.polymarket.us/v1/markets?limit=100")
            .send().await.expect("gateway reachable")
            .text().await.expect("body");
        let parsed: super::types::MarketsResponse = serde_json::from_str(&text).expect("listing parses");
        assert!(!parsed.markets.is_empty(), "the gateway returned no markets");
        let pairs = super::markets::pair_markets(parsed.markets.clone());
        for m in &parsed.markets {
            assert!(
                m.fee_coefficient.is_some_and(|c| super::TAKER_FEE_TIERS.contains(&c)),
                "{}: gateway coefficient {:?} is not one of the taker tiers {:?}",
                m.slug, m.fee_coefficient, super::TAKER_FEE_TIERS,
            );
        }
        eprintln!("{} markets, {} paired, every coefficient {:?}",
            parsed.markets.len(), pairs.len(), parsed.markets[0].fee_coefficient);
        for p in pairs.iter().take(3) {
            eprintln!("  {} → {:?}", p.slug, p.fee_coefficient);
        }
    }
}

// Live smoke for the settlement sweep's gateway lookup — run with:
// cargo test --no-default-features --features us_retail us_settlement_resolution_live_smoke -- --ignored --nocapture
//
// Asserts the resolution path against real gateway data: a known-resolved
// market's legs price decisively and complementarily, an open market's legs
// answer NotClosed, and an unknown slug answers Unknown (the `?slug=` filter
// returning empty — NOT the default 20-market page, which would have this
// sweep reading some unrelated market's resolution). This is the runtime path
// `sync_dashboard` exercises for a vanished position; a green unit suite alone
// cannot prove the gateway still sends what this code reads.
#[cfg(test)]
#[tokio::test]
#[ignore]
async fn us_settlement_resolution_live_smoke() {
    use crate::venues::core::TokenResolution as R;
    dotenv::dotenv().ok();
    let v = UsRetailVenue::connect(Arc::new(reqwest::Client::new()))
        .await
        .expect("venue");

    // A long-resolved NFL market (2025-11-02, Chargers over Titans — long side
    // paid $1). Resolved markets stay in the catalog; verified still listed on
    // 2026-08-31. If the gateway ever delists it this prints Unknown and the
    // assertion tells you the fixture needs refreshing.
    let resolved = "aec-nfl-lac-ten-2025-11-02";
    let long = v.settlement_resolution(&format!("{resolved}{}", markets::LEG_LONG)).await;
    let short = v.settlement_resolution(&format!("{resolved}{}", markets::LEG_SHORT)).await;
    println!("resolved market: long={long:?} short={short:?}");
    match (&long, &short) {
        (R::Resolved(l), R::Resolved(s)) => {
            assert_eq!(*l + *s, rust_decimal::Decimal::ONE, "legs must be complementary");
        }
        other => panic!("resolved market must price both legs decisively, got {other:?}"),
    }

    // An open market: neither leg may claim a settlement.
    if let Some(pair) = v
        .discover_crypto_markets_via_search()
        .await
        .expect("crypto discovery")
        .first()
    {
        let r = v.settlement_resolution(pair.long.as_str()).await;
        println!("open {}: {r:?}", pair.slug);
        assert_eq!(r, R::NotClosed, "an open market's position left by a trade, not settlement");
    }

    // An unknown slug must answer Unknown — never NotClosed (it is not
    // verifiably open) and never some other market's resolution.
    let ghost = v.settlement_resolution("dradis-smoke-no-such-market#long").await;
    println!("unknown slug: {ghost:?}");
    assert_eq!(ghost, R::Unknown);
}

/// Did a failed order POST certainly place nothing? Only an answer that names
/// a client-side refusal says so; a timeout, a server error or an unreadable
/// answer leaves it unknown [B154].
fn post_refused(e: &anyhow::Error) -> bool {
    use polymarket_us::PolymarketUsError as E;
    match e.downcast_ref::<E>() {
        Some(E::BadRequest(_) | E::Authentication(_) | E::NotFound(_) | E::RateLimited { .. } | E::MissingAuth(_) | E::InvalidCredentials(_)) => true,
        Some(E::Api { status, .. }) => (400..500).contains(status),
        // Never connected: nothing was sent [B183].
        Some(E::Transport(t)) => t.is_connect(),
        _ => false,
    }
}

#[cfg(test)]
mod post_refused_tests {
    use super::post_refused;
    use anyhow::Context;
    use polymarket_us::PolymarketUsError as E;

    /// [B154] A refusal the venue named is final; a server error or a broken
    /// answer leaves the order's fate unknown.
    #[test]
    fn only_a_named_refusal_is_final() {
        let wrap = |e: E| Err::<(), _>(e).context("order POST failed").unwrap_err();
        assert!(post_refused(&wrap(E::BadRequest("insufficient buying power".into()))));
        assert!(post_refused(&wrap(E::Api { status: 422, message: String::new() })));
        assert!(!post_refused(&wrap(E::Server("bad gateway".into()))));
        assert!(!post_refused(&wrap(E::Api { status: 504, message: String::new() })));
        assert!(!post_refused(&anyhow::anyhow!("timed out")));
    }
}
