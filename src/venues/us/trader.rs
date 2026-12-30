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

//! US retail trading loop — venue-neutral strategy execution over the
//! [`Execution`] trait.
//!
//! The loop is **data-driven**: it classifies the selected market, asks the
//! taxonomy which vipers are meaningful for that market class
//! (`db::vipers_for_class`), and runs exactly those strategy impls through the
//! shared orchestrator (`evaluate_strategies`). Whatever signals they emit are
//! dispatched onto the venue via [`Execution::place_atomic`] /
//! [`Execution::place_order`], honoring each signal's time-in-force.
//!
//! Flow:
//!   1. discover an active binary market (`GET /v1/markets`),
//!   2. classify it and resolve its eligible vipers,
//!   3. stream both legs' order books over the [`ws`] feed,
//!   4. each tick, build a venue-neutral [`StrategyContext`] and evaluate the
//!      resolved strategies, dispatching their signals to the venue.
//!
//! Order lifecycle (Option A — reconciliation-based): resting (`Gtc`/`Gtd`)
//! orders are tracked in an [`OpenOrders`] set and reconciled every
//! [`LIFECYCLE_SYNC_SECS`] against the venue's positions endpoint —
//! **confirming** fills (no fabricated fills), **cancelling** stale unfilled
//! orders ([`STALE_ORDER_SECS`]), and **flattening** any naked leg whose hedge
//! partner neither filled nor still rests. All tracked orders are cancelled on
//! stand-down / rotation. (Intl uses on-chain balance polling for the same job;
//! a shared `OrderLifecycle` over an extended `Execution` trait is the eventual
//! Option C convergence.)

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use tokio::sync::{watch, Mutex};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::api::server::AssetRaptorHealth;
use crate::cag::Cag;
use crate::helpers::db;
use crate::helpers::dynamic_config::DynamicConfig;
use crate::helpers::time::{extract_strike_price, fetch_historical_strike_price};
use crate::helpers::metrics;
use crate::orchestrator::{
    aggregate_and_resolve_signals, evaluate_strategies, StrategyContext,
    StrategyRegistry,
};
use crate::squadron::{CryptoAsset, Squadron, SquadronConfig, SquadronRaptors, SquadronState};
use crate::raptors::derivatives::DerivativesSnapshot;
use crate::raptors::horizon::HorizonSnapshot;
use crate::raptors::tide::TideSnapshot;
use crate::state::{
    TradeScope,
    MarketConfig, MarketPhase, MarketSnapshot, OrderParams, Position, PositionMap, PriceState,
    StrategySignal, PositionKey, LoneLegPolicy, lone_leg_policy};
use crate::venues::core::{Execution, MarketId, OrderIntent, Side, Fill, OrderId, TimeInForce};
use crate::venues::lifecycle::{acknowledged_resting, LifecycleConfig, OrderLifecycle, PartnerPull};

use super::{ws, UsRetailVenue};

/// How long to wait between attempts to read the session's starting collateral.
const COLLATERAL_RETRY_SECS: u64 = 15;

/// Optional substring filter (matched against slug / question) to pick a market.
const ENV_MARKET_FILTER: &str = "POLYMARKET_US_MARKET_FILTER";

const TICK_MS: u64 = 500;
/// Pause after any order placement so the loop doesn't spam a fleeting book.
const ACTION_COOLDOWN_SECS: u64 = 30;
/// Retry cadence while waiting for a tradeable market to appear.
const DISCOVERY_RETRY_SECS: u64 = 300; // 5 min — avoid hammering when no markets are live
/// How often to refresh the dashboard + reload squadron config / collateral.
const DASHBOARD_SYNC_SECS: u64 = 30;
/// Process-wide backoff on settlement lookups that keep answering `Unknown`.
///
/// `sync_dashboard` runs every [`DASHBOARD_SYNC_SECS`], after every entry and
/// dispatched fill, and from the idle-heartbeat task — and squadrons sharing
/// the shard sweep the same pool-wide stale-row set — so without this gate one
/// unanswerable row (a market between close and resolution, or a gateway
/// outage) cost ~2,880 live API calls over its 24h defer window, from inside
/// the trading loop. See [`crate::venues::core::SettlementProbeGate`] for the
/// policy and why in-memory state is safe here.
static SETTLEMENT_PROBES: std::sync::LazyLock<crate::venues::core::SettlementProbeGate> =
    std::sync::LazyLock::new(crate::venues::core::SettlementProbeGate::new);
/// Skip selecting any market that closes within this many seconds — not worth
/// committing capital we can't work before resolution.
const MIN_TIME_TO_CLOSE_SECS: i64 = 300; // 5 minutes
/// Wind-down window: this many seconds before close, stop opening new positions
/// (squadron RTB) and let existing ones resolve, then rotate on close.
const MARKET_RTB_WINDOW_SECS: i64 = 120; // 2 minutes
/// How often the order-lifecycle reconciler runs (fill-confirm + stale-cancel +
/// naked-leg detection). Short enough to bound directional exposure on a resting
/// maker leg, long enough not to hammer the positions endpoint.
const LIFECYCLE_SYNC_SECS: u64 = 10;
// Stale-order and flatten thresholds now live in `LifecycleConfig::us()`
// (`crate::venues::lifecycle`), shared with the venue-neutral lifecycle engine.
/// How often to scan for a hotter market while already trading.
const MARKET_RESCAN_SECS: u64 = 300; // 5 minutes
/// Rotate to a new market only when it has at least this much more volume than
/// the current one. Prevents thrashing between near-equal markets.
const ROTATION_VOLUME_THRESHOLD: f64 = 10_000.0;
/// Shard and squadron identity for the sports wing.
///
/// Renamed from a bare "us" so all three wings read consistently in the
/// Control Tower — the panel tags squadrons by asset, and "US" beside
/// "US-CRYPTO" and "US-POLITICS" looked like a different kind of thing rather
/// than a sibling. Done before launch deliberately: the squadron id derives
/// from this, and the id is the persistence key for operator config, so
/// changing it later would need a migration rather than a rename.
pub const US_ASSET: &str = "us-sports";
/// Runtime venue identity persisted on every trade and entry row. Both US
/// wings share one venue; they differ by shard and market class.
pub use crate::state::US_VENUE;
/// Asset key for the US crypto wing — its own DB pool, squadron id, and
/// viper-status scope so the sports and crypto squadrons never collide.
pub const US_CRYPTO_ASSET: &str = "us-crypto";

/// Shard for the politics wing.
pub const US_POLITICS_ASSET: &str = "us-politics";

/// Helm's asset, and deliberately bare `helm` rather than `us-helm`.
///
/// `CryptoAsset::is_helm()` compares against `helm_impl::KIND` case-insensitively
/// and `db::pool_for("helm")` resolves the shard, so the name is load-bearing in
/// two places outside this venue. A `us-helm` would satisfy neither, and the
/// squadron would classify as whatever its market is instead of running Helm.
pub const US_HELM_ASSET: &str = "helm";

/// Which market domain a US trading wing hunts. The venue runs one wing per
/// domain concurrently: the general wing keeps the original behavior (sports /
/// politics / anything non-crypto → order-book vipers), while the crypto wing
/// targets crypto-class markets and feeds them the full Raptor intelligence
/// stack so all nine vipers can fly.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Wing {
    /// Sports — the bulk of what Polymarket US lists (over a thousand NFL
    /// markets alone).
    Sports,
    /// Politics. Split out from the sports wing so the two run CONCURRENTLY:
    /// a single "everything non-crypto" wing trades one market at a time, so
    /// whichever ranked first won and the other category never got a look.
    /// Kalshi runs three concurrent squadrons; this brings the venues level.
    Politics,
    /// Crypto — the only class with a per-market price signal, and so the only
    /// one that can fly all nine vipers.
    Crypto,
    /// Helm — one market the operator chose, carrying only `HelmStrategy`.
    ///
    /// Not a discovery wing: it never rotates and is never in the asset list the
    /// rotation loops iterate. It exists so a hand deployment of class `helm`
    /// resolves to the `helm` asset, which is what makes
    /// `CryptoAsset::is_helm()` true and the squadron run one viper instead of
    /// the market's own class set.
    Helm,
}

impl Wing {
    fn asset(self) -> &'static str {
        match self {
            Wing::Sports => US_ASSET,
            Wing::Politics => US_POLITICS_ASSET,
            Wing::Crypto => US_CRYPTO_ASSET,
            Wing::Helm => US_HELM_ASSET,
        }
    }
    /// Does this wing trade `pair`?
    ///
    /// Each wing takes only its own domain so the three run side by side without
    /// competing for the same market. The venue reports a `category` on every
    /// market, which is authoritative; `pair_is_crypto` remains the fallback for
    /// anything it does not label.
    ///
    /// Sports is no longer the residual bucket. It used to claim everything
    /// that was neither politics nor crypto, which is how the auto-deploy
    /// seeder put the sports squadron on a Miami temperature market (2026-08-30).
    /// A market no wing claims is now simply not traded — an honest empty slot
    /// rather than a squadron on something nothing can price. See
    /// `UsMarketPair::is_game_moneyline` for what the sports class admits.
    async fn claims(self, pair: &super::markets::UsMarketPair) -> bool {
        let category = pair.category.to_ascii_lowercase();
        match self {
            Wing::Crypto => pair_is_crypto(pair).await,
            Wing::Politics => category == "politics",
            Wing::Sports => pair.is_game_moneyline(),
            // The operator chose this market. A class definition that could
            // refuse it would be second-guessing the conviction, which is the
            // one thing Helm exists not to do.
            Wing::Helm => true,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Wing::Sports => "sports",
            Wing::Politics => "politics",
            Wing::Crypto => "crypto",
            Wing::Helm => "helm",
        }
    }
    /// Wing-appropriate market discovery. The crypto wing goes through
    /// `/v1/search` → `/v1/markets?eventSlug=…` because the gateway ignores
    /// the `categories=` filter on `/v1/markets`, and the sports-dominated
    /// default query never surfaced crypto (3000 pairs, zero crypto,
    /// 2026-08-08). No volume floor — hourly crypto markets rotate and start
    /// near zero volume.
    pub(crate) async fn discover(
        self,
        venue: &UsRetailVenue,
    ) -> anyhow::Result<Vec<super::markets::UsMarketPair>> {
        match self {
            // Politics needs the search path for the same reason crypto does:
            // /v1/markets is sports-dominated and returned 60 pairs with not one
            // politics market, while /v1/search?query=politics returns 133 open
            // ones with real books.
            Wing::Politics => venue.discover_politics_markets_via_search().await,
            Wing::Sports => venue.discover_binary_markets().await,
            Wing::Crypto => venue.discover_crypto_markets_via_search().await,
            // Helm does not discover. Its market is the one the operator named,
            // resolved by slug in `run_pinned`; an empty list here keeps the
            // rotation loops from ever selecting a Helm market on their own.
            Wing::Helm => Ok(Vec::new()),
        }
    }
}

/// Cloneable bundle of live Raptor signal receivers for one crypto underlying.
///
/// The raptors themselves (Binance WS/REST, Alpaca IEX) are venue-neutral and
/// process-lifetime — spawned lazily on the first crypto market for an
/// underlying and shared by every subsequent market on it (see
/// [`raptor_stack_for`]).
#[derive(Clone)]
struct CryptoRaptors {
    oracle: watch::Receiver<Decimal>,
    /// (5 s velocity, 1 s velocity, acceleration)
    velocity: watch::Receiver<(Decimal, Decimal, Decimal)>,
    /// (60-min drift, 10-min drift, normalized realized vol)
    drift: watch::Receiver<(Decimal, Decimal, Decimal)>,
    funding: watch::Receiver<Decimal>,
    derivatives: watch::Receiver<DerivativesSnapshot>,
    tide: Option<watch::Receiver<TideSnapshot>>,
    horizon: Option<watch::Receiver<HorizonSnapshot>>,
}

/// Process-lifetime registry of spawned raptor stacks, keyed by lowercase
/// underlying symbol (`"btc"`). Prevents duplicate Binance/Alpaca connections
/// across market rotations.
static CRYPTO_RAPTOR_STACKS: OnceLock<std::sync::Mutex<HashMap<String, CryptoRaptors>>> =
    OnceLock::new();

/// Supervised task spawn (respawn-on-exit/panic), mirroring `main.rs`'s intl
/// raptor supervision so a Binance disconnect or panic never silently kills a
/// signal feed.
fn spawn_supervised<F, Fut>(name: &'static str, factory: F)
where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            match tokio::spawn(factory()).await {
                Ok(()) => warn!("⚠️ Supervised feed '{name}' exited unexpectedly — respawning in 5s"),
                Err(e) if e.is_panic() => {
                    error!("💥 Supervised feed '{name}' PANICKED — respawning in 5s: {e:?}")
                }
                Err(e) => warn!("⚠️ Supervised feed '{name}' terminated ({e:?}) — respawning in 5s"),
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

/// Get (or lazily spawn) the full Raptor stack for a crypto underlying.
///
/// Spawns Price (Binance WS), Funding (FAPI), and Derivatives (FAPI) raptors
/// for any underlying; BTC additionally gets the Tide + Horizon macro raptors
/// (Alpaca IEX — degrade to defaults without `ALPACA_API_KEY_ID`). Identical
/// wiring to the intl per-asset bootstrap in `main.rs`.
fn raptor_stack_for(
    underlying: &str,
    raptor_health_tx: &Arc<watch::Sender<HashMap<String, AssetRaptorHealth>>>,
) -> CryptoRaptors {
    let registry = CRYPTO_RAPTOR_STACKS.get_or_init(Default::default);
    let mut map = registry.lock().expect("raptor stack registry poisoned");
    if let Some(stack) = map.get(underlying) {
        return stack.clone();
    }

    info!("🦖 Spawning crypto Raptor stack for '{underlying}' (US crypto wing)");
    // Route any lookup keyed by the underlying to this wing's shard. Nothing in
    // the US trader writes under a bare underlying today — every path goes
    // through Wing::asset() — but pool_for() returns None on a miss rather than
    // falling back, so an alias turns a future mistake into a redirect instead
    // of a silent dropped write. Mirrors what the Kalshi trader does.
    crate::helpers::db::alias_pool(underlying, US_CRYPTO_ASSET);
    let http = Arc::new(reqwest::Client::new());

    let (oracle_tx, oracle_rx) = watch::channel(dec!(0));
    let (velocity_tx, velocity_rx) = watch::channel((dec!(0), dec!(0), dec!(0)));
    let (drift_tx, drift_rx) = watch::channel((dec!(0), dec!(0), dec!(0)));
    let (funding_tx, funding_rx) = watch::channel(dec!(0));
    let (deriv_tx, deriv_rx) = watch::channel(DerivativesSnapshot::default());

    {
        let asset = underlying.to_string();
        let health = Arc::clone(raptor_health_tx);
        spawn_supervised("us-price-raptor", move || {
            // Published in the Binance quote asset (USDT), as before. Which
            // index Polymarket US settles its crypto markets on has not been
            // confirmed from the venue's rules; until it is, the level stays
            // what it was rather than guessing a currency. See
            // `venues::settlement_denomination` for what the choice is about.
            crate::raptors::price::run_price_raptor(
                asset.clone(), crate::venues::settlement_denomination(),
                oracle_tx.clone(), velocity_tx.clone(), drift_tx.clone(),
                Arc::clone(&health),
            )
        });
    }
    {
        let asset = underlying.to_string();
        let http_c = Arc::clone(&http);
        let health = Arc::clone(raptor_health_tx);
        spawn_supervised("us-funding-raptor", move || {
            crate::raptors::funding::run_funding_raptor(
                Arc::clone(&http_c), asset.clone(), funding_tx.clone(), Arc::clone(&health),
            )
        });
    }
    {
        let asset = underlying.to_string();
        let http_c = Arc::clone(&http);
        let health = Arc::clone(raptor_health_tx);
        spawn_supervised("us-derivatives-raptor", move || {
            crate::raptors::derivatives::run_derivatives_raptor(
                Arc::clone(&http_c), asset.clone(), deriv_tx.clone(), Arc::clone(&health),
            )
        });
    }

    // Tide + Horizon are BTC-only macro raptors sharing one Alpaca connection.
    let (tide, horizon) = if underlying == "btc" {
        let shared_quotes = crate::raptors::tide::new_shared_quote_map();
        let (tide_tx, tide_rx) = watch::channel(TideSnapshot::default());
        {
            let oracle_rx_c = oracle_rx.clone();
            let health = Arc::clone(raptor_health_tx);
            let quotes = Arc::clone(&shared_quotes);
            spawn_supervised("us-tide-raptor", move || {
                crate::raptors::tide::run_tide_raptor(
                    oracle_rx_c.clone(), tide_tx.clone(), Arc::clone(&health), Arc::clone(&quotes),
                )
            });
        }
        let (horizon_tx, horizon_rx) = watch::channel(HorizonSnapshot::default());
        {
            let velocity_rx_c = velocity_rx.clone();
            let health = Arc::clone(raptor_health_tx);
            let quotes = Arc::clone(&shared_quotes);
            spawn_supervised("us-horizon-raptor", move || {
                crate::raptors::horizon::run_horizon_raptor(
                    Arc::clone(&quotes), velocity_rx_c.clone(), horizon_tx.clone(), Arc::clone(&health),
                )
            });
        }
        (Some(tide_rx), Some(horizon_rx))
    } else {
        (None, None)
    };

    let stack = CryptoRaptors {
        oracle: oracle_rx,
        velocity: velocity_rx,
        drift: drift_rx,
        funding: funding_rx,
        derivatives: deriv_rx,
        tide,
        horizon,
    };
    map.insert(underlying.to_string(), stack.clone());
    stack
}

/// Detect the crypto underlying of a market from token-delimited words in its
/// slug + question (`"bitcoin-up-or-down-…"` → `"btc"`). Token-based so `"eth"`
/// never matches inside `"whether"` nor `"sol"` inside `"resolution"`.
fn detect_underlying(pair: &super::markets::UsMarketPair) -> Option<&'static str> {
    let text = format!("{} {}", pair.slug, pair.question).to_ascii_lowercase();
    // [E110] Every word of every coin in the table.
    for token in text.split(|c: char| !c.is_ascii_alphanumeric()).filter(|t| !t.is_empty()) {
        if let Some(coin) = crate::helpers::coins::by_title_word(token) {
            return Some(coin.slug);
        }
    }
    None
}

/// Whether a discovered US market belongs to the crypto domain.
///
/// Primary: the shared, data-driven market-class taxonomy (`classify_market` —
/// same rule table intl uses, matching venue category / leg-symbol tokens /
/// slug). Fallback: underlying detection from the slug + question tokens, so a
/// gateway with empty category metadata still routes correctly.
async fn pair_is_crypto(pair: &super::markets::UsMarketPair) -> bool {
    if let Some(pool) = db::pool() {
        let symbols = [pair.long.as_str(), pair.short.as_str()];
        let class = db::classify_market(pool, &pair.category, &symbols, &pair.slug).await;
        if class == "crypto" {
            return true;
        }
        if class != "unknown" {
            return false; // confidently classified as another domain
        }
    }
    detect_underlying(pair).is_some()
}

/// Why a single-market trading session ended — drives the outer rotation loop.
enum MarketOutcome {
    /// The market reached its close time; rotate to the next one. Positions on
    /// a still-open secondary market ride along to the next run [B159].
    Closed(Option<Box<Carry>>),
    /// A hotter market appeared and positions are flat — rotate now.
    BetterMarketFound,
    /// Global cancellation fired; exit the trader entirely.
    Cancelled,
}

/// Run the US retail trading loop until `cancel` fires.
///
/// Outer **rotation** loop: select a market, trade it until it closes, then
/// re-discover the next one. This mirrors the intl patrol's market rotation, but
/// the close trigger is each market's own `close_time` (a sports game resolves on
/// its own schedule) rather than the hourly-crypto cadence. The shared
/// [`MarketConfig::phase`] classifier and the squadron RTB/stand-down state
/// machine are reused so close semantics are identical across venues.
#[allow(clippy::too_many_arguments)]
pub async fn run_us_trader(
    venue: Arc<UsRetailVenue>,
    cag: Cag,
    raptor_health_tx: Arc<watch::Sender<HashMap<String, AssetRaptorHealth>>>,
    markets_tx: Arc<watch::Sender<HashMap<String, String>>>,
    process_heartbeat_secs: Arc<AtomicU64>,
    cancel: CancellationToken,
) {
    let filter = std::env::var(ENV_MARKET_FILTER).ok().filter(|s| !s.is_empty());
    info!("🇺🇸 US trader starting — market filter={filter:?}");
    // [E102] The venue-neutral underlyings setting. Polymarket US lists crypto
    // as BTC hourly/daily/weekly/yearly ladders only (checked 2026-11-14: no
    // ETH or SOL markets, no 15-minute markets), so its one crypto wing flies
    // whatever the venue lists and there is nothing per underlying to split.
    // Said once at startup rather than ignored in silence.
    if let Some(us) = crate::helpers::rotation::configured_underlyings() {
        info!(
            "🇺🇸 {} = {us:?}: Polymarket US runs one crypto wing over the crypto markets it lists \
             (BTC only, no 15-minute markets as of 2026-11-14); other underlyings have no markets here.",
            crate::helpers::rotation::ENV_TRADE_COINS,
        );
    }

    // Register a session with the CAG so the venue-neutral API handlers work.
    //
    // `Cag::set_session` was called in exactly one place, inside main.rs's
    // `intl_clob` block, so on this venue `Cag::session()` was always `None` and
    // every Helm endpoint answered "no venue session is registered yet — the
    // engine is still starting; retry in a few seconds", permanently and
    // misleadingly. The `Execution` implementations Helm reads the book through
    // were wired and unit-tested here but unreachable.
    //
    // `Cag::session()` returns any registered session and Helm uses only its
    // `venue`, which is one object per process, so a single registration is
    // enough. The balance is a starting figure the API refreshes; the asset name
    // is the venue's primary wing.
    {
        let startup_balance = venue.collateral().await.unwrap_or_default();
        cag.set_session(crate::cag::SessionState::new(
            startup_balance,
            US_ASSET,
            Arc::clone(&venue),
        ));
    }

    crate::venues::cancel_leftover_orders_at_startup(venue.as_ref(), crate::helpers::dynamic_config::ghosting_now()).await;
    // [B184] Before anything trades.
    crate::venues::journal::load().await;

    // Three concurrent wings over the same venue connection — sports, politics
    // and crypto — each with its own squadron, DB shard and rotation loop.
    //
    // Sports and politics were previously one "everything non-crypto" wing that
    // traded a single market at a time, so whichever category ranked first won
    // and the other never got a look: Polymarket US lists over a thousand NFL
    // markets, which meant its 133 politics markets were effectively invisible.
    // Kalshi runs three concurrent squadrons; this brings the venues level.
    // Drain the deployment queue alongside the wings, exactly as Kalshi does.
    // Operator-deployed markets run concurrently with the venue's own selection
    // — a different market on a different cadence, not a replacement for it.
    tokio::spawn(crate::venues::deployment::run_deployment_processor(
        Arc::new(UsDeploymentRunner {
            venue: Arc::clone(&venue),
            cag: cag.clone(),
            raptor_health_tx: Arc::clone(&raptor_health_tx),
            markets_tx: Arc::clone(&markets_tx),
            process_heartbeat_secs: Arc::clone(&process_heartbeat_secs),
        }),
        cag.clone(),
        cancel.clone(),
    ));

    tokio::join!(
        run_wing(
            Wing::Sports, &venue, &cag, &raptor_health_tx, &markets_tx,
            &process_heartbeat_secs, &filter, &cancel,
        ),
        run_wing(
            Wing::Politics, &venue, &cag, &raptor_health_tx, &markets_tx,
            &process_heartbeat_secs, &filter, &cancel,
        ),
        run_wing(
            Wing::Crypto, &venue, &cag, &raptor_health_tx, &markets_tx,
            &process_heartbeat_secs, &filter, &cancel,
        ),
    );
}


// ── Deployment runner ────────────────────────────────────────────────────────

/// Polymarket US's half of the shared deployment-queue consumer.
///
/// This venue previously had no consumer at all: the Control Tower offered a
/// Deploy button, `deploy_squadron` refused every request before it reached a
/// class, and the operator was told the venue "manages its own markets". It
/// does — via its wings — but that is not a reason to refuse a deployment, any
/// more than it is on Kalshi, whose rotation loop owns crypto and which still
/// accepts operator-deployed markets.
struct UsDeploymentRunner {
    venue: Arc<UsRetailVenue>,
    cag: Cag,
    raptor_health_tx: Arc<watch::Sender<HashMap<String, AssetRaptorHealth>>>,
    markets_tx: Arc<watch::Sender<HashMap<String, String>>>,
    process_heartbeat_secs: Arc<AtomicU64>,
}

/// Discover the markets a class trades, using that class's own path.
///
/// Each class discovers differently — `/v1/markets` is sports-dominated, so
/// politics and crypto go through `/v1/search` instead. The Control Tower's
/// market browser used `/v1/markets` for everything, which is why browsing
/// politics or crypto returned nothing while both wings were trading. Sharing
/// this with the wings means the browser can only ever show markets the deploy
/// runner will also find.
pub async fn discover_for_class(
    venue: &UsRetailVenue,
    class: &str,
) -> anyhow::Result<Vec<super::markets::UsMarketPair>> {
    wing_for_class(class).discover(venue).await
}

/// Does `pair` belong to `class` on this venue?
///
/// The single definition of what a Polymarket US class contains, shared by the
/// trader's wings and by the Control Tower's market browser. Kept in one place
/// deliberately: the browser previously applied no class filter at all and
/// labeled every discovered market with whatever class was asked for, so
/// browsing "politics" listed Premier League football and tennis — and a deploy
/// from that list then failed at run time, because the politics wing quite
/// correctly did not recognize a tennis match as one of its markets.
pub async fn pair_matches_class(pair: &super::markets::UsMarketPair, class: &str) -> bool {
    wing_for_class(class).claims(pair).await
}

/// The wing a deployed market belongs to.
///
/// A deployment names a class, and the wings already encode what each class
/// trades — so a deployed market runs with the same raptors, vipers and DB
/// shard as one the wing discovered itself. An unrecognized class name routes
/// to the Sports wing, but that wing only claims game moneylines
/// (`Wing::claims`), so a deployment under an unknown class on a market that
/// is not one fails at resolution rather than trading it.
pub(crate) fn wing_for_class(class: &str) -> Wing {
    match class {
        "politics" => Wing::Politics,
        "crypto" => Wing::Crypto,
        // Before this arm existed, `helm` fell through to the sports wing: a
        // Helm deployment was refused as "not a sports market", and any that got
        // through registered as `Custom("US-SPORTS")`, so `is_helm()` was false
        // and the squadron ran the sports viper set instead of Helm.
        c if c == crate::vipers::helm_impl::KIND => Wing::Helm,
        _ => Wing::Sports,
    }
}

#[async_trait::async_trait]
impl crate::venues::deployment::DeploymentRunner for UsDeploymentRunner {
    fn venue_label(&self) -> &'static str { "Polymarket US" }

    async fn run_pinned(
        &self,
        dep: &crate::helpers::db::PendingDeployment,
        cancel: CancellationToken,
    ) -> anyhow::Result<()> {
        let market_id = dep.market_id.as_str();
        let class = dep.market_type.as_str();
        let wing = wing_for_class(class);

        // Helm resolves its market directly, because it has no wing to discover
        // through: the operator names the market and Helm carries no view about
        // what kind of market it should be. Everything else resolves against its
        // wing's discovery, so a deployed market is the same shape as a rotated
        // one — the gateway has no single "market by id" call returning paired
        // legs, which is why `market_by_slug` exists.
        let pair = if wing == Wing::Helm {
            let slug = crate::venues::us::markets::bare_symbol(market_id);
            let m = self.venue.market_by_slug(slug).await
                .map_err(|e| anyhow::anyhow!("Helm market lookup failed for {slug}: {e}"))?
                .ok_or_else(|| anyhow::anyhow!("the venue does not list market {slug}"))?;
            crate::venues::us::markets::pair_markets(vec![m])
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!(
                    "market {slug} is listed but has no tradeable instrument pair"
                ))?
        } else {
            let pairs = wing.discover(&self.venue).await
                .map_err(|e| anyhow::anyhow!("{class} discovery failed: {e}"))?;
            pairs.into_iter()
                .find(|p| p.slug == market_id)
                .ok_or_else(|| anyhow::anyhow!(
                    "market {market_id} is no longer listed under {class} — it may have closed"
                ))?
        };
        // The class is a definition, not a label: a market the wing does not
        // claim runs on no wing. Refusing here is what makes the seeder's
        // class filter above hold for hand deployments too, and it names the
        // reason instead of trading something the class cannot price.
        if !wing.claims(&pair).await {
            anyhow::bail!(
                "market {market_id} (\"{}\", category {:?}, type {:?}) is not a {class} market on this venue",
                pair.question, pair.category, pair.market_type,
            );
        }

        info!("📋 Deploying {class} squadron on \"{}\" [{}]", pair.question, pair.slug);
        let outcome = trade_one_market(
            &self.venue,
            &self.cag,
            &self.raptor_health_tx,
            &self.markets_tx,
            &self.process_heartbeat_secs,
            &cancel,
            &dep.viper_budgets,
            wing,
            UsMarketSelection { primary: pair, maker: None },
            Some(dep.id.as_str()),
            None,
        ).await;
        let _ = outcome;

        // A Helm squadron's open intents go with it, whichever way the loop ended.
        //
        // The intl path does this inside `patrol_impl`'s retirement arm, which
        // these venue loops never reach: they run their own loop over the shared
        // `evaluate_strategies` rather than `squadron.patrol()`. Without this a
        // finished Helm squadron leaves its intents open forever, and they still
        // count against `helm_max_open_intents` — two of them block every future
        // intent on the instance.
        if wing == Wing::Helm {
            if let Some(sq) = db::deployment_squadron(&dep.id).await {
                if let Some(pool) = db::pool_for(US_HELM_ASSET) {
                    let n = crate::helpers::helm::close_open_for_squadron(
                        &pool, &sq, "the squadron's market loop ended",
                    ).await;
                    if n > 0 {
                        info!("🧭 Squadron [{sq}] closed {n} open Helm intent(s): market loop ended");
                    }
                } else {
                    warn!("🧭 Squadron [{sq}]: no `{US_HELM_ASSET}` pool — open Helm intents were NOT closed");
                }
            }
        }
        info!("📋 Deployed {class} squadron finished");
        Ok(())
    }

    async fn select_market(
        &self,
        class: &str,
        max_days_to_close: u32,
        min_liquidity_usd: f64,
    ) -> Option<String> {
        let wing = wing_for_class(class);
        let pairs = match wing.discover(&self.venue).await {
            Ok(p) => p,
            Err(e) => {
                warn!("📋 Auto-deploy {class} discovery failed: {e}");
                return None;
            }
        };
        // Only markets the wing actually claims. This step was missing: the
        // seeder chose from everything `/v1/markets` returned — the sports
        // wing's discovery is the venue's whole unfiltered listing — and on
        // 2026-08-30 the soonest-closing entry in it was a Miami temperature
        // market, which then held the sports slot. The wing's own rotation
        // loop and the Control Tower browser both applied `claims`; the
        // seeder is the path that did not.
        let mut claimed = Vec::with_capacity(pairs.len());
        for p in pairs {
            if wing.claims(&p).await {
                claimed.push(p);
            }
        }
        let now = Utc::now();
        let max_secs = max_days_to_close as i64 * 86_400;

        // Sports goes to a game the bookmaker board can actually price, not to
        // whatever closes soonest. `claims` alone is not enough: it admits every
        // game market the venue lists, and on 2026-09-27 this venue's soonest-
        // closing sports entries were Setka Cup table tennis and ITF women's
        // qualifiers. Those churn on a roughly twenty-minute cycle, so ordering by
        // soonest close systematically picked the one nearest its end and the
        // deployment then failed re-resolving a market that had already closed
        // ("no longer listed under sports"), over and over. The board covers
        // neither competition, so even a deployment that won the race handed the
        // sports squadron a game no Viper could price.
        //
        // `board_coverage` is the same rule the Kalshi selector uses, which is why
        // it lives in the ledger rather than in either venue: it takes the best
        // PRE-GAME candidate the board holds a line for, so the choice is a game
        // with a consensus and a kick-off still ahead of it. That also retires the
        // race as a side effect, since a board game kicks off hours out rather
        // than minutes.
        //
        // Idle is the intended answer when nothing is covered. It follows that an
        // operator running with the Sports Line Ledger switched off gets no sports
        // squadron on this venue at all, which is the honest reading of an empty
        // board: without the ledger there is no signal behind the slot.
        if class == "sports" {
            let board = crate::raptors::sports_ledger::board();
            let candidates: Vec<(String, String, f64)> = claimed.iter().map(|p| {
                let (yes, no) = crate::venues::us::sports::board_leg_ids(&p.slug);
                (yes, no, p.volume)
            }).collect();
            let cov = crate::raptors::sports_ledger::board_coverage(&candidates, &board, now);
            // Only when the picture has actually moved: this branch is reached on
            // every seeder pass for as long as the slot stays empty.
            let speak = crate::raptors::sports_ledger::coverage_changed("Polymarket US", &cov);
            return match cov.best {
                Some(i) => {
                    // A selection is an event, not a state: always worth a line.
                    info!(
                        "📋 Polymarket US sports: {} of {} game(s) on the bookmaker board, {} \
                         pre-game — selecting {}",
                        cov.on_board, claimed.len(), cov.pre_game, claimed[i].slug,
                    );
                    Some(claimed[i].slug.clone())
                }
                None => {
                    if speak {
                        info!(
                            "📋 Polymarket US sports: none of {} open game(s) are on the bookmaker \
                             board pre-game ({} on board, {} pre-game) — leaving the sports slot \
                             idle rather than deploying onto a game nothing can price",
                            claimed.len(), cov.on_board, cov.pre_game,
                        );
                    }
                    None
                }
            };
        }

        claimed.into_iter()
            .filter(|p| match p.close_time {
                // A market with no close time is "always open" by this venue's
                // convention and passes the horizon rather than being dropped.
                None => true,
                Some(ct) => {
                    let left = (ct - now).num_seconds();
                    left > 0 && left <= max_secs
                }
            })
            // The gateway reports no volume, so 0 means "not reported" rather
            // than "no interest" and passes the floor — the same rule the
            // market browser applies to this venue. Only a reported figure
            // below the floor excludes.
            .filter(|p| !(p.volume > 0.0 && p.volume < min_liquidity_usd))
            // Soonest close first, NOT highest volume: the Polymarket US
            // gateway reports no volume, so every pair is 0 and a max_by on it
            // returns whichever the iterator happened to reach first. Closing
            // soonest is at least a real ordering, and it favors a market that
            // will resolve inside a session rather than a 2026 future.
            .min_by_key(|p| p.close_time.unwrap_or(chrono::DateTime::<Utc>::MAX_UTC))
            .map(|p| p.slug)
    }
}

/// Run one wing's market rotation loop until `cancel` fires: select a market
/// in the wing's domain, trade it until it closes, re-discover the next one.

/// How long a switched-off wing waits before re-reading its switch.
const AUTO_DEPLOY_RECHECK_SECS: u64 = 30;

/// Is this wing allowed to go looking for a market?
///
/// Crypto is always allowed: it is the venue's own rotation, the equivalent of
/// Kalshi's crypto loop, and is not one of the classes the switches govern.
async fn wing_auto_deploy_enabled(wing: Wing) -> bool {
    // The live broadcast, not a DB read: this runs every 30 s per idle wing for
    // as long as the wing stays off, and the DB path used to write a history
    // row per call. The DB read covers only the pre-registration window.
    let cfg = match crate::helpers::dynamic_config::global_config_tx() {
        Some(tx) => tx.borrow().clone(),
        None => DynamicConfig::load_or_default().await,
    };
    match wing {
        Wing::Politics => cfg.auto_deploy_politics,
        Wing::Sports => cfg.auto_deploy_sports,
        Wing::Crypto => true,
        // Never auto-deployed: a Helm squadron exists only because an operator
        // took the helm on a specific market.
        Wing::Helm => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_wing(
    wing: Wing,
    venue: &Arc<UsRetailVenue>,
    cag: &Cag,
    raptor_health_tx: &Arc<watch::Sender<HashMap<String, AssetRaptorHealth>>>,
    markets_tx: &Arc<watch::Sender<HashMap<String, String>>>,
    process_heartbeat_secs: &Arc<AtomicU64>,
    filter: &Option<String>,
    cancel: &CancellationToken,
) {
    // ── Idle-time snapshot heartbeat ─────────────────────────────────────────
    // Market discovery can spin for hours off-hours (5-min retries), during
    // which trade_one_market — and its 30 s sync_dashboard — never runs. The
    // dashboard then serves the stale last-session snapshot (2026-08-08: a
    // June baseline showed "$120.00 ▲ $0.00" while the balance card sat empty).
    // This task writes a fresh snapshot every 60 s whenever the trade loop is
    // NOT active; the trade loop's own 30 s sync takes over when it is.
    let trading_active = Arc::new(AtomicBool::new(false));
    if let Some(snap_pool) = db::pool_for(wing.asset()) {
        let venue_bg = Arc::clone(venue);
        let sq_bg = wing.asset().to_string();
        let active_bg = Arc::clone(&trading_active);
        let cancel_bg = cancel.clone();
        tokio::spawn(async move {
            let Some(starting) = crate::venues::core::starting_collateral(
                venue_bg.as_ref(), &cancel_bg, COLLATERAL_RETRY_SECS).await else { return };
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = cancel_bg.cancelled() => return,
                    _ = tick.tick() => {}
                }
                if active_bg.load(AtomicOrdering::Relaxed) { continue; }
                sync_dashboard(&sq_bg, venue_bg.as_ref(), &snap_pool, None, None, starting, None, crate::venues::core::DashboardSync::Scheduled).await;
            }
        });
    }

    // [B159] Positions handed on from the last run's secondary market.
    let mut carry: Option<Carry> = None;
    // [B79] Only the first selection after a start looks for held markets: in
    // between, a position on a market left behind was carried or sold.
    let mut first_selection = true;
    loop {
        if cancel.is_cancelled() {
            return;
        }

        // A retired instance hunts for no market: its replacement owns the
        // account (helpers::migration).
        if crate::helpers::migration::is_retired() {
            if wait_or_cancel(cancel, AUTO_DEPLOY_RECHECK_SECS).await {
                return;
            }
            continue;
        }

        // ── Auto-deploy switch ───────────────────────────────────────────────
        // The same two switches that decide whether Kalshi seeds a politics or
        // sports squadron decide whether this wing hunts for a market. Without
        // this the operator would have a control on one venue and not the other,
        // which is the asymmetry the switches exist to remove.
        //
        // Checked here rather than at spawn so a switch takes effect without a
        // restart: a wing turned off idles between its markets instead of dying,
        // and picks up again when it is turned back on. Positions already open
        // are unaffected — this gates the hunt for the NEXT market, and an
        // in-flight one runs to its close.
        if !wing_auto_deploy_enabled(wing).await {
            debug!("{} wing idle — auto-deploy switched off", wing.label());
            if wait_or_cancel(cancel, AUTO_DEPLOY_RECHECK_SECS).await {
                return;
            }
            continue;
        }

        // ── Select a tradeable market (retry until one matches or cancelled) ──
        let mut selection = match select_market(venue, filter, cancel, process_heartbeat_secs, wing).await {
            Some(p) => p,
            None => return, // cancelled during discovery
        };
        // [B159] Carried positions keep their market: the secondary is pinned
        // to it for this run, whatever the board would have picked.
        if let Some(c) = &carry {
            let already = selection.maker.as_ref().is_some_and(|m| m.slug == c.maker_slug) || selection.primary.slug == c.maker_slug;
            if !already {
                let now = Utc::now();
                let found = match c.maker.clone() {
                    Some(p) => Some(p),
                    None => match wing.discover(venue).await {
                        Ok(ps) => ps.into_iter().find(|p| p.slug == c.maker_slug),
                        Err(e) => { warn!("📌 US {} wing: carried secondary {} could not be read: {e}", wing.label(), c.maker_slug); None }
                    },
                }
                .filter(|p| p.close_time.is_some_and(|t| t > now));
                match found {
                    Some(p) => {
                        info!("📌 US {} wing: secondary market pinned to \"{}\" — {} carried position(s) are managed there", wing.label(), p.question, c.guards.len());
                        selection.maker = Some(p);
                    }
                    None => warn!("📌 US {} wing could not keep the carried secondary market {} (not listed or closed) — its {} position(s) are left to settle", wing.label(), c.maker_slug, c.guards.len()),
                }
            }
        }

        if std::mem::take(&mut first_selection) {
            fly_held_markets(venue, wing, &mut selection).await;
        }

        // Per-market cancellation — a child of `cancel`, fired on rotation so this
        // market's WS feeds drain cleanly (mirrors intl's `ws_cancel`). It also
        // completes automatically if the global `cancel` fires.
        let market_cancel = cancel.child_token();

        trading_active.store(true, AtomicOrdering::Relaxed);
        let outcome = trade_one_market(
            venue,
            cag,
            raptor_health_tx,
            markets_tx,
            process_heartbeat_secs,
            &market_cancel,
            // The wing picked this market, so no operator budget applies.
            &Default::default(),
            wing,
            selection,
            None,
            carry.take(),
        ).await;
        trading_active.store(false, AtomicOrdering::Relaxed);

        // Tear down this market's feeds before re-discovering.
        market_cancel.cancel();

        match outcome {
            MarketOutcome::Cancelled => return,
            MarketOutcome::BetterMarketFound => {
                info!("🔀 US {} wing rotation — hotter market found, switching", wing.label());
                // No pause: the new market is already live and liquid.
            }
            MarketOutcome::Closed(carried) => {
                carry = carried.map(|c| *c);
                info!("🔁 US {} wing market closed — rotating to next market", wing.label());
                // Brief pause so we don't hammer discovery the instant a market
                // resolves (its replacement may not be listed yet).
                if wait_or_cancel(cancel, DISCOVERY_RETRY_SECS).await {
                    return;
                }
            }
        }
    }
}

/// [B79] After a restart, fly the markets the wing already holds a position on:
/// another market would leave that position with no viper. On the crypto wing a
/// longer-dated market takes the secondary slot; otherwise it is the primary.
async fn fly_held_markets(venue: &Arc<UsRetailVenue>, wing: Wing, selection: &mut UsMarketSelection) {
    let Some(pool) = db::pool_for(wing.asset()) else { return };
    let squadron_id = format!("{}-open", wing.asset().to_lowercase());
    let Some(held) = crate::venues::restore::read_at_start(
        &format!("[{squadron_id}] held markets"), || crate::venues::restore::held_markets(&pool, &squadron_id),
    ).await else { return };
    if held.iter().all(|h| selection.flies(h)) { return; }
    let Some(board) = crate::venues::restore::read_at_start(
        &format!("[{squadron_id}] the board, for held markets"), || wing.discover(venue),
    ).await else { return };
    place_held(&squadron_id, wing, selection, &held, &board, Utc::now());
}

/// Put the held markets the wing's own pick left out in the slots they are
/// flown in; `held` is most important first.
fn place_held(squadron_id: &str, wing: Wing, selection: &mut UsMarketSelection, held: &[String], board: &[super::markets::UsMarketPair], now: chrono::DateTime<Utc>) {
    let (mut primary_held, mut maker_held) = (
        // A slot whose market is itself held is never given away.
        held.contains(&selection.primary.slug),
        selection.maker.as_ref().is_some_and(|m| held.contains(&m.slug)),
    );
    for slug in held {
        if selection.flies(slug) { continue; }
        let Some(p) = board.iter().find(|p| &p.slug == slug && p.close_time.is_none_or(|c| c > now)).cloned() else {
            warn!("📌 [{squadron_id}] holds a position on {slug}, which is not listed any more — left to settle");
            continue;
        };
        let long_dated = p.close_time.is_some_and(|c| (c - now).num_seconds() > MAX_CLOSE_SHORT_SECS);
        let secondary = wing == Wing::Crypto && long_dated;
        let taken = if secondary { std::mem::replace(&mut maker_held, true) } else { std::mem::replace(&mut primary_held, true) };
        if taken {
            warn!("📌 [{squadron_id}] also holds a position on \"{}\", but another held market has the slot — left to settle", p.question);
            continue;
        }
        info!("📌 [{squadron_id}] flying \"{}\" again: a position is held there from before the restart", p.question);
        if secondary { selection.maker = Some(p) } else { selection.primary = p }
    }
}

/// Discover markets and pick one to trade, skipping any already closed or closing
/// within [`MIN_TIME_TO_CLOSE_SECS`]. Retries until a market matches or `cancel`
/// fires. Returns `None` only on cancellation.
/// Longest time-to-close still treated as a short-cadence ("hourly") market.
/// Venue structure rather than a tuning parameter, which is why it is a constant
/// here and not a Control Tower knob — it describes how Polymarket US lists
/// crypto markets, not a preference about them. Mirrors the Kalshi trader's
/// MAX_CLOSE_SHORT_SECS so the two venues classify the same way.
const MAX_CLOSE_SHORT_SECS: i64 = 7_200; // 2h
/// Longest time-to-close considered for the secondary maker market.
const MAX_CLOSE_MAKER_SECS: i64 = 129_600; // 36h

/// The pair of markets a wing trades at once.
///
/// US previously selected a single market and then aliased `maker_market` to it,
/// so Maker and FairValue — both of which declare `venue() == "Window/Daily"` —
/// were quoting on an hourly market they were never designed for: an hour rather
/// than a day for a resting quote to fill, and every rotation eating the
/// inventory. Kalshi and the intl CLOB both split these; US now does too.
struct UsMarketSelection {
    primary: super::markets::UsMarketPair,
    /// Longer-dated market on the same underlying for passive quotes. None for
    /// the general wing, whose event markets have no hourly/daily pair, and for
    /// any underlying that happens to list only one cadence.
    maker: Option<super::markets::UsMarketPair>,
}

impl UsMarketSelection {
    fn flies(&self, slug: &str) -> bool {
        self.primary.slug == slug || self.maker.as_ref().is_some_and(|m| m.slug == slug)
    }
}

/// Ordering of short-dated markets for the primary slot: one-hour first.
fn hourly_rank(window_secs: Option<i64>) -> u8 {
    match window_secs { Some(3600) => 0, Some(_) => 1, None => 2 }
}

async fn select_market(
    venue: &Arc<UsRetailVenue>,
    filter: &Option<String>,
    cancel: &CancellationToken,
    process_heartbeat_secs: &AtomicU64,
    wing: Wing,
) -> Option<UsMarketSelection> {
    loop {
        if cancel.is_cancelled() {
            return None;
        }
        // Keep the OS watchdog satisfied while we poll for a tradeable market —
        // discovery can legitimately take many minutes (off-hours, thin slate).
        touch_heartbeat(process_heartbeat_secs);
        match wing.discover(venue).await {
            Ok(markets) if !markets.is_empty() => {
                info!(
                    "📊 Discovered {} binary markets. First 5: {}",
                    markets.len(),
                    markets.iter()
                        .take(5)
                        .map(|m| format!("\"{}\"", m.question))
                        .collect::<Vec<_>>()
                        .join(", ")
                );

                // Drop markets already closed or too close to close to be worth
                // entering — no point committing capital we can't work first.
                let now = Utc::now();
                let total_pairs = markets.len();
                let mut tradeable: Vec<_> = markets.into_iter()
                    .filter(|m| match m.close_time {
                        Some(c) => (c - now).num_seconds() > MIN_TIME_TO_CLOSE_SECS,
                        None => true, // always-open market
                    })
                    .collect();

                // Partition by market domain so each wing hunts its own class:
                // the crypto wing takes crypto-class markets, the general wing
                // takes everything else (avoids both wings trading one market).
                let before_class = tradeable.len();
                let mut classed = Vec::with_capacity(tradeable.len());
                for m in tradeable.drain(..) {
                    if wing.claims(&m).await {
                        classed.push(m);
                    }
                }
                let tradeable = classed;
                if tradeable.is_empty() && before_class > 0 {
                    info!(
                        "US {} wing: {before_class} tradeable pair(s), none in this wing's domain — retrying",
                        wing.label()
                    );
                }

                if tradeable.is_empty() {
                    warn!(
                        "US trader: {total_pairs} pair(s) found but all closed or closing within {MIN_TIME_TO_CLOSE_SECS}s — retrying"
                    );
                } else {
                    // Split by cadence the way Kalshi does: short-dated leads,
                    // longer-dated backs it for passive quotes.
                    let now = Utc::now();
                    let secs_to_close = |m: &super::markets::UsMarketPair| {
                        m.close_time.map(|c| (c - now).num_seconds())
                    };
                    let (mut short, long): (Vec<_>, Vec<_>) = tradeable.into_iter()
                        .partition(|m| secs_to_close(m).is_some_and(|s| s <= MAX_CLOSE_SHORT_SECS));
                    // Among the short-dated markets the one-hour shape comes first,
                    // the shape the hour-trained Vipers (GBoost, Momentum, Time Decay)
                    // exist for; a stable sort keeps discovery's order within a shape.
                    short.sort_by_key(|m| hourly_rank(crate::helpers::time::window_secs_from_question(&m.question)));

                    let apply_filter = |candidates: Vec<super::markets::UsMarketPair>| {
                        match filter {
                            Some(f) => {
                                let fl = f.to_lowercase();
                                candidates.into_iter().find(|m| {
                                    m.slug.to_lowercase().contains(&fl)
                                        || m.question.to_lowercase().contains(&fl)
                                })
                            }
                            None => candidates.into_iter().next(),
                        }
                    };

                    // Prefer a short-dated primary, but fall back to the longer
                    // set rather than idling — that is what this did before the
                    // split, and an always-open market has no close time at all.
                    let selected = apply_filter(short).or_else(|| apply_filter(long.clone()));

                    if let Some(m) = selected {
                        // Only the crypto wing has an hourly/daily pair to match
                        // on; general-wing event markets do not, and pairing two
                        // unrelated events would be worse than none.
                        let maker = if wing == Wing::Crypto {
                            let underlying = detect_underlying(&m);
                            long.into_iter().find(|c| {
                                c.slug != m.slug
                                    && detect_underlying(c) == underlying
                                    && secs_to_close(c).is_some_and(|s| s <= MAX_CLOSE_MAKER_SECS)
                                    && secs_to_close(c) > secs_to_close(&m)
                            })
                        } else {
                            None
                        };

                        info!(
                            "🎯 US primary: \"{}\" [YES={} / NO={}] close={:?}",
                            m.question, m.long, m.short, m.close_time
                        );
                        match &maker {
                            Some(mk) => info!(
                                "🎯 US maker:   \"{}\" close={:?}",
                                mk.question, mk.close_time,
                            ),
                            // Worth saying out loud: Maker and FairValue fall back
                            // to the primary, which is not what they are tuned for.
                            None if wing == Wing::Crypto => info!(
                                "🎯 US maker:   none found for this underlying — passive quotes will use the primary"
                            ),
                            None => {}
                        }
                        return Some(UsMarketSelection { primary: m, maker });
                    }
                    warn!("US trader: no active market matched filter {filter:?} — retrying");
                }
            }
            Ok(_) => warn!("US trader: no active binary markets — retrying"),
            Err(e) => warn!("US trader: market discovery failed: {e} — retrying"),
        }
        if wait_or_cancel(cancel, DISCOVERY_RETRY_SECS).await {
            return None;
        }
    }
}

/// [B159] Guards on a still-open secondary market, handed from one market run
/// to the next at the primary's close instead of being sold (see the Kalshi
/// twin). The rotation loop pins the next run's secondary to this market.
#[derive(Debug)]
struct Carry {
    maker_slug: String,
    guards: PositionMap,
    /// The secondary market itself, as the closing run knew it: the next run
    /// is pinned to it without a network call, so a failed lookup at the top
    /// of the hour cannot strand the carried positions.
    maker: Option<super::markets::UsMarketPair>,
}

/// A secondary market closing sooner than this is not carried: its positions
/// are sold at the primary's close as before.
const CARRY_MIN_SECS: i64 = 1800;

/// [B159] Take out of the map the fill-confirmed guards this squadron holds on
/// the secondary market when it closes at least [`CARRY_MIN_SECS`] after `now`.
async fn carry_from(
    squadron_id: &str,
    positions: &Arc<Mutex<PositionMap>>,
    maker_cfg: Option<&MarketConfig>,
    maker_slug: Option<&str>,
    now: chrono::DateTime<Utc>,
) -> Option<Carry> {
    let (mcfg, slug) = (maker_cfg?, maker_slug?);
    let close = mcfg.market_close_time?;
    if (close - now).num_seconds() < CARRY_MIN_SECS {
        return None;
    }
    let mut map = positions.lock().await;
    let keys: Vec<PositionKey> = map.iter()
        .filter(|(k, p)| k.squadron == squadron_id
            && (k.market == mcfg.yes_token || k.market == mcfg.no_token)
            && p.shares > Decimal::ZERO
            && p.fill_confirmed_at.is_some())
        .map(|(k, _)| k.clone())
        .collect();
    if keys.is_empty() {
        return None;
    }
    let guards: PositionMap = keys.into_iter().filter_map(|k| map.remove(&k).map(|p| (k, p))).collect();
    Some(Carry { maker_slug: slug.to_string(), guards, maker: None })
}

/// Trade a single market until it closes ([`MarketOutcome::Closed`]) or the
/// trader is cancelled ([`MarketOutcome::Cancelled`]). The caller rotates to the
/// next market on `Closed`.
#[allow(clippy::too_many_arguments)]
async fn trade_one_market(
    venue: &Arc<UsRetailVenue>,
    cag: &Cag,
    raptor_health_tx: &Arc<watch::Sender<HashMap<String, AssetRaptorHealth>>>,
    markets_tx: &Arc<watch::Sender<HashMap<String, String>>>,
    process_heartbeat_secs: &AtomicU64,
    cancel: &CancellationToken,
    // Per-viper capital budgets the operator set in the deploy dialog. Empty for
    // a rotated market, which nobody chose the exposure for.
    viper_budgets: &std::collections::HashMap<String, f64>,
    wing: Wing,
    selection: UsMarketSelection,
    // The `deployment_queue` row this market was deployed from, so the row can
    // learn which squadron it produced. `None` for the wings' own rotation.
    deployment_id: Option<&str>,
    // [B159] Positions the last run carried on its still-open secondary market.
    carry_in: Option<Carry>,
) -> MarketOutcome {
    let asset = wing.asset();
    let pair = selection.primary;
    let maker_pair = selection.maker;

    // ── Crypto wing: Raptor intelligence + strike price ──────────────────────
    // Spawn (or reuse) the live Raptor stack for the market's underlying and
    // parse the strike from the question (fallback: historical price lookup at
    // the timestamp in the description — same chain intl uses). These feed the
    // oracle/velocity/funding/derivatives snapshot fields the intelligence-
    // driven vipers (Momentum, GBoost, Basis, FairValue, …) gate on.
    let mut detected_underlying: Option<String> = None;
    let (raptors, strike_price) = if wing == Wing::Crypto {
        let underlying = detect_underlying(&pair).unwrap_or("btc");
        detected_underlying = Some(underlying.to_string());
        let stack = raptor_stack_for(underlying, raptor_health_tx);
        let mut strike = extract_strike_price(&pair.question);
        if strike.is_none() {
            let http = reqwest::Client::new();
            let sym = underlying.to_uppercase();
            strike = fetch_historical_strike_price(&http, &sym, &pair.description).await;
            if strike.is_none() {
                strike = fetch_historical_strike_price(&http, &sym, &pair.question).await;
            }
        }
        info!(
            "🧠 US crypto wing: underlying={underlying} strike={strike:?} for \"{}\"",
            pair.question
        );
        (Some(stack), strike)
    } else {
        (None, None)
    };

    // ── Register a squadron with the CAG so the Control Tower lists it ────────
    // The US venue runs a standalone arb loop (no intl-style patrol), but the
    // dashboard reads squadrons from the CAG registry — so without this the UI
    // shows zero squadrons even though the venue is live.
    let squadron = register_us_squadron(cag, &pair, wing, raptors.as_ref(), strike_price, cancel);
    let squadron_id = squadron.id.clone();
    // [E130] Out of `ctx.peers` the moment this loop returns, by any path.
    let _peers_retire = crate::vipers::scripted::peers::RetireOnDrop(squadron_id.clone());
    if let Some(dep_id) = deployment_id {
        crate::helpers::db::set_deployment_squadron(dep_id, &squadron_id).await;
    }
    // Previous tick's ghost mode, so the registry is swept on the LIVE edge rather
    // than on every live tick: a level-triggered clear takes the registry's global
    // lock and walks the whole map on each pass to do nothing. Starts true so a
    // market entered live sweeps once.
    let mut was_ghosting = true;
    // Start this market clean of simulated resting quotes.
    //
    // Cleared on the way IN rather than on each way out, because there are many
    // return paths and only one entry. Kalshi and Polymarket US tear down through
    // `Cag::update_state`, which rewrites a summary string and does NOT call
    // `Squadron::stand_down`, so the stand-down hook that clears the registry on
    // intl never runs here. Without this a rotation orphaned that market's quotes
    // for the life of the process; worse, rotation keeps the same squadron id and
    // can return to a ticker traded earlier, so a quote frozen hours ago became
    // priceable again and crossed immediately into a fabricated entry. The stale
    // key also BLOCKED quoting, because `rest` refuses an occupied key.
    crate::helpers::ghost_quotes::clear_squadron(&squadron_id);

    // Seed the squadron's Viper config so the detail view's strategy cards render.
    seed_squadron_config(&squadron_id, viper_budgets).await; // US wings are not per underlying: never held

    // Classify the market's domain and link it to its eligible raptors/vipers via
    // the shared, venue-neutral taxonomy (same path intl uses).
    let market_class = squadron.classify_and_link().await;
    // Carried into every tick's StrategyContext: the class is what a viper
    // asks to know what kind of market it is looking at.
    let market_class_for_ctx = market_class.clone();
    // Filing dimensions for this market's rows. The general wing hunts sports
    // and politics, which have no underlying instrument at all — `None` here is
    // the correct value, not a missing one.
    let mut scope = TradeScope::new(
        asset,
        US_VENUE,
        Some(market_class.clone()),
        detected_underlying.clone(),
    );

    // Rename the squadron to describe what it hunts (its market class).
    cag.update_name(&squadron_id, us_squadron_name(&market_class));

    // Resolve the vipers meaningful for this market class and instantiate exactly
    // those strategy impls from the shared registry.
    // [E86] Created before the viper list is read, so a script saved between
    // the two is attached on the first tick rather than missed.
    let mut script_attacher = crate::vipers::scripted::Attacher::new(&squadron_id, asset, &market_class);
    let viper_kinds = match db::pool() {
        Some(p) => db::vipers_for_class(p, &market_class).await,
        None => Vec::new(),
    };
    let mut strategies = StrategyRegistry::create_strategies_for_kinds(&viper_kinds);
    script_attacher.sync(&mut strategies);
    info!(
        "🎯 US loop will run {} viper(s) for class '{}': {:?}",
        strategies.len(),
        market_class,
        strategies.iter().map(|s| s.name()).collect::<Vec<_>>()
    );
    if strategies.is_empty() {
        warn!("US trader: no runnable vipers for class '{market_class}' — dashboard only");
    }

    // Venue-neutral market config (now carrying the real close time, so the
    // shared phase classifier can drive wind-down / rotation) + position map.
    //
    // The fee is the lower of the market's published coefficient and the
    // account's tier (`market_fee_bps`), as the per-share ceiling the flat
    // `fee_bps` unit carries (238 bps for 0.095). It was hard-coded to zero
    // until 2026-09-09 on the belief that this venue charged no taker fee.
    let fee_bps = market_fee_bps(&pair);
    let market_cfg = MarketConfig {
        yes_token: pair.long.clone(),
        no_token: pair.short.clone(),
        market_name: pair.question.clone(),
        market_close_time: pair.close_time,
        strike_price,
        window_secs: crate::helpers::time::window_secs_from_question(&pair.question),
        is_neg_risk: false,
        condition_id: String::new(),
        yes_fee_bps: fee_bps,
        no_fee_bps: fee_bps,
    };
    // GBoost plan B's training store for this venue is written live: Polymarket
    // US publishes neither prints nor price history, so a one-hour BTC market is
    // recorded while it is flown (mids once a minute) and settled by the pipeline
    // afterwards. See `vipers::gboost_planb_record`.
    let mut recorder = match (market_cfg.window_secs, detected_underlying.as_deref(), pair.close_time) {
        (Some(3600), Some("btc"), Some(close)) => Some(crate::vipers::gboost_planb_record::HourlyRecorder::new(
            &pair.slug, pair.long.as_str(), pair.short.as_str(), close.timestamp(), strike_price.and_then(|k| k.to_f64()),
        )),
        _ => None,
    };
    // Secondary market the Window/Daily vipers quote on. Its own close time
    // matters: it is typically hours later than the primary's, which is the
    // whole reason a resting quote has a chance of filling there.
    let maker_cfg = maker_pair.as_ref().map(|mk| {
        let fee_bps = market_fee_bps(mk);
        MarketConfig {
            yes_token: mk.long.clone(),
            no_token: mk.short.clone(),
            market_name: mk.question.clone(),
            market_close_time: mk.close_time,
            strike_price,
            window_secs: crate::helpers::time::window_secs_from_question(&mk.question),
            is_neg_risk: false,
            condition_id: String::new(),
            yes_fee_bps: fee_bps,
            no_fee_bps: fee_bps,
        }
    });
    let mut initial: PositionMap = HashMap::new();
    if let Some(c) = carry_in {
        let here = maker_pair.as_ref().is_some_and(|m| m.slug == c.maker_slug) || pair.slug == c.maker_slug;
        let ours = c.guards.keys().all(|k| k.squadron == squadron_id);
        if here && ours {
            info!("📌 [{squadron_id}] {} position(s) carried onto this run on {}", c.guards.len(), c.maker_slug);
            initial = c.guards;
        } else {
            warn!(
                "📌 [{squadron_id}] {} carried position(s) on {} are not on this run's markets — left to settle (their rows stay; the sweep books them)",
                c.guards.len(), c.maker_slug,
            );
        }
    }
    let positions: Arc<Mutex<PositionMap>> = Arc::new(Mutex::new(initial));
    // Shared, venue-neutral order lifecycle engine (Option C). Drives fill-confirm,
    // stale-cancel, and naked-leg flatten off the `Execution` trait surface.
    let lifecycle = OrderLifecycle::shared(LifecycleConfig::us(), squadron_id.clone());
    // Upgrade fill confirmation to event-precise via the venue's private
    // account feed (`/v1/ws/private` → `subscribe_fills`); reconcile polling
    // remains the cancel/flatten path and the fallback backstop.
    let _fill_listener = lifecycle.spawn_fill_listener(Arc::clone(&venue), Arc::clone(&positions));
    let market_started_at = Utc::now();

    // Publish Raptor telemetry + active market so the squadron detail panels
    // populate (both feed `/api/status`).
    publish_us_raptor_health(raptor_health_tx, asset, true);
    publish_us_strategy_market(markets_tx, &squadron_id, &viper_kinds, &pair.question);
    // [E95] Each viper on the market its role trades: window vipers on the
    // window market when this wing has one (the crypto wing), ultra-short
    // vipers on none (no 15-minute listings on this venue). The squadron page
    // shows the window market too, as on the other venues.
    let maker_q = maker_pair.as_ref().map(|mk| mk.question.clone());
    publish_us_roles(markets_tx, &squadron_id, &strategies, maker_q.as_deref());
    if let Some(q) = &maker_q {
        cag.update_maker_market(&squadron_id, q.clone());
    }

    // ── Stream both legs' order books (tied to the per-market cancel token) ───
    let ws_url = venue.markets_ws_url();
    let ws_auth = venue.ws_auth();
    let default_feed: PriceState = (dec!(0), dec!(0), dec!(1), dec!(0), Utc::now(), dec!(0), dec!(0));
    // ONE subscription per market, not one per leg.
    //
    // Both legs share the venue's identifier, so subscribing with each of them
    // opened two streams for the same book and then treated them as two
    // independent sides — the NO side mirrored the YES side instead of being its
    // complement. The book is quoted in LONG terms; SHORT is derived, exactly as
    // Kalshi derives its asks from the complementary bid.
    let (long_tx, long_rx) = watch::channel(default_feed);
    ws::spawn_market_feed(
        ws_url.clone(),
        super::markets::bare_symbol(pair.long.as_str()).to_string(),
        ws_auth.clone(),
        long_tx,
        cancel.clone(),
    );

    // The secondary market needs its own book: Maker and FairValue quote on it,
    // and a snapshot built from the primary's feed would price the wrong market.
    let maker_feeds = maker_pair.as_ref().map(|mk| {
        let (mlong_tx, mlong_rx) = watch::channel(default_feed);
        ws::spawn_market_feed(
            ws_url.clone(),
            super::markets::bare_symbol(mk.long.as_str()).to_string(),
            ws_auth.clone(),
            mlong_tx,
            cancel.clone(),
        );
        mlong_rx
    });

    // ── Dashboard + strategy-context state ───────────────────────────────────
    let pool = db::pool_for(asset);
    // Held until the venue answers. A zero baseline reports the whole balance
    // as session profit for the life of the process — see `starting_collateral`.
    let Some(starting) = crate::venues::core::starting_collateral(
        venue.as_ref(), cancel, COLLATERAL_RETRY_SECS).await else {
        return MarketOutcome::Cancelled;
    };
    let mut available_collateral = starting;
    let mut session_pnl = Decimal::ZERO;
    let mut dyn_cfg = DynamicConfig::load_for_squadron(&squadron_id).await;
    // The squadron's live config handle, as the intl patrol registers one. Work
    // that runs beside the squadron reads it (`squadron_config_snapshot`): the
    // GBoost training pipeline takes its plan from here, and a Control Tower
    // PATCH lands in it at once. Until 2026-10-17 this loop never registered,
    // so on this venue the pipeline waited for a BTC squadron that was flying,
    // and the profile picker reported success over zero squadrons (`config_write_targets`).
    let live_cfg: Arc<std::sync::RwLock<DynamicConfig>> = Arc::new(std::sync::RwLock::new((*dyn_cfg).clone()));
    crate::helpers::dynamic_config::register_squadron_config_handle(&squadron_id, Arc::clone(&live_cfg));
    // See `TradeScope::ghost`: the ledger records whether a trade was real.
    scope.ghost = crate::config::GHOST_MODE || dyn_cfg.ghost_mode;
    // [B79] Set when simulation is switched off mid-run; the restore below was
    // skipped then.
    let mut restore_due = false;
    let mut restore_tried_at: Option<Instant> = None;
    // [B79] What this squadron already holds on these markets, from its rows, so
    // a viper started again knows its position. Before the first sync and the
    // first tick. Not while simulating: a real position is not a simulated
    // viper's to sell, and the sweep still books it.
    if let Some(p) = pool.as_ref().filter(|_| !scope.ghost) {
        let mut legs = vec![(pair.long.clone(), pair.short.clone())];
        if let Some(mp) = &maker_pair { legs.push((mp.long.clone(), mp.short.clone())); }
        if !crate::venues::restore::restore_guards_or_wait(
            venue.as_ref(), p, &positions, &squadron_id, &legs, cancel, || touch_heartbeat(process_heartbeat_secs),
        ).await {
            return MarketOutcome::Cancelled;
        }
    }
    if let Some(p) = &pool {
        let (coll, total) = sync_dashboard(&squadron_id, venue.as_ref(), p, Some(&positions), Some(lifecycle.as_ref()), starting, None, crate::venues::core::DashboardSync::Scheduled).await;
        available_collateral = coll;
        if let Some(total) = total {
            session_pnl = if dyn_cfg.ghost_mode { crate::helpers::metrics::realised_session_pnl() } else { total - starting - crate::external::day::realized_since_start() };
        }
    }

    // ── Tick loop ────────────────────────────────────────────────────────────
    let mut price_tick = tokio::time::interval(Duration::from_millis(TICK_MS));
    let mut dash_tick = tokio::time::interval(Duration::from_secs(DASHBOARD_SYNC_SECS));
    let mut lifecycle_tick = tokio::time::interval(Duration::from_secs(LIFECYCLE_SYNC_SECS));
    let mut rescan_tick = tokio::time::interval(Duration::from_secs(MARKET_RESCAN_SECS));
    let _ = rescan_tick.tick().await; // skip the immediate first fire
    let mut action_pause = crate::venues::pause::ActionPause::default();
    let mut winding_down = false;

    // Squadron is now actively patrolling its market — reflect that in the UI.
    cag.update_state(&squadron_id, SquadronState::Patrolling);

    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                info!("US trader: cancelled — standing down");
                cancel_all_before_leaving(venue.as_ref(), &lifecycle, &positions, &pool, &pair.question).await;
                // Left in the registry so the operator keeps a record of the
                // stand-down; see the matching note in the Kalshi trader.
                cag.update_state(&squadron_id, SquadronState::StoodDown);
                publish_us_raptor_health(raptor_health_tx, asset, false);
                return MarketOutcome::Cancelled;
            }
            _ = dash_tick.tick() => {
                if let Some(p) = &pool {
                    let (coll, total) = sync_dashboard(
                        &squadron_id, venue.as_ref(), p, Some(&positions), Some(lifecycle.as_ref()), starting, Some(available_collateral),
                        crate::venues::core::DashboardSync::Scheduled,
                    ).await;
                    available_collateral = coll;
                    // A pass the venue could not be read leaves session P&L alone:
                    // `total - starting` with no total is zero, and zero clears the
                    // drawdown guard for every viper for 30 s (review of [B69]).
                    if let Some(total) = total {
                        session_pnl = if dyn_cfg.ghost_mode { crate::helpers::metrics::realised_session_pnl() } else { total - starting - crate::external::day::realized_since_start() };
                    }
                }
                release_swept_positions(&positions).await;
                release_operator_closed_positions(venue.as_ref(), &pool, &positions, lifecycle.as_ref()).await;
                // Simulated holds carried through an earlier market's close, booked
                // from their rows once the venue states the result [B65].
                if let Some(p) = &pool {
                    let mut live = vec![pair.long.clone(), pair.short.clone()];
                    if let Some(mk) = &maker_pair {
                        live.push(mk.long.clone());
                        live.push(mk.short.clone());
                    }
                    crate::helpers::ghost_settlement::settle_closed_ghost_holds(
                        venue.as_ref(), &positions, p, &scope, asset, &squadron_id, &live,
                    ).await;
                }
                // Pick up any Control Tower config edits for this squadron.
                dyn_cfg = DynamicConfig::load_for_squadron(&squadron_id).await;
                if let Ok(mut live) = live_cfg.write() { *live = (*dyn_cfg).clone(); }
                // Track a mid-session mode flip in the filing scope too.
                let ghost = crate::config::GHOST_MODE || dyn_cfg.ghost_mode;
                if scope.ghost && !ghost { restore_due = true; restore_tried_at = None; }
                scope.ghost = ghost;
                continue;
            }
            _ = rescan_tick.tick() => {
                // Scan for a hotter market. Only rotate when flat (no open
                // positions) to avoid leaving a naked leg mid-arb.
                // A guard that is still an unfilled quote is not a holding: the
                // rotation itself cancels it [B74].
                let has_positions = lifecycle.holds_anything(&positions).await;
                if has_positions {
                    continue;
                }
                match wing.discover(venue).await {
                    Ok(mut candidates) if !candidates.is_empty() => {
                        // Best market by volume, excluding the one we're already
                        // on and anything outside this wing's domain.
                        candidates.retain(|m| m.slug != pair.slug);
                        let mut domain_candidates = Vec::with_capacity(candidates.len());
                        for m in candidates.drain(..) {
                            if pair_is_crypto(&m).await == (wing == Wing::Crypto) {
                                domain_candidates.push(m);
                            }
                        }
                        let candidates = domain_candidates;
                        if let Some(best) = candidates.iter().max_by(|a, b| a.volume.partial_cmp(&b.volume).unwrap_or(std::cmp::Ordering::Equal)) {
                            if best.volume > pair.volume + ROTATION_VOLUME_THRESHOLD {
                                info!(
                                    "🔍 Hotter market found: \"{}\" vol={:.0} > current \"{}\" vol={:.0} + threshold {:.0} — rotating",
                                    best.question, best.volume, pair.question, pair.volume, ROTATION_VOLUME_THRESHOLD
                                );
                                lifecycle.cancel_all(venue.as_ref(), &positions).await;
                                settle_lifecycle_reports(&pool, &lifecycle).await;
                                // The cancels may have found a quote that traded,
                                // or an order the venue could not settle. Either
                                // is this market's to manage [B74].
                                if lifecycle.holds_anything(&positions).await || lifecycle.tracks_anything().await {
                                    warn!("🔍 Rotation held: a position landed or an order is unsettled while leaving \"{}\" — staying on to manage it", pair.question);
                                    continue;
                                }
                                // Rotating, not ending — the same squadron
                                // takes a new market and re-registers under this
                                // id. STOOD_DOWN parked it in the stood-down
                                // drawer for the gap, which reads as a death.
                                cag.update_state(&squadron_id, SquadronState::Rtb);
                                publish_us_raptor_health(raptor_health_tx, asset, false);
                                return MarketOutcome::BetterMarketFound;
                            }
                        }
                    }
                    _ => {} // discovery failure during rescan is non-fatal
                }
                continue;
            }
            _ = lifecycle_tick.tick() => {
                // Confirm resting fills, cancel stale orders, flatten naked legs.
                // A netted pair booked since the last tick may have shrunk a
                // leg's row: repairs size from the guard, so it follows first.
                apply_netted_resizes(&positions).await;
                let flattened = lifecycle.reconcile(venue.as_ref(), &positions).await;
                settle_lifecycle_reports(&pool, &lifecycle).await;
                book_lifecycle_repairs(&pool, &scope, &lifecycle, flattened).await;
                continue;
            }
            _ = price_tick.tick() => {}
        }
        // Pulse the OS watchdog every tick so quiet markets (no actionable
        // signal for minutes) don't trip the 5-min silence kill-switch.
        touch_heartbeat(process_heartbeat_secs);

        // ── Close-phase gate (shared, venue-neutral MarketConfig::phase) ──────
        // [E113] The entry cutoff as the operator set it, or this venue's default.
        let rtb_window_secs = dyn_cfg.entry_cutoff_secs_or(MARKET_RTB_WINDOW_SECS);
        match market_cfg.phase(Utc::now(), rtb_window_secs) {
            MarketPhase::Closed => {
                info!("🏁 US market \"{}\" reached close — standing down to rotate", market_cfg.market_name);
                if let Some(r) = recorder.take() {
                    // This venue publishes no prints; the trait default answers None and the record's tape stays empty.
                    let prints = venue.recent_prints(&pair.long, 1000).await.ok().flatten().unwrap_or_default();
                    let (w, samples, ticker) = (r.window_start(), r.samples(), r.ticker().to_string());
                    let rec = r.finish(&prints);
                    let dir = crate::vipers::gboost_planb_train::DataDir::new("btc");
                    match crate::vipers::gboost_planb_record::write_record(&dir, w, &rec) {
                        Ok(path) => info!(
                            "📼 Recorded hourly market {ticker} for GBoost training: {samples} minute(s) of mids, {} print(s), outcome pending settlement → {}",
                            rec.tape.len(), path.display(),
                        ),
                        Err(e) => warn!("📼 Could not write the hourly market record for {ticker}: {e}"),
                    }
                }
                // cancel_all cancels RESTING ORDERS; it does not sell inventory.
                // Now that this wing trades a secondary market whose close is
                // hours later than the primary's, tearing down here would leave
                // any position on it unmanaged — no stop, no take-profit — until
                // it expired. That is the shape of the -$3.09 loss on Kalshi
                // (2026-08-10); giving US the same market pair would have given
                // it the same bug.
                cancel_all_before_leaving(venue.as_ref(), &lifecycle, &positions, &pool, &market_cfg.market_name).await;
                // [B159] A routine close carries what is held on a secondary
                // market with time left, for the next run to manage.
                let carried = carry_from(&squadron_id, &positions, maker_cfg.as_ref(), maker_pair.as_ref().map(|m| m.slug.as_str()), Utc::now()).await
                    .map(|c| Carry { maker: maker_pair.clone(), ..c });
                if let Some(c) = &carried {
                    info!("📌 [{squadron_id}] carrying {} position(s) on \"{}\" into the next run instead of selling them", c.guards.len(), maker_cfg.as_ref().map(|m| m.market_name.as_str()).unwrap_or(""));
                }
                flatten_before_stand_down(
                    &squadron_id, venue, &pool, &scope, &positions, &lifecycle,
                    &market_cfg, maker_cfg.as_ref(), maker_feeds.as_ref(),
                    raptors.as_ref(), starting, dyn_cfg.ghost_mode,
                ).await;
                // Its market closed; the squadron continues onto the next.
                cag.update_state(&squadron_id, SquadronState::Rtb);
                publish_us_raptor_health(raptor_health_tx, asset, false);
                return MarketOutcome::Closed(carried.map(Box::new));
            }
            MarketPhase::WindingDown => {
                if !winding_down {
                    winding_down = true;
                    info!(
                        "⏳ US market \"{}\" within {}s of close — RTB, no new entries",
                        market_cfg.market_name, rtb_window_secs
                    );
                    cag.update_state(&squadron_id, SquadronState::Rtb);
                }
                // Deliberately NOT `continue`. This skipped the whole tick, so
                // the RTB window stopped exits as well as entries: for its full
                // duration a position could not be stopped out or taken off, and
                // simply ran into the close. Fall through; entries are suppressed
                // at dispatch by `opens_exposure`.
            }
            MarketPhase::Open => {}
        }

        // [B79] Switched from simulated to live mid-run: the real positions
        // skipped at the start come back before anything is evaluated.
        if restore_due {
            if restore_tried_at.is_some_and(|t: Instant| t.elapsed().as_secs() < 3) { continue; }
            restore_tried_at = Some(Instant::now());
            let mut legs = vec![(pair.long.clone(), pair.short.clone())];
            if let Some(mp) = &maker_pair { legs.push((mp.long.clone(), mp.short.clone())); }
            if let Some(p) = &pool {
                if let Err(e) = crate::venues::restore::restore_guards(venue.as_ref(), p, &positions, &squadron_id, &legs).await {
                    warn!("📌 [{squadron_id}] open positions could not be read back: {e} — trading waits");
                    continue;
                }
            }
            restore_due = false;
        }

        // [E86] A script saved since this loop started joins it now, not at
        // the next market. One atomic load on a tick with nothing new.
        let attached: Vec<String> = script_attacher.sync(&mut strategies).iter().map(|sn| sn.to_lowercase()).collect();
        if !attached.is_empty() {
            publish_us_strategy_market(markets_tx, &squadron_id, &attached, &pair.question);
            publish_us_roles(markets_tx, &squadron_id, &strategies, maker_q.as_deref());
        }

        if strategies.is_empty() {
            continue;
        }
        // [E113] The pause after an order used to skip the whole tick, so for
        // 30 s after its own entry filled a stop could not even be evaluated,
        // and the remainder of a partial exit waited the same 30 s. The tick
        // now runs; the pause holds back only what opens exposure, per signal.

        // Build a venue-neutral snapshot from both legs' live books. The crypto
        // wing enriches it with live Raptor intelligence (oracle, velocity,
        // funding, derivatives, macro) so the full viper suite can gate; the
        // general wing's raptor fields stay zero — its order-book vipers
        // (arbitrage/maker) don't read them.
        let snapshot = build_snapshot(&long_rx, raptors.as_ref(), &market_cfg);
        if let Some(r) = recorder.as_mut() {
            let quote = |bid: Decimal, ask: Decimal| {
                (bid > Decimal::ZERO && ask > Decimal::ZERO).then(|| Some((bid.to_f64()?, ask.to_f64()?))).flatten()
            };
            r.sample_quotes(Utc::now().timestamp(), quote(snapshot.yes_bid, snapshot.yes_ask), quote(snapshot.no_bid, snapshot.no_ask));
        }

        // Maker snapshot from the secondary market's own feed. Falls back to the
        // primary when there is no secondary, or when its book has not arrived
        // yet — the same fallback Kalshi uses, so a viper always has something
        // priced rather than a zeroed book that reads as maximally adverse.
        let (mk_market, mk_snapshot) = match (&maker_cfg, &maker_feeds) {
            (Some(mcfg), Some(ml)) => {
                let snap = build_snapshot(ml, raptors.as_ref(), mcfg);
                if snap.yes_ask.is_zero() && snap.no_ask.is_zero() {
                    (Some(market_cfg.clone()), Some(snapshot.clone()))
                } else {
                    (Some(mcfg.clone()), Some(snap))
                }
            }
            _ => (Some(market_cfg.clone()), Some(snapshot.clone())),
        };

        // ── Ghost maker fills: rest until the book crosses the quote ──────
        //
        // See `helpers::ghost_quotes`. Before this, the ghost branch of
        // `dispatch_single` stamped a full fill at the quote price on placement,
        // and because the Maker viper quotes below the ask by construction the
        // position was born in profit and took its target on the next tick.
        // Leaving ghost mode drops this squadron's simulated quotes. Without it a
        // quote rested in ghost survives a GHOST → LIVE → GHOST round trip and can
        // cross hours later at a stale price, booking a fabricated entry on top of
        // whatever the key holds by then.
        if was_ghosting && !dyn_cfg.ghost_mode {
            crate::helpers::ghost_quotes::clear_squadron(&squadron_id);
        }
        was_ghosting = dyn_cfg.ghost_mode;
        if dyn_cfg.ghost_mode {
            let ask_for = |m: &crate::venues::core::MarketId| -> Option<Decimal> {
                if m == &market_cfg.yes_token { return Some(snapshot.yes_ask); }
                if m == &market_cfg.no_token  { return Some(snapshot.no_ask); }
                if let (Some(mcfg), Some(ms)) = (mk_market.as_ref(), mk_snapshot.as_ref()) {
                    if m == &mcfg.yes_token { return Some(ms.yes_ask); }
                    if m == &mcfg.no_token  { return Some(ms.no_ask); }
                }
                None
            };
            for (pk, resting) in crate::helpers::ghost_quotes::take_crossed(&squadron_id, ask_for) {
                let pos = resting.position;
                let rested = (Utc::now() - pos.opened_at).num_seconds();
                {
                    let mut map = positions.lock().await;
                    // Never overwrite an occupied slot: reconciliation writes real
                    // positions here without consulting ghost mode.
                    if map.contains_key(&pk) {
                        warn!("👻 GHOST_MODE MakerFill [{}]: {} | dropping simulated fill @ ${:.4} — slot already occupied",
                              pk.strategy, pos.market_name, pos.avg_entry);
                        continue;
                    }
                    info!("👻 GHOST_MODE MakerFill [{}]: {} | shares={:.2} @ ${:.4} — ask crossed after {}s resting (simulated)",
                          pk.strategy, pos.market_name, pos.shares, pos.avg_entry, rested);
                    map.insert(pk.clone(), pos.clone());
                }
                // Booked here rather than at placement, so the paper record only
                // carries fills a counterparty actually caused.
                let fill = Fill {
                    order_id: OrderId(String::new()),
                    market: resting.params.token_id.clone(),
                    filled: pos.shares,
                    price: pos.avg_entry,
                    fee: Decimal::ZERO,
                };
                record_entry(&squadron_id, &pool, &scope, &pk.strategy, &resting.params, &fill).await;
            }
        }

        let ctx = StrategyContext {
            market_class: Some(market_class_for_ctx.clone()),
            // The crypto wing gets a raptor stack; every other wing has none,
            // and its oracle has always read 0.
            has_price_feed: raptors.is_some(),
            market: market_cfg.clone(),
            snapshot: snapshot.clone(),
            positions: positions.clone(),
            session_pnl,
            starting_collateral: starting,
            squadron_id: squadron_id.clone(),
            crypto_filter: asset.to_uppercase(),
            market_started_at,
            // The US venue has no hourly/daily split — the single discovered
            // market IS the venue. Arbitrage (venue = "Window/Daily") refuses
            // to run without a maker market (intl orphan-loss guard), so feed
            // it the same market/snapshot rather than None, which left it
            // permanently idle ("no daily/window venue available", 2026-08-08).
            maker_market: mk_market,
            ultra_market: None, ultra_snapshot: None,
            maker_snapshot: mk_snapshot,
            available_collateral,
            dynamic_config: dyn_cfg.clone(),
            arb_market_lockouts: None,
            sports: crate::raptors::sports_ledger::line_for(market_cfg.yes_token.as_str(), market_cfg.no_token.as_str()),
        };
        // [E130] This tick's markets, for other squadrons' scripts.
        crate::vipers::scripted::peers::publish(&ctx);

        // Evaluate the resolved vipers and dispatch whatever they decide.
        // [E130] Once per process per database: legs a restart left `sending`.
        if let Some(p) = &pool {
            if crate::vipers::scripted::basket_exec::recovery_due(&scope.shard) {
                let v: Arc<dyn crate::venues::core::Execution> = venue.clone();
                crate::vipers::scripted::basket_exec::recover(v, p, &scope).await;
            }
        }
        let eval = match evaluate_strategies(&strategies, &ctx).await {
            Ok(e) => e,
            Err(e) => { warn!("US strategy evaluation error: {e}"); continue; }
        };
        let (signals, _) = aggregate_and_resolve_signals(&eval);
        if signals.is_empty() {
            continue;
        }

        // [B74] What the fill feed and the reconciler learned about resting
        // quotes reaches the rows before any signal acts on them, so a figure
        // for a quote that has since been exited never lands on a newer row.
        settle_lifecycle_reports(&pool, &lifecycle).await;
        let signals_at = Instant::now();
        for (strategy_name, signal) in signals {
            // Inside the RTB window we manage what we hold but take on nothing
            // new: cancels and exits still flow, entries and quotes do not.
            // [E113] The viper's card says so; it used to be a silent drop.
            if winding_down && signal.opens_exposure() {
                crate::helpers::viper_status::report_reason(&asset.to_uppercase(), &strategy_name, &crate::helpers::viper_status::entry_cutoff_reason(rtb_window_secs));
                release_entry_reservations(&squadron_id, &strategy_name, &signal);
                continue;
            }
            // [E113] Settling after this viper's own order, or a basket: its
            // entries wait, exits flow [B166].
            if action_pause.holds(&strategy_name, signals_at) && signal.opens_exposure() {
                crate::helpers::viper_status::report_reason(&asset.to_uppercase(), &strategy_name, &crate::helpers::viper_status::action_cooldown_reason(ACTION_COOLDOWN_SECS));
                release_entry_reservations(&squadron_id, &strategy_name, &signal);
                continue;
            }
            // [E102a] A held squadron opens nothing until it is armed from its
            // card; exits and cancels still flow.
            if dyn_cfg.squadron_held && signal.opens_exposure() {
                crate::helpers::viper_status::report_reason(&asset.to_uppercase(), &strategy_name, crate::helpers::viper_status::SQUADRON_HELD);
                release_entry_reservations(&squadron_id, &strategy_name, &signal);
                continue;
            }
            // [E130] A live basket passed the gates: sent off the tick by the
            // shared executor, so no other viper's exits wait on its legs.
            if let StrategySignal::Basket(b) = &signal {
                let v: Arc<dyn crate::venues::core::Execution> = venue.clone();
                tokio::spawn(crate::vipers::scripted::basket_exec::run(v, (**b).clone(), pool.clone(), scope.clone(), None));
                action_pause.start_all(ACTION_COOLDOWN_SECS);
                available_collateral = (available_collateral - signal.cost_opened()).max(Decimal::ZERO);
                continue;
            }
            if dispatch_signal(&squadron_id, venue.as_ref(), &pool, &positions, &lifecycle, &scope, &strategy_name, &asset.to_uppercase(), &signal, starting, dyn_cfg.exit_retry_cooldown_secs_floored()).await {
                action_pause.start(&strategy_name, ACTION_COOLDOWN_SECS);
                // The balance is read every 30 s; until then the next viper
                // must not size an order against money this one has spent.
                available_collateral = (available_collateral - signal.cost_opened()).max(Decimal::ZERO);
            } else if signal.opens_exposure() {
                release_entry_reservations(&squadron_id, &strategy_name, &signal);
            }
        }
    }
}

/// [E102b] Free a script entry's cap reservation when the loop drops the
/// entry or it fills nothing, so it neither blocks the script's own retry nor
/// holds the cap against other squadrons until it expires.
fn release_entry_reservations(squadron_id: &str, strategy_name: &str, signal: &StrategySignal) {
    crate::vipers::scripted::adapter::release_basket(signal);
    for t in signal.tokens_opened() {
        crate::vipers::scripted::adapter::release_reservation(strategy_name, squadron_id, t.as_str());
    }
}

// ─── Strategy plumbing ────────────────────────────────────────────────────────

/// Pulse the process-level OS watchdog heartbeat with the current wall-clock.
///
/// The watchdog (see `main.rs`) calls `process::exit(1)` if no loop has touched
/// the heartbeat in 5 minutes. The intl patrol pulses it every iteration; the US
/// loop must do the same or the watchdog will kill the backend after 300s of
/// (legitimate) quiet — e.g. waiting on a thin book with no actionable signal.
fn touch_heartbeat(hb: &AtomicU64) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    hb.store(now, AtomicOrdering::Relaxed);
}

#[cfg(test)]
mod complement_tests {
    use super::complement;
    use rust_decimal_macros::dec;
    use chrono::Utc;

    fn state(bid: rust_decimal::Decimal, bid_sz: rust_decimal::Decimal,
             ask: rust_decimal::Decimal, ask_sz: rust_decimal::Decimal) -> crate::state::PriceState {
        (bid, bid_sz, ask, ask_sz, Utc::now(), bid_sz * dec!(3), ask_sz * dec!(3))
    }

    /// Polymarket US publishes ONE book per market, quoted in LONG terms, and
    /// puts the side in an order field. Subscribing with both legs opened two
    /// streams for the same book and treated them as independent sides, so the
    /// NO side mirrored the YES side instead of being its complement — YES+NO
    /// summed to 2× the long price rather than to a dollar.
    #[test]
    fn the_short_side_is_the_dollar_complement_of_the_long_side() {
        let long = state(dec!(0.40), dec!(10), dec!(0.45), dec!(7));
        let short = complement(long);

        assert_eq!(short.0, dec!(0.55), "short bid = 1 - long ask");
        assert_eq!(short.2, dec!(0.60), "short ask = 1 - long bid");
        // Sizes follow the level they came from.
        assert_eq!(short.1, dec!(7),  "short bid size is the long ask's size");
        assert_eq!(short.3, dec!(10), "short ask size is the long bid's size");

        // The pair prices a dollar, which is the whole point of a binary.
        assert_eq!(long.0 + short.2, dec!(1));
        assert_eq!(long.2 + short.0, dec!(1));
    }

    /// An untouched feed is bid 0 / ask 1 with no depth. Complementing that
    /// naively yields bid 0 / ask 1 again — but only because it is passed
    /// through: inventing a two-sided book at even money out of "no data" would
    /// read as a live market to every viper.
    #[test]
    fn an_empty_book_stays_empty() {
        let untouched = state(dec!(0), dec!(0), dec!(1), dec!(0));
        let short = complement(untouched);
        assert_eq!(short.1, dec!(0), "invented bid depth from an empty book");
        assert_eq!(short.3, dec!(0), "invented ask depth from an empty book");
    }

    /// Complementing twice returns the original, so the identity is sound.
    #[test]
    fn complementing_twice_is_the_identity() {
        let long = state(dec!(0.31), dec!(4), dec!(0.34), dec!(9));
        let back = complement(complement(long));
        assert_eq!((back.0, back.1, back.2, back.3), (long.0, long.1, long.2, long.3));
    }
}

#[cfg(test)]
mod wing_claim_tests {
    use super::*;

    /// [B79] The market held through a restart takes its slot: short-dated as the
    /// primary, long-dated as the crypto wing's secondary. A pick that is itself
    /// held stays, and a delisted market changes nothing.
    #[test]
    fn held_markets_take_their_slots() {
        let now = Utc::now();
        let p = |slug: &str, hours: i64| super::super::markets::UsMarketPair {
            close_time: Some(now + chrono::Duration::hours(hours)), ..pair("crypto", slug)
        };
        let board = [p("h1", 1), p("h2", 1), p("d1", 12), p("d2", 12)];
        let place = |wing: Wing, held: &[&str]| {
            let mut s = UsMarketSelection { primary: p("h1", 1), maker: Some(p("d1", 12)) };
            let held: Vec<String> = held.iter().map(|h| h.to_string()).collect();
            place_held("us-crypto-open", wing, &mut s, &held, &board, now);
            format!("{} {}", s.primary.slug, s.maker.unwrap().slug)
        };
        assert_eq!(place(Wing::Crypto, &["h2", "d2"]), "h2 d2");
        assert_eq!(place(Wing::Crypto, &["h2", "h1"]), "h1 d1");
        assert_eq!(place(Wing::Crypto, &["gone"]), "h1 d1");
        assert_eq!(place(Wing::Sports, &["d2"]), "d2 d1");
    }

    fn pair(category: &str, slug: &str) -> super::super::markets::UsMarketPair {
        pair_of(category, "moneyline", slug)
    }

    fn pair_of(category: &str, market_type: &str, slug: &str) -> super::super::markets::UsMarketPair {
        super::super::markets::UsMarketPair {
            slug: slug.to_string(),
            question: "q".into(),
            category: category.to_string(),
            market_type: market_type.to_string(),
            description: String::new(),
            long: MarketId::new(format!("{slug}#long")),
            short: MarketId::new(format!("{slug}#short")),
            close_time: None,
            volume: 0.0,
            fee_coefficient: Some(dec!(0.06)),
        }
    }

    /// Sports and politics were one "everything non-crypto" wing that traded a
    /// single market at a time. Polymarket US lists over a thousand NFL markets
    /// against 133 politics ones, so politics never won the ranking and was
    /// effectively invisible. The wings must not both claim the same market, or
    /// they would compete for it instead of running side by side.
    #[tokio::test]
    async fn each_market_is_claimed_by_exactly_one_wing() {
        for (category, slug) in [
            ("politics", "vmc-ussep-mov-sc-rep-2026-08-25-gragte30"),
            ("sports",   "atc-lal-elc-fcb-2026-08-23-fcb"),
        ] {
            let p = pair(category, slug);
            let claims: Vec<&str> = [
                (Wing::Sports.claims(&p).await, "sports"),
                (Wing::Politics.claims(&p).await, "politics"),
            ].into_iter().filter_map(|(c, n)| c.then_some(n)).collect();
            assert_eq!(claims.len(), 1, "{category} claimed by {claims:?}");
            assert_eq!(claims[0], category);
        }
    }

    /// The sports wing was the residual bucket — everything non-crypto that
    /// politics did not claim — and on 2026-08-30 that put the auto-deployed
    /// sports squadron on "Highest temperature in Miami on August 30?", a
    /// `climate` market with a $1.00 / $0.01 book. A market outside the class
    /// must now fall through every wing and stay untraded: an empty slot
    /// refills on its own, a wrongly filled one blocks the seeder until the
    /// market closes.
    #[tokio::test]
    async fn a_market_outside_every_class_is_claimed_by_no_wing() {
        for (category, market_type, slug) in [
            ("climate", "futures",  "tc-temp-miahigh-2026-08-30-gte91lt92f"),
            ("",        "",         "aec-xyz-2026"),
        ] {
            let p = pair_of(category, market_type, slug);
            assert!(!Wing::Sports.claims(&p).await, "{slug} claimed by the sports wing");
            assert!(!Wing::Politics.claims(&p).await, "{slug} claimed by the politics wing");
        }
    }

    /// The venue files set-winner props, quarter spreads, team totals and
    /// season futures under `sports` (live gateway, 2026-09-09). None is a game
    /// the wing's vipers can price, so the category alone does not admit a
    /// market — the gateway's `marketType` has to say moneyline too.
    #[tokio::test]
    async fn the_sports_wing_claims_game_moneylines_only() {
        assert!(Wing::Sports.claims(&pair_of("sports", "moneyline", "aec-nfl-lac-ten-2025-11-02")).await);
        assert!(Wing::Sports.claims(&pair_of("Sports", "Moneyline", "aec-nfl-lac-ten-2025-11-02")).await,
            "the venue's casing must not matter");
        for (market_type, slug) in [
            ("props",            "ast-ttelite-set1-2026-09-09"),
            ("spreads",          "asc-mls-laf-nyr-2026-09-09-sh-pos-2pt5"),
            ("totals",           "tsc-nfl-ne-sea-2026-09-09-o44pt5"),
            ("futures",          "ftsc-nfl-wrmostfp-w1-2026-09-14-jakomey"),
            ("drawable_outcome", "atc-pl1-cie-gar-2026-08-30-gar"),
            ("",                 "aec-unknown-2026"),
        ] {
            assert!(!Wing::Sports.claims(&pair_of("sports", market_type, slug)).await,
                "{market_type} market {slug} admitted to the sports class");
        }
    }

    /// Each wing needs its own shard, or two squadrons share one database.
    #[test]
    fn the_wings_have_distinct_shards() {
        let assets = [Wing::Sports.asset(), Wing::Politics.asset(), Wing::Crypto.asset()];
        let mut uniq = assets.to_vec();
        uniq.sort_unstable();
        uniq.dedup();
        assert_eq!(uniq.len(), 3, "wings share a shard: {assets:?}");
    }
}

/// Live checks against the venue. Ignored by default: they need the venue's
/// credentials in the environment and a network. Run with
/// `cargo test --no-default-features --features us_retail -- --ignored live_`.
#[cfg(test)]
mod live_discovery_checks {
    use super::*;

    /// What the sports class actually discovers on the live gateway, through
    /// the same path the auto-deploy seeder and the Control Tower use. Every
    /// pair the class admits must be a game moneyline; the raw listing is
    /// expected to carry props, spreads, totals and non-sports categories
    /// that the class must have dropped.
    #[tokio::test]
    #[ignore = "live venue: needs credentials and network"]
    async fn live_sports_class_admits_only_game_moneylines() {
        let http = Arc::new(reqwest::Client::new());
        let venue = UsRetailVenue::connect(http).await.expect("venue connect");
        let raw = Wing::Sports.discover(&venue).await.expect("discovery");
        let mut admitted = Vec::new();
        for p in &raw {
            if pair_matches_class(p, "sports").await { admitted.push(p.clone()); }
        }
        eprintln!("raw listing: {} pairs; sports class admits: {}", raw.len(), admitted.len());
        for p in admitted.iter().take(8) {
            eprintln!("  admitted: {:?} [{}] {} / {}", p.question, p.slug, p.category, p.market_type);
        }
        for p in raw.iter().filter(|p| !p.is_game_moneyline()).take(8) {
            eprintln!("  dropped:  {:?} [{}] {} / {}", p.question, p.slug, p.category, p.market_type);
        }
        assert!(admitted.iter().all(|p| p.is_game_moneyline()));
        assert!(admitted.iter().all(|p| p.category.eq_ignore_ascii_case("sports")));
    }
}

#[cfg(test)]
mod market_pairing_tests {
    use super::{MAX_CLOSE_SHORT_SECS, MAX_CLOSE_MAKER_SECS};

    /// The two cadences must not overlap or the same market could be picked as
    /// both primary and maker, which is the self-reference this change exists to
    /// remove.
    #[test]
    fn the_cadence_bands_are_ordered_and_disjoint() {
        assert!(MAX_CLOSE_SHORT_SECS < MAX_CLOSE_MAKER_SECS);
    }

    /// A short-cadence market is roughly an hour out and a maker market roughly a
    /// day: the point of the split is that a resting quote gets meaningfully more
    /// time to fill on the second than the first.
    #[test]
    fn a_maker_market_lives_far_longer_than_a_primary() {
        assert!(MAX_CLOSE_SHORT_SECS >= 3_600, "an hourly market must fit inside the short band");
        assert!(
            MAX_CLOSE_MAKER_SECS >= MAX_CLOSE_SHORT_SECS * 12,
            "the maker band must be worth splitting out",
        );
    }

    /// Matches the Kalshi trader's bands, so the two venues classify the same
    /// market shape the same way — the consistency this change is for.
    #[test]
    fn the_bands_match_kalshi() {
        assert_eq!(MAX_CLOSE_SHORT_SECS, 7_200);
        assert_eq!(MAX_CLOSE_MAKER_SECS, 129_600);
    }
}

/// Cancel what the lifecycle tracks before leaving a market, trying again for
/// orders the venue could not settle at once (a refused cancel with no answer,
/// a failed read), and say which ones are left behind: they stay at the venue
/// with nothing tracking them, and any fill is adopted by the account sweep as
/// a venue holding. Bounded, so a venue that never answers cannot hold the
/// loop [B74].
async fn cancel_all_before_leaving<V: Execution + ?Sized>(
    venue: &V,
    lifecycle: &OrderLifecycle,
    positions: &Arc<Mutex<PositionMap>>,
    pool: &Option<sqlx::SqlitePool>,
    market_name: &str,
) {
    const ATTEMPTS: usize = 3;
    for attempt in 1..=ATTEMPTS {
        lifecycle.cancel_all(venue, positions).await;
        settle_lifecycle_reports(pool, lifecycle).await;
        if !lifecycle.tracks_anything().await {
            return;
        }
        if attempt < ATTEMPTS {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    let left = lifecycle.tracked_ids().await;
    warn!(
        "🏁 Leaving \"{market_name}\" with {} order(s) the venue could not settle: {left:?} — they stay at the venue untracked; a fill is adopted by the account sweep",
        left.len(),
    );
}

/// Write what the lifecycle learned about resting quotes to their rows: a quote
/// released without a fill loses its `pending` row; a tracked order the fill
/// feed confirmed has its row sized to the venue's count and marked confirmed.
/// The lifecycle has no database access, so the loop does this after every
/// reconcile and every cancel-all [B74]. Same helper as the Kalshi trader.
/// Book what the lifecycle's naked-leg pass did. A flatten sale is booked net
/// of both fees under the leg's side, and its row is closed, or shrunk to what
/// the sale left: until 2026-12-15 the sale was booked as side "Sell", gross,
/// and the row stayed open, so the account sweep later booked the same sale a
/// second time at the mark. A re-hedge's partner leg gets its row, confirmed
/// (the venue stated the fill), so the completed pair is booked from rows.
async fn book_lifecycle_repairs(
    pool: &Option<sqlx::SqlitePool>,
    scope: &TradeScope,
    lifecycle: &OrderLifecycle,
    flattened: Vec<crate::venues::lifecycle::FlattenedLeg>,
) {
    let squadron = lifecycle.squadron_id().to_string();
    for leg in flattened {
        let fees = leg.entry_fee + leg.exit_fee;
        let pnl = (leg.exit_price - leg.avg_entry) * leg.shares - fees;
        warn!(
            "📋 [{}] lifecycle flatten recorded: {} entry={:.4} exit={:.4} shares={} fees={fees:.4} pnl={pnl:.4}",
            leg.strategy, leg.market_name, leg.avg_entry, leg.exit_price, leg.shares,
        );
        metrics::record_trade(
            scope, fees, leg.strategy.clone(), leg.market_name.clone(),
            side_label(leg.token_id.as_str()).to_string(),
            leg.avg_entry, leg.exit_price, leg.shares, pnl,
            "LifecycleFlatten".to_string(),
        ).await;
        if let Some(p) = pool {
            if leg.remaining > Decimal::ZERO {
                db::shrink_engine_position(p, &squadron, &leg.strategy, leg.token_id.as_str(), leg.remaining, leg.remaining_entry_fee).await;
            } else {
                db::close_open_position_for(p, &squadron, &leg.strategy, leg.token_id.as_str()).await;
            }
        }
    }
    for r in lifecycle.take_rehedged().await {
        let side = side_label(r.token_id.as_str());
        info!("📋 [{}] re-hedge recorded: {} {} bought {} @ {:.4}, leg now {} @ {:.4}",
            r.strategy, r.market_name, side, r.bought, r.bought_price, r.shares, r.price);
        metrics::record_entry(scope, r.strategy.clone(), r.token_id.to_string(), r.market_name.clone(), side.to_string(), r.bought_price, r.bought).await;
        if let Some(p) = pool {
            // Written if the leg has no row yet, then set to the guard's
            // totals: a partner that filled in part already has one.
            db::record_open_position_with_status(
                p, scope, &squadron, &r.strategy, r.token_id.as_str(), &r.market_name,
                side, r.price, r.shares, false, "confirmed",
            ).await;
            db::set_open_position_fill(p, &squadron, &r.strategy, r.token_id.as_str(), r.shares, r.price).await;
            db::set_open_position_entry_fee_scoped(p, &squadron, &r.strategy, r.token_id.as_str(), r.fee).await;
            db::confirm_position_status_for(p, &squadron, &r.strategy, r.token_id.as_str()).await;
        }
    }
}

async fn settle_lifecycle_reports(pool: &Option<sqlx::SqlitePool>, lifecycle: &OrderLifecycle) {
    let released = lifecycle.take_released().await;
    let confirmed = lifecycle.take_confirmed().await;
    let Some(p) = pool else { return };
    let squadron = lifecycle.squadron_id();
    for q in released {
        db::close_pending_open_position_for(p, squadron, &q.strategy, q.market.as_str()).await;
    }
    for c in confirmed {
        db::set_open_position_fill(p, squadron, &c.strategy, c.market.as_str(), c.filled, c.price).await;
        db::confirm_position_status_for(p, squadron, &c.strategy, c.market.as_str()).await;
    }
}

/// Sell any inventory still tradeable before the wing stands down.
///
/// The primary has closed and anything held on it can only settle, which is what
/// a binary is meant to do. Inventory on the SECONDARY market is the problem:
/// its close is typically hours later, this wing was its only manager, and
/// walking away leaves it with no stop and no take-profit until expiry.
///
/// Exits are synthesised at the live bid for the leg actually held — the same
/// FAK-at-the-bid path a stop takes. A leg whose book has emptied is left to
/// settle and logged, since selling into an empty book is worse than holding to
/// resolution.
#[allow(clippy::too_many_arguments)]
async fn flatten_before_stand_down(
    // Squadron whose positions these keys address, so two squadrons
    // holding the same token stay independent.
    squadron_id: &str,
    venue: &Arc<UsRetailVenue>,
    pool: &Option<sqlx::SqlitePool>,
    scope: &TradeScope,
    positions: &Arc<Mutex<PositionMap>>,
    lifecycle: &Arc<OrderLifecycle>,
    primary_cfg: &MarketConfig,
    maker_cfg: Option<&MarketConfig>,
    maker_feeds: Option<&watch::Receiver<PriceState>>,
    raptors: Option<&CryptoRaptors>,
    starting: Decimal,
    ghost: bool,
) {
    let candidates: Vec<(String, MarketId, Decimal, bool)> = {
        let map = positions.lock().await;
        map.iter()
            .filter(|(_, p)| p.shares > dec!(0))
            .filter(|(k, _)| k.squadron == squadron_id)
            .map(|(k, p)| (k.strategy.clone(), k.market.clone(), p.shares, p.fill_confirmed_at.is_some()))
            .collect()
    };
    // [B74] A guard that is still an unfilled quote with its order tracked (the
    // stand-down cancel did not go through) holds nothing to sell.
    let mut held: Vec<(String, MarketId, Decimal)> = Vec::new();
    for (strategy, token, shares, confirmed) in candidates {
        if !confirmed && lifecycle.resting_for(&strategy, &token).await {
            warn!("🏁 [{strategy}] {token}: an unfilled quote whose cancel did not go through — nothing to sell; it stays tracked");
            continue;
        }
        held.push((strategy, token, shares));
    }
    if held.is_empty() {
        return;
    }

    let (Some(mcfg), Some(mlong)) = (maker_cfg, maker_feeds) else {
        warn!(
            "🏁 Standing down holding {} position(s) with no open secondary market — leaving them to settle",
            held.len(),
        );
        return;
    };
    let snap = build_snapshot(mlong, raptors, mcfg);

    // What the venue holds, leg by leg, counted down as guards are sold: on a
    // venue that nets YES against NO a guard can outlive its holding (a pair
    // the venue netted into cash), and selling past a holding opens the
    // opposite leg there. Unread, the guards are sold as before. A simulated
    // squadron's guards are not the account's, so they are never capped by it.
    let mut venue_held: Option<HashMap<String, Decimal>> = if ghost { None } else { match venue.positions().await {
        Ok(ps) => Some(ps.into_iter().map(|p| (p.market.as_str().to_string(), p.shares)).collect()),
        Err(e) => {
            warn!("🏁 stand-down: positions read failed ({e}); selling the guards as held");
            None
        }
    } };
    for (strategy, token, shares) in held {
        let shares = match venue_held.as_mut() {
            Some(m) => {
                let left = m.entry(token.as_str().to_string()).or_default();
                let sell = shares.min(*left).max(Decimal::ZERO);
                *left -= sell;
                if sell <= Decimal::ZERO {
                    info!("🏁 [{strategy}] {token}: the venue holds none of this guard's {shares} (netted or already sold) — nothing to flatten");
                    continue;
                }
                sell
            }
            None => shares,
        };
        let bid = if token == mcfg.yes_token {
            snap.yes_bid
        } else if token == mcfg.no_token {
            snap.no_bid
        } else {
            info!(
                "🏁 [{strategy}] {shares} shares on \"{}\" are on the closed primary — leaving to settle",
                primary_cfg.market_name,
            );
            continue;
        };
        if bid <= dec!(0) {
            warn!(
                "🏁 [{strategy}] {shares} shares on \"{}\" have no bid — leaving to settle rather than dumping into an empty book",
                mcfg.market_name,
            );
            continue;
        }
        warn!(
            "🏁 [{strategy}] flattening {shares} shares on \"{}\" at ${bid:.2} before stand-down",
            mcfg.market_name,
        );
        let signal = StrategySignal::Exit {
            params: OrderParams {
                token_id: token.clone(),
                price: bid,
                shares,
                fee_bps: 0,
                is_neg_risk: false,
                market_name: mcfg.market_name.clone(),
                condition_id: String::new(),
                order_type: crate::venues::core::TimeInForce::Fak,
                post_only: false,
                ghost_mode: ghost,
            },
            reason: "SquadronStandDown".to_string(),
            exit_pair: false,
        };
        dispatch_signal(squadron_id, venue.as_ref(), pool, positions, lifecycle, scope, &strategy, &scope.shard.to_uppercase(), &signal, starting, crate::helpers::dynamic_config::EXIT_RETRY_COOLDOWN_FLOOR_SECS).await;
    }
}

/// Build a venue-neutral [`MarketSnapshot`] from the two US leg feeds, enriched
/// with live Raptor intelligence when the wing has a stack attached.
/// `PriceState` layout: `(best_bid, bid_touch, best_ask, ask_touch, ts,
/// bid_depth_total, ask_depth_total)` — see `state::price_state`.
/// The SHORT side of a Polymarket US book, derived from the LONG side.
///
/// The venue publishes one book per market, quoted in LONG terms. A binary's
/// complement is `1 - price` with the sides swapped: the best SHORT bid is what
/// is left of a dollar after the best LONG ask, and its size is that ask's size.
/// Same identity Kalshi uses to derive asks from complementary bids.
///
/// An untouched feed (bid 0 / ask 1, no depth) complements to bid 0 / ask 1
/// again, so "no data" stays "no data" rather than becoming a fake two-sided
/// book at even money.
fn complement(p: PriceState) -> PriceState {
    let (bid, bid_sz, ask, ask_sz, ts, bid_tot, ask_tot) = p;
    let has_book = bid_sz > dec!(0) || ask_sz > dec!(0);
    if !has_book {
        return p;
    }
    (
        dec!(1) - ask,   // short bid  = 1 - long ask
        ask_sz,
        dec!(1) - bid,   // short ask  = 1 - long bid
        bid_sz,
        ts,
        ask_tot,
        bid_tot,
    )
}

fn build_snapshot(
    long_rx: &watch::Receiver<PriceState>,
    raptors: Option<&CryptoRaptors>,
    market: &MarketConfig,
) -> MarketSnapshot {
    let yes_state = *long_rx.borrow();
    let no_state  = complement(yes_state);
    let (yb, ybd, ya, yad) = (yes_state.0, yes_state.1, yes_state.2, yes_state.3);
    let (nb, nbd, na, nad) = (no_state.0,  no_state.1,  no_state.2,  no_state.3);
    let now = Utc::now();
    let mut snap = MarketSnapshot {
        yes_bid: yb, yes_bid_depth: ybd, yes_ask: ya, yes_ask_depth: yad,
        no_bid:  nb, no_bid_depth:  nbd, no_ask:  na, no_ask_depth:  nad,
        yes_bid_depth_total: yes_state.5, yes_ask_depth_total: yes_state.6,
        no_bid_depth_total:  no_state.5,  no_ask_depth_total:  no_state.6,
        oracle_price: dec!(0), velocity: dec!(0), velocity_1s: dec!(0), acceleration: dec!(0),
        funding_rate: dec!(0), oracle_drift_60m: dec!(0), oracle_drift_10m: dec!(0),
        hist_vol: dec!(0),
        institutional_pulse: dec!(0), tide_coherence: dec!(0),
        tradfi_velocity: dec!(0), macro_coherence: dec!(0),
        vix_proxy: dec!(0), vix_velocity: dec!(0),
        oi_delta_pct: dec!(0), cvd_ratio: dec!(0),
        secs_to_expiry: market
            .market_close_time
            .map(|c| (c - now).num_seconds().max(0))
            .unwrap_or(0),
        timestamp: now,
    };
    // Same channel → field mapping the intl patrol uses (patrol_impl.rs).
    if let Some(r) = raptors {
        snap.oracle_price = *r.oracle.borrow();
        let (vel, vel_1s, accel) = *r.velocity.borrow();
        snap.velocity = vel;
        snap.velocity_1s = vel_1s;
        snap.acceleration = accel;
        let (drift_60m, drift_10m, hist_vol) = *r.drift.borrow();
        snap.oracle_drift_60m = drift_60m;
        snap.oracle_drift_10m = drift_10m;
        snap.hist_vol = hist_vol;
        snap.funding_rate = *r.funding.borrow();
        let deriv = r.derivatives.borrow().clone();
        snap.oi_delta_pct = deriv.oi_delta_pct;
        snap.cvd_ratio = deriv.cvd_ratio;
        if let Some(tide) = &r.tide {
            let t = tide.borrow().clone();
            snap.institutional_pulse = t.institutional_pulse;
            snap.tide_coherence = t.coherence;
        }
        if let Some(horizon) = &r.horizon {
            let h = horizon.borrow().clone();
            snap.tradfi_velocity = h.tradfi_velocity;
            snap.macro_coherence = h.macro_coherence;
            snap.vix_proxy = h.vix_proxy;
            snap.vix_velocity = h.vix_velocity;
        }
    }
    // Book-feed health, recorded wherever the snapshot is built so a dark feed
    // is reported rather than merely declined by every gate.
    crate::state::price_state::book_feed::note(
        &market.market_name,
        crate::state::price_state::snapshot_has_book(&yes_state, &no_state),
    );
    crate::state::price_state::log_heartbeat(
        &market.market_name, &yes_state, &no_state, snap.oracle_price,
    );
    snap
}

/// Map a viper's venue-neutral [`OrderParams`] to a venue [`OrderIntent`],
/// preserving its time-in-force / post-only intent.
fn order_params_to_intent(p: &OrderParams, side: Side) -> OrderIntent {
    OrderIntent {
        market: p.token_id.clone(),
        side,
        quantity: p.shares,
        price: p.price,
        tif: p.order_type,
        post_only: p.post_only,
        expiration_secs: 0,
        is_neg_risk: p.is_neg_risk,
        fee_bps: p.fee_bps,
    }
}

/// Insert a per-strategy position guard so the viper won't re-enter the same
/// token next tick. `paired` links the hedge partner for paired strategies.
/// Record the position guard from what the venue actually filled.
///
/// Takes the `Fill` rather than the `OrderParams`: booking the REQUESTED size at
/// the LIMIT price left the bot believing it held more than it did, at a cost
/// basis it never paid, and every downstream exposure check and stop distance
/// then worked from that number. Exits were already clamped to the guard, which
/// is why the error stayed confined to the entry side and went unnoticed.
async fn record_guard(
    // Squadron whose positions these keys address, so two squadrons
    // holding the same token stay independent.
    squadron_id: &str,
    positions: &Arc<Mutex<PositionMap>>,
    strategy_name: &str,
    params: &OrderParams,
    paired: Option<&MarketId>,
    fill: &Fill,
) {
    let mut map = positions.lock().await;
    map.insert(
        PositionKey::new(squadron_id, strategy_name, params.token_id.clone()),
        Position {
            shares: fill.filled,
            avg_entry: fill.price,
            opened_at: Utc::now(),
            close_time: None,
            market_name: params.market_name.clone(),
            pair_token_id: params.token_id.clone(),
            fill_confirmed_at: None,
            paired_leg_token_id: paired.cloned(), entry_fee: fill.fee,
        },
    );
}

// ─── Order lifecycle ──────────────────────────────────────────────────────────
//
// Fill-confirm / stale-cancel / naked-leg flatten now live in the shared,
// venue-neutral `OrderLifecycle` (`crate::venues::lifecycle`), driven from the
// tick loop via `lifecycle.track(...)` / `lifecycle.reconcile(...)` /
// `lifecycle.cancel_all(...)`. The previous bespoke US implementation
// (`TrackedOrder` / `reconcile_orders` / `cancel_all_tracked`) was retired here
// as part of Option C convergence; intl migrates onto the same engine next.

/// Dispatch one resolved strategy signal onto the venue. Returns `true` if an
/// order placement (or ghost simulation) occurred, so the caller applies the
/// cooldown. Honors each signal's time-in-force; `ghost_mode` skips the venue.
///
/// Resting (`Gtc`/`Gtd`) placements are registered in `open` so the lifecycle
/// reconciler can confirm their fill or cancel them when stale, and re-hedge a
/// naked leg. `Exit { exit_pair }` sells the leg the signal carries and clears
/// the pair's guards.
async fn dispatch_signal(
    // Squadron whose positions these keys address, so two squadrons
    // holding the same token stay independent.
    squadron_id: &str,
    venue: &UsRetailVenue,
    pool: &Option<sqlx::SqlitePool>,
    positions: &Arc<Mutex<PositionMap>>,
    lifecycle: &OrderLifecycle,
    scope: &TradeScope,
    strategy_name: &str,
    // Viper-status registry key for this squadron.
    status_scope: &str,
    signal: &StrategySignal,
    starting: Decimal,
    // [E113] Seconds between one strategy's exit attempts on a token after a
    // sell that traded nothing: the operator's `exit_retry_cooldown_secs`,
    // floored. It was a compile-time 5 s here while the Control Tower showed
    // a knob this loop never read.
    exit_pace_secs: u64,
) -> bool {
    // [E148] Refused on the card here; `journal::begin` is what makes it sure.
    if signal.enters_callers_market() {
        crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, crate::external::STAYS_OUT);
        return false;
    }
    match signal {
        // [E130] Unreachable: the loop sends a basket through the shared
        // executor before it calls this.
        StrategySignal::Basket(b) => {
            warn!("📜 [{strategy_name}] live basket {} reached the single-order dispatcher; not sent", b.id);
            crate::vipers::scripted::basket_exec::end(&b.script, &b.id);
            false
        }
        StrategySignal::Entry { params, pair_params: Some(pp) } => {
            if params.ghost_mode {
                info!("👻 [{strategy_name}] ghost entry pair: {} + {}", params.token_id, pp.token_id);
                let ghost_of = |p: &OrderParams| Fill {
                    order_id: OrderId(String::new()),
                    market: p.token_id.clone(),
                    filled: p.shares,
                    price: p.price,
// A simulated taker pays what a real one pays. This was ZERO, so every
                    // ghost taker entry cost one leg instead of two and ghost P&L was
                    // optimistic against live by the entry fee. A post-only order is exempt:
                    // the CLOB charges the taker, so a resting quote pays nothing to open.
                    fee: if p.post_only { Decimal::ZERO } else { crate::venues::taker_fee_per_share(p.price) * p.shares },
                };
                let (ga, gb) = (ghost_of(params), ghost_of(pp));
                record_guard(squadron_id, positions, strategy_name, params, Some(&pp.token_id), &ga).await;
                record_guard(squadron_id, positions, strategy_name, pp, Some(&params.token_id), &gb).await;
                record_entry(squadron_id, pool, scope, strategy_name, params, &ga).await;
                record_entry(squadron_id, pool, scope, strategy_name, pp, &gb).await;
                return true;
            }
            // [B183] An earlier order on this market is not accounted for. A pair
            // is never sent beside it; found now, it is left to the account sweep.
            if !matches!(crate::venues::unknown::gate_pair(venue, squadron_id, strategy_name, &params.token_id).await, crate::venues::unknown::Settled::Clear) {
                crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, &crate::venues::unknown::reason());
                return false;
            }
            let legs = [
                order_params_to_intent(params, Side::Buy),
                order_params_to_intent(pp, Side::Buy),
            ];
            match crate::venues::journal::owned(
                crate::venues::journal::Owner::of(squadron_id, strategy_name, params, crate::venues::journal::Kind::Pair),
                venue.place_atomic(legs),
            ).await {
                Ok([a, b]) => {
                    info!("✅ [{strategy_name}] entry pair: {} @ {:.4} | {} @ {:.4}",
                        a.order_id, a.price, b.order_id, b.price);
                    // [B74] A leg the venue acknowledged UNFILLED rests on the
                    // book: it is guarded and written at the size placed
                    // (unconfirmed) and tracked as a quote with the pair's stale
                    // window, so its fill sizes it by order id and a cancel
                    // releases it. Booking the zero the venue returned guarded
                    // nothing and tracked a quantity of zero: the first fill
                    // event then confirmed the leg at zero shares and the rest
                    // of the order worked on untracked. A leg that traded is
                    // guarded at its fill and tracked for the size placed.
                    let placed_a = Fill { filled: params.shares.round_dp(2), ..a.clone() };
                    let placed_b = Fill { filled: pp.shares.round_dp(2), ..b.clone() };
                    let a_rests = acknowledged_resting(Side::Buy, params.order_type, a.filled, &a.order_id);
                    let b_rests = acknowledged_resting(Side::Buy, pp.order_type, b.filled, &b.order_id);
                    record_guard(squadron_id, positions, strategy_name, params, Some(&pp.token_id), if a_rests { &placed_a } else { &a }).await;
                    record_guard(squadron_id, positions, strategy_name, pp, Some(&params.token_id), if b_rests { &placed_b } else { &b }).await;
                    if a_rests {
                        lifecycle.track_pair_leg(&placed_a, strategy_name, params.order_type, Some(pp.token_id.clone())).await;
                    } else {
                        lifecycle.track(&placed_a, strategy_name, params.order_type, Some(pp.token_id.clone())).await;
                    }
                    if b_rests {
                        lifecycle.track_pair_leg(&placed_b, strategy_name, pp.order_type, Some(params.token_id.clone())).await;
                    } else {
                        lifecycle.track(&placed_b, strategy_name, pp.order_type, Some(params.token_id.clone())).await;
                    }
                    record_entry(squadron_id, pool, scope, strategy_name, params, if a_rests { &placed_a } else { &a }).await;
                    record_entry(squadron_id, pool, scope, strategy_name, pp, if b_rests { &placed_b } else { &b }).await;
                    // [B82] A leg the venue says traded is confirmed now, guard
                    // and row. A netting venue never lists a pair that crossed on
                    // arrival, so neither the reconciler nor the sync could ever
                    // confirm it, and the netted-pair pass books only confirmed
                    // rows: the pair went unbooked and its guards were cleared
                    // as stale.
                    for (leg, f, rests) in [(params, &a, a_rests), (pp, &b, b_rests)] {
                        if !rests && f.filled > Decimal::ZERO {
                            crate::venues::lifecycle::confirm_guard(positions, squadron_id, strategy_name, &leg.token_id).await;
                            if let Some(p) = pool { db::confirm_position_status_for(p, squadron_id, strategy_name, leg.token_id.as_str()).await; }
                        }
                    }
                    if let Some(p) = pool { sync_dashboard(squadron_id, venue, p, Some(positions), Some(lifecycle), starting, None, crate::venues::core::DashboardSync::PostFill).await; }
                    true
                }
                Err(e) => {
                    // The first leg traded and the second was refused. Guard
                    // and track the traded leg paired to the missing one, so
                    // the lifecycle's naked-leg pass re-hedges or flattens it.
                    if let Some(naked) = e.downcast_ref::<crate::venues::core::FirstLegOnly>() {
                        warn!("[{strategy_name}] pair entry half-filled: {naked}; guarding {} for the naked-leg repair", params.token_id);
                        // [B183] The missing leg may stand: the repair asks first.
                        if let Some(u) = &naked.second_unknown {
                            crate::venues::unknown::hold_pair_leg(squadron_id, strategy_name, [params, pp], u);
                        }
                        let first = naked.first.clone();
                        if naked.may_still_work {
                            // Possibly still working, its fill unknown: tracked
                            // as a quote at the size placed, unconfirmed, so the
                            // lifecycle sizes it by order id as the venue
                            // reports it, and cancels it as stale [B74].
                            let placed = Fill { filled: params.shares.round_dp(2), ..first.clone() };
                            record_guard(squadron_id, positions, strategy_name, params, Some(&pp.token_id), &placed).await;
                            lifecycle.track_pair_leg(&placed, strategy_name, params.order_type, Some(pp.token_id.clone())).await;
                            record_entry(squadron_id, pool, scope, strategy_name, params, &placed).await;
                        } else {
                            record_guard(squadron_id, positions, strategy_name, params, Some(&pp.token_id), &first).await;
                            // The venue stated the fill: confirmed now [B82].
                            crate::venues::lifecycle::confirm_guard(positions, squadron_id, strategy_name, &params.token_id).await;
                            lifecycle.track(&first, strategy_name, params.order_type, Some(pp.token_id.clone())).await;
                            record_entry(squadron_id, pool, scope, strategy_name, params, &first).await;
                            if let Some(p) = pool { db::confirm_position_status_for(p, squadron_id, strategy_name, params.token_id.as_str()).await; }
                        }
                        if let Some(p) = pool { sync_dashboard(squadron_id, venue, p, Some(positions), Some(lifecycle), starting, None, crate::venues::core::DashboardSync::PostFill).await; }
                        return true;
                    }
                    warn!("[{strategy_name}] atomic entry failed: {e:#}");
                    if crate::venues::journal::held_back(&e) {
                        crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, crate::venues::journal::card_reason(&e));
                    }
                    // [B183] A leg may stand: no new entry here until it is settled.
                    if let Some(u) = crate::venues::unknown::outcome_of(&e) {
                        crate::venues::unknown::hold_pair_leg(squadron_id, strategy_name, [params, pp], u);
                    }
                    false
                }
            }
        }
        StrategySignal::Entry { params, pair_params: None } => {
            dispatch_single(squadron_id, venue, pool, positions, lifecycle, scope, strategy_name, status_scope, params, Side::Buy, starting).await.is_some()
        }
        StrategySignal::MakerQuote { yes, no } => {
            let mut acted = false;
            for q in [yes.as_ref(), no.as_ref()].into_iter().flatten() {
                // Ghost quotes REST; they do not fill. See `helpers::ghost_quotes`
                // and the crossing check in the tick loop.
                if q.ghost_mode {
                    let pk = PositionKey::new(squadron_id, strategy_name, q.token_id.clone());
                    if positions.lock().await.contains_key(&pk) { continue; }
                    let resting = Position {
                        shares: q.shares,
                        avg_entry: q.price,
                        opened_at: Utc::now(),
                        close_time: None,
                        market_name: q.market_name.clone(),
                        pair_token_id: q.token_id.clone(),
                        fill_confirmed_at: None,
                        paired_leg_token_id: None,
                        entry_fee: Decimal::ZERO,
                    };
                    if crate::helpers::ghost_quotes::rest(pk, resting, (*q).clone()) {
                        info!("👻 [{strategy_name}] ghost maker quote: {} @ {:.4} × {:.2} — resting until ask crosses",
                              q.token_id, q.price, q.shares);
                        acted = true;
                    }
                    continue;
                }
                // A quote already rests on this leg, or a fill from one is held:
                // the viper re-emits every tick, and the intl patrol has always
                // dropped the re-emission while a guard exists [B74].
                if positions.lock().await.contains_key(&PositionKey::new(squadron_id, strategy_name, q.token_id.clone())) {
                    continue;
                }
                if dispatch_single(squadron_id, venue, pool, positions, lifecycle, scope, strategy_name, status_scope, q, Side::Buy, starting).await.is_some() {
                    acted = true;
                }
            }
            acted
        }
        StrategySignal::MakerCancel { tokens } => {
            // Reactive quote-pull: cancel resting UNFILLED maker orders on these
            // tokens (book turned toxic before fill). Cancel via the venue's
            // open-orders surface, then drop the strategy's phantom guard.
            let mut acted = false;
            // SIMULATING: pull the simulated quote and touch nothing else.
            //
            // This arm was unreachable in ghost mode until the maker viper learned
            // to see resting ghost quotes — and the moment it could emit
            // `MakerCancel` for one, the loop below started listing the ACCOUNT's
            // real open orders and cancelling any resting on that token. Ghost mode
            // never places a real order, so every match there is either the
            // operator's own manual order or a leftover from a previous live
            // session that the startup sweep just promised to leave alone.
            //
            // This venue lists its open orders, so the real cancel path below would
            // reach the account's own orders. The intl patrol has always returned
            // before its real cancel path; this mirrors it.
            if scope.ghost {
                for tok in tokens {
                    let pk = PositionKey::new(squadron_id, strategy_name, tok.clone());
                    if let Some(pulled) = crate::helpers::ghost_quotes::pull(&pk) {
                        info!("👻 [{strategy_name}] ghost maker quote-pulled: {} @ {:.4} (simulated)",
                              tok, pulled.position.avg_entry);
                        acted = true;
                    }
                    positions.lock().await.remove(&pk);
                }
                return acted;
            }
            // The quotes this engine tracks go first, by order id [B74]: a
            // cancelled quote that never traded is released, one that traded
            // before the cancel is kept as the position it is, and a cancel the
            // venue does not confirm keeps the quote tracked with its guard.
            for tok in tokens {
                let n = lifecycle.cancel_resting_for(venue, positions, strategy_name, tok).await;
                if n > 0 {
                    info!("🚫 [{strategy_name}] maker quote-pulled: {tok} — {n} tracked resting order(s) cancelled (toxic book)");
                    acted = true;
                }
            }
            settle_lifecycle_reports(pool, lifecycle).await;
            // The account scan catches a quote placed before a restart. An
            // order this engine tracks is a live quote (another viper's, or
            // this one's that the venue just refused to cancel) and is left alone.
            // [E147] An order DRADIS did not place is the operator's.
            let open = crate::venues::ownership::split(venue.open_orders().await.unwrap_or_default()).await.ours;
            for tok in tokens {
                for ord in open.iter().filter(|o| &o.market == tok) {
                    if lifecycle.tracked_owner(&ord.order_id).await.is_some() { continue; }
                    if let Err(e) = venue.cancel(ord.order_id.clone()).await {
                        warn!("[{strategy_name}] maker quote-pull cancel failed for {} ({}): {e}", ord.order_id, tok);
                    } else {
                        info!("🚫 [{strategy_name}] maker quote-pulled: {} — resting order cancelled (toxic book)", tok);
                        acted = true;
                    }
                }
                // The guard goes only when no tracked order remains on the leg
                // and it is still a quote; a guard the fill feed or the cancel's
                // own reading confirmed is a position and stays.
                if !lifecycle.resting_for(strategy_name, tok).await {
                    let key = PositionKey::new(squadron_id, strategy_name, tok.clone());
                    let mut map = positions.lock().await;
                    if map.get(&key).is_some_and(|p| p.fill_confirmed_at.is_none()) { map.remove(&key); }
                }
            }
            acted
        }
        // The resting maker exit (post-only ask against a filled position) is
        // implemented only on the intl CLOB patrol loop, which owns the order
        // record, reprice, cancel-before-stop and fill-detection machinery it
        // requires. Ignoring it here is safe and lossless: the maker simply keeps
        // its historical bid-based take-profit, which is what this venue did
        // before the signal existed. `MakerStrategy` re-emits it every tick, so
        // there is nothing to queue or replay if this venue later implements it.
        //
        // Helm emits its take-profit through this same signal, so on this venue
        // the Helm take-profit is a FAK at the bid once the bid reaches the
        // target, and that leg is charged. `venues::helm_take_profit_leg()` says
        // so to the fee verdict; implementing the resting exit here means
        // flipping that arm to `Resting` in the same change.
        StrategySignal::MakerRestingExit { .. } => false,
        StrategySignal::Exit { params, reason, exit_pair } => {
            // An exit that didn't fill re-signals on the very next tick (the stop
            // condition is still true), so back off between attempts rather than
            // hammering the order endpoint, as the Kalshi trader does.
            if exit_retry_backed_off(strategy_name, params.token_id.as_str(), exit_pace_secs) {
                return false;
            }
            // One sale per token at a time: hold the claim for this exit so a
            // Close Now clicked while the order is in flight is refused, and
            // stand aside while the operator holds it. Taken before the release
            // check below so a Close Now cannot finish in between. Released when
            // this arm returns, by Drop [B73].
            let Some(_exit_claim) = db::ExitClaim::take(params.token_id.as_str()) else {
                return false;
            };
            // The operator closed this position by hand (the Trade Log's Close
            // Now) and this loop has not ticked since: the row is gone, so drop
            // the guard here instead of selling contracts no longer held. Only a
            // guard opened before the close counts; a re-entry since is a new
            // position and keeps its guard [B73].
            {
                let key = PositionKey::new(squadron_id, strategy_name, params.token_id.clone());
                let mut map = positions.lock().await;
                let opened_at = map.get(&key).map(|p| p.opened_at);
                if opened_at.is_some_and(|t| db::take_operator_release(strategy_name, params.token_id.as_str(), t)) {
                    let partner = map.remove(&key).and_then(|p| p.paired_leg_token_id);
                    info!("🧾 [{strategy_name}] {} was closed by the operator — guard dropped, no exit sent", params.token_id);
                    drop(map);
                    // [B138] The operator sold a HoldAndManage lone leg: its
                    // partner's bid has no pair left to complete.
                    if let Some(partner) = partner.filter(|_| lone_leg_policy(strategy_name) == LoneLegPolicy::HoldAndManage) {
                        pull_partner_after_lone_leg_exit(venue, pool, positions, lifecycle, strategy_name, &partner, "closed by the operator").await;
                    }
                    return false;
                }
            }
            // [B74] An exit on a guard that is still an unfilled resting quote is
            // a cancel, not a sale. A quote lifted in part has a confirmed guard
            // sized by the fill feed; its remainder is cancelled here and what
            // is held is sold below.
            if lifecycle.resting_for(strategy_name, &params.token_id).await {
                let key = PositionKey::new(squadron_id, strategy_name, params.token_id.clone());
                lifecycle.cancel_resting_for(venue, positions, strategy_name, &params.token_id).await;
                settle_lifecycle_reports(pool, lifecycle).await;
                // Still working after the cancel attempt (the venue did not
                // confirm the cancel): nothing is sold this tick whatever the
                // guard says. A cancelled order whose fill is still being read
                // no longer works; what its guard holds is the venue's own
                // figure and may be sold.
                // Standing down is the exception: the squadron is leaving, so
                // what the guard holds (the venue's own figure for this order)
                // is sold now; a remainder the venue would not cancel is logged
                // by the leaving path and any later fill of it is adopted by
                // the account sweep.
                if lifecycle.working_for(strategy_name, &params.token_id).await && reason != "SquadronStandDown" {
                    warn!("↩️ [{strategy_name}] exit ({reason}) on {} — its resting order could not be cancelled this tick, nothing sold; retrying", params.token_id);
                    arm_exit_retry_backoff(strategy_name, params.token_id.as_str());
                    return false;
                }
                // What the cancel left behind decides. No guard: the quote was
                // released, nothing to sell. A guard still unconfirmed: the
                // cancel did not go through and the quote may still be working,
                // so nothing is sold this tick. A confirmed guard: part or all
                // of the quote traded; it is sold at the size the venue reported,
                // which the viper re-reads from the map on its next tick if the
                // size it signalled was the one placed.
                let state = positions.lock().await.get(&key).map(|p| (p.fill_confirmed_at.is_some(), p.shares));
                match state {
                    None => {
                        info!("🚫 [{strategy_name}] exit ({reason}) on an unfilled quote {} — resting order cancelled, nothing to sell", params.token_id);
                        return true;
                    }
                    Some((false, _)) => {
                        warn!("↩️ [{strategy_name}] exit ({reason}) on quote {} — the cancel did not go through, nothing sold this tick; retrying", params.token_id);
                        arm_exit_retry_backoff(strategy_name, params.token_id.as_str());
                        return false;
                    }
                    Some((true, held)) if held != params.shares => {
                        info!("↩️ [{strategy_name}] exit ({reason}) on {}: the quote traded {held}, not the {} signalled — the viper re-emits at the traded size", params.token_id, params.shares);
                        return false;
                    }
                    Some((true, _)) => {}
                }
            }
            info!("🚪 [{strategy_name}] exit ({reason}): {} @ {:.4}", params.token_id, params.price);
            // [NET] Both this loop's venues net YES against NO in one market,
            // so a guard can outlive its holding: a pair the venue netted into
            // cash waits for its booking, or a leg was partly netted. Selling
            // past the holding opens the opposite leg. A live exit sells at
            // most what the account holds on the leg, and nothing when it holds
            // none (the netted-pair booking releases or shrinks the guard). A
            // simulated exit sells the simulation's guard; an unread account
            // sells the guard, as before.
            // A netted-pair booking may have shrunk this leg's row since the
            // last dash tick: the guard follows it before the sale is sized
            // and split, or the remainder left on the row is overstated.
            apply_netted_resizes(positions).await;
            let capped_params;
            let params: &OrderParams = if params.ghost_mode {
                params
            } else {
                match venue.positions().await {
                    Ok(ps) => {
                        let held = ps.iter().find(|p| p.market == params.token_id).map(|p| p.shares).unwrap_or_default();
                        if held <= Decimal::ZERO {
                            // No row behind the guard either (its write failed,
                            // or this loop has no database): nothing will ever
                            // book and release it, so it is released here.
                            let row = match pool { Some(p) => db::live_open_position_exists(p, squadron_id, strategy_name, params.token_id.as_str()).await, None => Some(false) };
                            if row == Some(false) {
                                warn!("🧾 [{strategy_name}] exit ({reason}) on {}: the account holds none and no row records it — guard released, nothing sold", params.token_id);
                                positions.lock().await.remove(&PositionKey::new(squadron_id, strategy_name, params.token_id.clone()));
                                db::clear_held_zero_exit(params.token_id.as_str());
                                return true;
                            }
                            let n = db::note_held_zero_exit(params.token_id.as_str());
                            if n >= db::HELD_ZERO_WARN_AFTER && n % db::HELD_ZERO_WARN_AFTER == 0 {
                                warn!("⚠️ [{strategy_name}] exit ({reason}) on {}: the account has held none on {n} exits in a row while a row records it — a wrong positions list, or a row nothing books; nothing sold", params.token_id);
                            } else {
                                info!("↩️ [{strategy_name}] exit ({reason}) on {}: the account holds none (netted or already sold) — nothing sold; the sweep books and releases it", params.token_id);
                            }
                            arm_exit_retry_backoff(strategy_name, params.token_id.as_str());
                            return false;
                        }
                        db::clear_held_zero_exit(params.token_id.as_str());
                        if held < params.shares {
                            info!("↩️ [{strategy_name}] exit ({reason}) on {}: the account holds {held} of the {} signalled — selling {held}", params.token_id, params.shares);
                            capped_params = OrderParams { shares: held, ..params.clone() };
                            &capped_params
                        } else {
                            params
                        }
                    }
                    Err(e) => {
                        // [B183] The last sell's answer was lost too: selling blind
                        // could sell twice, and on a netting venue that opens the
                        // other leg. Read again on the next attempt.
                        if crate::venues::unknown::sell_answer_lost_recently(squadron_id, strategy_name, &params.token_id) {
                            warn!("[{strategy_name}] exit ({reason}) on {}: the last sell got no answer and the account cannot be read ({e}); not selling again yet", params.token_id);
                            arm_exit_retry_backoff(strategy_name, params.token_id.as_str());
                            return false;
                        }
                        warn!("[{strategy_name}] exit ({reason}) on {}: positions read failed ({e}); selling the guard's size", params.token_id);
                        params
                    }
                }
            };
            // Snapshot the entry BEFORE the sell so the round-trip can be booked
            // to the tradelog — the guard is cleared below and there is no second
            // chance to read its cost basis.
            let entered = positions
                .lock()
                .await
                .get(&PositionKey::new(squadron_id, strategy_name, params.token_id.clone()))
                .map(|p| (p.avg_entry, p.shares, p.entry_fee));
            // [B138] A HoldAndManage lone-leg exit (`exit_pair` false) leaves
            // the partner's bid resting with no pair left to complete. Read the
            // partner here, before the guard leaves the map; pulled AFTER the
            // sale confirms, never before: a killed FAK keeps the position
            // (below), and a leg still held must keep its partner [B87].
            // Polymarket International pulls first and accepts that race; this
            // loop does not. Stand-down cancels every order before it flattens.
            let stranded_partner = if !*exit_pair && reason != "SquadronStandDown" && lone_leg_policy(strategy_name) == LoneLegPolicy::HoldAndManage {
                positions.lock().await
                    .get(&PositionKey::new(squadron_id, strategy_name, params.token_id.clone()))
                    .and_then(|p| p.paired_leg_token_id.clone())
            } else {
                None
            };
            let exit_fill = dispatch_single(squadron_id, venue, pool, positions, lifecycle, scope, strategy_name, status_scope, params, Side::Sell, starting).await;
            let Some(exit_fill) = exit_fill else {
                // Nothing traded (an error or a 0-of-N fill), so we still own the
                // shares. Dropping the position here left a live stop unmanaged:
                // local state said flat while the venue said long. Kalshi fixed the
                // same shape on 2026-08-10; keep the position and retry after the
                // backoff.
                warn!("↩️ [{strategy_name}] exit did NOT execute on {} — position retained, will retry",
                    params.token_id);
                arm_exit_retry_backoff(strategy_name, params.token_id.as_str());
                return false;
            };
            // [B78] Book what the venue sold, not what was signalled; a partial
            // fill keeps its guard and row at the remainder. Same change as Kalshi.
            let split = crate::venues::core::split_partial_exit(entered.map(|(_, s, f)| (s, f)), exit_fill.filled);
            let booked = entered.map(|(avg, _, _)| (avg, split.sold, split.fee_sold));
            let kept = (split.remaining > Decimal::ZERO).then(|| (split.remaining, entered.map(|(_, _, f)| (f - split.fee_sold).max(Decimal::ZERO)).unwrap_or(Decimal::ZERO)));
            record_round_trip(pool, scope, squadron_id, strategy_name, params, booked, (exit_fill.price, exit_fill.fee), reason, kept).await;
            clear_exit_retry_backoff(strategy_name, params.token_id.as_str());
            // Clear this strategy's guard for the leg (and the paired leg, if any)
            // so it can re-enter later.
            let mut map = positions.lock().await;
            let key = PositionKey::new(squadron_id, strategy_name, params.token_id.clone());
            if let Some((remaining, _)) = kept {
                if let Some(p) = map.get_mut(&key) {
                    // From the live guard, not the snapshot: a fill event may
                    // have grown it while the sell was in flight.
                    p.shares = (p.shares - split.sold).max(Decimal::ZERO);
                    p.entry_fee = (p.entry_fee - split.fee_sold).max(Decimal::ZERO);
                }
                drop(map);
                // A cancelled order whose fill is still being read must not
                // size this guard back up past what was just sold.
                let forgotten = lifecycle.forget_cancelled_for(strategy_name, &params.token_id).await;
                if forgotten > 0 {
                    info!("🧾 [{strategy_name}] {forgotten} cancelled order(s) on {} forgotten after the partial sell — any late fill of theirs is adopted from the account", params.token_id);
                }
                warn!("⚠️ [{strategy_name}] exit ({reason}) on {} sold {} of {}: {remaining} sh still held — guard and row kept at the remainder, the viper re-emits for it",
                    params.token_id, split.sold, split.sold + remaining);
                // [B138] The stop decided; the viper re-emits for the rest.
                if let Some(partner) = &stranded_partner {
                    pull_partner_after_lone_leg_exit(venue, pool, positions, lifecycle, strategy_name, partner, reason).await;
                }
                return true;
            }
            map.remove(&key);
            if *exit_pair {
                let paired: Vec<_> = map.iter()
                    .filter(|(k, p)| k.strategy == strategy_name && k.squadron == squadron_id
                        && p.paired_leg_token_id.as_ref() == Some(&params.token_id))
                    .map(|(k, _)| (k.strategy.clone(), k.market.clone()))
                    .collect();
                for k in paired { map.remove(&PositionKey::new(squadron_id, k.0, k.1)); }
            }
            drop(map);
            if let Some(partner) = &stranded_partner {
                pull_partner_after_lone_leg_exit(venue, pool, positions, lifecycle, strategy_name, partner, reason).await;
            }
            true
        }
        StrategySignal::NoSignal => false,
    }
}

fn exit_retry_backoff() -> &'static std::sync::Mutex<HashMap<String, std::time::Instant>> {
    static B: OnceLock<std::sync::Mutex<HashMap<String, std::time::Instant>>> = OnceLock::new();
    B.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// Is a retry of this strategy's exit on this token still inside the pace
/// armed by its last failed attempt? `pace_secs` is the operator's
/// `exit_retry_cooldown_secs`, already floored (the loop passes it; the
/// stand-down path passes the floor itself, since the squadron is leaving).
fn exit_retry_backed_off(strategy_name: &str, token_id: &str, pace_secs: u64) -> bool {
    let map = exit_retry_backoff();
    let guard = match map.lock() { Ok(g) => g, Err(p) => p.into_inner() };
    guard
        .get(&format!("{strategy_name}:{token_id}"))
        .is_some_and(|t| t.elapsed().as_secs() < pace_secs)
}

fn arm_exit_retry_backoff(strategy_name: &str, token_id: &str) {
    let map = exit_retry_backoff();
    let mut guard = match map.lock() { Ok(g) => g, Err(p) => p.into_inner() };
    guard.insert(format!("{strategy_name}:{token_id}"), std::time::Instant::now());
}

fn clear_exit_retry_backoff(strategy_name: &str, token_id: &str) {
    let map = exit_retry_backoff();
    let mut guard = match map.lock() { Ok(g) => g, Err(p) => p.into_inner() };
    guard.remove(&format!("{strategy_name}:{token_id}"));
}

#[cfg(test)]
mod exit_retry_backoff_tests {
    use super::*;

    /// A failed exit arms a per-(strategy, token) backoff that holds the next
    /// attempt off, a filled exit clears it, and neither touches another token or
    /// another strategy on the same token. Names are unique to this test because
    /// the map is process-wide.
    #[test]
    fn a_failed_exit_backs_off_only_its_own_strategy_and_token() {
        let (s, other_s) = ("UsBackoffTestStrategy", "UsBackoffTestOtherStrategy");
        let (tok, other_tok) = ("us-backoff-test-token", "us-backoff-test-other-token");
        assert!(!exit_retry_backed_off(s, tok, 5), "nothing is armed before a failure");

        arm_exit_retry_backoff(s, tok);
        assert!(exit_retry_backed_off(s, tok, 5), "a failed exit must back off the retry");
        assert!(!exit_retry_backed_off(s, other_tok, 5), "another token is unaffected");
        assert!(!exit_retry_backed_off(other_s, tok, 5), "another strategy on the same token is unaffected");

        clear_exit_retry_backoff(s, tok);
        assert!(!exit_retry_backed_off(s, tok, 5), "a filled exit clears the backoff");
    }

    /// [E113] The pace is the operator's knob, not a constant.
    #[test]
    fn the_pace_comes_from_the_caller() {
        let (s, tok) = ("UsBackoffPaceTestStrategy", "us-backoff-pace-test-token");
        arm_exit_retry_backoff(s, tok);
        assert!(exit_retry_backed_off(s, tok, 5), "a 5 s pace holds the retry just after arming");
        assert!(!exit_retry_backed_off(s, tok, 0), "a 0 s pace (the floor is applied by the caller) never holds");
        clear_exit_retry_backoff(s, tok);
    }
}

/// Place a single venue order from viper params, recording a buy-side guard and
/// tracking the order for lifecycle reconciliation if it rests.
async fn dispatch_single(
    // Squadron whose positions these guards belong to.
    squadron_id: &str,
    venue: &UsRetailVenue,
    pool: &Option<sqlx::SqlitePool>,
    positions: &Arc<Mutex<PositionMap>>,
    lifecycle: &OrderLifecycle,
    scope: &TradeScope,
    strategy_name: &str,
    status_scope: &str,
    params: &OrderParams,
    side: Side,
    starting: Decimal,
) -> Option<Fill> {
    // [E130] A live basket's leg is a row with no guard: a buy on its market,
    // either side, would share that row or be netted into it.
    if matches!(side, Side::Buy) {
        let bare = super::markets::bare_symbol(params.token_id.as_str());
        let (long, short) = (format!("{bare}{}", super::markets::LEG_LONG), format!("{bare}{}", super::markets::LEG_SHORT));
        match db::basket_claims_tokens(&[long.as_str(), short.as_str()]).await {
            Ok(false) => {}
            Ok(true) => {
                debug!("[{strategy_name}] buy on {} refused: a live basket holds a leg on this market", params.token_id);
                return None;
            }
            Err(e) => { warn!("[{strategy_name}] buy on {} refused: could not check for basket legs ({e})", params.token_id); return None; }
        }
    }
    if params.ghost_mode {
        info!("👻 [{strategy_name}] ghost {side:?}: {} @ {:.4} × {:.2}",
            params.token_id, params.price, params.shares);
        let ghost = Fill {
            order_id: OrderId(String::new()),
            market: params.token_id.clone(),
            filled: params.shares,
            price: params.price,
// A simulated taker pays what a real one pays. This was ZERO, so every
            // ghost taker entry cost one leg instead of two and ghost P&L was
            // optimistic against live by the entry fee. A post-only order is exempt:
            // the CLOB charges the taker, so a resting quote pays nothing to open.
            fee: if params.post_only { Decimal::ZERO } else { crate::venues::taker_fee_per_share(params.price) * params.shares },
        };
        if matches!(side, Side::Buy) {
            record_guard(squadron_id, positions, strategy_name, params, None, &ghost).await;
            record_entry(squadron_id, pool, scope, strategy_name, params, &ghost).await;
        }
        return Some(ghost);
    }
    // [B183] An earlier buy of this viper's on this market whose answer was
    // lost: nothing more is bought until the venue says what became of it. Found,
    // it is booked here in place of the new buy.
    let late_params;
    let (params, late) = if matches!(side, Side::Buy) {
        use crate::venues::unknown::Settled;
        let adopted = |t: MarketId| async move { db::open_row_claims_token(t.as_str()).await.unwrap_or(true) };
        match crate::venues::unknown::settle(venue, squadron_id, strategy_name, &params.token_id, adopted).await {
            Settled::Clear => (params, None),
            Settled::Waiting => {
                crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, &crate::venues::unknown::reason());
                return None;
            }
            Settled::Late(b) => {
                // The new buy is not sent, so a script's reservation for it goes.
                if b.0.token_id != params.token_id {
                    crate::vipers::scripted::adapter::release_reservation(strategy_name, squadron_id, params.token_id.as_str());
                }
                late_params = b.0;
                (&late_params, Some(b.1))
            }
        }
    } else {
        (params, None)
    };
    // [B74] One resting quote per viper per leg: a viper re-emits its quote
    // every tick while its gates hold, and with the first one on the book the
    // next is not placed. See the Kalshi trader for the 2026-10-29 ladder.
    if matches!(side, Side::Buy) && late.is_none()
        && matches!(params.order_type, TimeInForce::Gtc | TimeInForce::Gtd)
        && lifecycle.working_for(strategy_name, &params.token_id).await
    {
        debug!("[{strategy_name}] a quote already rests on {} — not placing another", params.token_id);
        return None;
    }
    let answer = match late {
        Some(f) => Ok(f),
        None => crate::venues::journal::owned(
            crate::venues::journal::Owner::of(squadron_id, strategy_name, params, crate::venues::journal::Kind::Single),
            venue.place_order(order_params_to_intent(params, side)),
        ).await,
    };
    match answer {
        Ok(f) => {
            // A 2xx is not a fill. Kalshi grew this guard on 2026-08-10 after
            // booking `fill_count: 0` as done — phantom positions on entry,
            // abandoned live ones on exit — but US never got it.
            if f.filled <= Decimal::ZERO {
                // [B74] A good-till-cancelled buy that matched nothing is RESTING,
                // not gone: guard it at the size and limit placed (unconfirmed),
                // hand it to the lifecycle under the venue's order id, and write
                // its `pending` row. The fill feed confirms and sizes it by order
                // id; rotation, stand-down, the viper's pull and the stale
                // backstop cancel it and close the row. Same change as Kalshi.
                if acknowledged_resting(side, params.order_type, f.filled, &f.order_id) {
                    let resting = Fill {
                        order_id: f.order_id.clone(),
                        market: params.token_id.clone(),
                        filled: params.shares.round_dp(2),
                        price: params.price,
                        // Nothing has traded, so nothing has been charged yet;
                        // the fill feed carries no fee for what is lifted later.
                        fee: Decimal::ZERO,
                    };
                    record_guard(squadron_id, positions, strategy_name, params, None, &resting).await;
                    lifecycle.track_resting(&resting, strategy_name, params.order_type, None).await;
                    record_entry(squadron_id, pool, scope, strategy_name, params, &resting).await;
                    info!("📝 [{strategy_name}] resting {} @ {:.4} × {:.2} — order {} is on the book, tracked until it fills, is pulled or is cancelled at rotation",
                        params.token_id, params.price, resting.filled, f.order_id);
                    return None;
                }
                warn!("⚠️ [{strategy_name}] {side:?} {} @ {:.4} filled 0 of {:.2} — no state change (order {})",
                    params.token_id, params.price, params.shares, f.order_id);
                return None;
            }
            if f.filled < params.shares.round_dp(2) {
                warn!("⚠️ [{strategy_name}] {side:?} {} partial fill {:.2} of {:.2} — booking what filled; \
                       lifecycle reconciliation owns the remainder",
                    params.token_id, f.filled, params.shares);
            }
            info!("✅ [{strategy_name}] {side:?} {} @ {:.4} × {:.2} (order {})",
                params.token_id, f.price, f.filled, f.order_id);
            if matches!(side, Side::Buy) {
                record_guard(squadron_id, positions, strategy_name, params, None, &f).await;
                // [B74][B82] The venue's response says this much of the buy
                // traded, so the guard is confirmed for it now, whatever the
                // time in force: a taker buy's fill-feed event can arrive before
                // this guard exists and then confirms nothing. What a resting
                // order did not fill keeps working and is tracked for the size
                // PLACED, the fill feed sizing the guard as it trades. An order
                // filled in full has nothing left to track.
                crate::venues::lifecycle::confirm_guard(positions, squadron_id, strategy_name, &params.token_id).await;
                if matches!(params.order_type, TimeInForce::Gtc | TimeInForce::Gtd) {
                    let placed = params.shares.round_dp(2);
                    if f.filled < placed && !f.order_id.0.is_empty() {
                        let working = Fill { filled: placed, ..f.clone() };
                        lifecycle.track_resting(&working, strategy_name, params.order_type, None).await;
                    }
                }
                record_entry(squadron_id, pool, scope, strategy_name, params, &f).await;
                // [B161] The row too, on the same evidence: a venue that nets
                // can take this leg straight out of the account against
                // another viper's opposite leg, and a row left `pending` until
                // the positions list shows it never got confirmed. The
                // settlement sweep asks only about confirmed rows, so the leg's
                // result was never booked (production 2026-12-17). The pair
                // path has confirmed its rows this way since [B82].
                if let Some(p) = pool { db::confirm_position_status_for(p, squadron_id, strategy_name, params.token_id.as_str()).await; }
            }
            if let Some(p) = pool { sync_dashboard(squadron_id, venue, p, Some(positions), Some(lifecycle), starting, None, crate::venues::core::DashboardSync::PostFill).await; }
            Some(f)
        }
        Err(e) => {
            warn!("[{strategy_name}] {side:?} order failed: {e:#}");
            if crate::venues::journal::held_back(&e) {
                crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, crate::venues::journal::card_reason(&e));
            }
            // [B183] The order may stand: hold further buys on this market.
            if crate::venues::unknown::record(&e, squadron_id, strategy_name, params, side) && matches!(side, Side::Buy) {
                crate::helpers::viper_status::report_buy_refused(status_scope, strategy_name, &crate::venues::unknown::reason());
            }
            None
        }
    }
}

/// Persist a new position to `entries` + `open_positions`.
///
/// Without this the Control Tower's positions panel had to fall back on
/// [`sync_dashboard`]'s venue sweep, which knows the instrument but not which
/// viper owns it — every live position was mislabeled as ArbitrageStrategy.
async fn record_entry(
    // Squadron credited with the position in the database.
    squadron_id: &str,
    pool: &Option<sqlx::SqlitePool>,
    scope: &TradeScope,
    strategy_name: &str,
    params: &OrderParams,
    fill: &Fill,
) {
    let side = side_label(params.token_id.as_str());
    metrics::record_entry(
        scope,
        strategy_name.to_string(),
        params.token_id.to_string(),
        params.market_name.clone(),
        side.to_string(),
        fill.price,
        fill.filled,
    ).await;
    if let Some(p) = pool {
        // Live entries land as `pending` — the fill is not venue-confirmed yet, and
        // `purge_stale_open_positions` protects pending rows through its grace
        // window, so the row survives until `sync_dashboard` sees the holding and
        // promotes it. Ghost entries have no venue truth to wait for.
        let status = if params.ghost_mode { "confirmed" } else { "pending" };
        db::record_open_position_with_status(
            p, scope, squadron_id, strategy_name, params.token_id.as_str(), &params.market_name,
            side, fill.price, fill.filled, params.ghost_mode, status,
        ).await;
        // [B67] The fee the venue charged for this fill goes on the row, not
        // only on the in-memory guard. The settlement sweep nets the row's
        // `entry_fee` out of the P&L it books, and with the column left NULL
        // every settlement on this venue was booked gross with `fees = 0`
        // (about seven cents a trade at five Kalshi contracts). A fee of zero
        // is left as NULL: the venue reported none, and the row says so.
        if !fill.fee.is_zero() {
            db::set_open_position_entry_fee_scoped(
                p, squadron_id, strategy_name, params.token_id.as_str(), fill.fee,
            ).await;
        }
    }
}

/// Book a completed round-trip to the `trades` ledger and clear its
/// `open_positions` row.
///
/// The US loop previously recorded a trade only on a lifecycle flatten, so every
/// ordinary TP/SL/bail exit moved real cash and left no ledger row — the same
/// gap found on the Kalshi loop on 2026-08-10, where a FairValue round-trip
/// realised −$1.24 against an empty `trades` table.
///
/// `entered` is the (avg_entry, shares) read before the exit order was placed;
/// `None` means no guard existed for this token, in which case there is no
/// verifiable cost basis and we log loudly rather than invent P&L.
/// The per-share fee ceiling, in basis points, a market's `MarketConfig` carries.
///
/// The LOWER of the market's published coefficient and the operator's own
/// `us_taker_fee_rate`. Since 2026-11-06 Polymarket US sets the taker rate per
/// account by 30-day taker volume (0.095 / 0.085 / 0.075 / 0.0695), and the
/// gateway's `feeCoefficient` is the Tier 1 figure (0.095 on every market,
/// 2026-11-09), so it is an upper bound, not what this account pays: the knob
/// is. A market publishing LESS than the knob (a promotion, a free market at
/// zero) is charged at its own figure. A market publishing nothing takes the
/// knob and says so.
fn market_fee_bps(pair: &super::markets::UsMarketPair) -> u32 {
    let account = crate::venues::taker_fee_rate();
    let (rate, bps) = us_market_fee(pair.fee_coefficient, account);
    match pair.fee_coefficient {
        Some(published) if published < account => warn!(
            "⚠️ \"{}\" publishes taker fee coefficient {published}, below your us_taker_fee_rate {account}; \
             this market's fee floors and gates use {published} (ceiling {bps} bps)",
            pair.question,
        ),
        Some(published) => info!(
            "🧾 \"{}\" taker fee {rate} (your tier; the market publishes {published}), ceiling {bps} bps",
            pair.question,
        ),
        None => warn!(
            "⚠️ \"{}\" published no taker fee coefficient — using your us_taker_fee_rate {account} \
             (ceiling {bps} bps)",
            pair.question,
        ),
    }
    bps
}

/// The rate a Polymarket US market is priced at, and its per-share ceiling in
/// bps: the published coefficient capped at the account's own tier. Pure, for
/// the tests.
fn us_market_fee(published: Option<Decimal>, account: Decimal) -> (Decimal, u32) {
    let rate = match published {
        Some(p) => p.min(account),
        None => account,
    };
    (rate, crate::venues::taker_fee_ceiling_bps(rate))
}

/// Book a completed round trip to the tradelog, net of both legs' taker fees.
///
/// `entered` is `(avg_entry, shares, entry_fee)` snapshotted from the guard
/// before the sell. `exit` is the sale's `(price, fee)` as the venue stated
/// them on the exit fill: its average price in the leg's terms and the
/// commission it collected, zero included (see `venues::us::fill_of`). The
/// limit stood in for both until 2026-12-15, which under-booked a sell that
/// filled better and charged the schedule on markets that charge nothing.
#[allow(clippy::too_many_arguments)]
async fn record_round_trip(
    pool: &Option<sqlx::SqlitePool>,
    scope: &TradeScope,
    squadron_id: &str,
    strategy_name: &str,
    params: &OrderParams,
    // (average entry, shares SOLD, entry fee's share of them).
    entered: Option<(Decimal, Decimal, Decimal)>,
    // The sale's (price, fee) from the exit fill.
    exit: (Decimal, Decimal),
    reason: &str,
    // What stays held after a partial sell: (shares, entry fee kept) [B78].
    kept: Option<(Decimal, Decimal)>,
) {
    let Some((avg_entry, shares, entry_fee)) = entered else {
        warn!("⚠️ [{strategy_name}] exit booked for {} with no tracked entry — no trade recorded",
            params.token_id);
        return;
    };
    // Exit sizing follows the guard, not the signal: a partially-filled entry
    // must not book P&L on shares we never owned.
    let shares = shares.min(params.shares).max(Decimal::ZERO);
    let exit_price = if exit.0 > Decimal::ZERO { exit.0 } else { params.price };
    let exit_fee = exit.1.max(Decimal::ZERO);
    let fees = entry_fee + exit_fee;
    let gross = (exit_price - avg_entry) * shares;
    let pnl = gross - fees;
    if !fees.is_zero() {
        info!("🧾 [{strategy_name}] round trip {}: gross ${:.4} − fees ${:.4} (entry ${:.4} + exit ${:.4}) = ${:.4}",
            params.token_id, gross, fees, entry_fee, exit_fee, pnl);
    }
    metrics::record_trade(
        scope,
        fees,
        strategy_name.to_string(),
        params.market_name.clone(),
        side_label(params.token_id.as_str()).to_string(),
        avg_entry,
        exit_price,
        shares,
        pnl,
        reason.to_string(),
    ).await;
    if let Some(p) = pool {
        match kept {
            Some((remaining, fee_kept)) => db::shrink_engine_position(p, squadron_id, strategy_name, params.token_id.as_str(), remaining, fee_kept).await,
            None => db::close_open_position_for(p, squadron_id, strategy_name, params.token_id.as_str()).await,
        }
    }
}

/// Reconcile the Control Tower's view of the US venue: upsert live open positions,
/// purge settled ones, and write a portfolio P&L snapshot. Returns
/// `(collateral, total_value)` so the tick loop can feed the strategy context.
/// `guards` is the trade loop's live position map when one is running; the idle
/// heartbeat passes `None` (no viper owns anything while the loop is parked).
async fn sync_dashboard(
    // Squadron whose guards are summarised for the dashboard.
    squadron_id: &str,
    venue: &UsRetailVenue,
    pool: &sqlx::SqlitePool,
    guards: Option<&Arc<Mutex<PositionMap>>>,
    // The squadron's order lifecycle, which knows which unconfirmed guards are
    // quotes still working at the venue [B74]; `None` from the snapshot task.
    lifecycle: Option<&OrderLifecycle>,
    starting: Decimal,
    // The loop's current available collateral, returned unchanged when the
    // venue cannot be read; `None` where the result is not read. See
    // `core::collateral_after_failed_read`.
    last_collateral: Option<Decimal>,
    // [B130] Whether this sync records a P&L snapshot; a post-fill sync does
    // not, see `DashboardSync`.
    purpose: crate::venues::core::DashboardSync,
    // Returns (available collateral, total account value). The total is `None`
    // when the venue could not be read this pass: the loop then leaves its
    // session P&L where it was, because a total it did not measure would read
    // as a session P&L of zero and clear the drawdown guard for the pass.
) -> (Decimal, Option<Decimal>) {
    let collateral = match venue.collateral().await {
        Ok(c) => c,
        // A transient read failure leaves the loop's figure where it was and
        // writes no P&L snapshot. Zero here was a phantom empty account: see [B69].
        Err(e) => {
            let kept = crate::venues::core::collateral_after_failed_read(last_collateral, starting);
            warn!(
                "US dashboard sync: collateral query failed: {e} — available collateral stays at the \
                 last reading (${kept:.2}); no P&L snapshot this pass"
            );
            return (kept, None);
        }
    };
    // A failed positions fetch ABANDONS the sweep — it must never read as "the
    // account holds nothing". This used to be `unwrap_or_default()`, which
    // turned any transient error (timeout, 5xx, auth blip, rate limit) into an
    // empty `live_ids`: every confirmed row then read as stale, and the purge
    // below booked-and-deleted the venue's entire open-positions table — plus,
    // since the settlement sweep probes every non-live confirmed row, a burst
    // of resolution calls on the way. The intl chain-sync has always treated a
    // positions() error as "skip this pass" (`sync_open_positions_with_chain`
    // in tasks/cleanup.rs); same rule here and on the Kalshi loop.
    //
    // Collateral was already fetched successfully, so the caller gets the real
    // figure; no total is returned, so the loop keeps the session P&L it had
    // rather than reporting a phantom drop equal to the unpriced positions, and
    // no P&L snapshot is written from a total we could not compute.
    let account = match venue.account_positions().await {
        Ok(p) => crate::external::split(p).await,
        Err(e) => Err(e),
    };
    // [E148] What the caller holds counts in the account's value and nowhere else.
    let (positions, external_value) = match account {
        Ok(p) => p,
        Err(e) => {
            warn!("US dashboard sync: positions query failed — skipping reconcile/purge this pass: {e}");
            return (collateral, None);
        }
    };
    // [B112] Counted as a running owner only after a sweep that can adopt.
    db::note_adoption_scope(squadron_id);

    // token → (owning viper, market name) from the live guard map, so a venue
    // holding is attributed to the viper that opened it. Holdings with no guard
    // (prior session, manual trade) are adopted under a neutral label rather
    // than being blamed on a viper that never traded them.
    // `guards_by_token` is this squadron's guards per token, strategy by
    // strategy, for the guard-against-rows check [B79]; empty from the snapshot
    // task, which has no guard map and so never adopts above a claim.
    let (candidates, guards_by_token): (Vec<(String, String, String, bool)>, HashMap<String, Vec<(String, Decimal)>>) = match guards {
        Some(g) => {
            let map = g.lock().await;
            let mut totals: HashMap<String, Vec<(String, Decimal)>> = HashMap::new();
            for (k, p) in map.iter().filter(|(k, _)| k.squadron == squadron_id) {
                totals.entry(k.market.as_str().to_string()).or_default().push((k.strategy.clone(), p.shares));
            }
            (map.iter()
                .filter(|(k, _)| k.squadron == squadron_id)
                .map(|(k, p)| (k.market.as_str().to_string(), k.strategy.clone(), p.market_name.clone(), p.fill_confirmed_at.is_none()))
                .collect(), totals)
        }
        None => (Vec::new(), HashMap::new()),
    };
    // [B74] An unfilled quote with its order still working owns nothing the
    // venue holds: left out, so another viper's (or squadron's) contracts on
    // the leg never promote the quote's pending row to a confirmed position.
    let mut owners: HashMap<String, (String, String)> = HashMap::new();
    for (token, strategy, market_name, unconfirmed) in candidates {
        if unconfirmed {
            if let Some(lc) = lifecycle {
                if lc.resting_for(&strategy, &MarketId::new(token.clone())).await { continue; }
            }
        }
        owners.insert(token, (strategy, market_name));
    }

    let mut live_ids = std::collections::HashSet::new();
    let mut positions_value = Decimal::ZERO;
    // Reconciliation scope: this sweep knows the venue but not a holding's
    // market class or underlying, so those columns stay honestly NULL rather
    // than guessed — same rule as the off-strategy booking path in db.rs. It
    // only reaches rows adopted HERE: a row the owning viper already wrote
    // carries its full filing columns and the insert below is a no-op for it.
    let adopt_scope = TradeScope::new("", US_VENUE, None, None);
    for p in &positions {
        let sym = p.market.as_str();
        live_ids.insert(sym.to_string());
        // Both arms adopt a WALLET-sized holding, so both write
        // `engine_attributed = 0`. `record_open_position` stamps the flag as 1,
        // which claims the share count came from the engine's own fill; a row
        // written here with that stamp would be believed over the wallet by any
        // corrector that later runs on this venue, and the flag's one job is that
        // it cannot be forged by a wallet reading. Today the US loop has no
        // corrector and its settlement passes size zero, so nothing read the
        // false stamp; the fix is so that stays true when one lands.
        match owners.get(sym) {
            // The viper's own entry row already exists — the venue confirming the
            // holding is what promotes it out of `pending`. The insert is a no-op
            // for it; it only writes when the viper's row is missing, and then
            // the size is the wallet's, not the fill's.
            // [B76] Written through the gated adoption, so a holding some
            // other row already claims (an adopted row, another squadron's
            // viper) does not gain a second, viper-named wallet-sized row.
            Some((strategy, market_name)) => {
                if db::adopt_unclaimed_holding(
                    pool, &adopt_scope, squadron_id, strategy, sym, market_name, side_label(sym), p.avg_price, p.shares,
                ).await {
                    info!("🧾 US dashboard sync [{squadron_id}]: {strategy} holds {sym} ({} sh @ ${}) with no row of its own — written at the account's size", p.shares, p.avg_price);
                }
                db::confirm_position_status_for(pool, squadron_id, strategy, sym).await;
            }
            // `positions()` is the whole account; this map is one squadron,
            // rebuilt on every rotation. A holding some row already claims
            // (another squadron's viper, or this squadron's own before the
            // rotation) is not an orphan: adopting it wrote duplicate
            // "ChainAdopted" rows for every fill once three squadrons shared
            // the account (2026-10-18), each later booked as a $0 off-strategy
            // exit, and each a second settlement booking had the position gone
            // to settlement. A holding no row claims waits out a short grace
            // before adoption, because the owner's row lands after its fill.
            // See `db::open_row_claims_token`.
            None => match db::open_row_claims_token(sym).await {
                Ok(true) => {
                    db::forget_unclaimed_holding(squadron_id, sym);
                    debug!("US dashboard sync [{squadron_id}]: {sym} is already an open-positions row — not adopting");
                }
                // [B76] The claim check and the insert run under one process-wide
                // gate, and the insert refuses when any row claims the token, so
                // two squadrons passing the grace in the same pass write one row.
                // [B112] A US holding's symbol does not say its market class,
                // so it is Unknown and fits every squadron: the pre-B112 rule.
                // The scope rule still applies once a holding can be classed.
                Ok(false) if db::may_adopt_unclaimed(squadron_id, sym, &db::AdoptionKind::Unknown) => {
                    db::forget_unclaimed_holding(squadron_id, sym);
                    if db::adopt_unclaimed_holding(
                        pool, &adopt_scope, squadron_id, "ChainAdopted", sym, sym, side_label(sym), p.avg_price, p.shares,
                    ).await {
                        info!("🧾 US dashboard sync [{squadron_id}]: adopted {sym} {} sh @ ${} — held by the account, no viper row claims it", p.shares, p.avg_price);
                    }
                }
                Ok(false) => {
                    debug!("US dashboard sync [{squadron_id}]: {sym} unclaimed — not adopted this pass (grace or another squadron's, see db::may_adopt_unclaimed)");
                }
                // Could not tell: a duplicate row is worse than a thirty-second
                // delay, so adopt nothing this pass.
                Err(e) => {
                    warn!("US dashboard sync [{squadron_id}]: open-row lookup for {sym} failed — not adopting this pass: {e}");
                }
            },
        }
        // [B75] A row adopted from the account follows the account: a holding
        // that grew (more untracked fills) or shrank (an operator sale) after
        // adoption used to keep its first size for good, because the claim
        // check above never touched a token that already had a row. Rows the
        // engine wrote from its own fills are never moved by a wallet reading.
        // [B77] Contracts above the engine's own claim on a leg no adopted row
        // carries are adopted by the same call; not while an order of this
        // engine's, any squadron's, still works on the leg (its filled count is
        // the fill feed's), and not while this squadron's guards and rows
        // disagree about what it holds there [B79].
        let order_working = crate::venues::lifecycle::any_lifecycle_tracks_leg(&MarketId::new(sym.to_string())).await;
        let view = db::SweepView { squadron_id, guards: guards.map(|_| guards_by_token.get(sym).cloned().unwrap_or_default()), order_working };
        db::follow_account_holding(sym, p.shares, p.avg_price, view).await;
        positions_value += p.shares * p.avg_price;
    }
    // ── Settled positions the venue already cash-settled ────────────────────
    //
    // Polymarket US is custodial: when a market resolves, the gateway settles
    // positions to cash internally and drops them from
    // `/v1/portfolio/positions` — there is no redemption step and no event this
    // loop observes. A position that settles between two sweeps therefore
    // arrives at the purge as "not live", where it used to be booked at its
    // last mark or, with no usable mark (a loser marks near $0.00, failing the
    // mark's own `> 0` guard), deleted with nothing booked at all — real cash
    // moved and the ledger stayed empty. Same incident class as the 2026-08-31
    // Polymarket International loss of a winning $0.80 settlement.
    //
    // So ask the gateway what each stale market resolved to, rather than
    // inferring anything. A decisive answer feeds the purge's EXISTING
    // settlement branch (booked at exactly $1.00/$0.00, idempotent,
    // deduplicated); a verifiably-still-trading market is left to the
    // mark-priced reconcile path; anything unanswered is DEFERRED — not booked,
    // not deleted — and retried on [`SETTLEMENT_PROBES`]'s per-token backoff
    // (this sweep also runs on every fill, so retry-every-sweep was a polling
    // storm), bounded by age so an unanswerable row cannot pin the table
    // forever.
    //
    // Size ZERO is passed deliberately: the settlement branch falls back to the
    // row's own share count, which US rows retain (nothing zeroes them — the
    // intl chain-drift corrector does not run here).
    let mut resolved_marks: HashMap<String, (Decimal, Decimal)> = HashMap::new();
    let mut deferred: std::collections::HashSet<String> = std::collections::HashSet::new();
    // [B119] Legs with an order still working: a quote filling in parts is
    // netted part by part, and the pair pass waits for the whole of it.
    let mut working_orders: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (token, row_ts) in db::confirmed_open_positions(pool).await {
        if crate::venues::lifecycle::any_lifecycle_tracks_leg(&MarketId::new(token.clone())).await {
            working_orders.insert(token.clone());
        }
        if live_ids.contains(&token) {
            // Live again (a portfolio blip that briefly hid it, or re-adopted):
            // clear any backoff so its NEXT stale spell probes immediately.
            SETTLEMENT_PROBES.record_decisive(&token);
            continue;
        }
        // Inside its backoff window after earlier `Unknown` answers: treat it
        // exactly as a fresh `Unknown` — defer, book nothing, delete nothing —
        // WITHOUT spending a live API call. Only a token the gateway has not
        // answered for gets here, so a normal settlement (which answers
        // decisively on first sight) is never delayed by the gate.
        if !SETTLEMENT_PROBES.should_probe(&token) {
            deferred.insert(token);
            continue;
        }
        // [B161] A leg the venue netted is held by the purge until its market
        // resolves; asking about it on every squadron's sweep would be some
        // fourteen lookups a minute. Between its once-a-minute probes it is
        // left to the purge, which holds it again while the netting stands.
        if db::netted_hold_probe_due(&token) == Some(false) {
            continue;
        }
        use crate::venues::core::TokenResolution as R;
        let age_secs = chrono::DateTime::parse_from_rfc3339(&row_ts)
            .map(|t| (Utc::now() - t.with_timezone(&Utc)).num_seconds())
            .unwrap_or(i64::MAX);
        match venue.settlement_resolution(&token).await {
            R::Resolved(px) => {
                SETTLEMENT_PROBES.record_decisive(&token);
                info!("🧾 Settled position detected [{}]: market resolution prices this leg at ${:.2} — booking", token, px);
                resolved_marks.insert(token, (px, Decimal::ZERO));
            }
            // Decisive too — the row leaves the table via the mark-priced
            // reconcile path this same sweep, so no backoff to keep; except a
            // leg the venue netted [B161], which the purge holds for the
            // result and `db::netted_hold_probe_due` re-asks once a minute.
            R::NotClosed => { SETTLEMENT_PROBES.record_decisive(&token); }
            R::Unknown if age_secs < db::SETTLEMENT_DEFER_MAX_SECS => {
                SETTLEMENT_PROBES.record_unknown(&token);
                deferred.insert(token);
            }
            R::Unknown => {
                SETTLEMENT_PROBES.record_unknown(&token);
                warn!("⚠️ Polymarket US settlement resolution unavailable for {} after {}h — falling back to mark-priced reconciliation",
                      token, age_secs / 3600);
            }
        }
    }
    // [B119] The account's size per held leg, so a pair netted against part
    // of a leg the account still holds is recognized.
    let held_sizes: HashMap<String, Decimal> = positions.iter().map(|p| (p.market.as_str().to_string(), p.shares)).collect();
    let _ = db::purge_stale_open_positions_with_holdings(pool, &live_ids, &held_sizes, &working_orders, &resolved_marks, &deferred).await;

    let total = collateral + positions_value + external_value;
    // Same reasoning as the trade loop's session P&L: portfolio value never
    // moves in ghost mode, so recording `total - starting` wrote 0.00 into every
    // snapshot beside a trades table that was steadily losing money. The chart,
    // the P&L history and the figure handed to the LLM advisor all read this
    // row, so the whole dashboard reported a flat session throughout.
    let session_pnl_recorded = if crate::helpers::dynamic_config::ghosting_now() {
        crate::helpers::metrics::realised_session_pnl()
    } else {
        total - starting
    };
    if purpose == crate::venues::core::DashboardSync::Scheduled {
        db::record_pnl_snapshot(pool, session_pnl_recorded, collateral, total).await;
    }
    (collateral, Some(total))
}

/// `YES`/`NO` label for a leg id. The leg suffix (`#long` / `#short`) decides;
/// the dash form is kept only for an unsuffixed symbol that encodes its side.
/// Reading the dash form alone labeled every `{slug}#short` leg "YES", so the
/// netted-pair pass never found a NO row and the side-aware dedup took a
/// pair's second leg for a duplicate of its first.
fn side_label(symbol: &str) -> &'static str {
    if let Some(long) = super::markets::leg_is_long(symbol) {
        return if long { "YES" } else { "NO" };
    }
    match symbol.rsplit('-').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "no" | "short" | "down" => "NO",
        _ => "YES",
    }
}

async fn wait_or_cancel(cancel: &CancellationToken, secs: u64) -> bool {
    tokio::select! {
        _ = cancel.cancelled() => true,
        _ = tokio::time::sleep(Duration::from_secs(secs)) => false,
    }
}


/// Assemble and register a single squadron for the selected US market so it
/// appears in the Control Tower's CAG squadron list.
///
/// The general wing gets placeholder signal channels (its arb loop reads prices
/// from the WS feed, not from Raptors); the crypto wing attaches the live
/// Raptor stack so the squadron detail view and downstream consumers see the
/// real intelligence feeds.
fn register_us_squadron(
    cag: &Cag,
    pair: &super::markets::UsMarketPair,
    wing: Wing,
    crypto_raptors: Option<&CryptoRaptors>,
    strike_price: Option<Decimal>,
    // The token this wing's trade loop selects on, so a stand-down stops it.
    cancel: &CancellationToken,
) -> Squadron {
    let raptors = match crypto_raptors {
        Some(r) => {
            SquadronRaptors::full(
                r.oracle.clone(),
                r.velocity.clone(),
                r.drift.clone(),
                r.funding.clone(),
                r.derivatives.clone(),
                r.tide.clone(),
                r.horizon.clone(),
            )
        }
        None => {
            // Placeholder signal channels (the general wing reads prices from
            // the WS feed). Receivers stay valid after the senders drop.
            let (_, oracle_rx) = watch::channel(Decimal::ZERO);
            let (_, velocity_rx) = watch::channel((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
            let (_, drift_rx) = watch::channel((Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
            SquadronRaptors::price_only(oracle_rx, velocity_rx, drift_rx)
        }
    };

    // Resolved once here and logged once; the trading loop resolves its own
    // copy for the config the vipers read.
    let fee_bps = market_fee_bps(pair);
    let market = MarketConfig {
        yes_token: pair.long.clone(),
        no_token: pair.short.clone(),
        market_name: pair.question.clone(),
        // Deliberately None: the squadron id derives from `{asset}-{cadence}`
        // and is the persistence key for operator config — a real close_time
        // would flip "us-open" → "us-hourly" per market and orphan saved
        // config. The trading loop's own market_cfg carries the real close.
        market_close_time: None,
        strike_price,
        window_secs: crate::helpers::time::window_secs_from_question(&pair.question),
        is_neg_risk: false,
        condition_id: String::new(),
        yes_fee_bps: fee_bps,
        no_fee_bps: fee_bps,
    };

    let name = match wing {
        Wing::Sports => "US Sports Arb",
        Wing::Politics => "US Politics Arb",
        Wing::Crypto => "US Crypto Squadron",
        Wing::Helm => "US Helm",
    };
    // Anything still addressing the sports wing by its former bare "us" — a
    // saved dashboard link, a stale client — resolves to the renamed shard
    // rather than 500ing on a missing pool.
    db::alias_pool("us", US_ASSET);
    // Helm's shard. `CryptoAsset::Custom("HELM").symbol()` lowercases to `helm`,
    // which is what `db::pool_for("helm")` and `helm_pool()` look for, and what
    // the stand-down handler uses to close a squadron's open intents. Without the
    // alias those resolve to no pool and the intents are silently never written
    // or never closed — the same gap the intl path covers with its own
    // `alias_pool("helm", ...)`.
    if wing == Wing::Helm {
        db::alias_pool(US_HELM_ASSET, US_ASSET);
    }

    // A Helm squadron is named after its market, so two of them cannot collide.
    //
    // `new_with_category` passes `None` for the name, which yields the bare
    // `{asset}-{cadence}` id — `helm-open` for every Helm squadron on this venue.
    // Two on different markets would then share one registry entry (the second
    // `insert` replacing the first and its cancel token), one set of
    // `PositionKey`s, and one intent namespace, so closing one squadron's intents
    // would close the other's. Helm is the class where concurrency is expected:
    // `helm_max_open_intents` defaults to two. The intl and Kalshi paths already
    // pass a name; this venue dropped it.
    let squadron = Squadron::new_named(
        CryptoAsset::Custom(wing.asset().to_uppercase()),
        SquadronConfig::arb_wing(name),
        market,
        raptors,
        // "sports", "crypto", … straight from the venue.
        Some(pair.category.clone()).filter(|c| !c.is_empty()),
        if wing == Wing::Helm { Some(pair.slug.as_str()) } else { None },
    );
    cag.register_with_cancel(&squadron, cancel.clone());
    squadron
}

/// Derive a squadron display name from its resolved market class, so the name
/// describes what the squadron hunts rather than a fixed "US Retail Arb".
/// Falls back to a venue-generic name for the `unknown` class.
fn us_squadron_name(class: &str) -> String {
    match class {
        "sports"   => "US Sports Squadron",
        "politics" => "US Politics Squadron",
        "crypto"   => "US Crypto Squadron",
        _           => "US Retail Squadron",
    }
    .to_string()
}

/// Ensure a `squadron_configs` row exists for this squadron so the Control
/// Tower's detail view can render the Viper strategy cards.
///
/// Only seeds when absent, so operator config edits made via
/// `PATCH /api/squadrons/{id}/config` survive a restart.
/// Ensure the squadron has a config row, then apply the operator's deploy-time
/// per-viper budgets on top of it.
///
/// `budgets` is empty for a rotated market — the venue chose it, not an
/// operator — and non-empty only for a pinned deployment. Applying them after
/// the row exists rather than only when seeding it means a redeploy onto a
/// squadron id that already has config still honors the numbers just entered,
/// which is what the deploy dialog implies and what Polymarket International
/// has always done.
async fn seed_squadron_config(squadron_id: &str, budgets: &std::collections::HashMap<String, f64>) {
    if let Some(pool) = db::pool() {
        if db::squadron_config_get(pool, squadron_id).await.is_none() {
            DynamicConfig::init_for_squadron(squadron_id).await;
        }
    }
    if budgets.is_empty() {
        return;
    }
    let current = DynamicConfig::load_for_squadron(squadron_id).await;
    let mut cfg = (*current).clone();
    if crate::venues::deployment::apply_viper_budgets(&mut cfg, budgets) {
        cfg.save_for_squadron(squadron_id).await;
    }
}

/// Publish the US venue's Raptor telemetry into the `/api/status` health map.
///
/// Keyed by the wing's asset slug so the squadron detail panel finds it. The US
/// order-book WS feed is the price source for both wings (the crypto wing's
/// real raptors additionally publish under their own underlying key, e.g.
/// "btc"); there is no separate funding raptor for the general wing, so both
/// flags track the same `connected` state.
fn publish_us_raptor_health(
    tx: &watch::Sender<HashMap<String, AssetRaptorHealth>>,
    asset: &str,
    connected: bool,
) {
    tx.send_modify(|map| {
        let h = map.entry(asset.to_string()).or_default();
        h.price_connected = connected;
        h.funding_connected = connected;
    });
}

/// Publish the active market under **every** resolved viper kind into the
/// `/api/status` strategy→market map, so each viper card in the squadron detail
/// (Arbitrage, Maker, …) shows the market it's running on — not just Arbitrage.
/// Publish "which market is each viper working" for the Control Tower.
///
/// Keyed by SQUADRON and viper kind, not by viper kind alone. Both US wings run
/// the same venue-agnostic vipers, so a bare kind meant the crypto wing
/// overwrote the general wing's entry and the squadron page showed one market in
/// its header while the viper strip named the other. Kalshi has the same shape
/// with three squadrons.
///
/// The squadron id is used rather than the asset because Kalshi's squadron asset
/// is "KALSHI" for every one of its squadrons, which would collide again.
fn publish_us_strategy_market(
    tx: &watch::Sender<HashMap<String, String>>,
    squadron_id: &str,
    viper_kinds: &[String],
    market_name: &str,
) {
    tx.send_modify(|map| {
        for kind in viper_kinds {
            map.insert(crate::state::strategy_market_key(squadron_id, kind), market_name.to_string());
        }
    });
}


/// [E95] Re-point the `strategy_markets` entries of vipers whose role is not
/// the primary: Window to the window market (when there is one), UltraShort to
/// none, since Polymarket US lists no 15-minute markets.
fn publish_us_roles(
    tx: &watch::Sender<HashMap<String, String>>,
    squadron_id: &str,
    strategies: &[Box<dyn crate::orchestrator::strategy::Strategy>],
    maker_question: Option<&str>,
) {
    use crate::orchestrator::strategy::MarketRole;
    tx.send_modify(|map| {
        for s in strategies {
            let market = match s.market_role() {
                MarketRole::Hourly => continue,
                MarketRole::Window => match maker_question { Some(q) => q, None => continue },
                MarketRole::UltraShort => "",
            };
            let key = s.name()
                .strip_suffix("Strategy").unwrap_or(&s.name()).to_lowercase()
                .replace("timedecay", "time_decay")
                .replace("trendreversal", "trendcapture");
            map.insert(crate::state::strategy_market_key(squadron_id, &key), market.to_string());
        }
    });
}

/// Drop map entries the operator closed by hand (the Trade Log's Close Now)
/// since the last tick. Keyed by strategy and token, so another strategy's live
/// position on the same token is untouched, and consumed only by a loop that
/// holds the entry, so a sibling squadron's tick cannot take it. The exit arm
/// checks the same registry before selling, so the 30-second cadence here is
/// only how long the exposure caps keep counting a closed position [B73].
async fn release_operator_closed_positions(venue: &UsRetailVenue, pool: &Option<sqlx::SqlitePool>, positions: &Arc<Mutex<PositionMap>>, lifecycle: &OrderLifecycle) {
    let mut map = positions.lock().await;
    let closed: Vec<PositionKey> = map.iter()
        .filter(|(k, p)| db::take_operator_release(&k.strategy, k.market.as_str(), p.opened_at))
        .map(|(k, _)| k.clone())
        .collect();
    let mut stranded = Vec::new();
    for k in closed {
        let partner = map.remove(&k).and_then(|p| p.paired_leg_token_id);
        info!("🧾 Released {}'s in-memory position on {} — the operator closed it from the Trade Log", k.strategy, k.market);
        if let Some(partner) = partner.filter(|_| lone_leg_policy(&k.strategy) == LoneLegPolicy::HoldAndManage) {
            stranded.push((k.strategy, partner));
        }
    }
    drop(map);
    // [B138] The operator sold a HoldAndManage lone leg: its partner's bid
    // has no pair left to complete.
    for (strategy, partner) in stranded {
        pull_partner_after_lone_leg_exit(venue, pool, positions, lifecycle, &strategy, &partner, "closed by the operator").await;
    }
}

/// [B138] After a `HoldAndManage` (Time Decay) lone leg has left this loop,
/// sold by its stop or closed by the operator, pull the partner's bid still
/// resting on the book: with the held leg gone there is no pair left for it
/// to complete, and a fill now would be a fresh one-sided position nobody
/// chose, minutes before the close. The lifecycle settles every race (a bid
/// that filled first is confirmed as a position, a partial fill keeps its
/// traded part); its reports are drained here so the partner's row follows.
/// On 2026-12-03 the eth-open NO 0.47 bid rested to the close after the YES
/// leg was stopped (trade 1063); Polymarket International had pulled it from
/// the start, this loop never had.
async fn pull_partner_after_lone_leg_exit(
    venue: &UsRetailVenue,
    pool: &Option<sqlx::SqlitePool>,
    positions: &Arc<Mutex<PositionMap>>,
    lifecycle: &OrderLifecycle,
    strategy_name: &str,
    partner: &MarketId,
    why: &str,
) {
    match lifecycle.pull_stranded_partner(venue, positions, strategy_name, partner).await {
        PartnerPull::Pulled(n) => info!("🧹 [{strategy_name}] pulled {n} resting partner bid(s) on {partner} after the lone-leg exit ({why}) — no pair left to complete"),
        PartnerPull::Held => info!("🧾 [{strategy_name}] partner leg {partner} had filled by the lone-leg exit ({why}) — a position of its own, managed by the viper"),
        PartnerPull::Nothing => {}
        PartnerPull::Unconfirmed => warn!("⚠️ [{strategy_name}] partner bid on {partner} could not be canceled after the lone-leg exit ({why}) — stays tracked; the reconciler or the quote backstop ends it"),
    }
    settle_lifecycle_reports(pool, lifecycle).await;
}

/// Drop map entries for tokens whose `open_positions` row the settlement
/// sweep in `sync_dashboard` has just booked and deleted — see the Kalshi
/// twin; the sweep is DB-only and the map is this loop's to keep honest.
async fn release_swept_positions(positions: &Arc<Mutex<PositionMap>>) {
    // Read, not drained: every squadron loop sees every release [B99].
    let dead = db::release_swept_from_map(&mut *positions.lock().await);
    for k in dead {
        info!("🧾 Released {}'s in-memory position on {} — the settlement sweep booked and closed the row", k.strategy, k.market);
    }
    apply_netted_resizes(positions).await;
}

/// A netted pair booked part of a leg still held: the guard follows its row.
/// Run on the dash tick, before each reconcile and before each exit is sized.
async fn apply_netted_resizes(positions: &Arc<Mutex<PositionMap>>) {
    for (k, shares) in db::apply_netted_guard_resizes(&mut *positions.lock().await) {
        info!("🧾 {}'s guard on {} shrunk to {shares} — the rest was booked as a netted pair", k.strategy, k.market);
    }
}

#[cfg(test)]
mod tiered_fee_tests {
    use super::us_market_fee;
    use rust_decimal_macros::dec;

    /// [GitHub #13] Since 2026-11-06 the gateway publishes the Tier 1 rate
    /// (0.095) on every market while the account pays its own tier. A market
    /// is priced at the lower of the two; one publishing nothing takes the
    /// account's rate; a published zero stays a free market.
    #[test]
    fn a_market_is_priced_at_the_lower_of_its_published_rate_and_the_account_tier() {
        assert_eq!(us_market_fee(Some(dec!(0.095)), dec!(0.075)), (dec!(0.075), 188));
        assert_eq!(us_market_fee(Some(dec!(0.095)), dec!(0.095)), (dec!(0.095), 238));
        assert_eq!(us_market_fee(Some(dec!(0.06)), dec!(0.095)), (dec!(0.06), 150), "a cheaper market keeps its own figure");
        assert_eq!(us_market_fee(None, dec!(0.085)), (dec!(0.085), 212), "212.5 rounds to even");
        assert_eq!(us_market_fee(Some(dec!(0)), dec!(0.095)), (dec!(0), 0));
    }

    /// The tier table, the build default and the knob's floor are one fact.
    #[test]
    fn the_tier_table_agrees_with_the_default_and_the_floor() {
        let tiers = crate::venues::us::TAKER_FEE_TIERS;
        assert_eq!(tiers[0], crate::config::US_TAKER_FEE_RATE, "the default is Tier 1");
        assert_eq!(tiers[3], crate::helpers::dynamic_config::US_TAKER_FEE_LOWEST_TIER);
        assert!(tiers.windows(2).all(|w| w[0] > w[1]), "cheaper with volume");
    }
}

#[cfg(test)]
mod side_label_tests {
    use super::side_label;

    #[test]
    fn the_leg_suffix_decides_the_side() {
        assert_eq!(side_label("cpc-btc-above-wk-2026-12-18-25000#short"), "NO");
        assert_eq!(side_label("cpc-btc-above-wk-2026-12-18-25000#long"), "YES");
        assert_eq!(side_label("aec-nfl-lac-ten-2026-09-14-ten#short"), "NO");
        assert_eq!(side_label("legacy-market-no"), "NO");
        assert_eq!(side_label("legacy-market-yes"), "YES");
    }
}

#[cfg(test)]
mod carry_tests {
    use super::*;
    use crate::state::Position;

    /// [B159] A confirmed guard on a secondary market with hours left is carried
    /// past the primary's close; one about to close is not.
    #[tokio::test]
    async fn a_long_dated_position_is_carried_and_a_closing_one_is_not() {
        let cfg = |secs: i64| MarketConfig {
            yes_token: MarketId::new("btc-daily#long"), no_token: MarketId::new("btc-daily#short"),
            market_name: "BTC daily".into(), market_close_time: Some(Utc::now() + chrono::Duration::seconds(secs)),
            strike_price: None, window_secs: None, is_neg_risk: false, condition_id: String::new(), yes_fee_bps: 0, no_fee_bps: 0,
        };
        let held = || {
            let mut m = PositionMap::new();
            m.insert(PositionKey::new("btc-us", "MakerStrategy", MarketId::new("btc-daily#short")), Position {
                shares: dec!(3), avg_entry: dec!(0.31), opened_at: Utc::now(), close_time: None, market_name: "m".into(),
                pair_token_id: MarketId::new("btc-daily#short"), fill_confirmed_at: Some(Utc::now()), paired_leg_token_id: None, entry_fee: Decimal::ZERO,
            });
            Arc::new(Mutex::new(m))
        };
        let p = held();
        let c = carry_from("btc-us", &p, Some(&cfg(6 * 3600)), Some("btc-daily"), Utc::now()).await.expect("carried");
        assert_eq!((c.guards.len(), p.lock().await.len()), (1, 0));
        let p = held();
        assert!(carry_from("btc-us", &p, Some(&cfg(300)), Some("btc-daily"), Utc::now()).await.is_none());
    }
}
