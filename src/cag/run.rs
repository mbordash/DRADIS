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

/// CAG run — the market-rotation loop extracted from `main.rs` (Phase 3f-5).
///
/// `run_market_loop` is the single entry-point that drives the full lifecycle
/// of a trading session: initial market bootstrap → WS subscription →
/// `Squadron::patrol()` delegation → market rotation → repeat.
///
/// `main.rs` (Phase 3f-5+) is reduced to a thin bootstrapper that assembles
/// the infrastructure handles bundled in `RunArgs` and calls this function once.
/// It is expected to loop for the lifetime of the process.

use std::collections::HashMap;
use std::sync::{Arc, atomic::AtomicU64, RwLock};

use alloy::primitives::{Address, U256};
use alloy::providers::Provider;
use alloy::signers::local::LocalSigner;
use chrono::Utc;
use rust_decimal_macros::dec;
use tokio::sync::{watch, Mutex};
use tokio::time::{Duration, Instant};
use tracing::{info, warn};

use polymarket_client_sdk_v2::clob::Client as ClobClient;
use polymarket_client_sdk_v2::auth::state::Authenticated;
use polymarket_client_sdk_v2::auth::Normal;

use crate::cag::{Cag, SessionState};
use crate::helpers::dynamic_config::DynamicConfig;
use crate::helpers::market::{get_market_pair, extract_strike_price, MarketCandidate};
use crate::helpers::time::fetch_historical_strike_price;
use crate::state::{MarketConfig, PriceState};
use crate::tasks::market_monitor::{run_market_monitor, MarketState};
use crate::squadron::{Squadron, SquadronConfig, SquadronRaptors, CryptoAsset, PatrolContext, MarketPriceFeeds};
use crate::venues::intl::{market_id_from_u256, u256_from_market_id};
use tokio_util::sync::CancellationToken;

// ─── RunArgs ──────────────────────────────────────────────────────────────────

/// All infrastructure handles that `run_market_loop` needs to drive the
/// full market-rotation lifecycle.
///
/// Constructed by `main.rs` (Phase 3f-5+) and passed once to
/// `run_market_loop`, which loops forever until the process exits.
pub struct RunArgs<P> {
    /// CAG registry — squadrons are registered/updated here on each rotation.
    pub cag: Cag,
    /// Authenticated CLOB REST client.
    pub trading_client: Arc<ClobClient<Authenticated<Normal>>>,
    /// Shared reqwest HTTP client (DNS pre-pinned in main.rs).
    pub shared_http: Arc<reqwest::Client>,
    /// Session-scoped nonce manager (Maker/Safe wallet).
    pub nonce_manager: Arc<AtomicU64>,
    /// EOA signing key — cheaply cloned per order placement.
    pub signer: LocalSigner<alloy::signers::k256::ecdsa::SigningKey>,
    /// Polymarket Safe (maker) address.
    pub safe_address: Address,
    /// Externally owned account address.
    pub eoa_address: Address,
    /// Alloy wallet provider — used only by the settlement task.
    pub wallet_provider: P,
    /// Lowercase crypto symbol (e.g. `"btc"`) for market discovery.
    pub crypto_filter: String,
    /// Raptor signal receivers — cloned into each new Squadron on rotation.
    pub raptor_signals: SquadronRaptors,
    /// Session-scoped shared state (positions, PnL, collateral, etc.).
    pub session: SessionState,
    // Note: Squadron configs are now per-squadron, loaded from DB on deployment.
    // Global config_tx/config_rx removed in favor of squadron-scoped DynamicConfig.
    /// Broadcasts the strategy→market mapping to the Control Tower status feed.
    pub markets_tx: Arc<watch::Sender<HashMap<String, String>>>,
    // ── Notification credentials ─────────────────────────────────────────────
    pub tg_token:               String,
    pub tg_chat_id:             String,
    pub tw_api_key:             String,
    pub tw_api_secret:          String,
    pub tw_access_token:        String,
    pub tw_access_token_secret: String,
    /// UNIX epoch seconds updated by the status task — read by the OS-thread watchdog.
    pub process_heartbeat_secs: Arc<AtomicU64>,
    /// External cancellation token — fired by `Cag::stand_down_asset()` to
    /// request a graceful exit of this asset's entire market-rotation loop.
    /// Checked at the top of every `'market_loop` iteration before any I/O.
    pub cancel: CancellationToken,
}

// ─── run_market_loop ──────────────────────────────────────────────────────────

/// Drive the full market-rotation lifecycle for one DRADIS session.
///
/// This function contains the logic of `main.rs`'s `'market_loop` (Phase 3f-5),
/// promoted into the CAG layer so `main.rs` is reduced to a thin bootstrapper.
///
/// Flow:
///  1. Bootstrap: poll Gamma API until a valid initial market is available.
///  2. Resolve strike prices for hourly + maker markets.
///  3. Create the `market_rx` watch channel seeded with the initial state.
///  4. Spawn the background `market_monitor` task.
///  5. Construct `PatrolContext` (lives outside the rotation loop so cooldown
///     maps survive market switches).
///  6. `'market_loop`: fetch fee rates → build `Squadron` → call `patrol()`.
///     Repeats on every market rotation.
///
/// **Expected to loop for the process lifetime.** Only exits on `process::exit`.
pub async fn run_market_loop<P>(args: RunArgs<P>)
where
    P: Provider + Clone + Send + Sync + 'static,
{
    let RunArgs {
        cag,
        trading_client,
        shared_http,
        nonce_manager,
        signer,
        safe_address,
        eoa_address,
        wallet_provider,
        crypto_filter,
        raptor_signals,
        session,
        markets_tx,
        tg_token,
        tg_chat_id,
        tw_api_key,
        tw_api_secret,
        tw_access_token,
        tw_access_token_secret,
        process_heartbeat_secs,
        cancel,
    } = args;

    // ── Sentinel price feeds — replaced on first WS subscription ─────────────
    // PatrolContext requires `watch::Receiver<PriceState>` for its `feeds` field.
    // We seed it with zeroed sentinels here; the real receivers are installed by
    // `squadron.subscribe_markets()` inside 'market_loop before patrol() starts.
    let (_sentinel_tx, sentinel_rx) = watch::channel::<PriceState>(
        (dec!(0), dec!(0), dec!(1), dec!(0), Utc::now(), dec!(0), dec!(0)));

    // ── Bootstrap: poll Gamma API until we have a valid initial market ────────
    let mut bootstrap_attempts = 0u32;
    let (mut initial_hourly_candidate, mut initial_maker_candidate) = loop {
        let (hourly_cand, maker_cand) = get_market_pair(&shared_http, &crypto_filter).await;

        if hourly_cand.yes_token != market_id_from_u256(U256::ZERO) {
            info!("✅ Found initial hourly market: \"{}\"", hourly_cand.name);
            break (hourly_cand, maker_cand);
        }

        if maker_cand.is_some() {
            info!("⚠️ No hourly market found, but a maker market is available. Starting with maker market context.");
            break (
                MarketCandidate {
                    yes_token: market_id_from_u256(U256::ZERO), no_token: market_id_from_u256(U256::ZERO),
                    name: String::new(), link: String::new(),
                    description: String::new(), is_hot: false,
                    close_time: None, volume: 0.0,
                    condition_id: String::new(), strike_price: None,
                },
                maker_cand,
            );
        }

        bootstrap_attempts += 1;
        warn!("⏳ No active hourly or maker market found (attempt {}) — retrying in 30s...", bootstrap_attempts);
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
    };

    // ── Resolve strike prices ─────────────────────────────────────────────────
    if initial_hourly_candidate.yes_token != market_id_from_u256(U256::ZERO) {
        let mut strike = extract_strike_price(&initial_hourly_candidate.name);
        if strike.is_none() {
            strike = fetch_historical_strike_price(&shared_http, &crypto_filter, &initial_hourly_candidate.description).await;
            if strike.is_none() {
                strike = fetch_historical_strike_price(&shared_http, &crypto_filter, &initial_hourly_candidate.name).await;
            }
            if strike.is_none() {
                strike = crate::helpers::time::fetch_strike_price_from_close_time(
                    &shared_http, &crypto_filter, initial_hourly_candidate.close_time, &initial_hourly_candidate.name,
                ).await;
            }
        }
        initial_hourly_candidate.strike_price = strike;
        if strike.is_some() { info!("✅ Hourly market strike price resolved: ${}", strike.unwrap()); }
    } else {
        info!("⏳ No initial hourly market found. Waiting for market monitor to find one.");
    }

    if let Some(ref mut mk) = initial_maker_candidate {
        let mut strike = extract_strike_price(&mk.name);
        if strike.is_none() {
            strike = fetch_historical_strike_price(&shared_http, &crypto_filter, &mk.description).await;
            if strike.is_none() {
                strike = fetch_historical_strike_price(&shared_http, &crypto_filter, &mk.name).await;
            }
            // [B171] A daily market's text names no time since 2026-11-17.
            if strike.is_none() {
                strike = crate::helpers::time::fetch_strike_price_from_close_time(&shared_http, &crypto_filter, mk.close_time, &mk.name).await;
            }
        }
        mk.strike_price = strike;
        if strike.is_some() { info!("✅ Maker market strike price resolved: ${}", strike.unwrap()); }
    } else {
        info!("⏳ No initial maker market found. Waiting for market monitor to find one.");
    }

    // ── Create the market watch channel seeded with the initial state ─────────
    let initial_market_state: MarketState = (
        initial_hourly_candidate.yes_token,
        initial_hourly_candidate.no_token,
        initial_hourly_candidate.name.clone(),
        initial_hourly_candidate.close_time,
        initial_hourly_candidate.strike_price,
        initial_hourly_candidate.description.clone(),
        initial_maker_candidate,
        initial_hourly_candidate.condition_id.clone(),
    );
    let (market_tx, market_rx) = watch::channel(initial_market_state);

    // Spawn the background market monitor — polls Gamma API and updates
    // `market_tx` whenever a new hourly or maker market becomes available.
    tokio::spawn(run_market_monitor(
        Arc::clone(&shared_http),
        crypto_filter.clone(),
        market_tx.clone(),
    ));

    // ── Construct PatrolContext (lives OUTSIDE 'market_loop) ─────────────────
    // Per-market fields (`feeds`, `maker_market_config`, `market_started_at`)
    // are updated in-place before each `patrol()` invocation so cooldown maps
    // survive market rotations without Arc/Mutex overhead.
    let mut patrol_ctx = PatrolContext {
        session:        session.clone(),
        trading_client: Arc::clone(&trading_client),
        nonce_manager:  Arc::clone(&nonce_manager),
        signer:         signer.clone(),
        safe_address,
        eoa_address,
        shared_http:    Arc::clone(&shared_http),
        wallet_provider: wallet_provider.clone(),
        market_rx:       market_rx.clone(),
        dynamic_config:  Arc::new(RwLock::new(DynamicConfig::default())), // placeholder, set per squadron
        markets_tx:      Arc::clone(&markets_tx),
        crypto_filter:   crypto_filter.clone(),
        tg_token:              tg_token.clone(),
        tg_chat_id:            tg_chat_id.clone(),
        tw_api_key:            tw_api_key.clone(),
        tw_api_secret:         tw_api_secret.clone(),
        tw_access_token:       tw_access_token.clone(),
        tw_access_token_secret: tw_access_token_secret.clone(),
        process_heartbeat_secs: Arc::clone(&process_heartbeat_secs),
        last_heartbeat_at:      Arc::new(Mutex::new(Instant::now())),
        // Per-market fields — updated inside 'market_loop before each patrol():
        feeds: MarketPriceFeeds {
            hourly_yes: sentinel_rx.clone(),
            hourly_no:  sentinel_rx.clone(),
            maker_yes:  None,
            maker_no:   None,
        },
        maker_market_config: None,
        market_started_at:   Utc::now(),
        cag: cag.clone(),
        // Cooldown maps — start empty; survive market rotations because they
        // live here, outside 'market_loop, not inside patrol().
        last_trade_time:        HashMap::new(),
        last_stop_loss_time:    HashMap::new(),
        last_expiry_exit_time:  HashMap::new(),
        last_exit_attempt_time: HashMap::new(),
        consecutive_stop_losses: HashMap::new(),
        hourly_recorder: None,
    };

    // ── Market-rotation loop ──────────────────────────────────────────────────
    // Restarts on every market rotation (market_rx.changed() fires inside
    // patrol()) or when the loop-watchdog forces a restart via patrol_cancel.
    // The hourly market the previous iteration flew. A restart that keeps the
    // same hourly (a maker-venue change, a retried fee lookup) keeps the
    // patrol's market clock too; see `market_started_at_for` (B60).
    let mut last_hourly_cid: Option<String> = None;

    // The token the current squadron is registered under: a child of `cancel`,
    // minted per squadron below. Checked here, at the top, rather than only
    // after `patrol()` returns, because the maker fee and neg-risk lookups
    // `continue 'market_loop` on an error or timeout, and a Stand Down that
    // landed during one of those would otherwise be overwritten by a fresh
    // squadron registered under the same id.
    let mut squadron_cancel: Option<CancellationToken> = None;

    'market_loop: loop {
        // Check external cancellation token — fired by Cag::stand_down_asset().
        // Checked first so a stand-down during bootstrap or fee-rate fetch is
        // honored immediately without waiting for the next I/O timeout.
        if cancel.is_cancelled() {
            info!("🛬  run_market_loop [{}]: cancellation token fired — exiting loop", crypto_filter.to_uppercase());
            break 'market_loop;
        }
        // An operator Stand Down ends the asset loop, as it always has. A
        // retirement falls through to the `is_retired()` branch below, which
        // idles 30 s at a time so the process stays up for the backup (B59).
        if squadron_cancel.as_ref().is_some_and(|t| stand_down_ends_the_loop(t.is_cancelled(), crate::helpers::migration::is_retired())) {
            info!("🛬  run_market_loop [{}]: squadron stood down — exiting loop", crypto_filter.to_uppercase());
            break 'market_loop;
        }

        // A retired instance keeps its crypto squadron down: the instance
        // replacing it is taking over the wallet (helpers::migration).
        if crate::helpers::migration::is_retired() {
            // [E102] Idling on purpose: keep this loop's heartbeat fresh.
            crate::helpers::rotation::touch(&process_heartbeat_secs);
            let cancelled = tokio::select! {
                _ = cancel.cancelled() => true,
                _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => false,
            };
            if cancelled {
                break 'market_loop;
            }
            continue 'market_loop;
        }

        let (
            hourly_yes_token,
            hourly_no_token,
            hourly_market_name,
            hourly_market_close_time,
            hourly_strike_price,
            _hourly_desc,
            maker_market_candidate_from_channel,
            hourly_condition_id,
        ) = patrol_ctx.market_rx.borrow().clone();

        // Shadowing rebind. The `else` branch below resolves to no hourly market
        // and yields None here, so this is the binding to read afterwards — the
        // outer one still holds whatever the channel last published and would
        // hand a stale close time to a zero-token market.
        let (hourly_yes_token, hourly_no_token, hourly_market_name, hourly_market_close_time,
             hourly_strike_price, _hourly_desc, hourly_condition_id,
             hourly_is_neg_risk, hourly_yes_fee_rate, hourly_no_fee_rate)
            = if hourly_yes_token != market_id_from_u256(U256::ZERO)
        {
            let now = Utc::now();
            if let Some(close_time) = hourly_market_close_time {
                let seconds_until_expiry = (close_time - now).num_seconds();
                if seconds_until_expiry < crate::config::MIN_SECONDS_TO_EXPIRY_FOR_ENTRY {
                    warn!("⚠️ Hourly market expiring too soon ({}s left)!", seconds_until_expiry);
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    continue 'market_loop;
                }
                info!("⏰ Hourly market closes in {}s", seconds_until_expiry);
            }

            info!("🛫 Starting Orchestrated Trading on hourly market: \"{}\"", hourly_market_name);

            let yes_fee_rate = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.fee_rate_bps(u256_from_market_id(&hourly_yes_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.base_fee,
                Ok(Err(e)) => { warn!("⚠️ hourly fee_rate YES error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ hourly fee_rate YES timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            let no_fee_rate = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.fee_rate_bps(u256_from_market_id(&hourly_no_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.base_fee,
                Ok(Err(e)) => { warn!("⚠️ hourly fee_rate NO error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ hourly fee_rate NO timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            let is_neg_risk = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.neg_risk(u256_from_market_id(&hourly_yes_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.neg_risk,
                Ok(Err(e)) => { warn!("⚠️ hourly neg_risk error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ hourly neg_risk timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            info!("✅ Hourly market settings: NegRisk: {} | YES fee {} bps | NO fee {} bps",
                is_neg_risk, yes_fee_rate, no_fee_rate);
            (hourly_yes_token, hourly_no_token, hourly_market_name, hourly_market_close_time,
             hourly_strike_price, _hourly_desc, hourly_condition_id, is_neg_risk, yes_fee_rate, no_fee_rate)
        } else {
            info!("⚠️ No active hourly market found. Hourly-dependent strategies will be inactive.");
            (market_id_from_u256(U256::ZERO), market_id_from_u256(U256::ZERO), String::new(), None, None, String::new(), String::new(), false, 0u32, 0u32)
        };

        let _market_started_at = Utc::now();

        // ── Assemble the hourly MarketConfig and Squadron ─────────────────────
        let hourly_market_config_for_squadron = MarketConfig {
            yes_token:         hourly_yes_token.clone(),
            no_token:          hourly_no_token.clone(),
            market_name:       hourly_market_name.clone(),
            // The real close time. This MarketConfig is BOTH the squadron's
            // identity and the `ctx.market` every hourly-venue viper reads, so
            // it has to carry it.
            //
            // 65e0b42 set this to None to stop the squadron id flipping between
            // `btc-hourly` and `btc-open` — the cadence component used to be
            // derived from whether this field was set, which split one logical
            // squadron across two config rows. That was a real defect, but the
            // cure was applied to the wrong layer: `Squadron::new` now hardcodes
            // `let cadence = "open"`, so identity no longer depends on this field
            // at all, and blanking it only blinded the vipers. Its comment
            // pointed at a `hourly_market_config_for_ctx` that was never written.
            //
            // Observed on the v1.0.4 Marketplace AMI 2026-08-29: TimeDecay idled
            // on "market has no close time" on every tick for five hours, and
            // Momentum's `if let Some(close_time)` expiry guard silently never
            // ran — it would have entered inside the min-secs-to-expiry window.
            //
            // Kalshi (trader.rs:856) and the US wing (trader.rs:1000) pass the
            // real value here; adama.rs does too, and says so at line 142.
            market_close_time: hourly_market_close_time,
            strike_price:      hourly_strike_price,
            window_secs:       crate::helpers::time::window_secs_from_question(&hourly_market_name),
            is_neg_risk:       hourly_is_neg_risk,
            condition_id:      hourly_condition_id.clone(),
            yes_fee_bps:       hourly_yes_fee_rate,
            no_fee_bps:        hourly_no_fee_rate,
        };
        let squadron_raptors = SquadronRaptors::full(
            raptor_signals.oracle.clone(),
            raptor_signals.velocity.clone(),
            raptor_signals.drift.clone(),
            raptor_signals.funding.clone().expect("funding raptor always present"),
            raptor_signals.derivatives.clone().expect("derivatives raptor always present"),
            raptor_signals.tide.clone(),
            raptor_signals.horizon.clone(),
        );
        let mut squadron = Squadron::new(
            patrol_ctx.crypto_filter.parse::<CryptoAsset>().unwrap_or(CryptoAsset::Btc),
            SquadronConfig::full_wing(
                format!("Full Wing — {}", patrol_ctx.crypto_filter.to_uppercase())
            ),
            hourly_market_config_for_squadron,
            squadron_raptors,
        );

        // Load squadron-scoped config, preserving operator edits made via the
        // Control Tower. Only seeds compile-time defaults the first time this
        // squadron is deployed — a restart or hourly rotation reuses the stable
        // squadron id and the persisted row, so a disabled viper stays disabled.
        // [E102a] An asset other than the instance's primary one starts held
        // the first time its squadron row is created.
        let held = crate::helpers::dynamic_config::starts_held(&patrol_ctx.crypto_filter, true).await;
        let hold_existing = crate::helpers::dynamic_config::holds_existing_row(&patrol_ctx.crypto_filter, true);
        let squadron_config = DynamicConfig::load_or_init_for_squadron_held(&squadron.id, held, hold_existing).await;
        patrol_ctx.dynamic_config = Arc::new(RwLock::new((*squadron_config).clone()));

        // Register the live config handle so squadron-scoped PATCHes apply on the
        // next patrol tick instead of only at the next market rotation.
        crate::helpers::dynamic_config::register_squadron_config_handle(
            &squadron.id,
            Arc::clone(&patrol_ctx.dynamic_config),
        );

        squadron.start_patrol();
        info!("🛫  Squadron [{}] → state={}", squadron.id, squadron.state);

        // Register with CAG so GET /api/squadrons shows this deployment.
        //
        // Registered with a CHILD of the loop's token, not the token itself. On
        // this venue a squadron IS the asset's current market, so an operator
        // Stand Down still ends the asset loop (`stand_down_ends_the_loop`
        // below); the child exists so that a migration retirement, which
        // stands every squadron down through this same token, does not. With
        // the loop's own token registered, `stand_down_squadrons()` in
        // `migration::prepare` ended this loop, `main.rs` finished awaiting the
        // loop tasks, and the process exited 0 about 150 ms later: Docker
        // restarted it retired, the in-memory backup task was gone, and the
        // first "Retire and back up" click never produced a download. Seen on
        // production 2026-10-13 (B59); the second click worked because the
        // fresh process had no progress state to lose.
        let this_squadron_cancel = cancel.child_token();
        squadron_cancel = Some(this_squadron_cancel.clone());
        let _squadron_id = patrol_ctx.cag
            .register_with_cancel(&squadron, this_squadron_cancel.clone());

        // Classify this market and link it to its eligible raptors/vipers via
        // the shared DB taxonomy (crypto → price+funding + full viper suite).
        // Same venue-neutral path the US venue uses, so adding sports/politics
        // raptors later lights them up here too with no code change.
        squadron.classify_and_link().await;

        // ── Subscribe to WS orderbook feeds for this market rotation ──────────
        let maker_tokens = maker_market_candidate_from_channel
            .as_ref()
            .map(|mk| (
                u256_from_market_id(&mk.yes_token).unwrap_or_default(),
                u256_from_market_id(&mk.no_token).unwrap_or_default(),
            ));
        patrol_ctx.feeds = squadron.subscribe_markets(
            u256_from_market_id(&hourly_yes_token).unwrap_or_default(),
            u256_from_market_id(&hourly_no_token).unwrap_or_default(),
            maker_tokens,
        );

        // ── Resolve maker market config ───────────────────────────────────────
        let maker_market_config: Option<MarketConfig> = if let Some(ref mk) = maker_market_candidate_from_channel {
            let mk_yes_fee = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.fee_rate_bps(u256_from_market_id(&mk.yes_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.base_fee,
                Ok(Err(e)) => { warn!("⚠️ maker fee_rate YES error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ maker fee_rate YES timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            let mk_no_fee = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.fee_rate_bps(u256_from_market_id(&mk.no_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.base_fee,
                Ok(Err(e)) => { warn!("⚠️ maker fee_rate NO error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ maker fee_rate NO timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            let mk_neg_risk = match tokio::time::timeout(
                Duration::from_secs(10),
                patrol_ctx.trading_client.neg_risk(u256_from_market_id(&mk.yes_token).unwrap_or_default()),
            ).await {
                Ok(Ok(r))  => r.neg_risk,
                Ok(Err(e)) => { warn!("⚠️ maker neg_risk error: {} — retrying init in 5s: {}", e, e); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
                Err(_)     => { warn!("⚠️ maker neg_risk timed out (10s) — retrying init in 5s"); tokio::time::sleep(Duration::from_secs(5)).await; continue 'market_loop; }
            };
            info!("✅ Maker market settings: \"{}\" | NegRisk: {} | YES {} bps | NO {} bps",
                mk.name, mk_neg_risk, mk_yes_fee, mk_no_fee);
            Some(MarketConfig {
                yes_token: mk.yes_token.clone(),
                no_token: mk.no_token.clone(),
                market_name: mk.name.clone(),
                market_close_time: mk.close_time,
                strike_price: mk.strike_price,
                window_secs: crate::helpers::time::window_secs_from_question(&mk.name),
                is_neg_risk: mk_neg_risk,
                condition_id: mk.condition_id.clone(),
                yes_fee_bps: mk_yes_fee,
                no_fee_bps: mk_no_fee,
            })
        } else {
            warn!("⚠️ No maker venue selected (window/daily unavailable). Strategies requiring maker venue will be inactive.");
            None
        };

        // Finalise per-market PatrolContext fields.
        patrol_ctx.maker_market_config = maker_market_config;
        patrol_ctx.market_started_at = market_started_at_for(
            last_hourly_cid.as_deref(),
            &hourly_condition_id,
            patrol_ctx.market_started_at,
            Utc::now(),
        );
        last_hourly_cid = Some(hourly_condition_id.clone());

        // Now that the maker venue is resolved, update the CAG registry so the
        // Control Tower shows both the hourly AND the window/daily market name.
        if let Some(ref mk) = patrol_ctx.maker_market_config {
            patrol_ctx.cag.update_maker_market(&_squadron_id, mk.market_name.clone());
        }

        // Delegate the inner tick loop to Squadron::patrol().
        // Returns when market_rx.changed() fires (rotation) or when this
        // squadron is stood down.
        //
        // A CHILD of the loop's registered token, not a fresh one. This used to
        // mint `CancellationToken::new()` here and move it straight into
        // `patrol()`, so nothing anywhere could ever fire it: `patrol()` selected
        // on a token no other code held. The registered token — the one
        // `Cag::stand_down` fires, attached at `register_with_cancel` above — was
        // only examined at the top of `'market_loop`, which is not reached until
        // `patrol()` has already returned at the next hourly rotation.
        //
        // So Stand Down did nothing for up to ~55 minutes on this venue while the
        // Control Tower showed STOOD_DOWN and its confirm dialog promised resting
        // orders were cancelled. The squadron kept entering, quoting and resting
        // GTC bids with real money. Kalshi and Polymarket US were never affected;
        // their tick loops select on the registered token directly.
        //
        // A child rather than a clone so that a future edit inside `patrol()`
        // cancelling its own token cannot tear down the whole market loop.
        let patrol_cancel = this_squadron_cancel.child_token();
        squadron.patrol(patrol_cancel, &mut patrol_ctx).await;
        // Whether that return was a stand-down is judged at the top of the loop.
    }
    // [B172] Every exit from the loop writes the hour being recorded, partial
    // as it is, rather than dropping it; a rotation keeps it in the context.
    if let Some(r) = patrol_ctx.hourly_recorder.take() {
        crate::squadron::write_recorded_hour(r);
    }
}

/// Whether the squadron's stand-down also ends the asset loop.
///
/// Stood down by the operator: yes, a squadron is the asset's market on this
/// venue. Stood down by a migration retirement: no, the loop must stay up so
/// the process does, or the backup task dies with it (B59). Not stood down at
/// all (the patrol returned for a market rotation): no.
fn stand_down_ends_the_loop(squadron_cancelled: bool, retired: bool) -> bool {
    squadron_cancelled && !retired
}

#[cfg(test)]
mod stand_down_tests {
    use super::stand_down_ends_the_loop;

    /// The operator's Stand Down keeps its meaning: the asset loop ends.
    #[test]
    fn an_operator_stand_down_ends_the_asset_loop() {
        assert!(stand_down_ends_the_loop(true, false));
    }

    /// The B59 case: retirement stands the squadron down but the loop must
    /// survive, or the process exits under the backup.
    #[test]
    fn a_retirement_keeps_the_asset_loop_alive() {
        assert!(!stand_down_ends_the_loop(true, true));
    }

    /// A patrol that returned for a rotation is not a stand-down.
    #[test]
    fn a_rotation_is_not_a_stand_down() {
        assert!(!stand_down_ends_the_loop(false, false));
        assert!(!stand_down_ends_the_loop(false, true));
    }
}

/// When the patrol's market clock starts for this pass through `'market_loop`.
///
/// Momentum, TrendReversal and Convergence measure their market warmup from
/// `PatrolContext::market_started_at`. The loop re-runs for every change on the
/// market channel, and a maker-venue change (or a retried fee lookup) re-runs
/// it for the SAME hourly market; resetting the clock then put every warmup
/// gate back to zero on a market that had been flying for half an hour.
/// Production, 2026-10-13: nine restarts in the first 2.5 hours after a
/// migration against three real rotations (B60). The clock restarts only when
/// the hourly identity changes.
fn market_started_at_for(
    prev_cid: Option<&str>,
    cid: &str,
    prev_started: chrono::DateTime<Utc>,
    now: chrono::DateTime<Utc>,
) -> chrono::DateTime<Utc> {
    if prev_cid == Some(cid) { prev_started } else { now }
}

#[cfg(test)]
mod market_clock_tests {
    use super::market_started_at_for;
    use chrono::{Duration, TimeZone, Utc};

    fn t0() -> chrono::DateTime<Utc> { Utc.with_ymd_and_hms(2026, 10, 13, 21, 50, 0).unwrap() }

    /// The first pass has no previous market: the clock starts now.
    #[test]
    fn the_first_market_starts_its_clock_now() {
        let now = t0() + Duration::minutes(5);
        assert_eq!(market_started_at_for(None, "0xabc", t0(), now), now);
    }

    /// A rotation to a new hourly restarts the clock.
    #[test]
    fn a_new_hourly_restarts_the_clock() {
        let now = t0() + Duration::minutes(5);
        assert_eq!(market_started_at_for(Some("0xabc"), "0xdef", t0(), now), now);
    }

    /// The B60 case: the loop re-ran for a maker-venue change on the same
    /// hourly. The clock keeps its original start, so no warmup gate re-arms.
    #[test]
    fn the_same_hourly_keeps_its_clock_across_a_restart() {
        let now = t0() + Duration::minutes(25);
        assert_eq!(market_started_at_for(Some("0xabc"), "0xabc", t0(), now), t0());
    }
}
