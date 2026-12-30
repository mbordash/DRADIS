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

/// Admiral Adama — Squadron spawning infrastructure for user-deployed markets.
///
/// Uses the SAME `Squadron::patrol()` infrastructure as the original crypto
/// pipeline. The only difference is how squadrons are instantiated:
///   - Original: `CRYPTO_FILTER` env var at startup
///   - Adama: User deploys via Control Tower UI
///
/// Event markets (sports/politics) don't rotate hourly, so Adama creates a
/// dummy `market_rx` that never fires.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::{Arc, atomic::AtomicU64, RwLock};

use alloy::primitives::Address;
use alloy::providers::Provider;
use alloy::signers::local::LocalSigner;
use chrono::Utc;
use rust_decimal::Decimal;
use tokio::sync::{watch, Mutex};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use polymarket_client_sdk_v2::clob::Client as ClobClient;
use polymarket_client_sdk_v2::auth::state::Authenticated;
use polymarket_client_sdk_v2::auth::Normal;

use crate::cag::{Cag, SessionState};
use crate::helpers::dynamic_config::DynamicConfig;
// Shared with Kalshi and Polymarket US — a deploy budget must mean the same
// thing on every venue, and it did not while this lived here.
use crate::venues::deployment::apply_viper_budgets;
use crate::squadron::{Squadron, SquadronConfig, SquadronRaptors, CryptoAsset, PatrolContext};
use crate::state::MarketConfig;
use crate::tasks::market_monitor::MarketState;
use crate::venues::core::MarketId;
use crate::venues::intl::u256_from_market_id;

/// Trading infrastructure needed by Admiral Adama to spawn real squadrons.
///
/// Generic over `P` (wallet provider) to match `PatrolContext<P>`.
pub struct AdamaInfrastructure<P> {
    // ── Trading infrastructure ───────────────────────────────────────────────
    pub trading_client: Arc<ClobClient<Authenticated<Normal>>>,
    pub signer: LocalSigner<alloy::signers::k256::ecdsa::SigningKey>,
    pub nonce_manager: Arc<AtomicU64>,
    pub safe_address: Address,
    pub eoa_address: Address,
    pub shared_http: Arc<reqwest::Client>,
    pub wallet_provider: P,

    // ── CAG and session ──────────────────────────────────────────────────────
    /// The shard every deployed squadron files its rows under.
    ///
    /// The intl CLOB shards by underlying, so this is the primary asset ("btc").
    /// A deployed politics or sports squadron has no shard of its own and must
    /// be aliased onto this one — see `spawn_squadron`.
    pub primary_asset: String,
    pub cag: Cag,
    pub default_session: SessionState,
    pub markets_tx: Arc<watch::Sender<HashMap<String, String>>>,

    // ── Raptor handles ───────────────────────────────────────────────────────

    // ── Notification credentials ─────────────────────────────────────────────
    pub tg_token: String,
    pub tg_chat_id: String,
    pub tw_api_key: String,
    pub tw_api_secret: String,
    pub tw_access_token: String,
    pub tw_access_token_secret: String,

    // ── Watchdog handles ─────────────────────────────────────────────────────
    pub process_heartbeat_secs: Arc<AtomicU64>,
}

impl<P> AdamaInfrastructure<P>
where
    P: Provider + Clone + Send + Sync + 'static,
{
    /// Spawn a real trading squadron using the SAME patrol infrastructure as crypto.
    ///
    /// Creates a Squadron, builds PatrolContext, and calls squadron.patrol().
    /// Event markets don't rotate, so we use a dummy market_rx that never fires.
    pub async fn spawn_squadron(
        &self,
        // Retained for log context only — the squadron derives its own id, and
        // this parameter no longer decides it.
        requested_squadron_id: String,
        market_id: &str,
        market_type: &str,
        market_question: &str,
        // Operator-chosen name; "" when they did not supply one.
        squadron_name: &str,
        yes_token: &str,
        no_token: &str,
        _raptors: &[String],
        _vipers: &[String],
        viper_budgets: &HashMap<String, f64>,
        // Gamma's end date for this market, or None when it has none.
        market_close_time: Option<chrono::DateTime<chrono::Utc>>,
        // The most a taker exit can cost per share on this market, in bps of
        // $1 — see `event_market_fee_bps`. Resolved by the caller, which has
        // the Gamma record and can say where the figure came from.
        taker_fee_bps: u32,
        // The token the patrol task selects on. Supplied by the caller rather
        // than minted here: a token created inside this function and dropped at
        // its end is one nothing can ever fire, which is exactly how deployed
        // intl squadrons became unkillable.
        cancel: CancellationToken,
    ) -> Result<(String, tokio::task::JoinHandle<()>), String> {
        info!(
            requested_squadron_id = %requested_squadron_id,
            market_id = %market_id,
            market_type = %market_type,
            "🚀 Admiral Adama: spawning squadron (using real patrol infrastructure)"
        );

        // Build MarketId wrappers
        let yes_market_id = MarketId::new(yes_token);
        let no_market_id = MarketId::new(no_token);

        // Build MarketConfig
        let market_config = MarketConfig {
            yes_token: yes_market_id.clone(),
            no_token: no_market_id.clone(),
            market_name: market_question.to_string(),
            // Safe to populate now: the squadron's identity no longer depends on
            // this field (the cadence component is a constant), so a close time
            // cannot make the same squadron register under two ids.
            market_close_time,
            strike_price: None,
            window_secs: None,
            is_neg_risk: false,
            condition_id: market_id.to_string(),
            // These used to be literal zeros, which told every fee-aware gate
            // that taker exits on this market were free: the Arbitrage
            // early-exit gate would FAK both legs the moment the bids summed
            // to $1.00, paying a taker fee on each leg to collect what
            // settlement pays for nothing. The venue charges 0.05 on sports
            // and 0.04 on politics takers; the caller reads that from the
            // market's own fee schedule.
            yes_fee_bps: taker_fee_bps,
            no_fee_bps: taker_fee_bps,
        };

        // Create Squadron
        //
        // Lowercase, matching every other venue: `CryptoAsset::slug()` lowercases
        // for the id, but the asset is also reported as the squadron's `asset`
        // field and compared case-sensitively in places, so `POLITICS` here read
        // differently from the `politics` Kalshi and Polymarket US produce.
        let asset = CryptoAsset::Custom(market_type.to_lowercase());

        // Route this squadron's rows to the venue shard.
        //
        // `pool_for()` returns None on a miss rather than falling back, so
        // without this every write from a deployed squadron was dropped: over a
        // three-hour soak the intl database held 1,599 trades, all Bitcoin, and
        // not one row from the politics or sports squadrons that had been
        // patrolling the whole time. Worse than the missing rows, orphan
        // detection bailed out with "No database pool available" on every sweep,
        // so the safety net that flattens a one-sided arbitrage leg was not
        // running for them. Kalshi and Polymarket US already alias this way.
        crate::helpers::db::alias_pool(&market_type.to_lowercase(), &self.primary_asset);
        let squadron_config = SquadronConfig::full_wing(
            if squadron_name.is_empty() {
                format!("{} Squadron — {}", market_type.to_uppercase(), &market_question[..market_question.len().min(40)])
            } else {
                squadron_name.to_string()
            }
        );
        let squadron_raptors = self.build_raptors_for_type(market_type);

        // Identity derived the same way as every other venue —
        // `{asset}-{cadence}-{slug}` — rather than assigned from the deployment
        // row. It used to be overwritten with `{deployment_id}-sq`, e.g.
        // `deploy-politics-1787588190-sq`, which threw away the operator's name
        // and produced an identity nothing else in the system could predict.
        // Squadron id is the persistence key for operator config and part of
        // every PositionKey, so an opaque id meant a named intl deploy could not
        // be told apart from an unnamed one and its config lived under a key no
        // other venue's conventions would find.
        let name = if squadron_name.is_empty() { None } else { Some(squadron_name) };
        let mut squadron = Squadron::new_named(
            asset, squadron_config, market_config, squadron_raptors, None, name,
        );
        // One market, no hourly/daily split, no rotation behind it. Lets the
        // patrol loop hand Arbitrage this market as its own maker venue, and
        // retire the squadron when the market closes so the class frees up for
        // the next auto-deploy. See `Squadron::single_market`.
        squadron.single_market = true;
        // The derived id stands. It used to be overwritten with the caller's
        // `{deployment_id}-sq`, which is what made an intl squadron's identity
        // unpredictable; the caller now records what the squadron actually
        // registered under instead of assuming it.
        let squadron_id = squadron.id.clone();
        squadron.start_patrol();

        // Subscribe to orderbook WS feeds
        let yes_u256 = u256_from_market_id(&yes_market_id).map_err(|e| e.to_string())?;
        let no_u256 = u256_from_market_id(&no_market_id).map_err(|e| e.to_string())?;
        let feeds = squadron.subscribe_markets(yes_u256, no_u256, None);

        // Classify and link
        squadron.classify_and_link().await;

        // Load squadron-scoped dynamic config, then apply any per-viper capital
        // budgets chosen at deploy time (persisted so restarts keep them).
        let squadron_cfg = DynamicConfig::load_or_init_for_squadron(&squadron.id).await;
        let mut cfg = (*squadron_cfg).clone();
        if apply_viper_budgets(&mut cfg, viper_budgets) {
            cfg.save_for_squadron(&squadron.id).await;
        }
        let dynamic_config = Arc::new(RwLock::new(cfg));
        crate::helpers::dynamic_config::register_squadron_config_handle(
            &squadron.id,
            Arc::clone(&dynamic_config),
        );

        // Create dummy market_rx — event markets don't rotate
        // MarketState is a tuple: (yes_token, no_token, name, close_time, strike, desc, maker, condition_id)
        let dummy_market_state: MarketState = (
            yes_market_id.clone(),
            no_market_id.clone(),
            market_question.to_string(),
            // The vipers read the close time from THIS channel, not from the
            // MarketConfig above — patrol_impl rebuilds its context MarketConfig
            // from the market channel each tick. Setting only one of the two
            // would leave the gates exactly where they were.
            market_close_time,
            None, // no strike
            String::new(),
            None, // no maker
            market_id.to_string(),
        );
        // The sender MUST outlive the patrol task, even though nothing ever
        // sends on it. Event markets do not rotate, so this channel exists only
        // to satisfy PatrolContext — but the patrol loop selects on
        // `market_rx.changed()`, and a watch channel whose sender has been
        // dropped resolves `changed()` immediately and forever. Binding this to
        // `_market_tx` dropped it at the end of this function, so that arm was
        // permanently ready and starved the strategy-evaluation arm beside it:
        // politics and sports squadrons never evaluated a single strategy, never
        // pulsed the inner-loop heartbeat, and were killed by the stall watchdog
        // exactly 240s after deploy — then redeployed, and killed again.
        let (market_tx_keepalive, market_rx) = watch::channel(dummy_market_state);

        // Build PatrolContext — same as run_market_loop does
        let mut patrol_ctx = PatrolContext {
            session: self.default_session.clone(),
            trading_client: Arc::clone(&self.trading_client),
            nonce_manager: Arc::clone(&self.nonce_manager),
            signer: self.signer.clone(),
            safe_address: self.safe_address,
            eoa_address: self.eoa_address,
            shared_http: Arc::clone(&self.shared_http),
            wallet_provider: self.wallet_provider.clone(),
            market_rx,
            dynamic_config,
            markets_tx: Arc::clone(&self.markets_tx),
            crypto_filter: market_type.to_uppercase(),
            tg_token: self.tg_token.clone(),
            tg_chat_id: self.tg_chat_id.clone(),
            tw_api_key: self.tw_api_key.clone(),
            tw_api_secret: self.tw_api_secret.clone(),
            tw_access_token: self.tw_access_token.clone(),
            tw_access_token_secret: self.tw_access_token_secret.clone(),
            process_heartbeat_secs: Arc::clone(&self.process_heartbeat_secs),
            last_heartbeat_at: Arc::new(Mutex::new(Instant::now())),
            feeds,
            maker_market_config: None,
            market_started_at: Utc::now(),
            cag: self.cag.clone(),
            last_trade_time: HashMap::new(),
            last_stop_loss_time: HashMap::new(),
            last_expiry_exit_time: HashMap::new(),
            last_exit_attempt_time: HashMap::new(),
            consecutive_stop_losses: HashMap::new(),
            hourly_recorder: None,
        };

        let cancel_clone = cancel.clone();

        // Spawn the REAL patrol task
        let handle = tokio::spawn(async move {
            // Moved in purely to hold the market channel open for as long as the
            // patrol runs; see the comment where it is created.
            let _market_tx_keepalive = market_tx_keepalive;
            info!(squadron_id = %squadron.id, "🛫 Admiral Adama squadron patrol started (REAL infrastructure)");
            squadron.patrol(cancel_clone, &mut patrol_ctx).await;
            // [B172] The hour being recorded is written, partial as it is.
            if let Some(r) = patrol_ctx.hourly_recorder.take() {
                crate::squadron::write_recorded_hour(r);
            }
            info!(squadron_id = %squadron.id, "🛬 Admiral Adama squadron patrol ended");
        });

        // The derived id goes back to the caller so the deployment row records
        // what the squadron actually registered under, rather than the id the
        // caller guessed before construction.
        Ok((squadron_id, handle))
    }

    fn build_raptors_for_type(&self, market_type: &str) -> SquadronRaptors {
        match market_type {
            // Sports squadrons carry no signal channel of their own. The sports
            // signal is a board keyed by outcome token, published once by the
            // ledger and read through `StrategyContext.sports`, so a squadron
            // does not need a receiver and cannot be handed the wrong game.
            "sports" => SquadronRaptors::empty(),
            "crypto" => {
                warn!("Crypto markets should use run_market_loop, not Adama");
                SquadronRaptors::empty()
            }
            _ => SquadronRaptors::empty(),
        }
    }
}

/// Apply deploy-time per-viper capital budgets to a squadron's `DynamicConfig`.
///
/// Maps each viper kind id (taxonomy `viper_kind.id`) to its `*_max_exposure_usdc`
/// field. Returns `true` if any budget was applied (caller persists the config).
/// Unknown kinds and non-finite/negative amounts are ignored with a warning.

/// Market info needed for squadron spawning.
pub struct MarketInfo {
    pub question: String,
    /// Gamma's resolution criteria, verbatim.
    ///
    /// The question alone is not enough to form a conviction on. "Bitcoin Up or
    /// Down on October 3?" names no reference price, because an Up/Down market
    /// compares two timestamps rather than quoting a strike — so
    /// `extract_strike_price` finds nothing in the name and the operator is told
    /// only that it is about Bitcoin. The description says what is actually being
    /// asked: which candle, on which exchange, at which two times. Carried so the
    /// Helm form can show it before the operator commits.
    pub description: String,
    pub yes_token: String,
    pub no_token: String,
    /// What Gamma calls the two sides, in the order of the tokens, when that
    /// is not simply Yes and No: two teams, Up and Down, Over and Under.
    pub outcomes: Option<(String, String)>,
    /// When the market resolves, from Gamma's `endDate`.
    ///
    /// Event markets DO have an end date — a tennis match finishes, an election
    /// is called — and Gamma returns it right beside the tokens. This struct
    /// used to drop it, so every deployed squadron flew with
    /// `market_close_time: None` and the vipers that need one gated themselves
    /// off permanently: over a single soak the Maker refused 276 times with
    /// `no market_close_time` and TimeDecay 45 times with `market has no close
    /// time`. The squadrons patrolled, quoted nothing, and looked healthy.
    pub close_time: Option<chrono::DateTime<chrono::Utc>>,
    /// Gamma's own word on whether the book is open: `false` once `closed`,
    /// else `acceptingOrders`, `None` when it sends neither. `endDate` is
    /// kick-off on a sports market and the book trades through the game, so
    /// this is what says "live", not the date.
    pub accepting_orders: Option<bool>,
    /// The taker-fee coefficient Gamma publishes for this market, or `None`
    /// when the record carries no schedule this code can read. See
    /// [`parse_gamma_fee_rate`] for what counts as readable.
    pub taker_fee_rate: Option<Decimal>,
}

/// The taker-fee coefficient Gamma publishes for a market, if it publishes one.
///
/// The market record carries `feeType` beside `feeSchedule { rate, exponent,
/// takerOnly, rebateRate }`: `sports_fees_v3` is 0.05, `politics_fees` 0.04,
/// `economics_fees` 0.05, `crypto_fees_v2` 0.07 (all checked live 2026-09-09),
/// and both fields are absent on markets the venue does not charge for, such as
/// geopolitics. The CLOB's own `/fee-rate` and `taker_base_fee` fields read 1000
/// on every token regardless of category, so this record is the only place the
/// category rate exists.
///
/// `None` for anything but a well-formed schedule: a missing schedule, a missing
/// or non-numeric rate, a negative rate, or an exponent other than 1. With any
/// other exponent the fee is no longer `rate × p × (1 − p)`, and a ceiling
/// computed as if it were could be wrong in either direction. This function only
/// reports what Gamma said; what an absent rate means is the caller's decision.
pub(crate) fn parse_gamma_fee_rate(market: &serde_json::Value) -> Option<Decimal> {
    let schedule = market.get("feeSchedule")?;
    if let Some(exponent) = schedule.get("exponent") {
        if exponent.as_f64()? != 1.0 {
            return None;
        }
    }
    let rate = match schedule.get("rate")? {
        // Through the decimal string, not `f64`: 0.05 as a float is not 0.05.
        serde_json::Value::Number(n) => Decimal::from_str(&n.to_string()).ok()?,
        serde_json::Value::String(s) => Decimal::from_str(s.trim()).ok()?,
        _ => return None,
    };
    (rate >= Decimal::ZERO).then_some(rate)
}

/// The fee figure an event-market squadron's `MarketConfig` is built with, and
/// whether it came from the market itself.
///
/// A published rate is used as it stands, including a published zero. Anything
/// else falls back to the venue-wide taker rate — the same `intl_taker_fee_rate`
/// knob every other fee-aware gate on the squadron (Maker's floor, Momentum's
/// and Convergence's fee-dominance check) already reads — so the two fee channels
/// on a squadron agree rather than a third number appearing. That fallback
/// overstates the fee on a market the venue does not charge for, which only
/// makes the Arbitrage early exit less eager and settlement the preferred
/// close; it never understates it. Defaulting to zero was the defect this
/// replaces, and a zero that Gamma did not actually publish must not come back
/// through a renamed field or a dropped one.
///
/// Returns the per-share ceiling in basis points (see
/// [`crate::venues::taker_fee_ceiling_bps`]) and `true` when the market's own
/// schedule supplied it.
pub(crate) fn event_market_fee_bps(published: Option<Decimal>, venue_wide_rate: Decimal) -> (u32, bool) {
    // Polymarket US no longer shares this: its published figure is a Tier 1
    // upper bound, capped at the account's rate (`us_market_fee`).
    crate::venues::published_or_venue_fee_bps(published, venue_wide_rate)
}

/// The question text if Gamma knows this market as CLOSED, else `None`.
///
/// Gamma's default listing omits closed markets, so a market that finished
/// between discovery and deployment simply returns nothing — indistinguishable
/// from an id that never existed. Asking again with `closed=true` separates the
/// two, which is the difference between "this tennis match ended" and "this id
/// is wrong". Only called on the failure path, so it costs nothing normally.
async fn closed_market_question(http: &reqwest::Client, condition_id: &str) -> Option<String> {
    let url = crate::helpers::time::gamma_uncached(
        format!("https://gamma-api.polymarket.com/markets?condition_ids={condition_id}&closed=true"), Utc::now());
    let resp = http.get(&url).send().await.ok()?;
    let markets: Vec<serde_json::Value> = resp.json().await.ok()?;
    let m = markets.first()?;
    if m.get("closed").and_then(|c| c.as_bool()) != Some(true) {
        return None;
    }
    m.get("question").and_then(|q| q.as_str()).map(String::from)
}

/// The venue's own answer to "can this market be traded right now?".
///
/// Read from the CLOB, not Gamma. Gamma is a catalog: its `endDate` on a
/// sports market is a nominal date about a week after the game (a 2026-09-08
/// tennis match carried 2026-09-15), its record of a closure lags the venue by
/// about a minute, and a market that has been archived drops out of its
/// `condition_ids` lookup entirely. The CLOB is the thing that accepts or
/// refuses orders, so its `accepting_orders` is the fact that matters, and it
/// still answers for an archived market.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenueMarketStatus {
    pub accepting_orders: bool,
    pub active: bool,
    pub closed: bool,
    pub archived: bool,
}

impl VenueMarketStatus {
    /// A word for the log line saying why the venue is not taking orders.
    pub fn describe(&self) -> &'static str {
        if self.accepting_orders { "open" }
        else if self.closed { "resolved" }
        else if self.archived { "archived" }
        else if !self.active { "inactive" }
        else { "orders paused" }
    }
}

/// Parse the CLOB's `/markets/{condition_id}` body.
///
/// `accepting_orders` is required — without it the answer is unknown, and an
/// unknown must never read as "closed", because "closed" is what stands a
/// squadron down. The other flags only color the log line.
pub(crate) fn parse_clob_market_status(m: &serde_json::Value) -> Option<VenueMarketStatus> {
    let flag = |k: &str| m.get(k).and_then(|v| v.as_bool());
    Some(VenueMarketStatus {
        accepting_orders: flag("accepting_orders")?,
        active: flag("active").unwrap_or(true),
        closed: flag("closed").unwrap_or(false),
        archived: flag("archived").unwrap_or(false),
    })
}

/// Ask the CLOB whether it still accepts orders on `condition_id`.
///
/// `None` means the question could not be answered — transport failure,
/// timeout, an unexpected body — and callers treat that as "no change", never
/// as a closure. Bounded at five seconds because the patrol tick awaits it.
pub async fn clob_market_status(http: &reqwest::Client, condition_id: &str) -> Option<VenueMarketStatus> {
    let url = format!("{}/markets/{condition_id}", crate::config::CLOB_API_BASE);
    let resp = match tokio::time::timeout(std::time::Duration::from_secs(5), http.get(&url).send()).await {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => { warn!(%url, "CLOB market status request failed: {e}"); return None; }
        Err(_) => { warn!(%url, "CLOB market status request timed out"); return None; }
    };
    let status = resp.status();
    if !status.is_success() {
        warn!(%url, %status, "CLOB market status request refused");
        return None;
    }
    let body: serde_json::Value = match resp.json().await {
        Ok(v) => v,
        Err(e) => { warn!(%url, "CLOB market status body unreadable: {e}"); return None; }
    };
    let parsed = parse_clob_market_status(&body);
    if parsed.is_none() {
        warn!(%url, "CLOB market status carried no accepting_orders flag");
    }
    parsed
}

/// [E148] The condition a token belongs to. `Ok(None)`: no open market has it.
pub async fn condition_of_token(http: &reqwest::Client, token: &str) -> anyhow::Result<Option<String>> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) { return Ok(None); }
    let url = crate::helpers::time::gamma_uncached(format!("https://gamma-api.polymarket.com/markets?clob_token_ids={token}"), Utc::now());
    let markets: serde_json::Value = http.get(&url).timeout(std::time::Duration::from_secs(5)).send().await?.error_for_status()?.json().await?;
    Ok(condition_naming(&markets, token))
}

/// The condition id of the listed market that names `token` as one of its own:
/// Gamma answers a filter it does not know with an unfiltered page.
fn condition_naming(markets: &serde_json::Value, token: &str) -> Option<String> {
    markets.as_array()?.iter().find_map(|m| {
        let ids: Vec<String> = match m.get("clobTokenIds")? {
            serde_json::Value::String(s) => serde_json::from_str(s).ok()?,
            v => serde_json::from_value(v.clone()).ok()?,
        };
        ids.iter().any(|t| t == token).then(|| m.get("conditionId")?.as_str().map(str::to_string)).flatten()
    })
}

#[cfg(test)]
mod condition_tests {
    #[test]
    fn a_token_is_matched_to_the_market_that_names_it() {
        let page = serde_json::json!([
            {"conditionId": "0xa", "clobTokenIds": "[\"1\", \"2\"]"},
            {"conditionId": "0xb", "clobTokenIds": ["3", "4"]},
        ]);
        let of = |t| super::condition_naming(&page, t);
        assert_eq!((of("2").as_deref(), of("3").as_deref(), of("5")), (Some("0xa"), Some("0xb"), None));
    }
}


/// Gamma's names for a market's two sides; `None` when they are Yes and No, or
/// not two names.
fn outcome_names(market: &serde_json::Value) -> Option<(String, String)> {
    let names: Vec<String> = match market.get("outcomes")? {
        serde_json::Value::String(s) => serde_json::from_str(s).ok()?,
        v => serde_json::from_value(v.clone()).ok()?,
    };
    let [a, b] = names.as_slice() else { return None };
    (!(a.eq_ignore_ascii_case("yes") && b.eq_ignore_ascii_case("no"))).then(|| (a.clone(), b.clone()))
}

/// Fetch full market details from Gamma API by condition id.
///
/// The filter parameter is `condition_ids`, plural. Gamma does not reject an
/// unknown query parameter — it ignores it and returns the unfiltered first
/// page — so the singular `condition_id` this used to send matched nothing and
/// silently handed back whichever market happened to top the list. That market
/// carries a perfectly valid `clobTokenIds`, so the deploy did not fail: it
/// resolved to a market nobody chose and traded it. The identity check below is
/// the real defense, since it holds whatever Gamma does with the parameter.
pub async fn fetch_market_info(http: &reqwest::Client, condition_id: &str) -> Option<MarketInfo> {
    // Gamma leaves a closed market out of a `condition_ids` lookup unless
    // `closed=true` is asked for as well, so a market that resolved an hour ago
    // answered "no such market" here. The open lookup comes first because it is
    // the one every deploy and Helm validation makes; the closed one is the
    // second try, for the Markets page showing a resolved market's outcome.
    let mut markets: Vec<serde_json::Value> = Vec::new();
    for closed in [false, true] {
        let url = crate::helpers::time::gamma_uncached(format!(
            "https://gamma-api.polymarket.com/markets?condition_ids={}{}",
            condition_id, if closed { "&closed=true" } else { "" }
        ), Utc::now());

        // Each failure says which one it was. This used to be a chain of `.ok()?`,
        // so every cause — transport error, unexpected shape, empty result —
        // collapsed into the same bare None and the caller could only report
        // "could not load market details", which is true of all of them and
        // actionable for none.
        let resp = match http.get(&url).send().await {
            Ok(r) => r,
            Err(e) => { warn!(%url, "Gamma request failed: {e}"); return None; }
        };
        let status = resp.status();
        let body = match resp.text().await {
            Ok(b) => b,
            Err(e) => { warn!(%status, "Gamma response unreadable: {e}"); return None; }
        };
        markets = match serde_json::from_str(&body) {
            Ok(m) => m,
            Err(e) => {
                warn!(%status, body = %body.chars().take(200).collect::<String>(),
                      "Gamma response was not a market list: {e}");
                return None;
            }
        };
        if !markets.is_empty() {
            break;
        }
    }

    let Some(market) = markets.first() else {
        warn!(%condition_id, "Gamma knows no market with this condition id, open or closed");
        return None;
    };

    // Refuse anything that is not the market that was asked for. Deploying the
    // wrong market is worse than not deploying at all: the squadron trades real
    // size on a question the operator never selected.
    let returned = market.get("conditionId").and_then(|c| c.as_str()).unwrap_or_default();
    if !returned.eq_ignore_ascii_case(condition_id) {
        warn!(
            requested = %condition_id,
            returned = %returned,
            "Gamma returned a different market than requested — refusing to deploy it"
        );
        return None;
    }
    
    let description = market
        .get("description")
        .and_then(|d| d.as_str())
        .unwrap_or_default()
        .to_string();
    let Some(question) = market.get("question").and_then(|q| q.as_str()).map(String::from) else {
        warn!(%condition_id, "Gamma market has no question field");
        return None;
    };

    // Token ids come back as a JSON-encoded STRING — `"[\"123\", \"456\"]"` —
    // not as a JSON array, the same way `outcomes` does. `as_array()` therefore
    // returned None on every market Gamma has ever served, and the `?` swallowed
    // it: intl deployments failed here, silently, from the first one. The array
    // form is still accepted in case Gamma ever normalizes the field.
    let tokens: Vec<String> = match market.get("clobTokenIds") {
        Some(serde_json::Value::Array(a)) =>
            a.iter().filter_map(|t| t.as_str().map(String::from)).collect(),
        Some(serde_json::Value::String(s)) =>
            serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        _ => Vec::new(),
    };

    let (Some(yes_token), Some(no_token)) = (tokens.first().cloned(), tokens.get(1).cloned()) else {
        warn!(
            %condition_id, count = tokens.len(),
            "Gamma market does not expose a YES/NO token pair — cannot trade it"
        );
        return None;
    };

    // Absent or unparseable is not fatal: the squadron still trades, and the
    // close-time-dependent vipers gate off exactly as they did before.
    let close_time = market.get("endDate")
        .and_then(|d| d.as_str())
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|d| d.with_timezone(&chrono::Utc));
    if close_time.is_none() {
        warn!(%condition_id, "Gamma market has no usable endDate — close-time vipers will stay gated");
    }

    let taker_fee_rate = parse_gamma_fee_rate(market);

    let accepting_orders = match (
        market.get("closed").and_then(|v| v.as_bool()),
        market.get("acceptingOrders").and_then(|v| v.as_bool()),
    ) {
        (Some(true), _) => Some(false),
        (_, Some(accepting)) => Some(accepting),
        // `closed: false` alone is not "the book is open": a market awaiting
        // resolution or never activated is also not closed. The clock decides.
        (Some(false), None) | (None, None) => None,
    };

    let outcomes = outcome_names(market);

    Some(MarketInfo { question, description, yes_token, no_token, outcomes, close_time, accepting_orders, taker_fee_rate })
}

/// Run the Admiral Adama deployment processor.
///
/// Polls the deployment_queue table and spawns real squadrons.
/// MUST run in main.rs where we have access to the wallet_provider.
/// Polymarket International's adapter onto the shared deployment queue.
///
/// Intl used to drain the queue with `run_adama_processor`, a second consumer
/// written before `venues::deployment` existed. Keeping two consumers meant
/// every fix landed twice or not at all, and intl quietly missed three that
/// Kalshi and Polymarket US had: it never requeued deployments interrupted by a
/// restart, so an operator lost every deployed squadron each time the Control
/// Tower restarted the engine for a config change; it never seeded the
/// auto-deploy classes, so politics and sports came up empty on intl while the
/// other venues populated them; and it had no cancellation path at all.
pub struct IntlDeploymentRunner<P> {
    pub infra: Arc<AdamaInfrastructure<P>>,
}

#[async_trait::async_trait]
impl<P> crate::venues::deployment::DeploymentRunner for IntlDeploymentRunner<P>
where
    P: Provider + Clone + Send + Sync + 'static,
{
    fn venue_label(&self) -> &'static str { "Polymarket International" }

    async fn run_pinned(
        &self,
        dep: &crate::helpers::db::PendingDeployment,
        cancel: CancellationToken,
    ) -> anyhow::Result<()> {
        let info = match fetch_market_info(&self.infra.shared_http, &dep.market_id).await {
            Some(i) => i,
            None => {
                // Name the cause the operator can act on. A closed market is a
                // race, not a fault, and the shared processor retires a seeded
                // one on this marker instead of leaving a FAILED row behind.
                return Err(match closed_market_question(&self.infra.shared_http, &dep.market_id).await {
                    Some(q) => anyhow::anyhow!(
                        "{} — \"{q}\"",
                        crate::venues::deployment::ERR_MARKET_CLOSED,
                    ),
                    None => anyhow::anyhow!("could not load market details for {}", dep.market_id),
                });
            }
        };

        // Gamma's record of a closure lags the venue by about a minute, and a
        // seeded deploy can land inside it: on the demo box a US Open match
        // closed at 23:37:15Z, was selected and deployed at 23:37:55Z off a
        // listing that still showed it open, and Gamma only caught up at
        // 23:38:15Z. The CLOB knew at 23:37:15Z. Asking it here turns that
        // into the retire-and-repick path instead of a squadron on a market
        // that was over before it started. A failed probe does not block the
        // deploy; the patrol loop asks again every minute.
        if let Some(status) = clob_market_status(&self.infra.shared_http, &dep.market_id).await {
            if !status.accepting_orders {
                return Err(anyhow::anyhow!(
                    "{} — \"{}\" ({})",
                    crate::venues::deployment::ERR_MARKET_CLOSED,
                    info.question,
                    status.describe(),
                ));
            }
        }

        // The fee this market actually charges, read from its own schedule.
        // Said out loud either way: a squadron flying on the venue-wide rate
        // because Gamma published nothing is a fact the operator should be
        // able to find in the log, not infer from a gate's behavior.
        let venue_wide_rate = crate::venues::taker_fee_rate();
        let (taker_fee_bps, from_market) = event_market_fee_bps(info.taker_fee_rate, venue_wide_rate);
        match info.taker_fee_rate {
            Some(rate) if from_market => info!(
                market = %dep.market_id, %rate, ceiling_bps = taker_fee_bps,
                "💸 Gamma fee schedule read for \"{}\"", info.question,
            ),
            _ => warn!(
                market = %dep.market_id, assumed_rate = %venue_wide_rate, ceiling_bps = taker_fee_bps,
                "💸 Gamma publishes no readable fee schedule for \"{}\" — assuming the venue-wide \
                 taker rate so no gate treats taker exits as free", info.question,
            ),
        }

        let (squadron_id, handle) = self.infra.spawn_squadron(
            dep.id.clone(),
            &dep.market_id,
            &dep.market_type,
            &info.question,
            &dep.name,
            &info.yes_token,
            &info.no_token,
            &dep.raptors,
            &dep.vipers,
            &dep.viper_budgets,
            info.close_time,
            taker_fee_bps,
            cancel.clone(),
        ).await.map_err(|e| anyhow::anyhow!("{e}"))?;

        // The deployment row learns which squadron it produced, now that the
        // id exists. `/api/deployments` answers the operator's "which one is
        // mine?" from this, and the Helm intent's market lookup is keyed by it.
        crate::helpers::db::set_deployment_squadron(&dep.id, &squadron_id).await;

        // Registered with the SAME token the patrol task selects on, so a
        // stand-down from the Control Tower actually reaches it.
        self.infra.cag.register_adama_squadron(
            &squadron_id,
            &dep.market_id,
            &dep.market_type,
            &info.question,
            &dep.raptors,
            &dep.vipers,
            cancel,
        );

        // A patrol that ends because its market closed is a success, and so is
        // one an operator stood down. Only a panic is worth showing as failed.
        match handle.await {
            Ok(()) => Ok(()),
            Err(e) if e.is_cancelled() => Ok(()),
            Err(e) => Err(anyhow::anyhow!("squadron {squadron_id} patrol panicked: {e}")),
        }
    }

    async fn select_market(
        &self,
        class: &str,
        max_days_to_close: u32,
        min_liquidity_usd: f64,
    ) -> Option<String> {
        // The same discovery the Control Tower's deploy browser uses, so a
        // seeded squadron lands on the market an operator would have picked.
        // The floor used to be a literal 0.0 here while the browser applied
        // one, so on a thin slate the seeder could choose a market the
        // operator would never have been shown.
        let horizon = max_days_to_close as i64 * 86_400;
        let found = crate::api::server::fetch_markets_by_type(
            &self.infra.shared_http, class, horizon, min_liquidity_usd,
        ).await;

        // Sports: deploy onto a game the board actually has a line for, and
        // that has not kicked off.
        //
        // Only while the ledger is producing lines. It ships off and needs an
        // Odds API key; an operator without either gets the volume choice, said
        // out loud, because that squadron's sports-aware gates will be dark. With
        // the ledger live, an empty board is a restart (the board is restored
        // from the DB on the ledger's first tick, within a minute) or a slate
        // with no game inside the first snapshot offset yet, and the next pass
        // tries again: a squadron seeded by volume would keep its unmatched
        // market for the life of the game. See `sports_market_on_board` for why
        // neither an unmatched game nor one already in play is a fallback.
        if class == "sports" {
            if sports_ledger_produces_lines() {
                let board = crate::raptors::sports_ledger::board();
                let now = chrono::Utc::now();
                let pick = sports_market_on_board(&found, &board, now);
                return match pick.best {
                    Some(m) => {
                        info!("📋 Auto-deploy: sports market [{}] \"{}\" has a board line and has not started ({} of {} listed games on the board, {} of those pre-game)",
                            m.condition_id, m.question, pick.on_board, found.len(), pick.pre_game);
                        Some(m.condition_id.clone())
                    }
                    None => {
                        info!("📋 Auto-deploy: no sports market to seed — {} listed, {} on the board ({} lines), {} of those not yet started; waiting rather than deploying a squadron with no line or a game already in play",
                            found.len(), pick.on_board, board.len(), pick.pre_game);
                        None
                    }
                };
            }
            info!("📋 Auto-deploy: sports ledger is off or has no Odds API key; selecting the sports market by volume — its sports-aware gates will have no line");
        }

        found.into_iter()
            .max_by(|a, b| a.liquidity.total_cmp(&b.liquidity))
            .map(|m| m.condition_id)
    }
}

/// Whether the sports ledger is in a state to put lines on the board: switched
/// on in the live global config, with an Odds API key in the environment. Off,
/// the ledger empties the board at once (`run_sports_ledger`), so an empty board
/// under a live ledger means "nothing matched yet", not "no ledger".
#[cfg(feature = "intl_clob")]
fn sports_ledger_produces_lines() -> bool {
    let enabled = crate::helpers::dynamic_config::global_config_tx()
        .map(|tx| tx.borrow().sports_ledger_enabled)
        .unwrap_or(crate::config::SPORTS_LEDGER_ENABLED);
    enabled && std::env::var(crate::config::SPORTS_ODDS_KEY_ENV).ok().is_some_and(|k| !k.is_empty())
}

/// What the board says about the listed sports markets.
#[cfg(feature = "intl_clob")]
struct SportsSelection<'a> {
    /// The highest-liquidity listed market that is on the board and has not
    /// kicked off; `None` when there is no such market.
    best: Option<&'a crate::api::server::AvailableMarket>,
    /// Listed markets with a line on either side.
    on_board: usize,
    /// Of those, the ones whose kick-off is still ahead.
    pre_game: usize,
}

/// The seeder's sports choice: the highest-liquidity listed market the board
/// holds a line for whose game has not started, with the counts for the log.
///
/// The seeder used to take the highest-liquidity moneyline on the slate, which
/// is not the same set as the games the ledger matched to a bookmaker
/// consensus. A squadron seeded onto an unmatched game runs with
/// `StrategyContext.sports` permanently `None`: every sports-aware gate is dark
/// while the Control Tower shows a healthy sports squadron, which is the shape
/// of bug that takes days to notice. Matching on either side's token because a
/// line can withdraw from one outcome and not the other.
///
/// Pre-game only, because the board keeps a line for six hours after kick-off
/// (`BOARD_RETAIN_SECS`) and the ledger snapshots in play for research, so a
/// matched game may be under way or finished. The trading design is pre-game:
/// the sports spike scopes in-play out of the first version (the free feed
/// stops polling once a game starts, and the viper's pull rules go idle on
/// `secs_to_start < 0`), so a squadron seeded in play is the "looks busy, does
/// nothing" trade again, and one seeded on a finished game holds the sports
/// slot until the venue stops accepting orders. When an in-play feed exists
/// this becomes a choice; today it is not one.
///
/// Returning `None` when nothing qualifies is deliberate. Idle is already the
/// seeder's answer to a thin slate ("a squadron on a market with no book looks
/// busier and does nothing"), and an unmatched or in-play game is that same
/// trade with the signal missing rather than the book. The next pass tries again.
#[cfg(feature = "intl_clob")]
fn sports_market_on_board<'a>(
    found: &'a [crate::api::server::AvailableMarket],
    board: &crate::raptors::sports_ledger::SportsBoard,
    now: chrono::DateTime<chrono::Utc>,
) -> SportsSelection<'a> {
    let line = |m: &crate::api::server::AvailableMarket| {
        board.get(&m.tokens.yes_id).or_else(|| board.get(&m.tokens.no_id))
    };
    let on_board = found.iter().filter(|m| line(m).is_some()).count();
    let pre_game = |m: &&crate::api::server::AvailableMarket| line(m).is_some_and(|l| l.commence > now);
    let best = found.iter().filter(pre_game)
        .max_by(|a, b| a.liquidity.total_cmp(&b.liquidity));
    SportsSelection { best, on_board, pre_game: found.iter().filter(pre_game).count() }
}

#[cfg(all(test, feature = "intl_clob"))]
mod sports_seeder_tests {
    use super::sports_market_on_board;
    use crate::api::server::{AvailableMarket, AvailableMarketTokens};
    use crate::raptors::sports_ledger::{SportsBoard, SportsLine};
    use chrono::Utc;

    fn market(cid: &str, yes: &str, no: &str, liquidity: f64) -> AvailableMarket {
        AvailableMarket {
            condition_id: cid.into(),
            question: format!("{cid}?"),
            criteria: String::new(),
            market_class: "sports".into(),
            end_date: None,
            liquidity,
            tokens: AvailableMarketTokens { yes_id: yes.into(), no_id: no.into() },
        }
    }

    fn line_at(commence: chrono::DateTime<Utc>) -> SportsLine {
        SportsLine {
            league: "nfl".into(), sport_key: "americanfootball_nfl".into(),
            odds_event_id: "e1".into(), commence, outcome_label: "Giants".into(),
            consensus: 0.6, num_books: 8, dispersion: Some(0.01),
            max_book_age_secs: Some(30), odds_at: Utc::now(), drift: None, drift_secs: None,
        }
    }

    /// A line for a game that kicks off in two hours.
    fn line() -> SportsLine { line_at(Utc::now() + chrono::Duration::hours(2)) }

    /// The board, not volume, decides — the busiest game on the slate loses to a
    /// thinner one the ledger actually matched. This is the seeder bug: volume
    /// alone seeded squadrons whose `ctx.sports` was permanently `None`.
    #[test]
    fn a_matched_game_beats_a_busier_unmatched_one() {
        let found = vec![
            market("busy-unmatched", "yes-a", "no-a", 900_000.0),
            market("quiet-matched",  "yes-b", "no-b",  10_000.0),
        ];
        let mut board = SportsBoard::new();
        board.insert("yes-b".into(), line());
        let pick = sports_market_on_board(&found, &board, Utc::now());
        assert_eq!(pick.best.map(|m| m.condition_id.as_str()), Some("quiet-matched"));
        assert_eq!((pick.on_board, pick.pre_game), (1, 1));
    }

    /// Among matched games, volume still decides.
    #[test]
    fn liquidity_breaks_the_tie_between_matched_games() {
        let found = vec![
            market("small", "yes-a", "no-a", 1_000.0),
            market("large", "yes-b", "no-b", 50_000.0),
        ];
        let mut board = SportsBoard::new();
        board.insert("yes-a".into(), line());
        board.insert("no-b".into(), line());
        let pick = sports_market_on_board(&found, &board, Utc::now());
        assert_eq!(pick.best.map(|m| m.condition_id.as_str()), Some("large"));
        assert_eq!(pick.on_board, 2, "a line on either side counts the market as matched");
    }

    /// A populated board that knows none of the listed games yields nothing, so
    /// the seeder waits instead of deploying a squadron with no line.
    #[test]
    fn nothing_matched_selects_nothing() {
        let found = vec![market("a", "yes-a", "no-a", 100.0), market("b", "yes-b", "no-b", 200.0)];
        let mut board = SportsBoard::new();
        board.insert("some-other-token".into(), line());
        let pick = sports_market_on_board(&found, &board, Utc::now());
        assert!(pick.best.is_none(), "an unmatched game is not a fallback");
        assert_eq!((pick.on_board, pick.pre_game), (0, 0));
    }

    /// A game already under way, or finished but still on the board (lines
    /// are kept six hours past kick-off), is neither chosen nor a fallback: a
    /// thinner pre-game match wins, and with only in-play matches the seeder
    /// waits. In play, the free feed stops and the viper's pull rules idle the
    /// squadron; on a finished game it would hold the sports slot for nothing.
    #[test]
    fn a_game_in_play_or_finished_is_not_seeded() {
        let now = Utc::now();
        let found = vec![
            market("in-play",  "yes-a", "no-a", 900_000.0),
            market("finished", "yes-b", "no-b", 500_000.0),
            market("pre-game", "yes-c", "no-c",   5_000.0),
        ];
        let mut board = SportsBoard::new();
        board.insert("yes-a".into(), line_at(now - chrono::Duration::minutes(30)));
        board.insert("no-b".into(),  line_at(now - chrono::Duration::hours(4)));
        board.insert("yes-c".into(), line_at(now + chrono::Duration::minutes(90)));
        let pick = sports_market_on_board(&found, &board, now);
        assert_eq!(pick.best.map(|m| m.condition_id.as_str()), Some("pre-game"));
        assert_eq!((pick.on_board, pick.pre_game), (3, 1));

        board.remove("yes-c");
        let pick = sports_market_on_board(&found, &board, now);
        assert!(pick.best.is_none(), "in-play and finished games are not a fallback");
        assert_eq!((pick.on_board, pick.pre_game), (2, 0));
    }
}

#[cfg(test)]
mod market_channel_tests {
    use tokio::sync::watch;

    /// A watch channel whose sender has been dropped reports "changed" forever.
    ///
    /// The patrol loop selects on `market_rx.changed()` for market rotation
    /// beside the strategy-evaluation tick. Adama builds a dummy channel because
    /// event markets do not rotate, and it used to drop the sender immediately —
    /// making that arm permanently ready, starving strategy evaluation, and
    /// leaving the inner-loop heartbeat unpulsed until the stall watchdog killed
    /// the squadron 240s after every deploy. This pins the tokio behavior the
    /// fix depends on.
    #[tokio::test]
    async fn a_dropped_sender_makes_changed_resolve_immediately() {
        let (tx, mut rx) = watch::channel(0u8);
        drop(tx);

        // Resolves at once, and keeps resolving — this is the starvation.
        for _ in 0..3 {
            let r = tokio::time::timeout(std::time::Duration::from_millis(50), rx.changed()).await;
            assert!(r.is_ok(), "changed() must resolve immediately on a closed channel");
            assert!(r.unwrap().is_err(), "and it resolves as an error, which `_ =` discards");
        }
    }

    /// Holding the sender keeps the arm pending, so the tick arm can run.
    #[tokio::test]
    async fn a_live_sender_leaves_changed_pending() {
        let (_tx, mut rx) = watch::channel(0u8);
        let r = tokio::time::timeout(std::time::Duration::from_millis(50), rx.changed()).await;
        assert!(r.is_err(), "changed() must stay pending while the sender is alive");
    }
}

#[cfg(test)]
mod gamma_shape_tests {
    /// Extract the YES/NO pair exactly as `fetch_market_info` does.
    fn tokens_of(market: &serde_json::Value) -> Vec<String> {
        match market.get("clobTokenIds") {
            Some(serde_json::Value::Array(a)) =>
                a.iter().filter_map(|t| t.as_str().map(String::from)).collect(),
            Some(serde_json::Value::String(s)) =>
                serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// Gamma serializes `clobTokenIds` as a JSON-encoded string, not an array.
    ///
    /// The original code called `.as_array()` on it and let `?` swallow the
    /// None, so every intl deployment failed at this line reporting only
    /// "could not load market details". This payload is copied from a live
    /// Gamma response.
    #[test]
    fn token_ids_arrive_as_a_json_encoded_string() {
        let market: serde_json::Value = serde_json::json!({
            "question": "Will Renan Santos win the 2026 Brazilian presidential election?",
            "clobTokenIds": "[\"93998891488819623915454849994768171534113749478841216025646247933473925258016\", \"7565921021555775006041943394390068423142281108\"]",
        });
        assert!(market["clobTokenIds"].as_array().is_none(), "the field is a string, not an array");
        let tokens = tokens_of(&market);
        assert_eq!(tokens.len(), 2, "both legs must be recovered from the encoded string");
        assert!(tokens[0].starts_with("9399889"));
    }

    /// Still accepted if Gamma ever normalizes the field to a real array.
    #[test]
    fn a_real_array_is_still_accepted() {
        let market = serde_json::json!({ "clobTokenIds": ["111", "222"] });
        assert_eq!(tokens_of(&market), vec!["111".to_string(), "222".to_string()]);
    }

    /// A market with one leg (or none) must not deploy half a position.
    #[test]
    fn an_incomplete_pair_yields_no_market() {
        let market = serde_json::json!({ "clobTokenIds": "[\"only-one\"]" });
        assert!(tokens_of(&market).get(1).is_none(), "a single leg must not pass as a pair");
    }
}


#[cfg(test)]
mod deployed_squadron_wiring_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// Gamma returns the market's end date as `endDate`, beside the tokens.
    ///
    /// Dropping it left every deployed squadron with `market_close_time: None`,
    /// which permanently gated the vipers that need one — 276 Maker refusals
    /// and 45 TimeDecay refusals in a single soak, from squadrons that looked
    /// healthy because they were patrolling and quoting nothing.
    #[test]
    fn an_end_date_is_parsed_from_the_gamma_payload() {
        let market = serde_json::json!({ "endDate": "2026-10-04T00:00:00Z" });
        let parsed = market.get("endDate")
            .and_then(|d| d.as_str())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.with_timezone(&chrono::Utc));
        assert!(parsed.is_some(), "Gamma's endDate format must parse");
        assert_eq!(parsed.unwrap().to_rfc3339(), "2026-10-04T00:00:00+00:00");
    }

    /// A market with no end date must still deploy — the close-time vipers gate
    /// off exactly as before, which is a limitation, not a failure.
    #[test]
    fn a_missing_end_date_is_not_fatal() {
        let market = serde_json::json!({ "question": "Who wins?" });
        let parsed = market.get("endDate")
            .and_then(|d| d.as_str())
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
        assert!(parsed.is_none());
    }

    /// The fee schedule as Gamma serves it on a sports moneyline (copied from
    /// the live record for "Patriots vs. Seahawks", 2026-09-09). Every
    /// deployed squadron used to be built with `yes_fee_bps: 0`, so the
    /// Arbitrage early-exit gate on a sports squadron believed a FAK exit
    /// cost nothing and would fire at a $1.00 combined bid — paying two taker
    /// fees to collect what settlement pays for free.
    #[test]
    fn the_published_sports_rate_is_read_from_the_gamma_record() {
        let market = serde_json::json!({
            "question": "Patriots vs. Seahawks",
            "feeType": "sports_fees_v3",
            "feeSchedule": { "exponent": 1, "rate": 0.05, "takerOnly": true, "rebateRate": 0.15 },
        });
        assert_eq!(parse_gamma_fee_rate(&market), Some(dec!(0.05)));
        assert_eq!(event_market_fee_bps(parse_gamma_fee_rate(&market), dec!(0.07)), (125, true));
    }

    /// Politics carries its own rate; the crypto figure must not leak onto it.
    #[test]
    fn the_politics_rate_is_its_own() {
        let market = serde_json::json!({
            "feeType": "politics_fees",
            "feeSchedule": { "exponent": 1, "rate": 0.04, "takerOnly": true, "rebateRate": 0.25 },
        });
        assert_eq!(event_market_fee_bps(parse_gamma_fee_rate(&market), dec!(0.07)), (100, true));
    }

    /// A market Gamma lists with no schedule at all (geopolitics, live
    /// 2026-09-09: `feeType: null, feeSchedule: null`) is NOT read as free.
    /// Zero was the defect; a zero the venue did not publish must never come
    /// back through an absent field. The venue-wide rate stands in, which can
    /// only overstate the cost and so only ever makes the early exit less
    /// eager than it could be.
    #[test]
    fn an_absent_schedule_falls_back_to_the_venue_wide_rate_not_zero() {
        let market = serde_json::json!({ "question": "Ceasefire by September 4?" });
        assert_eq!(parse_gamma_fee_rate(&market), None);
        let (bps, from_market) = event_market_fee_bps(None, dec!(0.07));
        assert_eq!(bps, 175, "the venue-wide rate's ceiling, never zero");
        assert!(!from_market);
    }

    /// A schedule with a different exponent is a different formula, and the
    /// ceiling derived for exponent 1 could be wrong either way — so it is
    /// treated as unreadable rather than guessed at.
    #[test]
    fn an_unfamiliar_exponent_is_not_read() {
        let market = serde_json::json!({
            "feeSchedule": { "exponent": 2, "rate": 0.05 },
        });
        assert_eq!(parse_gamma_fee_rate(&market), None);
        let odd = serde_json::json!({ "feeSchedule": { "rate": "abc" } });
        assert_eq!(parse_gamma_fee_rate(&odd), None);
        let negative = serde_json::json!({ "feeSchedule": { "rate": -0.05 } });
        assert_eq!(parse_gamma_fee_rate(&negative), None);
    }

    /// A rate Gamma publishes as zero IS a published rate, and stands.
    #[test]
    fn a_published_zero_is_honored() {
        let market = serde_json::json!({ "feeSchedule": { "exponent": 1, "rate": 0 } });
        assert_eq!(parse_gamma_fee_rate(&market), Some(Decimal::ZERO));
        assert_eq!(event_market_fee_bps(Some(Decimal::ZERO), dec!(0.07)), (0, true));
    }

    /// A deployed squadron's asset must resolve to a pool via the alias.
    ///
    /// `pool_for` returns None on a miss rather than falling back, so without
    /// the alias every row a deployed squadron wrote was silently dropped and
    /// orphan detection skipped it entirely.
    #[test]
    fn a_deployed_class_resolves_to_the_venue_shard() {
        crate::helpers::db::alias_pool("adamatest-politics", "adamatest-primary");
        // The alias must not appear as an asset of its own — the selector lists
        // one entry per real database.
        assert!(
            !crate::helpers::db::available_assets().contains(&"adamatest-politics".to_string()),
            "an alias must not surface as a separate asset",
        );
    }
}

/// Live checks against Gamma. Ignored by default (network); run with
/// `cargo test -- --ignored live_`. Gamma is public, so no credentials.
#[cfg(test)]
mod live_gamma_checks {
    use super::*;
    use rust_decimal_macros::dec;

    /// The full deploy-time read for a sports moneyline the seeder could pick
    /// today: `fetch_market_info` must surface the published 0.05 rate, and
    /// the squadron must be built with its 125 bps ceiling.
    #[tokio::test]
    #[ignore = "live Gamma: network"]
    async fn live_sports_moneyline_fee_schedule_reaches_the_squadron() {
        let http = reqwest::Client::new();
        let listing = crate::api::server::fetch_markets_by_type(&http, "sports", 14 * 86_400, 0.0).await;
        let first = listing.first().expect("Gamma lists at least one sports moneyline in the next 14 days");
        let info = fetch_market_info(&http, &first.condition_id).await.expect("market info");
        eprintln!("{:?} [{}] published rate {:?}", info.question, first.condition_id, info.taker_fee_rate);
        assert_eq!(info.taker_fee_rate, Some(dec!(0.05)), "sports_fees_v3 publishes 0.05");
        assert_eq!(event_market_fee_bps(info.taker_fee_rate, crate::venues::taker_fee_rate()), (125, true));
    }

    /// The sports class on this venue lists game moneylines only.
    #[tokio::test]
    #[ignore = "live Gamma: network"]
    async fn live_sports_class_lists_only_moneylines() {
        let http = reqwest::Client::new();
        let listing = crate::api::server::fetch_markets_by_type(&http, "sports", 14 * 86_400, 0.0).await;
        assert!(!listing.is_empty(), "no sports moneylines listed at all");
        for m in &listing {
            let url = format!("https://gamma-api.polymarket.com/markets?condition_ids={}", m.condition_id);
            let rec: Vec<serde_json::Value> = http.get(&url).send().await.unwrap().json().await.unwrap();
            let kind = rec[0].get("sportsMarketType").and_then(|v| v.as_str()).unwrap_or("");
            eprintln!("  {:?} → {kind}", m.question);
            assert_eq!(kind, "moneyline", "{:?} is not a moneyline", m.question);
        }
    }
}

#[cfg(test)]
mod venue_status_tests {
    use super::{parse_clob_market_status, VenueMarketStatus};
    use serde_json::json;

    /// The archived Challenger match from 2026-09-08, as the CLOB returned it.
    /// Gamma could not find this market at all; the CLOB still answered.
    #[test]
    fn an_archived_market_reads_as_not_accepting_orders() {
        let m = json!({
            "question": "Genoa: Thiago Seyboth Wild vs Francesco Ferrari",
            "active": false, "closed": false, "accepting_orders": false, "archived": true
        });
        let s = parse_clob_market_status(&m).expect("a full record parses");
        assert!(!s.accepting_orders);
        assert_eq!(s.describe(), "archived");
    }

    #[test]
    fn a_resolved_market_reads_as_resolved() {
        let m = json!({ "active": true, "closed": true, "accepting_orders": false, "archived": false });
        let s = parse_clob_market_status(&m).unwrap();
        assert_eq!(s, VenueMarketStatus { accepting_orders: false, active: true, closed: true, archived: false });
        assert_eq!(s.describe(), "resolved");
    }

    #[test]
    fn an_open_market_reads_as_open() {
        let m = json!({ "active": true, "closed": false, "accepting_orders": true, "archived": false });
        assert_eq!(parse_clob_market_status(&m).unwrap().describe(), "open");
    }

    /// Without the one flag that matters there is no answer — and no answer
    /// must never become "closed", because "closed" stands a squadron down.
    #[test]
    fn a_record_without_accepting_orders_is_no_answer() {
        let m = json!({ "active": true, "closed": true });
        assert_eq!(parse_clob_market_status(&m), None);
    }

    /// An open market with the secondary flags missing still parses: only
    /// `accepting_orders` is load-bearing.
    #[test]
    fn secondary_flags_default_to_open_values() {
        let m = json!({ "accepting_orders": true });
        let s = parse_clob_market_status(&m).unwrap();
        assert!(s.active && !s.closed && !s.archived);
    }
}
