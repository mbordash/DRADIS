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

/// dradis - Multi-Strategy Orchestrator Trading Bot
///
/// Phase 3f-7: Per-asset SQLite DB pools + Control Tower multi-asset selector.
/// Set ASSETS=btc,eth,sol (or just CRYPTO_FILTER=btc for single-asset mode).
/// Each asset gets its own raptors, session state, SQLite pool, and patrol loop.
/// Shared: wallet/nonce, CLOB client, CAG registry, API server.

use anyhow::Result;

#[cfg(feature = "intl_clob")]
use polymarket_client_sdk_v2::clob::types::request::BalanceAllowanceRequest;
#[cfg(feature = "intl_clob")]
use polymarket_client_sdk_v2::clob::types::AssetType;

#[cfg(feature = "intl_clob")]
use alloy::providers::ProviderBuilder;

use chrono::Utc;
use chrono_tz::US::Eastern;
use reqwest;
use rust_decimal::Decimal;
#[cfg(feature = "intl_clob")]
use rust_decimal_macros::dec;

use std::env;
#[cfg(feature = "intl_clob")]
use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use tokio::sync::watch;
#[cfg(feature = "intl_clob")]
use tokio::time::Duration;

#[cfg(feature = "intl_clob")]
use tracing::{error, info, warn};

use dradis::config;
#[cfg(feature = "intl_clob")]
use dradis::squadron::{SquadronRaptors};
#[cfg(feature = "intl_clob")]
use dradis::cag::{Cag, SessionState, RunArgs, run_market_loop};
#[cfg(not(feature = "intl_clob"))]
use dradis::cag::Cag;
#[cfg(feature = "intl_clob")]
use dradis::venues::intl::IntlClobVenue;
use dradis::helpers::dynamic_config::DynamicConfig;
use dradis::api::server::AssetRaptorHealth;
#[cfg(feature = "intl_clob")]
use tokio_util::sync::CancellationToken;

use dradis::helpers::{
    db,
};

use rustls::crypto::ring;



/// Custom tracing timer that formats log timestamps in US/Eastern (ET/EDT).
/// Ensures all log output is in the same timezone as Polymarket's market names,
/// making it straightforward to correlate log lines with market events.

struct EasternTime;

impl tracing_subscriber::fmt::time::FormatTime for EasternTime {
    fn format_time(&self, w: &mut tracing_subscriber::fmt::format::Writer<'_>) -> std::fmt::Result {
        let now = Utc::now().with_timezone(&Eastern);
        write!(w, "{}", now.format("%Y-%m-%d %H:%M:%S %Z"))
    }
}

fn print_banner() {
    println!(r#"
  ██████╗ ██████╗  █████╗ ██████╗ ██╗███████╗
  ██╔══██╗██╔══██╗██╔══██╗██╔══██╗██║██╔════╝
  ██║  ██║██████╔╝███████║██║  ██║██║███████╗
  ██║  ██║██╔══██╗██╔══██║██║  ██║██║╚════██║
  ██████╔╝██║  ██║██║  ██║██████╔╝██║███████║
  ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚═════╝ ╚╝╚══════╝
  Direct Reaction And Dynamic Intelligence System  v{}
  ─────────────────────────────────────────────────────

          ·  ·  ·  ·  ·  ·  ·  ·  ·
       ·     ·        |        ·     ·
     ·    ·     ·     |     ·     ·    ·
    ·   ·    ·    · ──●── ·    ·    ·   ·
     ·    ·     ·     |     ·     ·    ·
       ·     ·        |        ·     ·
          ·  ·  ·  ·  ·  ·  ·  ·  ·
 P O L Y M A R K E T  C L O B  I N F O  C E N T E R

  ╔═══════════════════════════════════════════════════╗
  ║  "It's not enough to survive.                     ║
  ║   One has to be worthy of survival."              ║
  ║                         — Admiral William Adama   ║
  ╚═══════════════════════════════════════════════════╝
                    So say we all.
  "#, env!("CARGO_PKG_VERSION"));
}

// V2 CTF Exchange contracts are defined in squadron/patrol_tasks.rs (used by peripheral tasks)

// Constants for cancel_all_orders retry logic (intl self-custody startup only).
#[cfg(feature = "intl_clob")]
const MAX_CANCEL_RETRIES: u32 = 5;
#[cfg(feature = "intl_clob")]
const BASE_CANCEL_RETRY_DELAY_MS: u64 = 200; // Start with 200ms

/// Supervise a long-lived feed task so it can never silently flatline.
///
/// The raptor feeds (Price, Funding, Derivatives, …) were previously fire-and-forget
/// `tokio::spawn`s with no supervision. On 2026-07-07 a CPU-starvation episode killed
/// the Price + Funding raptors; because nothing watched them they stayed dead for ~10h
/// (Binance oracle price frozen at a single value), flatlining the Oracle Price,
/// Velocity/Acceleration, Drift and Funding Rate telemetry charts until the next full
/// process restart. This wrapper runs the task inside an inner `tokio::spawn`, awaits its
/// `JoinHandle`, and respawns it (after a short backoff) if it ever returns or panics —
/// so a feed always heals itself without needing a whole-process restart.
fn spawn_supervised<F, Fut>(name: &'static str, factory: F) -> tokio::task::JoinHandle<()>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            match tokio::spawn(factory()).await {
                Ok(()) => tracing::warn!(
                    "⚠️ Supervised feed '{}' exited unexpectedly — respawning in 5s", name,
                ),
                Err(e) if e.is_panic() => tracing::error!(
                    "💥 Supervised feed '{}' PANICKED — respawning in 5s: {:?}", name, e,
                ),
                Err(e) => tracing::warn!(
                    "⚠️ Supervised feed '{}' terminated ({:?}) — respawning in 5s", name, e,
                ),
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    })
}

// Runtime worker-thread sizing.
//
// Previously hardcoded to 8 to cover a BTC+ETH+SOL multi-asset deployment.  On
// the single-asset (ASSETS=btc) t3.large production box (2 vCPUs) that is 4x
// oversubscription: during a CPU-bound blocking task (the in-process GBoost
// retrain of the time spawned ~num_cpus rayon threads that saturated both
// cores) 8 tokio workers, the rayon pool, and the timer driver all contend for
// 2 cores.  Because `tokio::time::timeout`
// is cooperative it cannot interrupt a synchronous / std::sync::Mutex-blocked
// section, so a CPU-starved eval tick can hang past the 300 s watchdog (see the
// watchdog comment below — this is the exact class of stall it names).
//
// Right-size the pool to the host instead: default to the machine's core count
// (floor 2 so we always keep the trading loop + peripheral tasks parallel), and
// allow `TOKIO_WORKER_THREADS` to override upward for multi-asset boxes.  Blocking
// work already lives on the dedicated `spawn_blocking` pool, so matching workers
// to cores is the correct tokio configuration and removes the oversubscription.
/// Which venue this binary was compiled for.
///
/// Mirrors `api::setup::build_venue`; kept here so `--build-venue` answers
/// without starting a runtime, connecting to anything, or touching the DB.
const COMPILED_VENUE: &str = {
    #[cfg(feature = "intl_clob")]
    { "intl" }
    #[cfg(feature = "us_retail")]
    { "us" }
    #[cfg(feature = "kalshi")]
    { "kalshi" }
};

/// Take the engine's exclusive lock on `<data_dir>/engine.lock`, creating the
/// directory and file if needed. An error names why it could not be taken; a
/// held lock means another engine runs on this data directory.
fn acquire_instance_lock(data_dir: &std::path::Path) -> std::result::Result<std::fs::File, String> {
    std::fs::create_dir_all(data_dir).map_err(|e| format!("cannot create data directory {}: {e}", data_dir.display()))?;
    let path = data_dir.join("engine.lock");
    let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&path)
        .map_err(|e| format!("cannot open {}: {e}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(format!(
            "another DRADIS engine is already running on {} (it holds {}). Refusing to start a second one: it would trade the same account from the same ledger.",
            data_dir.display(), path.display()
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(format!("cannot lock {}: {e}", path.display())),
    }
}

fn main() -> Result<()> {
    // [B105] The daily drawdown carry reads trades booked before this instant.
    dradis::vipers::mark_process_start();
    // `--build-venue` prints the compiled venue and exits.
    //
    // All three venue builds write the same target/release/dradis, so a binary
    // copied aside for one instance can silently be another venue's — a Kalshi
    // build was once copied to the Polymarket US instance and ran there, visible
    // only because a Kalshi squadron id turned up in the US log. start-local.sh
    // checks this before copying, which turns a silent wrong-venue run into a
    // refusal to start.
    if std::env::args().any(|a| a == "--build-venue") {
        println!("{COMPILED_VENUE}");
        return Ok(());
    }
    // [B147] Any other argument used to fall through and boot a full engine:
    // `docker exec dradis /app/bin/dradis-kalshi --version` started a SECOND
    // live engine inside the production container on 2026-12-13, sharing the
    // ledger and the Kalshi key. The engine takes no arguments; --version and
    // --help answer and exit, anything else is refused before startup.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(first) = args.first() {
        match first.as_str() {
            "--version" | "-V" => {
                println!("dradis {} ({COMPILED_VENUE})", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "--help" | "-h" => {
                println!("dradis {} ({COMPILED_VENUE}): the DRADIS trading engine.\n\nRun with no arguments to start the engine (one per data directory).\n  --version     print the version and exit\n  --build-venue print the compiled venue and exit\n  --help        print this and exit", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            other => {
                eprintln!("dradis: unknown argument '{other}'. The engine takes no arguments (see --help); nothing was started.");
                std::process::exit(2);
            }
        }
    }
    // [B147] One engine per data directory. A second process on the same data
    // volume would trade the same account from the same ledger; it is refused
    // here, before any connection, by an exclusive lock the first engine holds
    // for its whole life (released by the OS when it exits, crash included).
    let data_dir = std::path::PathBuf::from(std::env::var("DRADIS_DATA_DIR").unwrap_or_else(|_| "./data".to_string()));
    let _instance_lock = match acquire_instance_lock(&data_dir) {
        Ok(lock) => lock,
        Err(e) => {
            eprintln!("dradis: {e}");
            std::process::exit(3);
        }
    };

    let host_cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    let worker_threads = std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(host_cores)
        .max(2);
    eprintln!(
        "🧵 tokio runtime: {} worker threads (host cores={}, override={:?})",
        worker_threads,
        host_cores,
        std::env::var("TOKIO_WORKER_THREADS").ok()
    );
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .thread_name("dradis-worker")
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<()> {
    let clob_host = "clob.polymarket.com";
    let gamma_host = "gamma-api.polymarket.com";

    let mut client_builder = reqwest::Client::builder()
        .user_agent("Mozilla/5.0")
        .timeout(config::http_timeout())
        .tcp_keepalive(Some(std::time::Duration::from_secs(30)))
        .pool_idle_timeout(Some(std::time::Duration::from_secs(90)))
        .pool_max_idle_per_host(10);

    if let Ok(mut addrs) = tokio::net::lookup_host(format!("{}:443", clob_host)).await {
        if let Some(addr) = addrs.next() { client_builder = client_builder.resolve(clob_host, addr); }
    }
    if let Ok(mut addrs) = tokio::net::lookup_host(format!("{}:443", gamma_host)).await {
        if let Some(addr) = addrs.next() { client_builder = client_builder.resolve(gamma_host, addr); }
    }

    let shared_http = Arc::new(client_builder.build()?);
    dotenv::dotenv().ok();
    // UI-managed secrets (data/secrets.env) override container env — the .env
    // baked in at `docker create` is a stale copy once the setup UI has run.
    dradis::api::setup::load_secrets_file();
    // Filter construction lives in `helpers::logbuf::build_env_filter` so it can
    // be tested — it silences the `perpetual` booster's routine iteration-cap
    // WARN, which reached a customer's log on the v1.0.5 AMI, while leaving an
    // explicit RUST_LOG directive for that crate intact.
    let log_filter = dradis::helpers::logbuf::build_env_filter(
        std::env::var("RUST_LOG").ok().as_deref(),
    );
    tracing_subscriber::fmt()
        .with_timer(EasternTime)
        .with_env_filter(log_filter)
        // Tee every formatted line into the in-memory ring that backs the
        // Control Tower Console view (GET /api/logs) — stdout is unchanged.
        .with_writer(dradis::helpers::logbuf::TeeMakeWriter)
        .init();
    // Instance migration (E64). A staged restore is applied here, before any
    // database is opened, and the credentials it merged are loaded. The retired
    // flag is loaded before anything can place an order.
    if dradis::helpers::migration::apply_pending_restore_at_boot() {
        dradis::api::setup::load_secrets_file();
    }
    if let Some(r) = dradis::helpers::migration::load_retired_flag() {
        tracing::warn!(
            "🛬 This instance is RETIRED for migration since {} ({}): new orders are refused and squadrons stay down. \
             Resume trading from Setup to undo.",
            r.retired_at, r.reason,
        );
    }
    ring::default_provider().install_default().expect("rustls provider");
    print_banner();

    // ── OS-thread watchdog — immune to tokio runtime deadlocks ───────────────
    // Root cause of the May 28 overnight freeze: the tokio runtime ran with 1
    // worker thread on a single-core t2.small.  Any call that blocked that thread
    // synchronously (TCP stall, std::sync::Mutex contention during the GBoost
    // retrain of the time, Polymarket WS reconnect loop) froze the ENTIRE runtime — watchdog_ticker,
    // timeouts, heartbeat, select! arms, all silenced.  The container became
    // (unhealthy) but `--restart unless-stopped` only restarts on process exit
    // (not on health-check failure), so it sat dead for 10+ hours.
    //
    // This watchdog runs on a native OS thread, completely outside tokio.
    // It checks an AtomicU64 wall-clock heartbeat every 60 s.  If the trading
    // loop hasn't updated it in 300 s (5 min) the watchdog calls process::exit(1),
    // which DOES trigger Docker's `--restart unless-stopped` restart policy.
    let process_heartbeat_secs = Arc::new(AtomicU64::new(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    ));
    {
        let hb = Arc::clone(&process_heartbeat_secs);
        std::thread::spawn(move || {
            const PROCESS_WATCHDOG_TIMEOUT_SECS: u64 = 300; // 5 minutes
            const SOFT_WARN_SECS: u64 = 180; // early breadcrumb before the hard kill
            let mut soft_warned = false;
            let mut parked_noted = false;
            loop {
                std::thread::sleep(std::time::Duration::from_secs(60));
                let last_beat = hb.load(AtomicOrdering::Relaxed);
                let now_secs = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                let silent_secs = now_secs.saturating_sub(last_beat);

                // Parked awaiting setup is intentional idleness, not a stall.
                // Without this the AMI's zero-credential boot — which parks so
                // the Setup UI stays reachable — was killed every 300s and
                // restarted by Docker, so a customer entering credentials saw
                // the engine crash-loop beneath them. Observed on a fresh ami.4
                // box: two kills before the operator finished choosing a venue.
                if dradis::helpers::watchdog::is_parked_for_setup() {
                    if !parked_noted {
                        eprintln!(
                            " OS WATCHDOG: engine parked awaiting Control Tower setup — \
                             standing down until the trading loop starts"
                        );
                        parked_noted = true;
                    }
                    continue;
                }
                // A migration backup is long and runs with every squadron stood
                // down, so nothing pulses the heartbeat while it works. Killing it
                // at 300 s would leave the instance retired with no archive — the
                // same end state as the self-kill this park was added alongside.
                // A RETIRED instance is the same starvation, and it is permanent.
                //
                // Retirement keeps every squadron down by design (`cag::run` and
                // `venues::deployment` both check `is_retired()`), and every
                // heartbeat store site lives inside a squadron patrol or its status
                // task. So a retired engine never pulses the heartbeat and the
                // watchdog kills it every 300 s, forever. Observed on production
                // 2026-09-17: retired at 18:24, then exit(1) at 18:30, 18:36,
                // 18:42, 18:48, 18:54 — a six-minute crash loop, with the log
                // reading "trading loop silent for 360s — frozen phase=CHAIN_SYNC".
                // The operator was trying to migrate off that box at the time.
                //
                // Retirement is deliberate idleness, exactly like awaiting setup:
                // no orders can be placed (`refuse_if_retired` guards every order
                // path), so there is nothing for the watchdog to protect.
                if dradis::helpers::migration::is_retired()
                    || dradis::helpers::watchdog::is_parked_for_backup() {
                    if !parked_noted {
                        eprintln!(
                            " OS WATCHDOG: instance retired or a migration backup is running — \
                             standing down until it trades again"
                        );
                        parked_noted = true;
                    }
                    // Keep the heartbeat fresh while parked, or the watchdog
                    // inherits a stale baseline the moment it re-arms. Nothing
                    // pulses it during a backup: every store site is inside a
                    // squadron patrol and they are all stood down. Without this,
                    // `silent_secs` at unpark is the standdown wait PLUS the whole
                    // backup, so the next tick after a SUCCESSFUL long backup goes
                    // straight to the hard kill with no soft warning — exactly the
                    // backups this park exists to protect, and an ungraceful exit
                    // moments after the archive lands.
                    hb.store(now_secs, AtomicOrdering::Relaxed);
                    continue;
                }
                // Lock-free read of the last activity breadcrumb — safe even if the
                // tokio runtime is fully wedged on a std::sync primitive.
                let (phase, phase_secs, seq) = dradis::helpers::watchdog::snapshot();

                // Soft warning: emit ONE early breadcrumb naming the stalling phase so
                // the cause is captured in logs even if the loop recovers before 300s.
                if silent_secs > SOFT_WARN_SECS && silent_secs <= PROCESS_WATCHDOG_TIMEOUT_SECS {
                    if !soft_warned {
                        eprintln!(
                            " OS WATCHDOG: trading loop silent for {}s (soft warn @ {}s) \
                             — last phase={} (in phase {}s, seq={})",
                            silent_secs, SOFT_WARN_SECS, phase, phase_secs, seq
                        );
                        // Dumped at the SOFT warn as well as the hard kill: here
                        // the process is still alive and the lock is still held,
                        // so the holder is visible. By the time the hard limit
                        // fires the picture may have changed, and if the loop
                        // recovers on its own there would otherwise be no
                        // evidence at all.
                        dradis::helpers::watchdog::dump_thread_states();
                        soft_warned = true;
                    }
                } else if silent_secs <= SOFT_WARN_SECS {
                    soft_warned = false; // loop is healthy again — re-arm the soft warn
                }

                if silent_secs > PROCESS_WATCHDOG_TIMEOUT_SECS {
                    eprintln!(
                        " OS WATCHDOG: trading loop silent for {}s (limit={}s) \
                         — frozen phase={} (in phase {}s, seq={}) \
                         — calling process::exit(1) to trigger Docker restart",
                        silent_secs, PROCESS_WATCHDOG_TIMEOUT_SECS, phase, phase_secs, seq
                    );
                    dradis::helpers::watchdog::dump_thread_states();
                    std::process::exit(1);
                }
            }
        });
    }

    // ── SQLite + DynamicConfig ────────────────────────────────────────────────
    // Init DB first so DynamicConfig::load_or_default can read from it.
    //
    // Phase 3f-6: parse the asset list here (early) so the primary asset's slug
    // can be used to name the DB file.  ASSETS=btc,eth,sol overrides CRYPTO_FILTER.
    // The DB global singleton covers the PRIMARY asset only; secondary assets run
    // CSV-only metrics.  Per-asset DB pools are a Phase 3f-7 concern.
    // The venue that owns the per-asset shards created below. Only the intl
    // CLOB shards by underlying; US and Kalshi register their own shards later.
    #[cfg(feature = "intl_clob")]
    const INTL_VENUE_NAME: &str = dradis::venues::intl::INTL_VENUE;
    #[cfg(not(feature = "intl_clob"))]
    const INTL_VENUE_NAME: &str = "";

    // Each attribute must stay adjacent to its own `let`. When the
    // INTL_VENUE_NAME const was inserted between them, `#[cfg(not(kalshi))]`
    // bound to the const instead, leaving `let default_asset = "btc"`
    // unconditional — so non-intl builds shadowed their own name with "btc",
    // created a stray logs/btc-dradis.db shard they never traded, handed the
    // primary db::pool() slot to that empty shard, and inflated "Active Assets".
    // rustc flagged it only as an unused variable.
    //
    // The primary slot matters beyond the count: it is what db::pool() returns,
    // so API handlers and the LLM advisor were reading an empty database while
    // trades were written to the venue's own shards. US was worst hit — it
    // registers two shards of its own, so it showed three assets and read none
    // of them.
    #[cfg(feature = "kalshi")]
    let default_asset = "kalshi";
    #[cfg(feature = "us_retail")]
    let default_asset = "us";
    #[cfg(feature = "intl_clob")]
    let default_asset = "btc";
    let crypto_filter = env::var("CRYPTO_FILTER").unwrap_or_else(|_| default_asset.to_string()).to_lowercase();
    // [E102] `TRADE_COINS` is the venue-neutral name for the
    // underlyings to fly. On the intl CLOB the asset list IS that (one patrol
    // loop and one shard per asset), so it stands in for an unset `ASSETS`
    // there. Never elsewhere: on Kalshi and Polymarket US `ASSETS` names the
    // primary database shard, and a list of underlyings there would hand the
    // primary pool to an empty `logs/btc-dradis.db` (see the note above).
    #[cfg(feature = "intl_clob")]
    let assets_raw = match (env::var("ASSETS").ok(), dradis::helpers::rotation::configured_underlyings()) {
        (Some(a), Some(_)) => {
            tracing::warn!("⚠️ ASSETS={a} is set, so TRADE_COINS (the Setup field) is ignored on this venue");
            a
        }
        (Some(a), None) => a,
        // The first asset names the primary database shard, so the instance's
        // existing primary (CRYPTO_FILTER) stays first: adding coins in Setup
        // must not move the global config and squadron rows to an empty shard.
        (None, Some(mut list)) => {
            if let Some(i) = list.iter().position(|u| *u == crypto_filter) {
                let p = list.remove(i);
                list.insert(0, p);
            } else if env::var("CRYPTO_FILTER").is_ok() {
                tracing::warn!("⚠️ TRADE_COINS {list:?} does not include CRYPTO_FILTER={crypto_filter}; the primary database becomes {}-dradis.db", list[0]);
            }
            list.join(",")
        }
        (None, None) => crypto_filter.clone(),
    };
    #[cfg(not(feature = "intl_clob"))]
    let assets_raw = env::var("ASSETS").unwrap_or_else(|_| crypto_filter.clone());
    #[allow(unused_mut)]
    let mut assets: Vec<String> = assets_raw
        .split(',')
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    #[cfg(not(feature = "intl_clob"))]
    if assets.len() > 1 {
        tracing::warn!(
            "⚠️ ASSETS={assets:?} is ignored on this venue: it names the database shard, not the markets. \
             Set TRADE_COINS to fly several underlyings; using {:?}.", assets[0],
        );
        assets.truncate(1);
    }
    let primary_asset = assets.first().cloned().unwrap_or_else(|| crypto_filter.clone());
    // [E102a] Squadrons for any other asset start held when first created.
    dradis::helpers::dynamic_config::set_primary_underlying(&primary_asset);

    // Phase 3f-7: initialize a per-asset SQLite pool for EVERY asset in the fleet.
    // The first call claims the global "primary" pool slot for backward-compat
    // callers that use db::pool() (API handlers, LLM advisor, etc.).
    for asset in &assets {
        let db_path = format!("logs/{}-dradis.db", asset);
        // On the intl CLOB the shard key genuinely is the underlying asset.
        if let Err(e) = db::init_shard(asset, &db_path, INTL_VENUE_NAME).await {
            tracing::warn!("⚠️  SQLite init failed for {} (metrics will CSV-only): {}", asset, e);
        }
    }
    // Keep a reference to the primary DB path for the session init call below.
    let _db_path = format!("logs/{}-dradis.db", primary_asset);
    // Register this process start as a new session.  Every restart is a clean
    // session boundary: session-scoped P&L, LLM analysis, and config snapshots
    // are all anchored to this ID for the lifetime of the process.
    let _session_id = db::init_session(Some("dradis startup")).await;

    // [E86] Load the operator's scripted vipers from the data volume before any
    // squadron builds its strategy list. A script that does not load is logged
    // and listed on the Build a Viper page with its error; it does not run.
    dradis::vipers::scripted::store::load_all();
    // [E123] And the operator's scripted raptors. No `raptors/` folder on the
    // data volume means none load and the scheduler below has nothing to poll.
    dradis::raptors::scripted::store::load_all();

    // Retire simulated positions left open by an earlier session.
    //
    // Nothing rehydrates ghost rows into the in-memory position map after a
    // restart — chain adoption is real-only by construction, since a simulated
    // position holds nothing on chain — so a paper position open when the process
    // died has no viper that can ever exit it. Its row would otherwise stay open
    // forever, show in the Control Tower beside real positions, and block the
    // NOT-EXISTS insert for a later paper entry on the same token.
    //
    // Runs after `init_session` so the current id is registered, and before any
    // squadron deploys, so the operator never sees the stale rows.
    for asset in &assets {
        match db::pool_for(asset) {
            Some(pool) => { db::close_stale_ghost_positions(&pool, db::current_session_id()).await; }
            // Worth a line: a shard whose init failed keeps its leaked ghost rows,
            // and a silent skip makes that indistinguishable from having none.
            None => tracing::debug!("👻 Startup ghost sweep skipped for {asset}: no pool registered"),
        }
    }

    // Snapshot the compile-time constants (config.rs) into config_history.
    // This runs BEFORE DynamicConfig::load_at_startup() so both snapshots land
    // in the same session with the static one first.  Because these constants can
    // only change via recompile+restart, diffing two consecutive startup_static
    // rows immediately shows what the developer tuned between sessions.
    if let Some(pool) = db::pool() {
        db::record_static_config_snapshot(pool).await;
    }

    let initial_dyn_cfg = DynamicConfig::load_at_startup().await;
    // Wrap the sender in Arc so it can be shared with the axum API server.
    let (config_tx, config_rx) = watch::channel(initial_dyn_cfg);
    let config_tx = Arc::new(config_tx);

    // Registered HERE, immediately, rather than only inside the API server.
    //
    // Anything that reads the global config before registration gets `None` and
    // falls back — and one of those fallbacks decides whether a venue's startup
    // order sweep runs. `unwrap_or(false)` there means "not simulating", so an
    // unregistered channel makes the sweep cancel a ghost operator's own resting
    // orders. It happens to be safe today because registration wins the race
    // comfortably, but nothing enforced that ordering and the failure is silent
    // and account-visible. Registering at the point of creation makes it a fact
    // rather than a timing accident.
    dradis::helpers::dynamic_config::register_global_config_tx(Arc::clone(&config_tx));
    // [E91] Capital auto-scaler: rebuild each viper's record from the ledger
    // once a minute (a pool that is not open yet is simply read next time).
    dradis::helpers::autoscale::spawn_refresher();

    // ── Strategy→market status channel (feeds /api/status) ───────────────────
    let (markets_tx, markets_rx) = watch::channel::<std::collections::HashMap<String, String>>(std::collections::HashMap::new());
    let markets_tx = Arc::new(markets_tx);

    // ── Raptor health channel (feeds /api/status raptors field) ──────────────
    // Populated by the Price and Funding Raptors for every active asset.
    let (raptor_health_tx, raptor_health_rx) = watch::channel::<std::collections::HashMap<String, AssetRaptorHealth>>(
        std::collections::HashMap::new(),
    );
    let raptor_health_tx = Arc::new(raptor_health_tx);

    // NOTE: API server is spawned after safe_address is derived below so it can
    // be passed in for the /api/positions/sync endpoint.

    let _trade_size_usdc: Decimal = env::var("TRADE_SIZE_USDC").unwrap_or_else(|_| "10".to_string()).parse()?;

    // ── Instantiate CAG (shared by both venues) ─────────────────────────────
    // Created here so both the intl bootstrap and the us_retail API-only path
    // can hand it to the Control Tower API server.
    let cag = Cag::new();

    // ── Venue-neutral observe-only raptors ───────────────────────────────────
    //
    // Sports carries no venue-specific state — it reads a public odds
    // feed — so it is spawned once here and its board handed to
    // whichever venue runs. It was previously spawned inside the intl block
    // and again inside the US block, and not at all for Kalshi: its sports
    // squadron showed the Sports Raptor as linked, because the taxonomy maps the
    // `sports` class to it, while nothing ever fed the channel.
    //
    // Supervised, matching how the intl block used to run them: a raptor that
    // exits or panics is respawned rather than leaving the channel silent.
    // Sports line ledger: off by default, research data only (no trading).
    {
        let http = Arc::clone(&shared_http);
        let cfg = config_rx.clone();
        let health = Arc::clone(&raptor_health_tx);
        spawn_supervised("sports-ledger", move || {
            dradis::raptors::sports_ledger::run_sports_ledger(
                Arc::clone(&http), dradis::venues::sports_catalog(), cfg.clone(), Arc::clone(&health))
        });
    }
    // Bookline's board lane: the viper's quoting rule replayed off the ledger's
    // snapshots against every pre-game market on the board, simulated, written to
    // the same ledger as the squadron lane under its own lane label. Venue-neutral
    // for the same reason the ledger is, and inert without it.
    {
        let cfg = config_rx.clone();
        spawn_supervised("bookline-board", move || {
            dradis::vipers::bookline_board::run_bookline_board(cfg.clone())
        });
    }
    // [E97] Community update notices: reads the signed registry index every six
    // hours so the Control Tower can say when an imported viper has a new
    // version or a withdrawn one. Tells only; never changes a viper.
    spawn_supervised("community-updates", dradis::vipers::scripted::updates::run_update_watch);
    // [E123] Scripted raptors: polls each loaded raptor on its own cadence
    // under its budget and publishes its fields to script vipers.
    spawn_supervised("scripted-raptors", dradis::raptors::scripted::scheduler::run);
    // ── LLM Advisor — every venue ────────────────────────────────────────────
    //
    // Spawned here rather than inside a venue block. It used to live in the
    // intl-only section, tied to that venue's SessionState, so Kalshi and
    // Polymarket US never started it at all: enabling ENABLE_LLM_ADVISOR there
    // changed nothing and the log stayed silent about why. That is the third
    // shared subsystem found inside a venue gate today, after the deployment
    // queue processor and the status heartbeat.
    //
    // The intl session handles are attached below where that venue sets them up;
    // the other venues pass None and the loop reads session P&L from the
    // `pnl_history` snapshot each of their traders already records.
    {
        let advisor_cfg_rx = config_rx.clone();
        let advisor_cfg_tx = Arc::clone(&config_tx);
        let advisor_cag = cag.clone();
        tokio::spawn(async move {
            // Give the venue a moment to initialize its shard and write a first
            // dashboard snapshot; the loop skips cycles until one exists anyway.
            tokio::time::sleep(std::time::Duration::from_secs(20)).await;
            dradis::helpers::llm_advisor::run_llm_advisor_loop(
                env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default(),
                env::var("TELEGRAM_CHAT_ID").unwrap_or_default(),
                None,
                None,
                advisor_cfg_rx,
                advisor_cfg_tx,
                advisor_cag,
            ).await;
        });
    }

    // ── US retail: Control-Tower-only mode ───────────────────────────────────
    // The custodial US venue's trading bootstrap (auth, market discovery,
    // execution) is implemented in Step 3b.  For now we bring up the API server
    // so the dashboard is reachable, then park the main task so the process
    // stays alive serving it.
    #[cfg(feature = "us_retail")]
    {
        // markets_tx / raptor_health_tx feed the Control Tower's /api/status;
        // the US trader publishes its squadron's Viper market + Raptor health
        // into them so the squadron detail panels populate.
        tokio::spawn(dradis::api::server::run_api_server(
            Arc::clone(&config_tx),
            config_rx.clone(),
            markets_rx,
            raptor_health_rx,
            cag.clone(),
        ));

        // ── Connect the custodial US retail venue + run the arb loop (Step 3c) ──
        // Best-effort connect: a failure (missing creds, gateway down) is logged
        // but does not crash the process — the Control Tower API stays up so the
        // operator can diagnose. On success we drive the venue-neutral US trading
        // loop (arbitrage over the `Execution` trait) until shutdown.

        //
        // Guard: if the required env vars are absent (e.g. BTC-only run), skip the
        // connect entirely so we don't emit a misleading WARN on every startup.
        let us_creds_present = std::env::var(dradis::venues::us::auth::ENV_KEY_ID).is_ok()
            && std::env::var(dradis::venues::us::auth::ENV_SECRET_KEY).is_ok();
        if !us_creds_present {
            tracing::debug!("US retail venue skipped — POLYMARKET_US_KEY_ID / POLYMARKET_US_SECRET_KEY not set");
            dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
        }
        match dradis::venues::us::UsRetailVenue::connect(Arc::clone(&shared_http)).await {
            Ok(venue) => {
                let venue = Arc::new(venue);
                // [E130] `ctx.watch` lists and streams ladders on this client.
                dradis::venues::register_watch_venue(Arc::clone(&venue));
                // The venue's own settlement answers the shadow lane's questions.
                {
                    let v = Arc::clone(&venue);
                    dradis::venues::core::install_resolver(Arc::new(move |_cid: String, leg| {
                        let v = Arc::clone(&v);
                        Box::pin(async move { v.settlement_for_sports(leg.as_str()).await }) as dradis::venues::core::ResolverFuture
                    }));
                }
                use dradis::venues::core::Execution as _;
                match venue.collateral().await {
                    Ok(c)  => tracing::info!("✅ US retail venue connected — available margin ${:.2}", c),
                    Err(e) => tracing::warn!("⚠️ US retail connected but collateral query failed: {e}"),
                }
                let cancel = tokio_util::sync::CancellationToken::new();
                // Dedicated DB pool so the Control Tower shows the US venue under
                // the "us" asset selector (positions, portfolio P&L).
                if let Err(e) = dradis::helpers::db::init_shard(
                    dradis::venues::us::trader::US_ASSET,
                    "logs/us-sports-dradis.db",
                    dradis::venues::us::trader::US_VENUE,
                ).await {
                    tracing::warn!("⚠️ US DB pool init failed (dashboard disabled): {e}");
                }
                // A pool per wing so each squadron gets its own asset scope
                // (positions, P&L, viper status) in the dashboard.
                if let Err(e) = dradis::helpers::db::init_shard(
                    dradis::venues::us::trader::US_POLITICS_ASSET,
                    "logs/us-politics-dradis.db",
                    dradis::venues::us::trader::US_VENUE,
                ).await {
                    tracing::warn!("⚠️ US politics DB pool init failed (dashboard disabled): {e}");
                }
                if let Err(e) = dradis::helpers::db::init_shard(
                    dradis::venues::us::trader::US_CRYPTO_ASSET,
                    "logs/us-crypto-dradis.db",
                    dradis::venues::us::trader::US_VENUE,
                ).await {
                    tracing::warn!("⚠️ US crypto DB pool init failed (crypto wing dashboard disabled): {e}");
                }
                // GBoost plan-B training pipeline for the crypto wing's BTC markets,
                // trained from the hourly markets the wing records live (this venue
                // publishes no history) and stamped for this venue. Keyed `btc`: the
                // wing's `btc` pool alias routes the shadow record to its own shard.
                spawn_supervised("gboost-planb-pipeline", move || {
                    dradis::vipers::gboost_planb_train::run_pipeline("btc".to_string())
                });
                // Retire simulated positions left by an earlier session, on the
                // shards that actually hold them.
                //
                // The sweep near `init_session` iterates the env-derived asset list,
                // which on this venue is just `["us"]` — and `logs/us-dradis.db` is
                // the one shard nothing writes positions to. Every Polymarket US
                // squadron writes to a WING shard, and those are registered here,
                // after venue connect. Without this the restart half of the
                // ghost-row sweep was a no-op on this venue.
                for wing in [
                    dradis::venues::us::trader::US_ASSET,
                    dradis::venues::us::trader::US_POLITICS_ASSET,
                    dradis::venues::us::trader::US_CRYPTO_ASSET,
                ] {
                    if let Some(pool) = dradis::helpers::db::pool_for(wing) {
                        dradis::helpers::db::close_stale_ghost_positions(
                            &pool, dradis::helpers::db::current_session_id(),
                        ).await;
                    } else {
                        tracing::debug!("👻 Startup ghost sweep skipped for {wing}: no pool registered");
                    }
                }
                dradis::venues::us::trader::run_us_trader(
                    venue,
                    cag.clone(),
                    Arc::clone(&raptor_health_tx),
                    Arc::clone(&markets_tx),
                    Arc::clone(&process_heartbeat_secs),
                    cancel,
                ).await;
            }
            Err(e) => {
                tracing::warn!("⚠️ US retail venue connect failed (Control Tower still live): {e}");
                dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
            }
        }
    }

    // ── Kalshi bootstrap (Control Tower + venue probe; trader lands next) ────
    #[cfg(feature = "kalshi")]
    {
        tokio::spawn(dradis::api::server::run_api_server(
            Arc::clone(&config_tx),
            config_rx.clone(),
            markets_rx,
            raptor_health_rx,
            cag.clone(),
        ));

        match dradis::venues::kalshi::KalshiVenue::from_env() {
            Ok(venue) => {
                let venue = Arc::new(venue);
                // [E130] `ctx.watch` lists and streams ladders on this client.
                dradis::venues::register_watch_venue(Arc::clone(&venue));
                // The venue's own settlement answers the shadow lane's questions.
                {
                    let v = Arc::clone(&venue);
                    dradis::venues::core::install_resolver(Arc::new(move |_cid: String, leg| {
                        let v = Arc::clone(&v);
                        Box::pin(async move { v.settlement_resolution(leg.as_str()).await }) as dradis::venues::core::ResolverFuture
                    }));
                }
                use dradis::venues::core::Execution as _;
                match venue.collateral().await {
                    Ok(c)  => tracing::info!("✅ Kalshi venue connected — balance ${:.2}", c),
                    Err(e) => tracing::warn!("⚠️ Kalshi connected but balance query failed: {e}"),
                }
                // Dedicated DB pool so the Control Tower shows the Kalshi venue
                // under its own asset selector (positions, portfolio P&L).
                if let Err(e) = dradis::helpers::db::init_shard(
                    dradis::venues::kalshi::trader::KALSHI_ASSET,
                    "logs/kalshi-dradis.db",
                    dradis::venues::kalshi::trader::KALSHI_VENUE,
                ).await {
                    tracing::warn!("⚠️ Kalshi DB pool init failed (dashboard disabled): {e}");
                }
                // GBoost plan-B training pipeline for the BTC squadron. On this venue
                // it trains from the hourly markets the loop records live plus the
                // hours backfilled from Kalshi's public candlesticks, and stamps its
                // models for this venue, so a model can earn the live lane here on
                // its own record.
                spawn_supervised("gboost-planb-pipeline", move || {
                    dradis::vipers::gboost_planb_train::run_pipeline("btc".to_string())
                });
                let cancel = tokio_util::sync::CancellationToken::new();
                dradis::venues::kalshi::trader::run_kalshi_trader(
                    venue,
                    cag.clone(),
                    Arc::clone(&raptor_health_tx),
                    Arc::clone(&markets_tx),
                    Arc::clone(&process_heartbeat_secs),
                    cancel,
                ).await;
            }
            Err(e) => {
                tracing::warn!(
                    "⚠️ Kalshi venue init skipped (Control Tower still live): {e:#}. \
                     Set KALSHI_API_KEY_ID + KALSHI_PRIVATE_KEY_PATH (and KALSHI_DEMO=1 for paper trading)."
                );
                dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
            }
        }
        dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
    }

    // ── Intl CLOB bootstrap (self-custody EIP-712 over Polygon) ──────────────
    #[cfg(feature = "intl_clob")]
    {
    // ── A1: zero-credential graceful boot ────────────────────────────────────
    // AMI first-run: the box comes up with no keys. Instead of crashing (which
    // would take the Setup UI down with us), bring the Control Tower API up
    // with a zero Safe address and park — the operator completes the Setup
    // view, which persists secrets.env and calls POST /api/setup/restart.
    let intl_creds_present = env::var("POLYMARKET_PRIVATE_KEY").map(|v| !v.is_empty()).unwrap_or(false)
        && env::var("POLYGON_RPC_URL").map(|v| !v.is_empty()).unwrap_or(false);
    if !intl_creds_present {
        tracing::warn!(
            "⚠️ Intl venue credentials missing (POLYMARKET_PRIVATE_KEY / POLYGON_RPC_URL) — \
             engine idle; complete the Control Tower Setup view, then restart."
        );
        tokio::spawn(dradis::api::server::run_api_server(
            Arc::clone(&config_tx),
            config_rx.clone(),
            markets_rx,
            raptor_health_rx,
            alloy::primitives::Address::ZERO,
            cag.clone(),
        ));
        dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
        unreachable!();
    }
    let polygon_rpc_url = env::var("POLYGON_RPC_URL")
        .map_err(|_| anyhow::anyhow!("❌ POLYGON_RPC_URL not set in .env. Required for auto-settlement transactions. Use a paid RPC service like Helius (https://www.helius-rpc.com) or QuickNode. Example: POLYGON_RPC_URL=https://mainnet.helius-rpc.com/?api-key=YOUR_KEY"))?;

    // ── Connect the compile-time-selected execution venue ────────────────────
    // For `intl_clob` this loads the EOA signer, authenticates the CLOB client,
    // derives the Safe (maker) address, and seeds the order nonce from the API —
    // the bootstrap that previously lived inline here (see VENUE_ABSTRACTION.md).
    // The raw infra is re-exposed via accessors so the settlement provider,
    // RunArgs, and startup balance/cancel flows below stay unchanged.
    // Best-effort: a connect failure (bad key, CLOB outage) parks with the
    // Setup UI live — same recovery path as missing credentials.
    let venue = match IntlClobVenue::connect(Arc::clone(&shared_http)).await {
        Ok(v) => Arc::new(v),
        Err(e) => {
            tracing::error!(
                "❌ Intl venue connect failed ({e:#}) — engine idle; check credentials \
                 in the Control Tower Setup view, then restart."
            );
            tokio::spawn(dradis::api::server::run_api_server(
                Arc::clone(&config_tx),
                config_rx.clone(),
                markets_rx,
                raptor_health_rx,
                alloy::primitives::Address::ZERO,
                cag.clone(),
            ));
            dradis::helpers::watchdog::park_for_setup();
        std::future::pending::<()>().await;
            unreachable!();
        }
    };
    let signer         = venue.signer().clone();
    let eoa_address    = venue.eoa_address();
    let safe_address   = venue.safe_address();
    let trading_client = Arc::clone(venue.trading_client());
    let nonce_manager  = Arc::clone(venue.nonce_manager());

    let wallet_provider = ProviderBuilder::new()
        .with_nonce_management(alloy::providers::fillers::SimpleNonceManager::default())  // Auto-refresh nonce from chain; prevents "nonce too low" on auto-settle
        .wallet(signer.clone())
        .connect(&polygon_rpc_url)
        .await?;
    // Host only: the RPC URL carries the provider API key (Alchemy and Infura in
    // the path, Helius in the query), and this line is exactly what a customer
    // pastes into a support ticket.
    info!(
        "✅ CTF auto-settlement client ready (rpc={})",
        dradis::helpers::redact::redact_endpoint(&polygon_rpc_url),
    );


    // ── Spawn Control Tower API server ───────────────────────────────────────
    // Spawned here (after safe_address is derived) so it can be passed to
    // the /api/positions/sync endpoint for on-demand chain reconciliation.
    tokio::spawn(dradis::api::server::run_api_server(
        Arc::clone(&config_tx),
        config_rx.clone(),
        markets_rx,
        raptor_health_rx,
        safe_address,
        cag.clone(),
    ));

    let initial_nonce = nonce_manager.load(AtomicOrdering::SeqCst);
    info!(" Order nonce ready (Maker/Safe): {}", initial_nonce);

    let mut startup_balance = dec!(0);
    let mut balance_ever_read = false;
    for i in 1..=3 {
        info!(" Initializing portfolio balance (Attempt {}/3)...", i);
        let mut req = BalanceAllowanceRequest::default();
        req.asset_type = AssetType::Collateral;
        match trading_client.balance_allowance(req).await {
            Ok(resp) => {
                balance_ever_read = true;
                startup_balance = Decimal::from_str(&resp.balance.to_string()).unwrap_or(dec!(1)) / dec!(1_000_000);
                if startup_balance > dec!(0) { break; }
            },
            Err(e) => warn!("⚠️ Balance fetch failed: {:?}", e),
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    // Zero is ambiguous here in a way it is not elsewhere: it means either an
    // empty wallet or a balance that could not be read at all. Only the second
    // is a problem, and it is a bad one — session P&L is `total - starting`, so
    // a false zero baseline reports the entire balance as profit for the life of
    // the session, and the drawdown limit degrades to its $4 floor. Say which
    // one happened rather than printing "$0.00" for both.
    if !balance_ever_read {
        error!(
            "❌ Could not read the wallet balance after 3 attempts. Session P&L and the \
             drawdown limit are computed against this figure, so both will be wrong until \
             the next restart. Check venue connectivity before trusting any reported P&L."
        );
    }
    info!(" Starting portfolio value: ${:.2}", startup_balance);

    // ── Startup: cancel any GTC orders left over from the previous session ───
    // NEVER while simulating. This sweep predates the venue-neutral
    // `cancel_leftover_orders_at_startup` and was missed when that sweep gained
    // its ghost gate — the gate's comment assumed nothing but the engine trades
    // the self-custody intl wallet, which is not a safe assumption for a wallet
    // the operator also uses by hand. On 2026-09-01 at 21:52:13 a production
    // restart in GHOST mode ran this loop against the live wallet (five real
    // DELETE /cancel-all attempts, each answered 503 "cancels are disabled" —
    // the only reason nothing was touched). Simulating is a promise not to
    // touch the account; the ghost branch reports what is resting instead.
    if dradis::helpers::dynamic_config::ghosting_now() {
        dradis::helpers::balance::report_resting_orders_while_simulating(trading_client.as_ref()).await;
    } else {
        info!(" Cancelling any leftover open orders from previous session...");
        for i in 0..MAX_CANCEL_RETRIES {
            let delay = BASE_CANCEL_RETRY_DELAY_MS * (1 << i);
            match tokio::time::timeout(Duration::from_secs(8), trading_client.as_ref().cancel_all_orders()).await {
                Ok(Ok(_)) => { info!("✅ Startup cancel complete (attempt {}).", i + 1); break; }
                Ok(Err(e)) => {
                    warn!("⚠️ Startup cancel failed (attempt {}/{}): {}", i + 1, MAX_CANCEL_RETRIES, e);
                    if i < MAX_CANCEL_RETRIES - 1 { tokio::time::sleep(Duration::from_millis(delay)).await; }
                }
                Err(_) => {
                    warn!("⚠️ Startup cancel timed out (attempt {}/{})", i + 1, MAX_CANCEL_RETRIES);
                    if i < MAX_CANCEL_RETRIES - 1 { tokio::time::sleep(Duration::from_millis(delay)).await; }
                }
            }
        }
    }

    // [B184] Orders the last run left unsettled, before anything trades.
    dradis::venues::journal::load().await;

    // ── Graceful shutdown ────────────────────────────────────────────────────
    // Registered here because this is where the venue client is known good, and
    // because `Execution` has no cancel-all — the bulk cancel is an SDK call.
    // Without this, SIGTERM (what `docker stop` and systemd send) killed the
    // process mid-tick and left Maker quotes and TimeDecay GTC bids resting and
    // fillable with nothing running to manage a fill. See helpers::shutdown.
    {
        let client_for_shutdown = Arc::clone(&trading_client);
        dradis::helpers::shutdown::register(Box::new(move || {
            let client = Arc::clone(&client_for_shutdown);
            Box::pin(async move {
                // Ghost-gated at FIRE time, not registration time — the mode
                // can flip during the session, and what matters is whether the
                // engine is simulating at the moment SIGTERM arrives.
                if !dradis::squadron::cancel_all_orders_unless_simulating(client.as_ref()).await {
                    error!("❌ Shutdown: failed to cancel all resting orders — they may remain open on the book.");
                }
            })
        }));
    }
    dradis::helpers::shutdown::spawn_signal_handler();

    // ── Startup: sync open_positions DB with on-chain state (LIVE mode only) ──
    // NOTE: We intentionally do NOT call purge_all_live_open_positions here.
    //
    // The open_positions table is the authoritative source for strategy→token
    // assignments during reconcile_orphaned_positions.  Wiping it before
    // sync_open_positions_with_chain destroys the exact data needed to correctly
    // re-assign a restarted position to the strategy that opened it.
    //
    // purge_stale_open_positions (called inside sync_open_positions_with_chain)
    // already removes any rows whose tokens are no longer on-chain, which covers
    // all the crash/orphan cases the blanket purge was originally intended to handle.
    info!(" Syncing open_positions DB with on-chain holdings...");
    dradis::tasks::cleanup::sync_open_positions_with_chain(safe_address).await;

    // Venue income ledger ([E57]): rebates and rewards paid to the wallet
    // outside any trade, recorded from the venue's typed activity rows.
    spawn_supervised("venue-income-ledger", move || {
        dradis::tasks::venue_income::run_venue_income_ledger(safe_address)
    });

    // ── Phase 3f-6: Spawn one market loop per asset ──────────────────────────
    // Each asset gets its own:
    //   • Price + funding raptors   (different Binance WS symbols)
    //   • SessionState              (positions, PnL, collateral tracked independently)
    //   • run_market_loop task      (independent market bootstrap + patrol loop)
    //
    // Shared across all assets:
    //   • trading_client            (same Polymarket wallet)
    //   • nonce_manager             (CLOB order-signing nonce; AtomicU64 is thread-safe)
    //   • wallet_provider           (same Polygon RPC for auto-settlement)
    //   • cag                       (unified CAG registry — all squadrons visible in UI)
    //   • config_rx / markets_tx    (shared dynamic config + status broadcast)
    //   • process_heartbeat_secs    (process-level OS watchdog — ANY asset tick counts)
    //   • LLM Advisor               (ONE global loop reading all asset DBs — spawned after this loop)
    //
    // ⚠️  DB: Phase 3f-7 — each asset has its own SQLite pool initialized above.
    //     The pools are looked up by asset slug in patrol_impl / patrol_tasks
    //     via db::pool_for(&asset_lc) so secondary assets write to their own DB.
    info!("️  Asset fleet: [{}] ({} asset{})",
        assets.join(", ").to_uppercase(),
        assets.len(),
        if assets.len() == 1 { "" } else { "s" });

    let mut loop_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::with_capacity(assets.len());

    // Store first asset's session for LLM Advisor (P&L tracking reference)
    let mut primary_session: Option<SessionState> = None;

    // ── Sports Raptor (venue-neutral, observe-only) ───────────────────────────
    // A single shared instance regardless of asset — line movement is not a
    // per-crypto-asset signal. Its receiver is cloned cheaply into every
    // squadron's `SquadronRaptors`. Publishes telemetry under the "sports" key
    // and degrades to Default when ODDS_API_KEY is unset. Not consumed by Viper
    // sizing yet (telemetry observation phase, same status as the Tide Raptor).
    // Sports is spawned once before the venue blocks and shared; this section
    // used to start its own, which is why the feed was duplicated across venues
    // while Kalshi had none.

    for asset in assets.iter() {
        // ── Per-asset raptor signal feeds ─────────────────────────────────────
        let (oracle_tx, oracle_rx)     = watch::channel(dec!(0));
        let (velocity_tx, velocity_rx) = watch::channel((dec!(0), dec!(0), dec!(0)));
        let (funding_tx, funding_rx)   = watch::channel(dec!(0));
        let (drift_tx, drift_rx)       = watch::channel((dec!(0), dec!(0), dec!(0)));
        let (deriv_tx, deriv_rx)       =
            watch::channel(dradis::raptors::derivatives::DerivativesSnapshot::default());

        {
            let asset_c = asset.clone();
            let health = Arc::clone(&raptor_health_tx);
            spawn_supervised("price-raptor", move || {
                // The level is published in the venue's settlement currency:
                // dollars on Kalshi (CF Benchmarks) and Polymarket International
                // (Chainlink, since 2026-11-17 [B171]), the quote asset on
                // Polymarket US. See `venues::settlement_denomination`.
                dradis::raptors::price::run_price_raptor(
                    asset_c.clone(), dradis::venues::settlement_denomination(),
                    oracle_tx.clone(), velocity_tx.clone(), drift_tx.clone(),
                    Arc::clone(&health),
                )
            });
        }
        {
            let http = Arc::clone(&shared_http);
            let asset_c = asset.clone();
            let health = Arc::clone(&raptor_health_tx);
            spawn_supervised("funding-raptor", move || {
                dradis::raptors::funding::run_funding_raptor(
                    Arc::clone(&http), asset_c.clone(), funding_tx.clone(), Arc::clone(&health),
                )
            });
        }
        {
            let http = Arc::clone(&shared_http);
            let asset_c = asset.clone();
            let health = Arc::clone(&raptor_health_tx);
            spawn_supervised("derivatives-raptor", move || {
                dradis::raptors::derivatives::run_derivatives_raptor(
                    Arc::clone(&http), asset_c.clone(), deriv_tx.clone(), Arc::clone(&health),
                )
            });
        }

        // Tide Raptor — "Institutional Pulse" from spot-BTC-ETF premium. BTC-only
        // and singular: spawned for the btc asset, reusing its live oracle feed.
        // ETH/SOL squadrons get `tide: None`. Observe-only (not consumed by Vipers).
        //
        // Horizon Raptor shares the same Alpaca connection with Tide (free tier
        // allows only one concurrent connection per account). The shared quote map
        // holds all equity quotes (BTC ETFs + SPY/QQQ/UVXY).
        let (tide_rx, horizon_rx) = if asset == "btc" {
            // Create the shared quote map for both Tide and Horizon raptors
            let shared_quotes = dradis::raptors::tide::new_shared_quote_map();

            // Spawn Tide Raptor
            let (tide_tx, tide_rx) =
                watch::channel(dradis::raptors::tide::TideSnapshot::default());
            let oracle_rx_c = oracle_rx.clone();
            let health = Arc::clone(&raptor_health_tx);
            let quotes_for_tide = Arc::clone(&shared_quotes);
            spawn_supervised("tide-raptor", move || {
                dradis::raptors::tide::run_tide_raptor(
                    oracle_rx_c.clone(), tide_tx.clone(), Arc::clone(&health), Arc::clone(&quotes_for_tide),
                )
            });

            // Spawn Horizon Raptor (reads from same shared quote map)
            let (horizon_tx, horizon_rx) =
                watch::channel(dradis::raptors::horizon::HorizonSnapshot::default());
            let velocity_rx_c = velocity_rx.clone();
            let health = Arc::clone(&raptor_health_tx);
            let quotes_for_horizon = Arc::clone(&shared_quotes);
            spawn_supervised("horizon-raptor", move || {
                dradis::raptors::horizon::run_horizon_raptor(
                    Arc::clone(&quotes_for_horizon), velocity_rx_c.clone(), horizon_tx.clone(), Arc::clone(&health),
                )
            });

            (Some(tide_rx), Some(horizon_rx))
        } else {
            (None, None)
        };

        // GBoost plan-B training pipeline: BTC only (the model trades BTC hourly
        // markets) and this venue only (the public history it learns from is
        // Polymarket International's). It backfills, trains, validates and adopts
        // the model the GBoost viper serves; see `vipers::gboost_planb_train`.
        if asset == "btc" {
            let asset_c = asset.clone();
            spawn_supervised("gboost-planb-pipeline", move || {
                dradis::vipers::gboost_planb_train::run_pipeline(asset_c.clone())
            });
        }

        let raptor_signals = SquadronRaptors::full(oracle_rx, velocity_rx, drift_rx, funding_rx, deriv_rx, tide_rx, horizon_rx);

        // ── Per-asset session state ────────────────────────────────────────────
        // startup_balance is the real wallet balance at process start — used as
        // the starting-collateral reference for drawdown calculations per asset.
        // live_collateral is refreshed from the CLOB every ~60 s so strategies
        // gate on actual available balance regardless of how many assets are active.
        //
        // Step 1 (venue abstraction): SessionState now holds the execution venue
        // (formerly the trading_client/signer/nonce/http quartet) so the API can
        // execute manual "Return to Base" exits via authenticated orders.
        let asset_session = SessionState::new(
            startup_balance,
            asset.as_str(),
            Arc::clone(&venue),
        );

        // Register EVERY asset's session with the CAG so API handlers can
        // query per-asset data via ?asset= query params.
        cag.set_session(asset_session.clone());

        // Capture first asset's session as the primary reference for global LLM advisor P&L
        if primary_session.is_none() {
            primary_session = Some(asset_session.clone());
        }

        // ── Build RunArgs and spawn the market loop ───────────────────────────
        let loop_cancel = CancellationToken::new();
        let args = RunArgs {
            cag:            cag.clone(),
            trading_client: Arc::clone(&trading_client),
            shared_http:    Arc::clone(&shared_http),
            nonce_manager:  Arc::clone(&nonce_manager),
            signer:         signer.clone(),
            safe_address,
            eoa_address,
            wallet_provider: wallet_provider.clone(),
            crypto_filter:  asset.clone(),
            raptor_signals,
            session:        asset_session,
            markets_tx:     Arc::clone(&markets_tx),
            tg_token:              env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default(),
            tg_chat_id:            env::var("TELEGRAM_CHAT_ID").unwrap_or_default(),
            tw_api_key:            env::var("X_API_KEY").unwrap_or_default(),
            tw_api_secret:         env::var("X_API_SECRET").unwrap_or_default(),
            tw_access_token:       env::var("X_ACCESS_TOKEN").unwrap_or_default(),
            tw_access_token_secret: env::var("X_ACCESS_TOKEN_SECRET").unwrap_or_default(),
            // [E102] Each asset loop's own heartbeat (shown in /api/status);
            // the forwarder below carries the newest to the process watchdog.
            process_heartbeat_secs: dradis::helpers::rotation::register_loop(&format!("intl:{asset}")),
            cancel:         loop_cancel.clone(),
        };

        // Polymarket International settles through Gamma, keyed by condition id.
        // Installed once (the registry keeps the first); every asset loop shares it.
        {
            let http = Arc::clone(&shared_http);
            dradis::venues::core::install_resolver(Arc::new(move |cid: String, leg| {
                let http = Arc::clone(&http);
                Box::pin(async move {
                    let got = dradis::raptors::sports_ledger::settled_prices_for_market(&http, &cid, std::slice::from_ref(&leg.to_string())).await;
                    match got.get(leg.as_str()).copied().and_then(|p| rust_decimal::Decimal::try_from(p).ok()) {
                        Some(px) => dradis::venues::core::TokenResolution::Resolved(px),
                        None => dradis::venues::core::TokenResolution::Unknown,
                    }
                }) as dradis::venues::core::ResolverFuture
            }));
        }
        if loop_tasks.is_empty() {
            dradis::helpers::rotation::spawn_heartbeat_forwarder(Arc::clone(&process_heartbeat_secs), CancellationToken::new());
        }
        info!(" Spawning market loop for asset: {}", asset.to_uppercase());
        // [E102] A loop that ends (stand-down, cancellation) is no longer
        // tracked, so it is not reported as stuck.
        let loop_name = format!("intl:{asset}");
        let handle = tokio::spawn(async move {
            run_market_loop(args).await;
            dradis::helpers::rotation::retire_loop(&loop_name);
        });

        // Register the AbortHandle + cancel token with the CAG so stand_down_asset()
        // can gracefully exit or forcibly abort this loop at any time.
        // main.rs retains the JoinHandle for awaiting; the CAG holds the AbortHandle.
        cag.register_loop_task(asset, handle.abort_handle(), loop_cancel);
        loop_tasks.push(handle);
    }


    // ── Admiral Adama infrastructure for user-deployed squadrons ─────────────
    // Bundles ALL trading handles needed to spawn real squadrons. The processor
    // runs here in main.rs where we have access to the wallet_provider.
    if let Some(ref session) = primary_session {
        let adama_infra = Arc::new(dradis::cag::adama::AdamaInfrastructure {
            trading_client: Arc::clone(&trading_client),
            signer:         signer.clone(),
            nonce_manager:  Arc::clone(&nonce_manager),
            safe_address,
            eoa_address,
            shared_http:    Arc::clone(&shared_http),
            wallet_provider: wallet_provider.clone(),
            primary_asset:  primary_asset.clone(),
            cag:            cag.clone(),
            default_session: session.clone(),
            markets_tx:     Arc::clone(&markets_tx),
            tg_token:       env::var("TELEGRAM_BOT_TOKEN").unwrap_or_default(),
            tg_chat_id:     env::var("TELEGRAM_CHAT_ID").unwrap_or_default(),
            tw_api_key:     env::var("X_API_KEY").unwrap_or_default(),
            tw_api_secret:  env::var("X_API_SECRET").unwrap_or_default(),
            tw_access_token: env::var("X_ACCESS_TOKEN").unwrap_or_default(),
            tw_access_token_secret: env::var("X_ACCESS_TOKEN_SECRET").unwrap_or_default(),
            process_heartbeat_secs: Arc::clone(&process_heartbeat_secs),
        });
        
        // Drain the deployment queue with the SAME consumer Kalshi and
        // Polymarket US use, rather than intl's own parallel one.
        tokio::spawn(dradis::venues::deployment::run_deployment_processor(
            std::sync::Arc::new(dradis::cag::adama::IntlDeploymentRunner { infra: adama_infra }),
            cag.clone(),
            CancellationToken::new(),
        ));
        info!("✅ Admiral Adama processor started — user squadrons can now be deployed");
    }

    // Block until ALL market loops exit (expected: never — each loops forever).
    // The CAG owns AbortHandles for control; main.rs retains JoinHandles here
    // for awaiting.  If a loop task panics, log it and let the remaining assets
    // continue.  The OS-thread watchdog will restart the entire process if the
    // heartbeat goes silent for >300 s.
    for task in loop_tasks {
        if let Err(e) = task.await {
            tracing::error!("❌ Market loop task exited unexpectedly: {:?}", e);
        }
    }
    } // end intl_clob bootstrap block

    Ok(())
}


#[cfg(test)]
mod instance_lock_tests {
    use super::acquire_instance_lock;

    /// [B147] A second engine on the same data directory is refused while the
    /// first holds the lock, and starts once it has gone.
    #[test]
    fn a_second_engine_on_one_data_directory_is_refused() {
        let dir = std::env::temp_dir().join(format!("dradis-lock-test-{}", std::process::id()));
        let first = acquire_instance_lock(&dir).expect("the first engine takes the lock");
        let second = acquire_instance_lock(&dir).expect_err("a second engine is refused");
        assert!(second.contains("already running"), "{second}");
        drop(first);
        assert!(acquire_instance_lock(&dir).is_ok(), "free again once the first has gone");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
