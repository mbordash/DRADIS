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

//! GBoost plan B: the in-engine training pipeline (2026-09-13).
//!
//! Every DRADIS instance trains its own plan-B model from public data, so an operator
//! who starts from the Marketplace AMI with no files from anyone else ends up with a
//! model that was built, calibrated and validated on their own box, and kept current
//! there. Nothing in the pipeline is new science: it is the offline research harness
//! that produced the first production model (row building, walk-forward evaluation,
//! Platt calibration and export), ported so that the rows it trains on are built by the
//! same `build_features` the viper scores with.
//!
//! # What runs, and where
//!
//! One supervised tokio task per BTC asset (`run_pipeline`), spawned from `main.rs` on
//! the Polymarket International build only, because the markets plan B trades and the
//! public history it learns from are that venue's. The task loops every few minutes:
//!
//! 1. **Catch up the data store** (`logs/gboost_planb/{asset}/`). For every hourly
//!    window inside the training window that has resolved and has no record yet, it
//!    fetches the Gamma market (by slug), the data-api trade prints and the Data API
//!    one-minute price history of both tokens (hours the intl loop flew keep its own
//!    recorded book mids instead, [B172]), and writes one JSON record in
//!    the same shape the research fetcher wrote, so the reference scripts can read what
//!    the engine fetched. Binance one-minute bars come from the official data mirror by
//!    UTC day, and the settled funding history from fapi. Only Binance's official hosts
//!    are used: where fapi answers HTTP 451 (US addresses) there is no funding source,
//!    the rows carry no funding, the fit zeroes the column and stamps it, and the viper
//!    serves that model without a live rate; that viper cannot reach fapi either, so
//!    training and serving agree by construction. A fresh instance backfills the whole
//!    window this way; a running one picks up each hour's market once it has resolved,
//!    which is how the instance's own trading days join the training set. Network work
//!    is async and paced at about one request a second, because production's address
//!    also carries the engine's own data-API calls.
//! 2. **Train when due** (first cycle after the backfill completes, then every
//!    `gboost_planb_retrain_hours`, or at once when the operator changes the plan the
//!    labels are built for). Rows are built and the booster fit on a dedicated OS
//!    thread, never on the tokio runtime or its blocking pool, with at most two rayon
//!    threads and one on a two-core box. The fit runs inside the engine process, so it
//!    is bounded: the booster stops adding trees at `FIT_MEMORY_LIMIT_GB` of its own
//!    accounting, and a model that still serializes over `MODEL_FILE_MAX_BYTES` is
//!    refused rather than written (2026-10-15, three OOM kills in one night).
//!
//! # Validation and adoption
//!
//! The newest `gboost_planb_holdout_days` of markets are the test fold. The candidate
//! is fit on the older 80% of the markets before the fold, Platt-calibrated on the
//! newest 20%, with the harness's 3,600 s purge before both the calibration slice and
//! the fold, and then scored on the fold exactly as the harness scored its folds: the
//! trade rule takes the first minute per market and side whose calibrated probability
//! clears break-even plus the margin, and the fold's return per trade, win rate,
//! market bootstrap and log-loss skill are computed. The gate refuses a candidate with
//! too few trees, no log-loss skill over the base rate, too few trades, a mean return at
//! or below zero, or a win rate under the bar. The model already serving is scored on
//! the same fold with the same rule, and the candidate replaces it only when it does at
//! least as well there; a serving model whose stamped training range overlaps the fold
//! is scored anyway and the overlap is reported, which can only favor the incumbent.
//! The adopted artifact is the validated one, not a refit on all data, so what trades
//! is exactly what passed. It is written with its metadata beside the serving file and
//! renamed into place, so the viper's mtime hot-reload sees a whole file or nothing.
//! The replaced model is kept as `archive/incumbent.json`.
//!
//! Every cycle writes a report under `reports/`, the newest also to `status.json`, and
//! the GBoost card reads the pipeline's one-line status through the viper.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, TimeZone, Utc};
use perpetual::booster::config::BoosterIO;
use perpetual::objective::Objective;
use perpetual::{Matrix, PerpetualBooster};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::helpers::dynamic_config::DynamicConfig;
use crate::vipers::gboost_planb::{
    break_even, build_features, calibrate, load_model, model_path, residual_base_of, residual_probability, Bar, DecisionInputs, MidBase, ModelForm, PlanBModel,
    FEATURE_NAMES, MID_COLUMN, N_FEATURES, TRAINED_FORM, TRAINED_VENUE,
};

// ── Mechanism constants (not risk appetite, so not profile constants) ────────

/// Purge between a training market's close and the calibration slice or the test fold,
/// at least the label horizon, as the harness used.
const PURGE_SECS: i64 = 3600;
/// Share of the pre-fold markets (newest first) that fit the Platt calibration.
const CAL_FRACTION: f64 = 0.20;
/// The harness's booster settings that are not tunable: bins, iteration cap.
const MAX_BIN: u16 = 63;
const ITERATION_LIMIT: usize = 1000;
/// A fit that has not converged in this long stops where it is rather than holding a
/// small box's CPU indefinitely.
const TRAIN_TIMEOUT_SECS: f32 = 1800.0;
/// Fewest rows each slice needs before a fit or a score is meaningful (harness values).
const MIN_FIT_ROWS: usize = 500;
const MIN_CAL_ROWS: usize = 100;
const MIN_TEST_ROWS: usize = 50;
/// Fewest trees a candidate may have; the viper's loader refuses less too.
const STRUCTURAL_MIN_TREES: usize = 5;
/// Market bootstrap resamples for the return interval.
pub(crate) const BOOTSTRAP_RESAMPLES: usize = 400;

/// Seconds a taker print counts as evidence of the entry price, before the
/// decision minute under [`EntryRule::LastBefore`] and after it under
/// [`EntryRule::FirstAfter`].
const ENTRY_PRINT_SECS: i64 = 20;
/// Latest an entry may be under [`EntryRule::FirstAfter`]: past this the viper
/// would have abandoned the minute (`DECISION_STALE_SECS`), so a row entered
/// later describes a trade it could not have taken.
const ENTRY_LATEST_SECS: i64 = 60;
/// Half the measured spread: the ask is never below mid plus this.
const HALF_SPREAD: f64 = 0.005;
/// Shares a print must carry to lift a resting take-profit (`orderMinSize`).
const MIN_PRINT_SHARES: f64 = 5.0;
/// A price-history point older than this is not a usable mid.
const MID_STALE_SECS: i64 = 180;
/// A recorded ask this close before the decision minute is the ask at the minute:
/// a candle closing at it, or the recorder's last tick before it.
const ENTRY_QUOTE_LOOKBACK_SECS: i64 = 10;
/// Price-history points each side needs before a market is used.
const MIN_HIST_POINTS: usize = 20;
/// The floor for a live-recorded hour: its gaps are minutes with no two-sided
/// book, not a dead market, and the row builder skips those minutes itself.
pub const MIN_RECORDED_HIST_POINTS: usize = 5;
/// Tape pages fetched per market (the harness cap).
const TAPE_PAGE: usize = 1000;
/// Pages of `TAPE_PAGE` read per market (v1's offset cap of 9000 was ten pages).
const TAPE_MAX_PAGES: usize = 10;
/// Pause after every public API call (about one request a second), and the first
/// backoff after a 429. Production's address also carries the engine's own data-API
/// position checks, which saw a 429 at startup on 2026-09-13.
const REQUEST_PAUSE_MS: u64 = 1000;
const BACKOFF_BASE_SECS: u64 = 2;
const HTTP_ATTEMPTS: u32 = 5;
const HTTP_TIMEOUT_SECS: u64 = 30;
/// A market is fetched only once this long has passed since its close, so Gamma has
/// had time to publish the resolution; one still unresolved after `UNRESOLVED_GIVE_UP`
/// is stored as it is and skipped by the builder.
const RESOLUTION_GRACE_SECS: i64 = 900;
const UNRESOLVED_GIVE_UP_SECS: i64 = 6 * 3600;
/// How often the loop looks for newly resolved markets.
const CATCHUP_INTERVAL_SECS: u64 = 300;
/// How soon a cycle that found too little data is tried again (one hour: the store
/// grows one market an hour, and the cycle returns before any fit).
const INSUFFICIENT_DATA_RETRY_SECS: i64 = 3600;
/// Records older than the window by this much are pruned.
const PRUNE_SLACK_SECS: i64 = 7 * 86400;
/// Days of bars kept before the first market (features need an hour, rounding needs a day).
const KLINE_LEAD_DAYS: i64 = 1;

const USER_AGENT: &str = "Mozilla/5.0 (compatible; dradis-engine/1.0)";
const GAMMA: &str = "https://gamma-api.polymarket.com";
/// Spot kline hosts, in order: Binance's official public data mirror answers
/// everywhere; the main host does not answer from the US (HTTP 451).
const KLINE_HOSTS: [&str; 2] = ["https://data-api.binance.vision", "https://api.binance.com"];
/// The only official source of settled funding rates. It answers 451 from the US, and
/// the public archive (`data.binance.vision`) publishes funding by closed month only,
/// which would give past months a rate and the current month none: a model trained on
/// that would need a live rate the same instance cannot fetch. So no archive, no
/// unofficial host: an instance fapi refuses trains and serves without funding.
const FUNDING_HOSTS: [&str; 1] = ["https://fapi.binance.com"];
/// Free memory a training run must find before it starts. The fit runs inside the
/// engine process, so an allocation the machine cannot serve gets the engine killed,
/// not just the fit. The reference fit (66,328 rows, budget 2.0, 2 threads) peaked at
/// 1.16 GB RSS; on a 2 vCPU instance the estimate is 1.5 to 2 GB, so the gate asks
/// for the upper figure. This is headroom, not machine size: a nominal 4 GB instance
/// reports 3.7 GB total after kernel reservations and, with the engine, Control Tower
/// and proxy running, about 3.0 GB available (production t3.medium, 2026-09-13),
/// which is room for a fit. A 2 GB instance has about 1.1 GB available and is not.
/// This gate only decides whether a fit may start; `FIT_MEMORY_LIMIT_GB` bounds how
/// far it may go.
const TRAIN_MIN_FREE_MEMORY_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Below this much total memory the machine can never make the room above beside the
/// engine's own ~0.8 GB, whatever else it stops, so the refusal recommends a larger
/// instance. Above it the machine is big enough and something else is using the
/// memory, so the refusal says that instead of naming an instance type it would
/// itself refuse. A t3.medium reports 3.7 GB, a t3.small 1.9 GB.
const TRAIN_MIN_TOTAL_MEMORY_BYTES: u64 = 3 * 1024 * 1024 * 1024;
/// The memory bound, in GB, the booster is given for one fit (`set_memory_limit`).
/// The booster stops adding trees once its own estimate of the histogram arena plus
/// the ensemble passes 90% of this. Without it a fit is bounded only by the iteration
/// cap and the timeout, and a fit whose stop criterion never fires grows until the
/// kernel kills the engine: on 2026-10-15 three cycles in a row reached 3.3 GB
/// resident on a 3.8 GB instance and were OOM-killed about 13 minutes in, and the
/// replay of that fit ran to 931 trees and a 2.0 GB model file.
///
/// The bound is set by what the engine can carry, not by what the fit could hold: the
/// model file is read back at every squadron start and in every training cycle (as
/// the incumbent), and a loaded model stays resident at about 1.6 times its file.
/// Calibrated on the 2026-10-15 replay (122k fit rows, budget 2): 1.17 GB gave 421
/// trees and a 471 MB file, 0.6 GB gave 336 trees and a 287 MB file, both stopped by
/// the bound; at 0.5 GB the smaller histogram arena caps the nodes a tree may grow,
/// and the fit then found its own stop at 233 trees and a 169 MB file with a 0.13 GB
/// peak over the rows, the size class of the models that have served so far (the
/// 2026-10-12 production model is 178 trees and 148 MB). The free-memory gate
/// (`TRAIN_MIN_FREE_MEMORY_BYTES`) decides whether a fit may start; this bounds how
/// far it may go.
const FIT_MEMORY_LIMIT_GB: f32 = 0.5;
/// A model whose file is larger than this is not written or served: at 1.6 times its
/// file resident it would hold about 0.65 GB of a 4 GB instance for good, and the
/// trainer carries two of them (serving and candidate) while it compares. The booster's
/// bound above keeps a fit well under this; the check is the last line, independent of
/// the booster's own memory accounting.
const MODEL_FILE_MAX_BYTES: usize = 400_000_000;

/// Why a fitted model may not be written, or `None` when it may.
pub fn model_size_refusal(file_bytes: usize) -> Option<String> {
    (file_bytes > MODEL_FILE_MAX_BYTES).then(|| format!(
        "model serializes to {:.0} MB, over the {:.0} MB the engine can carry; the fit's memory bound ({FIT_MEMORY_LIMIT_GB} GB) should have stopped it sooner",
        file_bytes as f64 / 1e6, MODEL_FILE_MAX_BYTES as f64 / 1e6,
    ))
}

// ── Data store ───────────────────────────────────────────────────────────────

/// One market's raw inputs, in the shape the research fetcher wrote them so the
/// reference builder can read engine-fetched records.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Print {
    pub ts: i64,
    pub side: String,
    pub o: u8,
    pub p: f64,
    pub s: f64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct HistPoint {
    pub t: i64,
    pub p: f64,
    /// The side's ask at `t`, where the record carries one: a venue's quote
    /// history, or a recorder that samples the book's asks. Absent in older
    /// records, whose rows take the mid plus `HALF_SPREAD` instead, half a cent
    /// where Kalshi's hourly books in the band were 2 to 6 cents wide.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub a: Option<f64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct MarketRecord {
    pub slug: String,
    #[serde(default)]
    pub missing: bool,
    #[serde(default)]
    pub window_start: String,
    #[serde(default, rename = "conditionId")]
    pub condition_id: Option<String>,
    #[serde(default)]
    pub tokens: Vec<String>,
    #[serde(default, rename = "outcomePrices")]
    pub outcome_prices: Option<String>,
    #[serde(default)]
    pub closed: Option<bool>,
    #[serde(default, rename = "endDate")]
    pub end_date: Option<String>,
    #[serde(default)]
    pub tape: Vec<Print>,
    #[serde(default)]
    pub hist: HashMap<String, Vec<HistPoint>>,
    /// The market's own strike, when the venue publishes one (a Kalshi ladder
    /// level). Absent on Polymarket's Up or Down markets, whose strike is the
    /// window's opening bar, which the row builder then uses.
    #[serde(default)]
    pub strike: Option<f64>,
    /// Written live by a venue loop's recorder (`gboost_planb_record`) rather than
    /// fetched from public history. Such a record may carry no tape when the venue
    /// publishes no prints (Polymarket US); its rows then take their entry from the
    /// first mid after the decision minute plus half a spread, the fetched rows' own
    /// fallback. A FETCHED record with no tape is a dead market and builds nothing.
    #[serde(default)]
    pub recorded_live: bool,
    /// A live-recorded record the pipeline has already asked the venue's quotes
    /// for (`merge_quotes`), whether or not any matched, so it is not asked again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub quotes_checked: bool,
}

impl MarketRecord {
    /// Whether the record carries the asks themselves (`HistPoint::a`), as a
    /// venue's quote history or a quote-sampling recorder writes them. Such a
    /// record needs no tape to build rows: the ask is the entry.
    pub fn has_quotes(&self) -> bool {
        self.hist.values().any(|h| h.iter().any(|p| p.a.is_some()))
    }

    /// `Some(up_won)` when Gamma has published a 0/1 resolution.
    pub fn up_won(&self) -> Option<bool> {
        let raw = self.outcome_prices.as_deref()?;
        let prices: Vec<String> = serde_json::from_str(raw).ok()?;
        let set: HashSet<&str> = prices.iter().map(String::as_str).collect();
        if set.len() != 2 || !set.contains("0") || !set.contains("1") {
            return None;
        }
        Some(prices[0] == "1")
    }
}

/// Where one asset's pipeline keeps its data and artifacts.
#[derive(Clone, Debug)]
pub struct DataDir {
    pub root: PathBuf,
}

impl DataDir {
    /// The store for `asset` on this build's venue.
    ///
    /// Polymarket International keeps the original path, which is also where an
    /// instance's migrated history lives. A venue that records its own markets
    /// gets a directory of its own under its ledger name, so its rows are that
    /// venue's books and settlements and nothing else: an instance that moved
    /// from Polymarket to Kalshi carries months of Polymarket records, and a
    /// "Kalshi-trained" model must not be fitted on them.
    pub fn new(asset: &str) -> Self {
        let asset = asset.to_ascii_lowercase();
        let root = if has_public_history() {
            format!("logs/gboost_planb/{asset}")
        } else {
            format!("logs/gboost_planb/{}/{asset}", crate::venues::ledger_venue())
        };
        Self { root: PathBuf::from(root) }
    }
    /// A store at an explicit path, for reading one that was copied off an
    /// instance rather than the one this process writes.
    pub fn at(root: PathBuf) -> Self { Self { root } }
    pub fn markets(&self) -> PathBuf { self.root.join("markets") }
    pub fn market(&self, w: i64) -> PathBuf { self.markets().join(format!("{w}.json")) }
    pub fn klines(&self) -> PathBuf { self.root.join("klines") }
    pub fn kline_day(&self, day: chrono::NaiveDate) -> PathBuf { self.klines().join(format!("{day}.json")) }
    pub fn funding(&self) -> PathBuf { self.root.join("funding.json") }
    /// Binance futures metrics (open interest, taker buy/sell ratio) by UTC day, from
    /// the `data.binance.vision` daily archive, plus the live tail from `fapi`.
    pub fn metrics(&self) -> PathBuf { self.root.join("metrics") }
    pub fn metrics_day(&self, day: chrono::NaiveDate) -> PathBuf { self.metrics().join(format!("{day}.json")) }
    pub fn metrics_live(&self) -> PathBuf { self.metrics().join("live.json") }
    pub fn candidate(&self) -> PathBuf { self.root.join("candidate.json") }
    pub fn archive(&self) -> PathBuf { self.root.join("archive").join("incumbent.json") }
    /// Where a specific outgoing model is kept.
    ///
    /// One slot was enough while only gate-passing models were ever served, which
    /// made replacement rare. Under shadow-first the serving slot turns over on
    /// any cycle where a failed candidate merely scores no worse than the failed
    /// model in service, so a single slot would let a string of shadow models
    /// overwrite the last model that actually cleared the gate — the one model on
    /// the box with a real-money license and the one worth being able to go back
    /// to. Versioned, nothing is lost.
    pub fn archive_version(&self, version: &str) -> PathBuf {
        let safe: String = version.chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
            .collect();
        self.root.join("archive").join(format!("{safe}.json"))
    }
    pub fn reports(&self) -> PathBuf { self.root.join("reports") }
    pub fn status(&self) -> PathBuf { self.root.join("status.json") }
}

/// Atomic write: the bytes go to `<path>.tmp` in the same directory, are synced, and
/// the temp file is renamed over the target, so a reader (the viper's hot-reload, a
/// restart mid-write) sees the old file or the whole new one and never a prefix.
pub fn write_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)?;
        }
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

fn write_json_atomically<T: Serialize>(path: &Path, value: &T) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(value).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    write_atomically(path, &bytes)
}

pub(crate) fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, String> {
    let bytes = std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("{}: {e}", path.display()))
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
struct KlineDay {
    day: String,
    complete: bool,
    /// `[open_s, open, high, low, close]`
    bars: Vec<[f64; 5]>,
    /// Currency of the bars: `"usdt"` (Binance's quote asset) or `"usd"`
    /// (restated through USDC/USDT, `gboost_planb::bars_to_usd`). Files written
    /// before 2026-10-18 have no field and are USDT.
    #[serde(default)]
    denomination: String,
}

/// The tag the venue's kline days must carry (`venues::settlement_denomination`).
pub fn expected_kline_denomination() -> &'static str {
    kline_denomination_tag(crate::venues::settlement_denomination())
}

/// The store's tag for a denomination.
pub fn kline_denomination_tag(d: crate::raptors::price::MarkDenomination) -> &'static str {
    match d {
        crate::raptors::price::MarkDenomination::QuoteAsset => "usdt",
        crate::raptors::price::MarkDenomination::Usd => "usd",
    }
}

/// Is a stored day in the currency this venue trains in? A missing tag is USDT.
fn kline_day_matches(d: &KlineDay, expected: &str) -> bool {
    let have = if d.denomination.is_empty() { "usdt" } else { d.denomination.as_str() };
    have == expected
}

/// Every 1-minute close in an asset's kline store, keyed by bar open time.
///
/// FairValue borrows this to fit its hour-of-day σ profile
/// (`helpers::sigma_profile`). The store belongs to this pipeline and is kept
/// current by its catch-up fetch, so the dependency is real and one-way: the
/// profile reads what the trainer already downloads.
pub fn read_kline_closes(dir: &DataDir) -> HashMap<i64, f64> {
    let mut out = HashMap::new();
    if let Ok(entries) = std::fs::read_dir(dir.klines()) {
        for e in entries.flatten() {
            if let Ok(day) = read_json::<KlineDay>(&e.path()) {
                // Deliberately NOT filtered by `denomination`: the σ profile is
                // built from minute-to-minute returns, where a 13 bp step at one
                // day boundary between a USDT day and a USD day is a single
                // outlier, while filtering would leave the profile with almost
                // no days on the deploy day a Kalshi store is being restated
                // (it is rebuilt once a day) and FairValue without its
                // event-hour σ inflation until the next rebuild.
                for b in bars_from_day(&day) { out.insert(b.open_s, b.close); }
            }
        }
    }
    out
}

fn bars_from_day(d: &KlineDay) -> impl Iterator<Item = Bar> + '_ {
    d.bars.iter().map(|b| Bar { open_s: b[0] as i64, open: b[1], high: b[2], low: b[3], close: b[4] })
}

/// One UTC day of Binance futures metrics, in the live API's stamp convention.
///
/// From `https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/
/// BTCUSDT-metrics-{day}.zip`: a zip of one CSV with 5-minute rows of
/// `create_time, symbol, sum_open_interest, ..., sum_taker_long_short_vol_ratio`.
/// The archive is the only source of these series beyond `fapi`'s 30-day retention,
/// it is served to US addresses that `fapi` refuses, and check 3 of the 2026-09-12
/// pre-registration matched it to the API (open interest exactly with the stamp
/// shifted +300 s, the taker ratio within 0.24% at offset 0). A day is published
/// the day after, so the newest day always comes from `fapi` (`metrics_live`).
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
struct MetricsDay {
    day: String,
    /// `(api_stamp_secs, sumOpenInterest)`, oldest first.
    oi: Vec<(i64, f64)>,
    /// `(api_stamp_secs, buySellRatio)`, oldest first.
    tlsr: Vec<(i64, f64)>,
}

/// The two series from one archive CSV, in the API's stamps: the open-interest
/// stamp is `create_time + OI_ARCHIVE_STAMP_SHIFT_SECS`, the taker ratio's is
/// `create_time` itself (check 3). Rows that do not parse are skipped.
pub fn parse_metrics_csv(text: &str) -> (Vec<(i64, f64)>, Vec<(i64, f64)>) {
    use crate::vipers::gboost_planb::OI_ARCHIVE_STAMP_SHIFT_SECS;
    let mut lines = text.lines();
    let Some(header) = lines.next() else { return (Vec::new(), Vec::new()) };
    let cols: Vec<&str> = header.split(',').map(str::trim).collect();
    let col = |name: &str| cols.iter().position(|c| *c == name);
    let (Some(it), Some(ioi), Some(itl)) = (col("create_time"), col("sum_open_interest"), col("sum_taker_long_short_vol_ratio")) else {
        return (Vec::new(), Vec::new());
    };
    let (mut oi, mut tl) = (Vec::new(), Vec::new());
    for line in lines {
        let f: Vec<&str> = line.split(',').map(str::trim).collect();
        let Some(ts) = f.get(it).and_then(|v| chrono::NaiveDateTime::parse_from_str(v, "%Y-%m-%d %H:%M:%S").ok()) else { continue };
        let t = ts.and_utc().timestamp();
        if let Some(x) = f.get(ioi).and_then(|v| v.parse::<f64>().ok()) { oi.push((t + OI_ARCHIVE_STAMP_SHIFT_SECS, x)); }
        if let Some(x) = f.get(itl).and_then(|v| v.parse::<f64>().ok()) { tl.push((t, x)); }
    }
    for v in [&mut oi, &mut tl] {
        v.sort_by_key(|x| x.0);
        v.dedup_by_key(|x| x.0);
    }
    (oi, tl)
}

/// The bytes of the first entry of a zip archive that stores one file, as the
/// Binance archives do. Reads the local file header only (signature, method, name
/// and extra lengths) and inflates with `flate2`; a `zip` dependency is not needed
/// for a single stored-or-deflated entry.
pub fn unzip_single_entry(bytes: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read as _;
    if bytes.len() < 30 || bytes[0..4] != [0x50, 0x4b, 0x03, 0x04] {
        return Err("not a zip local file header".to_string());
    }
    let u16_at = |i: usize| u16::from_le_bytes([bytes[i], bytes[i + 1]]) as usize;
    let u32_at = |i: usize| u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize;
    let method = u16_at(8);
    let (csize, usize_) = (u32_at(18), u32_at(22));
    let start = 30 + u16_at(26) + u16_at(28);
    if start > bytes.len() { return Err("truncated zip header".to_string()); }
    match method {
        0 => bytes.get(start..start + usize_).map(|b| b.to_vec()).ok_or_else(|| "truncated stored entry".to_string()),
        8 => {
            // With a data descriptor (flag bit 3) the sizes are zero here; the
            // decoder stops at the end of the deflate stream either way.
            let end = if csize > 0 { (start + csize).min(bytes.len()) } else { bytes.len() };
            let mut out = Vec::with_capacity(usize_.max(1024));
            flate2::read::DeflateDecoder::new(&bytes[start..end])
                .read_to_end(&mut out)
                .map_err(|e| format!("inflate: {e}"))?;
            Ok(out)
        }
        m => Err(format!("unsupported zip compression method {m}")),
    }
}

// ── Market slugs and windows ─────────────────────────────────────────────────

/// Gamma slug of the BTC hourly market opening at `w`, year included: without the year
/// Gamma answers with the 2025 market of the same name.
pub fn slug_for(w: i64) -> String {
    // One slug format for the whole engine: live discovery builds the same
    // string in `helpers::time`, so a format drift there would show up in the
    // test below rather than only in a training fetch.
    crate::helpers::time::hourly_market_slug("btc", Utc.timestamp_opt(w, 0).single().unwrap_or_default())
        .unwrap_or_default()
}

fn floor_hour(t: i64) -> i64 { t.div_euclid(3600) * 3600 }

fn utc_day(t: i64) -> chrono::NaiveDate {
    Utc.timestamp_opt(t, 0).single().unwrap_or_default().date_naive()
}

fn rfc3339(t: i64) -> String {
    Utc.timestamp_opt(t, 0).single().map(|d| d.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)).unwrap_or_default()
}

// ── Row builder: the harness's `build_holdout.py`, on the viper's feature code ──

/// Which price a labeled trade is bought at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryRule {
    // The stamp written on a model file and compared before serving lives in
    // `stamp()` below; a file without it predates [B47] and reads as `e1`.
    /// The reference harness's rule: the most recent print-implied ask in the 20 s
    /// BEFORE the minute, else the last price-history sample plus half a spread.
    ///
    /// Kept because the fixture rows in `testdata/gboost_planb_rows.json` come from
    /// that harness, and reproducing them is what proves the engine's builder and
    /// the research code agree. It is not what production trains on: with no print
    /// (64% of eligible rows) it buys at a mid a median 53 s old, from before the
    /// move the decision reacts to, and in the store that unobtainable price was the
    /// only profitable sub-population ([B47]).
    LastBefore,
    /// The first price the market actually showed at or after the minute: a print
    /// within 20 s, else the first price-history sample plus half a spread, and
    /// only while a live decision could still have acted. The exit simulation
    /// starts from that moment.
    ///
    /// The reference harness has not been ported to this rule, so the fixture test
    /// cross-checks `LastBefore` only; this rule's evidence is its unit test and
    /// the store censuses recorded in [B47].
    FirstAfter,
}

impl EntryRule {
    /// The token stamped on a model file and compared by `plan_mismatch`.
    pub fn stamp(&self) -> &'static str {
        match self { EntryRule::LastBefore => "e1", EntryRule::FirstAfter => "e2" }
    }
}

/// The plan the labels are built for, from the squadron's knobs.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// Defaults to the old rule when absent, so a report written before [B47]
    /// reads as what it was, and `plan_changed` sees the transition and retrains.
    #[serde(default = "entry_rule_before_b47")]
    pub entry: EntryRule,
    pub tp: f64,
    pub sl: f64,
    pub tp_ceiling: f64,
    pub lo: f64,
    pub hi: f64,
    pub fee: f64,
    pub margin: f64,
    pub first_minute: i64,
    pub last_minute: i64,
    /// The exit the labels assume: `false` is the gates plan (resting take-profit,
    /// taker stop, else settle), `true` holds every entry to settlement, so the
    /// label is "did this side win" and the return is the payout less the ask
    /// and the entry fee. From `gboost_planb_exit_posture`: settlement maps to
    /// `true`; gates and split map to `false`, because a split instance is an
    /// A/B of exits over the same entries and its model is judged on the gates
    /// arm, as it always was. Absent on a report written before the posture
    /// joined the plan, which reads as gates: that is what those labels were,
    /// and `plan_changed` then sees the transition on a settlement instance and
    /// retrains ([B46], second half).
    #[serde(default)]
    pub hold: bool,
    /// [E120] The side entry margin (`gboost_planb_side_margin`): positive, YES
    /// must clear break-even plus the margin plus this; negative, NO must clear
    /// |value| more. Part of the plan because the holdout gate measures the
    /// rule mask under it, as it does under the margin: moving it retrains at
    /// once, and an adopted candidate starts a fresh shadow record. Not in the
    /// stamp, like the margin: it changes which rows the rule takes, not what
    /// the labels mean. Absent on a report written before it existed, which
    /// reads as 0 and matches a fresh instance's default, so no retrain fires on
    /// the upgrade.
    #[serde(default)]
    pub side_margin: f64,
}

fn entry_rule_before_b47() -> EntryRule { EntryRule::LastBefore }

impl Plan {
    pub fn from_config(dc: &DynamicConfig, fee: f64) -> Self {
        let f = |d: rust_decimal::Decimal| d.to_f64().unwrap_or(0.0);
        Self {
            entry: EntryRule::FirstAfter,
            tp: f(dc.gboost_planb_take_profit_pct),
            sl: f(dc.gboost_planb_stop_loss_pct),
            tp_ceiling: f(dc.gboost_planb_tp_ceiling),
            lo: f(dc.gboost_planb_min_ask),
            hi: f(dc.gboost_planb_max_ask),
            fee,
            margin: f(dc.gboost_planb_margin),
            side_margin: f(dc.gboost_planb_side_margin),
            first_minute: dc.gboost_planb_first_minute,
            last_minute: dc.gboost_planb_last_minute,
            hold: crate::vipers::gboost_planb::ExitPosture::from_i64(dc.gboost_planb_exit_posture)
                == crate::vipers::gboost_planb::ExitPosture::Settlement,
        }
    }
    /// The plan as stamped on a model file, and as the viper compares it.
    ///
    /// Carries the label generation, so a model trained on the old entry price is
    /// refused rather than served: `e1` bought at a stale mid the book never
    /// showed, `e2` buys at the first observable price at or after the decision
    /// minute ([B47]). A settlement plan carries `_hold`; a gates plan keeps the
    /// stamp it always had, so a model trained before the posture joined the
    /// plan still matches a gates instance and is not retrained for nothing.
    pub fn label(&self) -> String {
        let base = format!("tp{:.4}_sl{:.4}_band{:.4}-{:.4}_{}", self.tp, self.sl, self.lo, self.hi, self.entry.stamp());
        if self.hold { format!("{base}_hold") } else { base }
    }
    /// The posture word stamped on a model file (`plan_posture`) and compared by
    /// `plan_mismatch`.
    pub fn posture_stamp(&self) -> &'static str {
        if self.hold { "settlement" } else { "gates" }
    }
    /// The calibrated probability at which an entry at `ask` breaks even under
    /// this plan's exit. Under the gates plan that is the take-profit, stop and
    /// fee arithmetic of `break_even`; held to settlement the payout is one
    /// dollar or nothing, so the bar is the ask plus the entry fee, per dollar
    /// of payout. The margin sits on top of this in both cases.
    pub fn break_even(&self, ask: f64) -> f64 {
        if self.hold {
            crate::vipers::gboost_planb::settlement_break_even(ask, self.fee)
        } else {
            break_even(ask, self.tp, self.sl, self.fee, self.tp_ceiling)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExitKind {
    Tp,
    Sl,
    Settle,
}

/// One (market, decision minute, side) training row.
#[derive(Clone, Debug)]
pub struct TrainingRow {
    pub w: i64,
    pub k: i64,
    pub side: usize,
    pub ask: f64,
    pub features: [f64; N_FEATURES],
    pub y: bool,
    pub ret: f64,
    pub exit: ExitKind,
    pub exit_t: i64,
    pub elig: bool,
}

pub(crate) fn fee_per_share(fee: f64, p: f64) -> f64 {
    if p > 0.0 && p < 1.0 { fee * p * (1.0 - p) } else { 0.0 }
}

pub(crate) fn ceil_tick(p: f64) -> f64 { (p / 0.01 - 1e-9).ceil() * 0.01 }

/// The last value at or before `t` in a series sorted by time.
fn last_at<T: Copy>(series: &[(i64, T)], t: i64) -> Option<(usize, T)> {
    let i = series.partition_point(|(ts, _)| *ts <= t);
    if i == 0 { None } else { Some((i - 1, series[i - 1].1)) }
}

/// A side's mid at `t` from a one-minute series (a record's history, or the live
/// viper's own book samples), sorted by time: the last point at or before `t`, or `None` when that
/// point is more than `MID_STALE_SECS` old.
///
/// The ONE definition of the model's market price, used by the training rows and
/// by the live viper alike ([B46]). Live used to read the order-book mid instead;
/// the history is a once-a-minute sample of that book taken at its own seconds,
/// so in a moving market the two differed by several cents at the same minute,
/// and at 27 live entries the price features sat 4.6 ¢ above what training would
/// have computed, while every Binance feature matched exactly.
pub fn history_mid_at(series: &[(i64, f64)], t: i64) -> Option<f64> {
    let (i, p) = last_at(series, t)?;
    if t - series[i].0 > MID_STALE_SECS { None } else { Some(p) }
}

/// Points of a `prices-history` response as `(t, p)`, sorted by time. Parsed the
/// same way as the training fetch, so both paths read identical series.
pub use crate::helpers::clob_public::parse_price_history;

/// Every row of one market, exactly as the reference builder produced them, with the
/// features from the viper's own `build_features`.
pub fn build_market_rows(
    w: i64,
    rec: &MarketRecord,
    bars: &[Bar],
    funding: &[(i64, f64)],
    derivs: (&[(i64, f64)], &[(i64, f64)]),
    plan: &Plan,
) -> Vec<TrainingRow> {
    let mut out = Vec::new();
    // A fetched Gamma record with no tape is a dead market. A record written live,
    // or one carrying the venue's own quotes, builds from its minutes.
    if rec.missing || (rec.tape.is_empty() && !rec.recorded_live && !rec.has_quotes()) {
        return out;
    }
    let Some(up_won) = rec.up_won() else { return out };
    let w_end = w + 3600;
    let by_open: HashMap<i64, &Bar> = bars.iter().map(|b| (b.open_s, b)).collect();
    // The strike bar and the window's last closed bar must both exist.
    if !by_open.contains_key(&w) || !by_open.contains_key(&(w_end - 120)) {
        return out;
    }
    let mut tape: Vec<&Print> = rec.tape.iter().collect();
    tape.sort_by_key(|x| x.ts); // stable, as the harness's `sorted`
    let tape_ts: Vec<i64> = tape.iter().map(|x| x.ts).collect();
    let mut hist: [Vec<(i64, f64)>; 2] = [Vec::new(), Vec::new()];
    // The asks the record carries at the same points, where it carries any.
    let mut asks: [Vec<(i64, Option<f64>)>; 2] = [Vec::new(), Vec::new()];
    for side in 0..2 {
        let Some(h) = rec.hist.get(&side.to_string()) else { return out };
        let mut pts: Vec<&HistPoint> = h.iter().collect();
        pts.sort_by_key(|p| p.t);
        hist[side] = pts.iter().map(|p| (p.t, p.p)).collect();
        asks[side] = pts.iter().map(|p| (p.t, p.a)).collect();
    }
    // A fetched history this sparse is a dead market. A recorded hour is sparse
    // when the book was one-sided for most of it (a deep in-the-money hour has no
    // NO bids, so no mid); the minutes it does have are real and `history_mid_at`
    // refuses a stale one, so it trains on those.
    let min_hist = if rec.recorded_live { MIN_RECORDED_HIST_POINTS } else { MIN_HIST_POINTS };
    if hist[0].len() < min_hist || hist[1].len() < min_hist {
        return out;
    }
    let mid_at = |side: usize, t: i64| history_mid_at(&hist[side], t);
    // The recorded ask at or before `t`, under the same staleness rule as the mid.
    let ask_at = |side: usize, t: i64| -> Option<f64> {
        let (i, a) = last_at(&asks[side], t)?;
        if t - asks[side][i].0 > MID_STALE_SECS { None } else { a }
    };

    for k in plan.first_minute..=plan.last_minute {
        let t = w + 60 * k;
        let (Some(mid_up), Some(mid_dn)) = (mid_at(0, t), mid_at(1, t)) else { continue };
        let j_hi = tape_ts.partition_point(|ts| *ts <= t);
        // The entry each side is labeled on: the first price the market actually
        // showed at or after the decision minute, and when it showed it ([B47]).
        //
        // The old rule looked BACKWARD, and with no print in the 20 s before the
        // minute it bought at the last history sample plus half a spread:
        // a price a median 53 s old, from before the move the decision is reacting
        // to. That entry was the only profitable sub-population in the store
        // (58.1% win against 38.4% when repriced at the next real sample), so the
        // model's edge was measured at prices the book never offered.
        let mut entry: [Option<(i64, f64)>; 2] = [None, None];
        for side in 0..2 {
            let other = 1 - side;
            let mid_s = if side == 0 { mid_up } else { mid_dn };
            match plan.entry {
                EntryRule::LastBefore => {
                    let mut ask_ev: Option<f64> = None;
                    let mut jj = j_hi as i64 - 1;
                    while jj >= 0 && t - tape_ts[jj as usize] <= ENTRY_PRINT_SECS {
                        let x = tape[jj as usize];
                        if x.o as usize == side && x.side == "BUY" { ask_ev = Some(x.p); break; }
                        if x.o as usize == other && x.side == "SELL" { ask_ev = Some(1.0 - x.p); break; }
                        jj -= 1;
                    }
                    // The record's own ask at the minute where it has one; the
                    // mid plus half a spread is the older records' only estimate.
                    let quoted = ask_at(side, t).filter(|a| a.is_finite()).unwrap_or(mid_s + HALF_SPREAD);
                    let a = match ask_ev {
                        Some(ev) => quoted.max(ev),
                        None => quoted,
                    };
                    entry[side] = Some((t, a));
                }
                EntryRule::FirstAfter => {
                    // A record that carries the book's asks has the price at the
                    // minute itself: the candle closing at `t`, or the recorder's
                    // last tick before it. That is what a live decision at `t` pays.
                    if let Some(a) = ask_at(side, t).filter(|a| a.is_finite()) {
                        if let Some((i, _)) = last_at(&asks[side], t) {
                            if t - asks[side][i].0 <= ENTRY_QUOTE_LOOKBACK_SECS { entry[side] = Some((t, a)); }
                        }
                    }
                    // A taker print soon after the minute is an ask someone paid.
                    for x in &tape[j_hi..] {
                        if x.ts > t + ENTRY_PRINT_SECS || x.ts >= w_end { break; }
                        let px = if x.o as usize == side && x.side == "BUY" {
                            x.p
                        } else if x.o as usize == other && x.side == "SELL" {
                            1.0 - x.p
                        } else {
                            continue;
                        };
                        if entry[side].is_none_or(|(et, _)| x.ts < et) { entry[side] = Some((x.ts, px)); }
                        break;
                    }
                    // Otherwise the first history sample after the minute, plus half a
                    // spread, but only while a live decision could still have acted:
                    // a feature vector at t paired with an entry minutes later (0.38%
                    // of side-minutes, history gaps) is not a trade anyone could take.
                    if let Some(j) = hist[side].iter().position(|(ts, _)| *ts > t) {
                        let (ts, p) = hist[side][j];
                        if ts < w_end && ts <= t + ENTRY_LATEST_SECS && entry[side].is_none_or(|(et, _)| ts < et) {
                            // The ask the record carries at that sample where it has
                            // one; the mid plus half a spread is the older records'
                            // only estimate, and it understated Kalshi's hourly
                            // spreads by 1.5 to 5.5 cents.
                            entry[side] = Some((ts, asks[side][j].1.filter(|a| a.is_finite()).unwrap_or(p + HALF_SPREAD)));
                        }
                    }
                }
            }
        }
        // A side with no observable entry in time is not a trade anyone could have
        // taken; the minute then contributes no row for either side (2 minutes in
        // 123,451 in the production store).
        let (Some((entry_t_up, ask_up)), Some((entry_t_dn, ask_dn))) = (entry[0], entry[1]) else { continue };
        let entry_t = [entry_t_up, entry_t_dn];
        let ask = [ask_up.min(0.995), ask_dn.min(0.995)];
        let fr = last_at(funding, t).map(|(_, r)| r);
        // The same function the viper scores with, on the same series shape.
        let dv = crate::vipers::gboost_planb::deriv_features_at(derivs.0, derivs.1, t);
        let inputs = DecisionInputs {
            strike: rec.strike,
            w,
            t,
            bars,
            mid_now: [Some(mid_up), Some(mid_dn)],
            mid_m1: [mid_at(0, t - 60), mid_at(1, t - 60)],
            mid_m5: [mid_at(0, t - 300), mid_at(1, t - 300)],
            ask,
            funding: fr,
            oi_d5: dv.oi_d5, oi_d30: dv.oi_d30, tlsr: dv.tlsr, tlsr15: dv.tlsr15,
        };
        let Ok(features) = build_features(&inputs) else { continue };

        for side in 0..2 {
            let other = 1 - side;
            let side_won = up_won == (side == 0);
            // Events after entry: prints and mids, chronological, bids and mids before asks
            // at the same second, as the harness ordered them.
            let mut ev: Vec<(i64, u8, f64, f64)> = Vec::new(); // (t, class: 0 bid/mid 1 askhit, px, size)
            let mut mids_tag: Vec<bool> = Vec::new();
            // The position exists from the moment it was bought, not from the
            // decision minute: an exit cannot fire on a price that came first.
            // Under `LastBefore` the two are the same instant, as the harness had it.
            let from = entry_t[side];
            for x in &tape[j_hi..] {
                if x.ts >= w_end { break; }
                if x.ts <= from { continue; }
                let (cls, px) = if x.o as usize == side && x.side == "BUY" {
                    (1u8, x.p)
                } else if x.o as usize == other && x.side == "SELL" {
                    (1u8, 1.0 - x.p)
                } else if x.o as usize == side && x.side == "SELL" {
                    (0u8, x.p)
                } else {
                    (0u8, 1.0 - x.p)
                };
                ev.push((x.ts, cls, px, x.s));
                mids_tag.push(false);
            }
            let hi_ = hist[side].partition_point(|(ts, _)| *ts <= from);
            for (tt, pp) in &hist[side][hi_..] {
                if *tt >= w_end { break; }
                ev.push((*tt, 0, *pp, 1e9));
                mids_tag.push(true);
            }
            let mut order: Vec<usize> = (0..ev.len()).collect();
            order.sort_by_key(|&i| (ev[i].0, ev[i].1));
            let a = ask[side];
            let fe = fee_per_share(plan.fee, a);
            let a_tp = ceil_tick(a * (1.0 + plan.tp)).min(plan.tp_ceiling);
            let tp_possible = a_tp < 1.0 && a_tp > a;
            let stop_px = a * (1.0 - plan.sl);
            let (mut exit_kind, mut exit_px, mut exit_t) = (ExitKind::Settle, if side_won { 1.0 } else { 0.0 }, w_end);
            // Held to settlement, nothing between entry and close is an exit: the
            // row is labeled on the outcome alone, which is the question a
            // settlement instance's model is asked ([B46], second half).
            let exits = if plan.hold { &order[..0] } else { &order[..] };
            for &i in exits {
                let (te, cls, px, sz) = ev[i];
                let is_mid = mids_tag[i];
                if !is_mid && cls == 0 && px <= stop_px {
                    exit_kind = ExitKind::Sl; exit_px = px; exit_t = te;
                    break;
                }
                if is_mid && px - HALF_SPREAD <= stop_px {
                    exit_kind = ExitKind::Sl; exit_px = px - HALF_SPREAD; exit_t = te;
                    break;
                }
                if tp_possible && !is_mid && cls == 1 && px >= a_tp && sz >= MIN_PRINT_SHARES {
                    exit_kind = ExitKind::Tp; exit_px = a_tp; exit_t = te;
                    break;
                }
                if tp_possible && is_mid && px - HALF_SPREAD >= a_tp {
                    exit_kind = ExitKind::Tp; exit_px = a_tp; exit_t = te;
                    break;
                }
            }
            let fx = if exit_kind == ExitKind::Sl { fee_per_share(plan.fee, exit_px) } else { 0.0 };
            let pnl = exit_px - a - fe - fx;
            out.push(TrainingRow {
                w,
                k,
                side,
                ask: a,
                features: features[side],
                y: pnl > 0.0,
                ret: pnl / a,
                exit: exit_kind,
                exit_t,
                elig: plan.lo <= a && a <= plan.hi,
            });
        }
    }
    out
}

// ── Statistics ───────────────────────────────────────────────────────────────

/// splitmix64: a small deterministic generator for the bootstrap, so a report is
/// reproducible and no dependency is added.
pub(crate) struct SplitMix(pub u64);
impl SplitMix {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }
    pub(crate) fn below(&mut self, n: usize) -> usize { (self.next() % n as u64) as usize }
}

/// numpy's default (linear) percentile of a sorted sample.
pub(crate) fn percentile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() { return f64::NAN; }
    let pos = q / 100.0 * (sorted.len() - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo as f64)
}

fn log_loss(y: &[bool], p: &[f64]) -> f64 {
    let n = y.len() as f64;
    y.iter().zip(p).map(|(&yy, &pp)| {
        let pp = pp.clamp(1e-15, 1.0 - 1e-15);
        if yy { -pp.ln() } else { -(1.0 - pp).ln() }
    }).sum::<f64>() / n
}

/// Rank AUC with tied scores averaged.
pub fn auc(y: &[bool], p: &[f64]) -> f64 {
    let n_pos = y.iter().filter(|&&v| v).count();
    let n_neg = y.len() - n_pos;
    if n_pos == 0 || n_neg == 0 { return f64::NAN; }
    let mut idx: Vec<usize> = (0..y.len()).collect();
    idx.sort_by(|&a, &b| p[a].total_cmp(&p[b]));
    let mut rank_sum_pos = 0.0;
    let mut i = 0;
    while i < idx.len() {
        let mut j = i;
        while j + 1 < idx.len() && p[idx[j + 1]] == p[idx[i]] { j += 1; }
        let avg_rank = (i + j + 2) as f64 / 2.0;
        for &r in &idx[i..=j] {
            if y[r] { rank_sum_pos += avg_rank; }
        }
        i = j + 1;
    }
    (rank_sum_pos - n_pos as f64 * (n_pos as f64 + 1.0) / 2.0) / (n_pos as f64 * n_neg as f64)
}

/// Platt scaling: a one-feature logistic regression of the label on logit(raw), fit
/// by Newton's method with the same negligible ridge sklearn's `C=1e6` applies to the
/// slope. Returns `(a, b)`.
pub fn fit_platt(raw: &[f64], y: &[bool]) -> Option<(f64, f64)> {
    if raw.len() != y.len() || raw.len() < 2 { return None; }
    if y.iter().all(|&v| v) || y.iter().all(|&v| !v) { return None; }
    let x: Vec<f64> = raw.iter().map(|r| { let r = r.clamp(1e-4, 1.0 - 1e-4); (r / (1.0 - r)).ln() }).collect();
    let ridge = 1e-6;
    let nll = |a: f64, b: f64| -> f64 {
        x.iter().zip(y).map(|(&xi, &yi)| {
            let z = a * xi + b;
            // log(1 + e^z) - y z, computed stably
            let lse = if z > 0.0 { z + (-z).exp().ln_1p() } else { z.exp().ln_1p() };
            lse - if yi { z } else { 0.0 }
        }).sum::<f64>() + 0.5 * ridge * a * a
    };
    let (mut a, mut b) = (1.0f64, 0.0f64);
    let mut f = nll(a, b);
    for _ in 0..200 {
        let (mut ga, mut gb, mut haa, mut hab, mut hbb) = (ridge * a, 0.0, ridge, 0.0, 0.0);
        for (&xi, &yi) in x.iter().zip(y) {
            let s = 1.0 / (1.0 + (-(a * xi + b)).exp());
            let r = s - if yi { 1.0 } else { 0.0 };
            ga += r * xi;
            gb += r;
            let wgt = s * (1.0 - s);
            haa += wgt * xi * xi;
            hab += wgt * xi;
            hbb += wgt;
        }
        let det = haa * hbb - hab * hab;
        if !(det.abs() > 1e-300) { break; }
        let da = (hbb * ga - hab * gb) / det;
        let db = (haa * gb - hab * ga) / det;
        // Damped step: halve until the objective does not rise.
        let mut step = 1.0;
        let mut accepted = false;
        for _ in 0..40 {
            let (na, nb) = (a - step * da, b - step * db);
            let nf = nll(na, nb);
            if nf <= f + 1e-12 {
                let moved = ((na - a).abs()).max((nb - b).abs());
                a = na; b = nb; f = nf; accepted = true;
                if moved < 1e-12 { return Some((a, b)); }
                break;
            }
            step *= 0.5;
        }
        if !accepted { break; }
    }
    if a.is_finite() && b.is_finite() { Some((a, b)) } else { None }
}

/// The trade rule's outcome on one scored fold.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct RuleStats {
    pub trades: usize,
    pub markets: usize,
    pub mean_ret: f64,
    pub median_ret: f64,
    pub win: f64,
    pub ci_lo: f64,
    pub ci_hi: f64,
    pub tp: usize,
    pub sl: usize,
    pub settle: usize,
}

/// Everything measured about a model on a fold.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct FoldStats {
    pub n_rows: usize,
    pub n_markets: usize,
    pub base_rate: f64,
    pub fold_rate: f64,
    pub logloss: f64,
    /// `1 - logloss / logloss(base rate)`: skill over knowing nothing.
    pub skill: f64,
    /// Log-loss of the market mid (`mid_s`) read as a probability, on the same rows.
    #[serde(default)]
    pub market_logloss: f64,
    /// `1 - logloss / market_logloss`: skill over the price the model trades
    /// against. The base rate is the wrong baseline for a model that buys at a
    /// market price: on the 2026-10-11 production holdout a model with +0.083
    /// skill over the base rate had -0.006 over the mid, and on the rows where it
    /// disagreed with the ask by the margin it claimed 9.3 points and realized
    /// 0.1. `gate` requires this to be positive; `serve_decision` compares on it.
    #[serde(default)]
    pub market_skill: f64,
    /// 90% market-bootstrap interval on `market_skill` (5th and 95th percentiles
    /// over `BOOTSTRAP_RESAMPLES` resamples of the fold's markets). A 10-day
    /// fold of ~220 markets puts a skill of 0.003 well inside its own noise, so
    /// the interval, not the point, says whether the model knows anything the
    /// price does not. `None` on a fold with fewer than two markets.
    #[serde(default)]
    pub market_skill_lo: Option<f64>,
    #[serde(default)]
    pub market_skill_hi: Option<f64>,
    pub auc: f64,
    pub rule: RuleStats,
}

/// The 90% market-bootstrap interval of `1 - logloss(p) / logloss(mid)` over the
/// fold's markets: each resample draws markets with replacement and scores all
/// their rows, so rows of one hour (near-duplicates) move together.
pub fn market_skill_interval(rows: &[&TrainingRow], p: &[f64]) -> Option<(f64, f64)> {
    let mut by_market: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for (i, r) in rows.iter().enumerate() { by_market.entry(r.w).or_default().push(i); }
    let markets: Vec<&Vec<usize>> = by_market.values().collect();
    if markets.len() < 2 { return None; }
    let mut rng = SplitMix(7);
    let mut boots: Vec<f64> = Vec::with_capacity(BOOTSTRAP_RESAMPLES);
    let (mut y, mut pm, mut mm) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..BOOTSTRAP_RESAMPLES {
        y.clear(); pm.clear(); mm.clear();
        for _ in 0..markets.len() {
            for &i in markets[rng.below(markets.len())] {
                y.push(rows[i].y); pm.push(p[i]); mm.push(rows[i].features[MID_COLUMN]);
            }
        }
        let llm = log_loss(&y, &mm);
        boots.push(if llm > 0.0 { 1.0 - log_loss(&y, &pm) / llm } else { 0.0 });
    }
    boots.sort_by(|a, b| a.total_cmp(b));
    Some((percentile(&boots, 5.0), percentile(&boots, 95.0)))
}

/// First qualifying minute per (market, side): calibrated `p` at or above break-even
/// plus the margin, as the harness's `trade_stats` on its rule mask.
pub fn rule_stats(rows: &[&TrainingRow], p: &[f64], plan: &Plan) -> RuleStats {
    let mut order: Vec<usize> = (0..rows.len()).filter(|&i| {
        let r = rows[i];
        // [B108] The live rule never enters a side whose ask is below the scored
        // mid, so neither does the rule the gate measures. A row with the book's
        // own ask (venue history, or a recorder that keeps asks) trips exactly
        // where live does; an older recorded row's ask is the next sample plus
        // half a cent, which trips on a drop over half a cent, the conservative side.
        p[i] >= plan.break_even(r.ask) + plan.margin + crate::vipers::gboost_planb::side_margin(Some(r.side), plan.side_margin)
            && !crate::vipers::gboost_planb::ask_below_scored_mid(r.ask, r.features[MID_COLUMN])
    }).collect();
    order.sort_by_key(|&i| (rows[i].w + 60 * rows[i].k, rows[i].w, rows[i].side));
    let mut seen: HashSet<(i64, usize)> = HashSet::new();
    let mut trades: Vec<(i64, f64, ExitKind)> = Vec::new();
    for i in order {
        let r = rows[i];
        if seen.insert((r.w, r.side)) {
            trades.push((r.w, r.ret, r.exit));
        }
    }
    if trades.is_empty() {
        return RuleStats { mean_ret: f64::NAN, median_ret: f64::NAN, win: f64::NAN, ci_lo: f64::NAN, ci_hi: f64::NAN, ..Default::default() };
    }
    let rets: Vec<f64> = trades.iter().map(|t| t.1).collect();
    let mut sorted = rets.clone();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let mut by_market: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for (w, r, _) in &trades { by_market.entry(*w).or_default().push(*r); }
    let markets: Vec<&Vec<f64>> = by_market.values().collect();
    let mut rng = SplitMix(0);
    let mut boots: Vec<f64> = Vec::with_capacity(BOOTSTRAP_RESAMPLES);
    for _ in 0..BOOTSTRAP_RESAMPLES {
        let (mut sum, mut n) = (0.0, 0usize);
        for _ in 0..markets.len() {
            let m = markets[rng.below(markets.len())];
            sum += m.iter().sum::<f64>();
            n += m.len();
        }
        boots.push(sum / n as f64);
    }
    boots.sort_by(|a, b| a.total_cmp(b));
    RuleStats {
        trades: trades.len(),
        markets: by_market.len(),
        mean_ret: rets.iter().sum::<f64>() / rets.len() as f64,
        median_ret: percentile(&sorted, 50.0),
        win: rets.iter().filter(|r| **r > 0.0).count() as f64 / rets.len() as f64,
        ci_lo: percentile(&boots, 5.0),
        ci_hi: percentile(&boots, 95.0),
        tp: trades.iter().filter(|t| t.2 == ExitKind::Tp).count(),
        sl: trades.iter().filter(|t| t.2 == ExitKind::Sl).count(),
        settle: trades.iter().filter(|t| t.2 == ExitKind::Settle).count(),
    }
}

pub fn fold_stats(rows: &[&TrainingRow], p: &[f64], base_rate: f64, plan: &Plan) -> FoldStats {
    let y: Vec<bool> = rows.iter().map(|r| r.y).collect();
    let ll = log_loss(&y, p);
    let ll0 = log_loss(&y, &vec![base_rate; y.len()]);
    let market: Vec<f64> = rows.iter().map(|r| r.features[MID_COLUMN]).collect();
    let llm = log_loss(&y, &market);
    let markets: HashSet<i64> = rows.iter().map(|r| r.w).collect();
    let interval = market_skill_interval(rows, p);
    FoldStats {
        n_rows: rows.len(),
        n_markets: markets.len(),
        base_rate,
        fold_rate: y.iter().filter(|&&v| v).count() as f64 / y.len().max(1) as f64,
        logloss: ll,
        skill: 1.0 - ll / ll0,
        market_logloss: llm,
        market_skill: 1.0 - ll / llm,
        market_skill_lo: interval.map(|x| x.0),
        market_skill_hi: interval.map(|x| x.1),
        auc: auc(&y, p),
        rule: rule_stats(rows, p, plan),
    }
}

// ── Training ─────────────────────────────────────────────────────────────────

fn column_major(rows: &[[f64; N_FEATURES]], zeroed: &[usize]) -> Vec<f64> {
    let n = rows.len();
    let mut out = vec![0.0f64; n * N_FEATURES];
    for (i, r) in rows.iter().enumerate() {
        for j in 0..N_FEATURES {
            out[j * n + i] = if zeroed.contains(&j) { 0.0 } else { r[j] };
        }
    }
    out
}

/// Rayon threads for a fit: two as the harness used, one on a two-core box so the
/// trading loop keeps a core.
pub fn fit_threads() -> usize {
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(2);
    if cores <= 2 { 1 } else { 2 }
}

/// Fit the harness's booster configuration in the given form.
///
/// `Logit` boosts log-loss on the outcome. `ResidualMid` boosts squared loss on
/// `y - mid`, the outcome's deviation from the market mid at the decision minute:
/// the price is the starting point and the trees learn only what it misses, so a
/// model with nothing to add predicts a deviation of zero and the probability is
/// the price (`residual_probability`). The library offers a scalar base score and
/// no per-row offset, so the residual is taken in probability space rather than
/// in log-odds.
#[allow(clippy::too_many_arguments)]
pub fn fit_booster(x: &[[f64; N_FEATURES]], y: &[bool], zeroed: &[usize], budget: f32, threads: usize, memory_limit_gb: f32, form: ModelForm, base: Option<&MidBase>) -> Result<PerpetualBooster, String> {
    let data = column_major(x, zeroed);
    let m = Matrix::new(&data, x.len(), N_FEATURES);
    let (objective, yy): (Objective, Vec<f64>) = match form {
        ModelForm::Logit => (Objective::LogLoss, y.iter().map(|&v| if v { 1.0 } else { 0.0 }).collect()),
        ModelForm::ResidualMid | ModelForm::ResidualBase => (
            Objective::SquaredLoss,
            y.iter().zip(x).map(|(&v, row)| (if v { 1.0 } else { 0.0 }) - residual_base_of(form, base, row)).collect(),
        ),
    };
    let mut b = PerpetualBooster::default()
        .set_objective(objective)
        .set_budget(budget)
        .set_num_threads(Some(threads))
        .set_log_iterations(0)
        .set_max_bin(MAX_BIN)
        .set_iteration_limit(Some(ITERATION_LIMIT))
        .set_memory_limit(Some(memory_limit_gb))
        .set_stopping_rounds(None)
        .set_save_node_stats(false)
        .set_timeout(Some(TRAIN_TIMEOUT_SECS));
    b.fit(&m, &yy, None, None).map_err(|e| format!("fit failed: {e:?}"))?;
    Ok(b)
}

/// A residual booster's predicted deviation from the mid, per row, before any shrink.
fn predict_deviation(b: &PerpetualBooster, x: &[[f64; N_FEATURES]], zeroed: &[usize]) -> Vec<f64> {
    if x.is_empty() { return Vec::new(); }
    let data = column_major(x, zeroed);
    let m = Matrix::new(&data, x.len(), N_FEATURES);
    b.predict(&m, false)
}

/// The raw probability of each row, as `PlanBModel::predict` computes it for the
/// form: the log-loss booster's probability, or the mid plus the shrunk deviation.
fn predict_raw(b: &PerpetualBooster, x: &[[f64; N_FEATURES]], zeroed: &[usize], form: ModelForm, shrink: f64, base: Option<&MidBase>) -> Vec<f64> {
    if x.is_empty() { return Vec::new(); }
    match form {
        ModelForm::Logit => {
            let data = column_major(x, zeroed);
            let m = Matrix::new(&data, x.len(), N_FEATURES);
            b.predict_proba(&m, false, false)
        }
        ModelForm::ResidualMid | ModelForm::ResidualBase => predict_deviation(b, x, zeroed).into_iter().zip(x)
            .map(|(deviation, row)| residual_probability(residual_base_of(form, base, row), shrink * deviation))
            .collect(),
    }
}

/// How much of the booster's deviation from the mid to believe: the least-squares
/// slope of the realized deviation `y - mid` on the predicted one, over rows the
/// booster did not fit, clamped to `[0, 1]`.
///
/// This is the residual form's calibration and its regularization in one number.
/// The booster fits noise at any budget (on synthetic rows with nothing to learn
/// it predicts deviations of 7 to 23 points out of sample, depending on the
/// budget), and a Platt fit on top would shrink the whole probability toward 0.5,
/// mid included, which is the failure the form exists to remove. Measured out of
/// sample, noise has no slope: the deviation is multiplied by about zero and the
/// model returns the price. A real signal keeps its slope. Nothing above one is
/// believed: an under-fitted deviation is not amplified on the strength of one
/// slice.
pub fn fit_residual_shrink(deviation: &[f64], y: &[bool], mid: &[f64]) -> f64 {
    let (mut num, mut den) = (0.0f64, 0.0f64);
    for ((&d, &yy), &m) in deviation.iter().zip(y).zip(mid) {
        if !(d.is_finite() && m.is_finite()) { continue; }
        num += d * ((if yy { 1.0 } else { 0.0 }) - m);
        den += d * d;
    }
    if den > 0.0 { (num / den).clamp(0.0, 1.0) } else { 0.0 }
}

/// The side-debiased market price for a `ResidualBase` model: per side, a
/// logistic fit of the outcome on logit(mid) over the fit rows (Platt on the mid).
/// A side with too few rows, or with only one outcome, keeps the mid (`(1, 0)`).
/// Under the gates posture the label is take-profit-before-stop rather than the
/// settlement outcome, so there the base is a recalibration toward that label.
///
/// Fitted on the fit slice only, so the calibration slice and the holdout judge
/// it out of sample. Minutes of one market are near-duplicate rows, which leaves
/// the point estimate fine and its noise understated; the holdout's market
/// bootstrap is what decides whether it helps.
pub fn fit_mid_base(x: &[[f64; N_FEATURES]], y: &[bool]) -> MidBase {
    let side = |s: usize| -> (f64, f64) {
        let (mut m, mut yy) = (Vec::new(), Vec::new());
        for (row, &v) in x.iter().zip(y) {
            let is_no = row[crate::vipers::gboost_planb::SIDE_COLUMN] >= 0.5;
            if (s == 1) == is_no && row[MID_COLUMN].is_finite() { m.push(row[MID_COLUMN]); yy.push(v); }
        }
        if m.len() < MIN_CAL_ROWS { return (1.0, 0.0); }
        fit_platt(&m, &yy).unwrap_or((1.0, 0.0))
    };
    MidBase { yes: side(0), no: side(1) }
}

/// What turns a booster's output into the calibrated probability: Platt scaling
/// for the log-loss form, the deviation shrink for the residual form (whose Platt
/// is the identity, so the mid passes through untouched).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Calibration {
    pub platt_a: f64,
    pub platt_b: f64,
    pub residual_shrink: f64,
    /// 90% market-bootstrap interval on `residual_shrink` over the calibration
    /// slice's markets (1 and 1 for the log-loss form). The slope is fit on about
    /// a hundred markets whose minutes are near-duplicate rows, so its noise is
    /// tenths: a point at 0.00 with an interval reaching 0.3 is "undecided",
    /// not "no signal".
    pub residual_shrink_lo: f64,
    pub residual_shrink_hi: f64,
}

/// Fit the form's calibration on the calibration slice. `wc` is each row's
/// market (window start), for the interval; an empty `wc` yields none.
pub fn calibrate_candidate(b: &PerpetualBooster, xc: &[[f64; N_FEATURES]], yc: &[bool], wc: &[i64], zeroed: &[usize], form: ModelForm, base: Option<&MidBase>) -> Result<Calibration, String> {
    match form {
        ModelForm::Logit => {
            let pc = predict_raw(b, xc, zeroed, form, 1.0, None);
            let (platt_a, platt_b) = fit_platt(&pc, yc).ok_or_else(|| "Platt calibration did not converge".to_string())?;
            Ok(Calibration { platt_a, platt_b, residual_shrink: 1.0, residual_shrink_lo: 1.0, residual_shrink_hi: 1.0 })
        }
        ModelForm::ResidualMid | ModelForm::ResidualBase => {
            let dev = predict_deviation(b, xc, zeroed);
            // The deviation is measured from the price it is added to.
            let mid: Vec<f64> = xc.iter().map(|r| residual_base_of(form, base, r)).collect();
            let shrink = fit_residual_shrink(&dev, yc, &mid);
            let (lo, hi) = residual_shrink_interval(&dev, yc, &mid, wc).unwrap_or((shrink, shrink));
            Ok(Calibration { platt_a: 1.0, platt_b: 0.0, residual_shrink: shrink, residual_shrink_lo: lo, residual_shrink_hi: hi })
        }
    }
}

/// The 90% market-bootstrap interval of `fit_residual_shrink` over the
/// calibration markets. `None` with fewer than two markets or mismatched lengths.
pub fn residual_shrink_interval(deviation: &[f64], y: &[bool], mid: &[f64], w: &[i64]) -> Option<(f64, f64)> {
    if w.len() != deviation.len() || y.len() != deviation.len() || mid.len() != deviation.len() { return None; }
    let mut by_market: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for (i, &ww) in w.iter().enumerate() { by_market.entry(ww).or_default().push(i); }
    let markets: Vec<&Vec<usize>> = by_market.values().collect();
    if markets.len() < 2 { return None; }
    let mut rng = SplitMix(11);
    let mut boots: Vec<f64> = Vec::with_capacity(BOOTSTRAP_RESAMPLES);
    let (mut d, mut yy, mut m) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..BOOTSTRAP_RESAMPLES {
        d.clear(); yy.clear(); m.clear();
        for _ in 0..markets.len() {
            for &i in markets[rng.below(markets.len())] { d.push(deviation[i]); yy.push(y[i]); m.push(mid[i]); }
        }
        boots.push(fit_residual_shrink(&d, &yy, &m));
    }
    boots.sort_by(|a, b| a.total_cmp(b));
    Some((percentile(&boots, 5.0), percentile(&boots, 95.0)))
}

/// Columns with no value anywhere in the fit rows carry nothing and are zeroed in
/// training and, through the stamp, at serve time.
pub fn dead_columns(x: &[[f64; N_FEATURES]]) -> Vec<usize> {
    (0..N_FEATURES).filter(|&j| x.iter().all(|r| r[j].is_nan())).collect()
}
/// The share of rows a column must carry a value on, in every set it is judged on,
/// to stay live. Below it the column is zeroed with the dead ones.
pub const MIN_COLUMN_COVERAGE: f64 = 0.90;
/// Columns whose coverage does not span the data: present on fewer than
/// `min_coverage` of the rows of any non-empty set in `sets`.
///
/// `dead_columns` zeroes a column only when no row has it, so a series that
/// covers the newest quarter of a 120-day window would stay live, and the
/// booster splits missing values to a learned side (`create_missing_branch:
/// false`): the presence of a value would then stand in for recency, and the
/// holdout fold is the newest slice. That is the e1 entry-price artifact by
/// another door. Judged per set (fit, calibration, holdout, and the newest day
/// of the holdout), so a column the newest rows lack because `fapi` refused this
/// instance is zeroed too; the model then never depends on a column the serving
/// path could not supply.
pub fn partial_columns(sets: &[&[[f64; N_FEATURES]]], min_coverage: f64) -> Vec<usize> {
    (0..N_FEATURES).filter(|&j| sets.iter().any(|x| {
        !x.is_empty() && (x.iter().filter(|r| !r[j].is_nan()).count() as f64) < min_coverage * x.len() as f64
    })).collect()
}

/// What the gate decided and why.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct GateResult {
    pub passed: bool,
    pub reasons: Vec<String>,
}

/// The absolute bar a candidate must clear on its holdout fold. `shrink` is the
/// residual form's believed deviation (`None` for the log-loss form): at zero the
/// model returns the price and the rule cannot take a trade, which is one
/// finding, not three.
///
/// `require_skill_interval` asks for the 90% lower bound of the skill over the mid
/// to be positive, not just the point. Set for `ResidualBase`: its side-debiased
/// base can supply a positive point on one regime's fold by itself, and a passing
/// gate is what lets a model's shadow record buy real contracts.
pub fn gate(trees: usize, stats: &FoldStats, min_trades: usize, min_win: f64, shrink: Option<f64>, require_skill_interval: bool) -> GateResult {
    let mut reasons = Vec::new();
    if trees < STRUCTURAL_MIN_TREES {
        reasons.push(format!("{trees} trees, below the structural minimum {STRUCTURAL_MIN_TREES}"));
    }
    if !(stats.skill > 0.0) {
        reasons.push(format!("log-loss skill {:+.4} is not above the base rate", stats.skill));
    }
    if !(stats.market_skill > 0.0) {
        let interval = match (stats.market_skill_lo, stats.market_skill_hi) {
            (Some(lo), Some(hi)) => format!(" (90% interval {lo:+.4} to {hi:+.4})"),
            _ => String::new(),
        };
        reasons.push(format!("log-loss skill over the market mid {:+.4}{interval} is not positive: the model knows less than the price", stats.market_skill));
    }
    if require_skill_interval && stats.market_skill > 0.0 && !stats.market_skill_lo.is_some_and(|lo| lo > 0.0) {
        reasons.push(format!(
            "log-loss skill over the market mid {:+.4} is positive but its 90% lower bound {} is not: not distinguishable from the price",
            stats.market_skill,
            stats.market_skill_lo.map(|lo| format!("{lo:+.4}")).unwrap_or_else(|| "was not measured".into()),
        ));
    }
    if shrink.is_some_and(|s| !(s > 0.0)) {
        reasons.push("no deviation signal: the residual over the market mid is believed at 0.00, so the model returns the price and the rule takes no trade".to_string());
        return GateResult { passed: false, reasons };
    }
    if stats.rule.trades < min_trades {
        reasons.push(format!("{} holdout trades, fewer than the {min_trades} required", stats.rule.trades));
    }
    if !(stats.rule.mean_ret > 0.0) {
        reasons.push(format!("holdout mean return {:+.2}% per trade is not positive", stats.rule.mean_ret * 100.0));
    }
    if !(stats.rule.win >= min_win) {
        reasons.push(format!("holdout win rate {:.3} is below the {min_win:.2} bar", stats.rule.win));
    }
    GateResult { passed: reasons.is_empty(), reasons }
}

/// Does the candidate do at least as well as the incumbent on the same fold? Compared
/// on return per trade when the incumbent trades enough there to be measured, on
/// log-loss skill over the market otherwise.
pub fn beats_incumbent(candidate: &FoldStats, incumbent: &FoldStats, min_trades: usize) -> (bool, String) {
    if incumbent.rule.trades >= min_trades {
        let ok = candidate.rule.mean_ret >= incumbent.rule.mean_ret;
        (ok, format!(
            "return per trade {:+.2}% against the incumbent's {:+.2}% on the same fold",
            candidate.rule.mean_ret * 100.0, incumbent.rule.mean_ret * 100.0,
        ))
    } else {
        let ok = candidate.market_skill >= incumbent.market_skill;
        (ok, format!(
            "the incumbent took only {} holdout trades, so log-loss skill over the market decides: {:+.4} against {:+.4}",
            incumbent.rule.trades, candidate.market_skill, incumbent.market_skill,
        ))
    }
}

/// How many closed shadow trades the model currently in service has recorded.
///
/// Zero when nothing is in service, when the file will not load, or when the
/// shard has no database — all of which mean "no experiment is in progress",
/// which is what `serve_decision` does with the number.
async fn shadow_trades_recorded(asset: &str, serving_path: &std::path::Path, plan: &Plan) -> usize {
    let Ok(model) = crate::vipers::gboost_planb::load_model(serving_path) else { return 0 };
    let Some(pool) = crate::helpers::db::pool_for(asset) else { return 0 };
    let rows = crate::helpers::db::gboost_shadow_returns(&pool, asset, &model.version).await;
    // The viper's own count: rows the configured rule would take, not every row
    // ever opened, so the two cannot disagree about whether an experiment is on.
    crate::vipers::gboost_planb::rows_under_rule(&rows, plan).len()
}

/// Whether the viper would actually trade this model under `plan`.
///
/// Deliberately the same question `evaluate_entry` asks on every tick, with the
/// same inputs, so the trainer and the viper cannot disagree about whether the
/// serving model is usable. When they disagreed, the trainer kept a model the
/// viper refused and GBoost sat idle behind it with no way out.
pub fn incumbent_usable(model: &crate::vipers::gboost_planb::PlanBModel, plan: &Plan) -> bool {
    model.plan_mismatch(plan.tp, plan.sl, plan.lo, plan.hi, plan.entry.stamp(), plan.posture_stamp(), TRAINED_FORM).is_none()
}

/// Why a model stamped for another venue, or for bars in another currency, can
/// never trade real money on this one, or `None`. Both stamps are fixed when the
/// model is trained, so unlike the gate or the shadow record nothing the model
/// does here can clear them: it scores and records in the shadow lane forever,
/// and the record it builds counts toward nothing.
///
/// This is the normal state of an instance that migrated venues. The backup
/// carries the old serving file over, the viper loads it (the venue stamp is
/// read, not enforced) and it keeps scoring. Production ran this way after
/// moving from Polymarket International to Kalshi on 2026-10-18. Under a bare
/// skill comparison the carried model's months of training would have
/// out-scored every young Kalshi candidate on the fold and held the slot until
/// the Kalshi store was as deep as its own, with no record that could promote
/// anything being built meanwhile. The same checks the viper's lane
/// decision applies (`venue_blocks_live`, `denomination_blocks_live`), so the
/// trainer and the viper cannot disagree about whether the serving model is
/// stranded.
pub fn stranded_here(trained_venue: Option<&str>, trained_denomination: Option<&str>) -> Option<String> {
    crate::vipers::gboost_planb::venue_blocks_live(trained_venue, crate::venues::ledger_venue())
        .or_else(|| crate::vipers::gboost_planb::denomination_blocks_live(trained_denomination, expected_kline_denomination()))
}

/// Why the serving model is not an incumbent worth comparing against, or `None`.
#[derive(Debug, Clone, PartialEq)]
pub enum IncumbentDefect {
    /// The viper refuses it under the configured plan (`incumbent_usable`), so
    /// it scores nothing and records nothing.
    Refused,
    /// It scores and records, but `stranded_here` says the record can never
    /// promote it; the string is the lane check's own reason.
    Stranded(String),
}

/// The serving model's defect, if any: refused by the viper, or stranded here.
/// Either way `serve_decision` must not treat it as an incumbent, but only a
/// refused model bypasses Auto Adopt: a stranded one is in service, so an
/// operator who turned Auto Adopt off still decides when it is replaced.
pub fn incumbent_defect(model: &crate::vipers::gboost_planb::PlanBModel, plan: &Plan) -> Option<IncumbentDefect> {
    if !incumbent_usable(model, plan) {
        return Some(IncumbentDefect::Refused);
    }
    stranded_here(model.trained_venue.as_deref(), model.trained_denomination.as_deref()).map(IncumbentDefect::Stranded)
}

/// The holdout fold a live-recorded store can afford: the configured days, or a
/// third of the recorded hours as days (never under one day) while the store
/// holds fewer than three folds' worth of markets.
///
/// The fold is the newest `holdout_days` of markets and the fit is everything
/// older than it minus the purge gap, so a store younger than the fold has
/// nothing to fit on. On a venue that records its own markets (Kalshi,
/// Polymarket US) the configured fourteen days would have held the first cycle
/// that could fit anything until day fifteen and reported `insufficient_data`
/// on every cycle before it. Two thirds to fit and one third to judge keeps the
/// decision honest while the store grows. While the fold grows a day at a time,
/// yesterday's incumbent may have calibrated on part of today's fold;
/// `incumbent_overlaps_fold` reports that, as it does for any incumbent.
///
/// Counted in markets that built rows, not in calendar span, so a few stray
/// records from an earlier run do not size the fold for the markets that
/// matter. Only for stores without public history: a backfilled Polymarket
/// International store is as deep as its training window from the first cycle,
/// and clipping its fold to a third of that window would silently override the
/// operator's knob whenever the window is under three folds, so
/// `run_cycle_blocking` consults `has_public_history` before calling this.
pub fn effective_holdout_days(configured: i64, recorded_markets: usize) -> i64 {
    let configured = configured.max(1);
    let recorded_days = (recorded_markets / 24) as i64;
    configured.min((recorded_days / 3).max(1))
}

/// What the serving model looked like when this cycle started.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Incumbent {
    /// Whether it cleared the holdout gate when it was trained, read back from
    /// its own `gate_passed` stamp.
    pub gate_passed: bool,
    /// Whether the viper would trade it at all under the configured plan, i.e.
    /// whether `plan_mismatch` accepts its entry rule and plan stamp, and whether
    /// it could ever earn real money on this venue (`stranded_here` is `None`).
    ///
    /// A licensed model the viper refuses is worse than an unlicensed one it
    /// accepts: the refusal happens before any lane is chosen, so the viper
    /// scores nothing, records nothing and can never improve its position. A
    /// model stranded by its venue stamp is the quieter form of the same thing:
    /// it scores and records, but the lane decision checks the venue before the
    /// record, so what it records can never promote it, and while it holds the
    /// slot no model that could be promoted is building a record.
    pub usable: bool,
    /// Its log-loss skill over the market mid on THIS cycle's fold, so the two
    /// are comparable.
    pub market_skill: f64,
    /// Closed shadow trades it has recorded so far, and the bar it needs. While
    /// `0 < recorded < needed` it is mid-experiment.
    pub shadow_trades: usize,
    pub shadow_needed: usize,
}

/// Which model is in service after this cycle, and whether it may spend money.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Serve {
    /// The candidate takes the serving path and is licensed for real money.
    Candidate,
    /// The candidate takes the serving path but trades simulated until this
    /// instance's own shadow record earns the promotion.
    CandidateInShadow,
    /// Nothing changes; the serving model stays.
    Incumbent,
}

/// The shadow-first rule table for ADOPTION in one place.
///
/// This decides which model serves, not the whole lifecycle: there is no
/// demotion here. A model that cleared the gate keeps its real-money license
/// for as long as it serves, even if later folds show its skill has decayed,
/// because a failing candidate never displaces a passing incumbent. That was
/// true before shadow-first too and is not introduced here, but it is the gap
/// to close next. The shadow record guards the crossing into real money, but it
/// does not guard the other direction: once a model is promoted the lane stops
/// opening simulated trades, so its record freezes at the state that promoted it
/// and no later evidence can send it back.
///
/// Two independent questions decide this, and conflating them is what produced
/// the permanently idle viper: *which* model is the instance's best estimate,
/// and *whether* that estimate has earned real money. A failed gate answers the
/// second question only. Something is always served, because a viper with no
/// model scores nothing and an operator cannot evaluate what never runs.
///
/// * A candidate that cleared the gate replaces a shadow model unconditionally:
///   the shadow model is barred from trading, so keeping it on a better fold
///   return would hold the instance simulated on purpose.
/// * A candidate that failed never displaces one that passed, whatever the
///   skill numbers say, because that would demote the instance.
/// * Between two failed models, log-loss skill decides rather than return: the
///   gate refused them for having too few holdout trades for a return to mean
///   anything.
/// * Between two passing models, the existing `beats_incumbent` comparison
///   decides, unchanged.
pub fn serve_decision(
    gate_passed: bool,
    cand_market_skill: f64,
    cand_beats_incumbent: bool,
    incumbent: Option<Incumbent>,
) -> Serve {
    // An incumbent the viper will not trade is not an incumbent. It occupies the
    // serving slot without ever producing a decision, so comparing it on gate or
    // skill is comparing against nothing — and because it can neither be traded
    // nor be improved upon by the comparison, keeping it is permanent idleness.
    //
    // This is not hypothetical. On production, 2026-09-23, the serving model was
    // labeled with entry rule e1 while the engine traded e2, so `plan_mismatch`
    // refused it on every tick. Its stamped holdout (195 trades, +6.35% a trade,
    // 68.7% win) reads as a clear pass — those are the e1 prices [B47] showed the
    // book never offered — so without this clause it outranked every honest e2
    // candidate the pipeline could produce, forever.
    let incumbent = incumbent.filter(|inc| inc.usable);
    match (gate_passed, incumbent) {
        // A fresh instance, or one whose incumbent the viper refuses: serve
        // whatever was trained, in the lane it earned.
        (true, None) => Serve::Candidate,
        (false, None) => Serve::CandidateInShadow,
        (true, Some(inc)) => {
            if !inc.gate_passed || cand_beats_incumbent { Serve::Candidate } else { Serve::Incumbent }
        }
        (false, Some(inc)) => {
            if inc.gate_passed { return Serve::Incumbent; }
            // A shadow model part-way through gathering its evidence is left
            // alone. Replacing it starts its record at zero, and the comparison
            // that would replace it is close to a coin flip: on a daily cycle
            // the candidate and the incumbent are scored on folds overlapping
            // 13 of 14 days, so neither reliably reflects a better model. Left
            // as a bare `>=`, the serving slot turned over roughly every two
            // days and no version ever accumulated enough trades to be
            // promoted — a lane that records forever and promotes never.
            //
            // A candidate that clears the gate still displaces it immediately
            // (the arm above), so this delays nothing that has earned its way.
            let mid_experiment = inc.shadow_trades > 0 && inc.shadow_trades < inc.shadow_needed;
            if mid_experiment { Serve::Incumbent }
            else if cand_market_skill >= inc.market_skill { Serve::CandidateInShadow }
            else { Serve::Incumbent }
        }
    }
}

/// The debiased base's own line for a cycle summary: its fit and its skill over
/// the raw mid on the holdout fold.
pub fn base_note(rep: &CycleReport) -> String {
    let fit = rep.mid_base.map(|[ya, yb, na, nb]| format!("; base YES calibrate(mid, {ya:.3}, {yb:+.3}), NO calibrate(mid, {na:.3}, {nb:+.3})")).unwrap_or_default();
    let skill = match (rep.base_market_skill, rep.base_market_skill_lo, rep.base_market_skill_hi) {
        (Some(s), Some(lo), Some(hi)) => format!(", alone {s:+.4} over the market mid (90% interval {lo:+.4} to {hi:+.4})"),
        (Some(s), _, _) => format!(", alone {s:+.4} over the market mid"),
        _ => String::new(),
    };
    let cal = rep.base_cal_skill.map(|c| format!(", {c:+.4} on the calibration slice")).unwrap_or_default();
    format!("{fit}{skill}{cal}")
}

/// The outcome of one training cycle, persisted as a report.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct CycleReport {
    pub started_at: String,
    pub finished_at: String,
    pub duration_secs: f64,
    pub plan: Option<Plan>,
    pub budget: f64,
    pub window_days: i64,
    pub holdout_days: i64,
    pub rows_total: usize,
    pub rows_eligible: usize,
    pub markets: usize,
    pub data_from: String,
    pub data_through: String,
    pub fold_from: String,
    pub fold_through: String,
    pub fit_rows: usize,
    pub fit_markets: usize,
    pub cal_rows: usize,
    pub cal_markets: usize,
    pub test_rows: usize,
    /// [B172] Whether the holdout was judged on the hours recorded live from the
    /// book alone (`holdout_rows`); false in a report from before it existed.
    #[serde(default)]
    pub holdout_recorded_only: bool,
    /// [B172] Holdout rows from hours recorded live.
    #[serde(default)]
    pub test_rows_recorded: usize,
    pub trees: usize,
    /// The memory bound the booster was given, in GB (`FIT_MEMORY_LIMIT_GB`); 0 in a
    /// report from before the bound existed.
    #[serde(default)]
    pub fit_memory_limit_gb: f32,
    pub platt_a: f64,
    pub platt_b: f64,
    /// The residual form's deviation shrink (`fit_residual_shrink`); 1 for the log-loss form.
    #[serde(default)]
    pub residual_shrink: f64,
    /// Its 90% market-bootstrap interval (`residual_shrink_interval`); both 0 in
    /// a report from before the interval existed.
    #[serde(default)]
    pub residual_shrink_lo: f64,
    #[serde(default)]
    pub residual_shrink_hi: f64,
    pub zeroed_features: Vec<String>,
    /// A `ResidualBase` candidate's side recalibration of the mid,
    /// `[yes_a, yes_b, no_a, no_b]` (`calibrate(mid, a, b)`); `None` otherwise.
    #[serde(default)]
    pub mid_base: Option<[f64; 4]>,
    /// That base alone scored on the holdout fold: its log-loss skill over the raw
    /// mid and the 90% market-bootstrap interval.
    #[serde(default)]
    pub base_market_skill: Option<f64>,
    #[serde(default)]
    pub base_market_skill_lo: Option<f64>,
    #[serde(default)]
    pub base_market_skill_hi: Option<f64>,
    /// The base alone on the calibration slice (also out of sample for it): its
    /// log-loss skill over the raw mid there.
    #[serde(default)]
    pub base_cal_skill: Option<f64>,
    pub candidate: Option<FoldStats>,
    pub incumbent: Option<FoldStats>,
    pub incumbent_version: Option<String>,
    pub incumbent_overlaps_fold: bool,
    pub gate: GateResult,
    pub comparison: Option<String>,
    /// `adopted`, `rejected`, `incumbent_kept`, `auto_adopt_off`, `insufficient_data`,
    /// `refused` (too little memory; no fit was attempted), `error`
    pub decision: String,
    pub detail: String,
    pub model_version: Option<String>,
    /// The `ModelForm` stamp this cycle trained (`logit` or `residual_mid`). A
    /// report from before the stamp reads as empty, which `form_changed` takes as
    /// the original form.
    #[serde(default)]
    pub model_form: String,
}

/// Whether the last cycle trained a different form from the one this build
/// trades. The viper refuses a model of the other form (`plan_mismatch`), so a
/// deploy that changes the form must retrain at once rather than wait for the
/// schedule, exactly as a plan change does.
pub fn form_changed(last: Option<&CycleReport>) -> bool {
    last.is_some_and(|c| ModelForm::from_stamp(Some(c.model_form.as_str())) != Some(TRAINED_FORM))
}

/// Everything a cycle needs, gathered on the async side so the blocking thread touches
/// only memory and the filesystem.
pub struct CycleInputs {
    pub asset: String,
    pub dir: DataDir,
    pub serving_path: PathBuf,
    pub plan: Plan,
    pub now: i64,
    pub window_days: i64,
    pub holdout_days: i64,
    pub min_trades: usize,
    pub min_win: f64,
    pub budget: f64,
    pub auto_adopt: bool,
    pub threads: usize,
    /// The booster's memory bound for this fit (`FIT_MEMORY_LIMIT_GB` in the engine;
    /// tests and the replay vary it).
    pub fit_memory_limit_gb: f32,
    /// How many closed shadow trades the SERVING model has recorded, and the bar
    /// it is working toward. A shadow model part-way through gathering its
    /// evidence is not replaced by a coin-flip skill comparison; see
    /// `serve_decision`.
    pub incumbent_shadow_trades: usize,
    pub shadow_min_trades: usize,
}

/// Load every stored market in the window and its bars, and build the rows.
/// Rows, markets that built rows, their span, and the windows among them whose
/// record was written live from the book ([B172]: the holdout judges those when
/// the fold has enough of them).
pub type LoadedRows = (Vec<TrainingRow>, usize, Option<(i64, i64)>, HashSet<i64>);

pub fn load_rows(inputs: &CycleInputs) -> Result<LoadedRows, String> {
    let from = floor_hour(inputs.now) - inputs.window_days * 86400;
    let funding: Vec<(i64, f64)> = read_json::<Vec<(i64, f64)>>(&inputs.dir.funding()).unwrap_or_default();
    let (deriv_oi, deriv_tl) = load_metrics(&inputs.dir);
    let mut bars: HashMap<i64, Bar> = HashMap::new();
    let expected = expected_kline_denomination();
    if let Ok(entries) = std::fs::read_dir(inputs.dir.klines()) {
        for e in entries.flatten() {
            if let Ok(day) = read_json::<KlineDay>(&e.path()) {
                // A day in the other currency is not training data for this venue;
                // `catch_up` refetches it in the right one.
                if !kline_day_matches(&day, expected) { continue; }
                for b in bars_from_day(&day) { bars.insert(b.open_s, b); }
            }
        }
    }
    let mut rows = Vec::new();
    let mut markets = 0usize;
    let (mut first_w, mut last_w) = (i64::MAX, i64::MIN);
    let mut ws: Vec<i64> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(inputs.dir.markets()) {
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(w) = name.strip_suffix(".json").and_then(|s| s.parse::<i64>().ok()) {
                if w >= from { ws.push(w); }
            }
        }
    }
    ws.sort_unstable();
    let mut recorded: HashSet<i64> = HashSet::new();
    for w in ws {
        let Ok(rec) = read_json::<MarketRecord>(&inputs.dir.market(w)) else { continue };
        let slice: Vec<Bar> = ((w - 62 * 60)..(w + 3600)).step_by(60).filter_map(|o| bars.get(&o).copied()).collect();
        let mut r = build_market_rows(w, &rec, &slice, &funding, (&deriv_oi, &deriv_tl), &inputs.plan);
        if !r.is_empty() {
            if rec.recorded_live { recorded.insert(w); }
            markets += 1;
            first_w = first_w.min(w);
            last_w = last_w.max(w);
        }
        rows.append(&mut r);
    }
    let span = (markets > 0).then_some((first_w, last_w));
    Ok((rows, markets, span, recorded))
}

/// [B172] Whether an incumbent's stamped gate pass stands against this cycle:
/// a pass reached on every fold hour does not stand once the cycle judges the
/// live-recorded hours alone.
pub fn pass_counts(passed: bool, inc_recorded_only: bool, cycle_recorded_only: bool) -> bool {
    passed && (inc_recorded_only || !cycle_recorded_only)
}

/// [B172] The fewest distinct live-recorded hours a fold needs before the
/// holdout judges them alone: a week of them. Fifty rows is two or three hours
/// (minutes 5 to 45 on two sides), and a gate needing 30 trades at two an hour
/// could not pass on that, while the incumbent comparison would swap models
/// on a few hours of noise ([B172] review).
pub const MIN_RECORDED_HOLDOUT_HOURS: usize = 7 * 24;

/// [B172] The holdout rows a cycle is judged on. The live viper scores on the
/// book mid it samples itself; on Polymarket International the store's
/// backfilled hours are the Data API's price buckets (no asks), and only the
/// hours the loop recorded live share the live series. Once the fold holds
/// enough of those ([`MIN_RECORDED_HOLDOUT_HOURS`] hours, `MIN_TEST_ROWS`, both
/// outcomes) the gate judges them alone;
/// until then it judges every fold hour, as before. Other venues: every row (a
/// Kalshi candle is a quote, the same definition as its recorded hours).
pub fn holdout_rows<'a>(fold: Vec<&'a TrainingRow>, recorded: &HashSet<i64>, source: StoreSource) -> (Vec<&'a TrainingRow>, bool) {
    if source != StoreSource::Gamma {
        return (fold, false);
    }
    let rec: Vec<&TrainingRow> = fold.iter().copied().filter(|r| recorded.contains(&r.w)).collect();
    let hours = rec.iter().map(|r| r.w).collect::<HashSet<_>>().len();
    if hours >= MIN_RECORDED_HOLDOUT_HOURS && rec.len() >= MIN_TEST_ROWS && rec.iter().any(|r| r.y) && rec.iter().any(|r| !r.y) {
        (rec, true)
    } else {
        (fold, false)
    }
}

/// One full cycle on the calling (blocking) thread: rows, split, fit, calibrate, score,
/// gate, compare, adopt. Never panics on bad data; every failure is a report.
pub fn run_cycle_blocking(inputs: &CycleInputs) -> CycleReport {
    let started = Instant::now();
    let mut rep = CycleReport {
        started_at: rfc3339(inputs.now),
        plan: Some(inputs.plan),
        model_form: TRAINED_FORM.stamp().to_string(),
        budget: inputs.budget,
        fit_memory_limit_gb: inputs.fit_memory_limit_gb,
        window_days: inputs.window_days,
        holdout_days: inputs.holdout_days,
        ..Default::default()
    };
    let finish = |mut rep: CycleReport, decision: &str, detail: String| {
        rep.decision = decision.to_string();
        rep.detail = detail;
        rep.finished_at = rfc3339(Utc::now().timestamp());
        rep.duration_secs = started.elapsed().as_secs_f64();
        rep
    };

    let (rows, markets, span, recorded) = match load_rows(inputs) {
        Ok(v) => v,
        Err(e) => return finish(rep, "error", e),
    };
    rep.rows_total = rows.len();
    rep.markets = markets;
    if let Some((a, b)) = span {
        rep.data_from = rfc3339(a);
        rep.data_through = rfc3339(b + 3600);
    }
    let elig: Vec<&TrainingRow> = rows.iter().filter(|r| r.elig).collect();
    rep.rows_eligible = elig.len();

    // A young live-recorded store (a venue recording its own markets, days after
    // a migration) cannot afford the configured fold: with fourteen holdout days
    // and three days of records every market is in the fold and nothing is left
    // to fit. A backfilled store keeps the operator's fold.
    let holdout_days = if store_source() != StoreSource::Recorder { inputs.holdout_days.max(1) } else { effective_holdout_days(inputs.holdout_days, markets) };
    if holdout_days != inputs.holdout_days {
        rep.holdout_days = holdout_days;
        info!(
            "GBoost plan-B pipeline [{}]: {markets} recorded market(s) built rows, so this cycle's holdout fold is {holdout_days} day(s) rather than the configured {}",
            inputs.asset, inputs.holdout_days,
        );
    }
    let fold_start = floor_hour(inputs.now) - holdout_days * 86400;
    rep.fold_from = rfc3339(fold_start);
    rep.fold_through = rfc3339(floor_hour(inputs.now));
    let fold: Vec<&TrainingRow> = elig.iter().copied().filter(|r| r.w >= fold_start).collect();
    let fold_all = fold.clone();
    let (test, recorded_only) = holdout_rows(fold, &recorded, store_source());
    rep.holdout_recorded_only = recorded_only;
    rep.test_rows_recorded = test.iter().filter(|r| recorded.contains(&r.w)).count();
    if store_source() == StoreSource::Gamma {
        info!(
            "GBoost plan-B pipeline [{}]: holdout judged on {} ({} row(s), {} from hours recorded live)",
            inputs.asset, if recorded_only { "the hours recorded live from the book" } else { "every fold hour (too few recorded live yet)" },
            test.len(), rep.test_rows_recorded,
        );
    }
    let train: Vec<&TrainingRow> = elig.iter().copied().filter(|r| r.w + 3600 <= fold_start - PURGE_SECS).collect();
    let mut ws: Vec<i64> = train.iter().map(|r| r.w).collect::<HashSet<_>>().into_iter().collect();
    ws.sort_unstable();
    if ws.len() < 10 {
        return finish(rep, "insufficient_data", format!("{} training markets before the holdout fold; need more history", ws.len()));
    }
    let cut = ws[(ws.len() as f64 * (1.0 - CAL_FRACTION)) as usize];
    let fit: Vec<&TrainingRow> = train.iter().copied().filter(|r| r.w + 3600 <= cut - PURGE_SECS).collect();
    let cal: Vec<&TrainingRow> = train.iter().copied().filter(|r| r.w >= cut).collect();
    rep.fit_rows = fit.len();
    rep.fit_markets = fit.iter().map(|r| r.w).collect::<HashSet<_>>().len();
    rep.cal_rows = cal.len();
    rep.cal_markets = cal.iter().map(|r| r.w).collect::<HashSet<_>>().len();
    rep.test_rows = test.len();
    let both = |v: &[&TrainingRow]| v.iter().any(|r| r.y) && v.iter().any(|r| !r.y);
    if fit.len() < MIN_FIT_ROWS || cal.len() < MIN_CAL_ROWS || test.len() < MIN_TEST_ROWS || !both(&fit) || !both(&cal) {
        return finish(rep, "insufficient_data", format!(
            "fit {} rows, calibration {} rows, holdout {} rows (need {MIN_FIT_ROWS}/{MIN_CAL_ROWS}/{MIN_TEST_ROWS} with both labels)",
            fit.len(), cal.len(), test.len(),
        ));
    }

    let xf: Vec<[f64; N_FEATURES]> = fit.iter().map(|r| r.features).collect();
    let yf: Vec<bool> = fit.iter().map(|r| r.y).collect();
    let xc_cov: Vec<[f64; N_FEATURES]> = cal.iter().map(|r| r.features).collect();
    let xt_cov: Vec<[f64; N_FEATURES]> = test.iter().map(|r| r.features).collect();
    let newest_day = floor_hour(inputs.now) - 86400;
    // The newest day's column coverage from the whole fold: whether a column is
    // still published does not depend on which hours judge the gate, and a
    // recorded-only holdout can have none in the last day ([B172] review).
    let xr_cov: Vec<[f64; N_FEATURES]> = fold_all.iter().filter(|r| r.w >= newest_day).map(|r| r.features).collect();
    let mut zeroed = dead_columns(&xf);
    let partial = partial_columns(&[&xf, &xc_cov, &xt_cov, &xr_cov], MIN_COLUMN_COVERAGE);
    for j in partial {
        if !zeroed.contains(&j) {
            info!("GBoost plan-B pipeline [{}]: column {} does not span the fold (below {:.0}% coverage in fit, calibration, holdout or the newest day) and is zeroed",
                inputs.asset, FEATURE_NAMES[j], MIN_COLUMN_COVERAGE * 100.0);
            zeroed.push(j);
        }
    }
    zeroed.sort_unstable();
    rep.zeroed_features = zeroed.iter().map(|&j| FEATURE_NAMES[j].to_string()).collect();
    let mid_base: Option<MidBase> = matches!(TRAINED_FORM, ModelForm::ResidualBase).then(|| fit_mid_base(&xf, &yf));
    if let Some(mb) = &mid_base {
        rep.mid_base = Some([mb.yes.0, mb.yes.1, mb.no.0, mb.no.1]);
    }
    let booster = match fit_booster(&xf, &yf, &zeroed, inputs.budget as f32, inputs.threads, inputs.fit_memory_limit_gb, TRAINED_FORM, mid_base.as_ref()) {
        Ok(b) => b,
        Err(e) => return finish(rep, "error", e),
    };
    rep.trees = booster.get_prediction_trees().len();
    let xc: Vec<[f64; N_FEATURES]> = cal.iter().map(|r| r.features).collect();
    let yc: Vec<bool> = cal.iter().map(|r| r.y).collect();
    let wc: Vec<i64> = cal.iter().map(|r| r.w).collect();
    let calib = match calibrate_candidate(&booster, &xc, &yc, &wc, &zeroed, TRAINED_FORM, mid_base.as_ref()) {
        Ok(c) => c,
        Err(e) => return finish(rep, "error", e),
    };
    let (a, b) = (calib.platt_a, calib.platt_b);
    rep.platt_a = a;
    rep.platt_b = b;
    rep.residual_shrink = calib.residual_shrink;
    rep.residual_shrink_lo = calib.residual_shrink_lo;
    rep.residual_shrink_hi = calib.residual_shrink_hi;
    let xt: Vec<[f64; N_FEATURES]> = test.iter().map(|r| r.features).collect();
    let pt: Vec<f64> = predict_raw(&booster, &xt, &zeroed, TRAINED_FORM, calib.residual_shrink, mid_base.as_ref()).into_iter().map(|raw| calibrate(raw, a, b)).collect();
    let base_rate = train.iter().filter(|r| r.y).count() as f64 / train.len() as f64;
    // The debiased base alone on the same fold: how much of the candidate's skill
    // over the raw mid is the side correction, and how much the booster adds.
    if let Some(mb) = &mid_base {
        // The calibration slice is out of sample for the base too (fit on the fit
        // slice only): a second fold, older than the holdout, for the same question.
        let pcb: Vec<f64> = xc.iter().map(|r| mb.apply(r)).collect();
        let pcm: Vec<f64> = xc.iter().map(|r| r[MID_COLUMN]).collect();
        let llm = log_loss(&yc, &pcm);
        rep.base_cal_skill = (llm > 0.0).then(|| 1.0 - log_loss(&yc, &pcb) / llm);
        let pb: Vec<f64> = xt.iter().map(|r| mb.apply(r)).collect();
        let bs = fold_stats(&test, &pb, base_rate, &inputs.plan);
        rep.base_market_skill = Some(bs.market_skill);
        rep.base_market_skill_lo = bs.market_skill_lo;
        rep.base_market_skill_hi = bs.market_skill_hi;
    }
    let cand = fold_stats(&test, &pt, base_rate, &inputs.plan);
    let shrink = matches!(TRAINED_FORM, ModelForm::ResidualMid).then_some(calib.residual_shrink);
    rep.gate = gate(rep.trees, &cand, inputs.min_trades, inputs.min_win, shrink, matches!(TRAINED_FORM, ModelForm::ResidualBase));
    rep.candidate = Some(cand.clone());

    // The incumbent on the same fold.
    let incumbent: Option<PlanBModel> = match load_model(&inputs.serving_path) {
        Ok(m) => Some(m),
        Err(e) => {
            if inputs.serving_path.exists() {
                warn!("GBoost plan-B pipeline [{}]: serving model unreadable, treated as absent: {e}", inputs.asset);
            }
            None
        }
    };
    if let Some(inc) = &incumbent {
        let preds = inc.predict(&xt);
        let pi: Vec<f64> = preds.iter().map(|x| x.1).collect();
        rep.incumbent = Some(fold_stats(&test, &pi, base_rate, &inputs.plan));
        rep.incumbent_version = Some(inc.version.clone());
        rep.incumbent_overlaps_fold = inc.calibrated_through.as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|d| d.timestamp() > fold_start)
            .unwrap_or(true);
    }

    let version = format!("engine-{}-{}", inputs.asset.to_ascii_lowercase(), Utc.timestamp_opt(inputs.now, 0).single().map(|d| d.format("%Y%m%dT%H%MZ").to_string()).unwrap_or_default());
    rep.model_version = Some(version.clone());

    // Stamp and write the candidate whatever the decision, so it can be inspected.
    let mut booster = booster;
    let fit_from = fit.iter().map(|r| r.w).min().unwrap_or(0);
    let fit_through = fit.iter().map(|r| r.w).max().unwrap_or(0) + 3600;
    let cal_through = cal.iter().map(|r| r.w).max().unwrap_or(0) + 3600;
    let meta: Vec<(&str, String)> = vec![
        ("feature_layout", "column_major".into()),
        ("feature_names", FEATURE_NAMES.join(",")),
        ("model_version", version.clone()),
        ("trained_by", "dradis-engine".into()),
        ("engine_version", env!("CARGO_PKG_VERSION").into()),
        ("venue", crate::venues::ledger_venue().into()),
        // Currency of the bars the rows were built from; a model is served
        // live only on bars in the same currency (`gboost_planb::denomination_blocks_live`).
        ("denomination", expected_kline_denomination().into()),
        ("asset", inputs.asset.to_ascii_lowercase()),
        ("label", inputs.plan.label()),
        ("model_form", TRAINED_FORM.stamp().to_string()),
        ("market_baseline", FEATURE_NAMES[MID_COLUMN].to_string()),
        ("entry_rule", inputs.plan.entry.stamp().to_string()),
        ("plan_posture", inputs.plan.posture_stamp().to_string()),
        ("plan_tp", format!("{:?}", inputs.plan.tp)),
        ("plan_sl", format!("{:?}", inputs.plan.sl)),
        ("plan_min_ask", format!("{:?}", inputs.plan.lo)),
        ("plan_max_ask", format!("{:?}", inputs.plan.hi)),
        ("plan_tp_ceiling", format!("{:?}", inputs.plan.tp_ceiling)),
        ("plan_margin", format!("{:?}", inputs.plan.margin)),
        ("plan_side_margin", format!("{:?}", inputs.plan.side_margin)),
        ("fee_rate", format!("{:?}", inputs.plan.fee)),
        ("budget", format!("{:?}", inputs.budget)),
        ("iteration_limit", ITERATION_LIMIT.to_string()),
        ("platt_a", format!("{a:?}")),
        ("platt_b", format!("{b:?}")),
        ("residual_shrink", format!("{:?}", calib.residual_shrink)),
        ("base_yes_a", mid_base.map(|m| format!("{:?}", m.yes.0)).unwrap_or_default()),
        ("base_yes_b", mid_base.map(|m| format!("{:?}", m.yes.1)).unwrap_or_default()),
        ("base_no_a", mid_base.map(|m| format!("{:?}", m.no.0)).unwrap_or_default()),
        ("base_no_b", mid_base.map(|m| format!("{:?}", m.no.1)).unwrap_or_default()),
        ("zeroed_features", rep.zeroed_features.join(",")),
        ("sigma_floor_per_sqrt_sec", "4.2e-5".into()),
        ("trained_from", rfc3339(fit_from)),
        ("fit_through", rfc3339(fit_through)),
        ("calibrated_through", rfc3339(cal_through)),
        ("holdout_from", rep.fold_from.clone()),
        ("holdout_through", rep.fold_through.clone()),
        ("fit_rows", fit.len().to_string()),
        ("cal_rows", cal.len().to_string()),
        ("holdout_rows", test.len().to_string()),
        ("holdout_trades", cand.rule.trades.to_string()),
        ("holdout_mean_ret", format!("{:?}", cand.rule.mean_ret)),
        ("holdout_win", format!("{:?}", cand.rule.win)),
        ("holdout_skill", format!("{:?}", cand.skill)),
        ("holdout_logloss", format!("{:?}", cand.logloss)),
        ("holdout_market_logloss", format!("{:?}", cand.market_logloss)),
        ("holdout_market_skill", format!("{:?}", cand.market_skill)),
        ("created_at", rfc3339(Utc::now().timestamp())),
        // The verdict travels with the model, because the file outlives this
        // report: the viper's loader reads it back and `shadow_blocks_live`
        // refuses to spend money on a model that did not clear the gate.
        ("gate_passed", rep.gate.passed.to_string()),
        ("holdout_recorded_only", rep.holdout_recorded_only.to_string()),
    ];
    for (k, v) in &meta {
        booster.insert_metadata(k.to_string(), v.clone());
    }
    let bytes = match booster.json_dump() {
        Ok(s) => s.into_bytes(),
        Err(e) => return finish(rep, "error", format!("model serialization failed: {e:?}")),
    };
    drop(booster);
    if let Some(why) = model_size_refusal(bytes.len()) {
        return finish(rep, "error", why);
    }
    if let Err(e) = write_atomically(&inputs.dir.candidate(), &bytes) {
        return finish(rep, "error", format!("cannot write the candidate file: {e}"));
    }

    // Shadow-first: this instance always has a model in service. What the gate
    // decides is not whether a model is served but whether it may spend money —
    // the stamp above carries the verdict, and `shadow_blocks_live` in the viper
    // keeps a failed model trading simulated until this box's own record earns
    // the promotion. Before this, a failed candidate was written to
    // `candidate.json` and never served, so an operator whose own data never
    // produced a passing model had a viper that scored nothing, forever. That
    // idle state is the thing being removed; refusing to spend money on a model
    // with no demonstrated skill is not, and is unchanged.
    // The same question the viper asks every tick, asked here with the plan this
    // cycle was trained for, so the trainer and the viper cannot disagree about
    // whether the serving model is usable; and whether a record it builds here
    // could ever count (`stranded_here`).
    let inc_defect = incumbent.as_ref().and_then(|m| incumbent_defect(m, &inputs.plan));
    let inc_refused = matches!(inc_defect, Some(IncumbentDefect::Refused));
    let inc_stranded: Option<String> = match &inc_defect { Some(IncumbentDefect::Stranded(why)) => Some(why.clone()), _ => None };
    let inc_state = rep.incumbent.as_ref().map(|stats| Incumbent {
        // [B172] A pass on a holdout of backfilled buckets is not a pass on the
        // recorded hours this cycle judges: it is not trusted over a candidate
        // judged the stricter way.
        gate_passed: incumbent.as_ref().is_some_and(|m| pass_counts(m.gate_passed, m.holdout_recorded_only(), rep.holdout_recorded_only)),
        usable: inc_defect.is_none(),
        market_skill: stats.market_skill,
        shadow_trades: inputs.incumbent_shadow_trades,
        shadow_needed: inputs.shadow_min_trades,
    });
    let inc_unusable = rep.incumbent.is_some() && inc_state.is_some_and(|i| !i.usable);
    let comparison = rep.incumbent.as_ref()
        .map(|inc_stats| beats_incumbent(&cand, inc_stats, inputs.min_trades));
    let beats = comparison.as_ref().map(|(ok, _)| *ok).unwrap_or(true);
    let overlap = if rep.incumbent_overlaps_fold { " (the incumbent's training range overlaps the fold, which favors it)" } else { "" };
    let inc_name = rep.incumbent_version.clone().unwrap_or_default();
    let served = serve_decision(rep.gate.passed, cand.market_skill, beats, inc_state);
    let shadow_only = served == Serve::CandidateInShadow;

    match served {
        Serve::Incumbent if !rep.gate.passed => {
            let why = rep.gate.reasons.join("; ");
            let detail = match inc_state {
                Some(inc) if inc.gate_passed => format!(
                    "candidate {version} failed the holdout gate: {why}; the serving model {inc_name} cleared it and is kept"
                ),
                // Two different reasons a failed candidate does not displace a
                // failed incumbent, and they must not be reported as one. On
                // 2026-09-25 production printed "scores better ... (+0.0172
                // against +0.0216)" while the CANDIDATE held the higher skill:
                // it was kept by the mid-experiment rule, and the message said
                // the comparison had gone the other way.
                Some(inc) if inc.shadow_trades > 0 && inc.shadow_trades < inc.shadow_needed => format!(
                    "candidate {version} failed the holdout gate: {why}; the serving model {inc_name} is \
                     {}/{} through its shadow record, so it is kept rather than restarting the count \
                     (its skill over the market {:+.4} against the candidate's {:+.4})",
                    inc.shadow_trades, inc.shadow_needed, inc.market_skill, cand.market_skill,
                ),
                Some(inc) => format!(
                    "candidate {version} failed the holdout gate: {why}; the serving model {inc_name} has not cleared it \
                     either but scores better over the market on the same fold ({:+.4} against {:+.4}), so it is kept",
                    inc.market_skill, cand.market_skill,
                ),
                None => format!("candidate {version} failed the holdout gate: {why}"),
            };
            let detail = format!("{detail}{}", base_note(&rep));
            return finish(rep, "rejected", detail);
        }
        Serve::Incumbent => {
            let why = comparison.as_ref().map(|(_, w)| w.clone()).unwrap_or_default();
            rep.comparison = Some(format!("{why}{overlap}"));
            let detail = format!(
                "candidate {version} passed the gate but did not beat the serving model {inc_name}: {why}{overlap}",
            );
            return finish(rep, "incumbent_kept", detail);
        }
        Serve::Candidate => {
            rep.comparison = match (&comparison, inc_state) {
                _ if inc_unusable => Some(match &inc_stranded {
                    Some(why) => format!(
                        "the serving model {inc_name} could never trade real money on this venue ({why}), \
                         so a candidate trained here replaces it"
                    ),
                    None => format!(
                        "the serving model {inc_name} is not one this engine can trade under the configured plan, \
                         so a candidate for the configured plan replaces it"
                    ),
                }),
                (cmp, Some(inc)) if !inc.gate_passed => Some(format!(
                    "the serving model {inc_name} has not cleared the gate, so a passing candidate replaces it{}",
                    cmp.as_ref().map(|(_, why)| format!(" ({why}{overlap})")).unwrap_or_default(),
                )),
                (Some((_, why)), _) => Some(format!("{why}{overlap}")),
                (None, _) => None,
            };
        }
        Serve::CandidateInShadow => {
            rep.comparison = if inc_unusable {
                Some(match &inc_stranded {
                    Some(why) => format!(
                        "the serving model {inc_name} could never trade real money on this venue ({why}), so it \
                         is replaced even though the candidate did not clear the gate: a candidate stamped for \
                         this venue builds a shadow record that counts toward promotion, the serving model's never could"
                    ),
                    None => format!(
                        "the serving model {inc_name} is not one this engine can trade under the configured plan, \
                         so it is replaced even though the candidate did not clear the gate: a model in the shadow \
                         lane scores and builds a record, one the viper refuses does neither"
                    ),
                })
            } else {
                inc_state.map(|inc| format!(
                    "log-loss skill over the market mid {:+.4} against the serving model's {:+.4}; neither has cleared the gate",
                    cand.market_skill, inc.market_skill,
                ))
            };
        }
    }

    // Auto Adopt is the operator's switch over what goes into service, so it
    // still holds — except when nothing is in service at all, where honoring it
    // would recreate the permanently idle viper on every fresh instance. There
    // is no decision to defer to the operator when there is nothing to replace,
    // and a first model that lands in the shadow lane spends nothing.
    // `incumbent.is_some()` rather than `serving_path.exists()`: the test has to
    // be "is there a model the viper can use", and `incumbent` is the result of
    // `load_model`, the same validator the viper applies. A file that exists but
    // fails to load leaves the viper idle, so treating it as an incumbent and
    // declining to replace it would recreate the permanently idle viper behind an
    // unreadable file.
    // `!inc_refused` for the same reason as `incumbent.is_some()` itself: a
    // model the viper refuses is not something in service, so declining to
    // replace it is not deferring to the operator, it is leaving the viper idle
    // behind a file it will never use. A STRANDED model is in service (it scores
    // and records, in the shadow lane), so the operator's switch holds for it:
    // the candidate waits in `candidate.json` until they adopt it.
    if !inputs.auto_adopt && incumbent.is_some() && !inc_refused {
        let detail = if shadow_only {
            format!(
                "candidate {version} failed the holdout gate and would serve in the shadow lane; \
                 Auto Adopt is off, so it was written to {} and not put into service",
                inputs.dir.candidate().display(),
            )
        } else {
            format!(
                "candidate {version} passed the gate{}; Auto Adopt is off, so it was written to {} and not put into service",
                rep.comparison.as_deref().map(|c| format!(" and beat the serving model ({c})")).unwrap_or_default(),
                inputs.dir.candidate().display(),
            )
        };
        return finish(rep, "auto_adopt_off", detail);
    }
    // Adopt: archive the incumbent, then rename the stamped file into the serving path.
    if inputs.serving_path.exists() {
        // Under its own version where one is readable, so a run of shadow
        // replacements cannot overwrite the last model that cleared the gate.
        let dest = match incumbent.as_ref() {
            Some(inc) => inputs.dir.archive_version(&inc.version),
            None => inputs.dir.archive(),
        };
        if let Some(dir) = dest.parent() { let _ = std::fs::create_dir_all(dir); }
        if let Err(e) = std::fs::rename(&inputs.serving_path, &dest) {
            return finish(rep, "error", format!("cannot archive the serving model: {e}"));
        }
    }
    if let Err(e) = write_atomically(&inputs.serving_path, &bytes) {
        return finish(rep, "error", format!("cannot write the serving model: {e}"));
    }
    // An operator who turned Auto Adopt off and still sees an adoption is owed the
    // reason in the same line, or their switch looks broken.
    let bypassed = match (inputs.auto_adopt, inc_refused) {
        (true, _) => "",
        (false, true) => " (Auto Adopt is off, but nothing this engine could trade was in service, \
                           so there was no operator decision to defer to)",
        (false, false) => " (Auto Adopt is off, but nothing was in service, so there was no operator \
                            decision to defer to)",
    };
    let form_note = match TRAINED_FORM {
        ModelForm::Logit => String::new(),
        ModelForm::ResidualMid => format!(
            ", a residual over the market mid believed at {:.2} (90% interval {:.2} to {:.2})",
            calib.residual_shrink, calib.residual_shrink_lo, calib.residual_shrink_hi,
        ),
        ModelForm::ResidualBase => format!(
            ", a residual over the side-debiased mid believed at {:.2} (90% interval {:.2} to {:.2}){}",
            calib.residual_shrink, calib.residual_shrink_lo, calib.residual_shrink_hi, base_note(&rep),
        ),
    };
    let mid_skill = match (cand.market_skill_lo, cand.market_skill_hi) {
        (Some(lo), Some(hi)) => format!("{:+.4} over the market mid (90% interval {lo:+.4} to {hi:+.4})", cand.market_skill),
        _ => format!("{:+.4} over the market mid", cand.market_skill),
    };
    let summary = if shadow_only {
        format!(
            "serving {version} in the shadow lane: {} trees{form_note}, holdout {} trades at {:+.2}% per trade, win {:.3}, \
             skill {:+.4} over the base rate and {}; it did not clear the gate ({}), so it \
             trades simulated until this instance's own record earns real money{}{bypassed}",
            rep.trees, cand.rule.trades, cand.rule.mean_ret * 100.0, cand.rule.win, cand.skill, mid_skill,
            rep.gate.reasons.join("; "),
            rep.comparison.as_deref().map(|c| format!("; {c}")).unwrap_or_default(),
        )
    } else {
        format!(
            "adopted {version}: {} trees{form_note}, holdout {} trades at {:+.2}% per trade, win {:.3}, skill {:+.4} over the base rate \
             and {}{}{bypassed}",
            rep.trees, cand.rule.trades, cand.rule.mean_ret * 100.0, cand.rule.win, cand.skill, mid_skill,
            rep.comparison.as_deref().map(|c| format!("; {c}")).unwrap_or_default(),
        )
    };
    finish(rep, if shadow_only { "shadow_adopted" } else { "adopted" }, summary)
}

// ── Fetching ─────────────────────────────────────────────────────────────────

fn client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .user_agent(USER_AGENT)
            .build()
            .unwrap_or_default()
    })
}

/// GET with pacing and exponential backoff on 429 and 5xx.
async fn get_json(url: &str) -> Result<serde_json::Value, String> {
    let mut last = String::new();
    for attempt in 0..HTTP_ATTEMPTS {
        match client().get(url).header("Accept", "application/json").send().await {
            Ok(r) if r.status().is_success() => {
                tokio::time::sleep(Duration::from_millis(REQUEST_PAUSE_MS)).await;
                return r.json::<serde_json::Value>().await.map_err(|e| e.to_string());
            }
            Ok(r) if r.status().as_u16() == 429 || r.status().is_server_error() => last = format!("HTTP {}", r.status()),
            Ok(r) => return Err(format!("HTTP {}", r.status())),
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_secs(BACKOFF_BASE_SECS << attempt)).await;
    }
    Err(format!("{url}: {last}"))
}

fn num(v: &serde_json::Value) -> Option<f64> {
    crate::helpers::clob_public::num(v)
}
/// GET raw bytes with the same pacing and backoff as `get_json`. `Ok(None)` on 404:
/// for the daily archive that means "not published yet", which is not an error.
async fn get_bytes(url: &str) -> Result<Option<Vec<u8>>, String> {
    let mut last = String::new();
    for attempt in 0..HTTP_ATTEMPTS {
        match client().get(url).send().await {
            Ok(r) if r.status().is_success() => {
                tokio::time::sleep(Duration::from_millis(REQUEST_PAUSE_MS)).await;
                return r.bytes().await.map(|b| Some(b.to_vec())).map_err(|e| e.to_string());
            }
            Ok(r) if r.status().as_u16() == 404 => return Ok(None),
            Ok(r) if r.status().as_u16() == 429 || r.status().is_server_error() => last = format!("HTTP {}", r.status()),
            Ok(r) => return Err(format!("HTTP {}", r.status())),
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_secs(BACKOFF_BASE_SECS << attempt)).await;
    }
    Err(format!("{url}: {last}"))
}
const METRICS_ARCHIVE: &str = "https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT";
/// One archive day, or `Ok(None)` while the archive has not published it.
async fn fetch_metrics_day(day: chrono::NaiveDate) -> Result<Option<MetricsDay>, String> {
    let url = format!("{METRICS_ARCHIVE}/BTCUSDT-metrics-{day}.zip");
    let Some(zip) = get_bytes(&url).await? else { return Ok(None) };
    let csv = unzip_single_entry(&zip).map_err(|e| format!("{url}: {e}"))?;
    let text = String::from_utf8_lossy(&csv);
    let (oi, tlsr) = parse_metrics_csv(&text);
    if oi.is_empty() || tlsr.is_empty() {
        return Err(format!("{url}: no rows parsed"));
    }
    Ok(Some(MetricsDay { day: day.to_string(), oi, tlsr }))
}
/// The live tail of both series from `fapi`, from `since_s` on, paged at 500 rows
/// and terminated by a short page or a page that adds nothing. `fapi` clamps a
/// `startTime` older than its 30-day retention rather than erroring, so the loop
/// starts at the boundary and walks forward. The same host rule as funding: no
/// mirror carries these endpoints, and a 451 leaves the newest day without values,
/// which `partial_columns` turns into zeroed columns for the model trained here.
async fn fetch_derivs_live_since(since_s: i64) -> Result<(Vec<(i64, f64)>, Vec<(i64, f64)>), String> {
    async fn series(path: &str, field: &str, since_s: i64) -> Result<Vec<(i64, f64)>, String> {
        let mut out: Vec<(i64, f64)> = Vec::new();
        let mut cursor_ms = since_s * 1000;
        loop {
            let url = format!("{}/futures/data/{path}?symbol=BTCUSDT&period=5m&startTime={cursor_ms}&limit=500", FUNDING_HOSTS[0]);
            let page = crate::vipers::gboost_planb::parse_deriv_series(&get_json(&url).await?, field);
            let before = out.len();
            for (t, x) in &page {
                if out.last().is_none_or(|(s, _)| *t > *s) {
                    out.push((*t, *x));
                    cursor_ms = t * 1000 + 1;
                }
            }
            if page.len() < 500 || out.len() == before { return Ok(out); }
        }
    }
    let oi = series("openInterestHist", "sumOpenInterest", since_s).await?;
    let tlsr = series("takerlongshortRatio", "buySellRatio", since_s).await?;
    Ok((oi, tlsr))
}
/// Every stored metrics day plus the live tail, merged into two series in the API's
/// stamps; on an overlap the live value wins (the two agree within rounding).
fn load_metrics(dir: &DataDir) -> (Vec<(i64, f64)>, Vec<(i64, f64)>) {
    let (mut oi, mut tl): (BTreeMap<i64, f64>, BTreeMap<i64, f64>) = (BTreeMap::new(), BTreeMap::new());
    if let Ok(entries) = std::fs::read_dir(dir.metrics()) {
        for e in entries.flatten() {
            if e.path() == dir.metrics_live() { continue; }
            if let Ok(d) = read_json::<MetricsDay>(&e.path()) {
                oi.extend(d.oi.iter().copied());
                tl.extend(d.tlsr.iter().copied());
            }
        }
    }
    if let Ok((loi, ltl)) = read_json::<(Vec<(i64, f64)>, Vec<(i64, f64)>)>(&dir.metrics_live()) {
        oi.extend(loi);
        tl.extend(ltl);
    }
    (oi.into_iter().collect(), tl.into_iter().collect())
}

/// What a market fetch found.
pub enum Fetched {
    Record(MarketRecord),
    /// Closed but Gamma has not published a 0/1 resolution yet; try again later.
    NotResolved,
}

async fn fetch_market(w: i64, now: i64) -> Result<Fetched, String> {
    let slug = slug_for(w);
    let ev = get_json(&format!("{GAMMA}/events?slug={slug}")).await?;
    let Some(m) = ev.as_array().and_then(|a| a.first()).and_then(|e| e["markets"].as_array()).and_then(|ms| ms.first()) else {
        return Ok(Fetched::Record(MarketRecord { slug, missing: true, window_start: rfc3339(w), ..Default::default() }));
    };
    let tokens: Vec<String> = m["clobTokenIds"].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or_default();
    let mut rec = MarketRecord {
        slug,
        missing: false,
        window_start: rfc3339(w),
        condition_id: m["conditionId"].as_str().map(str::to_string),
        tokens,
        outcome_prices: m["outcomePrices"].as_str().map(str::to_string),
        closed: m["closed"].as_bool(),
        end_date: m["endDate"].as_str().map(str::to_string),
        tape: Vec::new(),
        hist: HashMap::new(),
        // [B171] The Chainlink reference the market settles against, as the live
        // viper's strike is since 2026-11-17; `None` for earlier hours, which
        // settled on the Binance open the rows then read from the bars.
        strike: crate::helpers::time::price_to_beat(&ev).and_then(|d| d.to_f64()),
        recorded_live: false,
        quotes_checked: false,
    };
    if rec.up_won().is_none() && now < w + 3600 + UNRESOLVED_GIVE_UP_SECS {
        return Ok(Fetched::NotResolved);
    }
    if rec.tokens.len() != 2 {
        return Err(format!("{}: market has {} tokens", rec.slug, rec.tokens.len()));
    }
    let cid = rec.condition_id.clone().ok_or("market has no conditionId")?;
    // Data API v2 (v1 retired 2026-11-02): cursor paging, filters re-sent on
    // every page, page size fixed by the first.
    let mut cursor: Option<String> = None;
    for _ in 0..TAPE_MAX_PAGES {
        let mut q: Vec<(&str, String)> = vec![("condition", cid.clone())];
        match &cursor {
            Some(c) => q.push(("cursor", c.clone())),
            None => q.push(("limit", TAPE_PAGE.to_string())),
        }
        let url = reqwest::Url::parse_with_params(&format!("{}/trades", crate::helpers::clob_public::DATA_API_V2), &q)
            .map_err(|e| e.to_string())?;
        let page = get_json(url.as_str()).await?;
        for x in crate::helpers::clob_public::parse_trades(&page) {
            rec.tape.push(Print { ts: x.ts, side: x.side, o: x.outcome_index, p: x.price, s: x.size });
        }
        match crate::helpers::clob_public::data_page(&page).1 {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    for (i, tok) in rec.tokens.iter().enumerate() {
        let h = get_json(&crate::helpers::clob_public::price_history_url(tok, w - 3600, w + 3900)).await?;
        let pts: Vec<HistPoint> = parse_price_history(&h).into_iter().map(|(t, p)| HistPoint { t, p, a: None }).collect();
        rec.hist.insert(i.to_string(), pts);
    }
    Ok(Fetched::Record(rec))
}

/// One UTC day of closed 1-minute bars for `symbol`, paged.
async fn fetch_symbol_day(symbol: &str, start: i64, end: i64, now: i64) -> Result<Vec<Bar>, String> {
    let mut bars: Vec<Bar> = Vec::with_capacity(1440);
    let mut cursor = start;
    let mut last_err = String::new();
    'outer: while cursor < end && cursor < now {
        let mut got = None;
        for host in KLINE_HOSTS {
            let url = format!("{host}/api/v3/klines?symbol={symbol}&interval=1m&startTime={}&endTime={}&limit=1000", cursor * 1000, end * 1000 - 1);
            match get_json(&url).await.and_then(|v| crate::vipers::gboost_planb::parse_klines(&v)) {
                Ok(b) => { got = Some(b); break; }
                Err(e) => last_err = format!("{host}: {e}"),
            }
        }
        let Some(b) = got else { return Err(last_err) };
        if b.is_empty() { break 'outer; }
        let last_open = b.last().map(|x| x.open_s).unwrap_or(cursor);
        for x in &b {
            // Only closed bars: the bar opening in the current minute is still forming.
            if x.open_s + 60 <= now { bars.push(*x); }
        }
        if last_open + 60 <= cursor { break; }
        cursor = last_open + 60;
    }
    bars.sort_by_key(|b| b.open_s);
    bars.dedup_by_key(|b| b.open_s);
    Ok(bars)
}

/// A day of BTC bars in the venue's settlement currency, as the store keeps
/// them. On a dollar venue the day's USDC/USDT bars are fetched too and the
/// BTC bars restated (`gboost_planb::bars_to_usd`), the same way the viper
/// restates its live bars, so a training row and a live decision minute see
/// the same numbers.
async fn fetch_klines_day(day: chrono::NaiveDate, now: i64) -> Result<KlineDay, String> {
    let start = day.and_hms_opt(0, 0, 0).unwrap_or_default().and_utc().timestamp();
    let end = start + 86400;
    let denomination = crate::venues::settlement_denomination();
    let mut bars = fetch_symbol_day("BTCUSDT", start, end, now).await?;
    if denomination == crate::raptors::price::MarkDenomination::Usd {
        // Factor bars from before the day too, so its first minute has the
        // same median window the viper's live fetch gives every bar.
        let lead = (crate::vipers::gboost_planb::BAR_FACTOR_MEDIAN_BARS as i64 * 60).max(crate::vipers::gboost_planb::BAR_FACTOR_MAX_GAP_SECS);
        let factors = fetch_symbol_day("USDCUSDT", start - lead, end, now)
            .await.map_err(|e| format!("USDC/USDT bars: {e}"))?;
        let (usd, skipped) = crate::vipers::gboost_planb::bars_to_usd(&bars, &factors);
        if skipped > 0 {
            warn!("GBoost plan-B pipeline: {skipped} BTC bar(s) on {day} had no USDC/USDT factor and were left out of the store");
        }
        bars = usd;
    }
    let bars: Vec<[f64; 5]> = bars.iter().map(|x| [x.open_s as f64, x.open, x.high, x.low, x.close]).collect();
    // A day is complete with all 1,440 bars, or once it is a full day old: a bar Binance
    // never published (an exchange pause) will not appear later, and refetching forever
    // would only spend requests. Rows across the gap are skipped by the builder.
    let settled = end <= now - 86400;
    Ok(KlineDay {
        day: day.to_string(),
        complete: bars.len() >= 1440 || settled,
        bars,
        denomination: kline_denomination_tag(denomination).to_string(),
    })
}

/// Settled funding history from `since` (exclusive), through whichever host answers.
async fn fetch_funding_since(since_s: i64) -> Result<(Vec<(i64, f64)>, &'static str), String> {
    let mut out: Vec<(i64, f64)> = Vec::new();
    let mut last_err = String::new();
    'hosts: for host in FUNDING_HOSTS {
        out.clear();
        let mut cursor_ms = since_s * 1000 + 1;
        loop {
            let url = format!("{host}/fapi/v1/fundingRate?symbol=BTCUSDT&startTime={cursor_ms}&limit=1000");
            let v = match get_json(&url).await {
                Ok(v) => v,
                Err(e) => { last_err = format!("{host}: {e}"); continue 'hosts; }
            };
            let rows = v.as_array().cloned().unwrap_or_default();
            for r in &rows {
                if let (Some(t), Some(rate)) = (r["fundingTime"].as_i64(), num(&r["fundingRate"])) {
                    out.push((t / 1000, rate));
                    cursor_ms = t + 1;
                }
            }
            if rows.len() < 1000 { return Ok((out, host)); }
        }
    }
    Err(last_err)
}

// ── Memory ───────────────────────────────────────────────────────────────────

/// What the machine and the container report about memory, each `None` where it
/// cannot be read. The gate wants headroom: what a fit can allocate right now beside
/// everything already running, which is neither the machine's size (a nominal 4 GB
/// instance reports 3.7 GB and was refused for it on 2026-09-13) nor the container's
/// limit alone (a limit is only room to the extent it is unused).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryReading {
    /// The machine: `MemTotal` and `MemAvailable` from `/proc/meminfo`.
    pub total: Option<u64>,
    pub available: Option<u64>,
    /// The container's cgroup limit and, when one applies, its usage net of page
    /// cache: the kernel reclaims cache before it kills, so, like `MemAvailable`,
    /// the room under a limit counts cache as free.
    pub limit: Option<u64>,
    pub used: Option<u64>,
}

impl MemoryReading {
    /// Memory a fit can take now: the machine's available memory, capped by what is
    /// left under the container's limit. Falls back to the machine's total where the
    /// kernel does not report `MemAvailable` (or on a developer's Mac).
    pub fn headroom(&self) -> Option<u64> {
        let machine = self.available.or(self.total);
        let container = self.limit.map(|l| l.saturating_sub(self.used.unwrap_or(0)));
        match (machine, container) {
            (Some(m), Some(c)) => Some(m.min(c)),
            (m, c) => m.or(c),
        }
    }

    /// The machine's total, or the container's limit when that is smaller: the number
    /// the status endpoint reports as `memory_bytes`.
    pub fn capacity(&self) -> Option<u64> {
        match (self.total, self.limit) {
            (Some(t), Some(l)) => Some(t.min(l)),
            (t, l) => t.or(l),
        }
    }

    /// True when the container's limit, not the machine, is what caps the headroom.
    fn container_bound(&self) -> bool {
        match (self.limit.map(|l| l.saturating_sub(self.used.unwrap_or(0))), self.available.or(self.total)) {
            (Some(c), Some(m)) => c < m,
            (Some(_), None) => true,
            _ => false,
        }
    }
}

/// `MemTotal` and `MemAvailable` from the text of `/proc/meminfo`, in bytes.
pub fn parse_meminfo(text: &str) -> (Option<u64>, Option<u64>) {
    let field = |name: &str| text.lines().find_map(|l| {
        let rest = l.strip_prefix(name)?.strip_prefix(':')?;
        rest.split_whitespace().next()?.parse::<u64>().ok().map(|kb| kb * 1024)
    });
    (field("MemTotal"), field("MemAvailable"))
}

/// One `key value` line of a cgroup `memory.stat`, in bytes.
pub fn parse_cgroup_stat(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|l| {
        let mut it = l.split_whitespace();
        if it.next()? != key { return None; }
        it.next()?.parse::<u64>().ok()
    })
}

/// Read the machine and the container. Any part that cannot be read is `None`.
pub fn read_memory() -> MemoryReading {
    let mut r = MemoryReading::default();
    // Linux: the machine.
    if let Ok(s) = std::fs::read_to_string("/proc/meminfo") {
        (r.total, r.available) = parse_meminfo(&s);
    }
    // Linux: the container (cgroup v2, then v1). v2 says "max" for no limit, v1 a
    // number near u64::MAX; neither parses as a limit. Usage is taken net of the
    // cgroup's page cache (`file` in v2, `total_cache` in v1).
    let read_u64 = |path: &str| std::fs::read_to_string(path).ok().and_then(|s| s.trim().parse::<u64>().ok());
    for (limit, used, stat, cache_key) in [
        ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory.stat", "file"),
        ("/sys/fs/cgroup/memory/memory.limit_in_bytes", "/sys/fs/cgroup/memory/memory.usage_in_bytes", "/sys/fs/cgroup/memory/memory.stat", "total_cache"),
    ] {
        if let Some(l) = read_u64(limit).filter(|v| *v < u64::MAX / 2) {
            r.limit = Some(l);
            let cache = std::fs::read_to_string(stat).ok().and_then(|s| parse_cgroup_stat(&s, cache_key)).unwrap_or(0);
            r.used = read_u64(used).map(|u| u.saturating_sub(cache));
            break;
        }
    }
    // macOS (a developer's box): sysctl gives the total; there is no cheap available.
    if r.total.is_none() && cfg!(target_os = "macos") {
        if let Ok(out) = std::process::Command::new("sysctl").args(["-n", "hw.memsize"]).output() {
            r.total = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>().ok();
        }
    }
    r
}

/// Why a training run may not start on this machine, or `None` when it may (or when
/// memory cannot be read at all: an unknown does not block training). The reason
/// names what was measured and what would fix it, and never recommends an instance
/// type the same gate would refuse.
pub fn memory_refusal(m: &MemoryReading) -> Option<String> {
    let gb = |b: u64| format!("{:.1} GB", b as f64 / (1024.0 * 1024.0 * 1024.0));
    let free = m.headroom()?;
    if free >= TRAIN_MIN_FREE_MEMORY_BYTES {
        return None;
    }
    let need = gb(TRAIN_MIN_FREE_MEMORY_BYTES);
    let why = match (m.container_bound(), m.limit, m.total) {
        (true, Some(limit), _) => format!(
            "the container's memory limit of {} leaves {}; raise the container's memory limit",
            gb(limit), gb(free),
        ),
        (_, _, Some(total)) if total < TRAIN_MIN_TOTAL_MEMORY_BYTES => format!(
            "this machine has {} free of {}; use a t3.medium (4 GB) or larger",
            gb(free), gb(total),
        ),
        (_, _, Some(total)) => format!(
            "this machine has {} free of {}, so something else is using the memory (a local LLM?); stop it or use a larger instance",
            gb(free), gb(total),
        ),
        (_, _, None) => format!("this machine has {} free; use a larger instance", gb(free)),
    };
    Some(format!("training refused: a fit needs {need} free beside the engine and {why}"))
}

// ── Status ───────────────────────────────────────────────────────────────────

/// The pipeline's state for one asset, as the API and the GBoost card see it.
#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct PipelineStatus {
    pub asset: String,
    /// `disabled` | `waiting_for_squadron` | `backfilling` | `catching_up` | `training` | `idle` | `not_this_venue`
    pub phase: String,
    pub message: String,
    pub backfill_done: usize,
    pub backfill_total: usize,
    pub backfill_missing: usize,
    pub backfill_unresolved: usize,
    pub window_from: Option<String>,
    pub window_through: Option<String>,
    pub funding_source: Option<String>,
    pub funding_through: Option<String>,
    /// The most recent standing error, or `None` when nothing is currently failing.
    /// Derived from `errors`, so a failure that has since healed does not linger: on
    /// 2026-09-13 production's backfill got one 429 on a May market, fetched it on the
    /// next pass as designed, and kept showing the 429 on the card for hours.
    pub last_error: Option<String>,
    /// Standing errors by source (`funding`, `bars`, `market:<window>`, `write`), each
    /// cleared when that source next succeeds or, for a market, once its record is on
    /// disk. A persistent failure stays here until it stops failing.
    #[serde(default)]
    pub errors: BTreeMap<String, String>,
    /// Sources a venue refuses by policy (HTTP 451: Binance's futures host does not
    /// serve US addresses), by source. Not errors: the pipeline zeroes the columns
    /// those sources feed (`partial_columns`) and the model it trains matches what
    /// the instance can serve, so the card states the fact instead of showing a
    /// "last error" for the life of a US box (customer ticket, 2026-10-26).
    #[serde(default)]
    pub region_notes: BTreeMap<String, String>,
    /// The machine's memory (or the container's limit when smaller), the headroom a
    /// fit could take at the last check, and why training is refused when that is too
    /// little (`phase` is then `memory_too_small`).
    pub memory_bytes: Option<u64>,
    #[serde(default)]
    pub memory_available_bytes: Option<u64>,
    pub memory_refusal: Option<String>,
    pub last_cycle: Option<CycleReport>,
    pub next_train_at: Option<String>,
    pub squadron_id: Option<String>,
    pub updated_at: String,
}

impl PipelineStatus {
    /// Record that `source` is failing now. `last_error` shows it until it heals,
    /// except a region block (HTTP 451), which is filed under `region_notes` and
    /// never shown as an error.
    pub fn note_error(&mut self, source: &str, message: String) {
        if is_region_block(&message) {
            self.region_notes.insert(source.to_string(), message);
            if self.errors.remove(source).is_some() {
                self.refresh_last_error();
            }
            return;
        }
        self.region_notes.remove(source);
        self.errors.insert(source.to_string(), message.clone());
        self.last_error = Some(message);
    }

    /// `source` succeeded: its standing error or region note, if any, is over.
    pub fn clear_error(&mut self, source: &str) {
        self.region_notes.remove(source);
        if self.errors.remove(source).is_some() {
            self.refresh_last_error();
        }
    }

    /// Drop every `market:<w>` error whose record `exists` on disk now, however it got
    /// there (a later pass, a retry). What remains is still genuinely missing.
    pub fn reconcile_market_errors(&mut self, exists: impl Fn(i64) -> bool) {
        let before = self.errors.len();
        self.errors.retain(|k, _| !k.strip_prefix("market:").and_then(|w| w.parse::<i64>().ok()).is_some_and(&exists));
        if self.errors.len() != before {
            self.refresh_last_error();
        }
    }

    fn refresh_last_error(&mut self) {
        // With no insertion order kept, any standing error is a fair "current trouble";
        // the map itself is on the status endpoint for the full picture.
        self.last_error = self.errors.values().next_back().cloned();
    }
}

/// HTTP 451 is a policy refusal of this address, not a fault that will heal.
fn is_region_block(message: &str) -> bool {
    message.contains("HTTP 451")
}

/// The card's name for a blocked source (`note_error` keys).
fn region_source_name(source: &str) -> &str {
    match source {
        "funding" => "funding history",
        "metrics" => "futures open interest and taker ratio",
        "metrics_live" => "live futures open interest and taker ratio",
        other => other,
    }
}

static STATUS: OnceLock<Mutex<HashMap<String, PipelineStatus>>> = OnceLock::new();

fn status_map() -> &'static Mutex<HashMap<String, PipelineStatus>> {
    STATUS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn update_status(asset: &str, f: impl FnOnce(&mut PipelineStatus)) {
    let mut map = match status_map().lock() { Ok(m) => m, Err(p) => p.into_inner() };
    let st = map.entry(asset.to_ascii_lowercase()).or_insert_with(|| PipelineStatus { asset: asset.to_ascii_lowercase(), ..Default::default() });
    f(st);
    st.updated_at = rfc3339(Utc::now().timestamp());
}

/// The full pipeline state for `GET /api/gboost/planb/status`.
pub fn snapshot(asset: &str) -> Option<PipelineStatus> {
    let map = match status_map().lock() { Ok(m) => m, Err(p) => p.into_inner() };
    map.get(&asset.to_ascii_lowercase()).cloned()
}

/// One line for the GBoost card: what the pipeline is doing now, and what the last
/// cycle decided.
pub fn status_line(asset: &str) -> Option<String> {
    let st = snapshot(asset)?;
    let now_line = match st.phase.as_str() {
        "backfilling" => format!(
            "backfilling training data: {} of {} markets{}",
            st.backfill_done, st.backfill_total,
            if st.backfill_total > 0 { format!(" ({}%)", st.backfill_done * 100 / st.backfill_total) } else { String::new() },
        ),
        "training" => "training and validating a candidate model".to_string(),
        "catching_up" => "fetching newly resolved markets".to_string(),
        "recording" => format!(
            "recording this venue's hourly markets for training: {} of {} settled (the venue publishes no history to backfill from)",
            st.backfill_done, st.backfill_total,
        ),
        "waiting_for_squadron" => "training waits for a BTC squadron (the plan knobs come from it)".to_string(),
        "disabled" => "in-engine training is off".to_string(),
        "memory_too_small" => st.memory_refusal.clone().unwrap_or_else(|| "training refused: too little memory".to_string()),
        "idle" => match &st.next_train_at {
            Some(t) => format!("data current; next training at {}", fmt_et(t)),
            None => "data current".to_string(),
        },
        other => other.to_string(),
    };
    let last = st.last_cycle.as_ref().map(|c| match c.decision.as_str() {
        "adopted" | "shadow_adopted" => format!("last cycle {}: {}", fmt_et(&c.finished_at), c.detail),
        _ => format!("last cycle {} ({}): {}", fmt_et(&c.finished_at), c.decision.replace('_', " "), c.detail),
    });
    let region = (!st.region_notes.is_empty()).then(|| format!(
        "not served from this region (HTTP 451): {}; those feature columns stay zero by design",
        st.region_notes.keys().map(|k| region_source_name(k)).collect::<Vec<_>>().join(", "),
    ));
    let err = st.last_error.as_ref().map(|e| format!("last error: {e}"));
    Some([Some(now_line), last, region, err].into_iter().flatten().collect::<Vec<_>>().join(" | "))
}

fn fmt_et(rfc: &str) -> String {
    DateTime::parse_from_rfc3339(rfc)
        .map(|d| d.with_timezone(&chrono_tz::America::New_York).format("%Y-%m-%d %H:%M ET").to_string())
        .unwrap_or_else(|_| rfc.to_string())
}

// ── Knobs ────────────────────────────────────────────────────────────────────

/// Instance-wide training knobs, from the global config row (their schema group is
/// Global-scoped and rendered in Setup).
#[derive(Clone, Copy, Debug)]
pub struct TrainingKnobs {
    pub enabled: bool,
    pub auto_adopt: bool,
    pub window_days: i64,
    pub holdout_days: i64,
    pub retrain_hours: i64,
    pub min_trades: usize,
    pub min_win: f64,
    pub budget: f64,
    /// The shadow record's target size, carried here so the adoption decision
    /// can tell a model mid-experiment from one that has finished.
    pub shadow_min_trades: usize,
}

impl TrainingKnobs {
    pub fn from_config(dc: &DynamicConfig) -> Self {
        Self {
            enabled: dc.gboost_planb_training_enabled,
            auto_adopt: dc.gboost_planb_auto_adopt,
            window_days: dc.gboost_planb_train_window_days.max(1),
            holdout_days: dc.gboost_planb_holdout_days.max(1),
            retrain_hours: dc.gboost_planb_retrain_hours.max(1),
            min_trades: dc.gboost_planb_gate_min_trades.max(1) as usize,
            min_win: dc.gboost_planb_gate_min_win_rate.to_f64().unwrap_or(0.53),
            budget: dc.gboost_planb_budget.to_f64().unwrap_or(2.0),
            shadow_min_trades: dc.gboost_planb_shadow_min_trades.max(1) as usize,
        }
    }
}

fn training_knobs() -> TrainingKnobs {
    match crate::helpers::dynamic_config::global_config_tx() {
        Some(tx) => TrainingKnobs::from_config(&tx.borrow()),
        None => TrainingKnobs::from_config(&DynamicConfig::default()),
    }
}

/// The plan knobs of the asset's deployed squadron, and the fee rate. Squadron ids
/// begin with the asset slug; the first registered one is used and named in the status.
fn squadron_plan(asset: &str) -> Option<(String, Plan)> {
    let prefix = format!("{}-", asset.to_ascii_lowercase());
    let id = crate::helpers::dynamic_config::registered_squadron_ids()
        .into_iter()
        .find(|id| id == &asset.to_ascii_lowercase() || id.starts_with(&prefix))?;
    let dc = crate::helpers::dynamic_config::squadron_config_snapshot(&id)?;
    // The venue's rate from the global knob, the same figure the live gate and
    // the ledger use; the squadron row's copy is not kept in step with it.
    let fee = crate::venues::taker_fee_rate().to_f64().unwrap_or(0.07);
    Some((id, Plan::from_config(&dc, fee)))
}

// ── The loop ─────────────────────────────────────────────────────────────────

/// Catch the data store up to the last resolved market. Returns whether every window
/// in range has a record.
async fn catch_up(asset: &str, dir: &DataDir, knobs: &TrainingKnobs, now: i64) -> bool {
    let from = floor_hour(now) - knobs.window_days * 86400;
    let last_resolved = floor_hour(now - 3600 - RESOLUTION_GRACE_SECS);
    let _ = std::fs::create_dir_all(dir.markets());
    let _ = std::fs::create_dir_all(dir.klines());
    let source = store_source();
    if source == StoreSource::Recorder {
        // Say so from the first pass: the bars and funding below take minutes to
        // fetch and the card would otherwise keep the previous phase's text.
        update_status(asset, |s| {
            s.phase = "recording".into();
            if s.backfill_total == 0 { s.backfill_total = MIN_RECORDED_MARKETS; }
        });
    }

    // Funding first: cheap, and every row wants it.
    let mut funding: Vec<(i64, f64)> = read_json(&dir.funding()).unwrap_or_default();
    let since = funding.last().map(|x| x.0).unwrap_or(from - 86400);
    if since < now - 8 * 3600 || funding.is_empty() {
        match fetch_funding_since(if funding.is_empty() { from - 86400 } else { since }).await {
            Ok((more, host)) => {
                funding.extend(more);
                funding.sort_by_key(|x| x.0);
                funding.dedup_by_key(|x| x.0);
                if let Err(e) = write_json_atomically(&dir.funding(), &funding) {
                    warn!("GBoost plan-B pipeline [{asset}]: cannot write funding.json: {e}");
                }
                let through = funding.last().map(|x| rfc3339(x.0));
                update_status(asset, |s| { s.funding_source = Some(host.to_string()); s.funding_through = through; s.clear_error("funding"); });
            }
            Err(e) => {
                warn!("GBoost plan-B pipeline [{asset}]: funding history unavailable ({e}); rows will carry no funding until it is");
                update_status(asset, |s| s.note_error("funding", format!("funding history unavailable: {e}")));
            }
        }
    }

    // Bars by UTC day.
    let mut day = utc_day(from - KLINE_LEAD_DAYS * 86400);
    let today = utc_day(now);
    while day <= today {
        let path = dir.kline_day(day);
        let have: Option<KlineDay> = read_json(&path).ok();
        let expected = expected_kline_denomination();
        let refetch = match &have {
            None => true,
            // A day stored in the other currency (every Kalshi day before
            // 2026-10-18 is USDT) is fetched again and restated.
            Some(d) if !kline_day_matches(d, expected) => true,
            Some(d) => !d.complete && day < today || (day == today && d.bars.last().map(|b| b[0] as i64 + 120 <= now).unwrap_or(true)),
        };
        if refetch {
            match fetch_klines_day(day, now).await {
                Ok(d) => {
                    match write_json_atomically(&path, &d) {
                        Ok(()) => update_status(asset, |s| { s.clear_error("bars"); s.clear_error("write"); }),
                        Err(e) => {
                            warn!("GBoost plan-B pipeline [{asset}]: cannot write {}: {e}", path.display());
                            update_status(asset, |s| s.note_error("write", format!("cannot write {}: {e}", path.display())));
                        }
                    }
                }
                Err(e) => {
                    warn!("GBoost plan-B pipeline [{asset}]: Binance bars for {day} unavailable ({e})");
                    update_status(asset, |s| s.note_error("bars", format!("Binance bars for {day} unavailable: {e}")));
                    break;
                }
            }
        }
        let Some(next) = day.succ_opt() else { break };
        day = next;
    }

    // Futures metrics by UTC day from the archive, then the live tail from fapi.
    let _ = std::fs::create_dir_all(dir.metrics());
    let mut mday = utc_day(from - KLINE_LEAD_DAYS * 86400);
    let published_through = utc_day(now - 86400);
    while mday <= published_through {
        let path = dir.metrics_day(mday);
        if read_json::<MetricsDay>(&path).is_err() {
            match fetch_metrics_day(mday).await {
                Ok(Some(d)) => {
                    if let Err(e) = write_json_atomically(&path, &d) {
                        warn!("GBoost plan-B pipeline [{asset}]: cannot write {}: {e}", path.display());
                        update_status(asset, |s| s.note_error("write", format!("cannot write {}: {e}", path.display())));
                    } else {
                        update_status(asset, |s| s.clear_error("metrics"));
                    }
                }
                // Not published yet: the live tail covers it; try again next pass.
                Ok(None) => break,
                Err(e) => {
                    warn!("GBoost plan-B pipeline [{asset}]: futures metrics for {mday} unavailable ({e}); rows there carry no open interest or taker ratio until they are");
                    update_status(asset, |s| s.note_error("metrics", format!("futures metrics for {mday} unavailable: {e}")));
                    break;
                }
            }
        }
        let Some(next) = mday.succ_opt() else { break };
        mday = next;
    }
    {
        let (oi, _) = load_metrics(dir);
        let since = oi.last().map(|x| x.0 - 3600).unwrap_or(now - 30 * 86400);
        match fetch_derivs_live_since(since).await {
            Ok(tail) => {
                if let Err(e) = write_json_atomically(&dir.metrics_live(), &tail) {
                    warn!("GBoost plan-B pipeline [{asset}]: cannot write {}: {e}", dir.metrics_live().display());
                }
                update_status(asset, |s| s.clear_error("metrics_live"));
            }
            Err(e) => {
                // The newest day then has no values and `partial_columns` zeroes the
                // four columns, so the model this instance trains matches what it can serve.
                warn!("GBoost plan-B pipeline [{asset}]: live open interest and taker ratio unavailable ({e}); the newest day carries none and the columns stay zeroed");
                update_status(asset, |s| s.note_error("metrics_live", format!("live futures metrics unavailable: {e}")));
            }
        }
    }
    // Markets: oldest first. Progress is reported as it goes.
    let windows: Vec<i64> = (floor_hour(from)..=last_resolved).step_by(3600).collect();
    let mut missing = 0usize;
    let mut done = 0usize;
    let mut todo: Vec<i64> = Vec::new();
    for &w in &windows {
        match read_json::<MarketRecord>(&dir.market(w)) {
            // [B170] A market recorded missing under a slug that is no longer
            // this window's (the dated hourly slug Polymarket stopped answering
            // on 2026-11-17) is fetched again under the right one, once.
            Ok(r) if r.missing && r.slug != slug_for(w) => todo.push(w),
            // [B172] An hour the intl loop recorded live is settled from Gamma,
            // which also supplies its tape; the recorded book mids are kept.
            // Bounded by the give-up time: past it Gamma's answer is final, and an
            // hour it never settled stays unscored rather than refetched each pass.
            Ok(r) if source == StoreSource::Gamma && r.recorded_live && !r.missing && r.up_won().is_none()
                && now < w + 3600 + UNRESOLVED_GIVE_UP_SECS => todo.push(w),
            Ok(r) => { done += 1; if r.missing { missing += 1; } }
            Err(_) => todo.push(w),
        }
    }
    let total = windows.len();
    let phase = if todo.len() > 24 { "backfilling" } else { "catching_up" };
    update_status(asset, |s| {
        s.phase = phase.to_string();
        s.backfill_done = done; s.backfill_total = total; s.backfill_missing = missing; s.backfill_unresolved = 0;
        s.window_from = Some(rfc3339(from)); s.window_through = Some(rfc3339(last_resolved + 3600));
    });
    let mut unresolved = 0usize;
    let mut fetched_this_pass = 0usize;
    if source != StoreSource::Gamma {
        // Records written live by the venue loop's recorder (`gboost_planb_record`),
        // one per hourly market it flew, are settled here from the venue through
        // its installed resolver. On a venue without public history that is all
        // there is to fetch; on one with it, the windows the squadron did not fly
        // are fetched below.
        let now_s = Utc::now().timestamp();
        for &w in &windows {
            let path = dir.market(w);
            let Ok(mut rec) = read_json::<MarketRecord>(&path) else { continue };
            if rec.missing || rec.up_won().is_some() { continue; }
            if now_s < w + 3600 + RESOLUTION_GRACE_SECS { unresolved += 1; continue; }
            let Some(tok) = rec.tokens.first().cloned() else { continue };
            match crate::venues::core::resolve_leg("", &crate::venues::core::MarketId::new(&tok)).await {
                Some(crate::venues::core::TokenResolution::Resolved(px)) => {
                    rec.outcome_prices = Some(crate::vipers::gboost_planb_record::outcome_prices(px >= rust_decimal::Decimal::new(5, 1)));
                    if let Err(e) = write_json_atomically(&path, &rec) {
                        warn!("GBoost plan-B pipeline [{asset}]: cannot write market {w}: {e}");
                        update_status(asset, |s| s.note_error("write", format!("cannot write market {w}: {e}")));
                        break;
                    }
                    fetched_this_pass += 1;
                }
                // A market the venue never settles is written off unscored, as the
                // fetcher writes one Gamma never flips: a row with no outcome is not
                // a row with a guessed one.
                _ if now_s > w + 3600 + UNRESOLVED_GIVE_UP_SECS => {
                    rec.missing = true;
                    missing += 1;
                    let _ = write_json_atomically(&path, &rec);
                }
                _ => unresolved += 1,
            }
        }
        if fetched_this_pass > 0 {
            info!("GBoost plan-B pipeline [{asset}]: {fetched_this_pass} recorded market(s) settled; {done} window(s) on disk of {total} in the training window");
        }
        if source == StoreSource::Recorder {
            update_status(asset, |s| { s.backfill_done = done; s.backfill_missing = missing; s.backfill_unresolved = unresolved; s.phase = "recording".into(); });
            // Nothing to backfill: the store is as complete as the hours this instance flew.
            return true;
        }
        // Records the loop wrote before it kept asks take them from the venue's
        // quotes, once, so the fold is not a mix of real asks and mid plus half a
        // cent for as long as those records are in it. A record whose minutes
        // have no candle keeps its estimate, and is not asked about again.
        let mut given_quotes = 0usize;
        for &w in &windows {
            if !training_knobs().enabled { break; }
            let path = dir.market(w);
            let Ok(mut rec) = read_json::<MarketRecord>(&path) else { continue };
            if !rec.recorded_live || rec.missing || rec.quotes_checked || rec.has_quotes() || rec.hist.values().all(|h| h.is_empty()) { continue; }
            match crate::venues::fetch_hourly_quotes(asset, &rec.slug, w).await {
                Ok(quotes) => {
                    let added = merge_quotes(&mut rec, &quotes);
                    // Asked once, matched or not.
                    rec.quotes_checked = true;
                    if let Err(e) = write_json_atomically(&path, &rec) {
                        warn!("GBoost plan-B pipeline [{asset}]: cannot write market {w}: {e}");
                        break;
                    }
                    if added { given_quotes += 1; }
                }
                Err(e) => {
                    warn!("GBoost plan-B pipeline [{asset}]: quotes for recorded market {} ({w}) not fetched: {e}", rec.slug);
                    update_status(asset, |s| s.note_error(&format!("quotes:{w}"), format!("{}: {e}", rec.slug)));
                }
            }
        }
        if given_quotes > 0 {
            info!("GBoost plan-B pipeline [{asset}]: {given_quotes} recorded market(s) given the venue's asks");
        }
        fetched_this_pass = 0;
        update_status(asset, |s| { s.backfill_done = done; s.backfill_missing = missing; s.backfill_unresolved = unresolved; });
    }
    for w in todo {
        // The operator can stop a long backfill from the Control Tower.
        if !training_knobs().enabled { break; }
        match fetch_window(source, dir, asset, w, Utc::now().timestamp()).await {
            Ok(Fetched::Record(rec)) => {
                let rec = match read_json::<MarketRecord>(&dir.market(w)) {
                    Ok(recorded) if source == StoreSource::Gamma && recorded.recorded_live && !recorded.missing && recorded.up_won().is_none() => {
                        // [B172] A recorded hour is not given up for a Gamma miss:
                        // a lookup that found no market is retried until the
                        // give-up time, which bounds the re-queue.
                        if rec.missing {
                            unresolved += 1;
                            update_status(asset, |s| { s.backfill_unresolved = unresolved; });
                            continue;
                        }
                        if rec.tokens != recorded.tokens {
                            warn!(
                                "GBoost plan-B pipeline [{asset}]: recorded market {} ({w}) has legs {:?} but Gamma lists {:?}; its recorded mids are replaced by the fetched history",
                                recorded.slug, recorded.tokens, rec.tokens,
                            );
                        }
                        settle_recorded(recorded, rec)
                    }
                    _ => rec,
                };
                if rec.missing { missing += 1; }
                if let Err(e) = write_json_atomically(&dir.market(w), &rec) {
                    warn!("GBoost plan-B pipeline [{asset}]: cannot write market {w}: {e}");
                    update_status(asset, |s| s.note_error("write", format!("cannot write market {w}: {e}")));
                    break;
                }
                done += 1;
                fetched_this_pass += 1;
                update_status(asset, |s| { s.clear_error("write"); s.clear_error(&format!("market:{w}")); });
            }
            Ok(Fetched::NotResolved) => unresolved += 1,
            Err(e) => {
                warn!("GBoost plan-B pipeline [{asset}]: market {} ({w}) not fetched: {e}", window_name(source, w));
                update_status(asset, |s| s.note_error(&format!("market:{w}"), format!("{}: {e}", window_name(source, w))));
            }
        }
        update_status(asset, |s| { s.backfill_done = done; s.backfill_missing = missing; s.backfill_unresolved = unresolved; });
    }
    if fetched_this_pass > 0 {
        info!("GBoost plan-B pipeline [{asset}]: {fetched_this_pass} market(s) fetched; {done} of {total} windows on disk ({missing} without a market)");
    }
    // A market that failed on an earlier pass and is on disk now is no longer trouble.
    update_status(asset, |s| s.reconcile_market_errors(|w| dir.market(w).exists()));

    // Prune records that have slid out of the window.
    if let Ok(entries) = std::fs::read_dir(dir.markets()) {
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(w) = name.strip_suffix(".json").and_then(|s| s.parse::<i64>().ok()) {
                if w < from - PRUNE_SLACK_SECS { let _ = std::fs::remove_file(e.path()); }
            }
        }
    }
    done + unresolved >= total
}

/// Does this build's venue publish the history THIS MODULE'S fetcher reads
/// (Gamma, the data API)? Only Polymarket International. It no longer decides
/// the live viper's price source: every venue scores on its own minute samples
/// of the book since [B172]. Which store a venue backfills from is [`store_source`].
pub fn has_public_history() -> bool {
    crate::venues::ledger_venue() == TRAINED_VENUE
}

/// Where this venue's training store comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreSource {
    /// Polymarket International: Gamma and the data API, fetched here, plus the
    /// hours the intl loop recorded live, settled from Gamma ([B172]).
    Gamma,
    /// The venue's own public history of settled hourly markets and their
    /// per-minute quotes, through `venues::fetch_hourly_history` (Kalshi).
    /// Hours the squadron flew keep the recorder's own record, prints included;
    /// the rest of the window is fetched.
    VenueHistory,
    /// Written live by the venue loop's recorder, nothing to backfill
    /// (Polymarket US).
    Recorder,
}

pub fn store_source() -> StoreSource {
    if has_public_history() { StoreSource::Gamma }
    else if crate::venues::publishes_hourly_history() { StoreSource::VenueHistory }
    else { StoreSource::Recorder }
}

/// A venue's history as the store's record: the mids and asks of its two-sided
/// minutes (the NO leg is the complement), the venue's leg ids, strike and
/// settlement, no tape. `recorded_live` is false: this is fetched history, held
/// to the fetched records' 20-point floor.
pub fn record_from_history(w: i64, h: &crate::venues::core::HourlyHistory) -> MarketRecord {
    let yes: Vec<HistPoint> = h.quotes.iter()
        .map(|q| HistPoint { t: q.t, p: (q.yes_bid + q.yes_ask) / 2.0, a: Some(q.yes_ask) }).collect();
    let no: Vec<HistPoint> = h.quotes.iter()
        .map(|q| HistPoint { t: q.t, p: 1.0 - (q.yes_bid + q.yes_ask) / 2.0, a: Some(1.0 - q.yes_bid) }).collect();
    MarketRecord {
        slug: h.ticker.clone(),
        missing: false,
        window_start: rfc3339(w),
        condition_id: None,
        tokens: vec![h.yes_token.clone(), h.no_token.clone()],
        outcome_prices: h.up_won.map(crate::vipers::gboost_planb_record::outcome_prices),
        closed: Some(true),
        end_date: Some(rfc3339(w + 3600)),
        tape: Vec::new(),
        hist: HashMap::from([("0".to_string(), yes), ("1".to_string(), no)]),
        strike: h.strike,
        recorded_live: false,
        quotes_checked: false,
    }
}

/// The underlying's price at the window's open, from the bars on disk (the
/// window's own bar, in the venue's settlement currency), for picking the
/// at-the-money strike the squadron would have flown.
fn spot_at_open(dir: &DataDir, w: i64) -> Option<f64> {
    let day: KlineDay = read_json(&dir.kline_day(utc_day(w))).ok()?;
    day.bars.iter().find(|b| b[0] as i64 == w).map(|b| b[1]).filter(|p| p.is_finite() && *p > 0.0)
}

/// Give a record written live before the recorder kept asks the venue's own
/// quotes: each sampled point takes the ask of the candle closing at or just
/// before it (the recorder's sample is the first tick of a minute, the candle
/// closing at that minute's start is the book an instant earlier). Returns
/// whether anything was added.
pub fn merge_quotes(rec: &mut MarketRecord, quotes: &[crate::venues::core::HistoryQuote]) -> bool {
    if quotes.is_empty() { return false; }
    let by_t: Vec<(i64, (f64, f64))> = quotes.iter().map(|q| (q.t, (q.yes_bid, q.yes_ask))).collect();
    let mut added = false;
    for (side, h) in [("0", 0usize), ("1", 1usize)] {
        let Some(pts) = rec.hist.get_mut(side) else { continue };
        for p in pts.iter_mut().filter(|p| p.a.is_none()) {
            let Some((i, (bid, ask))) = last_at(&by_t, p.t) else { continue };
            if p.t - by_t[i].0 > MID_STALE_SECS { continue; }
            p.a = Some(if h == 0 { ask } else { 1.0 - bid });
            added = true;
        }
    }
    added
}

/// One window from wherever this venue's store is backfilled.
async fn fetch_window(source: StoreSource, dir: &DataDir, underlying: &str, w: i64, now: i64) -> Result<Fetched, String> {
    use crate::venues::core::HistoryFetch;
    match source {
        StoreSource::Gamma => fetch_market(w, now).await,
        StoreSource::VenueHistory => Ok(match crate::venues::fetch_hourly_history(underlying, w, now, spot_at_open(dir, w)).await? {
            HistoryFetch::Market(h) => Fetched::Record(record_from_history(w, &h)),
            HistoryFetch::NotResolved => Fetched::NotResolved,
            // The venue ran no hourly market that hour: a missing record, as the
            // Gamma fetch writes one, so the hour is not asked for again.
            HistoryFetch::NoMarket => Fetched::Record(MarketRecord { slug: format!("{underlying}-{w}"), missing: true, window_start: rfc3339(w), ..Default::default() }),
        }),
        StoreSource::Recorder => Ok(Fetched::NotResolved),
    }
}

/// [B172] A live-recorded hour given Gamma's settlement: the outcome, the
/// market's ids and tape from `fetched`, the book mids and asks the loop
/// recorded kept, which are what the live viper scores on. The recorded strike
/// stands when it has one. Anything but an unsettled live record yields
/// `fetched` unchanged, and so does a fetch that found no market (the hour is
/// then not one Gamma can settle; the missing record stops it being asked for)
/// or one whose legs are not the recorded legs in the recorded order, since the
/// recorded series are keyed by that order.
pub fn settle_recorded(recorded: MarketRecord, fetched: MarketRecord) -> MarketRecord {
    if !recorded.recorded_live || recorded.missing || recorded.up_won().is_some() || fetched.missing
        || recorded.tokens != fetched.tokens
    {
        return fetched;
    }
    MarketRecord {
        condition_id: fetched.condition_id,
        outcome_prices: fetched.outcome_prices,
        closed: fetched.closed,
        end_date: fetched.end_date,
        tape: fetched.tape,
        strike: recorded.strike.or(fetched.strike),
        ..recorded
    }
}

/// The name a window goes by in a log line.
fn window_name(source: StoreSource, w: i64) -> String {
    match source { StoreSource::Gamma => slug_for(w), _ => rfc3339(w) }
}

/// How many settled recorded markets a venue without public history needs on disk
/// before a training cycle is worth running. Two days of hourly markets: with
/// `effective_holdout_days` keeping a third of a young store as the fold, a
/// one-day fold leaves about a day of markets to fit and calibrate on, which
/// clears the row floors when the usual share of asks is in the plan's band
/// (the hard minimum of ten training markets needs about 36 on disk).
///
/// This used to be a week, on the argument that the gate would refuse anything
/// trained on less. It would, and that is not the point: a candidate stamped for
/// this venue serves in the shadow lane whether or not it clears the gate, and
/// its shadow record counts toward promotion, which a model carried over from
/// another venue's never can (`stranded_here`). Waiting a week for a model the
/// gate was always going to refuse only delayed the record that matters, and
/// with the default fourteen-day holdout the week was inside the fold anyway, so
/// the first cycle that could fit anything was two weeks out. A cycle that still
/// lacks rows says so on the card, with the counts, which is more useful than a
/// countdown.
pub const MIN_RECORDED_MARKETS: usize = 2 * 24;

/// Settled records this venue's loop recorded, in `dir`'s training window. Only
/// live-recorded records count: a fetched record in the directory would be another
/// venue's history and is not evidence about this one.
pub fn settled_records(dir: &DataDir, from: i64) -> usize {
    let Ok(entries) = std::fs::read_dir(dir.markets()) else { return 0 };
    entries.flatten().filter(|e| {
        let name = e.file_name().to_string_lossy().into_owned();
        let Some(w) = name.strip_suffix(".json").and_then(|s| s.parse::<i64>().ok()) else { return false };
        w >= from && read_json::<MarketRecord>(&e.path()).ok().is_some_and(|r| r.recorded_live && !r.missing && r.up_won().is_some())
    }).count()
}

/// Seconds after a cycle until the next one is due.
///
/// A cycle that found too little data to fit anything (`insufficient_data`) is
/// retried hourly rather than after `retrain_hours`: it cost no fit, the store
/// grows one market an hour, and the operator who changed the plan on 2026-10-26
/// (holdout 0 rows on the immediate retrain) would otherwise have waited the full
/// interval with no model in service.
pub(crate) fn retrain_interval_secs(decision: &str, retrain_hours: i64) -> i64 {
    let scheduled = retrain_hours.max(1) * 3600;
    if decision == "insufficient_data" { scheduled.min(INSUFFICIENT_DATA_RETRY_SECS) } else { scheduled }
}

/// The pipeline for one asset. Runs forever; supervised by `main.rs`.
pub async fn run_pipeline(asset: String) {
    let asset = asset.to_ascii_lowercase();
    let dir = DataDir::new(&asset);
    let serving_path = model_path(&asset);
    let _ = std::fs::create_dir_all(&dir.root);
    // A restart shows the last cycle's outcome rather than nothing, and does not retrain
    // at once: the schedule counts from the persisted cycle.
    let persisted: Option<CycleReport> = read_json(&dir.status()).ok();
    update_status(&asset, |s| { s.phase = "starting".into(); s.last_cycle = persisted.clone(); });
    let mut last_cycle: Option<CycleReport> = persisted;
    info!("GBoost plan-B pipeline [{asset}]: started; data under {}, serving model {}", dir.root.display(), serving_path.display());

    loop {
        // A retired instance stops writing training data and models, so the
        // migration backup copies a folder nothing is changing.
        if crate::helpers::migration::is_retired() {
            update_status(&asset, |s| { s.phase = "retired".into(); s.next_train_at = None; });
            tokio::time::sleep(Duration::from_secs(60)).await;
            continue;
        }
        let knobs = training_knobs();
        if !knobs.enabled {
            update_status(&asset, |s| { s.phase = "disabled".into(); s.next_train_at = None; });
            tokio::time::sleep(Duration::from_secs(60)).await;
            continue;
        }
        let Some((squadron_id, plan)) = squadron_plan(&asset) else {
            update_status(&asset, |s| { s.phase = "waiting_for_squadron".into(); s.squadron_id = None; });
            tokio::time::sleep(Duration::from_secs(60)).await;
            continue;
        };
        update_status(&asset, |s| s.squadron_id = Some(squadron_id.clone()));
        let now = Utc::now().timestamp();
        let complete = catch_up(&asset, &dir, &knobs, now).await;
        if store_source() == StoreSource::Recorder {
            let settled = settled_records(&dir, floor_hour(now) - knobs.window_days * 86400);
            if settled < MIN_RECORDED_MARKETS {
                // Status, not an error: the store fills one hourly market at a time
                // and the card says how far along it is (`status_line`).
                update_status(&asset, |s| {
                    s.phase = "recording".into();
                    s.next_train_at = None;
                    s.backfill_done = settled;
                    s.backfill_total = MIN_RECORDED_MARKETS;
                });
                tokio::time::sleep(Duration::from_secs(CATCHUP_INTERVAL_SECS)).await;
                continue;
            }
        }

        let plan_changed = last_cycle.as_ref().and_then(|c| c.plan).is_some_and(|p| p != plan)
            || form_changed(last_cycle.as_ref());
        // A refusal is not a cycle: it does not push the schedule.
        let due_at = last_cycle.as_ref()
            .filter(|c| c.decision != "refused")
            .and_then(|c| DateTime::parse_from_rfc3339(&c.finished_at).ok().map(|t| t.timestamp() + retrain_interval_secs(&c.decision, knobs.retrain_hours)));
        let due = complete && (plan_changed || due_at.is_none_or(|t| now >= t));
        update_status(&asset, |s| {
            s.phase = if complete { "idle".into() } else { s.phase.clone() };
            s.next_train_at = if complete && !due { due_at.map(rfc3339) } else { None };
        });
        let memory = read_memory();
        let refusal = memory_refusal(&memory);
        update_status(&asset, |s| {
            s.memory_bytes = memory.capacity();
            s.memory_available_bytes = memory.headroom();
            s.memory_refusal = refusal.clone();
        });
        if let Some(why) = refusal.filter(|_| due) {
            // The data stays current and the serving model keeps trading; only the fit is
            // refused, and the card says why. Checked again next pass, so a resize takes.
            if !last_cycle.as_ref().is_some_and(|c| c.decision == "refused" && c.detail == why) {
                warn!("GBoost plan-B pipeline [{asset}]: {why}");
                let rep = CycleReport { decision: "refused".into(), detail: why.clone(), started_at: rfc3339(now), finished_at: rfc3339(now), plan: Some(plan), model_form: TRAINED_FORM.stamp().to_string(), ..Default::default() };
                let _ = write_json_atomically(&dir.status(), &rep);
                last_cycle = Some(rep.clone());
                update_status(&asset, |s| s.last_cycle = Some(rep));
            }
            update_status(&asset, |s| { s.phase = "memory_too_small".into(); s.next_train_at = None; });
            tokio::time::sleep(Duration::from_secs(CATCHUP_INTERVAL_SECS)).await;
            continue;
        }
        if due {
            update_status(&asset, |s| { s.phase = "training".into(); s.next_train_at = None; });
            info!(
                "GBoost plan-B pipeline [{asset}]: training cycle starting ({}; plan {}, window {} d, holdout {} d, budget {})",
                if plan_changed { "the plan or the model form changed" } else { "scheduled" }, plan.label(), knobs.window_days, knobs.holdout_days, knobs.budget,
            );
            let inputs = CycleInputs {
                asset: asset.clone(),
                dir: dir.clone(),
                serving_path: serving_path.clone(),
                plan,
                now,
                window_days: knobs.window_days,
                holdout_days: knobs.holdout_days,
                min_trades: knobs.min_trades,
                min_win: knobs.min_win,
                budget: knobs.budget,
                auto_adopt: knobs.auto_adopt,
                threads: fit_threads(),
                fit_memory_limit_gb: FIT_MEMORY_LIMIT_GB,
                // Read here rather than in the blocking cycle: the record lives
                // in SQLite and the cycle runs on a native thread with no
                // runtime to await on.
                incumbent_shadow_trades: shadow_trades_recorded(&asset, &serving_path, &plan).await,
                shadow_min_trades: knobs.shadow_min_trades,
            };
            let (tx, rx) = tokio::sync::oneshot::channel();
            let spawned = std::thread::Builder::new()
                .name(format!("gboost-planb-trainer-{asset}"))
                .spawn(move || { let _ = tx.send(run_cycle_blocking(&inputs)); });
            let report = match spawned {
                Ok(_) => match rx.await {
                    Ok(r) => r,
                    Err(_) => CycleReport { decision: "error".into(), detail: "the training thread ended without a report".into(), finished_at: rfc3339(Utc::now().timestamp()), model_form: TRAINED_FORM.stamp().to_string(), ..Default::default() },
                },
                Err(e) => CycleReport { decision: "error".into(), detail: format!("cannot start the training thread: {e}"), finished_at: rfc3339(Utc::now().timestamp()), model_form: TRAINED_FORM.stamp().to_string(), ..Default::default() },
            };
            match report.decision.as_str() {
                "adopted" | "shadow_adopted" => info!("GBoost plan-B pipeline [{asset}]: {}", report.detail),
                "error" => warn!("GBoost plan-B pipeline [{asset}]: cycle failed: {}", report.detail),
                _ => info!("GBoost plan-B pipeline [{asset}]: {} ({})", report.detail, report.decision),
            }
            let stamp = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
            let _ = std::fs::create_dir_all(dir.reports());
            if let Err(e) = write_json_atomically(&dir.reports().join(format!("{stamp}.json")), &report) {
                warn!("GBoost plan-B pipeline [{asset}]: cannot write the cycle report: {e}");
            }
            if let Err(e) = write_json_atomically(&dir.status(), &report) {
                warn!("GBoost plan-B pipeline [{asset}]: cannot write status.json: {e}");
            }
            last_cycle = Some(report.clone());
            let next_at = Utc::now().timestamp() + retrain_interval_secs(&report.decision, knobs.retrain_hours);
            update_status(&asset, |s| { s.phase = "idle".into(); s.last_cycle = Some(report); s.next_train_at = Some(rfc3339(next_at)); });
        }
        tokio::time::sleep(Duration::from_secs(CATCHUP_INTERVAL_SECS)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A model the engine cannot carry is refused with a figure, and one it can is
    /// written without comment.
    #[test]
    fn oversized_model_files_are_refused() {
        assert!(model_size_refusal(148_000_000).is_none(), "the 2026-10-12 production model passes");
        assert!(model_size_refusal(MODEL_FILE_MAX_BYTES).is_none(), "the bound itself passes");
        assert!(model_size_refusal(MODEL_FILE_MAX_BYTES + 1).is_some(), "one byte over is refused");
        let why = model_size_refusal(450_000_000).expect("refused");
        assert!(why.contains("450 MB") && why.contains("400 MB"), "{why}");
    }

    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("testdata/gboost_planb_rows.json")).unwrap()
    }

    fn plan_from(fx: &serde_json::Value) -> Plan {
        Plan {
            tp: fx["plan"]["tp"].as_f64().unwrap(),
            sl: fx["plan"]["sl"].as_f64().unwrap(),
            tp_ceiling: 0.90,
            lo: fx["plan"]["lo"].as_f64().unwrap(),
            hi: fx["plan"]["hi"].as_f64().unwrap(),
            fee: fx["plan"]["fee"].as_f64().unwrap(),
            margin: 0.10,
            first_minute: 5,
            last_minute: 45,
            // The fixture rows come from the reference harness, which buys at the
            // price before the minute; production trains on `FirstAfter` ([B47]).
            entry: EntryRule::LastBefore,
            hold: false,
            side_margin: 0.0,
        }
    }

    /// Three real June 2026 markets from the pre-registered backward period: the
    /// engine's builder, fed the stored record, bars and funding, must reproduce every
    /// row the reference builder produced: the executable ask, the 29 inputs, the
    /// plan-B label, return, exit kind and exit time, and eligibility.
    #[test]
    fn the_row_builder_reproduces_the_reference_rows() {
        let fx = fixture();
        let names: Vec<&str> = fx["feature_names"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
        assert_eq!(names, FEATURE_NAMES.to_vec());
        let plan = plan_from(&fx);
        let mut checked = 0;
        let mut exits: HashSet<String> = HashSet::new();
        for f in fx["fixtures"].as_array().unwrap() {
            let w = f["W"].as_i64().unwrap();
            let rec: MarketRecord = serde_json::from_value(f["record"].clone()).unwrap();
            let bars: Vec<Bar> = f["bars"].as_array().unwrap().iter().map(|b| {
                let b = b.as_array().unwrap();
                Bar { open_s: b[0].as_i64().unwrap(), open: b[1].as_f64().unwrap(), high: b[2].as_f64().unwrap(), low: b[3].as_f64().unwrap(), close: b[4].as_f64().unwrap() }
            }).collect();
            let funding: Vec<(i64, f64)> = f["funding"].as_array().unwrap().iter().map(|x| (x[0].as_i64().unwrap(), x[1].as_f64().unwrap())).collect();
            let got = build_market_rows(w, &rec, &bars, &funding, (&[], &[]), &plan);
            let expected = f["expected"].as_array().unwrap();
            assert_eq!(got.len(), expected.len(), "market {w}: row count");
            for (g, e) in got.iter().zip(expected) {
                let tag = format!("market {w} k={} side {}", g.k, g.side);
                assert_eq!((g.k, g.side), (e["k"].as_i64().unwrap(), e["side"].as_u64().unwrap() as usize), "{tag}: order");
                assert!((g.ask - e["ask"].as_f64().unwrap()).abs() < 1e-12, "{tag}: ask {} vs {}", g.ask, e["ask"]);
                for (j, name) in FEATURE_NAMES.iter().enumerate() {
                    match e["features"][j].as_f64() {
                        None => assert!(g.features[j].is_nan(), "{tag} {name}: expected missing, got {}", g.features[j]),
                        Some(x) => assert!((g.features[j] - x).abs() < 1e-6, "{tag} {name}: got {} expected {x}", g.features[j]),
                    }
                }
                assert_eq!(g.y, e["y"].as_i64().unwrap() == 1, "{tag}: label");
                assert!((g.ret - e["ret"].as_f64().unwrap()).abs() < 1e-12, "{tag}: return {} vs {}", g.ret, e["ret"]);
                let exit = match g.exit { ExitKind::Tp => "tp", ExitKind::Sl => "sl", ExitKind::Settle => "settle" };
                assert_eq!(exit, e["exit"].as_str().unwrap(), "{tag}: exit kind");
                assert_eq!(g.exit_t - (w + 60 * g.k), e["hold"].as_i64().unwrap(), "{tag}: exit time");
                assert_eq!(g.elig, e["elig"].as_i64().unwrap() == 1, "{tag}: eligibility");
                exits.insert(exit.to_string());
                checked += 1;
            }
        }
        assert!(checked >= 200, "checked {checked} rows");
        assert_eq!(exits.len(), 3, "the fixture must exercise take-profit, stop and settlement exits");
    }

    /// The futures columns are never available to the engine, so they are dead in every
    /// engine fit and stamped as zeroed; funding is dead only where no source answers.
    #[test]
    fn dead_columns_are_the_all_missing_ones() {
        let fx = fixture();
        let plan = plan_from(&fx);
        let f = &fx["fixtures"][0];
        let rec: MarketRecord = serde_json::from_value(f["record"].clone()).unwrap();
        let bars: Vec<Bar> = f["bars"].as_array().unwrap().iter().map(|b| {
            let b = b.as_array().unwrap();
            Bar { open_s: b[0].as_i64().unwrap(), open: b[1].as_f64().unwrap(), high: b[2].as_f64().unwrap(), low: b[3].as_f64().unwrap(), close: b[4].as_f64().unwrap() }
        }).collect();
        let with = build_market_rows(f["W"].as_i64().unwrap(), &rec, &bars, &[(0, 0.0001)], (&[], &[]), &plan);
        let xs: Vec<[f64; N_FEATURES]> = with.iter().map(|r| r.features).collect();
        let dead: Vec<&str> = dead_columns(&xs).into_iter().map(|j| FEATURE_NAMES[j]).collect();
        assert_eq!(dead, vec!["oi_d5", "oi_d30", "tlsr", "tlsr15"]);
        let without = build_market_rows(f["W"].as_i64().unwrap(), &rec, &bars, &[], (&[], &[]), &plan);
        let xs: Vec<[f64; N_FEATURES]> = without.iter().map(|r| r.features).collect();
        let dead: Vec<&str> = dead_columns(&xs).into_iter().map(|j| FEATURE_NAMES[j]).collect();
        assert_eq!(dead, vec!["funding", "oi_d5", "oi_d30", "tlsr", "tlsr15"]);
    }

    /// Platt scaling on 300 golden rows of the production model must land on the same
    /// slope and intercept sklearn's unregularized logistic regression found.
    #[test]
    fn platt_scaling_matches_sklearn() {
        let fx: serde_json::Value = serde_json::from_str(include_str!("testdata/gboost_planb_platt.json")).unwrap();
        let raw: Vec<f64> = fx["raw"].as_array().unwrap().iter().map(|v| v.as_f64().unwrap()).collect();
        let y: Vec<bool> = fx["y"].as_array().unwrap().iter().map(|v| v.as_i64().unwrap() == 1).collect();
        let (a, b) = fit_platt(&raw, &y).expect("converges");
        assert!((a - fx["platt_a"].as_f64().unwrap()).abs() < 1e-6, "a={a}");
        assert!((b - fx["platt_b"].as_f64().unwrap()).abs() < 1e-6, "b={b}");
        assert!(fit_platt(&raw, &vec![true; raw.len()]).is_none(), "one class cannot be calibrated");
    }

    #[test]
    fn auc_and_percentile_behave() {
        assert!((auc(&[true, false, true, false], &[0.9, 0.1, 0.8, 0.2]) - 1.0).abs() < 1e-12);
        assert!((auc(&[true, false, true, false], &[0.5, 0.5, 0.5, 0.5]) - 0.5).abs() < 1e-12);
        assert!(auc(&[true, true], &[0.1, 0.2]).is_nan());
        assert!((percentile(&[1.0, 2.0, 3.0, 4.0], 50.0) - 2.5).abs() < 1e-12);
        assert!((percentile(&[1.0, 2.0, 3.0, 4.0], 5.0) - 1.15).abs() < 1e-12);
    }

    /// A YES mid that overstates its outcome is pulled down by the base, a NO mid
    /// that is calibrated is left about where it was, and the base alone beats the
    /// raw mid on rows it did not see.
    #[test]
    fn the_mid_base_removes_a_one_sided_premium() {
        let mut rng = SplitMix(5);
        let mut x = Vec::new();
        let mut y = Vec::new();
        for _ in 0..40_000 {
            let side = (rng.next() % 2) as usize;
            let mid = 0.30 + (rng.next() % 41) as f64 / 100.0;
            // YES wins 8 points less often than its mid says; NO wins at its mid.
            let truth = if side == 0 { mid - 0.08 } else { mid };
            let mut f = [0.0f64; N_FEATURES];
            f[0] = side as f64;
            f[MID_COLUMN] = mid;
            x.push(f);
            y.push(((rng.next() % 10_000) as f64 / 10_000.0) < truth);
        }
        let (fx, fy, tx, ty) = (&x[..30_000], &y[..30_000], &x[30_000..], &y[30_000..]);
        let base = fit_mid_base(fx, fy);
        let at = |side: f64, mid: f64| { let mut r = [0.0f64; N_FEATURES]; r[0] = side; r[MID_COLUMN] = mid; base.apply(&r) };
        assert!((at(0.0, 0.55) - 0.47).abs() < 0.02, "YES 0.55 -> about 0.47: {}", at(0.0, 0.55));
        assert!((at(1.0, 0.55) - 0.55).abs() < 0.02, "NO 0.55 stays about 0.55: {}", at(1.0, 0.55));
        let pb: Vec<f64> = tx.iter().map(|r| base.apply(r)).collect();
        let pm: Vec<f64> = tx.iter().map(|r| r[MID_COLUMN]).collect();
        assert!(log_loss(ty, &pb) < log_loss(ty, &pm), "the base beats the raw mid out of sample");
        // Too few rows on a side: that side keeps the mid.
        let thin = fit_mid_base(&x[..10], &y[..10]);
        assert_eq!(thin, MidBase { yes: (1.0, 0.0), no: (1.0, 0.0) });
    }

    fn synthetic_rows(n_markets: i64, seed: u64) -> Vec<TrainingRow> {
        let mut rng = SplitMix(seed);
        let mut rows = Vec::new();
        for m in 0..n_markets {
            let w = 1_780_000_000 + m * 3600;
            for k in 5..=45 {
                for side in 0..2 {
                    let mut f = [0.0f64; N_FEATURES];
                    for (j, v) in f.iter_mut().enumerate() { *v = (rng.next() % 1000) as f64 / 1000.0 + j as f64; }
                    f[0] = side as f64;
                    // A learnable signal: the label follows feature 19 (fv_edge) plus noise.
                    let signal = (f[19] - 19.0) > 0.5;
                    // The market half-reads the signal (a mid of about 0.60 or 0.40 for a
                    // true rate of 0.75 or 0.25), so a model has something to add over it;
                    // the ask sits a cent and a half above the mid, inside the test band.
                    let mid = (if signal { 0.60 } else { 0.40 }) + (rng.next() % 5) as f64 / 100.0 - 0.02;
                    f[MID_COLUMN] = mid;
                    let ask = mid + 0.015;
                    f[2] = ask;
                    let noise = rng.next() % 4 == 0;
                    let y = signal ^ noise;
                    let ret = if y { 0.2 } else { -0.11 };
                    rows.push(TrainingRow { w, k, side, ask, features: f, y, ret, exit: if y { ExitKind::Tp } else { ExitKind::Sl }, exit_t: w + 60 * k + 600, elig: true });
                }
            }
        }
        rows
    }

    /// An engine-trained model, written through the atomic writer with its stamp, loads
    /// through the viper's own loader, carries the plan and provenance the viper checks,
    /// and scores finite calibrated probabilities.
    #[test]
    fn an_engine_trained_model_is_stamped_and_loads() {
        let tmp = std::env::temp_dir().join(format!("dradis-gboost-planb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let dir = DataDir { root: tmp.join("pipeline") };
        let serving = tmp.join("btc-gboost_planb_v1.json");
        let rows = synthetic_rows(60, 7);
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let now = rows.last().unwrap().w + 3600 + 60;
        // Write the rows as a fake market store would not exercise the fetchers; call
        // the cycle on already-built rows through the same fit/stamp/write path.
        let inputs = CycleInputs {
            asset: "btc".into(), dir: dir.clone(), serving_path: serving.clone(), plan, now,
            window_days: 30, holdout_days: 1, min_trades: 5, min_win: 0.5, budget: 0.5, auto_adopt: true, threads: 1, fit_memory_limit_gb: 8.0,
            incumbent_shadow_trades: 0, shadow_min_trades: 40,
        };
        // Split as the cycle would, then train directly.
        let fold_start = floor_hour(now) - 86400;
        let train: Vec<&TrainingRow> = rows.iter().filter(|r| r.w + 3600 <= fold_start - PURGE_SECS).collect();
        let test: Vec<&TrainingRow> = rows.iter().filter(|r| r.w >= fold_start).collect();
        assert!(train.len() >= MIN_FIT_ROWS && test.len() >= MIN_TEST_ROWS);
        // Fit on the older 80% of the training markets, calibrate on the newest 20%, as the cycle does.
        let mut ws: Vec<i64> = train.iter().map(|r| r.w).collect::<HashSet<_>>().into_iter().collect();
        ws.sort_unstable();
        let cut = ws[(ws.len() as f64 * (1.0 - CAL_FRACTION)) as usize];
        let fit: Vec<&TrainingRow> = train.iter().copied().filter(|r| r.w + 3600 <= cut - PURGE_SECS).collect();
        let cal: Vec<&TrainingRow> = train.iter().copied().filter(|r| r.w >= cut).collect();
        let xf: Vec<[f64; N_FEATURES]> = fit.iter().map(|r| r.features).collect();
        let yf: Vec<bool> = fit.iter().map(|r| r.y).collect();
        let mid_base = fit_mid_base(&xf, &yf);
        let mut booster = fit_booster(&xf, &yf, &[], 0.5, 1, 8.0, TRAINED_FORM, Some(&mid_base)).expect("fits");
        assert!(booster.get_prediction_trees().len() >= STRUCTURAL_MIN_TREES);
        let xc: Vec<[f64; N_FEATURES]> = cal.iter().map(|r| r.features).collect();
        let yc: Vec<bool> = cal.iter().map(|r| r.y).collect();
        let calib = calibrate_candidate(&booster, &xc, &yc, &[], &[], TRAINED_FORM, Some(&mid_base)).expect("calibrates");
        let (a, b) = (calib.platt_a, calib.platt_b);
        for (k, v) in [
            ("feature_layout", "column_major".to_string()), ("feature_names", FEATURE_NAMES.join(",")),
            ("model_version", "engine-btc-test".into()), ("trained_by", "dradis-engine".into()), ("venue", TRAINED_VENUE.into()),
            ("platt_a", format!("{a:?}")), ("platt_b", format!("{b:?}")), ("residual_shrink", format!("{:?}", calib.residual_shrink)),
            ("zeroed_features", "oi_d5,oi_d30,tlsr,tlsr15".into()),
            ("plan_tp", "0.2".into()), ("plan_sl", "0.11".into()), ("plan_min_ask", "0.43".into()), ("plan_max_ask", "0.75".into()),
            ("plan_posture", "settlement".into()), ("model_form", TRAINED_FORM.stamp().into()),
            ("calibrated_through", rfc3339(fold_start - PURGE_SECS)),
        ] {
            booster.insert_metadata(k.to_string(), v);
        }
        // A base-form model without its base is refused, not scored against the raw mid.
        let unbased = booster.json_dump().unwrap().into_bytes();
        write_atomically(&serving, &unbased).unwrap();
        let refused = load_model(&serving).err().expect("a residual_base model with no base stamps is refused");
        assert!(refused.contains("base_yes_a"), "{refused}");
        for (k, v) in [("base_yes_a", mid_base.yes.0), ("base_yes_b", mid_base.yes.1), ("base_no_a", mid_base.no.0), ("base_no_b", mid_base.no.1)] {
            booster.insert_metadata(k.to_string(), format!("{v:?}"));
        }
        let bytes = booster.json_dump().unwrap().into_bytes();
        write_atomically(&serving, &bytes).unwrap();
        assert!(!serving.with_extension("json.tmp").exists(), "the temp file is renamed away");
        let model = load_model(&serving).expect("the viper's loader accepts the engine's stamp");
        assert_eq!(model.version, "engine-btc-test");
        assert_eq!(model.trained_by.as_deref(), Some("dradis-engine"));
        assert_eq!(model.zeroed, vec![23, 24, 25, 26]);
        assert_eq!(model.plan, Some([0.2, 0.11, 0.43, 0.75]));
        assert_eq!(model.posture.as_deref(), Some("settlement"), "the loader reads the posture stamp");
        assert_eq!(model.form, TRAINED_FORM, "the loader reads the form stamp");
        assert_eq!(model.mid_base, Some(mid_base), "and the base stamps");
        assert!((model.residual_shrink - calib.residual_shrink).abs() < 1e-12, "and the shrink stamp");
        // The fixture's mid half-reads the signal by a stretch of its own price, which
        // the debiased base absorbs whole, so the deviation over it may be believed at
        // anything; what must hold is the skill over the raw mid, asserted below.
        assert!((0.0..=1.0).contains(&calib.residual_shrink), "shrink {}", calib.residual_shrink);
        assert!(model.plan_mismatch(0.2, 0.11, 0.43, 0.75, "e1", "settlement", TRAINED_FORM).is_none());
        assert!(model.plan_mismatch(0.2, 0.11, 0.43, 0.75, "e1", "gates", TRAINED_FORM).is_some(), "a held model is refused on a gates instance");
        assert!(model.plan_mismatch(0.2, 0.11, 0.43, 0.75, "e1", "settlement", ModelForm::Logit).is_some(), "a residual model is refused by a logit build");
        let xt: Vec<[f64; N_FEATURES]> = test.iter().map(|r| r.features).collect();
        let preds = model.predict(&xt);
        assert!(preds.iter().all(|(r, c)| r.is_finite() && c.is_finite() && *c > 0.0 && *c < 1.0));
        // It learned the synthetic signal, and calibrated it beats the base rate.
        let pc: Vec<f64> = preds.iter().map(|p| p.1).collect();
        let base = train.iter().filter(|r| r.y).count() as f64 / train.len() as f64;
        let stats = fold_stats(&test, &pc, base, &plan);
        assert!(stats.auc > 0.65, "auc {}", stats.auc);
        assert!(stats.skill > 0.0, "skill {} (a={a} b={b})", stats.skill);
        assert!(stats.market_skill > 0.0, "the half-read signal is learned over the raw mid: {}", stats.market_skill);
        let _ = inputs;
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// A model carried over from another venue can never trade real money here,
    /// so it is not an incumbent worth keeping: the first candidate stamped for
    /// this venue takes the slot even without clearing the gate. The check is the
    /// viper's own lane check, so the two cannot disagree.
    #[test]
    fn a_model_stranded_by_its_venue_stamp_is_not_an_incumbent() {
        use super::{expected_kline_denomination, stranded_here};
        let here = crate::venues::ledger_venue();
        assert!(stranded_here(Some(here), Some(expected_kline_denomination())).is_none(),
                "a model stamped for this venue and its currency is not stranded");
        let why = stranded_here(Some("another-venue"), Some(expected_kline_denomination()))
            .expect("another venue's stamp strands the model");
        assert!(why.contains("another-venue") && why.contains(here), "{why}");
        let other = if expected_kline_denomination() == "usd" { "usdt" } else { "usd" };
        assert!(stranded_here(Some(here), Some(other)).is_some(), "bars in the other currency strand the model too");
    }

    /// A young live-recorded store keeps a third of its recorded hours as the
    /// holdout fold, never under a day, so the first cycles after a migration
    /// have something to fit on; a store at least three folds deep gets the
    /// configured fold unchanged.
    #[test]
    fn a_young_store_keeps_a_third_of_its_recorded_hours_as_the_fold() {
        use super::effective_holdout_days;
        assert_eq!(effective_holdout_days(14, 0), 1, "an empty store: the one-day floor (the row floors refuse the cycle anyway)");
        assert_eq!(effective_holdout_days(14, 120 * 24), 14, "a deep store: unchanged");
        assert_eq!(effective_holdout_days(14, 42 * 24), 14, "exactly three folds deep: unchanged");
        assert_eq!(effective_holdout_days(14, 42 * 24 - 1), 13, "just under three folds: shrinks");
        assert_eq!(effective_holdout_days(14, 6 * 24), 2);
        assert_eq!(effective_holdout_days(14, 48), 1, "two days of records: a one-day fold");
        assert_eq!(effective_holdout_days(14, 3), 1, "never under a day");
        assert_eq!(effective_holdout_days(0, 120 * 24), 1, "a zero knob reads as one day, as the knob floor does");
    }

    /// The shadow-first rule table. Something is always served, and only the
    /// gate decides whether the served model may spend money.
    ///
    /// Before shadow-first, a failed candidate went to `candidate.json` and was
    /// never served, so an operator whose own data never produced a passing
    /// model had a GBoost viper that scored nothing at all — the permanently
    /// idle state this table exists to remove.
    #[test]
    fn the_serve_table_always_leaves_a_model_in_service() {
        use super::{serve_decision, Incumbent, Serve};
        let passed = |skill| Some(Incumbent { gate_passed: true, usable: true, market_skill: skill, shadow_trades: 40, shadow_needed: 40 });
        let shadow = |skill| Some(Incumbent { gate_passed: false, usable: true, market_skill: skill, shadow_trades: 40, shadow_needed: 40 });

        // A fresh instance serves whatever it trained, in the lane it earned.
        assert_eq!(serve_decision(true, 0.05, true, None), Serve::Candidate);
        assert_eq!(serve_decision(false, -0.003, true, None), Serve::CandidateInShadow,
                   "a fresh instance whose first model fails must still have something to score");

        // A passing candidate replaces a shadow model unconditionally: the
        // shadow model cannot trade, so a better fold return is no reason to
        // hold the instance simulated.
        assert_eq!(serve_decision(true, 0.01, false, shadow(0.9)), Serve::Candidate);

        // Between two passing models the existing comparison decides, unchanged.
        assert_eq!(serve_decision(true, 0.05, true, passed(0.01)), Serve::Candidate);
        assert_eq!(serve_decision(true, 0.05, false, passed(0.01)), Serve::Incumbent);

        // A failed candidate never displaces a passing one, however it scores.
        assert_eq!(serve_decision(false, 0.99, true, passed(-0.01)), Serve::Incumbent,
                   "replacing a licensed model with an unlicensed one would demote the instance");

        // Between two failed models, skill decides — not return, which the gate
        // already refused for having too few holdout trades to mean anything.
        assert_eq!(serve_decision(false, -0.001, true, shadow(-0.004)), Serve::CandidateInShadow);
        assert_eq!(serve_decision(false, -0.009, true, shadow(-0.004)), Serve::Incumbent);
        // A tie goes to the newer model, which has seen more recent data.
        assert_eq!(serve_decision(false, -0.004, true, shadow(-0.004)), Serve::CandidateInShadow);

        // Whatever the inputs, the instance is never left with nothing.
        for gate in [true, false] {
            for beats in [true, false] {
                assert_ne!(serve_decision(gate, 0.0, beats, None), Serve::Incumbent,
                           "there is no incumbent to keep");
            }
        }

        // A model the viper will not trade is not an incumbent, however well it
        // scored. Production on 2026-09-23 was exactly this: an e1-labeled model
        // whose stamped holdout (195 trades, +6.35% a trade, 68.7% win, skill
        // +0.112) reads as a clear pass, refused on every tick by plan_mismatch
        // because the engine trades e2. Without this it outranked every honest
        // e2 candidate the pipeline could produce, forever — the permanently
        // idle viper, rebuilt out of a licensed model.
        let refused = |skill| Some(Incumbent { gate_passed: true, usable: false, market_skill: skill, shadow_trades: 0, shadow_needed: 40 });
        assert_eq!(serve_decision(false, -0.0034, false, refused(0.112)), Serve::CandidateInShadow,
                   "a failing candidate the engine CAN trade beats a passing one it cannot");
        assert_eq!(serve_decision(true, 0.01, false, refused(0.112)), Serve::Candidate,
                   "and a passing candidate certainly does");
        // The usable/unusable distinction is what decides it, not the gate.
        assert_eq!(serve_decision(false, -0.0034, false, passed(0.112)), Serve::Incumbent,
                   "the same numbers on a USABLE incumbent keep it, as before");

        // A shadow model part-way through its record is not displaced by a
        // coin-flip skill comparison. On a daily cycle the two models are scored
        // on folds overlapping 13 of 14 days, so a bare `>=` turned the serving
        // slot over about every two days and reset the record each time: a lane
        // that records forever and promotes never.
        let growing = |trades| Some(Incumbent {
            gate_passed: false, usable: true, market_skill: -0.004, shadow_trades: trades, shadow_needed: 40,
        });
        assert_eq!(serve_decision(false, 0.05, true, growing(12)), Serve::Incumbent,
                   "a better-scoring failed candidate must not restart a record in progress");
        assert_eq!(serve_decision(false, 0.05, true, growing(0)), Serve::CandidateInShadow,
                   "but a shadow model that has recorded nothing is not mid-experiment");
        assert_eq!(serve_decision(false, 0.05, true, growing(40)), Serve::CandidateInShadow,
                   "and one that finished its record without promoting may be replaced");
        // A candidate that clears the gate still takes the slot immediately, so
        // nothing that has earned its way is delayed by this.
        assert_eq!(serve_decision(true, 0.05, false, growing(12)), Serve::Candidate,
                   "a passing candidate is not held back by an experiment in progress");
    }

    /// Skill is measured against the price the model trades at: a probability equal
    /// to the mid has no skill over the market, one that improves on it has positive
    /// skill, and the base rate itself scores negative against an informative mid.
    #[test]
    fn skill_over_the_market_is_measured_against_the_mid() {
        let mut rng = SplitMix(5);
        let mut rows: Vec<TrainingRow> = Vec::new();
        for m in 0..400 {
            let mut f = [0.0f64; N_FEATURES];
            let mid = 0.2 + (rng.next() % 61) as f64 / 100.0;
            f[MID_COLUMN] = mid;
            f[2] = mid + 0.015;
            let y = (rng.next() % 1000) as f64 / 1000.0 < mid;
            rows.push(TrainingRow { w: 1_780_000_000 + m * 3600, k: 5, side: 0, ask: f[2], features: f, y, ret: if y { 1.0 } else { -1.0 }, exit: ExitKind::Settle, exit_t: 0, elig: true });
        }
        let refs: Vec<&TrainingRow> = rows.iter().collect();
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: true, side_margin: 0.0 };
        let base = refs.iter().filter(|r| r.y).count() as f64 / refs.len() as f64;
        let as_mid: Vec<f64> = refs.iter().map(|r| r.features[MID_COLUMN]).collect();
        let same = fold_stats(&refs, &as_mid, base, &plan);
        assert!(same.market_skill.abs() < 1e-12, "the mid has no skill over itself: {}", same.market_skill);
        assert!(same.skill > 0.0, "an informative mid beats the base rate");
        let flat = fold_stats(&refs, &vec![base; refs.len()], base, &plan);
        assert!(flat.market_skill < 0.0, "the base rate knows less than the price: {}", flat.market_skill);
        assert!(flat.skill.abs() < 1e-9);
        // Nudging the mid toward the realized outcome is skill over the market.
        let better: Vec<f64> = refs.iter().map(|r| if r.y { (r.features[MID_COLUMN] + 0.05).min(0.99) } else { (r.features[MID_COLUMN] - 0.05).max(0.01) }).collect();
        assert!(fold_stats(&refs, &better, base, &plan).market_skill > 0.0);
    }

    /// Under the residual form the booster learns `y - mid`. Where the outcome is
    /// exactly the market's probability it has nothing to add: the booster still
    /// fits noise, the out-of-sample shrink finds no slope in it, and the model
    /// returns the mid, with no skill over the market. Given a signal the market
    /// lacks, the deviation keeps its slope, the model moves off the mid and beats
    /// the price.
    #[test]
    fn a_residual_model_returns_the_market_unless_it_has_something_to_add() {
        fn make(seed: u64, signal: bool) -> Vec<TrainingRow> {
            let mut rng = SplitMix(seed);
            let mut rows = Vec::new();
            for m in 0..160 {
                let w = 1_780_000_000 + m * 3600;
                for k in 5..=45 {
                    let mut f = [0.0f64; N_FEATURES];
                    for (j, v) in f.iter_mut().enumerate() { *v = (rng.next() % 1000) as f64 / 1000.0 + j as f64; }
                    f[0] = 0.0;
                    let mid = 0.2 + (rng.next() % 61) as f64 / 100.0;
                    f[MID_COLUMN] = mid;
                    f[2] = mid + 0.015;
                    let shift = if signal { if f[19] - 19.0 > 0.5 { 0.25 } else { -0.25 } } else { 0.0 };
                    let p = (mid + shift).clamp(0.02, 0.98);
                    let y = (rng.next() % 1000) as f64 / 1000.0 < p;
                    rows.push(TrainingRow { w, k, side: 0, ask: f[2], features: f, y, ret: if y { 1.0 } else { -1.0 }, exit: ExitKind::Settle, exit_t: 0, elig: true });
                }
            }
            rows
        }
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: true, side_margin: 0.0 };
        // Fit on the oldest 60% of markets, shrink on the next 15%, judge on the newest 25%.
        let run = |rows: &[TrainingRow]| -> (f64, f64, f64, FoldStats) {
            let cut_fit = rows[rows.len() * 60 / 100].w;
            let cut_cal = rows[rows.len() * 75 / 100].w;
            let fit: Vec<&TrainingRow> = rows.iter().filter(|r| r.w < cut_fit).collect();
            let cal: Vec<&TrainingRow> = rows.iter().filter(|r| r.w >= cut_fit && r.w < cut_cal).collect();
            let test: Vec<&TrainingRow> = rows.iter().filter(|r| r.w >= cut_cal).collect();
            let xf: Vec<[f64; N_FEATURES]> = fit.iter().map(|r| r.features).collect();
            let yf: Vec<bool> = fit.iter().map(|r| r.y).collect();
            let booster = fit_booster(&xf, &yf, &[], 0.5, 1, 8.0, ModelForm::ResidualMid, None).expect("fits");
            let xc: Vec<[f64; N_FEATURES]> = cal.iter().map(|r| r.features).collect();
            let yc: Vec<bool> = cal.iter().map(|r| r.y).collect();
            let calib = calibrate_candidate(&booster, &xc, &yc, &[], &[], ModelForm::ResidualMid, None).expect("calibrates");
            assert_eq!((calib.platt_a, calib.platt_b), (1.0, 0.0), "the residual form's Platt is the identity");
            let xt: Vec<[f64; N_FEATURES]> = test.iter().map(|r| r.features).collect();
            let unshrunk = predict_raw(&booster, &xt, &[], ModelForm::ResidualMid, 1.0, None);
            let raw = predict_raw(&booster, &xt, &[], ModelForm::ResidualMid, calib.residual_shrink, None);
            assert!(raw.iter().all(|p| p.is_finite() && *p > 0.0 && *p < 1.0));
            let drift = |p: &[f64]| p.iter().zip(&test).map(|(p, r)| (p - r.features[MID_COLUMN]).abs()).sum::<f64>() / p.len() as f64;
            let base = fit.iter().filter(|r| r.y).count() as f64 / fit.len() as f64;
            (calib.residual_shrink, drift(&unshrunk), drift(&raw), fold_stats(&test, &raw, base, &plan))
        };
        let (shrink, before, after, stats) = run(&make(3, false));
        assert!(before > 0.10, "the booster fits noise at this budget, which is the thing the shrink exists for: {before:.4}");
        assert!(shrink < 0.15, "noise has no out-of-sample slope: shrink {shrink:.3}");
        assert!(after < 0.03, "with nothing to add the model stays on the mid: mean |raw - mid| {after:.4}");
        assert!(stats.market_skill.abs() < 0.01, "and has no skill over it: {:+.4}", stats.market_skill);
        let (shrink, _, after, stats) = run(&make(3, true));
        assert!(shrink > 0.3, "a real signal keeps much of its slope (the rest of the deviation is noise at this budget): shrink {shrink:.3}");
        assert!(after > 0.10, "given a signal it moves off the mid: {after:.4}");
        assert!(stats.market_skill > 0.05, "and beats the price: {:+.4}", stats.market_skill);
    }

    /// The shrink is the least-squares slope of the realized deviation on the
    /// predicted one, clamped to the unit interval: a perfect deviation is believed
    /// in full, an inverted one not at all, and a booster that predicted nothing
    /// cannot be believed either way.
    #[test]
    fn the_residual_shrink_is_a_clamped_slope() {
        let mid = [0.3, 0.5, 0.7, 0.4];
        let y = [true, false, true, false];
        let realized: Vec<f64> = y.iter().zip(&mid).map(|(&yy, &m)| (if yy { 1.0 } else { 0.0 }) - m).collect();
        assert!((fit_residual_shrink(&realized, &y, &mid) - 1.0).abs() < 1e-12, "a deviation that is the realized one has slope one");
        let half: Vec<f64> = realized.iter().map(|d| d * 2.0).collect();
        assert!((fit_residual_shrink(&half, &y, &mid) - 0.5).abs() < 1e-12, "twice the realized deviation is believed by half");
        let inverted: Vec<f64> = realized.iter().map(|d| -d).collect();
        assert_eq!(fit_residual_shrink(&inverted, &y, &mid), 0.0, "an anti-informative deviation is not believed");
        let timid: Vec<f64> = realized.iter().map(|d| d * 0.25).collect();
        assert_eq!(fit_residual_shrink(&timid, &y, &mid), 1.0, "an under-fitted deviation is not amplified");
        assert_eq!(fit_residual_shrink(&[0.0; 4], &y, &mid), 0.0, "no deviation, nothing to believe");
        assert_eq!(fit_residual_shrink(&[f64::NAN, 0.2, 0.0, 0.0], &y, &mid), 0.0, "a row with no prediction is skipped: zero slope remains");
    }

    /// A report from before the form stamp, or one that trained the other form,
    /// makes the next pass retrain at once; one that trained this build's form does not.
    #[test]
    fn a_form_change_is_due_at_once() {
        assert!(!form_changed(None), "a fresh instance has nothing to compare");
        let current = CycleReport { model_form: TRAINED_FORM.stamp().to_string(), ..Default::default() };
        assert!(!form_changed(Some(&current)));
        let pre_stamp = CycleReport::default();
        assert_eq!(pre_stamp.model_form, "", "serde default for a report written before the stamp");
        assert!(form_changed(Some(&pre_stamp)), "an unstamped report trained the original form");
        let other = CycleReport { model_form: "logit".to_string(), ..Default::default() };
        assert!(form_changed(Some(&other)));
        let failed = CycleReport { decision: "error".into(), model_form: TRAINED_FORM.stamp().to_string(), ..Default::default() };
        assert!(!form_changed(Some(&failed)), "a cycle that failed under this build keeps the schedule rather than retraining every pass");
        let parsed: CycleReport = serde_json::from_str(r#"{"started_at":"","finished_at":"","duration_secs":0,"plan":null,"budget":2,"window_days":120,"holdout_days":14,"rows_total":0,"rows_eligible":0,"markets":0,"data_from":"","data_through":"","fold_from":"","fold_through":"","fit_rows":0,"fit_markets":0,"cal_rows":0,"cal_markets":0,"test_rows":0,"trees":0,"platt_a":1,"platt_b":0,"zeroed_features":[],"candidate":null,"incumbent":null,"incumbent_version":null,"incumbent_overlaps_fold":false,"gate":{"passed":false,"reasons":[]},"comparison":null,"decision":"shadow_adopted","detail":"","model_version":null}"#).expect("an old status.json still parses");
        assert!(form_changed(Some(&parsed)));
    }

    /// The gate refuses a degenerate or losing candidate for a named reason and passes a
    /// sound one; a candidate beats an incumbent on return when the incumbent trades, on
    /// skill when it does not.
    #[test]
    fn the_gate_names_every_failure_and_the_comparison_is_by_return_then_skill() {
        let good = FoldStats { skill: 0.05, market_skill: 0.02, rule: RuleStats { trades: 40, mean_ret: 0.03, win: 0.60, ..Default::default() }, ..Default::default() };
        assert!(gate(300, &good, 30, 0.53, None, false).passed);
        let g = gate(3, &FoldStats { skill: -0.01, market_skill: -0.01, rule: RuleStats { trades: 10, mean_ret: -0.02, win: 0.40, ..Default::default() }, ..Default::default() }, 30, 0.53, None, false);
        assert!(!g.passed);
        assert_eq!(g.reasons.len(), 6, "{:?}", g.reasons);
        // The production shape of 2026-10-11: skill over the base rate, none over the price.
        let price_knows_more = FoldStats { skill: 0.083, market_skill: -0.006, rule: RuleStats { trades: 468, mean_ret: 0.01, win: 0.60, ..Default::default() }, ..Default::default() };
        let g = gate(359, &price_knows_more, 30, 0.53, None, false);
        assert!(!g.passed);
        assert_eq!(g.reasons, vec!["log-loss skill over the market mid -0.0060 is not positive: the model knows less than the price".to_string()]);
        let unmeasured = FoldStats { skill: 0.083, market_skill: 0.0, ..good.clone() };
        assert!(!gate(359, &unmeasured, 30, 0.53, None, false).passed, "a report that never measured the market reads as zero and fails");
        let nan = gate(300, &FoldStats { skill: f64::NAN, rule: RuleStats { trades: 0, mean_ret: f64::NAN, win: f64::NAN, ..Default::default() }, ..Default::default() }, 30, 0.53, None, false);
        assert!(!nan.passed, "a fold with no trades cannot pass");
        let worse = FoldStats { skill: 0.09, market_skill: 0.04, rule: RuleStats { trades: 40, mean_ret: 0.04, win: 0.6, ..Default::default() }, ..Default::default() };
        assert!(!beats_incumbent(&good, &worse, 30).0, "a lower return loses even with lower skill on the incumbent's side");
        assert!(beats_incumbent(&worse, &good, 30).0);
        let silent = FoldStats { skill: 0.09, market_skill: 0.04, rule: RuleStats { trades: 3, mean_ret: 0.5, ..Default::default() }, ..Default::default() };
        assert!(!beats_incumbent(&good, &silent, 30).0, "an incumbent that barely trades is compared on skill over the market");
        assert!(beats_incumbent(&worse, &silent, 30).0);
        let base_rate_only = FoldStats { skill: 0.20, market_skill: 0.03, rule: RuleStats { trades: 3, mean_ret: 0.5, ..Default::default() }, ..Default::default() };
        assert!(!beats_incumbent(&base_rate_only, &silent, 30).0, "skill over the base rate does not decide the comparison");
    }

    /// First qualifying minute per market and side, and only eligible rows count.
    #[test]
    fn the_rule_takes_the_first_qualifying_minute_per_market_and_side() {
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let mk = |w, k, side, ret| TrainingRow { w, k, side, ask: 0.5, features: [0.0; N_FEATURES], y: ret > 0.0, ret, exit: ExitKind::Tp, exit_t: 0, elig: true };
        let rows = vec![mk(0, 10, 0, 0.1), mk(0, 5, 0, 0.3), mk(0, 7, 1, -0.1), mk(3600, 20, 0, 0.2)];
        let refs: Vec<&TrainingRow> = rows.iter().collect();
        let need = break_even(0.5, 0.2, 0.11, 0.07, 0.90) + 0.10;
        let p = vec![need + 0.01, need + 0.01, need + 0.01, need - 0.01];
        let s = rule_stats(&refs, &p, &plan);
        assert_eq!(s.trades, 2);
        assert_eq!(s.markets, 1);
        assert!((s.mean_ret - 0.1).abs() < 1e-12, "minute 5's return and side 1's, not minute 10's: {}", s.mean_ret);
        assert!((s.win - 0.5).abs() < 1e-12);
        assert!(s.ci_lo <= s.mean_ret && s.mean_ret <= s.ci_hi);
        // [E120] The side entry margin raises one side's bar in the gate's rule as
        // it does live: +0.02 on YES refuses both YES rows (they clear by 0.01) and
        // keeps side 1's; -0.02 refuses side 1's and keeps the first YES minute.
        let s = rule_stats(&refs, &p, &Plan { side_margin: 0.02, ..plan });
        assert_eq!(s.trades, 1);
        assert!((s.mean_ret + 0.1).abs() < 1e-12, "only side 1's row: {}", s.mean_ret);
        let s = rule_stats(&refs, &p, &Plan { side_margin: -0.02, ..plan });
        assert_eq!(s.trades, 1);
        assert!((s.mean_ret - 0.3).abs() < 1e-12, "only minute 5's YES row: {}", s.mean_ret);
    }

    /// [B108] The gate's rule skips a row whose ask is below its scored mid, as
    /// the live rule does, and takes the next qualifying minute instead.
    #[test]
    fn the_rule_skips_a_minute_whose_ask_is_below_its_mid() {
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let mk = |k, mid: f64, ret| {
            let mut features = [0.0; N_FEATURES];
            features[MID_COLUMN] = mid;
            TrainingRow { w: 0, k, side: 0, ask: 0.5, features, y: ret > 0.0, ret, exit: ExitKind::Tp, exit_t: 0, elig: true }
        };
        let rows = vec![mk(5, 0.58, -0.4), mk(6, 0.49, 0.2)];
        let refs: Vec<&TrainingRow> = rows.iter().collect();
        let need = break_even(0.5, 0.2, 0.11, 0.07, 0.90) + 0.10;
        let s = rule_stats(&refs, &[need + 0.01, need + 0.01], &plan);
        assert_eq!(s.trades, 1);
        assert!((s.mean_ret - 0.2).abs() < 1e-12, "minute 6, not the stale-mid minute 5: {}", s.mean_ret);
    }

    /// A labeled trade is bought at the first price the market showed at or after the
    /// decision minute, and its exits start from that moment ([B47]).
    ///
    /// The old rule bought at a price from BEFORE the minute (a print in the previous
    /// 20 s, else a mid a median 53 s old), so the label could take a price the book
    /// no longer offered, and a print that arrived before the trade could end it.
    #[test]
    fn the_label_buys_at_the_first_price_shown_after_the_minute() {
        let w = 1_780_286_400;
        let t = w + 60 * 5; // the only decision minute in this plan
        let bars: Vec<Bar> = (0..125)
            .map(|i| { let o = w - 62 * 60 + 60 * i; Bar { open_s: o, open: 100.0, high: 100.0, low: 100.0, close: 100.0 } })
            .collect();
        let samples: Vec<HistPoint> = (0..50).map(|i| HistPoint { t: w + 60 * i + 9, p: 0.50, a: None }).collect();
        let mut rec = MarketRecord {
            outcome_prices: Some("[\"1\", \"0\"]".into()), // Up won
            hist: HashMap::from([("0".to_string(), samples.clone()), ("1".to_string(), samples)]),
            // An early print: every market has a tape, and this one is old enough to be
            // nobody's entry and nobody's exit.
            tape: vec![Print { ts: w + 1, side: "BUY".into(), o: 1, p: 0.50, s: 1.0 }],
            ..Default::default()
        };
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.40, hi: 0.75, fee: 0.0, margin: 0.10, first_minute: 5, last_minute: 5, hold: false, side_margin: 0.0 };
        let up_of = |rows: &[TrainingRow]| rows.iter().find(|r| r.side == 0).cloned().expect("a row for the Up side");

        // No print in the minute: the entry is the first sample AFTER it, plus half a spread.
        let rows = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan);
        assert_eq!(rows.len(), 2, "one row per side");
        assert!((up_of(&rows).ask - (0.50 + HALF_SPREAD)).abs() < 1e-12, "ask {}", up_of(&rows).ask);

        // A print 5 s into the minute is what that trade paid, and it comes first.
        rec.tape.push(Print { ts: t + 5, side: "BUY".into(), o: 0, p: 0.62, s: 10.0 });
        let rows = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan);
        assert!((up_of(&rows).ask - 0.62).abs() < 1e-12, "ask {}", up_of(&rows).ask);

        // A sale at 0.20 three seconds into the minute, before the Up side's entry
        // exists at t+9: it cannot stop a position that has not been bought.
        rec.tape = vec![Print { ts: w + 1, side: "BUY".into(), o: 1, p: 0.50, s: 1.0 },
                        Print { ts: t + 3, side: "SELL".into(), o: 0, p: 0.20, s: 100.0 }];
        let row = up_of(&build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan));
        assert!((row.ask - (0.50 + HALF_SPREAD)).abs() < 1e-12, "a sale is not an ask: {}", row.ask);
        assert_eq!(row.exit, ExitKind::Settle, "an exit cannot fire before the entry exists");
        assert!(row.y, "Up won this market");

        // The reference rule buys at the minute itself, so the same sale stops it: that
        // is what the harness fixture pins, and the stamp tells the two rules apart.
        let old = Plan { entry: EntryRule::LastBefore, ..plan };
        let row = up_of(&build_market_rows(w, &rec, &bars, &[], (&[], &[]), &old));
        assert_eq!(row.exit, ExitKind::Sl, "under LastBefore the sale is inside the position");
        assert!(!row.y);
        assert_ne!(plan.label(), old.label(), "the stamp must tell the two rules apart");
    }

    /// Held to settlement, the same tape produces a different row: a sale that
    /// would have stopped the gates plan is not an exit, the label is the
    /// outcome, the return is the payout less the ask and the entry fee, and
    /// the stamp names the posture so a gates model is retrained rather than
    /// served on a settlement instance ([B46], second half).
    #[test]
    fn a_settlement_plan_labels_on_the_outcome_alone() {
        let w = 1_780_286_400;
        let t = w + 60 * 5;
        let bars: Vec<Bar> = (0..125)
            .map(|i| { let o = w - 62 * 60 + 60 * i; Bar { open_s: o, open: 100.0, high: 100.0, low: 100.0, close: 100.0 } })
            .collect();
        let samples: Vec<HistPoint> = (0..50).map(|i| HistPoint { t: w + 60 * i + 9, p: 0.50, a: None }).collect();
        let rec = MarketRecord {
            outcome_prices: Some("[\"1\", \"0\"]".into()), // Up won
            hist: HashMap::from([("0".to_string(), samples.clone()), ("1".to_string(), samples)]),
            tape: vec![
                Print { ts: w + 1, side: "BUY".into(), o: 1, p: 0.50, s: 1.0 },
                // Both sides bought at 0.60 five seconds into the minute.
                Print { ts: t + 5, side: "BUY".into(), o: 0, p: 0.60, s: 10.0 },
                Print { ts: t + 5, side: "BUY".into(), o: 1, p: 0.60, s: 10.0 },
                // A sale deep below the stop on both sides a minute later.
                Print { ts: t + 65, side: "SELL".into(), o: 0, p: 0.20, s: 100.0 },
                Print { ts: t + 65, side: "SELL".into(), o: 1, p: 0.20, s: 100.0 },
            ],
            ..Default::default()
        };
        let gates = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.40, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 5, hold: false, side_margin: 0.0 };
        let hold = Plan { hold: true, ..gates };
        let side = |rows: &[TrainingRow], s: usize| rows.iter().find(|r| r.side == s).cloned().expect("a row per side");

        let g = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &gates);
        assert_eq!(side(&g, 0).exit, ExitKind::Sl, "under gates the sale stops the winning side too");
        assert!(!side(&g, 0).y);

        let h = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &hold);
        assert_eq!(h.len(), 2);
        let up = side(&h, 0);
        let dn = side(&h, 1);
        assert_eq!((up.exit, dn.exit), (ExitKind::Settle, ExitKind::Settle), "held, nothing on the tape is an exit");
        assert_eq!(up.exit_t, w + 3600, "a held position ends at the close");
        assert!(up.y && !dn.y, "the label is the outcome");
        let fee = fee_per_share(0.07, 0.60);
        assert!((up.ret - (1.0 - 0.60 - fee) / 0.60).abs() < 1e-12, "a win pays the dollar less the ask and the entry fee: {}", up.ret);
        assert!((dn.ret - (0.0 - 0.60 - fee) / 0.60).abs() < 1e-12, "a loss is the whole stake and the fee: {}", dn.ret);

        assert_ne!(hold.label(), gates.label(), "the stamp must tell the postures apart");
        assert!(hold.label().ends_with("_hold"));
        assert_eq!(gates.label(), "tp0.2000_sl0.1100_band0.4000-0.7500_e2", "a gates plan keeps the stamp it always had");
        assert_eq!((gates.posture_stamp(), hold.posture_stamp()), ("gates", "settlement"));
        // A report written before the posture joined the plan reads as gates,
        // which on a settlement instance is the change that triggers the retrain.
        let old: Plan = serde_json::from_str(&serde_json::to_string(&gates).unwrap().replace(",\"hold\":false", "")).unwrap();
        assert_eq!(old, gates);
        assert_ne!(old, hold);
        // [E120] A report written before the side entry margin joined the plan
        // reads as 0, which is a fresh instance's default: no retrain on upgrade.
        let older: Plan = serde_json::from_str(&serde_json::to_string(&gates).unwrap().replace(",\"side_margin\":0.0", "")).unwrap();
        assert_eq!(older, gates);
        assert_ne!(older, Plan { side_margin: 0.05, ..gates });
    }

    /// The knob maps onto the plan: only the settlement posture holds; gates and
    /// split train and are judged as gates, and an unknown value reads as gates
    /// the way the viper reads it.
    #[test]
    fn the_posture_knob_sets_the_plans_exit() {
        let mut dc = DynamicConfig::default();
        for (posture, hold) in [(0, false), (1, true), (2, false), (7, false)] {
            dc.gboost_planb_exit_posture = posture;
            let plan = Plan::from_config(&dc, 0.07);
            assert_eq!(plan.hold, hold, "posture {posture}");
            assert_eq!(plan.posture_stamp(), if hold { "settlement" } else { "gates" });
        }
    }

    /// The holdout rule under a held plan admits a row by the settlement bar, so
    /// a probability that cleared the gates bar at the same ask is refused and
    /// the trade's return is the row's settlement return.
    #[test]
    fn the_holdout_rule_judges_a_held_plan_by_the_settlement_bar() {
        let gates = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let hold = Plan { hold: true, ..gates };
        let row = |w: i64, ask: f64, ret: f64| TrainingRow {
            w, k: 10, side: 0, ask, features: [0.0; N_FEATURES], y: ret > 0.0, ret, exit: ExitKind::Settle, exit_t: w + 3600, elig: true,
        };
        let rows = vec![row(0, 0.79, 0.25), row(3600, 0.50, 1.0 - 0.50 - 0.0175), row(7200, 0.50, -1.0)];
        let refs: Vec<&TrainingRow> = rows.iter().collect();
        // p 0.62 at $0.79 clears the gates bar (about 0.585) and not the held bar (about 0.85);
        // p 0.70 at $0.50 clears both (held bar about 0.57).
        let p = vec![0.62, 0.70, 0.40];
        let g = rule_stats(&refs, &p, &gates);
        let h = rule_stats(&refs, &p, &hold);
        assert_eq!(g.trades, 2, "gates takes the $0.79 and the first $0.50");
        assert_eq!(h.trades, 1, "held takes only the $0.50 that beats its price by the margin");
        assert!((h.mean_ret - (1.0 - 0.50 - 0.0175)).abs() < 1e-12, "the held trade's return is the row's settlement return");
        assert_eq!(h.settle, 1);
    }

    /// The rule's bar follows the plan's exit: held to settlement the break-even
    /// is the ask plus the entry fee, and the gates arithmetic no longer applies.
    #[test]
    fn the_break_even_follows_the_plans_exit() {
        let gates = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let hold = Plan { hold: true, ..gates };
        assert!((gates.break_even(0.50) - break_even(0.50, 0.20, 0.11, 0.07, 0.90)).abs() < 1e-12);
        assert!((hold.break_even(0.50) - (0.50 + 0.07 * 0.50 * 0.50)).abs() < 1e-12);
        // At the asks the shadow lane has been buying, the held bar is far above the gates bar.
        assert!(hold.break_even(0.79) > 0.79 && hold.break_even(0.79) > gates.break_even(0.79));
    }

    /// A whole training cycle on the research harness's own June to July 2026 market
    /// files, bars and funding: loads them from a temp data dir laid out as the pipeline
    /// lays it out, fits, calibrates, scores the newest fold, gates, and adopts into a
    /// temp serving path. Prints the report. Run with `GBOOST_PLANB_REFERENCE_DIR` set
    /// to a harness data dir (`markets/*.json`, `btc_1m.jsonl`, `futures_stats.json`).
    #[test]
    #[ignore = "needs the research harness's data directory"]
    fn a_full_cycle_runs_on_the_reference_data() {
        let src = PathBuf::from(std::env::var("GBOOST_PLANB_REFERENCE_DIR").unwrap());
        let tmp = std::env::temp_dir().join(format!("dradis-gboost-planb-cycle-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let dir = DataDir { root: tmp.join("pipeline") };
        std::fs::create_dir_all(dir.markets()).unwrap();
        std::fs::create_dir_all(dir.klines()).unwrap();
        // Markets: the harness files are already in the record shape.
        let mut n = 0;
        let mut last_w = 0;
        for e in std::fs::read_dir(src.join("markets")).unwrap().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(w) = name.strip_suffix(".json").and_then(|s| s.parse::<i64>().ok()) {
                std::fs::copy(e.path(), dir.market(w)).unwrap();
                n += 1;
                last_w = last_w.max(w);
            }
        }
        // Bars: one file per UTC day.
        let mut days: BTreeMap<chrono::NaiveDate, KlineDay> = BTreeMap::new();
        for line in std::fs::read_to_string(src.join("btc_1m.jsonl")).unwrap().lines() {
            let r: Vec<serde_json::Value> = serde_json::from_str(line).unwrap();
            let open_s = r[0].as_i64().unwrap() / 1000;
            let f = |i: usize| r[i].as_str().unwrap().parse::<f64>().unwrap();
            let d = days.entry(utc_day(open_s)).or_insert_with(|| KlineDay { day: utc_day(open_s).to_string(), complete: true, bars: Vec::new(), denomination: expected_kline_denomination().to_string() });
            d.bars.push([open_s as f64, f(1), f(2), f(3), f(4)]);
        }
        for (day, d) in &days { write_json_atomically(&dir.kline_day(*day), d).unwrap(); }
        let fs: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(src.join("futures_stats.json")).unwrap()).unwrap();
        let mut funding: Vec<(i64, f64)> = fs["funding"].as_array().unwrap().iter()
            .map(|x| (x["fundingTime"].as_i64().unwrap() / 1000, x["fundingRate"].as_str().unwrap().parse().unwrap())).collect();
        funding.sort_by_key(|x| x.0);
        write_json_atomically(&dir.funding(), &funding).unwrap();
        let serving = tmp.join("btc-gboost_planb_v1.json");
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let inputs = CycleInputs {
            asset: "btc".into(), dir: dir.clone(), serving_path: serving.clone(), plan, now: last_w + 3600 + 1800,
            window_days: 120, holdout_days: 14, min_trades: 30, min_win: 0.53, budget: 2.0, auto_adopt: true, threads: fit_threads(), fit_memory_limit_gb: 8.0,
            incumbent_shadow_trades: 0, shadow_min_trades: 40,
        };
        let t0 = Instant::now();
        let rep = run_cycle_blocking(&inputs);
        println!("markets copied: {n}; cycle in {:.1}s\n{}", t0.elapsed().as_secs_f64(), serde_json::to_string_pretty(&rep).unwrap());
        assert_ne!(rep.decision, "error", "{}", rep.detail);
        assert!(dir.candidate().exists());
        if rep.decision == "adopted" || rep.decision == "shadow_adopted" {
            let m = load_model(&serving).unwrap();
            assert_eq!(m.trained_by.as_deref(), Some("dradis-engine"));
            assert_eq!(m.plan, Some([0.20, 0.11, 0.43, 0.75]));
            // A second cycle now has an incumbent to beat.
            let rep2 = run_cycle_blocking(&CycleInputs { now: inputs.now + 3600, ..CycleInputs { asset: "btc".into(), dir: dir.clone(), serving_path: serving.clone(), plan, now: 0, window_days: 120, holdout_days: 14, min_trades: 30, min_win: 0.53, budget: 2.0, auto_adopt: true, threads: fit_threads(), fit_memory_limit_gb: 8.0, incumbent_shadow_trades: 0, shadow_min_trades: 40 } });
            println!("second cycle: {} ({})", rep2.decision, rep2.detail);
            assert!(rep2.incumbent.is_some());
            assert_eq!(rep2.incumbent_version.as_deref(), rep.model_version.as_deref());
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// The fetchers against the live public APIs from wherever this runs: one resolved
    /// market, its day of bars, and the funding history, then rows from them.
    #[tokio::test]
    #[ignore = "network"]
    async fn live_fetch_builds_rows_for_a_recent_market() {
        let now = Utc::now().timestamp();
        let w = floor_hour(now - 3 * 3600);
        let rec = match fetch_market(w, now).await.unwrap() {
            Fetched::Record(r) => r,
            Fetched::NotResolved => panic!("a market three hours old should have resolved"),
        };
        println!("{}: tape {} prints, hist {}/{} points, up_won {:?}", rec.slug, rec.tape.len(), rec.hist["0"].len(), rec.hist["1"].len(), rec.up_won());
        assert!(!rec.missing && rec.up_won().is_some());
        let day = fetch_klines_day(utc_day(w), now).await.unwrap();
        let prev = fetch_klines_day(utc_day(w - 86400), now).await.unwrap();
        println!("bars: {} today ({}), {} yesterday (complete {})", day.bars.len(), day.day, prev.bars.len(), prev.complete);
        // Funding comes from fapi alone. From a US address it answers 451, and the honest
        // outcome is rows with no funding, which the fit then zeroes and stamps.
        let funding = match fetch_funding_since(now - 3 * 86400).await {
            Ok((f, host)) => { println!("funding: {} rows from {host}, last {:?}", f.len(), f.last()); assert!(!f.is_empty()); f }
            Err(e) => { println!("funding unavailable here ({e}); rows will carry none"); Vec::new() }
        };
        let bars: Vec<Bar> = bars_from_day(&prev).chain(bars_from_day(&day)).collect();
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.43, hi: 0.75, fee: 0.07, margin: 0.10, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0 };
        let rows = build_market_rows(w, &rec, &bars, &funding, (&[], &[]), &plan);
        println!("rows: {} ({} eligible); first: ask {:.3} y {} exit {:?}", rows.len(), rows.iter().filter(|r| r.elig).count(), rows[0].ask, rows[0].y, rows[0].exit);
        assert!(rows.len() >= 60);
        let xs: Vec<[f64; N_FEATURES]> = rows.iter().map(|r| r.features).collect();
        let dead: Vec<&str> = dead_columns(&xs).into_iter().map(|j| FEATURE_NAMES[j]).collect();
        println!("dead columns here: {dead:?}");
        assert_eq!(rows.iter().all(|r| !r.features[22].is_nan()), !funding.is_empty(), "funding is in every row exactly when a source answered");
        println!("memory: {:?}, refusal {:?}", read_memory(), memory_refusal(&read_memory()));
    }

    /// Production, 2026-09-13: one 429 on a May market during the backfill stayed on the
    /// card as `last_error` for hours after the next pass had fetched it. A standing
    /// error must clear when its source succeeds or its record appears on disk, and a
    /// failure that keeps failing must stay visible.
    #[test]
    fn last_error_reflects_current_trouble_only() {
        let mut st = PipelineStatus::default();
        assert!(st.last_error.is_none());
        st.note_error("market:1778950800", "bitcoin-up-or-down-may-16-2026-1pm-et: HTTP 429".into());
        assert!(st.last_error.as_deref().unwrap().contains("HTTP 429"));
        // The next pass fetched it: the record exists, so the error is over.
        st.reconcile_market_errors(|w| w == 1778950800);
        assert!(st.last_error.is_none(), "{:?}", st.last_error);
        assert!(st.errors.is_empty());
        // A retry that succeeds directly clears it too.
        st.note_error("market:1778950800", "HTTP 429".into());
        st.clear_error("market:1778950800");
        assert!(st.last_error.is_none());
        // Two markets failing, one heals: the other is still shown.
        st.note_error("market:100", "a: HTTP 429".into());
        st.note_error("market:200", "b: HTTP 503".into());
        st.reconcile_market_errors(|w| w == 200);
        assert_eq!(st.last_error.as_deref(), Some("a: HTTP 429"));
        assert_eq!(st.errors.len(), 1);
        // A persistent funding failure stays until funding succeeds, whatever the markets do.
        st.note_error("funding", "funding history unavailable: HTTP 503".into());
        st.reconcile_market_errors(|_| true);
        assert_eq!(st.last_error.as_deref(), Some("funding history unavailable: HTTP 503"));
        st.clear_error("bars"); // clearing a source that is not failing changes nothing
        assert_eq!(st.last_error.as_deref(), Some("funding history unavailable: HTTP 503"));
        st.clear_error("funding");
        assert!(st.last_error.is_none() && st.errors.is_empty());
        // The card line drops the error once it is gone.
        update_status("testerr", |s| { s.phase = "idle".into(); s.note_error("bars", "Binance bars for 2026-09-13 unavailable: timeout".into()); });
        assert!(status_line("testerr").unwrap().contains("last error: Binance bars"));
        update_status("testerr", |s| s.clear_error("bars"));
        assert_eq!(status_line("testerr").as_deref(), Some("data current"));
    }

    /// Customer ticket, 2026-10-26: a US-hosted instance showed "last error: live
    /// futures metrics unavailable: HTTP 451" for the life of the box. A region block
    /// is a note, not an error; it leaves with its source like any other, and a
    /// source that was blocked and now fails another way is an error again.
    #[test]
    fn a_region_block_is_a_note_not_an_error() {
        let mut st = PipelineStatus::default();
        st.note_error("metrics_live", "live futures metrics unavailable: HTTP 451 Unavailable For Legal Reasons".into());
        assert!(st.last_error.is_none() && st.errors.is_empty(), "{:?}", st.last_error);
        assert_eq!(st.region_notes.len(), 1);
        st.note_error("funding", "funding history unavailable: HTTP 451 Unavailable For Legal Reasons".into());
        st.note_error("bars", "Binance bars for 2026-10-26 unavailable: timeout".into());
        assert_eq!(st.last_error.as_deref(), Some("Binance bars for 2026-10-26 unavailable: timeout"));
        assert_eq!(st.region_notes.len(), 2);
        st.note_error("funding", "funding history unavailable: HTTP 503".into());
        assert_eq!(st.region_notes.len(), 1);
        assert!(st.errors.contains_key("funding"));
        st.note_error("funding", "funding history unavailable: HTTP 451 Unavailable For Legal Reasons".into());
        assert!(!st.errors.contains_key("funding"), "blocked again: no longer an error");
        assert_eq!(st.last_error.as_deref(), Some("Binance bars for 2026-10-26 unavailable: timeout"));
        st.clear_error("metrics_live");
        st.clear_error("funding");
        assert!(st.region_notes.is_empty());
        update_status("testregion", |s| {
            s.phase = "idle".into();
            s.note_error("funding", "funding history unavailable: HTTP 451 Unavailable For Legal Reasons".into());
            s.note_error("metrics_live", "live futures metrics unavailable: HTTP 451 Unavailable For Legal Reasons".into());
        });
        let line = status_line("testregion").unwrap();
        assert!(line.contains("not served from this region (HTTP 451): funding history, live futures open interest and taker ratio"), "{line}");
        assert!(!line.contains("last error"), "{line}");
    }

    /// An insufficient-data cycle is retried within the hour; every other outcome
    /// waits the configured interval, and a zero knob still means one hour.
    #[test]
    fn insufficient_data_is_retried_hourly() {
        assert_eq!(retrain_interval_secs("adopted", 24), 24 * 3600);
        assert_eq!(retrain_interval_secs("rejected", 6), 6 * 3600);
        assert_eq!(retrain_interval_secs("insufficient_data", 24), 3600);
        assert_eq!(retrain_interval_secs("insufficient_data", 1), 3600);
        assert_eq!(retrain_interval_secs("error", 0), 3600);
    }

    /// Production, 2026-09-13, engine v1.1.6: a t3.medium (the template's default and
    /// smallest type) was refused with "this machine has 3.7 GB of memory and a
    /// training run needs 4 GB; use a t3.medium or larger". The gate compared the
    /// kernel's MemTotal, which is always below the nominal size, against 4 GiB. It
    /// now measures headroom against the fit's peak, so the machine that has room
    /// trains and the reason, when there is one, is true of the machine it describes.
    #[test]
    fn a_t3_medium_trains_and_a_t3_small_is_refused() {
        // The production t3.medium's /proc/meminfo, verbatim, with the engine, Control
        // Tower and nginx running and no container limit (memory.max was "max").
        let meminfo = "MemTotal:        3924236 kB\nMemFree:         2410844 kB\nMemAvailable:    3176132 kB\nBuffers:            2144 kB\nCached:           880412 kB\n";
        let (total, available) = parse_meminfo(meminfo);
        assert_eq!(total, Some(4_018_417_664), "MemTotal matches `free -b`");
        assert_eq!(available, Some(3_252_359_168));
        let medium = MemoryReading { total, available, limit: None, used: None };
        assert_eq!(medium.headroom(), available);
        assert_eq!(medium.capacity(), total);
        assert_eq!(memory_refusal(&medium), None, "a t3.medium has 3.0 GB free: room for a 2 GB fit");

        // A t3.small: 1.9 GB reported, about 1.1 GB free beside the same stack.
        let gib = 1024u64 * 1024 * 1024;
        let small = MemoryReading { total: Some(2_002_000 * 1024), available: Some(1_150_000 * 1024), limit: None, used: None };
        let why = memory_refusal(&small).expect("a t3.small is refused");
        assert!(why.starts_with("training refused: a fit needs 2.0 GB free beside the engine"), "{why}");
        assert!(why.contains("1.1 GB free of 1.9 GB"), "{why}");
        assert!(why.contains("use a t3.medium (4 GB) or larger"), "{why}");
        // The type it recommends is one it would not refuse.
        assert!(memory_refusal(&medium).is_none());

        // A t3.medium that something else has filled (a local LLM, say) is refused
        // for the real reason and is not told to buy the instance it is already on.
        let busy = MemoryReading { total, available: Some(gib + gib / 2), limit: None, used: None };
        let why = memory_refusal(&busy).expect("1.5 GB free is refused");
        assert!(why.contains("1.5 GB free of 3.7 GB") && why.contains("something else is using the memory"), "{why}");
        assert!(!why.contains("t3.medium"), "{why}");

        // The boundary is the fit's peak, on headroom alone.
        let at = |free: u64| MemoryReading { total, available: Some(free), limit: None, used: None };
        assert!(memory_refusal(&at(2 * gib - 1)).is_some());
        assert!(memory_refusal(&at(2 * gib)).is_none());
        // No MemAvailable (an old kernel, a Mac): the total stands in for it.
        assert!(memory_refusal(&MemoryReading { total, ..Default::default() }).is_none());
        assert!(memory_refusal(&MemoryReading { total: Some(1900 * 1024 * 1024), ..Default::default() }).is_some());
        // Nothing readable at all does not block training.
        assert_eq!(memory_refusal(&MemoryReading::default()), None);
        // This box reports something sensible (printed so a run under a container
        // limit shows what the kernel and cgroup gave it).
        let here = read_memory();
        eprintln!("this box: {here:?}, headroom {:?}, refusal {:?}", here.headroom(), memory_refusal(&here));
        assert!(here.total.is_none_or(|b| b > 256 * 1024 * 1024), "{here:?}");
        assert!(here.headroom().is_none_or(|b| b > 0), "{here:?}");
        // The card shows the reason verbatim.
        update_status("testmem", |s| { s.phase = "memory_too_small".into(); s.memory_refusal = Some(why.clone()); });
        assert_eq!(status_line("testmem").as_deref(), Some(why.as_str()));
    }

    /// A container memory limit is respected: what counts is the room left under it,
    /// and the reason names the limit, not the machine.
    #[test]
    fn a_container_limit_caps_the_headroom() {
        let gib = 1024u64 * 1024 * 1024;
        let host = (Some(16 * gib), Some(14 * gib));
        // A 3 GB limit with 1.5 GB already used leaves 1.5 GB: refused, naming the limit.
        let tight = MemoryReading { total: host.0, available: host.1, limit: Some(3 * gib), used: Some(gib + gib / 2) };
        assert_eq!(tight.headroom(), Some(gib + gib / 2));
        assert_eq!(tight.capacity(), Some(3 * gib), "memory_bytes reports the limit when it is the smaller");
        let why = memory_refusal(&tight).expect("refused");
        assert!(why.contains("the container's memory limit of 3.0 GB leaves 1.5 GB"), "{why}");
        assert!(why.contains("raise the container's memory limit") && !why.contains("t3.medium"), "{why}");
        // The same limit with 0.8 GB used leaves 2.2 GB: trains.
        let roomy = MemoryReading { limit: Some(3 * gib), used: Some(800 * 1024 * 1024), ..tight };
        assert_eq!(memory_refusal(&roomy), None);
        // A limit whose usage cannot be read counts in full, and a limit below the
        // fit's peak refuses however empty the machine is.
        assert_eq!(memory_refusal(&MemoryReading { limit: Some(3 * gib), used: None, ..tight }), None);
        assert!(memory_refusal(&MemoryReading { limit: Some(gib), used: None, ..tight }).is_some());
        // A limit larger than the machine's room changes nothing: the machine binds.
        let medium = MemoryReading { total: Some(4_018_417_664), available: Some(3_252_359_168), limit: Some(8 * gib), used: Some(gib) };
        assert_eq!(medium.headroom(), Some(3_252_359_168));
        assert_eq!(medium.capacity(), Some(4_018_417_664));
        assert_eq!(memory_refusal(&medium), None);
        // The cgroup's page cache is reclaimable and must not count as used: a v2
        // memory.stat's `file` (and a v1 `total_cache`) is what read_memory subtracts.
        let v2 = "anon 734003200\nfile 2147483648\nkernel 12345\nfile_mapped 1024\n";
        assert_eq!(parse_cgroup_stat(v2, "file"), Some(2_147_483_648));
        assert_eq!(parse_cgroup_stat(v2, "file_mapped"), Some(1024), "exact key, not a prefix");
        assert_eq!(parse_cgroup_stat("cache 1\ntotal_cache 99\n", "total_cache"), Some(99));
        assert_eq!(parse_cgroup_stat(v2, "swap"), None);
    }

    #[test]
    fn slugs_carry_the_year_and_eastern_time() {
        // 2026-09-12 15:00 UTC is 11 AM EDT.
        assert_eq!(slug_for(1789225200), "bitcoin-up-or-down-september-12-2026-11am-et");
        // 2026-03-01 15:00 UTC is 10 AM EST.
        assert_eq!(slug_for(1772377200), "bitcoin-up-or-down-march-1-2026-10am-et");
        // Midnight and noon.
        assert_eq!(slug_for(1780286400), "bitcoin-up-or-down-june-1-2026-12am-et");
        assert_eq!(slug_for(1780329600), "bitcoin-up-or-down-june-1-2026-12pm-et");
        // [B170] After Polymarket's 2026-11-17 cutover the slug is unix-keyed.
        assert_eq!(slug_for(1794956400), "bitcoin-up-or-down-november-17-2026-6pm-et");
        assert_eq!(slug_for(1794960000), "btc-updown-1h-1794960000");
        assert_eq!(slug_for(1797879600), "btc-updown-1h-1797879600");
    }

    #[test]
    fn a_record_resolves_only_on_a_zero_one_price_pair() {
        let mut r = MarketRecord { outcome_prices: Some(r#"["1", "0"]"#.into()), ..Default::default() };
        assert_eq!(r.up_won(), Some(true));
        r.outcome_prices = Some(r#"["0", "1"]"#.into());
        assert_eq!(r.up_won(), Some(false));
        r.outcome_prices = Some(r#"["0.5", "0.5"]"#.into());
        assert_eq!(r.up_won(), None);
        r.outcome_prices = None;
        assert_eq!(r.up_won(), None);
    }

    #[test]
    fn the_status_line_reports_progress_and_the_last_decision() {
        update_status("teststatus", |s| { s.phase = "backfilling".into(); s.backfill_done = 120; s.backfill_total = 480; });
        assert_eq!(status_line("teststatus").as_deref(), Some("backfilling training data: 120 of 480 markets (25%)"));
        update_status("teststatus", |s| {
            s.phase = "idle".into();
            s.last_cycle = Some(CycleReport { decision: "rejected".into(), detail: "candidate failed the holdout gate: 12 holdout trades, fewer than the 30 required".into(), finished_at: "2026-09-14T03:00:00Z".into(), ..Default::default() });
        });
        let line = status_line("teststatus").unwrap();
        assert!(line.starts_with("data current | last cycle 2026-09-13 23:00 ET (rejected): candidate failed"), "{line}");
    }

    /// Measure how the entry margin and the ask band trade entry RATE against
    /// return, on the stored data, so the pair can be chosen from evidence
    /// rather than picked.
    ///
    /// The plan's 0.10 margin and $0.43-$0.75 band were frozen from the
    /// pre-registration and have never been swept. At those settings the rule
    /// fires about once a fortnight, which makes a 40-trade shadow record roughly
    /// 560 days away — the lane records but cannot promote.
    ///
    /// Take-profit and stop are NOT swept: they are baked into each row's label
    /// (`ret`, `exit`) at build time, so moving them would need a relabel, and
    /// changing them changes what the model's probabilities mean. Margin and band
    /// are applied at decision time over fixed labels, so this is an honest
    /// re-read of the same rows.
    ///
    /// Run with:
    ///   GBOOST_SWEEP_DIR=<store> GBOOST_SWEEP_MODEL=<model.json> \
    ///     cargo test --release sweep_the_entry_margin -- --ignored --nocapture
    #[test]
    #[ignore = "needs a stored GBoost data directory and a model file"]
    fn sweep_the_entry_margin_and_ask_band() {
        let dir = std::env::var("GBOOST_SWEEP_DIR").expect("GBOOST_SWEEP_DIR");
        let model_path = std::env::var("GBOOST_SWEEP_MODEL").expect("GBOOST_SWEEP_MODEL");
        let model = crate::vipers::gboost_planb::load_model(std::path::Path::new(&model_path))
            .expect("model loads");
        let window_days: i64 = std::env::var("GBOOST_SWEEP_WINDOW").ok()
            .and_then(|s| s.parse().ok()).unwrap_or(120);
        let holdout_days: i64 = std::env::var("GBOOST_SWEEP_HOLDOUT").ok()
            .and_then(|s| s.parse().ok()).unwrap_or(14);

        let plan = Plan {
            entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90,
            lo: 0.0, hi: 1.0, fee: 0.07, margin: 0.0, first_minute: 5, last_minute: 45, hold: false, side_margin: 0.0,
        };
        let inputs = CycleInputs {
            asset: "btc".into(), dir: DataDir::at(std::path::PathBuf::from(&dir)),
            serving_path: std::path::PathBuf::from(&model_path), plan,
            now: Utc::now().timestamp(), window_days, holdout_days,
            min_trades: 30, min_win: 0.53, budget: 2.0, auto_adopt: false,
            threads: 1, fit_memory_limit_gb: 8.0, incumbent_shadow_trades: 0, shadow_min_trades: 40,
        };
        // Band wide open at build time so every row survives to be filtered here.
        let (rows, _markets, _span, _recorded) = load_rows(&inputs).expect("rows build");
        // `GBOOST_SWEEP_BACK` slides the fold back by whole fold-widths, so a
        // combination chosen on the newest fold can be re-read on an earlier,
        // DISJOINT one. Without that check the sweep is choosing and scoring on
        // the same rows, which is how you pick noise and call it a setting.
        let back: i64 = std::env::var("GBOOST_SWEEP_BACK").ok()
            .and_then(|s| s.parse().ok()).unwrap_or(0);
        let fold_end = floor_hour(inputs.now) - back * holdout_days * 86400;
        let fold_start = fold_end - holdout_days * 86400;
        let test: Vec<&TrainingRow> = rows.iter()
            .filter(|r| r.w >= fold_start && r.w < fold_end).collect();
        assert!(!test.is_empty(), "no rows in the holdout fold");

        let feats: Vec<[f64; N_FEATURES]> = test.iter().map(|r| r.features).collect();
        let p: Vec<f64> = model.predict(&feats).into_iter().map(|x| x.1).collect();
        let fold_days = holdout_days.max(1) as f64;

        println!("\nfold rows {} over {holdout_days} d, model {}", test.len(), model.version);
        println!("{:>6} {:>6} {:>6} | {:>7} {:>9} {:>7} {:>7} {:>9}",
                 "margin", "lo", "hi", "trades", "per 14d", "mean%", "win", "lo bound%");
        for &margin in &[0.10f64, 0.08, 0.06, 0.05, 0.04, 0.03, 0.02] {
            for &(lo, hi) in &[(0.43f64, 0.75f64), (0.35, 0.80), (0.30, 0.85), (0.25, 0.90), (0.15, 0.95)] {
                let keep: Vec<usize> = (0..test.len()).filter(|&i| lo <= test[i].ask && test[i].ask <= hi).collect();
                if keep.is_empty() { continue; }
                let sub: Vec<&TrainingRow> = keep.iter().map(|&i| test[i]).collect();
                let subp: Vec<f64> = keep.iter().map(|&i| p[i]).collect();
                let st = rule_stats(&sub, &subp, &Plan { lo, hi, margin, ..plan });
                if st.trades == 0 { continue; }
                println!("{:>6.2} {:>6.2} {:>6.2} | {:>7} {:>9.1} {:>7.2} {:>7.3} {:>9.2}",
                         margin, lo, hi, st.trades, st.trades as f64 * 14.0 / fold_days,
                         st.mean_ret * 100.0, st.win, st.ci_lo * 100.0);
            }
        }
        println!();
    }

    /// Loads a model file named by `DRADIS_PLANB_REPRO_MODEL` the way the viper and
    /// the trainer do (`load_model`) and reports the process's peak resident memory
    /// over the load, against the file's size. The booster parses its JSON through a
    /// generic value tree first, so a file costs several times its size to load.
    /// Ignored: it needs a model file and the figure only means something in release.
    #[test]
    #[ignore]
    fn repro_model_load() {
        let Ok(path) = std::env::var("DRADIS_PLANB_REPRO_MODEL") else { eprintln!("DRADIS_PLANB_REPRO_MODEL not set"); return; };
        let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let pid = std::process::id();
        let rss = || std::process::Command::new("ps").args(["-o", "rss=", "-p", &pid.to_string()]).output().ok()
            .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse::<u64>().ok()).unwrap_or(0);
        let before = rss();
        let peak = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (p2, s2) = (peak.clone(), stop.clone());
        let sampler = std::thread::spawn(move || {
            while !s2.load(std::sync::atomic::Ordering::Relaxed) {
                let kb = std::process::Command::new("ps").args(["-o", "rss=", "-p", &pid.to_string()]).output().ok()
                    .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse::<u64>().ok()).unwrap_or(0);
                p2.fetch_max(kb, std::sync::atomic::Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(200));
            }
        });
        let t0 = Instant::now();
        let model = crate::vipers::gboost_planb::load_model(Path::new(&path)).expect("model loads");
        let loaded = model.trees;
        let after = rss();
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = sampler.join();
        let gb = |kb: u64| kb as f64 / 1_048_576.0;
        println!(
            "model {} ({:.0} MB, {} trees) loaded in {:.1}s: rss before {:.2} GB, peak {:.2} GB, after {:.2} GB -> peak cost {:.1}x the file, resident cost {:.1}x",
            path, size as f64 / 1e6, loaded, t0.elapsed().as_secs_f64(), gb(before), gb(peak.load(std::sync::atomic::Ordering::Relaxed)), gb(after),
            (gb(peak.load(std::sync::atomic::Ordering::Relaxed)) - gb(before)) * 1e9 / size as f64,
            (gb(after) - gb(before)) * 1e9 / size as f64,
        );
    }

    /// Replays one production training cycle against a data store copied off an
    /// instance (`DRADIS_PLANB_REPRO_DIR`, the `logs/gboost_planb/btc` directory) at
    /// the moment the instance started it (`DRADIS_PLANB_REPRO_NOW`, unix seconds),
    /// and reports the fit's wall time, tree count and the process's peak resident
    /// memory. Ignored: it needs the copied store and runs for minutes.
    #[test]
    #[ignore]
    fn repro_production_cycle() {
        let Ok(root) = std::env::var("DRADIS_PLANB_REPRO_DIR") else { eprintln!("DRADIS_PLANB_REPRO_DIR not set"); return; };
        let now: i64 = std::env::var("DRADIS_PLANB_REPRO_NOW").ok().and_then(|v| v.parse().ok()).unwrap_or(1_792_033_816);
        let dir = DataDir::at(PathBuf::from(root));
        let serving = dir.root.join("repro-serving-model.json");
        let plan = Plan { entry: EntryRule::FirstAfter, tp: 0.20, sl: 0.11, tp_ceiling: 0.90, lo: 0.25, hi: 0.90, fee: 0.07, margin: 0.05, first_minute: 5, last_minute: 45, hold: true, side_margin: 0.0 };
        let threads: usize = std::env::var("DRADIS_PLANB_REPRO_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(1);
        // The engine's bound unless `DRADIS_PLANB_REPRO_LIMIT_GB` says otherwise, which is
        // how the bound was calibrated against the model file it yields.
        let limit_gb = std::env::var("DRADIS_PLANB_REPRO_LIMIT_GB").ok().and_then(|v| v.parse::<f32>().ok()).unwrap_or(FIT_MEMORY_LIMIT_GB);
        // The booster reports its stop reason through `log`; the engine's filter hides it
        // (`logbuf::build_env_filter`), the replay shows it.
        let _ = tracing_subscriber::fmt().with_env_filter("perpetual=info,dradis=info").with_test_writer().try_init();
        eprintln!("booster memory limit {limit_gb:.2} GB, threads {threads}");
        let inputs = CycleInputs {
            asset: "btc".into(), dir: dir.clone(), serving_path: serving, plan, now,
            window_days: 120, holdout_days: 14, min_trades: 30, min_win: 0.53, budget: 2.0, auto_adopt: false, threads, fit_memory_limit_gb: limit_gb,
            incumbent_shadow_trades: 0, shadow_min_trades: 40,
        };
        let peak = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (p2, s2) = (peak.clone(), stop.clone());
        let pid = std::process::id();
        let sampler = std::thread::spawn(move || {
            let t0 = Instant::now();
            while !s2.load(std::sync::atomic::Ordering::Relaxed) {
                if let Ok(out) = std::process::Command::new("ps").args(["-o", "rss=", "-p", &pid.to_string()]).output() {
                    if let Ok(kb) = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>() {
                        let prev = p2.fetch_max(kb, std::sync::atomic::Ordering::Relaxed);
                        if kb > prev + 262_144 { eprintln!("[{:>6.1}s] rss {:.2} GB", t0.elapsed().as_secs_f64(), kb as f64 / 1_048_576.0); }
                    }
                }
                std::thread::sleep(Duration::from_secs(2));
            }
        });
        let t0 = Instant::now();
        let rep = run_cycle_blocking(&inputs);
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = sampler.join();
        let cand_bytes = std::fs::metadata(dir.candidate()).map(|m| m.len()).unwrap_or(0);
        println!(
            "cycle {} in {:.1}s: decision {} | trees {} (memory limit {:.2} GB) | fit {} rows / cal {} / test {} | candidate.json {:.1} MB | peak rss {:.2} GB\n{}",
            rep.model_version.as_deref().unwrap_or("-"), t0.elapsed().as_secs_f64(), rep.decision, rep.trees, rep.fit_memory_limit_gb, rep.fit_rows, rep.cal_rows, rep.test_rows,
            cand_bytes as f64 / 1e6, peak.load(std::sync::atomic::Ordering::Relaxed) as f64 / 1_048_576.0, rep.detail,
        );
    }
}

#[cfg(test)]
mod metrics_tests {
    use super::*;
    use crate::vipers::gboost_planb::OI_ARCHIVE_STAMP_SHIFT_SECS;

    /// The archive's real header and two rows as served on 2026-09-22. Open interest
    /// is placed at `create_time + 300 s`, the taker ratio at `create_time` (check 3).
    #[test]
    fn archive_rows_land_on_the_api_stamps() {
        let csv = "create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n\
2026-09-20 00:45:00,BTCUSDT,107468.6330000000000000,8732405307.9261380000000000,1.09242907,2.08390900,0.94166944,0.34238500\n\
2026-09-20 00:30:00,BTCUSDT,107482.0080000000000000,8737599861.8673930000000000,1.09140768,2.08320500,0.94066465,0.81852200\n";
        let (oi, tl) = parse_metrics_csv(csv);
        let t0030 = chrono::NaiveDate::from_ymd_opt(2026, 9, 20).unwrap().and_hms_opt(0, 30, 0).unwrap().and_utc().timestamp();
        assert_eq!(oi, vec![(t0030 + OI_ARCHIVE_STAMP_SHIFT_SECS, 107482.008), (t0030 + 900 + OI_ARCHIVE_STAMP_SHIFT_SECS, 107468.633)], "sorted, and shifted onto the API stamp");
        assert_eq!(tl, vec![(t0030, 0.818522), (t0030 + 900, 0.342385)], "taker ratio at offset 0");
        assert!(parse_metrics_csv("nothing,here\n1,2\n").0.is_empty());
    }

    /// A single-entry zip built in memory round-trips through the header parser and
    /// inflater, for both stored and deflated entries.
    #[test]
    fn a_single_entry_zip_is_read_without_a_zip_crate() {
        use std::io::Write as _;
        let payload = b"create_time,sum_open_interest,sum_taker_long_short_vol_ratio\n2026-09-20 00:30:00,1,2\n".to_vec();
        let build = |method: u16, body: &[u8], usize_: u32| {
            let name = b"BTCUSDT-metrics-2026-09-20.csv";
            let mut z = vec![0x50, 0x4b, 0x03, 0x04, 20, 0, 0, 0];
            z.extend_from_slice(&method.to_le_bytes());
            z.extend_from_slice(&[0u8; 8]); // time, date, crc
            z.extend_from_slice(&(body.len() as u32).to_le_bytes());
            z.extend_from_slice(&usize_.to_le_bytes());
            z.extend_from_slice(&(name.len() as u16).to_le_bytes());
            z.extend_from_slice(&0u16.to_le_bytes());
            z.extend_from_slice(name);
            z.extend_from_slice(body);
            z
        };
        let mut enc = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
        enc.write_all(&payload).unwrap();
        let deflated = enc.finish().unwrap();
        assert_eq!(unzip_single_entry(&build(8, &deflated, payload.len() as u32)).unwrap(), payload);
        assert_eq!(unzip_single_entry(&build(0, &payload, payload.len() as u32)).unwrap(), payload);
        assert!(unzip_single_entry(b"PK\x05\x06").is_err());
        assert!(unzip_single_entry(&build(9, &payload, 1)).is_err(), "an unsupported method is an error, not garbage");
    }

    /// A column present only on the newest quarter of the fit rows is zeroed, as is
    /// one present everywhere except the newest day of the holdout; a column with
    /// full coverage, or one that is missing everywhere already (dead), is left to
    /// `dead_columns`.
    #[test]
    fn a_column_that_does_not_span_the_fold_is_zeroed() {
        let mut row = [1.0f64; N_FEATURES];
        row[FUNDING_COLUMN_FOR_TEST] = f64::NAN;
        let mut fit: Vec<[f64; N_FEATURES]> = vec![row; 100];
        for r in fit.iter_mut().take(75) { r[23] = f64::NAN; } // oi_d5 on the newest 25% only
        let cal = vec![row; 20];
        let mut test = vec![row; 40];
        let mut recent = vec![row; 5];
        for r in recent.iter_mut() { r[24] = f64::NAN; } // oi_d30 missing on the newest day
        for r in test.iter_mut().take(5) { r[24] = f64::NAN; }
        let partial = partial_columns(&[&fit, &cal, &test, &recent], MIN_COLUMN_COVERAGE);
        assert!(partial.contains(&23), "25% coverage in fit: {partial:?}");
        assert!(partial.contains(&24), "0% coverage on the newest day: {partial:?}");
        assert!(!partial.contains(&25) && !partial.contains(&0), "full coverage stays live: {partial:?}");
        assert!(partial.contains(&FUNDING_COLUMN_FOR_TEST), "a dead column is also partial; the union is what is zeroed");
        assert!(partial_columns(&[&[]], MIN_COLUMN_COVERAGE).is_empty(), "an empty set judges nothing");
    }
    const FUNDING_COLUMN_FOR_TEST: usize = 22;

    /// The live tail from `fapi`, which answers 451 from US addresses: this passes on
    /// the Ireland box and fails here by design. Ignored by default (network); run
    /// with `cargo test live_derivs_tail -- --ignored --nocapture`. Checks the paging
    /// terminates against a clamped `startTime` and that the taker series is the
    /// `buySellRatio` of `takerlongshortRatio`, in 5-minute buckets.
    #[tokio::test]
    #[ignore = "fapi.binance.com; 451 from US addresses"]
    async fn live_derivs_tail_pages_from_fapi() {
        let now = chrono::Utc::now().timestamp();
        // Older than retention: the API clamps rather than errors, and the loop must stop.
        let (oi, tl) = fetch_derivs_live_since(now - 45 * 86400).await.expect("fapi reachable");
        println!("oi rows={} ({:?} .. {:?}) tlsr rows={} ({:?} .. {:?})", oi.len(), oi.first(), oi.last(), tl.len(), tl.first(), tl.last());
        assert!(oi.len() > 1000 && tl.len() > 1000, "30 days at 5m is ~8,640 rows");
        assert!(oi.windows(2).all(|w| w[1].0 > w[0].0) && tl.windows(2).all(|w| w[1].0 > w[0].0));
        assert!(tl.iter().all(|(_, v)| *v > 0.0 && *v < 20.0), "buySellRatio is a ratio near 1, not an account count");
        let f = crate::vipers::gboost_planb::deriv_features_at(&oi, &tl, now - 600);
        assert!(f.oi_d5.is_some() && f.oi_d30.is_some() && f.tlsr.is_some() && f.tlsr15.is_some(), "{f:?}");
    }

    /// Downloads one real archive day. Ignored by default (network); run with
    /// `cargo test archive_day -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "downloads from data.binance.vision"]
    async fn live_archive_day_parses_into_five_minute_series() {
        let day = chrono::NaiveDate::from_ymd_opt(2026, 9, 20).unwrap();
        let d = fetch_metrics_day(day).await.expect("fetch").expect("published");
        println!("oi rows={} tlsr rows={} first={:?} last={:?}", d.oi.len(), d.tlsr.len(), d.oi.first(), d.oi.last());
        assert!(d.oi.len() > 250 && d.tlsr.len() > 250, "a day holds ~288 five-minute rows");
        assert!(d.oi.windows(2).all(|w| w[1].0 > w[0].0));
    }
}

#[cfg(test)]
mod venue_store_tests {
    use super::*;

    /// The store lives under the venue's name wherever the venue records its own
    /// markets, and at the original path on the venue with public history.
    #[test]
    fn the_store_is_the_venues_own_where_it_records() {
        let dir = DataDir::new("BTC");
        let expected = if has_public_history() {
            PathBuf::from("logs/gboost_planb/btc")
        } else {
            PathBuf::from(format!("logs/gboost_planb/{}/btc", crate::venues::ledger_venue()))
        };
        assert_eq!(dir.root, expected);
    }

    /// Only live-recorded, settled records count toward the training threshold.
    #[test]
    fn only_recorded_settled_markets_count() {
        let dir = DataDir::at(std::env::temp_dir().join(format!("dradis-store-{}", std::process::id())));
        let _ = std::fs::remove_dir_all(&dir.root);
        std::fs::create_dir_all(dir.markets()).unwrap();
        let mut rec = MarketRecord { recorded_live: true, outcome_prices: Some("[\"1\",\"0\"]".into()), ..Default::default() };
        write_json_atomically(&dir.market(7200), &rec).unwrap();          // recorded and settled: counts
        rec.outcome_prices = None;
        write_json_atomically(&dir.market(10_800), &rec).unwrap();        // recorded, unsettled: not yet
        rec.outcome_prices = Some("[\"0\",\"1\"]".into()); rec.recorded_live = false;
        write_json_atomically(&dir.market(14_400), &rec).unwrap();        // fetched elsewhere: never
        assert_eq!(settled_records(&dir, 0), 1);
        assert_eq!(settled_records(&dir, 7201), 0, "the window bound applies");
        let _ = std::fs::remove_dir_all(&dir.root);
    }

    /// [B172] On the Gamma store the holdout judges the live-recorded hours once
    /// the fold has enough of them; otherwise, and on other venues, every row.
    #[test]
    fn the_holdout_judges_recorded_hours_once_there_are_enough() {
        let row = |w: i64, y: bool| TrainingRow { w, k: 5, side: 0, ask: 0.5, features: [0.0; N_FEATURES], y, ret: 0.0, exit: ExitKind::Settle, exit_t: 0, elig: true };
        let rows: Vec<TrainingRow> = (0..120).map(|i| row((i / 2) * 3600, i % 2 == 0)).collect();
        let fold: Vec<&TrainingRow> = rows.iter().collect();
        let few: HashSet<i64> = (0..10).map(|m| m * 3600).collect();
        let (t, only) = holdout_rows(fold.clone(), &few, StoreSource::Gamma);
        assert_eq!((t.len(), only), (120, false), "20 recorded rows are too few: every row");
        let many: HashSet<i64> = (0..30).map(|m| m * 3600).collect();
        let (t, only) = holdout_rows(fold.clone(), &many, StoreSource::Gamma);
        assert_eq!((t.len(), only), (120, false), "60 rows in 30 hours: under a week of hours, every row");
        let week: Vec<TrainingRow> = (0..400).map(|i| row((i / 2) * 3600, i % 2 == 0)).collect();
        let recorded_week: HashSet<i64> = (0..MIN_RECORDED_HOLDOUT_HOURS as i64).map(|m| m * 3600).collect();
        let (t, only) = holdout_rows(week.iter().collect(), &recorded_week, StoreSource::Gamma);
        assert_eq!((t.len(), only), (2 * MIN_RECORDED_HOLDOUT_HOURS, true));
        let (t, only) = holdout_rows(week.iter().collect(), &recorded_week, StoreSource::VenueHistory);
        assert_eq!((t.len(), only), (400, false));
        assert!(pass_counts(true, false, false) && pass_counts(true, true, true) && pass_counts(true, true, false));
        assert!(!pass_counts(true, false, true), "a pass on every fold hour does not stand against a recorded-only cycle");
        assert!(!pass_counts(false, true, true));
        let one_label: Vec<TrainingRow> = (0..200).map(|i| row(i * 3600, true)).collect();
        let (t, only) = holdout_rows(one_label.iter().collect(), &(0..200).map(|m| m * 3600).collect(), StoreSource::Gamma);
        assert_eq!((t.len(), only), (200, false), "one outcome only is no judge");
    }

    /// [B172] A live-recorded intl hour takes Gamma's outcome, ids and tape and
    /// keeps its own book series and strike; anything else is the fetch as is.
    #[test]
    fn a_recorded_hour_is_settled_from_gamma_keeping_its_book_mids() {
        let mut hist = HashMap::new();
        hist.insert("0".to_string(), vec![HistPoint { t: 60, p: 0.41, a: Some(0.42) }]);
        let recorded = MarketRecord {
            slug: "btc-updown-1h-0".into(), recorded_live: true, tokens: vec!["u".into(), "d".into()],
            hist: hist.clone(), strike: Some(100.0), ..Default::default()
        };
        let fetched = MarketRecord {
            slug: "btc-updown-1h-0".into(), tokens: vec!["u".into(), "d".into()], condition_id: Some("0xc".into()),
            outcome_prices: Some("[\"1\",\"0\"]".into()), strike: Some(101.0),
            tape: vec![Print { ts: 61, side: "BUY".into(), o: 0, p: 0.42, s: 5.0 }], ..Default::default()
        };
        let s = settle_recorded(recorded.clone(), fetched.clone());
        assert_eq!((s.up_won(), s.recorded_live, s.strike, s.tape.len(), s.condition_id.as_deref()),
                   (Some(true), true, Some(100.0), 1, Some("0xc")));
        assert_eq!(s.hist["0"].iter().map(|h| (h.t, h.p, h.a)).collect::<Vec<_>>(), vec![(60, 0.41, Some(0.42))]);
        let swapped = MarketRecord { tokens: vec!["d".into(), "u".into()], ..fetched.clone() };
        assert!(!settle_recorded(recorded.clone(), swapped).recorded_live, "legs in another order: the fetch as is");
        let gone = MarketRecord { missing: true, ..Default::default() };
        assert!(settle_recorded(recorded, gone).missing);
    }
}

#[cfg(test)]
mod squadron_plan_tests {
    use super::*;

    /// The pipeline finds the asset's squadron through the live config registry,
    /// which every venue loop now registers into; the id and a plan come back.
    #[test]
    fn a_registered_btc_squadron_gives_the_pipeline_its_plan() {
        let handle = std::sync::Arc::new(std::sync::RwLock::new(crate::helpers::dynamic_config::DynamicConfig::default()));
        crate::helpers::dynamic_config::register_squadron_config_handle("btc-open", handle);
        let (id, plan) = squadron_plan("btc").expect("a registered btc squadron");
        assert!(id == "btc" || id.starts_with("btc-"), "{id}");
        assert!(plan.tp > 0.0 && plan.sl > 0.0, "a plan built from the squadron's own knobs");
        assert!(squadron_plan("no-such-asset").is_none());
    }
}

#[cfg(test)]
mod kline_denomination_tests {
    use super::*;

    /// A day file written before the tag existed is USDT; a tagged day matches
    /// only its own tag.
    #[test]
    fn an_untagged_kline_day_is_usdt() {
        let legacy = KlineDay { day: "2026-10-01".into(), complete: true, bars: Vec::new(), denomination: String::new() };
        assert!(kline_day_matches(&legacy, "usdt"));
        assert!(!kline_day_matches(&legacy, "usd"));
        let usd = KlineDay { denomination: "usd".into(), ..legacy.clone() };
        assert!(kline_day_matches(&usd, "usd"));
        assert!(!kline_day_matches(&usd, "usdt"));
        assert_eq!(kline_denomination_tag(crate::raptors::price::MarkDenomination::QuoteAsset), "usdt");
        assert_eq!(kline_denomination_tag(crate::raptors::price::MarkDenomination::Usd), "usd");
    }
}

#[cfg(test)]
mod venue_history_tests {
    use super::*;
    use crate::venues::core::{HistoryQuote, HourlyHistory};
    use crate::vipers::gboost_planb::Bar;

    fn history(w: i64, up_won: Option<bool>, minutes: std::ops::Range<i64>) -> HourlyHistory {
        HourlyHistory {
            ticker: "KXBTCD-T".into(), yes_token: "KXBTCD-T#yes".into(), no_token: "KXBTCD-T#no".into(),
            strike: Some(100.0), up_won,
            // A 2-cent-wide book drifting up through the hour.
            quotes: minutes.map(|m| HistoryQuote { t: w + 60 * m, yes_bid: 0.44 + m as f64 * 0.002, yes_ask: 0.46 + m as f64 * 0.002 }).collect(),
        }
    }

    fn bars(w: i64) -> Vec<Bar> {
        ((w - 62 * 60)..(w + 3600)).step_by(60)
            .map(|o| { let px = 100.0 + ((o - w) as f64) / 36_000.0; Bar { open_s: o, open: px, high: px + 0.1, low: px - 0.1, close: px + 0.01 } })
            .collect()
    }

    /// A venue's history becomes the store's record: mids and asks for both legs
    /// (the NO leg the complement), the venue's leg ids, strike, settlement, no
    /// tape, and the record builds rows whose entry is the ASK the book showed,
    /// not the mid plus half a cent.
    #[test]
    fn venue_history_builds_rows_at_the_quoted_ask() {
        let w = 1_792_000_800i64;
        let rec = record_from_history(w, &history(w, Some(true), 0..60));
        assert_eq!(rec.tokens, vec!["KXBTCD-T#yes", "KXBTCD-T#no"]);
        assert_eq!((rec.strike, rec.up_won(), rec.recorded_live, rec.tape.len()), (Some(100.0), Some(true), false, 0));
        assert!(rec.has_quotes());
        let y0 = &rec.hist["0"][0]; let n0 = &rec.hist["1"][0];
        assert!((y0.p - 0.45).abs() < 1e-12 && y0.a == Some(0.46), "YES mid and ask: {y0:?}");
        assert!((n0.p - 0.55).abs() < 1e-12 && (n0.a.unwrap() - 0.56).abs() < 1e-12, "NO is the complement: {n0:?}");
        let plan = Plan::from_config(&DynamicConfig::default(), 0.07);
        let rows = build_market_rows(w, &rec, &bars(w), &[], (&[], &[]), &plan);
        assert!(!rows.is_empty(), "a fetched record with quotes needs no tape");
        for r in &rows {
            // The entry is the ask AT the decision minute (the candle closing at it):
            // at minute k the YES ask is 0.46 + 0.002 k, the NO ask 1 - (0.44 + 0.002 k).
            let m = r.k as f64;
            let expect = if r.side == 0 { 0.46 + 0.002 * m } else { 1.0 - (0.44 + 0.002 * m) };
            assert!((r.ask - expect).abs() < 1e-9, "side {} minute {}: ask {} expected {expect}", r.side, r.k, r.ask);
        }
        // A record without asks (an older store) still falls back to mid + HALF_SPREAD.
        let mut old = rec.clone();
        for h in old.hist.values_mut() { for p in h.iter_mut() { p.a = None; } }
        assert!(!old.has_quotes());
        assert!(build_market_rows(w, &old, &bars(w), &[], (&[], &[]), &plan).is_empty(), "fetched, no tape, no quotes: a dead market as before");
        old.recorded_live = true;
        let rows = build_market_rows(w, &old, &bars(w), &[], (&[], &[]), &plan);
        let r = rows.iter().find(|r| r.side == 0).unwrap();
        assert!((r.ask - (0.45 + 0.002 * (r.k + 1) as f64 + HALF_SPREAD)).abs() < 1e-9, "mid plus half a spread: {}", r.ask);
    }

    /// A record written live before asks were kept takes them from the venue's
    /// quotes: each first-tick sample gets the ask of the candle closing at that
    /// minute's start; a point with no candle within the staleness bound keeps
    /// none. Nothing to merge reports false.
    #[test]
    fn old_live_records_take_their_asks_from_the_venues_quotes() {
        let w = 1_792_000_800i64;
        let mut rec = MarketRecord { recorded_live: true, ..Default::default() };
        // Samples at the first tick of minutes 5, 6 and 40.
        rec.hist.insert("0".into(), vec![HistPoint { t: w + 301, p: 0.45, a: None }, HistPoint { t: w + 362, p: 0.46, a: None }, HistPoint { t: w + 2401, p: 0.50, a: None }]);
        rec.hist.insert("1".into(), vec![HistPoint { t: w + 301, p: 0.55, a: None }, HistPoint { t: w + 362, p: 0.54, a: None }, HistPoint { t: w + 2401, p: 0.50, a: None }]);
        // Candles closing at minutes 5 and 6 only.
        let quotes = vec![HistoryQuote { t: w + 300, yes_bid: 0.44, yes_ask: 0.46 }, HistoryQuote { t: w + 360, yes_bid: 0.45, yes_ask: 0.47 }];
        assert!(merge_quotes(&mut rec, &quotes));
        assert_eq!(rec.hist["0"].iter().map(|p| p.a).collect::<Vec<_>>(), vec![Some(0.46), Some(0.47), None], "minute 40 has no candle within 180 s");
        assert!((rec.hist["1"][0].a.unwrap() - 0.56).abs() < 1e-12, "the NO ask is one minus the YES bid");
        assert!(rec.has_quotes());
        assert!(!merge_quotes(&mut rec, &quotes), "nothing left to add");
        let mut none = MarketRecord { recorded_live: true, ..Default::default() };
        none.hist.insert("0".into(), vec![HistPoint { t: w + 2401, p: 0.5, a: None }]);
        assert!(!merge_quotes(&mut none, &quotes));
        assert!(!merge_quotes(&mut none, &[]));
    }

    /// Too few two-sided minutes is a far strike or a dead hour: the fetched floor
    /// applies, and an unsettled history has no rows.
    #[test]
    fn a_thin_or_unsettled_history_builds_nothing() {
        let w = 1_792_000_800i64;
        let plan = Plan::from_config(&DynamicConfig::default(), 0.07);
        let thin = record_from_history(w, &history(w, Some(false), 20..30));
        assert!(build_market_rows(w, &thin, &bars(w), &[], (&[], &[]), &plan).is_empty(), "10 minutes is under the 20-point floor");
        let open = record_from_history(w, &history(w, None, 0..60));
        assert_eq!(open.up_won(), None);
        assert!(build_market_rows(w, &open, &bars(w), &[], (&[], &[]), &plan).is_empty());
    }

    /// The store's source follows the build: Gamma on Polymarket International, the
    /// venue's own history on Kalshi, the recorder alone on Polymarket US. The
    /// live viper's price source (`has_public_history`) is a separate question.
    #[test]
    fn the_store_source_follows_the_venue() {
        let expected = match crate::venues::venue_name() {
            "intl_clob" => StoreSource::Gamma,
            "kalshi" => StoreSource::VenueHistory,
            _ => StoreSource::Recorder,
        };
        assert_eq!(store_source(), expected);
        assert_eq!(has_public_history(), crate::venues::venue_name() == "intl_clob");
    }

    /// At a believed deviation of zero the gate says so once, instead of three
    /// NaN-shaped complaints about trades it could never have taken.
    #[test]
    fn a_zero_shrink_is_one_finding() {
        let stats = FoldStats { skill: 0.09, market_skill: 0.0, market_skill_lo: Some(-0.01), market_skill_hi: Some(0.012),
            rule: RuleStats { trades: 0, mean_ret: f64::NAN, win: f64::NAN, ..Default::default() }, ..Default::default() };
        let g = gate(400, &stats, 30, 0.53, Some(0.0), false);
        assert!(!g.passed);
        assert_eq!(g.reasons.len(), 2, "{:?}", g.reasons);
        assert!(g.reasons[0].contains("90% interval -0.0100 to +0.0120"), "{}", g.reasons[0]);
        assert!(g.reasons[1].starts_with("no deviation signal"));
        let g = gate(400, &stats, 30, 0.53, Some(0.4), false);
        assert_eq!(g.reasons.len(), 4, "a believed deviation keeps the rule's own reasons: {:?}", g.reasons);
        assert_eq!(gate(400, &stats, 30, 0.53, None, false).reasons.len(), 4);
        // A base-form candidate needs the interval clear of zero, not just the point.
        let point_only = FoldStats { skill: 0.05, market_skill: 0.002, market_skill_lo: Some(-0.004), market_skill_hi: Some(0.008), rule: RuleStats { trades: 60, mean_ret: 0.03, win: 0.60, ..Default::default() }, ..Default::default() };
        assert!(gate(400, &point_only, 30, 0.53, None, false).passed, "without the interval requirement the point is enough");
        let g = gate(400, &point_only, 30, 0.53, None, true);
        assert!(!g.passed && g.reasons.iter().any(|r| r.contains("90% lower bound")), "{:?}", g.reasons);
        assert!(gate(400, &FoldStats { market_skill_lo: Some(0.0005), ..point_only.clone() }, 30, 0.53, None, true).passed);
        assert!(!gate(400, &FoldStats { market_skill_lo: None, ..point_only }, 30, 0.53, None, true).passed, "an unmeasured interval does not pass");
    }

    /// The intervals are market bootstraps: a model that IS the mid has a skill
    /// interval around zero; a model closer to the truth than the mid on every
    /// market has an interval above zero; a deviation with no slope has a shrink
    /// interval at zero and one with a real slope an interval away from it.
    #[test]
    fn the_intervals_bracket_what_the_point_estimates_say() {
        let mut rows: Vec<TrainingRow> = Vec::new();
        let mut rng = SplitMix(3);
        for m in 0..60i64 {
            let up = rng.below(2) == 0;
            for k in 0..20i64 {
                let mut f = [0.0; N_FEATURES];
                f[MID_COLUMN] = 0.5 + (rng.below(21) as f64 - 10.0) / 100.0;
                rows.push(TrainingRow { w: m * 3600, k, side: 0, ask: f[MID_COLUMN] + 0.01, features: f, y: up, ret: 0.0, exit: ExitKind::Settle, exit_t: 0, elig: true });
            }
        }
        let refs: Vec<&TrainingRow> = rows.iter().collect();
        let as_mid: Vec<f64> = refs.iter().map(|r| r.features[MID_COLUMN]).collect();
        let (lo, hi) = market_skill_interval(&refs, &as_mid).unwrap();
        assert!(lo.abs() < 1e-9 && hi.abs() < 1e-9, "the mid against itself: {lo} {hi}");
        let better: Vec<f64> = refs.iter().map(|r| if r.y { (r.features[MID_COLUMN] + 0.08).min(0.99) } else { (r.features[MID_COLUMN] - 0.08).max(0.01) }).collect();
        let (lo, hi) = market_skill_interval(&refs, &better).unwrap();
        assert!(lo > 0.0 && hi > lo, "better than the mid on every market: {lo} {hi}");
        assert!(market_skill_interval(&refs[..20], &as_mid[..20]).is_none(), "one market is no interval");

        let w: Vec<i64> = refs.iter().map(|r| r.w).collect();
        let y: Vec<bool> = refs.iter().map(|r| r.y).collect();
        let noise: Vec<f64> = (0..refs.len()).map(|_| (rng.below(201) as f64 - 100.0) / 1000.0).collect();
        let (lo, hi) = residual_shrink_interval(&noise, &y, &as_mid, &w).unwrap();
        assert!(lo == 0.0 && hi < 0.6, "noise has no slope: {lo} {hi}");
        let signal: Vec<f64> = refs.iter().map(|r| if r.y { 0.2 } else { -0.2 }).collect();
        let (lo, hi) = residual_shrink_interval(&signal, &y, &as_mid, &w).unwrap();
        assert!(lo > 0.5 && hi <= 1.0, "a real slope is believed: {lo} {hi}");
        assert!(residual_shrink_interval(&signal, &y, &as_mid, &w[..5]).is_none(), "mismatched lengths");
    }
}
