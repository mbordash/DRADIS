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

/// DynamicConfig — runtime-tunable strategy parameters.
///
/// All values that operators commonly need to change between sessions
/// (position sizes, thresholds, enable flags, stop-loss %) live here.
/// On first startup the struct is seeded from the compile-time defaults in
/// config.rs and written to SQLite.  Subsequent startups load from SQLite.
///
/// ── Hot-Reload Flow ─────────────────────────────────────────────────────────
///   1. Control Tower UI sends  `PATCH /api/config  { "time_decay_stop_loss_pct": "0.03" }`
///   2. axum handler deserializes the patch, calls `config.apply_patch(&json)`
///   3. apply_patch merges, persists to SQLite, then sends the new Arc<DynamicConfig>
///      on the `watch::Sender<Arc<DynamicConfig>>` held by the API server
///   4. main.rs tick loop calls `config_rx.borrow().clone()` every 50ms — strategies
///      always read the freshest snapshot via `ctx.dynamic_config.*`
///
/// ── What stays in config.rs ─────────────────────────────────────────────────
///   Compile-time constants that are infrastructure, not tuning:
///   - API endpoints, exchange addresses
///   - Timing constants (cooldowns, retry intervals, watchdog)
///   - Order minimums (MIN_ORDER_SHARES, MIN_ORDER_USDC)
///   - Flash-exit timing, fee formulas
///
/// ── Config change audit log ──────────────────────────────────────────────────
///   Every call to `save()` or `apply_patch()` appends a row to `config_history`
///   in SQLite with:
///     - `session_id`  — which process start made the change
///     - `changed_by`  — "startup_default" | "operator" | "llm_advisor"
///     - `old_value`   — the previous JSON snapshot (NULL on first write)
///     - `new_value`   — the new JSON snapshot
///   This lets developers reconstruct the exact config active during any trade.

use serde::{Serialize, Deserialize};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use anyhow::Result;
use tracing::{info, warn};
use std::sync::{Arc, RwLock, Mutex, OnceLock};
use std::collections::HashMap;

use crate::config;
use crate::helpers::db;
use sqlx::{sqlite::SqlitePoolOptions, Row};

/// Registry of the LIVE, in-memory config handle for each running squadron,
/// keyed by squadron id.  Each squadron's patrol loop reads its config every
/// tick from an `Arc<RwLock<DynamicConfig>>` seeded at deploy.  A squadron-scoped
/// PATCH persists to the DB, but the running loop never re-reads the DB except on
/// market rotation — so without this registry a live edit (Min Spread, viper
/// enable/disable, etc.) would not take effect until the next hourly rotation.
///
/// `register_squadron_config_handle` records the same `Arc` the patrol loop holds,
/// and `apply_squadron_patch` writes the merged config straight into it so edits
/// apply on the next tick.
static SQUADRON_CONFIG_REGISTRY: OnceLock<Mutex<HashMap<String, Arc<RwLock<DynamicConfig>>>>> =
    OnceLock::new();

fn squadron_config_registry() -> &'static Mutex<HashMap<String, Arc<RwLock<DynamicConfig>>>> {
    SQUADRON_CONFIG_REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The GLOBAL config broadcast sender, registered once by `run_api_server`.
/// Lets routes outside the ApiState graph (e.g. the Setup profile picker)
/// hot-apply a global config change: read current via `.borrow()`, merge,
/// persist, then `.send()` so all strategy tick loops pick it up within 50 ms.
static GLOBAL_CONFIG_TX: OnceLock<Arc<tokio::sync::watch::Sender<Arc<DynamicConfig>>>> =
    OnceLock::new();

/// Register the global config broadcast sender (idempotent; first wins).
pub fn register_global_config_tx(tx: Arc<tokio::sync::watch::Sender<Arc<DynamicConfig>>>) {
    let _ = GLOBAL_CONFIG_TX.set(tx);
}

/// The registered global config sender.
///
/// Registered by `main` at the moment the channel is created, so this is
/// populated for the whole of startup — including venue code that decides
/// whether it is simulating before any server is listening.
pub fn global_config_tx() -> Option<&'static Arc<tokio::sync::watch::Sender<Arc<DynamicConfig>>>> {
    GLOBAL_CONFIG_TX.get()
}

/// Is the engine forbidden from touching the exchange right now?
///
/// Combines the BUILD-level `config::GHOST_MODE` with the operator's runtime
/// switch. For code inside the patrol tick, prefer the `ghosting` value hoisted
/// there — it reads the same tick's config snapshot. This exists for the paths
/// that run OUTSIDE a tick (background tasks, shutdown) and have no snapshot to
/// read from.
///
/// Fails safe: if the global handle is not up yet, only the compile-time switch
/// applies, which is the same answer the code gave before the runtime switch was
/// honored at all.
pub fn ghosting_now() -> bool {
    if crate::config::GHOST_MODE { return true; }
    global_config_tx().map(|tx| tx.borrow().ghost_mode).unwrap_or(false)
}

/// [E95] Does each crypto squadron fly an ultra-short (15-minute) market beside
/// its hourly and window markets? Instance-wide and read by the venue loops
/// outside any tick, so it comes off the global watch; off until it is up.
pub fn ultra_short_market_enabled() -> bool {
    global_config_tx().map(|tx| tx.borrow().ultra_short_market_enabled).unwrap_or(false)
}

/// Operator's daily drawdown limit in dollars, when one is set (> 0).
///
/// Instance-wide like the switches above: on Kalshi and Polymarket US the day's
/// P&L the guard measures is account-wide, so a per-squadron limit would let one
/// squadron's row decide for every other. `None` (unset, or the channel not up
/// yet) keeps the profile's compiled limit.
pub fn max_daily_drawdown_override() -> Option<Decimal> {
    global_config_tx()
        .map(|tx| tx.borrow().max_daily_drawdown_usdc)
        .filter(|v| *v > Decimal::ZERO)
}

/// How long an engine-retired squadron stays listed before the CAG reaps it.
/// Read outside any tick (the registry reaps when listed), so it comes off the
/// global watch; the compile-time default applies until the channel is up.
pub fn squadron_retire_linger_secs() -> u64 {
    global_config_tx()
        .map(|tx| tx.borrow().squadron_retire_linger_secs)
        .unwrap_or(crate::config::SQUADRON_RETIRE_LINGER_SECS)
}

/// Should the intl order-book feed fold `price_change` updates into its local
/// book between full snapshots (B36)? Read by the per-token WebSocket tasks on
/// every `price_change`, so flipping the Control Tower knob takes effect on
/// the next message without a resubscribe. Before the global handle is up, the
/// build's own default applies.
pub fn book_price_changes_enabled() -> bool {
    global_config_tx()
        .map(|tx| tx.borrow().book_apply_price_changes)
        .unwrap_or(crate::config::BOOK_APPLY_PRICE_CHANGES)
}

/// [E130] Is the book tape recording? Read from the global row by the feed
/// handlers, which belong to no squadron; off when no config is loaded yet.
pub fn book_tape_enabled() -> bool {
    global_config_tx()
        .map(|tx| tx.borrow().book_tape_enabled)
        .unwrap_or_else(default_book_tape_enabled)
}

/// [E130] Days of book tape kept on disk; 0 keeps every day.
pub fn book_tape_retention_days() -> u32 {
    global_config_tx()
        .map(|tx| tx.borrow().book_tape_retention_days)
        .unwrap_or_else(default_book_tape_retention_days)
}

/// Register (or replace) the live config handle a running squadron's patrol loop
/// reads each tick.  Called once per squadron deploy / market rotation.
pub fn register_squadron_config_handle(squadron_id: &str, handle: Arc<RwLock<DynamicConfig>>) {
    if let Ok(mut reg) = squadron_config_registry().lock() {
        reg.insert(squadron_id.to_string(), handle);
    }
}

/// The live config of one deployed squadron, as its patrol loop reads it this tick.
///
/// For work that runs beside a squadron rather than inside it and must honor the
/// squadron's own knobs: the GBoost training pipeline builds its labels for the plan
/// the BTC squadron trades, so it reads that squadron's row, not the global one.
pub fn squadron_config_snapshot(squadron_id: &str) -> Option<DynamicConfig> {
    let reg = squadron_config_registry().lock().ok()?;
    let handle = reg.get(squadron_id)?;
    let cfg = handle.read().ok()?;
    Some((*cfg).clone())
}

/// Squadron IDs that currently hold a live config handle — i.e. the squadrons the
/// CAG actually has deployed right now.  This is the correct scope for any
/// fleet-wide config apply (see the Setup risk-profile picker).
///
/// Deliberately NOT derived from the `squadron_configs` table: that table also
/// retains a row per historical market rotation (916 dead `<asset>-hourly-<ts>`
/// rows as of 2026-08), and writing to those would revive long-dead config and
/// make the config-history diff unreadable.  The registry only ever contains
/// squadrons a patrol loop is reading from, so it is both the smallest and the
/// only meaningful target set.
pub fn registered_squadron_ids() -> Vec<String> {
    match squadron_config_registry().lock() {
        Ok(reg) => {
            let mut ids: Vec<String> = reg.keys().cloned().collect();
            ids.sort();
            ids
        }
        Err(_) => {
            warn!("⚠️  Squadron config registry poisoned — cannot enumerate deployed squadrons");
            Vec::new()
        }
    }
}

// ── serde default helpers ────────────────────────────────────────────────────
// Required when adding new fields to DynamicConfig: old DB rows that were
// serialized before the field existed will have it missing.  Without a default,
// serde returns a deserialization error and load_or_default resets to factory
// defaults — clobbering any operator customisation made in the previous session.
fn default_arb_max_leg_price()             -> Decimal { config::ARBITRAGE_MAX_LEG_PRICE             }
fn default_arb_max_leg_obi()               -> Decimal { config::ARBITRAGE_MAX_LEG_OBI               }
fn default_deriv_gate_enabled()            -> bool    { config::DERIV_GATE_ENABLED                  }
fn default_deriv_cvd_confirm_margin()      -> Decimal { config::DERIV_CVD_CONFIRM_MARGIN            }
fn default_deriv_oi_unwind_block()         -> Decimal { config::DERIV_OI_UNWIND_BLOCK               }fn default_arb_max_obi_asymmetry()         -> Decimal { config::ARBITRAGE_MAX_OBI_ASYMMETRY         }
fn default_arb_min_leg_conviction()        -> Decimal { config::ARBITRAGE_MIN_LEG_CONVICTION        }
fn default_arb_fak_rehedge_buffer()        -> Decimal { config::ARB_FAK_REHEDGE_BUFFER              }
fn default_arb_settle_grace_secs()         -> u64     { config::ARB_SETTLE_GRACE_SECS               }
fn default_arb_max_rescue_cost()           -> Decimal { config::ARB_MAX_RESCUE_COST                 }
fn default_trendcapture_enable()           -> bool    { config::ENABLE_TRENDCAPTURE_TRADING          }
fn default_trendcapture_min_trade_size()   -> Decimal { config::TRENDCAPTURE_MIN_TRADE_SIZE_USDC     }
fn default_trendcapture_max_trade_size()   -> Decimal { config::TRENDCAPTURE_MAX_TRADE_SIZE_USDC     }
fn default_trendcapture_max_exposure()     -> Decimal { config::TRENDCAPTURE_MAX_EXPOSURE_USDC       }
fn default_trendcapture_stop_loss()        -> Decimal { config::TRENDCAPTURE_STOP_LOSS_PERCENT       }
fn default_trendcapture_target_profit()    -> Decimal { config::TRENDCAPTURE_TARGET_PROFIT_PERCENT   }
fn default_trendcapture_max_entry_price()  -> Decimal { config::TRENDCAPTURE_MAX_ENTRY_PRICE         }

fn default_convergence_enable()            -> bool    { config::ENABLE_CONVERGENCE_TRADING            }
fn default_fairvalue_enable()              -> bool    { config::ENABLE_FAIRVALUE_TRADING              }
fn default_fairvalue_trade_size()          -> Decimal { config::FAIRVALUE_TRADE_SIZE_USDC             }
fn default_fairvalue_max_exposure()        -> Decimal { config::FAIRVALUE_MAX_EXPOSURE_USDC           }
fn default_fairvalue_base_edge()           -> Decimal { config::FAIRVALUE_BASE_EDGE                   }
fn default_fairvalue_prefer_hourly()       -> bool    { config::FAIRVALUE_PREFER_HOURLY               }
fn default_fairvalue_min_edge()            -> Decimal { config::FAIRVALUE_MIN_EDGE                    }
fn default_fairvalue_min_entry_price()     -> Decimal { config::FAIRVALUE_MIN_ENTRY_PRICE             }
fn default_fairvalue_max_entry_price()     -> Decimal { config::FAIRVALUE_MAX_ENTRY_PRICE             }
fn default_fairvalue_target_profit()       -> Decimal { config::FAIRVALUE_TARGET_PROFIT_PERCENT       }
fn default_fairvalue_stop_loss()           -> Decimal { config::FAIRVALUE_STOP_LOSS_PERCENT           }
fn default_fairvalue_reversal_decay()      -> Decimal { config::FAIRVALUE_MODEL_REVERSAL_DECAY_PCT    }
fn default_fairvalue_sigma_floor_horizon() -> i64     { config::FAIRVALUE_SIGMA_FLOOR_HORIZON_SECS    }
fn default_fairvalue_min_sigma()           -> Decimal { decimal_from_f64(config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC) }
fn default_fairvalue_event_sigma_multiplier() -> Decimal { config::FAIRVALUE_EVENT_SIGMA_MULTIPLIER }
fn default_fairvalue_event_times_et()        -> String  { config::FAIRVALUE_EVENT_TIMES_ET.to_string() }
fn default_fairvalue_sigma_profile_enabled() -> bool    { config::FAIRVALUE_SIGMA_PROFILE_ENABLED }
fn default_fairvalue_sigma_profile_min_cell_n() -> i64  { config::FAIRVALUE_SIGMA_PROFILE_MIN_CELL_N }
fn default_fairvalue_sigma_profile_lookback_days() -> i64 { config::FAIRVALUE_SIGMA_PROFILE_LOOKBACK_DAYS }
fn default_fairvalue_post_exit_cooldown()  -> i64     { config::FAIRVALUE_POST_EXIT_COOLDOWN_SECS     }
fn default_fairvalue_entry_window_secs()   -> i64     { config::FAIRVALUE_ENTRY_WINDOW_SECS           }
fn default_fairvalue_max_stop_losses()     -> u32     { config::FAIRVALUE_MAX_STOP_LOSSES_PER_MARKET  }
fn default_fairvalue_edge_noise_multiple() -> Decimal { config::FAIRVALUE_EDGE_NOISE_MULTIPLE         }
fn default_fairvalue_stop_model_confirm() -> Decimal { config::FAIRVALUE_STOP_MODEL_CONFIRM_FRAC      }
fn default_intl_taker_fee_rate()           -> Decimal { config::INTL_TAKER_FEE_RATE                   }
// [E91] Capital auto-scaler: defaults live in `helpers::autoscale`, not the
// profiles, so a local `src/config.rs` needs no new constants.
fn default_autoscale_enabled()             -> bool    { crate::helpers::autoscale::DEFAULT_ENABLED }
fn default_autoscale_min_trades()          -> i64     { crate::helpers::autoscale::DEFAULT_MIN_TRADES }
fn default_autoscale_lookback_trades()     -> i64     { crate::helpers::autoscale::DEFAULT_LOOKBACK_TRADES }
fn default_autoscale_full_scale_return()   -> Decimal { crate::helpers::autoscale::DEFAULT_FULL_SCALE_RETURN }
fn default_autoscale_max_multiplier()      -> Decimal { crate::helpers::autoscale::DEFAULT_MAX_MULTIPLIER }
fn default_autoscale_min_multiplier()      -> Decimal { crate::helpers::autoscale::DEFAULT_MIN_MULTIPLIER }
fn default_autoscale_max_order_usdc()      -> Decimal { crate::helpers::autoscale::DEFAULT_MAX_ORDER_USDC }
fn default_us_taker_fee_rate()             -> Decimal { config::US_TAKER_FEE_RATE                     }
fn default_convergence_position_size()     -> Decimal { config::CONVERGENCE_POSITION_SIZE_USDC        }
fn default_convergence_max_exposure()      -> Decimal { config::CONVERGENCE_MAX_EXPOSURE_USDC         }
fn default_convergence_stop_loss()         -> Decimal { config::CONVERGENCE_STOP_LOSS_PERCENT         }
fn default_convergence_target_profit()     -> Decimal { config::CONVERGENCE_TARGET_PROFIT_PERCENT     }
fn default_convergence_max_entry_price()   -> Decimal { config::CONVERGENCE_MAX_ENTRY_PRICE           }

// ── Newly-exposed advanced knobs (previously compile-time only) ───────────────
fn default_basis_max_entry_price()          -> Decimal { config::BASIS_MAX_ENTRY_PRICE                 }
fn default_basis_min_trade_size_usdc()      -> Decimal { config::BASIS_MIN_TRADE_SIZE_USDC             }
fn default_basis_max_trade_size_usdc()      -> Decimal { config::BASIS_MAX_TRADE_SIZE_USDC             }
fn default_basis_entry_skew_threshold()     -> Decimal { config::BASIS_ENTRY_SKEW_THRESHOLD            }
fn default_basis_skew_collapse_threshold()  -> Decimal { config::BASIS_SKEW_COLLAPSE_THRESHOLD         }
fn default_basis_catastrophic_sl_pct()      -> Decimal { config::BASIS_CATASTROPHIC_SL_PCT             }
fn default_basis_min_secs_to_expiry()       -> i64     { config::BASIS_MIN_SECS_TO_EXPIRY              }
fn default_basis_max_spread_pct()           -> Decimal { config::BASIS_MAX_SPREAD_PCT                  }
fn default_basis_loss_lockout_count()       -> i64     { config::BASIS_LOSS_LOCKOUT_COUNT              }
fn default_basis_loss_lockout_secs()        -> i64     { config::BASIS_LOSS_LOCKOUT_SECS               }
fn default_basis_extreme_skew_bypass()      -> bool    { config::BASIS_EXTREME_SKEW_BYPASS             }

fn default_convergence_min_entry_price()    -> Decimal { config::CONVERGENCE_MIN_ENTRY_PRICE           }
fn default_convergence_pulse_threshold()    -> Decimal { config::CONVERGENCE_PULSE_THRESHOLD           }
fn default_convergence_coherence_min()      -> Decimal { config::CONVERGENCE_COHERENCE_MIN             }
fn default_convergence_cvd_confirm_margin() -> Decimal { config::CONVERGENCE_CVD_CONFIRM_MARGIN        }
fn default_convergence_max_token_spread_pct() -> Decimal { config::CONVERGENCE_MAX_TOKEN_SPREAD_PCT    }
fn default_convergence_obi_adverse_block()  -> Decimal { config::CONVERGENCE_OBI_ADVERSE_BLOCK         }
fn default_convergence_drift_coherence_deadband_pct() -> Decimal { config::CONVERGENCE_DRIFT_COHERENCE_DEADBAND_PCT }
fn default_convergence_velocity_opposition_pct()      -> Decimal { config::CONVERGENCE_VELOCITY_OPPOSITION_PCT      }
fn default_convergence_skip_band_low()      -> Decimal { config::CONVERGENCE_SKIP_BAND_LOW             }
fn default_convergence_skip_band_high()     -> Decimal { config::CONVERGENCE_SKIP_BAND_HIGH            }
fn default_convergence_max_fee_to_target_ratio() -> Decimal { config::CONVERGENCE_MAX_FEE_TO_TARGET_RATIO }
fn default_convergence_tp_fee_margin_mult() -> Decimal { config::CONVERGENCE_TP_FEE_MARGIN_MULT         }
fn default_convergence_resting_tp_enabled() -> bool    { config::CONVERGENCE_RESTING_TP_ENABLED         }
fn default_convergence_shadow_enabled()      -> bool    { config::CONVERGENCE_SHADOW_ENABLED             }
fn default_fairvalue_obi_adverse_block()    -> Decimal { config::FAIRVALUE_OBI_ADVERSE_BLOCK           }
fn default_fairvalue_obi_clear_secs()       -> u64     { config::FAIRVALUE_OBI_CLEAR_SECS              }
fn default_sports_odds_regions()            -> String  { config::SPORTS_ODDS_REGIONS.to_string()       }
fn default_sports_ledger_enabled()          -> bool    { config::SPORTS_LEDGER_ENABLED                 }
fn default_enable_sports_fairvalue()        -> bool    { config::ENABLE_SPORTS_FAIRVALUE               }
fn default_sports_fairvalue_min_edge()      -> Decimal { config::SPORTS_FAIRVALUE_MIN_EDGE             }
fn default_sports_line_max_age_secs()       -> i64     { config::SPORTS_LINE_MAX_AGE_SECS              }
fn default_sports_line_min_books()          -> i64     { config::SPORTS_LINE_MIN_BOOKS                 }
fn default_sports_maker_max_dispersion()    -> Decimal { config::SPORTS_MAKER_MAX_DISPERSION           }
fn default_sports_fairvalue_min_consensus() -> Decimal { config::SPORTS_FAIRVALUE_MIN_CONSENSUS        }
fn default_bookline_enabled() -> bool { config::BOOKLINE_ENABLED }
fn default_bookline_base_edge() -> Decimal { config::BOOKLINE_BASE_EDGE }
fn default_bookline_min_edge() -> Decimal { config::BOOKLINE_MIN_EDGE }
fn default_bookline_edge_taper_secs() -> i64 { config::BOOKLINE_EDGE_TAPER_SECS }
fn default_bookline_drift_mult() -> Decimal { config::BOOKLINE_DRIFT_MULT }
fn default_bookline_min_consensus() -> Decimal { config::BOOKLINE_MIN_CONSENSUS }
fn default_bookline_min_books() -> i64 { config::BOOKLINE_MIN_BOOKS }
fn default_bookline_max_dispersion() -> Decimal { config::BOOKLINE_MAX_DISPERSION }
fn default_bookline_max_feed_age_secs() -> i64 { config::BOOKLINE_MAX_FEED_AGE_SECS }
fn default_bookline_pull_feed_age_secs() -> i64 { config::BOOKLINE_PULL_FEED_AGE_SECS }
fn default_bookline_pull_on_adverse_drift() -> Decimal { config::BOOKLINE_PULL_ON_ADVERSE_DRIFT }
fn default_bookline_pull_before_start_secs() -> i64 { config::BOOKLINE_PULL_BEFORE_START_SECS }
fn default_bookline_trade_size_usdc() -> Decimal { config::BOOKLINE_TRADE_SIZE_USDC }
fn default_anchor_enabled()            -> bool    { config::ENABLE_ANCHOR_TRADING }
fn default_anchor_contracts()          -> Decimal { config::ANCHOR_CONTRACTS }
fn default_anchor_max_exposure_usdc()  -> Decimal { config::ANCHOR_MAX_EXPOSURE_USDC }
fn default_anchor_min_edge()           -> Decimal { config::ANCHOR_MIN_EDGE }
fn default_anchor_max_z()              -> Decimal { config::ANCHOR_MAX_Z }
fn default_anchor_min_z()              -> Decimal { config::ANCHOR_MIN_Z }
fn default_anchor_max_basis_sigmas()   -> Decimal { config::ANCHOR_MAX_BASIS_SIGMAS }
fn default_anchor_min_entry_price()    -> Decimal { config::ANCHOR_MIN_ENTRY_PRICE }
fn default_anchor_max_entry_price()    -> Decimal { config::ANCHOR_MAX_ENTRY_PRICE }
fn default_anchor_min_secs_to_close()  -> i64     { config::ANCHOR_MIN_SECS_TO_CLOSE }
fn default_anchor_max_secs_to_close()  -> i64     { config::ANCHOR_MAX_SECS_TO_CLOSE }
fn default_anchor_min_age_secs()       -> i64     { config::ANCHOR_MIN_AGE_SECS }
fn default_anchor_max_age_secs()       -> i64     { config::ANCHOR_MAX_AGE_SECS }
fn default_anchor_min_samples()        -> i64     { config::ANCHOR_MIN_SAMPLES }
fn default_anchor_min_span_secs()      -> i64     { config::ANCHOR_MIN_SPAN_SECS }
fn default_anchor_obi_adverse_block()  -> Decimal { config::ANCHOR_OBI_ADVERSE_BLOCK }
fn default_anchor_max_vol_annualized() -> Decimal { config::ANCHOR_MAX_VOL_ANNUALIZED }
fn default_anchor_max_adverse_drift_pct() -> Decimal { config::ANCHOR_MAX_ADVERSE_DRIFT_PCT }
fn default_anchor_entry_dwell_secs() -> i64 { config::ANCHOR_ENTRY_DWELL_SECS }
// [E151] The values the favorite rule was tested at; the same in every profile.
fn default_anchor_favorite_min_price() -> Decimal { rust_decimal_macros::dec!(0.80) }
fn default_anchor_favorite_max_price() -> Decimal { rust_decimal_macros::dec!(0.95) }
fn default_anchor_favorite_minutes_left() -> i64 { 15 }
fn default_anchor_exit_enabled()       -> bool    { config::ANCHOR_EXIT_ENABLED }
fn default_anchor_take_profit_pct()    -> Decimal { config::ANCHOR_TAKE_PROFIT_PCT }
fn default_anchor_exit_fair_edge()     -> Decimal { config::ANCHOR_EXIT_FAIR_EDGE }
// [E132] Closing Sniper. No `default_sniper_enabled`: a stored row without the
// field (an install from before this viper) reads it off; only a fresh install's
// `Default` turns it on (`config::ENABLE_SNIPER_TRADING`).
fn default_sniper_contracts()          -> Decimal { config::SNIPER_CONTRACTS }
fn default_sniper_max_exposure_usdc()  -> Decimal { config::SNIPER_MAX_EXPOSURE_USDC }
fn default_sniper_min_ask()            -> Decimal { config::SNIPER_MIN_ASK }
fn default_sniper_max_ask()            -> Decimal { config::SNIPER_MAX_ASK }
fn default_sniper_hold_floor()         -> Decimal { config::SNIPER_HOLD_FLOOR }
fn default_sniper_hold_secs()          -> i64     { crate::venues::SNIPER_HOLD_SECS }
fn default_sniper_window_secs()        -> i64     { crate::venues::SNIPER_WINDOW_SECS }
/// Long enough to pass over a blip in the price, short beside the entry window.
fn default_sniper_z_hold_secs()        -> i64     { 10 }
fn default_bookline_max_exposure_usdc() -> Decimal { config::BOOKLINE_MAX_EXPOSURE_USDC }
fn default_helm_enabled() -> bool { config::HELM_ENABLED }
fn default_external_max_order_usdc() -> Decimal { Decimal::TEN }
fn default_external_max_open_usdc() -> Decimal { Decimal::from(50) }
fn default_external_max_orders_per_min() -> u32 { 30 }
fn default_helm_live_enabled() -> bool { config::HELM_LIVE_ENABLED }
fn default_helm_max_exposure_usdc() -> Decimal { config::HELM_MAX_EXPOSURE_USDC }
fn default_helm_fee_verdict_enforce()   -> bool    { config::HELM_FEE_VERDICT_ENFORCE }
fn default_helm_fee_max_ratio()         -> Decimal { config::HELM_FEE_MAX_RATIO }
fn default_helm_fee_max_notional_pct()  -> Decimal { config::HELM_FEE_MAX_NOTIONAL_PCT }
fn default_helm_max_open_intents() -> usize { config::HELM_MAX_OPEN_INTENTS }
fn default_helm_entry_window_secs() -> i64 { config::HELM_ENTRY_WINDOW_SECS }
fn default_helm_min_secs_to_close() -> i64 { config::HELM_MIN_SECS_TO_CLOSE }
fn default_helm_critique_timeout_secs() -> u64 { config::HELM_CRITIQUE_TIMEOUT_SECS }
fn default_helm_calibration_min_resolved() -> usize { config::HELM_CALIBRATION_MIN_RESOLVED }
fn default_bookline_max_open_markets() -> usize { config::BOOKLINE_MAX_OPEN_MARKETS }
fn default_bookline_resting_tp_edge() -> Decimal { config::BOOKLINE_RESTING_TP_EDGE }
fn default_bookline_board_lane_enabled() -> bool { config::BOOKLINE_BOARD_LANE_ENABLED }
fn default_bookline_board_max_open_markets() -> usize { config::BOOKLINE_BOARD_MAX_OPEN_MARKETS }
fn default_bookline_board_base_edge() -> Decimal { config::BOOKLINE_BASE_EDGE }
fn default_bookline_board_min_edge() -> Decimal { config::BOOKLINE_MIN_EDGE }
fn default_bookline_board_edge_taper_secs() -> i64 { config::BOOKLINE_EDGE_TAPER_SECS }
fn default_bookline_board_drift_mult() -> Decimal { config::BOOKLINE_DRIFT_MULT }
fn default_bookline_board_min_consensus() -> Decimal { config::BOOKLINE_MIN_CONSENSUS }
fn default_bookline_board_min_books() -> i64 { config::BOOKLINE_MIN_BOOKS }
fn default_bookline_board_max_dispersion() -> Decimal { config::BOOKLINE_MAX_DISPERSION }
fn default_bookline_board_max_feed_age_secs() -> i64 { config::BOOKLINE_MAX_FEED_AGE_SECS }
fn default_bookline_board_pull_feed_age_secs() -> i64 { config::BOOKLINE_PULL_FEED_AGE_SECS }
fn default_bookline_board_pull_on_adverse_drift() -> Decimal { config::BOOKLINE_PULL_ON_ADVERSE_DRIFT }
fn default_bookline_board_pull_before_start_secs() -> i64 { config::BOOKLINE_PULL_BEFORE_START_SECS }
fn default_sports_fairvalue_max_dispersion()-> Decimal { config::SPORTS_FAIRVALUE_MAX_DISPERSION       }
fn default_sports_fairvalue_settle_hold()   -> bool    { config::SPORTS_FAIRVALUE_SETTLE_HOLD          }
fn default_sports_fairvalue_catastrophic() -> bool    { config::SPORTS_FAIRVALUE_CATASTROPHIC_ARMED   }
fn default_sports_ledger_leagues()          -> String  { config::SPORTS_LEDGER_LEAGUES.to_string()     }
fn default_sports_ledger_offsets()          -> String  { config::SPORTS_LEDGER_SNAPSHOT_OFFSETS_MINS.to_string() }
fn default_sports_ledger_credit_reserve()   -> i64     { config::SPORTS_LEDGER_CREDIT_RESERVE          }
fn default_sports_ledger_quota_reset_day()  -> u32     { config::SPORTS_LEDGER_QUOTA_RESET_DAY         }

fn default_deploy_max_days_to_close()       -> u32     { config::DEPLOY_MAX_DAYS_TO_CLOSE             }
fn default_llm_max_output_tokens()          -> u32     { config::LLM_MAX_OUTPUT_TOKENS                }
fn default_auto_deploy_politics()           -> bool    { config::AUTO_DEPLOY_POLITICS                 }
fn default_squadron_retire_linger_secs()    -> u64     { config::SQUADRON_RETIRE_LINGER_SECS          }
fn default_auto_deploy_sports()             -> bool    { config::AUTO_DEPLOY_SPORTS                   }
fn default_kalshi_sports_game_series()      -> String  { config::KALSHI_SPORTS_GAME_SERIES.to_string() }
fn default_event_market_retire_grace_secs() -> i64     { config::EVENT_MARKET_RETIRE_GRACE_SECS       }
fn default_sports_game_over_after_secs() -> i64 { config::SPORTS_GAME_OVER_AFTER_SECS }
fn default_sports_game_over_decided_bid() -> Decimal { config::SPORTS_GAME_OVER_DECIDED_BID }
fn default_deploy_min_liquidity_usd()  -> Decimal { config::DEPLOY_MIN_LIQUIDITY_USD        }
fn default_collateral_sweep_enabled()       -> bool    { config::COLLATERAL_SWEEP_ENABLED             }
fn default_collateral_sweep_min_usdc()      -> Decimal { config::COLLATERAL_SWEEP_MIN_USDC            }
fn default_position_quote_ttl_secs()        -> u64     { config::POSITION_QUOTE_TTL_SECS              }
fn default_obi_use_whole_book()             -> bool    { config::OBI_USE_WHOLE_BOOK                   }
fn default_book_apply_price_changes()      -> bool    { config::BOOK_APPLY_PRICE_CHANGES             }
fn default_book_tape_enabled()             -> bool    { false                                        }
fn default_book_tape_retention_days()      -> u32     { 14                                           }
fn default_maker_min_spread()               -> Decimal { config::MAKER_MIN_SPREAD                      }
fn default_maker_bid_buffer()               -> Decimal { config::MAKER_BID_BUFFER                      }
fn default_maker_cross_buffer()             -> Decimal { config::MAKER_CROSS_BUFFER                    }
fn default_maker_improve_bid_only()          -> bool    { config::MAKER_IMPROVE_BID_ONLY }
fn default_maker_quote_size_usdc()          -> Decimal { config::MAKER_QUOTE_SIZE_USDC                 }
fn default_maker_max_combined_bid()         -> Decimal { config::MAKER_MAX_COMBINED_BID                }
fn default_maker_max_complementary_price()  -> Decimal { config::MAKER_MAX_COMPLEMENTARY_PRICE         }
fn default_maker_max_book_imbalance_ratio() -> Decimal { config::MAKER_MAX_BOOK_IMBALANCE_RATIO        }
fn default_maker_min_secs_to_expiry()       -> i64     { config::MAKER_MIN_SECS_TO_EXPIRY              }
fn default_maker_min_market_age_secs()      -> i64     { config::MAKER_MIN_MARKET_AGE_SECS             }
fn default_maker_maturation_max_fraction()  -> Decimal { config::MAKER_MATURATION_MAX_FRACTION         }
fn default_maker_toxic_flow_exit_obi()      -> Decimal { config::MAKER_TOXIC_FLOW_EXIT_OBI             }
fn default_maker_toxic_reentry_cooldown_secs() -> i64  { config::MAKER_TOXIC_REENTRY_COOLDOWN_SECS     }
fn default_maker_toxic_min_hold_secs()      -> i64     { config::MAKER_TOXIC_MIN_HOLD_SECS            }
fn default_maker_toxic_min_adverse_pct()    -> Decimal { config::MAKER_TOXIC_MIN_ADVERSE_PCT          }
fn default_maker_min_bid_depth_mult()       -> Decimal { config::MAKER_MIN_BID_DEPTH_MULT             }
fn default_maker_thin_book_stop_grace_secs() -> i64    { config::MAKER_THIN_BOOK_STOP_GRACE_SECS      }
fn default_maker_toxic_obi_confirm_ticks()  -> u32     { config::MAKER_TOXIC_OBI_CONFIRM_TICKS        }
fn default_maker_oracle_drift_pull_frac()   -> Decimal { config::MAKER_ORACLE_DRIFT_PULL_FRAC         }
fn default_maker_oracle_drift_exit_frac()   -> Decimal { config::MAKER_ORACLE_DRIFT_EXIT_FRAC         }
fn default_maker_resting_exit_enabled()     -> bool    { config::MAKER_RESTING_EXIT_ENABLED           }
fn default_exit_reconcile_max_deviation()   -> Decimal { config::EXIT_RECONCILE_MAX_DEVIATION        }
fn default_exit_retry_cooldown_secs()       -> u64     { config::EXIT_RETRY_COOLDOWN_SECS              }
fn default_entry_cutoff_secs()              -> u64     { config::ENTRY_CUTOFF_SECS                     }
fn default_ghost_mode()                     -> bool    { config::GHOST_MODE_DEFAULT                 }
fn default_maker_resting_exit_min_edge_pct() -> Decimal { config::MAKER_RESTING_EXIT_MIN_EDGE_PCT     }
fn default_maker_resting_exit_ask_improvement_ticks() -> i64 { config::MAKER_RESTING_EXIT_ASK_IMPROVEMENT_TICKS }
fn default_maker_resting_exit_reprice_threshold() -> Decimal { config::MAKER_RESTING_EXIT_REPRICE_THRESHOLD }

fn default_momentum_max_entry_price()       -> Decimal { config::MAX_MOMENTUM_ENTRY_PRICE              }
fn default_momentum_min_entry_price()       -> Decimal { config::MOMENTUM_MIN_ENTRY_PRICE              }
fn default_momentum_crossing_max_entry_price() -> Decimal { config::MAX_MOMENTUM_CROSSING_ENTRY_PRICE }
fn default_momentum_threshold_pct()         -> Decimal { config::MOMENTUM_THRESHOLD_PCT                }
fn default_momentum_max_entry_ask_sum()     -> Decimal { config::MOMENTUM_MAX_ENTRY_ASK_SUM            }
fn default_momentum_obi_adverse_block()     -> Decimal { config::MOMENTUM_OBI_ADVERSE_BLOCK            }
fn default_momentum_obi_exhaustion_block()  -> Decimal { config::MOMENTUM_OBI_EXHAUSTION_BLOCK         }
fn default_momentum_take_profit_ceiling()   -> Decimal { config::MOMENTUM_TAKE_PROFIT_CEILING          }
fn default_momentum_catastrophic_sl_pct()   -> Decimal { config::MOMENTUM_CATASTROPHIC_SL_PCT          }
fn default_momentum_min_secs_to_expiry_for_entry() -> i64 { config::MOMENTUM_MIN_SECS_TO_EXPIRY_FOR_ENTRY }
fn default_momentum_window_open_warmup_secs()     -> i64 { config::MOMENTUM_WINDOW_OPEN_WARMUP_SECS      }
fn default_momentum_event_times_et()              -> String { config::MOMENTUM_EVENT_TIMES_ET.to_string() }
fn default_momentum_event_blackout_before_secs()  -> i64 { config::MOMENTUM_EVENT_BLACKOUT_BEFORE_SECS }
fn default_momentum_event_blackout_after_secs()   -> i64 { config::MOMENTUM_EVENT_BLACKOUT_AFTER_SECS  }
fn default_momentum_obi_exhaust_max_adverse_pct() -> Decimal { config::MOMENTUM_OBI_EXHAUST_MAX_ADVERSE_PCT }
fn default_momentum_obi_exhaust_min_hold_secs()   -> i64     { config::MOMENTUM_OBI_EXHAUST_MIN_HOLD_SECS   }
fn default_momentum_obi_exhaust_persist_secs()    -> i64     { config::MOMENTUM_OBI_EXHAUST_PERSIST_SECS    }
fn default_momentum_tp_fee_margin_mult()          -> Decimal { config::MOMENTUM_TP_FEE_MARGIN_MULT          }
fn default_momentum_max_fee_to_target_ratio()     -> Decimal { config::MOMENTUM_MAX_FEE_TO_TARGET_RATIO     }
fn default_momentum_max_break_even_win_rate()     -> Decimal { config::MOMENTUM_MAX_BREAK_EVEN_WIN_RATE      }
fn default_momentum_break_even_gate_enforce()     -> bool    { config::MOMENTUM_BREAK_EVEN_GATE_ENFORCE      }
fn default_momentum_reversal_ratio()              -> Decimal { config::MOMENTUM_REVERSAL_RATIO              }
fn default_momentum_reversal_min_hold_secs()      -> i64     { config::MOMENTUM_MIN_HOLD_SECS_BEFORE_REVERSAL }
fn default_momentum_reversal_persist_secs()       -> i64     { config::MOMENTUM_REVERSAL_PERSIST_SECS       }
fn default_momentum_resting_tp_enabled()          -> bool    { config::MOMENTUM_RESTING_TP_ENABLED          }
fn default_momentum_catastrophic_persist_secs()   -> i64     { config::MOMENTUM_CATASTROPHIC_PERSIST_SECS   }
fn default_momentum_catastrophic_grace_secs()     -> i64     { config::MOMENTUM_CATASTROPHIC_GRACE_SECS     }
fn default_momentum_scaled_sizing_enabled()       -> bool    { config::ENABLE_KELLY_SIZING                  }
fn default_gboost_planb_exit_posture()            -> i64     { config::GBOOST_PLANB_EXIT_POSTURE            }
fn default_gboost_planb_held_exposure_usdc()      -> Decimal { config::GBOOST_PLANB_HELD_EXPOSURE_USDC      }
fn default_momentum_decay_exit_fraction()         -> Decimal { config::MOMENTUM_DECAY_EXIT_FRACTION         }
fn default_momentum_decay_fee_margin_mult()       -> Decimal { config::MOMENTUM_DECAY_FEE_MARGIN_MULT       }
fn default_maker_tp_fee_margin_mult()             -> Decimal { config::MAKER_TP_FEE_MARGIN_MULT             }
fn default_fairvalue_stop_veto_max_model_decay_pct() -> Decimal { config::FAIRVALUE_STOP_VETO_MAX_MODEL_DECAY_PCT }
fn default_fairvalue_settle_snipe_hold()  -> bool    { config::FAIRVALUE_SETTLE_SNIPE_HOLD             }
fn default_fairvalue_resting_tp_enabled() -> bool    { config::FAIRVALUE_RESTING_TP_ENABLED            }
fn default_fairvalue_settle_hold_secs()     -> i64     { config::FAIRVALUE_SETTLE_HOLD_SECS            }
fn default_fairvalue_settle_hold_min_prob() -> Decimal { decimal_from_f64(config::FAIRVALUE_SETTLE_HOLD_MIN_PROB) }
fn default_fairvalue_bail_secs()            -> i64     { config::FAIRVALUE_BAIL_SECS                   }
fn default_fairvalue_bail_prob()            -> Decimal { decimal_from_f64(config::FAIRVALUE_BAIL_PROB) }
fn default_fairvalue_min_exit_bid()         -> Decimal { config::FAIRVALUE_MIN_EXIT_BID                }
fn default_fairvalue_stop_counterfactual_record() -> bool { config::FAIRVALUE_STOP_COUNTERFACTUAL_RECORD }

fn default_time_decay_max_fast_velocity_pct()      -> Decimal { config::TIME_DECAY_MAX_FAST_VELOCITY_PCT      }
fn default_time_decay_max_slow_drift_pct()         -> Decimal { config::TIME_DECAY_MAX_SLOW_DRIFT_PCT         }
fn default_time_decay_iv_stop_tighten_multiplier() -> Decimal { config::TIME_DECAY_IV_STOP_TIGHTEN_MULTIPLIER }
fn default_time_decay_min_hold_secs()              -> i64     { config::TIME_DECAY_MIN_HOLD_SECS              }
fn default_time_decay_lone_leg_stop_pct()          -> Decimal { config::TIME_DECAY_LONE_LEG_STOP_LOSS_PERCENT }
fn default_time_decay_lone_leg_stop_spread_mult()  -> Decimal { config::TIME_DECAY_LONE_LEG_STOP_SPREAD_MULT }
fn default_time_decay_gate_dwell_secs()            -> i64     { config::TIME_DECAY_GATE_DWELL_SECS }
fn default_time_decay_max_net_theta()              -> Decimal { config::TIME_DECAY_MAX_NET_THETA              }

fn default_gboost_planb_trade_size_usdc()   -> Decimal { config::GBOOST_PLANB_TRADE_SIZE_USDC           }
fn default_gboost_planb_margin()            -> Decimal { config::GBOOST_PLANB_MARGIN                    }
fn default_gboost_planb_side_margin()       -> Decimal { config::GBOOST_PLANB_SIDE_MARGIN               }
fn default_gboost_planb_take_profit_pct()    -> Decimal { config::GBOOST_PLANB_TAKE_PROFIT_PCT           }
fn default_gboost_planb_stop_loss_pct()      -> Decimal { config::GBOOST_PLANB_STOP_LOSS_PCT             }
fn default_gboost_planb_tp_ceiling()         -> Decimal { config::GBOOST_PLANB_TP_CEILING                }
fn default_gboost_planb_min_ask()            -> Decimal { config::GBOOST_PLANB_MIN_ASK                   }
fn default_gboost_planb_max_ask()            -> Decimal { config::GBOOST_PLANB_MAX_ASK                   }
fn default_gboost_planb_first_minute()       -> i64     { config::GBOOST_PLANB_FIRST_MINUTE              }
fn default_gboost_planb_last_minute()        -> i64     { config::GBOOST_PLANB_LAST_MINUTE               }
fn default_gboost_resting_tp_enabled()       -> bool    { config::GBOOST_RESTING_TP_ENABLED              }
fn default_gboost_planb_training_enabled()   -> bool    { config::GBOOST_PLANB_TRAINING_ENABLED          }
fn default_gboost_planb_auto_adopt()         -> bool    { config::GBOOST_PLANB_AUTO_ADOPT                }
fn default_gboost_planb_train_window_days()  -> i64     { config::GBOOST_PLANB_TRAIN_WINDOW_DAYS         }
fn default_gboost_planb_holdout_days()       -> i64     { config::GBOOST_PLANB_HOLDOUT_DAYS              }
fn default_gboost_planb_retrain_hours()      -> i64     { config::GBOOST_PLANB_RETRAIN_HOURS             }
fn default_gboost_planb_gate_min_trades()    -> i64     { config::GBOOST_PLANB_GATE_MIN_TRADES           }
fn default_gboost_planb_gate_min_win_rate()  -> Decimal { config::GBOOST_PLANB_GATE_MIN_WIN_RATE         }
fn default_gboost_planb_shadow_min_trades()  -> i64     { config::GBOOST_PLANB_SHADOW_MIN_TRADES         }
fn default_gboost_planb_shadow_min_win_rate()-> Decimal { config::GBOOST_PLANB_SHADOW_MIN_WIN_RATE       }
fn default_gboost_planb_probation_trade_size_usdc() -> Decimal { config::GBOOST_PLANB_PROBATION_TRADE_SIZE_USDC }
fn default_gboost_planb_budget()             -> Decimal { config::GBOOST_PLANB_BUDGET                    }

/// Bridge for knobs whose profile constant is an `f64` (`FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC`):
/// every DynamicConfig knob is a `Decimal`, because the Control Tower edits and
/// PATCHes them as strings and the LLM patch path treats a JSON number as an
/// integer field. Rounded so 0.0015f64 becomes 0.0015, not its binary expansion.
/// `tools/generate-profiles.py` sees through this wrapper when it maps the
/// Default impl back to the profile constants.
fn decimal_from_f64(v: f64) -> Decimal {
    Decimal::from_f64_retain(v)
        .map(|d| d.round_dp(6))
        .unwrap_or(Decimal::ZERO)
}

fn default_trendcapture_min_entry_price()      -> Decimal { config::TRENDCAPTURE_MIN_ENTRY_PRICE          }
fn default_trendcapture_max_entry_ask_sum()    -> Decimal { config::TRENDCAPTURE_MAX_ENTRY_ASK_SUM        }
fn default_trendcapture_obi_adverse_block()    -> Decimal { config::TRENDCAPTURE_OBI_ADVERSE_BLOCK        }
fn default_trendcapture_obi_exhaustion_block() -> Decimal { config::TRENDCAPTURE_OBI_EXHAUSTION_BLOCK     }
fn default_trendcapture_max_token_spread_pct() -> Decimal { config::TRENDCAPTURE_MAX_TOKEN_SPREAD_PCT     }
fn default_trendcapture_reversal_drift_pct()   -> Decimal { config::TRENDCAPTURE_REVERSAL_DRIFT_PCT       }
fn default_trendcapture_strike_gap_pct()       -> Decimal { config::TRENDCAPTURE_STRIKE_GAP_PCT           }
fn default_trendcapture_take_profit_ceiling()  -> Decimal { config::TRENDCAPTURE_TAKE_PROFIT_CEILING      }
fn default_trendcapture_catastrophic_sl_pct()  -> Decimal { config::TRENDCAPTURE_CATASTROPHIC_SL_PCT      }
fn default_trendreversal_mode()                -> bool    { config::TRENDREVERSAL_MODE                    }

// ─── [E102a] Held squadrons ──────────────────────────────────────────────────

static PRIMARY_UNDERLYING: std::sync::Mutex<Option<(String, String)>> = std::sync::Mutex::new(None);

/// Record the underlying the instance's rotation flies first (`btc` unless the
/// operator configured otherwise), and the moment it was recorded (startup),
/// which separates rows from earlier runs from rows this run creates.
pub fn set_primary_underlying(u: &str) {
    if let Ok(mut g) = PRIMARY_UNDERLYING.lock() {
        let since = g.as_ref().map(|(_, t)| t.clone()).unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
        *g = Some((u.to_ascii_lowercase(), since));
    }
}

/// The instance's primary underlying, once recorded.
pub fn primary_underlying() -> Option<String> {
    PRIMARY_UNDERLYING.lock().ok().and_then(|g| g.as_ref().map(|(u, _)| u.clone()))
}

/// [E102 review] Whether an EXISTING rotation squadron row for `asset` must be
/// held once: only for a non-primary underlying (the primary's row is the one
/// trading today and is never touched).
pub fn holds_existing_row(asset: &str, rotation: bool) -> bool {
    rotation && primary_underlying().is_some_and(|p| !p.eq_ignore_ascii_case(asset))
}

/// The crypto underlying of a rotation squadron id (`btc-open`, no name
/// suffix), if it is one.
fn rotation_underlying(squadron_id: &str) -> Option<&str> {
    let u = squadron_id.strip_suffix("-open")?;
    crate::helpers::coins::is_slug(u).then_some(u)
}

/// Whether a venue-chosen (rotation) squadron for `asset` starts held, decided
/// once, when its row is first created. Held when it is not the primary
/// underlying, or when the database already holds another underlying's
/// rotation squadron from an earlier run (an existing box switched to a new
/// primary). Never for an operator's own deployment, never while no primary
/// has been recorded, and never for the first squadron of a fresh install.
pub async fn starts_held(asset: &str, rotation: bool) -> bool {
    let Some((primary, since)) = PRIMARY_UNDERLYING.lock().ok().and_then(|g| g.clone()) else { return false };
    let earlier = match db::pool() {
        Some(pool) => db::squadron_configs_created_before(pool, &since).await,
        None => Vec::new(),
    };
    starts_held_given(Some(&primary), &earlier, asset, rotation)
}

/// Pure rule behind [`starts_held`]: `earlier` is the squadron ids whose rows
/// predate this run.
pub fn starts_held_given(primary: Option<&str>, earlier: &[String], asset: &str, rotation: bool) -> bool {
    let Some(primary) = primary else { return false };
    if !rotation { return false; }
    if !primary.eq_ignore_ascii_case(asset) { return true; }
    earlier.iter().filter_map(|id| rotation_underlying(id)).any(|u| !u.eq_ignore_ascii_case(asset))
}

/// Turn a config seeded from the global row into a held squadron's.
pub fn held_seed(cfg: &mut DynamicConfig) {
    cfg.squadron_held = true;
    cfg.held_reviewed = true;
    for c in cfg.custom_vipers.values_mut() { c.paper_here = true; }
}

/// [E102b review] Before a squadron patch is merged, give every script it
/// names that the row has no entry for a copy of the global entry, so the
/// merge changes only the fields the patch names.
pub fn seed_missing_script_entries(row: &mut serde_json::Value, patch: &serde_json::Value, global: &DynamicConfig) {
    let Some(names) = patch.get("custom_vipers").and_then(|v| v.as_object()) else { return };
    let Some(obj) = row.as_object_mut() else { return };
    let entries = obj.entry("custom_vipers").or_insert_with(|| serde_json::json!({}));
    let Some(entries) = entries.as_object_mut() else { return };
    for (name, p) in names {
        if p.is_null() || entries.contains_key(name) { continue; }
        if let Some(g) = global.custom_vipers.get(name) {
            let mut g = g.clone();
            g.paper_here = false;
            g.max_exposure_here_usdc = None;
            if let Ok(v) = serde_json::to_value(g) { entries.insert(name.clone(), v); }
        }
    }
}

/// [E102b review] A squadron's share of a script's cap must be above zero; 0
/// or less would silently block the script there. Clear it with null.
fn refuse_nonpositive_cap_here(patch: &serde_json::Value) -> Result<()> {
    let Some(m) = patch.get("custom_vipers").and_then(|v| v.as_object()) else { return Ok(()) };
    for (name, e) in m {
        let Some(v) = e.get("max_exposure_here_usdc") else { continue };
        if v.is_null() { continue; }
        let n = v.as_str().map(|s| s.trim().parse::<Decimal>().ok()).unwrap_or_else(|| v.as_f64().and_then(Decimal::from_f64_retain));
        match n {
            Some(n) if n > Decimal::ZERO => {}
            _ => anyhow::bail!("{name}: Cap here must be a dollar amount above 0, or null to clear it (got {v})"),
        }
    }
    Ok(())
}

/// A global patch may not name squadron-only switches: the fan-out would
/// write them to every squadron row, arming or holding all of them at once.
pub fn refuse_squadron_only_keys(patch: &serde_json::Value) -> Result<()> {
    if patch.get("squadron_held").is_some() || patch.get("held_reviewed").is_some() {
        anyhow::bail!("squadron_held is set per squadron (PATCH /api/squadrons/{{id}}/config), never globally");
    }
    for key in ["paper_here", "max_exposure_here_usdc"] {
        let named = patch.get("custom_vipers").and_then(|v| v.as_object())
            .is_some_and(|m| m.values().any(|e| e.get(key).is_some()));
        if named {
            anyhow::bail!("{key} is set per squadron (PATCH /api/squadrons/{{id}}/config), never globally");
        }
    }
    Ok(())
}

// ─── Struct ──────────────────────────────────────────────────────────────────

/// [E86] One scripted viper's settings (`DynamicConfig::custom_vipers`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CustomViperConfig {
    /// Runs at all. On by default: a viper that is not live only paper-trades.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Sends real orders. Off by default, and real only while the instance is
    /// live too; with this off the viper paper-trades in its own ledger.
    #[serde(default)]
    pub live: bool,
    /// The operator's cap, if lower than the manifest's. The adapter enforces
    /// the smaller of the two; a patch setting it above the manifest's is
    /// refused (B107).
    #[serde(default)]
    pub max_exposure_usdc: Option<Decimal>,
    /// Parameter overrides, checked against the manifest each time they are read.
    #[serde(default)]
    pub params: std::collections::BTreeMap<String, serde_json::Value>,
    /// [E102a] Paper-trade on THIS squadron even while the script is live on
    /// the instance: real orders only where live AND not paper here. Per
    /// squadron, so a script can be live on `btc-open` and paper on `eth-open`;
    /// the global row's `live` is never narrowed by it.
    #[serde(default)]
    pub paper_here: bool,
    /// [E102b] This squadron's share of the script's cap: at most this much
    /// open here, inside the instance-wide cap. Per squadron (never set on the
    /// global row), so BTC cannot use the whole cap before ETH/SOL get a turn.
    #[serde(default)]
    pub max_exposure_here_usdc: Option<Decimal>,
    /// [E106] When the viper may open a position: Eastern-time windows on
    /// chosen days, empty for always. Instance-wide like `live` and the cap;
    /// a squadron row follows the global row. Entries only: exits keep running.
    #[serde(default)]
    pub schedule: Vec<crate::vipers::scripted::schedule::ScheduleWindow>,
    /// [E130] Sends a basket the script returns as real orders, leg by leg.
    /// Off by default, and only while `live` is on too: a viper live on
    /// single buys keeps its baskets on paper until this is switched on.
    /// Instance-wide like `live`.
    #[serde(default)]
    pub baskets_live: bool,
    /// [E130] What a live basket does with its filled legs when a later leg
    /// fails: `flatten` (sell them at the bid within the slippage cap, the
    /// default) or `hold` (keep them to settlement, flagged). Instance-wide.
    #[serde(default)]
    pub basket_repair: crate::vipers::scripted::basket_live::Repair,
}

fn default_true() -> bool { true }

/// Layer a config patch over the current config's JSON: each top-level field
/// in the patch replaces the current one, except `custom_vipers`, which merges
/// per script so that saving one script's settings cannot drop another's.
/// Inside one script's entry the patch's fields replace the current ones,
/// except `params`, which merges key by key ([B132]: a patch naming one
/// parameter used to replace the whole object and wiped a live script's other
/// eleven for 54 s on production, 2026-11-29); a `null` parameter removes
/// that key, and a `null` entry removes the script's settings.
fn merge_patch_into(obj: &mut serde_json::Map<String, serde_json::Value>, patch: &serde_json::Map<String, serde_json::Value>) {
    // [E106] `"schedule": null` means "clear it", and the field is a list, so
    // the stored value is `[]`.
    let unnull_schedule = |fv: &serde_json::Value| -> serde_json::Value {
        if fv.is_null() { serde_json::json!([]) } else { fv.clone() }
    };
    for (k, v) in patch {
        if k == "custom_vipers" {
            if let (Some(cur), Some(p)) = (obj.get_mut(k).and_then(|c| c.as_object_mut()), v.as_object()) {
                for (name, entry) in p {
                    match (entry, cur.get_mut(name).and_then(|e| e.as_object_mut())) {
                        (serde_json::Value::Null, _) => { cur.remove(name); }
                        (serde_json::Value::Object(fields), Some(existing)) => {
                            for (f, fv) in fields {
                                if f == "params" {
                                    if let (Some(pv), Some(cur_p)) = (fv.as_object(), existing.get_mut("params").and_then(|c| c.as_object_mut())) {
                                        for (pk, pval) in pv {
                                            if pval.is_null() { cur_p.remove(pk); } else { cur_p.insert(pk.clone(), pval.clone()); }
                                        }
                                        continue;
                                    }
                                }
                                existing.insert(f.clone(), if f == "schedule" { unnull_schedule(fv) } else { fv.clone() });
                            }
                        }
                        _ => {
                            let mut e = entry.clone();
                            if let Some(sch) = e.get_mut("schedule") { if sch.is_null() { *sch = serde_json::json!([]); } }
                            cur.insert(name.clone(), e);
                        }
                    }
                }
                continue;
            }
        }
        obj.insert(k.clone(), v.clone());
    }
}

impl Default for CustomViperConfig {
    fn default() -> Self {
        Self { enabled: true, live: false, max_exposure_usdc: None, params: Default::default(), paper_here: false, max_exposure_here_usdc: None, schedule: Vec::new(), baskets_live: false, basket_repair: Default::default() }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamicConfig {
    // ── Global ────────────────────────────────────────────────────────────────
    /// When true all orders are simulated — no real CLOB calls.
    ///
    /// Defaulted like every other field (repo convention), and the default is
    /// deliberately the SAFE direction: a persisted config that somehow lacks
    /// this key comes back simulating rather than trading.
    #[serde(default = "default_ghost_mode")]
    pub ghost_mode: bool,
    /// Polymarket taker fee rate used to book the real cost of a round trip:
    /// `fee = rate · p · (1 − p) · shares`, charged on entry and exit alike.
    #[serde(default = "default_intl_taker_fee_rate")]
    pub intl_taker_fee_rate: Decimal,
    /// [E91] Capital auto-scaler (instance-wide, read off the global row by
    /// `helpers::autoscale`): scale each viper's entry size by its own return
    /// on capital in its squadron. See that module for the rule and limits.
    #[serde(default = "default_autoscale_enabled")]
    pub autoscale_enabled: bool,
    #[serde(default = "default_autoscale_min_trades")]
    pub autoscale_min_trades: i64,
    #[serde(default = "default_autoscale_lookback_trades")]
    pub autoscale_lookback_trades: i64,
    #[serde(default = "default_autoscale_full_scale_return")]
    pub autoscale_full_scale_return: Decimal,
    #[serde(default = "default_autoscale_max_multiplier")]
    pub autoscale_max_multiplier: Decimal,
    #[serde(default = "default_autoscale_min_multiplier")]
    pub autoscale_min_multiplier: Decimal,
    #[serde(default = "default_autoscale_max_order_usdc")]
    pub autoscale_max_order_usdc: Decimal,
    /// Polymarket US taker fee coefficient — `venues::taker_fee_rate()` on that
    /// build, so every price-dependent fee floor and gate reads it. The gateway
    /// publishes a per-market `feeCoefficient` (0.06 everywhere as of
    /// 2026-09-09) and the trader warns at deploy when a market's figure
    /// differs from this one. Zero here switches every fee gate off, which is
    /// exactly the defect this knob replaced.
    #[serde(default = "default_us_taker_fee_rate")]
    pub us_taker_fee_rate: Decimal,

    // ── Viper (strategy) enable flags ─────────────────────────────────────────
    pub enable_arbitrage:     bool,
    pub enable_time_decay:    bool,
    pub enable_momentum:      bool,
    pub enable_maker:         bool,
    pub enable_basis:         bool,
    pub enable_gboost:        bool,
    #[serde(default = "default_trendcapture_enable")]
    pub enable_trendcapture:  bool,

    // ── Arbitrage Viper ───────────────────────────────────────────────────────
    pub arbitrage_position_size_usdc: Decimal,
    pub arbitrage_max_exposure_usdc:  Decimal,
    pub arbitrage_profit_threshold:   Decimal,
    /// Max gap (ask − safe_bid) allowed on each leg before skipping entry.
    /// Prevents one-sided fills when the other side of the book is far away.
    pub arbitrage_max_fill_gap:       Decimal,
    /// LEGACY — hard price cap (0.60) used when order-book depth is unavailable.
    /// Superseded by `arbitrage_max_leg_obi` for live sessions.
    /// Kept in the struct for backward-compatible deserialization of old DB rows.
    #[serde(default = "default_arb_max_leg_price")]
    pub arbitrage_max_leg_price:      Decimal,
    /// Maximum order-book imbalance (OBI) on either leg before skipping entry.
    /// OBI = (bid_depth − ask_depth) / total_depth.  High positive OBI on a leg
    /// means few sellers exist → GTC bid unlikely to fill → one-sided orphan risk.
    /// Falls back to price-cap check when depth data is unavailable (depth = 0).
    /// Default 0.50 ≈ 3:1 bid/ask depth ratio ≈ >60% directional market.
    #[serde(default = "default_arb_max_leg_obi")]
    pub arbitrage_max_leg_obi:        Decimal,

    /// Max allowed |YES_OBI − NO_OBI| before skipping a paired arb entry.
    /// Blocks asymmetric books (one leg seller-heavy, the other buyer-heavy) that
    /// fill one leg alone and leave a naked orphan. Lower = stricter. Default 0.60.
    #[serde(default = "default_arb_max_obi_asymmetry")]
    pub arbitrage_max_obi_asymmetry:  Decimal,

    /// Minimum conviction to enter: the dominant leg's bid must be ≥ this.
    /// Restricts arb to DEEP near-settlement markets (one leg ≈0.90+) where both
    /// legs fill reliably, and rejects ≈0.50 coin-flips where a one-tick move
    /// orphans a leg. Core orphan-prevention gate (default 0.80). Higher = stricter.
    #[serde(default = "default_arb_min_leg_conviction")]
    pub arbitrage_min_leg_conviction: Decimal,

    /// Breakeven buffer subtracted from the $1.00 payout when deciding whether to
    /// FAK re-hedge a naked arb leg. Per-squadron so thin alt books (ETH/SOL) can
    /// carry a larger taker-fee/adverse-price cushion than deep BTC books.
    #[serde(default = "default_arb_fak_rehedge_buffer")]
    pub arb_fak_rehedge_buffer:       Decimal,
    /// Seconds the orphan arbiter waits after cancelling the missing leg's GTC
    /// before re-reading its balance and committing to a repair. Shorter = less
    /// naked directional exposure; the post-flatten late-fill watcher bounds the
    /// cost of cutting it too fine.
    #[serde(default = "default_arb_settle_grace_secs")]
    pub arb_settle_grace_secs:        u64,
    /// Upper bound on single-leg orphan RESCUE cost in the arb entry gate. Entry is
    /// blocked only when a single-leg fill would be materially unrecoverable
    /// (rescue ≥ this). Per-squadron so alts can demand a tighter bound than BTC.
    #[serde(default = "default_arb_max_rescue_cost")]
    pub arb_max_rescue_cost:          Decimal,

    // ── TimeDecay Viper ───────────────────────────────────────────────────────
    pub time_decay_position_size_usdc:  Decimal,
    pub time_decay_max_exposure_usdc:   Decimal,
    pub time_decay_stop_loss_pct:       Decimal,
    pub time_decay_max_entry_price:     Decimal,
    pub time_decay_min_entry_price:     Decimal,
    pub time_decay_obi_adverse_block:   Decimal,
    pub time_decay_convergence_exit_bid: Decimal,
    pub time_decay_min_secs_to_expiry:  i64,
    pub time_decay_max_secs_to_expiry:  i64,
    pub min_time_decay_net_profit:      Decimal,
    #[serde(default = "default_time_decay_max_fast_velocity_pct")]
    pub time_decay_max_fast_velocity_pct:      Decimal,
    #[serde(default = "default_time_decay_max_slow_drift_pct")]
    pub time_decay_max_slow_drift_pct:         Decimal,
    #[serde(default = "default_time_decay_iv_stop_tighten_multiplier")]
    pub time_decay_iv_stop_tighten_multiplier: Decimal,
    #[serde(default = "default_time_decay_min_hold_secs")]
    pub time_decay_min_hold_secs:              i64,
    /// Stop for a TimeDecay leg whose partner bid has not filled, as a fraction
    /// of that leg's own entry. Wider than the pair stop on purpose: a lone leg
    /// of an hourly binary moves several cents on its own.
    ///
    /// Deliberately NOT build-capped. "Stricter wins" assumes tighter is safer,
    /// and for this knob it is not: the leg's maximum loss is its notional
    /// whatever the value, so the stop only decides WHEN a partial loss is
    /// realized, and a tighter one realizes more of them as taker fees on
    /// noise. The bound is the schema range (0.05 to 0.25), which the Control
    /// Tower inputs and the advisor's proposal validator hold; a raw API PATCH
    /// is not range-checked, as with every knob.
    #[serde(default = "default_time_decay_lone_leg_stop_pct")]
    pub time_decay_lone_leg_stop_pct:          Decimal,
    /// [E119] The lone-leg stop never sits inside this multiple of the leg's
    /// displayed spread: 0 reads the bid alone (off), 0.5 also needs the mid
    /// under the entry, 1.0 the ask. See `config::TIME_DECAY_LONE_LEG_STOP_SPREAD_MULT`.
    #[serde(default = "default_time_decay_lone_leg_stop_spread_mult")]
    pub time_decay_lone_leg_stop_spread_mult:  Decimal,
    /// [E119] Seconds every entry gate must hold clear on a market before a
    /// pair is placed there; 0 is off. See `config::TIME_DECAY_GATE_DWELL_SECS`.
    #[serde(default = "default_time_decay_gate_dwell_secs")]
    pub time_decay_gate_dwell_secs:            i64,
    /// Book-settled gate: the most implied theta (and per-leg spread) an
    /// entry will believe; see `config::TIME_DECAY_MAX_NET_THETA`.
    #[serde(default = "default_time_decay_max_net_theta")]
    pub time_decay_max_net_theta:              Decimal,

    // ── Momentum Viper ────────────────────────────────────────────────────────
    pub momentum_min_trade_size_usdc:  Decimal,
    pub momentum_max_trade_size_usdc:  Decimal,
    pub momentum_stop_loss_pct:        Decimal,
    pub momentum_target_profit_pct:    Decimal,
    pub momentum_max_exposure_usdc:    Decimal,
    #[serde(default = "default_momentum_max_entry_price")]
    pub momentum_max_entry_price:      Decimal,
    #[serde(default = "default_momentum_min_entry_price")]
    pub momentum_min_entry_price:      Decimal,
    /// Highest ask the strike-crossing entry pays: the oracle is past the
    /// strike but still inside the strike buffer, so the primary branch's
    /// buffer condition does not hold. Zero disables the branch. Seeded from
    /// `MAX_MOMENTUM_CROSSING_ENTRY_PRICE`, which until 2026-09-21 was read
    /// straight from the compile-time constant while the floor beside it was
    /// this hot-reloadable knob: on the production build the two had drifted
    /// to a cap of 0.52 under a floor of 0.58, an empty set no Control Tower
    /// setting could repair. Momentum names an inert branch in its gate line
    /// and on its card (`crossing_branch_inert`).
    #[serde(default = "default_momentum_crossing_max_entry_price")]
    pub momentum_crossing_max_entry_price: Decimal,
    #[serde(default = "default_momentum_threshold_pct")]
    pub momentum_threshold_pct:        Decimal,
    #[serde(default = "default_momentum_max_entry_ask_sum")]
    pub momentum_max_entry_ask_sum:    Decimal,
    #[serde(default = "default_momentum_obi_adverse_block")]
    pub momentum_obi_adverse_block:    Decimal,
    #[serde(default = "default_momentum_obi_exhaustion_block")]
    pub momentum_obi_exhaustion_block: Decimal,
    /// Derivatives Raptor confirmation gate — blocks entries the perp book
    /// actively contradicts (counter-taker CVD or hard OI unwind). Inert on
    /// no-data (zero = neutral). Off by default (observe-first).
    #[serde(default = "default_deriv_gate_enabled")]
    pub momentum_deriv_gate_enabled:   bool,
    /// Distance from neutral CVD ratio 1.0 that blocks the contradicted
    /// direction: 0.15 ⇒ cvd ≤ 0.85 blocks bulls, cvd ≥ 1.15 blocks bears.
    #[serde(default = "default_deriv_cvd_confirm_margin")]
    pub momentum_deriv_cvd_confirm_margin: Decimal,
    /// OI delta at/below which hard de-leveraging blocks BOTH directions.
    #[serde(default = "default_deriv_oi_unwind_block")]
    pub momentum_deriv_oi_unwind_block: Decimal,
    #[serde(default = "default_momentum_take_profit_ceiling")]
    pub momentum_take_profit_ceiling:  Decimal,
    #[serde(default = "default_momentum_catastrophic_sl_pct")]
    pub momentum_catastrophic_sl_pct:  Decimal,
    #[serde(default = "default_momentum_min_secs_to_expiry_for_entry")]
    pub momentum_min_secs_to_expiry_for_entry: i64,

    /// Seconds after an hourly window opens before Momentum may enter it. The
    /// separate market warmup counts from the squadron rotating onto the market,
    /// which on an hourly contract is about ten minutes before the PREVIOUS
    /// window closes, leaving the first seconds of each new window unguarded.
    #[serde(default = "default_momentum_window_open_warmup_secs")]
    pub momentum_window_open_warmup_secs: i64,
    /// Weekday Eastern times ("HH:MM", comma-separated) of scheduled releases
    /// around which Momentum takes no new entry. The 1 s and 5 s velocity it
    /// trades on is the release's own whipsaw for a minute or two either side.
    #[serde(default = "default_momentum_event_times_et")]
    pub momentum_event_times_et: String,
    /// Seconds before each scheduled event that the entry blackout starts.
    #[serde(default = "default_momentum_event_blackout_before_secs")]
    pub momentum_event_blackout_before_secs: i64,
    /// Seconds after each scheduled event that the entry blackout lasts.
    #[serde(default = "default_momentum_event_blackout_after_secs")]
    pub momentum_event_blackout_after_secs: i64,
    /// Deepest drawdown at which the in-position OBI-exhaustion exit may still fire.
    /// Beyond it the (catastrophic) stop-loss owns the position instead.
    #[serde(default = "default_momentum_obi_exhaust_max_adverse_pct")]
    pub momentum_obi_exhaust_max_adverse_pct: Decimal,
    /// Minimum hold before the OBI-exhaustion exit is allowed to fire. Guards against
    /// exiting on tick one, when the position is underwater by the spread alone.
    #[serde(default = "default_momentum_obi_exhaust_min_hold_secs")]
    pub momentum_obi_exhaust_min_hold_secs: i64,
    /// How long the book must read exhausted, continuously, before the OBI exit
    /// fires. Seconds rather than ticks: the patrol loop runs at 75ms.
    #[serde(default = "default_momentum_obi_exhaust_persist_secs")]
    pub momentum_obi_exhaust_persist_secs: i64,
    /// Multiple of the round-trip taker fee the take-profit target must clear.
    #[serde(default = "default_momentum_tp_fee_margin_mult")]
    pub momentum_tp_fee_margin_mult: Decimal,
    /// Largest share of the take-profit target the round-trip taker fee may
    /// consume before an entry is refused. The entry-side counterpart of
    /// `momentum_tp_fee_margin_mult`: that one lifts the target to clear the fee,
    /// this one declines the trade when the fee would dominate the plan.
    #[serde(default = "default_momentum_max_fee_to_target_ratio")]
    pub momentum_max_fee_to_target_ratio: Decimal,
    /// Highest fee-adjusted break-even win rate the plan may need at an entry
    /// price before the break-even gate refuses it, and whether the refusal is
    /// enforced. Observe-first: with enforce off the verdict is recorded on
    /// every entry and every held spike and nothing is refused.
    #[serde(default = "default_momentum_max_break_even_win_rate")]
    pub momentum_max_break_even_win_rate: Decimal,
    #[serde(default = "default_momentum_break_even_gate_enforce")]
    pub momentum_break_even_gate_enforce: bool,
    /// Fraction of the entry velocity threshold that, read in the opposite
    /// direction, counts as a reversal for the in-position reversal exit.
    #[serde(default = "default_momentum_reversal_ratio")]
    pub momentum_reversal_ratio: Decimal,
    /// Minimum hold before the reversal exit may fire.
    #[serde(default = "default_momentum_reversal_min_hold_secs")]
    pub momentum_reversal_min_hold_secs: i64,
    /// How long the oracle must read reversed, continuously, before the reversal
    /// exit fires. Seconds rather than ticks: the patrol loop runs at 75ms, and
    /// the velocity window itself is 5s.
    #[serde(default = "default_momentum_reversal_persist_secs")]
    pub momentum_reversal_persist_secs: i64,
    /// Take profit with a resting post-only ask at the target instead of a
    /// taker FAK at the bid. Stops and every signal-driven exit still cross.
    #[serde(default = "default_momentum_resting_tp_enabled")]
    pub momentum_resting_tp_enabled: bool,
    /// How long the bid must stay past the catastrophic stop, continuously, before
    /// that last-resort exit fires. It acts at any hold time, so this keeps one thin
    /// top-of-book reading from selling into a book that reposts a second later.
    #[serde(default = "default_momentum_catastrophic_persist_secs")]
    pub momentum_catastrophic_persist_secs: i64,
    /// For this many seconds after a fill the catastrophic floor fires only when
    /// the oracle has crossed the strike against the position; a mark-only
    /// breach in those seconds is a bounce, not a broken thesis. 0 restores the
    /// mark-only floor at every age.
    #[serde(default = "default_momentum_catastrophic_grace_secs")]
    pub momentum_catastrophic_grace_secs: i64,
    /// Scale each Momentum trade between min and max size by the strength of the
    /// triggering move; off means every trade uses the min size.
    #[serde(default = "default_momentum_scaled_sizing_enabled")]
    pub momentum_scaled_sizing_enabled: bool,
    /// The decay exit's "move is spent" test: the 5 s oracle velocity in the
    /// position's direction has fallen below this fraction of the entry threshold.
    #[serde(default = "default_momentum_decay_exit_fraction")]
    pub momentum_decay_exit_fraction: Decimal,
    /// Multiple of the entry-leg fee the decay exit must have cleared, net of the
    /// exit fee, before it may preempt the resting take-profit; 0 is the old bar.
    #[serde(default = "default_momentum_decay_fee_margin_mult")]
    pub momentum_decay_fee_margin_mult: Decimal,

    // ── Maker Viper ───────────────────────────────────────────────────────────
    pub maker_max_entry_price:    Decimal,
    pub maker_min_entry_price:    Decimal,
    pub maker_stop_loss_pct:      Decimal,
    pub maker_target_profit_pct:  Decimal,
    /// Multiple of the single-leg exit fee a Maker take-profit must clear.
    /// The quote is post-only and pays nothing; only the closing FAK is charged.
    #[serde(default = "default_maker_tp_fee_margin_mult")]
    pub maker_tp_fee_margin_mult: Decimal,
    pub maker_max_exposure_usdc:  Decimal,
    #[serde(default = "default_maker_quote_size_usdc")]
    pub maker_quote_size_usdc:    Decimal,
    /// Longest time-to-resolution, in days, that a Quick deploy may auto-select.
    /// Discovery still lists markets far beyond this — see the constant's note.
    #[serde(default = "default_deploy_max_days_to_close")]
    pub deploy_max_days_to_close:      u32,
    /// Keep a politics squadron running without waiting for an operator deploy.
    #[serde(default = "default_auto_deploy_politics")]
    pub auto_deploy_politics:          bool,
    /// Seconds an engine-retired squadron stays in the CAG list before it is
    /// reaped. Operator stand-downs are removed at once and never wait on this.
    #[serde(default = "default_squadron_retire_linger_secs")]
    pub squadron_retire_linger_secs:   u64,
    /// [E95] Fly an ultra-short (15-minute) market in every crypto squadron, for
    /// the vipers that declare it. Off by default: no selection, no book feed.
    #[serde(default)]
    pub ultra_short_market_enabled:    bool,
    /// Daily drawdown limit in dollars: every viper's real-money entries stop
    /// once the day's realized loss (since 00:00 ET) reaches it. 0 keeps the
    /// built-in profile limit (`config::max_session_drawdown`). Instance-wide:
    /// read off the global watch by `daily_drawdown_limit`.
    #[serde(default)]
    pub max_daily_drawdown_usdc:       Decimal,
    /// [E148] Take buy orders from the operator's own software, through
    /// `/api/external/`. Off refuses buys only: it can always sell. The four
    /// are instance-wide.
    #[serde(default)]
    pub external_orders_enabled:       bool,
    /// The most one external order may cost, before fees.
    #[serde(default = "default_external_max_order_usdc")]
    pub external_max_order_usdc:       Decimal,
    /// The most external positions and orders may cost together.
    #[serde(default = "default_external_max_open_usdc")]
    pub external_max_open_usdc:        Decimal,
    /// External buys, and separately sells, taken per minute.
    #[serde(default = "default_external_max_orders_per_min")]
    pub external_max_orders_per_min:   u32,
    /// Keep a sports squadron running without waiting for an operator deploy.
    #[serde(default = "default_auto_deploy_sports")]
    pub auto_deploy_sports:            bool,
    /// Kalshi series tickers the sports class discovers on — see
    /// `config::KALSHI_SPORTS_GAME_SERIES`. Read by that venue only; the
    /// other venues label game moneylines on the market record itself.
    #[serde(default = "default_kalshi_sports_game_series")]
    pub kalshi_sports_game_series:     String,
    /// Seconds an event market must be closed — by its stated close time, or by
    /// the venue itself no longer accepting orders on it — before its squadron
    /// stands down, freeing the class for the next auto-deploy. A squadron
    /// still holding a position keeps patrolling regardless and retires once
    /// flat.
    #[serde(default = "default_event_market_retire_grace_secs")]
    pub event_market_retire_grace_secs: i64,
    /// Seconds after kick-off before a sports squadron may judge its game over
    /// from the board and the book; see `SPORTS_GAME_OVER_AFTER_SECS`.
    #[serde(default = "default_sports_game_over_after_secs")]
    pub sports_game_over_after_secs: i64,
    /// Best bid on either side at or above which a sports book reads as decided.
    #[serde(default = "default_sports_game_over_decided_bid")]
    pub sports_game_over_decided_bid: Decimal,
    /// Smallest 24h volume, in dollars, an auto-deploy may settle on. Below it
    /// the class stays empty until the next tick finds something better.
    #[serde(default = "default_deploy_min_liquidity_usd")]
    pub deploy_min_liquidity_usd: Decimal,
    /// Wrap USDC.e settlement proceeds sitting in the Safe back into pUSD so
    /// they count as tradeable collateral again. Off by default: it moves funds
    /// on-chain. Polymarket International only.
    #[serde(default = "default_collateral_sweep_enabled")]
    pub collateral_sweep_enabled:      bool,
    /// Smallest stranded USDC.e balance worth a sweep transaction, in dollars.
    #[serde(default = "default_collateral_sweep_min_usdc")]
    pub collateral_sweep_min_usdc:     Decimal,
    /// Seconds a live position quote is reused before re-asking the venue.
    #[serde(default = "default_position_quote_ttl_secs")]
    pub position_quote_ttl_secs:       u64,
    /// Token ceiling for one LLM Advisor reply — prose plus proposal block.
    #[serde(default = "default_llm_max_output_tokens")]
    pub llm_max_output_tokens:         u32,
    /// Read whole-book depth rather than the touch in the OBI entry gates.
    /// Does not affect the GBoost feature vector — see the constant's note.
    #[serde(default = "default_obi_use_whole_book")]
    pub obi_use_whole_book:            bool,
    /// Fold the venue's `price_change` updates into the intl order book between
    /// full snapshots (B36). Off restores the snapshot-only feed, which is the
    /// book as the last trade left it. Instance-level: the WebSocket tasks read
    /// the global row, so a squadron cannot hold a different answer.
    #[serde(default = "default_book_apply_price_changes")]
    pub book_apply_price_changes:      bool,
    /// [E130] Record every top-of-book change and oracle tick, stamped at the
    /// feed handler, to `logs/tape/` (see `helpers::book_tape`). Research data
    /// for the lead-lag tests; off by default. Instance-level: the feeds read
    /// the global row.
    #[serde(default = "default_book_tape_enabled")]
    pub book_tape_enabled:             bool,
    /// [E130] Days of tape kept; older day files are deleted. 0 keeps all.
    #[serde(default = "default_book_tape_retention_days")]
    pub book_tape_retention_days:      u32,
    #[serde(default = "default_maker_min_spread")]
    pub maker_min_spread:              Decimal,
    #[serde(default = "default_maker_bid_buffer")]
    pub maker_bid_buffer:              Decimal,
    #[serde(default = "default_maker_cross_buffer")]
    pub maker_cross_buffer:            Decimal,

    /// Cap the maker's bid at `best_bid + one tick` as well as `ask - buffer`.
    ///
    /// Ask-anchored pricing crosses most of a wide spread — on a 0.35/0.53 book
    /// it quoted 0.51 and marked to the bid instantly at -31%. True (default)
    /// makes the maker improve the bid instead of crossing to the ask.
    #[serde(default = "default_maker_improve_bid_only")]
    pub maker_improve_bid_only:        bool,
    #[serde(default = "default_maker_max_combined_bid")]
    pub maker_max_combined_bid:        Decimal,
    #[serde(default = "default_maker_max_complementary_price")]
    pub maker_max_complementary_price: Decimal,
    #[serde(default = "default_maker_max_book_imbalance_ratio")]
    pub maker_max_book_imbalance_ratio: Decimal,
    #[serde(default = "default_maker_min_secs_to_expiry")]
    pub maker_min_secs_to_expiry:      i64,
    /// Seconds a maker market must be observed before quoting into it.
    #[serde(default = "default_maker_min_market_age_secs")]
    pub maker_min_market_age_secs:     i64,
    /// Ceiling on the maturation wait as a fraction of the market's own life.
    #[serde(default = "default_maker_maturation_max_fraction")]
    pub maker_maturation_max_fraction: Decimal,
    #[serde(default = "default_maker_toxic_flow_exit_obi")]
    pub maker_toxic_flow_exit_obi:     Decimal,
    #[serde(default = "default_maker_toxic_reentry_cooldown_secs")]
    pub maker_toxic_reentry_cooldown_secs: i64,
    /// Min seconds held (from fill confirmation) before ToxicFill may fire.
    #[serde(default = "default_maker_toxic_min_hold_secs")]
    pub maker_toxic_min_hold_secs:     i64,
    /// Bid must be at least this fraction below avg entry for ToxicFill to fire.
    #[serde(default = "default_maker_toxic_min_adverse_pct")]
    pub maker_toxic_min_adverse_pct:   Decimal,
    /// [E118] Resting depth required at a side's best bid before quoting it, as
    /// a multiple of the contracts our quote would add. 0 = off.
    #[serde(default = "default_maker_min_bid_depth_mult")]
    pub maker_min_bid_depth_mult:      Decimal,
    /// [B141] Seconds a stop is deferred while the best bid is thinner than the
    /// position and the oracle shows no adverse move. 0 = off.
    #[serde(default = "default_maker_thin_book_stop_grace_secs")]
    pub maker_thin_book_stop_grace_secs: i64,
    /// Consecutive OBI breaches required before ToxicFill fires.
    #[serde(default = "default_maker_toxic_obi_confirm_ticks")]
    pub maker_toxic_obi_confirm_ticks: u32,
    /// Adverse oracle drift that pulls an UNFILLED resting quote. Cancelling costs
    /// nothing, so this stays tight.
    #[serde(default = "default_maker_oracle_drift_pull_frac")]
    pub maker_oracle_drift_pull_frac:  Decimal,
    /// Adverse oracle drift that exits a FILLED position, measured from the oracle
    /// at quote placement. The oracle leads OBI by minutes, so this fires before
    /// the OBI path can confirm. Looser than the pull above because exiting pays
    /// the spread. Set 0 to disable and fall back to OBI alone.
    #[serde(default = "default_maker_oracle_drift_exit_frac")]
    pub maker_oracle_drift_exit_frac:  Decimal,
    /// Post a resting post-only ask against a filled maker position so it exits
    /// by being lifted (spread capture) instead of crossing back to the bid.
    #[serde(default = "default_maker_resting_exit_enabled")]
    pub maker_resting_exit_enabled:    bool,

    /// Contamination filter for pricing an exit the exchange refused to confirm.
    /// See `config::EXIT_RECONCILE_MAX_DEVIATION`.
    #[serde(default = "default_exit_reconcile_max_deviation")]
    pub exit_reconcile_max_deviation:  Decimal,
    /// Seconds between one strategy's exit attempts.
    ///
    /// The pace between a FAK that sold nothing (the venue's synchronous
    /// answer) and the next attempt at the fresh bid. It was a compile-time
    /// constant an operator could not reach, and it is the one wait left on
    /// the intl exit path after Bug #29 — on an 11-tick/18s collapse like
    /// trade 19 (2026-09-01) a 5s pace costs about 3 ticks. Read through
    /// [`DynamicConfig::exit_retry_cooldown_secs_floored`], never directly:
    /// the Control Tower PATCH path does not run the build caps, so the floor
    /// is enforced where the value is used.
    #[serde(default = "default_exit_retry_cooldown_secs")]
    pub exit_retry_cooldown_secs:      u64,
    /// [E113] Seconds before a market's close at which this squadron stops
    /// opening new positions on it. Exits, cancels and take-profits still flow.
    ///
    /// Every venue loop had its own compile-time window (60 s on Kalshi and on
    /// Polymarket International's 15-minute markets, 120 s on Polymarket US,
    /// the profile's entry floor on its hourly markets) and dropped the
    /// entry without a word; a customer whose script was set to enter down to
    /// 45 s before a 15-minute close saw it never fire and nothing said why
    /// (2026-12-02). 0 keeps the venue's default. Read through
    /// [`DynamicConfig::entry_cutoff_secs_or`], never directly: a set value is
    /// floored at `ENTRY_CUTOFF_FLOOR_SECS` where it is used, because the
    /// Control Tower PATCH path does not run the build caps.
    #[serde(default = "default_entry_cutoff_secs")]
    pub entry_cutoff_secs:             u64,
    /// Price floor for the resting ask, as a fraction over avg entry.
    #[serde(default = "default_maker_resting_exit_min_edge_pct")]
    pub maker_resting_exit_min_edge_pct: Decimal,
    /// Ticks to undercut the best ask by when posting the resting exit.
    #[serde(default = "default_maker_resting_exit_ask_improvement_ticks")]
    pub maker_resting_exit_ask_improvement_ticks: i64,
    /// Minimum price change before an existing resting ask is repriced.
    #[serde(default = "default_maker_resting_exit_reprice_threshold")]
    pub maker_resting_exit_reprice_threshold: Decimal,

    // ── Basis Viper ───────────────────────────────────────────────────────────
    pub basis_max_exposure_usdc:  Decimal,
    pub basis_stop_loss_pct:      Decimal,
    pub basis_target_profit_pct:  Decimal,
    #[serde(default = "default_basis_max_entry_price")]
    pub basis_max_entry_price:         Decimal,
    #[serde(default = "default_basis_min_trade_size_usdc")]
    pub basis_min_trade_size_usdc:     Decimal,
    #[serde(default = "default_basis_max_trade_size_usdc")]
    pub basis_max_trade_size_usdc:     Decimal,
    #[serde(default = "default_basis_entry_skew_threshold")]
    pub basis_entry_skew_threshold:    Decimal,
    #[serde(default = "default_basis_skew_collapse_threshold")]
    pub basis_skew_collapse_threshold: Decimal,
    #[serde(default = "default_basis_catastrophic_sl_pct")]
    pub basis_catastrophic_sl_pct:     Decimal,
    #[serde(default = "default_basis_min_secs_to_expiry")]
    pub basis_min_secs_to_expiry:      i64,
    #[serde(default = "default_basis_max_spread_pct")]
    pub basis_max_spread_pct:          Decimal,
    #[serde(default = "default_basis_loss_lockout_count")]
    pub basis_loss_lockout_count:      i64,
    #[serde(default = "default_basis_loss_lockout_secs")]
    pub basis_loss_lockout_secs:       i64,
    #[serde(default = "default_basis_extreme_skew_bypass")]
    pub basis_extreme_skew_bypass:     bool,

    // ── GBoost Viper ──────────────────────────────────────────────────────────
    pub gboost_max_exposure_usdc: Decimal,
    // ── GBoost plan-B model (2026-09-13) ─────────────────────────────────────
    /// USDC per plan-B entry, raised to the venue's 5-share minimum when it buys fewer.
    #[serde(default = "default_gboost_planb_trade_size_usdc")]
    pub gboost_planb_trade_size_usdc: Decimal,
    /// Calibrated P(win) must clear the plan's break-even win rate by this much.
    #[serde(default = "default_gboost_planb_margin")]
    pub gboost_planb_margin: Decimal,
    /// [E120] Extra margin one side must clear on top of `gboost_planb_margin`:
    /// positive on YES, negative on NO (by its absolute value). 0 = off.
    #[serde(default = "default_gboost_planb_side_margin")]
    pub gboost_planb_side_margin: Decimal,
    /// Resting take-profit target, entry-relative (the model's label used 20%).
    #[serde(default = "default_gboost_planb_take_profit_pct")]
    pub gboost_planb_take_profit_pct: Decimal,
    /// Taker stop, entry-relative, marked against the bid (the label used 11%).
    #[serde(default = "default_gboost_planb_stop_loss_pct")]
    pub gboost_planb_stop_loss_pct: Decimal,
    /// Highest price the take-profit may be set to.
    #[serde(default = "default_gboost_planb_tp_ceiling")]
    pub gboost_planb_tp_ceiling: Decimal,
    /// Lowest ask the plan-B model may buy (the band the model was trained on starts at $0.43).
    #[serde(default = "default_gboost_planb_min_ask")]
    pub gboost_planb_min_ask: Decimal,
    /// Highest ask the plan-B model may buy (the trained band ends at $0.75).
    #[serde(default = "default_gboost_planb_max_ask")]
    pub gboost_planb_max_ask: Decimal,
    /// First minute of the hourly window at which the model decides (trained on minutes 5 to 45).
    #[serde(default = "default_gboost_planb_first_minute")]
    pub gboost_planb_first_minute: i64,
    /// Last minute of the hourly window at which the model decides.
    #[serde(default = "default_gboost_planb_last_minute")]
    pub gboost_planb_last_minute: i64,
    /// Whether GBoost rests its take-profit as a post-only ask instead of crossing the bid.
    #[serde(default = "default_gboost_resting_tp_enabled")]
    pub gboost_resting_tp_enabled: bool,
    // In-engine training pipeline (instance-wide; the "GBoost Training" group, read
    // from the global row by `vipers::gboost_planb_train`).
    #[serde(default = "default_gboost_planb_training_enabled")]
    pub gboost_planb_training_enabled: bool,
    #[serde(default = "default_gboost_planb_auto_adopt")]
    pub gboost_planb_auto_adopt: bool,
    #[serde(default = "default_gboost_planb_train_window_days")]
    pub gboost_planb_train_window_days: i64,
    #[serde(default = "default_gboost_planb_holdout_days")]
    pub gboost_planb_holdout_days: i64,
    #[serde(default = "default_gboost_planb_retrain_hours")]
    pub gboost_planb_retrain_hours: i64,
    #[serde(default = "default_gboost_planb_gate_min_trades")]
    pub gboost_planb_gate_min_trades: i64,
    #[serde(default = "default_gboost_planb_gate_min_win_rate")]
    pub gboost_planb_gate_min_win_rate: Decimal,
    #[serde(default = "default_gboost_planb_budget")]
    pub gboost_planb_budget: Decimal,
    /// How a held plan-B position is managed: 0 gates (resting take-profit and
    /// taker stop, the trained plan), 1 hold to settlement, 2 split both arms
    /// per position. Anything else reads as 0. See `vipers::gboost_planb::ExitPosture`.
    #[serde(default = "default_gboost_planb_exit_posture")]
    pub gboost_planb_exit_posture: i64,
    /// Ceiling on capital in plan-B positions whose market has closed and which are
    /// waiting on settlement. Bounds the hold postures, which the main exposure cap
    /// cannot see once a market closes. No effect at posture 0.
    #[serde(default = "default_gboost_planb_held_exposure_usdc")]
    pub gboost_planb_held_exposure_usdc: Decimal,

    /// How many simulated trades the shadow lane must record before this
    /// instance's evidence can release real money, and the win rate that record
    /// must reach. GBoost trades simulated until the model has cleared the
    /// holdout gate AND the record clears this bar with a mean return above
    /// zero. Raising either keeps the viper in the shadow lane longer on the
    /// same evidence. A promoted model whose record's 90% bootstrap lower bound
    /// is not yet above zero trades at the probation size rather than the full
    /// Trade Size.
    #[serde(default = "default_gboost_planb_shadow_min_trades")]
    pub gboost_planb_shadow_min_trades: i64,
    #[serde(default = "default_gboost_planb_shadow_min_win_rate")]
    pub gboost_planb_shadow_min_win_rate: Decimal,
    #[serde(default = "default_gboost_planb_probation_trade_size_usdc")]
    pub gboost_planb_probation_trade_size_usdc: Decimal,

    // ── TrendCapture Viper ────────────────────────────────────────────────────
    #[serde(default = "default_trendcapture_min_trade_size")]
    pub trendcapture_min_trade_size_usdc: Decimal,
    #[serde(default = "default_trendcapture_max_trade_size")]
    pub trendcapture_max_trade_size_usdc: Decimal,
    #[serde(default = "default_trendcapture_max_exposure")]
    pub trendcapture_max_exposure_usdc:   Decimal,
    #[serde(default = "default_trendcapture_stop_loss")]
    pub trendcapture_stop_loss_pct:       Decimal,
    #[serde(default = "default_trendcapture_target_profit")]
    pub trendcapture_target_profit_pct:   Decimal,
    #[serde(default = "default_trendcapture_max_entry_price")]
    pub trendcapture_max_entry_price:     Decimal,
    #[serde(default = "default_trendcapture_min_entry_price")]
    pub trendcapture_min_entry_price:      Decimal,
    #[serde(default = "default_trendcapture_max_entry_ask_sum")]
    pub trendcapture_max_entry_ask_sum:    Decimal,
    #[serde(default = "default_trendcapture_obi_adverse_block")]
    pub trendcapture_obi_adverse_block:    Decimal,
    /// Derivatives Raptor confirmation gate (see `momentum_deriv_gate_enabled`).
    #[serde(default = "default_deriv_gate_enabled")]
    pub trendcapture_deriv_gate_enabled:   bool,
    #[serde(default = "default_deriv_cvd_confirm_margin")]
    pub trendcapture_deriv_cvd_confirm_margin: Decimal,
    #[serde(default = "default_deriv_oi_unwind_block")]
    pub trendcapture_deriv_oi_unwind_block: Decimal,
    #[serde(default = "default_trendcapture_obi_exhaustion_block")]
    pub trendcapture_obi_exhaustion_block: Decimal,
    #[serde(default = "default_trendcapture_max_token_spread_pct")]
    pub trendcapture_max_token_spread_pct: Decimal,
    #[serde(default = "default_trendcapture_reversal_drift_pct")]
    pub trendcapture_reversal_drift_pct:   Decimal,
    #[serde(default = "default_trendcapture_strike_gap_pct")]
    pub trendcapture_strike_gap_pct:       Decimal,
    #[serde(default = "default_trendcapture_take_profit_ceiling")]
    pub trendcapture_take_profit_ceiling:  Decimal,
    #[serde(default = "default_trendcapture_catastrophic_sl_pct")]
    pub trendcapture_catastrophic_sl_pct:  Decimal,
    #[serde(default = "default_trendreversal_mode")]
    pub trendreversal_mode:                bool,

    // ── FairValue Viper (2026-08-05) ──────────────────────────────────────────
    #[serde(default = "default_fairvalue_enable")]
    pub enable_fairvalue:                 bool,
    #[serde(default = "default_fairvalue_trade_size")]
    pub fairvalue_trade_size_usdc:        Decimal,
    #[serde(default = "default_fairvalue_max_exposure")]
    pub fairvalue_max_exposure_usdc:      Decimal,
    #[serde(default = "default_fairvalue_base_edge")]
    pub fairvalue_base_edge:              Decimal,
    /// Prefer the hourly market over the Window/Daily venue for entries — the
    /// daily horizon pins the required edge at its cap, making entries impossible.
    #[serde(default = "default_fairvalue_prefer_hourly")]
    pub fairvalue_prefer_hourly:          bool,
    #[serde(default = "default_fairvalue_min_edge")]
    pub fairvalue_min_edge:               Decimal,
    #[serde(default = "default_fairvalue_min_entry_price")]
    pub fairvalue_min_entry_price:        Decimal,
    #[serde(default = "default_fairvalue_max_entry_price")]
    pub fairvalue_max_entry_price:        Decimal,
    #[serde(default = "default_fairvalue_target_profit")]
    pub fairvalue_target_profit_pct:      Decimal,
    #[serde(default = "default_fairvalue_stop_loss")]
    pub fairvalue_stop_loss_pct:          Decimal,
    /// Fraction of the entry fair value the model may lose before the
    /// model-reversal exit fires. Entry-relative, never an absolute floor.
    #[serde(default = "default_fairvalue_reversal_decay")]
    pub fairvalue_model_reversal_decay_pct: Decimal,
    /// How far fair value may retreat from its entry level before the stop-loss
    /// veto is withdrawn. The veto's arithmetic edge grows as the position
    /// loses, so without this it is strongest exactly when the stop is most
    /// needed. 0 disables the guard.
    #[serde(default = "default_fairvalue_stop_veto_max_model_decay_pct")]
    pub fairvalue_stop_veto_max_model_decay_pct: Decimal,
    /// Forecast horizon at or below which the σ floor stops binding, ramping to
    /// full strength at twice this. Trust an in-sample vol measurement; floor
    /// only what it cannot see.
    #[serde(default = "default_fairvalue_sigma_floor_horizon")]
    pub fairvalue_sigma_floor_horizon_secs: i64,
    /// Full-strength σ floor per √second on FairValue's realized-vol input, before
    /// the horizon ramp. The model prices with max(realized σ, floor), so on a
    /// quiet hour this value, not the market, sets fair value. Raising it pushes
    /// fair toward 0.5 (cheap tails look underpriced); lowering it pushes fair
    /// toward 0/1 (favorites look underpriced). Runtime rather than compile-time
    /// because the profiles disagree on it and an image bakes only one profile's
    /// constants. Values below the absolute backstop are raised to it.
    #[serde(default = "default_fairvalue_min_sigma")]
    pub fairvalue_min_sigma_per_sqrt_sec: Decimal,
    /// Multiplier on realized σ when the position's horizon contains a scheduled
    /// volatility event (`fairvalue_event_times_et`). Trailing σ cannot see an
    /// event that has not happened; at the 09:30 ET open it ran a median 1.49x
    /// low. Can only lower a fair value, so it only removes entries. 1.0 disables.
    #[serde(default = "default_fairvalue_event_sigma_multiplier")]
    pub fairvalue_event_sigma_multiplier: Decimal,
    /// Weekday ET times of scheduled volatility events, "HH:MM" comma-separated.
    #[serde(default = "default_fairvalue_event_times_et")]
    pub fairvalue_event_times_et: String,
    /// Scale realized σ by the hour-of-day profile on hourly markets. Supersedes
    /// the point event where the profile has a cell; falls back to it otherwise.
    #[serde(default = "default_fairvalue_sigma_profile_enabled")]
    pub fairvalue_sigma_profile_enabled: bool,
    /// Fewest weekday observations a profile cell needs before it is trusted.
    #[serde(default = "default_fairvalue_sigma_profile_min_cell_n")]
    pub fairvalue_sigma_profile_min_cell_n: i64,
    /// Days of 1-minute closes the profile is fitted on.
    #[serde(default = "default_fairvalue_sigma_profile_lookback_days")]
    pub fairvalue_sigma_profile_lookback_days: i64,
    /// Seconds a token is locked out after any FairValue exit. Re-entries into a
    /// market the viper has just left were 0-for-4 in prod (2026-08-13/14).
    #[serde(default = "default_fairvalue_post_exit_cooldown")]
    pub fairvalue_post_exit_cooldown_secs: i64,
    /// Seconds before the close inside which FairValue may open a position;
    /// 0 means no restriction. The E80 late-window rule: entries in the last
    /// 15 minutes carried the balanced profile's whole net, earlier ones lost.
    #[serde(default = "default_fairvalue_entry_window_secs")]
    pub fairvalue_entry_window_secs: i64,
    /// Stop-outs allowed on one market before the breaker bars further entries.
    #[serde(default = "default_fairvalue_max_stop_losses")]
    pub fairvalue_max_stop_losses_per_market: u32,
    /// Multiple of the model's own short-horizon noise the edge must clear.
    /// 0 disables the gate.
    #[serde(default = "default_fairvalue_edge_noise_multiple")]
    pub fairvalue_edge_noise_multiple:    Decimal,
    /// Multiple of the *entry* edge requirement the model must still show, at the
    /// live ask, for a losing position to veto its own (non-catastrophic) stop
    /// loss. Higher ⇒ stricter ⇒ the stop fires more readily. 0 disables the
    /// veto and restores a price-only stop.
    ///
    /// The stop was noise-blind while the entry gate was not: on 2026-08-15 a NO
    /// position entered at $0.50 with edge +0.178 (req 0.145) stopped out at
    /// $0.44 — six cents, or 1.4× the model's own 120s noise — with 3,800s left
    /// to run. At that moment the model still read edge +0.145 vs req 0.140, and
    /// the contract settled at $1.00. Realised −$0.48 against +$2.46 available.
    #[serde(default = "default_fairvalue_stop_model_confirm")]
    pub fairvalue_stop_model_confirm_frac: Decimal,
    /// Manage an entry whose take-profit is unreachable (entry × (1 + TP) ≥ $1)
    /// as a settlement snipe: no percentage stop, sell only when the fee-net
    /// bid is worth at least the model's settlement value; catastrophic floor
    /// and endgame bail-out kept. Off restores the percentage stop everywhere.
    #[serde(default = "default_fairvalue_settle_snipe_hold")]
    pub fairvalue_settle_snipe_hold:      bool,
    /// Take profit with a resting post-only ask at entry × (1 + TP) instead of
    /// a taker FAK at the bid. Lifted only when the market runs through the
    /// price the viper would have sold at anyway, so it carries none of the
    /// adverse selection of a resting bid; every stop still crosses and pulls
    /// the ask first. Off restores the taker take-profit.
    #[serde(default = "default_fairvalue_resting_tp_enabled")]
    pub fairvalue_resting_tp_enabled:     bool,

    // ── FairValue: settlement hold vs. exit ──────────────────────────────────
    // These five decide whether a position rides into settlement or is closed
    // before it. They govern real money, not internals, so they are operator
    // knobs rather than compile-time constants.
    /// How long before expiry a confident position may decline its take-profit
    /// and collect $1.00 at settlement instead, paying no exit fee. Longer
    /// means more positions held to settlement.
    #[serde(default = "default_fairvalue_settle_hold_secs")]
    pub fairvalue_settle_hold_secs:       i64,
    /// Model probability required to take that settlement hold. Lower means
    /// less certainty is demanded before giving up a bankable take-profit.
    #[serde(default = "default_fairvalue_settle_hold_min_prob")]
    pub fairvalue_settle_hold_min_prob:   Decimal,
    /// How long before expiry a fading side is dumped rather than gambled on
    /// settlement.
    #[serde(default = "default_fairvalue_bail_secs")]
    pub fairvalue_bail_secs:              i64,
    /// Model probability below which that endgame bail-out fires.
    #[serde(default = "default_fairvalue_bail_prob")]
    pub fairvalue_bail_prob:              Decimal,
    /// Bid below which a position is treated as unexitable and no sell is
    /// attempted. Raising this is a hold decision disguised as an exit-
    /// eligibility floor: it widens the band in which a collapsed position
    /// stops being sellable and therefore rides to settlement instead.
    #[serde(default = "default_fairvalue_min_exit_bid")]
    pub fairvalue_min_exit_bid:           Decimal,
    /// Record, for every position the percentage stop closes, what holding it
    /// to settlement would have returned. Observe-only: a row opens when a stop
    /// fill is booked and is scored at the venue's resolution; the live stop is
    /// untouched. See `vipers::fairvalue_impl::stop_counterfactual`.
    #[serde(default = "default_fairvalue_stop_counterfactual_record")]
    pub fairvalue_stop_counterfactual_record: bool,

    // ── Convergence Viper ─────────────────────────────────────────────────────
    #[serde(default = "default_convergence_enable")]
    pub enable_convergence:               bool,
    #[serde(default = "default_convergence_position_size")]
    pub convergence_position_size_usdc:   Decimal,
    #[serde(default = "default_convergence_max_exposure")]
    pub convergence_max_exposure_usdc:    Decimal,
    #[serde(default = "default_convergence_stop_loss")]
    pub convergence_stop_loss_pct:        Decimal,
    #[serde(default = "default_convergence_target_profit")]
    pub convergence_target_profit_pct:    Decimal,
    #[serde(default = "default_convergence_max_entry_price")]
    pub convergence_max_entry_price:      Decimal,
    #[serde(default = "default_convergence_min_entry_price")]
    pub convergence_min_entry_price:      Decimal,
    #[serde(default = "default_convergence_pulse_threshold")]
    pub convergence_pulse_threshold:      Decimal,
    #[serde(default = "default_convergence_coherence_min")]
    pub convergence_coherence_min:        Decimal,
    #[serde(default = "default_convergence_cvd_confirm_margin")]
    pub convergence_cvd_confirm_margin:   Decimal,
    #[serde(default = "default_convergence_max_token_spread_pct")]
    pub convergence_max_token_spread_pct: Decimal,
    #[serde(default = "default_convergence_obi_adverse_block")]
    pub convergence_obi_adverse_block:    Decimal,
    /// Deadband below which a drift leg counts as neutral in the 10m-vs-60m
    /// coherence check. Both legs must clear it before an opposition vetoes entry.
    #[serde(default = "default_convergence_drift_coherence_deadband_pct")]
    pub convergence_drift_coherence_deadband_pct: Decimal,
    /// Deadband beyond which 5s oracle velocity running against the intended side
    /// vetoes entry. Zero velocity never vetoes — this is opposition, not confirmation.
    #[serde(default = "default_convergence_velocity_opposition_pct")]
    pub convergence_velocity_opposition_pct: Decimal,
    #[serde(default = "default_convergence_skip_band_low")]
    pub convergence_skip_band_low:        Decimal,
    #[serde(default = "default_convergence_skip_band_high")]
    pub convergence_skip_band_high:       Decimal,
    /// Largest share of the take-profit target the round-trip taker fee may
    /// consume before an entry is refused. At the shipped targets this refuses
    /// the whole entry band on a fee venue; inert where no taker fee is charged.
    #[serde(default = "default_convergence_max_fee_to_target_ratio")]
    pub convergence_max_fee_to_target_ratio: Decimal,
    /// Multiple of the taker fee the take-profit must clear: the round trip
    /// for the FAK take-profit, the entry leg alone for the resting ask.
    #[serde(default = "default_convergence_tp_fee_margin_mult")]
    pub convergence_tp_fee_margin_mult:   Decimal,
    /// Take profit with a resting post-only ask at the target instead of a
    /// taker FAK at the bid. Stops and the Decay exit still cross.
    #[serde(default = "default_convergence_resting_tp_enabled")]
    pub convergence_resting_tp_enabled:   bool,
    /// [E137 S] Record the observe-only shadow ledger (never trades).
    #[serde(default = "default_convergence_shadow_enabled")]
    pub convergence_shadow_enabled:       bool,

    // ── Raptor polling ────────────────────────────────────────────────────────
    // Cadence for the two credentialed, budget-metered Raptors. These are live
    // knobs rather than constants because the right value depends on the API
    // plan the operator bought, which the build cannot know: the compile-time
    // defaults are sized for each provider's FREE tier, and a paid plan wants a
    // much faster poll. Changing either takes effect on the next cycle — the
    // raptor loops select on this channel, so they do not sit out the remainder
    // of an old, long sleep before adopting a new value.
    //
    // The floors in `config_schema.rs` matter: these drive outbound request
    // rates against third-party rate limits, and the LLM autonomy tiers can move
    // config, so an unclamped value risks a provider ban rather than a bad fill.
    /// Entry veto on order-book imbalance for the side FairValue is buying.
    /// OBI = (bid_depth − ask_depth)/total on that token; below this, the book
    /// is too offer-heavy to exit without giving back far more than the stop.
    /// See FAIRVALUE_OBI_ADVERSE_BLOCK for the incident that motivated it.
    #[serde(default = "default_fairvalue_obi_adverse_block")]
    pub fairvalue_obi_adverse_block:      Decimal,
    /// Seconds the entry side's OBI must stay clear of the block before an
    /// entry is admitted. The block is a single 50ms sample; at the touch it
    /// is one or two orders wide and flickers. Zero restores the instant gate.
    #[serde(default = "default_fairvalue_obi_clear_secs")]
    pub fairvalue_obi_clear_secs:         u64,


    // ── Raptor feed selectors ─────────────────────────────────────────────────
    // Free-text provider identifiers. Unlike every numeric knob above these
    // cannot be range-clamped — the set of valid values is defined by the
    // upstream API, not by DRADIS — so a wrong value is accepted here and
    // rejected (or silently ignored) by the provider. The Setup UI warns about
    // that; getting the identifier right is the operator's responsibility.
    /// Comma-separated bookmaker regions for the odds query: `us`, `us2`, `uk`,
    /// `eu`, `au`.
    #[serde(default = "default_sports_odds_regions")]
    pub sports_odds_regions:              String,
    /// Record sportsbook consensus against Polymarket prices for matched sports
    /// moneylines (no trading). While on, it owns The Odds API budget and the
    /// Sports Raptor stops polling.
    #[serde(default = "default_sports_ledger_enabled")]
    pub sports_ledger_enabled:            bool,
    /// Let FairValue price a sports moneyline from the bookmaker consensus.
    /// Off by default: the favorite-side hypothesis is pre-registered and
    /// unfinished, and a pass licenses a sized trial rather than
    /// consensus-as-fair on every sports market.
    #[serde(default = "default_enable_sports_fairvalue")]
    pub enable_sports_fairvalue:          bool,
    /// Smallest consensus-minus-ask edge a sports FairValue entry needs.
    #[serde(default = "default_sports_fairvalue_min_edge")]
    pub sports_fairvalue_min_edge:        Decimal,
    /// A board line older than this is not acted on, by any consumer.
    #[serde(default = "default_sports_line_max_age_secs")]
    pub sports_line_max_age_secs:         i64,
    /// Fewest bookmakers behind a consensus a consumer will act on.
    #[serde(default = "default_sports_line_min_books")]
    pub sports_line_min_books:            i64,
    /// Maker will not quote a game whose books disagree by more than this.
    #[serde(default = "default_sports_maker_max_dispersion")]
    pub sports_maker_max_dispersion:      Decimal,
    /// Smallest consensus a sports FairValue entry will buy: the pre-registered
    /// hypothesis is favorite-side only and the longshot side is its negative
    /// control. Below 0.55 leaves that scope entirely.
    #[serde(default = "default_sports_fairvalue_min_consensus")]
    pub sports_fairvalue_min_consensus:   Decimal,

    // ── Bookline Viper (sports, maker-first, ghost-only) ──────────────────────
    // A resting post-only bid under the bookmaker consensus, held to fee-free
    // settlement. Ships off: Phase 2 is gated on the ghost record.
    #[serde(default = "default_bookline_enabled")]
    pub bookline_enabled: bool,
    #[serde(default = "default_bookline_base_edge")]
    pub bookline_base_edge: Decimal,
    #[serde(default = "default_bookline_min_edge")]
    pub bookline_min_edge: Decimal,
    #[serde(default = "default_bookline_edge_taper_secs")]
    pub bookline_edge_taper_secs: i64,
    #[serde(default = "default_bookline_drift_mult")]
    pub bookline_drift_mult: Decimal,
    #[serde(default = "default_bookline_min_consensus")]
    pub bookline_min_consensus: Decimal,
    #[serde(default = "default_bookline_min_books")]
    pub bookline_min_books: i64,
    #[serde(default = "default_bookline_max_dispersion")]
    pub bookline_max_dispersion: Decimal,
    #[serde(default = "default_bookline_max_feed_age_secs")]
    pub bookline_max_feed_age_secs: i64,
    /// Staleness that withdraws an ALREADY-RESTING bid, as opposed to the one above
    /// that refuses to place a new one. Read through `bookline_pull_feed_age()`,
    /// which will not let it sit below the entry bar.
    #[serde(default = "default_bookline_pull_feed_age_secs")]
    pub bookline_pull_feed_age_secs: i64,
    #[serde(default = "default_bookline_pull_on_adverse_drift")]
    pub bookline_pull_on_adverse_drift: Decimal,
    #[serde(default = "default_bookline_pull_before_start_secs")]
    pub bookline_pull_before_start_secs: i64,
    #[serde(default = "default_bookline_trade_size_usdc")]
    pub bookline_trade_size_usdc: Decimal,
    #[serde(default = "default_bookline_max_exposure_usdc")]
    pub bookline_max_exposure_usdc: Decimal,

    // ── Anchor Viper (hourly crypto, market-anchored gamma) ───────────────────
    // The level from the market, the move from the feed; taker at the ask, held
    // to settlement, through the dispatcher like every other viper. Ships off.
    // See `vipers::anchor_impl`.
    #[serde(default = "default_anchor_enabled")]
    pub anchor_enabled: bool,
    #[serde(default = "default_anchor_contracts")]
    pub anchor_contracts: Decimal,
    #[serde(default = "default_anchor_max_exposure_usdc")]
    pub anchor_max_exposure_usdc: Decimal,
    #[serde(default = "default_anchor_min_edge")]
    pub anchor_min_edge: Decimal,
    #[serde(default = "default_anchor_max_z")]
    pub anchor_max_z: Decimal,
    #[serde(default = "default_anchor_min_z")]
    pub anchor_min_z: Decimal,
    #[serde(default = "default_anchor_max_basis_sigmas")]
    pub anchor_max_basis_sigmas: Decimal,
    #[serde(default = "default_anchor_min_entry_price")]
    pub anchor_min_entry_price: Decimal,
    #[serde(default = "default_anchor_max_entry_price")]
    pub anchor_max_entry_price: Decimal,
    #[serde(default = "default_anchor_min_secs_to_close")]
    pub anchor_min_secs_to_close: i64,
    #[serde(default = "default_anchor_max_secs_to_close")]
    pub anchor_max_secs_to_close: i64,
    #[serde(default = "default_anchor_min_age_secs")]
    pub anchor_min_age_secs: i64,
    #[serde(default = "default_anchor_max_age_secs")]
    pub anchor_max_age_secs: i64,
    #[serde(default = "default_anchor_min_samples")]
    pub anchor_min_samples: i64,
    #[serde(default = "default_anchor_min_span_secs")]
    pub anchor_min_span_secs: i64,
    #[serde(default = "default_anchor_obi_adverse_block")]
    pub anchor_obi_adverse_block: Decimal,
    /// The regime gate: trailing-hour realized vol, annualized, above which the
    /// viper holds. See `config::ANCHOR_MAX_VOL_ANNUALIZED`.
    #[serde(default = "default_anchor_max_vol_annualized")]
    pub anchor_max_vol_annualized: Decimal,
    /// [E108] The drift gate, off at zero: the hour's move, as a fraction of
    /// spot, beyond which the side it ran against is not bought. See
    /// `config::ANCHOR_MAX_ADVERSE_DRIFT_PCT`.
    #[serde(default = "default_anchor_max_adverse_drift_pct")]
    pub anchor_max_adverse_drift_pct: Decimal,
    /// [E126] Seconds the picked side must clear every entry gate on consecutive
    /// ticks before it is bought; 0 is off. See `config::ANCHOR_ENTRY_DWELL_SECS`.
    #[serde(default = "default_anchor_entry_dwell_secs")]
    pub anchor_entry_dwell_secs: i64,
    /// [E149] Record the entries Anchor would buy on its own ledger and send no
    /// order. Off by default; exits of a position already held still go out.
    #[serde(default)]
    pub anchor_record_only: bool,
    /// [E151] Buy the favorite late in the hour instead of the model's cheap
    /// side. Off by default; see `anchor_impl::favorite_side`.
    #[serde(default)]
    pub anchor_favorite_mode: bool,
    /// Lowest ask the favorite rule buys.
    #[serde(default = "default_anchor_favorite_min_price")]
    pub anchor_favorite_min_price: Decimal,
    /// Asks at or above this are refused by the favorite rule.
    #[serde(default = "default_anchor_favorite_max_price")]
    pub anchor_favorite_max_price: Decimal,
    /// Minutes before the close at which the favorite rule buys.
    #[serde(default = "default_anchor_favorite_minutes_left")]
    pub anchor_favorite_minutes_left: i64,
    /// The exit dial: off holds every fill to settlement; on sells a held
    /// position at the bid when a trigger fires in profit. See
    /// `config::ANCHOR_EXIT_ENABLED`.
    #[serde(default = "default_anchor_exit_enabled")]
    pub anchor_exit_enabled: bool,
    #[serde(default = "default_anchor_take_profit_pct")]
    pub anchor_take_profit_pct: Decimal,
    #[serde(default = "default_anchor_exit_fair_edge")]
    pub anchor_exit_fair_edge: Decimal,

    // ── [E132] Closing Sniper (15-minute crypto, hold to settlement by default) 
    // See `vipers::sniper_impl` and `config::ENABLE_SNIPER_TRADING`.
    /// Off when a stored row predates the viper; on in a fresh install's defaults.
    #[serde(default)]
    pub sniper_enabled: bool,
    #[serde(default = "default_sniper_contracts")]
    pub sniper_contracts: Decimal,
    #[serde(default = "default_sniper_max_exposure_usdc")]
    pub sniper_max_exposure_usdc: Decimal,
    #[serde(default = "default_sniper_min_ask")]
    pub sniper_min_ask: Decimal,
    #[serde(default = "default_sniper_max_ask")]
    pub sniper_max_ask: Decimal,
    #[serde(default = "default_sniper_hold_floor")]
    pub sniper_hold_floor: Decimal,
    #[serde(default = "default_sniper_hold_secs")]
    pub sniper_hold_secs: i64,
    #[serde(default = "default_sniper_window_secs")]
    pub sniper_window_secs: i64,
    /// [E135] Minimum strike distance in expected moves; 0 is off.
    #[serde(default)]
    pub sniper_min_z: Decimal,
    /// [E140] Measure it by the larger of the last hour's and the last ten
    /// minutes' volatility instead of the last hour's alone.
    #[serde(default)]
    pub sniper_z_recent_vol: bool,
    /// Seconds the distance must have held at or above the minimum before a buy;
    /// does nothing while the minimum is 0.
    #[serde(default = "default_sniper_z_hold_secs")]
    pub sniper_z_hold_secs: i64,
    /// Sell when the oracle crosses the strike against the position; off holds
    /// every position to settlement.
    #[serde(default)]
    pub sniper_exit_on_cross: bool,

    // ── Helm: the operator's own position ───────────────────────────────────
    /// Kill switch for the path that spends: off freezes every Helm squadron at
    /// "intent acknowledged". The intents themselves are untouched.
    #[serde(default = "default_helm_enabled")]
    pub helm_enabled: bool,
    /// May Helm place REAL orders? Ships off; simulated squadrons ignore it.
    #[serde(default = "default_helm_live_enabled")]
    pub helm_live_enabled: bool,
    /// [E86] Settings of the operator's scripted vipers, by script name
    /// (`vipers::scripted`). One generic entry per script instead of a field
    /// per viper: a script the operator writes after the build has no field.
    /// Missing entries mean the defaults (on, paper, the manifest's cap and
    /// parameter defaults), so the risk profiles need no change.
    #[serde(default)]
    pub custom_vipers: std::collections::BTreeMap<String, CustomViperConfig>,
    /// [E102a] This squadron opens nothing until the operator arms it from
    /// its card: every viper still evaluates (and paper scripts still paper),
    /// but no entry or quote is sent; exits always run. Set when a squadron is
    /// first created for an underlying other than the instance's primary one,
    /// so a new squadron never trades on settings it inherited from the global
    /// row (the [B84] failure). Per squadron only: a global patch naming it is
    /// refused, so a Setup or profile change can never arm or hold squadrons.
    #[serde(default)]
    pub squadron_held: bool,
    /// [E102 review] Set once this squadron row has been through the held
    /// rule (seeded held, or held at its first multi-underlying start). A row
    /// for a non-primary underlying without it predates E102 (e.g. an
    /// `eth-open` row a pre-1.5.8 rotation hop created with real-money vipers
    /// on) and is held once at startup; the operator's later Arm sticks.
    #[serde(default)]
    pub held_reviewed: bool,
    /// Ceiling on total Helm notional across every Helm squadron (shared session).
    #[serde(default = "default_helm_max_exposure_usdc")]
    pub helm_max_exposure_usdc: Decimal,
    /// Most open (non-terminal) intents across every Helm squadron at once.
    #[serde(default = "default_helm_max_open_intents")]
    pub helm_max_open_intents: usize,
    /// Does a fee-dominated verdict refuse the entry, or only record itself?
    #[serde(default = "default_helm_fee_verdict_enforce")]
    pub helm_fee_verdict_enforce: bool,
    /// Most of a stated profit target that venue fees may eat.
    #[serde(default = "default_helm_fee_max_ratio")]
    pub helm_fee_max_ratio: Decimal,
    /// Most of notional the round trip may cost when the posture names no
    /// price target, where there is no target to take a ratio of.
    #[serde(default = "default_helm_fee_max_notional_pct")]
    pub helm_fee_max_notional_pct: Decimal,
    /// Seconds a working entry may go unfilled before the intent is closed as missed.
    #[serde(default = "default_helm_entry_window_secs")]
    pub helm_entry_window_secs: i64,
    /// No Helm entry inside this many seconds of the market's close.
    #[serde(default = "default_helm_min_secs_to_close")]
    pub helm_min_secs_to_close: i64,
    /// Hard timeout on the one-shot critique; past it the intent records
    /// `unavailable` and acknowledgement proceeds.
    #[serde(default = "default_helm_critique_timeout_secs")]
    pub helm_critique_timeout_secs: u64,
    /// Resolved intents before a calibration figure may be shown.
    #[serde(default = "default_helm_calibration_min_resolved")]
    pub helm_calibration_min_resolved: usize,
    #[serde(default = "default_bookline_max_open_markets")]
    pub bookline_max_open_markets: usize,
    #[serde(default = "default_bookline_resting_tp_edge")]
    pub bookline_resting_tp_edge: Decimal,
    /// Bookline's board lane: the same rule run off the sports ledger's own
    /// snapshots against every pre-game market on the board, not only the one the
    /// sports squadron holds. Global, because it runs in one task per instance off
    /// the ledger and reads Bookline's parameters from the global row.
    #[serde(default = "default_bookline_board_lane_enabled")]
    pub bookline_board_lane_enabled: bool,
    /// Sanity bound on the board lane's simultaneous simulated markets.
    #[serde(default = "default_bookline_board_max_open_markets")]
    pub bookline_board_max_open_markets: usize,
    /// The board lane's own copy of each Bookline parameter that decides a quote,
    /// a pull or a fill. The lane runs off the GLOBAL row and the Bookline card
    /// patches a SQUADRON row, so the squadron lane's values never reach it; these
    /// are the only path by which an operator can tune it at all. They start at
    /// the same compile-time defaults as the squadron lane's (`config::BOOKLINE_*`,
    /// so a risk profile seeds both alike) and diverge only when the operator
    /// moves them, which is the lane's purpose: try a setting against the whole
    /// board before carrying it to the squadron.
    #[serde(default = "default_bookline_board_base_edge")]
    pub bookline_board_base_edge: Decimal,
    #[serde(default = "default_bookline_board_min_edge")]
    pub bookline_board_min_edge: Decimal,
    #[serde(default = "default_bookline_board_edge_taper_secs")]
    pub bookline_board_edge_taper_secs: i64,
    #[serde(default = "default_bookline_board_drift_mult")]
    pub bookline_board_drift_mult: Decimal,
    #[serde(default = "default_bookline_board_min_consensus")]
    pub bookline_board_min_consensus: Decimal,
    #[serde(default = "default_bookline_board_min_books")]
    pub bookline_board_min_books: i64,
    #[serde(default = "default_bookline_board_max_dispersion")]
    pub bookline_board_max_dispersion: Decimal,
    #[serde(default = "default_bookline_board_max_feed_age_secs")]
    pub bookline_board_max_feed_age_secs: i64,
    #[serde(default = "default_bookline_board_pull_feed_age_secs")]
    pub bookline_board_pull_feed_age_secs: i64,
    #[serde(default = "default_bookline_board_pull_on_adverse_drift")]
    pub bookline_board_pull_on_adverse_drift: Decimal,
    #[serde(default = "default_bookline_board_pull_before_start_secs")]
    pub bookline_board_pull_before_start_secs: i64,
    /// Widest book disagreement a sports FairValue entry will accept.
    #[serde(default = "default_sports_fairvalue_max_dispersion")]
    pub sports_fairvalue_max_dispersion:  Decimal,
    /// Hold a sports position to settlement instead of stopping it out on
    /// price; the catastrophic floor stays armed.
    #[serde(default = "default_sports_fairvalue_settle_hold")]
    pub sports_fairvalue_settle_hold:     bool,
    /// Keep the catastrophic floor armed on a sports position. The
    /// pre-registered return has no stop at all, so a run measuring exactly
    /// that hypothesis can disarm even this.
    #[serde(default = "default_sports_fairvalue_catastrophic")]
    pub sports_fairvalue_catastrophic_armed: bool,
    /// `code=sport_key` pairs: Polymarket league code (Gamma /sports) to The Odds API sport key.
    #[serde(default = "default_sports_ledger_leagues")]
    pub sports_ledger_leagues:            String,
    /// Snapshot times in minutes relative to each game's start, e.g. `-120,-10`.
    #[serde(default = "default_sports_ledger_offsets")]
    pub sports_ledger_snapshot_offsets_mins: String,
    /// Odds API credits the ledger never spends into.
    #[serde(default = "default_sports_ledger_credit_reserve")]
    pub sports_ledger_credit_reserve:     i64,
    /// Day of the month (UTC) the Odds API quota resets.
    #[serde(default = "default_sports_ledger_quota_reset_day")]
    pub sports_ledger_quota_reset_day:    u32,
}

impl Default for DynamicConfig {
    /// Seeds all values from the compile-time defaults in config.rs.
    /// This is the definitive single source of truth for initial values —
    /// the SQLite row is only authoritative once the user has changed something.
    fn default() -> Self {
        Self {
            // GHOST_MODE_DEFAULT, not GHOST_MODE: this seeds a fresh install only.
            ghost_mode: config::GHOST_MODE_DEFAULT,
            intl_taker_fee_rate: config::INTL_TAKER_FEE_RATE,
            autoscale_enabled: default_autoscale_enabled(),
            autoscale_min_trades: default_autoscale_min_trades(),
            autoscale_lookback_trades: default_autoscale_lookback_trades(),
            autoscale_full_scale_return: default_autoscale_full_scale_return(),
            autoscale_max_multiplier: default_autoscale_max_multiplier(),
            autoscale_min_multiplier: default_autoscale_min_multiplier(),
            autoscale_max_order_usdc: default_autoscale_max_order_usdc(),
            us_taker_fee_rate: config::US_TAKER_FEE_RATE,

            enable_arbitrage:     config::ENABLE_ARBITRAGE_TRADING,
            enable_time_decay:    config::ENABLE_TIME_DECAY_TRADING,
            enable_momentum:      config::ENABLE_MOMENTUM_TRADING,
            enable_maker:         config::ENABLE_MAKER_TRADING,
            enable_basis:         config::ENABLE_BASIS_TRADING,
            enable_gboost:        config::ENABLE_GBOOST_TRADING,
            enable_trendcapture:  config::ENABLE_TRENDCAPTURE_TRADING,

            arbitrage_position_size_usdc: config::ARBITRAGE_POSITION_SIZE_USDC,
            arbitrage_max_exposure_usdc:  config::ARBITRAGE_MAX_EXPOSURE_USDC,
            arbitrage_profit_threshold:   config::ARBITRAGE_PROFIT_THRESHOLD,
            arbitrage_max_fill_gap:       config::ARBITRAGE_MAX_FILL_GAP,
            arbitrage_max_leg_price:      config::ARBITRAGE_MAX_LEG_PRICE,
            arbitrage_max_leg_obi:        config::ARBITRAGE_MAX_LEG_OBI,
            arbitrage_max_obi_asymmetry:  config::ARBITRAGE_MAX_OBI_ASYMMETRY,
            arbitrage_min_leg_conviction: config::ARBITRAGE_MIN_LEG_CONVICTION,
            arb_fak_rehedge_buffer:       config::ARB_FAK_REHEDGE_BUFFER,
            arb_settle_grace_secs:        config::ARB_SETTLE_GRACE_SECS,
            arb_max_rescue_cost:          config::ARB_MAX_RESCUE_COST,

            time_decay_position_size_usdc:  config::TIME_DECAY_POSITION_SIZE_USDC,
            time_decay_max_exposure_usdc:   config::TIME_DECAY_MAX_EXPOSURE_USDC,
            time_decay_stop_loss_pct:       config::TIME_DECAY_STOP_LOSS_PERCENT,
            time_decay_max_entry_price:     config::TIME_DECAY_MAX_ENTRY_PRICE,
            time_decay_min_entry_price:     config::TIME_DECAY_MIN_ENTRY_PRICE,
            time_decay_obi_adverse_block:   config::TIME_DECAY_OBI_ADVERSE_BLOCK,
            time_decay_convergence_exit_bid: config::TIME_DECAY_CONVERGENCE_EXIT_BID,
            time_decay_min_secs_to_expiry:  config::TIME_DECAY_MIN_SECS_TO_EXPIRY,
            time_decay_max_secs_to_expiry:  config::TIME_DECAY_MAX_SECS_TO_EXPIRY,
            min_time_decay_net_profit:      config::MIN_TIME_DECAY_NET_PROFIT,
            time_decay_max_fast_velocity_pct:      config::TIME_DECAY_MAX_FAST_VELOCITY_PCT,
            time_decay_max_slow_drift_pct:         config::TIME_DECAY_MAX_SLOW_DRIFT_PCT,
            time_decay_iv_stop_tighten_multiplier: config::TIME_DECAY_IV_STOP_TIGHTEN_MULTIPLIER,
            time_decay_min_hold_secs:              config::TIME_DECAY_MIN_HOLD_SECS,
            time_decay_lone_leg_stop_pct:          config::TIME_DECAY_LONE_LEG_STOP_LOSS_PERCENT,
            time_decay_lone_leg_stop_spread_mult:  config::TIME_DECAY_LONE_LEG_STOP_SPREAD_MULT,
            time_decay_gate_dwell_secs:            config::TIME_DECAY_GATE_DWELL_SECS,
            time_decay_max_net_theta:              config::TIME_DECAY_MAX_NET_THETA,

            momentum_min_trade_size_usdc:  config::MOMENTUM_MIN_TRADE_SIZE_USDC,
            momentum_max_trade_size_usdc:  config::MOMENTUM_MAX_TRADE_SIZE_USDC,
            momentum_stop_loss_pct:        config::MOMENTUM_STOP_LOSS_PERCENT,
            momentum_target_profit_pct:    config::MOMENTUM_TARGET_PROFIT_PERCENT,
            momentum_max_exposure_usdc:    config::MOMENTUM_MAX_EXPOSURE_USDC,
            momentum_max_entry_price:      config::MAX_MOMENTUM_ENTRY_PRICE,
            momentum_min_entry_price:      config::MOMENTUM_MIN_ENTRY_PRICE,
            momentum_crossing_max_entry_price: config::MAX_MOMENTUM_CROSSING_ENTRY_PRICE,
            momentum_threshold_pct:        config::MOMENTUM_THRESHOLD_PCT,
            momentum_max_entry_ask_sum:    config::MOMENTUM_MAX_ENTRY_ASK_SUM,
            momentum_obi_adverse_block:    config::MOMENTUM_OBI_ADVERSE_BLOCK,
            momentum_obi_exhaustion_block: config::MOMENTUM_OBI_EXHAUSTION_BLOCK,
            momentum_deriv_gate_enabled:       config::DERIV_GATE_ENABLED,
            momentum_deriv_cvd_confirm_margin: config::DERIV_CVD_CONFIRM_MARGIN,
            momentum_deriv_oi_unwind_block:    config::DERIV_OI_UNWIND_BLOCK,
            momentum_take_profit_ceiling:  config::MOMENTUM_TAKE_PROFIT_CEILING,
            momentum_catastrophic_sl_pct:  config::MOMENTUM_CATASTROPHIC_SL_PCT,
            momentum_min_secs_to_expiry_for_entry: config::MOMENTUM_MIN_SECS_TO_EXPIRY_FOR_ENTRY,
            momentum_window_open_warmup_secs: config::MOMENTUM_WINDOW_OPEN_WARMUP_SECS,
            momentum_event_times_et:          config::MOMENTUM_EVENT_TIMES_ET.to_string(),
            momentum_event_blackout_before_secs: config::MOMENTUM_EVENT_BLACKOUT_BEFORE_SECS,
            momentum_event_blackout_after_secs:  config::MOMENTUM_EVENT_BLACKOUT_AFTER_SECS,
            momentum_obi_exhaust_max_adverse_pct: config::MOMENTUM_OBI_EXHAUST_MAX_ADVERSE_PCT,
            momentum_obi_exhaust_min_hold_secs:   config::MOMENTUM_OBI_EXHAUST_MIN_HOLD_SECS,
            momentum_obi_exhaust_persist_secs:    config::MOMENTUM_OBI_EXHAUST_PERSIST_SECS,
            momentum_tp_fee_margin_mult:          config::MOMENTUM_TP_FEE_MARGIN_MULT,
            momentum_max_fee_to_target_ratio:     config::MOMENTUM_MAX_FEE_TO_TARGET_RATIO,
            momentum_max_break_even_win_rate:     config::MOMENTUM_MAX_BREAK_EVEN_WIN_RATE,
            momentum_break_even_gate_enforce:     config::MOMENTUM_BREAK_EVEN_GATE_ENFORCE,
            momentum_reversal_ratio:              config::MOMENTUM_REVERSAL_RATIO,
            momentum_reversal_min_hold_secs:      config::MOMENTUM_MIN_HOLD_SECS_BEFORE_REVERSAL,
            momentum_reversal_persist_secs:       config::MOMENTUM_REVERSAL_PERSIST_SECS,
            momentum_resting_tp_enabled:          config::MOMENTUM_RESTING_TP_ENABLED,
            momentum_catastrophic_persist_secs:   config::MOMENTUM_CATASTROPHIC_PERSIST_SECS,
            momentum_catastrophic_grace_secs:     config::MOMENTUM_CATASTROPHIC_GRACE_SECS,
            momentum_scaled_sizing_enabled:       config::ENABLE_KELLY_SIZING,
            gboost_planb_exit_posture:            config::GBOOST_PLANB_EXIT_POSTURE,
            gboost_planb_held_exposure_usdc:      config::GBOOST_PLANB_HELD_EXPOSURE_USDC,
            gboost_planb_shadow_min_trades:       config::GBOOST_PLANB_SHADOW_MIN_TRADES,
            gboost_planb_shadow_min_win_rate:     config::GBOOST_PLANB_SHADOW_MIN_WIN_RATE,
            gboost_planb_probation_trade_size_usdc: config::GBOOST_PLANB_PROBATION_TRADE_SIZE_USDC,
            momentum_decay_exit_fraction:         config::MOMENTUM_DECAY_EXIT_FRACTION,
            momentum_decay_fee_margin_mult:       config::MOMENTUM_DECAY_FEE_MARGIN_MULT,

            maker_max_entry_price:    config::MAKER_MAX_ENTRY_PRICE,
            maker_min_entry_price:    config::MAKER_MIN_ENTRY_PRICE,
            maker_stop_loss_pct:      config::MAKER_STOP_LOSS_PERCENT,
            maker_target_profit_pct:  config::MAKER_TARGET_PROFIT_PERCENT,
            maker_tp_fee_margin_mult: config::MAKER_TP_FEE_MARGIN_MULT,
            maker_max_exposure_usdc:  config::MAKER_MAX_EXPOSURE_USDC,
            maker_quote_size_usdc:    config::MAKER_QUOTE_SIZE_USDC,
            deploy_max_days_to_close:      config::DEPLOY_MAX_DAYS_TO_CLOSE,
            auto_deploy_politics:          config::AUTO_DEPLOY_POLITICS,
            squadron_retire_linger_secs:   config::SQUADRON_RETIRE_LINGER_SECS,
            // [E132] A fresh install flies the 15-minute market when the Closing
            // Sniper ships on, so a new operator's sniper has a market to watch.
            ultra_short_market_enabled:    config::ENABLE_SNIPER_TRADING,
            max_daily_drawdown_usdc:       Decimal::ZERO,
            external_orders_enabled:       false,
            external_max_order_usdc:       default_external_max_order_usdc(),
            external_max_open_usdc:        default_external_max_open_usdc(),
            external_max_orders_per_min:   default_external_max_orders_per_min(),
            auto_deploy_sports:            config::AUTO_DEPLOY_SPORTS,
            kalshi_sports_game_series:     config::KALSHI_SPORTS_GAME_SERIES.to_string(),
            event_market_retire_grace_secs: config::EVENT_MARKET_RETIRE_GRACE_SECS,
            sports_game_over_after_secs: config::SPORTS_GAME_OVER_AFTER_SECS,
            sports_game_over_decided_bid: config::SPORTS_GAME_OVER_DECIDED_BID,
            deploy_min_liquidity_usd: config::DEPLOY_MIN_LIQUIDITY_USD,
            collateral_sweep_enabled:      config::COLLATERAL_SWEEP_ENABLED,
            collateral_sweep_min_usdc:     config::COLLATERAL_SWEEP_MIN_USDC,
            position_quote_ttl_secs:       config::POSITION_QUOTE_TTL_SECS,
            llm_max_output_tokens:         config::LLM_MAX_OUTPUT_TOKENS,
            obi_use_whole_book:            config::OBI_USE_WHOLE_BOOK,
            book_apply_price_changes:      config::BOOK_APPLY_PRICE_CHANGES,
            book_tape_enabled:             default_book_tape_enabled(),
            book_tape_retention_days:      default_book_tape_retention_days(),
            maker_min_spread:              config::MAKER_MIN_SPREAD,
            maker_bid_buffer:              config::MAKER_BID_BUFFER,
            maker_cross_buffer:            config::MAKER_CROSS_BUFFER,
            maker_improve_bid_only:        config::MAKER_IMPROVE_BID_ONLY,
            maker_max_combined_bid:        config::MAKER_MAX_COMBINED_BID,
            maker_max_complementary_price: config::MAKER_MAX_COMPLEMENTARY_PRICE,
            maker_max_book_imbalance_ratio: config::MAKER_MAX_BOOK_IMBALANCE_RATIO,
            maker_min_secs_to_expiry:      config::MAKER_MIN_SECS_TO_EXPIRY,
            maker_min_market_age_secs:     config::MAKER_MIN_MARKET_AGE_SECS,
            maker_maturation_max_fraction: config::MAKER_MATURATION_MAX_FRACTION,
            maker_toxic_flow_exit_obi:     config::MAKER_TOXIC_FLOW_EXIT_OBI,
            maker_toxic_reentry_cooldown_secs: config::MAKER_TOXIC_REENTRY_COOLDOWN_SECS,
            maker_toxic_min_hold_secs:     config::MAKER_TOXIC_MIN_HOLD_SECS,
            maker_toxic_min_adverse_pct:   config::MAKER_TOXIC_MIN_ADVERSE_PCT,
            maker_min_bid_depth_mult:      config::MAKER_MIN_BID_DEPTH_MULT,
            maker_thin_book_stop_grace_secs: config::MAKER_THIN_BOOK_STOP_GRACE_SECS,
            maker_toxic_obi_confirm_ticks: config::MAKER_TOXIC_OBI_CONFIRM_TICKS,
            maker_oracle_drift_pull_frac:  config::MAKER_ORACLE_DRIFT_PULL_FRAC,
            maker_oracle_drift_exit_frac:  config::MAKER_ORACLE_DRIFT_EXIT_FRAC,
            maker_resting_exit_enabled:    config::MAKER_RESTING_EXIT_ENABLED,
            exit_reconcile_max_deviation:  config::EXIT_RECONCILE_MAX_DEVIATION,
            exit_retry_cooldown_secs:      config::EXIT_RETRY_COOLDOWN_SECS,
            entry_cutoff_secs:             config::ENTRY_CUTOFF_SECS,
            maker_resting_exit_min_edge_pct: config::MAKER_RESTING_EXIT_MIN_EDGE_PCT,
            maker_resting_exit_ask_improvement_ticks: config::MAKER_RESTING_EXIT_ASK_IMPROVEMENT_TICKS,
            maker_resting_exit_reprice_threshold: config::MAKER_RESTING_EXIT_REPRICE_THRESHOLD,

            basis_max_exposure_usdc:  config::BASIS_MAX_EXPOSURE_USDC,
            basis_stop_loss_pct:      config::BASIS_STOP_LOSS_PERCENT,
            basis_target_profit_pct:  config::BASIS_TARGET_PROFIT_PERCENT,
            basis_max_entry_price:         config::BASIS_MAX_ENTRY_PRICE,
            basis_min_trade_size_usdc:     config::BASIS_MIN_TRADE_SIZE_USDC,
            basis_max_trade_size_usdc:     config::BASIS_MAX_TRADE_SIZE_USDC,
            basis_entry_skew_threshold:    config::BASIS_ENTRY_SKEW_THRESHOLD,
            basis_skew_collapse_threshold: config::BASIS_SKEW_COLLAPSE_THRESHOLD,
            basis_catastrophic_sl_pct:     config::BASIS_CATASTROPHIC_SL_PCT,
            basis_min_secs_to_expiry:      config::BASIS_MIN_SECS_TO_EXPIRY,
            basis_max_spread_pct:          config::BASIS_MAX_SPREAD_PCT,
            basis_loss_lockout_count:      config::BASIS_LOSS_LOCKOUT_COUNT,
            basis_loss_lockout_secs:       config::BASIS_LOSS_LOCKOUT_SECS,
            basis_extreme_skew_bypass:     config::BASIS_EXTREME_SKEW_BYPASS,

            gboost_max_exposure_usdc: config::GBOOST_MAX_EXPOSURE_USDC,
            gboost_planb_trade_size_usdc: config::GBOOST_PLANB_TRADE_SIZE_USDC,
            gboost_planb_margin:          config::GBOOST_PLANB_MARGIN,
            gboost_planb_side_margin:     config::GBOOST_PLANB_SIDE_MARGIN,
            gboost_planb_take_profit_pct: config::GBOOST_PLANB_TAKE_PROFIT_PCT,
            gboost_planb_stop_loss_pct:   config::GBOOST_PLANB_STOP_LOSS_PCT,
            gboost_planb_tp_ceiling:      config::GBOOST_PLANB_TP_CEILING,
            gboost_planb_min_ask:         config::GBOOST_PLANB_MIN_ASK,
            gboost_planb_max_ask:         config::GBOOST_PLANB_MAX_ASK,
            gboost_planb_first_minute:    config::GBOOST_PLANB_FIRST_MINUTE,
            gboost_planb_last_minute:     config::GBOOST_PLANB_LAST_MINUTE,
            gboost_resting_tp_enabled:    config::GBOOST_RESTING_TP_ENABLED,
            gboost_planb_training_enabled:  config::GBOOST_PLANB_TRAINING_ENABLED,
            gboost_planb_auto_adopt:        config::GBOOST_PLANB_AUTO_ADOPT,
            gboost_planb_train_window_days: config::GBOOST_PLANB_TRAIN_WINDOW_DAYS,
            gboost_planb_holdout_days:      config::GBOOST_PLANB_HOLDOUT_DAYS,
            gboost_planb_retrain_hours:     config::GBOOST_PLANB_RETRAIN_HOURS,
            gboost_planb_gate_min_trades:   config::GBOOST_PLANB_GATE_MIN_TRADES,
            gboost_planb_gate_min_win_rate: config::GBOOST_PLANB_GATE_MIN_WIN_RATE,
            gboost_planb_budget:            config::GBOOST_PLANB_BUDGET,

            trendcapture_min_trade_size_usdc: config::TRENDCAPTURE_MIN_TRADE_SIZE_USDC,
            trendcapture_max_trade_size_usdc: config::TRENDCAPTURE_MAX_TRADE_SIZE_USDC,
            trendcapture_max_exposure_usdc:   config::TRENDCAPTURE_MAX_EXPOSURE_USDC,
            trendcapture_stop_loss_pct:       config::TRENDCAPTURE_STOP_LOSS_PERCENT,
            trendcapture_target_profit_pct:   config::TRENDCAPTURE_TARGET_PROFIT_PERCENT,
            trendcapture_max_entry_price:     config::TRENDCAPTURE_MAX_ENTRY_PRICE,
            trendcapture_min_entry_price:      config::TRENDCAPTURE_MIN_ENTRY_PRICE,
            trendcapture_max_entry_ask_sum:    config::TRENDCAPTURE_MAX_ENTRY_ASK_SUM,
            trendcapture_obi_adverse_block:    config::TRENDCAPTURE_OBI_ADVERSE_BLOCK,
            trendcapture_deriv_gate_enabled:       config::DERIV_GATE_ENABLED,
            trendcapture_deriv_cvd_confirm_margin: config::DERIV_CVD_CONFIRM_MARGIN,
            trendcapture_deriv_oi_unwind_block:    config::DERIV_OI_UNWIND_BLOCK,
            trendcapture_obi_exhaustion_block: config::TRENDCAPTURE_OBI_EXHAUSTION_BLOCK,
            trendcapture_max_token_spread_pct: config::TRENDCAPTURE_MAX_TOKEN_SPREAD_PCT,
            trendcapture_reversal_drift_pct:   config::TRENDCAPTURE_REVERSAL_DRIFT_PCT,
            trendcapture_strike_gap_pct:       config::TRENDCAPTURE_STRIKE_GAP_PCT,
            trendcapture_take_profit_ceiling:  config::TRENDCAPTURE_TAKE_PROFIT_CEILING,
            trendcapture_catastrophic_sl_pct:  config::TRENDCAPTURE_CATASTROPHIC_SL_PCT,
            trendreversal_mode:                config::TRENDREVERSAL_MODE,

            enable_fairvalue:                 config::ENABLE_FAIRVALUE_TRADING,
            fairvalue_trade_size_usdc:        config::FAIRVALUE_TRADE_SIZE_USDC,
            fairvalue_max_exposure_usdc:      config::FAIRVALUE_MAX_EXPOSURE_USDC,
            fairvalue_base_edge:              config::FAIRVALUE_BASE_EDGE,
            fairvalue_prefer_hourly:          config::FAIRVALUE_PREFER_HOURLY,
            fairvalue_min_edge:               config::FAIRVALUE_MIN_EDGE,
            fairvalue_min_entry_price:        config::FAIRVALUE_MIN_ENTRY_PRICE,
            fairvalue_max_entry_price:        config::FAIRVALUE_MAX_ENTRY_PRICE,
            fairvalue_target_profit_pct:      config::FAIRVALUE_TARGET_PROFIT_PERCENT,
            fairvalue_stop_loss_pct:          config::FAIRVALUE_STOP_LOSS_PERCENT,
            fairvalue_model_reversal_decay_pct: config::FAIRVALUE_MODEL_REVERSAL_DECAY_PCT,
            fairvalue_stop_veto_max_model_decay_pct: config::FAIRVALUE_STOP_VETO_MAX_MODEL_DECAY_PCT,
            fairvalue_sigma_floor_horizon_secs: config::FAIRVALUE_SIGMA_FLOOR_HORIZON_SECS,
            fairvalue_min_sigma_per_sqrt_sec: decimal_from_f64(config::FAIRVALUE_MIN_SIGMA_PER_SQRT_SEC),
            fairvalue_event_sigma_multiplier: config::FAIRVALUE_EVENT_SIGMA_MULTIPLIER,
            fairvalue_event_times_et: config::FAIRVALUE_EVENT_TIMES_ET.to_string(),
            fairvalue_sigma_profile_enabled: config::FAIRVALUE_SIGMA_PROFILE_ENABLED,
            fairvalue_sigma_profile_min_cell_n: config::FAIRVALUE_SIGMA_PROFILE_MIN_CELL_N,
            fairvalue_sigma_profile_lookback_days: config::FAIRVALUE_SIGMA_PROFILE_LOOKBACK_DAYS,
            fairvalue_post_exit_cooldown_secs: config::FAIRVALUE_POST_EXIT_COOLDOWN_SECS,
            fairvalue_entry_window_secs:      config::FAIRVALUE_ENTRY_WINDOW_SECS,
            fairvalue_max_stop_losses_per_market: config::FAIRVALUE_MAX_STOP_LOSSES_PER_MARKET,
            fairvalue_edge_noise_multiple:    config::FAIRVALUE_EDGE_NOISE_MULTIPLE,
            fairvalue_stop_model_confirm_frac: config::FAIRVALUE_STOP_MODEL_CONFIRM_FRAC,
            fairvalue_settle_snipe_hold:      config::FAIRVALUE_SETTLE_SNIPE_HOLD,
            fairvalue_resting_tp_enabled:     config::FAIRVALUE_RESTING_TP_ENABLED,
            fairvalue_settle_hold_secs:       config::FAIRVALUE_SETTLE_HOLD_SECS,
            fairvalue_settle_hold_min_prob:   decimal_from_f64(config::FAIRVALUE_SETTLE_HOLD_MIN_PROB),
            fairvalue_bail_secs:              config::FAIRVALUE_BAIL_SECS,
            fairvalue_bail_prob:              decimal_from_f64(config::FAIRVALUE_BAIL_PROB),
            fairvalue_min_exit_bid:           config::FAIRVALUE_MIN_EXIT_BID,
            fairvalue_stop_counterfactual_record: config::FAIRVALUE_STOP_COUNTERFACTUAL_RECORD,

            enable_convergence:               config::ENABLE_CONVERGENCE_TRADING,
            convergence_position_size_usdc:   config::CONVERGENCE_POSITION_SIZE_USDC,
            convergence_max_exposure_usdc:    config::CONVERGENCE_MAX_EXPOSURE_USDC,
            convergence_stop_loss_pct:        config::CONVERGENCE_STOP_LOSS_PERCENT,
            convergence_target_profit_pct:    config::CONVERGENCE_TARGET_PROFIT_PERCENT,
            convergence_max_entry_price:      config::CONVERGENCE_MAX_ENTRY_PRICE,
            convergence_min_entry_price:      config::CONVERGENCE_MIN_ENTRY_PRICE,
            convergence_pulse_threshold:      config::CONVERGENCE_PULSE_THRESHOLD,
            convergence_coherence_min:        config::CONVERGENCE_COHERENCE_MIN,
            convergence_cvd_confirm_margin:   config::CONVERGENCE_CVD_CONFIRM_MARGIN,
            convergence_max_token_spread_pct: config::CONVERGENCE_MAX_TOKEN_SPREAD_PCT,
            convergence_obi_adverse_block:    config::CONVERGENCE_OBI_ADVERSE_BLOCK,
            convergence_drift_coherence_deadband_pct: config::CONVERGENCE_DRIFT_COHERENCE_DEADBAND_PCT,
            convergence_velocity_opposition_pct: config::CONVERGENCE_VELOCITY_OPPOSITION_PCT,
            convergence_skip_band_low:        config::CONVERGENCE_SKIP_BAND_LOW,
            convergence_skip_band_high:       config::CONVERGENCE_SKIP_BAND_HIGH,
            convergence_max_fee_to_target_ratio: config::CONVERGENCE_MAX_FEE_TO_TARGET_RATIO,
            convergence_tp_fee_margin_mult:   config::CONVERGENCE_TP_FEE_MARGIN_MULT,
            convergence_resting_tp_enabled:   config::CONVERGENCE_RESTING_TP_ENABLED,
            convergence_shadow_enabled:       config::CONVERGENCE_SHADOW_ENABLED,

            fairvalue_obi_adverse_block:      config::FAIRVALUE_OBI_ADVERSE_BLOCK,
            fairvalue_obi_clear_secs:         config::FAIRVALUE_OBI_CLEAR_SECS,
            sports_odds_regions:              config::SPORTS_ODDS_REGIONS.to_string(),
            sports_ledger_enabled:            config::SPORTS_LEDGER_ENABLED,
            enable_sports_fairvalue:          config::ENABLE_SPORTS_FAIRVALUE,
            sports_fairvalue_min_edge:        config::SPORTS_FAIRVALUE_MIN_EDGE,
            sports_line_max_age_secs:         config::SPORTS_LINE_MAX_AGE_SECS,
            sports_line_min_books:            config::SPORTS_LINE_MIN_BOOKS,
            sports_maker_max_dispersion:      config::SPORTS_MAKER_MAX_DISPERSION,
            sports_fairvalue_min_consensus:   config::SPORTS_FAIRVALUE_MIN_CONSENSUS,
            bookline_enabled: config::BOOKLINE_ENABLED,
            bookline_base_edge: config::BOOKLINE_BASE_EDGE,
            bookline_min_edge: config::BOOKLINE_MIN_EDGE,
            bookline_edge_taper_secs: config::BOOKLINE_EDGE_TAPER_SECS,
            bookline_drift_mult: config::BOOKLINE_DRIFT_MULT,
            bookline_min_consensus: config::BOOKLINE_MIN_CONSENSUS,
            bookline_min_books: config::BOOKLINE_MIN_BOOKS,
            bookline_max_dispersion: config::BOOKLINE_MAX_DISPERSION,
            bookline_max_feed_age_secs: config::BOOKLINE_MAX_FEED_AGE_SECS,
            bookline_pull_feed_age_secs: config::BOOKLINE_PULL_FEED_AGE_SECS,
            bookline_pull_on_adverse_drift: config::BOOKLINE_PULL_ON_ADVERSE_DRIFT,
            bookline_pull_before_start_secs: config::BOOKLINE_PULL_BEFORE_START_SECS,
            bookline_trade_size_usdc: config::BOOKLINE_TRADE_SIZE_USDC,
            bookline_max_exposure_usdc: config::BOOKLINE_MAX_EXPOSURE_USDC,
            anchor_enabled: config::ENABLE_ANCHOR_TRADING,
            anchor_contracts: config::ANCHOR_CONTRACTS,
            anchor_max_exposure_usdc: config::ANCHOR_MAX_EXPOSURE_USDC,
            anchor_min_edge: config::ANCHOR_MIN_EDGE,
            anchor_max_z: config::ANCHOR_MAX_Z,
            anchor_min_z: config::ANCHOR_MIN_Z,
            anchor_max_basis_sigmas: config::ANCHOR_MAX_BASIS_SIGMAS,
            anchor_min_entry_price: config::ANCHOR_MIN_ENTRY_PRICE,
            anchor_max_entry_price: config::ANCHOR_MAX_ENTRY_PRICE,
            anchor_min_secs_to_close: config::ANCHOR_MIN_SECS_TO_CLOSE,
            anchor_max_secs_to_close: config::ANCHOR_MAX_SECS_TO_CLOSE,
            anchor_min_age_secs: config::ANCHOR_MIN_AGE_SECS,
            anchor_max_age_secs: config::ANCHOR_MAX_AGE_SECS,
            anchor_min_samples: config::ANCHOR_MIN_SAMPLES,
            anchor_min_span_secs: config::ANCHOR_MIN_SPAN_SECS,
            anchor_obi_adverse_block: config::ANCHOR_OBI_ADVERSE_BLOCK,
            anchor_max_vol_annualized: config::ANCHOR_MAX_VOL_ANNUALIZED,
            anchor_max_adverse_drift_pct: config::ANCHOR_MAX_ADVERSE_DRIFT_PCT,
            anchor_entry_dwell_secs: config::ANCHOR_ENTRY_DWELL_SECS,
            anchor_record_only: false,
            anchor_favorite_mode: false,
            anchor_favorite_min_price: default_anchor_favorite_min_price(),
            anchor_favorite_max_price: default_anchor_favorite_max_price(),
            anchor_favorite_minutes_left: default_anchor_favorite_minutes_left(),
            anchor_exit_enabled: config::ANCHOR_EXIT_ENABLED,
            anchor_take_profit_pct: config::ANCHOR_TAKE_PROFIT_PCT,
            anchor_exit_fair_edge: config::ANCHOR_EXIT_FAIR_EDGE,
            sniper_enabled: config::ENABLE_SNIPER_TRADING,
            sniper_contracts: config::SNIPER_CONTRACTS,
            sniper_max_exposure_usdc: config::SNIPER_MAX_EXPOSURE_USDC,
            sniper_min_ask: config::SNIPER_MIN_ASK,
            sniper_max_ask: config::SNIPER_MAX_ASK,
            sniper_hold_floor: config::SNIPER_HOLD_FLOOR,
            sniper_hold_secs: crate::venues::SNIPER_HOLD_SECS,
            sniper_window_secs: crate::venues::SNIPER_WINDOW_SECS,
            sniper_min_z: Decimal::ZERO,
            sniper_z_recent_vol: false,
            sniper_z_hold_secs: default_sniper_z_hold_secs(),
            sniper_exit_on_cross: false,
            helm_enabled: config::HELM_ENABLED,
            helm_live_enabled: config::HELM_LIVE_ENABLED,
            custom_vipers: Default::default(),
            squadron_held: false,
            held_reviewed: false,
            helm_max_exposure_usdc: config::HELM_MAX_EXPOSURE_USDC,
            helm_fee_verdict_enforce: config::HELM_FEE_VERDICT_ENFORCE,
            helm_fee_max_ratio: config::HELM_FEE_MAX_RATIO,
            helm_fee_max_notional_pct: config::HELM_FEE_MAX_NOTIONAL_PCT,
            helm_max_open_intents: config::HELM_MAX_OPEN_INTENTS,
            helm_entry_window_secs: config::HELM_ENTRY_WINDOW_SECS,
            helm_min_secs_to_close: config::HELM_MIN_SECS_TO_CLOSE,
            helm_critique_timeout_secs: config::HELM_CRITIQUE_TIMEOUT_SECS,
            helm_calibration_min_resolved: config::HELM_CALIBRATION_MIN_RESOLVED,
            bookline_max_open_markets: config::BOOKLINE_MAX_OPEN_MARKETS,
            bookline_resting_tp_edge: config::BOOKLINE_RESTING_TP_EDGE,
            bookline_board_lane_enabled: config::BOOKLINE_BOARD_LANE_ENABLED,
            bookline_board_max_open_markets: config::BOOKLINE_BOARD_MAX_OPEN_MARKETS,
            bookline_board_base_edge: config::BOOKLINE_BASE_EDGE,
            bookline_board_min_edge: config::BOOKLINE_MIN_EDGE,
            bookline_board_edge_taper_secs: config::BOOKLINE_EDGE_TAPER_SECS,
            bookline_board_drift_mult: config::BOOKLINE_DRIFT_MULT,
            bookline_board_min_consensus: config::BOOKLINE_MIN_CONSENSUS,
            bookline_board_min_books: config::BOOKLINE_MIN_BOOKS,
            bookline_board_max_dispersion: config::BOOKLINE_MAX_DISPERSION,
            bookline_board_max_feed_age_secs: config::BOOKLINE_MAX_FEED_AGE_SECS,
            bookline_board_pull_feed_age_secs: config::BOOKLINE_PULL_FEED_AGE_SECS,
            bookline_board_pull_on_adverse_drift: config::BOOKLINE_PULL_ON_ADVERSE_DRIFT,
            bookline_board_pull_before_start_secs: config::BOOKLINE_PULL_BEFORE_START_SECS,
            sports_fairvalue_max_dispersion:  config::SPORTS_FAIRVALUE_MAX_DISPERSION,
            sports_fairvalue_settle_hold:     config::SPORTS_FAIRVALUE_SETTLE_HOLD,
            sports_fairvalue_catastrophic_armed: config::SPORTS_FAIRVALUE_CATASTROPHIC_ARMED,
            sports_ledger_leagues:            config::SPORTS_LEDGER_LEAGUES.to_string(),
            sports_ledger_snapshot_offsets_mins: config::SPORTS_LEDGER_SNAPSHOT_OFFSETS_MINS.to_string(),
            sports_ledger_credit_reserve:     config::SPORTS_LEDGER_CREDIT_RESERVE,
            sports_ledger_quota_reset_day:    config::SPORTS_LEDGER_QUOTA_RESET_DAY,
        }
    }
}

// ─── SQLite key ──────────────────────────────────────────────────────────────

const DB_KEY: &str = "dynamic_config";

// ── Config origin: where this session's global row came from ─────────────────
//
// 2026-10-17: production switched venue from Polymarket International to Kalshi.
// A Kalshi build's primary shard is a new file, so the engine came up on the
// compiled template: ghost mode on, the sports ledger off, every knob the
// operator had set gone, and nothing said so. Config describes the instance, not
// the shard, so a fresh primary shard now inherits the newest sibling shard's
// row, less the instance-level keys, and the origin is reported to Setup.

/// Where this session's global `DynamicConfig` came from.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConfigOrigin {
    /// The primary shard had its own row: the normal case.
    Shard,
    /// No row in any shard: the compiled defaults, as on a first install.
    Defaults,
    /// The primary shard was new, and a sibling shard in the same directory
    /// (another venue's, or another asset's) had a row: its values, with the
    /// instance-level keys in `kept_default` left at the compiled defaults.
    Seeded { source: String, kept_default: Vec<&'static str> },
}

static CONFIG_ORIGIN: OnceLock<Mutex<ConfigOrigin>> = OnceLock::new();

fn origin_cell() -> &'static Mutex<ConfigOrigin> {
    CONFIG_ORIGIN.get_or_init(|| Mutex::new(ConfigOrigin::Defaults))
}

/// Where this session's global config came from (`GET /api/setup/status`).
pub fn config_origin() -> ConfigOrigin {
    origin_cell().lock().map(|g| g.clone()).unwrap_or(ConfigOrigin::Defaults)
}

fn set_config_origin(origin: ConfigOrigin) {
    if let Ok(mut g) = origin_cell().lock() { *g = origin; }
}

/// One shard file's global row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardRow {
    pub path: String,
    /// RFC 3339, so lexical order is time order.
    pub updated_at: String,
    pub json: String,
}

/// The most recently written row, or `None` when there is none.
pub fn newest_row(rows: Vec<ShardRow>) -> Option<ShardRow> {
    rows.into_iter().max_by(|a, b| a.updated_at.cmp(&b.updated_at))
}

/// Put a seeded config's instance-level fields (`GLOBAL_SEMANTICS_KEYS`) back to
/// the compiled defaults, returning the keys that changed.
///
/// These describe the instance rather than the strategy posture: ghost mode on a
/// venue that has never traded is the right starting state, and switching it off
/// is a deliberate act per venue; the Helm live switch and the intent cap are
/// the same kind of decision. Everything else (risk knobs, viper switches, the
/// sports ledger, GBoost training) is what the operator meant to keep.
pub fn keep_instance_level_defaults(cfg: &mut DynamicConfig) -> Vec<&'static str> {
    let d = DynamicConfig::default();
    let mut kept = Vec::new();
    if cfg.ghost_mode != d.ghost_mode { cfg.ghost_mode = d.ghost_mode; kept.push("ghost_mode"); }
    if cfg.book_apply_price_changes != d.book_apply_price_changes { cfg.book_apply_price_changes = d.book_apply_price_changes; kept.push("book_apply_price_changes"); }
    if cfg.helm_enabled != d.helm_enabled { cfg.helm_enabled = d.helm_enabled; kept.push("helm_enabled"); }
    if cfg.helm_live_enabled != d.helm_live_enabled { cfg.helm_live_enabled = d.helm_live_enabled; kept.push("helm_live_enabled"); }
    if cfg.helm_max_open_intents != d.helm_max_open_intents { cfg.helm_max_open_intents = d.helm_max_open_intents; kept.push("helm_max_open_intents"); }
    if cfg.external_orders_enabled != d.external_orders_enabled { cfg.external_orders_enabled = d.external_orders_enabled; kept.push("external_orders_enabled"); }
    kept
}

/// The global row of one shard file, opened read-only; `None` when the file is
/// not a DRADIS database or holds no row.
async fn read_global_row(path: &std::path::Path) -> Option<ShardRow> {
    let url = format!("sqlite://{}?mode=ro", path.display());
    let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.ok()?;
    let row = sqlx::query("SELECT value, updated_at FROM config WHERE key = ?")
        .bind(DB_KEY)
        .fetch_optional(&pool)
        .await
        .ok()
        .flatten();
    let out = row.and_then(|r| {
        let json: String = r.try_get(0).ok()?;
        let updated_at: String = r.try_get(1).ok()?;
        Some(ShardRow { path: path.display().to_string(), updated_at, json })
    });
    pool.close().await;
    out
}

/// Global rows of every other `*-dradis.db` in the primary shard's directory.
async fn sibling_rows(primary: &std::path::Path) -> Vec<ShardRow> {
    let Some(dir) = primary.parent() else { return Vec::new() };
    let Ok(entries) = std::fs::read_dir(dir) else { return Vec::new() };
    let mut rows = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path == primary { continue; }
        let is_shard = path.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.ends_with("-dradis.db"));
        if !is_shard { continue; }
        if let Some(row) = read_global_row(&path).await { rows.push(row); }
    }
    rows
}

/// A seeded config for a primary shard with no row of its own: the newest sibling
/// shard's row, parsed, with the instance-level keys back at the compiled
/// defaults. `None` when no sibling has a row, or the newest one does not parse
/// (a row from another build whose fields this one does not know), in which case
/// the caller falls back to the defaults as before.
pub async fn seed_from_siblings(primary: &std::path::Path) -> Option<(DynamicConfig, String, Vec<&'static str>)> {
    let row = newest_row(sibling_rows(primary).await)?;
    match serde_json::from_str::<DynamicConfig>(&row.json) {
        Ok(mut cfg) => {
            let kept = keep_instance_level_defaults(&mut cfg);
            Some((cfg, row.path, kept))
        }
        Err(e) => {
            warn!("⚠️  Sibling shard {} has a DynamicConfig row this build cannot read ({}) — not seeding from it", row.path, e);
            None
        }
    }
}

/// Read-only / demo mode flag, mirroring the API server's `DRADIS_READ_ONLY` gate.
///
/// In demo mode the persisted DynamicConfig (global + squadron-scoped) is bypassed
/// entirely so the Control Tower always renders the compile-time defaults from
/// config.rs. The demo DB is never edited via the UI (all mutations are rejected),
/// so without this its stale config rows would shadow newer config.rs constants
/// (e.g. a lowered take-profit) indefinitely. Live deployments are unaffected.
pub fn read_only_mode() -> bool {
    std::env::var("DRADIS_READ_ONLY")
        .ok()
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

/// Scripts a read-only demo runs live, comma-separated (`basket_smoke`).
///
/// A read-only demo ignores every stored setting (see [`read_only_mode`]), so
/// a script's Live and Baskets Live switches, which exist only as stored
/// settings, can never be on there: every script viper paper-trades in its own
/// ledger, outside the Portfolio Overview lines. Naming a script here starts it
/// with both switches on, so its fills, simulated, land in the ledger the lines
/// are drawn from. Honored only on a read-only instance whose build compiles
/// ghost mode on (`config::GHOST_MODE`, which every script order reads as
/// "simulate"; the demo image refuses to build without it), so it can never
/// put a real order on the wire. A deployment setting of the public demo, not
/// an operator knob: there is nothing to set from the Control Tower on a box
/// that refuses every change.
pub const DEMO_LIVE_SCRIPTS_ENV: &str = "DRADIS_DEMO_LIVE_SCRIPTS";

/// The config a read-only demo runs on: the compile-time defaults, plus the
/// scripts [`DEMO_LIVE_SCRIPTS_ENV`] names switched live. Also what the
/// read-only squadron config endpoint returns, so the cards say what runs.
pub(crate) fn read_only_defaults(announce: bool) -> DynamicConfig {
    let names = std::env::var(DEMO_LIVE_SCRIPTS_ENV).unwrap_or_default();
    let (cfg, live) = read_only_defaults_from(&names, config::GHOST_MODE);
    if announce && !names.trim().is_empty() {
        if live.is_empty() {
            warn!("⚠️  {DEMO_LIVE_SCRIPTS_ENV} ignored: this build does not compile ghost mode on, so a script set live here could place real orders");
        } else {
            info!("👻 READ-ONLY demo: script(s) {} run live with baskets live, simulated (ghost build)", live.join(", "));
            let dir = crate::vipers::scripted::store::dir();
            for n in &live {
                if !dir.join(format!("{n}.rhai")).exists() {
                    warn!("⚠️  {DEMO_LIVE_SCRIPTS_ENV} names '{n}', but no such script is installed in {}", dir.display());
                }
            }
        }
    }
    cfg
}

/// [`read_only_defaults`] for a given list and build, without the environment.
fn read_only_defaults_from(names: &str, ghost_build: bool) -> (DynamicConfig, Vec<String>) {
    let mut cfg = DynamicConfig::default();
    let live = apply_demo_live_scripts(&mut cfg, names, ghost_build);
    (cfg, live)
}

/// Switch the named scripts' Live and Baskets Live on, only when the build is
/// ghost. Returns the names switched (none when refused).
fn apply_demo_live_scripts(cfg: &mut DynamicConfig, names: &str, ghost_build: bool) -> Vec<String> {
    if !ghost_build { return Vec::new(); }
    let names: Vec<String> = names.split(',').map(str::trim).filter(|n| !n.is_empty()).map(String::from).collect();
    for n in &names {
        let e = cfg.custom_vipers.entry(n.clone()).or_default();
        e.live = true;
        e.baskets_live = true;
    }
    names
}

/// Fields that describe the INSTANCE rather than a squadron's risk appetite,
/// and must therefore read the same everywhere.
///
/// `ghost_mode` is the archetype: it says whether real money moves at all. A
/// squadron holding a different answer from the global row is not a
/// customization, it is a lie about what the engine is doing.
///
/// This registry exists because that lie was told. On 2026-08-29 the operator of
/// the production Marketplace instance pressed the Control Tower's GHOST/LIVE
/// button to go live. The global row flipped, every surface rendered LIVE, and
/// all three deployed squadrons kept `ghost_mode: true` and went on simulating
/// fills for a day. Worse, the divergence then survived a machine migration: the
/// config bundle exported global `false` alongside three squadron rows saying
/// `true`, and the import restored that state faithfully onto a new box.
///
/// Two places consult this, for the two halves of that failure:
/// [`reconcile_global_semantics`] is applied when a squadron's config is read,
/// so a divergent row can never be honored, and again on bundle import, so a
/// divergent row is not persisted in the first place. Adding a field means
/// adding it here and to the function; `reconciles_every_declared_key` fails if
/// you miss one.
///
/// Helm's switches joined on 2026-10-08. "Take the Helm" deploys a squadron per
/// market, seeded from the global row; `helm_live_enabled` lived in the
/// squadron-scoped group, so Setup could not set it and a live operator had to
/// arm every new squadron from its own card, told only by a log line that the
/// entry was refused. The kill switch, the live-orders switch and the
/// open-intent cap describe the instance, so they follow the global row like
/// `ghost_mode` does.
pub const GLOBAL_SEMANTICS_KEYS: &[&str] = &[
    "ghost_mode",
    "book_apply_price_changes",
    "helm_enabled",
    "helm_live_enabled",
    "helm_max_open_intents",
    // [B104] The guard reads the global watch only, so a squadron row (a
    // squadron PATCH, an approved advisor proposal) setting it would be saved,
    // shown and ignored.
    "max_daily_drawdown_usdc",
    // [E148] One caller per instance, answered from the global row.
    "external_orders_enabled",
    "external_max_order_usdc",
    "external_max_open_usdc",
    "external_max_orders_per_min",
    // [E130] The book tape is written by the feeds, which read the global row.
    "book_tape_enabled",
    "book_tape_retention_days",
];

/// Force `cfg`'s instance-level fields to agree with `global`.
///
/// Returns the keys it had to correct, so callers can say so loudly rather than
/// fixing the problem in silence — silence is what made the original incident
/// cost a day.
pub fn reconcile_global_semantics(
    cfg: &mut DynamicConfig,
    global: &DynamicConfig,
) -> Vec<&'static str> {
    let mut corrected = Vec::new();
    if cfg.ghost_mode != global.ghost_mode {
        cfg.ghost_mode = global.ghost_mode;
        corrected.push("ghost_mode");
    }
    // The intl book feed is one WebSocket task per token reading the global
    // row; a squadron row saying otherwise would describe a feed that does not
    // exist.
    if cfg.book_apply_price_changes != global.book_apply_price_changes {
        cfg.book_apply_price_changes = global.book_apply_price_changes;
        corrected.push("book_apply_price_changes");
    }
    // Helm's instance switches: one answer per box, set in Setup.
    if cfg.helm_enabled != global.helm_enabled {
        cfg.helm_enabled = global.helm_enabled;
        corrected.push("helm_enabled");
    }
    if cfg.helm_live_enabled != global.helm_live_enabled {
        cfg.helm_live_enabled = global.helm_live_enabled;
        corrected.push("helm_live_enabled");
    }
    if cfg.helm_max_open_intents != global.helm_max_open_intents {
        cfg.helm_max_open_intents = global.helm_max_open_intents;
        corrected.push("helm_max_open_intents");
    }
    // [B104] One daily loss limit per instance, set in Setup.
    if cfg.max_daily_drawdown_usdc != global.max_daily_drawdown_usdc {
        cfg.max_daily_drawdown_usdc = global.max_daily_drawdown_usdc;
        corrected.push("max_daily_drawdown_usdc");
    }
    // [E148] One caller, and one set of limits on it, per instance.
    if cfg.external_orders_enabled != global.external_orders_enabled {
        cfg.external_orders_enabled = global.external_orders_enabled;
        corrected.push("external_orders_enabled");
    }
    if cfg.external_max_order_usdc != global.external_max_order_usdc {
        cfg.external_max_order_usdc = global.external_max_order_usdc;
        corrected.push("external_max_order_usdc");
    }
    if cfg.external_max_open_usdc != global.external_max_open_usdc {
        cfg.external_max_open_usdc = global.external_max_open_usdc;
        corrected.push("external_max_open_usdc");
    }
    if cfg.external_max_orders_per_min != global.external_max_orders_per_min {
        cfg.external_max_orders_per_min = global.external_max_orders_per_min;
        corrected.push("external_max_orders_per_min");
    }
    // [E130] One tape per instance.
    if cfg.book_tape_enabled != global.book_tape_enabled {
        cfg.book_tape_enabled = global.book_tape_enabled;
        corrected.push("book_tape_enabled");
    }
    if cfg.book_tape_retention_days != global.book_tape_retention_days {
        cfg.book_tape_retention_days = global.book_tape_retention_days;
        corrected.push("book_tape_retention_days");
    }
    // [E86] A scripted viper's Live switch and the operator's cap describe the
    // instance, like Helm's: the Build a Viper page sets them on the global row,
    // and a squadron row that missed the fan-out must not keep sending real
    // orders while the page says paper. A script the global row does not name
    // is not live anywhere. `enabled` stays per squadron ("Off here"), and the
    // parameter values follow the fan-out like any other squadron setting.
    let mut viper_drift = false;
    for (name, c) in cfg.custom_vipers.iter_mut() {
        let (live, cap, schedule, baskets_live, repair) = global.custom_vipers.get(name)
            .map_or((false, None, Vec::new(), false, Default::default()),
                    |g| (g.live, g.max_exposure_usdc, g.schedule.clone(), g.baskets_live, g.basket_repair));
        if c.live != live || c.max_exposure_usdc != cap || c.schedule != schedule
            || c.baskets_live != baskets_live || c.basket_repair != repair {
            c.live = live;
            c.max_exposure_usdc = cap;
            c.schedule = schedule;
            c.baskets_live = baskets_live;
            c.basket_repair = repair;
            viper_drift = true;
        }
    }
    for (name, g) in &global.custom_vipers {
        if (g.live || g.max_exposure_usdc.is_some() || !g.schedule.is_empty()) && !cfg.custom_vipers.contains_key(name) {
            // [E106 review] `enabled` follows the global row here too: an entry
            // inserted for its schedule must not switch On a script the
            // instance has Off (the E96 inherited-off loop below would then
            // skip it, since the key exists).
            cfg.custom_vipers.insert(name.clone(), CustomViperConfig {
                enabled: g.enabled, live: g.live, max_exposure_usdc: g.max_exposure_usdc, schedule: g.schedule.clone(),
                baskets_live: g.baskets_live, basket_repair: g.basket_repair, ..Default::default()
            });
            viper_drift = true;
        }
    }
    if viper_drift {
        corrected.push("custom_vipers (live, cap, schedule, baskets)");
    }
    // [E102a] While a squadron is held every script on it is paper here,
    // whatever path created its entry (a script that went live after the held
    // seed, a fan-out inserting a missing entry, an import undone and redone).
    // Not reported as a correction: it is the held state, not drift.
    if cfg.squadron_held {
        for c in cfg.custom_vipers.values_mut() { c.paper_here = true; }
        for (name, g) in &global.custom_vipers {
            cfg.custom_vipers.entry(name.clone()).or_insert_with(|| CustomViperConfig {
                enabled: g.enabled, live: g.live, max_exposure_usdc: g.max_exposure_usdc, schedule: g.schedule.clone(), paper_here: true,
                baskets_live: g.baskets_live, basket_repair: g.basket_repair, ..Default::default()
            });
        }
    }
    // [E96] A script the instance has switched off (an import arrives off)
    // stays off on a squadron row that has no entry for it, instead of
    // reading as "on" by default there. A squadron's own entry is its own.
    let mut inherited = false;
    for (name, g) in &global.custom_vipers {
        if !g.enabled && !cfg.custom_vipers.contains_key(name) {
            cfg.custom_vipers.insert(name.clone(), CustomViperConfig { enabled: false, live: g.live, max_exposure_usdc: g.max_exposure_usdc, schedule: g.schedule.clone(), baskets_live: g.baskets_live, basket_repair: g.basket_repair, ..Default::default() });
            inherited = true;
        }
    }
    if inherited {
        corrected.push("custom_vipers (off, inherited)");
    }
    corrected
}

/// Fields whose runtime value is capped by a compile-time constant.
///
/// These three are re-clamped on EVERY read of a persisted config, in
/// `load_or_default` and `load_for_squadron`, under a "stricter wins" rule: a
/// stale database row must never loosen a limit the build has tightened. That
/// rule earned its place — on 2026-06-01 a DB row carrying an 8% momentum stop
/// survived a code change to 5% and exited a losing trade three points late.
///
/// The consequence is that raising one of these at runtime does nothing, and
/// for a long time it did nothing *silently*: on 2026-08-29 an operator
/// approved `time_decay_max_entry_price -> 0.5` on the live Marketplace
/// instance, the write succeeded, the audit ledger stamped it `applied`, and
/// every reader went on seeing 0.46 because the cap re-applied underneath. The
/// proposal had passed validation because the schema range says 0.0 to 1.0 and
/// nothing consulted the build cap.
///
/// So the caps live here, in one place, and both sides consult them: the read
/// path through [`apply_build_caps`] and the LLM proposal validator through
/// [`build_cap_for`]. Adding a fourth cap means adding it to `BUILD_CAPPED_KEYS`
/// and to both functions; `build_caps_cover_every_declared_key` fails if you
/// miss one.
///
/// A cap is a CEILING, not the compiled profile's default. They used to be the
/// same constant, and that made the compiled profile a hard limit on the
/// runtime one: the AMI bakes the conservative template, so on 2026-10-01 a
/// production box running the balanced profile had 241 of 244 keys in force
/// and these three sitting at the conservative values, pulled back silently on
/// every load. The ceilings (`*_CEILING` in config.rs) are identical in all
/// three profile templates and sit above the aggressive default, so a profile
/// means what it says on every build; `every_profile_value_survives_the_build_caps`
/// holds that line. A write above a ceiling is refused with the ceiling named
/// (`ceiling_violations`), and a stored value above it, which can now only
/// come from a later build lowering a ceiling, is clamped on load and logged.
pub const BUILD_CAPPED_KEYS: &[&str] = &[
    "time_decay_max_entry_price",
    "time_decay_stop_loss_pct",
    "momentum_stop_loss_pct",
];

/// The build's hard ceiling for `field`, or `None` when it has no cap.
///
/// A runtime value above this is not an error, it is simply unreachable: the
/// read path lowers it back on the next load.
pub fn build_cap_for(field: &str) -> Option<Decimal> {
    match field {
        "time_decay_max_entry_price" => Some(config::TIME_DECAY_MAX_ENTRY_PRICE_CEILING),
        "time_decay_stop_loss_pct"   => Some(config::TIME_DECAY_STOP_LOSS_CEILING),
        "momentum_stop_loss_pct"     => Some(config::MOMENTUM_STOP_LOSS_CEILING),
        _ => None,
    }
}

/// Lower any capped field back to its build ceiling. "Stricter wins."
/// The shortest pace the exit path will run at, whatever the config says.
///
/// One second, because below it the pace stops being a pace: the patrol
/// ticks every 75 ms (Polymarket International) or 500 ms (Kalshi, Polymarket
/// US) and every exit attempt is a freshly signed FAK, so a zero here would
/// submit up to thirteen orders a second per strategy against a book
/// the venue has just said holds no liquidity — the WebSocket snapshot the
/// price is taken from does not refresh faster than a few hundred
/// milliseconds, so those resubmissions would price against the SAME
/// snapshot and could only draw rate limiting. At 1s the cost on a trade-19
/// collapse (11 ticks in 18s) is at most ~0.6 tick, and attempts are bounded
/// at one per second. Enforced in code, not only in the schema: a PATCH from
/// the Control Tower or the LLM advisor does not pass through `apply_build_caps`.
pub const EXIT_RETRY_COOLDOWN_FLOOR_SECS: u64 = 1;

/// [E113] The least an operator can set `entry_cutoff_secs` to, in seconds.
/// The venue's settlement index lags its order book by a few seconds and a
/// stop cannot be expected to fill in a market's last seconds, so a buy
/// inside this window is a bet with no exit; the window can be narrowed
/// from the venue default, not removed. Enforced where the value is read.
pub const ENTRY_CUTOFF_FLOOR_SECS: i64 = 15;

impl DynamicConfig {
    /// Is the named strategy switched on in this config?
    ///
    /// Each viper reads its own `enable_*` flag inside `evaluate_entry` and
    /// reports "disabled in config" when it is off. The patrol loop needs the
    /// same answer BEFORE evaluation when it records an idle tick for a
    /// squadron with no market: a viper the operator has switched off must keep
    /// its "disabled in config" row rather than be re-labeled as waiting, or
    /// the Control Tower ribbon's disabled tally drifts for the length of the
    /// gap. Unknown names count as enabled, matching the executor, which runs
    /// everything the registry builds.
    /// [E96] A scripted viper's settings as they apply under this config: its
    /// own entry, else the instance's (the live global row), else the
    /// defaults. Kalshi and Polymarket US squadrons reload their row only
    /// every ~30 s, so a script imported "off" a moment ago is not yet named
    /// there; reading the global row covers that gap instead of the default
    /// "on". Everything that asks whether a script is on goes through here.
    pub fn custom_viper(&self, name: &str) -> CustomViperConfig {
        let mut c = match self.custom_vipers.get(name) {
            Some(c) => c.clone(),
            None => global_config_tx()
                .and_then(|tx| tx.borrow().custom_vipers.get(name).cloned())
                .unwrap_or_default(),
        };
        // [E102a] A held squadron papers every script, including one that
        // reached it only through the global fallback.
        if self.squadron_held { c.paper_here = true; }
        c
    }

    pub fn strategy_enabled(&self, strategy_name: &str) -> bool {
        match crate::orchestrator::registry::strategy_name_to_kind(strategy_name) {
            "arbitrage"    => self.enable_arbitrage,
            "maker"        => self.enable_maker,
            "momentum"     => self.enable_momentum,
            "time_decay"   => self.enable_time_decay,
            "basis"        => self.enable_basis,
            "gboost"       => self.enable_gboost,
            "convergence"  => self.enable_convergence,
            "fairvalue"    => self.enable_fairvalue,
            "trendcapture" => self.enable_trendcapture,
            "bookline"     => self.bookline_enabled,
            "anchor"       => self.anchor_enabled,
            "sniper"       => self.sniper_enabled,
            // The engine's kill switch for the one path that spends; the intent
            // is still the operator's declaration. `helm_live_enabled` gates
            // real orders separately.
            "helm"         => self.helm_enabled,
            k => match k.strip_prefix(crate::vipers::scripted::store::KIND_PREFIX) {
                Some(name) => self.custom_viper(name).enabled,
                None => true,
            },
        }
    }

    /// `exit_retry_cooldown_secs` with the floor applied. The only way the
    /// patrol reads the knob.
    pub fn exit_retry_cooldown_secs_floored(&self) -> u64 {
        self.exit_retry_cooldown_secs.max(EXIT_RETRY_COOLDOWN_FLOOR_SECS)
    }

    /// [E113] `entry_cutoff_secs` as the loops use it: the venue's own default
    /// when the knob is 0, otherwise the operator's value, never under
    /// `ENTRY_CUTOFF_FLOOR_SECS`. The only way a loop reads the knob.
    pub fn entry_cutoff_secs_or(&self, venue_default_secs: i64) -> i64 {
        if self.entry_cutoff_secs == 0 {
            venue_default_secs
        } else {
            i64::try_from(self.entry_cutoff_secs).unwrap_or(i64::MAX).max(ENTRY_CUTOFF_FLOOR_SECS)
        }
    }

    /// Staleness at which a resting Bookline bid is withdrawn, never tighter than
    /// the staleness that would refuse to place it. Set the other way round, the
    /// viper would quote and then pull on the very next tick, churning the book and
    /// paying the spread for nothing -- so the entry bar is the floor here rather
    /// than a validation error the operator has to discover from behavior.
    pub fn bookline_pull_feed_age(&self) -> i64 {
        self.bookline_pull_feed_age_secs.max(self.bookline_max_feed_age_secs)
    }

    /// The board lane's hold-side feed bar, floored at its own entry bar for the
    /// same reason as `bookline_pull_feed_age`.
    pub fn bookline_board_pull_feed_age(&self) -> i64 {
        self.bookline_board_pull_feed_age_secs.max(self.bookline_board_max_feed_age_secs)
    }
}

///
/// Returns every field it lowered, so the caller can say so: a silent clamp is
/// what hid the 2026-10-01 profile mismatch.
pub fn apply_build_caps(cfg: &mut DynamicConfig) -> Vec<CeilingClamp> {
    let mut clamped = Vec::new();
    let mut cap = |key: &'static str, value: &mut Decimal, ceiling: Decimal| {
        if *value > ceiling {
            clamped.push(CeilingClamp { key, configured: *value, ceiling });
            *value = ceiling;
        }
    };
    cap("time_decay_max_entry_price", &mut cfg.time_decay_max_entry_price, config::TIME_DECAY_MAX_ENTRY_PRICE_CEILING);
    cap("time_decay_stop_loss_pct",   &mut cfg.time_decay_stop_loss_pct,   config::TIME_DECAY_STOP_LOSS_CEILING);
    cap("momentum_stop_loss_pct",     &mut cfg.momentum_stop_loss_pct,     config::MOMENTUM_STOP_LOSS_CEILING);
    clamped
}

/// The cheapest Polymarket US taker tier (Tier 4, and a new account's first 7
/// days). Since 2026-11-06 no account pays less, so a stored
/// `us_taker_fee_rate` below it, other than zero, is a retired schedule: the
/// 0.06 flat rate every instance before 1.8.0 was seeded with. Zero is left
/// alone, as an operator's explicit "no fee".
pub const US_TAKER_FEE_LOWEST_TIER: Decimal = rust_decimal_macros::dec!(0.0695);

/// Raise a retired `us_taker_fee_rate` to the build's default (the Tier 1
/// rate). Below the cheapest tier every fee gate and floor on Polymarket US
/// would let through entries that lose to their fees; the default overstates
/// the fee for an operator on a cheaper tier, which only makes those gates
/// stricter until the operator sets their own tier in Setup.
///
/// Returns the stored value it replaced. The knob is read only on Polymarket
/// US, but the row is the same on every build, so the floor is too: a bundle
/// restored onto a US instance must not carry 0.06 in.
pub fn apply_fee_floors(cfg: &mut DynamicConfig) -> Option<Decimal> {
    let stored = cfg.us_taker_fee_rate;
    if stored > Decimal::ZERO && stored < US_TAKER_FEE_LOWEST_TIER {
        cfg.us_taker_fee_rate = config::US_TAKER_FEE_RATE;
        return Some(stored);
    }
    None
}

/// Log a raised fee rate once per scope for the life of the process, for the
/// reason [`warn_ceiling_clamps`] gives.
fn warn_fee_floor(scope: &str, raised: Option<Decimal>) {
    let Some(stored) = raised else { return };
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = std::sync::OnceLock::new();
    let seen = SEEN.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    if !seen.lock().map(|mut s| s.insert(scope.to_string())).unwrap_or(true) {
        return;
    }
    // Only a Polymarket US build reads the knob or shows it in Setup; elsewhere
    // the raise is bookkeeping (a bundle may later be restored onto US).
    if crate::venues::venue_name() != "us_retail" {
        info!("⚙️  {scope}: stored us_taker_fee_rate {stored} raised to {} (Polymarket US tiers, unused on this venue)",
              config::US_TAKER_FEE_RATE);
        return;
    }
    {
        warn!(
            "⚙️  {scope}: stored us_taker_fee_rate {stored} is below every Polymarket US taker tier \
             (0.0695 to 0.095 since 2026-11-06); running at {} (Tier 1). Set your own tier in Setup.",
            config::US_TAKER_FEE_RATE,
        );
    }
}

/// [B104] Refuse a negative daily drawdown limit. The guard would ignore it
/// (only a value above 0 replaces the profile limit) while Setup showed it.
fn refuse_negative_drawdown_limit(patch: &serde_json::Value) -> Result<()> {
    let Some(v) = patch.as_object().and_then(|o| o.get("max_daily_drawdown_usdc")) else { return Ok(()) };
    let limit: Option<Decimal> = match v {
        serde_json::Value::String(s) => s.parse().ok(),
        serde_json::Value::Number(n) => n.to_string().parse().ok(),
        _ => None,
    };
    match limit {
        Some(l) if l < Decimal::ZERO => anyhow::bail!(
            "refused: max_daily_drawdown_usdc {l} is negative. Set the most the day may lose in dollars, \
             or 0 to keep the risk profile's built-in limit."
        ),
        _ => Ok(()),
    }
}

/// [E148] A negative dollar limit, or no orders a minute, would lock the
/// operator's own software out of selling or read as no limit at all.
fn refuse_bad_external_limits(patch: &serde_json::Value) -> Result<()> {
    let num = |k: &str| patch.get(k).and_then(|v| match v {
        serde_json::Value::String(s) => s.parse::<Decimal>().ok(),
        v => v.to_string().parse().ok(),
    });
    for k in ["external_max_order_usdc", "external_max_open_usdc"] {
        if num(k).is_some_and(|n| n < Decimal::ZERO) { anyhow::bail!("refused: {k} is negative"); }
    }
    if num("external_max_orders_per_min").is_some_and(|n| n < Decimal::ONE) { anyhow::bail!("refused: external_max_orders_per_min must be at least 1"); }
    Ok(())
}

/// [B107] Refuse a patch that gives a scripted viper an exposure cap above its
/// manifest's. The adapter enforces the smaller of the two, so such a cap was
/// accepted and silently did nothing: on 2026-11-11 a squadron cap of $11
/// over a manifest cap of $10 refused every 11-contract buy for 15 hours. Only
/// the caps the patch names are checked, against the manifest as loaded now; a
/// script that is not loaded (removed, or a test) passes.
fn refuse_cap_above_manifest(patch: &serde_json::Value) -> Result<()> {
    let manifest_cap = |name: &str| crate::vipers::scripted::store::get(name).map(|s| s.manifest.max_exposure_usdc);
    refuse_cap_above(patch, manifest_cap)
}

fn refuse_cap_above(patch: &serde_json::Value, manifest_cap: impl Fn(&str) -> Option<Decimal>) -> Result<()> {
    let Some(vipers) = patch.as_object().and_then(|o| o.get("custom_vipers")).and_then(|v| v.as_object()) else {
        return Ok(());
    };
    for (name, entry) in vipers {
        let cap: Option<Decimal> = match entry.get("max_exposure_usdc") {
            Some(serde_json::Value::String(s)) => s.trim().parse().ok(),
            Some(serde_json::Value::Number(n)) => n.to_string().parse().ok(),
            _ => None,
        };
        if let (Some(cap), Some(ceiling)) = (cap, manifest_cap(name)) {
            if cap > ceiling {
                anyhow::bail!(
                    "refused: {name}'s cap ${cap} is above the script's own cap ${ceiling}, and the lower of \
                     the two applies. Raise Max exposure in the script's manifest (Build a Viper) to at least \
                     ${cap} first, or set a cap of ${ceiling} or less here."
                );
            }
        }
    }
    Ok(())
}

/// [E106] Refuse a patch whose scripted-viper schedule is malformed, naming
/// the window and the fault, so a bad window is never stored and quietly read
/// as "always" or "never". A `null` schedule clears it (always).
fn refuse_bad_schedule(patch: &serde_json::Value) -> Result<()> {
    let Some(vipers) = patch.as_object().and_then(|o| o.get("custom_vipers")).and_then(|v| v.as_object()) else {
        return Ok(());
    };
    for (name, entry) in vipers {
        let Some(v) = entry.get("schedule") else { continue };
        if v.is_null() { continue; }
        let windows: Vec<crate::vipers::scripted::schedule::ScheduleWindow> = serde_json::from_value(v.clone())
            .map_err(|e| anyhow::anyhow!("{name}: schedule must be a list of {{days, start, end}} windows: {e}"))?;
        crate::vipers::scripted::schedule::validate(&windows).map_err(|e| anyhow::anyhow!("{name}: {e}"))?;
    }
    Ok(())
}

/// The `config` table key under which the loader records that
/// [`migrate_moved_anchor_defaults`] has run. Set once, so an operator who later
/// puts a field back to its old value keeps it. [B129]
pub const ANCHOR_DEFAULTS_MIGRATED_KEY: &str = "anchor_defaults_migrated";

/// Move the global row's Anchor fields that 1.8.6 (E103) re-defaulted from the
/// old default to the compiled one, where the stored value is still the old
/// default. Returns the names of the fields it moved. [B129]
///
/// The stored row carries every field, so a changed compile-time default
/// never reaches an instance that has a row; E103 accepted that for squadrons
/// already deployed but expected a NEW squadron to get the shipped profile.
/// It did not: `init_for_squadron` seeds a new squadron from the global row
/// (so a chosen profile is honored), and the global row still said 300 s. On
/// production every squadron created after 1.8.6 (sol-open 11-14, xrp-open
/// 11-27) came up with the 300 s floor, the 0.02 fair trigger and the 1.00
/// take-profit, and on 2026-11-28 three Anchor entries under 1200 s on those
/// squadrons lost; the ledger has entries under 1200 s at 37% winners over 38
/// trades against 55% over 82 above it.
///
/// Only a value equal to the old default moves: an operator who set 300 by
/// hand cannot be told apart from one who never looked, and the compiled
/// default is what the release notes said they were running. Squadron rows
/// are left as they are, on E103's stated terms: they are the operator's and
/// the Setup profile fan-out rewrites them on request.
pub fn migrate_moved_anchor_defaults(cfg: &mut DynamicConfig) -> Vec<&'static str> {
    // The defaults as they were before 1.8.6.
    const OLD_MIN_SECS_TO_CLOSE: i64 = 300;
    const OLD_TAKE_PROFIT_PCT: Decimal = dec!(1.00);
    const OLD_EXIT_FAIR_EDGE: Decimal = dec!(0.02);
    let mut moved = Vec::new();
    if cfg.anchor_min_secs_to_close == OLD_MIN_SECS_TO_CLOSE
        && config::ANCHOR_MIN_SECS_TO_CLOSE != OLD_MIN_SECS_TO_CLOSE
    {
        cfg.anchor_min_secs_to_close = config::ANCHOR_MIN_SECS_TO_CLOSE;
        moved.push("anchor_min_secs_to_close");
    }
    if cfg.anchor_take_profit_pct == OLD_TAKE_PROFIT_PCT
        && config::ANCHOR_TAKE_PROFIT_PCT != OLD_TAKE_PROFIT_PCT
    {
        cfg.anchor_take_profit_pct = config::ANCHOR_TAKE_PROFIT_PCT;
        moved.push("anchor_take_profit_pct");
    }
    if cfg.anchor_exit_fair_edge == OLD_EXIT_FAIR_EDGE
        && config::ANCHOR_EXIT_FAIR_EDGE != OLD_EXIT_FAIR_EDGE
    {
        cfg.anchor_exit_fair_edge = config::ANCHOR_EXIT_FAIR_EDGE;
        moved.push("anchor_exit_fair_edge");
    }
    moved
}


/// Refuse a patch that sets `us_taker_fee_rate` below the cheapest tier
/// (other than zero), which the next load would raise again.
fn refuse_fee_floor_violations(patch: &serde_json::Value) -> Result<()> {
    let Some(v) = patch.as_object().and_then(|o| o.get("us_taker_fee_rate")) else { return Ok(()) };
    let rate: Option<Decimal> = match v {
        serde_json::Value::String(s) => s.parse().ok(),
        serde_json::Value::Number(n) => n.to_string().parse().ok(),
        _ => None,
    };
    match rate {
        Some(r) if r > Decimal::ZERO && r < US_TAKER_FEE_LOWEST_TIER => anyhow::bail!(
            "refused: us_taker_fee_rate {r} is below every Polymarket US taker tier. Since 2026-11-06 the \
             rate is 0.095 below $10,000 of 30-day taker volume, 0.085 to $50,000, 0.075 to $250,000 and \
             0.0695 above (docs.polymarket.us/fees)."
        ),
        _ => Ok(()),
    }
}

/// A capped field found above its build ceiling: on load (clamped) or in a
/// patch (refused).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CeilingClamp {
    pub key: &'static str,
    pub configured: Decimal,
    pub ceiling: Decimal,
}

impl std::fmt::Display for CeilingClamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} = {} (ceiling {})", self.key, self.configured, self.ceiling)
    }
}

/// Log a load-time clamp once per `(scope, key)` for the life of the process.
/// `load_for_squadron` runs on a 30s cadence on two venues, so an unthrottled
/// warning would bury the one line that matters.
fn warn_ceiling_clamps(scope: &str, clamps: &[CeilingClamp]) {
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = std::sync::OnceLock::new();
    let seen = SEEN.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    for c in clamps {
        let first = seen.lock().map(|mut s| s.insert(format!("{scope}:{}", c.key))).unwrap_or(true);
        if first {
            warn!("⚙️  {scope}: stored {} is above this build's ceiling; running at {} until the stored value is lowered in the Control Tower",
                  c, c.ceiling);
        }
    }
}

/// Log a squadron row's disagreement with the global row once per
/// `(squadron, key)` for the life of the process. Same reason as
/// [`warn_ceiling_clamps`]: two venues read every squadron row every 30s and
/// nothing rewrites a stale row until a patch lands on it, so an unthrottled
/// warning repeats forever. The remedy is the global setting (Setup), which
/// fans out and rewrites every row; the squadron card cannot save these keys.
fn warn_global_divergence(squadron_id: &str, corrected: &[&'static str]) {
    if corrected.is_empty() {
        return;
    }
    static SEEN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> = std::sync::OnceLock::new();
    let seen = SEEN.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
    let fresh: Vec<&&str> = corrected.iter()
        .filter(|k| seen.lock().map(|mut s| s.insert(format!("{squadron_id}:{k}"))).unwrap_or(true))
        .collect();
    if !fresh.is_empty() {
        warn!(
            "⚠️  Squadron [{}] config disagreed with the global row on {:?} — overridden to match. \
             These are instance-level settings: change them in Setup, which rewrites every squadron row. \
             Reported once per key.",
            squadron_id, fresh,
        );
    }
}

/// Capped keys in a PATCH body whose value is above the build ceiling. Pure, so
/// the refusal can be tested without a database.
pub fn ceiling_violations(patch: &serde_json::Value) -> Vec<CeilingClamp> {
    let Some(obj) = patch.as_object() else { return Vec::new() };
    BUILD_CAPPED_KEYS.iter().filter_map(|key| {
        let configured: Decimal = match obj.get(*key)? {
            serde_json::Value::String(s) => s.parse().ok()?,
            serde_json::Value::Number(n) => n.to_string().parse().ok()?,
            _ => return None,
        };
        let ceiling = build_cap_for(key)?;
        (configured > ceiling).then_some(CeilingClamp { key, configured, ceiling })
    }).collect()
}

/// Refuse a patch that sets a capped key above its ceiling, naming the key and
/// the ceiling so the operator sees the bound instead of a quietly lower value.
fn refuse_ceiling_violations(patch: &serde_json::Value) -> Result<()> {
    let over = ceiling_violations(patch);
    if over.is_empty() {
        return Ok(());
    }
    let list = over.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", ");
    anyhow::bail!("refused: above this build's ceiling: {list}. The ceiling is the most this build vouches for; choose a value at or below it.")
}

impl DynamicConfig {
    /// Load the most recent DynamicConfig from SQLite.
    /// If no record exists (first run), seeds defaults and writes them to DB.
    ///
    /// A read, not an event: this writes nothing to `config_history`. Until
    /// 1.5.3 every call recorded a 12 KB "session start" snapshot, and the
    /// auto-deploy seeder called it every 5 s while a class had nothing to seed
    /// (a sports slot with no games), which is the permanent state of a box
    /// without a working Odds API key. A customer's ledger reached 1.1 GB with 67
    /// trades: 94,000 snapshots. The one snapshot a session gets is written by
    /// [`Self::load_at_startup`], from `main.rs` only.
    pub async fn load_or_default() -> Arc<Self> {
        Self::load_inner(false).await
    }

    /// The startup load: the same read, plus the one `session_start_snapshot`
    /// row per session that lets a developer see what config a session began
    /// with. Called once, from `main.rs`, right after the static snapshot.
    pub async fn load_at_startup() -> Arc<Self> {
        Self::load_inner(true).await
    }

    async fn load_inner(record_session_snapshot: bool) -> Arc<Self> {
        if read_only_mode() {
            info!("⚙️  READ-ONLY demo mode — bypassing persisted DynamicConfig, using compile-time defaults");
            return Arc::new(read_only_defaults(record_session_snapshot));
        }
        if let Some(pool) = db::pool() {
            if let Some(json) = db::config_get(pool, DB_KEY).await {
                match serde_json::from_str::<DynamicConfig>(&json) {
                    Ok(mut cfg) => {
                        // ── Build-cap enforcement ────────────────────────────────────
                        // Compile-time constants are the hard limits. A stale DB row can
                        // never override a tightened constant — code fixes take effect
                        // immediately on the next startup without a manual DB reset.
                        // Rule: "stricter wins".
                        //
                        // Root cause of the 2026-06-01 13:39 loss (-$0.6122): the DB had
                        // an 8% momentum stop persisted while config.rs said 5%, and with
                        // no cap the old value survived, exiting at -8%.
                        //
                        // Shared with the LLM proposal validator so the two cannot
                        // disagree about what is reachable — see `apply_build_caps`.
                        warn_ceiling_clamps("global config", &apply_build_caps(&mut cfg));
                        let fee_raised = apply_fee_floors(&mut cfg);
                        warn_fee_floor("global config", fee_raised);
                        // Persisted once, at startup (not on the 30 s squadron
                        // reads): the row, its exports and config_history then
                        // say 0.095 instead of repeating the raise forever.
                        if fee_raised.is_some() && record_session_snapshot {
                            cfg.save_as("fee_floor").await;
                        }
                        // [B129] Once per instance: the Anchor defaults 1.8.6
                        // moved reach a global row written before it, so a
                        // squadron seeded from the row gets the shipped
                        // profile. Startup only, and persisted with its own
                        // marker so a later operator choice of the old value
                        // stands.
                        if record_session_snapshot
                            && db::config_get(pool, ANCHOR_DEFAULTS_MIGRATED_KEY).await.is_none()
                        {
                            let moved = migrate_moved_anchor_defaults(&mut cfg);
                            if !moved.is_empty() {
                                info!(
                                    "⚙️  global config: Anchor {:?} moved from the pre-1.8.6 defaults to the \
                                     shipped ones (min secs to close {}, take-profit {}, exit fair edge {}); \
                                     squadrons already deployed keep their own rows",
                                    moved, config::ANCHOR_MIN_SECS_TO_CLOSE,
                                    config::ANCHOR_TAKE_PROFIT_PCT, config::ANCHOR_EXIT_FAIR_EDGE,
                                );
                                cfg.save_as("anchor_defaults_migration").await;
                            }
                            db::config_set(pool, ANCHOR_DEFAULTS_MIGRATED_KEY, &chrono::Utc::now().to_rfc3339()).await;
                        }

                        info!("⚙️  DynamicConfig loaded from SQLite (safety floors applied)");

                        // Record the startup load in config_history so developers can
                        // see exactly what DynamicConfig was active at the start of a
                        // session. Tagged 'startup_dynamic' to distinguish from the
                        // compile-time 'startup_static' snapshot taken just before.
                        // Startup only: see `load_or_default` for the 1.1 GB ledger
                        // that writing it on every read produced.
                        if record_session_snapshot {
                            if let Ok(new_json) = serde_json::to_string(&cfg) {
                                db::record_config_change(
                                    pool,
                                    "startup_dynamic",
                                    "session_start_snapshot",
                                    None,   // no "previous" — this is the session anchor
                                    &new_json,
                                ).await;
                            }
                        }

                        set_config_origin(ConfigOrigin::Shard);
                        return Arc::new(cfg);
                    }
                    Err(e) => {
                        warn!("⚠️  DynamicConfig parse error: {} — resetting to defaults", e);
                    }
                }
            } else {
                // A new primary shard: a venue switch, or a first install. The
                // config describes the instance, so look for another shard's
                // row before falling back to the template.
                let primary = pool.connect_options().get_filename().to_path_buf();
                if let Some((mut cfg, source, kept)) = seed_from_siblings(&primary).await {
                    warn_ceiling_clamps("seeded config", &apply_build_caps(&mut cfg));
                    warn_fee_floor("seeded config", apply_fee_floors(&mut cfg));
                    warn!(
                        "⚙️  No DynamicConfig in {} — seeded from {} (the newest sibling shard). \
                         Instance-level keys left at the compiled defaults: {:?}. Review Setup before trading.",
                        primary.display(), source, kept,
                    );
                    let cfg = Arc::new(cfg);
                    cfg.save_as("seeded_from_shard").await;
                    db::record_config_change(pool, "seeded_from_shard", "seeded_from", None, &source).await;
                    set_config_origin(ConfigOrigin::Seeded { source, kept_default: kept });
                    return cfg;
                }
                info!("⚙️  No DynamicConfig in DB — using compile-time defaults");
            }
        }
        set_config_origin(ConfigOrigin::Defaults);
        let cfg = Arc::new(DynamicConfig::default());
        cfg.save_as("startup_dynamic").await;
        cfg
    }

    /// Persist current values as a JSON blob under DB_KEY.
    /// Also appends to config_history with the provided `changed_by` provenance tag.
    async fn save_as(&self, changed_by: &str) {
        // A save by anyone but the loader means the operator (or the advisor)
        // has looked at the config: the "seeded" notice has done its job.
        if !matches!(changed_by, "startup_dynamic" | "seeded_from_shard" | "fee_floor" | "anchor_defaults_migration")
            && matches!(config_origin(), ConfigOrigin::Seeded { .. })
        {
            set_config_origin(ConfigOrigin::Shard);
        }
        if let Some(pool) = db::pool() {
            match serde_json::to_string(self) {
                Ok(new_json) => {
                    // Read old value before overwriting so the diff is recorded.
                    let old_json = db::config_get(pool, DB_KEY).await;
                    db::config_set(pool, DB_KEY, &new_json).await;
                    db::record_config_change(
                        pool,
                        changed_by,
                        "full_snapshot",
                        old_json.as_deref(),
                        &new_json,
                    ).await;
                }
                Err(e) => warn!("⚠️  DynamicConfig serialize error: {}", e),
            }
        }
    }

    /// Persist current values as a JSON blob under DB_KEY.
    /// Convenience alias with "operator" provenance for direct calls.
    pub async fn save(&self) {
        self.save_as("operator").await;
    }

    /// Apply a partial JSON patch (e.g. `{"time_decay_stop_loss_pct":"0.03"}`),
    /// persist the merged result, and return it wrapped in Arc.
    ///
    /// Called by the Control Tower API on `PATCH /api/config`.
    /// The watch::Sender should then broadcast the returned Arc so all in-flight
    /// tick contexts pick up the new values on the next 50ms interval.
    pub async fn apply_patch(current: &Arc<Self>, patch_json: &str) -> Result<Arc<Self>> {
        Self::apply_patch_as(current, patch_json, "operator").await
    }

    /// Like [`Self::apply_patch`] but with explicit attribution for the
    /// `config_history` trail (e.g. `"llm_advisor"` for autonomy-tier applies,
    /// `"llm_breaker"` for circuit-breaker reverts).
    pub async fn apply_patch_as(current: &Arc<Self>, patch_json: &str, actor: &str) -> Result<Arc<Self>> {
        let mut value = serde_json::to_value(current.as_ref())?;
        let patch: serde_json::Value = serde_json::from_str(patch_json)?;
        refuse_ceiling_violations(&patch)?;
        refuse_fee_floor_violations(&patch)?;
        refuse_negative_drawdown_limit(&patch)?;
        refuse_bad_external_limits(&patch)?;
        refuse_cap_above_manifest(&patch)?;
        refuse_bad_schedule(&patch)?;
        // [E102a] This writes the global row; squadron-only switches never
        // travel through it (the squadron route is `apply_squadron_patch_as`).
        refuse_squadron_only_keys(&patch)?;

        // Merge: patch fields overwrite current fields; unknown keys are ignored.
        if let (Some(obj), Some(patch_obj)) = (value.as_object_mut(), patch.as_object()) {
            merge_patch_into(obj, patch_obj);
        }

        let updated: DynamicConfig = serde_json::from_value(value)?;
        updated.save_as(actor).await;
        info!("⚙️  DynamicConfig hot-patched and persisted (by {actor})");
        Ok(Arc::new(updated))
    }

    /// Whether the viper of registry kind `kind` (`strategy_name_to_kind`) is
    /// switched on in this config; `None` for a kind with no switch.
    ///
    /// The startup attachment banner reads this so a viper that is off prints
    /// as off. It used to print a budget for every attached viper, and on
    /// 2026-09-21 `GboostStrategy => ... budget=$4.0` was read as evidence that
    /// GBoost was live for a move it never scored: the operator had switched it
    /// off 29 hours earlier.
    pub fn viper_enabled(&self, kind: &str) -> Option<bool> {
        Some(match kind {
            "arbitrage"    => self.enable_arbitrage,
            "maker"        => self.enable_maker,
            "momentum"     => self.enable_momentum,
            "time_decay"   => self.enable_time_decay,
            "basis"        => self.enable_basis,
            "gboost"       => self.enable_gboost,
            "convergence"  => self.enable_convergence,
            "fairvalue"    => self.enable_fairvalue,
            "trendcapture" => self.enable_trendcapture,
            "bookline"     => self.bookline_enabled,
            "anchor"       => self.anchor_enabled,
            "sniper"       => self.sniper_enabled,
            "helm"         => self.helm_enabled,
            k => match k.strip_prefix(crate::vipers::scripted::store::KIND_PREFIX) {
                Some(name) => self.custom_viper(name).enabled,
                None => return None,
            },
        })
    }

    // ── Squadron-scoped config methods ─────────────────────────────────────────

    /// Load a squadron's config from the squadron_configs table.
    /// If none exists, returns a fresh copy of compile-time defaults (does NOT persist yet).
    /// Caller is responsible for persisting via save_for_squadron() if needed.
    pub async fn load_for_squadron(squadron_id: &str) -> Arc<Self> {
        Self::load_for_squadron_reporting(squadron_id, true).await
    }

    /// `load_for_squadron`, saying whether a row that disagrees with the global
    /// row on an instance-level key is reported. A patch reads the row only to
    /// rewrite it: the read heals it (the persisted result agrees with the
    /// global row), so warning there turned every Setup change of such a key
    /// into a "disagreed" warning per squadron, a fault report for a normal save
    /// (2026-11-11, B105). The periodic reloads still report.
    async fn load_for_squadron_reporting(squadron_id: &str, report_divergence: bool) -> Arc<Self> {
        if read_only_mode() {
            info!("⚙️  READ-ONLY demo mode — squadron {} using compile-time defaults", squadron_id);
            return Arc::new(read_only_defaults(false));
        }
        if let Some(pool) = db::pool() {
            if let Some(json) = db::squadron_config_get(pool, squadron_id).await {
                match serde_json::from_str::<DynamicConfig>(&json) {
                    Ok(mut cfg) => {
                        // Same build caps as the global config — see `apply_build_caps`.
                        warn_ceiling_clamps(&format!("squadron {squadron_id}"), &apply_build_caps(&mut cfg));
                        // The knob is Global-scope (Polymarket US reads the global
                        // row), so the global load reports the raise; a squadron
                        // row's copy is corrected quietly.
                        apply_fee_floors(&mut cfg);

                        // Instance-level fields follow the global row, always.
                        // A squadron row that disagrees is never honored — see
                        // `GLOBAL_SEMANTICS_KEYS` for the incident that earned
                        // this. Loud on purpose: the original failure was silent.
                        // Read the global value from the live broadcast, NOT
                        // `load_or_default`: that function writes a full-config
                        // `session_start_snapshot` row to config_history on every
                        // call, and the Kalshi and US traders call
                        // `load_for_squadron` every 30s per squadron. Routing
                        // through it here would have written ~2,880 history rows
                        // per squadron per day, growing the DB without bound and
                        // burying the audit trail this table exists to provide.
                        // The sender is registered at startup and holds the same
                        // value the DB does, so this is both cheaper and fresher;
                        // the DB fallback covers the pre-registration window.
                        let global = match global_config_tx() {
                            Some(tx) => tx.borrow().clone(),
                            None => Self::load_or_default().await,
                        };
                        let corrected = reconcile_global_semantics(&mut cfg, &global);
                        if report_divergence {
                            warn_global_divergence(squadron_id, &corrected);
                        }

                        info!("⚙️  Squadron config loaded from DB: {}", squadron_id);
                        return Arc::new(cfg);
                    }
                    Err(e) => {
                        warn!("⚠️  Squadron config parse error [{}]: {} — using defaults", squadron_id, e);
                    }
                }
            }
        }
        // No existing config → return defaults (caller decides whether to persist)
        Arc::new(DynamicConfig::default())
    }

    /// Initialize a squadron's config by copying compile-time defaults to its DB row.
    /// Call this when deploying a new squadron.
    pub async fn init_for_squadron(squadron_id: &str) -> Arc<Self> {
        // Seed from the PERSISTED GLOBAL config, not compile-time defaults.
        //
        // `apply_profile` in api/setup.rs writes the operator's chosen profile to
        // the global row and fans it out to squadrons that are already deployed,
        // on the stated understanding that this function seeds future ones from
        // that same row. It did not — it used `DynamicConfig::default()`, which
        // is whichever profile the binary was COMPILED with. The AMI compiles
        // conservative, so on a fresh box the order is: choose a profile, restart
        // the engine, squadrons deploy, and every one of them is seeded
        // conservative regardless of the choice.
        //
        // The result was silent and total: the global row said aggressive while
        // every squadron actually trading said conservative, with Momentum,
        // Basis, Convergence and TrendReversal switched off. The first decision a
        // customer makes had no effect on the money.
        //
        // `load_or_default` falls back to compile-time defaults when no global
        // row exists, so a box where nobody has chosen a profile behaves exactly
        // as before.
        let cfg = Self::load_or_default().await;
        cfg.save_for_squadron(squadron_id).await;
        info!("⚙️  Squadron config initialized from global config: {}", squadron_id);
        cfg
    }

    /// Load a squadron's persisted config, seeding compile-time defaults **only**
    /// if no row exists yet.
    ///
    /// Unlike [`init_for_squadron`], this never clobbers operator edits made via
    /// the Control Tower. Startup/rotation paths must use this so a disabled
    /// viper (or any tuned param) survives a process restart and hourly market
    /// rotation instead of silently reverting to defaults.
    /// [E102a] Like [`Self::load_or_init_for_squadron`], but a squadron seeded
    /// here for the first time starts held (see `squadron_held`) when `held`,
    /// with every script the instance has paper on it.
    ///
    /// `held_if_new` decides a row created here (`starts_held`); `hold_if_existing`
    /// decides an existing row, held once if it never went through the rule
    /// (`holds_existing_row`: non-primary underlyings only, so the primary's
    /// trading row is never touched).
    pub async fn load_or_init_for_squadron_held(squadron_id: &str, held_if_new: bool, hold_if_existing: bool) -> Arc<Self> {
        if read_only_mode() {
            return Self::load_or_init_for_squadron(squadron_id).await;
        }
        let exists = match db::pool() {
            Some(pool) => db::squadron_config_get(pool, squadron_id).await.is_some(),
            None => return Self::load_or_init_for_squadron(squadron_id).await,
        };
        match (exists, held_if_new, hold_if_existing) {
            (true, _, true) => Self::hold_existing_once(squadron_id).await,
            (true, _, false) => Self::load_for_squadron(squadron_id).await,
            (false, true, _) => Self::init_held_for_squadron(squadron_id).await,
            (false, false, _) => Self::init_for_squadron(squadron_id).await,
        }
    }

    /// [E102 review] Hold an existing non-primary rotation row once, if it has
    /// never been through the held rule; otherwise load it as it stands.
    pub async fn hold_existing_once(squadron_id: &str) -> Arc<Self> {
        let current = Self::load_for_squadron(squadron_id).await;
        if current.held_reviewed {
            return current;
        }
        let mut cfg = (*current).clone();
        held_seed(&mut cfg);
        cfg.save_for_squadron(squadron_id).await;
        warn!("⏸️  Squadron {squadron_id} existed before multi-underlying support and is now HELD (scripts paper here). Nothing opens there until it is armed from its card.");
        Arc::new(cfg)
    }

    /// [E102a] Seed a squadron row held: the global row's settings, but
    /// `squadron_held` on and every script the instance knows paper here.
    pub async fn init_held_for_squadron(squadron_id: &str) -> Arc<Self> {
        let mut cfg = (*Self::load_or_default().await).clone();
        held_seed(&mut cfg);
        cfg.save_for_squadron(squadron_id).await;
        info!("⏸️  Squadron config initialized HELD from global config: {squadron_id} (nothing opens until it is armed from its card)");
        Arc::new(cfg)
    }

    pub async fn load_or_init_for_squadron(squadron_id: &str) -> Arc<Self> {
        if read_only_mode() {
            // Demo mode: never persist, always reflect compile-time defaults.
            return Self::load_for_squadron(squadron_id).await;
        }
        if let Some(pool) = db::pool() {
            if db::squadron_config_get(pool, squadron_id).await.is_some() {
                return Self::load_for_squadron(squadron_id).await;
            }
        }
        Self::init_for_squadron(squadron_id).await
    }

    /// Persist this config for a specific squadron.
    pub async fn save_for_squadron(&self, squadron_id: &str) {
        if let Some(pool) = db::pool() {
            match serde_json::to_string(self) {
                Ok(json) => {
                    db::squadron_config_set(pool, squadron_id, &json).await;
                }
                Err(e) => warn!("⚠️  Squadron config serialize error [{}]: {}", squadron_id, e),
            }
        }
    }

    /// Apply a partial JSON patch to a squadron's config and persist.
    pub async fn apply_squadron_patch(squadron_id: &str, patch_json: &str) -> Result<Arc<Self>> {
        Self::apply_squadron_patch_as(squadron_id, patch_json, "operator").await
    }

    /// Like [`Self::apply_squadron_patch`] but with explicit attribution for the
    /// `config_history` trail (e.g. `"profile_conservative"` for a risk-profile
    /// apply).
    ///
    /// Squadron patches were previously unaudited: a squadron-scoped change —
    /// which is the ONLY kind that reaches a running patrol loop — left no trace,
    /// while the equivalent global change recorded a full snapshot.  That made a
    /// live config change effectively unrevertable.  Recording the pre-patch row
    /// here restores parity with `save_as`.
    pub async fn apply_squadron_patch_as(
        squadron_id: &str,
        patch_json: &str,
        actor: &str,
    ) -> Result<Arc<Self>> {
        // Serialized across all squadrons for the whole read-merge-write.
        //
        // This is a read-modify-write on a whole config document, and without a
        // lock two concurrent patches on one squadron lose an update: both read
        // the same starting config, both merge their own field, and the second
        // write carries the first's field at its ORIGINAL value. The change is
        // reported as applied by the API, recorded as applied in `llm_actions`,
        // and is simply not there.
        //
        // Observed 2026-08-24: an operator approved four LLM recommendations on
        // btc-hourly within two seconds; three landed and
        // `time_decay_max_entry_price -> 0.5` silently did not, while every
        // surface said it had. The advisor's own auto-apply path was never
        // exposed to this — it builds one combined patch and applies it once —
        // so only hand-approval could trigger it, which is the path an operator
        // uses to test recommendations.
        //
        // One global lock rather than one per squadron: patches are rare
        // (operator clicks, an hourly advisory) and cheap, so there is nothing
        // to gain from finer granularity and a map of locks to get wrong.
        static PATCH_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _guard = PATCH_LOCK.lock().await;

        let current = Self::load_for_squadron_reporting(squadron_id, false).await;
        let mut value = serde_json::to_value(current.as_ref())?;
        let patch: serde_json::Value = serde_json::from_str(patch_json)?;
        refuse_ceiling_violations(&patch)?;
        refuse_fee_floor_violations(&patch)?;
        refuse_negative_drawdown_limit(&patch)?;
        refuse_cap_above_manifest(&patch)?;
        refuse_nonpositive_cap_here(&patch)?;
        refuse_bad_schedule(&patch)?;

        // [E102b review] A squadron row with no entry for a script reads the
        // global entry (`custom_viper`). A patch naming that script here (Off
        // here, Paper here, Cap here) must start from the global entry, or the
        // bare patch becomes the whole entry: switched on and at manifest
        // defaults on a squadron where the instance had it off or tuned.
        let global_now: Arc<DynamicConfig> = match global_config_tx() {
            Some(tx) => tx.borrow().clone(),
            None => Self::load_or_default().await,
        };
        seed_missing_script_entries(&mut value, &patch, &global_now);

        if let (Some(obj), Some(patch_obj)) = (value.as_object_mut(), patch.as_object()) {
            merge_patch_into(obj, patch_obj);
        }

        let mut updated: DynamicConfig = serde_json::from_value(value)?;

        // A squadron patch may not set an instance-level field.
        //
        // `current` above came through `load_for_squadron`, so it was already
        // reconciled — but the merge just layered the caller's patch on top and
        // could have reintroduced a divergence. Every writer of a squadron row
        // funnels through here, so this is the chokepoint: the AI Actions Approve
        // button, a hand-rolled `PATCH /api/squadrons/{id}/config`, and the
        // global fan-out all land on this line.
        //
        // The fan-out is unaffected: `patch_config` writes and persists the
        // global row BEFORE fanning out, so reconciling against global here
        // yields exactly the value the operator asked for. What it stops is a
        // squadron being set to a mode the instance is not in — one squadron
        // quietly trading real money while the header, the banner and
        // `GET /api/config` all report GHOST, with no API surface exposing the
        // split.
        let global: Arc<DynamicConfig> = match global_config_tx() {
            Some(tx) => tx.borrow().clone(),
            None => Self::load_or_default().await,
        };
        let mut overridden = reconcile_global_semantics(&mut updated, &global);
        // A per-squadron "Off here" on a scripted viper inserts an entry with
        // default switches; reconciling its live/cap to the global row is the
        // intended outcome, not the patch overreaching. Warn only when the
        // patch itself named a script's live switch or cap.
        let named_live_or_cap = patch.get("custom_vipers").and_then(|v| v.as_object()).is_some_and(|m| {
            m.values().any(|e| ["live", "max_exposure_usdc", "schedule", "baskets_live", "basket_repair"].iter().any(|k| e.get(*k).is_some()))
        });
        if !named_live_or_cap {
            overridden.retain(|k| *k != "custom_vipers (live, cap, schedule, baskets)");
        }
        if !overridden.is_empty() {
            warn!(
                "⚠️  Squadron [{}] patch by {} tried to set instance-level field(s) {:?} — \
                 ignored; these follow the global config. Change them globally instead.",
                squadron_id, actor, overridden,
            );
        }

        // Record the diff BEFORE overwriting so the change stays revertable.
        // Keyed per squadron so the history view can tell which squadron moved.
        if let Some(pool) = db::pool() {
            match serde_json::to_string(&updated) {
                Ok(new_json) => {
                    let old_json = db::squadron_config_get(pool, squadron_id).await;
                    db::record_config_change(
                        pool,
                        actor,
                        &format!("squadron:{squadron_id}"),
                        old_json.as_deref(),
                        &new_json,
                    ).await;
                }
                Err(e) => warn!("⚠️  Squadron config serialize error [{}]: {}", squadron_id, e),
            }
        }

        updated.save_for_squadron(squadron_id).await;

        // Push the merged config into the running squadron's live handle so the
        // patrol loop picks it up on the next tick (not just on market rotation).
        if let Ok(reg) = squadron_config_registry().lock() {
            if let Some(handle) = reg.get(squadron_id) {
                if let Ok(mut live) = handle.write() {
                    *live = updated.clone();
                    info!("⚙️  Squadron config applied live: {}", squadron_id);
                } else {
                    warn!("⚠️  Squadron config live handle poisoned [{}] — DB updated, live apply on next rotation", squadron_id);
                }
            } else {
                warn!("⚠️  Squadron config live handle not registered [{}] — DB updated, live apply on next rotation", squadron_id);
            }
        }

        info!("⚙️  Squadron config hot-patched: {} (by {})", squadron_id, actor);
        Ok(Arc::new(updated))
    }
}



#[cfg(test)]
mod custom_viper_patch_tests {
    use super::*;

    #[test]
    fn a_patch_to_one_script_keeps_the_others_and_null_removes_one() {
        let mut cfg = DynamicConfig::default();
        cfg.custom_vipers.insert("alpha".into(), CustomViperConfig { live: true, ..Default::default() });
        cfg.custom_vipers.insert("beta".into(), CustomViperConfig::default());
        let mut v = serde_json::to_value(&cfg).unwrap();
        let patch = serde_json::json!({ "custom_vipers": {
            "beta": { "enabled": false, "params": { "min_edge": 0.04 } },
            "gamma": { "live": false },
            "alpha": null
        }});
        merge_patch_into(v.as_object_mut().unwrap(), patch.as_object().unwrap());
        let out: DynamicConfig = serde_json::from_value(v).unwrap();
        assert!(!out.custom_vipers.contains_key("alpha"), "null removes a script's settings");
        let beta = &out.custom_vipers["beta"];
        assert!(!beta.enabled && !beta.live, "fields not in the patch keep their value");
        assert_eq!(beta.params["min_edge"], serde_json::json!(0.04));
        assert!(out.custom_vipers["gamma"].enabled, "a new entry takes the defaults it does not name");
    }

    /// [B132] A patch that names one parameter leaves the script's other
    /// parameters as they were; `null` removes one; a patch with no `params`
    /// touches none of them.
    #[test]
    fn a_params_patch_merges_key_by_key_and_null_removes_a_key() {
        let mut cfg = DynamicConfig::default();
        let mut params = std::collections::BTreeMap::new();
        for (k, v) in [("contracts", 10), ("hold_secs", 120), ("window_secs", 300)] { params.insert(k.to_string(), serde_json::json!(v)); }
        cfg.custom_vipers.insert("sniper".into(), CustomViperConfig { params, ..Default::default() });
        let mut v = serde_json::to_value(&cfg).unwrap();
        let patch = serde_json::json!({ "custom_vipers": { "sniper": { "params": { "contracts": 5, "window_secs": null, "max_ask": 0.985 } } } });
        merge_patch_into(v.as_object_mut().unwrap(), patch.as_object().unwrap());
        let out: DynamicConfig = serde_json::from_value(v).unwrap();
        let p = &out.custom_vipers["sniper"].params;
        assert_eq!(p["contracts"], serde_json::json!(5), "the named key takes the patch");
        assert_eq!(p["hold_secs"], serde_json::json!(120), "an unnamed key keeps its value");
        assert!(!p.contains_key("window_secs"), "null removes a key");
        assert_eq!(p["max_ask"], serde_json::json!(0.985), "a new key is added");

        let mut v = serde_json::to_value(&out).unwrap();
        let patch = serde_json::json!({ "custom_vipers": { "sniper": { "live": true } } });
        merge_patch_into(v.as_object_mut().unwrap(), patch.as_object().unwrap());
        let out2: DynamicConfig = serde_json::from_value(v).unwrap();
        assert_eq!(out2.custom_vipers["sniper"].params.len(), 3, "a patch without params touches none");
        assert!(out2.custom_vipers["sniper"].live);
    }

    /// A squadron row that missed the fan-out cannot keep a script live, or
    /// make it live, or loosen its cap; its own on/off stays its own.
    #[test]
    fn live_and_cap_follow_the_global_row_and_enabled_stays_per_squadron() {
        let mut global = DynamicConfig::default();
        global.custom_vipers.insert("alpha".into(), CustomViperConfig { live: false, max_exposure_usdc: Some(Decimal::from(3)), ..Default::default() });
        global.custom_vipers.insert("beta".into(), CustomViperConfig { live: true, ..Default::default() });
        let mut sq = DynamicConfig::default();
        sq.custom_vipers.insert("alpha".into(), CustomViperConfig { enabled: false, live: true, max_exposure_usdc: Some(Decimal::from(50)), ..Default::default() });
        sq.custom_vipers.insert("ghost".into(), CustomViperConfig { live: true, ..Default::default() });
        let corrected = reconcile_global_semantics(&mut sq, &global);
        assert!(corrected.contains(&"custom_vipers (live, cap, schedule, baskets)"), "{corrected:?}");
        let a = &sq.custom_vipers["alpha"];
        assert!(!a.live && a.max_exposure_usdc == Some(Decimal::from(3)), "global says paper, cap 3");
        assert!(!a.enabled, "the squadron's own Off stays");
        assert!(!sq.custom_vipers["ghost"].live, "a script the global row does not name is not live");
        assert!(sq.custom_vipers["beta"].live, "global live reaches a squadron with no row for it");
        assert!(reconcile_global_semantics(&mut sq, &global).is_empty(), "idempotent");
    }

    /// [E106] The schedule is instance-wide like the Live switch: a squadron
    /// row follows the global row's windows, and a script that only has a
    /// schedule on the global row reaches a squadron with no entry for it.
    #[test]
    fn the_schedule_follows_the_global_row() {
        use crate::vipers::scripted::schedule::ScheduleWindow;
        let win = vec![ScheduleWindow { days: vec![1, 2, 3, 4, 5], start: "09:30".into(), end: "16:00".into() }];
        let mut global = DynamicConfig::default();
        global.custom_vipers.insert("alpha".into(), CustomViperConfig { schedule: win.clone(), ..Default::default() });
        let mut sq = DynamicConfig::default();
        sq.custom_vipers.insert("alpha".into(), CustomViperConfig { enabled: false, ..Default::default() });
        let corrected = reconcile_global_semantics(&mut sq, &global);
        assert!(corrected.contains(&"custom_vipers (live, cap, schedule, baskets)"), "{corrected:?}");
        assert_eq!(sq.custom_vipers["alpha"].schedule, win, "the squadron row carries the global windows");
        assert!(!sq.custom_vipers["alpha"].enabled, "its own Off stays");
        global.custom_vipers.insert("beta".into(), CustomViperConfig { schedule: win.clone(), ..Default::default() });
        reconcile_global_semantics(&mut sq, &global);
        assert_eq!(sq.custom_vipers["beta"].schedule, win, "a schedule-only global entry reaches a squadron with no row");
        assert!(reconcile_global_semantics(&mut sq, &global).is_empty(), "idempotent");
        // Off on the instance plus a schedule: the squadron row it creates is Off too.
        global.custom_vipers.insert("gamma".into(), CustomViperConfig { enabled: false, schedule: win.clone(), ..Default::default() });
        reconcile_global_semantics(&mut sq, &global);
        let g = &sq.custom_vipers["gamma"];
        assert!(!g.enabled && g.schedule == win, "a scheduled script the instance has Off stays Off on a squadron with no row");
    }

    /// [E106] A malformed schedule is refused with the window and the fault;
    /// a null clears it to the empty list ("always").
    #[test]
    fn a_bad_schedule_is_refused_and_null_clears_it() {
        let bad = serde_json::json!({"custom_vipers": {"s": {"schedule": [{"days": [1], "start": "9:00", "end": "17:00"}]}}});
        let err = refuse_bad_schedule(&bad).unwrap_err().to_string();
        assert!(err.contains("s: schedule window 1") && err.contains("not HH:MM"), "{err}");
        let shape = serde_json::json!({"custom_vipers": {"s": {"schedule": "weekdays"}}});
        assert!(refuse_bad_schedule(&shape).unwrap_err().to_string().contains("list of"));
        let ok = serde_json::json!({"custom_vipers": {"s": {"schedule": [{"days": [6, 7], "start": "22:00", "end": "06:00"}]}}});
        assert!(refuse_bad_schedule(&ok).is_ok());
        assert!(refuse_bad_schedule(&serde_json::json!({"custom_vipers": {"s": {"schedule": null}}})).is_ok());

        let mut cur = serde_json::json!({"custom_vipers": {"s": {"enabled": true, "schedule": [{"days": [1], "start": "09:00", "end": "17:00"}]}}});
        let patch = serde_json::json!({"custom_vipers": {"s": {"schedule": null}}});
        merge_patch_into(cur.as_object_mut().unwrap(), patch.as_object().unwrap());
        assert_eq!(cur["custom_vipers"]["s"]["schedule"], serde_json::json!([]), "null clears to the empty list");
        let parsed: CustomViperConfig = serde_json::from_value(cur["custom_vipers"]["s"].clone()).unwrap();
        assert!(parsed.schedule.is_empty() && parsed.enabled, "the cleared entry still loads, and keeps its other fields");
        let absent: CustomViperConfig = serde_json::from_value(serde_json::json!({"enabled": true})).unwrap();
        assert!(absent.schedule.is_empty(), "an entry saved before 1.8.8 has no schedule field and reads as always");
    }

    /// [E96] An imported script arrives off on the global row; a squadron
    /// row that has never named it must not run it.
    #[test]
    fn a_squadron_without_a_row_inherits_an_instance_off() {
        let mut global = DynamicConfig::default();
        global.custom_vipers.insert("imported".into(), CustomViperConfig { enabled: false, ..Default::default() });
        global.custom_vipers.insert("mine".into(), CustomViperConfig { enabled: true, ..Default::default() });
        let mut sq = DynamicConfig::default();
        sq.custom_vipers.insert("kept_on".into(), CustomViperConfig::default());
        let corrected = reconcile_global_semantics(&mut sq, &global);
        assert!(corrected.contains(&"custom_vipers (off, inherited)"), "{corrected:?}");
        assert_eq!(sq.viper_enabled("script:imported"), Some(false), "off on the instance, off here");
        assert_eq!(sq.viper_enabled("script:mine"), Some(true), "an instance on is still the default");
        let mut own = DynamicConfig::default();
        own.custom_vipers.insert("imported".into(), CustomViperConfig { enabled: true, ..Default::default() });
        reconcile_global_semantics(&mut own, &global);
        assert!(own.custom_vipers["imported"].enabled, "a squadron's own entry stays its own");
        assert!(reconcile_global_semantics(&mut sq, &global).is_empty(), "idempotent");
    }

    #[test]
    fn a_config_without_the_field_reads_as_no_custom_vipers() {
        let mut v = serde_json::to_value(DynamicConfig::default()).unwrap();
        v.as_object_mut().unwrap().remove("custom_vipers");
        let out: DynamicConfig = serde_json::from_value(v).unwrap();
        assert!(out.custom_vipers.is_empty(), "an older saved config still loads");
    }

    /// [E102a] Only a rotation squadron for a non-primary underlying starts
    /// held, and nothing is held before a primary is recorded.
    #[test]
    fn e102a_only_a_non_primary_rotation_squadron_starts_held() {
        let none: Vec<String> = vec![];
        assert!(!starts_held_given(None, &none, "eth", true), "no primary recorded: the old behavior");
        assert!(!starts_held_given(Some("btc"), &none, "btc", true), "fresh install: the first squadron trades");
        assert!(!starts_held_given(Some("btc"), &none, "BTC", true));
        assert!(starts_held_given(Some("btc"), &none, "eth", true));
        assert!(starts_held_given(Some("btc"), &none, "sol", true));
        assert!(!starts_held_given(Some("btc"), &none, "eth", false), "an operator's deployment is never held");
    }

    /// [E102a] Keyed on the database: a new primary on a box that already ran
    /// another underlying's rotation starts held; rows of this run, operator
    /// deployments and named squadrons do not count.
    #[test]
    fn e102a_a_new_primary_on_an_existing_box_starts_held() {
        let ids = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(starts_held_given(Some("eth"), &ids(&["btc-open", "sports-open"]), "eth", true),
            "switched KALSHI_SERIES to ETH on a box that ran btc-open");
        assert!(!starts_held_given(Some("btc"), &ids(&["btc-open", "sports-open"]), "btc", true),
            "the same primary as before is not held");
        assert!(!starts_held_given(Some("eth"), &ids(&["sports-open", "politics-open", "crypto-open-x", "btc-open-mine"]), "eth", true),
            "only another underlying's rotation squadron counts");
    }

    /// [E102a] A held seed holds the squadron and puts every script paper on
    /// it; the instance's Live switch itself is untouched.
    #[test]
    fn e102a_a_held_seed_holds_and_papers_every_script() {
        let mut cfg = DynamicConfig::default();
        cfg.custom_vipers.insert("sniper".into(), CustomViperConfig { live: true, ..Default::default() });
        held_seed(&mut cfg);
        assert!(cfg.squadron_held);
        assert!(cfg.custom_vipers["sniper"].paper_here);
        assert!(cfg.custom_vipers["sniper"].live, "live stays the instance's answer");
    }

    /// [E102a review] A script that goes live after the held seed is still
    /// paper on the held squadron, by the reconcile and by the fallback.
    #[test]
    fn e102a_a_script_made_live_later_is_paper_on_a_held_squadron() {
        let mut global = DynamicConfig::default();
        global.custom_vipers.insert("late".into(), CustomViperConfig { live: true, ..Default::default() });
        let mut sq = DynamicConfig::default();
        sq.squadron_held = true;
        sq.custom_vipers.insert("own".into(), CustomViperConfig { live: true, paper_here: false, ..Default::default() });
        reconcile_global_semantics(&mut sq, &global);
        assert!(sq.custom_vipers["late"].paper_here && sq.custom_vipers["late"].live);
        assert!(sq.custom_vipers["own"].paper_here, "held: every script is paper here");
        let mut armed = sq.clone();
        armed.squadron_held = false;
        armed.custom_vipers.get_mut("own").unwrap().paper_here = false;
        reconcile_global_semantics(&mut armed, &global);
        assert!(!armed.custom_vipers["own"].paper_here, "armed: the operator's Live here stands");
        let held = DynamicConfig { squadron_held: true, ..DynamicConfig::default() };
        assert!(held.custom_viper("not-on-this-row").paper_here);
    }

    /// [E102b review] A squadron patch naming a script the row has no entry
    /// for keeps the instance's switches and params; Cap here must be > 0.
    #[test]
    fn e102b_a_squadron_patch_starts_from_the_global_entry() {
        let mut global = DynamicConfig::default();
        let mut g = CustomViperConfig { enabled: false, ..Default::default() };
        g.params.insert("contracts".into(), serde_json::json!(10));
        global.custom_vipers.insert("sniper".into(), g);
        let mut row = serde_json::to_value(DynamicConfig::default()).unwrap();
        let patch = serde_json::json!({"custom_vipers": {"sniper": {"paper_here": true}}});
        seed_missing_script_entries(&mut row, &patch, &global);
        merge_patch_into(row.as_object_mut().unwrap(), patch.as_object().unwrap());
        let out: DynamicConfig = serde_json::from_value(row).unwrap();
        let c = &out.custom_vipers["sniper"];
        assert!(!c.enabled, "off on the instance stays off here");
        assert_eq!(c.params.get("contracts"), Some(&serde_json::json!(10)));
        assert!(c.paper_here);
        assert!(refuse_nonpositive_cap_here(&serde_json::json!({"custom_vipers": {"s": {"max_exposure_here_usdc": "0"}}})).is_err());
        assert!(refuse_nonpositive_cap_here(&serde_json::json!({"custom_vipers": {"s": {"max_exposure_here_usdc": "-5"}}})).is_err());
        assert!(refuse_nonpositive_cap_here(&serde_json::json!({"custom_vipers": {"s": {"max_exposure_here_usdc": "7.5"}}})).is_ok());
        assert!(refuse_nonpositive_cap_here(&serde_json::json!({"custom_vipers": {"s": {"max_exposure_here_usdc": null}}})).is_ok());
    }

    /// [E102a] Squadron-only switches never travel through the global row.
    #[test]
    fn e102a_a_global_patch_may_not_hold_arm_or_paper_squadrons() {
        assert!(refuse_squadron_only_keys(&serde_json::json!({"squadron_held": false})).is_err());
        assert!(refuse_squadron_only_keys(&serde_json::json!({"custom_vipers": {"s": {"paper_here": true}}})).is_err());
        assert!(refuse_squadron_only_keys(&serde_json::json!({"custom_vipers": {"s": {"max_exposure_here_usdc": "5"}}})).is_err());
        assert!(refuse_squadron_only_keys(&serde_json::json!({"custom_vipers": {"s": {"live": true}}})).is_ok());
        assert!(refuse_squadron_only_keys(&serde_json::json!({"enable_maker": true})).is_ok());
    }

    /// [E102a] The global reconcile forces live and cap but keeps a squadron's
    /// own Paper here, and older rows load with both new fields off.
    #[test]
    fn e102a_reconcile_keeps_paper_here_and_old_rows_load() {
        let mut global = DynamicConfig::default();
        global.custom_vipers.insert("sniper".into(), CustomViperConfig { live: true, ..Default::default() });
        let mut sq = DynamicConfig::default();
        sq.custom_vipers.insert("sniper".into(), CustomViperConfig { live: false, paper_here: true, ..Default::default() });
        reconcile_global_semantics(&mut sq, &global);
        assert!(sq.custom_vipers["sniper"].live);
        assert!(sq.custom_vipers["sniper"].paper_here, "a squadron's own Paper here survives the reconcile");

        let mut v = serde_json::to_value(DynamicConfig::default()).unwrap();
        v.as_object_mut().unwrap().remove("squadron_held");
        let out: DynamicConfig = serde_json::from_value(v).unwrap();
        assert!(!out.squadron_held, "an older saved row is not held");
        assert!(!out.held_reviewed, "an older saved row has not been through the held rule");
        let c: CustomViperConfig = serde_json::from_value(serde_json::json!({"live": true})).unwrap();
        assert!(!c.paper_here);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [B129] A global row written before 1.8.6 carries the old Anchor
    /// defaults; the loader moves exactly those three to the compiled ones and
    /// leaves anything the operator set by hand.
    #[test]
    fn pre_1_8_6_anchor_defaults_move_to_the_shipped_ones_and_hand_set_values_stay() {
        let mut cfg = DynamicConfig::default();
        cfg.anchor_min_secs_to_close = 300;
        cfg.anchor_take_profit_pct = dec!(1.00);
        cfg.anchor_exit_fair_edge = dec!(0.02);
        let moved = migrate_moved_anchor_defaults(&mut cfg);
        assert_eq!(moved, vec!["anchor_min_secs_to_close", "anchor_take_profit_pct", "anchor_exit_fair_edge"]);
        assert_eq!(cfg.anchor_min_secs_to_close, config::ANCHOR_MIN_SECS_TO_CLOSE);
        assert_eq!(cfg.anchor_take_profit_pct, config::ANCHOR_TAKE_PROFIT_PCT);
        assert_eq!(cfg.anchor_exit_fair_edge, config::ANCHOR_EXIT_FAIR_EDGE);

        // Already on the shipped defaults: nothing to do.
        assert!(migrate_moved_anchor_defaults(&mut cfg).is_empty());

        // Hand-set values are not the old defaults and stay, while the one
        // field still at its old default moves on its own.
        let mut cfg = DynamicConfig::default();
        cfg.anchor_min_secs_to_close = 900;
        cfg.anchor_take_profit_pct = dec!(0.70);
        cfg.anchor_exit_fair_edge = dec!(0.02);
        assert_eq!(migrate_moved_anchor_defaults(&mut cfg), vec!["anchor_exit_fair_edge"]);
        assert_eq!(cfg.anchor_min_secs_to_close, 900);
        assert_eq!(cfg.anchor_take_profit_pct, dec!(0.70));
        assert_eq!(cfg.anchor_exit_fair_edge, config::ANCHOR_EXIT_FAIR_EDGE);

        // A stored row spells the old defaults at whatever scale it was saved
        // with ("1", "1.000000", "0.020"): the compare is numeric. The exit
        // switch itself is never touched, as the release note promises.
        let mut row = serde_json::to_value(DynamicConfig::default()).unwrap();
        for (k, v) in [
            ("anchor_min_secs_to_close", serde_json::json!(300)),
            ("anchor_take_profit_pct", serde_json::json!("1")),
            ("anchor_exit_fair_edge", serde_json::json!("0.020")),
            ("anchor_exit_enabled", serde_json::json!(true)),
        ] {
            row[k] = v;
        }
        let mut cfg: DynamicConfig = serde_json::from_value(row).unwrap();
        assert_eq!(migrate_moved_anchor_defaults(&mut cfg).len(), 3);
        assert_eq!(cfg.anchor_take_profit_pct, config::ANCHOR_TAKE_PROFIT_PCT);
        assert_eq!(cfg.anchor_exit_fair_edge, config::ANCHOR_EXIT_FAIR_EDGE);
        assert!(cfg.anchor_exit_enabled);
    }

    /// Config rows persist in SQLite across deploys, so every row written before
    /// a field existed must still deserialize — `apply_patch` and the loader at
    /// boot both go through `serde_json::from_*` against the full struct, and a
    /// missing `#[serde(default)]` turns an old row into a hard startup failure
    /// rather than a silent fallback.
    ///
    /// Built by serializing the current struct and *deleting* the new keys,
    /// which is exactly what an older row looks like on disk. Only fields added
    /// after the schema settled carry `#[serde(default)]` — the core ones are
    /// required — so an empty object is not a valid stand-in for a legacy row.
    /// The reverse direction: a persisted row written BEFORE the self-retraining
    /// GBoost classifier and its shadow mode were removed still carries their
    /// 23 knobs (production's `dynamic_config` and `squadron_configs` rows do,
    /// as of 2026-09-13). They must load, with the unknown keys dropped and
    /// the plan B knobs intact, on both the global and the squadron path
    /// (`serde_json::from_str::<DynamicConfig>` in each), and through the
    /// PATCH merge, which re-serializes the current config and inserts the
    /// patch's keys before deserializing.
    #[test]
    fn a_config_row_carrying_the_retired_gboost_knobs_still_loads() {
        let mut stored = serde_json::to_value(DynamicConfig::default()).unwrap();
        let obj = stored.as_object_mut().unwrap();
        obj.insert("gboost_planb_margin".into(), serde_json::json!("0.12"));
        for (k, v) in [
            ("gboost_shadow_mode", serde_json::json!(false)),
            ("gboost_budget", serde_json::json!("0.80")),
            ("gboost_iteration_limit", serde_json::json!(1000)),
            ("gboost_entry_threshold", serde_json::json!("0.72")),
            ("gboost_stop_loss_pct", serde_json::json!("0.075")),
            ("gboost_target_profit_pct", serde_json::json!("0.12")),
            ("gboost_max_yes_entry_price", serde_json::json!("0.55")),
            ("gboost_max_no_entry_price", serde_json::json!("0.45")),
            ("gboost_min_entry_price", serde_json::json!("0.40")),
            ("gboost_obi_adverse_block", serde_json::json!("-0.60")),
            ("gboost_obi_exhaustion_block", serde_json::json!("0.80")),
            ("gboost_min_edge_from_fair", serde_json::json!("0.04")),
            ("gboost_min_hist_vol", serde_json::json!("0.0010")),
            ("gboost_min_net_profit_usdc", serde_json::json!("0.15")),
            ("gboost_min_secs_to_expiry", serde_json::json!(900)),
            ("gboost_signal_exit_threshold", serde_json::json!("0.50")),
            ("gboost_concept_drift_threshold", serde_json::json!("22.0")),
            ("gboost_drift_consecutive_required", serde_json::json!(3)),
            ("gboost_drift_stable_clear_required", serde_json::json!(2)),
            ("gboost_label_max_age_hours", serde_json::json!(48)),
            ("gboost_structural_min_trees", serde_json::json!(5)),
            ("gboost_holdout_min_skill", serde_json::json!("0.05")),
            ("gboost_holdout_min_independent", serde_json::json!(12)),
        ] {
            assert!(obj.insert(k.into(), v).is_none(), "{k} must no longer be a DynamicConfig field");
        }
        let json = serde_json::to_string(&stored).unwrap();

        // The global and squadron load paths.
        let cfg: DynamicConfig = serde_json::from_str(&json).expect("a row with retired keys must still load");
        assert_eq!(cfg.gboost_planb_margin, rust_decimal_macros::dec!(0.12), "the plan B knobs survive beside the retired keys");
        assert!(cfg.enable_gboost == DynamicConfig::default().enable_gboost);
        // Nothing retired is written back: the next save drops the keys for good.
        let saved = serde_json::to_value(&cfg).unwrap();
        assert!(!saved.as_object().unwrap().contains_key("gboost_shadow_mode"));
        assert!(!saved.as_object().unwrap().contains_key("gboost_min_hist_vol"));

        // The PATCH merge (`apply_patch_as`): current config re-serialized,
        // patch keys inserted verbatim, then deserialized. A stale client
        // patching a retired key is ignored rather than rejected.
        let mut merged = serde_json::to_value(DynamicConfig::default()).unwrap();
        for (k, v) in serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(
            r#"{"gboost_shadow_mode": true, "gboost_min_hist_vol": "0.0015", "gboost_planb_margin": "0.15"}"#,
        ).unwrap() {
            merged.as_object_mut().unwrap().insert(k, v);
        }
        let patched: DynamicConfig = serde_json::from_value(merged).expect("a patch naming retired keys still applies");
        assert_eq!(patched.gboost_planb_margin, rust_decimal_macros::dec!(0.15));
    }

    #[test]
    fn the_daily_drawdown_limit_is_instance_level_and_never_negative() {
        assert!(GLOBAL_SEMANTICS_KEYS.contains(&"max_daily_drawdown_usdc"));
        let mut row = DynamicConfig::default();
        row.max_daily_drawdown_usdc = rust_decimal_macros::dec!(50);
        let mut global = DynamicConfig::default();
        global.max_daily_drawdown_usdc = rust_decimal_macros::dec!(15);
        assert!(reconcile_global_semantics(&mut row, &global).contains(&"max_daily_drawdown_usdc"));
        assert_eq!(row.max_daily_drawdown_usdc, rust_decimal_macros::dec!(15));
        for bad in [serde_json::json!({"max_daily_drawdown_usdc": "-5"}), serde_json::json!({"max_daily_drawdown_usdc": -0.5})] {
            assert!(refuse_negative_drawdown_limit(&bad).unwrap_err().to_string().contains("negative"), "{bad}");
        }
        for ok in [serde_json::json!({"max_daily_drawdown_usdc": "0"}), serde_json::json!({"max_daily_drawdown_usdc": 15}), serde_json::json!({"ghost_mode": true})] {
            assert!(refuse_negative_drawdown_limit(&ok).is_ok(), "{ok}");
        }
    }

    #[test]
    fn a_script_cap_above_its_manifest_is_refused() {
        let ceiling = |name: &str| (name == "sniper").then(|| rust_decimal_macros::dec!(10));
        let over = serde_json::json!({"custom_vipers": {"sniper": {"max_exposure_usdc": "11"}}});
        let msg = refuse_cap_above(&over, ceiling).unwrap_err().to_string();
        assert!(msg.contains("$11") && msg.contains("$10") && msg.contains("Build a Viper"), "{msg}");
        assert!(refuse_cap_above(&serde_json::json!({"custom_vipers": {"sniper": {"max_exposure_usdc": 10.5}}}), ceiling).is_err());
        for ok in [
            serde_json::json!({"custom_vipers": {"sniper": {"max_exposure_usdc": "10"}}}),
            serde_json::json!({"custom_vipers": {"sniper": {"max_exposure_usdc": null}}}),
            serde_json::json!({"custom_vipers": {"sniper": {"live": true, "params": {"contracts": 11}}}}),
            serde_json::json!({"custom_vipers": {"sniper": null}}),
            serde_json::json!({"custom_vipers": {"not_loaded": {"max_exposure_usdc": "500"}}}),
            serde_json::json!({"ghost_mode": true}),
        ] {
            assert!(refuse_cap_above(&ok, ceiling).is_ok(), "{ok}");
        }
    }

    #[test]
    fn a_config_row_predating_the_newest_knobs_still_loads() {
        let mut legacy = serde_json::to_value(DynamicConfig::default()).unwrap();
        let obj = legacy.as_object_mut().unwrap();
        for added in [
            "fairvalue_stop_model_confirm_frac", "arb_settle_grace_secs", "fairvalue_settle_snipe_hold",
            "fairvalue_resting_tp_enabled", "momentum_resting_tp_enabled",
            "momentum_max_break_even_win_rate", "momentum_break_even_gate_enforce",
            "fairvalue_settle_hold_secs", "fairvalue_settle_hold_min_prob",
            "fairvalue_bail_secs", "fairvalue_bail_prob", "fairvalue_min_exit_bid",
            "fairvalue_stop_counterfactual_record",
            "convergence_max_fee_to_target_ratio", "convergence_tp_fee_margin_mult", "convergence_resting_tp_enabled", "convergence_shadow_enabled",
            "gboost_planb_trade_size_usdc", "gboost_planb_margin", "gboost_planb_side_margin", "gboost_planb_take_profit_pct", "gboost_planb_stop_loss_pct", "gboost_planb_tp_ceiling",
            "gboost_planb_min_ask", "gboost_planb_max_ask", "gboost_planb_first_minute", "gboost_planb_last_minute",
            "gboost_resting_tp_enabled",
            "time_decay_lone_leg_stop_spread_mult", "time_decay_gate_dwell_secs",
            "gboost_planb_training_enabled", "gboost_planb_auto_adopt", "gboost_planb_train_window_days", "gboost_planb_holdout_days",
            "gboost_planb_retrain_hours", "gboost_planb_gate_min_trades", "gboost_planb_gate_min_win_rate", "gboost_planb_budget",
            "momentum_catastrophic_persist_secs", "momentum_scaled_sizing_enabled",
            "momentum_decay_exit_fraction", "momentum_decay_fee_margin_mult",
            "gboost_planb_exit_posture", "gboost_planb_held_exposure_usdc",
            "gboost_planb_shadow_min_trades", "gboost_planb_shadow_min_win_rate", "gboost_planb_probation_trade_size_usdc",
            "momentum_window_open_warmup_secs",
            "momentum_event_times_et", "momentum_event_blackout_before_secs", "momentum_event_blackout_after_secs",
            "momentum_catastrophic_grace_secs",
            "bookline_enabled",
            "bookline_base_edge",
            "bookline_min_edge",
            "bookline_edge_taper_secs",
            "bookline_drift_mult",
            "bookline_min_consensus",
            "bookline_min_books",
            "bookline_max_dispersion",
            "bookline_max_feed_age_secs",
            "bookline_pull_feed_age_secs",
            "bookline_pull_on_adverse_drift",
            "bookline_pull_before_start_secs",
            "bookline_trade_size_usdc",
            "bookline_max_exposure_usdc",
            "anchor_enabled", "anchor_contracts", "anchor_max_exposure_usdc", "anchor_min_edge", "anchor_max_z",
            "anchor_min_z", "anchor_max_basis_sigmas",
            "anchor_min_entry_price", "anchor_max_entry_price", "anchor_min_secs_to_close", "anchor_max_secs_to_close",
            "anchor_min_age_secs", "anchor_max_age_secs", "anchor_min_samples", "anchor_min_span_secs",
            "anchor_obi_adverse_block",
            "anchor_max_vol_annualized",
            "anchor_max_adverse_drift_pct",
            "anchor_entry_dwell_secs",
            "anchor_record_only", "anchor_favorite_mode",
            "anchor_favorite_min_price", "anchor_favorite_max_price", "anchor_favorite_minutes_left",
            "anchor_exit_enabled", "anchor_take_profit_pct", "anchor_exit_fair_edge",
            "sniper_enabled", "sniper_contracts", "sniper_max_exposure_usdc", "sniper_min_ask",
            "sniper_max_ask", "sniper_hold_floor", "sniper_hold_secs", "sniper_window_secs",
            "sniper_min_z", "sniper_z_recent_vol", "sniper_z_hold_secs", "sniper_exit_on_cross",
            "helm_enabled", "helm_live_enabled", "helm_max_exposure_usdc",
            "helm_max_open_intents", "helm_entry_window_secs", "helm_min_secs_to_close",
            "helm_fee_verdict_enforce", "helm_fee_max_ratio", "helm_fee_max_notional_pct",
            "helm_critique_timeout_secs", "helm_calibration_min_resolved",
            "squadron_retire_linger_secs",
            "ultra_short_market_enabled",
            "max_daily_drawdown_usdc",
            "external_orders_enabled", "external_max_order_usdc", "external_max_open_usdc", "external_max_orders_per_min",
            "bookline_max_open_markets",
            "bookline_resting_tp_edge",
            "bookline_board_lane_enabled",
            "bookline_board_max_open_markets",
            "bookline_board_base_edge",
            "bookline_board_min_edge",
            "bookline_board_edge_taper_secs",
            "bookline_board_drift_mult",
            "bookline_board_min_consensus",
            "bookline_board_min_books",
            "bookline_board_max_dispersion",
            "bookline_board_max_feed_age_secs",
            "bookline_board_pull_feed_age_secs",
            "bookline_board_pull_on_adverse_drift",
            "bookline_board_pull_before_start_secs",
        ] {
            assert!(obj.remove(added).is_some(), "{added} must be a serialized field");
        }
        let cfg: DynamicConfig =
            serde_json::from_value(legacy).expect("an old persisted row must still deserialize");

        // [E132] An install from before the Closing Sniper keeps it, and the
        // 15-minute market it needs, off: only a fresh install's defaults arm it.
        assert!(!cfg.sniper_enabled, "an old row must not switch the sniper on");
        assert!(!cfg.ultra_short_market_enabled, "an old row must not open the 15-minute market");
        assert_eq!(cfg.sniper_contracts, config::SNIPER_CONTRACTS);
        assert_eq!(cfg.sniper_window_secs, crate::venues::SNIPER_WINDOW_SECS);
        assert_eq!(cfg.sniper_hold_secs, crate::venues::SNIPER_HOLD_SECS);
        assert!(cfg.sniper_min_z.is_zero() && !cfg.sniper_z_recent_vol, "an old row must not gain a floor");
        assert_eq!(cfg.sniper_z_hold_secs, 10, "a floor already set gains the hold");
        assert!(!cfg.sniper_exit_on_cross, "an old row must not gain an exit");
        assert_eq!(cfg.momentum_resting_tp_enabled, config::MOMENTUM_RESTING_TP_ENABLED);
        assert_eq!(cfg.momentum_max_break_even_win_rate, config::MOMENTUM_MAX_BREAK_EVEN_WIN_RATE);
        assert_eq!(cfg.momentum_break_even_gate_enforce, config::MOMENTUM_BREAK_EVEN_GATE_ENFORCE);
        assert_eq!(cfg.momentum_catastrophic_persist_secs, config::MOMENTUM_CATASTROPHIC_PERSIST_SECS);
        assert_eq!(cfg.momentum_scaled_sizing_enabled, config::ENABLE_KELLY_SIZING);
        assert_eq!(cfg.gboost_planb_exit_posture, config::GBOOST_PLANB_EXIT_POSTURE);
        assert_eq!(cfg.gboost_planb_held_exposure_usdc, config::GBOOST_PLANB_HELD_EXPOSURE_USDC);
        assert_eq!(cfg.gboost_planb_shadow_min_trades, config::GBOOST_PLANB_SHADOW_MIN_TRADES);
        assert_eq!(cfg.momentum_window_open_warmup_secs, config::MOMENTUM_WINDOW_OPEN_WARMUP_SECS);
        assert_eq!(cfg.momentum_event_times_et, config::MOMENTUM_EVENT_TIMES_ET);
        assert_eq!(cfg.momentum_event_blackout_before_secs, config::MOMENTUM_EVENT_BLACKOUT_BEFORE_SECS);
        assert_eq!(cfg.momentum_event_blackout_after_secs, config::MOMENTUM_EVENT_BLACKOUT_AFTER_SECS);
        assert_eq!(cfg.momentum_catastrophic_grace_secs, config::MOMENTUM_CATASTROPHIC_GRACE_SECS);
        assert_eq!(cfg.bookline_enabled, config::BOOKLINE_ENABLED);
        assert_eq!(cfg.bookline_min_consensus, config::BOOKLINE_MIN_CONSENSUS);
        assert_eq!(cfg.bookline_max_open_markets, config::BOOKLINE_MAX_OPEN_MARKETS);
        assert_eq!(cfg.bookline_board_lane_enabled, config::BOOKLINE_BOARD_LANE_ENABLED);
        assert_eq!(cfg.bookline_board_max_open_markets, config::BOOKLINE_BOARD_MAX_OPEN_MARKETS);
        assert_eq!(cfg.gboost_planb_shadow_min_win_rate, config::GBOOST_PLANB_SHADOW_MIN_WIN_RATE);
        assert_eq!(cfg.gboost_planb_probation_trade_size_usdc, config::GBOOST_PLANB_PROBATION_TRADE_SIZE_USDC);
        assert_eq!(cfg.momentum_decay_exit_fraction, config::MOMENTUM_DECAY_EXIT_FRACTION);
        assert_eq!(cfg.momentum_decay_fee_margin_mult, config::MOMENTUM_DECAY_FEE_MARGIN_MULT);
        assert_eq!(cfg.convergence_max_fee_to_target_ratio, config::CONVERGENCE_MAX_FEE_TO_TARGET_RATIO);
        assert_eq!(cfg.convergence_tp_fee_margin_mult, config::CONVERGENCE_TP_FEE_MARGIN_MULT);
        assert_eq!(cfg.convergence_resting_tp_enabled, config::CONVERGENCE_RESTING_TP_ENABLED);

        assert_eq!(
            cfg.fairvalue_stop_model_confirm_frac,
            config::FAIRVALUE_STOP_MODEL_CONFIRM_FRAC
        );
        assert_eq!(cfg.arb_settle_grace_secs, config::ARB_SETTLE_GRACE_SECS);
        assert_eq!(cfg.fairvalue_settle_snipe_hold, config::FAIRVALUE_SETTLE_SNIPE_HOLD);
        assert_eq!(cfg.fairvalue_resting_tp_enabled, config::FAIRVALUE_RESTING_TP_ENABLED);
        assert_eq!(cfg.fairvalue_stop_counterfactual_record, config::FAIRVALUE_STOP_COUNTERFACTUAL_RECORD);
    }

    /// The orphan settle grace is a naked-exposure window, so it must stay well
    /// inside the post-flatten late-fill watch that backstops it — if the grace
    /// ever outgrew that watch, committing to a repair would no longer be
    /// covered by the mechanism that makes a short grace safe.
    #[test]
    fn the_settle_grace_stays_inside_its_backstop() {
        let grace = DynamicConfig::default().arb_settle_grace_secs;
        assert!(grace > 0, "a zero grace would flatten on an unsettled balance read");
        assert!(
            grace < 20,
            "grace {grace}s must stay under ARBITER_LATE_FILL_WATCH_SECS (20s), \
             the watcher that bounds the cost of committing early"
        );
    }
}

#[cfg(test)]
mod build_cap_tests {
    use super::*;

    /// The drift guard. `BUILD_CAPPED_KEYS` is the declared list, `build_cap_for`
    /// is what the LLM validator consults, and `apply_build_caps` is what the
    /// read path enforces. A cap added to only some of the three is precisely
    /// the shape of the 2026-08-29 defect, so this proves all three agree by
    /// pushing every declared key above its cap and watching it come back.
    #[test]
    fn build_caps_cover_every_declared_key() {
        for key in BUILD_CAPPED_KEYS {
            let cap = build_cap_for(key)
                .unwrap_or_else(|| panic!("{key} is declared capped but build_cap_for returns None"));

            let mut value = serde_json::to_value(DynamicConfig::default()).expect("serializes");
            let over = cap + Decimal::ONE;
            value[*key] = serde_json::Value::String(over.to_string());

            let mut cfg: DynamicConfig =
                serde_json::from_value(value).unwrap_or_else(|e| panic!("{key}: {e}"));
            apply_build_caps(&mut cfg);

            let after = serde_json::to_value(&cfg).expect("serializes");
            let got: Decimal = after[*key]
                .as_str()
                .and_then(|s| s.parse().ok())
                .unwrap_or_else(|| panic!("{key} is not a Decimal-shaped field"));
            assert_eq!(got, cap, "apply_build_caps does not enforce the cap on {key}");
        }
    }

    /// The lone-leg stop is not capped, on purpose: a lone leg's worst case is
    /// its notional at any setting, so a tighter stop only realizes more
    /// partial losses as taker fees. The AMI bakes the conservative constant
    /// (0.08), and on 2026-10-01 the cap clamped production's balanced 0.10 to
    /// it silently. Raising it through the UI must stick; the other three caps
    /// stay exactly as they were.
    #[test]
    fn the_lone_leg_stop_is_not_build_capped() {
        assert!(!BUILD_CAPPED_KEYS.contains(&"time_decay_lone_leg_stop_pct"));
        assert_eq!(build_cap_for("time_decay_lone_leg_stop_pct"), None);
        let mut cfg = DynamicConfig::default();
        cfg.time_decay_lone_leg_stop_pct = config::TIME_DECAY_LONE_LEG_STOP_LOSS_PERCENT + Decimal::new(5, 2);
        let raised = cfg.time_decay_lone_leg_stop_pct;
        apply_build_caps(&mut cfg);
        assert_eq!(cfg.time_decay_lone_leg_stop_pct, raised, "a raised lone-leg stop must survive the caps");
        assert_eq!(BUILD_CAPPED_KEYS, &["time_decay_max_entry_price", "time_decay_stop_loss_pct", "momentum_stop_loss_pct"]);
    }

    /// The 2026-10-01 production finding. Balanced was applied, 241 of 244 keys
    /// took, and the three capped ones sat at the conservative constants because
    /// the AMI bakes the conservative template and the cap was that template's
    /// default. A ceiling is identical across the templates and above the
    /// aggressive default, so every profile's own values must pass the caps
    /// untouched on every build, and must not be refused by PATCH either.
    #[test]
    fn every_profile_value_survives_the_build_caps() {
        let profiles: serde_json::Value =
            serde_json::from_str(include_str!("../profiles.json")).expect("profiles.json parses");
        let profiles = profiles["profiles"].as_object().expect("profiles object");
        assert_eq!(profiles.len(), 3);
        for (name, profile) in profiles {
            let values = &profile["values"];
            let mut base = serde_json::to_value(DynamicConfig::default()).expect("serializes");
            for (k, v) in values.as_object().expect("values object") { base[k] = v.clone(); }
            let mut cfg: DynamicConfig =
                serde_json::from_value(base).unwrap_or_else(|e| panic!("profile '{name}': {e}"));
            let clamps = apply_build_caps(&mut cfg);
            assert!(clamps.is_empty(), "profile '{name}' is lowered by the build caps: {clamps:?}");
            let refused = ceiling_violations(values);
            assert!(refused.is_empty(), "profile '{name}' would be refused by PATCH: {refused:?}");
            // The US fee tier is the operator's account fact: a profile must
            // not carry it, or applying one would reset the operator's tier.
            assert!(values.get("us_taker_fee_rate").is_none(), "profile '{name}' sets the account's US fee tier");
            assert!(refuse_fee_floor_violations(values).is_ok());
        }
        // The two live stops this test exists for, by name and value.
        let balanced = &profiles["balanced"]["values"];
        assert_eq!(balanced["momentum_stop_loss_pct"].as_str(), Some("0.11"));
        assert_eq!(balanced["time_decay_stop_loss_pct"].as_str(), Some("0.05"));
    }

    /// A write above the ceiling is refused with the key and ceiling named; one
    /// at the ceiling passes; uncapped keys are the schema range's business.
    #[test]
    fn a_patch_above_the_ceiling_is_refused_and_one_at_it_passes() {
        let cap = build_cap_for("momentum_stop_loss_pct").expect("capped");
        let over = serde_json::json!({
            "momentum_stop_loss_pct": (cap + Decimal::new(1, 2)).to_string(),
            "enable_momentum": true,
        });
        let v = ceiling_violations(&over);
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].key, "momentum_stop_loss_pct");
        assert_eq!(v[0].ceiling, cap);
        assert!(refuse_ceiling_violations(&over).unwrap_err().to_string().contains("momentum_stop_loss_pct"));
        assert!(ceiling_violations(&serde_json::json!({"momentum_stop_loss_pct": cap.to_string()})).is_empty());
        assert!(refuse_ceiling_violations(&serde_json::json!({"momentum_stop_loss_pct": cap})).is_ok(), "a JSON number is read too");
        assert!(ceiling_violations(&serde_json::json!({"time_decay_lone_leg_stop_pct": "0.9"})).is_empty());
    }

    /// A stored value above the ceiling (a later build lowered it) is clamped
    /// on load and reported, never silently.
    #[test]
    fn a_load_above_the_ceiling_is_clamped_and_reported() {
        let cap = config::MOMENTUM_STOP_LOSS_CEILING;
        let mut cfg = DynamicConfig::default();
        cfg.momentum_stop_loss_pct = cap + Decimal::ONE;
        let clamps = apply_build_caps(&mut cfg);
        assert_eq!(clamps, vec![CeilingClamp { key: "momentum_stop_loss_pct", configured: cap + Decimal::ONE, ceiling: cap }]);
        assert_eq!(cfg.momentum_stop_loss_pct, cap);
        assert!(apply_build_caps(&mut cfg).is_empty(), "at the ceiling nothing is reported");
    }

    /// A cap must never RAISE a value. "Stricter wins" is one-way.
    #[test]
    fn a_value_under_the_cap_is_left_alone() {
        for key in BUILD_CAPPED_KEYS {
            let cap = build_cap_for(key).expect("declared");
            let under = cap / Decimal::TWO;

            let mut value = serde_json::to_value(DynamicConfig::default()).expect("serializes");
            value[*key] = serde_json::Value::String(under.to_string());
            let mut cfg: DynamicConfig = serde_json::from_value(value).expect("deserializes");
            apply_build_caps(&mut cfg);

            let after = serde_json::to_value(&cfg).expect("serializes");
            let got: Decimal = after[*key].as_str().and_then(|s| s.parse().ok()).expect("decimal");
            assert_eq!(got, under, "apply_build_caps raised {key} toward its cap");
        }
    }

    #[test]
    fn an_uncapped_field_reports_no_cap() {
        assert!(build_cap_for("maker_max_entry_price").is_none());
        assert!(build_cap_for("not_a_field_at_all").is_none());
    }

    /// Applying the caps twice must equal applying them once.
    #[test]
    fn applying_the_caps_is_idempotent() {
        let mut once = DynamicConfig::default();
        once.time_decay_max_entry_price = Decimal::ONE;
        apply_build_caps(&mut once);
        let mut twice = once.clone();
        apply_build_caps(&mut twice);
        assert_eq!(
            serde_json::to_value(&once).unwrap(),
            serde_json::to_value(&twice).unwrap(),
        );
    }
}

#[cfg(test)]
mod global_semantics_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// Drift guard, matching `build_caps_cover_every_declared_key`. Every key in
    /// `GLOBAL_SEMANTICS_KEYS` must actually be reconciled by the function; a key
    /// declared but not handled is a field that silently stays divergent, which
    /// is precisely the 2026-08-29 failure.
    #[test]
    fn reconciles_every_declared_key() {
        for key in GLOBAL_SEMANTICS_KEYS {
            let global = DynamicConfig::default();
            let mut value = serde_json::to_value(&global).expect("serializes");

            // Flip the declared key so it disagrees with global.
            match &value[*key] {
                serde_json::Value::Bool(b) => value[*key] = serde_json::Value::Bool(!b),
                serde_json::Value::Number(n) => {
                    let bumped = n.as_u64().expect("an unsigned count") + 1;
                    value[*key] = serde_json::Value::from(bumped);
                }
                // A Decimal serializes as a string: move it to a different amount.
                serde_json::Value::String(s) => {
                    let d: Decimal = s.parse().unwrap_or_else(|e| panic!("{key}: {s}: {e}"));
                    value[*key] = serde_json::Value::String((d + dec!(7)).to_string());
                }
                other => panic!(
                    "{key} is {other:?}, which this test cannot flip — extend the test \
                     when adding a global-semantics field of a new type"
                ),
            }

            let mut cfg: DynamicConfig =
                serde_json::from_value(value).unwrap_or_else(|e| panic!("{key}: {e}"));
            let corrected = reconcile_global_semantics(&mut cfg, &global);

            assert!(corrected.contains(key), "{key} declared but not reconciled");
            let after = serde_json::to_value(&cfg).expect("serializes");
            let want = serde_json::to_value(&global).expect("serializes");
            assert_eq!(after[*key], want[*key], "{key} still disagrees after reconciliation");
        }
    }

    /// The exact production state: global says live, the squadron says ghost.
    /// The squadron must lose.
    #[test]
    fn a_ghosting_squadron_under_a_live_global_is_forced_live() {
        let mut global = DynamicConfig::default();
        global.ghost_mode = false;
        let mut squadron = DynamicConfig::default();
        squadron.ghost_mode = true;

        let corrected = reconcile_global_semantics(&mut squadron, &global);
        assert_eq!(corrected, vec!["ghost_mode"]);
        assert!(!squadron.ghost_mode, "squadron kept simulating under a live global");
    }

    /// And the safe direction too: a global set to ghost must pull a squadron
    /// back out of live trading, not only the other way around.
    #[test]
    fn a_live_squadron_under_a_ghost_global_is_forced_to_ghost() {
        let mut global = DynamicConfig::default();
        global.ghost_mode = true;
        let mut squadron = DynamicConfig::default();
        squadron.ghost_mode = false;

        let corrected = reconcile_global_semantics(&mut squadron, &global);
        assert_eq!(corrected, vec!["ghost_mode"]);
        assert!(squadron.ghost_mode, "squadron stayed live under a ghost global");
    }

    /// E75, the first customer's trap: "Take the Helm" deploys a squadron per
    /// market, seeded from a global row Setup could not arm. Now the operator
    /// turns Live Orders on once, in Setup, and every Helm squadron's row says
    /// so on its next read, whatever its own row held.
    #[test]
    fn a_helm_squadron_follows_the_instance_live_switch_both_ways() {
        let mut global = DynamicConfig::default();
        global.helm_live_enabled = true;
        global.helm_max_open_intents = 4;
        let mut squadron = DynamicConfig::default();
        squadron.helm_live_enabled = false;
        squadron.helm_max_open_intents = 2;

        let corrected = reconcile_global_semantics(&mut squadron, &global);
        assert_eq!(corrected, vec!["helm_live_enabled", "helm_max_open_intents"]);
        assert!(squadron.helm_live_enabled, "a new Helm squadron stayed unarmed under an armed instance");
        assert_eq!(squadron.helm_max_open_intents, 4);

        // And disarming the instance disarms a squadron that was armed by hand.
        global.helm_live_enabled = false;
        let corrected = reconcile_global_semantics(&mut squadron, &global);
        assert_eq!(corrected, vec!["helm_live_enabled"]);
        assert!(!squadron.helm_live_enabled);
    }

    /// Agreement is silent: reconciliation must report nothing when there is
    /// nothing to correct, or every config read logs a warning.
    #[test]
    fn agreement_reports_no_corrections() {
        let global = DynamicConfig::default();
        let mut squadron = DynamicConfig::default();
        assert!(reconcile_global_semantics(&mut squadron, &global).is_empty());
    }

    /// The write-path chokepoint. Every squadron-row writer funnels through
    /// `apply_squadron_patch_as`, so reconciling AFTER the merge is what stops a
    /// caller reintroducing a divergence the read path would only mask later.
    /// This asserts the ordering property the fix depends on: merging a patch
    /// that sets an instance-level field, then reconciling, yields the global
    /// value rather than the patch's.
    #[test]
    fn a_patch_cannot_reintroduce_a_divergence_after_reconciliation() {
        let mut global = DynamicConfig::default();
        global.ghost_mode = false;

        // Start from an already-reconciled base, as `load_for_squadron` returns.
        let mut merged = DynamicConfig::default();
        merged.ghost_mode = false;
        assert!(reconcile_global_semantics(&mut merged, &global).is_empty());

        // A squadron-scoped patch layers ghost_mode back on.
        merged.ghost_mode = true;

        // Reconciling after the merge is what makes the write safe.
        let overridden = reconcile_global_semantics(&mut merged, &global);
        assert_eq!(overridden, vec!["ghost_mode"]);
        assert!(!merged.ghost_mode, "a squadron patch escaped the chokepoint");
    }

    /// Reconciliation is scoped: it must not touch a squadron's own risk
    /// settings, which are legitimately per-squadron.
    #[test]
    fn per_squadron_risk_settings_are_left_alone() {
        let global = DynamicConfig::default();
        let mut squadron = DynamicConfig::default();
        squadron.maker_max_entry_price = dec!(0.61);
        squadron.momentum_max_exposure_usdc = dec!(42);

        reconcile_global_semantics(&mut squadron, &global);
        assert_eq!(squadron.maker_max_entry_price, dec!(0.61));
        assert_eq!(squadron.momentum_max_exposure_usdc, dec!(42));
    }
}

#[cfg(test)]
mod exit_retry_cooldown_tests {
    use super::*;

    /// Promoting the constant to a knob must not move the default: a knob that
    /// silently ships a new value is two changes wearing one hat. The shipped
    /// pace stays exactly `config::EXIT_RETRY_COOLDOWN_SECS`.
    #[test]
    fn the_knob_defaults_to_the_compile_time_constant_and_changes_no_behavior() {
        let dc = DynamicConfig::default();
        assert_eq!(dc.exit_retry_cooldown_secs, config::EXIT_RETRY_COOLDOWN_SECS);
        assert_eq!(dc.exit_retry_cooldown_secs_floored(), config::EXIT_RETRY_COOLDOWN_SECS);
        // A persisted config written before the field existed — yesterday's
        // full record, minus this key — reads the same.
        let mut legacy = serde_json::to_value(DynamicConfig::default()).unwrap();
        legacy.as_object_mut().unwrap().remove("exit_retry_cooldown_secs");
        let legacy: DynamicConfig = serde_json::from_value(legacy).expect("pre-field config parses");
        assert_eq!(legacy.exit_retry_cooldown_secs_floored(), config::EXIT_RETRY_COOLDOWN_SECS);
    }

    /// The Control Tower PATCH path merges JSON and never runs `apply_build_caps`,
    /// so a value below the floor CAN be persisted. The read must clamp it: an
    /// operator who patches 0 gets one attempt per second, not twenty.
    #[test]
    fn a_patched_value_below_the_floor_is_clamped_where_it_is_read() {
        let mut v = serde_json::to_value(DynamicConfig::default()).unwrap();
        v["exit_retry_cooldown_secs"] = serde_json::json!(0);
        let patched: DynamicConfig = serde_json::from_value(v).expect("patched config parses");
        assert_eq!(patched.exit_retry_cooldown_secs, 0, "the raw field keeps what was patched");
        assert_eq!(patched.exit_retry_cooldown_secs_floored(), EXIT_RETRY_COOLDOWN_FLOOR_SECS);
    }

    /// Above the floor the operator's value is honored as-is.
    #[test]
    fn a_value_at_or_above_the_floor_is_used_unchanged() {
        let mut dc = DynamicConfig::default();
        dc.exit_retry_cooldown_secs = 2;
        assert_eq!(dc.exit_retry_cooldown_secs_floored(), 2);
        dc.exit_retry_cooldown_secs = EXIT_RETRY_COOLDOWN_FLOOR_SECS;
        assert_eq!(dc.exit_retry_cooldown_secs_floored(), EXIT_RETRY_COOLDOWN_FLOOR_SECS);
    }

    /// Every registry name must resolve to its own flag: a name that fell
    /// through to the `_ => true` arm would be recorded as waiting even when
    /// the operator had switched it off.
    #[test]
    fn strategy_enabled_follows_each_vipers_own_flag() {
        let mut dc = DynamicConfig::default();
        let setters: [(&str, fn(&mut DynamicConfig, bool)); 11] = [
            ("ArbitrageStrategy",     |d, v| d.enable_arbitrage = v),
            ("MakerStrategy",         |d, v| d.enable_maker = v),
            ("MomentumStrategy",      |d, v| d.enable_momentum = v),
            ("TimeDecayStrategy",     |d, v| d.enable_time_decay = v),
            ("BasisStrategy",         |d, v| d.enable_basis = v),
            ("GboostStrategy",        |d, v| d.enable_gboost = v),
            ("ConvergenceStrategy",   |d, v| d.enable_convergence = v),
            ("FairValueStrategy",     |d, v| d.enable_fairvalue = v),
            ("TrendReversalStrategy", |d, v| d.enable_trendcapture = v),
            ("AnchorStrategy",        |d, v| d.anchor_enabled = v),
            ("SniperStrategy",        |d, v| d.sniper_enabled = v),
        ];
        for (name, set) in setters {
            set(&mut dc, true);
            assert!(dc.strategy_enabled(name), "{name} should read enabled");
            set(&mut dc, false);
            assert!(!dc.strategy_enabled(name), "{name} should read disabled");
        }
        assert!(dc.strategy_enabled("NoSuchStrategy"), "unknown names run, as in the executor");
    }
}

#[cfg(test)]
mod entry_cutoff_tests {
    use super::*;

    /// The shipped default is 0, which hands every loop back the window it
    /// had before the knob existed: adding the knob changes no behavior.
    #[test]
    fn zero_means_the_venue_default_on_every_venue() {
        let dc = DynamicConfig::default();
        assert_eq!(dc.entry_cutoff_secs, 0);
        assert_eq!(dc.entry_cutoff_secs_or(60), 60, "Kalshi and Polymarket International keep 60 s");
        assert_eq!(dc.entry_cutoff_secs_or(120), 120, "Polymarket US keeps 120 s");
        // A config persisted before the field existed reads the same.
        let mut legacy = serde_json::to_value(DynamicConfig::default()).unwrap();
        legacy.as_object_mut().unwrap().remove("entry_cutoff_secs");
        let legacy: DynamicConfig = serde_json::from_value(legacy).expect("pre-field config parses");
        assert_eq!(legacy.entry_cutoff_secs_or(60), 60);
    }

    /// A set value is used on every venue alike, and never under the floor:
    /// the PATCH path can persist 5, the loops run 15.
    #[test]
    fn a_set_value_is_shared_by_the_venues_and_floored_where_it_is_read() {
        let mut v = serde_json::to_value(DynamicConfig::default()).unwrap();
        v["entry_cutoff_secs"] = serde_json::json!(45);
        let dc: DynamicConfig = serde_json::from_value(v.clone()).unwrap();
        assert_eq!(dc.entry_cutoff_secs_or(60), 45);
        assert_eq!(dc.entry_cutoff_secs_or(120), 45, "the operator's value overrides every venue default");
        v["entry_cutoff_secs"] = serde_json::json!(5);
        let low: DynamicConfig = serde_json::from_value(v).unwrap();
        assert_eq!(low.entry_cutoff_secs, 5, "the raw field keeps what was patched");
        assert_eq!(low.entry_cutoff_secs_or(60), ENTRY_CUTOFF_FLOOR_SECS);
    }
}

#[cfg(test)]
mod seeding_tests {
    use super::*;

    fn row(path: &str, at: &str, json: &str) -> ShardRow {
        ShardRow { path: path.into(), updated_at: at.into(), json: json.into() }
    }

    /// The row written last wins, whichever shard it is in; no rows is no seed.
    #[test]
    fn the_newest_sibling_row_wins() {
        let rows = vec![
            row("logs/btc-dradis.db", "2026-10-17T12:00:00+00:00", "a"),
            row("logs/sports-dradis.db", "2026-10-17T16:30:00+00:00", "b"),
            row("logs/politics-dradis.db", "2026-10-16T09:00:00+00:00", "c"),
        ];
        assert_eq!(newest_row(rows).unwrap().json, "b");
        assert!(newest_row(Vec::new()).is_none());
    }

    /// Risk knobs travel; the instance-level switches do not. Ghost mode on a
    /// venue that has never traded stays on until the operator turns it off.
    #[test]
    fn instance_level_keys_stay_at_the_compiled_defaults() {
        let mut cfg = DynamicConfig::default();
        cfg.ghost_mode = !cfg.ghost_mode;
        cfg.helm_live_enabled = !cfg.helm_live_enabled;
        cfg.time_decay_max_entry_price = Decimal::new(50, 2);
        let kept = keep_instance_level_defaults(&mut cfg);
        assert_eq!(kept, vec!["ghost_mode", "helm_live_enabled"]);
        let d = DynamicConfig::default();
        assert_eq!(cfg.ghost_mode, d.ghost_mode);
        assert_eq!(cfg.helm_live_enabled, d.helm_live_enabled);
        assert_eq!(cfg.time_decay_max_entry_price, Decimal::new(50, 2), "a risk knob is kept");
        assert!(keep_instance_level_defaults(&mut DynamicConfig::default()).is_empty(), "defaults change nothing");
    }

    async fn shard_with_row(dir: &std::path::Path, name: &str, json: &str, updated_at: &str) {
        let path = dir.join(name);
        let pool = SqlitePoolOptions::new().max_connections(1)
            .connect(&format!("sqlite://{}?mode=rwc", path.display())).await.unwrap();
        db::init_schema(&pool).await.unwrap();
        sqlx::query("INSERT INTO config (key, value, updated_at) VALUES (?, ?, ?)")
            .bind(DB_KEY).bind(json).bind(updated_at).execute(&pool).await.unwrap();
        pool.close().await;
    }

    /// The production shape: an intl shard with the operator's knobs beside a new
    /// Kalshi shard with none. The Kalshi shard inherits the knobs, not ghost
    /// mode; an older sibling and a non-shard file in the directory are ignored.
    #[tokio::test]
    async fn a_new_primary_shard_is_seeded_from_the_newest_sibling() {
        let dir = std::env::temp_dir().join(format!("dradis-seed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut newer = DynamicConfig::default();
        newer.ghost_mode = false;
        newer.time_decay_max_entry_price = Decimal::new(50, 2);
        newer.sports_ledger_enabled = true;
        let mut older = DynamicConfig::default();
        older.time_decay_max_entry_price = Decimal::new(40, 2);
        shard_with_row(&dir, "btc-dradis.db", &serde_json::to_string(&newer).unwrap(), "2026-10-17T16:00:00+00:00").await;
        shard_with_row(&dir, "sports-dradis.db", &serde_json::to_string(&older).unwrap(), "2026-10-10T16:00:00+00:00").await;
        std::fs::write(dir.join("notes.db"), b"not a shard").unwrap();
        let primary = dir.join("kalshi-dradis.db");

        let (cfg, source, kept) = seed_from_siblings(&primary).await.expect("seeded");
        assert!(source.ends_with("btc-dradis.db"), "{source}");
        assert_eq!(cfg.time_decay_max_entry_price, Decimal::new(50, 2));
        assert!(cfg.sports_ledger_enabled, "the sports ledger switch travels");
        assert_eq!(cfg.ghost_mode, DynamicConfig::default().ghost_mode, "ghost mode does not");
        assert_eq!(kept, vec!["ghost_mode"]);

        // A newest row this build cannot parse is not a seed: defaults instead.
        shard_with_row(&dir, "eth-dradis.db", "{\"not\": \"a config\"}", "2026-10-18T00:00:00+00:00").await;
        assert!(seed_from_siblings(&primary).await.is_none());

        // An empty directory seeds nothing.
        let empty = std::env::temp_dir().join(format!("dradis-seed-empty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        assert!(seed_from_siblings(&empty.join("kalshi-dradis.db")).await.is_none());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty);
    }

    /// The origin serializes for Setup with the kind tagged and the source named.
    #[test]
    fn the_origin_names_its_source_for_setup() {
        let o = ConfigOrigin::Seeded { source: "logs/btc-dradis.db".into(), kept_default: vec!["ghost_mode"] };
        let v = serde_json::to_value(&o).unwrap();
        assert_eq!(v["kind"], "seeded");
        assert_eq!(v["source"], "logs/btc-dradis.db");
        assert_eq!(v["kept_default"][0], "ghost_mode");
        assert_eq!(serde_json::to_value(ConfigOrigin::Shard).unwrap()["kind"], "shard");
    }
}


#[cfg(test)]
mod fee_floor_tests {
    use super::*;
    use rust_decimal_macros::dec;

    /// [GitHub #13] Every instance before 1.8.0 was seeded with 0.06, below
    /// every Polymarket US tier since 2026-11-06. A stored 0.06 loads as the
    /// Tier 1 default; a real tier, the default itself and an explicit zero are
    /// left alone.
    #[test]
    fn a_retired_us_fee_rate_is_raised_to_tier_one_on_load() {
        let mut cfg = DynamicConfig { us_taker_fee_rate: dec!(0.06), ..DynamicConfig::default() };
        assert_eq!(apply_fee_floors(&mut cfg), Some(dec!(0.06)));
        assert_eq!(cfg.us_taker_fee_rate, config::US_TAKER_FEE_RATE);
        for kept in [dec!(0.0695), dec!(0.075), dec!(0.085), dec!(0.095), dec!(0)] {
            let mut cfg = DynamicConfig { us_taker_fee_rate: kept, ..DynamicConfig::default() };
            assert_eq!(apply_fee_floors(&mut cfg), None, "{kept}");
            assert_eq!(cfg.us_taker_fee_rate, kept);
        }
        assert_eq!(DynamicConfig::default().us_taker_fee_rate, dec!(0.095));
    }

    /// A patch below the cheapest tier is refused by name, as a string or a
    /// number; a tier, zero and a patch without the key pass.
    #[test]
    fn a_patch_below_every_us_tier_is_refused() {
        for bad in [serde_json::json!({"us_taker_fee_rate": "0.06"}), serde_json::json!({"us_taker_fee_rate": 0.05})] {
            let e = refuse_fee_floor_violations(&bad).unwrap_err().to_string();
            assert!(e.contains("us_taker_fee_rate") && e.contains("0.0695"), "{e}");
        }
        for ok in [
            serde_json::json!({"us_taker_fee_rate": "0.075"}),
            serde_json::json!({"us_taker_fee_rate": "0"}),
            serde_json::json!({"momentum_stop_loss_pct": "0.05"}),
        ] {
            assert!(refuse_fee_floor_violations(&ok).is_ok(), "{ok}");
        }
    }
}

#[cfg(test)]
mod demo_live_scripts_tests {
    use super::*;

    #[test]
    fn a_ghost_build_starts_the_named_scripts_live_with_baskets() {
        let mut cfg = DynamicConfig::default();
        let names = apply_demo_live_scripts(&mut cfg, " basket_smoke , late_favorite_watch,", true);
        assert_eq!(names, vec!["basket_smoke", "late_favorite_watch"]);
        for n in ["basket_smoke", "late_favorite_watch"] {
            let c = cfg.custom_vipers.get(n).expect("entry");
            assert!(c.enabled && c.live && c.baskets_live && !c.paper_here, "{n}");
        }
    }

    #[test]
    fn a_build_without_ghost_compiled_on_switches_nothing() {
        let mut cfg = DynamicConfig::default();
        assert!(apply_demo_live_scripts(&mut cfg, "basket_smoke", false).is_empty());
        assert!(cfg.custom_vipers.is_empty());
    }

    #[test]
    fn an_empty_list_switches_nothing() {
        let mut cfg = DynamicConfig::default();
        assert!(apply_demo_live_scripts(&mut cfg, " , ", true).is_empty());
        assert!(cfg.custom_vipers.is_empty());
    }

    #[test]
    fn the_read_only_config_carries_the_named_script_live_on_a_ghost_build() {
        let (cfg, live) = read_only_defaults_from("basket_smoke", true);
        assert_eq!(live, vec!["basket_smoke"]);
        let c = cfg.custom_viper("basket_smoke");
        assert!(c.live && c.baskets_live);
        // Everything else is the compile-time default the demo always ran on.
        let mut expected = DynamicConfig::default();
        expected.custom_vipers.insert("basket_smoke".into(), c.clone());
        assert_eq!(serde_json::to_value(&cfg).unwrap(), serde_json::to_value(&expected).unwrap());
    }

    #[test]
    fn the_read_only_config_is_the_plain_default_without_ghost_or_names() {
        let plain = serde_json::to_value(DynamicConfig::default()).unwrap();
        assert_eq!(serde_json::to_value(read_only_defaults_from("basket_smoke", false).0).unwrap(), plain);
        assert_eq!(serde_json::to_value(read_only_defaults_from("", true).0).unwrap(), plain);
    }
}
