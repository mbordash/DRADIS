// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS Control Tower — operator dashboard for the DRADIS trading engine.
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

// ── API response shapes ───────────────────────────────────────────────────────

/** Rust Decimal values are serialized as strings over the wire. */
import type { ViperStatusRow } from './api';

export interface DynamicConfig {
  // Global
  ghost_mode: boolean;
  intl_taker_fee_rate: string;
  // [E91] Capital auto-scaler (instance-wide).
  autoscale_enabled: boolean;
  autoscale_min_trades: number;
  autoscale_lookback_trades: number;
  autoscale_full_scale_return: string;
  autoscale_max_multiplier: string;
  autoscale_min_multiplier: string;
  autoscale_max_order_usdc: string;
  us_taker_fee_rate: string;

  // Viper enable flags
  enable_arbitrage:    boolean;
  enable_time_decay:   boolean;
  enable_momentum:     boolean;
  enable_maker:        boolean;
  enable_basis:        boolean;
  enable_gboost:       boolean;
  enable_trendcapture: boolean;
  enable_convergence:  boolean;
  enable_fairvalue:    boolean;

  // FairValue Viper
  fairvalue_trade_size_usdc:   string;
  fairvalue_max_exposure_usdc: string;
  fairvalue_base_edge:         string;
  fairvalue_min_edge:          string;
  fairvalue_min_entry_price:   string;
  fairvalue_prefer_hourly:     boolean;
  fairvalue_max_entry_price:   string;
  fairvalue_target_profit_pct: string;
  fairvalue_stop_loss_pct:     string;
  fairvalue_model_reversal_decay_pct: string;
  fairvalue_sigma_floor_horizon_secs: number;
  fairvalue_min_sigma_per_sqrt_sec:   string;
  fairvalue_post_exit_cooldown_secs:  number;
  fairvalue_entry_window_secs:        number;
  fairvalue_max_stop_losses_per_market: number;
  fairvalue_edge_noise_multiple:      string;
  fairvalue_stop_model_confirm_frac:  string;
  fairvalue_settle_snipe_hold:        boolean;
  fairvalue_resting_tp_enabled:       boolean;

  // Arbitrage Viper
  arbitrage_position_size_usdc: string;
  arbitrage_max_exposure_usdc:  string;
  arbitrage_profit_threshold:   string;
  arb_fak_rehedge_buffer:       string;
  arb_settle_grace_secs:        number;
  arb_max_rescue_cost:          string;

  // TimeDecay Viper
  time_decay_position_size_usdc:   string;
  time_decay_max_exposure_usdc:    string;
  time_decay_stop_loss_pct:        string;
  time_decay_max_entry_price:      string;
  time_decay_min_entry_price:      string;
  time_decay_obi_adverse_block:    string;
  time_decay_convergence_exit_bid: string;
  time_decay_min_secs_to_expiry:   number;
  time_decay_max_secs_to_expiry:   number;
  min_time_decay_net_profit:       string;
  time_decay_max_fast_velocity_pct:      string;
  time_decay_max_slow_drift_pct:         string;
  time_decay_iv_stop_tighten_multiplier: string;
  time_decay_min_hold_secs:              number;
  time_decay_lone_leg_stop_pct:          string;
  time_decay_lone_leg_stop_spread_mult:  string;
  time_decay_gate_dwell_secs:            number;
  time_decay_max_net_theta:              string;

  // Momentum Viper
  momentum_min_trade_size_usdc: string;
  momentum_max_trade_size_usdc: string;
  momentum_stop_loss_pct:       string;
  momentum_target_profit_pct:   string;
  momentum_max_exposure_usdc:   string;
  momentum_max_entry_price:      string;
  momentum_min_entry_price:      string;
  momentum_crossing_max_entry_price: string;
  momentum_threshold_pct:        string;
  momentum_max_entry_ask_sum:    string;
  momentum_obi_adverse_block:    string;
  momentum_obi_exhaustion_block: string;
  momentum_take_profit_ceiling:  string;
  momentum_catastrophic_sl_pct:  string;
  momentum_min_secs_to_expiry_for_entry: number;
  momentum_obi_exhaust_max_adverse_pct:  string;
  momentum_obi_exhaust_min_hold_secs:    number;
  momentum_obi_exhaust_persist_secs:     number;
  momentum_tp_fee_margin_mult:           string;
  momentum_max_fee_to_target_ratio:      string;
  momentum_max_break_even_win_rate:      string;
  momentum_break_even_gate_enforce:      boolean;
  momentum_reversal_ratio:               string;
  momentum_reversal_min_hold_secs:       number;
  momentum_reversal_persist_secs:        number;
  momentum_resting_tp_enabled:           boolean;
  momentum_catastrophic_persist_secs:    number;
  momentum_catastrophic_grace_secs:      number;
  momentum_event_times_et:               string;
  momentum_event_blackout_before_secs:   number;
  momentum_event_blackout_after_secs:    number;
  momentum_scaled_sizing_enabled:        boolean;
  momentum_decay_exit_fraction:          string;
  momentum_decay_fee_margin_mult:        string;

  // Maker Viper
  maker_max_entry_price:   string;
  maker_min_entry_price:   string;
  maker_stop_loss_pct:     string;
  maker_target_profit_pct: string;
  maker_max_exposure_usdc: string;
  maker_quote_size_usdc: string;
  deploy_max_days_to_close:      number;
  auto_deploy_politics:          boolean;
  squadron_retire_linger_secs?:  number;
  max_daily_drawdown_usdc?:      string;
  /** [E148] Orders from the operator's own software: the switch and its limits. */
  external_orders_enabled?:      boolean;
  external_max_order_usdc?:      string;
  external_max_open_usdc?:       string;
  external_max_orders_per_min?:  number;
  auto_deploy_sports:            boolean;
  event_market_retire_grace_secs: number;
  sports_game_over_after_secs?: number;
  sports_game_over_decided_bid?: string;
  deploy_min_liquidity_usd: string;
  collateral_sweep_enabled:      boolean;
  collateral_sweep_min_usdc:     string;
  position_quote_ttl_secs:       number;
  llm_max_output_tokens:         number;
  obi_use_whole_book:            boolean;
  book_apply_price_changes:      boolean;
  book_tape_enabled?:            boolean;
  book_tape_retention_days?:     number;
  maker_min_spread:              string;
  maker_bid_buffer:              string;
  maker_cross_buffer:            string;
  maker_max_combined_bid:        string;
  maker_max_complementary_price: string;
  maker_max_book_imbalance_ratio: string;
  maker_min_secs_to_expiry:      number;
  maker_min_market_age_secs:     number;
  maker_maturation_max_fraction: string;
  maker_toxic_flow_exit_obi:     string;
  maker_toxic_reentry_cooldown_secs: number;
  maker_toxic_min_hold_secs:     number;
  maker_toxic_min_adverse_pct:   string;
  maker_min_bid_depth_mult:      string;
  maker_thin_book_stop_grace_secs: number;
  maker_toxic_obi_confirm_ticks: number;
  maker_oracle_drift_pull_frac:  string;
  maker_oracle_drift_exit_frac:  string;
  maker_resting_exit_enabled:    boolean;
  maker_resting_exit_min_edge_pct: string;
  maker_resting_exit_ask_improvement_ticks: number;
  maker_resting_exit_reprice_threshold: string;

  // Basis Viper
  basis_max_exposure_usdc: string;
  basis_stop_loss_pct:     string;
  basis_target_profit_pct: string;
  basis_max_entry_price:         string;
  basis_min_trade_size_usdc:     string;
  basis_max_trade_size_usdc:     string;
  basis_entry_skew_threshold:    string;
  basis_skew_collapse_threshold: string;
  basis_catastrophic_sl_pct:     string;
  basis_min_secs_to_expiry:      number;

  // GBoost Viper
  gboost_max_exposure_usdc: string;
  gboost_planb_trade_size_usdc: string;
  gboost_planb_probation_trade_size_usdc: string;
  gboost_planb_margin: string;
  gboost_planb_side_margin: string;
  gboost_planb_take_profit_pct: string;
  gboost_planb_stop_loss_pct: string;
  gboost_planb_tp_ceiling: string;
  gboost_planb_min_ask: string;
  gboost_planb_max_ask: string;
  gboost_planb_first_minute: number;
  gboost_planb_last_minute: number;
  gboost_resting_tp_enabled: boolean;
  // GBoost Training (instance-wide; Setup page)
  gboost_planb_training_enabled: boolean;
  gboost_planb_auto_adopt: boolean;
  gboost_planb_train_window_days: number;
  gboost_planb_holdout_days: number;
  gboost_planb_retrain_hours: number;
  gboost_planb_gate_min_trades: number;
  gboost_planb_gate_min_win_rate: string;
  gboost_planb_budget: string;
  gboost_planb_exit_posture: number;
  gboost_planb_held_exposure_usdc: string;

  // TrendCapture Viper
  trendcapture_min_trade_size_usdc: string;
  trendcapture_max_trade_size_usdc: string;
  trendcapture_max_exposure_usdc:   string;
  trendcapture_stop_loss_pct:       string;
  trendcapture_target_profit_pct:   string;
  trendcapture_max_entry_price:     string;
  trendcapture_min_entry_price:      string;
  trendcapture_max_entry_ask_sum:    string;
  trendcapture_obi_adverse_block:    string;
  trendcapture_obi_exhaustion_block: string;
  trendcapture_max_token_spread_pct: string;
  trendcapture_reversal_drift_pct:   string;
  trendcapture_strike_gap_pct:       string;
  trendcapture_take_profit_ceiling:  string;
  trendcapture_catastrophic_sl_pct:  string;
  trendreversal_mode:                boolean;

  // Convergence Viper
  convergence_position_size_usdc: string;
  convergence_max_exposure_usdc:  string;
  convergence_stop_loss_pct:      string;
  convergence_target_profit_pct:  string;
  convergence_max_entry_price:    string;
  convergence_min_entry_price:      string;
  convergence_pulse_threshold:      string;
  convergence_coherence_min:        string;
  convergence_cvd_confirm_margin:   string;
  convergence_max_token_spread_pct: string;
  convergence_obi_adverse_block:    string;
  convergence_skip_band_low:        string;
  convergence_skip_band_high:       string;
  convergence_max_fee_to_target_ratio: string;
  convergence_tp_fee_margin_mult:   string;
  convergence_resting_tp_enabled:   boolean;
  convergence_shadow_enabled:       boolean;

  // Raptor polling — live cadence + budget thresholds for the two credentialed,
  // budget-metered Raptors. Numbers, not Decimal strings.

  // Raptor feed selectors — free-text provider identifiers, passed through to
  // the upstream API verbatim and NOT validated by DRADIS.
  sports_odds_regions:              string;
  sports_ledger_enabled:            boolean;
  enable_sports_fairvalue?: boolean;
  sports_fairvalue_min_edge?: string;
  sports_line_max_age_secs?: number;
  sports_line_min_books?: number;
  sports_maker_max_dispersion?: string;
  sports_fairvalue_min_consensus?: string;
  sports_fairvalue_max_dispersion?: string;
  sports_fairvalue_settle_hold?: boolean;
  sports_fairvalue_catastrophic_armed?: boolean;

  // ── Bookline Viper (sports, maker-first, simulated lane) ────────────────────
  // Decimals arrive as strings, matching every other Decimal knob here: the API
  // serializes rust_decimal as a string so no value is lost to a float on the way.
  bookline_enabled?: boolean;
  bookline_base_edge?: string;
  bookline_min_edge?: string;
  bookline_edge_taper_secs?: number;
  bookline_drift_mult?: string;
  bookline_min_consensus?: string;
  bookline_min_books?: number;
  bookline_max_dispersion?: string;
  bookline_max_feed_age_secs?: number;
  bookline_pull_feed_age_secs?: number;
  bookline_pull_on_adverse_drift?: string;
  bookline_pull_before_start_secs?: number;
  bookline_trade_size_usdc?: string;
  bookline_max_exposure_usdc?: string;
  bookline_max_open_markets?: number;
  bookline_resting_tp_edge?: string;

  // ── Anchor Viper (hourly crypto, market-anchored gamma) ────────────────────
  anchor_enabled?: boolean;
  anchor_contracts?: string;
  anchor_max_exposure_usdc?: string;
  anchor_min_edge?: string;
  anchor_max_z?: string;
  anchor_min_z?: string;
  anchor_max_basis_sigmas?: string;
  anchor_min_entry_price?: string;
  anchor_max_entry_price?: string;
  anchor_min_secs_to_close?: number;
  anchor_max_secs_to_close?: number;
  anchor_min_age_secs?: number;
  anchor_max_age_secs?: number;
  anchor_min_samples?: number;
  anchor_min_span_secs?: number;
  anchor_obi_adverse_block?: string;
  anchor_max_vol_annualized?: string;
  /** [E108] Max adverse trailing-hour drift, fraction of spot; "0" disables. */
  anchor_max_adverse_drift_pct?: string;
  /** [E126] Entry dwell: seconds the picked side must clear every gate on consecutive ticks; 0 is off. */
  anchor_entry_dwell_secs?: number;
  /** [E149] Record the entries Anchor would buy; send no order. */
  anchor_record_only?: boolean;
  /** [E151] Buy the favorite late in the hour instead of the model's cheap side. */
  anchor_favorite_mode?: boolean;
  anchor_favorite_min_price?: string;
  anchor_favorite_max_price?: string;
  anchor_favorite_minutes_left?: number;
  anchor_exit_enabled?: boolean;
  /** [E95] Fly a 15-minute market in each crypto squadron. */
  ultra_short_market_enabled?: boolean;
  anchor_take_profit_pct?: string;
  anchor_exit_fair_edge?: string;

  // ── [E132] Closing Sniper (15-minute crypto, hold to settlement by default) ──
  sniper_enabled?: boolean;
  sniper_contracts?: string;
  sniper_max_exposure_usdc?: string;
  sniper_min_ask?: string;
  sniper_max_ask?: string;
  sniper_hold_floor?: string;
  sniper_hold_secs?: number;
  sniper_window_secs?: number;
  /** [E135] Minimum strike distance in expected moves; 0 is off. */
  sniper_min_z?: string;
  /** [E140] Measure it by the choppier of the last hour and the last ten minutes. */
  sniper_z_recent_vol?: boolean;
  /** Seconds the distance must have held at or above the minimum before a buy. */
  sniper_z_hold_secs?: number;
  /** Sell when the price crosses the strike against the position; off holds to settlement. */
  sniper_exit_on_cross?: boolean;

  // ── Helm Viper (the operator's own position, posture-enforced exit) ─────────
  helm_enabled?: boolean;
  helm_live_enabled?: boolean;
  /** [E86] The operator's scripted vipers, by script name. Merged per script
   *  by the engine, so a patch naming one viper never drops another's
   *  settings; `null` for a name removes its settings. */
  custom_vipers?: Record<string, CustomViperConfig | null>;
  /** [E102a] This squadron opens nothing until it is armed from its page.
   *  Set when it was created for an underlying other than the primary one. */
  squadron_held?: boolean;
  helm_max_exposure_usdc?: string;
  helm_max_open_intents?: number;
  helm_entry_window_secs?: number;
  helm_min_secs_to_close?: number;
  helm_critique_timeout_secs?: number;
  helm_calibration_min_resolved?: number;
  // Board lane: instance-wide, rendered on the Sports Raptor card.
  bookline_board_lane_enabled?: boolean;
  bookline_board_max_open_markets?: number;
  bookline_board_base_edge?: string;
  bookline_board_min_edge?: string;
  bookline_board_edge_taper_secs?: number;
  bookline_board_drift_mult?: string;
  bookline_board_min_consensus?: string;
  bookline_board_min_books?: number;
  bookline_board_max_dispersion?: string;
  bookline_board_max_feed_age_secs?: number;
  bookline_board_pull_feed_age_secs?: number;
  bookline_board_pull_on_adverse_drift?: string;
  bookline_board_pull_before_start_secs?: number;
  sports_ledger_leagues:            string;
  sports_ledger_snapshot_offsets_mins: string;
  sports_ledger_credit_reserve:     number;
  sports_ledger_quota_reset_day:    number;
}

/** One editable config field, from GET /api/config/schema (Rust source of truth). */
export interface ConfigFieldSchema {
  key:         string;          // serde key in DynamicConfig (PATCH target)
  group:       string;          // viper name or "Global"
  enable_key:  string | null;   // owning viper enable flag (null for global)
  label:       string;
  type:        'usd' | 'price' | 'pct' | 'decimal' | 'secs' | 'int' | 'bool' | 'string';
  /** Where an out-of-range entry lands when clamping to the nearest bound would
   *  be unsafe (a mode field, where the nearest bound is not the nearest meaning). */
  clamp_fallback?: number | null;
  unit:        string | null;
  min:         number | null;
  max:         number | null;
  step:        number | null;
  advanced:    boolean;         // false → Basic panel, true → Advanced modal
  /** Market classes this field applies to; absent or null means every class.
   *  A viper card on a squadron of another class leaves the field out. */
  market_classes?: string[] | null;
  /** Venue builds this field means anything on; absent or null means every venue.
   *  The engine already leaves out fields the running venue ignores. */
  venues?: string[] | null;
  /**
   * Which config row this field lives in. 'global' fields are written by
   * PATCH /api/config and read instance-wide; 'squadron' fields are written by
   * patchSquadronConfig and read from that squadron's own row.
   *
   * Rendering a field at the wrong scope means operator edits land in a row
   * nothing reads — it happened three times before the engine started declaring
   * this. Prefer it over inferring scope from the group name.
   */
  scope:       'global' | 'squadron';
  description: string;
}

/** Live venue quote for one open position — see GET /api/positions/quotes. */
export interface PositionQuote {
  token_id: string;
  /** What a sale would execute against right now. Null means no bid exists. */
  bid:      string | null;
  ask:      string | null;
  mid:      string | null;
  /** Seconds since this quote was fetched from the venue. */
  age_secs: number;
  /** The venue answered; false when the read failed or timed out. Absent on engines before 1.5.3. */
  fetched?: boolean;
  /** The price the venue has resolved this leg at when its market is over but
   *  the payout has not been booked yet (Kalshi holds an hourly market for 30
   *  minutes after it is determined). Null or absent while the market is open
   *  or the venue could not say. Absent on engines before 1.9.3. */
  settled?: string | null;
}

export interface PnlSnapshotRow {
  ts:          string; // ISO 8601
  session_pnl: string; // Decimal string
  collateral:  string; // Decimal string
  total_value?: string; // Decimal string (Phase 3f-7: cash + positions)
}

/** GET /api/pnl/span: oldest P&L snapshot on any shard; null until one is written (B43). */
export interface PnlSpan {
  first_ts: string | null;
}

/**
 * Lifetime aggregates over a shard's entire trade history, from
 * `GET /api/trades/stats`.
 *
 * Summary cards must use this rather than reducing over `getTrades(n)`: that
 * call is a bounded recent window (and the API clamps any limit to 500), so a
 * client-side total silently truncates once history outgrows the window.
 *
 * `wins + losses` need not equal `count` — exactly-zero P&L trades are neither.
 */
export interface TradeStats {
  count:        number;
  wins:         number;
  losses:       number;
  realized_pnl: number;
  fees:         number;
  first_ts:     string | null;
  last_ts:      string | null;
}

/**
 * Venue income from `GET /api/venue-income` ([E57]): rebates and rewards the
 * venue paid the wallet outside any trade. Wallet-level, never a viper's.
 * `total` and `session` are null when the venue is unsupported or the ledger
 * has not completed its first read; render that as unknown, not $0.00.
 */
export interface VenueIncome {
  supported:      boolean;
  last_polled_at: string | null;
  total:          string | null;
  session:        string | null;
  by_kind:        Record<string, string>;
  count:          number;
}

export interface TradeRow {
  ts:          string;
  strategy:    string;
  market:      string;
  side:        string;
  entry_price: string;
  exit_price:  string;
  shares:      string;
  pnl:         string;
  reason:      string;
  /** Exchange that executed the trade. Null on rows predating the column. */
  venue?:        string | null;
  /** 'crypto' | 'sports' | 'politics' | 'unknown'. Null on legacy rows. */
  market_class?: string | null;
  /**
   * Underlying symbol ('btc', 'eth', 'sol', 'xrp', 'doge'). Null is meaningful, not missing:
   * sports and politics markets have no underlying instrument.
   */
  underlying?:   string | null;
  /**
   * Total venue fees for the round trip. `pnl` is already NET of this, so
   * `pnl + fees` recovers the gross figure. Null on rows predating fee capture.
   */
  fees?:         string | null;
  /** Was this a simulated fill? False on rows written before the column existed. */
  ghost?:        boolean;
  /**
   * The Helm intent this trade belongs to. Absent for every other viper: the
   * log says what executed, and only a Helm trade carries a recorded reason for
   * having been entered at all.
   */
  intent_id?:    number | null;
  /**
   * The viper's own reason for entering, kept from the fill (for a script
   * viper, its `reason` string at the order). Null on rows whose entry predates
   * the column or whose viper gave none.
   */
  entry_reason?: string | null;
}

/** A position that has been entered but not yet exited (all strategies, ghost+live). */
export interface OpenPositionRow {
  ts:             string;  // entry timestamp (ISO 8601) — or adoption timestamp if chain_adopted
  strategy:       string;
  token_id:       string;
  market:         string;
  side:           string;  // "YES" | "NO" | "UP" | "DOWN" (varies by market type)
  entry_price:    string;  // Decimal string
  shares:         string;  // Decimal string
  ghost_mode:     boolean;
  chain_adopted:  boolean; // true when re-adopted from on-chain (ts = adoption time, not original entry)
  status:         string;  // "pending" (Viper Launch) | "confirmed" (Mission In-Flight)
  current_price?: string;  // Live mark-to-market price from Polymarket Data API (null until first chain-sync)
  /**
   * When current_price was last refreshed (RFC3339), or null if never.
   *
   * The price is refreshed by a 300s chain-sync sweep off an indexer-backed
   * API, so it can be minutes old. An operator timing a manual RTB needs to
   * see that, or they act on a number the book left behind.
   */
  price_updated_at?: string | null;
  /**
   * Same filing dimensions as TradeRow, so an in-flight row files like the
   * completed trade it becomes. Null on rows written before the columns
   * existed and on reconciliation writes that only know the book — the
   * tradelog falls back to the shard for those.
   */
  venue?:        string | null;
  /** 'crypto' | 'sports' | 'politics' | 'unknown'. Null on legacy rows. */
  market_class?: string | null;
  /** Underlying symbol. Null is meaningful — sports/politics have none. */
  underlying?:   string | null;
}

export interface LlmRecommendationRow {
  id:                 number;
  ts:                 string;   // ISO 8601
  session_id:         string;   // session that produced this recommendation
  model:              string;   // ollama model name
  trade_count:        number;   // trades analyzed
  session_pnl:        string;   // Decimal string
  analysis:           string;   // full LLM output text
  is_current_session: boolean;  // true when generated in the currently-running session
}

/** One row of the llm_actions audit trail — a proposed AI config change. */
export interface LlmActionRow {
  /** Squadron this proposal targets. Null for rows written before the advisor
   *  became squadron-scoped — those were applied to a config no strategy reads. */
  squadron_id?: string | null;
  id:             number;
  batch_id:       string;
  session_id:     string;
  ts:             string;   // ISO 8601
  expires_at:     string;   // ISO 8601 — proposal TTL
  model:          string;
  tier:           number;   // 1 recommend / 2 limited / 3 autonomous
  ghost_mode:     boolean;
  field:          string;   // serde config key
  from_value:     string;   // JSON-encoded current value at proposal time
  to_value:       string;   // JSON-encoded proposed value
  clamped:        boolean;
  delta_pct:      number | null;
  reason:         string;
  status:         'proposed' | 'approved' | 'applied' | 'rejected' | 'expired' | 'reverted' | 'failed';
  status_detail:  string | null;
  status_ts:      string | null;
  inverse_patch:  string | null;
  pnl_at_apply:   number | null;
  outcome_score:  number | null;
  outcome_detail: string | null;
}

/** Connection health + live signal snapshot for one asset's Binance Raptors. */
export interface AssetRaptorHealth {
  price_connected:   boolean;  // Price Raptor (Binance Spot WS) is live
  funding_connected: boolean;  // Funding Raptor (Binance FAPI REST) last polled OK
  deriv_connected?:  boolean;  // Derivatives Raptor (Binance FAPI REST) last polled OK

  // Live signal values (Decimal → number over the wire). Present from /api/status
  // and /api/telemetry; default 0 until the first Raptor tick arrives.
  oracle_price?: number;  // current spot price (oracle)
  velocity_5s?:  number;  // Δprice over trailing 5s
  velocity_1s?:  number;  // Δprice over trailing 1s
  acceleration?: number;  // rate of change of 5s velocity
  drift_60m?:    number;  // Δprice over trailing 60m
  drift_10m?:    number;  // Δprice over trailing 10m
  funding_rate?: number;  // perpetual funding rate (×100 for percent)
  open_interest?: number; // perp open interest (base contracts)
  oi_delta_pct?:  number;  // Δ open interest vs previous poll (×100 for percent)
  cvd_ratio?:     number;  // taker buy÷sell volume ratio (>1 buy aggression, 0 = no data)

  // ── Tide Raptor — "Institutional Pulse" (spot-BTC-ETF premium) ──
  tide_connected?:      boolean; // ≥1 fresh in-session ETF premium this tick
  tide_market_open?:    boolean; // true during US cash session (09:30–16:00 ET)
  institutional_pulse?: number;  // volume-weighted, vol-normalized aggregate z-score (signed)
  tide_coherence?:      number;  // 0..1 agreement of the Big Three premium signs
  ibit_premium_bps?:    number;  // per-ETF premium vs synthetic iNAV (bps)
  fbtc_premium_bps?:    number;
  arkb_premium_bps?:    number;

  // ── Sports Raptor — line movement (The Odds API, observe-only) ──
  sports_connected?:      boolean; // fresh cross-book consensus this poll
  sports_enabled?:        boolean; // operator switched the feed on
  sports_has_key?:        boolean; // ODDS_API_KEY present
  sports_consensus_prob?: number;  // vig-free consensus implied prob (0..1)
  sports_line_drift?:     number;  // Δ consensus vs previous poll (signed)
  sports_book_dispersion?: number; // spread of per-book implied probs (0..1)
  sports_num_books?:      number;  // bookmakers in the sample (0 = no data)

  // ── Horizon Raptor — TradFi velocity / VIX proxy (Alpaca IEX, observe-only) ──
  horizon_connected?:  boolean; // ≥1 fresh SPY/QQQ/UVXY print this tick
  tradfi_velocity?:    number;  // SPY+QQQ 5s momentum, volume-weighted
  macro_coherence?:    number;  // 10-min Pearson(BTC_vel, QQQ_vel)
  vix_proxy?:          number;  // UVXY price
  vix_velocity?:       number;  // UVXY 5s rate-of-change
}

/** Live Raptor signal snapshot keyed by asset symbol — GET /api/telemetry. */
export type TelemetrySnapshot = Record<string, AssetRaptorHealth>;

/** One timestamped Raptor signal sample from the server ring buffer —
 *  GET /api/telemetry/history. Decimal values arrive as numbers over the wire. */
export interface TelemetrySample {
  t:                 number;  // epoch milliseconds (UTC)
  oracle_price:      number;
  velocity_5s:       number;
  velocity_1s:       number;
  acceleration:      number;
  drift_60m:         number;
  drift_10m:         number;
  funding_rate:      number;  // fraction; ×100 for percent
  open_interest:     number;  // perp open interest (base contracts)
  oi_delta_pct:      number;  // Δ open interest vs previous poll (fraction; ×100 for percent)
  cvd_ratio:         number;  // taker buy÷sell volume ratio (>1 buy aggression, 0 = no data)
  price_connected:   boolean;
  funding_connected: boolean;
  deriv_connected:   boolean;

  // ── Tide Raptor — "Institutional Pulse" (spot-BTC-ETF premium) ──
  tide_connected:      boolean;
  tide_market_open:    boolean;
  institutional_pulse: number;  // signed volume-weighted z-score
  tide_coherence:      number;  // 0..1 agreement
  ibit_premium_bps:    number;
  fbtc_premium_bps:    number;
  arkb_premium_bps:    number;

  // ── Sports Raptor — line movement (The Odds API, observe-only) ──
  sports_connected:      boolean;
  sports_enabled?:       boolean; // operator switched the feed on
  sports_has_key?:       boolean; // ODDS_API_KEY present
  sports_consensus_prob: number;  // vig-free consensus implied prob (0..1)
  sports_line_drift:     number;  // Δ consensus vs previous poll (signed)
  sports_book_dispersion: number; // spread of per-book implied probs (0..1)
  sports_num_books:      number;  // bookmakers in the sample (0 = no data)
  sports_event?:         string;  // tracked event label ("A vs B")
  sports_reference?:     string;  // outcome the consensus/drift refer to
  sports_sport?:         string;  // sport title ("MLB", "NFL", …)
  sports_commence?:      string;  // ISO-8601 UTC kickoff of the tracked event
  sports_books?:         string;  // comma-separated bookmaker titles


  // ── Horizon Raptor — TradFi velocity / VIX proxy (Alpaca IEX, observe-only) ──
  horizon_connected:  boolean;
  horizon_market_open: boolean;
  tradfi_velocity:    number;  // SPY+QQQ 5s momentum, volume-weighted
  macro_coherence:    number;  // 10-min Pearson(BTC_vel, QQQ_vel)
  vix_proxy:          number;  // UVXY price
  vix_velocity:       number;  // UVXY 5s rate-of-change
}

/**
 * What the LLM Advisor is doing now, from GET /api/status. Absent on engines
 * before v1.3.3, which reported only the on/off switch.
 */
export interface LlmAdvisorHealth {
  state: 'starting' | 'disabled' | 'misconfigured' | 'waiting' | 'ok' | 'failing' | 'standing_down';
  /** The configuration error, the provider's error text, or the stand-down reason. */
  detail?: string | null;
  provider?: string | null;
  model?: string | null;
  interval_secs: number;
  last_analysis_at?: string | null;
  last_error_at?: string | null;
  /** When a stand-down ends and the provider is called again. */
  resumes_at?: string | null;
  /** Configuration is read at startup: a fix to it needs a restart. */
  restart_required: boolean;
}

/** Orders on the account that are not DRADIS's, as last seen at startup. */
export interface OtherOrders {
  count: number;
  /** At most ten. */
  markets: string[];
  at: string;
  /** False: the order records could not be read, so some may be DRADIS's. */
  checked: boolean;
}

/** Response from GET /api/status — maps strategy key to active market name. */
export interface StatusResponse {
  strategy_markets: Record<string, string>;
  /** [E102] Seconds since each rotation loop last ticked (`kalshi:btc`, `intl:eth`, ...). */
  rotation_loops?: Record<string, number>;
  /** Whether the LLM Advisor is switched on. Absent on older engines. */
  llm_advisor_enabled?: boolean;
  /** The advisor's current state. Absent on older engines. */
  llm_advisor?: LlmAdvisorHealth;
  /** RFC-3339 timestamp of the current bot session start (= process startup). */
  session_started_at?: string;
  /** Per-asset Binance Raptor connection health. Key = asset symbol (e.g. "btc"). */
  raptors?: Record<string, AssetRaptorHealth>;
  /** Markets whose order-book feed has gone dark. Empty is the healthy case. */
  dark_market_feeds?: { market: string; market_name?: string; dark_for_secs: number }[];
  /** [E109] The venue's own pause, while it holds: its scheduled closing hours
   *  or a halt. Entries are held for as long as it lasts. Absent when the venue
   *  is open, and on a venue that publishes no trading flag, and on engines
   *  before 1.9.2. */
  venue_trading_paused?: VenueTradingPause;
  /** The bookmaker feed (The Odds API). Absent on engines before 1.5.3. */
  odds_feed?: OddsFeedHealth;
  /** [E136] Entries the engine itself is holding: the daily drawdown limit,
   *  one row per guard scope. Empty or absent (engines before 2.2.1) is the
   *  trading case. */
  trading_halts?: DrawdownHalt[];
  /** [E147] Resting orders the last start left alone because DRADIS did not
   *  place them. Absent when there were none, and on older engines. */
  other_orders?: OtherOrders;
  /** [E130] The book tape: what it has recorded since the engine started and
   *  its disk use. Absent on older engines. */
  book_tape?: BookTapeStats;
}

/** [E130] `book_tape` in GET /api/status. */
export interface BookTapeStats {
  enabled: boolean;
  retention_days: number;
  queued: number;
  written: number;
  /** Rows lost: queue full, or recording paused at the size cap. */
  dropped: number;
  write_errors: number;
  /** Book markets seen today (UTC). */
  markets_today: number;
  /** Set while recording is paused at the 2 GB cap. */
  paused_reason: string | null;
  files: number;
  bytes: number;
}

/** [E136] A daily drawdown halt as GET /api/status reports it. */
export interface DrawdownHalt {
  /** The guard's scope: a coin on Polymarket International; on Kalshi and
   *  Polymarket US scopes normally carry the same account figures. */
  scope: string;
  /** True on Kalshi and Polymarket US (the account's P&L); false on
   *  Polymarket International, where each coin has its own day. */
  account_wide?: boolean;
  /** The day's loss so far (positive). Decimal: a string or a number. */
  day_loss_usdc: number | string;
  limit_usdc: number | string;
  /** Next midnight US/Eastern (RFC 3339). */
  clears_at: string;
  clears_in_secs: number;
  /** Seconds since a tick last read this scope's guard. */
  checked_secs_ago?: number;
}

/** [E109] A venue pause as GET /api/status reports it. */
export interface VenueTradingPause {
  /** The venue, as the operator reads it ("Kalshi"). */
  venue: string;
  /** When the engine first read the pause (RFC 3339). */
  since: string;
  paused_for_secs: number;
  /** Why, in the venue's terms ("the exchange's scheduled closing hours"). */
  detail: string;
  /** When trading is expected back, when the venue or its schedule says. */
  resumes_at?: string | null;
  resumes_in_secs?: number | null;
}

/**
 * Health of the bookmaker feed. Every field is null or zero until the feed has
 * been asked once this session (B43: unknown is not healthy and not failing).
 * `failing_since` set means the last call failed.
 */
export interface OddsFeedHealth {
  last_ok: string | null;
  failing_since: string | null;
  consecutive_failures: number;
  /** The last failure's text, secrets redacted, HTTP status included. */
  last_error: string | null;
  last_sport: string | null;
}


/** One pool of spendable collateral. A single-wallet venue reports one; Kalshi reports one per exchange shard. */
export interface CollateralPool {
  /** Venue-stable id: `wallet`, or a Kalshi shard index as text. */
  id: string;
  /** Operator-facing name, e.g. `crypto and commodities (shard 2)`. */
  label: string;
  balance: string; // Decimal string
  /** A deployed squadron's market spends from this pool. */
  in_use: boolean;
}

/** GET /api/venue/collateral-pools. `pools` is null while the venue has not answered (see the B43 note on unknowns). */
export interface CollateralPoolsResponse {
  pools: CollateralPool[] | null;
  /** True when the venue keeps more than one pool; a single wallet has nothing to break down. */
  split: boolean;
  unavailable: string | null;
  as_of: string;
}

/** Portfolio value response from /api/portfolio — cash + open positions at live prices. */
/**
 * GET /api/portfolio.
 *
 * Honest-state rule ([B43]): a figure the engine does not have yet arrives as
 * `null`, never as "0". Zero is a real balance (an unfunded wallet, or working
 * keys on an empty account), so it cannot double as "not read yet" — that
 * reading is what told an operator on a fresh instance that his keys were
 * broken ([B42]). Render `null` as a dash and say what is being waited for.
 */
export interface PortfolioValue {
  /** pUSD cash on deposit; `null` until the first balance reading exists. */
  collateral:      string | null;
  /** Where `collateral` came from: a live venue query, the newest P&L snapshot, or nowhere yet. */
  collateral_source: 'live' | 'snapshot' | 'none';
  /** Age of the snapshot behind `collateral` when the source is `snapshot`; `null` otherwise. */
  collateral_age_secs: number | null;
  /** USDC.e settlement proceeds sitting in the Safe that are not yet wrapped into pUSD — real cash, not tradeable, not counted in total_value. */
  stranded_collateral: string;
  positions_value: string; // Σ(shares × current mid-price)
  /** collateral + positions_value; `null` while collateral is unknown. */
  total_value:     string | null;
  unrealized_pnl:  string; // Σ(shares × (current_mid − entry_price))
  position_count:  number;
  /** False only when an open position's mark is older than five minutes. Not a stand-in for "no reading" or "no positions". */
  prices_live:     boolean;
  /** Open positions that have never been marked — valued from the last snapshot or at cost until the first mark. Pending, not stale. */
  unpriced_positions: number;
}

// ── Squadron / CAG types (Phase 3d) ──────────────────────────────────────────

/** Lifecycle state string returned by the CAG registry. */
export type SquadronState = 'STAGED' | 'DEPLOYED' | 'PATROLLING' | 'RTB' | 'STOOD_DOWN';

/**
 * What to print where a market name goes when the squadron holds no market.
 *
 * `market_name` is the empty string while a crypto squadron waits out the gap
 * between hourly markets (the hourly expired, and nothing has cleared the volume
 * floor yet). That is a deliberate, healthy state — the engine refuses to quote
 * into an empty book — and a blank line asked the operator to guess whether
 * something had broken. Say what is happening instead.
 */
export const NO_MARKET_LABEL = 'waiting for a tradeable market';

/** A squadron's market name for display, never blank. */
export function marketLabel(name: string | undefined | null): string {
  return name && name.length > 0 ? name : NO_MARKET_LABEL;
}

/** Summary of one active squadron — returned by GET /api/squadrons and GET /api/squadrons/{id}. */
export interface SquadronSummary {
  id:                string;        // e.g. "btc-hourly-2026-05-29T14:00:00Z"
  /** The venue's id for the market this squadron flies; absent on engines before 1.3.5. */
  market_id?:        string;
  asset:             string;        // "BTC" | "ETH" | "SOL" | …
  name:              string;        // SquadronConfig::name
  state:             SquadronState;
  market_name:       string;        // primary (hourly) Polymarket market name
  maker_market_name?: string;       // window/daily maker venue name (present once fee-rate fetch completes)
  ultra_market_name?: string;       // [E95] ultra-short (15-minute) market, while the squadron flies one
  deployed_at:       string;        // ISO 8601

  // ── Market taxonomy (data-driven; resolved from the DB join tables) ─────────
  /** Resolved market domain, e.g. "crypto" | "sports" | "politics" | "unknown". */
  market_class?:     string;
  /** Crypto underlying that feeds this squadron's raptors (e.g. "btc").
   *  Distinct from `asset` when the venue identity differs from the underlying
   *  (e.g. Kalshi squadron asset is "KALSHI", underlying is "btc"). */
  underlying?:       string;
  /** Implemented raptor kinds meaningful for this market class, e.g. ["price","funding"]. */
  raptors?:          string[];
  /** Viper kinds meaningful for this market class, e.g. ["arbitrage","maker"]. */
  vipers?:           string[];

  /** When the engine retired this squadron. Absent while it is alive, and absent
   *  for an operator stand-down, which removes the squadron outright. A retired
   *  squadron lingers only so the operator can read why it ended. */
  stood_down_at?:     string;
  /** Why the engine retired it, in the words of the retirement log line. */
  stood_down_reason?: string;
}

// ── Field descriptor for ViperCard ───────────────────────────────────────────

// 'string' covers free-text provider identifiers (sport keys, tour filters).
// toDisplay/fromDisplay already fall through for non-numeric input, so these
// pass across the wire unchanged.
export type FieldType = 'usd' | 'pct' | 'price' | 'decimal' | 'secs' | 'string';

export interface FieldDef {
  key:   keyof DynamicConfig;
  label: string;
  type:  FieldType;
}

/**
 * Display-only metadata for a viper card. The editable field list is NO LONGER
 * hand-maintained here — ViperCard derives its Basic params from the Rust schema
 * registry (GET /api/config/schema, `advanced:false` entries). This struct only
 * carries presentation bits the schema doesn't model (accent, blurb, status key).
 */
export interface ViperDef {
  name:       string;
  enableKey:  keyof DynamicConfig;
  /**
   * Set when `enableKey` is an instance-level switch (one of the engine's
   * global-semantics keys): the card shows its state and points at the Setup
   * section named here instead of offering a per-squadron toggle, which the
   * engine would override to the global value on the next read.
   */
  instanceSwitch?: string;
  accentColor: string; // Tailwind color class prefix, e.g. 'indigo'
  description: string;
  /** Lower-snake key used in /api/status strategy_markets map */
  statusKey:  string;
  /** Exact `Strategy::name()` value used to key /api/vipers/status rows.
   *  Not derivable from `statusKey` — e.g. `trendcapture` ↔ `TrendReversalStrategy`. */
  strategyName: string;
}

// ── Conversion helpers ───────────────────────────────────────────────────────

/** Convert raw API value → display string for an input field. */
export function toDisplay(type: FieldType, raw: string | number): string {
  const n = parseFloat(String(raw));
  if (isNaN(n)) return String(raw);
  switch (type) {
    case 'pct':   return (n * 100).toFixed(2);    // 0.08 → "8.00"
    case 'usd':   return n.toFixed(2);             // 15    → "15.00"
    case 'price': return n.toFixed(4);             // 0.48  → "0.4800"
    case 'secs':  return String(Math.round(n));    // 1800  → "1800"
    default:      return String(raw);
  }
}

/** Convert display string → API patch value. */
export function fromDisplay(type: FieldType, display: string): string {
  const n = parseFloat(display);
  if (isNaN(n)) return display;
  switch (type) {
    case 'pct':  return (n / 100).toFixed(6); // "8.00" → "0.080000"
    case 'secs': return String(Math.round(n));
    default:     return n.toString();
  }
}

export function fieldUnit(type: FieldType): string {
  switch (type) {
    case 'usd':   return 'USDC';
    case 'pct':   return '%';
    case 'price': return 'cts';
    case 'secs':  return 's';
    default:      return '';
  }
}

// ── Squadron Deployment types ────────────────────────────────────────────────

/** Market types available for squadron deployment. */
/** A deployable market class. `helm` is not a domain: it is the operator's
 *  declaration that one squadron carries one position of their own, run by
 *  `HelmStrategy` alone, and it wins over the venue's own category. */
export type MarketType = 'crypto' | 'sports' | 'politics' | 'helm';

// ── Helm: the operator's own position ───────────────────────────────────────

export type HelmIntentStatus =
  | 'proposed' | 'acknowledged' | 'working' | 'filled' | 'partial' | 'missed' | 'closed' | 'superseded';

/** What the operator states. Decimals are strings, as everywhere in this API. */
export interface HelmIntentContent {
  thesis: string;
  /** Strictly inside (0, 1). */
  confidence: number;
  horizon: 'expiry' | 'sooner';
  falsification: string;
  entry_kind: 'taker' | 'resting';
  entry_limit_price?: string | null;
  size_usdc: string;
  stop_price?: string | null;
  take_profit_price?: string | null;
  /** RFC 3339, or null. */
  time_limit_at?: string | null;
  hold_to_settlement: boolean;
  catastrophic_floor_pct?: string | null;
}

export interface HelmIntent {
  id: number;
  squadron_id: string;
  market_id: string;
  market_name: string;
  side: 'YES' | 'NO';
  /** Version 1, exactly as first submitted. Never changes. */
  first: HelmIntentContent;
  current_version: number;
  status: HelmIntentStatus;
  status_detail?: string | null;
  critique?: string | null;
  critique_at?: string | null;
  critique_model?: string | null;
  superseded_by?: number | null;
  close_reason?: string | null;
  ghost: boolean;
  venue: string;
  session_id: string;
  created_at: string;
  acknowledged_at?: string | null;
  updated_at: string;
  closed_at?: string | null;
  token_id?: string | null;
  entry_price?: string | null;
  entry_shares?: string | null;
  working_at?: string | null;
  fee_verdict?: string | null;
  critique_requested_at?: string | null;
  critique_outcome?: 'named_it' | 'missed_it' | 'no_critique' | null;
}

export interface HelmIntentRevision {
  id: number;
  intent_id: number;
  version: number;
  reason: string;
  content: HelmIntentContent;
  created_at: string;
}

export interface HelmIntentEvent {
  id: number;
  intent_id: number;
  at: string;
  from_status?: HelmIntentStatus | null;
  to_status: HelmIntentStatus;
  detail?: string | null;
}

export interface HelmIntentDetail {
  intent: HelmIntent;
  /** What the engine reads: version 1 or the latest revision. */
  current: HelmIntentContent;
  revisions: HelmIntentRevision[];
  events: HelmIntentEvent[];
  /** Seconds the critique has been pending, or null once answered. */
  critique_pending_secs?: number | null;
}

/** Counts and the calibration gate. `calibration` is always null in phase 1. */
export interface HelmSummary {
  total: number;
  open: number;
  resolved: number;
  calibration_min_resolved: number;
  calibration_visible: boolean;
  calibration: null;
}

export type CreateHelmIntentRequest = HelmIntentContent & {
  squadron_id: string;
  side: 'YES' | 'NO';
};

/** Deployment region determines available market types. */
export type DeploymentRegion = 'us' | 'intl' | 'kalshi';

/** Response from GET /api/deployment/region. */
export interface DeploymentRegionInfo {
  region: DeploymentRegion;
  available_types: MarketType[];
}

/** A market available for squadron deployment. */
export interface AvailableMarket {
  condition_id: string;
  question: string;
  market_class: MarketType;
  end_date: string;        // ISO 8601
  liquidity: number;
  tokens: {
    yes_id: string;
    no_id: string;
  };
  /**
   * The venue's resolution criteria, verbatim. Absent where it publishes none.
   *
   * The question alone often does not say what is being bet on: "Bitcoin Up or
   * Down on October 3?" names no reference price, because the market compares two
   * timestamps rather than quoting a strike.
   */
  criteria?:     string;
}

/** Response from GET /api/markets/available. */
export interface AvailableMarketsResponse {
  markets: AvailableMarket[];
}

// ── Markets page (GET /api/markets/...) ───────────────────────────────────────
//
// Honest-state rule ([B43]): a figure the engine does not have arrives as
// `null`, never as 0. Decimals arrive as strings. A venue that publishes no
// depth, prints or history answers `published: false` with a reason; a failed
// read is an HTTP error, which is a different fact.

/** A venue surface the venue may or may not publish. */
export type Published<T> =
  | { published: true; data: T }
  | { published: false; reason: string };

/** One row of GET /api/markets/live. */
export interface LiveMarketRow {
  market_id: string;
  question: string;
  criteria?: string;
  market_class: string;
  end_date: string | null;
  /** The venue's word on whether the book is open; known only for a flown market read from its facts. */
  accepting_orders?: boolean | null;
  /** The venue's liquidity or volume figure; null for a flown market the venue list omitted. */
  liquidity: number | null;
  /** null only when the venue did not answer for a flown market (see `note`). */
  tokens: { yes_id: string; no_id: string } | null;
  squadron_id: string | null;
  squadron_asset: string | null;
  note?: string;
}

export interface LiveMarketsResponse {
  markets: LiveMarketRow[];
  as_of: string;
}

export interface SideQuote {
  bid: string | null;
  ask: string | null;
  mid: string | null;
  /** ask minus bid; negative on a crossed book, reported rather than clamped. */
  spread: string | null;
}

export interface BookSummary {
  yes: SideQuote;
  no: SideQuote;
  /** yes.ask + no.ask; null unless both asks rest. */
  ask_sum: string | null;
}

export interface MarketEntryRow {
  ts: string;
  strategy: string;
  token_id: string;
  market: string;
  side: string;
  entry_price: string;
  shares: string;
}

export interface MarketActivity {
  entries: MarketEntryRow[];
  trades: TradeRow[];
  open_positions: OpenPositionRow[];
}

/** FairValue's reading of a crypto market with the global knobs: a reading, not a decision. */
export interface ModelReadingView {
  /** The late-window rule's knob (`fairvalue_entry_window_secs`); 0 means no restriction. */
  entry_window_secs: number;
  /** Whether the rule admits an entry now; a positive edge with the window closed is a reading, not a trade. */
  entry_window_open: boolean;
  spot: number;
  strike: number;
  secs_left: number;
  sigma_realized: number;
  sigma_floor: number;
  sigma_used: number;
  event_mult: number;
  fair_yes: number;
  fair_no: number;
  required_edge: string;
  edge_yes: string | null;
  edge_no: string | null;
  samples: number;
}

export interface SportsSideLine {
  outcome_label: string;
  consensus: number;
  num_books: number;
  dispersion: number | null;
  drift: number | null;
  drift_secs: number | null;
  odds_age_secs: number;
}

export interface SportsLineView {
  yes: SportsSideLine | null;
  no: SportsSideLine | null;
  commence: string | null;
}

export interface EngineView {
  squadron: { id: string; asset: string; name: string; state: string; vipers: string[] } | null;
  verdicts: import('./api').ViperStatusRow[];
  /** Verdicts are the squadron's, keyed by its asset, not per market. */
  verdict_scope: 'squadron';
  model: ModelReadingView | null;
  model_unavailable: string | null;
  sports: SportsLineView | null;
  sports_unavailable: string | null;
}

/** GET /api/markets/{id}. */
export interface MarketDetail {
  market_id: string;
  question: string;
  criteria: string;
  leg_labels: [string, string] | null;
  yes_token: string;
  no_token: string;
  close_time: string | null;
  secs_to_close: number | null;
  state: 'live' | 'closed';
  /** Live past its listed close because the venue still accepts orders (a sports market's listed close is kick-off). */
  past_listed_close: boolean;
  resolution: 'yes' | 'no' | null;
  /** null when closed, or when the venue did not answer (see `quotes_unavailable`). */
  quotes: BookSummary | null;
  quotes_unavailable: string | null;
  ours: MarketActivity;
  engine: EngineView;
  as_of: string;
}

export interface BookLevel { price: string; size: string }
export interface LegBook { bids: BookLevel[]; asks: BookLevel[] }
/** GET /api/markets/{id}/book data: a leg the venue does not publish is null. */
export interface MarketBook { yes: LegBook | null; no: LegBook | null; as_of: string }

export interface PrintRow {
  at: string;
  taker_side: 'Buy' | 'Sell';
  leg_is_yes: boolean;
  price: string;
  size: string;
}
export interface MarketPrints { prints: PrintRow[]; as_of: string }

export interface PricePoint { at: string; price: string }
export interface MarketHistory { yes: PricePoint[] | null; no: PricePoint[] | null; hours: number; as_of: string }

/** Raptor kind with implementation status. */
export interface RaptorKind {
  id: string;
  display: string;
  implemented: boolean;
}

/** Viper kind with venue compatibility. */
export interface ViperKindInfo {
  id: string;
  display: string;
  venue_agnostic: boolean;
}

/** Request body for POST /api/squadrons/deploy. */
export interface DeploySquadronRequest {
  mode: 'quick' | 'manual';
  market_type: MarketType;
  // Quick mode: DRADIS auto-selects
  auto_config?: boolean;
  // Manual mode: user specifies
  market_id?: string;
  raptors?: string[];
  vipers?: string[];
  /** Per-viper capital budgets: viper kind id → max-exposure USDC. */
  viper_budgets?: Record<string, number>;
  /** Operator-chosen name; distinguishes two squadrons of the same class. */
  name?: string;
}

/** Response from POST /api/squadrons/deploy. */
export interface DeploySquadronResponse {
  success: boolean;
  squadron_id?: string;
  error?: string;
}

/** Response from POST /api/squadrons/{id}/stand-down. */
export interface StandDownResult {
  success: boolean;
  squadron_id: string;
  /** Set when the class's auto-deploy switch was turned off as part of this. */
  auto_deploy_disabled?: string;
  message: string;
}

/** Deployment status from GET /api/deployments. */
export interface DeploymentStatus {
  id: string;
  market_id: string;
  market_type: MarketType;
  raptors: string[];
  vipers: string[];
  /// Written by the engine: queued → claimed → trading → finished, or failed.
  /// 'deployed' was never one of them — the engine writes 'active' when the
  /// squadron starts and 'completed' when its market closes.
  status: 'pending' | 'processing' | 'active' | 'completed' | 'failed' | 'dismissed';
  squadron_id?: string;
  error?: string;
  created_at: string;
}

/** GET /api/autoscale [E91]: the auto-scaler's records and last applied factors. */
export interface AutoscaleRecord {
  strategy: string;
  market_class: string;
  underlying: string | null;
  ghost: boolean;
  trades: number;
  pnl: string;
  risked: string;
  return_on_capital: string | null;
  multiplier: string | null;
}
export interface AutoscaleStatus {
  enabled: boolean;
  /** True when the instance simulates, so the scaler reads the simulated ledger. */
  ghost: boolean;
  min_trades: number | null;
  lookback: number | null;
  records: AutoscaleRecord[];
  /** Empty while the scaler is off. */
  applied: { squadron: string; strategy: string; factor: string; market_class: string; underlying: string | null; ghost: boolean }[];
}

// ── [E86] Build a Viper ─────────────────────────────────────────────────────

/** One scripted viper's switches and values (`DynamicConfig.custom_vipers`). */
/** [E106] One window of a scripted viper's schedule: the days it starts on
 *  (1 = Monday .. 7 = Sunday) and its Eastern-time bounds as HH:MM. An end at
 *  or before the start runs overnight into the next day; "00:00" as the end
 *  means midnight. */
export interface ScheduleWindow {
  days: number[];
  start: string;
  end: string;
}

export interface CustomViperConfig {
  /** Runs at all; on by default. Off stops entries only: exits keep running. */
  enabled?: boolean;
  /** Real orders, while the instance is live too. Off: the paper ledger. */
  live?: boolean;
  /** The operator's cap, if lower than the manifest's. Decimal string. */
  max_exposure_usdc?: string | number | null;
  /** Parameter overrides, checked against the manifest by the engine. In a
   *  patch, `null` removes one override so the manifest default applies
   *  [B132]; a stored row never carries null. */
  params?: Record<string, number | string | boolean | null>;
  /** [E102a] Paper on this squadron even while the script is live on the
   *  instance. Squadron rows only; the engine refuses it on the global row. */
  paper_here?: boolean;
  /** [E102b] This squadron's share of the script's cap (decimal string);
   *  squadron rows only. */
  max_exposure_here_usdc?: string | number | null;
  /** [E106] When the viper may open a position: Eastern-time windows on
   *  chosen days; empty or absent means always. Instance-wide like `live`.
   *  Entries only: exits keep running. `null` in a patch clears it. */
  schedule?: ScheduleWindow[] | null;
  /** [E130] Send the baskets this viper returns as real orders, leg by leg.
   *  Off by default; only while `live` is on too. Instance-wide. */
  baskets_live?: boolean;
  /** [E130] A live basket's filled legs when a later leg fails: sold at the
   *  bid within the slippage cap (`flatten`, default) or kept (`hold`). */
  basket_repair?: 'flatten' | 'hold';
}

export type ScriptParamType = 'decimal' | 'int' | 'bool';

export interface ScriptParam {
  type: ScriptParamType;
  default: number | string | boolean;
  min?: number | string | null;
  max?: number | string | null;
  description?: string;
}

export interface ScriptManifest {
  name: string;
  display_name: string;
  description?: string;
  classes: string[];
  /** Empty: every venue. */
  venues: string[];
  max_exposure_usdc: number | string;
  /** [E113] How far under the bid a taker sale's limit may sit, 0.01 to 0.10.
   *  Absent means the engine default, 0.02; the saved file omits it at the default. */
  max_sell_slippage?: number | string;
  params: Record<string, ScriptParam>;
  /** [E95] Which of the squadron's markets the script trades; absent = hourly. */
  market?: 'hourly' | 'window' | 'ultra_short';
  /** [E96] Script API level the viper needs; absent = 1. */
  api_version?: number;
  /** [E96] Where an imported viper came from. Kept through edits, so the page
   *  can tell an unchanged import from an edited one. */
  origin?: ScriptOrigin;
  /** [E123] Scripted raptors the script reads (`raptor` or `raptor.field`),
   *  for the viper card's "needs" line. Absent or empty: none. */
  requires_signals?: string[];
  /** [E130] Markets streamed for the script beyond its squadron's own, read as
   *  `ctx.watch.<name>`. Absent or empty: none. */
  watch?: ScriptWatch[];
}

/** [E130] One `watch` entry: today only the hourly strike ladder. */
export interface ScriptWatch {
  name: string;
  kind: 'strike_ladder';
  /** Strikes nearest the money to stream, 2-30 (default 12). */
  near_money?: number;
}

/** [E96] Provenance of an imported viper. */
export interface ScriptOrigin {
  /** `file` for an unsigned bundle file; `dradis.live` for a bundle the
   *  community registry signed. */
  source: string;
  publisher?: string | null;
  /** The name it was exported or published under. */
  name: string;
  version?: string | null;
  sha256: string;
  imported_at: string;
}

/** [E96] Local: written here. Imported: unchanged since import. Edited: imported, then changed. */
export type ScriptProvenance = 'local' | 'imported' | 'edited';

/** [E96] A viper as a bundle file. */
export interface ViperBundle {
  format: number;
  manifest: ScriptManifest;
  source: string;
  readme?: string;
  license?: string;
  publisher?: string | null;
  version?: string | null;
  api_version?: number;
  sha256: string;
  registry_signature?: unknown;
}

/** [E96] A registry signature the engine verified. */
export interface RegistrySigned {
  publisher: string;
  version: string;
  key_id: string;
  published_at: string;
}

/** [E96] One published version in the community registry. */
export interface RegistryVersion {
  version: string;
  sha256: string;
  api_version: number;
  published_at: string;
  /** The reason, when the registry withdrew this version. */
  yanked?: string | null;
}

/** [E96] One viper in the community registry, as `GET /api/vipers/registry` lists it. */
export interface RegistryViper {
  entry: {
    publisher: string;
    name: string;
    display_name: string;
    description: string;
    classes: string[];
    venues: string[];
    market: string;
    versions: RegistryVersion[];
  };
  /** The newest version this engine can run (not yanked, script API level met). */
  available: string | null;
  runs_here: boolean;
  /** Local vipers imported from this entry. */
  installed: { name: string; version: string | null; provenance: ScriptProvenance }[];
}

/** [E97] An imported viper with a newer version, or a withdrawn one. */
export interface CommunityNotice {
  /** The local name (an import may have been renamed). */
  name: string;
  publisher: string;
  registry_name: string;
  installed: string;
  /** A newer version this engine can run. */
  available: string | null;
  /** The registry's reason, when it withdrew the installed version. */
  yanked: string | null;
  /** Edited here since the import: updating replaces the edits. */
  edited: boolean;
}

/** [E97] `GET /api/vipers/updates`: what the last registry check found. */
export interface CommunityUpdates {
  /** The six-hourly check (Setup: COMMUNITY_UPDATE_CHECK). */
  enabled: boolean;
  checked_at: string | null;
  error: string | null;
  notices: CommunityNotice[];
  /** [E97b] A newer DRADIS release than this engine, when the registry index names one. */
  engine?: EngineNotice | null;
}

export interface EngineNotice {
  current: string;
  latest: string;
  published_at: string;
  url: string | null;
}

export interface RegistryListing {
  registry: string;
  generated_at: string;
  api_version: number;
  venue: string;
  vipers: RegistryViper[];
}

/** [E96] What an import would do (`POST /api/vipers/import/check`). */
export interface ImportCheck {
  ok: boolean;
  problems: string[];
  name: string;
  exists: boolean;
  free_name: string;
  digest: string;
  manifest: ScriptManifest;
  source: string;
  readme: string;
  license: string;
  publisher: string | null;
  version: string | null;
  /** The registry's verified signature, or null for an unsigned bundle. */
  signed: RegistrySigned | null;
  /** False when the viper declares venues that do not include this engine's. */
  runs_here: boolean;
  venue: string;
  current: { manifest: ScriptManifest; source: string } | null;
}

export interface PaperSummary {
  open: number;
  closed: number;
  scored: number;
  wins: number;
  pnl: string;
  fees: string;
}

export interface PaperRow {
  id: number;
  script: string;
  squadron_id: string;
  market: string;
  side: string;
  opened_at: string;
  close_time: string | null;
  entry_price: string;
  shares: string;
  entry_fee: string;
  take_profit: string | null;
  entry_reason: string;
  script_hash: string;
  closed_at: string | null;
  exit_price: string | null;
  exit_fee: string | null;
  exit_reason: string | null;
  close_hash: string | null;
  /** [E130] Set on a basket leg: the basket and the leg's place in it. */
  basket_id?: string | null;
  leg_index?: number | null;
  pnl: string | null;
}

/** One paper trade of a script viper (`script_paper`), for the Trade Log.
 *  Decimals arrive as strings. Not money: kept out of every total. */
export interface PaperTradeRow {
  id: number;
  script: string;
  squadron_id: string;
  market: string;
  side: string;
  opened_at: string;
  closed_at: string | null;
  entry_price: string;
  shares: string;
  entry_fee: string;
  exit_price: string | null;
  exit_fee: string | null;
  take_profit: string | null;
  entry_reason: string;
  exit_reason: string | null;
  /** Null while open, and on a row closed unscored. */
  pnl: string | null;
  /** This engine's venue, as `/api/trades` files it (`kalshi`, …). */
  venue?: string | null;
  market_class?: string | null;
  /** Null for a market with no underlying (sports, politics). */
  underlying?: string | null;
  /** [E130] Set on each leg of a basket: the basket's id and the leg's place
   *  in it. Null on a single buy. */
  basket_id?: string | null;
  leg_index?: number | null;
  /** [E130] The coin of the leg's own market, when it differs from the
   *  squadron's (an ETH leg of a basket decided on btc-open). */
  leg_asset?: string | null;
  leg_book_age_ms?: number | null;
}

/** One paper trade as the Portfolio chart draws it (`/api/vipers/paper-markers`):
 *  a closed, scored row at its close or an open row at its open. */
export interface PaperMarker {
  id: number;
  ts: string;
  open: boolean;
  script: string;
  market: string;
  side: string;
  entry_price: number;
  shares: number;
  /** Null while open. */
  pnl: number | null;
  reason: string | null;
}

export interface PaperMarkers {
  rows: PaperMarker[];
  /** Some script had more rows in the window than the limit returned. */
  truncated: boolean;
}

/** What the Portfolio chart reads of a trade and of an open position. */
export type ChartTrade = Pick<TradeRow, 'ts' | 'strategy' | 'market' | 'side' | 'shares' | 'pnl' | 'reason' | 'ghost'>;
export type ChartPosition = Pick<OpenPositionRow, 'ts' | 'strategy' | 'token_id' | 'market' | 'side' | 'entry_price' | 'shares' | 'ghost_mode'>;

/** Totals over one posture's trades in a Trade Log window (`/api/tradelog`). [E112] */
export interface TradeWindowTotals {
  count: number;
  wins: number;
  losses: number;
  realized: number;
  fees: number;
}

/** Totals over the paper rows in a Trade Log window. [E112] */
export interface PaperWindowTotals {
  closed: number;
  wins: number;
  losses: number;
  realized: number;
  open: number;
}

/** What the Trade Log's window holds, computed on the server over every row
 *  in it, not only the page on screen. [E112] */
export interface TradelogWindow {
  /** Null for "everything recorded". */
  hours: number | null;
  since: string | null;
  real: TradeWindowTotals;
  ghost: TradeWindowTotals;
  paper: PaperWindowTotals;
}

/** One row of a Trade Log page: a real trade or a paper row, with the
 *  database it came from and the instant that ordered it. [E112] */
export type TradelogRow =
  | ({ kind: 'trade'; asset: string; sort_ts: string } & TradeRow)
  | ({ kind: 'paper'; asset: string; sort_ts: string } & PaperTradeRow);

export interface TradelogPage {
  rows: TradelogRow[];
  /** Cursor for the next (older) page; null when this page reached the window's left edge. */
  next_before: string | null;
  limit: number;
  window: TradelogWindow;
  /** Every strategy with a row in the window, exact ledger names, sorted. */
  strategies: string[];
}

/** [B173] How this version of a script has fared on one squadron. */
export interface ScriptHealth {
  version: string;
  errors: number;
  last_error: string | null;
  last_error_at: string | null;
  peak_operations: number;
  max_operations: number;
  near_limit: boolean;
}

/** One squadron a script runs on, with that squadron's latest status row for
 *  it (null until its first tick there). */
export interface ScriptAttachment {
  squadron: string;
  class: string;
  attached_at: string;
  /** Joined a running squadron after a save, rather than at the squadron's start. */
  hot: boolean;
  status: ViperStatusRow | null;
  /** Null before its first call there; absent on engines before 2.2.2. */
  health?: ScriptHealth | null;
}

export interface ScriptListItem {
  name: string;
  strategy: string;
  manifest: ScriptManifest;
  version: string;
  /** [E96] Full content digest. */
  digest?: string;
  provenance?: ScriptProvenance;
  saved_at: string;
  paper: PaperSummary;
  running_on: ScriptAttachment[];
}

export interface ScriptList {
  scripts: ScriptListItem[];
  broken: { name: string; error: string }[];
  venue: string;
  /** Every squadron running now and its market class, script or not. */
  squadrons: { squadron: string; class: string }[];
  dry_run_squadrons: { squadron: string; context_at: string }[];
}

export interface ScriptDetail {
  name: string;
  strategy?: string;
  manifest?: ScriptManifest;
  source?: string | null;
  version?: string;
  digest?: string;
  provenance?: ScriptProvenance;
  saved_at?: string;
  paper?: PaperSummary;
  paper_rows?: PaperRow[];
  open_positions?: number;
  /** Set when the script on disk did not load. */
  broken?: string;
  manifest_raw?: string | null;
}

export interface ScriptTemplate {
  id: string;
  title: string;
  summary: string;
  manifest: ScriptManifest;
  source: string;
}

export interface ScriptDryRun {
  squadron: string;
  context_at: string;
  context: Record<string, unknown>;
  entry: { ok?: string; error?: string };
  exits: { paper_row: number; side: string; exit: { ok?: string; error?: string } }[];
  micros: number;
  /** Absent on engines before 2.2.2. */
  operations?: number;
  max_operations?: number;
  note: string;
}

// ── [E123] Build a Raptor ──────────────────────────────────────────────────────

export type RaptorFieldType = 'int' | 'decimal' | 'bool' | 'string';
export type RaptorParamType = 'decimal' | 'int' | 'bool' | 'string';

export interface RaptorSecret {
  /** `RAPTOR_<NAME>`, or a key the Setup raptor panel manages. */
  name: string;
  /** `authorization` (with `scheme`) or an `x-...` header. */
  header: string;
  scheme?: string | null;
}

export interface RaptorField {
  type: RaptorFieldType;
  description?: string;
}

export interface RaptorParam {
  type: RaptorParamType;
  default: number | string | boolean;
  min?: number | string | null;
  max?: number | string | null;
  description?: string;
}

export interface RaptorManifest {
  name: string;
  display_name: string;
  description?: string;
  /** The one host the raptor may call: a lowercase DNS name. */
  host: string;
  /** Always `https`. */
  scheme?: string;
  secret?: RaptorSecret | null;
  /** Exact paths, or `/prefix/*`. */
  paths: string[];
  poll_secs: { default: number | string; min?: number | string };
  daily_request_cap: number | string;
  max_response_bytes?: number | string;
  fields: Record<string, RaptorField>;
  params: Record<string, RaptorParam>;
  api_version?: number;
  origin?: ScriptOrigin;
}

/** One raptor's health row, as the engine reports it. */
export interface RaptorStatus {
  name: string;
  display_name: string;
  host: string;
  healthy: boolean;
  stale: boolean;
  /** [E127] Paused by the operator: no polls, vipers read (). */
  paused?: boolean;
  over_budget: boolean;
  secret_name: string | null;
  secret_set: boolean;
  fetched_at: string | null;
  feed_age_secs: number | null;
  last_status: number | null;
  last_error: string | null;
  last_error_at: string | null;
  consecutive_failures: number;
  next_poll_at: string;
  poll_secs: number;
  used_today: number;
  cap: number;
  polls: number;
  elapsed_ms: number | null;
  fields: Record<string, unknown>;
}

export interface RaptorConsumer {
  viper: string;
  display_name: string;
  /** The fields it declared; an empty string means the whole raptor. */
  fields: string[];
}

export interface RaptorListItem {
  name: string;
  manifest: RaptorManifest;
  version: string;
  digest?: string;
  provenance?: ScriptProvenance;
  saved_at: string;
  status: RaptorStatus | null;
  consumers: RaptorConsumer[];
  /** [E127] The operator's settings and what they put in force over the manifest. */
  settings?: RaptorSettings;
  in_force?: RaptorInForce;
}

/** [E127] The operator's settings for one scripted raptor: kept apart from
 *  the manifest, so a community update that replaces the script keeps them.
 *  GET/PATCH /api/raptors/scripts/{name}/settings. */
export interface RaptorSettings {
  paused: boolean;
  /** The interval in force when not the manifest default. */
  poll_secs: number | null;
  /** A lower daily cap than the manifest's, when set. */
  daily_request_cap: number | null;
  /** Parameter values over the manifest defaults. */
  params: Record<string, unknown>;
}

/** What the raptor runs under once its settings are laid over its manifest. */
export interface RaptorInForce {
  paused: boolean;
  poll_secs: number;
  daily_request_cap: number;
  /** Every manifest parameter, the override where one applies. */
  params: Record<string, unknown>;
  /** Overrides passed over (unknown to this manifest version, or outside its
   *  type or range), with why; the default was used instead. */
  ignored: Record<string, string>;
}

export interface RaptorSettingsView {
  name: string;
  settings: RaptorSettings;
  in_force: RaptorInForce;
  limits: {
    /** The least interval the operator may set: the author's floor or the engine's. */
    poll_floor_secs: number;
    poll_max_secs: number;
    poll_default_secs: number;
    /** The manifest's cap: the operator may only go lower. */
    cap_max: number;
  };
  note?: string;
}

/** A PATCH: fields left out keep their value, null clears an override, params merge key by key (null removes one). */
export interface RaptorSettingsPatch {
  paused?: boolean;
  poll_secs?: number | string | null;
  daily_request_cap?: number | string | null;
  params?: Record<string, unknown | null>;
}

export interface RaptorList {
  raptors: RaptorListItem[];
  broken: { name: string; error: string }[];
  venue: string;
  limits: {
    min_poll_secs: number;
    max_daily_cap: number;
    max_response_bytes: number;
    allowed_secret_prefix: string;
    allowed_secret_keys: string[];
  };
}

export interface RaptorDetail extends Partial<RaptorListItem> {
  name: string;
  source?: string | null;
  broken?: string;
  manifest_raw?: string | null;
}

export interface RaptorTemplate {
  id: string;
  title: string;
  summary: string;
  manifest: RaptorManifest;
  source: string;
}

export interface RaptorBundle {
  format: number;
  manifest: RaptorManifest;
  source: string;
  readme?: string;
  license?: string;
  publisher?: string | null;
  version?: string | null;
  api_version?: number;
  sha256: string;
  registry_signature?: unknown;
}

export interface RaptorImportCheck {
  ok: boolean;
  problems: string[];
  name: string;
  exists: boolean;
  free_name: string;
  digest: string;
  manifest: RaptorManifest;
  source: string;
  readme: string;
  license: string;
  publisher: string | null;
  version: string | null;
  /** [E123] The registry's signature, verified by the engine; null for a plain export. */
  signed?: RegistrySigned | null;
  /** What the operator confirms before anything is saved. */
  network: {
    host: string;
    paths: string[];
    secret: RaptorSecret | null;
    poll_secs: number;
    daily_request_cap: number;
    max_response_bytes: number;
  };
  current: { manifest: RaptorManifest; source: string } | null;
}

/** What one Fetch once did. */
export interface RaptorFetchOnce {
  ok: boolean;
  outcome: {
    request: { path: string; query: [string, string][] } | null;
    url: string | null;
    status: number | null;
    bytes: number | null;
    elapsed_ms: number | null;
    fields: Record<string, unknown> | null;
    stale: boolean;
    error: string | null;
    spent: boolean;
    secret_set: boolean;
  };
  budget: { used_today: number; cap: number };
  note: string;
}

/** [E123] One raptor in the community registry, as `GET /api/raptors/registry` lists it. */
export interface RaptorRegistryRaptor {
  entry: {
    publisher: string;
    name: string;
    display_name: string;
    description: string;
    /** What the newest version does on the network, shown before any review. */
    host: string;
    secret: string | null;
    poll_secs: number;
    daily_request_cap: number;
    fields: string[];
    versions: RegistryVersion[];
  };
  /** The newest version this engine can run (not yanked, raptor API level met). */
  available: string | null;
  /** Local raptors imported from this entry (signed imports only). */
  installed: { name: string; version: string | null; provenance: ScriptProvenance; status: RaptorStatus | null }[];
}

export interface RaptorRegistryListing {
  registry: string;
  generated_at: string;
  api_version: number;
  raptors: RaptorRegistryRaptor[];
}
