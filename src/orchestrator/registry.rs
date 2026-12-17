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

use crate::orchestrator::Strategy;
use crate::vipers::momentum_impl::MomentumStrategyImpl;
use crate::vipers::arbitrage_impl::ArbitrageStrategyImpl;
use crate::vipers::time_decay_impl::TimeDecayStrategyImpl;
use crate::vipers::maker_impl::MakerStrategyImpl;
use crate::vipers::basis_impl::BasisStrategyImpl;
use crate::vipers::gboost_planb::GboostPlanBStrategy;
use crate::vipers::trendreversal_impl::TrendReversalStrategyImpl;
use crate::vipers::convergence_impl::ConvergenceStrategyImpl;
use crate::vipers::fairvalue_impl::FairValueStrategyImpl;
use crate::vipers::anchor_impl::AnchorStrategy;
use crate::vipers::sniper_impl::SniperStrategy;
use crate::vipers::bookline_impl::BooklineStrategy;
use crate::vipers::helm_impl::HelmStrategy;
use crate::config;
use rust_decimal_macros::dec;
use tracing::info;

/// Registry for all available strategies
pub struct StrategyRegistry;

impl StrategyRegistry {
    /// Boot-time banner: print the active (compiled-in) per-viper thresholds so every
    /// session.log self-documents exactly which params the running binary holds —
    /// removing any ambiguity between "edited in source" and "live in prod".
    ///
    /// Reversal/threshold pct values that are oracle-relative (pct × oracle_price) are
    /// printed as the raw pct; their absolute dollar value is price-dependent at runtime.
    /// Gboost entry threshold is the STARTUP DEFAULT only — the live value may be
    /// overridden via DynamicConfig (PATCH /api/config) and persisted in SQLite.
    fn log_active_thresholds() {
        info!("🧭 Active viper thresholds (compiled-in defaults):");
        info!(
            "   Momentum    | threshold_pct={} (×oracle) | min_entry=${} | TP={}% SL={}% | max_ask_sum={}",
            config::MOMENTUM_THRESHOLD_PCT, config::MOMENTUM_MIN_ENTRY_PRICE,
            config::MOMENTUM_TARGET_PROFIT_PERCENT * dec!(100),
            config::MOMENTUM_STOP_LOSS_PERCENT * dec!(100),
            config::MOMENTUM_MAX_ENTRY_ASK_SUM,
        );
        info!(
            "   Arbitrage   | profit_thr={} | max_leg_price=${} | max_fill_gap=${} | max_leg_obi={}",
            config::ARBITRAGE_PROFIT_THRESHOLD, config::ARBITRAGE_MAX_LEG_PRICE,
            config::ARBITRAGE_MAX_FILL_GAP, config::ARBITRAGE_MAX_LEG_OBI,
        );
        info!(
            "   Maker       | min_spread=${} | entry=[${}..${}] | TP={}% SL={}%",
            config::MAKER_MIN_SPREAD, config::MAKER_MIN_ENTRY_PRICE, config::MAKER_MAX_ENTRY_PRICE,
            config::MAKER_TARGET_PROFIT_PERCENT * dec!(100),
            config::MAKER_STOP_LOSS_PERCENT * dec!(100),
        );
        info!(
            "   Basis       | skew_thr={} | max_entry=${} | TP={}% SL={}%",
            config::BASIS_ENTRY_SKEW_THRESHOLD, config::BASIS_MAX_ENTRY_PRICE,
            config::BASIS_TARGET_PROFIT_PERCENT * dec!(100),
            config::BASIS_STOP_LOSS_PERCENT * dec!(100),
        );
        info!(
            "   Gboost      | plan B: margin={} side_margin={} | trade_size=${} | TP={}% SL={}% (startup defaults)",
            config::GBOOST_PLANB_MARGIN, config::GBOOST_PLANB_SIDE_MARGIN, config::GBOOST_PLANB_TRADE_SIZE_USDC,
            config::GBOOST_PLANB_TAKE_PROFIT_PCT * dec!(100),
            config::GBOOST_PLANB_STOP_LOSS_PCT * dec!(100),
        );
        info!(
            "   {}| mode={} exhaust_mult={} | TP={}% SL={}% (fade) | min_entry=${} late=${} | max_ask_sum={}",
            if config::TRENDREVERSAL_MODE { "TrendReversal" } else { "TrendCapture " },
            if config::TRENDREVERSAL_MODE { "FADE drift" } else { "FOLLOW drift" },
            config::TRENDREVERSAL_EXHAUSTION_MULT,
            config::TRENDREVERSAL_TARGET_PROFIT_PCT * dec!(100),
            config::TRENDREVERSAL_STOP_LOSS_PCT * dec!(100),
            config::TRENDCAPTURE_MIN_ENTRY_PRICE,
            config::TRENDCAPTURE_LATE_MARKET_MIN_ENTRY_PRICE, config::TRENDCAPTURE_MAX_ENTRY_ASK_SUM,
        );
        info!(
            "   Convergence | pulse_thr={} coh_min={} cvd_margin={} | size=${} max_exp=${} | TP={}% SL={}% (BTC-only, live)",
            config::CONVERGENCE_PULSE_THRESHOLD, config::CONVERGENCE_COHERENCE_MIN,
            config::CONVERGENCE_CVD_CONFIRM_MARGIN, config::CONVERGENCE_POSITION_SIZE_USDC,
            config::CONVERGENCE_MAX_EXPOSURE_USDC,
            config::CONVERGENCE_TARGET_PROFIT_PERCENT * dec!(100),
            config::CONVERGENCE_STOP_LOSS_PERCENT * dec!(100),
        );
        info!(
            "   FairValue   | base_edge={} min_edge={} taper={}s | pin={}σ/{}s | size=${} max_exp=${} | TP={}% SL={}%",
            config::FAIRVALUE_BASE_EDGE, config::FAIRVALUE_MIN_EDGE, config::FAIRVALUE_EDGE_TAPER_SECS,
            config::FAIRVALUE_PIN_MIN_SIGMA, config::FAIRVALUE_PIN_GUARD_SECS,
            config::FAIRVALUE_TRADE_SIZE_USDC, config::FAIRVALUE_MAX_EXPOSURE_USDC,
            config::FAIRVALUE_TARGET_PROFIT_PERCENT * dec!(100),
            config::FAIRVALUE_STOP_LOSS_PERCENT * dec!(100),
        );
    }

    /// Create a vector of ALL strategy instances.
    /// Every strategy is always instantiated so the DynamicConfig hot-patch can
    /// enable or disable any of them during a running session via the Control Tower UI.
    pub fn create_all_strategies() -> Vec<Box<dyn Strategy>> {
        // Once per process, despite its name promising as much. Venues that
        // rediscover their primary market on a timer rebuild the squadron each
        // cycle — the Kalshi trader does so every two minutes — and this banner
        // is 24 lines. In an 8-minute QA capture it was 40% of the log, burying
        // the gate decisions an operator is actually reading for.
        static BANNER: std::sync::Once = std::sync::Once::new();
        BANNER.call_once(Self::log_active_thresholds);
        let mut all: Vec<Box<dyn Strategy>> = vec![
            Box::new(MomentumStrategyImpl::new())          as Box<dyn Strategy>,
            Box::new(ArbitrageStrategyImpl::default())                as Box<dyn Strategy>,
            Box::new(TimeDecayStrategyImpl)                as Box<dyn Strategy>,
            Box::new(MakerStrategyImpl::new())             as Box<dyn Strategy>,
            Box::new(BasisStrategyImpl::new())             as Box<dyn Strategy>,
            Box::new(GboostPlanBStrategy::new())           as Box<dyn Strategy>,
            Box::new(TrendReversalStrategyImpl::new())      as Box<dyn Strategy>,
            Box::new(ConvergenceStrategyImpl::new())       as Box<dyn Strategy>,
            Box::new(FairValueStrategyImpl::new())         as Box<dyn Strategy>,
            // Market-anchored gamma on hourly crypto markets: a taker buy of the
            // cheap side, held to settlement, with its own ledger of readings.
            Box::new(AnchorStrategy::new())                as Box<dyn Strategy>,
            // [E132] The favorite in the last minutes of the 15-minute market,
            // held to settlement.
            Box::new(SniperStrategy::new())                as Box<dyn Strategy>,
            Box::new(BooklineStrategy::new())              as Box<dyn Strategy>,
            // The operator's viper. Selected only by the `helm` class, which
            // carries nothing else; on every other class the kind filter below
            // leaves it out. Inert until the intent model lands.
            Box::new(HelmStrategy::new())                  as Box<dyn Strategy>,
        ];
        // [E86] One adapter per loaded operator script, after the built-ins.
        // Each looks its script up by name every tick, so a save applies
        // without rebuilding the squadron, and a deleted script holds.
        all.extend(crate::vipers::scripted::adapters());
        all
    }

    /// Instantiate exactly the strategies meaningful for a market class.
    ///
    /// `kinds` comes from `db::vipers_for_class`, the taxonomy that says a
    /// politics market gets Arbitrage and Maker while a crypto market gets all
    /// nine. Filtering here is what makes that taxonomy load-bearing rather than
    /// descriptive.
    ///
    /// An empty `kinds` yields no strategies. That is deliberate and matches the
    /// venue traders, which warn and run dashboard-only: a class with no vipers
    /// configured should sit out, not silently fall back to all nine.
    pub fn create_strategies_for_kinds(kinds: &[String]) -> Vec<Box<dyn Strategy>> {
        Self::create_all_strategies()
            .into_iter()
            .filter(|s| kinds.iter().any(|k| k == strategy_name_to_kind(&s.name())))
            .collect()
    }

    /// Create only momentum strategy
    pub fn create_momentum() -> Box<dyn Strategy> {
        Box::new(MomentumStrategyImpl::new())
    }

    /// Create only arbitrage strategy
    pub fn create_arbitrage() -> Box<dyn Strategy> {
        Box::new(ArbitrageStrategyImpl::default())
    }

    /// Create only time decay strategy
    pub fn create_time_decay() -> Box<dyn Strategy> {
        Box::new(TimeDecayStrategyImpl)
    }

    /// Create only maker strategy
    pub fn create_maker() -> Box<dyn Strategy> {
        Box::new(MakerStrategyImpl::new())
    }

    /// Return the names of all strategies, in priority order for orphan adoption.
    /// All strategies are always registered — DynamicConfig controls whether they trade.
    pub fn strategy_names() -> Vec<String> {
        vec![
            "MomentumStrategy",
            "ArbitrageStrategy",
            "TimeDecayStrategy",
            "MakerStrategy",
            "BasisStrategy",
            "GboostStrategy",
            "TrendReversalStrategy",
            "ConvergenceStrategy",
            "FairValueStrategy",
            "BooklineStrategy",
            // Holds taker positions to settlement, so an orphan on an hourly
            // market it was flying is adopted under its name and left to settle.
            crate::vipers::anchor_impl::STRATEGY_NAME,
            // [E132] Holds to settlement as well: an orphan on a 15-minute
            // market it flies is adopted under its name and left to settle.
            crate::vipers::sniper_impl::STRATEGY_NAME,
            // Last, so it is the lowest adoption priority: an on-chain orphan
            // that no running viper claims must never be adopted as the
            // operator's conviction. Inside a Helm squadron the running set is
            // Helm alone, so adoption there is correct by construction.
            crate::vipers::helm_impl::STRATEGY_NAME,
        ]
        .into_iter().map(|s| s.to_string()).collect()
    }

    /// Returns the priority of a strategy (lower number = higher priority).
    /// Returns None if the strategy name is not found.
    pub fn get_strategy_priority(strategy_name: &str) -> Option<usize> {
        Self::strategy_names().iter().position(|s| s == strategy_name)
    }
}

/// Map a registry strategy name (`"ArbitrageStrategy"`) to its taxonomy viper
/// kind id (`"arbitrage"`) so resolved kinds can select strategy impls.
///
/// Lives here rather than beside each venue loop because all three venues need
/// the same mapping, and two of them had grown byte-identical private copies
/// while the third had none — which is precisely why the intl CLOB ran all nine
/// vipers on markets its own taxonomy limited to two.
pub fn strategy_name_to_kind(name: &str) -> &'static str {
    match name {
        "ArbitrageStrategy"     => "arbitrage",
        "MakerStrategy"         => "maker",
        "MomentumStrategy"      => "momentum",
        "TimeDecayStrategy"     => "time_decay",
        "BasisStrategy"         => "basis",
        "GboostStrategy"        => "gboost",
        "ConvergenceStrategy"   => "convergence",
        "FairValueStrategy"     => "fairvalue",
        "BooklineStrategy"      => "bookline",
        crate::vipers::anchor_impl::STRATEGY_NAME => crate::vipers::anchor_impl::KIND,
        crate::vipers::sniper_impl::STRATEGY_NAME => crate::vipers::sniper_impl::KIND,
        "TrendReversalStrategy" => "trendcapture",
        "TrendCaptureStrategy"  => "trendcapture", // legacy alias (pre-rename positions)
        crate::vipers::helm_impl::STRATEGY_NAME => crate::vipers::helm_impl::KIND,
        other => match crate::vipers::scripted::store::script_of(other) {
            // [E86] An operator script: `script:<name>`, interned once.
            Some(script) => crate::vipers::scripted::store::kind_of(script),
            None => "",
        },
    }
}

#[cfg(test)]
mod class_filter_tests {
    use super::*;

    // These build real strategy impls; some spawn background tasks on first
    // use, so they run inside a runtime.

    fn kinds(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    /// Every strategy the registry builds must map to a non-empty kind, or it
    /// would be silently unselectable for every market class.
    #[tokio::test]
    async fn every_registry_strategy_maps_to_a_kind() {
        for s in StrategyRegistry::create_all_strategies() {
            assert_ne!(
                strategy_name_to_kind(&s.name()), "",
                "{} has no taxonomy kind — it can never be selected", s.name(),
            );
        }
    }

    /// The case from production: a politics squadron is limited to two vipers,
    /// and must not instantiate the seven crypto ones.
    #[tokio::test]
    async fn politics_class_gets_only_its_two_vipers() {
        let got = StrategyRegistry::create_strategies_for_kinds(&kinds(&["arbitrage", "maker"]));
        let mut names: Vec<_> = got.iter().map(|s| s.name()).collect();
        names.sort();
        assert_eq!(names, vec!["ArbitrageStrategy", "MakerStrategy"]);
    }

    #[tokio::test]
    async fn crypto_class_gets_all_nine() {
        let all = StrategyRegistry::create_all_strategies();
        let kinds: Vec<String> = all
            .iter()
            .map(|s| strategy_name_to_kind(&s.name()).to_string())
            .collect();
        assert_eq!(StrategyRegistry::create_strategies_for_kinds(&kinds).len(), all.len());
    }

    #[tokio::test]
    async fn empty_class_runs_nothing_rather_than_everything() {
        assert!(StrategyRegistry::create_strategies_for_kinds(&[]).is_empty());
    }

    /// The Helm class carries one kind, and that kind must select exactly the
    /// Helm strategy — not Helm plus whatever shares a prefix or a default arm.
    #[tokio::test]
    async fn helm_kind_selects_exactly_the_helm_strategy() {
        let got = StrategyRegistry::create_strategies_for_kinds(&kinds(&["helm"]));
        let names: Vec<_> = got.iter().map(|s| s.name()).collect();
        assert_eq!(names, vec!["HelmStrategy"]);
    }

    /// The reverse: the crypto suite, as the taxonomy seeds it, must not pull
    /// Helm in. The kinds here mirror `db::seed_market_taxonomy`'s crypto rows.
    #[tokio::test]
    async fn the_crypto_suite_does_not_include_helm() {
        let crypto = kinds(&[
            "arbitrage", "maker", "momentum", "gboost", "basis",
            "time_decay", "trendcapture", "convergence", "fairvalue", "anchor", "sniper",
        ]);
        let got = StrategyRegistry::create_strategies_for_kinds(&crypto);
        assert_eq!(got.len(), 11);
        assert!(!got.iter().any(|s| s.name() == "HelmStrategy"));
    }

    /// Lowest adoption priority, so an orphan nothing else claims is never
    /// labeled as the operator's conviction.
    #[test]
    fn helm_is_last_in_adoption_order() {
        let names = StrategyRegistry::strategy_names();
        assert_eq!(names.last().map(String::as_str), Some("HelmStrategy"));
        assert_eq!(
            StrategyRegistry::get_strategy_priority("HelmStrategy"),
            Some(names.len() - 1),
        );
    }

    /// Anchor holds taker positions to settlement, so an orphan on its market
    /// is adopted under its name, ahead of Helm and behind every older viper.
    #[test]
    fn anchor_adopts_orphans_under_its_name() {
        let names = StrategyRegistry::strategy_names();
        let anchor = StrategyRegistry::get_strategy_priority(crate::vipers::anchor_impl::STRATEGY_NAME).expect("in the adoption order");
        assert_eq!(anchor, names.len() - 3);
        assert!(anchor > StrategyRegistry::get_strategy_priority("BooklineStrategy").unwrap());
    }

    /// [E132] The Closing Sniper holds to settlement too: adopted under its
    /// name, after Anchor and ahead of Helm.
    #[test]
    fn sniper_adopts_orphans_under_its_name() {
        let names = StrategyRegistry::strategy_names();
        let sniper = StrategyRegistry::get_strategy_priority(crate::vipers::sniper_impl::STRATEGY_NAME).expect("in the adoption order");
        assert_eq!(sniper, names.len() - 2);
        assert_eq!(crate::orchestrator::registry::strategy_name_to_kind(crate::vipers::sniper_impl::STRATEGY_NAME), "sniper");
    }

    /// The pre-rename position label still selects the renamed impl.
    #[test]
    fn legacy_trendcapture_alias_still_resolves() {
        assert_eq!(strategy_name_to_kind("TrendCaptureStrategy"), "trendcapture");
        assert_eq!(strategy_name_to_kind("TrendReversalStrategy"), "trendcapture");
    }
}
