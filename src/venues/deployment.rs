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

//! Venue-neutral deployment queue consumer.
//!
//! The Control Tower's deploy endpoint writes a row to `deployment_queue`; a
//! consumer picks it up and runs the market. That consumer was written for
//! Kalshi and lived in its trader, so Polymarket US — which had no consumer at
//! all — refused every deploy while still offering a Deploy button, and the
//! intl CLOB used a third, unrelated path.
//!
//! Almost none of the machinery was ever venue-specific. Requeueing interrupted
//! rows, claiming one so a second tick cannot start it twice, the status
//! transitions, the auto-deploy seeder and its dedupe are all queue mechanics.
//! Exactly two things differ per venue: turning a market id into something the
//! venue can trade, and choosing a market for a class. Those are the two methods
//! of [`DeploymentRunner`]; everything else lives here once.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::helpers::db;
use crate::helpers::dynamic_config::DynamicConfig;
use crate::cag::Cag;

/// How often the deployment queue is polled. Operational plumbing rather than a
/// trading parameter, so it stays a compile-time constant alongside the trade
/// loops' other cadences rather than becoming a Control Tower knob.
pub const DEPLOY_POLL_SECS: u64 = 5;

/// Market classes DRADIS keeps a squadron running for on its own, subject to
/// the `auto_deploy_*` switches. Crypto is absent because every venue's own
/// rotation loop or wing already owns it.
pub const AUTO_DEPLOY_CLASSES: [&str; 2] = ["politics", "sports"];

/// Id prefix identifying a deployment the seeder created rather than an operator.
///
/// The distinction decides how a failure is reported: an operator chose their
/// market and must be told loudly if it did not start, whereas a seeded one is
/// replaced by the next tick and should not leave a row demanding manual
/// cleanup.
pub const AUTO_DEPLOY_ID_PREFIX: &str = "autodeploy-";

/// Marker text meaning "the market closed between discovery and deployment".
///
/// Auto-deploy discovery filters on `active=true&closed=false`, but a sports
/// market can finish in the seconds between being picked and being resolved —
/// a tennis match ends, and the per-market lookup returns nothing. Refusing to
/// deploy is correct; leaving a FAILED row behind is not, because the seeder
/// heals it on the very next tick. Both halves match on this constant rather
/// than on free text so the two cannot drift apart.
pub const ERR_MARKET_CLOSED: &str = "market closed before deployment could start";

/// What a venue must supply for the shared queue consumer to drive it.
///
/// Deliberately narrow. Anything expressible in terms of the queue belongs in
/// [`run_deployment_processor`], not here — a venue that has to reimplement
/// claiming or dedupe is how the two consumers drifted apart in the first place.
#[async_trait::async_trait]
pub trait DeploymentRunner: Send + Sync + 'static {
    /// Human label for log lines ("Kalshi", "Polymarket US").
    fn venue_label(&self) -> &'static str;

    /// Resolve `market_id` and trade it until `cancel` fires.
    ///
    /// Returns an error only when the market cannot be resolved or started; a
    /// market that trades and then closes is a success. The error text is
    /// recorded against the deployment row and shown to the operator, so it
    /// should say what went wrong in their terms.
    /// The whole queue row is passed, not just the market id, because the
    /// operator chose more than a market: `viper_budgets` carries the per-viper
    /// exposure they set in the deploy dialog. Narrowing this to
    /// `(market_id, class, name)` is what let Kalshi and Polymarket US collect
    /// those budgets in the UI, store them, and then silently fly the
    /// compile-time exposure instead.
    async fn run_pinned(
        &self,
        dep: &db::PendingDeployment,
        cancel: CancellationToken,
    ) -> anyhow::Result<()>;

    /// Highest-volume open market in `class` within `max_days_to_close` and
    /// with at least `min_liquidity_usd` of 24h volume, or `None` when the
    /// venue has nothing suitable open right now.
    ///
    /// `None` is not an error: an out-of-season sport or a quiet politics
    /// calendar is ordinary, and the seeder simply tries again next tick. The
    /// volume floor is what makes a thin slate produce `None` rather than the
    /// least-dead market on it — a venue that reports no volume at all
    /// (Polymarket US) treats 0 as "not reported" and ignores the floor.
    async fn select_market(
        &self,
        class: &str,
        max_days_to_close: u32,
        min_liquidity_usd: f64,
    ) -> Option<String>;
}


/// Apply the per-viper capital budgets an operator chose in the deploy dialog.
///
/// Returns whether anything was applied, so the caller only persists on change.
///
/// This lived in `cag::adama` and so ran on Polymarket International alone. The
/// deploy dialog collects these budgets on every venue and `queue_deployment`
/// stores them on every venue, but Kalshi and Polymarket US never read them
/// back: their squadrons flew the compile-time exposure while the UI reported
/// the operator's number. It belongs beside the queue that carries it.
pub(crate) fn apply_viper_budgets(
    cfg: &mut DynamicConfig,
    budgets: &HashMap<String, f64>,
) -> bool {
    let mut applied = false;
    for (kind, usdc) in budgets {
        if !usdc.is_finite() || *usdc < 0.0 {
            warn!("Ignoring invalid deploy budget for viper '{}': {}", kind, usdc);
            continue;
        }
        let Ok(amount) = rust_decimal::Decimal::try_from(*usdc) else {
            warn!("Ignoring unrepresentable deploy budget for viper '{}': {}", kind, usdc);
            continue;
        };
        let slot = match kind.as_str() {
            "arbitrage"    => &mut cfg.arbitrage_max_exposure_usdc,
            "time_decay"   => &mut cfg.time_decay_max_exposure_usdc,
            "momentum"     => &mut cfg.momentum_max_exposure_usdc,
            "maker"        => &mut cfg.maker_max_exposure_usdc,
            "basis"        => &mut cfg.basis_max_exposure_usdc,
            "gboost"       => &mut cfg.gboost_max_exposure_usdc,
            "trendcapture" => &mut cfg.trendcapture_max_exposure_usdc,
            "convergence"  => &mut cfg.convergence_max_exposure_usdc,
            // Every id seeded into `viper_kind` needs an arm here or the
            // operator's chosen budget is dropped and the squadron flies on the
            // compile-time default — while the deploy UI reports success.
            // `viper_kinds_all_have_a_budget_slot` pins the two lists together.
            "fairvalue"    => &mut cfg.fairvalue_max_exposure_usdc,
            "bookline"     => &mut cfg.bookline_max_exposure_usdc,
            "anchor"       => &mut cfg.anchor_max_exposure_usdc,
            "sniper"       => &mut cfg.sniper_max_exposure_usdc,
            // Helm's cap is the ceiling on the operator's own notional. It is
            // read from the squadron's row like every other, and Helm squadrons
            // share one position map, so a budget set here caps the sum.
            "helm"         => &mut cfg.helm_max_exposure_usdc,
            other => {
                warn!("Unknown viper kind '{}' in deploy budgets — skipped", other);
                continue;
            }
        };
        *slot = amount;
        info!("💰 Deploy budget: {} max exposure set to ${}", kind, amount);
        applied = true;
    }
    applied
}

/// Drain the deployment queue until `cancel` fires, seeding auto-deploy classes
/// along the way.
pub async fn run_deployment_processor<R: DeploymentRunner>(
    runner: Arc<R>,
    cag: Cag,
    cancel: CancellationToken,
) {
    let label = runner.venue_label();
    let mut ticker = tokio::time::interval(Duration::from_secs(DEPLOY_POLL_SECS));
    info!("📋 {label} deployment processor started — operator-deployed squadrons enabled");

    // Nothing can be mid-flight at startup, so any row still marked active or
    // processing belongs to a previous process. Return it to the queue rather
    // than stranding it: the Control Tower restarts the engine for ordinary
    // config changes, and an operator should not silently lose every squadron
    // they deployed each time they adjust a setting.
    match db::requeue_interrupted_deployments().await {
        0 => {}
        n => info!("📋 Requeued {n} deployment(s) interrupted by the last restart"),
    }

    loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                info!("📋 {label} deployment processor stopping");
                return;
            }
            _ = ticker.tick() => {}
        }

        // A retired instance starts nothing: the instance replacing it is taking
        // over the wallet. The flag outlives restarts, so this holds after one too.
        if crate::helpers::migration::is_retired() {
            continue;
        }

        // Seed the classes DRADIS is configured to keep running. Ordered after
        // the requeue above so a squadron restored from the last process is
        // already visible and is not duplicated.
        seed_auto_deployments(runner.as_ref(), &cag).await;

        for dep in db::fetch_pending_deployments().await {
            // Claim it first. fetch_pending_deployments only returns rows still
            // marked 'pending', so this is what stops the next tick — five
            // seconds away — from starting the same market a second time.
            if let Err(e) = db::update_deployment_status(&dep.id, "processing", None, None).await {
                warn!("📋 Could not claim deployment {}: {e}", dep.id);
                continue;
            }
            if let Err(e) = db::update_deployment_status(&dep.id, "active", None, None).await {
                warn!("📋 Could not mark deployment {} active: {e}", dep.id);
            }

            let runner_t = Arc::clone(&runner);
            // A child token so standing the venue down stops deployed markets too.
            let cancel_t = cancel.child_token();
            let dep_id = dep.id.clone();
            let class = dep.market_type.clone();
            let market_id = dep.market_id.clone();
            let cag_t = cag.clone();

            tokio::spawn(async move {
                info!("📋 Deploying {class} squadron on [{market_id}]");
                match runner_t.run_pinned(&dep, cancel_t).await {
                    Ok(()) => {
                        info!("📋 Deployed {class} squadron finished");
                        let _ = db::update_deployment_status(&dep_id, "completed", None, None).await;
                        // Venue-neutral retirement: the squadron this row
                        // produced has finished its market. The intl patrol
                        // retires itself with a precise reason first and this
                        // is then a no-op; the Kalshi and US loops only mark
                        // state, so without this their finished squadrons sat
                        // in the registry until restart.
                        if let Some(sq) = db::deployment_squadron(&dep_id).await {
                            cag_t.retire(&sq, "deployment finished: its market closed");
                        }
                    }
                    Err(e) => {
                        // Recorded against the row so the Control Tower can show
                        // it. A deployment that fails silently is indistinguishable
                        // from one still starting, forever.
                        let msg = e.to_string();
                        // A seeded deployment that lost the race to a closing
                        // market is retired rather than failed: nothing is wrong,
                        // nobody chose that market, and the next tick picks a live
                        // one. Left as FAILED these accumulate — sports markets
                        // close constantly — and an operator faces a growing list
                        // of hex ids to dismiss by hand, which reads as a broken
                        // system when it is the opposite. Any OTHER failure still
                        // fails loudly, seeded or not.
                        let seeded = dep_id.starts_with(AUTO_DEPLOY_ID_PREFIX);
                        if seeded && msg.contains(ERR_MARKET_CLOSED) {
                            info!("📋 Seeded {class} deployment retired — {msg}");
                            let _ = db::update_deployment_status(&dep_id, "dismissed", None, Some(&msg)).await;
                        } else {
                            warn!("📋 Deployment {dep_id} failed — {msg}");
                            let _ = db::update_deployment_status(&dep_id, "failed", None, Some(&msg)).await;
                        }
                    }
                }
            });
        }
    }
}

/// Keep a squadron running for every market class DRADIS is configured to
/// deploy on its own.
///
/// The seed goes through the ordinary deployment queue rather than spawning a
/// second lifecycle beside it: the resulting squadron is indistinguishable from
/// one an operator deployed, shows up in the Control Tower with the same status
/// transitions, and is stood down the same way.
///
/// Idempotent by construction: a class is seeded only when it has no live
/// squadron and no row already waiting, so this is safe on every tick. When a
/// seeded market closes its squadron ends and the next tick picks a fresh one —
/// that, rather than an internal rotation, is what keeps the class populated.
async fn seed_auto_deployments<R: DeploymentRunner + ?Sized>(runner: &R, cag: &Cag) {
    let Some(pool) = db::pool() else {
        warn!("📋 Auto-deploy: DB unavailable, skipping this pass");
        return;
    };
    let live: Vec<String> = cag
        .list_squadrons()
        .into_iter()
        .filter(|sq| sq.state != "STOOD_DOWN")
        .map(|sq| sq.asset.to_ascii_lowercase())
        .collect();
    // Every class with a deployment still in flight — including one being
    // claimed right now, which is briefly in neither the pending queue nor the
    // squadron list.
    let queued = db::deployment_classes_in_flight(pool).await;

    // Read the operator's switches fresh each pass so turning one off takes
    // effect without a restart. Only reached when a class actually needs
    // seeding, so the cost is a read on an idle tick at most. From the live
    // broadcast, which holds what the DB holds: an idle sports slot reaches this
    // every 5 s for as long as it has no games, and reading through
    // `load_or_default` here used to write a 12 KB history row each time
    // (17,000 a day; a customer's ledger hit 1.1 GB). The DB read covers only
    // the pre-registration window.
    let mut cfg: Option<Arc<DynamicConfig>> = None;

    for class in AUTO_DEPLOY_CLASSES {
        if live.iter().any(|a| a == class) || queued.iter().any(|q| q == class) {
            continue;
        }
        let cfg = match &cfg {
            Some(c) => Arc::clone(c),
            None => {
                let c = match crate::helpers::dynamic_config::global_config_tx() {
                    Some(tx) => tx.borrow().clone(),
                    None => DynamicConfig::load_or_default().await,
                };
                cfg = Some(Arc::clone(&c));
                c
            }
        };
        let enabled = match class {
            "politics" => cfg.auto_deploy_politics,
            "sports" => cfg.auto_deploy_sports,
            _ => false,
        };
        if !enabled {
            continue;
        }

        // Decimal in the config so it edits like every other dollar knob; f64
        // here because that is what every venue's volume figure is.
        let floor = f64::try_from(cfg.deploy_min_liquidity_usd).unwrap_or(0.0).max(0.0);
        let Some(market_id) = runner.select_market(class, cfg.deploy_max_days_to_close, floor).await else {
            // Nothing suitable open right now (out-of-season sports, a quiet
            // politics calendar, or nothing above the volume floor). Not an
            // error — the next tick tries again. Idle is the intended answer
            // to a thin slate; the alternative is a squadron on a market with
            // no book, which looks busier and does nothing.
            debug!("📋 Auto-deploy: no {class} market available yet (volume floor ${floor:.0})");
            continue;
        };

        let raptors = db::raptors_for_class(pool, class).await;
        let vipers  = db::vipers_for_class(pool, class).await;

        let id = format!("{AUTO_DEPLOY_ID_PREFIX}{class}-{}", chrono::Utc::now().timestamp());
        match db::queue_deployment(&id, &market_id, class, "", &raptors, &vipers, &Default::default()).await {
            Ok(()) => info!("📋 Auto-deploying {class} squadron on [{market_id}]"),
            Err(e) => warn!("📋 Auto-deploy of {class} failed to queue: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AUTO_DEPLOY_CLASSES;

    /// Crypto is deliberately absent. Every venue's own rotation loop or wing
    /// already keeps a crypto squadron running, so seeding one would produce a
    /// second squadron on a class that is never empty — and the seeder's dedupe
    /// would then be the only thing preventing a duplicate on every tick.
    #[test]
    fn crypto_is_not_auto_seeded() {
        assert!(!AUTO_DEPLOY_CLASSES.contains(&"crypto"));
    }

    /// These strings are matched against `market_type` in the queue and against
    /// squadron assets, both of which are lowercase. A capitalised entry here
    /// would silently never match and the class would never seed.
    #[test]
    fn seeded_classes_are_lowercase() {
        for c in AUTO_DEPLOY_CLASSES {
            assert_eq!(*c, c.to_ascii_lowercase(), "{c} would never match");
        }
    }
}

#[cfg(test)]
mod runner_records_squadron_tests {
    /// Every `DeploymentRunner` records the squadron its deployment produced.
    ///
    /// The processor writes `processing`, `active` and `completed` to the row
    /// and knows no squadron id at any of them; only the runner that spawns
    /// the squadron does. For a long time nothing wrote it: every row in the
    /// production table had `squadron_id IS NULL`, and a modal polling for it
    /// hung on a squadron that was patrolling the whole time. This scans the
    /// source of each runner for the one call that records it, so a new
    /// venue's runner cannot ship without one.
    #[test]
    fn every_deployment_runner_records_its_squadron_id() {
        let files = [
            ("src/cag/adama.rs", include_str!("../cag/adama.rs")),
            ("src/venues/kalshi/trader.rs", include_str!("kalshi/trader.rs")),
            ("src/venues/us/trader.rs", include_str!("us/trader.rs")),
        ];
        for (name, src) in files {
            assert!(
                src.contains("DeploymentRunner for"),
                "{name} no longer implements DeploymentRunner — update this test's file list",
            );
            assert!(
                src.contains("set_deployment_squadron("),
                "{name} implements DeploymentRunner but never records the squadron it produced",
            );
        }
    }
}

#[cfg(test)]
mod budget_coverage_tests {
    /// Viper kinds `apply_viper_budgets` can route a deploy budget to. Kept
    /// beside the match above so the two are edited together.
    const BUDGETED_KINDS: &[&str] = &[
        "arbitrage", "time_decay", "momentum", "maker", "basis",
        "gboost", "trendcapture", "convergence", "fairvalue", "bookline", "anchor", "sniper", "helm",
    ];

    /// A viper seeded into `viper_kind` with no arm in the budget match has its
    /// deploy budget silently dropped: the squadron flies on the compile-time
    /// exposure rather than the operator's, and the deploy UI still reports
    /// success. FairValue shipped that way — seeded, with a
    /// `fairvalue_max_exposure_usdc` field, and no route to reach it.
    #[test]
    fn every_seeded_viper_kind_has_a_budget_slot() {
        let missing: Vec<&str> = crate::helpers::db::VIPER_KINDS
            .iter()
            .map(|(id, _, _)| *id)
            .filter(|id| !BUDGETED_KINDS.contains(id))
            .collect();
        assert!(missing.is_empty(), "viper kinds with no deploy-budget slot: {missing:?}");
    }

    /// A Helm deploy budget lands on the Helm cap and nothing else.
    #[test]
    fn a_helm_budget_sets_the_helm_cap() {
        let mut cfg = crate::helpers::dynamic_config::DynamicConfig::default();
        let before = cfg.clone();
        let budgets = std::collections::HashMap::from([("helm".to_string(), 12.5_f64)]);
        assert!(super::apply_viper_budgets(&mut cfg, &budgets));
        assert_eq!(cfg.helm_max_exposure_usdc, rust_decimal_macros::dec!(12.5));
        cfg.helm_max_exposure_usdc = before.helm_max_exposure_usdc;
        assert_eq!(serde_json::to_string(&cfg).unwrap(), serde_json::to_string(&before).unwrap());
    }

    /// And the reverse: a budget arm for a kind nobody seeds is dead code that
    /// reads as coverage.
    #[test]
    fn no_budget_slot_points_at_a_kind_that_does_not_exist() {
        let seeded: Vec<&str> = crate::helpers::db::VIPER_KINDS.iter().map(|(id, _, _)| *id).collect();
        let orphans: Vec<&&str> = BUDGETED_KINDS.iter().filter(|k| !seeded.contains(k)).collect();
        assert!(orphans.is_empty(), "budget slots for unseeded kinds: {orphans:?}");
    }
}

#[cfg(test)]
mod budget_application_tests {
    use super::apply_viper_budgets;
    use crate::helpers::dynamic_config::DynamicConfig;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    /// The operator's number must actually land in the config the squadron flies.
    ///
    /// This ran on Polymarket International only: `apply_viper_budgets` lived in
    /// `cag::adama`, so Kalshi and Polymarket US collected budgets in the deploy
    /// dialog, stored them on the queue row, and then flew the compile-time
    /// exposure while every surface reported the operator's figure.
    #[test]
    fn a_deploy_budget_reaches_the_config() {
        let mut cfg = DynamicConfig::default();
        let budgets = HashMap::from([("maker".to_string(), 42.0)]);

        assert!(apply_viper_budgets(&mut cfg, &budgets), "an applied budget must report a change");
        assert_eq!(cfg.maker_max_exposure_usdc, dec!(42));
    }

    /// A rotated market has no operator behind it, so nothing should change and
    /// the caller should not persist.
    #[test]
    fn no_budgets_means_no_change() {
        let mut cfg = DynamicConfig::default();
        let before = cfg.maker_max_exposure_usdc;

        assert!(!apply_viper_budgets(&mut cfg, &HashMap::new()));
        assert_eq!(cfg.maker_max_exposure_usdc, before);
    }

    /// A nonsense figure must leave the compile-time default standing rather
    /// than writing a negative or infinite exposure into the squadron's config.
    #[test]
    fn invalid_budgets_are_refused_without_touching_the_config() {
        let mut cfg = DynamicConfig::default();
        let before = cfg.maker_max_exposure_usdc;
        let budgets = HashMap::from([
            ("maker".to_string(), -5.0),
            ("basis".to_string(), f64::INFINITY),
            ("not_a_viper".to_string(), 10.0),
        ]);

        assert!(!apply_viper_budgets(&mut cfg, &budgets), "nothing valid was supplied");
        assert_eq!(cfg.maker_max_exposure_usdc, before);
    }
}

#[cfg(test)]
mod seeded_failure_tests {
    use super::{AUTO_DEPLOY_ID_PREFIX, ERR_MARKET_CLOSED};

    /// The processor's rule: retire only a SEEDED deployment that lost the race
    /// to a closing market. Everything else still fails loudly.
    fn retires(dep_id: &str, err: &str) -> bool {
        dep_id.starts_with(AUTO_DEPLOY_ID_PREFIX) && err.contains(ERR_MARKET_CLOSED)
    }

    /// A tennis match that ended between discovery and deployment. Nobody chose
    /// it, the next tick picks a live market, and a FAILED row would only
    /// accumulate — sports markets close constantly.
    #[test]
    fn a_seeded_deployment_onto_a_closed_market_is_retired() {
        assert!(retires(
            "autodeploy-sports-1787703837",
            &format!("{ERR_MARKET_CLOSED} — \"Winston-Salem Open: Cerundolo vs Dhakshineswar\""),
        ));
    }

    /// An operator picked their market deliberately and must be told loudly if
    /// it did not start — even for the same cause.
    #[test]
    fn an_operator_deployment_onto_a_closed_market_still_fails() {
        assert!(!retires("deploy-sports-1787597921", ERR_MARKET_CLOSED));
    }

    /// A seeded deployment failing for any OTHER reason is a real fault and must
    /// not be swept away by this path.
    #[test]
    fn a_seeded_deployment_failing_otherwise_still_fails() {
        assert!(!retires("autodeploy-sports-1787703837", "could not load market details for 0xe7c8"));
        assert!(!retires("autodeploy-politics-1787703837", "discovery failed: HTTP 503"));
    }
}
