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

//! [E112] The Trade Log's read: a time window, paged on the server.
//!
//! Until 1.9.4 the Trade Log loaded the 200 newest real trades per database
//! and the 50 newest paper trades per script per coin, so the same page held
//! a month of real trades beside half a day of paper, and its footer had to
//! say "the 200 most recent per coin only". This route serves one page of a
//! window instead: completed real trades and the scripts' paper rows (closed
//! and open) between a left edge (`hours` ago, or everything) and now, newest
//! first, `limit` rows at a time with a cursor into the older rows, plus the
//! window's totals computed in SQL so the footer describes the window and not
//! the page on screen. Open positions are not here: they are the live book,
//! read whole from `/api/positions` as before.
//!
//! Rows from several databases (Polymarket International keeps one per coin)
//! are merged by instant: each database answers `limit + 1` rows of each kind
//! past the cursor, the answers are merged newest first and cut at `limit`,
//! and the cursor is the last row's instant as its database spells it. The
//! instant of a real trade is its `ts`; of a paper row, when it closed, or
//! when it opened while it is still open, the same instant the Trade Log files
//! each under. The next page is the rows strictly older than the cursor, so a
//! row sharing the cut row's instant to the nanosecond is left out, never
//! shown twice; trades and paper rows are stamped one at a time, so that is
//! a deleted script's rows, which are closed together, and nothing else.
//!
//! The strategy facets are computed without the strategy filter (the other
//! filters apply), so the pills keep offering every strategy in the window
//! while one is chosen, and the Trade Log can turn a pill's short name back
//! into the ledger's exact names from them.

use axum::extract::Query;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::api::scripts::PaperTradeOut;
use crate::api::server::ApiState;
use crate::helpers::db::{self, TradeWindowFilter, TradeWindowTotals};
use crate::vipers::scripted::{paper, store};

pub fn routes() -> Router<ApiState> {
    Router::new().route("/api/tradelog", get(page))
}

/// Default and ceiling for `limit`, the page size.
pub const PAGE_DEFAULT: i64 = 100;
pub const PAGE_MAX: i64 = 500;

#[derive(Deserialize)]
pub struct TradelogQuery {
    /// Window in hours back from now; absent means everything recorded.
    /// Clamped to `db::PNL_HISTORY_MAX_HOURS`, as the chart's history is.
    pub hours: Option<i64>,
    /// Database (or alias into one) to read, as `/api/trades` takes it.
    pub asset: Option<String>,
    /// Exact ledger strategy names, comma separated (`Script:x` for a script).
    pub strategy: Option<String>,
    /// `yes` or `no`.
    pub side: Option<String>,
    /// Whether paper rows are in the page and the totals; default yes.
    pub paper: Option<bool>,
    pub limit: Option<i64>,
    /// The previous page's `next_before`: only rows strictly older come back.
    pub before: Option<String>,
}

/// One row of the page: a real trade or a paper row, as the list routes
/// serialize them, plus `kind`, the database it came from, and the instant
/// that ordered it.
#[derive(Debug, Clone, Serialize)]
pub struct LogRow {
    pub kind: &'static str,
    pub asset: String,
    pub sort_ts: String,
    #[serde(flatten)]
    pub row: serde_json::Value,
}

#[derive(Debug, Default, Clone, Serialize)]
pub struct WindowTotals {
    pub hours: Option<i64>,
    pub since: Option<String>,
    /// Real trades (the money).
    pub real: TradeWindowTotals,
    /// Ghost-mode and shadow-lane trades: simulated, not money.
    pub ghost: TradeWindowTotals,
    pub paper: paper::PaperWindowTotals,
}

#[derive(Debug, Serialize)]
pub struct TradelogPage {
    pub rows: Vec<LogRow>,
    /// Cursor for the next page, `None` when this page reached the window's left edge.
    pub next_before: Option<String>,
    pub limit: i64,
    pub window: WindowTotals,
    /// Every strategy with a row in the window under the other filters
    /// (scripts as `Script:name`), sorted; not narrowed by `strategy`.
    pub strategies: Vec<String>,
}

/// Merge per-database, per-kind answers (each newest first, each at most
/// `limit + 1` long) into one page: newest first, cut at `limit`, with the
/// cursor set when anything older was left out. Pure.
pub fn merge_page(mut rows: Vec<LogRow>, limit: usize) -> (Vec<LogRow>, Option<String>) {
    rows.sort_by(|a, b| b.sort_ts.cmp(&a.sort_ts).then_with(|| a.kind.cmp(b.kind)));
    let more = rows.len() > limit;
    // [E130] A paper basket's legs share one instant and the next page starts
    // strictly before it, so legs past the cut would be on no page: the page
    // keeps the whole basket its last row belongs to.
    let basket = |r: &LogRow| r.row.get("basket_id").and_then(|b| b.as_str()).map(str::to_string);
    let mut tail: Vec<LogRow> = if more { rows.split_off(limit) } else { Vec::new() };
    if let Some(b) = rows.last().and_then(basket) {
        let (legs, rest): (Vec<LogRow>, Vec<LogRow>) = tail.into_iter().partition(|r| basket(r).as_deref() == Some(b.as_str()));
        rows.extend(legs);
        tail = rest;
    }
    let next = if !tail.is_empty() { rows.last().map(|r| r.sort_ts.clone()) } else { None };
    (rows, next)
}

/// Split the `strategy` parameter into exact ledger names, and the scripts
/// among them without their prefix. `None` when the parameter is absent.
fn split_strategies(param: Option<&str>) -> Option<(Vec<String>, Vec<String>)> {
    let names: Vec<String> = param?.split(',').map(str::trim).filter(|s| !s.is_empty()).map(String::from).collect();
    let scripts = names.iter().filter_map(|n| n.strip_prefix("Script:")).map(String::from).collect();
    Some((names, scripts))
}

async fn page(Query(q): Query<TradelogQuery>) -> Response {
    let limit = q.limit.unwrap_or(PAGE_DEFAULT).clamp(1, PAGE_MAX);
    let hours = q.hours.map(|h| h.clamp(1, db::PNL_HISTORY_MAX_HOURS));
    let since = hours.map(|h| (chrono::Utc::now() - chrono::Duration::hours(h)).to_rfc3339());
    let asset = q.asset.as_deref().map(|a| a.trim().to_ascii_lowercase()).filter(|a| !a.is_empty());
    let side = q.side.as_deref().map(str::trim).filter(|s| !s.is_empty());
    let with_paper = q.paper.unwrap_or(true);
    let before = q.before.as_deref().filter(|b| !b.is_empty());
    let strategies = split_strategies(q.strategy.as_deref());

    // Which databases, under which name the Trade Log files their rows; and
    // whether the name is an alias that narrows the rows inside a shared one.
    let books: Vec<(String, sqlx::SqlitePool)> = match asset.as_deref() {
        Some(a) => db::pool_for_opt_retry(Some(a)).await.map(|p| vec![(a.to_string(), p)]).unwrap_or_default(),
        None => db::available_assets().into_iter()
            .filter_map(|a| db::pools_for_opt(Some(&a)).into_iter().next().map(|p| (a, p))).collect(),
    };
    let scope = asset.as_deref().filter(|a| db::is_pool_alias(a));

    let tf = TradeWindowFilter {
        since: since.as_deref(),
        underlying: scope,
        strategies: strategies.as_ref().map(|(names, _)| names.as_slice()),
        side,
    };
    let pf = paper::PaperWindowFilter {
        since: since.as_deref(),
        asset: scope,
        scripts: strategies.as_ref().map(|(_, scripts)| scripts.as_slice()),
        side,
    };
    // A strategy filter naming no script leaves paper out entirely.
    let paper_wanted = with_paper && strategies.as_ref().map_or(true, |(_, scripts)| !scripts.is_empty());
    let tf_facets = TradeWindowFilter { strategies: None, ..tf.clone() };
    let pf_facets = paper::PaperWindowFilter { scripts: None, ..pf.clone() };

    let loops = store::running_loops();
    let mut rows: Vec<LogRow> = Vec::new();
    let mut window = WindowTotals { hours, since: since.clone(), ..Default::default() };
    let mut names: std::collections::BTreeSet<String> = Default::default();
    for (book, pool) in &books {
        for t in db::trades_window_page(pool, &tf, before, limit + 1).await {
            let sort_ts = t.ts.clone();
            if let Ok(row) = serde_json::to_value(&t) {
                rows.push(LogRow { kind: "trade", asset: book.clone(), sort_ts, row });
            }
        }
        window.real.add(&db::trades_window_totals(pool, &tf, false).await);
        window.ghost.add(&db::trades_window_totals(pool, &tf, true).await);
        // Hidden, simulated rows offer no pill: ghost rows are left out here
        // as paper scripts are below.
        names.extend(db::trades_window_strategies(pool, &tf_facets, !with_paper).await);
        if with_paper {
            names.extend(paper::window_scripts(pool, &pf_facets).await.into_iter().map(|s| format!("Script:{s}")));
        }
        if paper_wanted {
            for (sort_ts, r) in paper::window_page(pool, &pf, before, limit + 1).await {
                if let Ok(row) = serde_json::to_value(PaperTradeOut::from_row(r, &loops)) {
                    rows.push(LogRow { kind: "paper", asset: book.clone(), sort_ts, row });
                }
            }
            window.paper.add(&paper::window_totals(pool, &pf).await);
        }
    }
    let (rows, next_before) = merge_page(rows, limit as usize);
    Json(TradelogPage { rows, next_before, limit, window, strategies: names.into_iter().collect() }).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(kind: &'static str, ts: &str) -> LogRow {
        LogRow { kind, asset: "kalshi".into(), sort_ts: ts.into(), row: serde_json::json!({}) }
    }

    /// [E130] A basket's legs share one instant; a page cut between them
    /// keeps the basket whole instead of losing the legs past the cut.
    #[test]
    fn a_page_never_cuts_a_basket() {
        let leg = |i: i64| LogRow { kind: "paper", asset: "kalshi".into(), sort_ts: "2026-12-18T10:00:00+00:00".into(),
                                    row: serde_json::json!({ "basket_id": "b-x", "leg_index": i }) };
        let rows = vec![row("trade", "2026-12-18T11:00:00+00:00"), leg(0), leg(1), leg(2), row("trade", "2026-12-18T09:00:00+00:00")];
        let (page, next) = merge_page(rows, 2);
        assert_eq!(page.len(), 4, "the trade and all three legs");
        assert_eq!(next.as_deref(), Some("2026-12-18T10:00:00+00:00"), "the older trade is on the next page");
        let (page, next) = merge_page(vec![leg(0), leg(1)], 1);
        assert_eq!((page.len(), next), (2, None), "nothing older: no cursor");
    }

    #[test]
    fn a_page_is_newest_first_across_kinds_and_books_and_the_cursor_is_its_last_instant() {
        let rows = vec![
            row("trade", "2026-11-28T10:00:00+00:00"),
            row("paper", "2026-11-28T12:00:00+00:00"),
            row("trade", "2026-11-28T11:00:00+00:00"),
            row("paper", "2026-11-28T09:00:00+00:00"),
        ];
        let (page, next) = merge_page(rows, 3);
        assert_eq!(page.iter().map(|r| r.sort_ts.as_str()).collect::<Vec<_>>(),
                   ["2026-11-28T12:00:00+00:00", "2026-11-28T11:00:00+00:00", "2026-11-28T10:00:00+00:00"]);
        assert_eq!(next.as_deref(), Some("2026-11-28T10:00:00+00:00"), "one row was left out, so there is a next page");
    }

    #[test]
    fn a_page_that_holds_everything_has_no_cursor() {
        let (page, next) = merge_page(vec![row("trade", "2026-11-28T10:00:00+00:00")], 100);
        assert_eq!(page.len(), 1);
        assert!(next.is_none());
        // Exactly `limit` rows: the sources were asked for limit + 1, so a
        // full page with nothing beyond it is the last page.
        let (_, next) = merge_page(vec![row("trade", "a"), row("trade", "b")], 2);
        assert!(next.is_none());
    }

    /// Rows sharing the cut row's instant are left for no page: the next page
    /// is strictly older, so a tie is dropped, never shown twice.
    #[test]
    fn a_tie_at_the_cut_is_dropped_not_duplicated() {
        let rows = vec![row("trade", "t2"), row("paper", "t1"), row("trade", "t1"), row("trade", "t0")];
        let (page, next) = merge_page(rows, 2);
        assert_eq!(page.iter().map(|r| r.sort_ts.as_str()).collect::<Vec<_>>(), ["t2", "t1"]);
        assert_eq!(next.as_deref(), Some("t1"));
        // The next page asks for rows < "t1": the second "t1" row is gone, "t0" comes.
    }

    #[test]
    fn strategies_split_into_ledger_names_and_scripts() {
        assert!(split_strategies(None).is_none());
        let (names, scripts) = split_strategies(Some("Script:my_closing_sniper, AnchorStrategy,,")).unwrap();
        assert_eq!(names, vec!["Script:my_closing_sniper".to_string(), "AnchorStrategy".to_string()]);
        assert_eq!(scripts, vec!["my_closing_sniper".to_string()]);
        let (names, scripts) = split_strategies(Some("AnchorStrategy")).unwrap();
        assert_eq!(names.len(), 1);
        assert!(scripts.is_empty(), "no script named: paper rows are left out of the page");
    }

    /// Through SQLite: the window's left edge, the cursor, and the totals.
    #[tokio::test]
    async fn the_window_pages_and_totals_agree_with_the_ledger() {
        let pool = db::memory_pool_for_tests().await;
        // `fees`, `ghost` and `underlying` are migration-added columns.
        db::run_migrations(&pool).await;
        for (ts, strat, pnl, ghost) in [
            ("2026-11-28T08:00:00+00:00", "AnchorStrategy", "-1.50", 0),
            ("2026-11-28T09:00:00+00:00", "Script:my_closing_sniper", "0.30", 0),
            ("2026-11-28T10:00:00+00:00", "AnchorStrategy", "3.30", 0),
            ("2026-11-28T10:30:00+00:00", "GBoostStrategy", "0.70", 1),
            ("2026-11-20T10:00:00+00:00", "AnchorStrategy", "2.00", 0),
        ] {
            sqlx::query("INSERT INTO trades (ts, strategy, market, side, entry_price, exit_price, shares, pnl, reason, fees, ghost, underlying)
                         VALUES (?, ?, 'm', 'YES', '0.30', '1.00', '5', ?, 'settlement', '0.10', ?, 'btc')")
                .bind(ts).bind(strat).bind(pnl).bind(ghost).execute(&pool).await.unwrap();
        }
        for (opened, closed, pnl) in [
            ("2026-11-28T09:40:00+00:00", Some("2026-11-28T09:45:00+00:00"), Some(0.28)),
            ("2026-11-28T10:40:00+00:00", None, None),
            ("2026-11-19T09:40:00+00:00", Some("2026-11-19T09:45:00+00:00"), Some(-19.0)),
        ] {
            sqlx::query("INSERT INTO script_paper (script, asset, squadron_id, condition_id, token_id, market, side, opened_at, close_time,
                           entry_price, shares, entry_fee, entry_reason, script_hash, closed_at, exit_price, pnl)
                         VALUES ('late_favorite', 'btc', 'btc-open', 'c', 't', 'm', 'YES', ?, NULL, 0.98, 20, 0.02, 'r', 'h', ?, 1.0, ?)")
                .bind(opened).bind(closed).bind(pnl).execute(&pool).await.unwrap();
        }
        let since = "2026-11-28T00:00:00+00:00";
        let tf = TradeWindowFilter { since: Some(since), ..Default::default() };
        let pf = paper::PaperWindowFilter { since: Some(since), ..Default::default() };

        // Page 1 of 3: the three newest instants across both kinds.
        let mut rows: Vec<LogRow> = db::trades_window_page(&pool, &tf, None, 4).await.into_iter()
            .map(|t| LogRow { kind: "trade", asset: "b".into(), sort_ts: t.ts.clone(), row: serde_json::to_value(&t).unwrap() }).collect();
        rows.extend(paper::window_page(&pool, &pf, None, 4).await.into_iter()
            .map(|(ts, r)| LogRow { kind: "paper", asset: "b".into(), sort_ts: ts, row: serde_json::to_value(&r).unwrap() }));
        let (page, next) = merge_page(rows, 3);
        assert_eq!(page.iter().map(|r| (r.kind, r.sort_ts.as_str())).collect::<Vec<_>>(), [
            ("paper", "2026-11-28T10:40:00+00:00"),   // open paper row, by its opened_at
            ("trade", "2026-11-28T10:30:00+00:00"),
            ("trade", "2026-11-28T10:00:00+00:00"),
        ]);
        let cursor = next.expect("older rows remain");

        // Page 2: strictly older than the cursor, and the window keeps out the 11-20 and 11-19 rows.
        let mut rows: Vec<LogRow> = db::trades_window_page(&pool, &tf, Some(&cursor), 4).await.into_iter()
            .map(|t| LogRow { kind: "trade", asset: "b".into(), sort_ts: t.ts.clone(), row: serde_json::json!({}) }).collect();
        rows.extend(paper::window_page(&pool, &pf, Some(&cursor), 4).await.into_iter()
            .map(|(ts, _)| LogRow { kind: "paper", asset: "b".into(), sort_ts: ts, row: serde_json::json!({}) }));
        let (page, next) = merge_page(rows, 3);
        assert_eq!(page.iter().map(|r| (r.kind, r.sort_ts.as_str())).collect::<Vec<_>>(), [
            ("paper", "2026-11-28T09:45:00+00:00"),   // closed paper row, by its closed_at
            ("trade", "2026-11-28T09:00:00+00:00"),
            ("trade", "2026-11-28T08:00:00+00:00"),
        ]);
        assert!(next.is_none(), "the window's left edge was reached");

        // Totals describe the whole window, split by posture.
        let real = db::trades_window_totals(&pool, &tf, false).await;
        assert_eq!((real.count, real.wins, real.losses), (3, 2, 1));
        assert!((real.realized - 2.10).abs() < 1e-9 && (real.fees - 0.30).abs() < 1e-9);
        let ghost = db::trades_window_totals(&pool, &tf, true).await;
        assert_eq!((ghost.count, ghost.realized), (1, 0.70));
        let p = paper::window_totals(&pool, &pf).await;
        assert_eq!((p.closed, p.wins, p.losses, p.open), (1, 1, 0, 1));
        assert!((p.realized - 0.28).abs() < 1e-9);

        // Facets name every strategy in the window and nothing outside it.
        let mut names = db::trades_window_strategies(&pool, &tf, false).await;
        names.sort();
        assert_eq!(names, ["AnchorStrategy", "GBoostStrategy", "Script:my_closing_sniper"]);
        // Simulated hidden: a strategy with only ghost rows offers no pill.
        let mut names = db::trades_window_strategies(&pool, &tf, true).await;
        names.sort();
        assert_eq!(names, ["AnchorStrategy", "Script:my_closing_sniper"]);
        assert_eq!(paper::window_scripts(&pool, &pf).await, ["late_favorite"]);

        // A strategy filter on a built-in: the paper side matches nothing.
        let only = vec!["AnchorStrategy".to_string()];
        let tf2 = TradeWindowFilter { since: Some(since), strategies: Some(&only), ..Default::default() };
        assert_eq!(db::trades_window_totals(&pool, &tf2, false).await.count, 2);
        let none: Vec<String> = vec![];
        let pf2 = paper::PaperWindowFilter { since: Some(since), scripts: Some(&none), ..Default::default() };
        assert_eq!(paper::window_totals(&pool, &pf2).await, paper::PaperWindowTotals::default());
        // And a side filter, any case.
        let tf3 = TradeWindowFilter { since: Some(since), side: Some("no"), ..Default::default() };
        assert_eq!(db::trades_window_totals(&pool, &tf3, false).await.count, 0);
        // A coin aliased into a shared database narrows to its own rows.
        let tf4 = TradeWindowFilter { since: Some(since), underlying: Some("eth"), ..Default::default() };
        assert_eq!(db::trades_window_totals(&pool, &tf4, false).await.count, 0);
        assert!(db::trades_window_page(&pool, &tf4, None, 10).await.is_empty());
        let pf4 = paper::PaperWindowFilter { since: Some(since), asset: Some("eth"), ..Default::default() };
        assert_eq!(paper::window_totals(&pool, &pf4).await, paper::PaperWindowTotals::default());
        let tf5 = TradeWindowFilter { since: Some(since), underlying: Some("btc"), ..Default::default() };
        assert_eq!(db::trades_window_totals(&pool, &tf5, false).await.count, 3);
    }
}
