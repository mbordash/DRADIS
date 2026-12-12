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

//! [E123] The request budget: how many requests each raptor, and each host,
//! has spent today (UTC).
//!
//! Counted in memory, written through to the primary database as one row per
//! scope per day (`raptor_budget`) and read back at startup, so a restart does
//! not hand a raptor a fresh day. Two scopes per request: the raptor's own,
//! against its manifest cap, and its host's, against the largest cap any
//! loaded manifest declares for that host, so two copies of a manifest under
//! different names cannot double what one provider is asked for. Fetch-once
//! counts like any poll: the provider counts it.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use chrono::Utc;

fn counts() -> &'static Mutex<HashMap<(String, String), i64>> {
    static C: OnceLock<Mutex<HashMap<(String, String), i64>>> = OnceLock::new();
    C.get_or_init(Default::default)
}

/// Today's UTC day, `YYYY-MM-DD`.
pub fn today() -> String { Utc::now().format("%Y-%m-%d").to_string() }

pub fn raptor_scope(name: &str) -> String { format!("raptor:{name}") }
pub fn host_scope(host: &str) -> String { format!("host:{host}") }

/// Requests spent under `scope` today.
pub fn used(scope: &str) -> i64 {
    counts().lock().unwrap_or_else(|p| p.into_inner()).get(&(scope.to_string(), today())).copied().unwrap_or(0)
}

/// Note one request under each scope, in memory now and in the database when
/// there is one. The in-memory count is the one the scheduler checks, so a
/// slow write cannot let a second request through.
pub async fn record(scopes: &[String]) {
    let day = today();
    {
        let mut c = counts().lock().unwrap_or_else(|p| p.into_inner());
        c.retain(|(_, d), _| *d == day);
        for s in scopes { *c.entry((s.clone(), day.clone())).or_insert(0) += 1; }
    }
    if let Some(pool) = crate::helpers::db::pool() {
        for s in scopes {
            let _ = sqlx::query(
                "INSERT INTO raptor_budget (scope, utc_day, used) VALUES (?, ?, 1)
                 ON CONFLICT(scope, utc_day) DO UPDATE SET used = used + 1",
            ).bind(s).bind(&day).execute(pool).await;
        }
    }
}

/// Read today's rows back after a restart, and drop rows older than a week.
pub async fn load_today() {
    let Some(pool) = crate::helpers::db::pool() else { return };
    let day = today();
    let rows: Vec<(String, i64)> = sqlx::query_as("SELECT scope, used FROM raptor_budget WHERE utc_day = ?")
        .bind(&day).fetch_all(pool).await.unwrap_or_default();
    {
        // In a block of its own: a guard whose scope spans the await below
        // would make the scheduler's future non-Send.
        let mut c = counts().lock().unwrap_or_else(|p| p.into_inner());
        for (scope, used) in rows {
            let e = c.entry((scope, day.clone())).or_insert(0);
            *e = (*e).max(used);
        }
    }
    let week_ago = (Utc::now() - chrono::Duration::days(7)).format("%Y-%m-%d").to_string();
    let _ = sqlx::query("DELETE FROM raptor_budget WHERE utc_day < ?").bind(week_ago).execute(pool).await;
}

/// The host's daily allowance: the largest cap any loaded manifest declares
/// for it, so a provider is never asked for more than one manifest's worth.
pub fn host_cap(host: &str) -> u32 {
    super::store::all().iter()
        .filter(|r| r.manifest.host == host)
        .map(|r| r.manifest.cap())
        .max()
        .unwrap_or(0)
}

/// Whether a raptor may spend one more request now, or why not.
pub fn allows(name: &str, host: &str, cap: u32) -> Result<(), String> {
    let mine = used(&raptor_scope(name));
    if mine >= cap as i64 {
        return Err(format!("daily cap reached ({mine} of {cap} requests today, UTC)"));
    }
    let hcap = host_cap(host).max(cap);
    let theirs = used(&host_scope(host));
    if theirs >= hcap as i64 {
        return Err(format!("the host's daily allowance is spent ({theirs} of {hcap} requests to {host} today, UTC)"));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn reset_for_test(scopes: &[&str]) {
    let mut c = counts().lock().unwrap_or_else(|p| p.into_inner());
    c.retain(|(s, _), _| !scopes.contains(&s.as_str()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn requests_are_counted_per_scope_per_day_and_the_caps_apply() {
        let r = raptor_scope("budget_test_r");
        let h = host_scope("budget.test.example");
        reset_for_test(&[&r, &h]);
        assert_eq!(used(&r), 0);
        for _ in 0..3 { record(&[r.clone(), h.clone()]).await; }
        assert_eq!(used(&r), 3);
        assert_eq!(used(&h), 3);
        assert!(allows("budget_test_r", "budget.test.example", 4).is_ok());
        let e = allows("budget_test_r", "budget.test.example", 3).unwrap_err();
        assert!(e.contains("daily cap reached (3 of 3"), "{e}");
        // Another raptor on the same host shares the host's allowance.
        reset_for_test(&[&raptor_scope("budget_test_other")]);
        let e = allows("budget_test_other", "budget.test.example", 2).unwrap_err();
        assert!(e.contains("host's daily allowance"), "{e}");
        reset_for_test(&[&r, &h]);
    }
}
