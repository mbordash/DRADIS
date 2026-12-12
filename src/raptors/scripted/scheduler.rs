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

//! [E123] The loop that polls every scripted raptor on its own cadence.
//!
//! Once a second it asks each loaded raptor whether its poll is due and, if
//! so, runs one: the budget check, `request(ctx)` on a blocking thread, the
//! GET through `net`, `parse(ctx, body)` on a blocking thread, and the
//! publication of the fields. One poll per raptor at a time; a save applies
//! at the raptor's next poll, which `store::save` brings forward to now.
//! Fetch-once on the Build a Raptor page runs the same poll against a copy of
//! the raptor's state and publishes nothing.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use rhai::{Dynamic, Map};
use serde::Serialize;
use tracing::{debug, warn};

use super::budget;
use super::net::{self, FetchFail};
use super::runtime::{self, Request};
use super::signals;
use super::store::{self, Raptor};

/// What one poll did, for the log and for Fetch-once.
#[derive(Debug, Clone, Serialize, Default)]
pub struct Outcome {
    pub request: Option<RequestOut>,
    pub url: Option<String>,
    pub status: Option<u16>,
    pub bytes: Option<usize>,
    pub elapsed_ms: Option<u64>,
    /// The fields `parse` returned, by name, as JSON.
    pub fields: Option<serde_json::Map<String, serde_json::Value>>,
    pub stale: bool,
    pub error: Option<String>,
    /// A request left the box and counted against the budget.
    pub spent: bool,
    pub secret_set: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestOut {
    pub path: String,
    pub query: Vec<(String, String)>,
}

/// The value the manifest's secret names, from the process environment that
/// Setup keeps current; `None` when there is no secret or it is unset.
fn secret_value(r: &Raptor) -> Option<String> {
    let s = r.manifest.secret.as_ref()?;
    std::env::var(&s.name).ok().filter(|v| !v.trim().is_empty())
}

/// Whether `r` is still the saved version of its raptor. A poll started on
/// the old version must not publish over a save that landed while it waited
/// on the network, nor put its state back after a delete or an import that
/// cleared it; the fields and the memory would be the old script's. The save
/// time is unique per save, so it tells apart two saves of the same source.
fn still_current(r: &Raptor) -> bool {
    store::get(&r.manifest.name).is_some_and(|c| c.generation == r.generation)
}

/// The daily cap a poll of `r` runs under: a draft under Fetch-once may not
/// claim more than the saved raptor of the same name, and [E127] the
/// operator's lower cap, when set, binds both.
pub(crate) fn cap_in_force(r: &Raptor) -> u32 {
    let settings = store::settings(&r.manifest.name);
    match store::get(&r.manifest.name) {
        Some(saved) if saved.generation != r.generation => settings.cap_in_force(&saved.manifest).min(r.manifest.cap()),
        _ => settings.cap_in_force(&r.manifest),
    }
}

/// Every string field with the secret value replaced. A provider that echoes
/// the key in a 2xx body (some do) must not be able to hand it to a script
/// that returns it as a field, where it would reach every viper's context,
/// the health row and the page.
fn scrub_fields(mut p: runtime::Parsed, secret: Option<&str>) -> runtime::Parsed {
    if secret.is_some() {
        for v in p.fields.values_mut() {
            if let runtime::FieldValue::Str(s) = v { *s = net::scrub(s, secret); }
        }
    }
    p
}

/// Removes a raptor from the in-flight set when the poll ends, by any path:
/// a poll that panics must not pin its raptor until the next restart.
struct InFlight {
    set: Arc<Mutex<HashSet<String>>>,
    name: String,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.set.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.name);
    }
}

/// The script's context: [E127] the parameters and interval are what the
/// operator's settings put in force over the manifest, for a poll and for
/// Fetch-once alike, so a test run sees the values the scheduler will use.
fn base_ctx(r: &Raptor, settings: &store::RaptorSettings) -> Map {
    let mut c = Map::new();
    c.insert("name".into(), r.manifest.name.clone().into());
    c.insert("params".into(), runtime::params_value(&settings.resolve_params(&r.manifest).0));
    c.insert("now_secs".into(), Dynamic::from_int(Utc::now().timestamp()));
    c.insert("poll_secs".into(), Dynamic::from_int(settings.poll_secs_in_force(&r.manifest) as i64));
    c
}

/// One poll of `r` with `state` as its `this`. When `publish` is set the
/// result goes to the signal table (the scheduler); Fetch-once passes false
/// and a copy of the state. Either way a request that leaves the box counts.
pub async fn poll_with(r: &Raptor, state: &mut Dynamic, publish: bool) -> Outcome {
    let name = r.manifest.name.clone();
    let settings = store::settings(&name);
    let mut out = Outcome::default();
    let secret = secret_value(r);
    out.secret_set = secret.is_some();
    // Publication of every kind is gated on `publish` and on the poll's
    // version still being the saved one: a cheap check here, and the
    // authoritative one inside `signals`, which compares the stamp under its
    // own write lock.
    let ver = r.generation;
    let publish_now = |r: &Raptor| publish && still_current(r);
    if publish_now(r) { signals::note_secret(&name, ver, out.secret_set); }

    if let Err(why) = budget::allows(&name, &r.manifest.host, cap_in_force(r)) {
        out.error = Some(why.clone());
        if publish_now(r) { signals::over_budget(&name, ver, why); }
        return out;
    }

    // request(ctx) on a blocking thread: a script may spend up to the raptor
    // engine's operation cap, which is more than an async worker should hold.
    let ast = Arc::clone(&r.ast);
    let ctx = base_ctx(r, &settings);
    let mut st = std::mem::take(state);
    let (req, st) = match tokio::task::spawn_blocking(move || {
        let r = runtime::call_request(&ast, ctx, &mut st);
        (r, st)
    }).await {
        Ok((r, st)) => (r, st),
        Err(e) => (Err(format!("request(): the call did not finish: {e}")), Map::new().into()),
    };
    *state = st;
    let req: Request = match req {
        Ok(q) => q,
        Err(e) => {
            let e = net::scrub(&e, secret.as_deref());
            out.error = Some(e.clone());
            if publish_now(r) { signals::failed(&name, ver, e, None, false); }
            return out;
        }
    };
    out.request = Some(RequestOut { path: req.path.clone(), query: req.query.clone() });

    // Prepare (every rule, nothing sent), count the request, then send: the
    // provider counts a request the moment it leaves, and so does the budget.
    let fetched = match net::prepare(&r.manifest, &req, secret.as_deref()).await {
        Ok(prepared) => {
            out.spent = true;
            budget::record(&[budget::raptor_scope(&name), budget::host_scope(&r.manifest.host)]).await;
            net::send(&r.manifest, prepared, secret.as_deref()).await
        }
        Err(e) => Err(e),
    };
    let fetched = match fetched {
        Ok(f) => f,
        Err(e) => {
            let status = if let FetchFail::Status { code, .. } = &e { Some(*code) } else { None };
            let msg = net::scrub(&e.to_string(), secret.as_deref());
            out.status = status;
            out.error = Some(msg.clone());
            if publish_now(r) { signals::failed(&name, ver, msg, status, e.backs_off()); }
            return out;
        }
    };
    out.url = Some(fetched.url.clone());
    out.status = Some(fetched.status);
    out.bytes = Some(fetched.bytes);
    out.elapsed_ms = Some(fetched.elapsed_ms);

    let body = match runtime::json_to_dynamic(&fetched.body) {
        Ok(b) => b,
        Err(e) => {
            out.error = Some(e.clone());
            if publish_now(r) { signals::failed(&name, ver, e, Some(fetched.status), false); }
            return out;
        }
    };
    let ast = Arc::clone(&r.ast);
    let manifest = r.manifest.clone();
    let mut ctx = base_ctx(r, &settings);
    ctx.insert("status".into(), Dynamic::from_int(fetched.status as i64));
    ctx.insert("bytes".into(), Dynamic::from_int(fetched.bytes as i64));
    ctx.insert("elapsed_ms".into(), Dynamic::from_int(fetched.elapsed_ms as i64));
    let mut st = std::mem::take(state);
    let (parsed, st) = match tokio::task::spawn_blocking(move || {
        let p = runtime::call_parse(&ast, &manifest, ctx, body, &mut st);
        (p, st)
    }).await {
        Ok((p, st)) => (p, st),
        Err(e) => (Err(format!("parse(): the call did not finish: {e}")), Map::new().into()),
    };
    *state = st;
    match parsed {
        Ok(p) => {
            let p = scrub_fields(p, secret.as_deref());
            let mut fields = serde_json::Map::new();
            for (k, v) in &p.fields { fields.insert(k.clone(), v.to_json()); }
            out.fields = Some(fields);
            out.stale = p.stale;
            if publish_now(r) { signals::published(&name, ver, &p, fetched.status, fetched.elapsed_ms); }
            debug!("📡 Scripted raptor '{name}': {} field(s) in {} ms{}", p.fields.len(), fetched.elapsed_ms, if p.stale { ", stale" } else { "" });
        }
        Err(e) => {
            let e = net::scrub(&e, secret.as_deref());
            out.error = Some(e.clone());
            if publish_now(r) { signals::failed(&name, ver, e, Some(fetched.status), false); }
        }
    }
    out
}

/// The scheduler's own poll: real state, published. The state goes back only
/// while this is still the saved version: after a save it is kept (the
/// memory survives an edit) but an in-flight poll of the old version must not
/// resurrect what a delete or an import-replace cleared.
async fn poll(r: Arc<Raptor>) {
    let name = r.manifest.name.clone();
    let mut st = store::take_state(&name);
    let out = poll_with(&r, &mut st, true).await;
    if still_current(&r) { store::put_state(&name, st); }
    if let Some(e) = &out.error {
        warn!("📡 Scripted raptor '{name}': {e}");
    }
}

/// Fetch-once: the given raptor (saved or a draft), a copy of the saved
/// raptor's state, nothing published. Spends budget like a poll.
pub async fn fetch_once(r: &Raptor) -> Outcome {
    let mut st = store::take_state(&r.manifest.name);
    poll_with(r, &mut st, false).await
}

/// Run forever: once a second, start a poll for every raptor that is due and
/// not already polling.
pub async fn run() {
    budget::load_today().await;
    let inflight: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let now = Utc::now();
        for r in store::all() {
            let name = r.manifest.name.clone();
            if !signals::due(&name, now) { continue; }
            if !inflight.lock().unwrap_or_else(|p| p.into_inner()).insert(name.clone()) { continue; }
            let guard = InFlight { set: Arc::clone(&inflight), name };
            tokio::spawn(async move {
                let _guard = guard;
                poll(r).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use super::super::store::tests::OK;

    fn fresh() -> Dynamic { Dynamic::UNIT }

    /// A draft that is not in the store (Fetch-once of unsaved work).
    fn raptor(name: &str, source: &str) -> Raptor {
        let mut m = manifest();
        m.name = name.into();
        let ast = store::check(&m, source).unwrap();
        Raptor { hash: runtime::source_hash(source), manifest: m, source: source.into(), ast: Arc::new(ast), saved_at: Utc::now(), generation: 0 }
    }

    #[test]
    fn a_secret_echoed_by_the_provider_is_scrubbed_from_string_fields() {
        let mut p = runtime::Parsed::default();
        p.fields.insert("match_label".into(), runtime::FieldValue::Str("key sk-live-abcdef12 leaked".into()));
        p.fields.insert("num_live".into(), runtime::FieldValue::Int(1));
        let p = scrub_fields(p, Some("sk-live-abcdef12"));
        assert_eq!(p.fields["match_label"], runtime::FieldValue::Str("key [secret] leaked".into()));
        assert_eq!(p.fields["num_live"], runtime::FieldValue::Int(1));
    }

    /// A saved raptor in its own folder, so the poll's publication gate sees
    /// it as the current version.
    fn saved(name: &str, source: &str) -> (std::path::PathBuf, Arc<Raptor>) {
        let d = std::env::temp_dir().join(format!("dradis-raptors-sched-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let mut m = manifest();
        m.name = name.into();
        let r = store::save_in(&d, m, source.into()).unwrap();
        (d, r)
    }

    fn cleanup(d: &std::path::Path, name: &str) {
        let _ = store::delete_in(d, name);
        let _ = std::fs::remove_dir_all(d);
    }

    /// [E127] The operator's parameter override reaches `ctx.params`, for a
    /// poll and for Fetch-once alike. The override here sends the script down
    /// a path the manifest does not allow, so the poll stops at the network
    /// rules with the path in hand and nothing leaves the box.
    #[tokio::test]
    async fn the_settings_parameters_reach_the_script() {
        let (d, r) = saved("sched_params", "fn request(ctx) { #{ path: ctx.params.tour } } fn parse(ctx, body) { #{ num_live: 0 } }");
        budget::reset_for_test(&[&budget::raptor_scope("sched_params"), &budget::host_scope(&r.manifest.host)]);
        store::patch_settings_in(&d, "sched_params", &serde_json::json!({ "params": { "tour": "/blocked/by/the/manifest" } })).unwrap().unwrap();
        let mut st = Dynamic::UNIT;
        let out = poll_with(&r, &mut st, false).await;
        assert_eq!(out.request.as_ref().map(|q| q.path.as_str()), Some("/blocked/by/the/manifest"), "{out:?}");
        assert!(!out.spent && out.error.as_deref().is_some_and(|e| e.contains("path")), "{out:?}");
        assert_eq!(cap_in_force(&r), 96);
        store::patch_settings_in(&d, "sched_params", &serde_json::json!({ "daily_request_cap": 10 })).unwrap().unwrap();
        assert_eq!(cap_in_force(&r), 10, "the operator's lower cap binds");
        cleanup(&d, "sched_params");
    }

    #[tokio::test]
    async fn a_spent_budget_stops_the_poll_before_any_request() {
        let (d, r) = saved("sched_budget", OK);
        let scope = budget::raptor_scope("sched_budget");
        budget::reset_for_test(&[&scope, &budget::host_scope(&r.manifest.host)]);
        for _ in 0..r.manifest.cap() { budget::record(&[scope.clone()]).await; }
        let mut st = Dynamic::UNIT;
        let out = poll_with(&r, &mut st, true).await;
        assert!(out.error.as_deref().unwrap().contains("daily cap reached"), "{out:?}");
        assert!(out.request.is_none() && !out.spent);
        let s = signals::status("sched_budget").unwrap();
        assert!(s.over_budget && !s.healthy);
        budget::reset_for_test(&[&scope, &budget::host_scope(&r.manifest.host)]);
        cleanup(&d, "sched_budget");
    }

    #[tokio::test]
    async fn a_request_off_the_allowlist_is_refused_without_spending() {
        let (d, r) = saved("sched_refused", "fn request(ctx) { #{ path: \"/admin\" } } fn parse(ctx, body) { #{} }");
        budget::reset_for_test(&[&budget::raptor_scope("sched_refused")]);
        let mut st = Dynamic::UNIT;
        let out = poll_with(&r, &mut st, true).await;
        assert!(out.error.as_deref().unwrap().contains("allowlist"), "{out:?}");
        assert!(!out.spent, "nothing left the box");
        assert_eq!(budget::used(&budget::raptor_scope("sched_refused")), 0);
        let s = signals::status("sched_refused").unwrap();
        assert_eq!(s.consecutive_failures, 1);
        assert!(!s.healthy);
        cleanup(&d, "sched_refused");
    }

    #[tokio::test]
    async fn a_script_error_in_request_is_reported_and_keeps_the_state() {
        let r = raptor("sched_err", "fn request(ctx) { this.n = (this.n ?? 0) + 1; throw \"boom\"; } fn parse(ctx, body) { #{} }");
        signals::ensure(&r.manifest, 0);
        let mut st = Dynamic::UNIT;
        let out = poll_with(&r, &mut st, false).await;
        assert!(out.error.as_deref().unwrap().contains("boom"), "{out:?}");
        assert_eq!(st.read_lock::<Map>().unwrap()["n"].as_int().unwrap(), 1, "state written before the throw survives");
        assert!(signals::status("sched_err").unwrap().last_error.is_none(), "fetch-once publishes nothing");
        signals::remove("sched_err");
    }

    /// [review] A poll that started on the old version and finishes after a
    /// save must not publish the old script's result over the new version's
    /// blank row, nor count as that version's failure.
    #[tokio::test]
    async fn a_poll_of_a_superseded_version_publishes_nothing() {
        let d = std::env::temp_dir().join(format!("dradis-raptors-sched-super-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let first = store::save_in(&d, { let mut m = manifest(); m.name = "sched_super".into(); m }, "fn request(ctx) { #{ path: \"/admin\" } } fn parse(ctx, body) { #{} }".into()).unwrap();
        // The poll "in flight" holds `first`; the operator saves again.
        std::thread::sleep(std::time::Duration::from_millis(5));
        store::save_in(&d, { let mut m = manifest(); m.name = "sched_super".into(); m }, OK.into()).unwrap();
        assert!(!still_current(&first));
        let out = poll_with(&first, &mut fresh(), true).await;
        assert!(out.error.is_some(), "the old version's poll still fails on its own terms: {out:?}");
        let s = signals::status("sched_super").unwrap();
        assert_eq!(s.consecutive_failures, 0, "but the new version's row is untouched");
        assert!(s.last_error.is_none());
        assert!(signals::due("sched_super", Utc::now()), "and the new version is still due now");
        let _ = store::delete_in(&d, "sched_super");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn a_fetch_once_draft_runs_under_the_saved_raptors_cap() {
        let d = std::env::temp_dir().join(format!("dradis-raptors-sched-cap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let saved = store::save_in(&d, { let mut m = manifest(); m.name = "sched_cap".into(); m.daily_request_cap = 5; m }, OK.into()).unwrap();
        assert_eq!(cap_in_force(&saved), 5);
        let mut draft = raptor("sched_cap", OK);
        draft.manifest.daily_request_cap = 2880;
        assert_eq!(cap_in_force(&draft), 5, "a draft cannot raise the saved raptor's cap");
        let _ = store::delete_in(&d, "sched_cap");
        let _ = std::fs::remove_dir_all(&d);
    }
}
