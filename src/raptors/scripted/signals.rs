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

//! [E123] What every scripted raptor last published, and its health: the one
//! process-wide table the scheduler writes and script vipers read as
//! `ctx.signals.<name>`.
//!
//! The reading rule is the price feed's: a viper sees the raptor's fields, or
//! `()`. Never a default. A raptor reads `()` while it has not fetched yet,
//! after a failed poll, when its own `parse` said `stale: true`, when its last
//! good sample is older than three polls, or when its budget is spent.

use std::collections::{BTreeMap, HashMap};
use std::sync::{OnceLock, RwLock};

use chrono::{DateTime, Duration, Utc};
use rhai::{Dynamic, Map};
use serde::Serialize;

use super::manifest::RaptorManifest;
use super::runtime::Parsed;

/// The longest the scheduler waits after repeated transient failures.
pub const MAX_BACKOFF_SECS: u64 = 3_600;

/// One raptor's health row, as the API and the Raptors panel show it.
#[derive(Debug, Clone, Serialize)]
pub struct Status {
    pub name: String,
    pub display_name: String,
    pub host: String,
    /// The last poll fetched and parsed; `fields` is current as of `fetched_at`.
    pub healthy: bool,
    /// `parse` said its sample is old.
    pub stale: bool,
    /// [E127] Paused by the operator: no polls, vipers read `()`.
    pub paused: bool,
    pub over_budget: bool,
    pub secret_name: Option<String>,
    /// The named secret is set in Setup. False means the requests go without it.
    pub secret_set: bool,
    pub fetched_at: Option<DateTime<Utc>>,
    pub feed_age_secs: Option<i64>,
    pub last_status: Option<u16>,
    pub last_error: Option<String>,
    pub last_error_at: Option<DateTime<Utc>>,
    pub consecutive_failures: u32,
    pub next_poll_at: DateTime<Utc>,
    pub poll_secs: u64,
    pub used_today: i64,
    pub cap: u32,
    pub polls: u64,
    pub elapsed_ms: Option<u64>,
    /// The published fields, for the page.
    pub fields: BTreeMap<String, serde_json::Value>,
}

struct Entry {
    status: Status,
    /// The store generation of the version this row belongs to. A poll hands
    /// its own stamp back with its result; a result from another version is
    /// dropped under this table's write lock, so a save that lands while a
    /// poll waits on the network can never be overwritten by that poll.
    version: u64,
    /// The published fields as the script sees them.
    map: Option<Map>,
    /// Transient failures in a row (429, 5xx, transport): the backoff
    /// exponent. A script error or a 401 is counted on the row but not here,
    /// so one 503 after ten bad-key answers waits one poll, not an hour.
    backoff_n: u32,
}

fn reg() -> &'static RwLock<HashMap<String, Entry>> {
    static R: OnceLock<RwLock<HashMap<String, Entry>>> = OnceLock::new();
    R.get_or_init(Default::default)
}

fn read() -> std::sync::RwLockReadGuard<'static, HashMap<String, Entry>> {
    reg().read().unwrap_or_else(|p| p.into_inner())
}

fn write() -> std::sync::RwLockWriteGuard<'static, HashMap<String, Entry>> {
    reg().write().unwrap_or_else(|p| p.into_inner())
}

fn fresh(m: &RaptorManifest, now: DateTime<Utc>) -> Status {
    Status {
        name: m.name.clone(),
        display_name: m.display_name.clone(),
        host: m.host.clone(),
        healthy: false,
        stale: false,
        paused: false,
        over_budget: false,
        secret_name: m.secret.as_ref().map(|s| s.name.clone()),
        secret_set: false,
        fetched_at: None,
        feed_age_secs: None,
        last_status: None,
        last_error: None,
        last_error_at: None,
        consecutive_failures: 0,
        next_poll_at: now,
        poll_secs: m.poll_interval_secs(),
        used_today: 0,
        cap: m.cap(),
        polls: 0,
        elapsed_ms: None,
        fields: BTreeMap::new(),
    }
}

/// Make sure a raptor has a row, and bring the row's manifest-derived columns
/// up to date after a save. A new row is due at once.
pub fn ensure(m: &RaptorManifest, version: u64) {
    let now = Utc::now();
    let mut r = write();
    match r.get_mut(&m.name) {
        Some(e) => {
            e.version = version;
            e.status.display_name = m.display_name.clone();
            e.status.host = m.host.clone();
            e.status.secret_name = m.secret.as_ref().map(|s| s.name.clone());
            e.status.poll_secs = m.poll_interval_secs();
            e.status.cap = m.cap();
            // A changed host or script means the published fields are the old
            // version's; the next poll (due now) replaces them, and until then
            // vipers read nothing rather than something stale.
            e.status.healthy = false;
            e.status.stale = false;
            e.status.fields.clear();
            e.status.fetched_at = None;
            e.status.last_status = None;
            e.map = None;
            e.backoff_n = 0;
            e.status.next_poll_at = now;
        }
        None => { r.insert(m.name.clone(), Entry { status: fresh(m, now), version, map: None, backoff_n: 0 }); }
    }
}

/// The row for `name` when it still belongs to `version`.
fn current<'a>(r: &'a mut HashMap<String, Entry>, name: &str, version: u64) -> Option<&'a mut Entry> {
    r.get_mut(name).filter(|e| e.version == version)
}

pub fn remove(name: &str) { write().remove(name); }

/// Whether a raptor's poll is due. Never while paused.
pub fn due(name: &str, now: DateTime<Utc>) -> bool {
    read().get(name).is_some_and(|e| !e.status.paused && e.status.next_poll_at <= now)
}

/// [E127] The operator's settings, laid over the manifest, reached the row:
/// the interval and cap in force (the columns the page shows, and what the
/// budget check and the stale rule read), and whether the raptor is paused.
/// A shorter interval pulls the next poll in; resuming polls at once; pausing
/// leaves the last fields on the row for the page but `value_of` hides them.
/// Any patch, a parameter change included, pulls the next poll in to one
/// interval, so a raptor sitting out a long 429 backoff tries again with the
/// operator's new values at once: the operator just changed something.
pub fn apply_settings(name: &str, poll_secs: u64, cap: u32, paused: bool) {
    let now = Utc::now();
    let mut r = write();
    let Some(e) = r.get_mut(name) else { return };
    let was_paused = e.status.paused;
    e.status.poll_secs = poll_secs;
    e.status.cap = cap;
    e.status.paused = paused;
    if was_paused && !paused {
        e.status.next_poll_at = now;
    } else if !paused {
        e.status.next_poll_at = e.status.next_poll_at.min(now + Duration::seconds(poll_secs as i64));
    }
}

/// Note what Setup holds for the secret, before a poll.
pub fn note_secret(name: &str, version: u64, set: bool) {
    if let Some(e) = current(&mut write(), name, version) { e.status.secret_set = set; }
}

/// A poll fetched and parsed.
pub fn published(name: &str, version: u64, parsed: &Parsed, status: u16, elapsed_ms: u64) {
    let now = Utc::now();
    let mut r = write();
    let Some(e) = current(&mut r, name, version) else { return };
    // The row's interval, not the one the poll started under: `ensure` and
    // [E127] `apply_settings` keep it current, so a settings change that
    // lands during a poll is not undone by that poll's result.
    let poll_secs = e.status.poll_secs;
    let mut map = Map::new();
    let mut json = BTreeMap::new();
    for (k, v) in &parsed.fields {
        map.insert(k.as_str().into(), v.to_dynamic());
        json.insert(k.clone(), v.to_json());
    }
    e.map = Some(map);
    e.status.fields = json;
    e.status.healthy = true;
    e.status.stale = parsed.stale;
    e.status.over_budget = false;
    e.status.fetched_at = Some(now);
    e.status.last_status = Some(status);
    e.status.last_error = None;
    e.status.consecutive_failures = 0;
    e.backoff_n = 0;
    e.status.polls += 1;
    e.status.elapsed_ms = Some(elapsed_ms);
    e.status.next_poll_at = now + Duration::seconds(poll_secs as i64);
}

/// A poll failed. `status` is the HTTP status when there was one; `backs_off`
/// says whether to wait longer than a poll before the next try.
pub fn failed(name: &str, version: u64, error: String, status: Option<u16>, backs_off: bool) {
    let now = Utc::now();
    let mut r = write();
    let Some(e) = current(&mut r, name, version) else { return };
    let poll_secs = e.status.poll_secs;
    e.status.healthy = false;
    e.map = None;
    e.status.last_error = Some(error);
    e.status.last_error_at = Some(now);
    if status.is_some() { e.status.last_status = status; }
    e.status.consecutive_failures = e.status.consecutive_failures.saturating_add(1);
    e.status.polls += 1;
    e.backoff_n = if backs_off { e.backoff_n.saturating_add(1) } else { 0 };
    let wait = if backs_off { backoff_secs(poll_secs, e.backoff_n) } else { poll_secs };
    e.status.next_poll_at = now + Duration::seconds(wait as i64);
}

/// The wait after `failures` transient failures in a row: the poll interval
/// doubled each time, never past an hour.
pub fn backoff_secs(poll_secs: u64, failures: u32) -> u64 {
    let n = failures.saturating_sub(1).min(16);
    poll_secs.saturating_mul(1u64 << n).min(MAX_BACKOFF_SECS).max(poll_secs.min(MAX_BACKOFF_SECS))
}

/// The budget refused the poll; try again when the UTC day turns, or at the
/// next poll if that is sooner (another raptor's day may differ by clock).
pub fn over_budget(name: &str, version: u64, why: String) {
    let now = Utc::now();
    let mut r = write();
    let Some(e) = current(&mut r, name, version) else { return };
    e.status.over_budget = true;
    e.status.healthy = false;
    e.map = None;
    e.status.last_error = Some(why);
    e.status.last_error_at = Some(now);
    let midnight = (now + Duration::days(1)).date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc();
    e.status.next_poll_at = midnight.min(now + Duration::seconds(e.status.poll_secs as i64)).max(now + Duration::seconds(60));
}

/// Poll at the next tick (after a save, or on the operator's word).
pub fn schedule_now(name: &str) {
    if let Some(e) = write().get_mut(name) { e.status.next_poll_at = Utc::now(); }
}

/// Whether `name` is providing a readable signal now, and `field` when given.
pub fn provides(name: &str, field: Option<&str>) -> bool {
    let r = read();
    let Some(e) = r.get(name) else { return false };
    if value_of(e, Utc::now()).is_unit() { return false; }
    match field {
        None => true,
        Some(f) => e.map.as_ref().is_some_and(|m| m.contains_key(f)),
    }
}

/// How old a good sample may be before vipers read `()`: three polls and a
/// minute's grace for the scheduler's tick.
fn stale_after(poll_secs: u64) -> Duration { Duration::seconds((poll_secs as i64) * 3 + 60) }

fn value_of(e: &Entry, now: DateTime<Utc>) -> Dynamic {
    let s = &e.status;
    let (Some(map), Some(at)) = (&e.map, s.fetched_at) else { return Dynamic::UNIT };
    if s.paused || !s.healthy || s.stale || s.over_budget { return Dynamic::UNIT; }
    if now - at > stale_after(s.poll_secs) { return Dynamic::UNIT; }
    let mut m = map.clone();
    m.insert("feed_age_secs".into(), Dynamic::from_int((now - at).num_seconds().max(0)));
    Dynamic::from_map(m)
}

/// One raptor's value as a viper reads it.
pub fn value(name: &str) -> Dynamic {
    read().get(name).map_or(Dynamic::UNIT, |e| value_of(e, Utc::now()))
}

/// `ctx.signals`: every loaded raptor by name, each its map or `()`.
pub fn ctx_value() -> Dynamic {
    let now = Utc::now();
    let r = read();
    let mut out = Map::new();
    for (name, e) in r.iter() {
        out.insert(name.as_str().into(), value_of(e, now));
    }
    Dynamic::from_map(out)
}

/// Every raptor's health row, by name, with the budget and age filled in.
pub fn snapshot() -> Vec<Status> {
    let now = Utc::now();
    let mut out: Vec<Status> = read().values().map(|e| {
        let mut s = e.status.clone();
        s.used_today = super::budget::used(&super::budget::raptor_scope(&s.name));
        s.feed_age_secs = s.fetched_at.map(|t| (now - t).num_seconds().max(0));
        if s.healthy && s.fetched_at.is_some_and(|t| now - t > stale_after(s.poll_secs)) {
            s.stale = true;
        }
        s
    }).collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

pub fn status(name: &str) -> Option<Status> {
    snapshot().into_iter().find(|s| s.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use super::super::runtime::FieldValue;

    fn parsed(n: i64, stale: bool) -> Parsed {
        let mut p = Parsed::default();
        p.fields.insert("num_live".into(), FieldValue::Int(n));
        p.fields.insert("break_point".into(), FieldValue::Bool(true));
        p.stale = stale;
        p
    }

    #[test]
    fn vipers_read_the_fields_or_unit_never_a_default() {
        let mut m = manifest();
        m.name = "signals_test".into();
        ensure(&m, 1);
        assert!(value("signals_test").is_unit(), "nothing fetched yet");
        assert!(due("signals_test", Utc::now()), "a new row is due at once");
        published("signals_test", 1, &parsed(3, false), 200, 120);
        let v = value("signals_test");
        let map = v.read_lock::<Map>().unwrap();
        assert_eq!(map["num_live"].as_int().unwrap(), 3);
        assert_eq!(map["feed_age_secs"].as_int().unwrap(), 0);
        drop(map);
        assert!(provides("signals_test", Some("break_point")));
        assert!(!provides("signals_test", Some("sets_1")), "a field the raptor did not publish is not provided");
        assert!(!due("signals_test", Utc::now()), "the next poll is a poll interval away");
        // The script's own stale flag blanks the value.
        published("signals_test", 1, &parsed(3, true), 200, 100);
        assert!(value("signals_test").is_unit());
        assert!(!provides("signals_test", None));
        // A failure blanks it too, and backs off only when transient.
        published("signals_test", 1, &parsed(1, false), 200, 100);
        failed("signals_test", 1, "401".into(), Some(401), false);
        assert!(value("signals_test").is_unit());
        let s = status("signals_test").unwrap();
        assert_eq!(s.consecutive_failures, 1);
        assert!((s.next_poll_at - Utc::now()).num_seconds() <= 900);
        failed("signals_test", 1, "503".into(), Some(503), true);
        let s = status("signals_test").unwrap();
        assert!((s.next_poll_at - Utc::now()).num_seconds() <= 900, "the first transient failure after a bad key waits one poll, not an hour: {:?}", s.next_poll_at);
        failed("signals_test", 1, "503".into(), Some(503), true);
        let s = status("signals_test").unwrap();
        assert!((s.next_poll_at - Utc::now()).num_seconds() > 900, "the second doubles: {:?}", s.next_poll_at);
        assert_eq!(s.consecutive_failures, 3, "the row still counts every failure");
        let c = ctx_value();
        assert!(c.read_lock::<Map>().unwrap().contains_key("signals_test"));
        remove("signals_test");
        assert!(status("signals_test").is_none());
    }

    #[test]
    fn backoff_doubles_from_the_poll_and_stops_at_an_hour() {
        assert_eq!(backoff_secs(900, 1), 900);
        assert_eq!(backoff_secs(900, 2), 1800);
        assert_eq!(backoff_secs(900, 3), 3600);
        assert_eq!(backoff_secs(900, 40), 3600);
        assert_eq!(backoff_secs(30, 1), 30);
        assert_eq!(backoff_secs(30, 5), 480);
    }

    #[test]
    fn an_old_sample_reads_as_unit_and_a_save_blanks_the_value_until_the_next_poll() {
        let mut m = manifest();
        m.name = "signals_age".into();
        ensure(&m, 1);
        // [E127] The interval comes from the row (the operator's 30 s here),
        // not from the poll that started under an older one.
        apply_settings("signals_age", 30, 96, false);
        published("signals_age", 1, &parsed(2, false), 200, 10);
        assert_eq!(status("signals_age").unwrap().poll_secs, 30);
        {
            let mut r = write();
            r.get_mut("signals_age").unwrap().status.fetched_at = Some(Utc::now() - Duration::seconds(30 * 3 + 61));
        }
        assert!(value("signals_age").is_unit(), "older than three polls plus grace");
        assert!(status("signals_age").unwrap().stale);
        published("signals_age", 1, &parsed(2, false), 200, 10);
        assert!(!value("signals_age").is_unit());
        ensure(&m, 2);
        assert!(value("signals_age").is_unit(), "a save means the fields are the old version's");
        assert!(due("signals_age", Utc::now()));
        let s = status("signals_age").unwrap();
        assert!(s.fields.is_empty() && s.fetched_at.is_none() && !s.stale, "the row shows no old values either: {s:?}");
        // [review] The old version's poll lands after the save: dropped under the lock.
        published("signals_age", 1, &parsed(9, false), 200, 10);
        failed("signals_age", 1, "late".into(), None, false);
        let s = status("signals_age").unwrap();
        assert!(value("signals_age").is_unit() && s.last_error.is_none() && due("signals_age", Utc::now()), "a stamp from version 1 changes nothing on version 2: {s:?}");
        remove("signals_age");
    }
}
