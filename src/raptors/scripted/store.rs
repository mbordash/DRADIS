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

//! [E123] The process-wide set of scripted raptors.
//!
//! Raptors live on the data volume beside the vipers but in their own folder
//! (`$DRADIS_DATA_DIR/raptors/<name>.rhai` and `<name>.json`), so an older
//! build sharing the volume never lists them as broken vipers. They are
//! compiled once at startup and again on every save; the scheduler looks the
//! current version up each poll, so a save applies at the next poll without a
//! restart. A save is all-or-nothing, as for vipers.
//!
//! Also kept here: each raptor's `this` state. One per raptor, not per
//! squadron: a raptor runs once per instance.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use chrono::{DateTime, Utc};
use rhai::{Dynamic, Map, AST};
use serde::Serialize;
use tracing::{info, warn};

use super::manifest::{valid_name, RaptorManifest};
pub use super::settings::RaptorSettings;
use super::runtime;
use super::signals;

/// Largest raptor script accepted.
pub const MAX_SOURCE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub struct Raptor {
    pub manifest: RaptorManifest,
    pub source: String,
    pub ast: Arc<AST>,
    pub hash: String,
    pub saved_at: DateTime<Utc>,
    /// The store generation that loaded this version: unique per save, so a
    /// poll that started on an older version can be told apart from the
    /// current one even when the source and the instant are the same.
    pub generation: u64,
}

/// One raptor on disk that did not load, kept so the page can show why.
#[derive(Debug, Clone, Serialize)]
pub struct Broken {
    pub name: String,
    pub error: String,
}

#[derive(Default)]
struct Store {
    raptors: BTreeMap<String, Arc<Raptor>>,
    broken: BTreeMap<String, Broken>,
    /// [E127] The operator's settings by raptor name, from `<name>.settings.json`.
    /// Kept apart from the `Raptor` so a settings change is not a new version:
    /// a poll in flight still publishes, and the state is kept.
    settings: BTreeMap<String, RaptorSettings>,
}

fn store() -> &'static RwLock<Store> {
    static S: OnceLock<RwLock<Store>> = OnceLock::new();
    S.get_or_init(|| RwLock::new(Store::default()))
}

fn read() -> std::sync::RwLockReadGuard<'static, Store> { store().read().unwrap_or_else(|p| p.into_inner()) }
fn write() -> std::sync::RwLockWriteGuard<'static, Store> { store().write().unwrap_or_else(|p| p.into_inner()) }

pub fn dir() -> PathBuf {
    PathBuf::from(std::env::var("DRADIS_DATA_DIR").unwrap_or_else(|_| "./data".to_string())).join("raptors")
}

static GENERATION: AtomicU64 = AtomicU64::new(0);
pub fn generation() -> u64 { GENERATION.load(Ordering::Acquire) }
fn bump() -> u64 { GENERATION.fetch_add(1, Ordering::AcqRel) + 1 }

pub fn get(name: &str) -> Option<Arc<Raptor>> { read().raptors.get(name).cloned() }
pub fn names() -> Vec<String> { read().raptors.keys().cloned().collect() }
pub fn all() -> Vec<Arc<Raptor>> { read().raptors.values().cloned().collect() }
pub fn broken() -> Vec<Broken> { read().broken.values().cloned().collect() }

/// [E127] The operator's settings for `name`; the defaults when none are saved.
pub fn settings(name: &str) -> RaptorSettings { read().settings.get(name).cloned().unwrap_or_default() }

fn settings_path(dir: &Path, name: &str) -> PathBuf { dir.join(format!("{name}.settings.json")) }

/// Read one raptor's settings file; a missing file is the defaults, a file
/// that does not parse is logged and treated as the defaults.
fn read_settings(dir: &Path, name: &str) -> RaptorSettings {
    let p = settings_path(dir, name);
    let Ok(bytes) = std::fs::read(&p) else { return RaptorSettings::default() };
    match serde_json::from_slice(&bytes) {
        Ok(s) => s,
        Err(e) => { warn!("📡 Scripted raptor '{name}': settings file {} did not parse ({e}); running on the manifest", p.display()); RaptorSettings::default() }
    }
}

/// Tell the signal row what the settings put in force for `name`.
fn push_settings(m: &RaptorManifest, s: &RaptorSettings) {
    signals::apply_settings(&m.name, s.poll_secs_in_force(m), s.cap_in_force(m), s.paused);
}

/// [E127] Lay `patch` over the saved settings of `name`, check it against the
/// saved manifest, write the file and put the result in force. Refused whole
/// on any problem; `Ok(None)` when there is no such raptor.
pub fn patch_settings(name: &str, patch: &serde_json::Value) -> Result<Option<RaptorSettings>, Vec<String>> {
    patch_settings_in(&dir(), name, patch)
}

pub fn patch_settings_in(dir: &Path, name: &str, patch: &serde_json::Value) -> Result<Option<RaptorSettings>, Vec<String>> {
    // Under the store's write lock from the read to the file write: the patch
    // is checked against the manifest that is current when it lands, and two
    // patches (or a patch and a save) cannot leave disk and memory apart.
    let mut s = write();
    let Some(r) = s.raptors.get(name).cloned() else { return Ok(None) };
    let next = s.settings.get(name).cloned().unwrap_or_default().apply_patch(&r.manifest, patch)?;
    let p = settings_path(dir, name);
    if next.is_default() {
        if p.exists() { std::fs::remove_file(&p).map_err(|e| vec![format!("cannot remove {}: {e}", p.display())])?; }
    } else {
        std::fs::create_dir_all(dir).map_err(|e| vec![format!("cannot create {}: {e}", dir.display())])?;
        let json = serde_json::to_vec_pretty(&next).map_err(|e| vec![e.to_string()])?;
        write_atomically(&p, &json).map_err(|e| vec![format!("cannot write the settings: {e}")])?;
    }
    if next.is_default() { s.settings.remove(name); } else { s.settings.insert(name.to_string(), next.clone()); }
    push_settings(&r.manifest, &next);
    drop(s);
    let f = next.in_force(&r.manifest);
    info!("📡 Scripted raptor '{name}' settings: {}every {} s, {} a day, {} override(s)",
          if f.paused { "PAUSED, " } else { "" }, f.poll_secs, f.daily_request_cap, next.params.len());
    Ok(Some(next))
}

/// Check a manifest and source together; every problem, or the compiled AST.
pub fn check(manifest: &RaptorManifest, source: &str) -> Result<AST, Vec<String>> {
    let mut problems = manifest.problems();
    if source.len() > MAX_SOURCE_BYTES {
        problems.push(format!("the script is over {} KB", MAX_SOURCE_BYTES / 1024));
    }
    let ast = match runtime::compile(source) {
        Ok(a) => Some(a),
        Err(e) => { problems.push(e); None }
    };
    match ast {
        Some(a) if problems.is_empty() => Ok(a),
        _ => Err(problems),
    }
}

/// [`check`] plus the rules a save must pass that a file already on disk is
/// not refused for: a read of a parameter the manifest does not declare.
pub fn check_for_save(manifest: &RaptorManifest, source: &str) -> Result<AST, Vec<String>> {
    let undefined: Vec<String> = crate::vipers::scripted::store::params_read(source).into_iter()
        .filter(|name| !manifest.params.contains_key(name))
        .map(|name| format!("the script reads ctx.params.{name}, which is not one of this raptor's parameters; add it or fix the name"))
        .collect();
    match check(manifest, source) {
        Ok(ast) if undefined.is_empty() => Ok(ast),
        Ok(_) => Err(undefined),
        Err(mut p) => { p.extend(undefined); Err(p) }
    }
}

fn write_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

/// Check, write and swap in a raptor. The running version is untouched unless
/// every step succeeds. The next poll is due at once, so the operator sees the
/// new version's first sample without waiting out a poll interval.
pub fn save(manifest: RaptorManifest, source: String) -> Result<Arc<Raptor>, Vec<String>> {
    save_in(&dir(), manifest, source)
}

pub fn save_in(dir: &Path, manifest: RaptorManifest, source: String) -> Result<Arc<Raptor>, Vec<String>> {
    if !valid_name(&manifest.name) {
        return Err(vec![format!("name '{}' must be 3-32 characters of a-z, 0-9 and _, starting with a letter", manifest.name)]);
    }
    let ast = check_for_save(&manifest, &source)?;
    let name = manifest.name.clone();
    std::fs::create_dir_all(dir).map_err(|e| vec![format!("cannot create {}: {e}", dir.display())])?;
    let json = serde_json::to_vec_pretty(&manifest).map_err(|e| vec![e.to_string()])?;
    write_atomically(&dir.join(format!("{name}.rhai")), source.as_bytes())
        .and_then(|_| write_atomically(&dir.join(format!("{name}.json")), &json))
        .map_err(|e| vec![format!("cannot write the script: {e}")])?;
    let mut s = write();
    let generation = bump();
    let raptor = Arc::new(Raptor { hash: runtime::source_hash(&source), manifest, source, ast: Arc::new(ast), saved_at: Utc::now(), generation });
    s.broken.remove(&name);
    let replaced = s.raptors.insert(name.clone(), Arc::clone(&raptor)).is_some();
    // Under the store's write lock, so a poll that reads the store between
    // the insert and this call cannot see the new version without its row.
    signals::ensure(&raptor.manifest, generation);
    // [E127] The operator's settings outlive a save (and a community update
    // that replaces the manifest): what they put in force under the new
    // manifest goes back on the row `ensure` just reset to manifest values.
    // A raptor that did not load at startup had no entry in the map although
    // its file may be on disk (Fable review); the save that fixes it reads
    // the file, so the settings apply now and not at the next restart.
    if !s.settings.contains_key(&name) {
        let from_disk = read_settings(dir, &name);
        if !from_disk.is_default() { s.settings.insert(name.clone(), from_disk); }
    }
    if let Some(st) = s.settings.get(&name) { push_settings(&raptor.manifest, st); }
    drop(s);
    info!("📡 Scripted raptor '{}' {} (version {})", name, if replaced { "updated" } else { "added" }, raptor.hash);
    Ok(raptor)
}

/// Remove a raptor from disk and from the running set; its signal goes with it.
pub fn delete(name: &str) -> std::io::Result<bool> { delete_in(&dir(), name) }

pub fn delete_in(dir: &Path, name: &str) -> std::io::Result<bool> {
    if !valid_name(name) { return Ok(false); }
    for ext in ["json", "rhai", "settings.json"] {
        let p = dir.join(format!("{name}.{ext}"));
        if p.exists() { std::fs::remove_file(p)?; }
    }
    let mut s = write();
    let had = s.raptors.remove(name).is_some() | s.broken.remove(name).is_some();
    s.settings.remove(name);
    bump();
    drop(s);
    signals::remove(name);
    reset_state(name);
    if had { info!("📡 Scripted raptor '{name}' deleted"); }
    Ok(had)
}

/// Load every raptor in the folder. Called once at startup; one that does not
/// load is listed with its error and does not run. No folder means no raptors
/// and nothing else happens: the whole feature is inert without one.
pub fn load_all() -> usize { load_all_in(&dir()) }

pub fn load_all_in(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    let mut loaded = BTreeMap::new();
    let mut broken = BTreeMap::new();
    for e in entries.flatten() {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("json") { continue; }
        let Some(stem) = path.file_stem().and_then(|x| x.to_str()).map(str::to_string) else { continue };
        // `<name>.settings.json` is the operator's, read with its raptor below.
        if stem.ends_with(".settings") { continue; }
        let result = (|| -> Result<Arc<Raptor>, String> {
            let manifest: RaptorManifest = serde_json::from_slice(&std::fs::read(&path).map_err(|e| e.to_string())?)
                .map_err(|e| format!("manifest: {e}"))?;
            if manifest.name != stem {
                return Err(format!("manifest name '{}' does not match its file name '{stem}'", manifest.name));
            }
            let source = std::fs::read_to_string(dir.join(format!("{stem}.rhai"))).map_err(|e| format!("script: {e}"))?;
            let ast = check(&manifest, &source).map_err(|p| p.join("; "))?;
            Ok(Arc::new(Raptor { hash: runtime::source_hash(&source), manifest, source, ast: Arc::new(ast), saved_at: Utc::now(), generation: bump() }))
        })();
        match result {
            Ok(r) => { loaded.insert(stem, r); }
            Err(error) => {
                warn!("📡 Scripted raptor '{stem}' did not load: {error}");
                broken.insert(stem.clone(), Broken { name: stem, error });
            }
        }
    }
    let n = loaded.len();
    if n > 0 {
        info!("📡 Loaded {n} scripted raptor(s) from {}: {}", dir.display(), loaded.keys().cloned().collect::<Vec<_>>().join(", "));
    }
    let settings: BTreeMap<String, RaptorSettings> = loaded.keys()
        .map(|k| (k.clone(), read_settings(dir, k)))
        .filter(|(_, st)| !st.is_default())
        .collect();
    let mut s = write();
    for k in loaded.keys() { s.broken.remove(k); }
    for r in loaded.values() {
        signals::ensure(&r.manifest, r.generation);
        if let Some(st) = settings.get(&r.manifest.name) { push_settings(&r.manifest, st); }
    }
    s.settings.extend(settings);
    s.raptors.extend(loaded);
    s.broken.extend(broken);
    bump();
    drop(s);
    n
}

// ── Per-raptor state ─────────────────────────────────────────────────────────

fn states() -> &'static Mutex<HashMap<String, Dynamic>> {
    static S: OnceLock<Mutex<HashMap<String, Dynamic>>> = OnceLock::new();
    S.get_or_init(Default::default)
}

/// Largest `this` a raptor may keep between polls, serialized.
pub const MAX_STATE_BYTES: usize = 64 * 1024;

/// The raptor's `this`, for a poll. The scheduler runs one poll per raptor at
/// a time, so take-run-put is race-free; the lock is never held across a call.
pub fn take_state(name: &str) -> Dynamic {
    states().lock().unwrap_or_else(|p| p.into_inner()).get(name).cloned().unwrap_or_else(|| Map::new().into())
}

/// Put a poll's `this` back; one grown past [`MAX_STATE_BYTES`] is cleared.
pub fn put_state(name: &str, st: Dynamic) {
    let st = if state_size(&st) > MAX_STATE_BYTES {
        warn!("📡 Scripted raptor '{name}': its state grew past {MAX_STATE_BYTES} bytes; cleared");
        Map::new().into()
    } else { st };
    states().lock().unwrap_or_else(|p| p.into_inner()).insert(name.to_string(), st);
}

fn state_size(v: &Dynamic) -> usize {
    fn size(v: &Dynamic, acc: &mut usize) {
        if *acc > MAX_STATE_BYTES { return; }
        if let Some(m) = v.read_lock::<Map>() {
            for (k, x) in m.iter() { *acc += k.len(); size(x, acc); }
        } else if let Some(a) = v.read_lock::<rhai::Array>() {
            for x in a.iter() { size(x, acc); }
        } else if let Some(s) = v.read_lock::<rhai::ImmutableString>() {
            *acc += s.len();
        } else {
            *acc += 8;
        }
    }
    let mut n = 0;
    size(v, &mut n);
    n
}

/// Clear a raptor's state (the page's "reset state", and an import that
/// replaces the script).
pub fn reset_state(name: &str) {
    states().lock().unwrap_or_else(|p| p.into_inner()).remove(name);
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;

    pub(crate) const OK: &str = "fn request(ctx) { #{ path: \"/api/public/v1/matches\" } } fn parse(ctx, body) { #{ num_live: 0 } }";

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("dradis-raptors-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn named(name: &str) -> RaptorManifest { let mut m = manifest(); m.name = name.into(); m }

    #[test]
    fn a_bad_name_never_reaches_the_filesystem_and_a_bad_save_keeps_the_running_version() {
        let d = tmp("save");
        for bad in ["../escape", "a/b", "..", "/etc/passwd"] {
            assert!(save_in(&d, named(bad), OK.into()).is_err(), "{bad}");
        }
        assert!(!d.exists() || std::fs::read_dir(&d).unwrap().next().is_none());
        let first = save_in(&d, named("raptor_store_keep"), OK.into()).unwrap();
        assert!(signals::status("raptor_store_keep").is_some(), "a saved raptor has a health row");
        let mut bad = named("raptor_store_keep");
        bad.daily_request_cap = 0;
        let err = save_in(&d, bad, "fn request(ctx) { let = ; }".into()).unwrap_err();
        assert!(err.len() >= 2, "{err:?}");
        assert_eq!(get("raptor_store_keep").unwrap().hash, first.hash);
        let undefined = save_in(&d, named("raptor_store_keep"), "fn request(ctx) { #{ path: ctx.params.base } } fn parse(ctx, body) { #{} }".into()).unwrap_err();
        assert!(undefined[0].contains("ctx.params.base"), "{undefined:?}");
        assert!(delete_in(&d, "raptor_store_keep").unwrap());
        assert!(get("raptor_store_keep").is_none());
        assert!(signals::status("raptor_store_keep").is_none(), "the signal goes with it");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn the_loader_runs_good_raptors_and_lists_broken_ones() {
        let d = tmp("load");
        save_in(&d, named("raptor_store_good"), OK.into()).unwrap();
        std::fs::write(d.join("raptor_store_bad.json"), serde_json::to_vec(&named("raptor_store_bad")).unwrap()).unwrap();
        std::fs::write(d.join("raptor_store_bad.rhai"), "fn request(ctx) { #{} }").unwrap();
        let mut leaky = named("raptor_store_leak");
        leaky.secret = Some(super::super::manifest::Secret { name: "KALSHI_PRIVATE_KEY".into(), header: "authorization".into(), scheme: Some("Bearer".into()) });
        std::fs::write(d.join("raptor_store_leak.json"), serde_json::to_vec(&leaky).unwrap()).unwrap();
        std::fs::write(d.join("raptor_store_leak.rhai"), OK).unwrap();
        assert_eq!(load_all_in(&d), 1);
        assert!(get("raptor_store_good").is_some());
        let b = broken();
        assert!(b.iter().any(|x| x.name == "raptor_store_bad" && x.error.contains("fn parse")), "{b:?}");
        assert!(b.iter().any(|x| x.name == "raptor_store_leak" && x.error.contains("not one a raptor may send")), "a file on disk naming a venue key never runs: {b:?}");
        for n in ["raptor_store_good", "raptor_store_bad", "raptor_store_leak"] { let _ = delete_in(&d, n); }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// [E127] Settings are the operator's: written beside the script, read
    /// back at startup, in force over a manifest a save replaces, gone with
    /// the raptor. Pausing hides the signal from vipers and stops the polls.
    #[test]
    fn settings_outlive_a_save_and_a_restart_and_go_with_the_raptor() {
        let d = tmp("settings");
        let name = "raptor_store_settings";
        let m = named(name);
        save_in(&d, m.clone(), OK.into()).unwrap();
        assert!(settings(name).is_default());
        assert_eq!(patch_settings_in(&d, "raptor_store_nope", &serde_json::json!({ "paused": true })).unwrap(), None, "no raptor, no settings");

        // A refused patch writes nothing.
        let err = patch_settings_in(&d, name, &serde_json::json!({ "daily_request_cap": 1000 })).unwrap_err();
        assert!(err[0].contains("above the raptor's own cap"), "{err:?}");
        assert!(!d.join(format!("{name}.settings.json")).exists());

        let saved = patch_settings_in(&d, name, &serde_json::json!({ "poll_secs": 120, "params": { "tour": "wta" } })).unwrap().unwrap();
        assert_eq!((saved.poll_secs, saved.params["tour"].as_str()), (Some(120), Some("wta")));
        assert!(d.join(format!("{name}.settings.json")).exists());
        let st = signals::status(name).unwrap();
        assert_eq!((st.poll_secs, st.cap, st.paused), (120, 96, false), "the row shows what is in force");

        // A save of a new manifest version (a community update) keeps them.
        let mut v2 = m.clone();
        v2.description = "v2".into();
        save_in(&d, v2, OK.into()).unwrap();
        assert_eq!(settings(name).poll_secs, Some(120));
        assert_eq!(signals::status(name).unwrap().poll_secs, 120, "ensure() reset the row to the manifest; the settings went back on");

        // Paused: not due, vipers read (), the row says so; resumed: due now.
        patch_settings_in(&d, name, &serde_json::json!({ "paused": true })).unwrap();
        assert!(signals::status(name).unwrap().paused);
        assert!(!signals::due(name, Utc::now() + chrono::Duration::days(1)));
        assert!(signals::value(name).is_unit());
        patch_settings_in(&d, name, &serde_json::json!({ "paused": false })).unwrap();
        assert!(signals::due(name, Utc::now()));

        // A restart reads the file back; a loader also skips it as a manifest.
        {
            let mut s = write();
            s.raptors.remove(name);
            s.settings.remove(name);
        }
        assert_eq!(load_all_in(&d), 1, "one raptor, not a second one named 'raptor_store_settings.settings'");
        assert!(broken().iter().all(|b| !b.name.contains("settings")), "{:?}", broken());
        assert_eq!(settings(name).params["tour"], serde_json::json!("wta"));
        assert_eq!(signals::status(name).unwrap().poll_secs, 120);

        // A raptor broken at startup keeps its file out of the map; the save
        // that fixes it reads the file back, no restart needed.
        {
            let mut s = write();
            s.raptors.remove(name);
            s.settings.remove(name);
        }
        std::fs::write(d.join(format!("{name}.rhai")), "fn request(ctx) { let = ; }").unwrap();
        assert_eq!(load_all_in(&d), 0);
        assert!(broken().iter().any(|b| b.name == name));
        assert!(settings(name).is_default(), "nothing in force while it does not run");
        save_in(&d, m.clone(), OK.into()).unwrap();
        assert_eq!(settings(name).poll_secs, Some(120), "the fixed raptor runs on its saved settings at once");
        assert_eq!(signals::status(name).unwrap().poll_secs, 120);

        // Clearing every override removes the file; deleting the raptor removes both.
        patch_settings_in(&d, name, &serde_json::json!({ "poll_secs": null, "params": { "tour": null } })).unwrap();
        assert!(settings(name).is_default());
        assert!(!d.join(format!("{name}.settings.json")).exists());
        patch_settings_in(&d, name, &serde_json::json!({ "paused": true })).unwrap();
        assert!(delete_in(&d, name).unwrap());
        assert!(!d.join(format!("{name}.settings.json")).exists());
        assert!(settings(name).is_default());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn state_is_kept_between_polls_and_cleared_when_it_grows_too_large() {
        let mut m = Map::new();
        m.insert("tracked".into(), Dynamic::from_int(7));
        put_state("raptor_state_small", m.into());
        assert_eq!(take_state("raptor_state_small").read_lock::<Map>().unwrap()["tracked"].as_int().unwrap(), 7);
        let mut big = Map::new();
        for i in 0..20 { big.insert(format!("k{i}").into(), "x".repeat(4_000).into()); }
        put_state("raptor_state_big", big.into());
        assert!(take_state("raptor_state_big").read_lock::<Map>().unwrap().is_empty());
        reset_state("raptor_state_small");
        assert!(take_state("raptor_state_small").read_lock::<Map>().unwrap().is_empty());
    }
}
