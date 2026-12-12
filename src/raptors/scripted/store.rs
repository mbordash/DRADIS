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
    drop(s);
    info!("📡 Scripted raptor '{}' {} (version {})", name, if replaced { "updated" } else { "added" }, raptor.hash);
    Ok(raptor)
}

/// Remove a raptor from disk and from the running set; its signal goes with it.
pub fn delete(name: &str) -> std::io::Result<bool> { delete_in(&dir(), name) }

pub fn delete_in(dir: &Path, name: &str) -> std::io::Result<bool> {
    if !valid_name(name) { return Ok(false); }
    for ext in ["json", "rhai"] {
        let p = dir.join(format!("{name}.{ext}"));
        if p.exists() { std::fs::remove_file(p)?; }
    }
    let mut s = write();
    let had = s.raptors.remove(name).is_some() | s.broken.remove(name).is_some();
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
    let mut s = write();
    for k in loaded.keys() { s.broken.remove(k); }
    for r in loaded.values() { signals::ensure(&r.manifest, r.generation); }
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
