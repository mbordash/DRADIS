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

//! [E123] The Build a Raptor API: list, read, check, save, delete, fetch once,
//! export and import the operator's scripted raptors. The routes mirror the
//! viper ones under `/api/raptors/` (no aliases), behind the API key like
//! every other config write; the read-only middleware refuses every write.
//!
//! The two registry routes fetch from the compiled-in raptor registry origin
//! only, on the operator's action; a registry bundle is imported through the
//! same `/api/raptors/import` as a file, and the engine checks its signature
//! again there.

use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;

use crate::api::server::ApiState;
use crate::raptors::scripted::{bundle, manifest::RaptorManifest, registry, scheduler, signals, store};

pub fn routes() -> Router<ApiState> {
    Router::new()
        .route("/api/raptors/scripts", get(list))
        .route("/api/raptors/scripts/validate", post(validate))
        .route("/api/raptors/scripts/templates", get(templates))
        .route("/api/raptors/scripts/{name}", get(read).put(save).delete(delete))
        .route("/api/raptors/scripts/{name}/fetch-once", post(fetch_once))
        .route("/api/raptors/scripts/{name}/reset-state", post(reset_state))
        .route("/api/raptors/scripts/{name}/settings", get(get_settings).patch(patch_settings))
        .route("/api/raptors/scripts/{name}/export", get(export))
        .route("/api/raptors/import/check", post(import_check).layer(axum::extract::DefaultBodyLimit::max(IMPORT_BODY_LIMIT)))
        .route("/api/raptors/import", post(import).layer(axum::extract::DefaultBodyLimit::max(IMPORT_BODY_LIMIT)))
        .route("/api/raptors/registry", get(registry_index))
        .route("/api/raptors/registry/{publisher}/{name}/{version}", get(registry_bundle))
}

const IMPORT_BODY_LIMIT: usize = bundle::MAX_BUNDLE_BYTES + 4 * 1024;

fn bad(status: StatusCode, problems: Vec<String>) -> Response {
    (status, Json(serde_json::json!({ "ok": false, "problems": problems }))).into_response()
}

/// The script vipers that declare this raptor in `requires_signals`.
fn consumers(name: &str) -> Vec<serde_json::Value> {
    crate::vipers::scripted::store::all().iter().filter_map(|s| {
        let wanted: Vec<&str> = s.manifest.requires_signals.iter()
            .filter_map(|e| crate::vipers::scripted::manifest::split_signal(e))
            .filter(|(r, _)| *r == name)
            .map(|(_, f)| f.unwrap_or(""))
            .collect();
        if wanted.is_empty() { return None; }
        Some(serde_json::json!({ "viper": s.manifest.name, "display_name": s.manifest.display_name, "fields": wanted }))
    }).collect()
}

/// The health row with `secret_set` read from the environment now, not from
/// the stamp the last poll left: a key set on the Settings tab shows as set
/// at once, and a paused raptor (which never polls) is not stuck on "not set".
fn status_now(r: &store::Raptor) -> Option<signals::Status> {
    let mut st = signals::status(&r.manifest.name)?;
    if let Some(sec) = &r.manifest.secret {
        st.secret_set = std::env::var(&sec.name).is_ok_and(|v| !v.trim().is_empty());
    }
    Some(st)
}

fn row(r: &store::Raptor) -> serde_json::Value {
    let settings = store::settings(&r.manifest.name);
    serde_json::json!({
        "name": r.manifest.name,
        "manifest": r.manifest,
        "version": r.hash,
        "digest": bundle::content_digest(&r.manifest, &r.source),
        "provenance": bundle::provenance(&r.manifest, &r.source),
        "saved_at": r.saved_at,
        "status": status_now(r),
        "consumers": consumers(&r.manifest.name),
        // [E127] The operator's settings and what they put in force.
        "in_force": settings.in_force(&r.manifest),
        "settings": settings,
    })
}

/// [E127] One raptor's settings, what they put in force and the bounds the
/// manifest sets for them, for the Settings tab.
fn settings_view(r: &store::Raptor, settings: &store::RaptorSettings) -> serde_json::Value {
    serde_json::json!({
        "name": r.manifest.name,
        "settings": settings,
        "in_force": settings.in_force(&r.manifest),
        "limits": {
            "poll_floor_secs": store::RaptorSettings::poll_floor(&r.manifest),
            "poll_max_secs": crate::raptors::scripted::settings::MAX_POLL_SECS,
            "poll_default_secs": r.manifest.poll_interval_secs(),
            "cap_max": r.manifest.cap(),
        },
    })
}

async fn get_settings(Path(name): Path<String>) -> Response {
    let Some(r) = store::get(&name) else { return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]) };
    Json(settings_view(&r, &store::settings(&name))).into_response()
}

/// PATCH: fields left out keep their value, `null` clears an override,
/// `params` merges key by key. Refused whole on any problem.
async fn patch_settings(Path(name): Path<String>, Json(patch): Json<serde_json::Value>) -> Response {
    match store::patch_settings(&name, &patch) {
        Ok(Some(settings)) => {
            let Some(r) = store::get(&name) else { return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]) };
            let mut v = settings_view(&r, &settings);
            v["ok"] = serde_json::Value::Bool(true);
            v["note"] = serde_json::Value::String(if settings.paused {
                "paused: no polls, and vipers read () for it until it is resumed".into()
            } else {
                "saved; in force at the next poll".into()
            });
            Json(v).into_response()
        }
        Ok(None) => bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]),
        Err(p) => bad(StatusCode::UNPROCESSABLE_ENTITY, p),
    }
}

async fn list() -> Response {
    let raptors: Vec<serde_json::Value> = store::all().iter().map(|r| row(r)).collect();
    Json(serde_json::json!({
        "raptors": raptors,
        "broken": store::broken(),
        "venue": crate::venues::venue_name(),
        "limits": {
            "min_poll_secs": crate::raptors::scripted::manifest::MIN_POLL_SECS,
            "max_daily_cap": crate::raptors::scripted::manifest::MAX_DAILY_CAP,
            "max_response_bytes": crate::raptors::scripted::manifest::MAX_RESPONSE_BYTES,
            "allowed_secret_prefix": "RAPTOR_",
            "allowed_secret_keys": crate::api::setup::raptor_panel_keys(),
        },
    })).into_response()
}

async fn read(Path(name): Path<String>) -> Response {
    let Some(r) = store::get(&name) else {
        if let Some(b) = store::broken().into_iter().find(|b| b.name == name) {
            let src = std::fs::read_to_string(store::dir().join(format!("{}.rhai", b.name))).ok();
            let man = std::fs::read_to_string(store::dir().join(format!("{}.json", b.name))).ok();
            return Json(serde_json::json!({ "name": b.name, "broken": b.error, "source": src, "manifest_raw": man })).into_response();
        }
        return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]);
    };
    let mut v = row(&r);
    v["source"] = serde_json::Value::String(r.source.clone());
    Json(v).into_response()
}

#[derive(Deserialize)]
struct ScriptBody {
    manifest: RaptorManifest,
    source: String,
}

async fn validate(Json(b): Json<ScriptBody>) -> Response {
    match store::check_for_save(&b.manifest, &b.source) {
        Ok(_) => Json(serde_json::json!({ "ok": true, "problems": [] })).into_response(),
        Err(p) => bad(StatusCode::OK, p),
    }
}

#[derive(Deserialize)]
struct SaveQuery {
    #[serde(default)]
    create: bool,
}

async fn save(Path(name): Path<String>, Query(q): Query<SaveQuery>, Json(b): Json<ScriptBody>) -> Response {
    if b.manifest.name != name {
        return bad(StatusCode::BAD_REQUEST, vec![format!("the manifest names '{}', the URL '{name}'", b.manifest.name)]);
    }
    let current = store::get(&name);
    let exists = current.is_some() || store::broken().iter().any(|x| x.name == name);
    if q.create && exists {
        return bad(StatusCode::CONFLICT, vec![format!("a raptor named '{name}' already exists; pick another name or open it to edit")]);
    }
    // Provenance is the engine's record, never the request's: a save keeps
    // what the import stamped, so no PUT can claim a registry origin.
    let mut manifest = b.manifest;
    manifest.origin = current.and_then(|r| r.manifest.origin.clone());
    match store::save(manifest, b.source) {
        Ok(r) => Json(serde_json::json!({
            "ok": true,
            "version": r.hash,
            "note": if exists {
                "saved; the new version polls as soon as any poll of the old one in flight has finished (within seconds), and its first sample replaces the old fields"
            } else {
                "saved; it polls within a second, and script vipers read it as ctx.signals.<name> once the first sample is in"
            },
        })).into_response(),
        Err(p) => bad(StatusCode::UNPROCESSABLE_ENTITY, p),
    }
}

async fn delete(Path(name): Path<String>) -> Response {
    let readers = consumers(&name);
    match store::delete(&name) {
        Ok(true) => Json(serde_json::json!({
            "ok": true,
            "note": if readers.is_empty() { "deleted".to_string() } else {
                format!("deleted; {} viper(s) declared it and now read () for it", readers.len())
            },
            "consumers": readers,
        })).into_response(),
        Ok(false) => bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]),
        Err(e) => bad(StatusCode::INTERNAL_SERVER_ERROR, vec![e.to_string()]),
    }
}

#[derive(Deserialize)]
struct FetchOnceBody {
    /// A draft's source and manifest, so unsaved work can be tried; the saved
    /// raptor otherwise.
    source: Option<String>,
    manifest: Option<RaptorManifest>,
}

/// POST /api/raptors/scripts/{name}/fetch-once: one real request through every
/// rule, against a copy of the raptor's state, publishing nothing. It spends
/// one request of the daily cap, as the provider counts it.
async fn fetch_once(Path(name): Path<String>, Json(b): Json<FetchOnceBody>) -> Response {
    let saved = store::get(&name);
    let manifest = match b.manifest.or_else(|| saved.as_ref().map(|r| r.manifest.clone())) {
        Some(m) => m,
        None => return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}' and no manifest given")]),
    };
    if manifest.name != name {
        return bad(StatusCode::BAD_REQUEST, vec![format!("the manifest names '{}', the URL '{name}'", manifest.name)]);
    }
    let source = match b.source.or_else(|| saved.as_ref().map(|r| r.source.clone())) {
        Some(s) => s,
        None => return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}' and no source given")]),
    };
    let ast = match store::check_for_save(&manifest, &source) {
        Ok(a) => a,
        Err(p) => return bad(StatusCode::UNPROCESSABLE_ENTITY, p),
    };
    // Generation 0 is never a saved version's, so a draft can neither publish
    // nor raise the saved raptor's cap.
    let draft = store::Raptor {
        hash: crate::raptors::scripted::runtime::source_hash(&source),
        manifest, source, ast: std::sync::Arc::new(ast), saved_at: chrono::Utc::now(), generation: 0,
    };
    let out = scheduler::fetch_once(&draft).await;
    Json(serde_json::json!({
        "ok": out.error.is_none(),
        "outcome": out,
        "budget": {
            "used_today": crate::raptors::scripted::budget::used(&crate::raptors::scripted::budget::raptor_scope(&name)),
            // [E127] The cap in force: the operator's lower cap binds a draft too.
            "cap": scheduler::cap_in_force(&draft),
        },
        "note": "this request counted against the raptor's daily cap; nothing was published to vipers",
    })).into_response()
}

async fn reset_state(Path(name): Path<String>) -> Response {
    store::reset_state(&name);
    Json(serde_json::json!({ "ok": true })).into_response()
}

async fn templates() -> Response {
    Json(crate::raptors::scripted::templates::all()).into_response()
}

async fn export(Path(name): Path<String>) -> Response {
    let Some(r) = store::get(&name) else {
        return bad(StatusCode::NOT_FOUND, vec![format!("no raptor '{name}'")]);
    };
    let b = bundle::export(&r);
    let body = match serde_json::to_vec_pretty(&b) {
        Ok(v) => v,
        Err(e) => return bad(StatusCode::INTERNAL_SERVER_ERROR, vec![e.to_string()]),
    };
    (
        [
            (axum::http::header::CONTENT_TYPE, "application/json".to_string()),
            (axum::http::header::CONTENT_DISPOSITION, format!("attachment; filename=\"{name}.dradis-raptor.json\"")),
        ],
        body,
    ).into_response()
}

#[derive(Deserialize)]
struct ImportBody {
    bundle: bundle::RaptorBundle,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    replace: bool,
}

fn taken(name: &str) -> bool {
    store::get(name).is_some() || store::broken().iter().any(|b| b.name == name)
}

/// `bundle::check_import` plus the registry signature: a bundle that carries
/// one must verify (else it was changed after publishing, and is refused); a
/// verified one records the registry as its origin and its signed publisher.
fn checked(b: &bundle::RaptorBundle, name: &str) -> (bundle::Checked, Option<registry::Signed>) {
    let mut c = bundle::check_import(b, Some(name), chrono::Utc::now());
    let signed = match registry::verify_bundle(b) {
        Ok(s) => s,
        Err(e) => { c.problems.push(e); None }
    };
    if let (Some(s), Some(o)) = (&signed, c.manifest.origin.as_mut()) {
        o.source = registry::SOURCE.into();
        o.publisher = Some(s.publisher.clone());
        o.version = Some(s.version.clone());
    }
    (c, signed)
}

/// POST /api/raptors/import/check: what an import would do, with everything
/// the operator should see before confirming: the host, the paths, the secret
/// it wants, the poll floor and the daily cap, and who signed it.
async fn import_check(Json(b): Json<ImportBody>) -> Response {
    let name = b.name.clone().unwrap_or_else(|| b.bundle.manifest.name.clone());
    let (c, signed) = checked(&b.bundle, &name);
    let current = store::get(&name);
    Json(serde_json::json!({
        "ok": c.problems.is_empty(),
        "problems": c.problems,
        "name": name,
        "exists": taken(&name),
        "free_name": bundle::free_name(&name, taken),
        "digest": c.digest,
        "manifest": c.manifest,
        "source": c.source,
        "readme": b.bundle.readme,
        "license": b.bundle.license,
        "publisher": b.bundle.publisher,
        "version": b.bundle.version,
        // The registry's signature, checked against this build's trusted
        // keys whichever way the bundle arrived; null when it carries none.
        "signed": signed,
        "network": {
            "host": c.manifest.host,
            "paths": c.manifest.paths,
            "secret": c.manifest.secret,
            "poll_secs": c.manifest.poll_interval_secs(),
            "daily_request_cap": c.manifest.cap(),
            "max_response_bytes": c.manifest.response_cap(),
        },
        "current": current.map(|r| serde_json::json!({ "manifest": r.manifest, "source": r.source })),
    })).into_response()
}

/// POST /api/raptors/import: import a bundle. A new raptor starts polling at
/// once (the operator confirmed its host, secret and budget on the check);
/// replacing one clears its memory.
async fn import(Json(b): Json<ImportBody>) -> Response {
    let name = b.name.clone().unwrap_or_else(|| b.bundle.manifest.name.clone());
    let (c, signed) = checked(&b.bundle, &name);
    if !c.problems.is_empty() {
        return bad(StatusCode::UNPROCESSABLE_ENTITY, c.problems);
    }
    let exists = taken(&name);
    if exists && !b.replace {
        return bad(StatusCode::CONFLICT, vec![format!(
            "a raptor named '{name}' already exists; import it as '{}' or choose to replace it",
            bundle::free_name(&name, taken)
        )]);
    }
    match store::save(c.manifest, c.source) {
        Ok(r) => {
            if exists { store::reset_state(&name); }
            tracing::info!("📡 Imported raptor '{name}' from {} (digest {}…){}",
                signed.as_ref().map_or("an unsigned bundle".to_string(), |s| format!("{}'s signed {} {}", registry::SOURCE, s.publisher, s.version)),
                &c.digest[..12], if exists { ", replacing the local one" } else { "" });
            Json(serde_json::json!({
                "ok": true,
                "name": name,
                "version": r.hash,
                "digest": c.digest,
                "note": if exists { "replaced; its memory was cleared and it polls as soon as any poll in flight has finished" } else { "imported; it polls within a second" },
            })).into_response()
        }
        Err(p) => bad(StatusCode::UNPROCESSABLE_ENTITY, p),
    }
}

// ── The community raptor registry ───────────────────────────────────────────

/// GET /api/raptors/registry: the signed index, with what this build can run
/// and which entries it already has. Raptors are venue-neutral, so every
/// entry runs here; whether its secret is set is shown per installed copy.
async fn registry_index() -> Response {
    let index = match registry::fetch_index().await {
        Ok(i) => i,
        Err(e) => return bad(StatusCode::BAD_GATEWAY, vec![e]),
    };
    let local = store::all();
    let raptors: Vec<serde_json::Value> = index.raptors.iter().map(|e| {
        let installed: Vec<serde_json::Value> = local.iter()
            // Only signed imports: an unsigned file can claim any publisher.
            .filter(|r| r.manifest.origin.as_ref().is_some_and(|o| o.source == registry::SOURCE
                && o.publisher.as_deref() == Some(e.publisher.as_str()) && o.name == e.name))
            .map(|r| serde_json::json!({
                "name": r.manifest.name,
                "version": r.manifest.origin.as_ref().and_then(|o| o.version.clone()),
                "provenance": bundle::provenance(&r.manifest, &r.source),
                "status": signals::status(&r.manifest.name),
            }))
            .collect();
        serde_json::json!({
            "entry": e,
            "available": e.available().map(|v| v.version.clone()),
            "installed": installed,
        })
    }).collect();
    Json(serde_json::json!({
        "registry": registry::SOURCE,
        "generated_at": index.generated_at,
        "api_version": bundle::API_VERSION,
        "raptors": raptors,
    })).into_response()
}

/// GET /api/raptors/registry/{publisher}/{name}/{version}: one published
/// version, checked against its signature and the signed index (listed, same
/// digest, not yanked). Read-only: the import is a separate step.
async fn registry_bundle(Path((publisher, name, version)): Path<(String, String, String)>) -> Response {
    match registry::fetch_bundle(&publisher, &name, &version).await {
        Ok((b, signed)) => Json(serde_json::json!({ "bundle": b, "signed": signed })).into_response(),
        Err(e) => {
            use registry::FetchError::*;
            let status = match &e {
                Invalid(_) => StatusCode::BAD_REQUEST,
                NotFound(_) => StatusCode::NOT_FOUND,
                Yanked(_) => StatusCode::GONE,
                Upstream(_) => StatusCode::BAD_GATEWAY,
            };
            bad(status, vec![e.to_string()])
        }
    }
}
