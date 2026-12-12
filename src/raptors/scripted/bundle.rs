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

//! [E123] Raptor bundles: one JSON document carrying a scripted raptor
//! (manifest, source, readme), exported from one DRADIS and imported into
//! another.
//!
//! `format: 2`, never 1: a build before this one, handed a raptor bundle
//! through its viper import, refuses it with its existing "bundle format 2 is
//! not one this build reads" message instead of loading it as a viper. The
//! content digest follows the viper rule (source normalized, manifest without
//! `name`, `display_name` and `origin`, canonical JSON, SHA-256) over the
//! raptor manifest's own canonical form, which carries everything that decides
//! what the raptor may do on the network.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::vipers::scripted::bundle::{canonical_json, normalize_source, MAX_README_BYTES};
pub use crate::vipers::scripted::bundle::free_name;
use super::manifest::{Origin, RaptorManifest};
use super::store;

/// The raptor script API level this build provides.
pub const API_VERSION: u32 = 1;
/// The bundle format this build reads and writes for raptors.
pub const FORMAT: u32 = 2;
/// Largest raptor bundle accepted, whole.
pub const MAX_BUNDLE_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaptorBundle {
    pub format: u32,
    pub manifest: RaptorManifest,
    pub source: String,
    #[serde(default)]
    pub readme: String,
    #[serde(default = "default_license")]
    pub license: String,
    #[serde(default)]
    pub publisher: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default = "default_api_version")]
    pub api_version: u32,
    pub sha256: String,
    /// Reserved for the registry; a raptor bundle carrying one is refused by
    /// this build, which trusts no raptor signer yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_signature: Option<Value>,
}

fn default_license() -> String { "MIT".into() }
fn default_api_version() -> u32 { 1 }

fn dec_str(d: rust_decimal::Decimal) -> String { d.normalize().to_string() }

fn canonical_param_value(kind: &str, v: &Value) -> Value {
    match v {
        Value::Bool(b) if kind == "bool" => Value::Bool(*b),
        Value::String(s) if kind == "string" => Value::String(s.clone()),
        Value::Number(n) => n.to_string().parse::<rust_decimal::Decimal>().map_or(v.clone(), |d| Value::String(dec_str(d))),
        Value::String(s) => s.trim().parse::<rust_decimal::Decimal>().map_or(v.clone(), |d| Value::String(dec_str(d))),
        other => other.clone(),
    }
}

/// The manifest as the digest sees it.
fn canonical_manifest(m: &RaptorManifest) -> Value {
    let params: serde_json::Map<String, Value> = m.params.iter().map(|(k, p)| {
        let mut o = serde_json::Map::new();
        o.insert("type".into(), Value::String(p.kind.clone()));
        o.insert("default".into(), canonical_param_value(&p.kind, &p.default));
        o.insert("min".into(), p.min.map_or(Value::Null, |d| Value::String(dec_str(d))));
        o.insert("max".into(), p.max.map_or(Value::Null, |d| Value::String(dec_str(d))));
        o.insert("description".into(), Value::String(p.description.clone()));
        (k.clone(), Value::Object(o))
    }).collect();
    let fields: serde_json::Map<String, Value> = m.fields.iter().map(|(k, f)| {
        (k.clone(), serde_json::json!({ "type": f.kind, "description": f.description }))
    }).collect();
    serde_json::json!({
        "description": m.description,
        "host": m.host,
        "scheme": m.scheme,
        "secret": m.secret.as_ref().map(|s| serde_json::json!({ "name": s.name, "header": s.header, "scheme": s.scheme })),
        "paths": m.paths,
        "poll_secs": { "default": m.poll_secs.default, "min": m.poll_secs.min },
        "daily_request_cap": m.daily_request_cap,
        "max_response_bytes": m.max_response_bytes,
        "fields": fields,
        "params": params,
        "api_version": m.api_version.unwrap_or(1),
    })
}

/// The content digest of a raptor: 64 lowercase hex characters.
pub fn content_digest(manifest: &RaptorManifest, source: &str) -> String {
    use sha2::{Digest, Sha256};
    let doc = serde_json::json!({ "kind": "raptor", "manifest": canonical_manifest(manifest), "source": normalize_source(source) });
    Sha256::digest(canonical_json(&doc).as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

pub use crate::vipers::scripted::bundle::Provenance;

pub fn provenance(manifest: &RaptorManifest, source: &str) -> Provenance {
    match &manifest.origin {
        None => Provenance::Local,
        Some(o) if o.sha256 == content_digest(manifest, source) => Provenance::Imported,
        Some(_) => Provenance::Edited,
    }
}

/// A saved raptor as a bundle.
pub fn export(r: &store::Raptor) -> RaptorBundle {
    let mut manifest = r.manifest.clone();
    let origin = manifest.origin.take();
    let api_version = manifest.api_version.unwrap_or(1);
    let sha256 = content_digest(&manifest, &r.source);
    let unchanged = origin.filter(|o| o.sha256 == sha256);
    RaptorBundle {
        format: FORMAT,
        source: r.source.clone(),
        readme: String::new(),
        license: default_license(),
        publisher: unchanged.as_ref().and_then(|o| o.publisher.clone()),
        version: unchanged.as_ref().and_then(|o| o.version.clone()),
        api_version,
        sha256,
        manifest,
        registry_signature: None,
    }
}

/// What an import would do, or why it cannot.
#[derive(Debug, Clone, Serialize)]
pub struct Checked {
    pub manifest: RaptorManifest,
    pub source: String,
    pub digest: String,
    pub problems: Vec<String>,
}

/// Check a bundle for import under `local_name`. Pure.
pub fn check_import(bundle: &RaptorBundle, local_name: Option<&str>, now: chrono::DateTime<chrono::Utc>) -> Checked {
    let mut problems = Vec::new();
    if bundle.format != FORMAT {
        problems.push(format!("bundle format {} is not one this build reads for raptors ({FORMAT}); a viper bundle goes through Build a Viper", bundle.format));
    }
    let needs = bundle.api_version.max(bundle.manifest.api_version.unwrap_or(1));
    if needs > API_VERSION {
        problems.push(format!("this raptor needs raptor API level {needs}; this DRADIS provides level {API_VERSION}. Update DRADIS to import it"));
    }
    if bundle.registry_signature.is_some() {
        problems.push("this build does not yet accept signed raptor bundles; import the raptor from a plain export".into());
    }
    for (what, v, max) in [("publisher", bundle.publisher.as_deref(), 64), ("version", bundle.version.as_deref(), 64), ("license", Some(bundle.license.as_str()), 32)] {
        if v.is_some_and(|v| v.len() > max) { problems.push(format!("the {what} is over {max} characters")); }
    }
    if bundle.readme.len() > MAX_README_BYTES {
        problems.push(format!("the readme is over {} KB", MAX_README_BYTES / 1024));
    }
    if bundle.source.len() > store::MAX_SOURCE_BYTES {
        problems.push(format!("the script is over {} KB", store::MAX_SOURCE_BYTES / 1024));
    }
    let digest = content_digest(&bundle.manifest, &bundle.source);
    if !bundle.sha256.eq_ignore_ascii_case(&digest) {
        problems.push("the bundle's sha256 does not match its contents; it was changed after export".into());
    }
    let published_name = bundle.manifest.name.clone();
    let mut manifest = bundle.manifest.clone();
    if let Some(n) = local_name { manifest.name = n.to_string(); }
    manifest.origin = Some(Origin {
        source: "file".into(),
        publisher: bundle.publisher.clone(),
        name: published_name,
        version: bundle.version.clone(),
        sha256: digest.clone(),
        imported_at: now,
    });
    let source = normalize_source(&bundle.source);
    if let Err(p) = store::check_for_save(&manifest, &source) { problems.extend(p); }
    Checked { manifest, source, digest, problems }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use super::super::store::tests::OK;

    /// Pins the digest definition. If this changes, every exported raptor
    /// changes identity: bump `FORMAT` and keep the old definition readable.
    /// (Recomputed once before any bundle existed, when the fixture's secret
    /// moved from the retired `LIVETENNIS_API_KEY` to `RAPTOR_LIVETENNIS_KEY`;
    /// the definition itself did not change.)
    const PINNED_DIGEST: &str = "671938679c821bc44f0425b5940c2e248d7add250b889539fbdafd5fe91b59fe";

    #[test]
    fn the_digest_is_pinned_and_ignores_names_origin_and_line_endings() {
        let base = content_digest(&manifest(), OK);
        assert_eq!(base, PINNED_DIGEST, "the raptor digest definition changed");
        let mut m = manifest();
        m.name = "other".into();
        m.display_name = "Mine".into();
        m.origin = Some(Origin { source: "file".into(), publisher: None, name: "x".into(), version: None, sha256: "y".into(), imported_at: chrono::Utc::now() });
        assert_eq!(content_digest(&m, OK), base, "a renamed import is not an edit");
        assert_eq!(content_digest(&manifest(), &OK.replace('\n', "\r\n")), base);
        let mut m = manifest();
        m.host = "other.example.com".into();
        assert_ne!(content_digest(&m, OK), base, "a different host is a different raptor");
        let mut m = manifest();
        m.paths.push("/api/public/v1/*".into());
        assert_ne!(content_digest(&m, OK), base, "a wider allowlist is a new version");
        let mut m = manifest();
        m.daily_request_cap += 1;
        assert_ne!(content_digest(&m, OK), base);
        assert_ne!(content_digest(&manifest(), &OK.replace("num_live", "num_live2")), base);
    }

    fn bundle() -> RaptorBundle {
        let m = manifest();
        RaptorBundle {
            format: FORMAT, sha256: content_digest(&m, OK), manifest: m, source: OK.into(),
            readme: "# Tennis".into(), license: "MIT".into(), publisher: Some("mbordash".into()),
            version: Some("1.0.0".into()), api_version: 1, registry_signature: None,
        }
    }

    #[test]
    fn a_good_bundle_imports_under_a_new_name_and_bad_ones_are_refused() {
        let now = chrono::Utc::now();
        let c = check_import(&bundle(), Some("my_tennis"), now);
        assert!(c.problems.is_empty(), "{:?}", c.problems);
        assert_eq!(c.manifest.name, "my_tennis");
        assert_eq!(c.manifest.origin.as_ref().unwrap().name, "tennis_live");
        assert_eq!(provenance(&c.manifest, &c.source), Provenance::Imported);
        let mut b = bundle();
        b.format = 1;
        assert!(check_import(&b, None, now).problems.iter().any(|p| p.contains("format 1")));
        let mut b = bundle();
        b.source = b.source.replace("num_live", "num_live2");
        assert!(check_import(&b, None, now).problems.iter().any(|p| p.contains("does not match")));
        let mut b = bundle();
        b.registry_signature = Some(serde_json::json!({}));
        assert!(check_import(&b, None, now).problems.iter().any(|p| p.contains("signed raptor")));
        let mut b = bundle();
        b.manifest.secret = Some(super::super::manifest::Secret { name: "KALSHI_PRIVATE_KEY".into(), header: "authorization".into(), scheme: Some("Bearer".into()) });
        b.sha256 = content_digest(&b.manifest, &b.source);
        assert!(check_import(&b, None, now).problems.iter().any(|p| p.contains("not one a raptor may send")), "a bundle naming a venue key is refused at import, not only at install");
        assert!(!check_import(&bundle(), Some("../evil"), now).problems.is_empty());
    }

    #[test]
    fn export_round_trips() {
        let r = store::Raptor { hash: "h".into(), manifest: manifest(), source: OK.into(), ast: std::sync::Arc::new(store::check(&manifest(), OK).unwrap()), saved_at: chrono::Utc::now(), generation: 0 };
        let b = export(&r);
        assert_eq!(b.format, FORMAT);
        let back: RaptorBundle = serde_json::from_slice(&serde_json::to_vec(&b).unwrap()).unwrap();
        assert_eq!(back.sha256, b.sha256);
        assert!(check_import(&back, None, chrono::Utc::now()).problems.is_empty());
    }
}
