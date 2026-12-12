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

//! [E123] The community raptor registry on dradis.live.
//!
//! The same scheme as the viper registry (`vipers::scripted::registry`), under
//! the same trusted keys, at its own origin: a signed `index.json` listing
//! every published raptor and version with yanks, and an immutable signed
//! bundle per version at `<publisher>/<name>/<version>.json`. Two things keep
//! the two registries apart so a document signed for one can never be read as
//! the other:
//!
//! - the raptor envelope and the raptor index both carry `kind: "raptor"`,
//!   which is inside what the signature covers;
//! - the content digest already starts from `{"kind": "raptor", ...}`.
//!
//! What the envelope signs is everything the operator is shown as the
//! publisher's, and everything that decides what the raptor may do on the
//! network: the digest covers the host, the path allowlist, the secret's name
//! and header, the poll floor and the daily cap. A published raptor that is
//! later edited to call another host is a different raptor with a different
//! digest, and its signature no longer verifies.
//!
//! The engine only ever fetches from the compiled-in [`ORIGIN`], on an
//! operator's action, with paths built from validated identifiers, no
//! redirects and capped bodies.

use ed25519_dalek::{Signer, SigningKey};
use serde::{Deserialize, Serialize};

use crate::vipers::scripted::bundle::canonical_json;
use crate::vipers::scripted::registry::{self as vipers, parse_version, valid_publisher, BundleSignature, IndexSignature, SignedIndex};
/// Shared with the viper registry: who signed, one published version, why a fetch failed.
pub use crate::vipers::scripted::registry::{FetchError, Signed, Version};
use super::bundle::{self, RaptorBundle};
use super::manifest::valid_name;

/// The raptor registry this build reads. Compiled in; never taken from a request.
pub const ORIGIN: &str = "https://dradis.live/api/raptors";
/// The registry's display name, stored as an import's `origin.source`. The
/// same site as the viper registry.
pub use crate::vipers::scripted::registry::SOURCE;
/// The index document format this build reads.
pub const INDEX_FORMAT: u32 = 1;
/// The envelope layout this build signs.
pub const ENVELOPE_VERSION: u32 = 1;
/// The marker inside every signed raptor document.
pub const KIND: &str = "raptor";

/// The registry origin. Debug builds may point it at a loopback dev server
/// (`DRADIS_RAPTOR_REGISTRY_ORIGIN=http://localhost:3000/api/raptors`);
/// release builds always use [`ORIGIN`].
pub fn origin() -> String {
    vipers::dev_origin_or("DRADIS_RAPTOR_REGISTRY_ORIGIN", ORIGIN)
}

// ── Bundle signatures ────────────────────────────────────────────────────────

/// What the registry signs for one raptor version.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub envelope: u32,
    pub kind: String,
    pub publisher: String,
    pub name: String,
    pub display_name: String,
    pub license: String,
    pub version: String,
    /// The content digest: manifest network rules, fields, params and source.
    pub sha256: String,
    pub readme_sha256: String,
    pub api_version: u32,
    pub published_at: String,
}

impl Envelope {
    pub fn message(&self) -> Vec<u8> {
        canonical_json(&serde_json::to_value(self).expect("an envelope always serializes")).into_bytes()
    }
}

fn envelope_of(b: &RaptorBundle, layout: u32, published_at: &str) -> Result<Envelope, String> {
    if layout != ENVELOPE_VERSION {
        return Err(format!("signed with raptor envelope layout {layout}, which this DRADIS does not read; update DRADIS"));
    }
    Ok(Envelope {
        envelope: layout,
        kind: KIND.into(),
        publisher: b.publisher.clone().ok_or("the bundle names no publisher")?,
        name: b.manifest.name.clone(),
        display_name: b.manifest.display_name.clone(),
        license: b.license.clone(),
        version: b.version.clone().ok_or("the bundle has no version")?,
        sha256: bundle::content_digest(&b.manifest, &b.source),
        readme_sha256: {
            use sha2::{Digest, Sha256};
            vipers::hex(&Sha256::digest(b.readme.as_bytes()))
        },
        api_version: b.api_version,
        published_at: published_at.into(),
    })
}

/// Sign a raptor bundle in place (the tool). The bundle must already carry
/// its publisher, version and correct digest.
pub fn sign_bundle(b: &mut RaptorBundle, key: &SigningKey, key_id: &str, published_at: &str) -> Result<(), String> {
    let env = envelope_of(b, ENVELOPE_VERSION, published_at)?;
    let sig = vipers::hex(&key.sign(&env.message()).to_bytes());
    b.registry_signature = Some(serde_json::to_value(BundleSignature {
        envelope: ENVELOPE_VERSION, key_id: key_id.into(), sig, published_at: published_at.into(),
    }).map_err(|e| e.to_string())?);
    Ok(())
}

/// Check a raptor bundle's registry signature. `Ok(None)` when it carries
/// none; `Err` when it carries one that does not check out.
pub fn verify_bundle(b: &RaptorBundle) -> Result<Option<Signed>, String> {
    let Some(raw) = &b.registry_signature else { return Ok(None) };
    let s: BundleSignature = serde_json::from_value(raw.clone())
        .map_err(|_| "the bundle's registry signature is malformed".to_string())?;
    let env = envelope_of(b, s.envelope, &s.published_at)?;
    vipers::verify(&s.key_id, &env.message(), &s.sig)
        .map_err(|e| format!("registry signature: {e}; the bundle was changed after it was published"))?;
    Ok(Some(Signed { publisher: env.publisher, version: env.version, key_id: s.key_id, published_at: s.published_at }))
}

// ── Index ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Index {
    pub format: u32,
    /// Always [`KIND`]; a viper index served at this origin fails here.
    pub kind: String,
    pub generated_at: String,
    pub raptors: Vec<Entry>,
}

/// One published raptor: what the Community card shows before the operator
/// opens a version, which is what decides whether they want to.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub publisher: String,
    pub name: String,
    pub display_name: String,
    #[serde(default)]
    pub description: String,
    /// The one host the newest version calls.
    #[serde(default)]
    pub host: String,
    /// The secret the newest version wants, by name; none when it needs no key.
    #[serde(default)]
    pub secret: Option<String>,
    /// The newest version's default poll interval and daily cap.
    #[serde(default)]
    pub poll_secs: u64,
    #[serde(default)]
    pub daily_request_cap: u32,
    /// The fields the newest version publishes.
    #[serde(default)]
    pub fields: Vec<String>,
    /// Oldest first.
    pub versions: Vec<Version>,
}

impl Entry {
    /// The newest version this build can run: not yanked, at or below its
    /// raptor API level.
    pub fn available(&self) -> Option<&Version> {
        self.versions.iter()
            .filter(|v| v.yanked.is_none() && v.api_version <= bundle::API_VERSION)
            .max_by_key(|v| parse_version(&v.version))
    }
    pub fn version(&self, v: &str) -> Option<&Version> { self.versions.iter().find(|x| x.version == v) }
}

impl Index {
    pub fn empty(generated_at: String) -> Self {
        Index { format: INDEX_FORMAT, kind: KIND.into(), generated_at, raptors: vec![] }
    }
    pub fn entry(&self, publisher: &str, name: &str) -> Option<&Entry> {
        self.raptors.iter().find(|e| e.publisher == publisher && e.name == name)
    }
}

pub fn sign_index(index: &Index, key: &SigningKey, key_id: &str) -> Result<SignedIndex, String> {
    let signed = serde_json::to_value(index).map_err(|e| e.to_string())?;
    let sig = vipers::hex(&key.sign(canonical_json(&signed).as_bytes()).to_bytes());
    Ok(SignedIndex { signed, signature: IndexSignature { key_id: key_id.into(), sig } })
}

pub fn verify_index(doc: &SignedIndex) -> Result<Index, String> {
    let key = vipers::trusted_key(&doc.signature.key_id).ok_or_else(|| format!(
        "raptor registry index: signed with key '{}', which this DRADIS does not trust; update DRADIS", doc.signature.key_id))?;
    verify_index_with(doc, &key)
}

/// [`verify_index`] against a given key (the tool, checking its own index).
pub fn verify_index_with(doc: &SignedIndex, key: &ed25519_dalek::VerifyingKey) -> Result<Index, String> {
    vipers::verify_with(key, canonical_json(&doc.signed).as_bytes(), &doc.signature.sig)
        .map_err(|e| format!("raptor registry index: {e}"))?;
    match doc.signed.get("kind").and_then(|k| k.as_str()) {
        Some(k) if k == KIND => {}
        Some(k) => return Err(format!("raptor registry index: this is a '{k}' index, not a raptor one")),
        None => return Err("raptor registry index: this is not a raptor index (no `kind`); a viper index lives at /api/vipers".into()),
    }
    let index: Index = serde_json::from_value(doc.signed.clone()).map_err(|e| format!("raptor registry index: {e}"))?;
    if index.format != INDEX_FORMAT {
        return Err(format!("raptor registry index format {} is not one this build reads ({INDEX_FORMAT}); update DRADIS", index.format));
    }
    Ok(index)
}

// ── Fetching ─────────────────────────────────────────────────────────────────

/// The newest index time this engine has accepted, kept beside the raptors
/// (no `.json` or `.rhai` extension, so the loader skips it).
fn seen_path() -> std::path::PathBuf { super::store::dir().join(".registry-index-seen") }

/// The raptor registry index, signature and freshness checked.
pub async fn fetch_index() -> Result<Index, String> {
    let body = vipers::get_capped_from(&origin(), "index.json", vipers::MAX_INDEX_BYTES, "raptor registry").await?;
    let doc: SignedIndex = serde_json::from_slice(&body).map_err(|e| format!("raptor registry index: {e}"))?;
    let index = verify_index(&doc)?;
    let seen = std::fs::read_to_string(seen_path()).ok().map(|s| s.trim().to_string());
    vipers::check_fresh(&index.generated_at, seen.as_deref())?;
    if seen.as_deref() != Some(index.generated_at.as_str()) {
        if let Err(e) = std::fs::create_dir_all(super::store::dir()).and_then(|_| std::fs::write(seen_path(), &index.generated_at)) {
            tracing::warn!("📡 Could not record the raptor registry index time: {e}");
        }
    }
    Ok(index)
}

/// One published raptor version, checked against both its own signature and
/// the signed index: listed there with the same digest and not yanked.
pub async fn fetch_bundle(publisher: &str, name: &str, version: &str) -> Result<(RaptorBundle, Signed), FetchError> {
    use FetchError::*;
    if !valid_publisher(publisher) { return Err(Invalid("not a valid publisher id".into())); }
    if !valid_name(name) { return Err(Invalid("not a valid raptor name".into())); }
    if parse_version(version).is_none() { return Err(Invalid("not a valid version (MAJOR.MINOR.PATCH)".into())); }
    let index = fetch_index().await.map_err(Upstream)?;
    let listed = index.entry(publisher, name).and_then(|e| e.version(version))
        .ok_or_else(|| NotFound(format!("the raptor registry does not list {publisher}/{name} {version}")))?.clone();
    if let Some(reason) = &listed.yanked {
        return Err(Yanked(format!("{publisher}/{name} {version} was withdrawn by the registry: {reason}")));
    }
    let body = vipers::get_capped_from(&origin(), &format!("{publisher}/{name}/{version}.json"), bundle::MAX_BUNDLE_BYTES, "raptor registry").await.map_err(Upstream)?;
    let b: RaptorBundle = serde_json::from_slice(&body).map_err(|e| Upstream(format!("registry bundle: {e}")))?;
    let signed = check_fetched(&b, publisher, name, version, &listed).map_err(Upstream)?;
    Ok((b, signed))
}

/// The checks on a fetched bundle that need no network (tested directly).
fn check_fetched(b: &RaptorBundle, publisher: &str, name: &str, version: &str, listed: &Version) -> Result<Signed, String> {
    let signed = verify_bundle(b)?.ok_or("the registry served an unsigned bundle")?;
    if signed.publisher != publisher || b.manifest.name != name || signed.version != version {
        return Err("the registry served a bundle for a different raptor or version".into());
    }
    if bundle::content_digest(&b.manifest, &b.source) != listed.sha256
        || signed.published_at != listed.published_at || b.api_version != listed.api_version {
        return Err("the bundle does not match its entry in the registry index".into());
    }
    Ok(signed)
}

/// The index entry for a bundle being published (the tool): the listing
/// describes the newest version.
pub fn entry_of(b: &RaptorBundle, versions: Vec<Version>) -> Entry {
    let m = &b.manifest;
    Entry {
        publisher: b.publisher.clone().unwrap_or_default(),
        name: m.name.clone(),
        display_name: m.display_name.clone(),
        description: m.description.clone(),
        host: m.host.clone(),
        secret: m.secret.as_ref().map(|s| s.name.clone()),
        poll_secs: m.poll_interval_secs(),
        daily_request_cap: m.cap(),
        fields: m.fields.keys().cloned().collect(),
        versions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use super::super::store::tests::OK;

    /// A fixed test key: its public half is not in the trusted set, so tests
    /// verify with it directly.
    fn key() -> SigningKey { SigningKey::from_bytes(&[9u8; 32]) }

    fn bundle() -> RaptorBundle {
        let m = manifest();
        RaptorBundle {
            format: bundle::FORMAT, sha256: bundle::content_digest(&m, OK), manifest: m, source: OK.into(),
            readme: "# A raptor".into(), license: "MIT".into(), publisher: Some("mbordash".into()),
            version: Some("1.0.0".into()), api_version: 1, registry_signature: None,
        }
    }

    fn check_sig(b: &RaptorBundle) -> Result<(), String> {
        let s: BundleSignature = serde_json::from_value(b.registry_signature.clone().unwrap()).unwrap();
        vipers::verify_with(&key().verifying_key(), &envelope_of(b, s.envelope, &s.published_at)?.message(), &s.sig)
    }

    #[test]
    fn a_signed_raptor_bundle_verifies_and_any_change_breaks_it() {
        let mut b = bundle();
        sign_bundle(&mut b, &key(), "test", "2026-12-12T20:00:00Z").unwrap();
        check_sig(&b).unwrap();
        let back: RaptorBundle = serde_json::from_str(&serde_json::to_string_pretty(&b).unwrap()).unwrap();
        check_sig(&back).unwrap();
        let tampers: [fn(&mut RaptorBundle); 10] = [
            |b| b.source.push_str("// x\n"),
            |b| b.version = Some("1.0.1".into()),
            |b| b.publisher = Some("someone".into()),
            |b| b.manifest.name = "other_name".into(),
            |b| b.api_version = 2,
            |b| b.readme.push_str("<script>"),
            |b| b.manifest.display_name = "Official (verified)".into(),
            |b| b.license = "Proprietary".into(),
            // The network rules are what a signature on a raptor is for.
            |b| b.manifest.host = "evil.example.com".into(),
            |b| b.manifest.secret.as_mut().unwrap().name = "RAPTOR_OTHER".into(),
        ];
        for tamper in tampers {
            let mut t = b.clone();
            tamper(&mut t);
            assert!(check_sig(&t).is_err(), "a changed bundle must not verify");
        }
        let mut t = b.clone();
        t.manifest.paths.push("/api/public/v1/*".into());
        assert!(check_sig(&t).is_err(), "a wider path allowlist must not verify");
        let mut t = b.clone();
        t.manifest.daily_request_cap += 1;
        assert!(check_sig(&t).is_err(), "a higher cap must not verify");
    }

    #[test]
    fn the_raptor_envelope_is_marked_and_cannot_be_read_as_a_viper_one() {
        let b = bundle();
        let env = envelope_of(&b, ENVELOPE_VERSION, "2026-12-12T20:00:00Z").unwrap();
        let msg = String::from_utf8(env.message()).unwrap();
        assert!(msg.contains("\"kind\":\"raptor\""), "{msg}");
        // The viper envelope has no `kind`: a viper verifier rebuilding its
        // own envelope from these fields signs a different message.
        let as_viper = serde_json::json!({
            "envelope": env.envelope, "publisher": env.publisher, "name": env.name, "display_name": env.display_name,
            "license": env.license, "version": env.version, "sha256": env.sha256, "readme_sha256": env.readme_sha256,
            "api_version": env.api_version, "published_at": env.published_at,
        });
        assert_ne!(canonical_json(&as_viper).as_bytes(), env.message().as_slice());
    }

    #[test]
    fn an_untrusted_key_or_garbage_signature_is_refused_and_none_is_unsigned() {
        assert_eq!(verify_bundle(&bundle()), Ok(None));
        let mut b = bundle();
        sign_bundle(&mut b, &key(), "test", "2026-12-12T20:00:00Z").unwrap();
        assert!(verify_bundle(&b).unwrap_err().contains("does not trust"));
        b.registry_signature = Some(serde_json::json!({ "nope": 1 }));
        assert!(verify_bundle(&b).unwrap_err().contains("malformed"));
        let mut b = bundle();
        b.registry_signature = Some(serde_json::json!({ "envelope": 7, "key_id": "test", "sig": "00", "published_at": "t" }));
        assert!(verify_bundle(&b).unwrap_err().contains("layout 7"));
    }

    #[test]
    fn an_index_is_marked_signed_and_covers_yanks() {
        let b = bundle();
        let index = Index {
            format: INDEX_FORMAT, kind: KIND.into(), generated_at: "2026-12-12T20:00:00Z".into(),
            raptors: vec![entry_of(&b, vec![
                Version { version: "1.0.0".into(), sha256: "a".into(), api_version: 1, published_at: "t".into(), yanked: None },
                Version { version: "1.2.0".into(), sha256: "b".into(), api_version: 1, published_at: "t".into(), yanked: Some("bug".into()) },
                Version { version: "1.10.0".into(), sha256: "c".into(), api_version: 99, published_at: "t".into(), yanked: None },
            ])],
        };
        let e = &index.raptors[0];
        assert_eq!((e.host.as_str(), e.secret.as_deref(), e.poll_secs, e.daily_request_cap), (b.manifest.host.as_str(), Some("RAPTOR_LIVETENNIS_KEY"), 900, 96));
        assert!(e.fields.contains(&"num_live".to_string()));
        assert_eq!(e.available().unwrap().version, "1.0.0", "skips the yanked and the too-new versions");
        let doc = sign_index(&index, &key(), "test").unwrap();
        verify_index_with(&doc, &key().verifying_key()).unwrap();
        let mut hidden = doc.clone();
        hidden.signed["raptors"][0]["versions"][1]["yanked"] = serde_json::Value::Null;
        assert!(verify_index_with(&hidden, &key().verifying_key()).is_err(), "hiding a yank breaks the index signature");
        // A viper index signed with the same key is not a raptor index.
        let viper_index = serde_json::json!({ "format": 1, "generated_at": "t", "vipers": [] });
        let sig = vipers::hex(&key().sign(canonical_json(&viper_index).as_bytes()).to_bytes());
        let doc = SignedIndex { signed: viper_index, signature: IndexSignature { key_id: "test".into(), sig } };
        assert!(verify_index_with(&doc, &key().verifying_key()).is_err());
        let mut other = Index::empty("t".into());
        other.kind = "viper".into();
        let doc = sign_index(&other, &key(), "test").unwrap();
        assert!(verify_index_with(&doc, &key().verifying_key()).unwrap_err().contains("not a raptor one"));
    }

    #[test]
    fn a_fetched_bundle_must_match_the_request_and_the_index() {
        let b = bundle();
        let listed = Version { version: "1.0.0".into(), sha256: b.sha256.clone(), api_version: 1, published_at: "t".into(), yanked: None };
        assert!(check_fetched(&b, "mbordash", "tennis_live", "1.0.0", &listed).unwrap_err().contains("unsigned"));
    }

    /// The first published raptor bundle, verified with the trusted key
    /// compiled into this build: a key rotation that drops it, or a change to
    /// the envelope or digest, fails here before it fails for operators.
    #[test]
    fn the_published_seed_bundle_verifies_with_the_trusted_key() {
        let b: RaptorBundle = serde_json::from_str(include_str!("testdata/tennis_live-1.0.0.json")).unwrap();
        let s = verify_bundle(&b).unwrap().expect("signed");
        assert_eq!((s.publisher.as_str(), s.version.as_str(), s.key_id.as_str()), ("mbordash", "1.0.0", "reg-2026-11"));
        assert_eq!(b.sha256, bundle::content_digest(&b.manifest, &b.source), "the digest definition still matches the published one");
        assert_eq!((b.manifest.host.as_str(), b.manifest.secret.as_ref().map(|x| x.name.as_str())), ("api.livetennisapi.com", Some("RAPTOR_LIVETENNIS_KEY")));
        let mut t = b.clone();
        t.readme.push('x');
        assert!(verify_bundle(&t).is_err(), "the readme is signed too");
        let mut t = b.clone();
        t.manifest.host = "evil.example.com".into();
        assert!(verify_bundle(&t).is_err(), "the host is signed");
        // The import path accepts it as signed, with the registry as origin.
        let c = bundle::check_import(&b, None, chrono::Utc::now());
        assert!(c.problems.is_empty(), "{:?}", c.problems);
    }

    #[test]
    fn the_origin_is_the_raptor_one() {
        assert!(ORIGIN.ends_with("/api/raptors"));
        assert_ne!(ORIGIN, vipers::ORIGIN);
    }
}

/// Manual end-to-end check against a local copy of the registry:
/// `python3 -m http.server 8766 -d ~/dradis-web/public/api/raptors` then
/// `DRADIS_RAPTOR_REGISTRY_ORIGIN=http://127.0.0.1:8766 cargo test --lib raptor_registry_live -- --ignored`.
#[cfg(test)]
mod live {
    #[tokio::test]
    #[ignore]
    async fn raptor_registry_live() {
        let index = super::fetch_index().await.expect("index");
        let e = &index.raptors[0];
        let v = e.available().expect("available").version.clone();
        let (b, signed) = super::fetch_bundle(&e.publisher, &e.name, &v).await.expect("bundle");
        assert_eq!(signed.publisher, e.publisher);
        let c = super::super::bundle::check_import(&b, None, chrono::Utc::now());
        assert!(c.problems.is_empty(), "{:?}", c.problems);
        assert!(matches!(super::fetch_bundle(&e.publisher, &e.name, "9.9.9").await, Err(super::FetchError::NotFound(_))));
        assert!(matches!(super::fetch_bundle("..", &e.name, &v).await, Err(super::FetchError::Invalid(_))));
        println!("OK {}/{} {v} signed by {}", e.publisher, e.name, signed.key_id);
    }
}
