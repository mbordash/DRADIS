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

//! [E127] The operator's settings for one scripted raptor, kept apart from
//! its manifest the way a scripted viper's `CustomViperConfig` is kept apart
//! from the script: the manifest is the author's (and is replaced whole by a
//! community update), the settings are the operator's and survive it.
//!
//! Four things are the operator's to set without editing the script:
//!
//! - `paused`: the scheduler skips the raptor and vipers read `()` for it,
//!   as for a raptor that is not there; the script, its state and its
//!   settings stay. Resuming polls at once.
//! - `poll_secs`: the interval in force, between the manifest author's
//!   minimum (and the engine floor) and a day. Left out, the manifest default.
//! - `daily_request_cap`: the operator may only lower the author's cap, as
//!   with a viper's exposure cap (B107); a value above it is refused.
//! - `params`: values over the manifest defaults, checked against the
//!   manifest's type and range when saved and again each time they are read,
//!   so an override a later manifest version no longer declares, or no longer
//!   admits, falls back to the default instead of reaching the script.
//!
//! The settings file lives beside the script (`<name>.settings.json`); the
//! store owns reading and writing it. This module is the pure part: the
//! struct, what is in force, and how a patch is checked and applied.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::manifest::{RaptorManifest, RaptorParamValue, MIN_POLL_SECS};

/// The longest interval the operator may set: a day, as for the manifest.
pub const MAX_POLL_SECS: u64 = 86_400;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RaptorSettings {
    /// No polls while set; vipers read `()`.
    #[serde(default)]
    pub paused: bool,
    /// The interval in force, when not the manifest default.
    #[serde(default)]
    pub poll_secs: Option<u64>,
    /// A lower daily cap than the manifest's, when set.
    #[serde(default)]
    pub daily_request_cap: Option<u32>,
    /// Parameter values over the manifest defaults.
    #[serde(default)]
    pub params: BTreeMap<String, serde_json::Value>,
}

/// What a raptor runs under once its settings are laid over its manifest.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct InForce {
    pub paused: bool,
    pub poll_secs: u64,
    pub daily_request_cap: u32,
    /// Every manifest parameter, the override where one applies.
    pub params: BTreeMap<String, serde_json::Value>,
    /// Overrides that did not apply (unknown to this manifest version, or
    /// outside its type or range), with why; the default was used instead.
    pub ignored: BTreeMap<String, String>,
}

impl RaptorSettings {
    pub fn is_default(&self) -> bool { *self == Self::default() }

    /// The least interval the operator may set under `m`.
    pub fn poll_floor(m: &RaptorManifest) -> u64 { m.poll_secs.min.max(MIN_POLL_SECS) }

    /// The interval in force: the override clamped to the floor and the day,
    /// else the manifest default.
    pub fn poll_secs_in_force(&self, m: &RaptorManifest) -> u64 {
        match self.poll_secs {
            Some(s) => s.clamp(Self::poll_floor(m), MAX_POLL_SECS),
            None => m.poll_interval_secs(),
        }
    }

    /// The daily cap in force: never above the manifest's, never below one.
    pub fn cap_in_force(&self, m: &RaptorManifest) -> u32 {
        match self.daily_request_cap {
            Some(c) => c.clamp(1, m.cap()),
            None => m.cap(),
        }
    }

    /// The parameter values the script reads under `m`: each override that
    /// the manifest declares and admits, else the manifest default. The
    /// second map says which overrides were passed over, and why.
    pub fn resolve_params(&self, m: &RaptorManifest) -> (BTreeMap<String, RaptorParamValue>, BTreeMap<String, String>) {
        let mut out = BTreeMap::new();
        let mut ignored = BTreeMap::new();
        for (k, p) in &m.params {
            let from_default = p.coerce(&p.default).ok();
            let value = match self.params.get(k) {
                Some(v) => match p.coerce(v) {
                    Ok(x) => Some(x),
                    Err(why) => { ignored.insert(k.clone(), why); from_default }
                },
                None => from_default,
            };
            if let Some(v) = value { out.insert(k.clone(), v); }
        }
        for k in self.params.keys() {
            if !m.params.contains_key(k) { ignored.insert(k.clone(), "not a parameter of this version of the raptor".into()); }
        }
        (out, ignored)
    }

    pub fn in_force(&self, m: &RaptorManifest) -> InForce {
        let (params, ignored) = self.resolve_params(m);
        InForce {
            paused: self.paused,
            poll_secs: self.poll_secs_in_force(m),
            daily_request_cap: self.cap_in_force(m),
            params: params.into_iter().map(|(k, v)| (k, param_json(&v))).collect(),
            ignored,
        }
    }

    /// Lay a patch over these settings. A field the patch leaves out keeps
    /// its value; `null` clears `poll_secs` or `daily_request_cap`; `params`
    /// merges key by key with `null` removing a key, so a patch naming one
    /// parameter cannot wipe the others (the viper lesson, B132). Every value
    /// is checked against `m` before anything changes; a refused patch
    /// changes nothing.
    pub fn apply_patch(&self, m: &RaptorManifest, patch: &serde_json::Value) -> Result<RaptorSettings, Vec<String>> {
        let Some(obj) = patch.as_object() else { return Err(vec!["the settings patch must be a JSON object".into()]) };
        let mut next = self.clone();
        let mut problems = Vec::new();
        for (k, v) in obj {
            match k.as_str() {
                "paused" => match v.as_bool() {
                    Some(b) => next.paused = b,
                    None => problems.push("paused must be true or false".into()),
                },
                "poll_secs" => {
                    if v.is_null() { next.poll_secs = None; continue; }
                    match as_u64(v) {
                        Some(s) if s < Self::poll_floor(m) => problems.push(if m.poll_secs.min > MIN_POLL_SECS {
                            format!("poll_secs must be at least {} s: the raptor's author set that floor", Self::poll_floor(m))
                        } else {
                            format!("poll_secs must be at least {MIN_POLL_SECS} s, the engine's floor")
                        }),
                        Some(s) if s > MAX_POLL_SECS => problems.push(format!("poll_secs must be at most {MAX_POLL_SECS} (a day)")),
                        Some(s) => next.poll_secs = Some(s),
                        None => problems.push("poll_secs must be a whole number of seconds, or null for the manifest default".into()),
                    }
                }
                "daily_request_cap" => {
                    if v.is_null() { next.daily_request_cap = None; continue; }
                    match as_u64(v) {
                        Some(0) => problems.push("daily_request_cap must be at least 1".into()),
                        Some(c) if c > m.cap() as u64 => problems.push(format!(
                            "daily_request_cap may not go above the raptor's own cap of {} a day; edit the manifest to raise it", m.cap())),
                        Some(c) => next.daily_request_cap = Some(c as u32),
                        None => problems.push("daily_request_cap must be a whole number, or null for the manifest cap".into()),
                    }
                }
                "params" => match v.as_object() {
                    Some(p) => for (pk, pv) in p {
                        if pv.is_null() { next.params.remove(pk); continue; }
                        match m.params.get(pk) {
                            None => problems.push(format!("'{pk}' is not a parameter of this raptor")),
                            Some(spec) => match spec.coerce(pv) {
                                Ok(_) => { next.params.insert(pk.clone(), pv.clone()); }
                                Err(why) => problems.push(format!("{pk}: {why}")),
                            },
                        }
                    },
                    None => problems.push("params must be an object of name: value".into()),
                },
                other => problems.push(format!("'{other}' is not a raptor setting (paused, poll_secs, daily_request_cap, params)")),
            }
        }
        if problems.is_empty() { Ok(next) } else { Err(problems) }
    }
}

fn as_u64(v: &serde_json::Value) -> Option<u64> {
    match v {
        serde_json::Value::Number(n) => n.as_u64().or_else(|| n.as_f64().filter(|f| f.fract() == 0.0 && *f >= 0.0).map(|f| f as u64)),
        serde_json::Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn param_json(v: &RaptorParamValue) -> serde_json::Value {
    match v {
        RaptorParamValue::Bool(b) => serde_json::Value::Bool(*b),
        RaptorParamValue::Int(n) => serde_json::json!(*n),
        RaptorParamValue::Decimal(d) => serde_json::Value::String(d.normalize().to_string()),
        RaptorParamValue::Str(s) => serde_json::Value::String(s.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use serde_json::json;

    fn with_int_param() -> RaptorManifest {
        let mut m = manifest();
        m.params.insert("depth".into(), serde_json::from_value(json!({ "type": "int", "default": 5, "min": 1, "max": 20 })).unwrap());
        m
    }

    #[test]
    fn defaults_leave_the_manifest_in_force() {
        let m = with_int_param();
        let s = RaptorSettings::default();
        assert!(s.is_default());
        let f = s.in_force(&m);
        assert_eq!((f.paused, f.poll_secs, f.daily_request_cap), (false, 900, 96));
        assert_eq!(f.params["depth"], json!(5));
        assert_eq!(f.params["tour"], json!(""));
        assert!(f.ignored.is_empty());
    }

    #[test]
    fn a_patch_checks_every_field_against_the_manifest_and_changes_nothing_when_refused() {
        let m = with_int_param();
        let s = RaptorSettings::default();
        // The author's floor is 60 s; the engine floor would be 30.
        let e = s.apply_patch(&m, &json!({ "poll_secs": 45 })).unwrap_err();
        assert!(e[0].contains("at least 60"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "poll_secs": 90_000 })).unwrap_err();
        assert!(e[0].contains("at most 86400"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "daily_request_cap": 97 })).unwrap_err();
        assert!(e[0].contains("above the raptor's own cap of 96"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "daily_request_cap": 0 })).unwrap_err();
        assert!(e[0].contains("at least 1"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "params": { "depth": 21 } })).unwrap_err();
        assert!(e[0].contains("depth") && e[0].contains("above the maximum"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "params": { "nope": 1 } })).unwrap_err();
        assert!(e[0].contains("not a parameter"), "{e:?}");
        let e = s.apply_patch(&m, &json!({ "live": true })).unwrap_err();
        assert!(e[0].contains("not a raptor setting"), "{e:?}");
        // One bad field refuses the whole patch: the good one did not land.
        let e = s.apply_patch(&m, &json!({ "paused": true, "poll_secs": 1 })).unwrap_err();
        assert_eq!(e.len(), 1);
        assert_eq!(s, RaptorSettings::default());
    }

    #[test]
    fn a_good_patch_lands_and_params_merge_key_by_key() {
        let m = with_int_param();
        let s = RaptorSettings::default()
            .apply_patch(&m, &json!({ "paused": true, "poll_secs": 120, "daily_request_cap": 50, "params": { "depth": 7, "tour": "atp" } }))
            .unwrap();
        assert_eq!((s.paused, s.poll_secs, s.daily_request_cap), (true, Some(120), Some(50)));
        let f = s.in_force(&m);
        assert_eq!((f.paused, f.poll_secs, f.daily_request_cap), (true, 120, 50));
        assert_eq!((f.params["depth"].clone(), f.params["tour"].clone()), (json!(7), json!("atp")));
        // Naming one parameter leaves the other alone; null removes one.
        let s2 = s.apply_patch(&m, &json!({ "params": { "depth": 3 } })).unwrap();
        assert_eq!((s2.params["depth"].clone(), s2.params["tour"].clone()), (json!(3), json!("atp")));
        let s3 = s2.apply_patch(&m, &json!({ "params": { "tour": null }, "poll_secs": null, "daily_request_cap": null })).unwrap();
        assert!(!s3.params.contains_key("tour"));
        assert_eq!((s3.poll_secs, s3.daily_request_cap), (None, None));
        assert_eq!(s3.in_force(&m).poll_secs, 900);
        // Strings for numbers are accepted, as the page sends them.
        let s4 = s3.apply_patch(&m, &json!({ "poll_secs": "300", "params": { "depth": "9" } })).unwrap();
        assert_eq!((s4.poll_secs, s4.in_force(&m).params["depth"].clone()), (Some(300), json!(9)));
    }

    #[test]
    fn an_override_the_manifest_no_longer_admits_falls_back_to_the_default_and_is_reported() {
        // Saved under a version with `depth` 1..20 and an extra `gone` param;
        // the manifest was then updated: `depth` now tops out at 6, `gone` left.
        let settings: RaptorSettings = serde_json::from_value(json!({ "params": { "depth": 7, "gone": true } })).unwrap();
        let mut m = with_int_param();
        m.params.get_mut("depth").unwrap().max = Some(rust_decimal::Decimal::from(6));
        let f = settings.in_force(&m);
        assert_eq!(f.params["depth"], json!(5), "the default, not the out-of-range override");
        assert!(f.ignored["depth"].contains("above the maximum"));
        assert!(f.ignored["gone"].contains("not a parameter"));
        // The in-force interval and cap clamp a stale file the same way.
        let stale: RaptorSettings = serde_json::from_value(json!({ "poll_secs": 10, "daily_request_cap": 500 })).unwrap();
        assert_eq!((stale.poll_secs_in_force(&m), stale.cap_in_force(&m)), (60, 96));
    }
}
