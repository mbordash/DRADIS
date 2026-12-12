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

//! [E123] The manifest every scripted raptor carries beside its script
//! (`$DRADIS_DATA_DIR/raptors/<name>.json` next to `<name>.rhai`).
//!
//! It is what the engine knows about a raptor without running it, and it is
//! where every rule that touches the network lives: the one host the raptor
//! may call, the paths it may ask for on that host, the secret it may send and
//! as which header, how often it may poll and how many requests a day it may
//! spend, how large an answer it may read, and which fields it publishes. The
//! script supplies only the request to make and how to read the answer.
//!
//! A separate type from the viper manifest on purpose: a viper manifest has no
//! `kind` field and its digest must not change, and an older build that found a
//! raptor file in `vipers/` would list it as a broken viper.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub use crate::vipers::scripted::manifest::{valid_ident, valid_name, Origin};
use crate::vipers::scripted::manifest::RESERVED;

/// Engine floor on the poll interval, whatever a manifest asks for.
pub const MIN_POLL_SECS: u64 = 30;
/// Engine ceiling on a day's requests: one every 30 s around the clock.
pub const MAX_DAILY_CAP: u32 = 2_880;
/// The response cap a manifest gets when it names none.
pub const DEFAULT_RESPONSE_BYTES: usize = 256 * 1024;
/// Engine ceiling on the response cap.
pub const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
/// Hard timeout on one request, connect included.
pub const REQUEST_TIMEOUT_SECS: u64 = 10;
/// At most this many declared fields, paths and params.
pub const MAX_FIELDS: usize = 32;
pub const MAX_PATHS: usize = 16;
pub const MAX_PARAMS: usize = 16;
/// A `string` field is kept to this many characters, so a raptor cannot pump a
/// body through a signal into every script viper's context.
pub const MAX_STRING_FIELD: usize = 64;
/// A string parameter's longest value.
pub const MAX_STRING_PARAM: usize = 256;
/// A path entry's longest form.
pub const MAX_PATH_BYTES: usize = 2048;

/// Output keys the engine writes beside a raptor's fields, so a manifest may
/// not declare them and `parse` may return only `stale` among them.
pub const RESERVED_FIELDS: &[&str] = &["feed_age_secs", "fetched_at", "stale", "status", "healthy"];

/// Field types a raptor may publish.
pub const FIELD_TYPES: &[&str] = &["int", "decimal", "bool", "string"];
/// Parameter types a raptor manifest may declare: the viper set plus `string`,
/// for a tour, a region or a ticker a provider wants in the query.
pub const PARAM_TYPES: &[&str] = &["decimal", "int", "bool", "string"];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RaptorManifest {
    /// `[a-z0-9_]{3,32}`; the file stem, the `ctx.signals.<name>` key and the
    /// key everything else uses.
    pub name: String,
    pub display_name: String,
    #[serde(default)]
    pub description: String,
    /// The one host this raptor may call. A DNS name, lowercase, no port, no
    /// scheme, never an address.
    pub host: String,
    /// Only `https`. Carried in the file so a reader sees the rule.
    #[serde(default = "default_scheme")]
    pub scheme: String,
    /// The secret the engine sends, by name; the script never sees the value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<Secret>,
    /// Paths the script may ask for: exact, or a prefix when the entry ends in
    /// `/*`. Shown to the operator before an import.
    pub paths: Vec<String>,
    pub poll_secs: Poll,
    /// Requests this raptor may spend per UTC day, Fetch-once included.
    pub daily_request_cap: u32,
    /// The most of an answer the engine reads, in bytes, before refusing it.
    #[serde(default = "default_response_bytes")]
    pub max_response_bytes: usize,
    /// The fields `parse` may return and script vipers may read.
    pub fields: BTreeMap<String, Field>,
    #[serde(default)]
    pub params: BTreeMap<String, RaptorParam>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin>,
}

fn default_scheme() -> String { "https".into() }
fn default_response_bytes() -> usize { DEFAULT_RESPONSE_BYTES }

/// Which secret to send and how. The value comes from the Setup secrets file
/// under `name`; `header` is `authorization` (with a `scheme` such as
/// `Bearer`) or a custom `x-...` header carrying the bare value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Secret {
    pub name: String,
    pub header: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheme: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Poll {
    /// Seconds between polls, as saved.
    pub default: u64,
    /// The least the manifest's author considers fair to the provider; the
    /// engine applies its own floor on top.
    #[serde(default)]
    pub min: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Field {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RaptorParam {
    #[serde(rename = "type")]
    pub kind: String,
    pub default: serde_json::Value,
    #[serde(default)]
    pub min: Option<Decimal>,
    #[serde(default)]
    pub max: Option<Decimal>,
    #[serde(default)]
    pub description: String,
}

/// A parameter's value as the script sees it.
#[derive(Debug, Clone, PartialEq)]
pub enum RaptorParamValue {
    Bool(bool),
    Int(i64),
    Decimal(Decimal),
    Str(String),
}

/// Names the raptors API uses as routes of its own.
const ROUTE_NAMES: &[&str] = &["templates", "validate"];

/// Headers a manifest may never name, whatever else it says.
const FORBIDDEN_HEADERS: &[&str] = &["host", "cookie", "transfer-encoding", "connection", "content-type", "content-length", "content-encoding"];

/// Whether a secret name is one a raptor may send. `RAPTOR_<NAME>`, or one of
/// the keys the Setup page's raptor panel manages. Anything else, the venue
/// keys above all, is refused: a community manifest naming `KALSHI_PRIVATE_KEY`
/// against its own host would otherwise send the venue key on its first poll.
pub fn allowed_secret_name(name: &str) -> bool {
    crate::api::setup::is_raptor_secret_key(name) || crate::api::setup::raptor_panel_keys().contains(&name)
}

/// A host name the engine will call: lowercase DNS labels joined by dots, at
/// least two labels, no port, scheme, path, trailing dot or address literal.
pub fn valid_host(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 || host.ends_with('.') || !host.contains('.') { return false; }
    if host.parse::<std::net::IpAddr>().is_ok() { return false; }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 { return false; }
    // A last label that is all digits is an address written as a name.
    if labels.last().is_some_and(|l| l.bytes().all(|b| b.is_ascii_digit())) { return false; }
    labels.iter().all(|l| {
        (1..=63).contains(&l.len())
            && l.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !l.starts_with('-') && !l.ends_with('-')
    })
}

/// Whether a path entry is well formed: absolute, no traversal, no empty
/// segment, no query, fragment or userinfo, printable, bounded. A trailing
/// `/*` marks a prefix entry.
pub fn valid_path_entry(p: &str) -> bool {
    let body = match p.strip_suffix("/*") { Some("") => "/", Some(b) => b, None => p };
    valid_request_path(body)
}

/// Whether a path the script asked for is well formed (the allowlist is a
/// separate check). `%` is refused outright: the URL parser decodes a
/// percent-encoded `..` (`%2e%2e`, `.%2e`) into a real dot segment and walks it
/// off the allowlist, and nothing legitimate needs it, since `Url::set_path`
/// encodes whatever must be encoded.
pub fn valid_request_path(p: &str) -> bool {
    p.starts_with('/')
        && p.len() <= MAX_PATH_BYTES
        && !p.contains("..")
        && !p.contains("//")
        && !p.contains(['?', '#', '@', '\\', ' ', '%'])
        && p.bytes().all(|b| (0x21..0x7f).contains(&b))
}

/// Whether `path` is allowed by the manifest's list: an exact entry, or a
/// prefix entry (`/api/v1/*`) that it extends by a segment or more. `/*`
/// allows every well-formed path on the host.
pub fn path_allowed(paths: &[String], path: &str) -> bool {
    paths.iter().any(|entry| match entry.strip_suffix("/*") {
        Some("") => path.starts_with('/'),
        Some(prefix) => path == prefix || path.starts_with(&format!("{prefix}/")),
        None => entry == path,
    })
}

impl RaptorManifest {
    /// Every problem with the manifest, so the page can show them all at once.
    pub fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        if ROUTE_NAMES.contains(&self.name.as_str()) {
            out.push(format!("name '{}' is reserved by the raptors API", self.name));
        } else if !valid_name(&self.name) {
            out.push(format!("name '{}' must be 3-32 characters of a-z, 0-9 and _, starting with a letter", self.name));
        }
        if self.display_name.trim().is_empty() || self.display_name.len() > 64 {
            out.push("display_name must be 1-64 characters".into());
        }
        if self.scheme != "https" {
            out.push(format!("scheme must be https, not '{}'", self.scheme));
        }
        if !valid_host(&self.host) {
            out.push(format!("host '{}' must be a lowercase DNS name such as api.example.com: no scheme, port, path or address", self.host));
        }
        if let Some(s) = &self.secret {
            if !allowed_secret_name(&s.name) {
                out.push(format!(
                    "secret '{}' is not one a raptor may send: name it RAPTOR_<NAME> (A-Z, 0-9, _) or one of the raptor keys on the Setup page", s.name
                ));
            }
            let h = s.header.as_str();
            if FORBIDDEN_HEADERS.contains(&h) || h != h.to_ascii_lowercase() {
                out.push(format!("secret header '{h}' is not allowed"));
            } else if h == "authorization" {
                match s.scheme.as_deref() {
                    Some(sch) if valid_scheme(sch) => {}
                    Some(sch) => out.push(format!("secret scheme '{sch}' must be 1-16 letters, digits or dashes, such as Bearer")),
                    None => out.push("an authorization header needs a scheme, such as Bearer".into()),
                }
            } else if h.starts_with("x-") {
                if !(3..=42).contains(&h.len()) || !h[2..].bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
                    out.push(format!("secret header '{h}' must be x- followed by 1-40 lowercase letters, digits or dashes"));
                }
                if s.scheme.is_some() {
                    out.push("a custom x- header carries the bare secret; it takes no scheme".into());
                }
            } else {
                out.push(format!("secret header '{h}' must be authorization or an x- header"));
            }
        }
        if self.paths.is_empty() {
            out.push("paths must list at least one path the script may request, such as /api/v1/matches".into());
        }
        if self.paths.len() > MAX_PATHS {
            out.push(format!("at most {MAX_PATHS} paths"));
        }
        for p in &self.paths {
            if !valid_path_entry(p) {
                out.push(format!("path '{p}' must start with /, carry no query, fragment, '..' or '//', and may end in /* for a prefix"));
            }
        }
        if self.poll_secs.default < self.poll_secs.min.max(MIN_POLL_SECS) {
            out.push(format!("poll_secs.default must be at least {} (the engine floor is {MIN_POLL_SECS} s)", self.poll_secs.min.max(MIN_POLL_SECS)));
        }
        if self.poll_secs.default > 86_400 {
            out.push("poll_secs.default must be at most 86400 (a day)".into());
        }
        if self.daily_request_cap == 0 || self.daily_request_cap > MAX_DAILY_CAP {
            out.push(format!("daily_request_cap must be between 1 and {MAX_DAILY_CAP}"));
        }
        if self.max_response_bytes == 0 || self.max_response_bytes > MAX_RESPONSE_BYTES {
            out.push(format!("max_response_bytes must be between 1 and {MAX_RESPONSE_BYTES}"));
        }
        if self.fields.is_empty() {
            out.push("fields must declare at least one field parse() returns".into());
        }
        if self.fields.len() > MAX_FIELDS {
            out.push(format!("at most {MAX_FIELDS} fields"));
        }
        for (k, f) in &self.fields {
            if !valid_ident(k) {
                out.push(format!("field name '{k}' must be 3-32 characters of a-z, 0-9 and _, starting with a letter"));
            } else if RESERVED.contains(&k.as_str()) {
                out.push(format!("field name '{k}' is a reserved word in the script language"));
            } else if RESERVED_FIELDS.contains(&k.as_str()) {
                out.push(format!("field name '{k}' is written by the engine; declare another"));
            }
            if !FIELD_TYPES.contains(&f.kind.as_str()) {
                out.push(format!("field '{k}' type '{}' is not one of {}", f.kind, FIELD_TYPES.join(", ")));
            }
        }
        if self.params.len() > MAX_PARAMS {
            out.push(format!("at most {MAX_PARAMS} params"));
        }
        for (k, p) in &self.params {
            if !valid_ident(k) {
                out.push(format!("param name '{k}' must be 3-32 characters of a-z, 0-9 and _, starting with a letter"));
            } else if RESERVED.contains(&k.as_str()) {
                out.push(format!("param name '{k}' is a reserved word in the script language"));
            }
            if let Err(e) = p.coerce(&p.default) {
                out.push(format!("param '{k}' default: {e}"));
            }
            if let (Some(lo), Some(hi)) = (p.min, p.max) {
                if lo > hi { out.push(format!("param '{k}': min is above max")); }
            }
        }
        out
    }

    /// The poll interval in force: the saved default under the engine floor.
    pub fn poll_interval_secs(&self) -> u64 {
        self.poll_secs.default.max(self.poll_secs.min).max(MIN_POLL_SECS)
    }

    /// The daily cap in force.
    pub fn cap(&self) -> u32 { self.daily_request_cap.clamp(1, MAX_DAILY_CAP) }

    /// The response cap in force.
    pub fn response_cap(&self) -> usize { self.max_response_bytes.clamp(1, MAX_RESPONSE_BYTES) }

    /// The parameter values the script reads: the manifest defaults. (Version
    /// one has no per-raptor operator overrides; the manifest is edited in
    /// place on the Build a Raptor page.)
    pub fn resolve_params(&self) -> BTreeMap<String, RaptorParamValue> {
        self.params.iter().filter_map(|(k, p)| p.coerce(&p.default).ok().map(|v| (k.clone(), v))).collect()
    }
}

fn valid_scheme(s: &str) -> bool {
    (1..=16).contains(&s.len())
        && s.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl RaptorParam {
    /// The value as this parameter's type, inside its range.
    pub fn coerce(&self, v: &serde_json::Value) -> Result<RaptorParamValue, String> {
        let in_range = |d: Decimal| -> Result<(), String> {
            if self.min.is_some_and(|lo| d < lo) { return Err(format!("{d} is below the minimum {}", self.min.unwrap())); }
            if self.max.is_some_and(|hi| d > hi) { return Err(format!("{d} is above the maximum {}", self.max.unwrap())); }
            Ok(())
        };
        let as_decimal = |v: &serde_json::Value| -> Option<Decimal> {
            match v {
                serde_json::Value::Number(n) => n.to_string().parse().ok(),
                serde_json::Value::String(s) => s.trim().parse().ok(),
                _ => None,
            }
        };
        match self.kind.as_str() {
            "bool" => v.as_bool().map(RaptorParamValue::Bool).ok_or_else(|| "expected true or false".into()),
            "int" => {
                let d = as_decimal(v).filter(|d| d.fract().is_zero()).ok_or("expected a whole number")?;
                in_range(d)?;
                i64::try_from(d).map(RaptorParamValue::Int).map_err(|_| "out of range".into())
            }
            "decimal" => {
                let d = as_decimal(v).ok_or("expected a number")?;
                in_range(d)?;
                Ok(RaptorParamValue::Decimal(d))
            }
            "string" => {
                let s = v.as_str().ok_or("expected a string")?;
                if s.len() > MAX_STRING_PARAM { return Err(format!("over {MAX_STRING_PARAM} characters")); }
                if s.chars().any(|c| c.is_control()) { return Err("control characters are not allowed".into()); }
                Ok(RaptorParamValue::Str(s.to_string()))
            }
            other => Err(format!("type '{other}' is not one of {}", PARAM_TYPES.join(", "))),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn manifest() -> RaptorManifest {
        serde_json::from_value(serde_json::json!({
            "name": "tennis_live",
            "display_name": "Tennis Live Score",
            "description": "Live tennis event state.",
            "host": "api.livetennisapi.com",
            "scheme": "https",
            "secret": { "name": "RAPTOR_LIVETENNIS_KEY", "header": "authorization", "scheme": "Bearer" },
            "paths": ["/api/public/v1/matches"],
            "poll_secs": { "default": 900, "min": 60 },
            "daily_request_cap": 96,
            "fields": {
                "num_live": { "type": "int", "description": "live matches in the sample" },
                "break_point": { "type": "bool" },
                "match_label": { "type": "string" }
            },
            "params": { "tour": { "type": "string", "default": "", "description": "atp, wta or blank" } }
        })).unwrap()
    }

    #[test]
    fn a_good_manifest_has_no_problems_and_fills_its_defaults() {
        let m = manifest();
        assert!(m.problems().is_empty(), "{:?}", m.problems());
        assert_eq!(m.max_response_bytes, DEFAULT_RESPONSE_BYTES, "left out means the default cap");
        assert_eq!(m.poll_interval_secs(), 900);
        assert_eq!(m.resolve_params()["tour"], RaptorParamValue::Str(String::new()));
        let v = serde_json::to_value(&m).unwrap();
        assert!(v.get("origin").is_none() && v.get("api_version").is_none());
    }

    #[test]
    fn the_venue_keys_and_other_secrets_are_refused_by_name() {
        for bad in ["KALSHI_PRIVATE_KEY", "POLYMARKET_PRIVATE_KEY", "TELEGRAM_BOT_TOKEN", "DRADIS_ADMIN_HASH", "DRADIS_SESSION_KEY", "LLM_API_KEY", "RAPTOR_", "RAPTOR_lower", "raptor_x"] {
            assert!(!allowed_secret_name(bad), "{bad}");
            let mut m = manifest();
            m.secret = Some(Secret { name: bad.into(), header: "authorization".into(), scheme: Some("Bearer".into()) });
            assert!(m.problems().iter().any(|p| p.contains("not one a raptor may send")), "{bad}: {:?}", m.problems());
        }
        for ok in ["RAPTOR_WEATHER_KEY", "RAPTOR_X1", "RAPTOR_LIVETENNIS_KEY", "ODDS_API_KEY", "ALPACA_API_KEY_ID"] {
            assert!(allowed_secret_name(ok), "{ok}");
        }
    }

    #[test]
    fn the_header_is_an_enum_not_a_string() {
        let with = |header: &str, scheme: Option<&str>| {
            let mut m = manifest();
            m.secret = Some(Secret { name: "RAPTOR_KEY".into(), header: header.into(), scheme: scheme.map(str::to_string) });
            m.problems()
        };
        assert!(with("authorization", Some("Bearer")).is_empty());
        assert!(with("x-api-key", None).is_empty());
        assert!(!with("authorization", None).is_empty(), "authorization needs a scheme");
        assert!(!with("x-api-key", Some("Bearer")).is_empty(), "an x- header takes no scheme");
        for bad in ["Host", "host", "cookie", "content-type", "transfer-encoding", "connection", "x-", "x-Upper", "api-key"] {
            assert!(!with(bad, None).is_empty(), "{bad}");
        }
        assert!(!with("authorization", Some("Bearer token")).is_empty(), "a scheme is one token");
    }

    #[test]
    fn hosts_are_names_never_addresses_and_only_https() {
        for ok in ["api.example.com", "a-b.example.co.uk", "x1.y2.z3"] { assert!(valid_host(ok), "{ok}"); }
        for bad in ["", "localhost", "example", "127.0.0.1", "[::1]", "::1", "169.254.169.254", "1.2.3.4", "api.example.com:443", "https://api.example.com", "api.example.com/", "api.example.com.", "API.example.com", "-a.example.com", "a..example.com", "1.2.3"] {
            assert!(!valid_host(bad), "{bad}");
        }
        let mut m = manifest();
        m.scheme = "http".into();
        assert!(m.problems().iter().any(|p| p.contains("scheme must be https")));
    }

    #[test]
    fn paths_are_absolute_bounded_and_the_allowlist_is_exact_or_prefix() {
        for ok in ["/", "/api/v1/matches", "/api/v1/*", "/*", "/a-b_c.d~e"] { assert!(valid_path_entry(ok), "{ok}"); }
        let mut all = manifest();
        all.paths = vec!["/*".into()];
        assert!(all.problems().is_empty(), "a manifest may allow every path on its host: {:?}", all.problems());
        for bad in ["", "api", "/a/../b", "/a//b", "/a?x=1", "/a#f", "/u@h", "/a b", "/a\\b", "/ü", "/a/%2e%2e/b", "/a%20b", &format!("/{}", "a".repeat(MAX_PATH_BYTES))] {
            assert!(!valid_path_entry(bad), "{bad}");
        }
        assert!(path_allowed(&["/*".to_string()], "/anything/at/all"), "/* allows every path on the host");
        assert!(path_allowed(&["/*".to_string()], "/"));
        let paths = vec!["/api/v1/matches".to_string(), "/api/v2/*".to_string()];
        assert!(path_allowed(&paths, "/api/v1/matches"));
        assert!(!path_allowed(&paths, "/api/v1/matches/1"), "exact means exact");
        assert!(!path_allowed(&paths, "/api/v1/matchesx"));
        assert!(path_allowed(&paths, "/api/v2"));
        assert!(path_allowed(&paths, "/api/v2/anything/here"));
        assert!(!path_allowed(&paths, "/api/v22"), "a prefix extends by a segment, not by characters");
        assert!(!path_allowed(&paths, "/admin"));
    }

    #[test]
    fn budgets_sizes_and_fields_are_bounded() {
        let mut m = manifest();
        m.poll_secs = Poll { default: 10, min: 0 };
        m.daily_request_cap = 0;
        m.max_response_bytes = 2 * 1024 * 1024;
        m.fields.insert("feed_age_secs".into(), Field { kind: "int".into(), description: String::new() });
        m.fields.insert("odd".into(), Field { kind: "float".into(), description: String::new() });
        m.fields.insert("let".into(), Field { kind: "int".into(), description: String::new() });
        m.paths.clear();
        let p = m.problems();
        for want in ["poll_secs.default must be at least 30", "daily_request_cap must be between 1 and 2880", "max_response_bytes must be between", "written by the engine", "not one of int, decimal, bool, string", "reserved word", "paths must list"] {
            assert!(p.iter().any(|x| x.contains(want)), "{want}: {p:?}");
        }
        let mut m = manifest();
        m.poll_secs = Poll { default: 5, min: 0 };
        assert_eq!(m.poll_interval_secs(), MIN_POLL_SECS, "the engine floor applies even to a file on disk");
    }

    #[test]
    fn string_params_are_bounded_and_the_other_kinds_match_the_viper_rules() {
        let p = RaptorParam { kind: "string".into(), default: serde_json::json!("atp"), min: None, max: None, description: String::new() };
        assert_eq!(p.coerce(&serde_json::json!("wta")).unwrap(), RaptorParamValue::Str("wta".into()));
        assert!(p.coerce(&serde_json::json!(5)).is_err());
        assert!(p.coerce(&serde_json::json!("a\nb")).is_err());
        assert!(p.coerce(&serde_json::json!("x".repeat(MAX_STRING_PARAM + 1))).is_err());
        let n = RaptorParam { kind: "int".into(), default: serde_json::json!(5), min: Some(Decimal::ONE), max: Some(Decimal::TEN), description: String::new() };
        assert!(n.coerce(&serde_json::json!(11)).is_err());
        assert_eq!(n.coerce(&serde_json::json!("7")).unwrap(), RaptorParamValue::Int(7));
    }
}
