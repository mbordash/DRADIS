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

//! Setup & credentials management API — the "prosumer" onboarding chapter.
//!
//! Lets the Control Tower configure venue credentials (intl wallet / US API keys),
//! Raptor signal-source keys (Alpaca, The Odds API), shared integrations
//! (Telegram, LLM advisor), and an admin password — without SSH access to the
//! server or editing config files.
//!
//! ## Panels
//! `MANAGED_KEYS` tags every credential with the Setup panel that owns it.
//! Venue keys are blocking (no key ⇒ no trading); Raptor keys are additive
//! (no key ⇒ that Raptor idles on a neutral snapshot), which is why they are a
//! separate panel rather than more rows in the venue card — first boot must not
//! present them as though they gate trading. `RAPTOR_SOURCES` drives that panel
//! and is the extension point for contributed Raptors: registering one there
//! surfaces its key in the Control Tower with no front-end change.
//!
//! ## Storage model
//! Secrets are persisted to `$DRADIS_DATA_DIR/secrets.env` (default `./data/`),
//! NOT the container `.env`: Docker injects `--env-file` values at *create* time,
//! so writes to `/.env` inside a container are ephemeral and never re-read. The
//! data dir is expected to be a mounted volume (it already holds the SQLite DBs
//! in production deployments), so the secrets file survives container recreation.
//!
//! `load_secrets_file()` is called from `main.rs` immediately after
//! `dotenv::dotenv()` and OVERRIDES process env — the UI-managed value always
//! wins over a stale baked-in container value.
//!
//! ## Applying changes
//! Venue clients authenticate once at boot, so credential changes apply via
//! `POST /api/setup/restart` (graceful exit → Docker `restart: always` respawns
//! the container → boot path re-reads the secrets file).
//!
//! ## Admin auth
//! - Password hash: argon2id, stored as `DRADIS_ADMIN_HASH` in the secrets file.
//! - Sessions: HMAC-SHA256 bearer tokens (`exp.hex(hmac(key, exp))`), signed with
//!   `DRADIS_SESSION_KEY` (generated on first login, persisted so restarts don't
//!   invalidate sessions). 24h expiry.
//! - First-boot wizard: while no admin hash is set, setup routes are open so the
//!   AMI first-boot flow can enter credentials + create the password. Every
//!   status response advertises `admin_set` so the UI forces password creation.
//! - These routes are nested inside the protected router in `server.rs`, so the
//!   existing `X-API-Key` and read-only demo gates also apply.

use axum::{
    extract::Request,
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use tracing::{info, warn};

type HmacSha256 = Hmac<Sha256>;

/// Session token lifetime (seconds).
const SESSION_TTL_SECS: i64 = 24 * 3600;

/// Internal keys — persisted in the secrets file but never listed, returned,
/// or settable through the credentials endpoints. (Referenced by tests as a
/// whitelist-safety check.)
#[allow(dead_code)]
const INTERNAL_KEYS: &[&str] = &["DRADIS_ADMIN_HASH", "DRADIS_SESSION_KEY"];

/// UI-manageable credential whitelist: (env key, label, venue scope, panel).
///
/// Scope: "intl" | "us" | "kalshi" | "shared" — the UI shows only the scopes
/// relevant to the running build (see `GET /api/setup/status`). A venue-scoped
/// key MUST match the string `build_venue()` returns for that venue, or the
/// card silently never renders.
///
/// Panel: which Setup-view section the key belongs to — "venue" (core trading
/// credentials, blocking: no key means no trading), "raptor" (signal-source
/// credentials, additive: no key means that Raptor idles and publishes a
/// neutral snapshot) or "integration" (notifications, LLM advisor). The split
/// matters because the two kinds fail differently, so first boot must not ask
/// for Raptor keys as though they were required to trade.
/// `(key, label, scope, panel, kind)`.
///
/// `kind` tells the Setup panel what control to draw: "text" for a credential,
/// "bool" for a true/false switch, "bool01" for one that persists 1/0, and
/// "setting" for a plain, non-secret value shown in full (a visible text box). Without
/// it every key rendered as a free-text box, so a yes/no setting like
/// ENABLE_LLM_ADVISOR made the operator type the word "true" — and its label
/// had to carry "(true/false)" to explain what to type.
const MANAGED_KEYS: &[(&str, &str, &str, &str, &str)] = &[
    ("POLYMARKET_PRIVATE_KEY",   "Polymarket wallet private key", "intl",   "venue", "text"),
    ("POLYGON_RPC_URL",          "Polygon RPC endpoint",          "intl",   "venue", "text"),
    ("POLYMARKET_US_KEY_ID",     "Polymarket US API key ID",      "us",     "venue", "text"),
    ("POLYMARKET_US_SECRET_KEY", "Polymarket US secret key",      "us",     "venue", "text"),
    ("KALSHI_API_KEY_ID",        "Kalshi API key ID",             "kalshi", "venue", "text"),
    ("KALSHI_PRIVATE_KEY",       "Kalshi RSA private key (PEM)",  "kalshi", "venue", "text"),
    // Not a secret, but it decides which Kalshi you are talking to, and getting
    // it wrong presents as an authentication failure rather than as a wrong
    // environment: a production key sent to the demo API returns
    // "authentication_error / NOT_FOUND". Managed so it is visible and
    // changeable from Setup instead of living only in .env.
    ("KALSHI_DEMO",              "Use the Kalshi demo environment", "kalshi", "venue", "bool01"),
    ("ALPACA_API_KEY_ID",        "Alpaca API key ID",             "shared", "raptor", "text"),
    ("ALPACA_API_SECRET_KEY",    "Alpaca API secret key",         "shared", "raptor", "text"),
    ("ODDS_API_KEY",             "The Odds API key",              "shared", "raptor", "text"),
    ("TELEGRAM_BOT_TOKEN",       "Telegram bot token",            "shared", "integration", "text"),
    ("TELEGRAM_CHAT_ID",         "Telegram chat ID",              "shared", "integration", "text"),
    ("LLM_PROVIDER",             "LLM provider (ollama | openai | anthropic)", "shared", "integration", "text"),
    ("OLLAMA_URL",               "Ollama URL (local or remote)",  "shared", "integration", "text"),
    ("OLLAMA_MODEL",             "Ollama model",                  "shared", "integration", "text"),
    ("LLM_API_BASE",             "Hosted LLM API base URL",       "shared", "integration", "text"),
    // Not a credential, but it decides whether the advisor runs at all. Left
    // out of the UI, an operator could configure a provider, press Test, see
    // "Connection OK", and then wait indefinitely for recommendations that were
    // never going to come — which is exactly what happened on 2026-08-23.
    ("ENABLE_LLM_ADVISOR",       "Run the LLM Advisor", "shared", "integration", "bool"),
    ("LLM_API_KEY",              "Hosted LLM API key",            "shared", "integration", "text"),
    ("LLM_MODEL",                "Hosted LLM model",              "shared", "integration", "text"),
    // [E97] Not a credential: whether the engine checks the community registry
    // every six hours for new versions and withdrawals of imported vipers. On
    // unless set to false; read at each check, so no restart is needed.
    ("COMMUNITY_UPDATE_CHECK",   "Check dradis.live every six hours for viper and DRADIS updates: an anonymous GET of the signed registry index, the only call DRADIS makes on its own (on unless turned off)", "shared", "integration", "bool"),
    // [E102] Not a credential: the crypto underlyings the rotation flies, one
    // squadron each (`btc,eth,sol`; the first is the primary one). Read at
    // startup, so a change asks for a restart. Squadrons for new underlyings
    // start held: nothing opens there until the operator arms them.
    ("TRADE_COINS",              "Coins to trade (btc, eth, sol, xrp, doge; the first is your main coin)", "shared", "venue", "setting"),
];

/// [E123] `RAPTOR_<NAME>`, the namespace a scripted raptor's manifest may name
/// as its secret: 1-48 characters of A-Z, 0-9 and `_` after the prefix.
pub fn is_raptor_secret_key(key: &str) -> bool {
    key.strip_prefix("RAPTOR_").is_some_and(|rest| {
        (1..=48).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    })
}

/// [E123] The credential keys of the Setup raptor panel: the only managed
/// keys a scripted raptor's manifest may name as its secret, beside its own
/// `RAPTOR_*` namespace. Derived from the table above so the two never drift.
pub fn raptor_panel_keys() -> Vec<&'static str> {
    MANAGED_KEYS.iter()
        .filter(|(_, _, _, panel, kind)| *panel == "raptor" && *kind == "text")
        .map(|(k, _, _, _, _)| *k)
        .collect()
}

/// Managed keys the engine reads from the process environment each time it
/// needs them, so a save (which sets the process env) applies without a
/// restart. Asking for one anyway would have an operator restart a live
/// engine, and cancel its resting quotes, for nothing.
const LIVE_KEYS: &[&str] = &["COMMUNITY_UPDATE_CHECK"];

/// Whether a set of changes (`KEY` or `KEY (removed)`) needs a restart.
fn needs_restart(changed: &[String]) -> bool {
    changed.iter().any(|c| {
        let key = c.split(' ').next().unwrap_or(c);
        // [E123] A scripted raptor reads its secret from the environment at
        // every poll, so a RAPTOR_ save applies at the next poll.
        !LIVE_KEYS.contains(&key) && !is_raptor_secret_key(key)
    })
}

/// Raptor signal sources rendered as cards in the Setup view's Raptor panel.
///
/// This table is the extension point for new Raptors: adding one here (plus any
/// credential rows in `MANAGED_KEYS` with panel `"raptor"`) makes it appear in
/// the Control Tower with no front-end change. A contributor adding a Raptor
/// therefore never has to touch the React code to make their key configurable.
///
/// `tier` describes how much the *signal* matters, not whether it is currently
/// satisfied:
///   - "required"    — DRADIS depends on this feed to trade at all.
///   - "recommended" — materially improves signal quality where it applies.
///   - "optional"    — observe-only or narrow; safe to leave unconfigured.
///
/// Raptors backed by public endpoints carry no keys at all; they still appear
/// so the panel is a complete inventory of the recon layer, with an empty
/// `keys` list signalling "nothing to configure".
struct RaptorSource {
    /// Where the feed is unavailable, and what happens instead.
    ///
    /// Binance geo-blocks US IPs with HTTP 451, which matters more than it
    /// sounds: a Kalshi or Polymarket US customer is a US person by definition
    /// and will deploy in a US region, so for two of the three venues the block
    /// is the default case rather than an edge case. The affected raptors fail
    /// over to OKX automatically — this note exists so an operator seeing
    /// "Binance" on the card does not assume the feed is dead.
    region_note: Option<&'static str>,
    /// Stable identifier, also the React key for the card.
    id: &'static str,
    /// Display name, e.g. "Tide Raptor".
    name: &'static str,
    /// Upstream data source, shown under the name.
    source: &'static str,
    /// What the Raptor contributes, in one line.
    blurb: &'static str,
    tier: &'static str,
    /// Env keys this Raptor reads; empty ⇒ no credentials required.
    keys: &'static [&'static str],
    /// `POST /api/setup/test` kind that validates `keys`, when one exists.
    test_kind: Option<&'static str>,
    /// Where the operator generates the key, when it comes from a third party.
    /// `None` for Raptors on public endpoints, which need no account at all —
    /// so the UI only offers a link where there is actually something to sign
    /// up for, rather than sending people to a vendor page pointlessly.
    signup_url: Option<&'static str>,
    /// `DynamicConfig` field holding this Raptor's poll cadence, when it has
    /// one. Naming the field here rather than in the front end is what lets the
    /// Setup card render a cadence control for a contributed Raptor without any
    /// React change — the same reason `keys` lives here.
    poll_field: Option<&'static str>,
    /// Free-tier request allowance as `(requests, period)`, where period is
    /// "day" or "month". The card multiplies the chosen cadence out against
    /// this so an operator can see *before* saving whether a faster poll needs
    /// a paid plan — the question that makes cadence worth exposing at all.
    free_quota: Option<(i64, &'static str)>,
    /// Free-text `DynamicConfig` keys selecting WHAT this Raptor watches — the
    /// sport, region or tour handed to the provider. Rendered as text inputs
    /// carrying the schema's own description, which is where the "not
    /// validated" warning lives: these values pass through to the upstream API
    /// verbatim and DRADIS cannot check them.
    selector_fields: &'static [&'static str],
    /// Config-schema group holding this Raptor's remaining `DynamicConfig` knobs,
    /// rendered in the panel behind a per-Raptor expander.
    ///
    /// `poll_field` and `selector_fields` already surface a cadence and a
    /// what-to-watch selector; everything else a Raptor tunes had nowhere to go, so
    /// the sports ledger's five settings were briefly filed under "Global" and read
    /// as engine-wide switches next to ghost mode and fee rates. Naming the group
    /// here keeps a Raptor's credential and its tuning on one card, and keeps the
    /// panel contributable: a new Raptor with settings needs no React change.
    ///
    /// The expander omits `poll_field` and `selector_fields`, which the card renders
    /// with their own controls, so a key belonging to both appears once.
    settings_group: Option<&'static str>,
}

const RAPTOR_SOURCES: &[RaptorSource] = &[
    RaptorSource {
        id: "price", name: "Price Raptor", source: "Binance spot (public)",
        blurb: "Oracle price, velocity, acceleration and drift — the core signal every Viper reads.",
        tier: "required", keys: &[], test_kind: None, signup_url: None,
        poll_field: None, free_quota: None, selector_fields: &[], settings_group: None,
        region_note: Some("Binance is geo-blocked from US IPs (HTTP 451). This feed rotates automatically to Binance's open data mirror, which is unrestricted — no action needed."),
    },
    RaptorSource {
        id: "funding", name: "Funding Raptor", source: "Binance perpetuals, OKX fallback (public)",
        blurb: "Perp funding rates; the Basis Viper uses them to confirm retail skew.",
        tier: "required", keys: &[], test_kind: None, signup_url: None,
        poll_field: None, free_quota: None, selector_fields: &[], settings_group: None,
        region_note: Some("Binance is geo-blocked from US IPs (HTTP 451). This feed fails over to OKX automatically, which serves the same signal and is reachable from the US — no action needed."),
    },
    RaptorSource {
        id: "derivatives", name: "Derivatives Raptor", source: "Binance derivatives, OKX fallback (public)",
        blurb: "Open interest and CVD ratio, fused as features by GBoost and Convergence.",
        tier: "required", keys: &[], test_kind: None, signup_url: None,
        poll_field: None, free_quota: None, selector_fields: &[], settings_group: None,
        region_note: Some("Binance is geo-blocked from US IPs (HTTP 451). This feed fails over to OKX automatically, which serves the same signal and is reachable from the US — no action needed."),
    },
    RaptorSource {
        id: "tide", name: "Tide Raptor", source: "Alpaca IEX",
        blurb: "ETF premium \"institutional pulse\" (BTC only, US market hours). Shares one IEX connection with Horizon. Alpaca's free tier is sufficient — the feed is real-time IEX, not delayed.",
        tier: "recommended", keys: &["ALPACA_API_KEY_ID", "ALPACA_API_SECRET_KEY"],
        test_kind: Some("alpaca"), signup_url: Some("https://alpaca.markets"),
        poll_field: None, free_quota: None, selector_fields: &[], settings_group: None,
        region_note: None,
    },
    RaptorSource {
        id: "horizon", name: "Horizon Raptor", source: "Alpaca IEX (shared connection)",
        blurb: "TradFi macro velocity from SPY/QQQ/UVXY plus a VIX proxy (BTC only). Uses the same Alpaca keys as Tide — configure them once.",
        tier: "recommended", keys: &["ALPACA_API_KEY_ID", "ALPACA_API_SECRET_KEY"],
        test_kind: Some("alpaca"), signup_url: Some("https://alpaca.markets"),
        poll_field: None, free_quota: None, selector_fields: &[], settings_group: None,
        region_note: None,
    },
    RaptorSource {
        id: "sports", name: "Sports Raptor", source: "The Odds API",
        blurb: "Matches every Polymarket International sports moneyline to a bookmaker event and records the vig-free cross-book consensus against Polymarket's own price, keyed by outcome token. Recording only — no Viper trades on it yet, and on Kalshi and Polymarket US it reports telemetry but feeds no strategy, because discovery and prices come from Polymarket. Snapshots are taken at fixed offsets before each kick-off and budgeted against the key's own quota, so it runs on the free 500-request tier as well as a paid one.",
        tier: "optional", keys: &["ODDS_API_KEY"],
        test_kind: Some("odds"), signup_url: Some("https://the-odds-api.com"),
        poll_field: None, free_quota: Some((500, "month")),
        selector_fields: &["sports_odds_regions"],
        settings_group: Some("Sports Raptor"),
        region_note: None,
    },
];

// ─── Secrets file I/O ────────────────────────────────────────────────────────

/// Path of the UI-managed secrets file: `$DRADIS_DATA_DIR/secrets.env`.
pub fn secrets_path() -> PathBuf {
    let dir = std::env::var("DRADIS_DATA_DIR").unwrap_or_else(|_| "./data".to_string());
    PathBuf::from(dir).join("secrets.env")
}

/// Path of the venue selection file: `$DRADIS_DATA_DIR/venue`.
///
/// The AMI image carries one binary per venue and `deploy/entrypoint.sh` execs
/// the one named here, so this file — not an env var — is what a venue switch
/// has to change. It lives in the data volume precisely so it survives the
/// container restart that applies the switch.
pub fn venue_path() -> PathBuf {
    let dir = std::env::var("DRADIS_DATA_DIR").unwrap_or_else(|_| "./data".to_string());
    PathBuf::from(dir).join("venue")
}

/// Has the operator explicitly chosen a venue, or is the engine merely running
/// on its fallback?
///
/// The distinction matters because the risk gate stamps its jurisdiction
/// acknowledgment with the running venue and that record is write-once. Booting
/// a US buyer into a seeded International default made them file a permanent
/// acknowledgment against a venue the same screen told them they may not use.
/// The venue file is now written only on a real choice, so its absence is the
/// signal to ask first.
fn venue_selected() -> bool {
    venue_selected_at(&venue_path())
}

/// Path-taking half of [`venue_selected`], so it can be tested without touching
/// `DRADIS_DATA_DIR`. That variable is process-global and the test harness runs
/// threads in parallel: a test that sets it — or worse, removes the directory it
/// points at — breaks whatever else is reading it at that moment.
fn venue_selected_at(path: &std::path::Path) -> bool {
    std::fs::read_to_string(path)
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false)
}

/// Directory holding the per-venue binaries in a multi-venue image.
fn bin_dir() -> PathBuf {
    PathBuf::from(std::env::var("DRADIS_BIN_DIR").unwrap_or_else(|_| "/app/bin".to_string()))
}

/// Venues this image can actually run, discovered from the baked binaries.
///
/// Empty means single-venue: a dev build, or the production image built with
/// the default `DRADIS_VENUES`. The UI hides the venue switcher in that case
/// rather than offering a choice that cannot be honored.
fn available_venues() -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(bin_dir()) else { return Vec::new() };
    let mut v: Vec<String> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter_map(|n| n.strip_prefix("dradis-").map(str::to_string))
        .filter(|n| matches!(n.as_str(), "intl" | "us" | "kalshi"))
        .collect();
    v.sort();
    v
}

/// Parse the secrets file into an ordered map. Missing file → empty map.
/// Does `k` look like an environment variable name? Used to tell a real
/// `KEY=value` line from a stray line of base64 that happens to contain `=`
/// padding — every managed key is SCREAMING_SNAKE_CASE, base64 is mixed case.
fn is_env_key(k: &str) -> bool {
    !k.is_empty()
        && k.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        && !k.starts_with(|c: char| c.is_ascii_digit())
}

/// Undo the escaping applied by `write_secrets`.
fn unescape_secret(v: &str) -> String {
    if !v.contains('\\') { return v.to_string(); }
    let mut out = String::with_capacity(v.len());
    let mut it = v.chars();
    while let Some(c) = it.next() {
        if c != '\\' { out.push(c); continue; }
        match it.next() {
            Some('n')  => out.push('\n'),
            Some('r')  => out.push('\r'),
            Some('\\') => out.push('\\'),
            // Not an escape we produce — leave it exactly as written so a
            // literal backslash in a password survives untouched.
            Some(other) => { out.push('\\'); out.push(other); }
            None => out.push('\\'),
        }
    }
    out
}

/// Escape a value down to a single line so `KEY=value` stays parseable.
///
/// Without this, a pasted PEM private key — which is inherently multi-line —
/// was written verbatim across several lines. The reader took only the first,
/// so the key came back as the literal string `-----BEGIN RSA PRIVATE KEY-----`,
/// signing failed, and the venue silently never initialized.
fn escape_secret(v: &str) -> String {
    v.replace('\\', "\\\\").replace('\n', "\\n").replace('\r', "\\r")
}

fn read_secrets() -> BTreeMap<String, String> {
    match std::fs::read_to_string(secrets_path()) {
        Ok(content) => parse_secrets(&content),
        Err(_) => BTreeMap::new(),
    }
}

/// Split out from `read_secrets` so it can be tested directly: the path comes
/// from `DRADIS_DATA_DIR`, which is process-global, and a test that mutates it
/// corrupts every other test running in parallel.
fn parse_secrets(content: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();

    // `pending` holds a PEM being reassembled. Files written before escaping
    // existed contain raw multi-line keys; rather than force the operator to
    // re-enter a credential they already saved, glue those lines back together.
    let mut pending: Option<(String, String)> = None;

    for raw in content.lines() {
        if let Some((_, val)) = pending.as_mut() {
            val.push('\n');
            val.push_str(raw.trim_end());
            if raw.trim_start().starts_with("-----END") {
                let (k, v) = pending.take().expect("checked above");
                map.insert(k, v);
            }
            continue;
        }
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') { continue; }
        let Some((k, v)) = line.split_once('=') else { continue };
        let (key, val) = (k.trim(), v.trim());
        if !is_env_key(key) { continue; }
        if val.starts_with("-----BEGIN") && !val.contains("-----END") {
            pending = Some((key.to_string(), val.to_string()));
            continue;
        }
        map.insert(key.to_string(), unescape_secret(val));
    }
    // An unterminated PEM is still better than the BEGIN line alone.
    if let Some((k, v)) = pending { map.insert(k, v); }
    map
}

/// Atomically persist the secrets map: write to `secrets.env.tmp` (0600 on unix),
/// back up the previous file to `.bak`, then rename into place.
fn write_secrets(map: &BTreeMap<String, String>) -> std::io::Result<()> {
    let path = secrets_path();
    if let Some(parent) = path.parent() { std::fs::create_dir_all(parent)?; }
    let tmp = path.with_extension("env.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        writeln!(f, "# DRADIS managed secrets — written by the Control Tower setup UI.")?;
        writeln!(f, "# Do not edit while DRADIS is running; changes apply on restart.")?;
        for (k, v) in map {
            writeln!(f, "{}={}", k, escape_secret(v))?;
        }
        f.sync_all()?;
    }
    if path.exists() {
        let _ = std::fs::copy(&path, path.with_extension("env.bak"));
    }
    std::fs::rename(&tmp, &path)
}

/// Load the secrets file into the process environment, OVERRIDING any existing
/// values (container `.env` values are create-time stale copies; the UI-managed
/// file is the source of truth). Called from `main.rs` right after dotenv.
pub fn load_secrets_file() {
    let map = read_secrets();
    if map.is_empty() { return; }
    let n = map.len();
    for (k, v) in map {
        std::env::set_var(k, v);
    }
    info!("🔐 Loaded {} secret(s) from {}", n, secrets_path().display());
}

// ─── Admin password & session tokens ─────────────────────────────────────────

fn admin_hash() -> Option<String> {
    read_secrets().get("DRADIS_ADMIN_HASH").cloned()
        .or_else(|| std::env::var("DRADIS_ADMIN_HASH").ok())
        .filter(|h| !h.is_empty())
}

/// Session-signing key: generated on first use and persisted so a container
/// restart does not invalidate live sessions.
fn session_key() -> Vec<u8> {
    let mut map = read_secrets();
    if let Some(k) = map.get("DRADIS_SESSION_KEY") {
        if let Ok(bytes) = hex_decode(k) { if bytes.len() >= 32 { return bytes; } }
    }
    // Generate 32 random bytes via the OS RNG (argon2's password-hash rand_core).
    use argon2::password_hash::rand_core::RngCore;
    let mut bytes = [0u8; 32];
    argon2::password_hash::rand_core::OsRng.fill_bytes(&mut bytes);
    map.insert("DRADIS_SESSION_KEY".to_string(), hex_encode(&bytes));
    if let Err(e) = write_secrets(&map) {
        warn!("⚠️ Could not persist session key ({}) — sessions will not survive restart", e);
    }
    bytes.to_vec()
}

fn hex_encode(b: &[u8]) -> String { b.iter().map(|x| format!("{:02x}", x)).collect() }

fn hex_decode(s: &str) -> Result<Vec<u8>, ()> {
    if s.len() % 2 != 0 { return Err(()); }
    (0..s.len()).step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).map_err(|_| ()))
        .collect()
}

fn issue_token() -> String {
    let exp = chrono::Utc::now().timestamp() + SESSION_TTL_SECS;
    let payload = exp.to_string();
    let mut mac = HmacSha256::new_from_slice(&session_key()).expect("hmac key");
    mac.update(payload.as_bytes());
    format!("{}.{}", payload, hex_encode(&mac.finalize().into_bytes()))
}

fn verify_token(token: &str) -> bool {
    let Some((payload, sig)) = token.split_once('.') else { return false };
    let Ok(exp) = payload.parse::<i64>() else { return false };
    if exp < chrono::Utc::now().timestamp() { return false; }
    let Ok(sig_bytes) = hex_decode(sig) else { return false };
    let mut mac = HmacSha256::new_from_slice(&session_key()).expect("hmac key");
    mac.update(payload.as_bytes());
    mac.verify_slice(&sig_bytes).is_ok()
}

fn hash_password(password: &str) -> Result<String, String> {
    use argon2::password_hash::{PasswordHasher, SaltString};
    let salt = SaltString::generate(&mut argon2::password_hash::rand_core::OsRng);
    argon2::Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| e.to_string())
}

fn verify_password(password: &str, hash: &str) -> bool {
    use argon2::password_hash::{PasswordHash, PasswordVerifier};
    PasswordHash::new(hash)
        .map(|parsed| argon2::Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok())
        .unwrap_or(false)
}

/// Extract and verify the admin token: `Authorization: Bearer` (proxy path)
/// or `X-Admin-Token` (direct browser → engine in local dev, where the
/// Authorization header is reserved for CT Basic Auth).
pub(crate) fn request_is_admin(req: &Request) -> bool {
    let bearer = req.headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    let direct = req.headers()
        .get("x-admin-token")
        .and_then(|v| v.to_str().ok());
    bearer.or(direct).map(verify_token).unwrap_or(false)
}

/// Middleware: require a valid admin session token.
///
/// True when the operator has explicitly disabled the setup admin gate
/// (`DRADIS_SETUP_AUTH=off|false|disabled|0`). Intended for deployments that
/// already gate access via CT basic auth + DRADIS_API_KEY — the setup routes
/// remain behind those layers, just without a second password prompt.
fn setup_auth_disabled() -> bool {
    std::env::var("DRADIS_SETUP_AUTH")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "off" | "false" | "disabled" | "0"))
        .unwrap_or(false)
}

/// Whether the admin gate is enforced at all: it stands down on first boot,
/// before any admin password exists, and when the operator has waived it with
/// `DRADIS_SETUP_AUTH=off`. Shared with the one route that checks the gate
/// itself instead of sitting behind `require_admin` (the archive download,
/// which also admits a one-time ticket).
pub(crate) fn admin_gate_active() -> bool {
    !setup_auth_disabled() && admin_hash().is_some()
}

/// Middleware: require a valid admin session token.
///
/// First-boot exception: while NO admin password is configured, requests pass so
/// the AMI first-boot wizard can enter credentials and create the password. The
/// moment a hash exists, everything behind this gate requires a login.
/// Operator exception: DRADIS_SETUP_AUTH=off waives the gate entirely.
pub(crate) async fn require_admin(req: Request, next: Next) -> Response {
    if admin_gate_active() && !request_is_admin(&req) {
        // `code` lets the Control Tower say "your session expired" at the
        // login card instead of re-showing the card with no explanation.
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "admin session required", "code": "session_required", "login": "/api/auth/login"})),
        ).into_response();
    }
    next.run(req).await
}

// ─── Handlers ────────────────────────────────────────────────────────────────

/// Which venue is compiled into this binary.
///
/// `src/venues/mod.rs` enforces that exactly one venue feature is enabled, so
/// exactly one arm survives the preprocessor. Do NOT collapse this back to
/// `intl` / `not(intl)`: a Kalshi build then reports itself as "us", which
/// makes the Setup view demand Polymarket US keys that the binary never reads.
pub(crate) fn build_venue() -> &'static str {
    #[cfg(feature = "intl_clob")]
    { "intl" }
    #[cfg(feature = "us_retail")]
    { "us" }
    #[cfg(feature = "kalshi")]
    { "kalshi" }
}

/// How this instance was distributed.
///
/// `"marketplace"` on the AWS Marketplace AMI, `"community"` everywhere else
/// (source builds, the demo, private deployments). Set via `DRADIS_EDITION` in
/// the AMI's compose file rather than compiled in, so one binary serves both.
///
/// It exists for one reason: a paid customer must be pointed at real support.
/// The community wording — "individual support is not included, ask an AI
/// assistant, file a GitHub issue" — is honest for a free self-hosted build and
/// unacceptable on a product someone paid for. AWS requires a seller to state
/// how buyers get help, so shipping the community text in a Marketplace image
/// risks the listing being rejected.
fn edition() -> &'static str {
    static EDITION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    EDITION.get_or_init(|| {
        match std::env::var("DRADIS_EDITION").unwrap_or_default().trim().to_ascii_lowercase().as_str() {
            "marketplace" => "marketplace".to_string(),
            _ => "community".to_string(),
        }
    })
}

/// Credentials whose value is a PEM block, and therefore inherently multi-line.
///
/// The Setup UI renders these as a textarea; every other credential is a
/// single-line password field. A single-line `<input>` cannot hold newlines at
/// all — the browser drops them on paste — so a PEM entered there arrived
/// mangled no matter how faithfully the server stored it.
const PEM_KEYS: &[&str] = &["KALSHI_PRIVATE_KEY"];

fn is_pem_key(key: &str) -> bool { PEM_KEYS.contains(&key) }

/// Rebuild a canonical PEM from a paste whose line structure did not survive.
///
/// Returns the input unchanged when it does not look like a PEM, so this is safe
/// to apply to any value. Recovers the common damage: newlines collapsed to
/// spaces, newlines removed entirely, or CRLF endings — all of which produce a
/// key that looks present in the UI and fails at signing time.
fn normalize_pem(value: &str) -> String {
    let v = value.trim();
    let (Some(b_start), Some(e_start)) = (v.find("-----BEGIN"), v.rfind("-----END")) else {
        return value.to_string();
    };
    if e_start < b_start { return value.to_string(); }
    let Some(hdr_end) = v[b_start..].find("-----\n").map(|i| b_start + i + 5)
        .or_else(|| v[b_start + 10..].find("-----").map(|i| b_start + 10 + i + 5)) else {
        return value.to_string();
    };
    let Some(ftr_end) = v[e_start + 8..].find("-----").map(|i| e_start + 8 + i + 5) else {
        return value.to_string();
    };
    let header = v[b_start..hdr_end].trim();
    let footer = v[e_start..ftr_end].trim();
    // Everything between the markers, with all whitespace removed, is the body.
    let body: String = v[hdr_end..e_start].chars().filter(|c| !c.is_whitespace()).collect();
    if body.is_empty() { return value.to_string(); }

    let mut out = String::with_capacity(body.len() + body.len() / 64 + header.len() + footer.len() + 4);
    out.push_str(header);
    out.push('\n');
    // PEM bodies wrap at 64 characters (RFC 7468).
    let bytes = body.as_bytes();
    for chunk in bytes.chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap_or_default());
        out.push('\n');
    }
    out.push_str(footer);
    out
}

/// DB key for the one-time alpha/jurisdiction acknowledgment record.
const ALPHA_ACK_KEY: &str = "alpha_jurisdiction_ack";

/// Has the operator recorded the alpha risk + jurisdiction acknowledgment?
async fn alpha_acknowledged() -> bool {
    match crate::helpers::db::pool() {
        Some(pool) => crate::helpers::db::config_get(pool, ALPHA_ACK_KEY).await.is_some(),
        None => false,
    }
}

/// GET /api/setup/status — first-boot / configuration state. No secrets exposed;
/// safe for the UI to call before login.
async fn get_status() -> Response {
    let secrets = read_secrets();
    let env_set = |k: &str| -> bool {
        secrets.get(k).map(|v| !v.is_empty()).unwrap_or(false)
            || std::env::var(k).map(|v| !v.is_empty()).unwrap_or(false)
    };
    let venue = build_venue();
    let venue_configured = match venue {
        "intl"   => env_set("POLYMARKET_PRIVATE_KEY") && env_set("POLYGON_RPC_URL"),
        "us"     => env_set("POLYMARKET_US_KEY_ID") && env_set("POLYMARKET_US_SECRET_KEY"),
        // KALSHI_PRIVATE_KEY_PATH is a headless-only alternative (a PEM file
        // mounted into the container); it is deliberately not UI-manageable,
        // but an operator using it is still fully configured.
        "kalshi" => env_set("KALSHI_API_KEY_ID")
            && (env_set("KALSHI_PRIVATE_KEY") || env_set("KALSHI_PRIVATE_KEY_PATH")),
        _        => false,
    };
    let venues_available = available_venues();

    // Whether the LLM Advisor could run at all. The AI Actions view otherwise
    // shows an empty table that looks identical whether the advisor is working
    // and has proposed nothing, or was never configured and never will.
    // Provider name and a boolean only — no key material.
    //
    // Deliberately NOT falling back to `config::LLM_PROVIDER`: that compile-time
    // default is "ollama", so a fresh instance with nothing configured would
    // otherwise report a working advisor. Empty means "the operator has not
    // chosen", which is exactly what the AI Actions view needs to say.
    let llm_provider = secrets.get("LLM_PROVIDER").cloned()
        .filter(|v| !v.is_empty())
        .or_else(|| std::env::var("LLM_PROVIDER").ok().filter(|v| !v.is_empty()))
        .unwrap_or_default();
    let llm_provider_ready = match llm_provider.trim().to_lowercase().as_str() {
        // Ollama needs no key, only a reachable host — and only the Test button
        // can establish that. An explicit choice is as far as this can go.
        "ollama" => true,
        "openai" | "anthropic" => env_set("LLM_API_KEY"),
        _ => false,
    };
    // A working provider is not a running advisor. The loop is gated on
    // ENABLE_LLM_ADVISOR, and reporting "configured" while that is false told
    // the operator the opposite of the truth.
    let llm_enabled = match read_secrets().get("ENABLE_LLM_ADVISOR")
        .cloned()
        .or_else(|| std::env::var("ENABLE_LLM_ADVISOR").ok())
    {
        Some(v) => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        None => crate::config::ENABLE_LLM_ADVISOR,
    };
    let llm_configured = llm_provider_ready && llm_enabled;

    Json(json!({
        "venue": venue,
        // Only populated on a multi-venue image (the Marketplace AMI). One
        // entry or none means there is nothing to switch between.
        "venues_available": venues_available,
        // False on a fresh multi-venue instance: the Control Tower must ask
        // before showing a jurisdiction gate for a venue nobody picked.
        "venue_selected": venue_selected(),
        "edition": edition(),
        "admin_set": admin_hash().is_some(),
        "auth_disabled": setup_auth_disabled(),
        "venue_configured": venue_configured,
        "alpha_ack": alpha_acknowledged().await,
        "llm_provider": llm_provider,
        "llm_configured": llm_configured,
        // Distinguishes "no provider chosen" from "provider fine, advisor off".
        "llm_provider_ready": llm_provider_ready,
        "llm_enabled": llm_enabled,
        "app_version": env!("CARGO_PKG_VERSION"),
        "restart_pending": false,
        // Where this session's global config came from. "seeded" means the
        // primary shard was new (a venue switch) and the knobs were inherited
        // from another shard, with ghost mode and the Helm switches at their
        // defaults; the Control Tower shows a notice until the operator saves.
        "config_origin": crate::helpers::dynamic_config::config_origin(),
    })).into_response()
}

/// POST /api/setup/acknowledge — record the one-time alpha risk + jurisdiction
/// acknowledgment. Public (shown before login on first boot); write-once and
/// non-sensitive: it only records acceptance with a timestamp — it never
/// unlocks anything a fresh instance wouldn't already allow.
async fn acknowledge_alpha() -> Response {
    let Some(pool) = crate::helpers::db::pool() else {
        return (StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "DB not ready — try again shortly"}))).into_response();
    };
    if let Some(existing) = crate::helpers::db::config_get(pool, ALPHA_ACK_KEY).await {
        // Idempotent: first acknowledgment is the record of legal significance.
        let rec: serde_json::Value = serde_json::from_str(&existing).unwrap_or(json!({}));
        return Json(json!({"ok": true, "already_acknowledged": true, "record": rec})).into_response();
    }
    let record = json!({
        "acknowledged_at": chrono::Utc::now().to_rfc3339(),
        "venue": build_venue(),
        "app_version": env!("CARGO_PKG_VERSION"),
    });
    crate::helpers::db::config_set(pool, ALPHA_ACK_KEY, &record.to_string()).await;
    info!("⚠️ Early-access risk + jurisdiction acknowledgment recorded: {}", record);
    Json(json!({"ok": true, "already_acknowledged": false, "record": record})).into_response()
}

/// What the Setup page may show of a saved value. A secret shows its last four
/// characters for recognition and nothing else. A `setting` ([E102]) is not a
/// secret and shows whole, so the operator can read what is configured. A
/// yes/no key (`bool`, `bool01`) shows its value too: it is the switch's own
/// state, and masked to "•••" or "…alse" the page could not tell which side
/// was saved, so Community Updates showed neither On nor Off after a save and
/// a floating "set ••• · managed" (2026-11-25).
fn masked_hint(kind: &str, v: &str) -> String {
    match kind {
        "setting" | "bool" | "bool01" => v.to_string(),
        _ if v.len() > 4 => format!("…{}", &v[v.len() - 4..]),
        _ => "•••".to_string(),
    }
}

/// GET /api/setup/credentials — masked inventory of managed keys. Never returns
/// secret values; only whether each is set plus a last-4 hint for recognition.
async fn get_credentials() -> Response {
    let secrets = read_secrets();
    let items: Vec<serde_json::Value> = MANAGED_KEYS.iter().map(|(key, label, scope, panel, kind)| {
        // Prefer the managed file; fall back to process env (container .env).
        let val = secrets.get(*key).cloned()
            .filter(|v| !v.is_empty())
            .or_else(|| std::env::var(key).ok().filter(|v| !v.is_empty()));
        let (set, hint, source) = match val {
            Some(v) => {
                let hint = masked_hint(kind, &v);
                let source = if secrets.contains_key(*key) { "managed" } else { "env" };
                (true, hint, source)
            }
            None => (false, String::new(), "unset"),
        };
        json!({ "key": key, "label": label, "scope": scope, "panel": panel, "kind": kind,
                "multiline": is_pem_key(key),
                "set": set, "hint": hint, "source": source })
    }).collect();
    let mut items = items;
    items.extend(raptor_secret_rows(&secrets));
    Json(json!({ "credentials": items })).into_response()
}

/// [E123] The `RAPTOR_<NAME>` secrets, one row each, for the Setup page's
/// Raptor secrets panel: every name a saved scripted raptor's manifest
/// declares, plus any such key already in the managed file (a raptor deleted
/// after its key was set, or a key set ahead of the raptor). Same shape as a
/// managed key's row, `panel` = `raptor_secret`, with the raptors that read it.
/// Never the value: `set`, a last-4 hint and where it came from.
fn raptor_secret_rows(secrets: &BTreeMap<String, String>) -> Vec<serde_json::Value> {
    let mut readers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for r in crate::raptors::scripted::store::all() {
        if let Some(sec) = &r.manifest.secret {
            if is_raptor_secret_key(&sec.name) {
                readers.entry(sec.name.clone()).or_default().push(r.manifest.display_name.clone());
            }
        }
    }
    for k in secrets.keys().filter(|k| is_raptor_secret_key(k)) {
        readers.entry(k.clone()).or_default();
    }
    readers.into_iter().map(|(key, raptors)| {
        let val = secrets.get(&key).cloned()
            .filter(|v| !v.is_empty())
            .or_else(|| std::env::var(&key).ok().filter(|v| !v.is_empty()));
        let (set, hint, source) = match val {
            Some(v) => (true, masked_hint("text", &v), if secrets.contains_key(&key) { "managed" } else { "env" }),
            None => (false, String::new(), "unset"),
        };
        let label = if raptors.is_empty() { "no saved raptor names it".to_string() } else { format!("read by {}", raptors.join(", ")) };
        json!({ "key": key, "label": label, "scope": "shared", "panel": "raptor_secret", "kind": "text",
                "multiline": false, "set": set, "hint": hint, "source": source, "raptors": raptors })
    }).collect()
}

/// GET /api/setup/raptors — the Raptor signal inventory backing the Setup
/// view's Raptor panel. Pairs with `GET /api/setup/credentials` for per-key
/// state; this endpoint carries only static card metadata, never secrets.
async fn get_raptor_sources() -> Response {
    let items: Vec<serde_json::Value> = RAPTOR_SOURCES.iter().map(|r| {
        json!({
            "id": r.id, "name": r.name, "source": r.source, "blurb": r.blurb,
            "tier": r.tier, "keys": r.keys, "test_kind": r.test_kind,
            "region_note": r.region_note,
            "signup_url": r.signup_url, "poll_field": r.poll_field,
            "free_quota": r.free_quota.map(|(n, p)| json!({"requests": n, "period": p})),
            "selector_fields": r.selector_fields,
            "settings_group": r.settings_group,
        })
    }).collect();
    Json(json!({ "raptors": items })).into_response()
}

#[derive(Deserialize)]
struct PutCredentials {
    /// key → new value. Empty string deletes the managed entry.
    credentials: BTreeMap<String, String>,
}

/// PUT /api/setup/credentials — persist managed credentials to the secrets file.
/// Whitelist-enforced; applies fully on restart (process env is updated too so
/// test endpoints and freshly-spawned tasks see new values immediately).
async fn put_credentials(Json(body): Json<PutCredentials>) -> Response {
    for key in body.credentials.keys() {
        // [E123] A scripted raptor's own secret (`RAPTOR_<NAME>`) is settable
        // here too, so a raptor can be given its key without a shell.
        if !MANAGED_KEYS.iter().any(|(k, _, _, _, _)| k == key) && !is_raptor_secret_key(key) {
            return (StatusCode::BAD_REQUEST,
                    Json(json!({"error": format!("'{}' is not a managed credential", key)}))).into_response();
        }
    }
    let mut map = read_secrets();
    let mut changed: Vec<String> = Vec::new();
    for (key, value) in &body.credentials {
        let value = value.trim();
        if value.is_empty() {
            if map.remove(key.as_str()).is_some() {
                std::env::remove_var(key);
                changed.push(format!("{} (removed)", key));
            }
        } else {
            // Repair line structure first: a browser that stripped the newlines
            // yields a single-line blob that is otherwise a perfectly good key.
            let repaired = if is_pem_key(key) { normalize_pem(value) } else { value.to_string() };
            let value = repaired.as_str();
            // A PEM pasted with its tail cut off is the single most likely
            // credential mistake, and it used to fail silently at signing time
            // hours later. Reject it here, while the operator is looking.
            if value.contains("-----BEGIN") && !value.contains("-----END") {
                return (StatusCode::BAD_REQUEST, Json(json!({
                    "error": format!("{} looks like a truncated PEM — it has a BEGIN line but no END line. \
                                      Paste the whole key, including the -----END ...----- line.", key)
                }))).into_response();
            }
            map.insert(key.clone(), value.to_string());
            std::env::set_var(key, value);
            changed.push(key.clone());
        }
    }
    if changed.is_empty() {
        return Json(json!({"ok": true, "changed": [], "restart_required": false})).into_response();
    }
    match write_secrets(&map) {
        Ok(()) => {
            info!("🔐 Setup: credentials updated via UI: {}", changed.join(", "));
            let restart_required = needs_restart(&changed);
            Json(json!({"ok": true, "changed": changed, "restart_required": restart_required})).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR,
                   Json(json!({"error": format!("failed to write secrets file: {}", e)}))).into_response(),
    }
}

#[derive(Deserialize)]
struct SetAdmin { password: String }

/// POST /api/setup/admin — set (or change) the admin password.
/// While unset: open (first-boot wizard). Once set: requires an admin session
/// (enforced by the `require_admin` layer on this router).
async fn set_admin(Json(body): Json<SetAdmin>) -> Response {
    if body.password.len() < 8 {
        return (StatusCode::BAD_REQUEST,
                Json(json!({"error": "password must be at least 8 characters"}))).into_response();
    }
    let hash = match hash_password(&body.password) {
        Ok(h) => h,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR,
                          Json(json!({"error": format!("hashing failed: {}", e)}))).into_response(),
    };
    let mut map = read_secrets();
    map.insert("DRADIS_ADMIN_HASH".to_string(), hash.clone());
    match write_secrets(&map) {
        Ok(()) => {
            std::env::set_var("DRADIS_ADMIN_HASH", hash);
            info!("🔐 Setup: admin password {} via UI", if admin_hash().is_some() { "updated" } else { "created" });
            // Issue a session immediately so the wizard flows straight on.
            Json(json!({"ok": true, "token": issue_token()})).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR,
                   Json(json!({"error": format!("failed to write secrets file: {}", e)}))).into_response(),
    }
}

#[derive(Deserialize)]
struct Login { password: String }

#[derive(Serialize)]
struct LoginOk { token: String, expires_in: i64 }

/// Body of the 401 for a wrong Setup password.
///
/// Two different passwords guard a Marketplace instance and only one of them
/// is on the launch screen: the Control Tower login (`admin` / the EC2
/// instance ID) and this one, created in the first-boot Setup wizard. An
/// operator who reaches this dialog has already passed the first, so a bare
/// "invalid password" reads as the documented credential having broken
/// ([B41], 2026-09-08). The rejection names which password it is judging, and
/// carries a machine `code` so the UI can tell it from the other 401 on these
/// routes (an expired session, `admin session required`).
fn bad_password_body() -> serde_json::Value {
    json!({
        "error": "Incorrect Setup password. This is the password created in the first-boot Setup wizard, not the Control Tower login.",
        "code": "bad_password",
    })
}

/// POST /api/auth/login — exchange the admin password for a bearer token.
async fn login(Json(body): Json<Login>) -> Response {
    let Some(hash) = admin_hash() else {
        return (StatusCode::CONFLICT,
                Json(json!({"error": "no admin password configured — complete first-boot setup",
                            "code": "no_admin_password"}))).into_response();
    };
    if !verify_password(&body.password, &hash) {
        // Blunt brute-force damper.
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        warn!("🔐 Setup: failed admin login attempt");
        return (StatusCode::UNAUTHORIZED, Json(bad_password_body())).into_response();
    }
    Json(LoginOk { token: issue_token(), expires_in: SESSION_TTL_SECS }).into_response()
}

#[derive(Deserialize)]
struct TestRequest {
    /// "intl_wallet" | "polygon_rpc" | "us_keys" | "kalshi_keys" | "telegram" | "alpaca"
    kind: String,
    /// Candidate credentials to test (falls back to stored/env values if omitted).
    #[serde(default)]
    credentials: BTreeMap<String, String>,
}

fn test_cred(body: &TestRequest, key: &str) -> Option<String> {
    body.credentials.get(key).cloned().filter(|v| !v.is_empty())
        .or_else(|| std::env::var(key).ok().filter(|v| !v.is_empty()))
}

/// POST /api/setup/test — validate candidate credentials WITHOUT persisting.
async fn test_connection(Json(body): Json<TestRequest>) -> Response {
    let started = std::time::Instant::now();
    let result: Result<serde_json::Value, String> = match body.kind.as_str() {
        #[cfg(feature = "intl_clob")]
        "intl_wallet" => test_intl_wallet(&body).await,
        "polygon_rpc" => test_polygon_rpc(&body).await,
        "telegram" => test_telegram(&body).await,
        "alpaca" => test_alpaca(&body).await,
        "odds" => test_odds(&body).await,
        "llm" => test_llm(&body).await,
        #[cfg(feature = "us_retail")]
        "us_keys" => test_us_keys(&body).await,
        #[cfg(feature = "kalshi")]
        "kalshi_keys" => test_kalshi_keys(&body).await,
        other => Err(format!("unknown or unsupported test kind '{}' for this build", other)),
    };
    let ms = started.elapsed().as_millis() as u64;
    match result {
        Ok(details) => Json(json!({"ok": true, "ms": ms, "details": details})).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({"ok": false, "ms": ms, "error": e}))).into_response(),
    }
}

/// Validate an intl wallet key: parse → derive EOA + Safe → full CLOB authenticate.
#[cfg(feature = "intl_clob")]
async fn test_intl_wallet(body: &TestRequest) -> Result<serde_json::Value, String> {
    use alloy::signers::local::LocalSigner;
    use alloy::signers::Signer;
    use polymarket_client_sdk_v2::clob::{Client as ClobClient, Config};
    use polymarket_client_sdk_v2::clob::types::SignatureType;
    use polymarket_client_sdk_v2::{derive_safe_wallet, POLYGON};
    use std::str::FromStr;

    let key = test_cred(body, "POLYMARKET_PRIVATE_KEY")
        .ok_or("POLYMARKET_PRIVATE_KEY not provided or stored")?;
    let signer = LocalSigner::from_str(key.trim())
        .map_err(|e| format!("invalid private key: {}", e))?
        .with_chain_id(Some(POLYGON));
    let eoa = signer.address();
    let safe = derive_safe_wallet(eoa, POLYGON).ok_or("Safe derivation failed".to_string())?;

    let auth = ClobClient::new(crate::config::CLOB_API_BASE, Config::default())
        .map_err(|e| format!("CLOB client init failed: {}", e))?
        .authentication_builder(&signer)
        .signature_type(SignatureType::GnosisSafe)
        .authenticate();
    tokio::time::timeout(std::time::Duration::from_secs(15), auth)
        .await
        .map_err(|_| "CLOB authentication timed out (15s)".to_string())?
        .map_err(|e| format!("CLOB authentication failed: {}", e))?;

    Ok(json!({"eoa": eoa.to_string(), "safe": safe.to_string(), "clob": "authenticated"}))
}

/// Validate a Polygon RPC endpoint with `eth_blockNumber`.
async fn test_polygon_rpc(body: &TestRequest) -> Result<serde_json::Value, String> {
    let url = test_cred(body, "POLYGON_RPC_URL").ok_or("POLYGON_RPC_URL not provided or stored")?;
    let client = reqwest::Client::new();
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client.post(url.trim())
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []}))
            .send(),
    ).await.map_err(|_| "RPC request timed out (10s)".to_string())?
        .map_err(|e| format!("RPC request failed: {}", e))?;
    let status = resp.status();
    let body_json: serde_json::Value = resp.json().await
        .map_err(|e| format!("RPC returned non-JSON (HTTP {}): {}", status, e))?;
    if let Some(err) = body_json.get("error") {
        return Err(format!("RPC error: {}", err));
    }
    let block_hex = body_json.get("result").and_then(|v| v.as_str())
        .ok_or_else(|| format!("unexpected RPC response: {}", body_json))?;
    let block = u64::from_str_radix(block_hex.trim_start_matches("0x"), 16).unwrap_or(0);
    Ok(json!({"chain": "polygon", "block": block}))
}

/// Validate a Telegram bot token (and optionally chat ID) via `getMe`.
async fn test_telegram(body: &TestRequest) -> Result<serde_json::Value, String> {
    let token = test_cred(body, "TELEGRAM_BOT_TOKEN").ok_or("TELEGRAM_BOT_TOKEN not provided or stored")?;
    let client = reqwest::Client::new();
    let resp: serde_json::Value = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client.get(format!("https://api.telegram.org/bot{}/getMe", token.trim())).send(),
    ).await.map_err(|_| "Telegram request timed out (10s)".to_string())?
        .map_err(|e| format!("Telegram request failed: {}", e))?
        .json().await.map_err(|e| format!("Telegram returned non-JSON: {}", e))?;
    if resp.get("ok").and_then(|v| v.as_bool()) != Some(true) {
        return Err(format!("Telegram rejected the token: {}", resp));
    }
    let username = resp.pointer("/result/username").and_then(|v| v.as_str()).unwrap_or("?");
    Ok(json!({"bot": username}))
}

/// Validate Alpaca market-data keys with a lightweight account/clock probe.
async fn test_alpaca(body: &TestRequest) -> Result<serde_json::Value, String> {
    let key = test_cred(body, "ALPACA_API_KEY_ID").ok_or("ALPACA_API_KEY_ID not provided or stored")?;
    let secret = test_cred(body, "ALPACA_API_SECRET_KEY").ok_or("ALPACA_API_SECRET_KEY not provided or stored")?;
    let client = reqwest::Client::new();
    // Data-plane probe (works for data-only keys, which is what the raptors use).
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client.get("https://data.alpaca.markets/v2/stocks/SPY/trades/latest")
            .header("APCA-API-KEY-ID", key.trim())
            .header("APCA-API-SECRET-KEY", secret.trim())
            .send(),
    ).await.map_err(|_| "Alpaca request timed out (10s)".to_string())?
        .map_err(|e| format!("Alpaca request failed: {}", e))?;
    if !resp.status().is_success() {
        return Err(format!("Alpaca rejected the keys (HTTP {})", resp.status()));
    }
    Ok(json!({"feed": "IEX", "probe": "SPY latest trade"}))
}

/// Validate a The Odds API key via `GET /v4/sports`.
///
/// That endpoint is deliberately chosen because it does not draw down the
/// request quota, so testing a key never costs the operator part of the free
/// tier the Sports Raptor is budgeted against. The remaining-quota headers are
/// surfaced so the panel can show the budget alongside the result.
async fn test_odds(body: &TestRequest) -> Result<serde_json::Value, String> {
    let key = test_cred(body, "ODDS_API_KEY").ok_or("ODDS_API_KEY not provided or stored")?;
    let client = reqwest::Client::new();
    // Interpolate rather than `.query()`: RequestBuilder::query needs a reqwest
    // feature the us_retail / kalshi dependency sets do not enable, and the
    // Sports Raptor builds its own URL the same way.
    let url = format!("https://api.the-odds-api.com/v4/sports?apiKey={}", key.trim());
    let resp = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client.get(&url).send(),
    ).await.map_err(|_| "The Odds API request timed out (10s)".to_string())?
        .map_err(|e| format!("The Odds API request failed: {}", e))?;
    let status = resp.status();
    let header = |r: &reqwest::Response, n: &str| -> Option<String> {
        r.headers().get(n).and_then(|v| v.to_str().ok()).map(|s| s.to_string())
    };
    let remaining = header(&resp, "x-requests-remaining");
    let used = header(&resp, "x-requests-used");
    if !status.is_success() {
        // 401 = bad key, 429 = quota exhausted. Surface a snippet either way.
        let snippet: String = resp.text().await.unwrap_or_default().chars().take(200).collect();
        return Err(format!("The Odds API rejected the key (HTTP {}): {}", status, snippet));
    }
    let sports: serde_json::Value = resp.json().await
        .map_err(|e| format!("The Odds API returned non-JSON: {}", e))?;
    let count = sports.as_array().map(|a| a.len()).unwrap_or(0);
    Ok(json!({
        "sports": count,
        "requests_remaining": remaining.unwrap_or_else(|| "?".into()),
        "requests_used": used.unwrap_or_else(|| "?".into()),
    }))
}

/// Validate the LLM Advisor provider settings with a cheap live probe:
/// - ollama    → GET {url}/api/tags, and confirm the model is pulled
/// - openai    → GET {base}/models with bearer auth
/// - anthropic → 1-token POST /v1/messages round-trip
async fn test_llm(body: &TestRequest) -> Result<serde_json::Value, String> {
    let provider = test_cred(body, "LLM_PROVIDER")
        .unwrap_or_else(|| crate::config::LLM_PROVIDER.to_string())
        .trim().to_ascii_lowercase();
    let client = reqwest::Client::new();
    let timeout = std::time::Duration::from_secs(15);
    match provider.as_str() {
        "ollama" => {
            let url = test_cred(body, "OLLAMA_URL")
                .unwrap_or_else(|| crate::config::LLM_OLLAMA_URL.to_string());
            let model = test_cred(body, "OLLAMA_MODEL")
                .unwrap_or_else(|| crate::config::LLM_OLLAMA_MODEL.to_string());
            let resp: serde_json::Value = tokio::time::timeout(
                timeout,
                client.get(format!("{}/api/tags", url.trim_end_matches('/'))).send(),
            ).await.map_err(|_| "Ollama request timed out (15s)".to_string())?
                .map_err(|e| format!("Ollama unreachable at {}: {}", url, e))?
                .json().await.map_err(|e| format!("Ollama returned non-JSON: {}", e))?;
            let models: Vec<String> = resp.get("models").and_then(|v| v.as_array())
                .map(|a| a.iter().filter_map(|m| m.get("name").and_then(|n| n.as_str()).map(String::from)).collect())
                .unwrap_or_default();
            let pulled = models.iter().any(|m| m == &model || m.starts_with(&format!("{model}:")));
            if !pulled {
                return Err(format!(
                    "Ollama is up but model '{}' is not pulled (available: {})",
                    model, if models.is_empty() { "none".to_string() } else { models.join(", ") },
                ));
            }
            Ok(json!({"provider": "ollama", "url": url, "model": model}))
        }
        "openai" => {
            let key = test_cred(body, "LLM_API_KEY").ok_or("LLM_API_KEY not provided or stored")?;
            let base = crate::helpers::llm_advisor::normalize_llm_base(
                &test_cred(body, "LLM_API_BASE")
                    .unwrap_or_else(|| "https://api.openai.com/v1".to_string()),
                "openai",
            );
            let resp = tokio::time::timeout(
                timeout,
                client.get(format!("{}/models", base.trim_end_matches('/')))
                    .bearer_auth(key.trim())
                    .send(),
            ).await.map_err(|_| "LLM API request timed out (15s)".to_string())?
                .map_err(|e| format!("LLM API unreachable at {}: {}", base, e))?;
            if !resp.status().is_success() {
                return Err(format!("LLM API rejected the key (HTTP {})", resp.status()));
            }
            Ok(json!({"provider": "openai", "base": base, "auth": "accepted"}))
        }
        "anthropic" => {
            let key = test_cred(body, "LLM_API_KEY").ok_or("LLM_API_KEY not provided or stored")?;
            let model = test_cred(body, "LLM_MODEL").ok_or("LLM_MODEL not provided or stored")?;
            let base = crate::helpers::llm_advisor::normalize_llm_base(
                &test_cred(body, "LLM_API_BASE")
                    .unwrap_or_else(|| "https://api.anthropic.com".to_string()),
                "anthropic",
            );
            let resp = tokio::time::timeout(
                timeout,
                client.post(format!("{}/v1/messages", base.trim_end_matches('/')))
                    .header("x-api-key", key.trim())
                    .header("anthropic-version", "2023-06-01")
                    .json(&json!({
                        "model": model.trim(),
                        "max_tokens": 1,
                        "messages": [{"role": "user", "content": "ping"}],
                    }))
                    .send(),
            ).await.map_err(|_| "Anthropic request timed out (15s)".to_string())?
                .map_err(|e| format!("Anthropic unreachable at {}: {}", base, e))?;
            if !resp.status().is_success() {
                let status = resp.status();
                let detail = resp.text().await.unwrap_or_default();
                return Err(format!("Anthropic rejected the request (HTTP {}): {}", status, detail));
            }
            Ok(json!({"provider": "anthropic", "model": model, "auth": "accepted"}))
        }
        other => Err(format!("unknown LLM provider '{}' — use ollama, openai, or anthropic", other)),
    }
}

/// Validate US venue keys by constructing the SDK auth from the candidate values.
#[cfg(feature = "us_retail")]
async fn test_us_keys(body: &TestRequest) -> Result<serde_json::Value, String> {
    let key_id = test_cred(body, "POLYMARKET_US_KEY_ID").ok_or("POLYMARKET_US_KEY_ID not provided or stored")?;
    let secret = test_cred(body, "POLYMARKET_US_SECRET_KEY").ok_or("POLYMARKET_US_SECRET_KEY not provided or stored")?;
    // The SDK auth reads env vars; set them for this process (test is only
    // reachable pre-restart, and PUT would set the same vars anyway).
    std::env::set_var(crate::venues::us::auth::ENV_KEY_ID, key_id.trim());
    std::env::set_var(crate::venues::us::auth::ENV_SECRET_KEY, secret.trim());
    crate::venues::us::auth::UsAuth::from_env()
        .map_err(|e| format!("US auth failed: {}", e))?;
    Ok(json!({"auth": "constructed"}))
}

/// Validate Kalshi venue keys by building the RSA-PSS signer from the candidate
/// values and signing a probe request.
///
/// This is deliberately local-only. Kalshi has no unauthenticated identity
/// endpoint, and the failure this needs to catch is a malformed PEM or a key
/// the operator pasted with literal `\n` escapes — both of which surface at
/// construction. Catching them here means the operator learns before the
/// restart, rather than from a container that comes back up unable to trade.
#[cfg(feature = "kalshi")]
async fn test_kalshi_keys(body: &TestRequest) -> Result<serde_json::Value, String> {
    let key_id = test_cred(body, "KALSHI_API_KEY_ID")
        .ok_or("KALSHI_API_KEY_ID not provided or stored")?;
    // Mirror `KalshiAuth::from_env`: a PEM pasted into a single-line form field
    // arrives with escaped newlines, which the RSA parser rejects outright.
    let pem = test_cred(body, "KALSHI_PRIVATE_KEY")
        .map(|p| p.replace("\\n", "\n"))
        .ok_or("KALSHI_PRIVATE_KEY not provided or stored")?;
    let auth = crate::venues::kalshi::auth::KalshiAuth::new(key_id.trim().to_string(), &pem)
        .map_err(|e| format!("Kalshi auth failed: {}", e))?;
    // Proves the signing key is usable, not merely parseable.
    let headers = auth.signed_headers("GET", "/trade-api/v2/portfolio/balance");
    Ok(json!({"auth": "constructed", "signed_headers": headers.len()}))
}

#[derive(Deserialize)]
struct VenueRequest {
    venue: String,
}

/// PUT /api/setup/venue — select which venue binary the container runs next.
///
/// Writes the selection and returns; it does NOT restart. The venue only
/// changes when the process is replaced, so the UI pairs this with
/// `POST /api/setup/restart` and tells the operator what is about to happen.
/// Splitting the two keeps the destructive step explicit.
async fn put_venue(Json(body): Json<VenueRequest>) -> Response {
    let requested = body.venue.trim().to_lowercase();
    let available = available_venues();

    if available.len() < 2 {
        return (StatusCode::CONFLICT, Json(json!({
            "error": "this image carries a single venue — switching requires the multi-venue AMI",
            "venues_available": available,
        }))).into_response();
    }
    if !available.contains(&requested) {
        return (StatusCode::BAD_REQUEST, Json(json!({
            "error": format!("venue '{}' is not in this image", requested),
            "venues_available": available,
        }))).into_response();
    }
    // NOTE: no early return when `requested == build_venue()`.
    //
    // It used to short-circuit here as a no-op, which was right while the venue
    // file always existed. It is wrong now that the file's ABSENCE is what tells
    // the Control Tower to ask: a fresh instance runs `intl` as its fallback, so
    // an operator choosing Polymarket International matched the running venue,
    // got `ok: true`, and had nothing written — leaving `venue_selected` false
    // and the first-run chooser spinning on "Applying…" forever.
    //
    // The file records a CHOICE, not the running state. Always write it; only
    // the restart is conditional.
    let restart_required = requested != build_venue();

    let path = venue_path();
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            return (StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": format!("creating {}: {}", parent.display(), e)}))).into_response();
        }
    }
    if let Err(e) = std::fs::write(&path, format!("{}\n", requested)) {
        return (StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("writing {}: {}", path.display(), e)}))).into_response();
    }

    if restart_required {
        warn!("🔀 Setup: venue switched {} → {} — takes effect on restart",
              build_venue(), requested);
    } else {
        info!("✅ Setup: venue confirmed as {} — already running it, no restart needed",
              requested);
    }
    Json(json!({
        "ok": true,
        "venue": requested,
        "previous": build_venue(),
        "restart_required": restart_required,
    })).into_response()
}

/// POST /api/setup/restart — gracefully exit the process so the container
/// supervisor (`restart: always`) respawns it with the new secrets applied.
async fn restart() -> Response {
    warn!("🔄 Setup: restart requested via UI — exiting in 1s (supervisor will respawn)");
    tokio::spawn(async {
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        // Cancel resting orders first. This is a deliberate, healthy shutdown
        // requested by the operator, so there is a live runtime to await — unlike
        // the watchdog's stall exit, which deliberately does not do this.
        // Previously this called `process::exit(0)` directly, leaving Maker
        // quotes and TimeDecay GTC bids on the book across the restart window.
        crate::helpers::shutdown::run().await;
        std::process::exit(0);
    });
    Json(json!({"ok": true, "message": "restarting — back in ~30-60s"})).into_response()
}

// ─── Config export / import (AMI upgrade path) ───────────────────────────────

/// Bundle format version. Bump when the bundle *structure* changes (not when
/// DynamicConfig gains fields — serde defaults absorb those transparently).
const BUNDLE_SCHEMA_VERSION: u32 = 1;

/// GET /api/setup/export — download a portable config bundle for migrating to
/// a new instance (AMI upgrade path). Contains the managed secrets (including
/// the admin password hash so the login carries over), the global
/// DynamicConfig, and every squadron config. Admin-gated; treat the file as
/// sensitive — it holds keys.
async fn export_bundle() -> Response {
    let bundle = config_bundle_value().await;
    info!("📦 Setup: config bundle exported ({} secrets, {} squadron configs)",
          bundle["secrets"].as_object().map(|o| o.len()).unwrap_or(0),
          bundle["squadron_configs"].as_object().map(|o| o.len()).unwrap_or(0));

    (
        [
            ("content-type", "application/json"),
            ("content-disposition", "attachment; filename=\"dradis-config-bundle.json\""),
        ],
        bundle.to_string(),
    ).into_response()
}

/// The config bundle as a value. Shared by the bundle export above and by the
/// instance backup (`helpers::migration`), which carries it inside its archive.
pub(crate) async fn config_bundle_value() -> serde_json::Value {
    let secrets = read_secrets();
    // Everything in the secrets file except this box's own IDENTITY.
    //
    // `INTERNAL_KEYS` is exactly the set a new machine must mint for itself: the
    // session-signing key and the admin password hash. Neither describes the
    // operator's venue setup, which is what a bundle is for.
    //
    // The admin hash used to travel, and it locked an operator out of their own
    // instance (2026-09-01). The documented upgrade path is "launch a new
    // instance, export the bundle, import it", and firstboot sets the Control
    // Tower password to the NEW instance's EC2 id — which the import then
    // silently replaced with the OLD box's hash. The operator followed the
    // instructions, was told to log in with the new instance id, and could not.
    // Argon2id means the old password cannot be recovered either, only reset by
    // deleting the key from the secrets file.
    let secrets_out: BTreeMap<&String, &String> = secrets
        .iter()
        .filter(|(k, _)| !INTERNAL_KEYS.contains(&k.as_str()))
        .collect();

    let mut dynamic_config = serde_json::Value::Null;
    let mut squadrons = serde_json::Map::new();
    if let Some(pool) = crate::helpers::db::pool() {
        if let Some(json) = crate::helpers::db::config_get(pool, "dynamic_config").await {
            dynamic_config = serde_json::from_str(&json).unwrap_or(serde_json::Value::Null);
        }
        for sid in crate::helpers::db::squadron_config_list(pool).await {
            if let Some(json) = crate::helpers::db::squadron_config_get(pool, &sid).await {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&json) {
                    squadrons.insert(sid, v);
                }
            }
        }
    }

    let bundle = json!({
        "kind": "dradis-config-bundle",
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "exported_at": chrono::Utc::now().to_rfc3339(),
        "venue": build_venue(),
        "app_version": env!("CARGO_PKG_VERSION"),
        "secrets": secrets_out,
        "dynamic_config": dynamic_config,
        "squadron_configs": squadrons,
    });
    bundle
}

/// Merge a bundle's credentials into the managed secrets file and the process
/// environment, returning how many were written. Only whitelisted keys are taken.
///
/// `allow_admin_hash` keeps the config import's behavior for bundles exported
/// before the admin hash stopped travelling. The instance restore passes false:
/// a new instance keeps its own login (see `config_bundle_value`).
/// Which keys a restored or imported bundle may write into the secrets file:
/// the managed whitelist, the autonomy knobs, the admin hash when the caller
/// allows it, and [E123] a scripted raptor's own `RAPTOR_<NAME>` secret, so a
/// raptor's key survives the "new instance, import the bundle" upgrade path.
fn merge_allows(k: &str, allow_admin_hash: bool) -> bool {
    MANAGED_KEYS.iter().any(|(mk, _, _, _, _)| *mk == k)
        || (allow_admin_hash && k == "DRADIS_ADMIN_HASH")
        || k.starts_with("LLM_")    // autonomy knobs persisted by put_autonomy
        || is_raptor_secret_key(k)
}

fn merge_secrets(secrets: &BTreeMap<String, String>, allow_admin_hash: bool) -> std::io::Result<usize> {
    let mut map = read_secrets();
    let mut imported = 0usize;
    for (k, v) in secrets {
        if !merge_allows(k, allow_admin_hash) || v.is_empty() { continue; }
        map.insert(k.clone(), v.clone());
        std::env::set_var(k, v);
        imported += 1;
    }
    write_secrets(&map)?;
    Ok(imported)
}

/// The instance restore's entry to [`merge_secrets`]: the `secrets` object of the
/// config bundle carried inside a backup archive.
pub(crate) fn merge_bundle_secrets(bundle: &serde_json::Value) -> anyhow::Result<usize> {
    let secrets: BTreeMap<String, String> = bundle
        .get("secrets")
        .and_then(|s| serde_json::from_value(s.clone()).ok())
        .unwrap_or_default();
    Ok(merge_secrets(&secrets, false)?)
}

#[derive(Deserialize)]
struct ImportBundle {
    kind: Option<String>,
    schema_version: Option<u32>,
    venue: Option<String>,
    #[serde(default)]
    secrets: BTreeMap<String, String>,
    #[serde(default)]
    dynamic_config: serde_json::Value,
    #[serde(default)]
    squadron_configs: serde_json::Map<String, serde_json::Value>,
}

/// POST /api/setup/import — restore a bundle produced by `export_bundle` on a
/// (typically fresh) instance. Secrets are merged into the managed file and
/// process env; configs are round-tripped through `DynamicConfig` so fields
/// added since the export pick up defaults and removed fields are dropped
/// (serde is the migration subroutine). Follow with POST /api/setup/restart.
async fn import_bundle(Json(bundle): Json<ImportBundle>) -> Response {
    if bundle.kind.as_deref() != Some("dradis-config-bundle") {
        return (StatusCode::BAD_REQUEST,
                Json(json!({"error": "not a DRADIS config bundle"}))).into_response();
    }
    let ver = bundle.schema_version.unwrap_or(0);
    if ver == 0 || ver > BUNDLE_SCHEMA_VERSION {
        return (StatusCode::BAD_REQUEST,
                Json(json!({"error": format!(
                    "unsupported bundle schema_version {ver} (this build supports 1..={BUNDLE_SCHEMA_VERSION})")}))).into_response();
    }
    // Venue mismatch is a hard error: an intl bundle restored onto a US AMI
    // (or vice versa) would carry the wrong credential set.
    if let Some(v) = bundle.venue.as_deref() {
        if v != build_venue() {
            return (StatusCode::BAD_REQUEST,
                    Json(json!({"error": format!(
                        "bundle is for the '{v}' venue build but this instance is '{}'", build_venue())}))).into_response();
        }
    }

    // ── Secrets: merge managed + internal admin hash; never the session key ──
    let imported_secrets = match merge_secrets(&bundle.secrets, true) {
        Ok(n) => n,
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": format!("could not persist secrets: {e}")}))).into_response();
        }
    };

    // ── Configs: validate through the current schema, then persist ──────────
    let mut config_restored = false;
    let mut squadrons_restored = 0usize;
    if let Some(pool) = crate::helpers::db::pool() {
        if bundle.dynamic_config.is_object() {
            match serde_json::from_value::<crate::helpers::dynamic_config::DynamicConfig>(bundle.dynamic_config.clone()) {
                Ok(cfg) => {
                    if let Ok(migrated) = serde_json::to_string(&cfg) {
                        let old = crate::helpers::db::config_get(pool, "dynamic_config").await;
                        crate::helpers::db::config_set(pool, "dynamic_config", &migrated).await;
                        crate::helpers::db::record_config_change(
                            pool, "bundle_import", "full_snapshot", old.as_deref(), &migrated).await;
                        config_restored = true;
                    }
                }
                Err(e) => {
                    return (StatusCode::BAD_REQUEST,
                            Json(json!({"error": format!("dynamic_config invalid: {e}")}))).into_response();
                }
            }
        }
        // The global row is loaded ONCE, after it has been restored above, so the
        // squadron rows are reconciled against the bundle's own global config
        // rather than whatever this box happened to hold before the import.
        let restored_global = crate::helpers::dynamic_config::DynamicConfig::load_or_default().await;

        for (sid, v) in &bundle.squadron_configs {
            match serde_json::from_value::<crate::helpers::dynamic_config::DynamicConfig>(v.clone()) {
                Ok(mut cfg) => {
                    // A bundle can carry a mode divergence across machines, and
                    // one did: the 2026-08-29 export held global `ghost_mode:
                    // false` beside three squadron rows saying `true`, and
                    // restoring it verbatim put the new box straight back into
                    // simulated trading while every screen said LIVE. Correct it
                    // at import so the PERSISTED row is truthful — the read path
                    // enforces this too, but a stored value nobody honors is its
                    // own source of confusion.
                    let corrected = crate::helpers::dynamic_config::reconcile_global_semantics(
                        &mut cfg, &restored_global,
                    );
                    if !corrected.is_empty() {
                        warn!(
                            "📦 Bundle import: squadron '{}' disagreed with the bundle's global \
                             config on {:?} — reconciled to the global value.",
                            sid, corrected,
                        );
                    }
                    if let Ok(migrated) = serde_json::to_string(&cfg) {
                        crate::helpers::db::squadron_config_set(pool, sid, &migrated).await;
                        squadrons_restored += 1;
                    }
                }
                Err(e) => warn!("⚠️ Bundle import: squadron '{}' config invalid — skipped: {}", sid, e),
            }
        }
    } else if bundle.dynamic_config.is_object() || !bundle.squadron_configs.is_empty() {
        return (StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": "DB not ready — configs cannot be restored yet (secrets were saved)"}))).into_response();
    }

    info!("📦 Setup: bundle imported — {} secret(s), global config: {}, {} squadron config(s). Restart to apply.",
          imported_secrets, config_restored, squadrons_restored);
    Json(json!({
        "ok": true,
        "secrets_imported": imported_secrets,
        "dynamic_config_restored": config_restored,
        "squadron_configs_restored": squadrons_restored,
        "restart_required": true,
    })).into_response()
}

// ─── Config profiles (risk-posture presets) ──────────────────────────────────
//
// `src/profiles.json` is generated by `tools/generate-profiles.py` from the
// three `config.*.rs.example` files: each profile is a COMPLETE set of the
// runtime-tunable DynamicConfig fields, applied through the same validated
// `DynamicConfig::apply_patch_as` path as PATCH /api/config (live, audited in
// config_history, no restart). Safety floors still clamp on next load.

static PROFILES_JSON: &str = include_str!("../profiles.json");

fn profiles_value() -> serde_json::Value {
    serde_json::from_str(PROFILES_JSON)
        .expect("embedded profiles.json is valid (generated by tools/generate-profiles.py)")
}

/// GET /api/setup/profiles — profile metadata + full value sets (for preview).
///
/// Also reports the squadrons a `global_and_deployed` apply would touch, so the
/// UI can name them in the confirmation instead of making the operator guess.
async fn list_profiles() -> Response {
    let mut v = profiles_value();
    if let Some(obj) = v.as_object_mut() {
        obj.insert(
            "deployed_squadrons".to_string(),
            // Same target set the writes use, so the Setup dialog cannot tell an
            // operator "no squadrons are currently deployed, so this changes
            // nothing that is trading right now" while PATROLLING squadrons are
            // listed on the panel beside it — which is what it did on Kalshi and
            // Polymarket US, where the handle registry is always empty.
            json!(config_write_targets().await),
        );
    }
    Json(v).into_response()
}

/// Every squadron a config write should reach: live handles UNION persisted rows.
///
/// `registered_squadron_ids()` alone covered only the intl venue until
/// 2026-10-17: the Kalshi and Polymarket US traders did not register a live
/// handle, so the registry was empty on those builds and anything scoped to it
/// reported success over zero squadrons, which is how the profile picker came
/// to silently do nothing on two of the three venues this product sells. All
/// three loops register now; the union with the persisted rows stays, because a
/// row can exist for a squadron that is not flying this minute.
///
/// The Kalshi and US traders also reload their config from the DB every ~30s,
/// so the persisted row reaches them even without the live push.
async fn config_write_targets() -> Vec<String> {
    let mut ids = crate::helpers::dynamic_config::registered_squadron_ids();
    if let Some(pool) = crate::helpers::db::pool() {
        for id in crate::helpers::db::squadron_config_list(pool).await {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    ids
}

/// How far a profile apply reaches.
///
/// A deployed squadron reads its config from its OWN `squadron_configs` row
/// (`DynamicConfig::load_or_init_for_squadron`), and nothing in the CAG
/// subscribes to the global config broadcast. So a global-only apply is
/// invisible to every running patrol loop — which is why this defaults to
/// `GlobalAndDeployed`.
#[derive(Deserialize, Default, PartialEq, Eq, Clone, Copy, Debug)]
#[serde(rename_all = "snake_case")]
enum ProfileScope {
    /// Global config only. Seeds squadrons deployed LATER; changes nothing running now.
    GlobalOnly,
    /// Global config plus every currently-deployed squadron (default).
    #[default]
    GlobalAndDeployed,
}

#[derive(Deserialize)]
struct ApplyProfileRequest {
    name: String,
    #[serde(default)]
    scope: ProfileScope,
}

/// POST /api/setup/profiles/apply {"name":"balanced","scope":"global_and_deployed"}
///
/// Applies the profile as a COMPLETE replacement of the runtime-tunable field
/// set (profiles.json carries every such field), persists, and broadcasts so
/// live strategies pick it up within one tick. Attribution in config_history is
/// `profile_<name>` so the change is auditable/revertable.
///
/// The global write always happens — it is what `init_for_squadron` seeds future
/// squadrons from. When scope is `global_and_deployed` (the default) the same
/// values are then pushed into each deployed squadron's own config and live
/// handle, because that — not the global row — is what a running patrol loop
/// reads each tick.
async fn apply_profile(Json(req): Json<ApplyProfileRequest>) -> Response {
    use crate::helpers::dynamic_config::{self as dyncfg, DynamicConfig};

    let profiles = profiles_value();
    let Some(profile) = profiles["profiles"].get(&req.name) else {
        return (StatusCode::BAD_REQUEST,
            Json(json!({"error": format!("unknown profile '{}'", req.name)}))).into_response();
    };
    let patch = profile["values"].to_string();

    let Some(tx) = dyncfg::global_config_tx() else {
        return (StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "config broadcast not ready — try again shortly"}))).into_response();
    };
    let current = tx.borrow().clone();
    let actor = format!("profile_{}", req.name);
    let fields = profile["values"].as_object().map(|o| o.len()).unwrap_or(0);

    let new_cfg = match DynamicConfig::apply_patch_as(&current, &patch, &actor).await {
        Ok(cfg) => cfg,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("profile apply failed: {e}")}))).into_response(),
    };
    let _ = tx.send(new_cfg);
    info!("🎛️ Setup: applied '{}' profile ({} fields) to global config", req.name, fields);

    // Fan out to the squadrons that are actually trading.
    let mut squadrons_applied: Vec<String> = Vec::new();
    let mut squadron_errors: Vec<serde_json::Value> = Vec::new();
    if req.scope == ProfileScope::GlobalAndDeployed {
        for sid in config_write_targets().await {
            match DynamicConfig::apply_squadron_patch_as(&sid, &patch, &actor).await {
                Ok(_) => squadrons_applied.push(sid),
                Err(e) => {
                    warn!("⚠️ Setup: profile '{}' failed on squadron '{}': {}", req.name, sid, e);
                    squadron_errors.push(json!({"squadron": sid, "error": e.to_string()}));
                }
            }
        }
        info!("🎛️ Setup: profile '{}' fanned out to {} deployed squadron(s){}",
              req.name, squadrons_applied.len(),
              if squadron_errors.is_empty() { String::new() }
              else { format!(", {} failed", squadron_errors.len()) });
    }

    // Partial failure is reported explicitly rather than swallowed: a squadron
    // that kept its old values is still trading on them.
    let status = if squadron_errors.is_empty() { StatusCode::OK } else { StatusCode::MULTI_STATUS };
    (status, Json(json!({
        "ok": squadron_errors.is_empty(),
        "profile": req.name,
        "scope": match req.scope {
            ProfileScope::GlobalOnly => "global_only",
            ProfileScope::GlobalAndDeployed => "global_and_deployed",
        },
        "fields_applied": fields,
        "squadrons_applied": squadrons_applied,
        "squadron_errors": squadron_errors,
    }))).into_response()
}

// ─── AI autonomy (LLM config-patch policy) ───────────────────────────────────

/// GET /api/setup/autonomy — current autonomy tier, kill switch, breaker state,
/// and the effective policy knobs. Values live in env (secrets-file backed) and
/// are re-read by the policy engine every advisory cycle, so changes here apply
/// live — no restart needed.
async fn get_autonomy() -> Response {
    use crate::helpers::llm_policy::{breaker_demoted, PolicyKnobs};
    let knobs = PolicyKnobs::from_env();
    let tier = std::env::var("LLM_AUTONOMY_TIER")
        .ok().and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|t| (1..=3).contains(t))
        .unwrap_or(1);
    Json(json!({
        "tier": tier,
        "kill_switch": knobs.kill_switch,
        "breaker_demoted": breaker_demoted(),
        "max_patches_per_hour": knobs.max_batches_per_hour,
        "max_delta_pct": knobs.max_delta_pct,
        "breaker_drawdown_usdc": knobs.breaker_drawdown_usdc,
        "breaker_window_secs": knobs.breaker_window_secs,
    })).into_response()
}

#[derive(Deserialize)]
struct PutAutonomy {
    tier: Option<i64>,
    kill_switch: Option<bool>,
    /// Clear a circuit-breaker demotion after reviewing the reverted changes.
    reset_breaker: Option<bool>,
}

/// PUT /api/setup/autonomy — set the autonomy tier and/or kill switch
/// (persisted to the secrets file, applied to process env immediately), and
/// optionally reset a circuit-breaker demotion.
async fn put_autonomy(Json(body): Json<PutAutonomy>) -> Response {
    if let Some(t) = body.tier {
        if !(1..=3).contains(&t) {
            return (StatusCode::BAD_REQUEST,
                    Json(json!({"error": "tier must be 1, 2, or 3"}))).into_response();
        }
    }
    let mut map = read_secrets();
    if let Some(t) = body.tier {
        map.insert("LLM_AUTONOMY_TIER".to_string(), t.to_string());
        std::env::set_var("LLM_AUTONOMY_TIER", t.to_string());
        info!("🤖 Setup: LLM autonomy tier set to {} via UI", t);
    }
    if let Some(k) = body.kill_switch {
        let v = if k { "1" } else { "0" };
        map.insert("LLM_AUTONOMY_KILL".to_string(), v.to_string());
        std::env::set_var("LLM_AUTONOMY_KILL", v);
        info!("🤖 Setup: LLM autonomy kill switch {} via UI", if k { "ENGAGED" } else { "cleared" });
    }
    if body.reset_breaker == Some(true) {
        crate::helpers::llm_policy::reset_breaker_demotion();
        info!("🧯 Setup: LLM autonomy circuit-breaker demotion cleared via UI");
    }
    if (body.tier.is_some() || body.kill_switch.is_some()) && write_secrets(&map).is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": "failed to persist autonomy settings"}))).into_response();
    }
    get_autonomy().await
}

// ─── Router ──────────────────────────────────────────────────────────────────

/// Routes that require an admin session (or first-boot wizard mode).
/// Nested inside the protected router in `server.rs`, so `X-API-Key` and the
/// read-only demo gate stack on top.
pub fn admin_routes() -> Router {
    Router::new()
        .route("/api/setup/credentials", get(get_credentials).put(put_credentials))
        .route("/api/setup/raptors",     get(get_raptor_sources))
        .route("/api/setup/admin",       post(set_admin))
        .route("/api/setup/test",        post(test_connection))
        .route("/api/setup/venue",       put(put_venue))
        .route("/api/setup/restart",     post(restart))
        .route("/api/setup/export",      get(export_bundle))
        .route("/api/setup/import",      post(import_bundle))
        .route("/api/setup/autonomy",    get(get_autonomy).put(put_autonomy))
        .route("/api/setup/profiles",    get(list_profiles))
        .route("/api/setup/profiles/apply", post(apply_profile))
        .layer(axum::middleware::from_fn(require_admin))
}

/// Routes callable before login: status probe and the login exchange itself.
pub fn public_routes() -> Router {
    Router::new()
        .route("/api/setup/status", get(get_status))
        .route("/api/setup/acknowledge", post(acknowledge_alpha))
        .route("/api/auth/login",   post(login))
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_community_update_switch_needs_no_restart() {
        assert!(!super::needs_restart(&["COMMUNITY_UPDATE_CHECK".into()]));
        // A switch shows its own state; a secret shows its tail; a setting shows whole.
        assert_eq!(super::masked_hint("bool", "true"), "true");
        assert_eq!(super::masked_hint("bool", "false"), "false");
        assert_eq!(super::masked_hint("bool01", "1"), "1");
        assert_eq!(super::masked_hint("setting", "btc,eth,sol"), "btc,eth,sol");
        assert_eq!(super::masked_hint("text", "sk-live-abcdef"), "…cdef");
        assert_eq!(super::masked_hint("text", "abc"), "•••");
        assert!(!super::needs_restart(&["COMMUNITY_UPDATE_CHECK (removed)".into()]));
        assert!(super::needs_restart(&["COMMUNITY_UPDATE_CHECK".into(), "TELEGRAM_CHAT_ID".into()]));
        assert!(super::needs_restart(&["KALSHI_API_KEY_ID".into()]));
    }

    use super::*;

    /// Every embedded profile must be a complete, currently-valid DynamicConfig
    /// value set: parseable, covering every serialized field (so a profile is a
    /// full seed, not a partial patch), with no unknown keys (schema drift ⇒
    /// re-run tools/generate-profiles.py).
    #[test]
    fn embedded_profiles_match_config_schema() {
        let profiles = profiles_value();
        let schema = serde_json::to_value(
            crate::helpers::dynamic_config::DynamicConfig::default()).unwrap();
        let schema_keys: std::collections::BTreeSet<&str> =
            schema.as_object().unwrap().keys().map(|k| k.as_str()).collect();

        let map = profiles["profiles"].as_object().expect("profiles map");
        assert_eq!(map.len(), 3, "expected conservative/balanced/aggressive");
        for (name, profile) in map {
            let values = profile["values"].as_object().expect("values object");
            let keys: std::collections::BTreeSet<&str> =
                values.keys().map(|k| k.as_str()).collect();
            // `ghost_mode` is deliberately absent: a profile expresses risk
            // appetite, not whether real money moves. Leaving it in meant a new
            // operator taking the Setup view's own advice — "start with
            // conservative" — silently disarmed simulation, because
            // `apply_profile` patches every field a profile declares. Asserted
            // as an exact set so a genuine omission still fails here.
            //
            // `collateral_sweep_enabled` is absent for the same reason: it
            // decides whether DRADIS moves the operator's funds on-chain, and a
            // profile switch must not quietly flip that either way.
            //
            // The sports line ledger's fields are absent too: they decide whether
            // research data is collected and carry the operator's own Odds API
            // account settings, neither of which is risk appetite.
            //
            // Bookline's board lane is a measurement lane off that ledger (it
            // never reaches a venue), so its switch, its sanity bound and its
            // own copies of the Bookline parameters (every `bookline_board_*`
            // key) are excluded for the same reason: what an operator is
            // trying against the whole board is not risk appetite.
            //
            // `helm_live_enabled` is absent for the `ghost_mode` reason exactly:
            // it decides whether the operator's own Helm intents place real
            // orders, ships off, and is turned on deliberately. A profile
            // switch must never arm it. The other Helm knobs (its kill switch,
            // exposure cap, open-intent limit, windows) are risk appetite and
            // are in every profile.
            // A risk profile may set how strict a gate is. It may never turn a
            // gate OFF: applying "aggressive" must not silently disable a safety
            // check, which is why `helm_live_enabled` and
            // `helm_fee_verdict_enforce` are here while the two fee ceilings
            // they govern are profile-settable like any other risk dial.
            // `custom_vipers` [E86]: the operator's own scripted vipers, whose
            // switches (Live above all) only the operator sets, per viper.
            const NOT_IN_PROFILES: &[&str] = &[
                "ghost_mode", "collateral_sweep_enabled", "helm_live_enabled", "custom_vipers",
                "helm_fee_verdict_enforce",
                "sports_ledger_enabled", "sports_ledger_leagues", "sports_ledger_snapshot_offsets_mins",
                "sports_ledger_credit_reserve", "sports_ledger_quota_reset_day",
                // [E95] Which markets a squadron flies is the instance's shape,
                // not a risk posture: applying a profile never adds or drops the
                // ultra-short market.
                "ultra_short_market_enabled",
                // [E132] The Closing Sniper ships on for a fresh install and off
                // for an install that predates it; a profile must neither arm it
                // on an existing (possibly real-money) instance nor switch off
                // the one a new operator is watching. Its sizing knobs are in
                // every profile like any viper's.
                "sniper_enabled",
                // [E132] The sniper's entry window is a venue default (600 s on
                // Polymarket International, whose favorites leave the band
                // early; 300 s elsewhere), so no venue-neutral profile sets it.
                "sniper_window_secs",
                // [E132] Likewise its hold time (30 s on Polymarket International,
                // whose favorites cross the band in under a minute; 120 s elsewhere).
                "sniper_hold_secs",
                // [E130] The book tape is research recording the operator
                // turns on; no risk posture has an opinion about it.
                "book_tape_enabled",
                "book_tape_retention_days",
                // Polymarket US's taker rate is the operator's fee tier, set by
                // their own 30-day volume since 2026-11-06: an account fact, so
                // applying a profile never resets it.
                "us_taker_fee_rate",
                // The daily drawdown limit is the operator's own loss tolerance
                // for the account; applying a profile never moves it (0 keeps
                // the profile's compiled limit anyway).
                "max_daily_drawdown_usdc",
                // [E113] The entry cutoff is the operator's own call about how
                // close to a market's end this instance still opens positions,
                // set for a script's needs, not a risk posture; applying a
                // profile never moves it (0 keeps the venue default anyway).
                "entry_cutoff_secs",
                // [E102a] Whether a squadron is held is the operator's per-squadron
                // decision; a profile must never arm or hold anything.
                "squadron_held",
                "held_reviewed",
            ];
            // `autoscale_` [E91]: the capital auto-scaler is the operator's sizing
            // policy across every profile, so applying a profile never arms,
            // disarms or retunes it.
            const NOT_IN_PROFILES_PREFIXES: &[&str] = &["bookline_board_", "autoscale_"];
            let excluded_key = |k: &str| NOT_IN_PROFILES.contains(&k) || NOT_IN_PROFILES_PREFIXES.iter().any(|p| k.starts_with(p));
            let missing: Vec<_> = schema_keys
                .difference(&keys)
                .filter(|k| !excluded_key(k))
                .collect();
            let unknown: Vec<_> = keys.difference(&schema_keys).collect();
            let leaked: Vec<_> = keys.iter().filter(|k| NOT_IN_PROFILES_PREFIXES.iter().any(|p| k.starts_with(p))).collect();
            assert!(leaked.is_empty(), "profile '{name}' declares {leaked:?}, which must never be part of a profile");
            for excluded in NOT_IN_PROFILES {
                assert!(
                    !keys.contains(excluded),
                    "profile '{name}' declares '{excluded}', which must never be part of a profile",
                );
            }
            assert!(missing.is_empty(), "profile '{name}' missing fields: {missing:?}");
            assert!(unknown.is_empty(), "profile '{name}' has unknown fields: {unknown:?}");
            // Full deserialization proves every value has the right type.
            let mut base = schema.clone();
            for (k, v) in values { base[k] = v.clone(); }
            serde_json::from_value::<crate::helpers::dynamic_config::DynamicConfig>(base)
                .unwrap_or_else(|e| panic!("profile '{name}' invalid: {e}"));
        }
    }

    /// The bundle migration guarantee: a config exported from an OLDER build
    /// (fields added since then carry `#[serde(default)]` — repo convention)
    /// or a NEWER build (extra fields → ignored by serde) must deserialize
    /// into the current DynamicConfig schema.
    #[test]
    fn bundle_config_migration_roundtrip() {
        let current = crate::helpers::dynamic_config::DynamicConfig::default();
        let mut old = serde_json::to_value(&current).unwrap();
        let obj = old.as_object_mut().unwrap();
        // Old export: a field added later (has #[serde(default)]) is absent…
        assert!(obj.remove("maker_min_spread").is_some());
        // …and a future export carries a field this build doesn't know.
        obj.insert("field_from_the_future".into(), serde_json::json!(42));
        obj.insert("ghost_mode".into(), serde_json::json!(true));

        let cfg: crate::helpers::dynamic_config::DynamicConfig =
            serde_json::from_value(old).expect("cross-version config must deserialize");
        assert!(cfg.ghost_mode);
        // Missing defaulted field picked up its compile-time default.
        assert_eq!(cfg.maker_min_spread, crate::config::MAKER_MIN_SPREAD);

        // Round-trip through the current schema drops the unknown field.
        let migrated = serde_json::to_value(&cfg).unwrap();
        assert!(migrated.get("field_from_the_future").is_none());
    }

    #[test]
    fn token_roundtrip_and_expiry() {
        std::env::set_var("DRADIS_DATA_DIR", std::env::temp_dir().join("dradis-setup-test").to_str().unwrap());
        let t = issue_token();
        assert!(verify_token(&t));
        assert!(!verify_token("12345.deadbeef"));
        assert!(!verify_token("garbage"));
        // Expired token: forge payload in the past with a valid MAC.
        let past = (chrono::Utc::now().timestamp() - 10).to_string();
        let mut mac = HmacSha256::new_from_slice(&session_key()).unwrap();
        mac.update(past.as_bytes());
        let expired = format!("{}.{}", past, hex_encode(&mac.finalize().into_bytes()));
        assert!(!verify_token(&expired));
        let _ = std::fs::remove_dir_all(std::env::temp_dir().join("dradis-setup-test"));
    }

    #[test]
    fn password_hash_roundtrip() {
        // Derived from runtime entropy rather than written down. An earlier
        // version split a literal across an array and joined it, on the theory
        // that static analysis would not reassemble it; code scanning flagged
        // it anyway, which is the right outcome — obfuscating a credential
        // hides it from the reader without hiding it from the scanner, and a
        // literal here is indistinguishable from a real one that leaked. The
        // test asserts nothing about the value, only that hashing and
        // verification round-trip, so no fixed string is needed at all.
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock before the Unix epoch")
            .as_nanos();
        let pw = format!("setup-roundtrip-{}-{nonce}", std::process::id());

        let h = hash_password(&pw).unwrap();
        assert!(verify_password(&pw, &h), "the password that was hashed must verify");

        // Derived from `pw` so it cannot collide with it, and is not a literal.
        assert!(
            !verify_password(&format!("{pw}-mismatch"), &h),
            "a different password must not verify",
        );
    }

    /// A rejected Setup password must say which password was rejected.
    ///
    /// The operator who hit this had passed the Control Tower login (the
    /// instance ID) and read a silent re-prompt as that credential having
    /// stopped working. The body names the Setup password, and the `code`
    /// is what the UI keys its copy on, so both are pinned here.
    #[test]
    fn a_wrong_setup_password_names_the_password_it_rejected() {
        let body = bad_password_body();
        assert_eq!(body["code"], "bad_password");
        let msg = body["error"].as_str().unwrap();
        assert!(msg.contains("Setup password"), "must name the Setup password: {msg}");
        assert!(msg.contains("not the Control Tower login"), "must rule out the documented credential: {msg}");
    }

    /// A config bundle must not carry this box's identity to another box.
    ///
    /// The admin hash used to travel, and it locked an operator out of their own
    /// instance on 2026-09-01. The documented upgrade path is export-then-import
    /// onto a NEW instance whose firstboot password is its own EC2 id — and the
    /// import silently replaced that with the old box's hash, so the instructions
    /// and the reality disagreed and argon2id made the old password unrecoverable.
    ///
    /// Asserted against `INTERNAL_KEYS` rather than a literal list so a key added
    /// there is covered here automatically, which is the property that failed:
    /// `DRADIS_SESSION_KEY` was excluded by name and `DRADIS_ADMIN_HASH` was not.
    #[test]
    fn the_export_bundle_excludes_every_internal_key() {
        let mut secrets: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
        secrets.insert("POLYMARKET_PRIVATE_KEY".into(), "operator-setting".into());
        for k in INTERNAL_KEYS {
            secrets.insert((*k).to_string(), format!("{k}-value"));
        }

        // Mirrors the filter in `export_bundle`.
        let exported: Vec<&String> = secrets
            .keys()
            .filter(|k| !INTERNAL_KEYS.contains(&k.as_str()))
            .collect();

        for k in INTERNAL_KEYS {
            assert!(
                !exported.iter().any(|e| e.as_str() == *k),
                "{k} must never leave this box in a bundle — a new instance mints its own",
            );
        }
        assert!(
            exported.iter().any(|e| e.as_str() == "POLYMARKET_PRIVATE_KEY"),
            "the operator's venue credentials MUST still travel; that is what a bundle is for",
        );
    }

    /// [E123] A scripted raptor's own secret travels in a backup and comes back
    /// on restore; anything else outside the whitelist is still dropped. Pure:
    /// the secrets file itself is process-global and other tests write it.
    #[test]
    fn a_raptor_secret_is_merged_on_restore_and_an_unknown_key_is_not() {
        assert!(is_raptor_secret_key("RAPTOR_WEATHER_KEY"));
        for bad in ["RAPTOR_", "RAPTOR_lower", "RAPTOR_x-y", "KALSHI_PRIVATE_KEY", "raptor_x"] {
            assert!(!is_raptor_secret_key(bad), "{bad}");
        }
        assert!(merge_allows("RAPTOR_WEATHER_KEY", false));
        assert!(merge_allows("ODDS_API_KEY", false), "a managed raptor key merges as before");
        assert!(!merge_allows("SOME_OTHER_THING", false));
        assert!(!merge_allows("DRADIS_SESSION_KEY", true), "the session key never travels");
        assert!(merge_allows("DRADIS_ADMIN_HASH", true) && !merge_allows("DRADIS_ADMIN_HASH", false));
    }

    #[test]
    fn managed_key_whitelist_rejects_internal() {
        for k in INTERNAL_KEYS {
            assert!(!MANAGED_KEYS.iter().any(|(mk, _, _, _, _)| mk == k));
        }
    }

    /// Every managed key must declare a control the Setup panel can draw.
    ///
    /// `kind` decides between a credential box and a yes/no switch. A typo
    /// silently falls through to a text box, which is what made turning the AI
    /// advisor on require typing the word "true".
    #[test]
    fn every_managed_key_declares_a_known_kind() {
        for (key, _, _, _, kind) in MANAGED_KEYS {
            assert!(
                matches!(*kind, "text" | "bool" | "bool01" | "setting"),
                "{key} declares unknown kind '{kind}' — it would render as a text box",
            );
        }
    }

    /// The two settings-shaped keys must stay switches, and must persist the
    /// form their own readers parse: ENABLE_LLM_ADVISOR is parsed as a bool,
    /// KALSHI_DEMO is compared against "1".
    #[test]
    fn the_yes_no_keys_are_switches() {
        let kind = |want: &str| MANAGED_KEYS.iter()
            .find(|(k, _, _, _, _)| *k == want)
            .map(|(_, _, _, _, kd)| *kd);
        assert_eq!(kind("ENABLE_LLM_ADVISOR"), Some("bool"));
        assert_eq!(kind("KALSHI_DEMO"), Some("bool01"));
    }

    /// Every venue-scoped credential must be filed under a scope string that
    /// `build_venue()` can actually return, and the venue this binary was built
    /// for must own at least one credential row.
    ///
    /// This is the regression guard for the defect that blocked the first
    /// multi-venue AMI: `build_venue()` reported "us" on a Kalshi build and
    /// `MANAGED_KEYS` had no Kalshi rows at all, so a Kalshi instance booted
    /// showing Polymarket US fields and offered no way to enter its own keys.
    #[test]
    fn every_venue_scope_is_reachable_and_the_running_venue_is_configurable() {
        const KNOWN: &[&str] = &["intl", "us", "kalshi", "shared"];
        for (key, _, scope, _, _) in MANAGED_KEYS {
            assert!(
                KNOWN.contains(scope),
                "credential '{key}' has scope '{scope}', which no build reports",
            );
        }
        let venue = build_venue();
        assert!(
            MANAGED_KEYS.iter().any(|(_, _, scope, panel, _)| *scope == venue && *panel == "venue"),
            "venue '{venue}' has no credential rows — its Setup card renders empty",
        );
    }

    /// Every key a Raptor advertises must be a managed credential filed under
    /// the "raptor" panel. Without this, adding a Raptor whose key is missing
    /// from `MANAGED_KEYS` renders an input that `put_credentials` then rejects
    /// as un-managed — a dead field the operator cannot diagnose.
    #[test]
    fn raptor_sources_reference_managed_raptor_keys() {
        for r in RAPTOR_SOURCES {
            for k in r.keys {
                let entry = MANAGED_KEYS.iter().find(|(mk, _, _, _, _)| mk == k);
                let (_, _, _, panel, _) = entry.unwrap_or_else(|| {
                    panic!("Raptor '{}' references unmanaged key '{}' — add it to MANAGED_KEYS", r.id, k)
                });
                assert_eq!(
                    *panel, "raptor",
                    "key '{}' is used by Raptor '{}' but filed under the '{}' panel",
                    k, r.id, panel,
                );
            }
        }
    }

    /// A Raptor that needs a third-party key must tell the operator where to
    /// get one — otherwise the card shows an input with no way to fill it.
    /// Conversely a keyless Raptor must NOT link out, since there is nothing
    /// to sign up for.
    #[test]
    fn raptors_needing_keys_link_to_key_generation() {
        for r in RAPTOR_SOURCES {
            if r.keys.is_empty() {
                assert!(
                    r.signup_url.is_none(),
                    "Raptor '{}' needs no keys but offers a signup link", r.id,
                );
            } else {
                let url = r.signup_url.unwrap_or_else(|| {
                    panic!("Raptor '{}' requires {:?} but has no signup_url", r.id, r.keys)
                });
                assert!(
                    url.starts_with("https://"),
                    "Raptor '{}' signup_url must be https, got '{}'", r.id, url,
                );
            }
        }
    }

    /// A Raptor's `poll_field` must name a real, schema-registered config key.
    /// Without this a typo renders a cadence input that PATCHes a field the
    /// engine never reads — the control appears to work and changes nothing.
    #[test]
    fn raptor_poll_fields_are_registered_config_keys() {
        let schema = crate::api::config_schema::config_schema();
        for r in RAPTOR_SOURCES {
            for field in r.poll_field.iter().copied().chain(r.selector_fields.iter().copied()) {
                assert!(
                    schema.iter().any(|f| f.key == field),
                    "Raptor '{}' names config field '{}', which is not in config_schema()",
                    r.id, field,
                );
            }
        }
    }

    /// A cadence control without a quota is a number with no consequence shown.
    /// If a Raptor is tunable it must also state the allowance the operator is
    /// spending, and the period must be one the UI knows how to multiply out.
    #[test]
    fn tunable_raptors_declare_a_quota() {
        for r in RAPTOR_SOURCES {
            if r.poll_field.is_none() { continue; }
            let (n, period) = r.free_quota.unwrap_or_else(|| {
                panic!("Raptor '{}' is poll-tunable but declares no free_quota", r.id)
            });
            assert!(n > 0, "Raptor '{}' has a non-positive quota {}", r.id, n);
            assert!(
                matches!(period, "day" | "month"),
                "Raptor '{}' quota period '{}' is not one the UI can convert", r.id, period,
            );
        }
    }

    /// Tiers drive the UI badges, so an unrecognized value would render blank.
    /// A pasted PEM is multi-line, but the secrets file is one KEY=value per
    /// line. Escaping on write and unescaping on read must round-trip it
    /// exactly, or Kalshi request signing fails with a key that looks present.
    #[test]
    fn a_multiline_pem_survives_the_secrets_round_trip() {
        let pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA7x+m\nQmFzZTY0TGluZQ==\n-----END RSA PRIVATE KEY-----";
        let mut map = BTreeMap::new();
        map.insert("KALSHI_PRIVATE_KEY".to_string(), pem.to_string());
        map.insert("KALSHI_API_KEY_ID".to_string(), "abc-123".to_string());

        // Reproduce exactly what write_secrets emits.
        let mut file = String::from("# header\n");
        for (k, v) in &map {
            file.push_str(&format!("{}={}\n", k, escape_secret(v)));
        }
        // The whole point: every credential occupies exactly one line.
        assert_eq!(file.lines().count(), 3, "escaped secrets must be single-line:\n{file}");

        let back = parse_secrets(&file);
        assert_eq!(back.get("KALSHI_PRIVATE_KEY").map(String::as_str), Some(pem));
        assert_eq!(back.get("KALSHI_API_KEY_ID").map(String::as_str), Some("abc-123"));
    }

    /// Instances configured before escaping existed have a raw multi-line PEM
    /// on disk. Reading must glue it back together rather than returning the
    /// BEGIN line alone — otherwise the operator has to re-enter a credential
    /// they already saved, with no indication that anything is wrong.
    #[test]
    fn a_legacy_multiline_pem_is_recovered_not_truncated() {
        let file = "# DRADIS managed secrets\n\
                    KALSHI_API_KEY_ID=abc-123\n\
                    KALSHI_PRIVATE_KEY=-----BEGIN RSA PRIVATE KEY-----\n\
                    MIIEowIBAAKCAQEA7x+m\n\
                    QmFzZTY0TGluZQ==\n\
                    -----END RSA PRIVATE KEY-----\n\
                    POLYGON_RPC_URL=https://example.invalid\n";
        let back = parse_secrets(file);

        let pem = back.get("KALSHI_PRIVATE_KEY").expect("PEM must be recovered");
        assert!(pem.starts_with("-----BEGIN RSA PRIVATE KEY-----"));
        assert!(pem.ends_with("-----END RSA PRIVATE KEY-----"), "PEM was truncated: {pem:?}");
        assert!(pem.contains("MIIEowIBAAKCAQEA7x+m"), "PEM body lost: {pem:?}");

        // Keys on either side of the PEM must still be readable.
        assert_eq!(back.get("KALSHI_API_KEY_ID").map(String::as_str), Some("abc-123"));
        assert_eq!(back.get("POLYGON_RPC_URL").map(String::as_str), Some("https://example.invalid"));

        // And the base64 line ending in `==` must not have become a key.
        assert!(!back.contains_key("QmFzZTY0TGluZQ"), "base64 padding was parsed as a key: {back:?}");
    }

    /// Escaping must not corrupt an ordinary secret that contains a backslash.
    #[test]
    fn a_backslash_in_a_password_is_preserved() {
        for original in ["p\\ssw0rd", "back\\\\slash", "trailing\\", "line1\nline2"] {
            let round = unescape_secret(&escape_secret(original));
            assert_eq!(round, original, "round trip lost data for {original:?}");
        }
    }

    #[test]
    fn base64_lines_are_not_mistaken_for_keys() {
        assert!(is_env_key("KALSHI_PRIVATE_KEY"));
        assert!(is_env_key("RUST_LOG"));
        assert!(!is_env_key("MIIEowIBAAKCAQEA"), "mixed-case base64 is not a key name");
        assert!(!is_env_key("7x9abc"));
        assert!(!is_env_key(""));
    }

    /// The QA failure this exists for: the Setup field was a single-line
    /// `<input>`, so the browser stripped every newline out of a pasted PEM
    /// before it reached the server. The key looked set, and signing failed.
    #[test]
    fn a_pem_whose_newlines_were_stripped_is_rebuilt() {
        let canonical = "-----BEGIN RSA PRIVATE KEY-----\n\
                         MIIEowIBAAKCAQEA7x+mQmFzZTY0TGluZVdpdGhTaXh0eUZvdXJDaGFyc0hlcmVY\n\
                         QmFzZTY0TGluZQ==\n\
                         -----END RSA PRIVATE KEY-----";

        // Same key, damaged the ways a paste actually gets damaged.
        let one_line = canonical.replace('\n', "");
        let spaces   = canonical.replace('\n', " ");
        let crlf     = canonical.replace('\n', "\r\n");

        for (name, damaged) in [("stripped", one_line), ("spaces", spaces), ("crlf", crlf)] {
            let fixed = normalize_pem(&damaged);
            assert_eq!(fixed, canonical, "{name} was not repaired");
        }
    }

    /// Repair must be idempotent — a good key stays byte-identical.
    #[test]
    fn a_canonical_pem_is_left_alone() {
        let canonical = "-----BEGIN PRIVATE KEY-----\nQmFzZTY0TGluZQ==\n-----END PRIVATE KEY-----";
        assert_eq!(normalize_pem(canonical), canonical);
        assert_eq!(normalize_pem(&normalize_pem(canonical)), canonical);
    }

    /// Anything that is not a PEM passes through untouched, so this is safe to
    /// apply without knowing what a credential contains.
    #[test]
    fn a_non_pem_value_is_untouched() {
        for v in ["sk-ant-api03-abc123", "", "   ", "-----BEGIN but no end marker"] {
            assert_eq!(normalize_pem(v), v, "mangled a non-PEM value: {v:?}");
        }
    }

    /// The body must survive the round trip exactly — a dropped or added
    /// character yields a key that parses and then produces invalid signatures.
    #[test]
    fn the_key_body_is_preserved_exactly() {
        let body = "QmFzZTY0TGluZQ==QmFzZTY0TGluZQ==QmFzZTY0TGluZQ==QmFzZTY0TGluZQ==EXTRA";
        let fixed = normalize_pem(&format!("-----BEGIN X-----{body}-----END X-----"));
        let recovered: String = fixed
            .lines()
            .filter(|l| !l.starts_with("-----"))
            .collect();
        assert_eq!(recovered, body);
        // And it must actually wrap, not sit on one line.
        assert!(fixed.lines().count() > 3, "body was not wrapped: {fixed}");
    }

    #[test]
    fn only_pem_credentials_are_flagged_multiline() {
        assert!(is_pem_key("KALSHI_PRIVATE_KEY"));
        assert!(!is_pem_key("POLYMARKET_PRIVATE_KEY"), "hex wallet key is single-line");
        assert!(!is_pem_key("LLM_API_KEY"));
    }

    /// The jurisdiction acknowledgment must never be recorded against a venue
    /// nobody chose.
    ///
    /// `acknowledge_alpha` stamps the record with `build_venue()` and is
    /// write-once — "the first acknowledgment is the record of legal
    /// significance". While first boot seeded a default of Polymarket
    /// International, a US buyer was shown a gate saying the International CLOB
    /// is not available to US persons, had to accept it to proceed, and filed a
    /// permanent acknowledgment against a venue they may not legally trade.
    ///
    /// The fix is an ordering one and lives partly in the Control Tower, so this
    /// asserts the contract the UI depends on: a status payload carries the flag
    /// that lets the front end know whether a choice has actually been made.
    /// Choosing the venue the engine already runs must still RECORD the choice.
    ///
    /// `put_venue` used to short-circuit on `requested == build_venue()` and
    /// return `ok: true` without writing anything. Harmless while the venue file
    /// always existed; broken once its absence became the signal to ask. A fresh
    /// instance runs the intl fallback, so an operator picking Polymarket
    /// International got a success response, no file written, `venue_selected`
    /// stuck at false, and a first-run chooser that span forever.
    ///
    /// Asserted at source level because the failure is control flow — a unit test
    /// of the write path cannot catch a `return` that skips it.
    #[test]
    fn put_venue_records_the_choice_even_when_it_matches_the_running_venue() {
        let src = include_str!("setup.rs");
        let body = src.split("async fn put_venue(").nth(1).expect("put_venue must exist");
        let write_at = body.find("std::fs::write(&path").expect("put_venue must write the venue file");
        let head = &body[..write_at];

        // Early returns are fine — a single-venue image, an unavailable venue, a
        // failed mkdir. What is NOT fine is returning SUCCESS without writing:
        // that is exactly the shape of the bug, an `ok: true` the caller believes
        // while nothing was recorded.
        let lines: Vec<&str> = head.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            if !line.trim().starts_with("return ") { continue; }
            let stmt: String = lines[i..lines.len().min(i + 6)].join(" ");
            assert!(
                !stmt.contains("\"ok\": true"),
                "put_venue returns success before writing the venue file:\n  {}\n\
                 Choosing the already-running venue must still be recorded — its absence \
                 is what tells the Control Tower to keep asking.",
                line.trim(),
            );
        }
    }

    #[test]
    fn status_reports_whether_a_venue_was_actually_chosen() {
        // Deliberately path-based rather than env-based: DRADIS_DATA_DIR is
        // process-global and these tests run in parallel.
        let dir = std::env::temp_dir()
            .join(format!("dradis-venue-sel-{}-{:?}", std::process::id(), std::thread::current().id()));
        std::fs::create_dir_all(&dir).unwrap();
        let f = dir.join("venue");

        assert!(!venue_selected_at(&f), "no file means no choice has been made");

        std::fs::write(&f, "   \n").unwrap();
        assert!(!venue_selected_at(&f), "a blank file is not a choice either");

        std::fs::write(&f, "kalshi\n").unwrap();
        assert!(venue_selected_at(&f), "a written venue is a choice");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A raptor whose feed is unavailable in some region must say so on its
    /// card. Binance's 451 block is invisible from the developer's own
    /// deployment in eu-west-1 and universal for a US customer, which is the
    /// worst combination — the person who would notice never sees it.
    #[test]
    fn geo_restricted_raptors_explain_themselves() {
        for r in RAPTOR_SOURCES {
            if r.source.contains("Binance") {
                let note = r.region_note.unwrap_or_else(|| panic!(
                    "Raptor '{}' reads Binance, which geo-blocks US IPs — it needs a region_note \
                     saying what happens instead", r.id));
                assert!(
                    note.contains("451"),
                    "Raptor '{}' region_note should name the HTTP 451 block so an operator can \
                     match it to what they see in the log", r.id,
                );
            }
        }
    }

    #[test]
    fn raptor_tiers_are_known_values() {
        for r in RAPTOR_SOURCES {
            assert!(
                matches!(r.tier, "required" | "recommended" | "optional"),
                "Raptor '{}' has unknown tier '{}'", r.id, r.tier,
            );
        }
    }

    /// Conversely, every "raptor"-panel credential must be claimed by at least
    /// one Raptor — otherwise it appears in no card and is unreachable in the UI.
    #[test]
    fn every_raptor_panel_key_belongs_to_a_raptor() {
        for (key, _, _, _, _) in MANAGED_KEYS.iter().filter(|(_, _, _, p, _)| *p == "raptor") {
            assert!(
                RAPTOR_SOURCES.iter().any(|r| r.keys.contains(key)),
                "credential '{}' is on the raptor panel but no Raptor in RAPTOR_SOURCES claims it",
                key,
            );
        }
    }
}
