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

//! [E139] The venue API drift canary: a daily read-only probe of every external
//! contract the engine depends on, run as its own binary (`dradis-canary`), never
//! by the engine.
//!
//! Every recent venue break would have failed a probe like this on its first day
//! (B170 sat dark five weeks). The probes reuse the engine's own slug and ticker
//! builders, URL builders, parsers and response types, so a builder that names a
//! market the venue no longer lists fails here too.
//!
//! **Read-only by construction.** The venue probes build no venue handle (the
//! handles own the order routes) and sign nothing but GETs on an allow-list of
//! account reads. Kalshi's `/portfolio/balance` is not on it: its rate limit is
//! one call a second per account, shared with any engine trading that account.
//!
//! The venue probes live beside each venue (`venues::<venue>::canary`) and are
//! dispatched by [`crate::venues::canary_checks`], so a build checks the venue it
//! was compiled for. The checks here are the venue-neutral ones.

use chrono::{DateTime, Utc};

/// One probe's outcome.
#[derive(Clone, Debug)]
pub struct Check {
    /// Short stable name, e.g. `gamma hourly btc`.
    pub name: String,
    /// What was asked, for the alert: a URL or a route, never a credential.
    pub endpoint: String,
    /// `Ok(detail)` or `Err(what went wrong)`.
    pub outcome: Result<String, String>,
}

impl Check {
    pub fn ok(name: impl Into<String>, endpoint: impl Into<String>, detail: impl Into<String>) -> Self {
        Self { name: name.into(), endpoint: endpoint.into(), outcome: Ok(detail.into()) }
    }

    pub fn fail(name: impl Into<String>, endpoint: impl Into<String>, why: impl Into<String>) -> Self {
        Self { name: name.into(), endpoint: endpoint.into(), outcome: Err(why.into()) }
    }

    /// From a probe result.
    pub fn of(name: impl Into<String>, endpoint: impl Into<String>, r: Result<String, String>) -> Self {
        Self { name: name.into(), endpoint: endpoint.into(), outcome: r }
    }

    pub fn passed(&self) -> bool {
        self.outcome.is_ok()
    }
}

/// The client every probe shares: a bounded timeout, and the generic
/// User-Agent (Cloudflare refuses reqwest's default with error 1010).
pub fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(20))
        .user_agent("research-client/1.0")
        .build()
        .unwrap_or_default()
}

/// GET `url` and parse it as JSON; the error names the status and the start of
/// the body, which is what tells a retired route (410) from a moved one (404).
pub async fn get_json(http: &reqwest::Client, url: &str) -> Result<serde_json::Value, String> {
    let resp = http.get(url).header("Accept", "application/json").send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {}", snippet(&text)));
    }
    serde_json::from_str(&text).map_err(|e| format!("JSON parse failed ({e}): {}", snippet(&text)))
}

/// The first 200 characters of a body, on one line.
pub fn snippet(s: &str) -> String {
    let one_line: String = s.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    one_line.chars().take(200).collect()
}

/// The venue-neutral checks: the Binance spot klines every build reads for
/// strikes and training, the signed community registry, and the alert channel
/// itself.
pub async fn shared_checks(http: &reqwest::Client, now: DateTime<Utc>) -> Vec<Check> {
    let mut out = Vec::new();

    // A minute that has closed, so the kline exists on every host.
    let minute = DateTime::from_timestamp((now.timestamp() / 60 - 2) * 60, 0).unwrap_or(now);
    let open = crate::helpers::time::binance_window_open(http, "BTCUSDT", minute).await;
    out.push(match open {
        Some(p) if p > rust_decimal::Decimal::ZERO => Check::ok("binance kline btc", "api/v3/klines BTCUSDT 1m", format!("open ${p}")),
        _ => Check::fail("binance kline btc", "api/v3/klines BTCUSDT 1m", "no host answered with a one-minute open"),
    });
    // The USDC pair the Chainlink fallback stands in (B171).
    let usdc = crate::helpers::time::usdc_pair("BTCUSDT");
    let open = crate::helpers::time::binance_window_open(http, &usdc, minute).await;
    out.push(match open {
        Some(p) if p > rust_decimal::Decimal::ZERO => Check::ok("binance kline btc usdc", format!("api/v3/klines {usdc} 1m"), format!("open ${p}")),
        _ => Check::fail("binance kline btc usdc", format!("api/v3/klines {usdc} 1m"), "no host answered with a one-minute open"),
    });

    let reg = crate::vipers::scripted::registry::probe_index().await;
    out.push(Check::of(
        "viper registry index",
        "dradis.live/api/vipers/index.json",
        reg.map(|i| {
            let engine = i.latest_engine.as_ref().map(|e| e.version.clone()).unwrap_or_else(|| "none".into());
            format!("{} vipers, signed {}, latest engine {engine}", i.vipers.len(), i.generated_at)
        }),
    ));

    out.push(telegram_me(http).await);
    out
}

/// Telegram `getMe`: the alert channel answers for this bot token. Skipped
/// (passes, saying so) when no token is configured.
async fn telegram_me(http: &reqwest::Client) -> Check {
    let name = "telegram getMe";
    let endpoint = "api.telegram.org getMe";
    let Some((token, _)) = telegram_target() else {
        return Check::ok(name, endpoint, "no TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID: alerts print only");
    };
    // The token is in the path, so the error must not echo the URL.
    match http.get(format!("https://api.telegram.org/bot{token}/getMe")).send().await {
        Ok(r) if r.status().is_success() => match r.json::<serde_json::Value>().await {
            Ok(v) if v["ok"].as_bool() == Some(true) => {
                Check::ok(name, endpoint, format!("bot @{}", v["result"]["username"].as_str().unwrap_or("?")))
            }
            Ok(_) => Check::fail(name, endpoint, "answered without ok: true"),
            Err(e) => Check::fail(name, endpoint, format!("unparsable answer: {}", e.without_url())),
        },
        Ok(r) => Check::fail(name, endpoint, format!("HTTP {}", r.status())),
        Err(e) => Check::fail(name, endpoint, e.without_url().to_string()),
    }
}

/// The alert channel, when both halves are configured.
fn telegram_target() -> Option<(String, String)> {
    let token = std::env::var("TELEGRAM_BOT_TOKEN").ok().filter(|v| !v.trim().is_empty())?;
    let chat = std::env::var("TELEGRAM_CHAT_ID").ok().filter(|v| !v.trim().is_empty())?;
    Some((token.trim().to_string(), chat.trim().to_string()))
}

/// The plain-text report: one line per check, failures first.
pub fn report(venue: &str, now: DateTime<Utc>, checks: &[Check]) -> String {
    let failed = checks.iter().filter(|c| !c.passed()).count();
    let et = now.with_timezone(&chrono_tz::America::New_York);
    let mut s = if failed == 0 {
        format!("✅ DRADIS canary ({venue}) {}: all {} checks passed\n", et.format("%Y-%m-%d %H:%M ET"), checks.len())
    } else {
        format!("🚨 DRADIS canary ({venue}) {}: {failed} of {} checks FAILED\n", et.format("%Y-%m-%d %H:%M ET"), checks.len())
    };
    for c in checks.iter().filter(|c| !c.passed()).chain(checks.iter().filter(|c| c.passed())) {
        match &c.outcome {
            Err(why) => s.push_str(&format!("FAIL {} [{}]: {why}\n", c.name, c.endpoint)),
            Ok(detail) => s.push_str(&format!("ok   {}: {detail}\n", c.name)),
        }
    }
    s
}

/// The alert: the failing lines only, so the message reads on a phone.
pub fn alert_text(venue: &str, now: DateTime<Utc>, checks: &[Check]) -> String {
    let failed: Vec<&Check> = checks.iter().filter(|c| !c.passed()).collect();
    let et = now.with_timezone(&chrono_tz::America::New_York);
    let mut s = format!(
        "🚨 DRADIS canary ({venue}) {}: {} of {} checks failed\n",
        et.format("%Y-%m-%d %H:%M ET"), failed.len(), checks.len(),
    );
    for c in failed {
        if let Err(why) = &c.outcome {
            s.push_str(&format!("\n• {} [{}]\n  {why}\n", c.name, c.endpoint));
        }
    }
    // Telegram caps a message at 4,096 characters.
    s.chars().take(3900).collect()
}

/// Send `text` to the alert channel. `Ok(false)` when none is configured.
pub async fn send_alert(http: &reqwest::Client, text: &str) -> Result<bool, String> {
    let Some((token, chat)) = telegram_target() else { return Ok(false) };
    let body = serde_json::json!({ "chat_id": chat, "text": text });
    match http.post(format!("https://api.telegram.org/bot{token}/sendMessage")).json(&body).send().await {
        Ok(r) if r.status().is_success() => Ok(true),
        Ok(r) => Err(format!("Telegram sendMessage HTTP {}", r.status())),
        Err(e) => Err(format!("Telegram sendMessage: {}", e.without_url())),
    }
}

/// `KEY=VALUE` pairs of an env file: `#` comments, blank lines, an optional
/// `export `, and values bare or in single or double quotes, a quoted value
/// running over several lines (a PEM pasted as is). A parse error names the
/// line number only: the file holds private keys, and an error that quoted
/// the line would print one.
pub fn parse_env_file(text: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    let mut lines = text.lines().enumerate();
    while let Some((i, line)) = lines.next() {
        let line = line.trim_start();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((key, rest)) = line.split_once('=') else {
            return Err(format!("line {}: no KEY=VALUE", i + 1));
        };
        let key = key.trim();
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("line {}: not a variable name", i + 1));
        }
        let rest = rest.trim_start();
        let value = match rest.chars().next() {
            Some(q @ ('"' | '\'')) => {
                let mut body = rest[1..].to_string();
                loop {
                    if let Some(end) = body.find(q) {
                        body.truncate(end);
                        break body;
                    }
                    match lines.next() {
                        Some((_, more)) => {
                            body.push('\n');
                            body.push_str(more);
                        }
                        None => return Err(format!("line {}: quote never closed", i + 1)),
                    }
                }
            }
            _ => rest.split(" #").next().unwrap_or("").trim_end().to_string(),
        };
        // `set_var` panics on a NUL and prints the value in the message.
        if value.contains('\0') {
            return Err(format!("line {}: the value holds a NUL byte", i + 1));
        }
        out.push((key.to_string(), value));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_file_reads_bare_quoted_and_multi_line_values() {
        let text = "# c\n\nA=1\nexport B = two # note\nC=\"x y\"\nD='-----BEGIN K-----\nabc\n-----END K-----'\nE=\n";
        let got = parse_env_file(text).unwrap();
        assert_eq!(got, vec![
            ("A".into(), "1".into()),
            ("B".into(), "two".into()),
            ("C".into(), "x y".into()),
            ("D".into(), "-----BEGIN K-----\nabc\n-----END K-----".into()),
            ("E".into(), "".into()),
        ]);
    }

    #[test]
    fn env_file_errors_never_quote_the_line() {
        let secret = "SECRETSECRET";
        for text in [format!("{secret}\n"), format!("K=\"{secret}\n"), format!("B@D={secret}\n"), format!("K={secret}\0\n")] {
            let e = parse_env_file(&text).unwrap_err();
            assert!(!e.contains(secret), "{e}");
            assert!(e.starts_with("line 1"), "{e}");
        }
    }

    fn at() -> DateTime<Utc> {
        DateTime::from_timestamp(1_798_000_000, 0).unwrap()
    }

    #[test]
    fn report_lists_failures_first_and_counts_them() {
        let checks = vec![
            Check::ok("a", "x", "fine"),
            Check::fail("b", "y", "HTTP 410 Gone"),
        ];
        let r = report("intl", at(), &checks);
        assert!(r.starts_with("🚨"), "{r}");
        assert!(r.contains("1 of 2 checks FAILED"), "{r}");
        let fail_at = r.find("FAIL b").unwrap();
        let ok_at = r.find("ok   a").unwrap();
        assert!(fail_at < ok_at, "failures print first: {r}");
    }

    #[test]
    fn alert_names_only_the_failures() {
        let checks = vec![Check::ok("a", "x", "fine"), Check::fail("b", "y", "HTTP 404")];
        let a = alert_text("kalshi", at(), &checks);
        assert!(a.contains("• b [y]"), "{a}");
        assert!(!a.contains("fine"), "{a}");
    }

    #[test]
    fn all_green_report_says_so() {
        let r = report("us", at(), &[Check::ok("a", "x", "fine")]);
        assert!(r.starts_with("✅") && r.contains("all 1 checks passed"), "{r}");
    }

    #[test]
    fn snippet_is_one_bounded_line() {
        let s = snippet(&format!("line one\nline two{}", "x".repeat(500)));
        assert!(!s.contains('\n'));
        assert_eq!(s.chars().count(), 200);
    }
}
