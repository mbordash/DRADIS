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

//! [E123] The one place a scripted raptor touches the network.
//!
//! The script hands back a path and a query; everything else is decided here,
//! from the manifest and nothing else: the URL is built on the manifest's host
//! over HTTPS, the path must be on the manifest's allowlist, the host is
//! resolved once and every address checked against the private, loopback,
//! link-local, multicast and metadata ranges before the client is pinned to
//! those addresses, the request is a GET with no body, redirects are refused,
//! the operator's proxy settings are ignored (a proxy would see the key), the
//! secret rides only in the header the manifest names, and the answer is read
//! in chunks up to the manifest's cap. The secret value is scrubbed from every
//! string this module returns.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use reqwest::header::{HeaderName, HeaderValue, ACCEPT};
use serde_json::Value;
use url::Url;

use super::manifest::{path_allowed, valid_request_path, RaptorManifest, REQUEST_TIMEOUT_SECS};
use super::runtime::Request;

/// Why a fetch did not produce a body.
#[derive(Debug, Clone, PartialEq)]
pub enum FetchFail {
    /// A rule refused it before anything left the box. Not retried sooner than
    /// the next poll; the manifest or the script needs a change.
    Refused(String),
    /// Resolution, connection, TLS or timeout. Backed off.
    Transport(String),
    /// A non-2xx answer. 429 and 5xx are backed off; the rest wait for the
    /// next poll.
    Status { code: u16, snippet: String },
    /// The answer went past the manifest's byte cap.
    TooLarge(usize),
    /// A 2xx answer that is not JSON.
    NotJson(String),
}

impl FetchFail {
    /// Whether the scheduler should wait longer than a poll before trying again.
    pub fn backs_off(&self) -> bool {
        match self {
            FetchFail::Transport(_) => true,
            FetchFail::Status { code, .. } => *code == 429 || *code >= 500,
            _ => false,
        }
    }
}

impl std::fmt::Display for FetchFail {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FetchFail::Refused(s) => write!(f, "refused: {s}"),
            FetchFail::Transport(s) => write!(f, "could not reach the provider: {s}"),
            FetchFail::Status { code, .. } if (300..400).contains(code) => write!(f, "the provider answered {code}; redirects are not followed, request the final path"),
            FetchFail::Status { code, snippet } if snippet.is_empty() => write!(f, "the provider answered {code}"),
            FetchFail::Status { code, snippet } => write!(f, "the provider answered {code}: {snippet}"),
            FetchFail::TooLarge(cap) => write!(f, "the answer is over the manifest's cap of {} KB", cap / 1024),
            FetchFail::NotJson(s) => write!(f, "the answer is not JSON: {s}"),
        }
    }
}

/// What came back.
#[derive(Debug, Clone)]
pub struct Fetched {
    pub status: u16,
    pub bytes: usize,
    pub body: Value,
    /// The URL as requested, with no secret in it (the secret never is).
    pub url: String,
    pub elapsed_ms: u64,
}

/// A host's addresses, every one checked. The resolver is asked once; the
/// client is then pinned to exactly these, so a second lookup during the
/// connection cannot swap in a private address (DNS rebinding).
pub async fn resolve(host: &str) -> Result<Vec<SocketAddr>, FetchFail> {
    let addrs: Vec<SocketAddr> = tokio::time::timeout(Duration::from_secs(5), tokio::net::lookup_host((host, 443)))
        .await
        .map_err(|_| FetchFail::Transport(format!("resolving {host} timed out")))?
        .map_err(|e| FetchFail::Transport(format!("resolving {host}: {e}")))?
        .collect();
    if addrs.is_empty() {
        return Err(FetchFail::Transport(format!("{host} has no address")));
    }
    for a in &addrs {
        if let Some(why) = addr_forbidden(a.ip()) {
            return Err(FetchFail::Refused(format!("{host} resolves to {} ({why}); a raptor may only call public addresses", a.ip())));
        }
    }
    Ok(addrs)
}

/// Why an address may not be called, if it may not.
pub fn addr_forbidden(ip: IpAddr) -> Option<&'static str> {
    match ip {
        IpAddr::V4(v4) => v4_forbidden(v4),
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return Some(v4_forbidden(v4).map_or("an IPv4-mapped address", |_| "an IPv4-mapped private address"));
            }
            if v6.is_loopback() { return Some("loopback"); }
            if v6.is_unspecified() { return Some("unspecified"); }
            if v6.is_multicast() { return Some("multicast"); }
            let seg = v6.segments();
            if seg[0] & 0xfe00 == 0xfc00 { return Some("a unique local address"); }
            if seg[0] & 0xffc0 == 0xfe80 { return Some("link-local"); }
            if seg[0] & 0xffc0 == 0xfec0 { return Some("site-local"); }
            if seg[0] == 0x2001 && seg[1] == 0x0db8 { return Some("documentation"); }
            // Four transition forms carry a v4 address inside; each is refused
            // when that v4 would be. 6to4 (2002::/16): the v4 is segments 1-2.
            if seg[0] == 0x2002 {
                let v4 = Ipv4Addr::new((seg[1] >> 8) as u8, seg[1] as u8, (seg[2] >> 8) as u8, seg[2] as u8);
                if v4_forbidden(v4).is_some() { return Some("6to4 of a private address"); }
            }
            // Teredo (2001:0::/32): the v4 is the last 32 bits, inverted.
            if seg[0] == 0x2001 && seg[1] == 0 {
                let v4 = Ipv4Addr::new(!(seg[6] >> 8) as u8, !seg[6] as u8, !(seg[7] >> 8) as u8, !seg[7] as u8);
                if v4_forbidden(v4).is_some() { return Some("Teredo of a private address"); }
            }
            // IPv4-compatible (::/96, deprecated) and the NAT64 well-known
            // prefix (64:ff9b::/96): the v4 is the last 32 bits.
            let tail = Ipv4Addr::new((seg[6] >> 8) as u8, seg[6] as u8, (seg[7] >> 8) as u8, seg[7] as u8);
            if seg[..6] == [0, 0, 0, 0, 0, 0] { return Some(v4_forbidden(tail).map_or("an IPv4-compatible address", |_| "an IPv4-compatible private address")); }
            if seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0] && v4_forbidden(tail).is_some() { return Some("NAT64 of a private address"); }
            None
        }
    }
}

fn v4_forbidden(v4: Ipv4Addr) -> Option<&'static str> {
    let o = v4.octets();
    if v4.is_loopback() { return Some("loopback"); }
    if v4.is_private() { return Some("a private address"); }
    if v4.is_link_local() { return Some("link-local (the cloud metadata range)"); }
    if v4.is_unspecified() || o[0] == 0 { return Some("unspecified"); }
    if v4.is_broadcast() { return Some("broadcast"); }
    if v4.is_multicast() { return Some("multicast"); }
    if o[0] == 100 && (64..=127).contains(&o[1]) { return Some("carrier-grade NAT space"); }
    if o[0] == 192 && o[1] == 0 && o[2] == 0 { return Some("a reserved address"); }
    if o[0] == 198 && (18..=19).contains(&o[1]) { return Some("a benchmarking address"); }
    if o[0] >= 240 { return Some("a reserved address"); }
    None
}

/// The URL for a request, or why there is none. Pure.
pub fn build_url(m: &RaptorManifest, req: &Request) -> Result<Url, FetchFail> {
    if !valid_request_path(&req.path) {
        return Err(FetchFail::Refused(format!("path '{}' is not well formed", req.path)));
    }
    if !path_allowed(&m.paths, &req.path) {
        return Err(FetchFail::Refused(format!("path '{}' is not on this raptor's allowlist ({})", req.path, m.paths.join(", "))));
    }
    let mut url = Url::parse(&format!("https://{}/", m.host)).map_err(|e| FetchFail::Refused(format!("host: {e}")))?;
    if url.host_str() != Some(m.host.as_str()) || url.port().is_some() || url.username() != "" {
        return Err(FetchFail::Refused("the host does not parse as a bare name".into()));
    }
    url.set_path(&req.path);
    if !req.query.is_empty() {
        let mut q = url.query_pairs_mut();
        for (k, v) in &req.query { q.append_pair(k, v); }
    }
    // What came out must still point at the manifest's host over https, and
    // the path the parser kept must be the one the allowlist passed: the
    // parser normalizes dot segments, so the two are checked after it ran.
    if url.scheme() != "https" || url.host_str() != Some(m.host.as_str()) {
        return Err(FetchFail::Refused("the built URL left the manifest's host".into()));
    }
    if url.path() != req.path || !path_allowed(&m.paths, url.path()) {
        return Err(FetchFail::Refused(format!("path '{}' was rewritten to '{}' by the URL parser; request the final path", req.path, url.path())));
    }
    Ok(url)
}

/// The secret's header, or why it cannot be sent.
fn secret_header(m: &RaptorManifest, secret: &str) -> Result<(HeaderName, HeaderValue), FetchFail> {
    let s = m.secret.as_ref().ok_or_else(|| FetchFail::Refused("no secret declared".into()))?;
    let name = HeaderName::from_bytes(s.header.as_bytes()).map_err(|_| FetchFail::Refused(format!("header '{}' is not a header name", s.header)))?;
    let value = match (&s.header[..], s.scheme.as_deref()) {
        ("authorization", Some(scheme)) => format!("{scheme} {secret}"),
        ("authorization", None) => return Err(FetchFail::Refused("an authorization header needs a scheme".into())),
        _ => secret.to_string(),
    };
    let mut hv = HeaderValue::from_str(&value).map_err(|_| FetchFail::Refused(format!("the value of {} carries characters a header cannot", s.name)))?;
    hv.set_sensitive(true);
    Ok((name, hv))
}

/// Every occurrence of the secret in `s` replaced, so no error, log line or
/// page ever carries it. An empty or very short secret is not scrubbed (it
/// would blank ordinary text), and none of those passes Setup anyway.
pub fn scrub(s: &str, secret: Option<&str>) -> String {
    match secret {
        Some(sec) if sec.len() >= 6 => s.replace(sec, "[secret]"),
        _ => s.to_string(),
    }
}

/// The first 200 characters of a body, one line, scrubbed, for an error.
pub fn snippet(bytes: &[u8], secret: Option<&str>) -> String {
    let text = String::from_utf8_lossy(bytes);
    let one: String = text.chars().filter(|c| !c.is_control()).take(200).collect();
    scrub(one.trim(), secret)
}

/// A request checked and ready to send: every rule has passed, nothing has
/// left the box yet. The scheduler records the budget between `prepare` and
/// `send`, so a slow request cannot let a second one through `allows`.
pub struct Prepared {
    url: Url,
    header: Option<(HeaderName, HeaderValue)>,
    addrs: Vec<SocketAddr>,
}

impl Prepared {
    pub fn url(&self) -> &Url { &self.url }
}

/// Build the URL, the secret header and the pinned address list, or refuse.
pub async fn prepare(m: &RaptorManifest, req: &Request, secret: Option<&str>) -> Result<Prepared, FetchFail> {
    let url = build_url(m, req)?;
    let header = match (m.secret.as_ref(), secret) {
        (Some(_), Some(sec)) if !sec.is_empty() => Some(secret_header(m, sec)?),
        _ => None,
    };
    let addrs = resolve(&m.host).await?;
    Ok(Prepared { url, header, addrs })
}

/// One GET on the manifest's host. `secret` is the value the manifest's secret
/// names, already looked up, or `None` when it is not set (the request goes
/// without the header, and the caller's health row says so).
pub async fn fetch(m: &RaptorManifest, req: &Request, secret: Option<&str>) -> Result<Fetched, FetchFail> {
    let p = prepare(m, req, secret).await?;
    send(m, p, secret).await
}

/// Send a prepared request and read the answer up to the manifest's cap.
pub async fn send(m: &RaptorManifest, p: Prepared, secret: Option<&str>) -> Result<Fetched, FetchFail> {
    let Prepared { url, header, addrs } = p;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .https_only(true)
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .connect_timeout(Duration::from_secs(5))
        .resolve_to_addrs(&m.host, &addrs)
        .user_agent(concat!("DRADIS/", env!("CARGO_PKG_VERSION"), " (scripted raptor)"))
        .build()
        .map_err(|e| FetchFail::Transport(scrub(&format!("client: {e}"), secret)))?;
    let mut request = client.get(url.clone()).header(ACCEPT, HeaderValue::from_static("application/json"));
    if let Some((name, value)) = header { request = request.header(name, value); }
    let started = Instant::now();
    let mut resp = request.send().await.map_err(|e| FetchFail::Transport(scrub(&e.to_string(), secret)))?;
    let status = resp.status().as_u16();
    let cap = m.response_cap();
    if resp.content_length().is_some_and(|n| n as usize > cap) {
        return Err(FetchFail::TooLarge(cap));
    }
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| FetchFail::Transport(scrub(&e.to_string(), secret)))? {
        if buf.len() + chunk.len() > cap { return Err(FetchFail::TooLarge(cap)); }
        buf.extend_from_slice(&chunk);
    }
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if !(200..300).contains(&status) {
        return Err(FetchFail::Status { code: status, snippet: snippet(&buf, secret) });
    }
    let body: Value = serde_json::from_slice(&buf).map_err(|e| FetchFail::NotJson(scrub(&e.to_string(), secret)))?;
    Ok(Fetched { status, bytes: buf.len(), body, url: url.to_string(), elapsed_ms })
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;

    #[test]
    fn private_loopback_link_local_metadata_and_mapped_addresses_are_refused() {
        for bad in ["127.0.0.1", "127.8.8.8", "10.0.0.1", "172.16.5.5", "192.168.1.1", "169.254.169.254", "0.0.0.0", "255.255.255.255", "224.0.0.1", "100.64.0.1", "192.0.0.1", "198.18.0.1", "240.0.0.1",
                    "::1", "::", "fc00::1", "fd12::1", "fe80::1", "fec0::1", "ff02::1", "::ffff:127.0.0.1", "::ffff:10.1.1.1", "::ffff:8.8.8.8", "2001:db8::1", "2002:0a00:0001::1",
                    "::10.0.0.1", "::8.8.8.8", "64:ff9b::10.0.0.1", "64:ff9b::c0a8:0101", "2001:0:4136:e378:8000:63bf:f5ff:fefe"] {
            assert!(addr_forbidden(bad.parse().unwrap()).is_some(), "{bad}");
        }
        for ok in ["8.8.8.8", "1.1.1.1", "104.16.0.1", "2606:4700::1111", "2a00:1450:4001::1", "64:ff9b::808:808", "2002:0808:0808::1"] {
            assert_eq!(addr_forbidden(ok.parse().unwrap()), None, "{ok}");
        }
        // Teredo of 10.0.0.1: the last 32 bits are the v4 inverted (f5ff:fffe).
        assert!(addr_forbidden("2001:0:4136:e378:8000:63bf:f5ff:fffe".parse().unwrap()).is_some());
    }

    #[test]
    fn the_url_is_built_on_the_manifest_host_and_only_for_allowed_paths() {
        let m = manifest();
        let ok = Request { path: "/api/public/v1/matches".into(), query: vec![("status".into(), "live".into()), ("tour".into(), "a b&c=d".into())] };
        let u = build_url(&m, &ok).unwrap();
        assert_eq!(u.as_str(), "https://api.livetennisapi.com/api/public/v1/matches?status=live&tour=a+b%26c%3Dd", "values are encoded, never spliced");
        for bad in ["/api/public/v1/matches/1", "/admin", "/api/public/v1/../admin", "api/public/v1/matches", "/api/public/v1/matches?x=1", "/api/public/v1/matches#a", "//evil.example/x", "/x@evil.example/"] {
            let r = build_url(&m, &Request { path: bad.into(), query: vec![] });
            assert!(matches!(r, Err(FetchFail::Refused(_))), "{bad}: {r:?}");
        }
        let mut pre = manifest();
        pre.paths = vec!["/api/*".into()];
        assert!(build_url(&pre, &Request { path: "/api/anything/here".into(), query: vec![] }).is_ok());
        assert!(build_url(&pre, &Request { path: "/apix".into(), query: vec![] }).is_err());
        // [review] A percent-encoded dot segment is decoded by the URL parser
        // into a real `..` and would walk off the prefix; refused up front.
        for bad in ["/api/public/v1/%2e%2e/admin", "/api/public/v1/.%2e/admin", "/api/public/v1/%2E%2E/%2e%2e/x", "/api/%2e%2e/admin"] {
            let r = build_url(&pre, &Request { path: bad.into(), query: vec![] });
            assert!(matches!(r, Err(FetchFail::Refused(_))), "{bad}: {r:?}");
        }
        let mut all = manifest();
        all.paths = vec!["/*".into()];
        assert_eq!(build_url(&all, &Request { path: "/anything".into(), query: vec![] }).unwrap().path(), "/anything");
    }

    #[test]
    fn the_secret_is_sent_only_as_the_declared_header_and_is_scrubbed_from_text() {
        let m = manifest();
        let (name, value) = secret_header(&m, "abc123secret").unwrap();
        assert_eq!(name.as_str(), "authorization");
        assert_eq!(value.to_str().unwrap(), "Bearer abc123secret");
        assert!(value.is_sensitive(), "never printed by the http stack's debug output");
        let mut x = manifest();
        x.secret = Some(super::super::manifest::Secret { name: "RAPTOR_K".into(), header: "x-api-key".into(), scheme: None });
        assert_eq!(secret_header(&x, "k").unwrap().1.to_str().unwrap(), "k");
        assert!(secret_header(&m, "bad\nvalue").is_err(), "a header injection is refused");
        assert_eq!(scrub("token abc123secret expired, abc123secret again", Some("abc123secret")), "token [secret] expired, [secret] again");
        assert_eq!(scrub("short", Some("ab")), "short", "a tiny secret is not scrubbed into nonsense");
        assert_eq!(snippet(b"  line one\r\nline two with a very longtail", Some("longtail")), "line oneline two with a very [secret]");
    }

    #[test]
    fn failures_that_back_off_are_the_transient_ones() {
        assert!(FetchFail::Transport("x".into()).backs_off());
        assert!(FetchFail::Status { code: 429, snippet: String::new() }.backs_off());
        assert!(FetchFail::Status { code: 503, snippet: String::new() }.backs_off());
        assert!(!FetchFail::Status { code: 401, snippet: String::new() }.backs_off(), "a bad key is not fixed by waiting");
        assert!(!FetchFail::Refused("x".into()).backs_off());
        assert!(!FetchFail::NotJson("x".into()).backs_off());
        assert!(!FetchFail::TooLarge(1).backs_off());
    }

    /// `localhost` resolves to loopback, so the refusal fires before any
    /// connection: this is the one network-shaped test that needs no server.
    #[tokio::test]
    async fn a_host_that_resolves_to_a_private_address_is_refused_before_connecting() {
        let mut m = manifest();
        m.host = "localhost.".trim_end_matches('.').to_string();
        m.paths = vec!["/".into()];
        let r = fetch(&m, &Request { path: "/".into(), query: vec![] }, Some("sec")).await;
        match r {
            Err(FetchFail::Refused(why)) => assert!(why.contains("loopback") || why.contains("public"), "{why}"),
            Err(FetchFail::Transport(why)) => assert!(why.contains("resolving"), "no resolver in this sandbox is acceptable: {why}"),
            other => panic!("expected a refusal, got {other:?}"),
        }
    }
}
