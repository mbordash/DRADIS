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

//! Kalshi API authentication — RSA-PSS or Ed25519 request signing.
//!
//! Every REST request and the WebSocket handshake carry three headers:
//!
//! | Header                     | Value                                        |
//! |----------------------------|----------------------------------------------|
//! | `KALSHI-ACCESS-KEY`        | API key id (UUID from account settings)      |
//! | `KALSHI-ACCESS-TIMESTAMP`  | request timestamp in **milliseconds**        |
//! | `KALSHI-ACCESS-SIGNATURE`  | base64( RSA-PSS-SHA256( ts + METHOD + path ))|
//! |                            | or base64( Ed25519( ts + METHOD + path ))    |
//!
//! The signed message is the concatenation of the millisecond timestamp, the
//! uppercase HTTP method, and the request **path without query string** (e.g.
//! `1700000000000GET/trade-api/v2/portfolio/balance`). PSS salt length equals
//! the digest length (32 bytes for SHA-256).
//!
//! [E139] Kalshi also accepts Ed25519 API keys (verified 2026-12-22 with a
//! signed GET /portfolio/positions): the same message, signed with the key, the
//! raw 64-byte signature base64-encoded. The key type is read from the PEM, so
//! either kind of key works with no setting.
//!
//! Spec: https://docs.kalshi.com/getting_started/api_keys

use anyhow::{Context, Result};
use tracing::warn;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use rsa::sha2::Sha256;
use rsa::signature::{SignatureEncoding, Signer};
use rsa::PrivateKey;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;

/// Signs Kalshi API requests. Cheap to clone via `Arc` upstream; the signing
/// key itself is kept private to this type.
pub struct KalshiAuth {
    key_id: String,
    signing_key: RequestKey,
}

/// The private key requests are signed with, by its type.
enum RequestKey {
    Rsa(Box<SigningKey<Sha256>>),
    Ed25519(Box<ed25519_dalek::SigningKey>),
}

impl std::fmt::Debug for KalshiAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KalshiAuth")
            .field("key_id", &self.key_id)
            .finish_non_exhaustive()
    }
}

impl KalshiAuth {
    /// Build from the key id and a PEM-encoded private key: RSA in PKCS#8
    /// (`-----BEGIN PRIVATE KEY-----`, what Kalshi's key generator downloads) or
    /// PKCS#1 (`-----BEGIN RSA PRIVATE KEY-----`), or Ed25519 in PKCS#8 [E139].
    /// A PEM pasted onto one line is re-wrapped first.
    pub fn new(key_id: String, private_key_pem: &str) -> Result<Self> {
        let pem = crate::helpers::pem::normalize_pem(private_key_pem);
        if pem.contains("ENCRYPTED") {
            anyhow::bail!("Kalshi private key: encrypted (password-protected) PEM keys are not supported; export the key unencrypted");
        }
        let rsa = PrivateKey::from_pkcs8_pem(&pem).or_else(|_| PrivateKey::from_pkcs1_pem(&pem));
        let signing_key = match rsa {
            // Salt length = digest length (32) — matches Kalshi's reference
            // implementations (`PSS.DIGEST_LENGTH` / `RSA_PSS_SALTLEN_DIGEST`).
            Ok(key) => RequestKey::Rsa(Box::new(SigningKey::<Sha256>::new(key))),
            Err(rsa_err) => {
                use ed25519_dalek::pkcs8::DecodePrivateKey as _;
                match ed25519_dalek::SigningKey::from_pkcs8_pem(&pem) {
                    Ok(key) => RequestKey::Ed25519(Box::new(key)),
                    // Both parsers' diagnostics, neither carrying key material.
                    Err(ed_err) => anyhow::bail!(
                        "Kalshi private key: not an RSA (PKCS#8 or PKCS#1) or Ed25519 (PKCS#8) PEM (RSA: {rsa_err}; Ed25519: {ed_err})"
                    ),
                }
            }
        };
        Ok(Self { key_id, signing_key })
    }

    /// The signing key's type, for logs ("RSA" or "Ed25519"); never the key.
    /// Printed in the venue's startup line.
    pub fn key_kind(&self) -> &'static str {
        match self.signing_key { RequestKey::Rsa(_) => "RSA", RequestKey::Ed25519(_) => "Ed25519" }
    }

    /// Build from environment: `KALSHI_API_KEY_ID` + one of
    /// `KALSHI_PRIVATE_KEY_PATH` (PEM file) or `KALSHI_PRIVATE_KEY` (inline PEM,
    /// `\n` escapes tolerated).
    pub fn from_env() -> Result<Self> {
        let key_id = std::env::var("KALSHI_API_KEY_ID")
            .context("KALSHI_API_KEY_ID not set")?;
        // An inline key wins over a key file.
        //
        // The path used to take precedence, which meant a stale
        // KALSHI_PRIVATE_KEY_PATH left in .env silently outranked the key the
        // operator had just entered in the Control Tower. The UI reported the
        // credential as set, the venue reported itself connected, and every
        // signed request was made with a different key — a failure with no
        // visible cause anywhere in the product.
        //
        // Inline is the UI-managed value (data/secrets.env overrides process env
        // at startup), so preferring it makes the most recently set credential
        // the effective one. Headless deployments that only ever set the path
        // are unaffected, because they never set the inline key.
        let inline = std::env::var("KALSHI_PRIVATE_KEY").ok().filter(|v| !v.trim().is_empty());
        let path = std::env::var("KALSHI_PRIVATE_KEY_PATH").ok().filter(|v| !v.trim().is_empty());
        let pem = match (inline, path) {
            (Some(key), Some(p)) => {
                warn!(
                    "🔑 Both KALSHI_PRIVATE_KEY and KALSHI_PRIVATE_KEY_PATH are set — \
                     using the managed inline key and ignoring {p}"
                );
                key.replace("\\n", "\n")
            }
            (Some(key), None) => key.replace("\\n", "\n"),
            // The path is named only when it looks like one: a PEM pasted into
            // the path variable by mistake must not be echoed into a log.
            (None, Some(p)) => std::fs::read_to_string(&p).with_context(|| {
                if p.contains("-----") || p.contains('\n') || p.len() > 512 {
                    "reading KALSHI_PRIVATE_KEY_PATH (its value is not a file path; is the key itself in it?)".to_string()
                } else {
                    format!("reading KALSHI_PRIVATE_KEY_PATH={p}")
                }
            })?,
            (None, None) => {
                anyhow::bail!("set KALSHI_PRIVATE_KEY (Control Tower → Setup) or KALSHI_PRIVATE_KEY_PATH")
            }
        };
        Self::new(key_id, &pem)
    }

    /// Produce the three signed headers for `method` + `path`.
    ///
    /// `path` must start at the API root (e.g. `/trade-api/v2/markets`); any
    /// query string is stripped before signing per spec.
    pub fn signed_headers(&self, method: &str, path: &str) -> [(String, String); 3] {
        let ts_ms = chrono::Utc::now().timestamp_millis();
        self.signed_headers_at(method, path, ts_ms)
    }

    /// Deterministic-timestamp variant (used by tests and the WS handshake,
    /// which needs to know the timestamp it signed).
    pub fn signed_headers_at(
        &self,
        method: &str,
        path: &str,
        ts_ms: i64,
    ) -> [(String, String); 3] {
        let path_no_query = path.split('?').next().unwrap_or(path);
        let msg = format!("{ts_ms}{}{path_no_query}", method.to_uppercase());
        let sig: Vec<u8> = match &self.signing_key {
            // PSS salt from the OS RNG inside the crate (rsa 0.10 `getrandom` feature).
            RequestKey::Rsa(k) => k.sign(msg.as_bytes()).to_vec(),
            // Deterministic: the same message always signs the same.
            RequestKey::Ed25519(k) => ed25519_dalek::Signer::sign(k.as_ref(), msg.as_bytes()).to_bytes().to_vec(),
        };
        [
            ("KALSHI-ACCESS-KEY".to_string(), self.key_id.clone()),
            ("KALSHI-ACCESS-TIMESTAMP".to_string(), ts_ms.to_string()),
            ("KALSHI-ACCESS-SIGNATURE".to_string(), B64.encode(sig)),
        ]
    }

    /// Key id accessor (used in logs — never log the private key).
    pub fn key_id(&self) -> &str {
        &self.key_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::pkcs1::EncodeRsaPrivateKey;
    use rsa::pss::VerifyingKey;
    use rsa::signature::Verifier;

    fn test_auth() -> (KalshiAuth, PrivateKey) {
        // 2048-bit keygen is slow in debug builds but fine for a unit test.
        let key = PrivateKey::new(&mut getrandom::SysRng, 2048).unwrap();
        let pem = key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap();
        (KalshiAuth::new("test-key-id".into(), &pem).unwrap(), key)
    }

    #[test]
    fn signs_and_verifies_pss() {
        let (auth, key) = test_auth();
        let ts = 1_700_000_000_000i64;
        let headers = auth.signed_headers_at("GET", "/trade-api/v2/portfolio/balance", ts);

        assert_eq!(headers[0], ("KALSHI-ACCESS-KEY".to_string(), "test-key-id".to_string()));
        assert_eq!(headers[1].1, ts.to_string());

        // Verify the signature over the expected message with the public half.
        let msg = format!("{ts}GET/trade-api/v2/portfolio/balance");
        let sig_bytes = B64.decode(&headers[2].1).unwrap();
        let sig = rsa::pss::Signature::try_from(sig_bytes.as_slice()).unwrap();
        let verifier = VerifyingKey::<Sha256>::new(key.to_public_key());
        verifier.verify(msg.as_bytes(), &sig).expect("PSS signature must verify");
    }

    #[test]
    fn strips_query_string_before_signing() {
        let (auth, key) = test_auth();
        let ts = 1_700_000_000_000i64;
        let headers = auth.signed_headers_at(
            "GET",
            "/trade-api/v2/portfolio/orders?limit=5&cursor=abc",
            ts,
        );
        // Must verify against the path WITHOUT the query string.
        let msg = format!("{ts}GET/trade-api/v2/portfolio/orders");
        let sig_bytes = B64.decode(&headers[2].1).unwrap();
        let sig = rsa::pss::Signature::try_from(sig_bytes.as_slice()).unwrap();
        let verifier = VerifyingKey::<Sha256>::new(key.to_public_key());
        verifier.verify(msg.as_bytes(), &sig).expect("query string must be stripped");
    }

    /// [E139] An Ed25519 key in PKCS#8 PEM signs the same message; the raw
    /// 64-byte signature verifies with its public half, and signing is
    /// deterministic.
    #[test]
    fn signs_and_verifies_ed25519() {
        use ed25519_dalek::pkcs8::EncodePrivateKey as _;
        use ed25519_dalek::Verifier as _;
        let sk = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]);
        let pem = sk.to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF).unwrap();
        let auth = KalshiAuth::new("ed-key".into(), &pem).unwrap();
        assert_eq!(auth.key_kind(), "Ed25519");
        let ts = 1_700_000_000_000i64;
        let h = auth.signed_headers_at("get", "/trade-api/v2/portfolio/positions?limit=1", ts);
        let sig_bytes = B64.decode(&h[2].1).unwrap();
        assert_eq!(sig_bytes.len(), 64);
        let sig = ed25519_dalek::Signature::from_slice(&sig_bytes).unwrap();
        sk.verifying_key().verify(format!("{ts}GET/trade-api/v2/portfolio/positions").as_bytes(), &sig)
            .expect("Ed25519 signature must verify over ts + METHOD + path without query");
        assert_eq!(h, auth.signed_headers_at("GET", "/trade-api/v2/portfolio/positions", ts), "deterministic");
    }

    /// [E139] A PEM pasted onto one line parses, RSA and Ed25519 alike.
    #[test]
    fn a_one_line_pem_is_rewrapped() {
        use ed25519_dalek::pkcs8::EncodePrivateKey as _;
        let sk = ed25519_dalek::SigningKey::from_bytes(&[9u8; 32]);
        let pem = sk.to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF).unwrap();
        let one_line: String = pem.lines().collect::<Vec<_>>().join("");
        assert_eq!(KalshiAuth::new("k".into(), &one_line).unwrap().key_kind(), "Ed25519");
        let (_, rsa_key) = test_auth();
        let rsa_pem = rsa_key.to_pkcs1_pem(rsa::pkcs8::LineEnding::LF).unwrap();
        let rsa_one: String = rsa_pem.lines().collect::<Vec<_>>().join(" ");
        assert_eq!(KalshiAuth::new("k".into(), &rsa_one).unwrap().key_kind(), "RSA");
        assert!(KalshiAuth::new("k".into(), "-----BEGIN PRIVATE KEY-----bm90IGEga2V5-----END PRIVATE KEY-----").is_err());
    }

    #[test]
    fn uppercases_method() {
        let (auth, key) = test_auth();
        let ts = 42i64;
        let headers = auth.signed_headers_at("post", "/trade-api/v2/portfolio/events/orders", ts);
        let msg = format!("{ts}POST/trade-api/v2/portfolio/events/orders");
        let sig_bytes = B64.decode(&headers[2].1).unwrap();
        let sig = rsa::pss::Signature::try_from(sig_bytes.as_slice()).unwrap();
        let verifier = VerifyingKey::<Sha256>::new(key.to_public_key());
        verifier.verify(msg.as_bytes(), &sig).expect("method must be uppercased");
    }
}
