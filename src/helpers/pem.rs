// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS — autonomous trading engine for crypto prediction markets.
// Copyright (C) 2026 Michael Bordash

//! PEM repair shared by the Control Tower's credential save and test paths and
//! the Kalshi signer ([E139]: one rule for both, so the Test button cannot
//! reject a key that Save would have repaired).

/// Rebuild a canonical PEM from a paste whose line structure did not survive.
///
/// Returns the input unchanged when it does not look like a PEM, so this is safe
/// to apply to any value. Recovers the common damage: newlines collapsed to
/// spaces, newlines removed entirely, or CRLF endings — all of which produce a
/// key that looks present in the UI and fails at signing time.
pub fn normalize_pem(value: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::normalize_pem;

    /// [E139] Damage a paste can carry beyond a collapsed line: the header and
    /// footer on their own lines around a one-line body, padded lines, a blank
    /// line after the header, and 76-column wrapping all come back canonical.
    #[test]
    fn multi_line_damage_is_rewrapped() {
        let body: String = "QUJD".repeat(40);
        let canonical = normalize_pem(&format!("-----BEGIN PRIVATE KEY-----{body}-----END PRIVATE KEY-----"));
        let wrapped76: String = body.as_bytes().chunks(76).map(|c| std::str::from_utf8(c).unwrap()).collect::<Vec<_>>().join("\n");
        for damaged in [
            format!("-----BEGIN PRIVATE KEY-----\n{body}\n-----END PRIVATE KEY-----"),
            format!("  -----BEGIN PRIVATE KEY-----  \n  {body}  \n  -----END PRIVATE KEY-----  "),
            format!("-----BEGIN PRIVATE KEY-----\n\n{body}\n-----END PRIVATE KEY-----"),
            format!("-----BEGIN PRIVATE KEY-----\r\n{wrapped76}\r\n-----END PRIVATE KEY-----\r\n"),
        ] {
            assert_eq!(normalize_pem(&damaged), canonical, "{damaged:?}");
        }
        assert_eq!(normalize_pem(&canonical), canonical);
    }
}
