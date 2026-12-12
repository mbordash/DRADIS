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

//! [E123] The starter the Build a Raptor page offers: a blank raptor that
//! shows the two functions, the manifest's network rules and the field
//! declaration (its host is a placeholder the operator must replace).
//! Worked examples against real providers are community raptors, published
//! signed on dradis.live from dradis-contrib and installed from the page's
//! Community card; the engine ships none of them.

use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Template {
    pub id: &'static str,
    pub title: &'static str,
    pub summary: &'static str,
    pub manifest: serde_json::Value,
    pub source: &'static str,
}

pub const BLANK: &str = r#"// request(ctx) runs once per poll. Return the path to GET on the manifest's
// host and, optionally, a query map. The path must be on the manifest's
// `paths` list; the engine builds the URL, sends the secret the manifest names
// (the script never sees it) and refuses anything else.
fn request(ctx) {
    #{ path: "/v1/status", query: #{ region: ctx.params.region } }
}

// parse(ctx, body) receives the JSON answer as a map (objects), array
// (arrays), int, decimal, string, bool or (). Return a map of the fields the
// manifest declares; anything else is refused. Return `stale: true` when the
// data is too old to act on, and script vipers read () for this raptor.
// `this` is kept between polls (one per raptor, not per squadron).
fn parse(ctx, body) {
    let v = body.value;
    this.polls = (this.polls ?? 0) + 1;
    #{ value: v, polls: this.polls, stale: false }
}
"#;

pub fn all() -> Vec<Template> {
    vec![
        Template {
            id: "blank",
            title: "Blank raptor",
            summary: "One GET per poll on one host, two declared fields. Replace the host, the path and the fields.",
            manifest: serde_json::json!({
                "name": "my_raptor",
                "display_name": "My Raptor",
                "description": "What this signal is and where it comes from.",
                "host": "api.example.com",
                "scheme": "https",
                "paths": ["/v1/*"],
                "poll_secs": { "default": 900, "min": 60 },
                "daily_request_cap": 96,
                "max_response_bytes": 262144,
                "fields": {
                    "value": { "type": "decimal", "description": "the number the provider publishes" },
                    "polls": { "type": "int", "description": "polls since the engine started" }
                },
                "params": {
                    "region": { "type": "string", "default": "us", "description": "passed to the provider as ?region=" }
                }
            }),
            source: BLANK,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::super::manifest::RaptorManifest;

    #[test]
    fn every_template_passes_its_own_checks() {
        for t in super::all() {
            let m: RaptorManifest = serde_json::from_value(t.manifest.clone()).unwrap();
            super::super::store::check_for_save(&m, t.source).unwrap_or_else(|p| panic!("{}: {p:?}", t.id));
        }
    }
}
