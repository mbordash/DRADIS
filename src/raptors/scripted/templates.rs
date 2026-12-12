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

//! [E123] The starters the Build a Raptor page offers: a blank raptor that
//! shows the two functions, the manifest's network rules and the field
//! declaration (its host is a placeholder the operator must replace), and
//! `tennis_live`, the proving case: the compiled tennis raptor
//! (`src/raptors/tennis.rs`) rewritten as a script, field for field, so the
//! two can run side by side for a week before the Rust one is deleted.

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

/// The tennis raptor as a script. Every derivation follows `tennis.rs`: the
/// tracked match is sticky on the id kept in `this` while it stays live, else
/// the freshest score timestamp (ties to the lowest id); games are the last
/// entry of each side's per-set list; a break point is the receiver at AD, or
/// at 40 while the server is below 40, never in a tiebreak; the sample is stale
/// when the score's own timestamp is over 600 s old.
pub const TENNIS_LIVE: &str = r#"// The Live Tennis API's live-match list, reduced to one tracked match's
// event state. Field for field the compiled tennis raptor, as a script.

fn request(ctx) {
    let q = #{ status: "live" };
    if ctx.params.tour != "" { q.tour = ctx.params.tour; }
    #{ path: "/api/public/v1/matches", query: q }
}

// A string field, or "" for anything that is not a string.
fn str(v) { if type_of(v) == "string" { v } else { "" } }

// players.p1.name / players.p2.name, "?" when missing.
fn player(m, side) {
    let p = m.players;
    if type_of(p) != "map" { return "?"; }
    let x = p[side];
    if type_of(x) != "map" || type_of(x.name) != "string" { return "?"; }
    x.name
}

// The tracked match: sticky on `tracked` while it is still live with a score,
// else the match with the freshest score timestamp (RFC 3339 "Z" strings sort
// chronologically), ties to the lowest id. Matches with no score object carry
// no event state and are not selectable.
fn pick(live, tracked) {
    if tracked != () {
        for m in live {
            if m.id == tracked && type_of(m.score) == "map" { return m; }
        }
    }
    let best = ();
    let best_ts = "";
    let best_id = 0;
    for m in live {
        if type_of(m.score) != "map" || type_of(m.id) != "i64" { continue; }
        let ts = str(m.score.timestamp);
        if best == () || ts > best_ts || (ts == best_ts && m.id < best_id) {
            best = m; best_ts = ts; best_id = m.id;
        }
    }
    best
}

// Games won in the current set for one side: the last entry of that side's
// per-set list. Empty or missing lists read as 0 (seen on completed matches).
fn last_games(games, side) {
    if type_of(games) != "array" || games.len() <= side { return 0; }
    let s = games[side];
    if type_of(s) != "array" || s.len() == 0 { return 0; }
    let g = s[s.len() - 1];
    if type_of(g) == "i64" { g } else { 0 }
}

// One side's in-game point string ("0", "15", "30", "40", "AD"); entries can be null.
fn point(points, side) {
    if type_of(points) != "array" || points.len() <= side { return (); }
    let p = points[side];
    if type_of(p) == "string" { p } else { () }
}

// The receiver holds a break point: at AD, or at 40 while the server is below
// 40. Deuce and server advantage are not; a tiebreak never is; an unknown
// server or a missing point string is never a guess.
fn break_point(server, p1, p2, tiebreak) {
    if tiebreak || p1 == () || p2 == () { return false; }
    let s = (); let r = ();
    if server == 1 { s = p1; r = p2; } else if server == 2 { s = p2; r = p1; } else { return false; }
    if r == "AD" { return true; }
    r == "40" && (s == "0" || s == "15" || s == "30")
}

fn neutral(n) {
    #{ num_live: n, server: 0, break_point: false, is_tiebreak: false, score_age_secs: -1, stale: false }
}

fn parse(ctx, body) {
    let live = body.data;
    if type_of(live) != "array" { throw "expected { data: [...] }"; }
    let n = live.len();
    if n == 0 { this.tracked = (); return neutral(0); }
    let m = pick(live, this.tracked);
    if m == () { this.tracked = (); return neutral(n); }
    this.tracked = m.id;
    let sc = m.score;
    let sets_1 = 0; let sets_2 = 0;
    if type_of(sc.sets) == "array" && sc.sets.len() >= 2 {
        if type_of(sc.sets[0]) == "i64" { sets_1 = sc.sets[0]; }
        if type_of(sc.sets[1]) == "i64" { sets_2 = sc.sets[1]; }
    }
    let p1 = point(sc.points, 0);
    let p2 = point(sc.points, 1);
    let server = if sc.server == 1 || sc.server == 2 { sc.server } else { 0 };
    let tb = sc.is_tiebreak == true;
    let at = if type_of(sc.timestamp) == "string" { parse_rfc3339(sc.timestamp) } else { () };
    let age = if at == () { -1 } else if ctx.now_secs > at { ctx.now_secs - at } else { 0 };
    #{
        num_live: n,
        sets_1: sets_1, sets_2: sets_2,
        games_1: last_games(sc.games, 0), games_2: last_games(sc.games, 1),
        server: server,
        break_point: break_point(server, p1, p2, tb),
        is_tiebreak: tb,
        score_age_secs: age,
        match_label: `${player(m, "p1")} vs ${player(m, "p2")}`,
        tournament: str(m.tournament),
        tour: str(m.tour),
        points: if p1 != () && p2 != () { `${p1}-${p2}` } else { "" },
        score_at: str(sc.timestamp),
        stale: age > 600
    }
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
        Template {
            id: "tennis_live",
            title: "Tennis Live Score",
            summary: "The Live Tennis API's one tracked live match: sets, games, server, break point. Needs RAPTOR_LIVETENNIS_KEY (set it from the Health tab or on Setup). Free tier: 100 requests a day.",
            manifest: serde_json::json!({
                "name": "tennis_live",
                "display_name": "Tennis Live Score",
                "description": "Live tennis event state from livetennisapi.com: one tracked match's sets, games, serving side and a derived break-point flag. Observe-only; no viper trades on it yet.",
                "host": "api.livetennisapi.com",
                "scheme": "https",
                "secret": { "name": "RAPTOR_LIVETENNIS_KEY", "header": "authorization", "scheme": "Bearer" },
                "paths": ["/api/public/v1/matches"],
                "poll_secs": { "default": 900, "min": 60 },
                "daily_request_cap": 96,
                "max_response_bytes": 262144,
                "fields": {
                    "num_live":       { "type": "int",    "description": "live matches in the sample; 0 is a quiet hour, not a fault" },
                    "sets_1":         { "type": "int",    "description": "sets won by player 1 in the tracked match" },
                    "sets_2":         { "type": "int",    "description": "sets won by player 2" },
                    "games_1":        { "type": "int",    "description": "games won by player 1 in the current set" },
                    "games_2":        { "type": "int",    "description": "games won by player 2 in the current set" },
                    "server":         { "type": "int",    "description": "serving side, 1 or 2; 0 unknown" },
                    "break_point":    { "type": "bool",   "description": "the receiver holds a break point (never in a tiebreak)" },
                    "is_tiebreak":    { "type": "bool",   "description": "the current game is a tiebreak" },
                    "score_age_secs": { "type": "int",    "description": "age of the score's own timestamp; -1 unknown" },
                    "match_label":    { "type": "string", "description": "\"A vs B\"" },
                    "tournament":     { "type": "string" },
                    "tour":           { "type": "string", "description": "atp, wta, challenger, itf, juniors" },
                    "points":         { "type": "string", "description": "in-game points, e.g. 30-40" },
                    "score_at":       { "type": "string", "description": "the score's timestamp as the feed gave it" }
                },
                "params": {
                    "tour": { "type": "string", "default": "", "description": "atp, wta, challenger, itf, juniors, or blank for all tours" }
                }
            }),
            source: TENNIS_LIVE,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::super::manifest::RaptorManifest;
    use super::super::runtime::{self, FieldValue};
    use chrono::{TimeZone, Utc};
    use rhai::{Dynamic, Map};
    use std::collections::BTreeMap;

    #[test]
    fn every_template_passes_its_own_checks() {
        for t in super::all() {
            let m: RaptorManifest = serde_json::from_value(t.manifest.clone()).unwrap();
            super::super::store::check_for_save(&m, t.source).unwrap_or_else(|p| panic!("{}: {p:?}", t.id));
        }
    }

    // ── tennis_live fixtures: the compiled raptor's unit tests, against the script ──

    fn tennis() -> (RaptorManifest, rhai::AST) {
        let t = super::all().into_iter().find(|t| t.id == "tennis_live").unwrap();
        let m: RaptorManifest = serde_json::from_value(t.manifest).unwrap();
        let ast = runtime::compile(t.source).unwrap();
        (m, ast)
    }

    /// 2026-08-16 14:00:30Z, the compiled tests' clock.
    /// A fresh `this` for one call (a `const` cannot be borrowed mutably without a warning).
    fn fresh() -> Dynamic { Dynamic::UNIT }

    fn now_secs() -> i64 { Utc.with_ymd_and_hms(2026, 8, 16, 14, 0, 30).unwrap().timestamp() }

    fn ctx(tour: &str) -> Map {
        let mut p = BTreeMap::new();
        p.insert("tour".to_string(), super::super::manifest::RaptorParamValue::Str(tour.into()));
        let mut c = Map::new();
        c.insert("params".into(), runtime::params_value(&p));
        c.insert("now_secs".into(), Dynamic::from_int(now_secs()));
        c.insert("name".into(), "tennis_live".into());
        c
    }

    fn body_with(matches: &[serde_json::Value]) -> Dynamic {
        runtime::json_to_dynamic(&serde_json::json!({
            "data": matches,
            "meta": { "limit": 50, "offset": 0, "count": matches.len(), "total": matches.len(), "has_more": false }
        })).unwrap()
    }

    fn live_match(id: i64, ts: &str, server: serde_json::Value, points: serde_json::Value, is_tiebreak: bool) -> serde_json::Value {
        serde_json::json!({
            "id": id, "tournament": "Cincinnati Open", "tour": "atp", "status": "live", "is_doubles": false,
            "players": { "p1": { "id": 10, "name": "C. Alcaraz" }, "p2": { "id": 11, "name": "J. Sinner" } },
            "score": { "sets": [1, 0], "games": [[6, 3], [4, 5]], "points": points, "server": server, "is_tiebreak": is_tiebreak, "timestamp": ts }
        })
    }

    fn parse(body: Dynamic, state: &mut Dynamic) -> runtime::Parsed {
        let (m, ast) = tennis();
        runtime::call_parse(&ast, &m, ctx(""), body, state).unwrap_or_else(|e| panic!("{e}"))
    }

    fn int(p: &runtime::Parsed, k: &str) -> i64 { match p.fields.get(k) { Some(FieldValue::Int(i)) => *i, other => panic!("{k}: {other:?}") } }
    fn boolean(p: &runtime::Parsed, k: &str) -> bool { match p.fields.get(k) { Some(FieldValue::Bool(b)) => *b, other => panic!("{k}: {other:?}") } }
    fn text(p: &runtime::Parsed, k: &str) -> String { match p.fields.get(k) { Some(FieldValue::Str(s)) => s.clone(), other => panic!("{k}: {other:?}") } }

    #[test]
    fn the_request_carries_the_optional_tour_filter() {
        let (_, ast) = tennis();
        let r = runtime::call_request(&ast, ctx(""), &mut fresh()).unwrap();
        assert_eq!((r.path.as_str(), r.query.clone()), ("/api/public/v1/matches", vec![("status".to_string(), "live".to_string())]));
        let r = runtime::call_request(&ast, ctx("wta"), &mut fresh()).unwrap();
        assert_eq!(r.query, vec![("status".to_string(), "live".to_string()), ("tour".to_string(), "wta".to_string())]);
    }

    #[test]
    fn parses_live_match_state() {
        let mut st = Dynamic::UNIT;
        let p = parse(body_with(&[live_match(42, "2026-08-16T14:00:10Z", serde_json::json!(1), serde_json::json!(["30", "40"]), false)]), &mut st);
        assert_eq!(int(&p, "num_live"), 1);
        assert_eq!((int(&p, "sets_1"), int(&p, "sets_2")), (1, 0));
        assert_eq!((int(&p, "games_1"), int(&p, "games_2")), (3, 5), "current set = last entry of each per-set list");
        assert_eq!(int(&p, "server"), 1);
        assert_eq!(text(&p, "points"), "30-40");
        assert!(boolean(&p, "break_point"), "server 1 at 30, receiver at 40");
        assert!(!boolean(&p, "is_tiebreak"));
        assert_eq!(int(&p, "score_age_secs"), 20);
        assert!(!p.stale);
        assert_eq!(text(&p, "match_label"), "C. Alcaraz vs J. Sinner");
        assert_eq!(text(&p, "tournament"), "Cincinnati Open");
        assert_eq!(text(&p, "tour"), "atp");
        assert_eq!(text(&p, "score_at"), "2026-08-16T14:00:10Z");
        assert_eq!(st.read_lock::<Map>().unwrap()["tracked"].as_int().unwrap(), 42);
    }

    #[test]
    fn break_point_matrix() {
        let cases: &[(serde_json::Value, serde_json::Value, serde_json::Value, bool, bool)] = &[
            (serde_json::json!(1), serde_json::json!("0"),  serde_json::json!("40"), false, true),
            (serde_json::json!(1), serde_json::json!("15"), serde_json::json!("40"), false, true),
            (serde_json::json!(1), serde_json::json!("30"), serde_json::json!("40"), false, true),
            (serde_json::json!(2), serde_json::json!("40"), serde_json::json!("15"), false, true),
            (serde_json::json!(1), serde_json::json!("40"), serde_json::json!("40"), false, false),
            (serde_json::json!(1), serde_json::json!("40"), serde_json::json!("AD"), false, true),
            (serde_json::json!(1), serde_json::json!("AD"), serde_json::json!("40"), false, false),
            (serde_json::json!(2), serde_json::json!("AD"), serde_json::json!("40"), false, true),
            (serde_json::json!(1), serde_json::json!("40"), serde_json::json!("30"), false, false),
            (serde_json::json!(1), serde_json::json!("15"), serde_json::json!("15"), false, false),
            (serde_json::json!(1), serde_json::json!("30"), serde_json::json!("40"), true,  false),
            (serde_json::json!(0), serde_json::json!("30"), serde_json::json!("40"), false, false),
            (serde_json::Value::Null, serde_json::json!("30"), serde_json::json!("40"), false, false),
            (serde_json::json!(1), serde_json::Value::Null, serde_json::json!("40"), false, false),
            (serde_json::json!(1), serde_json::json!("30"), serde_json::Value::Null, false, false),
        ];
        for (server, p1, p2, tb, expected) in cases {
            let p = parse(body_with(&[live_match(1, "2026-08-16T14:00:10Z", server.clone(), serde_json::json!([p1, p2]), *tb)]), &mut fresh());
            assert_eq!(boolean(&p, "break_point"), *expected, "server={server} p1={p1} p2={p2} tiebreak={tb}");
        }
    }

    #[test]
    fn tiebreak_state_is_reported_but_never_a_break_point() {
        let p = parse(body_with(&[live_match(7, "2026-08-16T14:00:25Z", serde_json::json!(2), serde_json::json!(["6", "5"]), true)]), &mut fresh());
        assert!(boolean(&p, "is_tiebreak"));
        assert!(!boolean(&p, "break_point"));
        assert_eq!(text(&p, "points"), "6-5");
    }

    #[test]
    fn null_points_and_empty_games_do_not_fail() {
        let mut m = live_match(9, "2026-08-16T13:00:00Z", serde_json::Value::Null, serde_json::json!([null, null]), false);
        m["score"]["games"] = serde_json::json!([[], []]);
        let p = parse(body_with(&[m]), &mut fresh());
        assert_eq!((int(&p, "games_1"), int(&p, "games_2")), (0, 0));
        assert_eq!(int(&p, "server"), 0);
        assert!(!boolean(&p, "break_point"));
        assert_eq!(text(&p, "points"), "");
    }

    #[test]
    fn tracks_the_freshest_score_then_sticks_to_it_then_rotates() {
        let older = live_match(1, "2026-08-16T13:59:00Z", serde_json::json!(1), serde_json::json!(["0", "0"]), false);
        let fresher = live_match(2, "2026-08-16T14:00:20Z", serde_json::json!(2), serde_json::json!(["15", "30"]), false);
        let mut st = Dynamic::UNIT;
        let p = parse(body_with(&[older.clone(), fresher.clone()]), &mut st);
        assert_eq!(st.read_lock::<Map>().unwrap()["tracked"].as_int().unwrap(), 2, "no prior match: the freshest score wins");
        assert_eq!(int(&p, "num_live"), 2);
        let mut st = { let mut m = Map::new(); m.insert("tracked".into(), Dynamic::from_int(1)); Dynamic::from_map(m) };
        parse(body_with(&[older, fresher.clone()]), &mut st);
        assert_eq!(st.read_lock::<Map>().unwrap()["tracked"].as_int().unwrap(), 1, "a tracked match stays tracked while live");
        parse(body_with(&[fresher]), &mut st);
        assert_eq!(st.read_lock::<Map>().unwrap()["tracked"].as_int().unwrap(), 2, "gone from the list: rotate to the freshest");
    }

    #[test]
    fn a_stale_score_is_flagged_not_hidden() {
        let p = parse(body_with(&[live_match(3, "2026-08-16T13:40:30Z", serde_json::json!(1), serde_json::json!(["15", "0"]), false)]), &mut fresh());
        assert_eq!(int(&p, "score_age_secs"), 1200);
        assert!(p.stale, "over 600 s: vipers read () but the fields are still published to the row");
        assert_eq!(text(&p, "match_label"), "C. Alcaraz vs J. Sinner");
    }

    #[test]
    fn a_missing_timestamp_reads_as_unknown_age_not_stale() {
        let mut m = live_match(4, "", serde_json::json!(1), serde_json::json!(["0", "0"]), false);
        m["score"]["timestamp"] = serde_json::Value::Null;
        let p = parse(body_with(&[m]), &mut fresh());
        assert_eq!(int(&p, "score_age_secs"), -1);
        assert!(!p.stale);
        assert_eq!(text(&p, "score_at"), "");
    }

    #[test]
    fn an_empty_live_list_is_healthy_and_neutral() {
        let mut st = { let mut m = Map::new(); m.insert("tracked".into(), Dynamic::from_int(5)); Dynamic::from_map(m) };
        let p = parse(body_with(&[]), &mut st);
        assert_eq!(int(&p, "num_live"), 0);
        assert_eq!(int(&p, "score_age_secs"), -1);
        assert!(!p.stale);
        assert!(p.fields.get("match_label").is_none(), "no tracked match: no label");
        assert!(st.read_lock::<Map>().unwrap()["tracked"].is_unit(), "the tracked id is dropped");
    }

    #[test]
    fn a_body_without_a_match_list_fails_the_poll() {
        let (m, ast) = tennis();
        let body = runtime::json_to_dynamic(&serde_json::json!({ "unexpected": true })).unwrap();
        let e = runtime::call_parse(&ast, &m, ctx(""), body, &mut fresh()).unwrap_err();
        assert!(e.contains("expected { data"), "{e}");
    }
}
