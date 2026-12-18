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

//! [E130] What a script viper read beyond its own market on its last
//! evaluation, summarized for its Control Tower card: each squadron in
//! `ctx.peers` with its markets' YES quotes and ages, and each `ctx.watch`
//! entry with its status, rung counts, oldest book and fit. Built from the
//! values the script was handed, so the card shows what the script saw.

use rhai::{Dynamic, Map};
use serde_json::{json, Value};

/// Squadrons listed on a card at most (the rest are counted).
const MAX_PEERS_SHOWN: usize = 16;

fn num(v: Option<&Dynamic>) -> Value {
    let Some(v) = v else { return Value::Null };
    if let Ok(i) = v.as_int() {
        return json!(i);
    }
    if let Some(d) = v.clone().try_cast::<rust_decimal::Decimal>() {
        return rust_decimal::prelude::ToPrimitive::to_f64(&d).map_or(Value::Null, |f| json!(f));
    }
    Value::Null
}

fn text(v: Option<&Dynamic>) -> Value {
    v.and_then(|v| v.clone().into_string().ok()).map_or(Value::Null, Value::String)
}

fn map(v: Option<&Dynamic>) -> Option<Map> {
    v.and_then(|v| v.read_lock::<Map>().map(|m| m.clone()))
}

fn role(name: &str, r: &Map) -> Value {
    let yes = map(r.get("yes"));
    json!({
        "role": name,
        "market_name": text(r.get("market_name")),
        "secs_to_close": num(r.get("secs_to_close")),
        "book_age_ms": num(r.get("book_age_ms")),
        "yes_bid": num(yes.as_ref().and_then(|y| y.get("bid"))),
        "yes_ask": num(yes.as_ref().and_then(|y| y.get("ask"))),
    })
}

/// `ctx.peers` as the card lists it: squadrons by id, each with its live roles.
pub fn peers_summary(peers: &Dynamic) -> Value {
    let Some(all) = peers.read_lock::<Map>() else { return Value::Null };
    let mut ids: Vec<&str> = all.keys().map(|k| k.as_str()).collect();
    ids.sort_unstable();
    let shown: Vec<Value> = ids.iter().take(MAX_PEERS_SHOWN).filter_map(|id| {
        let p = map(all.get(*id))?;
        let roles: Vec<Value> = ["hourly", "window", "ultra"].iter()
            .filter_map(|r| map(p.get(*r)).map(|m| role(r, &m)))
            .collect();
        Some(json!({
            "squadron_id": id,
            "asset": text(p.get("asset")),
            "age_ms": num(p.get("age_ms")),
            "roles": roles,
        }))
    }).collect();
    json!({ "squadrons": shown, "total": ids.len() })
}

/// One `ctx.watch` entry: its status, and for a ready ladder how many rungs
/// stream, how many are quoted on both sides, the oldest book among them, and
/// the fit.
pub fn watch_summary(name: &str, kind: &str, value: &Dynamic, status: &str) -> Value {
    let mut out = json!({ "name": name, "kind": kind, "status": status });
    let Some(l) = value.read_lock::<Map>() else { return out };
    let rungs: Vec<Map> = l.get("rungs").and_then(|r| r.read_lock::<rhai::Array>().map(|a| a.clone()))
        .map(|a| a.into_iter().filter_map(|r| r.try_cast::<Map>()).collect()).unwrap_or_default();
    let mut quoted = 0;
    let mut oldest: Option<i64> = None;
    for r in &rungs {
        let Some(yes) = map(r.get("yes")) else { continue };
        if yes.get("bid").is_some_and(|b| !b.is_unit()) && yes.get("ask").is_some_and(|a| !a.is_unit()) {
            quoted += 1;
        }
        if let Some(age) = r.get("book_age_ms").and_then(|a| a.as_int().ok()) {
            oldest = Some(oldest.map_or(age, |o: i64| o.max(age)));
        }
    }
    let strike = |r: Option<&Map>| num(r.and_then(|r| r.get("strike")));
    let fit = map(l.get("fit")).map_or(Value::Null, |f| json!({
        "center": num(f.get("center")), "sigma": num(f.get("sigma")),
        "n": num(f.get("n")), "max_resid_z": num(f.get("max_resid_z")),
    }));
    let o = out.as_object_mut().expect("object");
    o.insert("close_secs".into(), num(l.get("close_secs")));
    o.insert("listed".into(), num(l.get("listed")));
    o.insert("streamed".into(), json!(rungs.len()));
    o.insert("quoted".into(), json!(quoted));
    o.insert("oldest_book_ms".into(), oldest.map_or(Value::Null, |a| json!(a)));
    o.insert("low_strike".into(), strike(rungs.first()));
    o.insert("high_strike".into(), strike(rungs.last()));
    o.insert("fit".into(), fit);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn d(x: rust_decimal::Decimal) -> Dynamic { Dynamic::from_decimal(x) }

    #[test]
    fn a_ready_ladder_summarizes_counts_ages_and_fit() {
        let mut yes = Map::new();
        yes.insert("bid".into(), d(dec!(0.40)));
        yes.insert("ask".into(), d(dec!(0.42)));
        let mut one_sided = Map::new();
        one_sided.insert("bid".into(), Dynamic::UNIT);
        one_sided.insert("ask".into(), d(dec!(0.05)));
        let rung = |k: i64, age: Dynamic, y: Dynamic| {
            let mut r = Map::new();
            r.insert("strike".into(), Dynamic::from_int(k));
            r.insert("book_age_ms".into(), age);
            r.insert("yes".into(), y);
            Dynamic::from_map(r)
        };
        let mut fit = Map::new();
        fit.insert("center".into(), d(dec!(87012.5)));
        fit.insert("sigma".into(), d(dec!(310)));
        fit.insert("n".into(), Dynamic::from_int(2));
        fit.insert("max_resid_z".into(), d(dec!(0.02)));
        let mut l = Map::new();
        l.insert("close_secs".into(), Dynamic::from_int(1200));
        l.insert("listed".into(), Dynamic::from_int(188));
        l.insert("rungs".into(), Dynamic::from_array(vec![
            rung(86900, Dynamic::from_int(800), Dynamic::from_map(yes.clone())),
            rung(87000, Dynamic::from_int(2500), Dynamic::from_map(yes)),
            rung(87100, Dynamic::from_int(90), Dynamic::from_map(one_sided)),
            rung(87200, Dynamic::UNIT, Dynamic::UNIT),
        ]));
        l.insert("fit".into(), Dynamic::from_map(fit));
        let s = watch_summary("ladder", "strike_ladder", &Dynamic::from_map(l), "ready");
        assert_eq!(s["streamed"], 4);
        assert_eq!(s["quoted"], 2);
        assert_eq!(s["oldest_book_ms"], 2500);
        assert_eq!((s["low_strike"].clone(), s["high_strike"].clone()), (json!(86900), json!(87200)));
        assert_eq!(s["fit"]["center"], 87012.5);
        assert_eq!(s["listed"], 188);

        let waiting = watch_summary("ladder", "strike_ladder", &Dynamic::UNIT, "listing the ladder");
        assert_eq!(waiting["status"], "listing the ladder");
        assert!(waiting.get("streamed").is_none());
    }

    #[test]
    fn peers_list_by_id_with_their_live_roles() {
        let mut yes = Map::new();
        yes.insert("bid".into(), d(dec!(0.55)));
        yes.insert("ask".into(), Dynamic::UNIT);
        let mut hourly = Map::new();
        hourly.insert("market_name".into(), "BTC 10pm".into());
        hourly.insert("book_age_ms".into(), Dynamic::from_int(120));
        hourly.insert("yes".into(), Dynamic::from_map(yes));
        let peer = |asset: &str, h: Dynamic| {
            let mut p = Map::new();
            p.insert("asset".into(), asset.into());
            p.insert("age_ms".into(), Dynamic::from_int(40));
            p.insert("hourly".into(), h);
            p.insert("window".into(), Dynamic::UNIT);
            p.insert("ultra".into(), Dynamic::UNIT);
            Dynamic::from_map(p)
        };
        let mut all = Map::new();
        all.insert("eth-open".into(), peer("eth", Dynamic::UNIT));
        all.insert("btc-open".into(), peer("btc", Dynamic::from_map(hourly)));
        let s = peers_summary(&Dynamic::from_map(all));
        assert_eq!(s["total"], 2);
        assert_eq!(s["squadrons"][0]["squadron_id"], "btc-open");
        let r = &s["squadrons"][0]["roles"][0];
        assert_eq!((r["role"].clone(), r["yes_bid"].clone(), r["yes_ask"].clone()), (json!("hourly"), json!(0.55), Value::Null));
        assert_eq!(s["squadrons"][1]["roles"].as_array().unwrap().len(), 0);
    }
}
