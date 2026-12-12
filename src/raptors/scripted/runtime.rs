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

//! [E123] The sandbox a scripted raptor runs in, the translation of a JSON body
//! into what `parse` reads, and the check of what `parse` returns against the
//! manifest's declared fields.
//!
//! A second `Engine`, not the vipers' one: a viper call is a 20 Hz tick with a
//! 50k-operation budget, while `parse` walks a body of a hundred matches once
//! every fifteen minutes on a blocking thread. Same sandbox otherwise: no
//! files, network, clock, modules, `eval` or `sleep`; numbers with a decimal
//! point are `Decimal`.

use std::collections::BTreeMap;
use std::sync::OnceLock;

use rhai::packages::Package;
use rhai::{Dynamic, Engine, EvalAltResult, Map, Scope, AST};
use rust_decimal::Decimal;
use serde_json::Value;

use super::manifest::{RaptorManifest, RaptorParamValue, MAX_STRING_FIELD, RESERVED_FIELDS};

/// Operations one `request` or `parse` call may spend. Two million is about a
/// second of work on the smallest instance: enough to walk a large body, far
/// short of stalling the blocking pool.
pub const MAX_OPERATIONS: u64 = 2_000_000;
/// JSON nodes the engine will turn into script values from one body.
pub const MAX_JSON_NODES: usize = 20_000;
/// Nesting the engine will follow in a body.
pub const MAX_JSON_DEPTH: usize = 32;
/// A string inside a body is cut to this many bytes on its way in.
pub const MAX_BODY_STRING: usize = 16 * 1024;
/// Query keys and values a `request` may return.
pub const MAX_QUERY_PAIRS: usize = 32;
pub const MAX_QUERY_VALUE: usize = 256;

/// What `request(ctx)` asked for. Unchecked against the manifest here: `net`
/// does that, next to the URL it builds.
#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub path: String,
    /// In the order the script gave them.
    pub query: Vec<(String, String)>,
}

/// One published field value.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    Int(i64),
    Decimal(Decimal),
    Bool(bool),
    Str(String),
}

impl FieldValue {
    pub fn to_dynamic(&self) -> Dynamic {
        match self {
            FieldValue::Int(i) => Dynamic::from_int(*i),
            FieldValue::Decimal(d) => Dynamic::from_decimal(*d),
            FieldValue::Bool(b) => (*b).into(),
            FieldValue::Str(s) => s.clone().into(),
        }
    }

    pub fn to_json(&self) -> Value {
        match self {
            FieldValue::Int(i) => Value::from(*i),
            FieldValue::Decimal(d) => Value::String(d.normalize().to_string()),
            FieldValue::Bool(b) => Value::Bool(*b),
            FieldValue::Str(s) => Value::String(s.clone()),
        }
    }
}

/// What one `parse` call published.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Parsed {
    pub fields: BTreeMap<String, FieldValue>,
    /// The script's own word that its sample is old (`stale: true`): the
    /// signal reads `()` to vipers and the health row says so.
    pub stale: bool,
}

/// The raptors' engine.
pub fn engine() -> &'static Engine {
    static ENGINE: OnceLock<Engine> = OnceLock::new();
    ENGINE.get_or_init(build_engine)
}

fn build_engine() -> Engine {
    let mut e = Engine::new_raw();
    e.register_global_module(rhai::packages::StandardPackage::new().as_shared_module());
    e.set_max_operations(MAX_OPERATIONS);
    e.set_max_call_levels(32);
    e.set_max_expr_depths(64, 32);
    e.set_max_string_size(MAX_BODY_STRING);
    e.set_max_array_size(MAX_JSON_NODES);
    e.set_max_map_size(MAX_JSON_NODES);
    e.disable_symbol("eval");
    // As in the vipers' engine: the core package's `sleep` is a real thread
    // sleep outside the operation counter; shadowed so it cannot be called.
    e.register_fn("sleep", |_: rhai::INT| -> Result<(), Box<EvalAltResult>> {
        Err("sleep() is not available to scripts".into())
    });
    e.on_print(|_| {});
    e.on_debug(|_, _, _| {});
    e.register_fn("to_decimal", |i: Dynamic| num(i));
    e.register_fn("min", |a: Dynamic, b: Dynamic| -> Result<Decimal, Box<EvalAltResult>> { Ok(num(a)?.min(num(b)?)) });
    e.register_fn("max", |a: Dynamic, b: Dynamic| -> Result<Decimal, Box<EvalAltResult>> { Ok(num(a)?.max(num(b)?)) });
    e.register_fn("clamp", |x: Dynamic, lo: Dynamic, hi: Dynamic| -> Result<Decimal, Box<EvalAltResult>> {
        Ok(num(x)?.max(num(lo)?).min(num(hi)?))
    });
    // A provider's timestamps arrive as RFC 3339 strings and the script has no
    // clock API; this turns one into Unix seconds so `ctx.now_secs - at` gives
    // the age of a sample. `()` for anything that is not such a timestamp.
    e.register_fn("parse_rfc3339", |s: rhai::ImmutableString| -> Dynamic {
        chrono::DateTime::parse_from_rfc3339(s.trim()).map(|t| Dynamic::from_int(t.timestamp())).unwrap_or(Dynamic::UNIT)
    });
    e
}

fn num(v: Dynamic) -> Result<Decimal, Box<EvalAltResult>> {
    if let Ok(d) = v.as_decimal() { return Ok(d); }
    if let Ok(i) = v.as_int() { return Ok(Decimal::from(i)); }
    Err(format!("expected a number, got {}", v.type_name()).into())
}

/// Compile a script and check that it defines what the scheduler calls.
pub fn compile(source: &str) -> Result<AST, String> {
    let ast = engine().compile(source).map_err(|e| e.to_string())?;
    let has = |name: &str, arity: usize| ast.iter_functions().any(|f| f.name == name && f.params.len() == arity);
    let mut missing = Vec::new();
    if !has("request", 1) { missing.push("fn request(ctx)"); }
    if !has("parse", 2) { missing.push("fn parse(ctx, body)"); }
    if !missing.is_empty() {
        return Err(format!("the script must define {}", missing.join(" and ")));
    }
    Ok(ast)
}

/// The same short fingerprint the vipers stamp on their records.
pub fn source_hash(source: &str) -> String { crate::vipers::scripted::runtime::source_hash(source) }

fn call(ast: &AST, f: &str, args: impl rhai::FuncArgs, state: &mut Dynamic) -> Result<Dynamic, String> {
    if !state.is_map() { *state = Map::new().into(); }
    let opts = rhai::CallFnOptions::new().bind_this_ptr(state).eval_ast(false);
    engine()
        .call_fn_with_options::<Dynamic>(opts, &mut Scope::new(), ast, f, args)
        .map_err(|e| format!("{f}(): {e}"))
}

/// `ctx.params` for a raptor's resolved parameters.
pub fn params_value(params: &BTreeMap<String, RaptorParamValue>) -> Dynamic {
    let mut p = Map::new();
    for (k, v) in params {
        p.insert(k.as_str().into(), match v {
            RaptorParamValue::Bool(b) => (*b).into(),
            RaptorParamValue::Int(n) => Dynamic::from_int(*n),
            RaptorParamValue::Decimal(x) => Dynamic::from_decimal(*x),
            RaptorParamValue::Str(s) => s.clone().into(),
        });
    }
    Dynamic::from_map(p)
}

/// Call `request(ctx)` with `state` bound as `this` and read the request it
/// returns: `#{ path: "/...", query: #{ k: v } }`, the query optional.
pub fn call_request(ast: &AST, ctx: Map, state: &mut Dynamic) -> Result<Request, String> {
    let out = call(ast, "request", (ctx,), state)?;
    parse_request(out)
}

pub fn parse_request(out: Dynamic) -> Result<Request, String> {
    let m = out.try_cast::<Map>().ok_or("request() must return a map like #{ path: \"/api/v1/x\", query: #{ status: \"live\" } }")?;
    let path = m.get("path").filter(|v| !v.is_unit()).ok_or("request() must return a 'path'")?;
    let path = path.clone().into_immutable_string().map_err(|t| format!("'path' must be a string, got {t}"))?.to_string();
    let mut query = Vec::new();
    if let Some(q) = m.get("query").filter(|v| !v.is_unit()) {
        let q = q.read_lock::<Map>().ok_or("'query' must be a map")?;
        if q.len() > MAX_QUERY_PAIRS { return Err(format!("'query' may carry at most {MAX_QUERY_PAIRS} keys")); }
        for (k, v) in q.iter() {
            let key = k.to_string();
            if !(1..=32).contains(&key.len()) || !key.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') {
                return Err(format!("query key '{key}' must be 1-32 characters of a-z, 0-9 and _"));
            }
            let val = if v.is_unit() { continue }
                else if let Some(s) = v.read_lock::<rhai::ImmutableString>() { s.to_string() }
                else if let Ok(i) = v.as_int() { i.to_string() }
                else if let Ok(b) = v.as_bool() { b.to_string() }
                else if let Ok(d) = v.as_decimal() { d.normalize().to_string() }
                else { return Err(format!("query value for '{key}' must be a string, number or bool, got {}", v.type_name())) };
            if val.len() > MAX_QUERY_VALUE || val.chars().any(|c| c.is_control()) {
                return Err(format!("query value for '{key}' is over {MAX_QUERY_VALUE} characters or carries control characters"));
            }
            query.push((key, val));
        }
    }
    Ok(Request { path, query })
}

/// Call `parse(ctx, body)` with `state` bound as `this` and check what it
/// returns against the manifest: only declared fields, each of its type, plus
/// the reserved `stale` flag. A missing declared field is simply absent.
pub fn call_parse(ast: &AST, manifest: &RaptorManifest, ctx: Map, body: Dynamic, state: &mut Dynamic) -> Result<Parsed, String> {
    let out = call(ast, "parse", (ctx, body), state)?;
    check_output(manifest, out)
}

pub fn check_output(manifest: &RaptorManifest, out: Dynamic) -> Result<Parsed, String> {
    let m = out.try_cast::<Map>().ok_or("parse() must return a map of the fields the manifest declares")?;
    let mut parsed = Parsed::default();
    for (k, v) in m.iter() {
        let key = k.to_string();
        if key == "stale" {
            // `stale: m?.old` on a missing key is `()`: not stale, not an error.
            parsed.stale = if v.is_unit() { false } else { v.as_bool().map_err(|t| format!("'stale' must be true or false, got {t}"))? };
            continue;
        }
        if RESERVED_FIELDS.contains(&key.as_str()) {
            return Err(format!("parse() returned '{key}', which the engine writes itself"));
        }
        let Some(decl) = manifest.fields.get(&key) else {
            return Err(format!("parse() returned '{key}', which the manifest does not declare; declare it under fields or drop it"));
        };
        if v.is_unit() { continue; }
        let value = match decl.kind.as_str() {
            "int" => {
                // A body's `3.0` arrives as a decimal; a whole-valued decimal
                // is the int it means, as the params rule already allows.
                if let Ok(i) = v.as_int() { FieldValue::Int(i) }
                else if let Ok(d) = v.as_decimal() {
                    if !d.fract().is_zero() { return Err(format!("field '{key}' must be a whole number, got {d}")); }
                    FieldValue::Int(i64::try_from(d).map_err(|_| format!("field '{key}' is out of the int range"))?)
                } else { return Err(format!("field '{key}' must be an int, got {}", v.type_name())) }
            }
            "decimal" => {
                if let Ok(d) = v.as_decimal() { FieldValue::Decimal(d) }
                else if let Ok(i) = v.as_int() { FieldValue::Decimal(Decimal::from(i)) }
                else { return Err(format!("field '{key}' must be a number, got {}", v.type_name())) }
            }
            "bool" => FieldValue::Bool(v.as_bool().map_err(|t| format!("field '{key}' must be true or false, got {t}"))?),
            "string" => {
                let s = v.read_lock::<rhai::ImmutableString>().ok_or_else(|| format!("field '{key}' must be a string, got {}", v.type_name()))?;
                FieldValue::Str(s.chars().take(MAX_STRING_FIELD).collect())
            }
            other => return Err(format!("field '{key}' has an unknown type '{other}'")),
        };
        parsed.fields.insert(key, value);
    }
    Ok(parsed)
}

/// A JSON body as the script sees it: objects become maps, arrays become
/// arrays, whole numbers ints, other numbers decimals, strings cut to
/// [`MAX_BODY_STRING`], null `()`. Refused past [`MAX_JSON_NODES`] nodes or
/// [`MAX_JSON_DEPTH`] levels, so a provider's answer cannot blow the script's
/// memory before its operation cap even starts counting.
pub fn json_to_dynamic(v: &Value) -> Result<Dynamic, String> {
    let mut nodes = 0usize;
    walk(v, 0, &mut nodes)
}

fn walk(v: &Value, depth: usize, nodes: &mut usize) -> Result<Dynamic, String> {
    *nodes += 1;
    if *nodes > MAX_JSON_NODES { return Err(format!("the response has more than {MAX_JSON_NODES} values")); }
    // The root is level 1, so level MAX_JSON_DEPTH is depth MAX_JSON_DEPTH - 1.
    if depth >= MAX_JSON_DEPTH { return Err(format!("the response nests deeper than {MAX_JSON_DEPTH} levels")); }
    Ok(match v {
        Value::Null => Dynamic::UNIT,
        Value::Bool(b) => (*b).into(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() { Dynamic::from_int(i) }
            else {
                // serde_json prints small and large floats with an exponent
                // (`1.5e-7`, `1e21`), which `Decimal::from_str` refuses; a
                // number the decimal type cannot hold at all is an error, not
                // a silent `()` the script would read as "no data".
                let s = n.to_string();
                match s.parse::<Decimal>().or_else(|_| Decimal::from_scientific(&s)) {
                    Ok(d) => Dynamic::from_decimal(d),
                    Err(_) => return Err(format!("the response carries the number {s}, which does not fit a decimal")),
                }
            }
        }
        Value::String(s) => {
            if s.len() > MAX_BODY_STRING {
                let mut cut = s.as_str();
                let mut end = MAX_BODY_STRING;
                while !cut.is_char_boundary(end) { end -= 1; }
                cut = &cut[..end];
                cut.to_string().into()
            } else {
                s.clone().into()
            }
        }
        Value::Array(a) => {
            let mut out = rhai::Array::with_capacity(a.len().min(1024));
            for x in a { out.push(walk(x, depth + 1, nodes)?); }
            Dynamic::from_array(out)
        }
        Value::Object(o) => {
            let mut out = Map::new();
            for (k, x) in o { out.insert(k.as_str().into(), walk(x, depth + 1, nodes)?); }
            Dynamic::from_map(out)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::manifest::tests::manifest;
    use rust_decimal_macros::dec;

    const SCRIPT: &str = r#"
        fn request(ctx) {
            let q = #{ status: "live" };
            if ctx.params.tour != "" { q.tour = ctx.params.tour; }
            #{ path: "/api/public/v1/matches", query: q }
        }
        fn parse(ctx, body) {
            let live = body.data;
            if live.len() == 0 { return #{ num_live: 0, stale: false }; }
            let m = live[0];
            this.tracked = m.id;
            #{ num_live: live.len(), break_point: m.points == "30-40", match_label: m.label }
        }
    "#;

    fn ctx() -> Map {
        let mut c = Map::new();
        let mut p = BTreeMap::new();
        p.insert("tour".into(), RaptorParamValue::Str("atp".into()));
        c.insert("params".into(), params_value(&p));
        c.insert("now_secs".into(), Dynamic::from_int(1000));
        c
    }

    #[test]
    fn request_and_parse_round_trip_with_state() {
        let ast = compile(SCRIPT).unwrap();
        let mut st = Dynamic::UNIT;
        let r = call_request(&ast, ctx(), &mut st).unwrap();
        assert_eq!(r, Request { path: "/api/public/v1/matches".into(), query: vec![("status".into(), "live".into()), ("tour".into(), "atp".into())] });
        let body = json_to_dynamic(&serde_json::json!({ "data": [ { "id": 7, "points": "30-40", "label": "A v B" } ] })).unwrap();
        let p = call_parse(&ast, &manifest(), ctx(), body, &mut st).unwrap();
        assert_eq!(p.fields["num_live"], FieldValue::Int(1));
        assert_eq!(p.fields["break_point"], FieldValue::Bool(true));
        assert_eq!(p.fields["match_label"], FieldValue::Str("A v B".into()));
        assert!(!p.stale);
        assert_eq!(st.read_lock::<Map>().unwrap().get("tracked").unwrap().as_int().unwrap(), 7, "`this` persists");
        let empty = json_to_dynamic(&serde_json::json!({ "data": [] })).unwrap();
        let p = call_parse(&ast, &manifest(), ctx(), empty, &mut st).unwrap();
        assert_eq!(p.fields.len(), 1, "a field left out is absent, not zero: {:?}", p.fields);
    }

    #[test]
    fn undeclared_or_mistyped_fields_and_reserved_keys_are_refused() {
        let m = manifest();
        let out = |src: &str| {
            let ast = compile(&format!("fn request(ctx) {{ #{{ path: \"/\" }} }} fn parse(ctx, body) {{ {src} }}")).unwrap();
            { let mut st = Dynamic::UNIT; call_parse(&ast, &m, ctx(), Dynamic::UNIT, &mut st) }
        };
        assert!(out("#{ sets_1: 2 }").unwrap_err().contains("does not declare"));
        assert!(out("#{ num_live: \"two\" }").unwrap_err().contains("must be an int"));
        assert_eq!(out("#{ num_live: 3.0 }").unwrap().fields["num_live"], FieldValue::Int(3), "a whole-valued decimal is the int it means");
        assert!(out("#{ num_live: 3.5 }").unwrap_err().contains("whole number"));
        assert!(!out("#{ num_live: 1, stale: () }").unwrap().stale, "a unit stale flag is not stale and not an error");
        assert!(out("#{ feed_age_secs: 1 }").unwrap_err().contains("engine writes"));
        assert!(out("#{ stale: 1 }").unwrap_err().contains("'stale'"));
        assert!(out("42").unwrap_err().contains("must return a map"));
        let long = out(&format!("#{{ match_label: \"{}\" }}", "x".repeat(200))).unwrap();
        assert_eq!(long.fields["match_label"], FieldValue::Str("x".repeat(MAX_STRING_FIELD)), "strings are cut to the field cap");
        assert_eq!(out("#{ num_live: (), stale: true }").unwrap().stale, true);
    }

    #[test]
    fn a_bad_request_is_an_error_not_a_url() {
        let req = |src: &str| {
            let ast = compile(&format!("fn request(ctx) {{ {src} }} fn parse(ctx, body) {{ #{{}} }}")).unwrap();
            { let mut st = Dynamic::UNIT; call_request(&ast, ctx(), &mut st) }
        };
        assert!(req("#{ query: #{ a: 1 } }").unwrap_err().contains("'path'"));
        assert!(req("#{ path: 7 }").unwrap_err().contains("must be a string"));
        assert!(req("#{ path: \"/x\", query: #{ \"Bad-Key\": 1 } }").unwrap_err().contains("query key"));
        assert!(req("#{ path: \"/x\", query: #{ a: [1] } }").unwrap_err().contains("string, number or bool"));
        assert!(req("\"/x\"").unwrap_err().contains("must return a map"));
        let r = req("#{ path: \"/x\", query: #{ n: 1.50, b: true, skip: () } }").unwrap();
        assert_eq!(r.query, vec![("b".into(), "true".into()), ("n".into(), "1.5".into())], "unit values are left out, decimals normalized, keys in map order");
    }

    #[test]
    fn the_body_is_bounded_and_typed_on_the_way_in() {
        let d = json_to_dynamic(&serde_json::json!({ "i": 3, "d": 2.5, "big": 12345678901234567890u64, "s": "x", "n": null, "a": [1, 2], "tiny": 1.5e-7, "huge": 1e21 })).unwrap();
        let m = d.read_lock::<Map>().unwrap();
        assert_eq!(m["i"].as_int().unwrap(), 3);
        assert_eq!(m["d"].as_decimal().unwrap(), dec!(2.5));
        assert_eq!(m["big"].as_decimal().unwrap(), dec!(12345678901234567890), "an integer past i64 is a decimal, not an error");
        assert_eq!(m["tiny"].as_decimal().unwrap(), dec!(0.00000015), "an exponent form is read, not blanked");
        assert_eq!(m["huge"].as_decimal().unwrap(), dec!(1000000000000000000000));
        assert!(m["n"].is_unit());
        drop(m);
        assert!(json_to_dynamic(&serde_json::json!(1e40)).unwrap_err().contains("does not fit"), "past the decimal range is an error, not ()");
        let many: Vec<Value> = (0..MAX_JSON_NODES).map(|i| Value::from(i)).collect();
        assert!(json_to_dynamic(&Value::Array(many)).unwrap_err().contains("more than"));
        let mut deep = Value::Null;
        for _ in 0..(MAX_JSON_DEPTH + 2) { deep = Value::Array(vec![deep]); }
        assert!(json_to_dynamic(&deep).unwrap_err().contains("deeper"));
        let long = json_to_dynamic(&Value::String("é".repeat(MAX_BODY_STRING))).unwrap();
        assert!(long.into_immutable_string().unwrap().len() <= MAX_BODY_STRING, "cut on a character boundary");
    }

    #[test]
    fn the_sandbox_matches_the_vipers_and_a_runaway_parse_is_stopped() {
        assert!(compile("fn request(ctx) { eval(\"1\") } fn parse(ctx, body) { #{} }").is_err());
        assert!(compile("import \"x\" as y; fn request(ctx) { #{} } fn parse(ctx, body) { #{} }").is_err());
        let e = compile("fn request(ctx) { #{ path: \"/\" } }").unwrap_err();
        assert!(e.contains("fn parse(ctx, body)"), "{e}");
        let ast = compile("fn request(ctx) { #{ path: \"/\" } } fn parse(ctx, body) { loop {} }").unwrap();
        let t = std::time::Instant::now();
        let mut st = Dynamic::UNIT;
        let err = call_parse(&ast, &manifest(), ctx(), Dynamic::UNIT, &mut st).unwrap_err();
        assert!(err.contains("Too many operations"), "{err}");
        assert!(t.elapsed().as_secs() < 5, "stopped, took {:?}", t.elapsed());
        let ast = compile("fn request(ctx) { sleep(2); #{ path: \"/\" } } fn parse(ctx, body) { #{} }").unwrap();
        assert!({ let mut st = Dynamic::UNIT; call_request(&ast, ctx(), &mut st) }.is_err());
    }
}
