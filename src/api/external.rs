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
//! [E148] External Orders over HTTP.
//!
//! `/api/external/` is for the operator's own software. It answers to a key of
//! its own, kept as a hash, that opens these paths and nothing else, and it is
//! not behind `X-API-Key`. The Control Tower's side (the key, recent orders)
//! is an admin route under `/api/setup/external`.

use std::time::Duration;

use axum::{
    body::Bytes,
    extract::{Path, Query, Request, State},
    http::{header, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;

use crate::api::server::ApiState;
use crate::external::{orders, settle, store};
use crate::helpers::dynamic_config::ghosting_now;

/// How long a request waits for its order. It goes on without the request.
const WAIT: Duration = Duration::from_secs(20);

/// For the operator's software.
pub fn caller_routes() -> Router<ApiState> {
    Router::new()
        .route("/api/external/orders", post(send_order).get(list_orders))
        .route("/api/external/orders/{client_order_id}", get(one_order))
        .route("/api/external/positions", get(list_positions))
        .route("/api/external/status", get(status))
        .layer(axum::middleware::from_fn(require_caller_key))
}

/// For the Control Tower.
pub fn admin_routes() -> Router<ApiState> {
    Router::new()
        .route("/api/setup/external", get(panel))
        .route("/api/setup/external/key", post(new_key).delete(delete_key))
        .route("/api/setup/external/settle", post(settle_position))
        .layer(axum::middleware::from_fn(crate::api::setup::require_admin))
}

fn refuse(status: StatusCode, reason: &str, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "error": reason, "detail": detail.into() }))).into_response()
}

fn database() -> Result<SqlitePool, Response> {
    store::pool().ok_or_else(|| refuse(StatusCode::SERVICE_UNAVAILABLE, "starting", "the engine is still starting"))
}

fn broken(e: sqlx::Error) -> Response {
    refuse(StatusCode::SERVICE_UNAVAILABLE, "unavailable", format!("the engine's database did not answer: {e}"))
}

// ─── The key ─────────────────────────────────────────────────────────────────

fn hash(key: &str) -> String { Sha256::digest(key.as_bytes()).iter().map(|b| format!("{b:02x}")).collect() }

fn fresh_key() -> String {
    use argon2::password_hash::rand_core::{OsRng, RngCore};
    let mut b = [0u8; 32];
    OsRng.fill_bytes(&mut b);
    format!("dradis_ext_{}", b.iter().map(|b| format!("{b:02x}")).collect::<String>())
}

/// Compared in full whatever matches, so the time taken says nothing.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

async fn require_caller_key(req: Request, next: Next) -> Response {
    let given = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).map(str::trim);
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    let known = match store::key_hash(&pool).await { Ok(k) => k, Err(e) => return broken(e) };
    match (given, known) {
        (Some(g), Some((k, _))) if same(&hash(g), &k) => next.run(req).await,
        _ => refuse(StatusCode::UNAUTHORIZED, "bad_key", "send the External Orders key as Authorization: Bearer <key>"),
    }
}

/// The switch needs a key first: on without one, nothing could ever get in and
/// the panel would read as working.
pub(crate) async fn refuse_enabling_without_key(patch: &str) -> anyhow::Result<()> {
    let on = serde_json::from_str::<Value>(patch).ok().and_then(|v| v.get("external_orders_enabled")?.as_bool()) == Some(true);
    if !on { return Ok(()); }
    let Some(pool) = store::pool() else { anyhow::bail!("refused: the engine is still starting") };
    if store::key_hash(&pool).await?.is_none() {
        anyhow::bail!("refused: create a key for External Orders before turning it on (Setup, Risk & Engine)");
    }
    Ok(())
}

// ─── For the operator's software ─────────────────────────────────────────────

fn limits(s: &ApiState) -> orders::Limits {
    let c = s.config_rx.borrow();
    orders::Limits {
        enabled: c.external_orders_enabled, max_order: c.external_max_order_usdc, max_open: c.external_max_open_usdc,
        per_min: c.external_max_orders_per_min.max(1),
    }
}

fn mode(ghost: bool) -> &'static str { if ghost { "ghost" } else { "live" } }

fn at(ms: i64) -> Option<String> { chrono::DateTime::from_timestamp_millis(ms).map(|t| t.to_rfc3339()) }

fn order_json(o: &store::OrderRow) -> Value {
    json!({
        "client_order_id": o.client_order_id, "state": o.state, "reason": o.reason, "detail": o.detail,
        "market": o.token_id, "question": o.market, "outcome": o.outcome,
        "side": o.side, "shares": o.shares, "limit_price": o.price, "tif": o.tif,
        "filled": o.filled, "avg_price": o.avg_price, "fee": o.fee, "venue_order_id": o.order_id,
        "mode": mode(o.ghost), "source": o.source, "created_at": at(o.created_ms), "updated_at": at(o.updated_ms),
    })
}

fn order_status(o: &store::OrderRow) -> StatusCode {
    match o.state.as_str() {
        "refused" => StatusCode::UNPROCESSABLE_ENTITY,
        _ if o.is_final() => StatusCode::OK,
        _ => StatusCode::ACCEPTED,
    }
}

fn rejected(r: orders::Rejected) -> Response {
    use orders::Rejected::*;
    match r {
        Invalid(m) => refuse(StatusCode::BAD_REQUEST, "invalid_request", m),
        Disabled => refuse(StatusCode::FORBIDDEN, "disabled", "External Orders is off. Sells are still accepted"),
        RateLimited(n) => refuse(StatusCode::TOO_MANY_REQUESTS, "rate_limited", format!("the limit is {n} a minute")),
        IdUsed => refuse(StatusCode::CONFLICT, "id_used", "this client_order_id belongs to a different order"),
        NotRecorded(m) => refuse(StatusCode::SERVICE_UNAVAILABLE, "not_recorded", m),
        Unavailable(m) => refuse(StatusCode::SERVICE_UNAVAILABLE, "unavailable", m),
    }
}

async fn send_order(State(s): State<ApiState>, body: Bytes) -> Response {
    let req: orders::Request = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(e) => return refuse(StatusCode::BAD_REQUEST, "invalid_request", e.to_string()),
    };
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    if let Err(e) = crate::external::ensure_loaded().await { return refuse(StatusCode::SERVICE_UNAVAILABLE, "starting", format!("{e:#}")); }
    let Some(session) = s.cag.session() else { return refuse(StatusCode::SERVICE_UNAVAILABLE, "starting", "the engine is still starting") };
    match orders::submit(session.venue.clone(), pool, limits(&s), ghosting_now(), req, WAIT).await {
        Ok(o) => (order_status(&o), Json(order_json(&o))).into_response(),
        Err(r) => rejected(r),
    }
}

#[derive(serde::Deserialize)]
struct ListQuery { state: Option<String> }

/// `?state=open`: every order without a final state. Without it, the last 50.
async fn list_orders(Query(q): Query<ListQuery>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    let rows = match q.state.as_deref() {
        Some("open") => store::open_orders(&pool).await,
        None => store::recent_orders(&pool, 50).await,
        Some(_) => return refuse(StatusCode::BAD_REQUEST, "invalid_request", "state must be \"open\""),
    };
    match rows { Ok(r) => Json(r.iter().map(order_json).collect::<Vec<_>>()).into_response(), Err(e) => broken(e) }
}

async fn one_order(Path(id): Path<String>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    match store::order(&pool, &id).await {
        Ok(Some(o)) => Json(order_json(&o)).into_response(),
        Ok(None) => refuse(StatusCode::NOT_FOUND, "not_found", "no order has this client_order_id"),
        Err(e) => broken(e),
    }
}

fn position_json(p: &store::PositionRow) -> Value {
    json!({
        "market": p.token_id, "question": p.market, "outcome": p.outcome, "shares": p.shares, "avg_price": p.avg_price,
        "fees_paid": p.entry_fee, "bid": settle::mark(&p.token_id), "mode": mode(p.ghost), "opened_at": at(p.opened_ms),
    })
}

async fn list_positions() -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    match store::positions(&pool).await {
        Ok(rows) => Json(rows.iter().map(position_json).collect::<Vec<_>>()).into_response(),
        Err(e) => broken(e),
    }
}

async fn figures(s: &ApiState, pool: &SqlitePool) -> Result<Value, Response> {
    let ghost = ghosting_now();
    let (held, open) = (store::positions(pool).await.map_err(broken)?, store::open_orders(pool).await.map_err(broken)?);
    let l = limits(s);
    let used: Decimal = orders::in_use(&held, &open, ghost);
    Ok(json!({
        "enabled": l.enabled, "mode": mode(ghost), "ready": s.cag.session().is_some(),
        "max_order_usdc": l.max_order, "max_open_usdc": l.max_open, "open_usdc": used, "max_orders_per_min": l.per_min,
        "open_orders": open.len(), "positions": held.len(),
    }))
}

async fn status(State(s): State<ApiState>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    match figures(&s, &pool).await { Ok(v) => Json(v).into_response(), Err(r) => r }
}

// ─── For the Control Tower ───────────────────────────────────────────────────

async fn panel(State(s): State<ApiState>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    let mut v = match figures(&s, &pool).await { Ok(v) => v, Err(r) => return r };
    let read = async { Ok::<_, sqlx::Error>((store::key_hash(&pool).await?, store::recent_orders(&pool, 50).await?, store::positions(&pool).await?)) };
    let (key, recent, held) = match read.await { Ok(v) => v, Err(e) => return broken(e) };
    v["held"] = json!(held.iter().map(position_json).collect::<Vec<_>>());
    v["key_created_at"] = json!(key.and_then(|(_, ms)| at(ms)));
    v["orders"] = json!(recent.iter().map(order_json).collect::<Vec<_>>());
    Json(v).into_response()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Settle { market: String, mode: String, pays: String }

/// The operator says what a finished market paid, where the venue does not.
async fn settle_position(State(s): State<ApiState>, Json(r): Json<Settle>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    let Some(session) = s.cag.session() else { return refuse(StatusCode::SERVICE_UNAVAILABLE, "starting", "the engine is still starting") };
    let ghost = match r.mode.as_str() { "live" => false, "ghost" => true, _ => return refuse(StatusCode::BAD_REQUEST, "invalid", "mode is live or ghost") };
    let Ok(pays) = r.pays.trim().parse::<Decimal>() else { return refuse(StatusCode::BAD_REQUEST, "invalid", "pays is a dollar amount from 0 to 1") };
    match settle::by_operator(&pool, session.venue.as_ref(), &r.market, ghost, pays).await {
        Ok(pnl) => Json(json!({ "ok": true, "pnl": pnl })).into_response(),
        Err(why) => refuse(StatusCode::CONFLICT, "not_settled", why),
    }
}

/// Create the key, or replace it: the old one stops working at once. This is
/// the only time the key itself is shown.
async fn new_key() -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    let key = fresh_key();
    match store::set_key_hash(&pool, Some(&hash(&key))).await {
        Ok(()) => { tracing::info!("🔑 External Orders: a new key was created"); Json(json!({ "key": key })).into_response() }
        Err(e) => broken(e),
    }
}

async fn delete_key(State(s): State<ApiState>) -> Response {
    let pool = match database() { Ok(p) => p, Err(r) => return r };
    // On without a key would read as working.
    if s.config_rx.borrow().external_orders_enabled {
        if let Err(e) = crate::api::server::apply_global_patch(&s, r#"{"external_orders_enabled":false}"#, true).await {
            return refuse(StatusCode::SERVICE_UNAVAILABLE, "unavailable", format!("External Orders could not be turned off: {e:#}"));
        }
    }
    match store::set_key_hash(&pool, None).await {
        Ok(()) => { tracing::info!("🔑 External Orders: the key was deleted"); Json(json!({ "ok": true })).into_response() }
        Err(e) => broken(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// axum panics on a bad or doubled route, which would stop the engine's API.
    #[test]
    fn the_routes_build() { let _ = caller_routes().merge(admin_routes()); }

    #[test]
    fn a_key_matches_only_its_own_hash() {
        let (a, b) = (fresh_key(), fresh_key());
        assert_ne!(a, b);
        assert_eq!(a.len(), "dradis_ext_".len() + 64);
        assert!(same(&hash(&a), &hash(&a)) && !same(&hash(&a), &hash(&b)) && !same(&hash(&a), ""));
    }

    #[test]
    fn an_order_with_an_unknown_field_is_refused() {
        let ok = r#"{"client_order_id":"a","market":"M#yes","side":"buy","shares":"5","limit_price":"0.4"}"#;
        assert!(serde_json::from_str::<orders::Request>(ok).is_ok());
        assert!(serde_json::from_str::<orders::Request>(&ok.replace("\"side\"", "\"price\":\"1\",\"side\"")).is_err());
        assert!(serde_json::from_str::<orders::Request>(&ok.replace("\"5\"", "5")).is_err(), "numbers are strings");
    }
}
