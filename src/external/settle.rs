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
//! [E148] Settling what the caller holds, on its own: no squadron has to fly
//! the market, or fly at all. The caller owns its exits, so nothing here ever
//! sells.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rust_decimal::Decimal;
use sqlx::SqlitePool;
use tracing::{info, warn};

use super::store::{self, PositionRow};
use crate::venues::core::{Execution, MarketId, Payout};

/// Seconds between two rounds over the open positions.
const EVERY: Duration = Duration::from_secs(60);
/// Seconds between two looks at orders without a final state.
const ORDERS_EVERY: Duration = Duration::from_secs(10);
const READ_LIMIT: Duration = Duration::from_secs(10);

/// What each leg held last sold for, for the Control Tower.
static MARKS: Mutex<Option<HashMap<String, Decimal>>> = Mutex::new(None);

/// The last bid read for a leg the caller holds.
pub fn mark(leg: &str) -> Option<Decimal> {
    MARKS.lock().unwrap_or_else(|p| p.into_inner()).as_ref()?.get(leg).copied()
}

/// Runs as long as the engine does.
pub async fn run(cag: crate::cag::Cag) {
    let mut settled_at: Option<tokio::time::Instant> = None;
    loop {
        tokio::time::sleep(ORDERS_EVERY).await;
        if let Err(e) = super::ensure_loaded().await {
            warn!("external orders: not ready ({e:#})");
            continue;
        }
        let (Some(pool), Some(session)) = (store::pool(), cag.session()) else { continue };
        let venue: Arc<dyn Execution> = session.venue.clone();
        super::orders::recover(&pool, venue.as_ref()).await;
        if settled_at.is_some_and(|t| t.elapsed() < EVERY) { continue; }
        settle_all(&pool, venue.as_ref()).await;
        settled_at = Some(tokio::time::Instant::now());
    }
}

pub(super) async fn settle_all(pool: &SqlitePool, venue: &dyn Execution) {
    let held = match store::positions(pool).await {
        Ok(p) => p,
        Err(e) => return warn!("external orders: positions could not be read: {e}"),
    };
    if let Some(m) = MARKS.lock().unwrap_or_else(|p| p.into_inner()).as_mut() { m.retain(|leg, _| held.iter().any(|p| &p.token_id == leg)); }
    for p in &held { settle_one(pool, venue, p).await; }
}

async fn payout(venue: &dyn Execution, leg: &MarketId) -> anyhow::Result<Payout> {
    tokio::time::timeout(READ_LIMIT, venue.payout(leg)).await.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer in time")))
}

async fn settle_one(pool: &SqlitePool, venue: &dyn Execution, p: &PositionRow) {
    let leg = MarketId::new(p.token_id.clone());
    match payout(venue, &leg).await {
        Ok(Payout::Open) => {
            if let Ok(Ok(Some(bid))) = tokio::time::timeout(READ_LIMIT, venue.best_bid(&leg)).await {
                MARKS.lock().unwrap_or_else(|p| p.into_inner()).get_or_insert_with(HashMap::new).insert(p.token_id.clone(), bid);
            }
        }
        Ok(Payout::Over) => {}
        Ok(Payout::Paid(v)) => if let Err(Wait::Database(e)) = book(pool, venue, p, v, "").await {
            warn!("external orders: settlement of {} not booked, tried again next round: {e}", p.token_id);
        },
        Err(e) => warn!("external orders: the venue could not say whether {} is settled, asked again next round: {e:#}", p.token_id),
    }
}

/// Why a result is not booked now.
#[derive(Debug)]
enum Wait { StillHeld, AccountUnread, OrderUnderWay, Database(sqlx::Error) }

/// Book `p` at `pays` a share. `None` when it was booked before.
async fn book(pool: &SqlitePool, venue: &dyn Execution, p: &PositionRow, pays: Decimal, by: &str) -> Result<Option<Decimal>, Wait> {
    // Booked once the venue has paid: until then the account still lists the
    // holding, and the vipers' own result is what the account made without it.
    if !p.ghost && crate::venues::fill_confirm().is_none() {
        match tokio::time::timeout(READ_LIMIT, venue.token_balance(&MarketId::new(p.token_id.clone()))).await {
            Ok(Ok(n)) if n <= Decimal::ZERO => {}
            Ok(Ok(_)) => return Err(Wait::StillHeld),
            _ => return Err(Wait::AccountUnread),
        }
    }
    // A sale in flight, or one whose answer was lost, is booked first.
    let Some(_exit) = crate::helpers::db::ExitClaim::take(&p.token_id) else { return Err(Wait::OrderUnderWay) };
    let open = store::open_orders(pool).await.map_err(Wait::Database)?;
    if open.iter().any(|o| o.ghost == p.ghost && (o.token_id == p.token_id || o.other_leg == p.token_id)) { return Err(Wait::OrderUnderWay); }
    let booked = store::settle(pool, &p.token_id, p.ghost, pays, by).await.map_err(Wait::Database)?;
    if let Some(pnl) = booked {
        super::day::booked(pnl, p.ghost);
        if !p.ghost { crate::helpers::db::note_recent_exit(&p.token_id); }
        // The claim stays: the market is over, and on Polymarket
        // International the tokens are in the wallet until redeemed.
        info!("🏁 {}[{}] {} settled at ${pays}{by}: P&L ${pnl:.4}", if p.ghost { "👻 " } else { "" }, super::STRATEGY, p.market);
    }
    Ok(booked)
}

/// Book a position at what the operator says the venue paid, for a market
/// whose result the venue does not give. Refused while the market is open, and
/// at any figure but the venue's own when it has one.
pub async fn by_operator(pool: &SqlitePool, venue: &dyn Execution, leg: &str, ghost: bool, pays: Decimal) -> Result<Decimal, String> {
    if pays < Decimal::ZERO || pays > Decimal::ONE { return Err("What one share paid is between $0 and $1.".into()); }
    let gone = || "That position is no longer open.".to_string();
    let database = |e: sqlx::Error| format!("The engine's database did not answer: {e}");
    let p = store::position(pool, leg, ghost).await.map_err(database)?.ok_or_else(gone)?;
    match payout(venue, &MarketId::new(leg)).await {
        Ok(Payout::Open) => return Err("This market is still open at the venue. Use Close Now to sell.".into()),
        Ok(Payout::Paid(v)) if v != pays => return Err(format!("The venue says this side paid ${} a share. DRADIS books that by itself.", v.normalize())),
        Ok(_) => {}
        Err(e) => return Err(format!("The venue could not be asked whether this market is over. Try again. ({e:#})")),
    }
    match book(pool, venue, &p, pays, " (entered by the operator)").await {
        Ok(Some(pnl)) => Ok(pnl),
        Ok(None) => Err(gone()),
        Err(Wait::StillHeld) => Err("Your account at the venue still holds this position, so it has not been paid yet.".into()),
        Err(Wait::AccountUnread) => Err("Your account at the venue could not be read. Try again.".into()),
        Err(Wait::OrderUnderWay) => Err("An order in this market has no result yet. Try again in a minute.".into()),
        Err(Wait::Database(e)) => Err(database(e)),
    }
}
