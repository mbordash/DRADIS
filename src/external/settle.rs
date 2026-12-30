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
use crate::venues::core::{Execution, MarketId, TokenResolution};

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

async fn settle_one(pool: &SqlitePool, venue: &dyn Execution, p: &PositionRow) {
    let leg = MarketId::new(p.token_id.clone());
    let pays = match tokio::time::timeout(READ_LIMIT, venue.resolution(&leg)).await {
        // Only a plain win or loss is booked; anything else waits [B185].
        Ok(Ok(TokenResolution::Resolved(v))) if v == Decimal::ONE || v == Decimal::ZERO => v,
        Ok(Ok(TokenResolution::NotClosed)) => {
            if let Ok(Ok(Some(bid))) = tokio::time::timeout(READ_LIMIT, venue.best_bid(&leg)).await {
                MARKS.lock().unwrap_or_else(|p| p.into_inner()).get_or_insert_with(HashMap::new).insert(p.token_id.clone(), bid);
            }
            return;
        }
        _ => return,
    };
    // Booked once the venue has paid: until then the account still lists the
    // holding, and the vipers' own result is what the account made without it.
    if !p.ghost && crate::venues::fill_confirm().is_none() {
        match tokio::time::timeout(READ_LIMIT, venue.token_balance(&leg)).await {
            Ok(Ok(n)) if n <= Decimal::ZERO => {}
            _ => return,
        }
    }
    // A sale in flight, or one whose answer was lost, is booked first.
    let Some(_exit) = crate::helpers::db::ExitClaim::take(&p.token_id) else { return };
    match store::open_orders(pool).await {
        Ok(o) if !o.iter().any(|o| o.ghost == p.ghost && (o.token_id == p.token_id || o.other_leg == p.token_id)) => {}
        _ => return,
    }
    match store::settle(pool, &p.token_id, p.ghost, pays).await {
        Ok(Some(pnl)) => {
            super::day::booked(pnl, p.ghost);
            if !p.ghost { crate::helpers::db::note_recent_exit(&p.token_id); }
            // The claim stays: the market is over, and on Polymarket
            // International the tokens are in the wallet until redeemed.
            info!("🏁 {}[{}] {} settled at ${pays}: P&L ${pnl:.4}", if p.ghost { "👻 " } else { "" }, super::STRATEGY, p.market);
        }
        Ok(None) => {}
        Err(e) => warn!("external orders: settlement of {} not booked, tried again next round: {e}", p.token_id),
    }
}
