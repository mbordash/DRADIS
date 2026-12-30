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

//! [E148] External Orders: orders sent through DRADIS by the operator's own
//! software. The rules are in `docs/EXTERNAL_ORDERS.md`.
//!
//! A market belongs to a viper or to the caller, never both. What the caller
//! holds is kept in tables of its own, never in `open_positions`, and a market
//! the caller has is left out of the account's holdings as the vipers and the
//! sweeps read them. So nothing that manages, sizes, sells, adopts or settles a
//! viper's position ever meets an external one.

pub mod day;
pub mod orders;
pub mod settle;
pub mod store;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};

use crate::venues::core::Position;

/// The strategy external orders and trades are recorded under.
pub const STRATEGY: &str = "ExternalOrders";
/// The squadron they are recorded under. No squadron can have it: ids are
/// `<asset>-<slot>`.
pub const SQUADRON: &str = "external";

/// What a viper's card shows while the caller has its market.
pub const STAYS_OUT: &str = "stays out: your own software has this market through External Orders";

/// The legs of every market the caller has, both sides of each, and whether it
/// is settled that the market is the caller's. Until then a claim only keeps
/// vipers from buying: what the account holds there may be a viper's, and must
/// stay in sight of the sweeps that manage it.
#[derive(Default)]
struct Claims {
    live: HashMap<String, bool>,
    ghost: HashMap<String, bool>,
}

static CLAIMS: Mutex<Option<Claims>> = Mutex::new(None);
static LOADED: AtomicBool = AtomicBool::new(false);

fn claims() -> MutexGuard<'static, Option<Claims>> {
    CLAIMS.lock().unwrap_or_else(|p| p.into_inner())
}

fn with<T>(ghost: bool, f: impl FnOnce(&mut HashMap<String, bool>) -> T) -> T {
    let mut c = claims();
    let c = c.get_or_insert_with(Claims::default);
    f(if ghost { &mut c.ghost } else { &mut c.live })
}

/// Read back what earlier runs left. Until this has worked nobody can say
/// which markets are the caller's: buys are refused and holdings unreadable.
pub async fn ensure_loaded() -> anyhow::Result<()> {
    if cfg!(test) || LOADED.load(Ordering::Acquire) { return Ok(()); }
    static LOADING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _one = LOADING.lock().await;
    if LOADED.load(Ordering::Acquire) { return Ok(()); }
    let Some(pool) = store::pool() else { anyhow::bail!("no database is open") };
    load_from(&pool).await?;
    LOADED.store(true, Ordering::Release);
    Ok(())
}

async fn load_from(pool: &sqlx::SqlitePool) -> Result<(), sqlx::Error> {
    for (leg, other, ghost, sent) in store::claimed_markets(pool).await? {
        if sent { hold(&leg, &other, ghost) } else { claim(&leg, &other, ghost) }
    }
    day::load(pool).await
}

/// The caller wants a market: vipers stay out from here on. Before looking for
/// one that is already in.
pub fn claim(leg: &str, other: &str, ghost: bool) {
    with(ghost, |s| for l in [leg, other] { s.entry(l.to_string()).or_insert(false); });
}

/// The market is the caller's: no viper was in it, and its order goes out now.
pub fn hold(leg: &str, other: &str, ghost: bool) {
    with(ghost, |s| for l in [leg, other] { s.insert(l.to_string(), true); });
}

/// [`release_if_idle`], kept apart from orders being admitted: a new one's
/// claim must not go with an old one's.
async fn release(pool: &sqlx::SqlitePool, leg: &str, other: &str, ghost: bool) {
    let _one = orders::ADMIT.lock().await;
    release_if_idle(pool, leg, other, ghost).await;
}

/// Give a market back if the caller holds nothing in it and has no order there
/// without a final state. Kept when that cannot be read.
pub async fn release_if_idle(pool: &sqlx::SqlitePool, leg: &str, other: &str, ghost: bool) {
    match store::is_idle(pool, leg, other, ghost).await {
        Ok(true) => with(ghost, |s| { s.remove(leg); s.remove(other); }),
        Ok(false) => {}
        Err(e) => tracing::warn!("external orders: {leg} stays reserved, its state could not be read: {e}"),
    }
}

/// Whether the caller has this leg's market, or is asking for it.
pub fn claimed(leg: &str, ghost: bool) -> bool {
    with(ghost, |s| s.contains_key(leg))
}

/// Whether what the account holds of this leg is the caller's.
pub fn holds(leg: &str) -> bool {
    with(false, |s| s.get(leg) == Some(&true))
}

/// The account's holdings without those in the caller's markets.
pub async fn without_external(held: Vec<Position>) -> anyhow::Result<Vec<Position>> {
    Ok(split(held).await?.0)
}

/// The account's holdings without those in the caller's markets, and what
/// those cost.
pub async fn split(held: Vec<Position>) -> anyhow::Result<(Vec<Position>, rust_decimal::Decimal)> {
    ensure_loaded().await?;
    let (theirs, ours): (Vec<_>, Vec<_>) = held.into_iter().partition(|p| holds(p.market.as_str()));
    Ok((ours, theirs.iter().map(|p| p.shares * p.avg_price).sum()))
}

/// Whether the caller has this leg's market with real money, or ever traded it.
pub async fn has_or_had(leg: &str) -> Result<bool, sqlx::Error> {
    if holds(leg) { return Ok(true); }
    match store::pool() { Some(p) => store::ever_traded(&p, leg).await, None => Ok(false) }
}

/// Whether a viper must stay out of a market because the caller has it. For
/// the trade loops: [`journal::begin`](crate::venues::journal::begin) refuses
/// real buys in any case, but simulated ones never pass there.
pub fn keeps_out<'a>(legs: impl IntoIterator<Item = &'a str>, ghost: bool) -> bool {
    legs.into_iter().any(|l| claimed(l, ghost))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::MarketId;
    use rust_decimal_macros::dec;

    #[tokio::test]
    async fn a_callers_market_is_left_out_of_the_holdings_on_both_legs() {
        hold("EXT1#yes", "EXT1#no", false);
        // Asked for, not the caller's yet: a viper may be in it.
        claim("EXT3#yes", "EXT3#no", false);
        claim("EXT2#yes", "EXT2#no", true);
        let held = ["EXT1#yes", "EXT1#no", "EXT2#yes", "EXT3#yes"].map(|m| Position { market: MarketId::new(m), shares: dec!(1), avg_price: dec!(0.5) });
        let seen: Vec<String> = without_external(held.to_vec()).await.unwrap().into_iter().map(|p| p.market.as_str().to_string()).collect();
        assert_eq!(seen, ["EXT2#yes", "EXT3#yes"], "a simulated position hides no real one");
    }

    #[tokio::test]
    async fn a_market_is_the_callers_while_it_holds_or_awaits_anything_there() {
        let p = store::test_db().await;
        for (id, leg, state) in [("a", "EXT4", "unknown"), ("b", "EXT5", "filled"), ("c", "EXT6", "accepted")] { store::test_order(&p, id, leg, state, false).await; }
        store::test_position(&p, "EXT7", false).await;
        load_from(&p).await.unwrap();
        let has = |l: &str| (claimed(&format!("{l}#yes"), false), claimed(&format!("{l}#no"), false));
        assert_eq!((has("EXT4"), has("EXT5"), has("EXT6"), has("EXT7")), ((true, true), (false, false), (true, true), (true, true)));
        for l in ["EXT4", "EXT7"] { release_if_idle(&p, &format!("{l}#yes"), &format!("{l}#no"), false).await; }
        assert_eq!((has("EXT4"), has("EXT7")), ((true, true), (true, true)));
        sqlx::query("UPDATE external_orders SET state = 'unfilled'").execute(&p).await.unwrap();
        sqlx::query("DELETE FROM external_positions").execute(&p).await.unwrap();
        for l in ["EXT4", "EXT7"] { release_if_idle(&p, &format!("{l}#yes"), &format!("{l}#no"), false).await; }
        assert_eq!((has("EXT4"), has("EXT7")), ((false, false), (false, false)));
        // An unreadable database gives nothing back.
        claim("EXT8#yes", "EXT8#no", false);
        p.close().await;
        release_if_idle(&p, "EXT8#yes", "EXT8#no", false).await;
        assert_eq!(has("EXT8"), (true, true));
    }
}
