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

//! [B79] Put a squadron's open rows back into its in-memory position map.
//!
//! The Kalshi and Polymarket US loops build a fresh, empty map for every market
//! run, and a viper reads only the map: after an engine restart it did not know
//! what it held. It could buy the same leg again, and no exit (a stop, a
//! take-profit, the Sniper's cross exit) could fire for the first lot. The rows
//! in `open_positions` survive a restart, so the map is rebuilt from them when a
//! run starts and whenever the 15-minute slot is filled, before any viper is
//! evaluated on the market. Polymarket International does the same from the
//! wallet (`helpers::balance`).
//!
//! What comes back is what the map held before: the row's own size, price, fee
//! and open time. The account is asked only about a `pending` row, which is
//! either a quote that never traded or a fill the engine stopped too soon to
//! confirm. A row and an account that disagree about a confirmed position are
//! left to the dashboard sweep, as they are while the engine runs.

use rust_decimal::Decimal;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::helpers::db::{self, RestorableRow};
use crate::state::{Position, PositionKey, PositionMap};
use crate::venues::core::{Execution, MarketId};

/// How much of a `pending` row the account vouches for: what it holds on the
/// leg beyond what other rows already claim, never more than the row. `None`
/// when that is nothing, so the row is a quote that never traded.
fn vouched(row_shares: Decimal, held: Decimal, claimed: Decimal) -> Option<Decimal> {
    let free = held - claimed;
    (free > Decimal::ZERO).then(|| row_shares.min(free))
}

/// Vipers whose entries are YES+NO pairs; only their legs name a partner (a
/// partner on a single-leg viper would have the lifecycle repair a position
/// that was never half of anything).
fn is_paired(strategy: &str) -> bool {
    matches!(strategy, "ArbitrageStrategy" | "TimeDecayStrategy")
}

/// Vipers whose entries rest on the book.
fn rests_quotes(strategy: &str) -> bool {
    matches!(strategy, "MakerStrategy" | "FairValueStrategy" | "ArbitrageStrategy" | "TimeDecayStrategy")
}

/// An unconfirmed row this old with no order on its leg is not one whose fill
/// the account has yet to show.
const DEAD_QUOTE_SECS: i64 = 60;

/// Bound on one account read: this also runs inside the trade loop, where a
/// stalled request must not hold up stops.
const ACCOUNT_READ_SECS: u64 = 5;

/// What the account says, for the rows that need it.
struct Account {
    /// Legs with an order still resting; `None` when that could not be read.
    resting: Option<Vec<MarketId>>,
    positions: Vec<crate::venues::core::Position>,
}

impl Account {
    /// Orders before positions: a fill in between is then seen as an order
    /// still resting, never as neither.
    async fn read<V: Execution + ?Sized>(venue: &V) -> anyhow::Result<Self> {
        let limit = std::time::Duration::from_secs(ACCOUNT_READ_SECS);
        let resting = match tokio::time::timeout(limit, venue.open_orders()).await {
            // [E147] The operator's own order says nothing about our quote.
            Ok(Ok(o)) => {
                let s = crate::venues::ownership::split(o.clone()).await;
                Some((if s.checked { s.ours } else { o }).into_iter().map(|o| o.market).collect())
            }
            _ => None,
        };
        let positions = tokio::time::timeout(limit, venue.positions()).await
            .map_err(|_| anyhow::anyhow!("the account's positions took over {ACCOUNT_READ_SECS}s"))??;
        Ok(Self { resting, positions })
    }

    fn nothing_rests_on(&self, leg: &MarketId) -> bool {
        // By market: Kalshi lists every open order under the YES leg.
        self.resting.as_ref().is_some_and(|r| !r.iter().any(|m| market_of(m.as_str()) == market_of(leg.as_str())))
    }
}

/// What this viper's latest buy of `leg` filled, when the venue says so of an
/// order that no longer rests.
async fn filled_of<V: Execution + ?Sized>(venue: &V, squadron_id: &str, strategy: &str, leg: &MarketId) -> Option<Decimal> {
    let id = crate::venues::journal::last_order_id(squadron_id, strategy, leg.as_str(), None).await?;
    let limit = std::time::Duration::from_secs(ACCOUNT_READ_SECS);
    let s = tokio::time::timeout(limit, venue.order_state(&crate::venues::core::OrderId(id))).await.ok()?.ok()??;
    s.filled.filter(|f| *f > Decimal::ZERO || s.resting == Some(false))
}

/// Rebuild `squadron_id`'s guards on `markets` (each a (YES, NO) pair of legs)
/// from its open rows. A leg the map already holds is left alone, so calling
/// this again is harmless. An error means the rows, or an account reading a
/// pending row needed, could not be had; the caller must not trade the market
/// on the map it has, and should ask again.
pub async fn restore_guards<V: Execution + ?Sized>(
    venue: &V,
    pool: &sqlx::SqlitePool,
    positions: &Arc<Mutex<PositionMap>>,
    squadron_id: &str,
    markets: &[(MarketId, MarketId)],
) -> anyhow::Result<usize> {
    let mut restored = 0usize;
    // Read once, and only if a pending row needs it.
    let mut account: Option<Account> = None;
    for (yes, no) in markets {
        for (leg, other) in [(yes, no), (no, yes)] {
            let mut claimed: Option<Decimal> = None;
            let mut rows = db::rows_to_restore(pool, squadron_id, leg.as_str()).await?;
            // Contracts the account holds go first to orders that take rather
            // than rest: of two unconfirmed rows on one leg, the quote is the
            // likelier one never to have traded.
            rows.sort_by_key(|r| r.pending && rests_quotes(&r.strategy));
            if rows.iter().filter(|r| r.pending).count() > 1 {
                warn!("📌 [{squadron_id}] several unconfirmed orders on {leg} from before the restart — the account's contracts are shared out among them by order type, and may be credited to the wrong viper");
            }
            for row in rows {
                let key = PositionKey::new(squadron_id, row.strategy.clone(), leg.clone());
                if positions.lock().await.contains_key(&key) { continue; }
                let shares = if row.pending {
                    if account.is_none() { account = Some(Account::read(venue).await?); }
                    let held: Decimal = account.iter().flat_map(|a| &a.positions).filter(|p| &p.market == leg).map(|p| p.shares).sum();
                    let already = match claimed {
                        Some(c) => c,
                        None => db::confirmed_shares_on(leg.as_str()).await?,
                    };
                    // [B186] The order's own count, where the venue states one:
                    // the contracts held may be the operator's.
                    let v = vouched(row.shares, held, already);
                    let v = match (v, filled_of(venue, squadron_id, &row.strategy, leg).await) {
                        (Some(size), Some(f)) => (f > Decimal::ZERO).then(|| size.min(f)),
                        (v, _) => v,
                    };
                    claimed = Some(already + v.unwrap_or_default());
                    let Some(size) = v else {
                        // Never traded. With nothing resting on the leg its row
                        // is a dead quote, and would swallow the next one's. A
                        // pair viper's stays: a partner filled while the engine
                        // was down is netted to cash and shows on neither leg.
                        if !is_paired(&row.strategy)
                            && account.as_ref().is_some_and(|a| a.nothing_rests_on(leg))
                            && (chrono::Utc::now() - row.opened_at).num_seconds() > DEAD_QUOTE_SECS
                        {
                            db::close_pending_open_position_for(pool, squadron_id, &row.strategy, leg.as_str()).await;
                        }
                        continue;
                    };
                    if size < row.shares {
                        db::set_open_position_fill(pool, squadron_id, &row.strategy, leg.as_str(), size, Decimal::ZERO).await;
                    }
                    db::confirm_position_status_for(pool, squadron_id, &row.strategy, leg.as_str()).await;
                    size
                } else {
                    row.shares
                };
                info!(
                    "📌 [{squadron_id}] {} position restored after a restart: {} × {} @ ${} opened {}",
                    row.strategy, leg, shares, row.entry_price, row.opened_at.format("%Y-%m-%d %H:%M:%S UTC"),
                );
                let guard = guard_from(&row, leg, other, shares);
                positions.lock().await.entry(key).or_insert(guard);
                restored += 1;
            }
        }
    }
    Ok(restored)
}

fn guard_from(row: &RestorableRow, leg: &MarketId, other: &MarketId, shares: Decimal) -> Position {
    Position {
        shares,
        avg_entry: row.entry_price,
        opened_at: row.opened_at,
        close_time: None,
        market_name: row.market.clone(),
        pair_token_id: leg.clone(),
        // The venue had confirmed it; the row does not say when, and the open
        // is the honest bound for how long it has been held.
        fill_confirmed_at: Some(row.opened_at),
        paired_leg_token_id: is_paired(&row.strategy).then(|| other.clone()),
        entry_fee: row.entry_fee,
    }
}

/// Seconds between attempts while the rows or the account cannot be read.
const RETRY_SECS: u64 = 3;

/// [`restore_guards`] for the start of a run: held until it succeeds, as the
/// loop already holds for its starting collateral. `false` when canceled.
pub async fn restore_guards_or_wait<V: Execution + ?Sized>(
    venue: &V,
    pool: &sqlx::SqlitePool,
    positions: &Arc<Mutex<PositionMap>>,
    squadron_id: &str,
    markets: &[(MarketId, MarketId)],
    cancel: &tokio_util::sync::CancellationToken,
    // Called before each attempt, so a long wait does not trip the watchdog.
    alive: impl Fn(),
) -> bool {
    loop {
        alive();
        match restore_guards(venue, pool, positions, squadron_id, markets).await {
            Ok(_) => return true,
            Err(e) => warn!("📌 [{squadron_id}] open positions could not be read back: {e} — trading waits, asking again in {RETRY_SECS}s"),
        }
        tokio::select! {
            _ = cancel.cancelled() => return false,
            _ = tokio::time::sleep(std::time::Duration::from_secs(RETRY_SECS)) => {}
        }
    }
}

/// The market part of a leg id (`KXBTCD-…#yes` → `KXBTCD-…`).
pub fn market_of(leg: &str) -> &str {
    leg.split('#').next().unwrap_or(leg)
}

/// The markets `squadron_id` still holds a position on by its confirmed rows,
/// largest stake first. Flying another market than the one held would leave the
/// position with no viper. An unconfirmed row does not count: an immediate fill
/// is confirmed as it is booked, so such a row is nearly always a dead quote,
/// and it must not take a slot from a real position.
pub async fn held_markets(pool: &sqlx::SqlitePool, squadron_id: &str) -> Result<Vec<String>, sqlx::Error> {
    let mut by_market: Vec<(String, Decimal)> = Vec::new();
    for (leg, stake) in db::held_legs(pool, squadron_id).await? {
        let m = market_of(&leg).to_string();
        match by_market.iter_mut().find(|(t, _)| *t == m) {
            Some((_, s)) => *s += stake,
            None => by_market.push((m, stake)),
        }
    }
    by_market.sort_by(|a, b| b.1.cmp(&a.1));
    Ok(by_market.into_iter().map(|(m, _)| m).collect())
}

/// Attempts at a read the first selection after a start depends on: it is made
/// once, and giving up leaves a position with no viper.
const START_READ_TRIES: u32 = 4;

/// Repeat `read` until it answers, [`START_READ_TRIES`] times at most.
pub async fn read_at_start<T, E: std::fmt::Display, F: std::future::Future<Output = Result<T, E>>>(
    what: &str, mut read: impl FnMut() -> F,
) -> Option<T> {
    for n in 1..=START_READ_TRIES {
        match read().await {
            Ok(v) => return Some(v),
            Err(e) if n < START_READ_TRIES => {
                warn!("📌 {what} could not be read: {e} — trying again");
                tokio::time::sleep(std::time::Duration::from_secs(RETRY_SECS)).await;
            }
            Err(e) => warn!("📌 {what} could not be read after {n} tries: {e} — a position held there is left to settle"),
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venues::core::{Fill, MarketFacts, OrderId, OrderIntent, Position as Held};
    use crate::state::TradeScope;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;

    /// An account holding what it is told, or one that cannot be read.
    struct Wallet(Option<Vec<(&'static str, Decimal)>>);

    /// Kalshi's listing names the YES leg for an order on either side.
    #[test]
    fn an_order_on_the_no_leg_counts_as_resting() {
        let a = Account { resting: Some(vec![MarketId::new("KXA#yes")]), positions: vec![] };
        assert!(!a.nothing_rests_on(&MarketId::new("KXA#no")));
        assert!(a.nothing_rests_on(&MarketId::new("KXB#no")));
        assert!(!Account { resting: None, positions: vec![] }.nothing_rests_on(&MarketId::new("KXB#no")), "unread is not empty");
    }


    #[async_trait::async_trait]
    impl Execution for Wallet {
        async fn place_order(&self, _: OrderIntent) -> anyhow::Result<Fill> { unreachable!() }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { unreachable!() }
        async fn collateral(&self) -> anyhow::Result<Decimal> { unreachable!() }
        async fn positions(&self) -> anyhow::Result<Vec<Held>> {
            match &self.0 {
                Some(h) => Ok(h.iter().map(|(t, n)| Held { market: MarketId::new(*t), shares: *n, avg_price: dec!(0.5) }).collect()),
                None => anyhow::bail!("timed out"),
            }
        }
        async fn open_orders(&self) -> anyhow::Result<Vec<crate::venues::core::OpenOrder>> { Ok(Vec::new()) }
        async fn best_ask(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { unreachable!() }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { unreachable!() }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<MarketFacts>> { unreachable!() }
    }

    /// The schema as a started engine has it: several of the columns read here
    /// come from the migrations.
    async fn pool_as_deployed() -> sqlx::SqlitePool {
        let pool = db::memory_pool_for_tests().await;
        db::run_migrations(&pool).await;
        pool
    }

    fn map() -> Arc<Mutex<PositionMap>> { Arc::new(Mutex::new(HashMap::new())) }
    fn market(t: &str) -> (MarketId, MarketId) { (MarketId::new(format!("{t}#yes")), MarketId::new(format!("{t}#no"))) }
    async fn row(pool: &sqlx::SqlitePool, sq: &str, strategy: &str, leg: &str, shares: Decimal, ghost: bool, status: &str) {
        db::record_open_position_with_status(pool, &TradeScope::shard_only("kalshi"), sq, strategy, leg, "BTC 15 min", "YES", dec!(0.984), shares, ghost, status).await;
    }

    /// The restart that bought twice: the Sniper's confirmed row comes back at
    /// its own size, price, fee and time, without asking the account.
    #[tokio::test]
    async fn a_confirmed_row_comes_back_as_it_was() {
        let pool = pool_as_deployed().await;
        row(&pool, "eth-open", "SniperStrategy", "KXA#yes", dec!(30), false, "confirmed").await;
        db::set_open_position_entry_fee_scoped(&pool, "eth-open", "SniperStrategy", "KXA#yes", dec!(0.033)).await;
        let m = map();
        assert_eq!(restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap(), 1);
        let g = m.lock().await;
        let p = g.get(&PositionKey::new("eth-open", "SniperStrategy", MarketId::new("KXA#yes"))).expect("restored");
        assert_eq!((p.shares, p.avg_entry, p.entry_fee), (dec!(30), dec!(0.984), dec!(0.033)));
        assert!(p.fill_confirmed_at.is_some(), "an exit needs a confirmed fill");
        assert!((chrono::Utc::now() - p.opened_at).num_seconds() < 60);
        assert_eq!(p.paired_leg_token_id, None, "a single-leg viper has no partner to repair");
        drop(g);
        assert_eq!(restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap(), 0, "asked again, nothing doubles");
    }

    /// Another squadron's row, a simulated one, a wallet adoption and a leg on
    /// another market are not this run's guards.
    #[tokio::test]
    async fn only_this_squadrons_own_live_fills_come_back() {
        let pool = pool_as_deployed().await;
        row(&pool, "btc-open", "SniperStrategy", "KXA#yes", dec!(5), false, "confirmed").await;
        row(&pool, "eth-open", "AnchorStrategy", "KXA#yes", dec!(5), true, "confirmed").await;
        row(&pool, "eth-open", "AnchorStrategy", "KXB#yes", dec!(5), false, "confirmed").await;
        assert!(db::adopt_unclaimed_holding_in(&[pool.clone()], &pool, &TradeScope::shard_only("kalshi"), "eth-open", "ChainAdopted", "KXA#no", "KXA#no", "NO", dec!(0.5), dec!(7)).await);
        row(&pool, "eth-open", "Script:pairs", "KXA#no", dec!(5), false, "confirmed").await;
        db::set_open_position_basket(&pool, "eth-open", "Script:pairs", "KXA#no", "b-1", 0).await;
        let m = map();
        assert_eq!(restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap(), 0);
        assert!(m.lock().await.is_empty());
    }

    /// A guard already in the map (a carried position) wins over its row.
    #[tokio::test]
    async fn a_guard_in_the_map_is_left_alone() {
        let pool = pool_as_deployed().await;
        row(&pool, "eth-open", "MakerStrategy", "KXA#yes", dec!(10), false, "confirmed").await;
        let m = map();
        restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap();
        let key = PositionKey::new("eth-open", "MakerStrategy", MarketId::new("KXA#yes"));
        m.lock().await.get_mut(&key).unwrap().shares = dec!(4);
        restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap();
        assert_eq!(m.lock().await[&key].shares, dec!(4));
    }

    /// A pending row is a fill only as far as the account holds contracts no
    /// other row claims; a quote that never traded brings nothing back.
    #[tokio::test]
    async fn a_pending_row_needs_the_account_to_vouch_for_it() {
        let pool = pool_as_deployed().await;
        db::register_pool_for_tests("restore-pending", &pool);
        row(&pool, "eth-open", "MakerStrategy", "RSTP#yes", dec!(20), false, "pending").await;
        let ms = [market("RSTP")];
        let m = map();
        assert!(restore_guards(&Wallet(None), &pool, &m, "eth-open", &ms).await.is_err(), "unknown is not flat");
        assert_eq!(restore_guards(&Wallet(Some(vec![])), &pool, &m, "eth-open", &ms).await.unwrap(), 0);
        // Another squadron's confirmed 5 on the same leg are not the quote's.
        row(&pool, "eth-other", "AnchorStrategy", "RSTP#yes", dec!(5), false, "confirmed").await;
        assert_eq!(restore_guards(&Wallet(Some(vec![("RSTP#yes", dec!(5))])), &pool, &m, "eth-open", &ms).await.unwrap(), 0);
        assert_eq!(restore_guards(&Wallet(Some(vec![("RSTP#yes", dec!(13))])), &pool, &m, "eth-open", &ms).await.unwrap(), 1);
        assert_eq!(m.lock().await[&PositionKey::new("eth-open", "MakerStrategy", MarketId::new("RSTP#yes"))].shares, dec!(8));
        let r = db::rows_to_restore(&pool, "eth-open", "RSTP#yes").await.unwrap();
        assert_eq!((r[0].shares, r[0].pending), (dec!(8), false), "the row agrees with the guard");
    }

    /// The operator's contracts and orders on the same account.
    struct Shared { held: Decimal, resting: bool, filled: Decimal }
    #[async_trait::async_trait]
    impl Execution for Shared {
        async fn place_order(&self, _: OrderIntent) -> anyhow::Result<Fill> { unreachable!() }
        async fn place_atomic(&self, _: [OrderIntent; 2]) -> anyhow::Result<[Fill; 2]> { unreachable!() }
        async fn cancel(&self, _: OrderId) -> anyhow::Result<()> { unreachable!() }
        async fn collateral(&self) -> anyhow::Result<Decimal> { unreachable!() }
        async fn positions(&self) -> anyhow::Result<Vec<Held>> { Ok(vec![Held { market: MarketId::new("OPR#yes"), shares: self.held, avg_price: dec!(0.5) }]) }
        async fn open_orders(&self) -> anyhow::Result<Vec<crate::venues::core::OpenOrder>> {
            use crate::venues::core::{OpenOrder, Side, TimeInForce};
            Ok(self.resting.then(|| OpenOrder { order_id: OrderId("by-hand-opr".into()), market: MarketId::new("OPR#yes"), side: Side::Buy, price: dec!(0.3),
                original_qty: dec!(9), filled_qty: dec!(0), tif: TimeInForce::Gtc, pair_market: None, client_ref: None, created_at: None, own_key: None }).into_iter().collect())
        }
        async fn order_state(&self, id: &OrderId) -> anyhow::Result<Option<crate::venues::core::OrderState>> {
            assert_eq!(id.0, "quote-opr");
            Ok(Some(crate::venues::core::OrderState { filled: Some(self.filled), resting: Some(false) }))
        }
        async fn best_ask(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { unreachable!() }
        async fn best_bid(&self, _: &MarketId) -> anyhow::Result<Option<Decimal>> { unreachable!() }
        async fn market_facts(&self, _: &MarketId) -> anyhow::Result<Option<MarketFacts>> { unreachable!() }
    }

    /// [E147, B186] Neither makes a quote that never traded a position, nor
    /// keeps its dead row; a part fill comes back at the order's own count.
    #[tokio::test]
    async fn the_operators_contracts_and_orders_are_not_the_quotes() {
        for (filled, want) in [(dec!(0), None), (dec!(4), Some(dec!(4)))] {
            let pool = pool_as_deployed().await;
            row(&pool, "eth-open", "MakerStrategy", "OPR#yes", dec!(20), false, "pending").await;
            age(&pool, "OPR#yes", 900).await;
            sqlx::query("INSERT INTO order_journal (run, sent_ms, reference, squadron_id, strategy, kind, token_id, market, condition_id, side, price, shares, tif, post_only, is_neg_risk, fee_bps, baseline, state, order_id)
                         VALUES ('old', 1, '', 'eth-open', 'MakerStrategy', 'single', 'OPR#yes', 'm', 'c', 'buy', '0.5', '20', 'gtc', 1, 0, 0, '0', 'answered', 'quote-opr')").execute(&pool).await.unwrap();
            let (m, v) = (map(), Shared { held: dec!(50), resting: true, filled });
            crate::venues::journal::with_store(&pool, restore_guards(&v, &pool, &m, "eth-open", &[market("OPR")])).await.unwrap();
            assert_eq!(m.lock().await.values().next().map(|p| p.shares), want);
            assert_eq!(db::rows_to_restore(&pool, "eth-open", "OPR#yes").await.unwrap().len(), usize::from(want.is_some()));
        }
    }

    /// Only the two-leg vipers get a partner back.
    #[tokio::test]
    async fn a_pair_viper_leg_names_its_partner() {
        let pool = pool_as_deployed().await;
        row(&pool, "eth-open", "TimeDecayStrategy", "KXA#no", dec!(5), false, "confirmed").await;
        let m = map();
        restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap();
        let g = m.lock().await;
        assert_eq!(g.values().next().unwrap().paired_leg_token_id, Some(MarketId::new("KXA#yes")));
    }

    #[tokio::test]
    async fn held_markets_lists_the_largest_stake_first() {
        let pool = pool_as_deployed().await;
        row(&pool, "eth-open", "AnchorStrategy", "KXA#yes", dec!(3), false, "confirmed").await;
        row(&pool, "eth-open", "SniperStrategy", "KXB#no", dec!(30), false, "confirmed").await;
        row(&pool, "eth-open", "MakerStrategy", "KXC#no", dec!(90), false, "pending").await;
        assert_eq!(held_markets(&pool, "eth-open").await.unwrap(), vec!["KXB", "KXA"], "an unfilled quote pins nothing");
        assert!(held_markets(&pool, "btc-open").await.unwrap().is_empty());
    }

    async fn age(pool: &sqlx::SqlitePool, leg: &str, secs: i64) {
        sqlx::query("UPDATE open_positions SET ts = ? WHERE token_id = ?")
            .bind((chrono::Utc::now() - chrono::Duration::seconds(secs)).to_rfc3339()).bind(leg).execute(pool).await.unwrap();
    }

    /// The row's own open time is kept: hold times and "sell after" rules count
    /// from the purchase, not from the restart.
    #[tokio::test]
    async fn the_open_time_is_the_purchase_not_the_restart() {
        let pool = pool_as_deployed().await;
        row(&pool, "eth-open", "AnchorStrategy", "KXA#yes", dec!(5), false, "confirmed").await;
        age(&pool, "KXA#yes", 900).await;
        let m = map();
        restore_guards(&Wallet(None), &pool, &m, "eth-open", &[market("KXA")]).await.unwrap();
        let held = (chrono::Utc::now() - m.lock().await.values().next().unwrap().opened_at).num_seconds();
        assert!((899..=905).contains(&held), "{held}");
    }

    /// Of two unconfirmed orders on one leg, the account's contracts go to the
    /// one that takes, though the quote was written first.
    #[tokio::test]
    async fn a_taking_order_is_vouched_before_a_quote() {
        let pool = pool_as_deployed().await;
        db::register_pool_for_tests("restore-two-pending", &pool);
        row(&pool, "eth-open", "MakerStrategy", "RST2#yes", dec!(20), false, "pending").await;
        row(&pool, "eth-open", "SniperStrategy", "RST2#yes", dec!(30), false, "pending").await;
        let m = map();
        restore_guards(&Wallet(Some(vec![("RST2#yes", dec!(30))])), &pool, &m, "eth-open", &[market("RST2")]).await.unwrap();
        let g = m.lock().await;
        assert_eq!(g.len(), 1, "the quote never traded");
        assert_eq!(g[&PositionKey::new("eth-open", "SniperStrategy", MarketId::new("RST2#yes"))].shares, dec!(30));
    }

    /// A dead quote's row goes, so the next quote on the leg gets its own; a
    /// fresh one is left for the account to catch up.
    #[tokio::test]
    async fn a_dead_quote_row_is_cleared_once_old() {
        let pool = pool_as_deployed().await;
        db::register_pool_for_tests("restore-dead-quote", &pool);
        row(&pool, "eth-open", "MakerStrategy", "RST3#yes", dec!(20), false, "pending").await;
        let ms = [market("RST3")];
        restore_guards(&Wallet(Some(vec![])), &pool, &map(), "eth-open", &ms).await.unwrap();
        assert_eq!(db::rows_to_restore(&pool, "eth-open", "RST3#yes").await.unwrap().len(), 1);
        age(&pool, "RST3#yes", 120).await;
        restore_guards(&Wallet(Some(vec![])), &pool, &map(), "eth-open", &ms).await.unwrap();
        assert!(db::rows_to_restore(&pool, "eth-open", "RST3#yes").await.unwrap().is_empty());
    }

    /// The start waits for an answer, and a stand-down ends the wait.
    #[tokio::test]
    async fn the_start_waits_until_canceled() {
        let pool = db::memory_pool_for_tests().await; // no migrations: every read fails
        let cancel = tokio_util::sync::CancellationToken::new();
        let c = cancel.clone();
        tokio::spawn(async move { tokio::time::sleep(std::time::Duration::from_secs(4)).await; c.cancel(); });
        let tries = std::sync::atomic::AtomicU32::new(0);
        let ok = restore_guards_or_wait(&Wallet(None), &pool, &map(), "eth-open", &[market("KXA")], &cancel,
            || { tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }).await;
        assert!(!ok);
        assert!(tries.load(std::sync::atomic::Ordering::Relaxed) >= 2);
    }
}
