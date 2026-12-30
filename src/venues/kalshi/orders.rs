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

//! Kalshi [`Execution`] implementation — V2 order endpoints.
//!
//! Order model mapping (V2 single-book sides):
//!
//! | Neutral intent          | Kalshi V2 order                     |
//! |-------------------------|-------------------------------------|
//! | Buy  `{t}#yes` @ P      | `side=bid`, `price=P`               |
//! | Sell `{t}#yes` @ P      | `side=ask`, `price=P`               |
//! | Buy  `{t}#no`  @ P      | `side=ask`, `price=1−P` (sell YES)  |
//! | Sell `{t}#no`  @ P      | `side=bid`, `price=1−P` (buy YES)   |
//!
//! Prices are fixed-point dollar strings; counts are fractional contracts.
//! Endpoint: `POST /portfolio/events/orders` (the legacy `/portfolio/orders`
//! is deprecated).

use anyhow::{Context, Result};
use async_trait::async_trait;
use rust_decimal::Decimal;

use crate::venues::core::{
    Execution, Fill, MarketFacts, MarketId, OpenOrder, OrderId, OrderIntent, OrderState, Position, Side,
    TimeInForce,
};

use crate::venues::unknown::Seen;

use super::{split_market_id, types, KalshiVenue};

/// An order POST is given up on after this long, and its fate looked up [B183].
const ORDER_POST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);
/// Bound on one read of the orders list while looking for a lost order.
const ORDER_LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Largest gap tolerated between a reported average fill price and the order's
/// limit price before we distrust the reported value. Taker fills sit at or
/// inside the limit, so anything wider means the field was misread.
const MAX_FILL_PRICE_DIVERGENCE: Decimal = rust_decimal_macros::dec!(0.10);

/// The price to book for a fill the venue reported at `reported` (leg terms)
/// against a limit of `limit`. A price at or better than the limit is what a
/// limit order guarantees, and is trusted however far it improved; one on the
/// impossible side is trusted only within [`MAX_FILL_PRICE_DIVERGENCE`], past
/// which the field was misread and the limit is kept. No report keeps the
/// limit.
fn trusted_fill_price(side: Side, limit: Decimal, reported: Option<Decimal>) -> Decimal {
    let Some(p) = reported else { return limit };
    let in_range = p > Decimal::ZERO && p < Decimal::ONE;
    let improves = match side {
        Side::Sell => p >= limit,
        Side::Buy => p <= limit,
    };
    if (in_range && improves) || (p - limit).abs() <= MAX_FILL_PRICE_DIVERGENCE {
        p
    } else {
        limit
    }
}

/// Map a neutral intent onto Kalshi's single YES book.
/// Returns `(ticker, book_side, price_on_yes_book)`.
fn map_intent(intent: &OrderIntent) -> (String, &'static str, Decimal) {
    let (ticker, is_yes) = split_market_id(intent.market.as_str());
    let (side, price) = match (is_yes, intent.side) {
        (true, Side::Buy) => ("bid", intent.price),
        (true, Side::Sell) => ("ask", intent.price),
        (false, Side::Buy) => ("ask", Decimal::ONE - intent.price),
        (false, Side::Sell) => ("bid", Decimal::ONE - intent.price),
    };
    (ticker, side, price)
}

fn tif_str(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Gtc | TimeInForce::Gtd => "good_till_canceled",
        TimeInForce::Fak => "immediate_or_cancel",
        TimeInForce::Fok => "fill_or_kill",
    }
}

/// Pages of resting orders searched when a cancel's ticker is unknown.
const LOOKUP_MAX_PAGES: usize = 10;

/// Path of the V2 cancel. With a ticker Kalshi auto-routes to the shard the
/// market lives on; without one the request goes to shard 0.
fn cancel_path(order_id: &str, ticker: Option<&str>) -> String {
    match ticker {
        Some(t) => format!("/portfolio/events/orders/{order_id}?market_ticker={t}"),
        None => format!("/portfolio/events/orders/{order_id}"),
    }
}

impl KalshiVenue {
    /// Find the ticker of a resting order this process never placed or listed
    /// (one adopted from a previous run). The resting-orders list spans every
    /// shard, so a hit is remembered for the cancel that follows. `Ok(None)`
    /// means the order rests nowhere; `Err` means Kalshi could not be asked,
    /// which is not the same thing and must not route a cancel blind.
    async fn lookup_order_ticker(&self, order_id: &str) -> Result<Option<String>> {
        let mut cursor = String::new();
        for _page in 0..LOOKUP_MAX_PAGES {
            let path = if cursor.is_empty() {
                "/portfolio/orders?status=resting&limit=200".to_string()
            } else {
                format!("/portfolio/orders?status=resting&limit=200&cursor={cursor}")
            };
            let resp: types::OrdersResponse = self.get_json(&path).await?;
            if let Some(o) = resp.orders.iter().find(|o| o.order_id == order_id) {
                self.order_tickers.insert(order_id.to_string(), o.ticker.clone());
                return Ok(Some(o.ticker.clone()));
            }
            if resp.cursor.is_empty() || resp.orders.is_empty() {
                break;
            }
            cursor = resp.cursor;
        }
        Ok(None)
    }

    async fn place_one(&self, intent: &OrderIntent) -> Result<Fill> {
        let id = uuid_v4();
        // [B184] On disk before it is sent.
        let entry = crate::venues::journal::begin(intent, &id).await?;
        let (result, lost) = self.place_one_recorded(intent, &id).await;
        entry.finish(&result, lost).await;
        result
    }

    /// The answer, and whether it leaves the order's fate unknown.
    async fn place_one_recorded(&self, intent: &OrderIntent, id: &str) -> (Result<Fill>, bool) {
        let sent_at = chrono::Utc::now();
        let result = match self.place_one_as(intent, id).await {
            Err(e) if !super::post_refused(&e) => self.resolve_lost(intent, id, sent_at, e).await,
            answered => answered,
        };
        let lost = result.as_ref().is_err_and(|e| crate::venues::unknown::outcome_of(e).is_some());
        (result, lost)
    }

    /// [B183] The order POST failed without a refusal, so the order may stand.
    /// It is looked up by its client id: found, it is booked from what Kalshi
    /// lists. Not found, the error says the outcome is unknown and the caller
    /// buys nothing more on the market until it is.
    async fn resolve_lost(&self, intent: &OrderIntent, client_order_id: &str, sent_at: chrono::DateTime<chrono::Utc>, e: anyhow::Error) -> Result<Fill> {
        let what = format!("{:?} {}", intent.side, intent.market.as_str());
        // Whatever it did to the balance is not in the last reading.
        self.invalidate_balance().await;
        // An exit retries against the account, so it waits less here.
        let waits: &[u64] = if matches!(intent.side, Side::Sell) { &[0, 750] } else { &[0, 750, 1_500] };
        for &wait_ms in waits {
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
            match self.find_lost(intent, client_order_id).await {
                Ok(Seen::Placed(f)) => {
                    tracing::warn!("Kalshi: {what} answered with an error ({e:#}) but was placed as order {} — booked from the orders list", f.order_id);
                    return Ok(f);
                }
                Ok(Seen::EndedUnfilled) => return Err(e.context("the order was placed but ended with nothing filled")),
                Ok(Seen::NotYet) => {}
                Err(le) => tracing::warn!("Kalshi: looking up {what} by client id failed: {le:#}"),
            }
        }
        tracing::error!("🛑 Kalshi: {what} failed ({e:#}) and is not listed under client id {client_order_id} — outcome unknown");
        Err(crate::venues::unknown::unknown(e, &intent.market, client_order_id, sent_at))
    }

    /// One look for a lost order under its client id.
    pub(crate) async fn find_lost(&self, intent: &OrderIntent, client_order_id: &str) -> Result<Seen> {
        let (ticker, _) = split_market_id(intent.market.as_str());
        let Some(o) = self.list_by_client_id(&ticker, client_order_id).await? else { return Ok(Seen::NotYet) };
        Ok(match listed_outcome(&o, intent.tif) {
            ListedOutcome::Unsaid => Seen::NotYet,
            ListedOutcome::EndedUnfilled => Seen::EndedUnfilled,
            ListedOutcome::Placed => {
                let mut f = self.book_order(intent, &ticker, intent.quantity.round_dp(2), o, "(listed order)", true).await;
                // The list does not state the fee; a taker paid the schedule's.
                if f.fee.is_zero() && matches!(intent.tif, TimeInForce::Fak | TimeInForce::Fok) {
                    f.fee = crate::venues::taker_fee_per_share(f.price) * f.filled;
                }
                Seen::Placed(f)
            }
        })
    }

    /// One read of the market's orders for a client id, newest first, bounded:
    /// it runs inside the tick.
    async fn list_by_client_id(&self, ticker: &str, client_order_id: &str) -> Result<Option<types::KalshiOrder>> {
        let path = format!("/portfolio/orders?ticker={ticker}&limit=200");
        let resp: types::OrdersResponse = tokio::time::timeout(ORDER_LOOKUP_TIMEOUT, self.get_json(&path)).await
            .map_err(|_| anyhow::anyhow!("orders list timed out after {}s", ORDER_LOOKUP_TIMEOUT.as_secs()))??;
        Ok(resp.orders.into_iter().find(|o| o.client_order_id == client_order_id))
    }

    /// The order this account placed under `client_order_id` on `ticker`, if
    /// Kalshi lists it: how an order whose POST answer was lost is found
    /// [B154]. Two reads a moment apart, as a just-placed order may lag.
    async fn find_by_client_id(&self, ticker: &str, client_order_id: &str) -> Result<Option<types::KalshiOrder>> {
        for attempt in 0..2 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(750)).await;
            }
            if let Some(o) = self.list_by_client_id(ticker, client_order_id).await? {
                return Ok(Some(o));
            }
        }
        Ok(None)
    }

    async fn place_one_as(&self, intent: &OrderIntent, client_order_id: &str) -> Result<Fill> {
        let (ticker, side, price) = map_intent(intent);
        // Kalshi counts are submitted at 2dp, so this — not the raw intent
        // quantity — is what we actually asked for. Comparing fills against the
        // unrounded value made every complete fill look partial (8.19 filled vs
        // 8.19000819… requested), which cried wolf on every single order.
        let submitted = intent.quantity.round_dp(2);
        let mut body = serde_json::json!({
            "ticker": ticker,
            "client_order_id": client_order_id,
            "side": side,
            "count": format!("{:.2}", submitted),
            "price": format!("{:.4}", price),
            "time_in_force": tif_str(intent.tif),
            "self_trade_prevention_type": "taker_at_cross",
            "post_only": intent.post_only,
        });
        if matches!(intent.tif, TimeInForce::Gtd) && intent.expiration_secs > 0 {
            body["expiration_time"] = serde_json::json!(
                chrono::Utc::now().timestamp() + intent.expiration_secs as i64
            );
        }
        // The create-order response is flat, not `{"order": …}` — see
        // `types::order_from_response`. Deserialize in two steps so an
        // unexpected shape can still be shown in full.
        let raw: serde_json::Value = self
            .post_json_within("/portfolio/events/orders", &body, Some(ORDER_POST_TIMEOUT))
            .await?;
        let o = types::order_from_response(&raw);
        Ok(self.book_order(intent, &ticker, submitted, o, &raw.to_string(), false).await)
    }

    /// The fill an order answer (or a listed order) states, booked as the
    /// venue reports it: fill count, price on the leg's own terms, fee.
    ///
    /// `listed`: the order was read from the orders list, not a create answer.
    /// Its fill count is only what Kalshi stated, or the derivation while it
    /// still rests: a canceled listed order reports nothing remaining, and
    /// `requested − remaining` would call it fully filled [B74].
    async fn book_order(&self, intent: &OrderIntent, ticker: &str, submitted: Decimal, o: types::KalshiOrder, raw: &str, listed: bool) -> Fill {
        let ticker = ticker.to_string();
        if !o.order_id.is_empty() {
            self.order_tickers.insert(o.order_id.clone(), ticker.clone());
        }
        if o.order_id.is_empty() {
            tracing::warn!(
                "⚠️ Kalshi order response carried no order_id — cancel/lifecycle tracking \
                 will not work for this order. Raw response: {}",
                super::truncate(raw, 400)
            );
        }
        let requested = submitted;
        // Never infer a fill. The previous version derived `filled` from
        // `count − remaining` with `count` defaulting to the requested size, so
        // a response carrying neither key read as 100% filled — which is how a
        // stop-loss that returned `"fill_count":"0.00"` was booked as a closed
        // position while the real one sat on Kalshi until it expired worthless
        // (observed 2026-08-10, KXBTCD-26AUG1003). Unknown means zero.
        let counted = if listed { listed_fill_count(&o) } else { o.filled_count() };
        let filled = match counted {
            Some(f) => f,
            None => {
                tracing::error!(
                    "🛑 Kalshi order response had no recognizable fill count — treating as \
                     UNFILLED. If the order did fill, lifecycle reconciliation must re-adopt \
                     it. Raw response: {}",
                    super::truncate(raw, 400)
                );
                Decimal::ZERO
            }
        };
        if filled < requested {
            tracing::warn!(
                "⚠️ Kalshi partial/zero fill: {} {:?} {} — requested {:.2}, filled {:.2}",
                intent.market.as_str(), intent.side, ticker, requested, filled,
            );
        } else if !o.order_id.is_empty() {
            // Nothing rests, so nothing will be cancelled: keep the map to resting orders.
            self.order_tickers.remove(&o.order_id);
        }
        // Money moved; the next balance reading must come from the venue.
        self.invalidate_balance().await;
        // Book the price Kalshi actually traded at, not the limit we asked for.
        // `average_fill_price` is quoted on the YES book for both legs, so the
        // NO leg needs the complement. Guard against the convention flipping
        // under us: a large divergence from the limit means we've misread the
        // field, and a corrupted entry price would poison every downstream
        // TP/SL calculation — keep the limit price and say so instead.
        //
        // A fill on the right side of the limit (a sell at or above it, a buy
        // at or below it) is what a limit order guarantees and is trusted
        // however far it improved: a lifecycle flatten sells at a 0.01 limit
        // and fills near the bid, and booking the limit there overstated every
        // such loss. Only a fill on the impossible side, past the tolerance,
        // reads as a misread field.
        let (_, is_yes) = split_market_id(intent.market.as_str());
        let reported = o.avg_fill_price_for_leg(is_yes);
        let price = trusted_fill_price(intent.side, intent.price, reported);
        if let Some(p) = reported.filter(|p| *p != price) {
            tracing::warn!(
                "⚠️ Kalshi avg fill ${:.4} is on the wrong side of limit ${:.4} by more than {:.2} on {} — \
                 keeping limit price for P&L. Raw response: {}",
                p, intent.price, MAX_FILL_PRICE_DIVERGENCE, intent.market.as_str(),
                super::truncate(raw, 400)
            );
        }
        // With no average reported the limit is booked, and a sale's limit can sit
        // far under its fill (a flatten at 0.01, the sniper's cross exit at 0.50):
        // say so, or the trade log shows a loss that did not happen.
        if reported.is_none() && filled > Decimal::ZERO {
            tracing::warn!(
                "⚠️ Kalshi reported no average price for {:?} {} × {:.2}: booked at the limit ${:.4}, the real price may be better. Raw response: {}",
                intent.side, intent.market.as_str(), filled, intent.price, super::truncate(raw, 400)
            );
        }
        // Kalshi reports the fee per contract; P&L needs the total.
        let fee_per_contract = types::fp(&o.average_fee_paid).unwrap_or_default();
        let fee = (fee_per_contract * filled).max(Decimal::ZERO);
        if !fee.is_zero() {
            tracing::info!(
                "💸 Kalshi fee: ${:.4}/contract × {:.2} = ${:.4} on {}",
                fee_per_contract, filled, fee, intent.market.as_str(),
            );
        }
        Fill {
            order_id: OrderId(o.order_id),
            market: intent.market.clone(),
            filled,
            price,
            fee,
        }
    }
}

#[async_trait]
impl Execution for KalshiVenue {
    async fn place_order(&self, intent: OrderIntent) -> Result<Fill> {
        // A retired instance places nothing: its replacement owns the account (E64).
        crate::helpers::migration::refuse_if_retired()?;
        self.place_one(&intent).await
    }

    async fn place_atomic(&self, legs: [OrderIntent; 2]) -> Result<[Fill; 2]> {
        crate::helpers::migration::refuse_if_retired()?;
        // Kalshi has no atomic two-leg endpoint; place sequentially
        // (network-atomic best effort, same contract as the US venue).
        // [B184] Both on disk before either is sent, so a failing database
        // cannot leave one leg alone; and both open until the pair is done.
        let (first_id, second_id) = (uuid_v4(), uuid_v4());
        let entry_a = crate::venues::journal::begin(&legs[0], &first_id).await?;
        let entry_b = match crate::venues::journal::begin(&legs[1], &second_id).await {
            Ok(b) => b,
            Err(e) => { entry_a.unsent().await; return Err(e); }
        };
        let (first, first_lost) = self.place_one_recorded(&legs[0], &first_id).await;
        let a = match first {
            Ok(a) => a,
            Err(e) => {
                entry_b.unsent().await;
                let first = Err(e);
                entry_a.finish(&first, first_lost).await;
                return first.map(|a: Fill| [a.clone(), a]);
            }
        };
        let second_sent_at = chrono::Utc::now();
        // [B183] The second leg's fate could not be learned.
        let mut second_unknown = false;
        let mut second = self.place_one_as(&legs[1], &second_id).await;
        // [B154] A second POST that failed without a refusal (a timeout, a
        // 5xx, an answer that could not be read) may have placed the order.
        // Treated as refused, the first leg was unwound while the second
        // traded or rested untracked. It is looked up by its client id: found,
        // the pair stands and the second leg is booked from what Kalshi lists.
        if let Err(e) = &second {
            if !super::post_refused(e) {
                let (ticker, _) = split_market_id(legs[1].market.as_str());
                match self.find_by_client_id(&ticker, &second_id).await {
                    Ok(Some(o)) if o.explicit_fill_count().is_some_and(|f| f > Decimal::ZERO) || o.is_resting() == Some(true) => {
                        tracing::warn!("Kalshi: second leg {} answered with an error ({e:#}) but was placed as order {} — keeping the pair", legs[1].market.as_str(), o.order_id);
                        if !o.order_id.is_empty() {
                            self.order_tickers.insert(o.order_id.clone(), ticker.clone());
                        }
                        let submitted = legs[1].quantity.round_dp(2);
                        second = Ok(self.book_order(&legs[1], &ticker, submitted, o, "(listed order)", true).await);
                    }
                    Ok(Some(o)) => tracing::warn!("Kalshi: second leg {} failed ({e:#}); it was placed as order {} but ended ({}) with no stated fill — treated as not placed", legs[1].market.as_str(), o.order_id, o.status),
                    Ok(None) => {
                        second_unknown = true;
                        tracing::warn!("Kalshi: second leg {} failed ({e:#}) and is not listed under its client id — treated as not placed", legs[1].market.as_str());
                    }
                    Err(le) => {
                        second_unknown = true;
                        tracing::error!("🛑 Kalshi: second leg {} failed ({e:#}) and the lookup by client id failed too ({le:#}) — if it was placed, the account sweep adopts it", legs[1].market.as_str());
                    }
                }
            }
        }
        let b = match second {
            Ok(f) => {
                let (first, second) = (Ok(a.clone()), Ok(f.clone()));
                entry_a.finish(&first, false).await;
                entry_b.finish(&second, false).await;
                f
            }
            Err(e) => {
                // Second leg failed: cancel the first so it trades no further,
                // then read what it traded. A traded first leg is returned so
                // the caller guards it for the naked-leg repair.
                let mut may_still_work = false;
                if let Err(ce) = self.cancel(a.order_id.clone()).await {
                    tracing::warn!("Kalshi: second leg failed and canceling first leg {} failed too: {ce}", a.order_id.0);
                    may_still_work = true;
                }
                let stated = match self.order_state(&a.order_id).await {
                    Ok(Some(s)) => {
                        if may_still_work && s.resting == Some(false) {
                            may_still_work = false;
                        }
                        s.filled.unwrap_or(Decimal::ZERO)
                    }
                    _ => {
                        tracing::warn!("Kalshi: second leg failed and reading first leg {} failed; tracking it as possibly working", a.order_id.0);
                        may_still_work = true;
                        Decimal::ZERO
                    }
                };
                let filled = stated.max(a.filled);
                // After the cancel: a slow write must not leave the leg working.
                let (first, second) = (Ok(Fill { filled, ..a.clone() }), Err(anyhow::anyhow!("{e:#}")));
                entry_a.finish(&first, false).await;
                entry_b.finish(&second, second_unknown).await;
                if filled > Decimal::ZERO || may_still_work {
                    return Err(anyhow::Error::new(crate::venues::core::FirstLegOnly {
                        first: Fill { filled, ..a },
                        second_error: format!("{e:#}"),
                        may_still_work,
                        second_unknown: second_unknown.then(|| crate::venues::unknown::UnknownOutcome { reference: second_id.clone(), sent_at: second_sent_at, leg: legs[1].market.clone() }),
                    }));
                }
                return Err(if second_unknown { crate::venues::unknown::unknown(e, &legs[1].market, &second_id, second_sent_at) } else { e });
            }
        };
        Ok([a, b])
    }

    async fn find_lost_order(&self, intent: &OrderIntent, reference: &str, _sent_at: chrono::DateTime<chrono::Utc>) -> Result<Seen> {
        if reference.is_empty() { return Ok(Seen::NotYet); }
        self.find_lost(intent, reference).await
    }

    async fn cancel(&self, id: OrderId) -> Result<()> {
        // Kalshi routes a cancel to an exchange shard by market ticker; the
        // order id alone goes to shard 0 and misses any order resting on the
        // crypto or sports shard. Use the ticker remembered at placement, else
        // look the order up across all shards before giving up on routing.
        let ticker = match self.order_tickers.get(&id.0).map(|t| t.clone()) {
            Some(t) => Some(t),
            None => self.lookup_order_ticker(&id.0).await.with_context(|| format!(
                "Kalshi cancel {}: ticker unknown and the resting-orders lookup failed, \
                 so the cancel cannot be routed to its exchange shard",
                id.0
            ))?,
        };
        if ticker.is_none() {
            // Not resting on any shard: filled or already gone. The bare cancel
            // goes to shard 0 and reports whatever Kalshi knows about the id.
            tracing::warn!(
                "⚠️ Kalshi cancel {}: order rests on no exchange shard; sending the cancel unrouted",
                id.0
            );
        }
        let _: serde_json::Value = self
            .delete_json(&cancel_path(&id.0, ticker.as_deref()))
            .await?;
        self.order_tickers.remove(&id.0);
        self.invalidate_balance().await;
        Ok(())
    }

    async fn collateral(&self) -> Result<Decimal> {
        // Shared across callers for a few seconds, never longer: this figure is
        // booked into P&L snapshots right after fills, and a fill empties the
        // cache first, so the post-fill read still reaches the venue. See
        // `COLLATERAL_SHARED_SECS` for the rate limit that forced the sharing.
        let resp = self.balance_shared().await?;
        Ok(resp.dollars())
    }

    async fn collateral_pools(&self) -> Result<Vec<crate::venues::core::CollateralPool>> {
        Ok(self.balance().await?.pools())
    }

    async fn move_collateral(&self, from: &str, to: &str, amount: Decimal, idempotency_key: &str) -> Result<String> {
        let shard = |id: &str| id.parse::<i64>().with_context(|| format!("pool id {id:?} is not a Kalshi exchange shard index"));
        let (from_shard, to_shard) = (shard(from)?, shard(to)?);
        if from_shard == to_shard {
            anyhow::bail!("source and destination are the same shard");
        }
        if amount <= Decimal::ZERO {
            anyhow::bail!("amount must be positive");
        }
        let body = types::transfer_body(from_shard, to_shard, amount, idempotency_key);
        let resp: types::TransferResponse = self
            .post_json("/portfolio/intra_exchange_instance_transfer", &body)
            .await?;
        // Kalshi processes the transfer asynchronously; the next reading must
        // come from the venue rather than the cache.
        self.invalidate_balance().await;
        Ok(resp.transfer_id)
    }

    async fn collateral_allocation(&self) -> Result<Option<Vec<crate::venues::core::AllocationTarget>>> {
        let resp: types::AllocationResponse = self.get_json("/portfolio/target_balance_allocation").await?;
        Ok(Some(
            resp.allocations
                .into_iter()
                .map(|a| crate::venues::core::AllocationTarget {
                    pool_id: a.exchange_index.to_string(),
                    percent: a.percent.clamp(0, 100) as u8,
                })
                .collect(),
        ))
    }

    async fn set_collateral_allocation(&self, targets: &[crate::venues::core::AllocationTarget]) -> Result<()> {
        let mut shards = Vec::with_capacity(targets.len());
        for t in targets {
            let idx = t.pool_id.parse::<i64>().with_context(|| format!("pool id {:?} is not a Kalshi exchange shard index", t.pool_id))?;
            shards.push((idx, t.percent));
        }
        let _: serde_json::Value = self
            .post_json("/portfolio/target_balance_allocation", &types::allocation_body(&shards))
            .await?;
        self.invalidate_balance().await;
        Ok(())
    }

    /// The shard pool `market` spends from. `None` when Kalshi gave no
    /// breakdown or never said which shard the market trades on; the caller
    /// then falls back to the whole wallet, as before shards existed.
    async fn collateral_pool_for(&self, market: &MarketId) -> Result<Option<crate::venues::core::CollateralPool>> {
        let (ticker, _) = split_market_id(market.as_str());
        let Some(idx) = self.shard_of(&ticker).await else { return Ok(None) };
        let balance = self.balance().await?;
        Ok(balance.shard_dollars(idx).map(|b| crate::venues::core::CollateralPool {
            id: idx.to_string(),
            label: types::shard_label(idx),
            balance: b,
        }))
    }

    async fn positions(&self) -> Result<Vec<Position>> {
        crate::external::without_external(self.account_positions().await?).await
    }

    async fn account_positions(&self) -> Result<Vec<Position>> {
        // Every page, as `open_orders` reads them: an exit is capped at what
        // this list says is held, so a holding on a later page must not read
        // as none. A list that ran past the page bound is an error, not a
        // short answer.
        let mut held = Vec::new();
        let mut cursor = String::new();
        let mut complete = false;
        for _page in 0..LOOKUP_MAX_PAGES {
            let path = if cursor.is_empty() {
                "/portfolio/positions?count_filter=position&limit=200".to_string()
            } else {
                format!("/portfolio/positions?count_filter=position&limit=200&cursor={cursor}")
            };
            let resp: types::PositionsResponse = self.get_json(&path).await?;
            let more = !resp.cursor.is_empty() && !resp.market_positions.is_empty();
            cursor = resp.cursor;
            held.extend(resp.market_positions);
            if !more { complete = true; break; }
        }
        if !complete {
            anyhow::bail!("positions list ran past {LOOKUP_MAX_PAGES} pages");
        }
        let mut out = Vec::new();
        for p in held {
            let signed = p.signed_contracts();
            if signed.is_zero() {
                continue;
            }
            // Positive = long YES leg, negative = long NO leg.
            let yes = signed > Decimal::ZERO;
            let shares = signed.abs();
            // avg price ≈ traded dollars / contracts when available.
            let avg_price = types::fp(&p.market_exposure_dollars)
                .and_then(|expo| if shares.is_zero() { None } else { Some(expo / shares) })
                .unwrap_or_default();
            out.push(Position {
                market: MarketId::new(super::leg_id(&p.ticker, yes)),
                shares,
                avg_price,
            });
        }
        Ok(out)
    }

    async fn open_orders(&self) -> Result<Vec<OpenOrder>> {
        // Every page, not the first alone: the lifecycle reads a tracked
        // order's absence from this list as "no longer working" (then asks the
        // order itself), so a quote on a later page must not look gone [B74].
        let mut orders = Vec::new();
        let mut cursor = String::new();
        for _page in 0..LOOKUP_MAX_PAGES {
            let path = if cursor.is_empty() {
                "/portfolio/orders?status=resting&limit=200".to_string()
            } else {
                format!("/portfolio/orders?status=resting&limit=200&cursor={cursor}")
            };
            let resp: types::OrdersResponse = self.get_json(&path).await?;
            let more = !resp.cursor.is_empty() && !resp.orders.is_empty();
            cursor = resp.cursor;
            orders.extend(resp.orders);
            if !more { break; }
        }
        let mut out = Vec::new();
        for o in orders {
            self.order_tickers.insert(o.order_id.clone(), o.ticker.clone());
            let total = o.requested_count().unwrap_or_default();
            let filled = o.filled_count().unwrap_or_default();
            let price = types::fp(&o.price_dollars).unwrap_or_default();
            // V2 `bid` = buy on the YES book. Express every resting order as a
            // YES-leg order so lifecycle reconciliation has one convention.
            let side = if o.side == "bid" { Side::Buy } else { Side::Sell };
            out.push(OpenOrder {
                order_id: OrderId(o.order_id),
                market: MarketId::new(super::leg_id(&o.ticker, true)),
                side,
                price,
                original_qty: total,
                filled_qty: filled,
                tif: match o.time_in_force.as_str() {
                    "fill_or_kill" => TimeInForce::Fok,
                    "immediate_or_cancel" => TimeInForce::Fak,
                    _ => TimeInForce::Gtc,
                },
                pair_market: None,
                client_ref: Some(o.client_order_id), created_at: None, own_key: None,
            });
        }
        Ok(out)
    }

    async fn order_state(&self, id: &OrderId) -> Result<Option<OrderState>> {
        // `GET /portfolio/orders/{id}` answers for a resting, executed or
        // cancelled order alike, wrapped as `{"order": {...}}`. Only what Kalshi
        // states is returned: the fill count it writes (a cancelled order has
        // nothing remaining, so `requested − remaining` would call it filled)
        // and its own status word [B74]. Whether this read is routed to an
        // exchange shard like a cancel is, and whether it carries a stated fill
        // count, is to be confirmed on the live account; a failed or empty
        // answer leaves the lifecycle waiting, never guessing.
        let resp: types::OrderResponse = self.get_json(&format!("/portfolio/orders/{}", id.0)).await?;
        Ok(Some(OrderState { filled: resp.order.explicit_fill_count(), resting: resp.order.is_resting() }))
    }

    fn subscribe_fills(&self) -> Option<crate::venues::core::FillStream> {
        Some(self.fills_tx.subscribe())
    }

    async fn best_ask(&self, market: &MarketId) -> Result<Option<Decimal>> {
        let (ticker, is_yes) = split_market_id(market.as_str());
        let book = self.orderbook(&ticker).await?;
        // Ask for the requested leg = 1 − best bid of the *other* leg.
        let ask = if is_yes {
            book.best_yes_ask().map(|(p, _)| p)
        } else {
            book.best_yes_bid().map(|(p, _)| Decimal::ONE - p)
        };
        Ok(ask)
    }

    /// Best bid on the requested leg — the mirror of `best_ask` above.
    ///
    /// Kalshi publishes one book per market, quoted on the YES side, so the NO
    /// leg is the crossed complement: its bid is one minus the YES ASK, exactly
    /// as its ask is one minus the YES bid. Taking `1 − yes_bid` for both would
    /// collapse the spread to a single price and make a stop look reachable when
    /// it is not.
    async fn best_bid(&self, market: &MarketId) -> Result<Option<Decimal>> {
        let (ticker, is_yes) = split_market_id(market.as_str());
        let book = self.orderbook(&ticker).await?;
        let bid = if is_yes {
            book.best_yes_bid().map(|(p, _)| p)
        } else {
            book.best_yes_ask().map(|(p, _)| Decimal::ONE - p)
        };
        Ok(bid)
    }

    /// The market's two legs, its title and when it closes.
    ///
    /// `market` may arrive with or without a leg suffix; either way the ticker
    /// identifies the market and `leg_id` recomposes both legs.
    ///
    /// A Kalshi market publishes two times: `close_time`, when trading stops,
    /// and `expected_expiration_time`, when it expects to settle.
    ///
    /// `close_time` alone is used, deliberately, even though a market can close
    /// early. It is the figure the tick enforces against
    /// (`pair_from_market_untethered` reads `close_time_utc()`), and a validator
    /// that judges a posture on a different number than the engine will act on is
    /// worse than one that is slightly generous: taking the earlier of the two
    /// made the API refuse a legitimate in-play entry as "too close to market
    /// close" while the tick saw plenty of time, and refused nothing the tick
    /// would have caught. One figure, in both places.
    ///
    /// `leg_labels` stays `None`: a Kalshi market really is a yes/no question, so
    /// labelling the legs would add nothing an operator does not already know.
    async fn market_facts(&self, market: &MarketId) -> Result<Option<MarketFacts>> {
        let (ticker, _) = split_market_id(market.as_str());
        let m = self.market(&ticker).await?;
        let parse = |s: &str| {
            chrono::DateTime::parse_from_rfc3339(s.trim())
                .ok()
                .map(|d| d.with_timezone(&chrono::Utc))
        };
        // No fallback to `expected_expiration_time`: when `close_time` fails to
        // parse the tick gets `None`, so falling back here would once again judge
        // a posture on a figure the engine will not act on.
        let close_time = parse(&m.close_time);
        // Kalshi takes orders under `active` (its record vocabulary) or `open`
        // (its query vocabulary, which `interpret_settlement` also accepts);
        // `initialized` and `unopened` are before the open, `paused` and
        // `inactive` a halt, `closed`, `determined`, `finalized` and `settled`
        // after it. A status this list does not know is left to the clock
        // rather than read as either answer.
        let accepting_orders = match m.status.trim() {
            "active" | "open" => Some(true),
            "initialized" | "unopened" | "inactive" | "paused" | "closed" | "determined" | "finalized" | "settled" => Some(false),
            _ => None,
        };
        Ok(Some(MarketFacts {
            market_id: market.clone(),
            question: m.question(),
            // Kalshi's record carries no free-text criteria field; the title and
            // YES label are the whole statement of the question on this venue.
            criteria: String::new(),
            yes_token: MarketId::new(crate::venues::kalshi::leg_id(&ticker, true)),
            no_token: MarketId::new(crate::venues::kalshi::leg_id(&ticker, false)),
            leg_labels: None,
            close_time,
            accepting_orders,
        }))
    }

    async fn order_book(&self, leg: &MarketId) -> Result<Option<crate::venues::core::LegBook>> {
        let (ticker, is_yes) = split_market_id(leg.as_str());
        let book = self.orderbook(&ticker).await?;
        Ok(Some(crate::venues::kalshi::types::leg_book_from_fp(&book, is_yes)))
    }

    async fn recent_prints(&self, market: &MarketId, limit: usize) -> Result<Option<Vec<crate::venues::core::TapePrint>>> {
        let (ticker, _) = split_market_id(market.as_str());
        let resp: crate::venues::kalshi::types::TradesResponse = self
            .get_json(&format!("/markets/trades?ticker={ticker}&limit={}", limit.clamp(1, 1000)))
            .await?;
        let mut prints: Vec<_> = resp.trades.iter().filter_map(crate::venues::kalshi::types::print_from_trade).collect();
        prints.sort_by(|a, b| b.at.cmp(&a.at));
        Ok(Some(prints))
    }

    async fn resolution(&self, leg: &MarketId) -> Result<crate::venues::core::TokenResolution> {
        Ok(self.settlement_resolution(leg.as_str()).await)
    }

    async fn payout(&self, leg: &MarketId) -> Result<crate::venues::core::Payout> {
        use crate::venues::core::{leg_payout, Payout, TokenResolution};
        let (ticker, is_yes) = split_market_id(leg.as_str());
        let m = self.market(&ticker).await?;
        let status = m.status.trim();
        // The figure covers a tie; it counts once the exchange is done with it.
        if matches!(status, "finalized" | "settled") {
            let yes = m.settlement_value_dollars.as_deref().and_then(|v| v.trim().parse::<Decimal>().ok());
            if let Some(v) = yes.and_then(|v| leg_payout(v, is_yes)) { return Ok(Payout::Paid(v)); }
        }
        Ok(match super::interpret_settlement(&m.result, status, is_yes, leg.as_str()) {
            TokenResolution::Resolved(v) => Payout::Paid(v),
            _ if matches!(status, "closed" | "determined" | "disputed" | "amended" | "finalized" | "settled") => Payout::Over,
            _ => Payout::Open,
        })
    }
}

/// Pages of the trades endpoint the recorder will walk for one hour. A busy
/// hourly market prints well over the single page `recent_prints` returns
/// (1,000 prints covered the last nine minutes of the first recorded hour).
const TRADES_MAX_PAGES: usize = 40;

impl KalshiVenue {
    /// Every print of `ticker` between `min_ts` and `max_ts` (unix seconds), walking
    /// the endpoint's cursor, oldest first. For the hourly market recorder: the
    /// Execution trait's `recent_prints` is one page, which is not an hour.
    pub async fn trades_between(&self, ticker: &str, min_ts: i64, max_ts: i64) -> Result<Vec<crate::venues::core::TapePrint>> {
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..TRADES_MAX_PAGES {
            let mut url = format!("/markets/trades?ticker={ticker}&limit=1000&min_ts={min_ts}&max_ts={max_ts}");
            if let Some(c) = cursor.as_deref().filter(|c| !c.is_empty()) { url.push_str(&format!("&cursor={c}")); }
            let resp: crate::venues::kalshi::types::TradesResponse = self.get_json(&url).await?;
            out.extend(resp.trades.iter().filter_map(crate::venues::kalshi::types::print_from_trade));
            match resp.cursor.filter(|c| !c.is_empty()) {
                Some(c) if !resp.trades.is_empty() => cursor = Some(c),
                _ => break,
            }
        }
        out.sort_by(|a, b| a.at.cmp(&b.at));
        Ok(out)
    }
}

/// The fill count of an order read from the orders list: what Kalshi stated,
/// or `requested − remaining` only while it still rests. A canceled listed
/// order reports nothing remaining, so the derivation would book it as fully
/// filled [B74, B154].
fn listed_fill_count(o: &types::KalshiOrder) -> Option<Decimal> {
    o.explicit_fill_count().or_else(|| if o.is_resting() == Some(true) { o.filled_count() } else { None })
}

/// What a listed order says about one whose POST answer was lost [B183].
#[derive(Debug, PartialEq)]
enum ListedOutcome { Placed, EndedUnfilled, Unsaid }

fn listed_outcome(o: &types::KalshiOrder, tif: TimeInForce) -> ListedOutcome {
    let resting = o.is_resting();
    // An immediate order still working has not finished filling.
    if resting == Some(true) && matches!(tif, TimeInForce::Fak | TimeInForce::Fok) {
        return ListedOutcome::Unsaid;
    }
    match (listed_fill_count(o), resting) {
        (Some(f), _) if f > Decimal::ZERO => ListedOutcome::Placed,
        (_, Some(true)) => ListedOutcome::Placed,
        // "executed" with no fill contradicts itself: the count is late.
        (Some(_), Some(false)) if o.status != "executed" => ListedOutcome::EndedUnfilled,
        _ => ListedOutcome::Unsaid,
    }
}

/// Random v4-style UUID for client_order_id idempotency, from two OS-random
/// u64s (`getrandom`, already in the tree under `rsa`).
fn uuid_v4() -> String {
    let word = || getrandom::u64().expect("OS randomness unavailable");
    let (a, b) = (word(), word());
    let bytes = [a.to_be_bytes(), b.to_be_bytes()].concat();
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-4{:01x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6] & 0x0f, bytes[7],
        (bytes[8] & 0x3f) | 0x80, bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn intent(market: &str, side: Side, price: Decimal) -> OrderIntent {
        OrderIntent {
            market: MarketId::new(market),
            side,
            quantity: dec!(10),
            price,
            tif: TimeInForce::Gtc,
            post_only: false,
            expiration_secs: 0,
            is_neg_risk: false,
            fee_bps: 0,
        }
    }

    #[test]
    fn maps_yes_and_no_legs_onto_single_book() {
        // Buy YES @ 0.30 → bid 0.30
        let (t, s, p) = map_intent(&intent("KX-1#yes", Side::Buy, dec!(0.30)));
        assert_eq!((t.as_str(), s, p), ("KX-1", "bid", dec!(0.30)));
        // Sell YES @ 0.30 → ask 0.30
        let (_, s, p) = map_intent(&intent("KX-1#yes", Side::Sell, dec!(0.30)));
        assert_eq!((s, p), ("ask", dec!(0.30)));
        // Buy NO @ 0.70 → ask (sell YES) at 1−0.70 = 0.30
        let (_, s, p) = map_intent(&intent("KX-1#no", Side::Buy, dec!(0.70)));
        assert_eq!((s, p), ("ask", dec!(0.30)));
        // Sell NO @ 0.70 → bid (buy YES) at 0.30
        let (_, s, p) = map_intent(&intent("KX-1#no", Side::Sell, dec!(0.70)));
        assert_eq!((s, p), ("bid", dec!(0.30)));
    }

    /// A cancel must carry the market ticker: Kalshi routes requests to an
    /// exchange shard by ticker, and an order id alone lands on shard 0 where a
    /// crypto or sports order never rested.
    #[test]
    fn a_cancel_carries_the_market_ticker_so_kalshi_routes_it_to_the_right_shard() {
        assert_eq!(
            cancel_path("abc-1", Some("KXBTCD-26OCT1810-T81999.99")),
            "/portfolio/events/orders/abc-1?market_ticker=KXBTCD-26OCT1810-T81999.99"
        );
    }

    /// Without a ticker the path is the bare V2 cancel, which Kalshi sends to
    /// shard 0; the caller logs that the routing is a guess.
    #[test]
    fn a_cancel_without_a_known_ticker_falls_back_to_the_bare_path() {
        assert_eq!(cancel_path("abc-1", None), "/portfolio/events/orders/abc-1");
    }

    /// [B183] A lost order is booked only on what Kalshi states.
    #[test]
    fn a_listed_order_settles_a_lost_answer_only_when_it_says_so() {
        let o = |status: &str, fill: &str| -> types::KalshiOrder {
            serde_json::from_value(serde_json::json!({"order_id": "o1", "client_order_id": "c1", "status": status,
                "count_fp": "20.00", "remaining_count_fp": if status == "resting" { "20.00" } else { "0.00" }, "fill_count_fp": fill})).unwrap()
        };
        use ListedOutcome::*;
        assert_eq!(listed_outcome(&o("executed", "20.00"), TimeInForce::Fak), Placed);
        assert_eq!(listed_outcome(&o("canceled", "7.00"), TimeInForce::Fak), Placed, "a partial fill-and-kill");
        assert_eq!(listed_outcome(&o("canceled", "0.00"), TimeInForce::Fak), EndedUnfilled);
        assert_eq!(listed_outcome(&o("resting", "0.00"), TimeInForce::Gtc), Placed, "a quote on the book");
        assert_eq!(listed_outcome(&o("resting", "0.00"), TimeInForce::Fak), Unsaid, "not finished");
        assert_eq!(listed_outcome(&o("canceled", ""), TimeInForce::Gtc), Unsaid, "no stated count is not a zero, nor a full fill");
        assert_eq!(listed_outcome(&o("executed", "0.00"), TimeInForce::Fak), Unsaid, "executed with nothing filled is a late count");
        assert_eq!(listed_outcome(&o("something_new", ""), TimeInForce::Fak), Unsaid);
    }

    #[test]
    fn uuid_shape() {
        let u = uuid_v4();
        assert_eq!(u.len(), 36);
        assert_eq!(u.chars().filter(|c| *c == '-').count(), 4);
        assert_eq!(&u[14..15], "4"); // version nibble
    }
}

#[cfg(test)]
mod trusted_fill_price_tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_fill_at_or_better_than_the_limit_is_booked() {
        // A lifecycle flatten: sell at a 0.01 limit that filled at the 0.45 bid.
        assert_eq!(trusted_fill_price(Side::Sell, dec!(0.01), Some(dec!(0.45))), dec!(0.45));
        // A taker buy at 0.80 that filled at 0.52.
        assert_eq!(trusted_fill_price(Side::Buy, dec!(0.80), Some(dec!(0.52))), dec!(0.52));
    }

    #[test]
    fn an_impossible_fill_past_the_tolerance_keeps_the_limit() {
        assert_eq!(trusted_fill_price(Side::Buy, dec!(0.40), Some(dec!(0.60))), dec!(0.40));
        assert_eq!(trusted_fill_price(Side::Sell, dec!(0.60), Some(dec!(0.40))), dec!(0.60));
        // Within the tolerance it is booked, as before.
        assert_eq!(trusted_fill_price(Side::Buy, dec!(0.40), Some(dec!(0.45))), dec!(0.45));
        assert_eq!(trusted_fill_price(Side::Buy, dec!(0.40), None), dec!(0.40));
    }
}

#[cfg(test)]
mod listed_fill_count_tests {
    use super::{listed_fill_count, types};
    use rust_decimal_macros::dec;

    fn order(json: &str) -> types::KalshiOrder {
        serde_json::from_str(json).unwrap()
    }

    /// [B154] A second leg found by its client id after a lost answer: a
    /// canceled order with no stated count is no fill; a resting one may be
    /// derived; a stated count is taken as stated.
    #[test]
    fn a_canceled_listed_order_is_not_a_fill() {
        assert_eq!(listed_fill_count(&order(r#"{"status":"canceled","count_fp":"5.00","remaining_count_fp":"0.00"}"#)), None);
        assert_eq!(listed_fill_count(&order(r#"{"status":"resting","count_fp":"5.00","remaining_count_fp":"3.00"}"#)), Some(dec!(2)));
        assert_eq!(listed_fill_count(&order(r#"{"status":"executed","fill_count_fp":"5.00"}"#)), Some(dec!(5)));
    }
}

/// [B183] The whole path against a local server that takes an order and loses
/// the answer.
#[cfg(test)]
mod lost_answer_tests {
    use super::*;
    use rust_decimal_macros::dec;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Answers every order POST with `post_status`, and lists the order it was
    /// sent with `listed` merged in (`None`: lists nothing). Returns the base
    /// URL and the client ids posted.
    async fn server(post_status: u16, listed: Option<serde_json::Value>) -> (String, Arc<Mutex<Vec<String>>>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let posted: Arc<Mutex<Vec<String>>> = Default::default();
        let seen = posted.clone();
        tokio::spawn(async move {
            loop {
                let (mut c, _) = l.accept().await.unwrap();
                let (seen, listed) = (seen.clone(), listed.clone());
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let (head, body) = loop {
                        let mut b = [0u8; 4096];
                        let n = c.read(&mut b).await.unwrap();
                        if n == 0 { return; }
                        buf.extend_from_slice(&b[..n]);
                        let text = String::from_utf8_lossy(&buf).to_string();
                        let Some((h, rest)) = text.split_once("\r\n\r\n") else { continue };
                        let len = h.lines().find_map(|l| l.to_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap())).unwrap_or(0);
                        if rest.len() >= len { break (h.to_string(), rest.to_string()); }
                    };
                    let (status, out) = if head.starts_with("POST") {
                        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
                        seen.lock().unwrap().push(v["client_order_id"].as_str().unwrap().to_string());
                        (post_status, "{}".to_string())
                    } else {
                        let mut orders = vec![serde_json::json!({"order_id": "someone-elses", "client_order_id": "x", "status": "executed", "fill_count_fp": "99.00"})];
                        if let (Some(mut o), Some(id)) = (listed, seen.lock().unwrap().last().cloned()) {
                            o["client_order_id"] = id.into();
                            orders.push(o);
                        }
                        (200, serde_json::json!({"orders": orders, "cursor": ""}).to_string())
                    };
                    let _ = c.write_all(format!("HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{out}", out.len()).as_bytes()).await;
                });
            }
        });
        (base, posted)
    }

    fn venue(base: &str) -> KalshiVenue {
        use ed25519_dalek::pkcs8::EncodePrivateKey as _;
        let pem = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]).to_pkcs8_pem(ed25519_dalek::pkcs8::spki::der::pem::LineEnding::LF).unwrap();
        KalshiVenue::for_tests(base, crate::venues::kalshi::auth::KalshiAuth::new("k".into(), &pem).unwrap())
    }

    fn buy() -> OrderIntent {
        OrderIntent {
            market: MarketId::new("KXBTC15M-T#no"), side: Side::Buy, quantity: dec!(20), price: dec!(0.98), tif: TimeInForce::Fak,
            post_only: false, expiration_secs: 0, is_neg_risk: false, fee_bps: 0,
        }
    }

    #[tokio::test]
    async fn an_order_placed_behind_a_503_is_booked_and_sent_once() {
        let (base, posted) = server(503, Some(serde_json::json!({"order_id": "o9", "status": "executed", "count_fp": "20.00",
            "remaining_count_fp": "0.00", "fill_count_fp": "20.00"}))).await;
        let f = venue(&base).place_one(&buy()).await.expect("found by its client id");
        assert_eq!((f.order_id.0.as_str(), f.filled, f.price), ("o9", dec!(20), dec!(0.98)));
        assert_eq!(f.fee, crate::venues::taker_fee_per_share(dec!(0.98)) * dec!(20), "the list states no fee: the schedule's");
        assert_eq!(posted.lock().unwrap().len(), 1, "never resent");
    }

    /// [B184] A buy that cannot be recorded never reaches Kalshi.
    #[tokio::test]
    async fn an_order_that_cannot_be_recorded_is_not_sent() {
        let (base, posted) = server(503, None).await;
        let v = venue(&base);
        crate::venues::journal::with_broken_store(async {
            assert!(crate::venues::journal::held_back(&v.place_one(&buy()).await.unwrap_err()));
            assert!(crate::venues::journal::held_back(&v.place_atomic([buy(), buy()]).await.unwrap_err()));
            assert!(posted.lock().unwrap().is_empty());
            let _ = v.place_one(&OrderIntent { side: Side::Sell, ..buy() }).await;
            assert_eq!(posted.lock().unwrap().len(), 1, "an exit goes out all the same");
        }).await;
    }

    #[tokio::test]
    async fn an_order_nobody_can_account_for_is_unknown_and_sent_once() {
        let (base, posted) = server(503, None).await;
        let e = venue(&base).place_one(&buy()).await.unwrap_err();
        let u = crate::venues::unknown::outcome_of(&e).expect("unknown outcome");
        assert_eq!(vec![u.reference.clone()], *posted.lock().unwrap(), "carries the client id it was sent under");
        assert!(!super::super::post_refused(&e));
    }

    #[tokio::test]
    async fn an_order_that_ended_unfilled_is_a_plain_failure() {
        let (base, _) = server(503, Some(serde_json::json!({"order_id": "o9", "status": "canceled", "count_fp": "20.00",
            "remaining_count_fp": "0.00", "fill_count_fp": "0.00"}))).await;
        let e = venue(&base).place_one(&buy()).await.unwrap_err();
        assert!(crate::venues::unknown::outcome_of(&e).is_none(), "{e:#}");
    }

    /// A tied game, as the exchange settled it on 2026-12-20.
    #[tokio::test]
    async fn a_tie_pays_what_the_exchange_says_once_final() {
        use crate::venues::core::Payout;
        for (status, result, paid, want) in [
            ("finalized", "scalar", "0.5000", Payout::Paid(dec!(0.5))), ("finalized", "scalar", "0.3000", Payout::Paid(dec!(0.7))),
            ("finalized", "yes", "", Payout::Paid(dec!(0))), ("determined", "scalar", "0.5000", Payout::Over),
            ("closed", "", "", Payout::Over), ("disputed", "", "", Payout::Over), ("active", "", "", Payout::Open), ("paused", "", "", Payout::Open),
        ] {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", l.local_addr().unwrap());
            tokio::spawn(async move {
                let (mut c, _) = l.accept().await.unwrap();
                let _ = c.read(&mut [0u8; 4096]).await;
                let out = format!(r#"{{"market":{{"ticker":"KXNFLGAME-T-PIT","result":"{result}","status":"{status}","settlement_value_dollars":"{paid}"}}}}"#);
                let _ = c.write_all(format!("HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{out}", out.len()).as_bytes()).await;
            });
            assert_eq!(venue(&base).payout(&MarketId::new("KXNFLGAME-T-PIT#no")).await.unwrap(), want, "{status} {result} {paid}");
        }
    }

    /// Every strike of an event shares its title, so facts that carry the title
    /// alone put two different markets in the Trade Log under one name.
    #[tokio::test]
    async fn market_facts_name_the_strike() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut c, _) = l.accept().await.unwrap();
            let _ = c.read(&mut [0u8; 4096]).await;
            let out = r#"{"market":{"ticker":"KXBTCD-27JAN0117-T49999.99","title":"Bitcoin price on Jan 1, 2027?","yes_sub_title":"$50,000 or above","status":"active"}}"#;
            let _ = c.write_all(format!("HTTP/1.1 200 X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{out}", out.len()).as_bytes()).await;
        });
        let f = venue(&base).market_facts(&MarketId::new("KXBTCD-27JAN0117-T49999.99#yes")).await.unwrap().unwrap();
        assert_eq!(f.question, "Bitcoin price on Jan 1, 2027? — $50,000 or above");
    }

    #[tokio::test]
    async fn a_refusal_and_an_unreachable_venue_are_not_unknown() {
        let (base, _) = server(400, None).await;
        let e = venue(&base).place_one(&buy()).await.unwrap_err();
        assert!(super::super::post_refused(&e) && crate::venues::unknown::outcome_of(&e).is_none(), "{e:#}");
        // A port just closed: the connection is refused, nothing was sent.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let dead = format!("http://{}", l.local_addr().unwrap());
        drop(l);
        let e = venue(&dead).place_one(&buy()).await.unwrap_err();
        assert!(super::super::post_refused(&e) && crate::venues::unknown::outcome_of(&e).is_none(), "{e:#}");
    }

    /// The request reached the venue and no answer ever comes.
    #[tokio::test]
    async fn a_hung_post_is_given_up_on_and_is_not_a_refusal() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        let hold = tokio::spawn(async move { let c = l.accept().await; std::future::pending::<()>().await; drop(c); });
        let r = tokio::time::timeout(std::time::Duration::from_secs(5), venue(&base).post_json_within::<serde_json::Value>(
            "/portfolio/events/orders", &serde_json::json!({}), Some(std::time::Duration::from_millis(200)))).await;
        let e = r.expect("bounded by its own timeout").unwrap_err();
        assert!(!super::super::post_refused(&e), "{e:#}");
        hold.abort();
    }
}
