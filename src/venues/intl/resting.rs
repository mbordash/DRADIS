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

//! [E147] The account's resting orders on Polymarket International, and
//! canceling those DRADIS placed. The venue's own cancel-all takes the
//! operator's orders with it and is not used.

use std::collections::HashMap;
use std::time::Duration;

use alloy::primitives::U256;
use polymarket_client_sdk_v2::auth::{state::Authenticated, ApiKey, Normal};
use polymarket_client_sdk_v2::clob::types::request::OrdersRequest;
use polymarket_client_sdk_v2::clob::types::response::OpenOrderResponse;
use polymarket_client_sdk_v2::clob::types::{OrderStatusType, OrderType, Side as ClobSide};
use polymarket_client_sdk_v2::clob::Client;
use rust_decimal::Decimal;
use tracing::{error, info, warn};

use crate::venues::core::{OpenOrder, OrderId, Side, TimeInForce};
use crate::venues::ownership;

type Clob = Client<Authenticated<Normal>>;

const CALL_LIMIT: Duration = Duration::from_secs(8);
const LAST_PAGE: &str = "LTE=";
const MAX_PAGES: usize = 100;
/// Ids per cancel request.
const BATCH: usize = 100;
const TRIES: u32 = 5;
const READ_BACK_AFTER: Duration = Duration::from_secs(15);

static CLIENT: std::sync::OnceLock<std::sync::Arc<Clob>> = std::sync::OnceLock::new();

/// The connected client, for the wallet sweep, which is handed none.
pub fn register(client: &std::sync::Arc<Clob>) { let _ = CLIENT.set(std::sync::Arc::clone(client)); }
pub fn client() -> Option<&'static std::sync::Arc<Clob>> { CLIENT.get() }

/// What each of these orders filled so far, by its id. One the venue no longer
/// knows is left out: its count is unknown. An error is a failed read.
pub async fn fills_of(client: &Clob, ids: Vec<String>) -> anyhow::Result<HashMap<String, Decimal>> {
    use futures::{StreamExt, TryStreamExt};
    let read: Vec<Option<(String, Decimal)>> = futures::stream::iter(ids.into_iter().map(|id| async move {
        match tokio::time::timeout(CALL_LIMIT, client.order(&id)).await {
            Ok(Ok(o)) => {
                record_final(&o).await;
                Ok(Some((id, o.size_matched)))
            }
            Ok(Err(e)) if not_found(&e) => {
                warn!("⚠️ Order {id}: the exchange no longer knows it, and what it filled was not recorded");
                Ok(None)
            }
            Ok(Err(e)) => Err(anyhow::anyhow!("order {id} not readable: {e}")),
            Err(_) => Err(anyhow::anyhow!("order {id} read timed out")),
        }
    })).buffer_unordered(8).try_collect().await?;
    Ok(read.into_iter().flatten().collect())
}

/// Keep an ended order's count: the venue may not know the order for long.
async fn record_final(o: &OpenOrderResponse) {
    if let Some(n) = certain(o) { crate::venues::journal::record_count(&o.id, n).await; }
}

fn not_found(e: &polymarket_client_sdk_v2::error::Error) -> bool {
    e.downcast_ref::<polymarket_client_sdk_v2::error::Status>().is_some_and(|s| s.status_code.as_u16() == 404)
}

/// Every resting order on the account, or on one token.
pub async fn list(client: &Clob, token: Option<U256>) -> anyhow::Result<Vec<OpenOrderResponse>> {
    // Filtered here: the CLOB's filter by token wants the market named as well.
    let req = OrdersRequest::default();
    let (mut out, mut cursor) = (Vec::new(), None);
    for _ in 0..MAX_PAGES {
        let page = tokio::time::timeout(CALL_LIMIT, client.orders(&req, cursor.take())).await
            .map_err(|_| anyhow::anyhow!("open orders read timed out"))?
            .map_err(|e| anyhow::anyhow!("open orders read failed: {e}"))?;
        out.extend(page.data.into_iter().filter(|o| token.is_none_or(|t| o.asset_id == t)));
        if page.next_cursor.is_empty() || page.next_cursor == LAST_PAGE { return Ok(out); }
        cursor = Some(page.next_cursor);
    }
    anyhow::bail!("open orders listing did not end after {MAX_PAGES} pages")
}

pub(super) fn neutral(o: &OpenOrderResponse, key: ApiKey) -> OpenOrder {
    let known_side = matches!(o.side, ClobSide::Buy | ClobSide::Sell);
    OpenOrder {
        order_id: OrderId(o.id.clone()),
        market: super::market_id_from_u256(o.asset_id),
        side: if matches!(o.side, ClobSide::Sell) { Side::Sell } else { Side::Buy },
        price: o.price,
        original_qty: o.original_size,
        filled_qty: o.size_matched,
        tif: if matches!(o.order_type, OrderType::GTD) { TimeInForce::Gtd } else { TimeInForce::Gtc },
        pair_market: None,
        client_ref: None,
        // Without a direction it can be matched by its id only.
        created_at: known_side.then_some(o.created_at),
        own_key: Some(o.owner == key),
    }
}

/// Those of `orders` DRADIS placed, and whether the order journal was read.
pub async fn ours(client: &Clob, orders: Vec<OpenOrderResponse>) -> (Vec<OpenOrderResponse>, bool) {
    let key = client.credentials().key();
    let split = ownership::split(orders.iter().map(|o| neutral(o, key)).collect()).await;
    let ids: std::collections::HashSet<String> = split.ours.into_iter().map(|o| o.order_id.0).collect();
    (orders.into_iter().filter(|o| ids.contains(&o.id)).collect(), split.checked)
}

/// Cancel by id. `false` when any was refused or a request failed.
pub async fn cancel(client: &Clob, ids: &[String]) -> bool {
    let mut all = true;
    for batch in ids.chunks(BATCH) {
        let refs: Vec<&str> = batch.iter().map(String::as_str).collect();
        match tokio::time::timeout(CALL_LIMIT, client.cancel_orders(&refs)).await {
            Ok(Ok(r)) if r.not_canceled.is_empty() => {
                // Read back what they filled, off the trading path and once a
                // match that raced the cancel has been counted.
                if let Some(c) = CLIENT.get() {
                    let ids = batch.to_vec();
                    tokio::spawn(async move {
                        tokio::time::sleep(READ_BACK_AFTER).await;
                        let _ = fills_of(c, ids).await;
                    });
                }
            }
            Ok(Ok(r)) => { all = false; warn!("⚠️ {} order(s) not canceled: {:?}", r.not_canceled.len(), r.not_canceled); }
            Ok(Err(e)) => { all = false; warn!("⚠️ Cancel of {} order(s) failed: {e}", refs.len()); }
            Err(_) => { all = false; warn!("⚠️ Cancel of {} order(s) timed out", refs.len()); }
        }
    }
    all
}

/// Cancel every resting order DRADIS placed, on any market. `false` when some
/// may still rest: a call kept failing, or the journal could not be read.
pub async fn cancel_ours(client: &Clob) -> bool {
    let mut canceled = 0usize;
    for attempt in 0..TRIES {
        if attempt > 0 { tokio::time::sleep(Duration::from_millis(200 << (attempt - 1))).await; }
        let open = match list(client, None).await {
            Ok(o) => o,
            Err(e) => { warn!("⚠️ Cancel of DRADIS's orders, try {}/{TRIES}: {e:#}", attempt + 1); continue; }
        };
        let total = open.len();
        let (ours, checked) = ours(client, open).await;
        let ids: Vec<String> = ours.into_iter().map(|o| o.id).collect();
        // A refused id may just have filled: the next listing shows.
        let clean = cancel(client, &ids).await;
        if clean { canceled += ids.len(); }
        if (clean && checked) || total == 0 {
            info!("✅ {canceled} resting order(s) of DRADIS's canceled, {} other(s) on the account left alone", total - ids.len());
            return true;
        }
        if !checked { error!("❌ The order journal could not be read: only orders placed since this start were canceled"); }
    }
    false
}

/// What one order filled, once it is over.
pub async fn matched(client: &Clob, id: &str) -> Option<Decimal> {
    let o = tokio::time::timeout(CALL_LIMIT, client.order(id)).await.ok()?.ok()?;
    certain(&o)
}

/// What one order filled so far.
pub async fn matched_so_far(client: &Clob, id: &str) -> Option<Decimal> {
    tokio::time::timeout(CALL_LIMIT, client.order(id)).await.ok()?.ok().map(|o| o.size_matched)
}

/// The count is only final once the order is over: canceled, or filled whole.
/// Until then a fill can precede its count.
fn certain(o: &OpenOrderResponse) -> Option<Decimal> {
    let whole = o.original_size > Decimal::ZERO && o.size_matched >= o.original_size;
    (whole || matches!(o.status, OrderStatusType::Canceled)).then_some(o.size_matched)
}

/// The operator's order is not the one whose answer was lost: that one carries
/// our key and was created once it was sent.
pub(super) fn could_be_lost(o: &OpenOrder, sent_at: chrono::DateTime<chrono::Utc>) -> bool {
    o.own_key != Some(false) && o.created_at.is_none_or(|t| t >= sent_at - chrono::Duration::seconds(5))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn resp(owner: ApiKey, side: &str, status: &str, matched: &str) -> OpenOrderResponse {
        serde_json::from_value(serde_json::json!({
            "id": "0xabc", "status": status, "owner": owner, "maker_address": "0x0000000000000000000000000000000000000000",
            "market": format!("0x{}", "0".repeat(64)), "asset_id": "77", "side": side, "original_size": "10", "size_matched": matched,
            "price": "0.42", "associate_trades": [], "outcome": "Yes", "created_at": 1_798_600_000, "expiration": "0", "order_type": "GTC"
        })).unwrap()
    }

    #[test]
    fn a_listed_order_keeps_its_leg_price_size_and_key() {
        let (ours, theirs) = (ApiKey::new_v4(), ApiKey::new_v4());
        let o = neutral(&resp(ours, "SELL", "LIVE", "2.5"), ours);
        assert_eq!((o.market.as_str(), o.side, o.price, o.original_qty, o.filled_qty), ("77", Side::Sell, dec!(0.42), dec!(10), dec!(2.5)));
        assert_eq!((o.own_key, o.created_at.map(|t| t.timestamp())), (Some(true), Some(1_798_600_000)));
        assert_eq!(neutral(&resp(theirs, "BUY", "LIVE", "0"), ours).own_key, Some(false));
    }

    #[test]
    fn a_count_is_only_final_once_the_order_is_over() {
        let k = ApiKey::new_v4();
        assert_eq!(certain(&resp(k, "BUY", "LIVE", "0")), None);
        assert_eq!(certain(&resp(k, "BUY", "MATCHED", "0")), None);
        assert_eq!(certain(&resp(k, "BUY", "CANCELED", "0")), Some(dec!(0)));
        assert_eq!(certain(&resp(k, "BUY", "CANCELED", "4")), Some(dec!(4)));
        assert_eq!(certain(&resp(k, "SELL", "MATCHED", "3")), None, "the rest may have filled and not be counted yet");
        assert_eq!(certain(&resp(k, "SELL", "MATCHED", "10")), Some(dec!(10)));
    }

    #[test]
    fn the_operators_order_does_not_keep_a_lost_one_open() {
        let (k, at) = (ApiKey::new_v4(), chrono::DateTime::from_timestamp(1_798_600_000, 0).unwrap());
        assert!(could_be_lost(&neutral(&resp(k, "BUY", "LIVE", "0"), k), at));
        assert!(!could_be_lost(&neutral(&resp(k, "BUY", "LIVE", "0"), k), at + chrono::Duration::seconds(60)));
        assert!(!could_be_lost(&neutral(&resp(ApiKey::new_v4(), "BUY", "LIVE", "0"), k), at));
    }
}
