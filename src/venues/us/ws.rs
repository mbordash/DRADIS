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

//! US retail market-data WebSocket feed (`/v1/ws/markets`).
//!
//! The US gateway forbids polling for execution logic (spec §4), so live order
//! books arrive over a streaming socket. This module spawns one auto-reconnecting
//! subscriber per instrument symbol and pushes venue-neutral [`PriceState`]
//! `(best_bid, bid_depth, best_ask, ask_depth, ts)` snapshots into a
//! `watch::Sender` — the exact shape the intl venue's `spawn_ws_task` produces, so
//! the (future) US patrol loop reads prices identically regardless of venue.
//!
//! Guardrails: a frame for another market or for a market not in
//! `MARKET_STATE_OPEN` is not quoted, and a socket error reconnects after a
//! short pause. The spec's §5 sequence tracking and timestamp rejection are not
//! applied: the venue's frames carry no sequence number, and its `transactTime`
//! is not yet checked against the clock (B117: measure the lag first, since a
//! fixed budget against a venue clock from another region could silently drop
//! every frame). Each `PriceState` is stamped with the time it was received.

use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::Arc;

use chrono::Utc;
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use tungstenite::http::Uri;
use tungstenite::ClientRequestBuilder;

use crate::state::PriceState;
use crate::venues::core::{FillEvent, MarketId, OrderId};
use crate::venues::us::auth::UsAuth;

/// Market-data WS path appended to the venue's WS base URL.
const MARKETS_WS_PATH: &str = "/v1/ws/markets";
/// Private account-feed WS path (order matches / fills — spec §4.2).
const PRIVATE_WS_PATH: &str = "/v1/ws/private";
/// Reconnect backoff after a socket error.
const RECONNECT_DELAY_SECS: u64 = 5;

/// Market-data subscription frame.
///
/// Verified against the live endpoint 2026-08-23. The previous frame —
/// `{action, channels[], symbols[]}` — was rejected with
/// `{"error":"invalid_message"}`, as were four other shapes including `{}` and
/// deliberately malformed non-JSON. An identical error for valid and invalid
/// JSON alike meant the server never parsed any of them as a subscribe.
///
/// The real shape wraps everything in a `subscribe` object and, critically,
/// addresses markets by **slug** rather than by instrument symbol.
#[derive(Serialize)]
struct SubscribeFrame {
    subscribe: SubscribeBody,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SubscribeBody {
    request_id: String,
    subscription_type: &'static str,
    market_slugs: Vec<String>,
}

/// Full order book plus stats. `SUBSCRIPTION_TYPE_MARKET_DATA_LITE` is
/// best-bid/offer only, which is not enough for the depth-based gates.
const SUBSCRIPTION_MARKET_DATA: &str = "SUBSCRIPTION_TYPE_MARKET_DATA";

/// Order lifecycle / fills on the private stream.
///
/// `SUBSCRIPTION_TYPE_ORDER` — confirmed against the venue's documentation, not
/// the `..._ORDER_UPDATE` this originally guessed. The documented set is
/// MARKET_DATA, MARKET_DATA_LITE, TRADE, ORDER, POSITION and ACCOUNT_BALANCE.
const SUBSCRIPTION_ORDER: &str = "SUBSCRIPTION_TYPE_ORDER";

/// Private order/fill stream. Same envelope, no market slugs — the private feed
/// is account-scoped.
#[derive(Serialize)]
struct PrivateSubscribeFrame {
    subscribe: PrivateSubscribeBody,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PrivateSubscribeBody {
    request_id: String,
    subscription_type: &'static str,
}

/// A price level. The venue nests the price in an object with its currency and
/// sends both price and quantity as decimal strings.
#[derive(Debug, Clone, Deserialize)]
struct Level {
    #[serde(default)]
    px: Px,
    #[serde(default)]
    qty: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct Px {
    #[serde(default)]
    value: String,
}

/// One market-data frame.
///
/// Note `offers`, not `asks`, and no sequence number — the previous parser
/// expected `bids`/`asks` as flat `[price, size]` pairs and enforced a
/// sequence-gap resync that has nothing to reference here.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarketDataFrame {
    #[serde(default)]
    market_data: Option<MarketData>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarketData {
    #[serde(default)]
    market_slug: String,
    #[serde(default)]
    bids: Vec<Level>,
    #[serde(default)]
    offers: Vec<Level>,
    /// e.g. `MARKET_STATE_OPEN`.
    #[serde(default)]
    state: String,
}

/// Derive `wss://…` market-data URL from the venue's `https://…` REST base.
pub fn ws_url_from_base(base_url: &str) -> String {
    let host = base_url
        .strip_prefix("https://")
        .or_else(|| base_url.strip_prefix("http://"))
        .unwrap_or(base_url);
    let scheme = if base_url.starts_with("http://") { "ws://" } else { "wss://" };
    format!("{scheme}{host}{MARKETS_WS_PATH}")
}

/// Best bid/ask reducer: highest bid price, lowest ask price, with their depths.
fn book_to_price(md: &MarketData) -> Option<PriceState> {
    let parse = |lvl: &Level| -> Option<(Decimal, Decimal)> {
        Some((
            Decimal::from_str(&lvl.px.value).ok()?,
            Decimal::from_str(&lvl.qty).ok()?,
        ))
    };

    // The venue sends bids descending and offers ascending, but max/min is
    // taken explicitly rather than trusting position: a book that arrives
    // out of order would otherwise quote the wrong touch.
    let best_bid = md.bids.iter().filter_map(parse).max_by(|a, b| a.0.cmp(&b.0));
    let best_ask = md.offers.iter().filter_map(parse).min_by(|a, b| a.0.cmp(&b.0));

    // A usable book needs at least one side; missing sides default to the
    // "no liquidity" sentinels the intl feed uses (bid 0 / ask 1).
    let (bid, bid_depth) = best_bid.unwrap_or((Decimal::ZERO, Decimal::ZERO));
    let (ask, ask_depth) = best_ask.unwrap_or((Decimal::ONE, Decimal::ZERO));
    if best_bid.is_none() && best_ask.is_none() {
        return None;
    }
    // Aggregate depth across every level the venue publishes, beside the touch
    // sizes above, so order-book imbalance can be measured as a whole-book
    // ratio rather than from a single resting order.
    let bid_depth_total: Decimal = md.bids.iter().filter_map(parse).map(|(_, sz)| sz).sum();
    let ask_depth_total: Decimal = md.offers.iter().filter_map(parse).map(|(_, sz)| sz).sum();
    Some((bid, bid_depth, ask, ask_depth, Utc::now(), bid_depth_total, ask_depth_total))
}

/// Spawn one auto-reconnecting `order_book` subscriber for `symbol`.
///
/// Pushes `PriceState` updates into `tx`; stops cleanly when `cancel` fires.
/// `ws_url` is the full `wss://…/v1/ws/markets` endpoint (see [`ws_url_from_base`]).
///
/// The US gateway rejects an unauthenticated WS upgrade with `401`, so `auth`
/// signs the handshake with the same `X-PM-*` headers used for REST. Headers are
/// re-signed on every (re)connect so the timestamp stays inside the replay window.
pub fn spawn_market_feed(
    ws_url: String,
    symbol: String,
    auth: Arc<UsAuth>,
    tx: watch::Sender<PriceState>,
    cancel: CancellationToken,
) {
    tokio::spawn(async move {
        loop {
            if cancel.is_cancelled() {
                return;
            }

            let request = match authed_request(&ws_url, &auth, MARKETS_WS_PATH) {
                Ok(r) => r,
                Err(e) => {
                    warn!("⚠️ US WS request build failed for {symbol}: {e}. Retrying in {RECONNECT_DELAY_SECS}s…");
                    if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                        return;
                    }
                    continue;
                }
            };

            let stream = match tokio_tungstenite::connect_async(request).await {
                Ok((s, _)) => s,
                Err(e) => {
                    warn!("⚠️ US WS connect failed for {symbol}: {e}. Retrying in {RECONNECT_DELAY_SECS}s…");
                    if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                        return;
                    }
                    continue;
                }
            };
            let (mut write, mut read) = stream.split();

            // Subscribe by market SLUG — the venue does not accept instrument
            // symbols here.
            let frame = SubscribeFrame {
                subscribe: SubscribeBody {
                    request_id: format!("dradis-{symbol}"),
                    subscription_type: SUBSCRIPTION_MARKET_DATA,
                    market_slugs: vec![symbol.clone()],
                },
            };
            let sub = match serde_json::to_string(&frame) {
                Ok(s) => s,
                Err(e) => {
                    warn!("⚠️ US WS subscribe encode failed for {symbol}: {e}");
                    return;
                }
            };
            if let Err(e) = write.send(Message::Text(sub.into())).await {
                warn!("⚠️ US WS subscribe send failed for {symbol}: {e}. Reconnecting…");
                if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                    return;
                }
                continue;
            }
            info!("✅ US WS market-data subscribe sent for {symbol}");
            // [E130] A new tape source per connection, with a `connect` gap.
            let tape_src = crate::helpers::book_tape::new_feed();
            crate::helpers::book_tape::feed_started(tape_src, &[symbol.as_str()], "us");

            // A rejected subscription used to be indistinguishable from silence,
            // because every field was #[serde(default)] and an error frame
            // deserialized into an all-defaults event. Sampling the first few
            // frames keeps a protocol change visible without flooding a session.
            let mut sampled = 0u8;
            let mut subscribe_rejected = false;
            const SAMPLE_FRAMES: u8 = 3;

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    msg = read.next() => {
                        let msg = match msg {
                            Some(Ok(m))  => m,
                            Some(Err(e)) => { warn!("⚠️ US WS stream error for {symbol}: {e}. Restarting…"); break; }
                            None         => { warn!("⚠️ US WS closed for {symbol}. Restarting…"); break; }
                        };
                        let text = match msg {
                            Message::Text(t)   => t.to_string(),
                            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
                            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                            Message::Close(_)  => { warn!("⚠️ US WS close frame for {symbol}. Restarting…"); break; }
                        };

                        // A rejected subscription is not silence. Every
                        // OrderBookEvent field is #[serde(default)], so an error
                        // frame deserializes into an all-defaults event and is
                        // dropped by the channel check below — which is how this
                        // venue's feed stayed dead while the log said
                        // "subscribed". Surface it once per connection.
                        if !subscribe_rejected && text.contains("\"error\"") {
                            subscribe_rejected = true;
                            warn!(
                                "⚠️ US WS rejected the market-data subscription for {symbol}: {} \
                                 — no book will arrive on this connection",
                                text.chars().take(200).collect::<String>(),
                            );
                        }
                        if sampled < SAMPLE_FRAMES {
                            sampled += 1;
                            let preview: String = text.chars().take(300).collect();
                            debug!("📡 US WS frame {sampled}/{SAMPLE_FRAMES} for {symbol}: {preview}");
                        }

                        let frame: MarketDataFrame = match serde_json::from_str(&text) {
                            Ok(f)  => f,
                            Err(_) => continue, // control / ack / error frame
                        };
                        let Some(md) = frame.market_data else { continue };
                        if !md.market_slug.is_empty() && md.market_slug != symbol {
                            continue;
                        }
                        // The venue publishes a market's state alongside its
                        // book; quoting a settled or halted market would price
                        // something that cannot be traded.
                        if !md.state.is_empty() && md.state != "MARKET_STATE_OPEN" {
                            debug!("US WS {symbol} state={} — not quoting", md.state);
                            continue;
                        }

                        if let Some(price) = book_to_price(&md) {
                            // [E130] Book tape, stamped at receipt.
                            let received = chrono::Utc::now();
                            crate::helpers::book_clock::note(&symbol, received);
                            crate::helpers::book_tape::record_book(
                                tape_src, &symbol, received,
                                crate::helpers::book_tape::Top { bid: price.0, bid_sz: price.1, ask: price.2, ask_sz: price.3 },
                            );
                            let _ = tx.send(price);
                        }
                    }
                }
            }

            // Brief pause before reconnect.
            if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                return;
            }
        }
    });
}

/// Sleep `secs` unless cancelled. Returns `true` if cancelled (caller should stop).
async fn wait_or_cancel(cancel: &CancellationToken, secs: u64) -> bool {
    tokio::select! {
        _ = cancel.cancelled() => true,
        _ = tokio::time::sleep(std::time::Duration::from_secs(secs)) => false,
    }
}

/// How long the private feed may go without any frame before it is treated as
/// a dead socket. The gateway pings about every 10 s (observed 2026-12-15).
const PRIVATE_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Derive the `wss://…/v1/ws/private` account-feed URL from the REST base.
pub fn private_ws_url_from_base(base_url: &str) -> String {
    let host = base_url
        .strip_prefix("https://")
        .or_else(|| base_url.strip_prefix("http://"))
        .unwrap_or(base_url);
    let scheme = if base_url.starts_with("http://") { "ws://" } else { "wss://" };
    format!("{scheme}{host}{PRIVATE_WS_PATH}")
}

/// What one private-stream message means for the fill feed.
#[derive(Debug)]
enum PrivateMessage {
    /// A fill, mapped to the venue-neutral event.
    Fill(FillEvent),
    /// An order update that is not a fill (new, canceled, replaced, ...).
    OrderEvent,
    /// An order update whose execution could not be read.
    Unreadable(String),
    /// Anything else (acks, snapshots, other subscriptions).
    Other,
}

/// Read one private-stream message.
///
/// Order events arrive as `{"orderSubscriptionUpdate": {"execution": {...}}}`
/// (captured live 2026-12-15, `testdata/us_stream_*.json`): the execution's
/// type says whether it is a fill, and it carries the whole order as of the
/// event. A fill becomes a [`FillEvent`] with the order's CUMULATIVE filled
/// quantity (the field's contract; one order can fill in several messages,
/// fractions included) and its average price, both converted from the YES
/// book into the leg's terms.
fn read_private_message(text: &str) -> PrivateMessage {
    let Ok(frame) = serde_json::from_str::<serde_json::Value>(text) else {
        return PrivateMessage::Other;
    };
    let Some(execution) = frame.get("orderSubscriptionUpdate").and_then(|u| u.get("execution")) else {
        return PrivateMessage::Other;
    };
    let execution: polymarket_us::types::Execution = match serde_json::from_value(execution.clone()) {
        Ok(e) => e,
        Err(e) => return PrivateMessage::Unreadable(e.to_string()),
    };
    match execution_to_fill(&execution) {
        Some(fill) => PrivateMessage::Fill(fill),
        None if execution.execution_type.is_fill() || (!execution.order.state.is_live() && execution.order.cum_quantity > 0.0) => {
            PrivateMessage::Unreadable(format!("fill on order {} has no readable leg, size or price", execution.order.id))
        }
        None => PrivateMessage::OrderEvent,
    }
}

/// Map an execution to a [`FillEvent`]: every fill, and the event that ends a
/// partly filled order (an IOC's unfilled rest canceled, a GTC expired), so
/// the last word on such an order says `complete`. `None` for anything else.
fn execution_to_fill(execution: &polymarket_us::types::Execution) -> Option<FillEvent> {
    let order = &execution.order;
    let ends_partial_fill = !order.state.is_live() && order.cum_quantity > 0.0;
    if !execution.execution_type.is_fill() && !ends_partial_fill {
        return None;
    }
    let (long, side) = super::leg_and_side(order.intent)?;
    let filled = Decimal::try_from(order.cum_quantity).ok().filter(|q| *q > Decimal::ZERO)?;
    let yes_price = |m: &Option<polymarket_us::types::Money>| {
        m.as_ref().and_then(|m| Decimal::from_str(m.value.trim()).ok()).filter(|p| *p > Decimal::ZERO)
    };
    let yes = yes_price(&order.avg_px).or_else(|| yes_price(&execution.last_px))?;
    let leg = if long { super::markets::LEG_LONG } else { super::markets::LEG_SHORT };
    Some(FillEvent {
        order_id: OrderId(order.id.clone()),
        market: MarketId::new(format!("{}{leg}", order.market_slug)),
        side,
        filled,
        price: super::markets::yes_book_price(yes, long),
        complete: !order.state.is_live() || order.leaves_quantity <= 0.0,
    })
}

/// Spawn the auto-reconnecting private account feed (`/v1/ws/private`).
///
/// Pushes venue-neutral [`FillEvent`]s into the broadcast `tx` so the shared
/// `OrderLifecycle` fill listener confirms fills **event-precisely** instead of
/// at positions-poll granularity (the gateway spec §4 forbids polling for
/// execution logic). The account feed is squadron-agnostic: it lives for the
/// venue's lifetime and survives market rotations.
///
/// Fill events are *facts* (unlike order-book quotes), so no staleness rejection
/// is applied — a late event still describes a real match, and the reconcile
/// poll backstop already tolerates duplicates (confirmation is idempotent).
pub fn spawn_private_fill_feed(
    ws_url: String,
    auth: Arc<UsAuth>,
    tx: tokio::sync::broadcast::Sender<FillEvent>,
    cancel: CancellationToken,
) {
    tokio::spawn(async move {
        loop {
            if cancel.is_cancelled() {
                return;
            }

            let request = match authed_request(&ws_url, &auth, PRIVATE_WS_PATH) {
                Ok(r) => r,
                Err(e) => {
                    warn!("⚠️ US private WS request build failed: {e}. Retrying in {RECONNECT_DELAY_SECS}s…");
                    if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                        return;
                    }
                    continue;
                }
            };

            let stream = match tokio_tungstenite::connect_async(request).await {
                Ok((s, _)) => s,
                Err(e) => {
                    warn!("⚠️ US private WS connect failed: {e}. Retrying in {RECONNECT_DELAY_SECS}s…");
                    if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                        return;
                    }
                    continue;
                }
            };
            let (mut write, mut read) = stream.split();

            // Account-wide order events. Verified live 2026-12-15: this frame
            // (no `marketSlugs`) receives every order event on the account.
            let frame = PrivateSubscribeFrame {
                subscribe: PrivateSubscribeBody {
                    request_id: "dradis-fills".to_string(),
                    subscription_type: SUBSCRIPTION_ORDER,
                },
            };
            let sub = match serde_json::to_string(&frame) {
                Ok(s) => s,
                Err(e) => {
                    warn!("⚠️ US private WS subscribe encode failed: {e}");
                    return;
                }
            };
            if let Err(e) = write.send(Message::Text(sub.into())).await {
                warn!("⚠️ US private WS subscribe send failed: {e}. Reconnecting…");
                if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                    return;
                }
                continue;
            }
            info!("✅ US private WS order subscription sent (fills feed)");

            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return,
                    msg = tokio::time::timeout(PRIVATE_IDLE_TIMEOUT, read.next()) => {
                        let Ok(msg) = msg else {
                            warn!("⚠️ US private WS silent for {}s (the gateway pings every ~10 s). Reconnecting…", PRIVATE_IDLE_TIMEOUT.as_secs());
                            break;
                        };
                        let msg = match msg {
                            Some(Ok(m))  => m,
                            Some(Err(e)) => { warn!("⚠️ US private WS stream error: {e}. Restarting…"); break; }
                            None         => { warn!("⚠️ US private WS closed. Restarting…"); break; }
                        };
                        let text = match msg {
                            Message::Text(t)   => t.to_string(),
                            Message::Binary(b) => String::from_utf8_lossy(&b).into_owned(),
                            // The gateway pings about every 10 s; answer explicitly.
                            Message::Ping(p) => { let _ = write.send(Message::Pong(p)).await; continue; }
                            Message::Pong(_) | Message::Frame(_) => continue,
                            Message::Close(_)  => { warn!("⚠️ US private WS close frame. Restarting…"); break; }
                        };

                        match read_private_message(&text) {
                            PrivateMessage::Fill(fill) => {
                                debug!("📥 US fill event: order {} {} {:?} filled={} @ {} complete={}",
                                    fill.order_id.0, fill.market, fill.side, fill.filled, fill.price, fill.complete);
                                // Send fails only when no lifecycle listener is
                                // subscribed yet — safe to drop (reconcile backstop).
                                let _ = tx.send(fill);
                            }
                            PrivateMessage::Unreadable(why) => {
                                warn!("⚠️ US private WS: order update not understood ({why}); the reconciler confirms it instead");
                            }
                            PrivateMessage::OrderEvent | PrivateMessage::Other => {}
                        }
                    }
                }
            }

            if wait_or_cancel(&cancel, RECONNECT_DELAY_SECS).await {
                return;
            }
        }
    });
}

/// Build a WS handshake request carrying freshly-signed `X-PM-*` auth headers.
///
/// The signature covers `GET` + the WS path (`/v1/ws/markets`), matching the
/// REST signing scheme so the gateway accepts the upgrade. Re-signing per call
/// keeps the timestamp inside the gateway's replay window across reconnects.
fn authed_request(ws_url: &str, auth: &UsAuth, path: &str) -> anyhow::Result<ClientRequestBuilder> {
    let uri: Uri = ws_url.parse()?;
    let mut builder = ClientRequestBuilder::new(uri);
    for (name, value) in auth.signed_headers("GET", path) {
        builder = builder.with_header(name, value);
    }
    Ok(builder)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a `MarketData` in the venue's real shape: prices nested under
    /// `px.value`, quantities as strings, and the offer side named `offers`.
    fn ev(bids: &[[&str; 2]], offers: &[[&str; 2]]) -> MarketData {
        let lvl = |l: &[&str; 2]| Level {
            px: Px { value: l[0].to_string() },
            qty: l[1].to_string(),
        };
        MarketData {
            market_slug: "sym".to_string(),
            bids: bids.iter().map(lvl).collect(),
            offers: offers.iter().map(lvl).collect(),
            state: "MARKET_STATE_OPEN".to_string(),
        }
    }

    /// A real market-data frame, captured from the live endpoint on 2026-08-23.
    ///
    /// Pinned verbatim because every earlier assumption about this payload was
    /// wrong: the code expected `bids`/`asks` as flat `[price, size]` pairs with
    /// a sequence number, where the venue sends `bids`/`offers` with the price
    /// nested under `px.value` and no sequence at all.
    const REAL_FRAME: &str = r#"{"requestId":"p","subscriptionType":"SUBSCRIPTION_TYPE_MARKET_DATA","marketData":{"marketSlug":"atc-lal-elc-fcb-2026-08-23-fcb","bids":[{"px":{"value":"0.7300","currency":"USD"},"qty":"109118.7800"},{"px":{"value":"0.7200","currency":"USD"},"qty":"43767.5000"}],"offers":[{"px":{"value":"0.7400","currency":"USD"},"qty":"13529.6900"},{"px":{"value":"0.7500","currency":"USD"},"qty":"5000.0000"}],"state":"MARKET_STATE_OPEN","transactTime":"2026-08-23T18:15:38.339877873Z"}}"#;

    #[test]
    fn the_live_frame_parses_into_a_usable_book() {
        let frame: MarketDataFrame = serde_json::from_str(REAL_FRAME)
            .expect("captured live frame must parse");
        let md = frame.market_data.expect("frame carries marketData");
        assert_eq!(md.market_slug, "atc-lal-elc-fcb-2026-08-23-fcb");
        assert_eq!(md.state, "MARKET_STATE_OPEN");

        let (bid, bid_d, ask, ask_d, _, bid_all, ask_all) =
            book_to_price(&md).expect("a two-sided book must reduce");
        assert_eq!(bid.to_string(), "0.7300");
        assert_eq!(bid_d.to_string(), "109118.7800");
        assert_eq!(ask.to_string(), "0.7400");
        assert_eq!(ask_d.to_string(), "13529.6900");
        // Whole-book depth spans every published level.
        assert_eq!(bid_all.to_string(), "152886.2800");
        assert_eq!(ask_all.to_string(), "18529.6900");
    }

    /// The subscribe frame is addressed by SLUG and wrapped in a `subscribe`
    /// object. A flat frame, or one addressed by instrument symbol, is rejected
    /// with `{"error":"invalid_message"}` — which is how this venue's feed
    /// stayed dead.
    #[test]
    fn the_subscribe_frame_matches_the_accepted_shape() {
        let frame = SubscribeFrame {
            subscribe: SubscribeBody {
                request_id: "dradis-x".to_string(),
                subscription_type: SUBSCRIPTION_MARKET_DATA,
                market_slugs: vec!["some-slug".to_string()],
            },
        };
        let json: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&frame).unwrap()).unwrap();
        let sub = json.get("subscribe").expect("must be wrapped in `subscribe`");
        assert_eq!(sub["requestId"], "dradis-x");
        assert_eq!(sub["subscriptionType"], "SUBSCRIPTION_TYPE_MARKET_DATA");
        assert_eq!(sub["marketSlugs"][0], "some-slug");
    }

    #[test]
    fn ws_url_derives_wss_from_https() {
        assert_eq!(
            ws_url_from_base("https://api.prod.polymarketexchange.com"),
            "wss://api.prod.polymarketexchange.com/v1/ws/markets"
        );
        assert_eq!(
            ws_url_from_base("http://localhost:8080"),
            "ws://localhost:8080/v1/ws/markets"
        );
    }

    #[test]
    fn book_reduces_to_best_bid_ask() {
        let e = ev(&[["0.54", "12000"], ["0.53", "45000"]], &[["0.57", "19500"], ["0.56", "8000"]]);
        let (bid, bid_d, ask, ask_d, _, bid_all, ask_all) = book_to_price(&e).unwrap();
        assert_eq!(bid.to_string(), "0.54");
        assert_eq!(bid_d.to_string(), "12000");
        assert_eq!(ask.to_string(), "0.56");
        assert_eq!(ask_d.to_string(), "8000");
        // Cumulative depth spans every level, not just the touch — this book has
        // nearly five times the size behind the best bid than at it, which is the
        // gap that makes a top-of-book imbalance a different measure entirely.
        assert_eq!(bid_all.to_string(), "57000", "12000 + 45000");
        assert_eq!(ask_all.to_string(), "27500", "19500 + 8000");
    }

    #[test]
    fn empty_book_yields_none() {
        assert!(book_to_price(&ev(&[], &[])).is_none());
    }

    #[test]
    fn one_sided_book_uses_sentinel_for_missing_side() {
        let bid_only = book_to_price(&ev(&[["0.40", "10"]], &[])).unwrap();
        assert_eq!(bid_only.2.to_string(), "1"); // ask sentinel
        let ask_only = book_to_price(&ev(&[], &[["0.60", "10"]])).unwrap();
        assert_eq!(ask_only.0.to_string(), "0"); // bid sentinel
    }
}


/// The private stream, read from messages captured live on 2026-12-15.
#[cfg(test)]
mod private_stream_tests {
    use super::*;
    use crate::venues::core::Side;
    use rust_decimal_macros::dec;

    fn fill(text: &str) -> FillEvent {
        match read_private_message(text) {
            PrivateMessage::Fill(f) => f,
            other => panic!("expected a fill, got {other:?}"),
        }
    }

    #[test]
    fn a_partial_then_full_fill_reports_the_cumulative_quantity() {
        // A 1-contract buy at the ask that filled as 0.1 then 0.9.
        let part = fill(include_str!("testdata/us_stream_order_partial_fill.json"));
        assert_eq!(part.order_id.0, "EB0G2WGG16T9");
        assert_eq!(part.market.as_str(), "cpc-btc-above-wk-2026-12-18-52000#long");
        assert_eq!(part.side, Side::Buy);
        assert_eq!(part.filled, dec!(0.1));
        assert_eq!(part.price, dec!(0.03));
        assert!(!part.complete);

        let done = fill(include_str!("testdata/us_stream_order_fill.json"));
        assert_eq!(done.filled, dec!(1), "cumulative, not this message's 0.9");
        assert!(done.complete);
    }

    #[test]
    fn a_no_fill_lands_on_the_short_leg_at_the_no_price() {
        // Bought 1 NO for $0.03: the venue reports a YES-book SELL at 0.97.
        let f = fill(include_str!("testdata/us_stream_order_fill_short.json"));
        assert_eq!(f.market.as_str(), "cpc-btc-above-wk-2026-12-18-25000#short");
        assert_eq!(f.side, Side::Buy, "a NO buy is a buy, whatever the YES book calls it");
        assert_eq!(f.price, dec!(0.03));
        assert_eq!(f.filled, dec!(1));
        assert!(f.complete);
    }

    #[test]
    fn the_cancel_that_ends_a_partly_filled_order_completes_it() {
        // Shaped from the capture: an IOC that filled 0.1, its rest canceled.
        let mut v: serde_json::Value = serde_json::from_str(include_str!("testdata/us_stream_order_partial_fill.json")).unwrap();
        let ex = &mut v["orderSubscriptionUpdate"]["execution"];
        ex["type"] = "EXECUTION_TYPE_CANCELED".into();
        ex["lastShares"] = "0.0000".into();
        ex["order"]["state"] = "ORDER_STATE_CANCELED".into();
        ex["order"]["leavesQuantity"] = 0.into();
        let f = fill(&v.to_string());
        assert_eq!((f.filled, f.complete), (dec!(0.1), true));
    }

    #[test]
    fn order_events_that_are_not_fills_are_not_fills() {
        assert!(matches!(read_private_message(include_str!("testdata/us_stream_order_new.json")), PrivateMessage::OrderEvent));
        assert!(matches!(read_private_message(include_str!("testdata/us_stream_order_canceled.json")), PrivateMessage::OrderEvent));
        assert!(matches!(read_private_message(r#"{"requestId":"x","subscriptionType":"SUBSCRIPTION_TYPE_ORDER","orderSubscriptionSnapshot":{"orders":[],"eof":true}}"#), PrivateMessage::Other));
        assert!(matches!(read_private_message("not json"), PrivateMessage::Other));
    }

    #[test]
    fn a_fill_that_cannot_be_read_is_reported_not_dropped() {
        let mut v: serde_json::Value = serde_json::from_str(include_str!("testdata/us_stream_order_fill.json")).unwrap();
        // Unknown intent: the leg and direction cannot be told.
        v["orderSubscriptionUpdate"]["execution"]["order"]["intent"] = "ORDER_INTENT_SOMETHING_NEW".into();
        assert!(matches!(read_private_message(&v.to_string()), PrivateMessage::Unreadable(_)));
        // A missing cumulative quantity fails the order's parse.
        let mut v: serde_json::Value = serde_json::from_str(include_str!("testdata/us_stream_order_fill.json")).unwrap();
        v["orderSubscriptionUpdate"]["execution"]["order"].as_object_mut().unwrap().remove("cumQuantity");
        assert!(matches!(read_private_message(&v.to_string()), PrivateMessage::Unreadable(_)));
    }
}
