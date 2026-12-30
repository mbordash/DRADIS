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
//! [B188] Polymarket Protocol V2: the contracts new crypto and major sports
//! markets use, since between 2026-11-23 and 2026-12-02. Older markets keep
//! theirs, so both are live side by side.
//!
//! What differs is decided from the outcome's id alone, here: the exchange an
//! order is signed for, how the CLOB is asked for a balance, and the contract
//! that pays a winner out. V2 also needs three permissions from the operator's
//! Safe that the older contracts' do not cover. Polymarket's own app asks for
//! them; [`grant`] sends the ones missing, on the operator's word only.
//! <https://docs.polymarket.com/migrate/polymarket-v2/overview>

use std::sync::Mutex;
use std::time::Duration;

use alloy::primitives::{address, Address, FixedBytes, B256, U256};
use alloy::providers::{DynProvider, Provider};
use alloy::sol;
use alloy::sol_types::SolCall;
use polymarket_client_sdk_v2::auth::{state::Authenticated, Normal};
use polymarket_client_sdk_v2::clob::Client;
use polymarket_client_sdk_v2::clob::types::request::BalanceAllowanceRequest;
use polymarket_client_sdk_v2::clob::types::AssetType;
use tracing::{info, warn};

use crate::tasks::collateral_sweep::SWEEP_RUN_LOCK;
use crate::tasks::cleanup::{execute_via_safe_confirmed, AUTO_SETTLE_RUN_LOCK, PUSD_COLLATERAL};
use crate::venues::core::{Approval, WalletApprovals};
use crate::venues::journal::NotApproved;

/// <https://docs.polymarket.com/resources/contracts.md>, each asked on-chain
/// 2026-12-30.
const EXCHANGE_V3: Address = address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
const POSITION_MANAGER: Address = address!("0x006F54F7f9A22e0000CC2AB60031000000ae9fEF");
const ROUTER: Address = address!("0x12121212006e4CD160D18e3f00711DA5c3372600");

const READ_LIMIT: Duration = Duration::from_secs(10);
/// Between two looks at the permissions: they can be revoked elsewhere.
const LOOK_AGAIN: Duration = Duration::from_secs(60);

type Clob = std::sync::Arc<Client<Authenticated<Normal>>>;

sol! {
    #[sol(rpc)]
    interface IPositionManager {
        function balanceOf(address account, uint256 id) external view returns (uint256);
        function isApprovedForAll(address account, address operator) external view returns (bool);
        function setApprovalForAll(address operator, bool approved) external;
        /// What `amount` of a position pays; reverts until it is resolved.
        function getPayout(uint256 positionId, uint256 amount) external view returns (uint256);
    }
    #[sol(rpc)]
    interface IPusd {
        function allowance(address owner, address spender) external view returns (uint256);
        function approve(address spender, uint256 amount) external returns (bool);
    }
    interface IRouter {
        function redeem(bytes31 conditionId, uint256 outcomeIndex, uint256 amount) external;
    }
}

/// Whether an outcome's id is a V2 position. Its layout is
/// `module(8) base(128) arity(16) reserved(64) chain(16) condition(16) outcome(8)`,
/// the reserved bits zero; an older id is a hash, for which that is one chance
/// in 2^64. Matched Gamma's `version` on 5,980 of 5,980 markets, 2026-12-30.
pub fn is_v2(token: U256) -> bool {
    let bits = |at: usize, n: usize| (token >> at) & ((U256::from(1u8) << n) - U256::from(1u8));
    !bits(248, 8).is_zero() && bits(40, 64).is_zero() && bits(0, 8) <= U256::from(1u8)
}

/// The condition of a V2 position: its id without the outcome.
fn condition_of(token: U256) -> FixedBytes<31> {
    FixedBytes::from_slice(&token.to_be_bytes::<32>()[..31])
}

/// The exchange an order on `token` is signed for, and its signing version.
/// `older` is the exchange its neg-risk flag picks on the older contracts.
pub fn exchange_for(token: U256, older: Address) -> (Address, &'static str) {
    if is_v2(token) { (EXCHANGE_V3, "3") } else { (older, "2") }
}

/// The CLOB's balance question for one outcome.
pub fn balance_request(token: U256) -> BalanceAllowanceRequest {
    let mut req = BalanceAllowanceRequest::default();
    // The SDK has no name for it; `Unknown` is sent as it is spelled.
    req.asset_type = if is_v2(token) { AssetType::Unknown("CONDITIONAL-V2".into()) } else { AssetType::Conditional };
    req.token_id = Some(token);
    req
}

// ─── Permissions ─────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Granted { buy: bool, sell: bool, redeem: bool }

impl Granted {
    fn all(self) -> bool { self.buy && self.sell && self.redeem }
}

#[derive(Default)]
struct State {
    /// As last read from the chain.
    granted: Option<Granted>,
    /// The CLOB, which keeps its own copy, has been told all are there.
    told: bool,
    granting: bool,
    error: Option<String>,
}

static STATE: Mutex<State> = Mutex::new(State { granted: None, told: false, granting: false, error: None });

fn state() -> std::sync::MutexGuard<'static, State> { STATE.lock().unwrap_or_else(|p| p.into_inner()) }

/// Refuse a buy that could not be sold or paid out later. Nothing but V2 is
/// ever held up.
pub fn may_buy(token: U256) -> anyhow::Result<()> { allowed(token, state().granted) }

fn allowed(token: U256, granted: Option<Granted>) -> anyhow::Result<()> {
    if !is_v2(token) || granted.is_some_and(Granted::all) { return Ok(()); }
    Err(NotApproved { read: granted.is_some() }.into())
}

async fn read(p: &DynProvider, safe: Address) -> anyhow::Result<Granted> {
    let (pm, pusd) = (IPositionManager::new(POSITION_MANAGER, p), IPusd::new(PUSD_COLLATERAL, p));
    let (sell, redeem, pusd) = (pm.isApprovedForAll(safe, EXCHANGE_V3), pm.isApprovedForAll(safe, ROUTER), pusd.allowance(safe, EXCHANGE_V3));
    let all = async { Ok::<_, alloy::contract::Error>((pusd.call().await?, sell.call().await?, redeem.call().await?)) };
    let (allowance, sell, redeem) = tokio::time::timeout(READ_LIMIT, all).await.map_err(|_| anyhow::anyhow!("the Polygon RPC did not answer in time"))??;
    // Polymarket takes only the maximum since 2026-12-29: with less it refuses
    // the order, whatever its size.
    Ok(Granted { buy: allowance >= U256::MAX >> 1, sell, redeem })
}

async fn look(p: &DynProvider, safe: Address, clob: &Clob) -> anyhow::Result<Granted> {
    let now = read(p, safe).await?;
    let (before, tell) = {
        let mut s = state();
        if now.all() { s.error = None; } else { s.told = false; }
        (s.granted.replace(now), now.all() && !s.told)
    };
    if before != Some(now) {
        if now.all() {
            info!("✅ Polymarket V2 markets: the wallet's permissions are in place");
        } else {
            warn!("⚠️ Polymarket V2 markets: the wallet has not granted what they need (buy: {}, sell: {}, pay out: {}). \
                   Live buys on them wait. Grant it under Setup, Venue, Wallet Permissions, or by trading once in Polymarket's app.", now.buy, now.sell, now.redeem);
        }
    }
    if tell {
        let mut req = BalanceAllowanceRequest::default();
        req.asset_type = AssetType::Collateral;
        match tokio::time::timeout(READ_LIMIT, clob.update_balance_allowance(req)).await {
            Ok(Ok(_)) => state().told = true,
            _ => warn!("Polymarket V2 markets: the CLOB could not be told of the wallet's permissions; trying again in a minute"),
        }
    }
    Ok(now)
}

/// The first look, before anything trades, then one a minute for as long as
/// the engine runs.
pub async fn watch(p: DynProvider, safe: Address, clob: Clob) {
    async fn once(p: &DynProvider, safe: Address, clob: &Clob) {
        // On a failure, what was read before stands.
        if let Err(e) = look(p, safe, clob).await { warn!("Polymarket V2 markets: the wallet's permissions could not be read: {e:#}"); }
    }
    once(&p, safe, &clob).await;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(LOOK_AGAIN).await;
            once(&p, safe, &clob).await;
        }
    });
}

/// For the Control Tower.
pub fn approvals() -> WalletApprovals {
    let s = state();
    let item = |what: &str, on: fn(Granted) -> bool| Approval { what: what.into(), granted: s.granted.map(on) };
    WalletApprovals {
        items: vec![
            item("Buy: the exchange may spend your pUSD", |g| g.buy),
            item("Sell: the exchange may move your shares", |g| g.sell),
            item("Pay out: the router may redeem your winning shares", |g| g.redeem),
        ],
        granting: s.granting,
        error: s.error.clone(),
    }
}

/// Grant what is missing, from the operator's Safe. Answers at once; the
/// transactions run on and [`approvals`] tells how it went.
pub fn grant(p: DynProvider, safe: Address, eoa: Address, clob: Clob) -> anyhow::Result<()> {
    {
        let mut s = state();
        anyhow::ensure!(!s.granting, "already under way");
        (s.granting, s.error) = (true, None);
    }
    tokio::spawn(async move {
        let done = tokio::time::timeout(Duration::from_secs(180), grant_missing(&p, safe, eoa, &clob)).await.unwrap_or_else(|_| Err(anyhow::anyhow!("not finished after three minutes")));
        if let Err(e) = &done { warn!("Polymarket V2 markets: permissions not granted: {e:#}"); }
        let mut s = state();
        (s.granting, s.error) = (false, done.err().map(|e| format!("{e:#}")));
    });
    Ok(())
}

async fn grant_missing(p: &DynProvider, safe: Address, eoa: Address, clob: &Clob) -> anyhow::Result<()> {
    // Not beside a settlement or a sweep: two transactions could take the same
    // nonce.
    let _alone = (AUTO_SETTLE_RUN_LOCK.lock().await, SWEEP_RUN_LOCK.lock().await);
    let has = look(p, safe, clob).await?;
    let operator = |to: Address| (POSITION_MANAGER, IPositionManager::setApprovalForAllCall { operator: to, approved: true }.abi_encode());
    let calls = [
        (has.buy, "buy", (PUSD_COLLATERAL, IPusd::approveCall { spender: EXCHANGE_V3, amount: U256::MAX }.abi_encode())),
        (has.sell, "sell", operator(EXCHANGE_V3)),
        (has.redeem, "pay out", operator(ROUTER)),
    ];
    for (granted, what, (to, data)) in calls {
        if granted { continue; }
        let tx = execute_via_safe_confirmed(p.clone(), safe, eoa, to, data).await.map_err(|e| anyhow::anyhow!("{what}: {e:#}"))?;
        info!("Polymarket V2 markets: permission granted ({what}, tx {tx})");
    }
    anyhow::ensure!(look(p, safe, clob).await?.all(), "sent, but the chain does not show them all yet; DRADIS looks again every minute");
    Ok(())
}

// ─── Paying winners out ──────────────────────────────────────────────────────

/// What became of a resolved condition's shares.
#[derive(Debug, PartialEq)]
pub enum Redeemed {
    /// Paid out, in `Some` transaction where anything was due. `lost`: what
    /// the wallet still holds of the side that pays nothing, for [`clear`].
    Done { tx: Option<B256>, lost: Vec<(U256, U256)> },
    /// Not now, and why.
    NotYet(&'static str),
}

/// Collect what the Safe's `tokens`, sides of one resolved condition, pay.
pub async fn redeem<P: Provider + Clone>(p: P, safe: Address, eoa: Address, tokens: &[U256]) -> anyhow::Result<Redeemed> {
    let pm = IPositionManager::new(POSITION_MANAGER, p.clone());
    let (mut paying, mut lost) = (Vec::new(), Vec::new());
    for t in tokens {
        // The chain's own count: more than the wallet holds would revert.
        let held = tokio::time::timeout(READ_LIMIT, pm.balanceOf(safe, *t).call()).await??;
        if held.is_zero() { continue; }
        match tokio::time::timeout(READ_LIMIT, pm.getPayout(*t, held).call()).await? {
            Ok(pays) if pays.is_zero() => lost.push((*t, held)),
            Ok(_) => paying.push((*t, held)),
            Err(e) if e.as_revert_data().is_some() => return Ok(Redeemed::NotYet("not resolved on-chain yet")),
            Err(e) => return Err(e.into()),
        }
    }
    if !paying.is_empty() && !tokio::time::timeout(READ_LIMIT, pm.isApprovedForAll(safe, ROUTER).call()).await?? {
        return Ok(Redeemed::NotYet("the wallet has not permitted pay-outs: Setup, Venue, Wallet Permissions"));
    }
    let mut tx = None;
    for (t, held) in paying { tx = Some(execute_via_safe_confirmed(p.clone(), safe, eoa, ROUTER, redeem_call(t, held)).await?); }
    Ok(Redeemed::Done { tx, lost })
}

/// Redeem the shares that pay nothing: Polymarket would list them as held for
/// good, and a restart would find them again without their winner. Only after
/// the result is booked, which nothing here may hold up or undo.
pub async fn clear<P: Provider + Clone>(p: P, safe: Address, eoa: Address, lost: Vec<(U256, U256)>) {
    for (t, held) in lost {
        if let Err(e) = execute_via_safe_confirmed(p.clone(), safe, eoa, ROUTER, redeem_call(t, held)).await {
            warn!("Auto-settle: worthless V2 shares of {t} not cleared: {e:#}");
        }
    }
}

fn redeem_call(token: U256, amount: U256) -> Vec<u8> {
    IRouter::redeemCall { conditionId: condition_of(token), outcomeIndex: token & U256::from(0xffu8), amount }.abi_encode()
}

#[cfg(test)]
mod tests {
    use super::*;
    use polymarket_client_sdk_v2::ToQueryParams;

    /// Live ids, 2026-12-30.
    const UP: &str = "707075735877592008774482249466454165761442919294353332168121159173032378368";
    const NEG_RISK_NO: &str = "909804343802975889451868866623548222978166769485987854337268787258794705409";
    const OLDER: &str = "105214133636509196584485504780131400300491465367651269189536706052250947137150";
    fn id(s: &str) -> U256 { U256::from_str_radix(s, 10).unwrap() }

    #[test]
    fn an_id_tells_its_contracts() {
        // The module Polymarket's page does not list yet, and an older id
        // whose first byte is a module's.
        let module4 = U256::from_str_radix("0441742c608f4111664de922c1baada866008000000000000000000000801400", 16).unwrap();
        let hash = U256::from_str_radix("01f4bdc28fd4111664de922c1baada8660f1c2aa54be7711aa09e3cc51801400", 16).unwrap();
        assert!(is_v2(id(UP)) && is_v2(id(NEG_RISK_NO)) && is_v2(module4));
        assert!(!is_v2(id(OLDER)) && !is_v2(hash) && !is_v2(U256::ZERO) && !is_v2(U256::from(1u8)) && !is_v2(U256::from(12345u32)));
        let older = address!("0xE111180000d2663C0091e4f400237545B87B996B");
        assert_eq!(exchange_for(id(UP), older), (EXCHANGE_V3, "3"));
        assert_eq!(exchange_for(id(NEG_RISK_NO), older), (EXCHANGE_V3, "3"));
        assert_eq!(exchange_for(id(OLDER), older), (older, "2"));
    }

    #[test]
    fn a_balance_is_asked_for_on_the_right_ledger() {
        let q = |t: &str| balance_request(id(t)).query_params(None);
        assert_eq!(q(UP), format!("?asset_type=CONDITIONAL-V2&token_id={UP}"));
        assert_eq!(q(OLDER), format!("?asset_type=CONDITIONAL&token_id={OLDER}"));
    }

    /// The call a real holder's wallet accepted in a dry run, 2026-12-30.
    #[test]
    fn a_pay_out_names_the_condition_the_side_and_the_amount() {
        let t = id("596238281879680481969088055017356324169784615927245393440053817308627337216");
        assert_eq!(alloy::hex::encode(redeem_call(t + U256::from(1u8), U256::from(952_156u32))),
            format!("{}{:0<64}{:064x}{:064x}", alloy::hex::encode(IRouter::redeemCall::SELECTOR), "0151757b063434f4eae9b65286056635b9", 1, 952_156));
    }

    #[test]
    fn only_a_v2_buy_waits_for_the_permissions() {
        let (part, all) = (Granted { buy: true, sell: false, redeem: true }, Granted { buy: true, sell: true, redeem: true });
        for (g, ok) in [(None, false), (Some(part), false), (Some(all), true)] {
            assert_eq!(allowed(id(UP), g).is_ok(), ok);
            assert!(allowed(id(OLDER), g).is_ok());
        }
        let (unread, missing) = (allowed(id(UP), None).unwrap_err(), allowed(id(UP), Some(part)).unwrap_err());
        assert!(crate::venues::journal::held_back(&unread) && crate::venues::journal::held_back(&missing));
        assert_ne!(crate::venues::journal::card_reason(&unread), crate::venues::journal::card_reason(&missing));
    }
}
