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

pub mod price;
/// [E139] PEM repair shared by the setup path and the Kalshi signer.
pub mod pem;
pub mod json;
pub mod time;
#[cfg(feature = "intl_clob")]
pub mod balance;
#[cfg(feature = "intl_clob")]
pub mod nonce;
#[cfg(feature = "intl_clob")]
pub mod orders;
#[cfg(feature = "intl_clob")]
pub mod market;
pub mod market_title;
/// [B114] Venue-neutral at-the-money pick on a strike ladder.
pub mod strike_ladder;
pub mod notifications;
pub mod metrics;
pub mod config_helpers;
pub mod db;
pub mod dynamic_config;
pub mod book_tape;
pub mod book_clock;
/// Venue-neutral simulation of resting maker quotes in ghost mode.
pub mod ghost_quotes;
pub mod ghost_settlement;
pub mod helm;
pub mod helm_critique;
pub mod llm_advisor;
pub mod llm_patch;
pub mod llm_policy;
pub mod volatility;
pub mod clob_public;
pub mod sigma_profile;
pub mod watchdog;
pub mod rotation;
pub mod coins;
pub mod logbuf;
pub mod latency;
pub mod machine;
pub mod venue_status;
pub mod viper_status;
pub mod autoscale;
pub mod redact;
pub mod shutdown;
/// Instance migration (E64): retire and back up an instance, or restore a backup.
pub mod migration;

pub use price::*;
pub use json::*;
pub use time::*;
#[cfg(feature = "intl_clob")]
pub use balance::*;
#[cfg(feature = "intl_clob")]
pub use nonce::*;
#[cfg(feature = "intl_clob")]
pub use orders::*;
#[cfg(feature = "intl_clob")]
pub use market::*;
pub use notifications::*;
pub use metrics::*;
pub use config_helpers::*; // Add this line