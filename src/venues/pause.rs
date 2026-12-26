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

//! [B166] The pause after an order, kept per viper.
//!
//! After an order acts, the viper that sent it opens nothing new for a while,
//! so it does not chase a fleeting book before its fill is known. The pause used
//! to hold the whole squadron: a script's order made the Closing Sniper wait
//! 30 s, by which time the price had often left its band. Exits and cancels are
//! never held.
//!
//! A basket still holds everyone: its legs go out one at a time over several
//! seconds, and another viper spending the balance between two of them would
//! leave it half bought.

use std::collections::HashMap;
use std::time::Duration;
// The clock the trade loops keep.
use tokio::time::Instant;

#[derive(Default)]
pub struct ActionPause {
    /// When each viper last acted, and until when it waits.
    until: HashMap<String, (Instant, Instant)>,
    everyone: Option<Instant>,
}

impl ActionPause {
    /// `strategy` has just acted.
    pub fn start(&mut self, strategy: &str, secs: u64) {
        let now = Instant::now();
        self.until.insert(strategy.to_string(), (now, now + Duration::from_secs(secs)));
    }

    /// A basket has been sent: nobody opens anything while its legs go out.
    pub fn start_all(&mut self, secs: u64) {
        self.everyone = Some(Instant::now() + Duration::from_secs(secs));
    }

    /// Is `strategy` waiting, on the tick that began at `tick`? An order sent
    /// within the same tick does not count for its own viper: a viper that sells
    /// one market and buys another at once has decided both together.
    pub fn holds(&self, strategy: &str, tick: Instant) -> bool {
        self.until.get(strategy).is_some_and(|(at, until)| *at < tick && tick < *until)
            || self.everyone.is_some_and(|until| Instant::now() < until)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_vipers_order_holds_that_viper_alone() {
        let mut p = ActionPause::default();
        let tick = Instant::now();
        p.start("Script:closing", 30);
        assert!(!p.holds("Script:closing", tick), "an exit and an entry decided together both go");
        let next = Instant::now() + Duration::from_millis(500);
        assert!(p.holds("Script:closing", next));
        assert!(!p.holds("SniperStrategy", next), "another viper's order is not its own");
        assert!(!p.holds("Script:closing", next + Duration::from_secs(31)), "the pause ends");
        p.start_all(30);
        assert!(p.holds("SniperStrategy", next), "a basket's legs are still going out");
    }
}
