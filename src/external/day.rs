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
//! [E148] What the caller made or lost today, for the vipers' daily loss limit.
//!
//! The limit never stops the caller. The caller's loss for the ET day counts
//! toward it, so the vipers stop entering; the caller's profit does not widen
//! it. Read every tick by every squadron, so it is kept in memory.

use std::sync::Mutex;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use sqlx::SqlitePool;

#[derive(Clone, Copy)]
struct Figures {
    day: NaiveDate,
    live: Decimal,
    ghost: Decimal,
    /// Realized with real money since this process started, whatever the day.
    since_start: Decimal,
}

static FIGURES: Mutex<Option<Figures>> = Mutex::new(None);

fn et_day(at: DateTime<Utc>) -> NaiveDate { at.with_timezone(&chrono_tz::US::Eastern).date_naive() }

impl Figures {
    fn new(day: NaiveDate) -> Self { Self { day, live: Decimal::ZERO, ghost: Decimal::ZERO, since_start: Decimal::ZERO } }

    fn on(&mut self, day: NaiveDate) {
        if self.day != day { *self = Self { since_start: self.since_start, ..Self::new(day) }; }
    }

    fn add(&mut self, day: NaiveDate, pnl: Decimal, ghost: bool) {
        self.on(day);
        if ghost { self.ghost += pnl } else { self.live += pnl; self.since_start += pnl }
    }

    fn loss(&self, day: NaiveDate, ghost: bool) -> Decimal {
        if self.day != day { return Decimal::ZERO; }
        if ghost { self.ghost } else { self.live }.min(Decimal::ZERO)
    }
}

/// Read what was booked today before this start.
pub(super) async fn load(pool: &SqlitePool) -> Result<(), sqlx::Error> {
    let now = Utc::now();
    let midnight = crate::vipers::et_midnight_before(now);
    let live = super::store::realized_since(pool, midnight, false).await?;
    let ghost = super::store::realized_since(pool, midnight, true).await?;
    *FIGURES.lock().unwrap_or_else(|p| p.into_inner()) = Some(Figures { live, ghost, ..Figures::new(et_day(now)) });
    Ok(())
}

/// The caller closed something for `pnl`.
pub(super) fn booked(pnl: Decimal, ghost: bool) {
    let day = et_day(Utc::now());
    FIGURES.lock().unwrap_or_else(|p| p.into_inner()).get_or_insert_with(|| Figures::new(day)).add(day, pnl, ghost);
}

/// The caller's net loss today, zero or below.
pub fn loss_today(ghost: bool) -> Decimal {
    FIGURES.lock().unwrap_or_else(|p| p.into_inner()).as_ref().map_or(Decimal::ZERO, |f| f.loss(et_day(Utc::now()), ghost))
}

/// Realized with real money since the engine started. The account's own
/// figure contains it; the vipers' must not.
pub fn realized_since_start() -> Decimal {
    FIGURES.lock().unwrap_or_else(|p| p.into_inner()).as_ref().map_or(Decimal::ZERO, |f| f.since_start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn a_loss_counts_for_its_day_and_a_profit_never_does() {
        let d = |n| NaiveDate::from_ymd_opt(2026, 12, n).unwrap();
        let mut f = Figures::new(d(30));
        f.add(d(30), dec!(5), false);
        assert_eq!(f.loss(d(30), false), Decimal::ZERO);
        f.add(d(30), dec!(-12), false);
        f.add(d(30), dec!(-3), true);
        assert_eq!((f.loss(d(30), false), f.loss(d(30), true)), (dec!(-7), dec!(-3)));
        assert_eq!(f.loss(d(31), false), Decimal::ZERO, "a new day");
        f.add(d(31), dec!(-1), false);
        assert_eq!((f.loss(d(31), false), f.loss(d(31), true), f.since_start), (dec!(-1), Decimal::ZERO, dec!(-8)));
    }
}
