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

//! The hourly market recorder: GBoost plan B's training store, written live.
//!
//! On Polymarket International the plan-B pipeline backfills the hours the
//! squadron did not fly from the venue's public history (`gboost_planb_train::catch_up`,
//! [B172]); on Kalshi it
//! backfills the hours the squadron did not fly from the venue's public
//! candlesticks (`venues::kalshi::history`); Polymarket US publishes nothing.
//! Whatever the venue, the hours the loop flies are recorded here, from the book
//! it is already streaming: both legs' mids and asks once a minute, and at the
//! close the hour's prints, written as one [`MarketRecord`] in exactly the shape
//! the fetcher writes, into the same directory, under the same window key. A
//! recorded hour carries what a fetched one cannot: the tape, and the book as
//! this instance saw it. The pipeline then fills the outcome from the venue's
//! settlement (`venues::core::resolve_leg`) and trains from the records once
//! there are enough of them.
//!
//! Venue-neutral by construction: it reads a `MarketSnapshot`'s mids and the
//! `Execution::recent_prints` tape, so any venue loop can own one.

use std::collections::HashMap;

use crate::venues::core::{Side, TapePrint};
use crate::vipers::gboost_planb_train::{DataDir, HistPoint, MarketRecord, Print};

/// RFC 3339 for a unix second, as the fetcher writes `window_start`.
fn rfc3339(t: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(t, 0).map(|d| d.to_rfc3339()).unwrap_or_default()
}

/// The `outcomePrices` string Gamma publishes for a resolved market, which
/// `MarketRecord::up_won` reads: `["1","0"]` when the YES/Up leg won.
pub fn outcome_prices(up_won: bool) -> String {
    if up_won { "[\"1\",\"0\"]".to_string() } else { "[\"0\",\"1\"]".to_string() }
}

/// A venue-neutral print in the store's shape: `o` is the leg (0 YES/Up, 1 NO/Down),
/// `side` the taker's.
pub fn print_from_tape(p: &TapePrint) -> Print {
    use rust_decimal::prelude::ToPrimitive;
    Print {
        ts: p.at.timestamp(),
        side: match p.taker_side { Side::Buy => "BUY".to_string(), Side::Sell => "SELL".to_string() },
        o: if p.leg_is_yes { 0 } else { 1 },
        p: p.price.to_f64().unwrap_or(0.0),
        s: p.size.to_f64().unwrap_or(0.0),
    }
}

/// One hourly market being recorded.
#[derive(Debug, Clone)]
pub struct HourlyRecorder {
    w: i64,
    ticker: String,
    tokens: [String; 2],
    strike: Option<f64>,
    hist: [Vec<HistPoint>; 2],
    last_minute: Option<i64>,
    /// [B172] Samples at the last checkpoint write.
    checkpointed: usize,
}

/// [B172] Minutes between checkpoint writes of an hour still being recorded: a
/// SIGTERM (a deploy, `docker stop`) exits without unwinding the patrol, so
/// what was not checkpointed is lost.
pub const CHECKPOINT_EVERY_SAMPLES: usize = 10;

impl HourlyRecorder {
    /// A recorder for the market closing at `close_s` (unix seconds); its window
    /// starts an hour earlier, as the store keys it.
    pub fn new(ticker: &str, yes_token: &str, no_token: &str, close_s: i64, strike: Option<f64>) -> Self {
        Self {
            w: close_s - 3600,
            ticker: ticker.to_string(),
            tokens: [yes_token.to_string(), no_token.to_string()],
            strike,
            hist: [Vec::with_capacity(61), Vec::with_capacity(61)],
            last_minute: None,
            checkpointed: 0,
        }
    }

    /// [B172] Is a checkpoint write due? True once per
    /// [`CHECKPOINT_EVERY_SAMPLES`] new minutes, and it marks the checkpoint taken.
    pub fn checkpoint_due(&mut self) -> bool {
        let due = self.samples() >= self.checkpointed + CHECKPOINT_EVERY_SAMPLES;
        if due { self.checkpointed = self.samples(); }
        due
    }

    pub fn window_start(&self) -> i64 { self.w }
    /// [B172] The leg this recorder samples as YES.
    pub fn yes_token(&self) -> &str { &self.tokens[0] }
    /// [B172] Take the strike once it is known: a market picked up before its
    /// window opened has none until the venue publishes it.
    pub fn note_strike(&mut self, strike: Option<f64>) {
        if self.strike.is_none() { self.strike = strike.filter(|k| k.is_finite() && *k > 0.0); }
    }
    pub fn ticker(&self) -> &str { &self.ticker }
    /// Minutes sampled so far.
    pub fn samples(&self) -> usize { self.hist[0].len() }

    /// Record both legs' mids for the minute containing `now_s`, one sample per
    /// minute: the LATEST tick of the minute, replacing the earlier one, so the
    /// sample at or before a decision minute is the book an instant before it,
    /// which is what a venue's one-minute candle closing at that minute holds
    /// and what the training rows and the live viper then read alike. (The first
    /// tick, kept until 1.9.1, put the sample a minute behind the candles.) A leg
    /// with no two-sided quote contributes nothing that tick (never a zero).
    /// Mids only; a sample from the book itself goes through [`Self::sample_quotes`].
    pub fn sample(&mut self, now_s: i64, mid_yes: Option<f64>, mid_no: Option<f64>) {
        self.sample_point(now_s, mid_yes.map(|m| (m, None)), mid_no.map(|m| (m, None)));
    }

    /// Record both legs' quotes `(bid, ask)` for the minute: the mid as
    /// [`Self::sample`] does, and the ask itself, so the training rows take the
    /// price the book showed rather than the mid plus half a cent.
    pub fn sample_quotes(&mut self, now_s: i64, yes: Option<(f64, f64)>, no: Option<(f64, f64)>) {
        let point = |q: Option<(f64, f64)>| q.filter(|(b, a)| *b > 0.0 && *a < 1.0 && a >= b).map(|(b, a)| ((b + a) / 2.0, Some(a)));
        self.sample_point(now_s, point(yes), point(no));
    }

    fn sample_point(&mut self, now_s: i64, yes: Option<(f64, Option<f64>)>, no: Option<(f64, Option<f64>)>) {
        let minute = now_s.div_euclid(60) * 60;
        let (Some((y, ya)), Some((n, na))) = (yes, no) else { return };
        if !(y > 0.0 && y < 1.0 && n > 0.0 && n < 1.0) { return; }
        if self.last_minute == Some(minute) {
            // The same minute again: the later tick is the sample.
            if let Some(p0) = self.hist[0].last_mut() { *p0 = HistPoint { t: now_s, p: y, a: ya }; }
            if let Some(p1) = self.hist[1].last_mut() { *p1 = HistPoint { t: now_s, p: n, a: na }; }
            return;
        }
        self.hist[0].push(HistPoint { t: now_s, p: y, a: ya });
        self.hist[1].push(HistPoint { t: now_s, p: n, a: na });
        self.last_minute = Some(minute);
    }

    /// The record at the close. The outcome is unknown until the venue settles;
    /// `outcome_prices` stays `None` and the pipeline fills it.
    pub fn finish(self, prints: &[TapePrint]) -> MarketRecord {
        let mut tape: Vec<Print> = prints.iter().map(print_from_tape).collect();
        tape.sort_by_key(|p| p.ts);
        let mut hist = HashMap::new();
        hist.insert("0".to_string(), self.hist[0].clone());
        hist.insert("1".to_string(), self.hist[1].clone());
        MarketRecord {
            slug: self.ticker,
            missing: false,
            window_start: rfc3339(self.w),
            condition_id: None,
            tokens: self.tokens.to_vec(),
            outcome_prices: None,
            closed: Some(true),
            end_date: Some(rfc3339(self.w + 3600)),
            tape,
            hist,
            strike: self.strike,
            recorded_live: true,
            quotes_checked: false,
        }
    }
}

/// Write `rec` under its window key in `dir`, atomically (temp file, then rename).
/// Returns the path written.
pub fn write_record(dir: &DataDir, w: i64, rec: &MarketRecord) -> std::io::Result<std::path::PathBuf> {
    std::fs::create_dir_all(dir.markets())?;
    let path = dir.market(w);
    // Unique per writer: two squadrons finishing the same hour on one tick must
    // not share a temp file ([B172] review).
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp = path.with_extension(format!(
        "json.{}.{}.tmp", std::process::id(), SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    ));
    let json = serde_json::to_string(rec).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    std::fs::write(&tmp, json)?;
    std::fs::rename(&tmp, &path)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vipers::gboost_planb::Bar;
    use crate::vipers::gboost_planb_train::{build_market_rows, Plan};
    use crate::helpers::dynamic_config::DynamicConfig;
    use rust_decimal_macros::dec;

    fn tape_print(at: i64, yes: bool, buy: bool, price: &str) -> TapePrint {
        TapePrint {
            at: chrono::DateTime::<chrono::Utc>::from_timestamp(at, 0).unwrap(),
            taker_side: if buy { Side::Buy } else { Side::Sell },
            leg_is_yes: yes,
            price: price.parse().unwrap(),
            size: dec!(10),
        }
    }

    /// One sample per minute, the latest two-sided tick of it; a one-sided book
    /// or a zero mid is not a sample and does not disturb the one kept.
    #[test]
    fn samples_once_a_minute_and_never_a_zero() {
        let mut r = HourlyRecorder::new("KXBTCD-26OCT1719-T91299.99", "k#yes", "k#no", 7200, Some(91_299.99));
        assert_eq!(r.window_start(), 3600);
        r.sample(3600, None, Some(0.55));          // one-sided: nothing yet
        r.sample(3601, Some(0.45), Some(0.55));    // the minute's first sample
        r.sample(3630, Some(0.46), Some(0.54));    // same minute: the later tick replaces it
        r.sample(3659, Some(0.0), Some(0.54));     // a zero mid is not a price
        r.sample(3661, Some(0.47), Some(0.53));
        assert_eq!(r.samples(), 2);
        let rec = r.finish(&[]);
        assert_eq!(rec.hist["0"].iter().map(|p| p.p).collect::<Vec<_>>(), vec![0.46, 0.47]);
        assert_eq!(rec.hist["1"][0].t, 3630, "the minute's sample is its latest tick");
    }

    /// A sample from the book keeps the ask beside the mid; a one-sided or crossed
    /// quote records nothing that minute.
    #[test]
    fn a_quote_sample_keeps_the_ask() {
        let mut r = HourlyRecorder::new("KXBTCD-T", "k#yes", "k#no", 7200, Some(100.0));
        r.sample_quotes(3601, Some((0.44, 0.46)), Some((0.54, 0.56)));
        r.sample_quotes(3661, Some((0.0, 0.46)), Some((0.54, 0.56)));   // no YES bid
        r.sample_quotes(3721, Some((0.47, 0.49)), Some((0.51, 0.53)));
        let rec = r.finish(&[]);
        assert_eq!(rec.hist["0"].iter().map(|p| (p.p, p.a)).collect::<Vec<_>>(), vec![(0.45, Some(0.46)), (0.48, Some(0.49))]);
        assert_eq!(rec.hist["1"][0].a, Some(0.56));
        assert!(rec.has_quotes());
    }

    /// The record is the fetcher's shape: window key, tokens, a sorted tape with the
    /// store's leg and side encoding, the market's strike, and no outcome yet.
    #[test]
    fn the_record_is_the_fetchers_shape_with_the_outcome_left_open() {
        let r = HourlyRecorder::new("KXBTCD-T", "k#yes", "k#no", 7200, Some(81_500.0));
        let rec = r.finish(&[tape_print(5000, false, false, "0.60"), tape_print(4000, true, true, "0.42")]);
        assert_eq!(rec.slug, "KXBTCD-T");
        assert_eq!(rec.window_start, rfc3339(3600));
        assert_eq!(rec.tokens, vec!["k#yes", "k#no"]);
        assert_eq!(rec.strike, Some(81_500.0));
        assert_eq!(rec.outcome_prices, None, "the venue has not settled yet");
        assert!(rec.up_won().is_none());
        assert_eq!(rec.tape.iter().map(|p| p.ts).collect::<Vec<_>>(), vec![4000, 5000], "sorted by time");
        assert_eq!((rec.tape[0].o, rec.tape[0].side.as_str(), rec.tape[0].p), (0, "BUY", 0.42));
        assert_eq!((rec.tape[1].o, rec.tape[1].side.as_str()), (1, "SELL"));
        assert_eq!(outcome_prices(true), "[\"1\",\"0\"]");
        let mut up = rec.clone(); up.outcome_prices = Some(outcome_prices(true));
        assert_eq!(up.up_won(), Some(true));
        let mut dn = rec.clone(); dn.outcome_prices = Some(outcome_prices(false));
        assert_eq!(dn.up_won(), Some(false));
    }

    /// A venue with no public prints (Polymarket US) records an empty tape; the
    /// rows still build from the mids, where a fetched record with no tape is a
    /// dead market and builds nothing.
    #[test]
    fn a_recorded_hour_without_prints_still_trains() {
        let w = 1_792_000_800i64;
        let mut r = HourlyRecorder::new("btc-up-or-down", "u", "d", w + 3600, None);
        for m in 0..60 { r.sample(w + 60 * m + 1, Some(0.50 + m as f64 * 0.002), Some(0.50 - m as f64 * 0.002)); }
        let mut rec = r.finish(&[]);
        rec.outcome_prices = Some(outcome_prices(true));
        let bars: Vec<Bar> = ((w - 62 * 60)..(w + 3600)).step_by(60)
            .map(|o| { let px = 100.0 + ((o - w) as f64) / 36_000.0; Bar { open_s: o, open: px, high: px + 0.1, low: px - 0.1, close: px + 0.01 } })
            .collect();
        let plan = Plan::from_config(&DynamicConfig::default(), 0.07);
        assert!(!build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan).is_empty(), "recorded mids are enough");
        let mut fetched = rec.clone(); fetched.recorded_live = false;
        assert!(build_market_rows(w, &fetched, &bars, &[], (&[], &[]), &plan).is_empty(), "a fetched market with no prints is dead");
    }

    /// An hour whose book was two-sided for only part of it trains on that part;
    /// a fetched history that sparse would be a dead market and build nothing.
    #[test]
    fn a_sparse_recorded_hour_trains_on_the_minutes_it_has() {
        let w = 1_792_000_800i64;
        let mut r = HourlyRecorder::new("KXBTCD-T", "k#yes", "k#no", w + 3600, Some(100.0));
        for m in 20..32 { r.sample(w + 60 * m + 1, Some(0.50 + m as f64 * 0.002), Some(0.50 - m as f64 * 0.002)); }
        let mut rec = r.finish(&[]);
        rec.outcome_prices = Some(outcome_prices(true));
        let bars: Vec<Bar> = ((w - 62 * 60)..(w + 3600)).step_by(60)
            .map(|o| { let px = 100.0 + ((o - w) as f64) / 36_000.0; Bar { open_s: o, open: px, high: px + 0.1, low: px - 0.1, close: px + 0.01 } })
            .collect();
        let plan = Plan::from_config(&DynamicConfig::default(), 0.07);
        let rows = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan);
        assert!(!rows.is_empty(), "the two-sided minutes train");
        assert!(rows.iter().all(|row| (21..=35).contains(&row.k)), "only minutes with a fresh mid: {:?}", rows.iter().map(|r| r.k).collect::<Vec<_>>());
        let mut fetched = rec.clone(); fetched.recorded_live = false;
        assert!(build_market_rows(w, &fetched, &bars, &[], (&[], &[]), &plan).is_empty());
    }

    /// A full hour recorded live, settled, trains: the row builder accepts the
    /// record exactly as it accepts a fetched one, and uses the market's strike.
    #[test]
    fn a_recorded_hour_builds_training_rows() {
        let w = 1_792_000_800i64; // on the hour
        let mut r = HourlyRecorder::new("KXBTCD-T", "k#yes", "k#no", w + 3600, Some(100.0));
        let mut prints = Vec::new();
        for m in 0..60 {
            let t = w + 60 * m;
            r.sample(t + 1, Some(0.50 + m as f64 * 0.002), Some(0.50 - m as f64 * 0.002));
            prints.push(tape_print(t + 20, true, true, "0.52"));
            prints.push(tape_print(t + 40, false, true, "0.49"));
        }
        let mut rec = r.finish(&prints);
        rec.outcome_prices = Some(outcome_prices(true));
        // Bars from an hour before the window through its end, flat at 100 with a drift.
        let bars: Vec<Bar> = ((w - 62 * 60)..(w + 3600)).step_by(60)
            .map(|o| { let px = 100.0 + ((o - w) as f64) / 36_000.0; Bar { open_s: o, open: px, high: px + 0.1, low: px - 0.1, close: px + 0.01 } })
            .collect();
        let plan = Plan::from_config(&DynamicConfig::default(), 0.07);
        let rows = build_market_rows(w, &rec, &bars, &[], (&[], &[]), &plan);
        assert!(!rows.is_empty(), "a recorded hour must train like a fetched one");
        assert!(rows.iter().all(|row| row.w == w));
    }

    /// The record lands under the store's window key and survives a round trip.
    #[test]
    fn the_record_is_written_under_the_window_key() {
        let dir = DataDir::at(std::env::temp_dir().join(format!("dradis-record-{}", std::process::id())));
        let _ = std::fs::remove_dir_all(&dir.root);
        let rec = HourlyRecorder::new("KXBTCD-T", "k#yes", "k#no", 7200, None).finish(&[]);
        let path = write_record(&dir, 3600, &rec).unwrap();
        assert_eq!(path, dir.market(3600));
        let back: MarketRecord = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(back.slug, "KXBTCD-T");
        let _ = std::fs::remove_dir_all(&dir.root);
    }
}
