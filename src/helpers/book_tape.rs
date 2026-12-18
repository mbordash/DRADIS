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

//! [E130] Book tape: every top-of-book change and oracle tick, stamped when the
//! feed message arrives, written to `logs/tape/YYYY-MM-DD.csv.gz` (UTC days).
//!
//! Why it exists: the lead-lag questions (does a BTC 15-minute book move before
//! the ETH one; how far does the venue book trail spot) are about sub-second
//! timing, and nothing else in the engine records it. The heartbeat lines are
//! every 30 s, and the Kalshi snapshot a viper reads is stamped at the 50 ms
//! tick, not when the book changed. So the tape is written at the feed
//! handlers: the Kalshi and Polymarket US WebSocket readers, the Polymarket
//! International book task, and the price raptor's oracle publish.
//!
//! Off by default (`book_tape_enabled`, instance-wide). When off, every
//! `record_*` call is one config read and a return.
//!
//! # Format
//!
//! ```text
//! ts_ms,venue,src,kind,market,a,b,c,d
//! 1766013600000,kalshi,0,gap,*,start,,,
//! 1766013600100,kalshi,3,gap,KXBTC15M-26DEC171900-00,connect,,,
//! 1766013600123,kalshi,3,book,KXBTC15M-26DEC171900-00,0.47,120,0.49,85
//! 1766013600131,kalshi,0,oracle,BTC,87123.45,,,
//! ```
//!
//! - `src` is the feed connection that wrote the row. Two squadrons can stream
//!   the same market on their own connections; each feed is deduplicated on its
//!   own and stamped with its own id, so an analysis picks one source per market
//!   instead of reading two interleaved feeds as a book that flips back and
//!   forth. A reconnect is a new `src`.
//! - `book`: one side of one market as the venue lists it, `a..d` = bid,
//!   bid size, ask, ask size. The YES side on Kalshi and Polymarket US (NO is
//!   its mirror); each outcome token on Polymarket International (see `meta`).
//!   A missing side is bid 0 / ask 1 with size 0, the engine's sentinels.
//! - `oracle`: the published oracle level per asset (`src` 0), `a` = level.
//!   The price raptor reads Binance's ticker stream, which pushes about once a
//!   second, so oracle rows are roughly 1 Hz with up to a second of staleness:
//!   fine for book-vs-book timing, coarse for spot-vs-book.
//! - `gap`: the tape is not continuous here, `a` = reason. Every book before a
//!   gap is stale; rebuild state from the rows after it.
//!   - `start`: recording began (engine start, or the switch turned on).
//!   - `connect`: a feed (re)connected for `market`; its first `book` row
//!     after this is a fresh snapshot, not a move.
//!   - `dropped`: rows were lost to a full queue (market `*`).
//!   - `disk_cap`: recording resumed after the size cap paused it.
//! - `meta`: what a feed is, `a` = its role (`hourly`, `maker`, `ultra`, or the
//!   venue's name). On Polymarket International `market` is a token id.
//!
//! The file is a series of gzip members, one per flush (about every 15 s).
//! `zcat` and Python's `gzip` read a multi-member file as one stream, a member
//! is written whole or rolled back, and a crash loses at most one flush.
//!
//! Writing never blocks a feed: rows go through a bounded queue to a plain OS
//! thread; when the queue is full the row is dropped and counted, never waited
//! for. The folder is capped at [`MAX_TAPE_BYTES`] because it shares the
//! volume with the trading databases.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use tracing::{info, warn};

/// Rows the queue holds before new ones are dropped (about 6 MB).
const QUEUE_CAP: usize = 65_536;
/// How often buffered rows become a gzip member on disk.
const FLUSH_SECS: u64 = 15;
/// A buffer this large is flushed early.
const FLUSH_BYTES: usize = 4 * 1024 * 1024;
/// At most one oracle row per asset in this many milliseconds.
pub const ORACLE_MIN_GAP_MS: i64 = 100;
/// The tape folder's size limit. Past it recording pauses (rows are counted as
/// dropped) until retention frees room; the trading databases share the disk.
pub const MAX_TAPE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Header written at the top of each new day file.
const HEADER: &str = "ts_ms,venue,src,kind,market,a,b,c,d\n";

/// One side's top of book.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Top {
    pub bid: Decimal,
    pub bid_sz: Decimal,
    pub ask: Decimal,
    pub ask_sz: Decimal,
}

impl Top {
    /// From optional (price, size) touches, with the engine's sentinels for an
    /// empty side: no bid is 0 with size 0, no ask is 1 with size 0.
    pub fn from_touches(bid: Option<(Decimal, Decimal)>, ask: Option<(Decimal, Decimal)>) -> Self {
        let (bid, bid_sz) = bid.unwrap_or((Decimal::ZERO, Decimal::ZERO));
        let (ask, ask_sz) = ask.unwrap_or((Decimal::ONE, Decimal::ZERO));
        Top { bid, bid_sz, ask, ask_sz }
    }
}

/// What the tape has done since the engine started, for `/api/status`.
#[derive(Debug, Clone, Default, Serialize)]
pub struct TapeStats {
    pub enabled: bool,
    pub retention_days: u32,
    /// Rows accepted into the queue.
    pub queued: u64,
    /// Rows written to disk.
    pub written: u64,
    /// Rows lost: queue full, or recording paused at the size cap.
    pub dropped: u64,
    /// Rows the writer could not put on disk (an I/O error).
    pub write_errors: u64,
    /// Book markets seen today (each feed's market once), so a missing
    /// 15-minute market is visible before trusting a day's tape.
    pub markets_today: usize,
    /// Set while recording is paused at [`MAX_TAPE_BYTES`].
    pub paused_reason: Option<String>,
    /// Day files on disk and their total size.
    pub files: u64,
    pub bytes: u64,
}

enum Row {
    Book { ts_ms: i64, src: u32, market: String, top: Top },
    Oracle { ts_ms: i64, asset: String, level: Decimal },
    /// `gap` and `meta`: a market (or `*`) and one word.
    Note { ts_ms: i64, src: u32, kind: &'static str, market: String, word: String },
}

impl Row {
    fn ts_ms(&self) -> i64 {
        match self {
            Row::Book { ts_ms, .. } | Row::Oracle { ts_ms, .. } | Row::Note { ts_ms, .. } => *ts_ms,
        }
    }

    fn write_csv(&self, venue: &str, out: &mut String) {
        use std::fmt::Write as _;
        let _ = match self {
            Row::Book { ts_ms, src, market, top } => writeln!(
                out, "{ts_ms},{venue},{src},book,{market},{},{},{},{}",
                top.bid.normalize(), top.bid_sz.normalize(), top.ask.normalize(), top.ask_sz.normalize(),
            ),
            Row::Oracle { ts_ms, asset, level } => writeln!(
                out, "{ts_ms},{venue},0,oracle,{asset},{},,,", level.normalize(),
            ),
            Row::Note { ts_ms, src, kind, market, word } => writeln!(
                out, "{ts_ms},{venue},{src},{kind},{market},{word},,,",
            ),
        };
    }
}

static NEXT_FEED: AtomicU32 = AtomicU32::new(1);
static WAS_ON: AtomicBool = AtomicBool::new(false);
static QUEUED: AtomicU64 = AtomicU64::new(0);
static WRITTEN: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);
static WRITE_ERRORS: AtomicU64 = AtomicU64::new(0);
static PAUSED: Mutex<Option<String>> = Mutex::new(None);
static SENDER: OnceLock<Option<SyncSender<Row>>> = OnceLock::new();

/// Last value recorded per feed and market, so an unchanged book or level is
/// not written again. Cleared at each UTC day, which also makes every day file
/// open with the full state of every market it covers.
#[derive(Default)]
struct Seen {
    day: Option<NaiveDate>,
    books: HashMap<u32, HashMap<String, Top>>,
    oracles: HashMap<String, (i64, Decimal)>,
}

impl Seen {
    /// Move to `day` if it is later than the current one. Only forward: feeds
    /// stamping either side of midnight must not flip the day back and forth.
    fn roll_day(&mut self, day: NaiveDate) {
        if self.day.is_none_or(|d| day > d) {
            self.day = Some(day);
            self.books.clear();
            self.oracles.clear();
        }
    }

    /// Note `top` for `market` on feed `src`; true when it differs from the
    /// last row written for them (so a row should be written).
    fn book_changed(&mut self, src: u32, market: &str, top: Top) -> bool {
        let feed = self.books.entry(src).or_default();
        match feed.get_mut(market) {
            Some(last) if *last == top => false,
            Some(last) => { *last = top; true }
            None => { feed.insert(market.to_string(), top); true }
        }
    }

    /// Note `level` for `asset` at `ts_ms`; true when a row should be written:
    /// the level changed and the last row is at least the throttle old.
    fn oracle_changed(&mut self, asset: &str, ts_ms: i64, level: Decimal) -> bool {
        match self.oracles.get_mut(asset) {
            Some((last_ms, last_level)) => {
                if *last_level == level || ts_ms - *last_ms < ORACLE_MIN_GAP_MS {
                    return false;
                }
                *last_ms = ts_ms;
                *last_level = level;
                true
            }
            None => { self.oracles.insert(asset.to_string(), (ts_ms, level)); true }
        }
    }

    /// Forget a row that never reached the file, so the next message for it
    /// is written again instead of being taken as unchanged.
    fn forget_book(&mut self, src: u32, market: &str) {
        if let Some(feed) = self.books.get_mut(&src) {
            feed.remove(market);
        }
    }

    fn markets(&self) -> usize {
        self.books.values().map(HashMap::len).sum()
    }
}

static SEEN: OnceLock<Mutex<Seen>> = OnceLock::new();

fn seen() -> std::sync::MutexGuard<'static, Seen> {
    let m = SEEN.get_or_init(|| Mutex::new(Seen::default()));
    match m.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// The tape folder, under the engine's working directory like every database.
pub fn tape_dir() -> PathBuf {
    Path::new("logs").join("tape")
}

/// Is the tape on? On the off-to-on edge (including the first time) the
/// dedupe state is cleared and a `start` gap is written, so nothing carried
/// over from before the switch reads as continuous.
fn gate(received: DateTime<Utc>) -> bool {
    if !crate::helpers::dynamic_config::book_tape_enabled() {
        WAS_ON.store(false, Ordering::Relaxed);
        return false;
    }
    if !WAS_ON.swap(true, Ordering::Relaxed) {
        *seen() = Seen::default();
        send(Row::Note { ts_ms: received.timestamp_millis(), src: 0, kind: "gap", market: "*".into(), word: "start".into() });
    }
    true
}

/// A fresh id for one feed connection. Call once per (re)connect.
pub fn new_feed() -> u32 {
    NEXT_FEED.fetch_add(1, Ordering::Relaxed)
}

/// A feed (re)connected: write a `connect` gap for each of its markets and a
/// `meta` row naming its role, so the snapshot that follows is not read as a
/// move. Cheap when the tape is off.
pub fn feed_started(src: u32, markets: &[&str], role: &str) {
    let received = Utc::now();
    if !gate(received) {
        return;
    }
    let ts_ms = received.timestamp_millis();
    for m in markets {
        send(Row::Note { ts_ms, src, kind: "gap", market: m.to_string(), word: "connect".into() });
        send(Row::Note { ts_ms, src, kind: "meta", market: m.to_string(), word: role.to_string() });
    }
}

/// Record one side's top of book on feed `src`, as received at `received`.
/// A no-op when the tape is off or the top is unchanged for this feed.
pub fn record_book(src: u32, market: &str, received: DateTime<Utc>, top: Top) {
    if !gate(received) {
        return;
    }
    {
        let mut s = seen();
        s.roll_day(received.date_naive());
        if !s.book_changed(src, market, top) {
            return;
        }
    }
    if !send(Row::Book { ts_ms: received.timestamp_millis(), src, market: market.to_string(), top }) {
        seen().forget_book(src, market);
    }
}

/// Record the oracle level for `asset`, as published at `received`. A no-op
/// when the tape is off, the level is zero (the "not connected" value) or
/// unchanged, or the last row for `asset` is under [`ORACLE_MIN_GAP_MS`] old.
pub fn record_oracle(asset: &str, received: DateTime<Utc>, level: Decimal) {
    if level <= Decimal::ZERO || !gate(received) {
        return;
    }
    let ts_ms = received.timestamp_millis();
    {
        let mut s = seen();
        s.roll_day(received.date_naive());
        if !s.oracle_changed(asset, ts_ms, level) {
            return;
        }
    }
    if !send(Row::Oracle { ts_ms, asset: asset.to_string(), level }) {
        seen().oracles.remove(asset);
    }
}

/// Queue a row; false when it was dropped.
fn send(row: Row) -> bool {
    let sender = SENDER.get_or_init(start_writer);
    let Some(tx) = sender else { return false };
    match tx.try_send(row) {
        Ok(()) => { QUEUED.fetch_add(1, Ordering::Relaxed); true }
        Err(TrySendError::Full(_)) => {
            // Counted, and said once per thousand so a stuck disk is visible
            // without a line per dropped row. The writer marks the gap.
            let n = DROPPED.fetch_add(1, Ordering::Relaxed) + 1;
            if n == 1 || n.is_multiple_of(1000) {
                warn!("⚠️ Book tape: queue full, {n} row(s) dropped so far (disk slow or stuck?)");
            }
            false
        }
        Err(TrySendError::Disconnected(_)) => { DROPPED.fetch_add(1, Ordering::Relaxed); false }
    }
}

fn start_writer() -> Option<SyncSender<Row>> {
    let (tx, rx) = mpsc::sync_channel::<Row>(QUEUE_CAP);
    let dir = tape_dir();
    match std::thread::Builder::new()
        .name("book-tape".into())
        .spawn(move || writer_loop(rx, dir, crate::venues::venue_name()))
    {
        Ok(_) => {
            info!("📼 Book tape on: writing top-of-book changes to {}", tape_dir().display());
            Some(tx)
        }
        Err(e) => {
            warn!("⚠️ Book tape: could not start the writer thread: {e}; nothing will be recorded");
            None
        }
    }
}

fn set_paused(reason: Option<String>) {
    match PAUSED.lock() {
        Ok(mut g) => *g = reason,
        Err(p) => *p.into_inner() = reason,
    }
}

/// The writer's own state, apart from the channel and the clock, so the
/// buffering, gap and cap rules can be tested without a thread.
struct Writer {
    dir: PathBuf,
    venue: &'static str,
    cap: u64,
    buf: String,
    buf_day: Option<NaiveDate>,
    buf_rows: u64,
    /// The folder's size, kept current by flushes and prunes.
    dir_bytes: u64,
    /// `DROPPED` as of the last gap row, so the next row after a loss is
    /// preceded by a `dropped` gap.
    dropped_seen: u64,
    paused: bool,
    pruned_for: Option<NaiveDate>,
}

impl Writer {
    fn new(dir: PathBuf, venue: &'static str, cap: u64) -> Self {
        let dir_bytes = folder_bytes(&dir);
        Writer {
            dir, venue, cap, buf: String::new(), buf_day: None, buf_rows: 0, dir_bytes,
            dropped_seen: 0, paused: false, pruned_for: None,
        }
    }

    fn day_of(ts_ms: i64) -> NaiveDate {
        DateTime::<Utc>::from_timestamp_millis(ts_ms)
            .map(|t| t.date_naive())
            .unwrap_or_else(|| Utc::now().date_naive())
    }

    fn prune_for(&mut self, day: NaiveDate, retention_days: u32) {
        if self.pruned_for != Some(day) {
            self.pruned_for = Some(day);
            prune(&self.dir, day, retention_days);
            self.dir_bytes = folder_bytes(&self.dir);
        }
    }

    /// Take one row: mark any loss since the last row, buffer it, and flush the
    /// previous day's rows first when the day changes.
    fn take(&mut self, row: Row, dropped_now: u64, retention_days: u32) {
        let day = Self::day_of(row.ts_ms());
        if self.buf_day.is_some_and(|d| day > d) {
            self.flush();
        }
        if self.buf_day.is_none_or(|d| day > d) {
            self.buf_day = Some(day);
        }
        self.prune_for(day, retention_days);
        if dropped_now > self.dropped_seen {
            self.dropped_seen = dropped_now;
            Row::Note { ts_ms: row.ts_ms(), src: 0, kind: "gap", market: "*".into(), word: "dropped".into() }
                .write_csv(self.venue, &mut self.buf);
            self.buf_rows += 1;
        }
        row.write_csv(self.venue, &mut self.buf);
        self.buf_rows += 1;
    }

    /// Append the buffer to its day file as one gzip member, unless the folder
    /// is at the cap (then the rows are dropped and recording pauses).
    fn flush(&mut self) {
        let Some(day) = self.buf_day else { return };
        if self.buf.is_empty() {
            return;
        }
        let rows = std::mem::take(&mut self.buf_rows);
        if self.dir_bytes >= self.cap {
            if !self.paused {
                self.paused = true;
                let why = format!("tape folder at its {} MB cap", self.cap / (1024 * 1024));
                warn!("⚠️ Book tape paused: {why}; rows are dropped until retention frees room");
                set_paused(Some(why));
            }
            DROPPED.fetch_add(rows, Ordering::Relaxed);
            self.buf.clear();
            return;
        }
        if self.paused {
            // Room again: say so in the file before the rows that follow.
            self.paused = false;
            set_paused(None);
            let ts = self.buf.split(',').next().and_then(|t| t.parse::<i64>().ok()).unwrap_or(0);
            let mut head = String::new();
            Row::Note { ts_ms: ts, src: 0, kind: "gap", market: "*".into(), word: "disk_cap".into() }
                .write_csv(self.venue, &mut head);
            self.buf.insert_str(0, &head);
        }
        match append_member(&self.dir, day, &self.buf) {
            Ok(n) => {
                self.dir_bytes += n;
                WRITTEN.fetch_add(rows, Ordering::Relaxed);
            }
            Err(e) => {
                let total = WRITE_ERRORS.fetch_add(rows, Ordering::Relaxed) + rows;
                warn!("⚠️ Book tape: could not write {rows} row(s) to {}: {e} ({total} lost so far)", day_file(&self.dir, day).display());
            }
        }
        self.buf.clear();
    }
}

fn writer_loop(rx: Receiver<Row>, dir: PathBuf, venue: &'static str) {
    let mut w = Writer::new(dir, venue, MAX_TAPE_BYTES);
    // Retention applies at start too, not only when a new day begins.
    w.prune_for(Utc::now().date_naive(), crate::helpers::dynamic_config::book_tape_retention_days());
    let mut last_flush = Instant::now();
    loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(row) => w.take(
                row,
                DROPPED.load(Ordering::Relaxed),
                crate::helpers::dynamic_config::book_tape_retention_days(),
            ),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => { w.flush(); return; }
        }
        if w.buf.len() >= FLUSH_BYTES || (!w.buf.is_empty() && last_flush.elapsed() >= Duration::from_secs(FLUSH_SECS)) {
            w.flush();
            last_flush = Instant::now();
        }
    }
}

fn day_file(dir: &Path, day: NaiveDate) -> PathBuf {
    dir.join(format!("{}.csv.gz", day.format("%Y-%m-%d")))
}

fn folder_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .map(|it| it.flatten()
            .filter(|e| e.file_name().to_string_lossy().ends_with(".csv.gz"))
            .map(|e| e.metadata().map(|m| m.len()).unwrap_or(0))
            .sum())
        .unwrap_or(0)
}

/// Compress `body` (with the header if the file is new) into one gzip member
/// and append it in a single write. On failure the file is cut back to its
/// previous length, so a torn member never hides the rest of the day.
/// Returns the bytes appended.
fn append_member(dir: &Path, day: NaiveDate, body: &str) -> std::io::Result<u64> {
    fs::create_dir_all(dir)?;
    let path = day_file(dir, day);
    let prev_len = fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    if prev_len == 0 {
        gz.write_all(HEADER.as_bytes())?;
    }
    gz.write_all(body.as_bytes())?;
    let member = gz.finish()?;
    let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
    let written = file.write_all(&member).and_then(|_| file.sync_data());
    if let Err(e) = written {
        let _ = file.set_len(prev_len);
        return Err(e);
    }
    Ok(member.len() as u64)
}

/// Delete day files older than `retention_days` before `today`. 0 keeps all.
fn prune(dir: &Path, today: NaiveDate, retention_days: u32) {
    if retention_days == 0 {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(stem) = name.strip_suffix(".csv.gz") else { continue };
        let Ok(day) = NaiveDate::parse_from_str(stem, "%Y-%m-%d") else { continue };
        if (today - day).num_days() >= i64::from(retention_days) {
            match fs::remove_file(entry.path()) {
                Ok(()) => info!("📼 Book tape: removed {name} (older than {retention_days} days)"),
                Err(e) => warn!("⚠️ Book tape: could not remove {name}: {e}"),
            }
        }
    }
}

/// Counters and disk use, for `/api/status`.
pub fn stats() -> TapeStats {
    let dir = tape_dir();
    let files = fs::read_dir(&dir)
        .map(|it| it.flatten().filter(|e| e.file_name().to_string_lossy().ends_with(".csv.gz")).count() as u64)
        .unwrap_or(0);
    TapeStats {
        enabled: crate::helpers::dynamic_config::book_tape_enabled(),
        retention_days: crate::helpers::dynamic_config::book_tape_retention_days(),
        queued: QUEUED.load(Ordering::Relaxed),
        written: WRITTEN.load(Ordering::Relaxed),
        dropped: DROPPED.load(Ordering::Relaxed),
        write_errors: WRITE_ERRORS.load(Ordering::Relaxed),
        markets_today: seen().markets(),
        paused_reason: PAUSED.lock().map(|g| g.clone()).unwrap_or(None),
        files,
        bytes: folder_bytes(&dir),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;
    use std::io::Read;

    fn read_all(path: &Path) -> String {
        let mut s = String::new();
        flate2::read::MultiGzDecoder::new(fs::File::open(path).unwrap()).read_to_string(&mut s).unwrap();
        s
    }

    fn tmp(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("dradis-tape-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    fn top(bid: Decimal) -> Top {
        Top { bid, bid_sz: dec!(1), ask: dec!(0.5), ask_sz: dec!(1) }
    }

    fn day(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, d).unwrap()
    }

    #[test]
    fn an_empty_side_takes_the_engines_sentinels() {
        let t = Top::from_touches(None, Some((dec!(0.49), dec!(10))));
        assert_eq!((t.bid, t.bid_sz, t.ask, t.ask_sz), (dec!(0), dec!(0), dec!(0.49), dec!(10)));
        let t = Top::from_touches(Some((dec!(0.47), dec!(5))), None);
        assert_eq!((t.ask, t.ask_sz), (dec!(1), dec!(0)));
    }

    #[test]
    fn rows_print_as_the_documented_csv() {
        let mut s = String::new();
        Row::Book { ts_ms: 1, src: 3, market: "M".into(), top: Top { bid: dec!(0.470), bid_sz: dec!(120), ask: dec!(0.49), ask_sz: dec!(85.00) } }
            .write_csv("kalshi", &mut s);
        Row::Oracle { ts_ms: 2, asset: "BTC".into(), level: dec!(87123.450) }.write_csv("kalshi", &mut s);
        Row::Note { ts_ms: 3, src: 3, kind: "gap", market: "M".into(), word: "connect".into() }.write_csv("kalshi", &mut s);
        assert_eq!(s, "1,kalshi,3,book,M,0.47,120,0.49,85\n2,kalshi,0,oracle,BTC,87123.45,,,\n3,kalshi,3,gap,M,connect,,,\n");
    }

    #[test]
    fn each_feed_is_deduplicated_on_its_own() {
        // Two feeds on one market: a lagging copy of the same changes must not
        // be suppressed into, or interleaved with, the other feed's history.
        let mut s = Seen::default();
        assert!(s.book_changed(1, "M", top(dec!(0.40))));
        assert!(s.book_changed(1, "M", top(dec!(0.42))));
        assert!(!s.book_changed(1, "M", top(dec!(0.42))));
        assert!(s.book_changed(2, "M", top(dec!(0.40))));
        assert!(s.book_changed(2, "M", top(dec!(0.42))));
        assert!(!s.book_changed(2, "M", top(dec!(0.42))));
        assert_eq!(s.markets(), 2);
        s.forget_book(1, "M");
        assert!(s.book_changed(1, "M", top(dec!(0.42))), "a dropped row is written again");
    }

    #[test]
    fn oracle_rows_are_throttled_and_written_only_on_change() {
        let mut s = Seen::default();
        assert!(s.oracle_changed("BTC", 0, dec!(100)));
        assert!(!s.oracle_changed("BTC", 50, dec!(101)), "inside the throttle");
        assert!(!s.oracle_changed("BTC", 200, dec!(100)), "unchanged");
        assert!(s.oracle_changed("BTC", 200, dec!(101)));
        assert!(s.oracle_changed("ETH", 201, dec!(3)));
    }

    #[test]
    fn the_day_only_rolls_forward_and_forgets_what_was_seen() {
        let mut s = Seen::default();
        s.roll_day(day(17));
        assert!(s.book_changed(1, "M", top(dec!(0.4))));
        s.roll_day(day(16)); // a straggler stamped before midnight
        assert_eq!(s.day, Some(day(17)));
        assert_eq!(s.markets(), 1);
        s.roll_day(day(18));
        assert_eq!(s.markets(), 0);
        assert!(s.oracles.is_empty());
    }

    #[test]
    fn flushes_append_members_that_read_back_as_one_file_with_one_header() {
        let dir = tmp("members");
        let mut w = Writer::new(dir.clone(), "kalshi", MAX_TAPE_BYTES);
        let ts = DateTime::parse_from_rfc3339("2026-12-17T12:00:00Z").unwrap().timestamp_millis();
        w.take(Row::Book { ts_ms: ts, src: 1, market: "M".into(), top: top(dec!(0.4)) }, 0, 14);
        w.flush();
        w.take(Row::Book { ts_ms: ts + 1, src: 1, market: "M".into(), top: top(dec!(0.41)) }, 0, 14);
        w.flush();
        assert!(w.buf.is_empty() && w.buf_rows == 0);
        assert_eq!(
            read_all(&day_file(&dir, day(17))),
            format!("{HEADER}{ts},kalshi,1,book,M,0.4,1,0.5,1\n{},kalshi,1,book,M,0.41,1,0.5,1\n", ts + 1),
        );
        assert_eq!(w.dir_bytes, folder_bytes(&dir));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_loss_is_marked_before_the_next_row_and_a_new_day_gets_its_own_file() {
        let dir = tmp("gaps");
        let mut w = Writer::new(dir.clone(), "kalshi", MAX_TAPE_BYTES);
        let ts = DateTime::parse_from_rfc3339("2026-12-17T23:59:59Z").unwrap().timestamp_millis();
        w.take(Row::Book { ts_ms: ts, src: 1, market: "M".into(), top: top(dec!(0.4)) }, 0, 14);
        w.take(Row::Book { ts_ms: ts + 2000, src: 1, market: "M".into(), top: top(dec!(0.41)) }, 5, 14);
        w.flush();
        assert_eq!(read_all(&day_file(&dir, day(17))), format!("{HEADER}{ts},kalshi,1,book,M,0.4,1,0.5,1\n"));
        assert_eq!(
            read_all(&day_file(&dir, day(18))),
            format!("{HEADER}{t},kalshi,0,gap,*,dropped,,,\n{t},kalshi,1,book,M,0.41,1,0.5,1\n", t = ts + 2000),
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_size_cap_pauses_recording_and_marks_the_resume() {
        let dir = tmp("cap");
        let mut w = Writer::new(dir.clone(), "kalshi", 1); // any file is over
        let ts = DateTime::parse_from_rfc3339("2026-12-17T12:00:00Z").unwrap().timestamp_millis();
        w.take(Row::Book { ts_ms: ts, src: 1, market: "M".into(), top: top(dec!(0.4)) }, 0, 14);
        w.flush(); // folder empty: written
        w.take(Row::Book { ts_ms: ts + 1, src: 1, market: "M".into(), top: top(dec!(0.41)) }, 0, 14);
        w.flush(); // over the cap: dropped, paused
        assert!(w.paused && w.buf.is_empty());
        w.cap = MAX_TAPE_BYTES; // room again (as after a prune)
        w.take(Row::Book { ts_ms: ts + 2, src: 1, market: "M".into(), top: top(dec!(0.42)) }, 0, 14);
        w.flush();
        assert!(!w.paused);
        assert_eq!(
            read_all(&day_file(&dir, day(17))),
            format!("{HEADER}{ts},kalshi,1,book,M,0.4,1,0.5,1\n{t},kalshi,0,gap,*,disk_cap,,,\n{t},kalshi,1,book,M,0.42,1,0.5,1\n", t = ts + 2),
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_keeps_the_retention_window_and_ignores_other_files() {
        let dir = tmp("prune");
        fs::create_dir_all(&dir).unwrap();
        for name in ["2026-12-01.csv.gz", "2026-12-03.csv.gz", "2026-12-04.csv.gz", "notes.txt"] {
            fs::write(dir.join(name), b"x").unwrap();
        }
        prune(&dir, day(17), 14); // keeps 12-04 onward
        let mut left: Vec<String> = fs::read_dir(&dir).unwrap().flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned()).collect();
        left.sort();
        assert_eq!(left, vec!["2026-12-04.csv.gz", "notes.txt"]);
        prune(&dir, day(17), 0); // 0 keeps everything
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 2);
        let _ = fs::remove_dir_all(&dir);
    }
}
