//! [E130] Book tape: every top-of-book change and oracle tick, stamped when the
//! feed message arrives, written to `logs/tape/YYYY-MM-DD.csv.gz`.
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
//! Format, one CSV row per change:
//!
//! ```text
//! ts_ms,venue,kind,market,bid,bid_sz,ask,ask_sz
//! 1766013600123,kalshi,book,KXBTC15M-26DEC171900-00,0.47,120,0.49,85
//! 1766013600131,kalshi,oracle,BTC,87123.45,,,
//! ```
//!
//! - `book` rows are one side of one market as the venue lists it: the YES side
//!   on Kalshi and Polymarket US (the NO side is its mirror), each outcome token
//!   on Polymarket International (two rows per market, keyed by token id).
//!   A missing side is written as bid 0 / ask 1 with size 0, the sentinels the
//!   engine uses everywhere.
//! - `oracle` rows are the published oracle level per asset, at most one per
//!   [`ORACLE_MIN_GAP_MS`] per asset, and only when the level changed.
//!
//! The file is a series of gzip members, one per flush (about once a minute).
//! `zcat` and Python's `gzip` read a multi-member file as one stream, and a
//! crash loses at most the unflushed minute rather than the day.
//!
//! Writing never blocks a feed: rows go through a bounded queue to a plain OS
//! thread; when the queue is full the row is dropped and counted
//! ([`TapeStats::dropped`]), never waited for.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use serde::Serialize;
use tracing::{info, warn};

/// Rows the queue holds before new ones are dropped. At 100 bytes a row this is
/// about 6 MB, a few minutes of the busiest feed.
const QUEUE_CAP: usize = 65_536;
/// How often buffered rows become a gzip member on disk.
const FLUSH_SECS: u64 = 60;
/// A buffer this large is flushed early.
const FLUSH_BYTES: usize = 4 * 1024 * 1024;
/// At most one oracle row per asset in this many milliseconds. Binance prints
/// BTC tens of times a second; 100 ms keeps the tape a tenth of the size and
/// still resolves the sub-second lead the tape is for.
pub const ORACLE_MIN_GAP_MS: i64 = 100;
/// Header written at the top of each new day file.
const HEADER: &str = "ts_ms,venue,kind,market,bid,bid_sz,ask,ask_sz\n";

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
    pub rows: u64,
    /// Rows dropped because the queue was full.
    pub dropped: u64,
    /// Rows the writer could not put on disk (an I/O error).
    pub write_errors: u64,
    /// Day files on disk and their total size.
    pub files: u64,
    pub bytes: u64,
}

enum Row {
    Book { ts_ms: i64, market: String, top: Top },
    Oracle { ts_ms: i64, asset: String, level: Decimal },
}

impl Row {
    fn ts_ms(&self) -> i64 {
        match self {
            Row::Book { ts_ms, .. } | Row::Oracle { ts_ms, .. } => *ts_ms,
        }
    }

    fn write_csv(&self, venue: &str, out: &mut String) {
        use std::fmt::Write as _;
        let _ = match self {
            Row::Book { ts_ms, market, top } => writeln!(
                out, "{ts_ms},{venue},book,{market},{},{},{},{}",
                top.bid.normalize(), top.bid_sz.normalize(), top.ask.normalize(), top.ask_sz.normalize(),
            ),
            Row::Oracle { ts_ms, asset, level } => writeln!(
                out, "{ts_ms},{venue},oracle,{asset},{},,,", level.normalize(),
            ),
        };
    }
}

static ROWS: AtomicU64 = AtomicU64::new(0);
static DROPPED: AtomicU64 = AtomicU64::new(0);
static WRITE_ERRORS: AtomicU64 = AtomicU64::new(0);
static SENDER: OnceLock<Option<SyncSender<Row>>> = OnceLock::new();

/// Last value recorded per key, so an unchanged book or level is not written
/// again. Cleared at each UTC day, which also makes every day file open with
/// the full state of every market it covers.
struct Seen {
    day: Option<NaiveDate>,
    books: HashMap<String, Top>,
    oracles: HashMap<String, (i64, Decimal)>,
}

static SEEN: OnceLock<Mutex<Seen>> = OnceLock::new();

fn seen() -> std::sync::MutexGuard<'static, Seen> {
    let m = SEEN.get_or_init(|| Mutex::new(Seen { day: None, books: HashMap::new(), oracles: HashMap::new() }));
    match m.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// The tape folder, under the engine's working directory like every database.
pub fn tape_dir() -> PathBuf {
    Path::new("logs").join("tape")
}

fn enabled() -> bool {
    crate::helpers::dynamic_config::book_tape_enabled()
}

/// Record one side's top of book, as received at `received`. A no-op when the
/// tape is off or the top is unchanged since the last row for `market`.
pub fn record_book(market: &str, received: DateTime<Utc>, top: Top) {
    if !enabled() {
        return;
    }
    let ts_ms = received.timestamp_millis();
    {
        let mut s = seen();
        roll_day(&mut s, received.date_naive());
        if s.books.get(market) == Some(&top) {
            return;
        }
        s.books.insert(market.to_string(), top);
    }
    send(Row::Book { ts_ms, market: market.to_string(), top });
}

/// Record the oracle level for `asset`, as published at `received`. A no-op
/// when the tape is off, the level is zero (the "not connected" value) or
/// unchanged, or the last row for `asset` is under [`ORACLE_MIN_GAP_MS`] old.
pub fn record_oracle(asset: &str, received: DateTime<Utc>, level: Decimal) {
    if !enabled() || level <= Decimal::ZERO {
        return;
    }
    let ts_ms = received.timestamp_millis();
    {
        let mut s = seen();
        roll_day(&mut s, received.date_naive());
        if let Some((last_ms, last_level)) = s.oracles.get(asset) {
            if *last_level == level || ts_ms - last_ms < ORACLE_MIN_GAP_MS {
                return;
            }
        }
        s.oracles.insert(asset.to_string(), (ts_ms, level));
    }
    send(Row::Oracle { ts_ms, asset: asset.to_string(), level });
}

fn roll_day(s: &mut Seen, day: NaiveDate) {
    if s.day != Some(day) {
        s.day = Some(day);
        s.books.clear();
        s.oracles.clear();
    }
}

fn send(row: Row) {
    let sender = SENDER.get_or_init(start_writer);
    let Some(tx) = sender else { return };
    match tx.try_send(row) {
        Ok(()) => { ROWS.fetch_add(1, Ordering::Relaxed); }
        Err(TrySendError::Full(_)) => {
            // Counted, and said once per thousand so a stuck disk is visible
            // without a line per dropped row.
            let n = DROPPED.fetch_add(1, Ordering::Relaxed) + 1;
            if n == 1 || n.is_multiple_of(1000) {
                warn!("⚠️ Book tape: queue full, {n} row(s) dropped so far (disk slow or stuck?)");
            }
        }
        Err(TrySendError::Disconnected(_)) => { DROPPED.fetch_add(1, Ordering::Relaxed); }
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

fn writer_loop(rx: Receiver<Row>, dir: PathBuf, venue: &'static str) {
    let mut buf = String::new();
    let mut buf_day: Option<NaiveDate> = None;
    let mut buf_rows: u64 = 0;
    let mut last_flush = Instant::now();
    let mut pruned_for: Option<NaiveDate> = None;
    loop {
        let row = match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(r) => Some(r),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => {
                flush(&dir, buf_day, &mut buf, &mut buf_rows);
                return;
            }
        };
        if let Some(row) = row {
            let day = DateTime::<Utc>::from_timestamp_millis(row.ts_ms())
                .map(|t| t.date_naive())
                .unwrap_or_else(|| Utc::now().date_naive());
            // A row for a new day closes the old day's buffer first, so a file
            // only ever holds its own day.
            if buf_day.is_some() && buf_day != Some(day) {
                flush(&dir, buf_day, &mut buf, &mut buf_rows);
            }
            buf_day = Some(day);
            row.write_csv(venue, &mut buf);
            buf_rows += 1;
            if pruned_for != Some(day) {
                pruned_for = Some(day);
                prune(&dir, day, crate::helpers::dynamic_config::book_tape_retention_days());
            }
        }
        if buf.len() >= FLUSH_BYTES || (!buf.is_empty() && last_flush.elapsed() >= Duration::from_secs(FLUSH_SECS)) {
            flush(&dir, buf_day, &mut buf, &mut buf_rows);
            last_flush = Instant::now();
        }
    }
}

fn day_file(dir: &Path, day: NaiveDate) -> PathBuf {
    dir.join(format!("{}.csv.gz", day.format("%Y-%m-%d")))
}

/// Append the buffer to its day file as one gzip member.
fn flush(dir: &Path, day: Option<NaiveDate>, buf: &mut String, rows: &mut u64) {
    let Some(day) = day else { return };
    if buf.is_empty() {
        return;
    }
    if let Err(e) = append_member(dir, day, buf) {
        let n = WRITE_ERRORS.fetch_add(*rows, Ordering::Relaxed) + *rows;
        warn!("⚠️ Book tape: could not write {} row(s) to {}: {e} ({n} lost so far)", rows, day_file(dir, day).display());
    }
    buf.clear();
    *rows = 0;
}

fn append_member(dir: &Path, day: NaiveDate, body: &str) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    let path = day_file(dir, day);
    let fresh = fs::metadata(&path).map(|m| m.len() == 0).unwrap_or(true);
    let file = OpenOptions::new().create(true).append(true).open(&path)?;
    let mut gz = flate2::write::GzEncoder::new(file, flate2::Compression::default());
    if fresh {
        gz.write_all(HEADER.as_bytes())?;
    }
    gz.write_all(body.as_bytes())?;
    gz.finish()?.sync_data()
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
    let (mut files, mut bytes) = (0u64, 0u64);
    if let Ok(entries) = fs::read_dir(tape_dir()) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().ends_with(".csv.gz") {
                files += 1;
                bytes += entry.metadata().map(|m| m.len()).unwrap_or(0);
            }
        }
    }
    TapeStats {
        enabled: enabled(),
        retention_days: crate::helpers::dynamic_config::book_tape_retention_days(),
        rows: ROWS.load(Ordering::Relaxed),
        dropped: DROPPED.load(Ordering::Relaxed),
        write_errors: WRITE_ERRORS.load(Ordering::Relaxed),
        files,
        bytes,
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
        Row::Book { ts_ms: 1, market: "M".into(), top: Top { bid: dec!(0.470), bid_sz: dec!(120), ask: dec!(0.49), ask_sz: dec!(85.00) } }
            .write_csv("kalshi", &mut s);
        Row::Oracle { ts_ms: 2, asset: "BTC".into(), level: dec!(87123.450) }.write_csv("kalshi", &mut s);
        assert_eq!(s, "1,kalshi,book,M,0.47,120,0.49,85\n2,kalshi,oracle,BTC,87123.45,,,\n");
    }

    #[test]
    fn appended_flushes_read_back_as_one_file_with_one_header() {
        let dir = std::env::temp_dir().join(format!("dradis-tape-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let day = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
        let (mut buf, mut rows) = ("1,kalshi,book,M,0.47,1,0.49,1\n".to_string(), 1);
        flush(&dir, Some(day), &mut buf, &mut rows);
        let (mut buf, mut rows) = ("2,kalshi,book,M,0.48,1,0.49,1\n".to_string(), 1);
        flush(&dir, Some(day), &mut buf, &mut rows);
        assert!(buf.is_empty() && rows == 0);
        assert_eq!(
            read_all(&day_file(&dir, day)),
            format!("{HEADER}1,kalshi,book,M,0.47,1,0.49,1\n2,kalshi,book,M,0.48,1,0.49,1\n"),
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_keeps_the_retention_window_and_ignores_other_files() {
        let dir = std::env::temp_dir().join(format!("dradis-tape-prune-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        for name in ["2026-12-01.csv.gz", "2026-12-03.csv.gz", "2026-12-04.csv.gz", "notes.txt"] {
            fs::write(dir.join(name), b"x").unwrap();
        }
        let today = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
        prune(&dir, today, 14); // keeps 12-04 onward
        let mut left: Vec<String> = fs::read_dir(&dir).unwrap().flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned()).collect();
        left.sort();
        assert_eq!(left, vec!["2026-12-04.csv.gz", "notes.txt"]);
        prune(&dir, today, 0); // 0 keeps everything
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_day_roll_forgets_what_was_seen() {
        let mut s = Seen { day: None, books: HashMap::new(), oracles: HashMap::new() };
        let d1 = NaiveDate::from_ymd_opt(2026, 12, 17).unwrap();
        roll_day(&mut s, d1);
        s.books.insert("M".into(), Top::from_touches(None, None));
        s.oracles.insert("BTC".into(), (1, dec!(1)));
        roll_day(&mut s, d1);
        assert_eq!(s.books.len(), 1);
        roll_day(&mut s, d1.succ_opt().unwrap());
        assert!(s.books.is_empty() && s.oracles.is_empty());
    }
}
