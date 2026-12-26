# Build a Viper: your own strategies as scripts

Build a Viper lets you write a trading strategy, save it, and have it run from
the next tick. There is nothing to compile. Each strategy is a short script in
[Rhai](https://rhai.rs), a small embedded language with Rust-like syntax. The
engine runs it every tick against the squadron's market, alongside the
built-in Vipers.

A Marketplace instance ships compiled binaries and cannot build the engine,
so scripts are the way to add your own Viper there. If you build DRADIS from
source and want a compiled Rust Viper instead, see
[CUSTOM_STRATEGY.md](CUSTOM_STRATEGY.md).

**Status: new.** The engine side is covered by unit tests and by end-to-end
tests that run real ticks through the paper ledger and the order path. Until
you have run a script yourself on paper, treat it as untested on your venue.

---

## The safety model, first

A script can only ask. The engine decides what actually happens.

Two words, two things. **Ghost** is the instance setting: every viper's orders
go through the order path with simulated fills. **Paper** is one script viper
you have not yet trusted with orders: its own ledger, on a live or a ghost
instance alike. The Trade Log badges both kinds *simulated* and keeps them out
of every money total; the badge's tooltip says which ledger recorded the row,
and one Show/Hide pill (shared with the chart's markers) covers both. On a
ghost instance, turning a script's Live switch on moves it from paper to ghost.

- **Paper until you say otherwise.** A new viper trades in its own *paper
  ledger*. Its fills are recorded there and never reach the venue or the
  position book, whether your instance is live or in ghost mode. The Trade Log
  shows them with a *simulated* badge, kept out of every total. It reaches the
  order path only when you turn on its **Live** switch.
- **Real money needs two switches.** With Live on, its orders are real only
  while the instance itself is live. On an instance in ghost mode they are the
  instance's ordinary ghost orders.

- **The cap is the engine's.** Every viper declares a maximum exposure. The
  engine counts what the viper holds across every squadron, fees included,
  and refuses any order that would go over. It refuses; it never resizes.
  Your own cap on the Settings tab can lower that limit, never raise it.
- **The daily drawdown limit** stops a viper's entries while it is on Live,
  like every other viper's. Paper entries are exempt.
- **Order sanity.** Prices must be strictly between 0 and 1, on the one-cent
  tick. A buy's limit is never more than 2¢ over the ask, and a sale's never
  more under the bid than the manifest's `max_sell_slippage` (2¢ unless the
  manifest says otherwise, at most 10¢). A `sell:` priced lower is raised to
  that distance under the bid, and the exit's reason says so in the log and
  the trade log. Size must be at least the venue's minimum (whole contracts on
  Kalshi and Polymarket US). A viper holds one position per market, either
  side.
- **The venue's entry cutoff.** Whatever a script decides, the squadron opens
  nothing new inside the last seconds of a market: 60 s on Kalshi and on
  Polymarket International's 15-minute markets, 120 s on Polymarket US, the
  profile's entry floor (minutes) on Polymarket International's hourly
  markets, or the Entry Cutoff setting (Advanced Config, Exit Accounting)
  when it is set, never under 15 s. A script's own time-to-close check (a
  parameter it declares, compared against `ctx.secs_to_close`) can be
  stricter but not looser. An entry the cutoff holds back shows the reason on
  the viper's card. Exits, cancels and take-profits run to the close.
- **Exits outlive the switches.** Turning a viper off, or taking it off Live,
  stops new entries only. Whatever it holds keeps its stop and take-profit
  until the position closes or settles.
- **Sandboxed.** A script has no file, network or clock access (`ctx.now_secs`
  and the `ctx.et_*` fields are its only clock), cannot `eval` or import, and each call is stopped after
  about half a millisecond of work. A script that errors, loops or returns
  something malformed simply sits out that tick, with the error as its
  reason on the viper card.
- **Its own size.** The Capital Auto-Scaler never resizes a scripted viper,
  and the risk profiles never change its settings.

---

## Quick start

1. Open **Build a Viper** from the main menu.
2. Under **Templates**, pick **Plain Momentum**, then change its name
   (e.g. `my_momentum`).
3. Press **Check**, then **Save (starts on paper)**.
4. Every running squadron of the viper's classes picks it up on its next
   tick, on every venue, without a restart. **Where it runs**, under the editor,
   lists those squadrons and what the viper is doing on each: joining, waiting
   for a market, running with its last hold reason, or failing. Once it has
   ticked on a squadron, the **Test run** tab can run your script against that
   squadron's latest market data without sending anything.
5. Watch **Where it runs**, the **Paper ledger** tab and the viper's card on
   the squadron page.
6. When the paper record says so, and not before, use **Settings → Live**.

---

## Anatomy of a viper

A viper is two files in the data folder, `vipers/<name>.rhai` and
`vipers/<name>.json`. On an AMI they live in `/opt/dradis/data/vipers/`. The
page writes both, and they travel in the instance backup.

### The manifest

```json
{
  "name": "my_momentum",
  "display_name": "My Momentum",
  "description": "Velocity threshold, taker in and out.",
  "classes": ["crypto"],
  "venues": [],
  "max_exposure_usdc": 5,
  "params": {
    "velocity":  { "type": "decimal", "default": 0.001, "min": 0.0001, "max": 0.05,
                   "description": "Five-second oracle move that triggers an entry, as a fraction of the price (0.001 = $100 at $100,000)." },
    "contracts": { "type": "int", "default": 5, "min": 1, "max": 100,
                   "description": "Contracts per entry." }
  }
}
```

- `name`: 3 to 32 characters of `a-z`, `0-9` and `_`, starting with a letter.
  It is fixed once saved, and the viper reports as `Script:<name>`.
  `templates` and `validate` are reserved.
- `market`: which of the squadron's markets the script trades: `hourly` (the
  default, the squadron's primary), `window` (its window/daily market) or
  `ultra_short` (its 15-minute market, where the venue lists one and the
  squadron flies it). `ctx` describes that market: its book, strike, close
  time, `window_secs` and age. On a squadron without it the script holds with
  the reason.
- `classes`: the market classes whose squadrons attach this viper: `crypto`,
  `sports`, `politics`, `unknown`. A Helm squadron never attaches one.
- `venues`: `kalshi`, `intl_clob`, `us_retail`. Empty means every venue.
- `max_exposure_usdc`: required, above 0 and at most 1000.
- `api_version`: optional, default 1: the script API level the viper needs. The
  Build a Viper page shows it under the description; an import that needs a
  higher level than the engine provides is refused with both levels named.
  Level 2 adds the `watch` field and `ctx.watch`, `ctx.watch_status`,
  `ctx.peers`, `ctx.asset` and `ctx.squadron_id`. The engine sets level 2 on
  save and on export when a viper uses any of them (a mention in a comment or
  a string does not count), so an older engine refuses it at import instead of
  loading it and reading `()` every tick.
- `requires_signals`: optional: the [scripted raptors](SCRIPTED_RAPTORS.md)
  this viper reads, as `raptor_name` or `raptor_name.field`, at most 16. For
  display: the viper card says which are provided on this instance. The script
  still reads `()` for a missing one.
- `watch`: optional, at most 2: markets the engine streams for this viper
  beyond its squadron's own, each `{ "name": "ladder", "kind": "strike_ladder",
  "near_money": 12 }` and read as `ctx.watch.<name>`. `strike_ladder` is the
  hourly "above $X" ladder for the squadron's coin that closes at the top of the
  coming hour, its `near_money` (2-30, default 12) strikes nearest the price.
  See [watched markets](#watched-markets).
- `max_sell_slippage`: optional, 0.01 to 0.10, default 0.02: how far under the
  bid a taker sale's limit may be set. Raise it for a stop on a thin 15-minute
  book that keeps filling in part; the default keeps a stop from becoming a
  dump. Set it on the Build a Viper page ("Max sell slippage", beside the
  exposure cap; empty keeps the default). Left out of the saved file at the
  default.
- `params`: up to 32 parameters, each `decimal`, `int` or `bool`, with an
  optional range. Names follow the same rule as the viper's (3 to 32
  characters of `a-z`, `0-9` and `_`, starting with a letter), and may not be
  a word the language reserves, such as `default`, `fn` or `go`; the page
  tells you if one is. You change their values on the Settings tab, without
  editing the script. A value that does not fit its type or range is ignored
  and the default applies. Check and Save refuse a script that reads
  `ctx.params.<name>` for a name not in this list, so add a parameter before
  (or with) the code that reads it. A comment or a string that mentions one
  does not count, and neither do map methods such as `ctx.params.len()`.

### The script

A script must define both functions:

```rust
// Called every tick while the squadron has a market.
fn entry(ctx) {
    if ctx.secs_to_close == () || ctx.secs_to_close < 300 {
        return #{ hold: "too close to the close" };
    }
    let edge = 0.50 - ctx.yes.ask - taker_fee(ctx.yes.ask);
    if edge < ctx.params.min_edge {
        return #{ hold: `edge ${edge} below ${ctx.params.min_edge}` };
    }
    #{ buy: "yes", price: ctx.yes.ask, shares: ctx.params.contracts,
       take_profit: ctx.yes.ask + 0.10, reason: `edge ${edge}` }
}

// Called every tick for each position this viper holds.
fn exit(ctx, pos) {
    let book = if pos.side == "yes" { ctx.yes } else { ctx.no };
    if book.bid > 0 && book.bid <= pos.avg_entry - 0.15 {
        return #{ sell: book.bid, reason: "stop" };
    }
    ()
}
```

**What `entry(ctx)` may return**

| Return | Meaning |
|---|---|
| `()` or `#{ hold: "why" }` | Sit out this tick. The reason shows on the viper card. |
| `#{ buy: "yes" \| "no", price, shares, take_profit?, reason? }` | A taker buy. Paper fills at the ask, up to the size shown there. |

The buy's `reason` is kept: a paper trade carries it as `entry_reason`, and a live fill writes it to the entries ledger, from where the closed trade shows it in the Tradelog under its exit reason and in the CSV export. Put the numbers you will want to ask about later in it (the price you saw, how long a condition had held, seconds to close), since the trade row otherwise records only how the position left.

**What `exit(ctx, pos)` may return**

| Return | Meaning |
|---|---|
| `()` | Hold. |
| `#{ sell: price, reason? }` | A taker sale at or under the bid (never more than `max_sell_slippage` under, 2¢ by default). |
| `#{ take_profit: price }` | Set or move the take-profit. |

**Take-profit.** Kalshi and Polymarket US have no resting exit order, so on
every venue (and on paper) the engine watches the bid and sells as a taker
once it reaches your target. The target stays armed until the position is
gone, so a sale that does not fill is retried on the next tick. It survives
a restart.

**Memory.** `this` is the viper's own map, kept between ticks, separately on
each squadron. It survives a save and a squadron rebuild. **Settings → Reset
memory** clears it.

```rust
if this.last_entry != () && ctx.now_secs - this.last_entry < 600 {
    return #{ hold: "cooldown" };
}
this.last_entry = ctx.now_secs;
```

**Trading hours.** To fly only certain hours, check the Eastern clock in
`entry` and leave `exit` alone, so a position opened inside the window is
still managed after it closes. With `start_hour` and `end_hour` as
parameters, the operator can change the window from the viper card:

```rust
let h = ctx.et_hour;
let inside = if ctx.params.start_hour <= ctx.params.end_hour {
    h >= ctx.params.start_hour && h < ctx.params.end_hour
} else {                                  // overnight, e.g. 22 to 6
    h >= ctx.params.start_hour || h < ctx.params.end_hour
};
if !inside || ctx.et_weekday > 5 { return #{ hold: "outside trading hours" }; }
```

### Numbers

Every number with a decimal point is an exact decimal, the same type the
engine trades in, so `0.42 + 0.10` is exactly `0.52`. Whole numbers are
integers. The two mix freely in arithmetic and comparisons, and every helper
below accepts either. `x.sqrt()`, `x.exp()` and `x.ln()` can return up to 28
decimal places, so round a result before printing it; `x.round(dp)` rounds halves to the even digit (2.25 becomes 2.2).

### `ctx`: what a script can read

Every price is a decimal, and every time is a whole number of seconds. A
value that does not exist for this market, or a signal whose feed is not
running on this squadron, is `()`, not 0.

| Field | Type |
|---|---|
| `market_name`, `venue` | strings |
| `squadron_id`, `asset` | strings: this squadron's id (`btc-open`) and its asset (`btc`; the market class on a squadron with no crypto underlying). A script viper runs on every squadron of its class, so test `ctx.asset` rather than `market_name` |
| `market_class` | `"crypto"`, `"sports"`, `"politics"`, `"unknown"`, or `()` |
| `strike` | decimal, or `()` |
| `secs_to_close`, `window_secs` | integers, or `()` |
| `market_age_secs`, `book_age_secs` | integers |
| `now_secs` | integer: the tick's clock (Unix seconds) |
| `et_hour`, `et_minute`, `et_weekday` | integers: the same clock in US/Eastern, daylight saving applied. Hour 0-23, minute 0-59, weekday 1 (Monday) to 7 (Sunday) |
| `yes`, `no` | each `#{ bid, ask, bid_depth, ask_depth, bid_depth_total, ask_depth_total, obi }` |
| `has_price_feed` | bool: true while the squadron's price feed is attached **and** has a price. False on a squadron with no feed, and for the first moments after a start, before the feed's first print; every signal below is then `()`, and on a squadron with a feed the engine refuses new entries until it prints (exits keep running). A comparison with `()` is false, not an error, so test `ctx.oracle == ()` before relying on an `else` branch. During a mid-session outage the feed keeps its last price |
| `oracle` | the price feed's level, in dollars, or `()` (see `has_price_feed`) |
| `velocity`, `velocity_1s` | the oracle's move over the last five seconds and the last second, **in dollars** (not a fraction: divide by `ctx.oracle` for one) |
| `acceleration` | the change in `velocity` since the previous tick, in dollars |
| `drift_10m`, `drift_60m` | the oracle's move over the last 10 and 60 minutes, in dollars; 0 until that much history exists |
| `hist_vol` | a 0-1 **flatness index**, not a move: the spread of tick-to-tick log returns over the last hour divided by 2%, capped at 1. About 0.003 for ordinary BTC, near 0 when the feed is frozen. Good for "is anything happening"; for an hourly move in price terms, use a parameter |
| `funding_rate`, `institutional_pulse`, `cvd_ratio`, `oi_delta_pct` | derivatives and ETF-flow signals |
| `tide_coherence`, `tradfi_velocity`, `vix_proxy` | macro signals (BTC, US market hours) |
| `sports` | `#{ yes, no }`, each `#{ consensus, num_books, dispersion, odds_age_secs, secs_to_start, league }`, or `()` |
| `signals` | one entry per [scripted raptor](SCRIPTED_RAPTORS.md) by name: its published fields plus `feed_age_secs`, or `()` while that raptor has no fresh, healthy, in-budget sample. Test `ctx.signals.my_raptor == ()` first |
| `peers` | every squadron's markets, read only, by squadron id (this one's included): `ctx.peers["eth-open"]` is `#{ squadron_id, asset, market_class, oracle, age_ms, hourly, window, ultra }`, each role `#{ market_name, strike, secs_to_close, window_secs, book_age_ms, yes, no }` with `yes`/`no` as `#{ bid, ask, bid_depth, ask_depth, obi }`. A squadron that has not ticked for 3 s, or whose loop ended, reads `()` as a whole. A role it does not fly, whose book is empty, or whose market has closed is `()`. Each market appears under one role: a 15-minute market is always `ultra`, and `window` is `()` unless the squadron has a window market of its own (on Kalshi a squadron's `ultra` exists only while it flies the ultra-short market). A side's `bid` is `()` when nobody is bidding and its `ask` is `()` when nobody is selling. `oracle` follows the `has_price_feed` rule. `book_age_ms` is the time since the venue last sent that book, stamped when the message arrived (a quiet book is still current; on Polymarket International, the newer of the two outcome books); `()` where no feed has said. `asset` is the coin (`btc`) on a crypto squadron and the squadron's class or deployment otherwise. Orders still go only to this squadron's own market. Only a script whose source mentions `peers` gets the field built. See [multi-market reads](#multi-market-reads) |
| `watch`, `watch_status` | the markets the manifest's `watch` names, by name, and for each `"ready"` or why it is `()`. See [watched markets](#watched-markets) |
| `collateral`, `day_pnl` | the account |
| `ghost` | true when this viper's orders are not real right now |
| `exposure`, `max_exposure` | this viper's open cost basis across every squadron, and its cap |
| `min_shares` | the venue's smallest order |
| `params` | your parameters, by name |

`ctx.sports` is filled on every venue once the sports ledger has matched the
market to a game on its board. It is `()` until then, and whenever the odds
feed is not running.

### `pos`: the position in `exit`

`side` (`"yes"`/`"no"`), `shares`, `avg_entry`, `entry_fee`, `held_secs`,
`take_profit` (or `()`), `market_name`.

### Helpers

| Function | Does |
|---|---|
| `taker_fee(price)` | The venue's taker fee per contract at that price. |
| `round_tick(price)` | Rounds to the one-cent tick. |
| `norm_cdf(z)` | The standard normal CDF (to about 7 decimal places), for option-style fair values. |
| `clamp(x, lo, hi)`, `min(a, b)`, `max(a, b)` | On any numbers. |
| `to_decimal(n)` | An integer as a decimal. |

---

## Saving, editing and deleting

- **Saving is all-or-nothing.** The manifest is checked and the script
  compiled before anything is written. If anything is wrong you get every
  problem at once, and the running version keeps running.
- **An edit applies from the next tick,** including to positions the viper
  already holds. Each paper row records the version that opened it and the
  version that closed it. A real order's log entry names the version that
  sent it.
- **A new viper may not take an existing viper's name.** Open that viper
  instead to edit it.
- **Narrowing a viper that holds a real position is refused.** A save may not
  drop a class or this venue while the viper holds one, because the viper
  would detach from the squadron and stop managing it.
- **Make a copy** opens a saved viper as a new, unsaved one under a free name
  (`<name>_copy`, then `_copy2` and so on; a copy of a copy is `_copy2`, not
  `_copy_copy`), with the same script and
  parameters, so you can try other settings on the same strategy side by
  side. Rename it if you like, then Save: the copy starts on paper with its
  own switches, cap and parameter values. A copy of an imported viper is your
  own viper; the community update check does not follow it.
- **Deleting** is refused while the viper holds a real position. Switch it
  off, so its exits keep running, and delete it once those positions have
  closed. Its open paper positions are closed unscored, and the record says
  why.

## Switches

- **Enabled** (Settings tab) sets every squadron. Each squadron's viper card
  also has its own **On here / Off here** switch. Off stops entries only.
- **Live** and **your cap** are instance-wide. A squadron cannot disagree
  with them: the engine re-applies the instance's values whenever a squadron
  loads its config.
- **Schedule** (Settings tab) is the days and Eastern-time windows in which
  the viper may open a position, as many windows as you like; no schedule
  means any time. Outside every window it opens nothing and its card says
  "outside the viper's schedule". What it holds keeps its exits around the
  clock, so a position opened at 15:55 inside a 09:30 to 16:00 window is still
  managed at 16:05. An end at or before the start runs overnight into the next
  day (22:00 to 06:00 on Friday closes Saturday 06:00); 00:00 as the end means
  midnight, and 00:00 to 00:00 is the whole day. Daylight saving is applied. Instance-wide, like Live. A script can
  still read `ctx.et_hour` itself for anything finer.

## The paper ledger

Paper is meant to be a fair rehearsal, so its fills are a taker's. An entry
fills at the ask, no deeper than the size shown there, and pays the venue's
taker fee. A sale fills at the bid and pays the fee again. A take-profit sells
at the bid once the bid reaches it. A position still open when its market
closes is settled at the venue's own result, with no fee. If the venue never
reports a result, the position is written off unscored after 24 hours.

Real fills can be worse than paper ones: a real order can miss, part-fill or
move the book, and paper assumes none of that. Read a paper record as an
upper bound on what the same script would have made.

The Settings → Live confirmation shows the paper record behind the decision,
and warns when it is under 20 trades.

## Test run

The **Test run** tab evaluates `entry()`, and `exit()` for each paper position
on that market, against the last market data a squadron handed any script.
It uses this viper's parameters and a copy of its memory. Nothing is sent and
nothing is recorded. It can run the editor's unsaved code. A squadron records
its market data each tick that any saved viper runs there, so on a fresh
instance save a viper first (it starts on paper); it joins its squadrons on
their next tick.

## Backups

The instance backup carries `data/vipers/*.rhai` and `*.json`, and a restore
puts them back before the engine loads them. Their settings (switches, cap,
parameter values) are part of the config and travel with it.

## Sharing: export, import and the community registry

- **Export.** The Export button saves the viper as a bundle file
  (`<name>.dradis-viper.json`): manifest, source and a content digest. Use it
  to move a viper between your own instances or to send one in a support
  ticket.
- **Import a file.** "Import a viper file…" reads a bundle in the browser and
  hands it to the engine, which checks the digest, the script API level and
  the save checks. You review the readme (shown as plain text), parameters,
  full source and, when the name is taken, a diff against your viper. You then
  import it under a free name or replace yours.
- **Community.** "Browse community vipers" fetches the registry index from
  dradis.live (only when you click it; the engine never polls). Review fetches
  that version, and Import goes through the same review as a file. Registry
  versions are signed. The review shows **signed · dradis.live** and the
  verified publisher, and the engine refuses a bundle whose signature does not
  check out, however it arrived. Withdrawn versions are refused from the
  registry and flagged on the copies you installed. An installed copy shows
  "Update to x.y.z" when a newer version is published.

Every import arrives **switched off on every squadron and on paper**. A
replacement keeps the viper's on/off switches, goes back to paper and clears
its memory, and is refused while the viper holds a position. The card shows
where an imported viper came from: **Imported** while it is unchanged,
**Imported, edited** once you change it.

To publish a viper of your own, open a pull request to
[dradis-contrib](https://github.com/mbordash/dradis-contrib) (see its
CONTRIBUTING.md). After review and merge, a maintainer publishes it to the
registry.

## API

Everything the page does goes through the engine's REST API, behind the API
key like every other config write:

| Method | Path | |
|---|---|---|
| GET | `/api/vipers/scripts` | Scripts, scripts that failed to load, squadrons with test-run data |
| GET | `/api/vipers/scripts/templates` | Starter templates |
| POST | `/api/vipers/scripts/validate` | `{ manifest, source }` → problems |
| GET | `/api/vipers/scripts/{name}` | Manifest, source, version, paper summary and recent paper rows |
| PUT | `/api/vipers/scripts/{name}[?create=true]` | Save; `create` refuses an existing name |
| DELETE | `/api/vipers/scripts/{name}` | Delete (refused while holding a real position) |
| POST | `/api/vipers/scripts/{name}/dry-run` | `{ squadron, source?, manifest? }` |
| POST | `/api/vipers/scripts/{name}/reset-state` | Clear the viper's memory |
| GET | `/api/vipers/scripts/{name}/export` | The viper as a bundle file |
| POST | `/api/vipers/import/check` | `{ bundle, name? }` → what an import would do (changes nothing) |
| POST | `/api/vipers/import` | `{ bundle, name?, replace? }` → import (off, on paper) |
| GET | `/api/vipers/registry` | The community registry index, signature checked, with what is installed here |
| GET | `/api/vipers/registry/{publisher}/{name}/{version}` | One published version, signature and index checked (400 invalid, 404 unlisted, 410 withdrawn) |

Switches and parameter values are config, set with
`PATCH /api/config { "custom_vipers": { "<name>": { "enabled": …, "live": …, "max_exposure_usdc": …, "params": { … } } } }`.
The engine merges each named script's fields into its existing settings, so
a patch that names one viper leaves the others alone. Within one viper,
`params` is replaced as a whole, so send every override you want to keep.
`null` removes a script's settings.

## Troubleshooting

- **The viper never appears on a squadron.** **Where it runs** says why: no
  squadron of its classes is running, or its venues leave out this venue. A
  squadron that shows **joining** for more than a few seconds is not ticking
  (no market yet, or a fault); its squadron detail says which.
- **I narrowed its classes and it still runs on a squadron.** A squadron it was
  already running on keeps it until that squadron moves to a new market;
  **Where it runs** marks it. (While the viper holds a real position, a save
  that narrows its classes or venues is refused.)
- **"N script errors" in red on the card.** The script raised an error or
  returned something malformed. The message names the function and the line. An
  error stops only that one call, so a script can keep running and still never
  trade because the branch that buys is the one that fails. The count is per
  squadron, and starts again when you save a changed script, use Reset state, or
  the engine restarts.
- **"Too many operations".** The script did too much work in one call: a loop
  that does not end, or a long history walked on every tick. The card shows the
  most work one call has done ("peak 12,400 / 50,000 operations"), in amber from
  70% of the limit; a test run shows it too.
- **"exposure cap: …".** The order would take the viper over its cap. This
  counts what it holds on every squadron.
- **"buy price … is below the ask".** A taker order at that limit would not
  fill. Use `ctx.yes.ask` (or `ctx.no.ask`).
- **"already holds YES/NO on this market".** One position per market.

## Multi-market reads

A script trades its own squadron's market, but it can read every other
squadron's books through `ctx.peers`. For example, a script on the 15-minute
market (`market: ultra_short` in its manifest) that buys ETH only once the BTC
15-minute market leans first:

```rust
fn entry(ctx) {
    if ctx.asset != "eth" { return #{ hold: "ETH squadrons only" }; }
    let btc = ctx.peers["btc-open"];
    if btc == () || btc.ultra == () { return #{ hold: "no live BTC 15-minute book" }; }
    let b = btc.ultra;
    if b.secs_to_close == () || ctx.secs_to_close == () || (b.secs_to_close - ctx.secs_to_close).abs() > 2 {
        return #{ hold: "BTC and ETH windows differ" };
    }
    if b.yes.bid == () || b.yes.ask == () { return #{ hold: "BTC book one-sided" }; }
    if b.book_age_ms == () || b.book_age_ms > 2000 {
        return #{ hold: "BTC book has not moved in 2 s" };
    }
    let btc_mid = (b.yes.bid + b.yes.ask) / 2.0;
    if btc_mid > 0.70 && ctx.yes.ask < 0.60 {
        return #{ buy: "yes", price: ctx.yes.ask, shares: ctx.min_shares,
                  reason: `BTC mid ${btc_mid}, ETH ask ${ctx.yes.ask}` };
    }
    ()
}

fn exit(ctx, pos) { () }
```

- Squadron ids are the ones on the Squadrons page (`btc-open`, `eth-open`, ...).
  Test for `()` at every level: a peer can stand down or rotate at any time.
- Every value is the peer loop's last tick (it ticks every 50 ms); `age_ms` says
  how old that is.
- This example is a shape, not a strategy: no cross-market rule in it has been
  shown to make money after fees.

## Watched markets

A viper can read markets no squadron flies. Declare them in the manifest:

```json
"watch": [{ "name": "ladder", "kind": "strike_ladder", "near_money": 12 }]
```

`strike_ladder` is the hourly "above $X" ladder for the squadron's coin that
closes at the top of the coming hour: Kalshi's hourly series (`KXBTCD`,
`KXETHD`, `KXSOLD`, `KXDOGED`, ...), Polymarket International's hourly "above"
event (Bitcoin and Ethereum only), and Polymarket US's "above" markets where it
lists them (not seen listed yet: expect `()` with the reason there). The engine
lists the ladder once an hour, streams the `near_money` strikes closest to the
price on the venue's own book feed (re-centered when the price walks toward an
edge), and shares that one subscription between every squadron and script that
asks for it: scripts asking for different `near_money` share one ladder
streamed at the widest, each reading its own width around the price.

```text
ctx.watch.ladder = #{
    close_secs,                     // seconds to the ladder's close
    close_ts,                       // the close, Unix seconds: changes at the top of the hour
    listed,                         // strikes the venue lists (only near_money stream)
    rungs: [ #{ strike, book_age_ms, yes: #{ bid, ask, bid_depth, ask_depth } }, ... ],  // by strike
    fit: #{ center, sigma, n, max_resid_z },
}
ctx.watch_status.ladder = "ready"   // or why ctx.watch.ladder is ()
```

- The whole ladder is `()` while it is being listed (the first few seconds),
  when the venue lists none for the coin and hour (checked again every ten
  seconds in an hour's first three minutes, every five minutes after), or after a failed listing (retried after a minute).
  `ctx.watch_status.ladder` says which; returning it as a hold reason puts it
  on the viper card.
- A rung's `yes` is `()` before its first book arrives (also just after the
  window moves onto it: an older book is not shown); its `bid` or `ask` is `()`
  when nobody is quoting that side.
- `book_age_ms` is the time since that rung's last book change. A quiet book
  and a feed that has dropped look the same; the engine reconnects a dropped
  feed, but a script that needs a fresh book should bound `book_age_ms` itself.
- At the top of the hour `ctx.watch.ladder` moves to the next hour's ladder
  (`close_ts` changes, `close_secs` jumps back to about 3600) and reads `()`
  for the first seconds while it is listed. A position held on the closing
  hour's rungs is not described by the new ladder.
- `strike` is the venue's own (Kalshi's 73,799.99 for "above $73,800").
- `fit` is a probit line through the rungs quoted on both sides with a spread
  of at most 0.10 and a mid strictly between 0.03 and 0.97: `center` is the
  price the ladder centers on, `sigma` its implied one-sigma move to the close,
  `n` the strikes used, and `max_resid_z` how far the line misses the ladder's
  own mids. `()` with fewer than two usable strikes. The fit is model, not
  market: with `max_resid_z` above about 0.1 the ladder is skewed and `center`
  should be read with care.
- The viper's card on a squadron page shows what it read on its last
  evaluation: each watch with its status (amber with the reason when it is
  `()`), the strikes streamed, how many are quoted, the oldest book and the
  fit; and, folded, each squadron in `ctx.peers` with its YES quotes and book
  ages. A book older than 10 seconds shows amber.
- A watched ladder's strikes are recorded on the book tape (Setup › Engine › Record Book Tape) like any other
  market while the tape is on, a dozen or more markets a day per ladder
  against its 2 GB cap.
- On Kalshi, moving the window reconnects the ladder's feed: strikes that stay
  keep their books, the ones it moves onto read `()` until their first book.
- The test run on the Build a Viper page reads the saved manifest's watches;
  a watch added to a draft and not yet saved reads `()` there.
- A ladder no script has read for two minutes, or whose hour has closed, is
  dropped and its feed closed, whether or not anything reads again. The next
  read lists the coming hour's.

```rust
fn entry(ctx) {
    let l = ctx.watch.ladder;
    if l == () { return #{ hold: ctx.watch_status.ladder }; }
    if l.fit == () { return #{ hold: "ladder too thin to fit" }; }
    #{ hold: `ladder centers on ${l.fit.center}, sigma ${l.fit.sigma}` }
}

fn exit(ctx, pos) { () }
```


## Baskets

A basket is one decision made of 2 to 4 legs on different markets, bought
together and held to settlement as one position. `entry()` returns:

```rust
#{ basket: [
     #{ market: "self",                  side: "yes", price: 0.48, shares: 5 },
     #{ market: "peer:eth-open:ultra",   side: "no",  price: 0.47, shares: 5 },
   ],
   reason: "BTC up, ETH down" }
```

A leg's `market` is one the engine has a live book for:

- `self`: the viper's own market (its manifest `market` role);
- `peer:<squadron_id>:<role>`: a market in `ctx.peers`, role `hourly`,
  `window` or `ultra`;
- `watch:<name>:<strike>`: a rung of one of the viper's `strike_ladder`
  watches, the strike as `ctx.watch.<name>.rungs[i].strike` gives it (written
  any way: `99999.99` and `99999.990` are the same rung). Only a rung the
  ladder streams has a book. A NO leg on a rung is priced off its YES book:
  its ask is 1 minus the YES bid, as deep as that bid.

The engine prices every leg on its own book, never the script's numbers,
and refuses the whole basket, with the reason on the viper card, if any leg:

- names a market it does not know, one that has closed, or one whose
  15-minute window has not opened;
- has no ask on its side;
- is priced below its ask, or more than two ticks over it;
- shows fewer contracts at the ask than the leg asks for (a single buy is cut
  to the ask's depth; a basket leg is refused, so the legs stay matched);
- is under the venue minimum, or not a whole contract where the venue
  trades whole contracts;
- is on the same market as another leg (either side);
- or the basket's cost (every leg's price times shares plus its fee) does
  not fit the viper's cap, or its share of the cap on this squadron. The cap
  counts the basket once, as one entry.

A viper holds at most one open basket per squadron; while it holds one, a
basket returned again is held with "already holds basket ...". `ctx.basket`
shows it:

```text
ctx.basket = #{ id, cost, opened_secs_ago,
                legs: [ #{ market_name, side, shares, avg_entry, secs_to_close } ] }
```

or `()` when the viper holds none (built only for a script that mentions
`basket`). `legs` and `cost` cover the legs not yet settled: a leg that
settles before the others leaves the list.

Each leg's book age at entry is recorded, not refused on: a quiet book on a
push feed is still current. A script that wants fresh books bounds
`book_age_ms` itself (`ctx.peers.<id>.<role>.book_age_ms`,
`ctx.watch.<name>.rungs[i].book_age_ms`).

A basket is held to settlement: `exit()` is never called for a leg and a leg
takes no `take_profit`. Each leg settles at its own market's close, at the
venue's resolution; legs may close at different times (a 15-minute leg and
an hourly rung). The basket is open until its last leg settles, and its P&L
is the sum of its legs (unscored if any leg is). A basket does not hold its
squadron at rotation: its legs settle on the squadron's later ticks (the
squadron id outlives a rotation). A squadron stood down with an open basket
settles it when it flies again.

On paper, every leg fills at once, at its ask, on the books of one tick.
That is the best case: **a live basket is sent leg by leg, and a later leg
can move or fail while an earlier one fills.** Read paper basket results as
an upper bound. The ledger keeps each leg's book age at entry so the time
between the legs' prices can be checked.

The Trade Log shows a basket as one row (BASKET, its legs and its cost) that
opens into its legs; the CSV export keeps one line per leg with the basket
and leg number in its last column. The viper card's paper line counts a
basket once.

### Live baskets

A basket runs on paper until both switches are on: the viper's **Live** and its
own **Baskets** switch (Build a Viper, under the Live switch; off by default).
A viper live on single buys keeps its baskets on paper until Baskets is on.
Live baskets run on all three venues.

No venue fills orders on different markets all or none, so a live basket is
**sequential with leg repair**:

1. The legs go out one at a time, thinnest ask first: the leg most likely to
   fail goes before the others create exposure.
2. The first leg is a fill-and-kill buy at its checked limit (fill-or-kill on
   Polymarket International). If it fills only part, that fraction sizes every
   later leg.
3. Every later leg is fill-or-kill at that size: it fills whole or not at all.
4. If a leg fills nothing or its order fails, the basket stops, and the legs
   already bought are repaired by the viper's **If a leg fails** setting:
   - **sell the filled legs** (the default) sells them at the bid, within the
     manifest's `max_sell_slippage`, never more than the account holds;
   - **keep the filled legs** holds them to settlement.

   A leg that cannot be sold is kept: no bid, a sell that fills nothing three
   times, or a sell whose answer was lost. A sell whose answer was lost is
   never retried, because a second sell could open the other side. Either way, a kept leg is one-sided: its card says so, the log
   says so, and Telegram alerts if it is configured.

On Polymarket International every leg is whole shares and fill-or-kill,
including the first: the venue signs a buy for whole shares and fills
fractions over a 5-share minimum. A sale left with less than 0.01 of a share
(a buy that filled a little over its size at a better price) is done. The venue reports a
match before the chain settles it, so each leg waits until the account shows
the fill (up to a minute) before the next leg goes out or a repair sells:

- a fill the account never shows was a phantom: it counts as nothing, the
  basket repairs the legs already bought, and the viper sends no basket for
  five minutes;
- if the account cannot be read at all in that minute, the leg is filed
  `unknown` and alerted, as on the other venues;
- a leg whose holding cannot be read before it is sent is not sent;
- a leg's market must stay open for two minutes plus two minutes per leg, so
  the confirms and a repair fit before the close.

Each leg's order is signed for its own market's exchange (standard or
negative-risk). A repair's loss counts toward the squadron's daily drawdown
figure at once. Settlement of a held leg is booked by the chain sweep from the
leg's row, under the viper, also when the redemption lands first. Neither the squadron's orphan reconcile nor the chain sweep
adopts a basket leg, whether it is held or still being sent.

Before the first leg goes out, the engine checks:

- the whole basket against the viper's cap, including the taker fee to sell
  every leg back;
- each leg's funding pool (on Kalshi, each exchange shard) against what the
  basket needs from it;
- that no position of any viper is open on either side of any leg's market,
  because a venue that nets would fold the leg into that position;
- that no leg is inside its market's last two minutes, so a failed basket
  still has time to sell back.

Only one basket of a viper is sent at a time, across all squadrons. The
squadron's own entry gates also apply: the wind-down, the cooldown after an
order, a held squadron, the ultra-short cutoff and a venue pause.

An order whose answer is lost is checked against what the account holds of
its token. If the account cannot be read either, the leg is marked unknown and
alerted, and a holding there is adopted by the next account sweep.

While a live basket holds a leg on a market, or is still sending one, no other
single buy opens there, on either side. This applies to every viper, the
basket's own included. `ctx.basket` shows a viper's live basket while its
baskets are live.

Each leg held is a position row under the viper, marked with its basket. The
venue's settlement sweep books it at its market's close, and no exit, rotation
or stand-down sells one leg of a basket. **Close Now** on the Positions page
sells one leg. A leg sold back by a repair is booked as a round trip in the
Trade Log. Each leg is written down before its order goes out. After a restart
in the middle of a basket, a leg the account turns out to hold is filed under
the viper, flagged, and held to settlement.

In ghost mode the same steps run against the live books and nothing is sent.
A leg fills no more than its ask showed, and fees are charged as for a real
order.

Baskets need script API level 2.
