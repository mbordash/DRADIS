# Build a Raptor

A raptor is a signal source: it reads an external provider and publishes a
few numbers the vipers can trade on. The engine's own raptors (Binance price,
funding, derivatives, the Alpaca feeds, the sports board) are compiled in. A
*scripted raptor* is one you write and save, without a rebuild, the way a
[scripted viper](SCRIPTED_VIPERS.md) is: a short Rhai script and a manifest on
the data volume, hot-reloaded on save, exported and imported as a bundle.

A scripted raptor polls one REST endpoint on one host, on a schedule, under a
daily request budget, and publishes a map of declared fields. Script vipers
read it as `ctx.signals.<name>`. Nothing else reads it in this version: the
compiled vipers do not, and a raptor cannot place an order, touch a position
or change a setting. Its only effect is a map of numbers a script may look at.

## The safety model, first

A raptor reaches out from a box that holds your venue keys, so the script is
given the smallest possible job and the engine does everything that touches
the network. These rules are enforced at validate, save and import time and
again on every poll; a manifest that breaks one does not run.

- **One host, over HTTPS, named in the manifest.** The script returns a path
  and a query; the engine builds the URL on the manifest's host. There is no
  way to name another host from the script.
- **Only the paths on the manifest's list.** `paths` is an allowlist, exact or
  prefix (`/api/v1/*`). A path off the list is refused before any request.
- **Public addresses only.** The host is resolved once, every address is
  checked (loopback, private, link-local, the cloud metadata range,
  multicast, IPv4-mapped and the other reserved ranges are refused) and the
  connection is pinned to those addresses. Redirects are not followed. The
  operator's proxy settings are ignored, so a proxy never sees the key.
- **GET only, no body, JSON only.** The answer is read in chunks up to the
  manifest's byte cap (default 256 KB, at most 1 MB) with a 10 s timeout,
  parsed as JSON by the engine (20,000 values, 32 levels deep at most), and
  handed to the script as a map. A non-2xx answer is never parsed.
- **The secret is named, never seen.** The manifest names a secret and the
  header it rides in; the engine reads the value from Setup and sends it. The
  script, the bundle, the logs, the page and every error message never carry
  it. A raptor may name only a `RAPTOR_<NAME>` secret or one of the keys on
  Setup's raptor panel; the venue keys, the Telegram token and the engine's
  own keys are refused by name.
- **Budget the engine enforces.** A poll interval (floor 30 s), a daily cap
  (at most 2,880 requests a UTC day), counted per raptor and per host and
  persisted across restarts; one request in flight per raptor; doubling
  backoff on 429 and 5xx up to an hour. "Fetch once" on the page counts too,
  because the provider counts it.
- **Bounded output.** `parse` may return only the fields the manifest
  declares, each of its declared type; a `string` field is cut to 64
  characters. Anything else is a refusal and the poll fails.
- **The same sandbox as vipers.** No files, network, clock, modules, `eval`
  or `sleep`; an operation cap (two million, enough to walk a large body);
  a 64 KB cap on the `this` state kept between polls.

Without a saved raptor in `data/raptors/` nothing polls (browsing the Community card only records the registry index time there).

## Quick start

1. Open **Build a Raptor** in the Control Tower (beside Build a Viper). Either
   browse the **Community** card and review a published raptor (its host,
   secret and cadence are listed before you open it), or pick the blank
   starter and set the host, the paths, the fields and, if the provider wants
   a key, the secret's name and header.
2. Give the engine the key under the name the manifest uses. A `RAPTOR_...`
   key is set from the raptor's Settings tab or from the Setup page's Raptor
   secrets panel (it is stored in the same managed secrets file as the venue
   keys and applies at once); a compiled raptor's key (`ODDS_API_KEY`, the
   Alpaca pair) is set on its Setup card as before.
3. **Fetch once.** The page shows the request made, the status, the bytes,
   the time and the parsed fields, or the refusal. This spends one request
   of the day's cap.
4. **Save.** The raptor polls within a second and then on its interval. Its
   health row shows the feed age, requests used today, the last status and
   the last error.
5. In a script viper, read `ctx.signals.<name>.<field>`, and declare what
   you read in the viper manifest's `requires_signals` so its card can say
   whether the raptor is providing it.

## The manifest

```json
{
  "name": "tennis_live",
  "display_name": "Tennis Live Score",
  "description": "Live tennis event state from livetennisapi.com.",
  "host": "api.livetennisapi.com",
  "scheme": "https",
  "secret": { "name": "RAPTOR_LIVETENNIS_KEY", "header": "authorization", "scheme": "Bearer" },
  "paths": ["/api/public/v1/matches"],
  "poll_secs": { "default": 900, "min": 60 },
  "daily_request_cap": 96,
  "max_response_bytes": 262144,
  "fields": {
    "num_live":    { "type": "int",    "description": "live matches in the sample" },
    "break_point": { "type": "bool" },
    "match_label": { "type": "string" }
  },
  "params": {
    "tour": { "type": "string", "default": "", "description": "atp, wta or blank for all" }
  }
}
```

- `name`: 3-32 characters of a-z, 0-9 and `_`, starting with a letter. The
  file stem and the `ctx.signals` key.
- `host`: a lowercase DNS name, nothing else: no scheme, port, path or
  address. `scheme` is always `https`.
- `secret` (optional): `name` is `RAPTOR_<NAME>` (A-Z, 0-9, `_`) or a key the
  Setup raptor panel manages (`ODDS_API_KEY`, the Alpaca pair). `header` is `authorization` with a `scheme` (`Bearer`), or a
  custom `x-...` header carrying the bare value. No other header, and no
  query-string secrets: a provider that wants `?apiKey=` cannot be used.
- `paths`: at least one; `/exact`, `/prefix/*`, or `/*` for every path on
  the host. Shown before an import.
- `poll_secs.default`: the interval, at least `min` and at least 30.
- `daily_request_cap`: 1 to 2,880.
- `max_response_bytes` (optional): default 262,144, at most 1,048,576.
- `fields`: what `parse` may return. Types `int`, `decimal`, `bool`,
  `string` (64 characters). The names `feed_age_secs`, `fetched_at`,
  `stale`, `status` and `healthy` are the engine's.
- `params`: `decimal`, `int`, `bool` or `string` (256 characters), read as
  `ctx.params.<name>`. The defaults are the values in force; edit the
  manifest to change them.
- `api_version`, `origin`: as for vipers.

## The script

```rhai
fn request(ctx) {
    let q = #{ status: "live" };
    if ctx.params.tour != "" { q.tour = ctx.params.tour; }
    #{ path: "/api/public/v1/matches", query: q }
}

fn parse(ctx, body) {
    let live = body.data;
    if live.len() == 0 { return #{ num_live: 0 }; }
    let m = pick(live, this.tracked);     // sticky on the id kept in `this`
    this.tracked = m.id;
    #{ num_live: live.len(), break_point: m.points == "30-40", match_label: m.label,
       stale: ctx.now_secs - m.score_ts > 600 }
}
```

- `request(ctx)` runs once per poll and returns `#{ path, query }`. `query`
  is optional; its keys are `a-z`, `0-9` and `_`, its values strings, numbers
  or bools (unit values are left out). Everything is encoded by the engine.
- `parse(ctx, body)` receives the JSON answer as script values: objects are
  maps, arrays are arrays, whole numbers ints, other numbers decimals,
  strings strings, `null` is `()`. It returns a map of declared fields. A
  field left out is simply absent to vipers. `stale: true` says the sample is
  too old to act on: vipers then read `()` for this raptor and the health row
  says stale.
- `ctx` carries `name`, `params`, `now_secs`, `poll_secs`, and in `parse`
  also `status`, `bytes` and `elapsed_ms` of the answer.
- `this` is kept between polls, one per raptor (a raptor runs once per
  instance, not per squadron). It survives a save and is cleared by an import
  that replaces the script, by Reset state, and when it grows past 64 KB.
- Helpers: `to_decimal`, `min`, `max`, `clamp`, and `parse_rfc3339(s)`, which
  turns a provider's RFC 3339 timestamp into Unix seconds (or `()`), so
  `ctx.now_secs - parse_rfc3339(body.updated_at)` is a sample's age. The vipers'
  market helpers (`taker_fee`, `round_tick`, `norm_cdf`) are not here; a raptor
  has no market.

## The template and the community registry

The engine ships one starter, **Blank raptor**: the two functions, a
placeholder host, two fields. Worked examples against real providers are
community raptors, not templates: their source lives in
[dradis-contrib](https://github.com/mbordash/dradis-contrib) under
`raptors/<publisher>/<name>/`, a maintainer publishes each version signed to
`https://dradis.live/api/raptors/`, and the **Community** card on Build a
Raptor lists them. The first is **Tennis Live Score** (`mbordash/tennis_live`):
one tracked live match from livetennisapi.com (sets, games, serving side,
break point, tiebreak, score age, match label) with `RAPTOR_LIVETENNIS_KEY`.
It replaced the compiled tennis raptor that DRADIS carried until 1.9.9, field
for field; observe-only, no viper trades on it.

The registry works like the viper one, under the same trusted keys, at its own
origin: a signed `index.json` the engine refuses when older than one it has
already seen, and an immutable signed bundle per version. Every signed raptor
document carries `kind: raptor` inside what the signature covers, so a viper
document can never be read as a raptor one or the other way round. The
signature covers the content digest, and the digest covers the host, the path
allowlist, the secret's name and header, the poll floor and the daily cap:
a published raptor edited to call anywhere else no longer verifies. Browsing
and reviewing fetch from the compiled-in origin only, on your action; the
import itself goes through the same review, the same network confirmation and
the same route as a file. A yanked version is refused with the registry's
reason, and an installed copy of a withdrawn version is flagged in the card.

## What vipers see

`ctx.signals.<name>` is a map of the raptor's published fields plus
`feed_age_secs`, or `()`. It is `()` while the raptor has not fetched yet,
after a failed poll, when `parse` said `stale: true`, when the last good sample
is older than three poll intervals, and when the budget for the day is spent.
A script must test for `()` the way it does for `ctx.oracle`; a comparison with
`()` is false, never an error.

A viper manifest may list what it reads in `requires_signals`, as
`raptor_name` or `raptor_name.field`. This is display: the viper card and the
Build a Viper page say which are provided here. The script still reads `()` for
a missing one.

## Saving, health and budget

- Saving is all-or-nothing and the next poll is due at once. Until that poll
  lands, vipers read `()` rather than the previous version's fields.
- The health row shows: healthy, stale, over budget, whether the named secret
  is set, when the last sample was fetched and how old it is, the last HTTP
  status, the last error (secret scrubbed), failures in a row, the next poll,
  requests used today of the cap.
- Requests are counted per raptor and per host per UTC day, in the primary
  database (`raptor_budget`), so a restart does not grant a fresh day. Two
  raptors on one host share the host's allowance (the larger of their caps).
- Deleting a raptor removes its signal; vipers that declared it read `()`.
  Its `RAPTOR_...` secret stays in the secrets file (so a reinstall keeps its
  key) and shows as orphaned on the Setup page's Raptor Secrets panel until
  you clear it there.

## Settings: the operator's values over the manifest

The manifest is the author's and is replaced whole by a save or a community
update. What the operator changes lives apart from it, in
`data/raptors/<name>.settings.json`, and survives both: the raptor's
**Settings** tab (the counterpart of a scripted viper's).

- **Pause / resume.** Paused, no request leaves the box and vipers read `()`
  for the raptor; the script, its memory and the settings stay. Resuming
  polls at once.
- **Secret.** Set, replace or clear the `RAPTOR_...` key the manifest names.
  Same managed secrets file as before; this tab is its front door, the Setup
  page's Raptor Secrets panel lists every raptor key in one place.
- **Poll interval.** Between the author's `poll_secs.min` (and the engine's
  30 s floor) and a day; left blank, the manifest default.
- **Daily request cap.** Only lower than the manifest's: the author's cap is
  a promise about the provider, and the import confirmation showed it.
- **Parameters.** Values over the manifest defaults, checked against each
  parameter's type and range when saved and again each time they are read:
  an override a later version of the raptor no longer declares, or no longer
  admits, falls back to the default and the tab lists it as not in force.

Everything is checked before anything changes; a refused save changes
nothing. A change is in force at the next poll, no restart. An import that
replaces the raptor keeps the settings too, paused included. Fetch once runs
under the same values, so a test run sees what the scheduler will use, and
it works while the raptor is paused.

## Backups and bundles

Scripted raptors live in `data/raptors/` and ride in the instance backup and
restore beside the vipers. Export gives a bundle file
(`<name>.dradis-raptor.json`, format 2); import shows the host, the paths, the
secret it wants, the poll floor and the daily cap before anything is saved. A
raptor bundle cannot be imported as a viper, and a build older than 2.0
refuses it with a clear message. A bundle fetched from the community registry
carries its signature; imported from a file, the same signature is checked
against the same keys and the raptor is labeled signed, or refused if the file
was changed after publishing.

## API

| Method | Path | |
|---|---|---|
| GET | `/api/raptors/scripts` | Raptors with their health rows and the vipers that read them, raptors that failed to load, the engine's limits |
| GET | `/api/raptors/scripts/templates` | Starter templates |
| POST | `/api/raptors/scripts/validate` | `{ manifest, source }` → problems |
| GET | `/api/raptors/scripts/{name}` | Manifest, source, version, health row |
| PUT | `/api/raptors/scripts/{name}[?create=true]` | Save; `create` refuses an existing name |
| DELETE | `/api/raptors/scripts/{name}` | Delete; the response names the vipers that declared it |
| POST | `/api/raptors/scripts/{name}/fetch-once` | `{ source?, manifest? }` → one real request through every rule, against a copy of the state, published to no one; counts against the cap |
| POST | `/api/raptors/scripts/{name}/reset-state` | Clear the raptor's memory |
| GET | `/api/raptors/scripts/{name}/settings` | The operator's settings, what they put in force (interval, cap, every parameter, overrides passed over) and the manifest's bounds |
| PATCH | `/api/raptors/scripts/{name}/settings` | `{ paused?, poll_secs?, daily_request_cap?, params? }`: fields left out keep their value, `null` clears an override, `params` merges key by key; refused whole (422) on any problem |
| GET | `/api/raptors/scripts/{name}/export` | The raptor as a bundle file |
| POST | `/api/raptors/import/check` | `{ bundle, name? }` → what an import would do, with the host, paths, secret and budget to confirm |
| POST | `/api/raptors/import` | `{ bundle, name?, replace? }` → import; it polls within a second |
| GET | `/api/raptors/registry` | The signed community index: each raptor's host, secret, cadence, fields and versions, the newest version this build can run, and the local copies imported from it |
| GET | `/api/raptors/registry/{publisher}/{name}/{version}` | One published version, checked against its signature and the index (404 unlisted, 410 yanked, 502 unreachable or tampered). Read-only: import is the step above |

## Troubleshooting

- **"refused: path ... is not on this raptor's allowlist"**: add the path to
  `paths`, or return one that is. Nothing was sent.
- **"... resolves to ... a private address"**: the host points inside your
  network or at the box. A raptor may call public addresses only.
- **"the provider answered 401"** with the secret set: the header or scheme
  is not what the provider wants; check `header` and `scheme`.
- **Secret shows "not set"**: set it under exactly the manifest's name, from
  the raptor's Settings tab or the Setup page's Raptor secrets panel for a
  `RAPTOR_...` key, or on the compiled raptor's Setup card for one of its keys. The requests go without it until then. A backup carries
  `RAPTOR_...` keys with the other secrets, so a restore keeps them.
- **"daily cap reached"**: the raptor waits for the next UTC day. Raise
  `daily_request_cap` (up to 2,880) or lengthen the poll.
- **Vipers read `()`** although the health row is green: check `stale` and
  the feed age; a sample older than three polls reads as `()`.
