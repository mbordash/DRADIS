---
name: dradis-tactical-command
description: Real-time supervisor and control interface for the DRADIS prediction-market trading engine (Polymarket International, Polymarket US, and Kalshi). Full support for DRADIS_API_KEY authentication.
homepage: https://github.com/mbordash/DRADIS
user-invocable: true
---

# Skill: DRADIS Tactical Command (v2.2.2)

Monitoring and configuration supervisor for the **DRADIS** prediction-market trading engine. This version matches DRADIS engine **2.2.1**.

> **What's new in v2.2.2**
> - **Corrected:** v2.2.1 suggested running the engine with `DRADIS_READ_ONLY=true` for monitoring. That switch is the demo mode and replaces every stored setting with compiled defaults; never set it on a live deployment.
>
> **What's new in v2.2.1**
> - **Corrected: the global config PATCH changes live trading.** Since engine 1.0.6 (2026-08-29), `PATCH /api/config` writes the global record **and every deployed squadron** by default. Earlier versions of this skill said it only governed the LLM advisor; that is no longer true. See [Which config endpoint to use](#which-config-endpoint-to-use).
> - **Corrected squadron ids.** Every id ends in `-open` (`btc-open`, `eth-open`), or `-open-{name}` for a named squadron. The `-hourly` ids in earlier versions no longer exist.
> - **Corrected: LLM approvals apply to the squadron** the proposal was reasoned about, not to the global record.
> - **Instance-wide fields.** `ghost_mode`, the Helm switches, the daily drawdown limit and every scripted viper's Live switch describe the whole instance: they can only be changed through the global PATCH, and a squadron PATCH of them is silently ignored. See [Field scope](#field-scope).
> - **Refused fields.** The skill now refuses fields that move funds, deploy squadrons or loosen the loss guard; see [Fields this skill never changes](#fields-this-skill-never-changes).
> - **New read tools:** scripted vipers and their paper trades, trade statistics, the unified Trade Log, live quotes for open positions, live markets, Helm intent summary, venue income, scripted raptors, viper updates.
> - The list of [endpoints deliberately not exposed](#endpoints-deliberately-not-exposed) now covers fund transfers, stand-down, Helm intents, script installs, migration and setup.

## About DRADIS

DRADIS is an open-source, low-latency Rust trading engine for prediction markets.
It features built-in and scripted strategies (vipers), scripted signal feeds (raptors), a real-time equity curve, hot-reloaded configuration, and a built-in LLM advisor.

**Project repository:** [https://github.com/mbordash/DRADIS](https://github.com/mbordash/DRADIS)

### Venues

DRADIS builds against exactly one venue at a time (mutually exclusive Cargo features):

| Build | Venue | Notes |
|---|---|---|
| `intl_clob` (default) | Polymarket International | Self-custody; on-chain wallet balance available |
| `us_retail` | Polymarket US | Custodial; no on-chain wallet probe |
| `kalshi` | Kalshi | Custodial; no on-chain wallet probe |

The agent cannot tell which build is running from the venue name alone — call `get_deployment_region` to find out. A few endpoints behave differently per build (noted per tool below).

### Architecture the agent should understand

- A **CAG** (Commander Air Group) runs one or more **Squadrons**, one per market class and asset.
- Each Squadron owns **Raptors** (signal feeds) and **Vipers** (strategies), plus **its own config row**. Strategy execution reads the squadron's row.
- The **global config** row seeds squadrons deployed later, is copied onto every deployed squadron by the default PATCH scope, and is the only home of **instance-wide** fields (see [Field scope](#field-scope)).
- **Ghost mode** (`ghost_mode: true`) is instance-wide: the whole engine simulates fills instead of placing orders. **Scripted vipers** paper-trade unless their Live switch is on.

## Publisher Note (Addressing ClawScan Findings)

ClawScan has flagged two medium-risk items (as expected for any live-trading integration):
- Ability to PATCH live strategy parameters
- Forwarding of a sensitive `DRADIS_API_KEY`

These are intentional and documented. The skill **never** applies config changes without explicit human confirmation.

This skill is **monitoring and configuration only, by design.** It deliberately exposes no tool that opens, closes, or settles a position, moves funds, deploys or stands down a squadron, or installs code. The engine's API offers such endpoints (listed [below](#endpoints-deliberately-not-exposed)); they are omitted, and the config fields that would do the same indirectly are refused (see [Fields this skill never changes](#fields-this-skill-never-changes)), so that no agent turn can place an order by itself, move money, deploy a squadron, or flatten a position. Config changes can still make the engine's own strategies trade differently — that is what the confirmation rules below are for. Perform the omitted actions in the Control Tower UI.

Only run this skill against your own trusted DRADIS instance. The engine has a single API key, and it can write: store it as carefully as any trading credential. Do not set the engine's `DRADIS_READ_ONLY` switch on a live deployment to limit this skill: it is the demo mode, and it also replaces every stored setting with compiled defaults. For read-only access in natural language, use the DRADIS MCP server (`integrations/mcp`) instead.

## Authentication

DRADIS supports optional API key authentication via the `X-API-Key` header.

- Set `DRADIS_API_KEY` in your OpenClaw configuration.
- The skill automatically adds the header to every request.
- Local use works without a key; remote/production use strongly recommends it.

**Public vs. protected routes.** `check_engine_status` (`/api/health`) and `list_assets` (`/api/assets`) are the only unauthenticated routes, so that container health checks can probe them. Every other tool requires the key when `DRADIS_API_KEY` is set. A healthy `/api/health` alongside 401s elsewhere means *the key is wrong*, not that the engine is down — report it that way.

### Error codes the agent must distinguish

| Code | Meaning | What to tell the user |
|---|---|---|
| `401` | Missing/incorrect `X-API-Key` | Configure `DRADIS_API_KEY` to match the engine's env var |
| `403` | The engine runs in read-only demo mode (`DRADIS_READ_ONLY`) and rejects **every** non-GET request | This is a demo instance running compiled defaults; config changes are disabled at the engine, not by the skill |
| `404` (squadron GETs) | Unknown squadron id | Re-read ids from `list_squadrons`; do not retry with a guessed id. **A squadron PATCH never 404s** — see [Applying config changes](#applying-config-changes) |
| `404` (LLM actions) | No such action id | Re-read `get_llm_actions` |
| `409` (LLM actions) | Action is not in `proposed` state, failed apply-time revalidation, or predates squadron-scoped advice | Re-read `get_llm_actions`; the proposal was already handled or is stale |
| `400` | Body was not valid JSON, a value failed type coercion or one of the engine's few validations, or a required query parameter is missing | Show the engine's error text verbatim |
| `500` / `503` | Apply error (an LLM action is then marked `failed`) / database unavailable | Report the error text; do not retry in a loop |

## Safety & Usage Guidelines (Critical)

**This skill controls a live trading system with real money at risk.**
The agent **must** follow these guardrails at all times:

- **Never** apply any configuration change without first explicitly confirming the exact update — field, current value, new value, and **which squadrons it reaches** — with the human user and receiving clear approval.
- Always call `get_config_schema` before proposing a patch, to validate the field name, type, unit, min/max bounds and **scope**. **The engine does not enforce schema bounds on PATCH** (the Control Tower clamps; the API mostly does not), so an out-of-range value will be accepted: the schema check is the only guard. Refuse to send a value outside `min`/`max`.
- Never construct a squadron id. Read ids from `list_squadrons` and use them verbatim.
- Only call tools when the user's request directly relates to monitoring or configuration.
- When reporting numbers, carry the engine's own caveats through: `prices_live: false` in `get_portfolio_value` means positions are marked with stale prices; `get_viper_status` rows older than 120 seconds mean the evaluation loop is not reporting; paper trades are not money and never belong in a P&L total; `null` in `collateral` or `total_value` means unknown, not zero.
- Do not poll. Several reads call the venue with the trading credentials (noted per tool); read once per user question.

### Field scope

`get_config_schema` gives each field a `scope` of `squadron` or `global`. It decides which endpoint can change the field:

| Scope | Examples | Change through | Reaches |
|---|---|---|---|
| `squadron` | most viper thresholds and sizes, `enable_*` flags | `patch_squadron_config` | that squadron only |
| `global` (instance-wide) | `ghost_mode`, `helm_enabled`, `helm_live_enabled`, `helm_max_open_intents`, `max_daily_drawdown_usdc`, `external_orders_enabled`, `external_max_*`, `book_apply_price_changes`, `book_tape_*`, `autoscale_*`, `auto_deploy_*`, `ultra_short_market_enabled`, GBoost training fields, and in `custom_vipers.{name}`: `live`, `max_exposure_usdc`, `schedule`, `baskets_live`, `basket_repair` | `patch_dynamic_config` **only** | **every squadron**, at once or at its next reload, whatever `scope` query you send |

A squadron PATCH of a global field returns `200` with the field unchanged (or echoed on the row while the engine keeps reading the global value). It is not an unknown field: tell the user the field is instance-wide and propose the global change instead, naming every squadron it reaches. `scope=global_only` is **not** a safe way to stage a global field: running squadrons read it from the global row anyway.

### Real-money and exposure fields

Changing any of these **toward** real trading requires the user's own words naming real money for that squadron, viper or the whole instance — a general "yes, apply it" to a batch is not enough:

| Field | Real money when |
|---|---|
| `ghost_mode` (instance-wide) | `false` — the whole engine starts placing real orders |
| `custom_vipers.{name}.live` (instance-wide) | `true` |
| `custom_vipers.{name}.paper_here` (per squadron) | `false` on a squadron where the viper is live |
| `custom_vipers.{name}.baskets_live` (instance-wide) | `true` |
| Any viper on-switch: `enable_*`, `anchor_enabled`, `sniper_enabled`, `bookline_enabled`, `helm_enabled` | `true` while `ghost_mode` is `false` |
| `ultra_short_market_enabled` (instance-wide) | `true` — adds a 15-minute market to every crypto squadron |
| `gboost_planb_exit_posture`, `gboost_planb_auto_adopt`, `trendreversal_mode` | any change — these switch how a strategy holds or exits |

Changing them **away** from real trading (ghost on, live off, viper off) still requires normal confirmation.

**Exposure fields** change how much money is at risk. State the before and after amounts, and the squadrons reached, when proposing them: anything named `*_position_size_usdc`, `*_trade_size_usdc`, `*_quote_size_usdc`, `*_max_exposure_usdc`, `*_contracts`, `*_budget`, `*_held_exposure_usdc`; `custom_vipers.{name}.max_exposure_usdc`, `max_exposure_here_usdc` and `schedule`; `autoscale_enabled`, `autoscale_max_multiplier`, `autoscale_max_order_usdc`. Fields that spend on third-party services (`sports_ledger_*` and the global `bookline_board_lane_enabled` measurement lane, which use the odds feed quota but never trade, `llm_max_output_tokens` for the LLM bill) also need the cost stated.

### Fields this skill never changes

Refuse these, even with confirmation, and direct the user to the Control Tower. The engine bars its own AI advisor from the first and last for the same reasons.

| Field | Why |
|---|---|
| `collateral_sweep_enabled` | Makes the engine sign on-chain wallet transactions (`intl`) — moves funds |
| `auto_deploy_politics`, `auto_deploy_sports` | Makes the engine deploy new squadrons on its own |
| `helm_live_enabled` | Lets recorded Helm intents place real orders |
| `squadron_held`, `held_reviewed` | Arm or hold a squadron, outside the schema |
| `external_orders_enabled` set to `true`, or a higher `external_max_*` | Lets the operator's own software trade the account, or trade more of it. The daily loss limit does not stop that software |
| `max_daily_drawdown_usdc` set to `0` or above the current effective limit | Loosens the account's daily loss guard. `0` means "use the profile's compiled limit", which can be looser; a positive value below the current effective limit tightens it and is allowed with confirmation |

### Applying config changes

The PATCH body is a **flat JSON object containing only the fields to change**. It is *not* wrapped in an `updates` key.

```jsonc
// CORRECT
{"time_decay_position_size_usdc": "8.0", "enable_basis": false}

// WRONG — silently ignored, still returns 200 OK with the UNCHANGED config
{"updates": {"time_decay_position_size_usdc": "8.0"}}
```

Scripted vipers are patched inside `custom_vipers`, naming only the viper and the fields to change; other fields and other vipers are left alone:

```jsonc
{"custom_vipers": {"my_closing_sniper": {"params": {"max_ask": 0.985}}}}
```

Inside `custom_vipers`, a `null` removes things: `{"custom_vipers": {"x": null}}` deletes viper `x`'s settings — and a deleted entry defaults to `enabled: true`, so it can switch a viper the user turned off back on (in paper). A `null` parameter deletes that parameter. **Never send `null` inside `custom_vipers`** unless the user asked to remove those settings.

**Confirm the squadron exists first.** A squadron PATCH to an unknown id does not 404: it creates a new config row from defaults, returns `200` with your value in it, and changes nothing running — and the stray row is then written by every later global patch. Immediately before any squadron PATCH, call `get_squadron` for the id and proceed only on `200` with a `state` that is not stood down (a retired squadron can linger in the list).

The engine merges the body over the current config and **ignores keys it does not recognize**. A misspelled field, or a wrapped body, therefore produces a successful-looking response in which nothing changed.

**Mandatory verification step:** a `200 OK` does **not** mean the change was applied. Both PATCH endpoints return the full resulting config. After every patch, read back the specific field you changed from the response body and confirm it holds the new value. Report success only if it does. If it does not, the field was either unknown (misspelled or wrapped) or instance-wide and sent to a squadron (see [Field scope](#field-scope)); tell the user which, and that the change did not take effect. After a global patch, read back `get_squadron_config` for **every** squadron in `list_squadrons`: a per-squadron write failure is only logged and the call still returns `200`. (The global patch also writes rows of stood-down squadrons that `list_squadrons` no longer shows.) On Kalshi and Polymarket US builds the trading loop picks a changed row up at its periodic reload, about 30 seconds later, even though `get_squadron_config` already shows the new value; on Polymarket International it applies on the next tick.

### Which config endpoint to use

| Goal | Tool |
|---|---|
| Change a **squadron-scope** field on one squadron (size, thresholds, a viper on/off) | `patch_squadron_config` — **the default choice** |
| Change an **instance-wide** field (`ghost_mode`, a scripted viper's Live switch, …) | `patch_dynamic_config` — the only route; reaches every squadron |
| Change a squadron-scope field on **every** deployed squadron at once | `patch_dynamic_config` (default scope) |
| Change a squadron-scope field only for squadrons deployed **later** | `patch_dynamic_config` with `scope=global_only` (never for instance-wide fields) |

`patch_dynamic_config` **reaches every deployed squadron by default.** Before proposing it, call `list_squadrons` and name every squadron the change will reach. If the user asks to change a strategy parameter without naming a squadron, list the squadrons and ask which one — do not fall back to the global endpoint, which would change all of them.

## Example Natural Language Commands

- "What's the current status of DRADIS?"
- "Why isn't DRADIS trading right now?"
- "Show me open positions and live quotes for BTC"
- "What markets is each strategy currently trading?"
- "List the last 10 trades" / "What's the closing sniper's record this week?"
- "How are my scripted vipers doing in paper?"
- "What does the LLM advisor recommend right now?"
- "Are there any AI config changes waiting for my approval?"
- "Show me the last 200 log lines"
- "What's our current latency to the venue?"
- "List my squadrons and their P&L"
- "Show me the btc-open squadron's config"
- "What's my total portfolio value right now?"
- "Can you raise the adverse block threshold on btc-open? Show me the current value first and confirm before patching."

## Configuration

- `DRADIS_API_URL`: Base URL for the engine API (Default: `http://localhost:9000/api`)
- `DRADIS_API_KEY`: API key for authentication (optional locally, **recommended** for remote/production)

---

## Tools

All tools send `X-API-Key: {{DRADIS_API_KEY}}`.

### Engine health & inventory

### 1. check_engine_status
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/health`
- **Response:** the literal text `ok`
- **Note:** Public — succeeds without an API key. Use it to separate "engine down" from "key wrong".

### 2. list_assets
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/assets`
- **Response:** JSON array of asset symbols with an initialized database, e.g. `["btc", "eth", "sol"]`
- **Note:** Public. Includes venue-only databases (e.g. `"kalshi"`) that carry no raptor signal data; `get_telemetry_assets` returns the narrower set that does.

### 3. get_deployment_region
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/deployment/region`
- **Response:** `{"region": "intl" | "us" | "kalshi", "available_types": ["politics", "sports", "crypto"]}`
- **Note:** Call this first when a venue-specific behavior matters.

### 4. get_strategy_status
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/status`
- **Response:** `{"strategy_markets": {…}, "session_started_at": "…", "raptors": {…}, "trading_halts", "venue_trading_paused", "dark_market_feeds", "rotation_loops", "llm_advisor", "odds_feed", "book_tape", …}` — the strategy→market mapping, session id, raptor health, and **instance-wide halts**.
- **Note:** Check `trading_halts` (the daily drawdown limit tripped) and `venue_trading_paused` before answering "why isn't it trading?": an instance-wide halt stops every viper and does not show as a per-viper reason in `get_viper_status`.

### 5. get_viper_status
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/vipers/status`
- **Query Param:** `asset` (optional, e.g. `btc`; omit for all squadrons)
- **Response:** JSON array of `{asset, strategy, last_eval_at, last_eval_secs_ago, last_outcome, last_reason, last_reason_secs_ago, last_signal_at, last_signal_secs_ago, detail, last_buy_refused, last_buy_refused_secs_ago, refusals: [{reason, count, count_since_report, last_detail}]}`
- **Note:** **The per-viper tool for "why isn't DRADIS trading?"** — after checking `get_strategy_status` for instance-wide halts. `last_outcome` is one of `signal | no_signal | idle | error | timeout`. `last_reason` is the named gate that vetoed the most recent entry attempt ("edge below required", "cooldown active"); only instrumented vipers populate it, so `null` means "reports liveness only", not "no veto". In `refusals`, `count` is since the engine started and `count_since_report` since the advisor's last report. Interpretation rules:
  - All vipers evaluating recently with named reasons → the engine is healthy and correctly sitting out. Say so; do not imply a fault. Price-band strategies (such as the closing sniper) routinely go an hour or more without entering in fast markets, because favorites move past their price cap.
  - `last_outcome` of `idle` → the squadron holds no tradeable market right now (between markets, or a venue gap). The engine is alive and waiting; this is NOT a fault — never report idle vipers as stale, errored or dead.
  - `last_eval_secs_ago > 120` → the evaluation loop is not reporting. Flag as a probable fault. This still applies to idle rows: idle is refreshed every tick.
  - `last_outcome` of `error` or `timeout` → flag as a fault regardless of age.
  - The registry is in-memory and empty after a restart, so an absent viper means "not yet evaluated", not "never trades".

### Positions & performance

### 6. get_open_positions
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/positions`
- **Query Param:** `asset` (optional, e.g. `btc`)
- **Response:** JSON array of all open position records (pending + confirmed); without `asset` it spans every database

### 7. get_pending_positions
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/positions/pending`
- **Query Param:** `asset` (**pass it**; without it only the primary database is read, which on Polymarket US is never written — a false "none")
- **Response:** JSON array of positions placed but not yet confirmed by the venue

### 8. get_confirmed_positions
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/positions/confirmed`
- **Query Param:** `asset` (**pass it**, as for `get_pending_positions`)
- **Response:** JSON array of confirmed open positions

### 9. get_position_quotes
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/positions/quotes`
- **Query Param:** `asset` (**required**; `400` without it)
- **Response:** JSON array of `{token_id, bid, ask, mid, age_secs, fetched, settled, …}` — live venue quotes for every open position
- **Side effects:** calls the venue once per open position with the trading credentials (cached for a short TTL) and records the mid on the position row. Read it once per question; never poll it, and never add the `fresh` parameter (it bypasses the cache).
- **Note:** `settled` carries the venue's result for a market that has closed but not yet paid out. `bid: null` with `fetched: true` means the venue has no bid: the position cannot be sold right now. `fetched: false` means the read failed, so empty sides are *unknown*, not "no bid". Prefer this over the position record's mark when the user asks what a position is worth right now.

### 10. get_portfolio_value
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/portfolio`
- **Response:** `{"collateral", "collateral_source", "collateral_age_secs", "positions_value", "total_value", "unrealized_pnl", "position_count", "unpriced_positions", "stranded_collateral", "prices_live"}` (decimal values as strings; `collateral` and `total_value` may be `null` = unknown)
- **Note:** On `intl` builds, `collateral` is read live from the venue's balance API on each call (a venue request with a 10 s timeout — do not poll). On `us` and `kalshi` builds there is no wallet probe, so it falls back to the tracked snapshot. If `prices_live` is `false`, positions are marked at stale prices — say so when quoting `total_value` or `unrealized_pnl`.

### 11. check_session_pnl
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/pnl/history`
- **Query Params:** `asset` (optional), `hours` (optional, **default 24**), `limit` (optional, default 200, clamped 1–2000)
- **Response:** JSON array of `{ts, session_pnl, collateral, total_value}`, newest first
- **Note:** The default answer covers only the last 24 hours — pass `hours` for longer. Omitting `asset` returns the **aggregated** curve across all assets. Pass `asset` explicitly whenever the user asks about one asset.

### 12. get_recent_trades
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/trades`
- **Query Params:** `asset` (optional), `limit` (optional, default 100, clamped 1–500)
- **Note:** A bounded recent window of real (and ghost) trades. **Never sum it for a total** — use `get_trade_stats`. A `limit` above 500 is silently clamped; never claim more trades were returned than the array contains.

### 13. get_trade_stats
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/trades/stats`
- **Query Params:** `asset` (optional), `hours` (optional trailing window; omit for lifetime), `strategy` (optional, the ledger's exact name, e.g. `Script:my_closing_sniper` or `SniperStrategy`), `side` (optional, `yes` | `no`)
- **Response:** `{count, wins, losses, realized_pnl, fees, first_ts, last_ts}`
- **Note:** **Follows the instance's current posture:** while `ghost_mode` is on it counts only ghost (simulated) rows, and while live only real rows. Say which you are reporting. For an unambiguous real-money figure use `get_trade_log`'s `window.real`. Strategy names come from the Trade Log's `strategies` list (tool 14).

### 14. get_trade_log
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/tradelog`
- **Query Params:** `asset`, `hours`, `strategy` (comma-separated exact names), `side`, `paper` (default `true`), `limit` (default 100, clamped 1–500), `before` (the previous page's `next_before`) — all optional
- **Response:** `{rows: [{kind, asset, sort_ts, …row fields}], next_before, limit, window: {hours, since, real, ghost, paper}, strategies: [...]}`
- **Note:** The Control Tower's unified log. `kind` is `trade` (a ledger row; its `ghost` field marks a simulated ghost-mode fill) or `paper` (a scripted viper's paper trade, with `script`, `entry_reason`, `exit_reason`). **Only `trade` rows with `ghost` false are money.** `window` already carries separate `real`, `ghost` and `paper` totals for the page's filters: quote those rather than summing rows, and never combine them into one P&L. `strategies` lists the exact strategy names the other tools accept.

### Squadrons

### 15. list_squadrons
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/squadrons`
- **Response:** JSON array of `{id, asset, name, state, market_name, maker_market_name, ultra_market_name, deployed_at, stood_down_at, stood_down_reason, market_class, underlying, raptors, vipers, market_id}` (optional fields may be absent). Retired squadrons can linger briefly; check `state`.
- **Note:** **The only valid source of squadron ids.** Ids are `{asset}-open` (e.g. `btc-open`, `politics-open`) or `{asset}-open-{name}` for a named squadron. Call this before any other squadron tool.

### 16. get_squadron
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/squadrons/{id}`
- **Path Param:** `id` — a squadron id from `list_squadrons`, e.g. `btc-open`
- **Response:** JSON squadron summary, or 404 if unknown

### 17. get_squadron_config
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/squadrons/{id}/config`
- **Path Param:** `id`, e.g. `btc-open`
- **Response:** flat JSON object of the squadron's config, including `ghost_mode` and its `custom_vipers` map; 404 if no config row exists for that id
- **Note:** **This is what the squadron is actually running** (instance-wide fields shown here mirror the global row). On a read-only instance it returns defaults for any id instead of 404. Otherwise a 404 means the id is wrong or the squadron has never been deployed.

### 18. patch_squadron_config
- **Method:** `PATCH`
- **Endpoint:** `{{DRADIS_API_URL}}/squadrons/{id}/config`
- **Path Param:** `id`, e.g. `btc-open`
- **Payload Type:** `application/json`
- **Body:** a **flat** partial object of only the fields to change, e.g. `{"time_decay_position_size_usdc": "8.0"}`
- **Response:** the full resulting config
- **Safety Note:** Requires explicit user confirmation before executing, and the stricter confirmation in [Real-money and exposure fields](#real-money-and-exposure-fields) for those fields. Before sending: validate field names, bounds and scope with `get_config_schema` (**send only `squadron`-scope fields here**; global ones are silently ignored), and call `get_squadron` for the id, proceeding only on `200` with a state that is not stood down (an unknown id is not refused — it creates a stray row). **Unknown keys are ignored and still return 200** — read the changed field back out of the response and confirm it before reporting success. Applied changes reach the squadron on its next tick on Polymarket International, and at the trading loop's reload (about 30 seconds) on Kalshi and Polymarket US.
- **This is the default tool for changing trading behavior.**

### Global config

### 19. get_current_config
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/config`
- **Response:** flat JSON object of the global config
- **Note:** The global record — the seed for future squadrons and the template the default-scope patch copies onto deployed ones. It can differ from a squadron's live row; to report what a strategy is running, use `get_squadron_config`. Its `custom_vipers` map holds each scripted viper's global `enabled`, `live`, `max_exposure_usdc` and `params`.

### 20. patch_dynamic_config
- **Method:** `PATCH`
- **Endpoint:** `{{DRADIS_API_URL}}/config`
- **Query Param:** `scope` (optional): omitted or `global_and_deployed` = global record **plus every deployed squadron**; `global_only` = global record only (for **squadron-scope** fields this affects only squadrons deployed later; **instance-wide fields reach every running squadron regardless**)
- **Payload Type:** `application/json`
- **Body:** a **flat** partial object, e.g. `{"anchor_min_z": "0.10"}` (sets that threshold on the global record and every deployed squadron)
- **Response:** the full resulting global config
- **Safety Note:** **This changes live trading on every deployed squadron** — always for instance-wide fields, and for squadron-scope fields unless `scope=global_only`. Before proposing it, list the squadrons it will reach and get explicit confirmation for all of them. The [Real-money and exposure fields](#real-money-and-exposure-fields) rule applies to each squadron, and [Fields this skill never changes](#fields-this-skill-never-changes) applies in full. Same unknown-key caveat as `patch_squadron_config`; then read back `get_squadron_config` for **every** squadron (a per-squadron write failure still returns `200`).
- **Do not use it as a fallback when a squadron id is unknown** — ask the user which squadron instead.

### 21. get_config_schema
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/config/schema`
- **Response:** JSON array describing every editable field: `{key, group, scope, enable_key, label, description, type, unit, min, max, step, advanced, clamp_fallback, market_classes, venues}`
- **Note:** `key` is exactly what a PATCH body expects. `scope` (`squadron` | `global`) decides the endpoint — see [Field scope](#field-scope). Use before any PATCH to validate the field name, bounds and scope; the engine itself does not enforce `min`/`max`. A field absent from the schema (such as `squadron_held`) must not be patched. Scripted-viper parameters are not in this schema; their names, types and bounds come from the viper's manifest (`list_scripted_vipers`).

### Scripted vipers & raptors (read-only)

### 22. list_scripted_vipers
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/vipers/scripts`
- **Response:** `{scripts: [{name, strategy, version, manifest, paper, running_on, provenance, saved_at, digest}], broken: [...], squadrons: [...], venue}`
- **Note:** `manifest.params` gives each parameter's type, default and bounds. `paper` is the viper's paper-trading summary (`closed`, `wins`, `pnl`, `fees`); it is simulated, not money. Whether a viper trades real money is not shown here: it needs `custom_vipers.{name}.live` true (global), `paper_here` false on that squadron, the instance out of ghost mode, and the squadron not held. `broken` lists scripts that failed to load — report them as faults.

### 23. get_paper_trades
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/vipers/paper-trades`
- **Query Params:** `limit` (optional, default 200, clamped 1–1000), `asset` (optional), `script` (optional, a viper name)
- **Response:** JSON array of paper trades, newest first: `{script, squadron_id, market, side, opened_at, close_time, entry_price, shares, entry_fee, entry_reason, closed_at, exit_price, exit_reason, pnl, …}`
- **Note:** Paper trades are simulated. Never add them to real P&L. `limit` applies per script per coin, so the array can be longer than `limit`.

### 24. get_viper_updates
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/vipers/updates`
- **Response:** `{enabled, checked_at, error, notices: [...], engine}` — installed community vipers with a newer version, or whose version was withdrawn
- **Note:** Informational. Installing an update is done in the Control Tower.

### 25. list_scripted_raptors
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/raptors/scripts`
- **Response:** `{raptors: [{name, version, status, in_force, consumers, settings, manifest, provenance, saved_at, digest}], broken: [...], limits: {...}, venue}`
- **Note:** `status` carries each raptor's fetch health. Never ask for or repeat raptor secrets; this route does not return them.

### LLM advisor

### 26. get_llm_recommendations
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/llm/recommendations`
- **Query Params:** `asset` (optional), `limit` (optional, default 10, clamped 1–50)

### 27. get_llm_actions
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/llm/actions`
- **Query Param:** `limit` (optional, default 100, clamped 1–500)
- **Response:** JSON array of the AI action audit trail, newest first: `{id, batch_id, ts, expires_at, model, tier, ghost_mode, field, from_value, to_value, clamped, delta_pct, reason, status, status_detail, squadron_id, …}`
- **Side effect:** each call marks proposals past `expires_at` as `expired`.
- **Note:** `status` is one of `proposed | applied | rejected | expired | reverted | failed` (approval goes straight to `applied`). Rows with `status: "proposed"` are awaiting human approval. Depending on the configured autonomy tier the engine may have **already applied** changes on its own (`status: "applied"`) — surface those when the user asks what changed.

### 28. approve_llm_action
- **Method:** `POST`
- **Endpoint:** `{{DRADIS_API_URL}}/llm/actions/{id}/approve`
- **Path Param:** `id` — the numeric action id from `get_llm_actions`
- **Safety Note:** This applies a live config change **to the squadron named in the proposal's `squadron_id`**. Requires explicit user confirmation, quoting the squadron, the field, the from→to values, and the LLM's stated reason; the [Real-money and exposure fields](#real-money-and-exposure-fields) rule applies. The engine revalidates the proposal against that squadron's *current* config and returns `409` if it is no longer valid, or if the proposal predates squadron-scoped advice — report that as "the proposal went stale", not as an error to retry. **A 409 also marks the proposal `rejected`**, so the attempt itself ends it. The applied value can be re-clamped to the schema bounds: read `to_value` back from the response and tell the user if it differs from what they confirmed. Proposals touching instance-wide fields can never be approved this way.

### 29. reject_llm_action
- **Method:** `POST`
- **Endpoint:** `{{DRADIS_API_URL}}/llm/actions/{id}/reject`
- **Path Param:** `id`
- **Note:** Only `proposed` actions can be rejected (`409` otherwise). Rejections feed the model's negative-example corpus.

### Telemetry, markets & diagnostics

### 30. get_telemetry
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/telemetry`
- **Response:** live raptor signal snapshot keyed by asset — connection flags plus `oracle_price`, `velocity_5s`, `velocity_1s`, `acceleration`, `drift_60m`, `drift_10m`, `funding_rate`

### 31. get_telemetry_history
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/telemetry/history`
- **Query Params:** `asset` (optional, defaults to the primary asset), `limit` (optional, defaults to the full retained window ≈ 1 hour)
- **Response:** JSON array of telemetry samples, oldest → newest

### 32. get_telemetry_assets
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/telemetry/assets`
- **Response:** JSON array of assets that actually have raptor telemetry — a narrower set than `list_assets`

### 33. get_live_markets
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/markets/live`
- **Query Params:** `market_type` (**required**: `crypto` | `sports` | `politics`), `expiry_window` (optional), `min_liquidity` (optional)
- **Response:** `{as_of, markets: [{market_id, question, end_date, accepting_orders, market_class, squadron_asset, squadron_id, …}]}`
- **Note:** The venue's browse list plus the markets squadrons are flying. Most rows have `squadron_id: null` (no squadron trades them); a non-null `squadron_id` marks a market a squadron covers. Calls the venue's discovery (cached about 20 s).

### 34. get_available_markets
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/markets/available`
- **Query Params:** `market_type` (**required**: `crypto` | `sports` | `politics`), `expiry_window` (optional: `1h` | `4h` | `24h` | `7d` | `30d` | `90d` | `1y` | `2y`; default varies by type), `min_liquidity` (optional, default 500)
- **Response:** `{"markets": [...]}` — candidate markets for deployment
- **Note:** Informational only; calls the venue's discovery on every request (uncached), so do not repeat it. This skill exposes no deployment tool; deploy from the Control Tower UI.

### 35. get_logs
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/logs`
- **Query Param:** `tail` (optional, default 500, clamped 1–2000)
- **Response:** `{"count": n, "lines": [...]}` from the in-memory ring buffer, oldest first
- **Note:** Log lines print in US/Eastern. They may contain market names and order details; quote only what is relevant.

### 36. get_latency
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/latency`
- **Response:** rolling round-trip latency from the engine host to the trading venue

### 37. get_venue_income
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/venue-income`
- **Response:** `{supported, last_polled_at, total, session, by_kind, count, rows}` — venue rewards and rebates credited to the account
- **Note:** Only Polymarket International reports income. `supported: false` means this venue build does not; say so rather than reporting zero.

### 38. get_helm_summary
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/helm/summary`
- **Response:** `{total, open, resolved, calibration_min_resolved, calibration_visible, calibration}` — counts of the operator's Helm intents (recorded convictions a strategy acts on) and their calibration
- **Note:** Read-only summary. Creating, acknowledging or canceling intents is done in the Control Tower.

### Taxonomy & deployment inventory (read-only)

### 39. get_taxonomy_raptors
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/taxonomy/raptors`
- **Query Param:** `market_class` (**required**, e.g. `crypto`, `sports`, `politics`)
- **Response:** JSON array of `{id, display, implemented}`

### 40. get_taxonomy_vipers
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/taxonomy/vipers`
- **Query Param:** `market_class` (**required**)
- **Response:** JSON array of `{id, display, venue_agnostic}`

### 41. get_deployments
- **Method:** `GET`
- **Endpoint:** `{{DRADIS_API_URL}}/deployments`
- **Response:** JSON array of deployment requests with status: `{id, market_id, market_type, raptors, vipers, status, squadron_id, error, created_at}`

---

## Endpoints deliberately NOT exposed

These exist on the engine API and are omitted on purpose. If a user asks for them, explain that the skill is monitoring-and-configuration only and direct them to the Control Tower UI.

| Endpoint | Why omitted |
|---|---|
| `POST /api/positions/manual-exit` | Places a real exit order (Close Now; every venue) |
| `DELETE /api/positions/{token_id}` | Removes a tracked position |
| `POST /api/positions/sync` | Mutates position records from chain state (`intl` builds only) |
| `POST /api/squadrons/deploy`, `POST /api/deployments/{id}/retry`, `POST /api/deployments/{id}/dismiss` | Commits capital to a new market, or changes the deployment queue |
| `POST /api/squadrons/{id}/stand-down` | Stops a squadron: cancels its orders, may flatten its positions, and switches auto-deploy off |
| `POST /api/venue/collateral-pools/transfer`, `PUT /api/venue/collateral-pools/allocation` | Moves funds between venue collateral pools (Kalshi shards) |
| `/api/helm/intents` (POST, and every `/api/helm/intents/{id}/*` action) | Records or changes a conviction a strategy places real orders on |
| `PUT`/`DELETE /api/vipers/scripts/{name}`, `POST /api/vipers/import`, `POST /api/vipers/scripts/{name}/dry-run`, `…/reset-state` | Installs, changes or removes strategy code and state |
| `PUT`/`DELETE /api/raptors/scripts/{name}`, `PATCH …/settings`, `POST /api/raptors/import`, `…/fetch-once`, `…/reset-state` | Installs or changes signal feeds and their credentials |
| `/api/migration/*` | Exports, prepares and restores the whole engine database |
| `/api/setup/*` (credentials, autonomy, profiles, admin, venue, acknowledge, import/export, restart), `POST /api/auth/login` | Reads and writes venue credentials, AI autonomy policy and admin tokens; restarts the engine |
| `GET /api/trades/export`, `GET /api/vipers/scripts/{name}/export`, `GET /api/raptors/scripts/{name}/export` | Bulk exports; download from the UI instead |
| `PATCH /api/config?squadron={id}` | Alias of the squadron PATCH; use `patch_squadron_config` |
| Script and raptor validate / import-check POSTs, registry GETs, `GET /api/vipers/scripts/{name}` (source) | Code installation flow; registry reads fetch from the network |
| `GET /api/venue/collateral-pools`, `GET /api/autoscale`, `GET /api/markets/{id}` and its `book` / `history` / `prints` | Not needed for supervision; available in the Control Tower |
