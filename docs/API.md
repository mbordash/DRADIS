# REST API and integrations

The engine serves a REST API on `:9000`; the Control Tower, OpenClaw and the MCP server all use it. On the Marketplace image that port answers only on the instance itself.

## REST API endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/status` | GET | Engine, venue and safety state. `other_orders`: resting orders the last start left alone because DRADIS did not place them (count, up to ten markets, when seen; not watched afterwards) |
| `/api/health` | GET | Liveness check |
| `/api/assets` | GET | List initialized asset pools |
| `/api/config` | GET | Current DynamicConfig as JSON |
| `/api/config` | PATCH | JSON merge-patch — hot-reloads strategies |
| `/api/config/schema` | GET | Editable-config field schema |
| `/api/autoscale` | GET | Capital Auto-Scaler: each viper's record per squadron scope, the multiplier it earns, the factor last applied |
| `/api/pnl/history` | GET | P&L snapshots, `?hours=` window (default 24), `?limit=` points spread across it |
| `/api/pnl/span` | GET | Oldest P&L snapshot timestamp, bounds the chart's range control |
| `/api/trades` | GET | Recent completed trades |
| `/api/trades/export` | GET | The complete trade record as CSV: the trade ledger's rows then the paper rows, each block oldest first (`?asset=` as `/api/trades`). Last column `simulated`: empty for a real trade, `ghost` for a ghost-mode or shadow-lane row, `paper` for a script viper's closed paper row; paper rows are added only with `?simulated=1` |
| `/api/trades/stats` | GET | Trade count, wins, losses, realized P&L and fees; `?hours=` limits it to trades booked in that window (default lifetime) |
| `/api/positions` | GET | Current open positions |
| `/api/squadrons` | GET | List all active squadrons |
| `/api/squadrons/{id}` | GET | Get one squadron by id |
| `/api/squadrons/{id}/config` | GET/PATCH | Squadron-specific config |
| `/api/squadrons/deploy` | POST | Queue a new squadron deployment |
| `/api/deployments` | GET | List deployment queue status |
| `/api/deployment/region` | GET | Region + available market types |
| `/api/markets/available` | GET | Fetch markets by type from Gamma API |
| `/api/markets/live` | GET | Live markets for the Markets page (`?market_type=crypto|sports|politics&expiry_window=…`), joined with the squadrons flying them |
| `/api/markets/{id}` | GET | One market: facts, trading state, quotes, resolution once closed, DRADIS's own activity, and the engine's view (verdicts, model reading, bookmaker line) |
| `/api/markets/{id}/book` | GET | Depth per side, where the venue publishes it |
| `/api/markets/{id}/prints` | GET | Recent tape (`?limit=`), where the venue publishes it |
| `/api/markets/{id}/history` | GET | Price history per side (`?hours=`), where the venue publishes it |
| `/api/vipers/scripts…`, `/api/vipers/import…`, `/api/vipers/registry…` | various | Build a Viper: the operator's scripted vipers and the community registry; every route in [Build a Viper](SCRIPTED_VIPERS.md#api) |
| `/api/raptors/scripts…`, `/api/raptors/import…`, `/api/raptors/registry…` | various | Build a Raptor: the operator's scripted raptors, their health rows, Fetch once and the community raptor registry; every route in [Build a Raptor](SCRIPTED_RAPTORS.md#api) |
| `/api/taxonomy/raptors` | GET | Raptor kinds for market class |
| `/api/taxonomy/vipers` | GET | Viper kinds for market class |
| `/api/telemetry` | GET | Live Raptor signal snapshots |
| `/api/llm/recommendations` | GET | Recent LLM Advisor analyses |
| `/api/llm/actions` | GET | AI config-change audit trail (proposed/applied/rejected/…) |
| `/api/llm/actions/{id}/approve` | POST | Approve a proposed AI change (revalidated, then applied) |
| `/api/llm/actions/{id}/reject` | POST | Reject a proposed AI change |
| `/api/setup/autonomy` | GET/PUT | AI autonomy tier, kill switch, breaker reset (admin-gated) |
| `/api/setup/export` | GET | Download portable config bundle — secrets + global/squadron configs (admin-gated) |
| `/api/setup/import` | POST | Restore a config bundle on a new instance; restart applies (admin-gated) |
| `/api/migration/status` | GET | Ledger size, retirement, backup progress, staged or applied restore (admin-gated) |
| `/api/migration/prepare` | POST | Retire this instance (no new orders, squadrons down) and build a full backup (admin-gated) |
| `/api/migration/archive/ticket` | POST | Mint a one-time, one-minute ticket that opens the archive download without the session header, so a browser navigation can stream it to disk (admin-gated) |
| `/api/migration/archive` | GET | Download the latest backup: databases, GBoost models and training data, config bundle (admin session, or `?ticket=` from the route above) |
| `/api/migration/resume` | POST | Clear the retirement and restart so this instance trades again (admin-gated) |
| `/api/migration/restore` | POST | Upload a backup (`?overwrite=true` to replace an instance that has trades); verified and staged (admin-gated) |
| `/api/migration/restore/apply` | POST | Restart and apply the staged restore before any database opens (admin-gated) |
| `/api/migration/restore/discard` | POST | Drop a staged restore (admin-gated) |

All data endpoints accept `?asset=btc` query param to scope to a specific asset pool.

## External Orders

Your own software can send orders through DRADIS under `/api/external/`, with its own key and limits. Off by default. Available from version 2.3.0. The endpoints, and the rules for running it alongside vipers, are in [External Orders](EXTERNAL_ORDERS.md).

## Integrations

### OpenClaw (Natural-Language Control)

```bash
openclaw skills install dradis-tactical-command
```

Monitoring, configuration and, if you turn it on, orders. The skill cannot buy
until you create an [External Orders](EXTERNAL_ORDERS.md) key, switch
External Orders on, and give the skill that key (skill 2.3.0 or later). With the key
it can sell positions opened through External Orders even when the switch is off. DRADIS
enforces your External Orders limits. The skill is told to confirm every config
change and every order with you first, and it never moves funds or deploys a squadron. Skill definition: [`integrations/openclaw/SKILL.md`](../integrations/openclaw/SKILL.md).

| You say                                       | Effect                                                  |
|-----------------------------------------------|---------------------------------------------------------|
| *"Why isn't the sniper trading?"*             | Reads each viper's last evaluation and refusal reasons  |
| *"What has the closing sniper made this week?"* | Returns that strategy's trade stats for the window    |
| *"Show open positions with live quotes"*      | Lists in-flight positions with venue bid/ask            |
| *"Pause GBoost on btc-open"*                  | Proposes the change, applies it after you confirm       |
| *"Switch DRADIS to ghost mode"*               | Proposes the change, applies it after you confirm       |
| *"Buy 5 yes on that market, 42 cents at most"* | With External Orders on: shows the order, sends it after you confirm |

```bash
# .env — enables API key enforcement for OpenClaw
DRADIS_API_KEY=replace-with-a-strong-random-secret
```

To let the skill place orders, set `DRADIS_EXTERNAL_KEY` in your OpenClaw configuration to the key from Setup, Risk & Engine, External Orders. On the Marketplace image, also set `DRADIS_EXTERNAL_URL=https://<your instance>/api/external`. Start in ghost mode.

### MCP Server (Claude Desktop, Claude Code, any MCP client)

Query your running deployment conversationally from any client that speaks the
[Model Context Protocol](https://modelcontextprotocol.io) — 18 read-only tools
covering status and halts, positions, portfolio, trades and the Trade Log, P&L, squadron config, scripted vipers and raptors, telemetry and the AI advisor audit trail.

```bash
cd integrations/mcp && npm install
```

| You ask                                      | Tool used            |
|----------------------------------------------|----------------------|
| *"Why isn't FairValue taking trades?"*       | `get_viper_status`   |
| *"What's my drawdown this session?"*         | `get_pnl_history`    |
| *"Which raptor feeds are offline?"*          | `get_raptor_telemetry` |
| *"Show me every FairValue loss and its exit reason"* | `list_trades` |
| *"Are there pending AI config proposals?"*   | `get_llm_actions`    |

**It runs on your machine, not on the trading box.** The server speaks MCP over
stdio to your client and HTTPS to your DRADIS API, so no new port is opened on
the host holding your wallet keys and your API key never leaves your laptop.

**Read-only by construction.** The server has no code path that issues a
non-GET request, refuses redirects and requires HTTPS. On a live deployment that
code is the guarantee: the API key in your client's config is the engine's full
read-write key. Do not set `DRADIS_READ_ONLY` on a live engine for extra safety —
it is the demo mode and replaces every stored setting with compiled defaults.
Configuration changes and order placement are deliberately not exposed; see
[`integrations/mcp/README.md`](../integrations/mcp/README.md) for setup.
