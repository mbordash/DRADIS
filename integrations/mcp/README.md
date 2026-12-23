# DRADIS MCP Server

Matches DRADIS engine **2.2.1**.

Read-only conversational access to a DRADIS deployment from any MCP client —
Claude Desktop, Claude Code, Copilot CLI, or anything else that speaks the
Model Context Protocol.

Ask *"why isn't the sniper trading?"*, *"what has the closing sniper made this
week?"*, *"what's btc-open's config?"* or *"show me pending AI proposals"* and get
answers from the live engine.

## It runs on your machine, not on the trading box

The server speaks MCP over stdio to your client and HTTPS to your DRADIS API. Nothing is installed on the engine and **no new port is opened** on the
machine holding your wallet keys — its attack surface is exactly what it was.
Your API key stays on your own machine.

## Read-only by construction

**This server has no code path that issues a non-GET request.** There is one
egress function and it hardcodes `GET`. It also refuses redirects, so your API
key is never forwarded to another host, and it requires `https://` (plain
`http://` only for `localhost`), so the key never crosses a network in clear
text.

On a live deployment that code is the guarantee. The `DRADIS_API_KEY` you put in
your client's config is the engine's **full read-write key**, so store that
config as carefully as the key itself. Do not set the engine's
`DRADIS_READ_ONLY` switch to get a second layer: it is the demo mode, and it also
replaces every stored setting with compiled defaults.

Configuration changes, order placement and credential management are not exposed
over MCP. That is deliberate: write access would need a scoped token that does
not exist yet. For confirmed config changes in natural language, use the
OpenClaw skill (`integrations/openclaw`).

Honest footnotes:

- Reading the AI advisor's audit trail (`get_llm_actions`) makes the engine mark
  proposals past their expiry as `expired`. That is bookkeeping, not a config
  change, but it is a write, so that one tool is not marked read-only to your
  client.
- On Polymarket International, `get_portfolio` reads the venue balance with the
  engine's trading credentials on each call. It is a read; do not poll it.
- Log lines (`get_recent_logs`) can contain market names and order details. The
  engine does not log credentials, but there is no redaction layer.
- The engine's live position-quote endpoint, which calls the venue and records
  prices, is deliberately not exposed.

## Install

```bash
cd integrations/mcp
npm install
```

## Configure your client

**Claude Desktop** — `claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "dradis": {
      "command": "node",
      "args": ["/absolute/path/to/DRADIS/integrations/mcp/server.js"],
      "env": {
        "DRADIS_API_URL": "https://your-dradis-host",
        "DRADIS_API_KEY": "your-api-key-if-set"
      }
    }
  }
}
```

**Claude Code:**

```bash
claude mcp add dradis -e DRADIS_API_URL=https://your-dradis-host \
  -e DRADIS_API_KEY=your-api-key -- node /absolute/path/to/integrations/mcp/server.js
```

| Variable | Required | Notes |
|---|---|---|
| `DRADIS_API_URL` | yes | Control Tower API base, `https://` (or `http://localhost`); no credentials, query or fragment |
| `DRADIS_API_KEY` | if set | Sent as `X-API-Key`; omit when the deployment has none |
| `DRADIS_TIMEOUT` | no | Per-request milliseconds, default 15000, minimum 1000 |

Restart the client after editing its config.

## Tools

| Tool | Answers |
|---|---|
| `get_engine_status` | Which market each strategy is on, feed health, **instance-wide halts** |
| `get_viper_status` | **Why isn't it trading?** — per-strategy refusal reasons |
| `get_portfolio` | Collateral, open-position value, total value, unrealized P&L |
| `list_positions` | What's open right now (`scope`: all / pending / confirmed; `asset`) |
| `list_trades` | Recent closed trades with exit reasons (`limit`) |
| `get_trade_stats` | Count, wins, losses, P&L, fees (`hours`, `strategy`, `side`) — follows ghost mode |
| `get_trade_log` | Real, ghost and paper rows with separate totals; filter by strategy and side |
| `get_pnl_history` | Equity curve and drawdown (last 24 h unless `hours` is set) |
| `list_squadrons` | Deployed squadrons, states, markets, strategies |
| `get_squadron_config` | **What a squadron is actually running** (`id`, e.g. `btc-open`) |
| `get_global_config` | The global record: instance-wide settings and the seed for new squadrons |
| `list_scripted_vipers` | Scripted strategies, their parameters and paper summaries |
| `get_paper_trades` | Scripted vipers' paper trades with entry reasons (`script`) |
| `list_scripted_raptors` | Scripted signal feeds and their fetch status |
| `get_raptor_telemetry` | Live built-in signal values and which feeds are connected |
| `get_telemetry_history` | Signal trends (10 minutes by default, up to about an hour) |
| `get_llm_actions` | AI advisor audit trail and pending proposals |
| `get_recent_logs` | Raw engine log lines (`lines`) |

Start with `get_engine_status` and `get_viper_status` for "why" questions, and
`get_trade_log` for "how is it doing" — its `window` totals keep real, ghost and
paper money apart, and its `asset` narrows to one coin on every venue (on Kalshi
and Polymarket US the other tools' `asset` selects the whole account). Large
answers are cut at 100,000 characters, with a note saying so.

## Troubleshooting

**Tools don't appear** — the client only reads its config at startup; restart it.
Check the path in `args` is absolute.

**"Could not reach the DRADIS API"** — the URL is wrong or the host isn't
reachable from your machine. Confirm with
`curl -s $DRADIS_API_URL/api/health`.

**HTTP 401** — the deployment sets `DRADIS_API_KEY` and yours doesn't match.

**"answered with a redirect"** — `DRADIS_API_URL` points at an address that
redirects (often `http://` to `https://`). Use the final `https://` address.
