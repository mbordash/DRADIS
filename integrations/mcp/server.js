#!/usr/bin/env node
// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS MCP server — read-only conversational access to a DRADIS deployment.
// Copyright (C) 2026 Michael Bordash
//
// This file is part of DRADIS. DRADIS is free software: you can redistribute it
// and/or modify it under the terms of the GNU Affero General Public License,
// version 3, as published by the Free Software Foundation.

/**
 * Runs on the OPERATOR'S machine, not on the trading box.
 *
 * It speaks MCP over stdio to the client (Claude Desktop, Claude Code, …) and
 * plain HTTPS to a DRADIS API. That direction matters: the engine opens no new
 * port, its attack surface is unchanged, and the API key stays on the operator's
 * machine rather than being handed to a remote listener sitting next to wallet
 * keys.
 *
 * READ-ONLY BY CONSTRUCTION. `apiGet` is the only request function in this file
 * and it hardcodes GET; there is no code path that can issue a mutating request.
 * On a real deployment this code is the only guarantee: the API key in the
 * client's config is the engine's full read-write key. (The engine's
 * DRADIS_READ_ONLY switch is a demo mode that also replaces all stored config
 * with compiled defaults, so it is not a hardening option for a live box.)
 *
 * Two GETs on the engine have small server-side effects, and the tool set is
 * chosen around them:
 *   - GET /api/llm/actions marks proposals past their expiry as `expired`
 *     (bookkeeping only; exposed, and disclosed in its description).
 *   - GET /api/positions/quotes calls the venue with the trading credentials
 *     and records the mid on each position row (NOT exposed).
 *   - GET /api/portfolio on the Polymarket International build reads the
 *     venue's balance with the trading credentials on every call (a read; no
 *     write). Kalshi and Polymarket US builds do not call the venue here.
 * Endpoints that run venue discovery on every call (/api/markets/available)
 * are not exposed either.
 *
 * Matches DRADIS engine 2.2.1.
 *
 * Configuration (environment):
 *   DRADIS_API_URL   e.g. https://dradis.example.com  (required)
 *   DRADIS_API_KEY   sent as X-API-Key when the deployment sets one (optional)
 *   DRADIS_TIMEOUT   per-request milliseconds, default 15000
 */

import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";

const VERSION = "2.2.1";
const API_KEY = process.env.DRADIS_API_KEY || "";
// Large answers (2,000 log lines, a full config) are cut here so one tool call
// cannot flood the client's context. The cut is announced, never silent.
const MAX_CHARS = 100_000;

function fail(msg) {
  console.error(`dradis-mcp: ${msg}`);
  process.exit(1);
}

/**
 * Validate DRADIS_API_URL once, at startup, so a bad value fails loudly here
 * instead of on every tool call. https is required except for loopback hosts:
 * the X-API-Key header is the engine's full read-write key and must not cross
 * a network in clear text. Credentials, queries and fragments in the base are
 * refused (they would be echoed in error text or silently mangle every path).
 */
function parseBase(raw) {
  if (!raw) fail("DRADIS_API_URL is not set. Point it at your Control Tower API, e.g. https://dradis.example.com");
  let u;
  try { u = new URL(raw); } catch { fail("DRADIS_API_URL is not a valid URL (include https://)."); }
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(u.hostname);
  if (u.protocol !== "https:" && !(u.protocol === "http:" && loopback)) {
    fail("DRADIS_API_URL must use https:// (http:// is allowed only for localhost), because the API key would travel in clear text.");
  }
  if (u.username || u.password) fail("DRADIS_API_URL must not contain a username or password; use DRADIS_API_KEY.");
  if (u.search || u.hash) fail("DRADIS_API_URL must not contain a query string or fragment.");
  return (u.origin + u.pathname).replace(/\/+$/, "");
}

const BASE = parseBase(process.env.DRADIS_API_URL || "");
const TIMEOUT = (() => {
  const t = Number(process.env.DRADIS_TIMEOUT || 15000);
  return Number.isFinite(t) && t >= 1000 ? t : fail("DRADIS_TIMEOUT must be a number of milliseconds, at least 1000.");
})();

/**
 * The single egress point. Hardcoded GET — see the read-only note above.
 *
 * Redirects are refused rather than followed: fetch forwards custom headers
 * such as X-API-Key across a cross-origin redirect, so following one could hand
 * the key to another host.
 *
 * Errors come back as { text, isError: true } rather than thrown, so the model
 * sees the reason (unreachable host, 401, 404) and the client sees a failure.
 */
const ok = (text) => ({ text, isError: false });
const err = (text) => ({ text, isError: true });

async function apiGet(path, query = {}) {
  const url = new URL(BASE + path);
  for (const [k, v] of Object.entries(query)) {
    if (v !== undefined && v !== null && v !== "") url.searchParams.set(k, String(v));
  }
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), TIMEOUT);
  try {
    const res = await fetch(url, {
      method: "GET",
      headers: API_KEY ? { "X-API-Key": API_KEY } : {},
      redirect: "error",
      signal: ctl.signal,
    });
    const body = await res.text();
    if (!res.ok) {
      return err(`DRADIS API returned HTTP ${res.status} for ${path}.` +
        (res.status === 401 ? " Check DRADIS_API_KEY." : "") +
        (body ? `\n${body.slice(0, 500)}` : ""));
    }
    // Pass JSON through untouched. Re-shaping it here would silently drift from
    // the API and give the model a stale mental model of the system.
    if (body.length > MAX_CHARS) {
      return ok(body.slice(0, MAX_CHARS) +
        `\n\n[dradis-mcp: response truncated at ${MAX_CHARS} of ${body.length} characters, so the JSON above is incomplete; ` +
        "ask for a smaller limit or a narrower filter]");
    }
    return ok(body);
  } catch (e) {
    if (e.name === "AbortError") {
      return err(`Request to ${path} timed out after ${TIMEOUT}ms. Is the deployment reachable?`);
    }
    const cause = e.cause ? ` (${e.cause.code || ""}${e.cause.code ? ": " : ""}${e.cause.message || ""})` : "";
    return err(`Could not reach the DRADIS API at ${BASE}: ${e.message}${cause}` +
      (String(e.cause?.message || e.message).includes("redirect")
        ? " The server answered with a redirect, which this client refuses; set DRADIS_API_URL to the final https address."
        : ""));
  } finally {
    clearTimeout(timer);
  }
}

const int = (d, minimum, maximum) => ({ type: "integer", description: d, minimum, maximum });
const str = (d) => ({ type: "string", description: d });
const bool = (d) => ({ type: "boolean", description: d });
const NO_ARGS = { type: "object", properties: {} };
const oneOf = (d, values) => ({ type: "string", description: d, enum: values });
// Which database a read uses. On Kalshi and Polymarket US every coin shares one
// account database, so for most tools a coin name selects that whole database,
// NOT one coin; only get_trade_log and get_paper_trades narrow to a coin. A
// misspelled asset returns an empty result, not an error.
const DB_ASSET = str(
  "Database to read: a squadron asset on Polymarket International (btc, eth, sol, …); on Kalshi and " +
  "Polymarket US a coin name selects the whole shared account, not one coin. A misspelled value " +
  "returns an empty result, not an error.");
const COIN = str("Coin or class to narrow to, e.g. btc, eth, sports (narrows on every venue). A misspelled value returns no rows.");

// Squadron ids are `{asset}-open` or `{asset}-open-{name}`: lowercase letters,
// digits and dashes. Anything else is refused before a request is made, so a
// crafted id cannot walk the URL path to a different endpoint.
const SQUADRON_ID = /^[a-z0-9][a-z0-9-]{0,63}$/;

/**
 * Curated, not one-per-endpoint: surfacing every route degrades tool
 * selection. These answer the questions an operator actually asks.
 */
const TOOLS = [
  {
    name: "get_engine_status",
    description:
      "Instance-wide state: which market each strategy is on, session start, raptor (signal feed) " +
      "health, and halts — trading_halts (the daily drawdown limit tripped), venue_trading_paused, " +
      "dark_market_feeds. Check the halts first for 'why isn't it trading?': a halt stops every " +
      "strategy (per coin on Polymarket International, account-wide on Kalshi and Polymarket US) and " +
      "does not show in get_viper_status. Collateral and P&L are in get_portfolio.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/status"),
  },
  {
    name: "get_portfolio",
    description:
      "Account value now: collateral, open positions' value, total value, unrealized P&L. On Polymarket " +
      "International each call reads the venue balance, so do not poll. " +
      "prices_live=false means positions are marked at stale prices; collateral or total_value null " +
      "means unknown, not zero.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/portfolio"),
  },
  {
    name: "get_viper_status",
    description:
      "Per-strategy (viper) status: last evaluation, outcome (signal | no_signal | idle | error | timeout), " +
      "the named gate that last refused an entry, and refusal counts. 'idle' means no tradeable market " +
      "right now, not a fault; last_eval_secs_ago over 120 or an error/timeout outcome is a fault. " +
      "Price-band strategies such as the closing sniper often go an hour or more without entering in " +
      "fast markets.",
    inputSchema: { type: "object", properties: { asset: str("Squadron asset, e.g. btc; omit for all squadrons") } },
    call: (a) => apiGet("/api/vipers/status", { asset: a.asset }),
  },
  {
    name: "list_positions",
    description:
      "Open positions with entry price and size; rows with ghost_mode true are simulated. scope 'all' (default) spans every database; " +
      "'pending' (placed, not yet confirmed by the venue) and 'confirmed' read one database and need " +
      "an asset — without it they can answer a false 'none'.",
    inputSchema: {
      type: "object",
      properties: { scope: oneOf("all (default), pending, or confirmed", ["all", "pending", "confirmed"]), asset: DB_ASSET },
    },
    call: (a) =>
      apiGet(
        a.scope === "pending" ? "/api/positions/pending"
        : a.scope === "confirmed" ? "/api/positions/confirmed"
        : "/api/positions",
        { asset: a.asset },
      ),
  },
  {
    name: "list_trades",
    description:
      "Recent closed trades (real and ghost), newest first: entry/exit price, shares, net P&L, fees and " +
      "the exit reason. A bounded window — never sum it for a total (use get_trade_stats). To filter by " +
      "strategy or side, use get_trade_log.",
    inputSchema: {
      type: "object",
      properties: { asset: DB_ASSET, limit: int("How many trades (default 50)", 1, 500) },
    },
    call: (a) => apiGet("/api/trades", { asset: a.asset, limit: a.limit ?? 50 }),
  },
  {
    name: "get_trade_stats",
    description:
      "One aggregate: count, wins, losses, realized P&L and fees, lifetime or over the trailing `hours`, " +
      "optionally for one strategy and side. It follows the instance's mode: while ghost mode is on it " +
      "counts only simulated (ghost) trades, while live only real ones — say which. On Kalshi and " +
      "Polymarket US `asset` does not narrow to a coin (the whole account is counted). For a per-coin " +
      "or unambiguous real-money figure use get_trade_log's window.real with asset.",
    inputSchema: {
      type: "object",
      properties: {
        asset: DB_ASSET,
        hours: int("Trailing window in hours; omit for lifetime", 1, 87600),
        strategy: str("Exact ledger name, e.g. Script:my_closing_sniper or SniperStrategy (get_trade_log lists them)"),
        side: oneOf("yes or no", ["yes", "no"]),
      },
    },
    call: (a) => apiGet("/api/trades/stats", { asset: a.asset, hours: a.hours, strategy: a.strategy, side: a.side }),
  },
  {
    name: "get_trade_log",
    description:
      "The Control Tower's unified log: real, ghost and paper rows, filterable by strategy and side. " +
      "kind 'trade' is a ledger row (its ghost field marks a simulated fill); kind 'paper' is a scripted " +
      "viper's paper trade. Only trade rows with ghost=false are money. window.real / window.ghost / " +
      "window.paper are separate totals for the filters — quote those, never one combined P&L. " +
      "strategies lists the exact names other tools accept. Page with before=next_before.",
    inputSchema: {
      type: "object",
      properties: {
        hours: int("Trailing window in hours; omit for everything", 1, 87600),
        asset: COIN,
        strategy: str("Exact strategy names, comma separated"),
        side: oneOf("yes or no", ["yes", "no"]),
        paper: bool("Include paper rows (default true)"),
        limit: int("Rows per page (default 100)", 1, 500),
        before: str("The previous page's next_before"),
      },
    },
    call: (a) => apiGet("/api/tradelog", {
      hours: a.hours, asset: a.asset, strategy: a.strategy, side: a.side,
      paper: a.paper, limit: a.limit, before: a.before,
    }),
  },
  {
    name: "get_pnl_history",
    description:
      "Equity snapshots {ts, session_pnl, collateral, total_value}, newest first, for drawdown and " +
      "equity-curve questions. Covers the last 24 hours unless `hours` is given. Without asset it is the " +
      "aggregate across all assets.",
    inputSchema: {
      type: "object",
      properties: {
        asset: DB_ASSET,
        hours: int("Window in hours (default 24)", 1, 87600),
        limit: int("Number of snapshots (default 200)", 1, 2000),
      },
    },
    call: (a) => apiGet("/api/pnl/history", { asset: a.asset, hours: a.hours, limit: a.limit ?? 200 }),
  },
  {
    name: "list_squadrons",
    description:
      "Deployed squadrons: id, asset, state, the market each is on, market class, and the strategies " +
      "and signal feeds it runs. Squadron ids are {asset}-open or {asset}-open-{name}; use them verbatim.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/squadrons"),
  },
  {
    name: "get_squadron_config",
    description:
      "The config a squadron is actually running — every strategy threshold, size and on/off switch, " +
      "its scripted vipers' settings (custom_vipers), and ghost_mode. This, not get_global_config, " +
      "answers 'what is X set to'.",
    inputSchema: {
      type: "object",
      properties: { id: str("Squadron id from list_squadrons, e.g. btc-open") },
      required: ["id"],
    },
    call: (a) => {
      const id = String(a.id ?? "");
      if (!SQUADRON_ID.test(id)) {
        return err(`"${id.slice(0, 80)}" is not a squadron id. Ids look like btc-open; read them from list_squadrons.`);
      }
      return apiGet(`/api/squadrons/${encodeURIComponent(id)}/config`);
    },
  },
  {
    name: "get_global_config",
    description:
      "The global config record: the seed for squadrons deployed later, the home of instance-wide " +
      "settings (ghost_mode, the daily drawdown limit, scripted vipers' live switches), and the template " +
      "a global change copies onto every squadron. A squadron's own values can differ — use " +
      "get_squadron_config for what a strategy runs. Changing config is not exposed over MCP.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/config"),
  },
  {
    name: "list_scripted_vipers",
    description:
      "Scripted strategies: name, version, manifest (parameters with defaults and bounds), the squadrons " +
      "each runs on, and a paper-trading summary (simulated, not money). Whether one trades real money " +
      "is in the config (custom_vipers.{name}.live, paper_here), not here. 'broken' lists scripts that " +
      "failed to load — a fault.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/vipers/scripts"),
  },
  {
    name: "get_paper_trades",
    description:
      "Scripted vipers' paper trades, newest first, with each entry's logged reason. Simulated — never add " +
      "them to real P&L. limit applies per script per coin, so more rows than limit can come back.",
    inputSchema: {
      type: "object",
      properties: {
        script: str("A scripted viper's name, e.g. sniper_zfloor"),
        asset: COIN,
        limit: int("Rows per script per coin (default 200)", 1, 1000),
      },
    },
    call: (a) => apiGet("/api/vipers/paper-trades", { script: a.script, asset: a.asset, limit: a.limit }),
  },
  {
    name: "list_scripted_raptors",
    description:
      "Scripted signal feeds (raptors): name, version, fetch status and which strategies consume each. " +
      "Secret values are never returned. A failing raptor often explains a strategy sitting idle.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/raptors/scripts"),
  },
  {
    name: "get_raptor_telemetry",
    description:
      "Latest built-in signal values for every asset — oracle price, velocities, drift, funding — plus " +
      "whether each feed is connected. A disconnected feed usually explains a strategy sitting idle.",
    inputSchema: NO_ARGS,
    call: () => apiGet("/api/telemetry"),
  },
  {
    name: "get_telemetry_history",
    description:
      "Historical signal samples for one asset, oldest first, one every 2 seconds. The default 300 " +
      "samples cover about the last 10 minutes; 1800 (the maximum) covers about an hour.",
    inputSchema: {
      type: "object",
      properties: {
        asset: str("Asset, e.g. btc (default: the primary asset)"),
        limit: int("Number of samples (default 300, about 10 minutes)", 1, 1800),
      },
    },
    call: (a) => apiGet("/api/telemetry/history", { asset: a.asset, limit: a.limit ?? 300 }),
  },
  {
    name: "get_llm_actions",
    description:
      "Audit trail of AI advisor activity, newest first: proposed config patches with the squadron, field, " +
      "from/to values and reason, and whether each was applied, rejected, expired, reverted or failed. " +
      "Rows with status 'proposed' await approval (approve in the Control Tower). Each read marks " +
      "proposals past their expiry as expired.",
    inputSchema: { type: "object", properties: { limit: int("Number of entries (default 50)", 1, 500) } },
    // The one exposed read with a server-side write (the expiry sweep), so it is
    // not marked read-only for clients that auto-approve on that hint.
    readOnly: false,
    call: (a) => apiGet("/api/llm/actions", { limit: a.limit ?? 50 }),
  },
  {
    name: "get_recent_logs",
    description:
      "Recent engine log lines (US/Eastern), oldest first. They can contain market names and order " +
      "details; quote only what is relevant. Useful for a specific moment; prefer " +
      "get_viper_status and get_engine_status for 'why' questions — they are already summarized.",
    inputSchema: { type: "object", properties: { lines: int("Number of lines (default 100)", 1, 2000) } },
    call: (a) => apiGet("/api/logs", { tail: a.lines ?? 100 }),
  },
];

const server = new Server(
  { name: "dradis", version: VERSION },
  { capabilities: { tools: {} } },
);

function toolAnnotations(name) {
  const t = TOOLS.find((x) => x.name === name);
  return t.readOnly === false
    ? { readOnlyHint: false, destructiveHint: false, idempotentHint: true, openWorldHint: false }
    : { readOnlyHint: true, openWorldHint: false };
}

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: TOOLS.map(({ name, description, inputSchema }) => ({
    name,
    description,
    inputSchema,
    annotations: toolAnnotations(name),
  })),
}));

server.setRequestHandler(CallToolRequestSchema, async (req) => {
  const tool = TOOLS.find((t) => t.name === req.params.name);
  if (!tool) {
    return { isError: true, content: [{ type: "text", text: `Unknown tool: ${req.params.name}` }] };
  }
  const r = await tool.call(req.params.arguments ?? {});
  return { isError: r.isError, content: [{ type: "text", text: r.text }] };
});

const transport = new StdioServerTransport();
await server.connect(transport);
// stderr only — stdout is the MCP transport and any stray write corrupts it.
console.error(`dradis-mcp ${VERSION} ready · ${TOOLS.length} read-only tools · ${BASE}`);
