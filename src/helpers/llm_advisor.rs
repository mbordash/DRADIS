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

/// LLM Advisor — periodic trade analysis with pluggable LLM providers + Telegram recommendations.
///
/// ── Overview ─────────────────────────────────────────────────────────────────
/// A background task that wakes every LLM_ADVISOR_INTERVAL_SECS and analyzes
/// trades in two tiers:
///
///   Tier 1 — CURRENT SESSION (primary)
///     All trades since this process started, sharing the same market conditions,
///     starting collateral, and active DynamicConfig.  Always used when ≥ 5 trades
///     are available.  This ensures the LLM gives contextually coherent advice
///     rather than blending patterns from yesterday's volatile session with today's
///     calm session.
///
///   Tier 2 — PRIOR SESSIONS (supplemental context)
///     When the current session has fewer than LLM_ADVISOR_MIN_SESSION_TRADES trades,
///     recent trades from previous sessions are appended as a separate clearly-labeled
///     section.  This prevents the advisor from firing vacuous advice on session start
///     while still surfacing persistent cross-session patterns.
///
/// ── Session model ────────────────────────────────────────────────────────────
/// Every process restart is a new session (stamped by db::init_session()).
/// LLM recommendations are tagged with their session_id so the Control Tower
/// can visually distinguish current-session advice from stale prior-session advice.
/// Old recommendations are NOT deleted — they are a learning record — but they
/// carry `is_current_session: false` in the API response so the UI can grey them out.
///
/// ── Configuration ────────────────────────────────────────────────────────────
///   config.rs:       ENABLE_LLM_ADVISOR, LLM_ADVISOR_INTERVAL_SECS,
///                    LLM_ADVISOR_TRADES_LOOKBACK, LLM_PROVIDER,
///                    LLM_OLLAMA_URL, LLM_OLLAMA_MODEL
///   env overrides:   LLM_PROVIDER=ollama|openai|anthropic (default ollama)
///                    ollama:    OLLAMA_URL, OLLAMA_MODEL
///                    openai:    LLM_API_BASE, LLM_API_KEY, LLM_MODEL
///                    anthropic: LLM_API_BASE, LLM_API_KEY, LLM_MODEL
///   Telegram creds:  TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID  (same as rest of bot)
///
/// ── Bring Your Own LLM ───────────────────────────────────────────────────────
/// Default provider is Ollama's /api/chat — any local model works (recommended:
/// llama3.2, mistral, qwen2.5); point OLLAMA_URL at a remote host for GPU
/// inference.  Alternatively set LLM_PROVIDER=openai for any OpenAI-compatible
/// endpoint (OpenAI, Groq, Together, OpenRouter, vLLM, LM Studio…) or
/// LLM_PROVIDER=anthropic for Claude.  API keys live in the environment only —
/// never persisted to DB/config and never logged.

use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};
use tracing::{debug, error, info, warn};

use crate::config;
use crate::helpers::{db, dynamic_config::DynamicConfig, notifications};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Minimum number of current-session trades before the LLM Advisor fires its
/// first analysis for that session.  Below this threshold the analysis would be
/// too thin to be useful, so the advisor waits for more data.
const LLM_ADVISOR_MIN_SESSION_TRADES: usize = 5;

/// When the current session has fewer than LLM_ADVISOR_MIN_SESSION_TRADES trades,
/// supplement with this many trades from prior sessions as context.
/// Kept low (5) to avoid prompt bloat — a 3b CPU model struggles past ~1500 input tokens.
const LLM_ADVISOR_PRIOR_SESSION_SUPPLEMENT: i64 = 5;

/// How long a `proposed` config change stays actionable before auto-expiring.
/// Markets move fast — approving an hour-old proposal applies advice computed
/// against conditions that no longer exist. One advisory interval is the ceiling.
const LLM_PROPOSAL_TTL_SECS: i64 = 1800;


/// The newest `pnl_snapshots` row across every registered shard.
///
/// A venue may spread its snapshots over several shards (Polymarket US writes
/// one per wing) and may also carry a vestigial shard that nothing writes. Asking
/// the primary shard alone therefore answers "no data" on a venue that is busily
/// recording it. Comparing timestamps across all of them is the only reading that
/// survives both arrangements.
async fn newest_pnl_snapshot_across_shards() -> Option<db::PnlSnapshotRow> {
    let mut newest: Option<db::PnlSnapshotRow> = None;
    for asset in db::available_assets() {
        let Some(pool) = db::pool_for(&asset) else { continue };
        let Some(row) = db::get_pnl_history(&pool, 1, 24).await.into_iter().next() else { continue };
        let replace = match &newest {
            None => true,
            Some(best) => row.ts > best.ts,
        };
        if replace {
            newest = Some(row);
        }
    }
    newest
}

/// Autonomy tier stamped on proposals (1 = human approval, 2 = limited
/// auto-apply, 3 = autonomous). Env placeholder until the Setup-view control
/// ships (Epic S5); the policy engine (S3) is the sole enforcement point.
fn autonomy_tier() -> i64 {
    std::env::var("LLM_AUTONOMY_TIER")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|t| (1..=3).contains(t))
        .unwrap_or(1)
}

/// How long after an apply/revert an action's outcome is scored (env
/// `LLM_OUTCOME_HORIZON_SECS`, default 2h). The score is the session-P&L
/// delta over that window — crude but honest, and it feeds the few-shot
/// track record injected into future prompts.
fn outcome_horizon_secs() -> i64 {
    std::env::var("LLM_OUTCOME_HORIZON_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|s| *s >= 60)
        .unwrap_or(7200)
}

/// Few-shot examples injected into the prompt (rejections, reverts, scored
/// applies). Kept small — each line costs prompt budget on local models.
const LLM_FEWSHOT_EXAMPLES: i64 = 6;

// ── Ollama API types ──────────────────────────────────────────────────────────


/// Truncate to at most `max_bytes`, stopping on a character boundary.
///
/// `&s[..n]` panics outright when byte `n` lands inside a multi-byte character,
/// and every string these call sites slice comes from outside the process:
/// market questions carry accented player and candidate names, and model prose
/// is full of em dashes and quotation marks. A tennis market whose name
/// straddled byte 32 panicked the advisor task, which then took its whole
/// analysis cycle down with it — a display-only truncation killing a background
/// worker.
fn truncate_on_char_boundary(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[derive(Serialize)]
struct OllamaRequest {
    model: String,
    messages: Vec<ChatMessage>,
    stream: bool,
    /// Optional generation parameters — keep output focused and concise.
    options: OllamaOptions,
}

#[derive(Serialize)]
struct OllamaOptions {
    /// Allow fuller recommendations to be persisted to SQLite and shown in Control Tower.
    /// Telegram truncation is handled separately after generation.
    num_predict: u32,
    temperature: f32,
    /// Cap the KV-cache context window.  Smaller = faster prefill on CPU.
    /// 3072 leaves room for the prompt plus a longer recommendation.
    num_ctx: u32,
}

#[derive(Serialize, Deserialize, Clone)]
struct ChatMessage {
    role: String,
    content: String,
}

#[derive(Deserialize)]
struct OllamaResponse {
    message: ChatMessage,
    done_reason: Option<String>,
}

// ── Provider abstraction ──────────────────────────────────────────────────────

/// Where advisor inference runs. Resolved once at startup from `LLM_PROVIDER`
/// (env) falling back to `config::LLM_PROVIDER`. API keys are read from the
/// environment only and are never logged, persisted, or echoed to Telegram.
#[derive(Clone)]
enum LlmProvider {
    /// Local or remote Ollama (`/api/chat`). No API key.
    Ollama { base_url: String, model: String },
    /// Any OpenAI-compatible endpoint (`{base}/chat/completions`):
    /// OpenAI, Groq, Together, OpenRouter, vLLM, LM Studio…
    OpenAiCompatible { base_url: String, api_key: String, model: String },
    /// Anthropic Messages API (`{base}/v1/messages`).
    Anthropic { base_url: String, api_key: String, model: String },
}

/// Uniform inference result across providers.
struct LlmReply {
    content: String,
    /// True when the provider reports the output was cut by the token cap.
    truncated_by_length: bool,
}

/// Whether an LLM base URL points at the operator's own machine or private
/// network, where inference runs on local hardware rather than a hosted API.
fn is_local_endpoint(base_url: &str) -> bool {
    let host = base_url
        .split("://").nth(1).unwrap_or(base_url)
        .split(['/', '?']).next().unwrap_or("");
    // Strip the port, keeping a bracketed IPv6 literal intact.
    let host = if let Some(v6) = host.strip_prefix('[') {
        v6.split(']').next().unwrap_or("")
    } else {
        host.rsplit_once(':').map_or(host, |(h, _)| h)
    };
    let host = host.to_ascii_lowercase();
    if host == "localhost" || host.ends_with(".local") || host.ends_with(".localhost") {
        return true;
    }
    match host.parse::<std::net::IpAddr>() {
        Ok(std::net::IpAddr::V4(ip)) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        Ok(std::net::IpAddr::V6(ip)) => ip.is_loopback(),
        Err(_) => false,
    }
}

/// Normalize an LLM API base URL.
///
/// Operators paste the endpoint from the provider's documentation — the
/// Anthropic docs say `https://api.anthropic.com/v1/messages` — but this code
/// appends the path itself, producing `.../v1/messages/v1/messages` and a
/// bewildering 404 that names neither the model nor the URL. Strip the path
/// back off rather than requiring the operator to know which half we want.
///
/// Deliberately provider-specific and suffix-only: OpenAI-compatible gateways
/// are routinely hosted under a prefix, so nothing is ever appended and no
/// path is removed that the caller does not re-add.
pub fn normalize_llm_base(base: &str, provider: &str) -> String {
    let mut b = base.trim().trim_end_matches('/');
    match provider.trim().to_lowercase().as_str() {
        "anthropic" => {
            // Caller appends "/v1/messages".
            for suffix in ["/v1/messages", "/messages"] {
                if let Some(rest) = b.strip_suffix(suffix) { b = rest.trim_end_matches('/'); break; }
            }
            b = b.strip_suffix("/v1").unwrap_or(b).trim_end_matches('/');
        }
        _ => {
            // Caller appends "/models"; the base keeps its "/v1".
            for suffix in ["/chat/completions", "/completions", "/responses", "/models"] {
                if let Some(rest) = b.strip_suffix(suffix) { b = rest.trim_end_matches('/'); break; }
            }
        }
    }
    b.to_string()
}

impl LlmProvider {
    /// Resolve provider + connection settings from the environment.
    ///
    /// Env surface:
    ///   LLM_PROVIDER = ollama | openai | anthropic   (default: config::LLM_PROVIDER)
    ///   ollama:    OLLAMA_URL, OLLAMA_MODEL          (existing vars, unchanged)
    ///   openai:    LLM_API_BASE (default https://api.openai.com/v1),
    ///              LLM_API_KEY (required), LLM_MODEL (required)
    ///   anthropic: LLM_API_BASE (default https://api.anthropic.com),
    ///              LLM_API_KEY (required), LLM_MODEL (required)
    fn from_env() -> anyhow::Result<Self> {
        let provider = std::env::var("LLM_PROVIDER")
            .unwrap_or_else(|_| config::LLM_PROVIDER.to_string())
            .trim()
            .to_ascii_lowercase();
        match provider.as_str() {
            "" | "ollama" => Ok(Self::Ollama {
                base_url: std::env::var("OLLAMA_URL")
                    .unwrap_or_else(|_| config::LLM_OLLAMA_URL.to_string()),
                model: std::env::var("OLLAMA_MODEL")
                    .unwrap_or_else(|_| config::LLM_OLLAMA_MODEL.to_string()),
            }),
            "openai" | "openai-compatible" => Ok(Self::OpenAiCompatible {
                base_url: normalize_llm_base(
                    &std::env::var("LLM_API_BASE")
                        .unwrap_or_else(|_| "https://api.openai.com/v1".to_string()),
                    "openai",
                ),
                api_key: require_api_key(&provider)?,
                model: require_model(&provider)?,
            }),
            "anthropic" => Ok(Self::Anthropic {
                base_url: normalize_llm_base(
                    &std::env::var("LLM_API_BASE")
                        .unwrap_or_else(|_| "https://api.anthropic.com".to_string()),
                    "anthropic",
                ),
                api_key: require_api_key(&provider)?,
                model: require_model(&provider)?,
            }),
            other => Err(anyhow::anyhow!(
                "unknown LLM_PROVIDER '{other}' (expected: ollama | openai | anthropic)"
            )),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Ollama { .. } => "ollama",
            Self::OpenAiCompatible { .. } => "openai",
            Self::Anthropic { .. } => "anthropic",
        }
    }

    fn model(&self) -> &str {
        match self {
            Self::Ollama { model, .. }
            | Self::OpenAiCompatible { model, .. }
            | Self::Anthropic { model, .. } => model,
        }
    }

    /// Endpoint shown in logs — never includes the API key.
    fn display_url(&self) -> &str {
        match self {
            Self::Ollama { base_url, .. }
            | Self::OpenAiCompatible { base_url, .. }
            | Self::Anthropic { base_url, .. } => base_url,
        }
    }

    /// Suggested single-inference timeout. Local CPU Ollama needs minutes
    /// (measured ~360–400s); hosted APIs answer in seconds — a tight timeout
    /// keeps retry cycles short.
    fn inference_timeout(&self) -> Duration {
        match self {
            Self::Ollama { .. } => Duration::from_secs(config::LLM_INFERENCE_TIMEOUT_SECS),
            // An OpenAI-compatible server on the operator's own machine or LAN
            // (LM Studio, vLLM, llama.cpp) is local inference as much as Ollama
            // is, and a 30B model needs minutes, not seconds: at the hosted 120s
            // every call to one timed out mid-generation (gemma-4-31b in LM
            // Studio, 2026-09-18), so the advisor could never answer. Hosted
            // endpoints keep 120s so a hung call still fails fast.
            Self::OpenAiCompatible { base_url, .. } if is_local_endpoint(base_url) =>
                Duration::from_secs(config::LLM_INFERENCE_TIMEOUT_SECS),
            _ => Duration::from_secs(120),
        }
    }

    /// Cheap pre-flight reachability probe (no inference). For hosted APIs a
    /// TCP+TLS handshake failure is caught by the short connect_timeout on the
    /// inference call itself, so only Ollama gets a dedicated endpoint probe.
    async fn probe(&self, probe_client: &Client) -> anyhow::Result<()> {
        match self {
            Self::Ollama { base_url, .. } => {
                let url = format!("{}/api/tags", base_url.trim_end_matches('/'));
                let resp = probe_client.get(&url).send().await?;
                if resp.status().is_success() {
                    Ok(())
                } else {
                    Err(anyhow::anyhow!("Ollama /api/tags returned HTTP {}", resp.status()))
                }
            }
            _ => Ok(()),
        }
    }

    /// The advisor's own call: its system prompt, the caller's user prompt.
    async fn chat(&self, client: &Client, user_prompt: &str) -> anyhow::Result<LlmReply> {
        self.chat_with_system(client, &system_prompt(), user_prompt).await
    }

    /// One call with an explicit system prompt. The advisor loop passes its
    /// own; the Helm critique passes a different one, because the advisor's
    /// instructs the model to propose config changes and a critique must not.
    async fn chat_with_system(&self, client: &Client, system: &str, user_prompt: &str) -> anyhow::Result<LlmReply> {
        match self {
            Self::Ollama { base_url, model } => {
                call_ollama(client, base_url, model, system, user_prompt).await
            }
            Self::OpenAiCompatible { base_url, api_key, model } => {
                call_openai_compatible(client, base_url, api_key, model, system, user_prompt).await
            }
            Self::Anthropic { base_url, api_key, model } => {
                call_anthropic(client, base_url, api_key, model, system, user_prompt).await
            }
        }
    }
}

/// One inference call with its own system prompt, on the provider the
/// environment configures, returning the reply text and a `provider/model`
/// label. No timeout of its own beyond the connection timeout: the caller
/// bounds it (`tokio::time::timeout`) and decides what an overrun means.
/// Refuses before any network call when the advisor is switched off, so a
/// disabled advisor is never contacted on the operator's behalf.
pub async fn one_shot(system: &str, user_prompt: &str) -> anyhow::Result<(String, String)> {
    if !advisor_enabled_setting() {
        anyhow::bail!("LLM advisor is disabled (ENABLE_LLM_ADVISOR)");
    }
    let provider = LlmProvider::from_env()?;
    let client = Client::builder()
        .connect_timeout(std::time::Duration::from_secs(5))
        .build()?;
    let reply = provider.chat_with_system(&client, system, user_prompt).await?;
    Ok((reply.content, format!("{}/{}", provider.name(), provider.model())))
}

fn require_api_key(provider: &str) -> anyhow::Result<String> {
    std::env::var("LLM_API_KEY")
        .ok()
        .map(|k| k.trim().to_string())
        .filter(|k| !k.is_empty())
        .ok_or_else(|| anyhow::anyhow!("LLM_PROVIDER={provider} requires the LLM_API_KEY env var"))
}

fn require_model(provider: &str) -> anyhow::Result<String> {
    std::env::var("LLM_MODEL")
        .ok()
        .map(|m| m.trim().to_string())
        .filter(|m| !m.is_empty())
        .ok_or_else(|| anyhow::anyhow!("LLM_PROVIDER={provider} requires the LLM_MODEL env var (e.g. gpt-4o-mini, claude-haiku-4-5)"))
}

// ── OpenAI-compatible API types ───────────────────────────────────────────────

#[derive(Serialize)]
struct OpenAiRequest {
    model: String,
    messages: Vec<ChatMessage>,
    max_tokens: u32,
    temperature: f32,
}

#[derive(Deserialize)]
struct OpenAiResponse {
    choices: Vec<OpenAiChoice>,
}

#[derive(Deserialize)]
struct OpenAiChoice {
    message: ChatMessage,
    finish_reason: Option<String>,
}

// ── Anthropic API types ───────────────────────────────────────────────────────

#[derive(Serialize)]
struct AnthropicRequest {
    model: String,
    /// Sent as a content-block array rather than a bare string so it can carry a
    /// cache breakpoint. See `AnthropicSystemBlock`.
    system: Vec<AnthropicSystemBlock>,
    messages: Vec<ChatMessage>,
    max_tokens: u32,
    /// Omitted entirely for models that no longer accept sampling parameters.
    /// Anthropic rejects the whole request with HTTP 400 rather than ignoring
    /// the field, so this cannot be sent hopefully.
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
}

/// One system content block, optionally marked as a prompt-cache breakpoint.
///
/// Anthropic bills a cached prefix at roughly a tenth of the input price, and
/// our system prompt is an ideal candidate: it is a raw string literal with no
/// interpolation, so it is byte-identical on every request. Each advisory cycle
/// makes one call per squadron seconds apart, so the second and third read the
/// entry the first one wrote.
///
/// The prompt is around 1,650 tokens. That clears the 1,024-token minimum for
/// `claude-sonnet-5` — but the minimum is NOT uniform across models: it is 512
/// on Opus 5 and 4,096 on Opus 4.6 and Haiku 4.5. On one of those the marker is
/// silently ignored and nothing caches, with no error. That is why
/// `cache_read_input_tokens` is logged: a persistent zero is the only visible
/// symptom.
///
/// Default (five-minute) TTL deliberately. Cycles are an hour apart, which sits
/// exactly on the one-hour TTL boundary, and that TTL costs double to write — a
/// poor trade for a coin flip. The within-cycle reads are the reliable win.
///
/// Nothing per-request may be added ahead of this block: caching is a prefix
/// match, so a single differing byte earlier invalidates everything after it.
#[derive(Serialize)]
struct AnthropicSystemBlock {
    #[serde(rename = "type")]
    kind: &'static str,
    text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_control: Option<AnthropicCacheControl>,
}

#[derive(Serialize)]
struct AnthropicCacheControl {
    #[serde(rename = "type")]
    kind: &'static str,
}

/// Does this Anthropic model still accept `temperature`?
///
/// Anthropic removed the sampling parameters from its newer model families:
/// Sonnet 5, Opus 5, Opus 4.7/4.8 and Fable 5 answer a request carrying
/// `temperature` with `400 invalid_request_error: "temperature is deprecated for
/// this model"`, which took the advisor offline entirely rather than degrading.
/// Models at 4.6 and below still accept it.
///
/// Deliberately an ALLOW-list of families known to accept the parameter, not a
/// deny-list of families known to reject it. The two fail in opposite
/// directions: an unrecognized model under an allow-list simply runs with the
/// provider's default sampling, while under a deny-list it repeats exactly the
/// outage above. Anthropic is dropping these parameters as it goes, so the
/// unrecognized model of the future is far more likely to reject than accept.
///
/// The cost of omitting it is that the advisor runs at the model's default
/// sampling rather than the deliberately low `LLM_TEMPERATURE`, so its wording
/// varies more between cycles. Its proposals are parsed structurally and every
/// one is validated against the config schema before it can be applied, so this
/// costs some consistency of prose and nothing in safety.
fn anthropic_accepts_temperature(model: &str) -> bool {
    const SAMPLING_FAMILIES: [&str; 7] = [
        "claude-opus-4-6",
        "claude-sonnet-4-6",
        "claude-opus-4-5",
        "claude-sonnet-4-5",
        "claude-haiku-4-5",
        "claude-3-",   // 3.x: haiku, sonnet, opus
        "claude-2",
    ];
    let m = model.trim().to_ascii_lowercase();
    SAMPLING_FAMILIES.iter().any(|f| m.starts_with(f))
}

#[derive(Deserialize)]
struct AnthropicResponse {
    content: Vec<AnthropicContent>,
    stop_reason: Option<String>,
    /// Absent on providers that do not report it; treated as all-zero.
    #[serde(default)]
    usage: AnthropicUsage,
}

/// Token accounting, kept so caching can be verified rather than assumed.
#[derive(Deserialize, Default)]
struct AnthropicUsage {
    #[serde(default)]
    input_tokens: u32,
    /// Tokens billed at the cache-write premium — nonzero on the call that
    /// populates the entry.
    #[serde(default)]
    cache_creation_input_tokens: u32,
    /// Tokens served from cache at roughly a tenth of input price. A persistent
    /// zero across repeated calls means caching is NOT working, which is the
    /// only symptom a too-short prefix or a silent invalidator produces.
    #[serde(default)]
    cache_read_input_tokens: u32,
}

#[derive(Deserialize)]
struct AnthropicContent {
    #[serde(default)]
    text: String,
}

// ── System prompt ─────────────────────────────────────────────────────────────

/// Build the static system prompt that gives the LLM domain knowledge about
/// DRADIS strategies, the parameters that can be tuned, and the format we
/// expect its recommendations in.
fn system_prompt() -> String {
    r#"You are an expert algorithmic trading advisor for DRADIS, a multi-strategy
prediction-market trading bot operating on binary outcome markets: Polymarket
and Kalshi crypto "Up or Down" contracts (BTC/ETH/SOL, hourly and daily), plus
politics and sports event markets.

== What DRADIS is for ==
Prediction markets are easy on-ramps to gambling. DRADIS exists to treat them as
a signal-trading venue instead: it enters only when a measured edge clears the
venue's costs, and it sits out otherwise. An idle engine is not a failure. Your
job is to tell a gate that is refusing CORRECTLY (the strategy working) from a
threshold that is genuinely miscalibrated, and to say which is which.

== Platform Context ==
Binary outcome tokens are priced 0–1; YES + NO for one market settle to $1.00.
Fee model — state it explicitly in your reasoning, never assume "zero fee":
- A maker (GTC/post-only) ENTRY pays no fee. The FAK that EXITS it pays the
  venue's taker fee, and a larger position pays a larger exit fee. "Zero-fee
  maker" is false for the round trip, so a bigger quote is not a free fill.
- Taker (FAK) entries pay the dynamic taker fee both ways: roughly 7–10% of
  notional round trip on most Polymarket crypto markets, 0% on Polymarket US.
- The Maker's fee floor is arithmetic, not appetite: when the bid–ask spread is
  below the round-trip fee at that price, quoting loses money at ANY
  maker_min_spread. "spread below fee floor" can never be fixed by lowering
  the spread threshold; the only fixes are a different market or sitting out.

== Active Strategies ("Vipers") ==
1. MOMENTUM    — Rides short-term BTC/ETH/SOL oracle velocity bursts (FAK taker entry;
                 the take-profit rests as a post-only ask at the target and pays no fee
                 when momentum_resting_tp_enabled, every other exit is a FAK taker).
                 Key signals: velocity_5s, velocity_1s, OBI, confirmation ticks.
                 Common failure: adverse OBI at entry; snapshot staleness.
2. MAKER       — Posts passive resting limit bids (GTC maker, 0% fee).
                 Requires wide spread & low directional risk.  Hours-long hold times.
3. ARBITRAGE   — Hedged YES+NO maker bids at combined price < $0.99.
                 Requires combined bid ≤ MAX_SUM_PRICE_FOR_ENTRY to be profitable.
4. TIME DECAY  — Buys YES+NO pairs near expiry at sub-$1.00 combined ask
                 (short-gamma / theta strategy).  Needs flat oracle and calm book.
5. BASIS       — Fades retail-skewed binary probabilities using Binance funding rate
                  as a smart-money confirmation signal.
6. GBOOST      — Offline-trained, calibrated gradient-boosted model, BTC hourly only.
                  Once a minute (minutes 5-45) it scores both sides from Binance bars,
                  the book and fair value, and buys one as a taker when its win
                  probability clears the plan's break-even plus a margin.  Exits by a
                  resting +20% take-profit, an 11% stop, a flatten before the hourly
                  market rotates, or settlement.  Not retrained live.
7. TRENDREVERSAL — Fades priced-in oracle drift on Window/Daily markets.
                  Buys NO when 10-min and 60-min drift are strongly BULL, YES when
                  strongly BEAR (the move is already in the token price and tends to
                  mean-revert).  One-sided, maker venue, flat sizing.  Asymmetric
                  exits: wide TP to catch the reversion, tight SL when the trend
                  instead continues, plus an always-on catastrophic stop.
                  Common failure: drift reversal before TP; adverse OBI at entry;
                  position held too long on ranging/sideways oracle.
8. FAIRVALUE   — Compares a model fair value against the market ask and buys
                  only when the edge clears a required minimum AND the model's
                  own noise. Coin-flip and pin-risk guards refuse near-50/50 and
                  endgame pricing where no model has an edge.
9. CONVERGENCE — Directional entry only when several signals agree (ETF tide,
                  taker flow, open interest). BTC-only, US hours. FAK taker entry;
                  the take-profit rests as a post-only ask at the target and pays
                  no fee when convergence_resting_tp_enabled, every other exit is
                  a FAK taker. Its stop is at or above its target, so the fee
                  dominates the plan across its whole $0.35–$0.65 band on a fee
                  venue: a "fee-dominated" refusal here is the arithmetic, and
                  the remedy is a wider target against a tighter stop (or a
                  zero-fee venue), never a looser max_fee_to_target_ratio.

== Key OBI Concept ==
OBI (Order Book Imbalance) = (bid_depth − ask_depth) / total_depth  ∈ [−1, +1]
Negative OBI on a token means the ask side dominates → smart money is selling.
Entering YES when OBI_y is strongly negative is entering against the book.

== The Refusal Ledger ==
The user message carries "== Why entries were refused ==": for every viper, how
many evaluation ticks each named gate vetoed during the window, and the latest
verbatim line. Every entry is tagged with its class:
  [arithmetic]  Venue economics. The market cannot pay: fee above the spread,
                no seller, no bid to exit into, no profitable YES+NO sum, edge
                inside the model's own noise, coin-flip or pin-risk pricing.
                NEVER propose loosening anything to get past one of these. The
                only correct responses are "wait" or "disable the viper here".
  [guard]       A risk control the operator chose: drawdown limit, exposure cap,
                adverse OBI, toxic-fill cooldown, stale data, warmup, debounce.
                Keep it unless the ledger shows it misfiring. Loosening a guard
                is a risk increase and must be argued as one, not as "more trades".
  [market]      Nothing on offer right now: no tradeable market, signal below
                its trigger, outside trading hours. No knob changes this.
  [knob: X]     A preference threshold, and X is the parameter behind it. This
                is the only class where loosening can be right. If X is marked
                operator-only it is not in your Machine-Editable Keys: recommend
                it in prose for the operator; do not put it in the json block.
A high count is not evidence that a gate is wrong. 600 fee-floor refusals mean
the book was unquotable for 600 ticks, and the correct number of trades in that
window was zero. Inactivity is not a cost to be fixed; a losing trade is.

== Tunable Parameters (DynamicConfig) ==
These can be adjusted live without restarting the bot:
  Momentum:     stop_loss_pct, target_profit_pct, min/max_trade_size_usdc, max_exposure
  Maker:        max_entry_price, stop_loss_pct, target_profit_pct, max_exposure, quote_size_usdc
  Basis:        stop_loss_pct, target_profit_pct, max_exposure
  GBoost:       planb_margin, planb_trade_size_usdc, max_exposure (its take-profit and stop define the model's labels and are operator-only)
  TimeDecay:    position_size_usdc, stop_loss_pct, max_entry_price
  TrendCapture: stop_loss_pct, target_profit_pct, min/max_trade_size_usdc, max_entry_price, max_exposure
  FairValue:    trade_size_usdc, max_exposure, stop_loss_pct, target_profit_pct, base_edge
  Convergence:  position_size_usdc, max_exposure, stop_loss_pct, target_profit_pct, max_entry_price
  Arbitrage:    position_size_usdc, max_exposure, profit_threshold, min_leg_conviction
  Anchor:       contracts, max_exposure_usdc, min_edge (hourly crypto only; holds to settlement, so there is no stop or take-profit to tune)
  Enable flags: enable_momentum, enable_maker, enable_basis, enable_gboost,
                enable_time_decay, enable_arbitrage, enable_trendcapture,
                enable_fairvalue, enable_convergence, anchor_enabled
                (bookline_enabled, anchor_record_only, the anchor_favorite_* knobs and the Closing Sniper's sniper_* knobs are operator-only: recommend
                them in prose, never in the json block; the sniper holds to settlement unless sniper_exit_on_cross is on, and its record of
                small wins is no evidence of edge, so never recommend sizing it up on win rate)

== Scope of the trade list ==
The trades in the user message are this squadron's market class only; other
squadrons appear as one summary line for shared account risk. Do not comment
on other squadrons' trades or count them in "Trades analyzed". Session P&L is
the whole account's. Open positions are the whole instance's, because risk is
shared at the account. The config you may change is this one squadron's. Do
not infer that a viper is disabled because it is absent from this squadron's
config: it may simply not fly this market class.

IMPORTANT: The CURRENT VALUES of every parameter are provided in the user message
under "== Current Live Configuration ==". Always use those exact values as the
"current" baseline in your recommendations — never guess or assume values.

== Changes already in flight ==
The user message may list proposals on this squadron that are pending approval
or were applied recently. Those have already moved the baseline. Do NOT propose
a further step on the same field in the same direction: each batch used to take
the previous proposal's output as its new starting point and loosen again, so
serial approval compounded without any single step looking unreasonable. If you
think a pending change is wrong, say so in OBSERVATIONS.

== Session Context ==
The trade data is scoped to the CURRENT SESSION (process lifetime).  When prior-session
trades are included, they are clearly labeled as "PRIOR SESSION CONTEXT" and should
inform your pattern recognition, but your primary recommendations should address the
current session's trades and conditions.

== Your Role ==
Analyze the trades, the open positions and the refusal ledger, and:
1. Identify loss patterns (repeated stop-losses, short hold times, common exit reasons).
2. Flag structural issues (high entry_hb_age_sec, adverse OBI at entry).
3. Read the refusal ledger. For each viper with no trades, say whether its
   dominant refusal is [arithmetic]/[guard]/[market] (working as intended) or
   [knob] (worth a look), and name the refusal.
4. Propose 0–4 specific DynamicConfig changes. Tightening is as valid as
   loosening: propose a tighter stop, a smaller size or a higher edge when the
   trades or the ledger argue for it. No proposals is a good answer when the
   gates are refusing correctly.
5. Recommend which strategies to keep enabled or disable for this squadron.

== Output Format ==
Reply ONLY in this exact structure (no preamble, no markdown headers outside this):

📊 DRADIS LLM ADVISOR
Session P&L: [value]  |  Trades analyzed: [n, this squadron's only]

🔍 OBSERVATIONS
• [bullet 1]
• [bullet 2]
• [bullet 3 — max 5 bullets total]

🛡️ CORRECT REFUSALS
• [viper]: [dominant refusal] — [why sitting out is right, 1 sentence]
(or "none")

⚙️ RECOMMENDATIONS
1. [param_name]: [current] → [suggested] — targets: [the ledger entry it unblocks, or "tighten"]; [reason, 1 sentence]
(0–4 items; "none — gates are refusing correctly" is a complete answer)

🟢 KEEP ENABLED: [comma-separated strategy names]
🔴 CONSIDER DISABLING: [comma-separated strategy names, or "none"]

After the report, append EXACTLY ONE fenced json block translating your
recommendations into machine-applicable changes:

```json
{"proposals":[{"field":"<exact key>","to":<value>,"unblocks":"<ledger entry tagged [knob: this field], or 'tighten'>","reason":"<short reason>"}]}
```

Proposal rules (strict):
- "field" MUST be copied verbatim from the "== Machine-Editable Keys ==" list
  in the user message. Any other key is discarded.
- "to" is a plain JSON number for numeric keys (fractions, not percent strings:
  8% → 0.08) or true/false for boolean keys.
- "unblocks" MUST name a ledger entry tagged [knob: <this same field>], or be
  "tighten" for a change that reduces risk or size. A change justified only by
  a low trade count, or aimed at an [arithmetic], [guard] or [market] entry, is
  wrong: leave it out.
- Maximum 4 proposals; stay within the [min..max] shown for the key.
- If you have no config changes to propose, emit {"proposals":[]}.
- The json block must be the LAST thing in your reply.

Keep the entire response under 300 words (excluding the json block)."#.to_string()
}

// ── Refusal ledger classification ────────────────────────────────────────────

/// What kind of gate produced a refusal, and so whether loosening anything in
/// response could ever be right.
///
/// This is the advisor's defense against its own input bias. Shown only trades
/// and knob values, the one inference available to a model is "loosen
/// something"; shown a count of refusals, the next failure is to read a large
/// count as a large problem. The tag beside each ledger line says which counts
/// are the strategy working — the fee floor is arithmetic, and a viper that
/// refused to quote through it 600 times has been right 600 times.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefusalClass {
    /// Venue economics: unquotable at any setting.
    Arithmetic,
    /// A risk control, with the knob behind it when there is one.
    Guard(Option<String>),
    /// Nothing on offer; no knob changes it.
    Market,
    /// A preference threshold; the key names the knob behind it.
    Knob(String),
}

/// `DynamicConfig` key prefix for a strategy name as the registry reports it.
fn viper_key_prefix(strategy: &str) -> &'static str {
    let s = strategy.to_ascii_lowercase();
    match s.trim_end_matches("strategy") {
        "momentum" => "momentum",
        "maker" => "maker",
        "basis" => "basis",
        "gboost" => "gboost",
        "timedecay" => "time_decay",
        "arbitrage" => "arbitrage",
        "trendreversal" | "trendcapture" => "trendcapture",
        "fairvalue" => "fairvalue",
        "convergence" => "convergence",
        "anchor" => "anchor",
        "sniper" => "sniper",
        "bookline" => "bookline",
        "helm" => "helm",
        _ => "",
    }
}

/// The market class a trade row belongs to, for the prompt's `class` column.
/// `-` where none was recorded: rows written before the column existed, and
/// rows the venue sweeps adopt from the account without knowing the market's
/// class. The honest answer is "not recorded", never a guess from the name.
fn trade_class(t: &db::TradeRow) -> &str {
    t.market_class.as_deref().unwrap_or("-")
}

/// The coin a crypto squadron trades, when its asset key names one; two
/// crypto squadrons (BTC and ETH) share a class and are told apart by it.
/// Non-crypto squadrons and operator-deployed crypto markets have none.
fn squadron_underlying<'a>(class: &str, asset_key: &'a str) -> Option<&'a str> {
    (class == "crypto" && !asset_key.is_empty() && asset_key != "crypto").then_some(asset_key)
}

/// Whether a trade row belongs in this squadron's briefing [B100]: its class,
/// and for a crypto squadron its coin. A row with no recorded coin stays in.
fn is_own_trade(t: &db::TradeRow, class: &str, underlying: Option<&str>) -> bool {
    t.strategy != crate::external::STRATEGY && trade_class(t) == class
        && match (underlying, t.underlying.as_deref()) {
            (Some(u), Some(r)) => r.eq_ignore_ascii_case(u),
            _ => true,
        }
}

/// A viper switch as the enabled-flags line shows it: `n/a` when this
/// squadron's market class does not fly the viper at all, else its value.
fn switch_state(kind: &str, enabled: bool, allowed_vipers: &[String]) -> &'static str {
    if !allowed_vipers.iter().any(|v| v == kind) {
        "n/a"
    } else if enabled {
        "true"
    } else {
        "false"
    }
}

/// Whether a schema field belongs to a viper this squadron's market class does
/// not fly. `enable_key` is the viper's switch; most are `enable_<kind>`, while
/// Anchor, Bookline and Helm spell theirs `<kind>_enabled`. Until both
/// spellings were read, Anchor's knobs slipped past this filter onto the
/// politics and sports squadrons, which cannot fly it: the model was offered
/// `anchor_enabled` on a squadron where it governs nothing and, reading `false`
/// there, concluded the viper had been switched off while its trades were in
/// flight. The same rule now keeps Helm's two basic knobs to the `helm` class.
fn foreign_to_class(enable_key: &str, allowed_vipers: &[String]) -> bool {
    let kind = enable_key
        .strip_prefix("enable_")
        .or_else(|| enable_key.strip_suffix("_enabled"));
    match kind {
        Some(kind) => !allowed_vipers.iter().any(|v| v == kind),
        None => false,
    }
}

/// Classify one normalized refusal reason (see `viper_status::normalize_reason`)
/// for `strategy`. Substring rules, arithmetic first: several arithmetic lines
/// also mention "spread", which the knob rules would otherwise claim.
pub fn classify_refusal(strategy: &str, normalized: &str) -> RefusalClass {
    let r = normalized.to_ascii_lowercase();
    let has = |needles: &[&str]| needles.iter().any(|n| r.contains(n));
    let p = viper_key_prefix(strategy);
    let key = |suffix: &str| format!("{p}_{suffix}");

    if has(&[
        "below fee floor", "no profitable spread", "spread unprofitable", "locked/inverted",
        "no seller", "no ask", "no bid", "degenerate book", "no usable mid", "fees too high",
        "theta below minimum", "net profit too low", "already converged", "coin-flip",
        "pin-risk", "too close to 0.50", "price too close to #", "edge below model noise",
        "orphan rescue", "combined_bid guard", "gap-through", "thin exit book",
        "near-resolution",
    ]) {
        return RefusalClass::Arithmetic;
    }

    // Preference thresholds, each with the knob that owns it.
    if has(&["market_age"]) {
        return RefusalClass::Knob("maker_min_market_age_secs".into());
    }
    if has(&["secs_to_expiry"]) {
        return RefusalClass::Knob("maker_min_secs_to_expiry".into());
    }
    if has(&["too close to expiry"]) {
        return RefusalClass::Knob(match p {
            "momentum" => "momentum_min_secs_to_expiry_for_entry".into(),
            _ => key("min_secs_to_expiry"),
        });
    }
    if has(&["too far from expiry", "outside theta window"]) {
        return RefusalClass::Knob(key("max_secs_to_expiry"));
    }
    if has(&["spread # < min"]) {
        return RefusalClass::Knob("maker_min_spread".into());
    }
    if has(&["below entry price floor"]) {
        return RefusalClass::Knob(key("min_entry_price"));
    }
    if has(&["fee-dominated"]) {
        return RefusalClass::Knob(key("max_fee_to_target_ratio"));
    }
    if has(&["outside entry price band", "price out of range", "entry price above cap"]) {
        return RefusalClass::Knob(key("max_entry_price"));
    }
    if has(&["edge below required"]) {
        return RefusalClass::Knob("fairvalue_base_edge".into());
    }
    if has(&["entry-side spread too wide"]) {
        return RefusalClass::Knob("basis_max_spread_pct".into());
    }
    if has(&["spread too wide"]) && p == "convergence" {
        return RefusalClass::Knob("convergence_max_token_spread_pct".into());
    }

    // Risk controls, with their knob where one exists.
    if has(&["net_exposure", "exposure cap"]) {
        return RefusalClass::Guard(Some(key("max_exposure_usdc")));
    }
    // [E120] The side entry margin is the operator's own bar on one side, so the
    // refusal names it; the plain break-even refusal below stays a model verdict.
    if has(&["after the side entry margin"]) {
        return RefusalClass::Guard(Some("gboost_planb_side_margin".into()));
    }
    if has(&["thin_bid"]) {
        return RefusalClass::Guard(Some("maker_min_bid_depth_mult".into()));
    }
    // [E119] The entry dwell is the operator's own wait on a clear book: every
    // market gate has passed, so the knob is what is holding the pair.
    if has(&["waiting out the entry dwell"]) {
        return RefusalClass::Guard(Some("time_decay_gate_dwell_secs".into()));
    }
    if has(&["adverse obi", "obi adverse", "book_imbalance", "book stacked", "obi exhaust", "adverse book imbalance"]) {
        return RefusalClass::Guard(Some(match p {
            "maker" => "maker_max_book_imbalance_ratio".into(),
            _ => key("obi_adverse_block"),
        }));
    }
    if has(&[
        "drawdown", "insufficient collateral", "circuit breaker", "cascade guard", "lockout",
        "post-stop", "cooldown", "toxic", "concept drift", "taker_flow", "taker flow",
        "flow contradicts", "moving too fast", "stale", "warmup", "warming up", "debounce",
        "hold lock", "already open", "pyramiding", "gate_dwell",
        "market too young", "counter-trend", "strong trend", "drift too large",
        "no depth data",
    ]) {
        return RefusalClass::Guard(None);
    }

    RefusalClass::Market
}

/// The tag printed beside a ledger line.
fn refusal_tag(class: &RefusalClass, schema: &[crate::api::config_schema::ConfigFieldSchema]) -> String {
    let knob_suffix = |k: &str| {
        match schema.iter().find(|f| f.key == k) {
            Some(f) if f.advanced => format!("{k}, operator-only"),
            Some(_) => k.to_string(),
            None => format!("{k}, operator-only"),
        }
    };
    match class {
        RefusalClass::Arithmetic => "[arithmetic]".to_string(),
        RefusalClass::Guard(None) => "[guard]".to_string(),
        RefusalClass::Guard(Some(k)) => format!("[guard: {}]", knob_suffix(k)),
        RefusalClass::Market => "[market]".to_string(),
        RefusalClass::Knob(k) => format!("[knob: {}]", knob_suffix(k)),
    }
}

/// Reason text as shown in the prompt: capped so one Maker line with three
/// verbose legs does not eat the section's budget.
const LEDGER_REASON_CHARS: usize = 60;
const LEDGER_DETAIL_CHARS: usize = 96;

fn short_strategy(name: &str) -> String {
    name.replace("Strategy", "")
}

fn fmt_window(secs: i64) -> String {
    if secs < 90 {
        format!("{secs}s")
    } else if secs < 5400 {
        format!("{}m", (secs + 30) / 60)
    } else {
        format!("{:.1}h", secs as f64 / 3600.0)
    }
}

/// Render the refusal ledger section of the user prompt.
///
/// Budget: one line per viper that was refused, `REPORT_REFUSAL_KINDS` reasons
/// each with a class tag, and the latest verbatim line for the top reason when
/// it carries numbers the normalized form dropped. Vipers with nothing in the
/// window share one line. Measured at roughly 45 tokens per active viper with
/// short literal reasons and about 80 with the Maker's verbose legs. A typical
/// hour, where most vipers carry one or two reasons, costs 300–450 tokens for a
/// nine-viper crypto squadron; the busy case the test below constructs (every
/// viper refused by three gates, each with a "latest" line) measures ~720.
fn refusal_ledger_lines(reports: &[crate::helpers::viper_status::ViperRefusalReport]) -> Vec<String> {
    use crate::helpers::viper_status::{DISABLED_IN_CONFIG, IDLE_NO_MARKET};
    let mut lines = Vec::new();
    if reports.is_empty() {
        return lines;
    }
    let schema = crate::api::config_schema::config_schema();
    let window = reports.iter().map(|r| r.window_secs).max().unwrap_or(0);
    lines.push(format!(
        "== Why entries were refused (last {}; 50ms ticks per viper, count× reason [class]) ==",
        fmt_window(window),
    ));
    lines.push(
        "[arithmetic]/[guard]/[market] = the strategy working. Only [knob: X] is a candidate for change, \
         and not when X is operator-only."
            .to_string(),
    );
    let mut quiet: Vec<String> = Vec::new();
    for r in reports {
        let name = short_strategy(&r.strategy);
        if r.ticks == 0 || r.reasons.is_empty() {
            let state = match r.last_reason.as_deref() {
                Some(DISABLED_IN_CONFIG) => "disabled".to_string(),
                Some(IDLE_NO_MARKET) => "waiting for a market".to_string(),
                Some(other) => truncate_on_char_boundary(other, 40).to_string(),
                None => "no refusals".to_string(),
            };
            quiet.push(format!("{name} ({state})"));
            continue;
        }
        let parts: Vec<String> = r.reasons.iter()
            .filter(|t| t.count_since_report > 0)
            .take(crate::helpers::viper_status::REPORT_REFUSAL_KINDS)
            .map(|t| {
                let class = classify_refusal(&r.strategy, &t.reason);
                format!(
                    "{}× {} {}",
                    t.count_since_report,
                    truncate_on_char_boundary(&t.reason, LEDGER_REASON_CHARS),
                    refusal_tag(&class, &schema),
                )
            })
            .collect();
        lines.push(format!("{name}: {} refused — {}", r.ticks, parts.join("; ")));
        if let Some(top) = r.reasons.first() {
            if top.count_since_report > 0 && top.last_detail != top.reason && !top.last_detail.is_empty() {
                lines.push(format!(
                    "  latest: \"{}\"",
                    truncate_on_char_boundary(&top.last_detail, LEDGER_DETAIL_CHARS),
                ));
            }
        }
    }
    if !quiet.is_empty() {
        lines.push(format!("No refusals in window: {}", quiet.join(", ")));
    }
    lines
}

/// Minutes-ago rendering for an RFC 3339 timestamp; blank when unparseable.
fn ago_from_rfc3339(ts: &str) -> String {
    chrono::DateTime::parse_from_rfc3339(ts)
        .ok()
        .map(|t| fmt_window((chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_seconds().max(0)))
        .map(|w| format!("{w} ago"))
        .unwrap_or_default()
}

/// Render the proposals already pending or recently applied on this squadron,
/// so a batch cannot take the last batch's output as a fresh baseline.
fn in_flight_lines(actions: &[db::LlmActionRow]) -> Vec<String> {
    let mut lines = Vec::new();
    if actions.is_empty() {
        return lines;
    }
    lines.push("== Changes already in flight on this squadron (do not stack another step on these) ==".to_string());
    for a in actions {
        let state = match a.status.as_str() {
            "proposed" => format!("proposed {}, awaiting approval", ago_from_rfc3339(&a.ts)),
            "applied" => format!("applied {}", ago_from_rfc3339(a.status_ts.as_deref().unwrap_or(&a.ts))),
            other => other.to_string(),
        };
        lines.push(format!(
            "- {}: {} -> {} — {}",
            a.field,
            a.from_value.trim_matches('"'),
            a.to_value.trim_matches('"'),
            state,
        ));
    }
    lines
}

// ── Prompt builder ────────────────────────────────────────────────────────────

/// [`build_user_prompt_for`] for a squadron with no coin of its own.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn build_user_prompt(
    session_trades: &[db::TradeRow],
    prior_trades: Option<&[db::TradeRow]>,
    open_positions: &[db::OpenPositionRow],
    session_pnl: rust_decimal::Decimal,
    starting_collateral: rust_decimal::Decimal,
    session_id: &str,
    dyn_cfg: &DynamicConfig,
    fewshot: &[db::LlmActionRow],
    squadron_class: &str,
    allowed_vipers: &[String],
    refusals: &[crate::helpers::viper_status::ViperRefusalReport],
    in_flight: &[db::LlmActionRow],
) -> String {
    build_user_prompt_for(
        session_trades, prior_trades, open_positions, session_pnl, starting_collateral, session_id,
        dyn_cfg, fewshot, squadron_class, None, allowed_vipers, refusals, in_flight,
    )
}

/// Format recent trades + session stats into a concise user prompt.
/// Accepts both current-session trades and optional prior-session context.
#[allow(clippy::too_many_arguments)]
fn build_user_prompt_for(
    session_trades: &[db::TradeRow],
    prior_trades: Option<&[db::TradeRow]>,
    open_positions: &[db::OpenPositionRow],
    session_pnl: rust_decimal::Decimal,
    starting_collateral: rust_decimal::Decimal,
    session_id: &str,
    dyn_cfg: &DynamicConfig,
    fewshot: &[db::LlmActionRow],
    // Market class this squadron flies (`crypto`, `sports`, `politics`). The
    // trade list below is instance-wide, so the prompt names the class the
    // config belongs to and tags every row with its own.
    squadron_class: &str,
    // The coin of a crypto squadron, which tells two crypto squadrons apart.
    squadron_underlying: Option<&str>,
    // Viper kinds linked to this squadron's market class — the only ones worth
    // offering the model, since a proposal into a viper the squadron does not
    // fly can never take effect.
    allowed_vipers: &[String],
    // The refusal ledger for this squadron's vipers over the window since the
    // advisor last looked: what stopped each entry, and how often.
    refusals: &[crate::helpers::viper_status::ViperRefusalReport],
    // Proposals on this squadron that are pending approval or were applied
    // recently, so the model does not stack a further step on them.
    in_flight: &[db::LlmActionRow],
) -> String {
    let mut lines = Vec::new();

    // [B100] Only this squadron's market class is analyzed. The whole
    // instance's list used to go in with a note to ignore other classes, and
    // the model spent its bullets explaining that a crypto script's trades
    // were "another squadron's" on every sports and politics briefing
    // (2026-11-08). Other squadrons appear as one shared-risk line.
    let (session_trades, other_trades): (Vec<&db::TradeRow>, Vec<&db::TradeRow>) =
        session_trades.iter().partition(|t| is_own_trade(t, squadron_class, squadron_underlying));

    lines.push(format!(
        "Session: {}  |  Account P&L (all squadrons): ${:.2}  |  Starting collateral: ${:.2}  |  This squadron's trades: {}  |  This squadron flies: {} markets",
        truncate_on_char_boundary(session_id, 16), // trim to readable date+time prefix
        session_pnl, starting_collateral, session_trades.len(), squadron_class
    ));
    // Rows with no recorded class belong to no squadron: said so, not
    // counted as another squadron's.
    let (unclassed, other_trades): (Vec<&db::TradeRow>, Vec<&db::TradeRow>) =
        other_trades.into_iter().partition(|t| t.market_class.is_none());
    let live_sum = |rows: &[&db::TradeRow]| -> (usize, f64, usize) {
        let live: Vec<&&db::TradeRow> = rows.iter().filter(|t| !t.ghost).collect();
        (live.len(), live.iter().map(|t| t.pnl.parse::<f64>().unwrap_or(0.0)).sum(), rows.len() - live.len())
    };
    if !other_trades.is_empty() {
        let (n, pnl, sim) = live_sum(&other_trades);
        lines.push(format!(
            "Other squadrons this session (shared account risk only, not this squadron's to tune or comment on): \
             {n} live trade(s), ${pnl:.2}; {sim} simulated row(s)"
        ));
    }
    if !unclassed.is_empty() {
        let (n, pnl, sim) = live_sum(&unclassed);
        lines.push(format!(
            "Rows with no recorded market class (squadron unknown, shared account risk only): \
             {n} live trade(s), ${pnl:.2}; {sim} simulated row(s)"
        ));
    }
    lines.push(String::new());
    // ── Current session trades ────────────────────────────────────────────────
    if !session_trades.is_empty() {
        lines.push(format!("=== CURRENT SESSION TRADES (newest first, this squadron's `{squadron_class}` markets) ==="));
        lines.push("`sim` rows are simulated and not money.".to_string());
        lines.push(
            "ts | class | mode | strategy | market | side | entry | exit | shares | pnl | reason".to_string(),
        );
        lines.push("-".repeat(90));
        for t in &session_trades {
            lines.push(format!(
                "{} | {} | {} | {} | {} | {} | {} | {} | {} | ${} | {}",
                &t.ts[5..16],
                trade_class(t),
                if t.ghost { "sim" } else { "live" },
                t.strategy.replace("Strategy", ""),
                truncate_on_char_boundary(&t.market, 32),
                t.side,
                t.entry_price,
                t.exit_price,
                t.shares,
                t.pnl,
                t.reason,
            ));
        }

        // Current session summary. Real rows only: the simulated lanes (GBoost
        // and Anchor shadows, instance ghost mode) are listed above as `sim`
        // and would otherwise dominate the headline on an instance where a
        // shadow lane books an hourly settlement, which is exactly the trade
        // log footer bug 1.5.1 fixed on the dashboard.
        let tally = |rows: &mut dyn Iterator<Item = &db::TradeRow>| -> (usize, usize, f64) {
            rows.fold((0, 0, 0.0), |(w, l, p), t| {
                let pnl: f64 = t.pnl.parse().unwrap_or(0.0);
                if pnl > 0.0 { (w + 1, l, p + pnl) }
                else if pnl < 0.0 { (w, l + 1, p + pnl) }
                else { (w, l, p) }
            })
        };
        let (wins, losses, total_pnl_f) = tally(&mut session_trades.iter().copied().filter(|t| !t.ghost));
        let win_rate = if wins + losses > 0 {
            (wins as f64 / (wins + losses) as f64) * 100.0
        } else { 0.0 };

        lines.push(String::new());
        lines.push(format!(
            "Current session, live rows only, this squadron: {} wins / {} losses | Win rate: {:.0}% | P&L: ${:.2}",
            wins, losses, win_rate, total_pnl_f
        ));
        let sim_rows = session_trades.iter().filter(|t| t.ghost).count();
        if sim_rows > 0 {
            let (sw, sl, sp) = tally(&mut session_trades.iter().copied().filter(|t| t.ghost));
            lines.push(format!(
                "Simulated rows, not money, excluded above: {} ({} wins / {} losses / ${:.2})",
                sim_rows, sw, sl, sp
            ));
        }

        // Strategy-level breakdown for current session, live rows only; a
        // strategy whose rows are all simulated is listed as such.
        let mut by_strategy: std::collections::HashMap<&str, (usize, usize, f64, usize)> =
            std::collections::HashMap::new();
        for t in &session_trades {
            let strat = t.strategy.as_str();
            let entry = by_strategy.entry(strat).or_insert((0, 0, 0.0, 0));
            if t.ghost {
                entry.3 += 1;
                continue;
            }
            let pnl: f64 = t.pnl.parse().unwrap_or(0.0);
            if pnl > 0.0 { entry.0 += 1; }
            else if pnl < 0.0 { entry.1 += 1; }
            entry.2 += pnl;
        }
        lines.push("Per-strategy (current session, live rows; simulated rows counted separately):".to_string());
        let mut strat_entries: Vec<_> = by_strategy.into_iter().collect();
        strat_entries.sort_by(|a, b| b.1.2.partial_cmp(&a.1.2).unwrap_or(std::cmp::Ordering::Equal));
        for (strat, (w, l, p, sim)) in strat_entries {
            let sim_note = if sim > 0 { format!(" | {sim} simulated row(s), not money") } else { String::new() };
            lines.push(format!("  {}: {} wins / {} losses / ${:.2}{}", strat.replace("Strategy", ""), w, l, p, sim_note));
        }
    } else {
        lines.push("NO TRADES this session.".to_string());
        lines.push(
            "The engine has been evaluating every tick and every entry was refused. \
             The refusal ledger below says by which gate and how often. Decide from it \
             whether the gates are refusing correctly (then say so and propose nothing) \
             or whether a specific [knob] threshold is miscalibrated."
                .to_string(),
        );
    }

    // ── Refusal ledger ────────────────────────────────────────────────────────
    // Placed ahead of the config so the model reads what happened before it
    // reads what it may change.
    let ledger = refusal_ledger_lines(refusals);
    if !ledger.is_empty() {
        lines.push(String::new());
        lines.extend(ledger);
    }

    let in_flight_section = in_flight_lines(in_flight);
    if !in_flight_section.is_empty() {
        lines.push(String::new());
        lines.extend(in_flight_section);
    }

    // ── Prior session context (supplemental) ─────────────────────────────────
    if let Some(prior) = prior_trades {
        // Same scope as the current session [B100].
        let prior: Vec<&db::TradeRow> = prior.iter().filter(|t| is_own_trade(t, squadron_class, squadron_underlying)).collect();
        if !prior.is_empty() {
            lines.push(String::new());
            lines.push(format!(
                "=== PRIOR SESSION CONTEXT ({} recent trades — for pattern recognition only) ===",
                prior.len()
            ));
            lines.push(
                "ts | class | mode | strategy | market | side | entry | exit | shares | pnl | reason".to_string(),
            );
            lines.push("-".repeat(90));
            for t in &prior {
                lines.push(format!(
                    "{} | {} | {} | {} | {} | {} | {} | {} | {} | ${} | {}",
                    truncate_on_char_boundary(&t.ts, 16),
                    trade_class(t),
                    if t.ghost { "sim" } else { "live" },
                    t.strategy.replace("Strategy", ""),
                    truncate_on_char_boundary(&t.market, 32),
                    t.side,
                    t.entry_price,
                    t.exit_price,
                    t.shares,
                    t.pnl,
                    t.reason,
                ));
            }
        }
    }

    lines.push(String::new());
    lines.push("== Current Live Configuration ==".to_string());
    // Every viper switch, including the ones added after this line was first
    // written (FairValue, Convergence, Anchor, Bookline); a flag missing here
    // read to the model as a viper that did not exist. A viper this squadron's
    // market class does not fly reads `n/a`, not `false`: on a politics
    // squadron `Anchor=false` is literally true of the config row and still
    // the wrong thing to tell the model, which took it as the viper having
    // been switched off while its (crypto) trades were in flight.
    let sw = |kind: &str, on: bool| switch_state(kind, on, allowed_vipers);
    lines.push(format!(
        "Ghost mode: {} | Strategies enabled on this squadron (n/a = not flown on this market class): \
         Momentum={}, Maker={}, Basis={}, GBoost={}, TimeDecay={}, Arbitrage={}, TrendCapture={}, \
         FairValue={}, Convergence={}, Anchor={}, ClosingSniper={}, Bookline={}",
        dyn_cfg.ghost_mode,
        sw("momentum", dyn_cfg.enable_momentum), sw("maker", dyn_cfg.enable_maker),
        sw("basis", dyn_cfg.enable_basis), sw("gboost", dyn_cfg.enable_gboost),
        sw("time_decay", dyn_cfg.enable_time_decay), sw("arbitrage", dyn_cfg.enable_arbitrage),
        sw("trendcapture", dyn_cfg.enable_trendcapture), sw("fairvalue", dyn_cfg.enable_fairvalue),
        sw("convergence", dyn_cfg.enable_convergence), sw("anchor", dyn_cfg.anchor_enabled),
        sw("sniper", dyn_cfg.sniper_enabled), sw("bookline", dyn_cfg.bookline_enabled),
    ));
    lines.push(format!(
        "Momentum: momentum_stop_loss_pct={:.0}%, momentum_target_profit_pct={:.0}%, momentum_min_trade_size_usdc=${}, momentum_max_trade_size_usdc=${}, momentum_max_exposure_usdc=${}",
        dyn_cfg.momentum_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.momentum_target_profit_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.momentum_min_trade_size_usdc,
        dyn_cfg.momentum_max_trade_size_usdc,
        dyn_cfg.momentum_max_exposure_usdc,
    ));
    lines.push(format!(
        "  Velocity threshold: {:.3}% of oracle price/5s (e.g. BTC@$100k → ${}/5s) | short_window_fraction={} | max_entry_price=${}",
        config::MOMENTUM_THRESHOLD_PCT * rust_decimal_macros::dec!(100),
        config::BTC_MOMENTUM_THRESHOLD,
        config::MOMENTUM_SHORT_WINDOW_FRACTION,
        config::MAX_MOMENTUM_ENTRY_PRICE,
    ));
    lines.push(format!(
        "Maker: maker_max_entry_price=${}, maker_min_entry_price=${}, maker_stop_loss_pct={:.0}%, maker_target_profit_pct={:.0}%, maker_max_exposure_usdc=${}",
        dyn_cfg.maker_max_entry_price, dyn_cfg.maker_min_entry_price,
        dyn_cfg.maker_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.maker_target_profit_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.maker_max_exposure_usdc,
    ));
    lines.push(format!(
        "GBoost: gboost_planb_margin={}, gboost_planb_side_margin={}, gboost_planb_trade_size_usdc=${}, gboost_max_exposure_usdc=${}, gboost_planb_take_profit_pct={:.0}%, gboost_planb_stop_loss_pct={:.0}%",
        dyn_cfg.gboost_planb_margin,
        dyn_cfg.gboost_planb_side_margin,
        dyn_cfg.gboost_planb_trade_size_usdc,
        dyn_cfg.gboost_max_exposure_usdc,
        dyn_cfg.gboost_planb_take_profit_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.gboost_planb_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
    ));
    lines.push(format!(
        "Basis: basis_stop_loss_pct={:.0}%, basis_target_profit_pct={:.0}%, basis_max_exposure_usdc=${}",
        dyn_cfg.basis_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.basis_target_profit_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.basis_max_exposure_usdc,
    ));
    lines.push(format!(
        "TimeDecay: time_decay_position_size_usdc=${}, time_decay_stop_loss_pct={:.0}%, time_decay_max_entry_price=${}, time_decay_max_exposure_usdc=${}, time_decay_gate_dwell_secs={}, time_decay_lone_leg_stop_spread_mult={}",
        dyn_cfg.time_decay_position_size_usdc,
        dyn_cfg.time_decay_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.time_decay_max_entry_price,
        dyn_cfg.time_decay_max_exposure_usdc,
        dyn_cfg.time_decay_gate_dwell_secs,
        dyn_cfg.time_decay_lone_leg_stop_spread_mult,
    ));
    lines.push(format!(
        "TrendCapture: trendcapture_stop_loss_pct={:.0}%, trendcapture_target_profit_pct={:.0}%, trendcapture_min_trade_size_usdc=${}, trendcapture_max_trade_size_usdc=${}, trendcapture_max_entry_price=${}, trendcapture_max_exposure_usdc=${}",
        dyn_cfg.trendcapture_stop_loss_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.trendcapture_target_profit_pct * rust_decimal::Decimal::ONE_HUNDRED,
        dyn_cfg.trendcapture_min_trade_size_usdc,
        dyn_cfg.trendcapture_max_trade_size_usdc,
        dyn_cfg.trendcapture_max_entry_price,
        dyn_cfg.trendcapture_max_exposure_usdc,
    ));

    lines.push(String::new());
    lines.push("Please analyze the above and provide recommendations as instructed. Tightening and no change are both valid outcomes.".to_string());

    // ── Open positions (in-flight, not yet closed) ───────────────────────────
    if !open_positions.is_empty() {
        lines.push(String::new());
        lines.push(format!("== Open Positions ({} currently in-flight, whole instance) ==", open_positions.len()));
        lines.push("class | mode | strategy | side | market | entry_price | shares".to_string());
        for p in open_positions {
            lines.push(format!(
                "{} | {} | {} | {} | {} | {} | {}",
                p.market_class.as_deref().unwrap_or("-"),
                if p.ghost_mode { "sim" } else { "live" },
                p.strategy.replace("Strategy", ""),
                p.side,
                truncate_on_char_boundary(&p.market, 32),
                p.entry_price,
                p.shares,
            ));
        }
        lines.push("Note: these positions are open and awaiting exit/settlement. Account for the live ones in your P&L and risk assessment; `sim` rows are simulated and not money.".to_string());
    }

    // ── Machine-editable key list for the proposals json block ────────────────
    // Exact serde keys + current values + allowed bounds, restricted to Basic
    // (non-advanced) fields of Global + currently-enabled vipers to keep the
    // prompt compact for small local models. Values are the RAW config values
    // (fractions, not display percentages).
    lines.push(String::new());
    lines.push("== Machine-Editable Keys ==".to_string());
    lines.push("Use ONLY these exact keys in the proposals json block (key = current [min..max]):".to_string());
    lines.push("(A parameter not listed below cannot be changed; do not propose it.)".to_string());
    let cfg_json = serde_json::to_value(dyn_cfg).unwrap_or(serde_json::Value::Null);
    // A key this venue's build ignores is not offered (`ConfigFieldSchema::venues`).
    for f in crate::api::config_schema::config_schema_for_venue(crate::venues::venue_name()) {
        if f.advanced {
            continue;
        }
        // Instance-level switches are refused at validation whatever the model
        // proposes (`llm_patch` rejects every `GLOBAL_SEMANTICS_KEYS` proposal),
        // so offering them only spends the change budget on dead proposals.
        if crate::helpers::dynamic_config::GLOBAL_SEMANTICS_KEYS.contains(&f.key) {
            continue;
        }
        // Skip fields of disabled vipers — proposing into a dormant strategy
        // wastes the 4-change budget (enable flags themselves stay listed).
        if let Some(enable_key) = f.enable_key {
            let enabled = cfg_json
                .get(enable_key)
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if !enabled && f.key != enable_key {
                continue;
            }
            // And skip vipers this squadron's market class does not fly at all.
            // A politics squadron runs Arbitrage and Maker; offering it Momentum
            // or GBoost invites proposals that could never take effect and burns
            // the change budget on them. `enable_maker` → `maker` is exact,
            // which is why the enable key is used rather than the display group.
            if foreign_to_class(enable_key, allowed_vipers) {
                continue;
            }
        }
        let current = cfg_json
            .get(f.key)
            .map(|v| match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .unwrap_or_else(|| "?".to_string());
        let bounds = match (f.min, f.max) {
            (Some(mn), Some(mx)) => format!(" [{mn}..{mx}]"),
            (Some(mn), None) => format!(" [min {mn}]"),
            (None, Some(mx)) => format!(" [max {mx}]"),
            (None, None) => String::new(),
        };
        lines.push(format!("{} = {}{}", f.key, current, bounds));
    }

    // ── Prior proposal track record (few-shot, S7) ────────────────────────────
    // The model's own history: what got applied and how it scored, what a
    // human rejected, what the circuit breaker undid. Explicit instruction to
    // learn from it rather than repeat mistakes.
    if !fewshot.is_empty() {
        lines.push(String::new());
        lines.push("== Prior Proposal Outcomes ==".to_string());
        lines.push("Your recent config proposals and their results. Do NOT repeat rejected or reverted changes; favor patterns that scored positive:".to_string());
        for a in fewshot {
            let change = format!(
                "{}: {} -> {}",
                a.field,
                a.from_value.trim_matches('"'),
                a.to_value.trim_matches('"'),
            );
            let result = match a.status.as_str() {
                "reverted" => "REVERTED by circuit breaker (P&L drawdown after apply)".to_string(),
                "rejected" => format!(
                    "REJECTED — {}",
                    a.status_detail.as_deref().unwrap_or(&a.reason),
                ),
                _ => match a.outcome_score {
                    Some(s) => format!("applied, P&L {}{:.2} over the scoring window", if s >= 0.0 { "+$" } else { "-$" }, s.abs()),
                    None => "applied, outcome pending".to_string(),
                },
            };
            lines.push(format!("- {} — {}", change, result));
        }
    }

    lines.join("\n")
}

// ── Provider API calls ────────────────────────────────────────────────────────

/// Output token cap shared by all providers (Ollama `num_predict`,
/// OpenAI/Anthropic `max_tokens`) — sized for the ≤250-word structured report.
use crate::config::LLM_MAX_OUTPUT_TOKENS;

/// The operator's output-token ceiling, live.
///
/// `llm_max_output_tokens` is a Deployment-group knob, editable in Setup, and
/// all three risk profiles set it — but every provider call read the
/// compile-time `LLM_MAX_OUTPUT_TOKENS` instead, so the knob governed nothing.
/// Its own help text tells the operator to raise it when recommendations arrive
/// truncated, advice that could not work: raising it changed no behavior at all.
///
/// Read from the live global broadcast rather than the DB — this sits on the
/// request path and the value is global by definition. Falls back to the
/// compile-time constant before the sender is registered.
fn max_output_tokens() -> u32 {
    crate::helpers::dynamic_config::global_config_tx()
        .map(|tx| tx.borrow().llm_max_output_tokens)
        .unwrap_or(LLM_MAX_OUTPUT_TOKENS)
}
/// Low temperature: consistent, factual recommendations.
const LLM_TEMPERATURE: f32 = 0.3;

async fn call_ollama(
    client: &Client,
    ollama_base_url: &str,
    model: &str,
    system: &str,
    user_prompt: &str,
) -> anyhow::Result<LlmReply> {
    let url = format!("{}/api/chat", ollama_base_url.trim_end_matches('/'));

    let request = OllamaRequest {
        model: model.to_string(),
        messages: vec![
            ChatMessage {
                role: "system".to_string(),
                content: system.to_string(),
            },
            ChatMessage {
                role: "user".to_string(),
                content: user_prompt.to_string(),
            },
        ],
        stream: false,
        options: OllamaOptions {
            num_predict: max_output_tokens(),
            temperature: LLM_TEMPERATURE,
            // Room for the system prompt (~2,100 tokens), a user prompt that now
            // carries the refusal ledger and the in-flight proposals (~2,000
            // tokens on a busy nine-viper squadron), and the output cap. At 4096
            // Ollama silently truncated the front of the prompt, which is where
            // the system prompt lives. The KV cache for qwen2.5:3b at this size
            // is about 300 MB.
            num_ctx: 8192,
        },
    };

    let resp = client
        .post(&url)
        .json(&request)
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow::anyhow!("Ollama HTTP {}: {}", status, body));
    }

    let ollama_resp: OllamaResponse = resp.json().await?;
    Ok(LlmReply {
        content: ollama_resp.message.content.trim().to_string(),
        truncated_by_length: matches!(ollama_resp.done_reason.as_deref(), Some("length")),
    })
}

async fn call_openai_compatible(
    client: &Client,
    base_url: &str,
    api_key: &str,
    model: &str,
    system: &str,
    user_prompt: &str,
) -> anyhow::Result<LlmReply> {
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));

    let request = OpenAiRequest {
        model: model.to_string(),
        messages: vec![
            ChatMessage { role: "system".to_string(), content: system.to_string() },
            ChatMessage { role: "user".to_string(), content: user_prompt.to_string() },
        ],
        max_tokens: max_output_tokens(),
        temperature: LLM_TEMPERATURE,
    };

    let resp = client
        .post(&url)
        .bearer_auth(api_key)
        .json(&request)
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        // Body may echo request details but never the key; safe to surface.
        return Err(anyhow::anyhow!("OpenAI-compatible HTTP {}: {}", status, body));
    }

    let parsed: OpenAiResponse = resp.json().await?;
    let choice = parsed
        .choices
        .into_iter()
        .next()
        .ok_or_else(|| anyhow::anyhow!("OpenAI-compatible response had no choices"))?;
    Ok(LlmReply {
        content: choice.message.content.trim().to_string(),
        truncated_by_length: matches!(choice.finish_reason.as_deref(), Some("length")),
    })
}

async fn call_anthropic(
    client: &Client,
    base_url: &str,
    api_key: &str,
    model: &str,
    system: &str,
    user_prompt: &str,
) -> anyhow::Result<LlmReply> {
    let url = format!("{}/v1/messages", base_url.trim_end_matches('/'));

    let temperature = anthropic_accepts_temperature(model).then_some(LLM_TEMPERATURE);
    if temperature.is_none() {
        debug!("🤖 LLM Advisor: {model} does not accept `temperature` — using the model's default sampling");
    }
    let request = AnthropicRequest {
        model: model.to_string(),
        // One breakpoint, on the only block that is byte-identical every call.
        system: vec![AnthropicSystemBlock {
            kind: "text",
            text: system.to_string(),
            cache_control: Some(AnthropicCacheControl { kind: "ephemeral" }),
        }],
        messages: vec![ChatMessage { role: "user".to_string(), content: user_prompt.to_string() }],
        max_tokens: max_output_tokens(),
        temperature,
    };

    let resp = client
        .post(&url)
        .header("x-api-key", api_key)
        .header("anthropic-version", "2023-06-01")
        .json(&request)
        .send()
        .await?;

    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow::anyhow!("Anthropic HTTP {}: {}", status, body));
    }

    let parsed: AnthropicResponse = resp.json().await?;
    let content = parsed
        .content
        .iter()
        .map(|c| c.text.as_str())
        .collect::<Vec<_>>()
        .join("")
        .trim()
        .to_string();
    // Report the cache counters every call. A cached prefix bills at roughly a
    // tenth of input price, but the failure mode is silent: too short a prefix,
    // or any byte changing ahead of the breakpoint, simply produces no cache
    // entry with no error. A run of calls where `read` stays 0 is the only
    // evidence that would show, so it is logged rather than presumed.
    let u = &parsed.usage;
    if u.cache_creation_input_tokens > 0 || u.cache_read_input_tokens > 0 {
        debug!(
            "🤖 LLM Advisor: tokens in={} cache write={} cache read={}",
            u.input_tokens, u.cache_creation_input_tokens, u.cache_read_input_tokens,
        );
    } else if u.input_tokens > 0 {
        debug!(
            "🤖 LLM Advisor: tokens in={} — nothing cached this call. Expected on the \
             first call of a cycle; persistent zeros mean the prompt prefix is not \
             caching (model minimum not met, or something varies ahead of the breakpoint).",
            u.input_tokens,
        );
    }

    if content.is_empty() {
        return Err(anyhow::anyhow!("Anthropic response had no text content"));
    }
    Ok(LlmReply {
        content,
        truncated_by_length: matches!(parsed.stop_reason.as_deref(), Some("max_tokens")),
    })
}

// ── Main advisor loop ─────────────────────────────────────────────────────────

/// Per-squadron memory of what the advisor last analyzed, so an unchanged
/// situation is not re-analyzed at full price every interval.
///
/// The loop below used to call the LLM on every tick unconditionally, and the
/// comment defending that said "0 trades is itself a meaningful signal". True the
/// first time; false the twenty-fourth. On 2026-08-28 the Ireland instance made
/// 33 provider calls in 4.5 hours and 24 of them analyzed byte-identical input:
/// the same two trades, the same P&L, the same open positions. The advisor cannot
/// say anything new about state it has already seen, and every customer running
/// this pays their own provider for each repeat.
///
/// Value is (fingerprint of the last analyzed inputs, consecutive skips since).
fn advisor_seen_state() -> &'static std::sync::Mutex<std::collections::HashMap<String, (u64, u32)>> {
    static REG: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, (u64, u32)>>,
    > = std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Hash of everything that could change the advisor's answer. Deliberately
/// coarse: trade identities and counts, realized P&L, open exposure, and the
/// squadron's own config, since advice is relative to the settings in force.
fn advisor_input_fingerprint(
    trades: &[db::TradeRow],
    positions: &[db::OpenPositionRow],
    pnl: rust_decimal::Decimal,
    collateral: rust_decimal::Decimal,
    dyn_cfg: &DynamicConfig,
    // The refusal ledger. Counts change every tick and would defeat the skip,
    // so only the DOMINANT reason per viper is hashed: a squadron whose Maker
    // moves from "spread below fee floor" to "no seller" is a different
    // situation worth a call, and one that keeps refusing for the same reason
    // is not.
    refusals: &[crate::helpers::viper_status::ViperRefusalReport],
    // [B100] Only this squadron's class is in its prompt, so only its trades
    // are new input; another squadron's fill is not a reason to call.
    squadron_class: &str,
    squadron_underlying: Option<&str>,
) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    let trades: Vec<&db::TradeRow> = trades.iter().filter(|t| is_own_trade(t, squadron_class, squadron_underlying)).collect();
    trades.len().hash(&mut h);
    positions.len().hash(&mut h);
    for r in refusals {
        r.strategy.hash(&mut h);
        r.reasons.first().map(|t| t.reason.as_str()).unwrap_or("").hash(&mut h);
    }
    // TradeRow stores everything as strings and has no id column, so identity is
    // the timestamp plus market plus realized P&L. Hashing the rendered decimals
    // rather than floats keeps this exact and avoids float equality entirely.
    pnl.to_string().hash(&mut h);
    collateral.to_string().hash(&mut h);
    for t in trades {
        t.ts.hash(&mut h);
        t.market.hash(&mut h);
        t.pnl.hash(&mut h);
    }
    for p in positions {
        p.token_id.hash(&mut h);
        p.shares.hash(&mut h);
    }
    // Advice is relative to the config in force, so a tuning change warrants a
    // fresh look even when the trades are identical.
    serde_json::to_string(dyn_cfg).unwrap_or_default().hash(&mut h);
    h.finish()
}

/// Whether to spend a provider call on this squadron now.
///
/// Skips while the inputs are unchanged, but not forever: after
/// `LLM_ADVISOR_MAX_SKIPPED_CYCLES` consecutive skips it fires anyway, because
/// market conditions can move underneath an idle engine and that is exactly the
/// case the original always-call comment was protecting.
fn advisor_should_call(squadron_id: &str, fingerprint: u64) -> bool {
    let mut reg = match advisor_seen_state().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    match reg.get(squadron_id) {
        Some((prev, skips))
            if *prev == fingerprint && *skips < config::LLM_ADVISOR_MAX_SKIPPED_CYCLES =>
        {
            let n = skips + 1;
            reg.insert(squadron_id.to_string(), (fingerprint, n));
            debug!(
                "🤖 LLM Advisor: [{}] inputs unchanged, skipping provider call ({}/{} before a \
                 forced refresh)",
                squadron_id, n, config::LLM_ADVISOR_MAX_SKIPPED_CYCLES,
            );
            false
        }
        _ => {
            reg.insert(squadron_id.to_string(), (fingerprint, 0));
            true
        }
    }
}

/// Cycles remaining on a hard provider block, and the reason.
fn advisor_hard_block() -> &'static std::sync::Mutex<Option<(String, u32)>> {
    static REG: std::sync::OnceLock<std::sync::Mutex<Option<(String, u32)>>> =
        std::sync::OnceLock::new();
    REG.get_or_init(|| std::sync::Mutex::new(None))
}

// ── Advisor health, for the Control Tower ────────────────────────────────────
//
// Until 2026-10-08 the engine told the dashboard one thing about the advisor:
// whether the switch was on. Every failure mode after that was a log line on a
// box the operator may not be able to SSH into. A mistyped key made the loop
// log once and return, and the card said "awaiting first analysis" for the rest
// of the instance's life; a billing failure stood the loop down for twelve
// hours and the card said the same. This record is what the loop is doing now,
// in words an operator can act on, and the status endpoint serves it.

/// The advisor's current state. `state` is one of `starting`, `disabled`,
/// `misconfigured`, `waiting`, `ok`, `failing`, `standing_down`.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct AdvisorHealth {
    pub state: &'static str,
    /// The reason, for the states that have one: the configuration error, the
    /// provider's error text, or the failure the loop is standing down over.
    pub detail: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub interval_secs: u64,
    /// RFC-3339, the last analysis that was recorded.
    pub last_analysis_at: Option<String>,
    /// RFC-3339, the last provider call that failed.
    pub last_error_at: Option<String>,
    /// RFC-3339, when a stand-down ends and the loop calls the provider again.
    pub resumes_at: Option<String>,
    /// Configuration is read once at startup, so a fix to it needs a restart.
    /// A billing or key fix on the provider's side does not.
    pub restart_required: bool,
}

/// Provider error text can carry a whole JSON body. The card needs the first
/// line of it, not the transcript.
const HEALTH_DETAIL_MAX: usize = 240;

fn health_detail(text: &str) -> String {
    let one_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if one_line.chars().count() <= HEALTH_DETAIL_MAX {
        one_line
    } else {
        let cut: String = one_line.chars().take(HEALTH_DETAIL_MAX - 1).collect();
        format!("{cut}…")
    }
}

impl AdvisorHealth {
    fn starting() -> Self {
        Self {
            state: "starting", detail: None, provider: None, model: None,
            interval_secs: config::LLM_ADVISOR_INTERVAL_SECS,
            last_analysis_at: None, last_error_at: None, resumes_at: None, restart_required: false,
        }
    }

    fn disabled(&mut self) {
        self.state = "disabled";
        self.detail = Some("ENABLE_LLM_ADVISOR is off".to_string());
        self.restart_required = true;
    }

    fn misconfigured(&mut self, why: &str) {
        self.state = "misconfigured";
        self.detail = Some(health_detail(why));
        self.restart_required = true;
    }

    fn started(&mut self, provider: &str, model: &str, interval_secs: u64) {
        self.state = "waiting";
        self.detail = None;
        self.provider = Some(provider.to_string());
        self.model = Some(model.to_string());
        self.interval_secs = interval_secs;
        self.restart_required = false;
    }

    /// An analysis landed. A stand-down set earlier in the same cycle (one
    /// squadron's durable failure, another's success) still governs the next
    /// cycles, so it is kept; only its reason is refreshed by the next failure.
    fn analysis_recorded(&mut self, now: chrono::DateTime<chrono::Utc>) {
        self.last_analysis_at = Some(now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        if self.state == "standing_down" {
            return;
        }
        self.state = "ok";
        self.detail = None;
        self.resumes_at = None;
    }

    /// A failed call. Durable failures (billing, quota, a rejected key) become a
    /// stand-down with a resume time; transient ones are reported and retried
    /// next cycle.
    fn call_failed(&mut self, err: &str, durable: bool, backoff_cycles: u32, now: chrono::DateTime<chrono::Utc>) {
        self.detail = Some(health_detail(err));
        self.last_error_at = Some(now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        self.restart_required = false;
        if durable {
            self.state = "standing_down";
            // The block counts `backoff_cycles` skipped ticks after the failing
            // one; the retry is the tick after those, so one more interval.
            let resume = now + chrono::Duration::seconds((backoff_cycles as i64 + 1) * (self.interval_secs as i64));
            self.resumes_at = Some(resume.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        } else {
            self.state = "failing";
            self.resumes_at = None;
        }
    }

    /// The stand-down expired; the next call decides between `ok` and `failing`.
    fn backoff_expired(&mut self) {
        self.state = "waiting";
        self.resumes_at = None;
    }
}

fn advisor_health_cell() -> &'static std::sync::Mutex<AdvisorHealth> {
    static CELL: std::sync::OnceLock<std::sync::Mutex<AdvisorHealth>> = std::sync::OnceLock::new();
    CELL.get_or_init(|| std::sync::Mutex::new(AdvisorHealth::starting()))
}

fn update_health(f: impl FnOnce(&mut AdvisorHealth)) {
    let mut h = match advisor_health_cell().lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    f(&mut h);
}

/// A snapshot of the advisor's state for `/api/status`.
pub fn advisor_health() -> AdvisorHealth {
    match advisor_health_cell().lock() {
        Ok(g) => g.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    }
}

#[cfg(test)]
mod advisor_health_tests {
    use super::*;

    fn at(s: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&chrono::Utc)
    }

    /// The failure that motivated this: a mistyped key used to leave the card
    /// on "awaiting first analysis" forever. It now says what is wrong and
    /// that a restart is needed after the fix.
    #[test]
    fn a_misconfigured_provider_is_named_and_needs_a_restart() {
        let mut h = AdvisorHealth::starting();
        h.misconfigured("LLM_API_KEY is not set for provider 'anthropic'");
        assert_eq!(h.state, "misconfigured");
        assert_eq!(h.detail.as_deref(), Some("LLM_API_KEY is not set for provider 'anthropic'"));
        assert!(h.restart_required);
    }

    /// A billing failure stands the loop down for twelve cycles. The record
    /// carries when it resumes and that no restart is needed, which is what the
    /// log line says and the card never did.
    #[test]
    fn a_durable_failure_stands_down_until_a_stated_time_without_a_restart() {
        let mut h = AdvisorHealth::starting();
        h.started("anthropic", "claude-sonnet-5", 3600);
        assert_eq!(h.state, "waiting");
        h.call_failed("HTTP 400 billing_error: credit balance too low", true, 12, at("2026-10-08T01:40:17Z"));
        assert_eq!(h.state, "standing_down");
        // Twelve skipped hourly ticks, then the retry on the thirteenth.
        assert_eq!(h.resumes_at.as_deref(), Some("2026-10-08T14:40:17Z"));
        assert_eq!(h.last_error_at.as_deref(), Some("2026-10-08T01:40:17Z"));
        assert!(!h.restart_required);
        h.backoff_expired();
        assert_eq!(h.state, "waiting");
        assert!(h.resumes_at.is_none());
        assert!(h.detail.is_some(), "the last error stays readable until the next call settles it");
    }

    #[test]
    fn a_transient_failure_is_failing_and_retries_next_cycle() {
        let mut h = AdvisorHealth::starting();
        h.started("anthropic", "m", 3600);
        h.call_failed("connection timed out", false, 12, at("2026-10-08T01:00:00Z"));
        assert_eq!(h.state, "failing");
        assert!(h.resumes_at.is_none());
    }

    /// A recorded analysis clears the error state but keeps the error history.
    #[test]
    fn a_recorded_analysis_is_ok_and_keeps_the_history() {
        let mut h = AdvisorHealth::starting();
        h.started("anthropic", "m", 3600);
        h.call_failed("HTTP 500", false, 12, at("2026-10-08T01:00:00Z"));
        h.analysis_recorded(at("2026-10-08T02:00:00Z"));
        assert_eq!(h.state, "ok");
        assert!(h.detail.is_none());
        assert_eq!(h.last_analysis_at.as_deref(), Some("2026-10-08T02:00:00Z"));
        assert_eq!(h.last_error_at.as_deref(), Some("2026-10-08T01:00:00Z"));
    }

    /// Provider errors can carry a JSON body; the detail is one line, bounded.
    #[test]
    fn detail_is_one_bounded_line() {
        let long = format!("HTTP 400 {{\n  \"error\": \"{}\"\n}}", "x".repeat(600));
        let d = health_detail(&long);
        assert!(!d.contains('\n'));
        assert_eq!(d.chars().count(), HEALTH_DETAIL_MAX);
        assert!(d.ends_with('…'));
        assert_eq!(health_detail("short  text"), "short text");
    }

    /// Squadron A fails durably, squadron B succeeds in the same cycle: the
    /// next twelve cycles are still skipped, so the record stays standing down.
    #[test]
    fn a_success_in_the_same_cycle_does_not_clear_a_stand_down() {
        let mut h = AdvisorHealth::starting();
        h.started("anthropic", "m", 3600);
        h.call_failed("HTTP 400 billing_error", true, 12, at("2026-10-08T01:00:00Z"));
        h.analysis_recorded(at("2026-10-08T01:01:00Z"));
        assert_eq!(h.state, "standing_down");
        assert!(h.resumes_at.is_some());
        assert_eq!(h.last_analysis_at.as_deref(), Some("2026-10-08T01:01:00Z"));
    }

    /// The default provider is a local Ollama; when its host is down the probe
    /// fails before any call, and that used to leave the record untouched.
    #[test]
    fn an_unreachable_provider_is_failing_not_waiting() {
        let mut h = AdvisorHealth::starting();
        h.started("ollama", "llama3.1", 3600);
        h.call_failed("ollama unreachable at http://ollama:11434: connection refused", false, 12, at("2026-10-08T01:00:00Z"));
        assert_eq!(h.state, "failing");
        assert!(h.detail.as_deref().unwrap().contains("unreachable"));
    }

    #[test]
    fn disabled_says_which_switch() {
        let mut h = AdvisorHealth::starting();
        h.disabled();
        assert_eq!(h.state, "disabled");
        assert_eq!(h.detail.as_deref(), Some("ENABLE_LLM_ADVISOR is off"));
    }
}

/// True when a provider error is durable rather than transient: billing, quota
/// and authentication failures do not recover by being retried.
///
/// The case that prompted this: an exhausted Anthropic balance returned HTTP 400
/// "Your credit balance is too low" on every squadron, every cycle. Retrying that
/// cannot succeed, and it costs a pair of ERROR lines per squadron forever until
/// a human notices.
fn advisor_error_is_durable(err: &str) -> bool {
    let e = err.to_lowercase();
    [
        "credit balance is too low",
        "insufficient_quota",
        "invalid x-api-key",
        "authentication_error",
        "permission_error",
        "401 unauthorized",
        "403 forbidden",
    ]
    .iter()
    .any(|needle| e.contains(needle))
}

/// How far back an applied proposal still counts as "in flight" for the
/// ratchet guard. One day covers every batch the outcome scorer has not yet
/// closed the book on, and a few lines of prompt.
const IN_FLIGHT_APPLIED_LOOKBACK_SECS: i64 = 24 * 3600;

/// Proposals on `squadron_id` that are pending approval or were applied within
/// the lookback, newest first. Rows without a squadron (pre-scoping) are
/// ignored: they were written to a config nothing reads.
async fn in_flight_actions(pool: &sqlx::SqlitePool, squadron_id: &str) -> Vec<db::LlmActionRow> {
    let since = (chrono::Utc::now() - chrono::Duration::seconds(IN_FLIGHT_APPLIED_LOOKBACK_SECS)).to_rfc3339();
    let mut rows: Vec<db::LlmActionRow> = db::fetch_pending_llm_actions(pool).await
        .into_iter()
        .chain(db::fetch_llm_actions_applied_since(pool, &since).await)
        .filter(|a| a.squadron_id.as_deref() == Some(squadron_id))
        .collect();
    rows.sort_by(|a, b| b.id.cmp(&a.id));
    rows.dedup_by_key(|a| a.id);
    rows
}

/// Spawn this as a long-running tokio task at startup.
///
/// Whether the advisor is switched on: the `ENABLE_LLM_ADVISOR` env var when set
/// (1/true/yes/on, case-insensitive), otherwise the compile-time default. Also
/// served on `/api/status` so the dashboard can say "disabled" rather than
/// "awaiting first analysis" forever ([B43]).
pub fn advisor_enabled_setting() -> bool {
    match std::env::var("ENABLE_LLM_ADVISOR") {
        Ok(v) => matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"),
        Err(_) => config::ENABLE_LLM_ADVISOR,
    }
}

/// The task immediately checks ENABLE_LLM_ADVISOR and exits early if disabled,
/// so there is no cost to always registering it in main.rs.
///
/// **Multi-Asset CAG Advisor** — reads trades from ALL registered asset databases,
/// combines them into a unified portfolio analysis, and writes recommendations to
/// the primary DB for display on the CAG overview dashboard.
pub async fn run_llm_advisor_loop(
    tg_token: String,
    tg_chat_id: String,
    // Live session handles, when the venue keeps a SessionState. Only the intl
    // CLOB does; Kalshi and Polymarket US track P&L inside their own trade loops
    // and publish it to `pnl_history` instead, so they pass None and the loop
    // reads the latest snapshot from the database each cycle.
    session_pnl: Option<Arc<Mutex<rust_decimal::Decimal>>>,
    starting_collateral: Option<Arc<Mutex<rust_decimal::Decimal>>>,
    mut config_rx: tokio::sync::watch::Receiver<Arc<DynamicConfig>>,
    config_tx: Arc<tokio::sync::watch::Sender<Arc<DynamicConfig>>>,
    // The live registry, used to advise only on squadrons that actually exist.
    cag: crate::cag::Cag,
) {
    // Resolve the enable flag: the ENABLE_LLM_ADVISOR env var (if set) overrides
    // the compile-time default. This lets a single binary run the advisor on the
    // demo box while disabling it on the live box — the live .env sets
    // ENABLE_LLM_ADVISOR=false and .env.demo re-enables it (demo overrides win).
    // Accepts 1/true/yes/on (case-insensitive) as truthy; anything else is false.
    let advisor_enabled = advisor_enabled_setting();
    if !advisor_enabled {
        info!("🤖 LLM Advisor: disabled (ENABLE_LLM_ADVISOR=false)");
        update_health(|h| h.disabled());
        return;
    }

    // Resolve the LLM provider (ollama / openai / anthropic) from the environment.
    // Misconfiguration (unknown provider, missing key/model) disables the advisor
    // loudly rather than hammering a broken endpoint every interval.
    let provider = match LlmProvider::from_env() {
        Ok(p) => p,
        Err(e) => {
            error!("🤖 LLM Advisor: provider misconfigured — advisor disabled: {}", e);
            update_health(|h| h.misconfigured(&e.to_string()));
            return;
        }
    };

    // ── Autonomy scope guard ─────────────────────────────────────────────────
    // Auto-applies (and human approvals) land on the GLOBAL DynamicConfig via
    // `apply_patch_as`, but no patrol loop reads that record — squadrons run
    // their own per-squadron config, and new squadrons seed from compile-time
    // defaults rather than the global row. Of the 53 non-advanced (advisor-
    // tunable) schema fields, 52 are viper params that live in squadron config;
    // the one global field, `ghost_mode`, is held for human approval at every
    // tier. Tiers 2–3 therefore cannot move a single live strategy parameter.
    // Warn loudly rather than let the engine look like it is self-tuning.
    // Fix tracked in ROADMAP.md — "LLM advisor writes to a config no squadron
    // reads" (re-scope the advisor to run per squadron).
    let configured_tier = std::env::var("LLM_AUTONOMY_TIER")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .filter(|t| (1..=3).contains(t))
        .unwrap_or(1);
    if configured_tier > 1 {
        // Auto-apply now lands on the squadron's own config and reaches the
        // patrol loop on its next tick, so this is a live-money warning rather
        // than the "this does nothing" notice it replaced.
        warn!(
            "🤖 LLM autonomy tier {} is configured — accepted proposals will be applied to \
             squadron configs automatically and take effect on the next patrol tick. The circuit \
             breaker reverts them and demotes to tier 1 on a P&L drawdown.",
            configured_tier,
        );
    }

    info!(
        "🤖 LLM Advisor started (CAG multi-asset mode) — provider: {} | model: {} @ {} | interval: {}s | session: {}",
        provider.name(),
        provider.model(),
        provider.display_url(),
        config::LLM_ADVISOR_INTERVAL_SECS,
        db::current_session_id(),
    );
    update_health(|h| h.started(provider.name(), provider.model(), config::LLM_ADVISOR_INTERVAL_SECS));

    // Two HTTP clients with different timeout profiles:
    //
    // probe_client — used for the pre-flight health-check (Ollama GET /api/tags;
    //   hosted APIs skip the probe — their short connect_timeout catches outages).
    //   connect_timeout: 5 s  (fail fast if the container/host is unreachable)
    //   timeout:        10 s  (total; /api/tags returns in <1 s when healthy)
    //
    // inference_client — used for the actual chat call. Timeout is per-provider:
    //   Ollama: LLM_INFERENCE_TIMEOUT_SECS (480 s — measured on t3.large,
    //           qwen2.5:3b takes ~360–400s; 480s gives a 20% buffer).
    //   Hosted APIs (openai/anthropic): 120 s — they answer in seconds, and a
    //           tight timeout keeps retry cycles short.
    //
    // Previously the Ollama timeout was 360s — exactly at the model's natural
    // completion time — causing every first attempt to time out, triggering
    // needless retry cycles that consumed 12–17 min of a 30-min advisory interval.
    let probe_client = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_default();

    let http_client = Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(provider.inference_timeout())
        .build()
        .unwrap_or_default();

    // Skip the first tick so we don't fire immediately at startup before any
    // trades have occurred.
    let mut ticker = interval(Duration::from_secs(config::LLM_ADVISOR_INTERVAL_SECS));
    ticker.tick().await;

    loop {
        ticker.tick().await;

        // A durable provider failure (billing, quota, bad key) cannot be fixed by
        // trying again, so stand down instead of burning a call and a pair of
        // ERROR lines per squadron every interval. Self-heals when the backoff
        // expires, so topping up credits needs no restart.
        {
            let mut block = match advisor_hard_block().lock() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some((reason, remaining)) = block.clone() {
                if remaining > 0 {
                    *block = Some((reason.clone(), remaining - 1));
                    debug!(
                        "🤖 LLM Advisor: standing down for {} more cycle(s) after a durable \
                         provider failure: {}",
                        remaining - 1, reason,
                    );
                    continue;
                }
                *block = None;
                info!("🤖 LLM Advisor: provider backoff expired, retrying this cycle");
                update_health(|h| h.backoff_expired());
            }
        }

        // ── Gather data from ALL asset databases ──────────────────────────────
        // Collect trades from every registered asset pool (btc, eth, sol, etc.).
        // Tag each trade with its asset for the LLM to provide asset-specific insights.

        let primary_pool = match db::pool() {
            Some(p) => p,
            None => {
                warn!("🤖 LLM Advisor: primary DB pool not available, skipping cycle");
                continue;
            }
        };

        // Get all registered assets from the pool registry
        let registered_assets = db::available_assets();
        if registered_assets.is_empty() {
            warn!("🤖 LLM Advisor: no asset pools registered, skipping cycle");
            continue;
        }

        info!(
            "🤖 LLM Advisor: collecting trades from {} squadron(s): {}",
            registered_assets.len(),
            registered_assets.join(", ").to_uppercase()
        );

        // Collect session trades from all assets
        let mut all_session_trades = Vec::new();
        let mut all_open_positions = Vec::new();

        for asset in &registered_assets {
            if let Some(pool) = db::pool_for(asset) {
                let mut trades = db::get_session_trades(&pool).await;
                trades.retain(|t| t.strategy != crate::external::STRATEGY);
                let positions = db::get_open_positions(&pool).await;

                if !trades.is_empty() || !positions.is_empty() {
                    info!(
                        "🤖 LLM Advisor: {} squadron — {} trade(s), {} open position(s)",
                        asset.to_uppercase(), trades.len(), positions.len()
                    );
                }

                // Tag trades with their asset (we'll label them in the prompt)
                all_session_trades.extend(trades);
                all_open_positions.extend(positions);
            }
        }

        let session_id = db::current_session_id().to_string();

        // Session P&L and collateral, from the live handles where they exist and
        // from the newest `pnl_history` row otherwise. Both venues without a
        // SessionState already record that snapshot every dashboard sync, so
        // this is the same number their Control Tower shows — not a stand-in.
        let (current_pnl, collateral) = match (&session_pnl, &starting_collateral) {
            (Some(p), Some(c)) => (*p.lock().await, *c.lock().await),
            _ => {
                // Freshest snapshot across EVERY registered shard, not the
                // primary one.
                //
                // `db::pool()` returns whichever shard registered first, and on
                // Polymarket US that is `us` — a vestigial shard left behind
                // when the wings were renamed to us-sports / us-politics /
                // us-crypto. Nothing has written to it since 2026-08-23, so the
                // advisor found no snapshot and skipped EVERY cycle: that venue
                // produced no recommendation at all, and the tier-3 autonomy an
                // operator had switched on could never fire. It looked like a
                // quiet advisor rather than a broken one.
                //
                // The P&L history endpoint already hit this and already picks
                // the freshest pool for the same reason; this is that fix,
                // applied where it was missed.
                let latest = newest_pnl_snapshot_across_shards().await;
                match latest.as_ref() {
                    Some(row) => (
                        row.session_pnl.parse().unwrap_or(rust_decimal::Decimal::ZERO),
                        row.collateral.parse().unwrap_or(rust_decimal::Decimal::ZERO),
                    ),
                    // No snapshot yet — the venue has not completed a dashboard
                    // sync. Skip rather than reason about a portfolio of zero.
                    None => {
                        info!("🤖 LLM Advisor: no P&L snapshot yet — skipping this cycle");
                        continue;
                    }
                }
            }
        };
        // Kept only to drain the watch channel; the CONFIG the advisor reasons
        // about is now loaded per squadron below. The global record is not read.
        let _ = config_rx.borrow_and_update();

        // ── Autonomy circuit breaker (S3) ────────────────────────────────────
        // Every cycle, check whether session P&L has drawn down past the
        // breaker threshold since any auto-applied change; if so revert them,
        // demote to tier 1, and alert.
        {
            use rust_decimal::prelude::ToPrimitive;
            let knobs = crate::helpers::llm_policy::PolicyKnobs::from_env();
            if let Some(alert) = crate::helpers::llm_policy::circuit_breaker_check(
                &primary_pool,
                &config_tx,
                current_pnl.to_f64().unwrap_or(0.0),
                &knobs,
            ).await {
                if !tg_token.is_empty() && !tg_chat_id.is_empty() {
                    let _ = notifications::send_notification(&tg_token, &tg_chat_id, &alert).await;
                }
            }
        }

        // ── Outcome scoring (S7) ─────────────────────────────────────────────
        // Applied/reverted actions past the horizon get scored with the
        // session-P&L delta since their apply. Scores surface in the AI
        // Actions view and become the few-shot track record below.
        {
            use rust_decimal::prelude::ToPrimitive;
            let pnl_now = current_pnl.to_f64().unwrap_or(0.0);
            let horizon = outcome_horizon_secs();
            let before = (chrono::Utc::now() - chrono::Duration::seconds(horizon)).to_rfc3339();
            for a in db::fetch_llm_actions_needing_outcome(&primary_pool, &before).await {
                let base = a.pnl_at_apply.unwrap_or(pnl_now);
                let score = pnl_now - base;
                let detail = format!(
                    "session P&L Δ ${:.2} over ≥{}h since {} ({})",
                    score, horizon / 3600, a.status, a.field,
                );
                db::set_llm_action_outcome(&primary_pool, a.id, score, &detail).await;
                info!("🤖 LLM Advisor: outcome scored #{} {} → {:+.2}", a.id, a.field, score);
            }
        }

        // Track record for the prompt: recent rejections, reverts, and scored
        // applies — the model learns what worked and what got shot down.
        let fewshot = db::fetch_llm_fewshot_examples(&primary_pool, LLM_FEWSHOT_EXAMPLES).await;

        // ── Pre-flight: verify the provider is reachable before a long inference ──
        // Ollama gets a real endpoint probe (GET /api/tags, fast probe_client);
        // hosted APIs skip it. On failure we skip this cycle rather than block.
        if let Err(e) = provider.probe(&probe_client).await {
            warn!(
                "🤖 LLM Advisor: {} unreachable at {} — skipping cycle ({})",
                provider.name(), provider.display_url(), e
            );
            update_health(|h| h.call_failed(
                &format!("{} unreachable at {}: {}", provider.name(), provider.display_url(), e),
                false, config::LLM_ADVISOR_HARD_FAIL_BACKOFF_CYCLES, chrono::Utc::now(),
            ));
            continue;
        }

        // ── One advisory pass PER SQUADRON ───────────────────────────────────
        //
        // The advisor used to run a single pass against the global DynamicConfig
        // and apply back to it. No patrol loop reads that record — squadrons read
        // a per-squadron handle — so tiers 2 and 3 were structurally inert, and
        // worse, each cycle's prompt read back the global record the previous
        // cycle had mutated. The model saw its own past changes as current state
        // while nothing had actually moved, so its reasoning drifted further from
        // reality every cycle.
        //
        // Portfolio context (trades, P&L, open positions) stays fleet-wide — that
        // is genuinely global. The CONFIG half of the prompt, and every apply,
        // is now the squadron's own.
        // `squadron_configs` is a record of every squadron that has EVER run —
        // rows persist so an operator's tuning survives restarts and rotations.
        // Advising from it directly meant advising on squadrons that no longer
        // exist: on 2026-08-24 the intl advisor spent a cycle on `btc-open`, a
        // row left from an earlier era, and produced four recommendations the
        // operator could approve and did. They were written to a config that
        // nothing reads, while every surface reported them applied.
        //
        // Intersect with the live registry so a recommendation can always reach
        // the squadron it is about.
        // Squadron id → the asset key its vipers report under. The viper-status
        // registry is keyed by the patrol context's `crypto_filter`, which every
        // venue registers as the squadron summary's `asset` (lowercased on both
        // sides), so the summary is the bridge between the two namespaces.
        let live: std::collections::HashMap<String, String> = cag
            .list_squadrons()
            .into_iter()
            .filter(|sq| sq.state != "STOOD_DOWN")
            .map(|sq| (sq.id, sq.asset.to_lowercase()))
            .collect();
        let all_configured = db::list_squadron_configs(&primary_pool).await;
        let skipped: Vec<&str> = all_configured.iter()
            .filter(|(id, _)| !live.contains_key(id))
            .map(|(id, _)| id.as_str())
            .collect();
        if !skipped.is_empty() {
            debug!("🤖 LLM Advisor: skipping {} squadron(s) with config but no live squadron: {}",
                   skipped.len(), skipped.join(", "));
        }
        let squadrons: Vec<(String, String, String)> = all_configured
            .into_iter()
            .filter_map(|(id, class)| live.get(&id).map(|asset| (id.clone(), class, asset.clone())))
            .collect();
        if squadrons.is_empty() {
            info!("🤖 LLM Advisor: no squadrons configured yet — nothing to advise on this cycle");
            continue;
        }
        info!(
            "🤖 LLM Advisor: {} squadron(s) to advise: {}",
            squadrons.len(),
            squadrons.iter().map(|(id, c, _)| format!("{id} ({c})")).collect::<Vec<_>>().join(", "),
        );

        for (squadron_id, market_class, asset_key) in squadrons {
        let dyn_cfg = DynamicConfig::load_for_squadron(&squadron_id).await;
        let allowed_vipers = db::vipers_for_class(&primary_pool, &market_class).await;

        // [B100] This squadron's own trades decide whether the session is thin
        // and what counts as analyzed; another squadron's fills do not.
        let underlying = squadron_underlying(&market_class, &asset_key);
        let session_trade_count = all_session_trades.iter()
            .filter(|t| is_own_trade(t, &market_class, underlying)).count();
        // Supplemental context when this squadron's session is thin. We always
        // proceed to the call: 0 trades is itself a signal (settings may be too
        // stringent for the current market).
        let prior_trades: Option<Vec<db::TradeRow>> = if session_trade_count < LLM_ADVISOR_MIN_SESSION_TRADES {
            let prior: Vec<db::TradeRow> = db::get_previous_session_trades(
                &primary_pool, &market_class, LLM_ADVISOR_PRIOR_SESSION_SUPPLEMENT,
            ).await.into_iter().filter(|t| is_own_trade(t, &market_class, underlying)).collect();
            if prior.is_empty() {
                info!(
                    "🤖 LLM Advisor [{}]: {} session trade(s) (min {}), no prior history — thin-data analysis",
                    squadron_id, session_trade_count, LLM_ADVISOR_MIN_SESSION_TRADES,
                );
                None
            } else {
                info!(
                    "🤖 LLM Advisor [{}]: {} session trade(s) (below min {}), supplementing with {} prior-session trades",
                    squadron_id, session_trade_count, LLM_ADVISOR_MIN_SESSION_TRADES, prior.len(),
                );
                Some(prior)
            }
        } else {
            None
        };
        let total_trade_count = session_trade_count + prior_trades.as_ref().map(|p| p.len()).unwrap_or(0);

        // Peek at the refusal ledger first; it is only TAKEN (window reset)
        // once a provider call is actually spent on it, so a skipped cycle
        // lets the window keep accumulating rather than dropping its counts.
        let refusals_peek = crate::helpers::viper_status::refusal_report(&asset_key, false);

        // Nothing new to analyze? Do not pay for a restatement. See
        // `advisor_should_call` for why this is not a regression of the
        // deliberate "0 trades is itself a signal" behavior.
        let fingerprint = advisor_input_fingerprint(
            &all_session_trades, &all_open_positions, current_pnl, collateral, &dyn_cfg,
            &refusals_peek, &market_class, underlying,
        );
        if !advisor_should_call(&squadron_id, fingerprint) {
            continue;
        }
        let refusals = crate::helpers::viper_status::refusal_report(&asset_key, true);
        let refused_ticks: u64 = refusals.iter().map(|r| r.ticks).sum();

        // Proposals already pending or recently applied on THIS squadron, so
        // the model sees the moved baseline rather than treating the previous
        // batch's output as a fresh starting point.
        let in_flight = in_flight_actions(&primary_pool, &squadron_id).await;

        // ── Build prompt & call LLM (with retries) ───────────────────────────
        // all_open_positions already collected above from all asset pools
        let user_prompt = build_user_prompt_for(
            &all_session_trades,
            prior_trades.as_deref(),
            &all_open_positions,
            current_pnl,
            collateral,
            &session_id,
            &dyn_cfg,
            &fewshot,
            &market_class,
            underlying,
            &allowed_vipers,
            &refusals,
            &in_flight,
        );

        info!(
            "🤖 LLM Advisor: calling {} ({}) for session {} ({} session + {} prior trades, P&L ${:.2}, \
             {} refused ticks across {} viper(s), {} change(s) in flight; prompt {} chars)...",
            provider.model(),
            provider.name(),
            truncate_on_char_boundary(&session_id, 16),
            session_trade_count,
            total_trade_count - session_trade_count,
            current_pnl,
            refused_ticks,
            refusals.len(),
            in_flight.len(),
            user_prompt.len(),
        );

        // Retry up to 2 times with a 30-second backoff on transient errors.
        const MAX_RETRIES: u32 = 2;
        let mut last_err = String::new();
        let mut analysis_opt: Option<String> = None;
        for attempt in 0..=MAX_RETRIES {
            if attempt > 0 {
                warn!(
                    "🤖 LLM Advisor: retry {}/{} after error: {}",
                    attempt, MAX_RETRIES, last_err
                );
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            match provider.chat(&http_client, &user_prompt).await {
                Ok(reply) => {
                    if reply.truncated_by_length {
                        warn!(
                            "🤖 LLM Advisor: output hit the {}-token output cap — consider increasing if recommendations still end mid-thought",
                            max_output_tokens(),
                        );
                    }
                    analysis_opt = Some(reply.content);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                }
            }
        }

        match analysis_opt {
            Some(analysis) => {
                info!("🤖 LLM Advisor: analysis received ({} chars)", analysis.len());

                // ── Config patch proposals (S1 parse / S2 persist) ────────────
                // Extract + validate the machine block. Malformed proposals never
                // block the prose report. Accepted changes land as `proposed`
                // rows (TTL-bound), validation rejects as `rejected` — both feed
                // the approval flow (S4) and the few-shot corpus (S7). Tiered
                // application is the policy engine's job (S3).
                use crate::helpers::llm_patch;
                use crate::helpers::llm_policy;
                let mut policy_note: Option<String> = None;
                let expired = db::expire_stale_llm_actions(&primary_pool).await;
                if expired > 0 {
                    info!("🤖 LLM Advisor: {} stale proposal(s) expired (TTL {}s)", expired, LLM_PROPOSAL_TTL_SECS);
                }
                match llm_patch::proposals_from_response(&analysis, &dyn_cfg) {
                    None => info!("🤖 LLM Advisor: no proposal block in response"),
                    Some(Err(e)) => warn!("🤖 LLM Advisor: proposal block rejected — {}", e),
                    Some(Ok(batch)) => {
                        for c in &batch.accepted {
                            info!(
                                "🤖 LLM Advisor: proposal ✔ {}: {} → {}{}{} — {}",
                                c.key, c.from, c.to,
                                if c.clamped { " (clamped to schema bounds)" } else { "" },
                                c.delta_pct.map(|d| format!(" [{:+.1}%]", d * 100.0)).unwrap_or_default(),
                                c.reason,
                            );
                        }
                        for r in &batch.rejected {
                            warn!("🤖 LLM Advisor: proposal ✖ {} → {}: {}", r.field, r.to, r.why);
                        }
                        if batch.is_empty() {
                            info!("🤖 LLM Advisor: proposal block present but empty");
                        } else {
                            let batch_id = format!(
                                "batch-{}", chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ")
                            );
                            let ids = db::record_llm_action_batch(
                                &primary_pool,
                                &batch_id,
                                provider.model(),
                                autonomy_tier(),
                                dyn_cfg.ghost_mode,
                                LLM_PROPOSAL_TTL_SECS,
                                &batch,
                                &squadron_id,
                            ).await;
                            info!(
                                "🤖 LLM Advisor: [{}] {} recorded {} proposed / {} rejected change(s) (tier {})",
                                squadron_id, batch_id, ids.len(), batch.rejected.len(), autonomy_tier(),
                            );

                            // ── Policy engine (S3): tier enforcement ─────────
                            use rust_decimal::prelude::ToPrimitive;
                            let knobs = llm_policy::PolicyKnobs::from_env();
                            let outcome = llm_policy::enforce_batch(
                                &primary_pool,
                                &batch,
                                &ids,
                                autonomy_tier(),
                                &squadron_id,
                                current_pnl.to_f64().unwrap_or(0.0),
                                &knobs,
                            ).await;
                            policy_note = outcome.summary_line();
                        }
                    }
                }

                // Human-facing prose (Telegram/log) without the machine block;
                // the DB record keeps the full raw response for the audit trail.
                let prose = llm_patch::strip_proposal_block(&analysis);
                let prose = match &policy_note {
                    Some(note) => format!("{prose}\n\n{note}"),
                    None => prose,
                };

                // Persist to SQLite — tagged with current session_id so the
                // Control Tower can mark prior-session recommendations as stale.
                // Write to primary pool (main CAG dashboard reads from there).
                db::record_llm_recommendation(
                    &primary_pool,
                    provider.model(),
                    total_trade_count as i64,
                    current_pnl,
                    &analysis,
                ).await;
                update_health(|h| h.analysis_recorded(chrono::Utc::now()));

                // Telegram has a 4096-char limit per message; truncate with notice if needed.
                // Name the squadron: with a pass per squadron, an unlabeled
                // Telegram report cannot be told apart from the others.
                let prose = format!("[{squadron_id} · {market_class}]\n{prose}");
                let message = if prose.len() > 4000 {
                    format!("{}\n\n[truncated — full response in logs]", truncate_on_char_boundary(&prose, 3980))
                } else {
                    prose.clone()
                };

                if !tg_token.is_empty() && !tg_chat_id.is_empty() {
                    match notifications::send_notification(&tg_token, &tg_chat_id, &message).await {
                        Ok(_) => info!("🤖 LLM Advisor: recommendations sent to Telegram ✅"),
                        Err(e) => error!("🤖 LLM Advisor: Telegram send failed: {}", e),
                    }
                } else {
                    warn!("🤖 LLM Advisor: no Telegram creds set (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID)");
                    info!("🤖 LLM Advisor output:\n{}", prose);
                }
            }
            None => {
                let durable = advisor_error_is_durable(&last_err.to_string());
                error!(
                    "🤖 LLM Advisor: [{}] {} call failed after {} retries ({}@{}): {}",
                    squadron_id, provider.name(), MAX_RETRIES, provider.model(),
                    provider.display_url(), last_err
                );
                update_health(|h| h.call_failed(
                    &last_err.to_string(), durable, config::LLM_ADVISOR_HARD_FAIL_BACKOFF_CYCLES, chrono::Utc::now(),
                ));
                if durable {
                    let mut block = match advisor_hard_block().lock() {
                        Ok(g) => g,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    if block.is_none() {
                        *block = Some((
                            last_err.to_string(),
                            config::LLM_ADVISOR_HARD_FAIL_BACKOFF_CYCLES,
                        ));
                        error!(
                            "🤖 LLM Advisor: that failure is durable, not transient — standing \
                             down for {} cycle(s). Fix the provider credentials or billing; no \
                             restart needed.",
                            config::LLM_ADVISOR_HARD_FAIL_BACKOFF_CYCLES,
                        );
                    }
                }
            }
        }
        } // end per-squadron pass
    }
}

#[cfg(test)]
mod inference_timeout_tests {
    use super::*;

    fn openai(base: &str) -> LlmProvider {
        LlmProvider::OpenAiCompatible { base_url: base.into(), api_key: String::new(), model: "m".into() }
    }

    /// A local OpenAI-compatible server gets the local-inference budget; a hosted
    /// API keeps the short one so a hung call still fails fast.
    #[test]
    fn local_openai_compatible_endpoints_get_the_local_timeout() {
        let local = Duration::from_secs(config::LLM_INFERENCE_TIMEOUT_SECS);
        for base in [
            "http://localhost:1234/v1", "http://127.0.0.1:8000/v1", "http://[::1]:8080/v1",
            "http://192.168.1.20:1234/v1", "http://10.0.0.5/v1", "http://gpu-box.local:8000/v1",
        ] {
            assert_eq!(openai(base).inference_timeout(), local, "{base}");
        }
        for base in [
            "https://api.openai.com/v1", "https://api.groq.com/openai/v1",
            "https://openrouter.ai/api/v1", "https://8.8.8.8/v1",
        ] {
            assert_eq!(openai(base).inference_timeout(), Duration::from_secs(120), "{base}");
        }
        let anthropic = LlmProvider::Anthropic {
            base_url: "http://localhost:1234".into(), api_key: String::new(), model: "m".into(),
        };
        assert_eq!(anthropic.inference_timeout(), Duration::from_secs(120));
    }
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;

    /// The system prompt must be byte-identical every call, or the cache
    /// breakpoint is worthless: caching is a prefix match, so one differing byte
    /// invalidates everything after it. This is the property that makes the
    /// whole optimization work, and it would be quietly lost the first time
    /// someone interpolates a timestamp or a session id into the prompt.
    #[test]
    fn the_system_prompt_is_byte_identical_across_calls() {
        assert_eq!(system_prompt(), system_prompt());
        assert_eq!(system_prompt(), system_prompt(), "second comparison, for a time-dependent value");
    }

    /// It must also clear the model's minimum cacheable prefix or the marker is
    /// silently ignored. 1,024 tokens is the `claude-sonnet-5` minimum, the
    /// shipped default; four chars per token is the conventional rough estimate
    /// and deliberately conservative here.
    #[test]
    fn the_system_prompt_is_long_enough_to_cache() {
        let approx_tokens = system_prompt().len() / 4;
        assert!(
            approx_tokens > 1100,
            "system prompt is ~{approx_tokens} tokens — too close to the 1024-token \
             minimum for claude-sonnet-5 to cache reliably",
        );
    }

    /// The request must carry exactly one breakpoint, on the system block.
    #[test]
    fn the_request_marks_the_system_block_for_caching() {
        let req = AnthropicRequest {
            model: "claude-sonnet-5".into(),
            system: vec![AnthropicSystemBlock {
                kind: "text",
                text: system_prompt(),
                cache_control: Some(AnthropicCacheControl { kind: "ephemeral" }),
            }],
            messages: vec![],
            max_tokens: 100,
            temperature: None,
        };
        let v = serde_json::to_value(&req).expect("serializes");
        assert_eq!(v["system"][0]["type"], "text");
        assert_eq!(
            v["system"][0]["cache_control"]["type"], "ephemeral",
            "the system block must carry the cache breakpoint",
        );
    }

    /// Absent usage must not break parsing — some providers omit it entirely.
    #[test]
    fn a_response_without_usage_still_parses() {
        let r: AnthropicResponse = serde_json::from_str(
            r#"{"content":[{"text":"hi"}],"stop_reason":"end_turn"}"#
        ).expect("parses without a usage field");
        assert_eq!(r.usage.cache_read_input_tokens, 0);
    }

    #[test]
    fn cache_counters_are_read_when_present() {
        let r: AnthropicResponse = serde_json::from_str(
            r#"{"content":[{"text":"hi"}],"stop_reason":"end_turn",
                "usage":{"input_tokens":5000,"cache_creation_input_tokens":1650,
                         "cache_read_input_tokens":1650}}"#
        ).expect("parses");
        assert_eq!(r.usage.cache_creation_input_tokens, 1650);
        assert_eq!(r.usage.cache_read_input_tokens, 1650);
    }
}

#[cfg(test)]
mod refusal_ledger_tests {
    use super::*;
    use crate::helpers::viper_status::{normalize_reason, RefusalTally, ViperRefusalReport};

    fn tally(reason: &str, n: u64, detail: &str) -> RefusalTally {
        RefusalTally {
            reason: normalize_reason(reason),
            count: n,
            count_since_report: n,
            last_detail: detail.to_string(),
        }
    }

    fn report(strategy: &str, reasons: Vec<RefusalTally>) -> ViperRefusalReport {
        ViperRefusalReport {
            asset: "btc".into(),
            strategy: strategy.into(),
            window_secs: 3480,
            ticks: reasons.iter().map(|t| t.count_since_report).sum(),
            reasons,
            last_reason: None,
        }
    }

    /// The production profile of 2026-09-07 (v1.1.5-rc1, last 24h). Every one
    /// of these is a gate the advisor was blind to, and the first is the one
    /// that must never read as a threshold: the venue's fee exceeds the
    /// spread, so quoting there loses money at any `maker_min_spread`.
    #[test]
    fn the_fee_floor_is_arithmetic_not_a_knob() {
        let fee = normalize_reason("spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread");
        assert_eq!(classify_refusal("MakerStrategy", &fee), RefusalClass::Arithmetic);
        // ...while the ordinary spread gate, one line below it in the Maker,
        // IS the knob and must be named as such.
        let tight = normalize_reason("spread 0.030 < min 0.040 (nets 1 tick(s) if lifted; a forced exit pays ≈2.7 ticks of fee on top of the move)");
        assert_eq!(classify_refusal("MakerStrategy", &tight), RefusalClass::Knob("maker_min_spread".into()));
    }

    #[test]
    fn the_production_refusal_profile_classifies_as_the_strategy_working() {
        for (viper, reason) in [
            ("MakerStrategy", "no seller on this leg"),
            ("ArbitrageStrategy", "no profitable spread"),
            ("ArbitrageStrategy", "no seller on one leg"),
            ("FairValueStrategy", "coin-flip guard (|d| below floor)"),
            ("FairValueStrategy", "pin-risk guard (endgame coin-flip)"),
            ("FairValueStrategy", "edge below model noise"),
        ] {
            assert_eq!(classify_refusal(viper, reason), RefusalClass::Arithmetic, "{viper}: {reason}");
        }
        assert_eq!(
            classify_refusal("MakerStrategy", "book_imbalance"),
            RefusalClass::Guard(Some("maker_max_book_imbalance_ratio".into())),
        );
        assert_eq!(
            classify_refusal("MakerStrategy", "thin_bid (best bid holds # contracts, needs #: Min Bid Depth x the # this quote would add)"),
            RefusalClass::Guard(Some("maker_min_bid_depth_mult".into())),
        );
        assert_eq!(
            classify_refusal("FairValueStrategy", "edge below required"),
            RefusalClass::Knob("fairvalue_base_edge".into()),
        );
        // Plan B's refusals are model verdicts, not knobs the advisor can turn.
        assert_eq!(
            classify_refusal("GboostStrategy", "below break-even plus margin"),
            RefusalClass::Market,
        );
        // [E120] ...except the side entry margin, which is the operator's own bar.
        assert_eq!(
            classify_refusal("GboostStrategy", "below break-even plus margin after the side entry margin"),
            RefusalClass::Guard(Some("gboost_planb_side_margin".into())),
        );
        // [E119] The Time Decay entry dwell names its knob; the numbers in the
        // reason are normalized away before the match.
        assert_eq!(
            classify_refusal("TimeDecayStrategy", &normalize_reason("gates clear: waiting out the entry dwell (20 s)")),
            RefusalClass::Guard(Some("time_decay_gate_dwell_secs".into())),
        );
    }

    #[test]
    fn preference_gates_name_the_knob_behind_them() {
        assert_eq!(
            classify_refusal("MakerStrategy", &normalize_reason("market_age 12s < min 600s")),
            RefusalClass::Knob("maker_min_market_age_secs".into()),
        );
        assert_eq!(
            classify_refusal("MakerStrategy", &normalize_reason("secs_to_expiry 900s < min 1800s")),
            RefusalClass::Knob("maker_min_secs_to_expiry".into()),
        );
        assert_eq!(
            classify_refusal("MomentumStrategy", "too close to expiry"),
            RefusalClass::Knob("momentum_min_secs_to_expiry_for_entry".into()),
        );
        assert_eq!(
            classify_refusal("TrendReversalStrategy", "asks below entry price floor"),
            RefusalClass::Knob("trendcapture_min_entry_price".into()),
        );
        assert_eq!(
            classify_refusal("MomentumStrategy", "exposure cap reached"),
            RefusalClass::Guard(Some("momentum_max_exposure_usdc".into())),
        );
        // The fee-dominated refusal names its knob, so the advisor can point the
        // operator at the ratio rather than filing a structural refusal under
        // "market conditions".
        assert_eq!(
            classify_refusal("MomentumStrategy", &normalize_reason(
                "fee-dominated: round-trip fee 6.58% is 44% of the 15.0% target at $0.53 (max 40%)")),
            RefusalClass::Knob("momentum_max_fee_to_target_ratio".into()),
        );
        // Convergence shares the gate and the refusal text; the prefix routes
        // it to Convergence's own ratio, not Momentum's.
        assert_eq!(
            classify_refusal("ConvergenceStrategy", &normalize_reason(
                "fee-dominated: round-trip fee 4.90% is 70% of the 7.0% target at $0.65 (max 40%)")),
            RefusalClass::Knob("convergence_max_fee_to_target_ratio".into()),
        );
        assert_eq!(classify_refusal("MomentumStrategy", "velocity below trigger"), RefusalClass::Market);
        assert_eq!(classify_refusal("BasisStrategy", "session drawdown limit hit"), RefusalClass::Guard(None));
    }

    /// What the model actually sees. The fee floor must be tagged arithmetic
    /// on the line itself, beside its count, because a 3B local model will not
    /// reliably carry a rule from the system prompt down to a specific line.
    #[test]
    fn the_ledger_renders_counts_with_class_tags() {
        let reports = vec![
            report("MakerStrategy", vec![
                tally("spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread", 584,
                      "spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread"),
                tally("no seller on this leg", 691, "no seller on this leg"),
                tally("book_imbalance", 450, "book_imbalance"),
            ]),
            report("GboostStrategy", vec![
                tally("below break-even plus margin", 1200, "below break-even plus margin"),
            ]),
            ViperRefusalReport {
                asset: "btc".into(), strategy: "MomentumStrategy".into(), window_secs: 3480,
                ticks: 0, reasons: vec![], last_reason: Some("velocity below trigger".into()),
            },
        ];
        let text = refusal_ledger_lines(&reports).join("\n");
        assert!(text.contains("== Why entries were refused (last 58m"), "{text}");
        assert!(text.contains("Maker: 1725 refused"), "{text}");
        assert!(text.contains("584× spread # below fee floor # — unquotable at any min_spread [arithmetic]"), "{text}");
        assert!(text.contains("691× no seller on this leg [arithmetic]"), "{text}");
        assert!(text.contains("450× book_imbalance [guard: maker_max_book_imbalance_ratio, operator-only]"), "{text}");
        assert!(text.contains("latest: \"spread 0.0100 below fee floor 0.0247"), "{text}");
        assert!(text.contains("1200× below break-even plus margin [market]"), "{text}");
        assert!(text.contains("No refusals in window: Momentum (velocity below trigger)"), "{text}");
    }

    /// The budget claim: a nine-viper crypto squadron in a busy hour, with the
    /// Maker carrying its most verbose legs (it is the only viper that writes
    /// lines that long) and every other viper refused by three literal gates.
    /// The renderer caps reasons per viper itself, so a fourth is dropped even
    /// if a caller hands it one. Four chars per token is the conventional
    /// rough estimate.
    #[test]
    fn a_full_squadron_ledger_fits_the_budget() {
        let mut reports = vec![report("MakerStrategy", vec![
            tally("spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread", 584, "spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread"),
            tally("book_imbalance both sides (ratio>3.0): yes_bidD=12 yes_askD=400 | no_bidD=9 no_askD=300", 450, "book_imbalance both sides (ratio>3.0): yes_bidD=12 yes_askD=400 | no_bidD=9 no_askD=300"),
            tally("no seller on this leg", 691, "no seller on this leg"),
            tally("market_age 12s < min 600s", 30, "market_age 12s < min 600s"),
        ])];
        for v in [
            "MomentumStrategy", "ArbitrageStrategy", "TimeDecayStrategy", "BasisStrategy",
            "GboostStrategy", "TrendReversalStrategy", "FairValueStrategy", "ConvergenceStrategy",
        ] {
            reports.push(report(v, vec![
                tally("below break-even plus margin (p=0.5100 need=0.6239)", 900, "below break-even plus margin (p=0.5100 need=0.6239)"),
                tally("coin-flip guard (|d| below floor)", 300, "coin-flip guard (|d| below floor)"),
                tally("exposure cap reached", 40, "exposure cap reached"),
            ]));
        }
        let text = refusal_ledger_lines(&reports).join("\n");
        assert!(!text.contains("market_age"), "a fourth reason must be dropped by the renderer:\n{text}");
        let approx_tokens = text.len() / 4;
        assert!(approx_tokens < 800, "ledger is ~{approx_tokens} tokens:\n{text}");
    }

    #[test]
    fn in_flight_changes_are_listed_with_their_state() {
        let mk = |id: i64, field: &str, from: &str, to: &str, status: &str| db::LlmActionRow {
            id, batch_id: "b".into(), session_id: "s".into(),
            ts: chrono::Utc::now().to_rfc3339(), expires_at: String::new(), model: "m".into(),
            tier: 1, ghost_mode: true, field: field.into(), from_value: from.into(),
            to_value: to.into(), clamped: false, delta_pct: None, reason: String::new(),
            status: status.into(), status_detail: None,
            status_ts: Some((chrono::Utc::now() - chrono::Duration::hours(2)).to_rfc3339()),
            squadron_id: Some("btc".into()), inverse_patch: None, pnl_at_apply: None,
            outcome_score: None, outcome_detail: None,
        };
        let rows = vec![
            mk(2, "maker_quote_size_usdc", "\"8\"", "\"12\"", "proposed"),
            mk(1, "arbitrage_min_leg_conviction", "\"0.9\"", "\"0.8\"", "applied"),
        ];
        let text = in_flight_lines(&rows).join("\n");
        assert!(text.contains("do not stack another step"), "{text}");
        assert!(text.contains("- maker_quote_size_usdc: 8 -> 12 — proposed"), "{text}");
        assert!(text.contains("awaiting approval"), "{text}");
        assert!(text.contains("- arbitrage_min_leg_conviction: 0.9 -> 0.8 — applied 2.0h ago"), "{text}");
        assert!(in_flight_lines(&[]).is_empty());
    }

    /// The instruction that produced 24 loosenings out of 24 must be gone, and
    /// the replacements present. Checked as text because the prompt is a
    /// literal: a future edit that quietly restores the bias would pass every
    /// other test.
    #[test]
    fn the_system_prompt_no_longer_asks_for_loosening() {
        let p = system_prompt();
        assert!(!p.contains("Recommend specific loosening adjustments"));
        assert!(!p.contains("inactivity is itself a risk"));
        assert!(!p.contains("prioritize recommendations that would unlock entries"));
        for must in [
            "[arithmetic]", "[guard]", "[market]", "[knob: X]",
            "unquotable", "ANY\n  maker_min_spread",
            "Tightening is as valid as",
            "\"unblocks\"",
            "Changes already in flight",
            "FAK that EXITS it pays the",
        ] {
            assert!(p.contains(must), "system prompt lost: {must:?}");
        }
    }

    /// The no-trades framing in the user prompt used to ask for adjustments
    /// "to unlock trade opportunities"; it now points at the ledger.
    #[test]
    fn an_empty_session_points_the_model_at_the_ledger() {
        let dc = DynamicConfig::default();
        let reports = vec![report("MakerStrategy", vec![
            tally("spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread", 584,
                  "spread 0.0100 below fee floor 0.0247 — unquotable at any min_spread"),
        ])];
        let prompt = build_user_prompt(
            &[], None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-09-08T12:00:00Z", &dc, &[], "crypto", &["maker".to_string()], &reports, &[],
        );
        assert!(prompt.contains("NO TRADES this session."));
        assert!(!prompt.contains("unlock trade opportunities"));
        assert!(prompt.contains("propose nothing"), "{prompt}");
        let ledger = prompt.find("== Why entries were refused").expect("ledger section present");
        let config = prompt.find("== Current Live Configuration ==").expect("config section present");
        assert!(ledger < config, "the ledger must precede the knobs");
        assert!(prompt.contains("[arithmetic]"));
    }

    fn trade(strategy: &str, class: Option<&str>, ghost: bool, pnl: &str) -> db::TradeRow {
        db::TradeRow {
            ts: "2026-10-22T10:02:33+00:00".into(),
            strategy: strategy.into(),
            market: "Bitcoin price on Oct 22, 2026? — $81,700 or above".into(),
            side: "YES".into(),
            entry_price: "0.46".into(),
            exit_price: "1".into(),
            shares: "5".into(),
            pnl: pnl.into(),
            reason: "Settlement (won — cash settled)".into(),
            venue: Some("kalshi".into()),
            market_class: class.map(str::to_string),
            underlying: Some("btc".into()),
            ghost,
            fees: None,
            intent_id: None,
            entry_reason: None,
        }
    }

    /// The politics pass on 2026-10-22 read Anchor's crypto settlements as its
    /// own history, and on 2026-11-08 the sports and politics passes spent
    /// their bullets on a crypto script's trades [B100]. A squadron's prompt
    /// lists only its own class; other squadrons are one shared-risk line.
    #[test]
    fn a_squadron_sees_only_its_own_class_and_a_summary_of_the_rest() {
        let dc = DynamicConfig::default();
        let trades = vec![
            trade("Script:my_closing_sniper", Some("crypto"), false, "0.14"),
            trade("GboostStrategy", Some("crypto"), true, "-4.0"),
            trade("MakerStrategy", Some("politics"), false, "0.1"),
            trade("MakerStrategy", None, false, "0.2"),
        ];
        let prompt = build_user_prompt(
            &trades, None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "politics", &["maker".to_string()], &[], &[],
        );
        assert!(prompt.contains("This squadron flies: politics markets"), "{prompt}");
        assert!(prompt.contains("This squadron's trades: 1"), "{prompt}");
        assert!(prompt.contains("Rows with no recorded market class"), "{prompt}");
        assert!(prompt.contains("| politics | live | Maker |"), "{prompt}");
        assert!(!prompt.contains("my_closing_sniper"), "another class's rows stay out: {prompt}");
        assert!(!prompt.contains("| crypto |"), "{prompt}");
        assert!(prompt.contains("Other squadrons this session (shared account risk only"), "{prompt}");
        assert!(prompt.contains("1 live trade(s), $0.14; 1 simulated row(s)"), "{prompt}");
    }

    /// Two crypto squadrons share a class; each sees its own coin [B100]. A
    /// row with no class is labeled as such, not counted as a squadron's.
    #[test]
    fn crypto_squadrons_split_by_coin_and_unclassed_rows_say_so() {
        let dc = DynamicConfig::default();
        let mut eth = trade("AnchorStrategy", Some("crypto"), false, "1.0");
        eth.underlying = Some("eth".into());
        let trades = vec![
            trade("Script:my_closing_sniper", Some("crypto"), false, "0.14"),
            eth,
            trade("ChainReconcile", None, false, "-0.5"),
        ];
        let prompt = build_user_prompt_for(
            &trades, None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-11-08T01:41:00Z", &dc, &[], "crypto", squadron_underlying("crypto", "btc"),
            &["anchor".to_string()], &[], &[],
        );
        assert!(prompt.contains("This squadron's trades: 1"), "{prompt}");
        assert!(prompt.contains("my_closing_sniper"), "{prompt}");
        assert!(!prompt.contains("| crypto | live | Anchor |"), "the ETH row is another squadron's: {prompt}");
        assert!(prompt.contains("Other squadrons this session (shared account risk only, not this squadron's to tune or comment on): 1 live trade(s), $1.00"), "{prompt}");
        assert!(prompt.contains("Rows with no recorded market class (squadron unknown, shared account risk only): 1 live trade(s), $-0.50"), "{prompt}");
        assert_eq!(squadron_underlying("crypto", "crypto"), None, "an operator-deployed crypto market has no coin");
        assert_eq!(squadron_underlying("sports", "sports"), None);
    }

    /// Anchor's switch is `anchor_enabled`, not `enable_anchor`; on a squadron
    /// that cannot fly it the knob must not be offered at all.
    #[test]
    fn anchor_knobs_are_withheld_from_squadrons_that_cannot_fly_it() {
        let dc = DynamicConfig::default();
        let politics = build_user_prompt(
            &[], None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "politics", &["maker".to_string(), "arbitrage".to_string()], &[], &[],
        );
        let keys = politics.find("== Machine-Editable Keys").unwrap_or(politics.len());
        assert!(!politics[keys..].contains("anchor_enabled"), "{politics}");
        let crypto = build_user_prompt(
            &[], None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "crypto", &["maker".to_string(), "anchor".to_string()], &[], &[],
        );
        assert!(crypto.contains("anchor_enabled = false"), "{crypto}");
    }

    /// Both spellings of a viper switch resolve to its kind.
    #[test]
    fn both_switch_spellings_resolve_to_the_viper_kind() {
        let allowed = vec!["maker".to_string(), "anchor".to_string()];
        assert!(!foreign_to_class("enable_maker", &allowed));
        assert!(!foreign_to_class("anchor_enabled", &allowed));
        assert!(foreign_to_class("enable_momentum", &allowed));
        assert!(foreign_to_class("bookline_enabled", &allowed));
    }

    /// The enabled-flags summary used to stop at TrendCapture; a viper absent
    /// from it read as a viper that did not exist. A viper the squadron's class
    /// does not fly reads `n/a`, since `false` there is what the politics pass
    /// took for "switched off mid-session".
    #[test]
    fn the_enabled_summary_names_every_viper_switch_and_marks_foreign_ones_na() {
        let mut dc = DynamicConfig::default();
        dc.anchor_enabled = true;
        let crypto = build_user_prompt(
            &[], None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "crypto",
            &["anchor".to_string(), "fairvalue".to_string(), "maker".to_string()], &[], &[],
        );
        for must in ["FairValue=", "Convergence=n/a", "Anchor=true", "Bookline=n/a", "Maker="] {
            assert!(crypto.contains(must), "summary lost {must:?}: {crypto}");
        }
        let politics = build_user_prompt(
            &[], None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "politics",
            &["maker".to_string(), "arbitrage".to_string()], &[], &[],
        );
        assert!(politics.contains("Anchor=n/a"), "{politics}");
        assert!(!politics.contains("Anchor=true"), "{politics}");
        assert!(politics.contains("Maker=true") || politics.contains("Maker=false"), "{politics}");
    }

    /// The headline and per-strategy totals count real rows only; simulated
    /// rows are totaled on their own line and flagged per strategy.
    #[test]
    fn session_totals_keep_simulated_rows_out_of_the_money() {
        let dc = DynamicConfig::default();
        let trades = vec![
            trade("AnchorStrategy", Some("crypto"), false, "2.7"),
            trade("AnchorStrategy", Some("crypto"), false, "-1.1"),
            trade("GboostStrategy", Some("crypto"), true, "-4.0"),
            trade("GboostStrategy", Some("crypto"), true, "3.44"),
        ];
        let prompt = build_user_prompt(
            &trades, None, &[], rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "crypto", &["anchor".to_string(), "gboost".to_string()], &[], &[],
        );
        assert!(prompt.contains("live rows only, this squadron: 1 wins / 1 losses | Win rate: 50% | P&L: $1.60"), "{prompt}");
        assert!(prompt.contains("Simulated rows, not money, excluded above: 2 (1 wins / 1 losses / $-0.56)"), "{prompt}");
        assert!(prompt.contains("Anchor: 1 wins / 1 losses / $1.60"), "{prompt}");
        assert!(prompt.contains("Gboost: 0 wins / 0 losses / $0.00 | 2 simulated row(s), not money"), "{prompt}");
    }

    /// Open positions carry the same class and mode columns as the trades.
    #[test]
    fn open_positions_carry_class_and_mode() {
        let dc = DynamicConfig::default();
        let open = vec![db::OpenPositionRow {
            ts: "2026-10-22T10:35:33+00:00".into(),
            strategy: "AnchorStrategy".into(),
            token_id: "KXBTCD-26OCT2207-T82099.99#yes".into(),
            market: "Bitcoin price on Oct 22, 2026? — $82,100 or above".into(),
            side: "YES".into(),
            entry_price: "0.22".into(),
            shares: "5".into(),
            ghost_mode: false,
            chain_adopted: false,
            status: "confirmed".into(),
            current_price: None,
            price_updated_at: None,
            venue: Some("kalshi".into()),
            market_class: Some("crypto".into()),
            underlying: Some("btc".into()),
        }];
        let prompt = build_user_prompt(
            &[], None, &open, rust_decimal::Decimal::ZERO, rust_decimal_macros::dec!(100),
            "2026-10-22T01:41:00Z", &dc, &[], "sports", &["bookline".to_string()], &[], &[],
        );
        assert!(prompt.contains("== Open Positions (1 currently in-flight, whole instance) =="), "{prompt}");
        assert!(prompt.contains("crypto | live | Anchor | YES |"), "{prompt}");
    }
}

#[cfg(test)]
mod base_url_tests {
    use super::normalize_llm_base;

    /// The exact failure from QA: the Anthropic docs publish the *endpoint*, so
    /// that is what gets pasted, and the caller then appended its own path —
    /// yielding `/v1/messages/v1/messages` and a 404 that explained nothing.
    #[test]
    fn the_documented_anthropic_endpoint_is_accepted() {
        for input in [
            "https://api.anthropic.com/v1/messages",
            "https://api.anthropic.com/v1/messages/",
            "https://api.anthropic.com/v1",
            "https://api.anthropic.com/",
            "https://api.anthropic.com",
            "  https://api.anthropic.com/v1/messages  ",
        ] {
            assert_eq!(
                normalize_llm_base(input, "anthropic"),
                "https://api.anthropic.com",
                "input {input:?}",
            );
        }
    }

    /// OpenAI's base keeps its `/v1` — the caller appends only `/models`.
    #[test]
    fn openai_keeps_its_v1_prefix() {
        for input in [
            "https://api.openai.com/v1",
            "https://api.openai.com/v1/",
            "https://api.openai.com/v1/chat/completions",
            "https://api.openai.com/v1/models",
        ] {
            assert_eq!(
                normalize_llm_base(input, "openai"),
                "https://api.openai.com/v1",
                "input {input:?}",
            );
        }
    }

    /// Self-hosted gateways sit behind arbitrary prefixes. Nothing may be
    /// appended and no prefix removed, or a working proxy config breaks.
    #[test]
    fn a_self_hosted_gateway_prefix_is_left_alone() {
        assert_eq!(
            normalize_llm_base("https://gw.internal/llm/openai/v1", "openai"),
            "https://gw.internal/llm/openai/v1",
        );
        assert_eq!(
            normalize_llm_base("https://gw.internal/llm/anthropic", "anthropic"),
            "https://gw.internal/llm/anthropic",
        );
    }
}

#[cfg(test)]
mod anthropic_sampling_tests {
    use super::anthropic_accepts_temperature;

    /// The model that broke the advisor. Anthropic answers a request carrying
    /// `temperature` with a 400 rather than ignoring the field, so this must be
    /// omitted, not merely tolerated.
    #[test]
    fn sonnet_5_does_not_accept_temperature() {
        assert!(!anthropic_accepts_temperature("claude-sonnet-5"));
    }

    /// The rest of the families that removed sampling parameters.
    #[test]
    fn the_newer_families_do_not_accept_temperature() {
        for m in ["claude-opus-5", "claude-opus-4-8", "claude-opus-4-7", "claude-fable-5"] {
            assert!(!anthropic_accepts_temperature(m), "{m} should not be sent temperature");
        }
    }

    /// Models that still accept it keep getting the deliberately low value, so
    /// an operator on an older model does not silently lose response
    /// consistency to this fix.
    #[test]
    fn older_families_still_accept_temperature() {
        for m in [
            "claude-opus-4-6", "claude-sonnet-4-6", "claude-haiku-4-5",
            "claude-sonnet-4-5", "claude-3-5-sonnet-20241022",
        ] {
            assert!(anthropic_accepts_temperature(m), "{m} should still be sent temperature");
        }
    }

    /// An unrecognized model omits the parameter rather than sending it. This
    /// is the whole point of an allow-list: the unknown model of the future is
    /// far likelier to reject sampling than to accept it, and omitting costs
    /// only default sampling where sending costs the entire advisor.
    #[test]
    fn an_unknown_model_omits_temperature() {
        assert!(!anthropic_accepts_temperature("claude-something-7"));
        assert!(!anthropic_accepts_temperature(""));
    }

    /// Operators type the model into a config field, so surrounding whitespace
    /// and casing must not decide whether the request is well-formed.
    #[test]
    fn matching_ignores_case_and_whitespace() {
        assert!(anthropic_accepts_temperature("  claude-haiku-4-5  "));
        assert!(anthropic_accepts_temperature("Claude-Haiku-4-5"));
        assert!(!anthropic_accepts_temperature("  claude-sonnet-5  "));
    }
}

#[cfg(test)]
mod truncation_tests {
    use super::truncate_on_char_boundary;

    /// The advisor formats market names into a fixed-width table by slicing
    /// them at byte 32. `&s[..32]` panics when that byte lands inside a
    /// multi-byte character, and prediction markets are full of accented
    /// names — this one panicked the advisor task in a live session.
    #[test]
    fn a_multibyte_character_across_the_cut_does_not_panic() {
        let market = "US Open: Jarrý vs Tsitsipás — who wins?";
        assert!(!market.is_char_boundary(32), "this name must straddle byte 32 to be a regression test");
        let out = truncate_on_char_boundary(market, 32);
        assert!(out.len() <= 32);
        assert!(market.starts_with(out), "truncation must be a prefix");
    }

    #[test]
    fn short_strings_are_returned_whole() {
        assert_eq!(truncate_on_char_boundary("Will Renan win?", 32), "Will Renan win?");
    }

    /// Model prose is truncated at ~4000 bytes and is dense with em dashes.
    #[test]
    fn model_prose_truncates_cleanly() {
        let prose = "—".repeat(2000);
        let out = truncate_on_char_boundary(&prose, 3980);
        assert!(out.len() <= 3980);
        assert!(prose.starts_with(out));
    }
}

#[cfg(test)]
mod advisor_call_economy_tests {
    use super::{advisor_error_is_durable, advisor_should_call};
    use crate::config;

    /// The Ireland case: 33 provider calls in 4.5 hours, 24 of them against
    /// byte-identical input. An unchanged fingerprint must not buy a call.
    #[test]
    fn unchanged_inputs_do_not_buy_a_call() {
        let sq = "economy-test-unchanged";
        assert!(advisor_should_call(sq, 111), "first sight of a state must analyze it");
        assert!(!advisor_should_call(sq, 111));
        assert!(!advisor_should_call(sq, 111));
    }

    /// A new trade, a P&L move or a config change must reach the advisor at once.
    #[test]
    fn changed_inputs_call_immediately() {
        let sq = "economy-test-changed";
        assert!(advisor_should_call(sq, 200));
        assert!(!advisor_should_call(sq, 200));
        assert!(advisor_should_call(sq, 201), "a changed fingerprint must not be skipped");
    }

    /// The skip is a rate limit, not a mute. Market conditions move underneath an
    /// idle engine, which is exactly what the original always-call behavior
    /// protected, so a forced refresh has to arrive on schedule.
    #[test]
    fn an_unchanged_squadron_is_still_refreshed_eventually() {
        let sq = "economy-test-refresh";
        assert!(advisor_should_call(sq, 300));
        for i in 0..config::LLM_ADVISOR_MAX_SKIPPED_CYCLES {
            assert!(!advisor_should_call(sq, 300), "skip {} came too early", i);
        }
        assert!(advisor_should_call(sq, 300), "forced refresh never arrived");
    }

    /// Squadrons are tracked independently, so a quiet one cannot suppress a busy one.
    #[test]
    fn squadrons_are_tracked_independently() {
        assert!(advisor_should_call("economy-test-a", 400));
        assert!(advisor_should_call("economy-test-b", 400));
        assert!(!advisor_should_call("economy-test-a", 400));
    }

    /// The exact body that stood the advisor down on 2026-08-28.
    #[test]
    fn a_billing_failure_is_durable() {
        assert!(advisor_error_is_durable(
            "Anthropic HTTP 400 Bad Request: {\"type\":\"error\",\"error\":{\"type\":\
             \"invalid_request_error\",\"message\":\"Your credit balance is too low to access \
             the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits.\"}}"
        ));
    }

    /// Bad or missing credentials are durable too.
    #[test]
    fn auth_failures_are_durable() {
        assert!(advisor_error_is_durable("401 Unauthorized"));
        assert!(advisor_error_is_durable("authentication_error: invalid x-api-key"));
        assert!(advisor_error_is_durable("403 Forbidden"));
    }

    /// Transient failures must NOT arm the backoff, or a blip would silence the
    /// advisor for twelve cycles.
    #[test]
    fn transient_failures_are_not_durable() {
        assert!(!advisor_error_is_durable("error sending request: connection timed out"));
        assert!(!advisor_error_is_durable("HTTP 529 overloaded_error"));
        assert!(!advisor_error_is_durable("HTTP 500 Internal Server Error"));
        assert!(!advisor_error_is_durable("429 rate_limit_error"));
    }
}
