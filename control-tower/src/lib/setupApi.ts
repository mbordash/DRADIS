// SPDX-License-Identifier: AGPL-3.0-only
//
// DRADIS Control Tower — operator dashboard for the DRADIS trading engine.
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

/**
 * Setup & credentials API client — talks to /api/setup/* and /api/auth/*.
 *
 * The admin session Bearer token lives in localStorage (dradis_admin_token)
 * and is attached to every setup request; the Next.js proxy forwards the
 * Authorization header to the engine.
 */

const BASE = process.env.NEXT_PUBLIC_API_URL ?? '';
const TOKEN_KEY = 'dradis_admin_token';

// ── Types ────────────────────────────────────────────────────────────────────

/** Venue compiled into the running engine binary — mirrors `build_venue()`. */
export type VenueId = 'intl' | 'us' | 'kalshi';

/**
 * How this instance was distributed. Drives whether the risk gate shows
 * commercial support contacts or the community "no individual support" wording.
 */
export type Edition = 'community' | 'marketplace';

export interface SetupStatus {
  venue: VenueId;
  /**
   * Venues baked into this image. Length < 2 means there is nothing to switch
   * between (dev build, or the single-venue production image) and the venue
   * selector is hidden.
   */
  venues_available?: VenueId[];
  /**
   * Has the operator actually chosen a venue? False on a fresh multi-venue
   * instance, where the engine is running on its fallback and no choice has
   * been made. The risk gate must not be shown until this is true — its
   * acknowledgment is write-once and stamped with the running venue.
   */
  venue_selected?: boolean;
  /** 'marketplace' on the paid AMI; absent or 'community' everywhere else. */
  edition?: Edition;
  admin_set: boolean;
  auth_disabled: boolean;
  venue_configured: boolean;
  alpha_ack: boolean;
  /** Provider the operator explicitly chose, or "" if none. Never a secret. */
  llm_provider?: string;
  /** True when the LLM Advisor has everything it needs AND is switched on. */
  llm_configured?: boolean;
  /** Provider + credentials are valid, regardless of whether the advisor runs. */
  llm_provider_ready?: boolean;
  /** ENABLE_LLM_ADVISOR — the advisor loop is gated on this. */
  llm_enabled?: boolean;
  app_version: string;
  /**
   * Where this session's global config came from. `seeded` means the primary
   * database shard was new (a venue switch) and the knobs were inherited from
   * another shard's row, with the instance-level keys in `kept_default` (ghost
   * mode, the Helm switches) left at their compiled defaults. Absent on engines
   * older than 1.4.0.
   */
  config_origin?: ConfigOrigin;
}

export type ConfigOrigin =
  | { kind: 'shard' }
  | { kind: 'defaults' }
  | { kind: 'seeded'; source: string; kept_default: string[] };

export interface CredentialInfo {
  key: string;
  label: string;
  scope: VenueId | 'shared';
  /** Which Setup panel owns this key: core venue, Raptor signal, integration,
   *  or [E123] a scripted raptor's `RAPTOR_<NAME>` secret (Raptor secrets panel). */
  panel: 'venue' | 'raptor' | 'integration' | 'raptor_secret';
  /** What control to draw. 'bool' persists "true"/"false", 'bool01' persists
   *  "1"/"0". Without this every key was a free-text box and a yes/no setting
   *  made the operator type the word "true". */
  kind?: 'text' | 'bool' | 'bool01' | 'setting';
  set: boolean;
  hint: string;            // "…last4" when set; the whole value for kind 'setting'
  source: 'managed' | 'env' | 'unset';
  /** True for PEM-style values, which need a textarea: a single-line input
   *  silently strips the newlines a PEM cannot do without. */
  multiline?: boolean;
  /** [E123] For a `raptor_secret` row: the saved scripted raptors that read it. */
  raptors?: string[];
}

/** How much a Raptor's signal matters — drives the badge on its card. */
export type RaptorTier = 'required' | 'recommended' | 'optional';

/**
 * A Raptor signal source, as advertised by `GET /api/setup/raptors`. The card
 * layout is server-driven so adding a Raptor needs no front-end change: it is
 * enough to add it to `RAPTOR_SOURCES` in `src/api/setup.rs`.
 */
export interface RaptorSource {
  id: string;
  name: string;
  source: string;
  blurb: string;
  tier: RaptorTier;
  /** Env keys this Raptor reads; empty ⇒ nothing to configure. */
  keys: string[];
  /** `POST /api/setup/test` kind validating `keys`, when one exists. */
  test_kind: string | null;
  /** Where to generate the key, when it comes from a third party. Null for
   *  Raptors on public endpoints, which need no account. */
  signup_url: string | null;
  /** Where this feed is unavailable and what happens instead. Null when the
   *  source is reachable everywhere. */
  region_note: string | null;
  /** DynamicConfig field holding this Raptor's poll cadence, when tunable.
   *  Server-driven so a contributed Raptor gets a cadence control for free. */
  poll_field: string | null;
  /** Free-tier allowance, used to show whether a chosen cadence fits the free
   *  plan or needs a paid one. */
  free_quota: { requests: number; period: 'day' | 'month' } | null;
  /** Free-text config keys selecting what this Raptor watches (sport, region,
   *  tour). Rendered as text inputs; the schema description carries the
   *  "not validated" warning. */
  selector_fields: string[];
  /** Config-schema group holding this Raptor's remaining knobs, or null. */
  settings_group: string | null;
}

export interface TestResult {
  ok: boolean;
  ms: number;
  details?: Record<string, unknown>;
  error?: string;
}

// ── Token management ─────────────────────────────────────────────────────────

export function getAdminToken(): string | null {
  if (typeof window === 'undefined') return null;
  return window.localStorage.getItem(TOKEN_KEY);
}

export function setAdminToken(token: string) {
  window.localStorage.setItem(TOKEN_KEY, token);
}

export function clearAdminToken() {
  window.localStorage.removeItem(TOKEN_KEY);
}

function authHeaders(): HeadersInit {
  const h: Record<string, string> = { 'Content-Type': 'application/json' };
  const token = getAdminToken();
  // Sent as X-Admin-Token (NOT Authorization): the Authorization header is
  // owned by CT Basic Auth — overriding it forces the browser login loop.
  // The Next.js proxy translates this to Authorization: Bearer for the engine.
  if (token) h['X-Admin-Token'] = token;
  return h;
}

/**
 * Error carrying the HTTP status so callers can detect 401 → show login, and
 * the engine's machine `code` where it sends one: `bad_password` (the Setup
 * password was wrong) versus `session_required` (no or expired session). Both
 * are 401s, and the login card must say different things for them.
 */
export class SetupApiError extends Error {
  status: number;
  code?: string;
  constructor(status: number, message: string, code?: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${BASE}${path}`, {
    ...init,
    headers: { ...authHeaders(), ...(init?.headers ?? {}) },
    cache: 'no-store',
  });
  if (!res.ok) {
    let msg = `${init?.method ?? 'GET'} ${path} → ${res.status}`;
    let code: string | undefined;
    try {
      const body = await res.json();
      // External Orders answers a code in `error` and the sentence in `detail`.
      if (body?.error) msg = typeof body.detail === 'string' ? body.detail : body.error;
      if (typeof body?.code === 'string') code = body.code;
    } catch { /* non-JSON error body */ }
    throw new SetupApiError(res.status, msg, code);
  }
  return res.json();
}

// ── Endpoints ────────────────────────────────────────────────────────────────

export function getSetupStatus(): Promise<SetupStatus> {
  return request('/api/setup/status');
}

/** Record the one-time alpha risk + jurisdiction acknowledgment (public route). */
export function acknowledgeAlpha(): Promise<{ ok: boolean; already_acknowledged: boolean }> {
  return request('/api/setup/acknowledge', { method: 'POST' });
}

export async function login(password: string): Promise<void> {
  const r = await request<{ token: string }>('/api/auth/login', {
    method: 'POST',
    body: JSON.stringify({ password }),
  });
  setAdminToken(r.token);
}

/** Set or change the admin password. Returns a fresh session token. */
export async function setAdminPassword(password: string): Promise<void> {
  const r = await request<{ ok: boolean; token: string }>('/api/setup/admin', {
    method: 'POST',
    body: JSON.stringify({ password }),
  });
  setAdminToken(r.token);
}

export function getCredentials(): Promise<{ credentials: CredentialInfo[] }> {
  return request('/api/setup/credentials');
}

export function getRaptorSources(): Promise<{ raptors: RaptorSource[] }> {
  return request('/api/setup/raptors');
}

export function putCredentials(
  credentials: Record<string, string>,
): Promise<{ ok: boolean; changed: string[]; restart_required: boolean }> {
  return request('/api/setup/credentials', {
    method: 'PUT',
    body: JSON.stringify({ credentials }),
  });
}

export async function testConnection(
  kind: string,
  credentials: Record<string, string> = {},
): Promise<TestResult> {
  // Failed tests come back 502 with {ok:false, error} — surface as a result,
  // not an exception (401/403 still throw so the login gate can react).
  const res = await fetch(`${BASE}/api/setup/test`, {
    method: 'POST',
    headers: authHeaders(),
    body: JSON.stringify({ kind, credentials }),
    cache: 'no-store',
  });
  if (res.status === 401 || res.status === 403) {
    throw new SetupApiError(res.status, 'admin session required');
  }
  try {
    return await res.json();
  } catch {
    return { ok: false, ms: 0, error: `HTTP ${res.status}` };
  }
}

/** AI autonomy state: tier, kill switch, breaker, and effective policy knobs. */
export interface AutonomyStatus {
  tier: 1 | 2 | 3;
  kill_switch: boolean;
  breaker_demoted: boolean;
  max_patches_per_hour: number;
  max_delta_pct: number;
  breaker_drawdown_usdc: number;
  breaker_window_secs: number;
}

export function getAutonomy(): Promise<AutonomyStatus> {
  return request('/api/setup/autonomy');
}

/** Set tier / kill switch (applies live, persisted) or clear a breaker demotion. */
export function putAutonomy(body: {
  tier?: number;
  kill_switch?: boolean;
  reset_breaker?: boolean;
}): Promise<AutonomyStatus> {
  return request('/api/setup/autonomy', { method: 'PUT', body: JSON.stringify(body) });
}

export function restartEngine(): Promise<{ ok: boolean; message: string }> {
  return request('/api/setup/restart', { method: 'POST' });
}

// ── External Orders (the operator's own software) ────────────────────────────

export interface ExternalOrder {
  client_order_id: string;
  state: 'accepted' | 'sent' | 'filled' | 'partial' | 'unfilled' | 'refused' | 'unknown';
  reason: string | null;
  detail: string | null;
  question: string;
  outcome: string;
  side: 'buy' | 'sell';
  shares: string;
  limit_price: string;
  filled: string | null;
  avg_price: string | null;
  mode: 'live' | 'ghost';
  source: 'api' | 'close_now';
  created_at: string;
}

export interface ExternalPosition {
  market: string;
  question: string;
  outcome: string;
  shares: string;
  avg_price: string;
  bid: string | null;
  mode: 'live' | 'ghost';
  opened_at: string;
}

export interface ExternalOrdersPanel {
  enabled: boolean;
  mode: 'live' | 'ghost';
  max_open_usdc: string;
  open_usdc: string;
  positions: number;
  held: ExternalPosition[];
  key_created_at: string | null;
  orders: ExternalOrder[];
}

export function getExternalOrders(): Promise<ExternalOrdersPanel> {
  return request('/api/setup/external');
}

/** Create or replace the key. The answer is the only time it is shown. */
export function createExternalKey(): Promise<{ key: string }> {
  return request('/api/setup/external/key', { method: 'POST' });
}

export function deleteExternalKey(): Promise<{ ok: boolean }> {
  return request('/api/setup/external/key', { method: 'DELETE' });
}

/** Book a finished market at what the venue paid a share, where the venue gives no figure. */
export function settleExternalPosition(p: ExternalPosition, pays: string): Promise<{ ok: boolean; pnl: string }> {
  return request('/api/setup/external/settle', { method: 'POST', body: JSON.stringify({ market: p.market, mode: p.mode, pays }) });
}

// ── Wallet permissions (Polymarket International) ────────────────────────────

export interface WalletApprovals {
  /** `granted` is null until the engine has read it from the chain. */
  items: { what: string; granted: boolean | null }[];
  granting: boolean;
  error: string | null;
}

/** Null on a venue that holds the money itself. */
export function getWalletApprovals(): Promise<WalletApprovals | null> {
  return request('/api/venue/approvals');
}

/** Starts the transactions; `getWalletApprovals` tells how they went. */
export function grantWalletApprovals(): Promise<{ ok: boolean }> {
  return request('/api/venue/approvals', { method: 'POST' });
}

// ── Collateral pools (venues that split their wallet, e.g. Kalshi shards) ────

export interface CollateralTransferResult {
  transfer_id: string;
  from: string;
  to: string;
  amount: string;
}

/** Move `amount` dollars of collateral from one pool to another. Admin session; the engine logs it. */
export function postCollateralTransfer(from: string, to: string, amount: string): Promise<CollateralTransferResult> {
  return request('/api/venue/collateral-pools/transfer', { method: 'POST', body: JSON.stringify({ from, to, amount }) });
}

export interface AllocationTarget {
  pool_id: string;
  percent: number;
}

export interface CollateralAllocation {
  /** False when the venue has no automatic rebalancing. */
  supported: boolean;
  /** The standing target; empty when rebalancing is off; null when unsupported. */
  targets: AllocationTarget[] | null;
}

export function getCollateralAllocation(): Promise<CollateralAllocation> {
  return request('/api/venue/collateral-pools/allocation');
}

/** Replace the rebalancing target. Percentages total 100; an empty list turns it off. */
export function putCollateralAllocation(targets: AllocationTarget[]): Promise<CollateralAllocation> {
  return request('/api/venue/collateral-pools/allocation', { method: 'PUT', body: JSON.stringify({ targets }) });
}

/**
 * Select which venue binary the engine runs next.
 *
 * Only meaningful on the multi-venue AMI (see `SetupStatus.venues_available`).
 * The change is written but NOT applied — follow with `restartEngine()`.
 */
export function putVenue(venue: VenueId): Promise<{
  ok: boolean;
  venue: VenueId;
  previous?: VenueId;
  restart_required: boolean;
}> {
  return request('/api/setup/venue', { method: 'PUT', body: JSON.stringify({ venue }) });
}

// ── Config bundle export / import (AMI upgrade path) ─────────────────────────

export interface ImportResult {
  ok: boolean;
  secrets_imported: number;
  dynamic_config_restored: boolean;
  squadron_configs_restored: number;
  restart_required: boolean;
}

/** Download the portable config bundle (secrets + configs). Sensitive file. */
export async function exportBundle(): Promise<Blob> {
  const res = await fetch(`${BASE}/api/setup/export`, { headers: authHeaders() });
  if (!res.ok) throw new Error(`export failed: HTTP ${res.status}`);
  return res.blob();
}

/** Restore a bundle produced by exportBundle. Follow with restartEngine(). */
export function importBundle(bundleJson: string): Promise<ImportResult> {
  return request('/api/setup/import', { method: 'POST', body: bundleJson });
}

// ── Instance migration (E64): move the data, retire the old engine ───────────

export interface MigrationManifest {
  kind: string;
  schema_version: number;
  app_version: string;
  venue: string;
  created_at: string;
  include_training_data: boolean;
  trades: number;
  open_positions: number;
  files: { path: string; bytes: number; sha256: string }[];
}

export interface MigrationState {
  /** Set while this instance is retired: it refuses new orders and keeps squadrons down. */
  retired: { retired_at: string; reason: string } | null;
  /** The backup being built in this engine process, if any. */
  backup: {
    phase: 'retiring' | 'cancelling_orders' | 'snapshotting' | 'copying' | 'archiving' | 'ready' | 'failed' | string;
    started_at?: string | null;
    finished_at?: string | null;
    error?: string | null;
  } | null;
  latest_backup: { archive_name: string; archive_bytes: number; manifest: MigrationManifest } | null;
  restore_staged: { staged_at: string; manifest: MigrationManifest } | null;
  last_restore: {
    applied_at: string;
    backup_dir: string;
    restored: string[];
    source_created_at: string;
    source_app_version: string;
    source_trades: number;
    source_open_positions: number;
    secrets_merged: number;
  } | null;
  restore_failed: { failed_at?: string; error?: string; replaced_files_kept_in?: string } | null;
}

export interface MigrationStatus {
  venue: VenueId;
  app_version: string;
  /** `null` when the ledger could not be counted (see `counts_error`); never read that as zero. */
  trades: number | null;
  open_positions: number | null;
  counts_error?: string | null;
  state: MigrationState;
}

export function getMigrationStatus(): Promise<MigrationStatus> {
  return request('/api/migration/status');
}

/** Retire this instance and build its backup in the background. Poll getMigrationStatus(). */
export function prepareMigration(includeTrainingData: boolean): Promise<{ ok: boolean; state: MigrationState }> {
  return request('/api/migration/prepare', {
    method: 'POST',
    body: JSON.stringify({ include_training_data: includeTrainingData }),
  });
}

/** Undo a retirement on this instance; the engine restarts and trades again. */
export function resumeTrading(): Promise<{ ok: boolean; message: string }> {
  return request('/api/migration/resume', { method: 'POST' });
}

/**
 * Mint a one-time ticket that opens the backup download for the next minute.
 *
 * The download itself is a browser NAVIGATION to `archiveDownloadUrl(ticket)`,
 * so the archive streams straight to disk. A `fetch` into a Blob held the
 * whole archive in the tab's memory, which is where a backup carrying the
 * GBoost models (hundreds of megabytes) stopped working (E69). A navigation
 * cannot send the admin session header, hence the ticket, minted by that
 * session and consumed by its first use.
 */
export function requestArchiveTicket(): Promise<{ ticket: string; expires_in_secs: number }> {
  return request('/api/migration/archive/ticket', { method: 'POST' });
}

/** Where a browser navigation downloads the backup with a ticket from `requestArchiveTicket`. */
export function archiveDownloadUrl(ticket: string): string {
  return `${BASE}/api/migration/archive?ticket=${encodeURIComponent(ticket)}`;
}

export interface RestoreUploadResult {
  ok: boolean;
  received_bytes: number;
  manifest: MigrationManifest;
}

/** The engine refused to stage a restore over an instance that already has trades. */
export class RestoreNeedsOverwrite extends Error {
  /** `null` when the engine could not count its ledger. */
  existingTrades: number | null;
  constructor(message: string, existingTrades: number | null) {
    super(message);
    this.existingTrades = existingTrades;
  }
}

/**
 * Upload a backup archive to be verified and staged for the next restart.
 *
 * XMLHttpRequest rather than fetch, because fetch reports no upload progress and
 * an archive can take minutes to send. Rejects with RestoreNeedsOverwrite when
 * this instance already has trades and `overwrite` was not set.
 */
export function uploadMigrationArchive(
  file: File,
  overwrite: boolean,
  onProgress?: (fraction: number) => void,
): Promise<RestoreUploadResult> {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    // `size` lets the engine refuse up front when its disk cannot hold the upload.
    const query = new URLSearchParams({ size: String(file.size) });
    if (overwrite) query.set('overwrite', 'true');
    xhr.open('POST', `${BASE}/api/migration/restore?${query.toString()}`);
    const token = getAdminToken();
    if (token) xhr.setRequestHeader('X-Admin-Token', token);
    xhr.setRequestHeader('Content-Type', 'application/gzip');
    xhr.upload.onprogress = (e) => {
      if (e.lengthComputable && onProgress) onProgress(e.loaded / e.total);
    };
    xhr.onload = () => {
      let body: { error?: string; needs_overwrite?: boolean; existing_trades?: number | null } | null = null;
      try { body = JSON.parse(xhr.responseText); } catch { /* non-JSON body */ }
      if (xhr.status >= 200 && xhr.status < 300) {
        resolve(body as unknown as RestoreUploadResult);
      } else if (xhr.status === 409 && body?.needs_overwrite) {
        reject(new RestoreNeedsOverwrite(body.error ?? 'this instance already has trades', body.existing_trades ?? null));
      } else if (xhr.status === 413) {
        // nginx answers this before DRADIS sees the upload, so there is no JSON body.
        reject(new SetupApiError(413, 'The upload was refused for its size before it reached DRADIS. On an instance installed before 1.2, copy deploy/ami/nginx.conf to /opt/dradis/nginx.conf and restart the dradis-proxy container.'));
      } else {
        reject(new SetupApiError(xhr.status, body?.error ?? `upload failed: HTTP ${xhr.status}`));
      }
    };
    xhr.onerror = () => reject(new SetupApiError(0, 'upload failed: the connection dropped'));
    xhr.send(file);
  });
}

/** Restart the engine so a staged restore is applied before any database opens. */
export function applyStagedRestore(): Promise<{ ok: boolean; message: string }> {
  return request('/api/migration/restore/apply', { method: 'POST' });
}

export function discardStagedRestore(): Promise<{ ok: boolean }> {
  return request('/api/migration/restore/discard', { method: 'POST' });
}

// ── Risk-posture config profiles ──────────────────────────────────────────────

export interface ConfigProfile {
  label: string;
  description: string;
  values: Record<string, unknown>;
}

/** How far a profile apply reaches. See `ProfileScope` in src/api/setup.rs. */
export type ProfileScope = 'global_only' | 'global_and_deployed';

export interface ApplyProfileResult {
  ok: boolean;
  profile: string;
  scope: ProfileScope;
  fields_applied: number;
  squadrons_applied: string[];
  squadron_errors: { squadron: string; error: string }[];
}

export function getProfiles(): Promise<{
  schema_version: number;
  profiles: Record<string, ConfigProfile>;
  /** Squadrons a `global_and_deployed` apply would touch, right now. */
  deployed_squadrons: string[];
}> {
  return request('/api/setup/profiles');
}

/**
 * Apply a named profile (audited, no restart).
 *
 * Defaults to `global_and_deployed`: a deployed squadron reads its own
 * `squadron_configs` row, so a global-only apply would leave every running
 * patrol loop on its old values.
 */
export function applyProfile(
  name: string,
  scope: ProfileScope = 'global_and_deployed',
): Promise<ApplyProfileResult> {
  return request('/api/setup/profiles/apply', {
    method: 'POST',
    body: JSON.stringify({ name, scope }),
  });
}
