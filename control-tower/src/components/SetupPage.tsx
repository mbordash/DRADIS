'use client';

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
 * Setup page — venue credentials, integrations, and admin password management.
 *
 * Flow:
 *  - GET /api/setup/status → admin_set?
 *      - false → first-boot wizard: banner + open forms + "create admin password"
 *      - true  → login gate (password → Bearer token in localStorage)
 *  - Credential fields are write-only: server returns set/…last4 hints, never values.
 *  - Test buttons validate candidate creds without persisting.
 *  - Save persists to the engine's data/secrets.env; Restart applies them.
 */

import { useCallback, useEffect, useMemo, useState } from 'react';
import {
  SetupStatus, VenueId, CredentialInfo, TestResult, AutonomyStatus,
  RaptorSource, RaptorTier, getRaptorSources,
  getSetupStatus, getCredentials, putCredentials, testConnection,
  login, setAdminPassword, restartEngine, putVenue,
  getAutonomy, putAutonomy,
  exportBundle, importBundle,
  getProfiles, applyProfile, ConfigProfile,
  getExternalOrders, createExternalKey, deleteExternalKey, settleExternalPosition, ExternalPosition,
  getWalletApprovals, grantWalletApprovals, postCollateralTransfer, getCollateralAllocation, putCollateralAllocation, AllocationTarget,
  getAdminToken, clearAdminToken, SetupApiError,
  MigrationStatus, MigrationManifest, RestoreNeedsOverwrite,
  getMigrationStatus, prepareMigration, resumeTrading, requestArchiveTicket, archiveDownloadUrl,
  uploadMigrationArchive, applyStagedRestore, discardStagedRestore,
} from '@/lib/setupApi';
import { useConfirm } from '@/components/ConfirmDialog';
import { DEMO_MODE } from '@/lib/demo';
import useSWR, { mutate as globalMutate, useSWRConfig } from 'swr';
import { getConfig, patchConfig, getConfigSchema, getStatus, getCollateralPools, getAutoscale } from '@/lib/api';
import type { CollateralPool } from '@/lib/types';
import { AdvancedRow } from '@/components/AdvancedConfigModal';
import type { DynamicConfig, ConfigFieldSchema } from '@/lib/types';

// Which /api/setup/test kind exercises a given credential scope/group.
const TEST_KINDS: Record<string, { kind: string; label: string; keys: string[] }> = {
  intl_wallet: { kind: 'intl_wallet', label: 'Test wallet + CLOB auth', keys: ['POLYMARKET_PRIVATE_KEY'] },
  polygon_rpc: { kind: 'polygon_rpc', label: 'Test RPC', keys: ['POLYGON_RPC_URL'] },
  us_keys:     { kind: 'us_keys',     label: 'Test API keys', keys: ['POLYMARKET_US_KEY_ID', 'POLYMARKET_US_SECRET_KEY'] },
  kalshi_keys: { kind: 'kalshi_keys', label: 'Test API keys', keys: ['KALSHI_API_KEY_ID', 'KALSHI_PRIVATE_KEY'] },
  alpaca:      { kind: 'alpaca',      label: 'Test Alpaca', keys: ['ALPACA_API_KEY_ID', 'ALPACA_API_SECRET_KEY'] },
  odds:        { kind: 'odds',        label: 'Test key',    keys: ['ODDS_API_KEY'] },
  telegram:    { kind: 'telegram',    label: 'Test Telegram', keys: ['TELEGRAM_BOT_TOKEN', 'TELEGRAM_CHAT_ID'] },
  llm:         { kind: 'llm',         label: 'Test LLM', keys: ['LLM_PROVIDER', 'OLLAMA_URL', 'OLLAMA_MODEL', 'LLM_API_BASE', 'LLM_API_KEY', 'LLM_MODEL'] },
};

// ── Contextual help ──────────────────────────────────────────────────────────
//
// A prosumer who has never held a self-custody wallet cannot be expected to know
// what "EOA private key" means, and sending them to a search engine to find out
// is how people end up pasting a seed phrase into the wrong box. Each venue
// credential group gets step-by-step instructions written for someone who has
// the account but has never used its developer surface.
type HelpDoc = {
  title: string;
  intro: string;
  steps: string[];
  /** Consequences that are not obvious and are expensive to learn by doing. */
  warnings?: string[];
  link?: { label: string; href: string };
};

const HELP: Record<string, HelpDoc> = {
  POLYMARKET_PRIVATE_KEY: {
    title: 'Finding your Polymarket wallet key',
    intro:
      'Polymarket International is self-custody: your funds sit in a wallet you control, and DRADIS signs orders with its key. Nothing is held by Polymarket or by us.',
    steps: [
      'Open polymarket.com and sign in to the account holding your funds.',
      'Open the account menu (top right) and choose Settings.',
      'Find "Export Private Key" and confirm the prompt.',
      'Copy the value beginning 0x — that is the key, not your seed phrase.',
      'Paste it into the field here and press Test wallet + CLOB auth before saving.',
    ],
    warnings: [
      'A private key is not a seed phrase. If what you have is twelve or twenty-four words, that is the wrong value — DRADIS cannot use it and it controls far more than one wallet.',
      'Anyone holding this key can move the funds in that wallet. Use a wallet funded only with what you intend to trade.',
      'DRADIS stores it on your own instance and never transmits it. Support will never ask you for it.',
    ],
    link: { label: 'Polymarket settings', href: 'https://polymarket.com/settings' },
  },

  POLYGON_RPC_URL: {
    title: 'Getting a Polygon RPC endpoint',
    intro:
      'Settlement happens on Polygon, so DRADIS needs a node to read balances and submit transactions. The free public endpoints are rate-limited to the point of failing settlements, so use your own — the free tier of any provider is ample.',
    steps: [
      'Create a free account at alchemy.com (quickest) or infura.io.',
      'Create a new app and choose the Polygon PoS network, Mainnet.',
      'Copy the HTTPS URL it gives you — it ends in a key unique to you.',
      'Paste it here and press Test RPC.',
    ],
    warnings: [
      'It must be Polygon, not Ethereum. An Ethereum mainnet URL connects successfully and then fails every settlement.',
      'Helius is Solana-only and will not work here, despite appearing in many RPC lists.',
    ],
    link: { label: 'Alchemy', href: 'https://www.alchemy.com/' },
  },

  POLYMARKET_US_KEY_ID: {
    title: 'Creating Polymarket US API keys',
    intro:
      'Polymarket US is custodial and CFTC-regulated: funds stay in your exchange account and DRADIS authenticates with an API key rather than a wallet.',
    steps: [
      'Sign in to your Polymarket US account.',
      'Open the developer or API section of account settings.',
      'Create a new API key with trading permission.',
      'Copy both values: the Key ID (a UUID) and the Secret Key.',
      'Paste both here and press Test API keys before saving.',
    ],
    warnings: [
      'The secret is shown once, at creation. If you lose it, revoke the key and make another — it cannot be retrieved.',
      'Grant trading permission only. DRADIS never needs withdrawal rights, and no software should have them.',
    ],
  },

  KALSHI_API_KEY_ID: {
    title: 'Creating Kalshi API credentials',
    intro:
      'Kalshi signs every request with an API key you generate (RSA or Ed25519). You get a Key ID and a private key file, and DRADIS needs both.',
    steps: [
      'Sign in to Kalshi and open Account → API Keys.',
      'Create a new API key. Your browser downloads a .pem file — that is the private key.',
      'Copy the Key ID (a UUID) into the first field.',
      'Open the .pem file in a text editor and paste its entire contents into the second field, including the BEGIN and END lines.',
      'Press Test API keys — it parses the key and signs a probe, so a malformed paste fails here rather than after a restart.',
    ],
    warnings: [
      'Paste the PEM with its real line breaks. A single-line paste with literal \\n characters is the most common failure, and the test above exists to catch it.',
      'The .pem downloads once and cannot be re-downloaded. Keep a copy somewhere safe.',
      'Start with demo.kalshi.co if you want to paper trade first — demo and production credentials are separate accounts.',
    ],
    link: { label: 'Kalshi API keys', href: 'https://kalshi.com/account/api' },
  },

  LLM_PROVIDER: {
    title: 'Setting up the LLM advisor',
    intro:
      'Entirely optional. The advisor reads your session and comments on it; it never places orders on its own unless you raise its autonomy tier deliberately. Leaving it off costs you nothing else.',
    steps: [
      'For a hosted model: set provider to openai or anthropic, then fill in the API base, key and model.',
      'For a local model: set provider to ollama and point the Ollama URL at your own machine or another server.',
      'Press Test LLM to confirm the credentials before restarting.',
    ],
    warnings: [
      'Ollama is not bundled. A useful model needs several gigabytes of RAM and realistically a GPU, so self-hosting means either a GPU instance (g5.xlarge or larger) or an Ollama server you already run. On the recommended instance type it would compete with the trading engine for memory.',
      'A hosted model bills per call. The advisor runs on a schedule, so watch the first day of usage before leaving it unattended.',
    ],
  },
};

// Per-venue display strings, so the venue never has to be re-derived inline.
// `missing` is the phrase used in the "cannot trade" banner.
const VENUE_META: Record<VenueId, { label: string; missing: string }> = {
  intl:   { label: 'Polymarket CLOB (intl, self-custody)', missing: 'Polymarket wallet' },
  us:     { label: 'Polymarket US (custodial)',            missing: 'Polymarket US API keys' },
  kalshi: { label: 'Kalshi (CFTC-regulated, custodial)',   missing: 'Kalshi API credentials' },
};

// Group layout: section title → credential keys + test kind.
/**
 * Yes/no credential control.
 *
 * Some managed keys are settings rather than secrets — ENABLE_LLM_ADVISOR and
 * KALSHI_DEMO — and they used to render as free-text boxes, so turning the AI
 * advisor on meant typing the word "true" and the label had to carry
 * "(true/false)" to say so. The backend tags them with `kind`, and this draws
 * the switch. `bool` persists "true"/"false"; `bool01` persists "1"/"0",
 * matching what each key's reader parses.
 */
/** The side of a yes/no key its saved value names, in the words the switch uses. */
function boolSideLabel(c: CredentialInfo, v: string): string {
  if (c.kind === 'bool01') return v === '1' ? 'Demo' : 'Live';
  return v === 'true' ? 'On' : 'Off';
}

/**
 * The status beside a key's label. A secret says it is set and shows its tail
 * ("set …cdef · managed"); a yes/no key says which side is saved ("On · managed"),
 * because its hint IS its value and "set ••• · managed" told the operator nothing.
 */
function credentialStatus(c: CredentialInfo): string {
  if (!c.set) return 'not set';
  if (c.kind === 'bool' || c.kind === 'bool01') return `${boolSideLabel(c, c.hint)} · ${c.source}`;
  return `set ${c.hint} · ${c.source}`;
}

function BoolCredential({
  c, value, onDraft,
}: {
  c: CredentialInfo;
  value: string | undefined;
  onDraft: (key: string, v: string) => void;
}) {
  const [on, off] = c.kind === 'bool01' ? ['1', '0'] : ['true', 'false'];
  // Nothing is selected until the operator chooses or a value is already set,
  // so an unset key cannot look like a deliberate "false". The saved value is
  // the hint itself: the backend shows a switch's value whole, as it does a
  // setting's, rather than masking it like a secret (it used to, and the saved
  // side then never lit up).
  const current = value ?? (c.set ? c.hint : undefined);
  const pick = (v: string) =>
    `px-3 py-1 text-xs font-mono rounded border transition-colors ${
      current === v
        ? 'bg-emerald-500/15 text-emerald-300 border-emerald-500/40'
        : 'bg-transparent text-gray-500 border-gray-700 hover:text-gray-300'
    }`;
  return (
    <div className="flex items-center gap-2">
      <button type="button" className={pick(on)} onClick={() => onDraft(c.key, on)}>
        {c.kind === 'bool01' ? 'Demo' : 'On'}
      </button>
      <button type="button" className={pick(off)} onClick={() => onDraft(c.key, off)}>
        {c.kind === 'bool01' ? 'Live' : 'Off'}
      </button>
    </div>
  );
}

function groupsForVenue(venue: VenueId) {
  // `onVenueTab`: shown on the Venue tab instead of Credentials (a plain
  // setting, not a credential).
  const groups: { title: string; blurb: string; keys: string[]; test?: keyof typeof TEST_KINDS; onVenueTab?: boolean }[] = [];
  if (venue === 'intl') {
    groups.push(
      { title: 'Polymarket Wallet', blurb: 'Self-custody EOA key — Safe address and CLOB auth are derived from it.', keys: ['POLYMARKET_PRIVATE_KEY'], test: 'intl_wallet' },
      { title: 'Polygon RPC', blurb: 'JSON-RPC endpoint for on-chain settlement + balance checks.', keys: ['POLYGON_RPC_URL'], test: 'polygon_rpc' },
    );
  } else if (venue === 'kalshi') {
    groups.push(
      { title: 'Kalshi API Credentials', blurb: 'API key ID plus the private key (RSA or Ed25519) you downloaded when creating it. Paste the full PEM including the BEGIN/END lines.', keys: ['KALSHI_API_KEY_ID', 'KALSHI_PRIVATE_KEY'], test: 'kalshi_keys' },
    );
  } else {
    groups.push(
      { title: 'Polymarket US API Keys', blurb: 'Custodial venue key ID + secret from your Polymarket US account.', keys: ['POLYMARKET_US_KEY_ID', 'POLYMARKET_US_SECRET_KEY'], test: 'us_keys' },
    );
  }
  // [E102] Which coins the venue trades, one squadron each. A plain setting,
  // shown on the Venue tab. Polymarket US lists BTC crypto only, so the choice
  // has nothing to add there.
  if (venue === 'intl' || venue === 'kalshi') {
    groups.push(
      { title: 'Coins to Trade', onVenueTab: true, blurb: 'Which coins to trade, one squadron each, e.g. btc,eth,sol (supported: btc, eth, sol, xrp, doge). The first is your main coin. A squadron for a coin you add starts held: its vipers evaluate and your scripts paper-trade, but nothing real opens until you press Arm on its page. Blank keeps trading your current single coin. Applies on restart.', keys: ['TRADE_COINS'] },
    );
  }
  // Raptor signal keys (Alpaca, The Odds API, …) deliberately do NOT appear
  // here — they live in the Raptor Signal Sources panel below, which is driven
  // by GET /api/setup/raptors so a new Raptor needs no change to this file.
  groups.push(
    { title: 'Telegram Alerts', blurb: 'Bot token + chat ID for trade notifications (optional).', keys: ['TELEGRAM_BOT_TOKEN', 'TELEGRAM_CHAT_ID'], test: 'telegram' },
    // [E97] Not a credential: whether the engine checks dradis.live every six
    // hours for new or withdrawn versions of imported community vipers and
    // [E97b] for a newer DRADIS release; the only self-initiated call.
    { title: 'Community Updates', blurb: 'Every six hours the engine fetches the signed registry index from dradis.live: an anonymous GET carrying only the DRADIS version, the one call it makes on its own. From it the dashboard shows new or withdrawn versions of community vipers you imported, and a newer DRADIS release when one exists. It never changes a viper or the engine by itself. Off, DRADIS reaches dradis.live only when you open a Community card or install a community script.', keys: ['COMMUNITY_UPDATE_CHECK'] },
    { title: 'LLM Advisor', blurb: 'Optional. Pick a preset below — the fields shown adapt to it. Applies on restart.', keys: ['LLM_PROVIDER', 'OLLAMA_URL', 'OLLAMA_MODEL', 'LLM_API_BASE', 'LLM_API_KEY', 'LLM_MODEL'], test: 'llm' },
  );
  return groups;
}

const inputCls =
  'w-full bg-[#0d0d16] border border-[#1e1e32] rounded-lg px-3 py-2 text-sm font-mono text-gray-200 ' +
  'placeholder-gray-600 focus:outline-none focus:border-indigo-500/60';

const btnCls = (variant: 'primary' | 'ghost' | 'danger' = 'ghost') =>
  [
    'text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors disabled:opacity-40 disabled:cursor-not-allowed',
    variant === 'primary' && 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300 hover:bg-indigo-500/30',
    variant === 'danger'  && 'bg-rose-500/10 border-rose-500/30 text-rose-300 hover:bg-rose-500/20',
    variant === 'ghost'   && 'bg-[#13131f] border-[#1e1e32] text-gray-400 hover:border-gray-600 hover:text-gray-200',
  ].filter(Boolean).join(' ');

// ── Wallet permissions (Polymarket International) ────────────────────────────

/**
 * [B188] Polymarket's newer markets run on contracts that need the wallet's own
 * permission. Live buys there wait for it. Shows nothing on the other venues.
 */
function WalletApprovalsCard({ onAuthError }: { onAuthError: () => void }) {
  const { data, mutate } = useSWR(DEMO_MODE ? null : 'wallet-approvals', getWalletApprovals, { refreshInterval: d => (d?.granting ? 3_000 : 30_000) });
  const [confirm, confirmDialog] = useConfirm();
  const [failed, setFailed] = useState<string | null>(null);
  if (!data) return null;
  const missing = data.items.filter(i => i.granted === false);

  const grant = async () => {
    const ok = await confirm({
      title: 'Grant these permissions?',
      tone: 'danger',
      confirmLabel: 'Grant',
      body: (
        <p>
          DRADIS sends {missing.length === 1 ? 'one transaction' : `${missing.length} transactions`} from your wallet, and
          the gas is paid in POL. They let Polymarket&apos;s contracts spend the pUSD and move the shares in this wallet, with
          no limit, until you revoke them. Polymarket&apos;s own app asks for the same.
        </p>
      ),
    });
    if (!ok) return;
    setFailed(null);
    try {
      await grantWalletApprovals();
      await mutate();
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) { onAuthError(); return; }
      setFailed(err instanceof Error ? err.message : 'That did not work');
    }
  };

  const problem = failed ?? data.error;
  return (
    <div className="card p-4 border border-[#1e1e32] bg-[#0d0d1a] space-y-3">
      {confirmDialog}
      <div>
        <h3 className="text-sm font-mono text-gray-200">🔏 Wallet Permissions</h3>
        <p className="text-xs text-gray-500 mt-1">
          Polymarket&apos;s newer markets, which include all new crypto and major sports markets, use new contracts. Your wallet
          must permit them once. Until it has all three, DRADIS places no live buys on those markets. Older markets and ghost
          mode do not need them.
        </p>
      </div>
      <ul className="text-xs font-mono space-y-1">
        {data.items.map(i => (
          <li key={i.what} className={i.granted ? 'text-gray-300' : i.granted === null ? 'text-gray-500' : 'text-amber-300'}>
            {i.granted ? '✓' : i.granted === null ? '…' : '✗'} {i.what}{i.granted === null ? ' (not read yet)' : ''}
          </li>
        ))}
      </ul>
      {(missing.length > 0 || data.granting) && (
        <button className={btnCls('primary')} disabled={data.granting} onClick={grant}>
          {data.granting ? 'Waiting for the chain…' : 'Grant permissions'}
        </button>
      )}
      {problem && !data.granting && <p className="text-xs text-rose-300">{problem}</p>}
    </div>
  );
}

// ── Collateral pools (venues that keep more than one balance) ─────────────────

/**
 * Per-pool balances for a venue that splits its wallet.
 *
 * Kalshi runs separate matching engines ("exchange shards") and keeps a balance
 * on each: crypto markets trade on shard 2, sports on shard 3, everything else
 * on shard 0. An order can only spend its own shard's balance, and the API does
 * not move money between shards (the Kalshi app does). An unfunded shard
 * rejects every order for its markets, which is invisible from the total.
 *
 * Renders nothing on a single-wallet venue, and nothing while the venue has not
 * answered: an empty table would read as "no money".
 */
function CollateralPoolsCard() {
  const { data, mutate } = useSWR('collateral-pools', getCollateralPools, { refreshInterval: 30_000, revalidateOnFocus: false });
  if (!data) return null;
  if (data.pools === null) {
    // An outage must not look like a single wallet.
    return (
      <p className="text-xs text-gray-500">
        Collateral by pool: {data.unavailable ?? 'unavailable'}.
      </p>
    );
  }
  if (!data.split) return null;
  const starved = data.pools.filter(p => p.in_use && Number(p.balance) <= 0);
  return (
    <div className="card p-4 border border-[#1e1e32] bg-[#0d0d1a] space-y-3">
      <div>
        <h3 className="text-sm font-mono text-gray-200">💰 Collateral by exchange shard</h3>
        <p className="text-xs text-gray-500 mt-1">
          The venue keeps a separate balance per exchange shard and an order can only spend the
          balance of the shard its market trades on. Crypto markets trade on shard 2; Kalshi is
          moving sports to shard 3 series by series, and politics and most other markets stay on
          shard 0. A deposit lands on shard 0, and API orders do not move funds between shards.
          Shards marked in use are where a deployed squadron&apos;s market trades, as the venue
          reports it, so fund those rather than guessing by category.
        </p>
      </div>
      <table className="w-full text-xs font-mono">
        <tbody>
          {data.pools.map(p => {
            const empty = Number(p.balance) <= 0;
            const tone = p.in_use && empty ? 'text-amber-400' : empty ? 'text-gray-500' : 'text-gray-100';
            return (
              <tr key={p.id} className="border-t border-[#1e1e32]">
                <td className="py-1 text-gray-300">{p.label}{p.in_use && <span className="ml-2 text-[10px] text-gray-500">in use</span>}</td>
                <td className={`py-1 text-right ${tone}`}>${Number(p.balance).toFixed(2)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {starved.length > 0 && (
        <p className="text-xs text-amber-400">
          Unfunded and in use: {starved.map(p => p.label).join(', ')}. The squadron on those
          markets has every buy refused until the shard holds a balance.
        </p>
      )}
      {!DEMO_MODE && (
        <>
          <MoveFundsForm pools={data.pools} onDone={() => mutate()} />
          <AllocationForm pools={data.pools} />
        </>
      )}
    </div>
  );
}

/** Move a dollar amount between two pools, confirmed, through the engine's admin session. */
function MoveFundsForm({ pools, onDone }: { pools: CollateralPool[]; onDone: () => void }) {
  const [confirm, confirmDialog] = useConfirm();
  const [from, setFrom] = useState(pools[0]?.id ?? '');
  const [to, setTo] = useState(pools.find(p => p.id !== pools[0]?.id)?.id ?? '');
  const [amount, setAmount] = useState('');
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);
  const label = (id: string) => pools.find(p => p.id === id)?.label ?? id;
  const valid = from && to && from !== to && Number(amount) > 0;

  const submit = async () => {
    if (!valid) return;
    const ok = await confirm({
      title: `Move $${Number(amount).toFixed(2)}?`,
      tone: 'danger',
      confirmLabel: 'Move funds',
      body: (
        <p>
          From <span className="text-gray-200 font-mono">{label(from)}</span> to{' '}
          <span className="text-gray-200 font-mono">{label(to)}</span>. The venue processes the
          transfer in a few seconds; the balances above refresh when it lands.
        </p>
      ),
    });
    if (!ok) return;
    setBusy(true); setNote(null);
    try {
      const r = await postCollateralTransfer(from, to, amount);
      setNote({ kind: 'ok', text: `Transfer ${r.transfer_id} accepted; $${Number(r.amount).toFixed(2)} is on its way to ${label(r.to)}.` });
      setAmount('');
      setTimeout(onDone, 4000);
    } catch (e) {
      const msg = e instanceof SetupApiError && e.status === 401
        ? 'Log in with the Setup password above to move funds.'
        : e instanceof Error ? e.message : 'Transfer failed.';
      setNote({ kind: 'err', text: msg });
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="border-t border-[#1e1e32] pt-3">
      {confirmDialog}
      <h4 className="text-xs font-mono text-gray-300">Move funds between shards</h4>
      <div className="grid grid-cols-1 sm:grid-cols-[1fr_1fr_8rem_auto] gap-2 mt-2 items-center">
        <select className={inputCls} value={from} onChange={e => setFrom(e.target.value)} aria-label="From pool">
          {pools.map(p => <option key={p.id} value={p.id}>{p.label} (${Number(p.balance).toFixed(2)})</option>)}
        </select>
        <select className={inputCls} value={to} onChange={e => setTo(e.target.value)} aria-label="To pool">
          {pools.map(p => <option key={p.id} value={p.id}>{p.label}</option>)}
        </select>
        <input className={inputCls} inputMode="decimal" placeholder="Dollars" value={amount}
               onChange={e => setAmount(e.target.value.replace(/[^0-9.]/g, ''))} aria-label="Amount in dollars" />
        <button type="button" disabled={!valid || busy} onClick={submit}
                className="px-3 py-2 rounded-lg text-xs font-mono bg-indigo-600/80 hover:bg-indigo-600 text-white disabled:opacity-40 disabled:cursor-not-allowed">
          {busy ? 'Moving…' : 'Move'}
        </button>
      </div>
      {note && <p className={`text-xs mt-2 ${note.kind === 'ok' ? 'text-emerald-400' : 'text-rose-400'}`}>{note.text}</p>}
    </div>
  );
}

/**
 * The venue's automatic rebalancing target: what share of sweepable balance
 * each shard should hold. Kalshi rebalances toward it every ten seconds and
 * leaves the collateral behind resting orders where it is. Empty means off.
 */
function AllocationForm({ pools }: { pools: CollateralPool[] }) {
  const [confirm, confirmDialog] = useConfirm();
  const { data, mutate } = useSWR('collateral-allocation', getCollateralAllocation, { revalidateOnFocus: false });
  const [draft, setDraft] = useState<Record<string, string> | null>(null);
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);
  if (!data || !data.supported || data.targets === null) return null;
  const current: Record<string, string> = Object.fromEntries(pools.map(p => [p.id, String(data.targets!.find(t => t.pool_id === p.id)?.percent ?? 0)]));
  const values = draft ?? current;
  const total = pools.reduce((sum, p) => sum + (Number(values[p.id]) || 0), 0);
  const on = data.targets.length > 0;
  const dirty = draft !== null && pools.some(p => values[p.id] !== current[p.id]);

  const save = async (targets: AllocationTarget[]) => {
    const turningOff = targets.length === 0;
    const ok = await confirm({
      title: turningOff ? 'Turn automatic rebalancing off?' : 'Set automatic rebalancing?',
      tone: 'danger',
      confirmLabel: turningOff ? 'Turn off' : 'Set target',
      body: turningOff
        ? <p>Balances stay where they are until you move them by hand.</p>
        : (
          <p>
            The venue will move sweepable balance every few seconds toward{' '}
            {targets.map(t => `${pools.find(p => p.id === t.pool_id)?.label ?? t.pool_id} ${t.percent}%`).join(', ')}.
            Collateral behind resting orders is left in place.
          </p>
        ),
    });
    if (!ok) return;
    setBusy(true); setNote(null);
    try {
      const r = await putCollateralAllocation(targets);
      mutate(r, { revalidate: false });
      setDraft(null);
      setNote({ kind: 'ok', text: turningOff ? 'Automatic rebalancing is off.' : 'Target set; the venue rebalances toward it every few seconds.' });
    } catch (e) {
      const msg = e instanceof SetupApiError && e.status === 401
        ? 'Log in with the Setup password above to change the allocation.'
        : e instanceof Error ? e.message : 'Could not set the allocation.';
      setNote({ kind: 'err', text: msg });
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="border-t border-[#1e1e32] pt-3">
      {confirmDialog}
      <div className="flex items-baseline justify-between">
        <h4 className="text-xs font-mono text-gray-300">Automatic rebalancing</h4>
        <span className={`text-[10px] font-mono ${on ? 'text-emerald-400' : 'text-gray-500'}`}>{on ? 'on' : 'off'}</span>
      </div>
      <p className="text-xs text-gray-500 mt-1">
        Target share of your balance per shard; the venue moves funds toward it every few seconds
        and leaves collateral behind resting orders in place. Percentages must total 100.
      </p>
      <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 mt-2">
        {pools.map(p => (
          <label key={p.id} className="text-[11px] font-mono text-gray-400">
            <span className="block truncate" title={p.label}>{p.label}</span>
            <input className={inputCls} inputMode="numeric" value={values[p.id]}
                   onChange={e => setDraft({ ...values, [p.id]: e.target.value.replace(/[^0-9]/g, '') })} aria-label={`${p.label} percent`} />
          </label>
        ))}
      </div>
      <div className="flex items-center gap-3 mt-2">
        <span className={`text-xs font-mono ${total === 100 ? 'text-gray-400' : 'text-amber-400'}`}>total {total}%</span>
        <button type="button" disabled={busy || !dirty || total !== 100}
                onClick={() => save(pools.map(p => ({ pool_id: p.id, percent: Number(values[p.id]) || 0 })).filter(t => t.percent > 0))}
                className="px-3 py-1.5 rounded-lg text-xs font-mono bg-indigo-600/80 hover:bg-indigo-600 text-white disabled:opacity-40 disabled:cursor-not-allowed">
          {busy ? 'Saving…' : 'Set target'}
        </button>
        {on && (
          <button type="button" disabled={busy} onClick={() => save([])}
                  className="px-3 py-1.5 rounded-lg text-xs font-mono border border-[#1e1e32] text-gray-300 hover:border-rose-500/50 disabled:opacity-40">
            Turn off
          </button>
        )}
      </div>
      {note && <p className={`text-xs mt-2 ${note.kind === 'ok' ? 'text-emerald-400' : 'text-rose-400'}`}>{note.text}</p>}
    </div>
  );
}

// ── Venue selector (multi-venue AMI only) ────────────────────────────────────

/**
 * Switch which venue the engine trades.
 *
 * The three venues are mutually exclusive Cargo features, so each is a separate
 * binary and switching means restarting into a different one. That makes this
 * the one Setup control that is NOT a live DynamicConfig knob — the card says
 * so explicitly rather than letting a save appear to take effect immediately.
 *
 * Renders only when the running image actually carries more than one venue
 * (the AWS Marketplace AMI). A single-venue build has nothing to offer.
 */
function VenueCard({
  status, onSwitched,
}: {
  status: SetupStatus;
  onSwitched: (msg: string) => void;
}) {
  const [busy, setBusy] = useState(false);
  const [pending, setPending] = useState<VenueId | null>(null);
  /** Venue currently being switched to — drives the highlight and the lock. */
  const [switching, setSwitching] = useState<VenueId | null>(null);
  const available = status.venues_available ?? [];

  if (available.length < 2) return null;

  const apply = async (venue: VenueId) => {
    setBusy(true);
    setSwitching(venue);
    try {
      await putVenue(venue);
      await restartEngine();
      onSwitched(
        `Venue switched to ${VENUE_META[venue].label}. The engine is restarting — ` +
        `it will come back in 30-60s, then enter its ${VENUE_META[venue].missing}.`,
      );
      setPending(null);
    } catch (e) {
      onSwitched(e instanceof Error ? e.message : 'Venue switch failed.');
    } finally {
      setBusy(false);
      setSwitching(null);
    }
  };

  return (
    <div className={`bg-[#13131f] border border-[#1e1e32] rounded-xl p-4 space-y-3 ${busy ? 'opacity-70 pointer-events-none' : ''}`}>
      <div>
        <h3 className="text-sm font-mono text-gray-200">🎯 Trading Venue</h3>
        <p className="text-xs text-gray-500 mt-0.5">
          This image can trade any of the venues below. Switching restarts the engine
          and loads that venue&apos;s credentials — positions and history stay in the
          database but are scoped per venue.
        </p>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
        {available.map(v => {
          const active = v === status.venue;
          return (
            <button
              key={v}
              disabled={busy || active}
              onClick={() => setPending(v)}
              className={[
                'text-left text-xs font-mono rounded-lg border px-3 py-2 transition-colors',
                'disabled:cursor-default',
                // While a switch is applying, highlight the venue being switched
                // TO. Leaving the old one lit made a successful switch look like
                // nothing had happened until the engine finished restarting.
                switching === v
                  ? 'bg-indigo-500/15 border-indigo-500/50 text-indigo-200'
                  : active && !switching
                    ? 'bg-emerald-500/10 border-emerald-500/40 text-emerald-300'
                    : 'bg-[#0e0e18] border-[#1e1e32] text-gray-400 hover:border-gray-600 hover:text-gray-200',
              ].join(' ')}
            >
              <div>{VENUE_META[v].label}</div>
              {switching === v && <div className="text-[10px] text-indigo-300/80 mt-0.5">starting…</div>}
              {active && !switching && <div className="text-[10px] text-emerald-400/70 mt-0.5">running</div>}
            </button>
          );
        })}
      </div>

      {pending && (
        <div className="bg-amber-500/10 border border-amber-500/30 rounded-lg px-3 py-2.5 space-y-2">
          <p className="text-xs font-mono text-amber-300">
            Switch to {VENUE_META[pending].label}?
          </p>
          <p className="text-[11px] text-amber-200/80">
            The engine restarts immediately. Any resting orders on{' '}
            {VENUE_META[status.venue].label} are left in place on that venue and will
            no longer be managed — cancel them first if you do not want them working.
          </p>
          <div className="flex gap-2">
            <button disabled={busy} onClick={() => apply(pending)} className={btnCls('primary')}>
              {busy ? 'Switching…' : 'Switch and restart'}
            </button>
            <button disabled={busy} onClick={() => setPending(null)} className={btnCls('ghost')}>
              Cancel
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

// ── Login / first-boot password card ─────────────────────────────────────────

/**
 * Lost-password copy for the Setup admin password.
 *
 * The password is stored only as an argon2id hash (`DRADIS_ADMIN_HASH` in
 * `data/secrets.env`) and is deliberately unreadable and unsettable through the
 * credentials API, so there is nothing the browser can do about a lost one. The
 * honest answer is the reset procedure, spelled out here rather than left for
 * a support ticket ([B41]). A config bundle never carries the hash, so the
 * relaunch path does not carry the lock-out with it.
 */
function LostPasswordHelp() {
  return (
    <details className="text-xs text-gray-500 font-mono">
      <summary className="cursor-pointer text-gray-400 hover:text-gray-300">Lost the Setup password?</summary>
      <div className="mt-2 space-y-2 text-gray-500">
        <p>
          It is stored only as a hash and cannot be recovered or reset from the browser.
          Everything else on the instance — venue credentials, strategy configuration,
          positions — is untouched by a reset.
        </p>
        <p>
          <span className="text-gray-400">From a shell on the instance</span> (SSH with the key pair
          you launched with), remove the hash line and restart the engine; Setup will ask you to create
          a new password:
        </p>
        <pre className="bg-[#0d0d1a] border border-[#1e1e32] rounded px-2 py-1.5 overflow-x-auto text-gray-300">{`sudo sed -i '/^DRADIS_ADMIN_HASH=/d' /opt/dradis/data/secrets.env
sudo docker restart dradis`}</pre>
        <p>
          On a self-hosted deployment the file is <span className="text-gray-400">$DRADIS_DATA_DIR/secrets.env</span>{' '}
          (default <span className="text-gray-400">./data/secrets.env</span>); restart the engine container the same way.
        </p>
        <p>
          <span className="text-gray-400">Without shell access</span>, launch a fresh instance and
          import a config bundle if you exported one. Bundles carry credentials and configuration but
          never the Setup password, so the new instance asks you to create one.
        </p>
      </div>
    </details>
  );
}

function PasswordCard({
  mode, onDone, notice,
}: {
  mode: 'login' | 'create';
  onDone: () => void;
  /** Why the login card is showing, when it was not the operator's choice (e.g. an expired session). */
  notice?: string | null;
}) {
  const [password, setPassword] = useState('');
  const [confirm, setConfirm] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    if (mode === 'create') {
      if (password.length < 8) { setError('Password must be at least 8 characters.'); return; }
      if (password !== confirm) { setError('Passwords do not match.'); return; }
    }
    setBusy(true);
    try {
      if (mode === 'create') await setAdminPassword(password);
      else await login(password);
      onDone();
    } catch (err) {
      // A rejection must say what was rejected ([B41]). The engine names the
      // password in its own message; a 401 without that shape is still a
      // rejection of THIS password and is labeled as such rather than left
      // as a bare status line.
      if (err instanceof SetupApiError && err.status === 401) {
        setError(err.code === 'bad_password' || err.message.includes('Setup password')
          ? err.message
          : 'Incorrect Setup password. This is the password created in the first-boot Setup wizard, not the Control Tower login.');
      } else {
        setError(err instanceof Error ? err.message : 'Request failed');
      }
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="max-w-md mx-auto bg-[#13131f] border border-[#1e1e32] rounded-xl p-6 space-y-4">
      <div>
        <h2 className="text-sm font-mono text-gray-200">
          {mode === 'create' ? '🛡️ Create the Setup password' : '🔐 Setup password'}
        </h2>
        {/* Two passwords guard a Marketplace instance and only one is on the
            launch screen: the Control Tower login (admin / the EC2 instance ID)
            and this one. Both cards say which one they mean, because an
            operator who has just typed the documented credential into this box
            and been refused concludes the documented credential is broken. */}
        <p className="text-xs text-gray-500 mt-1">
          {mode === 'create'
            ? 'This password protects credential management (this Setup view) on this DRADIS instance. It is separate from the Control Tower login you used to open the dashboard, and it is stored only as a hash: if you lose it, it can be reset from a shell on the instance but never recovered.'
            : 'Enter the Setup password created in the first-boot wizard on this instance. It is not the Control Tower login (admin / the EC2 instance ID on the Marketplace AMI) — you have already passed that one.'}
        </p>
      </div>
      {mode === 'login' && notice && (
        <div className="text-xs text-amber-300 font-mono bg-amber-500/10 border border-amber-500/20 rounded px-3 py-2">{notice}</div>
      )}
      <form onSubmit={submit} className="space-y-3">
        <input
          type="password"
          className={inputCls}
          placeholder={mode === 'create' ? 'New Setup password' : 'Setup password'}
          value={password}
          onChange={e => setPassword(e.target.value)}
          autoFocus
        />
        {mode === 'create' && (
          <input
            type="password"
            className={inputCls}
            placeholder="Confirm password"
            value={confirm}
            onChange={e => setConfirm(e.target.value)}
          />
        )}
        {error && <div className="text-xs text-rose-400 font-mono">{error}</div>}
        <button type="submit" disabled={busy || !password} className={btnCls('primary') + ' w-full py-2'}>
          {busy ? '…' : mode === 'create' ? 'Set password & continue' : 'Log in'}
        </button>
      </form>
      {mode === 'login' && <LostPasswordHelp />}
    </div>
  );
}

// ── Credential group card ─────────────────────────────────────────────────────

// ── LLM presets ──────────────────────────────────────────────────────────────
//
// "LLM_PROVIDER: ollama | openai | anthropic" reads like a config file and made
// an optional-but-valuable feature look like a chore. A preset fills in
// everything except the secret, so the operator's remaining job is to paste one
// key. Both hosted providers default their own API base server-side, so a preset
// only has to set the provider and a model.
type LlmPreset = {
  id: string;
  label: string;
  blurb: string;
  /** Drafts to apply. The operator still supplies whatever is left blank. */
  values: Record<string, string>;
  /** Field the operator must fill in after applying — focused for them. */
  needs?: string;
  note?: string;
};

const LLM_PRESETS: LlmPreset[] = [
  {
    id: 'anthropic',
    label: 'Use Claude',
    blurb: 'Hosted by Anthropic. Billed per call.',
    values: {
      LLM_PROVIDER: 'anthropic',
      LLM_MODEL: 'claude-sonnet-5',
      // Prefilled rather than left blank so the endpoint in use is visible, and
      // so an operator on a proxy or gateway has something to edit instead of a
      // box whose default they have to guess. Matches the server-side fallback.
      LLM_API_BASE: 'https://api.anthropic.com',
    },
    needs: 'LLM_API_KEY',
    note: 'Create a key at console.anthropic.com, then paste it below and press Test LLM.',
  },
  {
    id: 'openai',
    label: 'Use OpenAI',
    blurb: 'Hosted by OpenAI. Billed per call.',
    values: {
      LLM_PROVIDER: 'openai',
      LLM_MODEL: 'gpt-4o',
      LLM_API_BASE: 'https://api.openai.com/v1',
    },
    needs: 'LLM_API_KEY',
    note: 'Create a key at platform.openai.com, then paste it below and press Test LLM.',
  },
  {
    id: 'ollama',
    label: 'Run my own',
    blurb: 'A model on hardware you control. No per-call cost.',
    values: { LLM_PROVIDER: 'ollama', OLLAMA_MODEL: 'llama3.1' },
    needs: 'OLLAMA_URL',
    note:
      'Point this at any machine running Ollama. A small model runs comfortably alongside the ' +
      'engine on a t3.large or bigger — no GPU required — but it does want a few gigabytes of RAM, ' +
      'so it is worth sizing up from the smallest instance types.',
  },
  {
    id: 'off',
    label: 'Leave it off',
    blurb: 'The advisor is optional and nothing else depends on it.',
    values: { LLM_PROVIDER: '' },
  },
];

/**
 * Which LLM fields are meaningful for a given provider.
 *
 * The card used to render all six regardless, so choosing Claude still showed
 * "Ollama URL" and "Ollama model" — fields that do nothing for a hosted key and
 * read as either a mistake or a second thing to fill in. Hiding them is not
 * cosmetic: an operator who dutifully fills in every visible box has misread the
 * product.
 */
function llmFieldsFor(provider: string): string[] {
  switch (provider.trim().toLowerCase()) {
    case 'ollama':
      return ['ENABLE_LLM_ADVISOR', 'OLLAMA_URL', 'OLLAMA_MODEL'];
    case 'openai':
    case 'anthropic':
      return ['ENABLE_LLM_ADVISOR', 'LLM_API_BASE', 'LLM_API_KEY', 'LLM_MODEL'];
    case '':
      // Nothing chosen yet — show no fields at all. The presets above are the
      // whole decision at this point; a "LLM provider (ollama | openai |
      // anthropic)" box next to them asks the same question twice, in the
      // config-file phrasing the presets exist to replace.
      return [];
    default:
      // A provider we have no preset for — set in .env, or a typo. Show the raw
      // field so it is visible and correctable rather than silently in effect.
      return ['LLM_PROVIDER'];
  }
}

/** Preset chooser, shown above the LLM Advisor fields. */
function LlmPresets({ onApply }: { onApply: (values: Record<string, string>) => void }) {
  const [chosen, setChosen] = useState<string | null>(null);
  const active = LLM_PRESETS.find(p => p.id === chosen);

  return (
    <div className="space-y-2 border-b border-[#1e1e32] pb-3">
      <p className="text-[11px] font-mono text-gray-500">Start from a preset</p>
      <div className="flex flex-wrap gap-2">
        {LLM_PRESETS.map(p => (
          <button
            key={p.id}
            onClick={() => { setChosen(p.id); onApply(p.values); }}
            className={[
              'text-xs font-mono px-3 py-1.5 rounded-lg border transition-colors',
              chosen === p.id
                ? 'bg-indigo-500/20 border-indigo-500/40 text-indigo-300'
                : 'bg-[#0e0e18] border-[#1e1e32] text-gray-400 hover:border-gray-600 hover:text-gray-200',
            ].join(' ')}
            title={p.blurb}
          >
            {p.label}
          </button>
        ))}
      </div>
      {active?.note && (
        <p className="text-[11px] text-amber-200/80 bg-amber-500/5 border border-amber-500/20 rounded-lg px-2.5 py-2 leading-relaxed">
          {active.id === 'ollama' ? '🖥️ ' : '🔑 '}{active.note}
        </p>
      )}
    </div>
  );
}

/** Step-by-step help for one credential group. Dismissed on Escape or backdrop. */
function HelpModal({ doc, onClose }: { doc: HelpDoc; onClose: () => void }) {
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if (e.key === 'Escape') onClose(); };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);

  return (
    <div
      className="fixed inset-0 z-[120] overflow-y-auto bg-black/70 backdrop-blur-sm"
      onClick={onClose}
      role="presentation"
    >
      <div className="min-h-full flex items-start justify-center p-4 py-12">
        <div
          className="w-full max-w-lg bg-[#13131f] border border-[#2a2a44] rounded-2xl p-6 space-y-4 shadow-2xl"
          onClick={e => e.stopPropagation()}
          role="dialog"
          aria-modal="true"
          aria-label={doc.title}
        >
          <div className="flex items-start justify-between gap-4">
            <h3 className="text-base font-mono text-gray-100">{doc.title}</h3>
            <button onClick={onClose} className={btnCls('ghost') + ' shrink-0'} autoFocus>
              Close
            </button>
          </div>

          <p className="text-xs text-gray-400 leading-relaxed">{doc.intro}</p>

          <ol className="space-y-2 text-xs text-gray-300">
            {doc.steps.map((step, i) => (
              <li key={i} className="flex gap-3">
                <span className="shrink-0 w-5 h-5 rounded-full bg-indigo-500/20 border border-indigo-500/40 text-indigo-300 text-[10px] font-mono flex items-center justify-center mt-px">
                  {i + 1}
                </span>
                <span className="leading-relaxed">{step}</span>
              </li>
            ))}
          </ol>

          {doc.warnings && doc.warnings.length > 0 && (
            <div className="bg-amber-500/5 border border-amber-500/25 rounded-xl p-3 space-y-1.5">
              {doc.warnings.map((w, i) => (
                <p key={i} className="text-[11px] text-amber-200/85 leading-relaxed">⚠️ {w}</p>
              ))}
            </div>
          )}

          {doc.link && (
            <a
              href={doc.link.href}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 text-xs font-mono text-indigo-400 hover:text-indigo-300 hover:underline"
            >
              {doc.link.label} ↗
            </a>
          )}
        </div>
      </div>
    </div>
  );
}

function CredentialGroup({
  title, blurb, creds, drafts, onDraft, testKind, onTested, help, presets,
}: {
  title: string;
  blurb: string;
  help?: HelpDoc;
  /** Show the LLM preset chooser above the fields. */
  presets?: boolean;
  creds: CredentialInfo[];
  drafts: Record<string, string>;
  onDraft: (key: string, value: string) => void;
  testKind?: keyof typeof TEST_KINDS;
  onTested?: (ok: boolean) => void;
}) {
  const [testing, setTesting] = useState(false);
  const [result, setResult] = useState<TestResult | null>(null);
  const [showHelp, setShowHelp] = useState(false);

  const runTest = async () => {
    if (!testKind) return;
    setTesting(true);
    setResult(null);
    try {
      // Send drafts for this group's keys so unsaved values are validated.
      const candidate: Record<string, string> = {};
      for (const k of TEST_KINDS[testKind].keys) {
        if (drafts[k]) candidate[k] = drafts[k];
      }
      const r = await testConnection(TEST_KINDS[testKind].kind, candidate);
      setResult(r);
      onTested?.(r.ok);
    } catch (err) {
      setResult({ ok: false, ms: 0, error: err instanceof Error ? err.message : 'test failed' });
    } finally {
      setTesting(false);
    }
  };

  return (
    <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-5 space-y-3">
      <div className="flex items-start justify-between gap-3">
        <div>
          <h3 className="text-sm font-mono text-gray-200">
            {title}
            {help && (
              <button
                onClick={() => setShowHelp(true)}
                className="ml-2 align-middle text-[11px] font-mono text-indigo-400 hover:text-indigo-300 hover:underline"
              >
                How do I get this?
              </button>
            )}
          </h3>
          <p className="text-xs text-gray-500 mt-0.5">{blurb}</p>
        </div>
        {testKind && (
          <button onClick={runTest} disabled={testing} className={btnCls('ghost') + ' shrink-0'}>
            {testing ? 'Testing…' : TEST_KINDS[testKind].label}
          </button>
        )}
      </div>

      {showHelp && help && <HelpModal doc={help} onClose={() => setShowHelp(false)} />}

      {presets && <LlmPresets onApply={vals => { for (const [k, v] of Object.entries(vals)) onDraft(k, v); }} />}

      <div className="space-y-2">
        {creds.map(c => (
          <div key={c.key}>
            <div className="flex items-center justify-between mb-1">
              <label className="text-xs font-mono text-gray-400">{c.label}</label>
              <span className={`text-[10px] font-mono ${c.set ? 'text-emerald-400' : 'text-gray-600'}`}>
                {credentialStatus(c)}
              </span>
            </div>
            {c.kind === 'bool' || c.kind === 'bool01' ? (
              <BoolCredential c={c} value={drafts[c.key]} onDraft={onDraft} />
            ) : c.multiline ? (
              // A PEM has to keep its line breaks, and a single-line <input>
              // cannot hold one — the browser strips the newlines on paste, so
              // the key arrives mangled and only fails much later, at signing.
              <>
                <textarea
                  className={`${inputCls} h-32 resize-y font-mono text-[11px] leading-snug`}
                  placeholder={c.set
                    ? '•••••••• (leave blank to keep current)'
                    : '-----BEGIN PRIVATE KEY-----\n…\n-----END PRIVATE KEY-----'}
                  value={drafts[c.key] ?? ''}
                  onChange={e => onDraft(c.key, e.target.value)}
                  autoComplete="off"
                  spellCheck={false}
                />
                <p className="text-[10px] text-gray-600 mt-1 leading-relaxed">
                  Paste the whole key including the BEGIN and END lines. Line breaks are
                  restored automatically if your clipboard drops them.
                </p>
              </>
            ) : (
              <input
                type={c.kind === 'setting' || /URL|CHAT_ID|PROVIDER|MODEL|BASE|DEMO|ENABLE_/.test(c.key) ? 'text' : 'password'}
                className={inputCls}
                placeholder={c.kind === 'setting'
                  ? (c.set ? `${c.hint} (type to change)` : 'e.g. btc,eth,sol')
                  : c.set ? '•••••••• (leave blank to keep current)' : 'Enter value'}
                value={drafts[c.key] ?? ''}
                onChange={e => onDraft(c.key, e.target.value)}
                autoComplete="off"
                spellCheck={false}
              />
            )}
          </div>
        ))}
      </div>

      {result && (
        <div className={`text-xs font-mono rounded-lg px-3 py-2 border ${
          result.ok
            ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
            : 'bg-rose-500/10 border-rose-500/30 text-rose-300'
        }`}>
          {result.ok
            ? `✓ Connection OK (${result.ms}ms)${result.details ? ' — ' + Object.entries(result.details).map(([k, v]) => `${k}: ${v}`).join(', ') : ''}`
            : `✗ ${result.error}`}
        </div>
      )}
    </div>
  );
}

// ── Raptor signal sources panel ───────────────────────────────────────────────

// Tier badges describe how much the SIGNAL matters, not whether it is currently
// configured — a "required" Raptor on a public feed needs no key at all.
const TIER_BADGE: Record<RaptorTier, string> = {
  required:    'bg-rose-500/10 border-rose-500/30 text-rose-300',
  recommended: 'bg-amber-500/10 border-amber-500/30 text-amber-300',
  optional:    'bg-sky-500/10 border-sky-500/30 text-sky-300',
};

const PERIOD_SECS: Record<'day' | 'month', number> = { day: 86_400, month: 2_592_000 };

/**
 * Poll cadence control. Separate from the credential inputs because it saves to
 * a different place: keys go to the secrets file and need a restart, whereas the
 * cadence is a live DynamicConfig knob that the raptor loops pick up on their
 * next cycle.
 *
 * The projected request count is the point of the control. An operator raising
 * the rate is spending a third-party allowance, and the consequence should be
 * visible before saving rather than discovered as a 429 hours later.
 */
function PollCadence({ raptor, schema }: { raptor: RaptorSource; schema: ConfigFieldSchema[] }) {
  const field = raptor.poll_field!;
  const { data: config, mutate } = useSWR('dynamic-config', getConfig, { revalidateOnFocus: false });
  const spec = schema.find(f => f.key === field);
  const [draft, setDraft] = useState<string>('');
  const [saving, setSaving] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  const saved = config ? Number((config as unknown as Record<string, unknown>)[field] ?? 0) : null;
  const shown = draft !== '' ? Number(draft) : saved;
  const min = spec?.min ?? 1;
  const max = spec?.max ?? 86_400;

  // Projected spend at the *displayed* value, so the warning tracks what you
  // are about to save rather than what is already saved.
  const projection = (() => {
    if (!raptor.free_quota || !shown || shown <= 0) return null;
    const { requests, period } = raptor.free_quota;
    const used = Math.round(PERIOD_SECS[period] / shown);
    return { used, requests, period, over: used > requests };
  })();

  const save = async () => {
    const n = Number(draft);
    if (!Number.isFinite(n)) return;
    const clamped = Math.min(max, Math.max(min, n));
    setSaving(true);
    setErr(null);
    try {
      await patchConfig({ [field]: clamped } as unknown as Partial<DynamicConfig>);
      await mutate();
      setDraft('');
    } catch (e) {
      setErr(e instanceof Error ? e.message : 'save failed');
    } finally {
      setSaving(false);
    }
  };

  const dirty = draft !== '' && Number(draft) !== saved;

  return (
    <div className="border-t border-[#1e1e32] pt-3 space-y-1.5">
      <div className="flex items-center justify-between gap-2">
        <label className="text-xs font-mono text-gray-400">Poll interval</label>
        <div className="flex items-center gap-1.5">
          <input
            type="number"
            min={min}
            max={max}
            step={spec?.step ?? 1}
            className={inputCls + ' w-24 text-right py-1'}
            value={draft !== '' ? draft : (saved ?? '')}
            onChange={e => setDraft(e.target.value)}
            disabled={!config}
          />
          <span className="text-[11px] font-mono text-gray-600">s</span>
          <button onClick={save} disabled={!dirty || saving} className={btnCls('primary')}>
            {saving ? '…' : 'Save'}
          </button>
        </div>
      </div>

      {projection && (
        <p className={`text-[10px] font-mono ${projection.over ? 'text-amber-400' : 'text-gray-600'}`}>
          ≈ {projection.used.toLocaleString()} requests/{projection.period}
          {projection.over
            ? ` — over the free tier's ${projection.requests.toLocaleString()}/${projection.period}; needs a paid plan`
            : ` — within the free tier's ${projection.requests.toLocaleString()}/${projection.period}`}
        </p>
      )}
      <p className="text-[10px] font-mono text-gray-700">
        Applies on the raptor&apos;s next cycle — no restart, unlike the key above.
      </p>
      {err && <p className="text-[10px] font-mono text-rose-400">{err}</p>}
    </div>
  );
}


/**
 * Free-text feed selector (sport key, region list, tour filter). Kept visually
 * distinct from the credential inputs because it is neither secret nor
 * validated: the value is handed to the provider verbatim, and DRADIS has no
 * way to tell a valid identifier from a typo. The schema description carries
 * the specific warning, which is the only guard rail these fields have.
 */
function FeedSelector({ fieldKey, schema }: { fieldKey: string; schema: ConfigFieldSchema[] }) {
  const { data: config, mutate } = useSWR('dynamic-config', getConfig, { revalidateOnFocus: false });
  const spec = schema.find(f => f.key === fieldKey);
  const [draft, setDraft] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  const saved = config ? String((config as unknown as Record<string, unknown>)[fieldKey] ?? '') : null;
  // null draft = untouched; '' is a MEANINGFUL value here (blank tour = all tours).
  const shown = draft ?? saved ?? '';
  const dirty = draft !== null && draft !== saved;

  const save = async () => {
    if (draft === null) return;
    setSaving(true);
    setErr(null);
    try {
      await patchConfig({ [fieldKey]: draft.trim() } as unknown as Partial<DynamicConfig>);
      await mutate();
      setDraft(null);
    } catch (e) {
      setErr(e instanceof Error ? e.message : 'save failed');
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="space-y-1">
      <div className="flex items-center justify-between gap-2">
        <label className="text-xs font-mono text-gray-400">{spec?.label ?? fieldKey}</label>
        <div className="flex items-center gap-1.5">
          <input
            type="text"
            className={inputCls + ' w-44 py-1'}
            value={shown}
            placeholder="(blank = no filter)"
            onChange={e => setDraft(e.target.value)}
            disabled={!config}
            autoComplete="off"
            spellCheck={false}
          />
          <button onClick={save} disabled={!dirty || saving} className={btnCls('primary')}>
            {saving ? '…' : 'Save'}
          </button>
        </div>
      </div>
      {spec?.description && (
        <p className="text-[10px] font-mono text-gray-600 leading-snug">{spec.description}</p>
      )}
      {err && <p className="text-[10px] font-mono text-rose-400">{err}</p>}
    </div>
  );
}

/**
 * A Raptor's remaining DynamicConfig knobs, collapsed by default.
 *
 * Its credential lives on this card, so its tuning belongs here too: the sports
 * ledger's five settings were briefly a separate "Sports Raptor" section further
 * down the Setup page, which meant two cards named for one Raptor and its key
 * separated from what it does. Driven by `settings_group` on the Raptor, so a
 * contributed Raptor with settings needs no change here.
 *
 * Collapsed because these are tuning, not setup: an operator getting a key working
 * should not have to scroll past a dozen advanced fields to reach the next Raptor.
 * Poll cadence and feed selectors are excluded — the card renders those itself with
 * controls that show quota arithmetic, and showing them twice would imply two
 * settings.
 */
function RaptorSettings({
  raptor, schema,
}: { raptor: RaptorSource; schema: ConfigFieldSchema[] }) {
  const [open, setOpen] = useState(false);
  const { data: config, mutate } = useSWR('dynamic-config', getConfig, { revalidateOnFocus: false });

  const patch = useCallback(async (pp: Partial<DynamicConfig>) => {
    await patchConfig(pp);
    await mutate();
  }, [mutate]);

  const shown = new Set([raptor.poll_field, ...raptor.selector_fields].filter(Boolean) as string[]);
  const fields = schema.filter(f => f.group === raptor.settings_group && !shown.has(f.key));
  if (fields.length === 0) return null;
  // A raptor's basic switches stay on the card face. The Sports Raptor's
  // "Enabled" is the one switch that decides whether a sports squadron can
  // exist at all (the seeder refuses a game the bookmaker board cannot price),
  // and it sat behind this collapsed link until 2026-10-17, when an operator
  // with the card open in front of him reported there was no such switch.
  const basic = fields.filter(f => !f.advanced);
  const advanced = fields.filter(f => f.advanced);

  return (
    <div className="border-t border-[#1e1e32] pt-3 space-y-3">
      {basic.length > 0 && (
        !config
          ? <p className="text-[11px] font-mono text-gray-600">Loading…</p>
          : basic.map(f => (
              <AdvancedRow key={f.key} field={f} config={config} onPatch={patch} disabled={false} />
            ))
      )}
      {advanced.length > 0 && (
        <>
          <button
            type="button"
            onClick={() => setOpen(o => !o)}
            className="text-[11px] font-mono text-gray-500 hover:text-gray-300 transition-colors"
          >
            {open ? '▾' : '▸'} {advanced.length} advanced setting{advanced.length === 1 ? '' : 's'}
          </button>
          {open && (
            <div className="mt-3 space-y-3">
              {!config
                ? <p className="text-[11px] font-mono text-gray-600">Loading…</p>
                : advanced.map(f => (
                    <AdvancedRow key={f.key} field={f} config={config} onPatch={patch} disabled={false} />
                  ))}
            </div>
          )}
        </>
      )}
    </div>
  );
}

function RaptorCard({
  raptor, creds, drafts, onDraft, schema,
}: {
  raptor: RaptorSource;
  creds: CredentialInfo[];
  drafts: Record<string, string>;
  onDraft: (key: string, value: string) => void;
  schema: ConfigFieldSchema[];
}) {
  const [testing, setTesting] = useState(false);
  const [result, setResult] = useState<TestResult | null>(null);

  const fields = raptor.keys
    .map(k => creds.find(c => c.key === k))
    .filter((c): c is CredentialInfo => !!c);
  // A Raptor is live when every key it needs is set. Keyless Raptors are always
  // live, which is exactly why they render without inputs.
  const configured = fields.length === 0 || fields.every(f => f.set);

  const runTest = async () => {
    if (!raptor.test_kind) return;
    setTesting(true);
    setResult(null);
    try {
      // Send unsaved drafts so a key can be validated before it is persisted.
      const candidate: Record<string, string> = {};
      for (const k of raptor.keys) {
        if (drafts[k]) candidate[k] = drafts[k];
      }
      setResult(await testConnection(raptor.test_kind, candidate));
    } catch (err) {
      setResult({ ok: false, ms: 0, error: err instanceof Error ? err.message : 'test failed' });
    } finally {
      setTesting(false);
    }
  };

  return (
    <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-5 space-y-3">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2 flex-wrap">
            <h3 className="text-sm font-mono text-gray-200">{raptor.name}</h3>
            <span className={`text-[10px] font-mono px-1.5 py-0.5 rounded border ${TIER_BADGE[raptor.tier]}`}>
              {raptor.tier}
            </span>
            <span className={`text-[10px] font-mono ${configured ? 'text-emerald-400' : 'text-gray-600'}`}>
              {configured ? '● live' : '○ idle'}
            </span>
          </div>
          <p className="text-[11px] font-mono text-gray-600 mt-0.5">{raptor.source}</p>
          <p className="text-xs text-gray-500 mt-1">{raptor.blurb}</p>
        </div>
        {raptor.test_kind && (
          <button onClick={runTest} disabled={testing} className={btnCls('ghost') + ' shrink-0'}>
            {testing ? 'Testing…' : 'Test key'}
          </button>
        )}
      </div>

      {/* Regional availability. Shown for every Raptor that has one, credentials
          or not — an operator watching a US deployment log fill with HTTP 451
          needs to know that is expected and already handled. */}
      {raptor.region_note && (
        <p className="text-[11px] text-amber-300/80 bg-amber-500/5 border border-amber-500/20 rounded-lg px-2.5 py-2 leading-relaxed">
          🌍 {raptor.region_note}
        </p>
      )}

      {fields.length === 0 ? (
        <p className="text-[11px] font-mono text-gray-600 border-t border-[#1e1e32] pt-3">
          No credentials required — public endpoint, always on.
        </p>
      ) : (
        <div className="space-y-2">
          {/* Where to generate the key. Shown above the inputs because an
              operator who lacks a key needs the link before the field. */}
          {raptor.signup_url && (
            <a
              href={raptor.signup_url}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1 text-[11px] font-mono text-indigo-400 hover:text-indigo-300 hover:underline"
            >
              Get a key at {raptor.signup_url.replace(/^https:\/\//, '')} ↗
            </a>
          )}
          {fields.map(c => (
            <div key={c.key}>
              <div className="flex items-center justify-between mb-1">
                <label className="text-xs font-mono text-gray-400">{c.label}</label>
                <span className={`text-[10px] font-mono ${c.set ? 'text-emerald-400' : 'text-gray-600'}`}>
                  {credentialStatus(c)}
                </span>
              </div>
              {c.kind === 'bool' || c.kind === 'bool01' ? (
              <BoolCredential c={c} value={drafts[c.key]} onDraft={onDraft} />
            ) : c.multiline ? (
                <textarea
                  className={`${inputCls} h-32 resize-y font-mono text-[11px] leading-snug`}
                  placeholder={c.set ? '•••••••• (leave blank to keep current)' : 'Paste the whole key'}
                  value={drafts[c.key] ?? ''}
                  onChange={e => onDraft(c.key, e.target.value)}
                  autoComplete="off"
                  spellCheck={false}
                />
              ) : (
                <input
                  type="password"
                  className={inputCls}
                  placeholder={c.set ? '•••••••• (leave blank to keep current)' : 'Enter value'}
                  value={drafts[c.key] ?? ''}
                  onChange={e => onDraft(c.key, e.target.value)}
                  autoComplete="off"
                  spellCheck={false}
                />
              )}
            </div>
          ))}
        </div>
      )}

      {raptor.selector_fields.length > 0 && (
        <div className="border-t border-[#1e1e32] pt-3 space-y-3">
          {raptor.selector_fields.map(f => (
            <FeedSelector key={f} fieldKey={f} schema={schema} />
          ))}
        </div>
      )}

      {raptor.poll_field && <PollCadence raptor={raptor} schema={schema} />}

      {raptor.settings_group && <RaptorSettings raptor={raptor} schema={schema} />}

      {result && (
        <div className={`text-xs font-mono rounded-lg px-3 py-2 border ${
          result.ok
            ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
            : 'bg-rose-500/10 border-rose-500/30 text-rose-300'
        }`}>
          {result.ok
            ? `✓ Connection OK (${result.ms}ms)${result.details ? ' — ' + Object.entries(result.details).map(([k, v]) => `${k}: ${v}`).join(', ') : ''}`
            : `✗ ${result.error}`}
        </div>
      )}
    </div>
  );
}

/**
 * Raptor signal sources — the recon layer's credentials, kept separate from the
 * venue credentials above because they fail differently: a missing venue key
 * means DRADIS cannot trade, whereas a missing Raptor key only means that one
 * Raptor idles and publishes a neutral snapshot.
 *
 * The card list comes from GET /api/setup/raptors, so contributors adding a
 * Raptor register it in `RAPTOR_SOURCES` (src/api/setup.rs) and it appears here
 * with no change to this file.
 */
function RaptorPanel({
  creds, drafts, onDraft, onAuthError,
}: {
  creds: CredentialInfo[];
  drafts: Record<string, string>;
  onDraft: (key: string, value: string) => void;
  onAuthError: () => void;
}) {
  const [raptors, setRaptors] = useState<RaptorSource[] | null>(null);
  const [error, setError] = useState<string | null>(null);
  // Shared SWR key, so N cards dedupe to one schema request.
  const { data: schema = [] } = useSWR('config-schema', getConfigSchema, { revalidateOnFocus: false });

  useEffect(() => {
    getRaptorSources()
      .then(r => setRaptors(r.raptors))
      .catch(err => {
        if (err instanceof SetupApiError && err.status === 401) onAuthError();
        else setError(err instanceof Error ? err.message : 'Failed to load Raptor sources');
      });
  }, [onAuthError]);

  return (
    <div className="space-y-3">
      <div>
        <h3 className="text-sm font-mono text-gray-200">📡 Raptor Signal Sources</h3>
        <p className="text-xs text-gray-500 mt-0.5">
          Optional recon feeds. A Raptor without its key idles and publishes a neutral
          snapshot — it never blocks trading. Badges rate the <span className="text-gray-400">signal</span>,
          not whether it is configured. Saved keys apply on engine restart.
        </p>
      </div>

      {error && (
        <div className="text-xs font-mono rounded-xl px-4 py-3 border bg-rose-500/10 border-rose-500/30 text-rose-300">
          {error}
        </div>
      )}

      {raptors ? (
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
          {raptors.map(r => (
            <RaptorCard key={r.id} raptor={r} creds={creds} drafts={drafts} onDraft={onDraft} schema={schema} />
          ))}
        </div>
      ) : !error && (
        <div className="text-center text-gray-500 font-mono text-sm py-6">Loading Raptor sources…</div>
      )}
    </div>
  );
}

// ── Raptor secrets panel ──────────────────────────────────────────────────────

/**
 * [E123] The `RAPTOR_<NAME>` secrets scripted raptors declare. One row per
 * name the saved raptors' manifests use (plus any such key already in the
 * secrets file), from GET /api/setup/credentials with `panel: 'raptor_secret'`.
 * Set or clear a value here or from the raptor's Health tab; either way it goes
 * to the managed secrets file and the raptor sends it on its next poll, no
 * restart. A new name can be added ahead of its raptor.
 */
function RaptorSecretsPanel({ creds, onChanged, onAuthError }: { creds: CredentialInfo[]; onChanged: () => void; onAuthError: () => void }) {
  const rows = creds.filter(c => c.panel === 'raptor_secret');
  const [newName, setNewName] = useState('');
  const [newValue, setNewValue] = useState('');
  const [busy, setBusy] = useState<string | null>(null);
  const [values, setValues] = useState<Record<string, string>>({});
  const [msg, setMsg] = useState<{ ok: boolean; text: string } | null>(null);
  const nameOk = /^RAPTOR_[A-Z0-9_]{1,48}$/.test(newName.trim());

  const put = async (key: string, value: string) => {
    setBusy(key); setMsg(null);
    try {
      await putCredentials({ [key]: value });
      setValues(v => ({ ...v, [key]: '' }));
      if (key === newName.trim()) { setNewName(''); setNewValue(''); }
      setMsg({ ok: true, text: value ? `${key} saved. The raptor sends it on its next poll.` : `${key} cleared.` });
      onChanged();
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) { onAuthError(); return; }
      setMsg({ ok: false, text: err instanceof Error ? err.message : 'Not saved' });
    } finally {
      setBusy(null);
    }
  };

  return (
    <div className="space-y-3">
      <div>
        <h3 className="text-sm font-mono text-gray-200">🔑 Raptor Secrets</h3>
        <p className="text-xs text-gray-500 mt-0.5">
          Keys your scripted raptors (Build a Raptor) send to their providers, named{' '}
          <span className="font-mono text-gray-400">RAPTOR_&lt;NAME&gt;</span> in each manifest. Stored in the
          managed secrets file like the venue keys, carried in backups, applied on the raptor&apos;s next
          poll. The value is never shown back and never reaches a script.
        </p>
      </div>
      {msg && (
        <div className={`text-xs font-mono rounded-xl px-4 py-2 border ${msg.ok ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300' : 'bg-rose-500/10 border-rose-500/30 text-rose-300'}`}>
          {msg.text}
        </div>
      )}
      <div className="card p-4 border border-[#1e1e32] space-y-3">
        {rows.length === 0 && (
          <p className="text-xs font-mono text-gray-500">No scripted raptor declares a secret yet. Save one on the Build a Raptor page, or add its key below ahead of time.</p>
        )}
        {rows.map(c => (
          <div key={c.key} className="space-y-1">
            <div className="flex items-center justify-between gap-2">
              <label className="text-xs font-mono text-gray-300">
                {c.key}
                {(c.raptors?.length ?? 0) === 0 && (
                  <span className="ml-2 text-[9px] font-mono uppercase border rounded px-1 text-amber-300 border-amber-500/40" title="No saved raptor names this key. It stays until you clear it, so a reinstall keeps its key.">orphaned</span>
                )}
              </label>
              <span className={`text-[10px] font-mono ${c.set ? 'text-emerald-400' : 'text-gray-600'}`}>{credentialStatus(c)}</span>
            </div>
            <p className="text-[10px] font-mono text-gray-500">
              {c.label}{(c.raptors?.length ?? 0) === 0 && c.set && c.source !== 'env' ? '; Clear removes it from the secrets file' : ''}
            </p>
            <div className="flex flex-wrap items-center gap-2">
              <input
                type="password"
                className={`${inputCls} max-w-xs`}
                placeholder={c.set ? '•••••••• (replace)' : 'Enter value'}
                value={values[c.key] ?? ''}
                disabled={busy !== null}
                onChange={e => setValues(v => ({ ...v, [c.key]: e.target.value }))}
                autoComplete="off"
                spellCheck={false}
              />
              <button className={btnCls('primary')} disabled={busy !== null || !(values[c.key] ?? '').trim()} onClick={() => put(c.key, (values[c.key] ?? '').trim())}>
                {busy === c.key ? 'Saving…' : c.set ? 'Replace' : 'Set'}
              </button>
              <button className={btnCls('ghost')} disabled={busy !== null || !c.set || c.source === 'env'} title={c.source === 'env' ? 'Set in the environment, not the managed file; clear it there.' : 'Remove the managed value'} onClick={() => put(c.key, '')}>
                Clear
              </button>
            </div>
          </div>
        ))}
        <div className="border-t border-[#1e1e32] pt-3 space-y-1">
          <label className="text-xs font-mono text-gray-400">Add a secret</label>
          <div className="flex flex-wrap items-center gap-2">
            <input
              className={`${inputCls} max-w-[16rem] font-mono`}
              placeholder="RAPTOR_MY_KEY"
              value={newName}
              disabled={busy !== null}
              onChange={e => setNewName(e.target.value.toUpperCase())}
              autoComplete="off"
              spellCheck={false}
            />
            <input
              type="password"
              className={`${inputCls} max-w-xs`}
              placeholder="value"
              value={newValue}
              disabled={busy !== null}
              onChange={e => setNewValue(e.target.value)}
              autoComplete="off"
              spellCheck={false}
            />
            <button className={btnCls('primary')} disabled={busy !== null || !nameOk || !newValue.trim()} onClick={() => put(newName.trim(), newValue.trim())}>
              {busy === newName.trim() && busy !== null ? 'Saving…' : 'Set'}
            </button>
          </div>
          {newName && !nameOk && <p className="text-[10px] font-mono text-amber-300">RAPTOR_ followed by 1-48 of A-Z, 0-9 and _.</p>}
        </div>
      </div>
    </div>
  );
}

// ── AI autonomy panel ─────────────────────────────────────────────────────────

const TIER_DEFS: { tier: 1 | 2 | 3; name: string; blurb: string }[] = [
  { tier: 1, name: 'Recommend', blurb: 'AI proposes config changes; nothing applies until you press apply. Proposals expire after 30 min.' },
  { tier: 2, name: 'Limited', blurb: 'Safe changes auto-apply: schema-clamped, delta-capped, rate-limited, never money fields. The rest queue for approval.' },
  { tier: 3, name: 'Autonomous', blurb: 'AI applies its changes directly (still schema-clamped; mode flips excluded). Circuit breaker reverts + demotes on a P&L drawdown.' },
];

// A few headline numbers per profile so the picker communicates real differences.
const PROFILE_HIGHLIGHTS: { key: string; label: string; fmt?: (v: unknown) => string }[] = [
  { key: 'time_decay_stop_loss_pct', label: 'TD stop', fmt: v => `${(parseFloat(String(v)) * 100).toFixed(1)}%` },
  { key: 'momentum_stop_loss_pct',   label: 'Momentum stop', fmt: v => `${(parseFloat(String(v)) * 100).toFixed(1)}%` },
  { key: 'maker_min_spread',         label: 'Maker min spread', fmt: v => `${(parseFloat(String(v)) * 100).toFixed(0)}¢` },
  { key: 'arbitrage_max_exposure_usdc', label: 'Arb exposure', fmt: v => `$${v}` },
];

const PROFILE_ACCENTS: Record<string, string> = {
  conservative: 'border-emerald-800/60 hover:border-emerald-500/60',
  balanced:     'border-sky-800/60 hover:border-sky-500/60',
  aggressive:   'border-amber-800/60 hover:border-amber-500/60',
};

function ProfilesPanel({ onAuthError }: { onAuthError: () => void }) {
  const [profiles, setProfiles] = useState<Record<string, ConfigProfile> | null>(null);
  const [deployed, setDeployed] = useState<string[]>([]);
  const [busy, setBusy] = useState<string | null>(null);
  const [notice, setNotice] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);
  const [confirm, confirmDialog] = useConfirm();

  useEffect(() => {
    getProfiles()
      .then(r => {
        setProfiles(r.profiles);
        setDeployed(r.deployed_squadrons ?? []);
      })
      .catch(err => {
        if (err instanceof SetupApiError && err.status === 401) onAuthError();
        else setNotice({ kind: 'err', text: err instanceof Error ? err.message : 'Failed to load profiles' });
      });
  }, [onAuthError]);

  const apply = async (name: string) => {
    const p = profiles?.[name];
    const fieldCount = p ? Object.keys(p.values).length : 0;
    // Name the blast radius: squadron rows are allowed to diverge per market, and
    // a full profile apply discards that divergence. Show it, don't describe it.
    const ok = await confirm({
      title: `Apply the ${p?.label ?? name} profile?`,
      tone: 'danger',
      confirmLabel: `Apply ${name}`,
      body: (
        <>
          <p>
            Replaces all <span className="text-gray-200 font-mono">{fieldCount}</span> runtime-tunable
            settings on the global config
            {deployed.length > 0 && <> and the {deployed.length} deployed squadron(s) below</>}.
          </p>
          {deployed.length > 0 ? (
            <>
              <ul className="font-mono text-[11px] text-gray-300 bg-[#0e0e18] border border-[#1e1e32] rounded-lg px-3 py-2 space-y-0.5">
                {deployed.map(s => <li key={s}>{s}</li>)}
              </ul>
              <p className="text-amber-400">
                Any per-squadron tuning on these will be replaced.
              </p>
            </>
          ) : (
            <p className="text-gray-500">
              No squadrons are currently deployed, so this seeds the next one deployed
              but changes nothing that is trading right now.
            </p>
          )}
          <p className="text-gray-500">
            Applies live (no restart) and is recorded in config history.
          </p>
        </>
      ),
    });
    if (!ok) return;
    setBusy(name);
    setNotice(null);
    try {
      const r = await applyProfile(name);
      const where = r.squadrons_applied.length
        ? ` across global + ${r.squadrons_applied.join(', ')}`
        : ' on the global config (no squadrons deployed)';
      if (r.squadron_errors.length) {
        setNotice({
          kind: 'err',
          text: `Applied '${r.profile}'${where}, but ${r.squadron_errors.length} squadron(s) failed and are STILL TRADING their old values: ${
            r.squadron_errors.map(e => `${e.squadron} (${e.error})`).join('; ')}`,
        });
      } else {
        setNotice({
          kind: 'ok',
          text: `Applied '${r.profile}' — ${r.fields_applied} settings live now${where} (no restart needed).`,
        });
        setDeployed(r.squadrons_applied.length ? r.squadrons_applied : deployed);
      }
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) onAuthError();
      else setNotice({ kind: 'err', text: err instanceof Error ? err.message : 'Apply failed' });
    } finally {
      setBusy(null);
    }
  };

  return (
    <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-5 space-y-4">
      <div>
        <h3 className="text-sm font-mono text-gray-200">🎛️ Risk Profile</h3>
        <p className="text-xs text-gray-500 mt-0.5">
          Replace the strategy config from a curated preset — the global config and
          every deployed squadron, so it reaches the running patrol loops. Applies
          live and is recorded in config history; individual settings can still be
          tuned afterwards in the Config view.
        </p>
        <p className="text-[11px] font-mono text-gray-600 mt-1.5">
          {deployed.length
            ? <>Will overwrite <span className="text-gray-400">{deployed.length}</span> deployed squadron(s): <span className="text-gray-400">{deployed.join(', ')}</span></>
            : 'No squadrons currently deployed — will seed the global config only.'}
        </p>
        {/* Honesty caveat. A profile has ~420 constants but only the ~160 backed
            by DynamicConfig can change at runtime; the rest are compiled in. The
            picker would otherwise imply a complete switch and deliver a partial
            one. Pre-built images bake the conservative profile, so the residue
            always errs safe. See ROADMAP "Profile switching is only 38% complete". */}
        <p className="mt-2 rounded-lg border border-amber-500/25 bg-amber-500/5 px-3 py-2 text-[11px] leading-relaxed text-amber-200/80">
          Applies the live risk parameters — sizes, stops, targets, entry limits and
          strategy toggles. Some structural values are fixed when the engine is
          built and do not change with the profile, so this shifts most of the risk
          posture rather than all of it. Pre-built images ship the conservative
          baseline, so anything not covered stays on the cautious side.
        </p>
      </div>
      {notice && (
        <div className={`text-xs font-mono rounded-lg px-3 py-2 ${notice.kind === 'ok' ? 'bg-emerald-950/50 text-emerald-300' : 'bg-red-950/50 text-red-300'}`}>
          {notice.text}
        </div>
      )}
      {profiles ? (
        <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
          {Object.entries(profiles).map(([name, p]) => (
            <div key={name} className={`border rounded-lg p-4 flex flex-col gap-2 bg-[#0e0e18] transition-colors ${PROFILE_ACCENTS[name] ?? 'border-[#1e1e32]'}`}>
              <div className="text-sm font-mono text-gray-100">
                {p.label}
                {name === 'conservative' && <span className="ml-2 text-[10px] text-emerald-400">RECOMMENDED START</span>}
              </div>
              <p className="text-xs text-gray-500 flex-1">{p.description}</p>
              <ul className="text-[11px] font-mono text-gray-400 space-y-0.5">
                {PROFILE_HIGHLIGHTS.map(h => (
                  h.key in p.values ? (
                    <li key={h.key} className="flex justify-between">
                      <span className="text-gray-600">{h.label}</span>
                      <span>{h.fmt ? h.fmt(p.values[h.key]) : String(p.values[h.key])}</span>
                    </li>
                  ) : null
                ))}
              </ul>
              <button
                className={btnCls('ghost') + ' mt-1'}
                disabled={busy !== null}
                onClick={() => apply(name)}
              >
                {busy === name ? 'Applying…' : `Apply ${p.label}`}
              </button>
            </div>
          ))}
        </div>
      ) : (
        <div className="text-xs text-gray-600 font-mono">Loading profiles…</div>
      )}
      {confirmDialog}
    </div>
  );
}

/**
 * Config groups that are global rather than per-squadron.
 *
 * The Advanced editor matches a field's `group` against a viper name, so groups
 * named for anything else were registered in the Rust schema and rendered
 * nowhere. These read the global config — the deploy endpoint reads the process
 * config, not a squadron's — so they belong here rather than on a squadron page.
 *
 * "Global" is the schema's instance-level group (the engine reconciles every
 * squadron row to the global value for its switches). `ghost_mode` lives there
 * too but has its own GHOST/LIVE control on the main page, so it is left out.
 */
const GLOBAL_CONFIG_GROUPS: { group: string; title: string; blurb: string; omit?: string[] }[] = [
  {
    group: 'External Orders',
    title: '📨 External Orders',
    blurb: 'Let your own software send orders through DRADIS, alone or next to your vipers. It is off ' +
      'until you turn it on, and it needs a key first (below). Turning it on does not turn your vipers off.',
  },
  {
    group: 'Capital Auto-Scaler',
    title: '📐 Capital Auto-Scaler',
    blurb: 'Sizes each viper by its own results in its own squadron: entries grow while the viper ' +
      'makes money on the capital it risks and shrink while it loses, between the min and max ' +
      'multiplier. Measured as return on capital (realized P&L ÷ dollars risked over the lookback), ' +
      'not win rate, which on a binary says nothing without the price paid. Nothing moves before Min ' +
      'Trades; growth stops at Max Scaled Order, the viper\'s own Max Exposure and the drawdown ' +
      'breaker; exits and Helm are never scaled. A simulating instance scales on its simulated record.',
  },
  {
    group: 'Deployment',
    title: 'Deployment',
    blurb: 'Govern which squadrons DRADIS runs and which market it picks for them, ' +
      'whether you deploy one yourself or leave it to the engine. Unlike the ' +
      'per-viper settings on a squadron page, these are instance-wide.',
  },
  {
    group: 'Global',
    title: 'Engine',
    blurb: 'Instance-wide switches the whole engine reads — every squadron sees the ' +
      'same value, so they cannot be set per squadron.',
    omit: ['ghost_mode'],
  },
  {
    group: 'Helm Instance',
    title: 'Helm',
    blurb: 'The switches for your own convictions. "Take the Helm" deploys a squadron per ' +
      'market, and every one of them follows these: Enabled is the kill switch, Live Orders ' +
      'is whether Helm may place real orders at all (off, a live instance refuses every Helm ' +
      'entry and the intent waits), Max Open Intents caps how many convictions may be open ' +
      'at once. Exposure and exit posture stay on each squadron\'s Helm card.',
  },
  {
    group: 'GBoost Training',
    title: 'GBoost Training',
    blurb: 'The in-engine pipeline that trains, validates and adopts the GBoost plan-B ' +
      'model from public BTC hourly-market history on this instance. One pipeline ' +
      'serves the BTC squadron; its plan (take-profit, stop, ask band) comes from that ' +
      'squadron\'s GBoost settings. Progress and the last decision show on the GBoost card.',
  },
  {
    group: 'Bookline Board Lane',
    title: 'Bookline Board Lane',
    blurb: 'Bookline\'s quoting rule replayed, simulated, against every pre-game market ' +
      'on the bookmaker board from the Sports Raptor\'s own snapshots, not only the one ' +
      'market the sports squadron holds. It never places a venue order. These are its ' +
      'own copies of the Bookline parameters: the Bookline card on a squadron page ' +
      'changes that squadron only. Fills resolve at snapshot cadence, so its record is ' +
      'a floor under the squadron lane\'s, not a like-for-like sample.',
  },
];

/** What the caller holds, and "Settled at…" for a market whose result the venue does not give [E148]. */
function ExternalPositions({ held, onAuthError, onChange }: { held: ExternalPosition[]; onAuthError: () => void; onChange: () => Promise<unknown> }) {
  const [open, setOpen] = useState<string | null>(null);
  const [pays, setPays] = useState('');
  const [busy, setBusy] = useState(false);
  const [note, setNote] = useState<{ ok: boolean; text: string } | null>(null);
  const id = (p: ExternalPosition) => `${p.mode}:${p.market}`;
  const valid = /^(\d+\.?\d*|\.\d+)$/.test(pays.trim()) && Number(pays) <= 1;

  const settle = async (p: ExternalPosition) => {
    setBusy(true); setNote(null);
    try {
      const { pnl } = await settleExternalPosition(p, pays.trim());
      setOpen(null);
      setNote({ ok: true, text: `Booked at $${pays.trim()} a share: ${Number(pnl) < 0 ? '-' : '+'}$${Math.abs(Number(pnl)).toFixed(2)}.` });
      await onChange();
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) { onAuthError(); return; }
      setNote({ ok: false, text: err instanceof Error ? err.message : 'That did not work' });
    } finally {
      setBusy(false);
    }
  };

  if (held.length === 0 && !note) return null;
  return (
    <div className="space-y-1 text-xs font-mono">
      {held.map(p => (
        <div key={id(p)} className="border-t border-[#1e1e32] pt-1 text-gray-300 space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <span>{p.mode === 'ghost' ? '👻 ' : ''}{p.shares} {p.outcome} @ {Number(p.avg_price).toFixed(4)}, {p.question}</span>
            {open !== id(p) && (
              <button className={btnCls('ghost')} disabled={busy} onClick={() => { setOpen(id(p)); setPays(''); setNote(null); }}>Settled at…</button>
            )}
          </div>
          {open === id(p) && (
            <div className="space-y-1">
              <p className="text-gray-500">
                DRADIS books results by itself. Use this only when the market is over and the position stays listed:
                enter what the venue paid for one {p.outcome} share.
              </p>
              <div className="flex flex-wrap items-center gap-2">
                <label className="text-gray-400">$ <input value={pays} onChange={e => setPays(e.target.value)} inputMode="decimal" placeholder="0.50"
                  aria-label="Paid per share, 0 to 1" className="w-20 bg-[#0d0d1a] border border-[#1e1e32] rounded px-2 py-1 text-gray-100" /></label>
                <button className={btnCls('primary')} disabled={busy || !valid} onClick={() => settle(p)}>
                  {valid ? `Book $${(Number(pays) * Number(p.shares)).toFixed(2)} and close` : 'Book and close'}
                </button>
                <button className={btnCls('ghost')} disabled={busy} onClick={() => setOpen(null)}>Cancel</button>
              </div>
            </div>
          )}
        </div>
      ))}
      {note && <p className={note.ok ? 'text-emerald-300' : 'text-rose-300'}>{note.text}</p>}
    </div>
  );
}

/** The caller's key and its latest orders [E148]. */
function ExternalOrdersPanel({ onAuthError }: { onAuthError: () => void }) {
  const { data, error, mutate } = useSWR(DEMO_MODE ? null : 'external-orders', getExternalOrders, { refreshInterval: 10_000 });
  const [key, setKey] = useState<string | null>(null);
  const [ask, setAsk] = useState<'replace' | 'delete' | null>(null);
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState<string | null>(null);

  const act = async (what: 'create' | 'delete') => {
    setBusy(true); setFailed(null); setAsk(null);
    try {
      if (what === 'create') setKey((await createExternalKey()).key);
      else { await deleteExternalKey(); setKey(null); }
      await Promise.all([mutate(), globalMutate('dynamic-config')]);
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) { onAuthError(); return; }
      setFailed(err instanceof Error ? err.message : 'That did not work');
    } finally {
      setBusy(false);
    }
  };

  if (DEMO_MODE) return null;
  if (!data) return <p className="text-xs font-mono text-gray-500">{error ? 'External Orders is unavailable right now.' : 'Loading…'}</p>;
  const has = data.key_created_at !== null;
  return (
    <div className="border-t border-[#1e1e32] pt-3 space-y-3">
      <div className="flex flex-wrap items-center gap-2 text-xs font-mono">
        <span className="text-gray-400">
          {has ? `Key created ${new Date(data.key_created_at!).toLocaleString()}` : 'No key yet'}
        </span>
        <button className={btnCls('primary')} disabled={busy} onClick={() => (has ? setAsk('replace') : act('create'))}>
          {has ? 'Replace key' : 'Create key'}
        </button>
        {has && <button className={btnCls('ghost')} disabled={busy} onClick={() => setAsk('delete')}>Delete key</button>}
      </div>
      {ask && (
        <div className="text-xs font-mono text-amber-300 space-y-2">
          <p>The current key stops working at once, for sells too. Your software&apos;s positions stay open, and Close Now still works on them.</p>
          <button className={btnCls('primary')} disabled={busy} onClick={() => act(ask === 'replace' ? 'create' : 'delete')}>
            {ask === 'replace' ? 'Replace it' : 'Delete it and turn off'}
          </button>{' '}
          <button className={btnCls('ghost')} disabled={busy} onClick={() => setAsk(null)}>Keep it</button>
        </div>
      )}
      {key && (
        <div className="text-xs font-mono text-emerald-300 space-y-1">
          <p>Copy this key now. It is not shown again.</p>
          <code className="block break-all bg-[#0d0d1a] border border-[#1e1e32] rounded p-2 text-gray-100">{key}</code>
        </div>
      )}
      {failed && <p className="text-xs font-mono text-rose-300">{failed}</p>}
      <p className="text-xs font-mono text-gray-500">
        ${Number(data.open_usdc).toFixed(2)} of ${Number(data.max_open_usdc).toFixed(2)} in use, {data.positions} open position{data.positions === 1 ? '' : 's'}
        {data.mode === 'ghost' ? '. DRADIS is simulating: orders are not sent to the venue.' : '.'}
      </p>
      <ExternalPositions held={data.held} onAuthError={onAuthError} onChange={() => mutate()} />
      {data.orders.length > 0 && (
        <div className="overflow-x-auto max-h-72 overflow-y-auto">
          <table className="w-full text-xs font-mono">
            <thead>
              <tr className="text-left text-gray-500">
                {['Time', 'Order', 'Market', 'Limit', 'Filled', 'Result'].map(h => <th key={h} className="py-1 pr-3 font-normal">{h}</th>)}
              </tr>
            </thead>
            <tbody>
              {data.orders.map(o => (
                <tr key={o.client_order_id} className="border-t border-[#1e1e32] text-gray-300 align-top">
                  <td className="py-1 pr-3 whitespace-nowrap text-gray-500">{new Date(o.created_at).toLocaleString()}</td>
                  <td className="py-1 pr-3 whitespace-nowrap">{o.mode === 'ghost' ? '👻 ' : ''}{o.side} {o.shares} {o.outcome}</td>
                  <td className="py-1 pr-3">{o.question}</td>
                  <td className="py-1 pr-3">{o.limit_price}</td>
                  <td className="py-1 pr-3">{o.filled && Number(o.filled) > 0 ? `${o.filled} @ ${Number(o.avg_price ?? 0).toFixed(4)}` : '—'}</td>
                  <td className="py-1" title={o.detail ?? undefined}>
                    {o.source === 'close_now' ? 'Close Now: ' : ''}{o.state}{o.reason ? ` (${o.reason})` : ''}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

/**
 * [E130] The book tape under its switch: what it has recorded since the engine
 * started and what it holds on disk against the 2 GB cap.
 */
function BookTapeLine() {
  const { data } = useSWR('status', getStatus, { refreshInterval: 30_000 });
  const t = data?.book_tape;
  if (!t) return null;
  const mb = (b: number) => (b / 1_048_576).toFixed(b < 10_485_760 ? 1 : 0);
  const capPct = (t.bytes / (2 * 1024 * 1_048_576)) * 100;
  const trouble = !!t.paused_reason || t.write_errors > 0 || t.dropped > 0;
  return (
    <div className={`pt-2 border-t border-[#1e1e32] text-[11px] font-mono ${trouble ? 'text-amber-300' : 'text-gray-400'}`}
         title="Book tape: rows recorded since the engine started, and the day files in logs/tape/ (2 GB cap).">
      Book tape: {t.enabled ? 'recording' : 'off'} · on disk {t.files} day file{t.files === 1 ? '' : 's'}, {mb(t.bytes)} MB ({capPct.toFixed(capPct < 1 ? 2 : 0)}% of 2 GB)
      {t.enabled && <> · {t.written.toLocaleString('en-US')} rows written this session · {t.markets_today} markets today</>}
      {t.dropped > 0 && <> · {t.dropped.toLocaleString('en-US')} dropped</>}
      {t.write_errors > 0 && <> · {t.write_errors} write errors</>}
      {t.paused_reason && <> · paused: {t.paused_reason}</>}
    </div>
  );
}

/**
 * [E91] What the auto-scaler sees: each viper's record per squadron scope and
 * the multiplier it earns, plus the factor last applied to a real entry.
 */
function AutoscaleTable({ enabled }: { enabled: boolean }) {
  const { data } = useSWR('autoscale', getAutoscale, { refreshInterval: 60_000 });
  if (!data) return null;
  // The ledger the scaler reads: simulated while the instance simulates.
  const rows = data.records.filter(r => r.ghost === data.ghost);
  // Matched on the full scope, so a btc row never shows an eth squadron's factor.
  const applied = (r: { strategy: string; market_class: string; underlying: string | null; ghost: boolean }) =>
    data.applied.filter(a => a.strategy === r.strategy && a.market_class === r.market_class
      && a.underlying === r.underlying && a.ghost === r.ghost);
  const pct = (v: string | null) => v === null ? '—' : `${(parseFloat(v) * 100).toFixed(1)}%`;
  return (
    <div className="pt-2 border-t border-[#1e1e32] space-y-2">
      <p className="text-[11px] text-gray-500">
        {enabled ? 'Live: entries are being sized by these multipliers.' : 'Off: shown for review, nothing is scaled.'}
        {' '}Each row is one viper in one squadron scope, over its last {data.lookback ?? '—'} closed trades
        {data.ghost ? ' (ghost ledger: the instance is in ghost mode)' : ''}.
      </p>
      {rows.length === 0 ? (
        <p className="text-[11px] text-gray-600 font-mono">No classified trades yet.</p>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-[11px] font-mono">
            <thead className="text-gray-500 text-left">
              <tr>
                <th className="py-1 pr-3">Viper</th>
                <th className="py-1 pr-3">Scope</th>
                <th className="py-1 pr-3 text-right">Trades</th>
                <th className="py-1 pr-3 text-right">P&amp;L</th>
                <th className="py-1 pr-3 text-right">Risked</th>
                <th className="py-1 pr-3 text-right">Return</th>
                <th className="py-1 pr-3 text-right">Earns</th>
                <th className="py-1 text-right">Last applied</th>
              </tr>
            </thead>
            <tbody className="text-gray-300">
              {rows.map(r => {
                const roc = r.return_on_capital === null ? null : parseFloat(r.return_on_capital);
                const below = data.min_trades !== null && r.trades < data.min_trades;
                return (
                  <tr key={`${r.strategy}|${r.market_class}|${r.underlying}|${r.ghost}`} className="border-t border-[#1e1e32]/60">
                    <td className="py-1 pr-3">{r.strategy.replace(/Strategy$/, '')}</td>
                    <td className="py-1 pr-3 text-gray-500">{r.market_class}{r.underlying ? `/${r.underlying}` : ''}</td>
                    <td className={`py-1 pr-3 text-right ${below ? 'text-gray-600' : ''}`}>{r.trades}</td>
                    <td className="py-1 pr-3 text-right">${r.pnl}</td>
                    <td className="py-1 pr-3 text-right text-gray-500">${r.risked}</td>
                    <td className={`py-1 pr-3 text-right ${roc === null ? '' : roc >= 0 ? 'text-emerald-400' : 'text-rose-400'}`}>{pct(r.return_on_capital)}</td>
                    <td className="py-1 pr-3 text-right">{below ? <span className="text-gray-600">1× (min trades)</span> : `${r.multiplier ?? '1'}×`}</td>
                    <td className="py-1 text-right text-gray-500">
                      {applied(r).map(a => `${a.squadron} ${a.factor}×`).join(', ') || '—'}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}

function GlobalConfigPanel({ onAuthError }: { onAuthError: () => void }) {
  const { data: schema } = useSWR('configSchema', getConfigSchema);
  const { data: config, mutate } = useSWR('dynamic-config', getConfig, { revalidateOnFocus: false });

  const patch = useCallback(async (p: Partial<DynamicConfig>) => {
    await patchConfig(p);
    await mutate();
  }, [mutate]);

  if (!config || !schema) return null;
  const sections = GLOBAL_CONFIG_GROUPS
    .map(g => ({ ...g, fields: schema.filter(f => f.group === g.group && !(g.omit ?? []).includes(f.key)) }))
    .filter(g => g.fields.length > 0);
  if (sections.length === 0) return null;

  return (
    <>
      {sections.map(g => (
        <div key={g.group} className="card p-4 space-y-3">
          <div>
            <h3 className="text-sm font-mono text-gray-200">{g.title}</h3>
            <p className="text-[11px] text-gray-500 mt-1 leading-relaxed">{g.blurb}</p>
          </div>
          {g.fields.map(f => (
            <AdvancedRow key={f.key} field={f} config={config} onPatch={patch} disabled={false} />
          ))}
          {g.group === 'Capital Auto-Scaler' && <AutoscaleTable enabled={config.autoscale_enabled} />}
          {g.group === 'Global' && <BookTapeLine />}
          {g.group === 'External Orders' && <ExternalOrdersPanel onAuthError={onAuthError} />}
        </div>
      ))}
    </>
  );
}

function AutonomyPanel({ onAuthError }: { onAuthError: () => void }) {
  const [state, setState] = useState<AutonomyStatus | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    try { setState(await getAutonomy()); }
    catch (err) {
      if (err instanceof SetupApiError && err.status === 401) onAuthError();
      else setError(err instanceof Error ? err.message : 'Failed to load autonomy state');
    }
  }, [onAuthError]);

  useEffect(() => { load(); }, [load]);

  const update = async (body: { tier?: number; kill_switch?: boolean; reset_breaker?: boolean }) => {
    setBusy(true);
    setError(null);
    try { setState(await putAutonomy(body)); }
    catch (err) {
      if (err instanceof SetupApiError && err.status === 401) onAuthError();
      else setError(err instanceof Error ? err.message : 'Update failed');
    }
    finally { setBusy(false); }
  };

  return (
    <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-5 space-y-4">
      <div className="flex items-start justify-between gap-3">
        <div>
          <h3 className="text-sm font-mono text-gray-200">🤖 AI Autonomy</h3>
          <p className="text-xs text-gray-500 mt-0.5">
            How much control the LLM Advisor has over live config. Changes apply immediately — no restart.
            Every AI action is logged and TTL-bound; schema bounds are enforced at every tier.
          </p>
        </div>
        {state && (
          <button
            onClick={() => update({ kill_switch: !state.kill_switch })}
            disabled={busy}
            className={btnCls(state.kill_switch ? 'primary' : 'danger') + ' shrink-0'}
            title="Hard stop: no auto-applies at any tier; proposals still queue"
          >
            {state.kill_switch ? '▶ Resume autonomy' : '⛔ Kill switch'}
          </button>
        )}
      </div>

      {!state ? (
        <p className="text-xs text-gray-600 font-mono">Loading…</p>
      ) : (
        <>
          {state.kill_switch && (
            <div className="text-xs font-mono rounded-lg px-3 py-2 bg-rose-500/10 border border-rose-500/30 text-rose-300">
              ⛔ Kill switch engaged — all AI changes queue for human approval regardless of tier.
            </div>
          )}
          {state.breaker_demoted && (
            <div className="flex items-center justify-between gap-2 text-xs font-mono rounded-lg px-3 py-2 bg-amber-500/10 border border-amber-500/30 text-amber-300">
              <span>🧯 Circuit breaker tripped — autonomy demoted to Recommend after a P&L drawdown. Review reverted changes before resetting.</span>
              <button onClick={() => update({ reset_breaker: true })} disabled={busy} className={btnCls('ghost') + ' shrink-0'}>
                Reset breaker
              </button>
            </div>
          )}
          <div className="grid grid-cols-1 sm:grid-cols-3 gap-2">
            {TIER_DEFS.map(t => {
              const active = state.tier === t.tier;
              return (
                <button
                  key={t.tier}
                  onClick={() => update({ tier: t.tier })}
                  disabled={busy || active}
                  className={[
                    'text-left rounded-lg border px-3 py-2.5 transition-colors disabled:cursor-default',
                    active
                      ? 'bg-indigo-500/15 border-indigo-500/50'
                      : 'bg-[#0d0d16] border-[#1e1e32] hover:border-gray-600',
                  ].join(' ')}
                >
                  <p className={`text-xs font-mono ${active ? 'text-indigo-300' : 'text-gray-300'}`}>
                    {t.tier} · {t.name}{active ? ' ✓' : ''}
                  </p>
                  <p className="text-[11px] text-gray-500 mt-1 leading-snug">{t.blurb}</p>
                </button>
              );
            })}
          </div>
          <p className="text-[11px] text-gray-600 font-mono">
            Guardrails: max {state.max_patches_per_hour} patch batch/h · ±{Math.round(state.max_delta_pct * 100)}% per field (tier 2)
            {' '}· breaker: ${state.breaker_drawdown_usdc.toFixed(0)} drawdown / {Math.round(state.breaker_window_secs / 3600)}h window.
            Applies in both LIVE and GHOST modes.
          </p>
        </>
      )}

      {error && (
        <div className="text-xs font-mono rounded-lg px-3 py-2 bg-rose-500/10 border border-rose-500/30 text-rose-300">
          ✗ {error}
        </div>
      )}
    </div>
  );
}

// ── Move to a new instance (E64) ──────────────────────────────────────────────

const MIGRATION_PHASES: Record<string, string> = {
  retiring: 'Retiring this instance…',
  cancelling_orders: 'Canceling resting orders…',
  snapshotting: 'Snapshotting the databases…',
  copying: 'Copying models and training data…',
  archiving: 'Writing the backup archive…',
};

function formatBytes(n: number): string {
  if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MB`;
  if (n >= 1024) return `${Math.round(n / 1024)} KB`;
  return `${n} B`;
}

function formatWhen(iso?: string | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

function describeBackup(m: MigrationManifest): string {
  return `${m.trades} trade(s), ${m.open_positions} open position(s), ${m.files.length} file(s), version ${m.app_version}, training data ${m.include_training_data ? 'included' : 'left out'}`;
}

/**
 * Moving to a new instance is how a Marketplace customer upgrades. The config
 * bundle above carries settings and credentials; this carries the ledger, the
 * strategy labels on open positions and the GBoost models, and retires the old
 * engine so two instances never trade one wallet.
 */
function MigrationPanel({ onAuthError }: { onAuthError: () => void }) {
  const [status, setStatus] = useState<MigrationStatus | null>(null);
  const [reachable, setReachable] = useState(true);
  const [includeTraining, setIncludeTraining] = useState(true);
  const [busy, setBusy] = useState(false);
  const [upload, setUpload] = useState<number | null>(null);
  const [message, setMessage] = useState<{ kind: 'ok' | 'err' | 'info'; text: string } | null>(null);
  // Set while the engine restarts after a resume or an applied restore.
  const [restartFor, setRestartFor] = useState<{ kind: 'apply' | 'resume'; at: number } | null>(null);
  const [confirm, confirmDialog] = useConfirm();

  const load = useCallback(async () => {
    try {
      setStatus(await getMigrationStatus());
      setReachable(true);
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) onAuthError();
      else setReachable(false);
    }
  }, [onAuthError]);

  useEffect(() => { load(); }, [load]);

  const st = status?.state;
  const phase = st?.backup?.phase;
  const building = !!phase && phase !== 'ready' && phase !== 'failed';

  useEffect(() => {
    if (!building && !restartFor) return;
    const id = setInterval(load, 3000);
    return () => clearInterval(id);
  }, [building, restartFor, load]);

  useEffect(() => {
    if (!restartFor || !st || !reachable) return;
    if (restartFor.kind === 'resume' && !st.retired && Date.now() - restartFor.at > 15000) {
      setRestartFor(null);
      setMessage({ kind: 'ok', text: 'This instance is trading again.' });
    } else if (restartFor.kind === 'apply' && st.restore_failed) {
      setRestartFor(null);
      setMessage({ kind: 'err', text: `The restore was not applied: ${st.restore_failed.error ?? 'see the engine log'}` });
    } else if (restartFor.kind === 'apply' && st.last_restore
               && Date.parse(st.last_restore.applied_at) >= restartFor.at - 5000) {
      setRestartFor(null);
      setMessage({ kind: 'ok', text: 'Restore applied. This instance now trades from the restored ledger.' });
    }
  }, [st, reachable, restartFor]);

  const fail = (err: unknown, fallback: string) => {
    if (err instanceof SetupApiError && err.status === 401) { onAuthError(); return; }
    setMessage({ kind: 'err', text: err instanceof Error ? err.message : fallback });
  };

  const prepare = async () => {
    // null = could not be counted; the dialog says so rather than "none".
    let openNow: number | null = status ? status.open_positions : null;
    try {
      const fresh = await getMigrationStatus();
      setStatus(fresh);
      openNow = fresh.open_positions;
    } catch { /* keep the last reading */ }
    const ok = await confirm({
      title: 'Retire this instance and back it up?',
      tone: 'danger',
      confirmLabel: 'Retire and back up',
      body: (
        <>
          <p>This instance <span className="text-amber-400">stops trading now</span>: it refuses new orders, cancels
            its resting orders and stands its squadrons down. It stays retired across restarts until you resume
            trading here.</p>
          <p>Open positions stay in the wallet, and the backup carries the ledger, so the new instance keeps their
            strategy labels and manages them once it is running from this backup.</p>
          <p className="text-amber-400">
            {openNow === 0
              ? 'This instance holds no open positions right now.'
              : openNow === null
                ? 'This instance could not count its open positions. Until the new instance is running, no stop or exit can fire on any it holds.'
                : `Until then, no stop or exit can fire on the ${openNow} open position(s) this instance holds. Retire when it holds none, or accept that risk.`}
          </p>
          <p className="text-gray-500">Restore the backup on the new instance only after this one shows as retired,
            so two engines never trade the same wallet.</p>
        </>
      ),
    });
    if (!ok) return;
    setBusy(true);
    setMessage(null);
    try {
      await prepareMigration(includeTraining);
      await load();
    } catch (err) {
      fail(err, 'Could not start the backup');
    } finally {
      setBusy(false);
    }
  };

  const download = async () => {
    const latest = st?.latest_backup;
    if (!latest) return;
    setBusy(true);
    setMessage(null);
    try {
      // A navigation, not a fetch: the browser streams the archive straight to
      // disk and shows its own download progress. A Blob held the whole archive
      // in this tab's memory first, which fails on a backup carrying the GBoost
      // models (E69). The ticket stands in for the admin session header, which a
      // navigation cannot carry; it is single-use and dies in a minute.
      // In a new tab: a download closes it again at once, and a refused ticket
      // (the engine restarted between mint and click, so the in-memory jar is
      // empty) shows its error there instead of replacing this page.
      const { ticket } = await requestArchiveTicket();
      const a = document.createElement('a');
      a.href = archiveDownloadUrl(ticket);
      a.target = '_blank';
      a.rel = 'noopener';
      a.click();
      setMessage({ kind: 'ok', text: `Download started: ${latest.archive_name} (${formatBytes(latest.archive_bytes)}). Watch your browser's downloads for it to finish; if it is interrupted, click Download again for a fresh link, since each link works once. The backup holds your credentials and full ledger, so keep it safe. Restore it on the new instance from this same panel.` });
    } catch (err) {
      fail(err, 'Download failed');
    } finally {
      setBusy(false);
    }
  };

  const resume = async () => {
    const ok = await confirm({
      title: 'Resume trading on this instance?',
      tone: 'danger',
      confirmLabel: 'Resume trading',
      body: (
        <>
          <p>The engine restarts and its squadrons come back.</p>
          <p className="text-amber-400">Do not do this if a new instance is already running from this backup: two
            engines would trade the same wallet.</p>
        </>
      ),
    });
    if (!ok) return;
    setBusy(true);
    setMessage(null);
    try {
      const r = await resumeTrading();
      setMessage({ kind: 'info', text: r.message });
      setRestartFor({ kind: 'resume', at: Date.now() });
    } catch (err) {
      fail(err, 'Could not resume trading');
    } finally {
      setBusy(false);
    }
  };

  const confirmReplace = (existingTrades: number | null) => confirm({
    title: "Replace this instance's ledger?",
    tone: 'danger',
    confirmLabel: 'Replace and restore',
    body: (
      <>
        <p>{existingTrades === null
          ? <>This instance&apos;s ledger <span className="text-amber-400">could not be counted</span>, so it may hold trades.</>
          : <>This instance already has <span className="text-amber-400">{existingTrades} trade(s)</span>.</>}
          {' '}Restoring replaces its databases and models with the backup&apos;s.</p>
        <p className="text-gray-500">The replaced files are kept on this instance under
          logs/migration/pre-restore-*.</p>
      </>
    ),
  });

  const restoreFrom = async (file: File, overwrite = false): Promise<void> => {
    // Ask before sending hundreds of megabytes, not after: the engine's 409 is
    // only the backstop for a ledger this panel had not seen yet.
    // An uncounted ledger (trades null) asks too: unknown is not empty.
    if (!overwrite && status && (status.trades === null || status.trades > 0)) {
      if (!(await confirmReplace(status.trades))) return;
      overwrite = true;
    }
    setBusy(true);
    setMessage(null);
    setUpload(0);
    try {
      await uploadMigrationArchive(file, overwrite, setUpload);
      await load();
      setMessage({ kind: 'ok', text: 'Backup verified and staged. Check the summary below, then apply it.' });
    } catch (err) {
      if (err instanceof RestoreNeedsOverwrite) {
        setUpload(null);
        setBusy(false);
        if (await confirmReplace(err.existingTrades)) await restoreFrom(file, true);
        return;
      }
      fail(err, 'Upload failed');
    } finally {
      setBusy(false);
      setUpload(null);
    }
  };

  const apply = async () => {
    const staged = st?.restore_staged;
    if (!staged) return;
    const ok = await confirm({
      title: 'Apply the restore and restart?',
      tone: 'danger',
      confirmLabel: 'Apply and restart',
      body: (
        <>
          <p>The engine restarts, replaces this instance&apos;s databases and GBoost models
            {staged.manifest.include_training_data ? ' and training data' : ''} with the backup&apos;s, and trades
            from the restored ledger.</p>
          <p className="text-gray-500">Check that the old instance shows as retired first. The backup&apos;s
            credentials are merged in; this instance keeps its own Setup password.</p>
        </>
      ),
    });
    if (!ok) return;
    setBusy(true);
    setMessage(null);
    try {
      const r = await applyStagedRestore();
      setMessage({ kind: 'info', text: r.message });
      setRestartFor({ kind: 'apply', at: Date.now() });
    } catch (err) {
      fail(err, 'Could not apply the restore');
    } finally {
      setBusy(false);
    }
  };

  const discard = async () => {
    setBusy(true);
    try {
      await discardStagedRestore();
      await load();
      setMessage(null);
    } catch (err) {
      fail(err, 'Could not discard the staged restore');
    } finally {
      setBusy(false);
    }
  };

  const latest = st?.latest_backup;
  const staged = st?.restore_staged;
  // A backup describing fewer trades than the instance currently holds predates
  // the ledger in front of the operator. Only meaningful once the engine has
  // answered, so it stays false while status is still loading.
  const staleBackup = !!latest && !!status && status.trades !== null && latest.manifest.trades < status.trades;
  const messageCls = message?.kind === 'err'
    ? 'bg-rose-500/10 border-rose-500/30 text-rose-300'
    : message?.kind === 'ok'
      ? 'bg-emerald-500/10 border-emerald-500/30 text-emerald-300'
      : 'bg-indigo-500/10 border-indigo-500/30 text-indigo-300';

  return (
    <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-4 space-y-3">
      {confirmDialog}
      <div>
        <h3 className="text-sm font-mono text-gray-200">🚚 Move to a New Instance</h3>
        <p className="text-xs text-gray-500 mt-0.5">
          Upgrading means launching a new instance. On the old instance, retire it and download a backup of its
          ledger, open positions and GBoost models. On the new instance, restore that backup here. Credentials travel
          inside the backup, so there is no separate config bundle to import.
        </p>
      </div>

      {!status ? (
        <p className="text-xs font-mono text-gray-500">{reachable ? 'Loading…' : 'Waiting for the engine…'}</p>
      ) : (
        <>
          <p className="text-xs font-mono text-gray-400">
            This instance: {status.venue} · v{status.app_version} · {status.trades === null
              ? 'ledger could not be counted'
              : <>{status.trades} trade(s) · {status.open_positions ?? '—'} open position(s)</>}
            {!reachable && ' · engine restarting…'}
          </p>
          {status.counts_error && (
            <p className="text-xs font-mono text-amber-400">Count failed: {status.counts_error}</p>
          )}

          {st?.retired && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg px-3 py-2 bg-amber-500/10 border border-amber-500/30">
              <p className="text-xs font-mono text-amber-300">
                🛬 Retired for migration since {formatWhen(st.retired.retired_at)}: this instance places no orders and
                runs no squadrons.
              </p>
              <button className={btnCls('ghost')} disabled={busy || building} onClick={resume}>Resume trading here</button>
            </div>
          )}

          <div className="space-y-2">
            <p className="text-xs font-mono text-gray-300">1. On the old instance</p>
            {building ? (
              <p className="text-xs font-mono text-indigo-300">⏳ {MIGRATION_PHASES[phase ?? ''] ?? phase}</p>
            ) : (
              <div className="flex flex-wrap items-center gap-3">
                <label className="flex items-center gap-2 text-xs text-gray-400">
                  <input
                    type="checkbox"
                    checked={includeTraining}
                    disabled={busy}
                    onChange={(e) => setIncludeTraining(e.target.checked)}
                  />
                  Include GBoost training data (larger; the new instance keeps its training schedule)
                </label>
                <button className={btnCls(st?.retired ? 'ghost' : 'danger')} disabled={busy} onClick={prepare}>
                  {st?.retired ? '↻ Rebuild backup' : '🛬 Retire and back up'}
                </button>
              </div>
            )}
            {phase === 'failed' && st?.backup?.error && (
              <p className="text-xs font-mono text-rose-300">✗ Backup failed: {st.backup.error}</p>
            )}
            {latest && !building && (
              <div className="space-y-2">
                <p className="text-xs font-mono text-gray-400">
                  📦 {latest.archive_name} · {formatBytes(latest.archive_bytes)} · made {formatWhen(latest.manifest.created_at)} ·{' '}
                  {describeBackup(latest.manifest)}
                </p>
                {/* A backup holding less than the instance does is not a backup of
                    this instance as it stands. It happens after a restore, where
                    the archive made before the restore describes a ledger that no
                    longer exists. Taking it to a new instance loses everything in
                    between, and the trade count alone reads as just another
                    detail, so say plainly what it means. */}
                {staleBackup && (
                  <p className="text-xs font-mono text-rose-300 bg-rose-500/10 border border-rose-500/30 rounded-lg px-3 py-2">
                    ⚠ This backup holds {latest.manifest.trades} trade(s), but this instance has {status.trades}. It was
                    made before the ledger you have now, so restoring it elsewhere would lose the difference. Build a
                    new backup before migrating.
                  </p>
                )}
                <button
                  className={btnCls(staleBackup ? 'ghost' : 'primary')}
                  disabled={busy}
                  onClick={download}
                >
                  {staleBackup ? '⬇ Download it anyway' : '⬇ Download backup'}
                </button>
              </div>
            )}
          </div>

          <div className="space-y-2 pt-2 border-t border-[#1e1e32]">
            <p className="text-xs font-mono text-gray-300">2. On the new instance</p>
            {st?.retired ? (
              <p className="text-xs text-gray-500">This instance is retired, so it takes no restore. Restore the backup on
                the new instance.</p>
            ) : staged ? (
              <div className="space-y-2">
                <p className="text-xs font-mono text-gray-400">
                  Staged: a {staged.manifest.venue} backup made {formatWhen(staged.manifest.created_at)} ·{' '}
                  {describeBackup(staged.manifest)}
                </p>
                <div className="flex items-center gap-2">
                  <button className={btnCls('danger')} disabled={busy} onClick={apply}>🔄 Apply and restart</button>
                  <button className={btnCls('ghost')} disabled={busy} onClick={discard}>Discard</button>
                </div>
              </div>
            ) : (
              <label className={btnCls('ghost') + ' cursor-pointer inline-block'}>
                {upload != null ? `⬆ Uploading ${Math.round(upload * 100)}%` : '⬆ Restore from backup…'}
                <input
                  type="file"
                  accept=".gz,application/gzip"
                  className="hidden"
                  disabled={busy}
                  onChange={(e) => {
                    const file = e.target.files?.[0];
                    e.target.value = '';
                    if (file) restoreFrom(file);
                  }}
                />
              </label>
            )}
            {st?.last_restore && (
              <p className="text-xs font-mono text-emerald-300">
                ✓ Restored {formatWhen(st.last_restore.applied_at)}: {st.last_restore.restored.length} item(s) from a
                v{st.last_restore.source_app_version} backup made {formatWhen(st.last_restore.source_created_at)}
                ({st.last_restore.source_trades} trade(s), {st.last_restore.source_open_positions} open position(s)).
                Replaced files are kept in {st.last_restore.backup_dir}.
              </p>
            )}
            {st?.restore_failed && (
              <p className="text-xs font-mono text-rose-300">
                ✗ The last restore failed: {st.restore_failed.error ?? 'see the engine log'}
                {st.restore_failed.replaced_files_kept_in ? ` (replaced files kept in ${st.restore_failed.replaced_files_kept_in})` : ''}
              </p>
            )}
          </div>
        </>
      )}

      {message && (
        <div className={`text-xs font-mono rounded-lg px-3 py-2 border ${messageCls}`}>{message.text}</div>
      )}
    </div>
  );
}

// ── Main page ─────────────────────────────────────────────────────────────────

// ── Sub-tabs [E90] ────────────────────────────────────────────────────────────
//
// Setup grew into one long scroll (venue, credentials, Raptors, profiles, the
// global config groups, autonomy, bundle, migration, support), so an operator
// changing one setting scrolled past all the others. Each tab is linkable as
// `#setup/<id>`; the credential drafts live in SetupPage, so they survive a tab
// switch, and a tab holding unsaved drafts shows a dot.
const SETUP_TABS = [
  { id: 'venue',       label: 'Venue',         icon: '🎯' },
  { id: 'credentials', label: 'Credentials',   icon: '🔑' },
  { id: 'signals',     label: 'Signals',       icon: '📡' },
  { id: 'risk',        label: 'Risk & Engine', icon: '🎛️' },
  { id: 'ai',          label: 'AI & Alerts',   icon: '🤖' },
  { id: 'backup',      label: 'Backup & Move', icon: '🚚' },
  { id: 'support',     label: 'Support',       icon: '🛟' },
] as const;
type SetupTab = typeof SETUP_TABS[number]['id'];
const DEFAULT_SETUP_TAB: SetupTab = 'venue';

/** The sub-tab named in `#setup/<id>`, or null when the hash names none. */
export function setupTabFromHash(hash: string): SetupTab | null {
  const [view, tab] = hash.replace(/^#/, '').split('/');
  if (view !== 'setup' || !tab) return null;
  return SETUP_TABS.some(t => t.id === tab) ? (tab as SetupTab) : null;
}

/** Credential groups shown on the AI & Alerts tab rather than Credentials. */
const isAiGroup = (keys: string[]) => keys.includes('LLM_PROVIDER') || keys.includes('TELEGRAM_BOT_TOKEN');

export default function SetupPage() {
  const [status, setStatus] = useState<SetupStatus | null>(null);
  const [creds, setCreds] = useState<CredentialInfo[] | null>(null);
  const [drafts, setDrafts] = useState<Record<string, string>>({});
  const [authed, setAuthed] = useState(false);
  // Why the login card is showing when the operator did not ask for it. A 401
  // on a Setup route means the session token is missing, expired (24h) or
  // minted by a different instance; re-showing the login with no words made
  // that look like a loop ([B41]).
  const [authNotice, setAuthNotice] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [restarting, setRestarting] = useState(false);
  const [notice, setNotice] = useState<{ kind: 'ok' | 'err' | 'info'; text: string } | null>(null);
  const [showChangePw, setShowChangePw] = useState(false);
  const [tab, setTab] = useState<SetupTab>(DEFAULT_SETUP_TAB);
  const [confirm, confirmDialog] = useConfirm();

  // Follow `#setup/<id>` on first paint and on Back/Forward.
  useEffect(() => {
    const apply = () => setTab(setupTabFromHash(window.location.hash) ?? DEFAULT_SETUP_TAB);
    apply();
    window.addEventListener('popstate', apply);
    return () => window.removeEventListener('popstate', apply);
  }, []);

  const selectTab = useCallback((t: SetupTab) => {
    setTab(t);
    const next = `#setup/${t}`;
    if (window.location.hash !== next) window.history.pushState({ view: 'setup' }, '', next);
  }, []);
  // Global SWR revalidator, used after a restart to drop every cached
  // dashboard read at once (see `restart` below).
  const { mutate: mutateAll } = useSWRConfig();

  /** Drop the session and show the login card, saying why. */
  const sessionLost = useCallback(() => {
    clearAdminToken();
    setAuthed(false);
    setAuthNotice('Your Setup session is no longer valid — sessions last 24 hours and do not carry across instances. Log in again with the Setup password.');
  }, []);

  const loadStatus = useCallback(async () => {
    try {
      const s = await getSetupStatus();
      setStatus(s);
      // Operator disabled the setup gate (DRADIS_SETUP_AUTH=off) → no login.
      // Drop any stale token so it isn't sent along needlessly.
      // No admin password yet → first-boot wizard, routes are open.
      if (s.auth_disabled) { clearAdminToken(); setAuthed(true); }
      else if (!s.admin_set) setAuthed(true);
      else if (getAdminToken()) setAuthed(true);
    } catch {
      setNotice({ kind: 'err', text: 'Cannot reach the DRADIS engine.' });
    }
  }, []);

  const loadCreds = useCallback(async () => {
    try {
      const r = await getCredentials();
      setCreds(r.credentials);
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) {
        sessionLost();
      } else {
        setNotice({ kind: 'err', text: err instanceof Error ? err.message : 'Failed to load credentials' });
      }
    }
  }, [sessionLost]);

  useEffect(() => { loadStatus(); }, [loadStatus]);
  useEffect(() => { if (authed) loadCreds(); }, [authed, loadCreds]);

  const dirty = useMemo(() => Object.values(drafts).some(v => v.trim() !== ''), [drafts]);

  // Which tabs hold unsaved credential drafts: a key in a venue group belongs to
  // Credentials, Telegram and LLM keys to AI & Alerts, anything else is a Raptor
  // key on Signals.
  const dirtyTabs = useMemo(() => {
    const out = new Set<SetupTab>();
    if (!status) return out;
    const groups = groupsForVenue(status.venue);
    for (const [k, v] of Object.entries(drafts)) {
      if (v.trim() === '') continue;
      const g = groups.find(g => g.keys.includes(k));
      out.add(!g ? 'signals' : g.onVenueTab ? 'venue' : isAiGroup(g.keys) ? 'ai' : 'credentials');
    }
    return out;
  }, [drafts, status]);

  const save = async () => {
    const payload: Record<string, string> = {};
    for (const [k, v] of Object.entries(drafts)) {
      if (v.trim() !== '') payload[k] = v.trim();
    }
    if (Object.keys(payload).length === 0) return;
    setSaving(true);
    setNotice(null);
    try {
      const r = await putCredentials(payload);
      setDrafts({});
      await loadCreds();
      await loadStatus();
      setNotice({
        kind: 'ok',
        text: `Saved ${r.changed.length} credential(s).` + (r.restart_required ? ' Restart the engine to apply.' : ''),
      });
    } catch (err) {
      if (err instanceof SetupApiError && err.status === 401) {
        sessionLost();
      } else {
        setNotice({ kind: 'err', text: err instanceof Error ? err.message : 'Save failed' });
      }
    } finally {
      setSaving(false);
    }
  };

  const restart = async () => {
    const ok = await confirm({
      title: 'Restart the DRADIS engine?',
      tone: 'danger',
      confirmLabel: 'Restart',
      body: <p>Open positions keep managing after the ~30-60s respawn.</p>,
    });
    if (!ok) return;
    setRestarting(true);
    setNotice({ kind: 'info', text: 'Engine restarting — back in ~30-60s…' });
    // The session start changes on every engine start, so "back online" means
    // a NEW session answering, not the old engine still answering: a refused
    // restart used to be swallowed here and then reported as back online ([B43]).
    const before = await getStatus().then(s => s.session_started_at).catch(() => undefined);
    try {
      await restartEngine();
    } catch (err) {
      // A dropped connection is expected: the process exits before the reply
      // flushes. An HTTP refusal (401, 4xx, 5xx) is not, and must be shown.
      if (err instanceof SetupApiError) {
        setRestarting(false);
        if (err.status === 401) { sessionLost(); return; }
        setNotice({ kind: 'err', text: `Restart refused: ${err.message}` });
        return;
      }
    }
    // Poll status until a new engine session is up. Without a baseline session
    // to compare against, only an answer AFTER the engine was seen down counts,
    // so an unreadable baseline cannot bring back the old false "back online".
    const started = Date.now();
    let sawDown = false;
    const poll = setInterval(async () => {
      try {
        await getSetupStatus();
        const now = await getStatus().then(s => s.session_started_at);
        if (before ? now === before : !sawDown) throw new Error('still the previous session');
        clearInterval(poll);
        setRestarting(false);
        setNotice({ kind: 'ok', text: 'Engine is back online.' });
        loadCreds();
        loadStatus();
        // Drop every cached dashboard read in the same breath.
        //
        // This 3s poll is the earliest and most reliable knowledge in the app
        // that a new engine is up. Without this the operator switches back to the
        // dashboard and reads pre-restart numbers — most visibly an empty wallet
        // balance, because `portfolio` polls on its own 30s interval and `config`
        // does not poll at all — until each card happens to tick. The dashboard
        // has a `session_started_at` backstop for restarts that do not originate
        // here, but that only fires when `status` next polls, up to 30s later.
        mutateAll(() => true);
      } catch (e) {
        if (!(e instanceof Error && e.message === 'still the previous session')) sawDown = true;
        if (Date.now() - started > 120_000) {
          clearInterval(poll);
          setRestarting(false);
          setNotice({ kind: 'err', text: 'No new engine session within 2 minutes: the engine did not restart, or did not come back. Check the container.' });
        }
      }
    }, 3000);
  };

  if (!status) {
    return <div className="text-center text-gray-500 font-mono text-sm py-16">Loading setup…</div>;
  }

  // First-boot: wizard forces password creation AFTER credentials are entered?
  // Simpler + safer: force password creation FIRST, then the credential forms.
  if (!status.admin_set && !status.auth_disabled) {
    return (
      <div className="space-y-6">
        <div className="bg-amber-500/10 border border-amber-500/30 rounded-xl px-4 py-3 text-xs font-mono text-amber-300">
          ⚠️ First-boot setup — no admin password configured yet. Create one to secure this instance.
        </div>
        <PasswordCard mode="create" onDone={() => { setAuthed(true); loadStatus(); }} />
      </div>
    );
  }

  if (!authed) {
    return <PasswordCard mode="login" notice={authNotice} onDone={() => { setAuthNotice(null); setAuthed(true); }} />;
  }

  const groups = groupsForVenue(status.venue);

  /** The credential groups for one tab: venue keys, or Telegram + LLM. */
  const credentialGrid = (ai: boolean) => creds ? (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
      {groups.filter(g => !g.onVenueTab && isAiGroup(g.keys) === ai).map(g => (
        <CredentialGroup
          key={g.title}
          title={g.title}
          blurb={g.blurb}
          creds={(g.keys.includes('LLM_PROVIDER')
                    // Only the fields this provider actually uses.
                    ? llmFieldsFor(drafts['LLM_PROVIDER']
                        ?? creds.find(c => c.key === 'LLM_PROVIDER')?.hint
                        ?? '')
                    : g.keys)
            .map(k => creds.find(c => c.key === k))
            .filter((c): c is CredentialInfo => !!c)}
          drafts={drafts}
          onDraft={(k, v) => setDrafts(d => ({ ...d, [k]: v }))}
          testKind={g.test}
          help={g.keys.map(k => HELP[k]).find(Boolean)}
          presets={g.keys.includes('LLM_PROVIDER')}
        />
      ))}
    </div>
  ) : (
    <div className="text-center text-gray-500 font-mono text-sm py-8">Loading credentials…</div>
  );

  return (
    // `pb-20` reserves room for the fixed status bar below, so the last control
    // on the page can still be reached and clicked while a notice is showing.
    <div className="space-y-6 pb-20">
      {!status.venue_configured && (
        <div className="bg-amber-500/10 border border-amber-500/30 rounded-xl px-4 py-3 text-xs font-mono text-amber-300">
          ⚠️ Venue credentials not configured — DRADIS cannot trade until the{' '}
          {VENUE_META[status.venue].missing} are set.
          {tab !== 'credentials' && (
            <button onClick={() => selectTab('credentials')} className="ml-2 underline hover:text-amber-200">
              Open Credentials
            </button>
          )}
        </div>
      )}

      <div className="flex items-center justify-between">
        <div>
          <h2 className="text-sm font-mono text-gray-200">⚙️ Setup</h2>
          <p className="text-xs text-gray-500 mt-0.5">
            Venue: <span className="text-gray-300">{VENUE_META[status.venue].label}</span>
            {' '}· stored in <span className="text-gray-300">data/secrets.env</span> · values are write-only
          </p>
        </div>
        <div className="flex items-center gap-2">
          {status.auth_disabled ? (
            <span className="text-[10px] font-mono text-gray-600 border border-[#1e1e32] rounded-lg px-2 py-1.5">
              admin gate off (DRADIS_SETUP_AUTH=off)
            </span>
          ) : (
            <>
              <button onClick={() => setShowChangePw(v => !v)} className={btnCls('ghost')}>
                {showChangePw ? 'Cancel' : 'Change password'}
              </button>
              <button
                onClick={() => { clearAdminToken(); setAuthNotice(null); setAuthed(false); }}
                className={btnCls('ghost')}
              >
                Log out
              </button>
            </>
          )}
        </div>
      </div>

      {showChangePw && (
        <PasswordCard mode="create" onDone={() => { setShowChangePw(false); setNotice({ kind: 'ok', text: 'Admin password updated.' }); }} />
      )}

      <nav
        role="tablist"
        aria-label="Setup sections"
        className="flex gap-1 overflow-x-auto border-b border-[#1e1e32] -mx-1 px-1"
      >
        {SETUP_TABS.map(t => (
          <button
            key={t.id}
            role="tab"
            aria-selected={tab === t.id}
            onClick={() => selectTab(t.id)}
            className={`shrink-0 whitespace-nowrap text-xs font-mono px-3 py-2 -mb-px border-b-2 transition-colors ${
              tab === t.id
                ? 'border-indigo-400 text-indigo-200'
                : 'border-transparent text-gray-500 hover:text-gray-300'
            }`}
          >
            <span aria-hidden="true" className="mr-1">{t.icon}</span>
            {t.label}
            {dirtyTabs.has(t.id) && (
              <span className="ml-1.5 inline-block w-1.5 h-1.5 rounded-full bg-amber-400 align-middle" aria-label="unsaved changes" />
            )}
          </button>
        ))}
      </nav>

      {tab === 'venue' && (
        <>
          <VenueCard
            status={status}
            onSwitched={text => { setNotice({ kind: 'ok', text }); loadStatus(); }}
          />
          <WalletApprovalsCard onAuthError={sessionLost} />
          <CollateralPoolsCard />
          {/* [E102] Plain venue settings (Coins to Trade). */}
          {creds && groups.filter(g => g.onVenueTab).map(g => (
            <CredentialGroup
              key={g.title}
              title={g.title}
              blurb={g.blurb}
              creds={g.keys.map(k => creds.find(c => c.key === k)).filter((c): c is CredentialInfo => !!c)}
              drafts={drafts}
              onDraft={(k, v) => setDrafts(d => ({ ...d, [k]: v }))}
              testKind={g.test}
              help={g.keys.map(k => HELP[k]).find(Boolean)}
              presets={false}
            />
          ))}
        </>
      )}

      {tab === 'credentials' && credentialGrid(false)}

      {tab === 'signals' && (creds ? (
        <>
          <RaptorPanel
            creds={creds}
            drafts={drafts}
            onDraft={(k, v) => setDrafts(d => ({ ...d, [k]: v }))}
            onAuthError={sessionLost}
          />
          <RaptorSecretsPanel creds={creds} onChanged={loadCreds} onAuthError={sessionLost} />
        </>
      ) : (
        <div className="text-center text-gray-500 font-mono text-sm py-8">Loading signal sources…</div>
      ))}

      {tab === 'risk' && (
        <>
          <ProfilesPanel onAuthError={sessionLost} />
          <GlobalConfigPanel onAuthError={sessionLost} />
        </>
      )}

      {tab === 'ai' && (
        <>
          {credentialGrid(true)}
          <AutonomyPanel onAuthError={sessionLost} />
        </>
      )}

      {tab === 'backup' && (
      <>
      {/* ── Config bundle export / import (instance migration) ────────────── */}
      <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-4 space-y-3">
        <div>
          <h3 className="text-sm font-mono text-gray-200">📦 Config Bundle</h3>
          <p className="text-xs text-gray-500 mt-0.5">
            Export this instance&apos;s configuration (venue and signal credentials,
            global and squadron configs) as a single bundle, and import it on another
            instance. Settings only: to move the ledger, open positions and GBoost models
            to a new instance, use Move to a New Instance below. The Setup password is not
            included; each instance keeps its own. The bundle contains secrets; store it safely.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <button
            className={btnCls('ghost')}
            onClick={async () => {
              try {
                const blob = await exportBundle();
                const url = URL.createObjectURL(blob);
                const a = document.createElement('a');
                a.href = url;
                a.download = 'dradis-config-bundle.json';
                a.click();
                URL.revokeObjectURL(url);
                setNotice({ kind: 'ok', text: 'Bundle downloaded — treat it as a secret.' });
              } catch (e) {
                setNotice({ kind: 'err', text: e instanceof Error ? e.message : 'Export failed' });
              }
            }}
          >
            ⬇ Export bundle
          </button>
          <label className={btnCls('ghost') + ' cursor-pointer'}>
            ⬆ Import bundle…
            <input
              type="file"
              accept="application/json,.json"
              className="hidden"
              onChange={async (e) => {
                const file = e.target.files?.[0];
                e.target.value = '';
                if (!file) return;
                const ok = await confirm({
                  title: 'Import this bundle?',
                  tone: 'danger',
                  confirmLabel: 'Import',
                  body: (
                    <>
                      <p>Existing credentials and configs will be <span className="text-amber-400">overwritten</span>.</p>
                      <p className="text-gray-500">The engine needs a restart afterwards for the changes to take effect.</p>
                    </>
                  ),
                });
                if (!ok) return;
                try {
                  const text = await file.text();
                  const r = await importBundle(text);
                  setNotice({
                    kind: 'ok',
                    text: `Imported ${r.secrets_imported} secret(s), global config: ${r.dynamic_config_restored ? 'yes' : 'no'}, ${r.squadron_configs_restored} squadron config(s). Nothing to save — restart the engine to apply.`,
                  });
                  loadCreds();
                  // Import changes configuration state, so refresh what reads it.
                  //
                  // `venue_configured` is computed server-side from the secrets
                  // file, which the import has just written, so it flips true
                  // the instant this call returns — before any restart. Without
                  // these two lines nothing notices: this view keeps its stale
                  // `status`, and the dashboard keeps showing "ENGINE IDLE —
                  // venue credentials not configured" over an instance that is
                  // fully configured. That banner is the first thing a customer
                  // sees after a migration, and it says their import failed when
                  // it did not.
                  loadStatus();
                  mutateAll(() => true);
                } catch (err) {
                  setNotice({ kind: 'err', text: err instanceof Error ? err.message : 'Import failed' });
                }
              }}
            />
          </label>
        </div>
      </div>

      <MigrationPanel onAuthError={sessionLost} />
      </>
      )}

      {/* ── Support policy ─────────────────────────────────────────────────── */}
      {/* Mirrors the risk gate: a customer who paid for this must be pointed at
          real support, and the community wording would be wrong — quite possibly
          rejected — on a Marketplace product. Both surfaces read the same
          `edition` so they can never disagree with each other. */}
      {tab === 'support' && (status.edition === 'marketplace' ? (
        <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-4 space-y-2">
          <h3 className="text-sm font-mono text-gray-200">🛟 Support</h3>
          <p className="text-xs text-gray-500">
            Include your instance ID and what you were doing — the form collects what is needed to
            diagnose a deployment. <span className="text-gray-400">Support will never ask for your
            wallet private key, seed phrase or API secrets.</span>
          </p>
          <div className="flex flex-wrap items-center gap-2 pt-1">
            <a href="https://dradis.live/support" target="_blank" rel="noreferrer" className={btnCls('primary')}>
              🛟 Contact support
            </a>
            <a href="mailto:support@dradis.live" className={btnCls('ghost')}>
              ✉️ support@dradis.live
            </a>
          </div>
        </div>
      ) : (
        <div className="bg-[#13131f] border border-[#1e1e32] rounded-xl p-4 space-y-2">
          <h3 className="text-sm font-mono text-gray-200">🧪 Support</h3>
          <p className="text-xs text-gray-500">
            DRADIS is community-supported — <span className="text-gray-400">individual support is not
            included</span>. For setup help, ask an AI assistant (ChatGPT, Gemini, Claude): paste the README
            and your question — they are very good at this.
          </p>
          <div className="flex flex-wrap items-center gap-2 pt-1">
            <a
              href="https://github.com/mbordash/DRADIS/issues"
              target="_blank" rel="noreferrer"
              className={btnCls('ghost')}
            >
              🐛 Report a bug (GitHub Issues)
            </a>
            <a
              href="https://github.com/mbordash/DRADIS/discussions"
              target="_blank" rel="noreferrer"
              className={btnCls('ghost')}
            >
              💡 Request a feature (Discussions)
            </a>
          </div>
        </div>
      ))}

      {/* Sticky rather than parked at the bottom of a long page. The Setup view
          scrolls well past a screen once the Raptor panel is expanded, so an
          operator editing a field near the top had to scroll to the end to save,
          then scroll back. Sticky keeps the action next to the work. */}
      <div className="sticky bottom-0 -mx-1 px-1 pb-1 pt-3 bg-gradient-to-t from-[#0a0a12] via-[#0a0a12] to-transparent">
      <div className="flex items-center justify-end gap-2 border-t border-[#1e1e32] pt-4">
        {dirty && (
          <span className="mr-auto text-[11px] font-mono text-amber-300/80">
            Unsaved changes
          </span>
        )}
        <button onClick={save} disabled={!dirty || saving} className={btnCls('primary')}>
          {saving ? 'Saving…' : 'Save changes'}
        </button>
        <button onClick={restart} disabled={restarting} className={btnCls('danger')}>
          {restarting ? 'Restarting…' : '🔄 Restart engine to apply'}
        </button>
      </div>
      </div>

      <p className="text-[11px] text-gray-600 font-mono">
        Saved credentials persist on the data volume and override container env on boot.
        Changes take effect after an engine restart (Docker respawns the container automatically).
      </p>
      {confirmDialog}

      {/* Persistent status bar.
        *
        * Fixed to the viewport rather than rendered inline near the top of the
        * page. Setup is a long form: the credential groups, the profile picker
        * and the Save / Restart buttons all sit well below the fold, so an
        * inline notice reported the result of an action the operator could not
        * see without scrolling back up. That matters most for the message they
        * most need — "Engine restarting — back in ~30-60s…" — which is emitted
        * by a button at the very bottom of the page.
        *
        * `aria-live="polite"` so a change is announced rather than only read on
        * focus, since attention is on the button that was just pressed. */}
      {notice && (
        <div
          role="status"
          aria-live="polite"
          className="fixed inset-x-0 bottom-0 z-40 px-4 pb-4 pointer-events-none"
        >
          <div
            className={`pointer-events-auto mx-auto max-w-3xl flex items-start gap-3 text-xs font-mono rounded-xl px-4 py-3 border shadow-lg backdrop-blur-sm ${
              notice.kind === 'ok'   ? 'bg-emerald-950/90 border-emerald-500/40 text-emerald-300'
              : notice.kind === 'err' ? 'bg-rose-950/90 border-rose-500/40 text-rose-300'
              :                         'bg-indigo-950/90 border-indigo-500/40 text-indigo-300'
            }`}
          >
            <span aria-hidden="true" className="mt-px">
              {notice.kind === 'ok' ? '✅' : notice.kind === 'err' ? '⚠️' : '⏳'}
            </span>
            <span className="flex-1 whitespace-pre-wrap break-words">{notice.text}</span>
            <button
              type="button"
              onClick={() => setNotice(null)}
              aria-label="Dismiss status message"
              className="shrink-0 opacity-60 hover:opacity-100 transition-opacity px-1 leading-none"
            >
              ✕
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
