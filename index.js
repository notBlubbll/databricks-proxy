// databricks-proxy/index.js — OpenCode V2 plugin: a local OpenAI-compatible
// proxy for the Databricks AI Gateway (Unity Gateway) unified MLflow API.
//
// What it does
//   - Listens on http://127.0.0.1:17341 and forwards /v1/* to each Databricks
//     workspace's /ai-gateway/mlflow/v1/* (chat/completions, responses,
//     embeddings, models, ...), so OpenCode's `databricks` provider talks to it.
//   - Owns the credentials: accounts.json holds any number of Databricks
//     accounts (a workspace host + a PAT, or a Databricks CLI profile whose
//     OAuth token is refreshed automatically). Every OpenCode session is pinned
//     to one account, new sessions prefer the active account, and a request
//     fails over to another account when a credential is rejected, a model is
//     disabled on that workspace, or the account is rate-limited.
//   - Buffers and validates SSE streams before committing them, retries
//     transient failures transparently and guarantees a finish_reason / [DONE].
//   - Records token usage per model and per account; GET /usage, /usage/series
//     and /status feed the Desktop dashboard (gui/) and the panel RPC.
//   - Exposes a small MCP endpoint (POST /mcp) so OpenCode can list models and
//     ask a Databricks model through the proxy's pool.
//   - Auto-registers the `databricks` provider in OpenCode (models from the
//     live catalog, cached, with a built-in fallback list).
//
// Standalone: `node index.js` (or `bun index.js`) starts the same server.
// CLI helpers: `node index.js --emit-provider` prints an OpenCode provider
// config; `node index.js --list-models` prints the catalog ids.
//
// Secrets never live in this file: accounts.json (git-ignored) or the
// Databricks CLI profiles hold the workspace hosts and tokens.

import { createServer, request as httpRequest } from "node:http";
import { request as httpsRequest } from "node:https";
import { execFile, spawn } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const TAG = "[databricks-proxy]";
const VERSION = "1.0.0";
const PLUGIN_DIR = path.dirname(fileURLToPath(import.meta.url));
const LISTEN_HOST = "127.0.0.1";
const PORT_DEFAULT = 17341;
const PROVIDER_ID = "databricks";
const CHAT_PACKAGE = "@opencode-ai/ai/providers/openai-compatible";
const UPSTREAM_PATH = "/ai-gateway/mlflow/v1";
const CORS_HEADERS = { "cache-control": "no-store", "access-control-allow-origin": "*" };

const MAX_RETRIES = 10;
const BACKOFF_MS = [300, 600, 1000, 2000, 3000];
const RL_BACKOFF_DEFAULT = [2000, 4000, 8000, 15000, 30000];
const RL_BUDGET_MS = Math.max(1000, Number(process.env.DATABRICKS_PROXY_RL_BUDGET_MS) || 10 * 60 * 1000);
const RL_BACKOFF = (process.env.DATABRICKS_PROXY_RL_BACKOFF_MS || "").split(",").map((s) => parseInt(s.trim(), 10)).filter((n) => n > 0);
const HARD_BACKOFF = (process.env.DATABRICKS_PROXY_BACKOFF_MS || "").split(",").map((s) => parseInt(s.trim(), 10)).filter((n) => n > 0);
const rateLimitBackoffMs = (streak) => (RL_BACKOFF.length ? RL_BACKOFF[Math.min(streak, RL_BACKOFF.length - 1)] : RL_BACKOFF_DEFAULT[Math.min(streak, RL_BACKOFF_DEFAULT.length - 1)]) || 30000;
const backoffMs = (retryCount) => (HARD_BACKOFF.length ? HARD_BACKOFF[Math.min(retryCount, HARD_BACKOFF.length - 1)] : BACKOFF_MS[Math.min(retryCount, BACKOFF_MS.length - 1)]) || 3000;
const RETRY_AFTER_CAP_MS = 60000;
const FIRST_BYTE_MS = 120000;
const IDLE_MS = 300000;
const ATTEMPT_TIMEOUT_MS = 1800000;
const KEEPALIVE_MS = 15000;
const EARLY_HEADER_MS = 20000;
const BUFFER_UNTIL_COMPLETE = !/^(0|false|off)$/i.test(process.env.DATABRICKS_PROXY_BUFFER || "1");
const LOG_MAX_BYTES = 2 * 1024 * 1024;
const DEBUG = /^(1|true|on)$/i.test(process.env.DATABRICKS_PROXY_DEBUG || "");

// Databricks trial quota end-of-life (Jan 26, 2027, 8:36:27 PM GMT+1 =
// 2027-01-26T19:36:27Z). After this instant every request to Databricks is
// blocked for ALL accounts: the proxy answers 403 trial_expired, MCP chat
// errors, and the catalog refresh stops calling upstream.
const TRIAL_END_DEFAULT = "2027-01-26T20:36:27+01:00";
const TRIAL_END_MS = (() => {
  const raw = String(process.env.DATABRICKS_PROXY_TRIAL_END || "").trim();
  if (/^(off|never|none)$/i.test(raw)) return Infinity;
  const t = raw ? Date.parse(raw) : Date.parse(TRIAL_END_DEFAULT);
  return Number.isFinite(t) ? t : Date.parse(TRIAL_END_DEFAULT);
})();
function trialEnded(now = Date.now()) { return now >= TRIAL_END_MS; }
function trialEndIso() { return Number.isFinite(TRIAL_END_MS) ? new Date(TRIAL_END_MS).toISOString() : null; }

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const DEBUG_LOOP = DEBUG;

const LOG_FILE = process.env.DATABRICKS_PROXY_LOG_FILE || path.join(PLUGIN_DIR, ".databricks-proxy.log");
let logWrites = 0;
let quietLogs = false;
const CLI_EMIT = process.argv.includes("--emit-provider") || process.argv.includes("--list-models") || process.argv.includes("--probe-models");
function log(msg) {
  const line = `${new Date().toISOString()} ${msg}`;
  if (!quietLogs && !CLI_EMIT) try { console.log(`${TAG} ${msg}`); } catch {}
  try {
    if ((logWrites++ & 63) === 0) {
      try { if (fs.statSync(LOG_FILE).size > LOG_MAX_BYTES) fs.truncateSync(LOG_FILE, 0); } catch {}
    }
    fs.appendFileSync(LOG_FILE, line + "\n");
  } catch {}
}
function dbg(msg) { if (DEBUG_LOOP) log(`dbg ${msg}`); }

function replaceArray(arr, next) { arr.length = 0; arr.push(...next); return arr; }
function maskKey(k) { const s = String(k || ""); return s.length <= 4 ? "…" : "…" + s.slice(-4); }
function snippet(s, n = 220) {
  const one = String(s ?? "").replace(/\s+/g, " ");
  return one.length > n ? one.slice(0, n) + "…" : one;
}
function safeParseJson(text) { try { return JSON.parse(text); } catch { return null; } }
function atomicWriteFile(file, data) {
  const tmp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(tmp, data, "utf8");
  try { fs.chmodSync(tmp, 0o600); } catch {}
  fs.renameSync(tmp, file);
}
function ensureDirFor(file) { try { fs.mkdirSync(path.dirname(file), { recursive: true }); } catch {} }

// ===========================================================================
// ---- global state (survives plugin hot reloads) ----------------------------
// OpenCode re-imports a plugin module on every file save while the HTTP
// listener keeps running from the first instance. Every mutable object lives in
// a globalThis slot and arrays are mutated in place so reloads never reset it.
// ===========================================================================
const proxyState = (globalThis.__databricksProxyState ||= { active: 0, streams: new Map(), streamSeq: 0, reqSeq: 0, updated: 0 });
const recentErrors = (globalThis.__databricksRecentErrors ||= []);
const MAX_RECENT_ERRORS = 20;
function recordError(kind, detail, opts = {}) {
  const rec = {
    at: Date.now(),
    kind: String(kind || "error"),
    status: Number.isFinite(opts.status) ? opts.status : null,
    model: opts.model || null,
    sessionId: opts.sessionId || null,
    account: opts.account || null,
    attempt: Number.isFinite(opts.attempt) ? opts.attempt : null,
    reqId: opts.reqId || null,
    detail: String(detail || "").slice(0, 300),
  };
  recentErrors.unshift(rec);
  if (recentErrors.length > MAX_RECENT_ERRORS) recentErrors.length = MAX_RECENT_ERRORS;
  return rec;
}

// ===========================================================================
// ---- accounts (multi-account pool) -----------------------------------------
// An account is a Databricks workspace login:
//   { name, host, token?, profile?, orgId? }
//   - token: a personal access token (dapi...) kept in accounts.json
//   - profile: a Databricks CLI profile name; its OAuth token is fetched (and
//     refreshed) with `databricks auth token -p <profile>` and cached until
//     shortly before expiry.
// accounts.json (next to this file, git-ignored) also stores the active
// account, session pins and defaultHost. Valid Databricks CLI profiles are
// imported automatically (like existing CLI logins), so a fresh install with a
// `databricks auth login` already works with zero configuration.
// ===========================================================================
const ACCOUNTS_FILE = process.env.DATABRICKS_PROXY_ACCOUNTS_FILE || path.join(PLUGIN_DIR, "accounts.json");
const MAX_ACCOUNTS = 16;
const SESSION_LIVE_MS = 30 * 60 * 1000;
const SESSION_PIN_TTL_MS = 14 * 24 * 60 * 60 * 1000;
const accounts = (globalThis.__databricksAccounts ||= []);
const sessionPins = (globalThis.__databricksSessionPins ||= new Map());
const sessionActivity = (globalThis.__databricksSessionActivity ||= new Map());
const store = (globalThis.__databricksStore ||= { active: null, defaultHost: "", ignoredProfiles: [], loaded: false, cliAt: 0, cliBusy: null });

function slugify(s) {
  const out = String(s || "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "");
  return out || "acc";
}
function uniqueAccountId(base, exceptId) {
  let id = slugify(base);
  let n = 2;
  while (accounts.some((a) => a.id === id && a.id !== exceptId)) id = `${slugify(base)}-${n++}`;
  return id;
}
function normalizeAccountEntry(e) {
  if (typeof e === "string") return { name: "", host: "", token: e.trim(), profile: "", orgId: "" };
  if (!e || typeof e !== "object") return null;
  const host = String(e.host || e.workspace || e.url || "").trim().replace(/\/+$/, "");
  const token = String(e.token || e.pat || e.apiKey || "").trim();
  const profile = String(e.profile || "").trim();
  const name = String(e.name || e.label || e.title || profile || (host ? host.replace(/^https?:\/\//, "").split(".")[0] : "") || "").trim();
  const orgId = String(e.orgId || e.org_id || e.workspaceId || e.workspace_id || "").trim();
  return { name, host, token, profile, orgId };
}
function makeAccount(entry, source) {
  const e = normalizeAccountEntry(entry);
  if (!e) return null;
  if (!e.host && !e.profile) return null;
  const acc = {
    id: uniqueAccountId(e.name || e.profile || e.host),
    name: e.name || e.profile || e.host,
    host: e.host,
    token: e.token,
    profile: e.profile,
    orgId: e.orgId,
    source,
    _token: "",
    _tokenExp: 0,
    _needsLogin: false,
    _needsLoginReason: "",
    _cooldownUntil: 0,
    _cooldownReason: "",
    _modelAccess: {},
    _lastUsed: 0,
  };
  return acc;
}

function loadAccounts() {
  replaceArray(accounts, []);
  store.active = null;
  store.defaultHost = process.env.DATABRICKS_PROXY_DEFAULT_HOST || "";
  store.ignoredProfiles = [];
  sessionPins.clear();
  sessionActivity.clear();
  let j = null;
  try { j = JSON.parse(fs.readFileSync(ACCOUNTS_FILE, "utf8").replace(/^\uFEFF/, "")); } catch {}
  if (j && typeof j === "object") {
    if (j.defaultHost) store.defaultHost = String(j.defaultHost).trim().replace(/\/+$/, "");
    if (Array.isArray(j.ignoredProfiles)) store.ignoredProfiles = j.ignoredProfiles.map(String);
    if (Array.isArray(j.accounts)) {
      for (const raw of j.accounts) {
        if (accounts.length >= MAX_ACCOUNTS) break;
        const acc = makeAccount(raw, "file");
        if (acc) accounts.push(acc);
      }
    }
    if (j.pins && typeof j.pins === "object") {
      for (const [sid, accId] of Object.entries(j.pins)) {
        if (typeof sid === "string" && typeof accId === "string" && accId) sessionPins.set(sid, accId);
      }
    }
    if (j.seen && typeof j.seen === "object") {
      for (const [sid, ts] of Object.entries(j.seen)) {
        if (Number.isFinite(ts)) sessionActivity.set(sid, { last: ts, active: 0, requests: 0, model: null, account: null });
      }
    }
  }
  // Environment fallback account (single account when no store is configured).
  const envHost = String(process.env.DATABRICKS_HOST || "").trim().replace(/\/+$/, "");
  const envToken = String(process.env.DATABRICKS_TOKEN || "").trim();
  const envProfile = String(process.env.DATABRICKS_PROXY_PROFILE || "").trim();
  if (envHost && (envToken || envProfile) && !accounts.some((a) => a.host === envHost && (a.token === envToken || (envProfile && a.profile === envProfile)))) {
    const acc = makeAccount({ name: "env", host: envHost, token: envToken, profile: envProfile, orgId: process.env.DATABRICKS_PROXY_ORG_ID || "" }, "env");
    if (acc) accounts.push(acc);
  }
  // Prune pins for accounts that no longer exist and expired pins.
  const now = Date.now();
  for (const [sid, accId] of [...sessionPins]) {
    const a = sessionActivity.get(sid);
    if (!accounts.some((x) => x.id === accId)) sessionPins.delete(sid);
    else if (a && now - a.last > SESSION_PIN_TTL_MS) { sessionPins.delete(sid); sessionActivity.delete(sid); }
  }
  if (j && typeof j.active === "string" && accounts.some((a) => a.id === j.active)) store.active = j.active;
  if (!store.active && accounts.length) store.active = accounts[0].id;
  store.loaded = true;
  if (accounts.length) log(`accounts: ${accounts.length} loaded (${accounts.map((a) => a.id).join(", ")})`);
}

let accountsSaveTimer = null;
function saveAccounts() {
  try {
    const pins = {};
    const seen = {};
    for (const [sid, accId] of sessionPins) {
      pins[sid] = accId;
      const a = sessionActivity.get(sid);
      if (a && a.last) seen[sid] = a.last;
    }
    const fileAccounts = accounts.filter((a) => a.source === "file").map((a) => {
      const out = { name: a.name, host: a.host };
      if (a.token) out.token = a.token;
      if (a.profile) out.profile = a.profile;
      if (a.orgId) out.orgId = a.orgId;
      return out;
    });
    const payload = { accounts: fileAccounts, active: store.active || null, defaultHost: store.defaultHost || "", pins, seen, ignoredProfiles: store.ignoredProfiles };
    ensureDirFor(ACCOUNTS_FILE);
    atomicWriteFile(ACCOUNTS_FILE, JSON.stringify(payload, null, 2) + "\n");
  } catch (e) {
    log(`could not save accounts: ${e?.message || e}`);
  }
}
function saveAccountsSoon() {
  if (accountsSaveTimer) return;
  accountsSaveTimer = setTimeout(() => { accountsSaveTimer = null; saveAccounts(); }, 30000);
  try { accountsSaveTimer.unref?.(); } catch {}
}

function touchSession(sid, accountId, model) {
  const a = sessionActivity.get(sid) || { last: 0, active: 0, requests: 0, model: null, account: null };
  a.last = Date.now();
  a.requests++;
  if (model) a.model = model;
  if (accountId) a.account = accountId;
  sessionActivity.set(sid, a);
  saveAccountsSoon();
  return a;
}
function liveSessionCounts() {
  const counts = new Map();
  const now = Date.now();
  for (const [sid, accId] of sessionPins) {
    const a = sessionActivity.get(sid);
    if (!a || now - a.last > SESSION_LIVE_MS) continue;
    counts.set(accId, (counts.get(accId) || 0) + 1);
  }
  return counts;
}
function accountEligible(acc, model, now = Date.now()) {
  if (!acc) return false;
  if (acc._cooldownUntil && acc._cooldownUntil > now) return false;
  if (model && acc._modelAccess && acc._modelAccess[model] === "disabled") return false;
  return true;
}
function todayRequests(accountId) {
  const d = new Date();
  const since = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  let n = 0;
  for (const r of usage.records) if (r.t >= since && (r.a || "") === accountId) n += r.n || 1;
  return n;
}
function pickNextAccount(sessionId, model, tried, current, { ignoreModelAccess = false } = {}) {
  const now = Date.now();
  const excluded = new Set(tried);
  if (current) excluded.add(current.id);
  const eligible = accounts.filter((a) => !excluded.has(a.id)
    && !(a._cooldownUntil && a._cooldownUntil > now)
    && (ignoreModelAccess || !model || !a._modelAccess || a._modelAccess[model] !== "disabled"));
  if (!eligible.length) return null;
  const counts = liveSessionCounts();
  eligible.sort((x, y) => (counts.get(x.id) || 0) - (counts.get(y.id) || 0)
    || todayRequests(x.id) - todayRequests(y.id)
    || (x._lastUsed || 0) - (y._lastUsed || 0));
  return eligible[0];
}
function selectAccount(sessionId, model, excluded = new Set()) {
  const now = Date.now();
  const pinnedId = sessionId ? sessionPins.get(sessionId) : null;
  const pinned = pinnedId ? accounts.find((a) => a.id === pinnedId) : null;
  if (pinned && !excluded.has(pinned.id) && accountEligible(pinned, model, now)) return pinned;
  const active = store.active ? accounts.find((a) => a.id === store.active) : null;
  if (active && !excluded.has(active.id) && accountEligible(active, model, now)) return active;
  const best = pickNextAccount(sessionId, model, excluded, null);
  if (best) return best;
  // All accounts are cooling or the model is known-disabled everywhere: still
  // try one so the caller gets the real upstream answer instead of a local error.
  return accounts.find((a) => !excluded.has(a.id) && (!model || a._modelAccess[model] !== "disabled"))
    || accounts.find((a) => !excluded.has(a.id))
    || null;
}
function pinSession(sessionId, accountId) {
  if (!sessionId || !accountId) return;
  const prev = sessionPins.get(sessionId);
  if (prev === accountId) return;
  sessionPins.set(sessionId, accountId);
  saveAccountsSoon();
}
function markCooldown(acc, ms, reason) {
  if (!acc) return;
  acc._cooldownUntil = Date.now() + Math.max(1000, ms);
  acc._cooldownReason = String(reason || "rate limited");
  log(`account ${acc.id} cooling until ${new Date(acc._cooldownUntil).toISOString()} (${acc._cooldownReason})`);
}
function markModelAccess(acc, model, status) {
  if (!acc || !model) return;
  acc._modelAccess = acc._modelAccess || {};
  acc._modelAccess[model] = status;
}
function invalidateToken(acc) {
  if (!acc) return;
  acc._token = "";
  acc._tokenExp = 0;
}

// ---- Databricks CLI bridge -------------------------------------------------
const CLI_FAKE = process.env.DATABRICKS_PROXY_FAKE_CLI || "";
const CLI_BIN = process.env.DATABRICKS_PROXY_CLI || "databricks";
function cliJson(args, timeoutMs = 20000) {
  return new Promise((resolve, reject) => {
    if (CLI_FAKE) {
      try {
        const fake = JSON.parse(CLI_FAKE);
        let key = args.join(" ");
        if (args[0] === "auth" && args[1] === "profiles") key = "profiles";
        else if (args[0] === "auth" && args[1] === "token") key = `token:${args[args.indexOf("-p") + 1] || ""}`;
        if (fake[key] === undefined) return reject(new Error(`fake CLI has no entry for ${key}`));
        const v = fake[key];
        return resolve(typeof v === "string" ? JSON.parse(v) : v);
      } catch (e) { return reject(e); }
    }
    execFile(CLI_BIN, args, { timeout: timeoutMs, windowsHide: true, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) return reject(new Error(snippet(stderr || err.message || String(err), 200)));
      const j = safeParseJson(String(stdout || "").trim());
      if (!j) return reject(new Error(`databricks CLI returned no JSON for ${args.join(" ")}`));
      resolve(j);
    });
  });
}
async function resolveAccountToken(acc, { force = false } = {}) {
  if (!acc) throw new Error("no account");
  if (acc.token) return acc.token;
  if (!acc.profile) throw new Error(`account ${acc.id} has no token or CLI profile`);
  if (!force && acc._token && acc._tokenExp - Date.now() > 120000) return acc._token;
  const j = await cliJson(["auth", "token", "-p", acc.profile, "-o", "json"]);
  const tok = String(j.access_token || "");
  if (!tok) throw new Error(`databricks auth token -p ${acc.profile} returned no access_token`);
  acc._token = tok;
  acc._tokenExp = Date.parse(j.expiry || "") || (Date.now() + (Number(j.expires_in) || 3600) * 1000);
  acc._needsLogin = false;
  acc._needsLoginReason = "";
  return tok;
}
async function refreshCliProfiles({ force = false } = {}) {
  if (!force && Date.now() - (store.cliAt || 0) < 30000) return accounts;
  if (store.cliBusy) return store.cliBusy;
  store.cliBusy = (async () => {
    try {
      const j = await cliJson(["auth", "profiles", "-o", "json"], 15000);
      const list = Array.isArray(j?.profiles) ? j.profiles : [];
      let added = 0;
      for (const p of list) {
        if (!p || p.valid === false || !p.name || !p.host) continue;
        const name = String(p.name);
        if (store.ignoredProfiles.includes(name)) continue;
        const existing = accounts.find((a) => a.profile === name || (a.host === String(p.host).replace(/\/+$/, "") && a.source === "cli-profile"));
        if (existing) {
          if (!existing.host) existing.host = String(p.host).replace(/\/+$/, "");
          if (!existing.orgId && p.workspace_id) existing.orgId = String(p.workspace_id);
          continue;
        }
        if (accounts.length >= MAX_ACCOUNTS) break;
        const acc = makeAccount({ name, host: String(p.host).replace(/\/+$/, ""), profile: name, orgId: p.workspace_id || "" }, "cli-profile");
        if (acc) { accounts.push(acc); added++; }
      }
      if (!store.active && accounts.length) store.active = accounts[0].id;
      store.cliAt = Date.now();
      if (added) log(`CLI profiles: imported ${added} account(s) (${accounts.filter((a) => a.source === "cli-profile").map((a) => a.id).join(", ")})`);
      return accounts;
    } catch (e) {
      store.cliAt = Date.now();
      dbg(`CLI profiles unavailable: ${e?.message || e}`);
      return accounts;
    } finally {
      store.cliBusy = null;
    }
  })();
  return store.cliBusy;
}

// ---- account management ----------------------------------------------------
function accountSummary(acc, index) {
  const now = Date.now();
  const counts = liveSessionCounts();
  const d = new Date();
  const today = windowStats(null, Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()), acc.id);
  const access = acc._modelAccess || {};
  const disabled = Object.values(access).filter((v) => v === "disabled").length;
  const ok = Object.values(access).filter((v) => v === "ok").length;
  const hostLabel = String(acc.host || "").replace(/^https?:\/\//, "").replace(/\/.*$/, "");
  return {
    id: acc.id,
    ordinal: (index ?? accounts.indexOf(acc)) + 1,
    label: acc.name,
    name: acc.name,
    host: acc.host || "",
    hostLabel,
    orgId: acc.orgId || "",
    kind: acc.token ? "pat" : acc.profile ? "cli" : "unknown",
    source: acc.source,
    hint: maskKey(acc.token || acc.profile || ""),
    active: store.active === acc.id,
    cooling: !!(acc._cooldownUntil && acc._cooldownUntil > now),
    cooldownUntil: acc._cooldownUntil || 0,
    cooldownReason: acc._cooldownReason || "",
    liveSessions: counts.get(acc.id) || 0,
    needsLogin: !!acc._needsLogin,
    needsLoginReason: acc._needsLoginReason || "",
    modelsOk: ok,
    modelsDisabled: disabled,
    today: {
      requests: today.requests,
      input: today.input,
      output: today.output,
      tokens: today.input + today.output,
      cost: today.cost,
    },
  };
}
function accountsReport() {
  return accounts.map((a, i) => accountSummary(a, i));
}
function setActiveAccount(id) {
  const acc = accounts.find((a) => a.id === id);
  if (!acc) return { ok: false, message: `No account "${id}"` };
  store.active = acc.id;
  // Move live sessions to the newly active account (codex-proxy behaviour).
  const now = Date.now();
  for (const [sid, a] of sessionActivity) {
    if (now - a.last <= SESSION_LIVE_MS) sessionPins.set(sid, acc.id);
  }
  saveAccounts();
  log(`active account: ${acc.id}`);
  return { ok: true, message: `Active account set to ${acc.id}`, active: acc.id };
}
function rotateActiveAccount() {
  if (accounts.length < 2) return { ok: false, message: "Only one account is configured" };
  const now = Date.now();
  const idx = accounts.findIndex((a) => a.id === store.active);
  for (let step = 1; step <= accounts.length; step++) {
    const cand = accounts[(idx + step + accounts.length) % accounts.length];
    if (cand && accountEligible(cand, null, now)) return setActiveAccount(cand.id);
  }
  return { ok: false, message: "No eligible account to switch to" };
}
function addAccountEntry(entry) {
  const acc = makeAccount(entry, "file");
  if (!acc) return { ok: false, message: "An account needs a host and a token, or a CLI profile name" };
  if (accounts.length >= MAX_ACCOUNTS) return { ok: false, message: `At most ${MAX_ACCOUNTS} accounts` };
  const dup = accounts.find((a) => a.id === acc.id || (acc.host && a.host === acc.host && ((acc.token && a.token === acc.token) || (acc.profile && a.profile === acc.profile))));
  if (dup) {
    dup.name = acc.name;
    if (acc.host) dup.host = acc.host;
    if (acc.token) dup.token = acc.token;
    if (acc.profile) dup.profile = acc.profile;
    if (acc.orgId) dup.orgId = acc.orgId;
    dup._needsLogin = false;
    dup._needsLoginReason = "";
    invalidateToken(dup);
    saveAccounts();
    return { ok: true, message: `Updated account ${dup.id}`, account: accountSummary(dup) };
  }
  accounts.push(acc);
  if (!store.active) store.active = acc.id;
  saveAccounts();
  log(`account added: ${acc.id} (${acc.host || acc.profile})`);
  return { ok: true, message: `Account ${acc.id} added`, account: accountSummary(acc) };
}
function removeAccount(idOrSlot) {
  let idx = -1;
  if (typeof idOrSlot === "number" && Number.isInteger(idOrSlot)) idx = idOrSlot - 1;
  else if (/^\d+$/.test(String(idOrSlot)) && !accounts.some((a) => a.id === idOrSlot)) idx = Number(idOrSlot) - 1;
  else idx = accounts.findIndex((a) => a.id === idOrSlot || a.name === idOrSlot);
  if (idx < 0 || idx >= accounts.length) return { ok: false, message: `No account "${idOrSlot}"` };
  const [removed] = accounts.splice(idx, 1);
  for (const [sid, accId] of [...sessionPins]) if (accId === removed.id) sessionPins.delete(sid);
  if (removed.source === "cli-profile" && removed.profile && !store.ignoredProfiles.includes(removed.profile)) store.ignoredProfiles.push(removed.profile);
  if (store.active === removed.id) store.active = accounts.length ? accounts[0].id : null;
  saveAccounts();
  log(`account removed: ${removed.id}`);
  return { ok: true, message: `Account ${removed.id} removed`, removed: removed.id, active: store.active };
}
function startCliLogin(input = {}) {
  const host = String(input.host || process.env.DATABRICKS_PROXY_DEFAULT_HOST || store.defaultHost || "").trim().replace(/\/+$/, "");
  if (!host) return { ok: false, message: "No workspace host configured. Set defaultHost in accounts.json (or DATABRICKS_PROXY_DEFAULT_HOST) or pass {\"login\":{\"host\":\"https://<workspace>\"}}." };
  const profile = String(input.profile || input.name || `dbx-${Date.now().toString(36)}`).trim();
  if (accounts.some((a) => a.profile === profile)) return { ok: false, message: `Profile ${profile} is already an account` };
  try {
    const child = spawn(CLI_BIN, ["auth", "login", "--host", host, "-p", profile, "--timeout", "10m"], { stdio: "ignore", windowsHide: false });
    child.on("exit", (code) => {
      if (code === 0) {
        log(`CLI login finished for profile ${profile}`);
        refreshCliProfiles({ force: true }).catch(() => {});
      } else log(`CLI login for ${profile} exited with ${code}`);
    });
    child.on("error", (e) => log(`CLI login failed to start: ${e?.message || e}`));
    log(`CLI login started for ${host} (profile ${profile})`);
    return { ok: true, message: `Browser sign-in started for ${host} (profile ${profile}). Finish it in the browser, then refresh.`, profile };
  } catch (e) {
    return { ok: false, message: `Could not start the Databricks CLI: ${e?.message || e}` };
  }
}

loadAccounts();

// ===========================================================================
// ---- usage accounting ------------------------------------------------------
// Every completed request appends one compact record to a JSONL file and to an
// in-memory ring, so GET /usage reports 24u / 24h / 7d / 30d / all-time
// windows, per model and per account. Records are pruned at 30 days; lifetime
// totals live in the JSON snapshot. Records: { t, m: model, a: account id,
// i: input, o: output, r: reasoning, c: cached, gm, ttft, sr, ms, est?, usd? }.
// ===========================================================================
const USAGE_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
const USAGE_FILE = process.env.DATABRICKS_PROXY_USAGE_FILE || path.join(PLUGIN_DIR, ".databricks-usage.json");
const USAGE_LOG = process.env.DATABRICKS_PROXY_USAGE_LOG || USAGE_FILE.replace(/\.json$/i, ".jsonl");
const USAGE_LOG_MAX_BYTES = 5 * 1024 * 1024;
const usage = (globalThis.__databricksUsage ||= { since: Date.now(), records: [], lifetime: {}, loaded: false });

// USD per 1M tokens, derived from Databricks' pay-per-token DBU table at
// $0.07/DBU (open models) and list prices for the proprietary models. These
// are estimates: override with
// DATABRICKS_PROXY_PRICING="model=in/out/cached,..." (model without the
// system.ai. prefix).
const PRICING_DEFAULT = {
  "gpt-oss-120b": { in: 0.15, out: 0.60, cached: 0 },
  "gpt-oss-20b": { in: 0.07, out: 0.30, cached: 0 },
  "llama-4-maverick": { in: 0.50, out: 1.50, cached: 0 },
  "qwen35-122b-a10b": { in: 0.22, out: 2.20, cached: 0 },
  "qwen3-next-80b-a3b-instruct": { in: 0.15, out: 1.20, cached: 0 },
  "gemma-3-12b": { in: 0.15, out: 0.50, cached: 0 },
  "meta-llama-3-3-70b-instruct": { in: 0.72, out: 0.72, cached: 0 },
  "meta-llama-3-1-8b-instruct": { in: 0.15, out: 0.60, cached: 0 },
  "amazon-ergo-1-0": { in: 0.50, out: 1.50, cached: 0 },
  "deepseek-v4-1-flash-1214": { in: 0.25, out: 1.00, cached: 0.005 },
  "deepseek-v4-1-flash-1214-fast": { in: 0.50, out: 2.00, cached: 0.01 },
  "deepseek-v4-1-flash-1017": { in: 0.30, out: 1.20, cached: 0.007 },
  "deepseek-v4-1-flash-1017-fast": { in: 0.60, out: 2.40, cached: 0.014 },
  "glm-5-2": { in: 1.40, out: 4.40, cached: 0.26 },
  "glm-5-3": { in: 1.40, out: 4.40, cached: 0.26 },
  "glm-5-4": { in: 1.40, out: 4.40, cached: 0.26 },
  "glm-5-3-flash": { in: 0.15, out: 0.50, cached: 0.03 },
  "kimi-k3": { in: 3.00, out: 15.00, cached: 0.30 },
  "kimi-k3-1-pro": { in: 2.00, out: 10.00, cached: 0.20 },
  "kimi-k3-1-pro-fast": { in: 4.00, out: 20.00, cached: 0.40 },
  "gpt-6-astra": { in: 10.00, out: 50.00, cached: 1.00 },
  "gpt-6-2-astra": { in: 8.00, out: 40.00, cached: 0.40 },
  "gpt-6-3-astra": { in: 8.00, out: 40.00, cached: 0.40 },
  "gpt-6-sol": { in: 2.00, out: 10.00, cached: 0.20 },
  "gpt-6-1-sol": { in: 2.00, out: 10.00, cached: 0.10 },
  "gpt-6-2-sol": { in: 2.00, out: 10.00, cached: 0.10 },
  "gpt-6-1-terra": { in: 1.00, out: 5.00, cached: 0.05 },
  "gpt-6-luna": { in: 0.10, out: 0.50, cached: 0.01 },
  "gpt-5-6-luna": { in: 0.20, out: 1.20, cached: 0.02 },
  "gpt-5-6-terra": { in: 2.00, out: 12.00, cached: 0.20 },
  "gpt-5-6-sol": { in: 10.00, out: 60.00, cached: 1.00 },
  "claude-opus-5-6": { in: 15.00, out: 75.00, cached: 1.50 },
  "claude-opus-5-5": { in: 15.00, out: 75.00, cached: 1.50 },
  "claude-opus-5": { in: 15.00, out: 75.00, cached: 1.50 },
  "claude-opus-4-8": { in: 15.00, out: 75.00, cached: 1.50 },
  "claude-sonnet-5-6": { in: 3.00, out: 15.00, cached: 0.30 },
  "claude-sonnet-5-5": { in: 3.00, out: 15.00, cached: 0.30 },
  "claude-sonnet-5": { in: 3.00, out: 15.00, cached: 0.30 },
  "claude-haiku-5-5": { in: 1.00, out: 5.00, cached: 0.10 },
  "gemini-3-5-flash": { in: 0.30, out: 2.50, cached: 0.075 },
  "gemini-3-6-flash": { in: 0.30, out: 2.50, cached: 0.075 },
  "gemini-3-7-flash": { in: 0.30, out: 2.50, cached: 0.075 },
  "gemini-3-8-flash": { in: 0.30, out: 2.50, cached: 0.075 },
  "gemini-helium": { in: 0.30, out: 2.50, cached: 0.075 },
  "gemini-4-argon": { in: 1.25, out: 10.00, cached: 0.30 },
  "gemini-4-carbon": { in: 1.25, out: 10.00, cached: 0.30 },
  "gemini-4-hydrogen": { in: 1.25, out: 10.00, cached: 0.30 },
  "gemini-4-neon": { in: 1.25, out: 10.00, cached: 0.30 },
  "grok-4-6": { in: 3.00, out: 15.00, cached: 0.75 },
  "grok-4-7": { in: 3.00, out: 15.00, cached: 0.75 },
  "bge-large-en": { in: 0.10, out: 0, cached: 0 },
  "gte-large-en": { in: 0.13, out: 0, cached: 0 },
  "qwen3-embedding-0-6b": { in: 0.02, out: 0, cached: 0 },
};
function parsePricing(src) {
  const out = {};
  for (const entry of String(src).split(",")) {
    const e = entry.trim();
    if (!e) continue;
    const eq = e.indexOf("=");
    if (eq < 0) continue;
    const model = e.slice(0, eq).trim().replace(/^system\.ai\./, "");
    const parts = e.slice(eq + 1).split("/").map((n) => Number(n));
    if (!model || parts.length < 2 || parts.some((n) => !Number.isFinite(n))) continue;
    out[model] = { in: parts[0], out: parts[1], cached: parts[2] ?? 0 };
  }
  return out;
}
const PRICING = { ...PRICING_DEFAULT, ...parsePricing(process.env.DATABRICKS_PROXY_PRICING || "") };
function pricingFor(model) {
  const key = String(model || "").replace(/^system\.ai\./, "");
  return PRICING[key] || PRICING[String(model || "")] || null;
}
function recordCost(r) {
  if (typeof r.usd === "number" && r.usd > 0) return r.usd;
  const p = pricingFor(r.m);
  if (!p) return 0;
  const cached = Math.min(r.c || 0, r.i || 0);
  const fresh = Math.max(0, (r.i || 0) - cached);
  return (fresh * p.in + cached * (p.cached || 0) + (r.o || 0) * p.out) / 1e6;
}
function loadUsage() {
  if (usage.loaded) return;
  usage.loaded = true;
  try {
    const snap = JSON.parse(fs.readFileSync(USAGE_FILE, "utf8"));
    if (snap?.since) usage.since = snap.since;
    if (snap?.lifetime) usage.lifetime = snap.lifetime;
  } catch {}
  try {
    const cutoff = Date.now() - USAGE_RETENTION_MS;
    const lines = fs.readFileSync(USAGE_LOG, "utf8").split("\n");
    for (const line of lines) {
      if (!line.trim()) continue;
      const r = safeParseJson(line);
      if (r && r.t >= cutoff) usage.records.push(r);
    }
  } catch {}
  if (usage.records.length) log(`usage: ${usage.records.length} record(s) loaded from ${path.basename(USAGE_LOG)}`);
}
let usageSaveTimer = null;
function saveUsageSoon() {
  if (usageSaveTimer) return;
  usageSaveTimer = setTimeout(() => {
    usageSaveTimer = null;
    try { fs.writeFileSync(USAGE_FILE, JSON.stringify({ since: usage.since, lifetime: usage.lifetime })); } catch {}
  }, 2000);
  try { usageSaveTimer.unref?.(); } catch {}
}
function appendUsageRecord(rec) {
  usage.records.push(rec);
  try {
    try { if (fs.statSync(USAGE_LOG).size > USAGE_LOG_MAX_BYTES) fs.truncateSync(USAGE_LOG, 0); } catch {}
    fs.appendFileSync(USAGE_LOG, JSON.stringify(rec) + "\n");
  } catch {}
  const lt = (usage.lifetime[rec.m] = usage.lifetime[rec.m] || { requests: 0, input: 0, output: 0, reasoning: 0, cached: 0, genMs: 0 });
  lt.requests++;
  lt.input += rec.i || 0;
  lt.output += rec.o || 0;
  lt.reasoning += rec.r || 0;
  lt.cached += rec.c || 0;
  lt.genMs += rec.gm || 0;
  saveUsageSoon();
}
// Usage counters found inside one SSE `data:` payload (or a bulk JSON reply).
function noteUsageEvent(acc, data) {
  if (!acc || typeof data !== "string" || !data.startsWith("{")) return;
  let j;
  try { j = JSON.parse(data); } catch { return; }
  // Chat Completions chunks carry usage at the top level; Responses events
  // carry it inside `response.usage` on response.completed / incomplete.
  const u = (j?.usage && typeof j.usage === "object" ? j.usage : null)
    || (j?.response && j.response.usage && typeof j.response.usage === "object" ? j.response.usage : null);
  if (u) {
    const prompt = Number.isFinite(u.prompt_tokens) ? u.prompt_tokens : Number.isFinite(u.input_tokens) ? u.input_tokens : null;
    const completion = Number.isFinite(u.completion_tokens) ? u.completion_tokens : Number.isFinite(u.output_tokens) ? u.output_tokens : null;
    if (prompt != null) acc.prompt = prompt;
    if (completion != null) acc.completion = completion;
    if (Number.isFinite(u.total_tokens)) acc.total = u.total_tokens;
    const rt = u.completion_tokens_details?.reasoning_tokens ?? u.output_tokens_details?.reasoning_tokens;
    if (Number.isFinite(rt)) acc.reasoning = rt;
    const ct = u.prompt_tokens_details?.cached_tokens ?? u.input_tokens_details?.cached_tokens ?? u.cache_read_input_tokens;
    if (Number.isFinite(ct)) acc.cached = ct;
    const cw = u.cost_details?.total;
    if (Number.isFinite(cw) && cw > 0) acc.usd = cw;
    else if (Number.isFinite(u.cost) && u.cost > 0) acc.usd = u.cost;
    acc.sawUsage = true;
  }
  // Chat Completions delta
  const d = j?.choices?.[0]?.delta;
  if (d && typeof d === "object") {
    const txt = typeof d.content === "string" ? d.content : "";
    const rs = typeof d.reasoning === "string" ? d.reasoning
      : typeof d.reasoning_content === "string" ? d.reasoning_content : "";
    if (txt || rs) {
      const now = Date.now();
      if (!acc.firstTokenAt) acc.firstTokenAt = now;
      acc.lastTokenAt = now;
      if (txt) { acc.tokenFrames++; acc.chars += txt.length; }
      if (rs) acc.sawReasoning = true;
    }
  }
  // Responses API deltas
  if (typeof j?.type === "string" && j.type.endsWith(".delta") && typeof j.delta === "string" && j.delta) {
    const now = Date.now();
    if (!acc.firstTokenAt) acc.firstTokenAt = now;
    acc.lastTokenAt = now;
    if (/reasoning/i.test(j.type)) acc.sawReasoning = true;
    else { acc.tokenFrames++; acc.chars += j.delta.length; }
  }
}
function newUsageAcc() {
  return { prompt: 0, completion: 0, total: 0, reasoning: 0, cached: 0, usd: null, firstTokenAt: 0, lastTokenAt: 0, tokenFrames: 0, sawReasoning: false, sawUsage: false, chars: 0 };
}
// Token counts found in a non-streaming JSON body (chat or responses shape).
function parseUsageFromText(text) {
  if (!text) return null;
  const num = (key) => {
    const re = new RegExp(`"${key}"\\s*:\\s*(\\d+)`, "g");
    let last = null, m;
    while ((m = re.exec(text))) last = Number(m[1]);
    return last;
  };
  const prompt = num("prompt_tokens") ?? num("input_tokens");
  const completion = num("completion_tokens") ?? num("output_tokens");
  if (prompt == null && completion == null) return null;
  return { prompt: prompt || 0, completion: completion || 0, reasoning: num("reasoning_tokens") || 0, cached: num("cached_tokens") || 0 };
}
function pruneUsage() {
  const cutoff = Date.now() - USAGE_RETENTION_MS;
  if (usage.records.length === 0) return;
  let i = 0;
  while (i < usage.records.length && usage.records[i].t < cutoff) i++;
  if (i > 0) usage.records.splice(0, i);
}
const MIN_TPS_TOKENS = 16;
const MIN_TPS_WINDOW_MS = 250;
function windowStats(model, since, accountId) {
  const acc = { requests: 0, input: 0, output: 0, reasoning: 0, cached: 0, estimated: 0, cost: 0 };
  let realMs = 0, realReq = 0, realIn = 0, realCache = 0;
  let tpsTokens = 0, tpsMs = 0, tpsN = 0, ttftSum = 0, ttftN = 0, lastRate = 0;
  const rates = [];
  for (const r of usage.records) {
    if (r.t < since) continue;
    if (model && r.m !== model) continue;
    if (accountId !== undefined && (r.a || "") !== accountId) continue;
    acc.requests += r.n || 1;
    acc.input += r.i || 0;
    acc.output += r.o || 0;
    acc.reasoning += r.r || 0;
    acc.cached += r.c || 0;
    acc.cost += recordCost(r);
    if (r.est) acc.estimated++;
    realReq++;
    realMs += r.ms || 0;
    realIn += r.i || 0;
    realCache += r.c || 0;
    if (r.ttft > 0) { ttftSum += r.ttft; ttftN++; }
    if (r.gm >= MIN_TPS_WINDOW_MS) {
      const hidden = r.r > 0 && !r.sr ? r.r : 0;
      const n = (r.o || 0) - hidden - 1;
      if (n >= MIN_TPS_TOKENS) {
        tpsTokens += n; tpsMs += r.gm; tpsN++;
        lastRate = n / (r.gm / 1000);
        rates.push(lastRate);
      }
    }
  }
  acc.cost = +acc.cost.toFixed(6);
  acc.avgTps = tpsMs > 0 ? +(tpsTokens / (tpsMs / 1000)).toFixed(1) : 0;
  acc.meanTps = rates.length ? +(rates.reduce((s, v) => s + v, 0) / rates.length).toFixed(1) : 0;
  acc.lastTps = +lastRate.toFixed(1);
  rates.sort((a, b) => a - b);
  acc.medTps = rates.length ? +rates[Math.floor(rates.length / 2)].toFixed(1) : 0;
  acc.tpsN = tpsN;
  acc.ttftMs = ttftN > 0 ? Math.round(ttftSum / ttftN) : 0;
  acc.ttftN = ttftN;
  acc.avgMs = realReq > 0 ? Math.round(realMs / realReq) : 0;
  acc.cachedReal = realCache;
  acc.inputReal = realIn;
  acc.cachedPct = realIn > 0 ? +((realCache / realIn) * 100).toFixed(1) : 0;
  return acc;
}
function usageReport() {
  pruneUsage();
  const now = Date.now();
  const d = new Date(now);
  const windows = {
    "24u": Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()),
    "24h": now - 24 * 60 * 60 * 1000,
    "7d": now - 7 * 24 * 60 * 60 * 1000,
    "30d": now - 30 * 24 * 60 * 60 * 1000,
    all: 0,
  };
  const out = { proxy: "databricks-proxy", since: usage.since, updated: now, accounts: accounts.length, pricing: PRICING, windows: {}, models: {}, perAccount: {}, lifetime: usage.lifetime };
  for (const [key, since] of Object.entries(windows)) {
    const total = windowStats(null, since);
    const models = {};
    const names = new Set(usage.records.filter((r) => r.t >= since).map((r) => r.m));
    for (const m of names) models[m] = windowStats(m, since);
    total.perModel = models;
    out.windows[key] = total;
    out.models[key] = models;
  }
  for (const [key, since] of Object.entries(windows)) {
    const ids = new Set(usage.records.filter((r) => r.t >= since).map((r) => r.a || ""));
    out.perAccount[key] = {};
    for (const id of ids) {
      const models = {};
      const names = new Set(usage.records.filter((r) => r.t >= since && (r.a || "") === id).map((r) => r.m));
      for (const m of names) models[m] = windowStats(m, since, id);
      out.perAccount[key][id || "unknown"] = { total: windowStats(null, since, id), models };
    }
  }
  return out;
}
function seriesWindow(key) {
  const now = Date.now();
  const d = new Date(now);
  switch (key) {
    case "24u": return { since: Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()), bucketMs: 3600000 };
    case "24h": return { since: now - 24 * 3600000, bucketMs: 3600000 };
    case "7d": return { since: now - 7 * 24 * 3600000, bucketMs: 6 * 3600000 };
    case "30d": return { since: now - 30 * 24 * 3600000, bucketMs: 24 * 3600000 };
    default: {
      const first = usage.records.length ? usage.records[0].t : now;
      const span = Math.max(24 * 3600000, now - first);
      const bucketMs = span > 120 * 24 * 3600000 ? Math.ceil(span / 120 / 86400000) * 86400000 : 24 * 3600000;
      return { since: Math.min(first, now), bucketMs };
    }
  }
}
function seriesReport(windowKey = "24h", bucketOverride = 0, accountId) {
  pruneUsage();
  const now = Date.now();
  const w = seriesWindow(windowKey);
  const bucketMs = Number(bucketOverride) > 0 ? Math.round(Number(bucketOverride)) : w.bucketMs;
  const since = w.since;
  const count = Math.max(1, Math.min(240, Math.ceil((now - since) / bucketMs) + 1));
  const start = Math.floor(since / bucketMs) * bucketMs;
  const buckets = Array.from({ length: count }, (_, i) => ({ t: start + i * bucketMs, requests: 0, input: 0, output: 0, reasoning: 0, cached: 0, cost: 0, byAccount: {} }));
  for (const r of usage.records) {
    if (r.t < since) continue;
    if (accountId !== undefined && (r.a || "") !== accountId) continue;
    const idx = Math.min(count - 1, Math.floor((r.t - start) / bucketMs));
    if (idx < 0) continue;
    const b = buckets[idx];
    const k = String(r.a || "unknown");
    const kb = (b.byAccount[k] = b.byAccount[k] || { requests: 0, input: 0, output: 0, cost: 0 });
    const n = r.n || 1;
    const cost = recordCost(r);
    b.requests += n; b.input += r.i || 0; b.output += r.o || 0; b.reasoning += r.r || 0; b.cached += r.c || 0; b.cost += cost;
    kb.requests += n; kb.input += r.i || 0; kb.output += r.o || 0; kb.cost += cost;
  }
  for (const b of buckets) {
    b.cost = +b.cost.toFixed(6);
    for (const kb of Object.values(b.byAccount)) kb.cost = +kb.cost.toFixed(6);
  }
  return { proxy: "databricks-proxy", window: windowKey, since, updated: now, bucketMs, accounts: accounts.length, buckets };
}
// Time-binned usage for the Desktop tab's "Over time" strip: the same records
// as /usage/series, folded into `binCount` even buckets that name their
// token-dominant model (the panel colours bars by model family).
function panelSeriesReport(windowName = "24h", binCount = 36) {
  const now = Date.now();
  const d = new Date(now);
  const starts = {
    "24u": Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()),
    "24h": now - 24 * 60 * 60 * 1000,
    "7d": now - 7 * 24 * 60 * 60 * 1000,
    "30d": now - 30 * 24 * 60 * 60 * 1000,
  };
  const since = Object.prototype.hasOwnProperty.call(starts, windowName) ? starts[windowName] : undefined;
  if (since === undefined) return null;
  const bins = Math.max(1, Math.min(120, Math.round(Number(binCount) || 36)));
  const binMs = Math.max(1, now - since) / bins;
  const out = { window: windowName, from: since, to: now, binMs, bins: [] };
  for (let i = 0; i < bins; i++) out.bins.push({ start: since + i * binMs, end: since + (i + 1) * binMs, requests: 0, tokens: 0, cost: 0, model: null });
  const byModel = new Array(bins);
  for (const r of usage.records) {
    if (r.t < since || r.t > now) continue;
    const bi = Math.min(bins - 1, Math.floor((r.t - since) / binMs));
    if (bi < 0) continue;
    const b = out.bins[bi];
    const tokens = (r.i || 0) + (r.o || 0);
    b.requests += r.n || 1;
    b.tokens += tokens;
    b.cost += recordCost(r);
    const models = (byModel[bi] ||= {});
    models[r.m] = (models[r.m] || 0) + tokens;
  }
  out.bins.forEach((b, i) => {
    b.cost = +b.cost.toFixed(6);
    let best = null, bestTokens = -1;
    for (const [m, tokens] of Object.entries(byModel[i] || {})) {
      if (tokens > bestTokens) { bestTokens = tokens; best = m; }
    }
    b.model = best;
  });
  return out;
}

loadUsage();

// ===========================================================================
// ---- model catalog and metadata --------------------------------------------
// GET <account>/ai-gateway/mlflow/v1/models lists the model services this
// workspace can see. The list is cached for 10 minutes; a built-in fallback
// list of public Databricks system.ai model ids keeps the provider usable
// before the first successful fetch.
// ===========================================================================
const MODELS_CACHE_FILE = process.env.DATABRICKS_PROXY_MODELS_FILE || path.join(PLUGIN_DIR, ".databricks-models.json");
const FALLBACK_MODELS = [
  "system.ai.amazon-ergo-1-0", "system.ai.bge-large-en", "system.ai.claude-haiku-5-5", "system.ai.claude-opus-4-8",
  "system.ai.claude-opus-5", "system.ai.claude-opus-5-5", "system.ai.claude-opus-5-6", "system.ai.claude-sonnet-5",
  "system.ai.claude-sonnet-5-5", "system.ai.claude-sonnet-5-6", "system.ai.deepseek-v4-1-flash-1017",
  "system.ai.deepseek-v4-1-flash-1017-fast", "system.ai.deepseek-v4-1-flash-1214", "system.ai.deepseek-v4-1-flash-1214-fast",
  "system.ai.gemini-3-5-flash", "system.ai.gemini-3-6-flash", "system.ai.gemini-3-7-flash", "system.ai.gemini-3-8-flash",
  "system.ai.gemini-4-argon", "system.ai.gemini-4-carbon", "system.ai.gemini-4-hydrogen", "system.ai.gemini-4-neon",
  "system.ai.gemini-helium", "system.ai.gemma-3-12b", "system.ai.glm-5-2", "system.ai.glm-5-3", "system.ai.glm-5-3-flash",
  "system.ai.glm-5-4", "system.ai.gpt-5-6-luna", "system.ai.gpt-5-6-sol", "system.ai.gpt-5-6-terra", "system.ai.gpt-6-1-sol",
  "system.ai.gpt-6-1-terra", "system.ai.gpt-6-2-astra", "system.ai.gpt-6-2-sol", "system.ai.gpt-6-3-astra", "system.ai.gpt-6-astra",
  "system.ai.gpt-6-luna", "system.ai.gpt-6-sol", "system.ai.gpt-oss-120b", "system.ai.gpt-20b", "system.ai.gpt-oss-20b",
  "system.ai.grok-4-6", "system.ai.grok-4-7", "system.ai.gte-large-en", "system.ai.kimi-k3", "system.ai.kimi-k3-1-pro",
  "system.ai.kimi-k3-1-pro-fast", "system.ai.llama-4-maverick", "system.ai.meta-llama-3-1-8b-instruct",
  "system.ai.meta-llama-3-3-70b-instruct", "system.ai.qwen3-embedding-0-6b", "system.ai.qwen3-next-80b-a3b-instruct",
  "system.ai.qwen35-122b-a10b",
].filter((id) => id !== "system.ai.gpt-20b");
const catalog = (globalThis.__databricksCatalog ||= { models: [], fetchedAt: 0, source: null, loading: null, disabled: {}, probedAt: 0 });

const cap = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : s);
const NAME_PATTERNS = [
  [/^claude-(opus|sonnet|haiku)-(\d+)-(\d+)$/i, (m) => `Claude ${cap(m[1])} ${m[2]}.${m[3]}`],
  [/^claude-(opus|sonnet|haiku)-(\d+)$/i, (m) => `Claude ${cap(m[1])} ${m[2]}`],
  [/^gpt-oss-(\d+)b$/i, (m) => `GPT-OSS ${m[1]}B`],
  [/^gpt-(\d+)-(\d+)-([a-z]+)(-fast)?$/i, (m) => `GPT-${m[1]}.${m[2]} ${cap(m[3])}${m[4] ? " Fast" : ""}`],
  [/^gpt-(\d+)-([a-z]+)(-fast)?$/i, (m) => `GPT-${m[1]} ${cap(m[2])}${m[3] ? " Fast" : ""}`],
  [/^gemini-(\d+)-(\d+)-([a-z]+)$/i, (m) => `Gemini ${m[1]}.${m[2]} ${cap(m[3])}`],
  [/^gemini-(\d+)-([a-z]+)$/i, (m) => `Gemini ${m[1]} ${cap(m[2])}`],
  [/^gemini-([a-z]+)$/i, (m) => `Gemini ${cap(m[1])}`],
  [/^deepseek-v(\d+)-(\d+)-flash-(\d+)(-fast)?$/i, (m) => `DeepSeek V${m[1]}.${m[2]} Flash ${m[3]}${m[4] ? " Fast" : ""}`],
  [/^glm-(\d+)-(\d+)(-flash)?$/i, (m) => `GLM ${m[1]}.${m[2]}${m[3] ? " Flash" : ""}`],
  [/^kimi-(k\d+)-(\d+)-pro(-fast)?$/i, (m) => `Kimi ${m[1].toUpperCase()}.${m[2]} Pro${m[3] ? " Fast" : ""}`],
  [/^kimi-(k\d+)(-fast)?$/i, (m) => `Kimi ${m[1].toUpperCase()}${m[2] ? " Fast" : ""}`],
  [/^grok-(\d+)-(\d+)$/i, (m) => `Grok ${m[1]}.${m[2]}`],
  [/^llama-(\d+)-maverick$/i, (m) => `Llama ${m[1]} Maverick`],
  [/^meta-llama-(\d+)-(\d+)-(\d+)b-instruct$/i, (m) => `Meta Llama ${m[1]}.${m[2]} ${m[3]}B Instruct`],
  [/^qwen3-next-(\d+)b-a(\d+)b-instruct$/i, (m) => `Qwen3 Next ${m[1]}B A${m[2]}B Instruct`],
  [/^qwen(\d+)-(\d+)b-a(\d+)b$/i, (m) => `Qwen${m[1]} ${m[2]}B A${m[3]}B`],
  [/^gemma-(\d+)-(\d+)b$/i, (m) => `Gemma ${m[1]} ${m[2]}B`],
  [/^amazon-ergo-(\d+)-(\d+)$/i, (m) => `Amazon Ergo ${m[1]}.${m[2]}`],
  [/^bge-large-en$/i, () => "BGE Large EN"],
  [/^gte-large-en$/i, () => "GTE Large EN"],
  [/^qwen3-embedding-(\d+)-(\d+)b$/i, (m) => `Qwen3 Embedding ${m[1]}.${m[2]}B`],
];
function modelDisplayName(id) {
  const raw = String(id || "");
  const short = raw.replace(/^system\.ai\./, "").replace(/^databricks-/, "");
  if (!short) return raw;
  for (const [re, render] of NAME_PATTERNS) {
    const m = short.match(re);
    if (m) return render(m);
  }
  return raw;
}
function modelFamily(id) {
  const s = String(id || "").toLowerCase();
  if (/(claude|opus|sonnet|haiku)/.test(s)) return "claude";
  if (s.includes("gemini")) return "gemini";
  if (s.includes("deepseek")) return "deepseek";
  if (s.includes("glm")) return "glm";
  if (/(kimi|moonshot)/.test(s)) return "kimi";
  if (s.includes("grok")) return "grok";
  if (/(llama|maverick)/.test(s)) return "llama";
  if (s.includes("qwen")) return "qwen";
  if (s.includes("gemma")) return "gemma";
  if (/(gpt|openai)/.test(s)) return "gpt";
  return "other";
}
// Databricks rejects max_tokens above a model's max_output_tokens
// ("max_tokens (32768) cannot exceed 25000"). Measured limits (probed live):
//   gpt-oss-120b / gpt-oss-20b / qwen35-122b-a10b / deepseek-v4.1-flash: 25000
//   gemma-3-12b / llama-4-maverick / meta-llama-3.x: 8192
//   qwen3-next-80b-a3b-instruct: 10000
// Anything unknown gets the safe default 8192.
const MODEL_OUTPUT_LIMITS = {
  "gpt-oss-120b": 25000,
  "gpt-20b": 25000,
  "gpt-oss-20b": 25000,
  "qwen35-122b-a10b": 25000,
  "qwen3-next-80b-a3b-instruct": 10000,
  "gemma-3-12b": 8192,
  "llama-4-maverick": 8192,
  "meta-llama-3-3-70b-instruct": 8192,
  "meta-llama-3-1-8b-instruct": 8192,
  "deepseek-v4-1-flash-1214": 25000,
  "deepseek-v4-1-flash-1214-fast": 25000,
  "deepseek-v4-1-flash-1017": 25000,
  "deepseek-v4-1-flash-1017-fast": 25000,
};
const MODEL_OUTPUT_DEFAULT = 8192;
function modelOutputLimit(id) {
  const key = String(id || "").replace(/^system\.ai\./, "").replace(/^databricks-/, "").toLowerCase();
  const v = MODEL_OUTPUT_LIMITS[key];
  return Number.isFinite(v) ? v : MODEL_OUTPUT_DEFAULT;
}
function modelLimits(id) {
  const f = modelFamily(id);
  const s = String(id || "").toLowerCase();
  let context = 131072;
  if (f === "claude" || f === "gemini" || f === "gpt") context = s.includes("gpt-oss") ? 131072 : 200000;
  else if (f === "qwen" && s.includes("qwen3-next")) context = 262144;
  else if (f === "deepseek") context = 163840;
  return { context, output: modelOutputLimit(id) };
}
function opencodeCostFor(id) {
  const p = pricingFor(id);
  if (!p) return { input: 0, output: 0, cache: { read: 0, write: 0 } };
  return { input: p.in, output: p.out, cache: { read: p.cached || 0, write: 0 } };
}
function opencodeVariants() {
  return ["low", "medium", "high"].map((e) => ({ id: e, settings: { reasoningEffort: e } }));
}
function opencodeModelInfo(id) {
  const limits = modelLimits(id);
  return {
    slug: id,
    name: modelDisplayName(id),
    family: modelFamily(id),
    input: ["text"],
    output: ["text"],
    context: limits.context,
    outputLimit: limits.output,
    efforts: ["low", "medium", "high"],
    cost: opencodeCostFor(id),
    variants: opencodeVariants(),
  };
}
function normalizeCatalogModels(list) {
  const out = [];
  const seen = new Set();
  for (const raw of list || []) {
    const id = typeof raw === "string" ? raw : raw && typeof raw === "object" ? String(raw.id || raw.name || "") : "";
    if (!id || seen.has(id)) continue;
    seen.add(id);
    out.push(id);
  }
  return out;
}
function catalogFromCacheFile() {
  const j = safeParseJson((() => { try { return fs.readFileSync(MODELS_CACHE_FILE, "utf8"); } catch { return null; } })());
  if (j && Array.isArray(j.models) && j.models.length) return normalizeCatalogModels(j.models);
  return null;
}
// The cache file also carries the probe verdict: `disabled` maps a model id to
// the reason it cannot be used on the configured accounts ("disabled for your
// workspace", "deprecated", "not a chat model", ...). Disabled models are still
// listed but registered with enabled=false so OpenCode's picker hides them.
function saveModelsCache() {
  try {
    atomicWriteFile(MODELS_CACHE_FILE, JSON.stringify({
      fetchedAt: catalog.fetchedAt,
      models: catalog.models,
      disabled: catalog.disabled || {},
      probedAt: catalog.probedAt || 0,
    }, null, 2) + "\n");
  } catch (e) {
    log(`could not save model cache: ${e?.message || e}`);
  }
}
function loadCatalogCache() {
  const j = safeParseJson((() => { try { return fs.readFileSync(MODELS_CACHE_FILE, "utf8"); } catch { return null; } })());
  if (!j || typeof j !== "object") return;
  if (Array.isArray(j.models) && j.models.length && !catalog.models.length) {
    catalog.models = normalizeCatalogModels(j.models);
    catalog.source = "cache";
    catalog.fetchedAt = Number(j.fetchedAt) || 0;
  }
  if (j.disabled && typeof j.disabled === "object" && !Array.isArray(j.disabled)) {
    catalog.disabled = {};
    for (const [id, reason] of Object.entries(j.disabled)) if (typeof id === "string" && id) catalog.disabled[id] = String(reason || "disabled");
  }
  if (Number.isFinite(Number(j.probedAt))) catalog.probedAt = Number(j.probedAt);
}
// A model is available when the last probe did not mark it disabled and not
// every configured account has learned a 403 for it.
function catalogModelAvailable(id) {
  if (catalog.disabled && catalog.disabled[id]) return false;
  if (accounts.length && accounts.every((a) => a._modelAccess && a._modelAccess[id] === "disabled")) return false;
  return true;
}
function isEmbeddingModelId(id) {
  return /embedding|(^|[.\-])(bge|gte)-/.test(String(id || "").toLowerCase());
}
function classifyModelProbe(status, text, id = "") {
  if (status >= 200 && status < 300) return { ok: true };
  if (status === 429) {
    // Embedding models answer the chat endpoint with a workspace rate-limit
    // error; they only serve /embeddings, so they are not chat models.
    if (isEmbeddingModelId(id)) return { ok: false, reason: "embedding model (not a chat model)" };
    return { ok: true, rateLimited: true };
  }
  if (status === 401) return { ok: null, reason: "unauthorized (token)" };
  if (status === 403 && /disabled for your workspace|PERMISSION_DENIED|not approved|verification/i.test(text)) return { ok: false, reason: "disabled for your workspace (unapproved)" };
  if (status === 400 && /deprecated/i.test(text)) return { ok: false, reason: "deprecated" };
  if (status === 400 && /does not serve chat/i.test(text)) return { ok: false, reason: "not a chat model" };
  if (status === 404) return { ok: false, reason: "not found" };
  return { ok: false, reason: `HTTP ${status}: ${snippet(text, 160)}` };
}
async function probeOneModel(acc, token, id) {
  const base = accountBase(acc);
  const body = Buffer.from(JSON.stringify({ model: id, max_tokens: 4, stream: false, messages: [{ role: "user", content: "hi" }] }), "utf8");
  const headers = {
    "content-type": "application/json", accept: "application/json",
    authorization: `Bearer ${token}`,
    ...(acc.orgId ? { "x-databricks-org-id": acc.orgId } : {}),
    "content-length": String(body.length),
  };
  const up = await upstreamRequest(`${base}/chat/completions`, { method: "POST", headers, body });
  const text = await consumeBody(up);
  const status = up.statusCode;
  try { up.destroy(); } catch {}
  return { status, text, ...classifyModelProbe(status, text, id) };
}
// Ping every catalog model with a tiny chat completion across all accounts.
// A model works when at least one account answers 2xx (or 429: rate-limited
// still means the model is approved). Otherwise it is stored in
// catalog.disabled with its reason, persisted in the models cache file and
// used by provider registration and --emit-provider.
async function probeModels({ concurrency = 4 } = {}) {
  const ids = await refreshCatalog().catch(() => catalogModelsSync());
  if (trialEnded()) return { ok: false, message: `trial ended at ${trialEndIso()}`, disabled: catalog.disabled };
  if (!accounts.length) await refreshCliProfiles({ force: true }).catch(() => {});
  const usable = [];
  for (const a of accounts) {
    try { usable.push({ acc: a, token: await resolveAccountToken(a) }); } catch (e) { dbg(`probe: no token for ${a.id}: ${e?.message || e}`); }
  }
  if (!usable.length) return { ok: false, message: "no account with a usable token", disabled: catalog.disabled };
  const disabled = {};
  const working = [];
  const notes = {};
  let index = 0;
  const worker = async () => {
    for (;;) {
      const i = index++;
      if (i >= ids.length) return;
      const id = ids[i];
      let anyOk = false;
      let lastReason = "";
      let rateLimited = false;
      for (const { acc, token } of usable) {
        try {
          const r = await probeOneModel(acc, token, id);
          if (r.ok === true) { anyOk = true; if (r.rateLimited) rateLimited = true; else break; }
          else if (r.ok === null) { anyOk = true; notes[id] = r.reason; break; }
          else { lastReason = r.reason || "disabled"; markModelAccess(acc, id, "disabled"); }
        } catch (e) {
          lastReason = `connection: ${e?.message || e}`;
        }
      }
      if (anyOk) { working.push(id); if (rateLimited) notes[id] = "rate-limited"; }
      else disabled[id] = lastReason || "disabled";
    }
  };
  await Promise.all(Array.from({ length: Math.max(1, Math.min(concurrency, 8)) }, worker));
  working.sort();
  const sortedDisabled = {};
  for (const id of Object.keys(disabled).sort()) sortedDisabled[id] = disabled[id];
  catalog.disabled = sortedDisabled;
  catalog.probedAt = Date.now();
  saveModelsCache();
  log(`probe: ${working.length} working, ${Object.keys(sortedDisabled).length} disabled (${Object.keys(sortedDisabled).join(", ") || "none"})`);
  return { ok: true, probed: ids.length, working, disabled: sortedDisabled, notes, account: usable[0].acc.id, probedAt: catalog.probedAt };
}
loadCatalogCache();
async function fetchCatalogFromAccount(acc) {
  const token = await resolveAccountToken(acc);
  const base = accountBase(acc);
  const headers = { accept: "application/json", authorization: `Bearer ${token}`, ...(acc.orgId ? { "x-databricks-org-id": acc.orgId } : {}) };
  const im = await upstreamRequest(`${base}/models`, { method: "GET", headers });
  const text = await consumeBody(im);
  const status = im.statusCode;
  try { im.destroy(); } catch {}
  if (status !== 200) throw new Error(`GET /models HTTP ${status}: ${snippet(text, 160)}`);
  const j = safeParseJson(text);
  if (!j) throw new Error("GET /models returned no JSON");
  return normalizeCatalogModels(Array.isArray(j.data) ? j.data : Array.isArray(j.models) ? j.models : []);
}
async function refreshCatalog({ force = false } = {}) {
  if (!force && catalog.models.length && Date.now() - catalog.fetchedAt < 10 * 60 * 1000) return catalog.models;
  if (catalog.loading) return catalog.loading;
  catalog.loading = (async () => {
    if (!accounts.length) await refreshCliProfiles({ force: true }).catch(() => {});
    for (const acc of trialEnded() ? [] : accounts) {
      try {
        const ids = await fetchCatalogFromAccount(acc);
        if (ids.length) {
          catalog.models = ids;
          catalog.fetchedAt = Date.now();
          catalog.source = "upstream";
          // Keep probe verdicts only for ids that still exist in the catalog.
          if (catalog.disabled && typeof catalog.disabled === "object") {
            const kept = {};
            for (const id of ids) if (catalog.disabled[id]) kept[id] = catalog.disabled[id];
            catalog.disabled = kept;
          }
          saveModelsCache();
          log(`catalog: ${ids.length} model(s) from ${acc.id}`);
          return catalog.models;
        }
      } catch (e) {
        dbg(`catalog fetch via ${acc.id} failed: ${e?.message || e}`);
      }
    }
    if (!catalog.models.length) {
      const cached = catalogFromCacheFile();
      if (cached) { catalog.models = cached; catalog.source = "cache"; catalog.fetchedAt = Date.now(); }
      else { catalog.models = [...FALLBACK_MODELS]; catalog.source = "fallback"; catalog.fetchedAt = Date.now(); }
    }
    return catalog.models;
  })();
  try { return await catalog.loading; } finally { catalog.loading = null; }
}
function catalogModelsSync() {
  if (catalog.models.length) return catalog.models;
  const cached = catalogFromCacheFile();
  return cached || [...FALLBACK_MODELS];
}

// ===========================================================================
// ---- tool schema sanitizer --------------------------------------------------
// Databricks validates tool JSON schemas; some backing models (e.g.
// llama-4-maverick) reject the "pattern" keyword with
//   Invalid JSON schema - the "pattern" keyword is not supported
// while others accept it. Strip "pattern" recursively from every tool schema
// before forwarding. Property names under `properties` / `definitions` are kept.
// ===========================================================================
function stripPatternKeyword(schema, stats) {
  if (Array.isArray(schema)) {
    for (const s of schema) stripPatternKeyword(s, stats);
    return;
  }
  if (!schema || typeof schema !== "object") return;
  if (Object.prototype.hasOwnProperty.call(schema, "pattern")) {
    delete schema.pattern;
    stats.pattern = (stats.pattern || 0) + 1;
  }
  for (const key of ["properties", "definitions", "$defs", "dependentSchemas", "dependencies"]) {
    const m = schema[key];
    if (m && typeof m === "object" && !Array.isArray(m)) {
      for (const v of Object.values(m)) stripPatternKeyword(v, stats);
    }
  }
  for (const key of ["items", "prefixItems", "additionalProperties", "additionalItems", "anyOf", "oneOf", "allOf", "not", "if", "then", "else", "contains", "propertyNames", "unevaluatedProperties", "unevaluatedItems", "contentSchema"]) {
    if (schema[key] !== undefined) stripPatternKeyword(schema[key], stats);
  }
}
function sanitizeToolSchemas(reqJson) {
  const stats = {};
  if (!reqJson || typeof reqJson !== "object") return stats;
  if (Array.isArray(reqJson.tools)) {
    for (const t of reqJson.tools) {
      if (!t || typeof t !== "object") continue;
      if (t.function && typeof t.function === "object") stripPatternKeyword(t.function.parameters, stats);
      if (t.parameters !== undefined) stripPatternKeyword(t.parameters, stats);
    }
  }
  if (Array.isArray(reqJson.functions)) {
    for (const f of reqJson.functions) if (f && typeof f === "object") stripPatternKeyword(f.parameters, stats);
  }
  if (reqJson.response_format && typeof reqJson.response_format === "object") {
    if (reqJson.response_format.json_schema && reqJson.response_format.json_schema.schema) stripPatternKeyword(reqJson.response_format.json_schema.schema, stats);
    if (reqJson.response_format.schema) stripPatternKeyword(reqJson.response_format.schema, stats);
  }
  if (reqJson.text && typeof reqJson.text === "object" && reqJson.text.format && typeof reqJson.text.format === "object" && reqJson.text.format.schema) {
    stripPatternKeyword(reqJson.text.format.schema, stats);
  }
  return stats;
}

// ===========================================================================
// ---- SSE eventizer and schema mirror ---------------------------------------
// Splits a byte stream into raw SSE events and mirrors the lenient
// openai-compatible-chat chunk schema so a malformed event never reaches the
// client. Repairs are meaning-preserving (strip null typed fields, reshape a
// string `error` into an object with a message).
// ===========================================================================
function makeEventizer() {
  let buf = "";
  function findTerminator(s) {
    let best = -1, len = 0;
    for (const [t, l] of [["\r\n\r\n", 4], ["\n\n", 2], ["\r\r", 2]]) {
      const i = s.indexOf(t);
      if (i >= 0 && (best < 0 || i < best)) { best = i; len = l; }
    }
    return best < 0 ? null : { end: best, after: best + len };
  }
  return {
    feed(text) {
      buf += text;
      const out = [];
      let t;
      while ((t = findTerminator(buf))) {
        out.push(buf.slice(0, t.end));
        buf = buf.slice(t.after);
      }
      return out;
    },
    flush() {
      if (buf.trim() === "") { buf = ""; return []; }
      const r = buf; buf = ""; return [r];
    },
  };
}
function eventData(raw) {
  const lines = raw.split(/\r\n|\r|\n/);
  const datas = [];
  for (const line of lines) {
    if (line.startsWith(":")) continue;
    if (line.startsWith("data:")) {
      let v = line.slice(5);
      if (v.startsWith(" ")) v = v.slice(1);
      datas.push(v);
    } else if (line.trim() === "") {
      // blank line inside the captured event
    } else if (/^[A-Za-z-]+\s*:/.test(line)) {
      // event:/id:/retry: fields
    } else {
      datas.push(line);
    }
  }
  return datas.join("\n");
}
function safeStringify(v) {
  try { const s = JSON.stringify(v); return s === undefined ? String(v) : s; } catch { return String(v); }
}
function analyzeEvent(data) {
  if (data === "" || data === "[DONE]" || data === "null") return { kind: "pass" };
  let v;
  try { v = JSON.parse(data); } catch { return { kind: "invalid", reason: "not-json" }; }
  if (v === null) return { kind: "pass" };
  if (typeof v !== "object") return { kind: "invalid", reason: `not-object(${typeof v})` };
  if (Array.isArray(v)) return { kind: "invalid", reason: "array" };
  let copy = null;
  const ensure = () => { if (!copy) copy = JSON.parse(JSON.stringify(v)); return copy; };
  if (v.error !== undefined && v.error !== null) {
    const e = v.error;
    if (typeof e !== "object" || Array.isArray(e)) {
      const r = ensure();
      r.error = { message: typeof e === "string" ? e : safeStringify(e), type: "upstream_error", code: "proxy_normalized" };
    } else if (typeof e.message !== "string") {
      const r = ensure();
      r.error = { ...e, message: e.message === undefined || e.message === null ? "upstream error" : safeStringify(e.message) };
    }
  }
  const t = copy || v;
  if (t.choices !== undefined && t.choices !== null) {
    if (!Array.isArray(t.choices)) return { kind: "invalid", reason: "choices-not-array" };
    for (let ci = 0; ci < t.choices.length; ci++) {
      const c = t.choices[ci];
      if (c === null || typeof c !== "object" || Array.isArray(c)) return { kind: "invalid", reason: "choice-not-object" };
      const d = c.delta;
      if (d !== undefined && d !== null) {
        if (typeof d !== "object" || Array.isArray(d)) return { kind: "invalid", reason: "delta-not-object" };
        for (const k of ["content", "reasoning", "reasoning_text", "reasoning_content", "refusal", "role"]) {
          const val = d[k];
          if (val === null) {
            const r = ensure();
            const rc = r.choices?.[ci];
            if (rc && rc.delta) delete rc.delta[k];
          } else if (val !== undefined && typeof val !== "string") {
            return { kind: "invalid", reason: `delta.${k}-not-string` };
          }
        }
        if (d.tool_calls !== undefined && d.tool_calls !== null) {
          if (!Array.isArray(d.tool_calls)) return { kind: "invalid", reason: "tool_calls-not-array" };
          for (const tc of d.tool_calls) {
            if (tc === null || typeof tc !== "object" || Array.isArray(tc)) return { kind: "invalid", reason: "tool_call-not-object" };
            if (tc.function !== undefined && tc.function !== null && (typeof tc.function !== "object" || Array.isArray(tc.function))) {
              return { kind: "invalid", reason: "tool_call.function-not-object" };
            }
          }
        }
      }
      if (c.finish_reason !== undefined && c.finish_reason !== null && typeof c.finish_reason !== "string") {
        return { kind: "invalid", reason: "finish_reason-not-string" };
      }
    }
  }
  const u = t.usage;
  if (u !== undefined && u !== null) {
    if (typeof u !== "object" || Array.isArray(u)) return { kind: "invalid", reason: "usage-not-object" };
    for (const k of ["prompt_tokens", "completion_tokens", "total_tokens"]) {
      if (u[k] !== undefined && u[k] !== null && typeof u[k] !== "number") return { kind: "invalid", reason: `usage.${k}-not-number` };
    }
  }
  if (copy) return { kind: "repair", text: JSON.stringify(copy) };
  return { kind: "pass" };
}
function isErrorPayload(data) {
  if (!data.startsWith("{")) return false;
  try {
    const j = JSON.parse(data);
    if (!j || typeof j !== "object" || Array.isArray(j)) return false;
    if (j.error !== undefined && j.error !== null) return true;
    return j.type === "error";
  } catch { return false; }
}
// Terminal marker of a stream event: chat finish_reason, or a Responses
// response.completed / response.incomplete / response.failed event.
function terminalOf(data) {
  if (!data.startsWith("{")) return null;
  let j;
  try { j = JSON.parse(data); } catch { return null; }
  if (!j || typeof j !== "object") return null;
  if (Array.isArray(j.choices)) {
    const c = j.choices.find((x) => x && x.finish_reason !== undefined && x.finish_reason !== null);
    if (c) return String(c.finish_reason);
  }
  if (typeof j.type === "string" && /^response\.(completed|incomplete|failed)$/.test(j.type)) return j.type;
  return null;
}
function isResponsesEvent(data) {
  if (!data.startsWith("{")) return false;
  try { const j = JSON.parse(data); return !!j && typeof j.type === "string" && j.type.startsWith("response."); } catch { return false; }
}
function bulkToChunkJSON(obj) {
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) return null;
  if (!Array.isArray(obj.choices)) return null;
  return JSON.stringify({
    id: obj.id,
    object: "chat.completion.chunk",
    created: obj.created,
    model: obj.model,
    choices: obj.choices.map((c, i) => ({
      index: c?.index ?? i,
      delta: c?.message && typeof c.message === "object" ? c.message : {},
      finish_reason: c?.finish_reason ?? "stop",
    })),
    usage: obj.usage,
  });
}

// ===========================================================================
// ---- upstream HTTP helpers -------------------------------------------------
// Raw node:http(s) sockets (agent:false): Bun's fetch auto-retries mid-body
// connection death and concatenates the retried bytes into one body. A fresh
// socket per attempt gives exactly-once delivery and full retry control.
// ===========================================================================
function upstreamRequest(target, opts) {
  return new Promise((resolve, reject) => {
    let url;
    try { url = new URL(target); } catch (e) { reject(e); return; }
    const isHttps = url.protocol === "https:";
    const mod = isHttps ? httpsRequest : httpRequest;
    let attemptTimer = null;
    const r = mod({
      method: opts.method || "GET",
      hostname: url.hostname,
      port: url.port || (isHttps ? 443 : 80),
      path: url.pathname + url.search,
      headers: opts.headers || {},
      agent: false,
    }, (im) => { if (attemptTimer) clearTimeout(attemptTimer); resolve(im); });
    r.on("error", (e) => { if (attemptTimer) clearTimeout(attemptTimer); reject(e); });
    attemptTimer = setTimeout(() => { try { r.destroy(new Error("attempt-timeout")); } catch {} }, ATTEMPT_TIMEOUT_MS);
    try { attemptTimer.unref?.(); } catch {}
    if (opts.body) r.write(opts.body);
    r.end();
  });
}
function makeReader(im) {
  const queue = [];
  let wake = null;
  let done = false;
  let error = null;
  let timer = null;
  const killTimer = () => { if (timer) { clearInterval(timer); timer = null; } };
  const onData = (chunk) => {
    if (wake) { const w = wake; wake = null; w.resolve(chunk); } else queue.push(chunk);
  };
  const onEnd = () => { killTimer(); done = true; if (wake) { const w = wake; wake = null; w.resolve(null); } };
  const onErr = (e) => { killTimer(); error = e || new Error("stream error"); if (wake) { const w = wake; wake = null; w.reject(error); } };
  timer = setInterval(() => {
    if (wake && wake.deadline < Date.now()) {
      const w = wake; wake = null;
      try { im.destroy(new Error("idle-timeout")); } catch {}
      w.reject(new Error("idle-timeout"));
    }
  }, 250);
  try { timer.unref?.(); } catch {}
  im.on("close", killTimer);
  im.on("data", onData);
  im.on("end", onEnd);
  im.on("error", onErr);
  return function readWithIdle(ms) {
    return new Promise((resolve, reject) => {
      if (queue.length > 0) { resolve(queue.shift()); return; }
      if (error) { reject(error); return; }
      if (done) { resolve(null); return; }
      wake = { resolve, reject, deadline: Date.now() + ms };
    });
  };
}
async function consumeBody(im) {
  const read = makeReader(im);
  const parts = [];
  for (;;) {
    const chunk = await read(IDLE_MS);
    if (chunk === null) break;
    parts.push(chunk);
  }
  return Buffer.concat(parts).toString("utf8");
}
function parseRetryAfterMs(v) {
  if (typeof v !== "string" || !v.trim()) return 0;
  const s = v.trim();
  if (/^\d+$/.test(s)) return Math.min(parseInt(s, 10) * 1000, RETRY_AFTER_CAP_MS);
  const d = Date.parse(s);
  if (Number.isNaN(d)) return 0;
  return Math.min(Math.max(0, d - Date.now()), RETRY_AFTER_CAP_MS);
}
const STRIP_REQ_HEADERS = new Set(["host", "connection", "content-length", "accept-encoding", "expect", "keep-alive",
  "transfer-encoding", "upgrade", "proxy-connection", "x-db-account", "x-db-upstream", "x-db-key"]);
function buildForwardHeaders(inbound, extra) {
  const h = {};
  for (const [k, v] of Object.entries(inbound || {})) {
    if (STRIP_REQ_HEADERS.has(k.toLowerCase())) continue;
    h[k] = v;
  }
  return Object.assign(h, extra || {});
}
function pickResponseHeaders(upstreamHeaders, retryCount) {
  const h = {};
  for (const [k, v] of Object.entries(upstreamHeaders || {})) {
    const lk = k.toLowerCase();
    if (["content-length", "content-encoding", "transfer-encoding", "connection", "keep-alive", "content-type"].includes(lk)) continue;
    h[k] = v;
  }
  h["content-type"] = upstreamHeaders?.["content-type"] || "text/event-stream";
  h["x-db-retries"] = String(retryCount);
  h["x-accel-buffering"] = "no";
  h["cache-control"] = "no-cache";
  return h;
}
function accountBase(acc) {
  const override = process.env.DATABRICKS_PROXY_UPSTREAM;
  if (override) return String(override).replace(/\/+$/, "");
  const host = String(acc?.host || "").replace(/\/+$/, "");
  return host + UPSTREAM_PATH;
}
function upstreamTarget(acc, pathAndQuery) {
  const base = accountBase(acc);
  let suffix = pathAndQuery || "/";
  try {
    const basePath = new URL(base).pathname.replace(/\/+$/, "");
    if (basePath && basePath !== "/") {
      if (suffix === basePath) suffix = "/";
      else if (suffix.startsWith(basePath + "/")) suffix = suffix.slice(basePath.length);
      else if (suffix.startsWith(basePath + "?")) suffix = "/" + suffix.slice(basePath.length);
      else if (suffix.startsWith("/v1/")) suffix = suffix.slice(3);
      else if (suffix === "/v1") suffix = "/";
    } else if (suffix.startsWith("/v1/")) suffix = suffix.slice(3);
    else if (suffix === "/v1") suffix = "/";
  } catch {}
  return base + suffix;
}

// ===========================================================================
// ---- status report ---------------------------------------------------------
function statusReport() {
  let best = null;
  const sessions = {};
  for (const s of proxyState.streams.values()) {
    if (!best || s.retries > best.retries || (s.retries === best.retries && s.updated > best.updated)) best = s;
    if (s.sessionId) {
      const cur = sessions[s.sessionId];
      if (!cur || s.retries > cur.retries || (s.retries === cur.retries && s.updated > cur.updated)) {
        sessions[s.sessionId] = { retries: s.retries, attempts: s.attempts, status: s.status ?? null, model: s.model, updated: s.updated, account: s.account || null, reqId: s.reqId || null };
      }
    }
  }
  const d = new Date();
  const today = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
  return {
    proxy: "databricks-proxy",
    version: VERSION,
    upstream: "databricks-ai-gateway",
    active: proxyState.active,
    streams: proxyState.streams.size,
    retries: best ? best.retries : 0,
    attempts: best ? best.attempts : 0,
    model: best ? best.model : null,
    updated: proxyState.updated,
    sessions,
    recentErrors,
    accounts: accountsReport(),
    accountCount: accounts.length,
    activeAccount: store.active || null,
    catalog: {
      count: catalog.models.length, source: catalog.source, fetchedAt: catalog.fetchedAt,
      disabled: Object.keys(catalog.disabled || {}).length, probedAt: catalog.probedAt || 0,
      disabledModels: catalog.disabled || {},
    },
    trial: { endsAt: TRIAL_END_MS, ended: trialEnded(), label: trialEndIso() },
    usage: { since: usage.since, today: windowStats(null, today), lifetime: usage.lifetime },
  };
}

function sendJson(res, status, obj, extra = {}) {
  try { res.writeHead(status, { "content-type": "application/json", ...CORS_HEADERS, ...extra }); } catch {}
  try { res.end(typeof obj === "string" ? obj : JSON.stringify(obj, null, 2) + "\n"); } catch {}
}
function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", () => resolve(Buffer.concat(chunks)));
  });
}

// ===========================================================================
// ---- account routes --------------------------------------------------------
async function handleAccountsRoute(req, res, url) {
  if (req.method === "GET") {
    return sendJson(res, 200, {
      active: store.active,
      defaultHost: store.defaultHost,
      accounts: accountsReport(),
      pins: Object.fromEntries(sessionPins),
      max: MAX_ACCOUNTS,
      file: ACCOUNTS_FILE,
    });
  }
  if (req.method !== "POST") return sendJson(res, 405, { error: "method not allowed" });
  const body = safeParseJson((await readBody(req)).toString("utf8") || "{}") || {};
  if (Array.isArray(body.accounts)) {
    // Replace the persisted accounts; env and CLI-profile accounts stay.
    for (let i = accounts.length - 1; i >= 0; i--) if (accounts[i].source === "file") accounts.splice(i, 1);
    for (const raw of body.accounts) {
      if (accounts.length >= MAX_ACCOUNTS) break;
      const acc = makeAccount(raw, "file");
      if (acc) accounts.push(acc);
    }
    if (!accounts.some((a) => a.id === store.active)) store.active = accounts.length ? accounts[0].id : null;
    saveAccounts();
    return sendJson(res, 200, { ok: true, active: store.active, accounts: accountsReport() });
  }
  if (body.add) {
    const entry = typeof body.add === "object"
      ? body.add
      : { token: String(body.add), name: body.name, host: body.host, orgId: body.orgId, profile: body.profile };
    const r = addAccountEntry(entry);
    return sendJson(res, r.ok ? 200 : 400, r);
  }
  if (body.login) {
    const r = startCliLogin(typeof body.login === "object" ? body.login : {});
    return sendJson(res, r.ok ? 200 : 400, r);
  }
  if (body.setActive || body.active) {
    const r = setActiveAccount(String(body.setActive || body.active));
    return sendJson(res, r.ok ? 200 : 404, r);
  }
  if (body.switch) {
    const r = rotateActiveAccount();
    return sendJson(res, r.ok ? 200 : 409, r);
  }
  if (body.remove !== undefined || body.logout !== undefined) {
    const r = removeAccount(body.remove !== undefined ? body.remove : body.logout);
    return sendJson(res, r.ok ? 200 : 404, r);
  }
  if (body.rename && typeof body.rename === "object" && body.rename.id) {
    const acc = accounts.find((a) => a.id === body.rename.id);
    if (!acc) return sendJson(res, 404, { ok: false, message: `No account "${body.rename.id}"` });
    const newName = String(body.rename.name || "").trim();
    if (newName) acc.name = newName;
    saveAccounts();
    return sendJson(res, 200, { ok: true, account: accountSummary(acc) });
  }
  if (body.pin && typeof body.pin.session === "string" && body.pin.account) {
    const acc = accounts.find((a) => a.id === body.pin.account || a.name === body.pin.account);
    if (!acc) return sendJson(res, 404, { ok: false, message: `No account "${body.pin.account}"` });
    sessionPins.set(body.pin.session, acc.id);
    saveAccounts();
    return sendJson(res, 200, { ok: true, pinned: { session: body.pin.session, account: acc.id } });
  }
  if (typeof body.unpin === "string") {
    sessionPins.delete(body.unpin);
    saveAccounts();
    return sendJson(res, 200, { ok: true, unpinned: body.unpin });
  }
  if (body.defaultHost !== undefined) {
    store.defaultHost = String(body.defaultHost || "").trim().replace(/\/+$/, "");
    saveAccounts();
    return sendJson(res, 200, { ok: true, defaultHost: store.defaultHost });
  }
  if (body.refresh) {
    for (const a of accounts) { invalidateToken(a); a._modelAccess = {}; a._needsLogin = false; a._needsLoginReason = ""; a._cooldownUntil = 0; a._cooldownReason = ""; }
    await refreshCliProfiles({ force: true }).catch(() => {});
    await refreshCatalog({ force: true }).catch(() => {});
    return sendJson(res, 200, { ok: true, accounts: accountsReport(), catalog: { count: catalog.models.length, source: catalog.source } });
  }
  return sendJson(res, 400, { error: 'send {"add":{...}}, {"login":{...}}, {"setActive":"<id>"}, {"switch":true}, {"remove":"<id>"}, {"pin":{...}}, {"refresh":true} or {"accounts":[...]}' });
}

// ===========================================================================
// ---- non-streaming chat helper (MCP + dashboard) ---------------------------
async function callModelChat({ model, prompt, system = "", max_tokens = 1024, temperature, sessionId = "mcp" }) {
  if (trialEnded()) throw new Error(`Databricks trial quota ended at ${trialEndIso()} — requests are blocked`);
  if (!model) throw new Error("model is required");
  if (!prompt) throw new Error("prompt is required");
  const messages = [];
  if (system) messages.push({ role: "system", content: system });
  messages.push({ role: "user", content: prompt });
  max_tokens = Math.min(Math.max(1, Number(max_tokens) || 1024), modelOutputLimit(model));
  const body = { model, messages, max_tokens, stream: false };
  if (Number.isFinite(Number(temperature))) body.temperature = Number(temperature);
  const rawBody = Buffer.from(JSON.stringify(body), "utf8");
  const tried = new Set();
  let account = selectAccount(sessionId, model, tried);
  if (!account) throw new Error("no Databricks account configured (add one to accounts.json or log in with the Databricks CLI)");
  let lastErr = null;
  const maxAttempts = Math.max(2, accounts.length + 1);
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const started = Date.now();
    try {
      const token = await resolveAccountToken(account);
      const target = upstreamTarget(account, "/v1/chat/completions");
      const headers = {
        "content-type": "application/json", accept: "application/json",
        authorization: `Bearer ${token}`,
        ...(account.orgId ? { "x-databricks-org-id": account.orgId } : {}),
        "content-length": String(rawBody.length),
      };
      const up = await upstreamRequest(target, { method: "POST", headers, body: rawBody });
      const text = await consumeBody(up);
      const status = up.statusCode;
      try { up.destroy(); } catch {}
      if (status >= 400) {
        const detail = snippet(text, 300);
        noteUpstreamError("mcp", `HTTP ${status}: ${detail}`, { status, model, attempt, account: account.id });
        if (status === 401) invalidateToken(account);
        if (status === 403 && /disabled for your workspace|PERMISSION_DENIED/i.test(text)) markModelAccess(account, model, "disabled");
        if (status === 429) markCooldown(account, 30000, "HTTP 429");
        lastErr = new Error(`HTTP ${status}: ${detail}`);
        tried.add(account.id);
        const next = pickNextAccount(sessionId, model, tried, account, { ignoreModelAccess: status === 403 });
        if (next) { account = next; continue; }
        throw lastErr;
      }
      const j = safeParseJson(text) || {};
      const u = parseUsageFromText(text);
      const msg = j?.choices?.[0]?.message || {};
      const outText = typeof msg.content === "string" ? msg.content : Array.isArray(msg.content) ? msg.content.map((p) => (typeof p?.text === "string" ? p.text : "")).join("") : "";
      if (u) {
        appendUsageRecord({
          t: Date.now(), m: model, a: account.id,
          i: u.prompt, o: u.completion, r: u.reasoning, c: u.cached,
          gm: 0, ttft: 0, sr: typeof msg.reasoning_content === "string" ? 1 : 0,
          ms: Math.max(0, Date.now() - started),
        });
      }
      return {
        model, account: account.id, text: outText,
        ...(typeof msg.reasoning_content === "string" ? { reasoning: msg.reasoning_content } : {}),
        ...(u ? { usage: { input: u.prompt, output: u.completion, reasoning: u.reasoning, cached: u.cached } } : {}),
        ...(j?.model ? { upstream_model: j.model } : {}),
      };
    } catch (e) {
      lastErr = e;
      if (/^HTTP /.test(String(e?.message || ""))) throw e;
      tried.add(account.id);
      const next = pickNextAccount(sessionId, model, tried, account, { ignoreModelAccess: true });
      if (!next) break;
      account = next;
    }
  }
  throw lastErr || new Error("chat failed");
}

// ===========================================================================
// ---- MCP endpoint (Streamable HTTP, JSON responses) ------------------------
// POST /mcp speaks JSON-RPC 2.0: initialize, tools/list, tools/call. Tools:
//   list_models  list the model catalog and which accounts can serve each id
//   chat         ask a Databricks model through the account pool
//   usage        token usage and estimated cost for a window
//   accounts     configured accounts (masked) and the active one
// ===========================================================================
const MCP_PROTOCOL = "2025-06-18";
function mcpTools() {
  return [
    {
      name: "list_models",
      description: "List the Databricks AI Gateway model ids available through databricks-proxy, with the accounts that can serve each one.",
      inputSchema: { type: "object", properties: {} },
    },
    {
      name: "chat",
      description: "Send a prompt to a Databricks model (for example system.ai.gpt-oss-120b) through databricks-proxy's account pool and return the reply text.",
      inputSchema: {
        type: "object",
        properties: {
          model: { type: "string", description: "Model id, e.g. system.ai.gpt-oss-120b" },
          prompt: { type: "string", description: "The user prompt" },
          system: { type: "string", description: "Optional system prompt" },
          max_tokens: { type: "number", description: "Maximum output tokens (default 1024)" },
          temperature: { type: "number", description: "Optional sampling temperature" },
        },
        required: ["model", "prompt"],
      },
    },
    {
      name: "usage",
      description: "Token usage and estimated cost summary for the proxy (windows: 24u, 24h, 7d, 30d, all).",
      inputSchema: { type: "object", properties: { window: { type: "string", enum: ["24u", "24h", "7d", "30d", "all"] } } },
    },
    {
      name: "accounts",
      description: "List the configured Databricks accounts (credentials masked) and the active account.",
      inputSchema: { type: "object", properties: {} },
    },
  ];
}
async function handleMcpCall(name, args = {}) {
  if (name === "list_models") {
    const ids = await refreshCatalog().catch(() => catalogModelsSync());
    return {
      models: ids.map((id) => ({
        id,
        name: modelDisplayName(id),
        family: modelFamily(id),
        available: catalogModelAvailable(id),
        disabled_reason: (catalog.disabled && catalog.disabled[id]) || null,
        accounts: accounts.filter((a) => !a._modelAccess || a._modelAccess[id] !== "disabled").map((a) => a.id),
      })),
    };
  }
  if (name === "chat") {
    return callModelChat({
      model: String(args?.model || ""),
      prompt: String(args?.prompt || ""),
      system: args?.system ? String(args.system) : "",
      max_tokens: Number(args?.max_tokens) || 1024,
      temperature: args?.temperature,
    });
  }
  if (name === "usage") {
    const w = ["24u", "24h", "7d", "30d", "all"].includes(String(args?.window)) ? String(args.window) : "24u";
    const r = usageReport();
    const st = r.windows[w] || r.windows["24u"];
    return { window: w, requests: st.requests, input: st.input, output: st.output, reasoning: st.reasoning, cached: st.cached, cachedPct: st.cachedPct, cost: st.cost, avgMs: st.avgMs, models: Object.keys(st.perModel || {}) };
  }
  if (name === "accounts") {
    return {
      active: store.active,
      accounts: accountsReport().map((a) => ({ id: a.id, label: a.label, host: a.hostLabel, kind: a.kind, active: a.active, cooling: a.cooling, liveSessions: a.liveSessions, needsLogin: a.needsLogin, today: a.today })),
    };
  }
  throw new Error(`unknown tool: ${name}`);
}
async function handleMcp(req, res) {
  if (req.method !== "POST") {
    try { res.writeHead(405, { "content-type": "application/json", allow: "POST", ...CORS_HEADERS }); res.end(JSON.stringify({ error: "use POST for MCP JSON-RPC" })); } catch {}
    return;
  }
  const raw = (await readBody(req)).toString("utf8");
  let msg;
  try { msg = JSON.parse(raw || "{}"); } catch { return sendJson(res, 400, { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } }); }
  const id = msg.id ?? null;
  const reply = (result) => sendJson(res, 200, { jsonrpc: "2.0", id, result });
  const rpcError = (code, message) => sendJson(res, 200, { jsonrpc: "2.0", id, error: { code, message } });
  const method = msg.method;
  if (method === "initialize") {
    return reply({
      protocolVersion: msg.params?.protocolVersion || MCP_PROTOCOL,
      capabilities: { tools: {} },
      serverInfo: { name: "databricks-proxy", version: VERSION },
      instructions: "Databricks AI Gateway models through the local databricks-proxy. Native function tools: databricks_proxy_list_models (model ids, availability, serving accounts), databricks_proxy_chat (ask a Databricks model: model, prompt, system?, max_tokens?), databricks_proxy_usage, databricks_proxy_accounts. Call them as ordinary function tools (e.g. databricks_proxy_list_models({})) — never write search(...), tools[...] or [tool()] as text.",
    });
  }
  if (method === "notifications/initialized" || method === "notifications/cancelled" || method === "notifications/progress") {
    try { res.writeHead(202, CORS_HEADERS); res.end(); } catch {}
    return;
  }
  if (method === "ping") return reply({});
  if (method === "tools/list") return reply({ tools: mcpTools() });
  if (method === "resources/list") return reply({ resources: [] });
  if (method === "prompts/list") return reply({ prompts: [] });
  if (method === "tools/call") {
    const name = msg.params?.name;
    const args = msg.params?.arguments || {};
    try {
      const out = await handleMcpCall(name, args);
      return reply({ content: [{ type: "text", text: JSON.stringify(out, null, 2) }], structuredContent: out });
    } catch (e) {
      return reply({ content: [{ type: "text", text: `Error: ${e?.message || e}` }], isError: true });
    }
  }
  return rpcError(-32601, `Method not found: ${method}`);
}

// ===========================================================================
// ---- proxy request handler -------------------------------------------------
async function proxyRequest(req, res, ctx) {
  const { pathAndQuery, rawBody, reqJson, wantsStream, model, sessionId, reqId, started, usageAcc } = ctx;
  const clientGoneRef = { value: false };
  res.on("close", () => { if (!res.writableEnded) clientGoneRef.value = true; });
  const noteUpstreamError = (kind, detail, extra = {}) => {
    const rec = recordError(kind, detail, { reqId, model, sessionId, ...extra });
    log(`[${reqId}] upstream ${rec.kind}${rec.status ? ` ${rec.status}` : ""}: ${rec.detail}${rec.attempt ? ` (attempt ${rec.attempt})` : ""}`);
    return rec;
  };

  const tried = new Set();
  let account = selectAccount(sessionId, model, tried);
  if (!account) {
    if (!accounts.length) await refreshCliProfiles({ force: true }).catch(() => {});
    account = selectAccount(sessionId, model, tried);
  }
  if (!account) {
    const payload = { error: { message: "databricks-proxy: no Databricks account configured. Add one to accounts.json, set DATABRICKS_HOST/DATABRICKS_TOKEN, or log in with `databricks auth login`.", type: "proxy_error", code: "no_account" } };
    if (wantsStream) { try { res.writeHead(503, { "content-type": "application/json", ...CORS_HEADERS }); res.end(JSON.stringify(payload)); } catch {} }
    else sendJson(res, 503, payload);
    return;
  }
  if (sessionId) pinSession(sessionId, account.id);
  const sessionAct = sessionId ? touchSession(sessionId, account.id, model) : null;
  if (sessionAct) sessionAct.active++;
  res.on("close", () => { if (sessionAct) sessionAct.active = Math.max(0, sessionAct.active - 1); });

  let servedAccountId = account.id;
  let usageRecorded = false;
  const recordUsageOnce = () => {
    if (usageRecorded) return;
    usageRecorded = true;
    const estimated = !usageAcc.sawUsage;
    const prompt = usageAcc.prompt || (estimated ? Math.ceil(rawBody.length / 4) : 0);
    const completion = usageAcc.completion || (estimated ? Math.ceil(usageAcc.chars / 4) : 0);
    if (!prompt && !completion) return;
    const ttft = usageAcc.firstTokenAt ? Math.max(0, usageAcc.firstTokenAt - started) : 0;
    const gm = usageAcc.firstTokenAt && usageAcc.lastTokenAt && usageAcc.tokenFrames >= 2
      ? Math.max(0, usageAcc.lastTokenAt - usageAcc.firstTokenAt) : 0;
    appendUsageRecord({
      t: Date.now(), m: model, a: servedAccountId,
      i: prompt, o: completion, r: usageAcc.reasoning, c: usageAcc.cached,
      gm, ttft, sr: usageAcc.sawReasoning ? 1 : 0,
      ms: Math.max(0, Math.round(Date.now() - started)),
      ...(estimated ? { est: 1 } : {}),
      ...(typeof usageAcc.usd === "number" ? { usd: usageAcc.usd } : {}),
    });
  };

  const streamId = wantsStream ? ++proxyState.streamSeq : null;
  if (streamId !== null) {
    proxyState.streams.set(streamId, { sessionId, account: account.id, status: null, attempts: 1, retries: 0, model, reqId, updated: Date.now() });
    res.on("close", () => { proxyState.streams.delete(streamId); proxyState.updated = Date.now(); });
  }

  let earlyStream = false;
  let dataCommitted = false;
  let streamEnded = false;
  let keepaliveTimer = null;
  let earlyHeaderTimer = null;
  const stopKeepalive = () => { if (keepaliveTimer) { clearInterval(keepaliveTimer); keepaliveTimer = null; } };
  const stopEarlyHeaderTimer = () => { if (earlyHeaderTimer) { clearTimeout(earlyHeaderTimer); earlyHeaderTimer = null; } };
  const stopTimers = () => { stopEarlyHeaderTimer(); stopKeepalive(); };
  const ensureStreamHeaders = (upHeaders, retryCount) => {
    if (res.headersSent) return;
    stopEarlyHeaderTimer();
    const headers = pickResponseHeaders(upHeaders || {}, retryCount || 0);
    headers["content-type"] = "text/event-stream";
    try { res.writeHead(200, headers); } catch {}
  };
  const startEarlyStream = () => {
    if (!wantsStream || earlyStream || res.headersSent || dataCommitted) return;
    try {
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache", "x-accel-buffering": "no" });
      earlyStream = true;
      keepaliveTimer = setInterval(() => {
        if (clientGoneRef.value || streamEnded || dataCommitted) { stopKeepalive(); return; }
        try { res.write(": keepalive\n\n"); } catch {}
      }, KEEPALIVE_MS);
      try { keepaliveTimer.unref?.(); } catch {}
      log(`early SSE headers sent (keepalive active) to prevent client header timeout`);
    } catch {}
  };
  const endStream = () => {
    if (streamEnded) return;
    streamEnded = true;
    stopTimers();
    try { res.end(); } catch {}
  };
  if (wantsStream) {
    earlyHeaderTimer = setTimeout(() => { earlyHeaderTimer = null; startEarlyStream(); }, EARLY_HEADER_MS);
    try { earlyHeaderTimer.unref?.(); } catch {}
  }

  let lastStatus = null;
  let lastStatusBody = null;
  let lastFailure = "unknown";
  let hardFailures = 0;
  let rlStreak = 0;
  let attemptsUsed = 0;
  const rlDeadline = Date.now() + RL_BUDGET_MS;

  const retryPause = async (ms, attempt) => {
    if (streamId !== null) {
      const s = proxyState.streams.get(streamId);
      if (s) { s.retries = Math.max(s.retries, attempt); s.updated = Date.now(); }
      proxyState.updated = Date.now();
    }
    await sleep(ms);
  };

  for (let attempt = 1; ; attempt++) {
    attemptsUsed = attempt;
    servedAccountId = account.id;
    if (streamId !== null) {
      const s = proxyState.streams.get(streamId);
      if (s) { s.attempts = attempt; s.retries = attempt - 1; s.model = model; s.account = account.id; s.updated = Date.now(); }
      proxyState.updated = Date.now();
    }
    if (clientGoneRef.value) { stopTimers(); return; }
    const retryCount = attempt - 1;
    let up = null;
    try {
      let token;
      try {
        token = await resolveAccountToken(account);
      } catch (e) {
        account._needsLogin = true;
        account._needsLoginReason = String(e?.message || e);
        noteUpstreamError("auth", `token unavailable for ${account.id}: ${account._needsLoginReason}`, { attempt, account: account.id, model, sessionId, reqId });
        tried.add(account.id);
        const next = pickNextAccount(sessionId, model, tried, account);
        if (next) { account = next; continue; }
        lastStatus = 401;
        lastStatusBody = JSON.stringify({ error: { message: `databricks-proxy: no token for account ${account.id}: ${account._needsLoginReason}`, type: "proxy_error", code: "no_token" } });
        lastFailure = `token unavailable for ${account.id}`;
        break;
      }
      const target = upstreamTarget(account, pathAndQuery);
      const reqHeaders = buildForwardHeaders(req.headers, {
        authorization: `Bearer ${token}`,
        ...(account.orgId ? { "x-databricks-org-id": account.orgId } : {}),
      });
      if (rawBody.length > 0) reqHeaders["content-length"] = String(rawBody.length);
      up = await upstreamRequest(target, { method: req.method, headers: reqHeaders, body: rawBody.length > 0 ? rawBody : undefined });
      lastStatus = up.statusCode;
      if (streamId !== null) {
        const s = proxyState.streams.get(streamId);
        if (s) { s.status = up.statusCode; s.account = account.id; s.updated = Date.now(); }
        proxyState.updated = Date.now();
      }

      if (lastStatus >= 400) {
        const text = await consumeBody(up);
        try { up.destroy(); } catch {}
        lastStatusBody = text;
        lastFailure = `status ${lastStatus}: ${snippet(text)}`;
        noteUpstreamError("http", lastFailure, { status: lastStatus, attempt, account: account.id, model, sessionId, reqId });
        if (lastStatus === 401) {
          if (account.profile && !tried.has(`refresh:${account.id}`)) {
            tried.add(`refresh:${account.id}`);
            invalidateToken(account);
            log(`attempt ${attempt}: 401 on ${account.id} — refreshing CLI token`);
            continue;
          }
          tried.add(account.id);
          const next = pickNextAccount(sessionId, model, tried, account);
          if (next) { log(`attempt ${attempt}: 401 on ${account.id} — trying ${next.id}`); account = next; continue; }
          break;
        }
        if (lastStatus === 403 && /disabled for your workspace|PERMISSION_DENIED/i.test(text)) {
          markModelAccess(account, model, "disabled");
          tried.add(account.id);
          const next = pickNextAccount(sessionId, model, tried, account);
          if (next) { log(`attempt ${attempt}: model ${model} disabled on ${account.id} — trying ${next.id}`); account = next; continue; }
          break;
        }
        if (lastStatus === 429 || lastStatus === 408 || lastStatus >= 500) {
          const wait0 = parseRetryAfterMs(up.headers["retry-after"]);
          if (lastStatus === 429) {
            const cooldown = wait0 || 30000;
            markCooldown(account, cooldown, "HTTP 429");
            tried.add(account.id);
            const next = pickNextAccount(sessionId, model, tried, account);
            const wait = wait0 || rateLimitBackoffMs(rlStreak++);
            if (Date.now() + wait >= rlDeadline) { log(`attempt ${attempt}: ${lastFailure} — rate-limit budget exhausted`); break; }
            log(`attempt ${attempt}: ${lastFailure} — rate-limited, retrying in ${Math.round(wait / 1000)}s${next ? ` on ${next.id}` : ""}`);
            await retryPause(wait, attempt);
            if (next) account = next;
            continue;
          }
          hardFailures++;
          if (hardFailures > MAX_RETRIES) break;
          tried.add(account.id);
          const next = pickNextAccount(sessionId, model, tried, account);
          await retryPause(wait0 || backoffMs(retryCount), attempt);
          if (next) account = next;
          continue;
        }
        log(`attempt ${attempt}: ${lastFailure}`);
        break;
      }

      const ct = String(up.headers["content-type"] || "");

      // Non-streaming: pass bytes through as-is.
      if (!wantsStream) {
        stopTimers();
        const headers = pickResponseHeaders(up.headers, retryCount);
        res.writeHead(lastStatus, headers);
        const readUp = makeReader(up);
        let bodyText = "";
        for (;;) {
          const chunk = await readUp(IDLE_MS);
          if (chunk === null) break;
          if (clientGoneRef.value) { try { up.destroy(); } catch {} break; }
          if (bodyText.length < 2000000) bodyText += chunk.toString("utf8");
          res.write(chunk);
        }
        res.end();
        try { up.destroy(); } catch {}
        if (lastStatus >= 200 && lastStatus < 300) {
          const u = parseUsageFromText(bodyText);
          if (u) {
            usageAcc.prompt = u.prompt; usageAcc.completion = u.completion;
            usageAcc.reasoning = u.reasoning; usageAcc.cached = u.cached; usageAcc.sawUsage = true;
          }
          recordUsageOnce();
        }
        log(`req ${pathAndQuery}: proxied non-stream ${lastStatus} in ${Date.now() - started}ms acct=${servedAccountId}`);
        return;
      }

      // Stream wanted but upstream answered non-SSE (bulk JSON → one SSE chunk).
      if (!ct.toLowerCase().includes("text/event-stream")) {
        const text = await consumeBody(up);
        try { up.destroy(); } catch {}
        let payload = null;
        if (lastStatus >= 200 && lastStatus < 300) {
          const j = safeParseJson(text);
          payload = j ? bulkToChunkJSON(j) : null;
        }
        if (payload !== null) {
          stopTimers();
          ensureStreamHeaders(up.headers, retryCount);
          dataCommitted = true;
          res.write(`data: ${payload}\n\n`);
          res.write("data: [DONE]\n\n");
          endStream();
          const u = parseUsageFromText(text);
          if (u) { usageAcc.prompt = u.prompt; usageAcc.completion = u.completion; usageAcc.reasoning = u.reasoning; usageAcc.cached = u.cached; usageAcc.sawUsage = true; }
          recordUsageOnce();
          log(`req ${pathAndQuery}: bulk-JSON converted to SSE, done in ${Date.now() - started}ms`);
          return;
        }
        lastFailure = `stream wanted but upstream ct=${ct} status=${lastStatus}: ${snippet(text)}`;
        noteUpstreamError("content-type", lastFailure, { status: lastStatus, attempt, account: account.id, model, sessionId, reqId });
        hardFailures++;
        if (hardFailures > MAX_RETRIES) break;
        await retryPause(backoffMs(retryCount), attempt);
        continue;
      }

      // ---- SSE validation path ----
      const ev = makeEventizer();
      const decoder = new TextDecoder();
      const readUp = makeReader(up);
      const buffered = [];
      let sawFinish = false, sawDone = false, sawData = false, drops = 0, attemptCommitted = false, responsesStream = false, wroteDone = false;
      let failure = null;
      const pushEvent = (raw) => {
        const data = eventData(raw);
        noteUsageEvent(usageAcc, data);
        if (data === "[DONE]") {
          sawDone = true;
          if (!BUFFER_UNTIL_COMPLETE && attemptCommitted && !wroteDone) {
            wroteDone = true;
            try { res.write("data: [DONE]\n\n"); } catch {}
          }
          return;
        }
        const verdict = analyzeEvent(data);
        if (verdict.kind === "invalid") {
          if (!attemptCommitted) { failure = { kind: "stream", detail: `invalid event pre-commit: ${verdict.reason}: ${snippet(data)}` }; return; }
          drops++;
          log(`POST-commit DROP (${verdict.reason}): ${snippet(data)}`);
          return;
        }
        if (isResponsesEvent(data)) responsesStream = true;
        if (isErrorPayload(data) && !attemptCommitted) { failure = { kind: "stream", detail: `error event pre-commit: ${snippet(data)}` }; return; }
        if (terminalOf(data)) sawFinish = true;
        sawData = true;
        const outRaw = verdict.kind === "repair" ? `data: ${verdict.text}` : raw;
        if (BUFFER_UNTIL_COMPLETE) {
          buffered.push(outRaw);
        } else {
          if (!attemptCommitted) {
            attemptCommitted = true;
            dataCommitted = true;
            ensureStreamHeaders(up.headers, retryCount);
            stopTimers();
          }
          try { res.write(outRaw + "\n\n"); } catch {}
        }
      };
      for (;;) {
        let chunk;
        try { chunk = await readUp(IDLE_MS); } catch (e) { failure = { kind: "stream", detail: `stream read failed: ${e?.message || e}` }; break; }
        if (chunk === null) break;
        const text = decoder.decode(chunk, { stream: true });
        for (const raw of ev.feed(text)) { pushEvent(raw); if (failure || sawDone) break; }
        if (failure || sawDone) break;
        if (clientGoneRef.value) { failure = { kind: "stream", detail: "client closed the connection" }; break; }
      }
      if (!failure && !sawDone) {
        for (const raw of ev.flush()) { pushEvent(raw); if (failure) break; }
      }
      try { up.destroy(); } catch {}
      if (!failure && !sawData && !sawFinish) failure = { kind: "stream", detail: "empty stream (no events)" };
      if (!failure) {
        if (BUFFER_UNTIL_COMPLETE) {
          stopTimers();
          ensureStreamHeaders(up.headers, retryCount);
          for (const raw of buffered) { try { res.write(raw + "\n\n"); } catch {} }
          dataCommitted = true;
        } else if (!attemptCommitted) {
          ensureStreamHeaders(up.headers, retryCount);
          dataCommitted = true;
        }
        if (!responsesStream && !sawFinish) {
          try {
            res.write(`data: ${JSON.stringify({ id: `chatcmpl-proxy-${reqId}`, object: "chat.completion.chunk", created: Math.floor(Date.now() / 1000), model, choices: [{ index: 0, delta: {}, finish_reason: "stop" }] })}\n\n`);
          } catch {}
        }
        if (BUFFER_UNTIL_COMPLETE || !wroteDone) {
          wroteDone = true;
          try { res.write("data: [DONE]\n\n"); } catch {}
        }
        endStream();
        recordUsageOnce();
        log(`req ${pathAndQuery}: stream done retries=${retryCount} drops=${drops} sawFinish=${sawFinish} sawDone=${sawDone} acct=${servedAccountId} in ${Date.now() - started}ms`);
        return;
      }
      if (!BUFFER_UNTIL_COMPLETE && attemptCommitted) {
        const msg = `databricks-proxy: upstream stream interrupted — ${failure.detail}`;
        try { res.write(`data: ${JSON.stringify({ error: { message: msg, type: "proxy_error" } })}\n\n`); res.write("data: [DONE]\n\n"); } catch {}
        endStream();
        recordUsageOnce();
        log(`req ${pathAndQuery}: stream interrupted post-commit: ${failure.detail}`);
        return;
      }
      lastFailure = failure.detail;
      noteUpstreamError(failure.kind, lastFailure, { attempt, account: account.id, model, sessionId, reqId });
      if (/rate.?limit|429|too many requests|quota/i.test(failure.detail)) {
        const wait = rateLimitBackoffMs(rlStreak++);
        if (Date.now() + wait >= rlDeadline) break;
        await retryPause(wait, attempt);
        continue;
      }
      hardFailures++;
      if (hardFailures > MAX_RETRIES) break;
      await retryPause(backoffMs(retryCount), attempt);
      continue;
    } catch (e) {
      lastFailure = `connection: ${e?.message || e}`;
      noteUpstreamError("connection", lastFailure, { attempt, account: account.id, model, sessionId, reqId });
      try { up?.destroy(); } catch {}
      hardFailures++;
      if (hardFailures > MAX_RETRIES) break;
      tried.add(account.id);
      const next = pickNextAccount(sessionId, model, tried, account);
      await retryPause(backoffMs(retryCount), attempt);
      if (next) account = next;
      continue;
    }
  }

  // Give up: surface the real upstream error (or an SSE error event when the
  // headers were already sent for an early stream).
  stopTimers();
  if (res.headersSent) {
    const msg = `databricks-proxy: giving up after ${attemptsUsed} attempt(s) — ${lastFailure}`;
    try {
      res.write(`data: ${JSON.stringify({ error: { message: msg, type: "proxy_error", code: "proxy_retries_exhausted" } })}\n\n`);
      res.write("data: [DONE]\n\n");
    } catch {}
    endStream();
    return;
  }
  const status = lastStatus && lastStatus >= 400 ? lastStatus : 502;
  const body = lastStatusBody || JSON.stringify({ error: { message: `databricks-proxy: ${lastFailure}`, type: "proxy_error", code: "proxy_retries_exhausted" } });
  try {
    res.writeHead(status, { "content-type": lastStatusBody ? "application/json" : "text/plain", ...CORS_HEADERS });
    res.end(body);
  } catch {}
}

async function handle(req, res) {
  const started = Date.now();
  const pathAndQuery = req.url || "/";
  const url = new URL(pathAndQuery, `http://${LISTEN_HOST}`);
  const pathname = url.pathname;

  if (req.method === "OPTIONS") {
    try {
      res.writeHead(204, {
        "access-control-allow-origin": "*",
        "access-control-allow-methods": "GET, POST, OPTIONS",
        "access-control-allow-headers": "content-type, authorization, x-opencode-session-id",
        "access-control-max-age": "600",
      });
      res.end();
    } catch {}
    return;
  }
  if (pathname === "/healthz" || pathname === "/healthz/") {
    res.writeHead(200, { "content-type": "text/plain" });
    res.end("databricks-proxy OK");
    return;
  }
  if (pathname === "/accounts/reveal") {
    const origin = req.headers.origin || "";
    const ra = req.socket.remoteAddress || "";
    if (!["127.0.0.1", "::1", "::ffff:127.0.0.1"].includes(ra) || /^https?:\/\//i.test(origin)) return sendJson(res, 403, { error: "not available to this origin" });
    const slot = Number(url.searchParams.get("slot"));
    if (!Number.isInteger(slot) || slot < 1 || slot > accounts.length) return sendJson(res, 404, { error: "no such account" });
    const acc = accounts[slot - 1];
    return sendJson(res, 200, { slot, id: acc.id, kind: acc.token ? "pat" : "profile", key: acc.token || acc.profile }, { "access-control-allow-origin": origin || "null" });
  }
  if (pathname === "/accounts" || pathname === "/accounts/") { await handleAccountsRoute(req, res, url); return; }
  if (pathname === "/usage/series" || pathname === "/usage/series/") {
    const win = String(url.searchParams.get("window") || "24h");
    const bucket = Number(url.searchParams.get("bucket")) || 0;
    const slotRaw = url.searchParams.get("account");
    const accId = slotRaw === null || slotRaw === "" ? undefined : slotRaw;
    return sendJson(res, 200, seriesReport(win, bucket, accId));
  }
  if (pathname === "/usage" || pathname === "/usage/") return sendJson(res, 200, usageReport());
  if (pathname === "/status" || pathname === "/status/") return sendJson(res, 200, statusReport());
  if (pathname === "/mcp" || pathname === "/mcp/") { await handleMcp(req, res); return; }
  if (pathname === "/v1/models" || pathname === "/v1/models/") {
    const ids = await refreshCatalog().catch(() => catalogModelsSync());
    return sendJson(res, 200, {
      object: "list",
      data: ids.map((id) => {
        const info = opencodeModelInfo(id);
        const lim = modelLimits(id);
        return {
          id, object: "model", created: 0, owned_by: "databricks",
          name: info.name, family: info.family, context_length: lim.context, max_output_tokens: lim.output,
          available: catalogModelAvailable(id),
          disabled_reason: (catalog.disabled && catalog.disabled[id]) || null,
          accounts: accounts.filter((a) => !a._modelAccess || a._modelAccess[id] !== "disabled").map((a) => a.id),
        };
      }),
    });
  }
  if (pathname.startsWith("/v1/models/")) {
    const id = decodeURIComponent(pathname.slice("/v1/models/".length));
    const ids = await refreshCatalog().catch(() => catalogModelsSync());
    if (!ids.includes(id)) return sendJson(res, 404, { error: { message: `unknown model ${id}`, type: "invalid_request_error", code: "model_not_found" } });
    const info = opencodeModelInfo(id);
    const lim = modelLimits(id);
    return sendJson(res, 200, { id, object: "model", created: 0, owned_by: "databricks", name: info.name, family: info.family, context_length: lim.context, max_output_tokens: lim.output, available: catalogModelAvailable(id), disabled_reason: (catalog.disabled && catalog.disabled[id]) || null, accounts: accounts.filter((a) => !a._modelAccess || a._modelAccess[id] !== "disabled").map((a) => a.id) });
  }
  if (pathname === "/models/probe" || pathname === "/models/probe/") {
    if (req.method !== "POST") return sendJson(res, 405, { error: "method not allowed" });
    const r = await probeModels().catch((e) => ({ ok: false, message: String(e?.message || e) }));
    return sendJson(res, r.ok ? 200 : 400, r);
  }

  // Databricks trial quota end-of-life: block every upstream request for all
  // accounts once the cutoff has passed.
  if (trialEnded()) {
    return sendJson(res, 403, {
      error: {
        message: `databricks-proxy: Databricks trial quota ended at ${trialEndIso()} — requests are blocked.`,
        type: "proxy_error",
        code: "trial_expired",
      },
    });
  }

  proxyState.active++;
  proxyState.updated = Date.now();
  res.on("close", () => { proxyState.active = Math.max(0, proxyState.active - 1); proxyState.updated = Date.now(); });

  let rawBody = await readBody(req);
  let reqJson = null;
  let wantsStream = false;
  let model = "?";
  try {
    reqJson = JSON.parse(rawBody.toString("utf8"));
    wantsStream = reqJson?.stream === true;
    model = reqJson?.model || "?";
  } catch {}

  // Ask the upstream for token counts on streaming chat calls (usage accounting).
  if (wantsStream && reqJson && typeof reqJson === "object" && !Array.isArray(reqJson) && /\/chat\/completions\/?$/.test(pathname)) {
    if (!reqJson.stream_options || typeof reqJson.stream_options !== "object") reqJson.stream_options = {};
    if (reqJson.stream_options.include_usage !== true) {
      reqJson.stream_options.include_usage = true;
      rawBody = Buffer.from(JSON.stringify(reqJson), "utf8");
    }
  }
  // Clamp output-token caps to the model's real limit: Databricks rejects
  // max_tokens above max_output_tokens ("max_tokens (32768) cannot exceed 25000").
  if (reqJson && typeof reqJson === "object" && !Array.isArray(reqJson) && model && model !== "?") {
    const maxOut = modelOutputLimit(model);
    let clamped = false;
    for (const key of ["max_tokens", "max_completion_tokens", "max_output_tokens"]) {
      if (Number.isFinite(reqJson[key]) && reqJson[key] > maxOut) {
        reqJson[key] = maxOut;
        clamped = true;
      }
    }
    if (clamped) {
      rawBody = Buffer.from(JSON.stringify(reqJson), "utf8");
      log(`clamped output tokens for ${model} to ${maxOut}`);
    }
  }
  // Strip "pattern" from tool schemas: some models reject it
  // ("Invalid JSON schema - the \"pattern\" keyword is not supported").
  if (reqJson && typeof reqJson === "object" && !Array.isArray(reqJson)) {
    const stats = sanitizeToolSchemas(reqJson);
    const removed = Object.values(stats).reduce((a, b) => a + b, 0);
    if (removed > 0) {
      rawBody = Buffer.from(JSON.stringify(reqJson), "utf8");
      log(`stripped ${removed} "pattern" keyword(s) from tool schemas for ${model}`);
    }
  }

  const sessionId = String(req.headers["x-opencode-session-id"] || req.headers["x-opencode-session"] || req.headers["x-session-id"] || "") || null;
  proxyState.reqSeq = (proxyState.reqSeq || 0) + 1;
  const reqId = `r${proxyState.reqSeq.toString(36)}-${Date.now().toString(36).slice(-4)}`;
  const toolNames = Array.isArray(reqJson?.tools)
    ? reqJson.tools.map((t) => t?.function?.name || t?.name || "").filter(Boolean)
    : [];
  log(`req ${req.method} ${pathAndQuery} rid=${reqId} model=${model} stream=${wantsStream} bytes=${rawBody.length} session=${sessionId || "-"}${toolNames.length ? ` tools=[${toolNames.join(",")}]` : ""}`);

  const usageAcc = newUsageAcc();
  await proxyRequest(req, res, {
    pathAndQuery, rawBody, reqJson, wantsStream, model, sessionId, reqId, started, usageAcc,
  });
}

// ===========================================================================
// ---- proxy server ----------------------------------------------------------
async function startServer(port, mode) {
  const server = createServer();
  server.on("request", (req, res) => {
    handle(req, res).catch((err) => {
      log(`handler crash: ${err?.stack || err}`);
      try { if (!res.headersSent) res.writeHead(502, { "content-type": "text/plain" }); res.end(`databricks-proxy error: ${err?.message || err}`); } catch {}
    });
  });
  server.on("checkContinue", (req, res) => {
    try { res.writeContinue(); } catch {}
    handle(req, res).catch(() => {});
  });
  server.on("clientError", (err, socket) => {
    try { socket.end("HTTP/1.1 400 Bad Request\r\n\r\n"); } catch {}
  });

  let listenRetryTimer = null;
  let shuttingDown = false;
  const scheduleListenRetry = () => {
    if (shuttingDown || listenRetryTimer) return;
    listenRetryTimer = setTimeout(() => { listenRetryTimer = null; if (!shuttingDown) listen(); }, 5000);
    try { listenRetryTimer.unref?.(); } catch {}
  };
  const shutdown = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    if (listenRetryTimer) { clearTimeout(listenRetryTimer); listenRetryTimer = null; }
    try { server.closeAllConnections?.(); } catch {}
    try { server.close(() => {}); } catch {}
  };
  server.__dbShutdown = shutdown;

  // hot-reload safety: close a previous instance first
  try {
    const prev = globalThis.__databricksProxyServer;
    globalThis.__databricksProxyServer = null;
    if (prev && prev !== server) {
      try { prev.__dbShutdown?.(); } catch {}
      try { prev.closeAllConnections?.(); } catch {}
      await new Promise((resolve) => { try { prev.close(resolve); } catch { resolve(); } });
    }
  } catch {}
  globalThis.__databricksProxyServer = server;

  const listen = () => {
    if (shuttingDown) return;
    server.listen(port, LISTEN_HOST, () => {
      if (listenRetryTimer) { clearTimeout(listenRetryTimer); listenRetryTimer = null; }
      log(`listening (${mode}) on http://${LISTEN_HOST}:${port} -> databricks AI Gateway (${accounts.length} account(s))`);
    });
  };
  server.on("error", (err) => {
    if (shuttingDown) return;
    if (err && err.code === "EADDRINUSE") {
      log(`port ${port} busy — retrying every 5s (another databricks-proxy instance may be serving; takeover on release)`);
      scheduleListenRetry();
    } else log(`server error: ${err?.stack || err}`);
  });
  listen();

  // Bun crash-proofing: an unhandled rejection in a plugin can kill the whole
  // opencode server — swallow and log instead.
  if (!globalThis.__databricksProxyCrashGuards) {
    globalThis.__databricksProxyCrashGuards = true;
    process.on("unhandledRejection", (reason) => {
      try { log(`swallowed unhandledRejection: ${(reason && (reason.stack || reason.message)) || reason}`); } catch {}
    });
    process.on("uncaughtException", (err) => {
      try { log(`swallowed uncaughtException: ${(err && (err.stack || err.message)) || err}`); } catch {}
    });
  }
  return server;
}

// ===========================================================================
// ---- OpenCode V2 provider registration --------------------------------------
// ===========================================================================
function providerConfigObject(port, models = catalogModelsSync()) {
  const out = {
    providers: {
      [PROVIDER_ID]: {
        name: "Databricks",
        package: CHAT_PACKAGE,
        settings: {
          baseURL: `http://127.0.0.1:${port}/v1`,
          apiKey: "databricks-proxy-local",
          timeout: 1800000,
          headerTimeout: 600000,
          chunkTimeout: 600000,
        },
        models: {},
      },
    },
  };
  for (const id of models) {
    const info = opencodeModelInfo(id);
    const entry = {
      name: info.name,
      cost: info.cost,
      capabilities: { tools: true, input: info.input, output: info.output },
      limit: { context: info.context, output: info.outputLimit },
      variants: info.variants,
    };
    if (!catalogModelAvailable(id)) entry.disabled = true;
    out.providers[PROVIDER_ID].models[id] = entry;
  }
  return out;
}

async function registerProvider(ctx, port) {
  if (String(process.env.DATABRICKS_PROXY_NO_REGISTER || "") === "1") return false;
  if (!ctx?.provider?.transform) return false;
  let mod;
  try {
    mod = await import("@opencode/plugin");
  } catch (e) {
    log(`@opencode/plugin import failed (provider not auto-registered): ${e?.message || e}`);
    return false;
  }
  const Model = mod.Model || mod.default?.Model;
  const Provider = mod.Provider || mod.default?.Provider;
  if (!Model?.Info?.default || !Provider?.Info?.empty) {
    log("provider auto-registration unavailable (Model/Provider helpers missing)");
    return false;
  }
  const models = catalogModelsSync();
  if (!models.length) return false;
  const providerID = PROVIDER_ID;
  const baseURL = `http://127.0.0.1:${port}/v1`;
  const providerInfo = {
    ...Provider.Info.empty(providerID),
    name: "Databricks",
    activation: "enabled",
    package: CHAT_PACKAGE,
    settings: {
      baseURL,
      apiKey: "databricks-proxy-local",
      timeout: 1800000,
      headerTimeout: 600000,
      chunkTimeout: 600000,
    },
  };
  const modelInfos = models.map((id) => {
    const info = opencodeModelInfo(id);
    const m = Model.Info.default(providerID, Model.ID.make(info.slug));
    m.name = info.name;
    m.family = info.family;
    m.capabilities = { tools: true, input: info.input, output: info.output };
    m.limit = { context: info.context, output: info.outputLimit };
    m.cost = info.cost;
    m.status = "active";
    m.enabled = catalogModelAvailable(id);
    m.variants = info.variants;
    return m;
  });
  try {
    await ctx.provider.transform((editor) => {
      const existing = editor.get(providerID);
      if (existing) {
        editor.update(providerID, (p) => {
          p.name = providerInfo.name;
          p.activation = "enabled";
          p.package = CHAT_PACKAGE;
          p.settings = { ...(p.settings || {}), ...providerInfo.settings };
        });
        editor.models.set(providerID, modelInfos);
      } else {
        editor.add({ info: providerInfo, models: modelInfos });
      }
    });
    log(`registered OpenCode provider "${providerID}" with ${modelInfos.length} model(s) at ${baseURL}`);
    return true;
  } catch (e) {
    log(`provider registration failed: ${e?.stack || e}`);
    return false;
  }
}

// ===========================================================================
// ---- desktop panel RPC + plugin export --------------------------------------
// The Desktop tab (gui/) reads the same reports as the HTTP routes over the
// server RPC instead of a loopback fetch. All runtime state lives in
// globalThis.__databricks* slots, so handlers work across plugin reloads.
// ===========================================================================
const rpcSchema = { type: "object", additionalProperties: true };

export const DatabricksRpc = {
  id: "databricks.panel",
  events: {},
  methods: {
    status: { input: rpcSchema, output: rpcSchema },
    usage: { input: rpcSchema, output: rpcSchema },
    series: { input: rpcSchema, output: rpcSchema },
    accounts: { input: rpcSchema, output: rpcSchema },
    addAccount: { input: rpcSchema, output: rpcSchema },
    logoutAccount: { input: rpcSchema, output: rpcSchema },
    setActiveAccount: { input: rpcSchema, output: rpcSchema },
    switchAccount: { input: rpcSchema, output: rpcSchema },
    refresh: { input: rpcSchema, output: rpcSchema },
    probeModels: { input: rpcSchema, output: rpcSchema },
  },
};

export default {
  id: "databricks-proxy",
  async setup(ctx) {
    const port = Number(process.env.DATABRICKS_PROXY_PORT) || PORT_DEFAULT;
    const jsonSafe = (value) => JSON.parse(JSON.stringify(value));
    try {
      if (ctx?.rpc?.register) {
        await ctx.rpc.register(DatabricksRpc, {
          status: async () => {
            await refreshCliProfiles().catch(() => {});
            return jsonSafe(statusReport());
          },
          usage: async () => jsonSafe(usageReport()),
          series: async (input) => {
            const report = panelSeriesReport(input?.window, input?.bins);
            return report ? jsonSafe(report) : {};
          },
          accounts: async () => {
            await refreshCliProfiles().catch(() => {});
            return jsonSafe({
              active: store.active,
              defaultHost: store.defaultHost,
              accounts: accountsReport(),
              pins: [...sessionPins].map(([session, account]) => ({ session, account })),
            });
          },
          addAccount: async (input) => {
            const i = input || {};
            if (i.token || (i.host && !i.login)) {
              const entry = i.add && typeof i.add === "object" ? i.add : i;
              return jsonSafe(addAccountEntry(entry));
            }
            if (i.login || (!i.name && !i.token)) return jsonSafe(startCliLogin(i));
            return jsonSafe(addAccountEntry(i));
          },
          logoutAccount: async (input) => jsonSafe(removeAccount(input?.account || input?.id || input?.remove || input?.logout || "")),
          setActiveAccount: async (input) => jsonSafe(setActiveAccount(input?.account || input?.id || "")),
          switchAccount: async (input) => {
            const id = input?.account || input?.id || (typeof input?.switch === "string" ? input.switch : "");
            return jsonSafe(id && id !== "next" ? setActiveAccount(id) : rotateActiveAccount());
          },
          refresh: async () => {
            for (const a of accounts) { invalidateToken(a); a._modelAccess = {}; a._needsLogin = false; a._needsLoginReason = ""; a._cooldownUntil = 0; a._cooldownReason = ""; }
            await refreshCliProfiles({ force: true }).catch(() => {});
            await refreshCatalog({ force: true }).catch(() => {});
            return jsonSafe({ ok: true, accounts: accountsReport(), catalog: { count: catalog.models.length, source: catalog.source, disabled: Object.keys(catalog.disabled || {}).length } });
          },
          probeModels: async (input) => jsonSafe(await probeModels({ concurrency: Number(input?.concurrency) || 4 })),
        });
      }
    } catch (e) {
      log(`could not register the RPC surface: ${e?.stack || e}`);
    }
    refreshCliProfiles().catch((e) => dbg(`CLI profile scan: ${e?.message || e}`));
    startServer(port, "plugin").catch((e) => log(`startServer failed: ${e?.stack || e}`));
    refreshCatalog().then(() => registerProvider(ctx, port)).catch((e) => log(`catalog/register failed: ${e?.stack || e}`));
    return async () => { saveAccounts(); };
  },
};

export const __test = {
  TRIAL_END_MS, trialEnded, catalogModelAvailable, classifyModelProbe,
  modelDisplayName, modelFamily, modelLimits, modelOutputLimit, opencodeModelInfo, providerConfigObject,
  sanitizeToolSchemas, stripPatternKeyword,
  analyzeEvent, eventData, makeEventizer, bulkToChunkJSON, terminalOf, isErrorPayload, parseUsageFromText,
  upstreamTarget, accountBase, PRICING, FALLBACK_MODELS,
};

const isMain = import.meta.main ?? (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url));
if (isMain) {
  const args = process.argv.slice(2);
  const portIdx = args.indexOf("--port");
  const port = Number(portIdx >= 0 ? args[portIdx + 1] : process.env.DATABRICKS_PROXY_PORT) || PORT_DEFAULT;
  if (args.includes("--list-models")) {
    quietLogs = true;
    refreshCatalog().then((models) => { for (const id of models) console.log(id); process.exit(0); }).catch(() => process.exit(1));
  } else if (args.includes("--probe-models")) {
    quietLogs = true;
    (async () => {
      await refreshCliProfiles({ force: true }).catch(() => {});
      const cIdx = args.indexOf("--concurrency");
      const r = await probeModels({ concurrency: cIdx >= 0 ? Number(args[cIdx + 1]) || 4 : 4 });
      process.stdout.write(JSON.stringify(r, null, 2) + "\n");
      process.exit(r.ok ? 0 : 1);
    })().catch((e) => { console.error(String(e?.message || e)); process.exit(1); });
  } else if (args.includes("--emit-provider")) {
    quietLogs = true;
    refreshCatalog().then(() => {
      process.stdout.write(JSON.stringify(providerConfigObject(port, catalogModelsSync()), null, 2) + "\n");
      process.exit(0);
    }).catch(() => process.exit(1));
  } else {
    refreshCliProfiles().catch(() => {});
    refreshCatalog().catch(() => {});
    startServer(port, "standalone").catch((e) => log(`startServer failed: ${e?.stack || e}`));
  }
}
