// Turns the proxy's payloads into what the tab draws. Pure: no UI, no clock of
// its own. Every missing field is treated as zero so a half-loaded report
// renders a quiet page instead of throwing.
const { fmtTokens, fmtCost, displayName, familyOf } = require("./format");

const ZERO = Object.freeze({
  requests: 0, input: 0, output: 0, reasoning: 0, cached: 0, estimated: 0, cost: 0,
  avgTps: 0, meanTps: 0, lastTps: 0, medTps: 0, tpsN: 0, ttftMs: 0, ttftN: 0, avgMs: 0,
  cachedReal: 0, inputReal: 0, cachedPct: 0,
});

function num(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

// One usage stat block (a window total or a model's row) with every field numeric.
function statOf(value) {
  const out = {};
  for (const key of Object.keys(ZERO)) out[key] = num(value && value[key]);
  out.cachedPct = value && value.cachedPct != null
    ? num(value.cachedPct)
    : (out.input > 0 ? (out.cached / out.input) * 100 : 0);
  out.ttftN = (value && Number.isFinite(Number(value.ttftN)) ? Number(value.ttftN) : 0) || (out.ttftMs > 0 ? 1 : 0);
  return out;
}

const STRIP_LABELS = { "24u": "Midnight", "24h": "24h ago", "7d": "7d ago", "30d": "30d ago" };

// Databricks accounts from /status: label, host, credential kind, cooldown,
// live sessions and today's local usage.
function accountRows(status, now) {
  const list = status && Array.isArray(status.accounts) ? status.accounts : [];
  return list.map((a, index) => {
    const today = (a && a.today) || {};
    return {
      id: String((a && a.id) || ""),
      ordinal: num(a && a.ordinal) || index + 1,
      label: String((a && a.label) || (a && a.id) || "account"),
      name: String((a && a.name) || (a && a.label) || ""),
      hostLabel: String((a && a.hostLabel) || ""),
      host: String((a && a.host) || ""),
      orgId: String((a && a.orgId) || ""),
      kind: String((a && a.kind) || "pat"),
      source: String((a && a.source) || ""),
      hint: String((a && a.hint) || ""),
      active: !!(a && a.active),
      cooling: !!(a && a.cooling),
      cooldownUntil: num(a && a.cooldownUntil),
      cooldownReason: (a && a.cooldownReason) || "",
      liveSessions: num(a && a.liveSessions),
      needsLogin: !!(a && a.needsLogin),
      needsLoginReason: (a && a.needsLoginReason) || "",
      modelsOk: num(a && a.modelsOk),
      modelsDisabled: num(a && a.modelsDisabled),
      tokensToday: num(today.tokens),
      requestsToday: num(today.requests),
      costToday: num(today.cost),
    };
  });
}

// The newest few upstream failures recorded by the proxy (newest first).
function errorRows(status, limit = 5) {
  const list = status && Array.isArray(status.recentErrors) ? status.recentErrors : [];
  return list.slice(0, limit).map((e) => ({
    at: num(e && e.at),
    kind: String((e && e.kind) || "error"),
    status: e && Number.isFinite(e.status) ? e.status : null,
    model: e && e.model ? displayName(e.model) : "",
    detail: String((e && e.detail) || "").slice(0, 160),
  }));
}

// Folds the proxy's bins into `cols` columns, summing one field and keeping each
// column's token-dominant model for its colour.
function groupBins(bins, cols, mode) {
  const n = bins.length;
  const count = Math.max(1, Math.min(cols, n));
  const list = [];
  let peak = 0;
  for (let b = 0; b < count; b++) {
    const s0 = Math.floor((b / count) * n);
    const s1 = Math.min(n, Math.max(s0 + 1, Math.floor(((b + 1) / count) * n)));
    let value = 0;
    let top = null;
    let topTokens = -1;
    const byModel = Object.create(null);
    for (let i = s0; i < s1; i++) {
      const bin = bins[i] || {};
      value += num(mode === "cost" ? bin.cost : mode === "requests" ? bin.requests : bin.tokens);
      if (bin.model) {
        byModel[bin.model] = (byModel[bin.model] || 0) + num(bin.tokens);
        if (byModel[bin.model] > topTokens) { topTokens = byModel[bin.model]; top = bin.model; }
      }
    }
    value = +value.toFixed(6);
    if (value > peak) peak = value;
    list.push({ value, family: top ? familyOf(top) : "other" });
  }
  let total = 0;
  for (const item of list) {
    total += item.value;
    item.h = peak > 0 ? Math.max(0, item.value / peak) : 0;
  }
  return { list, peak, total: +total.toFixed(6) };
}

function amount(mode, value) {
  if (mode === "cost") return fmtCost(value);
  if (mode === "requests") return `${Math.round(value)} request${Math.round(value) === 1 ? "" : "s"}`;
  return fmtTokens(value);
}

function binsOf(series, win, timeMode, cols) {
  const seriesWindow = win === "all" ? "30d" : win;
  const out = { available: false, window: seriesWindow, cols: Math.max(1, num(cols) || 1), list: [], leftText: STRIP_LABELS[seriesWindow] || "", midText: "", rightText: "" };
  if (!series || !Array.isArray(series.bins) || series.bins.length === 0) return out;
  const grouped = groupBins(series.bins, out.cols, timeMode === "cost" ? "cost" : timeMode === "requests" ? "requests" : "tokens");
  out.available = true;
  out.list = grouped.list;
  out.cols = grouped.list.length;
  out.midText = grouped.peak > 0 ? `peak ${amount(timeMode, grouped.peak)}` : "";
  out.rightText = grouped.total > 0 ? `total ${amount(timeMode, grouped.total)}` : "";
  return out;
}

function heroOf(totals) {
  return { pct: null, window: null, field: null, text: fmtTokens(totals.input + totals.output), requests: totals.requests, cachePct: totals.cachedPct };
}

function buildView({ usage, status, series, win = "24h", timeMode = "tokens", cols = 36, now = Date.now() } = {}) {
  const u = usage && typeof usage === "object" ? usage : {};
  const stat = ((u.windows || {})[win]) || null;
  const totals = statOf(stat);
  const modelMap = (stat && stat.perModel) || ((u.models || {})[win]) || {};
  const rows = [];
  let sum = 0;
  for (const [id, value] of Object.entries(modelMap)) {
    const st = statOf(value);
    const tokens = st.input + st.output;
    if (tokens <= 0 && st.requests <= 0) continue;
    sum += tokens;
    rows.push({
      id,
      name: displayName(id),
      family: familyOf(id),
      tokens,
      requests: st.requests,
      input: st.input,
      output: st.output,
      reasoning: st.reasoning,
      cached: st.cached,
      uncached: Math.max(0, st.input - st.cached),
      cachedPct: st.cachedPct,
      cost: st.cost,
      avgTps: st.avgTps,
      tpsN: st.tpsN,
      ttftMs: st.ttftMs,
      ttftN: st.ttftN,
      avgMs: st.avgMs,
      share: 0,
    });
  }
  rows.sort((a, b) => b.tokens - a.tokens || (a.id < b.id ? -1 : 1));
  for (const r of rows) r.share = sum > 0 ? r.tokens / sum : 0;

  // Every model with token usage gets a tile, even below 1%.
  const tileItems = rows.filter((r) => r.tokens > 0).map((r) => ({
    id: r.id, label: r.name, family: r.family, value: r.tokens, share: r.share,
  }));

  const bins = binsOf(series, win, timeMode, cols);
  const accounts = accountRows(status, now);
  const active = accounts.find((a) => a.active);
  return {
    win,
    now: num(now),
    totals,
    hero: heroOf(totals),
    rail: tileItems,
    tileItems,
    rows,
    bins,
    seriesWindow: bins.window,
    activeAccount: active ? `acc${active.ordinal}` : null,
    accounts,
    errors: errorRows(status),
  };
}

module.exports = { buildView };
