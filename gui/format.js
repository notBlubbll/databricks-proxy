// Formatting for the Databricks Desktop tab. Every function returns a short
// string and tolerates missing or malformed input, so a half-loaded report can
// never put "undefined", "NaN" or exponent notation on screen.

function num(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function trim(text) {
  return String(text).replace(/\.0$/, "");
}

function cap(text) {
  return text ? text.charAt(0).toUpperCase() + text.slice(1) : text;
}

// 842, 8.5k, 104k, 1.9M, 28M, 1.7B
function fmtTokens(value) {
  const n = num(value);
  if (n < 1000) return String(Math.max(0, Math.round(n)));
  if (n < 9950) return `${trim((n / 1000).toFixed(1))}k`;
  if (n < 999500) return `${Math.round(n / 1000)}k`;
  if (n < 9950000) return `${trim((n / 1e6).toFixed(1))}M`;
  if (n < 995000000) return `${Math.round(n / 1e6)}M`;
  return `${trim((n / 1e9).toFixed(1))}B`;
}

// 0%, <0.1%, 41%, 100%
function fmtPct(value) {
  const n = num(value);
  if (n <= 0) return "0%";
  if (n < 0.1) return "<0.1%";
  if (n < 1) return `${trim(n.toFixed(1))}%`;
  if (n > 99 && n < 100) return n >= 99.95 ? ">99.9%" : `${n.toFixed(1)}%`;
  return `${Math.round(Math.min(100, n))}%`;
}

// 98.01%, 97.20%, 100%
function fmtPct2(value) {
  const n = Math.max(0, Math.min(100, num(value)));
  return `${Number.isInteger(n) ? String(n) : n.toFixed(2)}%`;
}

// ~0$, <0.01$, ~168$, ~1,234.50$ (the host runtime may lack Intl)
function fmtCost(value) {
  const n = num(value);
  if (n <= 0) return "~0$";
  if (n < 0.01) return "<0.01$";
  const cents = String(Math.round(n * 100));
  const whole = (cents.length > 2 ? cents.slice(0, -2) : "0").replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  const fraction = cents.slice(-2).padStart(2, "0");
  return `~${whole}${fraction === "00" ? "" : "." + fraction}$`;
}

// 597 ms, 3.9 s, 1m 12s
function fmtMs(value) {
  const n = num(value);
  if (n < 1000) return `${Math.max(0, Math.round(n))} ms`;
  if (n < 60000) return `${trim((n / 1000).toFixed(1))} s`;
  const total = Math.round(n / 1000);
  return `${Math.floor(total / 60)}m ${total % 60}s`;
}

// 94 tok/s, or a dash when no request was fast enough to measure
function fmtTps(row) {
  if (!row || !(row.tpsN > 0) || !(row.avgTps > 0)) return "—";
  return `${Math.round(row.avgTps)} tok/s`;
}

// 30s, 12m, 1h 12m, 1d 1h  (the two most significant units that are not zero)
function fmtCountdown(value) {
  let s = Math.max(0, Math.round(num(value)));
  const d = Math.floor(s / 86400);
  s -= d * 86400;
  const h = Math.floor(s / 3600);
  s -= h * 3600;
  const m = Math.floor(s / 60);
  s -= m * 60;
  const parts = [[d, "d"], [h, "h"], [m, "m"], [s, "s"]].filter(([n]) => n > 0).map(([n, unit]) => `${n}${unit}`);
  return parts.length ? parts.slice(0, 2).join(" ") : "0s";
}

// HH:MM:SS local for the recent-errors list.
function fmtClock(ms) {
  const d = new Date(num(ms));
  const p = (n) => String(n).padStart(2, "0");
  return `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

const WINDOW_LABELS = { "24u": "Today", "24h": "24h", "7d": "7d", "30d": "30d", all: "All" };

function windowLabel(win) {
  return WINDOW_LABELS[win] || String(win || "");
}

// Databricks model service ids (system.ai.<name>) -> readable names.
const PATTERNS = [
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

// "system.ai.gpt-oss-120b" -> "GPT-OSS 120B"; unknown ids keep their short id.
function displayName(id) {
  const raw = String(id || "");
  if (!raw) return "";
  const short = raw.replace(/^system\.ai\./, "").replace(/^databricks-/, "");
  for (const [re, render] of PATTERNS) {
    const m = short.match(re);
    if (m) return render(m);
  }
  return raw;
}

// Colour families: claude, gpt, glm, gemini, kimi, deepseek, qwen, grok, llama, gemma, other
function familyOf(id) {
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

module.exports = { fmtTokens, fmtPct, fmtPct2, fmtCost, fmtMs, fmtTps, fmtCountdown, fmtClock, windowLabel, displayName, familyOf };
