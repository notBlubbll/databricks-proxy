// databricks-proxy tests: unit checks, the HTTP proxy against a local mock
// Databricks AI Gateway, the MCP endpoint, account management and the Desktop
// GUI modules (loaded with mocked @opencode/ui / @opencode/plugin).
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import Module, { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), "databricks-proxy-test-"));
let passed = 0;
let failed = 0;
const failures = [];

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function test(name, fn) {
  try {
    await fn();
    passed++;
    console.log(`ok - ${name}`);
  } catch (e) {
    failed++;
    failures.push({ name, e });
    console.error(`FAIL - ${name}\n${e?.stack || e}`);
  }
}

// ---- mock Databricks AI Gateway upstream ------------------------------------
function startMock() {
  const state = { requests: [], counters: {} };
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const raw = Buffer.concat(chunks).toString("utf8");
    let body = null;
    try { body = JSON.parse(raw); } catch {}
    const auth = String(req.headers.authorization || "");
    const model = body?.model || "";
    state.requests.push({ path: req.url, auth, model, body });
    const key = `${model}:${auth}`;
    state.counters[key] = (state.counters[key] || 0) + 1;
    const n = state.counters[key];
    const json = (status, obj, headers = {}) => {
      res.writeHead(status, { "content-type": "application/json", ...headers });
      res.end(JSON.stringify(obj));
    };
    const sse = (events, headers = {}) => {
      res.writeHead(200, { "content-type": "text/event-stream", ...headers });
      for (const e of events) res.write(e);
      res.end();
    };
    if (req.url.startsWith("/ai-gateway/mlflow/v1/models")) {
      return json(200, {
        object: "list",
        data: [
          "system.ai.gpt-oss-120b", "system.ai.test-model", "system.ai.disabled-one", "system.ai.flaky-503",
          "system.ai.ratelimit", "system.ai.badstream", "system.ai.nofinish", "system.ai.inband", "system.ai.responses-test",
          "system.ai.unapproved", "system.ai.deprecated", "system.ai.gemma-3-12b", "system.ai.qwen3-next-80b-a3b-instruct",
          "system.ai.llama-4-maverick",
        ].map((id) => ({ id, object: "model", owned_by: "databricks" })),
      });
    }
    if (!req.url.startsWith("/ai-gateway/mlflow/v1/chat/completions") && !req.url.startsWith("/ai-gateway/mlflow/v1/responses")) {
      return json(404, { error_code: "NOT_FOUND", message: "not found" });
    }
    if (auth !== "Bearer pat-one" && auth !== "Bearer pat-two") {
      return json(401, { error_code: "UNAUTHENTICATED", message: "Invalid access token" });
    }
    const MAX_OUT = { "system.ai.gpt-oss-120b": 25000, "system.ai.gemma-3-12b": 8192, "system.ai.qwen3-next-80b-a3b-instruct": 10000 };
    const cap = body && (Number.isFinite(body.max_tokens) ? body.max_tokens : Number.isFinite(body.max_completion_tokens) ? body.max_completion_tokens : Number.isFinite(body.max_output_tokens) ? body.max_output_tokens : null);
    if (MAX_OUT[model] && cap != null && cap > MAX_OUT[model]) {
      return json(400, { error_code: "BAD_REQUEST", message: `max_tokens (${cap}) cannot exceed ${MAX_OUT[model]}. Please reduce the length of max output tokens generated.` });
    }
    if (model === "system.ai.llama-4-maverick" && Array.isArray(body?.tools) && /"pattern"\s*:\s*"\^/.test(JSON.stringify(body.tools))) {
      return json(400, { error_code: "BAD_REQUEST", message: "{\"error\":\"Invalid JSON schema - the \\\"pattern\\\" keyword is not supported\"}" });
    }
    if (req.url.includes("/responses")) {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write('event: response.created\ndata: {"type":"response.created","sequence_number":0,"response":{"id":"resp_1","model":"gpt-oss-120b","status":"in_progress","output":[]}}\n\n');
      res.write('event: response.output_text.delta\ndata: {"type":"response.output_text.delta","sequence_number":1,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"Hello "}\n\n');
      res.write('event: response.output_text.delta\ndata: {"type":"response.output_text.delta","sequence_number":2,"item_id":"msg_1","output_index":0,"content_index":0,"delta":"responses"}\n\n');
      res.write('event: response.completed\ndata: {"type":"response.completed","sequence_number":3,"response":{"id":"resp_1","model":"gpt-5.6-luna","status":"completed","usage":{"input_tokens":120,"output_tokens":30,"total_tokens":150,"input_tokens_details":{"cached_tokens":40}},"output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Hello responses"}]}]}}\n\n');
      res.write("data: [DONE]\n\n");
      res.end();
      return;
    }
    if (model === "system.ai.unapproved") {
      return json(403, { error_code: "PERMISSION_DENIED", message: "PERMISSION_DENIED: Access to this model is disabled for your workspace. Your Databricks account may require verification or additional model-access approval." });
    }
    if (model === "system.ai.deprecated") {
      return json(400, { error_code: "BAD_REQUEST", message: "BAD_REQUEST: This endpoint is deprecated." });
    }
    if (model === "system.ai.disabled-one") {
      if (auth === "Bearer pat-one") {
        return json(403, { error_code: "PERMISSION_DENIED", message: "PERMISSION_DENIED: Access to this model is disabled for your workspace. Your Databricks account may require verification or additional model-access approval." });
      }
      return json(200, { id: "c1", object: "chat.completion", created: 1, model: "m", choices: [{ index: 0, message: { role: "assistant", content: "from two" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 } });
    }
    if (model === "system.ai.flaky-503") {
      state.counters.flaky503 = (state.counters.flaky503 || 0) + 1;
      if (state.counters.flaky503 === 1) return json(503, { error_code: "TEMPORARILY_UNAVAILABLE", message: "Service temporarily unavailable" });
      return json(200, { id: "c2", object: "chat.completion", created: 1, model: "m", choices: [{ index: 0, message: { role: "assistant", content: "recovered" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 } });
    }
    if (model === "system.ai.ratelimit") {
      if (n === 1) return json(429, { error_code: "RATE_LIMITED", message: "Rate limit exceeded" }, { "retry-after": "0" });
      return json(200, { id: "c3", object: "chat.completion", created: 1, model: "m", choices: [{ index: 0, message: { role: "assistant", content: "after 429" }, finish_reason: "stop" }], usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 } });
    }
    if (model === "system.ai.badstream") {
      if (n === 1) {
        res.writeHead(200, { "content-type": "text/event-stream" });
        res.write('data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}\n\n');
        res.write("data: {this is not json\n\n");
        res.end();
        return;
      }
      return sse([
        'data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"clean answer"}}]}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}\n\n',
        "data: [DONE]\n\n",
      ]);
    }
    if (model === "system.ai.nofinish") {
      return sse(['data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"cut"}}]}\n\n']);
    }
    if (model === "system.ai.inband") {
      if (n === 1) return sse(['data: {"error":"rate limit exceeded, try again"}\n\n']);
      return sse([
        'data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"ok"}}]}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
        "data: [DONE]\n\n",
      ]);
    }
    if (body?.stream) {
      return sse([
        'data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"gpt-oss-120b","choices":[{"index":0,"delta":{"role":"assistant","content":""}}],"usage":{"prompt_tokens":30,"completion_tokens":1,"total_tokens":31}}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"gpt-oss-120b","choices":[{"index":0,"delta":{"reasoning_content":"thinking"}}],"usage":{"prompt_tokens":30,"completion_tokens":4,"total_tokens":34}}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"gpt-oss-120b","choices":[{"index":0,"delta":{"content":"Hello"}}],"usage":{"prompt_tokens":30,"completion_tokens":8,"total_tokens":38}}\n\n',
        'data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"gpt-oss-120b","choices":[{"index":0,"delta":{"content":" world"},"finish_reason":"stop"}],"usage":{"prompt_tokens":30,"completion_tokens":10,"total_tokens":40,"prompt_tokens_details":{"cached_tokens":12}}}\n\n',
        "data: [DONE]\n\n",
      ]);
    }
    return json(200, { id: "x", object: "chat.completion", created: 1, model: "gpt-oss-120b-080525", choices: [{ index: 0, message: { role: "assistant", content: "Hello world" }, finish_reason: "stop" }], usage: { prompt_tokens: 30, completion_tokens: 10, total_tokens: 40, prompt_tokens_details: { cached_tokens: 12 } } });
  });
  return new Promise((resolve) => server.listen(0, "127.0.0.1", () => resolve({ server, port: server.address().port, state })));
}

function startProxy(env) {
  const child = spawn(process.execPath, [path.join(ROOT, "index.js")], {
    cwd: ROOT,
    env: { ...process.env, DATABRICKS_HOST: "", DATABRICKS_TOKEN: "", DATABRICKS_PROXY_PROFILE: "", DATABRICKS_PROXY_UPSTREAM: "", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let out = "";
  child.stdout.on("data", (d) => { out += d; });
  child.stderr.on("data", (d) => { out += d; });
  const port = Number(env.DATABRICKS_PROXY_PORT);
  const waitReady = async () => {
    for (let i = 0; i < 120; i++) {
      try {
        const r = await fetch(`http://127.0.0.1:${port}/healthz`);
        if (r.ok) return;
      } catch {}
      await sleep(50);
    }
    throw new Error(`proxy did not start on ${port}: ${out}`);
  };
  return { child, port, waitReady, log: () => out };
}

const mock = await startMock();
const port = 17441;
const base = `http://127.0.0.1:${port}`;
const accountsFile = path.join(TMP, "accounts.json");
fs.writeFileSync(accountsFile, JSON.stringify({
  accounts: [
    { name: "one", host: `http://127.0.0.1:${mock.port}`, token: "pat-one" },
    { name: "two", host: `http://127.0.0.1:${mock.port}`, token: "pat-two" },
  ],
  active: "one",
  defaultHost: `http://127.0.0.1:${mock.port}`,
  pins: {}, seen: {}, ignoredProfiles: [],
}));
const proxy = startProxy({
  DATABRICKS_PROXY_PORT: String(port),
  DATABRICKS_PROXY_ACCOUNTS_FILE: accountsFile,
  DATABRICKS_PROXY_USAGE_FILE: path.join(TMP, "usage.json"),
  DATABRICKS_PROXY_LOG_FILE: path.join(TMP, "proxy.log"),
  DATABRICKS_PROXY_MODELS_FILE: path.join(TMP, "models.json"),
  DATABRICKS_PROXY_FAKE_CLI: JSON.stringify({ profiles: { profiles: [] } }),
  DATABRICKS_PROXY_BACKOFF_MS: "10,10",
  DATABRICKS_PROXY_RL_BACKOFF_MS: "10",
  DATABRICKS_PROXY_RL_BUDGET_MS: "5000",
  DATABRICKS_PROXY_CLI: process.execPath,
});
await proxy.waitReady();

async function get(p) {
  const r = await fetch(`${base}${p}`);
  const text = await r.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: r.status, headers: r.headers, text, json };
}
async function post(p, body, headers = {}) {
  const r = await fetch(`${base}${p}`, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });
  const text = await r.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { status: r.status, headers: r.headers, text, json };
}
const chat = (model, extra = {}, headers = {}) => post("/v1/chat/completions", { model, max_tokens: 32, messages: [{ role: "user", content: "hi" }], ...extra }, headers);

// ---- tests -------------------------------------------------------------------
await test("healthz answers", async () => {
  const r = await get("/healthz");
  assert.equal(r.status, 200);
  assert.equal(r.text, "databricks-proxy OK");
});

await test("accounts route lists both configured accounts and the active one", async () => {
  const r = await get("/accounts");
  assert.equal(r.status, 200);
  assert.equal(r.json.active, "one");
  assert.deepEqual(r.json.accounts.map((a) => a.id), ["one", "two"]);
  assert.equal(r.json.accounts[0].kind, "pat");
  assert.equal(r.json.accounts[0].active, true);
  assert.ok(!JSON.stringify(r.json.accounts).includes("pat-one"), "tokens are never listed");
});

await test("GET /v1/models returns the upstream catalog with account availability", async () => {
  const r = await get("/v1/models");
  assert.equal(r.status, 200);
  const ids = r.json.data.map((m) => m.id);
  assert.ok(ids.includes("system.ai.gpt-oss-120b"));
  assert.ok(ids.includes("system.ai.disabled-one"));
  const m = r.json.data.find((x) => x.id === "system.ai.gpt-oss-120b");
  assert.equal(m.name, "GPT-OSS 120B");
  assert.deepEqual(m.accounts, ["one", "two"]);
  const one = await get("/v1/models/system.ai/gpt-oss-120b".replace("system.ai/", "system.ai."));
  assert.equal(one.status, 200);
});

await test("non-stream chat is forwarded and usage is recorded", async () => {
  const before = (await get("/usage")).json.windows["24u"].requests;
  const r = await chat("system.ai.gpt-oss-120b");
  assert.equal(r.status, 200);
  assert.equal(r.json.choices[0].message.content, "Hello world");
  assert.equal(r.headers.get("x-db-retries"), "0");
  const usage = (await get("/usage")).json;
  assert.equal(usage.windows["24u"].requests, before + 1);
  const model = usage.windows["24u"].perModel["system.ai.gpt-oss-120b"];
  assert.equal(model.input, 30);
  assert.equal(model.output, 10);
  assert.equal(model.cached, 12);
  assert.ok(model.cost > 0);
  const acct = usage.perAccount["24u"].one.total;
  assert.equal(acct.requests, before + 1);
});

await test("streaming chat is validated, buffered, and keeps usage + finish_reason + [DONE]", async () => {
  const r = await chat("system.ai.gpt-oss-120b", { stream: true });
  assert.equal(r.status, 200);
  assert.match(r.headers.get("content-type"), /text\/event-stream/);
  const lines = r.text.split("\n").filter((l) => l.startsWith("data: "));
  assert.ok(lines.length >= 4);
  assert.equal(lines[lines.length - 1], "data: [DONE]");
  const parsed = lines.slice(0, -1).map((l) => JSON.parse(l.slice(6)));
  assert.ok(parsed.some((c) => c.choices?.[0]?.delta?.content === "Hello"));
  assert.ok(parsed.some((c) => c.choices?.[0]?.finish_reason === "stop"));
  const last = mock.state.requests.filter((x) => x.model === "system.ai.gpt-oss-120b" && x.body?.stream).pop();
  assert.equal(last.body.stream_options.include_usage, true);
});

await test("session pin: a session sticks to its account; setActive repins live sessions", async () => {
  const a = await chat("system.ai.gpt-oss-120b", {}, { "x-opencode-session-id": "ses_pin_a" });
  assert.equal(a.status, 200);
  const usedA = mock.state.requests[mock.state.requests.length - 1].auth;
  assert.equal(usedA, "Bearer pat-one");
  // Switching the active account moves the live session pin.
  const sw = await post("/accounts", { setActive: "two" });
  assert.equal(sw.status, 200);
  assert.equal(sw.json.active, "two");
  await chat("system.ai.gpt-oss-120b", {}, { "x-opencode-session-id": "ses_pin_a" });
  assert.equal(mock.state.requests[mock.state.requests.length - 1].auth, "Bearer pat-two");
  // A brand new session prefers the active account too.
  await chat("system.ai.gpt-oss-120b", {}, { "x-opencode-session-id": "ses_pin_b" });
  assert.equal(mock.state.requests[mock.state.requests.length - 1].auth, "Bearer pat-two");
  // Back to one for the remaining tests.
  await post("/accounts", { setActive: "one" });
});

await test("403 model-disabled on one account fails over to another and remembers the disabled model", async () => {
  await post("/accounts", { refresh: true });
  const before = mock.state.counters["system.ai.disabled-one:Bearer pat-one"] || 0;
  const r = await chat("system.ai.disabled-one");
  assert.equal(r.status, 200);
  assert.equal(r.json.choices[0].message.content, "from two");
  const st = (await get("/status")).json;
  const one = st.accounts.find((a) => a.id === "one");
  assert.ok(one.modelsDisabled >= 1);
  assert.ok((mock.state.counters["system.ai.disabled-one:Bearer pat-one"] || 0) === before + 1);
  // The next call skips the disabled account entirely.
  const r2 = await chat("system.ai.disabled-one");
  assert.equal(r2.status, 200);
  assert.equal(mock.state.counters["system.ai.disabled-one:Bearer pat-one"], before + 1);
});

await test("503 first then 200 is retried transparently (x-db-retries: 1)", async () => {
  const r = await chat("system.ai.flaky-503");
  assert.equal(r.status, 200);
  assert.equal(r.json.choices[0].message.content, "recovered");
  assert.equal(r.headers.get("x-db-retries"), "1");
});

await test("429 is retried patiently and cools the account down", async () => {
  const r = await chat("system.ai.ratelimit");
  assert.equal(r.status, 200);
  assert.equal(r.json.choices[0].message.content, "after 429");
  const st = (await get("/status")).json;
  const cooling = st.accounts.filter((a) => a.cooling);
  assert.ok(cooling.length >= 1, "the 429 account is marked cooling");
  await post("/accounts", { refresh: true });
});

await test("invalid SSE pre-commit fails the attempt and the clean retry reaches the client", async () => {
  const r = await chat("system.ai.badstream", { stream: true });
  assert.equal(r.status, 200);
  assert.ok(r.text.includes("clean answer"));
  assert.ok(!r.text.includes("partial"), "the broken first attempt is not forwarded in buffer mode");
  assert.ok(r.text.trimEnd().endsWith("data: [DONE]"));
});

await test("a stream that ends without finish_reason/[DONE] gets finish_reason and [DONE] injected", async () => {
  const r = await chat("system.ai.nofinish", { stream: true });
  assert.equal(r.status, 200);
  const lines = r.text.split("\n").filter((l) => l.startsWith("data: "));
  assert.equal(lines[lines.length - 1], "data: [DONE]");
  const chunks = lines.slice(0, -1).map((l) => JSON.parse(l.slice(6)));
  assert.ok(chunks.some((c) => c.choices?.[0]?.finish_reason === "stop"));
});

await test("in-band error event pre-commit is retried", async () => {
  const r = await chat("system.ai.inband", { stream: true });
  assert.equal(r.status, 200);
  assert.ok(r.text.includes('"content":"ok"'));
  assert.ok(!r.text.includes("rate limit exceeded"));
});

await test("POST /v1/responses streams Responses events through and records usage", async () => {
  const before = (await get("/usage")).json.windows["24u"].perModel["system.ai.responses-test"]?.input || 0;
  const r = await post("/v1/responses", { model: "system.ai.responses-test", stream: true, max_output_tokens: 32, input: [{ role: "user", content: [{ type: "input_text", text: "hi" }] }] });
  assert.equal(r.status, 200);
  assert.ok(r.text.includes("response.output_text.delta"));
  assert.ok(r.text.includes("response.completed"));
  assert.ok(r.text.includes("data: [DONE]"));
  const after = (await get("/usage")).json.windows["24u"].perModel["system.ai.responses-test"];
  assert.equal(after.input, before + 120);
  assert.equal(after.output, 30);
  assert.equal(after.cached, 40);
});

await test("usage series returns hourly buckets and per-account totals", async () => {
  const s = await get("/usage/series?window=24h");
  assert.equal(s.status, 200);
  assert.ok(Array.isArray(s.json.buckets) && s.json.buckets.length > 0);
  assert.ok(s.json.buckets.some((b) => b.requests > 0 && Object.keys(b.byAccount).length > 0));
  const u = (await get("/usage")).json;
  assert.ok(u.perAccount["24h"].one && u.perAccount["24h"].one.total.requests > 0);
  assert.ok(u.windows["24h"].perModel["system.ai.gpt-oss-120b"]);
});

await test("account management: add, pin, unpin, setActive, remove, reveal", async () => {
  const add = await post("/accounts", { add: { name: "three", host: "http://127.0.0.1:1", token: "pat-three", orgId: "999" } });
  assert.equal(add.status, 200);
  assert.equal(add.json.ok, true);
  let list = (await get("/accounts")).json;
  assert.deepEqual(list.accounts.map((a) => a.id), ["one", "two", "three"]);
  assert.equal(list.accounts[2].orgId, "999");
  const saved = JSON.parse(fs.readFileSync(accountsFile, "utf8"));
  assert.ok(saved.accounts.some((a) => a.name === "three" && a.token === "pat-three"));
  const pin = await post("/accounts", { pin: { session: "ses_forced", account: "two" } });
  assert.equal(pin.status, 200);
  await chat("system.ai.gpt-oss-120b", {}, { "x-opencode-session-id": "ses_forced" });
  assert.equal(mock.state.requests[mock.state.requests.length - 1].auth, "Bearer pat-two");
  await post("/accounts", { unpin: "ses_forced" });
  const sw = await post("/accounts", { switch: true });
  assert.equal(sw.status, 200);
  assert.notEqual(sw.json.active, "one");
  await post("/accounts", { setActive: "one" });
  const rm = await post("/accounts", { remove: "three" });
  assert.equal(rm.status, 200);
  list = (await get("/accounts")).json;
  assert.deepEqual(list.accounts.map((a) => a.id), ["one", "two"]);
  const reveal = await get("/accounts/reveal?slot=1");
  assert.equal(reveal.status, 200);
  assert.equal(reveal.json.key, "pat-one");
});

await test("POST /accounts login without a host explains what to configure; with defaultHost it starts the CLI", async () => {
  const ok = await post("/accounts", { login: {} });
  assert.equal(ok.status, 200);
  assert.equal(ok.json.ok, true);
  assert.match(ok.json.message, /Browser sign-in started/);
  assert.ok(ok.json.profile);
});

await test("MCP endpoint: initialize, tools/list, tools/call chat, list_models, usage", async () => {
  const init = await post("/mcp", { jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "test", version: "1" } } });
  assert.equal(init.status, 200);
  assert.equal(init.json.result.protocolVersion, "2025-06-18");
  assert.equal(init.json.result.serverInfo.name, "databricks-proxy");
  const note = await post("/mcp", { jsonrpc: "2.0", method: "notifications/initialized" });
  assert.equal(note.status, 202);
  const tools = await post("/mcp", { jsonrpc: "2.0", id: 2, method: "tools/list" });
  assert.deepEqual(tools.json.result.tools.map((t) => t.name).sort(), ["accounts", "chat", "list_models", "usage"]);
  const models = await post("/mcp", { jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "list_models", arguments: {} } });
  assert.ok(models.json.result.structuredContent.models.some((m) => m.id === "system.ai.gpt-oss-120b"));
  const call = await post("/mcp", { jsonrpc: "2.0", id: 4, method: "tools/call", params: { name: "chat", arguments: { model: "system.ai.gpt-oss-120b", prompt: "hi", max_tokens: 16 } } });
  assert.equal(call.json.result.isError, undefined);
  assert.equal(call.json.result.structuredContent.text, "Hello world");
  assert.equal(call.json.result.structuredContent.usage.input, 30);
  const u = await post("/mcp", { jsonrpc: "2.0", id: 5, method: "tools/call", params: { name: "usage", arguments: { window: "24u" } } });
  assert.ok(u.json.result.structuredContent.requests > 0);
  const unknown = await post("/mcp", { jsonrpc: "2.0", id: 6, method: "nope/method" });
  assert.equal(unknown.json.error.code, -32601);
});

await test("CLI profile accounts are imported and their token + workspace id are used", async () => {
  const accounts2 = path.join(TMP, "accounts2.json");
  fs.writeFileSync(accounts2, JSON.stringify({ accounts: [], active: null, pins: {}, seen: {}, ignoredProfiles: [] }));
  const p2 = 17442;
  const future = new Date(Date.now() + 3600 * 1000).toISOString();
  const fakeCli = JSON.stringify({
    profiles: { profiles: [{ name: "P1", host: `http://127.0.0.1:${mock.port}`, workspace_id: "12345", valid: true }] },
    "token:P1": { access_token: "pat-two", token_type: "Bearer", expiry: future, expires_in: 3600 },
  });
  const proxy2 = startProxy({
    DATABRICKS_PROXY_PORT: String(p2),
    DATABRICKS_PROXY_ACCOUNTS_FILE: accounts2,
    DATABRICKS_PROXY_USAGE_FILE: path.join(TMP, "usage2.json"),
    DATABRICKS_PROXY_LOG_FILE: path.join(TMP, "proxy2.log"),
    DATABRICKS_PROXY_MODELS_FILE: path.join(TMP, "models2.json"),
    DATABRICKS_PROXY_FAKE_CLI: fakeCli,
    DATABRICKS_PROXY_BACKOFF_MS: "10,10",
  });
  try {
    await proxy2.waitReady();
    let acc = null;
    for (let i = 0; i < 40; i++) {
      acc = await (await fetch(`http://127.0.0.1:${p2}/accounts`)).json();
      if (acc.accounts.length === 1) break;
      await sleep(50);
    }
    assert.equal(acc.accounts.length, 1);
    assert.equal(acc.accounts[0].id, "p1");
    assert.equal(acc.accounts[0].kind, "cli");
    assert.equal(acc.accounts[0].source, "cli-profile");
    assert.equal(acc.accounts[0].orgId, "12345");
    const r = await fetch(`http://127.0.0.1:${p2}/v1/chat/completions`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "system.ai.gpt-oss-120b", max_tokens: 16, messages: [{ role: "user", content: "hi" }] }),
    });
    assert.equal(r.status, 200);
    const last = mock.state.requests[mock.state.requests.length - 1];
    assert.equal(last.auth, "Bearer pat-two");
    const usage = await (await fetch(`http://127.0.0.1:${p2}/usage`)).json();
    assert.equal(usage.perAccount["24u"].p1.total.requests, 1);
  } finally {
    proxy2.child.kill();
  }
});

await test("gui: Databricks dashboard modules render with the proxy payload shapes", async () => {
  // gui/*.js are plain CommonJS loaded by Desktop as-is; the package itself is
  // "type": "module", so copy them to a temp dir without a package.json to require them.
  const guiSrc = path.join(ROOT, "gui");
  const guiDir = fs.mkdtempSync(path.join(TMP, "gui-"));
  for (const name of fs.readdirSync(guiSrc)) if (name.endsWith(".js")) fs.copyFileSync(path.join(guiSrc, name), path.join(guiDir, name));
  const origLoad = Module._load;
  const uiProxy = new Proxy({}, { get: (_t, prop) => (prop === "__esModule" ? false : (...args) => ({ kind: String(prop), args })) });
  Module._load = function (request) {
    if (request === "@opencode/ui") return uiProxy;
    if (request === "@opencode/plugin") return { defineWindow: (fn) => fn };
    return origLoad.apply(this, arguments);
  };
  try {
    const req = createRequire(path.join(guiDir, "panel.js"));
    const fmt = req(path.join(guiDir, "format.js"));
    const shape = req(path.join(guiDir, "shape.js"));
    const panel = req(path.join(guiDir, "panel.js"));
    const init = req(path.join(guiDir, "init.js"));
    assert.equal(fmt.displayName("system.ai.gpt-oss-120b"), "GPT-OSS 120B");
    assert.equal(fmt.displayName("system.ai.claude-opus-5-5"), "Claude Opus 5.5");
    assert.equal(fmt.displayName("system.ai.deepseek-v4-1-flash-1214-fast"), "DeepSeek V4.1 Flash 1214 Fast");
    assert.equal(fmt.displayName("system.ai.gpt-6-2-astra"), "GPT-6.2 Astra");
    assert.equal(fmt.displayName("system.ai.qwen3-next-80b-a3b-instruct"), "Qwen3 Next 80B A3B Instruct");
    assert.equal(fmt.familyOf("system.ai.gpt-oss-120b"), "gpt");
    assert.equal(fmt.familyOf("system.ai.claude-opus-5"), "claude");
    assert.equal(fmt.familyOf("system.ai.gemini-4-argon"), "gemini");
    assert.equal(fmt.familyOf("system.ai.deepseek-v4-1-flash-1214"), "deepseek");
    assert.equal(fmt.familyOf("system.ai.llama-4-maverick"), "llama");
    assert.equal(fmt.familyOf("system.ai.qwen3-next-80b-a3b-instruct"), "qwen");
    assert.equal(fmt.fmtCost(0), "~0$");
    assert.equal(fmt.fmtCost(1.864), "~1.86$");

    const now = Date.now();
    const usage = {
      windows: {
        "24h": {
          requests: 3, input: 30000, output: 100, reasoning: 20, cached: 24000, cachedPct: 80, avgMs: 1500, ttftMs: 400, ttftN: 3, cost: 0.123,
          perModel: {
            "system.ai.gpt-oss-120b": { requests: 2, input: 20000, output: 60, reasoning: 10, cached: 16000, cachedPct: 80, avgMs: 1200, ttftMs: 300, ttftN: 2, cost: 0.05 },
            "system.ai.claude-opus-5-5": { requests: 1, input: 10000, output: 40, reasoning: 10, cached: 8000, cachedPct: 80, avgMs: 2100, ttftMs: 600, ttftN: 1, cost: 0.073 },
          },
        },
      },
      models: {},
      lifetime: {},
    };
    const series = { window: "24h", bins: Array.from({ length: 48 }, (_, i) => ({ start: now - (48 - i) * 1800000, end: now - (47 - i) * 1800000, requests: i === 40 || i === 46 ? 1 : 0, tokens: i === 40 ? 15000 : i === 46 ? 10000 : 0, cost: i === 40 ? 0.04 : i === 46 ? 0.083 : 0, model: i === 40 ? "system.ai.gpt-oss-120b" : i === 46 ? "system.ai.claude-opus-5-5" : null })) };
    const status = {
      accounts: [
        { id: "one", ordinal: 1, label: "one", name: "one", hostLabel: "workspace-a.databricks.example", kind: "pat", source: "file", active: true, cooling: false, liveSessions: 1, needsLogin: false, modelsOk: 0, modelsDisabled: 0, today: { requests: 2, input: 20000, output: 60, tokens: 20060, cost: 0.05 } },
        { id: "two", ordinal: 2, label: "two", name: "two", hostLabel: "workspace-b.databricks.example", kind: "cli", source: "cli-profile", active: false, cooling: true, cooldownUntil: now + 600e3, cooldownReason: "HTTP 429", liveSessions: 0, needsLogin: false, modelsOk: 0, modelsDisabled: 1, today: { requests: 1, input: 10000, output: 40, tokens: 10040, cost: 0.073 } },
      ],
      recentErrors: [{ at: now - 5000, kind: "http", status: 429, model: "system.ai.gpt-oss-120b", detail: "status 429: rate limit exceeded" }],
    };
    const v = shape.buildView({ usage, status, series, win: "24h", timeMode: "tokens", cols: 36, now });
    assert.equal(v.rows.length, 2);
    assert.equal(v.rows[0].name, "GPT-OSS 120B");
    assert.ok(Math.abs(v.rows[0].share - 0.666) < 0.01);
    assert.equal(v.totals.cost, 0.123);
    assert.equal(v.accounts.length, 2);
    assert.equal(v.activeAccount, "acc1");
    assert.equal(v.accounts[1].cooling, true);
    assert.equal(v.accounts[1].modelsDisabled, 1);
    assert.equal(v.accounts[0].tokensToday, 20060);
    assert.equal(v.errors.length, 1);
    assert.equal(v.bins.available, true);
    assert.equal(v.bins.list.length, 36);
    const costView = shape.buildView({ usage, status, series, win: "24h", timeMode: "cost", cols: 36, now });
    assert.equal(costView.bins.rightText, "total ~0.12$");

    const envFor = (state, dark) => ({
      state: { status: "ready", win: "24h", timeMode: "tokens", selected: null, focus: null, showAll: false, usage, statusReport: status, series, seriesWindow: "24h", seriesMissing: false, rev: 1, updated: now, active: true, closed: false, ...state },
      Theme: { Current: () => ({ id: "t" }), IsDark: () => dark, Resolve: (n) => ({ "bg-base": "#111111", "surface-1": "#1a1a1a", "surface-2": "#222222", "surface-3": "#333333", "text-chrome": "#ffffff", "text-muted": "#bbbbbb", "text-faint": "#888888", "avatar-cyan": "#00aaaa", "avatar-blue": "#3366ff", "avatar-pink": "#ff66aa", "avatar-yellow": "#ddaa00", "avatar-orange": "#ff8800", "avatar-purple": "#9966ff", "status-success": "#33cc66", "status-info": "#3399ff", "status-warning": "#ffaa00", "icon-weak": "#aaaaaa" }[n] || "#888888") },
      refresh() {}, reload() {}, onRender() {},
    });
    const view = { Memo: (_k, _ver, fn) => fn(), Handler: (fn) => fn };
    const tab = panel.render(envFor({ statusReport: { ...status, recentErrors: [] } }, true), view, { width: 540, height: 950, active: true });
    const scroll = tab.args[1][0];
    assert.equal(scroll.args[0].scrollY, true);
    const sections = scroll.args[1][0].args[1];
    assert.deepEqual(sections.map((s) => s.args[0].key), ["sec-overview", "sec-tiles", "sec-time", "sec-models", "sec-accounts"]);
    const withErrors = panel.render(envFor({}, true), view, { width: 540, height: 950, active: true });
    const sections2 = withErrors.args[1][0].args[1][0].args[1];
    assert.deepEqual(sections2.map((s) => s.args[0].key), ["sec-overview", "sec-tiles", "sec-time", "sec-models", "sec-errors", "sec-accounts"]);
    const page = JSON.stringify(panel.render(envFor({}, true), view, { width: 540, active: true }));
    assert.ok(page.includes("GPT-OSS 120B") && page.includes("Claude Opus 5.5"));
    assert.ok(page.includes("workspace-a.databricks.example"));
    assert.ok(!page.includes("pat-one"), "account tokens are not shown");
    for (const width of [320, 440, 600]) {
      const out = panel.render(envFor({}, width !== 600), view, { width, active: true });
      assert.equal(out.kind, "col");
    }
    // init.js registers the Databricks panel and command.
    const registered = { panels: [], commands: [], hot: null };
    const ctx = {
      GetService: () => null,
      CreateSignal: () => ({ Fire() {} }),
      BindHotState: (get, set) => { registered.hot = { get, set }; },
      AddPanel: (p) => { registered.panels.push(p); return p; },
      AddCommand: (c) => { registered.commands.push(c); },
    };
    init(ctx);
    assert.equal(registered.panels[0].title, "Databricks");
    assert.equal(registered.panels[0].id, "main");
    assert.equal(registered.commands[0].title, "Databricks: Show usage");
  } finally {
    Module._load = origLoad;
  }
});

await test("output token caps are clamped to each model's real max_output_tokens", async () => {
  const r1 = await chat("system.ai.gpt-oss-120b", { max_tokens: 32768 });
  assert.equal(r1.status, 200);
  assert.equal(mock.state.requests[mock.state.requests.length - 1].body.max_tokens, 25000);
  const r2 = await chat("system.ai.gemma-3-12b", { max_tokens: 100000 });
  assert.equal(r2.status, 200);
  assert.equal(mock.state.requests[mock.state.requests.length - 1].body.max_tokens, 8192);
  const r3 = await chat("system.ai.qwen3-next-80b-a3b-instruct", { max_completion_tokens: 50000 });
  assert.equal(r3.status, 200);
  assert.equal(mock.state.requests[mock.state.requests.length - 1].body.max_completion_tokens, 10000);
  const r4 = await chat("system.ai.gpt-oss-120b", { max_tokens: 12000 });
  assert.equal(r4.status, 200);
  assert.equal(mock.state.requests[mock.state.requests.length - 1].body.max_tokens, 12000, "smaller caps are untouched");
  const models = (await get("/v1/models")).json;
  assert.equal(models.data.find((m) => m.id === "system.ai.gpt-oss-120b").max_output_tokens, 25000);
  assert.equal(models.data.find((m) => m.id === "system.ai.gemma-3-12b").max_output_tokens, 8192);
  assert.equal(models.data.find((m) => m.id === "system.ai.qwen3-next-80b-a3b-instruct").max_output_tokens, 10000);
});

await test("tool schema \"pattern\" keywords are stripped so models that reject them still answer", async () => {
  const tools = [{
    type: "function",
    function: {
      name: "t", description: "d",
      parameters: {
        type: "object",
        properties: {
          x: { type: "string", pattern: "^[a-z]+$" },
          pattern: { type: "string" },
          nested: { type: "array", items: { type: "object", properties: { y: { type: "string", pattern: "\\d+" } } } },
        },
        required: ["x"],
      },
    },
  }];
  const r = await post("/v1/chat/completions", { model: "system.ai.llama-4-maverick", max_tokens: 16, messages: [{ role: "user", content: "hi" }], tools });
  assert.equal(r.status, 200);
  const last = mock.state.requests[mock.state.requests.length - 1];
  const params = last.body.tools[0].function.parameters;
  assert.equal(params.properties.x.pattern, undefined);
  assert.equal(params.properties.nested.items.properties.y.pattern, undefined);
  assert.deepEqual(params.properties.pattern, { type: "string" }, "a property literally named pattern survives");
  // gpt-oss-120b accepts pattern; it is stripped anyway (harmless) and still answers.
  const r2 = await post("/v1/chat/completions", { model: "system.ai.gpt-oss-120b", max_tokens: 16, messages: [{ role: "user", content: "hi" }], tools });
  assert.equal(r2.status, 200);
  const last2 = mock.state.requests[mock.state.requests.length - 1];
  assert.equal(last2.body.tools[0].function.parameters.properties.x.pattern, undefined);
});

await test("POST /models/probe pings every model and disables unapproved/deprecated ones", async () => {
  await post("/accounts", { refresh: true });
  const r = await post("/models/probe", {});
  assert.equal(r.status, 200);
  assert.equal(r.json.ok, true);
  assert.equal(r.json.probed, 14);
  assert.ok(r.json.working.includes("system.ai.gpt-oss-120b"));
  assert.ok(r.json.working.includes("system.ai.test-model"));
  assert.ok(r.json.working.includes("system.ai.disabled-one"), "works on the second account");
  assert.equal(r.json.disabled["system.ai.unapproved"], "disabled for your workspace (unapproved)");
  assert.equal(r.json.disabled["system.ai.deprecated"], "deprecated");
  const models = (await get("/v1/models")).json;
  const un = models.data.find((m) => m.id === "system.ai.unapproved");
  assert.equal(un.available, false);
  assert.match(un.disabled_reason, /unapproved/);
  const ok = models.data.find((m) => m.id === "system.ai.gpt-oss-120b");
  assert.equal(ok.available, true);
  const st = (await get("/status")).json;
  assert.equal(st.catalog.disabled, 2);
  assert.ok(st.catalog.disabledModels["system.ai.unapproved"]);
  assert.ok(st.catalog.probedAt > 0);
  const mcp = await post("/mcp", { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "list_models", arguments: {} } });
  const mUn = mcp.json.result.structuredContent.models.find((m) => m.id === "system.ai.unapproved");
  assert.equal(mUn.available, false);
});

await test("trial end date is exposed in /status and blocks requests after the cutoff for all accounts", async () => {
  const st = (await get("/status")).json;
  assert.equal(st.trial.endsAt, Date.parse("2027-01-26T20:36:27+01:00"));
  assert.equal(st.trial.ended, false);
  assert.equal(st.trial.label, "2027-01-26T19:36:27.000Z");
  const p3 = 17443;
  const accounts3 = path.join(TMP, "accounts3.json");
  fs.writeFileSync(accounts3, JSON.stringify({
    accounts: [
      { name: "one", host: `http://127.0.0.1:${mock.port}`, token: "pat-one" },
      { name: "two", host: `http://127.0.0.1:${mock.port}`, token: "pat-two" },
    ],
    active: "one", pins: {}, seen: {}, ignoredProfiles: [],
  }));
  const proxy3 = startProxy({
    DATABRICKS_PROXY_PORT: String(p3),
    DATABRICKS_PROXY_ACCOUNTS_FILE: accounts3,
    DATABRICKS_PROXY_USAGE_FILE: path.join(TMP, "usage3.json"),
    DATABRICKS_PROXY_LOG_FILE: path.join(TMP, "proxy3.log"),
    DATABRICKS_PROXY_MODELS_FILE: path.join(TMP, "models3.json"),
    DATABRICKS_PROXY_FAKE_CLI: JSON.stringify({ profiles: { profiles: [] } }),
    DATABRICKS_PROXY_TRIAL_END: "2020-01-01T00:00:00Z",
  });
  try {
    await proxy3.waitReady();
    const before = mock.state.requests.length;
    const r = await fetch(`http://127.0.0.1:${p3}/v1/chat/completions`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ model: "system.ai.gpt-oss-120b", max_tokens: 16, messages: [{ role: "user", content: "hi" }] }),
    });
    assert.equal(r.status, 403);
    const j = await r.json();
    assert.equal(j.error.code, "trial_expired");
    assert.match(j.error.message, /trial quota ended/);
    assert.equal(mock.state.requests.length, before, "no upstream request after the trial end");
    const s3 = await (await fetch(`http://127.0.0.1:${p3}/status`)).json();
    assert.equal(s3.trial.ended, true);
    const mcp = await (await fetch(`http://127.0.0.1:${p3}/mcp`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "chat", arguments: { model: "system.ai.gpt-oss-120b", prompt: "hi" } } }),
    })).json();
    assert.equal(mcp.result.isError, true);
    assert.match(mcp.result.content[0].text, /trial quota ended/);
    const models = await (await fetch(`http://127.0.0.1:${p3}/v1/models`)).json();
    assert.ok(models.data.length >= 50, "fallback catalog is still served");
    assert.equal(mock.state.requests.length, before, "catalog refresh does not call upstream after the trial end");
    // Local control routes still answer.
    assert.equal((await fetch(`http://127.0.0.1:${p3}/healthz`)).status, 200);
  } finally {
    proxy3.child.kill();
  }
});

await test("opencode.databricks.json is a valid provider snippet and the repo passes leak-check", async () => {
  const cfg = JSON.parse(fs.readFileSync(path.join(ROOT, "opencode.databricks.json"), "utf8"));
  const p = cfg.providers.databricks;
  assert.equal(p.package, "@opencode-ai/ai/providers/openai-compatible");
  assert.equal(p.settings.baseURL, "http://127.0.0.1:17341/v1");
  assert.ok(Object.keys(p.models).length >= 50);
  assert.ok(p.models["system.ai.gpt-oss-120b"]);
  assert.notEqual(p.models["system.ai.gpt-oss-120b"].disabled, true);
  assert.ok(Object.values(p.models).some((m) => m.disabled === true), "unapproved models are marked disabled");
  assert.ok(Object.values(p.models).filter((m) => m.disabled !== true).length >= 1);
  assert.equal(p.models["system.ai.gpt-oss-120b"].limit.output, 25000);
  assert.equal(p.models["system.ai.gemma-3-12b"].limit.output, 8192);
  assert.equal(p.models["system.ai.qwen3-next-80b-a3b-instruct"].limit.output, 10000);
  assert.equal(p.models["system.ai.qwen35-122b-a10b"].limit.output, 25000);
  assert.equal(p.models["system.ai.llama-4-maverick"].limit.output, 8192);
  const { execFileSync } = await import("node:child_process");
  execFileSync(process.execPath, [path.join(ROOT, "test", "leak-check.mjs")], { cwd: ROOT, stdio: "pipe" });
});

// ---- teardown ------------------------------------------------------------------
if (failed) {
  console.error("\n--- proxy log (tail) ---\n" + proxy.log().slice(-7000));
}
proxy.child.kill();
mock.server.close();
await sleep(100);
try { fs.rmSync(TMP, { recursive: true, force: true }); } catch {}

console.log(`\n${passed} passed, ${failed} failed`);
if (failed) {
  for (const f of failures) console.error(`\n${f.name}\n${f.e?.stack || f.e}`);
  process.exit(1);
}
process.exit(0);
