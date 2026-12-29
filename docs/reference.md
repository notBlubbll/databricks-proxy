# databricks-proxy reference

[Back to the README](../README.md)

## Accounts and routing

The plugin runs a local OpenAI-compatible proxy on `http://127.0.0.1:17341` and
registers the `databricks` provider against it. Every `/v1/*` request is
forwarded to a Databricks workspace's AI Gateway (Unity Gateway) unified MLflow
API:

```
http://127.0.0.1:17341/v1/chat/completions   ->  https://<workspace-host>/ai-gateway/mlflow/v1/chat/completions
http://127.0.0.1:17341/v1/responses          ->  https://<workspace-host>/ai-gateway/mlflow/v1/responses
http://127.0.0.1:17341/v1/models             ->  https://<workspace-host>/ai-gateway/mlflow/v1/models (cached)
```

No Unity Gateway CLI (`uv`/`ug`) is needed: the proxy only makes plain HTTPS
calls with a bearer token (`Authorization: Bearer <token>`, plus
`X-Databricks-Org-Id` when the account has an `orgId`).

### Accounts

Create a workspace first if needed: [databricks.com/try-databricks](https://www.databricks.com/try-databricks).
An **account** is one Databricks workspace login:

| Field | Meaning |
| --- | --- |
| `name` | Display name and stable account id (slugified). |
| `host` | Workspace URL, `https://<workspace-host>`. |
| `token` | A personal access token (`dapi...`). |
| `profile` | A Databricks CLI profile name. Its OAuth token is fetched with `databricks auth token -p <profile> -o json` and cached until shortly before it expires. |
| `orgId` | Optional workspace id sent as `X-Databricks-Org-Id`. Filled from the CLI profile's `workspace_id` when known. |

`accounts.json` (next to `index.js`, git-ignored — copy
[`accounts.json.example`](../accounts.json.example)) holds any number of
accounts, the active account, the default workspace host used by **Add
account**, and session pins. Valid Databricks CLI profiles are imported
automatically, so a machine that already ran `databricks auth login` works
with an empty account list. `DATABRICKS_HOST` + `DATABRICKS_TOKEN` are used as
a fallback account when nothing else is configured.

### Selection and failover

1. A session keeps its pinned account while it remains eligible. Pins persist
   for 14 days and are saved in `accounts.json`.
2. New sessions prefer the active account, then the eligible account with the
   fewest live sessions, then the lower request count today.
3. A **401** refreshes a CLI profile's token once, then moves the request to
   another account.
4. A **403 `PERMISSION_DENIED ... disabled for your workspace`** marks that
   model as disabled on that account and retries on another account that may
   have access. The dashboard shows the disabled count per account.
5. A **429** cools the account down (`Retry-After` honored, else 30 s) and
   retries patiently on the next account or after the backoff ladder.
6. **5xx**, connection failures, invalid SSE events pre-commit and empty
   streams are retried with backoff (up to 10 hard retries).
7. Other 4xx errors (deprecated model, bad request) are forwarded immediately.

### Add account

- `POST /accounts {"login":{"host":"https://<workspace-host>"}}` (or the
  **Add account** button in the dashboard) starts
  `databricks auth login --host <host> -p <new-profile>` in the background;
  when the browser sign-in finishes the new CLI profile is imported as an
  account. Without `host` the `defaultHost` from `accounts.json` (or
  `DATABRICKS_PROXY_DEFAULT_HOST`) is used.
- `POST /accounts {"add":{"name":"work","host":"https://<workspace-host>","token":"dapi...","orgId":"..."}}`
  adds a PAT account directly.
- **Logout** removes the account from the pool (CLI profiles are also added to
  `ignoredProfiles` so the next scan does not re-import them).

## Models and provider

`GET <workspace>/ai-gateway/mlflow/v1/models` lists the model services a
workspace can see (`system.ai.<model>`). The proxy caches the list for 10
minutes in `.databricks-models.json`; a built-in list of public `system.ai.*`
ids is used before the first successful fetch.

- **Auto-registration:** on startup the plugin adds/updates the `databricks`
  provider in OpenCode with the catalog and `@opencode-ai/ai/providers/openai-compatible`
  pointed at `http://127.0.0.1:17341/v1`. `DATABRICKS_PROXY_NO_REGISTER=1`
  disables it.
- **Manual config:** merge [`opencode.databricks.json`](../opencode.databricks.json)
  into `opencode.json` (`providers.databricks`). Regenerate it any time with
  `node index.js --emit-provider > opencode.databricks.json`; list ids with
  `node index.js --list-models` or `opencode models`.
- **Reasoning variants:** models are registered with `low`, `medium` and
  `high` variants (`reasoningEffort`, sent as `reasoning_effort`).
- **Availability:** `/v1/models` and the MCP `list_models` tool include the
  accounts that can currently serve each model.
- **Tool schemas:** some backing models (e.g. `llama-4-maverick`) reject the
  JSON Schema `pattern` keyword in tool definitions with `Invalid JSON schema -
  the "pattern" keyword is not supported`, while others accept it. The proxy
  strips `pattern` recursively from `tools[].function.parameters`,
  `functions[]`, `response_format.json_schema.schema` and `text.format.schema`
  before forwarding (property names under `properties` are preserved) and logs
  `stripped N "pattern" keyword(s) from tool schemas for <model>`.
- **Output limits:** Databricks rejects `max_tokens` above a model's
  `max_output_tokens` (`max_tokens (32768) cannot exceed 25000`). The provider
  advertises the measured limits — 25000 for `gpt-oss-120b`, `gpt-oss-20b`,
  `qwen35-122b-a10b` (and DeepSeek V4.1 Flash), 10000 for
  `qwen3-next-80b-a3b-instruct`, 8192 for `gemma-3-12b`, `llama-4-maverick` and
  `meta-llama-3.x`, 8192 as the safe default — and the proxy clamps
  `max_tokens` / `max_completion_tokens` / `max_output_tokens` to that limit
  before forwarding (MCP `chat` clamps too). `/v1/models` reports
  `max_output_tokens`.
- **Probe:** `POST /models/probe` (or `node index.js --probe-models`, RPC
  `probeModels`) sends a tiny chat completion to every catalog model across all
  accounts. Models that fail on every account (unapproved 403, deprecated, not
  a chat model, ...) are stored in `.databricks-models.json` under `disabled`
  with their reason; provider registration sets `enabled: false` for them and
  `--emit-provider` writes `"disabled": true`. `/v1/models` entries carry
  `available` and `disabled_reason`; `/status` shows `catalog.disabled` and
  `catalog.disabledModels`.

## Local API

Base URL: `http://127.0.0.1:17341`. Keep it private: status responses include
workspace hosts and masked credential hints, never full tokens.

| Route | Purpose |
| --- | --- |
| `GET /healthz` | `databricks-proxy OK`. |
| `GET /v1/models`, `GET /v1/models/<id>` | Model catalog with `available`, `disabled_reason` and account availability. |
| `POST /models/probe` | Ping every catalog model across all accounts and persist the disabled list. |
| `POST /v1/chat/completions`, `POST /v1/responses` | Streaming or non-streaming proxy calls. |
| `GET /status` | Streams, retries, accounts, catalog, `trial: { endsAt, ended, label }`, recent errors and usage glance. |
| `GET /accounts` | Accounts, active id, pins, default host (credentials masked). |
| `POST /accounts` | Account actions below. |
| `GET /accounts/reveal?slot=N` | Full token or profile of slot N (loopback only, refused to browser origins). |
| `GET /usage` | Usage by window (`24u`, `24h`, `7d`, `30d`, `all`), model and account. |
| `GET /usage/series` | Time buckets (`window`, `bucket` ms, optional `account`). |
| `POST /mcp` | MCP Streamable HTTP endpoint (JSON-RPC 2.0). |

`POST /accounts` body actions:

| Body | Action |
| --- | --- |
| `{"accounts":[{...}]}` | Replace the persisted accounts. |
| `{"add":{...}}` or `{"add":"dapi..."}` | Add or update an account. |
| `{"login":{}}` or `{"login":{"host":"..."}}` | Start `databricks auth login` and import the profile. |
| `{"setActive":"<id>"}` | Make an account active and repin live sessions. |
| `{"switch":true}` | Rotate the active account to the next eligible one. |
| `{"remove":"<id>"}` / `{"logout":"<id>"}` | Remove an account. |
| `{"rename":{"id":"<id>","name":"..."}}` | Rename an account. |
| `{"pin":{"session":"<sid>","account":"<id>"}}`, `{"unpin":"<sid>"}` | Force or clear a session pin. |
| `{"defaultHost":"https://..."}` | Set the workspace host used by **Add account**. |
| `{"refresh":true}` | Clear cooldowns/model marks, rescan CLI profiles, refetch the catalog. |

### MCP endpoint

`POST http://127.0.0.1:17341/mcp` speaks MCP Streamable HTTP (JSON responses):
`initialize`, `tools/list`, `tools/call`, `ping`. Tools:

| Tool | Purpose |
| --- | --- |
| `list_models` | Model ids, display names, families and serving accounts. |
| `chat` | `{model, prompt, system?, max_tokens?, temperature?}` — non-streaming chat through the account pool. |
| `usage` | Token usage and estimated cost for a window. |
| `accounts` | Configured accounts (masked) and the active one. |

[`opencode.mcp.json`](../opencode.mcp.json) shows both MCP servers: the local
proxy (`databricks_proxy` -> `http://127.0.0.1:17341/mcp`, `oauth: false`,
`codemode: false` so the tools stay on the provider's native tool list as
`databricks_proxy_list_models`, `databricks_proxy_chat`,
`databricks_proxy_usage`, `databricks_proxy_accounts` — use an underscore in the
server name: models such as `llama-4-maverick` cannot parse hyphenated function
names and print `[databricks-proxy_list_models()]` as text; with Code Mode
enabled smaller models also print `search({ namespace: ... })` as text instead
of calling it) and
the Databricks Unity Gateway MCP service (`databricks_genie` ->
`https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp`,
OAuth scope `ai-gateway offline_access`). The service URL pattern is
`https://<workspace-host>/ai-gateway/mcp-services/<catalog>.<schema>.<service>`;
`/ml/ai-gateway/mcp?o=<workspace-id>` is the workspace UI page, not the MCP
endpoint.

### Desktop panel RPC

The `gui/` panel (plugin.toml contract 1.15, id `databricks`) uses the server
RPC `databricks.panel` with methods `status`, `usage`, `series`, `accounts`,
`addAccount`, `logoutAccount`, `setActiveAccount`, `switchAccount`, `refresh`,
`probeModels`.

## Configuration

State, usage, logs and the model cache live beside `index.js` by default; keep
`accounts.json` private.

| Environment variable | Default or format |
| --- | --- |
| `DATABRICKS_PROXY_PORT` | `17341` (loopback only) |
| `DATABRICKS_PROXY_ACCOUNTS_FILE` | `accounts.json` |
| `DATABRICKS_PROXY_USAGE_FILE`, `DATABRICKS_PROXY_USAGE_LOG` | `.databricks-usage.json`, `.databricks-usage.jsonl` |
| `DATABRICKS_PROXY_LOG_FILE` | `.databricks-proxy.log` |
| `DATABRICKS_PROXY_MODELS_FILE` | `.databricks-models.json` |
| `DATABRICKS_PROXY_UPSTREAM` | Override the upstream base URL (tests / gateways) |
| `DATABRICKS_PROXY_PRICING` | `model=in/out/cached,...` USD per 1M tokens (no `system.ai.` prefix) |
| `DATABRICKS_PROXY_DEFAULT_HOST` | Workspace host used by **Add account** |
| `DATABRICKS_PROXY_TRIAL_END` | `2027-01-26T20:36:27+01:00` (Jan 26, 2027 8:36:27 PM GMT+1). After this instant every upstream request is blocked for all accounts (`403`, `error.code = "trial_expired"`); `off` disables the cutoff |
| `DATABRICKS_PROXY_CLI` | `databricks` — CLI binary used for profiles/tokens |
| `DATABRICKS_PROXY_FAKE_CLI` | JSON fixture for the CLI (tests) |
| `DATABRICKS_HOST`, `DATABRICKS_TOKEN` | Fallback single account |
| `DATABRICKS_PROXY_BUFFER` | on; `0` streams instead of buffering whole turns |
| `DATABRICKS_PROXY_BACKOFF_MS`, `DATABRICKS_PROXY_RL_BACKOFF_MS` | hard / rate-limit backoff ladders |
| `DATABRICKS_PROXY_RL_BUDGET_MS` | `600000` patient-retry budget |
| `DATABRICKS_PROXY_NO_REGISTER=1` | Disable provider auto-registration |
| `DATABRICKS_PROXY_DEBUG=1` | Verbose logging |

### Usage and cost

Every completed request appends one record to `.databricks-usage.jsonl` (30-day
retention, 5 MB cap) and updates the lifetime snapshot. Token counts are the
upstream's own (`usage` in chunks or `response.completed`); requests without
usage are estimated from bytes and flagged `est`. Costs are estimates from
Databricks' pay-per-token DBU table (`$0.07/DBU` for open models) and list
prices for proprietary models; models without pricing show zero cost.
`Today` starts at midnight UTC.

### Standalone and tests

```sh
node index.js                 # standalone server on 127.0.0.1:17341
node index.js --list-models   # print catalog ids
node index.js --emit-provider # print an OpenCode provider config JSON
node index.js --probe-models  # ping every catalog model; persist the disabled list
npm test                      # unit + HTTP + MCP + GUI tests against a mock upstream
npm run leak-check            # no tokens, workspace hosts or numeric ids in the repo
```
