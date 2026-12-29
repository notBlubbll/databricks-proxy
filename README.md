# databricks-proxy

Use **Databricks AI Gateway** models in **OpenCode V2**. The plugin runs a local
OpenAI-compatible proxy for the Databricks unified MLflow API and adds:

- a **Databricks** model provider (auto-registered with the live model catalog),
- a **multi-account pool**: several workspaces or PATs / Databricks CLI logins,
  session pinning, active-account switching and failover when a token is
  rejected, a model is disabled on a workspace, or an account is rate-limited,
- a **Desktop dashboard** for tokens by model, spend over time, per-account
  usage, recent errors and account management,
- an **MCP endpoint** (`POST /mcp`) that lets OpenCode list and chat with the
  models through the same pool.

No Unity Gateway CLI (`uv` / `ug`) is required — everything is plain HTTPS API
calls with a bearer token.

[Quick start](#quick-start) · [Multiple accounts](#multiple-accounts) · [Provider and model list](#provider-and-model-list) · [Dashboard](#dashboard) · [MCP](#mcp) · [Configuration and API](docs/reference.md)

## Quick start

1. Copy this repository to `~/.config/opencode/plugins/databricks-proxy/`.
   OpenCode discovers the plugin automatically — no build step.
2. Sign in to Databricks in one of two ways (see
   [Set up a Databricks account](#set-up-a-databricks-account) if you do not
   have a workspace yet):
   - **Databricks CLI:** `databricks auth login --host https://<workspace-host>`
     (valid CLI profiles are imported automatically, tokens refresh on their own), or
   - **PAT:** copy `accounts.json.example` to `accounts.json` and fill in
     `host`, `token` (`dapi...`) and optional `orgId` for one or more accounts.
3. Pick a model under **Databricks** in OpenCode, or try it from the terminal:

   ```sh
   opencode models | grep system.ai
   opencode run -m databricks/system.ai.gpt-oss-120b "hello"
   ```

   The provider is registered at runtime; `opencode.databricks.json` is the
   same provider config for manual merging into `opencode.json`.
4. In OpenCode Desktop run **Databricks: Show usage** for the dashboard, or
   check `http://127.0.0.1:17341/status`.

> **Keep the proxy local.** Anything that can reach `http://127.0.0.1:17341`
> can spend your Databricks model quota. `accounts.json`, `opencode.json` and
> the runtime files are git-ignored.

## Set up a Databricks account

1. Sign up for a free Databricks trial at
   [databricks.com/try-databricks](https://www.databricks.com/try-databricks) and
   create a workspace — its URL is your `host`, `https://<workspace-host>`.
2. Give the proxy a credential for that workspace:
   - **Databricks CLI (recommended):** install the Databricks CLI, then run
     `databricks auth login --host https://<workspace-host>`. Valid CLI profiles
     are imported automatically and their OAuth tokens refresh on their own.
   - **Personal access token:** in the workspace open **Settings → Developer →
     Access tokens → Generate new token**, then put `host` and the `dapi...`
     token in `accounts.json` (see [Multiple accounts](#multiple-accounts)).
3. Check which models the workspace can use: `node index.js --probe-models`
   pings every catalog model and disables the ones that are unapproved or
   deprecated. Trial workspaces usually only have the open models enabled:
   `gpt-oss-120b`, `gpt-oss-20b`, `gemma-3-12b`, `llama-4-maverick`,
   `meta-llama-3-3-70b-instruct`, `qwen3-next-80b-a3b-instruct`,
   `qwen35-122b-a10b`.

## Multiple accounts

Each account is one workspace login in `accounts.json` (git-ignored):

```json
{
  "accounts": [
    { "name": "work", "host": "https://<workspace-host>", "token": "dapi...", "orgId": "<workspace-id>" },
    { "name": "personal", "host": "https://<other-workspace-host>", "profile": "DEFAULT" }
  ],
  "active": "work",
  "defaultHost": "https://<workspace-host>"
}
```

- `token` is a personal access token; `profile` names a Databricks CLI profile
  whose OAuth token is fetched with `databricks auth token -p <profile>` and
  cached until shortly before it expires.
- Existing Databricks CLI profiles are imported automatically — a machine with
  `databricks auth login` already configured needs no `accounts.json`.
- **Add account** in the dashboard (or `POST /accounts {"login":{}}`) starts
  `databricks auth login` for `defaultHost` and imports the new profile when
  the browser sign-in finishes. PAT accounts can be added with
  `POST /accounts {"add":{...}}`.
- **Set active** makes an account the first choice for new sessions and moves
  live sessions to it; **Logout** removes an account from the pool.
- A session stays pinned to its account. On a 401 the proxy refreshes or moves
  to another account; on `403 ... disabled for your workspace` it remembers the
  model as disabled on that workspace and retries on an account that can serve
  it; on 429 it cools the account down and retries patiently.

## Provider and model list

- The plugin registers the `databricks` provider with
  `@opencode-ai/ai/providers/openai-compatible` at
  `http://127.0.0.1:17341/v1`, with models from
  `GET https://<workspace-host>/ai-gateway/mlflow/v1/models` (cached for 10
  minutes in `.databricks-models.json`, with a built-in fallback list of public
  `system.ai.*` ids).
- `opencode.databricks.json` holds the full provider snippet (53 models) for
  manual configuration; regenerate it with `node index.js --emit-provider`.
- `node index.js --list-models` prints the catalog ids; `opencode models`
  lists them once the provider is loaded.
- Models are registered with `low` / `medium` / `high` reasoning variants
  (`reasoningEffort`, sent upstream as `reasoning_effort`).
- **Tool schema compatibility:** JSON Schema `pattern` keywords are stripped
  from tool definitions before forwarding — some Databricks-backed models
  (e.g. `llama-4-maverick`) reject them with `Invalid JSON schema - the
  "pattern" keyword is not supported` (a property literally named `pattern` is
  kept).
- **Output limits:** each model advertises Databricks' real `max_output_tokens`
  (`gpt-oss-120b`, `gpt-oss-20b`, `qwen35-122b-a10b`: 25000;
  `qwen3-next-80b-a3b-instruct`: 10000; `gemma-3-12b`, `llama-4-maverick`,
  `meta-llama-3-3-70b-instruct`: 8192) so OpenCode never asks for more than the
  endpoint accepts; the proxy also clamps `max_tokens` / `max_completion_tokens`
  / `max_output_tokens` to that limit before forwarding.
- **Working models only:** `node index.js --probe-models` (or
  `POST /models/probe`) pings every catalog model with a tiny chat completion
  across all accounts and records the ones that fail — unapproved
  (`403 ... disabled for your workspace`), deprecated, or not a chat model — in
  `.databricks-models.json`. Disabled models are registered with
  `enabled: false` / `"disabled": true`, so the picker only shows working
  models; `/v1/models` and MCP `list_models` report `available` and
  `disabled_reason`.

## Trial end date

The Databricks trial quota ends on **Jan 26, 2027, 8:36:27 PM GMT+1**
(`2027-01-26T19:36:27Z`). From that instant every request to Databricks is
blocked for **all accounts**: proxied `/v1/*` requests answer `403` with
`error.code = "trial_expired"`, MCP `chat` errors, and the catalog refresh
stops calling upstream (cached or built-in model ids are still listed;
`/status`, `/usage`, `/accounts`, `/healthz` keep working). `/status` reports
`trial: { endsAt, ended, label }`. Override the cutoff with
`DATABRICKS_PROXY_TRIAL_END=<ISO date>` or disable it with
`DATABRICKS_PROXY_TRIAL_END=off`.

## Dashboard

**Databricks: Show usage** opens a panel laid out like OpenCode's Context page:

- **Header** — tokens, requests, cache hit rate and estimated API cost for
  `Today | 24h | 7d | 30d | All`, plus a share rail of the window's models.
- **Tokens by model** — one tile per model with usage, tinted by model family.
- **Over time** — Requests / Tokens / Cost bars, coloured by the dominant model
  family of each bin.
- **Models** — ranked rows; expand one for input, cached, reasoning, latency,
  decode speed and cost, and **Switch this session to …**.
- **Recent errors** — the newest upstream failures (status, model, request id).
- **Accounts** — each account with host, credential kind (pat / cli), status
  (active / cooling / N live), today's tokens and requests, disabled models,
  and **Set active** / **Logout**; **Add account** starts a new login.

The panel reads the same reports as the HTTP routes over the server RPC
`databricks.panel` (`status`, `usage`, `series`, `accounts`, `addAccount`,
`logoutAccount`, `setActiveAccount`, `switchAccount`, `refresh`).

## MCP

The proxy exposes a Streamable HTTP MCP endpoint at
`http://127.0.0.1:17341/mcp` with four tools:

| Tool | Purpose |
| --- | --- |
| `list_models` | Model ids, names, families and which accounts can serve them. |
| `chat` | Ask a Databricks model a prompt through the account pool. |
| `usage` | Token usage and estimated cost for a window. |
| `accounts` | Configured accounts (masked) and the active one. |

Add it to OpenCode (see `opencode.mcp.json`):

```jsonc
{
  "mcp": {
    "servers": {
      "databricks_proxy": {
        "type": "remote",
        "url": "http://127.0.0.1:17341/mcp",
        "oauth": false,
        "codemode": false
      }
    }
  }
}
```

Use an **underscore** in the server name (`databricks_proxy`, not
`databricks-proxy`): native tool names are `<server>_<tool>`, and models such as
`llama-4-maverick` fail to parse hyphenated function names — they print
`[databricks-proxy_list_models()]` as text instead of calling the tool.
`codemode: false` keeps the four tools on the provider's native tool list
(`databricks_proxy_list_models`, `databricks_proxy_chat`,
`databricks_proxy_usage`, `databricks_proxy_accounts`), so smaller Databricks
models call them directly instead of printing `search({ namespace:
"databricks-proxy" })` as plain text. Under the default Code Mode the tools are
found with `search({ namespace: "databricks_proxy" })` and called as
`tools.databricks_proxy.chat({...})` inside `execute`.

`opencode.mcp.json` also shows the Databricks Unity Gateway MCP service
(`system.ai.genie_one_mcp`):

```jsonc
{
  "mcp": {
    "servers": {
      "databricks_genie": {
        "type": "remote",
        "url": "https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp",
        "oauth": { "scope": "ai-gateway offline_access" }
      }
    }
  }
}
```

Use the `/ai-gateway/mcp-services/<catalog>.<schema>.<service>` URL for MCP
clients — `/ml/ai-gateway/mcp?o=<workspace-id>` is the workspace UI page.

## API or MCP?

**The model provider calls the Databricks REST API directly — MCP is not
involved in the provider path.** Every `/v1/*` request is forwarded over HTTPS
to the workspace's AI Gateway unified MLflow API:

```
POST https://<workspace-host>/ai-gateway/mlflow/v1/chat/completions
POST https://<workspace-host>/ai-gateway/mlflow/v1/responses
GET  https://<workspace-host>/ai-gateway/mlflow/v1/models
Authorization: Bearer <PAT or CLI OAuth token>
X-Databricks-Org-Id: <workspace-id>        (when known)
```

No Unity Gateway CLI (`uv` / `ug`) is needed. MCP is optional and separate:

- `http://127.0.0.1:17341/mcp` — the proxy's own MCP endpoint (tools
  `list_models`, `chat`, `usage`, `accounts`); its `chat` tool calls the same
  REST API through the account pool. Registered as `databricks_proxy` with
  `codemode: false` so the tools are native (`databricks_proxy_chat`, ...);
  with Code Mode enabled they are found with
  `search({ namespace: "databricks_proxy" })` and called as
  `tools.databricks_proxy.chat({...})` inside `execute`.
- `https://<workspace-host>/ai-gateway/mcp-services/system.ai.genie_one_mcp` —
  Databricks' own Unity Gateway MCP service (Genie One), independent of the
  model proxy and configured as `databricks-genie` in `opencode.mcp.json`.

## Privacy and no leaks

- `accounts.json`, `opencode.json`, `.databricks-usage.*`, `.databricks-proxy.log`
  and `.databricks-models.json` are git-ignored.
- `npm run leak-check` scans the repository for Databricks PATs, workspace
  hosts and long numeric workspace/account ids.
- Status and dashboard output show workspace hosts and masked credential hints
  only; full tokens are returned by the loopback-only `/accounts/reveal`.

## More information

- [Accounts, routing, local API, MCP tools, configuration and tests](docs/reference.md)
- [MIT license](LICENSE)
