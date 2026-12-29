// Scans the repository files for credentials and personal workspace ids that
// must never be committed. Generic patterns only — this file is committed too.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SKIP_DIRS = new Set([".git", "node_modules"]);
const SKIP_FILES = new Set([
  "accounts.json", "opencode.json", "keys.json",
  ".databricks-proxy.log", ".databricks-usage.json", ".databricks-usage.jsonl", ".databricks-models.json",
  ".mind-automation-state.json",
]);

const PATTERNS = [
  { name: "Databricks PAT", re: /dapi[0-9a-f]{20,}/i },
  { name: "workspace host", re: /dbc-[0-9a-f]{6,}-[0-9a-f]{4,}\.cloud\.databricks\.com/i },
  { name: "Databricks token (dose)", re: /dose[0-9a-f]{20,}/i },
  { name: "long numeric workspace/account id", re: /\b\d{15,17}\b/ },
];

function* walk(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      if (SKIP_DIRS.has(entry.name)) continue;
      yield* walk(path.join(dir, entry.name));
    } else if (entry.isFile()) {
      yield path.join(dir, entry.name);
    }
  }
}

const hits = [];
for (const file of walk(ROOT)) {
  const rel = path.relative(ROOT, file).replace(/\\/g, "/");
  if (SKIP_FILES.has(path.basename(file))) continue;
  if (rel === "test/leak-check.mjs") continue;
  let text;
  try { text = fs.readFileSync(file, "utf8"); } catch { continue; }
  for (const { name, re } of PATTERNS) {
    const m = text.match(re);
    if (m) hits.push(`${rel}: ${name}: ${m[0]}`);
  }
}

if (hits.length) {
  console.error("leak-check FAILED:");
  for (const h of hits) console.error("  " + h);
  process.exit(1);
}
console.log("leak-check OK: no tokens, workspace hosts or numeric workspace ids in the repository");
