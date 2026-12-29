// The row sections of the tab: "Models" (one row per model, expanding into the
// figures), "Accounts" (Databricks accounts with today's usage and actions) and
// "Recent errors" (the newest upstream failures /status records). Rows follow
// the layout of OpenCode's Context page ledger.
const ui = require("@opencode/ui");
const fmt = require("./format");
const { LINE, LINE_MED, MICRO, TINY, FAMILY_ICON, compact, rText } = require("./shared");

const VISIBLE_ROWS = 6;

function barWidth(innerW) {
  return Math.max(44, Math.min(116, Math.round(innerW * (innerW >= 420 ? 0.22 : 0.16))));
}

// A thin track with a filled part, the way the Context page draws a share.
function miniBar(barW, fw, fill, opacity) {
  return ui.box({ w: barW, h: 3, radius: 1.5, fill: "surface-3", shrink: false }, fw > 0 ? [
    ui.box({ w: Math.min(barW, Math.max(2, fw)), h: 3, radius: 1.5, fill, opacity }),
  ] : []);
}

function notify(env, message) {
  try {
    const toast = env.Toast;
    const show = toast && (toast.Show || toast.ShowAsync);
    if (typeof show === "function") show.call(toast, { title: message, variant: "info" });
  } catch {}
}

function switchModel(env, row) {
  try {
    env.Composer.SetModel("databricks", row.id);
    notify(env, `Switched this session to ${row.name}`);
  } catch {
    notify(env, `${row.name} isn't available right now`);
  }
}

function plural(n, word) {
  return `${Math.round(n)} ${word}${Math.round(n) === 1 ? "" : "s"}`;
}

function setFocus(env, id, ev) {
  const state = env.state;
  if (ev && ev.entered) {
    if (state.focus !== id) { state.focus = id; env.refresh(); }
  } else if (state.focus === id) {
    state.focus = null;
    env.refresh();
  }
}

function details(env, view, row, last) {
  const lines = [
    `${plural(row.requests, "request")} · ${fmt.fmtCost(row.cost)} · avg ${fmt.fmtMs(row.avgMs)}`,
    `Input ${fmt.fmtTokens(row.input)} · ${fmt.fmtPct(row.cachedPct)} cached · ${fmt.fmtTokens(row.uncached)} uncached`,
    `Output ${fmt.fmtTokens(row.output)}${row.reasoning > 0 ? ` · reasoning ${fmt.fmtTokens(row.reasoning)}` : ""} · first token ${row.ttftN > 0 && row.ttftMs > 0 ? fmt.fmtMs(row.ttftMs) : "—"}`,
    `${fmt.fmtTps(row)} decode`,
  ];
  const switchLabel = `Switch this session to ${row.name}`;
  return ui.col(
    { key: `row-x-${row.id}`, w: "full", py: 7, gap: 3, fill: "surface-1", corners: last ? [0, 0, 5.5, 5.5] : undefined },
    lines.map((text, i) => ui.row({ key: `row-x-${row.id}-${i}`, w: "full", pl: 33, pr: 12 }, [
      ui.text(text, { ...MICRO, color: "text-muted", wrap: true, shrink: true, minW: 0 }),
    ])).concat([
      ui.row(
        { key: `row-switch-${row.id}`, role: "button", label: switchLabel, w: "full", h: 24, pl: 33, pr: 12, gap: 6, align: "center", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, onPress: view.Handler(() => switchModel(env, row)) },
        [
          ui.icon("square-arrow-top-right", { size: 12, color: "icon-weak" }),
          ui.text(switchLabel, { ...MICRO, color: "text-interactive", noWrap: true }),
        ],
      ),
    ]),
  );
}

function buildModels(env, view, pal, v, innerW) {
  const state = env.state;
  const focus = state.selected || state.focus;
  const barW = barWidth(innerW);
  const expanded = state.showAll || v.rows.slice(VISIBLE_ROWS).some((row) => row.id === state.selected);
  const visible = expanded ? v.rows : v.rows.slice(0, VISIBLE_ROWS);
  const rows = [];

  visible.forEach((row, index) => {
    const first = index === 0;
    const selected = state.selected === row.id;
    const last = index === visible.length - 1 && !selected;
    const lit = !focus || focus === row.id;
    const corners = first && last ? [5.5, 5.5, 5.5, 5.5] : first ? [5.5, 5.5, 0, 0] : last ? [0, 0, 5.5, 5.5] : undefined;
    const cat = pal.family(row.family);
    const fw = Math.round(Math.max(0, Math.min(1, row.share)) * barW);
    const help = `${row.name} · ${fmt.fmtTokens(row.tokens)} tokens (${fmt.fmtPct(row.share * 100)}) · ${plural(row.requests, "request")} · ${fmt.fmtCost(row.cost)} · avg ${fmt.fmtMs(row.avgMs)}`;
    rows.push(ui.frame(
      {
        key: `row-${row.id}`,
        role: "button",
        label: row.name,
        w: "full",
        h: 28,
        corners,
        fill: selected ? "surface-1" : lit && focus ? "surface-hover" : undefined,
        hover: "surface-hover",
        press: "surface-press",
        hoverTransition: 0.18,
        help,
        onHover: view.Handler((ev) => setFocus(env, row.id, ev)),
        onPress: view.Handler(() => {
          state.selected = selected ? null : row.id;
          env.refresh();
        }),
      },
      compact([
        !first && ui.box({ pin: { left: 0, right: 0, top: 0 }, h: 0.5, fill: "border-weak" }),
        ui.row({ pin: { left: 0, right: 0, top: 0, bottom: 0 }, px: 12, gap: 8, align: "center" }, compact([
          ui.icon(FAMILY_ICON[row.family] || "cube", { size: 13, color: selected || (lit && focus) ? "text-chrome" : cat.iconHex, opacity: lit ? 1 : 0.5 }),
          ui.text(row.name, { ...(selected ? LINE_MED : LINE), color: "text-chrome", truncate: true, shrink: true, minW: 0, grow: 1 }),
          miniBar(barW, fw, lit && focus ? "surface-inverse" : cat.dotHex, lit ? 1 : 0.4),
          rText(fmt.fmtTokens(row.tokens), 46, { ...LINE_MED, tabular: true, color: "text-chrome", noWrap: true }),
          rText(fmt.fmtPct(row.share * 100), 38, { ...MICRO, tabular: true, color: "text-faint", noWrap: true }),
        ])),
      ]),
    ));
    if (selected) rows.push(details(env, view, row, index === visible.length - 1));
  });

  if (!expanded && v.rows.length > VISIBLE_ROWS) {
    const label = `Show all ${v.rows.length} models`;
    rows.push(ui.row(
      { key: "rows-more", role: "button", label, w: "full", h: 24, px: 12, align: "center", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, onPress: view.Handler(() => { state.showAll = true; env.refresh(); }) },
      [ui.text(label, { ...MICRO, color: "text-faint" })],
    ));
  }

  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

function accountStatus(a) {
  if (a.needsLogin) return "login needed";
  if (a.cooling) return a.cooldownUntil ? `cooling ${fmt.fmtCountdown((a.cooldownUntil - Date.now()) / 1000)}` : "cooling";
  if (a.liveSessions > 0) return `${a.liveSessions} live`;
  if (a.active) return "active";
  return "idle";
}

function accountHelp(a) {
  const bits = [a.hostLabel || a.label];
  bits.push(a.kind === "pat" ? "personal access token" : a.kind === "cli" ? "Databricks CLI profile" : a.source || "account");
  if (a.hint) bits.push(`credential ${a.hint}`);
  if (a.orgId) bits.push(`workspace ${a.orgId}`);
  if (a.modelsDisabled > 0) bits.push(`${a.modelsDisabled} model(s) disabled on this workspace`);
  bits.push(`${fmt.fmtTokens(a.tokensToday)} tokens today · ${a.requestsToday} request(s) · ${fmt.fmtCost(a.costToday)}`);
  if (a.needsLogin && a.needsLoginReason) bits.push(a.needsLoginReason);
  bits.push(accountStatus(a));
  return bits.join(" · ");
}

function buildAccounts(env, view, pal, v, innerW) {
  const rows = [];
  if (!v.accounts.length) {
    rows.push(ui.row({ key: "accounts-none", w: "full", h: 28, px: 12, align: "center" }, [
      ui.text("No Databricks accounts loaded. Log in with `databricks auth login` or add one to accounts.json.", { ...MICRO, color: "text-faint" }),
    ]));
  } else {
    const inlineActions = innerW >= 380;
    v.accounts.forEach((a, index) => {
      const bad = a.needsLogin || a.cooling;
      const busy = a.liveSessions > 0 && !bad;
      const displayLabel = `acc${a.ordinal}`;
      const tag = a.kind === "pat" ? "pat" : a.kind === "cli" ? "cli" : (a.source || "account");
      const sub = [a.hostLabel, tag, accountStatus(a)].filter(Boolean).join(" · ");
      const hoverLabel = a.hostLabel || a.label;
      const setActiveBtn = a.cooling
        ? ui.row({
            key: `account-cooling-${a.id}`, h: 20, px: 7, center: true, radius: 4, fill: "surface-1",
            help: `${displayLabel} is cooling. Set active becomes available ${a.cooldownUntil ? `in ${fmt.fmtCountdown((a.cooldownUntil - Date.now()) / 1000)} (${fmt.fmtClock(a.cooldownUntil)} local time)` : "after the cooldown"}.`,
          }, [ui.text("Set active", { ...MICRO, color: "text-faint", noWrap: true })])
        : a.needsLogin ? null : a.active
        ? ui.row({ key: `account-active-${a.id}`, h: 20, px: 7, center: true, radius: 4, fill: "surface-1", border: "border-base", borderWidth: 0.5, help: `${displayLabel} is the active account (${hoverLabel})` }, [
            ui.text("Active", { ...MICRO, color: "text-muted", noWrap: true }),
          ])
        : ui.row(
            { key: `account-set-active-${a.id}`, role: "button", label: `Set active account ${displayLabel}`, h: 20, px: 7, center: true, radius: 4, fill: "surface-2", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, help: `Use ${displayLabel} as the active account (${hoverLabel}) for new sessions`, onPress: view.Handler(() => { if (env.setActiveAccount) env.setActiveAccount(a.id); }) },
            [ui.text("Set active", { ...MICRO, color: "text-chrome", noWrap: true })],
          );
      const logoutBtn = ui.row(
        { key: `account-logout-${a.id}`, role: "button", label: "Logout", h: 20, px: 7, center: true, radius: 4, fill: "surface-2", hover: "surface-hover", press: "surface-press", hoverTransition: 0.14, help: `Remove ${displayLabel} (${hoverLabel}) from the account pool`, onPress: view.Handler(() => { if (env.logoutAccount) env.logoutAccount(a.id); }) },
        [ui.text("Logout", { ...MICRO, color: "text-muted", noWrap: true })],
      );
      if (index > 0) rows.push(ui.box({ key: `account-sep-${a.id}`, w: "full", h: 0.5, fill: "border-weak" }));
      const actions = ui.row({ key: `account-actions-${a.id}`, gap: 6, shrink: false, align: "center" }, compact([setActiveBtn, logoutBtn]));
      const usageLine = `Today ${fmt.fmtTokens(a.tokensToday)} tokens · ${a.requestsToday} req · ${fmt.fmtCost(a.costToday)}${a.modelsDisabled > 0 ? ` · ${a.modelsDisabled} model(s) disabled` : ""}`;
      const details = ui.col({
        key: `account-details-${a.id}`, gap: 3, minW: 0,
        ...(inlineActions ? { grow: 1, shrink: true } : { w: "full" }),
      }, [
        ui.row({ w: "full", gap: 6, align: "center", help: accountHelp(a) }, [
          ui.icon(bad ? "warning" : "lock", { size: 13, color: bad ? "icon-weak" : busy ? "status-success" : "icon-weak" }),
          ui.col({ gap: 1, shrink: true, minW: 0, grow: 1 }, compact([
            ui.row({ w: "full", gap: 4, align: "center" }, [
              ui.text(`[${displayLabel}]`, { ...MICRO, weight: a.active ? "semibold" : "regular", color: "text-chrome", noWrap: true, shrink: false }),
              ui.text(sub, { ...TINY, color: "text-muted", truncate: true, shrink: true, minW: 0 }),
            ]),
            ui.text(usageLine, { ...TINY, color: "text-faint", truncate: true, shrink: true, minW: 0 }),
          ])),
        ]),
      ]);
      const row = { key: `account-${a.id}`, w: "full", px: 12, py: 6 };
      rows.push(inlineActions
        ? ui.row({ ...row, gap: 8, align: "center" }, [details, actions])
        : ui.col({ ...row, gap: 3 }, [details, ui.row({ w: "full", justify: "end" }, [actions])]));
    });
  }
  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

function buildErrors(env, view, pal, v, innerW) {
  if (!v.errors.length) return null;
  const rows = v.errors.map((e, i) => {
    const statusText = e.status != null ? `HTTP ${e.status}` : e.kind;
    const head = `${fmt.fmtClock(e.at)} · ${statusText}${e.model ? ` · ${e.model}` : ""}`;
    return ui.row({ key: `err-${i}`, w: "full", px: 12, py: 5, gap: 8, align: "center", help: e.detail || head }, [
      ui.icon("warning", { size: 13, color: "icon-weak" }),
      ui.col({ gap: 1, shrink: true, minW: 0, grow: 1 }, [
        ui.text(head, { ...MICRO, color: "text-muted", noWrap: true }),
        ui.text(e.detail || "—", { ...TINY, color: "text-faint", truncate: true, shrink: true, minW: 0 }),
      ]),
    ]);
  });
  return ui.col({ w: "full", radius: 6, fill: "bg-base", border: "border-base", borderWidth: 0.5, pad: 0.5 }, rows);
}

module.exports = { buildModels, buildAccounts, buildErrors };
