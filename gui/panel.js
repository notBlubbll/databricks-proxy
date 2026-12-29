// Composes the Databricks tab: header and share rail, then the tile map, the
// time strip, the model rows, the recent errors and the accounts section, laid
// out like OpenCode's Context page. Everything here is synchronous: data
// arrives through env.state.
const ui = require("@opencode/ui");
const palette = require("./palette");
const { buildView } = require("./shape");
const fmt = require("./format");
const charts = require("./charts");
const ledger = require("./ledger");
const { LINE, SUB, MICRO, compact, gap, inlineDot, modeBtn, sectionHeader, statusCard } = require("./shared");

const WINDOWS = ["24u", "24h", "7d", "30d", "all"];

function header(env, view, v) {
  const state = env.state;
  const total = v.totals.input + v.totals.output;
  const requests = Math.round(v.totals.requests);
  const tokens = `${fmt.fmtTokens(total)}\u2009𝐓`;
  const second = `${requests} request${requests === 1 ? "" : "s"}`;
  const left = ui.row({ align: "center", gap: 0, shrink: false, help: "Tokens sent and received in this window, requests, cache hit rate and estimated API cost." }, compact([
    ui.text(tokens, { size: 16, weight: "medium", lineHeight: 20, tracking: -0.04, tabular: true, color: "text-chrome", noWrap: true }),
    gap(7),
    inlineDot(),
    gap(7),
    ui.text(second, { ...LINE, tabular: true, color: "text-muted", noWrap: true }),
    gap(7),
    inlineDot(),
    gap(7),
    ui.text(`${fmt.fmtPct2(v.totals.cachedPct)}\u2009ℂ`, { ...MICRO, tabular: true, color: "text-faint", noWrap: true }),
    gap(7),
    inlineDot(),
    gap(7),
    ui.text(fmt.fmtCost(v.totals.cost), { ...MICRO, tabular: true, color: "text-faint", noWrap: true }),
  ]));

  const right = ui.row({ gap: 2, align: "center", shrink: false }, WINDOWS.map((win) => modeBtn(view, `pw-${win}`, fmt.windowLabel(win), state.win === win, () => {
    state.win = win;
    env.refresh();
    env.reload();
  })));

  // Wrap the filters as a group only when the actual labels no longer fit.
  return ui.row({ key: "databricks-head", w: "full", wrap: true, align: "center", justify: "between", gap: 4 }, [left, right]);
}

// A thin proportional bar: each model's share of the window's tokens.
function rail(env, pal, v) {
  const state = env.state;
  if (v.rail.length === 0) return ui.box({ key: "databricks-rail", w: "full", h: 4, radius: 1.5, fill: "surface-2", shrink: false });
  const focus = state.selected || state.focus;
  const segs = v.rail.map((seg, i) => {
    const cat = pal.family(seg.family);
    const lit = !focus || focus === seg.id;
    return ui.box({
      key: `rs-${i}`,
      grow: seg.value,
      h: 4,
      radius: 1,
      fill: lit && focus ? "surface-inverse" : cat.dotHex,
      opacity: focus == null ? 0.92 : lit ? 1 : 0.3,
    });
  });
  return ui.frame({ key: "databricks-rail", w: "full", h: 8, shrink: false, help: "Each model's share of the window's tokens" }, [
    ui.box({ pin: { left: 0, right: 0, top: 2 }, h: 4, radius: 1.5, fill: "surface-2" }),
    ui.row({ pin: { left: 0, right: 0, top: 2 }, h: 4, gap: 1, align: "center" }, segs),
  ]);
}

const TAB_TOP = 6;
const SECTION_GAP = 9;

function body(env, view, pal, v, innerW, padX, viewportH) {
  const state = env.state;
  // Fill short pages, but keep the natural content height for scrolling.
  const page = (parts) => ui.col({
    key: "databricks-body", w: "full", minH: viewportH, grow: 1, shrink: false,
    px: padX, pt: 10, pb: 10, gap: SECTION_GAP, justify: "between",
  }, parts);

  if (state.status === "error" || state.status === "loading") {
    const failed = state.status === "error";
    return page([statusCard(view, failed ? "databricks-error" : "databricks-loading",
      failed ? "Databricks proxy didn't answer" : "Loading usage",
      failed ? state.error : "Reading the proxy's usage log.",
      failed ? { label: "Retry", onPress: () => env.reload() } : null)]);
  }

  const total = v.totals.input + v.totals.output;
  const overview = [header(env, view, v), rail(env, pal, v)];
  if (state.error) overview.push(ui.text(state.error, { ...MICRO, color: "text-muted", wrap: true }));
  const trial = state.statusReport && state.statusReport.trial;
  if (trial && trial.ended) {
    const when = trial.label ? `${trial.label.replace("T", " ").slice(0, 19)} UTC` : "the trial end date";
    overview.push(ui.text(`Databricks trial quota ended at ${when} — requests are blocked.`, { ...MICRO, color: "status-warning", wrap: true }));
  }
  const parts = [ui.col({ key: "sec-overview", w: "full", gap: SECTION_GAP }, overview)];
  if (v.rows.length === 0) {
    parts.push(statusCard(view, "databricks-empty", "No requests in this window", "Usage appears here as soon as a request goes through the proxy.", null));
  } else {
    if (v.tileItems.length) parts.push(charts.buildTiles(env, view, pal, v, innerW));
    parts.push(charts.buildStrip(env, view, pal, v, innerW));
    parts.push(ui.col({ key: "sec-models", w: "full", gap: 4 }, [
      sectionHeader("hdr-models", "Models", ui.text(`${fmt.fmtTokens(total)} · ${fmt.fmtCost(v.totals.cost)}`, { ...MICRO, tabular: true, color: "text-faint" })),
      ledger.buildModels(env, view, pal, v, innerW),
    ]));
  }
  // Recent errors sits above Accounts so the accounts section stays at the
  // very bottom of the tab.
  const errors = ledger.buildErrors(env, view, pal, v, innerW);
  if (errors) parts.push(ui.col({ key: "sec-errors", w: "full", gap: 4 }, [sectionHeader("hdr-errors", "Recent errors"), errors]));
  const addAccountBtn = ui.row(
    { key: "accounts-add", role: "button", label: "Add account", h: 22, px: 8, center: true, radius: 4, fill: "surface-2", hover: "surface-hover", press: "surface-press", hoverTransition: 0.18, help: "Start `databricks auth login` for the default workspace to add another account", onPress: view.Handler(() => { if (env.addAccount) env.addAccount(); }) },
    [ui.text("Add account", { ...MICRO, color: "text-chrome", noWrap: true })],
  );
  const title = `Accounts (${v.accounts.length})${v.activeAccount ? ", active:" : ""}`;
  const actions = ui.row({ gap: 8, align: "center" }, compact([addAccountBtn]));
  parts.push(ui.col({ key: "sec-accounts", w: "full", gap: 4 }, [
    ui.row({ key: "hdr-accounts", w: "full", h: 20, align: "center", justify: "between" }, compact([
      ui.row({ gap: 4, align: "center" }, compact([
        ui.text(title, { ...SUB, color: "text-muted", noWrap: true }),
        v.activeAccount && ui.text(v.activeAccount.replace(/^acc/, "#"), { ...SUB, weight: "bold", color: "text-chrome", noWrap: true }),
      ])),
      innerW >= 305 && actions,
    ])),
    ...(innerW < 305 ? [actions] : []),
    ledger.buildAccounts(env, view, pal, v, innerW),
  ]));
  return page(parts);
}

function render(env, view, props) {
  const state = env.state;
  if (env.onRender) env.onRender(props || {});

  const width = (props && props.width) || 440;
  const viewportH = Math.max(0, Math.floor((props && props.height) || 0) - TAB_TOP);
  const padX = width < 380 ? 14 : 20;
  const innerW = Math.max(210, Math.floor(width - padX * 2));
  const pal = palette.resolve(env.Theme);
  const cols = innerW >= 520 ? 48 : innerW >= 380 ? 36 : 26;
  const ready = state.status === "ready" && state.usage;
  const win = WINDOWS.includes(state.win) ? state.win : "24h";
  const seriesWindow = win === "all" ? "30d" : win;
  const v = ready ? buildView({
    usage: state.usage,
    status: state.statusReport,
    series: state.seriesWindow === seriesWindow ? state.series : null,
    win,
    timeMode: state.timeMode,
    cols,
    now: state.updated,
  }) : null;

  const version = [state.status, state.rev, pal.key, innerW, viewportH, win, state.timeMode, state.selected || "", state.focus || "", state.showAll ? 1 : 0].join(":");
  const content = view.Memo("databricks-content", version, () => body(env, view, pal, v, innerW, padX, viewportH));
  return ui.col({ key: "databricks-tab", w: "full", h: "full", pt: TAB_TOP }, [
    ui.col({ key: "databricks-scroll", w: "full", grow: 1, minH: 0, scrollY: true }, [content]),
  ]);
}

module.exports = { render };
