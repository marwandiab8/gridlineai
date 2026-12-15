// Weekly Lookahead Update: edit last week's 3 Week Look Ahead workbook in the
// browser and download the updated copy. The file stays on the device unless
// "Save to GridlineAI" is pressed. All workbook reading/writing is done by
// vendor/lookaheadWeeklyCore.js (shared with functions/, tested there).
//
// Two workbook layouts are supported:
//   - "matheson": the Matheson 3 Week Look Ahead (Zone, Activity, Action By,
//     Start, Finish, Work days, Status, Notes, day columns). The current format.
//   - "original": the 3 Weeks Look Ahead Schedule template (Activities,
//     Status/Notes, Action By, Duration, Start, Finish formulas, Zone Key sheet).

const CHIPS = ["complete", "on hold", "delayed", "25%", "50%", "75%"];
const CHIP_PREFIX = /^(complete|on hold|delayed|\d{1,3}\s*%)\s*(?:[-–:]\s*)?/i;
const DRAFT_PREFIX = "gridline.lookaheadWeekly.draft:";
const TAG_LABELS = {
  "finished-before": "Finished before this window",
  "starts-in-window": "Starts in window",
  running: "Running",
  "no-dates": "No dates yet",
  "no-duration": "No duration",
  complete: "Complete",
  later: "Starts later",
  "on-hold": "On hold",
  delayed: "Delayed",
  "open-ended": "No finish yet",
};
// Field keys in state.rows and new items. The original layout keeps its column letters
// (so drafts saved before the Matheson layout still restore).
const KEYS = {
  original: { name: "A", status: "B", actionBy: "C", days: "D", start: "E" },
  matheson: { name: "name", status: "status", notes: "notes", actionBy: "actionBy", days: "days", start: "start", pour: "pour" },
};

let libsPromise = null;
function loadScript(src) {
  return new Promise((resolve, reject) => {
    const el = document.createElement("script");
    el.src = src;
    el.onload = resolve;
    el.onerror = () => reject(new Error(`Could not load ${src}`));
    document.head.appendChild(el);
  });
}
function loadLibs() {
  if (!libsPromise) {
    libsPromise = (async () => {
      if (!window.JSZip) await loadScript("./vendor/jszip.min.js");
      if (!window.LookaheadWeeklyCore) await loadScript("./vendor/lookaheadWeeklyCore.js");
      return { JSZip: window.JSZip, core: window.LookaheadWeeklyCore };
    })().catch((err) => {
      libsPromise = null;
      throw err;
    });
  }
  return libsPromise;
}

/**
 * What a look-ahead workbook says about itself, read in the browser (the file isn't uploaded):
 * { layout, startDateKey, endDateKey, projectName, companyName }. The window is the file's three weeks;
 * project and company come from the Matheson project line ("" for the original layout).
 */
export async function readLookaheadDetails(file) {
  const libs = await loadLibs();
  const parsed = await libs.core.parseLookaheadForEditing(libs.JSZip, new Uint8Array(await file.arrayBuffer()));
  const start = parsed.windowStartSerial;
  const line = parsed.layout === "matheson" ? libs.core.parseProjectLine(parsed.projectLine || "") : null;
  return {
    layout: parsed.layout,
    startDateKey: parsed.windowStartDateKey || "",
    endDateKey: start != null ? libs.core.serialToDateKey(start + 20) : "",
    projectName: line ? line.projectName : "",
    companyName: line ? line.companyName : "",
  };
}

function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value == null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "dataset") Object.assign(node.dataset, value);
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else if (value === true) node.setAttribute(key, "");
    else node.setAttribute(key, String(value));
  }
  for (const child of children.flat()) {
    if (child == null || child === false) continue;
    node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

function localDateKey(date = new Date()) {
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}`;
}

function todayMondayKey(core) {
  return core.serialToDateKey(core.mondayOnOrBefore(core.dateKeyToSerial(localDateKey())));
}

function sameText(a, b) {
  return String(a ?? "").trim().toLowerCase() === String(b ?? "").trim().toLowerCase();
}

let uid = 0;
const nextId = () => `n${Date.now().toString(36)}${(uid += 1)}`;

export function initLookaheadWeekly({ uploadLookaheadFile, callDashboardFunction }) {
  const root = document.getElementById("lookaheadUpdateRoot");
  if (!root) return;

  const fileInput = document.getElementById("lookaheadUpdateFile");
  const statusEl = document.getElementById("lookaheadUpdateStatus");
  const editorEl = document.getElementById("lookaheadUpdateEditor");
  const windowInput = document.getElementById("lookaheadUpdateWindow");
  const rangeEl = document.getElementById("lookaheadUpdateRange");
  const draftBar = document.getElementById("lookaheadUpdateDraftBar");
  const warningsEl = document.getElementById("lookaheadUpdateWarnings");
  const noWorkEl = document.getElementById("lookaheadUpdateNoWork");
  const filtersEl = document.getElementById("lookaheadUpdateFilters");
  const searchInput = document.getElementById("lookaheadUpdateSearch");
  const listEl = document.getElementById("lookaheadUpdateList");
  const addSectionLabel = document.getElementById("lookaheadUpdateAddSectionLabel");
  const addSectionSelect = document.getElementById("lookaheadUpdateAddSection");
  const addZoneRow = document.getElementById("lookaheadUpdateAddZone");
  const addZoneInput = document.getElementById("lookaheadUpdateAddZoneName");
  const addZoneButton = document.getElementById("lookaheadUpdateAddZoneButton");
  const addSectionNote = document.getElementById("lookaheadUpdateAddSectionNote");
  const footerSummary = document.getElementById("lookaheadUpdateChanges");
  const downloadBtn = document.getElementById("lookaheadUpdateDownload");
  const saveBtn = document.getElementById("lookaheadUpdateSave");
  const resultEl = document.getElementById("lookaheadUpdateResult");

  let libs = null;
  // { fileName, fileSize, bytes, parsed, windowKey, rows, newActivities, newSections, hide, noWork, filter, search }
  let state = null;
  let lastBuilt = null; // { bytes, fileName, windowKey, signature }
  let draftTimer = null;
  let draftKey = null;

  const setStatus = (text, kind = "muted") => {
    statusEl.textContent = text || "";
    statusEl.className = `project-manager-result small ${kind}`;
  };
  const setResult = (text, kind = "muted") => {
    resultEl.textContent = text || "";
    resultEl.className = `lw-result small ${kind}`;
  };

  // ---------------------------------------------------------------------------
  // State helpers
  // ---------------------------------------------------------------------------

  const isMatheson = () => state?.parsed?.layout === "matheson";
  const K = () => (isMatheson() ? KEYS.matheson : KEYS.original);
  const nameOf = (item) => String(item[K().name] || "");
  const windowSerial = () => libs.core.dateKeyToSerial(state.windowKey);
  const noWorkSerials = () => state.noWork.map((k) => libs.core.dateKeyToSerial(k));
  const noWorkChanged = () => isMatheson() && state.noWork.join(",") !== state.parsed.holidays.join(",");

  function blankItem() {
    if (isMatheson()) {
      return { id: nextId(), name: "", status: "Planned", notes: "", actionBy: "", days: "", start: "", pour: "" };
    }
    return { id: nextId(), A: "", B: "", C: "", D: "", E: "" };
  }

  function originalOf(activity) {
    const days = activity.duration == null ? activity.durationText || "" : String(activity.duration);
    if (isMatheson()) {
      return {
        status: activity.status || "",
        notes: activity.notes || "",
        actionBy: activity.actionBy || "",
        days,
        start: activity.startDateKey || "",
        pour: activity.pour ? "1" : "",
      };
    }
    return { B: activity.status || "", C: activity.actionBy || "", D: days, E: activity.startDateKey || "" };
  }

  function currentValues(activity) {
    return { ...originalOf(activity), ...(state.rows[activity.rowNumber] || {}) };
  }

  function setRowValue(activity, col, value) {
    const original = originalOf(activity);
    const edits = { ...(state.rows[activity.rowNumber] || {}) };
    if (String(value) === String(original[col])) delete edits[col];
    else edits[col] = value;
    if (Object.keys(edits).length) state.rows[activity.rowNumber] = edits;
    else delete state.rows[activity.rowNumber];
    changed();
  }

  function describe(values, base = {}) {
    const core = libs.core;
    const k = K();
    const d = String(values[k.days] ?? "").trim();
    const n = d === "" ? null : Number(d);
    const duration = n != null && Number.isFinite(n) ? n : null;
    const startSerial = values[k.start] ? core.dateKeyToSerial(values[k.start]) : null;
    if (isMatheson()) {
      // The file's Finish stands until Start or Work days change; then Finish = Start + Work days.
      const original = base.rowNumber ? originalOf(base) : null;
      const datesKept = original && values.start === original.start && String(values.days) === String(original.days);
      return core.describeMathesonActivity(
        {
          status: values.status || "",
          startSerial,
          duration,
          finishSerial: datesKept ? base.finishSerial : null,
          pour: values.pour === "1",
        },
        windowSerial(),
        noWorkSerials()
      );
    }
    return core.describeActivity(
      {
        status: values.B || "",
        startSerial,
        duration,
        finishSerial: base.finishSerial ?? null,
        finishFormulaStandard: base.finishFormulaStandard !== false,
      },
      windowSerial(),
      state.parsed.holidaySerials
    );
  }

  function changeCount() {
    let n = Object.keys(state.rows).length;
    n += state.newActivities.filter((a) => nameOf(a).trim()).length;
    for (const sec of state.newSections) n += sec.activities.filter((a) => nameOf(a).trim()).length;
    n += state.hide.length;
    if (state.windowKey !== state.parsed.windowStartDateKey) n += 1;
    if (noWorkChanged()) n += 1;
    return n;
  }

  function buildEdits() {
    const rows = {};
    for (const [r, values] of Object.entries(state.rows)) rows[r] = { ...values };
    const hideSections = state.hide.slice();
    if (isMatheson()) {
      const clean = (a) => ({
        name: a.name.trim(),
        status: a.status,
        notes: a.notes,
        actionBy: a.actionBy,
        days: a.days,
        start: a.start,
        pour: a.pour,
      });
      return {
        windowStartDateKey: state.windowKey,
        noWorkDateKeys: state.noWork.slice(),
        issueDateKey: localDateKey(),
        rows,
        newActivities: state.newActivities.filter((a) => a.name.trim()).map((a) => ({ headerRow: a.headerRow, ...clean(a) })),
        newSections: state.newSections
          .map((sec) => ({ name: sec.name, activities: sec.activities.filter((a) => a.name.trim()).map(clean) }))
          .filter((sec) => sec.activities.length),
        hideSections,
      };
    }
    const clean = (a) => ({ A: a.A.trim(), B: a.B, C: a.C, D: a.D, E: a.E });
    return {
      windowStartDateKey: state.windowKey,
      rows,
      newActivities: state.newActivities.filter((a) => a.A.trim()).map((a) => ({ headerRow: a.headerRow, ...clean(a) })),
      newSections: state.newSections
        .map((sec) => ({ name: sec.name, activities: sec.activities.filter((a) => a.A.trim()).map(clean) }))
        .filter((sec) => sec.activities.length),
      hideSections,
    };
  }

  // ---------------------------------------------------------------------------
  // Drafts (localStorage, keyed by file name + window start)
  // ---------------------------------------------------------------------------

  const keyFor = (fileName, windowKey) => `${DRAFT_PREFIX}${fileName}|${windowKey}`;

  function draftPayload() {
    return {
      savedAt: new Date().toISOString(),
      fileName: state.fileName,
      fileSize: state.fileSize,
      layout: state.parsed.layout,
      windowKey: state.windowKey,
      rows: state.rows,
      newActivities: state.newActivities,
      newSections: state.newSections,
      hide: state.hide,
      noWork: isMatheson() ? state.noWork : undefined,
    };
  }

  function saveDraftSoon() {
    clearTimeout(draftTimer);
    draftTimer = setTimeout(saveDraftNow, 400);
  }

  function saveDraftNow() {
    clearTimeout(draftTimer);
    if (!state) return;
    const key = keyFor(state.fileName, state.windowKey);
    try {
      if (draftKey && draftKey !== key) localStorage.removeItem(draftKey);
      const onlyWindowMoved =
        changeCount() === 1 && state.windowKey !== state.parsed.windowStartDateKey && !hasContentEdits();
      if (changeCount() === 0 || onlyWindowMoved) {
        localStorage.removeItem(key);
        draftKey = null;
      } else {
        localStorage.setItem(key, JSON.stringify(draftPayload()));
        draftKey = key;
      }
    } catch {
      // Private browsing or a full store: the page still works, just without drafts.
    }
    renderDraftBar();
  }

  function hasContentEdits() {
    return (
      Object.keys(state.rows).length ||
      state.newActivities.some((a) => nameOf(a).trim()) ||
      state.newSections.some((sec) => sec.activities.some((a) => nameOf(a).trim())) ||
      state.hide.length ||
      noWorkChanged()
    );
  }

  function findDraft(fileName, preferredWindowKey) {
    const found = [];
    try {
      for (let i = 0; i < localStorage.length; i += 1) {
        const key = localStorage.key(i);
        if (!key || !key.startsWith(`${DRAFT_PREFIX}${fileName}|`)) continue;
        try {
          found.push({ key, draft: JSON.parse(localStorage.getItem(key)) });
        } catch {
          /* ignore broken drafts */
        }
      }
    } catch {
      return null;
    }
    if (!found.length) return null;
    return (
      found.find((f) => f.draft.windowKey === preferredWindowKey) ||
      found.sort((a, b) => String(b.draft.savedAt).localeCompare(String(a.draft.savedAt)))[0]
    );
  }

  function renderDraftBar() {
    draftBar.replaceChildren();
    if (!state || !draftKey) {
      draftBar.classList.add("hidden");
      return;
    }
    draftBar.classList.remove("hidden");
    draftBar.append(
      el("span", {}, "Your changes are saved on this device as a draft."),
      el(
        "button",
        {
          type: "button",
          class: "btn-secondary lw-small-btn",
          onclick: () => {
            if (!window.confirm("Discard every change you've made to this schedule?")) return;
            try {
              localStorage.removeItem(draftKey);
            } catch {
              /* ignore */
            }
            draftKey = null;
            resetEdits();
            render();
          },
        },
        "Discard draft"
      )
    );
  }

  function resetEdits() {
    state.rows = {};
    state.newActivities = [];
    state.newSections = [];
    state.hide = [];
    state.noWork = (state.parsed.holidays || []).slice();
    lastBuilt = null;
  }

  // ---------------------------------------------------------------------------
  // Loading
  // ---------------------------------------------------------------------------

  async function loadFile(file) {
    setStatus("Reading the workbook…");
    editorEl.classList.add("hidden");
    setResult("");
    try {
      libs = await loadLibs();
      const bytes = new Uint8Array(await file.arrayBuffer());
      const parsed = await libs.core.parseLookaheadForEditing(libs.JSZip, bytes);
      state = {
        fileName: file.name || "lookahead.xlsx",
        fileSize: file.size,
        bytes,
        parsed,
        windowKey: todayMondayKey(libs.core),
        rows: {},
        newActivities: [],
        newSections: [],
        hide: [],
        noWork: (parsed.holidays || []).slice(),
        filter: "all",
        search: "",
      };
      lastBuilt = null;
      draftKey = null;
      const found = findDraft(state.fileName, state.windowKey);
      let restored = "";
      const draftFits = found && (found.draft.layout || "original") === (parsed.layout || "original");
      if (found && draftFits) {
        const d = found.draft;
        state.windowKey = d.windowKey || state.windowKey;
        state.rows = d.rows || {};
        state.newActivities = d.newActivities || [];
        state.newSections = d.newSections || [];
        state.hide = d.hide || [];
        if (isMatheson() && Array.isArray(d.noWork)) state.noWork = d.noWork.slice().sort();
        // Drop edits that no longer fit this file (another file with the same name).
        const activityRows = new Set(parsed.activities.map((a) => a.rowNumber));
        const headers = new Set(parsed.sections.map((s) => s.headerRow));
        for (const r of Object.keys(state.rows)) if (!activityRows.has(Number(r))) delete state.rows[r];
        state.newActivities = state.newActivities.filter((a) => headers.has(a.headerRow));
        state.hide = state.hide.filter((h) => headers.has(h));
        state.newSections = state.newSections.filter(
          (sec) =>
            (isMatheson() || parsed.zoneNames.includes(sec.name)) && !parsed.sections.some((s) => sameText(s.name, sec.name))
        );
        draftKey = found.key;
        const when = new Date(d.savedAt);
        restored = ` Restored your draft from ${when.toLocaleString([], { dateStyle: "medium", timeStyle: "short" })}${
          d.fileSize && d.fileSize !== file.size ? " (saved against a different copy of this file, so check it)" : ""
        }.`;
      }
      windowInput.value = state.windowKey;
      const count = parsed.activities.length;
      const zones = isMatheson() ? "zones" : "sections";
      setStatus(
        `${state.fileName}: ${parsed.sections.length} ${zones}, ${count} activities. The file's window started ${
          parsed.windowStartDateKey ? libs.core.formatShortDate(parsed.windowStartSerial) : "(blank)"
        }.${restored}`,
        "ok"
      );
      editorEl.classList.remove("hidden");
      renderWarnings();
      render();
      renderDraftBar();
    } catch (err) {
      state = null;
      setStatus(`Couldn't read that file: ${err?.message || err}`, "err");
    }
  }

  function renderWarnings() {
    warningsEl.replaceChildren();
    const warnings = state.parsed.warnings || [];
    if (!warnings.length) {
      warningsEl.classList.add("hidden");
      return;
    }
    warningsEl.classList.remove("hidden");
    warningsEl.append(
      el("strong", {}, "Check in Excel"),
      el(
        "ul",
        {},
        warnings.map((w) => el("li", {}, w.message))
      )
    );
  }

  // ---------------------------------------------------------------------------
  // Rendering
  // ---------------------------------------------------------------------------

  function render() {
    if (!state) return;
    rangeEl.textContent = libs.core.formatWindowRange(windowSerial());
    const datalist = document.getElementById("lookaheadUpdateActionByList");
    if (datalist && datalist.childElementCount !== state.parsed.actionByList.length) {
      datalist.replaceChildren(...state.parsed.actionByList.map((name) => el("option", { value: name })));
    }
    renderNoWork();
    renderFilters();
    renderAddSection();
    renderList();
    renderFooter();
  }

  function renderNoWork() {
    noWorkEl.replaceChildren();
    if (!isMatheson()) {
      noWorkEl.classList.add("hidden");
      return;
    }
    noWorkEl.classList.remove("hidden");
    const core = libs.core;
    const start = windowSerial();
    const fmt = (key) => {
      const serial = core.dateKeyToSerial(key);
      const weekday = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"][core.isoWeekday(serial) - 1];
      return `${weekday} ${core.formatShortDate(serial)}`;
    };
    const dateInput = el("input", { type: "date", class: "lw-nowork-input", "aria-label": "Add a no-work day" });
    const add = () => {
      const key = dateInput.value;
      if (!key || state.noWork.includes(key)) return;
      state.noWork = [...state.noWork, key].sort();
      changed({ rerender: true });
    };
    const inWindow = (key) => {
      const serial = core.dateKeyToSerial(key);
      return serial >= start && serial <= start + 20;
    };
    noWorkEl.append(
      el("span", { class: "lw-label" }, "No-work days"),
      el(
        "div",
        { class: "lw-chips" },
        state.noWork.length
          ? state.noWork.map((key) =>
              el(
                "span",
                { class: `lw-nowork-day${inWindow(key) ? "" : " outside"}`, title: inWindow(key) ? "" : "Outside this window" },
                fmt(key),
                el(
                  "button",
                  {
                    type: "button",
                    class: "lw-nowork-remove",
                    "aria-label": `Remove ${fmt(key)}`,
                    onclick: () => {
                      state.noWork = state.noWork.filter((k) => k !== key);
                      changed({ rerender: true });
                    },
                  },
                  "×"
                )
              )
            )
          : el("span", { class: "muted small" }, "None")
      ),
      el(
        "div",
        { class: "lw-nowork-add" },
        dateInput,
        el("button", { type: "button", class: "btn-secondary lw-small-btn", onclick: add }, "Add")
      ),
      el(
        "p",
        { class: "muted small" },
        "Finishes and bars skip these days. The sheet lists the ones inside the window."
      )
    );
  }

  function cardModels() {
    const out = [];
    for (const activity of state.parsed.activities) {
      const values = currentValues(activity);
      out.push({ kind: "existing", activity, values, view: describe(values, activity) });
    }
    for (const item of state.newActivities) out.push({ kind: "new", item, values: item, view: describe(item) });
    for (const sec of state.newSections) {
      for (const item of sec.activities) out.push({ kind: "newSection", sec, item, values: item, view: describe(item) });
    }
    return out;
  }

  function inWindow(view) {
    return view.bars.some((b) => b.value) || view.tags.includes("starts-in-window");
  }

  function matchesFilter(model) {
    const { view } = model;
    const filter = state.filter;
    if (filter === "attention" && !view.needsAttention) return false;
    if (filter === "window" && !inWindow(view)) return false;
    if (filter === "complete" && !view.tags.includes("complete")) return false;
    const q = state.search.trim().toLowerCase();
    if (q) {
      const k = K();
      const name = model.kind === "existing" ? model.activity.name : nameOf(model.item);
      const section =
        model.kind === "existing" ? model.activity.section : model.kind === "new" ? sectionName(model.item.headerRow) : model.sec.name;
      const hay = `${name} ${section} ${model.values[k.status]} ${k.notes ? model.values[k.notes] : ""} ${model.values[k.actionBy]}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  }

  function sectionName(headerRow) {
    const s = state.parsed.sections.find((x) => x.headerRow === headerRow);
    return s ? s.name : "";
  }

  function renderFilters() {
    const models = cardModels();
    const counts = {
      attention: models.filter((m) => m.view.needsAttention).length,
      window: models.filter((m) => inWindow(m.view)).length,
      all: models.length,
      complete: models.filter((m) => m.view.tags.includes("complete")).length,
    };
    const labels = { attention: "Needs attention", window: "In window", all: "All", complete: "Complete" };
    filtersEl.replaceChildren(
      ...Object.keys(labels).map((key) =>
        el(
          "button",
          {
            type: "button",
            class: `lw-filter${state.filter === key ? " active" : ""}`,
            "aria-pressed": state.filter === key ? "true" : "false",
            onclick: () => {
              state.filter = key;
              render();
            },
          },
          labels[key],
          el("span", { class: "lw-count" }, counts[key])
        )
      )
    );
  }

  function renderAddSection() {
    const matheson = isMatheson();
    // The Matheson workbook has no Zone Key sheet, so a new zone is typed (use the Site Logistics name).
    addSectionSelect.classList.toggle("hidden", matheson);
    addZoneRow.classList.toggle("hidden", !matheson);
    addSectionLabel.textContent = matheson ? "Add a zone at the bottom (use its Site Logistics name)" : "Add a section (Site Logistics zones only)";
    addSectionLabel.htmlFor = matheson ? "lookaheadUpdateAddZoneName" : "lookaheadUpdateAddSection";
    if (matheson) return;
    const existing = state.parsed.sections.map((s) => s.name);
    const pending = state.newSections.map((s) => s.name);
    addSectionSelect.replaceChildren(
      el("option", { value: "" }, "+ Add section…"),
      ...state.parsed.zoneNames.map((zone) => {
        const has = existing.some((n) => sameText(n, zone));
        const added = pending.includes(zone);
        return el(
          "option",
          { value: zone },
          has ? `${zone} (already in the schedule)` : added ? `${zone} (added below)` : zone
        );
      })
    );
    addSectionSelect.value = "";
  }

  function onAddSection(rawZone) {
    addSectionNote.textContent = "";
    const zone = String(rawZone || "").replace(/\s+/g, " ").trim();
    if (!zone) return;
    const match = state.parsed.sections.find((s) => sameText(s.name, zone));
    if (match) {
      scrollToSection(`h${match.headerRow}`);
      addSectionNote.textContent = `"${match.name}" is already in the schedule. Jumped to it.`;
      renderAddSection();
      return;
    }
    const pending = state.newSections.find((s) => sameText(s.name, zone));
    if (pending) {
      scrollToSection(pending.id);
      renderAddSection();
      return;
    }
    const near = state.parsed.sections.filter((s) => {
      const a = s.name.toLowerCase();
      const b = zone.toLowerCase();
      return a.includes(b) || b.includes(a);
    });
    const kind = isMatheson() ? "zone" : "section";
    if (near.length) {
      addSectionNote.textContent = `Similar ${kind}${near.length > 1 ? "s" : ""} already in the schedule: ${near
        .map((s) => `"${s.name}"`)
        .join(", ")}. "${zone}" was added as its own ${kind} at the bottom; remove it if you meant one of those.`;
    } else {
      addSectionNote.textContent = `"${zone}" was added at the bottom. Give it at least one activity, or it won't be saved.`;
    }
    const sec = { id: nextId(), name: zone, activities: [blankItem()] };
    state.newSections.push(sec);
    state.filter = "all";
    changed({ rerender: true });
    scrollToSection(sec.id, true);
  }

  function scrollToSection(id, focusName = false) {
    if (state.filter !== "all" || state.search) {
      state.filter = "all";
      state.search = "";
      searchInput.value = "";
      render();
    }
    const node = listEl.querySelector(`[data-section-id="${id}"]`);
    if (!node) return;
    node.scrollIntoView({ behavior: "smooth", block: "start" });
    if (focusName) {
      const input = node.querySelector(".lw-name-input");
      if (input) setTimeout(() => input.focus({ preventScroll: true }), 300);
    }
  }

  function renderList() {
    const models = cardModels();
    const filtering = state.filter !== "all" || state.search.trim();
    const groups = [];
    for (const section of state.parsed.sections) {
      const cards = models.filter(
        (m) =>
          (m.kind === "existing" && m.activity.headerRow === section.headerRow) ||
          (m.kind === "new" && m.item.headerRow === section.headerRow)
      );
      groups.push({ id: `h${section.headerRow}`, section, cards });
    }
    for (const sec of state.newSections) {
      groups.push({ id: sec.id, newSection: sec, cards: models.filter((m) => m.kind === "newSection" && m.sec === sec) });
    }

    const frag = document.createDocumentFragment();
    frag.append(
      el(
        "div",
        { class: "lw-columns", "aria-hidden": "true" },
        el("span", {}, "Activity"),
        el("span", {}, isMatheson() ? "Status and notes" : "Status / notes"),
        el(
          "span",
          { class: "lw-columns-fields" },
          el("span", {}, "Action by"),
          el("span", {}, isMatheson() ? "Work days" : "Days"),
          el("span", {}, "Start"),
          el("span", {}, "Finish")
        ),
        el("span", {}, `${libs.core.formatShortDate(windowSerial())} → 15 weekdays`)
      )
    );
    let shown = 0;
    for (const group of groups) {
      const visible = group.cards.filter(matchesFilter);
      if (filtering && !visible.length) continue;
      shown += visible.length;
      frag.append(renderSection(group, visible));
    }
    if (filtering && !shown) {
      frag.append(el("p", { class: "muted lw-empty" }, "Nothing matches. Try All."));
    }
    listEl.replaceChildren(frag);
  }

  function renderSection(group, visibleCards) {
    const { section, newSection } = group;
    const name = section ? section.name : newSection.name;
    const kind = isMatheson() ? "zone" : "section";
    const existingCount = section ? section.activityRows.length : 0;
    const totalCards = group.cards.length;
    const isEmpty =
      section && existingCount === 0 && !state.newActivities.some((a) => a.headerRow === section.headerRow && nameOf(a).trim());
    const hiddenChosen = section && state.hide.includes(section.headerRow);
    const meta = [];
    if (newSection) meta.push(el("span", { class: "lw-pill lw-pill-new" }, `New ${kind}`));
    if (section && section.hidden) meta.push(el("span", { class: "lw-pill" }, "Hidden in Excel"));
    if (hiddenChosen) meta.push(el("span", { class: "lw-pill lw-pill-warn" }, "Will be hidden"));

    const actions = [];
    if (section && isEmpty && !section.hidden) {
      actions.push(
        el(
          "button",
          {
            type: "button",
            class: "btn-secondary lw-small-btn",
            onclick: () => {
              if (hiddenChosen) state.hide = state.hide.filter((h) => h !== section.headerRow);
              else state.hide.push(section.headerRow);
              changed({ rerender: true });
            },
          },
          hiddenChosen ? "Keep showing" : `Hide empty ${kind}`
        )
      );
    }
    if (newSection) {
      actions.push(
        el(
          "button",
          {
            type: "button",
            class: "btn-secondary lw-small-btn",
            onclick: () => {
              state.newSections = state.newSections.filter((s) => s !== newSection);
              addSectionNote.textContent = "";
              changed({ rerender: true });
            },
          },
          `Remove ${kind}`
        )
      );
    }
    if (!hiddenChosen) {
      actions.push(
        el(
          "button",
          {
            type: "button",
            class: "btn-secondary lw-small-btn lw-add",
            onclick: () => addActivity(group),
          },
          "+ Add activity"
        )
      );
    }

    const head = el(
      "div",
      { class: "lw-section-head" },
      el(
        "div",
        { class: "lw-section-title" },
        el("h4", {}, name),
        el("span", { class: "muted small" }, totalCards ? `${totalCards} ${totalCards === 1 ? "activity" : "activities"}` : "No activities"),
        ...meta
      ),
      el("div", { class: "lw-section-actions" }, actions)
    );
    return el(
      "section",
      { class: `lw-section${totalCards ? "" : " lw-section-empty"}`, dataset: { sectionId: group.id } },
      head,
      el("div", { class: "lw-cards" }, visibleCards.map(renderCard))
    );
  }

  function addActivity(group) {
    const item = blankItem();
    if (group.section) {
      item.headerRow = group.section.headerRow;
      state.newActivities.push(item);
    } else {
      group.newSection.activities.push(item);
    }
    state.filter = "all";
    state.search = "";
    searchInput.value = "";
    changed({ rerender: true });
    const card = listEl.querySelector(`[data-card-id="${item.id}"] .lw-name-input`);
    if (card) {
      card.scrollIntoView({ behavior: "smooth", block: "center" });
      setTimeout(() => card.focus({ preventScroll: true }), 300);
    }
  }

  // ---------------------------------------------------------------------------
  // Cards
  // ---------------------------------------------------------------------------

  function renderCard(model) {
    const k = K();
    const matheson = isMatheson();
    const isNew = model.kind !== "existing";
    const id = isNew ? model.item.id : `r${model.activity.rowNumber}`;
    const card = el("article", { class: `lw-card${isNew ? " lw-card-new" : ""}`, dataset: { cardId: id } });
    const values = () => (isNew ? model.item : currentValues(model.activity));
    const set = (col, value) => {
      if (isNew) {
        model.item[col] = value;
        changed();
      } else {
        setRowValue(model.activity, col, value);
      }
      refreshCard();
    };
    const base = isNew ? {} : model.activity;
    const edited = (col) => Boolean(!isNew && state.rows[model.activity.rowNumber] && col in state.rows[model.activity.rowNumber]);

    // Name
    let nameNode;
    if (isNew) {
      nameNode = el("input", {
        type: "text",
        class: "lw-name-input",
        placeholder: "Activity name",
        value: nameOf(model.item),
        "aria-label": "Activity name",
        enterkeyhint: "next",
        oninput: (e) => {
          model.item[k.name] = e.target.value;
          changed();
        },
      });
    } else {
      nameNode = el("h5", { class: "lw-name" }, model.activity.name);
    }
    const removeBtn = isNew
      ? el(
          "button",
          {
            type: "button",
            class: "lw-remove",
            "aria-label": "Remove this new activity",
            onclick: () => {
              if (model.kind === "new") state.newActivities = state.newActivities.filter((a) => a !== model.item);
              else model.sec.activities = model.sec.activities.filter((a) => a !== model.item);
              changed({ rerender: true });
            },
          },
          "×"
        )
      : null;
    const tagsEl = el("div", { class: "lw-tags" });
    const quickEl = el("div", { class: "lw-quick" });

    // Status (and Notes in the Matheson layout)
    const chipsEl = el("div", { class: "lw-chips" });
    let statusInput = null;
    let notesInput = null;
    let renderChips;
    if (matheson) {
      notesInput = el("textarea", {
        class: "lw-notes-input",
        rows: "2",
        placeholder: "Notes",
        "aria-label": "Notes",
        oninput: (e) => set("notes", e.target.value),
      });
      notesInput.value = values().notes || "";
      renderChips = () => {
        const current = String(values().status || "").trim();
        const options = state.parsed.statuses.slice();
        if (current && !options.some((s) => sameText(s, current))) options.unshift(current);
        chipsEl.replaceChildren(
          ...options.map((option) => {
            const active = sameText(option, current);
            return el(
              "button",
              {
                type: "button",
                class: `lw-chip${active ? " active" : ""}${sameText(option, "Complete") ? " lw-chip-complete" : ""}${
                  /^(on hold|delayed)$/i.test(option) ? " lw-chip-stopped" : ""
                }`,
                "aria-pressed": active ? "true" : "false",
                onclick: () => set("status", active ? "" : option),
              },
              option
            );
          })
        );
      };
    } else {
      statusInput = el("input", {
        type: "text",
        class: "lw-status-input",
        value: values().B,
        placeholder: "Status / notes",
        "aria-label": "Status or notes",
        oninput: (e) => set("B", e.target.value),
      });
      renderChips = () => {
        const current = String(values().B || "").trim();
        const m = CHIP_PREFIX.exec(current);
        const activeChip = m ? m[1].replace(/\s+/g, "").toLowerCase().replace("onhold", "on hold") : "";
        chipsEl.replaceChildren(
          ...CHIPS.map((chip) =>
            el(
              "button",
              {
                type: "button",
                class: `lw-chip${activeChip === chip ? " active" : ""}${chip === "complete" ? " lw-chip-complete" : ""}`,
                "aria-pressed": activeChip === chip ? "true" : "false",
                onclick: () => {
                  const now = String(values().B || "").trim();
                  const rest = now.replace(CHIP_PREFIX, "").trim();
                  let next;
                  if (activeChip === chip) next = rest; // tap again to clear the chip
                  else if (chip === "complete") next = "complete"; // the workbook only greys out an exact "complete"
                  else next = rest ? `${chip} - ${rest}` : chip;
                  statusInput.value = next;
                  set("B", next);
                },
              },
              chip
            )
          )
        );
      };
    }
    const markComplete = () => {
      if (matheson) set("status", "Complete");
      else {
        statusInput.value = "complete";
        set("B", "complete");
      }
    };

    // Action By
    const actionInput = el("input", {
      type: "text",
      class: "lw-action-input",
      value: values()[k.actionBy],
      list: "lookaheadUpdateActionByList",
      placeholder: "Action by",
      "aria-label": "Action by",
      autocomplete: "off",
      autocapitalize: "words",
      oninput: (e) => set(k.actionBy, e.target.value),
    });
    const actionFlag = el("span", { class: "lw-flag hidden" }, "Not in the Action By list");

    // Duration / Work days
    const durationInput = el("input", {
      type: "number",
      inputmode: "numeric",
      min: "0",
      step: "1",
      class: "lw-duration-input",
      value: values()[k.days],
      "aria-label": matheson ? "Work days" : "Duration in workdays",
      oninput: (e) => set(k.days, e.target.value),
    });

    // Start
    const startInput = el("input", {
      type: "date",
      class: "lw-start-input",
      value: values()[k.start],
      "aria-label": "Start date",
      onchange: (e) => set(k.start, e.target.value),
    });

    // Pour (Matheson): green "P" on its work days instead of a blue bar.
    const pourInput = matheson
      ? el("input", {
          type: "checkbox",
          class: "lw-pour-input",
          checked: values().pour === "1",
          onchange: (e) => set("pour", e.target.checked ? "1" : ""),
        })
      : null;
    // The sheet marks a pour only with "P" in its day cells, so a pour with no days in the window can't be saved.
    const pourHint = matheson ? el("span", { class: "muted small lw-pour-hint hidden" }) : null;

    const finishEl = el("output", { class: "lw-finish" });
    const barsEl = el("div", { class: "lw-bars", "aria-hidden": "true" });
    const barsLabel = el("span", { class: "visually-hidden" });

    const field = (label, control, extra) =>
      el("label", { class: "lw-field" }, el("span", { class: "lw-label" }, label), control, extra || null);

    card.append(
      el("div", { class: "lw-card-head" }, nameNode, removeBtn),
      tagsEl,
      quickEl,
      matheson
        ? el(
            "div",
            { class: "lw-status" },
            el("div", { class: "lw-field" }, el("span", { class: "lw-label" }, "Status"), chipsEl),
            field("Notes", notesInput)
          )
        : el("div", { class: "lw-status" }, field("Status / notes", statusInput), chipsEl),
      el(
        "div",
        { class: "lw-grid" },
        field("Action by", actionInput, actionFlag),
        field(matheson ? "Work days" : "Days", durationInput),
        field("Start", startInput),
        el("div", { class: "lw-field" }, el("span", { class: "lw-label" }, "Finish"), finishEl),
        matheson ? el("label", { class: "lw-pour" }, pourInput, el("span", {}, "Pour day"), pourHint) : null
      ),
      el("div", { class: "lw-bars-wrap" }, barsEl, barsLabel)
    );

    function refreshCard() {
      const v = values();
      const view = describe(v, base);
      // Tags
      tagsEl.replaceChildren(
        ...view.tags.map((t) => el("span", { class: `lw-tag lw-tag-${t}` }, TAG_LABELS[t] || t)),
        ...(isNew ? [el("span", { class: "lw-tag lw-tag-new" }, "New")] : []),
        ...(!isNew && Object.keys(state.rows[model.activity.rowNumber] || {}).length
          ? [el("span", { class: "lw-tag lw-tag-edited" }, "Edited")]
          : [])
      );
      // One-tap fixes for rows that finished before this window
      quickEl.replaceChildren();
      if (view.tags.includes("finished-before")) {
        quickEl.append(
          el("button", { type: "button", class: "btn-primary lw-small-btn", onclick: markComplete }, "Mark complete"),
          el(
            "button",
            {
              type: "button",
              class: "btn-secondary lw-small-btn",
              onclick: () => {
                startInput.value = state.windowKey;
                set(k.start, state.windowKey);
              },
            },
            `Push start to ${libs.core.formatShortDate(windowSerial())}`
          )
        );
      }
      quickEl.classList.toggle("hidden", !quickEl.childElementCount);
      renderChips();
      // Action By flag
      const c = String(v[k.actionBy] || "").trim();
      actionFlag.classList.toggle("hidden", !c || state.parsed.actionByList.some((x) => sameText(x, c)));
      // Finish
      if (view.finishSerial != null) {
        finishEl.textContent = libs.core.formatShortDate(view.finishSerial);
        finishEl.title = !matheson && base.finishFormulaStandard === false ? "Finish comes from this row's own formula in Excel" : "";
      } else if (matheson && view.openEnded) {
        finishEl.textContent = "Runs on ›";
        finishEl.title = "No Work days yet, so the bar runs to the end of the window";
      } else {
        finishEl.textContent = v[k.start] && !String(v[k.days] || "").trim() ? "Needs days" : "—";
        finishEl.title = "";
      }
      finishEl.classList.toggle("lw-finish-odd", !matheson && base.finishFormulaStandard === false);
      // Bars
      barsEl.replaceChildren(
        ...view.bars.map((b) => {
          const kind = matheson ? b.value : b.value ? (b.value === "n" ? "on end" : "on") : "";
          return el("span", {
            class: `lw-bar${kind ? ` ${kind === "work" ? "on" : kind}` : ""}${b.holiday ? " holiday" : ""}${
              libs.core.isoWeekday(b.serial) === 1 ? " monday" : ""
            }`,
            title: `${libs.core.formatShortDate(b.serial)}${b.holiday ? " (no work)" : ""}${b.value === "pour" ? " (pour)" : ""}`,
          });
        })
      );
      const on = view.bars.filter((b) => b.value);
      barsLabel.textContent = on.length
        ? `Working ${on.length} of 15 weekdays, ${libs.core.formatShortDate(on[0].serial)} to ${libs.core.formatShortDate(on.at(-1).serial)}`
        : "No working days in this window";
      const inputs = [
        [actionInput, k.actionBy],
        [durationInput, k.days],
        [startInput, k.start],
      ];
      if (statusInput) inputs.push([statusInput, "B"]);
      if (notesInput) inputs.push([notesInput, "notes"]);
      for (const [input, col] of inputs) input.classList.toggle("lw-edited", edited(col));
      chipsEl.classList.toggle("lw-edited", matheson && edited("status"));
      if (pourInput) {
        pourInput.parentElement?.classList.toggle("lw-edited", edited("pour"));
        const ws = windowSerial();
        const startSerial = v[k.start] ? libs.core.dateKeyToSerial(v[k.start]) : null;
        const endSerial = view.finishSerial ?? (view.openEnded ? ws + 20 : startSerial);
        const onSheet = startSerial != null && endSerial >= ws && startSerial <= ws + 20;
        pourHint.textContent = startSerial == null ? "needs a Start date" : "none of its days are in this window, so the sheet won't show it";
        pourHint.classList.toggle("hidden", v.pour !== "1" || onSheet);
      }
    }
    refreshCard();
    return card;
  }

  // ---------------------------------------------------------------------------
  // Footer: download and save
  // ---------------------------------------------------------------------------

  function renderFooter() {
    const n = changeCount();
    footerSummary.textContent = n ? `${n} change${n === 1 ? "" : "s"}` : "No changes yet";
    const unnamed =
      state.newActivities.filter((a) => !nameOf(a).trim()).length +
      state.newSections.reduce((sum, s) => sum + s.activities.filter((a) => !nameOf(a).trim()).length, 0);
    if (unnamed) footerSummary.textContent += ` · ${unnamed} new without a name (skipped)`;
    downloadBtn.disabled = false;
    const fresh = lastBuilt && lastBuilt.signature === signature();
    saveBtn.disabled = !fresh;
    saveBtn.title = fresh ? "" : "Download first, so what you save is what you have";
  }

  function signature() {
    return JSON.stringify(buildEdits());
  }

  function changed({ rerender = false } = {}) {
    if (rerender) render();
    else {
      renderFooter();
      renderFiltersLater();
    }
    saveDraftSoon();
  }

  let filterTimer = null;
  function renderFiltersLater() {
    clearTimeout(filterTimer);
    filterTimer = setTimeout(() => state && renderFilters(), 250);
  }

  async function download() {
    if (!state) return;
    downloadBtn.disabled = true;
    setResult("Building the updated workbook…");
    try {
      saveDraftNow();
      const edits = buildEdits();
      const built = await libs.core.buildUpdatedWorkbook(libs.JSZip, state.bytes, edits);
      const fileName = built.fileName || state.fileName;
      const blob = new Blob([built.bytes], {
        type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      });
      const url = URL.createObjectURL(blob);
      const a = el("a", { href: url, download: fileName });
      document.body.append(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 60000);
      lastBuilt = { bytes: built.bytes, fileName, windowKey: state.windowKey, signature: JSON.stringify(edits) };
      const r = built.report || {};
      const kind = isMatheson() ? "zone" : "section";
      const bits = [];
      if (r.changedRows?.length) bits.push(`${r.changedRows.length} ${r.changedRows.length === 1 ? "row" : "rows"} edited`);
      if (edits.newActivities.length) {
        bits.push(`${edits.newActivities.length} ${edits.newActivities.length === 1 ? "activity" : "activities"} added`);
      }
      if (r.newSections?.length) bits.push(`${r.newSections.length} ${kind}${r.newSections.length === 1 ? "" : "s"} added`);
      if (r.hiddenSections?.length) bits.push(`${r.hiddenSections.length} empty ${kind}${r.hiddenSections.length === 1 ? "" : "s"} hidden`);
      if (!isMatheson() && (r.insertedRows?.length || r.newSections?.length)) bits.push("rows were inserted, so Excel recalculates on open");
      setResult(`Downloaded ${fileName}${bits.length ? ` (${bits.join(", ")})` : ""}.`, "ok");
    } catch (err) {
      setResult(`Couldn't build the workbook: ${err?.message || err}`, "err");
    } finally {
      renderFooter();
    }
  }

  async function saveToGridline() {
    if (!lastBuilt || lastBuilt.signature !== signature()) {
      setResult("Download the updated schedule first, then save it.", "err");
      return;
    }
    saveBtn.disabled = true;
    const token = String(document.getElementById("assistantScheduleToken")?.value || "").trim();
    // The Lookahead page's Company and Project; left blank (or Company at its "Matheson" default), the workbook's own
    // project line names them.
    const fromFile = isMatheson() ? libs.core.parseProjectLine(state.parsed.projectLine || "") : {};
    const typedCompany = String(document.getElementById("assistantScheduleCompany")?.value || "").trim();
    const typedProject = String(document.getElementById("assistantScheduleProject")?.value || "").trim();
    const companyName =
      (typedCompany && !(typedCompany === "Matheson" && fromFile.companyName) ? typedCompany : fromFile.companyName) || "Matheson";
    const projectName = typedProject || fromFile.projectName || "Docksteader Paramedic Station";
    try {
      setResult("Uploading to GridlineAI…");
      const file = new File([lastBuilt.bytes], lastBuilt.fileName, {
        type: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      });
      const uploaded = await uploadLookaheadFile(file, token);
      setResult("Parsing the uploaded schedule…");
      const startSerial = libs.core.dateKeyToSerial(lastBuilt.windowKey);
      const payload = {
        storagePath: uploaded.storagePath,
        includeHidden: false,
        companyName,
        projectName,
        startDateKey: lastBuilt.windowKey,
        endDateKey: libs.core.serialToDateKey(startSerial + 20),
      };
      if (token) payload.token = token;
      const data = await callDashboardFunction("parseLookaheadScheduleCallable", payload);
      const detail = {
        storagePath: uploaded.storagePath,
        companyName,
        projectName,
        startDateKey: payload.startDateKey,
        endDateKey: payload.endDateKey,
        includeHidden: false,
        taskCount: data?.taskCount || 0,
        summary: data?.summary || "",
        fileName: lastBuilt.fileName,
      };
      window.dispatchEvent(new CustomEvent("lookahead-weekly:saved", { detail }));
      setResult(
        `Saved to GridlineAI and parsed ${detail.taskCount} tasks for ${libs.core.formatWindowRange(startSerial)}. ` +
          `The SMS lookahead isn't updated until you press "Create Activities report PDF" on the Lookahead page.`,
        "ok"
      );
    } catch (err) {
      setResult(`Save failed: ${err?.message || err}`, "err");
    } finally {
      renderFooter();
    }
  }

  // ---------------------------------------------------------------------------
  // Wiring
  // ---------------------------------------------------------------------------

  fileInput.addEventListener("change", () => {
    const file = fileInput.files && fileInput.files[0];
    if (file) loadFile(file);
  });
  windowInput.addEventListener("change", () => {
    if (!state || !windowInput.value) return;
    const serial = libs.core.dateKeyToSerial(windowInput.value);
    const monday = libs.core.serialToDateKey(libs.core.mondayOnOrBefore(serial));
    if (monday !== windowInput.value) windowInput.value = monday;
    if (monday === state.windowKey) return;
    state.windowKey = monday;
    changed({ rerender: true });
  });
  searchInput.addEventListener("input", () => {
    if (!state) return;
    state.search = searchInput.value;
    renderList();
  });
  addSectionSelect.addEventListener("change", () => onAddSection(addSectionSelect.value));
  const addTypedZone = () => {
    if (!state) return;
    const zone = addZoneInput.value;
    addZoneInput.value = "";
    onAddSection(zone);
  };
  addZoneButton.addEventListener("click", addTypedZone);
  addZoneInput.addEventListener("keydown", (e) => {
    if (e.key === "Enter") {
      e.preventDefault();
      addTypedZone();
    }
  });
  downloadBtn.addEventListener("click", download);
  saveBtn.addEventListener("click", saveToGridline);
  window.addEventListener("pagehide", () => state && saveDraftNow());
}
