/*
 * Lookahead weekly-update core.
 *
 * One file that runs in Node (functions tests) and in the browser
 * (public/vendor/lookaheadWeeklyCore.js is a byte-identical copy; run
 * `npm run sync:web` in functions/ after editing this file).
 *
 * It reads and edits the 3 Weeks Look Ahead Schedule .xlsx by patching the
 * sheet XML directly, so formulas, data validation, conditional formatting,
 * the autofilter, comments, drawings and print setup survive untouched.
 * Only these things are written:
 *   - G2 (the window start date)
 *   - columns A-E of activity rows
 *   - cached results of the template's own formulas (title, date headers,
 *     Finish, day bars, the AB/AC show-hide helpers) and the row hidden flags
 *     the AC autofilter would set
 *   - when a section is full: one inserted row per extra activity, with every
 *     reference in the workbook shifted the way Excel would shift it
 * Every other part of the zip is carried over byte for byte.
 */
(function (root, factory) {
  if (typeof module === "object" && module.exports) {
    module.exports = factory();
  } else {
    root.LookaheadWeeklyCore = factory();
  }
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  // ---------------------------------------------------------------------------
  // Shared text/date helpers (also used by functions/lookaheadSchedule.js)
  // ---------------------------------------------------------------------------

  function asTrimmedText(value) {
    if (value == null) return "";
    if (typeof value === "string") return value.replace(/\s+/g, " ").trim();
    if (typeof value === "number" || typeof value === "boolean") return String(value).trim();
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "object") {
      if (typeof value.text === "string") return value.text.replace(/\s+/g, " ").trim();
      if (value.richText && Array.isArray(value.richText)) {
        return value.richText.map((part) => String(part.text || "")).join("").replace(/\s+/g, " ").trim();
      }
      if (value.result != null) return asTrimmedText(value.result);
      if (typeof value.formula === "string" && value.formula.trim() !== "") return "";
    }
    return String(value).replace(/\s+/g, " ").trim();
  }

  function parseExcelDate(value) {
    if (value == null || value === "") return null;
    if (value instanceof Date) {
      return Number.isNaN(value.getTime()) ? null : new Date(value.getTime());
    }
    if (typeof value === "object" && value.result != null) {
      return parseExcelDate(value.result);
    }
    const text = asTrimmedText(value);
    if (!text) return null;
    const parsed = new Date(text);
    return Number.isNaN(parsed.getTime()) ? null : parsed;
  }

  function toDateKey(value) {
    const date = parseExcelDate(value);
    return date ? date.toISOString().slice(0, 10) : null;
  }

  const DAY_MS = 86400000;
  const EXCEL_EPOCH_MS = Date.UTC(1899, 11, 30);
  const MONTHS_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const MONTHS_LONG = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
  ];

  function serialToDateKey(serial) {
    if (typeof serial !== "number" || !Number.isFinite(serial)) return null;
    return new Date(EXCEL_EPOCH_MS + Math.floor(serial) * DAY_MS).toISOString().slice(0, 10);
  }

  function dateKeyToSerial(dateKey) {
    const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(dateKey || ""));
    if (!m) return null;
    const ms = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]));
    return Math.round((ms - EXCEL_EPOCH_MS) / DAY_MS);
  }

  /** 1 = Monday ... 7 = Sunday (Excel WEEKDAY(x, 2)). */
  function isoWeekday(serial) {
    const d = new Date(EXCEL_EPOCH_MS + Math.floor(serial) * DAY_MS).getUTCDay();
    return d === 0 ? 7 : d;
  }

  function isWeekend(serial) {
    return isoWeekday(serial) > 5;
  }

  function mondayOnOrBefore(serial) {
    return serial - (isoWeekday(serial) - 1);
  }

  function toHolidaySet(holidays) {
    if (holidays instanceof Set) return holidays;
    const set = new Set();
    for (const h of holidays || []) {
      const serial = typeof h === "number" ? Math.floor(h) : dateKeyToSerial(h);
      if (serial != null) set.add(serial);
    }
    return set;
  }

  /** Excel WORKDAY.INTL(start, days, 1, holidays): Saturday/Sunday weekends. */
  function workdayIntl(startSerial, days, holidays) {
    const set = toHolidaySet(holidays);
    let date = Math.floor(startSerial);
    let remaining = Math.trunc(days);
    const step = remaining < 0 ? -1 : 1;
    while (remaining !== 0) {
      date += step;
      if (!isWeekend(date) && !set.has(date)) remaining -= step;
    }
    return date;
  }

  /** The workbook's Finish: WORKDAY.INTL(Start-1, Duration, 1, Holidays), blank if either is blank. */
  function computeFinishSerial(startSerial, duration, holidays) {
    if (startSerial == null || duration == null || duration === "") return null;
    if (typeof startSerial !== "number" || typeof duration !== "number") return null;
    return workdayIntl(startSerial - 1, duration, holidays);
  }

  function excelTextEqualsIgnoreCase(value, expected) {
    return typeof value === "string" && value.toLowerCase() === expected.toLowerCase();
  }

  /**
   * One day-bar cell, exactly as the template formula:
   * IF(OR($B="complete",$E="",day<$E,day>$F,WEEKDAY(day,2)>5,COUNTIF(Holidays,day)>0),"",IF(day=$F,"n","l"))
   * A blank Finish ("") is text, and a number is never greater than text in
   * Excel, so a start with no duration runs to the end of the window.
   */
  function barValue({ status, startSerial, finishSerial, daySerial, holidays }) {
    const set = toHolidaySet(holidays);
    if (excelTextEqualsIgnoreCase(status, "complete")) return "";
    if (startSerial == null) return "";
    if (daySerial < startSerial) return "";
    if (typeof finishSerial === "number" && daySerial > finishSerial) return "";
    if (isWeekend(daySerial)) return "";
    if (set.has(daySerial)) return "";
    return daySerial === finishSerial ? "n" : "l";
  }

  function formatTitle(startSerial) {
    const fmt = (serial) => {
      const key = serialToDateKey(serial);
      return `${MONTHS_SHORT[Number(key.slice(5, 7)) - 1]} ${key.slice(8, 10)}`;
    };
    return `3 Weeks Schedule ${fmt(startSerial)}-${fmt(startSerial + 20)}`;
  }

  function scheduleFileName(startSerial) {
    const key = serialToDateKey(startSerial);
    return `3_Weeks_Lookahead_Schedule_${MONTHS_LONG[Number(key.slice(5, 7)) - 1]}_${key.slice(8, 10)}_${key.slice(0, 4)}.xlsx`;
  }

  function formatShortDate(serial) {
    const key = serialToDateKey(serial);
    return `${MONTHS_SHORT[Number(key.slice(5, 7)) - 1]} ${Number(key.slice(8, 10))}`;
  }

  function formatWindowRange(startSerial) {
    return `${formatShortDate(startSerial)} – ${formatShortDate(startSerial + 20)}`;
  }

  /** The 15 workdays (Mon-Fri x 3) of a window, with holiday flags. */
  function windowWorkdays(startSerial, holidays) {
    const set = toHolidaySet(holidays);
    const out = [];
    for (let i = 0; i < 21; i += 1) {
      const serial = startSerial + i;
      if (isWeekend(serial)) continue;
      out.push({ serial, dateKey: serialToDateKey(serial), holiday: set.has(serial) });
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // A1 references
  // ---------------------------------------------------------------------------

  function colToNumber(letters) {
    let n = 0;
    for (const ch of letters) n = n * 26 + (ch.charCodeAt(0) - 64);
    return n;
  }

  function numberToCol(n) {
    let s = "";
    while (n > 0) {
      const rem = (n - 1) % 26;
      s = String.fromCharCode(65 + rem) + s;
      n = Math.floor((n - 1) / 26);
    }
    return s;
  }

  function splitRef(ref) {
    const m = /^([A-Z]{1,3})(\d+)$/.exec(ref);
    return m ? { col: m[1], colNum: colToNumber(m[1]), row: Number(m[2]) } : null;
  }

  /**
   * Rewrites cell references in a formula. `transform` gets
   * { sheet, colAbs, col, rowAbs, row } and returns a new { col, row } (or the
   * same values). String literals and other sheets' references are passed to
   * the transform with `sheet` set, so callers can leave them alone.
   */
  const REF_TOKEN = /('(?:[^']|'')+'|[A-Za-z_][A-Za-z0-9_.]*)!|"(?:[^"]|"")*"|(\$?)([A-Z]{1,3})(\$?)(\d+)(?![\d(A-Za-z_.])/g;

  function rewriteFormulaRefs(formula, transform) {
    let pendingSheet = null;
    let lastRefSheet = null;
    let lastRefEnd = -1;
    let lastIndex = 0;
    let out = "";
    REF_TOKEN.lastIndex = 0;
    let m;
    while ((m = REF_TOKEN.exec(formula))) {
      const start = m.index;
      const prev = start > 0 ? formula[start - 1] : "";
      if (m[1] != null) {
        // Sheet prefix: applies to the next ref token.
        out += formula.slice(lastIndex, REF_TOKEN.lastIndex);
        lastIndex = REF_TOKEN.lastIndex;
        let name = m[1];
        if (name.startsWith("'")) name = name.slice(1, -1).replace(/''/g, "'");
        pendingSheet = name;
        continue;
      }
      if (m[0].startsWith('"')) {
        pendingSheet = null;
        continue;
      }
      // A ref must not be glued to a preceding name character (e.g. LOG10).
      if (prev && /[A-Za-z0-9_.]/.test(prev)) {
        continue;
      }
      let sheet = pendingSheet && start === lastIndex ? pendingSheet : null;
      if (!sheet && prev === ":" && lastRefEnd === start - 1) sheet = lastRefSheet;
      pendingSheet = null;
      const next = transform({
        sheet,
        colAbs: m[2] === "$",
        col: m[3],
        rowAbs: m[4] === "$",
        row: Number(m[5]),
      });
      out += formula.slice(lastIndex, start);
      out += `${m[2]}${next.col}${m[4]}${next.row}`;
      lastIndex = REF_TOKEN.lastIndex;
      lastRefSheet = sheet;
      lastRefEnd = lastIndex;
    }
    out += formula.slice(lastIndex);
    return out;
  }

  /** Shared-formula / copy translation: relative parts move by (dRow, dCol). */
  function translateFormula(formula, dRow, dCol) {
    return rewriteFormulaRefs(formula, (ref) => ({
      col: ref.colAbs ? ref.col : numberToCol(colToNumber(ref.col) + dCol),
      row: ref.rowAbs ? ref.row : ref.row + dRow,
    }));
  }

  // ---------------------------------------------------------------------------
  // XML helpers (string based so the same code runs in Node and the browser)
  // ---------------------------------------------------------------------------

  function xmlUnescape(text) {
    return String(text)
      .replace(/&lt;/g, "<")
      .replace(/&gt;/g, ">")
      .replace(/&quot;/g, '"')
      .replace(/&apos;/g, "'")
      .replace(/&#x([0-9a-fA-F]+);/g, (_, h) => String.fromCodePoint(parseInt(h, 16)))
      .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(Number(d)))
      .replace(/&amp;/g, "&");
  }

  function xmlEscapeText(text) {
    return String(text).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  }

  function xmlEscapeAttr(text) {
    return xmlEscapeText(text).replace(/"/g, "&quot;");
  }

  function stripControlChars(text) {
    // eslint-disable-next-line no-control-regex
    return String(text).replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g, "");
  }

  function getAttr(attrs, name) {
    const m = new RegExp(`(?:^|\\s)${name.replace(/[:.]/g, "\\$&")}="([^"]*)"`).exec(attrs);
    return m ? xmlUnescape(m[1]) : null;
  }

  function setAttr(attrs, name, value) {
    const re = new RegExp(`(\\s)${name.replace(/[:.]/g, "\\$&")}="[^"]*"`);
    if (value == null) return attrs.replace(re, "");
    if (re.test(attrs)) return attrs.replace(re, `$1${name}="${xmlEscapeAttr(value)}"`);
    return `${attrs} ${name}="${xmlEscapeAttr(value)}"`;
  }

  function readSharedStrings(xml) {
    const list = [];
    if (!xml) return list;
    const re = /<si>([\s\S]*?)<\/si>|<si\/>/g;
    let m;
    while ((m = re.exec(xml))) {
      const inner = (m[1] || "").replace(/<rPh\b[\s\S]*?<\/rPh>/g, "");
      let text = "";
      const tre = /<t(?:\s[^>]*)?>([\s\S]*?)<\/t>|<t(?:\s[^>]*)?\/>/g;
      let t;
      while ((t = tre.exec(inner))) text += xmlUnescape(t[1] || "");
      list.push(text);
    }
    return list;
  }

  function inlineStringText(inner) {
    const isM = /<is>([\s\S]*?)<\/is>/.exec(inner);
    if (!isM) return "";
    let text = "";
    const tre = /<t(?:\s[^>]*)?>([\s\S]*?)<\/t>/g;
    let t;
    const body = isM[1].replace(/<rPh\b[\s\S]*?<\/rPh>/g, "");
    while ((t = tre.exec(body))) text += xmlUnescape(t[1]);
    return text;
  }

  // ---------------------------------------------------------------------------
  // Sheet model
  // ---------------------------------------------------------------------------

  const ROW_RE = /<row\b([^>]*?)(\/>|>([\s\S]*?)<\/row>)/g;
  const CELL_RE = /<c\b([^>]*?)(\/>|>([\s\S]*?)<\/c>)/g;

  function parseCell(raw, attrs, inner) {
    const ref = getAttr(attrs, "r");
    const pos = splitRef(ref);
    const cell = {
      raw,
      attrs,
      inner: inner == null ? null : inner,
      ref,
      col: pos.col,
      colNum: pos.colNum,
      row: pos.row,
      type: getAttr(attrs, "t"),
      dirty: false,
      formula: null,
      formulaAttrs: "",
      shared: null,
    };
    if (inner) {
      const fm = /<f\b([^>]*?)(?:\/>|>([\s\S]*?)<\/f>)/.exec(inner);
      if (fm) {
        cell.formulaAttrs = fm[1] || "";
        cell.formula = fm[2] != null ? xmlUnescape(fm[2]) : "";
        if (getAttr(cell.formulaAttrs, "t") === "shared") {
          cell.shared = {
            si: getAttr(cell.formulaAttrs, "si"),
            ref: getAttr(cell.formulaAttrs, "ref"),
            master: fm[2] != null && fm[2] !== "",
          };
        }
      }
      const vm = /<v>([\s\S]*?)<\/v>|<v\/>/.exec(inner);
      cell.cachedRaw = vm ? xmlUnescape(vm[1] || "") : null;
      if (cell.type === "inlineStr") cell.inlineText = inlineStringText(inner);
    } else {
      cell.cachedRaw = null;
    }
    return cell;
  }

  function parseSheet(xml) {
    const sdStart = xml.indexOf("<sheetData");
    const sdOpenEnd = xml.indexOf(">", sdStart);
    const selfClosing = xml[sdOpenEnd - 1] === "/";
    const sdEnd = selfClosing ? sdOpenEnd + 1 : xml.indexOf("</sheetData>", sdOpenEnd);
    const before = xml.slice(0, selfClosing ? sdStart : sdOpenEnd + 1);
    const body = selfClosing ? "" : xml.slice(sdOpenEnd + 1, sdEnd);
    const after = selfClosing ? xml.slice(sdEnd) : xml.slice(sdEnd);
    const rows = [];
    ROW_RE.lastIndex = 0;
    let m;
    let cursor = 0;
    const gaps = [];
    while ((m = ROW_RE.exec(body))) {
      gaps.push(body.slice(cursor, m.index));
      cursor = ROW_RE.lastIndex;
      const attrs = m[1];
      const inner = m[3] == null ? "" : m[3];
      const r = Number(getAttr(attrs, "r"));
      const cells = [];
      CELL_RE.lastIndex = 0;
      let c;
      while ((c = CELL_RE.exec(inner))) {
        cells.push(parseCell(c[0], c[1], c[3]));
      }
      rows.push({ raw: m[0], attrs, r, origR: r, cells, dirty: false, selfClosing: m[3] == null });
    }
    const tail = body.slice(cursor);
    const model = { before, after, rows, gaps, tail, selfClosing };
    resolveSharedFormulas(model);
    return model;
  }

  function resolveSharedFormulas(model) {
    const masters = new Map();
    for (const row of model.rows) {
      for (const cell of row.cells) {
        if (cell.shared && cell.shared.master) masters.set(cell.shared.si, cell);
      }
    }
    for (const row of model.rows) {
      for (const cell of row.cells) {
        if (cell.shared && !cell.shared.master) {
          const master = masters.get(cell.shared.si);
          if (master) {
            cell.formula = translateFormula(master.formula, cell.row - master.row, cell.colNum - master.colNum);
          }
        }
      }
    }
  }

  function cellValue(cell, sst) {
    if (!cell) return null;
    if (cell.input !== undefined) return cell.input;
    if (cell.type === "s") {
      const idx = Number(cell.cachedRaw);
      return Number.isFinite(idx) ? (sst[idx] != null ? sst[idx] : "") : null;
    }
    if (cell.type === "inlineStr") return cell.inlineText || "";
    if (cell.type === "str") return cell.cachedRaw == null ? "" : cell.cachedRaw;
    if (cell.type === "b") return cell.cachedRaw === "1";
    if (cell.type === "e") return { error: cell.cachedRaw };
    if (cell.cachedRaw == null || cell.cachedRaw === "") return null;
    const n = Number(cell.cachedRaw);
    return Number.isFinite(n) ? n : cell.cachedRaw;
  }

  function rowCell(row, col) {
    if (!row) return null;
    for (const cell of row.cells) if (cell.col === col) return cell;
    return null;
  }

  // ---------------------------------------------------------------------------
  // Workbook loading
  // ---------------------------------------------------------------------------

  function resolveTarget(base, target) {
    if (target.startsWith("/")) return target.slice(1);
    const parts = base.split("/");
    parts.pop();
    for (const seg of target.split("/")) {
      if (seg === "..") parts.pop();
      else if (seg !== ".") parts.push(seg);
    }
    return parts.join("/");
  }

  function readRels(xml, basePath) {
    const rels = [];
    if (!xml) return rels;
    const re = /<Relationship\b([^>]*?)\/?>/g;
    let m;
    while ((m = re.exec(xml))) {
      const id = getAttr(m[1], "Id");
      const target = getAttr(m[1], "Target");
      const type = getAttr(m[1], "Type") || "";
      const mode = getAttr(m[1], "TargetMode");
      rels.push({ id, type, target, path: mode === "External" ? null : resolveTarget(basePath, target), raw: m[0] });
    }
    return rels;
  }

  function relsPathFor(partPath) {
    const parts = partPath.split("/");
    const file = parts.pop();
    return [...parts, "_rels", `${file}.rels`].join("/");
  }

  function readDefinedNames(workbookXml) {
    const names = [];
    const re = /<definedName\b([^>]*)>([\s\S]*?)<\/definedName>/g;
    let m;
    while ((m = re.exec(workbookXml))) {
      names.push({
        name: getAttr(m[1], "name"),
        localSheetId: getAttr(m[1], "localSheetId"),
        text: xmlUnescape(m[2]),
      });
    }
    return names;
  }

  function parseSheetRange(text) {
    const m = /^(?:'((?:[^']|'')+)'|([A-Za-z_][A-Za-z0-9_. ]*))!\$?([A-Z]{1,3})\$?(\d+)(?::\$?([A-Z]{1,3})\$?(\d+))?$/.exec(
      String(text || "").trim()
    );
    if (!m) return null;
    const sheet = m[1] != null ? m[1].replace(/''/g, "'") : m[2];
    return {
      sheet,
      c1: colToNumber(m[3]),
      r1: Number(m[4]),
      c2: colToNumber(m[5] || m[3]),
      r2: Number(m[6] || m[4]),
    };
  }

  async function loadWorkbook(JSZip, bytes) {
    const zip = await JSZip.loadAsync(bytes);
    const text = async (p) => {
      const f = zip.file(p);
      return f ? f.async("string") : null;
    };
    const workbookPath = "xl/workbook.xml";
    const workbookXml = await text(workbookPath);
    if (!workbookXml) throw new Error("This file is not an Excel workbook (no xl/workbook.xml).");
    const workbookRelsPath = relsPathFor(workbookPath);
    const workbookRelsXml = await text(workbookRelsPath);
    const rels = readRels(workbookRelsXml, workbookPath);
    const sheets = [];
    const sre = /<sheet\b([^>]*?)\/?>/g;
    let m;
    while ((m = sre.exec(workbookXml))) {
      const rid = getAttr(m[1], "r:id");
      const rel = rels.find((r) => r.id === rid);
      sheets.push({ name: getAttr(m[1], "name"), rid, path: rel ? rel.path : null, index: sheets.length });
    }
    const definedNames = readDefinedNames(workbookXml);
    const sstRel = rels.find((r) => /\/sharedStrings$/.test(r.type));
    const sstPath = sstRel ? sstRel.path : null;
    const sstXml = sstPath ? await text(sstPath) : null;
    const sst = readSharedStrings(sstXml);

    // Main sheet: the one the filter database names, else a "look ahead" sheet, else the first.
    const filterName = definedNames.find((d) => d.name === "_xlnm._FilterDatabase" && d.localSheetId != null);
    let main =
      sheets.find((s) => /look\s*-?\s*ahead/i.test(s.name || "")) ||
      (filterName ? sheets[Number(filterName.localSheetId)] : null) ||
      sheets[0];
    if (!main || !main.path) throw new Error("Could not find the look-ahead worksheet.");
    const sheetXml = await text(main.path);
    return {
      zip,
      text,
      workbookPath,
      workbookXml,
      workbookRelsPath,
      workbookRelsXml,
      rels,
      sheets,
      definedNames,
      sstPath,
      sstXml,
      sst,
      main,
      sheetXml,
    };
  }

  async function readSheetModel(book, sheetName) {
    const s = book.sheets.find((x) => x.name === sheetName);
    if (!s || !s.path) return null;
    const xml = await book.text(s.path);
    return xml ? parseSheet(xml) : null;
  }

  function columnValues(model, sst, colNum, r1, r2) {
    const col = numberToCol(colNum);
    const out = [];
    for (const row of model.rows) {
      if (row.r < r1 || row.r > r2) continue;
      const cell = rowCell(row, col);
      out.push({ row: row.r, value: cellValue(cell, sst) });
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // Formula recognition (only these get their cached results rewritten)
  // ---------------------------------------------------------------------------

  function normalizeFormula(f) {
    return String(f || "").replace(/\s+/g, "");
  }

  function classifyFormula(cell) {
    if (!cell || cell.formula == null) return null;
    const f = normalizeFormula(cell.formula);
    const r = cell.row;
    const c = cell.col;
    let m;
    if (f === '"3WeeksSchedule"&TEXT(G2,"mmmdd-")&TEXT(AA2,"mmmdd")' && cell.ref === "A1") return { kind: "title" };
    if (r === 2 && (m = /^([A-Z]{1,3})2\+1$/.exec(f)) && colToNumber(m[1]) === cell.colNum - 1) return { kind: "dateRow" };
    if (r === 3 && f === `${c}2`) return { kind: "dateHeader" };
    if (f === `${c}$3`) return { kind: "sectionDate" };
    m = new RegExp(
      `^IF\\(OR\\(\\$E${r}="",\\$D${r}=""\\),"",WORKDAY\\.INTL\\(\\$E${r}-1,\\$D${r},1,Holidays!\\$A\\$1:\\$A\\$(\\d+)\\)\\)$`
    ).exec(f);
    if (m && c === "F") return { kind: "finish" };
    m = new RegExp(
      `^IF\\(OR\\(\\$B${r}="complete",\\$E${r}="",${c}\\$2<\\$E${r},${c}\\$2>\\$F${r},WEEKDAY\\(${c}\\$2,2\\)>5,COUNTIF\\(Holidays!\\$A\\$1:\\$A\\$(\\d+),${c}\\$2\\)>0\\),"",IF\\(${c}\\$2=\\$F${r},"n","l"\\)\\)$`
    ).exec(f);
    if (m) return { kind: "bar" };
    m = new RegExp(
      `^IF\\(OR\\(ROW\\(\\)>=(\\d+),ISNUMBER\\(G${r + 1}\\)\\),0,\\(TRIM\\(A${r + 1}\\)<>""\\)\\+AB${r + 1}\\)$`
    ).exec(f);
    if (m && c === "AB") return { kind: "sectionCount", threshold: Number(m[1]) };
    if (
      c === "AC" &&
      f === `IF(ISNUMBER(G${r}),IF(AB${r}>0,"Show","Hide"),IF(TRIM(A${r})="","Hide","Show"))`
    ) {
      return { kind: "showHide" };
    }
    // Older template (no AB helper): a header shows when any row up to the next header has a name.
    if (c === "AC") {
      const expected = (n, n1) =>
        `IF(ISNUMBER(G${r}),IF(IFERROR(MATCH(TRUE,INDEX(ISNUMBER(OFFSET(G${r},1,0,${n})),0),0),${n1})=1,"Hide",` +
        `IF(SUMPRODUCT(--(LEN(TRIM(OFFSET(A${r},1,0,IFERROR(MATCH(TRUE,INDEX(ISNUMBER(OFFSET(G${r},1,0,${n})),0),0),${n1})-1)))>0))>0,"Show","Hide")),` +
        `IF(LEN(TRIM(A${r}))>0,"Show","Hide"))`;
      const nums = /OFFSET\(G\d+,1,0,(\d+)\)\),0\),0\),(\d+)\)/.exec(f);
      if (nums && f === expected(nums[1], nums[2])) {
        return { kind: "showHideScan", span: Number(nums[1]), notFound: Number(nums[2]) };
      }
    }
    return null;
  }

  // ---------------------------------------------------------------------------
  // Editing parser
  // ---------------------------------------------------------------------------

  function excelTrimEmpty(value) {
    if (value == null) return true;
    if (typeof value === "string") return value.replace(/ /g, "") === "";
    return false;
  }

  function rowLooksLikeHeading(values) {
    return Boolean(asTrimmedText(values.A)) &&
      !asTrimmedText(values.C) && !asTrimmedText(values.D) &&
      !asTrimmedText(values.E) && !asTrimmedText(values.F);
  }

  function findLastDataRow(model) {
    let threshold = null;
    for (const row of model.rows) {
      const kind = classifyFormula(rowCell(row, "AB"));
      if (kind && kind.kind === "sectionCount") {
        threshold = kind.threshold;
        break;
      }
    }
    if (threshold) return threshold;
    const af = /<autoFilter\b[^>]*\bref="([A-Z]+)(\d+):([A-Z]+)(\d+)"/.exec(model.after);
    if (af) return Number(af[4]);
    let last = 0;
    for (const row of model.rows) {
      const f = rowCell(row, "F");
      if (f && f.formula != null) last = Math.max(last, row.r);
    }
    return last;
  }

  function hasShowFilter(model) {
    return /<autoFilter\b[^>]*ref="AC\d+:AC\d+"[\s\S]*?<filter val="Show"\/>/.test(model.after);
  }

  function valuesOf(row, sst) {
    const v = {};
    for (const col of ["A", "B", "C", "D", "E", "F", "G"]) v[col] = cellValue(rowCell(row, col), sst);
    return v;
  }

  function isHiddenRow(row) {
    const h = getAttr(row.attrs, "hidden");
    return h === "1" || h === "true";
  }

  async function readEditingContext(book) {
    const model = parseSheet(book.sheetXml);
    const zoneSheetRange = (() => {
      const dn = book.definedNames.find((d) => d.name === "ActionByList");
      return dn ? parseSheetRange(dn.text) : null;
    })();
    const zoneSheetName = zoneSheetRange
      ? zoneSheetRange.sheet
      : (book.sheets.find((s) => /zone\s*key/i.test(s.name || "")) || {}).name;
    const zoneModel = zoneSheetName ? await readSheetModel(book, zoneSheetName) : null;
    const actionByList = [];
    if (zoneModel && zoneSheetRange) {
      for (const { value } of columnValues(zoneModel, book.sst, zoneSheetRange.c1, zoneSheetRange.r1, zoneSheetRange.r2)) {
        const text = asTrimmedText(value);
        if (text && !actionByList.includes(text)) actionByList.push(text);
      }
    }
    const zoneNames = [];
    if (zoneModel) {
      let prev = 1;
      for (const { row, value } of columnValues(zoneModel, book.sst, 1, 2, 10000)) {
        const text = asTrimmedText(value);
        if ((!text || row > prev + 1) && zoneNames.length) break;
        prev = row;
        if (text) zoneNames.push(text);
      }
    }
    const holidayRange = (() => {
      const dn = book.definedNames.find((d) => d.name === "HolidayDates");
      const parsed = dn ? parseSheetRange(dn.text) : null;
      return parsed || { sheet: "Holidays", c1: 1, r1: 1, c2: 1, r2: 199 };
    })();
    const holidayModel = await readSheetModel(book, holidayRange.sheet);
    const holidaySerials = [];
    if (holidayModel) {
      for (const { value } of columnValues(holidayModel, book.sst, holidayRange.c1, holidayRange.r1, holidayRange.r2)) {
        if (typeof value === "number" && value > 0) holidaySerials.push(Math.floor(value));
      }
    }
    return { model, actionByList, zoneNames, holidaySerials };
  }

  function analyseModel(model, sst, zoneNames) {
    const lastDataRow = findLastDataRow(model);
    const zoneSet = new Set(zoneNames.map((z) => z.toLowerCase()));
    const sections = [];
    const activities = [];
    const warnings = [];
    let current = null;
    for (const row of model.rows) {
      if (row.r < 5 || row.r > lastDataRow) continue;
      const values = valuesOf(row, sst);
      const gCell = rowCell(row, "G");
      const isHeader =
        (gCell && classifyFormula(gCell) && classifyFormula(gCell).kind === "sectionDate") ||
        (typeof values.G === "number" && !rowCell(row, "F")?.formula) ||
        (!gCell && rowLooksLikeHeading(values) && zoneSet.has(asTrimmedText(values.A).toLowerCase()));
      if (isHeader) {
        current = {
          name: asTrimmedText(values.A),
          headerRow: row.r,
          hidden: isHiddenRow(row),
          rows: [],
          activityRows: [],
          spareRows: [],
        };
        sections.push(current);
        continue;
      }
      if (!current) continue;
      current.rows.push(row.r);
      const fCell = rowCell(row, "F");
      const finishKind = classifyFormula(fCell);
      const hasContent = ["A", "B", "C", "D", "E"].some((col) => !excelTrimEmpty(values[col]) && values[col] !== "");
      if (fCell && fCell.formula != null && !finishKind) {
        const name = asTrimmedText(values.A);
        warnings.push({
          row: row.r,
          code: "nonstandard-finish",
          message: hasContent
            ? `Row ${row.r} (${name || "no name"}, ${current.name}): its Finish formula isn't the standard one, ` +
              `so the Finish shown here is what Excel last saved and won't follow your edits. Fix the formula in Excel.`
            : `Row ${row.r} (a blank row in ${current.name}): its Finish formula isn't the standard one, ` +
              `so new activities won't be put in this row. Nothing to do unless you want to fix it in Excel.`,
        });
      }
      if (!hasContent) {
        if (fCell && fCell.formula != null && finishKind) current.spareRows.push(row.r);
        continue;
      }
      current.activityRows.push(row.r);
      activities.push({
        rowNumber: row.r,
        section: current.name,
        headerRow: current.headerRow,
        hidden: isHiddenRow(row),
        name: asTrimmedText(values.A),
        status: typeof values.B === "string" ? values.B : values.B == null ? "" : String(values.B),
        actionBy: asTrimmedText(values.C),
        duration: typeof values.D === "number" ? values.D : null,
        durationText: asTrimmedText(values.D),
        startSerial: typeof values.E === "number" ? Math.floor(values.E) : null,
        startDateKey: typeof values.E === "number" ? serialToDateKey(values.E) : null,
        finishSerial: typeof values.F === "number" ? Math.floor(values.F) : null,
        finishDateKey: typeof values.F === "number" ? serialToDateKey(values.F) : null,
        finishFormulaStandard: Boolean(finishKind),
        raw: values,
      });
    }
    return { lastDataRow, sections, activities, warnings };
  }

  // ---------------------------------------------------------------------------
  // Layout detection
  // ---------------------------------------------------------------------------

  function headerKey(text) {
    return asTrimmedText(text).toLowerCase().replace(/[^a-z]/g, "");
  }

  /**
   * The Matheson-branded "3 Week Look Ahead Schedule" has a header row near the top
   * with "Zone" in A and "Activity" in B (the original layout has "Activities" in A).
   * `textAt(row, col)` returns the cell's text; rows and columns count from 1.
   * Returns the header row number, or null for any other layout.
   */
  function findMathesonHeaderRow(textAt, maxRow = 15) {
    for (let r = 1; r <= maxRow; r += 1) {
      if (headerKey(textAt(r, 1)) === "zone" && headerKey(textAt(r, 2)) === "activity") return r;
    }
    return null;
  }

  /**
   * Reads everything the weekly-update page needs. `bytes` is the .xlsx
   * (ArrayBuffer, Uint8Array or Buffer).
   */
  async function parseLookaheadForEditing(JSZip, bytes) {
    const book = await loadWorkbook(JSZip, bytes);
    const { model, actionByList, zoneNames, holidaySerials } = await readEditingContext(book);
    const g2 = cellValue(rowCell(model.rows.find((r) => r.r === 2), "G"), book.sst);
    const { lastDataRow, sections, activities, warnings } = analyseModel(model, book.sst, zoneNames);
    if (!sections.length) {
      const byRow = new Map(model.rows.map((r) => [r.r, r]));
      const textAt = (r, c) => {
        const row = byRow.get(r);
        return row ? cellValue(rowCell(row, numberToCol(c)), book.sst) : "";
      };
      if (findMathesonHeaderRow(textAt)) {
        throw new Error(
          "This is the Matheson 3 Week Look Ahead layout. This page can only update the original " +
            "3 Weeks Look Ahead Schedule workbook for now; the look-ahead import and reports do read the Matheson layout."
        );
      }
      throw new Error("No sections were found. Is this the 3 Weeks Look Ahead Schedule workbook?");
    }
    return {
      sheetName: book.main.name,
      windowStartSerial: typeof g2 === "number" ? Math.floor(g2) : null,
      windowStartDateKey: typeof g2 === "number" ? serialToDateKey(g2) : null,
      lastDataRow,
      sections,
      activities,
      actionByList,
      zoneNames,
      holidaySerials,
      holidays: holidaySerials.map(serialToDateKey),
      warnings,
    };
  }

  // ---------------------------------------------------------------------------
  // Writer
  // ---------------------------------------------------------------------------

  function makeSst(book) {
    const list = book.sst.slice();
    const index = new Map();
    list.forEach((s, i) => {
      if (!index.has(s)) index.set(s, i);
    });
    // Only reuse entries that are plain text (rich-text runs would change formatting).
    const plain = new Set();
    if (book.sstXml) {
      const re = /<si>([\s\S]*?)<\/si>/g;
      let m;
      let i = 0;
      while ((m = re.exec(book.sstXml))) {
        if (/^<t(?:\s[^>]*)?>[\s\S]*<\/t>$/.test(m[1])) plain.add(i);
        i += 1;
      }
    }
    return {
      enabled: Boolean(book.sstPath && book.sstXml),
      list,
      added: [],
      refDelta: 0,
      indexOf(text) {
        const found = index.get(text);
        if (found != null && plain.has(found)) return found;
        const i = list.length;
        list.push(text);
        index.set(text, i);
        plain.add(i);
        this.added.push(text);
        return i;
      },
    };
  }

  function renderSstXml(xml, sst) {
    if (!sst.added.length && !sst.refDelta) return xml;
    const items = sst.added
      .map((t) => {
        const preserve = /^\s|\s$|\n/.test(t) ? ' xml:space="preserve"' : "";
        return `<si><t${preserve}>${xmlEscapeText(t)}</t></si>`;
      })
      .join("");
    let out = xml.replace(/<\/sst>\s*$/, `${items}</sst>`);
    out = out.replace(/<sst\b([^>]*)>/, (whole, attrs) => {
      let a = attrs;
      const count = Number(getAttr(a, "count"));
      const unique = Number(getAttr(a, "uniqueCount"));
      if (Number.isFinite(count)) a = setAttr(a, "count", String(count + sst.refDelta));
      if (Number.isFinite(unique)) a = setAttr(a, "uniqueCount", String(unique + sst.added.length));
      return `<sst${a}>`;
    });
    return out;
  }

  function sameCached(cell, value) {
    if (value === "" || typeof value === "string") {
      if (cell.type !== "str") return false;
      return (cell.cachedRaw == null ? "" : cell.cachedRaw) === value;
    }
    if (typeof value === "number") {
      if (cell.type && cell.type !== "n") return false;
      return cell.cachedRaw != null && cell.cachedRaw !== "" && Number(cell.cachedRaw) === value;
    }
    return false;
  }

  function setCachedResult(cell, value) {
    if (sameCached(cell, value)) return false;
    cell.cache = value;
    cell.dirty = true;
    return true;
  }

  /** Sets a typed value (no formula) on A-E or G2. */
  function setInputValue(cell, value, sst) {
    const current = cellValue(cell, sst.list);
    const normalized = value === "" || value == null ? null : value;
    if (normalized === null && (current === null || current === "")) return false;
    if (typeof normalized === "number" && current === normalized && (!cell.type || cell.type === "n")) return false;
    if (typeof normalized === "string" && current === normalized && cell.type === "s") return false;
    cell.input = normalized;
    cell.dirty = true;
    return true;
  }

  function renderCell(cell, sst) {
    if (!cell.dirty) return cell.raw;
    let attrs = cell.attrs;
    attrs = setAttr(attrs, "r", cell.ref);
    if (cell.input !== undefined) {
      const v = cell.input;
      if (cell.type === "s") sst.refDelta -= 1;
      if (v == null) {
        attrs = setAttr(attrs, "t", null);
        return `<c${attrs}/>`;
      }
      if (typeof v === "number") {
        attrs = setAttr(attrs, "t", null);
        return `<c${attrs}><v>${v}</v></c>`;
      }
      const text = stripControlChars(v);
      if (!sst.enabled) {
        attrs = setAttr(attrs, "t", "inlineStr");
        const preserve = /^\s|\s$|\n/.test(text) ? ' xml:space="preserve"' : "";
        return `<c${attrs}><is><t${preserve}>${xmlEscapeText(text)}</t></is></c>`;
      }
      sst.refDelta += 1;
      attrs = setAttr(attrs, "t", "s");
      return `<c${attrs}><v>${sst.indexOf(text)}</v></c>`;
    }
    if (cell.formula != null) {
      let f;
      if (cell.shared && cell.shared.master && !cell.unshare) {
        let fa = cell.formulaAttrs;
        if (cell.shared.ref) fa = setAttr(fa, "ref", cell.shared.ref);
        f = `<f${fa}>${xmlEscapeText(cell.formula)}</f>`;
      } else if (cell.shared && !cell.shared.master && !cell.unshare) {
        f = `<f${cell.formulaAttrs}/>`;
      } else {
        const fa = cell.unshare ? "" : cell.formulaAttrs;
        f = `<f${fa}>${xmlEscapeText(cell.formula)}</f>`;
      }
      const value = cell.cache;
      let v;
      if (value === undefined) {
        // Not recomputed (unknown formula or only moved): keep the cached result as it was.
        const vm = /<v>[\s\S]*?<\/v>|<v\/>/.exec(cell.inner || "");
        v = vm ? vm[0] : "";
      } else if (typeof value === "number") {
        attrs = setAttr(attrs, "t", null);
        v = `<v>${value}</v>`;
      } else {
        const text = value == null ? "" : String(value);
        attrs = setAttr(attrs, "t", "str");
        v = text === "" ? "<v></v>" : `<v>${xmlEscapeText(text)}</v>`;
      }
      return `<c${attrs}>${f}${v}</c>`;
    }
    // A plain cell that only moved: same XML, new reference.
    return cell.raw.replace(/^<c\b([^>]*?)(\/?>)/, (w, a, close) => `<c${setAttr(a, "r", cell.ref)}${close}`);
  }

  function renderRow(row, sst) {
    if (!row.dirty && !row.cells.some((c) => c.dirty)) return row.raw;
    let attrs = setAttr(row.attrs, "r", String(row.r));
    const inner = row.cells.map((c) => renderCell(c, sst)).join("");
    if (!inner && row.selfClosing) return `<row${attrs}/>`;
    return `<row${attrs}>${inner}</row>`;
  }

  function renderSheet(model, sst) {
    let body = "";
    model.rows.forEach((row, i) => {
      body += (model.gaps[i] || "") + renderRow(row, sst);
    });
    body += model.tail;
    if (model.selfClosing) return `${model.before}<sheetData>${body}</sheetData>${model.after.replace(/^\s*/, "")}`;
    return model.before + body + model.after;
  }

  // --- row insertion -------------------------------------------------------

  function shiftRow(row, at) {
    return row >= at ? row + 1 : row;
  }

  function shiftRangeText(text, at) {
    return String(text).replace(/(\$?)([A-Z]{1,3})(\$?)(\d+)/g, (w, a, c, b, r) => `${a}${c}${b}${shiftRow(Number(r), at)}`);
  }

  function makeInsertTransform(at, sheetName, cellRow) {
    return (ref) => {
      const own = ref.sheet == null || ref.sheet === sheetName;
      if (!own || ref.row < at) return { col: ref.col, row: ref.row };
      // The row just above the insert keeps pointing at the row right below it
      // (the new row), so "next row" chains like AB stay unbroken.
      if (cellRow === at - 1 && !ref.rowAbs && ref.row === at) return { col: ref.col, row: ref.row };
      return { col: ref.col, row: ref.row + 1 };
    };
  }

  /**
   * A new row at `at` built from `templateRow`: same row and cell attributes
   * (styles, height), no values, formulas copied with their relative parts moved.
   * The template's formulas must already point at post-insert rows.
   */
  function cloneRow(templateRow, at) {
    const dRow = at - templateRow.r;
    return {
      raw: "",
      attrs: setAttr(setAttr(templateRow.attrs, "hidden", null), "r", String(at)),
      r: at,
      origR: null,
      dirty: true,
      selfClosing: false,
      inserted: true,
      cells: templateRow.cells.map((t) => {
        const attrs = setAttr(setAttr(t.attrs, "t", null), "r", `${t.col}${at}`);
        const cell = {
          raw: `<c${attrs}/>`,
          attrs,
          inner: "",
          ref: `${t.col}${at}`,
          col: t.col,
          colNum: t.colNum,
          row: at,
          type: null,
          dirty: t.formula != null,
          formula: null,
          formulaAttrs: "",
          shared: null,
          cachedRaw: null,
        };
        if (t.formula != null) {
          cell.formula = translateFormula(t.formula, dRow, 0);
          cell.unshare = true;
          cell.cache = "";
          if (t.col === "AB") cell.cache = 0;
        }
        return cell;
      }),
    };
  }

  function insertRow(ctx, at, templateRow) {
    const { model, sheetName } = ctx;
    // Shift existing rows and every same-sheet reference.
    for (const row of model.rows) {
      for (const cell of row.cells) {
        if (cell.formula != null) {
          if (cell.shared && !cell.shared.master) {
            // Child formulas are derived from the master; refresh after.
          } else {
            const next = rewriteFormulaRefs(cell.formula, makeInsertTransform(at, sheetName, row.r));
            if (next !== cell.formula) {
              cell.formula = next;
              cell.dirty = true;
            }
            if (cell.shared && cell.shared.ref) {
              const nr = shiftRangeText(cell.shared.ref, at);
              if (nr !== cell.shared.ref) {
                cell.shared.ref = nr;
                cell.dirty = true;
              }
            }
          }
        }
        if (cell.col === "AB" && cell.formula != null) {
          const bumped = cell.formula.replace(/ROW\(\)\s*>=\s*(\d+)/, (w, n) =>
            Number(n) >= at ? `ROW()>=${Number(n) + 1}` : w
          );
          if (bumped !== cell.formula) {
            cell.formula = bumped;
            cell.dirty = true;
          }
        }
      }
      if (row.r >= at) {
        row.r += 1;
        row.dirty = true;
        for (const cell of row.cells) {
          cell.row += 1;
          cell.ref = `${cell.col}${cell.row}`;
          cell.dirty = true;
        }
      }
    }
    const newRow = cloneRow(templateRow, at);
    const idx = model.rows.findIndex((r) => r.r > at);
    const insertAt = idx === -1 ? model.rows.length : idx;
    model.rows.splice(insertAt, 0, newRow);
    model.gaps.splice(insertAt, 0, "");
    // Re-derive shared children from their (possibly moved) masters.
    const masters = new Map();
    for (const row of model.rows) {
      for (const cell of row.cells) if (cell.shared && cell.shared.master) masters.set(cell.shared.si, cell);
    }
    for (const row of model.rows) {
      for (const cell of row.cells) {
        if (cell.shared && !cell.shared.master) {
          const master = masters.get(cell.shared.si);
          if (master) cell.formula = translateFormula(master.formula, cell.row - master.row, cell.colNum - master.colNum);
        }
      }
    }
    // Everything outside sheetData that names rows on this sheet.
    model.after = shiftSheetTail(model.after, at);
    model.before = model.before
      .replace(/(<dimension\b[^>]*\bref=")([^"]+)(")/, (w, a, ref, b) => a + shiftRangeText(ref, at) + b)
      .replace(/(<(?:selection|pane)\b[^>]*?\b(?:activeCell|sqref|topLeftCell)=")([^"]+)(")/g, (w, a, ref, b) => a + shiftRangeText(ref, at) + b);
    ctx.insertions.push(at);
    return newRow;
  }

  function shiftSheetTail(xml, at) {
    let out = xml.replace(/(\s(?:ref|sqref)=")([^"]+)(")/g, (w, a, ref, b) => a + shiftRangeText(ref, at) + b);
    out = out.replace(/(<brk\b[^>]*\bid=")(\d+)(")/g, (w, a, id, b) => a + (Number(id) >= at ? Number(id) + 1 : id) + b);
    out = out.replace(/(<cfRule\b[\s\S]*?<\/cfRule>)/g, (rule) =>
      rule.replace(/<formula>([\s\S]*?)<\/formula>/g, (w, f) => {
        const next = rewriteFormulaRefs(xmlUnescape(f), makeInsertTransform(at, null, -1));
        return `<formula>${xmlEscapeText(next)}</formula>`;
      })
    );
    return out;
  }

  function shiftWorkbookXml(xml, at, sheetName) {
    return xml.replace(/(<definedName\b([^>]*)>)([\s\S]*?)(<\/definedName>)/g, (w, open, attrs, body, close) => {
      const text = xmlUnescape(body);
      const next = text
        .split(",")
        .map((part) => {
          const range = /^(?:'((?:[^']|'')+)'|([A-Za-z_][A-Za-z0-9_. ]*))!(.*)$/.exec(part.trim());
          if (!range) return part;
          const name = range[1] != null ? range[1].replace(/''/g, "'") : range[2];
          if (name !== sheetName) return part;
          const prefix = part.slice(0, part.length - range[3].length);
          const refs = range[3];
          // Whole-row ranges like $1:$4 and cell ranges both shift.
          const shifted = /^\$?\d+:\$?\d+$/.test(refs)
            ? refs.replace(/(\$?)(\d+)/g, (m2, d, r) => `${d}${shiftRow(Number(r), at)}`)
            : shiftRangeText(refs, at);
          return prefix + shifted;
        })
        .join(",");
      return next === text ? w : `${open}${xmlEscapeText(next)}${close}`;
    });
  }

  function shiftCommentsXml(xml, at) {
    return xml.replace(/(<comment\b[^>]*\bref=")([^"]+)(")/g, (w, a, ref, b) => a + shiftRangeText(ref, at) + b);
  }

  function shiftVmlXml(xml, at) {
    // VML rows are 0-based: a 0-based row >= at-1 is 1-based >= at.
    let out = xml.replace(/(<x:Row>)(\d+)(<\/x:Row>)/g, (w, a, r, b) => a + (Number(r) >= at - 1 ? Number(r) + 1 : r) + b);
    out = out.replace(/(<x:Anchor>)([\s\S]*?)(<\/x:Anchor>)/g, (w, a, body, b) => {
      const parts = body.split(",");
      if (parts.length !== 8) return w;
      [2, 6].forEach((i) => {
        const n = Number(parts[i].trim());
        if (Number.isFinite(n) && n >= at - 1) parts[i] = parts[i].replace(/\d+/, String(n + 1));
      });
      return a + parts.join(",") + b;
    });
    return out;
  }

  function shiftDrawingXml(xml, at) {
    return xml.replace(/(<xdr:row>)(\d+)(<\/xdr:row>)/g, (w, a, r, b) => a + (Number(r) >= at - 1 ? Number(r) + 1 : r) + b);
  }

  // --- recompute cached values --------------------------------------------

  function recompute(ctx) {
    const { model, sst, holidaySet } = ctx;
    const byR = new Map(model.rows.map((r) => [r.r, r]));
    const valueAt = (row, col) => {
      const cell = rowCell(row, col);
      if (!cell) return null;
      if (cell.input !== undefined) return cell.input;
      if (cell.cache !== undefined) return cell.cache;
      return cellValue(cell, sst.list);
    };
    const row2 = byR.get(2);
    const start = valueAt(row2, "G");
    if (typeof start !== "number") return;
    const dayOf = (colNum) => start + (colNum - 7);

    // Pass 1: everything except the AB chain.
    for (const row of model.rows) {
      for (const cell of row.cells) {
        const kind = classifyFormula(cell);
        if (!kind) continue;
        if (kind.kind === "title") setCachedResult(cell, formatTitle(start));
        else if (kind.kind === "dateRow" || kind.kind === "dateHeader" || kind.kind === "sectionDate") {
          setCachedResult(cell, dayOf(cell.colNum));
        }
      }
    }
    for (const row of model.rows) {
      const fCell = rowCell(row, "F");
      const fKind = classifyFormula(fCell);
      const startV = valueAt(row, "E");
      const durV = valueAt(row, "D");
      if (fKind && fKind.kind === "finish") {
        const blank = startV == null || startV === "" || durV == null || durV === "";
        if (blank) setCachedResult(fCell, "");
        else if (typeof startV === "number" && typeof durV === "number") {
          setCachedResult(fCell, computeFinishSerial(startV, durV, holidaySet));
        }
      }
      const finishV = valueAt(row, "F");
      const status = valueAt(row, "B");
      for (const cell of row.cells) {
        const kind = classifyFormula(cell);
        if (!kind || kind.kind !== "bar") continue;
        if (fCell && fCell.formula != null && !fKind) continue; // unknown Finish: leave Excel to do it
        if (startV != null && startV !== "" && typeof startV !== "number") continue;
        setCachedResult(
          cell,
          barValue({
            status: typeof status === "string" ? status : "",
            startSerial: typeof startV === "number" ? startV : null,
            finishSerial: typeof finishV === "number" ? finishV : null,
            daySerial: dayOf(cell.colNum),
            holidays: holidaySet,
          })
        );
      }
    }
    // Pass 2: AB from the bottom up, then AC and the hidden flags.
    const rowsDesc = model.rows.slice().sort((a, b) => b.r - a.r);
    for (const row of rowsDesc) {
      const ab = rowCell(row, "AB");
      const kind = classifyFormula(ab);
      if (!kind || kind.kind !== "sectionCount") continue;
      let value = 0;
      if (row.r < kind.threshold) {
        const next = byR.get(row.r + 1);
        const nextG = next ? valueAt(next, "G") : null;
        if (typeof nextG !== "number") {
          const nextA = next ? valueAt(next, "A") : null;
          const nextAb = next ? valueAt(next, "AB") : null;
          value = (excelTrimEmpty(nextA) ? 0 : 1) + (typeof nextAb === "number" ? nextAb : 0);
        }
      }
      setCachedResult(ab, value);
    }
    const filterOn = hasShowFilter(model);
    for (const row of model.rows) {
      const ac = rowCell(row, "AC");
      const kind = classifyFormula(ac);
      if (!kind || (kind.kind !== "showHide" && kind.kind !== "showHideScan")) continue;
      const g = valueAt(row, "G");
      let value;
      if (typeof g !== "number") value = excelTrimEmpty(valueAt(row, "A")) ? "Hide" : "Show";
      else if (kind.kind === "showHide") value = (valueAt(row, "AB") || 0) > 0 ? "Show" : "Hide";
      else {
        // MATCH finds the next header within `span` rows (else `notFound`);
        // the header shows when any row before it has a name.
        let next = kind.notFound;
        for (let i = 1; i <= kind.span; i += 1) {
          const below = byR.get(row.r + i);
          if (below && typeof valueAt(below, "G") === "number") {
            next = i;
            break;
          }
        }
        let named = false;
        for (let i = 1; i < next && !named; i += 1) {
          const below = byR.get(row.r + i);
          if (below && !excelTrimEmpty(valueAt(below, "A"))) named = true;
        }
        value = next === 1 || !named ? "Hide" : "Show";
      }
      const before = cellValue(ac, sst.list);
      setCachedResult(ac, value);
      if (!filterOn) continue;
      // Only rows whose Show/Hide result changes get their hidden flag set,
      // so rows someone hid by hand stay as they were. Existing rows are only
      // ever un-hidden here; hiding a section is the user's choice (hideSections).
      if (row.inserted || before !== value) {
        const wantHidden = value === "Hide";
        if (wantHidden && !row.inserted) continue;
        if (isHiddenRow(row) !== wantHidden) {
          row.attrs = setAttr(row.attrs, "hidden", wantHidden ? "1" : null);
          row.dirty = true;
        }
      }
    }
  }

  function ensureCell(row, col) {
    let cell = rowCell(row, col);
    if (cell) return cell;
    const colNum = colToNumber(col);
    cell = {
      raw: "",
      attrs: ` r="${col}${row.r}"`,
      inner: null,
      ref: `${col}${row.r}`,
      col,
      colNum,
      row: row.r,
      type: null,
      dirty: true,
      formula: null,
      formulaAttrs: "",
      shared: null,
      cachedRaw: null,
    };
    const idx = row.cells.findIndex((c) => c.colNum > colNum);
    if (idx === -1) row.cells.push(cell);
    else row.cells.splice(idx, 0, cell);
    row.dirty = true;
    return cell;
  }

  function normalizeEditValue(col, value) {
    if (value == null) return null;
    if (col === "D") {
      if (value === "") return null;
      const n = Number(value);
      return Number.isFinite(n) ? n : String(value);
    }
    if (col === "E") {
      if (value === "") return null;
      if (typeof value === "number") return value;
      const serial = dateKeyToSerial(value);
      if (serial == null) throw new Error(`Start must be a date (got "${value}").`);
      return serial;
    }
    const text = stripControlChars(String(value));
    return text === "" ? null : text;
  }

  function applyRowValues(ctx, row, values) {
    for (const col of ["A", "B", "C", "D", "E"]) {
      if (!(col in values)) continue;
      const cell = ensureCell(row, col);
      setInputValue(cell, normalizeEditValue(col, values[col]), ctx.sst);
    }
  }

  /**
   * Builds the updated workbook.
   * edits = {
   *   windowStartSerial | windowStartDateKey,
   *   rows: { [rowNumber]: { B?, C?, D?, E? } }   // E as YYYY-MM-DD or serial
   *   newActivities: [{ headerRow, A, B?, C?, D?, E? }]  // in display order
   *   newSections: [{ name, activities: [{ A, B?, C?, D?, E? }] }]  // Zone Key names; added at the bottom
   *   hideSections: [headerRow]  // empty sections the user chose to hide
   * }
   * Returns { bytes (Uint8Array), fileName, report }.
   */
  async function buildUpdatedWorkbook(JSZip, bytes, edits = {}) {
    const book = await loadWorkbook(JSZip, bytes);
    const context = await readEditingContext(book);
    const model = context.model;
    const sst = makeSst(book);
    const ctx = {
      model,
      sst,
      sheetName: book.main.name,
      holidaySet: new Set(context.holidaySerials),
      zoneNames: context.zoneNames,
      insertions: [],
    };
    const report = { changedRows: [], insertedRows: [], filledRows: [], warnings: [] };

    const startSerial =
      edits.windowStartSerial != null ? edits.windowStartSerial : dateKeyToSerial(edits.windowStartDateKey);
    const row2 = model.rows.find((r) => r.r === 2);
    if (startSerial != null && row2) {
      if (isoWeekday(startSerial) !== 1) throw new Error("The window must start on a Monday (the weekday labels are fixed).");
      setInputValue(ensureCell(row2, "G"), startSerial, sst);
    }

    const byOrig = new Map(model.rows.map((r) => [r.origR, r]));
    const layout = analyseModel(model, sst.list, context.zoneNames);
    const activityRows = new Set(layout.activities.map((a) => a.rowNumber));
    for (const [key, values] of Object.entries(edits.rows || {})) {
      const r = Number(key);
      const row = byOrig.get(r);
      if (!row || !activityRows.has(r)) throw new Error(`Row ${r} is not an activity row.`);
      const allowed = {};
      for (const col of ["B", "C", "D", "E"]) if (col in values) allowed[col] = values[col];
      applyRowValues(ctx, row, allowed);
      report.changedRows.push(r);
    }

    // New activities: fill the section's blank rows after its last used row,
    // else insert a row at the end of the section.
    const headerObjs = new Map(layout.sections.map((s) => [s.headerRow, byOrig.get(s.headerRow)]));
    for (const activity of edits.newActivities || []) {
      const header = headerObjs.get(Number(activity.headerRow));
      if (!header) throw new Error(`Row ${activity.headerRow} is not a section header.`);
      const name = asTrimmedText(activity.A);
      if (!name) throw new Error("A new activity needs a name.");
      const current = analyseModel(model, sst.list, context.zoneNames);
      const section = current.sections.find((s) => s.headerRow === header.r);
      const lastUsed = section.activityRows.length ? Math.max(...section.activityRows) : header.r;
      const lastDataRow = findLastDataRow(model);
      const spare = section.spareRows.filter((r) => r > lastUsed).sort((a, b) => a - b);
      let target;
      if (spare.length) {
        target = model.rows.find((r) => r.r === spare[0]);
        report.filledRows.push(target.r);
      } else {
        const sectionEnd = section.rows.length ? Math.max(...section.rows) : header.r;
        const isLast = sectionEnd >= lastDataRow;
        const at = isLast ? lastDataRow : sectionEnd + 1;
        const templateR = at - 1;
        let templateRow = model.rows.find((r) => r.r === templateR);
        const standardFinish = (r) => Boolean(r && rowCell(r, "F") && rowCell(r, "F").formula != null && classifyFormula(rowCell(r, "F")));
        if (!standardFinish(templateRow)) {
          templateRow = model.rows
            .filter((r) => r.r < lastDataRow && r.r >= 5 && standardFinish(r))
            .sort((a, b) => Math.abs(a.r - templateR) - Math.abs(b.r - templateR))[0];
        }
        if (!templateRow) throw new Error("Could not find a row to copy formulas from.");
        const moved = isLast ? model.rows.find((r) => r.r === lastDataRow) : null;
        target = insertRow(ctx, at, templateRow);
        report.insertedRows.push(at);
        if (moved && section.activityRows.includes(lastDataRow)) {
          // The bottom-border row held an activity: keep the order by moving
          // its values up into the new row and writing the new one below.
          const keep = {};
          for (const col of ["A", "B", "C", "D", "E"]) keep[col] = cellValue(rowCell(moved, col), sst.list);
          applyRowValues(ctx, target, keep);
          target = moved;
        }
      }
      applyRowValues(ctx, target, {
        A: name,
        B: activity.B != null ? activity.B : "",
        C: activity.C != null ? activity.C : "",
        D: activity.D != null ? activity.D : "",
        E: activity.E != null ? activity.E : "",
      });
    }

    // New sections (Zone Key names only) go at the bottom of the sheet, each
    // with its activities. The bottom-border row stays the last row.
    report.newSections = [];
    for (const spec of edits.newSections || []) {
      const name = asTrimmedText(spec && spec.name);
      if (!context.zoneNames.includes(name)) {
        throw new Error(`"${name}" is not a zone name from the Zone Key sheet.`);
      }
      const current = analyseModel(model, sst.list, context.zoneNames);
      if (current.sections.some((sec) => sec.name.toLowerCase() === name.toLowerCase())) {
        throw new Error(`The schedule already has a "${name}" section.`);
      }
      const items = (spec.activities || []).filter((x) => asTrimmedText(x && x.A));
      if (!items.length) throw new Error(`The new section "${name}" needs at least one activity.`);
      const lastDataRow = findLastDataRow(model);
      const border = model.rows.find((r) => r.r === lastDataRow);
      const lastSection = current.sections[current.sections.length - 1];
      if (!border || !lastSection || lastSection.headerRow === lastDataRow) {
        throw new Error("Could not find the end of the schedule to add a section.");
      }
      const headerTemplate = model.rows.find((r) => r.r === lastSection.headerRow);
      let activityTemplate = model.rows.find((r) => r.r === lastDataRow - 1);
      if (!activityTemplate || !rowCell(activityTemplate, "F") || rowCell(activityTemplate, "F").formula == null) {
        activityTemplate = model.rows
          .filter((r) => r.r < lastDataRow && r.r >= 5 && rowCell(r, "F") && rowCell(r, "F").formula != null)
          .sort((x, y) => y.r - x.r)[0];
      }
      if (!activityTemplate) throw new Error("Could not find a row to copy formulas from.");
      // Remember what the border row holds; it stays in the section above.
      const keep = {};
      for (const col of ["A", "B", "C", "D", "E"]) keep[col] = cellValue(rowCell(border, col), sst.list);
      const keepHidden = isHiddenRow(border);
      // Insert 1 (header) + items.length rows at the border row; it moves down.
      const count = 1 + items.length;
      const inserted = [];
      for (let i = 0; i < count; i += 1) {
        inserted.push(insertRow(ctx, lastDataRow + i, activityTemplate));
      }
      // Top inserted row takes the border row's old values (and hidden state).
      const carried = inserted[0];
      applyRowValues(ctx, carried, keep);
      if (keepHidden) carried.attrs = setAttr(carried.attrs, "hidden", "1");
      // Second inserted row becomes the section header.
      const headerAt = inserted[1].r;
      const headerRow = cloneRow(headerTemplate, headerAt);
      model.rows.splice(model.rows.indexOf(inserted[1]), 1, headerRow);
      setInputValue(ensureCell(headerRow, "A"), name, sst);
      // Remaining inserted rows plus the border row hold the activities.
      const targets = inserted.slice(2).concat([border]);
      for (const col of ["A", "B", "C", "D", "E"]) {
        const c = rowCell(border, col);
        if (c) setInputValue(c, null, sst);
      }
      if (isHiddenRow(border)) {
        border.attrs = setAttr(border.attrs, "hidden", null);
        border.dirty = true;
      }
      items.forEach((item, i) => {
        applyRowValues(ctx, targets[i], {
          A: asTrimmedText(item.A),
          B: item.B != null ? item.B : "",
          C: item.C != null ? item.C : "",
          D: item.D != null ? item.D : "",
          E: item.E != null ? item.E : "",
        });
      });
      report.newSections.push({ name, headerRow: headerAt, activityRows: targets.map((r) => r.r) });
    }

    // "Hide empty section": only sections with no activities, only when asked.
    report.hiddenSections = [];
    if ((edits.hideSections || []).length) {
      const current = analyseModel(model, sst.list, context.zoneNames);
      for (const headerKey of edits.hideSections) {
        const origHeader = byOrig.get(Number(headerKey));
        const section = origHeader && current.sections.find((sec) => sec.headerRow === origHeader.r);
        if (!section) throw new Error(`Row ${headerKey} is not a section header.`);
        if (section.activityRows.length) throw new Error(`"${section.name}" has activities; only empty sections can be hidden.`);
        for (const r of [section.headerRow, ...section.rows]) {
          const row = model.rows.find((x) => x.r === r);
          if (row && !isHiddenRow(row)) {
            row.attrs = setAttr(row.attrs, "hidden", "1");
            row.dirty = true;
          }
        }
        report.hiddenSections.push(section.name);
      }
    }

    recompute(ctx);

    const anyChange = model.rows.some((r) => r.dirty || r.cells.some((c) => c.dirty));
    const outputs = {};
    if (anyChange) {
      outputs[book.main.path] = renderSheet(model, sst);
      const sstXml = book.sstPath ? renderSstXml(book.sstXml, sst) : null;
      if (sstXml != null && sstXml !== book.sstXml) outputs[book.sstPath] = sstXml;
      let workbookXml = book.workbookXml;
      if (ctx.insertions.length) {
        for (const at of ctx.insertions) workbookXml = shiftWorkbookXml(workbookXml, at, book.main.name);
        const sheetRels = readRels(await book.text(relsPathFor(book.main.path)), book.main.path);
        for (const rel of sheetRels) {
          if (!rel.path) continue;
          const xml = await book.text(rel.path);
          if (xml == null) continue;
          let next = xml;
          for (const at of ctx.insertions) {
            if (/\/comments$/.test(rel.type)) next = shiftCommentsXml(next, at);
            else if (/\/vmlDrawing$/.test(rel.type)) next = shiftVmlXml(next, at);
            else if (/\/drawing$/.test(rel.type)) next = shiftDrawingXml(next, at);
          }
          if (next !== xml) outputs[rel.path] = next;
        }
        // Formula cells moved: drop the calc chain so Excel rebuilds it.
        const chain = book.rels.find((r) => /\/calcChain$/.test(r.type));
        if (chain) {
          outputs[chain.path] = null;
          outputs[book.workbookRelsPath] = book.workbookRelsXml.replace(chain.raw, "");
          const ct = await book.text("[Content_Types].xml");
          if (ct) {
            outputs["[Content_Types].xml"] = ct.replace(
              new RegExp(`<Override\\b[^>]*PartName="/${chain.path.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}"[^>]*/>`),
              ""
            );
          }
        }
      }
      workbookXml = workbookXml.replace(/<calcPr\b([^>]*?)(\/?)>/, (w, attrs, slash) =>
        `<calcPr${setAttr(attrs, "fullCalcOnLoad", "1")}${slash}>`
      );
      if (workbookXml !== book.workbookXml) outputs[book.workbookPath] = workbookXml;
    }

    for (const [p, content] of Object.entries(outputs)) {
      if (content == null) book.zip.remove(p);
      else book.zip.file(p, content);
    }
    const out = await book.zip.generateAsync({
      type: "uint8array",
      compression: "DEFLATE",
      compressionOptions: { level: 6 },
      mimeType: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    });
    report.changedParts = Object.keys(outputs);
    report.warnings = layout.warnings;
    return {
      bytes: out,
      fileName: startSerial != null ? scheduleFileName(startSerial) : null,
      report,
    };
  }

  // ---------------------------------------------------------------------------
  // Card status helpers for the page
  // ---------------------------------------------------------------------------

  function isCompleteStatus(status) {
    // Same test as the workbook's bar formula ($B="complete"), so a tag never disagrees with the bars.
    return excelTextEqualsIgnoreCase(status, "complete");
  }

  /**
   * Tags for one activity in the new window.
   * Returns { tags: [...], needsAttention, finishSerial, bars }.
   */
  function describeActivity(activity, windowStartSerial, holidays) {
    const set = toHolidaySet(holidays);
    const windowEnd = windowStartSerial + 20;
    const start = activity.startSerial;
    const duration = activity.duration;
    const finish = activity.finishFormulaStandard === false ? activity.finishSerial : computeFinishSerial(start, duration, set);
    const tags = [];
    let needsAttention = false;
    if (isCompleteStatus(activity.status)) {
      tags.push("complete");
    } else if (start == null) {
      tags.push("no-dates");
      needsAttention = true;
    } else {
      if (duration == null) {
        tags.push("no-duration");
        needsAttention = true;
      }
      if (finish != null && finish < windowStartSerial) {
        tags.push("finished-before");
        needsAttention = true;
      } else if (start >= windowStartSerial && start <= windowEnd) {
        tags.push("starts-in-window");
      } else if (start < windowStartSerial) {
        tags.push("running");
      } else if (start > windowEnd) {
        tags.push("later");
      }
    }
    const bars = windowWorkdays(windowStartSerial, set).map((day) => ({
      ...day,
      value: barValue({
        status: activity.status,
        startSerial: start,
        finishSerial: finish,
        daySerial: day.serial,
        holidays: set,
      }),
    }));
    return { tags, needsAttention, finishSerial: finish, bars };
  }

  return {
    // shared helpers
    asTrimmedText,
    parseExcelDate,
    toDateKey,
    // dates
    serialToDateKey,
    dateKeyToSerial,
    isoWeekday,
    isWeekend,
    mondayOnOrBefore,
    workdayIntl,
    computeFinishSerial,
    barValue,
    formatTitle,
    formatWindowRange,
    formatShortDate,
    scheduleFileName,
    windowWorkdays,
    // refs/xml (exported for tests)
    colToNumber,
    numberToCol,
    rewriteFormulaRefs,
    translateFormula,
    readSharedStrings,
    parseSheet,
    classifyFormula,
    // workbook
    parseLookaheadForEditing,
    findMathesonHeaderRow,
    buildUpdatedWorkbook,
    describeActivity,
    isCompleteStatus,
    _internal: { makeInsertTransform, shiftVmlXml, shiftWorkbookXml },
  };
});
