const fs = require("fs");
const path = require("path");
const ExcelJS = require("exceljs");

// The cell and date helpers and the Matheson header check, in lookaheadWeeklyCore.js: a byte-identical copy of
// aigridline's functions/lookaheadWeeklyCore.js (its weekly-update page is aigridline-only). Keep the two in step.
const lookaheadWeeklyCore = require("./lookaheadWeeklyCore");
const { asTrimmedText, parseExcelDate, toDateKey, serialToDateKey, dateKeyToSerial, isWeekend, findMathesonHeaderRow } =
  lookaheadWeeklyCore;

/**
 * Read a lookahead workbook for the weekly-update editor: sections, activity rows
 * (row number, hidden flag, raw A–F values), the ActionByList, Zone Key names and Holidays.
 * Separate from parseLookaheadWorksheet, which the SMS reports use.
 */
async function parseLookaheadForEditing(buffer) {
  const JSZip = require("jszip");
  return lookaheadWeeklyCore.parseLookaheadForEditing(JSZip, buffer);
}

function normalizeDateRange(startDateKey, endDateKey, fallbackStart, fallbackEnd) {
  const start = startDateKey || fallbackStart || null;
  const end = endDateKey || fallbackEnd || null;
  if (!start || !end) return { startDateKey: start, endDateKey: end };
  return start <= end
    ? { startDateKey: start, endDateKey: end }
    : { startDateKey: end, endDateKey: start };
}

function valueLooksComplete(raw) {
  return asTrimmedText(raw).toLowerCase() === "complete";
}

function extractCellResult(cellValue) {
  if (cellValue == null) return "";
  if (typeof cellValue === "object" && cellValue.result != null) {
    return asTrimmedText(cellValue.result);
  }
  return asTrimmedText(cellValue);
}

function inferDateColumns(worksheet) {
  const out = [];
  const headerRow = worksheet.getRow(3);
  for (let col = 7; col <= worksheet.columnCount; col += 1) {
    const dateKey = toDateKey(headerRow.getCell(col).value);
    if (!dateKey) continue;
    out.push({
      columnNumber: col,
      dateKey,
      weekdayLabel: asTrimmedText(worksheet.getRow(1).getCell(col).value),
      shortLabel: asTrimmedText(worksheet.getRow(4).getCell(col).value),
    });
  }
  return out;
}

function rowIsSectionHeading({ activity, actionBy, durationText, startDate, finishDate }) {
  return Boolean(activity) && !actionBy && !durationText && !startDate && !finishDate;
}

function rowIsTemplateHeader({ activity, actionBy, durationText, startDate, finishDate }) {
  const activityLower = String(activity || "").trim().toLowerCase();
  const actionLower = String(actionBy || "").trim().toLowerCase();
  const durationLower = String(durationText || "").trim().toLowerCase();
  if (activityLower !== "activities") return false;
  if (actionLower === "action by") return true;
  if (durationLower === "duration") return true;
  return !startDate && !finishDate;
}

function overlapsWindow(taskStart, taskFinish, startDateKey, endDateKey) {
  if (!startDateKey || !endDateKey) return true;
  const start = taskStart || "";
  const finish = taskFinish || taskStart || "";
  if (!start && !finish) return false;
  const effectiveStart = start || finish;
  const effectiveFinish = finish || start;
  return effectiveStart <= endDateKey && effectiveFinish >= startDateKey;
}

function buildScheduledDates(row, dateColumns, startDateKey, endDateKey) {
  const out = [];
  for (const col of dateColumns) {
    if (startDateKey && col.dateKey < startDateKey) continue;
    if (endDateKey && col.dateKey > endDateKey) continue;
    const marker = extractCellResult(row.getCell(col.columnNumber).value);
    if (!marker) continue;
    out.push({
      dateKey: col.dateKey,
      marker,
      weekdayLabel: col.weekdayLabel,
      shortLabel: col.shortLabel,
    });
  }
  return out;
}

// ---------------------------------------------------------------------------
// Matheson-branded "3 Week Look Ahead Schedule" layout
//   Row 4 title "3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027",
//   row 5 project line with the no-work days, a header row (Zone, Activity, Action By,
//   Start, Finish, Work days, Status, Notes) followed by day columns, and a row of day
//   labels ("M  14"). Section rows have the zone in A and B-H empty; activity rows
//   repeat the zone in A. "P" in a day column marks a pour, ">" work past the window.
// ---------------------------------------------------------------------------

const MONTH_INDEX = {
  jan: 0, feb: 1, mar: 2, apr: 3, may: 4, jun: 5, jul: 6, aug: 7, sep: 8, sept: 8, oct: 9, nov: 10, dec: 11,
};

const MATHESON_HEADERS = {
  zone: ["zone"],
  activity: ["activity", "activities"],
  actionBy: ["actionby"],
  start: ["start"],
  finish: ["finish"],
  workDays: ["workdays", "days", "duration"],
  status: ["status"],
  notes: ["notes", "note", "comments"],
};
const MATHESON_DEFAULT_COLUMNS = {
  zone: 1, activity: 2, actionBy: 3, start: 4, finish: 5, workDays: 6, status: 7, notes: 8,
};
// A day-column mark for work that runs past the look-ahead window.
const PAST_WINDOW_MARK = /^[>›»→]+$/;

function monthIndex(name) {
  const key = String(name || "").toLowerCase().replace(/\./g, "");
  return MONTH_INDEX[key] ?? MONTH_INDEX[key.slice(0, 3)] ?? null;
}

function ymdKey(year, month, day) {
  const d = new Date(Date.UTC(year, month, day));
  if (d.getUTCMonth() !== month || d.getUTCDate() !== day) return null;
  return d.toISOString().slice(0, 10);
}

function addDays(dateKey, days) {
  return serialToDateKey(dateKeyToSerial(dateKey) + days);
}

/** Start/Finish cells: Excel serials (numbers) or ExcelJS dates. */
function cellDateKey(value) {
  if (value == null || value === "") return null;
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? null : value.toISOString().slice(0, 10);
  if (typeof value === "number") return value > 20000 && value < 80000 ? serialToDateKey(value) : null;
  if (typeof value === "object" && value.result != null) return cellDateKey(value.result);
  const text = asTrimmedText(value);
  if (/^\d{4}-\d{2}-\d{2}/.test(text)) return text.slice(0, 10);
  if (/^\d{5}(\.\d+)?$/.test(text)) return cellDateKey(Number(text));
  return null;
}

function cellNumber(value) {
  if (typeof value === "number") return value;
  if (value && typeof value === "object" && typeof value.result === "number") return value.result;
  const text = asTrimmedText(value);
  return /^-?\d+(\.\d+)?$/.test(text) ? Number(text) : null;
}

/** "Dec 14, 2026 to Jan 3, 2027" (start year optional) anywhere in the text. */
function parseTitleRange(text) {
  const m =
    /([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s*(\d{4})?\s*(?:to|through|thru|–|—|-)\s*([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s*(\d{4})/i.exec(
      String(text || "")
    );
  if (!m) return null;
  const m1 = monthIndex(m[1]);
  const m2 = monthIndex(m[4]);
  if (m1 == null || m2 == null) return null;
  const endYear = Number(m[6]);
  const startYear = m[3] ? Number(m[3]) : m1 > m2 ? endYear - 1 : endYear;
  const startDateKey = ymdKey(startYear, m1, Number(m[2]));
  const endDateKey = ymdKey(endYear, m2, Number(m[5]));
  return startDateKey && endDateKey ? { startDateKey, endDateKey } : null;
}

/** "Dec 25, Dec 28, Jan 1" after "no-work" / "holiday" / "shutdown", with years from the window. */
function parseNoWorkDays(text, window) {
  const source = String(text || "");
  const at = source.search(/no[\s-]*work|holiday|shut\s*down/i);
  if (at < 0 || !window.startDateKey) return [];
  const out = [];
  const re = /([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?(?:,?\s*(\d{4}))?/g;
  re.lastIndex = at;
  let m;
  const startYear = Number(window.startDateKey.slice(0, 4));
  const lo = addDays(window.startDateKey, -31);
  const hi = addDays(window.endDateKey || window.startDateKey, 31);
  while ((m = re.exec(source))) {
    const month = monthIndex(m[1]);
    if (month == null) continue;
    const years = m[3] ? [Number(m[3])] : [startYear, startYear + 1];
    const key = years.map((y) => ymdKey(y, month, Number(m[2]))).find((k) => k && k >= lo && k <= hi);
    if (key && !out.includes(key)) out.push(key);
  }
  return out.sort();
}

function findMathesonColumns(headerRow, columnCount) {
  const found = {};
  for (let col = 1; col <= columnCount; col += 1) {
    const key = asTrimmedText(headerRow.getCell(col).value).toLowerCase().replace(/[^a-z]/g, "");
    if (!key) continue;
    for (const [field, names] of Object.entries(MATHESON_HEADERS)) {
      if (found[field] == null && names.includes(key)) found[field] = col;
    }
  }
  return { ...MATHESON_DEFAULT_COLUMNS, ...found };
}

/**
 * Day columns sit to the right of the named columns. Their label row holds real dates or
 * text like "M  14"; text labels are dated by walking forward from the window start to the
 * next matching day of the month, so 7-day and weekday-only grids both work.
 */
function inferMathesonDateColumns(worksheet, labelRowNumber, firstCol, windowStartKey) {
  const labelRow = worksheet.getRow(labelRowNumber);
  const out = [];
  let cursor = windowStartKey;
  for (let col = firstCol; col <= worksheet.columnCount; col += 1) {
    const raw = labelRow.getCell(col).value;
    const label = asTrimmedText(raw);
    let dateKey = raw instanceof Date || typeof raw === "number" ? cellDateKey(raw) : null;
    let weekdayLabel = "";
    if (!dateKey) {
      const m = /^([A-Za-z]{1,3})\.?\s*(\d{1,2})$/.exec(label);
      if (!m || !cursor) continue;
      weekdayLabel = m[1];
      const day = Number(m[2]);
      let probe = cursor;
      for (let i = 0; i < 31 && Number(probe.slice(8, 10)) !== day; i += 1) probe = addDays(probe, 1);
      if (Number(probe.slice(8, 10)) !== day) continue;
      dateKey = probe;
    }
    cursor = addDays(dateKey, 1);
    out.push({ columnNumber: col, dateKey, weekdayLabel, shortLabel: label });
  }
  return out;
}

function isWorkDay(dateKey, noWorkSet) {
  return !isWeekend(dateKeyToSerial(dateKey)) && !noWorkSet.has(dateKey);
}

function parseMathesonWorksheet(worksheet, headerRowNumber, options = {}) {
  const headerRow = worksheet.getRow(headerRowNumber);
  const columns = findMathesonColumns(headerRow, worksheet.columnCount);
  const topText = [];
  for (let r = 1; r < headerRowNumber; r += 1) {
    const row = worksheet.getRow(r);
    const parts = [];
    for (let c = 1; c <= worksheet.columnCount; c += 1) {
      const text = asTrimmedText(row.getCell(c).value);
      if (text) parts.push(text);
    }
    topText.push(parts.join(" "));
  }
  const title = topText.find((line) => /look\s*-?\s*ahead/i.test(line)) || "";
  const titleRange = topText.map(parseTitleRange).find(Boolean) || null;

  const labelRowNumber = headerRowNumber + 1;
  const firstDayCol = Math.max(...Object.values(columns)) + 1;
  const anchor = titleRange ? titleRange.startDateKey : options.startDateKey || null;
  if (!anchor) {
    throw new Error(
      "Could not find the schedule dates in this Matheson look-ahead (expected a title like " +
        '"3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027").'
    );
  }
  const dateColumns = inferMathesonDateColumns(worksheet, labelRowNumber, firstDayCol, anchor);
  const window = normalizeDateRange(
    options.startDateKey || null,
    options.endDateKey || null,
    titleRange ? titleRange.startDateKey : dateColumns[0] ? dateColumns[0].dateKey : null,
    titleRange ? titleRange.endDateKey : dateColumns.length ? dateColumns[dateColumns.length - 1].dateKey : null
  );
  const scheduleWindow = titleRange || window;
  const noWorkDateKeys = topText.map((line) => parseNoWorkDays(line, scheduleWindow)).find((d) => d.length) || [];
  const noWorkSet = new Set(noWorkDateKeys);
  const includeHidden = options.includeHidden !== false;
  const includeCompleted = options.includeCompleted === true;

  const tasks = [];
  let currentSection = "";
  for (let rowNumber = labelRowNumber + 1; rowNumber <= worksheet.rowCount; rowNumber += 1) {
    const row = worksheet.getRow(rowNumber);
    const get = (field) => row.getCell(columns[field]).value;
    const zone = asTrimmedText(get("zone"));
    const activity = asTrimmedText(get("activity"));
    const actionBy = asTrimmedText(get("actionBy"));
    const startRaw = get("start");
    const finishRaw = get("finish");
    const workDaysRaw = get("workDays");
    const status = asTrimmedText(get("status"));
    const notes = asTrimmedText(get("notes"));
    const restEmpty =
      !activity && !actionBy && !asTrimmedText(startRaw) && !asTrimmedText(finishRaw) &&
      !asTrimmedText(workDaysRaw) && !status && !notes;

    if (zone && restEmpty) {
      currentSection = zone;
      continue;
    }
    if (!activity) continue;
    if (!includeHidden && row.hidden) continue;

    const statusLower = status.toLowerCase();
    const completed = /^(complete|completed|done)$/.test(statusLower);
    if (!includeCompleted && completed) continue;

    let startDate = cellDateKey(startRaw);
    let finishDate = cellDateKey(finishRaw);
    if (startDate && finishDate && finishDate < startDate) [startDate, finishDate] = [finishDate, startDate];
    const workDays = cellNumber(workDaysRaw);

    const scheduledDates = [];
    const pourDateKeys = [];
    const windowColumns = dateColumns
      .filter((col) => !(window.startDateKey && col.dateKey < window.startDateKey))
      .filter((col) => !(window.endDateKey && col.dateKey > window.endDateKey))
      .map((col) => ({ col, cellText: extractCellResult(row.getCell(col.columnNumber).value) }));
    // ">" (the real Matheson file uses "›") marks work running past the window. It is a mark, not a work day:
    // the real file puts it in the last day column, a Sunday. A row with a Start but no Finish that runs past
    // the window takes the window's end as its finish.
    const runsPastWindow = windowColumns.some(({ cellText }) => PAST_WINDOW_MARK.test(cellText));
    const spanEnd = finishDate || (runsPastWindow && startDate ? window.endDateKey || startDate : startDate);
    for (const { col, cellText } of windowColumns) {
      if (/^p$/i.test(cellText)) pourDateKeys.push(col.dateKey);
      const inSpan =
        startDate && col.dateKey >= startDate && col.dateKey <= spanEnd &&
        isWorkDay(col.dateKey, noWorkSet);
      if (PAST_WINDOW_MARK.test(cellText) && !inSpan) continue;
      if (!cellText && !inSpan) continue;
      const marker = cellText || (col.dateKey === spanEnd ? "n" : "l");
      scheduledDates.push({
        dateKey: col.dateKey,
        marker,
        weekdayLabel: col.weekdayLabel,
        shortLabel: col.shortLabel,
      });
    }

    // Rows without dates (On hold, some Ongoing) are still on the issued look-ahead, so keep them.
    const undated = !startDate && !finishDate;
    const intersectsWindow =
      undated || scheduledDates.length > 0 ||
      overlapsWindow(startDate, finishDate, window.startDateKey, window.endDateKey);
    if (!intersectsWindow) continue;

    tasks.push({
      rowNumber,
      section: zone || currentSection || null,
      activity,
      actionBy: actionBy || null,
      durationDays: workDays,
      durationText: asTrimmedText(workDaysRaw) || null,
      startDate,
      finishDate,
      hidden: row.hidden === true,
      completed,
      status: status || null,
      onHold: /on\s*hold/.test(statusLower),
      notes: notes || null,
      pourDateKeys,
      runsPastWindow,
      scheduledDates,
      scheduledDateKeys: scheduledDates.map((item) => item.dateKey),
    });
  }

  return {
    worksheetName: worksheet.name,
    layout: "matheson",
    title: title || null,
    window,
    noWorkDateKeys,
    dateColumns,
    taskCount: tasks.length,
    tasks,
  };
}

function detectMathesonWorksheet(worksheet) {
  return findMathesonHeaderRow((r, c) => worksheet.getRow(r).getCell(c).value);
}

function parseLookaheadWorksheet(worksheet, options = {}) {
  const mathesonHeaderRow = detectMathesonWorksheet(worksheet);
  if (mathesonHeaderRow) return parseMathesonWorksheet(worksheet, mathesonHeaderRow, options);
  const dateColumns = inferDateColumns(worksheet);
  const window = normalizeDateRange(
    options.startDateKey || null,
    options.endDateKey || null,
    dateColumns[0] ? dateColumns[0].dateKey : null,
    dateColumns.length ? dateColumns[dateColumns.length - 1].dateKey : null
  );
  const includeHidden = options.includeHidden !== false;
  const includeCompleted = options.includeCompleted === true;
  const tasks = [];
  let currentSection = "";

  for (let rowNumber = 5; rowNumber <= worksheet.rowCount; rowNumber += 1) {
    const row = worksheet.getRow(rowNumber);
    const activity = asTrimmedText(row.getCell(1).value);
    const completionFlag = asTrimmedText(row.getCell(2).value);
    const actionBy = asTrimmedText(row.getCell(3).value);
    const durationText = asTrimmedText(row.getCell(4).value);
    const startDate = toDateKey(row.getCell(5).value);
    const finishDate = toDateKey(row.getCell(6).value);

    if (!activity) continue;
    if (rowIsTemplateHeader({ activity, actionBy, durationText, startDate, finishDate })) {
      continue;
    }

    if (rowIsSectionHeading({ activity, actionBy, durationText, startDate, finishDate })) {
      currentSection = activity;
      continue;
    }

    if (!includeHidden && row.hidden) continue;
    if (!includeCompleted && valueLooksComplete(completionFlag)) continue;

    const scheduledDates = buildScheduledDates(
      row,
      dateColumns,
      window.startDateKey,
      window.endDateKey
    );
    const intersectsWindow =
      scheduledDates.length > 0 ||
      overlapsWindow(startDate, finishDate, window.startDateKey, window.endDateKey);

    if (!intersectsWindow) continue;

    tasks.push({
      rowNumber,
      section: currentSection || null,
      activity,
      actionBy: actionBy || null,
      durationDays: durationText ? Number(durationText) || null : null,
      durationText: durationText || null,
      startDate,
      finishDate,
      hidden: row.hidden === true,
      completed: valueLooksComplete(completionFlag),
      scheduledDates,
      scheduledDateKeys: scheduledDates.map((item) => item.dateKey),
    });
  }

  return {
    worksheetName: worksheet.name,
    window,
    dateColumns,
    taskCount: tasks.length,
    tasks,
  };
}

// The workbook without its drawings (pictures, shapes). ExcelJS 4.4 stops with "Cannot read properties of
// undefined (reading 'anchors')" on a drawing it can't read, such as one written without the usual xdr:
// prefix (the logo on the real Matheson look-ahead). Comment boxes (vmlDrawing) are kept.
async function workbookWithoutDrawings(buffer) {
  const JSZip = require("jszip");
  const zip = await JSZip.loadAsync(buffer);
  for (const name of Object.keys(zip.files)) {
    if (/^xl\/drawings\/(_rels\/)?drawing\d+\.xml(\.rels)?$/.test(name)) zip.remove(name);
  }
  for (const name of Object.keys(zip.files)) {
    if (/^xl\/worksheets\/[^/]+\.xml$/.test(name)) {
      const xml = await zip.file(name).async("string");
      zip.file(name, xml.replace(/<(\w+:)?drawing\b[^>]*\/>/g, ""));
    } else if (/^xl\/worksheets\/_rels\/[^/]+\.rels$/.test(name)) {
      const xml = await zip.file(name).async("string");
      zip.file(name, xml.replace(/<Relationship\b[^>]*\/relationships\/drawing"[^>]*\/>/g, ""));
    }
  }
  return zip.generateAsync({ type: "nodebuffer" });
}

// Loads the .xlsx bytes. If ExcelJS can't read the file as it is, tries once more without its drawings,
// which the look-ahead never needs; if that fails too, the first error is the one reported.
async function loadLookaheadWorkbook(buffer) {
  const workbook = new ExcelJS.Workbook();
  try {
    await workbook.xlsx.load(buffer);
    return workbook;
  } catch (err) {
    let retry;
    try {
      retry = new ExcelJS.Workbook();
      await retry.xlsx.load(await workbookWithoutDrawings(buffer));
    } catch {
      throw err;
    }
    return retry;
  }
}

async function parseLookaheadWorkbookFile(filePath, options = {}) {
  const resolvedPath = path.resolve(filePath);
  const workbook = await loadLookaheadWorkbook(await fs.promises.readFile(resolvedPath));
  return parseLookaheadWorkbook(workbook, {
    sourcePath: resolvedPath,
    fileName: path.basename(resolvedPath),
    ...options,
  });
}

function parseLookaheadWorkbook(workbook, options = {}) {
  const worksheetName = options.worksheetName || "3 Weeks Look Ahead Schedule";
  const worksheet =
    workbook.getWorksheet(worksheetName) ||
    workbook.worksheets.find((ws) => detectMathesonWorksheet(ws)) ||
    workbook.worksheets[0];
  if (!worksheet) {
    throw new Error(`No worksheet found in workbook`);
  }
  const parsed = parseLookaheadWorksheet(worksheet, options);
  return {
    sourcePath: options.sourcePath || "",
    fileName: options.fileName || "",
    ...parsed,
  };
}

async function parseLookaheadWorkbookBuffer(buffer, options = {}) {
  const workbook = await loadLookaheadWorkbook(buffer);
  return parseLookaheadWorkbook(workbook, options);
}

function formatTaskSummary(parsed) {
  const lines = [];
  lines.push(`Source: ${parsed.fileName || parsed.sourcePath || parsed.worksheetName}`);
  lines.push(
    `Window: ${parsed.window.startDateKey || "?"} to ${parsed.window.endDateKey || "?"}`
  );
  lines.push(`Tasks: ${parsed.taskCount}`);
  let previousSection = null;
  for (const task of parsed.tasks) {
    const section = task.section || "Uncategorized";
    if (section !== previousSection) {
      lines.push("");
      lines.push(section);
      previousSection = section;
    }
    const who = task.actionBy ? ` | ${task.actionBy}` : "";
    const span =
      task.startDate || task.finishDate
        ? ` | ${task.startDate || "?"} -> ${task.finishDate || task.startDate || "?"}`
        : "";
    const days = task.scheduledDateKeys.length ? ` | ${task.scheduledDateKeys.join(", ")}` : "";
    lines.push(`- ${task.activity}${who}${span}${days}`);
  }
  return lines.join("\n");
}

function formatDayLabel(dateKey) {
  const date =
    typeof dateKey === "string" && /^\d{4}-\d{2}-\d{2}$/.test(dateKey)
      ? new Date(`${dateKey}T12:00:00Z`)
      : parseExcelDate(dateKey);
  if (!date) return dateKey || "";
  return new Intl.DateTimeFormat("en-US", {
    weekday: "short",
    month: "short",
    day: "numeric",
  }).format(date);
}

function formatWeekLabel(startDateKey, endDateKey) {
  const start =
    typeof startDateKey === "string" && /^\d{4}-\d{2}-\d{2}$/.test(startDateKey)
      ? new Date(`${startDateKey}T12:00:00Z`)
      : parseExcelDate(startDateKey);
  const end =
    typeof endDateKey === "string" && /^\d{4}-\d{2}-\d{2}$/.test(endDateKey)
      ? new Date(`${endDateKey}T12:00:00Z`)
      : parseExcelDate(endDateKey);
  if (!start || !end) return `${startDateKey || "?"}–${endDateKey || "?"}`;
  const startMonth = new Intl.DateTimeFormat("en-US", {
    month: "short",
  }).format(start);
  const endMonth = new Intl.DateTimeFormat("en-US", {
    month: "short",
  }).format(end);
  const startDay = new Intl.DateTimeFormat("en-US", {
    day: "numeric",
  }).format(start);
  const endDay = new Intl.DateTimeFormat("en-US", {
    day: "numeric",
  }).format(end);
  return startMonth === endMonth
    ? `${startMonth} ${startDay}–${endDay}`
    : `${startMonth} ${startDay}–${endMonth} ${endDay}`;
}

function compressScheduledDates(task) {
  const dates = Array.isArray(task.scheduledDateKeys) ? task.scheduledDateKeys : [];
  if (!dates.length) return "";
  if (dates.length === 1) return `[${formatDayLabel(dates[0])}]`;
  const start = dates[0];
  const end = dates[dates.length - 1];
  const consecutive = dates.every((dateKey, index) => {
    if (index === 0) return true;
    const prev = parseExcelDate(dates[index - 1]);
    const current = parseExcelDate(dateKey);
    if (!prev || !current) return false;
    const deltaDays = Math.round((current.getTime() - prev.getTime()) / 86400000);
    return deltaDays === 1;
  });
  if (consecutive) {
    return `[${formatDayLabel(start)}–${formatDayLabel(end)}]`;
  }
  if (dates.length === 2) {
    return `[${formatDayLabel(start)} & ${formatDayLabel(end)}]`;
  }
  return `[starts ${formatDayLabel(start)}]`;
}

function normalizeActivityLabel(text) {
  const raw = String(text || "").trim();
  if (!raw) return "";
  return raw.charAt(0).toUpperCase() + raw.slice(1);
}

function taskMatches(task, pattern) {
  const haystack = `${task.section || ""} ${task.activity || ""} ${task.actionBy || ""}`.toLowerCase();
  return pattern.test(haystack);
}

function buildCoordinationNotes(tasks, window) {
  const notes = [];
  const steelErection = tasks.find((task) => taskMatches(task, /\berecting steel\b/));
  if (steelErection) {
    notes.push(
      `Steel erection begins ${compressScheduledDates(steelErection).replace(/^\[|\]$/g, "")} — coordinate crane and concurrent work fronts.`
    );
  }
  const fridayPour = tasks.find((task) =>
    /\bpour concrete\b/i.test(task.activity || "") &&
    Array.isArray(task.scheduledDateKeys) &&
    task.scheduledDateKeys.includes("2026-04-24")
  );
  if (fridayPour) {
    notes.push(
      `FW & Piers pour on ${formatDayLabel("2026-04-24")} is the critical path sequence: forms, rebar, close, then pour.`
    );
  }
  const srwpCount = tasks.filter((task) => String(task.actionBy || "").toUpperCase() === "SRWP").length;
  if (srwpCount) {
    notes.push(
      `SRWP has ${srwpCount} waterproofing task${srwpCount === 1 ? "" : "s"} early in the week; backfills depend on those completions.`
    );
  }
  const coreydaleCount = tasks.filter((task) => String(task.actionBy || "").toLowerCase() === "coreydale").length;
  if (coreydaleCount) {
    notes.push(
      `Coreydale is split across excavation and backfill fronts through ${formatDayLabel(window.endDateKey)}.`
    );
  }
  return notes;
}

function formatCrewscopeStyleSummary(parsed, options = {}) {
  const companyName = options.companyName || "Matheson";
  const projectName = options.projectName || "Docksteader Paramedic Station";
  const weekLabel = formatWeekLabel(parsed.window.startDateKey, parsed.window.endDateKey);
  const taskCount = parsed.taskCount || 0;
  const uniqueDays = new Set();
  for (const task of parsed.tasks || []) {
    for (const dateKey of task.scheduledDateKeys || []) {
      uniqueDays.add(dateKey);
    }
  }
  const grouped = new Map();
  const tradeCounts = new Map();
  for (const task of parsed.tasks || []) {
    const section = task.section || "General";
    if (!grouped.has(section)) grouped.set(section, []);
    grouped.get(section).push(task);
    const trade = task.actionBy || companyName;
    tradeCounts.set(trade, (tradeCounts.get(trade) || 0) + 1);
  }

  const criticalTasks = (parsed.tasks || []).filter(
    (task) => /\bpour concrete\b/i.test(task.activity || "") || (task.pourDateKeys || []).length > 0
  );
  const coordinationNotes = buildCoordinationNotes(parsed.tasks || [], parsed.window);

  const lines = [];
  lines.push(`Progress Update: Week of ${weekLabel}`);
  lines.push("");
  lines.push("Check-in:");
  lines.push("");
  lines.push(`Company\t${companyName}`);
  lines.push(`Project\t${projectName}`);
  lines.push(`Activity\tWeek of ${weekLabel}`);
  lines.push(`Progress\t0 / ${taskCount} Tasks (0%)`);
  lines.push(`Days\t0 / ${uniqueDays.size} days (0%)`);
  lines.push("Status\tOn Track");
  lines.push("Note\tHere is next week's plan.");
  lines.push("");
  if (criticalTasks.length) {
    lines.push("CRITICAL PATH");
    for (const task of criticalTasks) {
      const pourDays = task.pourDateKeys || [];
      const when = pourDays.length
        ? `[Pour ${pourDays.map(formatDayLabel).join(" & ")}]`
        : compressScheduledDates(task);
      lines.push(`${when} ${normalizeActivityLabel(task.activity)}${task.section ? ` – ${task.section}` : ""}`);
    }
    lines.push("");
  }
  lines.push("BY LOCATION & TRADE");
  lines.push("");
  for (const [section, tasks] of grouped.entries()) {
    lines.push(`${section}:`);
    for (const task of tasks) {
      const trade = task.actionBy ? ` (${task.actionBy})` : "";
      const status = task.status && !/^planned$/i.test(task.status) ? ` – ${task.status}` : "";
      lines.push(`- ${normalizeActivityLabel(task.activity)} ${compressScheduledDates(task)}${trade}${status}`.replace(/\s+/g, " ").trim());
    }
  }
  lines.push("");
  lines.push(`WEEK GOAL: ${taskCount} TASKS`);
  for (const [trade, count] of Array.from(tradeCounts.entries()).sort((a, b) => a[0].localeCompare(b[0]))) {
    lines.push(`- ${count} ${trade} task${count === 1 ? "" : "s"}`);
  }
  if (coordinationNotes.length) {
    lines.push("");
    lines.push("COORDINATION NOTES:");
    for (const note of coordinationNotes) {
      lines.push(`- ${note}`);
    }
  }
  return lines.join("\n");
}

function parseCliArgs(argv) {
  const out = {
    filePath: "",
    format: "text",
    includeHidden: true,
    includeCompleted: false,
    startDateKey: "",
    endDateKey: "",
    companyName: "",
    projectName: "",
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (!arg) continue;
    if (!out.filePath && !arg.startsWith("--")) {
      out.filePath = arg;
      continue;
    }
    if (arg === "--json") {
      out.format = "json";
      continue;
    }
    if (arg === "--crewscope") {
      out.format = "crewscope";
      continue;
    }
    if (arg === "--visible-only") {
      out.includeHidden = false;
      continue;
    }
    if (arg === "--include-completed") {
      out.includeCompleted = true;
      continue;
    }
    if (arg === "--start" && argv[i + 1]) {
      out.startDateKey = argv[i + 1];
      i += 1;
      continue;
    }
    if (arg === "--end" && argv[i + 1]) {
      out.endDateKey = argv[i + 1];
      i += 1;
      continue;
    }
    if (arg === "--company" && argv[i + 1]) {
      out.companyName = argv[i + 1];
      i += 1;
      continue;
    }
    if (arg === "--project" && argv[i + 1]) {
      out.projectName = argv[i + 1];
      i += 1;
      continue;
    }
  }
  return out;
}

async function runCli(argv, io = process) {
  const args = parseCliArgs(argv);
  if (!args.filePath) {
    io.stderr.write(
      "Usage: node extractLookaheadSchedule.js <xlsx-file> [--json|--crewscope] [--visible-only] [--include-completed] [--start YYYY-MM-DD] [--end YYYY-MM-DD] [--company NAME] [--project NAME]\n"
    );
    return 1;
  }
  if (!fs.existsSync(args.filePath)) {
    io.stderr.write(`File not found: ${args.filePath}\n`);
    return 1;
  }
  const parsed = await parseLookaheadWorkbookFile(args.filePath, args);
  if (args.format === "json") {
    io.stdout.write(`${JSON.stringify(parsed, null, 2)}\n`);
  } else if (args.format === "crewscope") {
    io.stdout.write(`${formatCrewscopeStyleSummary(parsed, args)}\n`);
  } else {
    io.stdout.write(`${formatTaskSummary(parsed)}\n`);
  }
  return 0;
}

module.exports = {
  asTrimmedText,
  parseExcelDate,
  toDateKey,
  inferDateColumns,
  parseLookaheadWorksheet,
  parseTitleRange,
  parseNoWorkDays,
  parseLookaheadWorkbookFile,
  parseLookaheadWorkbookBuffer,
  parseLookaheadForEditing,
  formatTaskSummary,
  formatCrewscopeStyleSummary,
  parseCliArgs,
  runCli,
};
