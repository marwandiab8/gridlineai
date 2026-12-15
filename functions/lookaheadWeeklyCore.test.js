const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("fs");
const path = require("path");
const { execFileSync, spawnSync } = require("child_process");
const JSZip = require("jszip");

const core = require("./lookaheadWeeklyCore");
const { parseLookaheadForEditing, parseLookaheadWorkbookBuffer } = require("./lookaheadSchedule");

const FIXTURES = path.join(__dirname, "testdata", "lookahead");
const OCT_01 = fs.readFileSync(path.join(FIXTURES, "october-05-2026-01.xlsx"));
const OCT_003 = fs.readFileSync(path.join(FIXTURES, "october-05-2026-003.xlsx"));
const SHEET = "3 Weeks Look Ahead Schedule";
const S = core.dateKeyToSerial;

async function zipParts(bytes) {
  const zip = await JSZip.loadAsync(bytes);
  const out = {};
  for (const name of Object.keys(zip.files).sort()) {
    if (zip.files[name].dir) continue;
    out[name] = await zip.files[name].async("nodebuffer");
  }
  return out;
}

async function sheetCells(bytes, sheetPath = "xl/worksheets/sheet1.xml") {
  const zip = await JSZip.loadAsync(bytes);
  const xml = await zip.file(sheetPath).async("string");
  const sstXml = zip.file("xl/sharedStrings.xml") ? await zip.file("xl/sharedStrings.xml").async("string") : "";
  const sst = core.readSharedStrings(sstXml);
  const model = core.parseSheet(xml);
  const cells = new Map();
  const rows = new Map();
  for (const row of model.rows) {
    rows.set(row.r, { hidden: /\shidden="1"/.test(row.attrs), attrs: row.attrs });
    for (const cell of row.cells) {
      let value = null;
      if (cell.type === "s") value = sst[Number(cell.cachedRaw)];
      else if (cell.type === "str") value = cell.cachedRaw || "";
      else if (cell.type === "inlineStr") value = cell.inlineText;
      else if (cell.cachedRaw != null && cell.cachedRaw !== "") value = Number(cell.cachedRaw);
      cells.set(cell.ref, {
        value,
        formula: cell.formula,
        style: /\ss="(\d+)"/.exec(cell.attrs)?.[1] || null,
      });
    }
  }
  return { cells, rows, xml };
}

function diffCells(a, b) {
  const changed = [];
  const refs = new Set([...a.cells.keys(), ...b.cells.keys()]);
  for (const ref of refs) {
    const x = a.cells.get(ref);
    const y = b.cells.get(ref);
    if (JSON.stringify(x) !== JSON.stringify(y)) changed.push(ref);
  }
  return changed.sort();
}

const BAR_COLS = Array.from({ length: 21 }, (_, i) => core.numberToCol(7 + i));

// ---------------------------------------------------------------------------
// Dates and the Finish / bar formulas
// ---------------------------------------------------------------------------

test("serial dates match Excel's 1900 system", () => {
  assert.equal(core.serialToDateKey(46300), "2026-10-05");
  assert.equal(S("2026-10-05"), 46300);
  assert.equal(S("2026-12-14"), 46370);
  assert.equal(core.isoWeekday(46300), 1);
  assert.equal(core.isoWeekday(S("2026-10-10")), 6);
  assert.equal(core.isoWeekday(S("2026-10-11")), 7);
  assert.equal(core.mondayOnOrBefore(S("2026-12-10")), S("2026-12-07"));
  assert.equal(core.mondayOnOrBefore(S("2026-12-13")), S("2026-12-07"));
  assert.equal(core.mondayOnOrBefore(S("2026-12-14")), S("2026-12-14"));
});

test("Finish = WORKDAY.INTL(Start-1, Duration, 1, Holidays) skips weekends", () => {
  const none = [];
  // Mon + 3 workdays -> Wed
  assert.equal(core.computeFinishSerial(S("2026-10-05"), 3, none), S("2026-10-07"));
  // Thu + 3 workdays -> Mon (Sat/Sun skipped)
  assert.equal(core.computeFinishSerial(S("2026-10-08"), 3, none), S("2026-10-12"));
  // A weekend start begins counting on Monday
  assert.equal(core.computeFinishSerial(S("2026-10-10"), 1, none), S("2026-10-12"));
  // 1 day on a weekday finishes the same day
  assert.equal(core.computeFinishSerial(S("2026-10-07"), 1, none), S("2026-10-07"));
  // 15 days from Mon Oct 5 with Thanksgiving Oct 12 -> Mon Oct 26 (matches the workbook's F18)
  assert.equal(core.computeFinishSerial(S("2026-10-05"), 15, ["2026-10-12"]), 46321);
});

test("Finish skips holidays from the Holidays sheet", () => {
  const holidays = ["2026-10-12", "2026-12-25", "2026-12-28"];
  // Fri Oct 9 + 2 -> Tue Oct 13 (weekend and Thanksgiving skipped)
  assert.equal(core.computeFinishSerial(S("2026-10-09"), 2, holidays), S("2026-10-13"));
  // Start on a holiday: the holiday itself doesn't count
  assert.equal(core.computeFinishSerial(S("2026-10-12"), 1, holidays), S("2026-10-13"));
  // Thu Dec 24 + 3 -> Wed Dec 30 (Fri 25, weekend, Mon 28 skipped)
  assert.equal(core.computeFinishSerial(S("2026-12-24"), 3, holidays), S("2026-12-30"));
});

test("Finish is blank when Start or Duration is blank", () => {
  assert.equal(core.computeFinishSerial(null, 3, []), null);
  assert.equal(core.computeFinishSerial(S("2026-10-05"), null, []), null);
  assert.equal(core.computeFinishSerial(S("2026-10-05"), "", []), null);
});

test("day bars follow the template formula", () => {
  const base = { status: "", startSerial: S("2026-10-08"), finishSerial: S("2026-10-13"), holidays: ["2026-10-12"] };
  const at = (key, extra = {}) => core.barValue({ ...base, ...extra, daySerial: S(key) });
  assert.equal(at("2026-10-07"), "");
  assert.equal(at("2026-10-08"), "l");
  assert.equal(at("2026-10-10"), ""); // Saturday
  assert.equal(at("2026-10-12"), ""); // holiday
  assert.equal(at("2026-10-13"), "n"); // finish day
  assert.equal(at("2026-10-14"), "");
  // "complete" matches case-insensitively, like Excel's =
  assert.equal(at("2026-10-08", { status: "Complete" }), "");
  assert.equal(at("2026-10-08", { status: "complete - late" }), "l");
  // No duration: Finish is "" and a number is never > text, so the bar runs on
  assert.equal(at("2026-10-20", { finishSerial: null }), "l");
  assert.equal(at("2026-10-20", { startSerial: null }), "");
});

test("titles, file names and the window range", () => {
  assert.equal(core.formatTitle(46300), "3 Weeks Schedule Oct 05-Oct 25");
  assert.equal(core.scheduleFileName(S("2026-12-14")), "3_Weeks_Lookahead_Schedule_December_14_2026.xlsx");
  assert.equal(core.formatWindowRange(S("2026-12-14")), "Dec 14 – Jan 3");
  const days = core.windowWorkdays(S("2026-10-05"), ["2026-10-12"]);
  assert.equal(days.length, 15);
  assert.equal(days[5].dateKey, "2026-10-12");
  assert.equal(days[5].holiday, true);
});

// ---------------------------------------------------------------------------
// Formula references
// ---------------------------------------------------------------------------

test("formula translation moves only relative parts", () => {
  assert.equal(core.translateFormula("G2+1", 0, 1), "H2+1");
  assert.equal(core.translateFormula("G$3", 4, 2), "I$3");
  const f = 'IF(OR($E6="",$D6=""),"",WORKDAY.INTL($E6-1,$D6,1,Holidays!$A$1:$A$199))';
  assert.equal(
    core.translateFormula(f, 1, 0),
    'IF(OR($E7="",$D7=""),"",WORKDAY.INTL($E7-1,$D7,1,Holidays!$A$1:$A$199))'
  );
  // Text inside quotes is never treated as a reference
  assert.equal(core.translateFormula('IF(A1="B2",LOG10(C3),1)', 1, 0), 'IF(A2="B2",LOG10(C4),1)');
});

test("row insertion leaves other sheets' references alone, ranges included", () => {
  const t = core._internal.makeInsertTransform(50, SHEET, 10);
  const f = "COUNTIF(Holidays!$A$1:$A$199,G$2)+SUM(A40:A60)+'Zone Key'!G55";
  assert.equal(core.rewriteFormulaRefs(f, t), "COUNTIF(Holidays!$A$1:$A$199,G$2)+SUM(A40:A61)+'Zone Key'!G55");
});

// ---------------------------------------------------------------------------
// Editing parser
// ---------------------------------------------------------------------------

test("parseLookaheadForEditing reads every section, activity and list", async () => {
  const parsed = await parseLookaheadForEditing(OCT_01);
  assert.equal(parsed.sheetName, SHEET);
  assert.equal(parsed.windowStartDateKey, "2026-10-05");
  assert.equal(parsed.lastDataRow, 111);
  assert.equal(parsed.sections.length, 25);
  assert.deepEqual(parsed.sections.slice(0, 4).map((s) => [s.name, s.headerRow, s.hidden]), [
    ["Z1 East Wing - L1", 5, false],
    ["Z1 Loading Dock", 11, false],
    ["Z1 Make Ready", 16, false],
    ["Z1 Palette Pick", 20, false],
  ]);
  const site = parsed.sections.at(-1);
  assert.deepEqual([site.name, site.headerRow, site.hidden, site.spareRows], ["Site", 108, true, [109, 110, 111]]);
  // Name-only rows are activities too (the SMS report parser treats them as headings)
  assert.deepEqual(parsed.sections[0].activityRows, [6, 7, 8, 9, 10]);
  assert.equal(parsed.activities.length, 13);
  const masonry = parsed.activities.find((a) => a.rowNumber === 18);
  assert.equal(masonry.name, "Install masonry walls");
  assert.equal(masonry.section, "Z1 Make Ready");
  assert.equal(masonry.duration, 15);
  assert.equal(masonry.startDateKey, "2026-10-05");
  assert.equal(masonry.finishDateKey, "2026-10-26");
  assert.equal(masonry.hidden, false);
  assert.equal(parsed.actionByList.length, 19);
  assert.equal(parsed.actionByList[0], "ALC");
  assert.ok(parsed.actionByList.includes("Structural Roofing"));
  assert.equal(parsed.zoneNames.length, 14);
  assert.equal(parsed.zoneNames[0], "Z1 East Wing - L1");
  assert.equal(parsed.zoneNames.at(-1), "Site");
  assert.equal(parsed.holidays.length, 13);
  assert.ok(parsed.holidays.includes("2026-10-12"));
  // Row 71's Finish uses Action By instead of Duration: reported, not "fixed"
  assert.deepEqual(parsed.warnings.map((w) => [w.row, w.code]), [[71, "nonstandard-finish"]]);
});

test("parseLookaheadForEditing works on the later workbook layout (no Sheet1, 122 rows)", async () => {
  const parsed = await parseLookaheadForEditing(OCT_003);
  assert.equal(parsed.lastDataRow, 122);
  assert.equal(parsed.activities.length, 56);
  const makeReady = parsed.sections.find((s) => s.name === "Z1 Make Ready");
  assert.deepEqual(makeReady.activityRows, [17, 18, 19, 20, 21]);
  assert.deepEqual(makeReady.spareRows, []);
  // The finish dates the app computes agree with the cached ones Excel saved
  const holidays = parsed.holidaySerials;
  for (const a of parsed.activities) {
    if (!a.finishFormulaStandard || a.startSerial == null || a.duration == null) continue;
    assert.equal(core.computeFinishSerial(a.startSerial, a.duration, holidays), a.finishSerial, `row ${a.rowNumber}`);
  }
});

test("parseLookaheadWorksheet (SMS reports) is unchanged and still shares the helpers", () => {
  const schedule = require("./lookaheadSchedule");
  assert.equal(schedule.asTrimmedText, core.asTrimmedText);
  assert.equal(schedule.toDateKey, core.toDateKey);
  assert.equal(schedule.parseExcelDate, core.parseExcelDate);
});

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

test("writer: a no-change save keeps every part of the workbook identical", async () => {
  for (const bytes of [OCT_01, OCT_003]) {
    const before = await zipParts(bytes);
    for (const edits of [{}, { windowStartDateKey: "2026-10-05", rows: {}, newActivities: [] }]) {
      const result = await core.buildUpdatedWorkbook(JSZip, bytes, edits);
      const after = await zipParts(result.bytes);
      assert.deepEqual(Object.keys(after), Object.keys(before));
      for (const name of Object.keys(before)) {
        assert.ok(before[name].equals(after[name]), `${name} changed on a no-change save`);
      }
      assert.deepEqual(result.report.changedParts, []);
    }
  }
});

test("writer: edits change only the edited cells and the results that depend on them", async () => {
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_01, {
    windowStartDateKey: "2026-10-05",
    rows: {
      17: { E: "2026-10-07" }, // move start Mon -> Wed
      18: { B: "complete" }, // mark complete
    },
    newActivities: [{ headerRow: 16, A: "Pour housekeeping pads", B: "", C: "Bothwell", D: 2, E: "2026-10-08" }],
  });
  assert.deepEqual(result.report.filledRows, [19]);
  assert.deepEqual(result.report.insertedRows, []);
  assert.deepEqual(result.report.changedParts.sort(), ["xl/sharedStrings.xml", "xl/workbook.xml", "xl/worksheets/sheet1.xml"]);

  const before = await sheetCells(OCT_01);
  const after = await sheetCells(result.bytes);
  const changed = diffCells(before, after);
  const expected = new Set([
    "E17", "F17", // new start -> new finish
    "B18", // complete
    "A19", "C19", "D19", "E19", "F19", "AC19", // the filled spare row
    "AB16", "AB17", "AB18", // section count chain now includes row 19
  ]);
  // Bars that actually changed value
  for (const col of BAR_COLS) {
    for (const r of [17, 18, 19]) {
      if (JSON.stringify(before.cells.get(`${col}${r}`)) !== JSON.stringify(after.cells.get(`${col}${r}`))) {
        expected.add(`${col}${r}`);
      }
    }
  }
  assert.deepEqual(changed, [...expected].sort());
  for (const ref of changed) {
    const x = before.cells.get(ref);
    const y = after.cells.get(ref);
    assert.equal(y.formula, x.formula, `${ref} formula must not change`);
    assert.equal(y.style, x.style, `${ref} style must not change`);
  }
  // Values
  assert.equal(after.cells.get("E17").value, S("2026-10-07"));
  assert.equal(after.cells.get("F17").value, S("2026-10-09"));
  assert.equal(after.cells.get("B18").value, "complete");
  assert.ok(BAR_COLS.every((c) => after.cells.get(`${c}18`).value === ""));
  assert.equal(after.cells.get("A19").value, "Pour housekeeping pads");
  assert.equal(after.cells.get("C19").value, "Bothwell");
  assert.equal(after.cells.get("F19").value, S("2026-10-09"));
  assert.equal(after.cells.get("AC19").value, "Show");
  // Row 19 was hidden by the Show filter; now it has an activity it is shown
  assert.equal(before.rows.get(19).hidden, true);
  assert.equal(after.rows.get(19).hidden, false);
  // Only row 19's tag changed
  for (const [r, info] of before.rows) {
    if (r !== 19) assert.equal(after.rows.get(r).attrs, info.attrs, `row ${r} attributes changed`);
  }
  // Workbook: only fullCalcOnLoad was added
  const zipA = await JSZip.loadAsync(OCT_01);
  const zipB = await JSZip.loadAsync(result.bytes);
  const wbA = await zipA.file("xl/workbook.xml").async("string");
  const wbB = await zipB.file("xl/workbook.xml").async("string");
  assert.equal(wbB, wbA.replace('<calcPr calcId="191029"/>', '<calcPr calcId="191029" fullCalcOnLoad="1"/>'));
  // Validation, conditional formatting and the filter are byte-identical
  const tail = (xml) => xml.slice(xml.indexOf("</sheetData>"));
  assert.equal(tail(after.xml), tail(before.xml));
});

test("writer: a new window start rewrites G2 and only the date-derived results", async () => {
  const start = S("2026-10-12");
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_01, { windowStartSerial: start });
  assert.equal(result.fileName, "3_Weeks_Lookahead_Schedule_October_12_2026.xlsx");
  const before = await sheetCells(OCT_01);
  const after = await sheetCells(result.bytes);
  const changed = diffCells(before, after);
  assert.ok(changed.includes("G2"));
  for (const ref of changed) {
    const x = before.cells.get(ref);
    const y = after.cells.get(ref);
    assert.equal(y.formula, x.formula, `${ref} formula`);
    assert.equal(y.style, x.style, `${ref} style`);
    if (ref !== "G2") assert.ok(x.formula, `${ref} is an input cell other than G2`);
  }
  assert.equal(after.cells.get("G2").value, start);
  assert.equal(after.cells.get("AA2").value, start + 20);
  assert.equal(after.cells.get("A1").value, "3 Weeks Schedule Oct 12-Nov 01");
  assert.equal(after.cells.get("G5").value, start);
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { windowStartDateKey: "2026-10-13" }),
    /Monday/
  );
});

test("writer: refuses to rename existing activities or write to headers", async () => {
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_01, { rows: { 17: { A: "Renamed", B: "50%" } } });
  const after = await sheetCells(result.bytes);
  assert.equal(after.cells.get("A17").value, "Install conduites into electrical room");
  assert.equal(after.cells.get("B17").value, "50%");
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, OCT_01, { rows: { 16: { B: "x" } } }), /not an activity row/);
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { newActivities: [{ headerRow: 17, A: "x" }] }),
    /not a section header/
  );
});

test("writer: a full section gets an inserted row and every reference shifts", async () => {
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_003, {
    newActivities: [{ headerRow: 16, A: "Seal electrical room floor", C: "MCL", D: 1, E: "2026-10-09" }],
  });
  assert.deepEqual(result.report.insertedRows, [22]);
  const zip = await JSZip.loadAsync(result.bytes);
  const read = (p) => zip.file(p).async("string");
  const xml = await read("xl/worksheets/sheet1.xml");
  const after = await sheetCells(result.bytes);
  const before = await sheetCells(OCT_003);

  // The new row sits at the end of Make Ready, Palette Pick moved down
  assert.equal(after.cells.get("A22").value, "Seal electrical room floor");
  assert.equal(after.cells.get("A23").value, before.cells.get("A22").value);
  assert.equal(after.cells.get("F22").formula, 'IF(OR($E22="",$D22=""),"",WORKDAY.INTL($E22-1,$D22,1,Holidays!$A$1:$A$199))');
  assert.equal(after.cells.get("F22").value, S("2026-10-09"));
  assert.equal(
    after.cells.get("G22").formula,
    'IF(OR($B22="complete",$E22="",G$2<$E22,G$2>$F22,WEEKDAY(G$2,2)>5,COUNTIF(Holidays!$A$1:$A$199,G$2)>0),"",IF(G$2=$F22,"n","l"))'
  );
  // Styles copied from the row above
  for (const col of ["A", "B", "C", "D", "E", "F", "G", "AA"]) {
    assert.equal(after.cells.get(`${col}22`).style, before.cells.get(`${col}21`).style, `${col}22 style`);
  }
  // Show/Hide (this workbook's OFFSET form) shifted with the rows and still evaluates
  assert.match(after.cells.get("AC22").formula, /^IF\(ISNUMBER\(G22\),.*OFFSET\(G22,1,0,300\).*IF\(LEN\(TRIM\(A22\)\)>0/);
  assert.equal(after.cells.get("AC22").value, "Show");
  assert.equal(after.cells.get("AC16").value, "Show");
  assert.equal(after.rows.get(22).hidden, false);
  // Shared header formulas moved with their rows
  assert.match(xml, /<c r="G23"[^>]*><f t="shared" ref="G23:AA23" si="\d+">G\$3<\/f>/);
  // Every row below moved exactly one down, with its formulas
  for (let r = 22; r <= 123; r += 1) {
    const src = r - 1;
    for (const col of ["A", "B", "C", "D", "E"]) {
      assert.deepEqual(after.cells.get(`${col}${r + 1}`)?.value ?? null, before.cells.get(`${col}${src + 1}`)?.value ?? null);
    }
  }
  assert.equal(after.cells.get("F123").formula, 'IF(OR($E123="",$D123=""),"",WORKDAY.INTL($E123-1,$D123,1,Holidays!$A$1:$A$199))');
  // Sheet-level ranges
  assert.match(xml, /<dimension ref="A1:AC124"\/>/);
  assert.match(xml, /<autoFilter ref="AC4:AC123">/);
  assert.match(xml, /<conditionalFormatting sqref="G5:AA123">/);
  assert.match(xml, /sqref="C5:C123"[^>]*><formula1>ActionByList<\/formula1>/);
  assert.match(xml, /sqref="D5:D123"[^>]*>/);
  // Workbook names
  const wb = await read("xl/workbook.xml");
  assert.match(wb, /\$AC\$4:\$AC\$123</);
  assert.match(wb, /\$E\$5:\$E\$123</);
  assert.match(wb, /\$A\$1:\$AA\$123</);
  assert.match(wb, /'3 Weeks Look Ahead Schedule'!\$1:\$4</);
  assert.match(wb, /<definedName name="ActionByList">'Zone Key'!\$G\$2:\$G\$60<\/definedName>/);
  assert.match(wb, /HolidayDates">Holidays!\$A\$1:\$A\$199</);
  assert.match(wb, /fullCalcOnLoad="1"/);
  // Header comments and their note boxes moved with the headers
  const sheetRels = await read("xl/worksheets/_rels/sheet1.xml.rels");
  const commentsPath = "xl/" + /Target="\.\.\/(comments\d*\.xml)"/.exec(sheetRels)[1];
  const comments = await read(commentsPath);
  const zipBefore = await JSZip.loadAsync(OCT_003);
  const commentsBefore = await zipBefore.file(commentsPath).async("string");
  const refsBefore = [...commentsBefore.matchAll(/<comment ref="A(\d+)"/g)].map((m) => Number(m[1]));
  const refsAfter = [...comments.matchAll(/<comment ref="A(\d+)"/g)].map((m) => Number(m[1]));
  assert.deepEqual(refsAfter, refsBefore.map((r) => (r >= 22 ? r + 1 : r)));
  const vmlPath = "xl/drawings/" + /Target="\.\.\/drawings\/(vmlDrawing\d*\.vml)"/.exec(sheetRels)[1];
  const vml = await read(vmlPath);
  const vmlBefore = await zipBefore.file(vmlPath).async("string");
  const rowsBefore = [...vmlBefore.matchAll(/<x:Row>(\d+)<\/x:Row>/g)].map((m) => Number(m[1]));
  const rowsAfter = [...vml.matchAll(/<x:Row>(\d+)<\/x:Row>/g)].map((m) => Number(m[1]));
  assert.deepEqual(rowsAfter, rowsBefore.map((r) => (r >= 21 ? r + 1 : r)));
  // Calc chain removed cleanly
  assert.equal(zip.file("xl/calcChain.xml"), null);
  assert.doesNotMatch(await read("[Content_Types].xml"), /calcChain/);
  assert.doesNotMatch(await read("xl/_rels/workbook.xml.rels"), /calcChain/);
  // Parts that don't name rows are untouched
  const partsBefore = await zipParts(OCT_003);
  const partsAfter = await zipParts(result.bytes);
  for (const name of Object.keys(partsBefore)) {
    if (["xl/worksheets/sheet1.xml", "xl/workbook.xml", "xl/sharedStrings.xml", commentsPath, vmlPath,
      "xl/calcChain.xml", "[Content_Types].xml", "xl/_rels/workbook.xml.rels"].includes(name)) continue;
    assert.ok(partsBefore[name].equals(partsAfter[name]), `${name} changed`);
  }
});

test("writer: inserting into a full section keeps the AB section-count chain intact", async () => {
  // Z1 East Wing - L1 (rows 6-10) has no spare row in this workbook
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_01, {
    newActivities: [{ headerRow: 5, A: "Layout sleeves", C: "Camio", D: 2, E: "2026-10-06" }],
  });
  assert.deepEqual(result.report.insertedRows, [11]);
  const before = await sheetCells(OCT_01);
  const after = await sheetCells(result.bytes);
  assert.equal(after.cells.get("A11").value, "Layout sleeves");
  assert.equal(after.cells.get("A12").value, "Z1 Loading Dock");
  // Row 10 now points at the new row 11, which points at the moved header in row 12
  assert.equal(after.cells.get("AB10").formula, 'IF(OR(ROW()>=112,ISNUMBER(G11)),0,(TRIM(A11)<>"")+AB11)');
  assert.equal(after.cells.get("AB11").formula, 'IF(OR(ROW()>=112,ISNUMBER(G12)),0,(TRIM(A12)<>"")+AB12)');
  assert.equal(after.cells.get("AB12").formula, 'IF(OR(ROW()>=112,ISNUMBER(G13)),0,(TRIM(A13)<>"")+AB13)');
  assert.equal(after.cells.get("AB111").formula, 'IF(OR(ROW()>=112,ISNUMBER(G112)),0,(TRIM(A112)<>"")+AB112)');
  assert.equal(after.cells.get("AB112").formula, 'IF(OR(ROW()>=112,ISNUMBER(G113)),0,(TRIM(A113)<>"")+AB113)');
  assert.equal(after.cells.get("AB5").value, 6);
  assert.equal(after.cells.get("AB12").value, before.cells.get("AB11").value);
  assert.equal(after.cells.get("AC11").formula, 'IF(ISNUMBER(G11),IF(AB11>0,"Show","Hide"),IF(TRIM(A11)="","Hide","Show"))');
  assert.equal(after.cells.get("AC11").value, "Show");
  assert.equal(after.rows.get(11).hidden, false);
  // Hidden flags of the moved rows travel with them
  for (let r = 11; r <= 111; r += 1) {
    assert.equal(after.rows.get(r + 1).hidden, before.rows.get(r).hidden, `row ${r} -> ${r + 1}`);
  }
  const reparsed = await parseLookaheadForEditing(Buffer.from(result.bytes));
  assert.equal(reparsed.lastDataRow, 112);
  assert.deepEqual(reparsed.sections[0].activityRows, [6, 7, 8, 9, 10, 11]);
  assert.equal(reparsed.sections.length, 25);
});

test("writer: the last section keeps its activities in order past the bottom-border row", async () => {
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_003, {
    newActivities: [
      { headerRow: 121, A: "Grade parking lot", D: 2, E: "2026-10-05" },
      { headerRow: 121, A: "Install fence", D: 1, E: "2026-10-07" },
    ],
  });
  assert.deepEqual(result.report.filledRows, [122]);
  assert.deepEqual(result.report.insertedRows, [122]);
  const after = await sheetCells(result.bytes);
  assert.equal(after.cells.get("A121").value, "Site");
  assert.equal(after.cells.get("A122").value, "Grade parking lot");
  assert.equal(after.cells.get("A123").value, "Install fence");
  // The bottom border stays on the last row
  const before = await sheetCells(OCT_003);
  assert.equal(after.cells.get("A123").style, before.cells.get("A122").style);
  // Site was hidden (no activities); it now shows, as do both new rows
  assert.equal(after.cells.get("AC121").value, "Show");
  assert.equal(after.rows.get(121).hidden, false);
  assert.equal(after.rows.get(122).hidden, false);
  assert.equal(after.rows.get(123).hidden, false);
  const reparsed = await parseLookaheadForEditing(Buffer.from(result.bytes));
  assert.equal(reparsed.lastDataRow, 123);
  assert.deepEqual(reparsed.sections.at(-1).activityRows, [122, 123]);
});

test("writer output still parses with the SMS report parser", async () => {
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_003, {
    windowStartDateKey: "2026-10-12",
    rows: { 29: { B: "complete" } },
    newActivities: [{ headerRow: 16, A: "Seal electrical room floor", C: "MCL", D: 1, E: "2026-10-14" }],
  });
  const parsed = await parseLookaheadWorkbookBuffer(Buffer.from(result.bytes), {
    startDateKey: "2026-10-12",
    endDateKey: "2026-11-01",
  });
  const seal = parsed.tasks.find((t) => t.activity === "Seal electrical room floor");
  assert.ok(seal, "new activity appears in the report");
  assert.equal(seal.startDate, "2026-10-14");
  assert.equal(seal.finishDate, "2026-10-14");
  assert.deepEqual(seal.scheduledDateKeys, ["2026-10-14"]);
  assert.equal(seal.section, "Z1 Make Ready");
  assert.ok(!parsed.tasks.some((t) => t.rowNumber === 29), "completed row is left out");
});

// ---------------------------------------------------------------------------
// LibreOffice recalculation agrees with the app's preview
// ---------------------------------------------------------------------------

const hasLibreOffice =
  spawnSync("soffice", ["--version"], { stdio: "ignore" }).status === 0 &&
  spawnSync("python3", ["-c", "import uno"], { stdio: "ignore" }).status === 0;

async function recalcInLibreOffice(bytes, lastRow) {
  const tmp = fs.mkdtempSync(path.join(require("os").tmpdir(), "lookahead-lo-"));
  try {
    const file = path.join(tmp, "out.xlsx");
    fs.writeFileSync(file, bytes);
    return JSON.parse(
      execFileSync("python3", [path.join(FIXTURES, "lo_recalc.py"), file, SHEET, "1", String(lastRow)], {
        encoding: "utf8",
        timeout: 110000,
      })
    );
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

async function assertMatchesLibreOffice(source, edits) {
  const result = await core.buildUpdatedWorkbook(JSZip, source, edits);
  const parsed = await parseLookaheadForEditing(Buffer.from(result.bytes));
  const lo = await recalcInLibreOffice(result.bytes, parsed.lastDataRow);
  const start = S(edits.windowStartDateKey);
  assert.equal(lo.g2, start);
  assert.equal(lo.title, core.formatTitle(start));
  const written = await sheetCells(result.bytes);
  const holidays = parsed.holidaySerials;
  const workdayIdx = [0, 1, 2, 3, 4, 7, 8, 9, 10, 11, 14, 15, 16, 17, 18];
  let compared = 0;
  for (const a of parsed.activities) {
    if (!a.finishFormulaStandard) continue;
    const row = lo.rows[String(a.rowNumber)];
    const view = core.describeActivity(a, start, holidays);
    assert.equal(view.finishSerial, typeof row.F === "number" ? row.F : null, `F${a.rowNumber}`);
    // The cached values the writer stored match LibreOffice's 21 day cells...
    BAR_COLS.forEach((col, i) => {
      assert.equal(written.cells.get(`${col}${a.rowNumber}`).value, row.bars[i] == null ? "" : row.bars[i], `${col}${a.rowNumber}`);
    });
    // ...and the page's 15-workday mini-bar matches the workday columns
    assert.deepEqual(view.bars.map((b) => b.value), workdayIdx.map((i) => row.bars[i] || ""), `bars ${a.rowNumber}`);
    compared += 1;
  }
  // Show/Hide helpers and the rows the Show filter hides
  for (let r = 5; r <= parsed.lastDataRow; r += 1) {
    const row = lo.rows[String(r)];
    assert.equal(written.cells.get(`AB${r}`)?.value ?? null, row.AB, `AB${r}`);
    assert.equal(written.cells.get(`AC${r}`)?.value ?? null, row.AC, `AC${r}`);
  }
  return { lo, compared, written, result };
}

const loSkip = hasLibreOffice ? false : "LibreOffice (soffice + python3-uno) is not installed";

test("LibreOffice recalculation agrees with the app (003: edits, open-ended bar, last section)", { skip: loSkip, timeout: 120000 }, async () => {
  const { lo, compared } = await assertMatchesLibreOffice(OCT_003, {
    windowStartDateKey: "2026-10-12",
    rows: {
      17: { E: "2026-10-09", D: 3 }, // over a weekend and Thanksgiving
      18: { B: "Complete" },
      21: { D: "" }, // start with no duration: open-ended bar
      29: { E: "2026-10-01" }, // finished before the window
    },
    newActivities: [
      { headerRow: 16, A: "Seal electrical room floor", C: "MCL", D: 4, E: "2026-10-14" },
      { headerRow: 121, A: "Grade parking lot", D: 2, E: "2026-10-22" },
      { headerRow: 121, A: "Install fence", D: 6, E: "2026-10-28" },
    ],
  });
  assert.ok(compared > 50, `compared ${compared} activities`);
  assert.equal(lo.rows["17"].F, S("2026-10-14")); // Fri 9 -> Tue 13, Wed 14 (Thanksgiving skipped)
  assert.ok(lo.rows["18"].bars.every((b) => !b), "complete row has no bar");
  assert.equal(lo.rows["21"].bars[18], "l", "no duration: bar runs to the last Friday of the window");
});

test("LibreOffice recalculation agrees with the app (01: inserted row and the AB chain)", { skip: loSkip, timeout: 120000 }, async () => {
  const { lo, compared, written } = await assertMatchesLibreOffice(OCT_01, {
    windowStartDateKey: "2026-12-21",
    rows: { 17: { E: "2026-12-24", D: 4 }, 22: { B: "on hold" } },
    newActivities: [
      { headerRow: 5, A: "Layout sleeves", C: "Camio", D: 2, E: "2026-12-22" },
      { headerRow: 108, A: "Snow removal", D: 10, E: "2026-12-21" },
    ],
    newSections: [
      { name: "Z1 East Wing - L3 Mech Penthouse", activities: [{ A: "Set rooftop unit", D: 3, E: "2026-12-30" }] },
    ],
  });
  assert.ok(compared >= 5, `compared ${compared} activities`);
  // Old row 17 is now row 18. The sample's Holidays sheet ends at 2026-10-12, so
  // Christmas 2026 counts as a workday: Thu 24, Fri 25, Mon 28, Tue 29.
  assert.equal(lo.rows["18"].F, S("2026-12-29"));
  // The new section sits after Site with a working AB count
  const lastRows = Object.entries(lo.rows).filter(([, v]) => v.A === "Z1 East Wing - L3 Mech Penthouse");
  assert.equal(lastRows.length, 1);
  const headerAt = Number(lastRows[0][0]);
  assert.equal(lo.rows[String(headerAt)].AB, 1);
  assert.equal(lo.rows[String(headerAt)].AC, "Show");
  assert.equal(lo.rows[String(headerAt + 1)].A, "Set rooftop unit");
  // No New Year holiday in the Holidays list, so Wed Dec 30 + 3 workdays ends Fri Jan 1
  assert.equal(lo.rows[String(headerAt + 1)].F, S("2027-01-01"));
  // Rows the Show filter hides match LibreOffice's Hide results
  for (const [r, info] of Object.entries(lo.rows)) {
    if (Number(r) < 5) continue;
    if (info.AC === "Show") assert.equal(written.rows.get(Number(r)).hidden, false, `row ${r} should show`);
  }
});

// ---------------------------------------------------------------------------
// The browser copy
// ---------------------------------------------------------------------------

test("public/vendor copy of the core is identical (run `npm run sync:web`)", () => {
  const source = fs.readFileSync(path.join(__dirname, "lookaheadWeeklyCore.js"));
  const copy = fs.readFileSync(path.join(__dirname, "..", "public", "vendor", "lookaheadWeeklyCore.js"));
  assert.ok(source.equals(copy), "public/vendor/lookaheadWeeklyCore.js is out of date");
});

// ---------------------------------------------------------------------------
// New sections and hidden sections
// ---------------------------------------------------------------------------

test("writer: a new section from the Zone Key goes at the bottom with its activities", async () => {
  const before = await sheetCells(OCT_003);
  const result = await core.buildUpdatedWorkbook(JSZip, OCT_003, {
    newSections: [
      {
        name: "Z1 East Wing - L3 Mech Penthouse",
        activities: [
          { A: "Set rooftop unit", C: "MCL", D: 2, E: "2026-10-06" },
          { A: "Pipe rooftop unit", C: "MCL", D: 3, E: "2026-10-08" },
        ],
      },
    ],
  });
  assert.deepEqual(result.report.newSections, [
    { name: "Z1 East Wing - L3 Mech Penthouse", headerRow: 123, activityRows: [124, 125] },
  ]);
  const after = await sheetCells(result.bytes);
  // Site keeps its row (blank and hidden, as before)
  assert.equal(after.cells.get("A121").value, "Site");
  assert.equal(after.cells.get("A122")?.value ?? null, null);
  assert.equal(after.rows.get(122).hidden, true);
  // Header copied from the Site header: style, height and the date formulas
  assert.equal(after.cells.get("A123").value, "Z1 East Wing - L3 Mech Penthouse");
  for (const col of ["A", "B", "F", "G", "AA"]) {
    assert.equal(after.cells.get(`${col}123`).style, before.cells.get(`${col}121`).style, `${col}123 style`);
  }
  assert.equal(after.cells.get("G123").formula, "G$3");
  assert.equal(after.cells.get("G123").value, S("2026-10-05"));
  assert.equal(after.cells.get("F123")?.formula ?? null, null);
  assert.equal(after.rows.get(123).hidden, false);
  // Activities with Finish formulas; the last one keeps the bottom border
  assert.equal(after.cells.get("A124").value, "Set rooftop unit");
  assert.equal(after.cells.get("F124").value, S("2026-10-07"));
  assert.equal(after.cells.get("A125").value, "Pipe rooftop unit");
  assert.equal(after.cells.get("F125").formula, 'IF(OR($E125="",$D125=""),"",WORKDAY.INTL($E125-1,$D125,1,Holidays!$A$1:$A$199))');
  assert.equal(after.cells.get("A125").style, before.cells.get("A122").style);
  assert.equal(after.cells.get("AC123").value, "Show");
  // Ranges grew to the new last row
  assert.match(after.xml, /<autoFilter ref="AC4:AC125">/);
  assert.match(after.xml, /sqref="C5:C125"/);
  const reparsed = await parseLookaheadForEditing(Buffer.from(result.bytes));
  assert.equal(reparsed.lastDataRow, 125);
  const added = reparsed.sections.at(-1);
  assert.equal(added.name, "Z1 East Wing - L3 Mech Penthouse");
  assert.deepEqual(added.activityRows, [124, 125]);
  assert.equal(reparsed.sections.at(-2).name, "Site");
  assert.deepEqual(reparsed.sections.at(-2).spareRows, [122]);
});

test("writer: new sections must be Zone Key names, new to the sheet, with an activity", async () => {
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { newSections: [{ name: "Parking", activities: [{ A: "x" }] }] }),
    /not a zone name/
  );
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { newSections: [{ name: "Site", activities: [{ A: "x" }] }] }),
    /already has/
  );
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { newSections: [{ name: "Z1 East Wing - L3 Mech Penthouse", activities: [] }] }),
    /needs at least one activity/
  );
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, OCT_01, { newSections: [{ name: "Z2 Admin - L1 x", activities: [{ A: "x" }] }] }),
    /not a zone name/
  );
});

test("writer: rows are hidden only when the user hides an empty section", async () => {
  // In 003, Roof E (96-98) is hidden by the filter and Z1 East Wing - L1 shows.
  // Marking every Make Ready activity complete never hides anything.
  const rows = {};
  for (const r of [17, 18, 19, 20, 21]) rows[r] = { B: "complete" };
  const plain = await core.buildUpdatedWorkbook(JSZip, OCT_003, { rows });
  const a = await sheetCells(plain.bytes);
  const before = await sheetCells(OCT_003);
  for (const [r, info] of before.rows) assert.equal(a.rows.get(r).hidden, info.hidden, `row ${r}`);

  // 01: Z1 Palette Pick has activities, so it can't be hidden; an empty, visible section can
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, OCT_01, { hideSections: [20] }), /has activities/);
  const shown = await core.buildUpdatedWorkbook(JSZip, OCT_003, { hideSections: [] });
  assert.deepEqual(shown.report.changedParts, []);
  // 003's Roof E is already hidden: hiding it again changes nothing
  const again = await core.buildUpdatedWorkbook(JSZip, OCT_003, { hideSections: [96] });
  assert.deepEqual(again.report.hiddenSections, ["Roof E"]);
  assert.deepEqual(again.report.changedParts, []);
});

test("writer: hiding an empty section that Excel shows hides its header and blank rows", async () => {
  // Both samples already hide every empty section, so unhide Roof E (96-98) by hand first.
  const zip = await JSZip.loadAsync(OCT_003);
  const xml = await zip.file("xl/worksheets/sheet1.xml").async("string");
  zip.file("xl/worksheets/sheet1.xml", xml.replace(/<row hidden="1" (r="(?:96|97|98)")/g, "<row $1"));
  const source = await zip.generateAsync({ type: "nodebuffer" });
  const original = await sheetCells(source);
  assert.equal(original.rows.get(96).hidden, false);

  const result = await core.buildUpdatedWorkbook(JSZip, source, { hideSections: [96] });
  assert.deepEqual(result.report.hiddenSections, ["Roof E"]);
  const after = await sheetCells(result.bytes);
  for (const r of [96, 97, 98]) assert.equal(after.rows.get(r).hidden, true, `row ${r}`);
  for (const [r, info] of original.rows) {
    if (r < 96 || r > 98) assert.equal(after.rows.get(r).hidden, info.hidden, `row ${r}`);
  }
  assert.deepEqual(diffCells(original, after), []);
});

test("writer: a blank row with a non-standard Finish formula is never filled", async () => {
  const parsed = await core.parseLookaheadForEditing(JSZip, OCT_003);
  const roofB = parsed.sections.find((s) => s.name === "Roof B");
  assert.deepEqual(roofB.spareRows, [85]);
  assert.match(parsed.warnings.find((w) => w.row === 84).message, /blank row in Roof B.*won't be put in this row/);
  const out = await core.buildUpdatedWorkbook(JSZip, OCT_003, {
    windowStartDateKey: "2026-10-12",
    newActivities: [{ headerRow: roofB.headerRow, A: "Test new", D: 2, E: "2026-10-13" }],
  });
  assert.deepEqual(out.report.filledRows, [85]);
  const again = await core.parseLookaheadForEditing(JSZip, out.bytes);
  const added = again.activities.find((a) => a.name === "Test new");
  assert.equal(added.rowNumber, 85);
  assert.equal(added.finishFormulaStandard, true);
  assert.equal(added.finishDateKey, "2026-10-14");
});

// ---------------------------------------------------------------------------
// Matheson 3 Week Look Ahead layout (the real Dec 14 2026 workbook)
// ---------------------------------------------------------------------------

const DEC_14 = fs.readFileSync(path.join(FIXTURES, "matheson-december-14-2026.xlsx"));
const M_DAY_COLS = ["I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S", "T", "U", "V", "W", "X", "Y", "Z", "AA", "AB", "AC"];
const NO_WORK = ["2026-12-25", "2026-12-28", "2027-01-01"];

/** Cell style index -> fill colour ("2F6FB5"), or null for no fill. */
async function styleFills(bytes) {
  const zip = await JSZip.loadAsync(bytes);
  const xml = await zip.file("xl/styles.xml").async("string");
  const fills = (/<fills\b[^>]*>([\s\S]*?)<\/fills>/.exec(xml)[1].match(/<fill\b[\s\S]*?<\/fill>|<fill\/>/g) || []).map((f) => {
    if (!/patternType="solid"/.test(f)) return null;
    const m = /<fgColor\b[^>]*rgb="([0-9A-F]{6,8})"/i.exec(f);
    return m ? m[1].slice(-6).toUpperCase() : "other";
  });
  const xfs = /<cellXfs\b[^>]*>([\s\S]*?)<\/cellXfs>/.exec(xml)[1].match(/<xf\b[^>]*?\/>|<xf\b[^>]*?>[\s\S]*?<\/xf>/g);
  return (style) => {
    const xf = xfs[Number(style || 0)];
    const id = Number(/fillId="(\d+)"/.exec(xf)?.[1] || 0);
    return fills[id];
  };
}

async function mathesonRow(bytes, r) {
  const { cells } = await sheetCells(bytes);
  const fillOf = await styleFills(bytes);
  const get = (col) => cells.get(`${col}${r}`) || { value: null, style: null };
  return {
    values: Object.fromEntries(["A", "B", "C", "D", "E", "F", "G", "H"].map((c) => [c, get(c).value])),
    statusFill: fillOf(get("G").style),
    days: M_DAY_COLS.map((c) => ({ value: get(c).value, fill: fillOf(get(c).style) })),
  };
}

/** One letter per day column: W work, P pour, C complete, . weekend, x no-work, > runs on, - blank. */
function barString(days) {
  return days
    .map(({ value, fill }) => {
      if (value === "›") return ">";
      if (value === "P") return fill === "B0C836" ? "P" : "?";
      return { "2F6FB5": "W", A6A6A6: "C", F2F2F2: ".", D9D9D9: "x" }[fill] || (fill ? "?" : "-");
    })
    .join("");
}

test("Matheson: parseLookaheadForEditing reads every zone, activity, pour and no-work day", async () => {
  const p = await core.parseLookaheadForEditing(JSZip, DEC_14);
  assert.equal(p.layout, "matheson");
  assert.equal(p.sheetName, "Look-ahead Dec 14");
  assert.equal(p.windowStartDateKey, "2026-12-14");
  assert.deepEqual(p.holidays, NO_WORK);
  assert.equal(p.sections.length, 19);
  assert.equal(p.activities.length, 79);
  assert.deepEqual(p.warnings, []);
  assert.deepEqual(p.sections.slice(0, 3).map((s) => [s.name, s.headerRow, s.activityRows.length]), [
    ["Z1 East Wing - L1", 6, 4],
    ["Z1 Loading Dock", 11, 3],
    ["Z1 Make Ready", 15, 9],
  ]);
  const hangers = p.activities.find((a) => a.rowNumber === 36);
  assert.equal(hangers.name, "Hangers before SFRM (mech, elec, plumbing, sprinkler)");
  assert.equal(hangers.section, "Z1 East Wing - L2");
  assert.equal(hangers.actionBy, "All MEP trades");
  assert.equal(hangers.startDateKey, "2026-12-21");
  assert.equal(hangers.finishDateKey, "2026-12-29");
  assert.equal(hangers.duration, 5);
  assert.equal(hangers.status, "Planned");
  assert.equal(hangers.notes, "5 working days, skipping Dec 25 and 28");
  const onHold = p.activities.find((a) => a.rowNumber === 7);
  assert.equal(onHold.status, "On hold");
  assert.equal(onHold.startSerial, null);
  assert.deepEqual(
    p.activities.filter((a) => a.pour).map((a) => a.rowNumber),
    [8, 30, 31, 45, 51, 53, 59, 64, 67, 81]
  );
  assert.deepEqual(p.activities.filter((a) => a.pastMark).map((a) => a.rowNumber), [14]);
  assert.ok(p.actionByList.includes("O'Connor") && p.actionByList.includes("Triumph Cladding"));
  assert.ok(p.zoneNames.includes("Vault & Transformer"));
  assert.deepEqual(p.statuses, ["Planned", "Confirmed", "Ongoing", "Delayed", "On hold", "Complete"]);
});

test("Matheson: a no-change save leaves every part of the workbook byte for byte", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, { windowStartDateKey: "2026-12-14", noWorkDateKeys: NO_WORK, issueDateKey: "2026-12-15" });
  assert.deepEqual(out.report.changedParts, []);
  assert.equal(out.fileName, "3_Weeks_Lookahead_Schedule_December_14_2026.xlsx");
  const a = await zipParts(DEC_14);
  const b = await zipParts(out.bytes);
  assert.deepEqual(Object.keys(b), Object.keys(a));
  for (const name of Object.keys(a)) assert.ok(a[name].equals(b[name]), `${name} changed`);
});

test("Matheson: the window bars match what the Dec 14 file shows", async () => {
  // The writer's own bars for the file's window, on rows it is told to redraw, equal the file's.
  const p = await core.parseLookaheadForEditing(JSZip, DEC_14);
  for (const r of [14, 16, 19, 24, 32, 36, 39, 51, 63, 85]) {
    const a = p.activities.find((x) => x.rowNumber === r);
    const view = core.describeMathesonActivity(a, S("2026-12-14"), p.holidaySerials);
    const original = await mathesonRow(DEC_14, r);
    const fileDays = original.days.filter((_, i) => i % 7 < 5).map((d) => (d.fill === "2F6FB5" ? "work" : d.value === "P" ? "pour" : ""));
    assert.deepEqual(view.bars.map((b) => b.value), fileDays, `row ${r}`);
  }
});

test("Matheson: moving the window rewrites the title, labels, day numbers, bars and sheet name only", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    windowStartDateKey: "2026-12-21",
    noWorkDateKeys: NO_WORK,
    issueDateKey: "2026-12-18",
  });
  assert.equal(out.fileName, "3_Weeks_Lookahead_Schedule_December_21_2026.xlsx");
  assert.equal(out.report.sheetName, "Look-ahead Dec 21");
  const before = await sheetCells(DEC_14);
  const after = await sheetCells(out.bytes);
  const v = (ref) => after.cells.get(ref)?.value;
  assert.equal(v("A2"), "3 Week Look Ahead Schedule - Dec 21, 2026 to Jan 10, 2027");
  assert.equal(
    v("A3"),
    "Docksteader PRPS Reporting Station (2025-048), Matheson Constructors. Dec 18, 2026. No work Dec 25, Dec 28 or Jan 1."
  );
  assert.deepEqual([v("I4"), v("P4"), v("W4"), v("J4")], ["Week of Dec 21", "Week of Dec 28", "Week of Jan 4", null]);
  // The file keeps Excel's own line break in the labels; compare the text.
  assert.deepEqual([v("I5"), v("M5"), v("T5"), v("AC5")].map((x) => x.replace(/\r\n/g, "\n")), ["M\n21", "F\n25", "F\n1", "S\n10"]);
  assert.deepEqual(M_DAY_COLS.map((c) => v(`${c}6`)), [21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
  const fillOf = await styleFills(out.bytes);
  assert.deepEqual(
    M_DAY_COLS.map((c) => fillOf(after.cells.get(`${c}5`).style)),
    ["DDE1EE", "DDE1EE", "DDE1EE", "DDE1EE", "D9D9D9", "F2F2F2", "F2F2F2", "D9D9D9", "DDE1EE", "DDE1EE", "DDE1EE",
      "D9D9D9", "F2F2F2", "F2F2F2", "DDE1EE", "DDE1EE", "DDE1EE", "DDE1EE", "DDE1EE", "F2F2F2", "F2F2F2"]
  );
  // Unedited rows keep their dates; their bars follow the new window.
  const elec = await mathesonRow(out.bytes, 32); // Dec 21 - Jan 6, 10 days
  assert.equal(barString(elec.days), "WWWWx..xWWWx..WWW--..");
  const legacy = await mathesonRow(out.bytes, 14); // Start Dec 21, no Finish: runs on
  assert.equal(barString(legacy.days), "WWWWx..xWWWx..WWWWW.>");
  const pour = await mathesonRow(out.bytes, 51); // Pours Tue Dec 29
  assert.equal(barString(pour.days), "----x..xP--x..-----..");
  const done = await mathesonRow(out.bytes, 63); // finished Dec 14
  assert.equal(barString(done.days), "----x..x---x..-----..");
  // Nothing in columns A-H of activity rows changed, and nothing outside the window's cells.
  const p = await core.parseLookaheadForEditing(JSZip, DEC_14);
  const headers = new Set(p.sections.map((s) => s.headerRow));
  for (const ref of diffCells(before, after)) {
    const m = /^([A-Z]+)(\d+)$/.exec(ref);
    const r = Number(m[2]);
    const allowed = ["A2", "A3"].includes(ref) || ((r === 4 || r === 5 || headers.has(r) || r > 5) && M_DAY_COLS.includes(m[1]));
    assert.ok(allowed, `${ref} should not change`);
  }
  // Sheet name, filter range, print titles and the document properties follow.
  const zip = await JSZip.loadAsync(out.bytes);
  const wbXml = await zip.file("xl/workbook.xml").async("string");
  assert.match(wbXml, /<sheet name="Look-ahead Dec 21"/);
  assert.match(wbXml, /'Look-ahead Dec 21'!\$A\$5:\$H\$103/);
  assert.match(wbXml, /'Look-ahead Dec 21'!\$4:\$5/);
  assert.doesNotMatch(wbXml, /Dec 14/);
  const app = await zip.file("docProps/app.xml").async("string");
  assert.match(app, /<vt:lpstr>Look-ahead Dec 21<\/vt:lpstr><vt:lpstr>'Look-ahead Dec 21'!Print_Titles<\/vt:lpstr>/);
  // The logo is carried over untouched.
  const a = await zipParts(DEC_14);
  const b = await zipParts(out.bytes);
  assert.ok(a["xl/drawings/drawing1.xml"].equals(b["xl/drawings/drawing1.xml"]));
  assert.ok(a["xl/media/image1.png"].equals(b["xl/media/image1.png"]));
});

test("Matheson: a window with no no-work days drops the sentence and the grey columns", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, { windowStartDateKey: "2027-01-04", noWorkDateKeys: NO_WORK, issueDateKey: "2027-01-01" });
  const after = await sheetCells(out.bytes);
  assert.equal(after.cells.get("A2").value, "3 Week Look Ahead Schedule - Jan 4, 2027 to Jan 24, 2027");
  assert.equal(after.cells.get("A3").value, "Docksteader PRPS Reporting Station (2025-048), Matheson Constructors. Jan 1, 2027.");
  const fillOf = await styleFills(out.bytes);
  assert.ok(!M_DAY_COLS.some((c) => fillOf(after.cells.get(`${c}5`).style) === "D9D9D9"));
  const roof = await mathesonRow(out.bytes, 72); // Dec 21 - Jan 13
  assert.equal(barString(roof.days), "WWWWW..WWW--..-----..");
});

test("Matheson: row edits change only that row; Finish = Start + Work days skipping no-work days", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    windowStartDateKey: "2026-12-14",
    noWorkDateKeys: NO_WORK,
    issueDateKey: "2026-12-15",
    rows: {
      7: { start: "2026-12-21", days: "6", status: "Confirmed", notes: "Pump arrives Dec 18", actionBy: "Superior Sprinkler" },
      16: { status: "Complete" },
      22: { pour: "1" },
    },
  });
  assert.deepEqual(out.report.changedRows, [7, 16, 22]);
  const pump = await mathesonRow(out.bytes, 7);
  // Dec 21, 22, 23, 24, (25 no work), 29, 30: six work days.
  assert.equal(pump.values.D, S("2026-12-21"));
  assert.equal(pump.values.E, S("2026-12-30"));
  assert.equal(pump.values.F, 6);
  assert.equal(pump.values.G, "Confirmed");
  assert.equal(pump.values.H, "Pump arrives Dec 18");
  assert.equal(pump.values.C, "Superior Sprinkler");
  assert.equal(pump.statusFill, "DCE9F7");
  assert.equal(barString(pump.days), "-----..WWWWx..xWW-x..");
  const { cells } = await sheetCells(out.bytes);
  const fillDate = (await styleFills(out.bytes))(cells.get("D7").style);
  assert.equal(fillDate, null);
  const zip = await JSZip.loadAsync(out.bytes);
  const stylesXml = await zip.file("xl/styles.xml").async("string");
  const xf = stylesXml.match(/<cellXfs\b[^>]*>([\s\S]*?)<\/cellXfs>/)[1].match(/<xf\b[^>]*?\/>|<xf\b[^>]*?>[\s\S]*?<\/xf>/g)[Number(cells.get("D7").style)];
  assert.match(xf, /numFmtId="165"/, "dates written into a blank cell get the date format");
  const done = await mathesonRow(out.bytes, 16);
  assert.equal(done.values.G, "Complete");
  assert.equal(done.statusFill, "E7E6E6");
  assert.equal(barString(done.days), "C----..----x..x---x..");
  const chord = await mathesonRow(out.bytes, 22);
  assert.equal(barString(chord.days), "PPP--..----x..x---x..");
  // Nothing else moved.
  const changed = diffCells(await sheetCells(DEC_14), await sheetCells(out.bytes));
  assert.ok(changed.every((ref) => /^[A-Z]+(7|16|22)$/.test(ref) || ref === "A3"), changed.join(","));
  assert.ok(changed.includes("A3"), "the issue date moves when anything changes");
  assert.equal((await sheetCells(out.bytes)).cells.get("A3").value.includes("Dec 15, 2026"), true);
});

test("Matheson: clearing Work days leaves a Start that runs on to the end of the window", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, { rows: { 24: { days: "" } } });
  const cooler = await mathesonRow(out.bytes, 24); // starts Tue Dec 22
  assert.equal(cooler.values.E, null);
  assert.equal(cooler.values.F, null);
  assert.equal(barString(cooler.days), "-----..-WWWx..xWWWx.>");
  const view = core.describeMathesonActivity({ status: "Planned", startSerial: S("2026-12-15"), duration: null, finishSerial: null }, S("2026-12-14"), NO_WORK);
  assert.ok(view.openEnded && view.tags.includes("open-ended"));
});

test("Matheson: a new activity goes at the end of its zone and the rows below move down", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    newActivities: [
      { headerRow: 11, name: "Set dock levelers", actionBy: "Alocon", start: "2026-12-22", days: "2", status: "Planned", notes: "After the channel" },
      { headerRow: 11, name: "Seal dock pit", status: "Planned" },
    ],
  });
  assert.deepEqual(out.report.insertedRows, [15, 16]);
  const added = await mathesonRow(out.bytes, 15);
  assert.deepEqual(added.values, {
    A: "Z1 Loading Dock",
    B: "Set dock levelers",
    C: "Alocon",
    D: S("2026-12-22"),
    E: S("2026-12-23"),
    F: 2,
    G: "Planned",
    H: "After the channel",
  });
  assert.equal(barString(added.days), "-----..-WW-x..x---x..");
  assert.equal((await mathesonRow(out.bytes, 16)).values.B, "Seal dock pit", "added in the order given");
  const p = await core.parseLookaheadForEditing(JSZip, out.bytes);
  assert.equal(p.activities.length, 81);
  assert.equal(p.sections.find((s) => s.name === "Z1 Make Ready").headerRow, 17);
  assert.equal(p.activities.find((a) => a.name === "install Conduits" && a.section === "Vault & Transformer").rowNumber, 105);
  const zip = await JSZip.loadAsync(out.bytes);
  const sheet = await zip.file("xl/worksheets/sheet1.xml").async("string");
  assert.match(sheet, /<autoFilter ref="A5:H105"/);
  assert.match(sheet, /<dimension ref="A1:AC105"\/>/);
  assert.match(await zip.file("xl/workbook.xml").async("string"), /'Look-ahead Dec 14'!\$A\$5:\$H\$105/);
});

test("Matheson: a new zone goes at the bottom with its day numbers and activities", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    windowStartDateKey: "2026-12-21",
    noWorkDateKeys: NO_WORK,
    newSections: [{ name: "Elev. East", activities: [{ name: "Install AVB", actionBy: "Triumph Cladding", start: "2026-12-29", days: "4", status: "Planned" }] }],
    newActivities: [{ headerRow: 92, name: "Pull new feeders", status: "On hold" }],
  });
  assert.deepEqual(out.report.newSections, [{ name: "Elev. East", headerRow: 105, activityRows: [106] }]);
  const { cells } = await sheetCells(out.bytes);
  assert.equal(cells.get("A105").value, "Elev. East");
  assert.equal(cells.get("B105").value, null);
  assert.deepEqual(M_DAY_COLS.map((c) => cells.get(`${c}105`).value).slice(0, 3), [21, 22, 23]);
  const avb = await mathesonRow(out.bytes, 106);
  assert.equal(avb.values.A, "Elev. East");
  assert.equal(avb.values.E, S("2027-01-04")); // Dec 29, 30, 31, (Jan 1 no work), Jan 4
  assert.equal(barString(avb.days), "----x..xWWWx..W----..");
  const feeders = await mathesonRow(out.bytes, 104);
  assert.equal(feeders.values.B, "Pull new feeders");
  assert.equal(feeders.statusFill, "F4D6D6");
  const p = await core.parseLookaheadForEditing(JSZip, out.bytes);
  assert.equal(p.sections.length, 20);
  assert.equal(p.sections.at(-1).name, "Elev. East");
  assert.equal(p.activities.length, 81);
  const zip = await JSZip.loadAsync(out.bytes);
  assert.match(await zip.file("xl/worksheets/sheet1.xml").async("string"), /<autoFilter ref="A5:H106"/);
  assert.match(await zip.file("xl/workbook.xml").async("string"), /'Look-ahead Dec 21'!\$A\$5:\$H\$106/);
});

test("Matheson: the writer refuses edits it can't place", async () => {
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, DEC_14, { rows: { 6: { status: "Planned" } } }), /not an activity row/);
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, DEC_14, { windowStartDateKey: "2026-12-22" }), /Monday/);
  await assert.rejects(
    core.buildUpdatedWorkbook(JSZip, DEC_14, { newSections: [{ name: "site", activities: [{ name: "x" }] }] }),
    /already has a "site" zone/
  );
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, DEC_14, { newSections: [{ name: "Elev. West", activities: [] }] }), /at least one activity/);
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, DEC_14, { hideSections: [6] }), /only empty zones/);
  await assert.rejects(core.buildUpdatedWorkbook(JSZip, DEC_14, { rows: { 7: { days: "two" } } }), /Work days must be a number/);
});

test("Matheson: the look-ahead import reads the written workbook", async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    windowStartDateKey: "2026-12-21",
    noWorkDateKeys: NO_WORK,
    rows: { 16: { status: "Complete" }, 7: { start: "2026-12-21", days: "3" } },
  });
  const parsed = await parseLookaheadWorkbookBuffer(Buffer.from(out.bytes), {});
  assert.equal(parsed.layout, "matheson");
  assert.equal(parsed.worksheetName, "Look-ahead Dec 21");
  assert.deepEqual(parsed.window, { startDateKey: "2026-12-21", endDateKey: "2027-01-10" });
  assert.deepEqual(parsed.noWorkDateKeys, NO_WORK);
  const pump = parsed.tasks.find((t) => t.rowNumber === 7);
  assert.deepEqual(pump.scheduledDateKeys, ["2026-12-21", "2026-12-22", "2026-12-23"]);
  assert.equal(pump.finishDate, "2026-12-23");
  const pourTask = parsed.tasks.find((t) => t.rowNumber === 51);
  assert.deepEqual(pourTask.pourDateKeys, ["2026-12-29"]);
  assert.ok(parsed.tasks.find((t) => t.rowNumber === 14).runsPastWindow);
  assert.ok(!parsed.tasks.some((t) => t.rowNumber === 16), "completed rows are left out of the reports");
});

test("Matheson: page tags and bars (stored Finish, on hold, finished before the window)", () => {
  const start = S("2026-12-21");
  const onHold = core.describeMathesonActivity({ status: "On hold", startSerial: null }, start, NO_WORK);
  assert.deepEqual(onHold.tags, ["on-hold", "no-dates"]);
  assert.equal(onHold.needsAttention, false);
  const ongoing = core.describeMathesonActivity({ status: "Ongoing", startSerial: null }, start, NO_WORK);
  assert.equal(ongoing.needsAttention, true);
  // A stored Finish (weekend work) is kept rather than recomputed.
  const rebar = core.describeMathesonActivity({ status: "Planned", startSerial: S("2026-12-10"), duration: 5, finishSerial: S("2026-12-14") }, start, NO_WORK);
  assert.equal(rebar.finishSerial, S("2026-12-14"));
  assert.deepEqual(rebar.tags, ["finished-before"]);
  assert.equal(rebar.needsAttention, true);
  const pour = core.describeMathesonActivity({ status: "Planned", startSerial: S("2026-12-23"), duration: 1, finishSerial: null, pour: true }, start, NO_WORK);
  assert.deepEqual(pour.bars.map((b) => b.value).slice(0, 5), ["", "", "pour", "", ""]);
  const done = core.describeMathesonActivity({ status: "Complete", startSerial: S("2026-12-21"), duration: 2, finishSerial: null }, start, NO_WORK);
  assert.deepEqual(done.tags, ["complete"]);
  assert.deepEqual(done.bars.map((b) => b.value).slice(0, 3), ["complete", "complete", ""]);
});

test("Matheson: project line helpers", () => {
  const line = "Docksteader PRPS Reporting Station (2025-048), Matheson Constructors. Dec 11, 2026. No work Dec 25, Dec 28 or Jan 1.";
  assert.equal(core.rewriteNoWorkSentence(line, ["Jan 1"]), line.replace("No work Dec 25, Dec 28 or Jan 1.", "No work Jan 1."));
  assert.equal(core.rewriteNoWorkSentence(line, []), "Docksteader PRPS Reporting Station (2025-048), Matheson Constructors. Dec 11, 2026.");
  assert.equal(core.rewriteNoWorkSentence("Project X. Jan 8, 2027.", ["Feb 15"]), "Project X. Jan 8, 2027. No work Feb 15.");
  assert.equal(core.rewriteIssueDate(line, S("2026-12-18")), line.replace("Dec 11, 2026", "Dec 18, 2026"));
  assert.equal(core.formatLongDate(S("2027-01-03")), "Jan 3, 2027");
  assert.deepEqual(core.parseProjectLine(line), {
    projectName: "Docksteader PRPS Reporting Station (2025-048)",
    companyName: "Matheson Constructors",
    issueDateKey: "2026-12-11",
  });
  assert.deepEqual(core.parseProjectLine("Project X"), { projectName: "Project X", companyName: "", issueDateKey: null });
  assert.deepEqual(core.parseProjectLine(""), { projectName: "", companyName: "", issueDateKey: null });
});

test("Matheson: a sheet without three weeks of day columns gets a clear message", async () => {
  const ExcelJS = require("exceljs");
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet("Look-ahead Dec 14");
  ws.getRow(2).getCell(1).value = "3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027";
  ws.getRow(4).values = ["Zone", "Activity", "Action By", "Start", "Finish", "Work days", "Status", "Notes"];
  ws.getRow(6).getCell(1).value = "Generator";
  ws.getRow(7).values = ["Generator", "Set generator", "Englobe", null, null, null, "On hold", ""];
  const bytes = await wb.xlsx.writeBuffer();
  await assert.rejects(core.parseLookaheadForEditing(JSZip, bytes), /three weeks of day columns/);
});

test("Matheson: LibreOffice opens the written workbook and shows the same values", { skip: hasLibreOffice ? false : "LibreOffice is not installed", timeout: 120000 }, async () => {
  const out = await core.buildUpdatedWorkbook(JSZip, DEC_14, {
    windowStartDateKey: "2026-12-21",
    noWorkDateKeys: NO_WORK,
    rows: { 7: { start: "2026-12-21", days: "6", status: "Confirmed" } },
    newActivities: [{ headerRow: 11, name: "Set dock levelers", start: "2026-12-22", days: "2" }],
    newSections: [{ name: "Elev. East", activities: [{ name: "Install AVB", start: "2026-12-29", days: "4" }] }],
  });
  const tmp = fs.mkdtempSync(path.join(require("os").tmpdir(), "lookahead-matheson-"));
  try {
    const file = path.join(tmp, "out.xlsx");
    fs.writeFileSync(file, out.bytes);
    execFileSync("soffice", [`-env:UserInstallation=file://${tmp}/profile`, "--headless", "--convert-to", "csv", "--outdir", tmp, file], {
      timeout: 110000,
      stdio: "ignore",
    });
    const csv = fs.readFileSync(path.join(tmp, "out.csv"), "utf8");
    assert.match(csv, /3 Week Look Ahead Schedule - Dec 21, 2026 to Jan 10, 2027/);
    assert.match(csv, /Z1 East Wing - L1,Install pump and header,Superior,12\/21\/2026,12\/30\/2026,6,Confirmed/);
    assert.match(csv, /Z1 Loading Dock,Set dock levelers,,12\/22\/2026,12\/23\/2026,2,/);
    assert.match(csv, /Elev\. East,Install AVB,,12\/29\/2026,01\/04\/2027,4,/);
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});
