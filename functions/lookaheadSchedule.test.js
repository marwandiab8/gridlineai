const { test } = require("node:test");
const assert = require("node:assert/strict");
const ExcelJS = require("exceljs");
const {
  inferDateColumns,
  parseLookaheadWorksheet,
  parseCliArgs,
} = require("./lookaheadSchedule");

function buildWorksheet() {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet("3 Weeks Look Ahead Schedule");

  ws.getRow(1).values = [
    "Schedule",
    "",
    "",
    "",
    "",
    "",
    "Monday",
    "Tuesday",
    "Wednesday",
  ];
  ws.getRow(3).values = [
    "Activities",
    "Condition keep hidden",
    "Action By",
    "Duration",
    "Start",
    "Finish",
    new Date("2026-04-20T00:00:00Z"),
    new Date("2026-04-21T00:00:00Z"),
    new Date("2026-04-22T00:00:00Z"),
  ];
  ws.getRow(4).values = ["Activities", "", "Action By", "Duration", "Start", "Finish", "M", "T", "W"];

  ws.getRow(5).getCell(1).value = "Toe Walls";

  ws.getRow(6).values = [
    "Install forms",
    "",
    "ALC",
    3,
    new Date("2026-04-20T00:00:00Z"),
    new Date("2026-04-22T00:00:00Z"),
    { formula: "x", result: "l" },
    { formula: "x", result: "l" },
    { formula: "x", result: "n" },
  ];

  ws.getRow(7).values = [
    "Pour concrete",
    "",
    "ALC",
    1,
    new Date("2026-04-22T00:00:00Z"),
    new Date("2026-04-22T00:00:00Z"),
    "",
    "",
    { formula: "x", result: "n" },
  ];
  ws.getRow(7).hidden = true;

  ws.getRow(8).values = [
    "Completed task",
    "complete",
    "Coreydale",
    2,
    new Date("2026-04-20T00:00:00Z"),
    new Date("2026-04-21T00:00:00Z"),
    { formula: "x", result: "l" },
    { formula: "x", result: "n" },
    "",
  ];

  ws.getRow(9).values = [
    "Old task",
    "",
    "Matheson",
    2,
    new Date("2026-04-01T00:00:00Z"),
    new Date("2026-04-05T00:00:00Z"),
    "",
    "",
    "",
  ];

  return ws;
}

test("inferDateColumns reads the schedule window from row 3", () => {
  const ws = buildWorksheet();
  const columns = inferDateColumns(ws);
  assert.deepEqual(
    columns.map((item) => item.dateKey),
    ["2026-04-20", "2026-04-21", "2026-04-22"]
  );
});

test("parseLookaheadWorksheet groups tasks under the latest section and keeps hidden rows by default", () => {
  const ws = buildWorksheet();
  const parsed = parseLookaheadWorksheet(ws);
  assert.equal(parsed.taskCount, 2);
  assert.equal(parsed.tasks[0].section, "Toe Walls");
  assert.equal(parsed.tasks[0].activity, "Install forms");
  assert.deepEqual(parsed.tasks[0].scheduledDateKeys, [
    "2026-04-20",
    "2026-04-21",
    "2026-04-22",
  ]);
  assert.equal(parsed.tasks[1].hidden, true);
});

test("parseLookaheadWorksheet can exclude hidden and completed rows", () => {
  const ws = buildWorksheet();
  const parsed = parseLookaheadWorksheet(ws, {
    includeHidden: false,
    includeCompleted: false,
  });
  assert.equal(parsed.taskCount, 1);
  assert.equal(parsed.tasks[0].activity, "Install forms");
});

test("parseCliArgs supports json and window flags", () => {
  const args = parseCliArgs([
    "/tmp/file.xlsx",
    "--json",
    "--visible-only",
    "--start",
    "2026-04-21",
    "--end",
    "2026-04-22",
  ]);
  assert.deepEqual(args, {
    filePath: "/tmp/file.xlsx",
    format: "json",
    includeHidden: false,
    includeCompleted: false,
    startDateKey: "2026-04-21",
    endDateKey: "2026-04-22",
    companyName: "",
    projectName: "",
  });
});

// ---------------------------------------------------------------------------
// Matheson-branded 3 Week Look Ahead layout. Built from the described Dec 14, 2026
// file (row 4 title, row 5 no-work days, row 6 headers, row 7 "M  14" day labels,
// Start/Finish as Excel serials); a stand-in until the real workbook is in testdata.
// ---------------------------------------------------------------------------
const { dateKeyToSerial } = require("./lookaheadWeeklyCore");
const { parseLookaheadWorkbookBuffer, formatCrewscopeStyleSummary, parseTitleRange, parseNoWorkDays } =
  require("./lookaheadSchedule");

const DAY_LETTERS = ["S", "M", "T", "W", "T", "F", "S"];
function mathesonDays() {
  const out = [];
  for (let i = 0; i < 21; i += 1) {
    const d = new Date(Date.UTC(2026, 11, 14 + i));
    out.push({ key: d.toISOString().slice(0, 10), label: `${DAY_LETTERS[d.getUTCDay()]}  ${d.getUTCDate()}`, dom: d.getUTCDate() });
  }
  return out;
}

function buildMathesonWorkbook() {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet("Look-ahead Dec 14");
  const days = mathesonDays();
  const serial = (key) => dateKeyToSerial(key);
  ws.getRow(3).getCell(25).value = "Planned";
  ws.getRow(3).getCell(26).value = "Complete";
  ws.getRow(3).getCell(27).value = "Pour";
  ws.getRow(4).getCell(1).value = "3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027";
  ws.getRow(5).getCell(1).value =
    "Docksteader Paramedic Station | Issued Dec 11, 2026 | No-work days: Dec 25, Dec 28, Jan 1";
  ws.getRow(6).values = ["Zone", "Activity", "Action By", "Start", "Finish", "Work days", "Status", "Notes"];
  ws.getRow(6).getCell(9).value = "Week of Dec 14";
  ws.getRow(6).getCell(16).value = "Week of Dec 21";
  ws.getRow(6).getCell(23).value = "Week of Dec 28";
  days.forEach((d, i) => { ws.getRow(7).getCell(9 + i).value = d.label; });

  let r = 8;
  const section = (zone) => {
    ws.getRow(r).getCell(1).value = zone;
    days.forEach((d, i) => { ws.getRow(r).getCell(9 + i).value = d.dom; });
    r += 1;
  };
  const activity = (zone, name, by, start, finish, workDays, status, notes, marks = {}) => {
    const row = ws.getRow(r);
    row.values = [zone, name, by, start ? serial(start) : null, finish ? serial(finish) : null, workDays, status, notes];
    for (const [key, mark] of Object.entries(marks)) row.getCell(9 + days.findIndex((d) => d.key === key)).value = mark;
    r += 1;
    return row;
  };
  section("Z1 East Wing - L1");
  activity("Z1 East Wing - L1", "Frame interior walls", "Gregor", "2026-12-14", "2026-12-18", 5, "Planned", "");
  activity("Z1 East Wing - L1", "Pour SOG infill", "Norbec", "2026-12-16", "2026-12-16", 1, "Confirmed", "Pump booked",
    { "2026-12-16": "P" });
  section("Z2 Admin - L1/L2/L3");
  activity("Z2 Admin - L1/L2/L3", "Rough-in inspections", "All MEP trades", null, null, null, "Ongoing", "");
  activity("Z2 Admin - L1/L2/L3", "Exterior cladding", "Triumph Cladding", "2026-12-21", "2027-01-15", 15, "Ongoing", "",
    { "2027-01-01": "", "2027-01-03": ">" });
  section("Generator");
  activity("Generator", "Set generator", "Englobe", null, null, null, "On hold", "Waiting on pad sign-off");
  section("Vault & Transformer");
  activity("Vault & Transformer", "Vault backfill", "Norbec", "2026-12-22", "2026-12-29", 4, "Planned", "");
  activity("Vault & Transformer", "Old shoring removal", "Norbec", "2026-11-02", "2026-11-06", 5, "Planned", "");
  section("Site");
  activity("Site", "Snow clearing", "Matheson", "2026-12-14", "2026-12-15", 2, "Complete", "");
  const hidden = activity("Site", "Hidden row", "Matheson", "2026-12-14", "2026-12-14", 1, "Planned", "");
  hidden.hidden = true;
  return wb;
}

async function parseMatheson(options = {}) {
  const buffer = await buildMathesonWorkbook().xlsx.writeBuffer();
  return parseLookaheadWorkbookBuffer(buffer, { fileName: "Dec 14 look-ahead.xlsx", ...options });
}

test("parseTitleRange and parseNoWorkDays read the Matheson title and project lines", () => {
  assert.deepEqual(parseTitleRange("3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027"), {
    startDateKey: "2026-12-14",
    endDateKey: "2027-01-03",
  });
  assert.deepEqual(parseTitleRange("Look Ahead - Dec 14 to Jan 3, 2027"), {
    startDateKey: "2026-12-14",
    endDateKey: "2027-01-03",
  });
  assert.deepEqual(
    parseNoWorkDays("Issued Dec 11, 2026 | No-work days: Dec 25, Dec 28, Jan 1", {
      startDateKey: "2026-12-14",
      endDateKey: "2027-01-03",
    }),
    ["2026-12-25", "2026-12-28", "2027-01-01"]
  );
});

test("Matheson layout: window, day columns and no-work days", async () => {
  const parsed = await parseMatheson();
  assert.equal(parsed.layout, "matheson");
  assert.equal(parsed.worksheetName, "Look-ahead Dec 14");
  assert.deepEqual(parsed.window, { startDateKey: "2026-12-14", endDateKey: "2027-01-03" });
  assert.equal(parsed.dateColumns.length, 21);
  assert.equal(parsed.dateColumns[0].columnNumber, 9);
  assert.equal(parsed.dateColumns[0].dateKey, "2026-12-14");
  assert.equal(parsed.dateColumns[20].dateKey, "2027-01-03");
  assert.deepEqual(parsed.noWorkDateKeys, ["2026-12-25", "2026-12-28", "2027-01-01"]);
});

test("Matheson layout: sections, trades, statuses and undated rows", async () => {
  const parsed = await parseMatheson();
  const byName = Object.fromEntries(parsed.tasks.map((t) => [t.activity, t]));
  assert.deepEqual(
    parsed.tasks.map((t) => t.activity),
    ["Frame interior walls", "Pour SOG infill", "Rough-in inspections", "Exterior cladding", "Set generator", "Vault backfill", "Hidden row"]
  );
  assert.equal(byName["Frame interior walls"].section, "Z1 East Wing - L1");
  assert.equal(byName["Frame interior walls"].actionBy, "Gregor");
  assert.equal(byName["Frame interior walls"].startDate, "2026-12-14");
  assert.equal(byName["Frame interior walls"].finishDate, "2026-12-18");
  assert.equal(byName["Frame interior walls"].durationDays, 5);
  assert.deepEqual(byName["Frame interior walls"].scheduledDateKeys,
    ["2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"]);
  assert.equal(byName["Pour SOG infill"].status, "Confirmed");
  assert.equal(byName["Pour SOG infill"].notes, "Pump booked");
  assert.deepEqual(byName["Pour SOG infill"].pourDateKeys, ["2026-12-16"]);
  assert.equal(byName["Rough-in inspections"].actionBy, "All MEP trades");
  assert.equal(byName["Rough-in inspections"].startDate, null);
  assert.equal(byName["Set generator"].section, "Generator");
  assert.equal(byName["Set generator"].onHold, true);
  assert.equal(byName["Set generator"].startDate, null);
  assert.equal(byName["Vault backfill"].section, "Vault & Transformer");
  // Dec 25 and Dec 28 are no-work days, the 26th/27th a weekend.
  assert.deepEqual(byName["Vault backfill"].scheduledDateKeys, ["2026-12-22", "2026-12-23", "2026-12-24", "2026-12-29"]);
  assert.equal(byName["Exterior cladding"].runsPastWindow, true);
  // The ">" in the Sun Jan 3 column is a mark, not a work day: the bar ends on the last work day, Dec 31.
  assert.equal(byName["Exterior cladding"].scheduledDateKeys.at(-1), "2026-12-31");
  assert.ok(!byName["Exterior cladding"].scheduledDateKeys.includes("2027-01-03"));
  assert.ok(!byName["Exterior cladding"].scheduledDateKeys.includes("2027-01-01"));
  assert.ok(!byName["Exterior cladding"].scheduledDateKeys.includes("2027-01-02"));
});

test("Matheson layout: completed, hidden and out-of-window rows follow the usual options", async () => {
  const visible = await parseMatheson({ includeHidden: false });
  assert.ok(!visible.tasks.some((t) => t.activity === "Hidden row"));
  assert.ok(!visible.tasks.some((t) => t.activity === "Snow clearing"));
  assert.ok(!visible.tasks.some((t) => t.activity === "Old shoring removal"));
  const withCompleted = await parseMatheson({ includeCompleted: true });
  const done = withCompleted.tasks.find((t) => t.activity === "Snow clearing");
  assert.equal(done.completed, true);
  const firstWeek = await parseMatheson({ startDateKey: "2026-12-14", endDateKey: "2026-12-20" });
  assert.deepEqual(firstWeek.window, { startDateKey: "2026-12-14", endDateKey: "2026-12-20" });
  assert.ok(!firstWeek.tasks.some((t) => t.activity === "Vault backfill"));
  assert.ok(firstWeek.tasks.some((t) => t.activity === "Set generator"));
});

test("Matheson layout: the progress summary lists pours on the critical path", async () => {
  const summary = formatCrewscopeStyleSummary(await parseMatheson());
  assert.match(summary, /Progress Update: Week of Dec 14–Jan 3/);
  assert.match(summary, /CRITICAL PATH\n\[Pour Wed, Dec 16\] Pour SOG infill – Z1 East Wing - L1/);
  assert.match(summary, /Vault & Transformer:\n- Vault backfill .*\(Norbec\)/);
  assert.match(summary, /- Set generator \(Englobe\) – On hold/);
});

// The real Dec 14 Matheson workbook marks work running past the window with "›" (not ">") in the last day
// column, a Sunday, and some of those rows have a Start but no Finish.
test("Matheson layout: a '›' row with no Finish runs to the window's last work day", async () => {
  const wb = buildMathesonWorkbook();
  const ws = wb.getWorksheet("Look-ahead Dec 14");
  const row = ws.getRow(ws.rowCount + 1);
  row.values = ["Z1 Loading Dock", "Install masonry loading dock wall", "Legacy", dateKeyToSerial("2026-12-21"), null, null, "Confirmed", "Start Mon Dec 21"];
  row.getCell(9 + 20).value = "›"; // Sun Jan 3
  const parsed = await parseLookaheadWorkbookBuffer(await wb.xlsx.writeBuffer());
  const wall = parsed.tasks.find((t) => t.activity === "Install masonry loading dock wall");
  assert.equal(wall.runsPastWindow, true);
  assert.equal(wall.finishDate, null);
  // Dec 25 and 28 and Jan 1 are no-work days; Jan 2 and 3 are the weekend.
  assert.deepEqual(wall.scheduledDateKeys,
    ["2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24", "2026-12-29", "2026-12-30", "2026-12-31"]);
  const summary = formatCrewscopeStyleSummary(parsed);
  assert.doesNotMatch(summary, /Sun, Jan 3\]/);
});

// The real workbook's logo drawing is written without the xdr: prefix, which stops ExcelJS 4.4 with
// "Cannot read properties of undefined (reading 'anchors')". Rebuild that drawing the same way.
async function withUnprefixedLogo(buffer) {
  const JSZip = require("jszip");
  const zip = await JSZip.loadAsync(buffer);
  const sheetPath = "xl/worksheets/sheet1.xml";
  const sheetXml = await zip.file(sheetPath).async("string");
  zip.file(sheetPath, sheetXml.replace("</worksheet>",
    '<drawing xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:id="rIdLogo"/></worksheet>'));
  const relsPath = "xl/worksheets/_rels/sheet1.xml.rels";
  const rel = '<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/drawing" Target="/xl/drawings/drawing1.xml" Id="rIdLogo"/>';
  const relsXml = zip.file(relsPath)
    ? (await zip.file(relsPath).async("string")).replace("</Relationships>", `${rel}</Relationships>`)
    : `<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">${rel}</Relationships>`;
  zip.file(relsPath, relsXml);
  zip.file("xl/drawings/drawing1.xml",
    '<wsDr xmlns="http://schemas.openxmlformats.org/drawingml/2006/spreadsheetDrawing"><oneCellAnchor><from><col>0</col><colOff>0</colOff><row>0</row><rowOff>0</rowOff></from><ext cx="2266950" cy="381000"/><pic><nvPicPr><cNvPr id="1" name="Image 1" descr="Picture"/><cNvPicPr/></nvPicPr><blipFill><a:blip xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" r:embed="rId1"/></blipFill><spPr/></pic><clientData/></oneCellAnchor></wsDr>');
  zip.file("xl/drawings/_rels/drawing1.xml.rels",
    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="/xl/media/image1.png" Id="rId1"/></Relationships>');
  zip.file("xl/media/image1.png", Buffer.from("89504e470d0a1a0a", "hex"));
  return zip.generateAsync({ type: "nodebuffer" });
}

test("Matheson layout: a workbook whose logo ExcelJS can't read still parses", async () => {
  const buffer = await withUnprefixedLogo(await buildMathesonWorkbook().xlsx.writeBuffer());
  await assert.rejects(new ExcelJS.Workbook().xlsx.load(buffer), /anchors/); // the ExcelJS failure is still there
  const parsed = await parseLookaheadWorkbookBuffer(buffer);
  assert.equal(parsed.layout, "matheson");
  assert.deepEqual(parsed.window, { startDateKey: "2026-12-14", endDateKey: "2027-01-03" });
  assert.ok(parsed.tasks.some((t) => t.activity === "Frame interior walls" && t.section === "Z1 East Wing - L1"));
  assert.ok(!parsed.tasks.some((t) => t.activity === "Activity" || t.activity === "Zone"));
});

test("a workbook that isn't an .xlsx at all still reports ExcelJS's own error", async () => {
  await assert.rejects(parseLookaheadWorkbookBuffer(Buffer.from("not a workbook")));
});
