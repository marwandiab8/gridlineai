const test = require("node:test");
const assert = require("node:assert/strict");
const ExcelJS = require("exceljs");

const { buildWinterHeatWorkbook, publishLabourDailySummary, syncLabourEntryBilling, withdrawLabourDailySummary } = require("./labourBilling");

const approved = (byEmail = "boss@example.com", byName) => ({ status: "approved", byEmail, ...(byName ? { byName } : {}), at: new Date("2026-10-03T13:00:00Z") });

const ENTRIES = [
  {
    id: "shawn-1002", labourerName: "Shawn Jones", reportDateKey: "2026-10-02", projectSlug: "docksteader", minutesWorked: 540, review: approved(), workOn: "",
    lines: [{ code: "WH-HOARD-PREP", minutes: 300, text: "east side" }, { code: "WH-HOARD-LIFT", minutes: 60, text: "east windows", location: "Z1 East Wing - L2" }, { code: "OT-GEN", minutes: 180, text: "" }],
  },
  {
    id: "kevin-1001", labourerName: "Kevin Ashdown", reportDateKey: "2026-10-01", projectSlug: "docksteader", minutesWorked: 540, review: approved(), workOn: "",
    lines: [{ code: "OT-MAT", minutes: 180, text: "Rebar" }, { code: "GC-PROTECT", minutes: 300, text: "stairs" }, { code: "OT-GEN", minutes: 60, text: "" }],
  },
  {
    id: "kevin-1002", labourerName: "Kevin Ashdown", reportDateKey: "2026-10-02", projectSlug: "docksteader", minutesWorked: 600, review: approved(), workOn: "",
    lines: [{ code: "WH-SNOW", minutes: 120, text: "" }, { code: "WH-FUEL", minutes: 90, text: "" }, { code: "GC-HOUSE", minutes: 390, text: "" }],
  },
  // A line still needs a code: listed separately, counted nowhere. (Its "pending" is left from when entries
  // waited for approval; that alone no longer keeps an entry out.)
  { id: "shawn-1003", labourerName: "Shawn Jones", reportDateKey: "2026-10-03", projectSlug: "docksteader", minutesWorked: 540, review: { status: "pending" }, workOn: "9h rough carpentry", lines: [{ code: null, minutes: 540, text: "rough carpentry" }] },
  // Before the season, and an entry from before activity codes: neither is in the workbook.
  { id: "old", labourerName: "Shawn Jones", reportDateKey: "2026-09-30", minutesWorked: 540, review: approved(), lines: [{ code: "WH-SNOW", minutes: 540 }] },
  { id: "precode", labourerName: "Kevin Ashdown", reportDateKey: "2026-10-01", minutesWorked: 540, workOn: "9h general labour" },
];

async function load(buffer) {
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.load(buffer);
  return wb;
}

test("the Winter Heat workbook totals approved Winter Heat hours by day and labourer, as traceable formulas", async () => {
  const built = await buildWinterHeatWorkbook(ENTRIES, { projectSlug: "docksteader", seasonStartKey: "2026-10-01", now: new Date("2026-10-04T18:00:00Z") });
  assert.equal(built.winterHeatHours, 9.5); // Shawn 5 + 1, Kevin 2 + 1.5
  assert.equal(built.approvedEntries, 3);
  assert.equal(built.pendingEntries, 1);
  assert.equal(built.days, 2);

  const wb = await load(built.buffer);
  assert.deepEqual(wb.worksheets.map((s) => s.name), ["Daily Winter Heat", "By Labourer", "Detail", "Not Included"]);

  const daily = wb.getWorksheet("Daily Winter Heat");
  assert.deepEqual(daily.getRow(4).values.slice(1), ["Date", "Day", "Kevin Ashdown", "Shawn Jones", "Day total", "Running total"]);
  const value = (cell) => (cell.value && typeof cell.value === "object" && "result" in cell.value ? cell.value.result : cell.value);
  // A formula whose value is 0 is saved without a cached result (the file recalculates on open).
  const row = (n) => daily.getRow(n).values.slice(1).map((v) => (v && typeof v === "object" && "formula" in v ? (v.result ?? 0) : v));
  assert.deepEqual(row(5), ["2026-10-01", "Thu", 0, 0, 0, 0]);
  assert.deepEqual(row(6), ["2026-10-02", "Fri", 3.5, 6, 9.5, 9.5]);
  assert.deepEqual(row(7), ["Total", "", 3.5, 6, 9.5, ""]);
  assert.match(daily.getCell("C6").value.formula, /^SUMIFS\(Detail!\$K\$2:\$K\$10,Detail!\$A\$2:\$A\$10,\$A6,Detail!\$B\$2:\$B\$10,C\$4,Detail!\$C\$2:\$C\$10,"Winter Heat"\)$/);
  assert.equal(daily.getCell("F6").value.formula, "F5+E6");
  assert.equal(value(daily.getCell("E6")), 9.5);

  const detail = wb.getWorksheet("Detail");
  assert.equal(detail.rowCount, 10); // header + 9 lines
  assert.deepEqual(detail.getRow(1).values.slice(1, 12), ["Date", "Labourer", "Category", "Extra", "Keyword", "Code", "Activity", "Description", "Location", "Note", "Hours"]);
  const lift = detail.getRows(2, 9).find((r) => r.getCell(6).value === "WH-HOARD-LIFT");
  assert.equal(lift.getCell(5).value, "hoarding lift");
  assert.equal(lift.getCell(4).value, "Yes");
  assert.match(lift.getCell(8).value, /47 ft scissor lift/);
  assert.equal(lift.getCell(9).value, "Z1 East Wing - L2");
  assert.equal(lift.getCell(10).value, "east windows");
  assert.equal(lift.getCell(11).value, 1);
  assert.equal(lift.getCell(12).value, "boss@example.com", "no name known: the email");

  const byLabourer = wb.getWorksheet("By Labourer");
  assert.deepEqual(byLabourer.getRow(2).values.slice(1).map((v) => (v && typeof v === "object" ? v.result : v)), ["Kevin Ashdown", 3.5, 11.5, 4, 19]);

  const waiting = wb.getWorksheet("Not Included");
  assert.deepEqual(waiting.getRow(2).values.slice(1), ["2026-10-03", "Shawn Jones", 9, "needs an activity code", "9h rough carpentry", "shawn-1003"]);
  assert.equal(waiting.rowCount, 2);
});

test("the season starts on the day the extra work started (Oct 2), so earlier days aren't in the workbook", async () => {
  const built = await buildWinterHeatWorkbook(ENTRIES, { projectSlug: "docksteader" });
  const wb = await load(built.buffer);
  assert.equal(wb.getWorksheet("Daily Winter Heat").getCell("A5").value, "2026-10-02");
  assert.equal(built.approvedEntries, 2);
  assert.match(wb.getWorksheet("Daily Winter Heat").getCell("A2").value, /^Final hours from 2026-10-02\./);
});

test("Approved by shows the approver's name, from the review or from earlier Daily Summaries", async () => {
  const entries = [
    { ...ENTRIES[0], review: approved("marwandiab8@gmail.com", "Marwan Diab") },
    { ...ENTRIES[2], review: approved("Marwandiab8@gmail.com") },
  ];
  const built = await buildWinterHeatWorkbook(entries, { projectSlug: "docksteader", approverNames: { "marwandiab8@gmail.com": "Marwan Diab" } });
  const detail = (await load(built.buffer)).getWorksheet("Detail");
  const names = new Set(detail.getRows(2, detail.rowCount - 1).map((r) => r.getCell(12).value));
  assert.deepEqual([...names], ["Marwan Diab"]);
});

test("an empty season still produces a readable workbook", async () => {
  const built = await buildWinterHeatWorkbook([], { projectSlug: "docksteader" });
  const wb = await load(built.buffer);
  assert.equal(wb.getWorksheet("Daily Winter Heat").getCell("A5").value, "No final hours yet.");
});

function fakeStore() {
  const docs = new Map();
  const files = new Map();
  const db = {
    collection: () => ({
      doc: (id) => ({
        get: async () => ({ exists: docs.has(id), get: (k) => (docs.get(id) || {})[k] }),
        set: async (data) => { docs.set(id, data); },
        delete: async () => { docs.delete(id); },
      }),
    }),
  };
  const bucket = {
    file: (path) => ({
      save: async (data, options) => { files.set(path, { data, options }); },
      delete: async () => { files.delete(path); },
    }),
  };
  return { docs, files, db, bucket, FieldValue: { serverTimestamp: () => "now" } };
}

test("approving stores the day's Daily Summary; un-approving withdraws it", async () => {
  const store = fakeStore();
  const record = await publishLabourDailySummary({ ...store, entryId: "shawn-1002", entry: ENTRIES[0], supervisor: "Marwan Diab", approvedByEmail: "boss@example.com" });
  assert.equal(record.reportFileName, "Log_Shawn_Jones_2026-10-02.pdf");
  assert.equal(record.winterHeatHours, 6);
  assert.deepEqual(record.hoursByCategory, { "winter-heat": 6, "general-conditions": 0, other: 3 });
  const saved = store.files.get(record.storagePath);
  assert.equal(saved.options.contentType, "application/pdf");
  assert.equal(Buffer.from(saved.data).subarray(0, 5).toString(), "%PDF-");
  assert.equal(store.docs.get("daily-shawn-1002").type, "labourDailySummary");

  assert.equal(await withdrawLabourDailySummary({ ...store, entryId: "shawn-1002" }), true);
  assert.equal(store.docs.size, 0);
  assert.equal(store.files.size, 0);

  await assert.rejects(
    publishLabourDailySummary({ ...store, entryId: "shawn-1003", entry: ENTRIES[3] }),
    /not final and fully coded/,
  );
});

// Entries labourers save now: final as entered, no approval.
const FINAL_ENTRIES = [
  { id: "joseph-1003", labourerName: "Joseph Diab", reportDateKey: "2026-10-03", projectSlug: "docksteader", minutesWorked: 480, review: { status: "final" }, workOn: "8h snow", lines: [{ code: "WH-SNOW", minutes: 480, text: "" }] },
  { id: "wael-1003", labourerName: "Wael Ibrahim", reportDateKey: "2026-10-03", projectSlug: "docksteader", minutesWorked: 480, review: { status: "final" }, workOn: "8h rough carpentry", lines: [{ code: null, minutes: 480, text: "rough carpentry" }] },
];

test("a labourer's final entry counts without approval; a line with no code keeps it off, with the reason", async () => {
  const built = await buildWinterHeatWorkbook([ENTRIES[3], ...FINAL_ENTRIES], { projectSlug: "docksteader", now: new Date("2026-10-04T18:00:00Z") });
  assert.equal(built.winterHeatHours, 8);
  assert.equal(built.approvedEntries, 1);
  assert.equal(built.pendingEntries, 2);
  const wb = await load(built.buffer);
  const detail = wb.getWorksheet("Detail");
  assert.equal(detail.rowCount, 2);
  assert.equal(detail.getCell("B2").value, "Joseph Diab");
  assert.equal(detail.getCell("L2").value, "Final as entered");
  const waiting = wb.getWorksheet("Not Included");
  assert.deepEqual(waiting.getRows(2, 2).map((r) => [r.getCell(2).value, r.getCell(4).value]), [
    ["Shawn Jones", "needs an activity code"],
    ["Wael Ibrahim", "needs an activity code"],
  ]);
});

// A small in-memory Firestore and bucket for syncLabourEntryBilling: labourEntries queries and report docs.
function fakeFirestore(entries) {
  const data = { labourEntries: new Map(Object.entries(entries)), labourBillingReports: new Map() };
  const files = new Map();
  const query = (name, filters = []) => ({
    where: (field, op, value) => query(name, [...filters, [field, op, value]]),
    orderBy: () => query(name, filters),
    limit: () => query(name, filters),
    get: async () => {
      const docs = [...data[name].entries()]
        .filter(([, v]) => filters.every(([f, op, val]) => (op === "==" ? v[f] === val : op === ">=" ? v[f] >= val : op === "<=" ? v[f] <= val : false)))
        .map(([id, v]) => ({ id, exists: true, data: () => ({ ...v }), get: (k) => v[k] }));
      return { docs, size: docs.length, forEach: (fn) => docs.forEach(fn) };
    },
  });
  const db = {
    collection: (name) => ({
      ...query(name),
      doc: (id) => ({
        get: async () => ({ exists: data[name].has(id), get: (k) => (data[name].get(id) || {})[k] }),
        set: async (value) => { data[name].set(id, value); },
        delete: async () => { data[name].delete(id); },
      }),
    }),
  };
  const bucket = {
    file: (path) => ({
      save: async (bytes, options) => { files.set(path, { bytes, options }); },
      delete: async () => { files.delete(path); },
    }),
  };
  return { data, files, db, bucket, FieldValue: { serverTimestamp: () => "now" } };
}

test("a labourer's day saved as final gets its Daily Summary and updates the workbook, with no approval", async () => {
  const entry = FINAL_ENTRIES[0];
  const { id, ...stored } = entry;
  const store = fakeFirestore({ [id]: stored });
  const first = await syncLabourEntryBilling({ ...store, entryId: id, before: null, after: stored });
  assert.equal(first.skipped, false);
  assert.equal(first.dailySummary.winterHeatHours, 8);
  assert.equal(first.dailySummary.supervisor, null, "nobody approved it");
  assert.equal(first.dailySummary.approvedByEmail, null);
  assert.deepEqual(first.workbooks, ["docksteader"]);
  const workbook = store.data.labourBillingReports.get("winter-heat-docksteader");
  assert.equal(workbook.winterHeatHours, 8);
  assert.equal(workbook.approvedEntries, 1);
  assert.equal(store.data.labourBillingReports.get("daily-joseph-1003").type, "labourDailySummary");

  // A write that only touches timestamps changes nothing.
  const again = await syncLabourEntryBilling({ ...store, entryId: id, before: stored, after: { ...stored, updatedAt: "later" } });
  assert.equal(again.skipped, true);

  // A line losing its code takes the day off the report: its Daily Summary is withdrawn.
  const uncoded = { ...stored, lines: [{ code: null, minutes: 480, text: "" }] };
  store.data.labourEntries.set(id, uncoded);
  const off = await syncLabourEntryBilling({ ...store, entryId: id, before: stored, after: uncoded });
  assert.equal(off.withdrawn, true);
  assert.equal(store.data.labourBillingReports.has("daily-joseph-1003"), false);
  assert.equal(store.data.labourBillingReports.get("winter-heat-docksteader").winterHeatHours, 0);
  assert.equal(store.data.labourBillingReports.get("winter-heat-docksteader").pendingEntries, 1);
});

// Sent when entries still waited for approval, and never approved.
const OLD_PENDING = { id: "shawn-1004", labourerName: "Shawn Jones", reportDateKey: "2026-10-04", projectSlug: "docksteader", minutesWorked: 540, review: { status: "pending" }, workOn: "9h snow", lines: [{ code: "WH-SNOW", minutes: 540, text: "" }] };

test("an older entry that was never approved counts like any other", async () => {
  const built = await buildWinterHeatWorkbook([OLD_PENDING], { projectSlug: "docksteader", now: new Date("2026-10-05T18:00:00Z") });
  assert.equal(built.winterHeatHours, 9);
  assert.equal(built.approvedEntries, 1);
  assert.equal(built.pendingEntries, 0);
  const detail = (await load(built.buffer)).getWorksheet("Detail");
  assert.equal(detail.getCell("L2").value, "Final as entered");

  const { id, ...pending } = OLD_PENDING;
  const store = fakeFirestore({ [id]: pending });
  const saved = await syncLabourEntryBilling({ ...store, entryId: id, before: null, after: pending });
  assert.equal(saved.dailySummary.winterHeatHours, 9);
  assert.equal(saved.dailySummary.supervisor, null, "nobody approved it");
  assert.equal(store.data.labourBillingReports.get("daily-shawn-1004").type, "labourDailySummary");
});

test("marking an older pending entry final builds the Daily Summary it never had", async () => {
  const { id, ...pending } = OLD_PENDING;
  const final = { ...pending, review: { status: "final" } };
  const store = fakeFirestore({ [id]: final });
  const done = await syncLabourEntryBilling({ ...store, entryId: id, before: pending, after: final });
  assert.equal(done.skipped, false);
  assert.equal(done.dailySummary.winterHeatHours, 9);
  assert.deepEqual(done.workbooks, ["docksteader"]);
  assert.equal(store.data.labourBillingReports.get("winter-heat-docksteader").winterHeatHours, 9);
});
