const test = require("node:test");
const assert = require("node:assert/strict");
const ExcelJS = require("exceljs");

const { dateKeyToSerial } = require("./lookaheadWeeklyCore");

const { createLookaheadFeedHandler, saveFeedLookahead } = require("./lookaheadFeed");

// A small look-ahead in the Matheson layout (title with the window, a Zone / Activity / … header, day labels,
// Start and Finish as Excel serials), as lookaheadSchedule.test.js builds it.
async function mathesonWorkbook() {
  const wb = new ExcelJS.Workbook();
  const ws = wb.addWorksheet("Look-ahead Dec 14");
  const letters = ["S", "M", "T", "W", "T", "F", "S"];
  const days = Array.from({ length: 21 }, (_, i) => new Date(Date.UTC(2026, 11, 14 + i)));
  ws.getRow(4).getCell(1).value = "3 Week Look Ahead Schedule - Dec 14, 2026 to Jan 3, 2027";
  ws.getRow(5).getCell(1).value = "Docksteader | Issued Dec 11, 2026 | No-work days: Dec 25, Jan 1";
  ws.getRow(6).values = ["Zone", "Activity", "Action By", "Start", "Finish", "Work days", "Status", "Notes"];
  ws.getRow(6).getCell(9).value = "Week of Dec 14";
  days.forEach((d, i) => { ws.getRow(7).getCell(9 + i).value = `${letters[d.getUTCDay()]}  ${d.getUTCDate()}`; });
  const rows = [
    ["Z1 East Wing - L1", "Frame interior walls", "Gemtec", "2026-12-14", "2026-12-18"],
    ["Z1 East Wing - L1", "Electrical rough-in", "O'Connor", "2026-12-14", "2026-12-23"],
    ["Z2 Admin - L1", "Board and tape", "Gemtec", "2026-12-21", "2026-12-31"],
    ["Roof B", "Install parapet", "Camio", "2026-12-16", "2026-12-18"],
    ["Site", "Snow clearing", "Matheson", "2026-12-14", "2026-12-15"],
    ["Site", "Deliver rooftop units", "Kolostat", "2026-12-29", "2026-12-29"],
  ];
  rows.forEach(([zone, name, by, start, finish], i) => {
    ws.getRow(8 + i).values = [zone, name, by, dateKeyToSerial(start), dateKeyToSerial(finish), 1, "Planned", ""];
  });
  return Buffer.from(await wb.xlsx.writeBuffer());
}

// projects/{slug}/lookaheadSchedules, enough for orderBy("updatedAt", "desc").limit(1) and doc().set (merge).
function fakeDb(snapshots = {}) {
  const docs = new Map(Object.entries(snapshots));
  const writes = [];
  let clock = 1000;
  const col = (pathKey) => ({
    doc: (id) => ({
      set: async (value, opts) => {
        const key = `${pathKey}/${id}`;
        writes.push(key);
        const stamped = Object.fromEntries(Object.entries(value).map(([k, v]) => [k, v && v.constructor && v.constructor.name.includes("Transform") ? (clock += 1) : v]));
        docs.set(key, opts && opts.merge ? { ...(docs.get(key) || {}), ...stamped } : stamped);
      },
      collection: (name) => col(`${pathKey}/${id}/${name}`),
    }),
    orderBy: () => ({
      limit: () => ({
        get: async () => {
          const rows = [...docs.entries()].filter(([k]) => k.startsWith(`${pathKey}/`) && !k.slice(pathKey.length + 1).includes("/"));
          rows.sort((a, b) => (b[1].updatedAt || 0) - (a[1].updatedAt || 0));
          const picked = rows.slice(0, 1).map(([k, v]) => ({ id: k.split("/").pop(), data: () => v }));
          return { empty: !picked.length, docs: picked };
        },
      }),
    }),
  });
  return { docs, writes, collection: (name) => col(name) };
}

const SCHEDULES = "projects/docksteader/lookaheadSchedules";

test("a look-ahead from the folder is saved as the project's latest, once per week", async () => {
  const MATHESON = await mathesonWorkbook();
  const db = fakeDb({
    [`${SCHEDULES}/uploaded-by-hand`]: { projectName: "Docksteader", window: { startDateKey: "2026-12-07", endDateKey: "2026-12-27" }, updatedAt: 10, tasks: [] },
  });
  const out = await saveFeedLookahead({ db, buffer: MATHESON, fileName: "Docksteader_3wk_lookahead_Dec14.xlsx", projectSlug: "docksteader" });
  assert.equal(out.status, 200);
  assert.deepEqual(out.body.window, { startDateKey: "2026-12-14", endDateKey: "2027-01-03" });
  assert.match(out.body.message, /^Saved \d+ activities, Dec 14 to Jan 3\. The assistant answers from this look-ahead now\.$/);
  const id = encodeURIComponent("lookahead-feed/docksteader/2026-12-14");
  const saved = db.docs.get(`${SCHEDULES}/${id}`);
  assert.equal(saved.source, "lookahead-feed");
  assert.equal(saved.projectSlug, "docksteader");
  assert.equal(saved.projectName, "Docksteader");
  assert.equal(saved.phoneE164, null);
  assert.equal(saved.fileName, "Docksteader_3wk_lookahead_Dec14.xlsx");
  assert.equal(saved.taskCount, out.body.taskCount);
  assert.equal(saved.tasks.length, 6);
  assert.deepEqual([saved.tasks[0].section, saved.tasks[0].activity, saved.tasks[0].actionBy, saved.tasks[0].startDate, saved.tasks[0].finishDate], ["Z1 East Wing - L1", "Frame interior walls", "Gemtec", "2026-12-14", "2026-12-18"]);
  assert.ok(saved.updatedAt > 10, "it is the latest, so the assistant answers from it");
  // Only look-ahead records are written: no report, no daily report document, nothing that texts anyone.
  assert.ok(db.writes.every((key) => key.startsWith(`${SCHEDULES}/`)), db.writes.join(", "));

  // The same week saved again replaces its record.
  await saveFeedLookahead({ db, buffer: MATHESON, fileName: "again.xlsx", projectSlug: "docksteader" });
  assert.equal([...db.docs.keys()].filter((k) => k.startsWith(`${SCHEDULES}/lookahead-feed`)).length, 1);
  assert.equal(db.docs.get(`${SCHEDULES}/${id}`).fileName, "again.xlsx");
});

test("an earlier week, or a file that isn't a look-ahead, is left alone", async () => {
  const MATHESON = await mathesonWorkbook();
  const db = fakeDb({ [`${SCHEDULES}/later`]: { projectName: "Docksteader", window: { startDateKey: "2026-12-21", endDateKey: "2027-01-10" }, updatedAt: 10, tasks: [] } });
  const older = await saveFeedLookahead({ db, buffer: MATHESON, fileName: "Dec14.xlsx", projectSlug: "docksteader" });
  assert.deepEqual([older.status, older.body.ok, older.body.code], [422, false, "older"]);
  assert.match(older.body.message, /already has the look-ahead for Dec 21; this one starts Dec 14/);
  const junk = await saveFeedLookahead({ db: fakeDb(), buffer: Buffer.from("not a workbook"), fileName: "x.xlsx", projectSlug: "docksteader" });
  assert.deepEqual([junk.status, junk.body.code], [422, "unreadable"]);
  const empty = await saveFeedLookahead({ db: fakeDb(), buffer: MATHESON, projectSlug: "docksteader", parse: async () => ({ window: { startDateKey: "2026-12-14", endDateKey: "2027-01-03" }, tasks: [{ activity: "one" }] }) });
  assert.deepEqual([empty.status, empty.body.code], [422, "not-a-lookahead"]);
  assert.deepEqual(db.writes, []);
});

function call(handler, req) {
  return new Promise((resolve) => {
    const res = { headers: {}, code: 200, set(k, v) { this.headers[k] = v; return this; }, status(c) { this.code = c; return this; }, json(body) { resolve({ status: this.code, body }); } };
    handler(req, res);
  });
}

test("only Site Logistics' server can send a look-ahead, and only for a site that is a project here", async () => {
  const MATHESON = await mathesonWorkbook();
  const db = fakeDb();
  const seen = [];
  const handler = (verify) => createLookaheadFeedHandler({ db, logger: { info() {}, warn() {}, error() {} }, audience: () => "https://example.test/lookaheadFeedIngest", verify: async (req, aud) => (seen.push(aud), verify) });
  const req = { method: "POST", rawBody: MATHESON, headers: { "x-file-name": encodeURIComponent("Dec 14 look-ahead.xlsx"), "x-site-id": "abc", "x-site-name": "Docksteader" } };
  assert.equal((await call(handler(true), { ...req, method: "GET" })).status, 405);
  const refused = await call(handler(false), req);
  assert.deepEqual([refused.status, refused.body.code], [401, "unauthorized"]);
  assert.deepEqual(db.writes, []);
  assert.equal(seen[0], "https://example.test/lookaheadFeedIngest", "the token must be for this endpoint");
  const stranger = await call(handler(true), { ...req, headers: { ...req.headers, "x-site-name": "Some other site" } });
  assert.deepEqual([stranger.status, stranger.body.code], [422, "no-project"]);
  assert.deepEqual([(await call(handler(true), { ...req, rawBody: undefined })).status, (await call(handler(true), { ...req, rawBody: Buffer.alloc(16 * 1024 * 1024) })).status], [400, 413]);
  const ok = await call(handler(true), req);
  assert.equal(ok.status, 200);
  assert.equal(ok.body.projectSlug, "docksteader");
  assert.equal(db.docs.get(`${SCHEDULES}/${encodeURIComponent("lookahead-feed/docksteader/2026-12-14")}`).fileName, "Dec 14 look-ahead.xlsx");
});
