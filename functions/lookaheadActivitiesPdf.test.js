const test = require("node:test");
const assert = require("node:assert/strict");

const { buildActivitiesReportModel } = require("./lookaheadActivitiesPdf");

test("buildActivitiesReportModel organizes sections and milestone summaries", () => {
  const model = buildActivitiesReportModel({
    companyName: "Matheson",
    projectName: "Docksteader Paramedic Station",
    window: {
      startDateKey: "2026-04-20",
      endDateKey: "2026-04-24",
    },
    tasks: [
      {
        section: "FW & Piers",
        activity: "Install Forms",
        actionBy: "ALC",
        scheduledDateKeys: ["2026-04-20", "2026-04-21", "2026-04-22"],
      },
      {
        section: "FW & Piers",
        activity: "Pour Concrete - Balance Phase 1 FW & Piers",
        actionBy: "ALC",
        scheduledDateKeys: ["2026-04-24"],
      },
      {
        section: "Structural Steel Phase 1",
        activity: "Start Erecting Steel at Stair D",
        actionBy: "SteelCon",
        scheduledDateKeys: ["2026-04-22"],
      },
      {
        section: "Balance Phase 1 - Waterproofing & Backfills",
        activity: "Install Waterproofing Line 4 between L and O",
        actionBy: "SRWP",
        scheduledDateKeys: ["2026-04-20", "2026-04-21"],
      },
    ],
  });

  assert.equal(model.companyName, "Matheson");
  assert.match(model.activityHeadline, /Steel Erection Begins/);
  assert.match(model.activityHeadline, /Critical Concrete Pours/);
  assert.equal(model.progressLine, "0 / 4 Tasks (0%)");
  assert.equal(model.daysLine, "0 / 4 days (0%)");
  assert.equal(model.criticalPathItems.length, 1);
  assert.match(model.criticalPathItems[0], /Pour Concrete/);
  assert.ok(model.sections.some((section) => section.section === "FW & Piers"));
  assert.ok(model.sections.some((section) => section.section === "Structural Steel Phase 1"));
  assert.ok(model.weekGoalItems.includes("2 ALC tasks"));
  assert.ok(
    model.coordinationItems.some((item) => /Steel erection starts/i.test(item)),
    "expected steel coordination note"
  );
  assert.ok(
    model.coordinationItems.some((item) => /Waterproofing drives follow-on work/i.test(item)),
    "expected waterproofing coordination note"
  );
});

test("the Activities report reads the Matheson 3 Week Look Ahead: P pour days, status, notes and no-work days", async () => {
  const fs = require("fs");
  const path = require("path");
  const { PDFDocument } = require("pdf-lib");
  const { parseLookaheadWorkbookBuffer } = require("./lookaheadSchedule");
  const { renderActivitiesPdf } = require("./lookaheadActivitiesPdf");
  const parsed = await parseLookaheadWorkbookBuffer(
    fs.readFileSync(path.join(__dirname, "testdata", "lookahead", "matheson-december-14-2026.xlsx")),
    { fileName: "matheson-december-14-2026.xlsx", includeCompleted: false }
  );
  const input = {
    companyName: "Matheson Constructors",
    projectName: "Docksteader PRPS Reporting Station (2025-048)",
    window: parsed.window,
    tasks: parsed.tasks,
    noWorkDateKeys: parsed.noWorkDateKeys,
  };
  const model = buildActivitiesReportModel(input);

  // Every "P" day, in date order, not only activities named "Pour concrete".
  assert.equal(model.criticalPathItems.length, 10);
  assert.equal(model.criticalPathItems[0], "Wed, Dec 16: Form and pour curbs for loading dock - Z1 East Wing - L1");
  assert.equal(model.criticalPathItems[9], "Tue, Dec 29: Pour concrete topping - Z2 Admin - L1");
  assert.match(model.activityHeadline, /Critical Concrete Pours/);

  const lines = model.sections.flatMap((section) => section.items);
  const pump = lines.find((line) => line.startsWith("Install pump and header"));
  assert.match(pump, /\(Superior\) - On hold\. Note: waiting to receive Pump/);
  const curbs = lines.find((line) => line.startsWith("Form and pour curbs for loading dock"));
  assert.match(curbs, /\[Wed, Dec 16\] \(Alocon\) \[CRITICAL\]/);
  assert.doesNotMatch(curbs, / - Planned/, "Planned is the default and isn't repeated");
  const dockWall = lines.find((line) => line.startsWith("Install masonry loading dock wall"));
  assert.match(dockWall, /\[Mon, Dec 21 onward\] \(Legacy\) - Confirmed/, "no Finish: the work runs past the window");

  assert.ok(model.coordinationItems.includes("No work Fri Dec 25, Mon Dec 28 and Fri Jan 1."), model.coordinationItems.join("\n"));
  assert.ok(model.coordinationItems.some((item) => item.startsWith("Pours on Wed Dec 16 (7), Wed Dec 23 (2) and Tue Dec 29.")));
  assert.ok(model.coordinationItems.some((item) => /^On hold or delayed: Install pump and header \(Superior\)/.test(item)));

  const pdf = await PDFDocument.load(await renderActivitiesPdf({ title: "Activities from 2026-12-14 to 2027-01-03", ...input }));
  assert.ok(pdf.getPageCount() >= 2);
});
