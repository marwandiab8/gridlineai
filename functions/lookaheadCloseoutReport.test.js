const test = require("node:test");
const assert = require("node:assert/strict");

const { classifyLookaheadDelta } = require("./lookaheadCloseoutReport");

test("classifyLookaheadDelta splits previous-week tasks into completed, ongoing, and delayed", () => {
  const previousSnapshot = {
    window: {
      startDateKey: "2026-04-13",
      endDateKey: "2026-05-01",
    },
    tasks: [
      {
        section: "Elevator Core",
        activity: "Install Rebar",
        actionBy: "ALC",
        scheduledDateKeys: ["2026-04-13"],
      },
      {
        section: "Phase 2/3",
        activity: "Excavate H-K 9-16",
        actionBy: "Coreydale",
        scheduledDateKeys: ["2026-04-16", "2026-04-17", "2026-04-20"],
      },
      {
        section: "FW & Piers",
        activity: "Pour Concrete",
        actionBy: "ALC",
        scheduledDateKeys: ["2026-04-16"],
      },
    ],
  };

  const currentParsed = {
    tasks: [
      {
        section: "Phase 2/3",
        activity: "Excavate H-K 9-16",
        actionBy: "Coreydale",
        scheduledDateKeys: ["2026-04-20", "2026-04-21"],
      },
      {
        section: "FW & Piers",
        activity: "Pour Concrete",
        actionBy: "ALC",
        scheduledDateKeys: ["2026-04-24"],
      },
    ],
  };

  const model = classifyLookaheadDelta(previousSnapshot, currentParsed);

  assert.equal(model.totalPlanned, 3);
  assert.equal(model.completed.length, 1);
  assert.equal(model.ongoing.length, 1);
  assert.equal(model.delayed.length, 1);
  assert.equal(model.completed[0].label, "Install Rebar");
  assert.equal(model.ongoing[0].label, "Excavate H-K 9-16");
  assert.equal(model.delayed[0].label, "Pour Concrete");
});

test("classifyLookaheadDelta reads the next Matheson look-ahead's Status: Complete is done, On hold and Delayed are delayed", () => {
  const previousSnapshot = {
    window: { startDateKey: "2026-12-07", endDateKey: "2026-12-27" },
    tasks: [
      { section: "Z1 Make Ready", activity: "Install shaft above walk-in cooler", actionBy: "Gemtec", scheduledDateKeys: ["2026-12-08", "2026-12-09"] },
      { section: "Z1 Loading Dock", activity: "Install channel", actionBy: "Alocon", scheduledDateKeys: ["2026-12-10"] },
      { section: "Z2 Admin - L1", activity: "Pour curbs on line H", actionBy: "Alocon", scheduledDateKeys: ["2026-12-11"] },
      { section: "Site", activity: "Ramp: pour mud slab", actionBy: "Alocon", scheduledDateKeys: ["2026-12-09"] },
    ],
  };
  const currentParsed = {
    tasks: [
      { section: "Z1 Make Ready", activity: "Install shaft above walk-in cooler", actionBy: "Gemtec", status: "Complete", completed: true, scheduledDateKeys: [] },
      { section: "Z1 Loading Dock", activity: "Install channel", actionBy: "Alocon", status: "On hold", onHold: true, notes: "waiting for C-Channel", scheduledDateKeys: [] },
      { section: "Z2 Admin - L1", activity: "Pour curbs on line H", actionBy: "Alocon", status: "Delayed", scheduledDateKeys: ["2026-12-16"] },
    ],
  };

  const model = classifyLookaheadDelta(previousSnapshot, currentParsed);

  assert.deepEqual(model.completed.map((item) => [item.label, item.reason || "dropped"]), [
    ["Install shaft above walk-in cooler", "marked-complete"],
    ["Ramp: pour mud slab", "dropped"],
  ]);
  assert.deepEqual(model.delayed.map((item) => [item.label, item.nextStatus]), [
    ["Install channel", "On hold"],
    ["Pour curbs on line H", "Delayed"],
  ]);
  assert.equal(model.ongoing.length, 0);
  assert.equal(model.delayed[0].nextNotes, "waiting for C-Channel");
});
