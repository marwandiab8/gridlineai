// Tests for debriefTodos.js: checking what Debrief sends, the mirror documents, and what goes back.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { readSyncBody, planMirrorWrite, statusToSendBack, mirrorDocId } = require("./debriefTodos");

const OWNER = { email: "owner@example.com", phoneE164: "+15551234567", uid: "uid1" };
const TS = "SERVER_TIME";
const ITEM = {
  id: "todo1",
  conversationId: "conv1",
  conversationTitle: "Site meeting with ALC",
  conversationDate: "2026-12-10",
  kind: "mine",
  text: "Send the revised rebar drawings",
  owner: "Marwan",
  dueDate: "2026-12-18",
  dueText: "by Friday",
  priority: "high",
  quote: "I'll send the revised drawings by Friday",
  done: false,
};

test("readSyncBody keeps good items and refuses a body with no owner", () => {
  const body = readSyncBody({
    ownerEmail: "Owner@Example.com",
    uid: "uid1",
    items: [ITEM, { id: "bad id!", text: "x" }, { id: "t2", text: "" }],
    deletes: ["old1", "../x"],
    fullSnapshot: true,
  });
  assert.equal(body.ownerEmail, "owner@example.com");
  assert.deepEqual(body.items.map((item) => item.id), ["todo1"]);
  assert.deepEqual(body.deletes, ["old1"]);
  assert.equal(body.fullSnapshot, true);
  assert.throws(() => readSyncBody({ uid: "uid1" }), /ownerEmail/);
});

test("a new Debrief to-do becomes a home to-do with its source, date and link", () => {
  const plan = planMirrorWrite(null, readSyncBody({ ownerEmail: OWNER.email, uid: "uid1", items: [ITEM] }).items[0], OWNER, TS);
  assert.equal(plan.create, true);
  const d = plan.data;
  assert.equal(mirrorDocId("todo1"), "debrief_todo1");
  assert.equal(d.projectSlug, "home");
  assert.equal(d.status, "open");
  assert.equal(d.taskText, "Send the revised rebar drawings");
  assert.equal(d.priority, "p1");
  assert.equal(d.dueDateKey, "2026-12-18");
  assert.equal(d.dueBy, "2026-12-18T22:00:00.000Z");
  assert.equal(d.createdByPhone, OWNER.phoneE164);
  assert.equal(d.source, "debrief");
  assert.equal(d.sourceTitle, "Site meeting with ALC");
  assert.equal(d.sourceDate, "2026-12-10");
  assert.equal(d.sourceUrl, "https://debrief2027.web.app/c/conv1");
  assert.deepEqual(d.tags, ["debrief"]);
  assert.deepEqual(d.comments, []);
});

test("waiting-on items say who owes it", () => {
  const plan = planMirrorWrite(null, { ...ITEM, kind: "waiting_on", owner: "Ali", priority: "low" }, OWNER, TS);
  assert.equal(plan.data.taskText, "Waiting on Ali: Send the revised rebar drawings");
  assert.equal(plan.data.priority, "p3");
  assert.deepEqual(plan.data.tags, ["debrief", "waiting"]);
});

test("an unchanged item is not rewritten, and local edits survive a Debrief change elsewhere", () => {
  const first = planMirrorWrite(null, ITEM, OWNER, TS).data;
  assert.equal(planMirrorWrite(first, ITEM, OWNER, TS), null);
  // Marwan moved the date here; Debrief then changed only the wording.
  const edited = { ...first, dueDateKey: "2026-12-21", dueBy: "2026-12-21T22:00:00.000Z" };
  const plan = planMirrorWrite(edited, { ...ITEM, text: "Send revised rebar drawings to ALC" }, OWNER, TS);
  assert.equal(plan.create, false);
  assert.equal(plan.data.taskText, "Send revised rebar drawings to ALC");
  assert.equal("dueDateKey" in plan.data, false);
  assert.equal("status" in plan.data, false);
  // Checked off in Debrief: completed here too.
  const done = planMirrorWrite(first, { ...ITEM, done: true }, OWNER, TS);
  assert.equal(done.data.status, "completed");
});

test("completing or reopening here goes back to Debrief once", () => {
  const mirror = planMirrorWrite(null, ITEM, OWNER, TS).data;
  assert.equal(statusToSendBack(mirror), null);
  assert.deepEqual(statusToSendBack({ ...mirror, status: "completed" }), { uid: "uid1", todoId: "todo1", done: true });
  // After Debrief has it, debriefSynced.done matches and nothing more is sent.
  assert.equal(statusToSendBack({ ...mirror, status: "completed", debriefSynced: { ...mirror.debriefSynced, done: true } }), null);
  // Started is still not done.
  assert.equal(statusToSendBack({ ...mirror, status: "inprogress" }), null);
  // Not a Debrief item.
  assert.equal(statusToSendBack({ status: "completed", source: "dashboard" }), null);
});
