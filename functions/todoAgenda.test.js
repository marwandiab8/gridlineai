// Tests for todoAgenda.js: Toronto dates, one-message capture, list slices and numbered replies.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const a = require("./todoAgenda");

const NOW = new Date("2026-12-12T15:00:00Z"); // Saturday Dec 12, 10:00 in Toronto

test("Toronto dates: wall-clock times survive the DST change and late-evening UTC", () => {
  assert.equal(a.torontoWallTimeToIso("2026-07-01", 17), "2026-07-01T21:00:00.000Z");
  assert.equal(a.torontoWallTimeToIso("2026-12-18", 17), "2026-12-18T22:00:00.000Z");
  // 9 pm in Toronto is already the next day in UTC; it still counts as the Toronto day.
  assert.equal(a.torontoDateKey(new Date("2026-12-13T02:00:00Z")), "2026-12-12");
  assert.equal(a.todoDueKey({ dueBy: "2026-12-13T02:00:00Z" }), "2026-12-12");
  assert.equal(a.todoDueKey({ dueDateKey: "2026-12-20", dueBy: "2026-12-13T02:00:00Z" }), "2026-12-20");
});

test("one message gives the task, due day, time, priority and tags", () => {
  assert.deepEqual(a.parseTodoQuickCapture("call Ali about the rebar by Friday 3pm p1 @site", NOW), {
    taskText: "call Ali about the rebar",
    dueDateKey: "2026-12-18",
    dueBy: "2026-12-18T20:00:00.000Z",
    priority: "p1",
    tags: ["site"],
  });
  assert.equal(a.parseTodoQuickCapture("buy salt tomorrow", NOW).dueDateKey, "2026-12-13");
  assert.equal(a.parseTodoQuickCapture("order rebar Dec 15", NOW).dueDateKey, "2026-12-15");
  assert.equal(a.parseTodoQuickCapture("send RFI on 2026-12-20", NOW).taskText, "send RFI");
  assert.equal(a.parseTodoQuickCapture("fix gate next week urgent", NOW).priority, "p1");
  assert.equal(a.parseTodoQuickCapture("review drawings next friday", NOW).dueDateKey, "2026-12-18");
  // A weekday in the middle of the task is part of the task.
  const notes = a.parseTodoQuickCapture("email the Monday meeting notes", NOW);
  assert.equal(notes.taskText, "email the Monday meeting notes");
  assert.equal(notes.dueBy, null);
  // A time alone means the next time that clock time comes round.
  assert.equal(a.parseTodoQuickCapture("pay invoice at 9am", NOW).dueDateKey, "2026-12-13");
  assert.equal(a.parseTodoQuickCapture("pay invoice at 4pm", NOW).dueDateKey, "2026-12-12");
});

test("list requests: which slice", () => {
  assert.deepEqual(a.parseTodoAgendaWhen("todos", NOW), { kind: "all" });
  assert.deepEqual(a.parseTodoAgendaWhen("todos today", NOW), { kind: "day", key: "2026-12-12" });
  assert.deepEqual(a.parseTodoAgendaWhen("todos dec 1", NOW), { kind: "day", key: "2026-12-01" });
  assert.deepEqual(a.parseTodoAgendaWhen("late todos", NOW), { kind: "overdue" });
  assert.deepEqual(a.parseTodoAgendaWhen("todos this week", NOW), {
    kind: "week",
    fromKey: "2026-12-12",
    toKey: "2026-12-13",
  });
  assert.deepEqual(a.parseTodoAgendaWhen("todos next week", NOW), {
    kind: "week",
    fromKey: "2026-12-14",
    toKey: "2026-12-20",
  });
  assert.equal(a.isOnlyListWords("what to-dos do I have on Friday?"), true);
  assert.equal(a.isOnlyListWords("call bob today"), false);
});

test("numbered replies", () => {
  assert.deepEqual(a.parseTodoNumberAction("done 2"), { action: "completed", numbers: [2] });
  assert.deepEqual(a.parseTodoNumberAction("2 done"), { action: "completed", numbers: [2] });
  assert.deepEqual(a.parseTodoNumberAction("close 2 and 4"), { action: "completed", numbers: [2, 4] });
  assert.deepEqual(a.parseTodoNumberAction("Mark 3 as done."), { action: "completed", numbers: [3] });
  assert.deepEqual(a.parseTodoNumberAction("start 1"), { action: "inprogress", numbers: [1] });
  assert.deepEqual(a.parseTodoNumberAction("reopen 2"), { action: "open", numbers: [2] });
  assert.equal(a.parseTodoNumberAction("done"), null);
  assert.equal(a.parseTodoNumberAction("done with the rebar"), null);
  assert.deepEqual(a.lastListIds({ ids: ["x", "y"], atMs: NOW.getTime() - 1000 }, NOW.getTime()), ["x", "y"]);
  assert.equal(a.lastListIds({ ids: ["x"], atMs: NOW.getTime() - a.LAST_LIST_TTL_MS - 1 }, NOW.getTime()), null);
});

const TODOS = [
  { id: "a", taskText: "Call Ali", dueBy: a.torontoWallTimeToIso("2026-12-10"), priority: "p1", source: "debrief" },
  { id: "b", taskText: "Order salt", dueBy: a.torontoWallTimeToIso("2026-12-12") },
  { id: "c", taskText: "Review drawings", dueBy: a.torontoWallTimeToIso("2026-12-13"), status: "inprogress" },
  { id: "d", taskText: "Send RFI", dueDateKey: "2026-12-18", priority: "p2" },
  { id: "e", taskText: "Fix gate" },
  { id: "f", taskText: "Old thing", status: "completed", dueDateKey: "2026-12-01" },
];

test("the whole list is grouped and numbered, completed items left out", () => {
  const reply = a.formatTodoAgendaReply(TODOS, { kind: "all" }, NOW);
  assert.deepEqual(reply.ids, ["a", "b", "c", "d", "e"]);
  assert.equal(
    reply.text,
    [
      "Your open to-dos (5):",
      "",
      "Overdue:",
      "1. Call Ali (due Thu Dec 10, P1, Debrief)",
      "",
      "Today:",
      "2. Order salt",
      "",
      "Tomorrow:",
      "3. Review drawings (started)",
      "",
      "Later:",
      "4. Send RFI (due Fri Dec 18, P2)",
      "",
      "No date:",
      "5. Fix gate",
      'Reply "done 2" to close one.',
    ].join("\n")
  );
});

test("a day's list: today brings in what is overdue; another day stands alone", () => {
  const today = a.formatTodoAgendaReply(TODOS, { kind: "day", key: "2026-12-12" }, NOW);
  assert.deepEqual(today.ids, ["a", "b"]);
  assert.match(today.text, /^To-dos for today \(2\):\n\nOverdue:\n1\. Call Ali \(due Thu Dec 10, P1, Debrief\)\n\nToday:\n2\. Order salt/);
  const friday = a.formatTodoAgendaReply(TODOS, { kind: "day", key: "2026-12-18" }, NOW);
  assert.equal(friday.text, 'To-dos for Fri Dec 18 (1):\n1. Send RFI (P2)\n5 open in all.\nReply "done 2" to close one.');
  const empty = a.formatTodoAgendaReply(TODOS, { kind: "day", key: "2026-12-15" }, NOW);
  assert.deepEqual(empty.ids, []);
  assert.match(empty.text, /nothing due\. You have 5 open in all/);
});

test("a long list stays under Twilio's limit and says how many more", () => {
  const many = Array.from({ length: 80 }, (_, i) => ({ id: `t${i}`, taskText: `Task number ${i} with some words in it` }));
  const reply = a.formatTodoAgendaReply(many, { kind: "all" }, NOW);
  assert.ok(reply.text.length <= 1500);
  assert.ok(reply.ids.length < 80 && reply.ids.length > 20);
  assert.match(reply.text, new RegExp(`\\+${80 - reply.ids.length} more`));
});

test("add commands as a phone call's speech hears them", () => {
  assert.equal(a.extractTodoAddBody("To do, order rebar chairs by Friday."), "order rebar chairs by Friday");
  assert.equal(a.extractTodoAddBody("to-do order rebar chairs"), "order rebar chairs");
  assert.equal(a.extractTodoAddBody("Hey Gridline, add a to-do to order rebar chairs tomorrow."), "order rebar chairs tomorrow");
  assert.equal(a.extractTodoAddBody("Add a new to do: call Ali about the pour"), "call Ali about the pour");
  assert.equal(a.extractTodoAddBody("Add order rebar chairs to my to-do list."), "order rebar chairs");
  assert.equal(a.extractTodoAddBody("Put on my to do list call the inspector Monday"), "call the inspector Monday");
  assert.equal(a.extractTodoAddBody("Remind me to call Ali tomorrow at 9 am."), "call Ali tomorrow at 9 am");
  assert.equal(a.extractTodoAddBody("todo"), "");
  assert.equal(a.extractTodoAddBody("Today we poured the slab"), null);
  assert.equal(a.extractTodoAddBody("Todos today"), null);
  const spoken = a.parseTodoQuickCapture("order rebar chairs by Friday.", NOW);
  assert.equal(spoken.taskText, "order rebar chairs");
  assert.equal(spoken.dueDateKey, "2026-12-18");
  assert.equal(a.parseTodoQuickCapture("call the supplier.", NOW).taskText, "call the supplier");
});

test("numbers as speech hears them", () => {
  assert.deepEqual(a.parseTodoNumberAction("Done two."), { action: "completed", numbers: [2] });
  assert.deepEqual(a.parseTodoNumberAction("Done to."), { action: "completed", numbers: [2] });
  assert.deepEqual(a.parseTodoNumberAction("close the second one"), { action: "completed", numbers: [2] });
  assert.deepEqual(a.parseTodoNumberAction("Done number four"), { action: "completed", numbers: [4] });
});

test("a list read out on a call uses whole day names", () => {
  const reply = a.formatTodoAgendaReply(TODOS, { kind: "day", key: "2026-12-18" }, NOW, { voice: true });
  assert.match(reply.text, /^To-dos for Friday, December 18 \(1\):/);
  assert.match(reply.text, /Say "done 2" to close one\.$/);
});
