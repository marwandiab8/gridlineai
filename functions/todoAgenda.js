// To-do lists and quick capture for text and voice ("show my todos", "todos Friday", "done 2",
// "todo call Ali about rebar by Friday p1 @site").
//
// Everything here is plain functions with no Firestore, so assistant.js can call them and the tests can
// check them. Dates are worked out in Toronto time: a to-do due "Friday" is due Friday in Ontario, whatever
// clock the server runs on.
//
// A list reply is numbered. assistant.js keeps the ids in that order on the phone's smsUsers doc
// (lastTodoList), so a later "done 2" closes the second item shown.

const TIME_ZONE = "America/Toronto";
/** Twilio refuses a single reply over 1600 characters; keep a margin. */
const MAX_LIST_CHARS = 1500;
/** How long "done 2" refers to the last list sent. */
const LAST_LIST_TTL_MS = 24 * 60 * 60 * 1000;
/** A due date given without a time means the end of the working day. */
const DEFAULT_DUE_HOUR = 17;

const WEEKDAYS = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"];
const WEEKDAY_SHORT = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
const MONTH_SHORT = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

const WEEKDAY_WORD =
  "(?:mon(?:day)?|tue(?:s(?:day)?)?|wed(?:nesday)?|thu(?:r(?:s(?:day)?)?)?|fri(?:day)?|sat(?:urday)?|sun(?:day)?)";
const MONTH_WORD =
  "(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)";

const formatterCache = new Map();
function torontoFormatter() {
  if (!formatterCache.has(TIME_ZONE)) {
    formatterCache.set(
      TIME_ZONE,
      new Intl.DateTimeFormat("en-CA", {
        timeZone: TIME_ZONE,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hourCycle: "h23",
      })
    );
  }
  return formatterCache.get(TIME_ZONE);
}

/** Year, month, day, hour and minute on a Toronto wall clock. */
function torontoParts(date) {
  const out = {};
  for (const part of torontoFormatter().formatToParts(date)) {
    if (part.type !== "literal") out[part.type] = Number(part.value);
  }
  return { year: out.year, month: out.month, day: out.day, hour: out.hour % 24, minute: out.minute };
}

function pad2(value) {
  return String(value).padStart(2, "0");
}

/** "YYYY-MM-DD" of a moment, in Toronto. */
function torontoDateKey(date = new Date()) {
  const p = torontoParts(date instanceof Date ? date : new Date(date));
  return `${p.year}-${pad2(p.month)}-${pad2(p.day)}`;
}

function isDateKey(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || "")) && Number.isFinite(Date.parse(`${value}T00:00:00Z`));
}

function keyToUtcDate(key) {
  return new Date(`${key}T00:00:00Z`);
}

function addDaysToKey(key, days) {
  const date = keyToUtcDate(key);
  date.setUTCDate(date.getUTCDate() + days);
  return date.toISOString().slice(0, 10);
}

/** 0 = Sunday … 6 = Saturday. */
function weekdayOfKey(key) {
  return keyToUtcDate(key).getUTCDay();
}

function daysBetweenKeys(fromKey, toKey) {
  return Math.round((keyToUtcDate(toKey).getTime() - keyToUtcDate(fromKey).getTime()) / 86400000);
}

/** The moment a Toronto wall-clock time happens, as an ISO string (handles the DST change). */
function torontoWallTimeToIso(key, hour = DEFAULT_DUE_HOUR, minute = 0) {
  const [year, month, day] = String(key).split("-").map(Number);
  const wall = Date.UTC(year, month - 1, day, hour, minute);
  let guess = wall;
  for (let i = 0; i < 2; i += 1) {
    const p = torontoParts(new Date(guess));
    const shown = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute);
    guess += wall - shown;
  }
  return new Date(guess).toISOString();
}

function coerceDate(value) {
  if (!value) return null;
  try {
    if (typeof value.toDate === "function") return value.toDate();
    if (typeof value.seconds === "number") return new Date(value.seconds * 1000);
    if (typeof value._seconds === "number") return new Date(value._seconds * 1000);
    const date = new Date(value);
    if (!Number.isNaN(date.getTime())) return date;
  } catch (_) {}
  return null;
}

/** The Toronto day a to-do is due, or "" when it has no due date. */
function todoDueKey(todo) {
  if (todo && isDateKey(todo.dueDateKey)) return todo.dueDateKey;
  const due = coerceDate(todo && todo.dueBy);
  return due ? torontoDateKey(due) : "";
}

const WEEKDAY_LONG = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
const MONTH_LONG = [
  "January", "February", "March", "April", "May", "June",
  "July", "August", "September", "October", "November", "December",
];

/**
 * "today", "tomorrow", "yesterday", "Fri Dec 18", or "Fri Dec 18, 2027" in another year.
 * With long (for a spoken reply): "Friday, December 18".
 */
function formatDayLabel(key, todayKey, long = false) {
  if (!isDateKey(key)) return "";
  const diff = daysBetweenKeys(todayKey, key);
  if (diff === 0) return "today";
  if (diff === 1) return "tomorrow";
  if (diff === -1) return "yesterday";
  const [year, month, day] = key.split("-").map(Number);
  const base = long
    ? `${WEEKDAY_LONG[weekdayOfKey(key)]}, ${MONTH_LONG[month - 1]} ${day}`
    : `${WEEKDAY_SHORT[weekdayOfKey(key)]} ${MONTH_SHORT[month - 1]} ${day}`;
  return String(year) === todayKey.slice(0, 4) ? base : `${base}, ${year}`;
}

function capitalize(text) {
  const t = String(text || "");
  return t ? t[0].toUpperCase() + t.slice(1) : t;
}

function weekdayIndex(word) {
  const w = String(word || "").toLowerCase().slice(0, 3);
  return WEEKDAYS.findIndex((name) => name.startsWith(w));
}

function monthIndex(word) {
  return MONTHS.indexOf(String(word || "").toLowerCase().slice(0, 3));
}

/** Monday of the week a day falls in (weeks run Monday to Sunday). */
function mondayOfKey(key) {
  const wd = weekdayOfKey(key);
  return addDaysToKey(key, wd === 0 ? -6 : 1 - wd);
}

/**
 * The first day phrase in some text, as a Toronto day: today, tomorrow, yesterday, a weekday ("Friday" is the
 * next Friday, today included; "next Friday" is Friday of next week), "next week", "next month",
 * "Dec 15", "15 December", "Dec 15 2027" or "2026-12-15". Returns { key, match, index } or null.
 * With mode "list" a month-day with no year stays in this year; for capture it moves to next year once it has
 * passed by more than a week.
 */
function findDayPhrase(text, now = new Date(), mode = "capture") {
  const raw = String(text || "");
  const todayKey = torontoDateKey(now);
  const candidates = [];
  const push = (match, key) => {
    if (match && key) candidates.push({ key, match: match[0], index: match.index });
  };

  push(raw.match(/\b(?:today|tonight|this\s+(?:morning|afternoon|evening))\b/i), todayKey);
  push(raw.match(/\b(?:tomorrow|tmrw|tmr|tomorow)\b/i), addDaysToKey(todayKey, 1));
  if (mode === "list") push(raw.match(/\byesterday\b/i), addDaysToKey(todayKey, -1));
  push(raw.match(/\bnext\s+week\b/i), addDaysToKey(todayKey, 7));
  const nextMonth = raw.match(/\bnext\s+month\b/i);
  if (nextMonth) {
    const date = keyToUtcDate(todayKey);
    date.setUTCMonth(date.getUTCMonth() + 1);
    push(nextMonth, date.toISOString().slice(0, 10));
  }

  const iso = raw.match(/\b(\d{4})-(\d{2})-(\d{2})\b/);
  if (iso && isDateKey(iso[0])) push(iso, iso[0]);

  const monthFirst = new RegExp(`\\b(${MONTH_WORD})\\.?\\s+(\\d{1,2})(?:st|nd|rd|th)?(?:,?\\s+(\\d{4}))?\\b`, "i");
  const dayFirst = new RegExp(`\\b(\\d{1,2})(?:st|nd|rd|th)?\\s+(?:of\\s+)?(${MONTH_WORD})\\b\\.?(?:,?\\s+(\\d{4}))?`, "i");
  for (const [re, monthGroup, dayGroup] of [
    [monthFirst, 1, 2],
    [dayFirst, 2, 1],
  ]) {
    const m = raw.match(re);
    if (!m) continue;
    const month = monthIndex(m[monthGroup]) + 1;
    const day = Number(m[dayGroup]);
    let year = m[3] ? Number(m[3]) : Number(todayKey.slice(0, 4));
    let key = `${year}-${pad2(month)}-${pad2(day)}`;
    if (!isDateKey(key) || keyToUtcDate(key).getUTCDate() !== day) continue;
    if (!m[3]) {
      const behind = daysBetweenKeys(key, todayKey);
      if ((mode === "capture" && behind > 7) || (mode === "list" && behind > 180)) {
        year += 1;
        key = `${year}-${pad2(month)}-${pad2(day)}`;
      }
    }
    push(m, key);
  }

  const weekday = raw.match(new RegExp(`\\b(next\\s+|this\\s+)?(${WEEKDAY_WORD})\\b`, "i"));
  if (weekday) {
    const target = weekdayIndex(weekday[2]);
    if (target >= 0) {
      const ahead = (target - weekdayOfKey(todayKey) + 7) % 7;
      let key = addDaysToKey(todayKey, ahead);
      if (/^next/i.test(weekday[1] || "")) {
        const nextMonday = addDaysToKey(mondayOfKey(todayKey), 7);
        key = addDaysToKey(nextMonday, (target + 6) % 7);
      }
      push(weekday, key);
    }
  }

  if (!candidates.length) return null;
  candidates.sort((a, b) => a.index - b.index || b.match.length - a.match.length);
  return candidates[0];
}

/** "at 3pm", "3:30 pm", "at 15:00" → { hour, minute, match } or null. */
function findTimePhrase(text) {
  const raw = String(text || "");
  const m =
    raw.match(/\b(?:at|by|@)?\s*(\d{1,2})(?::(\d{2}))?\s*(am|pm|a\.m\.|p\.m\.)(?=\s|$|[,.;!?])/i) ||
    raw.match(/\b(?:at|by)\s+(\d{1,2}):(\d{2})\b/i);
  if (!m) return null;
  let hour = Number(m[1]);
  const minute = m[2] ? Number(m[2]) : 0;
  const meridiem = String(m[3] || "").toLowerCase().replace(/\./g, "");
  if (meridiem === "pm" && hour < 12) hour += 12;
  if (meridiem === "am" && hour === 12) hour = 0;
  if (hour > 23 || minute > 59) return null;
  return { hour, minute, match: m[0], index: m.index };
}

/** Voice transcripts write "to-do", "to dos" or "to do list"; read all of them as "todo(s)". */
function normalizeTodoWords(text) {
  return String(text || "")
    .replace(/\bto[\s-]do'?s\b/gi, "todos")
    .replace(/\bto-do\b/gi, "todo")
    .replace(/\bto\s+do\s+(list|items?)\b/gi, "todo $1")
    .replace(/\baction\s+items?\b/gi, "todos")
    .replace(/\s+/g, " ")
    .trim();
}

/** Words a speaker may put before the command: "Hey Gridline, okay, to-do ...". */
const LEADING_FILLER = /^(?:(?:hey|hi|hello|ok(?:ay)?|so|um+|uh+|please|gridline(?:\s*ai)?|alright|all right)\b[\s,.!:-]*)+/i;
const TODO_WORD = "(?:xxx|todo|to[\\s-]do)";

/**
 * The task in an add command, typed or spoken, or null when the text is not one:
 *   "todo order rebar chairs by Friday", "To do, order rebar chairs by Friday."  (a phone call's speech)
 *   "Add a to-do to order rebar chairs", "create todo ...", "new to-do: ..."
 *   "Add order rebar chairs to my to-do list", "Put on my to-do list: ..."
 *   "Remind me to call Ali tomorrow"
 * Returns "" for a bare "todo" (an add command with no task).
 */
function extractTodoAddBody(text) {
  const raw = String(text || "").replace(/\s+/g, " ").trim().replace(LEADING_FILLER, "");
  if (!raw) return null;
  const patterns = [
    new RegExp(`^${TODO_WORD}(?![a-z])[\\s:,.-]*([\\s\\S]*)$`, "i"),
    new RegExp(
      `^(?:add|create|new|make|set|put)\\s+(?:(?:a|an|new|one|another)\\s+)*${TODO_WORD}(?:\\s+item)?(?![a-z])[\\s:,.-]*(?:(?:to|for|that|saying|says)\\s+)?([\\s\\S]*)$`,
      "i"
    ),
    new RegExp(`^(?:add|put)\\s+(?:on|to)\\s+(?:my\\s+|the\\s+)?${TODO_WORD}s?(?:\\s+list)?[\\s:,.-]*([\\s\\S]*)$`, "i"),
    new RegExp(`^(?:add|put)\\s+([\\s\\S]+?)\\s+(?:on|to)\\s+(?:my\\s+|the\\s+)?${TODO_WORD}s?(?:\\s+list)?[.!]?$`, "i"),
    /^remind\s+me\s+to\s+([\s\S]+)$/i,
  ];
  for (const re of patterns) {
    const m = raw.match(re);
    if (m) return String(m[1] || "").replace(/[\s.!]+$/g, "").trim();
  }
  return null;
}

const PRIORITY_WORDS = [
  [/\b(?:urgent|asap|high\s+priority|top\s+priority)\b/i, "p1"],
  [/\b(?:medium\s+priority)\b/i, "p2"],
  [/\b(?:low\s+priority)\b/i, "p3"],
];

/**
 * One message to one to-do: "call Ali about the rebar by Friday 3pm p1 @site" →
 * { taskText: "call Ali about the rebar", dueBy, dueDateKey, priority: "p1", tags: ["site"] }.
 * A bare weekday or date counts as the due date only at the end of the text or after by/on/due/before/until,
 * so "email the Monday meeting notes" keeps its Monday. "today" and "tomorrow" count anywhere.
 */
function parseTodoQuickCapture(text, now = new Date()) {
  let body = String(text || "").replace(/\s+/g, " ").trim();
  const tags = [];
  body = body.replace(/(^|\s)@([a-z0-9][a-z0-9._-]{0,39})\b/gi, (_, lead, tag) => {
    const clean = String(tag).toLowerCase();
    if (!tags.includes(clean)) tags.push(clean);
    return lead || " ";
  });

  let priority = null;
  body = body.replace(/(^|\s)\(?\b(p[1-4])\b\)?(?=\s|$|[,.;!?])/i, (_, lead, p) => {
    priority = p.toLowerCase();
    return lead || " ";
  });
  if (!priority) {
    for (const [re, value] of PRIORITY_WORDS) {
      if (re.test(body)) {
        priority = value;
        body = body.replace(re, " ");
        break;
      }
    }
  }

  let dueDateKey = "";
  let hour = DEFAULT_DUE_HOUR;
  let minute = 0;
  const day = findDayPhrase(body, now, "capture");
  if (day) {
    const before = body.slice(0, day.index);
    const after = body.slice(day.index + day.match.length);
    const prep = before.match(/\b(?:by|on|due(?:\s+on|\s+by)?|before|until|for|this)\s*$/i);
    const loose = /^(?:today|tonight|this\s|tomorrow|tmrw|tmr|tomorow|next\s+(?:week|month))/i.test(day.match);
    const atEnd = !after.replace(findTimePhrase(after)?.match || "", "").replace(/[\s,.;!?-]/g, "");
    if (prep || loose || atEnd) {
      dueDateKey = day.key;
      const cutStart = prep ? day.index - prep[0].length : day.index;
      body = `${body.slice(0, cutStart)} ${after}`;
    }
  }
  const time = findTimePhrase(body);
  if (time) {
    hour = time.hour;
    minute = time.minute;
    body = `${body.slice(0, time.index)} ${body.slice(time.index + time.match.length)}`;
    if (!dueDateKey) {
      const todayKey = torontoDateKey(now);
      const todayAt = new Date(torontoWallTimeToIso(todayKey, hour, minute));
      dueDateKey = todayAt.getTime() > now.getTime() ? todayKey : addDaysToKey(todayKey, 1);
    }
  }

  const taskText = body
    .replace(/\s+/g, " ")
    .replace(/\s+([,.;!?])/g, "$1")
    .replace(/^[\s,:;.\-]+|[\s,:;.!\-]+$/g, "")
    .replace(/\b(?:by|on|due|before|until)$/i, "")
    .trim()
    .slice(0, 500);

  return {
    taskText,
    dueDateKey: dueDateKey || null,
    dueBy: dueDateKey ? torontoWallTimeToIso(dueDateKey, hour, minute) : null,
    priority,
    tags,
  };
}

/**
 * Which slice of the list a request asks for:
 *   { kind: "all" }                        "my todos", "open todos"
 *   { kind: "overdue" }                    "overdue todos", "late todos"
 *   { kind: "day", key }                   "todos today", "todos Friday", "todos Dec 15"
 *   { kind: "week", fromKey, toKey }       "todos this week", "todos by day", "todos next week"
 */
function parseTodoAgendaWhen(text, now = new Date()) {
  const raw = normalizeTodoWords(text);
  const todayKey = torontoDateKey(now);
  if (/\b(?:overdue|late|past\s+due|missed)\b/i.test(raw)) return { kind: "overdue" };
  if (/\b(?:by\s+day|per\s+day|each\s+day|day\s+by\s+day|week(?:ly)?\s+view|for\s+the\s+week|coming\s+week|upcoming)\b/i.test(raw)) {
    return { kind: "week", fromKey: todayKey, toKey: addDaysToKey(todayKey, 6) };
  }
  if (/\bthis\s+week\b/i.test(raw)) {
    return { kind: "week", fromKey: todayKey, toKey: addDaysToKey(mondayOfKey(todayKey), 6) };
  }
  if (/\bnext\s+week\b/i.test(raw)) {
    const from = addDaysToKey(mondayOfKey(todayKey), 7);
    return { kind: "week", fromKey: from, toKey: addDaysToKey(from, 6) };
  }
  const day = findDayPhrase(raw, now, "list");
  if (day) return { kind: "day", key: day.key };
  return { kind: "all" };
}

/** Words a list request may hold besides "todos": "show me my open todos for today please". */
const LIST_ONLY_WORDS = new RegExp(
  [
    "todos?", "list", "lists", "status", "show", "showm", "shwo", "me", "my", "all", "open", "the", "for", "on", "of", "in",
    "what", "whats", "what's", "which", "are", "is", "do", "i", "have", "got", "please", "pls", "read", "tell", "give",
    "text", "send", "get", "due", "left", "remaining", "pending", "outstanding", "current", "active", "overdue", "late",
    "past", "missed", "today", "todays", "today's", "tonight", "tomorrow", "tomorrows", "tomorrow's", "tmrw", "yesterday",
    "this", "next", "week", "weeks", "weekly", "view", "by", "per", "each", "day", "days", "debrief", "from", "items?",
    "and", "any", "anything", "a", "an", "again", "now", "so", "far", "up", "coming", "upcoming", "everything", "every",
    "can", "you", "could", "would", "need", "to", "with", "p[1-4]", WEEKDAY_WORD, MONTH_WORD, "\\d{1,2}(?:st|nd|rd|th)?",
    "\\d{4}", "\\d{4}-\\d{2}-\\d{2}",
  ].join("|"),
  "i"
);

/** True when every word of the text is one a list request uses, so "todo today" lists rather than adds. */
function isOnlyListWords(text) {
  const words = normalizeTodoWords(text)
    .replace(/[?!.,;:'"]+(?=\s|$)/g, "")
    .split(/\s+/)
    .filter(Boolean);
  if (!words.length) return true;
  return words.every((word) => new RegExp(`^(?:${LIST_ONLY_WORDS.source})$`, "i").test(word.replace(/[?!.,;:"]+$/g, "")));
}

/**
 * "done 2", "2 done", "close 2 and 4", "mark 3 done", "start 1", "reopen 2", "close todo 2" →
 * { action: "completed" | "inprogress" | "open", numbers: [2] }, or null.
 */
const NUMBER_WORDS = {
  one: 1, two: 2, three: 3, four: 4, five: 5, six: 6, seven: 7, eight: 8, nine: 9, ten: 10,
  eleven: 11, twelve: 12, thirteen: 13, fourteen: 14, fifteen: 15, sixteen: 16, seventeen: 17,
  eighteen: 18, nineteen: 19, twenty: 20, first: 1, second: 2, third: 3, fourth: 4, fifth: 5,
  // Speech often hears "two" as "to"/"too" and "four" as "for" after "done".
  to: 2, too: 2, for: 4,
};

function parseTodoNumberAction(text) {
  const raw = normalizeTodoWords(text)
    .toLowerCase()
    .replace(/[.!]+$/g, "")
    .replace(/^(?:number|item)\s+/, "")
    .replace(/\b(?:the\s+)?(one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen|twenty|first|second|third|fourth|fifth)(?:\s+one)?\b/g, (w, word) => String(NUMBER_WORDS[word]))
    .replace(/^(done|close|complete|finish|start|reopen)\s+(to|too|for)$/, (w, verb, word) => `${verb} ${NUMBER_WORDS[word]}`)
    .trim();
  const numbers = "#?(\\d{1,2})((?:\\s*(?:,|and|&)\\s*#?\\d{1,2})*)";
  const verbs = {
    completed: "done|complete|completed|close|closed|finish|finished|check|tick|cross\\s+off|did",
    inprogress: "start|started|begin|working\\s+on",
    open: "reopen|re-open|undo|not\\s+done",
  };
  for (const [action, verb] of Object.entries(verbs)) {
    const patterns = [
      new RegExp(`^(?:mark\\s+)?(?:${verb})\\s+(?:todo\\s+|item\\s+|number\\s+|no\\.?\\s+)?${numbers}$`),
      new RegExp(`^(?:mark\\s+)?(?:todo\\s+|item\\s+|number\\s+)?${numbers}\\s+(?:as\\s+)?(?:${verb})$`),
    ];
    for (const re of patterns) {
      const m = raw.match(re);
      if (!m) continue;
      const list = [m[1], ...String(m[2] || "").split(/\s*(?:,|and|&)\s*/)]
        .map((value) => Number(String(value).replace(/#/g, "")))
        .filter((value) => Number.isInteger(value) && value > 0);
      if (list.length) return { action, numbers: [...new Set(list)] };
    }
  }
  return null;
}

/** The ids "done 2" refers to, when the last list is fresh enough; otherwise null. */
function lastListIds(lastTodoList, now = Date.now()) {
  if (!lastTodoList || !Array.isArray(lastTodoList.ids)) return null;
  const at = Number(lastTodoList.atMs || 0);
  if (!at || now - at > LAST_LIST_TTL_MS) return null;
  return lastTodoList.ids.map(String);
}

const PRIORITY_RANK = { p1: 1, p2: 2, p3: 3, p4: 4 };

function compareAgendaItems(a, b) {
  const dueA = todoDueKey(a);
  const dueB = todoDueKey(b);
  if (dueA !== dueB) {
    if (!dueA) return 1;
    if (!dueB) return -1;
    return dueA < dueB ? -1 : 1;
  }
  const pa = PRIORITY_RANK[String(a.priority || "").toLowerCase()] || 9;
  const pb = PRIORITY_RANK[String(b.priority || "").toLowerCase()] || 9;
  if (pa !== pb) return pa - pb;
  const ca = coerceDate(a.createdAt);
  const cb = coerceDate(b.createdAt);
  if (ca && cb && ca.getTime() !== cb.getTime()) return ca.getTime() - cb.getTime();
  return String(a.taskText || "").localeCompare(String(b.taskText || ""));
}

function isOpenTodo(todo) {
  return String(todo && todo.status || "open").trim().toLowerCase() !== "completed";
}

/** Which to-dos a slice holds, sorted by due day, then priority. */
function selectAgendaTodos(todos, when, now = new Date()) {
  const todayKey = torontoDateKey(now);
  const open = (Array.isArray(todos) ? todos : []).filter(isOpenTodo);
  const picked = open.filter((todo) => {
    const due = todoDueKey(todo);
    if (!when || when.kind === "all") return true;
    if (when.kind === "overdue") return !!due && due < todayKey;
    if (when.kind === "day") return due === when.key || (when.key === todayKey && !!due && due < todayKey);
    if (when.kind === "week") return !!due && due <= when.toKey && (due >= when.fromKey || when.fromKey === todayKey);
    return true;
  });
  return picked.sort(compareAgendaItems);
}

function itemLine(number, todo, todayKey, { showDate, voice = false }) {
  const parts = [String(todo.taskText || "").trim() || "(no text)"];
  const extras = [];
  const due = todoDueKey(todo);
  if (showDate && due) extras.push(`due ${formatDayLabel(due, todayKey, voice)}`);
  const priority = String(todo.priority || "").toUpperCase();
  if (priority === "P1" || priority === "P2") extras.push(priority);
  if (String(todo.status || "").toLowerCase() === "inprogress") extras.push("started");
  if (String(todo.source || "") === "debrief") extras.push("Debrief");
  return `${number}. ${parts.join("")}${extras.length ? ` (${extras.join(", ")})` : ""}`;
}

/** Section headings for the whole list. */
function sectionOf(todo, todayKey) {
  const due = todoDueKey(todo);
  if (!due) return "No date";
  if (due < todayKey) return "Overdue";
  if (due === todayKey) return "Today";
  if (due === addDaysToKey(todayKey, 1)) return "Tomorrow";
  return "Later";
}

const SECTION_ORDER = ["Overdue", "Today", "Tomorrow", "Later", "No date"];

/**
 * The reply to a list request, and the ids in the order shown (for "done 2").
 * The whole list is grouped Overdue / Today / Tomorrow / Later / No date; a week is grouped by day;
 * a single day lists that day (and, for today, what is overdue).
 */
function formatTodoAgendaReply(todos, when = { kind: "all" }, now = new Date(), { voice = false } = {}) {
  const todayKey = torontoDateKey(now);
  const items = selectAgendaTodos(todos, when, now);
  const totalOpen = (Array.isArray(todos) ? todos : []).filter(isOpenTodo).length;

  let title;
  if (when.kind === "overdue") title = "Overdue to-dos";
  else if (when.kind === "day") title = `To-dos for ${formatDayLabel(when.key, todayKey, voice)}`;
  else if (when.kind === "week") {
    title = `To-dos ${formatDayLabel(when.fromKey, todayKey, voice)} to ${formatDayLabel(when.toKey, todayKey, voice)}`;
  }
  else title = "Your open to-dos";

  if (!items.length) {
    const empty =
      when.kind === "all"
        ? "You have no open to-dos."
        : `${title}: nothing due.${totalOpen ? ` You have ${totalOpen} open in all. Text "todos" to see them.` : ""}`;
    return { text: empty, ids: [] };
  }

  const groups = new Map();
  for (const todo of items) {
    let heading;
    if (when.kind === "week") {
      const due = todoDueKey(todo);
      heading = due < todayKey ? "Overdue" : capitalize(formatDayLabel(due, todayKey, voice));
    } else if (when.kind === "day") {
      heading = todoDueKey(todo) < todayKey ? "Overdue" : capitalize(formatDayLabel(when.key, todayKey, voice));
    } else if (when.kind === "overdue") {
      heading = "";
    } else {
      heading = sectionOf(todo, todayKey);
    }
    if (!groups.has(heading)) groups.set(heading, []);
    groups.get(heading).push(todo);
  }
  const headings = [...groups.keys()].sort((a, b) => {
    const ia = SECTION_ORDER.indexOf(a);
    const ib = SECTION_ORDER.indexOf(b);
    if (when.kind === "all") return ia - ib;
    if (a === "Overdue") return -1;
    if (b === "Overdue") return 1;
    if (a === "") return 1;
    if (b === "") return -1;
    return 0;
  });

  // One group under a title that already names it needs no heading.
  const useHeadings = when.kind === "all" || groups.size > 1;
  const ordered = [];
  for (const heading of headings) {
    for (const todo of groups.get(heading)) ordered.push({ heading: useHeadings ? heading : "", todo });
  }

  const footer = voice ? `\nSay "done 2" to close one.` : `\nReply "done 2" to close one.`;
  const moreLine = (count) => `\n+${count} more. Ask for "todos today" or "overdue todos".`;
  let text = `${title} (${items.length}):`;
  const ids = [];
  let lastHeading = null;
  for (const { heading, todo } of ordered) {
    const showDate = heading === "Overdue" || heading === "Later" || when.kind === "overdue";
    let chunk = "";
    if (heading && heading !== lastHeading) chunk += `\n\n${heading}:`;
    chunk += `\n${itemLine(ids.length + 1, todo, todayKey, { showDate, voice })}`;
    const remainingAfter = items.length - ids.length - 1;
    const tail = remainingAfter > 0 ? moreLine(remainingAfter) : "";
    if (`${text}${chunk}${tail}${footer}`.length > MAX_LIST_CHARS) break;
    text += chunk;
    ids.push(String(todo.id || ""));
    lastHeading = heading;
  }
  if (ids.length < items.length) text += moreLine(items.length - ids.length);
  if (when.kind !== "all" && totalOpen > items.length && ids.length === items.length) {
    text += `\n${totalOpen} open in all.`;
  }
  text += footer;
  return { text, ids };
}

module.exports = {
  TIME_ZONE,
  LAST_LIST_TTL_MS,
  torontoDateKey,
  torontoWallTimeToIso,
  addDaysToKey,
  todoDueKey,
  formatDayLabel,
  findDayPhrase,
  normalizeTodoWords,
  extractTodoAddBody,
  parseTodoQuickCapture,
  parseTodoAgendaWhen,
  isOnlyListWords,
  parseTodoNumberAction,
  lastListIds,
  selectAgendaTodos,
  formatTodoAgendaReply,
};
