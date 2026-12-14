"use strict";

/**
 * Docksteader shop drawing register.
 *
 * The Procore Inbox Apps Script forwards Docksteader submittal notices (Procore approver / new / distributed mail,
 * Diamond Schmitt Newforma notices, Procore transmittals and the files saved from them). This module turns each notice
 * into a small event (submittal key, revision, what happened, whose response) and keeps one Firestore document per
 * submittal in `shopDrawingRegister`. The register shown on the Shop Drawing Portal is computed from those events:
 *
 *  - Matheson (Alvin Hernandez, Hari Singh, Kathy Schaeffer) reviews first; a Matheson-only response reads "With
 *    consultant", unless Matheson sent it back (Revise and resubmit / Rejected).
 *  - The consultant (Diamond Schmitt) governs: its latest response on the latest revision is the status.
 *  - Only shop drawings are listed (Procore "Type: Shop drawing", or a drawing-like title when the type is unknown).
 *
 * Stored events carry no names, prices or mail text: key, revision, kind, role, response, type, title, date and a Drive
 * link. The public API returns only spec, rev, title, status, date, discipline and Drive link.
 */

const crypto = require("node:crypto");

const COL_REGISTER = "shopDrawingRegister";
const MAX_EVENTS_PER_DOC = 200;

const MATHESON_NAMES = /\b(alvin\s+hernandez|hari\s+singh|kathy\s+schaeffer)\b/i;
const CONSULTANT_MARKERS = /diamond\s+schmitt|\bDSA\b|dsai\.ca|newforma/i;
const AUTOMATED_SUMMARY = /docksteader\s*\/\s*matheson digest|docksteader (briefing|wrap-?up)/i;
const DOCKSTEADER = /docksteader|2025-048|\bPRPS\b/i;

// The portal's fixes (Dec 2026). Each one stands for its own revision until the mail shows a later response on that
// revision (dated after the fix) or a higher revision. Undated fixes stand until a higher revision appears.
const MANUAL = [
  { spec: "08 44 13", number: 15, rev: 3, status: "In review", date: "2026-10-06", title: "Curtainwall Shop Drawings" },
  { spec: "23 83 00", number: 2, rev: 2, status: "In review", date: "2026-10-16", title: "Radiant Slab Heating & Cooling · Snow Melt" },
  { spec: "21 13 00", number: 82, rev: 2, status: "Reviewed", date: "2026-12-03", title: "Sprinkler Shop Drawings & Hydraulic Calculations" },
  { spec: "32 80 00", number: 2, rev: 1, status: "In review", date: "2026-11-16", title: "Irrigation System Shop Drawings" },
  { spec: "08 33 24", number: 1, rev: 3, status: "Reviewed as noted", date: "2026-09-17", title: "Fire Doors" },
  { spec: "23 73 11", number: 1, rev: 1, status: "Revise and resubmit · check", date: null, title: "Air Handling Units · DOAS 1, 2 & 3" },
  { spec: "03 20 00", number: 43, rev: 3, status: "In review", date: null, title: "Concrete Reinforcing Shop Drawings" },
  { spec: "03 20 00", number: 49, rev: 1, status: "Reviewed", date: "2026-10-29", title: "Concrete Reinforcing Shop Drawings" },
];

// ---------------------------------------------------------------------------------------------------------------------
// Submittal ids

// "08 44 13-15.3", "26 09 23.05-56.0", "03 20 00-028-R0", "07 52 16-16 Revision 2", "07 27 14-4-2", "08 33 24-1".
const ID_RE =
  /(?<![\d.])(\d{2})\s(\d{2})\s(\d{2})(?:\.(\d{2}))?\s?-\s?0*(\d{1,3})(?:(?:\.|\s?-\s?R?|\s?R|\s+Rev(?:ision)?\.?\s*#?)\s*(\d{1,2}))?(?!\d)/i;

function parseSubmittalId(text) {
  const m = ID_RE.exec(String(text || ""));
  if (!m) return null;
  const spec = `${m[1]} ${m[2]} ${m[3]}${m[4] ? `.${m[4]}` : ""}`;
  const number = Number(m[5]);
  const rev = m[6] === undefined ? null : Number(m[6]);
  return { spec, number, rev, key: `${spec}-${number}` };
}

function docIdFor(key) {
  return String(key).replace(/\s+/g, "-");
}

// ---------------------------------------------------------------------------------------------------------------------
// Responses, types and disciplines

function normalizeResponse(text) {
  const t = String(text || "").toLowerCase().replace(/[_\s]+/g, " ").trim();
  if (!t) return null;
  if (/revise\s*(and|&)\s*re-?submit|\br\s*&\s*r\b|resubmit/.test(t)) return "Revise and resubmit";
  if (/reject|not\s+approved/.test(t)) return "Rejected";
  if (/reviewed\s*(as|with)\s*not(ed|es)|approved\s*as\s*noted|\bran\b|make\s+corrections\s+noted|furnish\s+as\s+corrected/.test(t)) return "Reviewed as noted";
  if (/^(reviewed|approved|no exceptions taken|accepted)\b/.test(t) || /\breviewed\b/.test(t)) return "Reviewed";
  if (/for\s+record|information\s+only|\bfyi\b|no\s+review/.test(t)) return "For record";
  if (/submitted|pending|in\s+review|open/.test(t)) return "Submitted";
  return null;
}

const FINAL_RESPONSES = new Set(["Reviewed", "Reviewed as noted", "Revise and resubmit", "Rejected", "For record", "Returned"]);

function isShopDrawingType(type) {
  if (!type) return null;
  return /shop\s*drawing/i.test(type);
}

const SHOP_WORDS = /shop\s*dr(awing|wg)s?|\bdrawings?\b|\bdwgs?\b|layout|hydraulic\s+calc|fabrication|erection|placing|reinforc|rebar|\bcurtain\s*wall/i;
const NOT_SHOP_WORDS =
  /sample|colou?r|product\s+data|substitution|schedule|cash\s*flow|labou?r\s+rate|warrant|mock-?\s?up|certificate|test\s+report|\bO\s*&\s*M\b|maintenance\s+manual|close-?out|\bLEED\b|\bS?DS\b|safety\s+data|data\s+sheets?|cut\s+sheets?|literature|qualification|mix\s+design|insurance|\bbond\b|letter\b|\bfinish(es)?\b(?!.*drawing)/i;

/** True when a title reads like a shop drawing; used only when Procore's "Type" is unknown. */
function looksLikeShopDrawing(title) {
  const t = String(title || "");
  if (SHOP_WORDS.test(t) && /shop\s*dr/i.test(t)) return true;
  if (NOT_SHOP_WORDS.test(t)) return false;
  return true;
}

function disciplineFor(spec) {
  const m = /^(\d{2}) (\d)(\d)/.exec(String(spec || ""));
  if (!m) return "Other";
  const div = Number(m[1]);
  const sub = Number(m[2]);
  if (div === 3 || div === 4 || div === 5) return "Structural & Rebar";
  if (div === 7) return sub === 4 ? "Cladding & Soffit" : "Envelope & Roofing";
  if (div === 8) return sub === 4 || sub === 5 || sub === 8 ? "Glazing" : "Doors & Hardware";
  if (div === 6 || div === 9 || div === 10 || div === 12) return "Interiors & Specialties";
  if (div === 21) return "Fire Protection";
  if (div === 11 || div === 13 || div === 14 || div === 22 || div === 23 || div === 25) return "Mechanical & Equipment";
  if (div >= 26 && div <= 28) return "Electrical & Life Safety";
  if (div >= 31 && div <= 33) return "Landscape & Civil";
  return "Other";
}

// ---------------------------------------------------------------------------------------------------------------------
// Notices -> events

function normalizeDate(value) {
  if (!value) return null;
  const s = String(value);
  const m = /(\d{4})-(\d{2})-(\d{2})(?:[T _](\d{2}):?(\d{2}))?/.exec(s);
  if (m) return `${m[1]}-${m[2]}-${m[3]}T${m[4] || "00"}:${m[5] || "00"}`;
  const t = Date.parse(s);
  if (Number.isNaN(t)) return null;
  return new Date(t).toISOString().slice(0, 16);
}

/** "Type: | Shop drawing", "Type:\tShop drawing" or "Type:" with the value on the next line. */
function field(body, name) {
  const re = new RegExp(`(?:^|\\n)[ \\t|]*${name}[ \\t]*:[ \\t|]*([^\\n]*)(?:(?:[ \\t]*\\n)+[ \\t|]*([^\\n]*))?`, "i");
  const m = re.exec(body);
  if (!m) return null;
  const value = (m[1].replace(/\|/g, " ").trim() || (m[2] || "").replace(/\|/g, " ").trim());
  return value || null;
}

function cleanTitle(title) {
  const t = String(title || "")
    .replace(/\s*\.(pdf|txt)$/i, "")
    .replace(/[_\s]+RR$/i, "")
    .replace(/\s+/g, " ")
    .replace(/^[\s,:.\-–]+|[\s,:.\-–]+$/g, "");
  return t ? t.slice(0, 160) : null;
}

function fileStatus(name) {
  const n = String(name || "");
  const prefix = /^(REVIEWED AS NOTED|REVIEWED|REVISE AND RESUBMIT|REJECTED|APPROVED AS NOTED|APPROVED)[_\s-]/i.exec(n);
  if (prefix) return normalizeResponse(prefix[1]);
  if (/\(RAN\)|[_\s(-]RAN[_\s).-]|[_\s(-]RAN$/i.test(n)) return "Reviewed as noted";
  if (/\(R\s*&\s*R\)|[_\s-]R&R[_\s.]/i.test(n)) return "Revise and resubmit";
  if (/[_\s(-]RR(\)|[_\s.]|$)/.test(n)) return "Returned";
  return null;
}

function eventHash(parts) {
  return crypto.createHash("sha1").update(JSON.stringify(parts)).digest("hex").slice(0, 16);
}

function safeDriveLink(link) {
  const s = String(link || "").trim();
  return /^https:\/\/(drive|docs)\.google\.com\//.test(s) ? s.slice(0, 300) : null;
}

/** Approver role: Matheson reviews first; Diamond Schmitt (or whoever is last in the approver list) governs. */
function approverRole(name, approvers) {
  const n = String(name || "").trim();
  if (MATHESON_NAMES.test(n)) return "matheson";
  if (CONSULTANT_MARKERS.test(n)) return "consultant";
  const list = String(approvers || "").split(/,(?![^()]*\))/).map((a) => a.trim()).filter(Boolean);
  const idx = list.findIndex((a) => n && a.toLowerCase().startsWith(n.toLowerCase()));
  if (idx >= 0) {
    const entry = list[idx];
    if (/matheson/i.test(entry)) return "matheson";
    if (CONSULTANT_MARKERS.test(entry)) return "consultant";
    const mathesonIdx = list.findIndex((a) => /matheson/i.test(a) || MATHESON_NAMES.test(a));
    if (mathesonIdx >= 0 && idx < mathesonIdx) return "pre";
    if (idx === list.length - 1) return "consultant";
    return "other";
  }
  return list.length ? "other" : "consultant";
}

/**
 * One notice -> one event, or null when it is not a Docksteader submittal notice.
 * notice: { subject, body|text, date, from, attachments: [names], file, driveLink, type, source }
 */
function parseNotice(notice) {
  if (!notice || typeof notice !== "object") return null;
  const subject = String(notice.subject || "").slice(0, 500);
  // Procore's links are long; without them the "Type:" and "Approvers:" lines fit.
  const body = String(notice.body || notice.text || "").replace(/<https?:\/\/[^>\s]*>/g, "").slice(0, 8000);
  const from = String(notice.from || "");
  const file = String(notice.file || "");
  const attachments = (Array.isArray(notice.attachments) ? notice.attachments : []).map(String).slice(0, 40);
  const source = String(notice.source || "mail");
  if (AUTOMATED_SUMMARY.test(subject)) return null;
  const trusted = source === "procoreInbox" || source === "drive";
  if (!trusted && !DOCKSTEADER.test(`${subject}\n${body}\n${from}`)) return null;

  let kind = null;
  let role = null;
  let response = null;
  let title = null;

  // The submittal this notice is about: subject first, then the body's "Submittal …" / "Sender ID" lines, then files.
  const bodySubmittal = /submittal\s*#?\s*(\d{2}\s\d{2}\s\d{2}[^\n:]*?)(?::|\n)/i.exec(body);
  const senderId = field(body, "Sender ID");
  const fileNames = [file, ...attachments].filter(Boolean);
  // Procore lists its attachments as lines of the body ("225R1 26 50 00-5.1 … H1-RR.pdf").
  const bodyFiles = (body.match(/[^\n<>]{3,200}\.pdf\b/gi) || []).map((f) => f.trim()).slice(0, 20);
  let id = parseSubmittalId(subject) ||
    (bodySubmittal && parseSubmittalId(bodySubmittal[1])) ||
    (senderId && parseSubmittalId(senderId));
  if (!id) for (const f of fileNames) if ((id = parseSubmittalId(f))) break;
  if (!id && /transferred files/i.test(body)) id = parseSubmittalId(body.slice(body.search(/transferred files/i)));
  if (!id) return null;
  if (/^01 /.test(id.spec)) return null;
  // A rev in the body's "Submittal 07 52 16-16.2:" line fills in a subject that had none.
  if (id.rev === null && bodySubmittal) {
    const b = parseSubmittalId(bodySubmittal[1]);
    if (b && b.key === id.key && b.rev !== null) id = b;
  }

  const type = field(body, "Type");
  const approvers = field(body, "Approvers");
  const responseField = field(body, "Response");

  const approverMatch = /approver\s+(.+?)\s+updated\s+their\s+response\s+for\s+submittal/i.exec(subject);
  const submitterMatch = /submitter\s+(.+?)\s+updated\s+their\s+response/i.exec(subject);
  const newforma = /submittal\s+(responded\s+to(?:\s+and\s+closed)?|received|forwarded|closed)/i.exec(subject);

  if (approverMatch) {
    kind = "response";
    role = approverRole(approverMatch[1], approvers);
    const said = new RegExp(`${escapeRe(approverMatch[1])}\\s+(.+?)\\s+this\\s+submittal`, "i").exec(body);
    response = normalizeResponse(responseField) || (said && normalizeResponse(said[1]));
    title = after(subject, /updated\s+their\s+response\s+for\s+submittal\s+[^,]+,\s*/i);
  } else if (submitterMatch) {
    kind = "submitted";
    role = "submitter";
    title = after(subject, /updated\s+their\s+response\s+for\s+submittal\s+[^,]+,\s*/i);
  } else if (newforma && (CONSULTANT_MARKERS.test(`${from}\n${body}`) || /^project:/i.test(subject))) {
    role = "consultant";
    const action = field(body, "Action");
    if (/responded|closed/i.test(newforma[1])) {
      kind = "response";
      response = normalizeResponse(action) || "Returned";
    } else {
      kind = "received";
    }
    const t = /-\s*submittal\s+[a-z ]+?\s+-\s+(.+?)\s+-\s+submittal:/i.exec(subject);
    title = t ? t[1] : null;
    if (title) title = title.replace(ID_RE, "").replace(/^\s*\d{2,3}R\d+\s*/i, "");
  } else if (/new\s+submittal/i.test(subject) || /created\s+this\s+submittal/i.test(body)) {
    kind = "new";
    title = after(subject, /new\s+submittal\s+[^,]+,\s*/i);
  } else if (/submittal\s+distributed/i.test(subject) || /distributed\s+this\s+submittal/i.test(body)) {
    kind = "distributed";
    response = normalizeResponse(responseField);
    title = after(subject, /submittal\s+distributed\s+[^,]+,\s*/i);
  } else if (fileStatus(subject) || fileStatus(file)) {
    kind = "file";
    role = "consultant";
    response = fileStatus(subject) || fileStatus(file);
    title = after(subject, /revision\s*\d+\s*:?\s*/i);
  } else if (/submittal\s*#\s*\d{2}\s\d{2}\s\d{2}/i.test(subject)) {
    kind = "transmittal";
    response = normalizeResponse(responseField);
    title = after(subject, /revision\s*\d+\s*:\s*/i);
  } else if (fileNames.length || source === "procoreInbox" || source === "drive") {
    kind = "file";
  } else {
    return null; // a passing mention of a submittal number is not a submittal event
  }

  // Files attached to any notice: a stamped name tells the consultant's answer when the mail didn't.
  let stamp = null;
  for (const f of [...fileNames, ...bodyFiles.filter((f) => !/^transmittal/i.test(f))]) if ((stamp = fileStatus(f))) break;
  if (kind === "file" && !response && stamp) {
    response = stamp;
    role = "consultant";
  }
  // An attachment in ordinary mail is only a submittal event when it is stamped or the mail is about a submittal.
  if (kind === "file" && !trusted && !stamp && !/submittal/i.test(subject)) return null;

  if (!title && bodySubmittal) {
    const t = /submittal\s*#?\s*\d{2}\s\d{2}\s\d{2}[^\s:]*\s*:\s*([^\n]+)/i.exec(body);
    if (t) title = t[1];
  }
  if (!title) title = cleanTitle(String(file || subject).replace(ID_RE, "").replace(/^\s*\d{2,3}R\d+\s*/i, "").replace(/^(REVIEWED AS NOTED|REVIEWED|REVISE AND RESUBMIT)_?Submittal\s*#?/i, ""));

  const date = normalizeDate(notice.date) || null;
  const driveLink = safeDriveLink(notice.driveLink || notice.link);
  const event = {
    key: id.key,
    spec: id.spec,
    number: id.number,
    rev: id.rev,
    kind,
    role,
    response,
    type: type ? type.slice(0, 60) : null,
    title: cleanTitle(title),
    date,
    driveLink: driveLink && (kind === "file" || stamp || /\.pdf$/i.test(file)) ? driveLink : null,
    stamped: Boolean(stamp),
  };
  event.id = eventHash([event.key, event.rev, kind, role, response, date, event.driveLink, subject.slice(0, 120), file.slice(0, 120)]);
  return event;
}

function escapeRe(s) {
  return String(s).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function after(text, re) {
  const m = re.exec(text);
  return m ? text.slice(m.index + m[0].length) : null;
}

// ---------------------------------------------------------------------------------------------------------------------
// Briefing payloads -> notices

/** Every notice a briefing / wrap-up / register post carries: dedicated submittal notices, mail, Procore saves, Drive. */
function noticesFromPayload(body) {
  const out = [];
  const list = (v) => (Array.isArray(v) ? v : []);
  for (const n of list(body.submittalNotices)) out.push({ ...n, source: n && n.source === "drive" ? "drive" : n && n.source === "procoreInbox" ? "procoreInbox" : "mail" });
  for (const thread of list(body.mail)) {
    for (const m of list(thread && thread.messages)) {
      out.push({ subject: m.subject || thread.subject, body: m.body, date: m.date, from: m.from, attachments: m.attachments, source: "mail" });
    }
  }
  for (const row of list(body.procoreInbox)) {
    if (!row || (row.type && !/submittal/i.test(String(row.type)))) continue;
    out.push({ subject: row.subject, file: row.file, driveLink: row.driveLink, date: row.date || row.emailDate || row.saved, source: "procoreInbox" });
  }
  for (const f of list(body.driveFiles)) {
    if (!f || !/\.pdf$/i.test(String(f.name || ""))) continue;
    if (!parseSubmittalId(f.name)) continue;
    out.push({ subject: f.name, file: f.name, driveLink: f.link, date: f.modified, source: "drive" });
  }
  return out.slice(0, 5000);
}

// ---------------------------------------------------------------------------------------------------------------------
// Events -> register entry

function byDate(a, b) {
  return String(a.date || "").localeCompare(String(b.date || ""));
}

/** Status of one revision from its events (sorted oldest first). */
function revisionStatus(events) {
  const sorted = [...events].sort(byDate);
  const last = (pred) => {
    for (let i = sorted.length - 1; i >= 0; i--) if (pred(sorted[i])) return sorted[i];
    return null;
  };
  const consultant = last((e) => e.role === "consultant" && e.response && FINAL_RESPONSES.has(e.response) && e.response !== "Returned") ||
    last((e) => e.kind === "distributed" && e.response && FINAL_RESPONSES.has(e.response));
  if (consultant) return { status: consultant.response, date: consultant.date };
  const matheson = last((e) => e.role === "matheson" && e.response && e.response !== "Submitted");
  const returned = last((e) => (e.role === "consultant" && e.response) || e.kind === "distributed");
  if (matheson && (!returned || byDate(matheson, returned) >= 0)) {
    if (matheson.response === "Revise and resubmit" || matheson.response === "Rejected") return { status: matheson.response, date: matheson.date };
    return { status: "With consultant", date: matheson.date };
  }
  if (returned) return { status: "Returned", date: returned.date };
  const other = last((e) => e.role === "other" && e.response && e.response !== "Submitted");
  if (other) return { status: "With consultant", date: other.date };
  const received = last((e) => e.kind === "received");
  if (received) return { status: "With consultant", date: received.date };
  const first = sorted.find((e) => ["new", "submitted", "transmittal", "response"].includes(e.kind)) || sorted[0];
  return { status: "In review", date: first ? first.date : null };
}

function manualFor(key) {
  return MANUAL.filter((m) => `${m.spec}-${m.number}` === key);
}

/**
 * The register entry for one submittal from its stored events (and the manual fixes).
 * Returns null when it is not a shop drawing.
 */
function computeEntry({ key, spec, number, events = [] }) {
  const list = events.filter((e) => e && e.key === key);
  const manual = manualFor(key);
  if (!list.length && !manual.length) return null;
  spec = spec || (list[0] && list[0].spec) || (manual[0] && manual[0].spec);
  number = number ?? (list[0] && list[0].number) ?? (manual[0] && manual[0].number);

  // Shop drawings only: Procore's type when any notice gave it, else the title.
  const typed = list.filter((e) => e.type).sort(byDate).pop();
  const titles = list.filter((e) => e.title && ["response", "new", "submitted", "distributed", "transmittal", "received"].includes(e.kind)).sort(byDate);
  const anyTitle = titles.length ? titles[titles.length - 1].title : (list.find((e) => e.title) || {}).title;
  const title = anyTitle || (manual[0] && manual[0].title) || null;
  let shopDrawing = typed ? isShopDrawingType(typed.type) : looksLikeShopDrawing(title);
  if (manual.length) shopDrawing = true;
  if (!shopDrawing) return null;

  // Events without a revision belong to the highest revision seen.
  const revs = list.map((e) => e.rev).filter((r) => Number.isInteger(r));
  const mailMax = revs.length ? Math.max(...revs) : null;
  const byRev = new Map();
  for (const e of list) {
    const r = Number.isInteger(e.rev) ? e.rev : mailMax ?? 0;
    if (!byRev.has(r)) byRev.set(r, []);
    byRev.get(r).push(e);
  }
  const history = [...byRev.keys()].sort((a, b) => a - b).map((rev) => ({ rev, ...revisionStatus(byRev.get(rev)) }));

  let check = false;
  for (const m of manual) {
    if (mailMax !== null && mailMax > m.rev) continue;
    const mailRev = history.find((h) => h.rev === m.rev);
    const dated = m.date ? `${m.date}T00:00` : null;
    const mailWins = mailRev && dated && mailRev.date && mailRev.date.slice(0, 10) > m.date && mailRev.status !== "In review";
    if (mailWins) continue;
    const entry = { rev: m.rev, status: m.status, date: dated || (mailRev && mailRev.date) || null, manual: true };
    if (/check/i.test(m.status)) check = true;
    if (mailRev) Object.assign(mailRev, entry);
    else history.push(entry);
  }
  history.sort((a, b) => a.rev - b.rev);
  const latest = history[history.length - 1];

  // Drive link: the latest revision's stamped / review file first, then any file of that revision.
  const latestEvents = (byRev.get(latest.rev) || []).filter((e) => e.driveLink).sort(byDate);
  const linkEvent = latestEvents.filter((e) => e.stamped).pop() || latestEvents.pop();

  return {
    key,
    spec,
    number,
    title,
    discipline: disciplineFor(spec),
    latestRev: latest.rev,
    status: latest.status,
    statusDate: latest.date ? latest.date.slice(0, 10) : null,
    driveLink: linkEvent ? linkEvent.driveLink : null,
    check,
    history: history.map((h) => ({ rev: h.rev, status: h.status, date: h.date ? h.date.slice(0, 10) : null })),
  };
}

/** The public view of one entry: spec, rev, title, status, date, discipline, Drive link. */
function publicEntry(entry) {
  return {
    spec: `${entry.spec}-${entry.number}`,
    rev: entry.latestRev,
    title: entry.title || "",
    status: entry.status,
    date: entry.statusDate,
    discipline: entry.discipline,
    driveLink: entry.driveLink || null,
  };
}

function stripEvent(e) {
  const { key, spec, number, ...rest } = e; // eslint-disable-line no-unused-vars
  return rest;
}

// ---------------------------------------------------------------------------------------------------------------------
// Firestore

/**
 * Adds the notices' events to `shopDrawingRegister` (one transaction per submittal). Re-posting the same notice is a
 * no-op: event ids are hashes of what the notice said.
 */
async function updateRegister({ db, FieldValue, notices, logger }) {
  const events = [];
  for (const n of notices || []) {
    try {
      const e = parseNotice(n);
      if (e) events.push(e);
    } catch (err) {
      if (logger) logger.warn("shopDrawingRegister: notice skipped", { errorMessage: err && err.message });
    }
  }
  const groups = new Map();
  for (const e of events) {
    if (!groups.has(e.key)) groups.set(e.key, []);
    groups.get(e.key).push(e);
  }
  let added = 0;
  const keys = [...groups.keys()];
  for (let i = 0; i < keys.length; i += 10) {
    await Promise.all(keys.slice(i, i + 10).map(async (key) => {
      const fresh = groups.get(key);
      const ref = db.collection(COL_REGISTER).doc(docIdFor(key));
      await db.runTransaction(async (tx) => {
        const snap = await tx.get(ref);
        const stored = (snap.exists && snap.get("events")) || {};
        let changed = 0;
        for (const e of fresh) {
          if (stored[e.id]) continue;
          stored[e.id] = stripEvent(e);
          changed++;
        }
        if (!changed && snap.exists) return;
        let ids = Object.keys(stored);
        if (ids.length > MAX_EVENTS_PER_DOC) {
          ids.sort((a, b) => String(stored[a].date || "").localeCompare(String(stored[b].date || "")));
          for (const id of ids.slice(0, ids.length - MAX_EVENTS_PER_DOC)) delete stored[id];
          ids = Object.keys(stored);
        }
        const { spec, number } = fresh[0];
        const entry = computeEntry({ key, spec, number, events: ids.map((id) => ({ key, spec, number, ...stored[id] })) });
        tx.set(ref, {
          key,
          spec,
          number,
          events: stored,
          shopDrawing: Boolean(entry),
          ...(entry ? { title: entry.title, discipline: entry.discipline, latestRev: entry.latestRev, status: entry.status, statusDate: entry.statusDate, driveLink: entry.driveLink, history: entry.history } : {}),
          updatedAt: FieldValue.serverTimestamp(),
        });
        added += changed;
      });
    }));
  }
  return { notices: (notices || []).length, events: events.length, added, submittals: keys.length };
}

/** The whole register, computed from the stored events plus the manual fixes, shop drawings only. */
async function loadRegister({ db }) {
  const snap = await db.collection(COL_REGISTER).get();
  const seen = new Set();
  const entries = [];
  snap.forEach((doc) => {
    const d = doc.data() || {};
    if (!d.key) return;
    seen.add(d.key);
    const events = Object.values(d.events || {}).map((e) => ({ key: d.key, spec: d.spec, number: d.number, ...e }));
    const entry = computeEntry({ key: d.key, spec: d.spec, number: d.number, events });
    if (entry) entries.push(entry);
  });
  for (const m of MANUAL) {
    const key = `${m.spec}-${m.number}`;
    if (seen.has(key)) continue;
    seen.add(key);
    entries.push(computeEntry({ key, spec: m.spec, number: m.number, events: [] }));
  }
  entries.sort((a, b) => a.spec.localeCompare(b.spec) || a.number - b.number);
  return entries;
}

function createRegisterApiHandler({ db, logger }) {
  return async (req, res) => {
    res.set("Cache-Control", "public, max-age=300");
    if (req.method !== "GET") {
      res.status(405).json({ ok: false, error: "method_not_allowed" });
      return;
    }
    try {
      const entries = await loadRegister({ db });
      res.status(200).json({ ok: true, generatedAt: new Date().toISOString(), count: entries.length, submittals: entries.map(publicEntry) });
    } catch (err) {
      logger.error("shopDrawingRegister: read failed", { errorMessage: err && err.message });
      res.status(500).json({ ok: false, error: "register_unavailable" });
    }
  };
}

module.exports = {
  COL_REGISTER,
  MANUAL,
  parseSubmittalId,
  docIdFor,
  normalizeResponse,
  disciplineFor,
  looksLikeShopDrawing,
  fileStatus,
  parseNotice,
  noticesFromPayload,
  revisionStatus,
  computeEntry,
  publicEntry,
  updateRegister,
  loadRegister,
  createRegisterApiHandler,
};
