"use strict";

/**
 * Docksteader shop drawing register.
 *
 * The Procore Inbox Apps Script forwards Docksteader submittal notices (Procore approver / new / distributed / status
 * mail in both the 2025 and the 2026 layouts, Procore transmittals, Diamond Schmitt Newforma notices and the files
 * saved from them). Each notice becomes a small event (submittal key, revision, what happened, whose response) kept in
 * one Firestore document per submittal in `shopDrawingRegister`. The register on the Shop Drawing Portal is computed
 * from those events and from Marwan's list of Dec 13, 2026:
 *
 *  - Matheson (Alvin Hernandez, Hari Singh, Kathy Schaeffer) reviews first; a Matheson-only response reads "With
 *    consultant", unless Matheson sent it back (Revise and resubmit / Rejected).
 *  - The consultant (Diamond Schmitt, or any approver after Matheson) governs: its latest response on the latest
 *    revision is the status. A distribution or a Procore transmittal carries the final response.
 *  - The Dec 13 list stands for its revision unless the mail is newer: a higher revision, a further step on the same
 *    revision (in review → with consultant → a response), or a response dated after Dec 13.
 *  - Only shop drawings: the list is the complete set as of Dec 13, plus the 16 Procore-typed shop drawings Marwan
 *    added on Dec 14 (ADDED, tracked from the mail alone); any other submittal joins only when it first appears in
 *    the mail after Dec 13 and Procore's type is "Shop drawing" (not a PDS).
 *
 * Stored events carry no names, prices or mail text: key, revision, kind, role, response, type, title, date and a Drive
 * link. The public API returns only spec, rev, title, status, date, discipline and Drive link.
 */

const crypto = require("node:crypto");

const COL_REGISTER = "shopDrawingRegister";
const BACKFILL_DOC = "_backfill";
const MAX_EVENTS_PER_DOC = 200;

const MATHESON_NAMES = /\b(alvin\s+hernandez|hernandez,\s*alvin|hari\s+singh|singh,\s*hari|kathy\s+schaeffer|schaeffer,\s*kathy)\b/i;
const CONSULTANT_MARKERS = /diamond\s+schmitt|\bDSA\b|dsai\.ca|newforma/i;
const AUTOMATED_SUMMARY = /docksteader\s*\/\s*matheson digest|docksteader (briefing|wrap-?up)/i;
const DOCKSTEADER = /docksteader|2025-048|\bPRPS\b/i;

// ---------------------------------------------------------------------------------------------------------------------
// Marwan's list of the 69 Docksteader shop drawings, latest revision and status as of Dec 13, 2026.

const AS_OF = "2026-12-13";
const LIST_TEXT =
  "03 11 00-19 R0 RAN; 03 20 00-18 R2 WithCons; 03 20 00-26 R2 WithCons; 03 20 00-28 R1 InRev; 03 20 00-37 R2 WithCons; " +
  "03 20 00-38 R2 WithCons; 03 20 00-40 R2 RAN; 03 20 00-41 R0 WithCons; 03 20 00-43 R3 InRev; 03 20 00-49 R1 Rev; " +
  "03 35 00-1 R0 WithCons; 03 35 00-3 R4 InRev; 03 45 00-47 R0 Rev; 05 12 00-56 R1 RAN; 05 12 00-60 R2 RAN; " +
  "05 12 00-61 R0 WithCons; 05 12 00-81 R0 RAN; 05 31 00-6 R0 RAN; 05 50 00-5 R0 WithCons; 05 50 00-7 R1 WithCons; " +
  "05 50 00-11 R0 RAN; 05 51 00-1 R0 R&R; 05 51 00-3 R3 InRev; 05 73 13-2 R1 InRev; 07 46 18-5 R3 Rev; " +
  "07 52 16-6 R2 RAN; 07 52 16-16 R2 RAN; 07 81 23-1 R0 RAN; 08 11 13-2 R1 RAN; 08 11 70-8 R1 InRev; " +
  "08 33 23.13-1 R2 InRev; 08 33 24-1 R3 RAN; 08 36 13-1 R1 InRev; 08 44 13-15 R3 InRev; 08 44 13-18 R0 InRev; " +
  "09 51 26-2 R1 InRev; 10 22 13-1 R0 RAN; 10 51 13-1 R2 RAN; 11 11 26-1 R2 WithCons; 11 13 00-2 R4 WithCons; " +
  "11 81 29-1 R2 Void; 12 48 16-1 R0 RAN; 12 48 16-2 R0 R&R; 14 21 23-1 R3 RAN; 21 13 00-82 R2 Rev; " +
  "22 05 00-14 R1 Rev; 22 05 00-18 R0 Rev; 22 05 00-19 R0 Rev; 22 05 00-20 R0 Rev; 22 11 00-7 R0 InRev; " +
  "23 05 00-4 R0 WithCons; 23 05 48-23 R1 RAN; 23 21 23-3 R1 InRev; 23 34 00-4 R1 RAN; 23 36 00-4 R1 Rev; " +
  "23 36 00-5 R0 RAN; 23 36 00-6 R0 Rev; 23 36 00-7 R0 RAN; 23 36 00-8 R0 RAN; 23 57 00-1 R1 WithCons; " +
  "23 73 11-1 R1 R&R; 23 73 11-7 R0 RAN; 23 83 00-2 R2 InRev; 25 30 01-1 R2 InRev; 26 12 00-1 R0 RAN; " +
  "26 12 00-2 R0 R&R; 27 00 04-3 R0 WithCons; 32 80 00-2 R1 InRev; 33 41 00-6 R1 RAN";
const LIST_STATUS = {
  RAN: "Reviewed as noted",
  Rev: "Reviewed",
  InRev: "In review",
  WithCons: "With consultant",
  "R&R": "Revise and resubmit",
  Void: "Void",
};
// Dates and titles known from the earlier portal fixes; the AHU set is to be checked.
const LIST_DATES = {
  "08 44 13-15": "2026-10-06",
  "23 83 00-2": "2026-10-16",
  "21 13 00-82": "2026-12-03",
  "32 80 00-2": "2026-11-16",
  "08 33 24-1": "2026-09-17",
  "03 20 00-49": "2026-10-29",
};
const LIST_TITLES = {
  "08 44 13-15": "Curtainwall Shop Drawings",
  "23 83 00-2": "Radiant Slab Heating & Cooling · Snow Melt",
  "21 13 00-82": "Sprinkler Shop Drawings & Hydraulic Calculations",
  "32 80 00-2": "Irrigation System Shop Drawings",
  "08 33 24-1": "Fire Doors",
  "23 73 11-1": "Air Handling Units · DOAS 1, 2 & 3",
  // No Docksteader mail for these two; titles from the saved files and the first register.
  "08 36 13-1": "Revised Sectional Steel Doors Shop Drawings",
  "12 48 16-1": "Entrance Floor Grilles",
};
const LIST_CHECK = new Set(["23 73 11-1"]);

const LIST = LIST_TEXT.split(";").map((item) => {
  const m = /^\s*(\d{2} \d{2} \d{2}(?:\.\d{2})?)-(\d+) R(\d+) (\S+)\s*$/.exec(item);
  if (!m || !LIST_STATUS[m[4]]) throw new Error(`bad list item: ${item}`);
  const key = `${m[1]}-${Number(m[2])}`;
  const check = LIST_CHECK.has(key);
  return {
    key,
    spec: m[1],
    number: Number(m[2]),
    rev: Number(m[3]),
    status: LIST_STATUS[m[4]] + (check ? " · check" : ""),
    date: LIST_DATES[key] || null,
    title: LIST_TITLES[key] || null,
    check,
  };
});
const LIST_BY_KEY = new Map(LIST.map((l) => [l.key, l]));

// Shop drawings Procore typed as such that the Dec 13 list left out; Marwan added them on Dec 14. Their revision and
// status come from the mail alone.
// Marwan's call (Dec 14): the skylight shop drawing is R1, reviewed as noted Jun 16 (R2 is test data). Stands while R1
// is the latest shop drawing revision and the mail shows nothing further on it.
const PINNED = new Map([["08 63 00-1", { rev: 1, status: "Reviewed as noted", date: "2026-06-16" }]]);

const ADDED = new Set([
  "03 20 00-45", "03 20 00-47", "03 20 00-50", "03 45 00-44", "05 21 00-57", "05 51 00-4", "07 42 96-7", "08 33 23.13-11",
  "08 42 31-3", "08 63 00-1", "22 40 00-4", "22 40 00-5", "26 29 10-1", "26 35 33.01-56", "33 41 00-9", "33 46 11-2",
]);

// ---------------------------------------------------------------------------------------------------------------------
// Submittal ids

// "08 44 13-15.3", "(#03 20 00-38.2:", "26 09 23.05-56.0", "03 20 00-028-R0", "03 20 00-26-R3-Revised",
// "07 52 16-16 Revision 2", "07 27 14-4-2", "08 33 24-1".
const ID_RE =
  /(?<![\d.])(\d{2})\s(\d{2})\s(\d{2})(?:\.(\d{2}))?\s?-\s?0*(\d{1,3})(?:(?:\.|\s?-\s?R?|\s?R|\s+Rev(?:ision)?\.?\s*#?)\s*(\d{1,2}))?(?!\d)/i;

function parseSubmittalId(text) {
  const m = ID_RE.exec(String(text || ""));
  if (!m) return null;
  const spec = `${m[1]} ${m[2]} ${m[3]}${m[4] ? `.${m[4]}` : ""}`;
  const number = Number(m[5]);
  const rev = m[6] === undefined ? null : Number(m[6]);
  return { spec, number, rev, key: `${spec}-${number}`, index: m.index, end: m.index + m[0].length };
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
  if (/^void/.test(t)) return "Void";
  if (/reviewed\s*(as|with)\s*not(ed|es)|approved\s*as\s*noted|\bran\b|make\s+corrections\s+noted|furnish\s+as\s+corrected/.test(t)) return "Reviewed as noted";
  if (/^(reviewed|approved|no exceptions taken|accepted)\b/.test(t)) return "Reviewed";
  if (/for\s+record|information\s+only|\bfyi\b|no\s+review/.test(t)) return "For record";
  if (/^(submitted|pending|in\s+review|open)\b/.test(t)) return "Submitted";
  return null;
}

const FINAL_RESPONSES = new Set(["Reviewed", "Reviewed as noted", "Revise and resubmit", "Rejected", "For record", "Void"]);

/** Progress of a status: in review < with consultant < a response. */
function statusRank(status) {
  const s = String(status || "");
  if (/^in review/i.test(s)) return 1;
  if (/consultant|returned/i.test(s)) return 2;
  return 3;
}

function isShopDrawingType(type) {
  if (!type) return null;
  return /shop\s*drawing/i.test(type);
}

const NOT_SHOP_WORDS =
  /sample|colou?r|product\s+data|\bPDS\b|substitution|schedule|cash\s*flow|labou?r\s+rate|warrant|mock-?\s?up|certificate|test\s+report|\bO\s*&\s*M\b|maintenance\s+manual|close-?out|\bLEED\b|\bS?DS\b|safety\s+data|data\s+sheets?|cut\s+sheets?|literature|qualification|mix\s+design|insurance|\bbond\b|letter\b|\bfinish(es)?\b/i;

/** True when a title reads like a shop drawing; used only when Procore's "Type" is unknown. */
function looksLikeShopDrawing(title) {
  const t = String(title || "");
  if (/shop\s*dr(awing|wg)/i.test(t)) return true;
  if (NOT_SHOP_WORDS.test(t)) return false;
  return /drawing|\bdwgs?\b|layout|reinforc|rebar|calculation/i.test(t);
}

function disciplineFor(spec) {
  const s = String(spec || "");
  const m = /^(\d{2}) (\d)(\d)/.exec(s);
  if (!m) return "Other";
  const div = Number(m[1]);
  const sub = Number(m[2]);
  if (/^03 (20|35) /.test(s)) return "Rebar";
  if (div === 3 || div === 4 || div === 5) return "Structural";
  if (div === 7) return sub === 4 ? "Cladding & Soffit" : "Envelope & Roofing";
  if (div === 8) return sub === 4 || sub === 5 || sub === 6 || sub === 8 ? "Glazing" : "Doors & Hardware";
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

/** Procore pads its 2025 mail with invisible characters, and its links run to hundreds of characters. */
function cleanText(text) {
  return String(text || "")
    .replace(/[͏﻿​-‏­⁠᠎]/g, "")
    .replace(/ /g, " ")
    .replace(/<(?:https?|mailto):[^>\s]*>/g, "")
    .replace(/\[https?:[^\]\s]*\]/g, "")
    .replace(/[ \t]+/g, " ")
    .replace(/\n[ \t]*(?:\n[ \t]*)+/g, "\n")
    .trim();
}

/** "Type: | Shop drawing", "Type: Shop drawing" or "Type:" with the value on the next line. */
function fieldsOf(body, name) {
  const re = new RegExp(`(?:^|\\n)[ \\t|]*${name}[ \\t]*:[ \\t|]*([^\\n]*)`, "gi");
  const out = [];
  let m;
  while ((m = re.exec(body))) {
    let value = m[1].replace(/\|/g, " ").trim();
    if (!value) {
      // The value on the next line, unless that line is another label.
      const next = /^\n[ \t|]*([^\n]*)/.exec(body.slice(m.index + m[0].length));
      const line = next ? next[1].replace(/\|/g, " ").trim() : "";
      if (line && !/^[A-Z][A-Za-z' ()#]{1,40}:/.test(line)) value = line;
    }
    if (value) out.push(value);
  }
  return out;
}

function field(body, name) {
  return fieldsOf(body, name)[0] || null;
}

function cleanTitle(title) {
  let t = String(title || "")
    .replace(/\s*\.(pdf|txt)$/i, "")
    .replace(/[_-](RR|RN|RAN|R)$/i, "")
    .replace(/^\s*(title\s*:\s*)/i, "")
    .replace(/^[\s,:.\-–]*(R\d{1,2}\s*[-–:]\s*)?(revision\s*\d+\s*:?\s*)?/i, "")
    .replace(/\s+/g, " ")
    .replace(/[\s.\-–]*\(\s*$/, "")
    .replace(/^[\s,:.\-–]+|[\s,:.\-–]+$/g, "");
  // "(#03 20 00-38.2: Title (R7 only))" leaves one ")" too many.
  while (t.endsWith(")") && (t.match(/\)/g) || []).length > (t.match(/\(/g) || []).length) t = t.slice(0, -1).trim();
  return t ? t.slice(0, 160) : null;
}

/** A stamp in a file name: RAN / RN reviewed as noted, RR revise and resubmit, or a "REVIEWED AS NOTED_" prefix. */
function fileStatus(name) {
  const n = String(name || "").replace(/\.pdf$/i, "");
  const prefix = /^(REVIEWED AS NOTED|REVIEWED|REVISE AND RESUBMIT|REJECTED|APPROVED AS NOTED|APPROVED)[_\s-]/i.exec(n);
  if (prefix) return normalizeResponse(prefix[1]);
  if (/(^|[_\s(\-])(RAN|RN)(pdf)?(\)|[_\s.\-]|$)/.test(n)) return "Reviewed as noted";
  if (/\(R\s*&\s*R\)|(^|[_\s\-])R&R([_\s.\-]|$)/i.test(n)) return "Revise and resubmit";
  if (/(^|[_\s(\-])RR(\)|[_\s.\-]|$)/.test(n)) return "Revise and resubmit";
  return null;
}

function eventHash(parts) {
  return crypto.createHash("sha1").update(JSON.stringify(parts)).digest("hex").slice(0, 16);
}

function safeDriveLink(link) {
  const s = String(link || "").trim();
  return /^https:\/\/(drive|docs)\.google\.com\//.test(s) ? s.slice(0, 300) : null;
}

function escapeRe(s) {
  return String(s).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function personKey(name) {
  return String(name || "")
    .replace(/\([^)]*\)/g, " ")
    .toLowerCase()
    .split(/[^a-z']+/)
    .filter(Boolean)
    .sort()
    .join(" ");
}

/** The approvers in order, from "A (Co), B (Co)" on one line or "Last, First (Co)" one per line. */
function approverList(body) {
  const at = body.search(/(?:^|\n)[ \t]*Approvers?[ \t]*:/i);
  if (at < 0) return [];
  let block = body.slice(at).replace(/^\s*Approvers?\s*:/i, "").slice(0, 800);
  const stop = block.search(/\n[ \t]*(Distribution|Description|Due date|Ball in court|Received from|Lead time|Responsible|Attachments|Submitter|Final due|Spec section)\b/i);
  if (stop >= 0) block = block.slice(0, stop);
  const out = [];
  const re = /([A-Za-z][^,\n()]*?(?:,\s*[A-Za-z][^,\n()]*?)?)\s*\(([^)]*)\)/g;
  let m;
  while ((m = re.exec(block))) out.push({ name: m[1].trim(), company: m[2].trim() });
  return out;
}

/** Approver role: Matheson reviews first; Diamond Schmitt, or any approver listed after Matheson, governs. */
function approverRole(name, approvers) {
  const n = String(name || "").trim();
  const company = (/\(([^)]*)\)/.exec(n) || [])[1] || "";
  if (/matheson/i.test(company) || MATHESON_NAMES.test(n)) return "matheson";
  if (CONSULTANT_MARKERS.test(n)) return "consultant";
  if (!approvers.length) return "consultant";
  const key = personKey(n);
  const idx = approvers.findIndex((a) => personKey(a.name) === key);
  if (idx < 0) return "other";
  const entry = approvers[idx];
  if (/matheson/i.test(entry.company)) return "matheson";
  if (CONSULTANT_MARKERS.test(entry.company)) return "consultant";
  const mathesonIdx = approvers.findIndex((a) => /matheson/i.test(a.company));
  if (mathesonIdx >= 0) return idx < mathesonIdx ? "pre" : "consultant";
  return idx === approvers.length - 1 ? "consultant" : "pre";
}

/** "<name> Reviewed as noted this submittal." – the approver's own words, in both Procore layouts. */
function saidResponse(body, name) {
  const re = new RegExp(`(?:^|\\n)\\s*${escapeRe(name)}\\s+(.+?)\\s+this\\s+submittal`, "gi");
  let m;
  while ((m = re.exec(body))) {
    const r = normalizeResponse(m[1]);
    if (r) return r;
  }
  return null;
}

/** The final response a distribution / status update / transmittal carries. */
function distributedResponse(body) {
  const at = body.search(/distributed\s+response/i);
  if (at >= 0) {
    const r = normalizeResponse(field(body.slice(at), "Response"));
    if (r) return r;
  }
  const all = [...fieldsOf(body, "New Response"), ...fieldsOf(body, "Response")].map(normalizeResponse).filter((r) => r && FINAL_RESPONSES.has(r));
  return all.length ? all[all.length - 1] : null;
}

/**
 * One notice -> one event, or null when it is not a Docksteader submittal notice.
 * notice: { subject, body|text, date, from, attachments: [names], file, driveLink, source }
 */
function parseNotice(notice) {
  if (!notice || typeof notice !== "object") return null;
  const rawSubject = String(notice.subject || "").replace(/\s+/g, " ").trim().slice(0, 500);
  const body = cleanText(String(notice.body || notice.text || "").slice(0, 20000)).slice(0, 8000);
  const from = String(notice.from || "");
  const file = String(notice.file || "");
  const attachments = (Array.isArray(notice.attachments) ? notice.attachments : []).map(String).slice(0, 40);
  const source = String(notice.source || "mail");
  const trusted = source === "procoreInbox" || source === "drive";
  if (AUTOMATED_SUMMARY.test(rawSubject)) return null;

  // "FW:" keeps a forwarded notice; "RE:" is a person's reply about it, not a notice.
  let subject = rawSubject;
  let reply = false;
  for (let m; (m = /^\s*(re|fw|fwd)\s*:\s*/i.exec(subject));) {
    if (/^re$/i.test(m[1])) reply = true;
    subject = subject.slice(m[0].length);
  }
  if (reply && !trusted) return null;
  if (!trusted && !DOCKSTEADER.test(`${subject}\n${body}\n${from}`)) return null;

  const bodySubmittal = /submittal\s*#?\s*:?\s*(\d{2}\s\d{2}\s\d{2}[^\n:]*?)(?::|\n|$)/i.exec(body);
  const fileNames = [file, ...attachments].filter(Boolean);
  let id = parseSubmittalId(subject);
  const idFromSubject = Boolean(id);
  if (!id && field(body, "Submittal #")) id = parseSubmittalId(field(body, "Submittal #"));
  if (!id && bodySubmittal) id = parseSubmittalId(bodySubmittal[1]);
  if (!id && field(body, "Sender ID")) id = parseSubmittalId(field(body, "Sender ID"));
  if (!id) for (const f of fileNames) if ((id = parseSubmittalId(f))) break;
  if (!id && /transferred files/i.test(body)) id = parseSubmittalId(body.slice(body.search(/transferred files/i)));
  if (!id) return null;
  if (/^01 /.test(id.spec)) return null;
  // A revision in the body fills in a subject that had none.
  if (id.rev === null) {
    for (const t of [field(body, "Submittal #"), bodySubmittal && bodySubmittal[1], field(body, "Sender ID")]) {
      const b = t && parseSubmittalId(t);
      if (b && b.key === id.key && b.rev !== null) {
        id = { ...id, rev: b.rev };
        break;
      }
    }
  }

  const type = field(body, "Type");
  const approvers = approverList(body);
  const subjectRest = idFromSubject ? subject.slice(id.end) : "";
  let kind = null;
  let role = null;
  let response = null;

  const approverMatch = /approver\s+(.+?)\s+updated\s+their\s+response\s+for\s+submittal/i.exec(subject);
  const submitterMatch = /submitter\s+(.+?)\s+updated\s+their\s+response/i.exec(subject);
  const newforma = /submittal\s+(responded\s+to(?:\s+and\s+closed)?|received|forwarded|closed)/i.exec(subject);
  const transmittalStatus = /:\s*(REVIEWED AS NOTED|REVIEWED|REVISE AND RESUBMIT|REJECTED|VOID|FOR RECORD|APPROVED AS NOTED|APPROVED)\s*-\s*Submittal\s*#/i.exec(subject);

  if (approverMatch) {
    kind = "response";
    role = approverRole(approverMatch[1], approvers);
    response = saidResponse(body, approverMatch[1]) || normalizeResponse(field(body, "New Response")) || normalizeResponse(field(body, "Response"));
  } else if (submitterMatch) {
    kind = "submitted";
    role = "submitter";
  } else if (newforma && (CONSULTANT_MARKERS.test(`${from}\n${body}`) || /^project:/i.test(subject))) {
    role = "consultant";
    if (/responded|closed/i.test(newforma[1])) {
      kind = "response";
      response = normalizeResponse(field(body, "Action"));
    } else {
      kind = "received";
    }
  } else if (transmittalStatus) {
    kind = "distributed";
    response = normalizeResponse(transmittalStatus[1]);
  } else if (/new\s+submittal/i.test(subject) || /created\s+this\s+submittal/i.test(body)) {
    kind = "new";
  } else if (/submittal\s+distributed|status\s+update\s+on\s+submittal/i.test(subject) || /distributed\s+this\s+submittal/i.test(body)) {
    kind = "distributed";
    response = distributedResponse(body);
  } else if (fileStatus(subject) || fileStatus(file)) {
    kind = "file";
    role = "consultant";
    response = fileStatus(subject) || fileStatus(file);
  } else if (/submittal\s*#\s*\d{2}\s\d{2}\s\d{2}/i.test(subject)) {
    kind = "transmittal";
    response = distributedResponse(body);
  } else if (trusted) {
    kind = "file";
  } else {
    // Ordinary mail: only a stamped attachment of this submittal counts.
    kind = "file";
  }

  // A stamped file of this submittal tells the consultant's answer when nothing else did.
  let stamp = null;
  // Procore lists its attachments as lines of the body ("027R3 03 20 00-26.3 … _RN.pdf").
  const bodyFiles = (body.match(/[^\n<>:]{3,200}\.pdf\b/gi) || []).map((f) => f.trim()).filter((f) => !/^transmittal/i.test(f)).slice(0, 20);
  let attachedStamp = false;
  for (const f of [...fileNames, ...bodyFiles]) {
    const fid = parseSubmittalId(f);
    if (fid && fid.key !== id.key) continue;
    if ((stamp = fileStatus(f))) {
      attachedStamp = fileNames.includes(f);
      break;
    }
  }
  if (kind === "file") {
    // In ordinary mail only a stamped file actually attached counts, not one named in the text.
    if (!trusted && !attachedStamp) return null;
    if (!response && stamp) {
      response = stamp;
      role = "consultant";
    }
    if (!trusted && !stamp) return null;
  }

  // Title: Procore's "Title:" line, then "Submittal ID: Title.", then what the subject says after the number.
  let title = field(body, "Title");
  if (!title && bodySubmittal) {
    const t = /submittal\s*#?\s*\d{2}\s\d{2}\s\d{2}[^\s:]*\s*:\s*([^\n]+)/i.exec(body);
    if (t) title = t[1].replace(/\.\s*$/, "");
  }
  if (!title && newforma) {
    const t = /-\s*submittal\s+[a-z ]+?\s+-\s+(.+?)\s+-\s+submittal:/i.exec(subject);
    if (t) title = t[1].replace(ID_RE, "").replace(/^\s*\d{2,3}R\d+\s*/i, "");
  }
  if (!title && subjectRest) title = subjectRest.replace(/^\s*,?\s*title\s*:/i, "");
  if (!title && (kind === "file" || trusted)) {
    title = String(file || subject).replace(ID_RE, "").replace(/^\s*\d{2,3}R\d+\s*/i, "").replace(/^(REVIEWED AS NOTED|REVIEWED|REVISE AND RESUBMIT)_?Submittal\s*#?/i, "").replace(/^\s*Submittal\s*/i, "");
  }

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

/** Status of one revision from its events. */
function revisionStatus(events) {
  const sorted = [...events].sort(byDate);
  const last = (pred) => {
    for (let i = sorted.length - 1; i >= 0; i--) if (pred(sorted[i])) return sorted[i];
    return null;
  };
  const final = last((e) => e.response && FINAL_RESPONSES.has(e.response) && (e.role === "consultant" || e.kind === "distributed"));
  if (final) return { status: final.response, date: final.date };
  const matheson = last((e) => e.role === "matheson" && e.response && e.response !== "Submitted");
  if (matheson) {
    if (matheson.response === "Revise and resubmit" || matheson.response === "Rejected" || matheson.response === "Void") return { status: matheson.response, date: matheson.date };
    return { status: "With consultant", date: matheson.date };
  }
  const returned = last((e) => e.role === "consultant" && e.kind === "response");
  if (returned) return { status: "Returned", date: returned.date };
  const other = last((e) => (e.role === "other" && e.response && e.response !== "Submitted") || e.kind === "received");
  if (other) return { status: "With consultant", date: other.date };
  const first = sorted.find((e) => ["new", "submitted", "transmittal", "response", "distributed"].includes(e.kind)) || sorted[0];
  return { status: "In review", date: first ? first.date : null };
}

/**
 * The register entry for one submittal from its stored events and the Dec 13 list.
 * Returns null when it is not a shop drawing.
 */
/**
 * Revisions that are not shop drawings: every typed notice of the revision names another type (e.g. 08 63 00-1 R2,
 * "Tubular Skylights Test Data", a Test Report) while another revision of the submittal is a shop drawing.
 */
function nonShopRevisions(events) {
  const types = new Map();
  for (const e of events) {
    if (!e.type || !Number.isInteger(e.rev)) continue;
    if (!types.has(e.rev)) types.set(e.rev, []);
    types.get(e.rev).push(isShopDrawingType(e.type));
  }
  const shopRevs = [...types].filter(([, t]) => t.some(Boolean)).map(([r]) => r);
  if (!shopRevs.length) return new Set();
  return new Set([...types].filter(([, t]) => !t.some(Boolean)).map(([r]) => r));
}

function computeEntry({ key, spec, number, events = [] }) {
  const all = events.filter((e) => e && e.key === key);
  const skip = nonShopRevisions(all);
  const list = all.filter((e) => !(Number.isInteger(e.rev) && skip.has(e.rev)));
  const listed = LIST_BY_KEY.get(key) || null;
  if (!list.length && !listed) return null;
  spec = spec || (list[0] && list[0].spec) || (listed && listed.spec);
  number = number ?? (list[0] && list[0].number) ?? (listed && listed.number);

  // Title: the longest one given for the highest revision (subject lines get cut short), from notices before files.
  const titled = list.filter((e) => e.title && e.kind !== "file");
  const pool = titled.length ? titled : list.filter((e) => e.title);
  const topRev = Math.max(-1, ...pool.map((e) => (Number.isInteger(e.rev) ? e.rev : -1)));
  const best = pool.filter((e) => (Number.isInteger(e.rev) ? e.rev : -1) === topRev).sort((a, b) => b.title.length - a.title.length)[0];
  const title = (best && cleanTitle(best.title)) || (listed && listed.title) || null;
  if (!listed && !ADDED.has(key)) {
    // Not on the list: the list holds every shop drawing to Dec 13, so only a submittal first seen after it can join.
    const first = list.filter((e) => e.date).sort(byDate)[0];
    if (!first || first.date.slice(0, 10) <= AS_OF) return null;
    // Then a shop drawing only when Procore says so (or, untyped, when the title does).
    const typed = list.filter((e) => e.type).sort(byDate).pop();
    const shop = typed
      ? isShopDrawingType(typed.type) && (!/\bPDS\b|product\s+data/i.test(title || "") || /shop\s*dr/i.test(title || ""))
      : looksLikeShopDrawing(title);
    if (!shop) return null;
  }

  // Events without a revision belong to the highest revision seen.
  const revs = list.map((e) => e.rev).filter((r) => Number.isInteger(r));
  const mailMax = revs.length ? Math.max(...revs) : null;
  const byRev = new Map();
  for (const e of list) {
    const r = Number.isInteger(e.rev) ? e.rev : mailMax ?? 0;
    if (!byRev.has(r)) byRev.set(r, []);
    byRev.get(r).push(e);
  }
  const history = [...byRev.keys()].sort((a, b) => a - b).map((rev) => ({ rev, ...revisionStatus(byRev.get(rev)), source: "mail" }));

  // The Dec 13 list stands unless the mail is newer.
  if (listed && !(mailMax !== null && mailMax > listed.rev)) {
    const mailRev = history.find((h) => h.rev === listed.rev);
    let mailNewer = false;
    if (mailRev) {
      const rm = statusRank(mailRev.status);
      const rl = statusRank(listed.status);
      const mailDay = mailRev.date ? mailRev.date.slice(0, 10) : "";
      if (rm > rl) mailNewer = true;
      else if (rm === 3 && rl === 3 && mailRev.status !== listed.status.replace(/ · check$/, "") && mailDay > (listed.date || AS_OF)) mailNewer = true;
    }
    if (!mailNewer) {
      const sameRevEvents = byRev.get(listed.rev) || [];
      const submitted = sameRevEvents.filter((e) => ["new", "submitted", "transmittal", "response"].includes(e.kind)).sort(byDate)[0];
      const date = listed.date
        ? `${listed.date}T00:00`
        : mailRev && mailRev.status === listed.status
          ? mailRev.date
          : /^in review/i.test(listed.status) && submitted
            ? submitted.date
            : mailRev && statusRank(mailRev.status) === statusRank(listed.status)
              ? mailRev.date
              : null;
      const entry = { rev: listed.rev, status: listed.status, date, source: "list" };
      if (mailRev) Object.assign(mailRev, entry);
      else history.push(entry);
    }
  }
  history.sort((a, b) => a.rev - b.rev);
  const pin = PINNED.get(key);
  if (pin && history.length && history[history.length - 1].rev === pin.rev && statusRank(history[history.length - 1].status) < 3) {
    Object.assign(history[history.length - 1], { status: pin.status, date: `${pin.date}T00:00`, source: "pinned" });
  }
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
    check: /check/i.test(latest.status),
    source: latest.source,
    onList: Boolean(listed),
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
 * no-op: event ids are hashes of what the notice said. `backfill` ({stage, sent, done, version}) records the Apps
 * Script backfill's progress in the `_backfill` document.
 */
async function updateRegister({ db, FieldValue, notices, logger, backfill = null }) {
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
  if (backfill && typeof backfill === "object") {
    await db.collection(COL_REGISTER).doc(BACKFILL_DOC).set({
      stage: String(backfill.stage || "").slice(0, 20),
      sent: Number(backfill.sent) || 0,
      done: backfill.done === true,
      version: String(backfill.version || "").slice(0, 20),
      at: FieldValue.serverTimestamp(),
    }, { merge: true });
  }
  return { notices: (notices || []).length, events: events.length, added, submittals: keys.length };
}

/** The whole register, computed from the stored events plus the Dec 13 list, shop drawings only. */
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
  for (const l of LIST) {
    if (seen.has(l.key)) continue;
    seen.add(l.key);
    entries.push(computeEntry({ key: l.key, spec: l.spec, number: l.number, events: [] }));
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
  BACKFILL_DOC,
  AS_OF,
  LIST,
  ADDED,
  parseSubmittalId,
  docIdFor,
  normalizeResponse,
  disciplineFor,
  looksLikeShopDrawing,
  fileStatus,
  cleanText,
  approverList,
  parseNotice,
  noticesFromPayload,
  revisionStatus,
  computeEntry,
  publicEntry,
  updateRegister,
  loadRegister,
  createRegisterApiHandler,
};
