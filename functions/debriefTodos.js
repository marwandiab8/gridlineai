// Debrief's action items in the gridlineai to-do list, so "todos today" by text or voice covers them too.
//
// Debrief (debrief2027) sends its to-dos here whenever one changes, and a full list every few hours
// (debriefTodosSync). Each one becomes projectTodos/debrief_<Debrief to-do id> in the "home" list of the phone
// linked to the Debrief owner's email in Team, with source "debrief", the conversation's title and date, and a
// link back to it. The fixed id means a to-do sent twice is still one item. A full list also removes items
// Debrief no longer has (a re-analysis replaces untouched to-dos with new ones).
//
// Completing or reopening one here (text "done 2", or the dashboard) is sent back to Debrief
// (pushTodoStatusToDebrief in index.js calls sendStatusToDebrief), so the two never disagree for long.
//
// Edits made here (date, priority, wording) are kept: an item is only rewritten when Debrief's own copy has
// changed since the last sync (debriefSynced holds what Debrief last said).
//
// Trust: both directions carry a Google-signed ID token for the other project's Cloud Functions service account,
// with the receiving endpoint as its audience. Nothing else can call either endpoint.
const { OAuth2Client, GoogleAuth } = require("google-auth-library");
const { torontoWallTimeToIso } = require("./todoAgenda");

const DEBRIEF_CALLER = "455010582290-compute@developer.gserviceaccount.com";
const DEBRIEF_STATUS_URL = "https://northamerica-northeast1-debrief2027.cloudfunctions.net/gridlineTodoStatus";
const DEBRIEF_APP_URL = "https://debrief2027.web.app";
const COL_PROJECT_TODOS = "projectTodos";
const COL_APP_MEMBERS = "appMembers";
const HOME_PROJECT = "home";
const PRIORITY = { high: "p1", medium: "p2", low: "p3" };
const MAX_ITEMS = 2000;

function mirrorDocId(todoId) {
  return `debrief_${todoId}`;
}

function cleanText(value, max) {
  return String(value == null ? "" : value).replace(/\s+/g, " ").trim().slice(0, max);
}

function isDateKey(value) {
  return /^\d{4}-\d{2}-\d{2}$/.test(String(value || ""));
}

/** One Debrief to-do as sent, checked; null when it can't be used. */
function readItem(raw) {
  if (!raw || typeof raw !== "object") return null;
  const id = cleanText(raw.id, 200);
  const text = cleanText(raw.text, 500);
  if (!/^[A-Za-z0-9_-]{1,200}$/.test(id) || !text) return null;
  return {
    id,
    conversationId: /^[A-Za-z0-9_-]{1,200}$/.test(String(raw.conversationId || "")) ? String(raw.conversationId) : "",
    conversationTitle: cleanText(raw.conversationTitle, 200),
    conversationDate: isDateKey(raw.conversationDate) ? raw.conversationDate : null,
    kind: raw.kind === "waiting_on" ? "waiting_on" : "mine",
    text,
    owner: cleanText(raw.owner, 120),
    dueDate: isDateKey(raw.dueDate) ? raw.dueDate : null,
    dueText: cleanText(raw.dueText, 120),
    priority: PRIORITY[raw.priority] ? raw.priority : "medium",
    quote: cleanText(raw.quote, 1000),
    done: raw.done === true,
  };
}

/** The request body, checked: { ownerEmail, uid, items, deletes, fullSnapshot }. Throws a readable Error. */
function readSyncBody(body) {
  const b = body && typeof body === "object" ? body : {};
  const ownerEmail = cleanText(b.ownerEmail, 200).toLowerCase();
  const uid = cleanText(b.uid, 128);
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(ownerEmail)) throw new Error("ownerEmail is missing.");
  if (!/^[A-Za-z0-9_-]{1,128}$/.test(uid)) throw new Error("uid is missing.");
  const rawItems = Array.isArray(b.items) ? b.items : [];
  if (rawItems.length > MAX_ITEMS) throw new Error(`At most ${MAX_ITEMS} items at once.`);
  const items = rawItems.map(readItem).filter(Boolean);
  const deletes = (Array.isArray(b.deletes) ? b.deletes : [])
    .map((id) => String(id || ""))
    .filter((id) => /^[A-Za-z0-9_-]{1,200}$/.test(id))
    .slice(0, MAX_ITEMS);
  return { ownerEmail, uid, items, deletes, fullSnapshot: b.fullSnapshot === true };
}

/** What Debrief says about an item, kept on the mirror to tell a Debrief change from a local edit. */
function syncedView(item) {
  return {
    text: item.text,
    kind: item.kind,
    owner: item.owner,
    dueDate: item.dueDate,
    priority: item.priority,
    done: item.done,
    conversationTitle: item.conversationTitle,
  };
}

function sameView(a, b) {
  if (!a || !b) return false;
  return Object.keys(syncedView(b)).every((key) => (a[key] ?? null) === (b[key] ?? null));
}

function taskTextOf(item) {
  if (item.kind !== "waiting_on") return item.text;
  return `Waiting on ${item.owner || "someone"}: ${item.text}`.slice(0, 500);
}

/**
 * The write for one Debrief item: null when the mirror already matches what Debrief says, otherwise
 * { create, data } (create: a new document with all a to-do's fields).
 */
function planMirrorWrite(existing, item, owner, serverTimestamp) {
  const view = syncedView(item);
  const before = existing && existing.debriefSynced;
  if (existing && sameView(before, view)) return null;

  const changed = (key) => !before || (before[key] ?? null) !== (view[key] ?? null);
  const data = {
    source: "debrief",
    sourceId: item.id,
    sourceUid: owner.uid,
    sourceConversationId: item.conversationId || null,
    sourceTitle: item.conversationTitle || null,
    sourceDate: item.conversationDate,
    sourceUrl: item.conversationId ? `${DEBRIEF_APP_URL}/c/${item.conversationId}` : DEBRIEF_APP_URL,
    debriefKind: item.kind,
    debriefOwner: item.owner || null,
    debriefDueText: item.dueText || null,
    debriefSynced: view,
    updatedAt: serverTimestamp,
  };
  if (changed("text") || changed("kind") || changed("owner")) {
    data.taskText = taskTextOf(item);
    data.sourceText = item.quote || item.text;
  }
  if (changed("dueDate")) {
    data.dueDateKey = item.dueDate;
    data.dueBy = item.dueDate ? torontoWallTimeToIso(item.dueDate, 17, 0) : null;
  }
  if (changed("priority")) data.priority = PRIORITY[item.priority] || null;
  if (changed("done")) {
    data.status = item.done ? "completed" : "open";
    data.finishedAt = item.done ? new Date().toISOString() : null;
  }
  if (existing) return { create: false, data };

  return {
    create: true,
    data: {
      projectSlug: HOME_PROJECT,
      scope: "project",
      visibility: "management",
      status: item.done ? "completed" : "open",
      taskText: taskTextOf(item),
      sourceText: item.quote || item.text,
      dueWindow: null,
      dueLabel: null,
      dueBy: item.dueDate ? torontoWallTimeToIso(item.dueDate, 17, 0) : null,
      dueDateKey: item.dueDate,
      startedAt: null,
      finishedAt: item.done ? new Date().toISOString() : null,
      priority: PRIORITY[item.priority] || null,
      recurrence: { mode: "none", customText: "" },
      labels: [],
      tags: item.kind === "waiting_on" ? ["debrief", "waiting"] : ["debrief"],
      reminders: [],
      reminderDeliveryLog: [],
      dependencies: [],
      comments: [],
      subTodos: [],
      createdByPhone: owner.phoneE164,
      createdByEmail: owner.email,
      createdByName: "Debrief",
      sourceMessageId: null,
      createdAt: serverTimestamp,
      ...data,
    },
  };
}

/** The gridlineai member for the Debrief owner's email, with the phone their to-dos are listed under. */
async function findOwner(db, ownerEmail, uid) {
  const snap = await db.collection(COL_APP_MEMBERS).doc(ownerEmail).get();
  const member = snap.exists ? snap.data() || {} : null;
  const phoneE164 = member && String(member.approvedPhoneE164 || "").trim();
  if (!member || member.active === false || !phoneE164) return null;
  return { email: ownerEmail, phoneE164, uid };
}

/** Applies one sync request. Returns { status, body }. */
async function applyDebriefSync({ db, FieldValue, body }) {
  let request;
  try {
    request = readSyncBody(body);
  } catch (error) {
    return { status: 400, body: { ok: false, code: "invalid", message: error.message } };
  }
  const owner = await findOwner(db, request.ownerEmail, request.uid);
  if (!owner) {
    return {
      status: 409,
      body: {
        ok: false,
        code: "owner_not_linked",
        message: `${request.ownerEmail} has no active gridlineai member with an approved phone.`,
      },
    };
  }

  const col = db.collection(COL_PROJECT_TODOS);
  const refs = request.items.map((item) => col.doc(mirrorDocId(item.id)));
  const snaps = refs.length ? await db.getAll(...refs) : [];
  const writer = db.bulkWriter();
  let created = 0;
  let updated = 0;
  let unchanged = 0;
  let deleted = 0;
  request.items.forEach((item, index) => {
    const snap = snaps[index];
    const existing = snap && snap.exists ? snap.data() || {} : null;
    if (existing && existing.source !== "debrief") return;
    const plan = planMirrorWrite(existing, item, owner, FieldValue.serverTimestamp());
    if (!plan) {
      unchanged += 1;
      return;
    }
    if (plan.create) {
      created += 1;
      writer.set(refs[index], plan.data);
    } else {
      updated += 1;
      writer.set(refs[index], plan.data, { merge: true });
    }
  });

  const toDelete = new Set(request.deletes.map(mirrorDocId));
  if (request.fullSnapshot) {
    const keep = new Set(request.items.map((item) => mirrorDocId(item.id)));
    const mirrors = await col.where("source", "==", "debrief").where("sourceUid", "==", owner.uid).get();
    for (const doc of mirrors.docs) if (!keep.has(doc.id)) toDelete.add(doc.id);
  }
  for (const id of toDelete) {
    writer.delete(col.doc(id));
    deleted += 1;
  }
  await writer.close();
  return { status: 200, body: { ok: true, created, updated, unchanged, deleted } };
}

let authClient = null;
/** True when the request carries a Google-signed ID token of Debrief's Cloud Functions, for this endpoint. */
async function verifyDebriefCaller(req, audience) {
  const header = String((req.headers && req.headers.authorization) || "");
  const token = header.replace(/^Bearer\s+/i, "").trim();
  if (!token || token === header) return false;
  authClient = authClient || new OAuth2Client();
  try {
    const ticket = await authClient.verifyIdToken({ idToken: token, audience });
    const payload = ticket.getPayload() || {};
    return payload.email === DEBRIEF_CALLER && payload.email_verified === true;
  } catch (_) {
    return false;
  }
}

function createDebriefSyncHandler({ db, FieldValue, logger = console, audience }) {
  return async (req, res) => {
    res.set("Cache-Control", "no-store");
    if (req.method !== "POST") return res.status(405).set("Allow", "POST").json({ ok: false, code: "method" });
    const aud = typeof audience === "function" ? audience(req) : audience;
    if (!(await verifyDebriefCaller(req, aud))) {
      logger.warn("debriefTodosSync: rejected caller");
      return res.status(401).json({ ok: false, code: "unauthorized", message: "Not allowed." });
    }
    try {
      const out = await applyDebriefSync({ db, FieldValue, body: req.body || {} });
      logger.info("debriefTodosSync", { status: out.status, ...out.body, fullSnapshot: req.body && req.body.fullSnapshot === true });
      return res.status(out.status).json(out.body);
    } catch (error) {
      logger.error("debriefTodosSync: failed", { message: error.message });
      return res.status(500).json({ ok: false, code: "error", message: "gridlineai could not save the to-dos." });
    }
  };
}

/**
 * Whether a change to a mirrored to-do should go back to Debrief: true when it was completed or reopened
 * here, so its done state no longer matches what Debrief last said. Once Debrief has it, debriefSynced.done is
 * updated to match, so the same change is not sent twice; a send that failed is tried again on the next change.
 */
function statusToSendBack(after) {
  if (!after || after.source !== "debrief" || !after.sourceId || !after.sourceUid) return null;
  const doneHere = String(after.status || "").toLowerCase() === "completed";
  const debriefDone = !!(after.debriefSynced && after.debriefSynced.done);
  if (doneHere === debriefDone) return null;
  return { uid: after.sourceUid, todoId: after.sourceId, done: doneHere };
}

let idTokenClient = null;
/** Tells Debrief a to-do was completed or reopened here. Returns Debrief's HTTP status. */
async function sendStatusToDebrief(change) {
  idTokenClient = idTokenClient || (await new GoogleAuth().getIdTokenClient(DEBRIEF_STATUS_URL));
  try {
    const res = await idTokenClient.request({
      url: DEBRIEF_STATUS_URL,
      method: "POST",
      data: change,
      timeout: 20000,
    });
    return res.status;
  } catch (error) {
    if (error && error.response && error.response.status) return error.response.status;
    throw error;
  }
}

module.exports = {
  DEBRIEF_CALLER,
  DEBRIEF_STATUS_URL,
  mirrorDocId,
  readSyncBody,
  planMirrorWrite,
  applyDebriefSync,
  createDebriefSyncHandler,
  statusToSendBack,
  sendStatusToDebrief,
  verifyDebriefCaller,
};
