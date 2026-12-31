// The week's look-ahead, handed on by Site Logistics' look-ahead folder (its functions/src/lookahead-feed.js): the
// GC saves the look-ahead Excel in one Google Drive folder, Site Logistics takes it and posts the same file here.
//
// It is only saved, as the look-ahead the assistant answers from (projects/{slug}/lookaheadSchedules): no
// Activities or Closeout report is made, no daily report document is written and nobody is texted or emailed.
// The reports are still made from the Lookahead page, when someone asks for one.
//
// Trust: as for siteLogisticsLabourHours, the request must carry a Google-signed ID token for Site Logistics'
// Cloud Functions service account, with this endpoint as its audience. The body is the Excel file itself.
const { parseLookaheadWorkbookBuffer } = require("./lookaheadSchedule");
const { saveLookaheadSnapshot, loadLatestLookaheadSnapshot } = require("./lookaheadScheduleRepository");
const { projectSlugForSite, verifySiteLogisticsCaller } = require("./siteLogisticsLabour");

const MAX_BYTES = 15 * 1024 * 1024;
const MIN_ACTIVITIES = 5;
const SOURCE = "lookahead-feed";

function fail(status, code, message) {
  return { status, body: { ok: false, code, message } };
}

const header = (req, name) => {
  const raw = String((req.headers && req.headers[name]) || "").slice(0, 400);
  try {
    return decodeURIComponent(raw).trim();
  } catch (_) {
    return raw.trim();
  }
};

function dayLabel(dateKey) {
  const d = new Date(`${dateKey}T12:00:00Z`);
  return Number.isNaN(d.getTime()) ? String(dateKey || "") : d.toLocaleDateString("en-CA", { month: "short", day: "numeric", timeZone: "UTC" });
}

/** Reads the workbook and saves it as the project's look-ahead for its weeks. One record per week: saving the week again replaces it. */
async function saveFeedLookahead({ db, buffer, fileName, projectSlug, parse = parseLookaheadWorkbookBuffer }) {
  let parsed;
  try {
    parsed = await parse(buffer, { fileName: String(fileName || "look-ahead.xlsx").slice(0, 120) });
  } catch (_) {
    return fail(422, "unreadable", "gridlineai couldn't read this file as a look-ahead.");
  }
  const tasks = Array.isArray(parsed && parsed.tasks) ? parsed.tasks : [];
  const start = String((parsed && parsed.window && parsed.window.startDateKey) || "");
  const end = String((parsed && parsed.window && parsed.window.endDateKey) || "");
  if (!/^\d{4}-\d{2}-\d{2}$/.test(start) || !/^\d{4}-\d{2}-\d{2}$/.test(end) || tasks.length < MIN_ACTIVITIES) {
    return fail(422, "not-a-lookahead", "gridlineai didn't find a look-ahead in this file.");
  }
  // The assistant answers from the look-ahead saved last, so an earlier week must not land on top of a later one.
  const latest = await loadLatestLookaheadSnapshot({ db, projectSlug });
  const latestStart = String((latest && latest.window && latest.window.startDateKey) || "");
  if (latestStart && start < latestStart) {
    return fail(422, "older", `gridlineai already has the look-ahead for ${dayLabel(latestStart)}; this one starts ${dayLabel(start)}, so it was left alone.`);
  }
  const { snapshotRef } = await saveLookaheadSnapshot({
    db,
    phoneE164: null,
    projectSlug,
    projectName: (latest && latest.projectName) || null,
    storagePath: `${SOURCE}/${projectSlug}/${start}`,
    parsed,
  });
  await snapshotRef.set({ source: SOURCE }, { merge: true });
  return {
    status: 200,
    body: { ok: true, projectSlug, taskCount: tasks.length, window: { startDateKey: start, endDateKey: end }, message: `Saved ${tasks.length} activities, ${dayLabel(start)} to ${dayLabel(end)}. The assistant answers from this look-ahead now.` },
  };
}

function createLookaheadFeedHandler({ db, logger = console, audience, verify = verifySiteLogisticsCaller, parse }) {
  return async (req, res) => {
    res.set("Cache-Control", "no-store");
    if (req.method !== "POST") return res.status(405).set("Allow", "POST").json({ ok: false, code: "method" });
    const aud = typeof audience === "function" ? audience(req) : audience;
    if (!(await verify(req, aud))) {
      logger.warn("lookaheadFeedIngest: rejected caller");
      return res.status(401).json({ ok: false, code: "unauthorized", message: "Not allowed." });
    }
    try {
      const buffer = Buffer.isBuffer(req.rawBody) ? req.rawBody : null;
      let out;
      if (!buffer || !buffer.length) out = fail(400, "empty", "No file was sent.");
      else if (buffer.length > MAX_BYTES) out = fail(413, "too-big", "The file is too big.");
      else {
        const projectSlug = projectSlugForSite({ siteId: header(req, "x-site-id"), siteName: header(req, "x-site-name") });
        out = projectSlug
          ? await saveFeedLookahead({ db, buffer, fileName: header(req, "x-file-name"), projectSlug, parse })
          : fail(422, "no-project", "This Site Logistics site isn't linked to a gridlineai project.");
      }
      logger.info("lookaheadFeedIngest", { status: out.status, code: out.body.code || "ok", taskCount: out.body.taskCount || 0 });
      return res.status(out.status).json(out.body);
    } catch (error) {
      logger.error("lookaheadFeedIngest: failed", { message: error.message });
      return res.status(500).json({ ok: false, code: "error", message: "gridlineai could not save the look-ahead. It will be tried again." });
    }
  };
}

module.exports = { SOURCE, saveFeedLookahead, createLookaheadFeedHandler };
