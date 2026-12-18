// One-off (Dec 17, 2026): the supervisor approval step for labourers' hours is gone, and the days that were
// sent while it existed but never approved count as accepted too. This marks each labour entry whose review
// is still "pending" as "final", like every entry saved since. The write runs syncLabourBillingOnEntryWrite,
// which builds the day's Daily Summary (once every line has a code) and the project's Winter Heat workbook.
// Hours, lines, codes and notes are not touched; approved entries are not touched.
//
// Dry run unless --apply. Run from functions/:
//   node ../scripts/accept-pending-labour-entries-2026-12-17.cjs            (lists what would change)
//   node ../scripts/accept-pending-labour-entries-2026-12-17.cjs --apply    (backs up, then applies)
// Every touched document is written to /home/marwan/Documents/backups/labour-accept-pending-2026-12-17.json first.
const fs = require("fs");
const admin = require(process.cwd() + "/node_modules/firebase-admin");

const APPLY = process.argv.includes("--apply");
const PROJECT = (process.argv.find((a) => a.startsWith("--project=")) || "--project=gridlineai").split("=")[1];
const BACKUP = `/home/marwan/Documents/backups/labour-accept-pending-2026-12-17${PROJECT === "gridlineai" ? "" : `-${PROJECT}`}.json`;
const db = admin.initializeApp({ projectId: PROJECT }).firestore();
const { FieldValue } = admin.firestore;
const ser = (o) =>
  JSON.parse(JSON.stringify(o, (k, v) => (v && v._seconds != null ? { __ts: new Date(v._seconds * 1000 + Math.round(v._nanoseconds / 1e6)).toISOString() } : v)));

(async () => {
  const all = await db.collection("labourEntries").get();
  const byStatus = {};
  for (const doc of all.docs) {
    const status = (doc.get("review") && doc.get("review").status) || "(no review)";
    byStatus[status] = (byStatus[status] || 0) + 1;
  }
  console.log(`${PROJECT}: ${all.size} labour entries by review status:`, byStatus);

  const pending = all.docs
    .filter((doc) => doc.get("review") && doc.get("review").status === "pending")
    .sort((a, b) => String(a.get("reportDateKey")).localeCompare(String(b.get("reportDateKey"))) || String(a.get("labourerName")).localeCompare(String(b.get("labourerName"))));
  for (const doc of pending) {
    const lines = Array.isArray(doc.get("lines")) ? doc.get("lines") : [];
    const uncoded = lines.filter((l) => !(l && l.code)).length;
    const hours = Math.round((Number(doc.get("minutesWorked")) || 0) / 60 * 100) / 100;
    console.log(`  ${doc.get("reportDateKey")}  ${String(doc.get("labourerName") || doc.get("labourerPhone")).padEnd(18)} ${String(hours).padStart(5)}h  ${String(doc.get("source") || "").padEnd(14)} ${lines.length ? (uncoded ? `${uncoded} of ${lines.length} lines need a code` : "all coded") : "no lines"}  ${doc.id}`);
  }
  console.log(`${pending.length} pending ${pending.length === 1 ? "entry" : "entries"} to mark final.`);
  if (!APPLY || !pending.length) {
    if (!APPLY) console.log("Dry run. Add --apply to write.");
    return;
  }

  if (fs.existsSync(BACKUP)) throw new Error(`Backup already exists, not overwriting: ${BACKUP}`);
  fs.writeFileSync(BACKUP, JSON.stringify({ project: PROJECT, at: new Date().toISOString(), entries: pending.map((doc) => ({ id: doc.id, data: ser(doc.data()) })) }, null, 2));
  console.log(`Backed up ${pending.length} to ${BACKUP}`);

  let done = 0;
  let skipped = 0;
  for (const doc of pending) {
    // Only if it is still pending when written, so a change made meanwhile is never overwritten.
    const changed = await db.runTransaction(async (tx) => {
      const now = await tx.get(doc.ref);
      if (!now.exists || !now.get("review") || now.get("review").status !== "pending") return false;
      tx.update(doc.ref, {
        review: { status: "final", wasPending: true, acceptedAt: FieldValue.serverTimestamp() },
        updatedAt: FieldValue.serverTimestamp(),
      });
      return true;
    });
    if (changed) done += 1;
    else skipped += 1;
  }
  console.log(`Marked ${done} final${skipped ? `, ${skipped} had already changed` : ""}.`);
})().catch((error) => {
  console.error(error.message);
  process.exit(1);
});
