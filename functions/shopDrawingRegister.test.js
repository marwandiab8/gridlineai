"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const reg = require("./shopDrawingRegister");

const APPROVERS =
  "Approvers: John Janmohammadi (Triumph Engineering), Alvin Hernandez (Matheson Constructors Limited), Ashish Kumar (Diamond Schmitt Architects)";

function procoreResponse({ name, response, id, title, type = "Shop drawing", date, attachments = [] }) {
  return {
    subject: `2025-048, Docksteader PRPS Reporting Station: Approver ${name} updated their response for submittal ${id}, ${title}`,
    body: [
      `${name} ${response} this submittal.`,
      `Submittal ${id}: ${title}.`,
      "Ball in court: | Ashish Kumar (Diamond Schmitt Architects)",
      `Response: | ${response}`,
      `Spec section: ${id.slice(0, 8)} - Section`,
      `Type: | ${type}`,
      APPROVERS,
    ].join("\n"),
    date,
    from: "Matheson_Constructors_Ltd_notifications@procoretech.com",
    attachments,
  };
}

test("parseSubmittalId reads every id form seen in the mail", () => {
  const cases = [
    ["08 44 13-15.3", "08 44 13", 15, 3],
    ["26 09 23.05-56.0", "26 09 23.05", 56, 0],
    ["Submittal 03 20 00-028-R0 Revised", "03 20 00", 28, 0],
    ["Submittal 03 20 00-28-R1 Revised Rebar (RAN).pdf", "03 20 00", 28, 1],
    ["106R1 08 36 13-1.1 - Revised Sectional Steel doors Shop drawings_RR.pdf", "08 36 13", 1, 1],
    ["07 44 36-05-R0", "07 44 36", 5, 0],
    ["REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2", "07 52 16", 16, 2],
    ["Sender ID: 07 27 14-4-2", "07 27 14", 4, 2],
    ["23 83 00-2-R1", "23 83 00", 2, 1],
    ["03 20 00-028-R0_RR.pdf", "03 20 00", 28, 0],
    ["fire doors 08 33 24-1", "08 33 24", 1, null],
  ];
  for (const [text, spec, number, rev] of cases) {
    const id = reg.parseSubmittalId(text);
    assert.ok(id, text);
    assert.deepEqual([id.spec, id.number, id.rev], [spec, number, rev], text);
  }
  assert.equal(reg.parseSubmittalId("Meeting 2026-12-11 at 10:00"), null);
  assert.equal(reg.docIdFor("08 44 13-15"), "08-44-13-15");
});

test("approver notices: Matheson first, Diamond Schmitt governs", () => {
  const matheson = reg.parseNotice(procoreResponse({ name: "Alvin Hernandez", response: "Reviewed", id: "07 52 16-16.2", title: "Modified Bituminous Roofing Shop Drawings", date: "2026-11-02T09:15" }));
  assert.equal(matheson.key, "07 52 16-16");
  assert.equal(matheson.rev, 2);
  assert.equal(matheson.kind, "response");
  assert.equal(matheson.role, "matheson");
  assert.equal(matheson.response, "Reviewed");
  assert.equal(matheson.type, "Shop drawing");
  assert.equal(matheson.title, "Modified Bituminous Roofing Shop Drawings");

  const entry1 = reg.computeEntry({ key: matheson.key, events: [matheson] });
  assert.equal(entry1.status, "With consultant");
  assert.equal(entry1.statusDate, "2026-11-02");

  const dsa = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "07 52 16-16.2", title: "Modified Bituminous Roofing Shop Drawings", date: "2026-11-20T14:00", attachments: ["061R2 07 52 16-16.2 Roofing_RR.pdf"] }));
  assert.equal(dsa.role, "consultant");
  assert.equal(dsa.response, "Reviewed as noted");
  const entry2 = reg.computeEntry({ key: dsa.key, events: [matheson, dsa] });
  assert.equal(entry2.status, "Reviewed as noted");
  assert.equal(entry2.latestRev, 2);
  assert.equal(entry2.discipline, "Envelope & Roofing");

  // A Matheson revise-and-resubmit stands on its own.
  const rr = reg.parseNotice(procoreResponse({ name: "Hari Singh", response: "Revise and resubmit", id: "07 52 16-16.3", title: "Modified Bituminous Roofing Shop Drawings", date: "2026-12-01T08:00" }));
  const entry3 = reg.computeEntry({ key: rr.key, events: [matheson, dsa, rr] });
  assert.equal(entry3.latestRev, 3);
  assert.equal(entry3.status, "Revise and resubmit");
  assert.deepEqual(entry3.history.map((h) => [h.rev, h.status]), [[2, "Reviewed as noted"], [3, "Revise and resubmit"]]);

  // A sub-consultant listed before Matheson does not make it "With consultant".
  const pre = reg.parseNotice(procoreResponse({ name: "John Janmohammadi", response: "Reviewed", id: "07 52 16-16.4", title: "Roofing Shop Drawings", date: "2026-12-05T08:00" }));
  assert.equal(pre.role, "pre");
  assert.equal(reg.computeEntry({ key: pre.key, events: [pre] }).status, "In review");
});

test("new, distributed, submitter and transmittal notices", () => {
  const created = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 08 71 00-3.0, Door Hardware Shop Drawings", body: "Hari Singh created this submittal.", date: "2026-12-02T10:00" });
  assert.equal(created.kind, "new");
  assert.equal(created.title, "Door Hardware Shop Drawings");
  assert.equal(reg.computeEntry({ key: created.key, events: [created] }).status, "In review");
  assert.equal(reg.computeEntry({ key: created.key, events: [created] }).discipline, "Doors & Hardware");

  const distributed = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: Submittal distributed 08 71 00-3.0, Door Hardware Shop Drawings", body: "Hari Singh distributed this submittal.\nResponse: | Reviewed as noted", date: "2026-12-10T10:00" });
  assert.equal(distributed.kind, "distributed");
  assert.equal(reg.computeEntry({ key: created.key, events: [created, distributed] }).status, "Reviewed as noted");

  const submitter = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: Submitter Kathy Smith updated their response for submittal 09 30 13-2.1, Tile Layout Drawings", body: "Kathy Smith Submitted this submittal.\nType: | Shop drawing", date: "2026-12-03T10:00" });
  assert.equal(submitter.kind, "submitted");
  assert.equal(submitter.role, "submitter");

  const transmittal = reg.parseNotice({ subject: "Docksteader PRPS: Submittal #10 71 13-9 Revision 0: Sunshade Finish", body: "View online | View PDF", date: "2026-12-04T10:00" });
  assert.equal(transmittal.kind, "transmittal");
  assert.equal(transmittal.title, "Sunshade Finish");
  // Untyped, and a finish: not a shop drawing.
  assert.equal(reg.computeEntry({ key: transmittal.key, events: [transmittal] }), null);
});

test("Diamond Schmitt Newforma notices and stamped files", () => {
  const nf = reg.parseNotice({
    subject: "Project: Docksteader PRPS - Submittal Responded to and Closed - 061R2 07 27 14-4.2 Revised Air Barrier Shop Drawings - Submittal:061R2:XZ3sG",
    body: "Action: Revise and Resubmit\nSender ID: 07 27 14-4-2\nTransferred Files 061R2 07 27 14-4.2 Revised Air Barrier Shop Drawings_RR.pdf\nFrom: Ashish Kumar (Diamond Schmitt)",
    from: "Ashish Kumar <akumar@dsai.ca>",
    date: "2026-12-11 11:18 ET",
  });
  assert.equal(nf.key, "07 27 14-4");
  assert.equal(nf.rev, 2);
  assert.equal(nf.role, "consultant");
  assert.equal(nf.response, "Revise and resubmit");
  assert.equal(nf.date, "2026-12-11T11:18");
  assert.equal(nf.title, "Revised Air Barrier Shop Drawings");

  const file = reg.parseNotice({ subject: "REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2", file: "REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2.pdf", driveLink: "https://drive.google.com/file/d/abc/view", date: "2026-11-21", source: "procoreInbox" });
  assert.equal(file.kind, "file");
  assert.equal(file.response, "Reviewed as noted");
  assert.equal(file.driveLink, "https://drive.google.com/file/d/abc/view");

  const ran = reg.parseNotice({ subject: "Submittal 03 20 00-28-R1 Revised Rebar (RAN).pdf", file: "Submittal 03 20 00-28-R1 Revised Rebar (RAN).pdf", driveLink: "https://drive.google.com/file/d/ran/view", date: "2026-10-01", source: "drive" });
  assert.equal(ran.response, "Reviewed as noted");
  const entry = reg.computeEntry({ key: ran.key, events: [ran] });
  assert.equal(entry.status, "Reviewed as noted");
  assert.equal(entry.driveLink, "https://drive.google.com/file/d/ran/view");
  assert.equal(entry.discipline, "Structural & Rebar");

  assert.equal(reg.fileStatus("106R1 08 36 13-1.1 - Revised Sectional Steel doors Shop drawings_RR.pdf"), "Returned");
  // Links that are not Google Drive are dropped.
  const bad = reg.parseNotice({ subject: "07 44 36-05-R0 Soffit Shop Drawings_RR.pdf", file: "07 44 36-05-R0 Soffit Shop Drawings_RR.pdf", driveLink: "https://example.com/x.pdf", source: "drive" });
  assert.equal(bad.driveLink, null);
});

test("shop drawings only, and automated digests and passing mentions are ignored", () => {
  const substitution = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "08 71 00-9.0", title: "Hinge Substitution", type: "Substitution Request", date: "2026-12-01" }));
  assert.equal(reg.computeEntry({ key: substitution.key, events: [substitution] }), null);
  const productData = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "09 65 13-1.0", title: "Resilient Base", type: "Product Data", date: "2026-12-01" }));
  assert.equal(reg.computeEntry({ key: productData.key, events: [productData] }), null);
  const general = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "01 33 00-1.0", title: "Shop Drawing Schedule", date: "2026-12-01" }));
  assert.equal(general, null);
  assert.equal(reg.parseNotice({ subject: "Docksteader/Matheson digest – Dec 11", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
  assert.equal(reg.parseNotice({ subject: "Docksteader briefing – Fri Dec 11", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
  assert.equal(reg.parseNotice({ subject: "Re: Docksteader site meeting", body: "We discussed 08 44 13-15 on site." }), null);
  assert.equal(reg.parseNotice({ subject: "Other project", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
});

test("the portal's manual fixes", () => {
  const fixes = Object.fromEntries(reg.MANUAL.map((m) => [`${m.spec}-${m.number}`, reg.computeEntry({ key: `${m.spec}-${m.number}`, events: [] })]));
  assert.deepEqual([fixes["08 44 13-15"].latestRev, fixes["08 44 13-15"].status, fixes["08 44 13-15"].statusDate], [3, "In review", "2026-10-06"]);
  assert.deepEqual([fixes["23 83 00-2"].latestRev, fixes["23 83 00-2"].status, fixes["23 83 00-2"].statusDate], [2, "In review", "2026-10-16"]);
  assert.deepEqual([fixes["21 13 00-82"].latestRev, fixes["21 13 00-82"].status, fixes["21 13 00-82"].statusDate], [2, "Reviewed", "2026-12-03"]);
  assert.deepEqual([fixes["32 80 00-2"].latestRev, fixes["32 80 00-2"].status, fixes["32 80 00-2"].statusDate], [1, "In review", "2026-11-16"]);
  assert.deepEqual([fixes["08 33 24-1"].latestRev, fixes["08 33 24-1"].status, fixes["08 33 24-1"].statusDate], [3, "Reviewed as noted", "2026-09-17"]);
  assert.equal(fixes["23 73 11-1"].status, "Revise and resubmit · check");
  assert.equal(fixes["23 73 11-1"].check, true);
  assert.deepEqual([fixes["03 20 00-43"].latestRev, fixes["03 20 00-43"].status], [3, "In review"]);
  assert.deepEqual([fixes["03 20 00-49"].latestRev, fixes["03 20 00-49"].status, fixes["03 20 00-49"].statusDate], [1, "Reviewed", "2026-10-29"]);

  // Older mail does not undo a fix; a later response on that rev, or a higher rev, does.
  const older = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Revise and resubmit", id: "08 44 13-15.2", title: "Revised Curtainwall Shop Drawings", date: "2026-10-02T10:00" }));
  const withOlder = reg.computeEntry({ key: "08 44 13-15", events: [older] });
  assert.equal(withOlder.latestRev, 3);
  assert.equal(withOlder.status, "In review");
  assert.deepEqual(withOlder.history.map((h) => [h.rev, h.status]), [[2, "Revise and resubmit"], [3, "In review"]]);

  const later = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "08 44 13-15.3", title: "Revised Curtainwall Shop Drawings", date: "2026-12-12T10:00" }));
  assert.equal(reg.computeEntry({ key: "08 44 13-15", events: [older, later] }).status, "Reviewed as noted");

  const higher = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 03 20 00-43.4, Rebar Shop Drawings", body: "Hari Singh created this submittal.\nType: | Shop drawing", date: "2026-12-12T10:00" });
  const rebar = reg.computeEntry({ key: "03 20 00-43", events: [higher] });
  assert.deepEqual([rebar.latestRev, rebar.status], [4, "In review"]);
});

test("publicEntry exposes only the public fields", () => {
  const entry = reg.computeEntry({ key: "08 44 13-15", events: [] });
  const pub = reg.publicEntry(entry);
  assert.deepEqual(Object.keys(pub).sort(), ["date", "discipline", "driveLink", "rev", "spec", "status", "title"]);
  assert.equal(pub.spec, "08 44 13-15");
});

test("noticesFromPayload reads briefing mail, Procore saves and Drive files", () => {
  const notices = reg.noticesFromPayload({
    submittalNotices: [{ subject: "x", body: "y", source: "evil" }],
    mail: [{ subject: "t", messages: [{ subject: "s", body: "b", date: "2026-12-01T10:00", from: "f", attachments: ["a.pdf"] }] }],
    procoreInbox: [{ type: "Submittal", subject: "REVIEWED_Submittal #08 11 13-2 Revision 1", file: "f.pdf", driveLink: "https://drive.google.com/file/d/1/view" }, { type: "RFI", subject: "RFI 12" }],
    driveFiles: [{ name: "07 44 36-05-R0 Soffit_RR.pdf", link: "https://drive.google.com/file/d/2/view", modified: "2026-12-01T10:00" }, { name: "notes.pdf" }],
  });
  assert.equal(notices.length, 4);
  assert.equal(notices[0].source, "mail");
  assert.equal(notices[2].source, "procoreInbox");
  assert.equal(notices[3].source, "drive");
});

test("updateRegister stores events once and the API serves the computed register", async () => {
  const store = new Map();
  const db = {
    collection: () => ({
      doc: (id) => ({ id }),
      get: async () => ({ forEach: (fn) => [...store.entries()].forEach(([id, d]) => fn({ id, data: () => d })) }),
    }),
    runTransaction: async (fn) => fn({
      get: async (ref) => ({ exists: store.has(ref.id), get: (k) => (store.get(ref.id) || {})[k] }),
      set: (ref, data) => store.set(ref.id, JSON.parse(JSON.stringify(data))),
    }),
  };
  const FieldValue = { serverTimestamp: () => "ts" };
  const notice = procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "07 52 16-16.2", title: "Roofing Shop Drawings", date: "2026-11-20T14:00" });
  const first = await reg.updateRegister({ db, FieldValue, notices: [notice, notice] });
  assert.equal(first.added, 1);
  const again = await reg.updateRegister({ db, FieldValue, notices: [notice] });
  assert.equal(again.added, 0);
  const doc = store.get("07-52-16-16");
  assert.equal(doc.status, "Reviewed as noted");
  assert.ok(!JSON.stringify(doc).includes("Ashish"), "no names stored");
  assert.ok(!JSON.stringify(doc).includes("Ball in court"), "no mail text stored");

  let out;
  const res = { set() {}, status() { return this; }, json(body) { out = body; } };
  await reg.createRegisterApiHandler({ db, logger: { error() {} } })({ method: "GET" }, res);
  assert.equal(out.ok, true);
  const roofing = out.submittals.find((s) => s.spec === "07 52 16-16");
  assert.deepEqual(roofing, { spec: "07 52 16-16", rev: 2, title: "Roofing Shop Drawings", status: "Reviewed as noted", date: "2026-11-20", discipline: "Envelope & Roofing", driveLink: null });
  assert.ok(out.submittals.some((s) => s.spec === "08 44 13-15" && s.rev === 3), "manual fixes are listed");
});

test("a real Procore approver notice (blank lines between labels and values, long links)", () => {
  const link = `<https://app.procore.com/3118812/project/submittal_log_approvers/document_downloader_share?jwt=${"x".repeat(600)}>`;
  const body = [
    "Please be cautious.", "This email originates from outside of the Organization", "________________________________",
    "Ashish Kumar Revise and resubmit this submittal.", "", "Matheson Constructors Limited", "", "2025-048 - Docksteader PRPS Reporting Station", "",
    "Submittal 26 50 00-5.1: Revised Substiution Request: SR-030 - Lighting Type H1.", "", "Ball in court:", "", "Hari Singh (Matheson Constructors Limited)", "",
    "Response:", "", "Revise and resubmit", "", "Attachments:", "",
    `Transmittal_Submittal - 225R1 (Responded and Closed).pdf${link}`, `225R1 26 50 00-5.1 Rev SR-030 - Lighting Type H1-RR.pdf${link}`,
    `View in Procore${link}`, "________________________________", "General information", "", "Spec section:", "", "26 50 00 - LIGHTING", "",
    "Type:", "", "Substitution Request", "", "Type:", "", "Substitution Request", "", "Approvers:", "",
    "Ryan Cherrey (O'Connor Electric Ltd.), Hari Singh (Matheson Constructors Limited), Ashish Kumar (Diamond Schmitt Architects)",
  ].join("\n");
  const e = reg.parseNotice({
    subject: "2025-048, Docksteader PRPS Reporting Station: Approver Ashish Kumar updated their response for submittal 26 50 00-5.1, Revised Substiution Request:  SR-030 - Lighting Type H1",
    body, date: "2026-11-17T18:21", from: "mdiab@mathesonconstructors.com",
  });
  assert.equal(e.key, "26 50 00-5");
  assert.equal(e.rev, 1);
  assert.equal(e.role, "consultant");
  assert.equal(e.response, "Revise and resubmit");
  assert.equal(e.type, "Substitution Request");
  assert.equal(e.stamped, true);
  assert.equal(e.title, "Revised Substiution Request: SR-030 - Lighting Type H1");
  assert.equal(reg.computeEntry({ key: e.key, events: [e] }), null, "a substitution request is not a shop drawing");

  // Hari Singh last in the approver list is still Matheson.
  const hari = reg.parseNotice({
    subject: "2025-048, Docksteader PRPS Reporting Station: Approver Hari Singh updated their response for submittal 07 44 36-9.1, Backpainted  Glass Shop Drawings",
    body: "Hari Singh Reviewed this submittal.\n\nResponse:\n\nReviewed\n\nType:\n\nShop drawing\n\nApprovers:\n\nPaula Mcintosh (Triumph Roofing & Sheet Metal Inc.), Alvin Hernandez (Matheson Constructors Limited), Ashish Kumar (Diamond Schmitt Architects), Hari Singh (Matheson Constructors Limited)",
    date: "2026-11-17T10:26",
  });
  assert.equal(hari.role, "matheson");
  assert.equal(hari.type, "Shop drawing");
  assert.equal(reg.computeEntry({ key: hari.key, events: [hari] }).status, "With consultant");
});
