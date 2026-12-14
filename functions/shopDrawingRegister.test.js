"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const reg = require("./shopDrawingRegister");

const PAD = "͏ ﻿ ".repeat(300); // Procore's 2025 mail pads the top with invisible characters.
const LINK = `<https://app.procore.com/3118812/project/x?jwt=${"x".repeat(600)}>`;

// 2026 layout (new Procore mail).
function procoreResponse({ name, response, id, title, type = "Shop drawing", date, approvers, attachments = [] }) {
  return {
    subject: `2025-048, Docksteader PRPS Reporting Station: Approver ${name} updated their response for submittal ${id}, ${title}`,
    body: [
      `${name} ${response} this submittal.`, "", "Matheson Constructors Limited", "",
      `Submittal ${id}: ${title}.`, "", `${name} responded to this submittal.`, "",
      "Ball in court:", "", "Hari Singh (Matheson Constructors Limited)", "",
      "Response:", "", response, "",
      "Attachments:", "", `Transmittal_Submittal - 225R1 (Responded and Closed).pdf${LINK}`, "",
      "General information", "", "Spec section:", "", `${id.slice(0, 8)} - SECTION`, "",
      "Type:", "", type, "", "Type:", "", type, "",
      "Approvers:", "", approvers || "Paula Mcintosh (Triumph Roofing & Sheet Metal Inc.), Alvin Hernandez (Matheson Constructors Limited), Ashish Kumar (Diamond Schmitt Architects)",
    ].join("\n"),
    date,
    from: "mdiab@mathesonconstructors.com",
    attachments,
  };
}

// 2025 layout (old Procore mail): "Last, First (Company)", "New Response:", a submitter "Response: Submitted" first.
function oldProcoreResponse({ name, response, id, title, type = "Shop drawing", date }) {
  return {
    subject: `Docksteader PRPS Reporting Station: Approver ${name} updated their response for submittal (#${id}: ${title})`,
    body: [
      "Please be cautious.", `${name} ${response} this submittal.`, PAD, "",
      "This email address is unmonitored – Do not reply.", "", "Matheson Constructors Limited", "",
      `More details: View Online${LINK}`, "", `${name} has updated the response for this submittal.`, "",
      "New Response:", "", response, "", "Comments:", "", "Date:", "", "Sent: 1/23/26", "",
      "Project:", "", "Docksteader PRPS Reporting Station", "", "Spec Section:", "", `${id.slice(0, 8)} - CONCRETE REINFORCING`, "",
      "Submittal #:", "", id, "", "Title:", "", title, "", "Type:", "", type, "",
      "Responsible Contractor:", "", "AGF Rebar Inc", "", "Submitter:", "", "Ordukhani, Erfan (AGF Rebar Inc)", "",
      "Approvers:", "", "Hernandez, Alvin (Matheson Constructors Limited)", "", "Kumar, Ashish (Diamond Schmitt Architects)", "",
      "Distribution:", "", "Azar, Ramzi (ALC Structures Inc.)", "",
      "Submitter", "", "Response:", "", "Submitted", "",
      "Approver", "", "Kumar, Ashish (Diamond Schmitt Architects)", "", "Response:", "", "Pending",
    ].join("\n"),
    date,
    from: "mdiab@mathesonconstructors.com",
  };
}

test("parseSubmittalId reads every id form seen in the mail", () => {
  const cases = [
    ["08 44 13-15.3", "08 44 13", 15, 3],
    ["(#03 20 00-38.2: Revised PHASE 1", "03 20 00", 38, 2],
    ["26 09 23.05-56.0", "26 09 23.05", 56, 0],
    ["Submittal 03 20 00-028-R0 Revised", "03 20 00", 28, 0],
    ["Submittal #03 20 00-26-R3-Revised Ph1.", "03 20 00", 26, 3],
    ["106R1 08 36 13-1.1 - Revised Sectional Steel doors Shop drawings_RR.pdf", "08 36 13", 1, 1],
    ["REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2", "07 52 16", 16, 2],
    ["Sender ID: 07 27 14-4-2", "07 27 14", 4, 2],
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

test("2026 approver notices: Matheson first, Diamond Schmitt governs", () => {
  const id = "07 18 13-3.1";
  const title = "Traffic Coating Shop Drawings";
  const matheson = reg.parseNotice(procoreResponse({ name: "Alvin Hernandez", response: "Reviewed", id, title, date: "2026-12-14T09:15" }));
  assert.deepEqual([matheson.key, matheson.rev, matheson.kind, matheson.role, matheson.response, matheson.type, matheson.title],
    ["07 18 13-3", 1, "response", "matheson", "Reviewed", "Shop drawing", title]);
  assert.equal(reg.computeEntry({ key: matheson.key, events: [matheson] }).status, "With consultant");

  const dsa = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id, title, date: "2026-12-20T14:00" }));
  assert.equal(dsa.role, "consultant");
  const entry = reg.computeEntry({ key: dsa.key, events: [matheson, dsa] });
  assert.deepEqual([entry.status, entry.statusDate, entry.discipline], ["Reviewed as noted", "2026-12-20", "Envelope & Roofing"]);

  // A sub-consultant listed before Matheson does not make it "With consultant"; Hari Singh last is still Matheson.
  const pre = reg.parseNotice(procoreResponse({ name: "Paula Mcintosh", response: "Reviewed", id: "07 18 13-3.2", title, date: "2026-12-05T08:00" }));
  assert.equal(pre.role, "pre");
  const hari = reg.parseNotice(procoreResponse({ name: "Hari Singh", response: "Reviewed", id, title, date: "2026-11-21", approvers: "Paula Mcintosh (Triumph), Alvin Hernandez (Matheson Constructors Limited), Ashish Kumar (Diamond Schmitt Architects), Hari Singh (Matheson Constructors Limited)" }));
  assert.equal(hari.role, "matheson");
});

test("2025 approver notices: padding, 'Last, First (Company)' and New Response", () => {
  const n = reg.parseNotice(oldProcoreResponse({ name: "Hernandez, Alvin (Matheson Constructors Limited)", response: "Reviewed as noted", id: "03 20 00-38.2", title: "Revised PHASE 1-FDN & SHEAR WALL(R7 only for SI-024)", date: "2026-01-23T15:54" }));
  assert.deepEqual([n.key, n.rev, n.role, n.response, n.type, n.title], ["03 20 00-38", 2, "matheson", "Reviewed as noted", "Shop drawing", "Revised PHASE 1-FDN & SHEAR WALL(R7 only for SI-024)"]);
  const dsa = reg.parseNotice(oldProcoreResponse({ name: "Kumar, Ashish (Diamond Schmitt Architects)", response: "Revise and resubmit", id: "03 20 00-45.0", title: "Refuelling Station Slab on Grade", date: "2026-12-20T10:00" }));
  assert.deepEqual([dsa.role, dsa.response], ["consultant", "Revise and resubmit"]);
  assert.equal(reg.computeEntry({ key: dsa.key, events: [dsa] }).discipline, "Rebar");
  assert.deepEqual(reg.approverList(reg.cleanText(oldProcoreResponse({ name: "x", response: "y", id: "03 20 00-1.0", title: "t" }).body)).map((a) => a.company),
    ["Matheson Constructors Limited", "Diamond Schmitt Architects"]);
});

test("distributions, status updates and Procore transmittals carry the final response", () => {
  const status = reg.parseNotice({
    subject: "2025-048, Docksteader PRPS Reporting Station: Status update on submittal 03 20 00-50.0, Generator Enclosure Fdn. Reinforcing",
    body: `Alvin Hernandez distributed this submittal.\n\nSubmittal 03 20 00-50.0: Generator Enclosure Fdn. Reinforcing.\n\nAttachments (1):\n\nSubmittal 03 20 00-50-R0-RANpdf.pdf${LINK}\n\nDistributed response(s)\n\nResponder's name:\n\nAshish Kumar (Diamond Schmitt Architects)\n\nResponse:\n\nReviewed as noted\n\nResponse:\n\nReviewed as noted`,
    date: "2026-12-01T10:00",
  });
  assert.deepEqual([status.kind, status.response, status.stamped], ["distributed", "Reviewed as noted", true]);

  const transmittal = reg.parseNotice({
    subject: "Docksteader PRPS:  REVIEWED AS NOTED - Submittal #03 20 00-50-R0-Generator Enclosure Fdn. Reinforcing",
    body: "From: Alvin Hernandez (Matheson Constructors Limited)\nSubmittal item details\nTitle: Generator Enclosure Fdn. Reinforcing\nType: Shop drawing\nApprover: Hernandez, Alvin (Matheson Constructors Limited)\nResponse: Reviewed as noted",
    date: "2026-12-15T10:05",
  });
  assert.deepEqual([transmittal.key, transmittal.rev, transmittal.kind, transmittal.response, transmittal.type, transmittal.title],
    ["03 20 00-50", 0, "distributed", "Reviewed as noted", "Shop drawing", "Generator Enclosure Fdn. Reinforcing"]);
  assert.equal(reg.computeEntry({ key: transmittal.key, events: [transmittal] }).status, "Reviewed as noted");

  const created = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 08 71 00-3.0, Door Hardware Shop Drawings", body: "Hari Singh created this submittal.\nType: | Shop drawing", date: "2026-12-16T10:00" });
  assert.deepEqual([created.kind, created.title], ["new", "Door Hardware Shop Drawings"]);
  assert.equal(reg.computeEntry({ key: created.key, events: [created] }).status, "In review");

  const plainTransmittal = reg.parseNotice({ subject: "Docksteader PRPS: Submittal #10 71 13-9 Revision 0: Sunshade Finish", body: "View online | View PDF", date: "2026-12-17T10:00" });
  assert.deepEqual([plainTransmittal.kind, plainTransmittal.title], ["transmittal", "Sunshade Finish"]);
  assert.equal(reg.computeEntry({ key: plainTransmittal.key, events: [plainTransmittal] }), null, "untyped finish is not a shop drawing");
});

test("Diamond Schmitt Newforma notices and stamped files", () => {
  const nf = reg.parseNotice({
    subject: "Project: Docksteader PRPS - Submittal Responded to and Closed - 061R2 07 27 14-4.2 Revised Air Barrier Shop Drawings - Submittal:061R2:XZ3sG",
    body: "Action: Revise and Resubmit\nSender ID: 07 27 14-4-2\nTransferred Files 061R2 07 27 14-4.2 Revised Air Barrier Shop Drawings_RR.pdf\nFrom: Ashish Kumar (Diamond Schmitt)",
    from: "Ashish Kumar <akumar@dsai.ca>",
    date: "2026-12-11 11:18 ET",
  });
  assert.deepEqual([nf.key, nf.rev, nf.role, nf.response, nf.date, nf.title], ["07 27 14-4", 2, "consultant", "Revise and resubmit", "2026-12-11T11:18", "Revised Air Barrier Shop Drawings"]);

  const file = reg.parseNotice({ subject: "REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2", file: "REVIEWED AS NOTED_Submittal #07 52 16-16 Revision 2.pdf", driveLink: "https://drive.google.com/file/d/abc/view", date: "2026-11-21", source: "procoreInbox" });
  assert.deepEqual([file.kind, file.response, file.driveLink], ["file", "Reviewed as noted", "https://drive.google.com/file/d/abc/view"]);

  assert.equal(reg.fileStatus("Submittal 03 20 00-26-R3-Ph 1 and 2 Fdn Wall (Dwgs R11, R12)-RANpdf.pdf"), "Reviewed as noted");
  assert.equal(reg.fileStatus("027R3 03 20 00-26.3 Revised Ph1. and Ph2 Foundation Walls_RN.pdf"), "Reviewed as noted");
  assert.equal(reg.fileStatus("225R1 26 50 00-5.1 Rev SR-030 - Lighting Type H1-RR.pdf"), "Revise and resubmit");
  assert.equal(reg.fileStatus("Submittal 03 20 00-28-R1 Revised Rebar (RAN).pdf"), "Reviewed as noted");
  assert.equal(reg.fileStatus("Transmittal_Submittal - 225R1 (Responded and Closed).pdf"), null);

  const bad = reg.parseNotice({ subject: "07 44 36-05-R0 Soffit Shop Drawings_RR.pdf", file: "07 44 36-05-R0 Soffit Shop Drawings_RR.pdf", driveLink: "https://example.com/x.pdf", source: "drive" });
  assert.equal(bad.driveLink, null);
});

test("replies, follow-ups, digests and other projects are not notices", () => {
  assert.equal(reg.parseNotice({ subject: "RE: Docksteader PRPS: REVIEWED AS NOTED - Submittal #04 05 19-58-R0-Masonry", body: "Thanks Alvin" }), null);
  assert.equal(reg.parseNotice({ subject: "Docksteader PRPS: FOLLOW UP - Submittals", body: "Can you review 05 50 00-5 and 03 20 00-18?", attachments: ["Submittal log.pdf"] }), null);
  assert.equal(reg.parseNotice({ subject: "Docksteader/Matheson digest – Dec 11", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
  assert.equal(reg.parseNotice({ subject: "Docksteader briefing – Fri Dec 11", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
  assert.equal(reg.parseNotice({ subject: "Other project", body: "Submittal 08 44 13-15.3: Curtainwall" }), null);
  const fw = reg.parseNotice({ ...oldProcoreResponse({ name: "Schaeffer, Kathy (Matheson Constructors Limited)", response: "Reviewed", id: "03 20 00-41.0", title: "Phase 2 Footings", date: "2025-11-17T10:00" }), subject: "FW: Docksteader PRPS Reporting Station: Approver Schaeffer, Kathy (Matheson Constructors Limited) updated their response for submittal (#03 20 00-41.0: Phase 2 Footings)" });
  assert.deepEqual([fw.role, fw.response, fw.title], ["matheson", "Reviewed", "Phase 2 Footings"]);
});

test("shop drawings only: Procore's type, or the list", () => {
  const sub = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Revise and resubmit", id: "26 50 00-5.1", title: "Revised Substiution Request: SR-030 - Lighting Type H1", type: "Substitution Request", date: "2026-12-17" }));
  assert.equal(sub.type, "Substitution Request");
  assert.equal(reg.computeEntry({ key: sub.key, events: [sub] }), null);
  const pds = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "22 13 00-5.1", title: "Oil Interceptor (OSI-1) PDS", type: "Shop drawing", date: "2026-12-15" }));
  assert.equal(reg.computeEntry({ key: pds.key, events: [pds] }), null, "a PDS is not a shop drawing");
  const joist = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "05 21 00-57.1", title: "Revised Joist Shop drawings", date: "2026-12-15" }));
  assert.equal(reg.computeEntry({ key: joist.key, events: [joist] }).discipline, "Structural");
  // The list is every shop drawing to Dec 13: one off the list and first seen by then stays out.
  const older = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "08 71 00-4.1", title: "Revised Door Hardware Shop Drawings", date: "2026-11-20" }));
  assert.equal(reg.computeEntry({ key: older.key, events: [older] }), null);
  const later = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "08 71 00-4.2", title: "Revised Door Hardware Shop Drawings", date: "2026-12-14" }));
  assert.equal(reg.computeEntry({ key: older.key, events: [older, later] }), null, "first seen before Dec 14");
  // On the list, whatever the mail's type says.
  const listedTyped = reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "11 11 26-1.2", title: "Revised vehicle wash system shop drawings and product data", type: "Product Data", date: "2026-11-01" }));
  assert.ok(reg.computeEntry({ key: listedTyped.key, events: [listedTyped] }));
});

test("the Dec 13 list, and when newer mail wins", () => {
  assert.equal(reg.LIST.length, 69);
  const listOnly = (key) => reg.computeEntry({ key, events: [] });
  assert.deepEqual([listOnly("08 44 13-15").latestRev, listOnly("08 44 13-15").status, listOnly("08 44 13-15").statusDate], [3, "In review", "2026-10-06"]);
  assert.deepEqual([listOnly("11 81 29-1").latestRev, listOnly("11 81 29-1").status], [2, "Void"]);
  assert.deepEqual([listOnly("23 73 11-1").status, listOnly("23 73 11-1").check], ["Revise and resubmit · check", true]);
  assert.equal(listOnly("03 35 00-3").discipline, "Rebar");
  assert.equal(listOnly("03 20 00-43").discipline, "Rebar");
  assert.equal(listOnly("03 45 00-47").discipline, "Structural");
  assert.equal(listOnly("33 41 00-6").status, "Reviewed as noted");
  assert.equal(listOnly("08 36 13-1").title, "Revised Sectional Steel Doors Shop Drawings");
  const dangling = reg.parseNotice({ subject: "Project: Docksteader PRPS - Submittal Received - 11 13 00-2.4 Revised Dock Leveler and Calculations(Stamped). - ( - Submittal:090R4:ab", body: "From: Ashish Kumar (Diamond Schmitt)", from: "akumar@dsai.ca", date: "2026-10-08" });
  assert.equal(dangling.title, "Revised Dock Leveler and Calculations(Stamped)");
  // The longest title of the highest revision: subject lines get cut short.
  const cut = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 23 83 00-2.2, Revised Radiant Slab Heating and Cooling System Shop", body: "Hari Singh created this submittal.", date: "2026-10-16T10:00" });
  const full = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: Submittal distributed 23 83 00-2.2, x", body: "Alvin Hernandez distributed this submittal.\nSubmittal 23 83 00-2.2: Revised Radiant Slab Heating and Cooling System Shop Drawings.", date: "2026-10-16T11:00" });
  assert.equal(reg.computeEntry({ key: "23 83 00-2", events: [cut, full] }).title, "Revised Radiant Slab Heating and Cooling System Shop Drawings");

  const ev = (id, name, response, date, extra = {}) => reg.parseNotice(oldProcoreResponse({ name, response, id, title: "T", date, ...extra }));
  const alvin = "Hernandez, Alvin (Matheson Constructors Limited)";
  const ashish = "Kumar, Ashish (Diamond Schmitt Architects)";

  // Mail behind the list: the list stands (03 20 00-18 R2 with consultant, mail only shows R2 submitted).
  const sub = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 03 20 00-18.2, Strip Ftg", body: "Hari Singh created this submittal.\nType: Shop drawing", date: "2026-01-16T10:00" });
  assert.equal(reg.computeEntry({ key: "03 20 00-18", events: [sub] }).status, "With consultant");

  // A further step on the same revision wins: list R3 in review, mail shows Matheson reviewed → with consultant.
  const step = ev("08 44 13-15.3", alvin, "Reviewed", "2026-12-01T10:00");
  assert.equal(reg.computeEntry({ key: "08 44 13-15", events: [step] }).status, "With consultant");

  // A higher revision in the mail wins (03 20 00-26 R3 reviewed as noted vs list R2 with consultant).
  const r3 = ev("03 20 00-26.3", ashish, "Reviewed as noted", "2026-02-17T17:25");
  const e26 = reg.computeEntry({ key: "03 20 00-26", events: [r3] });
  assert.deepEqual([e26.latestRev, e26.status, e26.source], [3, "Reviewed as noted", "mail"]);

  // Both a response on the same revision: the list wins unless the mail is dated after Dec 13.
  const older = ev("05 51 00-1.0", ashish, "Reviewed as noted", "2025-09-19T10:17");
  assert.equal(reg.computeEntry({ key: "05 51 00-1", events: [older] }).status, "Revise and resubmit");
  const newer = ev("05 51 00-1.0", ashish, "Reviewed as noted", "2026-12-15T10:17");
  assert.equal(reg.computeEntry({ key: "05 51 00-1", events: [newer] }).status, "Reviewed as noted");

  // A later rev of a listed submittal (new mail after Dec 13) shows the new rev.
  const r4 = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 03 20 00-43.4, Rebar Shop Drawings", body: "Hari Singh created this submittal.\nType: | Shop drawing", date: "2026-12-20T10:00" });
  assert.deepEqual([reg.computeEntry({ key: "03 20 00-43", events: [r4] }).latestRev, reg.computeEntry({ key: "03 20 00-43", events: [r4] }).status], [4, "In review"]);
});

test("the 16 shop drawings added on Dec 14 follow the mail alone", () => {
  assert.equal(reg.ADDED.size, 16);
  const ev = (id, response, date, type = "Shop drawing") => reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response, id, title: "Refuelling Station Slab on Grade", type, date }));
  const r0 = ev("03 20 00-45.0", "Revise and resubmit", "2026-02-20T10:00");
  const e = reg.computeEntry({ key: "03 20 00-45", events: [r0] });
  assert.deepEqual([e.latestRev, e.status, e.statusDate, e.discipline], [0, "Revise and resubmit", "2026-02-20", "Rebar"]);
  // New mail keeps it current.
  const r1 = reg.parseNotice({ subject: "2025-048, Docksteader PRPS Reporting Station: New submittal 03 20 00-45.1, Revised Refuelling Station Slab on Grade", body: "Hari Singh created this submittal.\nType: Shop drawing", date: "2026-12-20T10:00" });
  assert.deepEqual([reg.computeEntry({ key: "03 20 00-45", events: [r0, r1] }).latestRev, reg.computeEntry({ key: "03 20 00-45", events: [r0, r1] }).status], [1, "In review"]);
  // Shown even when the mail's type is missing or says otherwise; nothing without mail.
  assert.ok(reg.computeEntry({ key: "08 63 00-1", events: [reg.parseNotice(procoreResponse({ name: "Ashish Kumar", response: "Reviewed", id: "08 63 00-1.1", title: "Revised Tubular skylights", type: "Test Report", date: "2026-05-01" }))] }));
  assert.equal(reg.computeEntry({ key: "08 63 00-1", events: [] }), null);
  // 08 63 00-1: R2 is test data (a Test Report), so the shop drawing R1 stands; a later shop drawing revision still wins.
  const sky = (rev, type, response, date, title) => reg.parseNotice(procoreResponse({ name: "Alvin Hernandez", response, id: `08 63 00-1.${rev}`, title, type, date }));
  const s1 = sky(1, "Shop drawing", "Reviewed as noted", "2026-06-16T16:15", "Revised Tubular skylights");
  const s2 = sky(2, "Test Report", "Reviewed", "2026-12-08T16:00", "Revised Tubular Skylights Test Data");
  const shown = reg.computeEntry({ key: "08 63 00-1", events: [s1, s2] });
  assert.deepEqual([shown.latestRev, shown.status, shown.statusDate, shown.title], [1, "Reviewed as noted", "2026-06-16", "Revised Tubular skylights"]);
  const s3 = sky(3, "Shop drawing", "Reviewed", "2027-01-10T10:00", "Revised Tubular skylights");
  const next = reg.computeEntry({ key: "08 63 00-1", events: [s1, s2, s3] });
  assert.deepEqual([next.latestRev, next.status], [3, "With consultant"]);
  assert.equal(reg.disciplineFor("33 46 11"), "Landscape & Civil");
  assert.equal(reg.disciplineFor("08 63 00"), "Glazing");
});

test("publicEntry exposes only the public fields", () => {
  const pub = reg.publicEntry(reg.computeEntry({ key: "08 44 13-15", events: [] }));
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
  assert.deepEqual(notices.map((n) => n.source), ["mail", "mail", "procoreInbox", "drive"]);
});

test("updateRegister stores events once, records the backfill, and the API serves the register", async () => {
  const store = new Map();
  const db = {
    collection: () => ({
      doc: (id) => ({ id, set: async (data) => store.set(id, { ...(store.get(id) || {}), ...data }) }),
      get: async () => ({ forEach: (fn) => [...store.entries()].forEach(([id, d]) => fn({ id, data: () => d })) }),
    }),
    runTransaction: async (fn) => fn({
      get: async (ref) => ({ exists: store.has(ref.id), get: (k) => (store.get(ref.id) || {})[k] }),
      set: (ref, data) => store.set(ref.id, JSON.parse(JSON.stringify(data))),
    }),
  };
  const FieldValue = { serverTimestamp: () => "ts" };
  const notice = procoreResponse({ name: "Ashish Kumar", response: "Reviewed as noted", id: "07 18 13-3.2", title: "Traffic Coating Shop Drawings", date: "2026-12-20T14:00" });
  const first = await reg.updateRegister({ db, FieldValue, notices: [notice, notice] });
  assert.equal(first.added, 1);
  const again = await reg.updateRegister({ db, FieldValue, notices: [notice], backfill: { stage: "done", sent: 5, done: true, version: "v2" } });
  assert.equal(again.added, 0);
  assert.equal(store.get("_backfill").done, true);
  const doc = store.get("07-18-13-3");
  assert.equal(doc.status, "Reviewed as noted");
  assert.ok(!JSON.stringify(doc).includes("Ashish"), "no names stored");
  assert.ok(!JSON.stringify(doc).includes("Ball in court"), "no mail text stored");

  let out;
  const res = { set() {}, status() { return this; }, json(body) { out = body; } };
  await reg.createRegisterApiHandler({ db, logger: { error() {} } })({ method: "GET" }, res);
  assert.equal(out.ok, true);
  assert.deepEqual(out.submittals.find((s) => s.spec === "07 18 13-3"),
    { spec: "07 18 13-3", rev: 2, title: "Traffic Coating Shop Drawings", status: "Reviewed as noted", date: "2026-12-20", discipline: "Envelope & Roofing", driveLink: null });
  assert.equal(out.count, 70, "the 69 listed plus the one from mail");
});
