// Headless DOM QA (no real browser). Checks behaviour and data, not layout.
// Run: npm install --no-save jsdom && node tests/qa.dom.mjs
import { JSDOM, VirtualConsole } from "jsdom";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const html = fs.readFileSync(path.resolve(here, "..", "..", "public", "shop-drawings", "floor-finish-map", "index.html"), "utf8");
const expected = JSON.parse(fs.readFileSync(path.join(here, "expected-rooms.json"), "utf8"));
const errors = [];
const vc = new VirtualConsole();
vc.on("error", (e) => errors.push(String(e)));
vc.on("jsdomError", (e) => errors.push(String(e.message || e)));

const results = [];
const check = (name, ok, detail = "") => { results.push({ name, ok: !!ok, detail }); if (!ok) console.log(`FAIL  ${name} ${detail}`); };

function load(hash = "") {
  const dom = new JSDOM(html, {
    runScripts: "dangerously", pretendToBeVisual: true, virtualConsole: vc, url: "http://localhost/" + hash,
    beforeParse(w) { w.matchMedia = (q) => ({ matches: /max-width:\s*980px/.test(q) ? w.__narrow === true : false, addEventListener() {}, removeEventListener() {} }); },
  });
  return dom.window;
}

const w = load();
const d = w.document;
const click = (el) => el.dispatchEvent(new w.MouseEvent("click", { bubbles: true }));
const lit = () => [...d.querySelectorAll(".room-tile:not(.dimmed)")].map((t) => t.dataset.key).sort();

check("Vehicle Bay 102 selected on load", d.getElementById("inspTitle").textContent.includes("Room 102"));

const perLevel = { 1: 0, 2: 0, 3: 0 };
for (const k of Object.keys(expected)) perLevel[k.split("-")[0]]++;

for (const level of ["1", "2", "3"]) {
  click(d.querySelector(`#levelTabs .tab-btn[data-level="${level}"]`));
  const tiles = [...d.querySelectorAll(".room-tile")];
  check(`L${level} tab shows ${perLevel[level]} rooms`, tiles.length === perLevel[level], `got ${tiles.length}`);
  const dirs = [...d.querySelectorAll(".wing-dir")].map((e) => e.textContent);
  const rank = { WEST: 0, CENTRAL: 1, EAST: 2 };
  check(`L${level} wings ordered west to east`, dirs.every((x, i) => i === 0 || rank[x] >= rank[dirs[i - 1]]), dirs.join(","));
  const bad = [];
  for (const key of tiles.map((t) => t.dataset.key)) {
    click(d.querySelector(`.room-tile[data-key="${key}"]`));
    const num = key.slice(key.indexOf("-") + 1);
    if (!d.getElementById("inspTitle").textContent.includes(`Room ${num} `)) bad.push(key);
    const exp = expected[key];
    const code = d.querySelector(`.room-tile[data-key="${key}"] .code-tag`).textContent.trim();
    if (code !== (exp.altCode ? `${exp.code} / ${exp.altCode}` : exp.code)) bad.push(`${key}:${code}`);
    if (!d.querySelector(`.room-tile[data-key="${key}"]`).classList.contains("selected")) bad.push(`${key} not highlighted`);
  }
  check(`L${level} every room opens its details with the right code`, bad.length === 0, bad.join(" "));
}

// Dock leveler pits: -386 mm on A154 (rev 42 and rev 48), not the 1,600-1,654 mm shelf line from PC-074R1
{
  click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
  click(d.querySelector('.room-tile[data-key="1-128"]'));
  const text = d.getElementById("inspectorPanel").textContent;
  check("Loading Dock 128 shows dock leveler pits at -386 mm", text.includes("-386 mm") && !/1,?6(00|54)/.test(text), text.match(/[^.]*-?\d[\d,]* ?mm[^.]*/g)?.join(" | "));
  check("no 1,600 / 1,654 mm anywhere on the page", !/1,?654|1,600/.test(html));
}

// Search
const search = d.getElementById("searchInput");
const type = (v) => { search.value = v; search.dispatchEvent(new w.Event("input", { bubbles: true })); };
click(d.querySelector('#levelTabs .tab-btn[data-level="2"]'));
type("229");
check("search 229 finds only Electrical 229", JSON.stringify(lit()) === JSON.stringify(["2-229"]), lit().join(","));
click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
type("cooler");
check("search cooler finds cooler and vestibule", lit().includes("1-WIC-10") && lit().includes("1-131"), lit().join(","));
type("car wash");
check("search car wash finds 117", JSON.stringify(lit()) === JSON.stringify(["1-117"]), lit().join(","));
type("");

// Finish filter
const sel = d.getElementById("finishFilter");
const codes = [...sel.options].map((o) => o.value).filter((v) => v !== "ALL");
let bad = [];
for (const level of ["1", "2", "3"]) {
  click(d.querySelector(`#levelTabs .tab-btn[data-level="${level}"]`));
  for (const c of codes) {
    sel.value = c; sel.dispatchEvent(new w.Event("change", { bubbles: true }));
    const want = Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && (v.code === c || v.altCode === c)).map(([k]) => k).sort();
    if (JSON.stringify(lit()) !== JSON.stringify(want)) bad.push(`L${level} ${c}`);
  }
}
sel.value = "ALL"; sel.dispatchEvent(new w.Event("change", { bubbles: true }));
check(`finish filter correct for all ${codes.length} finishes on all levels`, bad.length === 0, bad.join(" "));

// Elevation pills
bad = [];
for (const level of ["1", "2", "3"]) {
  click(d.querySelector(`#levelTabs .tab-btn[data-level="${level}"]`));
  for (const ev of ["flush", "slight", "local", "deep"]) {
    click(d.querySelector(`#elevFilter .pill[data-elev="${ev}"]`));
    const want = Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && v.elevType === ev).map(([k]) => k).sort();
    if (JSON.stringify(lit()) !== JSON.stringify(want)) bad.push(`L${level} ${ev}`);
  }
}
click(d.querySelector('#elevFilter .pill[data-elev="ALL"]'));
check("elevation filter correct for all 4 options on all levels", bad.length === 0, bad.join(" "));

// Legend
click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
click(d.querySelector('.legend-item[data-code="EP-3"]'));
check("legend click sets the filter", sel.value === "EP-3" && JSON.stringify(lit()) === JSON.stringify(["1-134", "1-135"]), lit().join(","));
click(d.querySelector('.legend-item[data-code="EP-3"]'));
check("second legend click clears it", sel.value === "ALL");

// Key depths
const elevOf = (k) => { const [lv] = k.split("-"); click(d.querySelector(`#levelTabs .tab-btn[data-level="${lv}"]`)); click(d.querySelector(`.room-tile[data-key="${k}"]`)); return d.querySelector(".elev-callout").textContent; };
check("cooler shows -127 mm", elevOf("1-WIC-10").includes("-127 mm"));
check("229 shows -75 mm / TOCS 4915", elevOf("2-229").includes("TOCS 4915"));
check("Fitness 221 shows TOCS 4970", elevOf("2-221").includes("TOCS 4970"));
check("Dock 128 shows pits, not a whole-room drop", elevOf("1-128").includes("Flush, dock leveler pits"));

// Bottom sheet on narrow screens
const w2 = load();
w2.__narrow = true;
const d2 = w2.document;
check("sheet stays closed on phone load", !d2.getElementById("inspectorPanel").classList.contains("open"));
d2.querySelector('.room-tile[data-key="1-117"]').dispatchEvent(new w2.MouseEvent("click", { bubbles: true }));
check("tapping a room opens the sheet", d2.getElementById("inspectorPanel").classList.contains("open"));
d2.getElementById("inspClose").dispatchEvent(new w2.MouseEvent("click", { bubbles: true }));
check("close button closes the sheet", !d2.getElementById("inspectorPanel").classList.contains("open"));

// Deep link
const w3 = load("#room=2-229");
check("link #room=2-229 opens Electrical 229", w3.document.getElementById("inspTitle").textContent.includes("Room 229"));

check("no console or script errors", errors.length === 0, errors.join(" | "));
const failed = results.filter((r) => !r.ok);
console.log(`${results.length - failed.length} passed, ${failed.length} failed`);
process.exit(failed.length ? 1 : 0);
