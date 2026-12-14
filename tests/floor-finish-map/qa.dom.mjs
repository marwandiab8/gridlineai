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

// Elevation pills. A pill with nothing on this level moves to the first level that has some.
const elevHit = (v, ev) => v.elevType === ev || (ev === "slight" && v.in20 === true);
const wantFor = (level, ev) => Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && elevHit(v, ev)).map(([k]) => k).sort();
const activeLevel = () => d.querySelector("#levelTabs .tab-btn.active").dataset.level;
const notice = () => (d.getElementById("levelNotice").hidden ? "" : d.getElementById("levelNotice").textContent);
bad = [];
for (const level of ["1", "2", "3"]) {
  for (const ev of ["flush", "slight", "local", "deep"]) {
    click(d.querySelector(`#levelTabs .tab-btn[data-level="${level}"]`));
    click(d.querySelector(`#elevFilter .pill[data-elev="${ev}"]`));
    const to = wantFor(level, ev).length ? level : ["1", "2", "3"].find((l) => wantFor(l, ev).length);
    if (activeLevel() !== to) bad.push(`L${level} ${ev} went to L${activeLevel()}`);
    if (JSON.stringify(lit()) !== JSON.stringify(wantFor(to, ev))) bad.push(`L${level} ${ev} rooms`);
    if ((to !== level) !== notice().includes(`switched to Level ${to}`)) bad.push(`L${level} ${ev} notice "${notice()}"`);
    click(d.querySelector('#elevFilter .pill[data-elev="ALL"]'));
  }
}
check("elevation filter correct for all 4 options on all levels, switching level when empty", bad.length === 0, bad.join(" "));

// -20 mm from Level 1 (the default tab) goes to Level 2 and says so; the next tab click clears the note
click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
click(d.querySelector('#elevFilter .pill[data-elev="slight"]'));
check("-20 mm on Level 1 switches to Level 2", activeLevel() === "2");
check("-20 mm switch is announced", notice().startsWith("Level 1 has no -20 mm rooms, so the map switched to Level 2."), notice());
check("-20 mm lights 215 (tile entry) too", lit().includes("2-215") && lit().includes("2-221"), lit().join(","));
click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
check("tab click clears the switch note", notice() === "");
click(d.querySelector('#elevFilter .pill[data-elev="ALL"]'));

// Level 1 key plan: every Level 1 depression, the room cards unchanged
{
  const kp = d.getElementById("keyPlan");
  click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
  check("key plan shown on Level 1", !kp.hidden && d.getElementById("kpTitle").textContent.startsWith("Level 1 key plan"));
  check("Level 1 still shows all its room cards", d.querySelectorAll(".room-tile").length === perLevel[1]);
  const areas = [...d.querySelectorAll("#kpFigure .kp-area")];
  const keys = areas.map((g) => g.dataset.key).sort();
  const want = ["1-102", "1-102A", "1-102B", "1-103", "1-107A", "1-116", "1-117", "1-118", "1-128", "1-WIC-10"].sort();
  check("Level 1 key plan has the 10 depressions", JSON.stringify(keys) === JSON.stringify(want), keys.join(","));
  const dropRooms = Object.entries(expected).filter(([k, v]) => k.startsWith("1-") && (v.elevType === "local" || v.elevType === "deep")).map(([k]) => k).sort();
  check("every Level 1 local or deep room is on the plan", dropRooms.every((k) => keys.includes(k)), dropRooms.join(","));
  const flagged = areas.filter((g) => g.classList.contains("check")).map((g) => g.dataset.key).sort();
  check("unconfirmed sizes are hatched: 102B zone edge, dock pit, elevator pit", JSON.stringify(flagged) === JSON.stringify(["1-102B", "1-107A", "1-128"]), flagged.join(","));
  check("every flagged Level 1 area shows a ?", areas.every((g) => g.classList.contains("check") === g.textContent.includes("?")));
  const depth = (k) => d.querySelector(`#kpFigure .kp-area[data-key="${k}"] .kp-depth`)?.textContent.trim();
  check("plan labels carry the depths", depth("1-102") === "-153" && depth("1-117") === "-105" && depth("1-116") === "-55" && depth("1-103") === "-155" && depth("1-118") === "-155" && depth("1-WIC-10") === "-127" && depth("1-128") === "-386" && depth("1-107A") === "-1525" && depth("1-102A") === "-105");
  const badOpen = [];
  for (const g of areas) {
    click(g);
    const num = g.dataset.key.slice(2);
    if (!d.getElementById("inspTitle").textContent.includes(`Room ${num} `)) badOpen.push(g.dataset.key);
    if (!d.querySelector(`#kpFigure .kp-area[data-key="${g.dataset.key}"]`).classList.contains("selected")) badOpen.push(`${g.dataset.key} not highlighted`);
    if (!d.getElementById("inspectorPanel").textContent.includes("On the Level 1 key plan")) badOpen.push(`${g.dataset.key} no key plan card`);
  }
  check("tapping each Level 1 area opens its room with a key plan card", badOpen.length === 0, badOpen.join(" "));
  const items = [...d.querySelectorAll("#kpList .kp-item")];
  check("Level 1 list has 10 entries, confirmed ones first", items.length === 10 && items.slice(0, 7).every((b) => b.classList.contains("ok")) && items.slice(7).every((b) => b.classList.contains("check")), items.map((b) => b.dataset.key).join(","));
  click(d.querySelector('#elevFilter .pill[data-elev="deep"]'));
  const lit1 = [...d.querySelectorAll("#kpFigure .kp-area:not(.dimmed)")].map((g) => g.dataset.key).sort();
  check("Much Lower filter lights the elevator pit and cooler on the plan", JSON.stringify(lit1) === JSON.stringify(["1-107A", "1-WIC-10"]), lit1.join(","));
  click(d.querySelector('#elevFilter .pill[data-elev="ALL"]'));
  click(d.querySelector('#levelTabs .tab-btn[data-level="2"]'));
  click(d.querySelector('#levelTabs .tab-btn[data-level="1"]'));
  check("switching back to Level 1 rebuilds its plan", d.querySelectorAll("#kpFigure .kp-area").length === 10 && d.getElementById("kpTitle").textContent.startsWith("Level 1"));
}

// Level 2 key plan
{
  const kp = d.getElementById("keyPlan");
  click(d.querySelector('#levelTabs .tab-btn[data-level="3"]'));
  check("key plan hidden on Level 3", kp.hidden);
  click(d.querySelector('#levelTabs .tab-btn[data-level="2"]'));
  check("key plan shown on Level 2", !kp.hidden);
  const areas = [...d.querySelectorAll("#kpFigure .kp-area")];
  const keys = areas.map((g) => g.dataset.key).sort();
  const want = ["2-215", "2-215-A", "2-221", "2-222", "2-224", "2-230", "2-231", "2-232", "2-233", "2-236", "2-237", "2-238", "2-239"].sort();
  check("key plan has the 13 -20 mm areas, one per shower stall", JSON.stringify(keys) === JSON.stringify(want), keys.join(","));
  const flagged = areas.filter((g) => g.classList.contains("check")).map((g) => g.dataset.key).sort();
  check("tile washrooms and showers are solid -20 mm, none flagged", flagged.length === 0, flagged.join(","));
  check("every flagged area shows a ?", areas.every((g) => g.classList.contains("check") === g.textContent.includes("?")));
  check("every -20 mm room on Level 2 is on the key plan", JSON.stringify(wantFor("2", "slight")) === JSON.stringify(want), wantFor("2", "slight").join(","));
  check("every area has a polygon with points", areas.every((g) => (g.querySelector("polygon").getAttribute("points") || "").split(" ").length >= 4));
  const badOpen = [];
  for (const g of areas) {
    click(g);
    const num = g.dataset.key.slice(2);
    if (!d.getElementById("inspTitle").textContent.includes(`Room ${num} `)) badOpen.push(g.dataset.key);
    if (!d.querySelector(`#kpFigure .kp-area[data-key="${g.dataset.key}"]`).classList.contains("selected")) badOpen.push(`${g.dataset.key} not highlighted`);
    if (!d.getElementById("inspectorPanel").textContent.includes("On the Level 2 key plan")) badOpen.push(`${g.dataset.key} no key plan card`);
  }
  check("tapping each area opens its room with a key plan card", badOpen.length === 0, badOpen.join(" "));
  const items = [...d.querySelectorAll("#kpList .kp-item")];
  check("key plan list has 13 entries, all confirmed", items.length === 13 && items.every((b) => b.classList.contains("ok")), items.map((b) => b.dataset.key).join(","));
  check("narrow plans have one label per shower row", d.querySelectorAll("#kpFigure .kp-group").length === 2 && d.querySelectorAll("#kpFigure .kp-area .kp-label.kp-wide").length === 8);
  click(d.querySelector('#kpList .kp-item[data-key="2-215"]'));
  const t215 = d.getElementById("inspectorPanel").textContent;
  check("215: tile entry only at -20 mm, tile type flagged", t215.includes("Tile entry zone inside door D215 only") && t215.includes("TOCS 4970") && !t215.includes("Not confirmed") && t215.includes("TL-02"), "");
  for (const k of ["2-215-A", "2-222", "2-224"]) {
    click(d.querySelector(`#kpList .kp-item[data-key="${k}"]`));
    const t = d.getElementById("inspectorPanel").textContent;
    check(`${k} tile washroom is -20 mm with no pour check`, t.includes("Pour 20 mm lower") && t.includes("Every tile-floored washroom is 20 mm lower") && !t.includes("Check before you pour"), "");
  }
  click(d.querySelector('#kpList .kp-item[data-key="2-221"]'));
  const t221 = d.getElementById("inspectorPanel").textContent;
  check("221 says whole room, confirmed on A152 + A154", t221.includes("Whole room") && t221.includes("A152 + A154") && !t221.includes("Not confirmed."), "");
  check("no 'couldn't tie it to this room' left from the old guess", !/couldn.t tie it|text doesn.t tie it/.test(html));
}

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
check("Dock 128 shows pits, not a whole-room drop", elevOf("1-128").includes("TOCS -5; dock leveler pits at -386 mm"));
// Slab edge audit (A151, A152, A153, A154, A155)
check("Level 1 rooms show the typical TOCS -5", ["1-104", "1-110", "1-112", "1-113.1", "1-119.1", "1-122"].every((k) => elevOf(k).includes("TOCS -5")));
check("walk-off mats at 103 and 118 are -155", elevOf("1-103").includes("TOCS -155") && elevOf("1-118").includes("TOCS -155"));
check("elevator pit 107A is -1525", elevOf("1-107A").includes("-1525 mm"));
check("vehicle bay falls to -153, car wash to -105, bypass trench -55", elevOf("1-102").includes("-153") && elevOf("1-102").includes("-80") && elevOf("1-117").includes("-105") && elevOf("1-116").includes("-55"));
check("Stair B 141 is TOCS 5000", elevOf("2-141").includes("TOCS 5000"));
check("Level 3 rooms are TOCS 9085", ["3-142", "3-302", "3-303", "3-304", "3-305", "3-306", "3-307", "3-308"].every((k) => elevOf(k).includes("TOCS 9085")));
check("no Level 1 room still says SOG or check slab level", !/Flush \(SOG\)|check slab level/.test(html));
check("walk-off rooms no longer ask for the recess depth", !/gives the recess depth/.test(html));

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
