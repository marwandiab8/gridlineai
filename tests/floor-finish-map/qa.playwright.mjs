// Full browser QA for the Floor Finish map.
// Run from the repo root (the page is public/shop-drawings/floor-finish-map/):
//   npm install --no-save playwright && npx playwright install chromium
//   node tests/floor-finish-map/qa.playwright.mjs
// Writes screenshots to tests/screenshots/ and exits non-zero on any failure.
import { chromium } from "playwright";
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "..", "..", "public", "shop-drawings", "floor-finish-map");
const expected = JSON.parse(fs.readFileSync(path.join(here, "expected-rooms.json"), "utf8"));
const shotsDir = path.join(here, "screenshots");
fs.mkdirSync(shotsDir, { recursive: true });

const server = http.createServer((req, res) => {
  // Browsers ask for /favicon.ico; this page has none, so answer it rather than log a 404
  if (req.url === "/favicon.ico") { res.writeHead(204); return res.end(); }
  const p = path.join(root, decodeURIComponent(new URL(req.url, "http://x").pathname).replace(/\/$/, "/index.html"));
  if (!p.startsWith(root) || !fs.existsSync(p)) { res.writeHead(404); return res.end("not found"); }
  res.writeHead(200, { "content-type": p.endsWith(".html") ? "text/html; charset=utf-8" : "application/octet-stream" });
  fs.createReadStream(p).pipe(res);
});
await new Promise((r) => server.listen(0, "127.0.0.1", r));
const url = `http://127.0.0.1:${server.address().port}/`;

const results = [];
const check = (name, ok, detail = "") => { results.push({ name, ok: !!ok, detail }); if (!ok) console.log(`FAIL  ${name} ${detail}`); };

const VIEWPORTS = [
  { name: "phone", width: 390, height: 844, sheet: true },
  { name: "tablet", width: 820, height: 1180, sheet: true },
  { name: "desktop", width: 1440, height: 900, sheet: false },
];
const perLevel = { 1: 0, 2: 0, 3: 0 };
for (const k of Object.keys(expected)) perLevel[k.split("-")[0]]++;

const browser = await chromium.launch();
for (const vp of VIEWPORTS) {
  const ctx = await browser.newContext({ viewport: { width: vp.width, height: vp.height }, hasTouch: vp.sheet, isMobile: vp.name === "phone" });
  const page = await ctx.newPage();
  const errors = [];
  page.on("console", (m) => { if (m.type() === "error") errors.push(m.text()); });
  page.on("pageerror", (e) => errors.push(String(e)));
  await page.goto(url);
  const T = (n) => `[${vp.name}] ${n}`;

  const overflow = async () => page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  check(T("no sideways scroll on load"), (await overflow()) <= 0, `overflow ${await overflow()}px`);
  check(T("Vehicle Bay 102 selected on load"), (await page.textContent("#inspTitle")).includes("Room 102"));

  for (const level of ["1", "2", "3"]) {
    await page.click(`#levelTabs .tab-btn[data-level="${level}"]`);
    check(T(`L${level} tab active`), await page.$eval(`#levelTabs .tab-btn[data-level="${level}"]`, (b) => b.classList.contains("active")));
    const tiles = await page.$$eval(".room-tile", (ts) => ts.map((t) => t.dataset.key));
    check(T(`L${level} shows ${perLevel[level]} rooms`), tiles.length === perLevel[level], `got ${tiles.length}`);
    check(T(`L${level} no sideways scroll`), (await overflow()) <= 0, `overflow ${await overflow()}px`);

    // Wing order and orientation
    const boxes = await page.$$eval(".wing-card", (cs) => cs.map((c) => { const b = c.getBoundingClientRect(); return { x: b.x, y: b.y, dir: c.querySelector(".wing-dir")?.textContent || "" }; }));
    const dirs = boxes.map((b) => b.dir).filter(Boolean);
    const rank = { WEST: 0, CENTRAL: 1, EAST: 2 };
    check(T(`L${level} wings ordered west to east`), dirs.every((d, i) => i === 0 || rank[d] >= rank[dirs[i - 1]]), dirs.join(","));
    if (boxes.length > 1) {
      if (vp.width >= 760) check(T(`L${level} wings side by side`), boxes.every((b, i) => i === 0 || (b.x > boxes[i - 1].x && Math.abs(b.y - boxes[0].y) < 2)));
      else check(T(`L${level} wings stacked`), boxes.every((b, i) => i === 0 || b.y > boxes[i - 1].y));
    }
    await page.screenshot({ path: path.join(shotsDir, `${vp.name}-level${level}.png`), fullPage: true });

    // Click every room
    let bad = [];
    for (const key of tiles) {
      const num = key.slice(key.indexOf("-") + 1);
      await page.click(`.room-tile[data-key="${key}"]`);
      const title = await page.textContent("#inspTitle");
      if (!title.includes(`Room ${num} `)) bad.push(key);
      const exp = expected[key];
      const code = await page.$eval(`.room-tile[data-key="${key}"] .code-tag`, (e) => e.textContent.trim());
      const want = exp.altCode ? `${exp.code} / ${exp.altCode}` : exp.code;
      if (code !== want) bad.push(`${key} code ${code}`);
      if (vp.sheet) {
        const open = await page.$eval("#inspectorPanel", (e) => e.classList.contains("open"));
        if (!open) bad.push(`${key} sheet closed`);
        await page.click("#inspClose");
        await page.waitForTimeout(260);
      }
    }
    check(T(`L${level} every room opens its details`), bad.length === 0, bad.join(" "));
  }

  // Search
  await page.click('#levelTabs .tab-btn[data-level="2"]');
  await page.fill("#searchInput", "229");
  let lit = await page.$$eval(".room-tile:not(.dimmed)", (ts) => ts.map((t) => t.dataset.key));
  check(T("search 229 finds only Electrical 229"), lit.length === 1 && lit[0] === "2-229", lit.join(","));
  await page.click('#levelTabs .tab-btn[data-level="1"]');
  await page.fill("#searchInput", "cooler");
  lit = await page.$$eval(".room-tile:not(.dimmed)", (ts) => ts.map((t) => t.dataset.key));
  check(T("search cooler finds the cooler and its vestibule"), lit.includes("1-WIC-10") && lit.includes("1-131"), lit.join(","));
  await page.fill("#searchInput", "");

  // Finish filter, every option, every level
  const codes = await page.$$eval("#finishFilter option", (os) => os.map((o) => o.value).filter((v) => v !== "ALL"));
  let bad = [];
  for (const level of ["1", "2", "3"]) {
    await page.click(`#levelTabs .tab-btn[data-level="${level}"]`);
    for (const c of codes) {
      await page.selectOption("#finishFilter", c);
      const keys = await page.$$eval(".room-tile:not(.dimmed)", (ts) => ts.map((t) => t.dataset.key));
      const want = Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && (v.code === c || v.altCode === c)).map(([k]) => k).sort();
      if (JSON.stringify(keys.sort()) !== JSON.stringify(want)) bad.push(`L${level} ${c}`);
    }
  }
  await page.selectOption("#finishFilter", "ALL");
  check(T("finish filter matches the schedule for every finish"), bad.length === 0, bad.join(" "));

  // Elevation pills: a pill with nothing on this level moves to the first level that has some, and says so
  const elevHit = (v, ev) => v.elevType === ev || (ev === "slight" && v.in20 === true);
  const wantFor = (level, ev) => Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && elevHit(v, ev)).map(([k]) => k).sort();
  const activeLevel = () => page.$eval("#levelTabs .tab-btn.active", (b) => b.dataset.level);
  const noticeText = () => page.$eval("#levelNotice", (n) => (n.hidden ? "" : n.textContent));
  bad = [];
  for (const level of ["1", "2", "3"]) {
    for (const ev of ["flush", "slight", "local", "deep"]) {
      await page.click(`#levelTabs .tab-btn[data-level="${level}"]`);
      await page.click(`#elevFilter .pill[data-elev="${ev}"]`);
      const to = wantFor(level, ev).length ? level : ["1", "2", "3"].find((l) => wantFor(l, ev).length);
      if ((await activeLevel()) !== to) bad.push(`L${level} ${ev} level`);
      const keys = await page.$$eval(".room-tile:not(.dimmed)", (ts) => ts.map((t) => t.dataset.key));
      if (JSON.stringify(keys.sort()) !== JSON.stringify(wantFor(to, ev))) bad.push(`L${level} ${ev} rooms`);
      if ((to !== level) !== (await noticeText()).includes(`switched to Level ${to}`)) bad.push(`L${level} ${ev} notice`);
      await page.click('#elevFilter .pill[data-elev="ALL"]');
    }
  }
  check(T("elevation filter matches for every option, switching level when empty"), bad.length === 0, bad.join(" "));

  // Level 1 key plan on the default tab
  await page.goto(url);
  check(T("Level 1 key plan visible on load"), await page.isVisible("#keyPlan svg"));
  {
    const box = await page.$eval("#kpFigure svg", (s) => { const r = s.getBoundingClientRect(); return { w: r.width, right: r.right }; });
    check(T("Level 1 key plan fits the screen width"), box.w > 250 && box.right <= vp.width + 0.5, JSON.stringify(box));
    const fpx = await page.$eval("#kpFigure .kp-label", (t) => t.getBoundingClientRect().height);
    check(T("Level 1 plan labels readable (10-20px)"), fpx >= 10 && fpx <= 20, `${fpx}px`);
    const svgBox = await page.$eval("#kpFigure svg", (s) => s.getBoundingClientRect().toJSON());
    const outside = await page.$$eval("#kpFigure .kp-label, #kpFigure .kp-context", (ts, sb) => ts.filter((t) => { const r = t.getBoundingClientRect(); return r.width > 0 && (r.left < sb.left - 0.5 || r.right > sb.right + 0.5 || r.top < sb.top - 0.5 || r.bottom > sb.bottom + 0.5); }).map((t) => t.textContent.trim()), svgBox);
    check(T("Level 1 plan text stays inside the plan"), outside.length === 0, outside.join(","));
    const keys1 = await page.$$eval("#kpFigure .kp-area", (gs) => gs.map((g) => g.dataset.key));
    bad = [];
    const close1 = async () => { if (vp.sheet) { await page.click("#inspClose"); await page.waitForTimeout(350); } };
    for (const key of keys1) {
      await page.$eval(`#kpFigure .kp-area[data-key="${key}"]`, (g) => g.scrollIntoView({ block: "center" }));
      const hit = await page.$eval(`#kpFigure .kp-area[data-key="${key}"] polygon`, (p) => { const r = p.getBoundingClientRect(); return document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2)?.closest(".kp-area")?.dataset.key; });
      if (hit !== key) bad.push(`${key} covered by ${hit}`);
      await page.click(`#kpFigure .kp-area[data-key="${key}"] polygon`, { force: true });
      if (!(await page.textContent("#inspTitle")).includes(`Room ${key.slice(2)} `)) bad.push(key);
      if (vp.sheet && !(await page.$eval("#inspectorPanel", (e) => e.classList.contains("open")))) bad.push(`${key} sheet closed`);
      await close1();
    }
    check(T("tapping each Level 1 key plan area opens its room"), keys1.length === 10 && bad.length === 0, bad.join(" "));
    await page.$eval("#kpFigure", (e) => e.scrollIntoView());
    await page.screenshot({ path: path.join(shotsDir, `keyplan-l1-${vp.name}.png`), fullPage: false });
  }

  // -20 mm from the default Level 1 tab: switches to Level 2, says so, and the key plan is on screen
  await page.goto(url);
  await page.click('#elevFilter .pill[data-elev="slight"]');
  check(T("-20 mm on Level 1 switches to Level 2"), (await activeLevel()) === "2");
  check(T("-20 mm switch note is visible"), (await page.isVisible("#levelNotice")) && (await noticeText()).includes("switched to Level 2"));
  check(T("key plan visible on Level 2"), await page.isVisible("#keyPlan svg"));
  const kpBox = await page.$eval("#kpFigure svg", (s) => { const r = s.getBoundingClientRect(); return { w: r.width, h: r.height, right: r.right }; });
  check(T("key plan fits the screen width"), kpBox.w > 250 && kpBox.right <= vp.width + 0.5, JSON.stringify(kpBox));
  check(T("no sideways scroll with the key plan"), (await overflow()) <= 0, `overflow ${await overflow()}px`);
  const fontPx = await page.$eval("#kpFigure .kp-label", (t) => t.getBoundingClientRect().height);
  check(T("key plan labels readable (10-20px)"), fontPx >= 10 && fontPx <= 20, `${fontPx}px`);
  const areaKeys = await page.$$eval("#kpFigure .kp-area", (gs) => gs.map((g) => g.dataset.key));
  const tooSmall = await page.$$eval("#kpFigure .kp-area polygon", (ps) => ps.filter((p) => { const r = p.getBoundingClientRect(); return r.width < 4 || r.height < 4; }).length);
  check(T("every key plan area is visible"), areaKeys.length === 13 && tooSmall === 0, `${areaKeys.length} areas, ${tooSmall} too small`);
  // The bottom sheet slides away in 0.22 s; wait it out so the next tap reaches the plan
  const closeSheet = async () => { if (vp.sheet) { await page.click("#inspClose"); await page.waitForTimeout(350); } };
  bad = [];
  for (const key of areaKeys) {
    await page.$eval(`#kpFigure .kp-area[data-key="${key}"]`, (g) => g.scrollIntoView({ block: "center" }));
    const hitsArea = await page.$eval(`#kpFigure .kp-area[data-key="${key}"] polygon`, (p) => { const r = p.getBoundingClientRect(); return document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2)?.closest(".kp-area")?.dataset.key; });
    if (hitsArea !== key) bad.push(`${key} covered by ${hitsArea}`);
    await page.click(`#kpFigure .kp-area[data-key="${key}"] polygon`, { force: true });
    if (!(await page.textContent("#inspTitle")).includes(`Room ${key.slice(2)} `)) bad.push(key);
    if (vp.sheet && !(await page.$eval("#inspectorPanel", (e) => e.classList.contains("open")))) bad.push(`${key} sheet closed`);
    await closeSheet();
  }
  check(T("tapping each key plan area opens its room"), bad.length === 0, bad.join(" "));
  await page.click('#kpList .kp-item[data-key="2-215"]');
  check(T("key plan list opens 215 at the tile entry, -20 mm"), (await page.textContent("#inspTitle")).includes("Room 215 ") && (await page.textContent("#inspectorPanel")).includes("TOCS 4970"));
  const visLabels = await page.$$eval("#kpFigure .kp-label", (ts) => ts.filter((t) => { for (let e = t; e && e.tagName !== "svg"; e = e.parentElement) if (getComputedStyle(e).display === "none") return false; return true; }).map((t) => t.textContent.trim()));
  const stallNums = ["230", "231", "232", "233", "236", "237", "238", "239"];
  check(T("shower labels fit the plan width"), vp.width < 500 ? visLabels.includes("230–233") && visLabels.includes("236–239") && !stallNums.some((n) => visLabels.includes(n)) : stallNums.every((n) => visLabels.includes(n)) && !visLabels.includes("230–233"), visLabels.join(","));
  await closeSheet();
  await page.click('#levelTabs .tab-btn[data-level="1"]');
  check(T("tab click hides the switch note and shows the Level 1 key plan"), !(await page.isVisible("#levelNotice")) && (await page.isVisible("#keyPlan svg")) && (await page.textContent("#kpTitle")).startsWith("Level 1"));
  await page.click('#elevFilter .pill[data-elev="ALL"]');

  // Legend click toggles the filter
  await page.click('#levelTabs .tab-btn[data-level="1"]');
  await page.click('.legend-item[data-code="EP-3"]');
  check(T("legend click filters"), (await page.inputValue("#finishFilter")) === "EP-3");
  await page.click('.legend-item[data-code="EP-3"]');
  check(T("second legend click clears"), (await page.inputValue("#finishFilter")) === "ALL");

  // Dock leveler pits: -386 mm on A154, not the 1,600-1,654 mm shelf line
  await page.goto(url + "#room=1-128");
  const dock = await page.textContent("#inspectorPanel");
  check(T("Loading Dock 128 shows dock leveler pits at -386 mm"), dock.includes("-386 mm") && !/1,?6(00|54)/.test(dock));

  // Deep link
  await page.goto(url + "#room=2-229");
  check(T("link #room=2-229 opens Electrical 229"), (await page.textContent("#inspTitle")).includes("Room 229"));

  // Tap targets on phone
  if (vp.name === "phone") {
    const small = await page.$$eval("#levelTabs .tab-btn, #elevFilter .pill, #searchInput, #finishFilter", (els) => els.filter((e) => e.getBoundingClientRect().height < 40).length);
    check(T("tabs, pills and inputs at least 40px tall"), small === 0, `${small} too small`);
  }

  check(T("no console or page errors"), errors.length === 0, errors.join(" | "));
  await ctx.close();
}
await browser.close();
server.close();

const failed = results.filter((r) => !r.ok);
console.log(`\n${results.length - failed.length} passed, ${failed.length} failed`);
fs.writeFileSync(path.join(here, "qa-results.json"), JSON.stringify(results, null, 1));
process.exit(failed.length ? 1 : 0);
