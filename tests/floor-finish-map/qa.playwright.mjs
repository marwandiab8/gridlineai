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

  // Elevation pills
  bad = [];
  for (const level of ["1", "2", "3"]) {
    await page.click(`#levelTabs .tab-btn[data-level="${level}"]`);
    for (const ev of ["flush", "slight", "local", "deep"]) {
      await page.click(`#elevFilter .pill[data-elev="${ev}"]`);
      const keys = await page.$$eval(".room-tile:not(.dimmed)", (ts) => ts.map((t) => t.dataset.key));
      const want = Object.entries(expected).filter(([k, v]) => k.startsWith(level + "-") && v.elevType === ev).map(([k]) => k).sort();
      if (JSON.stringify(keys.sort()) !== JSON.stringify(want)) bad.push(`L${level} ${ev}`);
    }
  }
  await page.click('#elevFilter .pill[data-elev="ALL"]');
  check(T("elevation filter matches for every option"), bad.length === 0, bad.join(" "));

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
