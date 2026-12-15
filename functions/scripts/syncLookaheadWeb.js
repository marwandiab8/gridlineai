// Copies the lookahead weekly-update core and JSZip into public/vendor for the browser page.
// Run with `npm run sync:web` after changing lookaheadWeeklyCore.js; a test checks the copy.
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const vendor = path.join(root, "..", "public", "vendor");
fs.mkdirSync(vendor, { recursive: true });
const copies = [
  [path.join(root, "lookaheadWeeklyCore.js"), path.join(vendor, "lookaheadWeeklyCore.js")],
  [require.resolve("jszip/dist/jszip.min.js", { paths: [root] }), path.join(vendor, "jszip.min.js")],
];
for (const [from, to] of copies) {
  fs.copyFileSync(from, to);
  console.log(`${path.relative(root, from)} -> ${path.relative(path.join(root, ".."), to)}`);
}
