// The Snapshots page's line for a running full read (#3442). Run with:
//
//   node --test test/console-e2e/read_progress_3442.test.mjs
//
// It runs the real backupRunsInFlight from app.js (with the helpers it
// calls) in a vm context: no daemon, no browser.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";
import vm from "node:vm";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const APP = readFileSync(path.join(HERE, "../../internal/console/assets/app.js"), "utf8");
function fn(name) {
  const start = APP.indexOf("\nfunction " + name + "(");
  assert.ok(start >= 0, name + " is not in app.js");
  let depth = 0;
  for (let i = APP.indexOf("{", start); i < APP.length; i++) {
    if (APP[i] === "{") depth++;
    else if (APP[i] === "}" && --depth === 0) return APP.slice(start, i + 1);
  }
  throw new Error("unbalanced " + name);
}
const ctx = vm.createContext({});
vm.runInContext(["utcLabel", "refreshRunningText", "backupRunsInFlight"].map(fn).join("\n"), ctx);
const dumpText = (b) => ctx.backupRunsInFlight({ baseline: b }, null, null, null)[0].text;

// The line #3442 asks for, as the daemon writes it for a PostgreSQL read.
const LINE = "40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left";

test("the daemon's line, after what is running", () => {
  const s = dumpText({ state: "running", since: "2026-12-03T05:00:00Z", progress: { step: "copy", line: LINE } });
  assert.equal(s, "Creating a snapshot: copying your data, since 2026-12-03 05:00:00 UTC. " +
    "40 of 167 tables, 52.0 GiB of about 180.0 GiB (about 1.1 GiB/min), about 2 hours left.");
  console.log(s);
});

test("a MySQL read's first step, capitalized as a sentence", () => {
  const s = dumpText({ state: "running", progress: { step: "dump", line: "reading the tables: 3.0 GiB read; the copy is written from them next" } });
  assert.equal(s, "Creating a snapshot: copying your data. Reading the tables: 3.0 GiB read; the copy is written from them next.");
});

test("the last stretch: almost done, one stop, no time", () => {
  const s = dumpText({ state: "running", progress: { step: "copy", line: "1 of 2 tables, 990 B of about 1000 B (about 99 B/min), almost done" } });
  assert.equal(s, "Creating a snapshot: copying your data. 1 of 2 tables, 990 B of about 1000 B (about 99 B/min), almost done.");
  console.log(s);
});

test("no progress, or an empty line: the words it always had", () => {
  for (const progress of [undefined, null, {}, { line: "" }, { line: "   " }, { line: 7 }]) {
    assert.equal(dumpText({ state: "running", since: "2026-12-03T05:00:00Z", progress }),
      "Creating a snapshot: copying your data, since 2026-12-03 05:00:00 UTC…");
  }
});

test("a finished read shows no progress", () => {
  const runs = ctx.backupRunsInFlight({ baseline: { state: "failed", progress: { line: LINE } } }, null, null, null);
  assert.equal(runs.length, 0);
});
