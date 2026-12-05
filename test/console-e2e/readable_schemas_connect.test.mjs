// What the Connect screen says after adding a server with no schemas named:
// the databases its user can read, which DBTrail records, and that one
// created later is not recorded until it is named. Run with:
//
//   node --test test/console-e2e/readable_schemas_connect.test.mjs
//
// It needs no daemon and no browser: it takes the function out of app.js.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const APP = readFileSync(path.join(HERE, "../../internal/console/assets/app.js"), "utf8");
const start = APP.indexOf("function readableSchemasLines(res) {");
assert.ok(start >= 0, "readableSchemasLines is not in app.js");
const end = APP.indexOf("\n}\n", start);
const lines = new Function(APP.slice(start, end + 2) + "\nreturn readableSchemasLines;")();

test("the saved list and what happens to a database created later", () => {
  const got = lines({ schemas_readable: ["shop", "Shop2"] });
  assert.deepEqual(got, ["DBTrail records only the databases this user can read: shop, Shop2. " +
    "A database created later is not recorded until you add it to Schemas on the server's page."]);
});

test("the names a list cannot hold are said, quoted", () => {
  const got = lines({ schemas_readable: ["shop"], schemas_unlisted: ["a,b", " lead"] });
  assert.equal(got.length, 2);
  assert.equal(got[1], 'Not recorded, though the user can read them: "a,b", " lead" (a comma, or a space at an end of a name, cannot be in a list of databases).');
});

test("thousands of databases: twenty names and a count", () => {
  const many = Array.from({ length: 3000 }, (_, i) => "db" + String(i).padStart(4, "0"));
  const got = lines({ schemas_readable: many, schemas_unlisted: many.slice(0, 25) });
  assert.ok(got[0].includes("db0019, and 2980 more."), got[0]);
  assert.ok(!got[0].includes("db0020"), got[0]);
  assert.ok(got[1].includes('"db0019", and 5 more ('), got[1]);
  assert.ok(got.join("").length < 1200, String(got.join("").length));
});

test("no list in the answer (every database, or names typed): nothing is said", () => {
  for (const res of [{}, { schemas_readable: [] }, { schemas_readable: null, schemas_unlisted: ["x"] }, null]) {
    assert.deepEqual(lines(res), []);
  }
});

test("both kinds of started notice say it", () => {
  const notice = APP.slice(APP.indexOf("function connectNotice(res) {"), APP.indexOf("function codeOf("));
  const started = notice.slice(0, notice.indexOf("if (res.error)"));
  assert.equal(started.split("readableSchemasLines(res)").length - 1, 2, started);
});
