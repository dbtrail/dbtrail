// What the server form says after a save that changed Schemas: what became of
// the recording, and which of the databases added are not recorded. Run with:
//
//   node --test test/console-e2e/schemas_edit_3780.test.mjs
//
// It needs no daemon and no browser: it takes the function out of app.js.
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import path from "node:path";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const APP = readFileSync(path.join(HERE, "../../internal/console/assets/app.js"), "utf8");
const start = APP.indexOf("function schemasEditSaid(saved) {");
assert.ok(start >= 0, "schemasEditSaid is not in app.js");
const said = new Function(APP.slice(start, APP.indexOf("\n}\n", start) + 2) + "\nreturn schemasEditSaid;")();
const edit = (e) => said({ source_user: "cap", schemas_edit: e });

test("a save that did not change the list says nothing", () => {
  assert.deepEqual(said({}), { said: "", problem: "" });
  assert.deepEqual(said(null), { said: "", problem: "" });
});

test("restarted, starting and not being recorded are no problem", () => {
  assert.deepEqual(edit({ capture: "restarted" }), { said: "Recording restarted with the new list.", problem: "" });
  assert.equal(edit({ capture: "starting", capture_detail: "it has not reached the source yet" }).problem, "");
  assert.deepEqual(edit({}), { said: "The list applies when recording starts.", problem: "" });
});

test("a recording that does not record the new list is a problem", () => {
  for (const [capture, want] of [
    ["failed", "Nothing is recorded until that is fixed."],
    ["retrying", "DBTrail starts it again by itself."],
    ["lock_waiting", "keeps the list from before"],
    ["next_start", "press Stop and then Start on this server"],
  ]) {
    const got = edit({ capture, capture_detail: "why" });
    assert.equal(got.said, "", capture);
    assert.ok(got.problem.includes(want), capture + ": " + got.problem);
  }
});

test("each reason a database is not recorded is named, with what to do", () => {
  const got = edit({ capture: "restarted", missing: ["shopp"], not_visible: ["delta"], not_readable: ["locked"], not_in_snapshot: ["late"], check_error: "i/o timeout" }).problem;
  for (const want of ['"shopp". The source has no database of that name.', '"delta". cap sees no database', '"locked". cap cannot read it. Give cap SELECT on it, then press Stop',
    '"late". DBTrail could not read the definitions', "could not be checked: i/o timeout"]) {
    assert.ok(got.includes(want), want + " in: " + got);
  }
  assert.ok(edit({ missing: ["shop"], spelled_as: { shop: "Shop" } }).problem.includes('The source has "Shop"'));
  assert.ok(edit({ not_readable: ["locked"] }).problem.endsWith("SELECT on it."), "a stopped recording needs no restart");
});

test("the form's save says it", () => {
  const save = APP.slice(APP.indexOf("async function saveServer(form) {"), APP.indexOf("async function saveCaptureChoice("));
  assert.ok(save.includes("schemasEditSaid(saved)") && save.includes("schemasNote.problem") && save.includes("schemasNote.said"));
});
