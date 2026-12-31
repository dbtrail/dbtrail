
// value reads the Extended JSON above, and O makes an object whose fields JavaScript
// would put in another order.
function O(...fields) {
  return new Map(fields);
}
const wrappers = ["$oid", "$numberLong", "$numberDouble", "$numberDecimal", "$date", "$binary", "$regularExpression", "$timestamp",
  "$code", "$symbol", "$dbPointer", "$undefined", "$minKey", "$maxKey", "$ref"];
function value(v) {
  if (Array.isArray(v)) return v.map(value);
  if (v === null || typeof v !== "object") return v;
  if (!(v instanceof Map) && wrappers.some((k) => Object.prototype.hasOwnProperty.call(v, k))) return EJSON.deserialize(v, { relaxed: false });
  return fields(v);
}
// fields is value for a whole document, or some fields of one.
function fields(doc) {
  const all = entries(doc).map(([k, x]) => [k, value(x)]);
  return doc instanceof Map ? new Map(all) : Object.fromEntries(all);
}
const entries = (doc) => (doc instanceof Map ? [...doc] : Object.entries(doc));

// text is the same for two values with the same BSON types and content, whatever
// the order of their fields.
function text(v) {
  if (Array.isArray(v)) return "[" + v.map(text).join() + "]";
  if (v instanceof Map || (Object.prototype.toString.call(v) === "[object Object]" && !v._bsontype)) {
    return "{" + entries(v).map(([k, x]) => JSON.stringify(k) + ":" + text(x)).sort().join() + "}";
  }
  return EJSON.stringify({ v }, { relaxed: false });
}

// asStored reads each value with its BSON type. Without fieldsAsRaw, the driver gives
// a list in a field called "constructor" as bytes.
const asStored = { promoteValues: false, promoteLongs: false, bsonRegExp: true, fieldsAsRaw: Object.create(null) };

function undo(session, s) {
  const [db, name] = s.in;
  const coll = session.getDatabase(db).getCollection(name);
  if (s.undo === "delete") {
    const r = session.getDatabase(db).runCommand({ insert: name, documents: [fields(s.put)] });
    if (!r.ok || r.writeErrors) throw new Error(r.writeErrors ? r.writeErrors[0].errmsg : r.errmsg);
    return;
  }
  const doc = coll.find(fields(s.key), {}, asStored).toArray()[0];
  if (!doc) throw new Error("the document is not there now");
  const has = (f) => Object.prototype.hasOwnProperty.call(doc, f);
  const now = fields(s.now);
  for (const [f, v] of entries(now)) {
    if (!has(f) || text(doc[f]) !== text(v)) throw new Error("its field " + JSON.stringify(f) + " was changed later");
  }
  if (s.undo === "insert") {
    const more = Object.keys(doc).find((f) => !Object.prototype.hasOwnProperty.call(s.now, f) && !(now instanceof Map && now.has(f)));
    if (more !== undefined) throw new Error("its field " + JSON.stringify(more) + " was added later");
    if (coll.deleteOne(fields(s.key)).deletedCount !== 1) throw new Error("it was not removed");
    return;
  }
  for (const f of s.nowWithout) {
    if (has(f)) throw new Error("its field " + JSON.stringify(f) + " was added later");
  }
  // A name with a dot or a $ cannot be written with $set, which reads a path.
  const set = entries(fields(s.put));
  let change;
  if ([...set.map(([f]) => f), ...s.remove].some((f) => f === "" || f.includes(".") || f.startsWith("$"))) {
    const put = (f, v) => ({ $replaceWith: { $setField: { field: { $literal: f }, input: "$$ROOT", value: v } } });
    change = [...set.map(([f, v]) => put(f, { $literal: v })), ...s.remove.map((f) => put(f, "$$REMOVE"))];
  } else {
    change = {};
    if (set.length) change.$set = new Map(set);
    if (s.remove.length) change.$unset = Object.fromEntries(s.remove.map((f) => [f, ""]));
  }
  if (coll.updateOne(fields(s.key), change).matchedCount !== 1) throw new Error("it was not changed");
}

// To go on after a stop, set first to the number it gave.
const first = 0;
const session = db.getMongo().startSession();
let at = first;
let tries = 0;
while (at < steps.length) {
  const end = Math.min(at + perTransaction, steps.length);
  let i = at;
  let committing = false;
  session.startTransaction({ readConcern: { level: "snapshot" }, writeConcern: { w: "majority" } });
  try {
    for (; i < end; i++) undo(session, steps[i]);
    committing = true;
    session.commitTransaction();
  } catch (e) {
    if (!committing) session.abortTransaction();
    const labels = e.errorLabels || [];
    if (labels.includes("TransientTransactionError") && ++tries < 5) continue;
    print("STOPPED: " + e.message);
    if (committing) {
      print("It is not known whether changes " + at + " to " + (end - 1) + " were undone: look at one of them.");
    } else {
      print("It was at change " + i + ": " + steps[i].undo + " in " + steps[i].in.join(".") + (steps[i].key ? " " + EJSON.stringify(steps[i].key) : ""));
      print(at + " of " + steps.length + " changes are undone. To go on from there, set first to " + at + ".");
    }
    quit(1);
  }
  at = end;
  tries = 0;
}
print(at + " of " + steps.length + " changes are undone.");
