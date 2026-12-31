package mongoundo

import (
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

func row(typ event.EventType, pk string, changed []string, before, after string) query.ResultRow {
	r := query.ResultRow{EventTimestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), SchemaName: "shop", TableName: "or\"ders", EventType: typ,
		PKValues: pk, ChangedColumns: changed, RowBefore: query.UnmarshalRowImage([]byte(before)), RowAfter: query.UnmarshalRowImage([]byte(after))}
	r.CompleteBefore()
	return r
}

// What mongosh does with the script is tested in internal/mongostreamrun (TestUndo).
func TestWrite(t *testing.T) {
	rows := []query.ResultRow{
		row(event.EventInsert, "1", nil, "", `{"_id":1,"v":5.0,"b":{"$numberLong":"7"}}`),
		row(event.EventDelete, "k\n*/", nil, `{"_id":"k\n*/","b":{"x":1,"y":2},"a":"<é>","$dbtrail.order":"2.0.1,1.0"}`, ""),
		row(event.EventUpdate, `{"b":1,"a":2}`, []string{"gone", "new", "v"}, `{"gone":{"b":1,"2":0,"1":0},"v":1,"$dbtrail.order":",2.1.0"}`, `{"_id":{"a":2,"b":1},"new":null,"v":2,"same":3}`),
		row(event.EventUpdate, "5", nil, `{}`, `{"_id":5}`),
	}
	var b strings.Builder
	if err := Write(&b, rows, "", "one\nnote"); err != nil {
		t.Fatal(err)
	}
	got := b.String()
	steps := got[strings.Index(got, "const steps"):strings.Index(got, "const perTransaction")]
	want := `const steps = [
  // 2026-01-02 03:04:05 INSERT shop.or"ders 1
  { undo: "insert", in: ["shop", "or\"ders"], key: {"_id": 1}, now: {"_id": 1, "b": {"$numberLong": "7"}, "v": {"$numberDouble": "5.0"}} },
  // 2026-01-02 03:04:05 DELETE shop.or"ders k */
  { undo: "delete", in: ["shop", "or\"ders"], put: {"b": {"y": 2, "x": 1}, "_id": "k\n*/", "a": "<é>"} },
  // 2026-01-02 03:04:05 UPDATE shop.or"ders {"b":1,"a":2}
  { undo: "update", in: ["shop", "or\"ders"], key: {"_id": {"b": 1, "a": 2}}, now: {"new": null, "v": 2}, nowWithout: ["gone"], put: {"gone": O(["b", 1], ["2", 0], ["1", 0]), "v": 1}, remove: ["new"] },
  // 2026-01-02 03:04:05 UPDATE shop.or"ders 5
  // it changed nothing
];

`
	if steps != want {
		t.Errorf("got\n%s\nwant\n%s", steps, want)
	}
	if !strings.Contains(got, "// one note\n") {
		t.Error("the note is not one line of the header")
	}
}

func TestWriteRefuses(t *testing.T) {
	for want, r := range map[string]query.ResultRow{
		"does not have the document at": row(event.EventDelete, "1", nil, `{"v":1}`, ""),
		"its _id is an object too long": row(event.EventUpdate, `{"$dbtrailSha256":"ab"}`, []string{"v"}, `{"v":1}`, `{"_id":{"a":1,"b":2},"v":2}`),
	} {
		var b strings.Builder
		if err := Write(&b, []query.ResultRow{r}); err == nil || !strings.Contains(err.Error(), strings.TrimSuffix(want, " at")) {
			t.Errorf("%s: %v", want, err)
		}
	}
}

func TestKeepsOrder(t *testing.T) {
	for names, want := range map[string]bool{"": true, "b,a": true, "1,2,10,b,a,01,-1": true, "10,2": false, "a,1": false, "a,__proto__": false, "a,4294967295": true} {
		if got := keepsOrder(strings.Split(names, ",")); got != want {
			t.Errorf("%s: %v", names, got)
		}
	}
}
