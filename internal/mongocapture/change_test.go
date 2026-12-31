package mongocapture

import (
	"encoding/json"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

func change(op, db, coll string, more ...bson.E) bson.D {
	d := bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: "82"}}},
		{Key: "operationType", Value: op},
		{Key: "clusterTime", Value: bson.Timestamp{T: 1767187800, I: 3}},
		{Key: "wallTime", Value: bson.DateTime(1767187800456)},
		{Key: "ns", Value: bson.D{{Key: "db", Value: db}, {Key: "coll", Value: coll}}},
	}
	return append(d, more...)
}

func e(k string, v any) bson.E { return bson.E{Key: k, Value: v} }

func decode(t *testing.T, d bson.D, f *event.Filters) Change {
	t.Helper()
	c, err := Decode(rawDoc(t, d), f)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDecodeUpdate(t *testing.T) {
	c := decode(t, change("update", "shop", "orders",
		e("documentKey", bson.D{e("_id", int32(1))}),
		e("lsid", bson.D{e("id", bson.Binary{Subtype: 4, Data: []byte{0xab, 0xcd}})}), e("txnNumber", int64(9)),
		e("fullDocumentBeforeChange", bson.D{e("_id", int32(1)), e("same", "x"), e("gone", int32(1)), e("v", int32(1))}),
		e("fullDocument", bson.D{e("_id", int32(1)), e("same", "x"), e("v", int64(1)), e("added", nil)}),
	), nil)
	ev := c.Event
	if ev == nil {
		t.Fatalf("no event: %+v", c)
	}
	if ev.EventType != event.EventUpdate || ev.Schema != "shop" || ev.Table != "orders" || ev.PKValues != "1" {
		t.Errorf("event: %+v", ev)
	}
	if ev.BinlogFile != "Timestamp(1767187800, 3)" || ev.EndPos != 1767187800<<32|3 || ev.Timestamp.Unix() != 1767187800 {
		t.Errorf("position: %s %d %s", ev.BinlogFile, ev.EndPos, ev.Timestamp)
	}
	if ev.CommitTsUS != 1767187800456000 || ev.GTID != "abcd:9" {
		t.Errorf("commit time %d, transaction %q", ev.CommitTsUS, ev.GTID)
	}
	// A field added, one removed, and one that only changed type.
	if want := []string{"added", "gone", "v"}; !reflect.DeepEqual(ev.Changed, want) {
		t.Errorf("changed fields %v, want %v", ev.Changed, want)
	}
	if got := string(ev.RowAfter["v"].(json.RawMessage)); got != `{"$numberLong":"1"}` {
		t.Errorf("v after: %s", got)
	}
}

// TestUpdateBeforeIsWholeAgain: the index holds only the fields an update changed
// of the document before it, and reading puts the others back.
func TestUpdateBeforeIsWholeAgain(t *testing.T) {
	values := []any{nil, int32(1), int64(1), 1.5, "x", "", bson.A{int32(1)}, bson.A{}, bson.D{e("a", int32(1))}, bson.D{},
		bson.D{e(event.NotCapturedKey, true)}}
	doc := func() bson.D {
		d := bson.D{e("_id", int32(1))}
		for _, k := range []string{"a", "b", "c", "d", "é\"."} {
			if n := rand.N(len(values) * 2); n < len(values) {
				d = append(d, e(k, values[n]))
			}
		}
		return d
	}
	stored := func(m map[string]any) map[string]any {
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return query.UnmarshalRowImage(b)
	}
	for range 2000 {
		before, after := doc(), doc()
		ev := decode(t, change("replace", "shop", "orders", e("documentKey", bson.D{e("_id", int32(1))}),
			e("fullDocumentBeforeChange", before), e("fullDocument", after)), nil).Event
		if len(ev.RowBefore) > len(ev.Changed) {
			t.Fatalf("%v is more than the changed fields %v", ev.RowBefore, ev.Changed)
		}
		r := query.ResultRow{EventType: ev.EventType, ChangedColumns: ev.Changed, RowBefore: stored(ev.RowBefore), RowAfter: stored(ev.RowAfter)}
		r.CompleteBefore()
		whole, _, err := Row(rawDoc(t, before))
		if err != nil {
			t.Fatal(err)
		}
		if want := stored(whole); !reflect.DeepEqual(r.RowBefore, want) {
			t.Fatalf("%v to %v reads back as %v, want %v", before, after, r.RowBefore, want)
		}
	}
}

func TestDecodeMissingImages(t *testing.T) {
	key, doc := e("documentKey", bson.D{e("_id", int32(1))}), bson.D{e("_id", int32(1))}
	for name, c := range map[string]struct {
		d    bson.D
		skip bool
	}{
		"insert needs only the document": {change("insert", "a", "b", key, e("fullDocument", doc)), false},
		"update without before":          {change("update", "a", "b", key, e("fullDocument", doc)), true},
		"update with a null after":       {change("update", "a", "b", key, e("fullDocument", nil), e("fullDocumentBeforeChange", doc)), true},
		"replace without either":         {change("replace", "a", "b", key), true},
		"delete without before":          {change("delete", "a", "b", key), true},
		"delete with before":             {change("delete", "a", "b", key, e("fullDocumentBeforeChange", doc)), false},
	} {
		got := decode(t, c.d, nil)
		if c.skip != (got.Skip != nil) || c.skip == (got.Event != nil) {
			t.Errorf("%s: %+v", name, got)
		} else if c.skip && (got.Skip.Reason != SkipNoImages || got.Skip.Table != "b") {
			t.Errorf("%s: skip %+v", name, *got.Skip)
		}
	}
}

func TestDecodeScope(t *testing.T) {
	ins := func(db, coll string) bson.D {
		return change("insert", db, coll, e("documentKey", bson.D{e("_id", 1)}), e("fullDocument", bson.D{e("_id", 1)}))
	}
	f := &event.Filters{Tables: map[string]bool{"a.b": true}}
	for _, c := range []struct {
		d  bson.D
		f  *event.Filters
		in bool
	}{
		{ins("a", "b"), f, true}, {ins("a", "c"), f, false}, {ins("a", "c"), nil, true},
		{ins("a", "system.views"), nil, false}, {ins("config", "x"), nil, false}, {ins("local", "x"), nil, false},
		{change("create", "a", "b"), nil, false}, {change("dropDatabase", "a", "b"), nil, false},
	} {
		if got := decode(t, c.d, c.f); (got.Event != nil) != c.in || got.Skip != nil {
			t.Errorf("%v: %+v, want in scope %v", c.d[4].Value, got, c.in)
		}
	}
	if got := decode(t, ins("a", strings.Repeat("x", 65)), nil); got.Skip == nil || got.Skip.Reason != SkipLongName {
		t.Errorf("65-character name: %+v", got)
	}
	if !decode(t, bson.D{e("operationType", "invalidate")}, nil).Invalidate {
		t.Error("invalidate not reported")
	}
}

func TestDecodeDDL(t *testing.T) {
	drop := decode(t, change("drop", "a", "b"), nil).Event
	if drop == nil || drop.DDLType != event.DDLDropTable || drop.DDLQuery != `db.getSiblingDB("a").getCollection("b").drop()` {
		t.Errorf("drop: %+v", drop)
	}
	ren := change("rename", "a", "b", e("to", bson.D{e("db", "a"), e("coll", "c")}))
	all := decode(t, ren, nil).Event
	if all == nil || len(all.DDLTables) != 2 || all.DDLQuery != `db.adminCommand({renameCollection: "a.b", to: "a.c"})` {
		t.Errorf("rename: %+v", all)
	}
	// Only the new name is captured.
	to := decode(t, ren, &event.Filters{Tables: map[string]bool{"a.c": true}}).Event
	if to == nil || to.Table != "c" || len(to.DDLTables) != 1 {
		t.Errorf("rename into scope: %+v", to)
	}
	if got := decode(t, ren, &event.Filters{Tables: map[string]bool{"a.z": true}}); got.Event != nil {
		t.Errorf("rename out of scope: %+v", got.Event)
	}
}

func TestJoinFragments(t *testing.T) {
	split := func(n int, more ...bson.E) bson.Raw {
		return rawDoc(t, append(bson.D{e("_id", bson.D{e("_data", n)}), e("splitEvent", bson.D{e("fragment", n), e("of", 2)})}, more...))
	}
	raw, err := join([]bson.Raw{split(1, e("operationType", "delete"), e("ns", bson.D{e("db", "a")})), split(2, e("fullDocumentBeforeChange", bson.D{e("x", 1)}))})
	if err != nil {
		t.Fatal(err)
	}
	if raw.Lookup("operationType").StringValue() != "delete" || raw.Lookup("fullDocumentBeforeChange", "x").AsInt64() != 1 {
		t.Errorf("joined: %s", raw)
	}
	if _, err := raw.LookupErr("splitEvent"); err == nil {
		t.Error("splitEvent kept")
	}
}

func TestVersionOK(t *testing.T) {
	for v, want := range map[[3]int]bool{{6, 0, 8}: false, {6, 0, 9}: true, {5, 9, 9}: false, {7, 0, 0}: true, {6, 1, 0}: true} {
		if got := versionOK(v[:]); got != want {
			t.Errorf("%v: %v", v, got)
		}
	}
	if versionOK(nil) {
		t.Error("no version accepted")
	}
}
