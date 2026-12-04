package reconstruct

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The edge cases of a row put away (#3447), each a row that must come back
// exactly as it went in: NULL and the empty text apart, text that is not
// UTF-8, what a lone surrogate decodes to, numbers past 2^53 and decimals as
// the text PostgreSQL sends, JSON as text, bytea as hex, a key's own
// separator and escape, line breaks, and texts long enough for a length of
// two and three bytes.
func TestPackPGRow_roundTrip_3447(t *testing.T) {
	names := []string{"id", "a", "b", "note"}
	for name, img := range map[string]map[string]any{
		"every value NULL":        {"id": nil, "a": nil, "b": nil, "note": nil},
		"empty text is not NULL":  {"id": "", "a": "", "b": nil, "note": ""},
		"unicode":                 {"id": "日本|語", "a": "é😀 ﬁ", "b": "Ω", "note": "👍🏽"},
		"not UTF-8":               {"id": "1", "a": "a\xff\xfeb", "b": "\xc3", "note": "\x00"},
		"what a lone \\ud800 is":  {"id": "1", "a": "a�b", "b": nil, "note": "�"},
		"past 2^53 and decimals":  {"id": "9007199254740993", "a": "18446744073709551615", "b": "-123456789012345678901234567890.0000000001", "note": "1e-7"},
		"JSON as text":            {"id": "1", "a": `{"a": [1, 2.50, null, true], "s": "q\"uo\\te"}`, "b": `[]`, "note": `{}`},
		"bytea as hex":            {"id": "1", "a": `\x00ff10`, "b": `\x`, "note": nil},
		"a key's separator":       {"id": `a|b\c`, "a": `\|`, "b": "|", "note": `\`},
		"lines and tabs":          {"id": "1", "a": "two\nlines", "b": "\t\r\n", "note": "  spaces  "},
		"a length of two bytes":   {"id": "1", "a": strings.Repeat("x", 127), "b": strings.Repeat("y", 128), "note": strings.Repeat("z", 300)},
		"a length of three bytes": {"id": "1", "a": strings.Repeat("é", 20000), "b": "", "note": nil},
	} {
		row, ok := packPGRow(img, names)
		if !ok {
			t.Errorf("%s: not put away", name)
			continue
		}
		got, err := unpackPGRow(row, names)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if !reflect.DeepEqual(got, img) {
			t.Errorf("%s: came back as %q, want %q", name, got, img)
		}
		// NULL and "" are told apart by type, not only by value.
		for c, v := range img {
			if (v == nil) != (got[c] == nil) {
				t.Errorf("%s: column %s NULL %v, came back NULL %v", name, c, v == nil, got[c] == nil)
			}
		}
	}
}

// What would not come back as it is keeps its image: the stage after the
// fold reads it and says what it always said of it.
func TestPackPGRow_keepsWhatDoesNotRoundTrip_3447(t *testing.T) {
	names := []string{"id", "a"}
	for name, img := range map[string]map[string]any{
		"no image":               {},
		"nil image":              nil,
		"a column missing":       {"id": "1"},
		"another column instead": {"id": "1", "b": "x"},
		"a column more":          {"id": "1", "a": "x", "extra": "y"},
		"a JSON number":          {"id": "1", "a": json.Number("12345678901234567890")},
		"a float":                {"id": "1", "a": 1.5},
		"a bool":                 {"id": "1", "a": true},
		"an unsent large value":  {"id": "1", "a": unsent()},
		"a value not captured":   {"id": "1", "a": notCaptured()},
		"a JSON array":           {"id": "1", "a": []any{"x"}},
		"bytes":                  {"id": "1", "a": []byte("x")},
	} {
		if row, ok := packPGRow(img, names); ok {
			t.Errorf("%s: put away as %q", name, row)
		}
	}
	if p := newPGPackedImages("s", "t", nil); p != nil {
		t.Error("a table with no columns puts rows away")
	}
	if p := newPGPackedImages("s", "t", []string{"a", "b", "a"}); p != nil {
		t.Error("a column named twice puts rows away")
	}
}

// A row that does not read is an error, never an image with fewer columns.
func TestUnpackPGRow_refusesARowThatDoesNotRead_3447(t *testing.T) {
	names := []string{"id", "a"}
	good, _ := packPGRow(map[string]any{"id": "1", "a": "hello"}, names)
	for name, row := range map[string][]byte{
		"empty":                    {},
		"one column only":          good[:2],
		"cut inside a text":        good[:len(good)-1],
		"a byte past the end":      append(append([]byte(nil), good...), 0),
		"a length past it all":     binary.AppendUvarint([]byte{0}, 1<<40),
		"a varint that never ends": {0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
	} {
		if img, err := unpackPGRow(row, names); err == nil {
			t.Errorf("%s: read as %q", name, img)
		}
	}
}

// pgPackedChange puts a change of key 1 away in a set of columns id, a.
func pgPackedChange(t *testing.T, typ event.EventType, img map[string]any) (*pgPackedImages, *query.ResultRow) {
	t.Helper()
	p := newPGPackedImages("mydb", "orders", []string{"id", "a"})
	ev := &query.ResultRow{EventType: typ, PKValues: "1", RowAfter: img}
	p.pack("1", ev, false)
	return p, ev
}

// A change put away reads as its row, a DELETE as none, a change with no
// row as none (what the merge did with it before), and a change the fold
// replaced does not read the row of the one before it.
func TestPGPackedImages_readsTheRightRow_3447(t *testing.T) {
	img := map[string]any{"id": "1", "a": "x"}
	p, ev := pgPackedChange(t, event.EventUpdate, maps.Clone(img))
	if ev.RowAfter != nil {
		t.Fatal("the change keeps its image beside its row")
	}
	if got, err := p.image("1", ev); err != nil || !reflect.DeepEqual(got, img) {
		t.Fatalf("image = %v, %v", got, err)
	}
	if p.deletes("1", ev) {
		t.Fatal("a row put away reads as a deleted row")
	}
	// Another change filed under the key: the row is not its own.
	other := &query.ResultRow{EventType: event.EventUpdate, PKValues: "1"}
	if got, err := p.image("1", other); err != nil || got != nil {
		t.Fatalf("a replaced change's row was read for another: %v, %v", got, err)
	}
	if !p.deletes("1", other) {
		t.Fatal("a change with no row reads as one that leaves a row")
	}
	del := &query.ResultRow{EventType: event.EventDelete, PKValues: "1", RowAfter: maps.Clone(img)}
	p.pack("1", del, false)
	if _, ok := p.held("1", ev); ok {
		t.Fatal("a DELETE filed after a row put away left that row readable")
	}
	if !p.deletes("1", del) {
		t.Fatal("a DELETE reads as a row")
	}
	// A key with a carried value keeps its image.
	carried := &query.ResultRow{EventType: event.EventUpdate, PKValues: "1", RowAfter: maps.Clone(img)}
	p.pack("1", carried, true)
	if carried.RowAfter == nil {
		t.Fatal("a row with a carried value was put away")
	}
	// nil puts nothing away and reads RowAfter.
	var none *pgPackedImages
	keep := &query.ResultRow{EventType: event.EventUpdate, PKValues: "1", RowAfter: maps.Clone(img)}
	none.pack("1", keep, false)
	if got, err := none.image("1", keep); err != nil || !reflect.DeepEqual(got, img) {
		t.Fatalf("nil set: %v, %v", got, err)
	}
	none.reset()
	none.forget("1", keep)
	if none.bytes("1", keep) != 0 {
		t.Fatal("nil set counts bytes")
	}
}

// A row put away that does not read back fails every reader, loudly: the
// pair, the merge's scan and its leftovers, and the move to disk. None of
// them takes it for a deleted row.
func TestPGPackedImages_aRowThatDoesNotReadIsAnError_3447(t *testing.T) {
	broken := func() (*pgPackedImages, map[string]*query.ResultRow) {
		p, ev := pgPackedChange(t, event.EventInsert, map[string]any{"id": "1", "a": "x"})
		r := p.rows["1"]
		r.row = r.row[:len(r.row)-1]
		p.rows["1"] = r
		return p, map[string]*query.ResultRow{"1": ev}
	}
	p, changes := broken()
	pair := pgPairChangesInMemory(changes, []string{"id", "a"}, p)
	if pair.del[0] {
		t.Fatal("the pair takes a row it cannot read for a deleted one")
	}
	if err := pair.each(func(pgdelta.Change) error { return nil }); err == nil || !errors.Is(err, errPGRowUnreadable) || !strings.Contains(err.Error(), "does not read back") {
		t.Fatalf("pair: %v", err)
	}

	p, changes = broken()
	emitted := 0
	var stats mergeStats
	err := emitLeftoverChanges(mergeCore{Schema: "mydb", Table: "orders", Packed: p}, changes, func(map[string]any) error {
		emitted++
		return nil
	}, &stats)
	if err == nil || !strings.Contains(err.Error(), "does not read back") || emitted != 0 {
		t.Fatalf("merge leftovers: %v, %d rows emitted", err, emitted)
	}

	p, changes = broken()
	s, err := newChangeSpill(0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.remove() })
	if err := s.drainTxn(changes, nil, p); err == nil || !strings.Contains(err.Error(), "does not read back") {
		t.Fatalf("drain: %v", err)
	}
}

// A MySQL or MariaDB fold never puts a row away, whatever its configuration
// holds, and leaves every change with its image; a tail keeps its own.
func TestPGPacked_onlyAPostgreSQLFold_3447(t *testing.T) {
	cols := []string{"id", "status"}
	if res := newFoldResult(foldConfig{Schema: "mydb", Table: "orders", PGColumns: cols}); res.pgPacked != nil {
		t.Fatal("a MySQL fold given columns puts rows away")
	}
	if res := newFoldResult(foldConfig{Schema: "mydb", Table: "orders", PG: true}); res.pgPacked != nil {
		t.Fatal("a PostgreSQL fold with no columns puts rows away")
	}
	if res := newFoldResult(foldConfig{Schema: "mydb", Table: "orders", PG: true, PGColumns: cols}); res.pgPacked == nil {
		t.Fatal("a PostgreSQL fold given its columns puts nothing away")
	}
	// Even a fold result that holds a set: a MySQL page is folded as ever.
	page := pgStoredPage(0, 20, 0x1000)
	want := &foldResult{Changes: map[string]*query.ResultRow{}}
	if err := foldPage(page, "mydb", "orders", pkColsIntID(), nil, foldOptions{}, want); err != nil {
		t.Fatal(err)
	}
	got := &foldResult{Changes: map[string]*query.ResultRow{}, pgPacked: newPGPackedImages("mydb", "orders", []string{"id", "status"})}
	if err := foldPage(page, "mydb", "orders", pkColsIntID(), nil, foldOptions{}, got); err != nil {
		t.Fatal(err)
	}
	if len(got.pgPacked.rows) != 0 {
		t.Fatalf("a MySQL fold put %d rows away", len(got.pgPacked.rows))
	}
	got.pgPacked = nil
	if !reflect.DeepEqual(got, want) {
		t.Fatal("a MySQL fold holding a set of rows folded differently")
	}
	for k, ev := range got.Changes {
		if ev.RowAfter == nil {
			t.Fatalf("key %s lost its image", k)
		}
	}
	tail := newPGTestTail(t)
	if err := tail.Apply(pgStoredPage(0, 5, 0x1000)); err != nil {
		t.Fatal(err)
	}
	if tail.fold.pgPacked != nil {
		t.Fatal("a tail's fold puts rows away beside its own")
	}
}

func newPGTestTail(t *testing.T) *PGTail {
	t.Helper()
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail, err := NewPGTail("mydb", "orders", md, pgTailCols, pkColsIntID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return tail
}

// The #602 check reads a row put away as the columns it holds: a column of
// the table's shape the file does not have is reported as for an image.
func TestPostBaselineColumnsOf_readsARowPutAway_3447(t *testing.T) {
	img := map[string]any{"id": "1", "a": "x"}
	p, ev := pgPackedChange(t, event.EventUpdate, maps.Clone(img))
	changes := map[string]*query.ResultRow{"1": ev}
	want := postBaselineColumns(map[string]*query.ResultRow{"1": {EventType: event.EventUpdate, PKValues: "1", RowAfter: img}}, []string{"id"})
	if got := postBaselineColumnsOf(changes, []string{"id"}, p); !reflect.DeepEqual(got, want) || len(got) != 1 || got[0] != "a" {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := postBaselineColumnsOf(changes, []string{"id", "a"}, p); len(got) != 0 {
		t.Fatalf("a row holding the file's columns reported %v", got)
	}
}

// allocBytes is never below what the runtime gives an allocation: the sizes
// where a step between two size classes is widest, and a sweep measured on
// the heap.
func TestAllocBytes_notBelowTheSizeClass_3447(t *testing.T) {
	for n, class := range map[int]int64{1: 8, 17: 24, 33: 48, 49: 64, 1025: 1152, 6913: 8192, 24577: 27264, 28673: 32768, 32769: 40960} {
		if got := allocBytes(n); got < class {
			t.Errorf("allocBytes(%d) = %d, below its size class %d", n, got, class)
		}
	}
	const k = 64
	held := make([][]byte, k)
	var before, after runtime.MemStats
	for n := 1; n <= 40000; n += 37 {
		real := int64(-1)
		for range 3 {
			runtime.ReadMemStats(&before)
			for i := range held {
				held[i] = make([]byte, n)
			}
			runtime.ReadMemStats(&after)
			per := int64(after.TotalAlloc-before.TotalAlloc) / k
			if real < 0 || per < real {
				real = per
			}
		}
		if got := allocBytes(n); got < real {
			t.Errorf("allocBytes(%d) = %d, the heap gave it %d", n, got, real)
		}
	}
	runtime.KeepAlive(held)
}

// A PostgreSQL merge refuses a change that leaves a row and has none, where
// a MySQL merge logs it and goes on as it always did: the change the fold put
// away and the merge was not handed (mergeInput.Packed missing) would
// otherwise drop an updated row and still succeed.
func TestMerge_aRowlessChangeRefusesOnlyPostgreSQL_3447(t *testing.T) {
	changes := func() map[string]*query.ResultRow {
		return map[string]*query.ResultRow{"1": {EventType: event.EventUpdate, PKValues: "1", EventID: 7}}
	}
	var stats mergeStats
	emit := func(map[string]any) error { return nil }
	if err := emitLeftoverChanges(mergeCore{Schema: "s", Table: "t"}, changes(), emit, &stats); err != nil {
		t.Fatalf("MySQL merge: %v", err)
	}
	for name, in := range map[string]mergeCore{
		"a PostgreSQL writer":          {Schema: "s", Table: "t", RefuseRowless: true},
		"a merge handed rows put away": {Schema: "s", Table: "t", Packed: newPGPackedImages("s", "t", []string{"id"})},
	} {
		if err := emitLeftoverChanges(in, changes(), emit, &stats); err == nil || !strings.Contains(err.Error(), `key "1"`) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// The fold's own guards over the rows it holds as bytes refuse as an
// internal error, and say a new snapshot does not cure it: a key that waits
// for a value and was put away, in pgCarry and in pgFillFromBase (before any
// file is read).
func TestPGPacked_internalGuardsSayInternal_3447(t *testing.T) {
	held := func() *foldResult {
		res := &foldResult{Changes: map[string]*query.ResultRow{}, pgPacked: newPGPackedImages("mydb", "orders", []string{"id", "status", "note"})}
		cur := ins3(1, 0x720, "s", "big")
		kept := &cur
		res.pgPacked.pack("1", kept, false)
		res.Changes["1"] = kept
		res.pgSrc = map[string]map[string]pgColSrc{"1": {"note": {LSN: 0x700, ID: 1, Have: true}}}
		return res
	}
	check := func(name string, err error) {
		t.Helper()
		if err == nil || !errors.Is(err, errPGFoldInternal) || !strings.HasPrefix(err.Error(), "internal: ") {
			t.Errorf("%s: %v", name, err)
		}
	}
	nearer := upd3(2, 0x710, "s", "new")
	_, err := held().pgCarry(&nearer, nil)
	check("pgCarry", err)
	_, err = held().pgFillFromBase(context.Background(), "/nonexistent/t.parquet", pkColsIntID(), duckdbutil.Tuning{}, 0)
	check("pgFillFromBase", err)
}
