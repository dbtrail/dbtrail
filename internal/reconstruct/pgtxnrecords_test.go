package reconstruct

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// txnRecordEdges are single changes with the values that are easy to lose on
// the way through a smaller form.
func txnRecordEdges() map[string]query.ResultRow {
	del := stDel(7, "gone")
	noBefore := stDel(8, "gone")
	noBefore.RowBefore = nil
	number := stIns(9, "x")
	number.RowAfter = map[string]any{"id": "1", "status": 7}
	noLSNOrder := stIns(0, "no event id")
	maxed := pgEv(math.MaxUint64, math.MaxUint64, event.EventUpdate, stRow("a"), stRow("b"))
	toast := stUpd(10, "a", "b")
	toast.RowBefore = map[string]any{"id": "1", "status": map[string]any{event.NotCapturedKey: true}}
	toast.RowAfter = map[string]any{"id": "1", "status": map[string]any{event.UnchangedToastKey: true}}
	return map[string]query.ResultRow{
		"an insert":                           stIns(5, "new"),
		"an update":                           stUpd(6, "a", "b"),
		"a delete":                            del,
		"a delete with no image":              noBefore,
		"a value that is not text":            number,
		"event id zero":                       noLSNOrder,
		"the largest LSN and id":              maxed,
		"a large value not sent":              toast,
		"an empty text":                       stUpd(11, "", ""),
		"a NULL":                              pgEv(12, sameTxnLSN, event.EventUpdate, map[string]any{"id": "1", "status": nil}, map[string]any{"id": "1", "status": ""}),
		"text beyond the basic plane":         stIns(13, "caf\u00e9 \U0001F980 \u0000"),
		"an integer past float64":             pgEv(14, sameTxnLSN, event.EventInsert, nil, map[string]any{"id": "9007199254740993", "status": "18446744073709551615"}),
		"a key with a bar and a backslash":    pgEv(15, sameTxnLSN, event.EventInsert, nil, map[string]any{"id": `a|b\c`, "status": "x"}),
		"an update that changed nothing":      stUpd(16, "same", "same"),
		"an image with no column":             pgEv(17, sameTxnLSN, event.EventInsert, nil, map[string]any{}),
		"a row image as large as a TOAST one": stIns(18, strings.Repeat("x", 100_000)),
	}
}

// Every single change comes back as it was put, in short form, and the short
// form is small enough to sit in its map slot.
func TestPGTxnRecords_aSingleChangeIsHeldShortAndWhole(t *testing.T) {
	if n := reflect.TypeFor[pgKeyTxnOne]().Size(); n > 128 {
		t.Errorf("the short form is %d bytes: a Go map keeps a value past 128 outside its slot", n)
	}
	for name, ev := range txnRecordEdges() {
		rec, ok := pgKeyTxnOf(&ev, false, "", "")
		if !ok {
			t.Fatalf("%s: no record", name)
		}
		var r pgTxnRecords
		r.set(ev.PKValues, rec)
		if got := r.get(ev.PKValues); got != rec {
			t.Errorf("%s:\n got %+v\nwant %+v", name, got, rec)
		}
		if len(r.one) != 1 || len(r.more) != 0 || r.len() != 1 {
			t.Errorf("%s: held as %d short and %d long records", name, len(r.one), len(r.more))
		}
	}
}

// Every field of a record that the short form does not hold keeps it in long
// form: each is set alone, by reflection, so a field added to pgKeyTxn later
// is covered too.
func TestPGTxnRecords_noFieldIsDropped(t *testing.T) {
	ev := stUpd(6, "a", "b")
	base, _ := pgKeyTxnOf(&ev, false, "", "")
	var set func(path string, v reflect.Value, put func())
	checked := 0
	set = func(path string, v reflect.Value, put func()) {
		switch v.Kind() {
		case reflect.Struct:
			for i := range v.NumField() {
				set(path+"."+v.Type().Field(i).Name, v.Field(i), put)
			}
			return
		case reflect.Uint64, reflect.Uint32, reflect.Uint8:
			old := v.Uint()
			v.SetUint(old + 3)
			put()
			v.SetUint(old)
		case reflect.Bool:
			v.SetBool(!v.Bool())
			put()
			v.SetBool(!v.Bool())
		case reflect.String:
			v.SetString("set")
			put()
			v.SetString("")
		default:
			t.Fatalf("%s: a field of kind %s: say here how to set it", path, v.Kind())
		}
		checked++
	}
	mut := base
	set("", reflect.ValueOf(&mut).Elem(), func() {
		var r pgTxnRecords
		r.set("k", mut)
		if got := r.get("k"); got != mut {
			t.Errorf("got %+v\nwant %+v", got, mut)
		}
	})
	if checked < 20 {
		t.Fatalf("only %d fields were set", checked)
	}
}

// A key is in one form at a time, whichever way its record goes.
func TestPGTxnRecords_oneFormAtATime(t *testing.T) {
	ins, upd := stIns(1, "a"), stUpd(2, "a", "b")
	one, _ := pgKeyTxnOf(&ins, false, "", "")
	next, _ := pgKeyTxnOf(&upd, false, "", "")
	two := one.with(next)
	var r pgTxnRecords
	for _, rec := range []pgKeyTxn{one, two, one, two} {
		r.set("k", rec)
		if got := r.get("k"); got != rec || r.len() != 1 {
			t.Fatalf("get = %+v (%d records), want %+v", got, r.len(), rec)
		}
	}
	r.delete("k")
	if r.len() != 0 || r.get("k") != (pgKeyTxn{}) {
		t.Errorf("after delete: %d records, %+v", r.len(), r.get("k"))
	}
	r.set("k", one)
	r.delete("k")
	if r.len() != 0 {
		t.Errorf("after delete of a short record: %d records", r.len())
	}
	var none *pgTxnRecords
	none.delete("k")
	if none.len() != 0 || none.get("k") != (pgKeyTxn{}) || none.openRepeats() != nil {
		t.Error("a nil set of records does not read as holding none")
	}
}

// Against the plain map the fold used before: the same events, in any order
// and of any transaction, give the same record at every step, the same
// refusals, and the same keys with a repeat open.
func TestPGTxnRecords_sameAsAPlainMap(t *testing.T) {
	const seeds = 400
	refused, repeats, long := 0, 0, 0
	for seed := range uint64(seeds) {
		rnd := rand.New(rand.NewPCG(seed, 3445))
		plain := map[string]pgKeyTxn{}
		var recs pgTxnRecords
		keys := []string{"1", "2", `a|b\c`, "", "\u00e9"}
		vals := []string{"a", "b", ""}
		row := func(k string) map[string]any {
			return map[string]any{"id": k, "status": vals[rnd.IntN(len(vals))]}
		}
		for id := uint64(1); id <= 60; id++ {
			k := keys[rnd.IntN(len(keys))]
			lsn := uint64(0x100 + rnd.IntN(4)*0x10)
			evID := id
			if rnd.IntN(10) == 0 {
				evID = uint64(rnd.IntN(int(id) + 1)) // out of order, or again
			}
			typ := []event.EventType{event.EventInsert, event.EventUpdate, event.EventDelete}[rnd.IntN(3)]
			var before, after map[string]any
			if typ != event.EventInsert && rnd.IntN(12) != 0 {
				before = row(k)
			}
			if typ != event.EventDelete {
				after = row(k)
			}
			ev := pgEv(evID, lsn, typ, before, after)
			ev.PKValues = k
			rec, ok := pgKeyTxnOf(&ev, rnd.IntN(8) == 0, "1", "2")
			if !ok {
				t.Fatal("no record")
			}
			if rnd.IntN(25) == 0 { // as a tail's prune does
				delete(plain, k)
				recs.delete(k)
			}
			want := plain[k].with(rec)
			plain[k] = want
			recs.set(k, recs.get(k).with(rec))
			if got := recs.get(k); got != want || got.ambiguous() != want.ambiguous() {
				t.Fatalf("seed %d, event %d of key %q:\n got %+v\nwant %+v", seed, id, k, got, want)
			}
			if want.ambiguous() {
				refused++
				delete(plain, k)
				recs.delete(k)
			}
			var open []string
			for _, k := range slices.Sorted(maps.Keys(plain)) {
				if plain[k].RefLen > 0 {
					open = append(open, k)
				}
			}
			repeats += len(open)
			if got := recs.openRepeats(); !slices.Equal(got, open) || recs.len() != len(plain) {
				t.Fatalf("seed %d, event %d: open repeats %q of %d records, want %q of %d", seed, id, got, recs.len(), open, len(plain))
			}
			long += len(recs.more)
		}
	}
	// The comparison says nothing of a case it never met.
	if refused < 100 || repeats < 20 || long < 100 {
		t.Fatalf("met %d refusals, %d open repeats and %d long records: too few", refused, repeats, long)
	}
}

// A transaction that changed a key once, then again on a later page: the
// short record is read back and linked to as the long one was, in memory and
// through disk, and a change that does not follow from it is refused.
func TestPGTxnRecords_linkedAcrossPagesAndDisk(t *testing.T) {
	ok := [][]query.ResultRow{{stIns(1, "a")}, {stUpd(2, "a", "b")}, {stUpd(3, "b", "c")}}
	bad := [][]query.ResultRow{{stIns(1, "a")}, {stUpd(2, "a", "b")}, {stUpd(3, "a", "c")}}
	for _, spill := range []bool{false, true} {
		m, err := stFold(t, ok, spill)
		if err != nil || m["1"] == nil || m["1"].RowAfter["status"] != "c" {
			t.Errorf("spill %v: %v, %v", spill, m, err)
		}
		_, err = stFold(t, bad, spill)
		stRefused(t, err, "starts from a row that is not the row the change before it left")
	}
}

// A tail does not write a key whose transaction was delivered a second time
// and is not whole yet, and does write the others of the same tail.
func TestPGTxnRecords_anOpenRepeatHoldsBackItsOwnKeyOnly(t *testing.T) {
	dir := t.TempDir()
	_, md := writePGTailBase(t, dir, nil)
	tail := newTestPGTail(t, md)
	two := func(id uint64, key, from, to string) query.ResultRow {
		return pgEv(id, 0x700, event.EventUpdate, pgImg(key, from), pgImg(key, to))
	}
	if err := tail.Apply([]query.ResultRow{pgIns(1, 0x600, "8", "whole")}); err != nil {
		t.Fatal(err)
	}
	if _, err := tail.WriteFile(filepath.Join(dir, "1-orders.parquet")); err != nil {
		t.Fatal(err)
	}
	// a to b, b to c, and then a to b again: the second delivery's first half.
	if err := tail.Apply([]query.ResultRow{two(2, "9", "a", "b"), two(3, "9", "b", "c"), two(4, "9", "a", "b")}); err != nil {
		t.Fatal(err)
	}
	if _, err := tail.WriteDelta(filepath.Join(dir, "2-orders.parquet")); !errors.Is(err, ErrPGTailTxnOpen) {
		t.Fatalf("WriteDelta = %v, want ErrPGTailTxnOpen", err)
	}
	if n, err := tail.write(filepath.Join(dir, "3-orders.parquet"), []string{"8"}); err != nil || n != 1 {
		t.Fatalf("write of another key = %d, %v", n, err)
	}
	if err := tail.Apply([]query.ResultRow{two(5, "9", "b", "c")}); err != nil {
		t.Fatal(err)
	}
	if n, err := tail.write(filepath.Join(dir, "4-orders.parquet"), []string{"9"}); err != nil || n != 1 {
		t.Fatalf("write once the delivery is whole = %d, %v", n, err)
	}
}

// heapHeld is the heap fn's result holds, after a collection on both sides.
func heapHeld(fn func() any) int64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	v := fn()
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(v)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}

func txnBenchRecords(n int) ([]string, []pgKeyTxn) {
	keys, recs := make([]string, n), make([]pgKeyTxn, n)
	for i := range n {
		ev := pgUpd(uint64(i+1), uint64(0x1000+i/10), fmt.Sprint(i), fmt.Sprint(i), "x")
		keys[i] = ev.PKValues
		recs[i], _ = pgKeyTxnOf(&ev, false, "", "")
	}
	return keys, recs
}

// What the records of 200,000 keys changed once each hold, against the plain
// map: under half.
func TestPGTxnRecords_holdsUnderHalf(t *testing.T) {
	keys, recs := txnBenchRecords(200_000)
	plain := heapHeld(func() any {
		m := map[string]pgKeyTxn{}
		for i, k := range keys {
			m[k] = recs[i]
		}
		return m
	})
	short := heapHeld(func() any {
		r := &pgTxnRecords{}
		for i, k := range keys {
			r.set(k, recs[i])
		}
		return r
	})
	runtime.KeepAlive(keys)
	runtime.KeepAlive(recs)
	t.Logf("a key: plain map %d bytes, records %d", plain/200_000, short/200_000)
	if short*2 > plain {
		t.Errorf("the records hold %d bytes, a plain map of them %d: want under half", short, plain)
	}
}

func BenchmarkPGTxnRecords(b *testing.B) {
	keys, recs := txnBenchRecords(100_000)
	b.Run("plain map", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			m := map[string]pgKeyTxn{}
			for i, k := range keys {
				m[k] = m[k].with(recs[i])
			}
		}
	})
	b.Run("records", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			r := &pgTxnRecords{}
			for i, k := range keys {
				r.set(k, r.get(k).with(recs[i]))
			}
		}
	})
}

// Keys with a repeat open come in order, whatever order a map gives them in,
// and only those.
func TestPGTxnRecords_openRepeatsInOrder(t *testing.T) {
	a, b := stUpd(1, "a", "b"), stUpd(2, "b", "c")
	again := stUpd(3, "a", "b")
	first, _ := pgKeyTxnOf(&a, false, "", "")
	second, _ := pgKeyTxnOf(&b, false, "", "")
	third, _ := pgKeyTxnOf(&again, false, "", "")
	open := first.with(second).with(third)
	if open.RefLen == 0 {
		t.Fatalf("not an open repeat: %+v", open)
	}
	var r pgTxnRecords
	for _, k := range []string{"9", "10", "c", "a|b", "", "b"} {
		r.set(k, open)
		r.set("whole"+k, first.with(second))
		r.set("one"+k, first)
	}
	if got, want := r.openRepeats(), []string{"", "10", "9", "a|b", "b", "c"}; !slices.Equal(got, want) {
		t.Errorf("open repeats %q, want %q", got, want)
	}
}

// prunableTail is a tail of n keys committed at 0x1000 and keep more at
// 0x2000. long gives each key a transaction of two changes, whose record has
// the long form.
func prunableTail(t *testing.T, n, keep int, long bool) *PGTail {
	t.Helper()
	_, md := writePGTailBase(t, t.TempDir(), nil)
	tail := newTestPGTail(t, md)
	id := uint64(0)
	var page []query.ResultRow
	put := func(i int, lsn uint64) {
		k := fmt.Sprint(i)
		id++
		page = append(page, pgIns(id, lsn, k, "a"))
		if long {
			id++
			page = append(page, pgEv(id, lsn, event.EventUpdate, pgImg(k, "a"), pgImg(k, "b")))
		}
	}
	for i := range n {
		put(i, 0x1000)
	}
	for i := n; i < n+keep; i++ {
		put(i, 0x2000)
	}
	if err := tail.Apply(page); err != nil {
		t.Fatal(err)
	}
	return tail
}

// A write looks at the records of the keys it writes: not at every record
// the tail holds, which may be millions.
func TestPGTxnRecords_aWriteLooksAtItsOwnKeys(t *testing.T) {
	tail := prunableTail(t, 500, 0, true)
	if len(tail.fold.pgTxn.more) != 500 {
		t.Fatalf("%d long records, want 500", len(tail.fold.pgTxn.more))
	}
	var looked []string
	tail.fold.pgTxn.onOpenCheck = func(k string) { looked = append(looked, k) }
	dir := t.TempDir()
	if n, err := tail.write(filepath.Join(dir, "1.parquet"), []string{"7", "3"}); err != nil || n != 2 {
		t.Fatalf("write = %d, %v", n, err)
	}
	slices.Sort(looked)
	if !slices.Equal(looked, []string{"3", "7"}) {
		t.Errorf("writing keys 3 and 7 looked at the records of %d keys: %.10q", len(looked), looked)
	}
	// A key with no record, and one with a short record, have none open.
	short := prunableTail(t, 3, 0, false)
	if short.fold.pgTxn.anyOpenRepeat([]string{"0", "1", "none"}) || tail.fold.pgTxn.anyOpenRepeat([]string{"none", ""}) || tail.fold.pgTxn.anyOpenRepeat(nil) {
		t.Error("a key with no repeat open reads as having one")
	}
	var none *pgTxnRecords
	none.shrink()
	if none.anyOpenRepeat([]string{"1"}) {
		t.Error("a nil set of records has a repeat open")
	}
}

// After a prune that took most keys, the records take what the keys left
// need: in short form and in long.
func TestPGTxnRecords_aPruneGivesTheMemoryBack(t *testing.T) {
	const n, keep = 60_000, 50
	for _, long := range []bool{false, true} {
		var tail *PGTail
		held := heapHeld(func() any {
			tail = prunableTail(t, n, keep, long)
			if got, err := tail.PruneThrough(PGTailPos(0x1800), 0); err != nil || got != n {
				t.Fatalf("PruneThrough = %d, %v", got, err)
			}
			recs := tail.fold.pgTxn
			tail = nil
			return recs
		})
		// 60,000 slots of either map are past 2 MB.
		if held > 1<<20 {
			t.Errorf("long %v: the records of %d keys hold %d bytes after the prune", long, keep, held)
		}
	}
}

// The records left are the ones that were there, and what is folded after
// the prune is linked to them as before; a prune that took few keys copies
// nothing, and several small ones add up.
func TestPGTxnRecords_aPruneMovesNoRecord(t *testing.T) {
	addr := func(m any) uintptr { return reflect.ValueOf(m).Pointer() }
	for _, long := range []bool{false, true} {
		maps := func(tail *PGTail) uintptr {
			if long {
				return addr(tail.fold.pgTxn.more)
			}
			return addr(tail.fold.pgTxn.one)
		}
		few := prunableTail(t, 40, 60, long)
		was := maps(few)
		if n, err := few.PruneThrough(PGTailPos(0x1800), 0); err != nil || n != 40 {
			t.Fatal(n, err)
		}
		if maps(few) != was {
			t.Errorf("long %v: a prune of 40 keys in 100 copied the records", long)
		}
		if len(few.fold.Changes) != 60 || few.fold.pgTxn.len() != 60 {
			t.Fatalf("%d changes, %d records", len(few.fold.Changes), few.fold.pgTxn.len())
		}
		// 20 more: 40 left of a most of 100.
		for k := 40; k < 60; k++ {
			delete(few.fold.Changes, fmt.Sprint(k))
			few.fold.pgTxn.delete(fmt.Sprint(k))
		}
		if n, err := few.PruneThrough(PGTailPos(0x1800), 0); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		if maps(few) == was {
			t.Errorf("long %v: the records of 40 keys stay in a map of 100", long)
		}

		tail := prunableTail(t, 500, 20, long)
		want := map[string]pgKeyTxn{}
		for i := 500; i < 520; i++ {
			want[fmt.Sprint(i)] = tail.fold.pgTxn.get(fmt.Sprint(i))
		}
		if n, err := tail.PruneThrough(PGTailPos(0x1800), 0); err != nil || n != 500 {
			t.Fatal(n, err)
		}
		if tail.fold.pgTxn.len() != 20 || tail.fold.pgTxn.get("3") != (pgKeyTxn{}) {
			t.Fatalf("%d records left, want 20", tail.fold.pgTxn.len())
		}
		for k, w := range want {
			if got := tail.fold.pgTxn.get(k); got != w || w.LSN == 0 {
				t.Fatalf("long %v, key %s: %+v, want %+v", long, k, got, w)
			}
		}
		now := "a"
		if long {
			now = "b"
		}
		if err := tail.Apply([]query.ResultRow{pgEv(9001, 0x2000, event.EventUpdate, pgImg("510", now), pgImg("510", "next"))}); err != nil {
			t.Fatalf("long %v: the next change of a key left: %v", long, err)
		}
		err := tail.Apply([]query.ResultRow{pgEv(9002, 0x2000, event.EventUpdate, pgImg("511", "other"), pgImg("511", "next"))})
		if err == nil || !strings.Contains(err.Error(), "is not the row the change before it left") {
			t.Fatalf("long %v: a change that does not follow from a record left = %v", long, err)
		}
		// Pruned to nothing, and used again.
		empty := prunableTail(t, 30, 0, long)
		if n, err := empty.PruneThrough(PGTailPos(0x1800), 0); err != nil || n != 30 {
			t.Fatal(n, err)
		}
		if err := empty.Apply([]query.ResultRow{pgIns(9003, 0x2100, "1", "again")}); err != nil || empty.fold.pgTxn.len() != 1 {
			t.Fatalf("after a prune of every key: %v, %d records", err, empty.fold.pgTxn.len())
		}
	}
}
