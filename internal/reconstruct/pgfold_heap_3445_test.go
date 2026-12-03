package reconstruct

import (
	"fmt"
	"maps"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// pgStoredPage is n changes as a page of the index gives them: every row
// with strings of its own, its images decoded from JSON, ten changes a
// transaction. first is the first key.
func pgStoredPage(first, n int, lsn uint64) []query.ResultRow {
	own := strings.Clone
	page := make([]query.ResultRow, n)
	for i := range page {
		k := fmt.Sprint(first + i)
		at := lsn + uint64(i/10)
		gtid, conn, commit := lsnText(at), uint32(i), uint64(i)
		page[i] = query.ResultRow{
			EventID: uint64(first + i + 1), BinlogFile: lsnText(at), StartPos: at, EndPos: at, EventTimestamp: foldBase,
			GTID: &gtid, ConnectionID: &conn, CommitTsUS: &commit,
			SchemaName: own("mydb"), TableName: own("orders"), EventType: event.EventUpdate, PKValues: k,
			ChangedColumns: []string{own("status"), own("note")},
			RowBefore:      query.UnmarshalRowImage([]byte(`{"id":"` + k + `","status":"open"}`)),
			RowAfter:       query.UnmarshalRowImage([]byte(`{"id":"` + k + `","status":"paid"}`)),
		}
	}
	return page
}

// A PostgreSQL fold keeps of a change what something reads, and shares the
// text its changes have in common; a MySQL fold keeps what it always did.
// The page is left as it was either way.
func TestFoldPage_retainsWhatIsRead_3445(t *testing.T) {
	for _, pg := range []bool{true, false} {
		page := pgStoredPage(0, 25, 0x1000)
		was := make([]query.ResultRow, len(page))
		copy(was, page)
		res := &foldResult{Changes: map[string]*query.ResultRow{}}
		if err := foldPage(page, "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: pg}, res); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(page, was) {
			t.Fatalf("pg %v: the fold changed the page it was given", pg)
		}
		if len(res.Changes) != len(page) {
			t.Fatalf("pg %v: %d changes, want %d", pg, len(res.Changes), len(page))
		}
		for i := range page {
			want := page[i]
			want.RowBefore = nil
			if pg {
				want.GTID, want.ChangedColumns, want.ConnectionID, want.CommitTsUS = nil, nil, nil, nil
			}
			got := res.Changes[page[i].PKValues]
			if !reflect.DeepEqual(*got, want) {
				t.Errorf("pg %v, key %s:\n got %+v\nwant %+v", pg, page[i].PKValues, *got, want)
			}
			if got == &page[i] {
				t.Errorf("pg %v: the fold holds the page's own row", pg)
			}
			if !pg || i%10 == 0 {
				continue
			}
			prev := res.Changes[page[i-1].PKValues]
			for _, s := range [][2]string{{got.SchemaName, prev.SchemaName}, {got.TableName, prev.TableName}, {got.BinlogFile, prev.BinlogFile}} {
				if unsafe.StringData(s[0]) != unsafe.StringData(s[1]) {
					t.Errorf("key %s: %q is held twice for two changes of one transaction", page[i].PKValues, s[0])
				}
			}
		}
	}
}

// Text that only looks alike is not shared: a name in another case, another
// transaction's LSN, an empty name.
func TestFoldPage_sharesOnlyEqualText_3445(t *testing.T) {
	page := pgStoredPage(0, 4, 0x1000)
	page[1].SchemaName, page[1].TableName = "MyDB", "Orders"
	page[2].SchemaName, page[2].TableName = "", ""
	page[3].StartPos, page[3].BinlogFile = 0x1_0000_1000, lsnText(0x1_0000_1000)
	res := &foldResult{Changes: map[string]*query.ResultRow{}}
	if err := foldPage(page, "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: true}, res); err != nil {
		t.Fatal(err)
	}
	for i := range page {
		got := res.Changes[page[i].PKValues]
		if got.SchemaName != page[i].SchemaName || got.TableName != page[i].TableName || got.BinlogFile != page[i].BinlogFile {
			t.Errorf("row %d holds %q.%q at %q, want %q.%q at %q", i, got.SchemaName, got.TableName, got.BinlogFile,
				page[i].SchemaName, page[i].TableName, page[i].BinlogFile)
		}
	}
}

// pgHeapBytes is the live heap after a collection.
func pgHeapBytes() int64 {
	var m runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// BenchmarkPGFold_held is what a PostgreSQL fold and a fresh-mode tail hold
// for each changed key once the pages are gone (held-B/key), and what folding
// them allocates.
func BenchmarkPGFold_held(b *testing.B) {
	const keys, page = 100_000, 5000
	_, md := writePGTailBaseB(b)
	for name, fold := range map[string]func() any{
		"fold": func() any {
			res := &foldResult{Changes: map[string]*query.ResultRow{}}
			for at := 0; at < keys; at += page {
				if err := foldPage(pgStoredPage(at, page, uint64(0x1000+at)), "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: true}, res); err != nil {
					b.Fatal(err)
				}
			}
			return res
		},
		"tail": func() any {
			tail, err := NewPGTail("mydb", "orders", md, pgTailCols, pkColsIntID(), nil)
			if err != nil {
				b.Fatal(err)
			}
			for at := 0; at < keys; at += page {
				if err := tail.Apply(pgStoredPage(at, page, uint64(0x1000+at))); err != nil {
					b.Fatal(err)
				}
			}
			return tail
		},
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var held int64
			for b.Loop() {
				b.StopTimer()
				before := pgHeapBytes()
				b.StartTimer()
				v := fold()
				b.StopTimer()
				held += pgHeapBytes() - before
				runtime.KeepAlive(v)
				b.StartTimer()
			}
			b.ReportMetric(float64(held)/float64(b.N)/keys, "held-B/key")
		})
	}
}

func writePGTailBaseB(b *testing.B) (string, baseline.DumpMetadata) {
	b.Helper()
	rel, err := pgTailRel.Encode()
	if err != nil {
		b.Fatal(err)
	}
	return "", baseline.DumpMetadata{LSN: 0x500, PGRelation: rel, RenderGUCs: baseline.RenderGUCsPinned}
}

// What a fold keeps of a change does not move what the fold answers: the
// images and the order of every key are the ones the untrimmed changes give,
// over several pages and several changes of one key.
func TestFoldPage_trimMovesNoAnswer_3445(t *testing.T) {
	pages := [][]query.ResultRow{pgStoredPage(0, 30, 0x1000), pgStoredPage(0, 30, 0x2000), pgStoredPage(10, 5, 0x1800)}
	for i := range pages[1] {
		pages[1][i].EventID += 1000
		pages[1][i].RowAfter["status"] = fmt.Sprintf("caf\u00e9 %d 9007199254740993", i)
	}
	for i := range pages[2] { // older than page 1, arriving after it
		pages[2][i].EventID += 500
	}
	want := map[string]map[string]any{}
	for i := range pages[1] {
		want[pages[1][i].PKValues] = maps.Clone(pages[1][i].RowAfter)
	}
	res := &foldResult{Changes: map[string]*query.ResultRow{}}
	for _, p := range pages {
		if err := foldPage(p, "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: true}, res); err != nil {
			t.Fatal(err)
		}
	}
	for k, img := range want {
		if ev := res.Changes[k]; ev == nil || !reflect.DeepEqual(ev.RowAfter, img) {
			t.Errorf("key %s holds %+v, want %v", k, ev, img)
		}
	}
}
