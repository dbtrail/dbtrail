package icebergexport

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// #3607: iceberg-go (since v0.7.0) splits a Parquet data file larger than
// read.split.target-size into several byte-range scan tasks. The compaction
// counted those tasks against the manifests' data files and refused every
// run on a large table, so its delete files piled up for good.

// fakeFile is a data or delete file the planner could have named.
func fakeFile(t *testing.T, content iceberg.ManifestEntryContent, path string, size int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, content, path, iceberg.ParquetFile, nil, nil, nil, 10, size)
	if err != nil {
		t.Fatal(err)
	}
	return b.Build()
}

func TestWholeFileTasks(t *testing.T) {
	a := fakeFile(t, iceberg.EntryContentData, "s3://w/data/a.parquet", 100)
	b := fakeFile(t, iceberg.EntryContentData, "s3://w/data/b.parquet", 300)
	eq1 := fakeFile(t, iceberg.EntryContentEqDeletes, "s3://w/data/eq1.parquet", 10)
	eq2 := fakeFile(t, iceberg.EntryContentEqDeletes, "s3://w/data/eq2.parquet", 10)
	pos := fakeFile(t, iceberg.EntryContentPosDeletes, "s3://w/data/pos.parquet", 10)
	whole := func(f iceberg.DataFile) table.FileScanTask {
		return table.FileScanTask{File: f, Start: 0, Length: f.FileSizeBytes()}
	}
	split := func(f iceberg.DataFile, start, length int64, eq, posd []iceberg.DataFile) table.FileScanTask {
		return table.FileScanTask{File: f, Start: start, Length: length, EqualityDeleteFiles: eq, DeleteFiles: posd}
	}
	type want struct {
		path   string
		eq     int
		posDel int
	}
	for _, tc := range []struct {
		name    string
		tasks   []table.FileScanTask
		want    []want
		wantErr string
	}{
		{name: "no tasks", tasks: nil, want: nil},
		{name: "one whole file", tasks: []table.FileScanTask{whole(a)}, want: []want{{path: a.FilePath()}}},
		{name: "one file split in three keeps its deletes", tasks: []table.FileScanTask{
			split(b, 0, 100, []iceberg.DataFile{eq1}, []iceberg.DataFile{pos}),
			split(b, 100, 100, []iceberg.DataFile{eq1}, []iceberg.DataFile{pos}),
			split(b, 200, 100, []iceberg.DataFile{eq1}, []iceberg.DataFile{pos}),
		}, want: []want{{path: b.FilePath(), eq: 1, posDel: 1}}},
		{name: "a whole file and a split one keep the plan's order", tasks: []table.FileScanTask{
			whole(a), split(b, 0, 150, nil, nil), split(b, 150, 150, nil, nil),
		}, want: []want{{path: a.FilePath()}, {path: b.FilePath()}}},
		{name: "splits of one file are not adjacent", tasks: []table.FileScanTask{
			split(b, 0, 150, nil, nil), whole(a), split(b, 150, 150, nil, nil),
		}, want: []want{{path: b.FilePath()}, {path: a.FilePath()}}},
		{name: "same delete files in another order", tasks: []table.FileScanTask{
			split(b, 0, 150, []iceberg.DataFile{eq1, eq2}, nil), split(b, 150, 150, []iceberg.DataFile{eq2, eq1}, nil),
		}, want: []want{{path: b.FilePath(), eq: 2}}},
		{name: "splits naming different equality deletes", tasks: []table.FileScanTask{
			split(b, 0, 150, []iceberg.DataFile{eq1}, nil), split(b, 150, 150, []iceberg.DataFile{eq2}, nil),
		}, wantErr: "splits data file s3://w/data/b.parquet into tasks with different delete files"},
		{name: "one split without the position delete", tasks: []table.FileScanTask{
			split(b, 0, 150, nil, []iceberg.DataFile{pos}), split(b, 150, 150, nil, nil),
		}, wantErr: "different delete files"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := wholeFileTasks(tc.tasks)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want one containing %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d tasks, want %d", len(got), len(tc.want))
			}
			for i, w := range tc.want {
				g := got[i]
				if g.File.FilePath() != w.path || g.Start != 0 || g.Length != g.File.FileSizeBytes() {
					t.Fatalf("task %d = %s [%d, +%d), want %s as a whole file", i, g.File.FilePath(), g.Start, g.Length, w.path)
				}
				if len(g.EqualityDeleteFiles) != w.eq || len(g.DeleteFiles) != w.posDel {
					t.Fatalf("task %d carries %d equality and %d position delete files, want %d and %d",
						i, len(g.EqualityDeleteFiles), len(g.DeleteFiles), w.eq, w.posDel)
				}
			}
		})
	}
}

// sameDataFiles stays strict: it is the check that every data file is
// rewritten, which is what makes dropping every delete file safe.
func TestSameDataFiles(t *testing.T) {
	a := fakeFile(t, iceberg.EntryContentData, "s3://w/data/a.parquet", 100)
	b := fakeFile(t, iceberg.EntryContentData, "s3://w/data/b.parquet", 300)
	c := fakeFile(t, iceberg.EntryContentData, "s3://w/data/c.parquet", 100)
	task := func(f iceberg.DataFile) table.FileScanTask { return table.FileScanTask{File: f, Length: f.FileSizeBytes()} }
	for _, tc := range []struct {
		name  string
		tasks []table.FileScanTask
		data  []iceberg.DataFile
		ok    bool
	}{
		{"same files", []table.FileScanTask{task(a), task(b)}, []iceberg.DataFile{b, a}, true},
		{"empty", nil, nil, true},
		{"plan misses a file", []table.FileScanTask{task(a)}, []iceberg.DataFile{a, b}, false},
		{"plan has an extra file", []table.FileScanTask{task(a), task(b), task(c)}, []iceberg.DataFile{a, b}, false},
		{"plan names another file", []table.FileScanTask{task(a), task(c)}, []iceberg.DataFile{a, b}, false},
		{"a file named twice", []table.FileScanTask{task(a), task(b), task(b)}, []iceberg.DataFile{a, b}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := sameDataFiles(tc.tasks, tc.data)
			if (err == nil) != tc.ok {
				t.Fatalf("err = %v, want ok=%v", err, tc.ok)
			}
		})
	}
}

// splitTable is newTestTable with tiny row groups and a tiny split target, so
// that the planner splits every data file into one task per row group.
func splitTable(t *testing.T) (catalog.Catalog, *table.Table, []column) {
	t.Helper()
	ctx := context.Background()
	cat, release, err := openWarehouse(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	if err := ensureNamespace(ctx, cat, "shop"); err != nil {
		t.Fatal(err)
	}
	cols, err := buildColumns(ordersCols, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	props := tableProperties()
	props[table.ParquetRowGroupLimitKey] = "4"
	props[table.ReadSplitTargetSizeKey] = "1"
	tbl, err := cat.CreateTable(ctx, catalog.ToIdentifier("shop", "orders"), icebergSchema(cols), catalog.WithProperties(props))
	if err != nil {
		t.Fatal(err)
	}
	return cat, tbl, cols
}

// fullRows reads the table with iceberg-go and returns "id=status/amount",
// sorted, one entry per row read: a row read twice shows up twice.
func fullRows(t *testing.T, tbl *table.Table) []string {
	t.Helper()
	at, err := tbl.Scan().ToArrowTable(context.Background())
	if err != nil {
		t.Fatalf("iceberg-go scan: %v", err)
	}
	defer at.Release()
	var out []string
	tr := array.NewTableReader(at, 1024)
	defer tr.Release()
	for tr.Next() {
		rec := tr.RecordBatch()
		idx := map[string]int{}
		for i, f := range rec.Schema().Fields() {
			idx[f.Name] = i
		}
		for i := 0; i < int(rec.NumRows()); i++ {
			out = append(out, rec.Column(idx["id"]).ValueStr(i)+"="+rec.Column(idx["status"]).ValueStr(i)+"/"+rec.Column(idx["amount"]).ValueStr(i))
		}
	}
	sort.Strings(out)
	return out
}

func TestCompact_fileSplitIntoSeveralScanTasks(t *testing.T) {
	ctx := context.Background()
	cat, tbl, cols := splitTable(t)
	amount := func(id int64) string { return fmt.Sprintf("%d.00", id) }

	// One data file of 40 rows: 10 row groups of 4 rows.
	evs := make([]eventRow, 0, 40)
	for id := int64(1); id <= 40; id++ {
		evs = append(evs, eventRow{id: id, status: "new"})
	}
	tbl = commit(t, tbl, cols, foldOps(t, ordersPK, insertEvents(evs, amount)...),
		cursor{File: "binlog.000001", Pos: 100, At: t0})

	// A delta: equality deletes for rows in the first, a middle and the last
	// row group, and a new row.
	tbl = commit(t, tbl, cols, foldOps(t, ordersPK,
		ev(41, event.EventUpdate, "2", orderRow(2, "new", amount(2), "2026-08-28 12:00:00"), orderRow(2, "paid", "2.50", "2026-08-28 13:00:00")),
		ev(42, event.EventUpdate, "21", orderRow(21, "new", amount(21), "2026-08-28 12:00:00"), orderRow(21, "paid", "21.50", "2026-08-28 13:00:00")),
		ev(43, event.EventDelete, "33", orderRow(33, "new", amount(33), "2026-08-28 12:00:00"), nil),
		ev(44, event.EventDelete, "40", orderRow(40, "new", amount(40), "2026-08-28 12:00:00"), nil),
		ev(45, event.EventInsert, "41", nil, orderRow(41, "new", amount(41), "2026-08-28 13:00:00")),
	), cursor{File: "binlog.000001", Pos: 200, At: t0.Add(time.Hour)})

	// A position delete, the kind another engine's DELETE writes on this
	// merge-on-read table. Its positions count from the start of the whole
	// file, and the rows it names sit in row groups 7 and 10, far from the
	// first split.
	raw := cat.(guardedCatalog).Catalog
	rt, err := raw.LoadTable(ctx, catalog.ToIdentifier("shop", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	tx := rt.NewTransaction()
	del := iceberg.NewOr(iceberg.EqualTo(iceberg.Reference("id"), int64(26)), iceberg.EqualTo(iceberg.Reference("id"), int64(38)))
	if err := tx.Delete(ctx, del, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tbl = reload(t, cat)

	// The expected rows, kept by hand. Arrow prints a decimal without its
	// trailing zeros (10.00 reads back as "10").
	var want []string
	for id := int64(1); id <= 41; id++ {
		switch id {
		case 2:
			want = append(want, "2=paid/2.5")
		case 21:
			want = append(want, "21=paid/21.5")
		case 26, 33, 38, 40:
		default:
			want = append(want, fmt.Sprintf("%d=new/%d", id, id))
		}
	}
	sort.Strings(want)
	equalRows(t, "before compaction", fullRows(t, tbl), want)

	// Preconditions: without them this test proves nothing.
	data, deletes, err := liveFiles(ctx, tbl)
	if err != nil {
		t.Fatal(err)
	}
	var posDeletes int
	for _, d := range deletes {
		if d.ContentType() == iceberg.EntryContentPosDeletes {
			posDeletes++
		}
	}
	if posDeletes == 0 {
		t.Fatalf("no position delete file among %d delete files; the test needs one", len(deletes))
	}
	var bigOffsets int
	for _, d := range data {
		if len(d.SplitOffsets()) > bigOffsets {
			bigOffsets = len(d.SplitOffsets())
		}
	}
	if bigOffsets < 2 {
		t.Fatalf("no data file has two or more split offsets (max %d); the planner cannot split", bigOffsets)
	}
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) <= len(data) {
		t.Fatalf("the plan has %d tasks for %d data files; it must split a file for this test to mean anything", len(tasks), len(data))
	}

	got, c := compactTable(ctx, tbl, 1, nil)
	if c == nil || c.Err != nil {
		t.Fatalf("compaction = %+v, want one that committed", c)
	}
	if c.DataFilesBefore != len(data) || c.DeleteFilesBefore != len(deletes) || c.Rows != int64(len(want)) {
		t.Fatalf("compaction = %+v, want %d data and %d delete files into %d rows", c, len(data), len(deletes), len(want))
	}
	for _, tb := range []*table.Table{got, reload(t, cat)} {
		equalRows(t, "after compaction", fullRows(t, tb), want)
		if _, del := fileCounts(t, tb); del != 0 {
			t.Fatalf("delete files after = %d, want 0", del)
		}
		if v := tb.CurrentSnapshot().Summary.Properties["total-records"]; v != fmt.Sprint(len(want)) {
			t.Fatalf("summary total-records = %q, want %d", v, len(want))
		}
	}
	var wantIDs []string
	for _, w := range want {
		id, rest, _ := strings.Cut(w, "=")
		st, _, _ := strings.Cut(rest, "/")
		wantIDs = append(wantIDs, id+"="+st)
	}
	sort.Strings(wantIDs)
	ddb := openDuckDBIceberg(t)
	equalRows(t, "duckdb after compaction", duckRows(t, ddb, got.Location()), wantIDs)
}

type eventRow struct {
	id     int64
	status string
}

// insertEvents turns rows into insert events, one per row, ids as event ids.
func insertEvents(rows []eventRow, amount func(int64) string) []query.ResultRow {
	out := make([]query.ResultRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, ev(uint64(r.id), event.EventInsert, fmt.Sprint(r.id), nil, orderRow(r.id, r.status, amount(r.id), "2026-08-28 12:00:00")))
	}
	return out
}
