package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

const keptCreate3935 = "CREATE TABLE `orders` (\n  `id` int NOT NULL,\n  `v` varchar(20) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB"

func deleteEvent3935(id uint64, sec int, pk int, v string) query.ResultRow {
	return query.ResultRow{
		EventID: id, BinlogFile: "binlog.000001", StartPos: id * 100, EndPos: id*100 + 50,
		EventTimestamp: foldBase.Add(time.Duration(sec) * time.Second),
		SchemaName:     "mydb", TableName: "orders", PKValues: fmt.Sprint(pk),
		EventType: event.EventDelete,
		RowBefore: map[string]any{"id": float64(pk), "v": v},
	}
}

// stage3935 folds pages of one snapshot's window with a sink, as
// ReconstructTable does, and closes the staged file.
func stage3935(t *testing.T, root, snapshot string, page []query.ResultRow) int64 {
	t.Helper()
	sink := newKeptSink(baseline.KeptStagingDir(root, snapshot), "mydb", "orders", keptCreate3935,
		[]metadata.ColumnMeta{{Name: "id"}})
	res := &foldResult{Changes: map[string]*query.ResultRow{}}
	if err := foldPage(page, "mydb", "orders", pkColsIntID(), nil, foldOptions{deleted: sink.add}, res); err != nil {
		t.Fatalf("foldPage: %v", err)
	}
	if err := sink.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return sink.rows
}

type keptRow3935 struct {
	id        int
	v         string
	deletedAt int64
}

func readKept3935(t *testing.T, root string) []keptRow3935 {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(fmt.Sprintf(
		`SELECT id, v, %s FROM read_parquet('%s', union_by_name = true) ORDER BY id, %s`,
		baseline.KeptDeletedAtColumn, baseline.KeptGlob(root, "mydb", "orders"), baseline.KeptDeletedAtColumn))
	if err != nil {
		t.Fatalf("read the kept rows: %v", err)
	}
	defer rows.Close()
	var out []keptRow3935
	for rows.Next() {
		var r keptRow3935
		if err := rows.Scan(&r.id, &r.v, &r.deletedAt); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

// The fold hands every DELETE to the sink with its before-image, and only
// DELETEs: an UPDATE is not a row that went away.
func TestKeptRows_theFoldKeepsEachDeletedRow_3935(t *testing.T) {
	root := t.TempDir()
	const snap = "2026-01-01T00-00-00Z"
	upd := orderEvent(1, 0, "binlog.000001", 100, "7", "new")
	n := stage3935(t, root, snap, []query.ResultRow{upd, deleteEvent3935(2, 1, 1, "a"), deleteEvent3935(3, 2, 2, "b")})
	if n != 2 {
		t.Fatalf("staged %d rows, want the 2 deletes", n)
	}
	got, err := CommitKeptRows(context.Background(), root, snap)
	if err != nil || got != 2 {
		t.Fatalf("CommitKeptRows = %d, %v; want 2", got, err)
	}
	rows := readKept3935(t, root)
	want := []keptRow3935{{1, "a", foldBase.Add(time.Second).Unix()}, {2, "b", foldBase.Add(2 * time.Second).Unix()}}
	if len(rows) != 2 || rows[0] != want[0] || rows[1] != want[1] {
		t.Fatalf("kept rows = %+v, want %+v", rows, want)
	}
	pk, err := os.ReadFile(filepath.Join(baseline.KeptTableDir(root, "mydb", "orders"), baseline.KeptPKFileName))
	if err != nil || string(pk) != "id\n" {
		t.Fatalf("key columns file = %q, %v; want id", pk, err)
	}
	if _, err := os.Stat(baseline.KeptStagingDir(root, snap)); !os.IsNotExist(err) {
		t.Fatalf("the staging folder is still there: %v", err)
	}
}

// A window with no DELETE leaves no file and no folder.
func TestKeptRows_aWindowWithNoDeleteLeavesNothing_3935(t *testing.T) {
	root := t.TempDir()
	if n := stage3935(t, root, "2026-01-01T00-00-00Z", []query.ResultRow{orderEvent(1, 0, "binlog.000001", 100, "7", "new")}); n != 0 {
		t.Fatalf("staged %d rows", n)
	}
	if _, err := os.Stat(baseline.KeptRoot(root)); !os.IsNotExist(err) {
		t.Fatalf("a kept rows folder was made: %v", err)
	}
}

// One row per key across runs and inside one: a key deleted, inserted again
// and deleted again keeps only its last image.
func TestKeptRows_oneRowPerKey_3935(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	stage3935(t, root, "2026-01-01T00-00-00Z", []query.ResultRow{
		deleteEvent3935(1, 1, 1, "first"), deleteEvent3935(2, 2, 2, "stays"), deleteEvent3935(3, 3, 3, "only-old"),
	})
	if _, err := CommitKeptRows(ctx, root, "2026-01-01T00-00-00Z"); err != nil {
		t.Fatal(err)
	}
	// Second window: key 1 deleted again (after an insert the sink never
	// sees), and key 4 deleted twice inside the window.
	stage3935(t, root, "2026-01-01T00-05-00Z", []query.ResultRow{
		deleteEvent3935(10, 10, 1, "second"), deleteEvent3935(11, 11, 4, "x"), deleteEvent3935(12, 12, 4, "y"),
	})
	n, err := CommitKeptRows(ctx, root, "2026-01-01T00-05-00Z")
	if err != nil || n != 2 {
		t.Fatalf("second commit = %d, %v; want 2 (keys 1 and 4)", n, err)
	}
	rows := readKept3935(t, root)
	want := []keptRow3935{
		{1, "second", foldBase.Add(10 * time.Second).Unix()},
		{2, "stays", foldBase.Add(2 * time.Second).Unix()},
		{3, "only-old", foldBase.Add(3 * time.Second).Unix()},
		{4, "y", foldBase.Add(12 * time.Second).Unix()},
	}
	if fmt.Sprint(rows) != fmt.Sprint(want) {
		t.Fatalf("kept rows = %+v\nwant        %+v", rows, want)
	}

	// The first file was written again under a new name, which says which
	// file it stands for: nothing goes to the list of removed files.
	dir := baseline.KeptTableDir(root, "mydb", "orders")
	if _, err := os.Stat(filepath.Join(dir, "2026-01-01T00-00-00Z~2026-01-01T00-05-00Z"+baseline.KeptFileSuffix)); err != nil {
		t.Fatalf("the rewritten file: %v", err)
	}
	if removed, err := baseline.ReadKeptRemoved(dir); err != nil || len(removed) != 0 {
		t.Fatalf("removed files = %v, %v", removed, err)
	}

	// Third window deletes every key the first file still holds: that file
	// goes away instead of staying empty.
	stage3935(t, root, "2026-01-01T00-10-00Z", []query.ResultRow{deleteEvent3935(20, 20, 2, "z"), deleteEvent3935(21, 21, 3, "z")})
	if _, err := CommitKeptRows(ctx, root, "2026-01-01T00-10-00Z"); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	if got := fmt.Sprint(names); got != "[2026-01-01T00-05-00Z.kept 2026-01-01T00-10-00Z.kept _pk _removed]" {
		t.Fatalf("files after the third window: %s", got)
	}
	if removed, _ := baseline.ReadKeptRemoved(dir); len(removed) != 1 || !removed["2026-01-01T00-00-00Z~2026-01-01T00-05-00Z"+baseline.KeptFileSuffix] {
		t.Fatalf("removed files = %v, want the file that was left with nothing", removed)
	}
	if got := len(readKept3935(t, root)); got != 4 {
		t.Fatalf("%d kept rows, want 4", got)
	}
}

// What an earlier run staged: committed when its snapshot was published,
// removed when it was not (the next run folds that window again).
func TestKeptRows_sweepOfAnEarlierRunsStaging_3935(t *testing.T) {
	root := t.TempDir()
	const done, failed, running = "2026-01-01T00-00-00Z", "2026-01-01T00-05-00Z", "2026-01-01T00-10-00Z"
	stage3935(t, root, done, []query.ResultRow{deleteEvent3935(1, 1, 1, "a")})
	stage3935(t, root, failed, []query.ResultRow{deleteEvent3935(2, 2, 2, "b")})
	stage3935(t, root, running, []query.ResultRow{deleteEvent3935(3, 3, 3, "c")})
	if err := os.MkdirAll(filepath.Join(root, done), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, done, baseline.SuccessMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sweepKeptStaging(context.Background(), root, running)
	rows := readKept3935(t, root)
	if len(rows) != 1 || rows[0].id != 1 {
		t.Fatalf("kept rows after the sweep = %+v, want only key 1", rows)
	}
	if _, err := os.Stat(baseline.KeptStagingDir(root, failed)); !os.IsNotExist(err) {
		t.Fatalf("the unpublished run's staging is still there: %v", err)
	}
	if _, err := os.Stat(baseline.KeptStagingDir(root, running)); err != nil {
		t.Fatalf("the running run's staging was touched: %v", err)
	}
}

// A sink that is discarded leaves nothing behind.
func TestKeptRows_discard_3935(t *testing.T) {
	root := t.TempDir()
	sink := newKeptSink(baseline.KeptStagingDir(root, "s"), "mydb", "orders", keptCreate3935, []metadata.ColumnMeta{{Name: "id"}})
	ev := deleteEvent3935(1, 1, 1, "a")
	if err := sink.add(&ev); err != nil {
		t.Fatal(err)
	}
	if ev.RowBefore[baseline.KeptPKColumn] != nil {
		t.Fatal("add changed the event's own before-image")
	}
	sink.discard()
	entries, _ := os.ReadDir(filepath.Join(baseline.KeptStagingDir(root, "s"), "mydb"))
	if len(entries) != 0 {
		t.Fatalf("discard left %v", entries)
	}
}

// Once a table has keptJoinAt small files they become one, with every row
// once, and the file of the run itself is left out. A key deleted again
// later still leaves the joined file.
func TestKeptRows_smallFilesAreJoined_3935(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()
	dir := baseline.KeptTableDir(root, "mydb", "orders")
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snap := func(i int) string { return SnapshotDirName(base.Add(time.Duration(i) * 5 * time.Minute)) }
	for i := 0; i <= keptJoinAt; i++ {
		stage3935(t, root, snap(i), []query.ResultRow{deleteEvent3935(uint64(i+1), i, i, "v")})
		if _, err := CommitKeptRows(ctx, root, snap(i)); err != nil {
			t.Fatal(err)
		}
		names, _ := baseline.KeptFileNames(dir)
		if i < keptJoinAt && len(names) != i+1 {
			t.Fatalf("after %d runs: %v", i+1, names)
		}
	}
	names, err := baseline.KeptFileNames(dir)
	want := []string{snap(0) + "_" + snap(keptJoinAt-1) + ".kept", snap(keptJoinAt) + ".kept"}
	if err != nil || fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("files = %v, %v; want %v", names, err, want)
	}
	rows := readKept3935(t, root)
	if len(rows) != keptJoinAt+1 {
		t.Fatalf("%d rows, want %d", len(rows), keptJoinAt+1)
	}
	for i, r := range rows {
		if r.id != i || r.deletedAt != foldBase.Add(time.Duration(i)*time.Second).Unix() {
			t.Fatalf("row %d = %+v", i, r)
		}
	}
	// Key 3 is in the joined file and is deleted again.
	last := snap(keptJoinAt + 1)
	stage3935(t, root, last, []query.ResultRow{deleteEvent3935(99, 99, 3, "again")})
	if _, err := CommitKeptRows(ctx, root, last); err != nil {
		t.Fatal(err)
	}
	if rows = readKept3935(t, root); len(rows) != keptJoinAt+1 || rows[3].v != "again" {
		t.Fatalf("after key 3 was deleted again: %+v", rows)
	}
	// What a run stopped before it removed the files it had joined leaves:
	// the next commit removes the old one instead of counting it.
	if err := os.WriteFile(filepath.Join(dir, snap(2)+".kept"), []byte("not even read"), 0o644); err != nil {
		t.Fatal(err)
	}
	next := snap(keptJoinAt + 2)
	stage3935(t, root, next, []query.ResultRow{deleteEvent3935(100, 100, 200, "n")})
	if _, err := CommitKeptRows(ctx, root, next); err != nil {
		t.Fatal(err)
	}
	if rows = readKept3935(t, root); len(rows) != keptJoinAt+2 {
		t.Fatalf("%d rows after a half-done join was cleaned up, want %d", len(rows), keptJoinAt+2)
	}
}

// Files with other columns, and files that are not small, are not joined
// across.
func TestKeptRows_joinStopsAtOtherColumnsAndLargeFiles_3935(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	snap := func(i int) string { return SnapshotDirName(base.Add(time.Duration(i) * time.Hour)) }
	for i := range 30 {
		cols := "1 AS id"
		if i >= 10 {
			cols = "1 AS id, 2 AS added"
		}
		if i == 20 {
			cols = "1 AS id, 2 AS added, repeat(md5(i::VARCHAR), 4) AS big"
		}
		n := 1
		if i == 20 {
			n = 5000
		}
		if _, err := db.Exec(fmt.Sprintf(`COPY (SELECT %s, i::VARCHAR AS bintrail_pk, i::BIGINT AS bintrail_deleted_at, i::BIGINT AS bintrail_seq FROM range(%d) r(i)) TO '%s' (FORMAT parquet)`,
			cols, n, filepath.Join(dir, snap(i)+".kept"))); err != nil {
			t.Fatal(err)
		}
	}
	defer func(v int64) { keptJoinSmall = v }(keptJoinSmall)
	keptJoinSmall = 20 << 10
	if err := joinSmallKeptFiles(context.Background(), db, dir, snap(29)); err != nil {
		t.Fatal(err)
	}
	names, _ := baseline.KeptFileNames(dir)
	want := []string{snap(0) + "_" + snap(9) + ".kept", snap(10) + "_" + snap(19) + ".kept", snap(20) + ".kept", snap(21) + "_" + snap(28) + ".kept", snap(29) + ".kept"}
	if fmt.Sprint(names) != fmt.Sprint(want) {
		t.Fatalf("files = %v\nwant    %v", names, want)
	}
}

// The record of what the kept rows cover starts at the snapshot the first
// run folded from, goes on while each run starts where the last one ended,
// and starts again after a window nobody kept.
func TestKeptRows_coverage_3935(t *testing.T) {
	root := t.TempDir()
	at := func(m int) time.Time { return time.Date(2026, 1, 1, 0, m, 0, 0, time.UTC) }
	step := func(source, snapshot int, wantFrom int) {
		t.Helper()
		reports := []*TableReport{{sourceAt: at(0)}, {sourceAt: at(source)}, {}}
		if err := recordKeptCoverage(root, reports, at(snapshot), ""); err != nil {
			t.Fatal(err)
		}
		c, err := baseline.ReadKeptCoverage(root)
		if err != nil || !c.From.Equal(at(wantFrom)) || !c.Through.Equal(at(snapshot)) {
			t.Fatalf("after %d..%d: %+v, %v", source, snapshot, c, err)
		}
	}
	step(5, 10, 5)
	step(10, 15, 5)
	step(20, 25, 5) // 15..20 was read from the history (addBefore)
	// It could not be, for one table: the record starts again there.
	if err := recordKeptCoverage(root, []*TableReport{{sourceAt: at(30), keptLost: true}, {sourceAt: at(30)}}, at(35), ""); err != nil {
		t.Fatal(err)
	}
	step(35, 40, 30)
	// A table still waiting for capture to pass its read leaves the record
	// alone, so the next update reads the history from 40 again.
	if err := recordKeptCoverage(root, []*TableReport{{sourceAt: at(45), keptPending: true}, {sourceAt: at(45)}}, at(50), ""); err != nil {
		t.Fatal(err)
	}
	if got := keptSoFar(root).Through; !got.Equal(at(40)) {
		t.Fatalf("complete through %s, want %s", got, at(40))
	}
	step(50, 55, 30)
}
