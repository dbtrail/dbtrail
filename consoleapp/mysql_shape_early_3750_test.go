package consoleapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

func addRow(id int64, file string, pos uint64, q string) mysqlDDLRow {
	return mysqlDDLRow{id: id, ddlType: "ALTER TABLE", schema: "shop", query: q, pos: query.BinlogPos{File: file, Pos: pos}}
}

func TestMySQLShapeDue_3750(t *testing.T) {
	const add = "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL"
	cap := func(file string, pos uint64) query.BinlogPos { return query.BinlogPos{File: file, Pos: pos} }
	for _, tc := range []struct {
		name     string
		prev     int64
		rows     []mysqlDDLRow
		captured query.BinlogPos
		wantDue  bool
		wantNext int64
		// newest is the newest indexed event's end; zero means the same as
		// captured (a write after everything, saved).
		newest *query.BinlogPos
	}{
		{"no new statement", 7, nil, cap("binlog.000003", 900), false, 7, nil},
		{"added column, capture past it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 900), true, 8, nil},
		// schema_changes.binlog_pos is the statement's end; capture saves
		// its position at the DDL boundary, so equal means passed.
		{"added column, capture exactly at its end", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 500), true, 8, nil},
		{"added column, capture in a later file", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000004", 4), true, 8, nil},
		{"added column, capture not past it yet", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 400), false, 7, nil},
		// The update's cut is the newest event's end: with no write after the
		// ADD, the fill would refuse and the table be read from the source.
		{"saved past the ADD, but no row change after it yet", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 500), false, 7, ptr(cap("binlog.000003", 450))},
		{"a row change after the ADD, saved position behind it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 600), false, 7, ptr(cap("binlog.000003", 700))},
		{"a row change after the ADD, saved up to it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 700), true, 8, ptr(cap("binlog.000003", 700))},
		{"nothing indexed with a coordinate", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 900), false, 7, ptr(query.BinlogPos{})},
		{"newest event in another binlog sequence", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 900), false, 7, ptr(cap("mysql-bin.000003", 800))},
		{"drop column while no write came after it: passed over all the same", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 500), false, 8, ptr(cap("binlog.000003", 450))},
		{"lowercase, several lines, two columns", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "alter table shop.orders\n  add column a int null,\n  add column b varchar(10) null")}, cap("binlog.000003", 900), true, 8, nil},
		{"drop column: not started, passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 900), false, 8, nil},
		{"add and drop in one statement: not started", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders ADD COLUMN a INT NULL, DROP COLUMN note")}, cap("binlog.000003", 900), false, 8, nil},
		{"other DDL type: passed over", 7,
			[]mysqlDDLRow{{id: 8, ddlType: "CREATE TABLE", schema: "shop", query: "CREATE TABLE t (id INT PRIMARY KEY)", pos: query.BinlogPos{File: "binlog.000003", Pos: 500}}}, cap("binlog.000003", 900), false, 8, nil},
		{"no binlog position: passed over", 7,
			[]mysqlDDLRow{addRow(8, "", 0, add)}, cap("binlog.000003", 900), false, 8, nil},
		{"another binlog sequence: passed over", 7,
			[]mysqlDDLRow{addRow(8, "mysql-bin.000003", 500, add)}, cap("binlog.000009", 900), false, 8, nil},
		{"text cut short: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders ADD COLUMN a INT NULL /* bintrail:truncated */")}, cap("binlog.000003", 900), false, 8, nil},
		// An add capture has not passed holds the mark before it, so the
		// next look sees it again; a later row does not move the mark past it.
		{"pending add before a passed drop: mark stays before the add", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add), addRow(9, "binlog.000003", 450, "ALTER TABLE orders DROP COLUMN x")}, cap("binlog.000003", 480), false, 7, nil},
		{"passed add, then a pending add: started, mark before the pending one", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add), addRow(9, "binlog.000003", 950, add)}, cap("binlog.000003", 900), true, 8, nil},
		{"same statement on two tables: one start", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add), addRow(9, "binlog.000003", 500, "(same ALTER TABLE statement as the row for shop.orders)")}, cap("binlog.000003", 900), true, 9, nil},
	} {
		newest := tc.captured
		if tc.newest != nil {
			newest = *tc.newest
		}
		due, next := mysqlShapeDue(tc.prev, tc.rows, newest, tc.captured)
		if due != tc.wantDue || next != tc.wantNext {
			t.Errorf("%s: due=%v next=%d, want due=%v next=%d", tc.name, due, next, tc.wantDue, tc.wantNext)
		}
	}
}

func ptr(p query.BinlogPos) *query.BinlogPos { return &p }

// fakeMySQLShape stands in for the index.
type fakeMySQLShape struct {
	maxID    int64
	rows     []mysqlDDLRow
	captured query.BinlogPos
	ok       bool
	reads    int
	after    []int64
}

func (f *fakeMySQLShape) install(t *testing.T) {
	old := mysqlShapeReadFn
	mysqlShapeReadFn = func(_ context.Context, _ string, after int64, first bool) (mysqlShapeLook, bool, error) {
		f.reads++
		f.after = append(f.after, after)
		var out []mysqlDDLRow
		if !first {
			for _, r := range f.rows {
				if r.id > after {
					out = append(out, r)
				}
			}
		}
		return mysqlShapeLook{maxID: f.maxID, rows: out, newest: f.captured, captured: f.captured}, f.ok, nil
	}
	t.Cleanup(func() { mysqlShapeReadFn = old })
}

// Only a MySQL server with updates in its schedule is looked at.
func TestMySQLShapeEarly_onlyMySQL_3750(t *testing.T) {
	f := &fakeMySQLShape{}
	f.install(t)
	forgetMySQLShape(t)
	b := &backupScheduler{}
	now := time.Now()
	every := console.ParsedBackupSchedule{Every: time.Hour}
	for _, e := range []console.ServerEntry{
		{ID: "p", Flavor: console.FlavorPostgres},
		{ID: "m", Flavor: console.FlavorMariaDB},
	} {
		if b.mysqlShapeEarly(context.Background(), e, every, now) {
			t.Fatalf("%s server started an update", e.Flavor)
		}
	}
	if b.mysqlShapeEarly(context.Background(), console.ServerEntry{ID: "y", Flavor: console.FlavorMySQL}, console.ParsedBackupSchedule{}, now) {
		t.Fatal("a schedule with no updates started one")
	}
	if f.reads != 0 {
		t.Fatalf("the index was read %d times for servers that are not looked at", f.reads)
	}
	for _, flavor := range []string{console.FlavorMySQL, ""} {
		before := f.reads
		b.mysqlShapeEarly(context.Background(), console.ServerEntry{ID: "y" + flavor, Flavor: flavor}, every, now)
		if f.reads != before+1 {
			t.Fatalf("a MySQL server (flavor %q) was not looked at", flavor)
		}
	}
}

// The first look records the newest statement and starts nothing, so a
// restart of the daemon does not start an update for an old ALTER TABLE.
func TestMySQLShapeEarly_firstLookRecordsOnly_3750(t *testing.T) {
	f := &fakeMySQLShape{maxID: 8, ok: true, captured: query.BinlogPos{File: "binlog.000003", Pos: 900},
		rows: []mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders ADD COLUMN a INT NULL")}}
	f.install(t)
	forgetMySQLShape(t)
	b := &backupScheduler{}
	e := console.ServerEntry{ID: "y", Flavor: console.FlavorMySQL}
	if b.mysqlShapeEarly(context.Background(), e, console.ParsedBackupSchedule{Every: time.Hour}, time.Now()) {
		t.Fatal("the first look started an update")
	}
	mysqlShapeSeenMu.Lock()
	got, ok := mysqlShapeSeen["y"]
	mysqlShapeSeenMu.Unlock()
	if !ok || got != 8 {
		t.Fatalf("first look recorded %d (%v), want 8", got, ok)
	}
	// The next look reads only what came after it.
	b.mysqlShapeEarly(context.Background(), e, console.ParsedBackupSchedule{Every: time.Hour}, time.Now())
	if last := f.after[len(f.after)-1]; last != 8 {
		t.Fatalf("second look read after %d, want 8", last)
	}
}

// An index whose statements were renumbered (rebuilt) below the mark resets
// it without starting anything.
func TestMySQLShapeEarly_rebuiltIndexResets_3750(t *testing.T) {
	f := &fakeMySQLShape{maxID: 3, ok: true, captured: query.BinlogPos{File: "binlog.000003", Pos: 900}}
	f.install(t)
	forgetMySQLShape(t)
	mysqlShapeSeenMu.Lock()
	mysqlShapeSeen["y"] = 40
	mysqlShapeSeenMu.Unlock()
	b := &backupScheduler{}
	if b.mysqlShapeEarly(context.Background(), console.ServerEntry{ID: "y", Flavor: console.FlavorMySQL}, console.ParsedBackupSchedule{Every: time.Hour}, time.Now()) {
		t.Fatal("a rebuilt index started an update")
	}
	mysqlShapeSeenMu.Lock()
	got := mysqlShapeSeen["y"]
	mysqlShapeSeenMu.Unlock()
	if got != 3 {
		t.Fatalf("mark after a rebuilt index = %d, want 3", got)
	}
}

func forgetMySQLShape(t *testing.T) {
	t.Helper()
	mysqlShapeSeenMu.Lock()
	mysqlShapeSeen = map[string]int64{}
	mysqlShapeWarned = map[string]bool{}
	mysqlShapeSeenMu.Unlock()
}

// An early update that fails is not answered with a read of the source
// (#3750, #3533): no full read, no fallback recorded. The table waits for
// its slot. The same refusal from an ordinary slot falls back
// (TestBackupScheduler_refusedRebuildFallsBackToAFullBackup).
func TestWatchScheduled_earlyUpdateFailsWithoutReadingTheSource_3750(t *testing.T) {
	holdFold(t, func(context.Context, reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		// The refusal an ordinary slot answers with a full read.
		return nil, nil, errors.New("capture gap in the reconstruction window")
	})
	b, reg, sup := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	e.SourceDSN = "not a dsn" // a fallback full read would fail fast too
	if err := reg.Update(e); err != nil {
		t.Fatal(err)
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	// The loop has seen the schedule, as it has for a look's update: without
	// it a fallback stops at "the schedule was removed", and this test would
	// pass with the early check gone.
	b.tick(context.Background(), time.Date(2026, 8, 28, 9, 0, 5, 0, time.UTC))
	stamp := time.Date(2026, 8, 28, 9, 30, 5, 0, time.UTC).Format(time.RFC3339)
	if err := b.startEarlyRebuild(e, p, stamp, "capture recorded an ALTER TABLE that adds columns"); err != nil {
		t.Fatal(err)
	}
	b.watch(e, stamp, console.BackupMethodRefresh)
	if st := waitTerminal(t, b, e.ID); st.Last == nil || st.Last.State != "failed" {
		t.Fatalf("the early update did not fail as held: %+v", st)
	}
	b.watchers.Wait()
	st := b.ScheduleState(e.ID)
	if st.LastFallbackAt != "" || st.LastMethod == console.BackupMethodFull {
		t.Fatalf("a failed early update fell back: %+v", st)
	}
	if got := sup.Status(e.ID); got.State != "idle" {
		t.Fatalf("a read of the source ran after the early update failed: %+v", got)
	}
}

// A look that keeps failing is said at Warn once, then at Debug, and said
// again after a look that reads.
func TestMySQLShapeEarly_failingLookWarnsOnce_3750(t *testing.T) {
	old := mysqlShapeReadFn
	fail := true
	mysqlShapeReadFn = func(context.Context, string, int64, bool) (mysqlShapeLook, bool, error) {
		if fail {
			return mysqlShapeLook{}, false, errors.New("Error 1054: Unknown column 'flavor'")
		}
		return mysqlShapeLook{}, false, nil
	}
	t.Cleanup(func() { mysqlShapeReadFn = old })
	forgetMySQLShape(t)
	b := &backupScheduler{}
	e := console.ServerEntry{ID: "w", Flavor: console.FlavorMySQL}
	every := console.ParsedBackupSchedule{Every: time.Hour}
	warned := func() bool {
		mysqlShapeSeenMu.Lock()
		defer mysqlShapeSeenMu.Unlock()
		return mysqlShapeWarned["w"]
	}
	b.mysqlShapeEarly(context.Background(), e, every, time.Now())
	if !warned() {
		t.Fatal("a failing look was not recorded as said")
	}
	fail = false
	b.mysqlShapeEarly(context.Background(), e, every, time.Now())
	if warned() {
		t.Fatal("a look that read did not clear the warning")
	}
}
