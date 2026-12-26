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
		// With no write after the ADD the update's cut is carried to the
		// statement's end (#3749), so it is passed all the same.
		{"saved past the ADD, no row change after it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 500), true, 8, ptr(cap("binlog.000003", 450))},
		{"no row change after the ADD, capture not past it yet", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 480), false, 7, ptr(cap("binlog.000003", 450))},
		// A MODIFY is not started early: until the update the copy answers
		// with the same names and values, and the slot's update applies it.
		{"modify column: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders MODIFY note VARCHAR(64)")}, cap("binlog.000003", 900), false, 8, nil},
		{"a row change after the ADD, saved position behind it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 600), false, 7, ptr(cap("binlog.000003", 700))},
		{"a row change after the ADD, saved up to it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 700), true, 8, ptr(cap("binlog.000003", 700))},
		{"nothing indexed with a coordinate", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 900), false, 7, ptr(query.BinlogPos{})},
		{"newest event in another binlog sequence", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add)}, cap("binlog.000003", 900), false, 7, ptr(cap("mysql-bin.000003", 800))},
		// A dropped column (#3749) is acted on by the same rule.
		{"drop column with no write after it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 500), true, 8, ptr(cap("binlog.000003", 450))},
		{"drop column, capture not past it yet: waits", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 400), false, 7, nil},
		{"two columns dropped by one statement", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "alter table shop.orders drop note, drop column extra, algorithm=instant")}, cap("binlog.000003", 900), true, 8, nil},
		{"passed drop, then a pending add: started, mark before the pending one", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note"), addRow(9, "binlog.000003", 950, add)}, cap("binlog.000003", 900), true, 8, nil},
		// The update refuses a window that adds and drops; started all the
		// same, as an early one, and the mark goes past both.
		{"passed add, then a passed drop: one start, mark past both", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add), addRow(9, "binlog.000003", 600, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 900), true, 9, nil},
		{"passed add, then a pending drop: started, mark before the drop", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, add), addRow(9, "binlog.000003", 950, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 900), true, 8, nil},
		{"drop index: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP INDEX note")}, cap("binlog.000003", 900), false, 8, nil},
		{"drop column if exists: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN IF EXISTS note")}, cap("binlog.000003", 900), false, 8, nil},
		{"drop column and an index: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note, ADD INDEX ix (val)")}, cap("binlog.000003", 900), false, 8, nil},
		{"lowercase, several lines, two columns", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "alter table shop.orders\n  add column a int null,\n  add column b varchar(10) null")}, cap("binlog.000003", 900), true, 8, nil},
		{"drop column, capture past it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders DROP COLUMN note")}, cap("binlog.000003", 900), true, 8, nil},
		// A renamed column (#3749) is acted on by the same rule.
		{"rename column, capture past it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME COLUMN note TO memo")}, cap("binlog.000003", 900), true, 8, nil},
		{"rename column with no write after it", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME COLUMN note TO memo")}, cap("binlog.000003", 500), true, 8, ptr(cap("binlog.000003", 450))},
		{"rename column, capture not past it yet: waits", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME COLUMN note TO memo")}, cap("binlog.000003", 400), false, 7, nil},
		{"two columns renamed by one statement", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "alter table shop.orders rename column note to memo, rename column extra to more, algorithm=instant")}, cap("binlog.000003", 900), true, 8, nil},
		{"rename table: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME TO orders2")}, cap("binlog.000003", 900), false, 8, nil},
		{"rename index: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME INDEX note TO memo")}, cap("binlog.000003", 900), false, 8, nil},
		{"a column renamed by change column", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders CHANGE COLUMN note memo VARCHAR(64)")}, cap("binlog.000003", 900), true, 8, nil},
		{"change column under the same name: passed over, like modify", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders CHANGE COLUMN note note VARCHAR(64)")}, cap("binlog.000003", 900), false, 8, nil},
		{"rename and drop in one statement: passed over", 7,
			[]mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders RENAME COLUMN note TO memo, DROP COLUMN extra")}, cap("binlog.000003", 900), false, 8, nil},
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
	mysqlShapeWarned = map[string]string{}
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
		return mysqlShapeWarned["w"] != ""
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

// Through each look itself, not through startEarlyRebuild: the look must
// start its update as an early one. A failed one takes no fallback and reads
// nothing; one that goes through still clears what an ordinary update clears
// (here, a full read the window held back). Swapping either look's
// startEarlyRebuild for startRebuild fails the "fails" rows; returning early
// on every early update fails the "goes through" rows.
func TestShapeLooks_startTheirUpdateAsEarly_3750(t *testing.T) {
	looks := []struct {
		name   string
		flavor string
		arm    func(t *testing.T, id string)
		look   func(b *backupScheduler, e console.ServerEntry, p console.ParsedBackupSchedule) bool
	}{
		{"mysql", console.FlavorMySQL, func(t *testing.T, id string) {
			(&fakeMySQLShape{maxID: 8, ok: true, captured: query.BinlogPos{File: "binlog.000003", Pos: 600},
				rows: []mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL")}}).install(t)
			mysqlShapeSeenMu.Lock()
			mysqlShapeSeen[id] = 7
			mysqlShapeSeenMu.Unlock()
		}, func(b *backupScheduler, e console.ServerEntry, p console.ParsedBackupSchedule) bool {
			return b.mysqlShapeEarly(context.Background(), e, p, time.Now().UTC())
		}},
		{"postgres", console.FlavorPostgres, func(t *testing.T, id string) {
			old := pgShapeMarkFn
			pgShapeMarkFn = func(context.Context, string) (pgShapeMark, bool, error) {
				return pgShapeMark{snapshotID: 8, seenLSN: 100, indexed: 200}, true, nil
			}
			t.Cleanup(func() { pgShapeMarkFn = old })
			pgShapeSeenMu.Lock()
			pgShapeSeen[id] = 7
			pgShapeSeenMu.Unlock()
			t.Cleanup(func() {
				pgShapeSeenMu.Lock()
				delete(pgShapeSeen, id)
				pgShapeSeenMu.Unlock()
			})
		}, func(b *backupScheduler, e console.ServerEntry, p console.ParsedBackupSchedule) bool {
			return b.pgShapeEarly(context.Background(), e, p, time.Now().UTC())
		}},
	}
	for _, lk := range looks {
		for _, fails := range []bool{true, false} {
			name := lk.name + "/goes through"
			if fails {
				name = lk.name + "/fails"
			}
			t.Run(name, func(t *testing.T) {
				forgetMySQLShape(t)
				holdFold(t, func(context.Context, reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
					if fails {
						// The refusal an ordinary slot answers with a full read.
						return nil, nil, errors.New("capture gap in the reconstruction window")
					}
					return nil, nil, nil
				})
				b, reg, sup := newScheduleFixture(t, true)
				e := addScheduled(t, reg, true)
				e.Flavor = lk.flavor
				e.SourceDSN = "not a dsn" // a fallback full read would fail fast
				if err := reg.Update(e); err != nil {
					t.Fatal(err)
				}
				p, err := e.BackupSchedule.Parse()
				if err != nil {
					t.Fatal(err)
				}
				b.mu.Lock()
				// The loop has seen the schedule, as it has between slots;
				// without it a fallback stops at "the schedule was removed".
				b.seen[e.ID] = seenSlot{identity: e.BackupSchedule.Identity()}
				b.fullWait[e.ID] = console.FullReadWait{Until: time.Now(), Cause: "x"}
				b.mu.Unlock()
				lk.arm(t, e.ID)
				if !lk.look(b, e, p) {
					t.Fatal("the look started no update")
				}
				if st := waitTerminal(t, b, e.ID); st.Last == nil {
					t.Fatalf("no outcome: %+v", st)
				}
				b.watchers.Wait()
				st := b.ScheduleState(e.ID)
				b.mu.Lock()
				_, waiting := b.fullWait[e.ID]
				b.mu.Unlock()
				if fails {
					// LastSkippedAt too: where the fixture's server cannot
					// take a full read (the PostgreSQL row), a fallback that
					// tried ends as a recorded skip, not as a read.
					if st.LastFallbackAt != "" || st.LastMethod == console.BackupMethodFull || st.LastSkippedAt != "" {
						t.Fatalf("a failed early update fell back: %+v", st)
					}
					if got := sup.Status(e.ID); got.State != "idle" {
						t.Fatalf("a read of the source ran after the early update failed: %+v", got)
					}
					return
				}
				if st.Last.State != "succeeded" {
					t.Fatalf("the update did not go through: %+v", st.Last)
				}
				if waiting {
					t.Fatal("an early update that went through left the held full read owed")
				}
			})
		}
	}
}

// A look that finds a passed ADD while the server is busy starts nothing
// and keeps its mark, so the next look starts the update.
func TestMySQLShapeEarly_busyKeepsTheMark_3750(t *testing.T) {
	forgetMySQLShape(t)
	holdFold(t, func(context.Context, reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		return nil, nil, nil
	})
	b, reg, sup := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	e.Flavor = console.FlavorMySQL
	if err := reg.Update(e); err != nil {
		t.Fatal(err)
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	(&fakeMySQLShape{maxID: 8, ok: true, captured: query.BinlogPos{File: "binlog.000003", Pos: 600},
		rows: []mysqlDDLRow{addRow(8, "binlog.000003", 500, "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL")}}).install(t)
	mysqlShapeSeenMu.Lock()
	mysqlShapeSeen[e.ID] = 7
	mysqlShapeSeenMu.Unlock()
	mark := func() int64 {
		mysqlShapeSeenMu.Lock()
		defer mysqlShapeSeenMu.Unlock()
		return mysqlShapeSeen[e.ID]
	}
	sup.mu.Lock()
	sup.exports[e.ID] = &console.BaselineStatus{State: "running"}
	sup.mu.Unlock()
	if b.mysqlShapeEarly(context.Background(), e, p, time.Now().UTC()) {
		t.Fatal("an update started while the server was busy")
	}
	if got := mark(); got != 7 {
		t.Fatalf("the mark moved to %d while nothing started", got)
	}
	sup.mu.Lock()
	delete(sup.exports, e.ID)
	sup.mu.Unlock()
	if !b.mysqlShapeEarly(context.Background(), e, p, time.Now().UTC()) {
		t.Fatal("the next look did not start the update")
	}
	if got := mark(); got != 8 {
		t.Fatalf("mark %d after the update started, want 8", got)
	}
	waitTerminal(t, b, e.ID)
	b.watchers.Wait()
}

// An early update plans no full read for new tables: it would read the
// source between slots. An ordinary one keeps the schedule's planner.
func TestRebuildRequestAs_earlyPlansNoFullReadForNewTables_3750(t *testing.T) {
	b, reg, _ := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	action, reason := b.rebuildRequestAs(e, p, true).PlanNewTables([]string{"shop.fresh"})
	if action != console.NewTablesActionNotPossible || reason != console.EarlyUpdateNewTablesReason {
		t.Fatalf("early: %q %q", action, reason)
	}
	if _, reason := b.rebuildRequestAs(e, p, false).PlanNewTables([]string{"shop.fresh"}); reason == console.EarlyUpdateNewTablesReason {
		t.Fatal("an ordinary update lost the schedule's planner")
	}
}

// A slot that found an early update running was skipped. When that update
// then fails, the slot is not lost: the failure gets the slot's usual
// handling, here the fallback full read.
func TestWatchScheduled_earlyUpdateThatDisplacedASlotFallsBack_3750(t *testing.T) {
	for _, tc := range []struct {
		name     string
		busy     bool
		after    time.Duration
		fallBack bool
	}{
		{"a busy slot after it started", true, 10 * time.Minute, true},
		// A slot skipped for another reason was not displaced by it.
		{"a slot skipped as quiet", false, 10 * time.Minute, false},
		// busySkipped keeps the last one: an older busy skip is not this one.
		{"a busy slot before it started", true, -10 * time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) { displacedSlotCase(t, tc.busy, tc.after, tc.fallBack) })
	}
}

func displacedSlotCase(t *testing.T, busy bool, after time.Duration, fallBack bool) {
	started := make(chan struct{})
	release := make(chan struct{})
	holdFold(t, func(context.Context, reconstruct.FullTableConfig) ([]*reconstruct.TableReport, []reconstruct.TableFailure, error) {
		close(started)
		<-release
		return nil, nil, errors.New("capture gap in the reconstruction window")
	})
	b, reg, _ := newScheduleFixture(t, true)
	e := addScheduled(t, reg, true)
	e.SourceDSN = "not a dsn" // the fallback full read fails fast
	if err := reg.Update(e); err != nil {
		t.Fatal(err)
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.seen[e.ID] = seenSlot{identity: e.BackupSchedule.Identity()}
	b.mu.Unlock()
	early := time.Date(2026, 8, 28, 9, 50, 5, 0, time.UTC)
	stamp := early.Format(time.RFC3339)
	if err := b.startEarlyRebuild(e, p, stamp, "capture recorded an ALTER TABLE that adds columns"); err != nil {
		t.Fatal(err)
	}
	b.watch(e, stamp, console.BackupMethodRefresh)
	<-started
	if busy {
		b.skipBusy(e, early.Add(after), "another snapshot job was running for this server at the scheduled time")
	} else {
		b.skipQuietly(e, early.Add(after), "nothing had been indexed since the last snapshot")
	}
	close(release)
	if fallBack {
		if st := waitTerminalMethod(t, b, e.ID, console.BackupMethodFull); st.LastFallbackAt == "" {
			t.Fatalf("the displaced slot got no fallback: %+v", st)
		}
		b.watchers.Wait()
		return
	}
	waitTerminal(t, b, e.ID)
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.LastFallbackAt != "" || st.LastMethod == console.BackupMethodFull {
		t.Fatalf("a slot the update did not displace fell back: %+v", st)
	}
}
