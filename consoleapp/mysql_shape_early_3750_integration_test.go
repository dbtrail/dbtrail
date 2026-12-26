//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// End to end (#3750): the real mydumper, the supervisor's real capture, the
// real fold, driven by the schedule's own ticks. An ADD COLUMN on the source,
// and the next tick a minute later, with no slot due for an hour, starts the
// update that fills the column in; the copy then has it, with no full read.
// Needs a mydumper on PATH, like the rig it uses.
func TestIntegrationScheduleEarly_addedColumnUpdatesNow_3750(t *testing.T) {
	r := newRereadRig(t)
	h, err := console.OpenBaselineHistory(t.TempDir() + "/h.json")
	if err != nil {
		t.Fatal(err)
	}
	r.sup.history = h
	firstRead := r.sup.Status(r.req.ServerID).Since
	e, ok := r.reg.Get(r.req.ServerID)
	if !ok {
		t.Fatal("the rig's server is not in its registry")
	}
	e.BackupSchedule = &console.BackupSchedule{Every: "1h", At: "00:00"}
	if err := r.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	forgetMySQLShape(t)
	b := newBackupScheduler(r.sup, r.reg, true, true)
	b.window = nil
	t0 := time.Now().UTC().Truncate(time.Hour)
	b.tick(context.Background(), t0.Add(5*time.Second)) // observes the slot, and the first look records

	testutil.MustExec(t, r.src, "ALTER TABLE orders ADD COLUMN flag2 TINYINT NULL")
	testutil.MustExec(t, r.src, "INSERT INTO orders VALUES (900, 'after-add', 1, 7)")
	r.captured(t)
	r.savedPast(t)

	st := scheduleSlot(t, b, e.ID, t0.Add(65*time.Second))
	if st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" || !st.Last.Published {
		t.Fatalf("the tick after the ADD ended with %+v; want an update, published", st)
	}
	if got := r.sup.Status(e.ID).Since; got != firstRead {
		t.Fatalf("a full read ran (the dump slot moved from %s to %s)", firstRead, got)
	}
	if !strings.Contains(st.LastUpdateWhy, "adds, drops or renames columns") {
		t.Fatalf("LastUpdateWhy = %q, want the look's own reason", st.LastUpdateWhy)
	}

	ddb, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer ddb.Close()
	p, _, _, err := reconstruct.FindBaseline(r.ctx, r.local, r.srcName, "orders", time.Now().UTC().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var withFlag, nulls int
	var newRow sql.NullInt64
	if err := ddb.QueryRow(fmt.Sprintf("SELECT count(flag2), count(*) FILTER (WHERE flag2 IS NULL), max(flag2) FILTER (WHERE id = 900) FROM parquet_scan('%s')", p)).
		Scan(&withFlag, &nulls, &newRow); err != nil {
		t.Fatalf("the newest copy of orders has no flag2: %v", err)
	}
	if withFlag != 1 || nulls != 50 || !newRow.Valid || newRow.Int64 != 7 {
		t.Fatalf("flag2 on the copy: %d set, %d NULL, new row %v; want 1, 50, 7", withFlag, nulls, newRow)
	}

	// The next tick, nothing new: no second update.
	before := len(h.List(e.ID))
	nextSecond()
	b.tick(context.Background(), t0.Add(125*time.Second))
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.Running || len(h.List(e.ID)) != before {
		t.Fatalf("a tick with nothing new started a job: %+v", st)
	}
}

// The same for a dropped column (#3749): the tick a minute after the DROP
// starts the update that takes the column out of the copy, with no full
// read, and the copy has the source's rows.
func TestIntegrationScheduleEarly_droppedColumnUpdatesNow_3749(t *testing.T) {
	r := newRereadRig(t)
	h, err := console.OpenBaselineHistory(t.TempDir() + "/h.json")
	if err != nil {
		t.Fatal(err)
	}
	r.sup.history = h
	firstRead := r.sup.Status(r.req.ServerID).Since
	e, ok := r.reg.Get(r.req.ServerID)
	if !ok {
		t.Fatal("the rig's server is not in its registry")
	}
	e.BackupSchedule = &console.BackupSchedule{Every: "1h", At: "00:00"}
	if err := r.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	forgetMySQLShape(t)
	b := newBackupScheduler(r.sup, r.reg, true, true)
	b.window = nil
	t0 := time.Now().UTC().Truncate(time.Hour)
	b.tick(context.Background(), t0.Add(5*time.Second)) // observes the slot, and the first look records

	testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
	testutil.MustExec(t, r.src, "ALTER TABLE orders DROP COLUMN n")
	testutil.MustExec(t, r.src, "UPDATE orders SET val = 'after' WHERE id = 6")
	r.captured(t)
	r.savedPast(t)

	jobs := len(h.List(e.ID))
	st := scheduleSlot(t, b, e.ID, t0.Add(65*time.Second))
	// One job, and it is the update: nothing ran after it in its place.
	if got := len(h.List(e.ID)); got != jobs+1 || st.LastFallbackAt != "" {
		t.Fatalf("%d job(s) ran and the fallback is %q; want the one update and no fallback", got-jobs, st.LastFallbackAt)
	}
	if st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" || !st.Last.Published {
		t.Fatalf("the tick after the DROP ended with %+v; want an update, published", st)
	}
	if got := r.sup.Status(e.ID).Since; got != firstRead {
		t.Fatalf("a full read ran (the dump slot moved from %s to %s)", firstRead, got)
	}
	if !strings.Contains(st.LastUpdateWhy, "adds, drops or renames columns") {
		t.Fatalf("LastUpdateWhy = %q, want the look's own reason", st.LastUpdateWhy)
	}
	if def := footer3757(t, r, "orders"); strings.Contains(def, "`n`") {
		t.Fatalf("the copy's definition of orders still has n:\n%s", def)
	}
	wantSource3749(t, r)

	// The next tick, nothing new: no second update.
	before := len(h.List(e.ID))
	nextSecond()
	b.tick(context.Background(), t0.Add(125*time.Second))
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.Running || len(h.List(e.ID)) != before {
		t.Fatalf("a tick with nothing new started a job: %+v", st)
	}
}

// The same for a renamed column (#3749): the tick a minute after the RENAME
// COLUMN starts the update that renames the column in the copy, with no full
// read, and the copy has the source's rows.
func TestIntegrationScheduleEarly_renamedColumnUpdatesNow_3749(t *testing.T) {
	r := newRereadRig(t)
	h, err := console.OpenBaselineHistory(t.TempDir() + "/h.json")
	if err != nil {
		t.Fatal(err)
	}
	r.sup.history = h
	firstRead := r.sup.Status(r.req.ServerID).Since
	e, ok := r.reg.Get(r.req.ServerID)
	if !ok {
		t.Fatal("the rig's server is not in its registry")
	}
	e.BackupSchedule = &console.BackupSchedule{Every: "1h", At: "00:00"}
	if err := r.reg.Update(e); err != nil {
		t.Fatal(err)
	}
	forgetMySQLShape(t)
	b := newBackupScheduler(r.sup, r.reg, true, true)
	b.window = nil
	t0 := time.Now().UTC().Truncate(time.Hour)
	b.tick(context.Background(), t0.Add(5*time.Second)) // observes the slot, and the first look records

	testutil.MustExec(t, r.src, "UPDATE orders SET n = n + 100, val = 'before' WHERE id = 5")
	testutil.MustExec(t, r.src, "ALTER TABLE orders RENAME COLUMN n TO qty")
	testutil.MustExec(t, r.src, "UPDATE orders SET qty = qty + 7, val = 'after' WHERE id = 6")
	r.captured(t)
	r.savedPast(t)

	jobs := len(h.List(e.ID))
	st := scheduleSlot(t, b, e.ID, t0.Add(65*time.Second))
	// One job, and it is the update: nothing ran after it in its place.
	if got := len(h.List(e.ID)); got != jobs+1 || st.LastFallbackAt != "" {
		t.Fatalf("%d job(s) ran and the fallback is %q; want the one update and no fallback", got-jobs, st.LastFallbackAt)
	}
	if st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" || !st.Last.Published {
		t.Fatalf("the tick after the RENAME COLUMN ended with %+v; want an update, published", st)
	}
	if got := r.sup.Status(e.ID).Since; got != firstRead {
		t.Fatalf("a full read ran (the dump slot moved from %s to %s)", firstRead, got)
	}
	if !strings.Contains(st.LastUpdateWhy, "adds, drops or renames columns") {
		t.Fatalf("LastUpdateWhy = %q, want the look's own reason", st.LastUpdateWhy)
	}
	if def := footer3757(t, r, "orders"); strings.Contains(def, "`n`") || !strings.Contains(def, "`qty` int NOT NULL") {
		t.Fatalf("the copy's definition of orders does not have n as qty:\n%s", def)
	}
	wantSource3749(t, r)

	// The next tick, nothing new: no second update.
	before := len(h.List(e.ID))
	nextSecond()
	b.tick(context.Background(), t0.Add(125*time.Second))
	b.watchers.Wait()
	if st := b.ScheduleState(e.ID); st.Running || len(h.List(e.ID)) != before {
		t.Fatalf("a tick with nothing new started a job: %+v", st)
	}
}

// savedPast waits for capture to save its position at or past the newest
// statement in schema_changes.
func (r *rereadRig) savedPast(t *testing.T) {
	t.Helper()
	var ddl query.BinlogPos
	if err := r.index.QueryRow("SELECT binlog_file, binlog_pos FROM schema_changes ORDER BY id DESC LIMIT 1").Scan(&ddl.File, &ddl.Pos); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		var at query.BinlogPos
		_ = r.index.QueryRow("SELECT binlog_file, binlog_position FROM stream_state WHERE id = 1").Scan(&at.File, &at.Pos)
		if at.File != "" && ddl.AtOrBefore(at) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("capture did not save a position past the ALTER TABLE at %s:%d: it is at %s:%d", ddl.File, ddl.Pos, at.File, at.Pos)
		}
	}
}

// readMySQLShapeLook against a real index: what it reads from stream_state
// and schema_changes, and that the rule acts on what it read (#3750).
func TestIntegrationReadMySQLShapeLook_3750(t *testing.T) {
	db, name := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, db)
	dsn := testutil.IntegrationDSN(name)
	ctx := context.Background()

	// No capture on record: not looked at.
	if _, ok, err := readMySQLShapeLook(ctx, dsn, 0, true); err != nil || ok {
		t.Fatalf("empty stream_state: ok=%v err=%v, want not ok", ok, err)
	}
	// A MariaDB capture: not looked at either.
	testutil.MustExec(t, db, `INSERT INTO stream_state (id, mode, binlog_file, binlog_position, flavor, last_checkpoint, server_id)
		VALUES (1, 'position', 'binlog.000003', 900, 'mariadb', NOW(), 1)`)
	if _, ok, err := readMySQLShapeLook(ctx, dsn, 0, true); err != nil || ok {
		t.Fatalf("mariadb capture: ok=%v err=%v, want not ok", ok, err)
	}
	testutil.MustExec(t, db, `UPDATE stream_state SET flavor = 'mysql' WHERE id = 1`)

	ins := func(pos int, ddlType, q string) {
		testutil.MustExec(t, db, `INSERT INTO schema_changes (detected_at, binlog_file, binlog_pos, schema_name, table_name, ddl_type, ddl_query)
			VALUES (NOW(), 'binlog.000003', ?, 'shop', 'orders', ?, ?)`, pos, ddlType, q)
	}
	ins(200, "ALTER TABLE", "ALTER TABLE orders DROP COLUMN note")

	l, ok, err := readMySQLShapeLook(ctx, dsn, 0, true)
	if err != nil || !ok {
		t.Fatalf("first look: ok=%v err=%v", ok, err)
	}
	if l.maxID != 1 || len(l.rows) != 0 || l.captured != (query.BinlogPos{File: "binlog.000003", Pos: 900}) {
		t.Fatalf("first look read %+v, want max id 1, no rows, capture at binlog.000003:900", l)
	}

	ins(500, "ALTER TABLE", "ALTER TABLE orders\n  ADD COLUMN flag2 TINYINT NULL")
	ins(950, "ALTER TABLE", "ALTER TABLE orders ADD COLUMN later INT NULL")
	l, ok, err = readMySQLShapeLook(ctx, dsn, 1, false)
	if err != nil || !ok {
		t.Fatalf("second look: ok=%v err=%v", ok, err)
	}
	if l.maxID != 3 || len(l.rows) != 2 || l.rows[0].id != 2 || l.rows[0].pos.Pos != 500 ||
		l.rows[0].schema != "shop" || !strings.Contains(l.rows[0].query, "flag2") {
		t.Fatalf("second look read %+v", l)
	}
	// The ADD at 500 is passed, the one at 950 is not: an update now, and
	// the mark stays before the pending one.
	// No row event is indexed: nothing is passed yet.
	if due, next := mysqlShapeDue(1, l.rows, l.newest, l.captured); due || next != 1 || l.newest.File != "" {
		t.Fatalf("with no indexed event: due=%v next=%d newest=%+v, want a wait", due, next, l.newest)
	}
	testutil.InsertEvent(t, db, "binlog.000003", 600, 700, time.Now().UTC().Format("2006-01-02 15:04:05"), nil,
		"shop", "orders", 1, "1", nil, nil, []byte(`{"id":1}`))
	if l, _, err = readMySQLShapeLook(ctx, dsn, 1, false); err != nil || l.newest != (query.BinlogPos{File: "binlog.000003", Pos: 700}) {
		t.Fatalf("newest event read as %+v (%v), want binlog.000003:700", l.newest, err)
	}
	if due, next := mysqlShapeDue(1, l.rows, l.newest, l.captured); !due || next != 2 {
		t.Fatalf("due=%v next=%d, want an update and the mark at 2", due, next)
	}
}
