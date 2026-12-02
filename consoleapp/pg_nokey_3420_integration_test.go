//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

const (
	pgNkOrders  = "pgnk_orders"
	pgNkNoKey   = "pgnk_nokey"
	pgNkQuiet   = "pgnk_quiet"
	pgNkHistory = "pgnk_history"
	pgNkParted  = "pgnk_parted"
	pgNkSlot    = "bintrail_pgnk_slot"
	pgNkPub     = "bintrail_pgnk_pub"
)

// pgNkRows reads (id, status) out of the one file a snapshot holds for
// table, sorted.
func pgNkRows(t *testing.T, snapshotDir, table string) [][]string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(snapshotDir, "*", table+".parquet"))
	if err != nil || len(found) != 1 {
		t.Fatalf("snapshot %s: want one %s.parquet, found %v (err %v)", snapshotDir, table, found, err)
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer duck.Close()
	rows, err := duck.Query(`SELECT CAST(id AS VARCHAR), CAST(status AS VARCHAR) FROM parquet_scan('` + found[0] + `')`)
	if err != nil {
		t.Fatalf("read %s: %v", found[0], err)
	}
	defer rows.Close()
	var out [][]string
	for rows.Next() {
		var id, st sql.NullString
		if err := rows.Scan(&id, &st); err != nil {
			t.Fatal(err)
		}
		out = append(out, []string{id.String, st.String})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return pgNkSort(out)
}

func pgNkSort(rows [][]string) [][]string {
	sort.Slice(rows, func(i, j int) bool { return strings.Join(rows[i], "\x00") < strings.Join(rows[j], "\x00") })
	return rows
}

// A published table with no primary key no longer holds the others back
// (#3420), end to end: a real PostgreSQL, real capture, a full read, then
// the schedule's own update. Before, that update was refused for the whole
// server ("not found in any schema snapshot" for a table nothing wrote to,
// "has no primary key" for one that was written to) and nothing was
// published. Now every table with a key is brought up to date, and each
// table with none is published as the full read left it.
//
// The tables:
//   - pgnk_orders: a key, changed;
//   - pgnk_nokey: no key, at REPLICA IDENTITY FULL, inserted, updated and
//     deleted;
//   - pgnk_quiet: no key, nothing written to it;
//   - pgnk_history: created with no key and given one before the full read
//     (ALTER TABLE ... ADD COLUMN id bigserial PRIMARY KEY), changed: it is
//     a table with a key, and is brought up to date.
//
// And a partitioned table with no key is still one the block leaves out.
func TestIntegrationPGSnapshotUpdateTableWithNoKey_3420(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()

	baseDSN, source, exec1 := pgTestSource(t, ctx, pgNkOrders, pgNkSlot, pgNkPub, "id int PRIMARY KEY, status text")
	others := []string{pgNkNoKey, pgNkQuiet, pgNkHistory, pgNkParted}
	dropOthers := func() {
		for _, tbl := range others {
			_, _ = source.Exec(context.Background(), "DROP TABLE IF EXISTS "+tbl).ReadAll()
		}
	}
	dropOthers()
	t.Cleanup(dropOthers)
	exec1("CREATE TABLE " + pgNkNoKey + " (id int, status text)")
	exec1("CREATE TABLE " + pgNkQuiet + " (id int, status text)")
	exec1("CREATE TABLE " + pgNkHistory + " (h int, status text)")
	exec1("INSERT INTO " + pgNkHistory + " VALUES (1, 'paid'), (2, 'paid')")
	exec1("ALTER TABLE " + pgNkHistory + " ADD COLUMN id bigserial PRIMARY KEY")
	for _, tbl := range []string{pgNkNoKey, pgNkQuiet, pgNkHistory} {
		exec1("ALTER TABLE " + tbl + " REPLICA IDENTITY FULL")
	}
	exec1("ALTER PUBLICATION " + pgNkPub + " ADD TABLE " + pgNkNoKey + ", " + pgNkQuiet + ", " + pgNkHistory)
	exec1("CREATE TABLE " + pgNkParted + " (id int, d date) PARTITION BY RANGE (d)")
	exec1("CREATE TABLE " + pgNkParted + "_2026 PARTITION OF " + pgNkParted + " FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')")

	// The block `server add` prints leaves the partitioned table with no
	// key out, as it did (pgcapture/fixfacts.go): unchanged by this fix.
	pc, err := pgx.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatal(err)
	}
	fix, err := pgcapture.QueryFixTables(ctx, pc, pgNkPub)
	_ = pc.Close(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	leftOut := map[string]string{}
	for _, ft := range fix {
		if ft.Schema == "public" && strings.HasPrefix(ft.Table, "pgnk_") {
			leftOut[ft.Table] = ft.LeftOut
		}
	}
	for _, tbl := range []string{pgNkParted, pgNkParted + "_2026"} {
		if !strings.Contains(leftOut[tbl], "partitioned and has no primary key") {
			t.Fatalf("%s: left out for %q; want the partitioned table with no key left out (all: %v)", tbl, leftOut[tbl], leftOut)
		}
	}
	for _, tbl := range []string{pgNkOrders, pgNkNoKey, pgNkQuiet, pgNkHistory} {
		if leftOut[tbl] != "" {
			t.Fatalf("%s: left out for %q; want it in the block", tbl, leftOut[tbl])
		}
	}

	exec1("INSERT INTO " + pgNkOrders + " VALUES (1, 'paid'), (2, 'paid'), (3, 'paid')")
	exec1("INSERT INTO " + pgNkNoKey + " VALUES (1, 'paid'), (2, 'paid'), (2, 'paid')")
	exec1("INSERT INTO " + pgNkQuiet + " VALUES (1, 'quiet')")

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	b, reg, sup := newScheduleFixture(t, true)
	b.window = b.measureWindow
	// The daemon's default (--baseline-carry-forward-unchanged).
	b.carryDefault = true
	sup.tableDeltas = true
	t.Cleanup(sup.postRefresh.Wait)

	snapshots := t.TempDir()
	e, err := reg.Add(console.ServerEntry{
		Name: "pg-no-key", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: pgNkSlot, SourcePublication: pgNkPub,
		Schemas: "public", BaselineDir: snapshots,
		BackupSchedule: &console.BackupSchedule{Every: "1h", At: "00:00"},
	})
	if err != nil {
		t.Fatalf("add the server: %v", err)
	}
	if e.DSN, err = mon.DeriveIndexDSN(e.ID); err != nil {
		t.Fatal(err)
	}
	if err := reg.Update(e); err != nil {
		t.Fatalf("save the index connection: %v", err)
	}
	pgTestStart(t, ctx, mon, bootDSN, source, e)

	if err := sup.Trigger(console.BaselineRequestFor(e)); err != nil {
		t.Fatalf("start the full read: %v", err)
	}
	pgTestWait(t, "the full read", 2*time.Minute, func() (bool, string) {
		st := sup.Status(e.ID)
		if st.State == "failed" {
			t.Fatalf("the full read failed: %s", st.LastError)
		}
		return st.State == "succeeded", st.State
	})
	first := pgUpdSnapshots(t, snapshots)
	if len(first) != 1 {
		t.Fatalf("after the full read: want one snapshot, got %v", first)
	}
	firstDir := filepath.Join(snapshots, first[0])
	readRows := map[string][][]string{}
	for _, tbl := range []string{pgNkNoKey, pgNkQuiet} {
		readRows[tbl] = pgNkRows(t, firstDir, tbl)
	}
	if want := [][]string{{"1", "paid"}, {"2", "paid"}, {"2", "paid"}}; !reflect.DeepEqual(readRows[pgNkNoKey], want) {
		t.Fatalf("the full read holds %v of %s; want %v", readRows[pgNkNoKey], pgNkNoKey, want)
	}

	for _, stmt := range []string{
		"UPDATE " + pgNkOrders + " SET status = 'shipped' WHERE id = 1",
		"DELETE FROM " + pgNkOrders + " WHERE id = 2",
		"INSERT INTO " + pgNkNoKey + " VALUES (3, 'new')",
		"UPDATE " + pgNkNoKey + " SET status = 'shipped' WHERE id = 1",
		"DELETE FROM " + pgNkNoKey + " WHERE id = 2",
		"INSERT INTO " + pgNkHistory + " (h, status) VALUES (3, 'new')",
		"UPDATE " + pgNkHistory + " SET status = 'shipped' WHERE h = 1",
		// The last change, which the wait below looks for.
		"INSERT INTO " + pgNkOrders + " VALUES (999, 'last')",
	} {
		exec1(stmt)
	}

	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })
	pgTestWait(t, "the changes indexed and checkpointed", 90*time.Second, func() (bool, string) {
		var last, nokey, covered int
		err := idx.QueryRowContext(ctx, `SELECT
			(SELECT COUNT(*) FROM binlog_events WHERE table_name = ? AND pk_values = '999'),
			(SELECT COUNT(*) FROM binlog_events WHERE table_name = ?),
			COALESCE((SELECT binlog_position FROM stream_state WHERE id = 1) >= (SELECT MAX(end_pos) FROM binlog_events), 0)`,
			pgNkOrders, pgNkNoKey).Scan(&last, &nokey, &covered)
		if err != nil {
			return false, err.Error()
		}
		// The table with no key: its INSERT, UPDATE and the DELETE of two
		// rows, which the update now meets.
		return last == 1 && nokey >= 4 && covered == 1,
			"last=" + strconv.Itoa(last) + " nokey_changes=" + strconv.Itoa(nokey) + " checkpoint_covers=" + strconv.Itoa(covered)
	})

	time.Sleep(1100 * time.Millisecond)
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	b.fire(e, p, time.Now().UTC())
	var st console.BackupScheduleState
	pgTestWait(t, "the scheduled job", 3*time.Minute, func() (bool, string) {
		st = b.ScheduleState(e.ID)
		if st.LastSkipReason != "" {
			t.Fatalf("the schedule skipped its slot: %s", st.LastSkipReason)
		}
		return st.Last != nil && !st.Running, "running"
	})
	b.watchers.Wait()
	st = b.ScheduleState(e.ID)
	sup.postRefresh.Wait()

	if st.LastMethod != console.BackupMethodRefresh {
		t.Fatalf("the schedule ran %q (why: %q), want an update", st.LastMethod, st.LastWhy)
	}
	if st.Last == nil || st.Last.State != "succeeded" {
		t.Fatalf("the update did not succeed: %+v", st.Last)
	}
	if st.LastFallbackAt != "" {
		t.Fatalf("the update fell back to a full read: %s", st.LastFallbackReason)
	}
	all := pgUpdSnapshots(t, snapshots)
	if len(all) != 2 || all[0] != first[0] {
		t.Fatalf("after the update: want the full read %s and one new snapshot, got %v", first[0], all)
	}
	newDir := filepath.Join(snapshots, all[1])

	// The tables with a key are the source's.
	for _, c := range []struct{ table, query string }{
		{pgNkOrders, "SELECT id::text, status FROM " + pgNkOrders},
		{pgNkHistory, "SELECT id::text, status FROM " + pgNkHistory},
	} {
		_, src, err := pgText(t, source, c.query)
		if err != nil {
			t.Fatal(err)
		}
		if got := pgNkRows(t, newDir, c.table); !reflect.DeepEqual(got, pgNkSort(src)) {
			t.Fatalf("%s: the update holds %v, the source %v", c.table, got, pgNkSort(src))
		}
	}
	// The ones with none are as the full read left them, which for the one
	// written to is no longer the source.
	for _, tbl := range []string{pgNkNoKey, pgNkQuiet} {
		if got := pgNkRows(t, newDir, tbl); !reflect.DeepEqual(got, readRows[tbl]) {
			t.Fatalf("%s: the update holds %v; want the full read's %v", tbl, got, readRows[tbl])
		}
	}
	_, src, err := pgText(t, source, "SELECT id::text, status FROM "+pgNkNoKey)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(pgNkSort(src), readRows[pgNkNoKey]) {
		t.Fatal("the source's table with no key holds what the full read did: the test is not exercising what it is for")
	}
}
