//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/pgshim"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

const (
	tkOrders = "tk_orders"
	tkLines  = "tk_order_line"
	tkBig    = "tk_big"
	tkNum    = "tk_num"
	tkSlot   = "tk_prune_slot"
	tkPub    = "tk_prune_pub"
)

// tkStatements are the statements the port must answer as PostgreSQL does,
// each on an integer key the copy stores as a number: a filter and a join
// that skip row groups by it, over a file whose rows a pair or a tail
// takes away or replaces, and a join of a bigint key to a numeric one the
// copy keeps as text.
var tkStatements = []string{
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o = 150000",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o = 249000",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o = '249000'",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o = 200000",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o = 249500",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o BETWEEN 149998 AND 150002 ORDER BY w, o",
	"SELECT w, d, o, v FROM " + tkOrders + " WHERE o BETWEEN 248998 AND 249002 ORDER BY w, o",
	"SELECT o, amt, v FROM " + tkOrders + " JOIN " + tkLines + " USING (w, d, o) WHERE w = 1 AND o BETWEEN 149995 AND 150005 ORDER BY o",
	"SELECT count(*), sum(amt) FROM " + tkOrders + " JOIN " + tkLines + " USING (w, d, o) WHERE w = 1",
	"SELECT a.id, a.v, b.v FROM " + tkBig + " a JOIN " + tkNum + " b ON a.id = b.nid WHERE b.nid BETWEEN 5 AND 7 ORDER BY a.id",
	"SELECT a.id, b.v FROM " + tkBig + " a JOIN " + tkNum + " b ON a.id = b.nid WHERE b.nid BETWEEN 199998 AND 200002 ORDER BY a.id",
}

// The copy skips row groups by an integer key it stores as a number
// (#3383), and must still answer as PostgreSQL does once a pair or a tail
// takes rows of a skipped or a read row group away: the views take them
// away by row number (an anti join on file_row_number), after the reader
// skipped what the filter rules out. Tables of 250,000 rows: the full read
// in row groups of 50,000; a first update writes them again in full (in the
// engine's row groups of 122,880, the update a pair needs before it); a
// second writes a pair that deletes o=150000 (a middle row group) and
// changes o=249000 (the last one); then a tail deletes o=200000 and changes
// o=249500. Through the PostgreSQL port, against PostgreSQL itself; and the
// filter reaches the reader of the file, or none of this would be tested.
func TestIntegrationPGTypedKeyPruning(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	baseDSN := testutil.SkipIfNoPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })
	// Run with typed columns on (the default) and with
	// BINTRAIL_PG_TYPED_COPY=0: the port answers as PostgreSQL does either
	// way; only on does the file store the key as a number for the reader
	// to skip row groups by.
	typedOn := baseline.PGTypedCopyOn(os.Getenv(baseline.PGTypedDisableEnv))
	prevRG := pgFullReadRowGroupSize
	pgFullReadRowGroupSize = 50000
	t.Cleanup(func() { pgFullReadRowGroupSize = prevRG })

	source, err := pgconn.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect to the source: %v", err)
	}
	t.Cleanup(func() { source.Close(context.Background()) })
	exec1 := func(stmt string) {
		t.Helper()
		if _, _, err := pgText(t, source, stmt); err != nil {
			t.Fatalf("source: %s: %v", stmt, err)
		}
	}
	dropAll := func() {
		bg := context.Background()
		_, _ = source.Exec(bg, "DROP PUBLICATION IF EXISTS "+tkPub).ReadAll()
		for _, tbl := range []string{tkLines, tkOrders, tkBig, tkNum} {
			_, _ = source.Exec(bg, "DROP TABLE IF EXISTS "+tbl).ReadAll()
		}
		for range 50 {
			_, _ = source.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '"+tkSlot+"' AND NOT active").ReadAll()
			left, err := source.Exec(bg, "SELECT 1 FROM pg_replication_slots WHERE slot_name = '"+tkSlot+"'").ReadAll()
			if err != nil || len(left) == 0 || len(left[0].Rows) == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	dropAll()
	t.Cleanup(dropAll)
	exec1("CREATE TABLE " + tkOrders + " (w int, d int, o int, v text, PRIMARY KEY (w, d, o))")
	exec1("CREATE TABLE " + tkLines + " (w int, d int, o int, n int, amt int, PRIMARY KEY (w, d, o, n))")
	exec1("CREATE TABLE " + tkBig + " (id bigint PRIMARY KEY, v text)")
	exec1("CREATE TABLE " + tkNum + " (nid numeric(15,0) PRIMARY KEY, v text)")
	const rows = 250000
	exec1(fmt.Sprintf("INSERT INTO %s SELECT 1, 1, g, 'order ' || g FROM generate_series(1, %d) g", tkOrders, rows))
	exec1(fmt.Sprintf("INSERT INTO %s SELECT 1, 1, g, 1, g * 10 + 1 FROM generate_series(1, %d) g", tkLines, rows))
	// A second warehouse, filtered out by w = 1.
	exec1("INSERT INTO " + tkOrders + " VALUES (2, 1, 150000, 'other warehouse')")
	exec1("INSERT INTO " + tkLines + " VALUES (2, 1, 150000, 1, 999)")
	exec1(fmt.Sprintf("INSERT INTO %s SELECT g, 'big ' || g FROM generate_series(1, %d) g", tkBig, rows))
	exec1(fmt.Sprintf("INSERT INTO %s SELECT g, 'num ' || g FROM generate_series(1, %d) g", tkNum, rows))
	for _, tbl := range []string{tkOrders, tkLines, tkBig, tkNum} {
		exec1("ALTER TABLE " + tbl + " REPLICA IDENTITY FULL")
	}
	exec1(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s, %s, %s", tkPub, tkOrders, tkLines, tkBig, tkNum))

	mon, bootDSN := pgTestMonitor(t, ctx, 200*time.Millisecond)
	_, _, sup := newScheduleFixture(t, true)
	sup.tableDeltas = true
	t.Cleanup(sup.postRefresh.Wait)
	f := newRouterFiles(t)
	// Carrying unchanged tables forward on, as shipped: a pair is written
	// only where the file can be carried.
	b := newBackupScheduler(sup, f.owner, true, true)
	b.window = b.measureWindow
	snapshots := t.TempDir()
	e, err := f.owner.Add(console.ServerEntry{
		Name: "pg-prune", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: tkSlot, SourcePublication: tkPub,
		Schemas: "public", BaselineDir: snapshots,
		BackupSchedule: &console.BackupSchedule{Every: "1h", At: "00:00"},
	})
	if err != nil {
		t.Fatalf("add the server: %v", err)
	}
	if e.DSN, err = mon.DeriveIndexDSN(e.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.owner.Update(e); err != nil {
		t.Fatal(err)
	}
	if e, err = f.owner.SetForwardWithCaptureAccount(e.ID, true); err != nil {
		t.Fatal(err)
	}
	pgTestStart(t, ctx, mon, bootDSN, source, e)

	// The index as a daemon's holds it, with days of events: a chain a
	// snapshot starts begins after its oldest event, so an update may
	// write a pair beside a table (the floor pgPairEligible holds a chain's
	// start to). A fresh index has none before the snapshot.
	stubLiveFloor(t, time.Now().Add(-48*time.Hour), true)
	idx, err := sql.Open("mysql", e.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = idx.Close() })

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
		t.Fatalf("after the full read: %v", first)
	}
	tkFile := func(snap, tbl string) string {
		return filepath.Join(snapshots, snap, "public", tbl+".parquet")
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { duck.Close() })
	for tbl, key := range map[string]string{tkOrders: "o", tkLines: "o", tkBig: "id", tkNum: "nid"} {
		p := tkFile(first[0], tbl)
		var groups int
		var typ string
		if err := duck.QueryRow("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('" + p + "')").Scan(&groups); err != nil {
			t.Fatal(err)
		}
		if err := duck.QueryRow("SELECT typeof(" + key + ") FROM read_parquet('" + p + "') LIMIT 1").Scan(&typ); err != nil {
			t.Fatal(err)
		}
		want := "INTEGER"
		switch {
		case !typedOn || tbl == tkNum:
			want = "VARCHAR"
		case tbl == tkBig:
			want = "BIGINT"
		}
		if groups < 4 || typ != want {
			t.Fatalf("%s: %d row groups, key %s stored as %s; want at least 4 row groups and %s", tbl, groups, key, typ, want)
		}
	}

	indexed := func(want int) {
		t.Helper()
		pgTestWait(t, "the changes indexed and checkpointed", 90*time.Second, func() (bool, string) {
			var events, covered int
			err := idx.QueryRowContext(ctx, `SELECT
				(SELECT COUNT(*) FROM binlog_events WHERE table_name IN (?, ?)),
				COALESCE((SELECT binlog_position FROM stream_state WHERE id = 1) >= (SELECT MAX(end_pos) FROM binlog_events), 0)`,
				tkOrders, tkLines).Scan(&events, &covered)
			if err != nil {
				return false, err.Error()
			}
			return events >= want && covered == 1, "events=" + strconv.Itoa(events) + " covered=" + strconv.Itoa(covered)
		})
	}
	p, err := e.BackupSchedule.Parse()
	if err != nil {
		t.Fatal(err)
	}
	update := func() string {
		t.Helper()
		before := pgUpdSnapshots(t, snapshots)
		time.Sleep(1100 * time.Millisecond)
		b.fire(e, p, time.Now().UTC())
		pgTestWait(t, "the update", 3*time.Minute, func() (bool, string) {
			st := b.ScheduleState(e.ID)
			if st.LastSkipReason != "" {
				t.Fatalf("the schedule skipped its slot: %s", st.LastSkipReason)
			}
			return st.Last != nil && !st.Running && len(pgUpdSnapshots(t, snapshots)) > len(before), "running"
		})
		b.watchers.Wait()
		sup.postRefresh.Wait()
		if st := b.ScheduleState(e.ID); st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" {
			t.Fatalf("want an update that succeeded: %+v", st)
		}
		all := pgUpdSnapshots(t, snapshots)
		return all[len(all)-1]
	}

	// A first update: the tables changed are written in full, which is
	// what starts the delta a pair is written on.
	exec1("UPDATE " + tkOrders + " SET v = 'order 1, changed' WHERE w = 1 AND o = 1")
	exec1("UPDATE " + tkLines + " SET amt = 7 WHERE w = 1 AND o = 1")
	indexed(2)
	firstUpdate := update()
	for _, tbl := range []string{tkOrders, tkLines} {
		var groups int
		var typ string
		path := tkFile(firstUpdate, tbl)
		if err := duck.QueryRow("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('" + path + "')").Scan(&groups); err != nil {
			t.Fatal(err)
		}
		if err := duck.QueryRow("SELECT typeof(o) FROM read_parquet('" + path + "') LIMIT 1").Scan(&typ); err != nil {
			t.Fatal(err)
		}
		want := "INTEGER"
		if !typedOn {
			want = "VARCHAR"
		}
		if groups < 2 || typ != want {
			t.Fatalf("%s after the first update: %d row groups, o stored as %s; want at least 2 and %s", tbl, groups, typ, want)
		}
	}

	// The changes a pair carries: o=150000 deleted (a middle row group of
	// the file the first update wrote), o=249000 changed (its last).
	exec1("DELETE FROM " + tkLines + " WHERE w = 1 AND o = 150000")
	exec1("DELETE FROM " + tkOrders + " WHERE w = 1 AND o = 150000")
	exec1("UPDATE " + tkOrders + " SET v = 'order 249000, changed' WHERE w = 1 AND o = 249000")
	exec1("UPDATE " + tkLines + " SET amt = 9999 WHERE w = 1 AND o = 249000")
	indexed(6)
	newest := update()
	// The update wrote a pair beside the file it carried: the rows it takes
	// away are taken away by row number.
	for _, tbl := range []string{tkOrders, tkLines} {
		if pairs, _ := filepath.Glob(pgdelta.AnyNewGlob(tkFile(newest, tbl))); len(pairs) == 0 {
			all, _ := filepath.Glob(filepath.Join(snapshots, "*", "*", "*"))
			for i := range all {
				all[i] = strings.TrimPrefix(all[i], snapshots)
			}
			t.Fatalf("%s: no pair beside the table file; the snapshots hold %v", tbl, all)
		}
	}

	// The filter reaches the reader of the file, under the view's anti
	// join: EXPLAIN of the pinned view over the updated snapshot.
	explainOver := func(snap string) string {
		t.Helper()
		var bts []views.BaselineTable
		var paths []string
		for _, tbl := range []string{tkOrders, tkLines, tkBig, tkNum} {
			path := tkFile(snap, tbl)
			paths = append(paths, path)
			bts = append(bts, views.BaselineTable{Schema: "public", Table: tbl, Path: path, Rel: "public/" + tbl + ".parquet"})
		}
		footers, err := baseline.TableFootersFor(ctx, paths)
		if err != nil {
			t.Fatal(err)
		}
		in := views.Input{GeneratedAt: time.Now(), Version: "test", BaselineSource: filepath.Join(snapshots, snap), Baselines: bts}
		in.ApplyFooters(footers)
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(views.Generate(in)); err != nil {
			t.Fatalf("the views: %v", err)
		}
		var out strings.Builder
		for _, q := range []string{
			"EXPLAIN SELECT * FROM public." + tkOrders + " WHERE o = 150000",
			"EXPLAIN SELECT * FROM public." + tkOrders + " WHERE o BETWEEN 149998 AND 150002",
		} {
			rows, err := db.Query(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			for rows.Next() {
				var k, v string
				if err := rows.Scan(&k, &v); err != nil {
					t.Fatal(err)
				}
				out.WriteString(v)
			}
			rows.Close()
		}
		return out.String()
	}
	plan := explainOver(newest)
	t.Logf("EXPLAIN over the snapshot with a pair:\n%s", plan)
	if typedOn && (!strings.Contains(plan, "Filters:") || !strings.Contains(plan, "o=150000") || !strings.Contains(plan, "o>=149998")) {
		t.Fatalf("the key's filter does not reach the reader of the file under the pair:\n%s", plan)
	}

	// The port, in fast mode: the snapshot with its pair.
	f.savePortFile(t, true, "tok")
	srv, runner, err := newPGRouterConsole(f.settings(""), console.SQLPool{Workers: 2, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runner.Close)
	srv.RefreshFollowedFiles()
	router := &pgRouterPort{srv: srv, addr: freeAddr(t), maxConns: 8, poll: 20 * time.Millisecond, out: io.Discard, routes: newPGRouteStats(time.Now(), false), cost: &pgshim.CostPolicy{}}
	portCtx, stopPort := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() { _ = router.serve(portCtx); close(served) }()
	defer func() { stopPort(); <-served }()
	waitUntil(t, "the port to open", func() bool { return router.listening() != "" })
	host, portNum, _ := net.SplitHostPort(router.listening())
	cfg, err := pgconn.ParseConfig(fmt.Sprintf("host=%s port=%s sslmode=disable", host, portNum))
	if err != nil {
		t.Fatal(err)
	}
	cfg.User, cfg.Password, cfg.Database = "anyone", "tok", "pg-prune"
	port, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to the port: %v", err)
	}
	defer port.Close(context.Background())
	mode := func(fresh bool) {
		t.Helper()
		if _, err := f.owner.SetSQLMode(e.ID, &fresh, nil, nil); err != nil {
			t.Fatal(err)
		}
		srv.RefreshFollowedFiles()
	}
	answers := func(conn *pgconn.PgConn, who string) []string {
		t.Helper()
		out := make([]string, len(tkStatements))
		for i, stmt := range tkStatements {
			_, rows, err := pgText(t, conn, stmt)
			if err != nil {
				t.Fatalf("%s: %s: %v", who, stmt, err)
			}
			out[i] = fmt.Sprint(rows)
		}
		return out
	}
	compare := func(label string, want []string) {
		t.Helper()
		got := answers(port, "the port")
		for i := range tkStatements {
			if got[i] != want[i] {
				t.Errorf("%s: %s\n  the port:   %s\n  PostgreSQL: %s", label, tkStatements[i], got[i], want[i])
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	mode(false)
	afterPair := answers(source, "PostgreSQL")
	if afterPair[0] != "[[2 1 150000 other warehouse]]" || !strings.Contains(afterPair[1], "order 249000, changed") || afterPair[1] != afterPair[2] {
		t.Fatalf("PostgreSQL itself answers %v", afterPair)
	}
	compare("the snapshot with a pair", afterPair)

	// The changes a tail carries: o=200000 deleted, o=249500 changed. In fast mode
	// the port still answers the snapshot (which also proves the copy
	// answers, not PostgreSQL); in fresh mode, the tail laid over it.
	exec1("DELETE FROM " + tkLines + " WHERE w = 1 AND o = 200000")
	exec1("DELETE FROM " + tkOrders + " WHERE w = 1 AND o = 200000")
	exec1("UPDATE " + tkOrders + " SET v = 'order 249500, changed' WHERE w = 1 AND o = 249500")
	indexed(9)
	afterTail := answers(source, "PostgreSQL")
	if reflect.DeepEqual(afterTail, afterPair) {
		t.Fatal("the tail's changes did not change PostgreSQL's answers")
	}
	compare("fast mode, the tail's changes not shown", afterPair)
	mode(true)
	var last []string
	pgTestWait(t, "the port to show the tail", 60*time.Second, func() (bool, string) {
		last = answers(port, "the port")
		return reflect.DeepEqual(last, afterTail), fmt.Sprint(last)
	})
	compare("fresh mode, the tail laid over the snapshot", afterTail)
}
