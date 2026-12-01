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
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
	"github.com/dbtrail/dbtrail/internal/views"
)

const (
	sfLine  = "sf_order_line"
	sfText  = "sf_text"
	sfEmpty = "sf_empty"
	sfOne   = "sf_one"
	sfSlot  = "sf_sorted_slot"
	sfPub   = "sf_sorted_pub"
)

// sfStatements are the statements the port must answer as PostgreSQL does,
// on the composite key, on the key of text and a bigint, and on tables of no
// row and of one.
var sfStatements = []string{
	"SELECT o, d, w, n, v FROM " + sfLine + " WHERE w = 3 AND d = 4 AND o = 100 ORDER BY n",
	"SELECT count(*), sum(o), sum(n), count(v) FROM " + sfLine + " WHERE w = 3",
	"SELECT count(*), sum(o), count(v) FROM " + sfLine + " WHERE w BETWEEN 2 AND 5 AND d = 7",
	"SELECT w, count(*), sum(o), count(v) FROM " + sfLine + " GROUP BY w ORDER BY w",
	"SELECT w, d, o, n, v FROM " + sfLine + " WHERE o = 500 AND n = 10 ORDER BY w, d",
	"SELECT w, d, o, n, v FROM " + sfLine + " WHERE w = 9 ORDER BY d, o, n",
	"SELECT count(*), sum(id) FROM " + sfText + " WHERE k = 'c3'",
	"SELECT k, id, v FROM " + sfText + " WHERE k = 'c3' AND id IN (10, 11, 101, 1003) ORDER BY id",
	"SELECT count(*), sum(id), count(v) FROM " + sfText,
	"SELECT count(*) FROM " + sfEmpty,
	"SELECT id, v FROM " + sfOne,
}

// The rows of a table mixed up at the source, its key (w, d, o, n) declared
// in another order than its columns. The full read copies them as they come.
// Then, twice, an update publishes a pair that passes half of the file, and
// the next one writes the table again by the engine: with
// BINTRAIL_PG_SORTED_COPY on (#3392) its rows are in the key's order, so most
// row groups cannot hold a warehouse, and off every one may. Either way the
// port answers as PostgreSQL does: with a pair on the file in order, with a
// tail over that, and after each write. Beside it a key of text and a bigint,
// a table of no rows and one of one row.
func TestIntegrationPGSortedCopy(t *testing.T) {
	for _, on := range []bool{true, false} {
		t.Run(map[bool]string{true: "on", false: "off"}[on], func(t *testing.T) { pgSortedCopy(t, on) })
	}
}

func pgSortedCopy(t *testing.T, on bool) {
	testutil.SkipIfNoMySQL(t)
	baseDSN := testutil.SkipIfNoPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	t.Setenv(reconstruct.PGSortedCopyEnv, map[bool]string{true: "1", false: ""}[on])
	t.Setenv("BINTRAIL_SQL_TAILS", "")
	t.Cleanup(func() { console.EnablePostgresTails(false) })
	typedOn := baseline.PGTypedCopyOn(os.Getenv(baseline.PGTypedDisableEnv))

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
		_, _ = source.Exec(bg, "DROP PUBLICATION IF EXISTS "+sfPub).ReadAll()
		for _, tbl := range []string{sfLine, sfText, sfEmpty, sfOne} {
			_, _ = source.Exec(bg, "DROP TABLE IF EXISTS "+tbl).ReadAll()
		}
		for range 50 {
			_, _ = source.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '"+sfSlot+"' AND NOT active").ReadAll()
			left, err := source.Exec(bg, "SELECT 1 FROM pg_replication_slots WHERE slot_name = '"+sfSlot+"'").ReadAll()
			if err != nil || len(left) == 0 || len(left[0].Rows) == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	dropAll()
	t.Cleanup(dropAll)
	exec1("CREATE TABLE " + sfLine + " (o int, d int, w int, n smallint, v text, PRIMARY KEY (w, d, o, n))")
	// Not in order: every row group of any stretch of the heap holds every
	// warehouse. 8 warehouses, 10 districts, 500 orders, 10 lines: 400,000 rows.
	exec1("INSERT INTO " + sfLine + " SELECT o, d, w, n, NULL FROM generate_series(1, 8) w, generate_series(1, 10) d, generate_series(1, 500) o, generate_series(1, 10) n ORDER BY md5(w || '.' || d || '.' || o || '.' || n)")
	exec1("CREATE TABLE " + sfText + " (id bigint, k text, v text, PRIMARY KEY (k, id))")
	exec1("INSERT INTO " + sfText + " SELECT g, 'c' || (g % 8), 'row' FROM generate_series(1, 400000) g")
	exec1("CREATE TABLE " + sfEmpty + " (id int PRIMARY KEY, v text)")
	exec1("CREATE TABLE " + sfOne + " (id int PRIMARY KEY, v text)")
	exec1("INSERT INTO " + sfOne + " VALUES (1, 'only')")
	// A primary key has no order of its own to keep: PostgreSQL refuses one
	// declared DESC, and one made from an index that is.
	for _, stmt := range []string{
		"CREATE TABLE sf_desc (a int, PRIMARY KEY (a DESC))",
		"CREATE TABLE sf_desc (a int NOT NULL); CREATE UNIQUE INDEX sf_desc_i ON sf_desc (a DESC); ALTER TABLE sf_desc ADD PRIMARY KEY USING INDEX sf_desc_i",
	} {
		if _, err := source.Exec(ctx, stmt).ReadAll(); err == nil {
			t.Fatalf("PostgreSQL took %s", stmt)
		}
	}
	for _, tbl := range []string{sfLine, sfText, sfEmpty, sfOne} {
		exec1("ALTER TABLE " + tbl + " REPLICA IDENTITY FULL")
	}
	exec1(fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, %s, %s, %s", sfPub, sfLine, sfText, sfEmpty, sfOne))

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
		Name: "pg-sorted", Flavor: console.FlavorPostgres,
		SourceDSN: baseDSN, SourceSlot: sfSlot, SourcePublication: sfPub,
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
	file := func(snap, tbl string) string {
		return filepath.Join(snapshots, snap, "public", tbl+".parquet")
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { duck.Close() })
	// checkFile fails unless the file of tbl in snap is in the order of its
	// key (key as SQL, over the file's columns), or is not with the switch
	// off; and unless the first column of the key, at value, is ruled out by
	// most of its row groups, or by none.
	checkFile := func(when, snap, tbl, key, first, value string) {
		t.Helper()
		lit := "'" + file(snap, tbl) + "'"
		var rows, bad int
		if err := duck.QueryRow("SELECT count(*), count(*) FILTER (WHERE p IS NOT NULL AND NOT (k > p)) FROM (SELECT ("+key+") AS k, lag(("+key+")) OVER (ORDER BY file_row_number) AS p FROM read_parquet("+lit+", file_row_number=true))").Scan(&rows, &bad); err != nil {
			t.Fatal(err)
		}
		var may, all int
		if err := duck.QueryRow("SELECT count(*) FILTER (WHERE stats_min_value <= '"+value+"' AND stats_max_value >= '"+value+"'), count(*) FROM parquet_metadata("+lit+") WHERE path_in_schema = '"+first+"' AND num_values > 10000").Scan(&may, &all); err != nil {
			t.Fatal(err)
		}
		t.Logf("%s, sorted %v: %s: %d rows, %d not after the one before in the key's order; %d of %d row groups may hold %s = %s", when, on, tbl, rows, bad, may, all, first, value)
		if rows < 399_000 || all < 3 || (on && (bad != 0 || may > 2)) || (!on && (bad < rows/10 || may != all)) {
			t.Fatalf("%s, sorted %v: %s: %d rows, %d out of order, %d of %d row groups may hold %s = %s", when, on, tbl, rows, bad, may, all, first, value)
		}
	}
	checkBoth := func(when, snap string) {
		t.Helper()
		lineKey := "row(w, d, o, n)"
		if !typedOn {
			lineKey = "row(encode(w), encode(d), encode(o), encode(n))"
		}
		checkFile(when, snap, sfLine, lineKey, "w", "3")
		textKey := "row(encode(k), id)"
		if !typedOn {
			textKey = "row(encode(k), encode(id))"
		}
		checkFile(when, snap, sfText, textKey, "k", "c3")
	}

	indexed := func(want int) {
		t.Helper()
		pgTestWait(t, "the changes indexed and checkpointed", 90*time.Second, func() (bool, string) {
			var events, covered int
			err := idx.QueryRowContext(ctx, `SELECT
				(SELECT COUNT(*) FROM binlog_events WHERE table_name IN (?, ?)),
				COALESCE((SELECT binlog_position FROM stream_state WHERE id = 1) >= (SELECT MAX(end_pos) FROM binlog_events), 0)`,
				sfLine, sfText).Scan(&events, &covered)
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
			return st.Last != nil && !st.Running && len(pgUpdSnapshots(t, snapshots)) > len(before), fmt.Sprintf("%+v %+v; snapshots %v", st, st.Last, pgUpdSnapshots(t, snapshots))
		})
		b.watchers.Wait()
		sup.postRefresh.Wait()
		if st := b.ScheduleState(e.ID); st.LastMethod != console.BackupMethodRefresh || st.Last == nil || st.Last.State != "succeeded" {
			t.Fatalf("want an update that succeeded: %+v", st)
		}
		all := pgUpdSnapshots(t, snapshots)
		return all[len(all)-1]
	}

	// wide sets a value that does not compress on enough rows for the pair
	// that holds them to pass half of the file.
	const wideValue = "md5(random()::text) || md5(random()::text) || md5(random()::text) || md5(random()::text)"
	events := 0
	wide := func(changes int) {
		t.Helper()
		exec1("UPDATE " + sfLine + " SET v = " + wideValue + " WHERE o BETWEEN 100 AND 149")
		exec1("UPDATE " + sfText + " SET v = " + wideValue + " WHERE id BETWEEN 100 AND 40099")
		events += changes
		indexed(events)
	}
	noPair := func(snap string) {
		t.Helper()
		for _, tbl := range []string{sfLine, sfText} {
			if pairs, _ := filepath.Glob(pgdelta.AnyNewGlob(file(snap, tbl))); len(pairs) != 0 {
				t.Fatalf("%s: its delta was not folded into its file: %v", tbl, pairs)
			}
		}
	}
	wide(80000)
	update()
	exec1("UPDATE " + sfLine + " SET v = 'first' WHERE w = 3 AND d = 4 AND o = 100 AND n = 1")
	exec1("UPDATE " + sfText + " SET v = 'first' WHERE k = 'c3' AND id = 11")
	events += 2
	indexed(events)
	firstFold := update()
	noPair(firstFold)
	checkBoth("the first write", firstFold)

	// A pair on it: rows deleted, changed, put and moved to another key.
	exec1("DELETE FROM " + sfLine + " WHERE w = 3 AND d = 4 AND o = 100 AND n = 2")
	exec1("INSERT INTO " + sfLine + " VALUES (7, 1, 9, 1, 'new warehouse')")
	exec1("UPDATE " + sfLine + " SET w = 9, v = 'moved' WHERE w = 5 AND d = 7 AND o = 250 AND n = 3")
	exec1("DELETE FROM " + sfText + " WHERE k = 'c3' AND id = 1003")
	events += 4
	indexed(events)
	withPair := update()
	for _, tbl := range []string{sfLine, sfText} {
		if pairs, _ := filepath.Glob(pgdelta.AnyNewGlob(file(withPair, tbl))); len(pairs) == 0 {
			t.Fatalf("%s: no pair beside the table file", tbl)
		}
	}
	explainOver := func(snap string) string {
		t.Helper()
		var bts []views.BaselineTable
		var paths []string
		for _, tbl := range []string{sfLine, sfText} {
			path := file(snap, tbl)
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
			"EXPLAIN SELECT * FROM public." + sfLine + " WHERE w = 3",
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
	plan := explainOver(withPair)
	if typedOn && (!strings.Contains(plan, "Filters:") || !strings.Contains(plan, "w=3")) {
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
	cfg.User, cfg.Password, cfg.Database = "anyone", "tok", "pg-sorted"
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
		out := make([]string, len(sfStatements))
		for i, stmt := range sfStatements {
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
		for i := range sfStatements {
			if got[i] != want[i] {
				t.Errorf("%s: %s\n  the port:   %s\n  PostgreSQL: %s", label, sfStatements[i], got[i], want[i])
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	mode(false)
	afterPair := answers(source, "PostgreSQL")
	if !strings.Contains(afterPair[5], "moved") || !strings.Contains(afterPair[5], "new warehouse") {
		t.Fatalf("PostgreSQL itself answers %v", afterPair)
	}
	compare("the snapshot with a pair", afterPair)

	// A tail: fresh mode, over the snapshot with its pair.
	exec1("DELETE FROM " + sfLine + " WHERE w = 3 AND d = 4 AND o = 100 AND n = 3")
	exec1("UPDATE " + sfLine + " SET v = 'in the tail' WHERE o = 500 AND n = 10 AND w = 3")
	exec1("INSERT INTO " + sfText + " VALUES (10, 'c3', 'in the tail')")
	events += 12
	indexed(events)
	afterTail := answers(source, "PostgreSQL")
	if reflect.DeepEqual(afterTail, afterPair) {
		t.Fatal("the tail's changes did not change PostgreSQL's answers")
	}
	compare("fast mode, the tail's changes not shown", afterPair)
	mode(true)
	pgTestWait(t, "the port to show the tail", 60*time.Second, func() (bool, string) {
		last := answers(port, "the port")
		return reflect.DeepEqual(last, afterTail), fmt.Sprint(last)
	})
	compare("fresh mode, the tail laid over the snapshot", afterTail)
	mode(false)

	// The second write.
	wide(80000 - 3) // three of those rows are deleted by now
	update()
	exec1("UPDATE " + sfLine + " SET v = 'before the fold' WHERE w = 1 AND d = 1 AND o = 2 AND n = 1")
	exec1("UPDATE " + sfText + " SET v = 'before the fold' WHERE k = 'c2' AND id = 2")
	events += 2
	indexed(events)
	folded := update()
	noPair(folded)
	checkBoth("the second write", folded)
	afterTail = answers(source, "PostgreSQL")
	srv.RefreshFollowedFiles()
	pgTestWait(t, "the port to read the folded snapshot", 60*time.Second, func() (bool, string) {
		last := answers(port, "the port")
		return reflect.DeepEqual(last, afterTail), fmt.Sprint(last)
	})
	compare("the folded snapshot", afterTail)

	// And a pair on the folded file.
	exec1("UPDATE " + sfLine + " SET v = 'after the fold' WHERE w = 3 AND d = 4 AND o = 100")
	exec1("DELETE FROM " + sfLine + " WHERE w = 2 AND d = 7 AND o = 1")
	events += 18
	indexed(events)
	if pairs, _ := filepath.Glob(pgdelta.AnyNewGlob(file(update(), sfLine))); len(pairs) == 0 {
		t.Fatal("no pair on the folded file")
	}
	afterFold := answers(source, "PostgreSQL")
	srv.RefreshFollowedFiles()
	pgTestWait(t, "the port to read the pair on the folded file", 60*time.Second, func() (bool, string) {
		last := answers(port, "the port")
		return reflect.DeepEqual(last, afterFold), fmt.Sprint(last)
	})
}
